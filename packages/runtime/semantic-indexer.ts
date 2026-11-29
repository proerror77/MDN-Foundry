import { z } from 'zod';
import {
  Conflict,
  NotFound,
  PermissionDenied,
  ResourceExhausted,
  ServiceUnavailable,
  SourceReadFailure,
} from '../core/identity.js';
import type { ObjectRef } from '../ontology/schema.js';
import { Access } from './access.js';
import { changedObjects, latestCommit } from './change-feed.js';
import type { Database } from './database.js';
import { isTransientError } from './effects.js';
import type { Functions } from './functions.js';
import { Metadata } from './metadata.js';
import { Objects } from './objects.js';
import { isPrivateOwner, isSharedScopeOwner } from './organizations.js';
import { SemanticSearch } from './semantic.js';

const storedPrincipal = z.object({
  owner: z.string(),
  actorOwner: z.string().min(1).optional(),
  scopes: z.array(z.string()),
  memberAccess: z.literal(true).optional(),
  clientId: z.string().optional(),
});

type CursorRow = {
  ontology: string;
  release: string;
  name: string;
  owner: string;
  principal: unknown;
  position: string;
  backfill_pending: boolean;
  backfill_cursor: string | null;
};

const CURSOR_LEASE_SECONDS = 30;
const CURSOR_TRANSIENT_BACKOFF_SECONDS = 5;

function isTransientEmbeddingError(error: unknown): boolean {
  if (error instanceof ServiceUnavailable) return true;
  if (error instanceof ResourceExhausted && error.limit === 'deadline') return true;
  if (error instanceof SourceReadFailure && error.unavailable) return true;
  if (isTransientError(error)) return true;
  if (error && typeof error === 'object') {
    const err = error as { name?: unknown; code?: unknown; message?: unknown; cause?: unknown };
    if (err.name === 'TimeoutError') return true;
    if (err.cause && typeof err.cause === 'object' && (err.cause as { name?: unknown }).name === 'TimeoutError') {
      return true;
    }
    if (err.code === 'ABORT_ERR' && typeof err.message === 'string' && /\b(?:timeout|timed out)\b/i.test(err.message)) {
      return true;
    }
  }
  return false;
}

/**
 * Funnel 05.4 incremental semantic indexer: follows `change_commits` per `(ontology, release, name, owner)` cursor,
 * refreshing embeddings only for changed objects of the indexed type and removing vectors for deleted or hidden ones.
 */
export class SemanticIndexer {
  private readonly semantic: SemanticSearch;
  constructor(
    private readonly db: Database,
    private readonly metadata: Metadata,
    functions: Functions,
  ) {
    this.semantic = new SemanticSearch(db, functions);
  }

  /**
   * Claims and advances one active incremental semantic index cursor for an active publication.
   * Returns `true` when a cursor performed work (backfill page or commit-window progress).
   */
  async scanOne(wake?: Date | string | boolean): Promise<boolean> {
    const s = this.db.schema;
    const force = wake === true;
    const notifiedAt = typeof wake === 'string' || wake instanceof Date ? wake : null;
    const claimed = await this.db.transaction(async (client) => {
      const row = (
        await this.db.query<CursorRow>(
          `SELECT c.ontology, c.release, c.name, c.owner, c.principal, c.position::text AS position,
                  c.backfill_pending, c.backfill_cursor
           FROM ${s}.semantic_index_cursors c
           JOIN ${s}.ontology active ON active.id=c.ontology AND active.release=c.release
           WHERE c.state='active'
             AND ($1 OR c.last_scan IS NULL OR c.last_scan <= now())
             AND (c.backfill_pending OR $1 OR c.last_scan IS NULL
               OR c.last_scan <= GREATEST(now() - interval '1 second', COALESCE($2::timestamptz, '-infinity'::timestamptz)))
           ORDER BY c.backfill_pending DESC, c.last_scan NULLS FIRST, c.owner, c.name
           FOR UPDATE OF c SKIP LOCKED LIMIT 1`,
          [force, notifiedAt],
          client,
        )
      ).rows[0];
      if (row) {
        await this.db.query(
          `UPDATE ${s}.semantic_index_cursors
           SET last_scan=GREATEST(now() + ($6::int * interval '1 second'), COALESCE($5::timestamptz, now()) + interval '1 microsecond')
           WHERE ontology=$1 AND release=$2 AND name=$3 AND owner=$4`,
          [row.ontology, row.release, row.name, row.owner, notifiedAt, CURSOR_LEASE_SECONDS],
          client,
        );
      }
      return row;
    });
    if (!claimed) return false;

    const { ontology, release, name, owner } = claimed;
    const parsedPrincipal = storedPrincipal.safeParse(claimed.principal);
    if (!parsedPrincipal.success || parsedPrincipal.data.owner !== owner) {
      await this.db.query(
        `UPDATE ${s}.semantic_index_cursors SET state='error', error=$5, updated_at=now()
         WHERE ontology=$1 AND release=$2 AND name=$3 AND owner=$4 AND state='active'`,
        [ontology, release, name, owner, 'Stored semantic index principal is invalid'],
      );
      return false;
    }
    const principal = parsedPrincipal.data;
    const sharedScope = isSharedScopeOwner(owner) || owner.startsWith('shared:');
    const actorOwner = sharedScope ? principal.actorOwner : (principal.actorOwner ?? owner);
    if (
      !actorOwner ||
      !isPrivateOwner(actorOwner) ||
      (!sharedScope && actorOwner !== owner)
    ) {
      const message = sharedScope
        ? 'Shared scope execution requires a verified member actor identity'
        : 'Private principal cannot impersonate another actor';
      await this.db.query(
        `UPDATE ${s}.semantic_index_cursors SET state='error', error=$5, updated_at=now()
         WHERE ontology=$1 AND release=$2 AND name=$3 AND owner=$4 AND state='active'`,
        [ontology, release, name, owner, message],
      );
      return false;
    }
    let progressed = false;
    await this.db.withOwner(actorOwner, async () => {
      try {
        const model = await this.metadata.active(ontology);
        if (model.release !== release) return;
        const access = await Access.load(this.db, principal, undefined, [ontology]);
        if (!access.canReadScope(owner)) {
          throw new PermissionDenied('Scoped semantic index principal no longer has access to the indexed scope');
        }
        const config = await this.semantic.configurationFor(access, model, name);

        if (claimed.backfill_pending) {
          const graph = new Objects(this.db, model, access).withAllowedScopes([owner]);
          const page = await graph.queryStored({
            type: config.type,
            limit: 50,
            cursor: claimed.backfill_cursor ?? undefined,
          });
          for (const item of page.items) {
            const freshAccess = await Access.load(this.db, principal, undefined, [ontology]);
            await this.semantic.syncObject(freshAccess, model, config, item.ref);
          }
          const more = Boolean(page.cursor);
          await this.db.query(
            `UPDATE ${s}.semantic_index_cursors
             SET backfill_pending=$5, backfill_cursor=$6,
                 last_scan=CASE WHEN $5 THEN NULL ELSE GREATEST(now(), COALESCE($8::timestamptz, now()) + interval '1 microsecond') END,
                 error=NULL, updated_at=now()
             WHERE ontology=$1 AND release=$2 AND name=$3 AND owner=$4
               AND state='active' AND backfill_pending=true AND backfill_cursor IS NOT DISTINCT FROM $7`,
            [ontology, release, name, owner, more, page.cursor ?? null, claimed.backfill_cursor, notifiedAt],
          );
          progressed = true;
          return;
        }

        const windowResult = await this.db.transaction(async (client) => {
          const through = await latestCommit(this.db, owner, client);
          if (BigInt(through) <= BigInt(claimed.position)) return undefined;
          let batch = await changedObjects(this.db, owner, model.projection, [config.type], client, claimed.position, through, {
            commits: 500,
            objects: 100,
          });
          if (batch.refs === undefined) {
            batch = await changedObjects(this.db, owner, model.projection, [config.type], client, claimed.position, through, {
              commits: 25,
              objects: 100,
            });
          }
          if (batch.refs === undefined) {
            batch = await changedObjects(this.db, owner, model.projection, [config.type], client, claimed.position, through, {
              commits: 1,
              objects: 1000,
            });
          }
          return { ...batch, through };
        });
        if (!windowResult) {
          await this.db.query(
            `UPDATE ${s}.semantic_index_cursors
             SET last_scan=GREATEST(now(), COALESCE($5::timestamptz, now()) + interval '1 microsecond'), updated_at=now()
             WHERE ontology=$1 AND release=$2 AND name=$3 AND owner=$4 AND position=$6::bigint AND state='active'`,
            [ontology, release, name, owner, notifiedAt, claimed.position],
          );
          return;
        }
        if (windowResult.refs === undefined) {
          // Single commit exceeded incremental object limit: trigger full backfill instead of dropping objects.
          await this.db.query(
            `UPDATE ${s}.semantic_index_cursors
             SET position=$6::bigint, backfill_pending=true, backfill_cursor=NULL, last_scan=NULL, error=NULL, updated_at=now()
             WHERE ontology=$1 AND release=$2 AND name=$3 AND owner=$4 AND position=$5::bigint AND state='active'`,
            [ontology, release, name, owner, claimed.position, windowResult.end],
          );
          progressed = true;
          return;
        }
        const refs: ObjectRef[] = windowResult.refs;
        for (const ref of refs) {
          const freshAccess = await Access.load(this.db, principal, undefined, [ontology]);
          await this.semantic.syncObject(freshAccess, model, config, ref);
        }
        const drained = windowResult.end === windowResult.through;
        await this.db.query(
          `UPDATE ${s}.semantic_index_cursors
           SET position=$6::bigint,
               last_scan=CASE WHEN $7 THEN GREATEST(now(), COALESCE($8::timestamptz, now()) + interval '1 microsecond') ELSE NULL END,
               error=NULL, updated_at=now()
           WHERE ontology=$1 AND release=$2 AND name=$3 AND owner=$4 AND position=$5::bigint AND state='active'`,
          [ontology, release, name, owner, claimed.position, windowResult.end, drained, notifiedAt],
        );
        progressed = true;
      } catch (error) {
        const code = (error as { code?: string }).code;
        if (code && ['55P03', '40001', '40P01'].includes(code)) {
          await this.db.query(
            `UPDATE ${s}.semantic_index_cursors
             SET last_scan=now() + interval '1 second', updated_at=now()
             WHERE ontology=$1 AND release=$2 AND name=$3 AND owner=$4 AND state='active'`,
            [ontology, release, name, owner],
          ).catch(() => {});
          return;
        }
        if (isTransientEmbeddingError(error)) {
          const label =
            error instanceof ServiceUnavailable
              ? 'ServiceUnavailable'
              : error instanceof Error
                ? error.name
                : 'TransientError';
          const message = error instanceof Error ? `${label}: ${error.message}` : String(error);
          await this.db.query(
            `UPDATE ${s}.semantic_index_cursors
             SET last_scan=now() + ($6::int * interval '1 second'), error=$5, updated_at=now()
             WHERE ontology=$1 AND release=$2 AND name=$3 AND owner=$4 AND state='active'`,
            [ontology, release, name, owner, message.slice(0, 400), CURSOR_TRANSIENT_BACKOFF_SECONDS],
          ).catch(() => {});
          return;
        }
        if (error instanceof PermissionDenied || error instanceof NotFound || error instanceof Conflict) {
          await this.db.query(
            `UPDATE ${s}.semantic_index_cursors SET state='error', error=$5, updated_at=now()
             WHERE ontology=$1 AND release=$2 AND name=$3 AND owner=$4 AND state='active'`,
            [ontology, release, name, owner, error.message.slice(0, 400)],
          );
          return;
        }
        throw error;
      }
    });
    return progressed;
  }
}
