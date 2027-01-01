import { z } from 'zod';
import { foundryEnv } from '../core/env-compat.js';
import {
  Conflict,
  NotFound,
  PermissionDenied,
  RateLimitedError,
  ResourceExhausted,
  ServiceUnavailable,
  SourceReadFailure,
  TimeoutError,
} from '../core/identity.js';
import type { ObjectRef } from '../ontology/schema.js';
import { Access } from './access.js';
import { changedObjects } from './change-feed.js';
import { latestCommit } from './commit-watermarks.js';
import type { Database } from './database.js';
import { isTransientError } from './transient-errors.js';
import type { Functions } from './functions.js';
import { Metadata } from './metadata.js';
import type { PublishedOntology } from './published-ontology.js';
import { Objects } from './objects.js';
import { isPrivateOwner, isSharedScopeOwner } from './organizations.js';
import { ProviderBudgetExceeded } from './provider-budgets.js';
import {
  ensurePgvectorHnswIndexesOnline,
  probePgvectorHnswCapability,
  type PgvectorHnswCapability,
} from './semantic-pgvector.js';
import { SemanticSearch, type SemanticConfiguration } from './semantic.js';

const storedPrincipal = z.object({
  owner: z.string(),
  actorOwner: z.string().min(1).optional(),
  scopes: z.array(z.string()),
  memberAccess: z.literal(true).optional(),
  clientId: z.string().optional(),
});

type StoredPrincipal = z.output<typeof storedPrincipal>;

type CursorRow = {
  ontology: string;
  release: string;
  name: string;
  owner: string;
  principal: unknown;
  position: string;
  backfill_pending: boolean;
  backfill_cursor: string | null;
  error: string | null;
  last_scan: Date | null;
};

const CURSOR_LEASE_SECONDS = 30;
const CURSOR_TRANSIENT_BACKOFF_SECONDS = 5;

export const DEFAULT_SEMANTIC_INDEXER_BATCH_SIZE = 64;
export const MIN_SEMANTIC_INDEXER_BATCH_SIZE = 1;
export const MAX_SEMANTIC_INDEXER_BATCH_SIZE = 256;

export const DEFAULT_SEMANTIC_INDEXER_CONCURRENCY = 32;
export const MIN_SEMANTIC_INDEXER_CONCURRENCY = 1;
export const MAX_SEMANTIC_INDEXER_CONCURRENCY = 64;

export interface SemanticIndexerOptions {
  /** Number of items processed per concurrent batch chunk (clamped 1..256, default 64). */
  batchSize?: number;
  /** Bounded concurrent embedding workers per batch (clamped 1..64, default 32). */
  embeddingConcurrency?: number;
  /** Optional HNSW `hnsw.ef_search` setting forwarded to `SemanticSearch`. */
  hnswEfSearch?: number;
  /** Optional explicit allowlist of local non-egress embedding Functions. */
  localEmbeddingFunctions?: readonly string[];
}

export interface SemanticBatchSyncItemResult {
  ref: ObjectRef;
  status: 'updated' | 'unchanged' | 'deleted' | 'skipped' | 'failed';
  error?: string;
  transient?: boolean;
}

export interface SemanticBatchSyncResult {
  total: number;
  succeeded: number;
  updated: number;
  unchanged: number;
  deleted: number;
  skipped: number;
  failed: number;
  transientFailures: number;
  peakConcurrency: number;
  batchSize: number;
  embeddingConcurrency: number;
  items: SemanticBatchSyncItemResult[];
  firstTransientError?: unknown;
  firstPermanentError?: unknown;
}

function clampInt(raw: number | string | undefined, fallback: number, min: number, max: number): number {
  const num = typeof raw === 'string' && raw.trim() !== '' ? Number(raw) : raw;
  if (typeof num !== 'number' || !Number.isFinite(num)) return fallback;
  const rounded = Math.trunc(num);
  if (rounded < min) return min;
  return Math.min(max, rounded);
}

export function isTransientEmbeddingError(error: unknown): boolean {
  if (error instanceof ProviderBudgetExceeded) return true;
  if (error instanceof RateLimitedError) return true;
  if (error instanceof TimeoutError) return true;
  if (error instanceof ServiceUnavailable) return true;
  if (error instanceof ResourceExhausted && error.limit === 'deadline') return true;
  if (error instanceof SourceReadFailure && error.unavailable) return true;
  if (isTransientError(error)) return true;
  if (error && typeof error === 'object') {
    const err = error as {
      name?: unknown;
      code?: unknown;
      status?: unknown;
      statusCode?: unknown;
      retryable?: unknown;
      provider?: unknown;
      until?: unknown;
      message?: unknown;
      cause?: unknown;
    };
    if (err.name === 'ProviderBudgetExceeded') return true;
    if (typeof err.provider === 'string' && typeof err.until === 'string') return true;
    if (err.code === 'RATE_LIMITED' || err.code === 'SERVICE_UNAVAILABLE' || err.code === 'TIMEOUT') return true;
    if (err.status === 429 || err.status === 503 || err.status === 504) return true;
    if (err.statusCode === 429 || err.statusCode === 503 || err.statusCode === 504) return true;
    if (err.retryable === true) return true;
    if (err.name === 'TimeoutError') return true;
    if (err.cause && typeof err.cause === 'object' && isTransientEmbeddingError(err.cause)) {
      return true;
    }
    if (err.code === 'ABORT_ERR' && typeof err.message === 'string' && /\b(?:timeout|timed out)\b/i.test(err.message)) {
      return true;
    }
  }
  return false;
}

function isPgRetryableCode(error: unknown): boolean {
  const code = (error as { code?: string })?.code;
  return Boolean(code && ['55P03', '40001', '40P01'].includes(code));
}

/**
 * Funnel 05.4 incremental semantic indexer:
 * - Follows `change_commits` per `(ontology, release, name, owner)` cursor with a read-only
 *   Phase-0 commit-watermark pre-check (ZERO idle `UPDATE semantic_index_cursors` churn).
 * - Processes backfill pages and incremental change batches with bounded 32-64 concurrent
 *   embedding workers, deterministic ordering, backpressure, and per-item failure isolation
 *   while preserving `ModelEgress`, `ProviderResilience`, budgets, and PostgreSQL Owner RLS.
 * - Exposes graceful `pgvector` HNSW capability diagnostics (`'pgvector_hnsw' | 'fallback'`).
 */
export class SemanticIndexer {
  private readonly semantic: SemanticSearch;
  readonly batchSize: number;
  readonly embeddingConcurrency: number;

  constructor(
    private readonly db: Database,
    private readonly metadata: Metadata,
    functions: Functions,
    options?: SemanticIndexerOptions,
  ) {
    this.batchSize = clampInt(
      options?.batchSize ?? foundryEnv('SEMANTIC_INDEXER_BATCH_SIZE'),
      DEFAULT_SEMANTIC_INDEXER_BATCH_SIZE,
      MIN_SEMANTIC_INDEXER_BATCH_SIZE,
      MAX_SEMANTIC_INDEXER_BATCH_SIZE,
    );
    this.embeddingConcurrency = clampInt(
      options?.embeddingConcurrency
        ?? foundryEnv('SEMANTIC_INDEXER_CONCURRENCY')
        ?? foundryEnv('SEMANTIC_INDEX_CONCURRENCY'),
      DEFAULT_SEMANTIC_INDEXER_CONCURRENCY,
      MIN_SEMANTIC_INDEXER_CONCURRENCY,
      MAX_SEMANTIC_INDEXER_CONCURRENCY,
    );
    this.semantic = new SemanticSearch(db, functions, {
      embedConcurrency: this.embeddingConcurrency,
      hnswEfSearch: options?.hnswEfSearch,
      localEmbeddingFunctions: options?.localEmbeddingFunctions,
    });
  }

  /** Reports whether `pgvector` HNSW or fallback vector indexing is active on the connected database. */
  async vectorIndexDiagnostics(options?: {
    dimensions?: number;
    ontology?: string;
    indexName?: string;
  }): Promise<PgvectorHnswCapability> {
    return probePgvectorHnswCapability(this.db, this.db.pool, options);
  }

  /** Opportunistically creates missing HNSW indexes when `pgvector` + HNSW are available; degrades gracefully otherwise. */
  async ensureHnswIndexes(options?: { m?: number; efConstruction?: number; concurrent?: boolean }) {
    return ensurePgvectorHnswIndexesOnline(this.db, options);
  }

  /**
   * Synchronizes a batch of object references using bounded concurrent workers (`batchSize` &
   * `embeddingConcurrency`, supporting 32-64 workers) with deterministic ordering and per-item
   * failure isolation so one bad item never aborts sibling embeddings.
   */
  async syncBatch(
    principal: StoredPrincipal,
    model: PublishedOntology,
    config: SemanticConfiguration,
    refs: readonly ObjectRef[],
    options?: {
      batchSize?: number;
      embeddingConcurrency?: number;
    },
  ): Promise<SemanticBatchSyncResult> {
    const batchSize = clampInt(
      options?.batchSize,
      this.batchSize,
      MIN_SEMANTIC_INDEXER_BATCH_SIZE,
      MAX_SEMANTIC_INDEXER_BATCH_SIZE,
    );
    const embeddingConcurrency = clampInt(
      options?.embeddingConcurrency,
      this.embeddingConcurrency,
      MIN_SEMANTIC_INDEXER_CONCURRENCY,
      MAX_SEMANTIC_INDEXER_CONCURRENCY,
    );

    const items = new Array<SemanticBatchSyncItemResult>(refs.length);
    let inFlight = 0;
    let peakConcurrency = 0;
    let updated = 0;
    let unchanged = 0;
    let deleted = 0;
    let skipped = 0;
    let failed = 0;
    let transientFailures = 0;
    let firstTransientError: unknown;
    let firstPermanentError: unknown;

    for (let offset = 0; offset < refs.length; offset += batchSize) {
      const chunk = refs.slice(offset, offset + batchSize);
      const workers = Math.min(chunk.length, embeddingConcurrency);
      let nextIdx = 0;

      const runWorker = async () => {
        for (;;) {
          const idx = nextIdx++;
          if (idx >= chunk.length) return;
          const ref = chunk[idx]!;
          inFlight++;
          if (inFlight > peakConcurrency) peakConcurrency = inFlight;
          try {
            const freshAccess = await Access.load(this.db, principal, undefined, [model.document.id]);
            const outcome = await this.semantic.syncObject(freshAccess, model, config, ref);
            items[offset + idx] = { ref, status: outcome };
            if (outcome === 'updated') updated++;
            else if (outcome === 'unchanged') unchanged++;
            else if (outcome === 'deleted') deleted++;
            else skipped++;
          } catch (error) {
            const transient = isTransientEmbeddingError(error) || isPgRetryableCode(error);
            failed++;
            if (transient) {
              transientFailures++;
              if (firstTransientError === undefined) firstTransientError = error;
            } else if (firstPermanentError === undefined) {
              firstPermanentError = error;
            }
            items[offset + idx] = {
              ref,
              status: 'failed',
              error: error instanceof Error ? error.message.slice(0, 300) : String(error).slice(0, 300),
              transient,
            };
          } finally {
            inFlight--;
          }
        }
      };

      await Promise.all(Array.from({ length: workers }, runWorker));
    }

    return {
      total: refs.length,
      succeeded: updated + unchanged + deleted + skipped,
      updated,
      unchanged,
      deleted,
      skipped,
      failed,
      transientFailures,
      peakConcurrency,
      batchSize,
      embeddingConcurrency,
      items,
      ...(firstTransientError !== undefined ? { firstTransientError } : {}),
      ...(firstPermanentError !== undefined ? { firstPermanentError } : {}),
    };
  }

  /**
   * Claims and advances one active incremental semantic index cursor for an active publication.
   * Uses a read-only Phase-0 commit-watermark pre-check so idle polls issue ZERO `UPDATE`
   * statements on `semantic_index_cursors` when zero commits occurred.
   * Returns `true` when a cursor performed work (backfill page or commit-window progress).
   */
  async scanOne(wake?: Date | string | boolean): Promise<boolean> {
    const s = this.db.schema;
    const force = wake === true;
    const notifiedAt = typeof wake === 'string' || wake instanceof Date ? wake : null;

    // Phase 0: read-only candidate discovery without FOR UPDATE or idle UPDATE churn.
    const candidates = (
      await this.db.query<CursorRow>(
        `SELECT c.ontology, c.release, c.name, c.owner, c.principal, c.position::text AS position,
                c.backfill_pending, c.backfill_cursor, c.error, c.last_scan
         FROM ${s}.semantic_index_cursors c
         JOIN ${s}.ontology active ON active.id=c.ontology AND active.release=c.release
         WHERE c.state='active'
           AND ($1 OR c.last_scan IS NULL OR c.last_scan <= now())
           AND (c.backfill_pending OR $1 OR c.last_scan IS NULL OR c.error IS NOT NULL
             OR c.last_scan <= GREATEST(now() - interval '1 second', COALESCE($2::timestamptz, '-infinity'::timestamptz)))
         ORDER BY c.backfill_pending DESC, c.last_scan NULLS FIRST, c.owner, c.name`,
        [force, notifiedAt],
      )
    ).rows;
    if (!candidates.length) return false;

    let targetCandidate: CursorRow | undefined;
    const latestByScope = new Map<string, string>();
    for (const candidate of candidates) {
      if (candidate.backfill_pending || candidate.last_scan === null || candidate.error !== null || force) {
        targetCandidate = candidate;
        break;
      }
      const parsed = storedPrincipal.safeParse(candidate.principal);
      if (!parsed.success || parsed.data.owner !== candidate.owner) {
        targetCandidate = candidate;
        break;
      }
      const sharedScope = isSharedScopeOwner(candidate.owner) || candidate.owner.startsWith('shared:');
      const actorOwner = sharedScope ? parsed.data.actorOwner : (parsed.data.actorOwner ?? candidate.owner);
      if (!actorOwner || !isPrivateOwner(actorOwner) || (!sharedScope && actorOwner !== candidate.owner)) {
        targetCandidate = candidate;
        break;
      }
      const scopeKey = `${actorOwner}\0${candidate.owner}`;
      let through = latestByScope.get(scopeKey);
      if (through === undefined) {
        through = await this.db.withOwner(actorOwner, () => latestCommit(this.db, candidate.owner, this.db.pool));
        latestByScope.set(scopeKey, through);
      }
      if (BigInt(through) > BigInt(candidate.position)) {
        targetCandidate = candidate;
        break;
      }
      // Idle cursor with zero new commits -> skip without issuing any UPDATE on semantic_index_cursors!
    }
    if (!targetCandidate) return false;

    const claimed = await this.db.transaction(async (client) => {
      const row = (
        await this.db.query<CursorRow>(
          `SELECT c.ontology, c.release, c.name, c.owner, c.principal, c.position::text AS position,
                  c.backfill_pending, c.backfill_cursor, c.error, c.last_scan
           FROM ${s}.semantic_index_cursors c
           JOIN ${s}.ontology active ON active.id=c.ontology AND active.release=c.release
           WHERE c.ontology=$1 AND c.release=$2 AND c.name=$3 AND c.owner=$4
             AND c.state='active'
             AND ($5 OR c.last_scan IS NULL OR c.last_scan <= now())
           FOR UPDATE OF c SKIP LOCKED`,
          [targetCandidate.ontology, targetCandidate.release, targetCandidate.name, targetCandidate.owner, force],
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
            limit: this.batchSize,
            cursor: claimed.backfill_cursor ?? undefined,
          });
          const batchRes = await this.syncBatch(
            principal,
            model,
            config,
            page.items.map(item => item.ref),
          );
          if (batchRes.transientFailures > 0) {
            throw batchRes.firstTransientError!;
          }
          if (batchRes.failed > 0 && batchRes.succeeded === 0 && batchRes.firstPermanentError !== undefined) {
            throw batchRes.firstPermanentError;
          }
          if (batchRes.failed > 0) {
            console.warn(JSON.stringify({
              event: 'semantic_indexer_partial_batch_failures',
              mode: 'backfill',
              ontology,
              name,
              owner,
              succeeded: batchRes.succeeded,
              failed: batchRes.failed,
            }));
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
          const objectLimit = Math.max(100, this.batchSize);
          let batch = await changedObjects(this.db, owner, model.projection, [config.type], client, claimed.position, through, {
            commits: 500,
            objects: objectLimit,
          });
          if (batch.refs === undefined) {
            batch = await changedObjects(this.db, owner, model.projection, [config.type], client, claimed.position, through, {
              commits: 25,
              objects: objectLimit,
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
        const batchRes = await this.syncBatch(principal, model, config, refs);
        if (batchRes.transientFailures > 0) {
          throw batchRes.firstTransientError!;
        }
        if (batchRes.failed > 0 && batchRes.succeeded === 0 && batchRes.firstPermanentError !== undefined) {
          throw batchRes.firstPermanentError;
        }
        if (batchRes.failed > 0) {
          console.warn(JSON.stringify({
            event: 'semantic_indexer_partial_batch_failures',
            mode: 'incremental',
            ontology,
            name,
            owner,
            succeeded: batchRes.succeeded,
            failed: batchRes.failed,
          }));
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
