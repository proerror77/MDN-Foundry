import { MachineryWatchPlanner, processFootprint, type GeofenceWatch, type SubscriptionFootprint } from './machinery-watch.js';
import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { canonical, Conflict, InvalidInput, NotFound, PermissionDenied, requireScope } from '../core/identity.js';
import {
  geopointFormat,
  geopointSchema,
  pointMatchesBBox,
  pointMatchesDistance,
  pointMatchesPolygon,
  type GeoPolygonInput,
} from '../ontology/geospatial.js';
import { objectRefSchema, ontologyName, type ObjectData, type ObjectRef } from '../ontology/schema.js';
import { Access } from './access.js';
import { readObjectAsOf } from './bitemporal.js';
import { changedObjects, footprintChanges, queryFootprint } from './change-feed.js';
import { latestCommit } from './commit-watermarks.js';
import type { Database, Sql } from './database.js';
import { Metadata } from './metadata.js';
import type { PublishedOntology } from './published-ontology.js';
import { Objects } from './objects.js';
import { querySchema } from './query-contract.js';
import type { Task, Tasks } from './tasks.js';
import { buildMdnAgentsWakeEvent, configuredMdnAgentsMaxAttempts, parseFoundryChangeWakeTask } from './agents-session-bridge.js';
import { eventPageSchema, readEventPage } from './foundry-event-page.js';
import { timeSeriesSpatialFilterSchema } from './time-series-sync.js';

// A scanner commits each wake and the subscription's new position together. The request ID's
// decimal suffix is the exclusive start of that commit window, independent of task coalescing.
const wakePosition = `CASE WHEN request_id ~ '^subscription:[0-9a-f-]{36}:[0-9]{1,19}$'
  THEN split_part(request_id, ':', 3)::numeric END`;

/**
 * Funnel 05.4: change subscriptions. A subscription is a footprint (the object types and link types whose committed
 * changes matter to its subscriber) and a position (the owner's last commit it has been woken for). After commits that
 * touch the footprint, the subscriber is woken once with the commits it has not seen: a task in its conversation that
 * carries the commit window and the types and links it touched. The window and the new position are committed in one
 * transaction, so no commit is missed and none is delivered twice. Wake tasks run as the subscription's principal, which
 * reads the changes again under its current permissions; a subscription keeps no data.
 */
export async function initializeChangeSubscriptions(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.change_subscriptions (
      id uuid PRIMARY KEY, owner text NOT NULL, request_id text NOT NULL, ontology text NOT NULL, conversation_id text NOT NULL,
      principal jsonb NOT NULL, footprint jsonb NOT NULL, position bigint NOT NULL, last_scan timestamptz,
      created_at timestamptz NOT NULL DEFAULT now(), cancelled_at timestamptz, UNIQUE(owner, request_id));
    ALTER TABLE ${db.schema}.change_subscriptions ADD COLUMN IF NOT EXISTS plan_digest text;
    CREATE INDEX IF NOT EXISTS change_subscriptions_due ON ${db.schema}.change_subscriptions(last_scan NULLS FIRST) WHERE cancelled_at IS NULL;
    CREATE INDEX IF NOT EXISTS task_inbox_subscription_windows ON ${db.schema}.task_inbox_events
      (ontology, owner, split_part(request_id, ':', 2), (${wakePosition})) WHERE request_id LIKE 'subscription:%';`);
}

export const listChangeSubscriptionsSchema = z.strictObject({
  eventPage: eventPageSchema.extend({
    streamKind: z.enum(['subscribe_changes', 'watch_machinery_process']),
    subscriptionId: z.uuid(),
    limit: z.number().int().min(1).max(100),
  }).optional(),
});
type SubscriptionPage = NonNullable<z.output<typeof listChangeSubscriptionsSchema>['eventPage']>;
type InboxWake = Pick<Task, 'task_kind' | 'input' | 'cognitive_context' | 'conversation_id' | 'request_id'> & {
  event_position: string; message: string; position: number;
};

const subscriptionIdentity = z.strictObject({
  requestId: z.string().min(1).max(128),
  /** The conversation the wake tasks join, as a task's conversation. */
  conversationId: z.string().min(1).max(128).regex(/^[^\u0000-\u001f\u007f]+$/u),
});
export const geofenceConditionSchema = z.strictObject({
  type: ontologyName,
  property: ontologyName,
  trigger: z.enum(['enter', 'exit', 'enter_or_exit']).default('enter_or_exit'),
  region: timeSeriesSpatialFilterSchema,
});
export const watchMachinerySchema = subscriptionIdentity.extend({ object: objectRefSchema });
export const subscribeSchema = subscriptionIdentity.extend({
  types: z.array(ontologyName).max(50).default([]),
  links: z.array(ontologyName).max(50).default([]),
  /** An Object Set query whose answer the subscriber keeps: its types, and the links and types its derived properties read. */
  query: querySchema.pick({ type: true, where: true, filter: true, orderBy: true, select: true, from: true }).partial({ where: true }).optional(),
  /** Optional geospatial geofence condition triggering wakes only when objects enter and/or exit the declared region. */
  geofence: geofenceConditionSchema.optional(),
}).refine(input => input.types.length || input.links.length || input.query || input.geofence, 'A subscription watches at least one type, link, query or geofence');

export type GeofenceTransition = { object: ObjectRef; transition: 'enter' | 'exit' };

/** The wake a subscriber receives: the commits after `after` through `through`, and what in its footprint they touched. */
export type ChangeWake = {
  event: 'ontology_changes';
  subscription: string;
  commits: { after: string; through: string };
  types: string[];
  links: string[];
  geofenceTransitions?: GeofenceTransition[];
};

const storedPrincipal = z.object({ owner: z.string(), scopes: z.array(z.string()), memberAccess: z.literal(true).optional(), memberAudience: z.literal(true).optional(), clientId: z.string().optional(), issuedAt: z.number().optional() });
type Row = { ontology: string; id: string; owner: string; request_id: string; conversation_id: string; principal: unknown; footprint: SubscriptionFootprint; position: string; plan_digest: string | null };

function pointInsideRegion(point: z.output<typeof geopointSchema>, region: GeofenceWatch['region']): boolean {
  // Never silently mix WGS84 and GCJ-02 coordinates.
  if (point.crs !== region.crs) return false;
  if (region.op === 'withinBBox') return pointMatchesBBox(point, region, 'geofence');
  if (region.op === 'withinDistanceMeters') return pointMatchesDistance(point, region, 'geofence');
  return pointMatchesPolygon(point, region as { crs: typeof point.crs; polygon: GeoPolygonInput }, 'geofence');
}

function objectInsideGeofence(object: ObjectData | null, geofence: GeofenceWatch): boolean {
  if (!object) return false;
  const parsed = geopointSchema.safeParse(object.properties[geofence.property]);
  if (!parsed.success) return false;
  return pointInsideRegion(parsed.data, geofence.region);
}

export class ChangeSubscriptions {
  private readonly metadata: Metadata;
  private readonly wakeMaxAttempts?: number;
  constructor(
    private readonly db: Database,
    private readonly tasks: Tasks,
    private readonly planner?: MachineryWatchPlanner,
    metadata?: Metadata,
    options?: { wakeMaxAttempts?: number },
  ) {
    this.metadata = metadata ?? new Metadata(db);
    this.wakeMaxAttempts = options?.wakeMaxAttempts;
  }

  private resolveWakeMaxAttempts(): number | undefined {
    return this.wakeMaxAttempts ?? configuredMdnAgentsMaxAttempts(process.env);
  }

  /**
   * Subscribes the principal to commits that touch the footprint, from the owner's latest commit on. The principal must
   * be able to read every watched type and see every watched link, and to submit tasks, as each wake is one.
   */
  async subscribe(access: Access, model: PublishedOntology, raw: unknown) {
    const input = subscribeSchema.parse(raw);
    requireScope(access.principal, 'tasks:write');
    const fromQuery = input.query ? queryFootprint(model, { where: {}, ...input.query }) : { types: [], links: [], local: false };
    const extraTypes = [...input.types, ...fromQuery.types];
    if (input.geofence) {
      const targetType = model.object(input.geofence.type);
      const prop = targetType.properties[input.geofence.property];
      if (!prop || prop.schema.format !== geopointFormat) {
        throw new InvalidInput(`Geofence property ${input.geofence.type}.${input.geofence.property} must use ${geopointFormat} format`);
      }
      access.read(model, input.geofence.type);
      if (!access.property(model, input.geofence.type, input.geofence.property)) {
        throw new PermissionDenied(`Cannot subscribe to unreadable geofence property ${input.geofence.type}.${input.geofence.property}`);
      }
      extraTypes.push(input.geofence.type);
    }
    const pureGeofence = Boolean(input.geofence && !input.types.length && !input.links.length && !input.query);
    const footprint: SubscriptionFootprint = {
      types: [...new Set(extraTypes)].sort(),
      links: [...new Set([...input.links, ...fromQuery.links])].sort(),
      local: false,
      ...(input.geofence ? { geofence: input.geofence, ...(pureGeofence ? { pureGeofence: true } : {}) } : {}),
    };
    return this.save(access, model, input, footprint);
  }

  async watchMachinery(access: Access, model: PublishedOntology, raw: unknown) {
    const input = watchMachinerySchema.parse(raw);
    requireScope(access.principal, 'tasks:write');
    if (!this.planner || model.scenario)
      throw new Conflict('Machinery watches require the live scheduled Ontology');
    return this.save(access, model, input, processFootprint(model,input.object));
  }

  private async save(access: Access, model: PublishedOntology, input: z.infer<typeof subscriptionIdentity>, footprint: SubscriptionFootprint) {
    for (const type of footprint.types) { model.object(type); access.read(model, type); }
    for (const link of footprint.links) access.definition(model, 'link', link);
    const owner = access.principal.owner;
    const principal = storedPrincipal.parse(access.principal);
    const persist = () => this.db.withOwner(owner, () => this.db.transaction(async client => {
      if (footprint.machinery) await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
      const signature = footprint.machinery && await this.planner!.signature(model,access,footprint.machinery.object,client);
      const position = await latestCommit(this.db, owner, client);
      const row = (await this.db.query<{ id: string; position: string }>(`INSERT INTO ${this.db.schema}.change_subscriptions
          (id, owner, request_id, ontology, conversation_id, principal, footprint, position, plan_digest) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)
        ON CONFLICT(owner, request_id) DO NOTHING RETURNING id, position::text`,
        [randomUUID(), owner, input.requestId, model.document.id, input.conversationId, principal, footprint, position, signature ?? null], client)).rows[0];
      if (row) return { id: row.id, position: row.position, footprint };
      const prior = (await this.db.query<{ id: string; ontology: string; position: string; footprint: SubscriptionFootprint; conversation_id: string }>(
        `SELECT id, ontology, position::text, footprint, conversation_id FROM ${this.db.schema}.change_subscriptions WHERE owner=$1 AND request_id=$2`,
        [owner, input.requestId], client)).rows[0]!;
      // jsonb reorders keys, so the footprints are compared canonically.
      if (prior.ontology !== model.document.id || canonical(prior.footprint) !== canonical(footprint) || prior.conversation_id !== input.conversationId)
        throw new Conflict('Request ID already used with a different subscription');
      return { id: prior.id, position: prior.position, footprint: prior.footprint };
    }));
    try { return await persist(); }
    catch (error) {
      // A concurrent insertion under the watch's repeatable-read snapshot can serialize first.
      if (!footprint.machinery || (error as {code?:string}).code !== '40001') throw error;
      return persist();
    }
  }

  async cancel(access: Access, id: string, machineryOnly = false) {
    z.uuid().parse(id);
    const { rowCount } = await this.db.query(`UPDATE ${this.db.schema}.change_subscriptions SET cancelled_at=now()
      WHERE id=$1 AND owner=$2 AND cancelled_at IS NULL AND (NOT $3 OR footprint ? 'machinery')`, [id, access.principal.owner, machineryOnly]);
    if (!rowCount) throw new NotFound('Subscription is unavailable');
  }

  async list(access: Access) {
    return (await this.db.query(`SELECT id, request_id AS "requestId", conversation_id AS "conversationId", footprint, position::text, created_at AS "createdAt"
      FROM ${this.db.schema}.change_subscriptions WHERE owner=$1 AND cancelled_at IS NULL ORDER BY created_at, id`, [access.principal.owner])).rows;
  }

  /** Read only persisted scanner output. Never advance a subscription or resubmit a task on poll. */
  async eventPage(access: Access, model: PublishedOntology, page: SubscriptionPage) {
    const { owner, clientId } = access.principal;
    const { streamKind, cursor, limit } = page;
    const s = this.db.schema;
    requireScope(access.principal, 'tasks:read');
    return this.db.withOwner(access.actorOwner, () => this.db.transaction(async client => {
      await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY', [], client);
      await access.refresh(client);
      access.requireReadScope(owner);
      const sub = (await this.db.query<Row>(
        `SELECT id, conversation_id, footprint, position::text FROM ${s}.change_subscriptions
         WHERE id=$1 AND owner=$2 AND ontology=$3 AND cancelled_at IS NULL
           AND principal->>'clientId' IS NOT DISTINCT FROM $4::text`,
        [page.subscriptionId, owner, model.document.id, clientId ?? null], client)).rows[0];
      const watch = sub?.footprint.machinery;
      if (!sub || Boolean(watch) !== (streamKind === 'watch_machinery_process')) {
        throw new NotFound('Subscription is unavailable');
      }
      for (const type of sub.footprint.types) access.readMetadata(model, type);
      for (const link of sub.footprint.links) access.definition(model, 'link', link);
      const geofence = sub.footprint.geofence;
      if (geofence && (!model.object(geofence.type).properties[geofence.property]
        || !access.property(model, geofence.type, geofence.property))) {
        throw new PermissionDenied('Geofence property is unavailable');
      }
      if (watch) {
        if (!this.planner || model.release !== watch.release) throw new Conflict('Watched publication changed');
        await this.planner.signature(model, access, watch.object, client);
      }
      const result = await readEventPage(streamKind, sub.id, limit, cursor, async (from, count) =>
        (await this.db.query<InboxWake>(`WITH windows AS MATERIALIZED (
           SELECT task_id, message, request_id, position, ${wakePosition} AS event_position
           FROM ${s}.task_inbox_events
           WHERE ontology=$1 AND owner=$2 AND request_id LIKE 'subscription:%'
             AND split_part(request_id, ':', 2)=$3 AND (${wakePosition}) >= $4::numeric
           ORDER BY event_position LIMIT $5
         )
         SELECT w.*, t.task_kind, t.conversation_id, t.input, t.cognitive_context
         FROM windows w LEFT JOIN ${s}.tasks t ON t.id=w.task_id AND t.owner=$2 AND t.ontology=$1
           AND t.task_kind='foundry_change_wake' AND t.conversation_id=$6
           AND t.input->>'paClient' IS NOT DISTINCT FROM $7::text
         ORDER BY w.event_position`,
        [model.document.id, owner, sub.id, from, count, sub.conversation_id, clientId ?? null], client)).rows,
      row => {
        const entry = parseFoundryChangeWakeTask(row, [row])?.[0];
        const wake = entry?.wake;
        if (!entry || !wake || wake.subscription !== sub.id
            || row.event_position !== wake.commits.after
            || entry.requestId !== `subscription:${sub.id}:${wake.commits.after}`
            || BigInt(wake.commits.through) <= BigInt(wake.commits.after)
            || BigInt(wake.commits.through) > BigInt(sub.position)
            || (wake.event === 'machinery_replanned'
              ? !watch || wake.release !== watch.release || canonical(wake.object) !== canonical(watch.object)
              : watch || wake.types.some(t => !sub.footprint.types.includes(t))
                || wake.links.some(l => !sub.footprint.links.includes(l))
                || wake.geofenceTransitions?.some(t => t.object.type !== geofence?.type))) {
          throw new Conflict('Inconsistent subscription wake');
        }
        const { payload, idempotency_key } = buildMdnAgentsWakeEvent(sub.conversation_id, entry);
        return {
          eventId: idempotency_key, eventType: wake.event, payload,
          ...(watch && { objectType: watch.object.type, objectId: watch.object.id }),
        };
      });
      if (geofence) {
        const graph = new Objects(this.db, model, access, client).withAllowedScopes([owner]);
        for (const { payload } of result.events) {
          if (payload.event !== 'ontology_changes' || !payload.geofence_transitions) continue;
          for (const transition of payload.geofence_transitions) {
            const commit = transition.transition === 'enter' ? payload.commits.through : payload.commits.after;
            const object = await readObjectAsOf(graph, transition.object, { commitSeq: Number(commit) });
            if (object.properties[geofence.property] == null) throw new PermissionDenied('Geofence location is unavailable');
          }
        }
      }
      return result;
    }), { memberAccess: Boolean(access.principal.memberAccess), ontology: model.document.id });
  }

  private async scanMachinery(row: Row, watch: NonNullable<SubscriptionFootprint['machinery']>) {
    const principal = storedPrincipal.parse(row.principal), s = this.db.schema;
    await this.db.transaction(async client => {
      await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
      const locked = await this.db.query(`SELECT 1 FROM ${s}.change_subscriptions
        WHERE id=$1 AND owner=$2 AND position=$3 AND cancelled_at IS NULL FOR UPDATE SKIP LOCKED`,
        [row.id, row.owner, row.position], client);
      if (!locked.rowCount) return;
      const through = await latestCommit(this.db, row.owner, client);
      const change = await this.planner!.inspect(row.ontology, principal, watch, row.position, through, client);
      if (!change) return;
      if ('stopped' in change) {
        await this.db.query(`UPDATE ${s}.change_subscriptions SET cancelled_at=now() WHERE id=$1`, [row.id], client);
        return;
      }
      if (change.signature) {
        await this.planner!.replanSchedules(row.ontology, row.owner, watch, client);
        // The original observation planner owns schedule changes and rechecks its stored authority.
        await this.db.query(`UPDATE ${s}.observation_interests SET next_scan=least(next_scan,now())
          WHERE owner=$1 AND release=$2 AND state='watching' AND ((plan->'object')::text=($3::jsonb)::text OR attached=$3::jsonb)`,
          [row.owner, watch.release, watch.object], client);
        if (change.signature !== row.plan_digest) {
          const message = JSON.stringify({ event: 'machinery_replanned', subscription: row.id, object: watch.object,
            release: watch.release, commits: { after: row.position, through: change.end } });
          await this.tasks.submitChangeWake(principal, { requestId: `subscription:${row.id}:${row.position}`, conversationId: row.conversation_id,
            message }, { ontologyId: row.ontology, expectedRelease: watch.release, transaction: client, maxAttempts: this.resolveWakeMaxAttempts() });
        }
      }
      if (change.end !== row.position || (change.signature !== undefined && change.signature !== row.plan_digest)) {
        await this.db.query(`UPDATE ${s}.change_subscriptions SET position=$2,plan_digest=coalesce($3,plan_digest) WHERE id=$1`,
          [row.id, change.end, change.signature ?? null], client);
      }
    });
  }

  private async evaluateGeofence(
    row: Row,
    principal: z.output<typeof storedPrincipal>,
    geofence: GeofenceWatch,
    after: string,
    through: string,
  ): Promise<{ transitions: GeofenceTransition[]; end: string }> {
    return this.db.transaction(async client => {
      await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
      const model = await this.metadata.active(row.ontology, client);
      const access = await Access.load(this.db, principal, client, [row.ontology]);
      if (
        !model.objects.has(geofence.type) ||
        !access.canRead(model, geofence.type) ||
        !access.property(model, geofence.type, geofence.property)
      ) {
        return { transitions: [], end: through };
      }
      // Shrink commit window if a single burst touched >1000 distinct objects so no transitions are dropped.
      let changed = await changedObjects(this.db, row.owner, model.projection, [geofence.type], client, after, through, {
        commits: 500,
        objects: 1000,
      });
      if (!changed.refs) {
        changed = await changedObjects(this.db, row.owner, model.projection, [geofence.type], client, after, through, {
          commits: 50,
          objects: 1000,
        });
      }
      if (!changed.refs) {
        changed = await changedObjects(this.db, row.owner, model.projection, [geofence.type], client, after, through, {
          commits: 1,
          objects: 10_000,
        });
      }
      const refs = changed.refs ?? [];
      const evalEnd = changed.end;
      const graph = new Objects(this.db, model, access, client);
      const transitions: GeofenceTransition[] = [];
      const readAt = async (ref: ObjectRef, commitSeq: string): Promise<ObjectData | null> => {
        if (BigInt(commitSeq) <= 0n) return null;
        try {
          return await readObjectAsOf(graph, ref, { commitSeq: Number(commitSeq) });
        } catch (error) {
          if (error instanceof NotFound || error instanceof PermissionDenied) return null;
          throw error;
        }
      };
      for (const ref of refs) {
        const beforeObj = await readAt(ref, after);
        const afterObj = await readAt(ref, evalEnd);
        const wasInside = objectInsideGeofence(beforeObj, geofence);
        const isInside = objectInsideGeofence(afterObj, geofence);
        if (!wasInside && isInside && geofence.trigger !== 'exit') {
          transitions.push({ object: ref, transition: 'enter' });
        } else if (wasInside && !isInside && geofence.trigger !== 'enter') {
          transitions.push({ object: ref, transition: 'exit' });
        }
      }
      return { transitions, end: evalEnd };
    });
  }

  /**
   * Checks one due subscription, at most once a second each, and reports whether it claimed one. Commits that touch the
   * footprint wake the subscriber with their window; other commits only advance its position. The position moves only
   * from the value read, in the transaction that submits the wake, so concurrent dispatchers deliver each window once.
   */
  async scanOne(wake?: Date | string | boolean): Promise<boolean> {
    const s = this.db.schema;
    const force = wake === true;
    const notifiedAt = typeof wake === 'string' || wake instanceof Date ? wake : null;
    // Phase 0: read-only candidate discovery so idle subscriptions with zero new commits issue 0 UPDATEs.
    const candidates = (await this.db.query<Row & { last_scan: Date | null }>(`WITH due AS (
        SELECT id, ontology, owner, request_id, conversation_id, principal, footprint, position, plan_digest, last_scan,
          min(last_scan) OVER (PARTITION BY owner) AS owner_last_scan
        FROM ${s}.change_subscriptions
        WHERE cancelled_at IS NULL AND ($1 OR NOT (footprint ? 'machinery'))
          AND ($2 OR last_scan IS NULL OR last_scan<=GREATEST(now()-interval '1 second', COALESCE($3::timestamptz, '-infinity'::timestamptz)))
      )
      SELECT id, ontology, owner, request_id, conversation_id, principal, footprint, position::text, plan_digest, last_scan
      FROM due ORDER BY owner_last_scan NULLS FIRST, last_scan NULLS FIRST, owner, id`,
      [Boolean(this.planner), force, notifiedAt])).rows;
    if (!candidates.length) return false;
    let target: Row | undefined;
    const latestByOwner = new Map<string, string>();
    const activeReleaseByOntology = new Map<string, string | null>();
    for (const row of candidates) {
      if (row.footprint.machinery) {
        let through = latestByOwner.get(row.owner);
        if (through === undefined) {
          through = await this.db.withOwner(row.owner, () => latestCommit(this.db, row.owner, this.db.pool));
          latestByOwner.set(row.owner, through);
        }
        let activeRelease = activeReleaseByOntology.get(row.ontology);
        if (activeRelease === undefined) {
          try {
            activeRelease = (await this.metadata.active(row.ontology)).release;
          } catch (error) {
            if (error instanceof NotFound) activeRelease = null;
            else throw error;
          }
          activeReleaseByOntology.set(row.ontology, activeRelease);
        }
        const releaseChanged = activeRelease !== row.footprint.machinery.release;
        const hasNewCommits = BigInt(through) > BigInt(row.position);
        if (releaseChanged || hasNewCommits) {
          target = row;
          break;
        }
        continue;
      }
      if (force || row.last_scan === null) {
        target = row;
        break;
      }
      let through = latestByOwner.get(row.owner);
      if (through === undefined) {
        through = await this.db.withOwner(row.owner, () => latestCommit(this.db, row.owner, this.db.pool));
        latestByOwner.set(row.owner, through);
      }
      if (BigInt(through) > BigInt(row.position)) {
        target = row;
        break;
      }
    }
    if (!target) return false;
    const claimed = await this.db.transaction(async client => {
      const locked = (await this.db.query<Row>(`SELECT id, ontology, owner, request_id, conversation_id, principal, footprint, position::text, plan_digest
        FROM ${s}.change_subscriptions WHERE id=$1 AND cancelled_at IS NULL
          AND ($2 OR last_scan IS NULL OR last_scan<=GREATEST(now()-interval '1 second', COALESCE($3::timestamptz, '-infinity'::timestamptz)))
        FOR UPDATE SKIP LOCKED`, [target.id, force, notifiedAt], client)).rows[0];
      if (locked) await this.db.query(`UPDATE ${s}.change_subscriptions SET last_scan=now() WHERE id=$1`, [locked.id], client);
      return locked;
    });
    if (!claimed) return false;
    const { owner } = claimed, after = claimed.position;
    await this.db.withOwner(owner, async () => {
      if (claimed.footprint.machinery) {
        try { await this.scanMachinery(claimed, claimed.footprint.machinery); }
        catch (error) {
          // Concurrent schedule or publication changes can require a fresh snapshot. The cursor has not moved.
          if (!(error instanceof Conflict) && !['40001','40P01','55P03'].includes((error as {code?:string}).code ?? '')) throw error;
        }
        return;
      }
      const changes = await this.db.transaction(async client => {
        const through = await latestCommit(this.db, owner, client);
        return BigInt(through) > BigInt(after) ? footprintChanges(this.db, owner, claimed.footprint, client, after, through, claimed.ontology) : undefined;
      });
      if (!changes) return;
      const principal = storedPrincipal.parse(claimed.principal);
      let windowEnd = changes.end;
      let geofenceTransitions: GeofenceTransition[] | undefined;
      const geofence = claimed.footprint.geofence;
      if (geofence && changes.types.includes(geofence.type)) {
        const evaluated = await this.evaluateGeofence(claimed, principal, geofence, after, changes.end);
        windowEnd = evaluated.end;
        geofenceTransitions = evaluated.transitions;
      }
      const advance = async (client: Sql) => {
        const moved = await this.db.query(`UPDATE ${s}.change_subscriptions SET position=$3 WHERE id=$1 AND position=$2 AND cancelled_at IS NULL`,
          [claimed.id, after, windowEnd], client);
        if (!moved.rowCount) throw new Conflict('The subscription moved or was cancelled');
      };
      const nonGeofenceTypes = geofence
        ? (claimed.footprint.pureGeofence ? [] : changes.types.filter(t => t !== geofence.type))
        : changes.types;
      const hasGeofenceWake = Boolean(geofenceTransitions?.length);
      if (!nonGeofenceTypes.length && !changes.links.length && !hasGeofenceWake) {
        await this.db.transaction(advance).catch(error => { if (!(error instanceof Conflict)) throw error; });
        return;
      }
      const wakeTypes = geofence && !hasGeofenceWake ? nonGeofenceTypes : changes.types;
      const wake: ChangeWake = {
        event: 'ontology_changes',
        subscription: claimed.id,
        commits: { after, through: windowEnd },
        types: wakeTypes,
        links: changes.links,
        ...(hasGeofenceWake ? { geofenceTransitions } : {}),
      };
      try {
        // The request ID names the window's start, so a retried or concurrent dispatch of the same window is the same task.
        await this.tasks.submitChangeWake(principal, { requestId: `subscription:${claimed.id}:${after}`, message: JSON.stringify(wake), conversationId: claimed.conversation_id },
          { ontologyId: claimed.ontology, admit: client => advance(client), maxAttempts: this.resolveWakeMaxAttempts() });
      } catch (error) { if (!(error instanceof Conflict)) throw error; }
    });
    return true;
  }
}
