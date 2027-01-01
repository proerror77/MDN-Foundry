import pg from 'pg';
import { join } from 'node:path';
import { configuredArchive } from './log-retention.js';
import { z } from 'zod';
import { Conflict, NotFound, PermissionDenied, digest } from '../core/identity.js';
import { documentChunkType } from '../ontology/documents.js';
import { processLogTarget } from '../ontology/process-definition.js';
import type { ObjectRef } from '../ontology/schema.js';
import type { Database, Sql } from './database.js';
import type { Objects } from './objects.js';
import type { Access } from './access.js';
import type { PublishedOntology } from './published-ontology.js';

export const conflictPolicySchema = z.enum(['user_wins', 'latest_value']);
export type ConflictPolicy = z.infer<typeof conflictPolicySchema>;
export const propertyPoliciesSchema = z.record(z.string().min(1), conflictPolicySchema);
export const sourcePrioritiesSchema = z.record(z.string().min(1), z.array(z.string().min(1)).max(100));
export interface ResolvedSourcePolicy {
  policy: ConflictPolicy;
  propertyPolicies?: Record<string, ConflictPolicy>;
  sourcePriorities?: Record<string, string[]>;
}
type Properties = Record<string, unknown>;
type Override = { value: unknown; at: string };
export interface EditState { overrides: Record<string, Override>; deleted: boolean; created: boolean }
export interface SourceBaseline { source: string; properties: Properties | null; observed_at: unknown }

export function resolveObjectState(
  sources: readonly SourceBaseline[],
  edits: EditState,
  config: ResolvedSourcePolicy,
  allowedFields?: Record<string, unknown>,
): { value: Properties | null; winningSources: Record<string, string> } {
  if (edits.deleted) return { value: null, winningSources: {} };
  let resolved: Properties | null = null;
  const times = new Map<string, number>();
  const bestRank = new Map<string, number>();
  const winningSources: Record<string, string> = {};
  for (const row of sources) {
    if (row.properties === null) continue;
    resolved ??= {};
    const ts = row.observed_at instanceof Date
      ? row.observed_at.getTime()
      : typeof row.observed_at === 'number'
        ? row.observed_at
        : new Date(row.observed_at as string).getTime();
    const time = Number.isFinite(ts) ? ts : -Infinity;
    for (const [field, value] of Object.entries(row.properties)) {
      if (allowedFields && !allowedFields[field]) continue;
      const priorityList = config.sourcePriorities?.[field];
      if (priorityList && priorityList.length > 0) {
        const idx = priorityList.indexOf(row.source);
        const rank = idx === -1 ? Infinity : idx;
        const prevRank = bestRank.get(field);
        if (prevRank === undefined || rank <= prevRank) {
          resolved[field] = value;
          times.set(field, time);
          bestRank.set(field, rank);
          winningSources[field] = row.source;
        }
      } else {
        resolved[field] = value;
        times.set(field, time);
        winningSources[field] = row.source;
      }
    }
  }
  if (edits.created) resolved ??= {};
  if (resolved) {
    for (const [field, edit] of Object.entries(edits.overrides)) {
      if (allowedFields && !allowedFields[field]) continue;
      const fieldPolicy = config.propertyPolicies?.[field] ?? config.policy;
      if (fieldPolicy === 'user_wins' || !times.has(field) || Date.parse(edit.at) > times.get(field)!) {
        resolved[field] = edit.value;
        winningSources[field] = '__user__';
      }
    }
  }
  return { value: resolved, winningSources };
}

export async function initializeEditHistory(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.source_values (
    projection text NOT NULL, owner text NOT NULL, type text NOT NULL, id text NOT NULL,
    source text NOT NULL, properties jsonb, observed_at timestamptz NOT NULL,
    PRIMARY KEY(projection,owner,type,id,source));
    CREATE TABLE IF NOT EXISTS ${db.schema}.object_edits (
      projection text NOT NULL, owner text NOT NULL, type text NOT NULL, id text NOT NULL,
      overrides jsonb NOT NULL DEFAULT '{}', deleted boolean NOT NULL DEFAULT false,
      created boolean NOT NULL DEFAULT false, PRIMARY KEY(projection,owner,type,id));
    CREATE TABLE IF NOT EXISTS ${db.schema}.edit_policies (
      ontology text NOT NULL, type text NOT NULL, policy text NOT NULL CHECK(policy IN('user_wins','latest_value')),
      PRIMARY KEY(ontology,type));
    ALTER TABLE ${db.schema}.edit_policies ADD COLUMN IF NOT EXISTS property_policies jsonb NOT NULL DEFAULT '{}';
    ALTER TABLE ${db.schema}.edit_policies ADD COLUMN IF NOT EXISTS source_priorities jsonb NOT NULL DEFAULT '{}';
    CREATE TABLE IF NOT EXISTS ${db.schema}.edit_history (
      sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, projection text NOT NULL, release text NOT NULL,
      owner text NOT NULL, type text NOT NULL, id text NOT NULL, operation text NOT NULL,
      source text, before_values jsonb, after_values jsonb, actor text NOT NULL,
      happened_at timestamptz NOT NULL DEFAULT clock_timestamp());
    ALTER TABLE ${db.schema}.edit_history ADD COLUMN IF NOT EXISTS action text;
    ALTER TABLE ${db.schema}.edit_history ADD COLUMN IF NOT EXISTS request_id text;
    ALTER TABLE ${db.schema}.edit_history ADD COLUMN IF NOT EXISTS task_id text;
    ALTER TABLE ${db.schema}.edit_history ADD COLUMN IF NOT EXISTS observed_at timestamptz;
    ALTER TABLE ${db.schema}.edit_history ADD COLUMN IF NOT EXISTS executor_kind text;
    ALTER TABLE ${db.schema}.edit_history ADD COLUMN IF NOT EXISTS executor_id text;
    ALTER TABLE ${db.schema}.edit_history ADD COLUMN IF NOT EXISTS index_tx text;
    ALTER TABLE ${db.schema}.edit_history ADD COLUMN IF NOT EXISTS winning_sources jsonb;
    ALTER TABLE ${db.schema}.edit_history ADD COLUMN IF NOT EXISTS valid_from timestamptz;
    ALTER TABLE ${db.schema}.edit_history ADD COLUMN IF NOT EXISTS valid_to timestamptz;
    ALTER TABLE ${db.schema}.edit_history ADD COLUMN IF NOT EXISTS supersedes_sequence bigint;
    CREATE INDEX IF NOT EXISTS edit_history_object ON ${db.schema}.edit_history(owner,type,id,sequence);
    CREATE INDEX IF NOT EXISTS edit_history_process_cursor ON ${db.schema}.edit_history(owner,type,sequence);
    CREATE INDEX IF NOT EXISTS edit_history_bitemporal ON ${db.schema}.edit_history(owner,projection,type,id,happened_at,sequence);`);
  await initializeChangeJournal(db);
}

/**
 * Numbers committed changes per owner in commit order. History rows record their transaction. At COMMIT a deferred
 * trigger takes a per-owner lock and numbers the transaction in change_commits; the lock is released only after the
 * commit is visible. A reader that sees commit N of an owner therefore also sees every earlier commit of that owner and
 * can follow commit numbers without blocking writers. History written before the journal existed has no transaction;
 * change_journal records where it ends, and readers consume it in sequence order first.
 */
async function initializeChangeJournal(db: Database) {
  const s = db.schema, relation = (name: string) => pg.escapeLiteral(`${s}.${name}`);
  // The key matches db.lockKey('change-commit', owner).
  const lockPrefix = pg.escapeLiteral(db.lockKey('change-commit').slice(0, -1) + ',');
  await db.query(`CREATE TABLE IF NOT EXISTS ${s}.change_journal(
      singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton), legacy_end bigint NOT NULL);
    DO $install$ BEGIN
      IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=${relation('edit_history')}::regclass AND attname='xact' AND NOT attisdropped) THEN
        -- Existing rows keep a NULL transaction. The table lock keeps writers out until the boundary is recorded.
        ALTER TABLE ${s}.edit_history ADD COLUMN xact xid8;
        ALTER TABLE ${s}.edit_history ALTER COLUMN xact SET DEFAULT pg_current_xact_id();
        INSERT INTO ${s}.change_journal(legacy_end) SELECT coalesce(max(sequence),0) FROM ${s}.edit_history;
      END IF;
    END $install$;
    CREATE INDEX IF NOT EXISTS edit_history_commit ON ${s}.edit_history(xact,type,sequence) WHERE xact IS NOT NULL;
    CREATE TABLE IF NOT EXISTS ${s}.link_history (
      sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, projection text NOT NULL, release text NOT NULL, owner text NOT NULL,
      type text NOT NULL, from_type text NOT NULL, from_id text NOT NULL, to_type text NOT NULL, to_id text NOT NULL,
      operation text NOT NULL CHECK (operation IN ('link','unlink')), source text, actor text NOT NULL, action text,
      request_id text, task_id text, executor_kind text, executor_id text,
      happened_at timestamptz NOT NULL DEFAULT clock_timestamp(), xact xid8 NOT NULL DEFAULT pg_current_xact_id());
    ALTER TABLE ${s}.link_history ADD COLUMN IF NOT EXISTS valid_from timestamptz;
    ALTER TABLE ${s}.link_history ADD COLUMN IF NOT EXISTS valid_to timestamptz;
    ALTER TABLE ${s}.link_history ADD COLUMN IF NOT EXISTS supersedes_sequence bigint;
    ALTER TABLE ${s}.link_history ADD COLUMN IF NOT EXISTS from_scope text;
    ALTER TABLE ${s}.link_history ADD COLUMN IF NOT EXISTS to_scope text;
    CREATE INDEX IF NOT EXISTS link_history_from ON ${s}.link_history(owner,from_type,from_id,sequence);
    CREATE INDEX IF NOT EXISTS link_history_to ON ${s}.link_history(owner,to_type,to_id,sequence);
    CREATE INDEX IF NOT EXISTS link_history_commit ON ${s}.link_history(xact,type);
    CREATE TABLE IF NOT EXISTS ${s}.change_commits (owner text NOT NULL, xact xid8 NOT NULL,
      commit_seq bigint GENERATED ALWAYS AS IDENTITY, committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
      PRIMARY KEY(owner,xact));
    CREATE UNIQUE INDEX IF NOT EXISTS change_commits_order ON ${s}.change_commits(owner,commit_seq);
    -- The query kernel's Funnel finds new commits across owners by number.
    CREATE INDEX IF NOT EXISTS change_commits_sequence ON ${s}.change_commits(commit_seq);
    CREATE OR REPLACE FUNCTION ${s}.record_change_commit() RETURNS trigger LANGUAGE plpgsql AS $journal$
    DECLARE prior text := current_setting('eigos.owner', true);
    BEGIN
      IF NEW.xact IS NULL THEN RETURN NULL; END IF;
      -- The row passed owner isolation when it was written. The commit may run after the owner context was restored.
      PERFORM set_config('eigos.owner', NEW.owner, true);
      IF NOT EXISTS (SELECT 1 FROM ${s}.change_commits WHERE owner=NEW.owner AND xact=NEW.xact) THEN
        -- Held until the transaction ends, so this owner's next commit is numbered after this one is visible.
        PERFORM pg_advisory_xact_lock(hashtextextended(${lockPrefix} || to_json(NEW.owner)::text || ']', 0));
        INSERT INTO ${s}.change_commits(owner,xact) VALUES (NEW.owner,NEW.xact);
        PERFORM pg_notify('eigos_changes', to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'));
      END IF;
      PERFORM set_config('eigos.owner', coalesce(prior, ''), true);
      RETURN NULL;
    END $journal$;
    CREATE OR REPLACE FUNCTION ${s}.journal_cascaded_object_links() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $cascade$
    DECLARE
      cascade_release text;
      cascade_actor text := COALESCE(nullif(pg_catalog.current_setting('eigos.owner', true), ''), OLD.owner);
      ts timestamptz := pg_catalog.clock_timestamp();
    BEGIN
      IF NOT EXISTS (
        SELECT 1 FROM ${s}.links l
        WHERE l.projection = OLD.projection
          AND ((l.from_owner = OLD.owner AND l.from_type = OLD.type AND l.from_id = OLD.id)
            OR (l.to_owner = OLD.owner AND l.to_type = OLD.type AND l.to_id = OLD.id))
        LIMIT 1
      ) THEN
        RETURN OLD;
      END IF;
      SELECT r.digest INTO cascade_release
      FROM ${s}.releases r
      WHERE r.projection = OLD.projection
      ORDER BY CASE WHEN r.state = 'active' THEN 0 ELSE 1 END, r.created_at DESC
      LIMIT 1;
      IF cascade_release IS NOT NULL THEN
        WITH deleted_links AS (
          DELETE FROM ${s}.links l
          WHERE l.projection = OLD.projection
            AND ((l.from_owner = OLD.owner AND l.from_type = OLD.type AND l.from_id = OLD.id)
              OR (l.to_owner = OLD.owner AND l.to_type = OLD.type AND l.to_id = OLD.id))
          RETURNING l.owner, l.type, l.from_type, l.from_id, l.to_type, l.to_id, l.from_scope, l.to_scope
        )
        INSERT INTO ${s}.link_history(
          projection, release, owner, type, from_type, from_id, to_type, to_id,
          operation, actor, valid_from, valid_to, from_scope, to_scope
        )
        SELECT OLD.projection, cascade_release, dl.owner, dl.type, dl.from_type, dl.from_id, dl.to_type, dl.to_id,
          'unlink', cascade_actor, ts, NULL, dl.from_scope, dl.to_scope
        FROM deleted_links dl;
      END IF;
      RETURN OLD;
    END $cascade$;
    DO $install$ BEGIN
      IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid=${relation('edit_history')}::regclass AND tgname='record_edit_commit') THEN
        CREATE CONSTRAINT TRIGGER record_edit_commit AFTER INSERT ON ${s}.edit_history DEFERRABLE INITIALLY DEFERRED
          FOR EACH ROW EXECUTE FUNCTION ${s}.record_change_commit();
      END IF;
      IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid=${relation('link_history')}::regclass AND tgname='record_link_commit') THEN
        CREATE CONSTRAINT TRIGGER record_link_commit AFTER INSERT ON ${s}.link_history DEFERRABLE INITIALLY DEFERRED
          FOR EACH ROW EXECUTE FUNCTION ${s}.record_change_commit();
      END IF;
      IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid=${relation('objects')}::regclass AND tgname='journal_cascaded_object_links') THEN
        CREATE TRIGGER journal_cascaded_object_links BEFORE DELETE ON ${s}.objects
          FOR EACH ROW EXECUTE FUNCTION ${s}.journal_cascaded_object_links();
      END IF;
    END $install$;`);
}

/**
 * Journals the relationships a statement's CTE returned (type, from_type, from_id, to_type, to_id), with the
 * graph's change identity. Appends its parameters to `values`; `projection` and `owner` are placeholders already bound.
 */
export function journalLinks(graph: Objects, operation: 'link' | 'unlink', rows: string, projection: string, owner: string,
  values: unknown[], source: string | null = null, validFrom: string | null = null, validTo: string | null = null) {
  const bind = (value: unknown) => { values.push(value); return '$' + values.length; };
  const { change } = graph;
  const validFromExpr = validFrom !== null ? `${bind(validFrom)}::timestamptz` : 'clock_timestamp()';
  const validToExpr = validTo !== null ? `${bind(validTo)}::timestamptz` : 'NULL::timestamptz';
  return `INSERT INTO ${graph.db.schema}.link_history(projection,release,owner,type,from_type,from_id,to_type,to_id,
      operation,source,actor,action,request_id,task_id,executor_kind,executor_id,valid_from,valid_to,from_scope,to_scope)
    SELECT ${projection},${bind(graph.model.release)},${owner},type,from_type,from_id,to_type,to_id,${bind(operation)},${bind(source)},
      ${bind(graph.access.actorOwner)},${bind(change?.action ?? null)},${bind(change?.requestId ?? null)},${bind(change?.taskId ?? null)},
      ${bind(change?.executor?.kind ?? null)},${bind(change?.executor?.id ?? null)},${validFromExpr},${validToExpr},from_scope,to_scope FROM ${rows}`;
}

export async function setConflictPolicy(
  db: Database,
  access: Access,
  model: PublishedOntology,
  type: string,
  policy: unknown,
  options?: { propertyPolicies?: Record<string, ConflictPolicy>; sourcePriorities?: Record<string, string[]> },
) {
  const objectDef = model.object(type);
  const parsedPolicy = conflictPolicySchema.parse(policy);
  // An omitted map keeps the stored one, so changing the default policy cannot erase field rules; {} clears a map.
  const parsedPropertyPolicies = options?.propertyPolicies === undefined ? undefined : propertyPoliciesSchema.parse(options.propertyPolicies);
  const parsedSourcePriorities = options?.sourcePriorities === undefined ? undefined : sourcePrioritiesSchema.parse(options.sourcePriorities);
  for (const prop of [...Object.keys(parsedPropertyPolicies ?? {}), ...Object.keys(parsedSourcePriorities ?? {})]) {
    if (!objectDef.properties[prop]) throw new Conflict(`Unknown property "${prop}" on object type "${type}"`);
  }
  await access.refresh(undefined, [model.document.id]);
  access.require(model.document.id, 'manage_definition', model.document.id);
  const stored = await db.transaction(async client => {
    await access.refresh(client, [model.document.id]);
    return (await db.query(`INSERT INTO ${db.schema}.edit_policies AS stored(ontology,type,policy,property_policies,source_priorities)
      VALUES($1,$2,$3,COALESCE($4::jsonb,'{}'::jsonb),COALESCE($5::jsonb,'{}'::jsonb))
      ON CONFLICT(ontology,type) DO UPDATE SET policy=excluded.policy,
        property_policies=COALESCE($4::jsonb,stored.property_policies),source_priorities=COALESCE($5::jsonb,stored.source_priorities)
      RETURNING property_policies,source_priorities`,
      [model.document.id, type, parsedPolicy,
        parsedPropertyPolicies === undefined ? null : JSON.stringify(parsedPropertyPolicies),
        parsedSourcePriorities === undefined ? null : JSON.stringify(parsedSourcePriorities)], client)).rows[0]!;
  });
  return {
    type,
    policy: parsedPolicy,
    propertyPolicies: stored.property_policies as Record<string, ConflictPolicy>,
    sourcePriorities: stored.source_priorities as Record<string, string[]>,
  };
}

function requireTransaction(graph: Objects) {
  if (graph.client === graph.db.pool) throw new Conflict('Edit history must share the object transaction');
}

type ObjectEdit = {
  ref: ObjectRef; before: Properties | null; after: Properties | null;
  changedFields?: Properties; kind: 'create' | 'edit' | 'delete';
};

/** Called after the live mutation, in the same transaction. Scenario deltas are journaled when merged. */
export async function recordObjectEdit(graph: Objects, ref: ObjectRef, before: Properties | null, after: Properties | null, changedFields?: Properties, kind: 'create' | 'edit' | 'delete' = 'edit') {
  if (graph.model.scenario) return;
  await recordObjectEdits(graph, [{ ref, before, after, changedFields, kind }]);
}

/** Unique live edits in an Action, with the same source baselines and overrides as individual writes. */
export async function recordObjectEdits(graph: Objects, edits: readonly ObjectEdit[]) {
  if (!edits.length) return;
  if (graph.model.scenario) throw new Conflict('Bulk edit history requires the live projection');
  requireTransaction(graph);
  const seen = new Set<string>();
  const unique = edits.every(edit => {
    const key = objectKey(edit.ref);
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
  if (!unique) {
    for (const edit of edits) await recordObjectEdits(graph, [edit]);
    return;
  }
  const { db, client, model, change, owner } = graph;
  const rows = edits.map((edit, ordinal) => ({
    type: edit.ref.type,
    id: edit.ref.id,
    operation: edit.kind,
    before_values: edit.before,
    after_values: edit.after,
    changed_overrides: edit.after
      ? Object.fromEntries(Object.entries(edit.changedFields ?? edit.after).map(([field, fieldValue]) => [
        field,
        fieldValue === undefined ? {} : { value: fieldValue },
      ]))
      : null,
    bitemporal: Boolean(model.object(edit.ref.type).bitemporal),
    ordinal,
  }));
  const legacyCte = edits.some(edit => edit.before !== null)
    ? `, legacy AS (
      INSERT INTO ${db.schema}.source_values(projection,owner,type,id,source,properties,observed_at)
      SELECT $1,$2,i.type,i.id,'__legacy__',i.before_values,'-infinity'::timestamptz
      FROM input i
      WHERE i.before_values IS NOT NULL AND NOT EXISTS (SELECT 1 FROM ${db.schema}.source_values s
        WHERE s.projection=$1 AND s.owner=$2 AND s.type=i.type AND s.id=i.id)
      ON CONFLICT DO NOTHING
    )`
    : '';
  await db.query(`WITH now_ts AS MATERIALIZED (
      SELECT clock_timestamp() AS raw_at
    ), ts AS MATERIALIZED (
      SELECT raw_at, to_char(raw_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS at FROM now_ts
    ), input AS MATERIALIZED (
      SELECT r.type,r.id,r.operation,r.before_values,r.after_values,r.changed_overrides,r.bitemporal,r.ordinal
      FROM jsonb_to_recordset($3::jsonb)
        AS r(type text,id text,operation text,before_values jsonb,after_values jsonb,changed_overrides jsonb,bitemporal boolean,ordinal integer)
    )${legacyCte}, upserted_edits AS (
      INSERT INTO ${db.schema}.object_edits AS prior(projection,owner,type,id,overrides,deleted,created)
      SELECT $1,$2,i.type,i.id,
        CASE WHEN i.changed_overrides IS NULL THEN '{}'::jsonb
          ELSE COALESCE((SELECT jsonb_object_agg(kv.key,kv.value || jsonb_build_object('at',ts.at))
            FROM jsonb_each(i.changed_overrides) AS kv(key,value)),'{}'::jsonb) END,
        (i.after_values IS NULL),
        (i.operation='create')
      FROM input i CROSS JOIN ts
      ORDER BY i.type,i.id
      ON CONFLICT(projection,owner,type,id) DO UPDATE SET
        overrides=CASE WHEN excluded.created THEN excluded.overrides ELSE prior.overrides || excluded.overrides END,
        deleted=excluded.deleted,
        created=CASE WHEN excluded.created THEN true ELSE prior.created END
    )
    INSERT INTO ${db.schema}.edit_history(projection,owner,type,id,release,operation,before_values,after_values,
      actor,action,request_id,task_id,executor_kind,executor_id,valid_from)
    SELECT $1,$2,i.type,i.id,$4,i.operation,i.before_values,i.after_values,$10,$5,$6,$7,$8,$9,
      CASE WHEN i.bitemporal THEN ts.raw_at ELSE NULL END
    FROM input i CROSS JOIN ts
    ORDER BY i.ordinal`,
  [model.projection, owner, JSON.stringify(rows), model.release, change?.action ?? null, change?.requestId ?? null,
    change?.taskId ?? null, change?.executor?.kind ?? null, change?.executor?.id ?? null, graph.access.actorOwner], client);
}

/** One source observation of an object, with the stored value it may replace. */
export interface SourceObservation { ref: ObjectRef; incoming: Properties | null; before: Properties | null }
/** The value to store for an observed object. A stale observation leaves the stored value current. */
export interface ResolvedSource { value: Properties | null; current: boolean }
type Baseline = { source: string; properties: Properties | null; observed_at: unknown };

const objectKey = (ref: { type: string; id: string }) => JSON.stringify([ref.type, ref.id]);
const keyRows = (refs: readonly ObjectRef[]) => JSON.stringify(refs.map(({ type, id }) => ({ type, id })));

/**
 * Persists the source baselines of a batch and resolves each object with its user edits, in input order.
 * Each object needs the same decisions as a single observation; the statements are shared by the batch.
 * The caller writes the returned object values in the same transaction.
 */
export async function resolveSourceEdits(graph: Objects, observations: readonly SourceObservation[], source = 'default', observedAt?: string): Promise<ResolvedSource[]> {
  requireTransaction(graph);
  if (graph.model.scenario) throw new Conflict('Source ingestion requires the live projection');
  if (!observations.length) return [];
  const { db, model, client, change } = graph, scope = [model.projection, graph.owner];
  const matching = (alias: string) => `JOIN jsonb_to_recordset($3::jsonb) AS k(type text,id text) ON ${alias}.type=k.type AND ${alias}.id=k.id
    WHERE ${alias}.projection=$1 AND ${alias}.owner=$2`;
  const group = (rows: (Baseline & { type: string; id: string })[]) => {
    const grouped = new Map<string, Baseline[]>();
    for (const row of rows) grouped.set(objectKey(row), [...grouped.get(objectKey(row)) ?? [], row]);
    return grouped;
  };
  const keys = keyRows(observations.map(item => item.ref));
  const baselines = group((await db.query(`SELECT s.type,s.id,s.source,s.properties,s.observed_at FROM ${db.schema}.source_values s ${matching('s')}`,
    [...scope, keys], client)).rows as (Baseline & { type: string; id: string })[]);
  const edits = new Map((await db.query(`SELECT e.type,e.id,e.overrides,e.deleted,e.created FROM ${db.schema}.object_edits e ${matching('e')}`,
    [...scope, keys], client)).rows.map(row => [objectKey(row as { type: string; id: string }),
    { overrides: row.overrides, deleted: row.deleted, created: row.created } as EditState]));
  const now = new Date().toISOString();
  const plans = observations.map(item => {
    const key = objectKey(item.ref), rows = baselines.get(key) ?? [];
    const state = edits.get(key) ?? { overrides: {}, deleted: false, created: false };
    const candidateTime = observedAt ?? (typeof item.incoming?.observedAt === 'string' ? item.incoming.observedAt : now);
    const observed = z.iso.datetime({offset:true}).parse(candidateTime);
    let prior: Baseline | undefined = rows.find(row => row.source === source), legacy: Baseline | undefined;
    // An upgraded row has no source history yet. Retain its observed time before handling the first refresh or deletion.
    if (!prior && item.before && !state.created && rows.every(row => row.source === '__legacy__')) {
      const baseline = rows.find(row => row.source === '__legacy__')?.properties ?? item.before;
      const timestamp = z.iso.datetime({offset:true}).safeParse(baseline.observedAt);
      if (timestamp.success) prior = legacy = { source, properties: baseline, observed_at: timestamp.data };
    }
    const priorTime = prior && new Date(prior.observed_at as string).getTime();
    const stale = priorTime !== undefined && priorTime > Date.parse(observed);
    if (!stale && prior && priorTime === Date.parse(observed) && digest(prior.properties) !== digest(item.incoming))
      throw new Conflict('One source timestamp contains conflicting object data');
    return { item, key, observed, state, stale, legacy };
  });
  const current = plans.filter(plan => !plan.stale);
  const baselineRows = [
    ...current.map(plan => ({ ...plan.item.ref, properties: plan.item.incoming, observed_at: plan.observed })),
    // A stale observation keeps the stored value, but an upgraded row records the baseline it was compared with.
    ...plans.filter(plan => plan.stale && plan.legacy).map(plan => ({ ...plan.item.ref, ...plan.legacy! })),
  ].map(({ type, id, properties, observed_at }) => ({ type, id, properties, observed_at }));
  if (current.length) await db.query(`DELETE FROM ${db.schema}.source_values s USING jsonb_to_recordset($3::jsonb) AS k(type text,id text)
    WHERE s.projection=$1 AND s.owner=$2 AND s.type=k.type AND s.id=k.id AND s.source='__legacy__'`,
    [...scope, keyRows(current.map(plan => plan.item.ref))], client);
  if (baselineRows.length) await db.query(`INSERT INTO ${db.schema}.source_values(projection,owner,type,id,source,properties,observed_at)
    SELECT $1,$2,r.type,r.id,$3,r.properties,r.observed_at FROM jsonb_to_recordset($4::jsonb) AS r(type text,id text,properties jsonb,observed_at timestamptz)
    ON CONFLICT(projection,owner,type,id,source) DO UPDATE SET properties=excluded.properties,observed_at=excluded.observed_at`,
    [...scope, source, JSON.stringify(baselineRows)], client);
  const resolving = current.filter(plan => !plan.state.deleted);
  const merged = resolving.length ? group((await db.query(`SELECT s.type,s.id,s.properties,s.observed_at,s.source FROM ${db.schema}.source_values s ${matching('s')}
    ORDER BY s.type,s.id,s.observed_at,s.source`, [...scope, keyRows(resolving.map(plan => plan.item.ref))], client)).rows as (Baseline & { type: string; id: string })[]) : new Map<string, Baseline[]>();
  const types = [...new Set(resolving.map(plan => plan.item.ref.type))];
  const policies = new Map<string, ResolvedSourcePolicy>(types.length ? (await db.query(
    `SELECT type,policy,property_policies,source_priorities FROM ${db.schema}.edit_policies WHERE ontology=$1 AND type=ANY($2::text[])`,
    [model.document.id, types], client)).rows.map(row => [String(row.type), {
      policy: String(row.policy) as ConflictPolicy,
      propertyPolicies: (row.property_policies ?? {}) as Record<string, ConflictPolicy>,
      sourcePriorities: (row.source_priorities ?? {}) as Record<string, string[]>,
    }]) : []);
  const indexTx = change?.executor?.kind === 'indexer' ? change.requestId ?? null : null;
  const history: {
    position: number; type: string; id: string; operation: string; before_values: Properties | null; after_values: Properties | null;
    observed_at: string; index_tx: string | null; winning_sources: Record<string, string> | null;
    valid_from: string | null; valid_to: string | null; supersedes_sequence: string | null;
  }[] = [];
  const results: ResolvedSource[] = [];
  for (const { item, key, observed, state, stale } of plans) {
    const { ref } = item;
    const objectDef = model.object(ref.type);
    const bitemporal = Boolean(objectDef.bitemporal);
    if (stale) {
      // P4C Bi-temporal: preserve late-arriving historical evidence immutably in edit_history
      // without overwriting newer live object state!
      if (bitemporal) {
        const nextRow = (await db.query<{ sequence: string; valid_from: Date | null; observed_at: Date | null; happened_at: Date }>(
          `SELECT sequence::text, valid_from, observed_at, happened_at FROM ${db.schema}.edit_history
            WHERE projection=$1 AND owner=$2 AND type=$3 AND id=$4 AND coalesce(valid_from, observed_at, happened_at) > $5::timestamptz
            ORDER BY coalesce(valid_from, observed_at, happened_at) ASC, sequence ASC LIMIT 1`,
          [model.projection, graph.owner, ref.type, ref.id, observed],
          client,
        )).rows[0];
        const prevRow = (await db.query<{ sequence: string }>(
          `SELECT sequence::text FROM ${db.schema}.edit_history
            WHERE projection=$1 AND owner=$2 AND type=$3 AND id=$4 AND coalesce(valid_from, observed_at, happened_at) <= $5::timestamptz
            ORDER BY sequence DESC LIMIT 1`,
          [model.projection, graph.owner, ref.type, ref.id, observed],
          client,
        )).rows[0];
        const nextBound = nextRow ? (nextRow.valid_from ?? nextRow.observed_at ?? nextRow.happened_at).toISOString() : null;
        const parsedIncoming = item.incoming ? model.parseObject(ref, item.incoming) : null;
        history.push({
          position: history.length,
          type: ref.type,
          id: ref.id,
          operation: 'bitemporal_backfill',
          before_values: null,
          after_values: parsedIncoming,
          observed_at: observed,
          index_tx: indexTx,
          winning_sources: parsedIncoming ? Object.fromEntries(Object.keys(parsedIncoming).map(k => [k, source])) : null,
          valid_from: observed,
          valid_to: nextBound,
          supersedes_sequence: prevRow?.sequence ?? null,
        });
      }
      results.push({ value: item.before, current: false });
      continue;
    }
    const fields = objectDef.properties;
    const policyConfig: ResolvedSourcePolicy = policies.get(ref.type) ?? { policy: 'user_wins' };
    const outcome = resolveObjectState(merged.get(key) ?? [], state, policyConfig, fields);
    let resolved = outcome.value;
    if (resolved) resolved = model.parseObject(ref, resolved);
    if (digest(item.before) !== digest(resolved)) {
      history.push({
        position: history.length, type: ref.type, id: ref.id, operation: 'source',
        before_values: item.before, after_values: resolved, observed_at: observed,
        index_tx: indexTx, winning_sources: resolved ? outcome.winningSources : null,
        valid_from: bitemporal ? observed : null, valid_to: null, supersedes_sequence: null,
      });
    }
    results.push({ value: resolved, current: true });
  }
  if (history.length) await db.query(`INSERT INTO ${db.schema}.edit_history(projection,owner,type,id,release,operation,source,before_values,after_values,actor,action,request_id,task_id,observed_at,executor_kind,executor_id,index_tx,winning_sources,valid_from,valid_to,supersedes_sequence)
    SELECT $1,$2,h.type,h.id,$3,h.operation,$4,h.before_values,h.after_values,$5,$6,$7,$8,h.observed_at,$9,$10,h.index_tx,h.winning_sources,h.valid_from,h.valid_to,h.supersedes_sequence::bigint
    FROM jsonb_to_recordset($11::jsonb) AS h(position integer,type text,id text,operation text,before_values jsonb,after_values jsonb,observed_at timestamptz,index_tx text,winning_sources jsonb,valid_from timestamptz,valid_to timestamptz,supersedes_sequence text) ORDER BY h.position`,
    [...scope, model.release, source, graph.access.actorOwner, change?.action ?? null, change?.requestId ?? null, change?.taskId ?? null,
      change?.executor?.kind ?? null, change?.executor?.id ?? null, JSON.stringify(history)], client);
  return results;
}

type HistoryRow = { sequence: string; operation: string; source: string | null; before_values: Properties | null; after_values: Properties | null;
  actor: string; happened_at: Date; release: string; action: string | null; request_id: string | null; task_id: string | null;
  observed_at: Date | null; executor_kind: string | null; executor_id: string | null; index_tx?: string | null; winning_sources?: Record<string, string> | null };

export class EditHistory {
  /** `archive` reads history that commit log retention archived; without it, only the tables' history is read. */
  constructor(private readonly db: Database, private readonly archive = configuredArchive()) {}
  async read(graph: Objects, ref: ObjectRef, after = '0', limit = 100) {
    z.string().regex(/^\d+$/).parse(after); z.number().int().min(1).max(100).parse(limit);
    const scopes = graph.readScopesForTypes([ref.type]);
    let historyOwner: string | undefined;
    let deleted = false;
    try {
      await graph.read(ref);
      historyOwner = graph.lastReadOwnerFor(ref) ?? await graph.readScopeOwner(ref);
    } catch (error) {
      if (!(error instanceof NotFound)) throw error;
      if (ref.type === documentChunkType || processLogTarget(graph.model, ref.type)) throw error;
      graph.access.read(graph.model, ref.type);
      if (!scopes.length) throw error;
      const tombstone = (await this.db.query<{ owner: string; operation: string; before_values: Properties | null; after_values: Properties | null }>(
        `SELECT DISTINCT ON (h.owner) h.owner,h.operation,h.before_values,h.after_values
          FROM ${this.db.schema}.edit_history h JOIN ${this.db.schema}.releases r ON r.digest=h.release
          WHERE r.body->>'id'=$1 AND h.owner=ANY($2::text[]) AND h.type=$3 AND h.id=$4 AND h.operation<>'bitemporal_backfill'
          ORDER BY h.owner, h.sequence DESC`,
        [graph.model.document.id, scopes, ref.type, ref.id], graph.client)).rows
        .sort((a, b) => scopes.indexOf(a.owner) - scopes.indexOf(b.owner))[0];
      if (!tombstone || tombstone.after_values !== null) throw error;
      historyOwner = tombstone.owner;
      let lastProperties = tombstone.before_values as Properties | null;
      if (!lastProperties) {
        const prior = (await this.db.query(`SELECT COALESCE(h.after_values,h.before_values) AS snapshot
          FROM ${this.db.schema}.edit_history h JOIN ${this.db.schema}.releases r ON r.digest=h.release
          WHERE r.body->>'id'=$1 AND h.owner=$2 AND h.type=$3 AND h.id=$4 AND h.operation<>'bitemporal_backfill'
            AND (h.after_values IS NOT NULL OR h.before_values IS NOT NULL)
          ORDER BY h.sequence DESC LIMIT 1`,
          [graph.model.document.id, historyOwner, ref.type, ref.id], graph.client)).rows[0];
        lastProperties = (prior?.snapshot as Properties | null) ?? null;
      }
      if (lastProperties) {
        if (!graph.access.rowAllowed(graph.model, ref.type, lastProperties)) {
          throw new PermissionDenied('Object policy denied access');
        }
        graph.access.maskHistoricalSnapshot(graph.model, ref.type, lastProperties);
      } else if (graph.access.hasObjectPolicy(graph.model, ref.type)) {
        throw new PermissionDenied('Object policy denied access');
      }
      deleted = true;
    }
    const targetOwner = historyOwner ?? graph.owner;
    const live = (await this.db.query<HistoryRow>(`SELECT h.sequence::text,h.operation,h.source,h.before_values,h.after_values,h.actor,h.happened_at,h.release,h.action,h.request_id,h.task_id,h.observed_at,h.executor_kind,h.executor_id,h.index_tx,h.winning_sources
      FROM ${this.db.schema}.edit_history h JOIN ${this.db.schema}.releases r ON r.digest=h.release
      WHERE r.body->>'id'=$1 AND h.owner=$2 AND h.type=$3 AND h.id=$4 AND h.sequence>$5::bigint ORDER BY h.sequence LIMIT $6`,[graph.model.document.id,targetOwner,ref.type,ref.id,after,limit+1],graph.client)).rows;
    const { rows: archived, unavailable } = await this.archived(graph, targetOwner, ref, after, limit + 1);
    // Archived and kept rows can interleave at a month's edge, so the page takes the lowest sequences of both.
    const rows = [...archived, ...live].sort((a, b) => Number(BigInt(a.sequence) - BigInt(b.sequence))).slice(0, limit + 1);
    const mask = (properties: Properties | null) => properties
      ? (deleted ? graph.access.maskHistoricalSnapshot(graph.model, ref.type, properties) : graph.maskSnapshot(ref, properties))
      : null;
    const items = rows.slice(0,limit).map(row => ({ sequence: row.sequence, operation: row.operation, source: row.source, before: mask(row.before_values), after: mask(row.after_values), actor: row.actor, at: row.happened_at, release: row.release,
      action: row.action, requestId: row.request_id, taskId: row.task_id, observedAt: row.observed_at,
      indexTx: row.index_tx ?? (row.executor_kind === 'indexer' ? row.request_id : null),
      winningSources: row.winning_sources ?? null,
      executor: row.executor_kind && row.executor_id ? { kind: row.executor_kind, id: row.executor_id } : null }));
    await graph.access.refresh(graph.client, [graph.model.document.id]);
    return { items, cursor: rows.length > limit ? items.at(-1)!.sequence : undefined, ...(unavailable ? { archive: 'unavailable' as const } : {}) };
  }

  /** The object's archived history after `after`, in this ontology's releases, as the tables would return it. */
  private async archived(graph: Objects, targetOwner: string, ref: ObjectRef, after: string, take: number): Promise<{ rows: HistoryRow[]; unavailable?: true }> {
    const s = this.db.schema;
    const files = (await this.db.query<{ path: string }>(`SELECT path FROM ${s}.log_archives
      WHERE owner=$1 AND table_name='edit_history' AND last_key>$2::bigint ORDER BY month`, [targetOwner, after], graph.client)).rows;
    if (!files.length) return { rows: [] };
    if (!this.archive) return { rows: [], unavailable: true };
    const found = await this.archive.codec.read('edit_history', { owner: targetOwner, type: ref.type, id: ref.id, after, limit: String(take) },
      files.map(file => join(this.archive!.dir, file.path)));
    const releases = new Set((await this.db.query<{ digest: string }>(`SELECT digest FROM ${s}.releases WHERE body->>'id'=$1 AND digest=ANY($2::text[])`,
      [graph.model.document.id, [...new Set(found.map(row => row.release!))]], graph.client)).rows.map(row => row.digest));
    const json = (text: string | null | undefined) => text == null ? null : JSON.parse(text) as Properties;
    return { rows: found.filter(row => releases.has(row.release!)).map(row => ({
      sequence: row.sequence!, operation: row.operation!, source: row.source ?? null, before_values: json(row.before_values), after_values: json(row.after_values),
      actor: row.actor!, happened_at: new Date(row.happened_at!), release: row.release!, action: row.action ?? null, request_id: row.request_id ?? null,
      task_id: row.task_id ?? null, observed_at: row.observed_at == null ? null : new Date(row.observed_at), executor_kind: row.executor_kind ?? null,
      executor_id: row.executor_id ?? null })) };
  }
}

/** A replacement publication carries conflict baselines and overlays forward with the resolved objects. */
export async function copyEditState(db: Database, from: string, to: string, client: Sql, types?: readonly string[]) {
  if(from===to)throw new Conflict('A replacement projection must differ from its source');
  for (const table of ['source_values','object_edits'] as const) {
    const columns = table === 'source_values' ? 'owner,type,id,source,properties,observed_at' : 'owner,type,id,overrides,deleted,created';
    await db.query(`DELETE FROM ${db.schema}.${table} WHERE projection=$1`,[to],client);
    await db.query(`INSERT INTO ${db.schema}.${table}(projection,${columns}) SELECT $2,${columns} FROM ${db.schema}.${table} WHERE projection=$1 AND ($3::text[] IS NULL OR type=ANY($3::text[]))`,[from,to,types??null],client);
  }
}
