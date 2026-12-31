import { randomUUID } from 'node:crypto';
import { valueKinds } from '../ontology/property-path.js';
import { scenarioInterfaceName } from '../ontology/scenario-definition.js';
import { HotEditBuffer } from './hot-edit-buffer.js';
import type { CognitiveStep } from './cognitive-workflow.js';
import { scenarioMetadataRead, scenarioMetadataQuery, scenarioMetadataType } from './scenario-metadata.js';
import { capturingDecisionReads, observeDecisionRead, observedObject, observedObjects, observedPage, replayRead, type DecisionObservation } from './decision-evidence.js';
import { DerivedProperties } from './derived.js';
import { asOfSchema, followLinksAsOf, followLinksAsOfPage, queryObjectsAsOf, readObjectAsOf, type AsOf } from './bitemporal.js';
import {
  compareFollowObjects,
  decodeFollowCursor,
  encodeFollowCursor,
  extractFollowOrderValues,
  isAfterFollowCursor,
  resolveFollowOrderKeys,
  resolveFollowPageControls,
  type DecodedFollowCursor,
  type FollowLinksPage,
  type FollowLinksPageOptions,
  type ResolvedFollowOrderKey,
} from './follow-cursor.js';
import { TimeSeriesSync, type TimeSeriesQueryOptions } from './time-series-sync.js';
import { compareValues, matchesPredicate, nestedValue, orderSchema, predicateFields, predicateSchema, regexMatches, propertyPathSchema, tokenizeFullText, type Predicate } from './query-filter.js';
import { journalLinks, recordObjectEdit, recordObjectEdits, resolveSourceEdits } from './edit-history.js';
import { z } from 'zod';
import { Conflict, LimitExceededError, NotFound, OptimisticLockConflict, PermissionDenied, InvalidInput, digest, type ExecutionActor } from '../core/identity.js';
import { PublishedOntology } from './metadata.js';
import { Access } from './access.js';
import { objectRefSchema, type DerivedExpression, type ObjectData, type ObjectRef, type LinkData } from '../ontology/schema.js';
import { combineClassification } from '../ontology/classification.js';
import { documentChunkType, documentType } from '../ontology/documents.js';
import { processLogTarget } from '../ontology/process-definition.js';
import { isSandboxResource } from '../ontology/sandbox.js';
import { Database, type Sql } from './database.js';
import {
  ORG_SCOPE_PREFIX,
  SHARED_PUBLIC_SCOPE,
  getScenarioScopeContext,
  isPrivateOwner,
  isSharedScopeOwner,
  parseOrgScopeOwner,
} from './organizations.js';
import { lockEdits, stageObject, stageLink, type ScenarioMutation } from './scenario-store.js';
import { buildSimpleTsQuery, isNumeric, storedPredicate, supportsStoredOrder, supportsStoredPredicate, type Metric } from './stored-query.js';
import { followWithKernel, queryWithKernel, type KernelClient } from './kernel/client.js';
import {
  computeUniqueKeyEntry,
  extractObjectUniqueKeyEntries,
  lockNaturalKeys,
  resolveSelectedUniqueKeys,
  syncObjectUniqueKeys,
  type ComputedUniqueKeyEntry,
} from './unique-keys.js';
import {
  QuarantineService,
  classifyQuarantineError,
  hasValidPostgresText,
  type QuarantineSourceKind,
  type UnifiedQuarantinedRowRecord,
} from './quarantine.js';
import { compareWithKernel, defaultKernelUse, encodeKernelCursor, kernelAnswer, kernelCursor, referenceOffset, type KernelCursor,
  type KernelUse } from './kernel/routing.js';

export type { FollowLinksPage, FollowLinksPageOptions } from './follow-cursor.js';
export { DEFAULT_FOLLOW_LINKS_COMPLETE_LIMIT, DEFAULT_FOLLOW_LINKS_LIMIT, MAX_FOLLOW_LINKS_LIMIT } from './follow-cursor.js';
const maxCompleteRelationships = 1_000;
const maxDerivedBatch = 10_000;
const maxDerivedOrderedFollowCandidates = 10_000;
function derivedWorkLimit(error: unknown) {
  return error instanceof Conflict && error.message === 'Derived property evaluation exceeds its work limit';
}

// Extended models can label a source using its already-declared direct counts. The case itself
// must not traverse another path, load a computed operand, or introduce a nested expression.
const countLabel = z.strictObject({ op: z.literal('literal'), value: z.string() });
const sourceCountCase = z.strictObject({
  op: z.literal('case'),
  branches: z.array(z.strictObject({
    when: z.strictObject({
      op: z.literal('compare'), comparator: z.enum(['gt', 'gte']),
      left: z.strictObject({ op: z.literal('property'), property: z.string() }),
      right: z.strictObject({ op: z.literal('literal'), value: z.number() }),
    }),
    then: countLabel,
  })).min(1).max(16),
  else: countLabel,
});

const instant = z.iso.datetime({ offset: true });
const intervalOverlapSchema = z.strictObject({
  start: propertyPathSchema, end: propertyPathSchema,
  from: instant, until: instant, includeUnknown: z.boolean().optional(),
}).refine(input => Date.parse(input.from) < Date.parse(input.until), 'Expected a nonempty time window');

export const querySchema = z.strictObject({
  type: z.string(), where: z.record(z.string(), z.union([z.string(), z.number(), z.boolean(), z.null()])).default({}),
  filter: predicateSchema.optional(), orderBy: orderSchema.optional(), intervalOverlap: intervalOverlapSchema.optional(),
  asOf: asOfSchema.optional(),
  select: z.array(propertyPathSchema).max(30).optional(), limit: z.number().int().min(1).max(100).default(50), cursor: z.string().optional(),
  from: z.strictObject({ object: objectRefSchema, link: z.string(), as: z.string().optional() }).optional(),
});
export type Query = z.input<typeof querySchema>;
function decodeQueryCursor(token: string): unknown {
  try {
    return JSON.parse(Buffer.from(token, 'base64url').toString('utf8'));
  } catch {
    throw new InvalidInput('Invalid query cursor');
  }
}
export function queryFields(query: Pick<z.output<typeof querySchema>, 'where' | 'filter' | 'orderBy' | 'select' | 'intervalOverlap'>) {
  return [...new Set([...Object.keys(query.where ?? {}), ...predicateFields(query.filter),
    ...(query.orderBy ?? []).map(item => item.property), ...(query.select ?? []),
    ...(query.intervalOverlap ? [query.intervalOverlap.start, query.intervalOverlap.end] : [])])];
}
/** A prepared Scenario create or revision-checked property edit. */
export type ScenarioObjectWrite = { ref: ObjectRef; fields: Record<string, unknown>; revision?: number };
/** One object creation item for `Objects.createBatch`. */
export type ObjectCreateInput = { ref: ObjectRef; properties: Record<string, unknown>; scope?: string };
export type ObjectCreateOptions = { scope?: string };

export const upsertOnUnchangedSchema = z.enum(['noop', 'touch']);
export type UpsertOnUnchanged = z.infer<typeof upsertOnUnchangedSchema>;

export const upsertObjectInputSchema = z.strictObject({
  type: z.string().min(1).max(80),
  id: z.string().min(1).max(200).optional(),
  uniqueKeyName: z.string().min(1).max(80).optional(),
  uniqueKeyFields: z.array(z.string().min(1).max(80)).min(1).max(16).optional(),
  properties: z.record(z.string(), z.unknown()),
  onUnchanged: upsertOnUnchangedSchema.default('noop'),
  mode: z.enum(['replace', 'merge']).default('replace'),
  scope: z.string().min(1).max(200).optional(),
}).refine(hasValidPostgresText, 'Object contains invalid PostgreSQL text');
export type UpsertObjectInput = z.input<typeof upsertObjectInputSchema>;

export interface UpsertObjectResult {
  action: 'created' | 'updated' | 'noop';
  changed: boolean;
  object: ObjectData;
  matchedKey?: string;
}

export const upsertBatchInputSchema = z.strictObject({
  // Keep the item shape discoverable by MCP while allowing a malformed row to reach
  // the per-row validator when the caller explicitly requested quarantine.
  items: z.array(z.union([upsertObjectInputSchema, z.unknown().describe('Malformed input for quarantine only')])).min(1).max(1000),
  quarantineInvalidRows: z.boolean().default(false),
  sourceKind: z.enum(['pipeline', 'ingest', 'indexer', 'upsert']).default('upsert'),
  sourceId: z.string().min(1).max(200).optional(),
  datasource: z.string().max(80).optional(),
}).superRefine(({ items, quarantineInvalidRows }, ctx) => {
  if (quarantineInvalidRows) return;
  const checked = z.array(upsertObjectInputSchema).safeParse(items);
  if (!checked.success) {
    for (const issue of checked.error.issues) ctx.addIssue({ ...issue, path: ['items', ...issue.path] });
  }
});
export type UpsertBatchOptions = {
  quarantineInvalidRows?: boolean;
  sourceKind?: QuarantineSourceKind;
  sourceId?: string;
  datasource?: string;
};
export interface UpsertBatchResult {
  items: UpsertObjectResult[];
  succeeded: number;
  created: number;
  updated: number;
  noop: number;
  quarantined: number;
  quarantinedRows: UnifiedQuarantinedRowRecord[];
}
export interface FollowBatchOptions {
  /** Maximum targets per source ref (throws Conflict if exceeded when `truncate` is false; caps cleanly when true). */
  perSourceLimit?: number;
  /** When true, cap overflowing per-source relationships and return `truncated: true` instead of throwing 409 Conflict. */
  truncate?: boolean;
  /** Optional known row owners keyed by `source.id`, avoiding redundant multi-scope source owner lookups. */
  sourceOwners?: ReadonlyMap<string, string>;
  /** When true, caller already verified read authorization on every source ref (e.g. prior graph hop). */
  sourcesVerified?: boolean;
  /** Request the visible link fields too. An unsupported traversal omits edgesBySource. */
  includeLinkProperties?: boolean;
  /** Return only these top-level stored fields of each masked target. Omit for complete targets. */
  targetFields?: readonly string[];
}
export interface FollowBatchResult {
  /** Authorized, masked targets (derived-enriched unless projected) keyed by `source.id` in deterministic `id COLLATE "C"` order. */
  bySource: Map<string, ObjectData[]>;
  /** Same keys and target order as bySource. If absent, callers needing properties must use readLinks. */
  edgesBySource?: Map<string, { target: ObjectData; properties: Record<string, unknown> }[]>;
  /** Resolved storage row owners keyed by target `id` for chaining multi-hop traversals. */
  targetOwners: Map<string, string>;
  /** True when at least one source exceeded `perSourceLimit` under `truncate: true`. */
  truncated: boolean;
}

function processReleasesCte(db: Database, releaseParam: string) {
  return `process_releases AS (
    SELECT digest,prepared_from FROM ${db.schema}.releases WHERE digest=${releaseParam}
    UNION ALL SELECT r.digest,r.prepared_from FROM ${db.schema}.releases r JOIN process_releases p ON r.digest=p.prepared_from
  )`;
}

function stateChangedExpr(propertyExpr: string) {
  const before = `h.before_values->${propertyExpr}`, after = `h.after_values->${propertyExpr}`;
  return `${before} IS DISTINCT FROM ${after}
    AND (${before} IS NULL OR jsonb_typeof(${before}) IN('string','null'))
    AND (${after} IS NULL OR jsonb_typeof(${after}) IN('string','null'))`;
}

function multiScopeProcessLogTables(
  db: Database,
  model: PublishedOntology,
  scopes: readonly string[],
  values: unknown[],
  base: { prefix: string; objects: string; links: string },
  types: readonly string[],
) {
  const logs = [...new Set(types)].flatMap(type => {
    const target = processLogTarget(model, type);
    return target ? [target] : [];
  });
  if (!logs.length) return base;
  const bind = (value: unknown) => { values.push(value); return '$' + values.length; };
  const config = bind(JSON.stringify(logs));
  const objectTypes = bind([...new Set(logs.map(log => log.objectType))]);
  const projection = bind(model.projection);
  const scopesParam = bind([...scopes]);
  const release = bind(model.release);
  const prefix = base.prefix ? base.prefix.replace(/^WITH /, 'WITH RECURSIVE ').trimEnd() + ', ' : 'WITH RECURSIVE ';
  return {
    objects: 'process_view_objects',
    links: 'process_view_links',
    prefix: `${prefix}
      ${processReleasesCte(db, release)}, process_log_rows AS (
        SELECT ${projection}::text AS projection,h.owner,c.type,lpad(h.sequence::text,20,'0') AS id,1::bigint AS revision,
          c.link,c."objectType",h.id AS process_id,h.sequence,h.happened_at AS recorded_at,
          jsonb_build_object('id',lpad(h.sequence::text,20,'0'),'name',c."objectType"||'.'||c.property||' · '||h.sequence,
            'processId',h.id,'property',c.property,'oldState',h.before_values->c.property,'newState',h.after_values->c.property,
            'timestamp',coalesce(h.observed_at,h.happened_at),'recordedAt',h.happened_at,'sequence',h.sequence::text,
            'action',h.action,'requestId',h.request_id,'taskId',h.task_id,'source',h.source,'actor',h.actor,'release',h.release) AS properties
        FROM ${db.schema}.edit_history h JOIN process_releases r ON r.digest=h.release
        JOIN jsonb_to_recordset(${config}::jsonb) AS c(type text,"objectType" text,property text,link text) ON c."objectType"=h.type
        WHERE h.owner=ANY(${scopesParam}::text[]) AND h.type=ANY(${objectTypes}::text[]) AND h.operation<>'bitemporal_backfill' AND ${stateChangedExpr('c.property')}
      ), process_view_objects AS (
        SELECT projection,owner,type,id,revision,properties FROM ${base.objects}
        UNION ALL SELECT projection,owner,type,id,revision,properties FROM process_log_rows
      ), process_view_links AS (
        SELECT projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to,properties,from_scope,to_scope FROM ${base.links}
        UNION ALL SELECT projection,owner,link,type,id,"objectType",process_id,true,false,NULL::jsonb,NULL::text,NULL::text FROM process_log_rows
      ) `,
  };
}

export function scopedViewTables(
  db: Database,
  model: PublishedOntology,
  scenarioOwner: string,
  scopes: readonly string[],
  values: unknown[],
  types: readonly string[] = [],
  inline = false,
  liveScopes: readonly string[] = scopes,
) {
  if (!model.scenario) {
    return multiScopeProcessLogTables(
      db,
      model,
      liveScopes,
      values,
      { prefix: '', objects: `${db.schema}.objects`, links: `${db.schema}.links` },
      types,
    );
  }
  const unionScopes = [...scopes];
  const baseLiveScopes = [...liveScopes];
  values.push(model.scenario, model.projection, scenarioOwner, unionScopes, baseLiveScopes);
  const scenario = '$' + (values.length - 4);
  const projection = '$' + (values.length - 3);
  const scenOwner = '$' + (values.length - 2);
  const scopesParam = '$' + (values.length - 1);
  const liveScopesParam = '$' + values.length;
  const inlineView = inline ? 'NOT MATERIALIZED ' : '';
  return multiScopeProcessLogTables(
    db,
    model,
    baseLiveScopes,
    values,
    {
      objects: 'view_objects',
      links: 'view_links',
      prefix: `WITH view_objects AS ${inlineView}(
        SELECT o.projection,o.owner,o.type,o.id,o.revision,o.properties
        FROM ${db.schema}.objects o
        WHERE o.projection=${projection} AND o.owner=ANY(${liveScopesParam}::text[])
          AND NOT EXISTS(
            SELECT 1 FROM ${db.schema}.scenario_objects d
            WHERE ${scenOwner}=ANY(${scopesParam}::text[]) AND d.scenario_id=${scenario} AND d.owner=o.owner AND d.type=o.type AND d.id=o.id
          )
        UNION ALL
        SELECT ${projection}::text AS projection,d.owner,d.type,d.id,d.revision,d.properties
        FROM ${db.schema}.scenario_objects d
        WHERE ${scenOwner}=ANY(${scopesParam}::text[]) AND d.scenario_id=${scenario} AND d.owner=${scenOwner} AND d.properties IS NOT NULL
      ), link_deltas AS (
        SELECT d.* FROM ${db.schema}.scenario_links d
        WHERE ${scenOwner}=ANY(${scopesParam}::text[]) AND d.scenario_id=${scenario} AND d.owner=${scenOwner}
      ), view_links AS ${inlineView}(
        SELECT l.projection,l.owner,l.type,l.from_type,l.from_id,l.to_type,l.to_id,l.single_from,l.single_to,l.properties,l.from_scope,l.to_scope
        FROM ${db.schema}.links l
        WHERE l.projection=${projection} AND l.owner=ANY(${liveScopesParam}::text[])
          AND NOT EXISTS(
            SELECT 1 FROM link_deltas d
            WHERE d.owner=l.owner AND d.type=l.type AND (
              (d.from_type,d.from_id,d.to_type,d.to_id)=(l.from_type,l.from_id,l.to_type,l.to_id)
              OR (NOT d.removed AND (
                (l.single_from AND (COALESCE(d.from_scope,d.owner),d.from_type,d.from_id)=(COALESCE(l.from_scope,l.owner),l.from_type,l.from_id))
                OR (l.single_to AND (COALESCE(d.to_scope,d.owner),d.to_type,d.to_id)=(COALESCE(l.to_scope,l.owner),l.to_type,l.to_id))
              ))
            )
          )
        UNION ALL
        SELECT ${projection}::text AS projection,d.owner,d.type,d.from_type,d.from_id,d.to_type,d.to_id,d.single_from,d.single_to,d.properties,d.from_scope,d.to_scope
        FROM link_deltas d WHERE NOT d.removed
      ) `,
    },
    types,
  );
}

async function checkScopedScenario(
  db: Database,
  model: PublishedOntology,
  access: Access,
  client: Sql = db.pool,
  lock = false,
): Promise<string | undefined> {
  if (!model.scenario) return undefined;
  const actor = access.actorOwner;
  const scopes = access.readableScopes;
  const row = (
    await db.query<{
      owner: string;
      release: string;
      state: string;
      current: boolean;
    }>(
      `SELECT s.owner,s.release,s.state,
              s.expires_at>now() AND (s.session_id IS NULL OR (session.closed_at IS NULL AND session.expires_at>now())) AS current
         FROM ${db.schema}.scenarios s
         LEFT JOIN ${db.schema}.scenario_sessions session ON session.id=s.session_id
        WHERE s.id=$1
          AND (
            s.owner=$2
            OR s.owner=ANY($3::text[])
            OR ((s.readers ? $2 OR s.reviewers ? $2) AND (s.owner NOT LIKE 'org:%' OR s.owner=ANY($3::text[])))
          )${lock ? ' FOR UPDATE OF s' : ''}`,
      [model.scenario, actor, scopes],
      client,
    )
  ).rows[0];
  if (!row) throw new NotFound('Scenario is unavailable');
  if (lock) access.requireWriteScope(row.owner, model.document.id);
  const ctx = getScenarioScopeContext(model);
  const expectedRelease =
    ctx?.verifiedAncestorRelease && (!lock || ctx.replayVerification === true)
      ? ctx.verifiedAncestorRelease
      : model.release;
  if (row.release !== expectedRelease || row.state !== 'open' || !row.current) {
    throw new Conflict('Scenario is closed, expired or belongs to another publication');
  }
  return row.owner;
}

export class Objects {
  /** How `query` uses the query kernel: by default from EIGOS_KERNEL and the process's kernels. Tests replace it. */
  static kernels: () => KernelUse = defaultKernelUse;
  private scopeRestriction?: readonly string[];
  private overriddenOwner?: string;
  private lastReadOwner?: { type: string; id: string; owner: string };
  constructor(readonly db: Database, readonly model: PublishedOntology, readonly access: Access, readonly client: Sql = db.pool,
    readonly change?: {
      action?: string; requestId?: string; taskId?: string; inputDigest?: string; reviewedChangeDigest?: string;
      executor?: ExecutionActor; scenarioEdits?: ScenarioMutation[];
      validateWorkflow?: (objects: Objects, validation: CognitiveStep['validation'], object: ObjectRef) => Promise<void>;
    }) {
    if (!db.objectScoped(client)) return;
    // In an object-scoped commit, this graph's Ontology data statements are the ones its object locks cover.
    for (let proto = Object.getPrototypeOf(this); proto && proto !== Object.prototype; proto = Object.getPrototypeOf(proto)) {
      for (const name of Object.getOwnPropertyNames(proto)) {
        const method = Object.getOwnPropertyDescriptor(proto, name)?.value;
        if (name === 'constructor' || typeof method !== 'function' || Object.hasOwn(this, name)) continue;
        Object.defineProperty(this, name, { configurable: true, writable: true,
          value: (...args: unknown[]) => db.withObjectAccess(() => method.apply(this, args)) });
      }
    }
  }
  get owner() { return this.overriddenOwner ?? this.access.principal.owner; }
  get scenarioOwner() {
    if (this.model.scenario) {
      return getScenarioScopeContext(this.model)?.scenarioOwner ?? this.owner;
    }
    return this.owner;
  }
  get effectiveReadScopes(): readonly string[] {
    const scenarioCtx = this.model.scenario ? getScenarioScopeContext(this.model) : undefined;
    const base = scenarioCtx?.readableScopes ?? this.access.readableScopes;
    if (!this.scopeRestriction) return base;
    return base.filter(scope => this.scopeRestriction!.includes(scope));
  }
  withAllowedScopes(scopes: readonly string[]): Objects {
    const restricted = new Objects(this.db, this.model, this.access, this.client, this.change);
    restricted.scopeRestriction = [...scopes];
    restricted.overriddenOwner = this.overriddenOwner;
    return restricted;
  }
  private scopeGraph(scopeOwner: string): Objects {
    if (scopeOwner === this.owner) return this;
    const g = new Objects(this.db, this.model, this.access, this.client, this.change);
    g.overriddenOwner = scopeOwner;
    g.scopeRestriction = this.scopeRestriction;
    return g;
  }
  private scopesForType(type: string): readonly string[] {
    const typeScope = this.model.objects.get(type)?.scope;
    const all = this.effectiveReadScopes;
    if (typeScope === 'owner') return all.filter(scope => !isSharedScopeOwner(scope));
    if (typeScope === 'shared') return all.filter(scope => scope === SHARED_PUBLIC_SCOPE);
    if (typeScope === 'organization') return all.filter(scope => scope.startsWith(ORG_SCOPE_PREFIX));
    return all;
  }
  readScopesForTypes(types: readonly string[]): readonly string[] {
    return this.scopesForTypes(types);
  }
  async readScopeOwner(input: ObjectRef): Promise<string> {
    return (await this.storedWithOwner(input)).rowOwner;
  }
  /** Returns the cached row owner from the most recent `read()` if it matches `ref` (0 extra queries). */
  lastReadOwnerFor(ref: ObjectRef): string | undefined {
    return this.lastReadOwner && this.lastReadOwner.type === ref.type && this.lastReadOwner.id === ref.id
      ? this.lastReadOwner.owner
      : undefined;
  }
  private scopesForTypes(types: readonly string[]): readonly string[] {
    const allowed = new Set<string>();
    for (const type of types) {
      for (const scope of this.scopesForType(type)) allowed.add(scope);
    }
    return this.effectiveReadScopes.filter(scope => allowed.has(scope));
  }
  private viewTables(
    scopes: readonly string[],
    values: unknown[],
    types: readonly string[] = [],
    inline = false,
    scenarioOwner = this.scenarioOwner,
  ) {
    const liveScopes =
      this.model.scenario && !this.access.canReadScope(scenarioOwner) && !isSharedScopeOwner(scenarioOwner)
        ? scopes.filter(scope => scope !== scenarioOwner)
        : scopes;
    return scopedViewTables(this.db, this.model, scenarioOwner, scopes, values, types, inline, liveScopes);
  }
  private kernelContextAllowed(): boolean {
    if (this.model.scenario && !this.access.canReadScope(this.scenarioOwner)) return false;
    return !this.scopeRestriction && !this.access.capturingObjectReads && this.db.readsAsOwner(this.access.actorOwner);
  }
  /** Object-scoped commits lock each object before reading (shared) or writing it or its relationships (exclusive). */
  protected lockObjects(refs: readonly ObjectRef[], mode: 'shared' | 'exclusive', scopeOwner = this.owner) {
    return this.db.lockObjects(this.client, refs.map(ref => this.db.lockKey('object', this.model.projection, scopeOwner, ref.type, ref.id)), mode);
  }
  private async lockObjectsAcrossScopes(refs: readonly ObjectRef[], scopes: readonly string[], mode: 'shared' | 'exclusive') {
    const targetScopes = scopes.length ? scopes : [this.owner];
    const keys: string[] = [];
    for (const scopeOwner of targetScopes) {
      for (const ref of refs) {
        keys.push(this.db.lockKey('object', this.model.projection, scopeOwner, ref.type, ref.id));
      }
    }
    return this.db.lockObjects(this.client, keys, mode);
  }
  /** A read whose conflicts object locks cannot bound sends an object-scoped commit to its exclusive rerun. */
  protected requireExclusive(reason: string) { this.db.requireExclusive(this.client, reason); }
  /**
   * In an object-scoped commit, a read bounded by one source's relationship locks every target of it before
   * reading: the source's shared lock fixes the relationship, and the targets' locks fix what filters see.
   */
  private async lockRelationshipTargets(source: ObjectRef, link: string, view?: string) {
    if (!this.db.objectScoped(this.client)) return;
    const nav = this.model.navigation(source.type, link, view);
    if (processLogTarget(this.model, nav.target)) this.requireExclusive('process log relationship');
    const [from, to] = nav.forward ? ['from', 'to'] : ['to', 'from'];
    const linkScopes = this.effectiveReadScopes;
    const { rows } = await this.db.query(`SELECT l.${to}_type AS type,l.${to}_id AS id FROM ${this.db.schema}.links l
      WHERE l.projection=$1 AND l.owner=ANY($2::text[]) AND l.type=$3 AND l.${from}_type=$4 AND l.${from}_id=$5 LIMIT $6`,
      [this.model.projection, linkScopes, nav.link, source.type, source.id, this.db.objectLockBudget + 1], this.client);
    await this.lockObjectsAcrossScopes(
      [source, ...rows.map(row => ({ type: String(row.type), id: String(row.id) }))],
      linkScopes,
      'shared',
    );
  }
  private writeReady = new Set<string>();
  async lockWrites(scopeOwner = this.model.scenario ? this.scenarioOwner : this.owner) {
    await this.prepareWrite(scopeOwner);
  }
  private async prepareWrite(scopeOwner = this.model.scenario ? this.scenarioOwner : this.owner) {
    if (HotEditBuffer.for(this.client, this.model, scopeOwner)) return;
    if (this.writeReady.has(scopeOwner)) return;
    this.access.requireWriteScope(scopeOwner, this.model.document.id);
    await lockEdits(this.db, this.model, scopeOwner, this.client);
    if (this.model.scenario) {
      const resolvedOwner = await checkScopedScenario(this.db, this.model, this.access, this.client, true);
      if (resolvedOwner && resolvedOwner !== scopeOwner) {
        await lockEdits(this.db, this.model, resolvedOwner, this.client);
        this.writeReady.add(resolvedOwner);
      }
    }
    this.writeReady.add(scopeOwner);
  }
  private assertStoredFields(ref:ObjectRef,properties:Record<string,unknown>) {
    if(Object.keys(properties).some(field=>this.model.object(ref.type).properties[field]?.derived))throw new Conflict('Derived properties are read-only');
  }
  private writeType(type: string, endpoint=false) {
    if (processLogTarget(this.model,type)) throw new Conflict('Process logs and their relationships are read-only');
    if(type===scenarioMetadataType&&!endpoint)throw new Conflict('Edit Scenario metadata through its lifecycle API');
    this.access.definition(this.model, 'object', type);
    for (const source of this.model.sources.values()) if (source.objectType === type) {
      const provider = this.model.functions.get(source.function)?.source;
      if (provider) this.access.source(this.model, provider);
    }
  }
  maskSnapshot(ref: ObjectRef, properties: Record<string, unknown>): Record<string, unknown> | null {
    this.access.read(this.model,ref.type);
    if (!this.access.rowAllowed(this.model,ref.type,properties)) return null;
    this.access.readRow(this.model,ref.type,properties);
    return Object.fromEntries(Object.entries(properties).filter(([field])=>this.model.object(ref.type).properties[field]).map(([field,value])=>[field,this.access.cell(this.model,ref.type,field,properties)?value:null]));
  }
  private visible(object: ObjectData): ObjectData {
    this.access.readRow(this.model,object.ref.type,object.properties);
    return { ...object, properties: this.maskSnapshot(object.ref,object.properties)! };
  }
  private row(row: Record<string, unknown>): ObjectData {
    const ref = { type: String(row.type), id: String(row.id) };
    const properties = this.model.parseObject(ref, row.properties as Record<string, unknown>);
    return { ref, revision: Number(row.revision), properties };
  }
  private async storedWithOwner(input: ObjectRef): Promise<{ object: ObjectData; rowOwner: string }> {
    const ref = objectRefSchema.parse(input);
    const buffered = HotEditBuffer.for(this.client, this.model, this.owner, ref);
    if (buffered) {
      this.lastReadOwner = { type: ref.type, id: ref.id, owner: this.owner };
      return { object: this.row({ ...ref, ...buffered.snapshot() }), rowOwner: this.owner };
    }
    if (processLogTarget(this.model, ref.type)) this.requireExclusive('process log read');
    const scopes = this.scopesForType(ref.type);
    if (!scopes.length) throw new NotFound('Object is unavailable');
    await this.lockObjectsAcrossScopes([ref], scopes, 'shared');
    await checkScopedScenario(this.db, this.model, this.access, this.client);
    const values: unknown[] = [scopes, ref.type, ref.id, this.model.projection];
    const policy = ref.type === documentChunkType || processLogTarget(this.model, ref.type)
      ? this.access.rowSql(this.model, ref.type, values, 'o.properties')
      : 'TRUE';
    const tables = this.viewTables(scopes, values, [ref.type]);
    const rows = await this.db.readQuery<{ owner: string; type: string; id: string; revision: string; properties: Record<string, unknown> }>(
      `${tables.prefix}SELECT o.owner,o.type,o.id,o.revision,o.properties FROM ${tables.objects} o
       WHERE o.owner=ANY($1::text[]) AND o.type=$2 AND o.id=$3 AND o.projection=$4 AND ${policy}
       ORDER BY array_position($1::text[], o.owner) LIMIT 1`,
      values,
      this.client,
    );
    if (!rows.rows[0]) throw new NotFound('Object is unavailable');
    const rowOwner = String(rows.rows[0].owner);
    this.lastReadOwner = { type: ref.type, id: ref.id, owner: rowOwner };
    return { object: this.row(rows.rows[0]), rowOwner };
  }
  private async sourceOwnerFor(ref: ObjectRef): Promise<string | undefined> {
    if (ref.type === scenarioMetadataType) return undefined;
    if (this.lastReadOwner && this.lastReadOwner.type === ref.type && this.lastReadOwner.id === ref.id) {
      return this.lastReadOwner.owner;
    }
    const scopes = this.scopesForType(ref.type);
    if (scopes.length === 1) return scopes[0];
    return (await this.storedWithOwner(ref)).rowOwner;
  }
  private async stored(input: ObjectRef): Promise<ObjectData> {
    return (await this.storedWithOwner(input)).object;
  }
  async readStored(input: ObjectRef): Promise<ObjectData> {
    return observeDecisionRead(this, { kind: 'stored', ref: objectRefSchema.parse(input) },
      () => this.loadStored(input), observedObject);
  }
  /** Only share the row lookup. Every observation still checks its own clearance and fingerprint. */
  async replayStoredGroup(scenarioId: string, group: readonly DecisionObservation[]) {
    const first = group[0]?.read;
    if (first?.kind !== 'stored' || group.length < 2 || this.client === this.db.pool
      || this.change || this.overriddenOwner || this.model.evaluation || this.db.objectScoped(this.client)
      || HotEditBuffer.for(this.client, this.model, this.owner)
      || !this.ordinaryType(first.ref.type) || !this.access.canRead(this.model, first.ref.type)) return false;
    const refs = new Map<string, ObjectRef>();
    for (const { read } of group) {
      if (read.kind !== 'stored' || read.ref.type !== first.ref.type) return false;
      refs.set(read.ref.id, read.ref);
    }
    const rows = await this.scopedRowsByKey([...refs.values()]);
    const byId = new Map(rows.map(row => [String(row.id), row]));
    for (const observation of group) {
      const read = observation.read;
      if (read.kind !== 'stored') return false;
      await replayRead(this, { scenarioId }, observation, () => observeDecisionRead(this, read, async () => {
        this.access.read(this.model, read.ref.type);
        const row = byId.get(read.ref.id);
        if (!row) throw new NotFound('Object is unavailable');
        return this.visible(this.row(row));
      }, observedObject));
    }
    return true;
  }
  /**
   * Batch live visibility and permission check for a list of object references, deduplicating
   * inputs and issuing a single SQL query for regular stored types instead of N+1 `read()` calls.
   * Returns a Set of `JSON.stringify([ref.type, ref.id])` keys for objects that currently exist
   * and are readable; throws PermissionDenied if an existing object is denied by policy.
   */
  async batchCheckLiveReadable(refs: readonly ObjectRef[]): Promise<Set<string>> {
    const accessible = new Set<string>();
    const unique = new Map<string, ObjectRef>();
    for (const raw of refs) {
      const ref = objectRefSchema.parse(raw);
      unique.set(JSON.stringify([ref.type, ref.id]), ref);
    }
    if (!unique.size) return accessible;
    const regular: ObjectRef[] = [];
    const special: ObjectRef[] = [];
    for (const ref of unique.values()) {
      if (ref.type === scenarioMetadataType || ref.type === documentChunkType || processLogTarget(this.model, ref.type)) {
        special.push(ref);
      } else {
        regular.push(ref);
      }
    }
    for (const ref of special) {
      try {
        await this.readStored(ref);
        accessible.add(JSON.stringify([ref.type, ref.id]));
      } catch (error) {
        if (error instanceof NotFound) continue;
        throw error;
      }
    }
    if (regular.length) {
      const types = [...new Set(regular.map(ref => ref.type))];
      for (const type of types) {
        this.access.read(this.model, type);
        this.access.rowRule(this.model, type);
      }
      const scopes = this.scopesForTypes(types);
      if (!scopes.length) return accessible;
      await this.lockObjectsAcrossScopes(regular, scopes, 'shared');
      await checkScopedScenario(this.db, this.model, this.access, this.client);
      const values: unknown[] = [scopes, this.model.projection, JSON.stringify(regular.map(({ type, id }) => ({ type, id })))];
      const tables = this.viewTables(scopes, values, types);
      const { rows } = await this.db.readQuery(`${tables.prefix}SELECT DISTINCT ON (o.type COLLATE "C", o.id COLLATE "C")
          o.owner,o.type,o.id,o.revision,o.properties
        FROM ${tables.objects} o
        JOIN jsonb_to_recordset($3::jsonb) AS k(type text,id text) ON o.type=k.type AND o.id=k.id
        WHERE o.owner=ANY($1::text[]) AND o.projection=$2
        ORDER BY o.type COLLATE "C", o.id COLLATE "C", array_position($1::text[], o.owner)`, values, this.client);
      for (const row of rows) {
        if (!this.scopesForType(String(row.type)).includes(String(row.owner))) continue;
        const object = this.row(row);
        this.visible(object);
        accessible.add(JSON.stringify([object.ref.type, object.ref.id]));
      }
    }
    return accessible;
  }
  /** Hydrate raw stored rows returned by an already-authorized SQL query, running linked security checks and property masking. */
  async hydrateStoredRows(rows: readonly Record<string, unknown>[]): Promise<ObjectData[]> {
    const records = rows.map(row => this.row(row));
    await this.linkedSecurityReads(records);
    return records.map(record => this.visible(record));
  }
  private async loadStored(input: ObjectRef): Promise<ObjectData> {
    if(input.type===scenarioMetadataType)return scenarioMetadataRead(this,input);
    this.access.read(this.model, input.type);
    const object = await this.stored(input);
    await this.linkedSecurityReads([object]);
    return this.visible(object);
  }
  private async linkedSecurityReads(objects: ObjectData[]) {
    const targets: Array<{ object: ObjectData; log: ReturnType<typeof processLogTarget>; ref: ObjectRef; field: string; key: string }> = [];
    for (const object of objects) {
      const log = processLogTarget(this.model, object.ref.type);
      const target = log ? { type: log.objectType, id: String(object.properties.processId), field: log.property }
        : object.ref.type === documentChunkType
          ? { type: documentType, id: String(object.properties.documentId), field: 'extractedText' }
          : undefined;
      if (!target) continue;
      const { field, ...ref } = target;
      targets.push({ object, log, ref, field, key: JSON.stringify(target) });
    }
    if (!targets.length) return;
    // Deduplicate unique parent (type, id, field) security checks and batch parent loads per type.
    const uniqueTargets = new Map<string, { ref: ObjectRef; field: string }>();
    for (const item of targets) {
      if (!uniqueTargets.has(item.key)) uniqueTargets.set(item.key, { ref: item.ref, field: item.field });
    }
    const parentObjects = new Map<string, ObjectData>();
    if (uniqueTargets.size === 1) {
      const only = uniqueTargets.values().next().value!;
      parentObjects.set(JSON.stringify(only.ref), await this.stored(only.ref));
    } else {
      const missingByType = new Map<string, string[]>();
      const seenRef = new Set<string>();
      for (const { ref } of uniqueTargets.values()) {
        const refKey = JSON.stringify(ref);
        if (seenRef.has(refKey)) continue;
        seenRef.add(refKey);
        const buffered = HotEditBuffer.for(this.client, this.model, this.owner, ref);
        if (buffered) {
          parentObjects.set(refKey, this.row({ ...ref, ...buffered.snapshot() }));
          continue;
        }
        let ids = missingByType.get(ref.type);
        if (!ids) { ids = []; missingByType.set(ref.type, ids); }
        ids.push(ref.id);
      }
      if (missingByType.size) {
        await checkScopedScenario(this.db, this.model, this.access, this.client);
        for (const [type, ids] of missingByType) {
          if (processLogTarget(this.model, type)) this.requireExclusive('process log read');
          const scopes = this.scopesForType(type);
          if (!scopes.length) throw new NotFound('Object is unavailable');
          await this.lockObjectsAcrossScopes(ids.map(id => ({ type, id })), scopes, 'shared');
          const values: unknown[] = [scopes, type, ids, this.model.projection];
          const policy = type === documentChunkType || processLogTarget(this.model, type)
            ? this.access.rowSql(this.model, type, values, 'o.properties')
            : 'TRUE';
          const tables = this.viewTables(scopes, values, [type]);
          const { rows } = await this.db.readQuery<{ owner: string; type: string; id: string; revision: string; properties: Record<string, unknown> }>(
            `${tables.prefix}SELECT DISTINCT ON (o.id COLLATE "C") o.owner,o.type,o.id,o.revision,o.properties
             FROM ${tables.objects} o
             WHERE o.owner=ANY($1::text[]) AND o.type=$2 AND o.id=ANY($3::text[]) AND o.projection=$4 AND ${policy}
             ORDER BY o.id COLLATE "C", array_position($1::text[], o.owner)`,
            values,
            this.client,
          );
          for (const row of rows) {
            const obj = this.row(row);
            parentObjects.set(JSON.stringify(obj.ref), obj);
          }
        }
      }
    }
    const checkedKeys = new Set<string>();
    const egressByType = new Map<string, Array<{ sequence: unknown; release: unknown }>>();
    for (const item of targets) {
      if (!checkedKeys.has(item.key)) {
        checkedKeys.add(item.key);
        const parent = parentObjects.get(JSON.stringify(item.ref));
        if (!parent) throw new NotFound('Object is unavailable');
        this.access.readRow(this.model, item.ref.type, parent.properties, true);
        if (!this.access.cell(this.model, item.ref.type, item.field, parent.properties)) {
          throw new NotFound('Linked data is unavailable');
        }
      }
      if (item.log && this.access.needsEgressRead(this.model, item.ref.type)) {
        let list = egressByType.get(item.ref.type);
        if (!list) { list = []; egressByType.set(item.ref.type, list); }
        list.push({ sequence: item.object.properties.sequence, release: item.object.properties.release });
      }
    }
    for (const [parentType, entries] of egressByType) {
      const scopes = this.scopesForType(parentType);
      if (!scopes.length) continue;
      if (entries.length === 1) {
        const entry = entries[0]!;
        const history = (await this.db.readQuery(`SELECT before_values,after_values FROM ${this.db.schema}.edit_history
          WHERE owner=ANY($1::text[]) AND sequence=$2 AND release=$3 LIMIT 1`, [scopes, entry.sequence, entry.release], this.client)).rows[0];
        for (const properties of [history?.before_values, history?.after_values]) {
          if (properties) this.access.observeRowClassification(this.model, parentType, properties);
        }
      } else {
        const payload = JSON.stringify(entries.map(e => ({ sequence: String(e.sequence), release: String(e.release) })));
        const { rows } = await this.db.readQuery<{ before_values: Record<string, unknown> | null; after_values: Record<string, unknown> | null }>(
          `SELECT DISTINCT ON (k.sequence, k.release) h.before_values, h.after_values
           FROM jsonb_to_recordset($2::jsonb) AS k(sequence bigint, release text)
           JOIN ${this.db.schema}.edit_history h ON h.sequence=k.sequence AND h.release=k.release
           WHERE h.owner=ANY($1::text[])
           ORDER BY k.sequence, k.release`,
          [scopes, payload],
          this.client,
        );
        for (const history of rows) {
          for (const properties of [history.before_values, history.after_values]) {
            if (properties) this.access.observeRowClassification(this.model, parentType, properties);
          }
        }
      }
    }
  }
  /** Source fields must match their baseline; unrelated local notes may remain. */
  async matchesSource(ref: ObjectRef, sourceName: string): Promise<boolean> {
    return (await observeDecisionRead(this, { kind: 'source', ref, source: sourceName },
      () => this.sourceMatch(ref, sourceName))).matches;
  }
  private async sourceMatch(ref:ObjectRef,sourceName:string) {
    const mapping=this.model.sources.get(sourceName),provider=mapping&&this.model.functions.get(mapping.function)?.source;
    if(!mapping||mapping.objectType!==ref.type||!provider)throw new Error('Source certification requires a matching datasource');
    this.access.source(this.model,provider);
    const { object, rowOwner } = await this.storedWithOwner(ref);
    this.access.readRow(this.model,ref.type,object.properties);
    const baseline = (await this.db.readQuery<{ properties: Record<string, unknown>; observed_at: string }>(
      `SELECT properties,observed_at::text FROM ${this.db.schema}.source_values
        WHERE projection=$1 AND owner=$2 AND type=$3 AND id=$4 AND source=$5`,
      [this.model.projection, rowOwner, ref.type, ref.id, sourceName], this.client,
    )).rows[0];
    const matches = Boolean(baseline && Object.entries(baseline.properties).every(([field, value]) =>
      Object.hasOwn(object.properties, field) && this.access.cell(this.model, ref.type, field, object.properties)
      && digest(object.properties[field]) === digest(value)));
    return { matches, version: baseline, revision: object.revision };
  }
  private async scopedRowsByKey(refs: readonly ObjectRef[]) {
    if (!refs.length) return [];
    const types = [...new Set(refs.map(ref => ref.type))];
    const scopes = this.scopesForTypes(types);
    if (!scopes.length) return [];
    await this.lockObjectsAcrossScopes(refs, scopes, 'shared');
    await checkScopedScenario(this.db, this.model, this.access, this.client);
    const values: unknown[] = [scopes, this.model.projection, JSON.stringify(refs.map(({ type, id }) => ({ type, id })))];
    const tables = this.viewTables(scopes, values, types);
    const keys = 'jsonb_to_recordset($3::jsonb) AS k(type text,id text)';
    const match = 'o.type=k.type AND o.id=k.id';
    const scope = 'o.owner=ANY($1::text[]) AND o.projection=$2';
    // OFFSET 0 keeps small key lookups parameterized across the scenario UNION ALL.
    // For larger sets, let the planner choose a bulk join.
    const source = this.model.scenario && refs.length <= 100
      ? `${keys} CROSS JOIN LATERAL (SELECT o.* FROM ${tables.objects} o WHERE ${scope} AND ${match} OFFSET 0) o`
      : `${tables.objects} o JOIN ${keys} ON ${match} WHERE ${scope}`;
    const { rows } = await this.db.readQuery(`${tables.prefix}SELECT DISTINCT ON (o.type COLLATE "C", o.id COLLATE "C")
        o.owner,o.type,o.id,o.revision,o.properties
      FROM ${source}
      ORDER BY o.type COLLATE "C", o.id COLLATE "C", array_position($1::text[], o.owner)`, values, this.client);
    return rows;
  }
  /**
   * For objects this graph has read, whether each named property is visible, as propertyVisible decides, from
   * one read. Objects whose rows need a row policy or cannot be read here are left to the per-object check.
   */
  async propertyVisibility(items: readonly { ref: ObjectRef; names: readonly string[] }[]): Promise<Map<string, boolean>> {
    const visibility = new Map<string, boolean>();
    const plain = items.filter(({ ref }) => ref.type !== documentChunkType && !processLogTarget(this.model, ref.type));
    if (!plain.length) return visibility;
    const rows = await this.scopedRowsByKey(plain.map(item => item.ref));
    const names = new Map(plain.map(item => [digest({ type: item.ref.type, id: item.ref.id }), item.names]));
    for (const row of rows) {
      if (!this.scopesForType(String(row.type)).includes(String(row.owner))) continue;
      let object: ObjectData;
      try { object = this.row(row); this.access.readRow(this.model, object.ref.type, object.properties); } catch { continue; }
      for (const name of names.get(digest(object.ref)) ?? [])
        visibility.set(digest([object.ref, name]), this.access.cell(this.model, object.ref.type, name, object.properties));
    }
    return visibility;
  }
  private derivedProperties() {
    return new DerivedProperties(this, (sources, link) => this.linkedCounts(sources, link));
  }
  private ordinaryType(type: string) {
    return this.model.objects.has(type) && ![scenarioMetadataType, documentType, documentChunkType].includes(type)
      && !processLogTarget(this.model, type);
  }
  private canBatchDerived(sources: readonly ObjectRef[], target: string) {
    return sources.length > 0 && sources.length <= maxDerivedBatch && !this.change && !this.overriddenOwner
      && !this.model.scenario && !this.model.evaluation && !capturingDecisionReads() && !this.access.capturingObjectReads
      && !this.db.objectScoped(this.client) && !HotEditBuffer.for(this.client, this.model, this.owner)
      && [sources[0]!.type, target].every(type => this.ordinaryType(type)
        && this.scopesForType(type)[0] === this.owner && this.access.canRead(this.model, type)
        && this.access.canSeeModelData(combineClassification(this.model.document.classification, this.model.object(type).classification)));
  }
  /**
   * The shared evaluator keys its caches by type/id, without owner. Only local arithmetic and direct
   * counts may share it across follows. In particular a linked sum could reuse another owner's value.
   */
  private derivedCountLinks(type: string, edgeSource = false): string[] | undefined {
    const properties = this.model.object(type).properties;
    const local = (expr: DerivedExpression): boolean => {
      switch (expr.op) {
        case 'literal': return true;
        case 'property': return Object.hasOwn(properties, expr.property) && !properties[expr.property]!.derived;
        case 'add': case 'subtract': case 'multiply': case 'divide': return local(expr.left) && local(expr.right);
        default: return false;
      }
    };
    const links = new Set<string>();
    for (const { derived } of Object.values(properties)) {
      if (!derived || local(derived)) continue;
      if (edgeSource && 'branches' in derived) {
        const rule = sourceCountCase.safeParse(derived);
        // Each referenced count is checked independently by this same loop.
        if (!rule.success || !rule.data.branches.every(({ when }) => {
          const ref = properties[when.left.property]?.derived;
          return ref?.op === 'linked' && ref.aggregate === 'count';
        })) return undefined;
        continue;
      }
      if (derived.op !== 'linked' || derived.aggregate !== 'count' || derived.property || 'filter' in derived
        || derived.path.length !== 1 || derived.path[0]!.as) return undefined;
      const { link } = derived.path[0]!;
      const target = this.model.navigation(type, link).target;
      if (target === type || !this.model.objects.has(target)) return undefined;
      if ('where' in derived && derived.where !== undefined) {
        // Only source reads for opt-in edges may additionally use boolean equality on a stored field.
        const where = derived.where;
        if (!where || typeof where !== 'object' || !('op' in where)
          || !('field' in where) || typeof where.field !== 'string') return undefined;
        const membership = where.op === 'in' && 'values' in where && Array.isArray(where.values)
          && Object.keys(where).every(key => ['op', 'field', 'values'].includes(key));
        const booleanMatch = edgeSource && where.op === 'eq' && 'value' in where && typeof where.value === 'boolean'
          && Object.keys(where).every(key => ['op', 'field', 'value'].includes(key));
        if (!membership && !booleanMatch) return undefined;
        const fields = this.model.object(target).properties;
        if (!Object.hasOwn(fields, where.field) || fields[where.field]!.derived) return undefined;
      }
      links.add(link);
    }
    return [...links];
  }
  /**
   * A ref has no owner. Prove the batch resolves within one owner in this snapshot, even for a principal
   * who can also read shared scopes. Bound raw edges before materializing any targets or derived values.
   */
  private async localLinks(sources: readonly ObjectRef[], nav: ReturnType<PublishedOntology['navigation']>, collectTargets = false) {
    if (!this.db.transactionSecuritySnapshot(this.client)?.repeatableRead || !this.canBatchDerived(sources, nav.target)
      || !this.access.canDefine(this.model, 'link', nav.link)
      || !this.access.canSeeModelData(combineClassification(this.model.document.classification, this.model.links.get(nav.link)?.classification))) return undefined;
    const sourceType = sources[0]!.type, ids = [...new Set(sources.map(ref => ref.id))];
    const [from, to] = nav.forward ? ['from', 'to'] : ['to', 'from'];
    const { rows } = await this.db.readQuery<{ eligible: boolean; target_ids: string[] | null }>(`WITH roots AS (
        SELECT owner FROM ${this.db.schema}.objects
        WHERE projection=$1 AND owner=ANY($2::text[]) AND type=$3 AND id=ANY($4::text[]) LIMIT ${maxDerivedBatch + 1}
      ), edges AS (
        SELECT owner, COALESCE(${from}_scope, owner) AS src, COALESCE(${to}_scope, owner) AS dst,
          ${to}_type AS target_type, ${to}_id AS target_id FROM ${this.db.schema}.links
        WHERE projection=$1 AND owner=ANY($2::text[]) AND ${from}_type=$3 AND ${from}_id=ANY($4::text[]) AND type=$5 LIMIT ${maxDerivedBatch + 1}
      )
      SELECT (SELECT count(*)=cardinality($4::text[]) AND bool_and(owner=$6) FROM roots)
        AND (SELECT count(*)<=${maxDerivedBatch} AND COALESCE(bool_and(owner=$6 AND src=$6 AND dst=$6 AND target_type=$7),true) FROM edges)
        AND NOT EXISTS (SELECT 1 FROM edges e JOIN ${this.db.schema}.objects o ON o.projection=$1
          AND o.type=e.target_type AND o.id=e.target_id AND o.owner=ANY($2::text[]) AND o.owner<>$6) AS eligible,
        ${collectTargets ? 'ARRAY(SELECT DISTINCT target_id FROM edges)' : 'NULL::text[]'} AS target_ids`,
      [this.model.projection, this.effectiveReadScopes, sourceType, ids, nav.link, this.owner, nav.target], this.client);
    return rows[0]?.eligible ? rows[0].target_ids ?? [] : undefined;
  }
  private async localDerivedBatch(
    sources: readonly ObjectRef[], nav: ReturnType<PublishedOntology['navigation']>, countLinks: readonly string[] = [],
  ) {
    const ids = await this.localLinks(sources, nav, countLinks.length > 0);
    if (!ids || (await this.batchCheckLiveReadable(sources)).size !== new Set(sources.map(ref => ref.id)).size) return false;
    // A stored filter also reads through the ownerless object cache. Check its entire next hop in this
    // same snapshot, without turning policy-hidden targets into required readable sources.
    if (ids.length) {
      const targets = ids.map(id => ({ type: nav.target, id }));
      for (const link of countLinks) {
        if (!await this.localLinks(targets, this.model.navigation(nav.target, link))) return false;
      }
    }
    return true;
  }
  private async linkedCounts(sources: readonly ObjectRef[], link: string) {
    const nav = this.model.navigation(sources[0]!.type, link);
    if (!this.model.objects.has(nav.target) || !Object.values(this.model.object(nav.target).properties).some(p => p.derived)
      || !this.access.canSeeModelData(this.model.document.classification) || !await this.localDerivedBatch(sources, nav)) return undefined;
    this.access.observeClassification(this.model.document.classification);
    const stored = await this.storedLinkedTargets(sources, nav, undefined, [], true);
    return stored && new Map([...stored].map(([key, items]) => [key, items.length]));
  }
  private async followDerivedTargets(sources: readonly ObjectRef[], link: string, nav: ReturnType<PublishedOntology['navigation']>) {
    if (this.client !== this.db.pool || !this.canBatchDerived(sources, nav.target)
      || Object.values(this.model.object(sources[0]!.type).properties).some(p => p.derived)
      || (Objects.kernels().mode !== 'off' && this.kernelContextAllowed())) return undefined;
    const countLinks = this.derivedCountLinks(nav.target);
    if (!countLinks) return undefined;
    const refs = sources.map(ref => objectRefSchema.parse(ref));
    const access = await this.access.fork();
    const result = await this.db.transaction(async client => {
      await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
      const child = new Objects(this.db, this.model, access, client);
      if (this.scopeRestriction) child.scopeRestriction = this.scopeRestriction;
      if (!await child.localDerivedBatch(refs, nav, countLinks)) return undefined;
      access.rowRule(this.model, nav.target);
      try {
        const { bySource, truncated } = await child.followBatch(refs, link);
        if (truncated) return undefined;
        const targets = new Map<string, ObjectData[]>();
        for (const [id, items] of bySource) targets.set(digest({ type: refs[0]!.type, id }), structuredClone(items));
        return targets;
      } catch (error) {
        // The combined evaluator can exhaust its budget even if every individual follow fits.
        if (derivedWorkLimit(error)) return undefined;
        throw error;
      }
    });
    if (!result) return undefined;
    if (!await access.canReturn(access.dataRequirements())) throw new Conflict('Derived result permissions changed');
    this.access.adoptReads(access);
    return result;
  }
  /** Internal prefetch supplies explicit fields. Only a direct two-argument traversal may evaluate full derived targets. */
  async linkedTargets(
    sources: readonly ObjectRef[],
    link: string,
    as?: string,
    linkedFields: readonly string[] = [],
  ): Promise<Map<string, ObjectData[]> | undefined> {
    const sourceType = sources[0]?.type;
    if (!sourceType || sources.some(source => source.type !== sourceType) || processLogTarget(this.model, sourceType)) return undefined;
    const nav = this.model.navigation(sourceType, link, as), target = nav.target;
    if (!this.model.objects.has(target) || [scenarioMetadataType, documentChunkType].includes(target) || processLogTarget(this.model, target)) return undefined;
    const definitions = this.model.object(target).properties;
    if (Object.values(definitions).some(property => property.derived)) {
      if (arguments.length === 2) return this.followDerivedTargets(sources, link, nav);
      // The evaluator normally uses queryStored for this hop. A derived property
      // elsewhere on the target need not force a separate query per source.
      if (arguments.length !== 4 || sources.length < 2 || as !== undefined || !this.model.objects.has(sourceType) || !linkedFields.length
        || linkedFields.some(field => !Object.hasOwn(definitions, field) || definitions[field]!.derived)) return undefined;
      // Only prefetch an edge the evaluator must traverse for every source. A
      // conditional or masked expression alone must not add read requirements.
      const alwaysRead = Object.entries(this.model.object(sourceType).properties).some(([field, { derived }]) => {
        if (derived?.op !== 'linked' || derived.path.length !== 1 || derived.path[0]!.as || derived.path[0]!.link !== link) return false;
        const rule = this.access.cellVisibility(this.model, sourceType, field);
        return rule.visible && !rule.policy;
      });
      if (!alwaysRead || !await this.localDerivedBatch(sources, nav)) return undefined;
      this.access.observeClassification(this.model.document.classification);
      const stored = await this.storedLinkedTargets(sources, nav, as, linkedFields);
      // A prefetched step is charged as one logical page. Keep per-page work limits.
      return stored && [...stored.values()].every(items => items.length <= 100) ? stored : undefined;
    }
    return this.storedLinkedTargets(sources, nav, as, linkedFields);
  }
  private async storedLinkedTargets(
    sources: readonly ObjectRef[], nav: ReturnType<PublishedOntology['navigation']>, as: string | undefined,
    linkedFields: readonly string[], countOnly = false,
  ) {
    const sourceType = sources[0]!.type, target = nav.target;
    await checkScopedScenario(this.db, this.model, this.access, this.client);
    this.access.definition(this.model, 'object', target);
    if (as) this.access.definition(this.model, 'interface', as);
    this.access.read(this.model, target);
    this.access.rowRule(this.model, target);
    this.access.definition(this.model, 'link', nav.link);
    const key = (id: string) => digest({ type: sourceType, id });
    const targets = new Map(sources.map(source => [key(source.id), [] as ObjectData[]]));
    const label = combineClassification(this.model.document.classification, this.model.links.get(nav.link)?.classification);
    if (!this.access.canSeeModelData(label)) return targets;
    this.access.observeClassification(label);
    if (!this.access.canRead(this.model, target)) return targets;
    const linkScopes = this.effectiveReadScopes;
    const targetScopes = this.scopesForType(target);
    if (!linkScopes.length || !targetScopes.length) return targets;
    const [from, to] = nav.forward ? ['from', 'to'] : ['to', 'from'], ids = sources.map(source => source.id), limit = countOnly ? maxDerivedBatch : 50000;
    if (this.db.objectScoped(this.client)) {
      const { rows } = await this.db.query(`SELECT l.${to}_type AS type,l.${to}_id AS id FROM ${this.db.schema}.links l
        WHERE l.projection=$1 AND l.owner=ANY($2::text[]) AND l.type=$3 AND l.${from}_type=$4 AND l.${from}_id=ANY($5::text[]) LIMIT $6`,
        [this.model.projection, linkScopes, nav.link, sourceType, ids, this.db.objectLockBudget + 1], this.client);
      await this.lockObjectsAcrossScopes([...sources, ...rows.map(row => ({ type: String(row.type), id: String(row.id) }))], linkScopes, 'shared');
    }
    const values: unknown[] = [linkScopes, this.model.projection];
    const bind = (value: unknown) => { values.push(value); return '$' + values.length; };
    const targetScopesParam = bind(targetScopes);
    const tables = this.viewTables(linkScopes, values, [target, sourceType]);
    const policy = this.access.rowSql(this.model, target, values, 'o.properties');
    if (this.access.capturingObjectReads && linkedFields.length) this.observeQueryFields(target, [target], linkedFields);
    this.recordSetQueryFields(target, [target], linkedFields);
    const { rows } = await this.db.readQuery(`${tables.prefix}SELECT DISTINCT ON (l.${from}_id COLLATE "C", o.type COLLATE "C", o.id COLLATE "C")
        l.${from}_id AS source_id,o.type,o.id,o.revision,o.properties
      FROM ${tables.links} l JOIN ${tables.objects} o ON o.projection=l.projection AND o.owner=COALESCE(l.${to}_scope, l.owner) AND o.type=l.${to}_type AND o.id=l.${to}_id
      WHERE l.owner=ANY($1::text[]) AND o.owner=ANY(${targetScopesParam}::text[]) AND l.projection=$2 AND l.type=${bind(nav.link)} AND l.${from}_type=${bind(sourceType)}
        AND l.${from}_id=ANY(${bind(ids)}::text[]) AND o.type=${bind(target)} AND ${policy}
        ${countOnly ? `AND COALESCE(l.${from}_scope,l.owner)=${bind(this.owner)}` : ''}
      ORDER BY l.${from}_id COLLATE "C", o.type COLLATE "C", o.id COLLATE "C", array_position($1::text[], l.owner) LIMIT ${bind(limit + 1)}`, values, this.client);
    if (rows.length > limit) return undefined;
    const records = rows.map(row => ({ source: String(row.source_id), object: this.row(row) }));
    await this.linkedSecurityReads(records.map(record => record.object));
    const definitions = this.model.object(target).properties;
    const fields = Object.keys(definitions).filter(field => !definitions[field]?.derived);
    for (const { source, object } of records) {
      this.access.readRow(this.model, object.ref.type, object.properties);
      if (this.access.capturingObjectReads && linkedFields.length) this.checkQueryCells(object, target, linkedFields);
      targets.get(key(source))?.push({ ...object, properties: Object.fromEntries(fields.map(field => [field,
        this.storedViewValue(object, target, field, field)])) });
    }
    return targets;
  }
  /** Records property-level cell rules, set-query provenance, and per-row cell checks for linked derived expressions when provenance capture is active. */
  observeLinkedProperty(target: string, field: string, objects: readonly ObjectData[]): void {
    if (!this.access.capturingObjectReads) return;
    if (!this.model.objects.has(target) || !this.access.canRead(this.model, target)) return;
    const root = field.split('.')[0]!;
    if (!Object.hasOwn(this.model.object(target).properties, root)) return;
    this.observeQueryFields(target, [target], [root]);
    this.recordSetQueryFields(target, [target], [root]);
    const pk = this.model.object(target).primaryKey;
    for (const object of objects) {
      if (object.ref.type !== target) continue;
      const cellProps = object.properties[pk] === null || object.properties[pk] === undefined
        ? { ...object.properties, [pk]: object.ref.id }
        : object.properties;
      this.access.cell(this.model, target, root, cellProps);
    }
  }
  async propertyVisible(ref:ObjectRef,field:string):Promise<boolean> {
    const object=await this.stored(ref);
    this.access.readRow(this.model,ref.type,object.properties);
    return this.access.cell(this.model,ref.type,field,object.properties);
  }
  /**
   * The objects `read` returns for these references, read together: one statement per type, each row checked and
   * masked as `read` does, and the derived values of the batch evaluated together. A reference whose object is missing
   * or unreadable is left out, where `read` would throw.
   */
  async readBatch(refs: readonly ObjectRef[]): Promise<ObjectData[]> {
    const byType = new Map<string, string[]>();
    for (const ref of refs.map(ref => objectRefSchema.parse(ref))) {
      if (ref.type === scenarioMetadataType || !this.model.objects.has(ref.type)) throw new InvalidInput('Batch reads cover published object types');
      let ids = byType.get(ref.type);
      if (!ids) { ids = []; byType.set(ref.type, ids); }
      ids.push(ref.id);
    }
    if (this.client === this.db.pool && [...byType.keys()].some(type => Object.values(this.model.object(type).properties).some(property => property.derived))) {
      const access = await this.access.fork();
      let adopted = false;
      try {
        const result = await this.db.transaction(async client => {
          await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
          const child = new Objects(this.db, this.model, access, client);
          if (this.scopeRestriction) child.scopeRestriction = this.scopeRestriction;
          return child.readBatch(refs);
        });
        if (!await access.canReturn(access.dataRequirements())) throw new Conflict('Derived result permissions changed');
        this.access.adoptReads(access);
        adopted = true;
        return result;
      } finally {
        if (!adopted && this.access.capturingObjectReads) this.access.adoptCapturedProvenance(access);
      }
    }
    const visible = await this.visibleBatch(byType);
    const evaluator = this.derivedProperties();
    await evaluator.prefetch(visible);
    return Promise.all(visible.map(object => evaluator.enrich(object)));
  }
  private async visibleBatch(byType: ReadonlyMap<string, string[]>, requiredFields?: readonly string[]) {
    const visible: ObjectData[] = [];
    for (const [type, ids] of byType) {
      if (processLogTarget(this.model, type)) this.requireExclusive('process log read');
      this.access.read(this.model, type);
      this.access.rowRule(this.model, type);
      const scopes = this.scopesForType(type);
      if (!scopes.length) continue;
      await this.lockObjectsAcrossScopes(ids.map(id => ({ type, id })), scopes, 'shared');
      await checkScopedScenario(this.db, this.model, this.access, this.client);
      const values: unknown[] = [scopes, type, ids, this.model.projection];
      const policy = type === documentChunkType || processLogTarget(this.model, type) ? this.access.rowSql(this.model, type, values, 'o.properties') : 'TRUE';
      const tables = this.viewTables(scopes, values, [type]);
      const { rows } = await this.db.readQuery(`${tables.prefix}SELECT DISTINCT ON (o.id COLLATE "C") o.type,o.id,o.revision,o.properties FROM ${tables.objects} o
        WHERE o.owner=ANY($1::text[]) AND o.type=$2 AND o.id=ANY($3::text[]) AND o.projection=$4 AND ${policy}
        ORDER BY o.id COLLATE "C", array_position($1::text[], o.owner)`, values, this.client);
      const records = rows.map(row => this.row(row));
      await this.linkedSecurityReads(records);
      for (const record of records) {
        let masked: ObjectData;
        try { masked = this.visible(record); }
        catch (error) { if (error instanceof PermissionDenied) continue; throw error; }
        // A field policy can depend on a stored value hidden in the masked result.
        if (requiredFields && !requiredFields.every(field =>
          this.access.snapshotCellAllowed(this.model, type, field, record.properties))) continue;
        visible.push(masked);
      }
    }
    return visible;
  }
  async read(input: ObjectRef, asOf?: AsOf): Promise<ObjectData> {
    if (asOf) return readObjectAsOf(this, input, asOf);
    return observeDecisionRead(this, { kind: 'object', ref: objectRefSchema.parse(input) }, () => this.readObject(input), observedObject);
  }
  async readTimeSeries(ref: ObjectRef, property: string, options: TimeSeriesQueryOptions = {}) {
    const kernels = Objects.kernels();
    const kernel = kernels.mode !== 'off' && this.client === this.db.pool && this.db.readsAsOwner(this.owner)
      ? await kernels.registry.kernelFor(this.db, this.model, false)
      : undefined;
    return new TimeSeriesSync(this.db).read(this.access, this.model, { object: ref, property, ...options }, kernel);
  }
  private async readObject(input: ObjectRef): Promise<ObjectData> {
    if(this.client===this.db.pool&&Object.values(this.model.object(input.type).properties).some(property=>property.derived)) {
      const access=await this.access.fork();
      let adopted = false;
      try {
        const result=await this.db.transaction(async client=>{
          await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ',[],client);
          const child = new Objects(this.db,this.model,access,client);
          if (this.scopeRestriction) child.scopeRestriction = this.scopeRestriction;
          return child.read(input);
        });
        if(!await access.canReturn(access.dataRequirements()))throw new Conflict('Derived result permissions changed');
        this.access.adoptReads(access);
        adopted = true;
        return result;
      } finally {
        if (!adopted && this.access.capturingObjectReads) this.access.adoptCapturedProvenance(access);
      }
    }
    return new DerivedProperties(this).enrich(await this.readStored(input));
  }
  async query(input: Query): Promise<{ items: ObjectData[]; cursor?: string }> {
    this.requireExclusive('set query');
    const args = querySchema.parse(input);
    if (args.asOf) {
      const result = await queryObjectsAsOf(this, args, args.asOf);
      const viewLabel = combineClassification(this.model.document.classification, this.model.interfaces.get(args.type)?.classification);
      if (this.access.canSeeModelData(viewLabel)) {
        const fields = queryFields(args);
        const types = this.model.concreteTypes(args.type).filter(type => this.access.canRead(this.model, type));
        this.observeQueryFields(args.type, types, fields);
        this.recordSetQueryFields(args.type, types, fields);
      }
      return result;
    }
    return observeDecisionRead(this, { kind: 'query', input: args }, () => this.queryPage(args), observedPage);
  }
  /**
   * One page of a query. A query the reference evaluates completely (it filters, orders, or reads derived properties or
   * nested fields) goes through the query kernel as EIGOS_KERNEL says, like an Object Set: `route` answers it from the
   * kernel, in the reference's order, and `shadow` compares the kernel's answer with the reference's.
   */
  private async queryPage(args: z.output<typeof querySchema>): Promise<{ items: ObjectData[]; cursor?: string }> {
    const kernels = Objects.kernels();
    const cursor = args.cursor ? kernelCursor(args.cursor) : undefined;
    const allowed = kernels.mode !== 'off' && this.client === this.db.pool && !capturingDecisionReads()
      && this.kernelContextAllowed() && this.completeQuery(args);
    // A kernel cursor continues only on the kernel, and a reference cursor only on the reference.
    if (!allowed && cursor) throw new InvalidInput('Query cursor expired; query again from the first page');
    if (allowed && kernels.mode === 'route' && (!args.cursor || cursor)) {
      const routed = await this.routedQuery(kernels, args, cursor);
      if (routed) {
        if (args.cursor === undefined) void this.compareQuery(kernels, args);
        return routed;
      }
      if (cursor) throw new InvalidInput('Query cursor expired; query again from the first page');
    }
    const page = await this.queryObjects(args);
    if (allowed && kernels.mode === 'shadow') await this.compareQuery(kernels, args);
    return page;
  }
  /** Whether the reference evaluates the query completely rather than reading it page by page from storage. */
  private completeQuery(args: z.output<typeof querySchema>) {
    try {
      return Boolean(args.filter || args.orderBy || queryFields(args).some(field => field.includes('.'))
        || this.model.concreteTypes(args.type).some(type => Object.values(this.model.object(type).properties).some(property => property.derived)));
    } catch { return false; }
  }
  private async routedQuery(kernels: KernelUse, args: z.output<typeof querySchema>, cursor?: KernelCursor) {
    const kernel = await kernels.registry.kernelFor(this.db, this.model, 'route');
    if (!kernel) return undefined;
    const identity = digest({
      owner: this.owner,
      scopes: this.effectiveReadScopes,
      release: this.model.release,
      scenario: this.model.scenario ?? null,
      args: { ...args, cursor: undefined, limit: undefined },
    });
    if (cursor && cursor.identity !== identity) throw new InvalidInput('Query cursor belongs to another query');
    const offset = cursor?.offset ?? 0;
    const result = await kernelAnswer(this.db, kernels.registry, this.model, () => this.kernelQuery(kernel, args, offset));
    if (!result) return undefined;
    if (cursor && result.membership !== cursor.membership) throw new InvalidInput('Query results changed since the previous page; query again from the first page');
    const end = offset + args.limit;
    return { items: result.items, cursor: end < result.total ? encodeKernelCursor({ identity, offset: end, membership: result.membership }) : undefined };
  }
  /**
   * One page from the kernel. Like the reference's complete evaluation, it reads with a fork of the access, which must
   * still be able to return what it read; this access adopts the reads once the kernel answered.
   */
  private async kernelQuery(kernel: KernelClient, args: z.output<typeof querySchema>, offset: number) {
    const fork = await this.access.fork();
    let adopted = false;
    try {
      const result = await queryWithKernel(kernel, this.model, fork, new Objects(this.db, this.model, fork), { query: args, offset });
      if (!result) return undefined;
      if (!await fork.canReturn(fork.dataRequirements())) throw new Conflict('Query permissions changed');
      this.access.adoptReads(fork);
      adopted = true;
      return result;
    } finally {
      if (!adopted && this.access.capturingObjectReads) this.access.adoptCapturedProvenance(fork);
    }
  }
  private compareQuery(kernels: KernelUse, args: z.output<typeof querySchema>) {
    const offset = args.cursor ? referenceOffset(args.cursor) : 0;
    return compareWithKernel(this.db, kernels, this.access, this.model, 'query', args, async fork => {
      const page = await new Objects(this.db, this.model, fork).queryObjects(args);
      return { items: page.items, more: Boolean(page.cursor) };
    }, async (client, fork) => {
      const result = await new Objects(this.db, this.model, fork).kernelQuery(client, args, offset);
      return result && { items: result.items, more: offset + args.limit < result.total };
    });
  }
  async queryAmong(input: Query, ids: readonly string[]): Promise<ObjectData[]> {
    this.requireExclusive('set query');
    const args = querySchema.parse({ ...input, limit: 100, cursor: undefined });
    const items: ObjectData[] = [];
    let cursor: string | undefined;
    do {
      const page = await this.queryObjects({ ...args, cursor }, true, ids);
      items.push(...page.items);
      cursor = page.cursor;
    } while (cursor);
    return items;
  }
  async queryAll(input: Query, maximum?: number): Promise<ObjectData[]> {
    this.requireExclusive('set query');
    const args = querySchema.parse({ ...input, limit: 100, cursor: undefined });
    const items: ObjectData[] = [];
    let cursor: string | undefined;
    do {
      const remaining = (maximum ?? Infinity) - items.length;
      const page = await this.queryObjects({ ...args, cursor }, true, undefined, remaining);
      if (maximum !== undefined && items.length + page.items.length > maximum) {
        throw new LimitExceededError('Object set exceeds the complete evaluation limit', { details: { limit: maximum } });
      }
      items.push(...page.items);
      cursor = page.cursor;
    } while (cursor);
    return items;
  }
  /** `among` restricts the query to those object ids of its type. */
  private async queryObjects(args: z.output<typeof querySchema>, complete = false, among?: readonly string[], remaining = Infinity): Promise<{ items: ObjectData[]; cursor?: string }> {
    const fields = queryFields(args);
    this.access.definition(this.model, this.model.interfaces.has(args.type) ? 'interface' : 'object', args.type);
    const viewLabel = combineClassification(this.model.document.classification, this.model.interfaces.get(args.type)?.classification);
    if (!this.access.canSeeModelData(viewLabel)) return { items: [], cursor: undefined };
    this.access.observeClassification(viewLabel);
    const types = this.model.concreteTypes(args.type);
    for (const field of fields) this.model.propertyPath(args.type, field);
    const derived=types.some(type=>Object.values(this.model.object(type).properties).some(property=>property.derived));
    const plainStored = !among && !derived && !args.from && !args.asOf && !this.model.scenario
      && !this.model.interfaces.has(args.type) && args.type !== scenarioMetadataType && !processLogTarget(this.model, args.type)
      && args.type !== documentType && args.type !== documentChunkType
      && !this.access.capturingObjectReads && !capturingDecisionReads();
    if (!args.filter && !args.orderBy && !derived && !fields.some(field => field.includes('.'))) {
      return complete && plainStored ? this.queryStoredWithFields(args, among, [], remaining) : this.queryStored(args, among);
    }
    if(this.client===this.db.pool) {
      const access=await this.access.fork();
      let adopted = false;
      try {
        const result=await this.db.transaction(async client=>{
          await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ',[],client);
          const child = new Objects(this.db,this.model,access,client);
          if (this.scopeRestriction) child.scopeRestriction = this.scopeRestriction;
          return child.queryObjects(args,complete,among,remaining);
        });
        if(!await access.canReturn(access.dataRequirements()))throw new Conflict('Query permissions changed');
        this.access.adoptReads(access);
        adopted = true;
        return result;
      } finally {
        if (!adopted && this.access.capturingObjectReads) this.access.adoptCapturedProvenance(access);
      }
    }
    const evaluator = this.derivedProperties();
    const definitions = this.model.interfaces.get(args.type)?.properties ?? this.model.object(args.type).properties;
    const project = async (raw: ObjectData) => {
      const enriched = await evaluator.enrich(raw);
      const properties = Object.fromEntries(Object.keys(definitions).map(field => {
        const local = this.model.propertyName(raw.ref.type, args.type, field);
        return [field, local && this.visibleViewField(args.type, field) ? enriched.properties[local] ?? null : null];
      }));
      return { ...enriched, properties };
    };
    const pageStored = plainStored && !complete && !!args.orderBy && !this.model.evaluation
      && !this.change && !this.overriddenOwner && !this.db.objectScoped(this.client)
      && fields.every(field => !field.includes('.'));
    const pushed = await this.scalarCandidates(args, among, pageStored);
    // Extended cursors bind the full enriched result, including unselected derived values.
    // Only skip enrichment when authorization and ordering are complete and no cursor is involved.
    const selected = args.select;
    const singlePage = pushed && pushed.objects.length <= args.limit;
    if (derived && selected && pushed?.ordered && !args.cursor && (complete || singlePage)
      && !among && !args.asOf && !this.model.evaluation
      && (this.model.scenario ? singlePage : !args.from)
      && !this.change && !this.overriddenOwner && !this.db.objectScoped(this.client)
      && !this.model.interfaces.has(args.type) && this.ordinaryType(args.type)
      && !this.access.capturingObjectReads && (!capturingDecisionReads() || (this.model.scenario && complete && !args.from))
      && fields.every(field => !field.includes('.') && Object.hasOwn(definitions, field) && !definitions[field]?.derived)) {
      const page = { items: pushed.objects.map(object => ({
        ...object,
        properties: Object.fromEntries(selected.map(field =>
          [field, this.visibleViewField(args.type, field) ? object.properties[field] ?? null : null])),
      })), cursor: undefined };
      // queryAll bypasses query(). A complete single page can use the same replayable
      // observation, including membership, order, masked cells and object revisions.
      return capturingDecisionReads()
        ? observeDecisionRead(this, { kind: 'query', input: args }, async () => page, observedPage)
        : page;
    }
    let matching: ObjectData[];
    if (pushed) {
      matching = [];
      await evaluator.prefetch(pushed.objects);
      for (const item of pushed.objects) matching.push(await project(item));
    } else {
      const candidates: ObjectData[] = [], all: ObjectData[] = [];
      let cursor: string | undefined;
      do {
        const page = await this.queryStoredWithFields(
          { type: args.type, from: args.from, intervalOverlap: args.intervalOverlap, limit: 100, cursor },
          among,
          fields,
          complete && plainStored ? 10000 - candidates.length : undefined,
        );
        for (const item of page.items) {
          candidates.push(args.type === item.ref.type ? item : await this.readStored(item.ref));
          if (candidates.length > 10000) throw new LimitExceededError('Extended query exceeds 10000 complete candidate objects', { details: { limit: 10000 } });
        }
        cursor = page.cursor;
      } while (cursor);
      await evaluator.prefetch(candidates);
      for (const item of candidates) all.push(await project(item));
      const regex = await regexMatches(args.filter, all);
      matching = all.filter(object => Object.entries(args.where).every(([field, value]) =>
        digest(nestedValue(object.properties, field)) === digest(value)) &&
        (!args.filter || matchesPredicate(args.filter, object.properties, regex)));
    }
    if (!pushed?.ordered) matching.sort((left, right) => {
      for (const order of args.orderBy ?? []) {
        const a = nestedValue(left.properties, order.property);
        const b = nestedValue(right.properties, order.property);
        const comparison = compareValues(a, b);
        if (comparison) return a === null || b === null ? comparison : order.direction === 'desc' ? -comparison : comparison;
      }
      return Buffer.compare(Buffer.from(JSON.stringify(left.ref)), Buffer.from(JSON.stringify(right.ref)));
    });
    const select = (object: ObjectData) => args.select
      ? { ...object, properties: Object.fromEntries(args.select.map(field => [field, nestedValue(object.properties, field)])) }
      : object;
    if (pushed?.page) return { items: matching.map(select), cursor: pushed.page.cursor };
    const identity=digest({owner:this.owner,scopes:this.effectiveReadScopes,release:this.model.release,scenario:this.model.scenario ?? null,args:{...args,cursor:undefined,limit:undefined},objects:matching});
    const offset=args.cursor?z.strictObject({query:z.literal(identity),offset:z.number().int().min(0).max(matching.length)}).parse(decodeQueryCursor(args.cursor)).offset:0;
    const end=complete?matching.length:offset+args.limit;
    const items=matching.slice(offset,end).map(select);
    return {items,cursor:end<matching.length?Buffer.from(JSON.stringify({query:identity,offset:end})).toString('base64url'):undefined};
  }
  private storedViewValue(object: ObjectData, view: string, field: string, local: string) {
    if (!this.visibleViewField(view, field)) return null;
    if (!Object.hasOwn(object.properties, local)) return undefined;
    return this.access.cell(this.model, object.ref.type, local, object.properties) ? object.properties[local] : null;
  }
  private visibleViewField(view: string, field: string) {
    const iface = this.model.interfaces.get(view);
    const label = combineClassification(
      this.model.document.classification,
      combineClassification(iface?.classification, iface?.properties[field]?.classification),
    );
    if (!this.access.canSeeModelData(label)) return false;
    this.access.observeClassification(label);
    return true;
  }
  private observeQueryFields(view: string, types: readonly string[], fields: readonly string[]) {
    const roots = [...new Set(fields.map(field => field.split('.')[0]!))];
    for (const root of roots) {
      if (!this.visibleViewField(view, root)) continue;
      for (const type of types) {
        const local = this.model.propertyName(type, view, root);
        if (local !== undefined) {
          this.access.cellRule(this.model, type, local);
        }
      }
    }
  }
  private recordSetQueryFields(view: string, types: readonly string[], fields: readonly string[]) {
    if (!this.access.capturingObjectReads) return;
    const roots = [...new Set(fields.map(field => field.split('.')[0]!))];
    for (const type of types) {
      const locals: string[] = [];
      for (const root of roots) {
        if (!this.visibleViewField(view, root)) continue;
        const local = this.model.propertyName(type, view, root);
        if (local !== undefined) locals.push(local);
      }
      this.access.recordSetQuery(this.model, type, locals);
    }
  }
  private checkQueryCells(record: ObjectData, view: string, fields: readonly string[]) {
    const roots = [...new Set(fields.map(field => field.split('.')[0]!))];
    for (const root of roots) {
      if (!this.visibleViewField(view, root)) continue;
      const local = this.model.propertyName(record.ref.type, view, root);
      if (local !== undefined) {
        this.access.cell(this.model, record.ref.type, local, record.properties);
      }
    }
  }
  private mayUseStoredFields(view: string, types: string[], fields: string[]) {
    return types.every(type => type !== scenarioMetadataType && !processLogTarget(this.model, type)
      && fields.every(field => {
        const [root, ...nested] = field.split('.');
        if (nested.some(part => /^0[0-9]+$|^[0-9]{10,}$/.test(part))) return false;
        const local = this.model.propertyName(type, view, root!);
        return !local || !this.model.object(type).properties[local]?.derived;
      }));
  }
  private async storedSelection(args: z.output<typeof querySchema>, inlineView = false, among?: readonly string[]) {
    await checkScopedScenario(this.db, this.model, this.access, this.client);
    this.access.definition(this.model, this.model.interfaces.has(args.type) ? 'interface' : 'object', args.type);
    const viewLabel = combineClassification(this.model.document.classification, this.model.interfaces.get(args.type)?.classification);
    if (!this.access.canSeeModelData(viewLabel)) return undefined;
    this.access.observeClassification(viewLabel);
    const navigation = args.from && this.model.navigation(args.from.object.type, args.from.link, args.from.as);
    let sourceOwner: string | undefined;
    if (args.from && navigation) {
      if (args.from.as) this.access.definition(this.model, 'interface', args.from.as);
      this.lastReadOwner = undefined;
      await this.readStored(args.from.object);
      sourceOwner = await this.sourceOwnerFor(args.from.object);
      this.access.read(this.model, navigation.target);
      this.access.rowRule(this.model, navigation.target);
      this.access.definition(this.model, 'link', navigation.link);
      const label = combineClassification(this.model.document.classification, this.model.links.get(navigation.link)?.classification);
      if (!this.access.canSeeModelData(label)) return undefined;
      this.access.observeClassification(label);
    }
    const types = this.model.concreteTypes(args.type).filter(type => (!navigation || type === navigation.target) && this.access.canRead(this.model, type));
    if (!types.length) return undefined;
    const scopes = this.scopesForTypes(types);
    const linkScopes = this.effectiveReadScopes;
    if (!scopes.length) return undefined;
    const values: unknown[] = [scopes, types, this.model.projection];
    const bind = (value: unknown) => { values.push(value); return '$' + values.length; };
    // The shadow check references the view twice. Push filters into both branches.
    const checkShadow = scopes.length > 1 && !(args.from && navigation);
    const tables = this.viewTables(linkScopes, values, [...types, ...(args.from ? [args.from.object.type] : [])], inlineView || checkShadow);
    const policies = types.map(type => {
      this.access.read(this.model, type);
      const typeScopes = this.scopesForType(type);
      const scopeCheck = typeScopes.length === scopes.length ? '' : `o.owner=ANY(${bind(typeScopes)}::text[]) AND `;
      return `(o.type=${bind(type)} AND ${scopeCheck}${this.access.rowSql(this.model, type, values, 'o.properties')})`;
    });
    const clauses = ['o.owner=ANY($1::text[])', 'o.type=ANY($2::text[])', 'o.projection=$3', '(' + policies.join(' OR ') + ')'];
    if (checkShadow) {
      clauses.push(`(o.owner=${bind(scopes[0]!)} OR NOT EXISTS (
        SELECT 1 FROM ${tables.objects} shadow
        WHERE shadow.projection=o.projection AND shadow.type=o.type AND shadow.id=o.id
          AND shadow.owner=ANY($1::text[]) AND array_position($1::text[], shadow.owner) < array_position($1::text[], o.owner)
      ))`);
    }
    if (among) clauses.push(`o.id=ANY(${bind([...among])}::text[])`);
    if (args.from && navigation) {
      const source = navigation.forward ? 'from' : 'to', target = navigation.forward ? 'to' : 'from';
      const sourceScopeClause = sourceOwner ? ` AND COALESCE(l.${source}_scope, l.owner)=${bind(sourceOwner)}` : '';
      clauses.push(`EXISTS(SELECT 1 FROM ${tables.links} l WHERE l.projection=o.projection AND l.owner=ANY(${bind(linkScopes)}::text[])
        AND l.type=${bind(navigation.link)} AND l.${source}_type=${bind(args.from.object.type)} AND l.${source}_id=${bind(args.from.object.id)}${sourceScopeClause}
        AND l.${target}_type=o.type AND l.${target}_id=o.id AND COALESCE(l.${target}_scope, l.owner)=o.owner)`);
    }
    const property = this.storedFields(types, values, args.type);
    // Add an indexable necessary condition only for readable, unmarked scalar cells.
    if (types.length === 1 && types[0] === args.type && !processLogTarget(this.model, args.type)
      && !this.access.hasObjectPolicy(this.model, args.type)) {
      const exact = Object.entries(args.where).filter(([field, value]) => value !== null && !field.includes('.')
        && this.access.canSeeModelData(this.model.object(args.type).properties[field]?.classification)
        && this.access.property(this.model, args.type, field));
      if (exact.length) clauses.push(`o.properties @> ${bind(JSON.stringify(Object.fromEntries(exact)))}::jsonb`);
    }
    // Positive top-level/conjunctive full-text predicates use `object_search_index` GIN narrowing on live queries.
    if (!this.model.scenario && !args.asOf && args.filter && !processLogTarget(this.model, args.type)) {
      const ftQueries: string[] = [];
      const collectPositiveFt = (pred: Predicate) => {
        if (pred.op === 'all') {
          for (const child of pred.predicates) collectPositiveFt(child);
        } else if (pred.op === 'fullText' || pred.op === 'phrase' || pred.op === 'prefix') {
          const tokens = tokenizeFullText(pred.value);
          if (tokens.length && tokens.every(tok => /^[a-z0-9]+$/.test(tok))) {
            const q = buildSimpleTsQuery(pred.op, pred.value, pred.op === 'fullText' ? (pred.match ?? 'all') : 'all');
            if (q) ftQueries.push(q);
          }
        }
      };
      collectPositiveFt(args.filter);
      if (ftQueries.length) {
        const combined = ftQueries.map(q => `(${q})`).join(' & ');
        clauses.push(`(EXISTS (
          SELECT 1 FROM ${this.db.schema}.object_search_index osi
          WHERE osi.projection=o.projection AND osi.owner=o.owner AND osi.type=o.type AND osi.id=o.id
            AND (osi.search_vector @@ to_tsquery('simple', ${bind(combined)}::text) OR osi.truncated)
        ) OR NOT EXISTS (
          SELECT 1 FROM ${this.db.schema}.object_search_index osi_row
          WHERE osi_row.projection=o.projection AND osi_row.owner=o.owner AND osi_row.type=o.type AND osi_row.id=o.id
        ))`);
      }
    }
    if (args.intervalOverlap) {
      const window = args.intervalOverlap;
      const fields = [window.start, window.end];
      if (fields.some(field => this.model.propertyPath(args.type, field).format !== 'date-time')
        || !this.mayUseStoredFields(args.type, types, fields))
        throw new Conflict('Time windows require stored date-time properties');
      const timestamp = (field: string) => {
        const raw = `(${property(field)}#>>'{}')`;
        const millis = `regexp_replace(${raw}, '([.][0-9]{3})[0-9]+', '\\1')`;
        return `(CASE WHEN pg_input_is_valid(${millis},'timestamptz') THEN ${millis}::timestamptz END)`;
      };
      const start = timestamp(window.start), end = timestamp(window.end);
      const overlap = `(${start}<${bind(new Date(window.until).toISOString())}::timestamptz AND ${end}>${bind(new Date(window.from).toISOString())}::timestamptz)`;
      const known = `${start}<${end}`;
      clauses.push(window.includeUnknown ? `((${known}) IS NOT TRUE OR ${overlap})` : `(${known} AND ${overlap})`);
    }
    for (const [field, value] of Object.entries(args.where)) clauses.push(`${property(field)}=${bind(JSON.stringify(value))}::jsonb`);
    return { values, bind, clauses, property, tables, types };
  }
  private storedFields(types: string[], values: unknown[], defaultView: string) {
    const fields = new Map<string, string>();
    const bind = (value: unknown) => { values.push(value); return '$' + values.length; };
    return (path: string, view = defaultView) => {
      const key = JSON.stringify([view, path]), cached = fields.get(key);
      if (cached) return cached;
      const [root, ...nested] = path.split('.');
      if (!this.visibleViewField(view, root!)) return "'null'::jsonb";
      const cases = types.flatMap(type => {
        const local = this.model.propertyName(type, view, root!);
        if (!local) return [];
        const kind = bind(type), allowed = this.access.cellSql(this.model, type, local, values, 'o.properties');
        return [`WHEN o.type=${kind} AND ${allowed} THEN o.properties#>${bind([local, ...nested])}::text[]`];
      });
      const expression = cases.length ? `COALESCE((CASE ${cases.join(' ')} END),'null'::jsonb)` : "'null'::jsonb";
      fields.set(key, expression);
      return expression;
    };
  }
  private supportsScalarFilter(args: z.output<typeof querySchema>, types: string[]) {
    return supportsStoredPredicate(args.filter)
      && this.mayUseStoredFields(args.type, types, [...Object.keys(args.where), ...predicateFields(args.filter)]);
  }

  private supportsScalarOrder(args: z.output<typeof querySchema>, types: string[]) {
    return !args.orderBy || this.mayUseStoredFields(args.type, types, args.orderBy.map(item => item.property))
      && args.orderBy.every(item => supportsStoredOrder(this.model.propertyPath(args.type, item.property)));
  }

  /** Query execution checks each referenced ORDER BY cell before it reads any rows, including for an empty result. */
  recordsStoredOrderFields(args: z.output<typeof querySchema>) {
    return Boolean(args.orderBy?.length);
  }
  private storedPageOrder(args: z.output<typeof querySchema>, property: (path: string) => string) {
    const keys = args.orderBy!.map(item => ({ ...item, schema: this.model.propertyPath(args.type, item.property) }));
    // Check the whole ordering before binding any extra SQL parameters.
    if (!keys.every(({ schema }) => supportsStoredOrder(schema)
      || valueKinds(schema).every(kind => kind === 'string' || kind === 'null'))) return undefined;
    return keys.map(({ property: field, direction, schema }) => {
      const suffix = direction.toUpperCase() + ' NULLS LAST';
      if (supportsStoredOrder(schema)) return `NULLIF(${property(field)},'null'::jsonb) ${suffix}`;
      // JS orders UTF-16 surrogate pairs before U+E000, unlike UTF-8 byte order.
      // Tag both ranges, including literal tag characters, to preserve JS order.
      const text = `(${property(field)}#>>'{}') COLLATE "C"`;
      return String.raw`CASE WHEN ${text} ~ U&'[\E000-\+10FFFF]' THEN
        regexp_replace(regexp_replace(${text}, U&'([\E000-\FFFF])', U&'\E001\005C1', 'g'),
          U&'([\+010000-\+10FFFF])', U&'\E000\005C1', 'g')
        ELSE ${text} END ${suffix}`;
    });
  }

  private async scalarCandidates(args: z.output<typeof querySchema>, among: readonly string[] | undefined, pageStored: boolean) {
    const types = this.model.concreteTypes(args.type);
    if (!this.supportsScalarFilter(args, types)) return undefined;
    const selection = await this.storedSelection(args, false, among);
    if (!selection) return { objects: [], ordered: true };
    const fields = queryFields(args);
    this.observeQueryFields(args.type, selection.types, fields);
    this.recordSetQueryFields(args.type, selection.types, fields);
    const { values, bind, clauses, property, tables } = selection;
    if (args.filter) clauses.push(storedPredicate(args.filter, property, bind));
    // Only skip per-row checks when the entire stored snapshot is visible and
    // no policy or provenance needs to record the rows outside the page.
    const cursor = pageStored && args.cursor
      ? z.strictObject({query: z.string(), offset: z.number().int().min(0).max(10000)}).parse(decodeQueryCursor(args.cursor))
      : undefined;
    const names = pageStored ? Object.keys(this.model.object(args.type).properties) : [];
    const pageOrder = pageStored && (!cursor || cursor.query.startsWith('sorted:'))
      && !this.access.needsEgressRead(this.model, args.type)
      && names.every(field => !this.access.hasPropertySecurity(this.model, args.type, field)
        && this.access.cellVisibility(this.model, args.type, field).visible)
      ? this.storedPageOrder(args, property) : undefined;
    const ordered = !!pageOrder || this.supportsScalarOrder(args, types);
    const order = pageOrder ?? (ordered ? (args.orderBy ?? []).map(item =>
      `NULLIF(${property(item.property)},'null'::jsonb) ${item.direction.toUpperCase()} NULLS LAST`) : []);
    order.push('to_json(o.type)::text COLLATE "C"', 'to_json(o.id)::text COLLATE "C"');
    const source = `SELECT o.type,o.id,o.revision,o.properties FROM ${tables.objects} o WHERE ${clauses.join(' AND ')}`;
    let rows: Record<string, unknown>[], total: number, page: { cursor?: string } | undefined;
    if (pageOrder) {
      // One bounded snapshot for both the page and the full membership check.
      // Hash whole rows (even unselected cells), not just revisions that may be reused.
      const offset = cursor?.offset ?? 0;
      const { rows: [snapshot] } = await this.db.readQuery<{ total: number; membership: string | null; page: Record<string,unknown>[] }>(
        `WITH candidates AS MATERIALIZED (${source} LIMIT 10001)
         SELECT count(*)::int AS total,
           encode(sha256(string_agg(sha256(record_send(row(c.id,c.revision,c.properties))),
             ''::bytea ORDER BY c.id COLLATE "C")), 'hex') AS membership,
           ARRAY(SELECT row_to_json(o) FROM candidates o ORDER BY ${order.join(', ')}
             LIMIT ${bind(args.limit)} OFFSET ${bind(offset)}) AS page
         FROM candidates c`, values, this.client);
      total = snapshot!.total;
      rows = snapshot!.page;
      const query = 'sorted:' + digest({ owner: this.owner, scopes: this.effectiveReadScopes, release: this.model.release,
        projection: this.model.projection, args: { ...args, cursor: undefined, limit: undefined }, membership: snapshot!.membership });
      if (total <= 10000 && cursor && (cursor.query !== query || offset > total)) throw new InvalidInput('Query cursor expired; query again from the first page');
      const next = offset + args.limit;
      page = { cursor: next < total ? Buffer.from(JSON.stringify({ query, offset: next })).toString('base64url') : undefined };
      if (total) this.observeQueryFields(args.type, selection.types, names);
    } else {
      rows = (await this.db.readQuery(`${tables.prefix}${source} ORDER BY ${order.join(', ')} LIMIT 10001`, values, this.client)).rows;
      total = rows.length;
    }
    if (total > 10000) throw new LimitExceededError('Extended query exceeds 10000 matching objects', { details: { limit: 10000 } });
    const records = rows.map(row => this.row(row));
    await this.linkedSecurityReads(records);
    return {
      objects: records.map(record => {
        const visible = this.visible(record);
        this.checkQueryCells(record, args.type, fields);
        return visible;
      }),
      ordered, page,
    };
  }
  /** `among` restricts the query to those object ids of its type. */
  async queryStored(input: Query, among?: readonly string[]):Promise<{items:ObjectData[];cursor?:string}> {
    return this.queryStoredWithFields(input, among, []);
  }
  private async queryStoredWithFields(input: Query, among?: readonly string[], extraFields: readonly string[] = [], remaining = 0):Promise<{items:ObjectData[];cursor?:string}> {
    if (input.type === scenarioMetadataType || input.type === scenarioInterfaceName && this.model.interfaces.has(scenarioInterfaceName)) {
      this.requireExclusive('set query');
      if (input.intervalOverlap) throw new Conflict('Time windows require stored date-time properties');
      if (input.type === scenarioInterfaceName) this.access.definition(this.model, 'interface', input.type);
      return scenarioMetadataQuery(this, input, among);
    }
    const args = querySchema.parse(input);
    if (!args.from) this.requireExclusive('set query');
    const selection = await this.storedSelection(args, false, among);
    if (!selection) return { items: [], cursor: undefined };
    const referencedFields = [...new Set([...queryFields(args), ...extraFields])];
    this.observeQueryFields(args.type, selection.types, referencedFields);
    this.recordSetQueryFields(args.type, selection.types, referencedFields);
    if (args.from) await this.lockRelationshipTargets(args.from.object, args.from.link, args.from.as);
    const { values, bind, clauses, tables, types } = selection;
    const queryDigest = digest({ ...args, cursor: undefined, owner: this.owner, scopes: this.effectiveReadScopes, release: this.model.release, scenario: this.model.scenario ?? null });
    if (args.cursor) {
      const cursor = z.strictObject({ query: z.literal(queryDigest), type: z.string(), id: z.string() }).parse(decodeQueryCursor(args.cursor));
      clauses.push(`(o.type COLLATE "C",o.id COLLATE "C")>(${bind(cursor.type)},${bind(cursor.id)})`);
    }
    // Coalesce at most five internal pages. Stop at the original page containing
    // the first excess row so later rows cannot affect authorization or errors.
    // The public limit and cursor digest still describe a single logical page.
    const batchSize = remaining >= args.limit
      ? args.limit * Math.min(5, Math.floor(remaining / args.limit) + 1)
      : args.limit;
    const result = await this.db.readQuery(`${tables.prefix}SELECT o.type,o.id,o.revision,o.properties FROM ${tables.objects} o
      WHERE ${clauses.join(' AND ')} ORDER BY o.type COLLATE "C",o.id COLLATE "C" LIMIT ${bind(batchSize + 1)}`, values, this.client);
    const records = result.rows.slice(0, batchSize).map(row => this.row(row));
    await this.linkedSecurityReads(records);
    const fields = args.select ?? Object.keys(this.model.interfaces.get(args.type)?.properties ?? this.model.object(args.type).properties).filter(field=>types.some(type=>{const local=this.model.propertyName(type,args.type,field);return local&&!this.model.object(type).properties[local]?.derived;}));
    const items = records.map(object => {
      this.access.readRow(this.model, object.ref.type, object.properties);
      this.checkQueryCells(object, args.type, referencedFields);
      return {
        ...object,
        properties: Object.fromEntries(fields.flatMap(field => {
          const local = this.model.propertyName(object.ref.type, args.type, field);
          if (local === undefined) return [];
          return [[field, this.storedViewValue(object, args.type, field, local)]];
        })),
      };
    });
    const last = records.at(-1)?.ref;
    return { items, cursor: result.rows.length > batchSize && last ? Buffer.from(JSON.stringify({ query: queryDigest, ...last })).toString('base64url') : undefined };
  }
  /** Compile membership when this read needs no per-row authorization evidence. */
  async storedSetSelection(input: Query, path: readonly { link: string; as?: string }[]) {
    this.requireExclusive('set query');
    const args = querySchema.parse(input), start = args.type;
    const eligible = (type: string) => this.model.objects.has(type) && this.access.canRead(this.model, type)
      && type !== scenarioMetadataType && !processLogTarget(this.model, type) && !this.access.hasObjectPolicy(this.model, type);
    if (args.orderBy || !eligible(start) || !supportsStoredPredicate(args.filter)) return undefined;
    let type = start;
    const hops = [];
    for (const step of path) {
      let navigation;
      try { navigation = this.model.navigation(type, step.link, step.as); }
      catch { return undefined; }
      if (!eligible(navigation.target)
        || !this.access.canDefine(this.model, 'link', navigation.link)
        || !this.access.canSeeModelData(combineClassification(this.model.document.classification, this.model.links.get(navigation.link)?.classification))
        || step.as && !this.access.canDefine(this.model, 'interface', step.as)) return undefined;
      hops.push({ navigation, as: step.as });
      type = navigation.target;
    }
    const fields = queryFields(args);
    if (!this.mayUseStoredFields(start, [start], fields)) return undefined;
    for (const field of fields) this.model.propertyPath(start, field);
    const selection = await this.storedSelection(args, hops.length > 0);
    if (!selection) return undefined;
    this.observeQueryFields(start, selection.types, fields);
    this.recordSetQueryFields(start, selection.types, fields);
    const { values, bind, clauses, tables } = selection;
    if (this.access.canSeeModelData(this.model.document.classification)) {
      this.access.observeClassification(this.model.document.classification);
    }
    if (args.filter) clauses.push(storedPredicate(args.filter, selection.property, bind));
    let prefix = tables.prefix;
    let relation = tables.objects;
    let filter = 'WHERE ' + clauses.join(' AND ');
    if (hops.length) {
      const columns = 'o.owner,o.type,o.id,o.revision,o.properties';
      relation = 'object_set_seed';
      const linkScopesParam = bind(this.effectiveReadScopes);
      const steps = [`${relation} AS (SELECT o.owner, o.id FROM ${tables.objects} o ${filter})`];
      let sourceType = start;
      for (const [index, { navigation: nav, as }] of hops.entries()) {
        if (as) this.access.definition(this.model, 'interface', as, true);
        this.access.definition(this.model, 'link', nav.link, true);
        this.access.read(this.model, nav.target);
        this.recordSetQueryFields(nav.target, [nav.target], []);
        const hopScopes = this.scopesForType(nav.target);
        if (!hopScopes.length) return undefined;
        const hopScopesParam = bind(hopScopes);
        const source = bind(sourceType), target = bind(nav.target), relationship = bind(nav.link);
        const policy = this.access.rowSql(this.model, nav.target, values, 'o.properties');
        const from = nav.forward ? 'from' : 'to', to = nav.forward ? 'to' : 'from';
        const name = 'object_set_hop_' + index, keys = 'object_set_targets_' + index;
        steps.push(`${keys} AS MATERIALIZED (
          SELECT DISTINCT COALESCE(l.${to}_scope, l.owner) AS owner, l.${to}_id AS id
          FROM ${tables.links} l JOIN ${relation} frontier ON frontier.id=l.${from}_id AND frontier.owner=COALESCE(l.${from}_scope, l.owner)
          WHERE l.owner=ANY(${linkScopesParam}::text[]) AND l.projection=$3 AND l.type=${relationship} AND l.${from}_type=${source} AND l.${to}_type=${target}
        )`, `${name} AS (
          SELECT DISTINCT ON (o.id COLLATE "C") ${columns} FROM ${tables.objects} o JOIN ${keys} target ON target.id=o.id AND target.owner=o.owner
          WHERE o.owner=ANY(${hopScopesParam}::text[]) AND o.projection=$3 AND o.type=${target} AND ${policy}
          ORDER BY o.id COLLATE "C", array_position(${hopScopesParam}::text[], o.owner)
        )`);
        relation = name;
        sourceType = nav.target;
      }
      prefix = (prefix ? prefix.trimEnd() + ', ' : 'WITH ') + steps.join(', ') + ' ';
      filter = '';
    }
    const property = hops.length ? this.storedFields([type], values, type) : selection.property;
    return { type, prefix, relation, filter, values, bind, property };
  }
  private recordSetRead() {
    if (this.model.scenario) this.access.recordScenarioRead(this.model, this.model.scenario, this.model.release);
  }
  private async readSetQuery(statement: string, values: unknown[], traversal: boolean) {
    if (traversal) {
      await this.db.query('SET LOCAL enable_nestloop=off', [], this.client);
    }
    return this.db.readQuery(statement, values, this.client);
  }
  async readStoredSet(input: Query, path: readonly { link: string; as?: string }[], limit: number) {
    this.requireExclusive('set query');
    const args = querySchema.parse(input);
    const fields = queryFields(args);
    const selection = await this.storedSetSelection(input, path);
    if (!selection || Object.values(this.model.object(selection.type).properties).some(property => property.derived)) return undefined;
    const { prefix, relation, filter, values, bind } = selection;
    const result = await this.readSetQuery(`${prefix}SELECT o.type,o.id,o.revision,o.properties FROM ${relation} o
      ${filter} LIMIT ${bind(limit + 1)}`, values, path.length > 0);
    if (result.rows.length > limit) throw new LimitExceededError('Object set exceeds the complete evaluation limit', { details: { limit } });
    this.recordSetRead();
    return result.rows.map(row => {
      const record = this.row(row);
      const visible = this.visible(record);
      if (!path.length) this.checkQueryCells(record, args.type, fields);
      return visible;
    });
  }
  /** Keep eligible set membership and reduction inside PostgreSQL. */
  async aggregateStored(input: Query, view: string | undefined, groupBy: string[], metrics: Record<string, Metric>, groupLimit: number,
    path: readonly { link: string; as?: string }[]) {
    this.requireExclusive('set query');
    const selection = await this.storedSetSelection(input, path);
    if (!selection) return undefined;
    const { type, prefix, relation, filter, values, bind, property } = selection;
    const outputView = view ?? type;
    if (!this.model.implements(type, outputView)) return undefined;
    const metricEntries = Object.entries(metrics);
    const groupFields = [...groupBy, ...metricEntries.flatMap(([, metric]) => metric.property ? [metric.property] : [])];
    if (!this.mayUseStoredFields(outputView, [type], groupFields)) return undefined;
    for (const field of groupFields) this.model.propertyPath(outputView, field);
    if (metricEntries.some(([, metric]) => metric.op !== 'count' && !isNumeric(this.model.propertyPath(outputView, metric.property)))) return undefined;
    this.observeQueryFields(outputView, [type], groupFields);
    this.recordSetQueryFields(outputView, [type], groupFields);
    const groups = groupBy.map((field, index) => `NULLIF(${property(field, outputView)},'null'::jsonb) AS g${index}`);
    const aggregates = metricEntries.map(([, metric], index) => {
      const field = metric.property ? `NULLIF(${property(metric.property, outputView)},'null'::jsonb)` : '*';
      const operand = metric.op === 'count' ? field : `(${field})::double precision`;
      return `${metric.op.toUpperCase()}(${operand}) AS m${index}`;
    });
    const group = groups.length ? 'GROUP BY ' + groupBy.map((_, index) => 'g' + index).join(', ') : '';
    const statement = `${prefix}SELECT COUNT(*) AS count,${[...groups, ...aggregates].join(', ')}
      FROM ${relation} o ${filter} ${group}
      ORDER BY MIN(to_json(o.id)::text COLLATE "C") LIMIT ${bind(groupLimit + 1)}`;
    const rows = await this.readSetQuery(statement, values, path.length > 0)
      .catch(error => {
        if (error?.code === '22003') throw new Conflict('Numeric aggregation overflow');
        throw error;
      });
    if (rows.rows.length > groupLimit) throw new LimitExceededError('Object set exceeds the aggregate group limit', { details: { limit: groupLimit } });
    this.recordSetRead();
    return {
      count: rows.rows.reduce((total, row) => total + Number(row.count), 0),
      items: rows.rows.map(row => ({
        group: Object.fromEntries(groupBy.map((field, index) => [field, row['g' + index]])),
        metrics: Object.fromEntries(metricEntries.map(([name], index) => {
          const value = row['m' + index] === null ? null : Number(row['m' + index]);
          if (value !== null && !Number.isFinite(value)) throw new Conflict('Numeric aggregation overflow');
          return [name, value];
        })),
      })),
    };
  }
  /** Object Set frontiers have already been read within this transaction. Recheck both endpoints in the join. */
  async followSet(sourceType: string, ids: string[], link: string, as: string | undefined, maximum: number, explicitFrontier = false) {
    this.requireExclusive('set query');
    const nav = this.model.navigation(sourceType, link, as);
    if ([sourceType, nav.target].some(type => type === scenarioMetadataType || processLogTarget(this.model, type))
      || Object.values(this.model.object(nav.target).properties).some(property => property.derived)) return undefined;
    if (as) this.access.definition(this.model, 'interface', as);
    this.access.read(this.model, sourceType);
    this.access.read(this.model, nav.target);
    this.access.definition(this.model, 'link', nav.link);
    const label = combineClassification(this.model.document.classification, this.model.links.get(nav.link)?.classification);
    if (!this.access.canSeeModelData(label)) return [];
    this.access.observeClassification(label);
    await checkScopedScenario(this.db, this.model, this.access, this.client);
    const linkScopes = this.effectiveReadScopes;
    const sourceScopes = this.scopesForType(sourceType);
    const targetScopes = this.scopesForType(nav.target);
    if (!linkScopes.length || !sourceScopes.length || !targetScopes.length) return [];
    const from = nav.forward ? 'from' : 'to', to = nav.forward ? 'to' : 'from';
    const values: unknown[] = [linkScopes, this.model.projection, sourceType, ids, nav.link, nav.target, maximum + 1, sourceScopes, targetScopes];
    const tables = this.viewTables(linkScopes, values, [sourceType, nav.target]);
    const sourcePolicy = this.access.rowSql(this.model, sourceType, values, 's.properties');
    const targetPolicy = this.access.rowSql(this.model, nav.target, values, 'o.properties');
    this.recordSetQueryFields(nav.target, [nav.target], []);
    const result = await this.db.readQuery(`${tables.prefix}SELECT DISTINCT ON (o.type COLLATE "C", o.id COLLATE "C") o.type,o.id,o.revision,o.properties
      FROM ${tables.links} l
      JOIN ${tables.objects} s ON s.projection=l.projection AND s.owner=COALESCE(l.${from}_scope, l.owner) AND s.owner=ANY($8::text[]) AND (s.type,s.id)=(l.${from}_type,l.${from}_id)
      JOIN ${tables.objects} o ON o.projection=l.projection AND o.owner=COALESCE(l.${to}_scope, l.owner) AND o.owner=ANY($9::text[]) AND (o.type,o.id)=(l.${to}_type,l.${to}_id)
      WHERE l.owner=ANY($1::text[]) AND l.projection=$2 AND l.type=$5 AND l.${from}_type=$3 AND l.${from}_id=ANY($4::text[])
        AND s.type=$3 AND ${sourcePolicy} AND o.type=$6 AND ${targetPolicy}
      ORDER BY o.type COLLATE "C", o.id COLLATE "C", array_position($1::text[], l.owner) LIMIT $7`, values, this.client);
    if (result.rows.length > maximum) throw new LimitExceededError(explicitFrontier ? 'Traversal exceeds the selected frontier limit' : 'Object set exceeds the complete evaluation limit', { details: { limit: maximum } });
    const records = result.rows.map(row => this.row(row));
    await this.linkedSecurityReads(records);
    return records.map(record => this.visible(record));
  }
  async follow(ref: ObjectRef, link: string, view = ref.type, maximum?: number, asOf?: AsOf): Promise<ObjectData[]> {
    if (asOf) return followLinksAsOf(this, ref, link, view, asOf);
    if (maximum !== undefined && (!Number.isInteger(maximum) || maximum < 1 || maximum > maxCompleteRelationships))
      throw new InvalidInput('Relationship read limit is out of range');
    return observeDecisionRead(this, { kind: 'follow', ref, link, as: view, ...(maximum === undefined ? {} : { maximum }) },
      () => this.followTargets(ref, link, view, maximum ?? maxCompleteRelationships), observedObjects);
  }
  /**
   * Paginated, RLS-safe relationship traversal with keyset cursors, optional validated `orderBy`,
   * deterministic `id ASC` tie-breaking, and fail-closed `LIMIT_EXCEEDED` only when `complete: true` or `truncate: false`.
   */
  async followPage(
    ref: ObjectRef,
    link: string,
    view = ref.type,
    options: FollowLinksPageOptions = {},
    asOf?: AsOf,
  ): Promise<FollowLinksPage> {
    const parsedRef = objectRefSchema.parse(ref);
    if (asOf) return followLinksAsOfPage(this, parsedRef, link, view, asOf, options);
    const controls = resolveFollowPageControls(options);
    const decisionOptions: Record<string, unknown> = {
      limit: controls.limit,
      ...(controls.cursor !== undefined ? { cursor: controls.cursor } : {}),
      ...(controls.orderBy !== undefined ? { orderBy: controls.orderBy } : {}),
      truncate: !controls.isComplete,
      ...(options.complete !== undefined ? { complete: options.complete } : {}),
    };
    return observeDecisionRead(
      this,
      { kind: 'follow_page', ref: parsedRef, link, as: view, options: decisionOptions },
      () => this.followPageObjects(parsedRef, link, view, controls),
      observedPage,
    );
  }
  /** Reads authorized relationship targets alongside any published link properties. */
  async readLinks(ref: ObjectRef, link: string, view = ref.type, maximum = maxCompleteRelationships): Promise<{ target: ObjectData; properties: Record<string, unknown> }[]> {
    if (!Number.isInteger(maximum) || maximum < 1 || maximum > maxCompleteRelationships)
      throw new InvalidInput('Relationship read limit is out of range');
    if (view !== ref.type) this.access.definition(this.model, 'interface', view);
    const nav = this.model.navigation(ref.type, link, view);
    const targets = await this.follow(ref, link, view, maximum);
    const linkDef = this.model.links.get(nav.link)!;
    const declaredProps = linkDef.properties ?? {};
    if (!Object.keys(declaredProps).length || !targets.length) {
      return targets.map(target => ({ target, properties: {} }));
    }
    const from = nav.forward ? 'from' : 'to', to = nav.forward ? 'to' : 'from';
    const linkScopes = this.effectiveReadScopes;
    const sourceOwner = await this.sourceOwnerFor(ref);
    const values: unknown[] = [linkScopes, nav.link, ref.type, ref.id, this.model.projection, targets.map(t => t.ref.id), ...(sourceOwner ? [sourceOwner] : [])];
    const bind = (value: unknown) => { values.push(value); return '$' + values.length; };
    const tables = this.viewTables(linkScopes, values, [ref.type, nav.target]);
    const sourceScopeClause = sourceOwner ? ` AND COALESCE(l.${from}_scope, l.owner)=$7` : '';
    let targetJoin = '';
    let orderTail = 'array_position($1::text[], l.owner)';
    if (nav.target !== scenarioMetadataType) {
      const targetScopes = this.scopesForType(nav.target);
      if (!targetScopes.length) return targets.map(target => ({ target, properties: {} }));
      const targetScopesParam = bind(targetScopes);
      const targetPolicy = this.access.rowSql(this.model, nav.target, values, 'target.properties');
      targetJoin = `JOIN ${tables.objects} target
         ON target.projection=l.projection
        AND target.type=l.${to}_type
        AND target.id=l.${to}_id
        AND target.owner=COALESCE(l.${to}_scope, l.owner)
        AND target.owner=ANY(${targetScopesParam}::text[])
        AND ${targetPolicy}`;
      orderTail = `array_position(${targetScopesParam}::text[], target.owner), array_position($1::text[], l.owner)`;
    }
    const { rows } = await this.db.readQuery<{ target_id: string; properties: Record<string, unknown> | null }>(
      `${tables.prefix}SELECT DISTINCT ON (l.${to}_id COLLATE "C") l.${to}_id AS target_id, l.properties
       FROM ${tables.links} l
       ${targetJoin}
       WHERE l.owner=ANY($1::text[]) AND l.type=$2 AND l.${from}_type=$3 AND l.${from}_id=$4${sourceScopeClause}
         AND l.projection=$5 AND l.${to}_id=ANY($6::text[])
       ORDER BY l.${to}_id COLLATE "C", ${orderTail}`,
      values,
      this.client,
    );
    const propMap = new Map(rows.map(r => [String(r.target_id), r.properties ?? {}]));
    const mask = this.linkPropertyMask(nav.link);
    return targets.map(target => ({ target, properties: mask(propMap.get(target.ref.id)) }));
  }
  private linkPropertyMask(link: string) {
    const linkDef = this.model.links.get(link)!;
    const declaredProps = Object.entries(linkDef.properties ?? {});
    const linkBaseLabel = combineClassification(this.model.document.classification, linkDef.classification);
    return (rawProps: Record<string, unknown> = {}) => {
      const maskedProps: Record<string, unknown> = {};
      for (const [propName, propDef] of declaredProps) {
        if (!Object.hasOwn(rawProps, propName)) continue;
        const propLabel = combineClassification(linkBaseLabel, propDef.classification);
        if (!this.access.canSeeModelData(propLabel)) {
          maskedProps[propName] = null;
          continue;
        }
        this.access.observeClassification(propLabel);
        maskedProps[propName] = rawProps[propName];
      }
      return maskedProps;
    };
  }
  /**
   * An object's relationship, through the query kernel as EIGOS_KERNEL says, on the same conditions as `query`: `route`
   * answers from the kernel and `shadow` compares the kernel's answer with the reference's.
   */
  private async followTargets(ref: ObjectRef, link: string, view: string, maximum: number): Promise<ObjectData[]> {
    const kernels = Objects.kernels();
    const allowed = kernels.mode !== 'off' && this.client === this.db.pool && !capturingDecisionReads() && this.kernelContextAllowed();
    const kernel = allowed && kernels.mode === 'route' ? await kernels.registry.kernelFor(this.db, this.model, false) : undefined;
    const routed = kernel && await kernelAnswer(this.db, kernels.registry, this.model, () => this.kernelFollow(kernel, ref, link, view, maximum));
    const targets = routed ?? await this.followObjects(ref, link, view, maximum);
    if (routed || (allowed && kernels.mode === 'shadow')) {
      const comparison = compareWithKernel(this.db, kernels, this.access, this.model, 'follow', { follow: { ref, link, view, maximum } },
        fork => new Objects(this.db, this.model, fork).followObjects(ref, link, view, maximum),
        (client, fork) => new Objects(this.db, this.model, fork).kernelFollow(client, ref, link, view, maximum));
      if (kernels.mode === 'shadow') await comparison;
    }
    return targets;
  }
  /** The targets from the kernel, read with a fork of the access as `kernelQuery` reads a page. */
  private async kernelFollow(kernel: KernelClient, ref: ObjectRef, link: string, view: string, maximum: number) {
    const fork = await this.access.fork();
    let adopted = false;
    try {
      const targets = await followWithKernel(kernel, this.model, fork, new Objects(this.db, this.model, fork), { ref, link, view, maximum });
      if (!targets) return undefined;
      if (!await fork.canReturn(fork.dataRequirements())) throw new Conflict('Derived result permissions changed');
      this.access.adoptReads(fork);
      adopted = true;
      return targets;
    } finally {
      if (!adopted && this.access.capturingObjectReads) this.access.adoptCapturedProvenance(fork);
    }
  }
  /** A mandatory relationship guard needs to distinguish a complete empty result from filtered targets. */
  async readCompleteRelationship(ref: ObjectRef, link: string): Promise<{ items: ObjectData[]; complete: boolean }> {
    if (this.client === this.db.pool) return this.db.transaction(async client => {
      await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY', [], client);
      const child = new Objects(this.db, this.model, this.access, client);
      if (this.scopeRestriction) child.scopeRestriction = this.scopeRestriction;
      return child.readCompleteRelationship(ref, link);
    });
    this.requireExclusive('complete relationship guard');
    const nav = this.model.navigation(ref.type, link);
    const items = await this.follow(ref, link);
    const label = combineClassification(this.model.document.classification, this.model.links.get(nav.link)?.classification);
    if (!this.access.canSeeModelData(label)) return { items, complete: false };
    const from = nav.forward ? 'from' : 'to';
    const to = nav.forward ? 'to' : 'from';
    const linkScopes = this.effectiveReadScopes;
    const sourceOwner = await this.sourceOwnerFor(ref);
    const values: unknown[] = [linkScopes, nav.link, ref.type, ref.id, this.model.projection, ...(sourceOwner ? [sourceOwner] : [])];
    const tables = this.viewTables(linkScopes, values, [ref.type, nav.target]);
    const sourceScopeClause = sourceOwner ? ` AND COALESCE(l.${from}_scope, l.owner)=$6` : '';
    const count = await this.db.readQuery<{ count: string }>(`${tables.prefix}SELECT count(DISTINCT (COALESCE(l.${to}_scope, l.owner), l.${to}_type, l.${to}_id))::text AS count
      FROM ${tables.links} l WHERE l.owner=ANY($1::text[]) AND l.type=$2 AND l.${from}_type=$3 AND l.${from}_id=$4${sourceScopeClause} AND l.projection=$5`,
    values, this.client);
    return { items, complete: Number(count.rows[0]?.count) === items.length };
  }

  private async followObjects(ref: ObjectRef, link: string, view: string, maximum: number): Promise<ObjectData[]> {
    if (view !== ref.type) this.access.definition(this.model, 'interface', view);
    const nav = this.model.navigation(ref.type, link, view);
    if(this.client===this.db.pool&&[ref.type,nav.target].some(type=>Object.values(this.model.object(type).properties).some(property=>property.derived))) {
      const access=await this.access.fork();
      let adopted = false;
      try {
        const result=await this.db.transaction(async client=>{
          await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ',[],client);
          const child = new Objects(this.db,this.model,access,client);
          if (this.scopeRestriction) child.scopeRestriction = this.scopeRestriction;
          return child.follow(ref,link,view,maximum);
        });
        if(!await access.canReturn(access.dataRequirements()))throw new Conflict('Derived result permissions changed');
        this.access.adoptReads(access);
        adopted = true;
        return result;
      } finally {
        if (!adopted && this.access.capturingObjectReads) this.access.adoptCapturedProvenance(access);
      }
    }
    this.lastReadOwner = undefined;
    await this.read(ref); this.access.read(this.model, nav.target); this.access.rowRule(this.model, nav.target); this.access.definition(this.model, 'link', nav.link);
    await this.lockRelationshipTargets(ref, link, view);
    const label = combineClassification(this.model.document.classification, this.model.links.get(nav.link)?.classification);
    if (!this.access.canSeeModelData(label)) return [];
    this.access.observeClassification(label);
    const from = nav.forward ? 'from' : 'to', to = nav.forward ? 'to' : 'from';
    await checkScopedScenario(this.db, this.model, this.access, this.client);
    const linkScopes = this.effectiveReadScopes;
    if (!linkScopes.length) return [];
    if (nav.target === scenarioMetadataType) {
      const values: unknown[] = [linkScopes, nav.link, ref.type, ref.id, this.model.projection, maximum + 1];
      const tables = this.viewTables(linkScopes, values, [ref.type, nav.target]);
      const result = await this.db.readQuery<{ id: string }>(
        `${tables.prefix}SELECT DISTINCT (l.${to}_id COLLATE "C") AS id FROM ${tables.links} l
         WHERE l.owner=ANY($1::text[]) AND l.type=$2 AND l.${from}_type=$3 AND l.${from}_id=$4 AND l.${to}_type='OntologyScenario' AND l.projection=$5
         ORDER BY id LIMIT $6`,
        values,
        this.client,
      );
      if (result.rows.length > maximum) throw new LimitExceededError('Relationship exceeds the complete read limit. Use a paginated query through the Link.', { details: { limit: maximum, returned: maximum, truncated: true } });
      const items: ObjectData[] = [];
      for (const row of result.rows) {
        try {
          items.push(await scenarioMetadataRead(this, { type: scenarioMetadataType, id: String(row.id) }));
        } catch (error) {
          if (!(error instanceof NotFound)) throw error;
        }
      }
      return items;
    }
    const targetScopes = this.scopesForType(nav.target);
    if (!targetScopes.length) return [];
    const sourceOwner = await this.sourceOwnerFor(ref);
    const values: unknown[] = [linkScopes, nav.link, ref.type, ref.id, this.model.projection, targetScopes, ...(sourceOwner ? [sourceOwner] : [])];
    const policy = this.access.rowSql(this.model, nav.target, values, 'o.properties');
    this.recordSetQueryFields(nav.target, [nav.target], []);
    const tables = this.viewTables(linkScopes, values, [ref.type, nav.target]);
    const limit = values.push(maximum + 1);
    const sourceScopeClause = sourceOwner ? ` AND COALESCE(l.${from}_scope, l.owner)=$7` : '';
    const targetMatch = `o.projection=l.projection AND o.owner=COALESCE(l.${to}_scope, l.owner) AND o.owner=ANY($6::text[]) AND o.type=l.${to}_type AND o.id=l.${to}_id`;
    // Process views also join materialized history, which must not be rescanned per edge.
    const targetJoin = tables.objects === 'view_objects'
      ? `CROSS JOIN LATERAL (SELECT o.* FROM ${tables.objects} o WHERE ${targetMatch} OFFSET 0) o`
      : `JOIN ${tables.objects} o ON ${targetMatch}`;
    const result = await this.db.readQuery(`${tables.prefix}SELECT DISTINCT ON (o.id COLLATE "C") o.type,o.id,o.revision,o.properties FROM ${tables.links} l
      ${targetJoin}
      WHERE l.owner=ANY($1::text[]) AND l.type=$2 AND l.${from}_type=$3 AND l.${from}_id=$4${sourceScopeClause} AND l.projection=$5 AND ${policy}
      ORDER BY o.id COLLATE "C", array_position($1::text[], l.owner) LIMIT $${limit}`, values, this.client);
    if (result.rows.length > maximum) throw new LimitExceededError('Relationship exceeds the complete read limit. Use a paginated query through the Link.', { details: { limit: maximum, returned: maximum, truncated: true } });
    await this.linkedSecurityReads(result.rows.map(row=>this.row(row)));
    const evaluator=this.derivedProperties(), targets=result.rows.map(row=>this.visible(this.row(row)));
    await evaluator.prefetch(targets);
    return Promise.all(targets.map(object=>evaluator.enrich(object)));
  }

  private async followPageObjects(
    ref: ObjectRef,
    link: string,
    view: string,
    controls: ReturnType<typeof resolveFollowPageControls>,
  ): Promise<FollowLinksPage> {
    if (view !== ref.type) this.access.definition(this.model, 'interface', view);
    const nav = this.model.navigation(ref.type, link, view);
    if (
      this.client === this.db.pool
      && [ref.type, nav.target].some(
        type => type !== scenarioMetadataType && Object.values(this.model.object(type).properties).some(property => property.derived),
      )
    ) {
      const access = await this.access.fork();
      let adopted = false;
      try {
        const result = await this.db.transaction(async client => {
          await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
          const child = new Objects(this.db, this.model, access, client);
          if (this.scopeRestriction) child.scopeRestriction = this.scopeRestriction;
          return child.followPageObjects(ref, link, view, controls);
        });
        if (!await access.canReturn(access.dataRequirements())) throw new Conflict('Derived result permissions changed');
        this.access.adoptReads(access);
        adopted = true;
        return result;
      } finally {
        if (!adopted && this.access.capturingObjectReads) this.access.adoptCapturedProvenance(access);
      }
    }

    this.lastReadOwner = undefined;
    await this.read(ref);
    this.access.read(this.model, nav.target);
    const targetRowRule = this.access.rowRule(this.model, nav.target);
    this.access.definition(this.model, 'link', nav.link);
    await this.lockRelationshipTargets(ref, link, view);
    const label = combineClassification(this.model.document.classification, this.model.links.get(nav.link)?.classification);
    if (!this.access.canSeeModelData(label) || targetRowRule.kind === 'deny') {
      return { items: [], truncated: false, limit: controls.limit, ...(!controls.cursor ? { totalHint: 0 } : {}) };
    }
    this.access.observeClassification(label);

    const orderKeys = resolveFollowOrderKeys(this.model, nav.target, controls.orderBy);
    const normalizedOrderBy = orderKeys.map(k => ({ property: k.property, direction: k.direction }));
    const binding = digest({
      v: 1,
      kind: 'follow_links',
      actorOwner: this.access.actorOwner,
      owner: this.owner,
      scopes: this.effectiveReadScopes,
      visibilityDigest: this.access.visibilityDigest,
      release: this.model.release,
      scenarioId: this.model.scenario ?? null,
      object: { type: ref.type, id: ref.id },
      link: nav.link,
      navName: link,
      view,
      orderBy: normalizedOrderBy,
    });
    const decodedCursor = controls.cursor !== undefined
      ? decodeFollowCursor(controls.cursor, binding, orderKeys)
      : undefined;
    const from = nav.forward ? 'from' : 'to', to = nav.forward ? 'to' : 'from';
    await checkScopedScenario(this.db, this.model, this.access, this.client);
    const linkScopes = this.effectiveReadScopes;
    if (!linkScopes.length) {
      return { items: [], truncated: false, limit: controls.limit, ...(!controls.cursor ? { totalHint: 0 } : {}) };
    }

    // Special path for OntologyScenario metadata targets (visibility checked per scenario).
    if (nav.target === scenarioMetadataType) {
      return this.followScenarioMetadataPage(ref, nav, from, to, linkScopes, controls, orderKeys, binding, decodedCursor);
    }

    const targetScopes = this.scopesForType(nav.target);
    if (!targetScopes.length) {
      return { items: [], truncated: false, limit: controls.limit, ...(!controls.cursor ? { totalHint: 0 } : {}) };
    }
    const sourceOwner = await this.sourceOwnerFor(ref);

    // Check whether all requested orderBy keys can be pushed into PostgreSQL keyset pagination.
    const orderProps = orderKeys.filter(k => k.kind !== 'ref_id').map(k => k.property);
    this.observeQueryFields(nav.target, [nav.target], orderProps);
    this.recordSetQueryFields(nav.target, [nav.target], orderProps);
    const canSqlOrder = orderKeys.every(k => !k.derived)
      && (orderProps.length === 0 || this.mayUseStoredFields(nav.target, [nav.target], orderProps));

    if (!canSqlOrder) {
      return this.followDerivedOrderedPage(ref, nav, from, to, linkScopes, targetScopes, sourceOwner, controls, orderKeys, binding, decodedCursor);
    }

    const values: unknown[] = [linkScopes, nav.link, ref.type, ref.id, this.model.projection, targetScopes];
    const bind = (value: unknown) => { values.push(value); return '$' + values.length; };
    const sourceScopeClause = sourceOwner ? ` AND COALESCE(l.${from}_scope, l.owner)=${bind(sourceOwner)}` : '';
    const targetTypeParam = bind(nav.target);
    const policy = this.access.rowSql(this.model, nav.target, values, 'o.properties');
    const tables = this.viewTables(linkScopes, values, [ref.type, nav.target]);

    let resultRows: Record<string, unknown>[];
    if (!orderKeys.length) {
      const cursorClause = decodedCursor
        ? ` AND (o.id COLLATE "C") > ${bind(decodedCursor.id)}::text COLLATE "C"`
        : '';
      const limitParam = bind(controls.limit + 1);
      const res = await this.db.readQuery(
        `${tables.prefix}SELECT DISTINCT ON (o.id COLLATE "C") o.type,o.id,o.revision,o.properties
         FROM ${tables.links} l
         JOIN ${tables.objects} o
           ON o.projection=l.projection
          AND o.owner=COALESCE(l.${to}_scope, l.owner)
          AND o.owner=ANY($6::text[])
          AND o.type=l.${to}_type
          AND o.id=l.${to}_id
         WHERE l.owner=ANY($1::text[])
           AND l.type=$2
           AND l.${from}_type=$3
           AND l.${from}_id=$4${sourceScopeClause}
           AND l.projection=$5
           AND o.type=${targetTypeParam}
           AND ${policy}${cursorClause}
         ORDER BY o.id COLLATE "C", array_position($1::text[], l.owner)
         LIMIT ${limitParam}`,
        values,
        this.client,
      );
      resultRows = res.rows;
    } else {
      const storedField = this.storedFields([nav.target], values, nav.target);
      const keySelects = orderKeys.map((key, idx) => {
        if (key.kind === 'ref_id') return `, (o.id COLLATE "C") AS k${idx}`;
        const propExpr = storedField(key.property);
        if (key.kind === 'string') {
          return `, (CASE WHEN jsonb_typeof(${propExpr})='string' THEN (${propExpr}#>>'{}') END) COLLATE "C" AS k${idx}`;
        }
        if (key.kind === 'number') {
          return `, (CASE WHEN jsonb_typeof(${propExpr})='number' THEN ${propExpr} END) AS k${idx}`;
        }
        return `, (CASE WHEN jsonb_typeof(${propExpr})='boolean' THEN ${propExpr} END) AS k${idx}`;
      }).join('');
      const orderClauses = orderKeys
        .map((key, idx) => `d.k${idx} ${key.direction.toUpperCase()} NULLS LAST`)
        .join(', ');
      let cursorWhere = '';
      if (decodedCursor) {
        const disjuncts: string[] = [];
        const eqParts: string[] = [];
        for (let i = 0; i < orderKeys.length; i++) {
          const key = orderKeys[i]!;
          const cVal = decodedCursor.vals[i]!;
          const col = `d.k${i}`;
          let afterExpr: string;
          let eqExpr: string;
          if (cVal === null) {
            // NULLS LAST: nothing sorts strictly after NULL on this key.
            afterExpr = 'FALSE';
            eqExpr = `${col} IS NULL`;
          } else if (key.kind === 'ref_id' || key.kind === 'string') {
            const p = `${bind(cVal)}::text COLLATE "C"`;
            const op = key.direction === 'asc' ? '>' : '<';
            afterExpr = key.kind === 'ref_id' ? `(${col} ${op} ${p})` : `(${col} IS NULL OR ${col} ${op} ${p})`;
            eqExpr = `(${col} = ${p})`;
          } else {
            const p = `${bind(JSON.stringify(cVal))}::jsonb`;
            const op = key.direction === 'asc' ? '>' : '<';
            afterExpr = `(${col} IS NULL OR ${col} ${op} ${p})`;
            eqExpr = `(${col} = ${p})`;
          }
          if (afterExpr !== 'FALSE') {
            disjuncts.push(eqParts.length ? `(${eqParts.join(' AND ')} AND ${afterExpr})` : afterExpr);
          }
          eqParts.push(eqExpr);
        }
        const idAfter = `(d.id COLLATE "C") > ${bind(decodedCursor.id)}::text COLLATE "C"`;
        disjuncts.push(eqParts.length ? `(${eqParts.join(' AND ')} AND ${idAfter})` : idAfter);
        cursorWhere = `WHERE (${disjuncts.join(' OR ')})`;
      }
      const limitParam = bind(controls.limit + 1);
      const withPrefix = tables.prefix ? tables.prefix.trimEnd() + ', ' : 'WITH ';
      const res = await this.db.readQuery(
        `${withPrefix}deduped AS (
           SELECT DISTINCT ON (o.id COLLATE "C") o.type,o.id,o.revision,o.properties${keySelects}
           FROM ${tables.links} l
           JOIN ${tables.objects} o
             ON o.projection=l.projection
            AND o.owner=COALESCE(l.${to}_scope, l.owner)
            AND o.owner=ANY($6::text[])
            AND o.type=l.${to}_type
            AND o.id=l.${to}_id
           WHERE l.owner=ANY($1::text[])
             AND l.type=$2
             AND l.${from}_type=$3
             AND l.${from}_id=$4${sourceScopeClause}
             AND l.projection=$5
             AND o.type=${targetTypeParam}
             AND ${policy}
           ORDER BY o.id COLLATE "C", array_position($1::text[], l.owner)
         )
         SELECT d.type,d.id,d.revision,d.properties
         FROM deduped d
         ${cursorWhere}
         ORDER BY ${orderClauses}, d.id COLLATE "C" ASC
         LIMIT ${limitParam}`,
        values,
        this.client,
      );
      resultRows = res.rows;
    }

    const hasMore = resultRows.length > controls.limit;
    if (controls.isComplete && hasMore) {
      throw new LimitExceededError('Relationship exceeds the complete read limit. Use paginated follow_links with limit and cursor.', {
        details: { limit: controls.limit, returned: controls.limit, truncated: true },
      });
    }
    const pageRows = resultRows.slice(0, controls.limit);
    const rawRecords = pageRows.map(row => this.row(row));
    await this.linkedSecurityReads(rawRecords);
    const visibleTargets = rawRecords.map(record => {
      const visible = this.visible(record);
      this.checkQueryCells(record, nav.target, orderProps);
      return visible;
    });
    let items = visibleTargets;
    const hasDerived = Object.values(this.model.object(nav.target).properties).some(property => property.derived);
    if (hasDerived && visibleTargets.length) {
      const evaluator = this.derivedProperties();
      await evaluator.prefetch(visibleTargets);
      items = await Promise.all(visibleTargets.map(object => evaluator.enrich(object)));
    }
    const last = items.at(-1);
    const nextCursor = hasMore && last
      ? encodeFollowCursor(
          binding,
          last.ref.id,
          orderKeys.length ? extractFollowOrderValues(last, orderKeys) : undefined,
        )
      : undefined;
    return {
      items,
      ...(nextCursor ? { cursor: nextCursor } : {}),
      truncated: hasMore,
      limit: controls.limit,
      ...(!hasMore && !controls.cursor ? { totalHint: items.length } : {}),
    };
  }

  private async followScenarioMetadataPage(
    ref: ObjectRef,
    nav: { link: string; target: string; forward: boolean },
    from: 'from' | 'to',
    to: 'from' | 'to',
    linkScopes: readonly string[],
    controls: ReturnType<typeof resolveFollowPageControls>,
    orderKeys: readonly ResolvedFollowOrderKey[],
    binding: string,
    decodedCursor?: DecodedFollowCursor,
  ): Promise<FollowLinksPage> {
    if (!orderKeys.length) {
      const collected: ObjectData[] = [];
      let afterId = decodedCursor?.id;
      const chunkSize = Math.min(200, Math.max(controls.limit + 1, 50));
      for (;;) {
        const values: unknown[] = [linkScopes, nav.link, ref.type, ref.id, this.model.projection];
        const bind = (v: unknown) => { values.push(v); return '$' + values.length; };
        const tables = this.viewTables(linkScopes, values, [ref.type, nav.target]);
        const cursorClause = afterId !== undefined ? ` AND (l.${to}_id COLLATE "C") > ${bind(afterId)}::text COLLATE "C"` : '';
        const limitParam = bind(chunkSize);
        const result = await this.db.readQuery<{ id: string }>(
          `${tables.prefix}SELECT DISTINCT (l.${to}_id COLLATE "C") AS id FROM ${tables.links} l
           WHERE l.owner=ANY($1::text[]) AND l.type=$2 AND l.${from}_type=$3 AND l.${from}_id=$4
             AND l.${to}_type='OntologyScenario' AND l.projection=$5${cursorClause}
           ORDER BY id LIMIT ${limitParam}`,
          values,
          this.client,
        );
        for (const row of result.rows) {
          const id = String(row.id);
          afterId = id;
          try {
            collected.push(await scenarioMetadataRead(this, { type: scenarioMetadataType, id }));
            if (collected.length > controls.limit) break;
          } catch (error) {
            if (!(error instanceof NotFound)) throw error;
          }
        }
        if (collected.length > controls.limit || result.rows.length < chunkSize) break;
      }
      const hasMore = collected.length > controls.limit;
      if (controls.isComplete && hasMore) {
        throw new LimitExceededError('Relationship exceeds the complete read limit. Use paginated follow_links with limit and cursor.', {
          details: { limit: controls.limit, returned: controls.limit, truncated: true },
        });
      }
      const items = collected.slice(0, controls.limit);
      const nextCursor = hasMore && items.length ? encodeFollowCursor(binding, items.at(-1)!.ref.id) : undefined;
      return {
        items,
        ...(nextCursor ? { cursor: nextCursor } : {}),
        truncated: hasMore,
        limit: controls.limit,
        ...(!hasMore && !controls.cursor ? { totalHint: items.length } : {}),
      };
    }

    const values: unknown[] = [linkScopes, nav.link, ref.type, ref.id, this.model.projection, maxDerivedOrderedFollowCandidates + 1];
    const tables = this.viewTables(linkScopes, values, [ref.type, nav.target]);
    const result = await this.db.readQuery<{ id: string }>(
      `${tables.prefix}SELECT DISTINCT (l.${to}_id COLLATE "C") AS id FROM ${tables.links} l
       WHERE l.owner=ANY($1::text[]) AND l.type=$2 AND l.${from}_type=$3 AND l.${from}_id=$4
         AND l.${to}_type='OntologyScenario' AND l.projection=$5
       ORDER BY id LIMIT $6`,
      values,
      this.client,
    );
    if (result.rows.length > maxDerivedOrderedFollowCandidates) {
      throw new LimitExceededError(`Ordered scenario link traversal exceeds ${maxDerivedOrderedFollowCandidates} candidates`, {
        details: { limit: maxDerivedOrderedFollowCandidates, truncated: true },
      });
    }
    const visible: ObjectData[] = [];
    for (const row of result.rows) {
      try {
        visible.push(await scenarioMetadataRead(this, { type: scenarioMetadataType, id: String(row.id) }));
      } catch (error) {
        if (!(error instanceof NotFound)) throw error;
      }
    }
    visible.sort((left, right) => compareFollowObjects(left, right, orderKeys));
    if (controls.isComplete && visible.length > controls.limit) {
      throw new LimitExceededError('Relationship exceeds the complete read limit. Use paginated follow_links with limit and cursor.', {
        details: { limit: controls.limit, returned: controls.limit, truncated: true },
      });
    }
    const after = decodedCursor ? visible.filter(item => isAfterFollowCursor(item, decodedCursor, orderKeys)) : visible;
    const hasMore = after.length > controls.limit;
    const items = after.slice(0, controls.limit);
    const last = items.at(-1);
    const nextCursor = hasMore && last
      ? encodeFollowCursor(binding, last.ref.id, extractFollowOrderValues(last, orderKeys))
      : undefined;
    return {
      items,
      ...(nextCursor ? { cursor: nextCursor } : {}),
      truncated: hasMore,
      limit: controls.limit,
      totalHint: visible.length,
    };
  }

  private async followDerivedOrderedPage(
    ref: ObjectRef,
    nav: { link: string; target: string; forward: boolean },
    from: 'from' | 'to',
    to: 'from' | 'to',
    linkScopes: readonly string[],
    targetScopes: readonly string[],
    sourceOwner: string | undefined,
    controls: ReturnType<typeof resolveFollowPageControls>,
    orderKeys: readonly ResolvedFollowOrderKey[],
    binding: string,
    decodedCursor?: DecodedFollowCursor,
  ): Promise<FollowLinksPage> {
    const values: unknown[] = [linkScopes, nav.link, ref.type, ref.id, this.model.projection, targetScopes];
    const bind = (value: unknown) => { values.push(value); return '$' + values.length; };
    const sourceScopeClause = sourceOwner ? ` AND COALESCE(l.${from}_scope, l.owner)=${bind(sourceOwner)}` : '';
    const targetTypeParam = bind(nav.target);
    const policy = this.access.rowSql(this.model, nav.target, values, 'o.properties');
    const tables = this.viewTables(linkScopes, values, [ref.type, nav.target]);
    const limitParam = bind(maxDerivedOrderedFollowCandidates + 1);
    const result = await this.db.readQuery(
      `${tables.prefix}SELECT DISTINCT ON (o.id COLLATE "C") o.type,o.id,o.revision,o.properties
       FROM ${tables.links} l
       JOIN ${tables.objects} o
         ON o.projection=l.projection
        AND o.owner=COALESCE(l.${to}_scope, l.owner)
        AND o.owner=ANY($6::text[])
        AND o.type=l.${to}_type
        AND o.id=l.${to}_id
       WHERE l.owner=ANY($1::text[])
         AND l.type=$2
         AND l.${from}_type=$3
         AND l.${from}_id=$4${sourceScopeClause}
         AND l.projection=$5
         AND o.type=${targetTypeParam}
         AND ${policy}
       ORDER BY o.id COLLATE "C", array_position($1::text[], l.owner)
       LIMIT ${limitParam}`,
      values,
      this.client,
    );
    if (result.rows.length > maxDerivedOrderedFollowCandidates) {
      throw new LimitExceededError(`Derived-property ordered follow_links exceeds ${maxDerivedOrderedFollowCandidates} candidates`, {
        details: { limit: maxDerivedOrderedFollowCandidates, truncated: true },
      });
    }
    const rawRecords = result.rows.map(row => this.row(row));
    await this.linkedSecurityReads(rawRecords);
    const orderProps = orderKeys.filter(k => k.kind !== 'ref_id').map(k => k.property);
    const evaluator = this.derivedProperties();
    const visibleTargets = rawRecords.map(record => {
      const visible = this.visible(record);
      this.checkQueryCells(record, nav.target, orderProps);
      return visible;
    });
    await evaluator.prefetch(visibleTargets);
    const enriched = await Promise.all(visibleTargets.map(object => evaluator.enrich(object)));
    enriched.sort((left, right) => compareFollowObjects(left, right, orderKeys));
    if (controls.isComplete && enriched.length > controls.limit) {
      throw new LimitExceededError('Relationship exceeds the complete read limit. Use paginated follow_links with limit and cursor.', {
        details: { limit: controls.limit, returned: controls.limit, truncated: true },
      });
    }
    const after = decodedCursor ? enriched.filter(item => isAfterFollowCursor(item, decodedCursor, orderKeys)) : enriched;
    const hasMore = after.length > controls.limit;
    const items = after.slice(0, controls.limit);
    const last = items.at(-1);
    const nextCursor = hasMore && last
      ? encodeFollowCursor(binding, last.ref.id, extractFollowOrderValues(last, orderKeys))
      : undefined;
    return {
      items,
      ...(nextCursor ? { cursor: nextCursor } : {}),
      truncated: hasMore,
      limit: controls.limit,
      totalHint: enriched.length,
    };
  }
  /**
   * readLinks resolves the source before following and can prefer a different owner for an edge
   * than followBatch does for its target. Only attach properties when both resolutions are local
   * in this snapshot. Read the roots (including their derived fields) for the same access evidence.
   */
  private async batchEdgeEligible(sources: readonly ObjectRef[], nav: ReturnType<PublishedOntology['navigation']>) {
    const sourceLinks = this.derivedCountLinks(sources[0]!.type, true);
    const targetLinks = this.derivedCountLinks(nav.target);
    if (!sourceLinks || !targetLinks) return false;
    const targets = await this.localLinks(sources, nav, targetLinks.length > 0);
    if (!targets) return false;
    for (const link of sourceLinks) {
      const step = this.model.navigation(sources[0]!.type, link);
      if (step.link !== nav.link && !await this.localLinks(sources, step)) return false;
    }
    if (targets.length) {
      const refs = targets.map(id => ({ type: nav.target, id }));
      for (const link of targetLinks) {
        if (!await this.localLinks(refs, this.model.navigation(nav.target, link))) return false;
      }
    }
    // A combined source evaluator can exhaust its budget even when each readLinks fits.
    // Keep these optional reads in this snapshot, separate from the traversal's evidence.
    const access = await this.access.fork(this.client);
    const child = new Objects(this.db, this.model, access, this.client);
    child.scopeRestriction = this.effectiveReadScopes;
    // Prefetch visits a linked path even for rows whose count is hidden. Unlike readLinks
    // that would record unrelated target reads. Require every direct count before prefetch.
    const sourceType = sources[0]!.type;
    const counts = Object.entries(this.model.object(sourceType).properties)
      .filter(([, property]) => property.derived?.op === 'linked').map(([name]) => name);
    const visible = await child.visibleBatch(new Map([[sourceType, sources.map(ref => ref.id)]]), counts);
    if (visible.length !== sources.length) return false;
    const evaluator = child.derivedProperties();
    await evaluator.prefetch(visible);
    // Drain all reads before continuing in this transaction. A limit must not hide another error.
    const results = await Promise.allSettled(visible.map(object => evaluator.enrich(object)));
    let eligible = true;
    for (const result of results) {
      if (result.status !== 'rejected') continue;
      if (!derivedWorkLimit(result.reason)) throw result.reason;
      eligible = false;
    }
    if (eligible) this.access.adoptReads(access);
    return eligible;
  }
  get supportsFollowBatchTargetFields(): true { return true; }
  /**
   * Expands one `(sourceType, link)` across many sources in batches under the same security rules
   * as `follow()`. Additional checks and database round trips depend on the model, available
   * runtime capabilities, and readable scopes.
   */
  async followBatch(
    sources: readonly ObjectRef[],
    link: string,
    sourceType = sources[0]?.type,
    view = sourceType,
    options: FollowBatchOptions = {},
  ): Promise<FollowBatchResult> {
    const bySource = new Map<string, ObjectData[]>();
    const targetOwners = new Map<string, string>();
    if (!sources.length || !sourceType) return {
      bySource, targetOwners, truncated: false,
      ...(!sources.length && options.includeLinkProperties === true ? { edgesBySource: new Map() } : {}),
    };
    const uniqueIds: string[] = [];
    const seenSourceIds = new Set<string>();
    for (const raw of sources) {
      const ref = objectRefSchema.parse(raw);
      if (ref.type !== sourceType) throw new InvalidInput('Batch relationship traversal requires a single source type');
      if (!seenSourceIds.has(ref.id)) {
        seenSourceIds.add(ref.id);
        uniqueIds.push(ref.id);
        bySource.set(ref.id, []);
      }
    }
    const maximum = options.perSourceLimit ?? maxCompleteRelationships;
    if (!Number.isInteger(maximum) || maximum < 1 || maximum > maxCompleteRelationships) {
      throw new InvalidInput('Relationship read limit is out of range');
    }
    const effectiveView = view ?? sourceType;
    const targetFields = options.targetFields === undefined ? undefined
      : z.array(propertyPathSchema).min(1).max(30).parse(options.targetFields);
    let projectedNav: ReturnType<PublishedOntology['navigation']> | undefined;
    if (targetFields) {
      if (options.sourcesVerified || options.sourceOwners || options.includeLinkProperties) {
        throw new InvalidInput('Target fields require a standalone relationship read');
      }
      if (effectiveView !== sourceType) this.access.definition(this.model, 'interface', effectiveView);
      this.access.read(this.model, sourceType);
      projectedNav = this.model.navigation(sourceType, link, effectiveView);
      this.access.definition(this.model, 'link', projectedNav.link);
      this.access.read(this.model, projectedNav.target);
      const properties = this.model.object(projectedNav.target).properties;
      if (targetFields.some(field => field.includes('.') || !Object.hasOwn(properties, field) || properties[field]?.derived)) {
        throw new InvalidInput('Target fields must be top-level stored properties');
      }
      sources = uniqueIds.map(id => ({ type: sourceType, id }));
      options = { perSourceLimit: maximum, truncate: options.truncate, targetFields };
    }
    const projectTarget = targetFields && ((object: ObjectData): ObjectData => ({
      ...object,
      properties: Object.fromEntries(targetFields.filter(field => Object.hasOwn(object.properties, field))
        .map(field => [field, object.properties[field]])),
    }));
    // Ownerless refs can only share the batch after checking all source rows and scopes in this snapshot.
    const individual = capturingDecisionReads() || (projectedNav && (effectiveView !== sourceType
      || !this.canBatchDerived(sources, projectedNav.target)
      || (this.client !== this.db.pool && !await this.localDerivedBatch(sources, projectedNav))));
    if (individual) {
      // For a to-one link, a projected query records both the match and its absence.
      // Optional cells must keep follow's distinction between absent and null.
      // A derived target keeps the same repeatable-read snapshot and permission recheck as follow.
      const match = capturingDecisionReads() && this.model.scenario && !this.model.evaluation
        && !this.change && !this.overriddenOwner && !this.access.capturingObjectReads && !this.db.objectScoped(this.client)
        && effectiveView === sourceType && projectedNav?.cardinality === 'one'
        && this.ordinaryType(sourceType) && this.ordinaryType(projectedNav.target)
        && Object.values(this.model.object(projectedNav.target).properties).some(property => property.derived)
        && targetFields?.every(field => this.model.object(projectedNav.target).properties[field]?.required)
        ? projectedNav : undefined;
      let truncated = false;
      for (const id of uniqueIds) {
        const ref = { type: sourceType, id };
        try {
          if (match) {
            const page = await this.query({ type: match.target, from: { object: ref, link }, select: targetFields, limit: 1 });
            if (!page.cursor) { bySource.set(id, page.items); continue; }
          }
          bySource.set(id, await this.follow(ref, link, effectiveView, maximum));
        } catch (error) {
          if (!options.truncate || !(error instanceof Conflict) || !/complete read limit/i.test(error.message)) throw error;
          truncated = true;
          const nav = this.model.navigation(sourceType, link, effectiveView);
          const items: ObjectData[] = [];
          let cursor: string | undefined;
          while (items.length < maximum) {
            const page = await this.query({
              type: nav.target,
              from: { object: ref, link, ...(effectiveView !== sourceType ? { as: effectiveView } : {}) },
              limit: Math.min(100, maximum - items.length),
              ...(cursor ? { cursor } : {}),
            });
            items.push(...page.items);
            cursor = page.cursor;
            if (!cursor) break;
          }
          bySource.set(id, items);
        }
      }
      if (projectTarget) for (const [id, items] of bySource) bySource.set(id, items.map(projectTarget));
      return { bySource, targetOwners, truncated };
    }
    if (effectiveView !== sourceType) this.access.definition(this.model, 'interface', effectiveView);
    const nav = projectedNav ?? this.model.navigation(sourceType, link, effectiveView);
    const targetHasDerived = nav.target !== scenarioMetadataType
      && Object.values(this.model.object(nav.target).properties).some(property => property.derived);
    const sourceHasDerived = sourceType !== scenarioMetadataType
      && Object.values(this.model.object(sourceType).properties).some(property => property.derived);
    const label = combineClassification(this.model.document.classification, this.model.links.get(nav.link)?.classification);
    const requestEdges = options.includeLinkProperties === true && this.canBatchDerived(sources, nav.target)
      && this.access.canSeeModelData(label)
      && (!options.sourceOwners || uniqueIds.every(id => options.sourceOwners!.get(id) === this.owner));
    if (this.client === this.db.pool && (targetFields || requestEdges || targetHasDerived || (!options.sourcesVerified && sourceHasDerived))) {
      const access = await this.access.fork();
      let adopted = false;
      try {
        const result = await this.db.transaction(async client => {
          await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
          const child = new Objects(this.db, this.model, access, client);
          if (this.scopeRestriction) child.scopeRestriction = this.scopeRestriction;
          return child.followBatch(sources, link, sourceType, effectiveView,
            options.includeLinkProperties && !requestEdges ? { ...options, includeLinkProperties: false } : options);
        });
        if (!await access.canReturn(access.dataRequirements())) throw new Conflict('Derived result permissions changed');
        this.access.adoptReads(access);
        adopted = true;
        return result;
      } finally {
        if (!adopted && this.access.capturingObjectReads) this.access.adoptCapturedProvenance(access);
      }
    }
    this.access.read(this.model, sourceType);
    if (sourceType !== scenarioMetadataType) this.access.rowRule(this.model, sourceType);
    this.access.read(this.model, nav.target);
    this.access.definition(this.model, 'link', nav.link);
    if (nav.target !== scenarioMetadataType) this.recordSetQueryFields(nav.target, [nav.target], []);
    if (!this.access.canSeeModelData(label)) return { bySource, targetOwners, truncated: false };
    this.access.observeClassification(label);
    await checkScopedScenario(this.db, this.model, this.access, this.client);
    const linkScopes = this.effectiveReadScopes;
    if (!linkScopes.length) return { bySource, targetOwners, truncated: false };
    const [from, to] = nav.forward ? ['from', 'to'] : ['to', 'from'];
    if (this.db.objectScoped(this.client)) {
      if (processLogTarget(this.model, sourceType) || processLogTarget(this.model, nav.target)) {
        this.requireExclusive('process log relationship');
      }
      const { rows } = await this.db.query(
        `SELECT l.${to}_type AS type, l.${to}_id AS id FROM ${this.db.schema}.links l
         WHERE l.projection=$1 AND l.owner=ANY($2::text[]) AND l.type=$3 AND l.${from}_type=$4 AND l.${from}_id=ANY($5::text[]) LIMIT $6`,
        [this.model.projection, linkScopes, nav.link, sourceType, uniqueIds, this.db.objectLockBudget + 1],
        this.client,
      );
      await this.lockObjectsAcrossScopes(
        [...uniqueIds.map(id => ({ type: sourceType, id })), ...rows.map(row => ({ type: String(row.type), id: String(row.id) }))],
        linkScopes,
        'shared',
      );
    }
    let allowedSourceIds = uniqueIds;
    if (sourceType === scenarioMetadataType && !options.sourcesVerified) {
      const checked: string[] = [];
      for (const id of uniqueIds) {
        try {
          await scenarioMetadataRead(this, { type: scenarioMetadataType, id });
          checked.push(id);
        } catch (error) {
          if (!(error instanceof NotFound)) throw error;
        }
      }
      allowedSourceIds = checked;
      if (!allowedSourceIds.length) return { bySource, targetOwners, truncated: false };
    }
    if (nav.target === scenarioMetadataType) {
      const sourceScopes = sourceType === scenarioMetadataType ? linkScopes : this.scopesForType(sourceType);
      if (!sourceScopes.length) return { bySource, targetOwners, truncated: false };
      const values: unknown[] = [linkScopes, nav.link, sourceType, allowedSourceIds, this.model.projection];
      const bind = (value: unknown) => { values.push(value); return '$' + values.length; };
      const tables = this.viewTables(linkScopes, values, [sourceType, nav.target]);
      let sourceJoin = '';
      if (!options.sourcesVerified && sourceType !== scenarioMetadataType) {
        const sourceScopesParam = bind(sourceScopes);
        const sourcePolicy = this.access.rowSql(this.model, sourceType, values, 's.properties');
        sourceJoin = `JOIN ${tables.objects} s ON s.projection=l.projection AND s.owner=COALESCE(l.${from}_scope, l.owner)
          AND s.owner=ANY(${sourceScopesParam}::text[]) AND s.type=l.${from}_type AND s.id=l.${from}_id AND ${sourcePolicy}`;
      }
      const limitPlusOne = bind(maximum + 1);
      const withPrefix = tables.prefix ? tables.prefix.trimEnd() + ', ' : 'WITH ';
      const result = await this.db.readQuery<{ source_id: string; id: string; rn: string }>(
        `${withPrefix}deduped AS (
           SELECT DISTINCT l.${from}_id AS source_id, l.${to}_id AS id
           FROM ${tables.links} l
           ${sourceJoin}
           WHERE l.owner=ANY($1::text[]) AND l.type=$2 AND l.${from}_type=$3 AND l.${from}_id=ANY($4::text[])
             AND l.${to}_type='OntologyScenario' AND l.projection=$5
         ), ranked AS (
           SELECT source_id, id, ROW_NUMBER() OVER (PARTITION BY source_id ORDER BY id COLLATE "C") AS rn
           FROM deduped
         )
         SELECT source_id, id, rn FROM ranked WHERE rn <= ${limitPlusOne} ORDER BY source_id COLLATE "C", id COLLATE "C"`,
        values,
        this.client,
      );
      let truncated = false;
      const keptRows: { source_id: string; id: string }[] = [];
      for (const row of result.rows) {
        if (Number(row.rn) > maximum) {
          if (!options.truncate) {
            throw new LimitExceededError('Relationship exceeds the complete read limit. Use a paginated query through the Link.', { details: { limit: maximum, returned: maximum, truncated: true } });
          }
          truncated = true;
          continue;
        }
        keptRows.push({ source_id: String(row.source_id), id: String(row.id) });
      }
      const scenarioCache = new Map<string, ObjectData | null>();
      for (const row of keptRows) {
        if (!scenarioCache.has(row.id)) {
          try {
            scenarioCache.set(row.id, await scenarioMetadataRead(this, { type: scenarioMetadataType, id: row.id }));
          } catch (error) {
            if (!(error instanceof NotFound)) throw error;
            scenarioCache.set(row.id, null);
          }
        }
        const scenarioObj = scenarioCache.get(row.id);
        if (scenarioObj) bySource.get(row.source_id)?.push(scenarioObj);
      }
      return { bySource, targetOwners, truncated };
    }
    const targetScopes = this.scopesForType(nav.target);
    const sourceScopes = sourceType === scenarioMetadataType ? linkScopes : this.scopesForType(sourceType);
    if (!targetScopes.length || !sourceScopes.length) return { bySource, targetOwners, truncated: false };
    const edgesBySource: FollowBatchResult['edgesBySource'] = requestEdges
      && await this.batchEdgeEligible(uniqueIds.map(id => ({ type: sourceType, id })), nav)
      ? new Map(uniqueIds.map(id => [id, []])) : undefined;
    const edgeColumn = edgesBySource ? ', link_properties' : '';
    const values: unknown[] = [linkScopes, nav.link, sourceType, allowedSourceIds, this.model.projection, targetScopes, nav.target];
    const bind = (value: unknown) => { values.push(value); return '$' + values.length; };
    const targetPolicy = this.access.rowSql(this.model, nav.target, values, 'o.properties');
    const tables = this.viewTables(linkScopes, values, [sourceType, nav.target]);
    let sourceJoin = '';
    const hasAllSourceOwners = Boolean(options.sourceOwners && allowedSourceIds.every(id => options.sourceOwners!.has(id)));
    if (options.sourcesVerified && linkScopes.length === 1) {
      sourceJoin = '';
    } else if (options.sourcesVerified && hasAllSourceOwners) {
      const ownersParam = bind(allowedSourceIds.map(id => options.sourceOwners!.get(id)!));
      sourceJoin = `JOIN unnest($4::text[], ${ownersParam}::text[]) AS src(id, owner)
        ON src.id=l.${from}_id AND src.owner=COALESCE(l.${from}_scope, l.owner)`;
    } else if (sourceType !== scenarioMetadataType) {
      const sourceScopesParam = bind(sourceScopes);
      const sourcePolicy = this.access.rowSql(this.model, sourceType, values, 's.properties');
      sourceJoin = `JOIN ${tables.objects} s ON s.projection=l.projection AND s.owner=COALESCE(l.${from}_scope, l.owner)
        AND s.owner=ANY(${sourceScopesParam}::text[]) AND s.type=l.${from}_type AND s.id=l.${from}_id AND ${sourcePolicy}`;
    }
    const limitPlusOne = bind(maximum + 1);
    const withPrefix = tables.prefix ? tables.prefix.trimEnd() + ', ' : 'WITH ';
    const result = await this.db.readQuery<{
      source_id: string;
      target_owner: string;
      link_properties?: Record<string, unknown> | null;
      type: string;
      id: string;
      revision: string;
      properties: Record<string, unknown>;
      rn: string;
    }>(
      `${withPrefix}deduped AS (
         SELECT DISTINCT ON (l.${from}_id COLLATE "C", o.id COLLATE "C")
           l.${from}_id AS source_id, o.owner AS target_owner, o.type, o.id, o.revision, o.properties${edgesBySource ? ', l.properties AS link_properties' : ''}
         FROM ${tables.links} l
         ${sourceJoin}
         JOIN ${tables.objects} o
           ON o.projection=l.projection
          AND o.owner=COALESCE(l.${to}_scope, l.owner)
          AND o.owner=ANY($6::text[])
          AND o.type=l.${to}_type
          AND o.id=l.${to}_id
         WHERE l.owner=ANY($1::text[])
           AND l.type=$2
           AND l.${from}_type=$3
           AND l.${from}_id=ANY($4::text[])
           AND l.projection=$5
           AND o.type=$7
           AND ${targetPolicy}
         ORDER BY l.${from}_id COLLATE "C", o.id COLLATE "C", array_position($1::text[], l.owner)
       ), ranked AS (
         SELECT source_id, target_owner, type, id, revision, properties${edgeColumn},
           ROW_NUMBER() OVER (PARTITION BY source_id ORDER BY id COLLATE "C") AS rn
         FROM deduped
       )
       SELECT source_id, target_owner, type, id, revision, properties${edgeColumn}, rn
       FROM ranked
       WHERE rn <= ${limitPlusOne}
       ORDER BY source_id COLLATE "C", id COLLATE "C"`,
      values,
      this.client,
    );
    let truncated = false;
    const keptRows: typeof result.rows = [];
    for (const row of result.rows) {
      if (Number(row.rn) > maximum) {
        if (!options.truncate) {
          throw new LimitExceededError('Relationship exceeds the complete read limit. Use a paginated query through the Link.', { details: { limit: maximum, returned: maximum, truncated: true } });
        }
        truncated = true;
        continue;
      }
      keptRows.push(row);
    }
    const batch = { bySource, targetOwners, truncated, ...(edgesBySource ? { edgesBySource } : {}) };
    if (!keptRows.length) return batch;
    const uniqueRaw = new Map<string, { object: ObjectData; owner: string }>();
    for (const row of keptRows) {
      const targetOwner = String(row.target_owner);
      const targetKey = `${targetOwner}\0${String(row.id)}`;
      if (!uniqueRaw.has(targetKey)) {
        uniqueRaw.set(targetKey, { object: this.row(row), owner: targetOwner });
      }
    }
    const uniqueEntries = [...uniqueRaw.entries()];
    const rawList = uniqueEntries.map(([, entry]) => entry.object);
    await this.linkedSecurityReads(rawList);
    const visibleList = rawList.map(record => this.visible(record));
    let enrichedList = visibleList;
    if (projectTarget) {
      enrichedList = visibleList.map(projectTarget);
    } else if (targetHasDerived && visibleList.length) {
      const evaluator = this.derivedProperties();
      await evaluator.prefetch(visibleList);
      enrichedList = await Promise.all(visibleList.map(object => evaluator.enrich(object)));
    }
    const enrichedByKey = new Map<string, ObjectData>();
    const ambiguousTargetIds = new Set<string>();
    for (let i = 0; i < enrichedList.length; i++) {
      const [targetKey, { owner }] = uniqueEntries[i]!;
      const item = enrichedList[i]!;
      enrichedByKey.set(targetKey, item);
      if (owner) {
        const existingOwner = targetOwners.get(item.ref.id);
        if (existingOwner !== undefined && existingOwner !== owner) {
          ambiguousTargetIds.add(item.ref.id);
          targetOwners.delete(item.ref.id);
        } else if (!ambiguousTargetIds.has(item.ref.id)) {
          targetOwners.set(item.ref.id, owner);
        }
      }
    }
    const mask = edgesBySource && this.linkPropertyMask(nav.link);
    for (const row of keptRows) {
      const targetKey = `${String(row.target_owner)}\0${String(row.id)}`;
      const target = enrichedByKey.get(targetKey);
      if (!target) continue;
      const id = String(row.source_id);
      bySource.get(id)!.push(target);
      if (edgesBySource && mask) edgesBySource.get(id)!.push({ target, properties: mask(row.link_properties ?? {}) });
    }
    return batch;
  }
  /** Hook for `JournalObjects` to record objects actually inserted by `create`/`createBatch` (whose pre-write state was null). */
  protected onObjectsCreated(_refs: readonly ObjectRef[]): void {}
  /** Hook for `JournalObjects` to record an object touched by `upsertObject` (with its pre-write snapshot). */
  protected onObjectUpserted(_ref: ObjectRef, _before: { revision: number; properties: Record<string, unknown> } | null): void {}
  /** Hook for `JournalObjects` to record links actually inserted/updated by `link`/`linkBatch` with their pre-write state. */
  protected onLinksAdded(
    _edges: readonly {
      owner: string;
      edge: LinkData;
      fromScope: string | null;
      toScope: string | null;
      existed: boolean;
      beforeProperties: Record<string, unknown> | null;
      afterProperties: Record<string, unknown> | null;
    }[],
  ): void {}
  /** Hook for `JournalObjects` to record cross-scope links removed during object deletion. */
  protected onLinksRemoved(
    _removed: readonly {
      owner: string;
      edge: LinkData;
      fromScope: string | null;
      toScope: string | null;
      properties: Record<string, unknown> | null;
    }[],
  ): void {}
  async create(ref: ObjectRef, input: Record<string, unknown>, options?: ObjectCreateOptions): Promise<void> {
    return this.createBatch([{ ref, properties: input, ...(options?.scope ? { scope: options.scope } : {}) }]);
  }
  async createBatch(items: readonly ObjectCreateInput[]): Promise<void> {
    if (!items.length) return;
    if (this.client === this.db.pool) {
      return this.db.transaction(client => new Objects(this.db, this.model, this.access, client, this.change).createBatch(items));
    }
    const resolvedItems = items.map(item => {
      const ref = objectRefSchema.parse(item.ref);
      this.writeType(ref.type);
      const targetScope = this.model.scenario
        ? this.access.resolveWriteScope(this.model, ref.type, item.scope ?? this.scenarioOwner)
        : this.access.resolveWriteScope(this.model, ref.type, item.scope);
      if (this.constructor !== Objects && targetScope !== this.owner) {
        throw new PermissionDenied(`Action on ${ref.type} requires scoped execution context (${targetScope}); call access.forOrganization() or access.forSharedCatalog()`);
      }
      return { ref, properties: item.properties, targetScope };
    });
    const byScope = new Map<string, typeof resolvedItems>();
    for (const item of resolvedItems) {
      if (this.model.scenario && item.targetScope !== this.scenarioOwner) {
        throw new Conflict(`Scenario creates must match the Scenario scope (${this.scenarioOwner})`);
      }
      const list = byScope.get(item.targetScope) ?? [];
      list.push(item);
      byScope.set(item.targetScope, list);
    }
    for (const scopeOwner of [...byScope.keys()].sort()) {
      await this.prepareWrite(scopeOwner);
      await this.lockObjects(byScope.get(scopeOwner)!.map(i => i.ref), 'exclusive', scopeOwner);
      this.db.recordTouchedScope(this.client, scopeOwner);
    }
    for (const [scopeOwner, scopeItems] of byScope) {
      const unique = new Map<string, { ref: ObjectRef; properties: Record<string, unknown>; rawKeys: string[]; digest: string }>();
      for (const item of scopeItems) {
        const { ref, properties: raw } = item;
        this.assertStoredFields(ref, raw);
        const properties = this.model.parseObject(ref, raw);
        this.access.writeRow(this.model, ref.type, properties);
        const key = digest(ref);
        const propDigest = digest(properties);
        const prior = unique.get(key);
        if (prior) {
          if (prior.digest !== propDigest) throw new Conflict('Object identity already contains different data');
          continue;
        }
        unique.set(key, { ref, properties, rawKeys: Object.keys(raw), digest: propDigest });
      }
      const entries = [...unique.values()];
      const scopedReader = this.withAllowedScopes([scopeOwner]);
      if (this.model.scenario) {
        const toStage: typeof entries = [];
        for (const entry of entries) {
          const old = await scopedReader.stored(entry.ref).catch(error => { if (error instanceof NotFound) return undefined; throw error; });
          if (old) {
            if (digest(old.properties) !== entry.digest) throw new Conflict('Object identity already contains different data');
            continue;
          }
          toStage.push(entry);
        }
        for (const entry of toStage) {
          await stageObject(this.db, this.model, scopeOwner, entry.ref, 1, entry.properties, this.client, entry.rawKeys,
            { op: 'create', journal: this.change?.scenarioEdits });
        }
        continue;
      }
      const payload = entries.map((entry, ordinal) => ({
        type: entry.ref.type,
        id: entry.ref.id,
        properties: entry.properties,
        bitemporal: Boolean(this.model.object(entry.ref.type).bitemporal),
        ordinal,
      }));
      const { change } = this;
      const result = await this.db.query<{ type: string; id: string }>(`WITH now_ts AS MATERIALIZED (
          SELECT clock_timestamp() AS raw_at
        ), ts AS MATERIALIZED (
          SELECT raw_at, to_char(raw_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS at FROM now_ts
        ), input AS MATERIALIZED (
          SELECT r.type,r.id,r.properties,r.bitemporal,r.ordinal
          FROM jsonb_to_recordset($3::jsonb) AS r(type text,id text,properties jsonb,bitemporal boolean,ordinal integer)
        ), inserted AS (
          INSERT INTO ${this.db.schema}.objects(projection,owner,type,id,properties)
          SELECT $1,$2,i.type,i.id,i.properties FROM input i ORDER BY i.type,i.id
          ON CONFLICT(projection,owner,type,id) DO NOTHING
          RETURNING type,id
        ), inserted_rows AS MATERIALIZED (
          SELECT i.type,i.id,i.properties,i.bitemporal,i.ordinal
          FROM input i JOIN inserted ins ON ins.type=i.type AND ins.id=i.id
        ), upserted_edits AS (
          INSERT INTO ${this.db.schema}.object_edits(projection,owner,type,id,overrides,deleted,created)
          SELECT $1,$2,r.type,r.id,
            COALESCE((SELECT jsonb_object_agg(kv.key,jsonb_build_object('value',kv.value,'at',ts.at))
              FROM jsonb_each(r.properties) AS kv(key,value)),'{}'::jsonb),
            false,true
          FROM inserted_rows r CROSS JOIN ts
          ORDER BY r.type,r.id
          ON CONFLICT(projection,owner,type,id) DO UPDATE
          SET overrides=excluded.overrides,deleted=excluded.deleted,created=excluded.created
        ), history AS (
          INSERT INTO ${this.db.schema}.edit_history(projection,owner,type,id,release,operation,before_values,after_values,
            actor,action,request_id,task_id,executor_kind,executor_id,valid_from)
          SELECT $1,$2,r.type,r.id,$4,'create',NULL,r.properties,$10,$5,$6,$7,$8,$9,
            CASE WHEN r.bitemporal THEN ts.raw_at ELSE NULL END
          FROM inserted_rows r CROSS JOIN ts
          ORDER BY r.ordinal
        )
        SELECT type,id FROM inserted_rows ORDER BY ordinal`,
      [this.model.projection, scopeOwner, JSON.stringify(payload), this.model.release,
        change?.action ?? null, change?.requestId ?? null, change?.taskId ?? null,
        change?.executor?.kind ?? null, change?.executor?.id ?? null, this.access.actorOwner], this.client);
      const insertedSet = new Set(result.rows.map(row => digest({ type: row.type, id: row.id })));
      if (result.rows.length) {
        const createdEntries = entries.filter(entry => insertedSet.has(digest(entry.ref)));
        const keysByType = new Map<string, ComputedUniqueKeyEntry[]>();
        for (const entry of createdEntries) {
          const ukEntries = extractObjectUniqueKeyEntries(this.model, entry.ref.type, entry.properties);
          if (ukEntries.length) {
            const list = keysByType.get(entry.ref.type) ?? [];
            list.push(...ukEntries);
            keysByType.set(entry.ref.type, list);
          }
        }
        for (const typeName of [...keysByType.keys()].sort()) {
          await lockNaturalKeys(this.db, this.model.projection, scopeOwner, typeName, keysByType.get(typeName)!, this.client);
        }
        await syncObjectUniqueKeys(
          this.db,
          this.model,
          this.model.projection,
          scopeOwner,
          createdEntries.map(entry => ({ ref: entry.ref, properties: entry.properties })),
          this.client,
        );
        this.onObjectsCreated(result.rows.map(row => ({ type: row.type, id: row.id })));
      }
      if (result.rows.length < entries.length) {
        for (const entry of entries) {
          if (insertedSet.has(digest(entry.ref))) continue;
          if (digest((await scopedReader.stored(entry.ref)).properties) !== entry.digest) {
            throw new Conflict('Object identity already contains different data');
          }
        }
      }
    }
  }
  /** Raw live snapshots for batch writes and the Action undo journal. */
  protected async liveSnapshots(refs: readonly ObjectRef[]) {
    if (!refs.length) return new Map<string, { revision: number; properties: Record<string, unknown> }>();
    const { rows } = await this.db.query<{ type: string; id: string; revision: string; properties: Record<string, unknown> }>(`
      SELECT o.type,o.id,o.revision,o.properties FROM ${this.db.schema}.objects o
      JOIN jsonb_to_recordset($3::jsonb) AS r(type text,id text) ON o.type=r.type AND o.id=r.id
      WHERE o.projection=$1 AND o.owner=$2`, [this.model.projection, this.owner, JSON.stringify(refs)], this.client);
    return new Map(rows.map(row => [digest({ type: row.type, id: row.id }), { revision: Number(row.revision), properties: row.properties }]));
  }

  /** Commit independent live objects from a Scenario under its existing exclusive Action lock. */
  async writeScenarioObjects(edits: readonly ScenarioObjectWrite[]) {
    if (!edits.length) return;
    if (this.client === this.db.pool || this.model.scenario) throw new Conflict('Scenario batch writes require a live Action transaction');
    this.requireExclusive('Scenario batch write');
    await this.prepareWrite(this.owner);
    this.db.recordTouchedScope(this.client, this.owner);
    const references = edits.map(edit => objectRefSchema.parse(edit.ref));
    const keys = references.map(ref => digest(ref));
    if (new Set(keys).size !== keys.length) throw new Conflict('Scenario batch repeats an object');
    const snapshots = await this.liveSnapshots(references);
    const inserted: { type: string; id: string; properties: Record<string, unknown> }[] = [];
    const updated: (typeof inserted[number] & { revision: number })[] = [];
    const journal: Parameters<typeof recordObjectEdits>[1][number][] = [];
    for (const [index, { ref, fields, revision }] of edits.entries()) {
      this.writeType(ref.type);
      if (ref.type === documentChunkType) throw new Conflict('Document chunks require their individual row read');
      this.assertStoredFields(ref, fields);
      const row = snapshots.get(keys[index]!);
      const before = row ? this.model.parseObject(ref, row.properties) : null;
      if (revision === undefined) {
        const after = this.model.parseObject(ref, fields);
        this.access.writeRow(this.model, ref.type, after);
        if (before) {
          if (digest(before) !== digest(after)) throw new Conflict('Object identity already contains different data');
          continue;
        }
        inserted.push({ ...ref, properties: after });
        journal.push({ ref, before, after, kind: 'create' });
      } else {
        if (!row || !before) throw new NotFound('Object is unavailable');
        const after = this.model.parseObject(ref, { ...before, ...fields });
        this.access.readRow(this.model, ref.type, before);
        for (const field of Object.keys(fields))
          if (!this.access.cell(this.model, ref.type, field, before)) throw new PermissionDenied('Cannot edit a hidden property');
        this.access.writeRow(this.model, ref.type, after);
        if (row.revision !== revision) throw new OptimisticLockConflict('Object revision changed');
        updated.push({ ...ref, revision, properties: after });
        journal.push({ ref, before, after, changedFields: fields, kind: 'edit' });
      }
    }
    const scope = [this.model.projection, this.owner];
    if (inserted.length) {
      const result = await this.db.query(`INSERT INTO ${this.db.schema}.objects(projection,owner,type,id,properties)
        SELECT $1,$2,type,id,properties FROM jsonb_to_recordset($3::jsonb) AS r(type text,id text,properties jsonb)
        ON CONFLICT DO NOTHING`, [...scope, JSON.stringify(inserted)], this.client);
      if (result.rowCount !== inserted.length) throw new Conflict('Object identity already contains different data');
    }
    if (updated.length) {
      const result = await this.db.query(`UPDATE ${this.db.schema}.objects o SET properties=r.properties,revision=o.revision+1
        FROM jsonb_to_recordset($3::jsonb) AS r(type text,id text,properties jsonb,revision bigint)
        WHERE o.projection=$1 AND o.owner=$2 AND o.type=r.type AND o.id=r.id AND o.revision=r.revision`,
      [...scope, JSON.stringify(updated)], this.client);
      if (result.rowCount !== updated.length) throw new OptimisticLockConflict('Object revision changed');
    }
    const allWritten = [...inserted, ...updated].map(item => ({
      ref: { type: item.type, id: item.id },
      properties: item.properties,
    }));
    if (allWritten.length) {
      await syncObjectUniqueKeys(this.db, this.model, this.model.projection, this.owner, allWritten, this.client);
    }
    await recordObjectEdits(this, journal);
  }

  async ingestBatch(input: readonly { ref: ObjectRef; properties: Record<string,unknown> | null }[], source = 'default', observedAt?: string): Promise<void> {
    if (this.client === this.db.pool) return this.db.transaction(client=>new Objects(this.db,this.model,this.access,client,this.change).ingestBatch(input,source,observedAt));
    await this.prepareWrite(this.owner);
    this.db.recordTouchedScope(this.client, this.owner);
    if (this.model.scenario) throw new Conflict('Source ingestion is unavailable inside a scenario');
    const unique = new Map<string,{ref:ObjectRef;properties:Record<string,unknown>|null}>();
    for (const item of input) {
      this.writeType(item.ref.type);
      this.access.resolveWriteScope(this.model, item.ref.type, this.owner);
      if(item.properties)this.assertStoredFields(item.ref,item.properties);
      const properties = item.properties === null ? null : this.model.parseObject(item.ref,item.properties);
      const key = JSON.stringify(item.ref), prior = unique.get(key);
      if (prior && digest(prior.properties)!==digest(properties)) throw new Conflict('Source rows disagree about one object');
      unique.set(key,{ref:item.ref,properties});
    }
    await this.lockObjects([...unique.values()].map(entry => entry.ref), 'exclusive');
    const entries = [...unique.values()], stored = await this.storedSources(entries.map(entry => entry.ref));
    const observations = entries.map(({ref,properties}) => {
      if (properties) this.access.sourceRow(this.model,ref.type,properties);
      const old = stored.get(JSON.stringify([ref.type,ref.id]));
      if (old?.visible) this.access.sourceRow(this.model,ref.type,old.visible.properties);
      return { ref, incoming: properties, before: old?.raw ?? null };
    });
    const removed: ObjectRef[] = [], written: { type: string; id: string; properties: Record<string, unknown> }[] = [];
    (await resolveSourceEdits(this,observations,source,observedAt)).forEach(({ value, current }, index) => {
      const { ref } = entries[index]!;
      if (value) this.access.sourceRow(this.model,ref.type,value);
      if (!current) return;
      if (value === null) removed.push(ref); else written.push({ type: ref.type, id: ref.id, properties: value });
    });
    const scope = [this.model.projection,this.owner], rows = (refs: readonly ObjectRef[]) => JSON.stringify(refs.map(({type,id}) => ({type,id})));
    if (removed.length) this.requireExclusive('source deletion');
    if (removed.length) {
      const removedJson = rows(removed);
      const values: unknown[] = [...scope, removedJson];
      await this.db.query(`WITH removed AS (DELETE FROM ${this.db.schema}.links l USING jsonb_to_recordset($3::jsonb) AS k(type text,id text)
        WHERE l.projection=$1 AND l.owner=$2 AND ((l.from_type=k.type AND l.from_id=k.id) OR (l.to_type=k.type AND l.to_id=k.id))
        RETURNING l.type,l.from_type,l.from_id,l.to_type,l.to_id,l.from_scope,l.to_scope) ${journalLinks(this,'unlink','removed','$1','$2',values,source)}`,values,this.client);
      const { rows: crossRemoved } = await this.db.query<{
        owner: string; type: string; from_type: string; from_id: string; to_type: string; to_id: string;
        from_scope: string | null; to_scope: string | null; properties: Record<string, unknown> | null;
      }>(
        `DELETE FROM ${this.db.schema}.links l USING jsonb_to_recordset($3::jsonb) AS k(type text,id text)
         WHERE l.projection=$1 AND l.owner<>$2
           AND ((l.from_owner=$2 AND l.from_type=k.type AND l.from_id=k.id)
             OR (l.to_owner=$2 AND l.to_type=k.type AND l.to_id=k.id))
         RETURNING l.owner,l.type,l.from_type,l.from_id,l.to_type,l.to_id,l.from_scope,l.to_scope,l.properties`,
        [...scope, removedJson],
        this.client,
      );
      if (crossRemoved.length) {
        await this.journalCrossScopeLinkRemovals(crossRemoved, source);
      }
      await this.db.query(`DELETE FROM ${this.db.schema}.objects o USING jsonb_to_recordset($3::jsonb) AS k(type text,id text)
        WHERE o.projection=$1 AND o.owner=$2 AND o.type=k.type AND o.id=k.id`,[...scope, removedJson],this.client);
    }
    if (written.length) {
      const keysByType = new Map<string, ComputedUniqueKeyEntry[]>();
      for (const w of written) {
        const ukEntries = extractObjectUniqueKeyEntries(this.model, w.type, w.properties);
        if (ukEntries.length) {
          const list = keysByType.get(w.type) ?? [];
          list.push(...ukEntries);
          keysByType.set(w.type, list);
        }
      }
      for (const typeName of [...keysByType.keys()].sort()) {
        await lockNaturalKeys(this.db, this.model.projection, this.owner, typeName, keysByType.get(typeName)!, this.client);
      }
      await this.db.query(`INSERT INTO ${this.db.schema}.objects AS o(projection,owner,type,id,properties)
      SELECT $1,$2,r.type,r.id,r.properties FROM jsonb_to_recordset($3::jsonb) AS r(type text,id text,properties jsonb)
      ON CONFLICT(projection,owner,type,id) DO UPDATE SET properties=excluded.properties,revision=o.revision+1
      WHERE o.properties IS DISTINCT FROM excluded.properties`,[...scope,JSON.stringify(written)],this.client);
      await syncObjectUniqueKeys(
        this.db,
        this.model,
        this.model.projection,
        this.owner,
        written.map(w => ({ ref: { type: w.type, id: w.id }, properties: w.properties })),
        this.client,
      );
    }
  }
  /** Stored rows for source ingestion: the raw value it replaces, and the parsed value when the caller may see it. */
  private async storedSources(refs: readonly ObjectRef[]) {
    const found = new Map<string, { raw: Record<string, unknown>; visible?: ObjectData }>();
    if (!refs.length) return found;
    const { rows } = await this.db.query(`SELECT o.type,o.id,o.revision,o.properties FROM ${this.db.schema}.objects o
      JOIN jsonb_to_recordset($3::jsonb) AS k(type text,id text) ON o.type=k.type AND o.id=k.id
      WHERE o.projection=$1 AND o.owner=$2`, [this.model.projection, this.owner, JSON.stringify(refs.map(({type,id}) => ({type,id})))], this.client);
    for (const row of rows) {
      const ref = { type: String(row.type), id: String(row.id) };
      const visible = ref.type === documentChunkType || processLogTarget(this.model, ref.type)
        ? await this.stored(ref).catch(error => { if (error instanceof NotFound) return undefined; throw error; })
        : this.row(row);
      found.set(JSON.stringify([ref.type, ref.id]), { raw: row.properties as Record<string, unknown>, visible });
    }
    return found;
  }
  async edit(ref: ObjectRef, revision: number, fields: Record<string, unknown>, expected?: Record<string, unknown>): Promise<void> {
    if (this.client === this.db.pool) return this.db.transaction(client => new Objects(this.db, this.model, this.access, client,this.change).edit(ref, revision, fields, expected));
    this.writeType(ref.type);
    this.assertStoredFields(ref,fields);
    const { object: old, rowOwner } = await this.storedWithOwner(ref);
    const targetOwner = this.model.scenario ? this.scenarioOwner : rowOwner;
    if (this.model.scenario && rowOwner !== targetOwner) {
      throw new Conflict(`Stage edits to ${rowOwner} objects inside a Scenario owned by ${rowOwner}`);
    }
    if (this.constructor !== Objects && targetOwner !== this.owner) {
      throw new PermissionDenied(`Action on ${ref.type} requires scoped execution context (${targetOwner}); call access.forOrganization() or access.forSharedCatalog()`);
    }
    await this.prepareWrite(targetOwner);
    await this.lockObjects([ref], 'exclusive', targetOwner);
    this.db.recordTouchedScope(this.client, targetOwner);
    const properties = this.model.parseObject(ref, { ...old.properties, ...fields });
    this.access.readRow(this.model,ref.type,old.properties);
    for (const field of Object.keys(fields)) if (!this.access.cell(this.model,ref.type,field,old.properties)) throw new PermissionDenied('Cannot edit a hidden property');
    this.access.writeRow(this.model,ref.type,properties);
    if (expected) {
      const fieldsMatch = Object.keys(fields).every(name => Object.hasOwn(expected, name) &&
        digest({ value: old.properties[name] }) === digest({ value: expected[name] }));
      if (!Number.isSafeInteger(revision) || revision < 1 || revision > old.revision || !fieldsMatch)
        throw new OptimisticLockConflict('Compared object properties changed');
      revision = old.revision;
    } else if (old.revision !== revision) throw new OptimisticLockConflict('Object revision changed');
    if (this.model.scenario) {
      await stageObject(this.db, this.model, targetOwner, ref, revision + 1, properties, this.client, Object.keys(fields), { op: 'edit', journal: this.change?.scenarioEdits }); return;
    }
    const buffered=HotEditBuffer.for(this.client,this.model,targetOwner,ref);
    if (buffered) { buffered.edit(revision,properties,fields); return; }
    const ukEntries = [
      ...extractObjectUniqueKeyEntries(this.model, ref.type, old.properties),
      ...extractObjectUniqueKeyEntries(this.model, ref.type, properties),
    ];
    if (ukEntries.length) {
      await lockNaturalKeys(this.db, this.model.projection, targetOwner, ref.type, ukEntries, this.client);
    }
    const result = await this.db.query(`UPDATE ${this.db.schema}.objects SET properties=$4,revision=revision+1 WHERE owner=$1 AND type=$2 AND id=$3 AND revision=$5 AND projection=$6`, [targetOwner, ref.type, ref.id, properties, revision, this.model.projection], this.client);
    if (!result.rowCount) throw new OptimisticLockConflict('Object revision changed');
    await syncObjectUniqueKeys(this.db, this.model, this.model.projection, targetOwner, [{ ref, properties }], this.client);
    await recordObjectEdit(this.scopeGraph(targetOwner),ref,old.properties,properties,fields,'edit');
  }

  /**
   * Resolves and locks a live object target by natural uniqueKeys under `targetScope`,
   * revalidating after acquiring the exclusive row/object lock that the live row STILL matches
   * every natural key used to resolve it (retrying cleanly if a concurrent writer changed a key or deleted the row).
   */
  private async resolveAndLockNaturalKeyTarget(
    typeName: string,
    targetScope: string,
    explicitId: string | undefined,
    selectedEntries: readonly ComputedUniqueKeyEntry[],
    allIncomingEntries: readonly ComputedUniqueKeyEntry[],
  ): Promise<
    | {
        found: true;
        ref: ObjectRef;
        existingRevision: number;
        existingProps: Record<string, unknown>;
        matchedKey: string;
      }
    | {
        found: false;
        matchedKey: string;
      }
  > {
    const allDeclaredKeys = this.model.objectUniqueKeys(typeName);
    const lookupPairs = allIncomingEntries.map(e => ({ key_name: e.keyName, key_digest: e.keyDigest }));
    const maxAttempts = 6;

    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      const matchRows = (
        await this.db.query<{
          key_name: string;
          object_id: string;
          revision: string;
          properties: Record<string, unknown>;
        }>(
          `SELECT u.key_name, u.object_id, o.revision::text AS revision, o.properties
           FROM ${this.db.schema}.object_unique_keys u
           JOIN ${this.db.schema}.objects o
             ON o.projection = u.projection AND o.owner = u.owner AND o.type = u.type AND o.id = u.object_id
           JOIN jsonb_to_recordset($4::jsonb) AS k(key_name text, key_digest text)
             ON u.key_name = k.key_name AND u.key_digest = k.key_digest
           WHERE u.projection = $1 AND u.owner = $2 AND u.type = $3`,
          [this.model.projection, targetScope, typeName, JSON.stringify(lookupPairs)],
          this.client,
        )
      ).rows;

      const matchedIds = new Set<string>();
      const matchedByKey = new Map<string, string>();
      for (const row of matchRows) {
        matchedIds.add(String(row.object_id));
        matchedByKey.set(String(row.key_name), String(row.object_id));
      }

      if (explicitId !== undefined) {
        const explicitRow = (
          await this.db.query<{ id: string }>(
            `SELECT id FROM ${this.db.schema}.objects
             WHERE projection = $1 AND owner = $2 AND type = $3 AND id = $4`,
            [this.model.projection, targetScope, typeName, explicitId],
            this.client,
          )
        ).rows[0];
        if (explicitRow) {
          matchedIds.add(String(explicitRow.id));
        } else if (matchedIds.size === 1 && !matchedIds.has(explicitId)) {
          throw new Conflict(
            `Upsert explicit id "${explicitId}" conflicts with existing ${typeName} matched by natural key`,
            {
              code: 'CONFLICT',
              retryable: false,
              details: {
                reason: 'UNIQUE_KEY_CONFLICT',
                objectType: typeName,
                explicitId,
                matchedObjectIds: [...matchedIds].sort(),
              },
            },
          );
        }
      }

      if (matchedIds.size > 1) {
        throw new Conflict(
          `Natural key upsert on ${typeName} matched multiple distinct existing objects (${[...matchedIds].sort().join(', ')})`,
          {
            code: 'CONFLICT',
            retryable: false,
            details: {
              reason: 'UNIQUE_KEY_CONFLICT',
              objectType: typeName,
              matchedObjectIds: [...matchedIds].sort(),
              matchedKeys: Object.fromEntries([...matchedByKey.entries()].sort()),
            },
          },
        );
      }

      const matchedKey = selectedEntries.find(e => matchedByKey.has(e.keyName))?.keyName ?? selectedEntries[0]!.keyName;
      if (matchedIds.size === 0) {
        return { found: false, matchedKey };
      }

      const existingId = [...matchedIds][0]!;
      const ref: ObjectRef = { type: typeName, id: existingId };
      await this.lockObjects([ref], 'exclusive', targetScope);

      // Re-read the live row under exclusive row lock and revalidate that ALL matched keys still hold.
      const lockedRow = (
        await this.db.query<{ revision: string; properties: Record<string, unknown> }>(
          `SELECT revision::text AS revision, properties
           FROM ${this.db.schema}.objects
           WHERE projection = $1 AND owner = $2 AND type = $3 AND id = $4
           FOR UPDATE`,
          [this.model.projection, targetScope, typeName, existingId],
          this.client,
        )
      ).rows[0];
      if (!lockedRow) {
        // Matched row was deleted concurrently while waiting for lock; retry identity resolution.
        continue;
      }

      const existingProps = this.model.parseObject(ref, lockedRow.properties);
      const stillMatches = [...matchedByKey.keys()].every(keyName => {
        const expectedEntry = allIncomingEntries.find(e => e.keyName === keyName);
        const keyDef = allDeclaredKeys.find(k => k.name === keyName);
        if (!expectedEntry || !keyDef) return false;
        const liveEntry = computeUniqueKeyEntry(keyDef, existingProps);
        return liveEntry !== null && liveEntry.keyDigest === expectedEntry.keyDigest;
      });
      if (!stillMatches) {
        // A concurrent writer changed one or more natural keys on `existingId` before we acquired its lock;
        // retry identity resolution cleanly from scratch so we never overwrite the concurrently moved object!
        continue;
      }

      return {
        found: true,
        ref,
        existingRevision: Number(lockedRow.revision),
        existingProps,
        matchedKey,
      };
    }

    throw new Conflict(`Concurrent natural-key updates on ${typeName} prevented stable identity resolution`, {
      code: 'CONFLICT',
      retryable: true,
      details: { reason: 'CONCURRENT_UNIQUE_KEY_CHANGE', objectType: typeName },
    });
  }

  /**
   * Atomically creates or updates an object by its declared natural `uniqueKeys` (single-field or composite),
   * strictly scoped by `(projection, owner, object_type)` under FORCE RLS.
   *
   * - Concurrent upserts for the exact same natural key serialize cleanly via sorted PG transaction advisory locks
   *   with zero duplicate objects and zero unhandled PG 23505 crashes.
   * - `onUnchanged: 'noop'` (default) performs ZERO version bump, ZERO edit_history row, ZERO change_commits row,
   *   and ZERO Automate trigger when the matched live object's normalized properties are unchanged.
   * - Conflicting natural keys matching two distinct existing objects throw deterministic `409 Conflict`.
   */
  async upsertObject(rawInput: UpsertObjectInput): Promise<UpsertObjectResult> {
    return this.upsertParsedObject(upsertObjectInputSchema.parse(rawInput));
  }

  private async upsertParsedObject(input: z.output<typeof upsertObjectInputSchema>): Promise<UpsertObjectResult> {
    if (this.model.scenario) {
      throw new Conflict('Natural-key upsertObject requires a live publication');
    }
    if (this.client === this.db.pool) {
      return this.db.waitForLocks(
        () =>
          this.db.objectScopedTransaction(
            client => new Objects(this.db, this.model, this.access, client, this.change).upsertObject(input),
            'upsertObject',
          ),
        AbortSignal.timeout(30_000),
      );
    }

    const typeDef = this.model.object(input.type);
    this.writeType(typeDef.apiName);
    this.assertStoredFields({ type: typeDef.apiName, id: input.id ?? '__upsert__' }, input.properties);

    const targetScope = this.access.resolveWriteScope(this.model, typeDef.apiName, input.scope);
    if (this.constructor !== Objects && targetScope !== this.owner) {
      throw new PermissionDenied(
        `Action on ${typeDef.apiName} requires scoped execution context (${targetScope}); call access.forOrganization() or access.forSharedCatalog()`,
      );
    }

    const selectedKeys = resolveSelectedUniqueKeys(this.model, typeDef.apiName, {
      ...(input.uniqueKeyName !== undefined ? { uniqueKeyName: input.uniqueKeyName } : {}),
      ...(input.uniqueKeyFields !== undefined ? { uniqueKeyFields: input.uniqueKeyFields } : {}),
    });
    const allDeclaredKeys = this.model.objectUniqueKeys(typeDef.apiName);

    // Selected unique keys must have at least one key whose constituent fields are all populated.
    const selectedEntries: ComputedUniqueKeyEntry[] = [];
    for (const key of selectedKeys) {
      const entry = computeUniqueKeyEntry(key, input.properties);
      if (entry) selectedEntries.push(entry);
    }
    if (!selectedEntries.length) {
      const expected = selectedKeys.map(k => `${k.name}(${k.fields.join(',')})`).join(' or ');
      throw new InvalidInput(`Upsert for ${typeDef.apiName} requires non-null values for uniqueKey ${expected}`, {
        code: 'INVALID_INPUT',
        retryable: false,
        details: { objectType: typeDef.apiName, uniqueKeys: selectedKeys.map(k => k.name) },
      });
    }

    // Collect ALL declared unique keys present in incoming properties for lock ordering & conflict detection.
    const allIncomingEntries: ComputedUniqueKeyEntry[] = [];
    for (const key of allDeclaredKeys) {
      const entry = computeUniqueKeyEntry(key, input.properties);
      if (entry) allIncomingEntries.push(entry);
    }

    await this.prepareWrite(targetScope);
    this.db.recordTouchedScope(this.client, targetScope);
    await lockNaturalKeys(this.db, this.model.projection, targetScope, typeDef.apiName, allIncomingEntries, this.client);

    const resolved = await this.resolveAndLockNaturalKeyTarget(
      typeDef.apiName,
      targetScope,
      input.id,
      selectedEntries,
      allIncomingEntries,
    );

    const pkName = typeDef.primaryKey;
    const pkProp = typeDef.properties[pkName]!;
    const pkIsInteger = pkProp.schema.type === 'integer';
    const matchedKey = resolved.matchedKey;

    if (resolved.found) {
      const { ref, existingRevision, existingProps } = resolved;
      const existingId = ref.id;
      const existingObj: ObjectData = { ref, revision: existingRevision, properties: existingProps };

      this.access.readRow(this.model, typeDef.apiName, existingProps);

      const incomingWithoutPk: Record<string, unknown> = {};
      for (const [k, v] of Object.entries(input.properties)) {
        if (k === pkName) continue;
        incomingWithoutPk[k] = v;
      }
      const pkTypedValue = pkIsInteger ? Number(existingId) : existingId;
      const candidateRaw: Record<string, unknown> =
        input.mode === 'merge'
          ? { ...existingProps, ...incomingWithoutPk, [pkName]: pkTypedValue }
          : { ...incomingWithoutPk, [pkName]: pkTypedValue };

      const nextProps = this.model.parseObject(ref, candidateRaw);
      // Verify cell-level write permission for any field being modified.
      const changedFields: Record<string, unknown> = {};
      const allFieldNames = new Set([...Object.keys(existingProps), ...Object.keys(nextProps)]);
      for (const field of allFieldNames) {
        const beforeVal = Object.hasOwn(existingProps, field) ? existingProps[field] : undefined;
        const afterVal = Object.hasOwn(nextProps, field) ? nextProps[field] : undefined;
        if (digest({ value: beforeVal }) !== digest({ value: afterVal })) {
          if (!this.access.cell(this.model, typeDef.apiName, field, existingProps)) {
            throw new PermissionDenied('Cannot edit a hidden property');
          }
          changedFields[field] = afterVal;
        }
      }
      this.access.writeRow(this.model, typeDef.apiName, nextProps);

      // Lock & check any genuinely NEW unique keys in the final merged/normalized object
      // (skipping keys already locked from incoming AND keys unchanged on existingProps to avoid lock-order inversion).
      const finalEntries = extractObjectUniqueKeyEntries(this.model, typeDef.apiName, nextProps);
      const existingDigestSet = new Set(
        extractObjectUniqueKeyEntries(this.model, typeDef.apiName, existingProps).map(e => `${e.keyName}\0${e.keyDigest}`),
      );
      const incomingDigestSet = new Set(allIncomingEntries.map(e => `${e.keyName}\0${e.keyDigest}`));
      const extraEntries = finalEntries.filter(
        e => !incomingDigestSet.has(`${e.keyName}\0${e.keyDigest}`) && !existingDigestSet.has(`${e.keyName}\0${e.keyDigest}`),
      );
      if (extraEntries.length) {
        await lockNaturalKeys(this.db, this.model.projection, targetScope, typeDef.apiName, extraEntries, this.client);
        const extraConflict = (
          await this.db.query<{ key_name: string; object_id: string }>(
            `SELECT u.key_name, u.object_id
             FROM ${this.db.schema}.object_unique_keys u
             JOIN jsonb_to_recordset($4::jsonb) AS k(key_name text, key_digest text)
               ON u.key_name = k.key_name AND u.key_digest = k.key_digest
             WHERE u.projection = $1 AND u.owner = $2 AND u.type = $3 AND u.object_id <> $5
             LIMIT 1`,
            [
              this.model.projection,
              targetScope,
              typeDef.apiName,
              JSON.stringify(extraEntries.map(e => ({ key_name: e.keyName, key_digest: e.keyDigest }))),
              existingId,
            ],
            this.client,
          )
        ).rows[0];
        if (extraConflict) {
          throw new Conflict(
            `Natural key "${extraConflict.key_name}" on ${typeDef.apiName} already belongs to object "${extraConflict.object_id}"`,
            {
              code: 'CONFLICT',
              retryable: false,
              details: {
                reason: 'UNIQUE_KEY_CONFLICT',
                objectType: typeDef.apiName,
                keyName: extraConflict.key_name,
                conflictingObjectIds: [existingId, String(extraConflict.object_id)].sort(),
              },
            },
          );
        }
      }

      const unchanged = Object.keys(changedFields).length === 0;
      if (unchanged && input.onUnchanged === 'noop') {
        return {
          action: 'noop',
          changed: false,
          object: this.visible(existingObj),
          matchedKey,
        };
      }

      const updateRes = await this.db.query<{ revision: string }>(
        `UPDATE ${this.db.schema}.objects
         SET properties = $4, revision = revision + 1
         WHERE projection = $1 AND owner = $2 AND type = $3 AND id = $5 AND revision = $6
         RETURNING revision::text AS revision`,
        [this.model.projection, targetScope, typeDef.apiName, nextProps, existingId, existingRevision],
        this.client,
      );
      if (!updateRes.rowCount) {
        throw new OptimisticLockConflict('Object revision changed');
      }
      const nextRevision = Number(updateRes.rows[0]!.revision);
      await syncObjectUniqueKeys(
        this.db,
        this.model,
        this.model.projection,
        targetScope,
        [{ ref, properties: nextProps }],
        this.client,
      );
      await recordObjectEdit(
        this.scopeGraph(targetScope),
        ref,
        existingProps,
        nextProps,
        unchanged ? nextProps : changedFields,
        'edit',
      );
      this.onObjectUpserted(ref, { revision: existingRevision, properties: existingProps });
      return {
        action: 'updated',
        changed: !unchanged,
        object: this.visible({ ref, revision: nextRevision, properties: nextProps }),
        matchedKey,
      };
    }

    // No existing object matched: atomically create a new object!
    const rawPk = input.properties[pkName];
    let newId: string;
    if (input.id !== undefined) {
      newId = input.id;
    } else if (typeof rawPk === 'number' && Number.isSafeInteger(rawPk)) {
      newId = String(rawPk);
    } else if (typeof rawPk === 'string' && rawPk.length > 0) {
      newId = rawPk;
    } else if (!pkIsInteger) {
      newId = randomUUID();
    } else {
      throw new InvalidInput(`Upsert create for ${typeDef.apiName} requires integer primary key "${pkName}"`);
    }

    const ref: ObjectRef = { type: typeDef.apiName, id: newId };
    await this.lockObjects([ref], 'exclusive', targetScope);
    const pkTypedValue = pkIsInteger ? Number(newId) : newId;
    const createProps = this.model.parseObject(ref, { ...input.properties, [pkName]: pkTypedValue });
    this.access.writeRow(this.model, typeDef.apiName, createProps);

    // Ensure any derived/defaulted unique keys are also locked before insert.
    const createEntries = extractObjectUniqueKeyEntries(this.model, typeDef.apiName, createProps);
    const incomingDigestSet = new Set(allIncomingEntries.map(e => `${e.keyName}\0${e.keyDigest}`));
    const extraCreateEntries = createEntries.filter(e => !incomingDigestSet.has(`${e.keyName}\0${e.keyDigest}`));
    if (extraCreateEntries.length) {
      await lockNaturalKeys(this.db, this.model.projection, targetScope, typeDef.apiName, extraCreateEntries, this.client);
    }

    const { change } = this;
    const isBitemporal = Boolean(typeDef.bitemporal);
    const insertRes = await this.db.query<{ revision: string }>(
      `WITH now_ts AS MATERIALIZED (
         SELECT clock_timestamp() AS raw_at
       ), ts AS MATERIALIZED (
         SELECT raw_at, to_char(raw_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS at FROM now_ts
       ), inserted AS (
         INSERT INTO ${this.db.schema}.objects(projection,owner,type,id,properties)
         VALUES ($1,$2,$3,$4,$5)
         ON CONFLICT(projection,owner,type,id) DO NOTHING
         RETURNING revision
       ), upserted_edits AS (
         INSERT INTO ${this.db.schema}.object_edits(projection,owner,type,id,overrides,deleted,created)
         SELECT $1,$2,$3,$4,
           COALESCE((SELECT jsonb_object_agg(kv.key,jsonb_build_object('value',kv.value,'at',ts.at))
             FROM jsonb_each($5::jsonb) AS kv(key,value)),'{}'::jsonb),
           false,true
         FROM inserted CROSS JOIN ts
         ON CONFLICT(projection,owner,type,id) DO UPDATE
         SET overrides=excluded.overrides,deleted=excluded.deleted,created=excluded.created
       ), history AS (
         INSERT INTO ${this.db.schema}.edit_history(projection,owner,type,id,release,operation,before_values,after_values,
           actor,action,request_id,task_id,executor_kind,executor_id,valid_from)
         SELECT $1,$2,$3,$4,$6,'create',NULL,$5::jsonb,$12,$7,$8,$9,$10,$11,
           CASE WHEN $13 THEN ts.raw_at ELSE NULL END
         FROM inserted CROSS JOIN ts
       )
       SELECT revision::text AS revision FROM inserted`,
      [
        this.model.projection,
        targetScope,
        typeDef.apiName,
        newId,
        JSON.stringify(createProps),
        this.model.release,
        change?.action ?? null,
        change?.requestId ?? null,
        change?.taskId ?? null,
        change?.executor?.kind ?? null,
        change?.executor?.id ?? null,
        this.access.actorOwner,
        isBitemporal,
      ],
      this.client,
    );
    if (!insertRes.rowCount) {
      throw new Conflict(`Object ${typeDef.apiName}:${newId} already exists with a different natural key`, {
        code: 'CONFLICT',
        retryable: false,
        details: { reason: 'UNIQUE_KEY_CONFLICT', objectType: typeDef.apiName, objectId: newId },
      });
    }

    await syncObjectUniqueKeys(
      this.db,
      this.model,
      this.model.projection,
      targetScope,
      [{ ref, properties: createProps }],
      this.client,
    );
    this.onObjectsCreated([ref]);
    return {
      action: 'created',
      changed: true,
      object: this.visible({ ref, revision: Number(insertRes.rows[0]!.revision), properties: createProps }),
      matchedKey,
    };
  }

  /**
   * Resolves identity by declared natural `uniqueKeys` and applies a datasource observation using
   * full source ingestion semantics (`source_values`, source timestamps, conflict policy, and
   * `edit_history` with `operation='source'`), NEVER setting `object_edits.created = true` so
   * subsequent datasource deletions and source reconciliation remain 100% effective.
   */
  async ingestByUniqueKey(
    rawInput: UpsertObjectInput,
    source = 'default',
    observedAt?: string,
  ): Promise<UpsertObjectResult> {
    const input = upsertObjectInputSchema.parse(rawInput);
    if (this.model.scenario) {
      throw new Conflict('Source ingestion is unavailable inside a scenario');
    }
    if (this.client === this.db.pool) {
      return this.db.waitForLocks(
        () =>
          this.db.objectScopedTransaction(
            client => new Objects(this.db, this.model, this.access, client, this.change).ingestByUniqueKey(input, source, observedAt),
            'ingestByUniqueKey',
          ),
        AbortSignal.timeout(30_000),
      );
    }

    const typeDef = this.model.object(input.type);
    this.writeType(typeDef.apiName);
    this.assertStoredFields({ type: typeDef.apiName, id: input.id ?? '__ingest__' }, input.properties);
    const targetScope = this.access.resolveWriteScope(this.model, typeDef.apiName, input.scope ?? this.owner);
    if (targetScope !== this.owner) {
      throw new PermissionDenied(`Source ingestion on ${typeDef.apiName} requires matching scope (${targetScope})`);
    }

    const selectedKeys = resolveSelectedUniqueKeys(this.model, typeDef.apiName, {
      ...(input.uniqueKeyName !== undefined ? { uniqueKeyName: input.uniqueKeyName } : {}),
      ...(input.uniqueKeyFields !== undefined ? { uniqueKeyFields: input.uniqueKeyFields } : {}),
    });
    const allDeclaredKeys = this.model.objectUniqueKeys(typeDef.apiName);

    const selectedEntries: ComputedUniqueKeyEntry[] = [];
    for (const key of selectedKeys) {
      const entry = computeUniqueKeyEntry(key, input.properties);
      if (entry) selectedEntries.push(entry);
    }
    if (!selectedEntries.length) {
      const expected = selectedKeys.map(k => `${k.name}(${k.fields.join(',')})`).join(' or ');
      throw new InvalidInput(`Natural-key source ingestion for ${typeDef.apiName} requires non-null values for uniqueKey ${expected}`, {
        code: 'INVALID_INPUT',
        retryable: false,
        details: { objectType: typeDef.apiName, uniqueKeys: selectedKeys.map(k => k.name) },
      });
    }

    const allIncomingEntries: ComputedUniqueKeyEntry[] = [];
    for (const key of allDeclaredKeys) {
      const entry = computeUniqueKeyEntry(key, input.properties);
      if (entry) allIncomingEntries.push(entry);
    }

    await this.prepareWrite(targetScope);
    this.db.recordTouchedScope(this.client, targetScope);
    await lockNaturalKeys(this.db, this.model.projection, targetScope, typeDef.apiName, allIncomingEntries, this.client);

    const target = await this.resolveAndLockNaturalKeyTarget(
      typeDef.apiName,
      targetScope,
      input.id,
      selectedEntries,
      allIncomingEntries,
    );

    const pkName = typeDef.primaryKey;
    const pkProp = typeDef.properties[pkName]!;
    const pkIsInteger = pkProp.schema.type === 'integer';
    const matchedKey = target.matchedKey;

    let ref: ObjectRef;
    let existingRevision = 0;
    let existingProps: Record<string, unknown> | null = null;
    if (target.found) {
      ref = target.ref;
      existingRevision = target.existingRevision;
      existingProps = target.existingProps;
    } else {
      const rawPk = input.properties[pkName];
      let newId: string;
      if (input.id !== undefined) {
        newId = input.id;
      } else if (typeof rawPk === 'number' && Number.isSafeInteger(rawPk)) {
        newId = String(rawPk);
      } else if (typeof rawPk === 'string' && rawPk.length > 0) {
        newId = rawPk;
      } else if (!pkIsInteger) {
        newId = randomUUID();
      } else {
        throw new InvalidInput(`Natural-key source ingestion for ${typeDef.apiName} requires integer primary key "${pkName}"`);
      }
      ref = { type: typeDef.apiName, id: newId };
      await this.lockObjects([ref], 'exclusive', targetScope);
      // Verify PK is not already occupied by another live object with a different natural key.
      const existingByPk = (
        await this.db.query<{ revision: string; properties: Record<string, unknown> }>(
          `SELECT revision::text AS revision, properties FROM ${this.db.schema}.objects
           WHERE projection = $1 AND owner = $2 AND type = $3 AND id = $4 FOR UPDATE`,
          [this.model.projection, targetScope, typeDef.apiName, newId],
          this.client,
        )
      ).rows[0];
      if (existingByPk) {
        throw new Conflict(`Object ${typeDef.apiName}:${newId} already exists with a different natural key`, {
          code: 'CONFLICT',
          retryable: false,
          details: { reason: 'UNIQUE_KEY_CONFLICT', objectType: typeDef.apiName, objectId: newId },
        });
      }
    }

    const pkTypedValue = pkIsInteger ? Number(ref.id) : ref.id;
    const incomingWithoutPk: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(input.properties)) {
      if (k === pkName) continue;
      incomingWithoutPk[k] = v;
    }
    const candidateProps = this.model.parseObject(ref, { ...incomingWithoutPk, [pkName]: pkTypedValue });
    this.access.sourceRow(this.model, typeDef.apiName, candidateProps);
    if (existingProps) {
      this.access.sourceRow(this.model, typeDef.apiName, existingProps);
    }

    const [resolvedSource] = await resolveSourceEdits(
      this,
      [{ ref, incoming: candidateProps, before: existingProps }],
      source,
      observedAt,
    );
    const finalValue = resolvedSource!.value;
    const isCurrent = resolvedSource!.current;

    if (finalValue) {
      this.access.sourceRow(this.model, typeDef.apiName, finalValue);
    }

    if (!isCurrent || finalValue === null) {
      if (existingProps) {
        return {
          action: 'noop',
          changed: false,
          object: this.visible({ ref, revision: existingRevision, properties: existingProps }),
          matchedKey,
        };
      }
      // User tombstone (object_edits.deleted = true) kept object deleted; return noop placeholder.
      return {
        action: 'noop',
        changed: false,
        object: { ref, revision: 0, properties: candidateProps },
        matchedKey,
      };
    }

    const unchanged = existingProps !== null && digest(existingProps) === digest(finalValue);
    if (unchanged && input.onUnchanged === 'noop') {
      return {
        action: 'noop',
        changed: false,
        object: this.visible({ ref, revision: existingRevision, properties: existingProps! }),
        matchedKey,
      };
    }

    // Lock & check any genuinely NEW unique keys in the final resolved object
    // (skipping keys already locked from incoming AND keys unchanged on existingProps to avoid lock-order inversion).
    const finalEntries = extractObjectUniqueKeyEntries(this.model, typeDef.apiName, finalValue);
    const existingDigestSet = new Set(
      existingProps
        ? extractObjectUniqueKeyEntries(this.model, typeDef.apiName, existingProps).map(e => `${e.keyName}\0${e.keyDigest}`)
        : [],
    );
    const incomingDigestSet = new Set(allIncomingEntries.map(e => `${e.keyName}\0${e.keyDigest}`));
    const extraEntries = finalEntries.filter(
      e => !incomingDigestSet.has(`${e.keyName}\0${e.keyDigest}`) && !existingDigestSet.has(`${e.keyName}\0${e.keyDigest}`),
    );
    if (extraEntries.length) {
      await lockNaturalKeys(this.db, this.model.projection, targetScope, typeDef.apiName, extraEntries, this.client);
    }

    let nextRevision: number;
    if (existingProps !== null) {
      const upd = await this.db.query<{ revision: string }>(
        `UPDATE ${this.db.schema}.objects
         SET properties = $4, revision = revision + 1
         WHERE projection = $1 AND owner = $2 AND type = $3 AND id = $5
         RETURNING revision::text AS revision`,
        [this.model.projection, targetScope, typeDef.apiName, finalValue, ref.id],
        this.client,
      );
      nextRevision = Number(upd.rows[0]!.revision);
    } else {
      const ins = await this.db.query<{ revision: string }>(
        `INSERT INTO ${this.db.schema}.objects(projection,owner,type,id,properties)
         VALUES ($1,$2,$3,$4,$5)
         RETURNING revision::text AS revision`,
        [this.model.projection, targetScope, typeDef.apiName, ref.id, finalValue],
        this.client,
      );
      nextRevision = Number(ins.rows[0]!.revision);
    }

    await syncObjectUniqueKeys(
      this.db,
      this.model,
      this.model.projection,
      targetScope,
      [{ ref, properties: finalValue }],
      this.client,
    );

    return {
      action: existingProps !== null ? 'updated' : 'created',
      changed: !unchanged,
      object: this.visible({ ref, revision: nextRevision, properties: finalValue }),
      matchedKey,
    };
  }

  /**
   * Batch natural-key upsert with optional atomic per-row quarantine (`quarantineInvalidRows: true`).
   * When `quarantineInvalidRows` is true, publication & owner write locks are acquired OUTSIDE
   * per-row savepoints so a rolled-back invalid row never releases locks or leaves `writeReady` stale.
   */
  async upsertBatch(
    items: readonly unknown[],
    options: UpsertBatchOptions = {},
  ): Promise<UpsertBatchResult> {
    if (!items.length) {
      return { items: [], succeeded: 0, created: 0, updated: 0, noop: 0, quarantined: 0, quarantinedRows: [] };
    }
    if (this.client === this.db.pool) {
      return this.db.waitForLocks(
        () =>
          this.db.transaction(client =>
            new Objects(this.db, this.model, this.access, client, this.change).upsertBatch(items, options),
          ),
        AbortSignal.timeout(30_000),
      );
    }

    const quarantine = options.quarantineInvalidRows ? new QuarantineService(this.db) : undefined;
    const sourceKind: QuarantineSourceKind = options.sourceKind ?? 'upsert';
    const sourceId = options.sourceId ?? this.change?.requestId ?? `upsert_batch:${randomUUID().slice(0, 12)}`;
    const results: UpsertObjectResult[] = [];
    const quarantinedRows: UnifiedQuarantinedRowRecord[] = [];
    let created = 0;
    let updated = 0;
    let noop = 0;

    // Pre-acquire publication + owner write locks OUTSIDE all per-row savepoints so rolling back
    // a malformed row can NEVER release locks acquired inside a savepoint while leaving writeReady cached.
    const targets = new Map<number, string>();
    if (quarantine) {
      const scopesToPrepare = new Set<string>([this.owner]);
      for (const [i, rawItem] of items.entries()) {
        const parsed = upsertObjectInputSchema.safeParse(rawItem);
        if (!parsed.success || !this.model.objects.has(parsed.data.type)) continue;
        const { type, scope } = parsed.data;
        this.access.read(this.model, type);
        try {
          const owner = this.access.resolveWriteScope(this.model, type, scope);
          scopesToPrepare.add(owner);
          targets.set(i, owner);
        } catch (error) {
          // Only an invalid explicit destination is a row error. Never fall back
          // to writing the object or its payload in a different tenant.
          if (!(error instanceof PermissionDenied) || scope === undefined) throw error;
        }
      }
      for (const scopeOwner of [...scopesToPrepare].sort()) {
        if (this.access.canWriteScope(scopeOwner, this.model.document.id)) {
          await this.prepareWrite(scopeOwner);
          this.db.recordTouchedScope(this.client, scopeOwner);
        }
      }
    }

    for (let i = 0; i < items.length; i++) {
      const rawItem = items[i];
      if (!quarantine) {
        const res = await this.upsertParsedObject(upsertObjectInputSchema.parse(rawItem));
        results.push(res);
        if (res.action === 'created') created++;
        else if (res.action === 'updated') updated++;
        else noop++;
        continue;
      }

      const parsed = upsertObjectInputSchema.safeParse(rawItem);
      const targetScope = targets.get(i);
      if (!parsed.success || !targetScope) {
        const knownType = parsed.success && this.model.objects.has(parsed.data.type);
        const reason = !parsed.success ? 'SCHEMA_VALIDATION_ERROR' : knownType ? 'INVALID_SCOPE' : 'UNKNOWN_OBJECT_TYPE';
        // The owner/type binding is incomplete. Persist only a positional diagnostic
        // under the caller's verified scope, never raw values, IDs or the supplied scope.
        quarantinedRows.push(await quarantine.record(this.access, this.model, {
          owner: this.owner, sourceKind, sourceId, datasource: options.datasource,
          rowLocator: `batch[${i}]`, rawPayload: {}, errorCode: reason,
          errorMessage: !parsed.success ? 'Malformed upsert row' : knownType ? 'Invalid write scope' : 'Unknown object type',
        }, this.client));
        continue;
      }
      const input = parsed.data;
      const sp = `upsert_row_${i}`;
      const readyBeforeRow = new Set(this.writeReady);
      await this.db.query(`SAVEPOINT ${sp}`, [], this.client);
      try {
        const res = await this.upsertParsedObject(input);
        await this.db.query(`RELEASE SAVEPOINT ${sp}`, [], this.client);
        results.push(res);
        if (res.action === 'created') created++;
        else if (res.action === 'updated') updated++;
        else noop++;
      } catch (error) {
        // Only deterministic row errors are safe to isolate. Propagate storage,
        // permission, concurrency, publication and unexpected failures atomically.
        if (!(error instanceof z.ZodError ||
            (error instanceof InvalidInput && !error.retryable) ||
            (error instanceof Conflict && !error.retryable && error.details?.reason === 'UNIQUE_KEY_CONFLICT'))) {
          throw error;
        }
        await this.db.query(`ROLLBACK TO SAVEPOINT ${sp}`, [], this.client);
        await this.db.query(`RELEASE SAVEPOINT ${sp}`, [], this.client);
        // Invalidate any writeReady scope that was newly cached inside the rolled-back savepoint.
        for (const cachedScope of [...this.writeReady]) {
          if (!readyBeforeRow.has(cachedScope)) this.writeReady.delete(cachedScope);
        }
        const classified = classifyQuarantineError(error);
        const objectType = input.type;
        const rawProps = input.properties;
        const rowKeyCandidate = [input.id, rawProps.externalId, rawProps.id, rawProps.email]
          .find((key): key is string => typeof key === 'string' && key.length > 0 && key.length <= 256) ?? null;

        const qRow = await quarantine.record(
          this.access,
          this.model,
          {
            owner: targetScope,
            tenantId: targetScope,
            sourceKind,
            sourceId,
            datasource: options.datasource ?? '',
            objectType,
            rowKey: rowKeyCandidate,
            rowLocator: `batch[${i}]${rowKeyCandidate ? `:${rowKeyCandidate}` : ''}`,
            rawPayload: rawProps,
            errorCode: classified.code,
            errorMessage: classified.message,
          },
          this.client,
        );
        quarantinedRows.push(qRow);
      }
    }

    return {
      items: results,
      succeeded: results.length,
      created,
      updated,
      noop,
      quarantined: quarantinedRows.length,
      quarantinedRows,
    };
  }
  private async journalCrossScopeLinkRemovals(
    crossRemoved: readonly {
      owner: string;
      type: string;
      from_type: string;
      from_id: string;
      to_type: string;
      to_id: string;
      from_scope: string | null;
      to_scope: string | null;
      properties: Record<string, unknown> | null;
    }[],
    source?: string,
  ) {
    const byOwner = new Map<string, typeof crossRemoved[number][]>();
    for (const row of crossRemoved) {
      const list = byOwner.get(row.owner) ?? [];
      list.push(row);
      byOwner.set(row.owner, list);
    }
    for (const [linkOwner, rows] of byOwner) {
      this.db.recordTouchedScope(this.client, linkOwner);
      const payload = rows.map(r => ({
        type: r.type,
        from_type: r.from_type,
        from_id: r.from_id,
        to_type: r.to_type,
        to_id: r.to_id,
        from_scope: r.from_scope,
        to_scope: r.to_scope,
      }));
      const values: unknown[] = [this.model.projection, linkOwner, JSON.stringify(payload)];
      await this.db.query(
        `WITH removed AS (
           SELECT type,from_type,from_id,to_type,to_id,from_scope,to_scope
           FROM jsonb_to_recordset($3::jsonb) AS r(type text,from_type text,from_id text,to_type text,to_id text,from_scope text,to_scope text)
         ) ${journalLinks(this.scopeGraph(linkOwner), 'unlink', 'removed', '$1', '$2', values, source)}`,
        values,
        this.client,
      );
    }
    this.onLinksRemoved(
      crossRemoved.map(row => ({
        owner: row.owner,
        edge: {
          type: row.type,
          from: { type: row.from_type, id: row.from_id },
          to: { type: row.to_type, id: row.to_id },
          ...(row.properties ? { properties: row.properties } : {}),
        },
        fromScope: row.from_scope,
        toScope: row.to_scope,
        properties: row.properties,
      })),
    );
  }
  async link(edge: LinkData) {
    return this.linkBatch([edge]);
  }
  private resolveLinkOwner(fromScope: string, toScope: string): string {
    const ontology = this.model.document.id;
    if (this.model.scenario) {
      const scenOwner = this.scenarioOwner;
      this.access.requireWriteScope(scenOwner, ontology);
      if (isSharedScopeOwner(scenOwner) && (isPrivateOwner(fromScope) || isPrivateOwner(toScope))) {
        throw new PermissionDenied('Shared Scenarios cannot link private owner-isolated objects');
      }
      const orgFrom = parseOrgScopeOwner(fromScope);
      const orgTo = parseOrgScopeOwner(toScope);
      if (orgFrom && orgTo && orgFrom !== orgTo) {
        throw new PermissionDenied('Cross-organization links between distinct organizations are not permitted');
      }
      return scenOwner;
    }
    if (isPrivateOwner(fromScope) || isPrivateOwner(toScope)) {
      const privateOwner = isPrivateOwner(fromScope) ? fromScope : toScope;
      if (isPrivateOwner(fromScope) && isPrivateOwner(toScope) && fromScope !== toScope) {
        throw new PermissionDenied('Cross-owner links between private objects are forbidden');
      }
      this.access.requireWriteScope(privateOwner, ontology);
      return privateOwner;
    }
    const orgFrom = parseOrgScopeOwner(fromScope);
    const orgTo = parseOrgScopeOwner(toScope);
    if (orgFrom && orgTo) {
      if (orgFrom !== orgTo) {
        throw new PermissionDenied('Cross-organization links between distinct organizations are not permitted');
      }
      this.access.requireWriteScope(fromScope, ontology);
      return fromScope;
    }
    if (orgFrom || orgTo) {
      const orgOwner = orgFrom ? fromScope : toScope;
      this.access.requireWriteScope(orgOwner, ontology);
      return orgOwner;
    }
    // Both endpoints in shared:public
    if (parseOrgScopeOwner(this.owner)) {
      this.access.requireWriteScope(this.owner, ontology);
      return this.owner;
    }
    this.access.requireWriteScope(SHARED_PUBLIC_SCOPE, ontology);
    return SHARED_PUBLIC_SCOPE;
  }
  private async verifyLinkEndpoints(
    edges: readonly LinkData[],
    deduplicateCapture = false,
  ): Promise<{ endpointScopes: Map<string, string>; scenarioAnchors: Map<string, ObjectData> }> {
    const endpointScopes = new Map<string, string>();
    const scenarioAnchors = new Map<string, ObjectData>();
    const ordered: ObjectRef[] = [];
    for (const edge of edges) {
      ordered.push(objectRefSchema.parse(edge.from), objectRefSchema.parse(edge.to));
    }
    const unique = [...new Map(ordered.map(ref => [digest(ref), ref])).values()];
    if (capturingDecisionReads()) {
      for (const ref of (deduplicateCapture ? unique : ordered)) {
        const loaded = await this.read(ref);
        if (ref.type === scenarioMetadataType) {
          const loadedOwner = String(loaded.properties.owner ?? this.owner);
          const anchorScope = isSharedScopeOwner(loadedOwner) && this.access.canWriteScope(loadedOwner, this.model.document.id) ? loadedOwner : this.owner;
          endpointScopes.set(digest(ref), anchorScope);
          scenarioAnchors.set(`${anchorScope}\0${ref.id}`, loaded);
        } else {
          const { rowOwner } = await this.storedWithOwner(ref);
          endpointScopes.set(digest(ref), rowOwner);
        }
      }
      return { endpointScopes, scenarioAnchors };
    }
    const prefetchable = unique.filter(ref =>
      this.model.objects.has(ref.type)
      && ref.type !== scenarioMetadataType
      && ref.type !== documentChunkType
      && !processLogTarget(this.model, ref.type)
      && !Object.values(this.model.object(ref.type).properties).some(property => property.derived)
      && !HotEditBuffer.for(this.client, this.model, this.owner, ref)
      && this.access.canRead(this.model, ref.type));
    const fetched = new Map<string, Record<string, unknown>>();
    for (const row of await this.scopedRowsByKey(prefetchable)) {
      if (!this.scopesForType(String(row.type)).includes(String(row.owner))) continue;
      fetched.set(digest({ type: String(row.type), id: String(row.id) }), row);
    }
    const prefetchedKeys = new Set(prefetchable.map(ref => digest(ref)));
    for (const ref of unique) {
      const key = digest(ref);
      if (!prefetchedKeys.has(key)) {
        const loaded = await this.read(ref);
        if (ref.type === scenarioMetadataType) {
          const loadedOwner = String(loaded.properties.owner ?? this.owner);
          const anchorScope = isSharedScopeOwner(loadedOwner) && this.access.canWriteScope(loadedOwner, this.model.document.id) ? loadedOwner : this.owner;
          endpointScopes.set(key, anchorScope);
          scenarioAnchors.set(`${anchorScope}\0${ref.id}`, loaded);
        } else {
          const { rowOwner } = await this.storedWithOwner(ref);
          endpointScopes.set(key, rowOwner);
        }
        continue;
      }
      this.access.read(this.model, ref.type);
      const row = fetched.get(key);
      if (!row) throw new NotFound('Object is unavailable');
      this.visible(this.row(row));
      endpointScopes.set(key, String(row.owner));
    }
    return { endpointScopes, scenarioAnchors };
  }
  private async verifyScopedEndpoint(
    ref: ObjectRef,
    requiredScope: string,
    scenarioAnchors: Map<string, ObjectData>,
  ): Promise<string> {
    const parsed = objectRefSchema.parse(ref);
    if (!this.scopesForType(parsed.type).includes(requiredScope)) {
      throw new NotFound('Object is unavailable');
    }
    const loaded = parsed.type === scenarioMetadataType
      ? await this.read(parsed)
      : await this.withAllowedScopes([requiredScope]).read(parsed);
    if (parsed.type === scenarioMetadataType) {
      scenarioAnchors.set(`${requiredScope}\0${parsed.id}`, loaded);
    }
    return requiredScope;
  }
  async linkBatch(
    edges: readonly LinkData[],
    scenarioMerge = false,
    replaceProperties = scenarioMerge,
    explicitEndpointScopes?: readonly ({ fromScope?: string | null; toScope?: string | null } | undefined)[],
  ): Promise<void> {
    if (!edges.length) return;
    if (this.client === this.db.pool) {
      if (scenarioMerge) throw new Conflict('Scenario link writes require a live Action transaction');
      return this.db.transaction(client => new Objects(this.db, this.model, this.access, client, this.change).linkBatch(edges, false, replaceProperties, explicitEndpointScopes));
    }
    const normalized = edges.map(edge => ({
      type: edge.type,
      from: objectRefSchema.parse(edge.from),
      to: objectRefSchema.parse(edge.to),
      ...(edge.properties !== undefined ? { properties: edge.properties } : {}),
    }));
    if (scenarioMerge) {
      if (this.model.scenario) throw new Conflict('Scenario link writes require the live Ontology');
      this.requireExclusive('Scenario link writes');
    }
    const explicitByIndex = new Map<number, { fromScope?: string; toScope?: string }>();
    const scenarioAnchors = new Map<string, ObjectData>();
    const unverifiedEdges: LinkData[] = [];
    if (explicitEndpointScopes?.length) {
      for (let i = 0; i < normalized.length; i++) {
        const edge = normalized[i]!;
        const spec = explicitEndpointScopes[i];
        const entry: { fromScope?: string; toScope?: string } = {};
        if (spec?.fromScope !== undefined) {
          entry.fromScope = await this.verifyScopedEndpoint(edge.from, spec.fromScope ?? this.owner, scenarioAnchors);
        }
        if (spec?.toScope !== undefined) {
          entry.toScope = await this.verifyScopedEndpoint(edge.to, spec.toScope ?? this.owner, scenarioAnchors);
        }
        if (entry.fromScope !== undefined || entry.toScope !== undefined) {
          explicitByIndex.set(i, entry);
        }
        if (entry.fromScope === undefined || entry.toScope === undefined) {
          unverifiedEdges.push(edge);
        }
      }
    } else {
      unverifiedEdges.push(...normalized);
    }
    const verified = unverifiedEdges.length
      ? await this.verifyLinkEndpoints(unverifiedEdges, scenarioMerge)
      : { endpointScopes: new Map<string, string>(), scenarioAnchors: new Map<string, ObjectData>() };
    const endpointScopes = verified.endpointScopes;
    for (const [k, v] of verified.scenarioAnchors) scenarioAnchors.set(k, v);
    const byOwner = new Map<string, Map<string, {
      edge: LinkData;
      row: {
        type: string; from_type: string; from_id: string; to_type: string; to_id: string;
        single_from: boolean; single_to: boolean; properties: Record<string, unknown> | null;
        from_scope: string | null; to_scope: string | null;
      };
    }>>();
    for (let i = 0; i < normalized.length; i++) {
      const edge = normalized[i]!;
      this.access.definition(this.model, 'link', edge.type); this.writeType(edge.from.type, true); this.writeType(edge.to.type, true);
      const definition = this.model.links.get(edge.type);
      if (!definition || edge.from.type !== definition.from.type || edge.to.type !== definition.to.type) throw new InvalidInput('Invalid link endpoints');
      this.access.useModelData(combineClassification(this.model.document.classification, definition.classification));
      const parsedProps = this.model.parseLinkProperties(edge.type, edge.properties);
      const explicit = explicitByIndex.get(i);
      const fromScope = explicit?.fromScope ?? endpointScopes.get(digest(edge.from)) ?? this.owner;
      const toScope = explicit?.toScope ?? endpointScopes.get(digest(edge.to)) ?? this.owner;
      const linkOwner = this.resolveLinkOwner(fromScope, toScope);
      if (this.constructor !== Objects && linkOwner !== this.owner) {
        throw new PermissionDenied(`Action link ${edge.type} requires scoped execution context (${linkOwner})`);
      }
      let uniqueEdges = byOwner.get(linkOwner);
      if (!uniqueEdges) {
        uniqueEdges = new Map();
        byOwner.set(linkOwner, uniqueEdges);
      }
      const identityKey = digest({ type: edge.type, from: edge.from, to: edge.to });
      const cleanEdge: LinkData = {
        type: edge.type,
        from: edge.from,
        to: edge.to,
        ...(parsedProps ? { properties: parsedProps } : {}),
      };
      const existing = uniqueEdges.get(identityKey);
      if (existing) {
        if (digest(existing.row.properties) !== digest(parsedProps ?? null)) {
          throw new Conflict('Duplicate link in batch carries conflicting properties');
        }
        continue;
      }
      uniqueEdges.set(identityKey, {
        edge: cleanEdge,
        row: {
          type: edge.type, from_type: edge.from.type, from_id: edge.from.id,
          to_type: edge.to.type, to_id: edge.to.id,
          single_from: definition.from.cardinality === 'one',
          single_to: definition.to.cardinality === 'one',
          properties: parsedProps ?? null,
          from_scope: fromScope === linkOwner ? null : fromScope,
          to_scope: toScope === linkOwner ? null : toScope,
        },
      });
    }
    for (const linkOwner of [...byOwner.keys()].sort()) {
      await this.prepareWrite(linkOwner);
      const ownerEdges = [...byOwner.get(linkOwner)!.values()];
      await this.lockObjects(ownerEdges.flatMap(({ edge }) => [edge.from, edge.to]), 'exclusive', linkOwner);
      this.db.recordTouchedScope(this.client, linkOwner);
    }
    if (this.model.scenario) {
      for (const [linkOwner, uniqueEdges] of byOwner) {
        const checkScopes = this.effectiveReadScopes;
        for (const { edge, row } of uniqueEdges.values()) {
          if (row.single_from || row.single_to) {
            const fromScope = row.from_scope ?? linkOwner;
            const toScope = row.to_scope ?? linkOwner;
            const values: unknown[] = [
              this.model.projection, checkScopes, edge.type,
              edge.from.type, edge.from.id, fromScope,
              edge.to.type, edge.to.id, toScope,
              row.single_from, row.single_to,
            ];
            const tables = this.viewTables(checkScopes, values, [], true, linkOwner);
            const { rows: [conflict] } = await this.db.query(`${tables.prefix}SELECT EXISTS(
              SELECT 1 FROM ${tables.links} l WHERE l.projection=$1 AND l.owner=ANY($2::text[]) AND l.type=$3
              AND (($10 AND (COALESCE(l.from_scope,l.owner),l.from_type,l.from_id)=($6,$4,$5)
                        AND (COALESCE(l.to_scope,l.owner),l.to_type,l.to_id)<>($9,$7,$8))
                OR ($11 AND (COALESCE(l.to_scope,l.owner),l.to_type,l.to_id)=($9,$7,$8)
                        AND (COALESCE(l.from_scope,l.owner),l.from_type,l.from_id)<>($6,$4,$5)))
            ) AS conflicting`, values, this.client);
            if (conflict?.conflicting) throw new Conflict('Link cardinality exceeded');
          }
          await stageLink(
            this.db,
            this.model,
            linkOwner,
            edge,
            false,
            this.client,
            this.change?.scenarioEdits,
            { fromScope: row.from_scope, toScope: row.to_scope },
          );
        }
      }
      return;
    }
    for (const [linkOwner, uniqueEdges] of byOwner) {
      for (const { edge, row } of uniqueEdges.values()) {
        if (row.single_from || row.single_to) {
          const fromScope = row.from_scope ?? linkOwner;
          const toScope = row.to_scope ?? linkOwner;
          const sharedFrom = row.single_from && isSharedScopeOwner(fromScope);
          const sharedTo = row.single_to && isSharedScopeOwner(toScope);
          if (sharedFrom || sharedTo) {
            const { rows: [conflict] } = await this.db.query<{ conflicting: boolean }>(
              `SELECT EXISTS(
                 SELECT 1 FROM ${this.db.schema}.links l
                 WHERE l.projection=$1 AND l.type=$2
                   AND NOT (l.owner=$3 AND l.from_type=$4 AND l.from_id=$5 AND l.to_type=$7 AND l.to_id=$8)
                   AND (($10 AND l.single_from AND l.from_owner=$6 AND l.from_type=$4 AND l.from_id=$5)
                     OR ($11 AND l.single_to AND l.to_owner=$9 AND l.to_type=$7 AND l.to_id=$8))
               ) AS conflicting`,
              [
                this.model.projection, edge.type, linkOwner,
                edge.from.type, edge.from.id, fromScope,
                edge.to.type, edge.to.id, toScope,
                sharedFrom, sharedTo,
              ],
              this.client,
            );
            if (conflict?.conflicting) throw new Conflict('Link cardinality exceeded');
          }
        }
      }
      for (const { edge, row } of uniqueEdges.values()) {
        for (const [endRef, endScope] of [
          [edge.from, row.from_scope ?? linkOwner],
          [edge.to, row.to_scope ?? linkOwner],
        ] as const) {
          if (endRef.type !== scenarioMetadataType) continue;
          const anchor = scenarioAnchors.get(`${endScope}\0${endRef.id}`);
          if (!anchor) continue;
          await this.db.query(
            `INSERT INTO ${this.db.schema}.objects(projection,owner,type,id,revision,properties)
             VALUES($1,$2,$3,$4,$5,$6)
             ON CONFLICT(projection,owner,type,id) DO NOTHING`,
            [this.model.projection, endScope, scenarioMetadataType, endRef.id, anchor.revision, anchor.properties],
            this.client,
          );
        }
      }
      const rows = [...uniqueEdges.values()].map(entry => entry.row);
      try {
        const scopedGraph = this.scopeGraph(linkOwner);
        const values: unknown[] = [linkOwner, JSON.stringify(rows), this.model.projection];
        const propExpr = replaceProperties ? 'excluded.properties' : `COALESCE(excluded.properties, ${this.db.schema}.links.properties)`;
        const inserted = await this.db.query<{
          type: string;
          from_type: string;
          from_id: string;
          to_type: string;
          to_id: string;
          from_scope: string | null;
          to_scope: string | null;
          after_properties: Record<string, unknown> | null;
          existed: boolean;
          before_properties: Record<string, unknown> | null;
        }>(`WITH existing AS (
            SELECT l.type,l.from_type,l.from_id,l.to_type,l.to_id,l.from_scope,l.to_scope,l.properties
            FROM ${this.db.schema}.links l
            JOIN jsonb_to_recordset($2::jsonb) AS i(type text,from_type text,from_id text,to_type text,to_id text)
              ON (l.type,l.from_type,l.from_id,l.to_type,l.to_id)=(i.type,i.from_type,i.from_id,i.to_type,i.to_id)
            WHERE l.projection=$3 AND l.owner=$1
          ), added AS (
            INSERT INTO ${this.db.schema}.links(owner,type,from_type,from_id,to_type,to_id,single_from,single_to,properties,from_scope,to_scope,projection)
            SELECT $1,type,from_type,from_id,to_type,to_id,single_from,single_to,properties,from_scope,to_scope,$3 FROM jsonb_to_recordset($2::jsonb)
            AS input(type text,from_type text,from_id text,to_type text,to_id text,single_from boolean,single_to boolean,properties jsonb,from_scope text,to_scope text)
            ON CONFLICT(projection,owner,type,from_type,from_id,to_type,to_id) DO UPDATE
              SET properties=${propExpr},
                  from_scope=excluded.from_scope,
                  to_scope=excluded.to_scope
              WHERE ${this.db.schema}.links.properties IS DISTINCT FROM ${propExpr}
                 OR ${this.db.schema}.links.from_scope IS DISTINCT FROM excluded.from_scope
                 OR ${this.db.schema}.links.to_scope IS DISTINCT FROM excluded.to_scope
            RETURNING type,from_type,from_id,to_type,to_id,from_scope,to_scope,properties
          ), journaled AS (
            ${journalLinks(scopedGraph, 'link', 'added', '$3', '$1', values)}
          )
          SELECT a.type,a.from_type,a.from_id,a.to_type,a.to_id,
                 CASE WHEN e.type IS NOT NULL THEN e.from_scope ELSE a.from_scope END AS from_scope,
                 CASE WHEN e.type IS NOT NULL THEN e.to_scope ELSE a.to_scope END AS to_scope,
                 a.properties AS after_properties,
                 (e.type IS NOT NULL) AS existed, e.properties AS before_properties
          FROM added a
          LEFT JOIN existing e
            ON (a.type,a.from_type,a.from_id,a.to_type,a.to_id)=(e.type,e.from_type,e.from_id,e.to_type,e.to_id)`, values, this.client);
        if (inserted.rows.length) {
          this.onLinksAdded(inserted.rows.map(row => ({
            owner: linkOwner,
            edge: {
              type: row.type,
              from: { type: row.from_type, id: row.from_id },
              to: { type: row.to_type, id: row.to_id },
            },
            fromScope: row.from_scope ?? null,
            toScope: row.to_scope ?? null,
            existed: Boolean(row.existed),
            beforeProperties: row.before_properties ?? null,
            afterProperties: row.after_properties ?? null,
          })));
        }
      } catch (error) {
        const databaseError = error as { code?: string; constraint?: string } | null;
        if (databaseError?.code === '23505' &&
          (databaseError.constraint === 'links_single_from'
            || databaseError.constraint === 'links_single_to'
            || databaseError.constraint === 'links_single_from_shared'
            || databaseError.constraint === 'links_single_to_shared'))
          throw new Conflict('Link cardinality exceeded');
        throw error;
      }
    }
  }
  async unlinkScenarioLinks(edges: readonly LinkData[]) {
    if (!edges.length) return;
    if (this.client === this.db.pool || this.model.scenario) throw new Conflict('Scenario link writes require a live Action transaction');
    this.requireExclusive('Scenario link writes');
    await this.prepareWrite(this.owner);
    this.db.recordTouchedScope(this.client, this.owner);
    for (const edge of edges) this.access.definition(this.model, 'link', edge.type);
    await this.verifyLinkEndpoints(edges, true);
    const rows = edges.map(edge => {
      this.writeType(edge.from.type,true); this.writeType(edge.to.type,true);
      const definition = this.model.links.get(edge.type);
      if (!definition || edge.from.type !== definition.from.type || edge.to.type !== definition.to.type) throw new InvalidInput('Invalid link endpoints');
      this.access.useModelData(combineClassification(this.model.document.classification, definition.classification));
      return { type: edge.type, from_type: edge.from.type, from_id: edge.from.id, to_type: edge.to.type, to_id: edge.to.id };
    });
    const values: unknown[] = [this.model.projection, this.owner, JSON.stringify(rows)];
    await this.db.query(`WITH removed AS (DELETE FROM ${this.db.schema}.links l
      USING jsonb_to_recordset($3::jsonb) AS r(type text,from_type text,from_id text,to_type text,to_id text)
      WHERE l.projection=$1 AND l.owner=$2 AND (l.type,l.from_type,l.from_id,l.to_type,l.to_id)=(r.type,r.from_type,r.from_id,r.to_type,r.to_id)
      RETURNING l.type,l.from_type,l.from_id,l.to_type,l.to_id,l.from_scope,l.to_scope) ${journalLinks(this,'unlink','removed','$1','$2',values)}`, values, this.client);
  }
  async unlink(
    edge: LinkData,
    explicitScopes?: { fromScope?: string | null; toScope?: string | null },
  ): Promise<void> {
    if (this.client === this.db.pool) return this.db.transaction(client => new Objects(this.db, this.model, this.access, client,this.change).unlink(edge, explicitScopes));
    this.access.definition(this.model, 'link', edge.type);
    const scenarioAnchors = new Map<string, ObjectData>();
    let fromScope: string | undefined;
    let toScope: string | undefined;
    if (explicitScopes?.fromScope !== undefined) {
      fromScope = await this.verifyScopedEndpoint(edge.from, explicitScopes.fromScope ?? this.owner, scenarioAnchors);
    }
    if (explicitScopes?.toScope !== undefined) {
      toScope = await this.verifyScopedEndpoint(edge.to, explicitScopes.toScope ?? this.owner, scenarioAnchors);
    }
    if (fromScope === undefined || toScope === undefined) {
      const { endpointScopes } = await this.verifyLinkEndpoints([edge]);
      fromScope ??= endpointScopes.get(digest(edge.from)) ?? this.owner;
      toScope ??= endpointScopes.get(digest(edge.to)) ?? this.owner;
    }
    this.writeType(edge.from.type,true); this.writeType(edge.to.type,true);
    const definition = this.model.links.get(edge.type);
    if (!definition || definition.from.type !== edge.from.type || definition.to.type !== edge.to.type) throw new InvalidInput('Invalid link endpoints');
    this.access.useModelData(combineClassification(this.model.document.classification, definition.classification));
    const linkOwner = this.resolveLinkOwner(fromScope, toScope);
    if (this.constructor !== Objects && linkOwner !== this.owner) {
      throw new PermissionDenied(`Action unlink ${edge.type} requires scoped execution context (${linkOwner})`);
    }
    await this.prepareWrite(linkOwner);
    await this.lockObjects([edge.from, edge.to], 'exclusive', linkOwner);
    this.db.recordTouchedScope(this.client, linkOwner);
    if (this.model.scenario) {
      return stageLink(this.db, this.model, linkOwner, edge, true, this.client, this.change?.scenarioEdits, {
        fromScope: fromScope === linkOwner ? null : fromScope,
        toScope: toScope === linkOwner ? null : toScope,
      });
    }
    const scopedGraph = this.scopeGraph(linkOwner);
    const values: unknown[] = [this.model.projection, linkOwner, edge.type, edge.from.type, edge.from.id, edge.to.type, edge.to.id];
    await this.db.query(`WITH removed AS (DELETE FROM ${this.db.schema}.links WHERE projection=$1 AND owner=$2 AND type=$3 AND from_type=$4 AND from_id=$5 AND to_type=$6 AND to_id=$7
      RETURNING type,from_type,from_id,to_type,to_id,from_scope,to_scope) ${journalLinks(scopedGraph,'unlink','removed','$1','$2',values)}`, values, this.client);
  }
  async remove(ref: ObjectRef, revision: number): Promise<void> {
    if (this.client === this.db.pool) return this.db.transaction(client => new Objects(this.db, this.model, this.access, client,this.change).remove(ref, revision));
    this.writeType(ref.type);
    const { object: old, rowOwner } = await this.storedWithOwner(ref);
    const targetOwner = this.model.scenario ? this.scenarioOwner : rowOwner;
    if (this.model.scenario && rowOwner !== targetOwner) {
      throw new Conflict(`Stage deletions of ${rowOwner} objects inside a Scenario owned by ${rowOwner}`);
    }
    if (this.constructor !== Objects && targetOwner !== this.owner) {
      throw new PermissionDenied(`Action delete on ${ref.type} requires scoped execution context (${targetOwner})`);
    }
    await this.prepareWrite(targetOwner);
    await this.lockObjects([ref], 'exclusive', targetOwner);
    this.db.recordTouchedScope(this.client, targetOwner);
    this.access.readRow(this.model,ref.type,old.properties);
    for (const field of Object.keys(old.properties)) if (!this.access.cell(this.model,ref.type,field,old.properties)) throw new PermissionDenied('Cannot delete an object with hidden properties');
    if (old.revision !== revision) throw new OptimisticLockConflict('Object revision changed');
    const edges = new Map<string, LinkData>();
    const deletionScopes = parseOrgScopeOwner(targetOwner)
      ? [targetOwner, SHARED_PUBLIC_SCOPE]
      : targetOwner === SHARED_PUBLIC_SCOPE
        ? [SHARED_PUBLIC_SCOPE]
        : this.effectiveReadScopes;
    const sameScopeGraph = this.withAllowedScopes(deletionScopes);
    for (const link of this.model.links.values()) {
      if (processLogTarget(this.model, link.from.type) || processLogTarget(this.model, link.to.type)) continue;
      if (!this.db.sandboxEnabled && [link.from.type, link.to.type].some(type => isSandboxResource(this.model, 'object', type))) continue;
      for (const side of ['from', 'to'] as const) if (link[side].type === ref.type) {
        for (const other of await sameScopeGraph.follow(ref, link[side].name)) {
          const edge = { type: link.apiName, from: side === 'from' ? ref : other.ref, to: side === 'to' ? ref : other.ref };
          edges.set(digest(edge), edge);
          if (edges.size > maxCompleteRelationships) throw new LimitExceededError('Unlink relationships in smaller groups before deleting this object', { details: { limit: maxCompleteRelationships } });
        }
      }
    }
    // Clean up any local links targeting revoked/expired OntologyScenario metadata before counting physical edges.
    if (!this.model.scenario && this.model.objects.has(scenarioMetadataType)) {
      const actor = this.access.actorOwner;
      const scopes = this.effectiveReadScopes;
      await this.db.query(
        `DELETE FROM ${this.db.schema}.links l
         WHERE l.projection=$1 AND l.owner=$2
           AND ((l.from_type=$3 AND l.from_id=$4 AND l.to_type='OntologyScenario'
                 AND NOT EXISTS (
                   SELECT 1 FROM ${this.db.schema}.scenarios sc
                   WHERE sc.id::text=l.to_id AND sc.release=$5 AND sc.kind='persisted' AND sc.expires_at>now()
                     AND (sc.owner=$6 OR sc.owner=ANY($7::text[]) OR ((sc.readers ? $6 OR sc.reviewers ? $6) AND (sc.owner NOT LIKE 'org:%' OR sc.owner=ANY($7::text[]))))
                 ))
             OR (l.to_type=$3 AND l.to_id=$4 AND l.from_type='OntologyScenario'
                 AND NOT EXISTS (
                   SELECT 1 FROM ${this.db.schema}.scenarios sc
                   WHERE sc.id::text=l.from_id AND sc.release=$5 AND sc.kind='persisted' AND sc.expires_at>now()
                     AND (sc.owner=$6 OR sc.owner=ANY($7::text[]) OR ((sc.readers ? $6 OR sc.reviewers ? $6) AND (sc.owner NOT LIKE 'org:%' OR sc.owner=ANY($7::text[]))))
                 )))`,
        [this.model.projection, targetOwner, ref.type, ref.id, this.model.release, actor, scopes],
        this.client,
      );
    }
    // Compare exact authorized edge tuples against physical edges in targetOwner's scope without leaking hidden endpoints.
    const allowedEdgeRows = [...edges.values()].map(edge => ({
      type: edge.type,
      from_type: edge.from.type,
      from_id: edge.from.id,
      to_type: edge.to.type,
      to_id: edge.to.id,
    }));
    const values: unknown[] = [this.model.projection, targetOwner, ref.type, ref.id, JSON.stringify(allowedEdgeRows)];
    const tables = this.viewTables([targetOwner], values, [], true, targetOwner);
    const { rows: [incident] } = await this.db.query(`${tables.prefix}SELECT EXISTS(
      SELECT 1 FROM ${tables.links} l WHERE l.projection=$1 AND l.owner=$2
      AND ((COALESCE(l.from_scope,l.owner)=$2 AND l.from_type=$3 AND l.from_id=$4)
        OR (COALESCE(l.to_scope,l.owner)=$2 AND l.to_type=$3 AND l.to_id=$4))
      AND NOT EXISTS (
        SELECT 1 FROM jsonb_to_recordset($5::jsonb) AS a(type text,from_type text,from_id text,to_type text,to_id text)
        WHERE (l.type,l.from_type,l.from_id,l.to_type,l.to_id)=(a.type,a.from_type,a.from_id,a.to_type,a.to_id)
      )
    ) AS hidden`, values, this.client);
    if (incident?.hidden) throw new PermissionDenied('Cannot delete an object with inaccessible relationships');
    const priorRestriction = this.scopeRestriction;
    this.scopeRestriction = deletionScopes;
    try {
      for (const edge of edges.values()) await this.unlink(edge);
    } finally {
      this.scopeRestriction = priorRestriction;
    }
    if (this.model.scenario) return stageObject(this.db, this.model, targetOwner, ref, revision + 1, null, this.client, [], { op: 'delete', journal: this.change?.scenarioEdits });
    // Explicitly delete & journal cross-scope links referencing this object before deleting it, so link_history,
    // change_commits, Kernel invalidation, and ActionJournal stay consistent instead of silent ON DELETE CASCADE.
    const { rows: crossRemoved } = await this.db.query<{
      owner: string; type: string; from_type: string; from_id: string; to_type: string; to_id: string;
      from_scope: string | null; to_scope: string | null; properties: Record<string, unknown> | null;
    }>(
      `DELETE FROM ${this.db.schema}.links l
       WHERE l.projection=$1 AND l.owner<>$2
         AND ((l.from_owner=$2 AND l.from_type=$3 AND l.from_id=$4)
           OR (l.to_owner=$2 AND l.to_type=$3 AND l.to_id=$4))
       RETURNING l.owner,l.type,l.from_type,l.from_id,l.to_type,l.to_id,l.from_scope,l.to_scope,l.properties`,
      [this.model.projection, targetOwner, ref.type, ref.id],
      this.client,
    );
    if (crossRemoved.length) {
      await this.journalCrossScopeLinkRemovals(crossRemoved);
    }
    await this.db.query(`DELETE FROM ${this.db.schema}.objects WHERE projection=$1 AND owner=$2 AND type=$3 AND id=$4 AND revision=$5`, [this.model.projection, targetOwner, ref.type, ref.id, revision], this.client);
    await recordObjectEdit(this.scopeGraph(targetOwner),ref,old.properties,null,undefined,'delete');
  }
}
