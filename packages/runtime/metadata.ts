import { checkPendingReservationContracts } from './resource-reservations.js';
import { requireReleaseEvaluation, type ReleaseCheck } from './release-evaluation.js';
import type { RequiredComponentBinding, RequiredPolicySpec } from './candidate-bundles.js';
import { versionProblem } from '../ontology/function-versions.js';
import { actionParametersCompatible } from '../ontology/action-compatibility.js';
import { schemaSubset } from '../ontology/schema-compatibility.js';
import { foundryEnv } from '../core/env-compat.js';
import {
  copyEditState,
  resolveObjectState,
  type EditState,
  type ResolvedSourcePolicy,
  type SourceBaseline,
} from './edit-history.js';
import {
  copySemanticIndexes,
  moveSemanticIndexesInPlace,
  retireSemanticIndex,
  semanticFingerprint,
  syncSemanticIndexesIncremental,
  validateSemanticIndexes,
} from './semantic-publication.js';
import { migrateProjectionState } from './projection-migration.js';
import { isClockRun } from './due-clock.js';
import { checkSavedObjectSets } from './object-set-compatibility.js';
import { advanceReviewedDwellQueue, type ReviewedDwellContinuity } from './reviewed-dwell.js';
import { checkWorkflowDependencies } from './workflow-compatibility.js';
import { webhookApprovalCapability } from './action-webhooks.js';
import { createHash, randomUUID } from 'node:crypto';
import { digest, Conflict, NotFound, SolutionActivationConflict } from '../core/identity.js';
import { Ontology, validator } from '../ontology/model.js';
import type { FunctionDependencies, ObjectRef } from '../ontology/schema.js';
import { Database, type Sql } from './database.js';
import { defaultKernels } from './kernel/registry.js';
import { resolveRuntimeId } from './runtime-id.js';
import { Access } from './access.js';
import { syncObjectUniqueKeys } from './unique-keys.js';
import { processLogTarget } from '../ontology/process-definition.js';
import { processTriggerSchema } from './process-automation.js';
import { machineryStateContract } from './machinery-state.js';

export interface BindingManifest {
  functions: Record<string, string>;
  sources: Record<string, string>;
  webhooks?: Record<string, string>;
}
export interface Bindings {
  describe(model: Ontology): BindingManifest;
  /** Checks what `describe` cannot check offline, such as the components of component Functions, before a release is prepared. */
  checkRelease?(model: Ontology): Promise<void>;
  evaluateRelease?(model: Ontology): { policy: string; checks: ReleaseCheck[] };
}
const compiledReleases = new WeakMap<PublishedOntology, PublishedOntology>();
export class PublishedOntology extends Ontology {
  constructor(
    body: unknown,
    readonly release: string,
    readonly projection: string,
    readonly runtimeId: string,
    readonly bindings: BindingManifest,
    readonly scenario?: string,
    readonly evaluation?: { base: string; client: Sql },
  ) {
    super(body, { published: true });
  }
  /** The same compiled release seen through a Scenario or a candidate evaluation, without compiling it again. */
  scoped(scenario: string | undefined, evaluation: PublishedOntology['evaluation']): PublishedOntology {
    const compiled = compiledReleases.get(this) ?? this;
    const view = Object.create(compiled, {
      scenario: { value: scenario, enumerable: true },
      evaluation: { value: evaluation, enumerable: true },
    }) as PublishedOntology;
    compiledReleases.set(view, compiled);
    return view;
  }
}
export type ProjectionTransform = (ref: ObjectRef, properties: Record<string, unknown>) => Record<string, unknown>;

export interface PrepareOptions {
  /** Force staging into an isolated candidate projection even when schema changes are additive. */
  stageCandidate?: boolean;
  /** Optional explicit list of ObjectType API names affected by `transform` (untouched types bulk-copy in SQL). */
  affectedTypes?: readonly string[];
  /** Optional PostgreSQL role with catalog/BYPASSRLS privileges to assume via `SET LOCAL ROLE` inside tx. */
  catalogRole?: string;
  /** Optional open transaction client to execute prepare atomically inside an outer transaction. */
  client?: Sql;
}

export interface PruneProjectionsResult {
  prunedProjections: string[];
  objectsDeleted: number;
  linksDeleted: number;
}

const TRANSFORM_REGISTRY_KEY = Symbol.for('mdn.foundry.projectionTransforms');
const globalTransforms: Map<string, ProjectionTransform> =
  ((globalThis as Record<symbol, unknown>)[TRANSFORM_REGISTRY_KEY] as Map<string, ProjectionTransform> | undefined) ??
  (((globalThis as Record<symbol, unknown>)[TRANSFORM_REGISTRY_KEY] = new Map<string, ProjectionTransform>()) as Map<
    string,
    ProjectionTransform
  >);
export function getRegisteredTransform(transformId: string | null | undefined): ProjectionTransform | undefined {
  return transformId ? globalTransforms.get(transformId) : undefined;
}

const DEFAULT_FINGERPRINT_PAGE_SIZE = 1000;
const DEFAULT_PROJECTION_COPY_PAGE_SIZE = 500;

interface CatalogRlsState {
  restricted: boolean;
  currentOwner: string | null;
}

async function inspectCatalogRls(db: Database, client: Sql, catalogRole?: string): Promise<CatalogRlsState> {
  const role = catalogRole ?? foundryEnv('CATALOG_ROLE');
  if (role && /^[A-Za-z_][A-Za-z0-9_]*$/.test(role) && client !== db.pool && client !== db.queryPool) {
    const member = (
      await db.query<{ allowed: boolean }>(`SELECT pg_has_role(current_user, $1, 'MEMBER') AS allowed`, [role], client)
    ).rows[0]?.allowed;
    if (member) {
      await db.query(`SET LOCAL ROLE "${role}"`, [], client);
    }
  }
  const row = (
    await db.query<{ rls_active: boolean; has_restrictive: boolean; current_owner: string | null }>(
      `SELECT
         coalesce(row_security_active(to_regclass($1)), false) AS rls_active,
         EXISTS (
           SELECT 1 FROM pg_policy p WHERE p.polrelid = to_regclass($1) AND NOT p.polpermissive
         ) AS has_restrictive,
         nullif(current_setting('eigos.owner', true), '') AS current_owner`,
      [`${db.schema}.objects`],
      client,
    )
  ).rows[0];
  return {
    restricted: Boolean(row?.rls_active && row?.has_restrictive),
    currentOwner: row?.current_owner ?? null,
  };
}

async function ensurePgOwnerContext(db: Database, client: Sql, owner: string) {
  if (!owner) return;
  if (db.ownerIsolation) {
    await db.setOwner(client, owner);
  } else {
    await db.query(`SELECT set_config('eigos.owner', $1, true)`, [owner], client);
  }
}

async function withPgOwnerContext<T>(
  db: Database,
  client: Sql,
  owner: string,
  operation: () => Promise<T>,
): Promise<T> {
  if (db.ownerIsolation) {
    return db.withTransactionOwner(client, owner, operation);
  }
  const prior =
    (
      await db.query<{ owner: string }>(
        `SELECT coalesce(current_setting('eigos.owner', true), '') AS owner`,
        [],
        client,
      )
    ).rows[0]?.owner ?? '';
  if (owner === prior) return operation();
  await db.query(`SELECT set_config('eigos.owner', $1, true)`, [owner], client);
  try {
    return await operation();
  } finally {
    await db.query(`SELECT set_config('eigos.owner', $1, true)`, [prior], client).catch(() => {});
  }
}

async function collectKnownOwnersWithStatus(
  db: Database,
  client: Sql,
  fallbackOwner: string,
): Promise<{ owners: string[]; readableCatalogTables: number }> {
  const owners = new Set<string>([fallbackOwner, 'shared:public'].filter(Boolean));
  const candidates: [string, string][] = [
    [`${db.schema}.accounts`, `SELECT owner FROM ${db.schema}.accounts`],
    [`${db.schema}.resource_grants`, `SELECT DISTINCT subject AS owner FROM ${db.schema}.resource_grants WHERE subject NOT LIKE 'group:%'`],
    [`${db.schema}.organizations`, `SELECT 'org:' || id AS owner FROM ${db.schema}.organizations`],
    [`${db.schema}.organization_members`, `SELECT DISTINCT member_owner AS owner FROM ${db.schema}.organization_members`],
    [`${db.schema}.workflows`, `SELECT DISTINCT owner FROM ${db.schema}.workflows`],
    [`${db.schema}.object_rules`, `SELECT DISTINCT owner FROM ${db.schema}.object_rules`],
    [`${db.schema}.workflow_runs`, `SELECT DISTINCT owner FROM ${db.schema}.workflow_runs`],
    [`${db.schema}.tasks`, `SELECT DISTINCT owner FROM ${db.schema}.tasks`],
    [`${db.schema}.scenarios`, `SELECT DISTINCT owner FROM ${db.schema}.scenarios`],
    [`${db.schema}.semantic_index_cursors`, `SELECT DISTINCT owner FROM ${db.schema}.semantic_index_cursors`],
  ];
  let readableCatalogTables = 0;
  for (const [table, sql] of candidates) {
    const canRead = (
      await db.query<{ ok: boolean }>(
        `SELECT to_regclass($1) IS NOT NULL AND has_table_privilege(current_user, to_regclass($1), 'SELECT') AS ok`,
        [table],
        client,
      )
    ).rows[0]?.ok;
    if (!canRead) continue;
    readableCatalogTables++;
    for (const row of (await db.query<{ owner: string }>(sql, [], client)).rows) {
      if (row.owner) owners.add(row.owner);
    }
  }
  return { owners: [...owners].sort(), readableCatalogTables };
}

async function collectKnownSemanticOwners(db: Database, client: Sql, fallbackOwner: string): Promise<string[]> {
  return (await collectKnownOwnersWithStatus(db, client, fallbackOwner)).owners;
}

async function assertCatalogUnrestricted(db: Database, client: Sql, operation: string, catalogRole?: string) {
  const rls = await inspectCatalogRls(db, client, catalogRole);
  if (rls.restricted) {
    throw new Conflict(
      `${operation} cannot run under restrictive owner RLS (current owner: ${rls.currentOwner ?? 'NULL'}) without a catalog/admin role; use an in-place compatible release or connect with a catalog/admin database role`,
    );
  }
}

/**
 * Determines whether `candidate` is a purely additive / compatible schema evolution over `baseline`
 * that can safely reuse `baseline.projection` in-place with zero row cloning.
 */
export function canReuseProjectionInPlace(
  baseline: PublishedOntology,
  candidate: Ontology,
  transform?: ProjectionTransform,
  forceStage = false,
): boolean {
  if (transform || forceStage) return false;
  for (const [typeName, oldObj] of baseline.objects) {
    if (typeName === 'OntologyScenario') continue;
    const nextObj = candidate.objects.get(typeName);
    if (!nextObj) return false;
    if (oldObj.primaryKey !== nextObj.primaryKey) return false;
    if (digest(baseline.objectUniqueKeys(typeName)) !== digest(candidate.objectUniqueKeys(typeName))) return false;
    for (const [propName, oldProp] of Object.entries(oldObj.properties)) {
      if (oldProp.derived) continue;
      const nextProp = nextObj.properties[propName];
      if (!nextProp || nextProp.derived) return false;
      if (!oldProp.required && nextProp.required) return false;
      if (!schemaSubset(oldProp.schema, nextProp.schema)) return false;
    }
    for (const [propName, nextProp] of Object.entries(nextObj.properties)) {
      if (nextProp.derived || Object.hasOwn(oldObj.properties, propName)) continue;
      if (nextProp.required) return false;
    }
  }
  for (const [linkName, oldLink] of baseline.links) {
    const nextLink = candidate.links.get(linkName);
    if (!nextLink) return false;
    if (oldLink.from.type !== nextLink.from.type || oldLink.to.type !== nextLink.to.type) return false;
    if (
      oldLink.from.cardinality !== nextLink.from.cardinality ||
      oldLink.to.cardinality !== nextLink.to.cardinality
    ) {
      return false;
    }
    const oldLinkProps = oldLink.properties ?? {};
    const nextLinkProps = nextLink.properties ?? {};
    for (const [propName, oldProp] of Object.entries(oldLinkProps)) {
      const nextProp = nextLinkProps[propName];
      if (!nextProp) return false;
      if (!oldProp.required && nextProp.required) return false;
      if (!schemaSubset(oldProp.schema, nextProp.schema)) return false;
    }
    for (const [propName, nextProp] of Object.entries(nextLinkProps)) {
      if (Object.hasOwn(oldLinkProps, propName)) continue;
      if (nextProp.required) return false;
    }
  }
  if (digest(machineryStateContract(baseline)) !== digest(machineryStateContract(candidate))) {
    return false;
  }
  return true;
}

function isUntouchedObjectType(
  baseline: PublishedOntology,
  candidate: Ontology,
  typeName: string,
  affectedSet?: ReadonlySet<string>,
): boolean {
  if (affectedSet && affectedSet.has(typeName)) return false;
  const oldObj = baseline.objects.get(typeName);
  const nextObj = candidate.objects.get(typeName);
  if (!oldObj || !nextObj || oldObj.primaryKey !== nextObj.primaryKey) return false;
  if (digest(baseline.objectUniqueKeys(typeName)) !== digest(candidate.objectUniqueKeys(typeName))) return false;
  for (const [propName, oldProp] of Object.entries(oldObj.properties)) {
    if (oldProp.derived) continue;
    const nextProp = nextObj.properties[propName];
    if (!nextProp || nextProp.derived) return false;
    if (!oldProp.required && nextProp.required) return false;
    if (!schemaSubset(oldProp.schema, nextProp.schema)) return false;
  }
  for (const [propName, nextProp] of Object.entries(nextObj.properties)) {
    if (nextProp.derived || Object.hasOwn(oldObj.properties, propName)) continue;
    if (nextProp.required) return false;
  }
  if (
    digest(machineryStateContract(baseline)[typeName] ?? null) !==
    digest(machineryStateContract(candidate)[typeName] ?? null)
  ) {
    return false;
  }
  return true;
}

function isActionContinuationCompatible(
  previous: PublishedOntology,
  next: PublishedOntology,
  actionName: string,
  storedInput?: Record<string, unknown>,
  readFunction?: string,
): boolean {
  if (!previous.actions.has(actionName) || !next.actions.has(actionName)) return false;
  const oldAction = previous.action(actionName);
  const newAction = next.action(actionName);
  const oldProps = (oldAction.parameters.properties as Record<string, unknown> | undefined) ?? {};
  const identityMapping = Object.fromEntries(Object.keys(oldProps).map(k => [k, k]));
  if (!actionParametersCompatible(oldAction.parameters, newAction.parameters, identityMapping)) {
    return false;
  }
  if (storedInput !== undefined && !validator(newAction.parameters).safeParse(storedInput).success) {
    return false;
  }
  const execShape = (a: typeof oldAction) => ({
    objectParameters: a.objectParameters,
    submissionCriteria: a.submissionCriteria,
    rules: a.rules,
    result: a.result,
    function: a.function,
    effects: a.effects,
  });
  if (digest(execShape(oldAction)) !== digest(execShape(newAction))) return false;
  const objectTypes: string[] = [];
  const interfaceTypes: string[] = [];
  for (const paramType of Object.values(oldAction.objectParameters)) {
    if (previous.interfaces.has(paramType)) interfaceTypes.push(paramType);
    else objectTypes.push(paramType);
  }
  if (previous.objects.has('ActionConfirmation')) objectTypes.push('ActionConfirmation');
  const functions = [
    oldAction.function,
    ...oldAction.submissionCriteria.map(c => c.function),
    readFunction,
  ].filter((fn): fn is string => Boolean(fn));
  try {
    checkWorkflowDependencies(previous, next, { objectTypes, interfaceTypes, functions }, new Set());
    return true;
  } catch {
    return false;
  }
}

function stripDerivedTransform(model: Ontology, transform: ProjectionTransform): ProjectionTransform {
  return (ref, properties) => {
    const value = transform(ref, properties);
    if (!value || typeof value !== 'object' || Array.isArray(value)) return value;
    const fields = model.object(ref.type).properties;
    return Object.fromEntries(
      Object.entries(value).filter(([name]) => !fields[name]?.derived),
    );
  };
}

async function hashOrderedTable(
  db: Database,
  client: Sql,
  table: string,
  filterColumn: string,
  filterValue: string | null,
  keyColumns: readonly string[],
  rowExpression: string,
  pageSize = DEFAULT_FINGERPRINT_PAGE_SIZE,
): Promise<{ digest: string; count: number }> {
  const hash = createHash('sha256');
  if (filterValue === null) return { digest: hash.digest('hex'), count: 0 };
  const limit = Math.max(1, Math.trunc(pageSize));
  const keyList = keyColumns.join(',');
  const cursorColumns = keyColumns.map(col => `${col}::text`).join(',');
  const cursorParams = keyColumns.map((_, i) => `$${i + 3}`).join(',');
  let cursor: string[] | null = null;
  let count = 0;
  for (;;) {
    const query: string = cursor
      ? `SELECT ARRAY[${cursorColumns}] AS row_cursor, encode(sha256(convert_to(${rowExpression}, 'UTF8')), 'hex') AS row_hash
         FROM ${db.schema}.${table}
         WHERE ${filterColumn}=$1 AND (${keyList}) > (${cursorParams})
         ORDER BY ${keyList} LIMIT $2`
      : `SELECT ARRAY[${cursorColumns}] AS row_cursor, encode(sha256(convert_to(${rowExpression}, 'UTF8')), 'hex') AS row_hash
         FROM ${db.schema}.${table}
         WHERE ${filterColumn}=$1
         ORDER BY ${keyList} LIMIT $2`;
    const params: unknown[] = cursor ? [filterValue, limit, ...cursor] : [filterValue, limit];
    const rows = (await db.query<{row_hash: string; row_cursor: string[]}>(query, params, client)).rows;
    if (!rows.length) break;
    count += rows.length;
    for (const row of rows) {
      hash.update(row.row_hash!);
      hash.update('\n');
    }
    if (rows.length < limit) break;
    cursor = rows.at(-1)!.row_cursor;
  }
  return { digest: hash.digest('hex'), count };
}

type Override = { value: unknown; at: string };
type Overrides = Record<string, Override>;
interface SourceRow extends SourceBaseline {
  observed_at: Date | number;
}

async function migrateProjectionIdentities(
  db: Database,
  from: string,
  to: string,
  model: Ontology,
  transform: ProjectionTransform,
  identities: readonly { owner: string; type: string; id: string }[],
  client: Sql,
) {
  for (const identity of identities) {
    if (!model.objects.has(identity.type) || identity.type === 'OntologyScenario') continue;
    const ref: ObjectRef = { type: identity.type, id: identity.id };
    const key = [to, identity.owner, ref.type, ref.id];
    const fields = model.object(ref.type).properties;
    const storedField = (name: string) => Boolean(fields[name] && !fields[name]!.derived);
    const apply = (properties: Record<string, unknown>) => {
      const value = transform(ref, structuredClone(properties));
      if (!value || typeof value !== 'object' || Array.isArray(value)) {
        throw new Conflict('Projection transformation must return object properties');
      }
      return Object.fromEntries(Object.entries(value).filter(([name]) => storedField(name)));
    };
    const sourceRows = (
      await db.query(
        `SELECT source,properties,observed_at FROM ${db.schema}.source_values
         WHERE projection=$1 AND owner=$2 AND type=$3 AND id=$4 ORDER BY observed_at,source`,
        key,
        client,
      )
    ).rows as SourceRow[];
    const editRow = (
      await db.query(
        `SELECT overrides,deleted,created FROM ${db.schema}.object_edits
         WHERE projection=$1 AND owner=$2 AND type=$3 AND id=$4`,
        key,
        client,
      )
    ).rows[0] as EditState | undefined;
    const edits: EditState = editRow ?? { overrides: {}, deleted: false, created: false };
    const target = (
      await db.query(
        `SELECT properties FROM ${db.schema}.objects WHERE projection=$1 AND owner=$2 AND type=$3 AND id=$4`,
        key,
        client,
      )
    ).rows[0]?.properties as Record<string, unknown> | undefined;
    const sourceObject = (
      await db.query(
        `SELECT properties FROM ${db.schema}.objects WHERE projection=$1 AND owner=$2 AND type=$3 AND id=$4`,
        [from, ...key.slice(1)],
        client,
      )
    ).rows[0]?.properties as Record<string, unknown> | undefined;
    const policyRow = (
      await db.query(
        `SELECT policy,property_policies,source_priorities FROM ${db.schema}.edit_policies WHERE ontology=$1 AND type=$2`,
        [model.document.id, ref.type],
        client,
      )
    ).rows[0];
    const policyConfig: ResolvedSourcePolicy = {
      policy: (policyRow?.policy ?? 'user_wins') as ResolvedSourcePolicy['policy'],
      propertyPolicies: (policyRow?.property_policies ?? {}) as Record<string, ResolvedSourcePolicy['policy']>,
      sourcePriorities: (policyRow?.source_priorities ?? {}) as Record<string, string[]>,
    };
    const migratedSources = sourceRows.map(source => ({
      ...source,
      properties: source.properties && apply(source.properties),
    }));
    const migratedOverrides: Overrides = {};
    const baseline =
      resolveObjectState(
        sourceRows,
        { overrides: {}, deleted: false, created: edits.created },
        { policy: 'user_wins', sourcePriorities: policyConfig.sourcePriorities },
      ).value ?? {};
    const allEdits = {
      ...baseline,
      ...Object.fromEntries(Object.entries(edits.overrides).map(([name, edit]) => [name, edit.value])),
    };
    const transformedEdits = Object.keys(edits.overrides).length ? apply(allEdits) : {};
    for (const [name, edit] of Object.entries(edits.overrides)) {
      if (storedField(name) && Object.hasOwn(transformedEdits, name)) {
        migratedOverrides[name] = { value: transformedEdits[name], at: edit.at };
      }
      const without = { ...allEdits };
      if (Object.hasOwn(baseline, name)) without[name] = baseline[name];
      else delete without[name];
      if (edits.created && !Object.hasOwn(baseline, name)) continue;
      const transformedWithout = apply(without);
      for (const [mappedName, value] of Object.entries(transformedEdits)) {
        if (digest({ value }) === digest({ value: transformedWithout[mappedName] })) continue;
        const previous = migratedOverrides[mappedName];
        if (!previous || Date.parse(previous.at) < Date.parse(edit.at)) {
          migratedOverrides[mappedName] = { value, at: edit.at };
        }
      }
      if (!storedField(name) && digest(transformedWithout) === digest(transformedEdits)) {
        throw new Conflict(
          'Projection transformation cannot infer the target of an explicit edit; provide a compatible state migration',
        );
      }
    }
    if (edits.created && Object.keys(edits.overrides).length) {
      const creationTime = Object.values(edits.overrides)
        .map(edit => edit.at)
        .sort((left, right) => Date.parse(left) - Date.parse(right))[0]!;
      for (const [name, value] of Object.entries(transformedEdits)) {
        migratedOverrides[name] ??= { value, at: creationTime };
      }
    }
    if (!sourceRows.length && !editRow && sourceObject && target) {
      migratedSources.push({ source: '__legacy__', properties: target, observed_at: -Infinity });
    }
    const migratedEdits = { ...edits, overrides: migratedOverrides };
    const resolved = resolveObjectState(migratedSources, migratedEdits, policyConfig).value;
    if (digest(resolved) !== digest(target ?? null)) {
      throw new Conflict('Transformed source and edit state does not reconstruct the candidate object');
    }
    for (const source of migratedSources) {
      const at = source.observed_at === -Infinity ? '-infinity' : source.observed_at;
      await db.query(
        `INSERT INTO ${db.schema}.source_values(projection,owner,type,id,source,properties,observed_at) VALUES($1,$2,$3,$4,$5,$6,$7)
         ON CONFLICT(projection,owner,type,id,source) DO UPDATE SET properties=excluded.properties`,
        [...key, source.source, source.properties, at],
        client,
      );
    }
    if (editRow) {
      await db.query(
        `UPDATE ${db.schema}.object_edits SET overrides=$5 WHERE projection=$1 AND owner=$2 AND type=$3 AND id=$4`,
        [...key, migratedOverrides],
        client,
      );
    }
  }
}

// One cursor keeps a single snapshot even when prepare borrows a READ COMMITTED transaction.
// Fetch small batches so the client never has to compile the whole history between database calls.
async function forEachPublishedDefinition(
  db: Database, client: Sql, ontology: string, check: (previous: Ontology) => void,
) {
  const cursor = 'publication_history_' + randomUUID().replaceAll('-', '');
  // Sort before expanding jsonb into text. The digest only groups likely repeats, never proves equality.
  await db.query(
    `DECLARE ${cursor} NO SCROLL CURSOR FOR
     SELECT history.body::text AS body FROM (
       SELECT body FROM ${db.schema}.releases
       WHERE body->>'id'=$1 AND state IN ('active','retired')
       ORDER BY definition_digest, digest
     ) history`,
    [ontology], client,
  );
  const close = () => db.query(`CLOSE ${cursor}`, [], client);
  try {
    let lastBody: string | undefined;
    for (;;) {
      const { rows } = await db.query<{ body: string }>(`FETCH FORWARD 2 FROM ${cursor}`, [], client);
      for (const { body } of rows) {
        if (body === lastBody) continue;
        check(new Ontology(JSON.parse(body), { published: true }));
        lastBody = body;
      }
      if (rows.length < 2) break;
    }
  } catch (error) {
    // An aborted transaction can reject CLOSE. Preserve the original query or validation error.
    await close().catch(() => {});
    throw error;
  }
  await close();
}

const solutionEvaluationInputs = ['objects', 'links', 'source_values', 'object_edits', 'edit_policies', 'object_sets',
  'scenario_evaluation_suites', 'semantic_indexes', 'semantic_vectors', 'time_series_points', 'edit_history',
  'link_history', 'change_commits', 'change_journal', 'security_epoch', 'bundle_evaluation_policy', 'release_evaluation_policy',
  'candidate_bundles', 'candidate_bundle_evaluations'] as const;

export class Metadata {
  private readonly models = new Map<string, PublishedOntology>();
  private readonly transforms = new Map<string, ProjectionTransform>();
  private readonly syncWatermarks = new Map<string, { commitSeq: bigint; affectedTypes?: ReadonlySet<string> }>();
  private readonly inPlaceBaselines = new Map<string, { objects: number; links: number; commitSeq: bigint }>();

  constructor(
    private readonly db: Database,
    readonly ontologyId = 'Eigos',
    private readonly catalogDb?: Database,
  ) {}

  private get adminDb(): Database {
    return this.catalogDb ?? this.db;
  }

  /** Keep the catalog switch and the installation receipt on one connection. Tenant work
   * runs with the tenant connection's SQL role, including when publication uses a separate admin pool. */
  async publicationTransaction<T>(
    tenantDb: Database, actor: string,
    run: (tx: Sql, asCatalog: <R>(operation: () => Promise<R>) => Promise<R>) => Promise<T>,
    prepareSnapshot = false,
  ): Promise<T> {
    const catalog = this.adminDb;
    const identity = (db: Database, client?: Sql) => db.query<{ role: string; storage: string }>(
      `SELECT current_user AS role, id::text AS storage FROM ${db.schema}.storage_identity WHERE singleton`, [], client,
    ).then(result => result.rows[0]!);
    const tenant = tenantDb === catalog ? undefined : await identity(tenantDb);
    const execute = () => catalog.withOwner(actor, () => catalog.transaction(async tx => {
      // Candidate projection copies and fingerprints need one stable input snapshot.
      if (prepareSnapshot) await catalog.query('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE', [], tx);
      const initial = await identity(catalog, tx);
      if (tenant && (tenantDb.schema !== catalog.schema || tenant.storage !== initial.storage)) {
        throw new Conflict('Solution resources and publication must use the same installation database');
      }
      const role = tenant?.role ?? initial.role;
      const setRole = (value: string) => catalog.query("SELECT set_config('role',$1,true)", [value], tx);
      if (role !== initial.role) await setRole(role);
      return tenantDb.withTransactionOwner(tx, actor, async () => {
        // The same lock also guards direct Metadata.activate on the target Ontology.
        await tenantDb.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))',
          [tenantDb.lockKey('publication', this.ontologyId)], tx);
        return run(tx, async operation => {
          if (role !== initial.role) await setRole(initial.role);
          const result = await operation();
          // Metadata may have assumed EIGOS_CATALOG_ROLE even on a shared pool.
          if (role !== initial.role || foundryEnv('CATALOG_ROLE')) await setRole(role);
          return result;
        });
      });
    }));
    for (let attempt = 0; ; attempt++) {
      try { return await execute(); }
      catch (error) {
        if (!prepareSnapshot || (error as { code?: string }).code !== '40001' || attempt >= 2) throw error;
      }
    }
  }

  private async fingerprintWithCounts(
    projection: string,
    client: Sql = this.adminDb.pool,
    ontology?: string,
    pageSize = DEFAULT_FINGERPRINT_PAGE_SIZE,
  ): Promise<{ fingerprint: string; objects: number; links: number }> {
    await assertCatalogUnrestricted(this.adminDb, client, 'Metadata.fingerprint');
    const objects = await hashOrderedTable(
      this.adminDb, client, 'objects', 'projection', projection,
      ['owner', 'type', 'id'], 'row(owner,type,id,revision,properties)::text', pageSize,
    );
    const links = await hashOrderedTable(
      this.adminDb, client, 'links', 'projection', projection,
      ['owner', 'type', 'from_type', 'from_id', 'to_type', 'to_id'],
      'row(owner,type,from_type,from_id,to_type,to_id,single_from,single_to,properties,from_scope,to_scope)::text', pageSize,
    );
    const sources = await hashOrderedTable(
      this.adminDb, client, 'source_values', 'projection', projection,
      ['owner', 'type', 'id', 'source'], 'row(owner,type,id,source,properties,observed_at)::text', pageSize,
    );
    const edits = await hashOrderedTable(
      this.adminDb, client, 'object_edits', 'projection', projection,
      ['owner', 'type', 'id'], 'row(owner,type,id,overrides,deleted,created)::text', pageSize,
    );
    const policies = await hashOrderedTable(
      this.adminDb, client, 'edit_policies', 'ontology', ontology ?? null,
      ['ontology', 'type'], 'row(ontology,type,policy,property_policies,source_priorities)::text', pageSize,
    );
    return {
      fingerprint: digest({
        row: { objects: objects.digest, links: links.digest },
        edits: { sources: sources.digest, edits: edits.digest, policies: policies.digest },
        semantic: await semanticFingerprint(this.adminDb, projection, client, pageSize),
      }),
      objects: objects.count,
      links: links.count,
    };
  }

  async fingerprint(
    projection: string,
    client: Sql = this.adminDb.pool,
    ontology?: string,
    pageSize = DEFAULT_FINGERPRINT_PAGE_SIZE,
  ): Promise<string> {
    return (await this.fingerprintWithCounts(projection, client, ontology, pageSize)).fingerprint;
  }

  /** The guarded path compares the entire evaluated projection, including phantoms from predicates and traversals. */
  async solutionEvaluationBasis(live: PublishedOntology, candidate: PublishedOntology, scopes: readonly string[], client: Sql) {
    const db = this.adminDb;
    const { rows: [role] } = await db.query<{ name: string }>('SELECT current_user AS name', [], client);
    try {
      await this.requireSolutionEvaluationCatalog(client);
      const projections = [];
      for (const projection of new Set([live.projection, candidate.projection])) {
        projections.push([projection, await this.fingerprint(projection, client, candidate.document.id),
          (await hashOrderedTable(db, client, 'time_series_points', 'projection', projection,
            ['owner', 'sync', 'series_id', 'ts'], 'time_series_points::text')).digest]);
      }
      const sets = await hashOrderedTable(db, client, 'object_sets', 'ontology', candidate.document.id, ['id'], 'object_sets::text');
      const history = [];
      for (const owner of [...new Set(scopes)].sort()) {
        history.push(await hashOrderedTable(db, client, 'edit_history', 'owner', owner, ['sequence'], 'edit_history::text'));
        history.push(await hashOrderedTable(db, client, 'link_history', 'owner', owner, ['sequence'], 'link_history::text'));
        history.push(await hashOrderedTable(db, client, 'change_commits', 'owner', owner, ['commit_seq'], 'change_commits::text'));
      }
      const { rows: [policy] } = await db.query(`SELECT
        (SELECT epoch::text FROM ${db.schema}.security_epoch WHERE singleton) AS security,
        (SELECT legacy_end::text FROM ${db.schema}.change_journal WHERE singleton) AS journal,
        (SELECT to_jsonb(b) FROM ${db.schema}.bundle_evaluation_policy b WHERE ontology=$1) AS bundle,
        (SELECT to_jsonb(r) FROM ${db.schema}.release_evaluation_policy r WHERE ontology=$1) AS release`,
        [candidate.document.id], client);
      return digest({ live: live.release, candidate: candidate.release, projections, sets, history, policy });
    } finally {
      if (foundryEnv('CATALOG_ROLE')) await db.query("SELECT set_config('role',$1,true)", [role!.name], client);
    }
  }

  async requireSolutionEvaluationCatalog(client: Sql) {
    const db = this.adminDb;
    await assertCatalogUnrestricted(db, client, 'Solution evaluation');
    const { rows: [capability] } = await db.query<{ permitted: boolean }>(
      `SELECT bool_and(to_regclass(name) IS NOT NULL AND NOT row_security_active(to_regclass(name))
        AND has_table_privilege(current_user,to_regclass(name),'SELECT')
        AND has_table_privilege(current_user,to_regclass(name),'UPDATE,DELETE,TRUNCATE')) AS permitted
       FROM unnest($1::text[]) AS required(name)`,
      [solutionEvaluationInputs.map(table => `${db.schema}.${table}`)], client,
    );
    if (!capability?.permitted) throw new Conflict('Solution evaluation requires an unrestricted catalog with publication lock privileges');
  }

  /** Called after the publication advisory lock. NOWAIT avoids inverting a concurrent writer's lock order. */
  async fenceSolutionEvaluation(client: Sql) {
    const db = this.adminDb;
    await this.requireSolutionEvaluationCatalog(client);
    await db.query(`LOCK TABLE ${solutionEvaluationInputs.map(table => `${db.schema}.${table}`).join(',')}
      IN SHARE ROW EXCLUSIVE MODE NOWAIT`, [], client);
  }

  private async currentCommitWatermark(db: Database, client: Sql): Promise<bigint> {
    const row = (
      await db.query<{ seq: string }>(`SELECT coalesce(max(commit_seq), 0)::text AS seq FROM ${db.schema}.change_commits`, [], client)
    ).rows[0];
    return BigInt(row?.seq ?? '0');
  }

  /** Lock the catalog pointer under the transaction's publication lock and configured catalog role. */
  async lockSolutionPublication(client: Sql) {
    await inspectCatalogRls(this.adminDb, client);
    // A concurrent pointer update also invalidates an older serializable snapshot.
    await this.db.query(`SELECT release FROM ${this.db.schema}.ontology WHERE id=$1 FOR UPDATE`, [this.ontologyId], client);
    return this.active(this.ontologyId, client);
  }

  /** Check a newly staged rollback against the live data under the exclusive publication lock. */
  async requireLosslessRollback(live: PublishedOntology, target: PublishedOntology, client: Sql) {
    if (live.projection === target.projection) throw new Conflict('Rollback requires an independently staged projection');
    const db = this.adminDb;
    await assertCatalogUnrestricted(db, client, 'Solution rollback');
    const before = await this.fingerprint(live.projection, client);
    const after = await this.fingerprint(target.projection, client);
    if (before !== after) throw new SolutionActivationConflict('SOLUTION_ROLLBACK_DATA_CONFLICT', 'Rollback would change or hide live projection data');

    // Staging copies source rows and overrides verbatim, including keys the old model cannot expose.
    const fields = Object.fromEntries([...target.objects].map(([type, def]) =>
      [type, Object.keys(def.properties).filter(key => !def.properties[key]!.derived)]));
    const hidden = await db.query(
      `SELECT 1 FROM (
         SELECT type, properties AS fields FROM ${db.schema}.source_values WHERE projection=$1
         UNION ALL
         SELECT type, overrides AS fields FROM ${db.schema}.object_edits WHERE projection=$1
       ) edits
       WHERE NOT ($2::jsonb ? type)
          OR EXISTS (SELECT 1 FROM jsonb_object_keys(edits.fields) AS key WHERE NOT (($2::jsonb -> type) ? key))
       LIMIT 1`, [live.projection, JSON.stringify(fields)], client,
    );
    if (hidden.rowCount) throw new SolutionActivationConflict('SOLUTION_ROLLBACK_DATA_CONFLICT', 'Rollback would hide live source or override fields');
  }

  private async validateEditState(
    db: Database,
    model: PublishedOntology | Ontology,
    projection: string,
    client: Sql,
    pageSize = DEFAULT_PROJECTION_COPY_PAGE_SIZE,
    onlyIdentities?: readonly { owner: string; type: string; id: string }[],
    rls?: { restricted: boolean; fallbackOwner?: string },
  ) {
    const limit = Math.max(1, Math.trunc(pageSize));
    const propertyValidators = new Map<string, ReturnType<typeof validator>>();
    const validate = (type: string, values: Record<string, unknown>) => {
      if (!model.objects.has(type) || type === 'OntologyScenario') return;
      const definition = model.object(type);
      for (const [name, value] of Object.entries(values)) {
        const property = definition.properties[name];
        if (!property || property.derived) continue;
        const key = `${type}\0${name}`;
        let check = propertyValidators.get(key);
        if (!check) {
          check = validator(property.schema);
          propertyValidators.set(key, check);
        }
        try {
          check.parse(value);
        } catch {
          throw new Conflict('Candidate edit or source state needs migration for ' + type + '.' + name);
        }
      }
    };

    const scanAll = async (ownerFilter?: string) => {
      let sourceCursor: [string, string, string, string] | null = null;
      for (;;) {
        const rows: { owner: string; type: string; id: string; source: string; properties: Record<string, unknown> }[] = (
          await db.query<{
            owner: string; type: string; id: string; source: string; properties: Record<string, unknown>;
          }>(
            ownerFilter !== undefined
              ? sourceCursor
                ? `SELECT owner,type,id,source,properties FROM ${db.schema}.source_values
                   WHERE projection=$1 AND owner=$3 AND properties IS NOT NULL AND (owner,type,id,source)>($4,$5,$6,$7)
                   ORDER BY owner,type,id,source LIMIT $2`
                : `SELECT owner,type,id,source,properties FROM ${db.schema}.source_values
                   WHERE projection=$1 AND owner=$3 AND properties IS NOT NULL
                   ORDER BY owner,type,id,source LIMIT $2`
              : sourceCursor
                ? `SELECT owner,type,id,source,properties FROM ${db.schema}.source_values
                   WHERE projection=$1 AND properties IS NOT NULL AND (owner,type,id,source)>($3,$4,$5,$6)
                   ORDER BY owner,type,id,source LIMIT $2`
                : `SELECT owner,type,id,source,properties FROM ${db.schema}.source_values
                   WHERE projection=$1 AND properties IS NOT NULL
                   ORDER BY owner,type,id,source LIMIT $2`,
            ownerFilter !== undefined
              ? (sourceCursor ? [projection, limit, ownerFilter, ...sourceCursor] : [projection, limit, ownerFilter])
              : (sourceCursor ? [projection, limit, ...sourceCursor] : [projection, limit]),
            client,
          )
        ).rows;
        if (!rows.length) break;
        for (const row of rows) validate(row.type, row.properties);
        if (rows.length < limit) break;
        const last = rows.at(-1)!;
        sourceCursor = [last.owner, last.type, last.id, last.source];
      }
      let editCursor: [string, string, string] | null = null;
      for (;;) {
        const rows: { owner: string; type: string; id: string; overrides: Record<string, { value: unknown }> }[] = (
          await db.query<{
            owner: string; type: string; id: string; overrides: Record<string, { value: unknown }>;
          }>(
            ownerFilter !== undefined
              ? editCursor
                ? `SELECT owner,type,id,overrides FROM ${db.schema}.object_edits
                   WHERE projection=$1 AND owner=$3 AND (owner,type,id)>($4,$5,$6)
                   ORDER BY owner,type,id LIMIT $2`
                : `SELECT owner,type,id,overrides FROM ${db.schema}.object_edits
                   WHERE projection=$1 AND owner=$3
                   ORDER BY owner,type,id LIMIT $2`
              : editCursor
                ? `SELECT owner,type,id,overrides FROM ${db.schema}.object_edits
                   WHERE projection=$1 AND (owner,type,id)>($3,$4,$5)
                   ORDER BY owner,type,id LIMIT $2`
                : `SELECT owner,type,id,overrides FROM ${db.schema}.object_edits
                   WHERE projection=$1
                   ORDER BY owner,type,id LIMIT $2`,
            ownerFilter !== undefined
              ? (editCursor ? [projection, limit, ownerFilter, ...editCursor] : [projection, limit, ownerFilter])
              : (editCursor ? [projection, limit, ...editCursor] : [projection, limit]),
            client,
          )
        ).rows;
        if (!rows.length) break;
        for (const row of rows) {
          const values: Record<string, unknown> = {};
          for (const [name, edit] of Object.entries(row.overrides)) values[name] = edit.value;
          validate(row.type, values);
        }
        if (rows.length < limit) break;
        const last = rows.at(-1)!;
        editCursor = [last.owner, last.type, last.id];
      }
    };

    if (onlyIdentities) {
      if (!onlyIdentities.length) return;
      const keysJson = JSON.stringify(onlyIdentities);
      const sourceRows = (
        await db.query<{ type: string; properties: Record<string, unknown> }>(
          `SELECT s.type, s.properties
           FROM ${db.schema}.source_values s
           JOIN jsonb_to_recordset($2::jsonb) AS k(owner text, type text, id text)
             ON s.owner=k.owner AND s.type=k.type AND s.id=k.id
           WHERE s.projection=$1 AND s.properties IS NOT NULL`,
          [projection, keysJson],
          client,
        )
      ).rows;
      for (const row of sourceRows) validate(row.type, row.properties);

      const editRows = (
        await db.query<{ type: string; overrides: Record<string, { value: unknown }> }>(
          `SELECT e.type, e.overrides
           FROM ${db.schema}.object_edits e
           JOIN jsonb_to_recordset($2::jsonb) AS k(owner text, type text, id text)
             ON e.owner=k.owner AND e.type=k.type AND e.id=k.id
           WHERE e.projection=$1`,
          [projection, keysJson],
          client,
        )
      ).rows;
      for (const row of editRows) {
        const values: Record<string, unknown> = {};
        for (const [name, edit] of Object.entries(row.overrides)) values[name] = edit.value;
        validate(row.type, values);
      }
      return;
    }

    if (rls?.restricted) {
      const { owners, readableCatalogTables } = await collectKnownOwnersWithStatus(
        db,
        client,
        rls.fallbackOwner ?? '',
      );
      if (readableCatalogTables === 0) {
        throw new Conflict(
          'Validating candidate edit state under restrictive owner RLS requires SELECT access to owner catalog tables or a catalog/admin database role',
        );
      }
      for (const owner of owners) {
        await withPgOwnerContext(db, client, owner, () => scanAll(owner));
      }
      return;
    }

    await scanAll();
  }

  async prepare(
    input: unknown,
    bindings: Bindings,
    access: Access,
    transform?: ProjectionTransform,
    permissionTarget?: string,
    options?: PrepareOptions,
    transaction?: Sql,
  ): Promise<PublishedOntology> {
    const model = new Ontology(input);
    const txClient = transaction ?? options?.client;
    await access.refresh(txClient);
    access.require(model.document.id, 'edit_definition', permissionTarget ?? model.document.id);
    const manifest = bindings.describe(model);
    await bindings.checkRelease?.(model);
    const transformId = transform ? randomUUID() : null;
    const targetDb = txClient ? this.db : this.adminDb;

    let release = '';
    const runPrepare = async (client: Sql) => {
      if (!txClient) {
        await targetDb.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
      }
      const rls = await inspectCatalogRls(targetDb, client, options?.catalogRole);
      const current = (
        await targetDb.query<{ digest: string; projection: string | null }>(
          `SELECT r.digest,r.projection FROM ${targetDb.schema}.ontology o JOIN ${targetDb.schema}.releases r ON r.digest=o.release WHERE o.id=$1`,
          [model.document.id],
          client,
        )
      ).rows[0];

      let baseline: PublishedOntology | undefined;
      if (current) {
        const released = new Set<string>();
        await forEachPublishedDefinition(targetDb, client, model.document.id, previous => {
          for (const fn of previous.resolvedDocument.functionTypes) {
            released.add(JSON.stringify([fn.apiName, fn.version ?? null]));
          }
          for (const value of model.resourceDocument.valueTypes ?? []) {
            const old = previous.resourceDocument.valueTypes?.find(
              item => item.apiName === value.apiName && item.version === value.version,
            );
            if (old && digest(old.schema) !== digest(value.schema)) {
              throw new Conflict('Value Type constraints require a new version');
            }
          }
          // Palantir: versions of a Function are immutable once released, so a changed component Function needs a new version.
          for (const fn of model.resolvedDocument.functionTypes) {
            const old = previous.resolvedDocument.functionTypes.find(
              item => item.apiName === fn.apiName && item.version === fn.version,
            );
            if (old && (old.implementation || fn.implementation) && digest(old) !== digest(fn)) {
              throw new Conflict(`Function versions are immutable: release ${fn.apiName} as a new version`);
            }
          }
        });
        baseline = await this.get(current.digest, client);
        for (const fn of model.resolvedDocument.functionTypes) {
          const old = baseline.resolvedDocument.functionTypes.find(item => item.apiName === fn.apiName);
          if (!old || (!old.implementation && !fn.implementation) || released.has(JSON.stringify([fn.apiName, fn.version ?? null]))) {
            continue;
          }
          const problem = versionProblem(old, fn);
          if (problem) throw new Conflict(problem);
        }
      }

      if (rls.restricted && !rls.currentOwner && access.actorOwner) {
        await ensurePgOwnerContext(targetDb, client, access.actorOwner);
      }

      if (current && !current.projection) throw new Conflict('Upgrade the existing data before preparing a release');
      if (current?.projection && baseline) {
        await checkSavedObjectSets(targetDb, client, baseline, model);
      }

      const inPlace = Boolean(
        current?.projection &&
          baseline &&
          canReuseProjectionInPlace(baseline, model, transform, options?.stageCandidate === true),
      );

      if (!inPlace && current && rls.restricted) {
        throw new Conflict(
          `Candidate projection staging cannot run under restrictive owner RLS (current owner: ${rls.currentOwner ?? 'NULL'}) without a catalog/admin role; use an in-place compatible release or connect with a catalog/admin database role`,
        );
      }

      const projection = inPlace ? current!.projection! : randomUUID();
      const runtimeId = targetDb.ontologyRuntimeIds.get(model.document.id) ?? resolveRuntimeId(this.db, model.document.id);
      // Include prepared_from in release digest when sharing `projection` in-place so repeated compatible
      // re-releases of the same definition shape produce distinct immutable release records.
      release = digest(
        inPlace && current
          ? { definition: model.digest, runtime: runtimeId, manifest, projection, preparedFrom: current.digest }
          : { definition: model.digest, runtime: runtimeId, manifest, projection },
      );
      if (
        (current && release === current.digest) ||
        (await targetDb.query(`SELECT 1 FROM ${targetDb.schema}.releases WHERE digest=$1 LIMIT 1`, [release], client)).rowCount
      ) {
        release = digest({ definition: model.digest, runtime: runtimeId, manifest, projection, nonce: randomUUID() });
      }

      if (inPlace && current && baseline) {
        await validateSemanticIndexes(targetDb, current.digest, model, manifest, client);
        await this.validateEditState(
          targetDb,
          model,
          projection,
          client,
          DEFAULT_PROJECTION_COPY_PAGE_SIZE,
          undefined,
          { restricted: rls.restricted, fallbackOwner: rls.currentOwner ?? access.actorOwner },
        );
        let sourceFp: string;
        let projFp: string;
        if (rls.restricted) {
          sourceFp = digest({ inPlaceRls: true, projection, ontology: model.document.id, base: current.digest });
          projFp = digest({ inPlaceRls: true, projection, definition: model.digest });
          const commitSeq = await this.currentCommitWatermark(targetDb, client);
          this.inPlaceBaselines.set(release, { objects: 0, links: 0, commitSeq });
        } else {
          const counted = await this.fingerprintWithCounts(
            projection,
            client,
            model.document.id,
            DEFAULT_PROJECTION_COPY_PAGE_SIZE,
          );
          sourceFp = counted.fingerprint;
          projFp = await this.fingerprint(projection, client, undefined, DEFAULT_PROJECTION_COPY_PAGE_SIZE);
          const commitSeq = await this.currentCommitWatermark(targetDb, client);
          this.inPlaceBaselines.set(release, { objects: counted.objects, links: counted.links, commitSeq });
        }
        const hasProjectionMachineryContract = Boolean(
          (
            await targetDb.query(
              `SELECT 1 FROM ${targetDb.schema}.releases WHERE coalesce(projection,digest)=$1 AND machinery_states IS NOT NULL LIMIT 1`,
              [projection],
              client,
            )
          ).rowCount,
        );
        await targetDb.query(
          `INSERT INTO ${targetDb.schema}.releases(digest,body,definition_digest,projection,runtime_id,bindings,state,prepared_from,source_fingerprint,projection_fingerprint,transform_id,machinery_states)
           VALUES($1,$2,$3,$4,$5,$6,'prepared',$7,$8,$9,$10,$11)`,
          [
            release,
            model.document,
            model.digest,
            projection,
            runtimeId,
            manifest,
            current.digest,
            sourceFp,
            projFp,
            null,
            hasProjectionMachineryContract ? null : machineryStateContract(model),
          ],
          client,
        );
        if (targetDb === this.db) await access.refresh(client);
        else await access.refresh();
        return;
      }

      const sourceFp = current?.projection
        ? await this.fingerprint(current.projection, client, model.document.id)
        : null;
      const persistedAffectedTypes = options?.affectedTypes
        ? [...new Set(options.affectedTypes)].sort()
        : null;

      await targetDb.query(
        `INSERT INTO ${targetDb.schema}.releases(digest,body,definition_digest,projection,runtime_id,bindings,state,prepared_from,source_fingerprint,transform_id,machinery_states,affected_types)
         VALUES($1,$2,$3,$4,$5,$6,'prepared',$7,$8,$9,$10,$11)`,
        [
          release,
          model.document,
          model.digest,
          projection,
          runtimeId,
          manifest,
          current?.digest ?? null,
          sourceFp,
          transformId,
          machineryStateContract(model),
          persistedAffectedTypes ? JSON.stringify(persistedAffectedTypes) : null,
        ],
        client,
      );

      if (current?.projection && baseline) {
        const pageSize = DEFAULT_PROJECTION_COPY_PAGE_SIZE;
        const allObjectTypes = [...model.objects.keys()].filter(type => type !== 'OntologyScenario');
        const affectedSet = options?.affectedTypes ? new Set(options.affectedTypes) : undefined;
        const untouchedTypes =
          !transform || affectedSet
            ? allObjectTypes.filter(type => isUntouchedObjectType(baseline!, model, type, affectedSet))
            : [];
        const transformedTypes = allObjectTypes.filter(type => !untouchedTypes.includes(type));

        if (untouchedTypes.length) {
          await targetDb.query(
            `INSERT INTO ${targetDb.schema}.objects(projection,owner,type,id,revision,properties)
             SELECT $1,owner,type,id,revision,properties
             FROM ${targetDb.schema}.objects
             WHERE projection=$2 AND type=ANY($3::text[])`,
            [projection, current.projection, untouchedTypes],
            client,
          );
          const untouchedWithKeys = untouchedTypes.filter(type => model.objectUniqueKeys(type).length > 0);
          if (untouchedWithKeys.length) {
            await targetDb.query(
              `INSERT INTO ${targetDb.schema}.object_unique_keys(projection,owner,type,key_name,key_digest,object_id,key_values)
               SELECT $1,owner,type,key_name,key_digest,object_id,key_values
               FROM ${targetDb.schema}.object_unique_keys
               WHERE projection=$2 AND type=ANY($3::text[])
               ON CONFLICT(projection,owner,type,key_name,key_digest) DO NOTHING`,
              [projection, current.projection, untouchedWithKeys],
              client,
            );
          }
        }

        if (transformedTypes.length) {
          let objectCursor: [string, string, string] | null = null;
          for (;;) {
            const batch: {
              owner: string;
              type: string;
              id: string;
              revision: string | number;
              properties: Record<string, unknown>;
            }[] = (
              await targetDb.query<{
                owner: string;
                type: string;
                id: string;
                revision: string | number;
                properties: Record<string, unknown>;
              }>(
                objectCursor
                  ? `SELECT owner,type,id,revision,properties FROM ${targetDb.schema}.objects
                     WHERE projection=$1 AND type=ANY($2::text[]) AND (owner,type,id)>($4,$5,$6)
                     ORDER BY owner,type,id LIMIT $3`
                  : `SELECT owner,type,id,revision,properties FROM ${targetDb.schema}.objects
                     WHERE projection=$1 AND type=ANY($2::text[])
                     ORDER BY owner,type,id LIMIT $3`,
                objectCursor
                  ? [current.projection, transformedTypes, pageSize, ...objectCursor]
                  : [current.projection, transformedTypes, pageSize],
                client,
              )
            ).rows;
            if (!batch.length) break;
            const projected = batch.map(row => {
              const allowed = model.object(row.type).properties;
              const rawProps = transform
                ? transform({ type: row.type, id: row.id }, structuredClone(row.properties))
                : row.properties;
              if (!rawProps || typeof rawProps !== 'object' || Array.isArray(rawProps)) {
                throw new Conflict('Projection transformation must return object properties');
              }
              const fields = Object.fromEntries(
                Object.entries(rawProps).filter(([name]) => allowed[name] && !allowed[name]!.derived),
              );
              return {
                ...row,
                properties: model.parseObject({ type: row.type, id: row.id }, fields),
              };
            });
            await targetDb.query(
              `INSERT INTO ${targetDb.schema}.objects(projection,owner,type,id,revision,properties)
               SELECT $1,owner,type,id,revision,properties FROM jsonb_to_recordset($2::jsonb) AS r(owner text,type text,id text,revision bigint,properties jsonb)`,
              [projection, JSON.stringify(projected)],
              client,
            );
            const projectedByOwner = new Map<string, { ref: ObjectRef; properties: Record<string, unknown> }[]>();
            for (const row of projected) {
              if (!model.objectUniqueKeys(row.type).length) continue;
              const list = projectedByOwner.get(row.owner) ?? [];
              list.push({ ref: { type: row.type, id: row.id }, properties: row.properties });
              projectedByOwner.set(row.owner, list);
            }
            for (const [rowOwner, ownerItems] of projectedByOwner) {
              await syncObjectUniqueKeys(targetDb, model, projection, rowOwner, ownerItems, client);
            }
            if (batch.length < pageSize) break;
            const last = batch.at(-1)!;
            objectCursor = [last.owner, last.type, last.id];
          }
        }

        const linkTypes = [...model.links.keys()];
        if (linkTypes.length) {
          let linkCursor: [string, string, string, string, string, string] | null = null;
          for (;;) {
            const batch: {
              owner: string;
              type: string;
              from_type: string;
              from_id: string;
              to_type: string;
              to_id: string;
              properties: Record<string, unknown> | null;
              from_scope: string | null;
              to_scope: string | null;
            }[] = (
              await targetDb.query<{
                owner: string;
                type: string;
                from_type: string;
                from_id: string;
                to_type: string;
                to_id: string;
                properties: Record<string, unknown> | null;
                from_scope: string | null;
                to_scope: string | null;
              }>(
                linkCursor
                  ? `SELECT owner,type,from_type,from_id,to_type,to_id,properties,from_scope,to_scope FROM ${targetDb.schema}.links
                     WHERE projection=$1 AND type=ANY($2::text[]) AND from_type<>'OntologyScenario' AND to_type<>'OntologyScenario'
                       AND (owner,type,from_type,from_id,to_type,to_id)>($4,$5,$6,$7,$8,$9)
                     ORDER BY owner,type,from_type,from_id,to_type,to_id LIMIT $3`
                  : `SELECT owner,type,from_type,from_id,to_type,to_id,properties,from_scope,to_scope FROM ${targetDb.schema}.links
                     WHERE projection=$1 AND type=ANY($2::text[]) AND from_type<>'OntologyScenario' AND to_type<>'OntologyScenario'
                     ORDER BY owner,type,from_type,from_id,to_type,to_id LIMIT $3`,
                linkCursor
                  ? [current.projection, linkTypes, pageSize, ...linkCursor]
                  : [current.projection, linkTypes, pageSize],
                client,
              )
            ).rows;
            if (!batch.length) break;
            const mapped = batch.map(row => {
              const link = model.links.get(row.type)!;
              if (link.from.type !== row.from_type || link.to.type !== row.to_type) {
                throw new Conflict('Link endpoints need a compatible source projection');
              }
              const allowedLinkProps = link.properties ?? {};
              const rawLinkProps = row.properties
                ? Object.fromEntries(Object.entries(row.properties).filter(([name]) => Object.hasOwn(allowedLinkProps, name)))
                : undefined;
              const parsedProps = rawLinkProps ? (model.parseLinkProperties(row.type, rawLinkProps) ?? null) : null;
              return {
                ...row,
                single_from: link.from.cardinality === 'one',
                single_to: link.to.cardinality === 'one',
                properties: parsedProps,
              };
            });
            await targetDb.query(
              `INSERT INTO ${targetDb.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to,properties,from_scope,to_scope)
               SELECT $1,owner,type,from_type,from_id,to_type,to_id,single_from,single_to,properties,from_scope,to_scope
               FROM jsonb_to_recordset($2::jsonb)
                 AS r(owner text,type text,from_type text,from_id text,to_type text,to_id text,single_from boolean,single_to boolean,properties jsonb,from_scope text,to_scope text)`,
              [projection, JSON.stringify(mapped)],
              client,
            );
            if (batch.length < pageSize) break;
            const last = batch.at(-1)!;
            linkCursor = [last.owner, last.type, last.from_type, last.from_id, last.to_type, last.to_id];
          }
        }

        await copyEditState(targetDb, current.projection, projection, client, allObjectTypes);
        if (transform) {
          if (affectedSet) {
            const affectedIdentities = (
              await targetDb.query<{ owner: string; type: string; id: string }>(
                `SELECT owner,type,id FROM ${targetDb.schema}.objects WHERE projection=$1 AND type=ANY($2::text[])
                 UNION SELECT owner,type,id FROM ${targetDb.schema}.source_values WHERE projection=$1 AND type=ANY($2::text[])
                 UNION SELECT owner,type,id FROM ${targetDb.schema}.object_edits WHERE projection=$1 AND type=ANY($2::text[])`,
                [projection, [...affectedSet]],
                client,
              )
            ).rows;
            await migrateProjectionIdentities(targetDb, current.projection, projection, model, transform, affectedIdentities, client);
          } else {
            await migrateProjectionState(targetDb, current.projection, projection, model, stripDerivedTransform(model, transform), client);
          }
        }
        await this.validateEditState(targetDb, model, projection, client);
        await copySemanticIndexes(targetDb, current.digest, model, { release, bindings: manifest }, client);
        const watermark = await this.currentCommitWatermark(targetDb, client);
        this.syncWatermarks.set(release, { commitSeq: watermark, affectedTypes: affectedSet });
      }

      if (targetDb === this.db) await access.refresh(client);
      else await access.refresh();
      const projFp = rls.restricted
        ? digest({ emptyInitialRls: true, projection, definition: model.digest })
        : await this.fingerprint(projection, client);
      await targetDb.query(
        `UPDATE ${targetDb.schema}.releases SET projection_fingerprint=$2 WHERE digest=$1`,
        [release, projFp],
        client,
      );
    };
    if (txClient) await runPrepare(txClient);
    else await targetDb.transaction(runPrepare);

    if (transformId && transform) {
      this.transforms.set(transformId, transform);
      globalTransforms.set(transformId, transform);
    }
    return this.get(release, txClient);
  }

  // The publication lock prevents new admissions. Lock the existing queue against
  // claims too: a Worker must see either the old live release or the new one.
  private async advanceOnlineQueue(
    db: Database,
    client: Sql,
    live: PublishedOntology,
    next: PublishedOntology,
    allowLiveApprovals = false,
    alreadyAdvancedIds: readonly string[] = [],
  ) {
    const ontology = live.document.id;
    const { rows: [visibility] } = await db.query<{ restricted: boolean }>(
      'SELECT row_security_active($1::regclass) OR row_security_active($2::regclass) AS restricted',
      [`${db.schema}.workflow_runs`, `${db.schema}.workflow_steps`], client);
    if (visibility?.restricted !== false)
      throw new Conflict('Online activation requires visibility of all Workflow owners and step receipts');
    const { rows: locked } = await db.query<{
      id: string; request_id: string; release: string; body: unknown; target: string; trigger: unknown; untouched: boolean; awaitingReview: boolean;
    }>(`SELECT id, request_id, release, body, object_ref->>'type' AS target, process_trigger AS trigger,
        (state='waiting-approval' AND jsonb_typeof(body->'proposal')='object'
          AND proposal_task IS NOT NULL AND proposal_scenario IS NOT NULL AND proposal_deadline IS NOT NULL
          AND token IS NULL AND lease_until IS NULL AND error IS NULL
          AND (
            ($2::boolean IS TRUE AND workflow_runs.release = $3)
            OR EXISTS (SELECT 1 FROM ${db.schema}.releases prior
              WHERE prior.digest=workflow_runs.release AND prior.state='retired')
          )) IS TRUE AS "awaitingReview",
        (state='pending' AND attempts=0 AND step=0 AND results='[]'::jsonb
          AND token IS NULL AND lease_until IS NULL AND error IS NULL AND workflow_llm_digest IS NULL
          AND proposal_task IS NULL AND proposal_scenario IS NULL AND proposal_deadline IS NULL) AS untouched
      FROM ${db.schema}.workflow_runs
      WHERE ontology=$1 AND state IN ('pending','working','waiting-proposal','waiting-approval','failed')
      ORDER BY id FOR UPDATE NOWAIT`, [ontology, allowLiveApprovals, live.release], client).catch(error => {
      if (error?.code === '55P03') throw new Conflict('Drain busy Workflow claims before online activation');
      throw error;
    });
    if (!locked.length) return;
    // Both forward activation and rollback would invalidate the release-bound clock
    // fingerprint while the persisted match still suppresses another admission.
    if (locked.some(row => isClockRun(row.request_id)))
      throw new Conflict('Quiesce incoming changes and drain due-time workflows on the current release before online activation or rollback');
    const blocked = () => new Conflict('Complete or cancel unfinished workflows before changing their publication; drain incompatible or started runs before online activation');
    // Review APIs support compatible same-projection ancestor releases when allowLiveApprovals is enabled.
    // migrateCompatibleTasksAndWorkflows checks their dependencies in this transaction.
    const advancedSet = new Set(alreadyAdvancedIds);
    const awaitingRows = locked.filter(row => row.awaitingReview);
    const rows = locked.filter(row => !row.awaitingReview && !advancedSet.has(row.id));
    if (awaitingRows.length > 0) {
      if (allowLiveApprovals) {
        if (
          live.projection !== next.projection ||
          awaitingRows.some(row => row.release === next.release)
        ) {
          throw blocked();
        }
      } else if (
        live.runtimeId === next.runtimeId ||
        live.digest !== next.digest ||
        live.projection !== next.projection ||
        digest(live.bindings) !== digest(next.bindings) ||
        awaitingRows.some(row => row.release === live.release || row.release === next.release)
      ) {
        throw blocked();
      }
    }
    if (!rows.length) return;
    // Even an unversioned Function or webhook can change behavior. This path
    // never repins a queued request to a different implementation manifest, except
    // for strictly additive declarative bindings (e.g. new `ontology_sql` functions)
    // when the runtime implementation digest itself is unchanged.
    const sameBindings = digest(live.bindings) === digest(next.bindings);
    const strictlyAdditiveDeclarativeBindings =
      !sameBindings &&
      live.runtimeId === next.runtimeId &&
      (['functions', 'sources', 'webhooks'] as const).every(section => {
        const prevMap = (live.bindings[section] ?? {}) as Record<string, unknown>;
        const nextMap = (next.bindings[section] ?? {}) as Record<string, unknown>;
        return Object.entries(prevMap).every(([k, v]) => {
          if (!Object.hasOwn(nextMap, k)) return false;
          if (digest(nextMap[k]) === digest(v)) return true;
          return (
            section === 'functions' &&
            live.functions.get(k)?.implementation?.kind === 'ontology_sql' &&
            next.functions.get(k)?.implementation?.kind === 'ontology_sql'
          );
        });
      });
    if ((!sameBindings && !strictlyAdditiveDeclarativeBindings) || rows.some(row => !row.untouched)) throw blocked();
    const ids = rows.map(row => row.id);
    // A retry can have a reset cursor but still own frozen input or an Action receipt.
    if ((await db.query(`SELECT 1 FROM ${db.schema}.workflow_steps WHERE run_id=ANY($1::uuid[]) LIMIT 1`,
      [ids], client)).rowCount) throw blocked();

    // Earlier engine versions left delayed process runs behind on a retired
    // runtime. Permit only the direct predecessor of an otherwise identical release.
    let predecessor: string | undefined;
    if (rows.some(row => row.release !== live.release)) {
      const { rows: [prior] } = await db.query<{ digest: string }>(
        `SELECT p.digest FROM ${db.schema}.releases c JOIN ${db.schema}.releases p ON p.digest=c.prepared_from
         WHERE c.digest=$1 AND p.state='retired' AND p.projection=c.projection
           AND p.definition_digest=c.definition_digest AND p.bindings=c.bindings`, [live.release], client);
      if (!prior) throw blocked();
      predecessor = prior.digest;
    }

    const { workflowSchema } = await import('./automation.js');
    for (const row of rows) {
      if (row.release !== live.release && (!row.trigger || row.release !== predecessor)) throw blocked();
      const parsed = workflowSchema.safeParse(row.body);
      // Related guard evidence is pinned to the exact release, including for queued non-skips.
      if (!parsed.success || parsed.data.proposal || parsed.data.steps.some(step => step.skipIfUnrelated)) throw blocked();
      const objectTypes = new Set([row.target]);
      const linkTypes: string[] = [];
      try {
        if (row.trigger !== null) {
          const trigger = processTriggerSchema.parse(row.trigger);
          const source = processLogTarget(live, trigger.process.type);
          if (!source || digest(source) !== digest(processLogTarget(next, trigger.process.type) ?? null)) throw blocked();
          objectTypes.add(source.type);
          objectTypes.add(source.objectType);
          linkTypes.push(source.link);
          let target = source.objectType;
          for (const name of trigger.relatedPath ?? []) {
            const nav = live.navigation(target, name);
            if (digest(nav) !== digest(next.navigation(target, name))) throw blocked();
            linkTypes.push(nav.link);
            target = nav.target;
            objectTypes.add(target);
          }
          if (target !== row.target) throw blocked();
        }
        // Publication compatibility alone does not cover reservation gates,
        // Function version ranges or every effect contract on a queued Action.
        for (const { action } of parsed.data.steps) {
          if (digest(live.action(action)) !== digest(next.action(action))) throw blocked();
        }
        checkWorkflowDependencies(live, next, {
          objectTypes: [...objectTypes], linkTypes, actions: parsed.data.steps.map(step => step.action),
        }, new Set());
      } catch {
        throw blocked();
      }
    }
    // Only the execution release advances. Never reselect the Workflow head,
    // recompute a publication generation or reset the original due time.
    const updated = await db.query(`UPDATE ${db.schema}.workflow_runs SET release=$3
      WHERE ontology=$1 AND id=ANY($2::uuid[]) AND state='pending'`, [ontology, ids, next.release], client);
    if (updated.rowCount !== ids.length) throw blocked();
  }

  private async migrateCompatibleTasksAndWorkflows(
    db: Database,
    model: PublishedOntology,
    release: string,
    client: Sql,
    online: boolean,
    preserveWaitingRuns = online,
    allowLiveApprovals = false,
  ) {
    const s = db.schema;
    const taskStates = online ? ['input-required', 'submitted'] : ['input-required'];
    const openTasks = (
      await db.query<{
        id: string;
        owner: string;
        release: string;
        input: Record<string, any>;
        cognitive_context: Record<string, any> | null;
      }>(
        `SELECT id, owner, release, input, cognitive_context
         FROM ${s}.tasks
         WHERE ontology=$1 AND state = ANY($2::text[])
         FOR UPDATE`,
        [model.document.id, taskStates],
        client,
      )
    ).rows;

    const tasksToAdvance = new Set<string>();
    for (const task of openTasks) {
      if (task.release === release) continue;
      const previous = await this.get(task.release, client);
      const cont = task.input?.placeContinuation as
        | {
            action: string;
            input: Record<string, unknown>;
            read?: { function: string };
            pending?: { capability?: string };
          }
        | undefined;
      if (cont) {
        if (cont.pending?.capability === webhookApprovalCapability) {
          throw new Conflict('Complete or cancel unfinished tasks before changing their publication');
        }
        if (!isActionContinuationCompatible(previous, model, cont.action, cont.input, cont.read?.function)) {
          throw new Conflict('Complete or cancel unfinished tasks before changing their publication');
        }
      } else if (task.input?.actionInvocation) {
        const inv = task.input.actionInvocation as {
          action: {
            action?: string;
            input: Record<string, unknown>;
            interface?: { type: string; implementation?: string; object?: ObjectRef };
          };
          read?: { function: string };
        };
        let prevResolved: { action: string; input: Record<string, unknown> };
        let nextResolved: { action: string; input: Record<string, unknown> };
        try {
          prevResolved = inv.action.interface
            ? inv.action.interface.object
              ? previous.resolveAction(inv.action.interface.object, inv.action.interface.type, (inv.action.interface as any).action, inv.action.input)
              : previous.resolveTypeAction(inv.action.interface.implementation!, inv.action.interface.type, (inv.action.interface as any).action, inv.action.input)
            : { action: inv.action.action!, input: inv.action.input };
          nextResolved = inv.action.interface
            ? inv.action.interface.object
              ? model.resolveAction(inv.action.interface.object, inv.action.interface.type, (inv.action.interface as any).action, inv.action.input)
              : model.resolveTypeAction(inv.action.interface.implementation!, inv.action.interface.type, (inv.action.interface as any).action, inv.action.input)
            : { action: inv.action.action!, input: inv.action.input };
        } catch {
          throw new Conflict('Complete or cancel unfinished tasks before changing their publication');
        }
        if (
          prevResolved.action !== nextResolved.action ||
          !isActionContinuationCompatible(previous, model, nextResolved.action, nextResolved.input, inv.read?.function)
        ) {
          throw new Conflict('Complete or cancel unfinished tasks before changing their publication');
        }
      } else if (task.cognitive_context) {
        const ctx = task.cognitive_context;
        try {
          checkWorkflowDependencies(
            previous,
            model,
            {
              actions: Array.isArray(ctx.allowedActions) ? ctx.allowedActions : [],
              functions: Array.isArray(ctx.allowedFunctions) ? ctx.allowedFunctions : [],
              objectTypes: ctx.object?.type ? [String(ctx.object.type)] : [],
            },
            new Set(),
          );
        } catch {
          throw new Conflict('Complete or cancel unfinished tasks before changing their publication');
        }
      }
      tasksToAdvance.add(task.id);
    }

    const waitingRuns = (
      await db.query<{
        id: string;
        owner: string;
        release: string;
        body: Record<string, any>;
        object_ref: { type: string; id: string };
        proposal_task: string | null;
        proposal_scenario: string | null;
      }>(
        `SELECT id, owner, release, body, object_ref, proposal_task, proposal_scenario
         FROM ${s}.workflow_runs
         WHERE ontology=$1 AND state='waiting-approval'
         FOR UPDATE`,
        [model.document.id],
        client,
      )
    ).rows;

    const runsToAdvance: typeof waitingRuns = [];
    for (const run of waitingRuns) {
      if (run.release === release) continue;
      const previous = await this.get(run.release, client);
      if (online && previous.document.id !== model.document.id)
        throw new Conflict('Complete or cancel unfinished workflows before changing their publication');
      const proposal = run.body?.proposal as Record<string, any> | undefined;
      const stepActions = Array.isArray(run.body?.steps)
        ? run.body.steps.map((st: { action: string }) => st.action)
        : [];
      const actions = new Set<string>([
        ...stepActions,
        ...(proposal?.mergeAction ? [String(proposal.mergeAction)] : []),
        ...(Array.isArray(proposal?.allowedActions) ? proposal.allowedActions.map(String) : []),
      ]);
      const functions = new Set<string>([
        ...(Array.isArray(proposal?.allowedFunctions) ? proposal.allowedFunctions.map(String) : []),
        ...(proposal?.validation?.function ? [String(proposal.validation.function)] : []),
      ]);
      const objectTypes = new Set<string>([
        ...(run.object_ref?.type ? [String(run.object_ref.type)] : []),
        ...(Array.isArray(proposal?.objectTypes) ? proposal.objectTypes.map(String) : []),
      ]);
      const linkTypes = new Set<string>(
        Array.isArray(proposal?.linkTypes) ? proposal.linkTypes.map(String) : [],
      );

      let scenarioReleaseModel: PublishedOntology | undefined;
      if (run.proposal_scenario) {
        const scen = (
          await db.query<{ review_status: string | null; state: string; workflow_run_id: string | null; release: string }>(
            `SELECT review_status, state, workflow_run_id, release FROM ${s}.scenarios WHERE id=$1 AND owner=$2 FOR UPDATE`,
            [run.proposal_scenario, run.owner],
            client,
          )
        ).rows[0];
        if (!scen) {
          throw new Conflict('Complete or cancel unfinished workflows before changing their publication');
        }
        if (!allowLiveApprovals) {
          if (
            scen.review_status === 'approved' ||
            (online && (scen.release !== run.release || scen.state !== 'open' || scen.review_status !== null || scen.workflow_run_id !== run.id))
          ) {
            throw new Conflict('Complete or cancel unfinished workflows before changing their publication');
          }
        } else {
          if (scen.state !== 'open' || scen.workflow_run_id !== run.id || scen.review_status === 'rejected') {
            throw new Conflict('Complete or cancel unfinished workflows before changing their publication');
          }
          if (scen.release !== run.release) {
            scenarioReleaseModel = await this.get(scen.release, client);
            if (scenarioReleaseModel.document.id !== model.document.id || scenarioReleaseModel.projection !== model.projection) {
              throw new Conflict('Complete or cancel unfinished workflows before changing their publication');
            }
          }
        }
        const stagedActions = (
          await db.query<{ action: string }>(
            `SELECT DISTINCT action FROM ${s}.scenario_actions WHERE scenario_id=$1`,
            [run.proposal_scenario],
            client,
          )
        ).rows;
        for (const sa of stagedActions) actions.add(sa.action);
      }

      if (run.proposal_task) {
        const pTask = (
          await db.query<{ cognitive_context: Record<string, any> | null; state: string; release: string }>(
            `SELECT cognitive_context, state, release FROM ${s}.tasks WHERE id=$1 AND owner=$2 FOR UPDATE`,
            [run.proposal_task, run.owner],
            client,
          )
        ).rows[0];
        if (
          pTask?.cognitive_context?.evidenceVersion ||
          (online && !allowLiveApprovals && (pTask?.state !== 'completed' || pTask.release !== run.release)) ||
          (online && allowLiveApprovals && pTask?.state !== 'completed')
        ) {
          throw new Conflict('Complete or cancel unfinished workflows before changing their publication');
        }
      }

      const roots: FunctionDependencies = {
        actions: [...actions],
        functions: [...functions],
        objectTypes: [...objectTypes],
        linkTypes: [...linkTypes],
      };
      try {
        checkWorkflowDependencies(previous, model, roots, new Set());
        if (scenarioReleaseModel) {
          checkWorkflowDependencies(scenarioReleaseModel, model, roots, new Set());
        }
      } catch {
        throw new Conflict('Complete or cancel unfinished workflows before changing their publication');
      }
      runsToAdvance.push(run);
    }

    if (tasksToAdvance.size) {
      await db.query(
        `UPDATE ${s}.tasks SET release=$2 WHERE id=ANY($1::uuid[])`,
        [[...tasksToAdvance], release],
        client,
      );
    }
    if (!online && !preserveWaitingRuns && runsToAdvance.length) {
      await db.query(
        `UPDATE ${s}.workflow_runs SET release=$2 WHERE id=ANY($1::uuid[])`,
        [runsToAdvance.map(r => r.id), release],
        client,
      );
    }
  }

  async activate(
    release: string,
    bindings: Bindings,
    access: Access,
    transaction?: Sql,
    options?: {
      solutionInstallationId?: string;
      reviewedDwell?: ReviewedDwellContinuity;
      expectedBundleDigest?: string;
      requiredComponent?: RequiredComponentBinding;
      additionalRequiredPolicies?: readonly (string | RequiredPolicySpec)[];
      online?: boolean;
      allowLiveApprovals?: boolean;
      lockTimeoutMs?: number;
    },
  ) {
    const model = await this.get(release, transaction);
    await access.refresh(transaction);
    access.require(model.document.id, 'manage_definition', model.document.id);
    this.checkBindings(model, bindings);
    const targetDb = transaction ? this.db : this.adminDb;
    const online = Boolean(options?.online);
    const allowLiveApprovals = Boolean(options?.allowLiveApprovals);
    const lockTimeoutMs = options?.lockTimeoutMs ?? 5000;
    let activatedInPlace = false;
    const activate = async (client: Sql) => {
      if (online) {
        await targetDb.query(`SET LOCAL lock_timeout = '${Math.max(100, Math.trunc(lockTimeoutMs))}ms'`, [], client);
      }
      await targetDb.query(
        'SELECT pg_advisory_xact_lock(hashtextextended($1,0))',
        [targetDb.lockKey('publication', model.document.id)],
        client,
      );
      const rls = await inspectCatalogRls(targetDb, client);
      const current = (
        await targetDb.query<{ release: string }>(
          `SELECT release FROM ${targetDb.schema}.ontology WHERE id=$1 FOR UPDATE`,
          [model.document.id],
          client,
        )
      ).rows[0]?.release;
      const prepared = (
        await targetDb.query(`SELECT * FROM ${targetDb.schema}.releases WHERE digest=$1`, [release], client)
      ).rows[0]!;
      if (prepared.solution_installation_id && current !== release
        && (!transaction || prepared.solution_installation_id !== options?.solutionInstallationId || !options?.expectedBundleDigest)) {
        throw new Conflict('Activate this Solution release through its prepared installation');
      }
      if (current === release) return;
      await checkPendingReservationContracts(targetDb, model, client);
      if (prepared.state !== 'prepared' || (prepared.prepared_from ?? null) !== (current ?? null)) {
        throw new Conflict('Prepare against the current live release before activation');
      }
      const candidate = new Ontology(model.document);
      const live = current ? await this.get(current, client) : undefined;
      const inPlace = Boolean(live && model.projection === live.projection);

      if (online && live && !inPlace) {
        throw new Conflict('Online activation requires an in-place compatible projection; use maintenance mode');
      }

      if (!inPlace && live && rls.restricted) {
        throw new Conflict(
          `Activating a staged projection cannot run under restrictive owner RLS (current owner: ${rls.currentOwner ?? 'NULL'}) without a catalog/admin role`,
        );
      }

      if (rls.restricted && !rls.currentOwner && access.actorOwner) {
        await ensurePgOwnerContext(targetDb, client, access.actorOwner);
      }

      const blockingTaskStates = online
        ? ['working']
        : inPlace
          ? ['submitted', 'working']
          : ['submitted', 'working', 'input-required'];
      const activeTasks = await targetDb.query(
        inPlace
          ? `SELECT 1 FROM ${targetDb.schema}.tasks t WHERE t.ontology=$1 AND t.state = ANY($2::text[]) LIMIT 1`
          : `SELECT 1 FROM ${targetDb.schema}.tasks t JOIN ${targetDb.schema}.releases r ON r.digest=t.release WHERE r.body->>'id'=$1 AND t.state = ANY($2::text[]) LIMIT 1`,
        [model.document.id, blockingTaskStates],
        client,
      );
      if (activeTasks.rowCount) {
        throw new Conflict('Complete or cancel unfinished tasks before changing their publication');
      }

      const indexingStates = online ? ['failed'] : ['pending', 'failed'];
      const indexing = await targetDb.query(
        `SELECT 1 FROM ${targetDb.schema}.index_transactions WHERE ontology=$1 AND state = ANY($2::text[]) LIMIT 1`,
        [model.document.id, indexingStates],
        client,
      );
      if (indexing.rowCount) {
        throw new Conflict(
          online
            ? 'Resolve failed source transactions before online activation'
            : 'Resolve pending or failed source transactions before activation',
        );
      }

      const review = options?.reviewedDwell;
      let advanced: string[] = [];
      if (review) {
        if (
          (online && !allowLiveApprovals) ||
          !transaction ||
          !inPlace ||
          !live ||
          ((!online || Boolean(prepared.solution_installation_id)) &&
            (!prepared.solution_installation_id || review.installationId !== prepared.solution_installation_id))
        )
          throw new Conflict('Reviewed dwell continuity requires a prepared in-place Solution upgrade');
        advanced = await advanceReviewedDwellQueue(targetDb, client, live, model, review);
      }
      if (online && live) await this.advanceOnlineQueue(targetDb, client, live, model, allowLiveApprovals, advanced);
      const blockingWorkflowStates = online
        ? ['failed']
        : inPlace
          ? ['pending', 'working', 'failed', 'waiting-proposal']
          : ['pending', 'working', 'failed', 'waiting-proposal', 'waiting-approval'];
      const activeWorkflows = await targetDb.query(
        `SELECT 1 FROM ${targetDb.schema}.workflow_runs WHERE ontology=$1 AND state = ANY($2::text[])
         AND NOT (state='pending' AND release=$3 AND id=ANY($4::uuid[])) LIMIT 1`,
        [model.document.id, blockingWorkflowStates, release, advanced],
        client,
      );
      if (activeWorkflows.rowCount) {
        throw new Conflict('Complete or cancel unfinished workflows before changing their publication');
      }

      if (live) {
        if (!inPlace) {
          if ((await this.fingerprint(live.projection, client, model.document.id)) !== prepared.source_fingerprint) {
            throw new Conflict('Source data changed; rebuild the candidate projection');
          }
          if ((await this.fingerprint(model.projection, client)) !== prepared.projection_fingerprint) {
            throw new Conflict('Prepared projection changed');
          }
        } else {
          await validateSemanticIndexes(targetDb, live.release, model, model.bindings, client);
        }
        if (live.digest !== model.digest) {
          await targetDb.query(`LOCK TABLE ${targetDb.schema}.object_sets IN SHARE MODE`, [], client);
          await checkSavedObjectSets(targetDb, client, live, candidate);
        }
      } else if (!rls.restricted) {
        if ((await this.fingerprint(model.projection, client)) !== prepared.projection_fingerprint) {
          throw new Conflict('Prepared projection changed');
        }
      }

      const expectedRuntimeId = targetDb.ontologyRuntimeIds.get(model.document.id) ?? resolveRuntimeId(this.db, model.document.id);
      await requireReleaseEvaluation(
        targetDb,
        client,
        model,
        bindings,
        current ?? null,
        prepared.projection_fingerprint ?? digest({ projection: model.projection, definition: model.digest }),
        options?.requiredComponent || options?.additionalRequiredPolicies?.length
          ? {
              expectedBundleDigest: options.expectedBundleDigest,
              requiredComponent: options.requiredComponent,
              additionalRequiredPolicies: options.additionalRequiredPolicies,
            }
          : options?.expectedBundleDigest,
        expectedRuntimeId,
      );

      if (inPlace && live) {
        await this.migrateCompatibleTasksAndWorkflows(
          targetDb,
          model,
          release,
          client,
          online,
          Boolean(online || review),
          allowLiveApprovals,
        );
        const knownOwners = rls.restricted
          ? await collectKnownSemanticOwners(targetDb, client, access.actorOwner)
          : undefined;
        await moveSemanticIndexesInPlace(targetDb, model.document.id, live.release, release, client, {
          rlsActive: rls.restricted,
          owners: knownOwners,
        });
      }

      if (targetDb === this.db) await access.refresh(client);
      else await access.refresh();

      if (current) {
        await targetDb.query(`UPDATE ${targetDb.schema}.releases SET state='retired' WHERE digest=$1`, [current], client);
        if (!inPlace) {
          await targetDb.query(
            `UPDATE ${targetDb.schema}.semantic_index_cursors SET state='paused', updated_at=now() WHERE ontology=$1 AND release=$2 AND state='active'`,
            [model.document.id, current],
            client,
          );
        }
      }
      await targetDb.query(
        `INSERT INTO ${targetDb.schema}.ontology(id,release) VALUES($1,$2) ON CONFLICT(id) DO UPDATE SET release=excluded.release`,
        [model.document.id, release],
        client,
      );
      await targetDb.query(`UPDATE ${targetDb.schema}.releases SET state='active' WHERE digest=$1`, [release], client);
      this.syncWatermarks.delete(release);
      this.inPlaceBaselines.delete(release);
      activatedInPlace = inPlace;
    };
    if (transaction) await activate(transaction);
    else await targetDb.transaction(activate);
    if (activatedInPlace) {
      const kernels = defaultKernels() as {
        invalidateProjection?: (db: Database, projection: string) => Promise<void> | void;
        reload(db: Database, model: PublishedOntology): Promise<void>;
        lost?(db: Database, model: PublishedOntology): void;
      };
      try {
        if (typeof kernels.invalidateProjection === 'function') {
          await kernels.invalidateProjection(this.db, model.projection);
        } else if (transaction) {
          kernels.lost?.(this.db, model);
        } else {
          await kernels.reload(this.db, model);
        }
      } catch {
        kernels.lost?.(this.db, model);
      }
    }
    return model;
  }

  async catchUp(
    release: string,
    bindings: Bindings,
    access: Access,
    permissionTarget?: string,
    transaction?: Sql,
    suppliedTransform?: ProjectionTransform,
  ) {
    const candidate = await this.get(release);
    this.checkBindings(candidate, bindings);
    await access.refresh();
    access.require(candidate.document.id, 'edit_definition', permissionTarget ?? candidate.document.id);
    const targetDb = transaction ? this.db : this.adminDb;

    const synchronize = async (client: Sql) => {
      await targetDb.query(
        'SELECT pg_advisory_xact_lock(hashtextextended($1,0))',
        [targetDb.lockKey('publication', candidate.document.id)],
        client,
      );
      const rls = await inspectCatalogRls(targetDb, client);
      const stored = (
        await targetDb.query(`SELECT * FROM ${targetDb.schema}.releases WHERE digest=$1 FOR UPDATE`, [release], client)
      ).rows[0]!;
      const transform =
        suppliedTransform ??
        (stored.transform_id ? this.transforms.get(stored.transform_id) ?? globalTransforms.get(stored.transform_id) : undefined);
      if (stored.transform_id && !transform) {
        throw new Conflict('Candidate transformation is unavailable; prepare it again with the original migration implementation');
      }
      if (stored.transform_id && transform) {
        this.transforms.set(stored.transform_id, transform);
        globalTransforms.set(stored.transform_id, transform);
      }

      const live = await this.active(candidate.document.id, client);
      if (stored.state !== 'prepared' || stored.prepared_from !== live.release) {
        throw new Conflict('Candidate base changed; rebase before catching up');
      }

      const inPlace = candidate.projection === live.projection;
      if (inPlace) {
        if (rls.restricted && !rls.currentOwner && access.actorOwner) {
          await ensurePgOwnerContext(targetDb, client, access.actorOwner);
        }
        await validateSemanticIndexes(targetDb, live.release, candidate, candidate.bindings, client);
        await this.validateEditState(
          targetDb,
          candidate,
          candidate.projection,
          client,
          DEFAULT_PROJECTION_COPY_PAGE_SIZE,
          undefined,
          { restricted: rls.restricted, fallbackOwner: rls.currentOwner ?? access.actorOwner },
        );
        const prior = this.inPlaceBaselines.get(release);
        const nowCommit = await this.currentCommitWatermark(targetDb, client);
        let objectsUpdated = 0;
        let linksAdded = 0;
        if (rls.restricted) {
          const sourceFp = digest({ inPlaceRls: true, projection: candidate.projection, ontology: candidate.document.id, base: live.release });
          const projFp = digest({ inPlaceRls: true, projection: candidate.projection, definition: candidate.digest });
          await targetDb.query(
            `UPDATE ${targetDb.schema}.releases SET source_fingerprint=$2,projection_fingerprint=$3 WHERE digest=$1`,
            [release, sourceFp, projFp],
            client,
          );
          this.inPlaceBaselines.set(release, { objects: 0, links: 0, commitSeq: nowCommit });
        } else {
          const counted = await this.fingerprintWithCounts(
            live.projection,
            client,
            candidate.document.id,
            DEFAULT_PROJECTION_COPY_PAGE_SIZE,
          );
          const projFp = await this.fingerprint(candidate.projection, client, undefined, DEFAULT_PROJECTION_COPY_PAGE_SIZE);
          if (prior) {
            let committedObjs = 0;
            let committedLinks = 0;
            if (nowCommit > prior.commitSeq) {
              const deltaRow = (
                await targetDb.query<{ obj_count: number; link_count: number }>(
                  `WITH commits AS (
                     SELECT owner, xact FROM ${targetDb.schema}.change_commits
                     WHERE commit_seq > $1::bigint AND commit_seq <= $2::bigint
                   )
                   SELECT
                     (SELECT count(DISTINCT (h.owner, h.type, h.id))::int
                      FROM commits c JOIN ${targetDb.schema}.edit_history h
                        ON h.owner=c.owner AND h.xact=c.xact AND h.projection=$3) AS obj_count,
                     (SELECT count(DISTINCT (l.owner, l.type, l.from_type, l.from_id, l.to_type, l.to_id))::int
                      FROM commits c JOIN ${targetDb.schema}.link_history l
                        ON l.owner=c.owner AND l.xact=c.xact AND l.projection=$3 AND l.operation='link') AS link_count`,
                  [prior.commitSeq.toString(), nowCommit.toString(), live.projection],
                  client,
                )
              ).rows[0];
              committedObjs = deltaRow?.obj_count ?? 0;
              committedLinks = deltaRow?.link_count ?? 0;
            }
            objectsUpdated = Math.max(committedObjs, Math.max(0, counted.objects - prior.objects));
            linksAdded = Math.max(committedLinks, Math.max(0, counted.links - prior.links));
          }
          await targetDb.query(
            `UPDATE ${targetDb.schema}.releases SET source_fingerprint=$2,projection_fingerprint=$3 WHERE digest=$1`,
            [release, counted.fingerprint, projFp],
            client,
          );
          this.inPlaceBaselines.set(release, { objects: counted.objects, links: counted.links, commitSeq: nowCommit });
        }
        if (targetDb === this.db) await access.refresh(client);
        else await access.refresh();
        return { release, projection: candidate.projection, objectsUpdated, linksAdded };
      }

      if (rls.restricted) {
        throw new Conflict(
          `Candidate catch-up cannot run under restrictive owner RLS (current owner: ${rls.currentOwner ?? 'NULL'}) without a catalog/admin role`,
        );
      }

      if ((await this.fingerprint(candidate.projection, client)) !== stored.projection_fingerprint) {
        throw new Conflict('Prepared projection changed');
      }

      const types = [...candidate.objects.keys()].filter(type => type !== 'OntologyScenario');
      const links = [...candidate.links.keys()];
      const watermarkState = this.syncWatermarks.get(release);
      const persistedAffectedTypes = Array.isArray(stored.affected_types)
        ? new Set<string>(stored.affected_types.filter((t: unknown): t is string => typeof t === 'string'))
        : undefined;
      const affectedTypes = watermarkState?.affectedTypes ?? persistedAffectedTypes;
      const currentWatermark = await this.currentCommitWatermark(targetDb, client);

      // Fast incremental delta path via `change_commits` when commits accrued since prepare/last catch-up.
      if (watermarkState && currentWatermark > watermarkState.commitSeq) {
        const deltaObjects = (
          await targetDb.query<{ owner: string; type: string; id: string }>(
            `SELECT DISTINCT h.owner, h.type, h.id
             FROM ${targetDb.schema}.change_commits c
             JOIN ${targetDb.schema}.edit_history h
               ON h.owner=c.owner AND h.xact=c.xact AND h.projection=$3
             WHERE c.commit_seq > $1::bigint AND c.commit_seq <= $2::bigint
               AND h.type <> 'OntologyScenario'
             ORDER BY h.owner, h.type, h.id`,
            [watermarkState.commitSeq.toString(), currentWatermark.toString(), live.projection],
            client,
          )
        ).rows;

        const deltaLinks = (
          await targetDb.query<{
            owner: string;
            type: string;
            from_type: string;
            from_id: string;
            to_type: string;
            to_id: string;
          }>(
            `SELECT DISTINCT l.owner, l.type, l.from_type, l.from_id, l.to_type, l.to_id
             FROM ${targetDb.schema}.change_commits c
             JOIN ${targetDb.schema}.link_history l
               ON l.owner=c.owner AND l.xact=c.xact AND l.projection=$3
             WHERE c.commit_seq > $1::bigint AND c.commit_seq <= $2::bigint
               AND l.from_type <> 'OntologyScenario' AND l.to_type <> 'OntologyScenario'
             ORDER BY l.owner, l.type, l.from_type, l.from_id, l.to_type, l.to_id`,
            [watermarkState.commitSeq.toString(), currentWatermark.toString(), live.projection],
            client,
          )
        ).rows;

        let updated = 0;
        let linksAdded = 0;

        if (deltaLinks.length) {
          const deltaLinksJson = JSON.stringify(deltaLinks);
          await targetDb.query(
            `DELETE FROM ${targetDb.schema}.links target
             USING jsonb_to_recordset($2::jsonb) AS k(owner text, type text, from_type text, from_id text, to_type text, to_id text)
             WHERE target.projection=$1
               AND target.owner=k.owner AND target.type=k.type
               AND target.from_type=k.from_type AND target.from_id=k.from_id
               AND target.to_type=k.to_type AND target.to_id=k.to_id
               AND NOT EXISTS (
                 SELECT 1 FROM ${targetDb.schema}.links source
                 WHERE source.projection=$3 AND source.owner=k.owner AND source.type=k.type
                   AND source.from_type=k.from_type AND source.from_id=k.from_id
                   AND source.to_type=k.to_type AND source.to_id=k.to_id
               )`,
            [candidate.projection, deltaLinksJson, live.projection],
            client,
          );
        }

        if (deltaObjects.length) {
          const deltaObjsJson = JSON.stringify(deltaObjects);
          // Delete incident links (including cross-scope links via from_owner/to_owner) on objects removed in live before deleting target objects.
          await targetDb.query(
            `DELETE FROM ${targetDb.schema}.links target
             USING jsonb_to_recordset($2::jsonb) AS k(owner text, type text, id text)
             WHERE target.projection=$1
               AND ((target.from_owner=k.owner AND target.from_type=k.type AND target.from_id=k.id)
                 OR (target.to_owner=k.owner AND target.to_type=k.type AND target.to_id=k.id))
               AND NOT EXISTS (
                 SELECT 1 FROM ${targetDb.schema}.objects source
                 WHERE source.projection=$3 AND source.owner=k.owner AND source.type=k.type AND source.id=k.id
               )`,
            [candidate.projection, deltaObjsJson, live.projection],
            client,
          );
          await targetDb.query(
            `DELETE FROM ${targetDb.schema}.objects target
             USING jsonb_to_recordset($2::jsonb) AS k(owner text, type text, id text)
             WHERE target.projection=$1 AND target.owner=k.owner AND target.type=k.type AND target.id=k.id
               AND NOT EXISTS (
                 SELECT 1 FROM ${targetDb.schema}.objects source
                 WHERE source.projection=$3 AND source.owner=k.owner AND source.type=k.type AND source.id=k.id
               )`,
            [candidate.projection, deltaObjsJson, live.projection],
            client,
          );

          const candidateDeltaObjects = deltaObjects.filter(d => candidate.objects.has(d.type));
          if (candidateDeltaObjects.length) {
            const candidateDeltaJson = JSON.stringify(candidateDeltaObjects);
            const liveRows = (
              await targetDb.query<{
                owner: string;
                type: string;
                id: string;
                revision: string | number;
                properties: Record<string, unknown>;
              }>(
                `SELECT s.owner, s.type, s.id, s.revision, s.properties
                 FROM ${targetDb.schema}.objects s
                 JOIN jsonb_to_recordset($2::jsonb) AS k(owner text, type text, id text)
                   ON s.owner=k.owner AND s.type=k.type AND s.id=k.id
                 WHERE s.projection=$1
                 ORDER BY s.owner, s.type, s.id`,
                [live.projection, candidateDeltaJson],
                client,
              )
            ).rows;
            if (liveRows.length) {
              const projected = liveRows.map(row => {
                const allowed = candidate.object(row.type).properties;
                const shouldTransform =
                  transform && (!affectedTypes || affectedTypes.has(row.type));
                const rawProps = shouldTransform
                  ? transform({ type: row.type, id: row.id }, structuredClone(row.properties))
                  : row.properties;
                if (!rawProps || typeof rawProps !== 'object' || Array.isArray(rawProps)) {
                  throw new Conflict('Projection transformation must return object properties');
                }
                const fields = Object.fromEntries(
                  Object.entries(rawProps).filter(([name]) => allowed[name] && !allowed[name]!.derived),
                );
                return {
                  ...row,
                  properties: candidate.parseObject({ type: row.type, id: row.id }, fields),
                };
              });
              await targetDb.query(
                `INSERT INTO ${targetDb.schema}.objects(projection,owner,type,id,revision,properties)
                 SELECT $1,owner,type,id,revision,properties
                 FROM jsonb_to_recordset($2::jsonb) AS r(owner text,type text,id text,revision bigint,properties jsonb)
                 ON CONFLICT(projection,owner,type,id) DO UPDATE SET revision=excluded.revision,properties=excluded.properties`,
                [candidate.projection, JSON.stringify(projected)],
                client,
              );
              const projectedByOwner = new Map<string, { ref: ObjectRef; properties: Record<string, unknown> }[]>();
              for (const row of projected) {
                if (!candidate.objectUniqueKeys(row.type).length) continue;
                const list = projectedByOwner.get(row.owner) ?? [];
                list.push({ ref: { type: row.type, id: row.id }, properties: row.properties });
                projectedByOwner.set(row.owner, list);
              }
              for (const [rowOwner, ownerItems] of projectedByOwner) {
                await syncObjectUniqueKeys(targetDb, candidate, candidate.projection, rowOwner, ownerItems, client);
              }
              updated = projected.length;
            }

            // Incrementally refresh source_values & object_edits ONLY for delta objects.
            await targetDb.query(
              `DELETE FROM ${targetDb.schema}.source_values t
               USING jsonb_to_recordset($2::jsonb) AS k(owner text, type text, id text)
               WHERE t.projection=$1 AND t.owner=k.owner AND t.type=k.type AND t.id=k.id`,
              [candidate.projection, candidateDeltaJson],
              client,
            );
            await targetDb.query(
              `INSERT INTO ${targetDb.schema}.source_values(projection,owner,type,id,source,properties,observed_at)
               SELECT $2,s.owner,s.type,s.id,s.source,s.properties,s.observed_at
               FROM ${targetDb.schema}.source_values s
               JOIN jsonb_to_recordset($3::jsonb) AS k(owner text, type text, id text)
                 ON s.owner=k.owner AND s.type=k.type AND s.id=k.id
               WHERE s.projection=$1`,
              [live.projection, candidate.projection, candidateDeltaJson],
              client,
            );
            await targetDb.query(
              `DELETE FROM ${targetDb.schema}.object_edits t
               USING jsonb_to_recordset($2::jsonb) AS k(owner text, type text, id text)
               WHERE t.projection=$1 AND t.owner=k.owner AND t.type=k.type AND t.id=k.id`,
              [candidate.projection, candidateDeltaJson],
              client,
            );
            await targetDb.query(
              `INSERT INTO ${targetDb.schema}.object_edits(projection,owner,type,id,overrides,deleted,created)
               SELECT $2,e.owner,e.type,e.id,e.overrides,e.deleted,e.created
               FROM ${targetDb.schema}.object_edits e
               JOIN jsonb_to_recordset($3::jsonb) AS k(owner text, type text, id text)
                 ON e.owner=k.owner AND e.type=k.type AND e.id=k.id
               WHERE e.projection=$1`,
              [live.projection, candidate.projection, candidateDeltaJson],
              client,
            );
            if (transform) {
              const affectedDelta = affectedTypes
                ? candidateDeltaObjects.filter(d => affectedTypes.has(d.type))
                : candidateDeltaObjects;
              await migrateProjectionIdentities(
                targetDb,
                live.projection,
                candidate.projection,
                candidate,
                transform,
                affectedDelta,
                client,
              );
            }
            await this.validateEditState(
              targetDb,
              candidate,
              candidate.projection,
              client,
              DEFAULT_PROJECTION_COPY_PAGE_SIZE,
              candidateDeltaObjects,
            );
          }
        }

        if (deltaLinks.length && links.length) {
          const candidateDeltaLinks = deltaLinks.filter(l => candidate.links.has(l.type));
          if (candidateDeltaLinks.length) {
            const presentEdges = (
              await targetDb.query<{
                owner: string;
                type: string;
                from_type: string;
                from_id: string;
                to_type: string;
                to_id: string;
                properties: Record<string, unknown> | null;
                from_scope: string | null;
                to_scope: string | null;
                already_present: boolean;
              }>(
                `SELECT s.owner, s.type, s.from_type, s.from_id, s.to_type, s.to_id, s.properties, s.from_scope, s.to_scope,
                        EXISTS (
                          SELECT 1 FROM ${targetDb.schema}.links t
                          WHERE t.projection=$3 AND t.owner=s.owner AND t.type=s.type
                            AND t.from_type=s.from_type AND t.from_id=s.from_id
                            AND t.to_type=s.to_type AND t.to_id=s.to_id
                        ) AS already_present
                 FROM ${targetDb.schema}.links s
                 JOIN jsonb_to_recordset($2::jsonb) AS k(owner text, type text, from_type text, from_id text, to_type text, to_id text)
                   ON s.owner=k.owner AND s.type=k.type
                  AND s.from_type=k.from_type AND s.from_id=k.from_id
                  AND s.to_type=k.to_type AND s.to_id=k.to_id
                 WHERE s.projection=$1`,
                [live.projection, JSON.stringify(candidateDeltaLinks), candidate.projection],
                client,
              )
            ).rows;
            if (presentEdges.length) {
              const mapped = presentEdges.map(row => {
                const link = candidate.links.get(row.type)!;
                if (link.from.type !== row.from_type || link.to.type !== row.to_type) {
                  throw new Conflict('Link endpoints need a compatible source projection');
                }
                const allowedLinkProps = link.properties ?? {};
                const rawLinkProps = row.properties
                  ? Object.fromEntries(Object.entries(row.properties).filter(([name]) => Object.hasOwn(allowedLinkProps, name)))
                  : undefined;
                const parsedProps = rawLinkProps ? (candidate.parseLinkProperties(row.type, rawLinkProps) ?? null) : null;
                return {
                  ...row,
                  single_from: link.from.cardinality === 'one',
                  single_to: link.to.cardinality === 'one',
                  properties: parsedProps,
                };
              });
              await targetDb.query(
                `INSERT INTO ${targetDb.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to,properties,from_scope,to_scope)
                 SELECT $1,owner,type,from_type,from_id,to_type,to_id,single_from,single_to,properties,from_scope,to_scope
                 FROM jsonb_to_recordset($2::jsonb)
                   AS r(owner text,type text,from_type text,from_id text,to_type text,to_id text,single_from boolean,single_to boolean,properties jsonb,from_scope text,to_scope text)
                 ON CONFLICT (projection,owner,type,from_type,from_id,to_type,to_id) DO UPDATE SET
                   single_from=excluded.single_from,single_to=excluded.single_to,
                   properties=excluded.properties,from_scope=excluded.from_scope,to_scope=excluded.to_scope`,
                [candidate.projection, JSON.stringify(mapped)],
                client,
              );
              linksAdded = presentEdges.filter(r => !r.already_present).length;
            }
          }
        }

        await syncSemanticIndexesIncremental(targetDb, live.release, candidate, candidate, client, deltaObjects);
        if (targetDb === this.db) await access.refresh(client);
        else await access.refresh();
        const newSourceFp = await this.fingerprint(live.projection, client, candidate.document.id);
        const newProjFp = await this.fingerprint(candidate.projection, client);
        await targetDb.query(
          `UPDATE ${targetDb.schema}.releases SET source_fingerprint=$2,projection_fingerprint=$3 WHERE digest=$1`,
          [release, newSourceFp, newProjFp],
          client,
        );
        this.syncWatermarks.set(release, { commitSeq: currentWatermark, affectedTypes });
        return { release, projection: candidate.projection, objectsUpdated: updated, linksAdded };
      }

      // Fallback keyset diff catch-up (e.g. after process restart or untracked raw-SQL table edits).
      await targetDb.query(
        `DELETE FROM ${targetDb.schema}.links target WHERE target.projection=$1 AND NOT EXISTS(
           SELECT 1 FROM ${targetDb.schema}.links source WHERE source.projection=$2 AND source.owner=target.owner AND source.type=target.type
           AND source.from_type=target.from_type AND source.from_id=target.from_id AND source.to_type=target.to_type AND source.to_id=target.to_id)`,
        [candidate.projection, live.projection],
        client,
      );
      await targetDb.query(
        `DELETE FROM ${targetDb.schema}.objects target WHERE target.projection=$1 AND NOT EXISTS(
           SELECT 1 FROM ${targetDb.schema}.objects source WHERE source.projection=$2 AND source.owner=target.owner AND source.type=target.type AND source.id=target.id)`,
        [candidate.projection, live.projection],
        client,
      );
      let cursor: string[] | null = null;
      let updated = 0;
      for (;;) {
        const rows: Record<string, any>[] = (
          await targetDb.query(
            `SELECT source.owner,source.type,source.id,source.revision,source.properties FROM ${targetDb.schema}.objects source
             LEFT JOIN ${targetDb.schema}.objects target ON target.projection=$1 AND target.owner=source.owner AND target.type=source.type AND target.id=source.id
             WHERE source.projection=$2 AND source.type=ANY($3::text[]) AND (target.id IS NULL OR source.revision IS DISTINCT FROM target.revision OR source.properties IS DISTINCT FROM target.properties)
             AND ($4::text[] IS NULL OR (source.owner,source.type,source.id)>($4[1],$4[2],$4[3])) ORDER BY source.owner,source.type,source.id LIMIT 500`,
            [candidate.projection, live.projection, types, cursor],
            client,
          )
        ).rows;
        if (!rows.length) break;
        const projected = rows.map(row => {
          const allowed = candidate.object(row.type).properties;
          const shouldTransform = Boolean(transform && (!affectedTypes || affectedTypes.has(String(row.type))));
          const rawProps = shouldTransform
            ? transform!({ type: row.type, id: row.id }, structuredClone(row.properties))
            : row.properties;
          if (!rawProps || typeof rawProps !== 'object' || Array.isArray(rawProps)) {
            throw new Conflict('Projection transformation must return object properties');
          }
          return {
            ...row,
            properties: candidate.parseObject(
              { type: row.type, id: row.id },
              Object.fromEntries(Object.entries(rawProps).filter(([name]) => allowed[name] && !allowed[name]!.derived)),
            ),
          };
        });
        await targetDb.query(
          `INSERT INTO ${targetDb.schema}.objects(projection,owner,type,id,revision,properties)
           SELECT $1,owner,type,id,revision,properties FROM jsonb_to_recordset($2::jsonb) AS r(owner text,type text,id text,revision bigint,properties jsonb)
           ON CONFLICT(projection,owner,type,id) DO UPDATE SET revision=excluded.revision,properties=excluded.properties`,
          [candidate.projection, JSON.stringify(projected)],
          client,
        );
        const projectedByOwner = new Map<string, { ref: ObjectRef; properties: Record<string, unknown> }[]>();
        for (const row of projected) {
          const rowType = String((row as Record<string, unknown>).type);
          const rowOwner = String((row as Record<string, unknown>).owner);
          const rowId = String((row as Record<string, unknown>).id);
          if (!candidate.objectUniqueKeys(rowType).length) continue;
          const list = projectedByOwner.get(rowOwner) ?? [];
          list.push({ ref: { type: rowType, id: rowId }, properties: row.properties });
          projectedByOwner.set(rowOwner, list);
        }
        for (const [rowOwner, ownerItems] of projectedByOwner) {
          await syncObjectUniqueKeys(targetDb, candidate, candidate.projection, rowOwner, ownerItems, client);
        }
        updated += rows.length;
        const last = rows.at(-1)!;
        cursor = [last.owner, last.type, last.id];
      }
      let linksAdded = 0;
      if (links.length) {
        const pageSize = DEFAULT_PROJECTION_COPY_PAGE_SIZE;
        let edgeCursor: [string, string, string, string, string, string] | null = null;
        for (;;) {
          const edges: {
            owner: string;
            type: string;
            from_type: string;
            from_id: string;
            to_type: string;
            to_id: string;
            properties: Record<string, unknown> | null;
            from_scope: string | null;
            to_scope: string | null;
            already_present: boolean;
          }[] = (
            await targetDb.query<{
              owner: string;
              type: string;
              from_type: string;
              from_id: string;
              to_type: string;
              to_id: string;
              properties: Record<string, unknown> | null;
              from_scope: string | null;
              to_scope: string | null;
              already_present: boolean;
            }>(
              edgeCursor
                ? `SELECT source.owner,source.type,source.from_type,source.from_id,source.to_type,source.to_id,
                          source.properties,source.from_scope,source.to_scope,
                          (target.owner IS NOT NULL) AS already_present
                   FROM ${targetDb.schema}.links source
                   LEFT JOIN ${targetDb.schema}.links target
                     ON target.projection=$3 AND target.owner=source.owner AND target.type=source.type
                    AND target.from_type=source.from_type AND target.from_id=source.from_id
                    AND target.to_type=source.to_type AND target.to_id=source.to_id
                   WHERE source.projection=$1 AND source.type=ANY($2::text[]) AND source.from_type<>'OntologyScenario' AND source.to_type<>'OntologyScenario'
                     AND (source.owner,source.type,source.from_type,source.from_id,source.to_type,source.to_id)>($5,$6,$7,$8,$9,$10)
                     AND (target.owner IS NULL
                       OR target.properties IS DISTINCT FROM source.properties
                       OR target.from_scope IS DISTINCT FROM source.from_scope
                       OR target.to_scope IS DISTINCT FROM source.to_scope)
                   ORDER BY source.owner,source.type,source.from_type,source.from_id,source.to_type,source.to_id LIMIT $4`
                : `SELECT source.owner,source.type,source.from_type,source.from_id,source.to_type,source.to_id,
                          source.properties,source.from_scope,source.to_scope,
                          (target.owner IS NOT NULL) AS already_present
                   FROM ${targetDb.schema}.links source
                   LEFT JOIN ${targetDb.schema}.links target
                     ON target.projection=$3 AND target.owner=source.owner AND target.type=source.type
                    AND target.from_type=source.from_type AND target.from_id=source.from_id
                    AND target.to_type=source.to_type AND target.to_id=source.to_id
                   WHERE source.projection=$1 AND source.type=ANY($2::text[]) AND source.from_type<>'OntologyScenario' AND source.to_type<>'OntologyScenario'
                     AND (target.owner IS NULL
                       OR target.properties IS DISTINCT FROM source.properties
                       OR target.from_scope IS DISTINCT FROM source.from_scope
                       OR target.to_scope IS DISTINCT FROM source.to_scope)
                   ORDER BY source.owner,source.type,source.from_type,source.from_id,source.to_type,source.to_id LIMIT $4`,
              edgeCursor
                ? [live.projection, links, candidate.projection, pageSize, ...edgeCursor]
                : [live.projection, links, candidate.projection, pageSize],
              client,
            )
          ).rows;
          if (!edges.length) break;
          const mapped = edges.map(row => {
            const link = candidate.links.get(row.type)!;
            if (link.from.type !== row.from_type || link.to.type !== row.to_type) {
              throw new Conflict('Link endpoints need a compatible source projection');
            }
            const allowedLinkProps = link.properties ?? {};
            const rawLinkProps = row.properties
              ? Object.fromEntries(Object.entries(row.properties).filter(([name]) => Object.hasOwn(allowedLinkProps, name)))
              : undefined;
            const parsedProps = rawLinkProps ? (candidate.parseLinkProperties(row.type, rawLinkProps) ?? null) : null;
            return {
              ...row,
              single_from: link.from.cardinality === 'one',
              single_to: link.to.cardinality === 'one',
              properties: parsedProps,
            };
          });
          await targetDb.query(
            `INSERT INTO ${targetDb.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to,properties,from_scope,to_scope)
             SELECT $1,owner,type,from_type,from_id,to_type,to_id,single_from,single_to,properties,from_scope,to_scope
             FROM jsonb_to_recordset($2::jsonb)
               AS r(owner text,type text,from_type text,from_id text,to_type text,to_id text,single_from boolean,single_to boolean,properties jsonb,from_scope text,to_scope text)
             ON CONFLICT (projection,owner,type,from_type,from_id,to_type,to_id) DO UPDATE SET
               single_from=excluded.single_from,single_to=excluded.single_to,
               properties=excluded.properties,from_scope=excluded.from_scope,to_scope=excluded.to_scope`,
            [candidate.projection, JSON.stringify(mapped)],
            client,
          );
          linksAdded += edges.filter(r => !r.already_present).length;
          if (edges.length < pageSize) break;
          const last = edges.at(-1)!;
          edgeCursor = [last.owner, last.type, last.from_type, last.from_id, last.to_type, last.to_id];
        }
      }
      await copyEditState(targetDb, live.projection, candidate.projection, client, types);
      if (transform) {
        await migrateProjectionState(
          targetDb,
          live.projection,
          candidate.projection,
          candidate,
          stripDerivedTransform(candidate, transform),
          client,
          affectedTypes,
        );
      }
      await this.validateEditState(targetDb, candidate, candidate.projection, client);
      await copySemanticIndexes(targetDb, live.release, candidate, candidate, client);
      if (targetDb === this.db) await access.refresh(client);
      else await access.refresh();
      await targetDb.query(
        `UPDATE ${targetDb.schema}.releases SET source_fingerprint=$2,projection_fingerprint=$3 WHERE digest=$1`,
        [release, await this.fingerprint(live.projection, client, candidate.document.id), await this.fingerprint(candidate.projection, client)],
        client,
      );
      this.syncWatermarks.set(release, { commitSeq: currentWatermark, affectedTypes });
      return { release, projection: candidate.projection, objectsUpdated: updated, linksAdded };
    };
    return transaction ? synchronize(transaction) : targetDb.transaction(synchronize);
  }

  /**
   * Garbage-collects cloned storage (`links`, `objects`, `source_values`, `object_edits`, and retired `semantic_vectors`)
   * for retired projections that are NOT pinned by active/prepared releases, unfinished tasks, open scenarios, or active workflows.
   * Preserves `edit_history`, `link_history`, and `time_series_points` so bi-temporal `asOf` and time-series lineage remain intact.
   */
  async pruneRetiredProjections(
    access?: Access,
    ontologyId = this.ontologyId,
    options?: { catalogRole?: string },
  ): Promise<PruneProjectionsResult> {
    if (access) {
      await access.refresh();
      access.require(ontologyId, 'manage_definition', ontologyId);
    }
    const targetDb = this.adminDb;
    return targetDb.transaction(async client => {
      await targetDb.query(
        'SELECT pg_advisory_xact_lock(hashtextextended($1,0))',
        [targetDb.lockKey('publication', ontologyId)],
        client,
      );
      await assertCatalogUnrestricted(targetDb, client, 'Metadata.pruneRetiredProjections', options?.catalogRole);
      const s = targetDb.schema;
      const eligible = (
        await targetDb.query<{ projection: string }>(
          `SELECT DISTINCT r.projection
           FROM ${s}.releases r
           WHERE r.body->>'id' = $1
             AND r.projection IS NOT NULL
             AND r.state = 'retired'
             AND NOT EXISTS (
               SELECT 1 FROM ${s}.releases pin
               WHERE pin.projection = r.projection
                 AND (
                   pin.state IN ('active', 'prepared')
                   OR EXISTS (SELECT 1 FROM ${s}.ontology o WHERE o.release = pin.digest)
                   OR EXISTS (
                     SELECT 1 FROM ${s}.ontology_branches b
                     WHERE b.candidate = pin.digest AND b.state <> 'merged'
                   )
                   OR EXISTS (
                     SELECT 1 FROM ${s}.tasks t
                     WHERE t.release = pin.digest AND t.state IN ('submitted', 'working', 'input-required')
                   )
                   OR EXISTS (
                     SELECT 1 FROM ${s}.scenarios sc
                     WHERE sc.release = pin.digest AND sc.state = 'open' AND sc.expires_at > now()
                   )
                   OR EXISTS (
                     SELECT 1 FROM ${s}.workflow_runs w
                     WHERE w.release = pin.digest
                       AND w.state IN ('pending', 'working', 'waiting-proposal', 'waiting-approval')
                   )
                 )
             )
           ORDER BY r.projection`,
          [ontologyId],
          client,
        )
      ).rows.map(r => r.projection);

      if (!eligible.length) {
        if (access && targetDb === this.db) await access.refresh(client);
        return { prunedProjections: [], objectsDeleted: 0, linksDeleted: 0 };
      }

      const linksRes = await targetDb.query(
        `DELETE FROM ${s}.links WHERE projection = ANY($1::text[])`,
        [eligible],
        client,
      );
      const objectsRes = await targetDb.query(
        `DELETE FROM ${s}.objects WHERE projection = ANY($1::text[])`,
        [eligible],
        client,
      );
      await targetDb.query(`DELETE FROM ${s}.source_values WHERE projection = ANY($1::text[])`, [eligible], client);
      await targetDb.query(`DELETE FROM ${s}.object_edits WHERE projection = ANY($1::text[])`, [eligible], client);
      await targetDb.query(
        `DELETE FROM ${s}.semantic_vectors v
         USING ${s}.releases r
         WHERE v.release = r.digest AND r.projection = ANY($1::text[]) AND r.state = 'retired'`,
        [eligible],
        client,
      );

      if (access && targetDb === this.db) await access.refresh(client);
      else if (access) await access.refresh();
      return {
        prunedProjections: eligible,
        objectsDeleted: objectsRes.rowCount ?? 0,
        linksDeleted: linksRes.rowCount ?? 0,
      };
    });
  }

  /**
   * Retires a semantic index of the Ontology: removes its configuration, vectors and cursors from every publication,
   * so a publication that changes or removes its embedding Function no longer conflicts with it. Searches by its name
   * then find no index. Retirement needs `manage_definition` and runs on the admin connection under the publication
   * lock, because the vectors of every owner go.
   */
  async retireSemanticIndex(
    access: Access,
    name: string,
    ontologyId = this.ontologyId,
    options?: { catalogRole?: string },
  ) {
    await access.refresh();
    access.require(ontologyId, 'manage_definition', ontologyId);
    const targetDb = this.adminDb;
    return targetDb.transaction(async client => {
      await targetDb.query(
        'SELECT pg_advisory_xact_lock(hashtextextended($1,0))',
        [targetDb.lockKey('publication', ontologyId)],
        client,
      );
      await assertCatalogUnrestricted(targetDb, client, 'Metadata.retireSemanticIndex', options?.catalogRole);
      const live = (await targetDb.query<{ release: string }>(
        `SELECT release FROM ${targetDb.schema}.ontology WHERE id=$1`, [ontologyId], client)).rows[0]?.release;
      const retired = await retireSemanticIndex(targetDb, ontologyId, name, live, client);
      if (targetDb === this.db) await access.refresh(client);
      else await access.refresh();
      return retired;
    });
  }

  async publish(
    input: unknown,
    bindings: Bindings,
    access: Access,
    transform?: ProjectionTransform,
    options?: PrepareOptions & { online?: boolean; allowLiveApprovals?: boolean; lockTimeoutMs?: number },
  ) {
    const prepared = await this.prepare(input, bindings, access, transform, undefined, options);
    return this.activate(prepared.release, bindings, access, undefined, {
      online: options?.online,
      allowLiveApprovals: options?.allowLiveApprovals,
      lockTimeoutMs: options?.lockTimeoutMs,
    });
  }

  async prepareRollback(
    targetRelease: string,
    bindings: Bindings,
    access: Access,
    transform?: ProjectionTransform,
    permissionTarget?: string,
    options?: { online?: boolean; client?: Sql },
  ): Promise<PublishedOntology> {
    const txClient = options?.client;
    const row = (
      await this.db.query<{ digest: string; state: string | null }>(
        `SELECT digest,state FROM ${this.db.schema}.releases WHERE digest=$1`,
        [targetRelease],
        txClient,
      )
    ).rows[0];
    if (!row) throw new NotFound('Ontology release is unavailable');
    if (row.state === 'active') throw new Conflict('Target release is already active');
    if (row.state !== 'retired') throw new Conflict('Rollback requires a previously active retired release');
    const target = await this.get(targetRelease, txClient);
    const current = await this.active(target.document.id, txClient);
    if (current.release === targetRelease) throw new Conflict('Target release is already active');
    const stageCandidate = options?.online ? false : true;
    if (options?.online && !canReuseProjectionInPlace(current, new Ontology(target.document), transform, false)) {
      throw new Conflict('Online rollback requires an in-place compatible projection; use maintenance mode');
    }
    return this.prepare(target.document, bindings, access, transform, permissionTarget, { stageCandidate, client: txClient }, txClient);
  }

  async rollback(
    targetRelease: string,
    bindings: Bindings,
    access: Access,
    options?: { transform?: ProjectionTransform; permissionTarget?: string; online?: boolean; lockTimeoutMs?: number; client?: Sql },
  ): Promise<PublishedOntology> {
    const prepared = await this.prepareRollback(
      targetRelease,
      bindings,
      access,
      options?.transform,
      options?.permissionTarget,
      { online: options?.online, client: options?.client },
    );
    return this.activate(prepared.release, bindings, access, options?.client, {
      online: options?.online,
      lockTimeoutMs: options?.lockTimeoutMs,
    });
  }

  compatibilityDigest(model: PublishedOntology, bindings?: Bindings): string {
    return digest({ definition: model.digest, bindings: bindings ? bindings.describe(model) : model.bindings });
  }

  isContractCompatible(model: PublishedOntology, bindings: Bindings): boolean {
    return this.compatibilityDigest(model) === this.compatibilityDigest(model, bindings);
  }

  checkBindings(model: PublishedOntology, bindings: Bindings, options?: { allowCompatibleRuntime?: boolean }) {
    const runtimeMismatch = !options?.allowCompatibleRuntime && model.runtimeId !== resolveRuntimeId(this.db, model.document.id);
    if (runtimeMismatch || !this.isContractCompatible(model, bindings)) {
      throw new Conflict('The publication does not match this runtime implementation');
    }
  }

  async active(id = this.ontologyId, client?: Sql, lock = false): Promise<PublishedOntology> {
    if (lock) {
      await this.db.query(
        'SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))',
        [this.db.lockKey('publication', id)],
        client,
      );
    }
    const result = await this.db.query(`SELECT release FROM ${this.db.schema}.ontology WHERE id=$1`, [id], client);
    if (!result.rows[0]) throw new NotFound('Published Ontology is unavailable');
    return this.get(String(result.rows[0].release), client);
  }

  /** Permit restart from the pinned definition only through independently reviewed branch activations. */
  async reviewedFrom(model: PublishedOntology, baseline: string) {
    const { rows } = await this.db.query(
      `WITH RECURSIVE lineage(digest) AS (
         SELECT $1::text
         UNION
         SELECT b.base_release FROM lineage l
         JOIN ${this.db.schema}.ontology_branches b ON b.candidate=l.digest
         JOIN ${this.db.schema}.releases r ON r.digest=b.candidate AND r.prepared_from=b.base_release
         WHERE b.ontology=$2 AND b.state='merged' AND b.reviewed_digest IS NOT NULL AND b.reviewer<>b.author
       ) SELECT 1 FROM lineage JOIN ${this.db.schema}.releases r USING(digest)
         WHERE r.definition_digest=$3 AND r.body->>'id'=$2 LIMIT 1`,
      [model.release, model.document.id, baseline],
    );
    return rows.length > 0;
  }

  async findAncestor(
    model: PublishedOntology,
    identity: string,
    client?: Sql,
    match: 'definition' | 'release' = 'definition',
  ) {
    const field = match === 'release' ? 'digest' : 'definition_digest';
    const { rows } = await this.db.query<{ digest: string }>(
      `WITH RECURSIVE ancestors AS (
         SELECT digest,prepared_from,definition_digest FROM ${this.db.schema}.releases WHERE digest=$1
         UNION ALL
         SELECT r.digest,r.prepared_from,r.definition_digest FROM ${this.db.schema}.releases r
         JOIN ancestors a ON r.digest=a.prepared_from WHERE a.${field}<>$2
       ) SELECT digest FROM ancestors WHERE ${field}=$2`,
      [model.release, identity],
      client,
    );
    if (rows[0]) return this.get(rows[0].digest, client);
  }

  async get(release: string, client?: Sql): Promise<PublishedOntology> {
    const cached = this.models.get(release);
    if (cached) return cached;
    const row = (await this.db.query(`SELECT * FROM ${this.db.schema}.releases WHERE digest=$1`, [release], client)).rows[0];
    if (!row) throw new NotFound('Ontology release is unavailable');
    if (!row.projection) throw new Error('Published projection is unavailable');
    const model = new PublishedOntology(row.body, release, row.projection, row.runtime_id, row.bindings);
    if (model.digest !== row.definition_digest) throw new Error('Ontology release content differs');
    if (!client || client === this.db.pool || client === this.db.queryPool) {
      if (this.models.size >= 16) this.models.delete(this.models.keys().next().value!);
      this.models.set(release, model);
    }
    return model;
  }
}
