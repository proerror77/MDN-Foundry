import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { canonical, Conflict, digest, InvalidInput, LimitExceededError, NotFound, OptimisticLockConflict } from '../core/identity.js';
import { combineClassification } from '../ontology/classification.js';
import { fieldSchema, propertyPathSchema } from '../ontology/property-path.js';
import { objectRefSchema, ontologyName, type ObjectData, type ObjectRef } from '../ontology/schema.js';
import { capturingDecisionReads, observeDecisionRead, observeReadInput, observedPage } from './decision-evidence.js';
import { Access, PermissionDenied } from './access.js';
import { Database, type Sql } from './database.js';
import { PublishedOntology } from './published-ontology.js';
import {
  SHARED_PUBLIC_SCOPE,
  assertActiveOrganizationMembers,
  isSharedScopeOwner,
  orgScopeOwner,
  organizationIdSchema,
  parseOrgScopeOwner,
} from './organizations.js';
import { compareValues, nestedValue, orderSchema, predicateSchema, type Predicate } from './query-filter.js';
import { Objects } from './objects.js';
import { querySchema } from './query-contract.js';
import { projectView } from './object-view.js';
import { aggregateWithKernel, evaluateWithKernel } from './kernel/client.js';
import { compareWithKernel, defaultKernelUse, encodeKernelCursor, kernelAnswer, kernelCursor, ontologyValues, referenceOffset, type KernelCursor,
  type KernelUse } from './kernel/routing.js';

const setQuerySchema = querySchema.omit({ limit: true, cursor: true, select: true });
const sharedPropertyWhereSchema = z.record(propertyPathSchema, z.union([z.string(), z.number().finite(), z.boolean(), z.null()]));
export type SetExpression =
  | { op: 'query'; query: z.input<typeof setQuerySchema> }
  | { op: 'refs'; objects: ObjectRef[] }
  | { op: 'union' | 'intersection'; sets: SetExpression[] }
  | { op: 'difference'; left: SetExpression; right: SetExpression }
  | { op: 'traverse'; set: SetExpression; frontierLimit?: number; path: { link: string; as?: string }[] }
  | { op: 'saved'; id: string }
  // Palantir's Machinery output object sets: the processes a Machinery analysis selects, analyzed again on each read.
  | { op: 'machinery'; analysis: Record<string, unknown> }
  | {
      op: 'sharedProperty';
      sharedProperty: string;
      where?: Record<string, string | number | boolean | null>;
      filter?: Predicate;
      orderBy?: z.input<typeof orderSchema>;
      types?: string[];
    };
const expression: z.ZodType<SetExpression> = z.lazy(() => z.discriminatedUnion('op', [
  z.strictObject({ op: z.literal('query'), query: setQuerySchema }),
  z.strictObject({ op: z.literal('refs'), objects: z.array(objectRefSchema).max(10000) }),
  z.strictObject({ op: z.literal('union'), sets: z.array(expression).min(2).max(20) }),
  z.strictObject({ op: z.literal('intersection'), sets: z.array(expression).min(2).max(20) }),
  z.strictObject({ op: z.literal('difference'), left: expression, right: expression }),
  z.strictObject({ op: z.literal('traverse'), set: expression, frontierLimit: z.number().int().min(1).max(10000).optional(), path: z.array(z.strictObject({ link: z.string().min(1).max(80), as: z.string().min(1).max(80).optional() })).min(1).max(8) }),
  z.strictObject({ op: z.literal('saved'), id: z.uuid() }),
  z.strictObject({ op: z.literal('machinery'), analysis: z.record(z.string(), z.unknown()) }),
  z.strictObject({
    op: z.literal('sharedProperty'),
    sharedProperty: ontologyName,
    where: sharedPropertyWhereSchema.optional(),
    filter: predicateSchema.optional(),
    orderBy: orderSchema.optional(),
    types: z.array(ontologyName).min(1).max(50).optional(),
  }),
]));

function normalizeSetInput(input: unknown, depth = 0): unknown {
  if (depth > 40 || !input || typeof input !== 'object' || Array.isArray(input)) return input;
  const record = input as Record<string, unknown>;
  if (record.kind === 'sharedProperty' && record.op === undefined) {
    const { kind: _kind, ...rest } = record;
    return { op: 'sharedProperty', ...rest };
  }
  if (record.op === 'union' || record.op === 'intersection') {
    if (Array.isArray(record.sets)) {
      return { ...record, sets: record.sets.map(child => normalizeSetInput(child, depth + 1)) };
    }
  } else if (record.op === 'difference') {
    return {
      ...record,
      left: normalizeSetInput(record.left, depth + 1),
      right: normalizeSetInput(record.right, depth + 1),
    };
  } else if (record.op === 'traverse') {
    return { ...record, set: normalizeSetInput(record.set, depth + 1) };
  }
  return input;
}

// Check depth before recursive parsing, including programmatic callers outside HTTP body limits.
function boundedExpression(input: unknown): boolean {
  const pending = [{ value: input, depth: 0 }];
  let nodes = 0;
  while (pending.length) {
    const { value, depth } = pending.pop()!;
    if (++nodes > 25000 || depth > 40) return false;
    if (Array.isArray(value)) pending.push(...value.map(value => ({ value, depth: depth + 1 })));
    else if (value && typeof value === 'object') pending.push(...Object.values(value).map(value => ({ value, depth: depth + 1 })));
  }
  return true;
}
export const setExpressionSchema = z
  .unknown()
  .refine(boundedExpression, 'Object set expression is too large or deeply nested')
  .transform(value => normalizeSetInput(value))
  .pipe(expression);
export const evaluateSetSchema = z.strictObject({ set: setExpressionSchema, view: z.string().optional(), limit: z.number().int().min(1).max(100).default(50), cursor: z.string().optional() });
const metricSchema = z.discriminatedUnion('op', [
  z.strictObject({ op: z.literal('count'), property: propertyPathSchema.optional() }),
  z.strictObject({ op: z.enum(['sum', 'min', 'max', 'avg']), property: propertyPathSchema }),
]);
export const aggregateSetSchema = z.strictObject({ set: setExpressionSchema, view: z.string().optional(), groupBy: z.array(propertyPathSchema).max(5).default([]), metrics: z.record(z.string().regex(/^[A-Za-z][A-Za-z0-9]*$/), metricSchema).refine(value => Object.keys(value).length > 0 && Object.keys(value).length <= 20) });
export const evaluateSetViewSchema = evaluateSetSchema.extend({ scenarioId: z.uuid().optional() });
export const aggregateSetViewSchema = aggregateSetSchema.extend({ scenarioId: z.uuid().optional() });
export const evaluateSharedPropertySchema = z.strictObject({
  sharedProperty: ontologyName,
  where: sharedPropertyWhereSchema.optional(),
  filter: predicateSchema.optional(),
  orderBy: orderSchema.optional(),
  types: z.array(ontologyName).min(1).max(50).optional(),
  limit: z.number().int().min(1).max(100).default(50),
  cursor: z.string().optional(),
});
export const aggregateSharedPropertySchema = z.strictObject({
  sharedProperty: ontologyName,
  where: sharedPropertyWhereSchema.optional(),
  filter: predicateSchema.optional(),
  types: z.array(ontologyName).min(1).max(50).optional(),
  groupBy: z.array(propertyPathSchema).max(5).default([]),
  metrics: z.record(z.string().regex(/^[A-Za-z][A-Za-z0-9]*$/), metricSchema).refine(value => Object.keys(value).length > 0 && Object.keys(value).length <= 20),
});
export const saveSetSchema = z.strictObject({
  id: z.uuid().optional(),
  revision: z.number().int().positive().optional(),
  requestId: z.string().min(1).max(128),
  name: z.string().min(1).max(200),
  mode: z.enum(['static', 'dynamic']),
  set: setExpressionSchema,
  readers: z.array(z.string().min(1).max(200)).max(100).default([]),
  organizationId: organizationIdSchema.optional(),
}).refine(value => Boolean(value.id) === Boolean(value.revision), 'Updating a set requires its ID and revision');
export const listSetsSchema = z.strictObject({ cursor: z.uuid().optional(), limit: z.number().int().min(1).max(100).default(50) });

export async function initializeObjectSets(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.object_sets (
    id uuid PRIMARY KEY, ontology text NOT NULL, owner text NOT NULL, request_id text NOT NULL,
    name text NOT NULL, mode text NOT NULL CHECK(mode IN('static','dynamic')), expression jsonb NOT NULL,
    readers jsonb NOT NULL DEFAULT '[]', revision bigint NOT NULL DEFAULT 1, input_digest text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(ontology,owner,request_id));
    CREATE INDEX IF NOT EXISTS object_sets_owner ON ${db.schema}.object_sets(ontology,owner,id);
    CREATE INDEX IF NOT EXISTS object_sets_readers ON ${db.schema}.object_sets USING gin(readers);`);
}

type SavedRow = { id: string; ontology: string; owner: string; name: string; mode: 'static' | 'dynamic'; expression: SetExpression; readers: string[]; revision: string | number; input_digest: string };
const refKey = (ref: ObjectRef) => canonical(ref);
const sorted = (objects: ObjectData[]) => objects.sort((a, b) => Buffer.compare(Buffer.from(refKey(a.ref)), Buffer.from(refKey(b.ref))));

function remapSharedPropertyPath(path: string, sharedProperty: string, localProperty: string): string {
  if (path === sharedProperty) return localProperty;
  if (path.startsWith(sharedProperty + '.')) return localProperty + path.slice(sharedProperty.length);
  return path;
}

function remapSharedPropertyPredicate(predicate: Predicate, sharedProperty: string, localProperty: string): Predicate {
  if (predicate.op === 'all' || predicate.op === 'any') {
    return {
      op: predicate.op,
      predicates: predicate.predicates.map(child => remapSharedPropertyPredicate(child, sharedProperty, localProperty)),
    };
  }
  if (predicate.op === 'not') {
    return { op: 'not', predicate: remapSharedPropertyPredicate(predicate.predicate, sharedProperty, localProperty) };
  }
  return { ...predicate, property: remapSharedPropertyPath(predicate.property, sharedProperty, localProperty) };
}

function sharedPropertyClassification(model: PublishedOntology, spName: string) {
  let label = model.document.classification;
  const byName = new Map<string, NonNullable<PublishedOntology['document']['sharedProperties']>[number]>();
  for (const sp of [...(model.document.sharedProperties ?? []), ...(model.resolvedDocument.sharedProperties ?? [])]) {
    byName.set(sp.apiName, sp);
  }
  let current: string | undefined = spName;
  const seen = new Set<string>();
  while (current && !seen.has(current)) {
    seen.add(current);
    const def = byName.get(current);
    label = combineClassification(label, def?.classification);
    current = def?.sharedProperty;
  }
  return label;
}

function projectSharedPropertyObject(
  model: PublishedOntology,
  object: ObjectData,
  sharedPropertyName: string,
  localPropByType: ReadonlyMap<string, string>,
): ObjectData {
  const def = model.object(object.ref.type);
  const localProp = localPropByType.get(object.ref.type);
  const projected: Record<string, unknown> = {
    [def.primaryKey]: object.properties[def.primaryKey] ?? object.ref.id,
    ...(def.titleProperty !== def.primaryKey ? { [def.titleProperty]: object.properties[def.titleProperty] ?? null } : {}),
    [sharedPropertyName]: localProp ? (object.properties[localProp] ?? null) : null,
  };
  return { ref: object.ref, revision: object.revision, properties: projected };
}

function sortByOrderSpecs(
  objects: ObjectData[],
  orderBy: readonly { property: string; direction?: 'asc' | 'desc' }[],
): ObjectData[] {
  return [...objects].sort((left, right) => {
    for (const spec of orderBy) {
      const lv = nestedValue(left.properties, spec.property);
      const rv = nestedValue(right.properties, spec.property);
      if (lv === null && rv === null) continue;
      if (lv === null) return 1;
      if (rv === null) return -1;
      const cmp = compareValues(lv, rv);
      if (cmp !== 0) return spec.direction === 'desc' ? -cmp : cmp;
    }
    return Buffer.compare(Buffer.from(refKey(left.ref)), Buffer.from(refKey(right.ref)));
  });
}

/** Object sets reuse the live object's authorization and Scenario view for every evaluation. */
export class ObjectSets {
  /** `kernels` sets how evaluation uses the query kernel; by default from EIGOS_KERNEL and the process's kernels. */
  constructor(private readonly db: Database, private readonly maximumObjects = 10000,
    private readonly kernels: KernelUse = defaultKernelUse()) {
    if (!Number.isInteger(maximumObjects) || maximumObjects < 1 || maximumObjects > 10000) throw new Error('Object set maximum must be between 1 and 10000');
  }
  /**
   * Whether an evaluation may use the kernel. It may not inside a caller's transaction, whose own writes the kernel
   * cannot see; while decision evidence records each read; with a smaller evaluation limit; or outside
   * the actor owner's context when owner isolation is on.
   */
  private kernelAllowed(access: Access, _model: PublishedOntology, existing?: Sql) {
    return this.kernels.mode !== 'off' && !existing && !capturingDecisionReads() && !access.capturingObjectReads && this.maximumObjects === 10000
      && this.db.readsAsOwner(access.actorOwner);
  }
  private kernelAnswer<T>(model: PublishedOntology, answer: () => Promise<T | undefined>) {
    return kernelAnswer(this.db, this.kernels.registry, model, answer);
  }
  private kernelIdentity(access: Access, model: PublishedOntology, input: { set: unknown; view?: string }) {
    return digest({
      owner: access.principal.owner,
      scopes: access.readableScopes,
      release: model.release,
      scenario: model.scenario ?? null,
      set: input.set,
      view: input.view,
    });
  }
  private async snapshot<T>(access: Access, action: (client: Sql) => Promise<T>, saveAgainst?: PublishedOntology): Promise<T> {
    for (let attempt = 0; ; attempt++) {
      try {
        const result = await this.db.transaction(async client => {
          await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
          if (saveAgainst) {
            // Lock before the first read so a save sees any publication that made it wait.
            await this.db.query(`LOCK TABLE ${this.db.schema}.object_sets IN ROW EXCLUSIVE MODE`, [], client);
            const active = await this.db.query(`SELECT release FROM ${this.db.schema}.ontology WHERE id=$1`, [saveAgainst.document.id], client);
            if (active.rows[0]?.release !== saveAgainst.release) throw new Conflict('Object set publication changed; retry against the active Ontology');
          }
          await access.refresh(client);
          return action(client);
        });
        await access.refresh();
        return result;
      } catch (error) {
        const databaseError = error as { code?: string; constraint?: string };
        const raced = databaseError.code === '40001' || databaseError.code === '23505' && databaseError.constraint === 'object_sets_ontology_owner_request_id_key';
        if (!raced || attempt === 2) throw error;
      }
    }
  }
  private async saved(access: Access, model: PublishedOntology, id: string, client: Sql): Promise<SavedRow> {
    access.require(model.document.id, 'view_definition', model.document.id);
    const actor = access.actorOwner;
    const scopes = access.readableScopes;
    const result = await this.db.query<SavedRow>(`SELECT * FROM ${this.db.schema}.object_sets
      WHERE id=$1 AND ontology=$2 AND (owner=$3 OR owner=ANY($4::text[]) OR (readers ? $3 AND (owner NOT LIKE 'org:%' OR owner=ANY($4::text[]))))`,
      [z.uuid().parse(id), model.document.id, actor, scopes], client);
    const row = result.rows[0];
    if (!row) throw new NotFound('Object set is unavailable');
    observeReadInput({ savedSet: row.id, revision: Number(row.revision), inputDigest: row.input_digest, predicate: row.expression }, row.id);
    return row;
  }
  private metadata(row: SavedRow, access: Access) {
    const canEdit = row.owner === access.principal.owner || access.canWriteScope(row.owner, row.ontology);
    const orgId = parseOrgScopeOwner(row.owner);
    return {
      id: row.id,
      name: row.name,
      mode: row.mode,
      revision: Number(row.revision),
      owned: canEdit,
      ...(orgId ? { organizationId: orgId } : {}),
      ...(canEdit ? { set: row.expression, readers: row.readers } : {}),
    };
  }
  private savedSubtreeScopes(
    access: Access,
    savedOwner: string,
    mode: 'static' | 'dynamic',
    currentScopes?: readonly string[],
  ): readonly string[] | undefined {
    const base = currentScopes ?? access.readableScopes;
    if (parseOrgScopeOwner(savedOwner)) {
      return [savedOwner, SHARED_PUBLIC_SCOPE].filter(scope => base.includes(scope));
    }
    if (savedOwner === SHARED_PUBLIC_SCOPE) {
      return base.includes(SHARED_PUBLIC_SCOPE) ? [SHARED_PUBLIC_SCOPE] : [];
    }
    if (savedOwner !== access.actorOwner) {
      return mode === 'static' ? base.filter(isSharedScopeOwner) : currentScopes;
    }
    return currentScopes;
  }
  private async resolve(
    access: Access,
    model: PublishedOntology,
    set: SetExpression,
    client: Sql,
    rootId?: string,
    initialScopes?: readonly string[],
    strictSnapshot = false,
    savedCache?: Map<string, SetExpression>,
  ) {
    const baseObjects = new Objects(this.db, model, access, client);
    const loaded = new Map<string, ObjectData>();
    let operations = 0;
    const count = () => { if (++operations > 25000) throw new LimitExceededError('Object set evaluation exceeds the operation limit', { details: { limit: 25000 } }); };
    const bounded = (items: Map<string, ObjectData>) => {
      if (items.size > this.maximumObjects) throw new LimitExceededError('Object set exceeds the complete evaluation limit', { details: { limit: this.maximumObjects } });
      return items;
    };
    const cacheKey = (scopes: readonly string[] | undefined, ref: ObjectRef) =>
      JSON.stringify([scopes ?? null, ref.type, ref.id]);
    const readWith = async (objects: Objects, scopes: readonly string[] | undefined, ref: ObjectRef) => {
      const key = cacheKey(scopes, ref);
      if (loaded.has(key)) return loaded.get(key)!;
      count();
      const object = await objects.read(ref);
      loaded.set(key, object);
      return object;
    };
    const visit = async (
      node: SetExpression,
      savedIds: Set<string>,
      depth = 0,
      currentScopes?: readonly string[],
    ): Promise<Map<string, ObjectData>> => {
      count();
      if (depth > 16) throw new LimitExceededError('Object set composition exceeds the depth limit', { details: { limit: 16 } });
      const objects = currentScopes !== undefined ? baseObjects.withAllowedScopes(currentScopes) : baseObjects;
      const result = new Map<string, ObjectData>();
      const add = (object: ObjectData) => { result.set(refKey(object.ref), object); bounded(result); };
      switch (node.op) {
        case 'query': {
          if (!capturingDecisionReads()) {
            // Interface queries still read each match through its concrete type before counting it.
            const maximum = model.objects.has(node.query.type) ? this.maximumObjects : undefined;
            const matches = await objects.queryAll(node.query, maximum);
            for (let index = 0; index <= matches.length; index += 100) count();
            for (const object of matches) {
              if (node.query.type === object.ref.type) loaded.set(cacheKey(currentScopes, object.ref), object);
              add(await readWith(objects, currentScopes, object.ref));
            }
            return result;
          }
          let cursor: string | undefined;
          do {
            count();
            const page = await objects.query({ ...node.query, limit: 100, cursor });
            for (const object of page.items) {
              if (node.query.type === object.ref.type) loaded.set(cacheKey(currentScopes, object.ref), object);
              add(await readWith(objects, currentScopes, object.ref));
            }
            cursor = page.cursor;
          } while (cursor);
          return result;
        }
        case 'refs':
          for (const ref of node.objects) {
            if (!model.objects.has(ref.type)) continue;
            try { add(await readWith(objects, currentScopes, ref)); }
            catch (error) { if (!(error instanceof NotFound) && !(error instanceof PermissionDenied)) throw error; }
          }
          return result;
        case 'machinery': {
          if (strictSnapshot) throw new Conflict('Guarded Solution evaluation requires a snapshot-local Object Set expression');
          if (capturingDecisionReads()) throw new Conflict('A Machinery selection cannot be part of recorded decision evidence');
          const { analyzeMachinery, machineryAnalysisSchema } = await import('./machinery-analysis.js');
          const analysis = machineryAnalysisSchema.parse(node.analysis);
          if (analysis.setId || analysis.focus) throw new Conflict('A Machinery selection in an Object Set analyzes all readable processes or one object');
          count();
          for (const ref of (await analyzeMachinery(this.db, access, model, analysis, true)).members ?? []) {
            try { add(await readWith(objects, currentScopes, ref)); }
            catch (error) { if (!(error instanceof NotFound) && !(error instanceof PermissionDenied)) throw error; }
          }
          return result;
        }
        case 'saved': {
          if (savedIds.has(node.id)) throw new Conflict('Object set references form a cycle');
          const saved = await this.saved(access, model, node.id, client);
          const nextScopes = this.savedSubtreeScopes(access, saved.owner, saved.mode, currentScopes);
          const parsed = setExpressionSchema.parse(saved.expression);
          savedCache?.set(saved.id, parsed);
          return visit(parsed, new Set([...savedIds, node.id]), depth + 1, nextScopes);
        }
        case 'traverse': {
          let current = await visit(node.set, savedIds, depth + 1, currentScopes);
          const rootInterfaceHint =
            node.set.op === 'query' && model.interfaces.has(node.set.query.type)
              ? node.set.query.type
              : undefined;
          for (let stepIdx = 0; stepIdx < node.path.length; stepIdx++) {
            const step = node.path[stepIdx]!;
            if (step.as !== undefined) {
              if (model.interfaces.has(step.as)) {
                access.definition(model, 'interface', step.as);
              } else if (!model.objects.has(step.as)) {
                throw new NotFound(`Unknown ontology resource ${step.as}`);
              }
            }
            const next = new Map<string, ObjectData>();
            const byType = new Map<string, string[]>();
            for (const { ref } of current.values()) {
              const ids = byType.get(ref.type) ?? [];
              ids.push(ref.id);
              byType.set(ref.type, ids);
            }
            const accept = (target: ObjectData) => {
              const key = refKey(target.ref);
              next.set(key, target);
              loaded.set(cacheKey(currentScopes, target.ref), target);
              if (node.frontierLimit !== undefined && next.size > node.frontierLimit)
                throw new LimitExceededError('Traversal exceeds the selected frontier limit', { details: { limit: node.frontierLimit } });
              bounded(next);
            };
            for (const [type, ids] of byType) {
              let effectiveAs = step.as;
              if (!effectiveAs && stepIdx === 0 && rootInterfaceHint && model.implements(type, rootInterfaceHint)) {
                const ifaceHasLink = Boolean(model.interfaces.get(rootInterfaceHint)?.links[step.link]);
                if (ifaceHasLink) effectiveAs = rootInterfaceHint;
              }
              count();
              const batch = await objects.followSet(type, ids, step.link, effectiveAs, Math.min(this.maximumObjects, node.frontierLimit ?? this.maximumObjects), node.frontierLimit !== undefined);
              if (batch) {
                for (const target of batch) accept(target);
                continue;
              }
              const navigation = model.navigation(type, step.link, effectiveAs);
              for (const id of ids) {
                let cursor: string | undefined;
                do {
                  count();
                  const page = await objects.query({ type: navigation.target, from: { object: { type, id }, link: step.link, as: effectiveAs }, limit: 100, cursor });
                  for (const target of page.items) accept(target);
                  cursor = page.cursor;
                } while (cursor);
              }
            }
            current = next;
          }
          return current;
        }
        case 'union':
          for (const child of node.sets) for (const object of (await visit(child, savedIds, depth + 1, currentScopes)).values()) add(object);
          return result;
        case 'intersection': {
          const first = await visit(node.sets[0]!, savedIds, depth + 1, currentScopes);
          for (const child of node.sets.slice(1)) {
            const other = await visit(child, savedIds, depth + 1, currentScopes);
            for (const key of first.keys()) if (!other.has(key)) first.delete(key);
          }
          return first;
        }
        case 'difference': {
          const left = await visit(node.left, savedIds, depth + 1, currentScopes), right = await visit(node.right, savedIds, depth + 1, currentScopes);
          for (const key of right.keys()) left.delete(key);
          return left;
        }
        case 'sharedProperty': {
          access.definition(model, 'sharedProperty', node.sharedProperty);
          const spLabel = sharedPropertyClassification(model, node.sharedProperty);
          if (!access.canSeeModelData(spLabel)) return result;
          access.observeClassification(spLabel);
          const impls = model.sharedPropertyImplementations(node.sharedProperty);
          const allowedTypes = node.types ? new Set(node.types) : undefined;
          const byType = new Map<string, string[]>();
          for (const { objectType, property } of impls) {
            if (allowedTypes && !allowedTypes.has(objectType)) continue;
            const list = byType.get(objectType) ?? [];
            list.push(property);
            byType.set(objectType, list);
          }
          for (const [objectType, localProps] of byType) {
            if (!access.canRead(model, objectType)) continue;
            const def = model.object(objectType);
            if (!access.canSeeModelData(combineClassification(model.document.classification, def.classification))) continue;
            for (const localProp of localProps) {
              const remappedWhere = node.where
                ? Object.fromEntries(
                    Object.entries(node.where).map(([k, v]) => [remapSharedPropertyPath(k, node.sharedProperty, localProp), v]),
                  )
                : {};
              const remappedFilter = node.filter
                ? remapSharedPropertyPredicate(node.filter, node.sharedProperty, localProp)
                : undefined;
              const concreteQuery = {
                type: objectType,
                where: remappedWhere,
                ...(remappedFilter ? { filter: remappedFilter } : {}),
              };
              if (!capturingDecisionReads()) {
                const matches = await objects.queryAll(concreteQuery, this.maximumObjects);
                for (let index = 0; index <= matches.length; index += 100) count();
                for (const object of matches) {
                  loaded.set(cacheKey(currentScopes, object.ref), object);
                  add(await readWith(objects, currentScopes, object.ref));
                }
              } else {
                let cursor: string | undefined;
                do {
                  count();
                  const page = await objects.query({ ...concreteQuery, limit: 100, cursor });
                  for (const object of page.items) {
                    loaded.set(cacheKey(currentScopes, object.ref), object);
                    add(await readWith(objects, currentScopes, object.ref));
                  }
                  cursor = page.cursor;
                } while (cursor);
              }
            }
          }
          return result;
        }
      }
    };
    return sorted([...(await visit(set, new Set(rootId ? [rootId] : []), 0, initialScopes)).values()]);
  }
  private project(access: Access, model: PublishedOntology, object: ObjectData, view?: string): ObjectData {
    return projectView(access, model, object, view);
  }
  private async storedPlan(access: Access, model: PublishedOntology, set: SetExpression, client: Sql, rootId?: string) {
    const seen = new Set(rootId ? [rootId] : []);
    let node = set;
    let path: Extract<SetExpression, { op: 'traverse' }>['path'] = [];
    for (let depth = 0; depth <= 16; depth++) {
      if (node.op === 'query') {
        if (!model.objects.has(node.query.type)) return undefined;
        if (path.some(step => Boolean(step.as && model.interfaces.has(step.as)))) return undefined;
        return { query: node.query, path };
      }
      if (node.op === 'traverse') {
        if (node.frontierLimit !== undefined || node.path.length + path.length > 8) return undefined;
        path = [...node.path, ...path];
        node = node.set;
      } else if (node.op === 'saved') {
        if (seen.has(node.id)) throw new Conflict('Object set references form a cycle');
        seen.add(node.id);
        const saved = await this.saved(access, model, node.id, client);
        if (saved.owner !== access.principal.owner) return undefined;
        node = setExpressionSchema.parse(saved.expression);
      } else return undefined;
    }
    return undefined;
  }
  async members(access: Access, model: PublishedOntology, set: SetExpression, client: Sql, strictSnapshot = false): Promise<ObjectRef[]> {
    return (await this.resolve(access, model, set, client, undefined, undefined, strictSnapshot)).map(object => object.ref);
  }

  async evaluate(access: Access, model: PublishedOntology, raw: unknown, client?: Sql) {
    const input = evaluateSetSchema.parse(raw);
    return observeDecisionRead({ db: this.db, access, model }, { kind: 'set', input, maximum: this.maximumObjects },
      () => this.evaluateSet(access, model, input, client), observedPage);
  }
  async evaluateSharedProperty(access: Access, model: PublishedOntology, raw: unknown, client?: Sql) {
    const args = evaluateSharedPropertySchema.parse(raw);
    return this.evaluate(
      access,
      model,
      {
        set: {
          op: 'sharedProperty',
          sharedProperty: args.sharedProperty,
          ...(args.where ? { where: args.where } : {}),
          ...(args.filter ? { filter: args.filter } : {}),
          ...(args.orderBy ? { orderBy: args.orderBy } : {}),
          ...(args.types ? { types: args.types } : {}),
        },
        limit: args.limit,
        ...(args.cursor ? { cursor: args.cursor } : {}),
      },
      client,
    );
  }
  async aggregateSharedProperty(access: Access, model: PublishedOntology, raw: unknown, client?: Sql) {
    const args = aggregateSharedPropertySchema.parse(raw);
    return this.aggregate(
      access,
      model,
      {
        set: {
          op: 'sharedProperty',
          sharedProperty: args.sharedProperty,
          ...(args.where ? { where: args.where } : {}),
          ...(args.filter ? { filter: args.filter } : {}),
          ...(args.types ? { types: args.types } : {}),
        },
        groupBy: args.groupBy,
        metrics: args.metrics,
      },
      client,
    );
  }
  private async evaluateSet(access: Access, model: PublishedOntology, input: z.output<typeof evaluateSetSchema>, existing?: Sql) {
    if (!this.kernelAllowed(access, model, existing)) return this.referenceEvaluate(access, model, input, existing);
    const cursor = input.cursor ? kernelCursor(input.cursor) : undefined;
    // A reference cursor continues on the reference.
    if (input.cursor && !cursor) {
      const page = await this.referenceEvaluate(access, model, input, existing);
      if (this.kernels.mode === 'shadow') await this.compareEvaluate(access, model, input);
      return page;
    }
    if (this.kernels.mode === 'route') {
      const routed = await this.routedEvaluate(access, model, input, cursor);
      if (routed) {
        if (input.cursor === undefined) void this.compareEvaluate(access, model, input);
        return routed;
      }
      // A kernel cursor continues only on the kernel, as a reference cursor does only on the reference.
      if (cursor) throw new InvalidInput('Object set cursor expired; evaluate the set again from its first page');
      return this.referenceEvaluate(access, model, input, existing);
    }
    const page = await this.referenceEvaluate(access, model, input, existing);
    await this.compareEvaluate(access, model, input);
    return page;
  }
  /** One page from the kernel, or undefined when the reference evaluates it. */
  private async routedEvaluate(access: Access, model: PublishedOntology, input: z.output<typeof evaluateSetSchema>, cursor?: KernelCursor) {
    const kernel = await this.kernels.registry.kernelFor(this.db, model, 'route');
    if (!kernel) return undefined;
    const identity = this.kernelIdentity(access, model, input);
    if (cursor && cursor.identity !== identity) throw new InvalidInput('Object set cursor belongs to another evaluation');
    await access.refresh();
    const offset = cursor?.offset ?? 0;
    const result = await this.kernelAnswer(model, () =>
      evaluateWithKernel(kernel, model, access, new Objects(this.db, model, access), { set: input.set, view: input.view, offset, limit: input.limit }));
    if (!result) return undefined;
    if (cursor && result.membership !== cursor.membership) throw new InvalidInput('Object set members changed since the previous page; evaluate the set again from its first page');
    const end = offset + input.limit;
    return { items: result.items, total: result.total,
      cursor: end < result.total && result.membership ? encodeKernelCursor({ identity, offset: end, membership: result.membership }) : undefined };
  }
  private compareEvaluate(access: Access, model: PublishedOntology, input: z.output<typeof evaluateSetSchema>) {
    const offset = input.cursor ? referenceOffset(input.cursor) : 0;
    return compareWithKernel(this.db, this.kernels, access, model, 'evaluate', input, async fork => {
      const page = await this.referenceEvaluate(fork, model, input);
      return { items: ontologyValues(page.items), total: page.total };
    }, async (client, fork) => {
      const result = await evaluateWithKernel(client, model, fork, new Objects(this.db, model, fork), { set: input.set, view: input.view, offset, limit: input.limit });
      return result && { items: ontologyValues(result.items), total: result.total };
    });
  }
  private resolveSharedPropertyRoot(
    node: SetExpression,
    savedCache: ReadonlyMap<string, SetExpression>,
  ): Extract<SetExpression, { op: 'sharedProperty' }> | undefined {
    let current: SetExpression | undefined = node;
    const seen = new Set<string>();
    while (current?.op === 'saved') {
      if (seen.has(current.id)) return undefined;
      seen.add(current.id);
      current = savedCache.get(current.id);
    }
    return current?.op === 'sharedProperty' ? current : undefined;
  }
  private async referenceEvaluate(access: Access, model: PublishedOntology, input: z.output<typeof evaluateSetSchema>, existing?: Sql) {
    const evaluate = async (client: Sql) => {
      if (input.view) access.definition(model, model.interfaces.has(input.view) ? 'interface' : 'object', input.view);
      const viewLabel = combineClassification(
        model.document.classification,
        input.view ? (model.interfaces.get(input.view) ?? model.objects.get(input.view))?.classification : undefined,
      );
      const allowedView = access.canSeeModelData(viewLabel);
      if (allowedView) access.observeClassification(viewLabel);
      let native: ObjectData[] | undefined;
      if (allowedView) {
        const plan = await this.storedPlan(access, model, input.set, client);
        if (plan?.path.length) {
          native = await new Objects(this.db, model, access, client).readStoredSet(plan.query, plan.path, this.maximumObjects);
        }
      }
      const savedCache = new Map<string, SetExpression>();
      let all: ObjectData[];
      if (!allowedView) {
        all = [];
      } else {
        const resolved = native
          ? sorted(native)
          : await this.resolve(access, model, input.set, client, undefined, undefined, false, savedCache);
        const spRoot = !input.view ? this.resolveSharedPropertyRoot(input.set, savedCache) : undefined;
        if (spRoot) {
          const spName = spRoot.sharedProperty;
          const localPropByType = new Map<string, string>();
          for (const { objectType, property } of model.sharedPropertyImplementations(spName)) {
            if (!localPropByType.has(objectType)) localPropByType.set(objectType, property);
          }
          const projected = resolved.map(object => projectSharedPropertyObject(model, object, spName, localPropByType));
          all = spRoot.orderBy?.length ? sortByOrderSpecs(projected, spRoot.orderBy) : projected;
        } else {
          all = resolved.map(object => this.project(access, model, object, input.view));
        }
      }
      const identity = digest({ owner: access.principal.owner, scopes: access.readableScopes, release: model.release, scenario: model.scenario ?? null, set: input.set, view: input.view, objects: all });
      observeReadInput({ setMembership: identity });
      const offset = input.cursor ? z.strictObject({ identity: z.literal(identity), offset: z.number().int().nonnegative().max(all.length) }).parse(JSON.parse(Buffer.from(input.cursor, 'base64url').toString())).offset : 0;
      const end = offset + input.limit;
      return { items: all.slice(offset, end), total: all.length, cursor: end < all.length ? Buffer.from(JSON.stringify({ identity, offset: end })).toString('base64url') : undefined };
    };
    return existing ? evaluate(existing) : this.snapshot(access, evaluate);
  }
  async aggregate(access: Access, model: PublishedOntology, raw: unknown, client?: Sql) {
    const input = aggregateSetSchema.parse(raw);
    return observeDecisionRead({ db: this.db, access, model }, { kind: 'aggregate', input, maximum: this.maximumObjects },
      () => this.aggregateSet(access, model, input, client));
  }
  private async aggregateSet(access: Access, model: PublishedOntology, input: z.output<typeof aggregateSetSchema>, existing?: Sql) {
    if (!this.kernelAllowed(access, model, existing)) return this.referenceAggregate(access, model, input, existing);
    if (this.kernels.mode === 'route') {
      const kernel = await this.kernels.registry.kernelFor(this.db, model, 'route');
      if (kernel) {
        await access.refresh();
        const result = await this.kernelAnswer(model, () => aggregateWithKernel(kernel, model, access, new Objects(this.db, model, access), input));
        if (result) {
          void this.compareAggregate(access, model, input);
          return { count: result.count, items: result.items };
        }
      }
      return this.referenceAggregate(access, model, input, existing);
    }
    const result = await this.referenceAggregate(access, model, input, existing);
    await this.compareAggregate(access, model, input);
    return result;
  }
  private compareAggregate(access: Access, model: PublishedOntology, input: z.output<typeof aggregateSetSchema>) {
    return compareWithKernel(this.db, this.kernels, access, model, 'aggregate', input, fork => this.referenceAggregate(fork, model, input), async (client, fork) => {
      const answer = await aggregateWithKernel(client, model, fork, new Objects(this.db, model, fork), input);
      return answer && { count: answer.count, items: answer.items };
    });
  }
  private collectSetTargetTypes(
    model: PublishedOntology,
    node: SetExpression,
    savedCache: ReadonlyMap<string, SetExpression>,
    seenSaved = new Set<string>(),
    depth = 0,
  ): Set<string> {
    const result = new Set<string>();
    if (depth > 16) return result;
    switch (node.op) {
      case 'query':
        if (model.objects.has(node.query.type) || model.interfaces.has(node.query.type)) {
          for (const type of model.concreteTypes(node.query.type)) result.add(type);
        }
        return result;
      case 'refs':
        for (const ref of node.objects) {
          if (model.objects.has(ref.type)) result.add(ref.type);
        }
        return result;
      case 'union':
      case 'intersection':
        for (const child of node.sets) {
          for (const type of this.collectSetTargetTypes(model, child, savedCache, seenSaved, depth + 1)) result.add(type);
        }
        return result;
      case 'difference':
        for (const type of this.collectSetTargetTypes(model, node.left, savedCache, seenSaved, depth + 1)) result.add(type);
        return result;
      case 'traverse': {
        let current = this.collectSetTargetTypes(model, node.set, savedCache, seenSaved, depth + 1);
        for (const step of node.path) {
          const next = new Set<string>();
          for (const sourceType of current) {
            if (!model.objects.has(sourceType)) continue;
            try {
              const nav = model.navigation(sourceType, step.link, step.as);
              if (model.objects.has(nav.target)) next.add(nav.target);
            } catch {
              // Ignore branch types that do not support this navigation step.
            }
          }
          current = next;
        }
        return current;
      }
      case 'saved': {
        if (seenSaved.has(node.id)) return result;
        const expr = savedCache.get(node.id);
        if (!expr) return result;
        const nextSeen = new Set(seenSaved);
        nextSeen.add(node.id);
        return this.collectSetTargetTypes(model, expr, savedCache, nextSeen, depth + 1);
      }
      case 'machinery':
        return result;
      case 'sharedProperty': {
        const allowed = node.types ? new Set(node.types) : undefined;
        for (const { objectType } of model.sharedPropertyImplementations(node.sharedProperty)) {
          if (!allowed || allowed.has(objectType)) result.add(objectType);
        }
        return result;
      }
    }
  }
  private async referenceAggregate(access: Access, model: PublishedOntology, input: z.output<typeof aggregateSetSchema>, existing?: Sql) {
    const aggregate = async (client: Sql) => {
      if (input.view) access.definition(model, model.interfaces.has(input.view) ? 'interface' : 'object', input.view);
      const viewLabel = combineClassification(
        model.document.classification,
        input.view ? (model.interfaces.get(input.view) ?? model.objects.get(input.view))?.classification : undefined,
      );
      const allowedView = access.canSeeModelData(viewLabel);
      if (allowedView) access.observeClassification(viewLabel);
      if (allowedView && this.maximumObjects === 10000) {
        const plan = await this.storedPlan(access, model, input.set, client);
        if (plan) {
          const pushed = await new Objects(this.db, model, access, client)
            .aggregateStored(plan.query, input.view, input.groupBy, input.metrics, this.maximumObjects, plan.path);
          if (pushed) return pushed;
        }
      }
      const savedCache = new Map<string, SetExpression>();
      const resolved = allowedView ? await this.resolve(access, model, input.set, client, undefined, undefined, false, savedCache) : [];
      const spRoot = !input.view ? this.resolveSharedPropertyRoot(input.set, savedCache) : undefined;
      const spName = spRoot?.sharedProperty;
      const localPropByType = new Map<string, string>();
      if (spName) {
        for (const { objectType, property } of model.sharedPropertyImplementations(spName)) {
          if (!localPropByType.has(objectType)) localPropByType.set(objectType, property);
        }
      }
      const all = spName
        ? resolved.map(object => projectSharedPropertyObject(model, object, spName, localPropByType))
        : resolved.map(object => this.project(access, model, object, input.view));
      const fields = new Set([...input.groupBy, ...Object.values(input.metrics).flatMap(metric => metric.property ? [metric.property] : [])]);
      if (spName) {
        const spDef = model.sharedProperty(spName);
        for (const field of fields) {
          const [root, ...nested] = propertyPathSchema.parse(field).split('.');
          if (root === spName) {
            let schema: Record<string, unknown> | undefined = spDef.schema;
            for (const part of nested) schema = schema && fieldSchema(schema, part);
            if (!schema) throw new InvalidInput('Unknown shared property path ' + field);
          } else {
            for (const object of resolved) {
              model.propertyPath(object.ref.type, field);
            }
          }
        }
      } else {
        const types = new Set(input.view ? [input.view] : all.map(object => object.ref.type));
        if (!types.size && input.set.op === 'query') types.add(input.set.query.type);
        for (const type of types) for (const field of fields) model.propertyPath(type, field);
      }
      if (allowedView && access.capturingObjectReads) {
        const rootFields = [...new Set([...fields].map(name => name.split('.')[0]!))];
        const setTargetTypes = this.collectSetTargetTypes(model, input.set, savedCache);
        const concreteTypes = new Set<string>();
        for (const object of resolved) concreteTypes.add(object.ref.type);
        if (input.view) {
          if (model.objects.has(input.view)) {
            concreteTypes.add(input.view);
          } else if (model.interfaces.has(input.view)) {
            const matchingSetTypes = [...setTargetTypes].filter(type => model.objects.has(type) && model.implements(type, input.view!));
            const interfaceTargets = matchingSetTypes.length ? matchingSetTypes : model.concreteTypes(input.view);
            for (const type of interfaceTargets) concreteTypes.add(type);
          }
        } else {
          for (const type of setTargetTypes) concreteTypes.add(type);
        }
        const resolveLocalProperty = (concreteType: string, root: string): string | undefined => {
          if (spName && root === spName) {
            return localPropByType.get(concreteType);
          }
          if (input.view) {
            if (!model.implements(concreteType, input.view)) return undefined;
            if (concreteType === input.view) {
              return Object.hasOwn(model.object(concreteType).properties, root) ? root : undefined;
            }
            const iface = model.interfaces.get(input.view);
            if (!iface || !Object.hasOwn(iface.properties, root)) return undefined;
            return model.propertyName(concreteType, input.view, root);
          }
          return Object.hasOwn(model.object(concreteType).properties, root) ? root : undefined;
        };
        const visibleAggregateRoot = (root: string): boolean => {
          if (!input.view || !model.interfaces.has(input.view)) return true;
          const iface = model.interfaces.get(input.view);
          const label = combineClassification(
            model.document.classification,
            combineClassification(iface?.classification, iface?.properties[root]?.classification),
          );
          if (!access.canSeeModelData(label)) return false;
          access.observeClassification(label);
          return true;
        };
        for (const concreteType of concreteTypes) {
          if (!model.objects.has(concreteType) || !access.canRead(model, concreteType)) continue;
          const localFields: string[] = [];
          for (const root of rootFields) {
            if (!visibleAggregateRoot(root)) continue;
            const local = resolveLocalProperty(concreteType, root);
            if (local !== undefined) {
              access.cellRule(model, concreteType, local);
              localFields.push(local);
            }
          }
          access.recordSetQuery(model, concreteType, localFields);
        }
        for (const object of resolved) {
          const pk = model.object(object.ref.type).primaryKey;
          const cellProps = object.properties[pk] === null || object.properties[pk] === undefined
            ? { ...object.properties, [pk]: object.ref.id }
            : object.properties;
          for (const root of rootFields) {
            if (!visibleAggregateRoot(root)) continue;
            const local = resolveLocalProperty(object.ref.type, root);
            if (local !== undefined) {
              access.cell(model, object.ref.type, local, cellProps);
            }
          }
        }
      }
      const groups = new Map<string, { keys: Record<string, unknown>; objects: ObjectData[] }>();
      if (!input.groupBy.length) groups.set('all', { keys: {}, objects: [] });
      const field = (object: ObjectData, name: string) => nestedValue(object.properties, name);
      for (const object of all) {
        const keys = Object.fromEntries(input.groupBy.map(name => [name, field(object, name)])), key = canonical(keys);
        const group = input.groupBy.length ? groups.get(key) ?? { keys, objects: [] } : groups.get('all')!;
        group.objects.push(object);
        if (input.groupBy.length) groups.set(key, group);
      }
      const items = [...groups.values()].map(group => {
        const metrics = Object.fromEntries(Object.entries(input.metrics).map(([name, metric]) => {
          const values = metric.property ? group.objects.map(object => field(object, metric.property!)).filter(value => value !== null) : group.objects;
          if (metric.op === 'count') return [name, values.length];
          if (values.some(value => typeof value !== 'number' || !Number.isFinite(value))) throw new Conflict('Numeric aggregation requires finite numeric properties');
          const numbers = values as number[];
          let value: number | null = null;
          if (numbers.length) {
            if (metric.op === 'min') value = Math.min(...numbers);
            else if (metric.op === 'max') value = Math.max(...numbers);
            else { value = numbers.reduce((sum, item) => sum + item, 0); if (metric.op === 'avg') value /= numbers.length; }
            if (!Number.isFinite(value)) throw new Conflict('Numeric aggregation overflow');
          }
          return [name, value];
        }));
        return { group: group.keys, metrics };
      });
      return { count: all.length, items };
    };
    return existing ? aggregate(existing) : this.snapshot(access, aggregate);
  }
  async save(access: Access, model: PublishedOntology, raw: unknown) {
    const input = saveSetSchema.parse(raw);
    if (model.scenario) throw new Conflict('Save object sets against the live Ontology');
    access.require(model.document.id, 'view_definition', model.document.id);
    const fingerprint = digest(input);
    return this.snapshot(access, async client => {
      let targetOwner = input.organizationId ? orgScopeOwner(input.organizationId) : access.principal.owner;
      if (input.id && !input.organizationId) {
        const current = await this.saved(access, model, input.id, client);
        targetOwner = current.owner;
      }
      access.requireWriteScope(targetOwner, model.document.id);
      await assertActiveOrganizationMembers(this.db, targetOwner, input.readers, client, 'ObjectSet readers');
      await this.db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))', [this.db.lockKey('object-set', model.document.id, targetOwner, input.id ?? input.requestId)], client);
      if (input.id) {
        const existing = await this.saved(access, model, input.id, client);
        if (existing.owner !== targetOwner || !access.canWriteScope(existing.owner, model.document.id)) {
          throw new PermissionDenied('Only an authorized owner or organization editor can edit this object set');
        }
        if (existing.input_digest === fingerprint) return this.metadata(existing, access);
        if (Number(existing.revision) !== input.revision) throw new OptimisticLockConflict('Object set revision changed');
      } else {
        const prior = await this.db.query(`SELECT * FROM ${this.db.schema}.object_sets WHERE ontology=$1 AND owner=$2 AND request_id=$3`, [model.document.id, targetOwner, input.requestId], client);
        if (prior.rows[0]) {
          if (prior.rows[0].input_digest !== fingerprint) throw new Conflict('Object set request ID has different input');
          return this.metadata(prior.rows[0] as SavedRow, access);
        }
      }
      let stored = input.set;
      const saveScopes = parseOrgScopeOwner(targetOwner)
        ? [targetOwner, SHARED_PUBLIC_SCOPE]
        : targetOwner === SHARED_PUBLIC_SCOPE
          ? [SHARED_PUBLIC_SCOPE]
          : undefined;
      const plan = input.mode === 'dynamic' && !saveScopes ? await this.storedPlan(access, model, input.set, client, input.id) : undefined;
      if (!plan || !await new Objects(this.db, model, access, client).storedSetSelection(plan.query, plan.path)) {
        const objects = await this.resolve(access, model, input.set, client, input.id, saveScopes);
        if (input.mode === 'static') stored = { op: 'refs', objects: objects.map(object => object.ref) };
      }
      const result = input.id
        ? await this.db.query(`UPDATE ${this.db.schema}.object_sets SET name=$3,mode=$4,expression=$5,readers=$6,revision=revision+1,input_digest=$7,updated_at=now() WHERE id=$1 AND owner=$2 AND revision=$8 RETURNING *`, [input.id, targetOwner, input.name, input.mode, JSON.stringify(stored), JSON.stringify([...new Set(input.readers)]), fingerprint, input.revision], client)
        : await this.db.query(`INSERT INTO ${this.db.schema}.object_sets(id,ontology,owner,request_id,name,mode,expression,readers,input_digest) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING *`, [randomUUID(), model.document.id, targetOwner, input.requestId, input.name, input.mode, JSON.stringify(stored), JSON.stringify([...new Set(input.readers)]), fingerprint], client);
      if (!result.rows[0]) throw new OptimisticLockConflict('Object set revision changed');
      this.db.recordTouchedScope(client, targetOwner);
      return this.metadata(result.rows[0] as SavedRow, access);
    }, model);
  }
  async get(access: Access, model: PublishedOntology, id: string) {
    return this.snapshot(access, async client => this.metadata(await this.saved(access, model, id, client), access));
  }
  async list(access: Access, model: PublishedOntology, raw: unknown = {}) {
    const input = listSetsSchema.parse(raw);
    access.require(model.document.id, 'view_definition', model.document.id);
    return this.snapshot(access, async client => {
      const actor = access.actorOwner;
      const scopes = access.readableScopes;
      const result = await this.db.query(
        `SELECT * FROM ${this.db.schema}.object_sets
         WHERE ontology=$1 AND (owner=$2 OR owner=ANY($3::text[]) OR (readers ? $2 AND (owner NOT LIKE 'org:%' OR owner=ANY($3::text[])))) AND ($4::uuid IS NULL OR id>$4)
         ORDER BY id LIMIT $5`,
        [model.document.id, actor, scopes, input.cursor ?? null, input.limit + 1],
        client,
      );
      const rows = result.rows.slice(0, input.limit) as SavedRow[];
      return { items: rows.map(row => this.metadata(row, access)), cursor: result.rows.length > input.limit ? rows.at(-1)!.id : undefined };
    });
  }
  async remove(access: Access, model: PublishedOntology, id: string, revision: number) {
    z.number().int().positive().parse(revision);
    return this.snapshot(access, async client => {
      const row = await this.saved(access, model, id, client);
      if (!access.canWriteScope(row.owner, model.document.id)) throw new PermissionDenied('Only an authorized owner or organization editor can delete this object set');
      const result = await this.db.query(`DELETE FROM ${this.db.schema}.object_sets WHERE id=$1 AND owner=$2 AND revision=$3`, [row.id, row.owner, revision], client);
      if (!result.rowCount) throw new OptimisticLockConflict('Object set revision changed');
      this.db.recordTouchedScope(client, row.owner);
      return { id: row.id, deleted: true };
    });
  }
}
