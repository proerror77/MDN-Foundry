import { sseData } from './event-stream.js';
import type { ObjectData, ObjectRef, OntologyDocument } from '../ontology/schema.js';
import type { ActionBatchInput, ActionCall, ActionInput } from '../ontology/invocation.js';
import type {
  ActionLogInput,
  ActionLogEntry,
  AggregateSetBucket,
  AggregateSetInput,
  AggregateSetResult,
  EvaluateSetInput,
  EvaluateSetResult,
  ExecuteInterfaceActionInput,
  ExecuteInterfaceActionItem,
  ExecuteInterfaceActionResult,
  Query,
  SavedObjectSet,
  SaveSetInput,
  ScenarioComparison,
  ScenarioComparisonInput,
  ScenarioDerivedPropertyDiff,
  ScenarioImpactAnalysis,
  ScenarioImpactAnalysisInput,
  ScenarioImpactSummary,
  ScenarioMachineryTransition,
  ScenarioObjectDerivedImpact,
  ScenarioTrial,
  ScenarioTrialInput,
  SetExpressionWire,
  SetMetricSpec,
  SetQueryWire,
  SetTraverseStepWire,
} from './contracts.js';

export type {
  AggregateSetBucket,
  AggregateSetInput,
  AggregateSetResult,
  EvaluateSetInput,
  EvaluateSetResult,
  ExecuteInterfaceActionInput,
  ExecuteInterfaceActionItem,
  ExecuteInterfaceActionResult,
  SavedObjectSet,
  SaveSetInput,
  ScenarioComparison,
  ScenarioComparisonInput,
  ScenarioDerivedPropertyDiff,
  ScenarioImpactAnalysis,
  ScenarioImpactAnalysisInput,
  ScenarioImpactSummary,
  ScenarioMachineryTransition,
  ScenarioObjectDerivedImpact,
  ScenarioTrial,
  ScenarioTrialInput,
  SetExpressionWire,
  SetMetricSpec,
  SetQueryWire,
  SetTraverseStepWire,
};

export type { ActionInput } from '../ontology/invocation.js';
export type { ActionBatchInput, ActionCall, ActionLogInput, ActionLogEntry };

export interface OntologyHttpErrorOptions {
  requestId?: string;
  retryAfter?: string;
  headers?: Headers;
}

const MAX_DATE_MS = 8.64e15;

function retryAfterSecondsToIso(seconds: number): string | undefined {
  if (!Number.isFinite(seconds) || seconds < 0) return undefined;
  const targetMs = Date.now() + Math.ceil(seconds * 1000);
  if (!Number.isFinite(targetMs) || Math.abs(targetMs) > MAX_DATE_MS) return undefined;
  const date = new Date(targetMs);
  return Number.isNaN(date.getTime()) ? undefined : date.toISOString();
}

function normalizeRetryAfterHeader(header: string | null): string | undefined {
  if (!header) return undefined;
  const trimmed = header.trim();
  if (!trimmed) return undefined;
  if (/^\d+(?:\.\d+)?$/.test(trimmed)) {
    const seconds = Number(trimmed);
    const iso = retryAfterSecondsToIso(seconds);
    if (iso !== undefined) return iso;
    return undefined;
  }
  const parsed = Date.parse(trimmed);
  if (Number.isFinite(parsed) && Math.abs(parsed) <= MAX_DATE_MS) return new Date(parsed).toISOString();
  return trimmed;
}

export class OntologyHttpError extends Error {
  readonly requestId?: string;
  readonly retryAfter?: string;
  readonly retryAfterSeconds?: number;
  readonly code?: string;
  readonly retryable?: boolean;
  readonly details?: Record<string, unknown>;

  constructor(
    readonly status: number,
    readonly detail: unknown,
    options?: OntologyHttpErrorOptions,
  ) {
    const record = typeof detail === 'object' && detail !== null ? detail as Record<string, unknown> : undefined;
    const requestId = (typeof record?.requestId === 'string' && record.requestId ? record.requestId : undefined)
      ?? options?.requestId
      ?? options?.headers?.get('x-request-id')
      ?? undefined;
    const numericRetryAfter = typeof record?.retryAfter === 'number' && Number.isFinite(record.retryAfter) && record.retryAfter >= 0
      ? Math.ceil(record.retryAfter) || 0
      : undefined;
    const retryAfter = (typeof record?.retryAfter === 'string' && record.retryAfter ? record.retryAfter : undefined)
      ?? (numericRetryAfter !== undefined ? retryAfterSecondsToIso(numericRetryAfter) : undefined)
      ?? options?.retryAfter
      ?? normalizeRetryAfterHeader(options?.headers?.get('retry-after') ?? null);
    super(
      record && 'error' in record
        ? String(record.error)
        : `Ontology request failed (${status})`,
    );
    this.name = 'OntologyHttpError';
    if (requestId !== undefined) this.requestId = requestId;
    if (retryAfter !== undefined) this.retryAfter = retryAfter;
    if (numericRetryAfter !== undefined) this.retryAfterSeconds = numericRetryAfter;
    if (typeof record?.code === 'string' && record.code) this.code = record.code;
    if (typeof record?.retryable === 'boolean') this.retryable = record.retryable;
    if (record?.details && typeof record.details === 'object' && !Array.isArray(record.details)) {
      this.details = record.details as Record<string, unknown>;
    }
  }
}
export interface ClientOptions {
  baseUrl: string;
  token: string | (() => string | Promise<string>);
  ontology?: string;
  /** Optional default Organization ID forwarded on scoped query, SQL, function, action, describe, and service calls. */
  organization?: string;
  fetch?: typeof fetch;
}
export type ServiceCallOptions = AbortSignal | { signal?: AbortSignal; organization?: string };
export type QueryCallOptions = { scenarioId?: string; taskId?: string; organization?: string; signal?: AbortSignal };

export interface OntologyWatermarks {
  ontology: string;
  release: string;
  definitionDigest: string;
  introspectionSeq: number;
  watermarks: Record<string, number>;
  maxCommitSeq: number;
  watermarkToken: string;
}

export interface GetWatermarksOptions {
  /** Weak ETag (`watermarkToken`) for conditional revalidation; returns `null` on HTTP `304 Not Modified`. */
  ifNoneMatch?: string;
  /** Optional Organization ID override (also accepts `organization` or falls back to `client.organization`). */
  organizationId?: string;
  organization?: string;
  ontology?: string;
  signal?: AbortSignal;
}

export type ObjectSetSubscriptionEvent<T = ObjectData> =
  | { type: 'initial'; commit: string; ontology: string; objectType: string; items: T[] }
  | { type: 'added'; commit: string; object: T }
  | { type: 'modified'; commit: string; object: T; previousRevision?: number }
  | { type: 'removed'; commit: string; ref: ObjectRef; previousRevision?: number }
  | { type: 'heartbeat'; commit: string; timestamp: string }
  | { type: 'error'; code: string; message: string };

export interface ObjectSetSubscribeHandlers<T = ObjectData> {
  onInitial?: (event: Extract<ObjectSetSubscriptionEvent<T>, { type: 'initial' }>) => void | Promise<void>;
  onAdded?: (event: Extract<ObjectSetSubscriptionEvent<T>, { type: 'added' }>) => void | Promise<void>;
  onModified?: (event: Extract<ObjectSetSubscriptionEvent<T>, { type: 'modified' }>) => void | Promise<void>;
  onRemoved?: (event: Extract<ObjectSetSubscriptionEvent<T>, { type: 'removed' }>) => void | Promise<void>;
  onHeartbeat?: (event: Extract<ObjectSetSubscriptionEvent<T>, { type: 'heartbeat' }>) => void | Promise<void>;
  onEvent?: (event: ObjectSetSubscriptionEvent<T>) => void | Promise<void>;
  onError?: (error: Error) => void;
}

export interface ObjectSetSubscribeOptions {
  ontology?: string;
  organization?: string;
  scenarioId?: string;
  heartbeatMs?: number;
  pollIntervalMs?: number;
  maxBytes?: number;
  signal?: AbortSignal;
}

export interface ObjectSetSubscriptionHandle {
  /** Stop the subscription and close the underlying HTTP stream cleanly. */
  close(): void;
  /** Resolves once the SSE connection is established and the initial snapshot event has been delivered. */
  readonly ready: Promise<void>;
  /** Resolves when closed cleanly; rejects on unrecoverable stream or authorization error. */
  readonly done: Promise<void>;
}
export type GeoCrs = 'WGS84' | 'GCJ-02';
export type GeoPosition = [number, number];
export interface GeoPolygon {
  type: 'Polygon';
  coordinates: GeoPosition[][];
}
export interface GeoMultiPolygon {
  type: 'MultiPolygon';
  coordinates: GeoPosition[][][];
}
export type GeoPolygonInput = GeoPolygon | GeoMultiPolygon;
export interface GeoBBoxInput {
  crs: GeoCrs;
  minLat: number;
  minLng: number;
  maxLat: number;
  maxLng: number;
}
export interface GeoDistanceInput {
  crs: GeoCrs;
  lat: number;
  lng: number;
  meters: number;
}
export interface GeoPolygonFilterInput {
  crs: GeoCrs;
  polygon: GeoPolygonInput;
}
export type GeoIntersectsInput = GeoPolygonFilterInput | GeoBBoxInput;
export type QueryScalar = string | number | boolean | null;
export type QueryPredicate<Prop extends string = string> =
  | { op: 'all'; predicates: QueryPredicate<Prop>[] }
  | { op: 'any'; predicates: QueryPredicate<Prop>[] }
  | { op: 'not'; predicate: QueryPredicate<Prop> }
  | { op: 'eq' | 'ne' | 'contains'; property: Prop; value: QueryScalar }
  | { op: 'gt' | 'gte' | 'lt' | 'lte'; property: Prop; value: string | number }
  | { op: 'text' | 'regex'; property: Prop; value: string }
  | { op: 'in'; property: Prop; values: QueryScalar[] }
  | ({ op: 'withinBBox'; property: Prop } & GeoBBoxInput)
  | ({ op: 'withinDistanceMeters'; property: Prop } & GeoDistanceInput)
  | ({ op: 'withinPolygon'; property: Prop } & GeoPolygonFilterInput);

export type FieldFilterOperators<V = unknown> = {
  $eq?: Extract<V, QueryScalar> extends never ? QueryScalar : Extract<V, QueryScalar> | null;
  $ne?: Extract<V, QueryScalar> extends never ? QueryScalar : Extract<V, QueryScalar> | null;
  $gt?: Extract<V, string | number> extends never ? string | number : Extract<V, string | number>;
  $gte?: Extract<V, string | number> extends never ? string | number : Extract<V, string | number>;
  $lt?: Extract<V, string | number> extends never ? string | number : Extract<V, string | number>;
  $lte?: Extract<V, string | number> extends never ? string | number : Extract<V, string | number>;
  $in?: readonly (Extract<V, QueryScalar> extends never ? QueryScalar : Extract<V, QueryScalar> | null)[];
  $contains?: QueryScalar;
  $text?: string;
  $regex?: string;
  $near?: GeoDistanceInput;
  $withinDistanceMeters?: GeoDistanceInput;
  $within?: GeoPolygonFilterInput;
  $withinPolygon?: GeoPolygonFilterInput;
  $withinBox?: GeoBBoxInput;
  $withinBBox?: GeoBBoxInput;
  $bbox?: GeoBBoxInput;
  $intersects?: GeoIntersectsInput;
};

export type UntypedFilterExpression = {
  $and?: readonly UntypedFilterClause[];
  $or?: readonly UntypedFilterClause[];
  $not?: UntypedFilterClause;
  [property: string]:
    | QueryScalar
    | FieldFilterOperators
    | readonly UntypedFilterClause[]
    | UntypedFilterClause
    | undefined;
};
export type UntypedFilterClause = QueryPredicate | UntypedFilterExpression;

export type ObjectSetAllOptions = QueryCallOptions & {
  /** Maximum total objects. Defaults to 1,000. */
  maxObjects?: number;
  /** Maximum UTF-8 bytes of the serialized result array. Defaults to 4 MiB. */
  maxBytes?: number;
};

export class ObjectSetBudgetError extends Error {
  constructor(
    readonly budget: 'maxObjects' | 'maxBytes',
    readonly limit: number,
    readonly attempted: number,
  ) {
    super(`Object Set all() exceeded ${budget} (${attempted} > ${limit}). Use pages() or iterate() for incremental reads.`);
    this.name = 'ObjectSetBudgetError';
  }
}

const WIRE_PREDICATE_LEAF_OPS = new Set([
  'eq',
  'ne',
  'gt',
  'gte',
  'lt',
  'lte',
  'contains',
  'text',
  'regex',
  'in',
  'withinBBox',
  'withinDistanceMeters',
  'withinPolygon',
]);

function isScalar(value: unknown): value is QueryScalar {
  return value === null || typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean';
}

export function isWirePredicate(value: unknown): value is QueryPredicate {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false;
  const record = value as Record<string, unknown>;
  if (typeof record.op !== 'string') return false;
  if (record.op === 'all' || record.op === 'any') return Array.isArray(record.predicates);
  if (record.op === 'not') return Boolean(record.predicate && typeof record.predicate === 'object' && !Array.isArray(record.predicate));
  return WIRE_PREDICATE_LEAF_OPS.has(record.op) && typeof record.property === 'string';
}

export function geoNear<Prop extends string = string>(
  property: Prop,
  input: GeoDistanceInput,
): QueryPredicate<Prop> {
  return {
    op: 'withinDistanceMeters',
    property,
    crs: input.crs,
    lat: input.lat,
    lng: input.lng,
    meters: input.meters,
  };
}

export const geoWithinDistanceMeters = geoNear;

export function geoWithinBox<Prop extends string = string>(
  property: Prop,
  input: GeoBBoxInput,
): QueryPredicate<Prop> {
  return {
    op: 'withinBBox',
    property,
    crs: input.crs,
    minLat: input.minLat,
    minLng: input.minLng,
    maxLat: input.maxLat,
    maxLng: input.maxLng,
  };
}

export const geoWithinBBox = geoWithinBox;

export function geoWithinPolygon<Prop extends string = string>(
  property: Prop,
  input: GeoPolygonFilterInput,
): QueryPredicate<Prop> {
  return {
    op: 'withinPolygon',
    property,
    crs: input.crs,
    polygon: input.polygon,
  };
}

/**
 * Spatial intersection helper for Foundry geopoint properties: maps polygon regions to
 * `withinPolygon` and bounding boxes to `withinBBox` (inclusive of boundary edges).
 */
export function geoIntersects<Prop extends string = string>(
  property: Prop,
  input: GeoIntersectsInput,
): QueryPredicate<Prop> {
  if ('polygon' in input) return geoWithinPolygon(property, input);
  return geoWithinBox(property, input);
}

function compileFieldOperators(property: string, operators: Record<string, unknown>): QueryPredicate[] {
  const predicates: QueryPredicate[] = [];
  for (const [opKey, opVal] of Object.entries(operators)) {
    if (opVal === undefined) continue;
    switch (opKey) {
      case '$eq':
        predicates.push({ op: 'eq', property, value: opVal as QueryScalar });
        break;
      case '$ne':
        predicates.push({ op: 'ne', property, value: opVal as QueryScalar });
        break;
      case '$gt':
        predicates.push({ op: 'gt', property, value: opVal as string | number });
        break;
      case '$gte':
        predicates.push({ op: 'gte', property, value: opVal as string | number });
        break;
      case '$lt':
        predicates.push({ op: 'lt', property, value: opVal as string | number });
        break;
      case '$lte':
        predicates.push({ op: 'lte', property, value: opVal as string | number });
        break;
      case '$contains':
        predicates.push({ op: 'contains', property, value: opVal as QueryScalar });
        break;
      case '$text':
        predicates.push({ op: 'text', property, value: opVal as string });
        break;
      case '$regex':
        predicates.push({ op: 'regex', property, value: opVal as string });
        break;
      case '$in':
        if (!Array.isArray(opVal)) throw new Error(`$in operator on property "${property}" requires an array`);
        predicates.push({ op: 'in', property, values: [...(opVal as QueryScalar[])] });
        break;
      case '$near':
      case '$withinDistanceMeters':
        if (!opVal || typeof opVal !== 'object') throw new Error(`${opKey} operator on property "${property}" requires an object`);
        predicates.push(geoNear(property, opVal as GeoDistanceInput));
        break;
      case '$within':
      case '$withinPolygon':
        if (!opVal || typeof opVal !== 'object') throw new Error(`${opKey} operator on property "${property}" requires an object`);
        predicates.push(geoWithinPolygon(property, opVal as GeoPolygonFilterInput));
        break;
      case '$withinBox':
      case '$withinBBox':
      case '$bbox':
        if (!opVal || typeof opVal !== 'object') throw new Error(`${opKey} operator on property "${property}" requires an object`);
        predicates.push(geoWithinBox(property, opVal as GeoBBoxInput));
        break;
      case '$intersects':
        if (!opVal || typeof opVal !== 'object') throw new Error(`${opKey} operator on property "${property}" requires an object`);
        predicates.push(geoIntersects(property, opVal as GeoIntersectsInput));
        break;
      default:
        throw new Error(`Unsupported filter operator "${opKey}" on property "${property}"`);
    }
  }
  if (!predicates.length) {
    throw new Error(`Filter operator object on property "${property}" must specify at least one operator`);
  }
  return predicates;
}

export function compileQueryFilter(clause: UntypedFilterClause): QueryPredicate {
  if (!clause || typeof clause !== 'object' || Array.isArray(clause)) {
    throw new Error('Filter clause must be an object');
  }
  if (isWirePredicate(clause)) return clause;
  const predicates: QueryPredicate[] = [];
  for (const [key, value] of Object.entries(clause)) {
    if (value === undefined) continue;
    if (key === '$and') {
      if (!Array.isArray(value) || value.length === 0) {
        throw new Error('$and requires a non-empty array of filter clauses');
      }
      for (const item of value) {
        const compiled = compileQueryFilter(item as UntypedFilterClause);
        if (compiled.op === 'all') predicates.push(...compiled.predicates);
        else predicates.push(compiled);
      }
    } else if (key === '$or') {
      if (!Array.isArray(value) || value.length === 0) {
        throw new Error('$or requires a non-empty array of filter clauses');
      }
      predicates.push({
        op: 'any',
        predicates: value.map(item => compileQueryFilter(item as UntypedFilterClause)),
      });
    } else if (key === '$not') {
      predicates.push({
        op: 'not',
        predicate: compileQueryFilter(value as UntypedFilterClause),
      });
    } else if (key.startsWith('$')) {
      throw new Error(`Unsupported filter combinator: ${key}`);
    } else if (isScalar(value)) {
      predicates.push({ op: 'eq', property: key, value });
    } else if (typeof value === 'object' && !Array.isArray(value)) {
      predicates.push(...compileFieldOperators(key, value as Record<string, unknown>));
    } else {
      throw new Error(`Invalid filter value for property "${key}"`);
    }
  }
  if (!predicates.length) {
    throw new Error('Filter expression must specify at least one condition');
  }
  return predicates.length === 1 ? predicates[0]! : { op: 'all', predicates };
}

export function combineQueryPredicates(
  existing: QueryPredicate | undefined,
  next: QueryPredicate,
): QueryPredicate {
  if (!existing) return next;
  const left = existing.op === 'all' ? existing.predicates : [existing];
  const right = next.op === 'all' ? next.predicates : [next];
  return { op: 'all', predicates: [...left, ...right] };
}

export function splitWhereAndFilter(
  input: Record<string, unknown>,
): { where?: Record<string, QueryScalar>; filter?: QueryPredicate } {
  const where: Record<string, QueryScalar> = {};
  const complex: Record<string, unknown> = {};
  let hasWhere = false;
  let hasComplex = false;
  for (const [key, value] of Object.entries(input)) {
    if (value === undefined) continue;
    if (!key.startsWith('$') && isScalar(value)) {
      where[key] = value;
      hasWhere = true;
    } else {
      complex[key] = value;
      hasComplex = true;
    }
  }
  return {
    ...(hasWhere ? { where } : {}),
    ...(hasComplex ? { filter: compileQueryFilter(complex as UntypedFilterExpression) } : {}),
  };
}

function unwrapClauses<C>(clauses: readonly (C | readonly C[])[]): C[] {
  if (clauses.length === 1 && Array.isArray(clauses[0])) {
    return [...clauses[0]];
  }
  return clauses as C[];
}

export function filterAnd(
  ...clauses: [readonly UntypedFilterClause[]] | UntypedFilterClause[]
): QueryPredicate {
  const list = unwrapClauses<UntypedFilterClause>(clauses);
  if (!list.length) throw new Error('filterAnd() requires at least one filter clause');
  const predicates: QueryPredicate[] = [];
  for (const clause of list) {
    const compiled = compileQueryFilter(clause);
    if (compiled.op === 'all') predicates.push(...compiled.predicates);
    else predicates.push(compiled);
  }
  return predicates.length === 1 ? predicates[0]! : { op: 'all', predicates };
}

export function filterOr(
  ...clauses: [readonly UntypedFilterClause[]] | UntypedFilterClause[]
): QueryPredicate {
  const list = unwrapClauses<UntypedFilterClause>(clauses);
  if (!list.length) throw new Error('filterOr() requires at least one filter clause');
  return { op: 'any', predicates: list.map(compileQueryFilter) };
}

export function filterNot(clause: UntypedFilterClause): QueryPredicate {
  return { op: 'not', predicate: compileQueryFilter(clause) };
}

export interface QueryResult<T = ObjectData> {
  items: T[];
  cursor?: string;
}
export interface OntologySqlOptions {
  parameters?: Record<string, string | number | boolean | null>;
  scenarioId?: string;
  organization?: string;
  maxRows?: number;
  timeoutMs?: number;
  explain?: boolean;
  ontology?: string;
  signal?: AbortSignal;
}
export interface OntologySqlReadEvidence {
  ontology: string;
  release: string;
  objectTypes: string[];
  interfaces: string[];
  linkTypes: string[];
  scenarioId: string | null;
}
export interface OntologySqlResult {
  columns: { name: string; dataType: string }[];
  rows: Record<string, unknown>[];
  rowCount: number;
  truncated: boolean;
  executionMs: number;
  explainPlan?: string;
  readEvidence: OntologySqlReadEvidence;
}
export interface ScenarioInfo {
  id: string;
  name: string;
  revision: number;
  state: string;
  expiresAt: string;
}
export interface ScenarioInspection extends ScenarioInfo {
  review?: { reviewers: string[]; canInvite: boolean };
  objects: {
    ref: ObjectRef;
    before: Record<string, unknown> | null;
    after: Record<string, unknown> | null;
    editedFields?: string[];
    conflict: boolean;
  }[];
  links: { type: string; from: ObjectRef; to: ObjectRef; removed: boolean; conflict: boolean }[];
}
export interface ScenarioReview<Memory = unknown> extends Pick<ScenarioInspection, 'id' | 'name' | 'revision' | 'objects' | 'links'> {
  conflicts: boolean;
  snapshot: string;
  commit?: {
    action: string;
    input: Record<string, unknown>;
    effects: { name: string; handler: string; payload: Record<string, unknown> }[];
  };
  evidence?: { ref: ObjectRef; revision: number }[];
  evidenceVersion?: string;
  evidenceChanged?: boolean;
  decisionMemory?: Memory;
}
export interface ScenarioReviewItem {
  id: string;
  name: string;
  revision: number;
  conflicts: boolean;
  evidenceChanged?: boolean;
  approved: boolean;
}
export interface ScenarioInput {
  requestId: string;
  name: string;
  description?: string;
  ttlSeconds?: number;
  kind?: 'persisted' | 'temporary';
  sessionId?: string;
}
/** Authenticated HTTP client. Credentials are supplied by the host and remain in its control. */
export interface SolutionEvaluationPins {
  evaluationPlanDigest: string;
  evaluationPolicyDigest: string;
  evaluationSuites: { id: string; revision: number; trialDigest: string; set?: { id: string; revision: number; digest: string } }[];
}

export class OntologyClient {
  private readonly base: URL;
  private readonly fetcher: typeof fetch;
  constructor(private readonly options: ClientOptions) {
    this.base = new URL(options.baseUrl.endsWith('/') ? options.baseUrl : options.baseUrl + '/');
    if (!['https:', 'http:'].includes(this.base.protocol))
      throw new Error('Ontology URL must use HTTP or HTTPS');
    this.fetcher = options.fetch ?? globalThis.fetch;
  }
  get ontology() {
    return this.options.ontology;
  }
  get organization() {
    return this.options.organization;
  }
  /** Returns a new client sharing configuration & credentials, scoped to the given Organization (or private scope if omitted). */
  withOrganization(organization?: string): OntologyClient {
    return new OntologyClient({ ...this.options, organization });
  }
  async request<T>(path: string, body?: unknown, signal?: AbortSignal, headers?: Record<string,string>): Promise<T> {
    const url = new URL(path, this.base);
    if (url.origin !== this.base.origin || !url.pathname.startsWith(this.base.pathname))
      throw new Error('Request must target the configured gateway');
    const token = typeof this.options.token === 'function' ? await this.options.token() : this.options.token;
    const response = await this.fetcher(url, {
      method: body === undefined ? 'GET' : 'POST',
      headers: {
        ...headers,
        Authorization: `Bearer ${token}`,
        Accept: 'application/json',
        ...(body === undefined ? {} : { 'Content-Type': 'application/json' }),
      },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal,
    });
    const text = await response.text();
    let value: unknown;
    try {
      value = text ? JSON.parse(text) : null;
    } catch {
      throw new OntologyHttpError(response.status, { error: 'Ontology response was not JSON' }, { headers: response.headers });
    }
    if (!response.ok) throw new OntologyHttpError(response.status, value, { headers: response.headers });
    return value as T;
  }
  query<T = ObjectData>(
    query: Query,
    options: QueryCallOptions = {},
  ): Promise<QueryResult<T>> {
    const { signal, organization, ...scope } = options;
    const org = organization ?? this.options.organization;
    return this.request(
      'ontology/query',
      { query, ontology: this.ontology, ...(org !== undefined ? { organization: org } : {}), ...scope },
      signal,
    );
  }
  objectSet<T = ObjectData>(type: string): ObjectSet<T> {
    return new ObjectSet<T>(this, { type });
  }
  async *objectSetEvents<T = ObjectData>(
    query: Query,
    options: ObjectSetSubscribeOptions = {},
  ): AsyncGenerator<ObjectSetSubscriptionEvent<T>, void> {
    const token = typeof this.options.token === 'function' ? await this.options.token() : this.options.token;
    const org = options.organization ?? this.options.organization;
    const targetOntology = options.ontology ?? this.ontology ?? 'Eigos';
    const response = await this.fetcher(
      new URL(`api/v2/ontologies/${encodeURIComponent(targetOntology)}/object-sets/subscribe`, this.base),
      {
        method: 'POST',
        signal: options.signal,
        headers: {
          Authorization: `Bearer ${token}`,
          Accept: 'text/event-stream',
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({
          query,
          ...(org !== undefined ? { organization: org } : {}),
          ...(options.scenarioId !== undefined ? { scenarioId: options.scenarioId } : {}),
          ...(options.heartbeatMs !== undefined ? { heartbeatMs: options.heartbeatMs } : {}),
          ...(options.pollIntervalMs !== undefined ? { pollIntervalMs: options.pollIntervalMs } : {}),
        }),
      },
    );
    if (!response.ok) {
      throw new OntologyHttpError(response.status, await response.json().catch(() => ({})), { headers: response.headers });
    }
    const maxBytes = options.maxBytes ?? (64 * 1024 * 1024);
    for await (const raw of sseData(response, maxBytes)) {
      let parsed: unknown;
      try {
        parsed = JSON.parse(raw);
      } catch {
        throw new Error('ObjectSet subscription stream returned invalid JSON');
      }
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
        throw new Error('ObjectSet subscription stream returned invalid event payload');
      }
      const event = parsed as ObjectSetSubscriptionEvent<T>;
      if (
        event.type !== 'initial'
        && event.type !== 'added'
        && event.type !== 'modified'
        && event.type !== 'removed'
        && event.type !== 'heartbeat'
        && event.type !== 'error'
      ) {
        continue;
      }
      yield event;
      if (event.type === 'error') {
        throw new Error(`ObjectSet subscription error (${event.code}): ${event.message}`);
      }
    }
  }
  subscribeObjectSet<T = ObjectData>(
    query: Query,
    handlers: ObjectSetSubscribeHandlers<T>,
    options: ObjectSetSubscribeOptions = {},
  ): ObjectSetSubscriptionHandle {
    const internalController = new AbortController();
    const externalSignal = options.signal;
    const onExternalAbort = () => internalController.abort(externalSignal?.reason);
    if (externalSignal) {
      if (externalSignal.aborted) {
        internalController.abort(externalSignal.reason);
      } else {
        externalSignal.addEventListener('abort', onExternalAbort, { once: true });
      }
    }
    let resolveReady!: () => void;
    let rejectReady!: (err: unknown) => void;
    let readySettled = false;
    const ready = new Promise<void>((resolve, reject) => {
      resolveReady = () => {
        if (!readySettled) {
          readySettled = true;
          resolve();
        }
      };
      rejectReady = (err: unknown) => {
        if (!readySettled) {
          readySettled = true;
          reject(err);
        }
      };
    });
    // Prevent unhandledRejection when caller only awaits `done` and does not observe `ready`.
    ready.catch(() => {});

    const done = (async () => {
      try {
        for await (const event of this.objectSetEvents<T>(query, { ...options, signal: internalController.signal })) {
          await handlers.onEvent?.(event);
          if (event.type === 'initial') {
            await handlers.onInitial?.(event);
            resolveReady();
          } else if (event.type === 'added') {
            await handlers.onAdded?.(event);
          } else if (event.type === 'modified') {
            await handlers.onModified?.(event);
          } else if (event.type === 'removed') {
            await handlers.onRemoved?.(event);
          } else if (event.type === 'heartbeat') {
            await handlers.onHeartbeat?.(event);
          }
        }
        resolveReady();
      } catch (error) {
        if (internalController.signal.aborted) {
          resolveReady();
          return;
        }
        const err = error instanceof Error ? error : new Error(String(error));
        rejectReady(err);
        handlers.onError?.(err);
        throw err;
      } finally {
        externalSignal?.removeEventListener('abort', onExternalAbort);
      }
    })();

    if (handlers.onError) {
      // Prevent Node unhandledRejection crash for fire-and-forget callback subscribers; `await handle.done` still rejects.
      done.catch(() => {});
    }

    return {
      close: () => {
        internalController.abort();
      },
      ready,
      done,
    };
  }
  sql(query: string, options: OntologySqlOptions = {}): Promise<OntologySqlResult> {
    const { signal, ontology, organization, ...rest } = options;
    const org = organization ?? this.options.organization;
    const targetOntology = ontology ?? this.ontology ?? 'Eigos';
    return this.request<OntologySqlResult>(
      `api/v2/ontologies/${encodeURIComponent(targetOntology)}/sql/query`,
      { query, ...(org !== undefined ? { organization: org } : {}), ...rest },
      signal,
    );
  }
  async *evaluateStream<T>(
    name: string,
    input: Record<string, unknown>,
    options: { scenarioId?: string; taskId?: string; organization?: string; signal?: AbortSignal } = {},
  ): AsyncGenerator<{ type: 'chunk'; text: string } | { type: 'result'; value: T }> {
    const token = typeof this.options.token === 'function' ? await this.options.token() : this.options.token;
    const org = options.organization ?? this.options.organization;
    const response = await this.fetcher(new URL('ontology/functions', this.base), {
      method: 'POST',
      signal: options.signal,
      headers: { Authorization: `Bearer ${token}`, Accept: 'text/event-stream', 'Content-Type': 'application/json' },
      body: JSON.stringify({
        function: name,
        input,
        ontology: this.ontology,
        ...(org !== undefined ? { organization: org } : {}),
        taskId: options.taskId,
        scenarioId: options.scenarioId,
      }),
    });
    if (!response.ok) throw new OntologyHttpError(response.status, await response.json().catch(() => ({})), { headers: response.headers });
    for await (const raw of sseData(response, 16 << 20)) {
      let item: unknown;
      try {
        item = JSON.parse(raw);
      } catch {
        throw new Error('Function stream failed');
      }
      if (item && typeof item === 'object' && !Array.isArray(item)) {
        const record = item as Record<string, unknown>;
        if (record.type === 'chunk' && typeof record.text === 'string') {
          yield { type: 'chunk', text: record.text };
          continue;
        }
        if (record.type === 'result' && Object.hasOwn(record, 'value')) {
          yield { type: 'result', value: record.value as T };
          return;
        }
      }
      throw new Error('Function stream failed');
    }
    throw new Error('Incomplete Function stream');
  }
  evaluate<T>(
    name: string,
    input: Record<string, unknown>,
    options: { scenarioId?: string; taskId?: string; organization?: string; signal?: AbortSignal } = {},
  ): Promise<T> {
    const { signal, organization, ...scope } = options;
    const org = organization ?? this.options.organization;
    return this.request(
      'ontology/functions',
      { function: name, input, ontology: this.ontology, ...(org !== undefined ? { organization: org } : {}), ...scope },
      signal,
    );
  }
  apply(input: ActionInput, options: { scenarioId?: string; organization?: string; signal?: AbortSignal } = {}): Promise<ObjectRef> {
    const { signal, organization, ...scope } = options;
    const org = organization ?? this.options.organization;
    return this.request(
      'ontology/actions',
      { ...input, ontology: this.ontology, ...(org !== undefined ? { organization: org } : {}), ...scope },
      signal,
    );
  }
  validateAction(input: ActionCall, signal?: AbortSignal) {
    return this.service<{ valid: true; phase: 'submission'; action: string; release: string }>('validate_action', input, signal);
  }
  applyActionBatch(input: ActionBatchInput, signal?: AbortSignal) {
    return this.service<{ release: string; items: { requestId: string; result: ObjectRef }[] }>('apply_action_batch', input, signal);
  }
  listActionLog(input: ActionLogInput = {}, signal?: AbortSignal) {
    return this.service<QueryResult<ActionLogEntry> & { release: string }>('list_action_log', input, signal);
  }
  service<T>(operation: string, input: Record<string, unknown>, options?: ServiceCallOptions): Promise<T> {
    const isSignal = options instanceof AbortSignal;
    const signal = isSignal ? options : options?.signal;
    const org = isSignal ? this.options.organization : (options?.organization ?? this.options.organization);
    const payload: Record<string, unknown> = { ...input, _ontology: this.ontology };
    if (org !== undefined && !Object.hasOwn(payload, '_organization')) {
      payload._organization = org;
    }
    return this.request(
      `ontology/services/${encodeURIComponent(operation)}`,
      payload,
      signal,
    );
  }
  async createScenario(input: ScenarioInput, signal?: AbortSignal): Promise<ScenarioClient> {
    const result = await this.request<{ id: string }>(
      'ontology/scenarios',
      { ...input, ontology: this.ontology },
      signal,
    );
    return this.scenario(result.id, input.sessionId);
  }
  compareScenarios(input: ScenarioComparisonInput, signal?: ServiceCallOptions) {
    return this.service<ScenarioComparison>('compare_scenarios', input as unknown as Record<string, unknown>, signal);
  }
  analyzeScenarioImpact(input: ScenarioImpactAnalysisInput, options?: ServiceCallOptions) {
    return this.service<ScenarioImpactAnalysis>('analyze_scenario_impact', input as unknown as Record<string, unknown>, options);
  }
  evaluateSet<T = ObjectData>(input: EvaluateSetInput, options?: ServiceCallOptions) {
    return this.service<EvaluateSetResult<T>>('evaluate_set', input as unknown as Record<string, unknown>, options);
  }
  aggregateSet<M extends Record<string, SetMetricSpec> = Record<string, SetMetricSpec>>(
    input: AggregateSetInput<string, M>,
    options?: ServiceCallOptions,
  ) {
    return this.service<AggregateSetResult<M>>('aggregate_set', input as unknown as Record<string, unknown>, options);
  }
  saveSet(input: SaveSetInput, options?: ServiceCallOptions) {
    return this.service<SavedObjectSet>('save_set', input as unknown as Record<string, unknown>, options);
  }
  getSet(id: string, options?: ServiceCallOptions) {
    return this.service<SavedObjectSet>('get_set', { id }, options);
  }
  listSets(input: { cursor?: string; limit?: number } = {}, options?: ServiceCallOptions) {
    return this.service<QueryResult<SavedObjectSet>>('list_sets', input, options);
  }
  deleteSet(id: string, options?: ServiceCallOptions) {
    return this.service<{ id: string; deleted: boolean }>('delete_set', { id }, options);
  }
  executeInterfaceAction(input: ExecuteInterfaceActionInput, options?: ServiceCallOptions) {
    return this.service<ExecuteInterfaceActionResult>(
      'execute_interface_action',
      input as unknown as Record<string, unknown>,
      options,
    );
  }
  trialScenarios(input: ScenarioTrialInput, signal?: AbortSignal) {
    return this.service<ScenarioTrial>('trial_scenarios', input, signal);
  }
  pendingScenarioReviews(page = 1, signal?: AbortSignal) {
    return this.service<{ items: ScenarioReviewItem[]; nextPage?: number }>('pending_scenario_reviews', { page }, signal);
  }
  scenario(id: string, sessionId?: string) {
    return new ScenarioClient(this, id, sessionId);
  }
  describe(options?: ServiceCallOptions) {
    const isSignal = options instanceof AbortSignal;
    const signal = isSignal ? options : options?.signal;
    const org = isSignal ? this.options.organization : (options?.organization ?? this.options.organization);
    const params = new URLSearchParams();
    if (this.ontology) params.set('ontology', this.ontology);
    if (org !== undefined) params.set('organization', org);
    return this.request<OntologyDocument>(
      'ontology' + (params.size ? '?' + params : ''),
      undefined,
      signal,
    );
  }
  getWatermarks(
    options?: Omit<GetWatermarksOptions, 'ifNoneMatch'> & { ifNoneMatch?: undefined },
  ): Promise<OntologyWatermarks>;
  getWatermarks(options: GetWatermarksOptions): Promise<OntologyWatermarks | null>;
  async getWatermarks(options?: GetWatermarksOptions): Promise<OntologyWatermarks | null> {
    if (
      options?.organizationId !== undefined
      && options?.organization !== undefined
      && options.organizationId !== options.organization
    ) {
      throw new Error('Conflicting organization and organizationId options');
    }
    const org = options?.organizationId ?? options?.organization ?? this.options.organization;
    const targetOntology = options?.ontology ?? this.ontology;
    const params = new URLSearchParams();
    if (targetOntology) params.set('ontology', targetOntology);
    if (org !== undefined) params.set('organizationId', org);
    const path = 'ontology/watermarks' + (params.size ? '?' + params : '');
    const url = new URL(path, this.base);
    if (url.origin !== this.base.origin || !url.pathname.startsWith(this.base.pathname)) {
      throw new Error('Request must target the configured gateway');
    }
    const token = typeof this.options.token === 'function' ? await this.options.token() : this.options.token;
    const response = await this.fetcher(url, {
      method: 'GET',
      headers: {
        Authorization: `Bearer ${token}`,
        Accept: 'application/json',
        ...(options?.ifNoneMatch !== undefined ? { 'If-None-Match': options.ifNoneMatch } : {}),
      },
      signal: options?.signal,
    });
    if (response.status === 304) {
      return null;
    }
    const text = await response.text();
    let value: unknown;
    try {
      value = text ? JSON.parse(text) : null;
    } catch {
      throw new OntologyHttpError(response.status, { error: 'Ontology response was not JSON' }, { headers: response.headers });
    }
    if (!response.ok) throw new OntologyHttpError(response.status, value, { headers: response.headers });
    return value as OntologyWatermarks;
  }
  async listScenarios(cursor?: string, signal?: AbortSignal): Promise<QueryResult<ScenarioInfo>> {
    const parameters = new URLSearchParams();
    if (this.ontology) parameters.set('ontology', this.ontology);
    if (cursor) parameters.set('cursor', cursor);
    const result = await this.request<
      QueryResult<{ id: string; name: string; revision: string | number; state: string; expiresAt?: string; expires_at: string }>
    >('ontology/scenarios' + (parameters.size ? '?' + parameters : ''), undefined, signal);
    return {
      ...result,
      items: result.items.map((row) => ({
        id: row.id,
        name: row.name,
        revision: Number(row.revision),
        state: row.state,
        expiresAt: row.expiresAt ?? row.expires_at,
      })),
    };
  }
  async openSession(ttlSeconds = 3600, signal?: AbortSignal) {
    return this.service<{ id: string; expiresAt: string }>('open_scenario_session', { ttlSeconds }, signal);
  }
  closeSession(sessionId: string, signal?: AbortSignal) {
    return this.service<{ sessionId: string; closed: boolean }>(
      'close_scenario_session',
      { sessionId },
      signal,
    );
  }
  undo(originalRequestId: string, requestId: string, signal?: AbortSignal) {
    return this.service<{
      requestId: string;
      originalRequestId: string;
      result: ObjectRef;
      externalEffectsReversed: false;
    }>('undo_action', { originalRequestId, requestId }, signal);
  }

  // --- Organizations (0.9.0+) ---
  createOrganization<T = Record<string, unknown>>(
    input: { id: string; displayName: string; description?: string | null; members?: { memberOwner: string; role: 'viewer' | 'editor' | 'admin' }[] },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('create_organization', input, options);
  }
  getOrganization<T = Record<string, unknown>>(organizationId: string, options?: ServiceCallOptions) {
    return this.service<T>('get_organization', { organizationId }, options);
  }
  listOrganizations<T = Record<string, unknown>>(input: { includeSuspended?: boolean } = {}, options?: ServiceCallOptions) {
    return this.service<T[]>('list_organizations', input, options);
  }
  listOrganizationMembers<T = Record<string, unknown>>(organizationId: string, options?: ServiceCallOptions) {
    return this.service<T[]>('list_organization_members', { organizationId }, options);
  }
  setOrganizationMember<T = Record<string, unknown>>(
    input: { organizationId: string; memberOwner: string; role: 'viewer' | 'editor' | 'admin' },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('set_organization_member', input, options);
  }
  removeOrganizationMember<T = Record<string, unknown>>(
    input: { organizationId: string; memberOwner: string },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('remove_organization_member', input, options);
  }
  setOrganizationStatus<T = Record<string, unknown>>(
    input: { organizationId: string; status: 'active' | 'suspended' },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('set_organization_status', input, options);
  }

  // --- D1: Data Connections, Input Snapshots, Pipelines, Quarantine, Lineage & Sync Schedules ---
  registerDataConnection<T = Record<string, unknown>>(input: Record<string, unknown>, options?: ServiceCallOptions) {
    return this.service<T>('register_data_connection', input, options);
  }
  listDataConnections<T = Record<string, unknown>>(options?: ServiceCallOptions) {
    return this.service<{ items: T[] }>('list_data_connections', {}, options);
  }
  probeDataConnection<T = Record<string, unknown>>(connectionName: string, options?: ServiceCallOptions) {
    return this.service<T>('probe_data_connection', { connectionName }, options);
  }
  captureInputSnapshot<T = Record<string, unknown>>(
    input: { connectionName: string; observedAt?: string; watermarkFrom?: string; watermarkTo?: string; maxRows?: number; classification?: Record<string, unknown> },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('capture_input_snapshot', input, options);
  }
  listInputSnapshots<T = Record<string, unknown>>(connectionName?: string, options?: ServiceCallOptions) {
    return this.service<{ items: T[] }>('list_input_snapshots', connectionName ? { connectionName } : {}, options);
  }
  previewInputSnapshot<T = Record<string, unknown>>(input: { snapshotId: string; limit?: number }, options?: ServiceCallOptions) {
    return this.service<T>('preview_input_snapshot', input, options);
  }
  registerPipeline<T = Record<string, unknown>>(input: Record<string, unknown>, options?: ServiceCallOptions) {
    return this.service<T>('register_pipeline', input, options);
  }
  getPipeline<T = Record<string, unknown>>(pipelineId: string, options?: ServiceCallOptions) {
    return this.service<T>('get_pipeline', { pipelineId }, options);
  }
  listPipelines<T = Record<string, unknown>>(options?: ServiceCallOptions) {
    return this.service<{ items: T[] }>('list_pipelines', {}, options);
  }
  previewPipeline<T = Record<string, unknown>>(
    input: { pipelineId: string; inputSnapshots: Record<string, string>; sampleLimit?: number },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('preview_pipeline', input, options);
  }
  runPipeline<T = Record<string, unknown>>(
    input: { pipelineId: string; inputSnapshots: Record<string, string>; mode?: 'full' | 'incremental'; observedAt?: string; stream?: string },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('run_pipeline', input, options);
  }
  getObjectSyncStatus(input: { installationId: string; objectType: string }, options?: ServiceCallOptions) {
    return this.service<{
      state: 'unknown' | 'waiting' | 'applied' | 'failed' | 'canceled' | 'partial' | 'no_change' | 'unavailable' | 'aborted' | 'build_failed' | 'superseded';
      capturedAt: string | null; visibleAsOf: string | null;
    }>('get_object_sync_status', input, options);
  }
  getPipelineBuild<T = Record<string, unknown>>(buildId: string, options?: ServiceCallOptions) {
    return this.service<T>('get_pipeline_build', { buildId }, options);
  }
  listPipelineBuilds<T = Record<string, unknown>>(input: { pipelineId?: string; limit?: number } = {}, options?: ServiceCallOptions) {
    return this.service<{ items: T[] }>('list_pipeline_builds', input, options);
  }
  upsertObject<T = Record<string, unknown>>(
    input: {
      type: string;
      id?: string;
      uniqueKeyName?: string;
      uniqueKeyFields?: string[];
      properties: Record<string, unknown>;
      onUnchanged?: 'noop' | 'touch';
      mode?: 'replace' | 'merge';
      scope?: string;
    },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('upsert_object', input, options);
  }
  upsertObjects<T = Record<string, unknown>>(
    input: {
      items: Array<{
        type: string;
        id?: string;
        uniqueKeyName?: string;
        uniqueKeyFields?: string[];
        properties: Record<string, unknown>;
        onUnchanged?: 'noop' | 'touch';
        mode?: 'replace' | 'merge';
        scope?: string;
      }>;
      quarantineInvalidRows?: boolean;
      sourceKind?: 'pipeline' | 'ingest' | 'indexer' | 'upsert';
      sourceId?: string;
      datasource?: string;
    },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('upsert_objects', input, options);
  }
  listQuarantinedRows<T = Record<string, unknown>>(
    buildIdOrFilter: string | {
      buildId?: string;
      sourceKind?: 'pipeline' | 'ingest' | 'indexer' | 'upsert';
      sourceId?: string;
      objectType?: string;
      datasource?: string;
      status?: 'quarantined' | 'open' | 'replayed' | 'dismissed';
      state?: 'open' | 'replayed' | 'dismissed';
      rowKey?: string;
      limit?: number;
    } = {},
    options?: ServiceCallOptions,
  ) {
    const payload = typeof buildIdOrFilter === 'string' ? { buildId: buildIdOrFilter } : buildIdOrFilter;
    return this.service<{ items: T[] }>('list_quarantined_rows', payload, options);
  }
  getQuarantinedRow<T = Record<string, unknown>>(id: string, options?: ServiceCallOptions) {
    return this.service<T>('get_quarantined_row', { id }, options);
  }
  replayQuarantinedRow<T = Record<string, unknown>>(
    input: {
      id: string;
      patch?: Record<string, unknown>;
      properties?: Record<string, unknown>;
      uniqueKeyName?: string;
      uniqueKeyFields?: string[];
      onUnchanged?: 'noop' | 'touch';
      resolutionNote?: string;
    },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('replay_quarantined_row', input, options);
  }
  dismissQuarantinedRow<T = Record<string, unknown>>(
    input: { id: string; resolutionNote?: string },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('dismiss_quarantined_row', input, options);
  }
  replayQuarantinedRows<T = Record<string, unknown>>(
    input: { quarantinedRowIds: string[]; patches?: Record<string, Record<string, unknown>>; pipelineId?: string; observedAt?: string; resolutionNote?: string },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('replay_quarantined_rows', input, options);
  }
  traceObjectLineage<T = Record<string, unknown>>(object: ObjectRef, options?: ServiceCallOptions) {
    return this.service<T>('trace_object_lineage', { object }, options);
  }
  tracePropertyLineage<T = Record<string, unknown>>(objectType: string, property: string, options?: ServiceCallOptions) {
    return this.service<T>('trace_property_lineage', { objectType, property }, options);
  }
  configurePipelineSyncSchedule<T = Record<string, unknown>>(
    input: {
      pipelineId: string;
      intervalSeconds?: number;
      dailyAt?: string;
      timezone?: string;
      mode?: 'full' | 'incremental';
      enabled?: boolean;
      startImmediately?: boolean;
      skipUnchanged?: boolean;
      pauseOnFatalHttpStatuses?: number[];
      pauseOnFailClosedHeader?: boolean;
    },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('configure_pipeline_sync_schedule', input, options);
  }
  listPipelineSyncSchedules<T = Record<string, unknown>>(options?: ServiceCallOptions) {
    return this.service<{ items: T[] }>('list_pipeline_sync_schedules', {}, options);
  }
  setPipelineSyncScheduleEnabled<T = Record<string, unknown>>(
    input: { pipelineId: string; enabled: boolean },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('set_pipeline_sync_schedule_enabled', input, options);
  }

  // --- D2: Cross-Layer Candidate Bundles, Impact Analysis, Sample Diff & Activation Gate ---
  getBundlePolicy<T = { ontology: string; requiredPolicies: { policy: string; evaluatorKind?: string }[] }>(options?: ServiceCallOptions) {
    return this.service<T>('get_bundle_policy', {}, options);
  }
  setBundlePolicy<T = Record<string, unknown>>(
    input: {
      requiredPolicies: (Record<string, unknown> | string)[];
      trustedEvaluators?: Record<string, unknown>;
      requireDistinctFromCreator?: boolean;
      enforcedArtifactKinds?: string[];
      enforcedChangeClasses?: string[];
    },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('set_bundle_policy', input, options);
  }
  createCandidateBundle<T = Record<string, unknown>>(input: Record<string, unknown>, options?: ServiceCallOptions) {
    return this.service<T>('create_candidate_bundle', input, options);
  }
  getCandidateBundle<T = Record<string, unknown>>(bundleDigest: string, options?: ServiceCallOptions) {
    return this.service<T>('get_candidate_bundle', { bundleDigest }, options);
  }
  listCandidateBundles<T = Record<string, unknown>>(
    input: { state?: 'draft' | 'evaluated' | 'approved' | 'superseded'; limit?: number } = {},
    options?: ServiceCallOptions,
  ) {
    return this.service<{ items: T[] }>('list_candidate_bundles', input, options);
  }
  supersedeCandidateBundle<T = Record<string, unknown>>(bundleDigest: string, options?: ServiceCallOptions) {
    return this.service<T>('supersede_candidate_bundle', { bundleDigest }, options);
  }
  recordBundleEvaluation<T = Record<string, unknown>>(input: Record<string, unknown>, options?: ServiceCallOptions) {
    return this.service<T>('record_bundle_evaluation', input, options);
  }
  evaluateBundleGate<T = Record<string, unknown>>(
    input: { bundleDigest: string; requiredPolicies?: ({ policy: string; evaluatorKind?: string } | string)[] },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('evaluate_bundle_gate', input, options);
  }
  simulateBundleGate<T = Record<string, unknown>>(
    input: { bundleDigest: string; requiredPolicies: ({ policy: string; evaluatorKind?: string } | string)[] },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('simulate_bundle_gate', input, options);
  }
  verifyInterfaceCompatibility<T = Record<string, unknown>>(
    input: { candidateDocument: Record<string, unknown>; baselineDocument?: Record<string, unknown> },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('verify_interface_compatibility', input, options);
  }
  diffCandidateBundles<T = Record<string, unknown>>(
    input: { baseBundleDigest: string; targetBundleDigest: string },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('diff_candidate_bundles', input, options);
  }
  getBundleDeliveryProvenance<T = Record<string, unknown>>(bundleDigest: string, options?: ServiceCallOptions) {
    return this.service<T>('get_bundle_delivery_provenance', { bundleDigest }, options);
  }
  registerComputeEndpoint<T = Record<string, unknown>>(input: Record<string, unknown>, options?: ServiceCallOptions) {
    return this.service<T>('register_compute_endpoint', input, options);
  }
  listComputeEndpoints<T = Record<string, unknown>>(
    input: { kind?: string; status?: string; name?: string; limit?: number } = {},
    options?: ServiceCallOptions,
  ) {
    return this.service<{ items: T[] }>('list_compute_endpoints', input, options);
  }
  setComputeEndpointStatus<T = Record<string, unknown>>(
    input: { endpointId: string; status: 'active' | 'deprecated' | 'disabled' },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('set_compute_endpoint_status', input, options);
  }
  probeComputeEndpoint<T = Record<string, unknown>>(
    input: { endpointId?: string; endpointName?: string; name?: string; endpointVersion?: string; version?: string; timeoutMs?: number },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('probe_compute_endpoint', input, options);
  }
  invokeComputeEndpoint<T = Record<string, unknown>>(
    input: { endpointId?: string; name?: string; version?: string; functionName?: string; input: Record<string, unknown>; idempotencyKey?: string },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('invoke_compute_endpoint', input, options);
  }
  getComputeInvocation<T = Record<string, unknown>>(
    invocationId: string,
    options?: AbortSignal | { signal?: AbortSignal; organization?: string; includeOutcomes?: boolean },
  ) {
    const isSignal = options instanceof AbortSignal;
    const includeOutcomes = isSignal ? undefined : options?.includeOutcomes;
    const svcOpts: ServiceCallOptions | undefined = isSignal
      ? options
      : options
        ? { signal: options.signal, organization: options.organization }
        : undefined;
    return this.service<T>(
      'get_compute_invocation',
      includeOutcomes !== undefined ? { invocationId, includeOutcomes } : { invocationId },
      svcOpts,
    );
  }
  listComputeInvocations<T = Record<string, unknown>>(
    input: {
      endpointId?: string;
      endpointName?: string;
      endpointVersion?: string;
      modelArtifactDigest?: string;
      status?: 'pending' | 'queued' | 'running' | 'succeeded' | 'failed' | 'unknown';
      sinceCreatedAt?: string;
      untilCreatedAt?: string;
      cursor?: string;
      limit?: number;
    } = {},
    options?: ServiceCallOptions,
  ) {
    return this.service<{ items: T[]; cursor?: string }>('list_compute_invocations', input, options);
  }
  completeComputeInvocation<T = Record<string, unknown>>(
    input: { invocationId: string; status: 'succeeded' | 'failed'; result?: unknown; error?: string; callbackId?: string; externalJobId?: string },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('complete_compute_invocation', input, options);
  }
  reconcileComputeInvocation<T = Record<string, unknown>>(
    input: { invocationId: string; status: 'queued' | 'running' | 'succeeded' | 'failed'; result?: unknown; error?: string; callbackId?: string; externalJobId?: string },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('reconcile_compute_invocation', input, options);
  }
  registerTrainingRun<T = Record<string, unknown>>(input: Record<string, unknown>, options?: ServiceCallOptions) {
    return this.service<T>('register_training_run', input, options);
  }
  completeTrainingRun<T = Record<string, unknown>>(input: Record<string, unknown>, options?: ServiceCallOptions) {
    return this.service<T>('complete_training_run', input, options);
  }
  getTrainingRun<T = Record<string, unknown>>(trainingRunId: string, options?: ServiceCallOptions) {
    return this.service<T>('get_training_run', { trainingRunId }, options);
  }
  listTrainingRuns<T = Record<string, unknown>>(
    input: { modelName?: string; targetVersion?: string; status?: string; limit?: number } = {},
    options?: ServiceCallOptions,
  ) {
    return this.service<{ items: T[] }>('list_training_runs', input, options);
  }
  registerModelArtifact<T = Record<string, unknown>>(input: Record<string, unknown>, options?: ServiceCallOptions) {
    return this.service<T>('register_model_artifact', input, options);
  }
  getModelArtifact<T = Record<string, unknown>>(
    input: { artifactId?: string; artifactDigest?: string; modelName?: string; modelVersion?: string },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('get_model_artifact', input, options);
  }
  listModelArtifacts<T = Record<string, unknown>>(
    input: { modelName?: string; modelVersion?: string; artifactKind?: string; artifactDigest?: string; trainingRunId?: string; limit?: number } = {},
    options?: ServiceCallOptions,
  ) {
    return this.service<{ items: T[] }>('list_model_artifacts', input, options);
  }
  bindEndpointModel<T = Record<string, unknown>>(input: Record<string, unknown>, options?: ServiceCallOptions) {
    return this.service<T>('bind_endpoint_model', input, options);
  }
  rollbackEndpointModel<T = Record<string, unknown>>(input: Record<string, unknown>, options?: ServiceCallOptions) {
    return this.service<T>('rollback_endpoint_model', input, options);
  }
  listEndpointModelBindings<T = Record<string, unknown>>(
    input: { endpointId?: string; endpointName?: string; endpointVersion?: string; artifactDigest?: string; modelName?: string; modelVersion?: string; bindingStatus?: string; bundleDigest?: string; limit?: number } = {},
    options?: ServiceCallOptions,
  ) {
    return this.service<{ items: T[] }>('list_endpoint_model_bindings', input, options);
  }
  recordComputeOutcome<T = Record<string, unknown>>(input: Record<string, unknown>, options?: ServiceCallOptions) {
    return this.service<T>('record_compute_outcome', input, options);
  }
  listComputeOutcomes<T = Record<string, unknown>>(
    input: {
      invocationId?: string;
      endpointId?: string;
      endpointName?: string;
      modelArtifactDigest?: string;
      modelName?: string;
      modelVersion?: string;
      outcomeLabel?: string;
      linkedObjectType?: string;
      linkedObjectId?: string;
      decisionId?: string;
      sinceObservedAt?: string;
      untilObservedAt?: string;
      beforeObservedAt?: string;
      cursor?: string;
      limit?: number;
    } = {},
    options?: ServiceCallOptions,
  ) {
    return this.service<{ items: T[]; cursor?: string }>('list_compute_outcomes', input, options);
  }
  summarizeComputeOutcomes<T = Record<string, unknown>>(
    input: {
      endpointId?: string;
      endpointName?: string;
      endpointVersion?: string;
      modelArtifactDigest?: string;
      modelName?: string;
      modelVersion?: string;
      sinceObservedAt?: string;
      untilObservedAt?: string;
      baselineModelArtifactDigest?: string;
    },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('summarize_compute_outcomes', input, options);
  }
  analyzeChangeImpact<T = Record<string, unknown>>(input: Record<string, unknown>, options?: ServiceCallOptions) {
    return this.service<T>('analyze_change_impact', input, options);
  }
  compareSampleBuilds<T = Record<string, unknown>>(input: Record<string, unknown>, options?: ServiceCallOptions) {
    return this.service<T>('compare_sample_builds', input, options);
  }
  listResources<T = Record<string, unknown>>(
    input: { kinds?: string[]; query?: string; limit?: number; cursor?: string; ontologyRelease?: string } = {},
    options?: ServiceCallOptions,
  ) {
    return this.service<{ ontology: string; ontologyRelease: string; owner: string; items: T[]; cursor?: string }>(
      'list_resources',
      input,
      options,
    );
  }
  resourceLineage<T = Record<string, unknown>>(
    input: { rid: string; direction?: 'upstream' | 'downstream' | 'both'; maxDepth?: number; maxNodes?: number; ontologyRelease?: string },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('resource_lineage', input, options);
  }

  // --- D4a: Parameterized Solution Packages & Multi-Customer Installation ---
  resolveSolutionForCustomer<T = Record<string, unknown>>(
    input: { package: Record<string, unknown>; overlay: Record<string, unknown> },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('resolve_solution_for_customer', input, options);
  }
  installSolutionPackage<T = Record<string, unknown>>(
    input: { package: Record<string, unknown>; overlay: Record<string, unknown> },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('install_solution_package', input, options);
  }
  alignSolutionInstallation<T = Record<string, unknown>>(
    input: {
      installationId: string; expectedInstallationRelease: string; expectedLiveRelease: string; expectedLiveRuntimeId: string;
      package: Record<string, unknown>; overlay: Record<string, unknown>;
    },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('align_solution_installation', input, options);
  }
  getSolutionInstallationAlignment<T = Record<string, unknown>>(installationId: string, options?: ServiceCallOptions) {
    return this.service<{ alignment: T | null }>('get_solution_installation_alignment', { installationId }, options);
  }
  prepareSolutionRollback<T = Record<string, unknown>>(
    input: { installationId: string; expectedRelease: string; expectedBundleDigest: string; targetRelease: string; expectedRuntimeId: string } & Partial<SolutionEvaluationPins>,
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('prepare_solution_rollback', input, options);
  }
  prepareSolutionUpgrade<T = Record<string, unknown>>(
    input: { package: Record<string, unknown>; overlay: Record<string, unknown> } & Partial<SolutionEvaluationPins>,
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('prepare_solution_upgrade', input, options);
  }
  activateSolutionUpgrade<T = Record<string, unknown>>(
    input: string | { installationId: string; evaluationEvidenceIds: string[] }, options?: ServiceCallOptions,
  ) {
    return this.service<T>('activate_solution_upgrade', typeof input === 'string' ? { installationId: input } : input, options);
  }
  getSolutionInstallation<T = Record<string, unknown>>(installationId: string, options?: ServiceCallOptions) {
    return this.service<T>('get_solution_installation', { installationId }, options);
  }
  listSolutionInstallJobs<T = Record<string, unknown>>(
    input: { targetOntology?: string; customerId?: string; solutionId?: string } = {},
    options?: ServiceCallOptions,
  ) {
    return this.service<{ items: T[] }>('list_solution_install_jobs', input, options);
  }
  listSolutionInstallations<T = Record<string, unknown>>(
    input: { customerId?: string; solutionId?: string } = {},
    options?: ServiceCallOptions,
  ) {
    return this.service<{ items: T[] }>('list_solution_installations', input, options);
  }
  listAppliedComponents<T = Record<string, unknown>>(
    input: { kind?: 'function' | 'overlay'; product?: string } = {},
    options?: ServiceCallOptions,
  ) {
    return this.service<{ items: T[] }>('list_applied_components', input, options);
  }
  listSchemaMigrations<T = Record<string, unknown>>(options?: ServiceCallOptions) {
    return this.service<{ items: T[] }>('list_schema_migrations', {}, options);
  }

  // --- Cross-System Execution Trace ---
  recordTraceCorrelation<T = Record<string, unknown>>(input: Record<string, unknown>, options?: ServiceCallOptions) {
    return this.service<T>('record_trace_correlation', input, options);
  }
  executionTrace<T = Record<string, unknown>>(
    input: { taskId?: string; requestId?: string; externalRunId?: string; pipelineBuildId?: string; after?: string; limit?: number },
    options?: ServiceCallOptions,
  ) {
    return this.service<T>('execution_trace', input, options);
  }
}

export class ScenarioClient {
  constructor(
    private readonly client: OntologyClient,
    readonly id: string,
    readonly sessionId?: string,
  ) {}
  query<T = ObjectData>(query: Query, signal?: AbortSignal) {
    return this.client.query<T>(query, { scenarioId: this.id, signal });
  }
  sql(query: string, options: Omit<OntologySqlOptions, 'scenarioId'> = {}): Promise<OntologySqlResult> {
    return this.client.sql(query, { ...options, scenarioId: this.id });
  }
  evaluate<T>(name: string, input: Record<string, unknown>, signal?: AbortSignal) {
    return this.client.evaluate<T>(name, input, { scenarioId: this.id, signal });
  }
  apply(input: ActionInput, signal?: AbortSignal) {
    return this.client.apply(input, { scenarioId: this.id, signal });
  }
  inspect(signal?: AbortSignal) {
    const search = this.client.ontology ? '?ontology=' + encodeURIComponent(this.client.ontology) : '';
    return this.client.request<ScenarioInspection>(
      `ontology/scenarios/${encodeURIComponent(this.id)}${search}`,
      undefined,
      signal,
    );
  }
  analyzeImpact(
    input: Omit<ScenarioImpactAnalysisInput, 'scenarioId'> = {},
    options?: ServiceCallOptions,
  ) {
    return this.client.analyzeScenarioImpact({ ...input, scenarioId: this.id }, options);
  }
  discard(revision: number, signal?: AbortSignal) {
    return this.client.request<ScenarioInfo>(
      `ontology/scenarios/${encodeURIComponent(this.id)}/discard`,
      { revision, ontology: this.client.ontology },
      signal,
    );
  }
  share(revision: number, readers: string[], signal?: AbortSignal) {
    return this.client.service<{ id: string; revision: number; readers: string[] }>(
      'share_scenario',
      { id: this.id, revision, readers },
      signal,
    );
  }
  rebase(revision: number, signal?: AbortSignal) {
    return this.client.service<{ id: string; revision: number }>('rebase_scenario', { id: this.id, revision }, signal);
  }
  inviteReviewers(revision: number, reviewers: string[], signal?: AbortSignal) {
    return this.client.service<{ id: string; revision: number; reviewers: string[] }>(
      'invite_scenario_reviewers', { id: this.id, revision, reviewers }, signal,
    );
  }
  inspectReview<Memory = unknown>(signal?: AbortSignal) {
    return this.client.service<ScenarioReview<Memory>>('inspect_scenario_review', { id: this.id }, signal);
  }
  approveReview(revision: number, snapshot: string, options?: AbortSignal | { signal?: AbortSignal; decision: Record<string,unknown> }) {
    const review: { signal?: AbortSignal; decision?: Record<string,unknown> } =
      options && 'decision' in options ? options : { signal: options };
    return this.client.service<{ id: string; revision: number; reviewer: string; approved: true }>(
      'approve_scenario_review', { id: this.id, revision, snapshot, decision: review.decision }, review.signal,
    );
  }
  rejectReview(revision: number, snapshot: string, signal?: AbortSignal) {
    return this.client.service<{ id: string; revision: number; reviewer: string; rejected: true }>(
      'reject_scenario_review', { id: this.id, revision, snapshot }, signal,
    );
  }
  /** Authorize one exact published merge. Its input must target the revision created by this submission. */
  submitForMerge(revision: number, reviewers: string[], merge: { action:string; input:Record<string,unknown> }, requestId: string, signal?: AbortSignal) {
    return this.client.apply({action:'SubmitScenarioReviewForMerge', requestId, input:{id:this.id,revision,reviewers,merge}}, {signal});
  }
  approveAndMerge(revision: number, snapshot: string, requestId: string,
    options: { signal?: AbortSignal; decision?: Record<string,unknown> } = {}) {
    return this.client.apply({action:'ApproveAndMergeScenarioReview', requestId,
      input:{id:this.id,revision,snapshot,...(options.decision ? {decision:options.decision} : {})}}, {signal:options.signal});
  }
  /** Merge Actions conventionally bind scenarioId and the explicitly reviewed revision. */
  merge(
    action: string,
    requestId: string,
    revision: number,
    input: Record<string, unknown> = {},
    signal?: AbortSignal,
  ) {
    return this.client.apply(
      { action, requestId, input: { ...input, scenarioId: this.id, revision } },
      { signal },
    );
  }
  closeSession(signal?: AbortSignal) {
    if (!this.sessionId) throw new Error('This scenario is not attached to a temporary session');
    return this.client.closeSession(this.sessionId, signal);
  }
}

/** Fluent, immutable ObjectSet query & set-algebra builder over OntologyClient. */
export class ObjectSet<T = ObjectData> {
  constructor(
    private readonly client: OntologyClient,
    private readonly spec: Query,
    private readonly expr?: SetExpressionWire,
  ) {}

  private baseExpression(): SetExpressionWire {
    if (this.expr) return structuredClone(this.expr);
    const { limit: _limit, cursor: _cursor, select: _select, ...setQuery } = this.spec;
    return { op: 'query', query: structuredClone(setQuery) };
  }

  private withPredicate(where: Record<string, QueryScalar> | undefined, filter: QueryPredicate | undefined): ObjectSet<T> {
    if (this.expr) {
      if (!this.spec.type) throw new Error('Filtering a composed ObjectSet requires a known target type');
      const filterNode: SetExpressionWire = {
        op: 'query',
        query: {
          type: this.spec.type,
          ...(where && Object.keys(where).length ? { where } : {}),
          ...(filter ? { filter } : {}),
        },
      };
      return new ObjectSet<T>(
        this.client,
        { type: this.spec.type, ...(this.spec.limit !== undefined ? { limit: this.spec.limit } : {}), ...(this.spec.cursor !== undefined ? { cursor: this.spec.cursor } : {}) },
        { op: 'intersection', sets: [this.baseExpression(), filterNode] },
      );
    }
    const mergedWhere = where ? { ...(this.spec.where ?? {}), ...where } : this.spec.where;
    const mergedFilter = filter
      ? combineQueryPredicates(this.spec.filter as QueryPredicate | undefined, filter)
      : this.spec.filter;
    return new ObjectSet<T>(this.client, {
      ...this.spec,
      ...(mergedWhere !== undefined ? { where: mergedWhere } : {}),
      ...(mergedFilter !== undefined ? { filter: mergedFilter } : {}),
    });
  }

  where(where: UntypedFilterExpression): ObjectSet<T> {
    const { where: nextWhere, filter: nextFilter } = splitWhereAndFilter(where as Record<string, unknown>);
    return this.withPredicate(nextWhere, nextFilter);
  }

  filter(filter: UntypedFilterClause): ObjectSet<T> {
    const compiled = compileQueryFilter(filter);
    return this.withPredicate(undefined, compiled);
  }

  whereAnd(...clauses: [readonly UntypedFilterClause[]] | UntypedFilterClause[]): ObjectSet<T> {
    return this.filter(filterAnd(...clauses));
  }

  and(...clauses: [readonly UntypedFilterClause[]] | UntypedFilterClause[]): ObjectSet<T> {
    return this.whereAnd(...clauses);
  }

  whereOr(...clauses: [readonly UntypedFilterClause[]] | UntypedFilterClause[]): ObjectSet<T> {
    return this.filter(filterOr(...clauses));
  }

  or(...clauses: [readonly UntypedFilterClause[]] | UntypedFilterClause[]): ObjectSet<T> {
    return this.whereOr(...clauses);
  }

  whereNot(clause: UntypedFilterClause): ObjectSet<T> {
    return this.filter(filterNot(clause));
  }

  not(clause: UntypedFilterClause): ObjectSet<T> {
    return this.whereNot(clause);
  }

  near(property: string, input: GeoDistanceInput): ObjectSet<T> {
    return this.filter(geoNear(property, input));
  }

  withinDistanceMeters(property: string, input: GeoDistanceInput): ObjectSet<T> {
    return this.near(property, input);
  }

  within(property: string, input: GeoPolygonFilterInput): ObjectSet<T> {
    return this.filter(geoWithinPolygon(property, input));
  }

  withinPolygon(property: string, input: GeoPolygonFilterInput): ObjectSet<T> {
    return this.within(property, input);
  }

  withinBox(property: string, input: GeoBBoxInput): ObjectSet<T> {
    return this.filter(geoWithinBox(property, input));
  }

  withinBBox(property: string, input: GeoBBoxInput): ObjectSet<T> {
    return this.withinBox(property, input);
  }

  bbox(property: string, input: GeoBBoxInput): ObjectSet<T> {
    return this.withinBox(property, input);
  }

  /** Spatial intersection predicate (polygon -> withinPolygon, bbox -> withinBBox). */
  intersects(property: string, input: GeoIntersectsInput): ObjectSet<T> {
    return this.filter(geoIntersects(property, input));
  }

  orderBy(orderBy: NonNullable<Query['orderBy']>): ObjectSet<T> {
    return new ObjectSet<T>(this.client, { ...this.spec, orderBy }, this.expr);
  }

  select(select: string[]): ObjectSet<T> {
    return new ObjectSet<T>(this.client, { ...this.spec, select }, this.expr);
  }

  limit(limit: number): ObjectSet<T> {
    return new ObjectSet<T>(this.client, { ...this.spec, limit }, this.expr);
  }

  cursor(cursor: string): ObjectSet<T> {
    return new ObjectSet<T>(this.client, { ...this.spec, cursor }, this.expr);
  }

  from(object: ObjectRef, link: string, as?: string): ObjectSet<T> {
    if (this.expr) throw new Error('from() applies only to a root query ObjectSet; use pivotTo() for chained traversal');
    return new ObjectSet<T>(this.client, {
      ...this.spec,
      from: { object, link, ...(as ? { as } : {}) },
    });
  }

  /** Traverse a link across the entire ObjectSet (Palantir OSDK `pivotTo` / `searchAround`). */
  pivotTo<Next = ObjectData>(
    link: string,
    options: { as?: string; targetType?: string; frontierLimit?: number } = {},
  ): ObjectSet<Next> {
    const base = this.baseExpression();
    const step: SetTraverseStepWire = { link, ...(options.as ? { as: options.as } : {}) };
    const nextExpr: SetExpressionWire =
      base.op === 'traverse'
      && base.path.length < 8
      && base.frontierLimit === undefined
      && options.frontierLimit === undefined
        ? { op: 'traverse', set: base.set, path: [...base.path, step] }
        : {
            op: 'traverse',
            set: base,
            ...(options.frontierLimit !== undefined ? { frontierLimit: options.frontierLimit } : {}),
            path: [step],
          };
    return new ObjectSet<Next>(this.client, { type: options.targetType ?? '' }, nextExpr);
  }

  /** Alias of `pivotTo` matching Palantir OSDK `searchAround`. */
  searchAround<Next = ObjectData>(
    link: string,
    options: { as?: string; targetType?: string; frontierLimit?: number } = {},
  ): ObjectSet<Next> {
    return this.pivotTo<Next>(link, options);
  }

  union(...others: ObjectSet<T>[]): ObjectSet<T> {
    if (!others.length) return this;
    return new ObjectSet<T>(
      this.client,
      { type: this.spec.type },
      { op: 'union', sets: [this.baseExpression(), ...others.map(other => other.toExpression())] },
    );
  }

  intersect(...others: ObjectSet<T>[]): ObjectSet<T> {
    if (!others.length) return this;
    return new ObjectSet<T>(
      this.client,
      { type: this.spec.type },
      { op: 'intersection', sets: [this.baseExpression(), ...others.map(other => other.toExpression())] },
    );
  }

  subtract(other: ObjectSet<T>): ObjectSet<T> {
    return new ObjectSet<T>(
      this.client,
      { type: this.spec.type },
      { op: 'difference', left: this.baseExpression(), right: other.toExpression() },
    );
  }

  toQuery(): Query {
    if (this.expr) throw new Error('Composed ObjectSet uses SetExpression algebra; call toExpression() instead of toQuery()');
    return structuredClone(this.spec);
  }

  toExpression(): SetExpressionWire {
    return this.baseExpression();
  }

  async aggregate<M extends Record<string, SetMetricSpec> = Record<string, SetMetricSpec>>(
    spec: { groupBy?: string[]; metrics: M; view?: string; scenarioId?: string },
    options?: ServiceCallOptions,
  ): Promise<AggregateSetResult<M>> {
    return this.client.aggregateSet<M>(
      {
        set: this.baseExpression(),
        ...(spec.view !== undefined ? { view: spec.view } : {}),
        ...(spec.groupBy !== undefined ? { groupBy: spec.groupBy } : {}),
        metrics: spec.metrics,
        ...(spec.scenarioId !== undefined ? { scenarioId: spec.scenarioId } : {}),
      },
      options,
    );
  }

  async count(options?: QueryCallOptions): Promise<number> {
    const res = await this.client.aggregateSet(
      {
        set: this.baseExpression(),
        metrics: { count: { op: 'count' } },
        ...(options?.scenarioId !== undefined ? { scenarioId: options.scenarioId } : {}),
      },
      { signal: options?.signal, organization: options?.organization },
    );
    return res.items[0]?.metrics.count ?? 0;
  }

  save(
    input: Omit<SaveSetInput, 'set'> & { mode?: 'static' | 'dynamic' },
    options?: ServiceCallOptions,
  ): Promise<SavedObjectSet> {
    return this.client.saveSet(
      {
        ...input,
        mode: input.mode ?? 'dynamic',
        set: this.baseExpression(),
      },
      options,
    );
  }

  fetch(options?: QueryCallOptions): Promise<QueryResult<T>> {
    if (!this.expr) return this.client.query<T>(this.spec, options);
    return this.client.evaluateSet<T>(
      {
        set: this.baseExpression(),
        ...(this.spec.limit !== undefined ? { limit: this.spec.limit } : {}),
        ...(this.spec.cursor !== undefined ? { cursor: this.spec.cursor } : {}),
        ...(options?.scenarioId !== undefined ? { scenarioId: options.scenarioId } : {}),
      },
      { signal: options?.signal, organization: options?.organization },
    );
  }

  /** Yield each page on demand, including empty pages with a continuation cursor. */
  async *pages(options?: QueryCallOptions): AsyncGenerator<QueryResult<T>, void> {
    let cursor = this.spec.cursor;
    let checkpoint = cursor;
    let checkpointInterval = 1;
    let steps = 0;
    for (;;) {
      options?.signal?.throwIfAborted();
      const page = this.expr
        ? await this.client.evaluateSet<T>(
            {
              set: this.baseExpression(),
              ...(this.spec.limit !== undefined ? { limit: this.spec.limit } : {}),
              ...(cursor !== undefined ? { cursor } : {}),
              ...(options?.scenarioId !== undefined ? { scenarioId: options.scenarioId } : {}),
            },
            { signal: options?.signal, organization: options?.organization },
          )
        : await this.client.query<T>(
            cursor === undefined ? this.spec : { ...this.spec, cursor },
            options,
          );
      options?.signal?.throwIfAborted();
      const next = page.cursor;
      if (next) {
        if (next === cursor || next === checkpoint) throw new Error('Object Set pagination cursor did not advance');
        if (++steps === checkpointInterval) {
          checkpoint = next;
          checkpointInterval *= 2;
          steps = 0;
        }
      }
      yield page;
      if (!next) return;
      cursor = next;
    }
  }

  /** Yield individual objects in page order, fetching a new page only when needed. */
  async *iterate(options?: QueryCallOptions): AsyncGenerator<T, void> {
    for await (const page of this.pages(options)) {
      for (const item of page.items) {
        options?.signal?.throwIfAborted();
        yield item;
      }
    }
  }

  /** Collect a complete result within both budgets or reject with ObjectSetBudgetError. */
  async all({
    maxObjects = 1000,
    maxBytes = 4 * 1024 * 1024,
    ...options
  }: ObjectSetAllOptions = {}): Promise<T[]> {
    if (!Number.isSafeInteger(maxObjects) || maxObjects < 0) throw new RangeError('maxObjects must be a non-negative safe integer');
    if (!Number.isSafeInteger(maxBytes) || maxBytes < 2) throw new RangeError('maxBytes must be a safe integer of at least 2');
    const items: T[] = [];
    const encoder = new TextEncoder();
    let bytes = 2;
    for await (const item of this.iterate(options)) {
      const count = items.length + 1;
      if (count > maxObjects) throw new ObjectSetBudgetError('maxObjects', maxObjects, count);
      bytes += encoder.encode(JSON.stringify(item)).byteLength + (items.length ? 1 : 0);
      if (bytes > maxBytes) throw new ObjectSetBudgetError('maxBytes', maxBytes, bytes);
      items.push(item);
    }
    return items;
  }

  /** Stream real-time ObjectSet subscription events as an async generator. */
  events(options?: ObjectSetSubscribeOptions): AsyncGenerator<ObjectSetSubscriptionEvent<T>, void> {
    return this.client.objectSetEvents<T>(this.spec, options);
  }

  /** Subscribe to live initial/added/modified/removed/heartbeat ObjectSet events via SSE. */
  subscribe(
    handlers: ObjectSetSubscribeHandlers<T>,
    options?: ObjectSetSubscribeOptions,
  ): ObjectSetSubscriptionHandle {
    return this.client.subscribeObjectSet<T>(this.spec, handlers, options);
  }
}
