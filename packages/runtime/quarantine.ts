import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { jcsDigest } from '../core/canonical-json.js';
import { Conflict, InvalidInput, NotFound, PermissionDenied, requireScope } from '../core/identity.js';
import { classificationSchema, combineClassification, type Classification } from '../ontology/classification.js';
import type { ObjectData } from '../ontology/schema.js';
import { validator } from '../ontology/model.js';
import { Access, type Permission } from './access.js';
import type { Database, Sql } from './database.js';
import type { PublishedOntology } from './published-ontology.js';
import type { Objects, UpsertOnUnchanged } from './objects.js';
import type { ConcurrentIndexSpec } from './online-migration.js';

export const QUARANTINE_SOURCE_KINDS = ['pipeline', 'ingest', 'indexer', 'upsert'] as const;
export type QuarantineSourceKind = (typeof QUARANTINE_SOURCE_KINDS)[number];

export const quarantineSourceKindSchema = z.enum(QUARANTINE_SOURCE_KINDS);
export const quarantineStateSchema = z.enum(['open', 'replayed', 'dismissed']);
export const quarantineStatusSchema = z.enum(['quarantined', 'replayed', 'dismissed']);
export const quarantineStatusFilterSchema = z.enum(['quarantined', 'open', 'replayed', 'dismissed']);

export const QUARANTINED_ROWS_SOURCE_KIND_CHECK = `source_kind IN ('pipeline', 'ingest', 'indexer', 'upsert')`;

export const QUARANTINED_ROWS_EXPAND_COLUMNS = [
  { column: 'tenant_id', definition: `text NOT NULL DEFAULT ''` },
  { column: 'source_kind', definition: `text NOT NULL DEFAULT 'pipeline'` },
  { column: 'source_id', definition: 'text' },
  { column: 'object_type', definition: 'text' },
  { column: 'row_key', definition: 'text' },
  { column: 'observed_at', definition: 'timestamptz' },
  { column: 'attempt_count', definition: 'integer NOT NULL DEFAULT 1' },
  { column: 'first_seen_at', definition: 'timestamptz NOT NULL DEFAULT now()' },
  { column: 'last_seen_at', definition: 'timestamptz NOT NULL DEFAULT now()' },
  { column: 'resolved_by', definition: 'text' },
] as const;

export const QUARANTINED_ROWS_EXPAND_INDEXES: readonly ConcurrentIndexSpec[] = [
  {
    name: 'quarantined_rows_operator_idx',
    table: 'quarantined_rows',
    definition: '(owner, ontology, state, created_at DESC)',
  },
  {
    name: 'quarantined_rows_source_idx',
    table: 'quarantined_rows',
    definition: '(owner, ontology, source_kind, object_type, state)',
  },
  {
    name: 'quarantined_rows_row_key_idx',
    table: 'quarantined_rows',
    definition: `(owner, ontology, source_kind, object_type, row_key) WHERE row_key IS NOT NULL AND state = 'open'`,
  },
];

export const MAX_QUARANTINE_PAYLOAD_BYTES = 16_384;
const SENSITIVE_KEY_PATTERN = /(password|passwd|secret|token|api[_-]?key|authorization|cookie|private[_-]?key|credential)/i;

// PostgreSQL text and JSONB reject NUL and unpaired UTF-16 surrogates. In
// Unicode mode a valid surrogate pair is a single code point outside this range.
const invalidPostgresText = /[\u0000\uD800-\uDFFF]/u;
export function hasValidPostgresText(input: unknown): boolean {
  const pending = [input];
  const seen = new WeakSet<object>();
  while (pending.length) {
    const value = pending.pop();
    if (typeof value === 'string' && invalidPostgresText.test(value)) return false;
    if (!value || typeof value !== 'object' || seen.has(value)) continue;
    seen.add(value);
    for (const [key, child] of Object.entries(value)) {
      if (invalidPostgresText.test(key)) return false;
      pending.push(child);
    }
  }
  return true;
}

function sanitizeValue(value: unknown, depth: number, seen: WeakSet<object>): unknown {
  if (value === null || value === undefined) return value === undefined ? null : null;
  if (typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') return Number.isFinite(value) ? value : String(value);
  if (typeof value === 'bigint') return value.toString();
  if (value instanceof Date) return value.toISOString();
  if (depth > 8) return '[TRUNCATED_DEPTH]';
  if (Array.isArray(value)) {
    if (seen.has(value)) return '[CIRCULAR]';
    seen.add(value);
    const out = value.slice(0, 200).map(item => sanitizeValue(item, depth + 1, seen));
    if (value.length > 200) out.push(`[+${value.length - 200} items truncated]`);
    return out;
  }
  if (typeof value === 'object') {
    if (seen.has(value)) return '[CIRCULAR]';
    seen.add(value);
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
      if (k === '__proto__' || k === 'constructor' || k === 'prototype') continue;
      if (SENSITIVE_KEY_PATTERN.test(k)) {
        out[k] = '[REDACTED]';
      } else {
        out[k] = sanitizeValue(v, depth + 1, seen);
      }
    }
    return out;
  }
  return String(value);
}

/**
 * Sanitizes and bounds a malformed row payload for safe durable persistence in `quarantined_rows`.
 * Strips prototype-pollution keys, redacts secret-like keys, breaks cycles, and caps serialized bytes.
 */
export function sanitizeQuarantinePayload(raw: unknown, maxBytes = MAX_QUARANTINE_PAYLOAD_BYTES): Record<string, unknown> {
  const sanitized = sanitizeValue(raw, 0, new WeakSet<object>());
  const obj: Record<string, unknown> =
    sanitized && typeof sanitized === 'object' && !Array.isArray(sanitized)
      ? (sanitized as Record<string, unknown>)
      : { value: sanitized };
  if (!hasValidPostgresText(obj)) return {};
  const serialized = JSON.stringify(obj);
  const byteLength = Buffer.byteLength(serialized, 'utf8');
  if (byteLength <= maxBytes) return obj;
  const result = { __truncated: true, byteLength, preview: '' };
  let remaining = maxBytes - Buffer.byteLength(JSON.stringify(result));
  if (remaining < 0) return {};
  // The preview is a string *inside* JSON. Control characters were already
  // escaped by stringify, but each quote and backslash requires another byte.
  let end = 0;
  for (const ch of serialized) {
    remaining -= ch === '"' || ch === '\\' ? 2 : Buffer.byteLength(ch);
    if (remaining < 0) break;
    end += ch.length;
  }
  result.preview = serialized.slice(0, end);
  return result;
}

export function sanitizeQuarantineErrorMessage(raw: string, maxLen = 1000): string {
  const cleaned = raw.replace(/[\x00-\x1f\x7f-\x9f]+/g, ' ').replace(/\s+/g, ' ').trim();
  if (cleaned.length <= maxLen) return cleaned || 'Row validation failed';
  return `${cleaned.slice(0, Math.max(0, maxLen - 3))}...`;
}

export function classifyQuarantineError(error: unknown): { code: string; message: string } {
  if (error instanceof z.ZodError) {
    const first = error.issues[0];
    const path = first?.path?.length ? `${first.path.join('.')}: ` : '';
    return {
      code: 'SCHEMA_VALIDATION_ERROR',
      message: sanitizeQuarantineErrorMessage(`${path}${first?.message ?? error.message}`),
    };
  }
  if (error instanceof Conflict) {
    const reason = (error.details as { reason?: string } | undefined)?.reason;
    return {
      code: reason === 'UNIQUE_KEY_CONFLICT' ? 'UNIQUE_KEY_CONFLICT' : 'CONFLICT',
      message: sanitizeQuarantineErrorMessage(error.message),
    };
  }
  if (error instanceof InvalidInput) {
    return {
      code: 'INVALID_INPUT',
      message: sanitizeQuarantineErrorMessage(error.message),
    };
  }
  if (error instanceof PermissionDenied) {
    return {
      code: 'PERMISSION_DENIED',
      message: sanitizeQuarantineErrorMessage(error.message),
    };
  }
  if (error instanceof Error) {
    return {
      code: error.name && error.name !== 'Error' ? error.name.toUpperCase() : 'ROW_INGEST_ERROR',
      message: sanitizeQuarantineErrorMessage(error.message),
    };
  }
  return {
    code: 'ROW_INGEST_ERROR',
    message: sanitizeQuarantineErrorMessage(String(error)),
  };
}

export async function initializeQuarantineExtensions(db: Database): Promise<void> {
  const s = db.schema;
  await db.query(`
    ALTER TABLE ${s}.quarantined_rows ALTER COLUMN build_id DROP NOT NULL;
    ALTER TABLE ${s}.quarantined_rows ALTER COLUMN input_snapshot_id DROP NOT NULL;
    ALTER TABLE ${s}.quarantined_rows ADD COLUMN IF NOT EXISTS tenant_id text NOT NULL DEFAULT '';
    ALTER TABLE ${s}.quarantined_rows ADD COLUMN IF NOT EXISTS source_kind text NOT NULL DEFAULT 'pipeline';
    ALTER TABLE ${s}.quarantined_rows ADD COLUMN IF NOT EXISTS source_id text;
    ALTER TABLE ${s}.quarantined_rows ADD COLUMN IF NOT EXISTS object_type text;
    ALTER TABLE ${s}.quarantined_rows ADD COLUMN IF NOT EXISTS row_key text;
    ALTER TABLE ${s}.quarantined_rows ADD COLUMN IF NOT EXISTS observed_at timestamptz;
    ALTER TABLE ${s}.quarantined_rows ADD COLUMN IF NOT EXISTS attempt_count integer NOT NULL DEFAULT 1;
    ALTER TABLE ${s}.quarantined_rows ADD COLUMN IF NOT EXISTS first_seen_at timestamptz NOT NULL DEFAULT now();
    ALTER TABLE ${s}.quarantined_rows ADD COLUMN IF NOT EXISTS last_seen_at timestamptz NOT NULL DEFAULT now();
    ALTER TABLE ${s}.quarantined_rows ADD COLUMN IF NOT EXISTS resolved_by text;
    ALTER TABLE ${s}.quarantined_rows DROP CONSTRAINT IF EXISTS quarantined_rows_source_kind_check;
    ALTER TABLE ${s}.quarantined_rows ADD CONSTRAINT quarantined_rows_source_kind_check CHECK (${QUARANTINED_ROWS_SOURCE_KIND_CHECK});
    CREATE INDEX IF NOT EXISTS quarantined_rows_operator_idx
      ON ${s}.quarantined_rows (owner, ontology, state, created_at DESC);
    CREATE INDEX IF NOT EXISTS quarantined_rows_source_idx
      ON ${s}.quarantined_rows (owner, ontology, source_kind, object_type, state);
    CREATE INDEX IF NOT EXISTS quarantined_rows_row_key_idx
      ON ${s}.quarantined_rows (owner, ontology, source_kind, object_type, row_key)
      WHERE row_key IS NOT NULL AND state = 'open';
  `);
}

export interface UnifiedQuarantinedRowRecord {
  id: string;
  owner: string;
  tenantId: string;
  ontology: string;
  sourceKind: QuarantineSourceKind;
  sourceId: string | null;
  datasource: string;
  objectType: string | null;
  rowKey: string | null;
  externalId: string | null;
  buildId: string | null;
  inputSnapshotId: string | null;
  rowLocator: string;
  rawPayload: Record<string, unknown>;
  rawRow: Record<string, unknown>;
  errorCode: string;
  reasonCode: string;
  errorMessage: string;
  reasonDetail: string;
  classification: Classification;
  status: 'quarantined' | 'replayed' | 'dismissed';
  state: 'open' | 'replayed' | 'dismissed';
  observedAt: string | null;
  attemptCount: number;
  firstSeenAt: string;
  lastSeenAt: string;
  createdAt: string;
  resolvedAt: string | null;
  resolvedBy: string | null;
  replayedBuildId: string | null;
  resolutionNote: string | null;
}

export function mapUnifiedQuarantinedRow(row: Record<string, unknown>): UnifiedQuarantinedRowRecord {
  const state = String(row.state) as 'open' | 'replayed' | 'dismissed';
  const status: 'quarantined' | 'replayed' | 'dismissed' = state === 'open' ? 'quarantined' : state;
  const rawObj = (row.raw_row && typeof row.raw_row === 'object' ? row.raw_row : {}) as Record<string, unknown>;
  const createdIso = new Date(String(row.created_at)).toISOString();
  const firstSeenIso = row.first_seen_at ? new Date(String(row.first_seen_at)).toISOString() : createdIso;
  const lastSeenIso = row.last_seen_at ? new Date(String(row.last_seen_at)).toISOString() : createdIso;
  const rowKey = row.row_key != null ? String(row.row_key) : null;
  const owner = String(row.owner);
  const tenantId = row.tenant_id ? String(row.tenant_id) : owner;
  const sourceKind = (row.source_kind ? String(row.source_kind) : 'pipeline') as QuarantineSourceKind;
  const reasonCode = String(row.reason_code);
  const reasonDetail = String(row.reason_detail);
  const parsedClassification = classificationSchema.safeParse(row.classification);
  return {
    id: String(row.id),
    owner,
    tenantId,
    ontology: String(row.ontology),
    sourceKind,
    sourceId: row.source_id != null ? String(row.source_id) : (row.build_id != null ? String(row.build_id) : null),
    datasource: String(row.datasource ?? ''),
    objectType: row.object_type != null ? String(row.object_type) : null,
    rowKey,
    externalId: rowKey,
    buildId: row.build_id != null ? String(row.build_id) : null,
    inputSnapshotId: row.input_snapshot_id != null ? String(row.input_snapshot_id) : null,
    rowLocator: String(row.row_locator ?? ''),
    rawPayload: rawObj,
    rawRow: rawObj,
    errorCode: reasonCode,
    reasonCode,
    errorMessage: reasonDetail,
    reasonDetail,
    classification: parsedClassification.success ? parsedClassification.data : combineClassification(),
    status,
    state,
    observedAt: row.observed_at ? new Date(String(row.observed_at)).toISOString() : null,
    attemptCount: row.attempt_count != null ? Number(row.attempt_count) : 1,
    firstSeenAt: firstSeenIso,
    lastSeenAt: lastSeenIso,
    createdAt: createdIso,
    resolvedAt: row.resolved_at ? new Date(String(row.resolved_at)).toISOString() : null,
    resolvedBy: row.resolved_by != null ? String(row.resolved_by) : null,
    replayedBuildId: row.replayed_build_id != null ? String(row.replayed_build_id) : null,
    resolutionNote: row.resolution_note != null ? String(row.resolution_note) : null,
  };
}

export const listQuarantinedRowsSchema = z.strictObject({
  buildId: z.uuid().optional(),
  sourceKind: quarantineSourceKindSchema.optional(),
  sourceId: z.string().min(1).max(200).optional(),
  objectType: z.string().min(1).max(80).optional(),
  datasource: z.string().min(1).max(80).optional(),
  status: quarantineStatusFilterSchema.optional(),
  state: quarantineStateSchema.optional(),
  rowKey: z.string().min(1).max(256).optional(),
  limit: z.number().int().min(1).max(500).default(100),
});
export type ListQuarantinedRowsInput = z.input<typeof listQuarantinedRowsSchema>;

export const getQuarantinedRowSchema = z.strictObject({
  id: z.uuid(),
});

export const dismissQuarantinedRowSchema = z.strictObject({
  id: z.uuid(),
  resolutionNote: z.string().max(500).optional(),
});
export type DismissQuarantinedRowInput = z.input<typeof dismissQuarantinedRowSchema>;

export const replayQuarantinedRowSchema = z.strictObject({
  id: z.uuid(),
  patch: z.record(z.string(), z.unknown()).optional(),
  properties: z.record(z.string(), z.unknown()).optional(),
  uniqueKeyName: z.string().min(1).max(80).optional(),
  uniqueKeyFields: z.array(z.string().min(1).max(80)).min(1).max(16).optional(),
  onUnchanged: z.enum(['noop', 'touch']).optional(),
  observedAt: z.iso.datetime({ offset: true }).optional(),
  resolutionNote: z.string().max(500).optional(),
});
export type ReplayQuarantinedRowInput = z.input<typeof replayQuarantinedRowSchema>;

export interface RecordQuarantinedRowInput {
  owner?: string;
  tenantId?: string;
  sourceKind: QuarantineSourceKind;
  sourceId?: string | null;
  datasource?: string;
  objectType?: string | null;
  rowKey?: string | null;
  rowLocator?: string;
  rawPayload: unknown;
  errorCode: string;
  errorMessage: string;
  observedAt?: string | null;
  classification?: Classification;
  buildId?: string | null;
  inputSnapshotId?: string | null;
  deduplicateByRowKey?: boolean;
}

export interface ReplayQuarantinedRowResult {
  status: 'replayed';
  row: UnifiedQuarantinedRowRecord;
  action?: 'created' | 'updated' | 'noop';
  changed?: boolean;
  object?: ObjectData;
  build?: unknown;
}

function denyQuarantineSnapshot(): never {
  throw new PermissionDenied('Quarantined row is unavailable');
}

/**
 * A quarantine payload predates projection and can be malformed. Only use flat,
 * unambiguous source columns as policy evidence. The caller returns the whole
 * payload twice (rawRow and rawPayload), so masking individual cells is unsafe.
 */
function authorizeQuarantineSnapshot(
  access: Access,
  model: PublishedOntology,
  rec: UnifiedQuarantinedRowRecord,
  type: string,
  columns: Record<string, string> | undefined,
): void {
  access.read(model, type);
  const def = model.object(type);
  const rule = access.rowRule(model, type);
  if (rule.kind !== 'rows') denyQuarantineSnapshot();
  // Unrestricted malformed input can have arbitrary extra fields, e.g. before a pipeline transform.
  if (!rule.tracked && !Object.entries(def.properties).some(([field, prop]) =>
    prop.classification || access.hasPropertySecurity(model, type, field))) return;

  const snapshot: Record<string, unknown> = Object.create(null);
  for (const [column, value] of Object.entries(rec.rawRow)) {
    const fields = columns
      ? Object.keys(columns).filter(field => columns[field] === column && !column.includes('.'))
      : [column];
    const field = fields[0];
    if (fields.length !== 1 || !field || !Object.hasOwn(def.properties, field)) denyQuarantineSnapshot();
    snapshot[field] = value;
  }

  // permits() treats a missing value like null. A missing column in a failed
  // transform is not evidence of an explicit null on the historical record.
  const required = new Set<string>();
  for (const key of [rule.markingsProperty, rule.classificationProperty]) if (key) required.add(key);
  const requireInputs = (policy: typeof rule.policy) => {
    if (policy) for (const condition of [...policy.all, ...policy.any]) required.add(condition.property);
  };
  requireInputs(rule.policy);
  for (const field of Object.keys(snapshot)) {
    const cell = access.cellVisibility(model, type, field);
    if (!cell.visible) denyQuarantineSnapshot();
    requireInputs(cell.policy);
  }
  for (const key of required) {
    const prop = def.properties[key];
    const value = snapshot[key];
    if (!prop || !Object.hasOwn(snapshot, key) ||
        (value === null ? prop.required || key === rule.markingsProperty || key === rule.classificationProperty
          : !validator(prop.schema).safeParse(value).success)) denyQuarantineSnapshot();
  }

  const visible = access.maskHistoricalSnapshot(model, type, snapshot);
  if (!visible || Object.keys(snapshot).some(field => visible[field] !== snapshot[field] ||
      (visible[field] === null && !access.snapshotCellAllowed(model, type, field, snapshot)))) {
    denyQuarantineSnapshot();
  }
}

function authorizeQuarantineRowAccess(
  access: Access,
  model: PublishedOntology,
  rec: UnifiedQuarantinedRowRecord,
  write: boolean,
): void {
  const source = model.sources.get(rec.datasource);
  const type = rec.objectType ?? source?.objectType;
  if (rec.tenantId !== rec.owner) denyQuarantineSnapshot();
  // Dataset-only pipelines have no object projection or mapped ObjectType.
  if (!source && !type && rec.sourceKind === 'pipeline' && rec.datasource === 'dataset') {
    access.require(model.document.id, 'view_definition', model.document.id);
    access.requireDataClassification(combineClassification(model.document.classification, rec.classification));
    return;
  }
  if (!type || !model.objects.has(type) || (rec.datasource && !source) ||
      (source && source.objectType !== type)) denyQuarantineSnapshot();
  if (source) {
    access.definition(model, 'datasource', rec.datasource);
    if (write) {
      access.require(model.document.id, 'ingest_source' as Permission, `${model.document.id}/datasource/${rec.datasource}`);
    }
    const provider = model.functions.get(source.function)?.source;
    if (provider) access.source(model, provider);
  }
  access.requireDataClassification(combineClassification(model.document.classification, rec.classification));
  authorizeQuarantineSnapshot(access, model, rec, type, rec.sourceKind === 'upsert' ? undefined : source?.properties);
}

function resolveQuarantineSourcePath(row: Record<string, unknown>, path: string): unknown {
  return path.split('.').reduce<unknown>((value, key) => {
    if (!value || typeof value !== 'object') return undefined;
    if (key === '__proto__' || key === 'constructor' || key === 'prototype') return undefined;
    return Object.hasOwn(value, key) ? Reflect.get(value, key) : undefined;
  }, row);
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

function mergeQuarantinePatch(
  base: Record<string, unknown>,
  patch: Record<string, unknown>,
): Record<string, unknown> {
  const out: Record<string, unknown> = { ...base };
  for (const [key, val] of Object.entries(patch)) {
    if (key === '__proto__' || key === 'constructor' || key === 'prototype') continue;
    if (isPlainRecord(val) && isPlainRecord(out[key])) {
      out[key] = mergeQuarantinePatch(out[key] as Record<string, unknown>, val);
    } else {
      out[key] = val;
    }
  }
  return out;
}

// Single-purpose, native-only maintenance contract. Approval comes from trusted
// server configuration, never from the request. A fresh approval covers the
// whole open census as well as every selected original and its later evidence.
const hex256 = z.string().regex(/^[0-9a-f]{64}$/);
const name = z.string().min(1).max(200);
const supersessionManifest = z.strictObject({
  policy: z.literal('sitemap-registration-v1'), owner: name, ontology: name,
  release: hex256, projection: name, datasource: name, objectType: name, pipelineName: name,
  connectionId: z.uuid(), successBuildId: z.uuid(), successRelease: hex256,
  openCount: z.int().positive(), openSha256: hex256,
  rows: z.array(z.strictObject({
    id: z.uuid(), originalSha256: hex256, historySha256: hex256,
    successSha256: hex256, currentSha256: hex256,
  })).min(1).max(500),
});
type SupersessionManifest = z.infer<typeof supersessionManifest>;
const identityFields = ['id', 'url', 'path', 'sourceId', 'dataScope', 'locale', 'contentIdentity', 'name', 'pageRole'];
const emptyMetrics = new Set(['gsc_avg_position_7d', 'gsc_clicks_7d', 'gsc_impressions_28d', 'gsc_impressions_7d']);
const evidenceTables = [
  'ontology', 'releases', 'security_epoch', 'resource_grants', 'property_security',
  'security_memberships', 'object_policies', 'ontology_resource_projects', 'objects', 'source_values',
  'index_transactions', 'input_snapshots', 'data_connections', 'pipeline_definitions',
  'pipeline_builds', 'pipeline_row_outcomes', 'quarantined_rows',
];

function checkPage(
  access: Access,
  model: PublishedOntology,
  proof: Record<string, unknown>,
  manifest: SupersessionManifest,
) {
  const { datasource, objectType } = manifest;
  const original = proof.original;
  const emitted = proof.emitted;
  const current = proof.current_properties;
  const source = model.sources.get(datasource);
  if (!source || source.objectType !== objectType || !isPlainRecord(original) || !isPlainRecord(emitted) ||
      !isPlainRecord(current) || !isPlainRecord(original.raw_row)) denyQuarantineSnapshot();

  // The sole non-property is a negative import flag, never a missing, newly
  // mapped or caller-selected field. All other fields retain native policy.
  const { inSitemap, ...mapped } = original.raw_row;
  const { inSitemap: registered, ...next } = emitted;
  const columns = Object.values(source.properties);
  if (inSitemap !== 'false' || (registered !== false && registered !== 'false') ||
      Object.hasOwn(model.object(objectType).properties, 'inSitemap') ||
      Object.keys(source.properties).some(field => !Object.hasOwn(model.object(objectType).properties, field)) ||
      new Set(columns).size !== columns.length || columns.length !== Object.keys(mapped).length ||
      columns.some(c => c.includes('.') || !Object.hasOwn(mapped, c)) ||
      columns.some(c => !Object.hasOwn(next, c) && !(emptyMetrics.has(c) && (mapped[c] === '' || mapped[c] === null))) ||
      Object.keys(next).some(c => !columns.includes(c))) denyQuarantineSnapshot();
  for (const field of [...identityFields, 'sourceSystem']) {
    const value = mapped[field];
    if (source.properties[field] !== field || typeof value !== 'string' || !value.trim() ||
        emitted[field] !== value || (field !== 'sourceSystem' && current[field] !== value)) denyQuarantineSnapshot();
  }
  if (model.object(objectType).primaryKey !== 'id') denyQuarantineSnapshot();
  z.iso.datetime({ offset: true }).parse(proof.source_observed_at);
  const properties = Object.fromEntries(Object.entries(source.properties)
    .map(([field, column]) => [field, resolveQuarantineSourcePath(emitted, column)]));
  const parsed = model.parseObject({ type: objectType, id: String(emitted.id) }, properties);
  if (jcsDigest(parsed) !== jcsDigest(proof.source_properties)) denyQuarantineSnapshot();

  const record = mapUnifiedQuarantinedRow(original);
  if (record.tenantId !== manifest.owner || record.owner !== manifest.owner || record.ontology !== manifest.ontology ||
      record.datasource !== datasource || record.sourceKind !== 'pipeline' || record.state !== 'open' ||
      record.reasonCode !== 'sitemap_unregistered_leaked_url') denyQuarantineSnapshot();
  authorizeQuarantineRowAccess(access, model, { ...record, rawRow: mapped, rawPayload: mapped }, true);
  authorizeQuarantineSnapshot(access, model, { ...record, rawRow: next, rawPayload: next }, objectType, source.properties);
  access.readRow(model, objectType, current);
  if (!identityFields.every(field => access.cell(model, objectType, field, current))) denyQuarantineSnapshot();
  for (const label of [original.classification, proof.old_classification, proof.new_classification,
    proof.connection_classification, proof.old_output, proof.new_output]) {
    access.requireDataClassification(classificationSchema.parse(label));
  }
}

// jsonb::text is intentionally hashed in PostgreSQL (UTC). Do not round-trip
// timestamps or numeric input through JavaScript before comparing approvals.
function supersessionSql(s: string): string {
  return `
    WITH selected AS MATERIALIZED (
      SELECT q.* FROM ${s}.quarantined_rows q
      WHERE q.owner=$1 AND q.ontology=$2 AND q.datasource=$3 AND q.state='open'
        AND q.id=ANY($4::uuid[]) AND q.source_kind='pipeline' AND q.tenant_id IN ('',$1)
        AND (q.object_type IS NULL OR q.object_type=$5) AND (q.source_id IS NULL OR q.source_id=q.build_id::text)
        AND q.reason_code='sitemap_unregistered_leaked_url' AND q.row_locator<>''
        AND q.replayed_build_id IS NULL AND q.resolved_at IS NULL AND q.resolved_by IS NULL AND q.resolution_note IS NULL
      ORDER BY q.id FOR UPDATE OF q
    ), compatible AS MATERIALIZED (
      SELECT r.digest FROM ${s}.releases r
      WHERE r.body->>'id'=$2 AND r.state IN ('active','retired')
        AND r.digest IN (SELECT b.release FROM selected q JOIN ${s}.pipeline_builds b ON b.id=q.build_id
                         UNION ALL SELECT $6::text UNION ALL SELECT $7::text)
        AND (SELECT x FROM jsonb_array_elements(r.body->'dataSources') x WHERE x->>'apiName'=$3)=$8::jsonb
        AND (SELECT x->>'primaryKey' FROM jsonb_array_elements(r.body->'objectTypes') x WHERE x->>'apiName'=$5)='id'
    ), success AS MATERIALIZED (
      SELECT b.id, b.started_at, p.id AS snap, p.classification,
        b.output_classification, i.id AS tx, i.input,
        jsonb_build_array(to_jsonb(b),to_jsonb(d),to_jsonb(p),to_jsonb(i)) AS evidence
      FROM ${s}.pipeline_builds b
      JOIN ${s}.pipeline_definitions d ON d.id=b.pipeline_id AND d.owner=$1 AND d.ontology=$2
        AND d.name=$9 AND d.target_datasource=$3
      JOIN ${s}.input_snapshots p ON b.input_snapshot_ids=ARRAY[p.id] AND p.owner=$1 AND p.ontology=$2
        AND p.connection_id=$10 AND p.complete_input AND p.payload_expired_at IS NULL
      JOIN ${s}.index_transactions i ON b.index_tx_ids=ARRAY[i.id] AND i.owner=$1 AND i.ontology=$2
        AND i.source=$3 AND i.release=b.release AND i.state='applied' AND i.applied_at IS NOT NULL AND i.applied_to_projection
      WHERE b.id=$11 AND b.owner=$1 AND b.ontology=$2 AND b.release=$6 AND b.release IN (SELECT digest FROM compatible)
        AND b.mode='full' AND b.parent_build_id IS NULL AND b.state='succeeded' AND b.finished_at>=b.started_at
        AND b.input_rows=b.emitted_rows AND b.input_rows=p.row_count AND b.input_rows=jsonb_array_length(i.input->'rows')
        AND b.dropped_rows=0 AND b.merged_rows=0 AND b.quarantined_rows=0
        AND NOT EXISTS (SELECT FROM ${s}.quarantined_rows q WHERE q.build_id=b.id)
        -- Per-row indexing failures can outlive a successful build, even after dismissal.
        AND NOT EXISTS (SELECT FROM ${s}.quarantined_rows q WHERE q.owner=$1 AND q.ontology=$2
          AND q.source_kind='indexer' AND q.source_id=i.id::text)
        AND EXISTS (
          SELECT FROM ${s}.pipeline_row_outcomes a WHERE a.build_id=b.id
          HAVING count(*)=b.input_rows AND count(DISTINCT a.row_locator)=b.input_rows
            AND count(DISTINCT a.object_id)=b.input_rows
            AND count(*) FILTER (WHERE a.owner=$1 AND a.ontology=$2 AND a.outcome='emitted'
              AND a.input_snapshot_id=p.id AND a.index_tx_id=i.id AND a.quarantined_row_id IS NULL
              AND a.object_type=$5 AND a.object_id<>'' AND a.row_locator<>'')=b.input_rows
            AND array_agg(a.object_id ORDER BY a.object_id)=
                ARRAY(SELECT item->>'id' FROM jsonb_array_elements(i.input->'rows') item ORDER BY 1))
        AND NOT EXISTS (SELECT FROM ${s}.pipeline_builds newer JOIN ${s}.pipeline_definitions def ON def.id=newer.pipeline_id
          WHERE newer.owner=$1 AND newer.ontology=$2 AND def.target_datasource=$3
            AND newer.id<>b.id AND newer.started_at>=b.started_at)
        AND NOT EXISTS (SELECT FROM ${s}.index_transactions newer WHERE newer.owner=$1 AND newer.ontology=$2
          AND newer.source=$3 AND newer.id<>i.id AND newer.submitted_at>=i.submitted_at)
    )
    SELECT q.id, to_jsonb(q) AS original, x.item AS emitted, o.properties AS current_properties,
      v.properties AS source_properties, f.input->'observedAt' AS source_observed_at,
      old.classification AS old_classification, b.output_classification AS old_output,
      f.classification AS new_classification, f.output_classification AS new_output, c.classification AS connection_classification,
      encode(sha256(convert_to(to_jsonb(q)::text,'UTF8')),'hex') AS original_sha,
      encode(sha256(convert_to(jsonb_build_array(to_jsonb(b),to_jsonb(d),to_jsonb(old),to_jsonb(y))::text,'UTF8')),'hex') AS history_sha,
      encode(sha256(convert_to((f.evidence || jsonb_build_array(to_jsonb(z)))::text,'UTF8')),'hex') AS success_sha,
      encode(sha256(convert_to(to_jsonb(o)::text,'UTF8')),'hex') AS current_sha
    FROM selected q
    JOIN ${s}.pipeline_builds b ON b.id=q.build_id AND b.owner=$1 AND b.ontology=$2
      AND b.release IN (SELECT digest FROM compatible) AND b.state='succeeded' AND b.mode='full'
      AND b.parent_build_id IS NULL AND b.finished_at>=b.started_at AND b.quarantined_rows>0
      AND b.quarantined_rows=(SELECT count(*) FROM ${s}.quarantined_rows u WHERE u.build_id=b.id)
    JOIN ${s}.pipeline_definitions d ON d.id=b.pipeline_id AND d.owner=$1 AND d.ontology=$2
      AND d.name=$9 AND d.target_datasource=$3
    JOIN ${s}.input_snapshots old ON old.id=q.input_snapshot_id AND old.owner=$1 AND old.ontology=$2
      AND old.connection_id=$10 AND b.input_snapshot_ids=ARRAY[old.id] AND old.complete_input AND old.row_count=b.input_rows
      AND old.payload_expired_at IS NULL
    JOIN ${s}.pipeline_row_outcomes y ON y.build_id=b.id AND y.owner=$1 AND y.ontology=$2
      AND y.input_snapshot_id=old.id AND y.row_locator=q.row_locator AND y.quarantined_row_id=q.id
      AND y.outcome='quarantined' AND y.object_type IS NULL AND y.object_id IS NULL AND y.index_tx_id IS NULL
      AND y.index_payload IS NULL
      AND 1=(SELECT count(*) FROM ${s}.pipeline_row_outcomes a WHERE a.build_id=b.id
        AND (a.row_locator=q.row_locator OR a.quarantined_row_id=q.id))
    JOIN ${s}.data_connections c ON c.id=$10 AND c.owner=$1 AND c.ontology=$2
      AND c.datasource=$3 AND c.kind='file_csv' AND c.sync_mode='snapshot'
    JOIN success f ON f.started_at>b.finished_at AND f.started_at>q.created_at AND f.snap<>old.id
    JOIN ${s}.pipeline_row_outcomes z ON z.build_id=f.id AND z.owner=$1 AND z.ontology=$2
      AND z.object_type=$5 AND z.object_id=q.raw_row->>'id' AND z.outcome='emitted' AND z.quarantined_row_id IS NULL
      AND z.input_snapshot_id=f.snap AND z.index_tx_id=f.tx AND z.row_locator<>''
    JOIN LATERAL jsonb_array_elements(f.input->'rows') x(item) ON x.item->>'id'=z.object_id
      AND (z.index_payload IS NULL OR z.index_payload=x.item)
    JOIN ${s}.objects o ON o.owner=$1 AND o.projection=$12 AND o.type=$5 AND o.id=z.object_id
    -- The merged object may come from a different source. Compare this source's
    -- exact mapped JSONB before JS can round timestamps or numeric values.
    JOIN ${s}.source_values v ON v.owner=o.owner AND v.projection=o.projection AND v.type=o.type AND v.id=o.id
      AND v.source=$3 AND v.observed_at=(f.input->>'observedAt')::timestamptz
      AND v.properties=(SELECT jsonb_object_agg(m.field,x.item->m.col)
        FROM jsonb_each_text($8::jsonb->'properties') m(field,col) WHERE x.item ? m.col)
    JOIN ${s}.ontology n ON n.id=$2 AND n.release=$7
    JOIN ${s}.releases live ON live.digest=n.release AND live.state='active' AND live.digest IN (SELECT digest FROM compatible)
      AND live.projection=o.projection AND live.definition_digest=$13 AND live.runtime_id=$14
    ORDER BY q.id`;
}

export class QuarantineService {
  private readonly supersededManifestSha256?: string;

  constructor(private readonly db: Database, approval?: { supersededManifestSha256: string }) {
    this.supersededManifestSha256 = approval?.supersededManifestSha256;
  }

  /**
   * Receipt-only resolution of an approved, subsequently registered sitemap
   * batch. Call inside a managed maintenance transaction with the evidence and
   * ACL tables held stable. On rejection the caller must abort its transaction.
   * Deliberately absent from the service registry, gateway and SDK.
   */
  async dismissSuperseded(access: Access, model: PublishedOntology, input: unknown, client: Sql) {
    try {
      const approved = this.supersededManifestSha256;
      if (!approved || !this.db.ownerIsolation || model.scenario !== undefined || model.evaluation !== undefined ||
          !this.db.transactionSecuritySnapshot(client)) denyQuarantineSnapshot();
      const m = supersessionManifest.parse(input);
      const { owner, ontology, datasource, objectType } = m;
      const ids = m.rows.map(r => r.id);
      if (jcsDigest(m) !== approved || ids.some((id, i) => i > 0 && ids[i - 1]! >= id) || ids.length > m.openCount ||
          owner !== access.actorOwner || owner !== access.principal.owner || access.principal.memberAccess ||
          access.principal.memberAudience || access.principal.actorOwner || model.document.id !== ontology ||
          model.release !== m.release || model.projection !== m.projection) denyQuarantineSnapshot();
      requireScope(access.principal, 'ontology:read');
      requireScope(access.principal, 'ontology:write');
      const s = this.db.schema;
      const source = model.sources.get(datasource);
      if (!source || source.objectType !== objectType) denyQuarantineSnapshot();
      const target = ontology + '/datasource/' + datasource;
      const locked = await this.db.query(`
        SELECT 1 WHERE current_setting('TimeZone')='UTC' AND current_setting('transaction_read_only')='off'
        AND current_setting('transaction_isolation')='read committed'
        AND current_setting('eigos.owner', true)=$2 AND current_setting('eigos.ontology', true)=$3
        AND current_setting('eigos.member_access', true)=''
        AND NOT EXISTS (
          SELECT FROM unnest($1::text[]) t WHERE NOT EXISTS (
            SELECT FROM pg_catalog.pg_locks l WHERE l.pid=pg_backend_pid() AND l.granted AND l.locktype='relation'
              AND l.relation=to_regclass('${s}.'||t)
              AND (l.mode IN ('ShareRowExclusiveLock','ExclusiveLock','AccessExclusiveLock')
                OR (t<>'quarantined_rows' AND l.mode='ShareLock'))))
        AND EXISTS (SELECT FROM ${s}.resource_grants WHERE subject=$2 AND resource=$3 AND permission='manage_definition')
        AND EXISTS (SELECT FROM ${s}.resource_grants WHERE subject=$2 AND resource=$4 AND permission='ingest_source')`,
        [evidenceTables, owner, ontology, target], client);
      if (locked.rowCount !== 1) denyQuarantineSnapshot();
      await access.refresh(client, [ontology]);
      access.requireReadScope(owner);
      access.requireWriteScope(owner, ontology);
      access.require(ontology, 'manage_definition', ontology);
      access.require(ontology, 'ingest_source', target);
      access.definition(model, 'datasource', datasource);
      access.read(model, objectType);
      if (!access.readScopesForType(model, objectType).includes(owner)) denyQuarantineSnapshot();
      const provider = model.functions.get(source.function)?.source;
      if (provider) access.source(model, provider);

      const open = await this.db.query(`
        SELECT 1 FROM ${s}.quarantined_rows q
        WHERE q.owner=$1 AND q.ontology=$2 AND q.datasource=$3 AND q.state='open'
        HAVING count(*)=$4 AND encode(sha256(convert_to(string_agg(to_jsonb(q)::text,chr(10) ORDER BY q.id),'UTF8')),'hex')=$5`,
        [owner, ontology, datasource, m.openCount, m.openSha256], client);
      if (open.rowCount !== 1) denyQuarantineSnapshot();
      const proofs = await this.db.query(supersessionSql(s), [
        owner, ontology, datasource, ids, objectType, m.successRelease, m.release, JSON.stringify(source),
        m.pipelineName, m.connectionId, m.successBuildId, m.projection, model.digest, model.runtimeId,
      ], client);
      if (proofs.rows.length !== ids.length) denyQuarantineSnapshot();
      for (const [i, proof] of proofs.rows.entries()) {
        const approvedRow = m.rows[i]!;
        if (approvedRow.id !== proof.id || approvedRow.originalSha256 !== proof.original_sha ||
            approvedRow.historySha256 !== proof.history_sha || approvedRow.successSha256 !== proof.success_sha ||
            approvedRow.currentSha256 !== proof.current_sha) denyQuarantineSnapshot();
        checkPage(access, model, proof, m);
      }
      const result = await this.db.query(`
        UPDATE ${s}.quarantined_rows
        SET state='dismissed',resolved_at=now(),resolved_by=$1,last_seen_at=now(),resolution_note=$5
        WHERE owner=$1 AND ontology=$2 AND datasource=$3 AND id=ANY($4::uuid[]) AND state='open'
        RETURNING id`, [owner, ontology, datasource, ids, m.policy + ':' + approved], client);
      if (result.rowCount !== ids.length || result.rows.map(r => r.id).sort().some((id, i) => id !== ids[i])) {
        denyQuarantineSnapshot();
      }
      return { status: 'dismissed' as const, count: ids.length, manifestSha256: approved };
    } catch {
      // Do not distinguish a bad request, unavailable original, denied column,
      // stale witness or DB error. No values, identifiers or nested causes.
      denyQuarantineSnapshot();
    }
  }

  async record(
    access: Access,
    model: PublishedOntology,
    entry: RecordQuarantinedRowInput,
    client?: Sql,
  ): Promise<UnifiedQuarantinedRowRecord> {
    const scopeOwner = entry.owner ?? access.principal.owner;
    access.requireWriteScope(scopeOwner, model.document.id);
    const tenantId = entry.tenantId ?? scopeOwner;
    const payload = sanitizeQuarantinePayload(entry.rawPayload);
    const errorCode = sanitizeQuarantineErrorMessage(entry.errorCode, 120);
    const errorMessage = sanitizeQuarantineErrorMessage(entry.errorMessage, 1000);
    const rowKey = entry.rowKey ?? null;
    const rowLocator = entry.rowLocator ?? rowKey ?? `row:${randomUUID().slice(0, 8)}`;
    const datasource = entry.datasource ?? '';
    const objectType = entry.objectType ?? null;
    const sourceId = entry.sourceId ?? entry.buildId ?? null;
    const observedAt = entry.observedAt ?? null;
    const classification = combineClassification(
      model.document.classification,
      objectType && model.objects.has(objectType) ? model.objects.get(objectType)!.classification : undefined,
      entry.classification,
    );

    const run = async (sql: Sql): Promise<UnifiedQuarantinedRowRecord> => {
      if (entry.deduplicateByRowKey && rowKey) {
        const existing = (
          await this.db.query(
            `UPDATE ${this.db.schema}.quarantined_rows
             SET raw_row = $7,
                 reason_code = $8,
                 reason_detail = $9,
                 observed_at = COALESCE($10::timestamptz, observed_at),
                 attempt_count = attempt_count + 1,
                 last_seen_at = now()
             WHERE owner = $1 AND ontology = $2 AND source_kind = $3
               AND COALESCE(source_id, '') = COALESCE($4, '')
               AND COALESCE(object_type, '') = COALESCE($5, '')
               AND row_key = $6
               AND state = 'open'
             RETURNING *`,
            [
              scopeOwner,
              model.document.id,
              entry.sourceKind,
              sourceId,
              objectType,
              rowKey,
              JSON.stringify(payload),
              errorCode,
              errorMessage,
              observedAt,
            ],
            sql,
          )
        ).rows[0];
        if (existing) {
          return mapUnifiedQuarantinedRow(existing);
        }
      }

      const id = randomUUID();
      const inserted = (
        await this.db.query(
          `INSERT INTO ${this.db.schema}.quarantined_rows (
             id, build_id, owner, tenant_id, ontology, source_kind, source_id, datasource,
             object_type, row_key, observed_at, input_snapshot_id, row_locator, raw_row,
             reason_code, reason_detail, classification, state,
             attempt_count, first_seen_at, last_seen_at
           )
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,'open',1,now(),now())
           RETURNING *`,
          [
            id,
            entry.buildId ?? null,
            scopeOwner,
            tenantId,
            model.document.id,
            entry.sourceKind,
            sourceId,
            datasource,
            objectType,
            rowKey,
            observedAt,
            entry.inputSnapshotId ?? null,
            rowLocator,
            JSON.stringify(payload),
            errorCode,
            errorMessage,
            JSON.stringify(classification),
          ],
          sql,
        )
      ).rows[0]!;
      return mapUnifiedQuarantinedRow(inserted);
    };

    if (client) return run(client);
    const ownerOpts = { memberAccess: Boolean(access.principal.memberAccess), ontology: model.document.id };
    return this.db.withOwner(access.actorOwner, () => this.db.transaction(run), ownerOpts);
  }

  async list(
    access: Access,
    model: PublishedOntology,
    rawInput: unknown = {},
    client?: Sql,
  ): Promise<UnifiedQuarantinedRowRecord[]> {
    const input = listQuarantinedRowsSchema.parse(rawInput);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);

    const normalizedState = input.state
      ?? (input.status === 'quarantined' ? 'open' : input.status);
    const clauses = ['owner = $1', 'ontology = $2'];
    const params: unknown[] = [scopeOwner, model.document.id];
    if (input.buildId) {
      params.push(input.buildId);
      clauses.push(`build_id = $${params.length}`);
    }
    if (input.sourceKind) {
      params.push(input.sourceKind);
      clauses.push(`source_kind = $${params.length}`);
    }
    if (input.sourceId) {
      params.push(input.sourceId);
      clauses.push(`source_id = $${params.length}`);
    }
    if (input.objectType) {
      params.push(input.objectType);
      clauses.push(`object_type = $${params.length}`);
    }
    if (input.datasource) {
      params.push(input.datasource);
      clauses.push(`datasource = $${params.length}`);
    }
    if (normalizedState) {
      params.push(normalizedState);
      clauses.push(`state = $${params.length}`);
    }
    if (input.rowKey) {
      params.push(input.rowKey);
      clauses.push(`row_key = $${params.length}`);
    }
    params.push(input.limit);

    const run = async (sql: Sql) =>
      (
        await this.db.query(
          `SELECT * FROM ${this.db.schema}.quarantined_rows
           WHERE ${clauses.join(' AND ')}
           ORDER BY created_at DESC, id DESC
           LIMIT $${params.length}`,
          params,
          sql,
        )
      ).rows;

    const ownerOpts = { memberAccess: Boolean(access.principal.memberAccess), ontology: model.document.id };
    const rows = client
      ? await run(client)
      : await this.db.withOwner(access.actorOwner, () => this.db.transaction(run), ownerOpts);

    const visible: UnifiedQuarantinedRowRecord[] = [];
    for (const row of rows) {
      const rec = mapUnifiedQuarantinedRow(row);
      authorizeQuarantineRowAccess(access, model, rec, false);
      visible.push(rec);
    }
    return visible;
  }

  async get(
    access: Access,
    model: PublishedOntology,
    id: string,
    client?: Sql,
  ): Promise<UnifiedQuarantinedRowRecord> {
    const parsed = getQuarantinedRowSchema.parse({ id });
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);

    const run = async (sql: Sql) =>
      (
        await this.db.query(
          `SELECT * FROM ${this.db.schema}.quarantined_rows
           WHERE id = $1 AND owner = $2 AND ontology = $3`,
          [parsed.id, scopeOwner, model.document.id],
          sql,
        )
      ).rows[0];

    const ownerOpts = { memberAccess: Boolean(access.principal.memberAccess), ontology: model.document.id };
    const row = client
      ? await run(client)
      : await this.db.withOwner(access.actorOwner, () => this.db.transaction(run), ownerOpts);
    if (!row) throw new NotFound('Quarantined row is unavailable');
    const rec = mapUnifiedQuarantinedRow(row);
    authorizeQuarantineRowAccess(access, model, rec, false);
    return rec;
  }

  async dismiss(
    access: Access,
    model: PublishedOntology,
    rawInput: unknown,
    client?: Sql,
  ): Promise<UnifiedQuarantinedRowRecord> {
    const input = dismissQuarantinedRowSchema.parse(rawInput);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner, model.document.id);

    const run = async (sql: Sql): Promise<UnifiedQuarantinedRowRecord> => {
      const existing = (
        await this.db.query(
          `SELECT * FROM ${this.db.schema}.quarantined_rows
           WHERE id = $1 AND owner = $2 AND ontology = $3
           FOR UPDATE`,
          [input.id, scopeOwner, model.document.id],
          sql,
        )
      ).rows[0];
      if (!existing) throw new NotFound('Quarantined row is unavailable');
      const rec = mapUnifiedQuarantinedRow(existing);
      authorizeQuarantineRowAccess(access, model, rec, true);
      if (rec.state !== 'open') {
        throw new Conflict(`Quarantined row ${rec.id} is already ${rec.state}`);
      }
      const updated = (
        await this.db.query(
          `UPDATE ${this.db.schema}.quarantined_rows
           SET state = 'dismissed',
               resolved_at = now(),
               resolved_by = $4,
               resolution_note = $5,
               last_seen_at = now()
           WHERE id = $1 AND owner = $2 AND ontology = $3 AND state = 'open'
           RETURNING *`,
          [input.id, scopeOwner, model.document.id, access.actorOwner, input.resolutionNote ?? null],
          sql,
        )
      ).rows[0]!;
      return mapUnifiedQuarantinedRow(updated);
    };

    if (client) return run(client);
    const ownerOpts = { memberAccess: Boolean(access.principal.memberAccess), ontology: model.document.id };
    return this.db.withOwner(access.actorOwner, () => this.db.transaction(run), ownerOpts);
  }

  async replay(
    access: Access,
    model: PublishedOntology,
    rawInput: unknown,
    deps: {
      createObjects: (client: Sql) => Objects;
      replayPipelineRow?: (row: UnifiedQuarantinedRowRecord, patch: Record<string, unknown>, resolutionNote?: string) => Promise<unknown>;
    },
  ): Promise<ReplayQuarantinedRowResult> {
    const input = replayQuarantinedRowSchema.parse(rawInput);
    if (model.scenario) throw new Conflict('Replaying quarantined rows requires a live publication');
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner, model.document.id);

    // Pre-check pipeline delegation outside the write tx if this is a pipeline-build row.
    const existingPre = await this.get(access, model, input.id);
    if (existingPre.state !== 'open') {
      throw new Conflict(`Quarantined row ${existingPre.id} is already ${existingPre.state}`);
    }
    if (existingPre.sourceKind === 'pipeline' && existingPre.buildId && deps.replayPipelineRow) {
      const patch = input.properties ?? input.patch ?? {};
      const build = await deps.replayPipelineRow(existingPre, patch, input.resolutionNote);
      const updated = await this.get(access, model, input.id);
      return { status: 'replayed', row: updated, build };
    }

    const ownerOpts = { memberAccess: Boolean(access.principal.memberAccess), ontology: model.document.id };
    let replayError: unknown;
    const result = await this.db.withOwner(
      access.actorOwner,
      () =>
        this.db.transaction(async client => {
          const locked = (
            await this.db.query(
              `SELECT * FROM ${this.db.schema}.quarantined_rows
               WHERE id = $1 AND owner = $2 AND ontology = $3
               FOR UPDATE`,
              [input.id, scopeOwner, model.document.id],
              client,
            )
          ).rows[0];
          if (!locked) throw new NotFound('Quarantined row is unavailable');
          const rec = mapUnifiedQuarantinedRow(locked);
          authorizeQuarantineRowAccess(access, model, rec, true);
          if (rec.state !== 'open') {
            throw new Conflict(`Quarantined row ${rec.id} is already ${rec.state}`);
          }

          const targetObjectType =
            rec.objectType
            ?? (rec.datasource && model.sources.has(rec.datasource)
              ? model.sources.get(rec.datasource)!.objectType
              : null);
          if (!targetObjectType || !model.objects.has(targetObjectType)) {
            throw new InvalidInput('Quarantined row does not reference a valid ObjectType for replay');
          }

          let mergedPayload: Record<string, unknown>;
          const sourceDef = rec.datasource && model.sources.has(rec.datasource)
            ? model.sources.get(rec.datasource)
            : undefined;
          if (input.properties) {
            mergedPayload = { ...input.properties };
          } else {
            const patchedRaw = mergeQuarantinePatch(rec.rawRow, input.patch ?? {});
            delete patchedRaw.__truncated;
            delete patchedRaw.byteLength;
            delete patchedRaw.preview;
            if (rec.sourceKind === 'indexer' && sourceDef) {
              const mapped: Record<string, unknown> = {};
              for (const [field, path] of Object.entries(sourceDef.properties)) {
                const resolvedVal = resolveQuarantineSourcePath(patchedRaw, path);
                if (resolvedVal !== undefined) {
                  mapped[field] = resolvedVal;
                } else if (input.patch && Object.hasOwn(input.patch, field)) {
                  mapped[field] = input.patch[field];
                }
              }
              mergedPayload = mapped;
            } else {
              mergedPayload = patchedRaw;
            }
          }

          const graph = deps.createObjects(client);
          const replayObservedAt = input.observedAt ?? rec.observedAt ?? rec.firstSeenAt;
          await this.db.query('SAVEPOINT quarantine_replay', [], client);
          try {
            const declaredKeys = model.objectUniqueKeys(targetObjectType);
            let objectResult: ObjectData | undefined;
            let action: 'created' | 'updated' | 'noop' = 'created';
            let changed = true;

            const isIndexerSourceReplay = rec.sourceKind === 'indexer' && Boolean(sourceDef);
            const hasPopulatedUniqueKey =
              declaredKeys.length > 0 &&
              (input.uniqueKeyName !== undefined ||
                input.uniqueKeyFields !== undefined ||
                declaredKeys.some(k => k.fields.every(f => mergedPayload[f] !== undefined && mergedPayload[f] !== null)));

            if (isIndexerSourceReplay && sourceDef) {
              const typeDef = model.object(targetObjectType);
              const rawPk = mergedPayload[typeDef.primaryKey];
              const pkId = typeof rawPk === 'number' && Number.isSafeInteger(rawPk) ? String(rawPk) : rawPk;
              if (hasPopulatedUniqueKey && (input.uniqueKeyName || input.uniqueKeyFields || typeof pkId !== 'string' || !pkId)) {
                const ingested = await graph.ingestByUniqueKey(
                  {
                    type: targetObjectType,
                    properties: mergedPayload,
                    ...(input.uniqueKeyName ? { uniqueKeyName: input.uniqueKeyName } : {}),
                    ...(input.uniqueKeyFields ? { uniqueKeyFields: input.uniqueKeyFields } : {}),
                    onUnchanged: (input.onUnchanged ?? 'noop') as UpsertOnUnchanged,
                    scope: scopeOwner,
                  },
                  rec.datasource,
                  replayObservedAt,
                );
                objectResult = ingested.object;
                action = ingested.action;
                changed = ingested.changed;
              } else {
                if (typeof pkId !== 'string' || !pkId) {
                  throw new InvalidInput(`Replay payload requires primary key "${typeDef.primaryKey}" on ${targetObjectType}`);
                }
                const ref = { type: targetObjectType, id: pkId };
                const parsed = model.parseObject(ref, mergedPayload);
                const beforeRevision = await graph.read(ref).then(o => o.revision).catch(err => {
                  if (err instanceof NotFound) return null;
                  throw err;
                });
                await graph.ingestBatch([{ ref, properties: parsed }], rec.datasource, replayObservedAt);
                objectResult = await graph.read(ref).catch(err => {
                  if (err instanceof NotFound) return undefined;
                  throw err;
                });
                if (!objectResult) {
                  action = 'noop';
                  changed = false;
                } else if (beforeRevision !== null && objectResult.revision === beforeRevision) {
                  action = 'noop';
                  changed = false;
                } else if (beforeRevision !== null) {
                  action = 'updated';
                  changed = true;
                }
              }
            } else if (declaredKeys.length > 0 && (rec.sourceKind === 'upsert' || hasPopulatedUniqueKey)) {
              const upserted = await graph.upsertObject({
                type: targetObjectType,
                properties: mergedPayload,
                ...(input.uniqueKeyName ? { uniqueKeyName: input.uniqueKeyName } : {}),
                ...(input.uniqueKeyFields ? { uniqueKeyFields: input.uniqueKeyFields } : {}),
                onUnchanged: (input.onUnchanged ?? 'noop') as UpsertOnUnchanged,
                scope: scopeOwner,
              });
              objectResult = upserted.object;
              action = upserted.action;
              changed = upserted.changed;
            } else {
              const typeDef = model.object(targetObjectType);
              const rawPk = mergedPayload[typeDef.primaryKey];
              const pkId = typeof rawPk === 'number' && Number.isSafeInteger(rawPk) ? String(rawPk) : rawPk;
              if (typeof pkId !== 'string' || !pkId) {
                throw new InvalidInput(`Replay payload requires primary key "${typeDef.primaryKey}" on ${targetObjectType}`);
              }
              const ref = { type: targetObjectType, id: pkId };
              const parsed = model.parseObject(ref, mergedPayload);
              if (rec.datasource && model.sources.has(rec.datasource)) {
                const beforeRevision = await graph.read(ref).then(o => o.revision).catch(err => {
                  if (err instanceof NotFound) return null;
                  throw err;
                });
                await graph.ingestBatch([{ ref, properties: parsed }], rec.datasource, replayObservedAt);
                objectResult = await graph.read(ref).catch(err => {
                  if (err instanceof NotFound) return undefined;
                  throw err;
                });
                if (!objectResult || (beforeRevision !== null && objectResult.revision === beforeRevision)) {
                  action = 'noop';
                  changed = false;
                } else if (beforeRevision !== null) {
                  action = 'updated';
                  changed = true;
                }
              } else {
                await graph.create(ref, parsed, { scope: scopeOwner });
                objectResult = await graph.read(ref);
              }
            }

            await this.db.query('RELEASE SAVEPOINT quarantine_replay', [], client);
            const updatedRow = (
              await this.db.query(
                `UPDATE ${this.db.schema}.quarantined_rows
                 SET state = 'replayed',
                     resolved_at = now(),
                     resolved_by = $4,
                     resolution_note = $5,
                     attempt_count = attempt_count + 1,
                     last_seen_at = now()
                 WHERE id = $1 AND owner = $2 AND ontology = $3 AND state = 'open'
                 RETURNING *`,
                [input.id, scopeOwner, model.document.id, access.actorOwner, input.resolutionNote ?? null],
                client,
              )
            ).rows[0]!;

            return {
              status: 'replayed' as const,
              row: mapUnifiedQuarantinedRow(updatedRow),
              action,
              changed,
              ...(objectResult ? { object: objectResult } : {}),
            };
          } catch (error) {
            await this.db.query('ROLLBACK TO SAVEPOINT quarantine_replay', [], client);
            const classified = classifyQuarantineError(error);
            await this.db.query(
              `UPDATE ${this.db.schema}.quarantined_rows
               SET attempt_count = attempt_count + 1,
                   last_seen_at = now(),
                   reason_code = $4,
                   reason_detail = $5
               WHERE id = $1 AND owner = $2 AND ontology = $3 AND state = 'open'`,
              [input.id, scopeOwner, model.document.id, classified.code, classified.message],
              client,
            );
            replayError = error;
            return null;
          }
        }),
      ownerOpts,
    );

    if (replayError) throw replayError;
    return result!;
  }
}
