import { createHash, randomUUID } from 'node:crypto';
import { createWriteStream, existsSync } from 'node:fs';
import { mkdir, mkdtemp, rename, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import pg from 'pg';
import { z } from 'zod';
import { foundryEnv } from '../core/env-compat.js';
import { Conflict, InvalidInput, NotFound, digest, canonical } from '../core/identity.js';
import {
  classificationSchema,
  combineClassification,
  internalClassification,
  type Classification,
} from '../ontology/classification.js';
import type { Access } from './access.js';
import { configuredBlobStore, hasDurableBlobStoreConfig, type BlobStore } from './blob-store.js';
import type { ProbedColumnType } from './data-connections.js';
import type { Database, Sql } from './database.js';
import type { PublishedOntology } from './metadata.js';
import { convertNdjsonToParquet, hasNativeParquetBatch, scanParquetFile } from './parquet-input.js';

/**
 * First-Class Versioned Datasets with Git-like Branches, ACID Transactions
 * (SNAPSHOT / APPEND / UPDATE / DELETE), Schema Evolution & Diffing,
 * Owner/Org RLS, and Monotonic CBAC Classification Enforcement (Wave 2 Deliverable 1).
 */

export const DATASET_TABLES = [
  'datasets',
  'dataset_branches',
  'dataset_transactions',
  'dataset_files',
  'dataset_rows',
] as const;

export const DATASET_INDEXES: readonly { name: string; table: string; definition: string }[] = [
  { name: 'datasets_scope_idx', table: 'datasets', definition: '(owner, ontology, name)' },
  { name: 'dataset_branches_scope_idx', table: 'dataset_branches', definition: '(owner, ontology, dataset_id)' },
  {
    name: 'dataset_transactions_branch_idx',
    table: 'dataset_transactions',
    definition: '(owner, ontology, dataset_id, branch, sequence DESC)',
  },
  { name: 'dataset_files_tx_idx', table: 'dataset_files', definition: '(transaction_id, logical_path)' },
  { name: 'dataset_rows_tx_idx', table: 'dataset_rows', definition: '(transaction_id, row_index)' },
];

export const datasetColumnTypeSchema = z.enum([
  'string',
  'number',
  'integer',
  'boolean',
  'timestamp',
  'json',
  'unknown',
]);
export type DatasetColumnType = z.infer<typeof datasetColumnTypeSchema>;

export const datasetColumnSchema = z.strictObject({
  name: z.string().min(1).max(256),
  type: datasetColumnTypeSchema,
  nullable: z.boolean().default(true),
});
export type DatasetColumn = z.output<typeof datasetColumnSchema>;

export const datasetSchemaSpec = z.strictObject({
  columns: z.array(datasetColumnSchema).max(512).default([]),
});
export type DatasetSchemaSpec = z.output<typeof datasetSchemaSpec>;

export const datasetNameSchema = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,119}$/);
export const datasetBranchNameSchema = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,79}$/);
export const datasetTransactionKindSchema = z.enum(['SNAPSHOT', 'APPEND', 'UPDATE', 'DELETE']);
export type DatasetTransactionKind = z.infer<typeof datasetTransactionKindSchema>;

export const datasetTransactionStateSchema = z.enum(['open', 'committed', 'aborted']);
export type DatasetTransactionState = z.infer<typeof datasetTransactionStateSchema>;

const MAX_DATASET_FILE_BYTES = 10 * 1024 * 1024;
const ISO_TIMESTAMP_RE = /^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?$/;

export const datasetFileInputSchema = z.strictObject({
  logicalPath: z.string().min(1).max(512),
  contentType: z.string().min(1).max(128).default('application/json'),
  contentBase64: z.string().optional(),
  contentText: z.string().optional(),
});
export type DatasetFileInput = z.input<typeof datasetFileInputSchema>;

export const createDatasetSchema = z.strictObject({
  name: datasetNameSchema,
  description: z.string().max(1000).optional(),
  schema: datasetSchemaSpec.default({ columns: [] }),
  primaryKey: z.array(z.string().min(1).max(256)).max(32).default([]),
  classification: classificationSchema.default(internalClassification),
  defaultBranch: datasetBranchNameSchema.default('master'),
});

export const getDatasetSchema = z.strictObject({
  datasetId: z.uuid(),
});

export const createDatasetBranchSchema = z.strictObject({
  datasetId: z.uuid(),
  branch: datasetBranchNameSchema,
  fromBranch: datasetBranchNameSchema.optional(),
});

export const mergeDatasetBranchSchema = z.strictObject({
  datasetId: z.uuid(),
  sourceBranch: datasetBranchNameSchema,
  targetBranch: datasetBranchNameSchema.optional(),
  allowSchemaDrift: z.boolean().default(false),
});

export const openDatasetTransactionSchema = z.strictObject({
  datasetId: z.uuid(),
  branch: datasetBranchNameSchema.optional(),
  kind: datasetTransactionKindSchema,
  schema: datasetSchemaSpec.optional(),
  primaryKey: z.array(z.string().min(1).max(256)).max(32).optional(),
  classification: classificationSchema.optional(),
  observedAt: z.iso.datetime({ offset: true }).optional(),
});

export const commitDatasetTransactionSchema = z.strictObject({
  datasetId: z.uuid(),
  branch: datasetBranchNameSchema.optional(),
  transactionId: z.uuid().optional(),
  kind: datasetTransactionKindSchema.optional(),
  rows: z.array(z.record(z.string(), z.unknown())).max(1_000_000).optional(),
  deleteKeys: z
    .array(z.union([z.string(), z.number(), z.record(z.string(), z.unknown())]))
    .max(1_000_000)
    .optional(),
  files: z.array(datasetFileInputSchema).max(256).optional(),
  schema: datasetSchemaSpec.optional(),
  primaryKey: z.array(z.string().min(1).max(256)).max(32).optional(),
  classification: classificationSchema.optional(),
  observedAt: z.iso.datetime({ offset: true }).optional(),
  allowSchemaDrift: z.boolean().optional(),
});

export const abortDatasetTransactionSchema = z.strictObject({
  datasetId: z.uuid().optional(),
  transactionId: z.uuid(),
});

export const readDatasetViewSchema = z.strictObject({
  datasetId: z.uuid(),
  branch: datasetBranchNameSchema.optional(),
  limit: z.number().int().min(1).max(500_000).default(1000),
  offset: z.number().int().min(0).default(0),
  asOfTransactionId: z.uuid().optional(),
});

export const diffDatasetSchemasSchema = z.strictObject({
  datasetId: z.uuid(),
  fromTransactionId: z.uuid().optional(),
  toTransactionId: z.uuid().optional(),
  fromBranch: datasetBranchNameSchema.optional(),
  toBranch: datasetBranchNameSchema.optional(),
});

export const listDatasetBranchesSchema = z.strictObject({
  datasetId: z.uuid(),
});

export const listDatasetTransactionsSchema = z.strictObject({
  datasetId: z.uuid(),
  branch: datasetBranchNameSchema.optional(),
  limit: z.number().int().min(1).max(500).default(100),
});

// --- Records & Result Interfaces ---

export interface DatasetRecord {
  id: string;
  ontology: string;
  owner: string;
  name: string;
  description: string | null;
  schema: DatasetSchemaSpec;
  schemaDigest: string;
  primaryKey: string[];
  classification: Classification;
  defaultBranch: string;
  createdBy: string;
  createdAt: string;
  updatedAt: string;
}

export interface DatasetBranchRecord {
  datasetId: string;
  ontology: string;
  owner: string;
  name: string;
  headTransactionId: string | null;
  parentBranch: string | null;
  createdBy: string;
  createdAt: string;
  updatedAt: string;
}

export interface DatasetTransactionRecord {
  id: string;
  datasetId: string;
  ontology: string;
  owner: string;
  branch: string;
  parentTransactionId: string | null;
  sequence: number;
  kind: DatasetTransactionKind;
  state: DatasetTransactionState;
  schema: DatasetSchemaSpec;
  schemaDigest: string;
  primaryKey: string[];
  classification: Classification;
  rowCount: number;
  byteSize: number;
  contentDigest: string;
  parquetBlobKey: string | null;
  parquetSha256: string | null;
  parquetByteSize: number | null;
  observedAt: string;
  createdBy: string;
  createdAt: string;
  committedAt: string | null;
}

export interface DatasetFileRecord {
  id: string;
  transactionId: string;
  datasetId: string;
  logicalPath: string;
  contentType: string;
  contentSha256: string;
  byteSize: number;
  createdAt: string;
}

export interface DatasetBranchView {
  datasetId: string;
  branch: string;
  headTransactionId: string | null;
  schema: DatasetSchemaSpec;
  schemaDigest: string;
  primaryKey: string[];
  classification: Classification;
  totalRows: number;
  rows: Record<string, unknown>[];
  files: DatasetFileRecord[];
}

export interface DatasetPreviewResult {
  datasetId: string;
  branch: string;
  headTransactionId: string | null;
  schema: DatasetSchemaSpec;
  totalRows: number;
  rows: Record<string, unknown>[];
}

export interface DatasetSchemaColumnChange {
  name: string;
  fromType: DatasetColumnType;
  toType: DatasetColumnType;
  fromNullable: boolean;
  toNullable: boolean;
  breaking: boolean;
}

export interface DatasetSchemaDiff {
  datasetId: string;
  fromSchemaDigest: string;
  toSchemaDigest: string;
  added: DatasetColumn[];
  removed: DatasetColumn[];
  changed: DatasetSchemaColumnChange[];
  compatible: boolean;
}

export interface DatasetMergeResult {
  datasetId: string;
  sourceBranch: string;
  targetBranch: string;
  headTransactionId: string | null;
  mergedTransactions: number;
  strategy: 'fast_forward' | 'snapshot_merge';
}

export interface DatasetsOptions {
  /** Authoritative clock override for deterministic tests. */
  now?: () => Date;
  /** Backing BlobStore for columnar Zstd Parquet dataset transaction blobs. */
  blobStore?: BlobStore;
  /** Local root directory when auto-creating a LocalFsBlobStore. */
  storageRoot?: string;
  /** Row storage backend: 'auto' (default Zstd Parquet when native writer is available), 'parquet', or 'postgres_rows'. */
  storageBackend?: 'auto' | 'parquet' | 'postgres_rows';
}

export interface ResolvedDatasetParquetInput {
  datasetId: string;
  branch: string;
  headTransactionId: string;
  schema: DatasetSchemaSpec;
  classification: Classification;
  rowCount: number;
  parquetPath: string;
}

// --- Schema Normalization, Inference & Compatibility ---

export function canonicalDatasetSchema(raw: DatasetSchemaSpec): DatasetSchemaSpec {
  const seen = new Set<string>();
  const columns: DatasetColumn[] = [];
  for (const col of raw.columns) {
    if (seen.has(col.name)) {
      throw new InvalidInput(`Duplicate column "${col.name}" in dataset schema`);
    }
    seen.add(col.name);
    columns.push({
      name: col.name,
      type: col.type,
      nullable: col.nullable ?? true,
    });
  }
  return { columns };
}

export function computeDatasetSchemaDigest(schema: DatasetSchemaSpec): string {
  const normalized = canonicalDatasetSchema(schema);
  const sorted = {
    columns: [...normalized.columns].sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0)),
  };
  return digest(sorted);
}

function inferValueType(value: unknown): DatasetColumnType {
  if (value === null || value === undefined) return 'unknown';
  if (typeof value === 'boolean') return 'boolean';
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) return 'string';
    return Number.isSafeInteger(value) ? 'integer' : 'number';
  }
  if (typeof value === 'string') {
    return ISO_TIMESTAMP_RE.test(value) && Number.isFinite(Date.parse(value)) ? 'timestamp' : 'string';
  }
  if (typeof value === 'object') return 'json';
  return 'unknown';
}

function widenColumnType(a: DatasetColumnType, b: DatasetColumnType): DatasetColumnType {
  if (a === 'unknown') return b;
  if (b === 'unknown') return a;
  if (a === b) return a;
  if ((a === 'integer' && b === 'number') || (a === 'number' && b === 'integer')) return 'number';
  if ((a === 'timestamp' && b === 'string') || (a === 'string' && b === 'timestamp')) return 'string';
  if (a === 'json' || b === 'json') return 'json';
  return 'string';
}

function isValueCompatibleWithColumnType(value: unknown, colType: DatasetColumnType): boolean {
  if (colType === 'unknown') return true;
  if (colType === 'json') return true;
  const inferred = inferValueType(value);
  if (colType === inferred) return true;
  if (colType === 'number' && inferred === 'integer') return true;
  if (colType === 'string' && inferred === 'timestamp') return true;
  return false;
}

function validateRowsAgainstDatasetSchema(
  rows: readonly Record<string, unknown>[],
  schema: DatasetSchemaSpec,
): void {
  if (schema.columns.length === 0 || rows.length === 0) return;
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i]!;
    for (const col of schema.columns) {
      const val = row[col.name];
      if (val === null || val === undefined) {
        if (!col.nullable) {
          throw new InvalidInput(
            `Row ${i} violates dataset schema: non-nullable column "${col.name}" is missing or null`,
          );
        }
        continue;
      }
      if (!isValueCompatibleWithColumnType(val, col.type)) {
        throw new InvalidInput(
          `Row ${i} violates dataset schema: column "${col.name}" expects ${col.type}, got ${inferValueType(val)}`,
        );
      }
    }
  }
}

export function inferDatasetSchemaFromRows(rows: readonly Record<string, unknown>[]): DatasetSchemaSpec {
  const order: string[] = [];
  const types = new Map<string, DatasetColumnType>();
  const nullable = new Map<string, boolean>();
  const seenCount = new Map<string, number>();

  for (const row of rows) {
    for (const [key, val] of Object.entries(row)) {
      if (!types.has(key)) {
        order.push(key);
        types.set(key, 'unknown');
        nullable.set(key, false);
        seenCount.set(key, 0);
      }
      seenCount.set(key, (seenCount.get(key) ?? 0) + 1);
      if (val === null || val === undefined) {
        nullable.set(key, true);
      } else {
        types.set(key, widenColumnType(types.get(key)!, inferValueType(val)));
      }
    }
  }
  for (const col of order) {
    if ((seenCount.get(col) ?? 0) < rows.length) {
      nullable.set(col, true);
    }
  }
  return {
    columns: order.map(name => ({
      name,
      type: types.get(name) ?? 'unknown',
      nullable: nullable.get(name) ?? true,
    })),
  };
}

function isCompatibleTypeEvolution(fromType: DatasetColumnType, toType: DatasetColumnType): boolean {
  if (fromType === toType) return true;
  if (fromType === 'unknown') return true;
  if (fromType === 'integer' && toType === 'number') return true;
  if (fromType === 'timestamp' && toType === 'string') return true;
  return false;
}

export function computeDatasetSchemaDiff(
  fromRaw: DatasetSchemaSpec,
  toRaw: DatasetSchemaSpec,
): Omit<DatasetSchemaDiff, 'datasetId' | 'fromSchemaDigest' | 'toSchemaDigest'> {
  const from = canonicalDatasetSchema(fromRaw);
  const to = canonicalDatasetSchema(toRaw);

  // Empty baseline schema accepts any initial schema compatibly.
  if (from.columns.length === 0) {
    return {
      added: [...to.columns],
      removed: [],
      changed: [],
      compatible: true,
    };
  }

  const fromMap = new Map(from.columns.map(c => [c.name, c]));
  const toMap = new Map(to.columns.map(c => [c.name, c]));

  const added: DatasetColumn[] = [];
  const removed: DatasetColumn[] = [];
  const changed: DatasetSchemaColumnChange[] = [];

  for (const col of to.columns) {
    const prev = fromMap.get(col.name);
    if (!prev) {
      added.push(col);
      continue;
    }
    if (prev.type !== col.type || prev.nullable !== col.nullable) {
      const typeBreaking = !isCompatibleTypeEvolution(prev.type, col.type);
      const nullabilityBreaking = prev.nullable && !col.nullable;
      changed.push({
        name: col.name,
        fromType: prev.type,
        toType: col.type,
        fromNullable: prev.nullable,
        toNullable: col.nullable,
        breaking: typeBreaking || nullabilityBreaking,
      });
    }
  }

  for (const col of from.columns) {
    if (!toMap.has(col.name)) {
      removed.push(col);
    }
  }

  const compatible = removed.length === 0 && changed.every(c => !c.breaking);
  return { added, removed, changed, compatible };
}

function mergeIncrementalSchema(base: DatasetSchemaSpec, batchInferred: DatasetSchemaSpec): DatasetSchemaSpec {
  if (base.columns.length === 0) return batchInferred;
  const byName = new Map(base.columns.map(c => [c.name, { ...c }]));
  const order = base.columns.map(c => c.name);
  for (const col of batchInferred.columns) {
    const existing = byName.get(col.name);
    if (!existing) {
      order.push(col.name);
      byName.set(col.name, { name: col.name, type: col.type, nullable: true });
    } else if (col.type !== 'unknown') {
      const nextType =
        existing.type === 'unknown'
          ? col.type
          : existing.type === 'integer' && col.type === 'number'
            ? 'number'
            : existing.type === 'number' && col.type === 'integer'
              ? 'number'
              : existing.type === 'string' && col.type === 'timestamp'
                ? 'string'
                : col.type;
      byName.set(col.name, {
        name: existing.name,
        type: nextType,
        nullable: existing.nullable || col.nullable,
      });
    }
  }
  return { columns: order.map(name => byName.get(name)!) };
}

function reconcileSnapshotInferredSchema(base: DatasetSchemaSpec, batchInferred: DatasetSchemaSpec): DatasetSchemaSpec {
  if (base.columns.length === 0) return batchInferred;
  const baseByName = new Map(base.columns.map(c => [c.name, c]));
  const columns: DatasetColumn[] = [];
  for (const col of batchInferred.columns) {
    const existing = baseByName.get(col.name);
    if (!existing) {
      columns.push(col);
      continue;
    }
    const nextType: DatasetColumnType =
      col.type === 'unknown'
        ? existing.type
        : existing.type === 'unknown'
          ? col.type
          : existing.type === 'integer' && col.type === 'number'
            ? 'number'
            : existing.type === 'number' && col.type === 'integer'
              ? 'number'
              : existing.type === 'string' && col.type === 'timestamp'
                ? 'string'
                : col.type;
    columns.push({
      name: existing.name,
      type: nextType,
      nullable: existing.nullable || col.nullable,
    });
  }
  return { columns };
}

function computeRowKey(row: Record<string, unknown>, primaryKey: readonly string[]): string | null {
  if (primaryKey.length === 0) return null;
  if (primaryKey.length === 1) {
    const val = row[primaryKey[0]!];
    if (val === null || val === undefined) return null;
    return typeof val === 'object' ? canonical(val) : String(val);
  }
  const parts: unknown[] = [];
  for (const col of primaryKey) {
    const val = row[col];
    if (val === null || val === undefined) return null;
    parts.push(val);
  }
  return canonical(parts);
}

function normalizeDeleteKey(
  item: string | number | Record<string, unknown>,
  primaryKey: readonly string[],
): string {
  if (typeof item === 'string') {
    if (item.length === 0) throw new InvalidInput('Delete key cannot be empty');
    return item;
  }
  if (typeof item === 'number') {
    if (!Number.isFinite(item)) throw new InvalidInput('Delete key number must be finite');
    return String(item);
  }
  const computed = computeRowKey(item, primaryKey);
  if (computed !== null) return computed;
  if (primaryKey.length > 0) {
    throw new InvalidInput(`Delete key object is missing primary key column(s): ${primaryKey.join(', ')}`);
  }
  return canonical(item);
}

function decodeDatasetFile(raw: z.output<typeof datasetFileInputSchema>): {
  logicalPath: string;
  contentType: string;
  payload: Buffer;
  contentSha256: string;
  byteSize: number;
} {
  if (
    raw.logicalPath.includes('\0')
    || raw.logicalPath.includes('\\')
    || raw.logicalPath.startsWith('/')
    || raw.logicalPath.split('/').some(seg => seg === '' || seg === '.' || seg === '..')
  ) {
    throw new InvalidInput(`Dataset file logicalPath "${raw.logicalPath}" must be a safe relative path`);
  }
  let payload: Buffer;
  if (raw.contentBase64 !== undefined) {
    const maxBase64Chars = Math.ceil((MAX_DATASET_FILE_BYTES * 4) / 3) + 4;
    if (raw.contentBase64.length > maxBase64Chars) {
      throw new InvalidInput(`Dataset file "${raw.logicalPath}" exceeds max size (${MAX_DATASET_FILE_BYTES} bytes)`);
    }
    payload = Buffer.from(raw.contentBase64, 'base64');
  } else if (raw.contentText !== undefined) {
    payload = Buffer.from(raw.contentText, 'utf8');
  } else {
    payload = Buffer.alloc(0);
  }
  if (payload.byteLength > MAX_DATASET_FILE_BYTES) {
    throw new InvalidInput(`Dataset file "${raw.logicalPath}" exceeds max size (${MAX_DATASET_FILE_BYTES} bytes)`);
  }
  const contentSha256 = createHash('sha256').update(payload).digest('hex');
  return {
    logicalPath: raw.logicalPath,
    contentType: raw.contentType,
    payload,
    contentSha256,
    byteSize: payload.byteLength,
  };
}

// --- DDL & RLS Initialization ---

const initializedDbs = new WeakSet<Database>();
const initializingDbs = new WeakMap<Database, Promise<void>>();

/** Online-safe table-only DDL (pair with `DATASET_INDEXES` + `createIndexConcurrently` in online upgrades). */
export function datasetTableDdl(schema: string): string {
  const s = schema;
  return `
    CREATE TABLE IF NOT EXISTS ${s}.datasets (
      id uuid PRIMARY KEY,
      ontology text NOT NULL,
      owner text NOT NULL,
      name text NOT NULL,
      description text,
      schema jsonb NOT NULL DEFAULT '{"columns":[]}'::jsonb,
      schema_digest text NOT NULL,
      primary_key jsonb NOT NULL DEFAULT '[]'::jsonb,
      classification jsonb NOT NULL DEFAULT '{"sensitivity":"INTERNAL","compartments":[]}'::jsonb,
      default_branch text NOT NULL DEFAULT 'master',
      created_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      updated_at timestamptz NOT NULL DEFAULT now(),
      UNIQUE (ontology, owner, name)
    );

    CREATE TABLE IF NOT EXISTS ${s}.dataset_branches (
      dataset_id uuid NOT NULL REFERENCES ${s}.datasets(id) ON DELETE CASCADE,
      ontology text NOT NULL,
      owner text NOT NULL,
      name text NOT NULL,
      head_transaction_id uuid,
      parent_branch text,
      created_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      updated_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (dataset_id, name)
    );

    CREATE TABLE IF NOT EXISTS ${s}.dataset_transactions (
      id uuid PRIMARY KEY,
      dataset_id uuid NOT NULL REFERENCES ${s}.datasets(id) ON DELETE CASCADE,
      ontology text NOT NULL,
      owner text NOT NULL,
      branch text NOT NULL,
      parent_transaction_id uuid,
      sequence bigint NOT NULL,
      kind text NOT NULL CHECK (kind IN ('SNAPSHOT','APPEND','UPDATE','DELETE')),
      state text NOT NULL CHECK (state IN ('open','committed','aborted')),
      schema jsonb NOT NULL,
      schema_digest text NOT NULL,
      primary_key jsonb NOT NULL DEFAULT '[]'::jsonb,
      classification jsonb NOT NULL,
      row_count integer NOT NULL DEFAULT 0,
      byte_size bigint NOT NULL DEFAULT 0,
      content_digest text NOT NULL,
      parquet_blob_key text,
      parquet_sha256 text,
      parquet_byte_size bigint,
      observed_at timestamptz NOT NULL DEFAULT now(),
      created_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      committed_at timestamptz,
      UNIQUE (dataset_id, branch, sequence)
    );
    ALTER TABLE ${s}.dataset_transactions
      ADD COLUMN IF NOT EXISTS parquet_blob_key text,
      ADD COLUMN IF NOT EXISTS parquet_sha256 text,
      ADD COLUMN IF NOT EXISTS parquet_byte_size bigint;

    CREATE TABLE IF NOT EXISTS ${s}.dataset_files (
      id uuid PRIMARY KEY,
      transaction_id uuid NOT NULL REFERENCES ${s}.dataset_transactions(id) ON DELETE CASCADE,
      dataset_id uuid NOT NULL,
      ontology text NOT NULL,
      owner text NOT NULL,
      logical_path text NOT NULL,
      content_type text NOT NULL DEFAULT 'application/json',
      content_sha256 text NOT NULL,
      byte_size bigint NOT NULL DEFAULT 0,
      payload bytea,
      created_at timestamptz NOT NULL DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS ${s}.dataset_rows (
      transaction_id uuid NOT NULL REFERENCES ${s}.dataset_transactions(id) ON DELETE CASCADE,
      dataset_id uuid NOT NULL,
      ontology text NOT NULL,
      owner text NOT NULL,
      row_index integer NOT NULL,
      row_key text,
      op text NOT NULL CHECK (op IN ('upsert','delete')) DEFAULT 'upsert',
      payload jsonb,
      PRIMARY KEY (transaction_id, row_index)
    );
  `;
}

export async function initializeDatasets(db: Database): Promise<void> {
  const s = db.schema;
  const rawSchema = s.replace(/^"|"$/g, '').replaceAll('""', '"');
  const indexSql = DATASET_INDEXES
    .map(index => `CREATE INDEX IF NOT EXISTS ${index.name} ON ${s}.${index.table} ${index.definition};`)
    .join('\n    ');

  await db.query(`
    ${datasetTableDdl(s)}
    ${indexSql}

    DO $ds_rls$
    DECLARE
      schema_name text := ${pg.escapeLiteral(rawSchema)};
      has_rls boolean;
      tbl text;
      rel regclass;
    BEGIN
      SELECT EXISTS (
        SELECT 1
        FROM pg_proc p
        JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname = schema_name AND p.proname = 'rls_readable_scopes'
      ) AND EXISTS (
        SELECT 1
        FROM pg_proc p
        JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname = schema_name AND p.proname = 'rls_can_read_scope'
      ) AND EXISTS (
        SELECT 1
        FROM pg_proc p
        JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname = schema_name AND p.proname = 'rls_can_write_ontology_scope'
      ) INTO has_rls;

      IF NOT has_rls THEN
        RETURN;
      END IF;

      FOREACH tbl IN ARRAY ARRAY['datasets', 'dataset_branches', 'dataset_transactions', 'dataset_files', 'dataset_rows'] LOOP
        rel := to_regclass(format('%I.%I', schema_name, tbl));
        IF rel IS NULL THEN
          CONTINUE;
        END IF;
        IF NOT EXISTS (
          SELECT 1 FROM pg_class c WHERE c.oid = rel AND pg_has_role(current_user, c.relowner, 'MEMBER')
        ) THEN
          CONTINUE;
        END IF;

        EXECUTE format('DROP POLICY IF EXISTS eigos_owner_isolation ON %I.%I', schema_name, tbl);
        EXECUTE format('DROP POLICY IF EXISTS eigos_owner_isolation_write ON %I.%I', schema_name, tbl);
        EXECUTE format('DROP POLICY IF EXISTS eigos_owner_isolation_delete ON %I.%I', schema_name, tbl);
        EXECUTE format('DROP POLICY IF EXISTS eigos_owner_isolation_access ON %I.%I', schema_name, tbl);

        EXECUTE format(
          'CREATE POLICY eigos_owner_isolation ON %I.%I AS RESTRICTIVE USING (owner IS NOT NULL AND owner = ANY((SELECT %I.rls_readable_scopes())::text[])) WITH CHECK (%I.rls_can_write_ontology_scope(owner, ontology))',
          schema_name, tbl, schema_name, schema_name
        );
        EXECUTE format(
          'CREATE POLICY eigos_owner_isolation_write ON %I.%I AS RESTRICTIVE FOR UPDATE USING (%I.rls_can_write_ontology_scope(owner, ontology)) WITH CHECK (%I.rls_can_write_ontology_scope(owner, ontology))',
          schema_name, tbl, schema_name, schema_name
        );
        EXECUTE format(
          'CREATE POLICY eigos_owner_isolation_delete ON %I.%I AS RESTRICTIVE FOR DELETE USING (%I.rls_can_write_ontology_scope(owner, ontology))',
          schema_name, tbl, schema_name
        );
        EXECUTE format(
          'CREATE POLICY eigos_owner_isolation_access ON %I.%I USING (true) WITH CHECK (true)',
          schema_name, tbl
        );
        EXECUTE format('ALTER TABLE %I.%I ENABLE ROW LEVEL SECURITY', schema_name, tbl);
      END LOOP;
    END $ds_rls$;
  `);

  initializedDbs.add(db);
}

// --- Row Mappers ---

function toIso(value: unknown): string {
  return (value instanceof Date ? value : new Date(String(value))).toISOString();
}

function toIsoNullable(value: unknown): string | null {
  return value === null || value === undefined ? null : toIso(value);
}

function parsePrimaryKey(raw: unknown): string[] {
  if (!Array.isArray(raw)) return [];
  return raw.map(v => String(v));
}

function mapDatasetRow(row: Record<string, unknown>): DatasetRecord {
  return {
    id: String(row.id),
    ontology: String(row.ontology),
    owner: String(row.owner),
    name: String(row.name),
    description: row.description === null || row.description === undefined ? null : String(row.description),
    schema: datasetSchemaSpec.parse(row.schema),
    schemaDigest: String(row.schema_digest),
    primaryKey: parsePrimaryKey(row.primary_key),
    classification: classificationSchema.parse(row.classification),
    defaultBranch: String(row.default_branch),
    createdBy: String(row.created_by),
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
  };
}

function mapBranchRow(row: Record<string, unknown>): DatasetBranchRecord {
  return {
    datasetId: String(row.dataset_id),
    ontology: String(row.ontology),
    owner: String(row.owner),
    name: String(row.name),
    headTransactionId: row.head_transaction_id ? String(row.head_transaction_id) : null,
    parentBranch: row.parent_branch ? String(row.parent_branch) : null,
    createdBy: String(row.created_by),
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
  };
}

function mapTransactionRow(row: Record<string, unknown>): DatasetTransactionRecord {
  return {
    id: String(row.id),
    datasetId: String(row.dataset_id),
    ontology: String(row.ontology),
    owner: String(row.owner),
    branch: String(row.branch),
    parentTransactionId: row.parent_transaction_id ? String(row.parent_transaction_id) : null,
    sequence: Number(row.sequence),
    kind: row.kind as DatasetTransactionKind,
    state: row.state as DatasetTransactionState,
    schema: datasetSchemaSpec.parse(row.schema),
    schemaDigest: String(row.schema_digest),
    primaryKey: parsePrimaryKey(row.primary_key),
    classification: classificationSchema.parse(row.classification),
    rowCount: Number(row.row_count),
    byteSize: Number(row.byte_size),
    contentDigest: String(row.content_digest),
    parquetBlobKey: row.parquet_blob_key ? String(row.parquet_blob_key) : null,
    parquetSha256: row.parquet_sha256 ? String(row.parquet_sha256) : null,
    parquetByteSize:
      row.parquet_byte_size === null || row.parquet_byte_size === undefined
        ? null
        : Number(row.parquet_byte_size),
    observedAt: toIso(row.observed_at),
    createdBy: String(row.created_by),
    createdAt: toIso(row.created_at),
    committedAt: toIsoNullable(row.committed_at),
  };
}

function mapFileRow(row: Record<string, unknown>): DatasetFileRecord {
  return {
    id: String(row.id),
    transactionId: String(row.transaction_id),
    datasetId: String(row.dataset_id),
    logicalPath: String(row.logical_path),
    contentType: String(row.content_type),
    contentSha256: String(row.content_sha256),
    byteSize: Number(row.byte_size),
    createdAt: toIso(row.created_at),
  };
}

// --- Replay Engine Helper ---

interface StoredRowEntry {
  transaction_id: string;
  row_index: number;
  row_key: string | null;
  op: 'upsert' | 'delete';
  payload: Record<string, unknown> | null;
}

interface StoredFileEntry extends Record<string, unknown> {
  id: string;
  transaction_id: string;
  dataset_id: string;
  logical_path: string;
  content_type: string;
  content_sha256: string;
  byte_size: string | number;
  payload: Buffer | null;
  created_at: Date | string;
}

function replayTransactions(
  chain: readonly DatasetTransactionRecord[],
  rowsByTx: ReadonlyMap<string, readonly StoredRowEntry[]>,
  filesByTx: ReadonlyMap<string, readonly StoredFileEntry[]>,
  initialRows?: readonly Record<string, unknown>[],
  initialFiles?: readonly StoredFileEntry[],
  fallbackPrimaryKey: readonly string[] = [],
): {
  rows: Record<string, unknown>[];
  files: StoredFileEntry[];
} {
  type Slot = { key: string | null; data: Record<string, unknown> } | null;
  let slots: Slot[] = [];
  const keyToIndices = new Map<string, number[]>();
  const workingFiles = new Map<string, StoredFileEntry>();

  const registerKey = (key: string | null, idx: number) => {
    if (key === null) return;
    const list = keyToIndices.get(key);
    if (list) list.push(idx);
    else keyToIndices.set(key, [idx]);
  };

  const resetWorking = () => {
    slots = [];
    keyToIndices.clear();
    workingFiles.clear();
  };

  if (initialRows?.length) {
    for (const r of initialRows) {
      const idx = slots.length;
      const key = computeRowKey(r, fallbackPrimaryKey);
      slots.push({ key, data: structuredClone(r) });
      registerKey(key, idx);
    }
  }
  if (initialFiles?.length) {
    for (const f of initialFiles) {
      workingFiles.set(f.logical_path, f);
    }
  }

  for (const tx of chain) {
    const txRows = rowsByTx.get(tx.id) ?? [];
    const txFiles = filesByTx.get(tx.id) ?? [];
    const pk = tx.primaryKey.length > 0 ? tx.primaryKey : fallbackPrimaryKey;

    if (tx.kind === 'SNAPSHOT') {
      resetWorking();
      for (const r of txRows) {
        if (r.op !== 'upsert' || !r.payload) continue;
        const data = structuredClone(r.payload);
        const key = r.row_key ?? computeRowKey(data, pk);
        const idx = slots.length;
        slots.push({ key, data });
        registerKey(key, idx);
      }
      for (const f of txFiles) {
        workingFiles.set(f.logical_path, f);
      }
    } else if (tx.kind === 'APPEND') {
      for (const r of txRows) {
        if (r.op !== 'upsert' || !r.payload) continue;
        const data = structuredClone(r.payload);
        const key = r.row_key ?? computeRowKey(data, pk);
        const idx = slots.length;
        slots.push({ key, data });
        registerKey(key, idx);
      }
      for (const f of txFiles) {
        workingFiles.set(f.logical_path, f);
      }
    } else if (tx.kind === 'UPDATE') {
      for (const r of txRows) {
        if (r.op === 'delete') {
          const delKey = r.row_key ?? (r.payload ? computeRowKey(r.payload, pk) : null);
          if (delKey !== null) {
            const indices = keyToIndices.get(delKey);
            if (indices) {
              for (const idx of indices) slots[idx] = null;
              keyToIndices.delete(delKey);
            }
          }
          continue;
        }
        if (!r.payload) continue;
        const data = structuredClone(r.payload);
        const key = r.row_key ?? computeRowKey(data, pk);
        if (key !== null) {
          const existing = keyToIndices.get(key);
          if (existing && existing.length > 0) {
            const targetIdx = existing[0]!;
            slots[targetIdx] = { key, data };
            for (let i = 1; i < existing.length; i++) {
              slots[existing[i]!] = null;
            }
            keyToIndices.set(key, [targetIdx]);
            continue;
          }
        }
        const idx = slots.length;
        slots.push({ key, data });
        registerKey(key, idx);
      }
      for (const f of txFiles) {
        workingFiles.set(f.logical_path, f);
      }
    } else if (tx.kind === 'DELETE') {
      for (const r of txRows) {
        const delKey = r.row_key ?? (r.payload ? computeRowKey(r.payload, pk) : null);
        if (delKey === null) continue;
        const indices = keyToIndices.get(delKey);
        if (indices) {
          for (const idx of indices) slots[idx] = null;
          keyToIndices.delete(delKey);
        }
      }
    }
  }

  const rows: Record<string, unknown>[] = [];
  for (const slot of slots) {
    if (slot !== null) rows.push(slot.data);
  }
  return { rows, files: [...workingFiles.values()] };
}

// --- Datasets Runtime Service ---

export class Datasets {
  private readonly clock: () => Date;
  readonly blobStore: BlobStore;
  private readonly hasDurableBlobStorage: boolean;
  private readonly localCacheDir: string;
  private readonly storageBackend: 'auto' | 'parquet' | 'postgres_rows';

  constructor(private readonly db: Database, options?: DatasetsOptions) {
    this.clock = options?.now ?? (() => new Date());
    this.hasDurableBlobStorage =
      options?.blobStore !== undefined || hasDurableBlobStoreConfig({ rootDir: options?.storageRoot });
    this.blobStore =
      options?.blobStore ??
      configuredBlobStore({
        rootDir: options?.storageRoot,
        namespace: 'datasets',
      });
    const envBackend = foundryEnv('DATASET_STORAGE_BACKEND')?.trim().toLowerCase();
    this.storageBackend =
      options?.storageBackend ??
      (envBackend === 'parquet' || envBackend === 'postgres_rows' ? envBackend : 'auto');
    this.localCacheDir = join(
      options?.storageRoot ?? foundryEnv('DATASET_STORAGE_DIR') ?? join(tmpdir(), 'eigos-foundry-blobs'),
      'dataset-parquet-cache',
    );
  }

  private canPersistAsColumnarParquet(
    rows: readonly Record<string, unknown>[],
    schema: DatasetSchemaSpec,
  ): boolean {
    if (this.storageBackend === 'postgres_rows') return false;
    if (!this.hasDurableBlobStorage) {
      if (this.storageBackend === 'parquet') {
        throw new Conflict(
          'Dataset storageBackend="parquet" requires durable blob storage (blobStore, storageRoot, FOUNDRY_DATASET_STORAGE_DIR, FOUNDRY_BLOB_STORE_DIR, or S3 configuration)',
        );
      }
      return false;
    }
    if (!hasNativeParquetBatch()) {
      if (this.storageBackend === 'parquet') {
        throw new Conflict('Dataset storageBackend="parquet" requires native eigos-parquet-batch binary');
      }
      return false;
    }
    if (rows.length === 0 || schema.columns.length === 0) return false;
    const colMap = new Map(schema.columns.map(c => [c.name, c]));
    const requireExactKeys = this.storageBackend === 'auto' && rows.length < 1000;
    for (const row of rows) {
      const keys = Object.keys(row);
      if (requireExactKeys && keys.length !== schema.columns.length) return false;
      for (const k of keys) {
        if (!colMap.has(k)) return false;
      }
      for (const col of schema.columns) {
        if (col.type === 'unknown' && row[col.name] !== null && row[col.name] !== undefined) {
          return false;
        }
      }
    }
    return true;
  }

  private async writeParquetTransactionBlob(params: {
    owner: string;
    ontology: string;
    datasetId: string;
    txId: string;
    rows: readonly Record<string, unknown>[];
    schema: DatasetSchemaSpec;
  }): Promise<{ blobKey: string; sha256: string; byteSize: number }> {
    const workDir = await mkdtemp(join(tmpdir(), 'foundry-ds-pq-'));
    const ndjsonPath = join(workDir, 'rows.ndjson');
    const parquetPath = join(workDir, 'part-00000.parquet');
    try {
      await new Promise<void>((resolveWrite, rejectWrite) => {
        const out = createWriteStream(ndjsonPath, { mode: 0o600 });
        out.on('error', rejectWrite);
        (async () => {
          for (let i = 0; i < params.rows.length; i++) {
            const line = `${JSON.stringify(params.rows[i]!)}\n`;
            if (!out.write(line)) {
              await new Promise<void>(r => out.once('drain', r));
            }
          }
          out.end(() => resolveWrite());
        })().catch(rejectWrite);
      });

      const columns = params.schema.columns.map(c => ({
        name: c.name,
        type: (c.type === 'unknown' ? 'string' : c.type) as ProbedColumnType,
      }));
      await convertNdjsonToParquet({
        ndjsonPath,
        parquetPath,
        columns,
      });

      const safeOwner = Buffer.from(params.owner, 'utf8').toString('hex');
      const safeOnto = Buffer.from(params.ontology, 'utf8').toString('hex');
      const blobKey = `${safeOwner}/${safeOnto}/${params.datasetId}/${params.txId}/part-00000.parquet`;
      const put = await this.blobStore.putFile(blobKey, parquetPath, {
        contentType: 'application/vnd.apache.parquet',
      });
      return { blobKey: put.key, sha256: put.sha256, byteSize: put.byteSize };
    } finally {
      await rm(workDir, { recursive: true, force: true });
    }
  }

  async ensureInitialized(): Promise<void> {
    if (initializedDbs.has(this.db)) return;
    let pending = initializingDbs.get(this.db);
    if (!pending) {
      pending = (async () => {
        const s = this.db.schema;
        const { rows } = await this.db.query<{ present: boolean }>(
          `SELECT (
             to_regclass($1) IS NOT NULL
             AND to_regclass($2) IS NOT NULL
             AND to_regclass($3) IS NOT NULL
             AND to_regclass($4) IS NOT NULL
             AND to_regclass($5) IS NOT NULL
             AND EXISTS (
               SELECT 1 FROM pg_attribute
               WHERE attrelid = to_regclass($3)
                 AND attname = 'parquet_blob_key'
                 AND NOT attisdropped
             )
           ) AS present`,
          DATASET_TABLES.map(t => `${s}.${t}`),
        );
        if (rows[0]?.present) {
          initializedDbs.add(this.db);
          return;
        }
        await initializeDatasets(this.db);
      })().finally(() => {
        initializingDbs.delete(this.db);
      });
      initializingDbs.set(this.db, pending);
    }
    await pending;
  }

  private ownerSessionOptions(access: Access, model: PublishedOntology) {
    return {
      memberAccess: Boolean(access.principal.memberAccess),
      ontology: model.document.id,
    };
  }

  private async withTx<T>(
    access: Access,
    model: PublishedOntology,
    client: Sql | undefined,
    fn: (tx: Sql) => Promise<T>,
  ): Promise<T> {
    return this.db.withOwner(
      access.actorOwner,
      () => (client ? fn(client) : this.db.transaction(fn)),
      this.ownerSessionOptions(access, model),
    );
  }

  private resolveDatasetId(idOrRaw: string | { datasetId: string }): string {
    if (typeof idOrRaw === 'string') return z.uuid().parse(idOrRaw);
    return getDatasetSchema.parse(idOrRaw).datasetId;
  }

  async createDataset(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<DatasetRecord> {
    await this.ensureInitialized();
    const input = createDatasetSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner, model.document.id);
    access.require(model.document.id, 'edit_definition', model.document.id);

    const effectiveClassification = combineClassification(model.document.classification, input.classification);
    access.requireDataClassification(effectiveClassification);

    const normalizedSchema = canonicalDatasetSchema(input.schema);
    const schemaDigest = computeDatasetSchemaDigest(normalizedSchema);
    const primaryKey = [...new Set(input.primaryKey)];
    const datasetId = randomUUID();
    const s = this.db.schema;

    return this.withTx(access, model, client, async tx => {
      const existing = await this.db.query(
        `SELECT id FROM ${s}.datasets WHERE ontology=$1 AND owner=$2 AND name=$3`,
        [model.document.id, scopeOwner, input.name],
        tx,
      );
      if (existing.rows[0]) {
        throw new Conflict(`Dataset "${input.name}" already exists in scope ${scopeOwner}`);
      }

      const inserted = await this.db.query<Record<string, unknown>>(
        `INSERT INTO ${s}.datasets
          (id, ontology, owner, name, description, schema, schema_digest, primary_key, classification, default_branch, created_by)
         VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7,$8::jsonb,$9::jsonb,$10,$11)
         RETURNING *`,
        [
          datasetId,
          model.document.id,
          scopeOwner,
          input.name,
          input.description ?? null,
          JSON.stringify(normalizedSchema),
          schemaDigest,
          JSON.stringify(primaryKey),
          JSON.stringify(effectiveClassification),
          input.defaultBranch,
          access.actorOwner,
        ],
        tx,
      );

      await this.db.query(
        `INSERT INTO ${s}.dataset_branches
          (dataset_id, ontology, owner, name, head_transaction_id, parent_branch, created_by)
         VALUES ($1,$2,$3,$4,NULL,NULL,$5)`,
        [datasetId, model.document.id, scopeOwner, input.defaultBranch, access.actorOwner],
        tx,
      );

      this.db.recordTouchedScope(tx, scopeOwner);
      return mapDatasetRow(inserted.rows[0]!);
    });
  }

  async getDataset(
    access: Access,
    model: PublishedOntology,
    idOrRaw: string | { datasetId: string },
    client?: Sql,
  ): Promise<DatasetRecord> {
    await this.ensureInitialized();
    const datasetId = this.resolveDatasetId(idOrRaw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const row = await this.db.withOwner(
      access.actorOwner,
      async () => {
        const res = await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${this.db.schema}.datasets WHERE id=$1 AND owner=$2 AND ontology=$3`,
          [datasetId, scopeOwner, model.document.id],
          client,
        );
        return res.rows[0];
      },
      this.ownerSessionOptions(access, model),
    );
    if (!row) throw new NotFound('Dataset not found');
    const record = mapDatasetRow(row);
    access.requireDataClassification(combineClassification(model.document.classification, record.classification));
    return record;
  }

  async listDatasets(
    access: Access,
    model: PublishedOntology,
    rawOrClient?: unknown,
    maybeClient?: Sql,
  ): Promise<{ items: DatasetRecord[] }> {
    await this.ensureInitialized();
    const client: Sql | undefined =
      rawOrClient && typeof (rawOrClient as { query?: unknown }).query === 'function'
        ? (rawOrClient as Sql)
        : maybeClient;
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const rows = await this.db.withOwner(
      access.actorOwner,
      async () => {
        const res = await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${this.db.schema}.datasets
           WHERE owner=$1 AND ontology=$2
           ORDER BY name ASC, created_at DESC`,
          [scopeOwner, model.document.id],
          client,
        );
        return res.rows;
      },
      this.ownerSessionOptions(access, model),
    );

    const items: DatasetRecord[] = [];
    for (const row of rows) {
      const record = mapDatasetRow(row);
      if (!access.canReadScope(record.owner)) continue;
      const effectiveCls = combineClassification(model.document.classification, record.classification);
      if (!access.canSeeModelData(effectiveCls)) continue;
      access.observeClassification(effectiveCls);
      items.push(record);
    }
    return { items };
  }

  async createBranch(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<DatasetBranchRecord> {
    await this.ensureInitialized();
    const input = createDatasetBranchSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner, model.document.id);
    access.require(model.document.id, 'edit_definition', model.document.id);
    const s = this.db.schema;

    return this.withTx(access, model, client, async tx => {
      const dsRow = (
        await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${s}.datasets WHERE id=$1 AND owner=$2 AND ontology=$3 FOR SHARE`,
          [input.datasetId, scopeOwner, model.document.id],
          tx,
        )
      ).rows[0];
      if (!dsRow) throw new NotFound('Dataset not found');
      const ds = mapDatasetRow(dsRow);
      access.requireDataClassification(combineClassification(model.document.classification, ds.classification));

      const fromBranch = input.fromBranch ?? ds.defaultBranch;
      const sourceRow = (
        await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${s}.dataset_branches
           WHERE dataset_id=$1 AND owner=$2 AND ontology=$3 AND name=$4`,
          [ds.id, scopeOwner, model.document.id, fromBranch],
          tx,
        )
      ).rows[0];
      if (!sourceRow) throw new NotFound(`Source branch "${fromBranch}" not found`);

      const existing = await this.db.query(
        `SELECT 1 FROM ${s}.dataset_branches
         WHERE dataset_id=$1 AND owner=$2 AND ontology=$3 AND name=$4`,
        [ds.id, scopeOwner, model.document.id, input.branch],
        tx,
      );
      if (existing.rows[0]) {
        throw new Conflict(`Dataset branch "${input.branch}" already exists`);
      }

      const inserted = await this.db.query<Record<string, unknown>>(
        `INSERT INTO ${s}.dataset_branches
          (dataset_id, ontology, owner, name, head_transaction_id, parent_branch, created_by)
         VALUES ($1,$2,$3,$4,$5,$6,$7)
         RETURNING *`,
        [
          ds.id,
          model.document.id,
          scopeOwner,
          input.branch,
          sourceRow.head_transaction_id ?? null,
          fromBranch,
          access.actorOwner,
        ],
        tx,
      );
      this.db.recordTouchedScope(tx, scopeOwner);
      return mapBranchRow(inserted.rows[0]!);
    });
  }

  async listBranches(
    access: Access,
    model: PublishedOntology,
    idOrRaw: string | { datasetId: string },
    client?: Sql,
  ): Promise<{ items: DatasetBranchRecord[] }> {
    await this.ensureInitialized();
    const datasetId = this.resolveDatasetId(idOrRaw);
    const ds = await this.getDataset(access, model, datasetId, client);

    const rows = await this.db.withOwner(
      access.actorOwner,
      async () => {
        const res = await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${this.db.schema}.dataset_branches
           WHERE dataset_id=$1 AND owner=$2 AND ontology=$3
           ORDER BY name ASC`,
          [ds.id, ds.owner, model.document.id],
          client,
        );
        return res.rows;
      },
      this.ownerSessionOptions(access, model),
    );
    return { items: rows.map(mapBranchRow) };
  }

  async openTransaction(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<DatasetTransactionRecord> {
    await this.ensureInitialized();
    const input = openDatasetTransactionSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner, model.document.id);
    access.require(model.document.id, 'edit_definition', model.document.id);
    const s = this.db.schema;

    return this.withTx(access, model, client, async tx => {
      const dsRow = (
        await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${s}.datasets WHERE id=$1 AND owner=$2 AND ontology=$3 FOR UPDATE`,
          [input.datasetId, scopeOwner, model.document.id],
          tx,
        )
      ).rows[0];
      if (!dsRow) throw new NotFound('Dataset not found');
      const ds = mapDatasetRow(dsRow);
      access.requireDataClassification(ds.classification);

      const branchName = input.branch ?? ds.defaultBranch;
      const branchRow = (
        await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${s}.dataset_branches
           WHERE dataset_id=$1 AND owner=$2 AND ontology=$3 AND name=$4
           FOR UPDATE`,
          [ds.id, scopeOwner, model.document.id, branchName],
          tx,
        )
      ).rows[0];
      if (!branchRow) throw new NotFound(`Dataset branch "${branchName}" not found`);

      const effectiveClassification = combineClassification(
        model.document.classification,
        ds.classification,
        input.classification,
      );
      access.requireDataClassification(effectiveClassification);

      const seqRow = (
        await this.db.query<{ next_seq: string }>(
          `SELECT (COALESCE(MAX(sequence), 0) + 1)::text AS next_seq
           FROM ${s}.dataset_transactions
           WHERE dataset_id=$1 AND branch=$2`,
          [ds.id, branchName],
          tx,
        )
      ).rows[0];
      const nextSeq = Number(seqRow?.next_seq ?? 1);

      const txSchema = input.schema ? canonicalDatasetSchema(input.schema) : ds.schema;
      const txSchemaDigest = computeDatasetSchemaDigest(txSchema);
      const txPrimaryKey = input.primaryKey ? [...new Set(input.primaryKey)] : ds.primaryKey;
      const observedAt = input.observedAt ? new Date(input.observedAt).toISOString() : this.clock().toISOString();
      const emptyDigest = createHash('sha256').update(canonical({ kind: input.kind, rows: [], files: [] })).digest('hex');

      const inserted = await this.db.query<Record<string, unknown>>(
        `INSERT INTO ${s}.dataset_transactions
          (id, dataset_id, ontology, owner, branch, parent_transaction_id, sequence, kind, state,
           schema, schema_digest, primary_key, classification, row_count, byte_size, content_digest,
           observed_at, created_by, committed_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'open',$9::jsonb,$10,$11::jsonb,$12::jsonb,0,0,$13,$14::timestamptz,$15,NULL)
         RETURNING *`,
        [
          randomUUID(),
          ds.id,
          model.document.id,
          scopeOwner,
          branchName,
          branchRow.head_transaction_id ?? null,
          nextSeq,
          input.kind,
          JSON.stringify(txSchema),
          txSchemaDigest,
          JSON.stringify(txPrimaryKey),
          JSON.stringify(effectiveClassification),
          emptyDigest,
          observedAt,
          access.actorOwner,
        ],
        tx,
      );

      this.db.recordTouchedScope(tx, scopeOwner);
      return mapTransactionRow(inserted.rows[0]!);
    });
  }

  async commitTransaction(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<DatasetTransactionRecord> {
    await this.ensureInitialized();
    const input = commitDatasetTransactionSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner, model.document.id);
    access.require(model.document.id, 'edit_definition', model.document.id);
    const s = this.db.schema;

    return this.withTx(access, model, client, async tx => {
      const dsRow = (
        await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${s}.datasets WHERE id=$1 AND owner=$2 AND ontology=$3 FOR UPDATE`,
          [input.datasetId, scopeOwner, model.document.id],
          tx,
        )
      ).rows[0];
      if (!dsRow) throw new NotFound('Dataset not found');
      const ds = mapDatasetRow(dsRow);
      access.requireDataClassification(ds.classification);

      let existingOpenTx: DatasetTransactionRecord | null = null;
      if (input.transactionId) {
        const txRow = (
          await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${s}.dataset_transactions
             WHERE id=$1 AND dataset_id=$2 AND owner=$3 AND ontology=$4
             FOR UPDATE`,
            [input.transactionId, ds.id, scopeOwner, model.document.id],
            tx,
          )
        ).rows[0];
        if (!txRow) throw new NotFound('Dataset transaction not found');
        const loaded = mapTransactionRow(txRow);
        if (loaded.state !== 'open') {
          throw new Conflict(`Dataset transaction ${loaded.id} is already ${loaded.state}`);
        }
        if (input.branch !== undefined && input.branch !== loaded.branch) {
          throw new InvalidInput(`Transaction ${loaded.id} belongs to branch "${loaded.branch}", not "${input.branch}"`);
        }
        if (input.kind !== undefined && input.kind !== loaded.kind) {
          throw new InvalidInput(`Transaction ${loaded.id} has kind "${loaded.kind}", not "${input.kind}"`);
        }
        existingOpenTx = loaded;
      }

      const kind = existingOpenTx?.kind ?? input.kind;
      if (!kind) {
        throw new InvalidInput('Transaction kind is required when committing without an open transactionId');
      }
      const branchName = existingOpenTx?.branch ?? input.branch ?? ds.defaultBranch;

      const branchRow = (
        await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${s}.dataset_branches
           WHERE dataset_id=$1 AND owner=$2 AND ontology=$3 AND name=$4
           FOR UPDATE`,
          [ds.id, scopeOwner, model.document.id, branchName],
          tx,
        )
      ).rows[0];
      if (!branchRow) throw new NotFound(`Dataset branch "${branchName}" not found`);

      const prevHeadId = branchRow.head_transaction_id ? String(branchRow.head_transaction_id) : null;
      let prevHead: DatasetTransactionRecord | null = null;
      if (prevHeadId) {
        const prevRow = (
          await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${s}.dataset_transactions
             WHERE id=$1 AND dataset_id=$2 AND owner=$3 AND ontology=$4`,
            [prevHeadId, ds.id, scopeOwner, model.document.id],
            tx,
          )
        ).rows[0];
        if (prevRow) prevHead = mapTransactionRow(prevRow);
      }

      const effectiveClassification = combineClassification(
        model.document.classification,
        ds.classification,
        prevHead?.classification,
        existingOpenTx?.classification,
        input.classification,
      );
      access.requireDataClassification(effectiveClassification);

      const effectivePrimaryKey = [
        ...new Set(input.primaryKey ?? existingOpenTx?.primaryKey ?? prevHead?.primaryKey ?? ds.primaryKey),
      ];
      const rowsInput = input.rows ?? [];
      const deleteKeysInput = input.deleteKeys ?? [];
      const decodedFiles = (input.files ?? []).map(decodeDatasetFile);

      // Build normalized dataset_rows entries
      interface PreparedRow {
        rowIndex: number;
        rowKey: string | null;
        op: 'upsert' | 'delete';
        payload: Record<string, unknown> | null;
      }
      const preparedRows: PreparedRow[] = [];

      if (kind === 'DELETE') {
        for (const item of deleteKeysInput) {
          preparedRows.push({
            rowIndex: preparedRows.length,
            rowKey: normalizeDeleteKey(item, effectivePrimaryKey),
            op: 'delete',
            payload: typeof item === 'object' ? item : null,
          });
        }
        for (const row of rowsInput) {
          const key = computeRowKey(row, effectivePrimaryKey);
          if (key === null) {
            throw new InvalidInput(
              effectivePrimaryKey.length > 0
                ? `DELETE row is missing primaryKey column(s): ${effectivePrimaryKey.join(', ')}`
                : 'DELETE transaction requires deleteKeys or a declared primaryKey',
            );
          }
          preparedRows.push({
            rowIndex: preparedRows.length,
            rowKey: key,
            op: 'delete',
            payload: row,
          });
        }
      } else {
        if (kind === 'UPDATE' && rowsInput.length > 0 && effectivePrimaryKey.length === 0) {
          throw new InvalidInput('UPDATE transaction requires primaryKey on dataset or transaction');
        }
        for (const row of rowsInput) {
          const key = computeRowKey(row, effectivePrimaryKey);
          if (kind === 'UPDATE' && key === null) {
            throw new InvalidInput(`UPDATE row is missing primaryKey column(s): ${effectivePrimaryKey.join(', ')}`);
          }
          preparedRows.push({
            rowIndex: preparedRows.length,
            rowKey: key,
            op: 'upsert',
            payload: row,
          });
        }
        for (const item of deleteKeysInput) {
          preparedRows.push({
            rowIndex: preparedRows.length,
            rowKey: normalizeDeleteKey(item, effectivePrimaryKey),
            op: 'delete',
            payload: typeof item === 'object' ? item : null,
          });
        }
      }

      // Resolve effective schema & check compatibility against branch baseline
      const baselineSchema = prevHead?.schema ?? ds.schema;
      let txSchema: DatasetSchemaSpec;
      if (input.schema) {
        txSchema = canonicalDatasetSchema(input.schema);
        if (kind !== 'DELETE' && rowsInput.length > 0) {
          validateRowsAgainstDatasetSchema(rowsInput, txSchema);
        }
      } else if (existingOpenTx && existingOpenTx.schema.columns.length > 0 && rowsInput.length === 0) {
        txSchema = existingOpenTx.schema;
      } else if (kind === 'DELETE') {
        txSchema = baselineSchema;
      } else if (rowsInput.length > 0) {
        const inferred = inferDatasetSchemaFromRows(rowsInput);
        if (kind === 'SNAPSHOT') {
          txSchema = reconcileSnapshotInferredSchema(baselineSchema, inferred);
        } else {
          txSchema = mergeIncrementalSchema(baselineSchema, inferred);
        }
      } else {
        txSchema = baselineSchema;
      }

      const diff = computeDatasetSchemaDiff(baselineSchema, txSchema);
      const driftAllowed =
        input.allowSchemaDrift === true ||
        (input.allowSchemaDrift !== false && kind === 'SNAPSHOT' && input.schema !== undefined);
      if (!diff.compatible && !driftAllowed) {
        const reasons: string[] = [];
        if (diff.removed.length > 0) {
          reasons.push(`removed columns [${diff.removed.map(c => c.name).join(', ')}]`);
        }
        const breakingChanges = diff.changed.filter(c => c.breaking);
        if (breakingChanges.length > 0) {
          reasons.push(
            `incompatible column changes [${breakingChanges.map(c => `${c.name}: ${c.fromType}(nullable=${c.fromNullable})->${c.toType}(nullable=${c.toNullable})`).join(', ')}]`,
          );
        }
        throw new Conflict(
          `Incompatible schema change on dataset "${ds.name}" branch "${branchName}": ${reasons.join('; ')}. Set allowSchemaDrift=true to permit breaking schema evolution.`,
        );
      }

      const txSchemaDigest = computeDatasetSchemaDigest(txSchema);
      let byteSize = 0;
      for (const r of preparedRows) {
        if (r.payload) byteSize += Buffer.byteLength(JSON.stringify(r.payload), 'utf8');
        else if (r.rowKey) byteSize += Buffer.byteLength(r.rowKey, 'utf8');
      }
      for (const f of decodedFiles) {
        byteSize += f.byteSize;
      }
      const contentHash = createHash('sha256');
      if (preparedRows.length <= 10_000) {
        contentHash.update(
          canonical({
            kind,
            rows: preparedRows.map(r => ({ op: r.op, key: r.rowKey, payload: r.payload })),
            files: decodedFiles.map(f => ({
              logicalPath: f.logicalPath,
              contentType: f.contentType,
              contentSha256: f.contentSha256,
              byteSize: f.byteSize,
            })),
          }),
        );
      } else {
        contentHash.update(`streaming:${kind}:${preparedRows.length}:`);
        for (const r of preparedRows) {
          contentHash.update(r.op);
          contentHash.update(':');
          contentHash.update(r.rowKey ?? '');
          contentHash.update(':');
          contentHash.update(r.payload ? JSON.stringify(r.payload) : '');
          contentHash.update('\n');
        }
        for (const f of decodedFiles) {
          contentHash.update(`${f.logicalPath}:${f.contentSha256}:${f.byteSize}\n`);
        }
      }
      const contentDigest = contentHash.digest('hex');

      const observedAt = input.observedAt
        ? new Date(input.observedAt).toISOString()
        : existingOpenTx?.observedAt ?? this.clock().toISOString();
      const committedAt = this.clock().toISOString();

      let committedRow: Record<string, unknown>;
      const txId = existingOpenTx ? existingOpenTx.id : randomUUID();

      const useParquetBlob =
        (kind === 'SNAPSHOT' || kind === 'APPEND') &&
        deleteKeysInput.length === 0 &&
        preparedRows.length > 0 &&
        preparedRows.every(r => r.op === 'upsert' && r.payload !== null) &&
        this.canPersistAsColumnarParquet(rowsInput, txSchema);

      const parquetBlob = useParquetBlob
        ? await this.writeParquetTransactionBlob({
            owner: scopeOwner,
            ontology: model.document.id,
            datasetId: ds.id,
            txId,
            rows: rowsInput,
            schema: txSchema,
          })
        : null;

      if (existingOpenTx) {
        // Clear any stray prior rows/files if somehow attached
        await this.db.query(`DELETE FROM ${s}.dataset_rows WHERE transaction_id=$1`, [txId], tx);
        await this.db.query(`DELETE FROM ${s}.dataset_files WHERE transaction_id=$1`, [txId], tx);

        // Preserve monotonic commit ordering if another transaction advanced the branch while this one was open.
        let commitSeq = existingOpenTx.sequence;
        if (prevHead && commitSeq <= prevHead.sequence) {
          const seqRow = (
            await this.db.query<{ next_seq: string }>(
              `SELECT (COALESCE(MAX(sequence), 0) + 1)::text AS next_seq
               FROM ${s}.dataset_transactions
               WHERE dataset_id=$1 AND branch=$2`,
              [ds.id, branchName],
              tx,
            )
          ).rows[0];
          commitSeq = Number(seqRow?.next_seq ?? prevHead.sequence + 1);
        }

        committedRow = (
          await this.db.query<Record<string, unknown>>(
            `UPDATE ${s}.dataset_transactions
             SET parent_transaction_id=$2,
                 sequence=$3,
                 state='committed',
                 schema=$4::jsonb,
                 schema_digest=$5,
                 primary_key=$6::jsonb,
                 classification=$7::jsonb,
                 row_count=$8,
                 byte_size=$9,
                 content_digest=$10,
                 observed_at=$11::timestamptz,
                 committed_at=$12::timestamptz,
                 parquet_blob_key=$13,
                 parquet_sha256=$14,
                 parquet_byte_size=$15
             WHERE id=$1
             RETURNING *`,
            [
              txId,
              prevHeadId,
              commitSeq,
              JSON.stringify(txSchema),
              txSchemaDigest,
              JSON.stringify(effectivePrimaryKey),
              JSON.stringify(effectiveClassification),
              preparedRows.length,
              parquetBlob ? parquetBlob.byteSize + decodedFiles.reduce((a, f) => a + f.byteSize, 0) : byteSize,
              contentDigest,
              observedAt,
              committedAt,
              parquetBlob?.blobKey ?? null,
              parquetBlob?.sha256 ?? null,
              parquetBlob?.byteSize ?? null,
            ],
            tx,
          )
        ).rows[0]!;
      } else {
        const seqRow = (
          await this.db.query<{ next_seq: string }>(
            `SELECT (COALESCE(MAX(sequence), 0) + 1)::text AS next_seq
             FROM ${s}.dataset_transactions
             WHERE dataset_id=$1 AND branch=$2`,
            [ds.id, branchName],
            tx,
          )
        ).rows[0];
        const nextSeq = Number(seqRow?.next_seq ?? 1);

        committedRow = (
          await this.db.query<Record<string, unknown>>(
            `INSERT INTO ${s}.dataset_transactions
              (id, dataset_id, ontology, owner, branch, parent_transaction_id, sequence, kind, state,
               schema, schema_digest, primary_key, classification, row_count, byte_size, content_digest,
               parquet_blob_key, parquet_sha256, parquet_byte_size,
               observed_at, created_by, committed_at)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'committed',$9::jsonb,$10,$11::jsonb,$12::jsonb,$13,$14,$15,$16,$17,$18,$19::timestamptz,$20,$21::timestamptz)
             RETURNING *`,
            [
              txId,
              ds.id,
              model.document.id,
              scopeOwner,
              branchName,
              prevHeadId,
              nextSeq,
              kind,
              JSON.stringify(txSchema),
              txSchemaDigest,
              JSON.stringify(effectivePrimaryKey),
              JSON.stringify(effectiveClassification),
              preparedRows.length,
              parquetBlob ? parquetBlob.byteSize + decodedFiles.reduce((a, f) => a + f.byteSize, 0) : byteSize,
              contentDigest,
              parquetBlob?.blobKey ?? null,
              parquetBlob?.sha256 ?? null,
              parquetBlob?.byteSize ?? null,
              observedAt,
              access.actorOwner,
              committedAt,
            ],
            tx,
          )
        ).rows[0]!;
      }

      if (preparedRows.length > 0 && !parquetBlob) {
        // Chunked batch insert via jsonb_to_recordset for high throughput (UPDATE/DELETE or fallback mode)
        const CHUNK = 2000;
        for (let i = 0; i < preparedRows.length; i += CHUNK) {
          const chunk = preparedRows.slice(i, i + CHUNK).map(r => ({
            row_index: r.rowIndex,
            row_key: r.rowKey,
            op: r.op,
            payload: r.payload,
          }));
          await this.db.query(
            `INSERT INTO ${s}.dataset_rows
              (transaction_id, dataset_id, ontology, owner, row_index, row_key, op, payload)
             SELECT $1, $2, $3, $4, r.row_index, r.row_key, r.op, r.payload
             FROM jsonb_to_recordset($5::jsonb) AS r(
               row_index integer, row_key text, op text, payload jsonb
             )`,
            [txId, ds.id, model.document.id, scopeOwner, JSON.stringify(chunk)],
            tx,
          );
        }
      }

      for (const f of decodedFiles) {
        await this.db.query(
          `INSERT INTO ${s}.dataset_files
            (id, transaction_id, dataset_id, ontology, owner, logical_path, content_type, content_sha256, byte_size, payload)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
          [
            randomUUID(),
            txId,
            ds.id,
            model.document.id,
            scopeOwner,
            f.logicalPath,
            f.contentType,
            f.contentSha256,
            f.byteSize,
            f.payload,
          ],
          tx,
        );
      }

      // Advance branch head
      await this.db.query(
        `UPDATE ${s}.dataset_branches
         SET head_transaction_id=$4, updated_at=now()
         WHERE dataset_id=$1 AND owner=$2 AND ontology=$3 AND name=$5`,
        [ds.id, scopeOwner, model.document.id, txId, branchName],
        tx,
      );

      // Monotonically elevate dataset classification (and update dataset schema/PK on default branch)
      const nextDatasetClassification = combineClassification(ds.classification, effectiveClassification);
      if (branchName === ds.defaultBranch) {
        await this.db.query(
          `UPDATE ${s}.datasets
           SET schema=$2::jsonb,
               schema_digest=$3,
               primary_key=$4::jsonb,
               classification=$5::jsonb,
               updated_at=now()
           WHERE id=$1`,
          [
            ds.id,
            JSON.stringify(txSchema),
            txSchemaDigest,
            JSON.stringify(effectivePrimaryKey),
            JSON.stringify(nextDatasetClassification),
          ],
          tx,
        );
      } else {
        await this.db.query(
          `UPDATE ${s}.datasets
           SET classification=$2::jsonb,
               updated_at=now()
           WHERE id=$1`,
          [ds.id, JSON.stringify(nextDatasetClassification)],
          tx,
        );
      }

      this.db.recordTouchedScope(tx, scopeOwner);
      return mapTransactionRow(committedRow);
    });
  }

  async abortTransaction(
    access: Access,
    model: PublishedOntology,
    txIdOrRaw: string | { datasetId?: string; transactionId: string },
    client?: Sql,
  ): Promise<DatasetTransactionRecord> {
    await this.ensureInitialized();
    const parsed =
      typeof txIdOrRaw === 'string'
        ? { transactionId: z.uuid().parse(txIdOrRaw), datasetId: undefined }
        : abortDatasetTransactionSchema.parse(txIdOrRaw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner, model.document.id);
    access.require(model.document.id, 'edit_definition', model.document.id);
    const s = this.db.schema;

    return this.withTx(access, model, client, async tx => {
      const existing = (
        await this.db.query<Record<string, unknown>>(
          parsed.datasetId
            ? `SELECT * FROM ${s}.dataset_transactions
               WHERE id=$1 AND owner=$2 AND ontology=$3 AND dataset_id=$4
               FOR UPDATE`
            : `SELECT * FROM ${s}.dataset_transactions
               WHERE id=$1 AND owner=$2 AND ontology=$3
               FOR UPDATE`,
          parsed.datasetId
            ? [parsed.transactionId, scopeOwner, model.document.id, parsed.datasetId]
            : [parsed.transactionId, scopeOwner, model.document.id],
          tx,
        )
      ).rows[0];
      if (!existing) throw new NotFound('Dataset transaction not found');
      const record = mapTransactionRow(existing);
      access.requireDataClassification(combineClassification(model.document.classification, record.classification));
      if (record.state === 'committed') {
        throw new Conflict(`Cannot abort already-committed dataset transaction ${record.id}`);
      }
      if (record.state === 'aborted') {
        return record;
      }

      const updated = (
        await this.db.query<Record<string, unknown>>(
          `UPDATE ${s}.dataset_transactions SET state='aborted' WHERE id=$1 RETURNING *`,
          [record.id],
          tx,
        )
      ).rows[0]!;
      this.db.recordTouchedScope(tx, scopeOwner);
      return mapTransactionRow(updated);
    });
  }

  async listTransactions(
    access: Access,
    model: PublishedOntology,
    idOrRaw: string | { datasetId: string; branch?: string; limit?: number },
    branchArg?: string,
    client?: Sql,
  ): Promise<{ items: DatasetTransactionRecord[] }> {
    await this.ensureInitialized();
    const parsed =
      typeof idOrRaw === 'string'
        ? listDatasetTransactionsSchema.parse({ datasetId: idOrRaw, ...(branchArg !== undefined ? { branch: branchArg } : {}) })
        : listDatasetTransactionsSchema.parse(idOrRaw);
    const ds = await this.getDataset(access, model, parsed.datasetId, client);

    const clauses = ['dataset_id=$1', 'owner=$2', 'ontology=$3'];
    const values: unknown[] = [ds.id, ds.owner, model.document.id];
    if (parsed.branch !== undefined) {
      values.push(parsed.branch);
      clauses.push(`branch=$${values.length}`);
    }
    values.push(parsed.limit);

    const rows = await this.db.withOwner(
      access.actorOwner,
      async () => {
        const res = await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${this.db.schema}.dataset_transactions
           WHERE ${clauses.join(' AND ')}
           ORDER BY sequence DESC, created_at DESC
           LIMIT $${values.length}`,
          values,
          client,
        );
        return res.rows;
      },
      this.ownerSessionOptions(access, model),
    );

    const items: DatasetTransactionRecord[] = [];
    for (const row of rows) {
      const rec = mapTransactionRow(row);
      const effectiveCls = combineClassification(model.document.classification, rec.classification);
      if (!access.canSeeModelData(effectiveCls)) continue;
      access.observeClassification(effectiveCls);
      items.push(rec);
    }
    return { items };
  }

  private async loadCommittedActiveChain(
    datasetId: string,
    owner: string,
    ontology: string,
    headTransactionId: string,
    client?: Sql,
  ): Promise<DatasetTransactionRecord[]> {
    const s = this.db.schema;
    const { rows } = await this.db.query<Record<string, unknown>>(
      `WITH RECURSIVE chain(
         id, dataset_id, ontology, owner, branch, parent_transaction_id, sequence, kind, state,
         schema, schema_digest, primary_key, classification, row_count, byte_size, content_digest,
         parquet_blob_key, parquet_sha256, parquet_byte_size,
         observed_at, created_by, created_at, committed_at, depth
       ) AS (
         SELECT id, dataset_id, ontology, owner, branch, parent_transaction_id, sequence, kind, state,
                schema, schema_digest, primary_key, classification, row_count, byte_size, content_digest,
                parquet_blob_key, parquet_sha256, parquet_byte_size,
                observed_at, created_by, created_at, committed_at, 0
         FROM ${s}.dataset_transactions
         WHERE id=$1 AND dataset_id=$2 AND owner=$3 AND ontology=$4 AND state='committed'
         UNION ALL
         SELECT t.id, t.dataset_id, t.ontology, t.owner, t.branch, t.parent_transaction_id, t.sequence, t.kind, t.state,
                t.schema, t.schema_digest, t.primary_key, t.classification, t.row_count, t.byte_size, t.content_digest,
                t.parquet_blob_key, t.parquet_sha256, t.parquet_byte_size,
                t.observed_at, t.created_by, t.created_at, t.committed_at, c.depth + 1
         FROM ${s}.dataset_transactions t
         JOIN chain c ON t.id = c.parent_transaction_id
         WHERE t.dataset_id=$2 AND t.owner=$3 AND t.ontology=$4 AND t.state='committed'
           AND c.kind <> 'SNAPSHOT'
           AND c.depth < 10000
       )
       SELECT * FROM chain ORDER BY depth DESC`,
      [headTransactionId, datasetId, owner, ontology],
      client,
    );
    const chain = rows.map(mapTransactionRow);
    const oldest = chain[0];
    if (oldest && oldest.kind !== 'SNAPSHOT' && oldest.parentTransactionId !== null) {
      throw new Conflict(
        `Dataset transaction chain for "${datasetId}" is incomplete (oldest loaded transaction ${oldest.id} is ${oldest.kind} with parent ${oldest.parentTransactionId}; exceeded 10000-commit chain depth limit or missing parent). Compact with a SNAPSHOT transaction before reading or merging.`,
      );
    }
    return chain;
  }

  private async loadFullAncestry(
    datasetId: string,
    owner: string,
    ontology: string,
    headTransactionId: string,
    client?: Sql,
  ): Promise<DatasetTransactionRecord[]> {
    const s = this.db.schema;
    const { rows } = await this.db.query<Record<string, unknown>>(
      `WITH RECURSIVE anc(
         id, dataset_id, ontology, owner, branch, parent_transaction_id, sequence, kind, state,
         schema, schema_digest, primary_key, classification, row_count, byte_size, content_digest,
         parquet_blob_key, parquet_sha256, parquet_byte_size,
         observed_at, created_by, created_at, committed_at, depth
       ) AS (
         SELECT id, dataset_id, ontology, owner, branch, parent_transaction_id, sequence, kind, state,
                schema, schema_digest, primary_key, classification, row_count, byte_size, content_digest,
                parquet_blob_key, parquet_sha256, parquet_byte_size,
                observed_at, created_by, created_at, committed_at, 0
         FROM ${s}.dataset_transactions
         WHERE id=$1 AND dataset_id=$2 AND owner=$3 AND ontology=$4 AND state='committed'
         UNION ALL
         SELECT t.id, t.dataset_id, t.ontology, t.owner, t.branch, t.parent_transaction_id, t.sequence, t.kind, t.state,
                t.schema, t.schema_digest, t.primary_key, t.classification, t.row_count, t.byte_size, t.content_digest,
                t.parquet_blob_key, t.parquet_sha256, t.parquet_byte_size,
                t.observed_at, t.created_by, t.created_at, t.committed_at, a.depth + 1
         FROM ${s}.dataset_transactions t
         JOIN anc a ON t.id = a.parent_transaction_id
         WHERE t.dataset_id=$2 AND t.owner=$3 AND t.ontology=$4 AND t.state='committed'
           AND a.depth < 10000
       )
       SELECT * FROM anc ORDER BY depth ASC`,
      [headTransactionId, datasetId, owner, ontology],
      client,
    );
    const ancestry = rows.map(mapTransactionRow);
    const oldest = ancestry[ancestry.length - 1];
    if (oldest && oldest.parentTransactionId !== null) {
      throw new Conflict(
        `Dataset ancestry for "${datasetId}" is incomplete (oldest loaded transaction ${oldest.id} still has parent ${oldest.parentTransactionId}; exceeded 10000-commit ancestry limit or missing parent).`,
      );
    }
    return ancestry;
  }

  private async loadRowsAndFilesForTransactions(
    txIds: readonly string[],
    owner: string,
    ontology: string,
    client?: Sql,
    includeFilePayloads = true,
  ): Promise<{
    rowsByTx: Map<string, StoredRowEntry[]>;
    filesByTx: Map<string, StoredFileEntry[]>;
  }> {
    const rowsByTx = new Map<string, StoredRowEntry[]>();
    const filesByTx = new Map<string, StoredFileEntry[]>();
    if (txIds.length === 0) return { rowsByTx, filesByTx };
    const s = this.db.schema;

    const rowRes = await this.db.query<StoredRowEntry>(
      `SELECT transaction_id, row_index, row_key, op, payload
       FROM ${s}.dataset_rows
       WHERE transaction_id = ANY($1::uuid[]) AND owner=$2 AND ontology=$3
       ORDER BY transaction_id, row_index ASC`,
      [txIds, owner, ontology],
      client,
    );
    for (const r of rowRes.rows) {
      const txId = String(r.transaction_id);
      const list = rowsByTx.get(txId);
      const entry: StoredRowEntry = {
        transaction_id: txId,
        row_index: Number(r.row_index),
        row_key: r.row_key === null || r.row_key === undefined ? null : String(r.row_key),
        op: r.op,
        payload: (r.payload as Record<string, unknown> | null) ?? null,
      };
      if (list) list.push(entry);
      else rowsByTx.set(txId, [entry]);
    }

    // Hydrate columnar Zstd Parquet transactions that have no rows stored in PostgreSQL dataset_rows
    const missingTxIds = txIds.filter(id => !rowsByTx.has(id));
    if (missingTxIds.length > 0) {
      const pqMetaRes = await this.db.query<{
        id: string;
        primary_key: unknown;
        parquet_blob_key: string | null;
        parquet_sha256: string | null;
      }>(
        `SELECT id, primary_key, parquet_blob_key, parquet_sha256
         FROM ${s}.dataset_transactions
         WHERE id = ANY($1::uuid[]) AND owner=$2 AND ontology=$3 AND parquet_blob_key IS NOT NULL`,
        [missingTxIds, owner, ontology],
        client,
      );
      for (const meta of pqMetaRes.rows) {
        if (!meta.parquet_blob_key) continue;
        const pk = parsePrimaryKey(meta.primary_key);
        const materialized = await this.blobStore.materializeToFile(meta.parquet_blob_key, {
          expectedSha256: meta.parquet_sha256 ?? undefined,
          cacheDir: this.localCacheDir,
        });
        try {
          const scanned = await scanParquetFile(materialized.localPath);
          const hydrated: StoredRowEntry[] = scanned.rows.map((r, idx) => ({
            transaction_id: String(meta.id),
            row_index: idx,
            row_key: computeRowKey(r.data, pk),
            op: 'upsert' as const,
            payload: r.data,
          }));
          rowsByTx.set(String(meta.id), hydrated);
        } finally {
          if (materialized.temporary) {
            await rm(materialized.localPath, { force: true }).catch(() => {});
          }
        }
      }
    }

    const fileRes = await this.db.query<StoredFileEntry>(
      `SELECT id, transaction_id, dataset_id, logical_path, content_type, content_sha256, byte_size, ${includeFilePayloads ? 'payload' : 'NULL::bytea AS payload'}, created_at
       FROM ${s}.dataset_files
       WHERE transaction_id = ANY($1::uuid[]) AND owner=$2 AND ontology=$3
       ORDER BY created_at ASC, logical_path ASC`,
      [txIds, owner, ontology],
      client,
    );
    for (const f of fileRes.rows) {
      const txId = String(f.transaction_id);
      const list = filesByTx.get(txId);
      if (list) list.push(f);
      else filesByTx.set(txId, [f]);
    }

    return { rowsByTx, filesByTx };
  }

  async readBranchView(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<DatasetBranchView> {
    await this.ensureInitialized();
    const input = readDatasetViewSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);
    const s = this.db.schema;

    return this.db.withOwner(
      access.actorOwner,
      async () => {
        const dsRow = (
          await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${s}.datasets WHERE id=$1 AND owner=$2 AND ontology=$3`,
            [input.datasetId, scopeOwner, model.document.id],
            client,
          )
        ).rows[0];
        if (!dsRow) throw new NotFound('Dataset not found');
        const ds = mapDatasetRow(dsRow);
        access.requireDataClassification(combineClassification(model.document.classification, ds.classification));

        const branchName = input.branch ?? ds.defaultBranch;
        const branchRow = (
          await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${s}.dataset_branches
             WHERE dataset_id=$1 AND owner=$2 AND ontology=$3 AND name=$4`,
            [ds.id, scopeOwner, model.document.id, branchName],
            client,
          )
        ).rows[0];
        if (!branchRow) throw new NotFound(`Dataset branch "${branchName}" not found`);

        let headTxId: string | null = branchRow.head_transaction_id ? String(branchRow.head_transaction_id) : null;
        if (input.asOfTransactionId) {
          const asOfRow = (
            await this.db.query<Record<string, unknown>>(
              `SELECT * FROM ${s}.dataset_transactions
               WHERE id=$1 AND dataset_id=$2 AND owner=$3 AND ontology=$4`,
              [input.asOfTransactionId, ds.id, scopeOwner, model.document.id],
              client,
            )
          ).rows[0];
          if (!asOfRow) throw new NotFound(`Dataset transaction ${input.asOfTransactionId} not found`);
          const asOfTx = mapTransactionRow(asOfRow);
          if (asOfTx.state !== 'committed') {
            throw new Conflict(`Cannot read view as of ${asOfTx.state} transaction ${asOfTx.id}`);
          }
          if (input.branch !== undefined) {
            if (!headTxId) {
              throw new NotFound(`Transaction ${asOfTx.id} is not on branch "${branchName}"`);
            }
            if (asOfTx.branch !== branchName) {
              const branchAncestry = await this.loadFullAncestry(ds.id, scopeOwner, model.document.id, headTxId, client);
              if (!branchAncestry.some(a => a.id === asOfTx.id)) {
                throw new NotFound(`Transaction ${asOfTx.id} is not on branch "${branchName}"`);
              }
            }
          }
          headTxId = asOfTx.id;
        }

        if (!headTxId) {
          const emptyCls = combineClassification(model.document.classification, ds.classification);
          access.requireDataClassification(emptyCls);
          return {
            datasetId: ds.id,
            branch: branchName,
            headTransactionId: null,
            schema: ds.schema,
            schemaDigest: ds.schemaDigest,
            primaryKey: ds.primaryKey,
            classification: emptyCls,
            totalRows: 0,
            rows: [],
            files: [],
          };
        }

        const chain = await this.loadCommittedActiveChain(ds.id, scopeOwner, model.document.id, headTxId, client);
        if (chain.length === 0) {
          throw new NotFound(`Committed transaction chain for ${headTxId} not found`);
        }

        const effectiveClassification = combineClassification(
          model.document.classification,
          ds.classification,
          ...chain.map(t => t.classification),
        );
        access.requireDataClassification(effectiveClassification);

        const headTx = chain[chain.length - 1]!;

        // Zero-full-decode streaming Parquet slice when active chain is a single SNAPSHOT Parquet blob
        if (chain.length === 1 && headTx.kind === 'SNAPSHOT' && headTx.parquetBlobKey) {
          const materialized = await this.blobStore.materializeToFile(headTx.parquetBlobKey, {
            expectedSha256: headTx.parquetSha256 ?? undefined,
            cacheDir: this.localCacheDir,
          });
          let pagedRows: Record<string, unknown>[];
          try {
            const scanned = await scanParquetFile(materialized.localPath, {
              offset: input.offset,
              limit: input.limit,
            });
            pagedRows = scanned.rows.map(r => r.data);
          } finally {
            if (materialized.temporary) {
              await rm(materialized.localPath, { force: true }).catch(() => {});
            }
          }
          const fileRes = await this.db.query<StoredFileEntry>(
            `SELECT id, transaction_id, dataset_id, logical_path, content_type, content_sha256, byte_size, NULL::bytea AS payload, created_at
             FROM ${s}.dataset_files
             WHERE transaction_id = $1 AND owner=$2 AND ontology=$3
             ORDER BY created_at ASC, logical_path ASC`,
            [headTx.id, scopeOwner, model.document.id],
            client,
          );
          return {
            datasetId: ds.id,
            branch: branchName,
            headTransactionId: headTx.id,
            schema: headTx.schema,
            schemaDigest: headTx.schemaDigest,
            primaryKey: headTx.primaryKey,
            classification: effectiveClassification,
            totalRows: headTx.rowCount,
            rows: pagedRows,
            files: fileRes.rows.map(mapFileRow),
          };
        }

        const { rowsByTx, filesByTx } = await this.loadRowsAndFilesForTransactions(
          chain.map(t => t.id),
          scopeOwner,
          model.document.id,
          client,
          false,
        );

        const replayed = replayTransactions(chain, rowsByTx, filesByTx, undefined, undefined, headTx.primaryKey);
        const pagedRows = replayed.rows.slice(input.offset, input.offset + input.limit);

        return {
          datasetId: ds.id,
          branch: branchName,
          headTransactionId: headTx.id,
          schema: headTx.schema,
          schemaDigest: headTx.schemaDigest,
          primaryKey: headTx.primaryKey,
          classification: effectiveClassification,
          totalRows: replayed.rows.length,
          rows: pagedRows,
          files: replayed.files.map(mapFileRow),
        };
      },
      this.ownerSessionOptions(access, model),
    );
  }

  /**
   * Lightweight metadata probe for a Dataset branch (0 row reads) so pipeline planners can check
   * schema, CBAC classification, and estimated row count before choosing DataFusion pushdown.
   */
  async peekBranchMetadata(
    access: Access,
    model: PublishedOntology,
    input: { datasetId: string; branch?: string; asOfTransactionId?: string },
    client?: Sql,
  ): Promise<{
    datasetId: string;
    branch: string;
    headTransactionId: string | null;
    schema: DatasetSchemaSpec;
    classification: Classification;
    estimatedRows: number;
  }> {
    await this.ensureInitialized();
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);
    const s = this.db.schema;

    return this.db.withOwner(
      access.actorOwner,
      async () => {
        const dsRow = (
          await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${s}.datasets WHERE id=$1 AND owner=$2 AND ontology=$3`,
            [input.datasetId, scopeOwner, model.document.id],
            client,
          )
        ).rows[0];
        if (!dsRow) throw new NotFound('Dataset not found');
        const ds = mapDatasetRow(dsRow);
        access.requireDataClassification(combineClassification(model.document.classification, ds.classification));

        const branchName = input.branch ?? ds.defaultBranch;
        const branchRow = (
          await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${s}.dataset_branches
             WHERE dataset_id=$1 AND owner=$2 AND ontology=$3 AND name=$4`,
            [ds.id, scopeOwner, model.document.id, branchName],
            client,
          )
        ).rows[0];
        if (!branchRow) throw new NotFound(`Dataset branch "${branchName}" not found`);

        const headTxId = input.asOfTransactionId
          ?? (branchRow.head_transaction_id ? String(branchRow.head_transaction_id) : null);
        if (!headTxId) {
          const emptyCls = combineClassification(model.document.classification, ds.classification);
          access.requireDataClassification(emptyCls);
          return {
            datasetId: ds.id,
            branch: branchName,
            headTransactionId: null,
            schema: ds.schema,
            classification: emptyCls,
            estimatedRows: 0,
          };
        }
        const chain = await this.loadCommittedActiveChain(ds.id, scopeOwner, model.document.id, headTxId, client);
        if (chain.length === 0) throw new NotFound(`Committed transaction chain for ${headTxId} not found`);
        const effectiveCls = combineClassification(
          model.document.classification,
          ds.classification,
          ...chain.map(t => t.classification),
        );
        access.requireDataClassification(effectiveCls);
        const headTx = chain[chain.length - 1]!;
        const estimatedRows = chain.reduce((acc, t) => (t.kind === 'SNAPSHOT' ? t.rowCount : acc + t.rowCount), 0);
        return {
          datasetId: ds.id,
          branch: branchName,
          headTransactionId: headTx.id,
          schema: headTx.schema,
          classification: effectiveCls,
          estimatedRows,
        };
      },
      this.ownerSessionOptions(access, model),
    );
  }

  /**
   * Resolves a Dataset branch (or pinned `asOfTransactionId`) to a verified local Zstd Parquet file
   * for zero-JS-heap DataFusion pipeline pushdown.
   *
   * - Single-commit `SNAPSHOT` backed by Parquet returns the BlobStore file directly (zero copy on LocalFsBlobStore).
   * - Multi-commit (`SNAPSHOT + APPEND + UPDATE + DELETE`) or legacy `dataset_rows` branches materialize
   *   and cache a verified Zstd Parquet view keyed by `(headTransactionId, contentDigest)`.
   */
  async resolveBranchParquetInput(
    access: Access,
    model: PublishedOntology,
    input: { datasetId: string; branch?: string; asOfTransactionId?: string },
    client?: Sql,
  ): Promise<ResolvedDatasetParquetInput | null> {
    if (!hasNativeParquetBatch()) return null;
    await this.ensureInitialized();
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);
    const s = this.db.schema;

    return this.db.withOwner(
      access.actorOwner,
      async () => {
        const dsRow = (
          await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${s}.datasets WHERE id=$1 AND owner=$2 AND ontology=$3`,
            [input.datasetId, scopeOwner, model.document.id],
            client,
          )
        ).rows[0];
        if (!dsRow) throw new NotFound('Dataset not found');
        const ds = mapDatasetRow(dsRow);
        access.requireDataClassification(combineClassification(model.document.classification, ds.classification));

        const branchName = input.branch ?? ds.defaultBranch;
        const branchRow = (
          await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${s}.dataset_branches
             WHERE dataset_id=$1 AND owner=$2 AND ontology=$3 AND name=$4`,
            [ds.id, scopeOwner, model.document.id, branchName],
            client,
          )
        ).rows[0];
        if (!branchRow) throw new NotFound(`Dataset branch "${branchName}" not found`);

        let headTxId: string | null = branchRow.head_transaction_id ? String(branchRow.head_transaction_id) : null;
        if (input.asOfTransactionId) {
          const asOfRow = (
            await this.db.query<Record<string, unknown>>(
              `SELECT * FROM ${s}.dataset_transactions
               WHERE id=$1 AND dataset_id=$2 AND owner=$3 AND ontology=$4`,
              [input.asOfTransactionId, ds.id, scopeOwner, model.document.id],
              client,
            )
          ).rows[0];
          if (!asOfRow) throw new NotFound(`Dataset transaction ${input.asOfTransactionId} not found`);
          const asOfTx = mapTransactionRow(asOfRow);
          if (asOfTx.state !== 'committed') {
            throw new Conflict(`Cannot read view as of ${asOfTx.state} transaction ${asOfTx.id}`);
          }
          headTxId = asOfTx.id;
        }
        if (!headTxId) return null;

        const chain = await this.loadCommittedActiveChain(ds.id, scopeOwner, model.document.id, headTxId, client);
        if (chain.length === 0) return null;

        const effectiveClassification = combineClassification(
          model.document.classification,
          ds.classification,
          ...chain.map(t => t.classification),
        );
        access.requireDataClassification(effectiveClassification);
        const headTx = chain[chain.length - 1]!;
        if (headTx.schema.columns.length === 0) return null;

        if (chain.length === 1 && headTx.kind === 'SNAPSHOT' && headTx.parquetBlobKey) {
          const materialized = await this.blobStore.materializeToFile(headTx.parquetBlobKey, {
            expectedSha256: headTx.parquetSha256 ?? undefined,
            cacheDir: this.localCacheDir,
          });
          return {
            datasetId: ds.id,
            branch: branchName,
            headTransactionId: headTx.id,
            schema: headTx.schema,
            classification: effectiveClassification,
            rowCount: headTx.rowCount,
            parquetPath: materialized.localPath,
          };
        }

        const { rowsByTx, filesByTx } = await this.loadRowsAndFilesForTransactions(
          chain.map(t => t.id),
          scopeOwner,
          model.document.id,
          client,
          false,
        );
        const replayed = replayTransactions(chain, rowsByTx, filesByTx, undefined, undefined, headTx.primaryKey);
        if (replayed.rows.length === 0) return null;

        await mkdir(this.localCacheDir, { recursive: true, mode: 0o700 });
        const cacheParquetPath = join(
          this.localCacheDir,
          `view-${headTx.id}-${headTx.contentDigest.slice(0, 16)}.parquet`,
        );
        if (!existsSync(cacheParquetPath)) {
          const workDir = await mkdtemp(join(tmpdir(), 'foundry-ds-view-pq-'));
          const ndjsonPath = join(workDir, 'view.ndjson');
          const stagedParquetPath = join(
            this.localCacheDir,
            `.tmp-view-${headTx.id}-${randomUUID()}.parquet`,
          );
          try {
            await new Promise<void>((resolveWrite, rejectWrite) => {
              const out = createWriteStream(ndjsonPath, { mode: 0o600 });
              out.on('error', rejectWrite);
              (async () => {
                for (const row of replayed.rows) {
                  if (!out.write(`${JSON.stringify(row)}\n`)) {
                    await new Promise<void>(r => out.once('drain', r));
                  }
                }
                out.end(() => resolveWrite());
              })().catch(rejectWrite);
            });
            await convertNdjsonToParquet({
              ndjsonPath,
              parquetPath: stagedParquetPath,
              columns: headTx.schema.columns.map(c => ({
                name: c.name,
                type: (c.type === 'unknown' ? 'string' : c.type) as ProbedColumnType,
              })),
            });
            await rename(stagedParquetPath, cacheParquetPath);
          } finally {
            await rm(stagedParquetPath, { force: true }).catch(() => {});
            await rm(workDir, { recursive: true, force: true });
          }
        }

        return {
          datasetId: ds.id,
          branch: branchName,
          headTransactionId: headTx.id,
          schema: headTx.schema,
          classification: effectiveClassification,
          rowCount: replayed.rows.length,
          parquetPath: cacheParquetPath,
        };
      },
      this.ownerSessionOptions(access, model),
    );
  }

  async previewRows(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<DatasetPreviewResult> {
    const obj = raw && typeof raw === 'object' ? (raw as Record<string, unknown>) : {};
    const view = await this.readBranchView(
      access,
      model,
      { limit: 50, ...obj },
      client,
    );
    return {
      datasetId: view.datasetId,
      branch: view.branch,
      headTransactionId: view.headTransactionId,
      schema: view.schema,
      totalRows: view.totalRows,
      rows: view.rows,
    };
  }

  async mergeBranch(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<DatasetMergeResult> {
    await this.ensureInitialized();
    const input = mergeDatasetBranchSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner, model.document.id);
    access.require(model.document.id, 'edit_definition', model.document.id);
    const s = this.db.schema;

    return this.withTx(access, model, client, async tx => {
      const dsRow = (
        await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${s}.datasets WHERE id=$1 AND owner=$2 AND ontology=$3 FOR UPDATE`,
          [input.datasetId, scopeOwner, model.document.id],
          tx,
        )
      ).rows[0];
      if (!dsRow) throw new NotFound('Dataset not found');
      const ds = mapDatasetRow(dsRow);
      access.requireDataClassification(ds.classification);

      const targetBranchName = input.targetBranch ?? ds.defaultBranch;
      if (input.sourceBranch === targetBranchName) {
        throw new InvalidInput('sourceBranch and targetBranch must be different');
      }

      const branchRows = (
        await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${s}.dataset_branches
           WHERE dataset_id=$1 AND owner=$2 AND ontology=$3 AND name = ANY($4::text[])
           ORDER BY name ASC
           FOR UPDATE`,
          [ds.id, scopeOwner, model.document.id, [input.sourceBranch, targetBranchName]],
          tx,
        )
      ).rows;
      const sourceBranchRow = branchRows.find(r => String(r.name) === input.sourceBranch);
      const targetBranchRow = branchRows.find(r => String(r.name) === targetBranchName);
      if (!sourceBranchRow) throw new NotFound(`Source branch "${input.sourceBranch}" not found`);
      if (!targetBranchRow) throw new NotFound(`Target branch "${targetBranchName}" not found`);

      const sourceHeadId = sourceBranchRow.head_transaction_id ? String(sourceBranchRow.head_transaction_id) : null;
      const targetHeadId = targetBranchRow.head_transaction_id ? String(targetBranchRow.head_transaction_id) : null;

      if (!sourceHeadId) {
        return {
          datasetId: ds.id,
          sourceBranch: input.sourceBranch,
          targetBranch: targetBranchName,
          headTransactionId: targetHeadId,
          mergedTransactions: 0,
          strategy: 'fast_forward',
        };
      }

      const sourceAncestry = await this.loadFullAncestry(ds.id, scopeOwner, model.document.id, sourceHeadId, tx);
      const sourceHead = sourceAncestry[0]!;
      const targetAncestry = targetHeadId
        ? await this.loadFullAncestry(ds.id, scopeOwner, model.document.id, targetHeadId, tx)
        : [];
      const targetHead = targetAncestry[0] ?? null;

      // Enforce monotonic classification across dataset + target + source
      const sourceActiveChain = await this.loadCommittedActiveChain(ds.id, scopeOwner, model.document.id, sourceHeadId, tx);
      const targetActiveChain = targetHeadId
        ? await this.loadCommittedActiveChain(ds.id, scopeOwner, model.document.id, targetHeadId, tx)
        : [];

      const mergedClassification = combineClassification(
        model.document.classification,
        ds.classification,
        ...targetActiveChain.map(t => t.classification),
        ...sourceActiveChain.map(t => t.classification),
      );
      access.requireDataClassification(mergedClassification);

      // No-op if sourceHead is already contained in targetAncestry (source is at or behind target).
      if (targetHeadId !== null && targetAncestry.some(t => t.id === sourceHeadId)) {
        return {
          datasetId: ds.id,
          sourceBranch: input.sourceBranch,
          targetBranch: targetBranchName,
          headTransactionId: targetHeadId,
          mergedTransactions: 0,
          strategy: 'fast_forward',
        };
      }

      // Enforce schema compatibility against target branch head
      const targetSchema = targetHead?.schema ?? ds.schema;
      const schemaDiff = computeDatasetSchemaDiff(targetSchema, sourceHead.schema);
      if (!schemaDiff.compatible && !input.allowSchemaDrift) {
        throw new Conflict(
          `Cannot merge branch "${input.sourceBranch}" into "${targetBranchName}": incompatible schema change. Set allowSchemaDrift=true to force.`,
        );
      }

      // Fast-forward check: targetHead is null OR targetHead appears in sourceAncestry
      const targetIdxInSource = targetHeadId ? sourceAncestry.findIndex(t => t.id === targetHeadId) : sourceAncestry.length;
      if (targetHeadId === null || targetIdxInSource !== -1) {
        const mergedTransactions = targetHeadId === null ? sourceAncestry.length : targetIdxInSource;
        await this.db.query(
          `UPDATE ${s}.dataset_branches
           SET head_transaction_id=$4, updated_at=now()
           WHERE dataset_id=$1 AND owner=$2 AND ontology=$3 AND name=$5`,
          [ds.id, scopeOwner, model.document.id, sourceHeadId, targetBranchName],
          tx,
        );
        const nextDatasetCls = combineClassification(ds.classification, mergedClassification);
        if (targetBranchName === ds.defaultBranch) {
          await this.db.query(
            `UPDATE ${s}.datasets
             SET schema=$2::jsonb,
                 schema_digest=$3,
                 primary_key=$4::jsonb,
                 classification=$5::jsonb,
                 updated_at=now()
             WHERE id=$1`,
            [
              ds.id,
              JSON.stringify(sourceHead.schema),
              sourceHead.schemaDigest,
              JSON.stringify(sourceHead.primaryKey),
              JSON.stringify(nextDatasetCls),
            ],
            tx,
          );
        } else {
          await this.db.query(
            `UPDATE ${s}.datasets SET classification=$2::jsonb, updated_at=now() WHERE id=$1`,
            [ds.id, JSON.stringify(nextDatasetCls)],
            tx,
          );
        }
        this.db.recordTouchedScope(tx, scopeOwner);
        return {
          datasetId: ds.id,
          sourceBranch: input.sourceBranch,
          targetBranch: targetBranchName,
          headTransactionId: sourceHeadId,
          mergedTransactions,
          strategy: 'fast_forward',
        };
      }

      // Divergent branches: compute LCA, replay source delta onto target materialized view, commit SNAPSHOT merge!
      const targetAncSet = new Set(targetAncestry.map(t => t.id));
      const lcaIdx = sourceAncestry.findIndex(t => targetAncSet.has(t.id));
      const sourceDeltaDesc = lcaIdx === -1 ? sourceAncestry : sourceAncestry.slice(0, lcaIdx);
      const sourceDelta = [...sourceDeltaDesc].reverse();
      if (sourceDelta.length === 0) {
        return {
          datasetId: ds.id,
          sourceBranch: input.sourceBranch,
          targetBranch: targetBranchName,
          headTransactionId: targetHeadId,
          mergedTransactions: 0,
          strategy: 'fast_forward',
        };
      }

      const neededTxIds = [...new Set([...targetActiveChain.map(t => t.id), ...sourceDelta.map(t => t.id)])];
      const { rowsByTx, filesByTx } = await this.loadRowsAndFilesForTransactions(
        neededTxIds,
        scopeOwner,
        model.document.id,
        tx,
      );

      const effectivePk = sourceHead.primaryKey.length > 0 ? sourceHead.primaryKey : (targetHead?.primaryKey ?? ds.primaryKey);
      const targetView = replayTransactions(targetActiveChain, rowsByTx, filesByTx, undefined, undefined, effectivePk);
      const merged = replayTransactions(
        sourceDelta,
        rowsByTx,
        filesByTx,
        targetView.rows,
        targetView.files,
        effectivePk,
      );

      const mergedSchema = mergeIncrementalSchema(targetSchema, sourceHead.schema);
      const mergedSchemaFinal = schemaDiff.compatible ? mergedSchema : sourceHead.schema;
      const mergedSchemaDigest = computeDatasetSchemaDigest(mergedSchemaFinal);

      const preparedFiles = merged.files.map(f => {
        const buf = f.payload ? (Buffer.isBuffer(f.payload) ? f.payload : Buffer.from(f.payload)) : Buffer.alloc(0);
        return {
          logicalPath: String(f.logical_path),
          contentType: String(f.content_type),
          contentSha256: String(f.content_sha256),
          byteSize: Number(f.byte_size),
          payload: buf,
        };
      });

      let byteSize = 0;
      for (const r of merged.rows) byteSize += Buffer.byteLength(JSON.stringify(r), 'utf8');
      for (const f of preparedFiles) byteSize += f.byteSize;

      const mergeHash = createHash('sha256');
      if (merged.rows.length <= 10_000) {
        mergeHash.update(
          canonical({
            kind: 'SNAPSHOT',
            rows: merged.rows.map(r => ({ op: 'upsert', key: computeRowKey(r, effectivePk), payload: r })),
            files: preparedFiles.map(f => ({
              logicalPath: f.logicalPath,
              contentType: f.contentType,
              contentSha256: f.contentSha256,
              byteSize: f.byteSize,
            })),
          }),
        );
      } else {
        mergeHash.update(`streaming:SNAPSHOT:${merged.rows.length}:`);
        for (const r of merged.rows) {
          mergeHash.update(`upsert:${computeRowKey(r, effectivePk) ?? ''}:${JSON.stringify(r)}\n`);
        }
        for (const f of preparedFiles) {
          mergeHash.update(`${f.logicalPath}:${f.contentSha256}:${f.byteSize}\n`);
        }
      }
      const contentDigest = mergeHash.digest('hex');

      const seqRow = (
        await this.db.query<{ next_seq: string }>(
          `SELECT (COALESCE(MAX(sequence), 0) + 1)::text AS next_seq
           FROM ${s}.dataset_transactions
           WHERE dataset_id=$1 AND branch=$2`,
          [ds.id, targetBranchName],
          tx,
        )
      ).rows[0];
      const nextSeq = Number(seqRow?.next_seq ?? 1);
      const mergeTxId = randomUUID();
      const nowIso = this.clock().toISOString();

      const mergeParquetBlob =
        merged.rows.length > 0 && this.canPersistAsColumnarParquet(merged.rows, mergedSchemaFinal)
          ? await this.writeParquetTransactionBlob({
              owner: scopeOwner,
              ontology: model.document.id,
              datasetId: ds.id,
              txId: mergeTxId,
              rows: merged.rows,
              schema: mergedSchemaFinal,
            })
          : null;

      await this.db.query(
        `INSERT INTO ${s}.dataset_transactions
          (id, dataset_id, ontology, owner, branch, parent_transaction_id, sequence, kind, state,
           schema, schema_digest, primary_key, classification, row_count, byte_size, content_digest,
           parquet_blob_key, parquet_sha256, parquet_byte_size,
           observed_at, created_by, committed_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,'SNAPSHOT','committed',$8::jsonb,$9,$10::jsonb,$11::jsonb,$12,$13,$14,$15,$16,$17,$18::timestamptz,$19,$18::timestamptz)`,
        [
          mergeTxId,
          ds.id,
          model.document.id,
          scopeOwner,
          targetBranchName,
          targetHeadId,
          nextSeq,
          JSON.stringify(mergedSchemaFinal),
          mergedSchemaDigest,
          JSON.stringify(effectivePk),
          JSON.stringify(mergedClassification),
          merged.rows.length,
          mergeParquetBlob ? mergeParquetBlob.byteSize + preparedFiles.reduce((a, f) => a + f.byteSize, 0) : byteSize,
          contentDigest,
          mergeParquetBlob?.blobKey ?? null,
          mergeParquetBlob?.sha256 ?? null,
          mergeParquetBlob?.byteSize ?? null,
          nowIso,
          access.actorOwner,
        ],
        tx,
      );

      if (merged.rows.length > 0 && !mergeParquetBlob) {
        const CHUNK = 2000;
        for (let i = 0; i < merged.rows.length; i += CHUNK) {
          const chunk = merged.rows.slice(i, i + CHUNK).map((payload, offset) => ({
            row_index: i + offset,
            row_key: computeRowKey(payload, effectivePk),
            op: 'upsert',
            payload,
          }));
          await this.db.query(
            `INSERT INTO ${s}.dataset_rows
              (transaction_id, dataset_id, ontology, owner, row_index, row_key, op, payload)
             SELECT $1, $2, $3, $4, r.row_index, r.row_key, r.op, r.payload
             FROM jsonb_to_recordset($5::jsonb) AS r(
               row_index integer, row_key text, op text, payload jsonb
             )`,
            [mergeTxId, ds.id, model.document.id, scopeOwner, JSON.stringify(chunk)],
            tx,
          );
        }
      }

      for (const f of preparedFiles) {
        await this.db.query(
          `INSERT INTO ${s}.dataset_files
            (id, transaction_id, dataset_id, ontology, owner, logical_path, content_type, content_sha256, byte_size, payload)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
          [
            randomUUID(),
            mergeTxId,
            ds.id,
            model.document.id,
            scopeOwner,
            f.logicalPath,
            f.contentType,
            f.contentSha256,
            f.byteSize,
            f.payload,
          ],
          tx,
        );
      }

      await this.db.query(
        `UPDATE ${s}.dataset_branches
         SET head_transaction_id=$4, updated_at=now()
         WHERE dataset_id=$1 AND owner=$2 AND ontology=$3 AND name=$5`,
        [ds.id, scopeOwner, model.document.id, mergeTxId, targetBranchName],
        tx,
      );

      const nextDatasetCls = combineClassification(ds.classification, mergedClassification);
      if (targetBranchName === ds.defaultBranch) {
        await this.db.query(
          `UPDATE ${s}.datasets
           SET schema=$2::jsonb,
               schema_digest=$3,
               primary_key=$4::jsonb,
               classification=$5::jsonb,
               updated_at=now()
           WHERE id=$1`,
          [
            ds.id,
            JSON.stringify(mergedSchemaFinal),
            mergedSchemaDigest,
            JSON.stringify(effectivePk),
            JSON.stringify(nextDatasetCls),
          ],
          tx,
        );
      } else {
        await this.db.query(
          `UPDATE ${s}.datasets SET classification=$2::jsonb, updated_at=now() WHERE id=$1`,
          [ds.id, JSON.stringify(nextDatasetCls)],
          tx,
        );
      }

      this.db.recordTouchedScope(tx, scopeOwner);
      return {
        datasetId: ds.id,
        sourceBranch: input.sourceBranch,
        targetBranch: targetBranchName,
        headTransactionId: mergeTxId,
        mergedTransactions: sourceDelta.length,
        strategy: 'snapshot_merge',
      };
    });
  }

  async diffSchemas(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<DatasetSchemaDiff> {
    await this.ensureInitialized();
    const input = diffDatasetSchemasSchema.parse(raw);
    const hasTxPair = Boolean(input.fromTransactionId && input.toTransactionId);
    const hasBranchPair = Boolean(input.fromBranch && input.toBranch);
    const hasAnyTx = Boolean(input.fromTransactionId || input.toTransactionId);
    const hasAnyBranch = Boolean(input.fromBranch || input.toBranch);

    if ((hasTxPair && hasAnyBranch) || (hasBranchPair && hasAnyTx) || (!hasTxPair && !hasBranchPair)) {
      throw new InvalidInput(
        'diffSchemas requires either (fromTransactionId, toTransactionId) or (fromBranch, toBranch)',
      );
    }

    const ds = await this.getDataset(access, model, input.datasetId, client);
    const s = this.db.schema;

    return this.db.withOwner(
      access.actorOwner,
      async () => {
        let fromSchema: DatasetSchemaSpec;
        let toSchema: DatasetSchemaSpec;
        let fromSchemaDigest: string;
        let toSchemaDigest: string;

        if (hasTxPair) {
          const res = await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${s}.dataset_transactions
             WHERE id = ANY($1::uuid[]) AND dataset_id=$2 AND owner=$3 AND ontology=$4`,
            [[input.fromTransactionId!, input.toTransactionId!], ds.id, ds.owner, model.document.id],
            client,
          );
          const byId = new Map(res.rows.map(r => [String(r.id), mapTransactionRow(r)]));
          const fromTx = byId.get(input.fromTransactionId!);
          const toTx = byId.get(input.toTransactionId!);
          if (!fromTx) throw new NotFound(`Dataset transaction ${input.fromTransactionId} not found`);
          if (!toTx) throw new NotFound(`Dataset transaction ${input.toTransactionId} not found`);
          access.requireDataClassification(combineClassification(model.document.classification, fromTx.classification));
          access.requireDataClassification(combineClassification(model.document.classification, toTx.classification));
          fromSchema = fromTx.schema;
          toSchema = toTx.schema;
          fromSchemaDigest = fromTx.schemaDigest;
          toSchemaDigest = toTx.schemaDigest;
        } else {
          const resolveBranchSchema = async (branchName: string) => {
            const bRow = (
              await this.db.query<Record<string, unknown>>(
                `SELECT * FROM ${s}.dataset_branches
                 WHERE dataset_id=$1 AND owner=$2 AND ontology=$3 AND name=$4`,
                [ds.id, ds.owner, model.document.id, branchName],
                client,
              )
            ).rows[0];
            if (!bRow) throw new NotFound(`Dataset branch "${branchName}" not found`);
            if (!bRow.head_transaction_id) {
              return { schema: ds.schema, schemaDigest: ds.schemaDigest };
            }
            const txRow = (
              await this.db.query<Record<string, unknown>>(
                `SELECT * FROM ${s}.dataset_transactions
                 WHERE id=$1 AND dataset_id=$2 AND owner=$3 AND ontology=$4`,
                [bRow.head_transaction_id, ds.id, ds.owner, model.document.id],
                client,
              )
            ).rows[0];
            if (!txRow) throw new NotFound(`Head transaction for branch "${branchName}" not found`);
            const headTx = mapTransactionRow(txRow);
            access.requireDataClassification(combineClassification(model.document.classification, headTx.classification));
            return { schema: headTx.schema, schemaDigest: headTx.schemaDigest };
          };

          const fromSide = await resolveBranchSchema(input.fromBranch!);
          const toSide = await resolveBranchSchema(input.toBranch!);
          fromSchema = fromSide.schema;
          toSchema = toSide.schema;
          fromSchemaDigest = fromSide.schemaDigest;
          toSchemaDigest = toSide.schemaDigest;
        }

        const diff = computeDatasetSchemaDiff(fromSchema, toSchema);
        return {
          datasetId: ds.id,
          fromSchemaDigest,
          toSchemaDigest,
          ...diff,
        };
      },
      this.ownerSessionOptions(access, model),
    );
  }
}
