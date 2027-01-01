import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { Conflict, FunctionFailed, InvalidInput, LimitExceededError, NotFound, PermissionDenied, canonical, digest } from '../core/identity.js';
import { timeOperation } from '../core/operation-timing.js';
import {
  allowsClassification,
  classificationSchema,
  combineClassification,
  internalClassification,
  type Classification,
} from '../ontology/classification.js';
import { validator } from '../ontology/model.js';
import { processLogTarget } from '../ontology/process-definition.js';
import { objectRefSchema, type ObjectRef } from '../ontology/schema.js';
import { Access, resource } from './access.js';
import type { ComponentFunctions } from './component-functions.js';
import type { Database, Sql } from './database.js';
import { DataConnections, InputSnapshots, type DataConnectionOptions, type InputSnapshotRecord } from './data-connections.js';
import { Datasets, datasetBranchNameSchema, type DatasetBranchView } from './datasets.js';
import { isTransientError } from './transient-errors.js';
import type { FunctionInvocationMetrics, FunctionInvocations } from './function-invocations.js';
import type { Functions } from './functions.js';
import { initializeQuarantineExtensions } from './quarantine.js';
import { Indexing } from './indexing.js';
import { resolveSourcePath } from './source-path.js';
import type { PublishedOntology } from './published-ontology.js';
import { Objects } from './objects.js';
import { canShareFullBuild, confirmSharedCapture, requireOpenSyncStream, sharedBuildDecision } from './pipeline-build-reuse.js';
import { buildVisibility, captureTimeSql, indexCountsSql, type BuildVisibility } from './pipeline-visibility.js';
import {
  shouldUseDataFusionPushdown,
  tryCompileDagToDataFusionSql,
  tryCompilePipelineToDataFusionSql,
  tryExecuteCompiledDataFusionPlan,
  type DataFusionPushdownInput,
  type PipelineExecutionEngine,
} from './pipeline-datafusion.js';

/**
 * Palantir Pipeline Builder + Data Expectations + Lineage aligned runtime (D1 PR-2 & PR-3).
 *
 * References:
 * - Pipeline Builder Overview: https://www.palantir.com/docs/foundry/pipeline-builder/overview
 * - Data Expectations Overview: https://www.palantir.com/docs/foundry/data-expectations/overview
 * - Organizations and Spaces: https://www.palantir.com/docs/foundry/security/orgs-and-spaces
 *
 * Invariants:
 * 1. Row-level quarantine (`quarantined_rows`) happens strictly BEFORE `Indexing.submitNext` so malformed rows
 *    never block the ordered Indexing stream.
 * 2. Every primary input row produces exactly one outcome in { emitted, merged, dropped, quarantined }:
 *      `inputRows === emittedRows + mergedRows + droppedRows + quarantinedRows`.
 * 3. Confirmed identity merges read `entity_bindings` (EntityResolution); ambiguous unbound matches quarantine
 *    explicitly instead of silently merging.
 * 4. Multi-input joins monotonically combine `Classification` upper bounds (sensitivity + compartments union).
 */

const FORBIDDEN_FIELD_SEGMENTS = new Set(['__proto__', 'constructor', 'prototype']);
const FORBIDDEN_FIELD_MESSAGE = 'Field path contains forbidden property segment';

function hasForbiddenFieldSegment(path: string): boolean {
  return path.split('.').some(segment => FORBIDDEN_FIELD_SEGMENTS.has(segment));
}

function assertSafeFieldPath(path: string, label = 'field path'): void {
  const parts = path.split('.');
  for (const part of parts) {
    if (!part || FORBIDDEN_FIELD_SEGMENTS.has(part)) {
      throw new InvalidInput(`${FORBIDDEN_FIELD_MESSAGE} "${part}" in ${label}`);
    }
  }
}

function parsePipelineInput<T>(schema: z.ZodType<T>, raw: unknown): T {
  const parsed = schema.safeParse(raw);
  if (parsed.success) return parsed.data;
  const forbidden = parsed.error.issues.find(issue => issue.message.startsWith(FORBIDDEN_FIELD_MESSAGE));
  if (forbidden) throw new InvalidInput(forbidden.message);
  throw parsed.error;
}

const pipelineNameSchema = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}$/);
const semverSchema = z.string().regex(/^\d+\.\d+\.\d+(?:-[A-Za-z0-9.-]+)?$/);
const stepIdSchema = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/);
const fieldNameSchema = z.string().min(1).max(128).refine(
  value => !hasForbiddenFieldSegment(value),
  { message: FORBIDDEN_FIELD_MESSAGE },
);
const aliasSchema = z.string().regex(/^[A-Za-z][A-Za-z0-9_]{0,63}$/);

const scalarValueSchema = z.union([z.string(), z.number(), z.boolean(), z.null()]);

export const rowPredicateSchema = z.discriminatedUnion('op', [
  z.strictObject({ op: z.literal('eq'), field: fieldNameSchema, value: scalarValueSchema }),
  z.strictObject({ op: z.literal('neq'), field: fieldNameSchema, value: scalarValueSchema }),
  z.strictObject({ op: z.literal('gt'), field: fieldNameSchema, value: z.union([z.number(), z.string()]) }),
  z.strictObject({ op: z.literal('gte'), field: fieldNameSchema, value: z.union([z.number(), z.string()]) }),
  z.strictObject({ op: z.literal('lt'), field: fieldNameSchema, value: z.union([z.number(), z.string()]) }),
  z.strictObject({ op: z.literal('lte'), field: fieldNameSchema, value: z.union([z.number(), z.string()]) }),
  z.strictObject({ op: z.literal('in'), field: fieldNameSchema, values: z.array(scalarValueSchema).min(1).max(200) }),
  z.strictObject({ op: z.literal('not_null'), field: fieldNameSchema }),
  z.strictObject({ op: z.literal('is_null'), field: fieldNameSchema }),
  z.strictObject({ op: z.literal('regex'), field: fieldNameSchema, pattern: z.string().min(1).max(256) }),
]);
export type RowPredicate = z.infer<typeof rowPredicateSchema>;

const normalizeRuleSchema = z.strictObject({
  field: fieldNameSchema,
  targetField: fieldNameSchema.optional(),
  trim: z.boolean().optional(),
  lowercase: z.boolean().optional(),
  uppercase: z.boolean().optional(),
  unicodeNfc: z.boolean().optional(),
  parseNumber: z.boolean().optional(),
  parseBoolean: z.boolean().optional(),
  defaultValue: scalarValueSchema.optional(),
  mapValues: z.record(z.string(), scalarValueSchema).optional(),
});

const fieldMappingRuleSchema = z.strictObject({
  targetField: fieldNameSchema,
  sourceField: fieldNameSchema.optional(),
  defaultValue: scalarValueSchema.optional(),
  trim: z.boolean().optional(),
  unicodeNfc: z.boolean().optional(),
  lowercase: z.boolean().optional(),
  uppercase: z.boolean().optional(),
  cast: z.enum(['string', 'number', 'integer', 'boolean', 'json']).optional(),
  omitEmpty: z.boolean().optional(),
});

export const aggregateMetricSchema = z.strictObject({
  as: fieldNameSchema,
  op: z.enum(['count', 'sum', 'min', 'max', 'avg', 'collect_list']),
  field: fieldNameSchema.optional(),
  maxItems: z.number().int().min(1).max(10_000).optional(),
});
export type AggregateMetric = z.output<typeof aggregateMetricSchema>;

const windowOrderBySchema = z.strictObject({
  field: fieldNameSchema,
  direction: z.enum(['asc', 'desc']).default('asc'),
});

const filterStepSchema = z.strictObject({
  id: stepIdSchema,
  kind: z.literal('filter'),
  predicate: rowPredicateSchema,
  dropReason: z.string().min(1).max(200).default('filtered_out'),
});

const normalizeStepSchema = z.strictObject({
  id: stepIdSchema,
  kind: z.literal('normalize'),
  rules: z.array(normalizeRuleSchema).min(1).max(100),
});

const mapFieldsStepSchema = z.strictObject({
  id: stepIdSchema,
  kind: z.literal('map_fields'),
  dropUnmapped: z.boolean().default(true),
  mappings: z.array(fieldMappingRuleSchema).min(1).max(128),
});

const joinStepSchema = z.strictObject({
  id: stepIdSchema,
  kind: z.literal('join'),
  rightInput: aliasSchema.optional(),
  leftInput: stepIdSchema.optional(),
  leftKey: fieldNameSchema,
  rightKey: fieldNameSchema,
  joinType: z.enum(['left', 'inner', 'right', 'full']).default('left'),
  how: z.enum(['left', 'inner', 'right', 'full']).optional(),
  selectRight: z.record(fieldNameSchema, fieldNameSchema).optional(),
  rightPrefix: z.string().regex(/^[A-Za-z0-9_]{1,32}$/).optional(),
  onMissing: z.enum(['drop', 'keep', 'quarantine']).optional(),
  dropReason: z.string().min(1).max(200).default('join_unmatched'),
  maxOutputRows: z.number().int().min(1).max(500_000).optional(),
});

const deduplicateStepSchema = z.strictObject({
  id: stepIdSchema,
  kind: z.literal('deduplicate'),
  keys: z.array(fieldNameSchema).min(1).max(10),
  orderBy: z.strictObject({
    field: fieldNameSchema,
    direction: z.enum(['asc', 'desc']).default('desc'),
  }).optional(),
  onDuplicate: z.enum(['merge_into_winner', 'drop']).default('merge_into_winner'),
  reason: z.string().min(1).max(200).default('batch_deduplicated'),
});

const splitStepSchema = z.strictObject({
  id: stepIdSchema,
  kind: z.literal('split'),
  predicate: rowPredicateSchema,
  onFalse: z.enum(['drop', 'quarantine']),
  reasonCode: z.string().min(1).max(80).default('split_rejected'),
  reasonDetail: z.string().min(1).max(300).default('Row did not match split condition'),
});

const wasmRowTransformStepSchema = z.strictObject({
  id: stepIdSchema,
  kind: z.literal('wasm_row_transform'),
  functionName: z.string().min(1).max(120),
  inputFields: z.array(fieldNameSchema).min(1).max(50).optional(),
  outputFields: z.array(fieldNameSchema).min(1).max(50),
});

const aggregateStepSchema = z.strictObject({
  id: stepIdSchema,
  kind: z.literal('aggregate'),
  groupBy: z.array(fieldNameSchema).max(32).default([]),
  metrics: z.array(aggregateMetricSchema).min(1).max(64),
});

const unionStepSchema = z.strictObject({
  id: stepIdSchema,
  kind: z.literal('union'),
  inputs: z.array(stepIdSchema).min(1).max(16).optional(),
  rightInput: aliasSchema.optional(),
  alignSchema: z.enum(['union', 'strict']).default('union'),
});

const windowStepSchema = z.strictObject({
  id: stepIdSchema,
  kind: z.literal('window'),
  partitionBy: z.array(fieldNameSchema).max(32).default([]),
  orderBy: z.array(windowOrderBySchema).min(1).max(16),
  op: z.enum(['row_number', 'rank', 'lag', 'lead', 'running_sum']),
  field: fieldNameSchema.optional(),
  offset: z.number().int().min(1).max(100).default(1),
  defaultValue: scalarValueSchema.optional(),
  as: fieldNameSchema,
});

export const pipelineStepSchema = z.discriminatedUnion('kind', [
  filterStepSchema,
  normalizeStepSchema,
  mapFieldsStepSchema,
  joinStepSchema,
  deduplicateStepSchema,
  splitStepSchema,
  wasmRowTransformStepSchema,
  aggregateStepSchema,
  unionStepSchema,
  windowStepSchema,
]);
export type PipelineStep = z.infer<typeof pipelineStepSchema>;

export const dataExpectationSchema = z.discriminatedUnion('kind', [
  z.strictObject({
    name: z.string().min(1).max(100),
    kind: z.literal('primary_key'),
    field: fieldNameSchema,
    onFailure: z.enum(['quarantine_row', 'abort_build']).default('quarantine_row'),
  }),
  z.strictObject({
    name: z.string().min(1).max(100),
    kind: z.literal('not_null'),
    field: fieldNameSchema,
    onFailure: z.enum(['quarantine_row', 'abort_build']).default('quarantine_row'),
  }),
  z.strictObject({
    name: z.string().min(1).max(100),
    kind: z.literal('enum_in'),
    field: fieldNameSchema,
    values: z.array(scalarValueSchema).min(1).max(200),
    onFailure: z.enum(['quarantine_row', 'abort_build']).default('quarantine_row'),
  }),
  z.strictObject({
    name: z.string().min(1).max(100),
    kind: z.literal('regex'),
    field: fieldNameSchema,
    pattern: z.string().min(1).max(256),
    onFailure: z.enum(['quarantine_row', 'abort_build']).default('quarantine_row'),
  }),
  z.strictObject({
    name: z.string().min(1).max(100),
    kind: z.literal('range'),
    field: fieldNameSchema,
    min: z.number().optional(),
    max: z.number().optional(),
    onFailure: z.enum(['quarantine_row', 'abort_build']).default('quarantine_row'),
  }),
  z.strictObject({
    name: z.string().min(1).max(100),
    kind: z.literal('row_expression'),
    predicate: rowPredicateSchema,
    onFailure: z.enum(['quarantine_row', 'abort_build']).default('quarantine_row'),
  }),
  z.strictObject({
    name: z.string().min(1).max(100),
    kind: z.literal('row_count_bounds'),
    minRows: z.number().int().min(0).optional(),
    maxRows: z.number().int().min(0).optional(),
    maxQuarantineRatio: z.number().min(0).max(1).optional(),
    onFailure: z.literal('abort_build').default('abort_build'),
  }),
]);
export type DataExpectation = z.infer<typeof dataExpectationSchema>;

export const pipelineEntityResolutionSchema = z.strictObject({
  externalIdField: fieldNameSchema,
  primaryKeyField: fieldNameSchema,
  quarantineAmbiguousOnField: fieldNameSchema.optional(),
});

export const dagEdgeSchema = z.strictObject({
  from: stepIdSchema,
  to: stepIdSchema,
  port: z.enum(['left', 'right', 'input']).optional(),
});
export type DagEdge = z.infer<typeof dagEdgeSchema>;

export const dagNodeSchema = z.discriminatedUnion('kind', [
  z.strictObject({
    id: stepIdSchema,
    kind: z.literal('input'),
    inputAlias: aliasSchema,
  }),
  filterStepSchema,
  normalizeStepSchema,
  mapFieldsStepSchema,
  joinStepSchema,
  deduplicateStepSchema,
  splitStepSchema,
  wasmRowTransformStepSchema,
  aggregateStepSchema,
  unionStepSchema,
  windowStepSchema,
  z.strictObject({
    id: stepIdSchema,
    kind: z.literal('dataset_output'),
    datasetId: z.uuid(),
    branch: datasetBranchNameSchema.default('master'),
    transactionKind: z.enum(['SNAPSHOT', 'APPEND', 'UPDATE']).default('SNAPSHOT'),
    primaryKey: z.array(fieldNameSchema).max(32).optional(),
    allowSchemaDrift: z.boolean().optional(),
    classification: classificationSchema.optional(),
  }),
  z.strictObject({
    id: stepIdSchema,
    kind: z.literal('ontology_output'),
    targetDatasource: z.string().min(1).max(80).optional(),
    entityResolution: pipelineEntityResolutionSchema.optional(),
    expectations: z.array(dataExpectationSchema).max(64).optional(),
  }),
]);
export type DagNode = z.infer<typeof dagNodeSchema>;

export const pipelineDagSchema = z.strictObject({
  nodes: z.array(dagNodeSchema).min(1).max(128),
  edges: z.array(dagEdgeSchema).max(256).default([]),
});
export type PipelineDag = z.infer<typeof pipelineDagSchema>;

export const pipelineInputSchema = z.strictObject({
  alias: aliasSchema,
  kind: z.enum(['connection', 'dataset']).optional(),
  connectionName: z.string().max(80).default(''),
  datasetId: z.uuid().optional(),
  branch: datasetBranchNameSchema.optional(),
});
export type PipelineInputSpec = z.output<typeof pipelineInputSchema>;

export const pipelineExecutionEngineSchema = z.enum(['auto', 'datafusion', 'in_memory']);

export const pipelineDefinitionBodySchema = z.strictObject({
  fullSyncBehavior: z.enum(['upsert', 'replace_datasource']).optional(),
  executionEngine: pipelineExecutionEngineSchema.optional(),
  upsertUniqueKey: z.string().min(1).max(80).optional(),
  onUnchanged: z.enum(['noop', 'touch']).optional(),
  primaryInput: aliasSchema.optional(),
  inputs: z.array(pipelineInputSchema).min(1).max(16),
  steps: z.array(pipelineStepSchema).max(64).default([]),
  dag: pipelineDagSchema.optional(),
  entityResolution: pipelineEntityResolutionSchema.optional(),
  expectations: z.array(dataExpectationSchema).max(64).default([]),
});
export type PipelineDefinitionBody = z.infer<typeof pipelineDefinitionBodySchema>;

export const registerPipelineSchema = z.strictObject({
  name: pipelineNameSchema,
  version: semverSchema,
  targetDatasource: z.string().max(80).default(''),
  definition: pipelineDefinitionBodySchema,
});

export const runPipelineSchema = z.strictObject({
  reuseScheduledBuild: z.boolean().optional(),
  pipelineId: z.uuid(),
  inputSnapshots: z.record(aliasSchema, z.uuid()).default({}),
  datasetTransactions: z.record(aliasSchema, z.uuid()).optional(),
  mode: z.enum(['full', 'incremental']).default('full'),
  executionEngine: pipelineExecutionEngineSchema.optional(),
  observedAt: z.iso.datetime({ offset: true }).optional(),
  stream: z.string().min(1).max(128).optional(),
});

const draftPreviewInputSchema = z.discriminatedUnion('kind', [
  z.strictObject({
    kind: z.literal('staged_upload'),
    path: z.string().min(1).max(1024),
    delimiter: z.string().length(1).default(','),
    hasHeader: z.boolean().default(true),
  }),
  z.strictObject({
    kind: z.literal('connection'),
    connectionName: z.string().min(1).max(80),
  }),
]);

export const previewPipelineSchema = z.strictObject({
  mode: z.enum(['full', 'incremental']).default('full'),
  executionEngine: pipelineExecutionEngineSchema.optional(),
  pipelineId: z.uuid().optional(),
  targetDatasource: z.string().min(1).max(80).optional(),
  definition: pipelineDefinitionBodySchema.optional(),
  inputSnapshots: z.record(aliasSchema, z.uuid()).optional(),
  datasetTransactions: z.record(aliasSchema, z.uuid()).optional(),
  draftInputs: z.record(aliasSchema, draftPreviewInputSchema).optional(),
  sampleLimit: z.number().int().min(1).max(200).default(20),
});

export const replayQuarantinedSchema = z.strictObject({
  quarantinedRowIds: z.array(z.uuid()).min(1).max(1000),
  patches: z.record(z.uuid(), z.record(z.string(), z.unknown())).default({}),
  pipelineId: z.uuid().optional(),
  observedAt: z.iso.datetime({ offset: true }).optional(),
  resolutionNote: z.string().max(500).optional(),
});

export interface PipelineDefinitionRecord {
  id: string;
  owner: string;
  ontology: string;
  name: string;
  version: string;
  definitionDigest: string;
  definition: PipelineDefinitionBody;
  targetDatasource: string;
  createdBy: string;
  createdAt: string;
}

export interface ExpectationResult {
  name: string;
  kind: DataExpectation['kind'] | 'complete_snapshot';
  passed: boolean;
  failedCount: number;
  onFailure: 'quarantine_row' | 'abort_build';
  detail?: string;
}

interface ScheduledBuild {
  lock(client: Sql): Promise<void>;
  finish(client: Sql, build: PipelineBuildRecord, reused?: boolean): Promise<void>;
}

export interface PipelineDatasetOutputRecord {
  nodeId: string;
  datasetId: string;
  branch: string;
  transactionId: string;
  rowCount: number;
  classification: Classification;
}

export interface PipelineBuildRecord {
  /** Present only on an opt-in run response when a different, identical capture led the build. */
  reusedInput?: { requestedSnapshotId: string; sourceSnapshotId: string; snapshotDigest: string; connectionId: string };
  id: string;
  owner: string;
  ontology: string;
  release: string;
  pipelineId: string;
  inputSnapshotIds: string[];
  parentBuildId: string | null;
  mode: 'full' | 'incremental' | 'replay_quarantined';
  state: 'running' | 'succeeded' | 'aborted' | 'failed';
  inputRows: number;
  droppedRows: number;
  mergedRows: number;
  quarantinedRows: number;
  emittedRows: number;
  expectationReport: ExpectationResult[];
  indexTxIds: string[];
  datasetOutputs?: PipelineDatasetOutputRecord[];
  visibility: BuildVisibility;
  outputClassification: Classification;
  startedBy: string;
  startedAt: string;
  finishedAt: string | null;
}

export interface QuarantinedRowRecord {
  id: string;
  buildId: string;
  owner: string;
  ontology: string;
  datasource: string;
  inputSnapshotId: string;
  rowLocator: string;
  rawRow: Record<string, unknown>;
  reasonCode: string;
  reasonDetail: string;
  classification: Classification;
  state: 'open' | 'replayed' | 'dismissed';
  replayedBuildId: string | null;
  resolutionNote: string | null;
  createdAt: string;
  resolvedAt: string | null;
}

export interface RowOutcomeRecord {
  id: string;
  buildId: string;
  inputSnapshotId: string;
  rowLocator: string;
  outcome: 'emitted' | 'merged' | 'dropped' | 'quarantined';
  objectType: string | null;
  objectId: string | null;
  indexTxId: string | null;
  quarantinedRowId: string | null;
  entityBindingRevision: number | null;
  detail: string | null;
  createdAt: string;
}

export interface LineageEdgeRecord {
  id: string;
  buildId: string;
  sourceKind: 'input_field' | 'pipeline_step' | 'output_field';
  sourceRef: string;
  targetKind: 'pipeline_step' | 'output_field' | 'ontology_property';
  targetRef: string;
  transformVersion: string;
}

export async function initializePipelines(db: Database): Promise<void> {
  const s = db.schema;
  await db.query(`
    CREATE TABLE IF NOT EXISTS ${s}.pipeline_definitions (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      name text NOT NULL,
      version text NOT NULL,
      definition_digest text NOT NULL,
      definition jsonb NOT NULL,
      target_datasource text NOT NULL,
      created_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      UNIQUE (owner, ontology, name, version)
    );
    CREATE TABLE IF NOT EXISTS ${s}.pipeline_builds (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      release text NOT NULL REFERENCES ${s}.releases(digest),
      pipeline_id uuid NOT NULL REFERENCES ${s}.pipeline_definitions(id),
      input_snapshot_ids uuid[] NOT NULL,
      parent_build_id uuid REFERENCES ${s}.pipeline_builds(id),
      mode text NOT NULL CHECK (mode IN ('full', 'incremental', 'replay_quarantined')),
      state text NOT NULL CHECK (state IN ('running', 'succeeded', 'aborted', 'failed')),
      input_rows bigint NOT NULL DEFAULT 0,
      dropped_rows bigint NOT NULL DEFAULT 0,
      merged_rows bigint NOT NULL DEFAULT 0,
      quarantined_rows bigint NOT NULL DEFAULT 0,
      emitted_rows bigint NOT NULL DEFAULT 0,
      expectation_report jsonb NOT NULL,
      index_tx_ids uuid[] NOT NULL DEFAULT '{}',
      output_classification jsonb NOT NULL,
      started_by text NOT NULL,
      started_at timestamptz NOT NULL DEFAULT now(),
      finished_at timestamptz
    );
    ALTER TABLE ${s}.pipeline_builds ADD COLUMN IF NOT EXISTS execution_lease_until timestamptz;
    ALTER TABLE ${s}.pipeline_builds ADD COLUMN IF NOT EXISTS sync_schedule_id uuid;
    CREATE INDEX IF NOT EXISTS pipeline_builds_lookup
      ON ${s}.pipeline_builds (owner, ontology, pipeline_id, started_at DESC);
    CREATE TABLE IF NOT EXISTS ${s}.quarantined_rows (
      id uuid PRIMARY KEY,
      build_id uuid NOT NULL REFERENCES ${s}.pipeline_builds(id) ON DELETE CASCADE,
      owner text NOT NULL,
      ontology text NOT NULL,
      datasource text NOT NULL,
      input_snapshot_id uuid NOT NULL,
      row_locator text NOT NULL,
      raw_row jsonb NOT NULL,
      reason_code text NOT NULL,
      reason_detail text NOT NULL,
      classification jsonb NOT NULL,
      state text NOT NULL CHECK (state IN ('open', 'replayed', 'dismissed')) DEFAULT 'open',
      replayed_build_id uuid REFERENCES ${s}.pipeline_builds(id),
      resolution_note text,
      created_at timestamptz NOT NULL DEFAULT now(),
      resolved_at timestamptz
    );
    ALTER TABLE ${s}.quarantined_rows DROP CONSTRAINT IF EXISTS quarantined_rows_input_snapshot_id_fkey;
    CREATE INDEX IF NOT EXISTS quarantined_rows_lookup
      ON ${s}.quarantined_rows (owner, ontology, build_id, state);
    CREATE TABLE IF NOT EXISTS ${s}.pipeline_row_outcomes (
      id uuid PRIMARY KEY,
      build_id uuid NOT NULL REFERENCES ${s}.pipeline_builds(id) ON DELETE CASCADE,
      owner text NOT NULL,
      ontology text NOT NULL,
      input_snapshot_id uuid NOT NULL,
      row_locator text NOT NULL,
      outcome text NOT NULL CHECK (outcome IN ('emitted', 'merged', 'dropped', 'quarantined')),
      object_type text,
      object_id text,
      index_tx_id uuid,
      quarantined_row_id uuid REFERENCES ${s}.quarantined_rows(id),
      entity_binding_revision bigint,
      detail text,
      created_at timestamptz NOT NULL DEFAULT now()
    );
    ALTER TABLE ${s}.pipeline_row_outcomes DROP CONSTRAINT IF EXISTS pipeline_row_outcomes_input_snapshot_id_fkey;
    ALTER TABLE ${s}.pipeline_row_outcomes ADD COLUMN IF NOT EXISTS index_payload jsonb;
    CREATE INDEX IF NOT EXISTS pipeline_replacement_page ON ${s}.pipeline_row_outcomes (build_id,id) WHERE index_payload IS NOT NULL;
    CREATE INDEX IF NOT EXISTS pipeline_row_outcomes_object
      ON ${s}.pipeline_row_outcomes (owner, ontology, object_type, object_id, created_at DESC);
    CREATE INDEX IF NOT EXISTS pipeline_row_outcomes_build
      ON ${s}.pipeline_row_outcomes (build_id, outcome);
    CREATE INDEX IF NOT EXISTS pipeline_row_outcomes_quarantined_row_idx
      ON ${s}.pipeline_row_outcomes (quarantined_row_id)
      WHERE quarantined_row_id IS NOT NULL;
    CREATE TABLE IF NOT EXISTS ${s}.lineage_edges (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      build_id uuid NOT NULL REFERENCES ${s}.pipeline_builds(id) ON DELETE CASCADE,
      source_kind text NOT NULL CHECK (source_kind IN ('input_field', 'pipeline_step', 'output_field')),
      source_ref text NOT NULL,
      target_kind text NOT NULL CHECK (target_kind IN ('pipeline_step', 'output_field', 'ontology_property')),
      target_ref text NOT NULL,
      transform_version text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE INDEX IF NOT EXISTS lineage_edges_target
      ON ${s}.lineage_edges (owner, ontology, target_kind, target_ref);
    CREATE INDEX IF NOT EXISTS lineage_edges_build
      ON ${s}.lineage_edges (build_id);
  `);
  await initializeQuarantineExtensions(db);
}

function getNestedField(row: Record<string, unknown>, path: string): unknown {
  if (hasForbiddenFieldSegment(path)) {
    throw new InvalidInput(`${FORBIDDEN_FIELD_MESSAGE} in field "${path}"`);
  }
  if (Object.hasOwn(row, path)) return row[path];
  let cursor: unknown = row;
  for (const key of path.split('.')) {
    if (FORBIDDEN_FIELD_SEGMENTS.has(key)) {
      throw new InvalidInput(`${FORBIDDEN_FIELD_MESSAGE} "${key}" in field "${path}"`);
    }
    if (!cursor || typeof cursor !== 'object' || !Object.hasOwn(cursor, key)) return undefined;
    cursor = (cursor as Record<string, unknown>)[key];
  }
  return cursor;
}

function compareValues(a: unknown, b: unknown): number {
  if (a === b) return 0;
  if (a === null || a === undefined) return -1;
  if (b === null || b === undefined) return 1;
  if (typeof a === 'number' && typeof b === 'number') return a - b;
  const na = Number(a);
  const nb = Number(b);
  if (typeof a !== 'boolean' && typeof b !== 'boolean' && a !== '' && b !== '' && Number.isFinite(na) && Number.isFinite(nb)) {
    return na - nb;
  }
  const sa = String(a);
  const sb = String(b);
  return sa < sb ? -1 : sa > sb ? 1 : 0;
}

const MAX_PIPELINE_REGEX_LENGTH = 256;
const MAX_PIPELINE_REGEX_QUANTIFIERS = 16;
const MAX_PIPELINE_REGEX_REPEAT_BOUND = 100;

interface RegexAtomMeta {
  kind: 'atom' | 'group';
  hasRepeatingQuantifier: boolean;
  hasAlternation: boolean;
  canMatchEmpty: boolean;
  unbounded: boolean;
  charKind: 'wildcard' | 'class' | 'literal';
  literalChar?: string;
}

interface RegexGroupFrame {
  hasRepeatingQuantifier: boolean;
  hasAlternation: boolean;
  currentBranchEmpty: boolean;
  anyBranchEmpty: boolean;
  branchStarts: ({ kind: 'literal'; ch: string } | { kind: 'broad' })[];
  branchStartRecorded: boolean;
  prevAtom: RegexAtomMeta | null;
}

function atomsCanOverlap(a: RegexAtomMeta, b: RegexAtomMeta): boolean {
  if (a.charKind === 'wildcard' || b.charKind === 'wildcard') return true;
  if (a.charKind === 'class' || b.charKind === 'class') return true;
  return a.literalChar !== undefined && a.literalChar === b.literalChar;
}

/**
 * Static ReDoS safety validator for user-supplied pipeline regex patterns.
 * Rejects invalid syntax, overlong patterns, backreferences, lookarounds, large bounded repeats,
 * nested repeating quantifiers (star-height > 1), repeating overlapping alternations,
 * repeating empty-matching groups, and adjacent unbounded overlapping quantifiers.
 */
export function validateSafeRegexPattern(pattern: string, label = 'regex'): RegExp {
  if (typeof pattern !== 'string' || pattern.length === 0) {
    throw new InvalidInput(`${label}: regex pattern must be a non-empty string`);
  }
  if (pattern.length > MAX_PIPELINE_REGEX_LENGTH) {
    throw new InvalidInput(`${label}: regex pattern exceeds maximum length of ${MAX_PIPELINE_REGEX_LENGTH} characters`);
  }
  let compiled: RegExp;
  try {
    compiled = new RegExp(pattern);
  } catch (error) {
    throw new InvalidInput(`${label}: invalid regex syntax: ${error instanceof Error ? error.message : 'parse error'}`);
  }

  const newFrame = (): RegexGroupFrame => ({
    hasRepeatingQuantifier: false,
    hasAlternation: false,
    currentBranchEmpty: true,
    anyBranchEmpty: false,
    branchStarts: [],
    branchStartRecorded: false,
    prevAtom: null,
  });

  const stack: RegexGroupFrame[] = [newFrame()];
  let totalQuantifiers = 0;
  let i = 0;

  const recordBranchStart = (frame: RegexGroupFrame, entry: { kind: 'literal'; ch: string } | { kind: 'broad' }) => {
    if (!frame.branchStartRecorded) {
      frame.branchStarts.push(entry);
      frame.branchStartRecorded = true;
    }
  };

  while (i < pattern.length) {
    const ch = pattern[i]!;
    const frame = stack[stack.length - 1]!;

    if (ch === '\\') {
      if (i + 1 >= pattern.length) {
        throw new InvalidInput(`${label}: trailing escape in regex`);
      }
      const next = pattern[i + 1]!;
      if (next >= '1' && next <= '9') {
        throw new InvalidInput(`${label}: backreferences (\\${next}) are not permitted in pipeline regexes`);
      }
      if (next === 'k') {
        throw new InvalidInput(`${label}: named backreferences (\\k<...>) are not permitted in pipeline regexes`);
      }
      const isZeroWidthAnchor = next === 'b' || next === 'B';
      const isClassEscape = 'dDwWsSpP'.includes(next);
      let advance = 2;
      if ((next === 'p' || next === 'P') && pattern[i + 2] === '{') {
        const closeBrace = pattern.indexOf('}', i + 3);
        if (closeBrace !== -1) advance = closeBrace - i + 1;
      } else if (next === 'x' && i + 3 < pattern.length) {
        advance = 4;
      } else if (next === 'u') {
        if (pattern[i + 2] === '{') {
          const closeBrace = pattern.indexOf('}', i + 3);
          if (closeBrace !== -1) advance = closeBrace - i + 1;
        } else if (i + 5 < pattern.length) {
          advance = 6;
        }
      }
      if (!isZeroWidthAnchor) {
        frame.currentBranchEmpty = false;
        recordBranchStart(frame, isClassEscape ? { kind: 'broad' } : { kind: 'literal', ch: next });
        frame.prevAtom = {
          kind: 'atom',
          hasRepeatingQuantifier: false,
          hasAlternation: false,
          canMatchEmpty: false,
          unbounded: false,
          charKind: isClassEscape ? 'class' : 'literal',
          ...(isClassEscape ? {} : { literalChar: next }),
        };
      }
      i += advance;
      continue;
    }

    if (ch === '[') {
      let j = i + 1;
      if (j < pattern.length && pattern[j] === '^') j++;
      if (j < pattern.length && pattern[j] === ']') j++;
      while (j < pattern.length && pattern[j] !== ']') {
        if (pattern[j] === '\\') j += 2;
        else j++;
      }
      if (j >= pattern.length) {
        throw new InvalidInput(`${label}: unterminated character class in regex`);
      }
      frame.currentBranchEmpty = false;
      recordBranchStart(frame, { kind: 'broad' });
      frame.prevAtom = {
        kind: 'atom',
        hasRepeatingQuantifier: false,
        hasAlternation: false,
        canMatchEmpty: false,
        unbounded: false,
        charKind: 'class',
      };
      i = j + 1;
      continue;
    }

    if (ch === '(') {
      if (pattern[i + 1] === '?') {
        const prefix2 = pattern.slice(i, i + 3);
        const prefix3 = pattern.slice(i, i + 4);
        if (prefix2 === '(?=' || prefix2 === '(?!' || prefix3 === '(?<=' || prefix3 === '(?<!') {
          throw new InvalidInput(`${label}: lookaround assertions are not permitted in pipeline regexes`);
        }
        if (prefix2 === '(?:') {
          i += 3;
        } else if (prefix2 === '(?<') {
          const endName = pattern.indexOf('>', i + 3);
          if (endName === -1) throw new InvalidInput(`${label}: malformed named group in regex`);
          i = endName + 1;
        } else {
          i += 2;
        }
      } else {
        i += 1;
      }
      stack.push(newFrame());
      continue;
    }

    if (ch === ')') {
      if (stack.length <= 1) {
        throw new InvalidInput(`${label}: unmatched closing parenthesis in regex`);
      }
      const closed = stack.pop()!;
      const groupCanMatchEmpty = closed.anyBranchEmpty || closed.currentBranchEmpty;
      const parent = stack[stack.length - 1]!;
      let hasOverlappingAlt = false;
      if (closed.hasAlternation) {
        const seenLiterals = new Set<string>();
        for (const start of closed.branchStarts) {
          if (start.kind === 'broad') {
            hasOverlappingAlt = true;
            break;
          }
          if (seenLiterals.has(start.ch)) {
            hasOverlappingAlt = true;
            break;
          }
          seenLiterals.add(start.ch);
        }
        if (closed.branchStarts.length < 2) hasOverlappingAlt = true;
      }
      if (!groupCanMatchEmpty) parent.currentBranchEmpty = false;
      if (closed.hasRepeatingQuantifier) parent.hasRepeatingQuantifier = true;
      recordBranchStart(
        parent,
        !closed.hasAlternation && closed.branchStarts.length === 1 && closed.branchStarts[0]!.kind === 'literal'
          ? closed.branchStarts[0]!
          : { kind: 'broad' },
      );
      parent.prevAtom = {
        kind: 'group',
        hasRepeatingQuantifier: closed.hasRepeatingQuantifier,
        hasAlternation: closed.hasAlternation && hasOverlappingAlt,
        canMatchEmpty: groupCanMatchEmpty,
        unbounded: false,
        charKind: 'class',
      };
      i += 1;
      continue;
    }

    if (ch === '|') {
      if (frame.currentBranchEmpty) frame.anyBranchEmpty = true;
      frame.hasAlternation = true;
      frame.currentBranchEmpty = true;
      frame.branchStartRecorded = false;
      frame.prevAtom = null;
      i += 1;
      continue;
    }

    if (ch === '*' || ch === '+' || ch === '?' || ch === '{') {
      let min = 0;
      let max: number | undefined = Infinity;
      let qEnd = i + 1;
      if (ch === '*') {
        min = 0; max = Infinity;
      } else if (ch === '+') {
        min = 1; max = Infinity;
      } else if (ch === '?') {
        min = 0; max = 1;
      } else {
        const closeBrace = pattern.indexOf('}', i + 1);
        const body = closeBrace !== -1 ? pattern.slice(i + 1, closeBrace) : '';
        const match = /^(\d+)(,(\d*))?$/.exec(body);
        if (!match) {
          // Literal '{' in non-unicode JS regex
          frame.currentBranchEmpty = false;
          recordBranchStart(frame, { kind: 'literal', ch: '{' });
          frame.prevAtom = {
            kind: 'atom',
            hasRepeatingQuantifier: false,
            hasAlternation: false,
            canMatchEmpty: false,
            unbounded: false,
            charKind: 'literal',
            literalChar: '{',
          };
          i += 1;
          continue;
        }
        min = Number(match[1]);
        if (match[2] === undefined) {
          max = min;
        } else if (match[3] === '') {
          max = Infinity;
        } else {
          max = Number(match[3]);
        }
        if (min > MAX_PIPELINE_REGEX_REPEAT_BOUND || (Number.isFinite(max) && max > MAX_PIPELINE_REGEX_REPEAT_BOUND)) {
          throw new InvalidInput(`${label}: quantifier bound exceeds maximum of ${MAX_PIPELINE_REGEX_REPEAT_BOUND}`);
        }
        qEnd = closeBrace + 1;
      }
      if (pattern[qEnd] === '?') qEnd += 1; // lazy modifier

      totalQuantifiers += 1;
      if (totalQuantifiers > MAX_PIPELINE_REGEX_QUANTIFIERS) {
        throw new InvalidInput(`${label}: regex exceeds maximum of ${MAX_PIPELINE_REGEX_QUANTIFIERS} quantifiers`);
      }

      const atom = frame.prevAtom;
      const isRepeating = max === Infinity || max > 1;
      const isUnbounded = max === Infinity || (max - min > 10);
      if (atom) {
        if (isRepeating) {
          frame.hasRepeatingQuantifier = true;
          if (atom.kind === 'group') {
            if (atom.hasRepeatingQuantifier) {
              throw new InvalidInput(`${label}: nested repeating quantifiers are not permitted (ReDoS protection)`);
            }
            if (atom.hasAlternation) {
              throw new InvalidInput(`${label}: repeating overlapping alternation groups are not permitted (ReDoS protection)`);
            }
            if (atom.canMatchEmpty) {
              throw new InvalidInput(`${label}: repeating empty-matching groups are not permitted (ReDoS protection)`);
            }
          }
        }
        if (min === 0) {
          atom.canMatchEmpty = true;
        }
        if (isUnbounded) {
          atom.unbounded = true;
        }
      }
      i = qEnd;
      continue;
    }

    if (ch === '^' || ch === '$') {
      frame.prevAtom = null;
      i += 1;
      continue;
    }

    // Regular character or '.'
    const prevUnbounded = frame.prevAtom?.unbounded ? frame.prevAtom : null;
    const currentAtom: RegexAtomMeta = {
      kind: 'atom',
      hasRepeatingQuantifier: false,
      hasAlternation: false,
      canMatchEmpty: false,
      unbounded: false,
      charKind: ch === '.' ? 'wildcard' : 'literal',
      ...(ch === '.' ? {} : { literalChar: ch }),
    };
    // Look ahead to check if this new atom immediately receives an unbounded quantifier
    const nextChar = pattern[i + 1];
    const nextIsUnbounded =
      nextChar === '*' ||
      nextChar === '+' ||
      (nextChar === '{' && /^\{\d+,(\d*)\}/.test(pattern.slice(i + 1)));
    if (prevUnbounded && nextIsUnbounded && atomsCanOverlap(prevUnbounded, currentAtom)) {
      throw new InvalidInput(`${label}: adjacent unbounded overlapping quantifiers are not permitted (ReDoS protection)`);
    }
    frame.currentBranchEmpty = false;
    recordBranchStart(frame, ch === '.' ? { kind: 'broad' } : { kind: 'literal', ch });
    frame.prevAtom = currentAtom;
    i += 1;
  }

  // Also check adjacent unbounded overlapping quantifiers across character classes / escapes / groups
  // by re-checking token pairs via a lightweight second pass over top-level and group sequences.
  checkAdjacentUnboundedOverlaps(pattern, label);
  return compiled;
}

function checkAdjacentUnboundedOverlaps(pattern: string, label: string): void {
  interface SeqToken {
    unbounded: boolean;
    charKind: 'wildcard' | 'class' | 'literal';
    literalChar?: string;
  }
  const stack: (SeqToken | null)[] = [null];
  let i = 0;
  while (i < pattern.length) {
    const ch = pattern[i]!;
    if (ch === '(') {
      let j = i + 1;
      if (pattern[j] === '?') {
        if (pattern[j + 1] === ':') j += 2;
        else if (pattern[j + 1] === '<') {
          const end = pattern.indexOf('>', j + 2);
          j = end === -1 ? j + 2 : end + 1;
        } else j += 1;
      }
      stack.push(null);
      i = j;
      continue;
    }
    if (ch === ')') {
      stack.pop();
      const prev = stack[stack.length - 1];
      let qEnd = i + 1;
      let unbounded = false;
      const q = pattern[qEnd];
      if (q === '*' || q === '+') { unbounded = true; qEnd++; }
      else if (q === '?') { qEnd++; }
      else if (q === '{') {
        const m = /^\{\d+(,(\d*))?\}/.exec(pattern.slice(qEnd));
        if (m) {
          if (m[1] !== undefined && (m[2] === '' || Number(m[2]) > 10)) unbounded = true;
          qEnd += m[0].length;
        }
      }
      if (pattern[qEnd] === '?') qEnd++;
      const tok: SeqToken = { unbounded, charKind: 'class' };
      if (prev?.unbounded && tok.unbounded) {
        throw new InvalidInput(`${label}: adjacent unbounded overlapping quantifiers are not permitted (ReDoS protection)`);
      }
      stack[stack.length - 1] = tok;
      i = qEnd;
      continue;
    }
    if (ch === '|' || ch === '^' || ch === '$') {
      stack[stack.length - 1] = null;
      i++;
      continue;
    }
    let tokEnd = i + 1;
    let charKind: 'wildcard' | 'class' | 'literal' = ch === '.' ? 'wildcard' : 'literal';
    let literalChar: string | undefined = ch === '.' ? undefined : ch;
    if (ch === '\\') {
      const next = pattern[i + 1] ?? '';
      if (next === 'b' || next === 'B') {
        stack[stack.length - 1] = null;
        i += 2;
        continue;
      }
      charKind = 'dDwWsSpP'.includes(next) ? 'class' : 'literal';
      literalChar = charKind === 'literal' ? next : undefined;
      tokEnd = i + 2;
      if ((next === 'p' || next === 'P') && pattern[i + 2] === '{') {
        const end = pattern.indexOf('}', i + 3);
        if (end !== -1) tokEnd = end + 1;
      }
    } else if (ch === '[') {
      let j = i + 1;
      if (pattern[j] === '^') j++;
      if (pattern[j] === ']') j++;
      while (j < pattern.length && pattern[j] !== ']') {
        j += pattern[j] === '\\' ? 2 : 1;
      }
      charKind = 'class';
      literalChar = undefined;
      tokEnd = j + 1;
    }
    let unbounded = false;
    const q = pattern[tokEnd];
    if (q === '*' || q === '+') { unbounded = true; tokEnd++; }
    else if (q === '?') { tokEnd++; }
    else if (q === '{') {
      const m = /^\{\d+(,(\d*))?\}/.exec(pattern.slice(tokEnd));
      if (m) {
        if (m[1] !== undefined && (m[2] === '' || Number(m[2]) > 10)) unbounded = true;
        tokEnd += m[0].length;
      }
    }
    if (pattern[tokEnd] === '?') tokEnd++;
    const prev = stack[stack.length - 1];
    const current: SeqToken = { unbounded, charKind, literalChar };
    if (
      prev?.unbounded &&
      current.unbounded &&
      (prev.charKind !== 'literal' || current.charKind !== 'literal' || prev.literalChar === current.literalChar)
    ) {
      throw new InvalidInput(`${label}: adjacent unbounded overlapping quantifiers are not permitted (ReDoS protection)`);
    }
    stack[stack.length - 1] = current;
    i = tokEnd;
  }
}

function evaluatePredicate(
  row: Record<string, unknown>,
  predicate: RowPredicate,
  regexCache?: Map<string, RegExp>,
): boolean {
  const val = getNestedField(row, predicate.field);
  switch (predicate.op) {
    case 'eq': return val === predicate.value;
    case 'neq': return val !== predicate.value;
    case 'gt': return val !== null && val !== undefined && compareValues(val, predicate.value) > 0;
    case 'gte': return val !== null && val !== undefined && compareValues(val, predicate.value) >= 0;
    case 'lt': return val !== null && val !== undefined && compareValues(val, predicate.value) < 0;
    case 'lte': return val !== null && val !== undefined && compareValues(val, predicate.value) <= 0;
    case 'in': return predicate.values.some(candidate => candidate === val);
    case 'not_null': return val !== null && val !== undefined && val !== '';
    case 'is_null': return val === null || val === undefined || val === '';
    case 'regex': {
      if (typeof val !== 'string') return false;
      let compiled = regexCache?.get(predicate.pattern);
      if (!compiled) {
        compiled = validateSafeRegexPattern(predicate.pattern, `predicate(${predicate.field})`);
        regexCache?.set(predicate.pattern, compiled);
      }
      return compiled.test(val);
    }
  }
}

const NIL_UUID = '00000000-0000-0000-0000-000000000000';
const DEFAULT_JOIN_MAX_OUTPUT_ROWS = 50_000;
const DEFAULT_COLLECT_LIST_MAX_ITEMS = 1_000;

function authorizeDatasource(access: Access, model: PublishedOntology, datasource: string, write: boolean): void {
  access.definition(model, 'datasource', datasource);
  if (write) {
    access.require(model.document.id, 'ingest_source', resource(model.document.id, 'datasource', datasource));
  }
  const sourceDef = model.sources.get(datasource);
  if (!sourceDef) throw new NotFound('Datasource mapping is unavailable');
  const provider = model.functions.get(sourceDef.function)?.source;
  if (provider) access.source(model, provider);
}

function getPipelineTargetDatasources(targetDatasource: string, definition?: PipelineDefinitionBody): string[] {
  const set = new Set<string>();
  if (targetDatasource && targetDatasource.length > 0) {
    set.add(targetDatasource);
  }
  if (definition?.dag) {
    for (const node of definition.dag.nodes) {
      if (node.kind === 'ontology_output' && node.targetDatasource) {
        set.add(node.targetDatasource);
      }
    }
  }
  return [...set];
}

export function authorizePipelineAccess(
  access: Access,
  model: PublishedOntology,
  targetDatasource: string,
  definition: PipelineDefinitionBody | undefined,
  write: boolean,
): void {
  const datasources = getPipelineTargetDatasources(targetDatasource, definition);
  if (!write) {
    access.useModelData(model.document.classification);
    for (const node of definition?.dag?.nodes ?? []) {
      if (node.kind === 'dataset_output') access.useModelData(node.classification);
    }
    for (const name of datasources) {
      const source = model.sources.get(name);
      if (!source) throw new NotFound('Datasource mapping is unavailable');
      const type = model.objects.get(source.objectType);
      access.useModelData(combineClassification(source.classification, type?.classification,
        model.functions.get(source.function)?.classification,
        ...Object.keys(source.properties).map(key => type?.properties[key]?.classification)));
    }
  }
  const hasDatasetOutput = Boolean(definition?.dag?.nodes.some(n => n.kind === 'dataset_output'));
  if (datasources.length > 0) {
    for (const ds of datasources) {
      authorizeDatasource(access, model, ds, write);
    }
    if (write && hasDatasetOutput) {
      access.require(model.document.id, 'edit_definition', model.document.id);
    }
  } else {
    access.require(model.document.id, write ? 'edit_definition' : 'view_definition', model.document.id);
  }
}

// Called only inside an authorized build start or a fenced unchanged tick. NULL
// leases predate this protocol and convey no authority to close the build.
export async function failExpiredPipelineBuilds(
  db: Database, client: Sql, access: Access, model: PublishedOntology, pipeline: PipelineDefinitionRecord,
): Promise<void> {
  const owner = access.principal.owner;
  await access.refresh(client);
  access.requireWriteScope(owner, model.document.id);
  authorizePipelineAccess(access, model, pipeline.targetDatasource, pipeline.definition, true);
  const s = db.schema;
  const values: unknown[] = [owner, model.document.id, pipeline.id];
  const eligible = `b.owner=$1 AND b.ontology=$2 AND b.pipeline_id=$3
    AND b.state='running' AND b.finished_at IS NULL AND b.execution_lease_until <= clock_timestamp()
    AND b.input_rows=0 AND b.dropped_rows=0 AND b.merged_rows=0 AND b.quarantined_rows=0 AND b.emitted_rows=0
    AND cardinality(b.index_tx_ids)=0 AND b.expectation_report='[]'::jsonb
    AND ${access.dataClassificationSql(values, 'b.output_classification')}`;
  // The two build_id indexes support point probes. Subtract unindexed evidence
  // once per batch, only if candidates exist. Apply the limit after exclusions
  // so an old protected prefix cannot permanently hide later abandoned builds.
  await db.query(
    `WITH candidates AS MATERIALIZED (
       SELECT b.id FROM ${s}.pipeline_builds b WHERE ${eligible}
         AND NOT EXISTS (
           SELECT 1 FROM ${s}.pipeline_row_outcomes o WHERE o.build_id=b.id
           UNION ALL SELECT 1 FROM ${s}.lineage_edges e WHERE e.build_id=b.id
         )
     ), unprotected AS MATERIALIZED (
       SELECT id::text FROM candidates
       EXCEPT
       SELECT ref FROM (
         SELECT i.input #>> '{replacement,buildId}' AS ref FROM ${s}.index_transactions i
           WHERE i.owner=$1 AND i.ontology=$2 AND i.input ? 'replacement'
         UNION ALL
         SELECT link.ref FROM ${s}.quarantined_rows q CROSS JOIN LATERAL (VALUES
           (q.build_id::text), (q.replayed_build_id::text), (CASE WHEN q.source_kind='pipeline' THEN q.source_id END)
         ) link(ref) WHERE link.ref IS NOT NULL
         UNION ALL SELECT last_build_id::text FROM ${s}.pipeline_sync_schedules WHERE last_build_id IS NOT NULL
         UNION ALL SELECT parent_build_id::text FROM ${s}.pipeline_builds WHERE parent_build_id IS NOT NULL
       ) evidence WHERE EXISTS (SELECT 1 FROM candidates)
     ), expired AS MATERIALIZED (
       SELECT b.id FROM ${s}.pipeline_builds b JOIN unprotected u ON b.id=u.id::uuid
       WHERE ${eligible}
       ORDER BY b.started_at, b.id LIMIT 32 FOR UPDATE OF b SKIP LOCKED
     )
     UPDATE ${s}.pipeline_builds b SET state='failed', finished_at=clock_timestamp(), execution_lease_until=NULL
     FROM expired WHERE b.id=expired.id`,
    values, client,
  );
}

function mapPipelineRow(row: Record<string, unknown>): PipelineDefinitionRecord {
  return {
    id: String(row.id),
    owner: String(row.owner),
    ontology: String(row.ontology),
    name: String(row.name),
    version: String(row.version),
    definitionDigest: String(row.definition_digest),
    definition: pipelineDefinitionBodySchema.parse(row.definition),
    targetDatasource: String(row.target_datasource),
    createdBy: String(row.created_by),
    createdAt: new Date(String(row.created_at)).toISOString(),
  };
}

function canRetryBuild(access: Access, model: PublishedOntology, row: Record<string, unknown>): boolean {
  const targetDs = String(row.target_datasource ?? '');
  if (!targetDs) return false;
  return row.release === model.release && access.principal.scopes.includes('ontology:write') &&
    access.canWriteScope(access.principal.owner) && access.allows({
      ontology: model.document.id, permission: 'ingest_source',
      resource: resource(model.document.id, 'datasource', targetDs),
    });
}

function mapBuildRow(row: Record<string, unknown>, canRetry = false): PipelineBuildRecord {
  return {
    id: String(row.id),
    owner: String(row.owner),
    ontology: String(row.ontology),
    release: String(row.release),
    pipelineId: String(row.pipeline_id),
    inputSnapshotIds: (row.input_snapshot_ids as string[]).map(String),
    parentBuildId: row.parent_build_id ? String(row.parent_build_id) : null,
    mode: row.mode as PipelineBuildRecord['mode'],
    state: row.state as PipelineBuildRecord['state'],
    inputRows: Number(row.input_rows),
    droppedRows: Number(row.dropped_rows),
    mergedRows: Number(row.merged_rows),
    quarantinedRows: Number(row.quarantined_rows),
    emittedRows: Number(row.emitted_rows),
    expectationReport: (row.expectation_report as ExpectationResult[]) ?? [],
    indexTxIds: ((row.index_tx_ids as string[]) ?? []).map(String),
    visibility: buildVisibility(row, canRetry),
    outputClassification: classificationSchema.parse(row.output_classification),
    startedBy: String(row.started_by),
    startedAt: new Date(String(row.started_at)).toISOString(),
    finishedAt: row.finished_at ? new Date(String(row.finished_at)).toISOString() : null,
  };
}

function mapQuarantinedRow(row: Record<string, unknown>): QuarantinedRowRecord {
  return {
    id: String(row.id),
    buildId: String(row.build_id),
    owner: String(row.owner),
    ontology: String(row.ontology),
    datasource: String(row.datasource),
    inputSnapshotId: String(row.input_snapshot_id),
    rowLocator: String(row.row_locator),
    rawRow: row.raw_row as Record<string, unknown>,
    reasonCode: String(row.reason_code),
    reasonDetail: String(row.reason_detail),
    classification: classificationSchema.parse(row.classification),
    state: row.state as QuarantinedRowRecord['state'],
    replayedBuildId: row.replayed_build_id ? String(row.replayed_build_id) : null,
    resolutionNote: row.resolution_note ? String(row.resolution_note) : null,
    createdAt: new Date(String(row.created_at)).toISOString(),
    resolvedAt: row.resolved_at ? new Date(String(row.resolved_at)).toISOString() : null,
  };
}

export function setNestedSourcePath(row: Record<string, unknown>, path: string, value: unknown): void {
  assertSafeFieldPath(path, 'targetField');
  const parts = path.split('.');
  let cursor: Record<string, unknown> = row;
  for (let i = 0; i < parts.length - 1; i++) {
    const key = parts[i]!;
    const existing = Object.hasOwn(cursor, key) ? cursor[key] : undefined;
    if (!existing || typeof existing !== 'object' || Array.isArray(existing)) {
      cursor[key] = {};
    }
    cursor = cursor[key] as Record<string, unknown>;
  }
  cursor[parts[parts.length - 1]!] = value;
}

interface MergedSibling {
  inputSnapshotId: string;
  rowLocator: string;
  rawRow: Record<string, unknown>;
  detail: string;
  entityBindingRevision?: number | null;
  sourceQuarantinedRowId?: string;
}

interface WorkingRow {
  inputSnapshotId: string;
  rowLocator: string;
  rawRow: Record<string, unknown>;
  data: Record<string, unknown>;
  sourceQuarantinedRowId?: string;
  originalReasonCode?: string;
  originalAmbiguityValue?: string;
  mergedSiblings?: MergedSibling[];
}

interface PendingOutcome {
  inputSnapshotId: string;
  rowLocator: string;
  rawRow: Record<string, unknown>;
  outcome: 'emitted' | 'merged' | 'dropped' | 'quarantined';
  objectType: string | null;
  objectId: string | null;
  targetDatasource?: string;
  reasonCode?: string;
  reasonDetail?: string;
  entityBindingRevision?: number | null;
  detail?: string;
  emittedData?: Record<string, unknown>;
  sourceQuarantinedRowId?: string;
}

// Keep the statement shape and bind count small even for very large builds.
const OUTCOME_FIELD_COUNT = 14;
const QUARANTINE_FIELD_COUNT = 15;
const OUTCOME_BATCH_ROWS = Math.min(128, Math.floor(2048 / Math.max(OUTCOME_FIELD_COUNT, QUARANTINE_FIELD_COUNT)));
const OUTCOME_BATCH_BYTES = 256 * 1024;
const OUTCOME_TUPLES = Array.from({ length: OUTCOME_BATCH_ROWS }, (_, row) =>
  '(' + Array.from({ length: OUTCOME_FIELD_COUNT }, (_, col) => `$${row * OUTCOME_FIELD_COUNT + col + 1}`).join(',') + ')',
);
const QUARANTINE_TUPLES = Array.from({ length: OUTCOME_BATCH_ROWS }, (_, row) => {
  const fields = Array.from({ length: QUARANTINE_FIELD_COUNT }, (_, col) => `$${row * QUARANTINE_FIELD_COUNT + col + 1}`);
  return `(${fields.slice(0, 5).join(',')},'pipeline',${fields.slice(5).join(',')},'open',1,now(),now())`;
});

function outcomeBindBytes(values: (string | number | null)[]) {
  let bytes = values.length * 6; // Length and format fields per bind.
  for (const value of values) {
    if (value !== null) bytes += Buffer.byteLength(String(value));
  }
  return bytes;
}

interface PendingDatasetCommit {
  nodeId: string;
  datasetId: string;
  branch: string;
  transactionKind: 'SNAPSHOT' | 'APPEND' | 'UPDATE';
  primaryKey?: string[];
  allowSchemaDrift?: boolean;
  classification: Classification;
  rows: Record<string, unknown>[];
}

interface LoadedPipelineInput {
  alias: string;
  kind: 'connection' | 'dataset';
  snapshot?: InputSnapshotRecord;
  datasetView?: DatasetBranchView;
  rows: WorkingRow[];
  rowCount?: number;
  classification: Classification;
  sourceRefPrefix: string;
  schemaColumns: string[];
  inputRefId: string;
}

interface LineageEdgeSpec {
  sourceKind: 'input_field' | 'pipeline_step' | 'output_field';
  sourceRef: string;
  targetKind: 'pipeline_step' | 'output_field' | 'ontology_property';
  targetRef: string;
}

function buildLineageGraph(
  model: PublishedOntology,
  pipeline: PipelineDefinitionRecord,
  snapshotsByAlias: Map<string, InputSnapshotRecord>,
  loadedInputsByAlias?: Map<string, LoadedPipelineInput>,
): LineageEdgeSpec[] {
  const edges: LineageEdgeSpec[] = [];
  const seen = new Set<string>();
  const add = (edge: LineageEdgeSpec) => {
    const key = `${edge.sourceKind}|${edge.sourceRef}|${edge.targetKind}|${edge.targetRef}`;
    if (seen.has(key)) return;
    seen.add(key);
    edges.push(edge);
  };

  const prefixForAlias = (alias: string | undefined): string | undefined => {
    if (!alias) return undefined;
    const loaded = loadedInputsByAlias?.get(alias);
    if (loaded) return loaded.sourceRefPrefix;
    const snap = snapshotsByAlias.get(alias);
    return snap ? `snapshot:${snap.id}` : undefined;
  };
  const columnsForAlias = (alias: string | undefined): string[] => {
    if (!alias) return [];
    const loaded = loadedInputsByAlias?.get(alias);
    if (loaded) return loaded.schemaColumns;
    const snap = snapshotsByAlias.get(alias);
    return snap ? snap.schema.columns.map(c => c.name) : [];
  };

  // Track the latest upstream producer reference for each column name
  const fieldProducer = new Map<string, { kind: 'input_field' | 'pipeline_step'; ref: string }>();
  const primaryAlias = pipeline.definition.primaryInput;
  const primaryPrefix = prefixForAlias(primaryAlias);
  if (primaryPrefix) {
    for (const col of columnsForAlias(primaryAlias)) {
      fieldProducer.set(col, { kind: 'input_field', ref: `${primaryPrefix}:col:${col}` });
    }
  }

  for (const step of pipeline.definition.steps) {
    const stepRef = `pipeline:${pipeline.name}@${pipeline.version}:step:${step.id}`;
    if (step.kind === 'normalize') {
      for (const rule of step.rules) {
        const upstream = fieldProducer.get(rule.field) ?? (
          primaryPrefix ? { kind: 'input_field' as const, ref: `${primaryPrefix}:col:${rule.field}` } : undefined
        );
        if (upstream) {
          add({ sourceKind: upstream.kind, sourceRef: upstream.ref, targetKind: 'pipeline_step', targetRef: stepRef });
        }
        const target = rule.targetField ?? rule.field;
        fieldProducer.set(target, { kind: 'pipeline_step', ref: stepRef });
      }
    } else if (step.kind === 'map_fields') {
      const preStepProducers = new Map(fieldProducer);
      if (step.dropUnmapped) fieldProducer.clear();
      for (const mapping of step.mappings) {
        if (mapping.sourceField) {
          const rootSource = mapping.sourceField.split('.')[0]!;
          const upstream = preStepProducers.get(mapping.sourceField)
            ?? preStepProducers.get(rootSource)
            ?? (primaryPrefix ? { kind: 'input_field' as const, ref: `${primaryPrefix}:col:${mapping.sourceField}` } : undefined);
          if (upstream) {
            add({ sourceKind: upstream.kind, sourceRef: upstream.ref, targetKind: 'pipeline_step', targetRef: stepRef });
          }
        }
        fieldProducer.set(mapping.targetField, { kind: 'pipeline_step', ref: stepRef });
        const rootTarget = mapping.targetField.split('.')[0]!;
        if (rootTarget !== mapping.targetField) {
          fieldProducer.set(rootTarget, { kind: 'pipeline_step', ref: stepRef });
        }
      }
    } else if (step.kind === 'join') {
      const rightPrefix = prefixForAlias(step.rightInput);
      const leftUpstream = fieldProducer.get(step.leftKey);
      if (leftUpstream) {
        add({ sourceKind: leftUpstream.kind, sourceRef: leftUpstream.ref, targetKind: 'pipeline_step', targetRef: stepRef });
      }
      if (rightPrefix) {
        add({
          sourceKind: 'input_field',
          sourceRef: `${rightPrefix}:col:${step.rightKey}`,
          targetKind: 'pipeline_step',
          targetRef: stepRef,
        });
        if (step.selectRight && Object.keys(step.selectRight).length > 0) {
          for (const [rightCol, outCol] of Object.entries(step.selectRight)) {
            add({
              sourceKind: 'input_field',
              sourceRef: `${rightPrefix}:col:${rightCol}`,
              targetKind: 'pipeline_step',
              targetRef: stepRef,
            });
            fieldProducer.set(outCol, { kind: 'pipeline_step', ref: stepRef });
          }
        } else {
          for (const rightCol of columnsForAlias(step.rightInput)) {
            const outCol = step.rightPrefix
              ? `${step.rightPrefix}${rightCol}`
              : (fieldProducer.has(rightCol) && rightCol !== step.leftKey ? `right_${rightCol}` : rightCol);
            add({
              sourceKind: 'input_field',
              sourceRef: `${rightPrefix}:col:${rightCol}`,
              targetKind: 'pipeline_step',
              targetRef: stepRef,
            });
            fieldProducer.set(outCol, { kind: 'pipeline_step', ref: stepRef });
          }
        }
      }
    } else if (step.kind === 'aggregate') {
      const preStep = new Map(fieldProducer);
      fieldProducer.clear();
      for (const gField of step.groupBy) {
        const up = preStep.get(gField) ?? (primaryPrefix ? { kind: 'input_field' as const, ref: `${primaryPrefix}:col:${gField}` } : undefined);
        if (up) add({ sourceKind: up.kind, sourceRef: up.ref, targetKind: 'pipeline_step', targetRef: stepRef });
        fieldProducer.set(gField, { kind: 'pipeline_step', ref: stepRef });
      }
      for (const metric of step.metrics) {
        if (metric.field) {
          const up = preStep.get(metric.field) ?? (primaryPrefix ? { kind: 'input_field' as const, ref: `${primaryPrefix}:col:${metric.field}` } : undefined);
          if (up) add({ sourceKind: up.kind, sourceRef: up.ref, targetKind: 'pipeline_step', targetRef: stepRef });
        } else {
          for (const up of preStep.values()) {
            add({ sourceKind: up.kind, sourceRef: up.ref, targetKind: 'pipeline_step', targetRef: stepRef });
          }
        }
        fieldProducer.set(metric.as, { kind: 'pipeline_step', ref: stepRef });
      }
    } else if (step.kind === 'union') {
      const rightPrefix = prefixForAlias(step.rightInput);
      for (const up of fieldProducer.values()) {
        add({ sourceKind: up.kind, sourceRef: up.ref, targetKind: 'pipeline_step', targetRef: stepRef });
      }
      if (rightPrefix) {
        for (const col of columnsForAlias(step.rightInput)) {
          add({ sourceKind: 'input_field', sourceRef: `${rightPrefix}:col:${col}`, targetKind: 'pipeline_step', targetRef: stepRef });
          fieldProducer.set(col, { kind: 'pipeline_step', ref: stepRef });
        }
      }
      for (const col of [...fieldProducer.keys()]) {
        fieldProducer.set(col, { kind: 'pipeline_step', ref: stepRef });
      }
    } else if (step.kind === 'window') {
      const referencedFields = new Set<string>([
        ...step.partitionBy,
        ...step.orderBy.map(o => o.field),
        ...(step.field ? [step.field] : []),
      ]);
      for (const field of referencedFields) {
        const up = fieldProducer.get(field) ?? (primaryPrefix ? { kind: 'input_field' as const, ref: `${primaryPrefix}:col:${field}` } : undefined);
        if (up) add({ sourceKind: up.kind, sourceRef: up.ref, targetKind: 'pipeline_step', targetRef: stepRef });
      }
      fieldProducer.set(step.as, { kind: 'pipeline_step', ref: stepRef });
    } else if (step.kind === 'wasm_row_transform') {
      const upstreamSources = step.inputFields
        ? step.inputFields
            .map(field => fieldProducer.get(field) ?? (
              primaryPrefix ? { kind: 'input_field' as const, ref: `${primaryPrefix}:col:${field}` } : undefined
            ))
            .filter((u): u is { kind: 'input_field' | 'pipeline_step'; ref: string } => Boolean(u))
        : [...fieldProducer.values()];
      for (const upstream of upstreamSources) {
        add({ sourceKind: upstream.kind, sourceRef: upstream.ref, targetKind: 'pipeline_step', targetRef: stepRef });
      }
      for (const outField of step.outputFields) {
        fieldProducer.set(outField, { kind: 'pipeline_step', ref: stepRef });
      }
    }
  }

  const sourceDef = pipeline.targetDatasource ? model.sources.get(pipeline.targetDatasource) : undefined;
  if (sourceDef) {
    for (const [propName, sourcePath] of Object.entries(sourceDef.properties)) {
      const rootField = sourcePath.split('.')[0]!;
      const outputRef = `pipeline:${pipeline.name}@${pipeline.version}:out:${sourcePath}`;
      const upstream = fieldProducer.get(sourcePath)
        ?? fieldProducer.get(rootField)
        ?? (primaryPrefix ? { kind: 'input_field' as const, ref: `${primaryPrefix}:col:${rootField}` } : undefined);
      if (upstream) {
        add({ sourceKind: upstream.kind, sourceRef: upstream.ref, targetKind: 'output_field', targetRef: outputRef });
      }
      add({
        sourceKind: 'output_field',
        sourceRef: outputRef,
        targetKind: 'ontology_property',
        targetRef: `object:${sourceDef.objectType}:prop:${propName}`,
      });
    }
  }
  return edges;
}

const WASM_ROW_TRANSFORM_BATCH_SIZE = 128;
const DEFAULT_WASM_ROW_TRANSFORM_TIMEOUT_MS = 30_000;

export interface PipelinesOptions extends DataConnectionOptions {
  functions?: Functions;
  componentFunctions?: ComponentFunctions;
  wasmRowTransformTimeoutMs?: number;
  datasets?: Datasets;
}

function replacementExpectation(
  definition: PipelineDefinitionBody, mode: string, snapshots: Map<string, InputSnapshotRecord>, outcomes: PendingOutcome[],
): ExpectationResult | undefined {
  if (definition.fullSyncBehavior !== 'replace_datasource' || mode !== 'full') return;
  const partial = [...snapshots.values()].filter(snapshot => !snapshot.completeInput).length;
  const quarantined = outcomes.filter(row => row.outcome === 'quarantined').length;
  if (partial || quarantined) return {
    name: 'complete_snapshot', kind: 'complete_snapshot', passed: false, failedCount: partial + quarantined,
    onFailure: 'abort_build', detail: `Replacement requires complete inputs and valid rows (${partial} partial inputs, ${quarantined} quarantined rows)`,
  };
}

function validateTransformStepFields(
  model: PublishedOntology,
  step: PipelineStep,
  aliases: ReadonlySet<string>,
  isDag: boolean,
): void {
  if (step.kind === 'filter' || step.kind === 'split') {
    assertSafeFieldPath(step.predicate.field, `${step.kind}.predicate.field`);
    if (step.predicate.op === 'regex') {
      validateSafeRegexPattern(step.predicate.pattern, `${step.kind}(${step.id}).predicate.pattern`);
    }
  } else if (step.kind === 'normalize') {
    for (const rule of step.rules) {
      assertSafeFieldPath(rule.field, 'normalize.field');
      if (rule.targetField !== undefined) assertSafeFieldPath(rule.targetField, 'normalize.targetField');
    }
  } else if (step.kind === 'map_fields') {
    for (const mapping of step.mappings) {
      assertSafeFieldPath(mapping.targetField, 'map_fields.targetField');
      if (mapping.sourceField !== undefined) assertSafeFieldPath(mapping.sourceField, 'map_fields.sourceField');
    }
  } else if (step.kind === 'join') {
    if (!isDag) {
      if (!step.rightInput || !aliases.has(step.rightInput)) {
        throw new InvalidInput(`Join step references undeclared input alias: ${step.rightInput ?? '(none)'}`);
      }
    }
    assertSafeFieldPath(step.leftKey, 'join.leftKey');
    assertSafeFieldPath(step.rightKey, 'join.rightKey');
    for (const [rightCol, outCol] of Object.entries(step.selectRight ?? {})) {
      assertSafeFieldPath(rightCol, 'join.selectRight key');
      assertSafeFieldPath(outCol, 'join.selectRight value');
    }
  } else if (step.kind === 'deduplicate') {
    for (const key of step.keys) assertSafeFieldPath(key, 'deduplicate.keys');
    if (step.orderBy) assertSafeFieldPath(step.orderBy.field, 'deduplicate.orderBy.field');
  } else if (step.kind === 'wasm_row_transform') {
    if (!model.functions.has(step.functionName)) {
      throw new InvalidInput(`Transform references unknown published Function: ${step.functionName}`);
    }
    for (const f of step.inputFields ?? []) assertSafeFieldPath(f, 'wasm_row_transform.inputFields');
    for (const f of step.outputFields) assertSafeFieldPath(f, 'wasm_row_transform.outputFields');
  } else if (step.kind === 'aggregate') {
    for (const g of step.groupBy) assertSafeFieldPath(g, 'aggregate.groupBy');
    const seenAs = new Set<string>();
    for (const m of step.metrics) {
      assertSafeFieldPath(m.as, 'aggregate.metrics.as');
      if (seenAs.has(m.as)) throw new InvalidInput(`Duplicate aggregate metric output field "${m.as}" in ${step.id}`);
      seenAs.add(m.as);
      if (m.field !== undefined) assertSafeFieldPath(m.field, 'aggregate.metrics.field');
      if (m.op !== 'count' && !m.field) {
        throw new InvalidInput(`Aggregate metric "${m.as}" (${m.op}) in step "${step.id}" requires "field"`);
      }
    }
  } else if (step.kind === 'union') {
    if (!isDag) {
      if (!step.rightInput || !aliases.has(step.rightInput)) {
        throw new InvalidInput(`Union step "${step.id}" in linear mode requires declared rightInput alias`);
      }
    }
  } else if (step.kind === 'window') {
    for (const p of step.partitionBy) assertSafeFieldPath(p, 'window.partitionBy');
    for (const o of step.orderBy) assertSafeFieldPath(o.field, 'window.orderBy.field');
    assertSafeFieldPath(step.as, 'window.as');
    if (step.field !== undefined) assertSafeFieldPath(step.field, 'window.field');
    if ((step.op === 'lag' || step.op === 'lead' || step.op === 'running_sum') && !step.field) {
      throw new InvalidInput(`Window step "${step.id}" (${step.op}) requires "field"`);
    }
  }
}

function validateExpectationsList(expectations: readonly DataExpectation[]): void {
  for (const exp of expectations) {
    if ('field' in exp) assertSafeFieldPath(exp.field, `expectation.${exp.kind}.field`);
    if ('predicate' in exp) {
      assertSafeFieldPath(exp.predicate.field, `expectation.${exp.kind}.predicate.field`);
      if (exp.predicate.op === 'regex') {
        validateSafeRegexPattern(exp.predicate.pattern, `expectation(${exp.name}).predicate.pattern`);
      }
    }
    if (exp.kind === 'regex') {
      validateSafeRegexPattern(exp.pattern, `expectation(${exp.name}).pattern`);
    }
  }
}

function validateEntityResolutionSpec(er: z.output<typeof pipelineEntityResolutionSchema>): void {
  assertSafeFieldPath(er.externalIdField, 'entityResolution.externalIdField');
  assertSafeFieldPath(er.primaryKeyField, 'entityResolution.primaryKeyField');
  if (er.quarantineAmbiguousOnField !== undefined) {
    assertSafeFieldPath(er.quarantineAmbiguousOnField, 'entityResolution.quarantineAmbiguousOnField');
  }
}

export interface ValidatedDagPlan {
  topoOrder: DagNode[];
  nodesById: Map<string, DagNode>;
  incoming: Map<string, DagEdge[]>;
  outgoing: Map<string, DagEdge[]>;
}

export function validateAndSortDag(
  model: PublishedOntology,
  definition: PipelineDefinitionBody,
  targetDatasource: string,
): ValidatedDagPlan {
  const dag = definition.dag;
  if (!dag) {
    throw new InvalidInput('Pipeline definition does not contain a DAG');
  }
  const aliases = new Set(definition.inputs.map(i => i.alias));
  const nodesById = new Map<string, DagNode>();
  const nodeIndex = new Map<string, number>();
  const incoming = new Map<string, DagEdge[]>();
  const outgoing = new Map<string, DagEdge[]>();
  const inDegree = new Map<string, number>();

  for (let i = 0; i < dag.nodes.length; i++) {
    const node = dag.nodes[i]!;
    if (nodesById.has(node.id)) {
      throw new InvalidInput(`Duplicate DAG node id: ${node.id}`);
    }
    nodesById.set(node.id, node);
    nodeIndex.set(node.id, i);
    incoming.set(node.id, []);
    outgoing.set(node.id, []);
    inDegree.set(node.id, 0);
  }

  const seenEdges = new Set<string>();
  for (const edge of dag.edges) {
    if (!nodesById.has(edge.from)) {
      throw new InvalidInput(`DAG edge references unknown source node: ${edge.from}`);
    }
    if (!nodesById.has(edge.to)) {
      throw new InvalidInput(`DAG edge references unknown target node: ${edge.to}`);
    }
    if (edge.from === edge.to) {
      throw new InvalidInput(`Pipeline DAG contains a self-loop cycle on node "${edge.from}"`);
    }
    const edgeKey = `${edge.from}->${edge.to}:${edge.port ?? ''}`;
    if (seenEdges.has(edgeKey)) {
      throw new InvalidInput(`Duplicate DAG edge from "${edge.from}" to "${edge.to}"`);
    }
    seenEdges.add(edgeKey);
    outgoing.get(edge.from)!.push(edge);
    incoming.get(edge.to)!.push(edge);
    inDegree.set(edge.to, (inDegree.get(edge.to) ?? 0) + 1);
  }

  // Kahn's topological sort with deterministic declaration-order tie-breaking
  const queue: string[] = [];
  for (const node of dag.nodes) {
    if ((inDegree.get(node.id) ?? 0) === 0) {
      queue.push(node.id);
    }
  }
  const topoOrder: DagNode[] = [];
  while (queue.length > 0) {
    queue.sort((a, b) => (nodeIndex.get(a) ?? 0) - (nodeIndex.get(b) ?? 0));
    const currentId = queue.shift()!;
    topoOrder.push(nodesById.get(currentId)!);
    for (const edge of outgoing.get(currentId)!) {
      const nextDeg = (inDegree.get(edge.to) ?? 0) - 1;
      inDegree.set(edge.to, nextDeg);
      if (nextDeg === 0) {
        queue.push(edge.to);
      }
    }
  }
  if (topoOrder.length !== dag.nodes.length) {
    throw new InvalidInput('Pipeline DAG contains a cycle; graphs must be strictly acyclic');
  }

  // Per-node structural validation
  let datasetOutputCount = 0;
  let ontologyOutputCount = 0;
  for (const node of topoOrder) {
    const inEdges = incoming.get(node.id) ?? [];
    if (node.kind === 'input') {
      if (inEdges.length > 0) {
        throw new InvalidInput(`DAG input node "${node.id}" cannot have incoming edges`);
      }
      if (!aliases.has(node.inputAlias)) {
        throw new InvalidInput(`DAG input node "${node.id}" references undeclared input alias "${node.inputAlias}"`);
      }
    } else if (node.kind === 'dataset_output') {
      datasetOutputCount++;
      if (inEdges.length !== 1) {
        throw new InvalidInput(`DAG dataset_output node "${node.id}" requires exactly 1 incoming edge`);
      }
      for (const pk of node.primaryKey ?? []) assertSafeFieldPath(pk, 'dataset_output.primaryKey');
    } else if (node.kind === 'ontology_output') {
      ontologyOutputCount++;
      if (inEdges.length !== 1) {
        throw new InvalidInput(`DAG ontology_output node "${node.id}" requires exactly 1 incoming edge`);
      }
      const effectiveDs = node.targetDatasource ?? targetDatasource;
      if (!effectiveDs) {
        throw new InvalidInput(`DAG ontology_output node "${node.id}" requires targetDatasource`);
      }
      if (node.entityResolution) validateEntityResolutionSpec(node.entityResolution);
      if (node.expectations) validateExpectationsList(node.expectations);
    } else if (node.kind === 'join') {
      validateTransformStepFields(model, node, aliases, true);
      if (inEdges.length === 2) {
        if (node.leftInput && !inEdges.some(e => e.from === node.leftInput)) {
          throw new InvalidInput(`DAG join node "${node.id}" leftInput "${node.leftInput}" is not an incoming edge`);
        }
        if (node.rightInput && !inEdges.some(e => e.from === node.rightInput) && !aliases.has(node.rightInput)) {
          throw new InvalidInput(`DAG join node "${node.id}" rightInput "${node.rightInput}" is not an incoming edge or declared alias`);
        }
      } else if (inEdges.length === 1) {
        if (!node.rightInput || !aliases.has(node.rightInput)) {
          throw new InvalidInput(`DAG join node "${node.id}" with 1 incoming edge requires rightInput referencing a declared input alias`);
        }
      } else {
        throw new InvalidInput(`DAG join node "${node.id}" requires 1 (with rightInput alias) or 2 incoming edges`);
      }
    } else if (node.kind === 'union') {
      validateTransformStepFields(model, node, aliases, true);
      if (inEdges.length === 0) {
        throw new InvalidInput(`DAG union node "${node.id}" requires at least 1 incoming edge`);
      }
      if (node.inputs) {
        const incomingIds = new Set(inEdges.map(e => e.from));
        for (const reqId of node.inputs) {
          if (!incomingIds.has(reqId)) {
            throw new InvalidInput(`DAG union node "${node.id}" input "${reqId}" is not an incoming edge`);
          }
        }
      }
      if (node.rightInput && !aliases.has(node.rightInput)) {
        throw new InvalidInput(`DAG union node "${node.id}" rightInput "${node.rightInput}" is not a declared input alias`);
      }
    } else {
      validateTransformStepFields(model, node, aliases, true);
      if (inEdges.length !== 1) {
        throw new InvalidInput(`DAG transform node "${node.id}" (${node.kind}) requires exactly 1 incoming edge`);
      }
    }
  }

  if (datasetOutputCount === 0 && ontologyOutputCount === 0) {
    if (!targetDatasource) {
      throw new InvalidInput('Pipeline DAG requires at least one dataset_output or ontology_output node, or a targetDatasource');
    }
    const sinks = dag.nodes.filter(n => (outgoing.get(n.id)?.length ?? 0) === 0);
    if (sinks.length !== 1) {
      throw new InvalidInput('Pipeline DAG without explicit output nodes must have exactly one terminal sink node');
    }
  }

  return { topoOrder, nodesById, incoming, outgoing };
}

function validatePipelineDefinition(
  model: PublishedOntology,
  definition: PipelineDefinitionBody,
  targetDatasource: string,
): ValidatedDagPlan | undefined {
  const aliases = new Set<string>();
  for (const inp of definition.inputs) {
    if (aliases.has(inp.alias)) {
      throw new InvalidInput('Pipeline input aliases must be unique');
    }
    aliases.add(inp.alias);
    if (inp.kind === 'dataset') {
      if (!inp.datasetId) {
        throw new InvalidInput(`Dataset input "${inp.alias}" requires datasetId`);
      }
      if (inp.connectionName.length > 0) {
        throw new InvalidInput(`Dataset input "${inp.alias}" must not specify connectionName`);
      }
    } else {
      if (inp.connectionName.length === 0) {
        throw new InvalidInput(`Connection input "${inp.alias}" requires connectionName`);
      }
      if (inp.datasetId !== undefined) {
        throw new InvalidInput(`Connection input "${inp.alias}" must not specify datasetId`);
      }
    }
  }

  if (definition.entityResolution) {
    validateEntityResolutionSpec(definition.entityResolution);
  }
  validateExpectationsList(definition.expectations);

  if (definition.dag) {
    if (definition.steps.length > 0) {
      throw new InvalidInput('Pipeline definition cannot declare both legacy steps and dag');
    }
    if (definition.primaryInput !== undefined && !aliases.has(definition.primaryInput)) {
      throw new InvalidInput('primaryInput must reference a declared input alias');
    }
    const plan = validateAndSortDag(model, definition, targetDatasource);
    if (definition.fullSyncBehavior === 'replace_datasource') {
      const targetDatasources = getPipelineTargetDatasources(targetDatasource, definition);
      if (targetDatasources.length !== 1) {
        throw new InvalidInput(
          'fullSyncBehavior="replace_datasource" requires a DAG with exactly one ontology targetDatasource (not dataset-only or multi-datasource DAGs)',
        );
      }
    }
    return plan;
  }

  if (!targetDatasource) {
    throw new InvalidInput('targetDatasource is required for linear pipelines without a DAG');
  }
  if (!definition.primaryInput || !aliases.has(definition.primaryInput)) {
    throw new InvalidInput('primaryInput must reference a declared input alias');
  }
  const stepIds = new Set<string>();
  for (const step of definition.steps) {
    if (stepIds.has(step.id)) throw new InvalidInput(`Duplicate pipeline step id: ${step.id}`);
    stepIds.add(step.id);
    validateTransformStepFields(model, step, aliases, false);
  }
  return undefined;
}

// --- Shared Relational Transform Executors (usable in BOTH linear steps[] and DAG nodes) ---

function parseFiniteNumeric(val: unknown): number | null {
  if (typeof val === 'number') return Number.isFinite(val) ? val : null;
  if (typeof val === 'string') {
    const trimmed = val.trim();
    if (trimmed === '') return null;
    const n = Number(trimmed);
    return Number.isFinite(n) ? n : null;
  }
  return null;
}

function setFieldValue(target: Record<string, unknown>, field: string, value: unknown): void {
  if (field.includes('.')) setNestedSourcePath(target, field, value);
  else target[field] = value;
}

function executeJoinTransform(
  step: z.output<typeof joinStepSchema>,
  leftRows: WorkingRow[],
  rightRows: { inputSnapshotId: string; rowLocator: string; data: Record<string, unknown> }[],
  onDrop: (row: WorkingRow, detail: string) => void,
  onQuarantine: (row: WorkingRow, reasonCode: string, reasonDetail: string) => void,
): WorkingRow[] {
  const mode = step.how ?? step.joinType;
  const maxOutputRows = step.maxOutputRows ?? DEFAULT_JOIN_MAX_OUTPUT_ROWS;

  interface RightEntry {
    inputSnapshotId: string;
    rowLocator: string;
    data: Record<string, unknown>;
    idx: number;
    matched: boolean;
  }

  const allRightEntries: RightEntry[] = [];
  const rightIndex = new Map<string, RightEntry[]>();
  const allRightKeysOrder: string[] = [];
  const allRightKeysSet = new Set<string>();

  for (let i = 0; i < rightRows.length; i++) {
    const r = rightRows[i]!;
    for (const k of Object.keys(r.data)) {
      if (!allRightKeysSet.has(k)) {
        allRightKeysSet.add(k);
        allRightKeysOrder.push(k);
      }
    }
    const entry: RightEntry = {
      inputSnapshotId: r.inputSnapshotId,
      rowLocator: r.rowLocator,
      data: r.data,
      idx: i,
      matched: false,
    };
    allRightEntries.push(entry);
    const keyVal = getNestedField(r.data, step.rightKey);
    if (keyVal !== null && keyVal !== undefined) {
      const k = String(keyVal);
      const bucket = rightIndex.get(k);
      if (bucket) bucket.push(entry);
      else rightIndex.set(k, [entry]);
    }
  }

  const allLeftKeysOrder: string[] = [];
  const allLeftKeysSet = new Set<string>();
  for (const row of leftRows) {
    for (const k of Object.keys(row.data)) {
      if (!allLeftKeysSet.has(k)) {
        allLeftKeysSet.add(k);
        allLeftKeysOrder.push(k);
      }
    }
  }

  const hasExplicitSelect = Boolean(step.selectRight && Object.keys(step.selectRight).length > 0);
  const projectRight = (
    target: Record<string, unknown>,
    rightData: Record<string, unknown> | null,
    isRightOnlyRow: boolean,
  ) => {
    if (hasExplicitSelect && step.selectRight) {
      for (const [rightCol, outCol] of Object.entries(step.selectRight)) {
        const val = rightData ? (getNestedField(rightData, rightCol) ?? null) : null;
        setFieldValue(target, outCol, val);
      }
    } else {
      for (const rightCol of allRightKeysOrder) {
        let outCol: string;
        if (step.rightPrefix) {
          outCol = `${step.rightPrefix}${rightCol}`;
        } else if (rightCol === step.rightKey && rightCol === step.leftKey) {
          if (!isRightOnlyRow) continue;
          outCol = rightCol;
        } else if (allLeftKeysSet.has(rightCol)) {
          outCol = `right_${rightCol}`;
        } else {
          outCol = rightCol;
        }
        const val = rightData ? (rightData[rightCol] ?? null) : null;
        setFieldValue(target, outCol, val);
      }
    }
  };

  const next: WorkingRow[] = [];
  const checkBudget = () => {
    if (next.length >= maxOutputRows) {
      throw new LimitExceededError(
        `Join step "${step.id}" output exceeded maxOutputRows budget (${maxOutputRows})`,
        { details: { limit: maxOutputRows } },
      );
    }
  };

  for (const row of leftRows) {
    const leftVal = getNestedField(row.data, step.leftKey);
    const matches = leftVal !== null && leftVal !== undefined ? rightIndex.get(String(leftVal)) : undefined;

    if (matches && matches.length > 0) {
      for (let m = 0; m < matches.length; m++) {
        checkBudget();
        const match = matches[m]!;
        match.matched = true;
        const mergedData = structuredClone(row.data);
        projectRight(mergedData, match.data, false);
        next.push({
          ...row,
          rowLocator: m === 0 ? row.rowLocator : `${row.rowLocator}#join=${m}`,
          data: mergedData,
          mergedSiblings: m === 0 ? row.mergedSiblings : [],
        });
      }
    } else {
      if (mode === 'inner' || mode === 'right') {
        if (step.onMissing === 'quarantine') {
          onQuarantine(row, step.dropReason, `Join step "${step.id}" found no right match for key "${String(leftVal ?? '')}"`);
        } else {
          onDrop(row, `${step.id}:${step.dropReason}`);
        }
      } else {
        // mode === 'left' | 'full'
        if (step.onMissing === 'drop') {
          onDrop(row, `${step.id}:${step.dropReason}`);
        } else if (step.onMissing === 'quarantine') {
          onQuarantine(row, step.dropReason, `Join step "${step.id}" found no right match for key "${String(leftVal ?? '')}"`);
        } else {
          checkBudget();
          const paddedData = structuredClone(row.data);
          projectRight(paddedData, null, false);
          next.push({ ...row, data: paddedData });
        }
      }
    }
  }

  if (mode === 'right' || mode === 'full') {
    for (const entry of allRightEntries) {
      if (entry.matched) continue;
      checkBudget();
      const data: Record<string, unknown> = {};
      for (const lk of allLeftKeysOrder) {
        data[lk] = null;
      }
      projectRight(data, entry.data, true);
      next.push({
        inputSnapshotId: entry.inputSnapshotId,
        rowLocator: `${step.id}:right:${entry.idx}`,
        rawRow: structuredClone(entry.data),
        data,
        mergedSiblings: [],
      });
    }
  }

  return next;
}

function executeAggregateTransform(
  step: z.output<typeof aggregateStepSchema>,
  rows: WorkingRow[],
): WorkingRow[] {
  if (rows.length === 0) return [];
  interface GroupBucket {
    groupValues: unknown[];
    rows: WorkingRow[];
  }
  const buckets = new Map<string, GroupBucket>();

  for (const row of rows) {
    const groupValues = step.groupBy.map(f => {
      const v = getNestedField(row.data, f);
      return v === undefined ? null : v;
    });
    const key = canonical(groupValues);
    const existing = buckets.get(key);
    if (existing) existing.rows.push(row);
    else buckets.set(key, { groupValues, rows: [row] });
  }

  // Deterministic group ordering by tuple comparison
  const orderedGroups = [...buckets.values()].sort((a, b) => {
    for (let i = 0; i < a.groupValues.length; i++) {
      const cmp = compareValues(a.groupValues[i], b.groupValues[i]);
      if (cmp !== 0) return cmp;
    }
    return 0;
  });

  return orderedGroups.map((group, groupIdx) => {
    const outData: Record<string, unknown> = {};
    for (let i = 0; i < step.groupBy.length; i++) {
      setFieldValue(outData, step.groupBy[i]!, group.groupValues[i]);
    }
    for (const metric of step.metrics) {
      let result: unknown;
      if (metric.op === 'count') {
        if (!metric.field) {
          result = group.rows.length;
        } else {
          let cnt = 0;
          for (const r of group.rows) {
            const v = getNestedField(r.data, metric.field);
            if (v !== null && v !== undefined) cnt++;
          }
          result = cnt;
        }
      } else if (metric.op === 'sum' || metric.op === 'avg') {
        let sum = 0;
        let cnt = 0;
        for (const r of group.rows) {
          const n = parseFiniteNumeric(getNestedField(r.data, metric.field!));
          if (n !== null) {
            sum += n;
            cnt++;
          }
        }
        result = cnt === 0 ? null : metric.op === 'sum' ? sum : sum / cnt;
      } else if (metric.op === 'min' || metric.op === 'max') {
        let best: unknown = undefined;
        for (const r of group.rows) {
          const v = getNestedField(r.data, metric.field!);
          if (v === null || v === undefined) continue;
          if (best === undefined) {
            best = v;
          } else {
            const cmp = compareValues(v, best);
            if ((metric.op === 'min' && cmp < 0) || (metric.op === 'max' && cmp > 0)) {
              best = v;
            }
          }
        }
        result = best === undefined ? null : best;
      } else {
        // collect_list (bounded)
        const cap = metric.maxItems ?? DEFAULT_COLLECT_LIST_MAX_ITEMS;
        const collected: unknown[] = [];
        for (const r of group.rows) {
          if (collected.length >= cap) break;
          const v = getNestedField(r.data, metric.field!);
          if (v !== null && v !== undefined) collected.push(structuredClone(v));
        }
        result = collected;
      }
      setFieldValue(outData, metric.as, result);
    }

    const firstRow = group.rows[0]!;
    return {
      inputSnapshotId: firstRow.inputSnapshotId,
      rowLocator: `agg:${step.id}:${groupIdx}`,
      rawRow: structuredClone(outData),
      data: outData,
      mergedSiblings: [],
    };
  });
}

function executeUnionTransform(
  step: z.output<typeof unionStepSchema>,
  branches: { rows: WorkingRow[]; schemaColumns?: string[] }[],
): WorkingRow[] {
  const branchColumnSets: string[][] = [];
  const allColumnsOrder: string[] = [];
  const allColumnsSet = new Set<string>();

  for (const branch of branches) {
    const colSet = new Set<string>();
    if (branch.rows.length > 0) {
      for (const r of branch.rows) {
        for (const k of Object.keys(r.data)) {
          colSet.add(k);
          if (!allColumnsSet.has(k)) {
            allColumnsSet.add(k);
            allColumnsOrder.push(k);
          }
        }
      }
    } else if (branch.schemaColumns && branch.schemaColumns.length > 0) {
      for (const k of branch.schemaColumns) {
        colSet.add(k);
        if (!allColumnsSet.has(k)) {
          allColumnsSet.add(k);
          allColumnsOrder.push(k);
        }
      }
    }
    if (colSet.size > 0) {
      branchColumnSets.push([...colSet].sort());
    }
  }

  if (step.alignSchema === 'strict' && branchColumnSets.length > 1) {
    const expected = branchColumnSets[0]!;
    const expectedSig = JSON.stringify(expected);
    for (let i = 1; i < branchColumnSets.length; i++) {
      const actual = branchColumnSets[i]!;
      if (JSON.stringify(actual) !== expectedSig) {
        throw new InvalidInput(
          `Union step "${step.id}" strict schema mismatch: expected columns [${expected.join(', ')}], got [${actual.join(', ')}]`,
        );
      }
    }
  }

  const out: WorkingRow[] = [];
  for (let bIdx = 0; bIdx < branches.length; bIdx++) {
    const branch = branches[bIdx]!;
    for (const row of branch.rows) {
      const data = structuredClone(row.data);
      if (step.alignSchema === 'union') {
        for (const col of allColumnsOrder) {
          if (!Object.hasOwn(data, col)) {
            data[col] = null;
          }
        }
      }
      out.push({
        ...row,
        rowLocator: bIdx === 0 ? row.rowLocator : `${row.rowLocator}#u=${bIdx}`,
        data,
        mergedSiblings: bIdx === 0 ? row.mergedSiblings : [],
      });
    }
  }
  return out;
}

function executeWindowTransform(
  step: z.output<typeof windowStepSchema>,
  rows: WorkingRow[],
): WorkingRow[] {
  if (rows.length === 0) return [];
  interface IndexedRow {
    row: WorkingRow;
    origIdx: number;
    partKeyValues: unknown[];
  }
  const partitions = new Map<string, IndexedRow[]>();
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i]!;
    const partKeyValues = step.partitionBy.map(f => {
      const v = getNestedField(row.data, f);
      return v === undefined ? null : v;
    });
    const key = canonical(partKeyValues);
    const list = partitions.get(key);
    const item: IndexedRow = { row, origIdx: i, partKeyValues };
    if (list) list.push(item);
    else partitions.set(key, [item]);
  }

  // Deterministic partition order
  const orderedParts = [...partitions.values()].sort((a, b) => {
    const va = a[0]!.partKeyValues;
    const vb = b[0]!.partKeyValues;
    for (let i = 0; i < va.length; i++) {
      const cmp = compareValues(va[i], vb[i]);
      if (cmp !== 0) return cmp;
    }
    return a[0]!.origIdx - b[0]!.origIdx;
  });

  const compareOrderTuple = (a: WorkingRow, b: WorkingRow): number => {
    for (const ord of step.orderBy) {
      const cmp = compareValues(getNestedField(a.data, ord.field), getNestedField(b.data, ord.field));
      if (cmp !== 0) return ord.direction === 'desc' ? -cmp : cmp;
    }
    return 0;
  };

  const out: WorkingRow[] = [];
  for (const part of orderedParts) {
    part.sort((a, b) => {
      const cmp = compareOrderTuple(a.row, b.row);
      return cmp !== 0 ? cmp : a.origIdx - b.origIdx;
    });

    // Capture source field values BEFORE writing `step.as` in case `step.as === step.field`
    const fieldValues = step.field
      ? part.map(item => getNestedField(item.row.data, step.field!))
      : [];

    let currentRank = 1;
    let runningSum = 0;
    let seenNumeric = false;

    for (let i = 0; i < part.length; i++) {
      const entry = part[i]!;
      let computed: unknown;

      if (step.op === 'row_number') {
        computed = i + 1;
      } else if (step.op === 'rank') {
        if (i === 0) {
          currentRank = 1;
        } else if (compareOrderTuple(part[i - 1]!.row, entry.row) !== 0) {
          currentRank = i + 1;
        }
        computed = currentRank;
      } else if (step.op === 'lag') {
        const srcIdx = i - step.offset;
        computed = srcIdx >= 0 ? (fieldValues[srcIdx] ?? null) : (step.defaultValue ?? null);
      } else if (step.op === 'lead') {
        const srcIdx = i + step.offset;
        computed = srcIdx < part.length ? (fieldValues[srcIdx] ?? null) : (step.defaultValue ?? null);
      } else {
        // running_sum
        const n = parseFiniteNumeric(fieldValues[i]);
        if (n !== null) {
          runningSum += n;
          seenNumeric = true;
        }
        computed = seenNumeric ? runningSum : null;
      }

      const nextData = structuredClone(entry.row.data);
      setFieldValue(nextData, step.as, computed);
      out.push({ ...entry.row, data: nextData });
    }
  }
  return out;
}

function isPermissionDeniedError(error: unknown): PermissionDenied | null {
  if (error instanceof PermissionDenied) return error;
  if (error instanceof Error && error.cause instanceof PermissionDenied) return error.cause;
  return null;
}

function applySingleRowNormalizeAndMap(
  steps: PipelineDefinitionBody['steps'],
  rightRowsByAlias: Map<string, Record<string, unknown>[]>,
  rawRow: Record<string, unknown>,
): Record<string, unknown> {
  let data = structuredClone(rawRow);
  for (const step of steps) {
    if (step.kind === 'normalize') {
      for (const rule of step.rules) {
        let val: unknown = getNestedField(data, rule.field);
        if (typeof val === 'string') {
          let text = val;
          if (rule.unicodeNfc) text = text.normalize('NFC');
          if (rule.trim) text = text.trim();
          if (rule.lowercase) text = text.toLowerCase();
          if (rule.uppercase) text = text.toUpperCase();
          if (rule.mapValues && Object.hasOwn(rule.mapValues, text)) {
            val = rule.mapValues[text];
          } else if (rule.parseNumber) {
            if (text === '') val = null;
            else {
              const num = Number(text);
              val = Number.isFinite(num) ? num : text;
            }
          } else if (rule.parseBoolean) {
            if (text.toLowerCase() === 'true') val = true;
            else if (text.toLowerCase() === 'false') val = false;
            else val = text;
          } else {
            val = text;
          }
        }
        if ((val === null || val === undefined || val === '') && rule.defaultValue !== undefined) {
          val = rule.defaultValue;
        }
        const targetField = rule.targetField ?? rule.field;
        if (targetField.includes('.')) setNestedSourcePath(data, targetField, val);
        else data[targetField] = val;
      }
    } else if (step.kind === 'map_fields') {
      const nextData: Record<string, unknown> = step.dropUnmapped ? {} : structuredClone(data);
      for (const mapping of step.mappings) {
        let val: unknown = mapping.sourceField !== undefined
          ? getNestedField(data, mapping.sourceField)
          : undefined;
        if (typeof val === 'string') {
          let text = val;
          if (mapping.unicodeNfc) text = text.normalize('NFC');
          if (mapping.trim) text = text.trim();
          if (mapping.lowercase) text = text.toLowerCase();
          if (mapping.uppercase) text = text.toUpperCase();
          val = text;
        }
        const isEmpty = val === undefined || val === null || val === '';
        if (isEmpty && mapping.defaultValue !== undefined) {
          val = mapping.defaultValue;
        } else if (isEmpty && mapping.omitEmpty) {
          val = undefined;
        } else if (isEmpty) {
          val = null;
        }
        if (val !== undefined && val !== null && mapping.cast) {
          if (mapping.cast === 'string') {
            if (typeof val !== 'string') val = typeof val === 'object' ? JSON.stringify(val) : String(val);
          } else if (mapping.cast === 'number') {
            if (typeof val === 'string') {
              const num = Number(val);
              if (val !== '' && Number.isFinite(num)) val = num;
            }
          } else if (mapping.cast === 'integer') {
            if (typeof val === 'string') {
              const num = Number(val);
              if (val !== '' && Number.isSafeInteger(num)) val = num;
            }
          } else if (mapping.cast === 'boolean') {
            if (typeof val === 'string') {
              const lower = val.toLowerCase();
              if (lower === 'true' || lower === '1' || lower === 'yes') val = true;
              else if (lower === 'false' || lower === '0' || lower === 'no') val = false;
            }
          } else if (mapping.cast === 'json') {
            if (typeof val === 'string') {
              try { val = JSON.parse(val); } catch { /* preserve raw */ }
            }
          }
        }
        if (val === undefined) {
          if (!step.dropUnmapped && !mapping.targetField.includes('.')) delete nextData[mapping.targetField];
        } else if (mapping.targetField.includes('.')) {
          setNestedSourcePath(nextData, mapping.targetField, val);
        } else {
          nextData[mapping.targetField] = val;
        }
      }
      data = nextData;
    } else if (step.kind === 'join' && step.rightInput && step.selectRight) {
      const rightRows = rightRowsByAlias.get(step.rightInput) ?? [];
      const leftVal = getNestedField(data, step.leftKey);
      const matched = leftVal !== null && leftVal !== undefined
        ? rightRows.find(r => r[step.rightKey] !== null && r[step.rightKey] !== undefined && String(r[step.rightKey]) === String(leftVal))
        : undefined;
      for (const [rightCol, outCol] of Object.entries(step.selectRight)) {
        const val = matched ? (matched[rightCol] ?? null) : null;
        if (outCol.includes('.')) setNestedSourcePath(data, outCol, val);
        else data[outCol] = val;
      }
    }
  }
  return data;
}

function extractPostTransformAmbiguityValue(
  steps: PipelineDefinitionBody['steps'],
  rightRowsByAlias: Map<string, Record<string, unknown>[]>,
  rawRow: Record<string, unknown>,
  ambField: string,
  reasonDetail?: string,
): string | undefined {
  const transformed = applySingleRowNormalizeAndMap(steps, rightRowsByAlias, rawRow);
  const val = getNestedField(transformed, ambField);
  if (val !== null && val !== undefined && String(val).trim() !== '') {
    return String(val).trim().toLowerCase();
  }
  if (reasonDetail) {
    const marker = `ambiguous ${ambField}="`;
    const idx = reasonDetail.indexOf(marker);
    if (idx !== -1) {
      const start = idx + marker.length;
      const end = reasonDetail.indexOf('"', start);
      if (end !== -1) {
        const parsed = reasonDetail.slice(start, end).trim().toLowerCase();
        if (parsed) return parsed;
      }
    }
  }
  return undefined;
}

export class Pipelines {
  private readonly connections: DataConnections;
  private readonly snapshots: InputSnapshots;
  private readonly datasets: Datasets;
  private readonly indexing: Indexing;
  private readonly functions?: Functions;
  private readonly componentFunctions?: ComponentFunctions;
  private readonly wasmRowTransformTimeoutMs: number;

  constructor(private readonly db: Database, options: PipelinesOptions) {
    this.connections = new DataConnections(db, options);
    this.snapshots = new InputSnapshots(db, options);
    this.datasets = options.datasets ?? new Datasets(db);
    this.indexing = new Indexing(db);
    this.functions = options.functions;
    this.componentFunctions = options.componentFunctions;
    const timeout = options.wasmRowTransformTimeoutMs ?? DEFAULT_WASM_ROW_TRANSFORM_TIMEOUT_MS;
    this.wasmRowTransformTimeoutMs = Number.isFinite(timeout) && timeout > 0
      ? Math.max(10, Math.min(300_000, Math.floor(timeout)))
      : DEFAULT_WASM_ROW_TRANSFORM_TIMEOUT_MS;
  }

  async register(access: Access, model: PublishedOntology, raw: unknown, client?: Sql): Promise<PipelineDefinitionRecord> {
    const input = parsePipelineInput(registerPipelineSchema, raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);
    validatePipelineDefinition(model, input.definition, input.targetDatasource);
    authorizePipelineAccess(access, model, input.targetDatasource, input.definition, true);

    const defDigest = digest({ targetDatasource: input.targetDatasource, definition: input.definition });
    const id = randomUUID();
    return this.db.withOwner(access.actorOwner, async () => {
      const existing = await this.db.query(
        `SELECT * FROM ${this.db.schema}.pipeline_definitions WHERE owner=$1 AND ontology=$2 AND name=$3 AND version=$4`,
        [scopeOwner, model.document.id, input.name, input.version],
        client,
      );
      if (existing.rows[0]) {
        if (existing.rows[0].definition_digest !== defDigest) {
          throw new Conflict(`Pipeline ${input.name}@${input.version} is immutable; bump version for changes`);
        }
        return mapPipelineRow(existing.rows[0]);
      }
      const inserted = await this.db.query(
        `INSERT INTO ${this.db.schema}.pipeline_definitions
          (id, owner, ontology, name, version, definition_digest, definition, target_datasource, created_by)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
         RETURNING *`,
        [
          id,
          scopeOwner,
          model.document.id,
          input.name,
          input.version,
          defDigest,
          JSON.stringify(input.definition),
          input.targetDatasource,
          access.actorOwner,
        ],
        client,
      );
      return mapPipelineRow(inserted.rows[0]!);
    });
  }

  async get(access: Access, model: PublishedOntology, pipelineId: string, client?: Sql): Promise<PipelineDefinitionRecord> {
    const id = z.uuid().parse(pipelineId);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    const row = await this.db.withOwner(access.actorOwner, async () => {
      const res = await this.db.query(
        `SELECT * FROM ${this.db.schema}.pipeline_definitions WHERE id=$1 AND owner=$2 AND ontology=$3`,
        [id, scopeOwner, model.document.id],
        client,
      );
      return res.rows[0];
    });
    if (!row) throw new NotFound('Pipeline definition not found');
    const record = mapPipelineRow(row);
    authorizePipelineAccess(access, model, record.targetDatasource, record.definition, false);
    return record;
  }

  async list(access: Access, model: PublishedOntology, client?: Sql): Promise<PipelineDefinitionRecord[]> {
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    const rows = await this.db.withOwner(access.actorOwner, async () => {
      const res = await this.db.query(
        `SELECT * FROM ${this.db.schema}.pipeline_definitions
         WHERE owner=$1 AND ontology=$2
         ORDER BY name ASC, created_at DESC`,
        [scopeOwner, model.document.id],
        client,
      );
      return res.rows;
    });
    const visible: PipelineDefinitionRecord[] = [];
    for (const row of rows) {
      const record = mapPipelineRow(row);
      try {
        authorizePipelineAccess(access, model, record.targetDatasource, record.definition, false);
        visible.push(record);
      } catch {
        // Omit pipelines the caller lacks datasource permission to inspect
      }
    }
    return visible;
  }

  private async loadEntityBindings(
    access: Access,
    model: PublishedOntology,
    datasource: string,
    client?: Sql,
  ): Promise<Map<string, { targetType: string; targetId: string; revision: number }>> {
    const rows = await this.db.withOwner(access.actorOwner, async () => {
      const res = await this.db.query(
        `SELECT external_id, target_type, target_id, revision
         FROM ${this.db.schema}.entity_bindings
         WHERE ontology=$1 AND owner=$2 AND source=$3`,
        [model.document.id, access.principal.owner, datasource],
        client,
      );
      return res.rows;
    });
    const map = new Map<string, { targetType: string; targetId: string; revision: number }>();
    for (const row of rows) {
      map.set(String(row.external_id), {
        targetType: String(row.target_type),
        targetId: String(row.target_id),
        revision: Number(row.revision),
      });
    }
    return map;
  }

  private checkTargetClassificationPreservation(
    model: PublishedOntology,
    pipeline: PipelineDefinitionRecord,
    outputClassification: Classification,
    explicitTargetDatasource?: string,
  ): {
    sourceDef: NonNullable<ReturnType<PublishedOntology['sources']['get']>>;
    objType: ReturnType<PublishedOntology['object']>;
    needsDynamicClassification: boolean;
    dynamicClassificationPath: string | undefined;
  } {
    const targetDs = explicitTargetDatasource ?? pipeline.targetDatasource;
    const sourceDef = model.sources.get(targetDs);
    if (!sourceDef) throw new NotFound('Datasource mapping is unavailable');
    const objType = model.object(sourceDef.objectType);
    const targetStaticClassification = (model.document.classification || objType.classification)
      ? combineClassification(model.document.classification, objType.classification)
      : internalClassification;
    const needsDynamicClassification = !allowsClassification(targetStaticClassification, outputClassification);
    const dynamicClassificationPath = objType.classificationProperty
      ? sourceDef.properties[objType.classificationProperty]
      : undefined;
    if (needsDynamicClassification && !dynamicClassificationPath) {
      throw new PermissionDenied(
        `Target object type ${objType.apiName} cannot preserve input classification (${outputClassification.sensitivity}`
        + `${outputClassification.compartments.length ? `[${outputClassification.compartments.join(',')}]` : ''}); `
        + `declare a matching object classification or mapped classificationProperty`,
      );
    }
    return { sourceDef, objType, needsDynamicClassification, dynamicClassificationPath };
  }

  private async evaluatePipelineRows(
    access: Access,
    model: PublishedOntology,
    pipeline: PipelineDefinitionRecord,
    primaryRows: WorkingRow[],
    rightRowsByAlias: Map<string, Record<string, unknown>[]>,
    options: {
      outputClassification: Classification;
      parentAmbiguousValues?: ReadonlySet<string>;
      client?: Sql;
      isPreview?: boolean;
      skipTransformSteps?: boolean;
      originalPrimaryInputRows?: number;
    },
  ): Promise<{
    outcomes: PendingOutcome[];
    expectationReport: ExpectationResult[];
    aborted: boolean;
  }> {
    const {
      sourceDef,
      objType,
      needsDynamicClassification,
      dynamicClassificationPath,
    } = this.checkTargetClassificationPreservation(model, pipeline, options.outputClassification);
    const regexCache = new Map<string, RegExp>();

    let active: WorkingRow[] = primaryRows.map(r => ({
      ...r,
      data: structuredClone(r.data),
      mergedSiblings: r.mergedSiblings ? [...r.mergedSiblings] : [],
    }));
    const finalized: PendingOutcome[] = [];

    const flushSiblingsAsQuarantined = (row: WorkingRow, detail: string) => {
      for (const sib of row.mergedSiblings ?? []) {
        finalized.push({
          inputSnapshotId: sib.inputSnapshotId,
          rowLocator: sib.rowLocator,
          rawRow: sib.rawRow,
          outcome: 'quarantined',
          objectType: null,
          objectId: null,
          reasonCode: 'merge_target_failed',
          reasonDetail: detail,
          sourceQuarantinedRowId: sib.sourceQuarantinedRowId,
        });
      }
    };

    const dropRow = (row: WorkingRow, detail: string) => {
      finalized.push({
        inputSnapshotId: row.inputSnapshotId,
        rowLocator: row.rowLocator,
        rawRow: row.rawRow,
        outcome: 'dropped',
        objectType: null,
        objectId: null,
        detail,
        sourceQuarantinedRowId: row.sourceQuarantinedRowId,
      });
      flushSiblingsAsQuarantined(row, `Merge winner (${row.rowLocator}) was dropped: ${detail}`);
    };

    const quarantineRow = (row: WorkingRow, reasonCode: string, reasonDetail: string) => {
      finalized.push({
        inputSnapshotId: row.inputSnapshotId,
        rowLocator: row.rowLocator,
        rawRow: row.rawRow,
        outcome: 'quarantined',
        objectType: null,
        objectId: null,
        reasonCode,
        reasonDetail,
        sourceQuarantinedRowId: row.sourceQuarantinedRowId,
      });
      flushSiblingsAsQuarantined(row, `Merge winner (${row.rowLocator}) failed validation (${reasonCode}): ${reasonDetail}`);
    };

    const attachMergedSibling = (winner: WorkingRow, dup: WorkingRow, detail: string, entityBindingRevision?: number | null) => {
      winner.mergedSiblings ??= [];
      winner.mergedSiblings.push({
        inputSnapshotId: dup.inputSnapshotId,
        rowLocator: dup.rowLocator,
        rawRow: dup.rawRow,
        detail,
        entityBindingRevision,
        sourceQuarantinedRowId: dup.sourceQuarantinedRowId,
      });
      for (const nested of dup.mergedSiblings ?? []) {
        winner.mergedSiblings.push(nested);
      }
    };

    // Execute declarative + Wasm transform steps (skipped when already pushed down to Rust DataFusion)
    for (const step of options.skipTransformSteps ? [] : pipeline.definition.steps) {
      if (step.kind === 'filter') {
        const next: WorkingRow[] = [];
        for (const row of active) {
          if (evaluatePredicate(row.data, step.predicate, regexCache)) {
            next.push(row);
          } else {
            dropRow(row, `${step.id}:${step.dropReason}`);
          }
        }
        active = next;
      } else if (step.kind === 'normalize') {
        for (const row of active) {
          for (const rule of step.rules) {
            let val: unknown = row.data[rule.field];
            if (typeof val === 'string') {
              let text = val;
              if (rule.unicodeNfc) text = text.normalize('NFC');
              if (rule.trim) text = text.trim();
              if (rule.lowercase) text = text.toLowerCase();
              if (rule.uppercase) text = text.toUpperCase();
              if (rule.mapValues && Object.hasOwn(rule.mapValues, text)) {
                val = rule.mapValues[text];
              } else if (rule.parseNumber) {
                if (text === '') val = null;
                else {
                  const num = Number(text);
                  val = Number.isFinite(num) ? num : text;
                }
              } else if (rule.parseBoolean) {
                if (text.toLowerCase() === 'true') val = true;
                else if (text.toLowerCase() === 'false') val = false;
                else val = text;
              } else {
                val = text;
              }
            }
            if ((val === null || val === undefined || val === '') && rule.defaultValue !== undefined) {
              val = rule.defaultValue;
            }
            row.data[rule.targetField ?? rule.field] = val;
          }
        }
      } else if (step.kind === 'map_fields') {
        for (const row of active) {
          const sourceData = row.data;
          const nextData: Record<string, unknown> = step.dropUnmapped ? {} : structuredClone(sourceData);
          for (const mapping of step.mappings) {
            let val: unknown = mapping.sourceField !== undefined
              ? getNestedField(sourceData, mapping.sourceField)
              : undefined;
            if (typeof val === 'string') {
              let text = val;
              if (mapping.unicodeNfc) text = text.normalize('NFC');
              if (mapping.trim) text = text.trim();
              if (mapping.lowercase) text = text.toLowerCase();
              if (mapping.uppercase) text = text.toUpperCase();
              val = text;
            }
            const isEmpty = val === undefined || val === null || val === '';
            if (isEmpty && mapping.defaultValue !== undefined) {
              val = mapping.defaultValue;
            } else if (isEmpty && mapping.omitEmpty) {
              val = undefined;
            } else if (isEmpty) {
              val = null;
            }
            if (val !== undefined && val !== null && mapping.cast) {
              if (mapping.cast === 'string') {
                if (typeof val !== 'string') val = typeof val === 'object' ? JSON.stringify(val) : String(val);
              } else if (mapping.cast === 'number') {
                if (typeof val === 'string') {
                  const num = Number(val);
                  if (val !== '' && Number.isFinite(num)) val = num;
                }
              } else if (mapping.cast === 'integer') {
                if (typeof val === 'string') {
                  const num = Number(val);
                  if (val !== '' && Number.isSafeInteger(num)) val = num;
                }
              } else if (mapping.cast === 'boolean') {
                if (typeof val === 'string') {
                  const lower = val.toLowerCase();
                  if (lower === 'true' || lower === '1' || lower === 'yes') val = true;
                  else if (lower === 'false' || lower === '0' || lower === 'no') val = false;
                }
              } else if (mapping.cast === 'json') {
                if (typeof val === 'string') {
                  try { val = JSON.parse(val); } catch { /* preserve invalid string so validation quarantines */ }
                }
              }
            }
            assertSafeFieldPath(mapping.targetField, 'targetField');
            if (val === undefined) {
              if (!step.dropUnmapped && !mapping.targetField.includes('.')) {
                delete nextData[mapping.targetField];
              }
            } else if (mapping.targetField.includes('.')) {
              setNestedSourcePath(nextData, mapping.targetField, val);
            } else {
              nextData[mapping.targetField] = val;
            }
          }
          row.data = nextData;
        }
      } else if (step.kind === 'join') {
        const rightAlias = step.rightInput!;
        const rightRaw = rightRowsByAlias.get(rightAlias) ?? [];
        const rightSnapId = primaryRows[0]?.inputSnapshotId ?? NIL_UUID;
        active = executeJoinTransform(
          step,
          active,
          rightRaw.map((data, idx) => ({
            inputSnapshotId: rightSnapId,
            rowLocator: `${rightAlias}:row=${idx}`,
            data,
          })),
          dropRow,
          quarantineRow,
        );
      } else if (step.kind === 'aggregate') {
        active = executeAggregateTransform(step, active);
      } else if (step.kind === 'union') {
        const rightAlias = step.rightInput!;
        const rightRaw = rightRowsByAlias.get(rightAlias) ?? [];
        const rightSnapId = primaryRows[0]?.inputSnapshotId ?? NIL_UUID;
        const rightWorking: WorkingRow[] = rightRaw.map((data, idx) => ({
          inputSnapshotId: rightSnapId,
          rowLocator: `${rightAlias}:row=${idx}`,
          rawRow: structuredClone(data),
          data: structuredClone(data),
          mergedSiblings: [],
        }));
        active = executeUnionTransform(step, [{ rows: active }, { rows: rightWorking }]);
      } else if (step.kind === 'window') {
        active = executeWindowTransform(step, active);
      } else if (step.kind === 'deduplicate') {
        const groups = new Map<string, WorkingRow[]>();
        const unkeyed: WorkingRow[] = [];
        for (const row of active) {
          const keyParts = step.keys.map(k => getNestedField(row.data, k));
          if (keyParts.some(p => p === null || p === undefined || p === '')) {
            unkeyed.push(row);
            continue;
          }
          const key = JSON.stringify(keyParts);
          const bucket = groups.get(key) ?? [];
          bucket.push(row);
          groups.set(key, bucket);
        }
        const next: WorkingRow[] = [...unkeyed];
        for (const bucket of groups.values()) {
          if (bucket.length === 1) {
            next.push(bucket[0]!);
            continue;
          }
          if (step.orderBy) {
            const { field, direction } = step.orderBy;
            bucket.sort((a, b) => {
              const cmp = compareValues(a.data[field], b.data[field]);
              return direction === 'desc' ? -cmp : cmp;
            });
          }
          const winner = bucket[0]!;
          next.push(winner);
          for (const dup of bucket.slice(1)) {
            const detail = `${step.id}:${step.reason} -> ${winner.rowLocator}`;
            if (step.onDuplicate === 'merge_into_winner') {
              attachMergedSibling(winner, dup, detail);
            } else {
              dropRow(dup, detail);
            }
          }
        }
        active = next;
      } else if (step.kind === 'split') {
        const next: WorkingRow[] = [];
        for (const row of active) {
          if (evaluatePredicate(row.data, step.predicate, regexCache)) {
            next.push(row);
          } else if (step.onFalse === 'drop') {
            dropRow(row, `${step.id}:${step.reasonCode}`);
          } else {
            quarantineRow(row, step.reasonCode, step.reasonDetail);
          }
        }
        active = next;
      } else if (step.kind === 'wasm_row_transform') {
        active = await this.executeWasmRowTransformStep(access, model, step, active, quarantineRow, options);
      }
    }

    // Apply EntityResolution confirmed bindings & ambiguity check
    if (pipeline.definition.entityResolution) {
      const er = pipeline.definition.entityResolution;
      const bindings = await this.loadEntityBindings(access, model, pipeline.targetDatasource, options.client);
      const seenCanonical = new Map<string, WorkingRow>();
      const next: WorkingRow[] = [];

      const resolvedList: { row: WorkingRow; extId: string | null; binding?: { targetType: string; targetId: string; revision: number } }[] = [];
      for (const row of active) {
        const rawExt = getNestedField(row.data, er.externalIdField);
        const extId = rawExt !== null && rawExt !== undefined && String(rawExt).trim() !== '' ? String(rawExt).trim() : null;
        const binding = extId ? bindings.get(extId) : undefined;
        if (binding && binding.targetType !== objType.apiName) {
          quarantineRow(
            row,
            'entity_binding_type_mismatch',
            `Binding for ${extId} targets ${binding.targetType}, expected ${objType.apiName}`,
          );
          continue;
        }
        if (binding) {
          if (er.primaryKeyField.includes('.')) setNestedSourcePath(row.data, er.primaryKeyField, binding.targetId);
          else row.data[er.primaryKeyField] = binding.targetId;
        }
        resolvedList.push({ row, extId, binding });
      }

      const ambiguousCounts = new Map<string, Set<string>>();
      if (er.quarantineAmbiguousOnField) {
        for (const item of resolvedList) {
          if (item.binding) continue;
          const val = getNestedField(item.row.data, er.quarantineAmbiguousOnField);
          const pk = getNestedField(item.row.data, er.primaryKeyField);
          if (val !== null && val !== undefined && String(val).trim() !== '' && pk !== null && pk !== undefined && String(pk).trim() !== '') {
            const norm = String(val).trim().toLowerCase();
            const set = ambiguousCounts.get(norm) ?? new Set<string>();
            set.add(String(pk));
            ambiguousCounts.set(norm, set);
          }
        }
      }

      for (const item of resolvedList) {
        const { row, binding } = item;
        if (er.quarantineAmbiguousOnField && !binding) {
          const val = getNestedField(row.data, er.quarantineAmbiguousOnField);
          const norm = val !== null && val !== undefined ? String(val).trim().toLowerCase() : '';
          const isBatchAmbiguous = Boolean(norm && (ambiguousCounts.get(norm)?.size ?? 0) > 1);
          const isParentAmbiguous = Boolean(norm && options.parentAmbiguousValues?.has(norm));
          const isUnresolvedPriorAmbiguity = Boolean(
            row.originalReasonCode === 'ambiguous_entity_identity'
            && row.originalAmbiguityValue !== undefined
            && norm === row.originalAmbiguityValue,
          );
          if (isBatchAmbiguous || isParentAmbiguous || isUnresolvedPriorAmbiguity) {
            quarantineRow(
              row,
              'ambiguous_entity_identity',
              `Unbound row shares ambiguous ${er.quarantineAmbiguousOnField}="${val}"; bind via EntityResolution before ingest`,
            );
            continue;
          }
        }
        const pkRaw = getNestedField(row.data, er.primaryKeyField);
        const canonicalId = pkRaw !== null && pkRaw !== undefined && String(pkRaw).trim() !== '' ? String(pkRaw).trim() : null;
        if (canonicalId && seenCanonical.has(canonicalId)) {
          const winner = seenCanonical.get(canonicalId)!;
          attachMergedSibling(
            winner,
            row,
            binding
              ? `Merged into canonical ${objType.apiName}/${canonicalId} via EntityResolution revision ${binding.revision}`
              : `Merged duplicate canonical key ${canonicalId}`,
            binding?.revision ?? null,
          );
          continue;
        }
        if (canonicalId) seenCanonical.set(canonicalId, row);
        next.push(row);
      }
      active = next;
    }

    // Evaluate row-level Data Expectations
    const expectationReport: ExpectationResult[] = [];
    let aborted = false;

    for (const exp of pipeline.definition.expectations) {
      if (exp.kind === 'row_count_bounds') continue;
      let failedCount = 0;
      const seenKeys = new Set<string>();
      const survivors: WorkingRow[] = [];

      for (const row of active) {
        let ok = true;
        let reasonDetail = `Failed expectation ${exp.name}`;
        const val = getNestedField(row.data, exp.kind === 'row_expression' ? exp.predicate.field : exp.field);

        if (exp.kind === 'primary_key') {
          const strVal = typeof val === 'number' && Number.isSafeInteger(val) ? String(val) : typeof val === 'string' ? val.trim() : '';
          if (!strVal) {
            ok = false;
            reasonDetail = `Missing primary key in field "${exp.field}"`;
          } else if (seenKeys.has(strVal)) {
            ok = false;
            reasonDetail = `Duplicate primary key "${strVal}" in field "${exp.field}"`;
          } else {
            seenKeys.add(strVal);
          }
        } else if (exp.kind === 'not_null') {
          if (val === null || val === undefined || val === '') {
            ok = false;
            reasonDetail = `Null or empty value in required field "${exp.field}"`;
          }
        } else if (exp.kind === 'enum_in') {
          if (!exp.values.some(candidate => candidate === val)) {
            ok = false;
            reasonDetail = `Value "${String(val)}" is not in allowed enum for "${exp.field}"`;
          }
        } else if (exp.kind === 'regex') {
          let compiled = regexCache.get(exp.pattern);
          if (!compiled) {
            compiled = validateSafeRegexPattern(exp.pattern, `expectation(${exp.name}).pattern`);
            regexCache.set(exp.pattern, compiled);
          }
          if (typeof val !== 'string' || !compiled.test(val)) {
            ok = false;
            reasonDetail = `Value "${String(val)}" does not match pattern ${exp.pattern} for "${exp.field}"`;
          }
        } else if (exp.kind === 'range') {
          const num = typeof val === 'number' ? val : (typeof val === 'string' && val.trim() !== '' ? Number(val) : Number.NaN);
          if (!Number.isFinite(num) || (exp.min !== undefined && num < exp.min) || (exp.max !== undefined && num > exp.max)) {
            ok = false;
            reasonDetail = `Value "${String(val)}" outside allowed range for "${exp.field}"`;
          }
        } else if (exp.kind === 'row_expression') {
          ok = evaluatePredicate(row.data, exp.predicate, regexCache);
        }

        if (ok) {
          survivors.push(row);
        } else {
          failedCount += 1;
          quarantineRow(row, `expectation:${exp.kind}`, reasonDetail);
        }
      }

      if (failedCount > 0 && exp.onFailure === 'abort_build') {
        aborted = true;
      }
      expectationReport.push({
        name: exp.name,
        kind: exp.kind,
        passed: failedCount === 0,
        failedCount,
        onFailure: exp.onFailure,
      });
      active = survivors;
    }

    // Validate Ontology datasource mapping & primary key using Indexing's exact resolveSourcePath semantics
    const emittedKeys = new Set<string>();
    for (const row of active) {
      try {
        if (needsDynamicClassification && dynamicClassificationPath) {
          const existingRaw = resolveSourcePath(row.data, dynamicClassificationPath);
          const existingCls = existingRaw !== undefined && existingRaw !== null
            ? classificationSchema.parse(existingRaw)
            : undefined;
          setNestedSourcePath(
            row.data,
            dynamicClassificationPath,
            combineClassification(existingCls, options.outputClassification),
          );
        }
        const mappedProperties = Object.fromEntries(
          Object.entries(sourceDef.properties).map(([field, path]) => [field, resolveSourcePath(row.data, path)]),
        );
        const rawId = mappedProperties[objType.primaryKey];
        const id = typeof rawId === 'number' && Number.isSafeInteger(rawId) ? String(rawId) : typeof rawId === 'string' ? rawId.trim() : '';
        if (!id) throw new Conflict('Datasource row requires its declared primary key');
        if (emittedKeys.has(id)) throw new Conflict(`Duplicate primary key "${id}" in emitted batch`);
        const ref = { type: objType.apiName, id };
        model.parseObject(ref, mappedProperties);
        emittedKeys.add(id);
        finalized.push({
          inputSnapshotId: row.inputSnapshotId,
          rowLocator: row.rowLocator,
          rawRow: row.rawRow,
          outcome: 'emitted',
          objectType: objType.apiName,
          objectId: id,
          emittedData: row.data,
          sourceQuarantinedRowId: row.sourceQuarantinedRowId,
        });
        // Winner passed validation: flush deferred merged siblings targeting the validated canonical object
        for (const sib of row.mergedSiblings ?? []) {
          finalized.push({
            inputSnapshotId: sib.inputSnapshotId,
            rowLocator: sib.rowLocator,
            rawRow: sib.rawRow,
            outcome: 'merged',
            objectType: objType.apiName,
            objectId: id,
            entityBindingRevision: sib.entityBindingRevision ?? null,
            detail: sib.detail,
            sourceQuarantinedRowId: sib.sourceQuarantinedRowId,
          });
        }
      } catch (error) {
        const denied = isPermissionDeniedError(error);
        if (denied) throw denied;
        quarantineRow(
          row,
          'ontology_mapping_error',
          error instanceof Error ? error.message : 'Failed Ontology datasource mapping validation',
        );
      }
    }

    // Evaluate build-level expectations (row_count_bounds)
    const emittedCount = finalized.filter(o => o.outcome === 'emitted').length;
    const quarantinedCount = finalized.filter(o => o.outcome === 'quarantined').length;
    const totalCount = options.originalPrimaryInputRows ?? primaryRows.length;
    for (const exp of pipeline.definition.expectations) {
      if (exp.kind !== 'row_count_bounds') continue;
      const issues: string[] = [];
      if (exp.minRows !== undefined && emittedCount < exp.minRows) {
        issues.push(`emittedRows ${emittedCount} < minRows ${exp.minRows}`);
      }
      if (exp.maxRows !== undefined && emittedCount > exp.maxRows) {
        issues.push(`emittedRows ${emittedCount} > maxRows ${exp.maxRows}`);
      }
      if (exp.maxQuarantineRatio !== undefined && totalCount > 0 && quarantinedCount / totalCount > exp.maxQuarantineRatio) {
        issues.push(`quarantineRatio ${(quarantinedCount / totalCount).toFixed(3)} > maxQuarantineRatio ${exp.maxQuarantineRatio}`);
      }
      const passed = issues.length === 0;
      if (!passed) aborted = true;
      expectationReport.push({
        name: exp.name,
        kind: exp.kind,
        passed,
        failedCount: passed ? 0 : 1,
        onFailure: 'abort_build',
        ...(issues.length ? { detail: issues.join('; ') } : {}),
      });
    }

    return { outcomes: finalized, expectationReport, aborted };
  }

  private async executeWasmRowTransformStep(
    access: Access,
    model: PublishedOntology,
    step: z.output<typeof wasmRowTransformStepSchema>,
    active: WorkingRow[],
    quarantineRow: (row: WorkingRow, reasonCode: string, reasonDetail: string) => void,
    options: { client?: Sql; isPreview?: boolean },
  ): Promise<WorkingRow[]> {
    const definition = model.functions.get(step.functionName);
    if (options.isPreview && definition) {
      const hasSideEffectsOrModel = Boolean(
        definition.edits
          || definition.source
          || definition.kind === 'model'
          || (definition.implementation?.kind === 'component' && definition.implementation.models),
      );
      if (hasSideEffectsOrModel) {
        throw new Conflict(
          `Pipeline preview cannot execute side-effecting, external-source, or model-backed transform function "${step.functionName}"`,
        );
      }
    }
    if (!this.functions) {
      throw new Conflict('Pipeline uses wasm_row_transform but no Functions runtime was provided');
    }
    if (active.length === 0) return active;

    const fnGraph = new Objects(this.db, model, access, options.client);
    const fnSignal = AbortSignal.timeout(this.wasmRowTransformTimeoutMs);
    // A preview may report timed-out rows. Persisted builds must discard the entire step.
    const buildDeadline = options.isPreview ? undefined : fnSignal;
    const rethrowFatalError = (error: unknown) => {
      const denied = isPermissionDeniedError(error);
      if (denied) throw denied;
      buildDeadline?.throwIfAborted();
    };
    const next: WorkingRow[] = [];
    const componentFunctions = this.componentFunctions
      ?? (Reflect.get(this.functions, 'components') as ComponentFunctions | undefined);
    const invocations = Reflect.get(this.functions, 'invocations') as FunctionInvocations | undefined;
    const canBatchComponent = Boolean(
      definition?.implementation?.kind === 'component'
        && !definition.edits
        && !definition.source
        && !definition.implementation.models
        && !definition.implementation.stream
        && componentFunctions,
    );

    if (canBatchComponent && definition?.implementation?.kind === 'component' && componentFunctions) {
      let batchPrecheckError: string | undefined;
      try {
        access.function(model, step.functionName);
        const expectedBinding = this.functions.bindings(model)[step.functionName];
        if (model.bindings.functions[step.functionName] !== expectedBinding) {
          batchPrecheckError = 'Historical Function implementation is unavailable in this runtime';
        }
      } catch (error) {
        rethrowFatalError(error);
        batchPrecheckError = error instanceof Error ? error.message : 'Transform function failed';
      }

      if (batchPrecheckError !== undefined) {
        for (const row of active) {
          quarantineRow(row, 'wasm_transform_error', batchPrecheckError);
        }
      } else {
        const paramSchema = validator(definition.parameters);
        const returnSchema = validator(definition.returns);
        const impl = definition.implementation;
        for (let offset = 0; offset < active.length; offset += WASM_ROW_TRANSFORM_BATCH_SIZE) {
          const chunk = active.slice(offset, offset + WASM_ROW_TRANSFORM_BATCH_SIZE);
          await access.refresh(options.client);
          access.function(model, step.functionName);
          buildDeadline?.throwIfAborted();

          const validRows: WorkingRow[] = [];
          const validPayloads: Record<string, unknown>[] = [];
          for (const row of chunk) {
            const rawPayload = step.inputFields
              ? Object.fromEntries(step.inputFields.map(f => [f, row.data[f]]))
              : row.data;
            const parsedParams = paramSchema.safeParse(rawPayload);
            if (!parsedParams.success) {
              quarantineRow(row, 'wasm_transform_error', parsedParams.error.message);
            } else {
              validRows.push(row);
              validPayloads.push(parsedParams.data as Record<string, unknown>);
            }
          }

          if (validRows.length > 0) {
            type EvaluatedBatchRow =
              | { row: WorkingRow; ok: true; out: Record<string, unknown> }
              | { row: WorkingRow; ok: false; message: string };
            let evaluated: EvaluatedBatchRow[] | undefined;
            try {
              const runBatch = async (metrics?: FunctionInvocationMetrics) => {
                const outcomes = await timeOperation(
                  'function',
                  () => componentFunctions.invokeBatch(
                    step.functionName,
                    impl,
                    validPayloads,
                    fnSignal,
                    {
                      principal: access.principal,
                      objects: fnGraph,
                      signal: fnSignal,
                      declaredDependencies: definition.dependencies,
                    },
                    {
                      metrics,
                      dependencies: definition.dependencies,
                      batchSize: WASM_ROW_TRANSFORM_BATCH_SIZE,
                    },
                  ),
                  step.functionName,
                );
                const batchEvaluated: EvaluatedBatchRow[] = [];
                let firstError: Error | undefined;
                for (let i = 0; i < validRows.length; i++) {
                  const row = validRows[i]!;
                  const outcome = outcomes[i]!;
                  if (!outcome.ok) {
                    const denied = isPermissionDeniedError(outcome.error);
                    if (denied) throw denied;
                    firstError ??= outcome.error;
                    batchEvaluated.push({ row, ok: false, message: outcome.error.message });
                    continue;
                  }
                  const parsedOut = returnSchema.safeParse(outcome.value);
                  if (!parsedOut.success) {
                    const contractErr = new FunctionFailed(
                      `${step.functionName} returned a result that does not match its published contract`,
                      'contract',
                      { cause: parsedOut.error },
                    );
                    firstError ??= contractErr;
                    batchEvaluated.push({ row, ok: false, message: contractErr.message });
                    continue;
                  }
                  const out = parsedOut.data;
                  if (!out || typeof out !== 'object' || Array.isArray(out)) {
                    const shapeErr = new FunctionFailed('Transform function must return an object', 'contract');
                    firstError ??= shapeErr;
                    batchEvaluated.push({ row, ok: false, message: shapeErr.message });
                    continue;
                  }
                  batchEvaluated.push({ row, ok: true, out: out as Record<string, unknown> });
                }
                buildDeadline?.throwIfAborted();
                evaluated = batchEvaluated;
                if (firstError) throw firstError;
                return batchEvaluated;
              };

              try {
                if (invocations) {
                  await invocations.measure(model, definition.apiName, definition.version, access.principal, fnSignal, runBatch);
                } else {
                  await runBatch();
                }
              } catch (error) {
                rethrowFatalError(error);
                if (!evaluated) throw error;
              }
              await access.refresh(options.client);
              buildDeadline?.throwIfAborted();

              for (const item of evaluated!) {
                if (!item.ok) {
                  quarantineRow(item.row, 'wasm_transform_error', item.message);
                  continue;
                }
                for (const outField of step.outputFields) {
                  if (Object.hasOwn(item.out, outField)) {
                    item.row.data[outField] = item.out[outField];
                  }
                }
                next.push(item.row);
              }
            } catch (error) {
              rethrowFatalError(error);
              const msg = error instanceof Error ? error.message : 'Transform function failed';
              for (const row of validRows) {
                quarantineRow(row, 'wasm_transform_error', msg);
              }
            }
          }
        }
      }
    } else {
      const batchStartedAt = new Date();
      const batchT0 = performance.now();
      let batchRowCount = 0;
      let batchFailedCount = 0;
      for (let offset = 0; offset < active.length; offset += WASM_ROW_TRANSFORM_BATCH_SIZE) {
        const chunk = active.slice(offset, offset + WASM_ROW_TRANSFORM_BATCH_SIZE);
        await access.refresh(options.client);
        buildDeadline?.throwIfAborted();
        for (const row of chunk) {
          const payload = step.inputFields
            ? Object.fromEntries(step.inputFields.map(f => [f, row.data[f]]))
            : row.data;
          batchRowCount += 1;
          try {
            const out = await this.functions.invoke(
              model,
              step.functionName,
              payload,
              {
                principal: access.principal,
                objects: fnGraph,
                signal: fnSignal,
              },
              { accessFresh: true, deferPostRefresh: true, skipInvocationLog: true },
            );
            buildDeadline?.throwIfAborted();
            if (!out || typeof out !== 'object' || Array.isArray(out)) {
              throw new Error('Transform function must return an object');
            }
            for (const outField of step.outputFields) {
              if (Object.hasOwn(out, outField)) {
                row.data[outField] = (out as Record<string, unknown>)[outField];
              }
            }
            next.push(row);
          } catch (error) {
            rethrowFatalError(error);
            batchFailedCount += 1;
            quarantineRow(
              row,
              'wasm_transform_error',
              error instanceof Error ? error.message : 'Transform function failed',
            );
          }
        }
        await access.refresh(options.client);
      }
      this.functions.recordBatchInvocation(model, step.functionName, access.principal, {
        startedAt: batchStartedAt,
        durationMs: performance.now() - batchT0,
        rowCount: batchRowCount,
        failedCount: batchFailedCount,
        errorCode: batchFailedCount > 0 && batchFailedCount === batchRowCount ? 'wasm_transform_error' : null,
      });
    }
    buildDeadline?.throwIfAborted();
    return next;
  }

  private async evaluateOntologySink(
    access: Access,
    model: PublishedOntology,
    pipeline: PipelineDefinitionRecord,
    targetDatasource: string,
    activeRows: WorkingRow[],
    options: {
      outputClassification: Classification;
      entityResolution?: z.output<typeof pipelineEntityResolutionSchema>;
      expectations: readonly DataExpectation[];
      totalInputRows: number;
      parentAmbiguousValues?: ReadonlySet<string>;
      client?: Sql;
      regexCache: Map<string, RegExp>;
    },
  ): Promise<{
    outcomes: PendingOutcome[];
    expectationReport: ExpectationResult[];
    aborted: boolean;
  }> {
    const {
      sourceDef,
      objType,
      needsDynamicClassification,
      dynamicClassificationPath,
    } = this.checkTargetClassificationPreservation(model, pipeline, options.outputClassification, targetDatasource);

    let active = activeRows;
    const finalized: PendingOutcome[] = [];

    const flushSiblingsAsQuarantined = (row: WorkingRow, detail: string) => {
      for (const sib of row.mergedSiblings ?? []) {
        finalized.push({
          inputSnapshotId: sib.inputSnapshotId,
          rowLocator: sib.rowLocator,
          rawRow: sib.rawRow,
          outcome: 'quarantined',
          objectType: null,
          objectId: null,
          targetDatasource,
          reasonCode: 'merge_target_failed',
          reasonDetail: detail,
          sourceQuarantinedRowId: sib.sourceQuarantinedRowId,
        });
      }
    };

    const quarantineRow = (row: WorkingRow, reasonCode: string, reasonDetail: string) => {
      finalized.push({
        inputSnapshotId: row.inputSnapshotId,
        rowLocator: row.rowLocator,
        rawRow: row.rawRow,
        outcome: 'quarantined',
        objectType: null,
        objectId: null,
        targetDatasource,
        reasonCode,
        reasonDetail,
        sourceQuarantinedRowId: row.sourceQuarantinedRowId,
      });
      flushSiblingsAsQuarantined(row, `Merge winner (${row.rowLocator}) failed validation (${reasonCode}): ${reasonDetail}`);
    };

    const attachMergedSibling = (winner: WorkingRow, dup: WorkingRow, detail: string, entityBindingRevision?: number | null) => {
      winner.mergedSiblings ??= [];
      winner.mergedSiblings.push({
        inputSnapshotId: dup.inputSnapshotId,
        rowLocator: dup.rowLocator,
        rawRow: dup.rawRow,
        detail,
        entityBindingRevision,
        sourceQuarantinedRowId: dup.sourceQuarantinedRowId,
      });
      for (const nested of dup.mergedSiblings ?? []) {
        winner.mergedSiblings.push(nested);
      }
    };

    if (options.entityResolution) {
      const er = options.entityResolution;
      const bindings = await this.loadEntityBindings(access, model, targetDatasource, options.client);
      const seenCanonical = new Map<string, WorkingRow>();
      const next: WorkingRow[] = [];

      const resolvedList: { row: WorkingRow; extId: string | null; binding?: { targetType: string; targetId: string; revision: number } }[] = [];
      for (const row of active) {
        const rawExt = getNestedField(row.data, er.externalIdField);
        const extId = rawExt !== null && rawExt !== undefined && String(rawExt).trim() !== '' ? String(rawExt).trim() : null;
        const binding = extId ? bindings.get(extId) : undefined;
        if (binding && binding.targetType !== objType.apiName) {
          quarantineRow(
            row,
            'entity_binding_type_mismatch',
            `Binding for ${extId} targets ${binding.targetType}, expected ${objType.apiName}`,
          );
          continue;
        }
        if (binding) {
          if (er.primaryKeyField.includes('.')) setNestedSourcePath(row.data, er.primaryKeyField, binding.targetId);
          else row.data[er.primaryKeyField] = binding.targetId;
        }
        resolvedList.push({ row, extId, binding });
      }

      const ambiguousCounts = new Map<string, Set<string>>();
      if (er.quarantineAmbiguousOnField) {
        for (const item of resolvedList) {
          if (item.binding) continue;
          const val = getNestedField(item.row.data, er.quarantineAmbiguousOnField);
          const pk = getNestedField(item.row.data, er.primaryKeyField);
          if (val !== null && val !== undefined && String(val).trim() !== '' && pk !== null && pk !== undefined && String(pk).trim() !== '') {
            const norm = String(val).trim().toLowerCase();
            const set = ambiguousCounts.get(norm) ?? new Set<string>();
            set.add(String(pk));
            ambiguousCounts.set(norm, set);
          }
        }
      }

      for (const item of resolvedList) {
        const { row, binding } = item;
        if (er.quarantineAmbiguousOnField && !binding) {
          const val = getNestedField(row.data, er.quarantineAmbiguousOnField);
          const norm = val !== null && val !== undefined ? String(val).trim().toLowerCase() : '';
          const isBatchAmbiguous = Boolean(norm && (ambiguousCounts.get(norm)?.size ?? 0) > 1);
          const isParentAmbiguous = Boolean(norm && options.parentAmbiguousValues?.has(norm));
          const isUnresolvedPriorAmbiguity = Boolean(
            row.originalReasonCode === 'ambiguous_entity_identity'
            && row.originalAmbiguityValue !== undefined
            && norm === row.originalAmbiguityValue,
          );
          if (isBatchAmbiguous || isParentAmbiguous || isUnresolvedPriorAmbiguity) {
            quarantineRow(
              row,
              'ambiguous_entity_identity',
              `Unbound row shares ambiguous ${er.quarantineAmbiguousOnField}="${val}"; bind via EntityResolution before ingest`,
            );
            continue;
          }
        }
        const pkRaw = getNestedField(row.data, er.primaryKeyField);
        const canonicalId = pkRaw !== null && pkRaw !== undefined && String(pkRaw).trim() !== '' ? String(pkRaw).trim() : null;
        if (canonicalId && seenCanonical.has(canonicalId)) {
          const winner = seenCanonical.get(canonicalId)!;
          attachMergedSibling(
            winner,
            row,
            binding
              ? `Merged into canonical ${objType.apiName}/${canonicalId} via EntityResolution revision ${binding.revision}`
              : `Merged duplicate canonical key ${canonicalId}`,
            binding?.revision ?? null,
          );
          continue;
        }
        if (canonicalId) seenCanonical.set(canonicalId, row);
        next.push(row);
      }
      active = next;
    }

    const expectationReport: ExpectationResult[] = [];
    let aborted = false;

    for (const exp of options.expectations) {
      if (exp.kind === 'row_count_bounds') continue;
      let failedCount = 0;
      const seenKeys = new Set<string>();
      const survivors: WorkingRow[] = [];

      for (const row of active) {
        let ok = true;
        let reasonDetail = `Failed expectation ${exp.name}`;
        const val = getNestedField(row.data, exp.kind === 'row_expression' ? exp.predicate.field : exp.field);

        if (exp.kind === 'primary_key') {
          const strVal = typeof val === 'number' && Number.isSafeInteger(val) ? String(val) : typeof val === 'string' ? val.trim() : '';
          if (!strVal) {
            ok = false;
            reasonDetail = `Missing primary key in field "${exp.field}"`;
          } else if (seenKeys.has(strVal)) {
            ok = false;
            reasonDetail = `Duplicate primary key "${strVal}" in field "${exp.field}"`;
          } else {
            seenKeys.add(strVal);
          }
        } else if (exp.kind === 'not_null') {
          if (val === null || val === undefined || val === '') {
            ok = false;
            reasonDetail = `Null or empty value in required field "${exp.field}"`;
          }
        } else if (exp.kind === 'enum_in') {
          if (!exp.values.some(candidate => candidate === val)) {
            ok = false;
            reasonDetail = `Value "${String(val)}" is not in allowed enum for "${exp.field}"`;
          }
        } else if (exp.kind === 'regex') {
          let compiled = options.regexCache.get(exp.pattern);
          if (!compiled) {
            compiled = validateSafeRegexPattern(exp.pattern, `expectation(${exp.name}).pattern`);
            options.regexCache.set(exp.pattern, compiled);
          }
          if (typeof val !== 'string' || !compiled.test(val)) {
            ok = false;
            reasonDetail = `Value "${String(val)}" does not match pattern ${exp.pattern} for "${exp.field}"`;
          }
        } else if (exp.kind === 'range') {
          const num = typeof val === 'number' ? val : (typeof val === 'string' && val.trim() !== '' ? Number(val) : Number.NaN);
          if (!Number.isFinite(num) || (exp.min !== undefined && num < exp.min) || (exp.max !== undefined && num > exp.max)) {
            ok = false;
            reasonDetail = `Value "${String(val)}" outside allowed range for "${exp.field}"`;
          }
        } else if (exp.kind === 'row_expression') {
          ok = evaluatePredicate(row.data, exp.predicate, options.regexCache);
        }

        if (ok) {
          survivors.push(row);
        } else {
          failedCount += 1;
          quarantineRow(row, `expectation:${exp.kind}`, reasonDetail);
        }
      }

      if (failedCount > 0 && exp.onFailure === 'abort_build') {
        aborted = true;
      }
      expectationReport.push({
        name: exp.name,
        kind: exp.kind,
        passed: failedCount === 0,
        failedCount,
        onFailure: exp.onFailure,
      });
      active = survivors;
    }

    const emittedKeys = new Set<string>();
    for (const row of active) {
      try {
        if (needsDynamicClassification && dynamicClassificationPath) {
          const existingRaw = resolveSourcePath(row.data, dynamicClassificationPath);
          const existingCls = existingRaw !== undefined && existingRaw !== null
            ? classificationSchema.parse(existingRaw)
            : undefined;
          setNestedSourcePath(
            row.data,
            dynamicClassificationPath,
            combineClassification(existingCls, options.outputClassification),
          );
        }
        const mappedProperties = Object.fromEntries(
          Object.entries(sourceDef.properties).map(([field, path]) => [field, resolveSourcePath(row.data, path)]),
        );
        const rawId = mappedProperties[objType.primaryKey];
        const id = typeof rawId === 'number' && Number.isSafeInteger(rawId) ? String(rawId) : typeof rawId === 'string' ? rawId.trim() : '';
        if (!id) throw new Conflict('Datasource row requires its declared primary key');
        if (emittedKeys.has(id)) throw new Conflict(`Duplicate primary key "${id}" in emitted batch`);
        const ref = { type: objType.apiName, id };
        model.parseObject(ref, mappedProperties);
        emittedKeys.add(id);
        finalized.push({
          inputSnapshotId: row.inputSnapshotId,
          rowLocator: row.rowLocator,
          rawRow: row.rawRow,
          outcome: 'emitted',
          objectType: objType.apiName,
          objectId: id,
          targetDatasource,
          emittedData: row.data,
          sourceQuarantinedRowId: row.sourceQuarantinedRowId,
        });
        for (const sib of row.mergedSiblings ?? []) {
          finalized.push({
            inputSnapshotId: sib.inputSnapshotId,
            rowLocator: sib.rowLocator,
            rawRow: sib.rawRow,
            outcome: 'merged',
            objectType: objType.apiName,
            objectId: id,
            targetDatasource,
            entityBindingRevision: sib.entityBindingRevision ?? null,
            detail: sib.detail,
            sourceQuarantinedRowId: sib.sourceQuarantinedRowId,
          });
        }
      } catch (error) {
        const denied = isPermissionDeniedError(error);
        if (denied) throw denied;
        quarantineRow(
          row,
          'ontology_mapping_error',
          error instanceof Error ? error.message : 'Failed Ontology datasource mapping validation',
        );
      }
    }

    const emittedCount = finalized.filter(o => o.outcome === 'emitted').length;
    const quarantinedCount = finalized.filter(o => o.outcome === 'quarantined').length;
    for (const exp of options.expectations) {
      if (exp.kind !== 'row_count_bounds') continue;
      const issues: string[] = [];
      if (exp.minRows !== undefined && emittedCount < exp.minRows) {
        issues.push(`emittedRows ${emittedCount} < minRows ${exp.minRows}`);
      }
      if (exp.maxRows !== undefined && emittedCount > exp.maxRows) {
        issues.push(`emittedRows ${emittedCount} > maxRows ${exp.maxRows}`);
      }
      if (exp.maxQuarantineRatio !== undefined && options.totalInputRows > 0 && quarantinedCount / options.totalInputRows > exp.maxQuarantineRatio) {
        issues.push(`quarantineRatio ${(quarantinedCount / options.totalInputRows).toFixed(3)} > maxQuarantineRatio ${exp.maxQuarantineRatio}`);
      }
      const passed = issues.length === 0;
      if (!passed) aborted = true;
      expectationReport.push({
        name: exp.name,
        kind: exp.kind,
        passed,
        failedCount: passed ? 0 : 1,
        onFailure: 'abort_build',
        ...(issues.length ? { detail: issues.join('; ') } : {}),
      });
    }

    return { outcomes: finalized, expectationReport, aborted };
  }

  private async evaluateDagPipeline(
    access: Access,
    model: PublishedOntology,
    pipeline: PipelineDefinitionRecord,
    loadedInputsByAlias: Map<string, LoadedPipelineInput>,
    options: { client?: Sql; isPreview?: boolean; precomputedDagSinks?: ReadonlyMap<string, WorkingRow[]> },
  ): Promise<{
    outcomes: PendingOutcome[];
    datasetCommits: PendingDatasetCommit[];
    lineageEdges: LineageEdgeSpec[];
    expectationReport: ExpectationResult[];
    aborted: boolean;
    outputClassification: Classification;
    totalInputRows: number;
    previewRows: Record<string, unknown>[];
  }> {
    const plan = validateAndSortDag(model, pipeline.definition, pipeline.targetDatasource);
    const regexCache = new Map<string, RegExp>();

    type ColProducer = { kind: 'input_field' | 'pipeline_step' | 'output_field'; ref: string };
    interface NodeState {
      rows: WorkingRow[];
      classification: Classification;
      columnProducers: Map<string, ColProducer[]>;
      schemaColumns: string[];
    }

    const nodeStates = new Map<string, NodeState>();
    const finalized: PendingOutcome[] = [];
    const datasetCommits: PendingDatasetCommit[] = [];
    const expectationReport: ExpectationResult[] = [];
    const lineageEdges: LineageEdgeSpec[] = [];
    const seenEdges = new Set<string>();
    const outputClassifications: (Classification | undefined)[] = [model.document.classification];
    let aborted = false;
    let totalInputRows = 0;

    const addEdge = (edge: LineageEdgeSpec) => {
      const key = `${edge.sourceKind}|${edge.sourceRef}|${edge.targetKind}|${edge.targetRef}`;
      if (seenEdges.has(key)) return;
      seenEdges.add(key);
      lineageEdges.push(edge);
    };

    const addProducerEdges = (producers: readonly ColProducer[] | undefined, targetRef: string) => {
      if (!producers) return;
      for (const p of producers) {
        addEdge({ sourceKind: p.kind, sourceRef: p.ref, targetKind: 'pipeline_step', targetRef });
      }
    };

    const collectColumns = (rows: readonly WorkingRow[], fallback: readonly string[]): string[] => {
      const set = new Set<string>(fallback);
      for (const r of rows) {
        for (const k of Object.keys(r.data)) set.add(k);
      }
      return [...set];
    };

    const dropRow = (row: WorkingRow, detail: string) => {
      finalized.push({
        inputSnapshotId: row.inputSnapshotId,
        rowLocator: row.rowLocator,
        rawRow: row.rawRow,
        outcome: 'dropped',
        objectType: null,
        objectId: null,
        detail,
        sourceQuarantinedRowId: row.sourceQuarantinedRowId,
      });
    };

    const quarantineRow = (row: WorkingRow, reasonCode: string, reasonDetail: string) => {
      finalized.push({
        inputSnapshotId: row.inputSnapshotId,
        rowLocator: row.rowLocator,
        rawRow: row.rawRow,
        outcome: 'quarantined',
        objectType: null,
        objectId: null,
        targetDatasource: pipeline.targetDatasource || 'dataset',
        reasonCode,
        reasonDetail,
        sourceQuarantinedRowId: row.sourceQuarantinedRowId,
      });
    };

    const hasExplicitOntologyOutput = plan.topoOrder.some(n => n.kind === 'ontology_output');
    const hasExplicitDatasetOutput = plan.topoOrder.some(n => n.kind === 'dataset_output');

    const inputStateFromAlias = (alias: string): NodeState => {
      const loaded = loadedInputsByAlias.get(alias);
      if (!loaded) throw new InvalidInput(`Missing loaded input for alias "${alias}"`);
      const cols = collectColumns(loaded.rows, loaded.schemaColumns);
      const producers = new Map<string, ColProducer[]>();
      for (const col of cols) {
        producers.set(col, [{ kind: 'input_field', ref: `${loaded.sourceRefPrefix}:col:${col}` }]);
      }
      return {
        rows: loaded.rows.map(r => ({
          ...r,
          data: structuredClone(r.data),
          mergedSiblings: r.mergedSiblings ? [...r.mergedSiblings] : [],
        })),
        classification: loaded.classification,
        columnProducers: producers,
        schemaColumns: cols,
      };
    };

    for (const node of plan.topoOrder) {
      const inEdges = plan.incoming.get(node.id) ?? [];
      const nodeRef = `pipeline:${pipeline.name}@${pipeline.version}:node:${node.id}`;

      if (node.kind === 'input') {
        const loaded = loadedInputsByAlias.get(node.inputAlias)!;
        const state = inputStateFromAlias(node.inputAlias);
        totalInputRows += loaded?.rowCount ?? state.rows.length;
        outputClassifications.push(state.classification);
        nodeStates.set(node.id, state);
      } else if (node.kind === 'filter') {
        const up = nodeStates.get(inEdges[0]!.from)!;
        const next: WorkingRow[] = [];
        for (const row of up.rows) {
          if (evaluatePredicate(row.data, node.predicate, regexCache)) next.push(row);
          else dropRow(row, `${node.id}:${node.dropReason}`);
        }
        nodeStates.set(node.id, {
          rows: next,
          classification: up.classification,
          columnProducers: new Map(up.columnProducers),
          schemaColumns: [...up.schemaColumns],
        });
      } else if (node.kind === 'split') {
        const up = nodeStates.get(inEdges[0]!.from)!;
        const next: WorkingRow[] = [];
        for (const row of up.rows) {
          if (evaluatePredicate(row.data, node.predicate, regexCache)) next.push(row);
          else if (node.onFalse === 'drop') dropRow(row, `${node.id}:${node.reasonCode}`);
          else quarantineRow(row, node.reasonCode, node.reasonDetail);
        }
        nodeStates.set(node.id, {
          rows: next,
          classification: up.classification,
          columnProducers: new Map(up.columnProducers),
          schemaColumns: [...up.schemaColumns],
        });
      } else if (node.kind === 'normalize') {
        const up = nodeStates.get(inEdges[0]!.from)!;
        const nextProducers = new Map(up.columnProducers);
        const rows = up.rows.map(r => ({ ...r, data: structuredClone(r.data) }));
        for (const rule of node.rules) {
          addProducerEdges(up.columnProducers.get(rule.field), nodeRef);
          nextProducers.set(rule.targetField ?? rule.field, [{ kind: 'pipeline_step', ref: nodeRef }]);
        }
        for (const row of rows) {
          for (const rule of node.rules) {
            let val: unknown = getNestedField(row.data, rule.field);
            if (typeof val === 'string') {
              let text = val;
              if (rule.unicodeNfc) text = text.normalize('NFC');
              if (rule.trim) text = text.trim();
              if (rule.lowercase) text = text.toLowerCase();
              if (rule.uppercase) text = text.toUpperCase();
              if (rule.mapValues && Object.hasOwn(rule.mapValues, text)) {
                val = rule.mapValues[text];
              } else if (rule.parseNumber) {
                if (text === '') val = null;
                else {
                  const num = Number(text);
                  val = Number.isFinite(num) ? num : text;
                }
              } else if (rule.parseBoolean) {
                if (text.toLowerCase() === 'true') val = true;
                else if (text.toLowerCase() === 'false') val = false;
                else val = text;
              } else {
                val = text;
              }
            }
            if ((val === null || val === undefined || val === '') && rule.defaultValue !== undefined) {
              val = rule.defaultValue;
            }
            setFieldValue(row.data, rule.targetField ?? rule.field, val);
          }
        }
        nodeStates.set(node.id, {
          rows,
          classification: up.classification,
          columnProducers: nextProducers,
          schemaColumns: collectColumns(rows, [...nextProducers.keys()]),
        });
      } else if (node.kind === 'map_fields') {
        const up = nodeStates.get(inEdges[0]!.from)!;
        const nextProducers = node.dropUnmapped ? new Map<string, ColProducer[]>() : new Map(up.columnProducers);
        for (const mapping of node.mappings) {
          if (mapping.sourceField) {
            const rootSrc = mapping.sourceField.split('.')[0]!;
            addProducerEdges(up.columnProducers.get(mapping.sourceField) ?? up.columnProducers.get(rootSrc), nodeRef);
          }
          nextProducers.set(mapping.targetField, [{ kind: 'pipeline_step', ref: nodeRef }]);
          const rootTgt = mapping.targetField.split('.')[0]!;
          if (rootTgt !== mapping.targetField) {
            nextProducers.set(rootTgt, [{ kind: 'pipeline_step', ref: nodeRef }]);
          }
        }
        const rows = up.rows.map(row => {
          const sourceData = row.data;
          const nextData: Record<string, unknown> = node.dropUnmapped ? {} : structuredClone(sourceData);
          for (const mapping of node.mappings) {
            let val: unknown = mapping.sourceField !== undefined
              ? getNestedField(sourceData, mapping.sourceField)
              : undefined;
            if (typeof val === 'string') {
              let text = val;
              if (mapping.unicodeNfc) text = text.normalize('NFC');
              if (mapping.trim) text = text.trim();
              if (mapping.lowercase) text = text.toLowerCase();
              if (mapping.uppercase) text = text.toUpperCase();
              val = text;
            }
            const isEmpty = val === undefined || val === null || val === '';
            if (isEmpty && mapping.defaultValue !== undefined) val = mapping.defaultValue;
            else if (isEmpty && mapping.omitEmpty) val = undefined;
            else if (isEmpty) val = null;
            if (val !== undefined && val !== null && mapping.cast) {
              if (mapping.cast === 'string') {
                if (typeof val !== 'string') val = typeof val === 'object' ? JSON.stringify(val) : String(val);
              } else if (mapping.cast === 'number') {
                if (typeof val === 'string') {
                  const num = Number(val);
                  if (val !== '' && Number.isFinite(num)) val = num;
                }
              } else if (mapping.cast === 'integer') {
                if (typeof val === 'string') {
                  const num = Number(val);
                  if (val !== '' && Number.isSafeInteger(num)) val = num;
                }
              } else if (mapping.cast === 'boolean') {
                if (typeof val === 'string') {
                  const lower = val.toLowerCase();
                  if (lower === 'true' || lower === '1' || lower === 'yes') val = true;
                  else if (lower === 'false' || lower === '0' || lower === 'no') val = false;
                }
              } else if (mapping.cast === 'json') {
                if (typeof val === 'string') {
                  try { val = JSON.parse(val); } catch { /* preserve */ }
                }
              }
            }
            assertSafeFieldPath(mapping.targetField, 'targetField');
            if (val === undefined) {
              if (!node.dropUnmapped && !mapping.targetField.includes('.')) delete nextData[mapping.targetField];
            } else {
              setFieldValue(nextData, mapping.targetField, val);
            }
          }
          return { ...row, data: nextData };
        });
        nodeStates.set(node.id, {
          rows,
          classification: up.classification,
          columnProducers: nextProducers,
          schemaColumns: collectColumns(rows, [...nextProducers.keys()]),
        });
      } else if (node.kind === 'join') {
        let leftState: NodeState;
        let rightState: NodeState;
        if (inEdges.length === 2) {
          const leftEdge =
            inEdges.find(e => e.port === 'left') ??
            (node.leftInput ? inEdges.find(e => e.from === node.leftInput) : undefined) ??
            (node.rightInput ? inEdges.find(e => e.from !== node.rightInput) : undefined) ??
            inEdges[0]!;
          const rightEdge = inEdges.find(e => e !== leftEdge)!;
          leftState = nodeStates.get(leftEdge.from)!;
          rightState = nodeStates.get(rightEdge.from)!;
        } else {
          leftState = nodeStates.get(inEdges[0]!.from)!;
          rightState = inputStateFromAlias(node.rightInput!);
        }

        const joinedCls = combineClassification(leftState.classification, rightState.classification);
        access.requireDataClassification(joinedCls);
        outputClassifications.push(joinedCls);

        const joinedRows = executeJoinTransform(
          node,
          leftState.rows,
          rightState.rows.map(r => ({ inputSnapshotId: r.inputSnapshotId, rowLocator: r.rowLocator, data: r.data })),
          dropRow,
          quarantineRow,
        );

        const nextProducers = new Map(leftState.columnProducers);
        addProducerEdges(leftState.columnProducers.get(node.leftKey), nodeRef);
        addProducerEdges(rightState.columnProducers.get(node.rightKey), nodeRef);
        if (node.selectRight && Object.keys(node.selectRight).length > 0) {
          for (const [rightCol, outCol] of Object.entries(node.selectRight)) {
            addProducerEdges(rightState.columnProducers.get(rightCol), nodeRef);
            nextProducers.set(outCol, [{ kind: 'pipeline_step', ref: nodeRef }]);
          }
        } else {
          const leftKeySet = new Set(leftState.schemaColumns);
          for (const rightCol of rightState.schemaColumns) {
            const outCol = node.rightPrefix
              ? `${node.rightPrefix}${rightCol}`
              : (rightCol === node.rightKey && rightCol === node.leftKey
                  ? rightCol
                  : (leftKeySet.has(rightCol) ? `right_${rightCol}` : rightCol));
            addProducerEdges(rightState.columnProducers.get(rightCol), nodeRef);
            nextProducers.set(outCol, [{ kind: 'pipeline_step', ref: nodeRef }]);
          }
        }

        nodeStates.set(node.id, {
          rows: joinedRows,
          classification: joinedCls,
          columnProducers: nextProducers,
          schemaColumns: collectColumns(joinedRows, [...nextProducers.keys()]),
        });
      } else if (node.kind === 'union') {
        const orderedSourceIds = node.inputs ?? inEdges.map(e => e.from);
        const states: NodeState[] = orderedSourceIds.map(id => nodeStates.get(id)!);
        if (node.rightInput) {
          states.push(inputStateFromAlias(node.rightInput));
        }

        const unionCls = combineClassification(...states.map(s => s.classification));
        access.requireDataClassification(unionCls);
        outputClassifications.push(unionCls);

        const unionRows = executeUnionTransform(
          node,
          states.map(s => ({ rows: s.rows, schemaColumns: s.schemaColumns })),
        );

        const nextProducers = new Map<string, ColProducer[]>();
        const allCols = new Set<string>();
        for (const st of states) {
          for (const [col, prods] of st.columnProducers.entries()) {
            allCols.add(col);
            addProducerEdges(prods, nodeRef);
          }
          for (const col of st.schemaColumns) allCols.add(col);
        }
        for (const col of collectColumns(unionRows, [...allCols])) {
          nextProducers.set(col, [{ kind: 'pipeline_step', ref: nodeRef }]);
        }

        nodeStates.set(node.id, {
          rows: unionRows,
          classification: unionCls,
          columnProducers: nextProducers,
          schemaColumns: [...nextProducers.keys()],
        });
      } else if (node.kind === 'aggregate') {
        const up = nodeStates.get(inEdges[0]!.from)!;
        const aggRows = executeAggregateTransform(node, up.rows);
        const nextProducers = new Map<string, ColProducer[]>();

        for (const gField of node.groupBy) {
          addProducerEdges(up.columnProducers.get(gField), nodeRef);
          nextProducers.set(gField, [{ kind: 'pipeline_step', ref: nodeRef }]);
        }
        for (const m of node.metrics) {
          if (m.field) {
            addProducerEdges(up.columnProducers.get(m.field), nodeRef);
          } else {
            for (const prods of up.columnProducers.values()) {
              addProducerEdges(prods, nodeRef);
            }
          }
          nextProducers.set(m.as, [{ kind: 'pipeline_step', ref: nodeRef }]);
        }

        nodeStates.set(node.id, {
          rows: aggRows,
          classification: up.classification,
          columnProducers: nextProducers,
          schemaColumns: collectColumns(aggRows, [...nextProducers.keys()]),
        });
      } else if (node.kind === 'window') {
        const up = nodeStates.get(inEdges[0]!.from)!;
        const winRows = executeWindowTransform(node, up.rows);
        const nextProducers = new Map(up.columnProducers);
        const refs = new Set<string>([
          ...node.partitionBy,
          ...node.orderBy.map(o => o.field),
          ...(node.field ? [node.field] : []),
        ]);
        for (const f of refs) {
          addProducerEdges(up.columnProducers.get(f), nodeRef);
        }
        nextProducers.set(node.as, [{ kind: 'pipeline_step', ref: nodeRef }]);

        nodeStates.set(node.id, {
          rows: winRows,
          classification: up.classification,
          columnProducers: nextProducers,
          schemaColumns: collectColumns(winRows, [...nextProducers.keys()]),
        });
      } else if (node.kind === 'deduplicate') {
        const up = nodeStates.get(inEdges[0]!.from)!;
        const groups = new Map<string, WorkingRow[]>();
        const unkeyed: WorkingRow[] = [];
        for (const row of up.rows) {
          const keyParts = node.keys.map(k => getNestedField(row.data, k));
          if (keyParts.some(p => p === null || p === undefined || p === '')) {
            unkeyed.push(row);
            continue;
          }
          const key = JSON.stringify(keyParts);
          const bucket = groups.get(key) ?? [];
          bucket.push(row);
          groups.set(key, bucket);
        }
        const next: WorkingRow[] = [...unkeyed];
        for (const bucket of groups.values()) {
          if (bucket.length === 1) {
            next.push(bucket[0]!);
            continue;
          }
          if (node.orderBy) {
            const { field, direction } = node.orderBy;
            bucket.sort((a, b) => {
              const cmp = compareValues(a.data[field], b.data[field]);
              return direction === 'desc' ? -cmp : cmp;
            });
          }
          const winner = bucket[0]!;
          next.push(winner);
          for (const dup of bucket.slice(1)) {
            const detail = `${node.id}:${node.reason} -> ${winner.rowLocator}`;
            if (node.onDuplicate === 'merge_into_winner') {
              winner.mergedSiblings ??= [];
              winner.mergedSiblings.push({
                inputSnapshotId: dup.inputSnapshotId,
                rowLocator: dup.rowLocator,
                rawRow: dup.rawRow,
                detail,
              });
            } else {
              dropRow(dup, detail);
            }
          }
        }
        nodeStates.set(node.id, {
          rows: next,
          classification: up.classification,
          columnProducers: new Map(up.columnProducers),
          schemaColumns: [...up.schemaColumns],
        });
      } else if (node.kind === 'wasm_row_transform') {
        const up = nodeStates.get(inEdges[0]!.from)!;
        const rows = await this.executeWasmRowTransformStep(access, model, node, up.rows, quarantineRow, options);
        const nextProducers = new Map(up.columnProducers);
        const srcFields = node.inputFields ?? [...up.columnProducers.keys()];
        for (const f of srcFields) addProducerEdges(up.columnProducers.get(f), nodeRef);
        for (const outF of node.outputFields) nextProducers.set(outF, [{ kind: 'pipeline_step', ref: nodeRef }]);
        nodeStates.set(node.id, {
          rows,
          classification: up.classification,
          columnProducers: nextProducers,
          schemaColumns: collectColumns(rows, [...nextProducers.keys()]),
        });
      } else if (node.kind === 'dataset_output') {
        const up = nodeStates.get(inEdges[0]!.from)!;
        const dsCls = combineClassification(up.classification, node.classification);
        access.requireDataClassification(dsCls);
        outputClassifications.push(dsCls);

        let survivingRows = options.precomputedDagSinks?.get(node.id) ?? up.rows;
        if (!hasExplicitOntologyOutput && !pipeline.targetDatasource && pipeline.definition.expectations.length > 0) {
          for (const exp of pipeline.definition.expectations) {
            if (exp.kind === 'row_count_bounds') continue;
            let failedCount = 0;
            const seenKeys = new Set<string>();
            const nextSurvivors: WorkingRow[] = [];
            for (const row of survivingRows) {
              let ok = true;
              let reasonDetail = `Failed expectation ${exp.name}`;
              const val = getNestedField(row.data, exp.kind === 'row_expression' ? exp.predicate.field : exp.field);
              if (exp.kind === 'primary_key') {
                const strVal = typeof val === 'number' && Number.isSafeInteger(val) ? String(val) : typeof val === 'string' ? val.trim() : '';
                if (!strVal || seenKeys.has(strVal)) { ok = false; reasonDetail = `Invalid or duplicate primary key "${strVal}"`; }
                else seenKeys.add(strVal);
              } else if (exp.kind === 'not_null') {
                if (val === null || val === undefined || val === '') { ok = false; reasonDetail = `Null/empty "${exp.field}"`; }
              } else if (exp.kind === 'enum_in') {
                if (!exp.values.some(c => c === val)) { ok = false; reasonDetail = `Value "${String(val)}" not in enum`; }
              } else if (exp.kind === 'regex') {
                let compiled = regexCache.get(exp.pattern);
                if (!compiled) { compiled = validateSafeRegexPattern(exp.pattern, `expectation(${exp.name})`); regexCache.set(exp.pattern, compiled); }
                if (typeof val !== 'string' || !compiled.test(val)) { ok = false; reasonDetail = `Regex mismatch for "${exp.field}"`; }
              } else if (exp.kind === 'range') {
                const n = parseFiniteNumeric(val);
                if (n === null || (exp.min !== undefined && n < exp.min) || (exp.max !== undefined && n > exp.max)) {
                  ok = false; reasonDetail = `Range violation for "${exp.field}"`;
                }
              } else if (exp.kind === 'row_expression') {
                ok = evaluatePredicate(row.data, exp.predicate, regexCache);
              }
              if (ok) nextSurvivors.push(row);
              else { failedCount++; quarantineRow(row, `expectation:${exp.kind}`, reasonDetail); }
            }
            if (failedCount > 0 && exp.onFailure === 'abort_build') aborted = true;
            expectationReport.push({ name: exp.name, kind: exp.kind, passed: failedCount === 0, failedCount, onFailure: exp.onFailure });
            survivingRows = nextSurvivors;
          }
          for (const exp of pipeline.definition.expectations) {
            if (exp.kind !== 'row_count_bounds') continue;
            const issues: string[] = [];
            if (exp.minRows !== undefined && survivingRows.length < exp.minRows) issues.push(`rows ${survivingRows.length} < minRows ${exp.minRows}`);
            if (exp.maxRows !== undefined && survivingRows.length > exp.maxRows) issues.push(`rows ${survivingRows.length} > maxRows ${exp.maxRows}`);
            const passed = issues.length === 0;
            if (!passed) aborted = true;
            expectationReport.push({ name: exp.name, kind: exp.kind, passed, failedCount: passed ? 0 : 1, onFailure: 'abort_build', ...(issues.length ? { detail: issues.join('; ') } : {}) });
          }
        }

        const plainRows = survivingRows.map(r => structuredClone(r.data));
        datasetCommits.push({
          nodeId: node.id,
          datasetId: node.datasetId,
          branch: node.branch,
          transactionKind: node.transactionKind,
          primaryKey: node.primaryKey,
          allowSchemaDrift: node.allowSchemaDrift,
          classification: dsCls,
          rows: plainRows,
        });

        const cols = collectColumns(survivingRows, up.schemaColumns);
        const downstreamProducers = new Map<string, ColProducer[]>();
        const txToken = `__pending_ds_tx:${node.id}__`;
        for (const col of cols) {
          const dsColRef = `dataset:${node.datasetId}@${node.branch}:tx:${txToken}:col:${col}`;
          const upProds = up.columnProducers.get(col);
          if (upProds && upProds.length > 0) {
            for (const p of upProds) {
              addEdge({ sourceKind: p.kind, sourceRef: p.ref, targetKind: 'output_field', targetRef: dsColRef });
            }
          } else {
            addEdge({ sourceKind: 'pipeline_step', sourceRef: nodeRef, targetKind: 'output_field', targetRef: dsColRef });
          }
          downstreamProducers.set(col, [{ kind: 'input_field', ref: dsColRef }]);
        }

        nodeStates.set(node.id, {
          rows: survivingRows,
          classification: dsCls,
          columnProducers: downstreamProducers,
          schemaColumns: cols,
        });
      } else if (node.kind === 'ontology_output') {
        const up = nodeStates.get(inEdges[0]!.from)!;
        const effectiveDs = node.targetDatasource ?? pipeline.targetDatasource;
        outputClassifications.push(up.classification);

        const sinkInputRows = options.precomputedDagSinks?.get(node.id) ?? up.rows;
        const sinkRes = await this.evaluateOntologySink(access, model, pipeline, effectiveDs, sinkInputRows, {
          outputClassification: up.classification,
          entityResolution: node.entityResolution ?? pipeline.definition.entityResolution,
          expectations: node.expectations ?? pipeline.definition.expectations,
          totalInputRows: Math.max(totalInputRows, sinkInputRows.length),
          client: options.client,
          regexCache,
        });
        finalized.push(...sinkRes.outcomes);
        expectationReport.push(...sinkRes.expectationReport);
        if (sinkRes.aborted) aborted = true;

        const sourceDef = model.sources.get(effectiveDs);
        if (sourceDef) {
          for (const [propName, sourcePath] of Object.entries(sourceDef.properties)) {
            const rootField = sourcePath.split('.')[0]!;
            const outputRef = `pipeline:${pipeline.name}@${pipeline.version}:out:${sourcePath}`;
            const upProds = up.columnProducers.get(sourcePath) ?? up.columnProducers.get(rootField);
            if (upProds) {
              for (const p of upProds) {
                addEdge({ sourceKind: p.kind, sourceRef: p.ref, targetKind: 'output_field', targetRef: outputRef });
              }
            }
            addEdge({
              sourceKind: 'output_field',
              sourceRef: outputRef,
              targetKind: 'ontology_property',
              targetRef: `object:${sourceDef.objectType}:prop:${propName}`,
            });
          }
        }
        nodeStates.set(node.id, up);
      }
    }

    // Implicit ontology sink when DAG has no explicit output nodes and pipeline.targetDatasource is set
    if (!hasExplicitOntologyOutput && !hasExplicitDatasetOutput && pipeline.targetDatasource) {
      const sinkNode = plan.topoOrder.find(n => (plan.outgoing.get(n.id)?.length ?? 0) === 0)!;
      const up = nodeStates.get(sinkNode.id)!;
      const sinkInputRows = options.precomputedDagSinks?.get(sinkNode.id) ?? up.rows;
      const sinkRes = await this.evaluateOntologySink(access, model, pipeline, pipeline.targetDatasource, sinkInputRows, {
        outputClassification: up.classification,
        entityResolution: pipeline.definition.entityResolution,
        expectations: pipeline.definition.expectations,
        totalInputRows: Math.max(totalInputRows, sinkInputRows.length),
        client: options.client,
        regexCache,
      });
      finalized.push(...sinkRes.outcomes);
      expectationReport.push(...sinkRes.expectationReport);
      if (sinkRes.aborted) aborted = true;

      const sourceDef = model.sources.get(pipeline.targetDatasource);
      if (sourceDef) {
        for (const [propName, sourcePath] of Object.entries(sourceDef.properties)) {
          const rootField = sourcePath.split('.')[0]!;
          const outputRef = `pipeline:${pipeline.name}@${pipeline.version}:out:${sourcePath}`;
          const upProds = up.columnProducers.get(sourcePath) ?? up.columnProducers.get(rootField);
          if (upProds) {
            for (const p of upProds) {
              addEdge({ sourceKind: p.kind, sourceRef: p.ref, targetKind: 'output_field', targetRef: outputRef });
            }
          }
          addEdge({
            sourceKind: 'output_field',
            sourceRef: outputRef,
            targetKind: 'ontology_property',
            targetRef: `object:${sourceDef.objectType}:prop:${propName}`,
          });
        }
      }
    }

    const outputClassification = combineClassification(...outputClassifications);
    access.requireDataClassification(outputClassification);

    const emittedOntologyRows = finalized.filter(o => o.outcome === 'emitted').map(o => o.emittedData!);
    const previewRows = emittedOntologyRows.length > 0
      ? emittedOntologyRows
      : datasetCommits.flatMap(dc => dc.rows);

    return {
      outcomes: finalized,
      datasetCommits,
      lineageEdges,
      expectationReport,
      aborted,
      outputClassification,
      totalInputRows,
      previewRows,
    };
  }

  private async readAllDatasetInputView(
    access: Access,
    model: PublishedOntology,
    input: { datasetId: string; branch?: string; asOfTransactionId?: string },
    client?: Sql,
  ): Promise<DatasetBranchView> {
    const pageSize = 100_000;
    const first = await this.datasets.readBranchView(
      access,
      model,
      {
        datasetId: input.datasetId,
        branch: input.branch,
        limit: pageSize,
        offset: 0,
        ...(input.asOfTransactionId ? { asOfTransactionId: input.asOfTransactionId } : {}),
      },
      client,
    );
    if (first.rows.length >= first.totalRows) {
      return first;
    }
    if (!first.headTransactionId) {
      throw new Conflict(
        `Dataset ${first.datasetId}@${first.branch} reported ${first.totalRows} rows without a head transaction`,
      );
    }
    const pinnedTxId = first.headTransactionId;
    const allRows = [...first.rows];
    while (allRows.length < first.totalRows) {
      const page = await this.datasets.readBranchView(
        access,
        model,
        {
          datasetId: input.datasetId,
          branch: input.branch,
          asOfTransactionId: pinnedTxId,
          limit: pageSize,
          offset: allRows.length,
        },
        client,
      );
      if (page.headTransactionId !== pinnedTxId || page.totalRows !== first.totalRows) {
        throw new Conflict(
          `Dataset ${first.datasetId}@${first.branch} changed while paginating pinned transaction ${pinnedTxId}`,
        );
      }
      if (page.rows.length === 0) {
        throw new Conflict(
          `Dataset ${first.datasetId}@${first.branch} returned an empty page at offset ${allRows.length}/${first.totalRows}`,
        );
      }
      allRows.push(...page.rows);
    }
    return { ...first, rows: allRows };
  }

  private async loadPipelineInputs(
    access: Access,
    model: PublishedOntology,
    pipeline: PipelineDefinitionRecord,
    snapshotIdsByAlias: Record<string, string>,
    datasetTransactionsByAlias?: Record<string, string>,
    client?: Sql,
    pushdownOptions?: { executionEngine?: PipelineExecutionEngine; isPreview?: boolean },
  ): Promise<{
    snapshotsByAlias: Map<string, InputSnapshotRecord>;
    loadedInputsByAlias: Map<string, LoadedPipelineInput>;
    primaryRows: WorkingRow[];
    rightRowsByAlias: Map<string, Record<string, unknown>[]>;
    outputClassification: Classification;
    stepsPushedDownToDataFusion?: boolean;
    originalPrimaryInputRows?: number;
    precomputedDagSinks?: Map<string, WorkingRow[]>;
  }> {
    const snapshotsByAlias = new Map<string, InputSnapshotRecord>();
    const loadedInputsByAlias = new Map<string, LoadedPipelineInput>();
    const rightRowsByAlias = new Map<string, Record<string, unknown>[]>();
    let primaryRows: WorkingRow[] = [];
    const classifications: (Classification | undefined)[] = [model.document.classification];

    // Zero-JS-heap-decode fast path: push eligible linear & multi-node DAG batch transforms directly into Rust DataFusion 56
    const effectiveEngine = pushdownOptions?.executionEngine ?? pipeline.definition.executionEngine ?? 'auto';
    const hasLinearTransforms = !pipeline.definition.dag && pipeline.definition.steps.length > 0 && Boolean(pipeline.definition.primaryInput);
    const hasDagTransforms = Boolean(
      pipeline.definition.dag?.nodes.some(
        n => n.kind !== 'input' && n.kind !== 'dataset_output' && n.kind !== 'ontology_output',
      ),
    );

    if (effectiveEngine !== 'in_memory' && (hasLinearTransforms || hasDagTransforms)) {
      let allEligible = true;
      let totalEstimatedRows = 0;
      const connInputs = new Map<string, { snapshot: InputSnapshotRecord; storageUri: string; storageFormat: 'parquet' | 'ndjson'; hasRowLocator: boolean }>();
      const dsPeeks = new Map<string, Awaited<ReturnType<Datasets['peekBranchMetadata']>>>();

      for (const inputDecl of pipeline.definition.inputs) {
        if (inputDecl.kind === 'dataset') {
          const peek = await this.datasets.peekBranchMetadata(
            access,
            model,
            {
              datasetId: inputDecl.datasetId!,
              branch: inputDecl.branch,
              ...(datasetTransactionsByAlias?.[inputDecl.alias]
                ? { asOfTransactionId: datasetTransactionsByAlias[inputDecl.alias] }
                : {}),
            },
            client,
          );
          if (!peek.headTransactionId || peek.estimatedRows === 0 || peek.schema.columns.length === 0) {
            allEligible = false;
            break;
          }
          dsPeeks.set(inputDecl.alias, peek);
          totalEstimatedRows += peek.estimatedRows;
        } else {
          const snapId = snapshotIdsByAlias[inputDecl.alias];
          if (!snapId) {
            throw new InvalidInput(`Missing input snapshot for alias "${inputDecl.alias}"`);
          }
          const resolved = await this.snapshots.resolveVerifiedPushdownInput(access, model, snapId, client);
          if (!resolved) {
            allEligible = false;
            break;
          }
          if (resolved.snapshot.connectionName !== inputDecl.connectionName) {
            throw new Conflict(
              `Snapshot ${snapId} belongs to connection "${resolved.snapshot.connectionName}", expected "${inputDecl.connectionName}"`,
            );
          }
          connInputs.set(inputDecl.alias, resolved);
          totalEstimatedRows += resolved.snapshot.rowCount;
        }
      }

      if (allEligible && shouldUseDataFusionPushdown(effectiveEngine, totalEstimatedRows)) {
        const pushdownInputs = new Map<string, DataFusionPushdownInput>();
        const pushdownClassifications: (Classification | undefined)[] = [model.document.classification];
        const resolvedDatasets = new Map<string, NonNullable<Awaited<ReturnType<Datasets['resolveBranchParquetInput']>>>>();

        for (const inputDecl of pipeline.definition.inputs) {
          if (inputDecl.kind === 'dataset') {
            const resolvedDs = await this.datasets.resolveBranchParquetInput(
              access,
              model,
              {
                datasetId: inputDecl.datasetId!,
                branch: inputDecl.branch,
                ...(datasetTransactionsByAlias?.[inputDecl.alias]
                  ? { asOfTransactionId: datasetTransactionsByAlias[inputDecl.alias] }
                  : {}),
              },
              client,
            );
            if (!resolvedDs) {
              allEligible = false;
              break;
            }
            resolvedDatasets.set(inputDecl.alias, resolvedDs);
            pushdownClassifications.push(resolvedDs.classification);
            pushdownInputs.set(inputDecl.alias, {
              alias: inputDecl.alias,
              snapshotId: resolvedDs.headTransactionId,
              storageUri: resolvedDs.parquetPath,
              storageFormat: 'parquet',
              hasRowLocator: false,
              schema: {
                format: 'parquet',
                columns: resolvedDs.schema.columns.map(c => ({
                  name: c.name,
                  type: (c.type === 'unknown' ? 'string' : c.type) as InputSnapshotRecord['schema']['columns'][number]['type'],
                  nullable: c.nullable,
                })),
              },
              rowCount: resolvedDs.rowCount,
            });
          } else {
            const resolved = connInputs.get(inputDecl.alias)!;
            pushdownClassifications.push(resolved.snapshot.classification);
            pushdownInputs.set(inputDecl.alias, {
              alias: inputDecl.alias,
              snapshotId: resolved.snapshot.id,
              storageUri: resolved.storageUri,
              storageFormat: resolved.storageFormat,
              hasRowLocator: resolved.hasRowLocator,
              schema: resolved.snapshot.schema,
              rowCount: resolved.snapshot.rowCount,
            });
          }
        }

        if (allEligible && hasLinearTransforms) {
          const plan = tryCompilePipelineToDataFusionSql({
            primaryAlias: pipeline.definition.primaryInput!,
            steps: pipeline.definition.steps,
            inputsByAlias: pushdownInputs,
            preserveOutcomeConservation: !pushdownOptions?.isPreview,
          });
          if (plan) {
            const outputClassification = combineClassification(...pushdownClassifications);
            access.requireDataClassification(outputClassification);
            const dfRows = await tryExecuteCompiledDataFusionPlan(plan);
            const primaryPush = pushdownInputs.get(pipeline.definition.primaryInput!)!;
            primaryRows = dfRows.map(r => ({
              inputSnapshotId: primaryPush.snapshotId,
              rowLocator: r.rowLocator,
              rawRow: structuredClone(r.data),
              data: r.data,
            }));
            for (const inputDecl of pipeline.definition.inputs) {
              if (inputDecl.kind === 'dataset') {
                const ds = resolvedDatasets.get(inputDecl.alias)!;
                loadedInputsByAlias.set(inputDecl.alias, {
                  alias: inputDecl.alias,
                  kind: 'dataset',
                  rows: inputDecl.alias === pipeline.definition.primaryInput ? primaryRows : [],
                  rowCount: ds.rowCount,
                  classification: ds.classification,
                  sourceRefPrefix: `dataset:${ds.datasetId}@${ds.branch}:tx:${ds.headTransactionId}`,
                  schemaColumns: ds.schema.columns.map(c => c.name),
                  inputRefId: ds.headTransactionId,
                });
              } else {
                const snap = connInputs.get(inputDecl.alias)!.snapshot;
                snapshotsByAlias.set(inputDecl.alias, snap);
                loadedInputsByAlias.set(inputDecl.alias, {
                  alias: inputDecl.alias,
                  kind: 'connection',
                  snapshot: snap,
                  rows: inputDecl.alias === pipeline.definition.primaryInput ? primaryRows : [],
                  rowCount: snap.rowCount,
                  classification: snap.classification,
                  sourceRefPrefix: `snapshot:${snap.id}`,
                  schemaColumns: snap.schema.columns.map(c => c.name),
                  inputRefId: snap.id,
                });
              }
            }
            return {
              snapshotsByAlias,
              loadedInputsByAlias,
              primaryRows,
              rightRowsByAlias,
              outputClassification,
              stepsPushedDownToDataFusion: true,
              originalPrimaryInputRows: primaryPush.rowCount,
            };
          }
        } else if (allEligible && hasDagTransforms && pipeline.definition.dag) {
          const dagPlan = validateAndSortDag(model, pipeline.definition, pipeline.targetDatasource);
          const compiledDag = tryCompileDagToDataFusionSql({
            topoOrder: dagPlan.topoOrder,
            incoming: dagPlan.incoming,
            outgoing: dagPlan.outgoing,
            inputsByAlias: pushdownInputs,
            targetDatasource: pipeline.targetDatasource,
            preserveOutcomeConservation: !pushdownOptions?.isPreview,
          });
          if (compiledDag) {
            const outputClassification = combineClassification(...pushdownClassifications);
            access.requireDataClassification(outputClassification);
            const precomputedDagSinks = new Map<string, WorkingRow[]>();
            for (const sink of compiledDag.sinks) {
              const dfRows = await tryExecuteCompiledDataFusionPlan(sink);
              precomputedDagSinks.set(
                sink.sinkNodeId,
                dfRows.map(r => ({
                  inputSnapshotId: sink.primaryInputSnapshotId,
                  rowLocator: r.rowLocator,
                  rawRow: structuredClone(r.data),
                  data: r.data,
                })),
              );
            }
            for (const inputDecl of pipeline.definition.inputs) {
              if (inputDecl.kind === 'dataset') {
                const ds = resolvedDatasets.get(inputDecl.alias)!;
                loadedInputsByAlias.set(inputDecl.alias, {
                  alias: inputDecl.alias,
                  kind: 'dataset',
                  rows: [],
                  rowCount: ds.rowCount,
                  classification: ds.classification,
                  sourceRefPrefix: `dataset:${ds.datasetId}@${ds.branch}:tx:${ds.headTransactionId}`,
                  schemaColumns: ds.schema.columns.map(c => c.name),
                  inputRefId: ds.headTransactionId,
                });
              } else {
                const snap = connInputs.get(inputDecl.alias)!.snapshot;
                snapshotsByAlias.set(inputDecl.alias, snap);
                loadedInputsByAlias.set(inputDecl.alias, {
                  alias: inputDecl.alias,
                  kind: 'connection',
                  snapshot: snap,
                  rows: [],
                  rowCount: snap.rowCount,
                  classification: snap.classification,
                  sourceRefPrefix: `snapshot:${snap.id}`,
                  schemaColumns: snap.schema.columns.map(c => c.name),
                  inputRefId: snap.id,
                });
              }
            }
            return {
              snapshotsByAlias,
              loadedInputsByAlias,
              primaryRows,
              rightRowsByAlias,
              outputClassification,
              stepsPushedDownToDataFusion: true,
              precomputedDagSinks,
            };
          }
        }
      }
    }

    for (const inputDecl of pipeline.definition.inputs) {
      if (inputDecl.kind === 'dataset') {
        const view = await this.readAllDatasetInputView(
          access,
          model,
          {
            datasetId: inputDecl.datasetId!,
            branch: inputDecl.branch,
            ...(datasetTransactionsByAlias?.[inputDecl.alias]
              ? { asOfTransactionId: datasetTransactionsByAlias[inputDecl.alias] }
              : {}),
          },
          client,
        );
        classifications.push(view.classification);
        const inputRefId = view.headTransactionId ?? NIL_UUID;
        const workingRows: WorkingRow[] = view.rows.map((data, idx) => ({
          inputSnapshotId: inputRefId,
          rowLocator: `dataset:${view.datasetId}@${view.branch}:row=${idx}`,
          rawRow: structuredClone(data),
          data: structuredClone(data),
        }));
        const sourceRefPrefix = view.headTransactionId
          ? `dataset:${view.datasetId}@${view.branch}:tx:${view.headTransactionId}`
          : `dataset:${view.datasetId}@${view.branch}`;
        const schemaColumns = view.schema.columns.map(c => c.name);
        loadedInputsByAlias.set(inputDecl.alias, {
          alias: inputDecl.alias,
          kind: 'dataset',
          datasetView: view,
          rows: workingRows,
          classification: view.classification,
          sourceRefPrefix,
          schemaColumns,
          inputRefId,
        });
        if (inputDecl.alias === pipeline.definition.primaryInput) {
          primaryRows = workingRows;
        } else {
          rightRowsByAlias.set(inputDecl.alias, view.rows.map(r => structuredClone(r)));
        }
      } else {
        const snapId = snapshotIdsByAlias[inputDecl.alias];
        if (!snapId) {
          throw new InvalidInput(`Missing input snapshot for alias "${inputDecl.alias}"`);
        }
        const { snapshot, rows } = await this.snapshots.readAllRows(access, model, snapId, client);
        if (snapshot.connectionName !== inputDecl.connectionName) {
          throw new Conflict(
            `Snapshot ${snapId} belongs to connection "${snapshot.connectionName}", expected "${inputDecl.connectionName}"`,
          );
        }
        if (rows.length !== snapshot.rowCount) throw new Conflict('Input snapshot row count differs from its capture receipt');
        snapshotsByAlias.set(inputDecl.alias, snapshot);
        classifications.push(snapshot.classification);
        const workingRows: WorkingRow[] = rows.map(r => ({
          inputSnapshotId: snapshot.id,
          rowLocator: r.rowLocator,
          rawRow: structuredClone(r.data),
          data: r.data,
        }));
        loadedInputsByAlias.set(inputDecl.alias, {
          alias: inputDecl.alias,
          kind: 'connection',
          snapshot,
          rows: workingRows,
          classification: snapshot.classification,
          sourceRefPrefix: `snapshot:${snapshot.id}`,
          schemaColumns: snapshot.schema.columns.map(c => c.name),
          inputRefId: snapshot.id,
        });
        if (inputDecl.alias === pipeline.definition.primaryInput) {
          primaryRows = workingRows;
        } else {
          rightRowsByAlias.set(inputDecl.alias, rows.map(r => r.data));
        }
      }
    }

    const outputClassification = combineClassification(...classifications);
    access.requireDataClassification(outputClassification);
    return { snapshotsByAlias, loadedInputsByAlias, primaryRows, rightRowsByAlias, outputClassification };
  }

  private async loadSnapshotsForPipeline(
    access: Access,
    model: PublishedOntology,
    pipeline: PipelineDefinitionRecord,
    snapshotIdsByAlias: Record<string, string>,
    client?: Sql,
  ): Promise<{
    snapshotsByAlias: Map<string, InputSnapshotRecord>;
    primaryRows: WorkingRow[];
    rightRowsByAlias: Map<string, Record<string, unknown>[]>;
    outputClassification: Classification;
  }> {
    const loaded = await this.loadPipelineInputs(access, model, pipeline, snapshotIdsByAlias, undefined, client);
    return {
      snapshotsByAlias: loaded.snapshotsByAlias,
      primaryRows: loaded.primaryRows,
      rightRowsByAlias: loaded.rightRowsByAlias,
      outputClassification: loaded.outputClassification,
    };
  }

  async evaluateDryRun(
    access: Access,
    model: PublishedOntology,
    pipelineId: string,
    inputSnapshots: Record<string, string>,
    client?: Sql,
    mode: 'full' | 'incremental' = 'full',
    datasetTransactions?: Record<string, string>,
    executionEngine?: PipelineExecutionEngine,
  ): Promise<{
    pipeline: PipelineDefinitionRecord;
    inputRows: number;
    emittedRows: number;
    mergedRows: number;
    droppedRows: number;
    quarantinedRows: number;
    aborted: boolean;
    outputClassification: Classification;
    expectationReport: ExpectationResult[];
    emitted: { objectType: string; objectId: string; data: Record<string, unknown>; rowLocator: string }[];
    quarantined: { rowLocator: string; reasonCode: string; reasonDetail: string; rawRow: Record<string, unknown> }[];
  }> {
    const pipeline = await this.get(access, model, pipelineId, client);
    const {
      snapshotsByAlias,
      loadedInputsByAlias,
      primaryRows,
      rightRowsByAlias,
      outputClassification,
      stepsPushedDownToDataFusion,
      originalPrimaryInputRows,
      precomputedDagSinks,
    } = await this.loadPipelineInputs(access, model, pipeline, inputSnapshots, datasetTransactions, client, {
      executionEngine,
      isPreview: true,
    });

    if (pipeline.definition.dag) {
      const dagRes = await this.evaluateDagPipeline(access, model, pipeline, loadedInputsByAlias, {
        client,
        isPreview: true,
        precomputedDagSinks,
      });
      const emitted = dagRes.outcomes.filter(o => o.outcome === 'emitted');
      const merged = dagRes.outcomes.filter(o => o.outcome === 'merged');
      const dropped = dagRes.outcomes.filter(o => o.outcome === 'dropped');
      const quarantined = dagRes.outcomes.filter(o => o.outcome === 'quarantined');
      const hasOnto = emitted.length > 0 || pipeline.definition.dag.nodes.some(n => n.kind === 'ontology_output');
      const emittedItems = hasOnto
        ? emitted.map(o => ({
            objectType: o.objectType!,
            objectId: o.objectId!,
            data: o.emittedData!,
            rowLocator: o.rowLocator,
          }))
        : dagRes.datasetCommits.flatMap(dc =>
            dc.rows.map((data, idx) => ({
              objectType: `dataset:${dc.datasetId}`,
              objectId: `${dc.branch}:${idx}`,
              data,
              rowLocator: `${dc.nodeId}:${idx}`,
            })),
          );
      return {
        pipeline,
        inputRows: dagRes.totalInputRows,
        emittedRows: emittedItems.length,
        mergedRows: merged.length,
        droppedRows: dropped.length,
        quarantinedRows: quarantined.length,
        aborted: dagRes.aborted,
        outputClassification: dagRes.outputClassification,
        expectationReport: dagRes.expectationReport,
        emitted: emittedItems,
        quarantined: quarantined.map(o => ({
          rowLocator: o.rowLocator,
          reasonCode: o.reasonCode ?? 'quarantined',
          reasonDetail: o.reasonDetail ?? '',
          rawRow: o.rawRow,
        })),
      };
    }

    const { outcomes, expectationReport, aborted } = await this.evaluatePipelineRows(
      access,
      model,
      pipeline,
      primaryRows,
      rightRowsByAlias,
      { outputClassification, client, isPreview: true, skipTransformSteps: stepsPushedDownToDataFusion, originalPrimaryInputRows },
    );
    const replacementFailure = replacementExpectation(pipeline.definition, mode, snapshotsByAlias, outcomes);
    if (replacementFailure) expectationReport.push(replacementFailure);
    const emitted = outcomes.filter(o => o.outcome === 'emitted');
    const merged = outcomes.filter(o => o.outcome === 'merged');
    const dropped = outcomes.filter(o => o.outcome === 'dropped');
    const quarantined = outcomes.filter(o => o.outcome === 'quarantined');
    return {
      pipeline,
      inputRows: originalPrimaryInputRows ?? primaryRows.length,
      emittedRows: emitted.length,
      mergedRows: merged.length,
      droppedRows: dropped.length,
      quarantinedRows: quarantined.length,
      aborted: aborted || Boolean(replacementFailure),
      outputClassification,
      expectationReport,
      emitted: emitted.map(o => ({
        objectType: o.objectType!,
        objectId: o.objectId!,
        data: o.emittedData!,
        rowLocator: o.rowLocator,
      })),
      quarantined: quarantined.map(o => ({
        rowLocator: o.rowLocator,
        reasonCode: o.reasonCode ?? 'quarantined',
        reasonDetail: o.reasonDetail ?? '',
        rawRow: o.rawRow,
      })),
    };
  }

  async preview(access: Access, model: PublishedOntology, raw: unknown, client?: Sql): Promise<{
    pipeline: PipelineDefinitionRecord;
    inputRows: number;
    emittedRows: number;
    mergedRows: number;
    droppedRows: number;
    quarantinedRows: number;
    aborted: boolean;
    outputClassification: Classification;
    expectationReport: ExpectationResult[];
    sampleEmitted: Record<string, unknown>[];
    sampleQuarantined: { rowLocator: string; reasonCode: string; reasonDetail: string; rawRow: Record<string, unknown> }[];
  }> {
    const input = parsePipelineInput(previewPipelineSchema, raw);
    if (input.pipelineId) {
      if (input.targetDatasource !== undefined || input.definition !== undefined) {
        throw new InvalidInput('Specify either pipelineId or inline targetDatasource + definition, not both');
      }
      if (!input.draftInputs) {
        const result = await this.evaluateDryRun(
          access,
          model,
          input.pipelineId,
          input.inputSnapshots ?? {},
          client,
          input.mode,
          input.datasetTransactions,
          input.executionEngine,
        );
        return {
          pipeline: result.pipeline,
          inputRows: result.inputRows,
          emittedRows: result.emittedRows,
          mergedRows: result.mergedRows,
          droppedRows: result.droppedRows,
          quarantinedRows: result.quarantinedRows,
          aborted: result.aborted,
          outputClassification: result.outputClassification,
          expectationReport: result.expectationReport,
          sampleEmitted: result.emitted.slice(0, input.sampleLimit).map(o => o.data),
          sampleQuarantined: result.quarantined.slice(0, input.sampleLimit),
        };
      }
    }

    let pipeline: PipelineDefinitionRecord;
    if (input.pipelineId) {
      pipeline = await this.get(access, model, input.pipelineId, client);
    } else {
      if (!input.definition) {
        throw new InvalidInput('Specify pipelineId, or inline definition (and targetDatasource for linear pipelines)');
      }
      const targetDs = input.targetDatasource ?? '';
      const scopeOwner = access.principal.owner;
      access.requireReadScope(scopeOwner);
      validatePipelineDefinition(model, input.definition, targetDs);
      authorizePipelineAccess(access, model, targetDs, input.definition, false);
      pipeline = {
        id: NIL_UUID,
        owner: scopeOwner,
        ontology: model.document.id,
        name: 'draft-preview',
        version: '0.0.0',
        definitionDigest: digest({ targetDatasource: targetDs, definition: input.definition }),
        definition: input.definition,
        targetDatasource: targetDs,
        createdBy: access.actorOwner,
        createdAt: new Date().toISOString(),
      };
    }

    const snapshotsByAlias = new Map<string, InputSnapshotRecord>();
    const loadedInputsByAlias = new Map<string, LoadedPipelineInput>();
    const rightRowsByAlias = new Map<string, Record<string, unknown>[]>();
    let primaryRows: WorkingRow[] = [];
    const classifications: (Classification | undefined)[] = [model.document.classification];

    for (const inputDecl of pipeline.definition.inputs) {
      if (inputDecl.kind === 'dataset') {
        const view = await this.readAllDatasetInputView(
          access,
          model,
          {
            datasetId: inputDecl.datasetId!,
            branch: inputDecl.branch,
            ...(input.datasetTransactions?.[inputDecl.alias]
              ? { asOfTransactionId: input.datasetTransactions[inputDecl.alias] }
              : {}),
          },
          client,
        );
        classifications.push(view.classification);
        const inputRefId = view.headTransactionId ?? NIL_UUID;
        const workingRows: WorkingRow[] = view.rows.map((data, idx) => ({
          inputSnapshotId: inputRefId,
          rowLocator: `dataset:${view.datasetId}@${view.branch}:row=${idx}`,
          rawRow: structuredClone(data),
          data: structuredClone(data),
        }));
        loadedInputsByAlias.set(inputDecl.alias, {
          alias: inputDecl.alias,
          kind: 'dataset',
          datasetView: view,
          rows: workingRows,
          classification: view.classification,
          sourceRefPrefix: view.headTransactionId
            ? `dataset:${view.datasetId}@${view.branch}:tx:${view.headTransactionId}`
            : `dataset:${view.datasetId}@${view.branch}`,
          schemaColumns: view.schema.columns.map(c => c.name),
          inputRefId,
        });
        if (inputDecl.alias === pipeline.definition.primaryInput) primaryRows = workingRows;
        else rightRowsByAlias.set(inputDecl.alias, view.rows.map(r => structuredClone(r)));
        continue;
      }

      const snapId = input.inputSnapshots?.[inputDecl.alias];
      const draftInput = input.draftInputs?.[inputDecl.alias];
      if (snapId) {
        const { snapshot, rows } = await this.snapshots.readAllRows(access, model, snapId, client);
        if (snapshot.connectionName !== inputDecl.connectionName) {
          throw new Conflict(
            `Snapshot ${snapId} belongs to connection "${snapshot.connectionName}", expected "${inputDecl.connectionName}"`,
          );
        }
        if (rows.length !== snapshot.rowCount) throw new Conflict('Input snapshot row count differs from its capture receipt');
        snapshotsByAlias.set(inputDecl.alias, snapshot);
        classifications.push(snapshot.classification);
        const workingRows: WorkingRow[] = rows.map(r => ({
          inputSnapshotId: snapshot.id,
          rowLocator: r.rowLocator,
          rawRow: structuredClone(r.data),
          data: r.data,
        }));
        loadedInputsByAlias.set(inputDecl.alias, {
          alias: inputDecl.alias,
          kind: 'connection',
          snapshot,
          rows: workingRows,
          classification: snapshot.classification,
          sourceRefPrefix: `snapshot:${snapshot.id}`,
          schemaColumns: snapshot.schema.columns.map(c => c.name),
          inputRefId: snapshot.id,
        });
        if (inputDecl.alias === pipeline.definition.primaryInput) primaryRows = workingRows;
        else rightRowsByAlias.set(inputDecl.alias, rows.map(r => r.data));
      } else if (draftInput) {
        if (draftInput.kind === 'connection' && draftInput.connectionName !== inputDecl.connectionName) {
          throw new InvalidInput(
            `Draft input connection "${draftInput.connectionName}" does not match declared input "${inputDecl.connectionName}"`,
          );
        }
        const loaded = draftInput.kind === 'staged_upload'
          ? await this.connections.readStagedUploadRows(access, model, {
              path: draftInput.path,
              delimiter: draftInput.delimiter,
              hasHeader: draftInput.hasHeader,
            })
          : await this.connections.readConnectionRows(access, model, draftInput.connectionName, undefined, client);
        classifications.push(loaded.classification);
        const workingRows: WorkingRow[] = loaded.rows.map(r => ({
          inputSnapshotId: NIL_UUID,
          rowLocator: r.rowLocator,
          rawRow: structuredClone(r.data),
          data: r.data,
        }));
        loadedInputsByAlias.set(inputDecl.alias, {
          alias: inputDecl.alias,
          kind: 'connection',
          rows: workingRows,
          classification: loaded.classification,
          sourceRefPrefix: `draft:${inputDecl.alias}`,
          schemaColumns: loaded.schema.columns.map(c => c.name),
          inputRefId: NIL_UUID,
        });
        if (inputDecl.alias === pipeline.definition.primaryInput) primaryRows = workingRows;
        else rightRowsByAlias.set(inputDecl.alias, loaded.rows.map(r => r.data));
      } else {
        throw new InvalidInput(`Missing input snapshot or draftInput for alias "${inputDecl.alias}"`);
      }
    }

    if (pipeline.definition.dag) {
      const dagRes = await this.evaluateDagPipeline(access, model, pipeline, loadedInputsByAlias, {
        client,
        isPreview: true,
      });
      const replacementFailure = snapshotsByAlias.size > 0
        ? replacementExpectation(pipeline.definition, input.mode, snapshotsByAlias, dagRes.outcomes)
        : undefined;
      if (replacementFailure) dagRes.expectationReport.push(replacementFailure);
      const emitted = dagRes.outcomes.filter(o => o.outcome === 'emitted');
      const merged = dagRes.outcomes.filter(o => o.outcome === 'merged');
      const dropped = dagRes.outcomes.filter(o => o.outcome === 'dropped');
      const quarantined = dagRes.outcomes.filter(o => o.outcome === 'quarantined');
      return {
        pipeline,
        inputRows: dagRes.totalInputRows,
        emittedRows: emitted.length > 0 ? emitted.length : dagRes.previewRows.length,
        mergedRows: merged.length,
        droppedRows: dropped.length,
        quarantinedRows: quarantined.length,
        aborted: dagRes.aborted || Boolean(replacementFailure),
        outputClassification: dagRes.outputClassification,
        expectationReport: dagRes.expectationReport,
        sampleEmitted: dagRes.previewRows.slice(0, input.sampleLimit),
        sampleQuarantined: quarantined.slice(0, input.sampleLimit).map(o => ({
          rowLocator: o.rowLocator,
          reasonCode: o.reasonCode ?? 'quarantined',
          reasonDetail: o.reasonDetail ?? '',
          rawRow: o.rawRow,
        })),
      };
    }

    const outputClassification = combineClassification(...classifications);
    access.requireDataClassification(outputClassification);
    const { outcomes, expectationReport, aborted } = await this.evaluatePipelineRows(
      access,
      model,
      pipeline,
      primaryRows,
      rightRowsByAlias,
      { outputClassification, client, isPreview: true },
    );
    const replacementFailure = snapshotsByAlias.size === pipeline.definition.inputs.length
      ? replacementExpectation(pipeline.definition, input.mode, snapshotsByAlias, outcomes)
      : undefined;
    if (replacementFailure) expectationReport.push(replacementFailure);
    const emitted = outcomes.filter(o => o.outcome === 'emitted');
    const merged = outcomes.filter(o => o.outcome === 'merged');
    const dropped = outcomes.filter(o => o.outcome === 'dropped');
    const quarantined = outcomes.filter(o => o.outcome === 'quarantined');
    return {
      pipeline,
      inputRows: primaryRows.length,
      emittedRows: emitted.length,
      mergedRows: merged.length,
      droppedRows: dropped.length,
      quarantinedRows: quarantined.length,
      aborted: aborted || Boolean(replacementFailure),
      outputClassification,
      expectationReport,
      sampleEmitted: emitted.slice(0, input.sampleLimit).map(o => o.emittedData!),
      sampleQuarantined: quarantined.slice(0, input.sampleLimit).map(o => ({
        rowLocator: o.rowLocator,
        reasonCode: o.reasonCode ?? 'quarantined',
        reasonDetail: o.reasonDetail ?? '',
        rawRow: o.rawRow,
      })),
    };
  }

  private async startBuild(
    access: Access,
    model: PublishedOntology,
    pipeline: PipelineDefinitionRecord,
    params: {
      buildId: string;
      mode: 'full' | 'incremental' | 'replay_quarantined';
      parentBuildId: string | null;
      inputSnapshotIds: string[];
      outputClassification: Classification;
      schedule?: ScheduledBuild;
      share?: InputSnapshotRecord;
    },
  ): Promise<PipelineBuildRecord | undefined> {
    const scopeOwner = access.principal.owner;
    const ownerOpts = { memberAccess: Boolean(access.principal.memberAccess), ontology: model.document.id };
    let waitingFor: string | undefined;
    // Leave time for the HTTP caller to receive the original receipt or conflict.
    const deadline = performance.now() + 19_000;
    for (;;) {
      const result = await this.db.withOwner(access.actorOwner, () =>
        this.db.transaction(async client => {
          if (params.share) {
            // Election only. Never keep the lock, transaction or a database connection
            // across a transform, heartbeat or follower wait.
            await this.db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))',
              [JSON.stringify(['pipeline-sync', this.db.schema, scopeOwner, model.document.id, pipeline.id])], client);
          }
          await failExpiredPipelineBuilds(this.db, client, access, model, pipeline);
          const decision = params.share && await sharedBuildDecision(
            this.db, client, access, model, pipeline, params.share, params.schedule ? 'schedule' : 'client',
          );
          const candidate = decision?.candidate;
          if (waitingFor && candidate?.id !== waitingFor)
            throw new Conflict('The in-flight scheduled build failed or was superseded');
          if (params.share && candidate) {
            await params.schedule?.lock(client);
            if (candidate.state === 'running') return { wait: String(candidate.id) };
            const build = mapBuildRow(candidate);
            await params.schedule?.finish(client, build, true);
            await confirmSharedCapture(this.db, client, access, model, pipeline, decision.scheduleId, params.share.id);
            const sourceSnapshotId = build.inputSnapshotIds[0]!;
            if (!params.schedule && sourceSnapshotId !== params.share.id) {
              build.reusedInput = {
                requestedSnapshotId: params.share.id, sourceSnapshotId,
                snapshotDigest: params.share.snapshotDigest, connectionId: params.share.connectionId,
              };
            }
            return { reused: build };
          }
          await this.db.query(
            `INSERT INTO ${this.db.schema}.pipeline_builds
              (id, owner, ontology, release, pipeline_id, input_snapshot_ids, parent_build_id, mode, state,
               input_rows, dropped_rows, merged_rows, quarantined_rows, emitted_rows, expectation_report,
               index_tx_ids, output_classification, started_by, finished_at, execution_lease_until, sync_schedule_id, started_at)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'running',0,0,0,0,0,'[]'::jsonb,'{}'::uuid[],$9,$10,NULL,
                     clock_timestamp()+interval '1 hour',$11,CASE WHEN $11::uuid IS NULL THEN now() ELSE clock_timestamp() END)`,
            [
              params.buildId, scopeOwner, model.document.id, model.release, pipeline.id, params.inputSnapshotIds,
              params.parentBuildId, params.mode, JSON.stringify(params.outputClassification), access.actorOwner,
              decision?.scheduleId ?? null,
            ],
            client,
          );
          // Fence inside the same transaction after INSERT so heartbeat renewal is not blocked
          // during INSERT triggers, while any lease expiry rolls back the running row cleanly.
          await params.schedule?.lock(client);
        }), ownerOpts);
      if (!result || result.reused) return result?.reused;

      // Poll only the chosen build, not the whole history. Re-elect under the
      // same scope and re-check permissions and receipts before returning it.
      waitingFor = result.wait;
      for (let delay = 25; ; delay = Math.min(500, delay * 2)) {
        if (performance.now() >= deadline) throw new Conflict('Scheduled build is still running');
        await new Promise(resolve => setTimeout(resolve, Math.min(delay, deadline - performance.now())));
        if (performance.now() >= deadline) throw new Conflict('Scheduled build is still running');
        const { rows: [leader] } = await this.db.withOwner(access.actorOwner, () => this.db.query(
          `SELECT state FROM ${this.db.schema}.pipeline_builds
           WHERE id=$1 AND owner=$2 AND ontology=$3 AND pipeline_id=$4 AND started_by=$5 AND release=$6`,
          [waitingFor, scopeOwner, model.document.id, pipeline.id, access.actorOwner, model.release],
        ), ownerOpts);
        if (leader?.state !== 'running') break;
      }
    }
  }

  private renewBuild(access: Access, model: PublishedOntology, buildId: string): () => Promise<void> {
    const scopeOwner = access.principal.owner;
    const ownerOpts = { memberAccess: Boolean(access.principal.memberAccess), ontology: model.document.id };
    // The UUID belongs to one execution only. A heartbeat must never wait on
    // persistence (which owns the row lock), or revive a lease after a pause.
    let renewing: Promise<void> | undefined;
    const timer = setInterval(() => {
      if (renewing) return renewing;
      renewing = this.db.withOwner(access.actorOwner, () => this.db.query(
        `WITH locked AS MATERIALIZED (
           SELECT id FROM ${this.db.schema}.pipeline_builds
           WHERE id=$1 AND owner=$2 AND ontology=$3 AND state='running' AND finished_at IS NULL
           FOR UPDATE SKIP LOCKED
         )
         UPDATE ${this.db.schema}.pipeline_builds b SET execution_lease_until=clock_timestamp()+interval '1 hour'
         FROM locked WHERE b.id=locked.id AND b.execution_lease_until > clock_timestamp()`,
        [buildId, scopeOwner, model.document.id],
      ), ownerOpts)
        .then(() => {}, () => { /* Persistence checks the database lease even if renewal is unavailable. */ })
        .finally(() => { renewing = undefined; });
      return renewing;
    }, 5 * 60_000);
    timer.unref();
    return async () => {
      clearInterval(timer);
      await renewing;
    };
  }

  private async finalizeFailedBuild(
    access: Access,
    model: PublishedOntology,
    buildId: string,
    error: unknown,
  ): Promise<void> {
    const scopeOwner = access.principal.owner;
    const isFenced = error instanceof Error && error.name === 'ScheduleFenced';
    const ownerOpts = { memberAccess: Boolean(access.principal.memberAccess), ontology: model.document.id };
    const transition = isFenced
      ? `DELETE FROM ${this.db.schema}.pipeline_builds`
      : `UPDATE ${this.db.schema}.pipeline_builds SET state='failed', finished_at=clock_timestamp(), execution_lease_until=NULL`;
    for (let attempt = 0; attempt < 2; attempt++) {
      try {
        await this.db.withOwner(access.actorOwner, () => this.db.query(
          `WITH locked AS MATERIALIZED (
             SELECT id, execution_lease_until FROM ${this.db.schema}.pipeline_builds
             WHERE id=$1 AND owner=$2 AND ontology=$3 AND state='running' AND finished_at IS NULL FOR UPDATE
           )
           ${transition} WHERE id IN (SELECT id FROM locked WHERE execution_lease_until > clock_timestamp())`,
          [buildId, scopeOwner, model.document.id],
        ), ownerOpts);
        return;
      } catch (writeError) {
        // Only repeat this idempotent transition, never execution. The original
        // error wins even if both writes fail or a COMMIT acknowledgement was lost.
        if (!isTransientError(writeError) &&
            !(writeError instanceof Error && writeError.message === 'Connection terminated unexpectedly')) return;
      }
    }
  }

  private async persistBuildAndEmit(
    access: Access,
    model: PublishedOntology,
    pipeline: PipelineDefinitionRecord,
    params: {
      buildId: string;
      mode: 'full' | 'incremental' | 'replay_quarantined';
      snapshotsByAlias: Map<string, InputSnapshotRecord>;
      loadedInputsByAlias?: Map<string, LoadedPipelineInput>;
      outputClassification: Classification;
      outcomes: PendingOutcome[];
      datasetCommits?: PendingDatasetCommit[];
      lineageEdges?: LineageEdgeSpec[];
      totalInputRows?: number;
      expectationReport: ExpectationResult[];
      aborted: boolean;
      observedAt: string;
      stream: string;
      resolutionNote?: string;
      schedule?: ScheduledBuild;
    },
  ): Promise<PipelineBuildRecord> {
    const scopeOwner = access.principal.owner;
    const buildId = params.buildId;
    const effectiveOutcomes: PendingOutcome[] = params.aborted
      ? params.outcomes.map(o =>
          o.outcome === 'emitted' || o.outcome === 'merged'
            ? {
                ...o,
                outcome: 'dropped',
                objectType: null,
                objectId: null,
                emittedData: undefined,
                detail: 'build_aborted_by_expectation',
              }
            : o,
        )
      : params.outcomes;
    const emitted = effectiveOutcomes.filter(o => o.outcome === 'emitted');
    const merged = effectiveOutcomes.filter(o => o.outcome === 'merged');
    const dropped = effectiveOutcomes.filter(o => o.outcome === 'dropped');
    const quarantined = effectiveOutcomes.filter(o => o.outcome === 'quarantined');
    const datasetCommits = params.aborted ? [] : (params.datasetCommits ?? []);
    const pureDatasetEmittedCount =
      emitted.length === 0 && datasetCommits.length > 0
        ? datasetCommits.reduce((acc, dc) => acc + dc.rows.length, 0)
        : emitted.length;
    const inputRows =
      params.totalInputRows !== undefined && effectiveOutcomes.length === 0
        ? params.totalInputRows
        : effectiveOutcomes.length;

    const targetDatasources = getPipelineTargetDatasources(pipeline.targetDatasource, pipeline.definition);
    const replaceTarget = targetDatasources.length === 1 ? targetDatasources[0]! : '';
    const replace =
      pipeline.definition.fullSyncBehavior === 'replace_datasource' &&
      params.mode === 'full' &&
      !params.aborted &&
      replaceTarget.length > 0;
    const state: PipelineBuildRecord['state'] = params.aborted ? 'aborted' : 'succeeded';
    const rawLineageEdges = params.aborted
      ? []
      : (params.lineageEdges ?? buildLineageGraph(model, pipeline, params.snapshotsByAlias, params.loadedInputsByAlias));

    if (datasetCommits.length > 0) {
      await this.datasets.ensureInitialized();
    }

    return this.db.withOwner(
      access.actorOwner,
      () =>
        this.db.transaction(async client => {
        // Recheck the database clock after any lock wait, before writing any
        // dataset, index, replay or lineage records. Recovery skips this lock.
        const lease = await this.db.query(
          `WITH locked AS MATERIALIZED (
             SELECT execution_lease_until FROM ${this.db.schema}.pipeline_builds
             WHERE id=$1 AND owner=$2 AND ontology=$3 AND pipeline_id=$4 AND state='running' AND finished_at IS NULL
             FOR UPDATE
           ) SELECT 1 FROM locked WHERE execution_lease_until > clock_timestamp()`,
          [buildId, scopeOwner, model.document.id, pipeline.id], client,
        );
        if (!lease.rowCount) throw new Conflict(`Pipeline build ${buildId} lost its execution lease`);

        // Lock source quarantined rows so concurrent replays cannot double-emit the same row
        const replayIds = effectiveOutcomes
          .map(o => o.sourceQuarantinedRowId)
          .filter((id): id is string => Boolean(id));
        if (replayIds.length > 0) {
          const locked = await this.db.query<{ id: string; state: string }>(
            `SELECT id, state FROM ${this.db.schema}.quarantined_rows WHERE id = ANY($1::uuid[]) AND owner=$2 FOR UPDATE`,
            [replayIds, scopeOwner],
            client,
          );
          if (locked.rows.length !== replayIds.length || locked.rows.some(r => r.state !== 'open')) {
            throw new Conflict('One or more quarantined rows were already resolved concurrently');
          }
        }

        // Commit intermediate/terminal Dataset outputs atomically inside this build transaction
        const datasetOutputs: PipelineDatasetOutputRecord[] = [];
        const datasetTxIdByNodeId = new Map<string, string>();
        for (const commit of datasetCommits) {
          const committed = await this.datasets.commitTransaction(
            access,
            model,
            {
              datasetId: commit.datasetId,
              branch: commit.branch,
              kind: commit.transactionKind,
              rows: commit.rows,
              ...(commit.primaryKey ? { primaryKey: commit.primaryKey } : {}),
              classification: commit.classification,
              observedAt: params.observedAt,
              ...(commit.allowSchemaDrift !== undefined ? { allowSchemaDrift: commit.allowSchemaDrift } : {}),
            },
            client,
          );
          datasetTxIdByNodeId.set(commit.nodeId, committed.id);
          datasetOutputs.push({
            nodeId: commit.nodeId,
            datasetId: commit.datasetId,
            branch: commit.branch,
            transactionId: committed.id,
            rowCount: committed.rowCount,
            classification: committed.classification,
          });
        }

        // Resolve pending dataset transaction placeholders in DAG lineage edges
        const resolveTxPlaceholders = (ref: string): string => {
          if (!ref.includes('__pending_ds_tx:')) return ref;
          let resolved = ref;
          for (const [nodeId, txId] of datasetTxIdByNodeId.entries()) {
            resolved = resolved.replaceAll(`__pending_ds_tx:${nodeId}__`, txId);
          }
          return resolved;
        };
        const lineageEdges = rawLineageEdges.map(edge => ({
          ...edge,
          sourceRef: resolveTxPlaceholders(edge.sourceRef),
          targetRef: resolveTxPlaceholders(edge.targetRef),
        }));

        const indexTxIds: string[] = [];
        const txByOutcomeIndex = new Map<PendingOutcome, string>();
        if (replace) {
          const submitted = await this.indexing.submitNext(access, model, {
            source: replaceTarget, stream: params.stream, mode: 'batch', observedAt: params.observedAt, rows: [],
          }, { client, replacement: { buildId, fingerprint: digest(emitted.map(row => row.emittedData)) } });
          indexTxIds.push(submitted.id);
          for (const row of emitted) txByOutcomeIndex.set(row, submitted.id);
        } else if (!params.aborted && emitted.length > 0) {
          // Group emitted rows by targetDatasource (supports single & multi-output DAGs)
          const emittedByDatasource = new Map<string, PendingOutcome[]>();
          for (const item of emitted) {
            const ds = item.targetDatasource ?? pipeline.targetDatasource;
            const list = emittedByDatasource.get(ds);
            if (list) list.push(item);
            else emittedByDatasource.set(ds, [item]);
          }
          const BULK_INDEX_CHUNK = 10_000;
          const STANDARD_INDEX_CHUNK = 1_000;
          for (const [dsName, dsItems] of emittedByDatasource.entries()) {
            const useBulkBatch = dsItems.length >= BULK_INDEX_CHUNK;
            const chunkSize = useBulkBatch ? BULK_INDEX_CHUNK : STANDARD_INDEX_CHUNK;
            for (let i = 0; i < dsItems.length; i += chunkSize) {
              const slice = dsItems.slice(i, i + chunkSize);
              const isLastSlice = i + chunkSize >= dsItems.length;
              const submitted = await this.indexing.submitNext(
                access,
                model,
                {
                  source: dsName,
                  stream: params.stream,
                  mode: 'batch',
                  observedAt: params.observedAt,
                  rows: slice.map(item => item.emittedData!),
                  deleted: [],
                  ...(pipeline.definition.upsertUniqueKey
                    ? {
                        upsertByUniqueKey: true,
                        uniqueKeyName: pipeline.definition.upsertUniqueKey,
                        onUnchanged: pipeline.definition.onUnchanged ?? 'noop',
                      }
                    : {}),
                },
                {
                  client,
                  provenance: `pipeline_build:${buildId}`,
                  pipelineChunk: true,
                  bulkBatch: useBulkBatch,
                  suppressNotify: useBulkBatch && !isLastSlice,
                },
              );
              indexTxIds.push(submitted.id);
              for (const item of slice) txByOutcomeIndex.set(item, submitted.id);
            }
          }
        }

        const classificationJson = JSON.stringify(params.outputClassification);
        const buildRow = (await this.db.query(
          `WITH updated AS (
             UPDATE ${this.db.schema}.pipeline_builds
             SET state=$4,
                 input_rows=$5,
                 dropped_rows=$6,
                 merged_rows=$7,
                 quarantined_rows=$8,
                 emitted_rows=$9,
                 expectation_report=$10,
                 index_tx_ids=$11,
                 output_classification=$12,
                 finished_at=clock_timestamp(), execution_lease_until=NULL
             WHERE id=$1 AND owner=$2 AND ontology=$3 AND state='running' AND execution_lease_until > clock_timestamp()
             RETURNING *
           ) SELECT b.*, ${captureTimeSql(this.db.schema)} AS captured_at FROM updated b`,
          [
            buildId,
            scopeOwner,
            model.document.id,
            state,
            inputRows,
            dropped.length,
            merged.length,
            quarantined.length,
            pureDatasetEmittedCount,
            JSON.stringify(params.expectationReport),
            indexTxIds,
            classificationJson,
          ],
          client,
        )).rows[0];
        if (!buildRow) {
          throw new Conflict(`Pipeline build ${buildId} lost its execution lease`);
        }

        if (buildRow.sync_schedule_id && indexTxIds.length) {
          await requireOpenSyncStream(this.db, client, pipeline, true);
        }

        let outcomeValues: (string | number | null)[] = [];
        let quarantineValues: (string | null)[] = [];
        let outcomeBytes = 0;
        let quarantineBytes = 0;
        const flushOutcomes = async () => {
          if (outcomeValues.length === 0) return;
          const count = outcomeValues.length / OUTCOME_FIELD_COUNT;
          if (quarantineValues.length) {
            await this.db.query(
              `INSERT INTO ${this.db.schema}.quarantined_rows
                (id, build_id, owner, tenant_id, ontology, source_kind, source_id, datasource, object_type, row_key, input_snapshot_id, row_locator, raw_row, reason_code, reason_detail, classification, state, attempt_count, first_seen_at, last_seen_at)
               VALUES ${QUARANTINE_TUPLES.slice(0, count).join(',')}`,
              quarantineValues,
              client,
            );
            quarantineValues = [];
            quarantineBytes = 0;
          }
          await this.db.query(
            `INSERT INTO ${this.db.schema}.pipeline_row_outcomes
              (id, build_id, owner, ontology, input_snapshot_id, row_locator, outcome, object_type, object_id, index_tx_id, quarantined_row_id, entity_binding_revision, detail, index_payload)
             VALUES ${OUTCOME_TUPLES.slice(0, count).join(',')}`,
            outcomeValues,
            client,
          );
          outcomeValues = [];
          outcomeBytes = 0;
        };
        for (const item of effectiveOutcomes) {
          // Only consecutive fresh quarantines share a batch. Replay receipts must
          // land before resolving their source and before processing the next row.
          const replay = Boolean(item.sourceQuarantinedRowId);
          const quarantine = item.outcome === 'quarantined';
          if (replay || (outcomeValues.length && quarantine !== (quarantineValues.length > 0))) await flushOutcomes();
          let quarantinedRowId: string | null = null;
          let quarantineRow: (string | null)[] | undefined;
          if (quarantine) {
            quarantinedRowId = randomUUID();
            const targetDs = item.targetDatasource ?? (pipeline.targetDatasource || 'dataset');
            const targetObjType = item.objectType ?? (model.sources.get(targetDs)?.objectType ?? null);
            quarantineRow = [
              quarantinedRowId,
              buildId,
              scopeOwner,
              scopeOwner,
              model.document.id,
              buildId,
              targetDs,
              targetObjType,
              item.objectId ?? item.rowLocator,
              item.inputSnapshotId,
              item.rowLocator,
              JSON.stringify(item.rawRow),
              item.reasonCode ?? 'quarantined',
              item.reasonDetail ?? 'Row quarantined during pipeline build',
              classificationJson,
            ];
          }

          const values = [
            randomUUID(),
            buildId,
            scopeOwner,
            model.document.id,
            item.inputSnapshotId,
            item.rowLocator,
            item.outcome,
            item.objectType,
            item.objectId,
            txByOutcomeIndex.get(item) ?? null,
            quarantinedRowId,
            item.entityBindingRevision ?? null,
            item.detail ?? item.reasonDetail ?? null,
            replace && item.emittedData ? JSON.stringify(item.emittedData) : null,
          ];
          // Bound each statement independently and keep oversized pairs on their own.
          const bytes = outcomeBindBytes(values);
          const rawBytes = quarantineRow ? outcomeBindBytes(quarantineRow) : 0;
          if (outcomeBytes + bytes > OUTCOME_BATCH_BYTES || quarantineBytes + rawBytes > OUTCOME_BATCH_BYTES) {
            await flushOutcomes();
          }
          if (quarantineRow) quarantineValues.push(...quarantineRow);
          quarantineBytes += rawBytes;
          outcomeValues.push(...values);
          outcomeBytes += bytes;
          if (replay || quarantineBytes >= OUTCOME_BATCH_BYTES || outcomeBytes >= OUTCOME_BATCH_BYTES ||
              outcomeValues.length >= OUTCOME_BATCH_ROWS * OUTCOME_FIELD_COUNT) {
            await flushOutcomes();
          }

          // Update source quarantined row atomically: mark replayed on success, supersede on failed replay,
          // or dismiss when filtered/dropped during replay so no resolved row remains stuck open.
          if (!params.aborted && item.sourceQuarantinedRowId) {
            if (item.outcome === 'emitted' || item.outcome === 'merged') {
              await this.db.query(
                `UPDATE ${this.db.schema}.quarantined_rows
                 SET state='replayed', replayed_build_id=$2, resolution_note=$3, resolved_at=now(), resolved_by=$5, last_seen_at=now()
                 WHERE id=$1 AND owner=$4 AND state='open'`,
                [item.sourceQuarantinedRowId, buildId, params.resolutionNote ?? null, scopeOwner, access.actorOwner],
                client,
              );
            } else if (item.outcome === 'quarantined' && quarantinedRowId) {
              await this.db.query(
                `UPDATE ${this.db.schema}.quarantined_rows
                 SET state='dismissed', replayed_build_id=$2, resolution_note=$3, resolved_at=now(), resolved_by=$5, last_seen_at=now()
                 WHERE id=$1 AND owner=$4 AND state='open'`,
                [item.sourceQuarantinedRowId, buildId, `superseded_by:${quarantinedRowId}`, scopeOwner, access.actorOwner],
                client,
              );
            } else if (item.outcome === 'dropped') {
              const note = params.resolutionNote
                ? `${params.resolutionNote} (dropped during replay: ${item.detail ?? 'filtered'})`
                : `dropped_during_replay:${item.detail ?? 'filtered'}`;
              await this.db.query(
                `UPDATE ${this.db.schema}.quarantined_rows
                 SET state='dismissed', replayed_build_id=$2, resolution_note=$3, resolved_at=now(), resolved_by=$5, last_seen_at=now()
                 WHERE id=$1 AND owner=$4 AND state='open'`,
                [item.sourceQuarantinedRowId, buildId, note, scopeOwner, access.actorOwner],
                client,
              );
            }
          }
        }

        await flushOutcomes();

        if (!params.aborted) {
          for (const edge of lineageEdges) {
            await this.db.query(
              `INSERT INTO ${this.db.schema}.lineage_edges
                (id, owner, ontology, build_id, source_kind, source_ref, target_kind, target_ref, transform_version)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
              [
                randomUUID(),
                scopeOwner,
                model.document.id,
                buildId,
                edge.sourceKind,
                edge.sourceRef,
                edge.targetKind,
                edge.targetRef,
                `${pipeline.name}@${pipeline.version}`,
              ],
              client,
            );
          }
        }

        // All original index transactions are still pending inside the enqueue transaction.
        const build: PipelineBuildRecord = {
          ...mapBuildRow({ ...buildRow, known: indexTxIds.length, applied: 0, canceled: 0 }),
          ...(datasetOutputs.length > 0 ? { datasetOutputs } : {}),
        };
        // Let the heartbeat renew independently during potentially long persistence.
        // Fence under the schedule lock just before finishing. Losing the claim rolls
        // back the pending build, outcomes and index submissions together.
        await params.schedule?.lock(client);
        await params.schedule?.finish(client, build);
        if (buildRow.sync_schedule_id && build.state === 'succeeded') {
          await confirmSharedCapture(this.db, client, access, model, pipeline, buildRow.sync_schedule_id, build.inputSnapshotIds[0]!, true);
        }
        return build;
      }),
      { memberAccess: Boolean(access.principal.memberAccess), ontology: model.document.id },
    );
  }

  async run(access: Access, model: PublishedOntology, raw: unknown, schedule?: ScheduledBuild): Promise<PipelineBuildRecord> {
    const input = runPipelineSchema.parse(raw);
    if (model.scenario) throw new Conflict('Pipeline builds require a live publication');
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    const pipeline = await this.get(access, model, input.pipelineId);
    validatePipelineDefinition(model, pipeline.definition, pipeline.targetDatasource);
    authorizePipelineAccess(access, model, pipeline.targetDatasource, pipeline.definition, true);

    if (input.reuseScheduledBuild && (!canShareFullBuild(pipeline, input.mode) ||
        Object.keys(input.inputSnapshots).length !== 1 ||
        Object.keys(input).some(key => !['pipelineId', 'mode', 'inputSnapshots', 'reuseScheduledBuild'].includes(key)
          && !(schedule && key === 'observedAt')))) {
      throw new InvalidInput('Scheduled reuse requires a single full CSV upsert without overrides');
    }

    const {
      snapshotsByAlias,
      loadedInputsByAlias,
      primaryRows,
      rightRowsByAlias,
      outputClassification,
      stepsPushedDownToDataFusion,
      originalPrimaryInputRows,
      precomputedDagSinks,
    } = await this.loadPipelineInputs(access, model, pipeline, input.inputSnapshots, input.datasetTransactions, undefined, {
      executionEngine: input.executionEngine,
      isPreview: false,
    });

    if (!pipeline.definition.dag) {
      this.checkTargetClassificationPreservation(model, pipeline, outputClassification);
    }

    const inputSnapshotIds = [...snapshotsByAlias.values()].map(s => s.id);
    const buildId = randomUUID();
    const reused = await this.startBuild(access, model, pipeline, {
      buildId,
      mode: input.mode,
      parentBuildId: null,
      inputSnapshotIds,
      outputClassification,
      schedule,
      share: input.reuseScheduledBuild ? snapshotsByAlias.get(pipeline.definition.inputs[0]!.alias) : undefined,
    });
    if (reused) return reused;
    const stopRenewal = this.renewBuild(access, model, buildId);

    try {
      if (pipeline.definition.dag) {
        const dagRes = await this.evaluateDagPipeline(access, model, pipeline, loadedInputsByAlias, {
          precomputedDagSinks,
        });
        const replacementFailure = replacementExpectation(pipeline.definition, input.mode, snapshotsByAlias, dagRes.outcomes);
        if (replacementFailure) dagRes.expectationReport.push(replacementFailure);
        const dagReplace = pipeline.definition.fullSyncBehavior === 'replace_datasource' && input.mode === 'full';
        const primarySnap = pipeline.definition.primaryInput
          ? snapshotsByAlias.get(pipeline.definition.primaryInput)
          : snapshotsByAlias.values().next().value;
        const observedAt = dagReplace && primarySnap
          ? primarySnap.observedAt
          : input.observedAt ?? new Date().toISOString();
        const stream = input.stream ?? `pipeline:${pipeline.name}`;
        return await this.persistBuildAndEmit(access, model, pipeline, {
          buildId,
          mode: input.mode,
          schedule,
          snapshotsByAlias,
          loadedInputsByAlias,
          outputClassification: dagRes.outputClassification,
          outcomes: dagRes.outcomes,
          datasetCommits: dagRes.datasetCommits,
          lineageEdges: dagRes.lineageEdges,
          totalInputRows: dagRes.totalInputRows,
          expectationReport: dagRes.expectationReport,
          aborted: dagRes.aborted || Boolean(replacementFailure),
          observedAt,
          stream,
        });
      }

      const { outcomes, expectationReport, aborted } = await this.evaluatePipelineRows(
        access,
        model,
        pipeline,
        primaryRows,
        rightRowsByAlias,
        { outputClassification, skipTransformSteps: stepsPushedDownToDataFusion, originalPrimaryInputRows },
      );

      const replace = pipeline.definition.fullSyncBehavior === 'replace_datasource' && input.mode === 'full';
      const replacementFailure = replacementExpectation(pipeline.definition, input.mode, snapshotsByAlias, outcomes);
      if (replacementFailure) expectationReport.push(replacementFailure);
      const primarySnap = pipeline.definition.primaryInput
        ? snapshotsByAlias.get(pipeline.definition.primaryInput)
        : undefined;
      const observedAt = replace && primarySnap
        ? primarySnap.observedAt
        : input.observedAt ?? new Date().toISOString();
      const stream = input.stream ?? `pipeline:${pipeline.name}`;
      return await this.persistBuildAndEmit(access, model, pipeline, {
        buildId,
        mode: input.mode,
        schedule,
        snapshotsByAlias,
        loadedInputsByAlias,
        outputClassification,
        outcomes,
        expectationReport,
        aborted: aborted || Boolean(replacementFailure),
        observedAt,
        stream,
      });
    } catch (error) {
      await this.finalizeFailedBuild(access, model, buildId, error);
      throw error;
    } finally {
      await stopRenewal();
    }
  }

  async getBuild(access: Access, model: PublishedOntology, buildId: string, client?: Sql): Promise<PipelineBuildRecord> {
    const id = z.uuid().parse(buildId);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    const row = await this.db.withOwner(access.actorOwner, async () => {
      const res = await this.db.query(
        `SELECT b.*, p.target_datasource, p.definition AS pipeline_definition, ${captureTimeSql(this.db.schema)} AS captured_at, ix.*
         FROM ${this.db.schema}.pipeline_builds b
         JOIN ${this.db.schema}.pipeline_definitions p ON p.id = b.pipeline_id
         ${indexCountsSql(this.db.schema)}
         WHERE b.id=$1 AND b.owner=$2 AND b.ontology=$3`,
        [id, scopeOwner, model.document.id],
        client,
      );
      return res.rows[0];
    });
    if (!row) throw new NotFound('Pipeline build not found');
    const defParsed = pipelineDefinitionBodySchema.safeParse(row.pipeline_definition);
    authorizePipelineAccess(access, model, String(row.target_datasource), defParsed.success ? defParsed.data : undefined, false);
    const record = mapBuildRow(row, canRetryBuild(access, model, row));
    access.requireDataClassification(record.outputClassification);
    return record;
  }

  async listBuilds(
    access: Access,
    model: PublishedOntology,
    filter: { pipelineId?: string; limit?: number } = {},
    client?: Sql,
  ): Promise<PipelineBuildRecord[]> {
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    const limit = Math.min(200, Math.max(1, filter.limit ?? 50));
    const params: unknown[] = [scopeOwner, model.document.id];
    let sql = `SELECT b.*, p.target_datasource, p.definition AS pipeline_definition, ${captureTimeSql(this.db.schema)} AS captured_at, ix.*
      FROM ${this.db.schema}.pipeline_builds b
      JOIN ${this.db.schema}.pipeline_definitions p ON p.id = b.pipeline_id
      ${indexCountsSql(this.db.schema)}
      WHERE b.owner=$1 AND b.ontology=$2`;
    if (filter.pipelineId) {
      params.push(z.uuid().parse(filter.pipelineId));
      sql += ` AND b.pipeline_id=$${params.length}`;
    }
    params.push(limit);
    sql += ` ORDER BY b.started_at DESC LIMIT $${params.length}`;
    const rows = await this.db.withOwner(access.actorOwner, async () => (await this.db.query(sql, params, client)).rows);
    const visible: PipelineBuildRecord[] = [];
    for (const row of rows) {
      try {
        const defParsed = pipelineDefinitionBodySchema.safeParse(row.pipeline_definition);
        authorizePipelineAccess(access, model, String(row.target_datasource), defParsed.success ? defParsed.data : undefined, false);
        const record = mapBuildRow(row, canRetryBuild(access, model, row));
        access.requireDataClassification(record.outputClassification);
        visible.push(record);
      } catch {
        // Omit builds the caller lacks datasource or classification clearance to inspect
      }
    }
    return visible;
  }

  async listRowOutcomes(access: Access, model: PublishedOntology, buildId: string, client?: Sql): Promise<RowOutcomeRecord[]> {
    const build = await this.getBuild(access, model, buildId, client);
    const rows = await this.db.withOwner(access.actorOwner, async () => {
      const res = await this.db.query(
        `SELECT * FROM ${this.db.schema}.pipeline_row_outcomes WHERE build_id=$1 AND owner=$2 ORDER BY created_at, row_locator`,
        [build.id, build.owner],
        client,
      );
      return res.rows;
    });
    return rows.map(row => ({
      id: String(row.id),
      buildId: String(row.build_id),
      inputSnapshotId: String(row.input_snapshot_id),
      rowLocator: String(row.row_locator),
      outcome: row.outcome as RowOutcomeRecord['outcome'],
      objectType: row.object_type ? String(row.object_type) : null,
      objectId: row.object_id ? String(row.object_id) : null,
      indexTxId: row.index_tx_id ? String(row.index_tx_id) : null,
      quarantinedRowId: row.quarantined_row_id ? String(row.quarantined_row_id) : null,
      entityBindingRevision: row.entity_binding_revision !== null && row.entity_binding_revision !== undefined ? Number(row.entity_binding_revision) : null,
      detail: row.detail ? String(row.detail) : null,
      createdAt: new Date(String(row.created_at)).toISOString(),
    }));
  }

  async listQuarantined(
    access: Access,
    model: PublishedOntology,
    buildId: string,
    state?: 'open' | 'replayed' | 'dismissed',
    client?: Sql,
  ): Promise<QuarantinedRowRecord[]> {
    const build = await this.getBuild(access, model, buildId, client);
    const rows = await this.db.withOwner(access.actorOwner, async () => {
      const params: unknown[] = [build.id, build.owner];
      let sql = `SELECT * FROM ${this.db.schema}.quarantined_rows WHERE build_id=$1 AND owner=$2`;
      if (state) {
        params.push(state);
        sql += ` AND state=$${params.length}`;
      }
      sql += ' ORDER BY created_at, row_locator';
      return (await this.db.query(sql, params, client)).rows;
    });
    const visible: QuarantinedRowRecord[] = [];
    for (const row of rows) {
      const rec = mapQuarantinedRow(row);
      if (rec.datasource === 'dataset' && !model.sources.has('dataset')) {
        access.require(model.document.id, 'view_definition', model.document.id);
      } else {
        authorizeDatasource(access, model, rec.datasource, false);
      }
      access.requireDataClassification(combineClassification(model.document.classification, rec.classification));
      visible.push(rec);
    }
    return visible;
  }

  async replayQuarantined(access: Access, model: PublishedOntology, raw: unknown): Promise<PipelineBuildRecord> {
    const input = replayQuarantinedSchema.parse(raw);
    if (model.scenario) throw new Conflict('Replaying quarantined rows requires a live publication');
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);

    const qRows = await this.db.withOwner(access.actorOwner, async () => {
      const res = await this.db.query(
        `SELECT * FROM ${this.db.schema}.quarantined_rows WHERE id = ANY($1::uuid[]) AND owner=$2 AND ontology=$3 ORDER BY created_at, row_locator`,
        [input.quarantinedRowIds, scopeOwner, model.document.id],
      );
      return res.rows.map(mapQuarantinedRow);
    });
    if (qRows.length !== input.quarantinedRowIds.length) {
      throw new NotFound('One or more quarantined rows were not found');
    }
    for (const qRow of qRows) {
      if (qRow.state !== 'open') {
        throw new Conflict(`Quarantined row ${qRow.id} is already ${qRow.state}`);
      }
      if (qRow.datasource === 'dataset' && !model.sources.has('dataset')) {
        throw new InvalidInput('Quarantined rows from dataset-only DAG builds cannot be replayed via datasource replayQuarantined');
      }
      authorizeDatasource(access, model, qRow.datasource, true);
      access.requireDataClassification(qRow.classification);
    }

    const parentBuildIds = new Set(qRows.map(r => r.buildId));
    if (parentBuildIds.size !== 1) {
      throw new InvalidInput('All replayed quarantined rows must belong to the same parent build');
    }
    const parentBuildId = [...parentBuildIds][0]!;
    const parentBuild = await this.getBuild(access, model, parentBuildId);
    const pipeline = await this.get(access, model, input.pipelineId ?? parentBuild.pipelineId);
    if (pipeline.definition.dag) {
      throw new InvalidInput('replayQuarantined is only supported for linear ontology pipelines (not multi-stage DAG pipelines)');
    }
    for (const qRow of qRows) {
      if (qRow.datasource !== pipeline.targetDatasource) {
        throw new InvalidInput(
          `Cannot replay quarantined row ${qRow.id} from datasource "${qRow.datasource}" into pipeline "${pipeline.name}@${pipeline.version}" targeting datasource "${pipeline.targetDatasource}"`,
        );
      }
    }
    authorizeDatasource(access, model, pipeline.targetDatasource, true);

    // Load secondary join snapshots if the pipeline has any, from the parent build's snapshots
    const snapshotsByAlias = new Map<string, InputSnapshotRecord>();
    const rightRowsByAlias = new Map<string, Record<string, unknown>[]>();
    const classifications: (Classification | undefined)[] = [
      model.document.classification,
      parentBuild.outputClassification,
      ...qRows.map(r => r.classification),
    ];

    for (const snapId of parentBuild.inputSnapshotIds) {
      const snap = await this.snapshots.get(access, model, snapId);
      const decl = pipeline.definition.inputs.find(i => i.connectionName === snap.connectionName);
      if (decl && !snapshotsByAlias.has(decl.alias)) {
        snapshotsByAlias.set(decl.alias, snap);
        classifications.push(snap.classification);
        if (decl.alias !== pipeline.definition.primaryInput) {
          const loaded = await this.snapshots.readAllRows(access, model, snap.id);
          rightRowsByAlias.set(decl.alias, loaded.rows.map(r => r.data));
        }
      }
    }

    const outputClassification = combineClassification(...classifications);
    access.requireDataClassification(outputClassification);
    this.checkTargetClassificationPreservation(model, pipeline, outputClassification);

    // Preserve unresolved ambiguity across partial replays by inspecting sibling open ambiguous rows in the parent build
    // (evaluating pre-entityResolution normalize/map_fields/join transforms so renamed fields are tracked accurately).
    const ambField = pipeline.definition.entityResolution?.quarantineAmbiguousOnField;
    const parentAmbiguousValues = new Set<string>();
    if (ambField) {
      const siblingAmb = await this.db.withOwner(access.actorOwner, async () => {
        const res = await this.db.query<{ raw_row: Record<string, unknown>; reason_detail: string }>(
          `SELECT raw_row, reason_detail FROM ${this.db.schema}.quarantined_rows
           WHERE build_id=$1 AND owner=$2 AND ontology=$3 AND state='open' AND reason_code='ambiguous_entity_identity' AND NOT (id = ANY($4::uuid[]))`,
          [parentBuildId, scopeOwner, model.document.id, input.quarantinedRowIds],
        );
        return res.rows;
      });
      for (const sRow of siblingAmb) {
        const norm = extractPostTransformAmbiguityValue(
          pipeline.definition.steps,
          rightRowsByAlias,
          sRow.raw_row,
          ambField,
          sRow.reason_detail,
        );
        if (norm) parentAmbiguousValues.add(norm);
      }
    }

    const workingRows: WorkingRow[] = qRows.map(qRow => {
      const patched = { ...qRow.rawRow, ...(input.patches[qRow.id] ?? {}) };
      const originalAmbiguityValue = ambField
        ? extractPostTransformAmbiguityValue(
            pipeline.definition.steps,
            rightRowsByAlias,
            qRow.rawRow,
            ambField,
            qRow.reasonDetail,
          )
        : undefined;
      return {
        inputSnapshotId: qRow.inputSnapshotId,
        rowLocator: qRow.rowLocator,
        rawRow: patched,
        data: structuredClone(patched),
        sourceQuarantinedRowId: qRow.id,
        originalReasonCode: qRow.reasonCode,
        originalAmbiguityValue,
      };
    });

    // For replay, skip build-level minRows check on partial batches (keep row-level expectations & maxQuarantineRatio)
    const replayPipeline: PipelineDefinitionRecord = {
      ...pipeline,
      definition: {
        ...pipeline.definition,
        expectations: pipeline.definition.expectations.filter(e => e.kind !== 'row_count_bounds'),
      },
    };
    const replaySnapshotIds = [...new Set([
      ...qRows.map(r => r.inputSnapshotId),
      ...[...snapshotsByAlias.values()].map(s => s.id),
    ])];
    const buildId = randomUUID();
    await this.startBuild(access, model, pipeline, {
      buildId,
      mode: 'replay_quarantined',
      parentBuildId,
      inputSnapshotIds: replaySnapshotIds,
      outputClassification,
    });
    const stopRenewal = this.renewBuild(access, model, buildId);

    try {
      const { outcomes, expectationReport, aborted } = await this.evaluatePipelineRows(
        access,
        model,
        replayPipeline,
        workingRows,
        rightRowsByAlias,
        { outputClassification, parentAmbiguousValues },
      );

      const observedAt = input.observedAt ?? new Date().toISOString();
      return await this.persistBuildAndEmit(access, model, pipeline, {
        buildId,
        mode: 'replay_quarantined',
        snapshotsByAlias,
        outputClassification,
        outcomes,
        expectationReport,
        aborted,
        observedAt,
        stream: `pipeline:${pipeline.name}`,
        resolutionNote: input.resolutionNote,
      });
    } catch (error) {
      await this.finalizeFailedBuild(access, model, buildId, error);
      throw error;
    } finally {
      await stopRenewal();
    }
  }
}

export class Lineage {
  constructor(private readonly db: Database) {}

  async traceObject(
    access: Access,
    model: PublishedOntology,
    rawRef: ObjectRef,
    client?: Sql,
  ): Promise<{
    ref: ObjectRef;
    records: {
      buildId: string;
      pipelineId: string;
      pipelineName: string;
      transformVersion: string;
      mode: string;
      inputSnapshotId: string;
      rowLocator: string;
      outcome: string;
      indexTxId: string | null;
      entityBindingRevision: number | null;
      detail: string | null;
      createdAt: string;
    }[];
    edges: LineageEdgeRecord[];
  }> {
    const ref = objectRefSchema.parse(rawRef);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.read(model, ref.type);
    model.object(ref.type);
    try {
      await this.db.withOwner(access.actorOwner, () => new Objects(this.db, model, access, client).readStored(ref));
    } catch (error) {
      if (!(error instanceof NotFound)) throw error;
      access.readMetadata(model, ref.type);
      if (access.hasObjectPolicy(model, ref.type) || processLogTarget(model, ref.type)) {
        return { ref, records: [], edges: [] };
      }
    }

    const outcomeRows = await this.db.withOwner(access.actorOwner, async () => {
      const res = await this.db.query(
        `SELECT o.*, b.pipeline_id, b.mode, b.output_classification, p.name AS pipeline_name, p.version AS pipeline_version, p.target_datasource, p.definition AS pipeline_definition
         FROM ${this.db.schema}.pipeline_row_outcomes o
         JOIN ${this.db.schema}.pipeline_builds b ON b.id = o.build_id
         JOIN ${this.db.schema}.pipeline_definitions p ON p.id = b.pipeline_id
         WHERE o.owner=$1 AND o.ontology=$2 AND o.object_type=$3 AND o.object_id=$4 AND b.state='succeeded'
         ORDER BY o.created_at DESC`,
        [scopeOwner, model.document.id, ref.type, ref.id],
        client,
      );
      return res.rows;
    });

    const records = [];
    const buildIds = new Set<string>();
    for (const row of outcomeRows) {
      const cls = classificationSchema.parse(row.output_classification);
      try {
        const defParsed = pipelineDefinitionBodySchema.safeParse(row.pipeline_definition);
        authorizePipelineAccess(access, model, String(row.target_datasource), defParsed.success ? defParsed.data : undefined, false);
        access.requireDataClassification(cls);
      } catch {
        continue;
      }
      buildIds.add(String(row.build_id));
      records.push({
        buildId: String(row.build_id),
        pipelineId: String(row.pipeline_id),
        pipelineName: String(row.pipeline_name),
        transformVersion: `${row.pipeline_name}@${row.pipeline_version}`,
        mode: String(row.mode),
        inputSnapshotId: String(row.input_snapshot_id),
        rowLocator: String(row.row_locator),
        outcome: String(row.outcome),
        indexTxId: row.index_tx_id ? String(row.index_tx_id) : null,
        entityBindingRevision: row.entity_binding_revision !== null && row.entity_binding_revision !== undefined ? Number(row.entity_binding_revision) : null,
        detail: row.detail ? String(row.detail) : null,
        createdAt: new Date(String(row.created_at)).toISOString(),
      });
    }

    const edges: LineageEdgeRecord[] = [];
    if (buildIds.size > 0) {
      const edgeRows = await this.db.withOwner(access.actorOwner, async () => {
        const res = await this.db.query(
          `SELECT * FROM ${this.db.schema}.lineage_edges WHERE owner=$1 AND ontology=$2 AND build_id = ANY($3::uuid[]) ORDER BY created_at`,
          [scopeOwner, model.document.id, [...buildIds]],
          client,
        );
        return res.rows;
      });
      for (const row of edgeRows) {
        edges.push({
          id: String(row.id),
          buildId: String(row.build_id),
          sourceKind: row.source_kind as LineageEdgeRecord['sourceKind'],
          sourceRef: String(row.source_ref),
          targetKind: row.target_kind as LineageEdgeRecord['targetKind'],
          targetRef: String(row.target_ref),
          transformVersion: String(row.transform_version),
        });
      }
    }

    return { ref, records, edges };
  }

  async traceProperty(
    access: Access,
    model: PublishedOntology,
    objectType: string,
    property: string,
    client?: Sql,
  ): Promise<{
    target: string;
    edges: LineageEdgeRecord[];
    inputFields: string[];
  }> {
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.readMetadata(model, objectType);
    if (!access.property(model, objectType, property)) {
      throw new PermissionDenied('Permission required: view_property');
    }
    access.useModelData(model.objects.get(objectType)?.properties[property]?.classification);
    const targetRef = `object:${objectType}:prop:${property}`;

    const allEdges = await this.db.withOwner(
      access.actorOwner,
      async () => {
        const res = await this.db.query(
          `SELECT e.*, b.output_classification, p.target_datasource, p.definition AS pipeline_definition
           FROM ${this.db.schema}.lineage_edges e
           JOIN ${this.db.schema}.pipeline_builds b ON b.id = e.build_id
           JOIN ${this.db.schema}.pipeline_definitions p ON p.id = b.pipeline_id
           WHERE e.owner=$1 AND e.ontology=$2 AND b.state='succeeded'
           ORDER BY e.created_at DESC`,
          [scopeOwner, model.document.id],
          client,
        );
        return res.rows;
      },
      { memberAccess: Boolean(access.principal.memberAccess), ontology: model.document.id },
    );

    const authorized: LineageEdgeRecord[] = [];
    for (const row of allEdges) {
      try {
        const defParsed = pipelineDefinitionBodySchema.safeParse(row.pipeline_definition);
        authorizePipelineAccess(access, model, String(row.target_datasource), defParsed.success ? defParsed.data : undefined, false);
        access.requireDataClassification(classificationSchema.parse(row.output_classification));
      } catch {
        continue;
      }
      authorized.push({
        id: String(row.id),
        buildId: String(row.build_id),
        sourceKind: row.source_kind as LineageEdgeRecord['sourceKind'],
        sourceRef: String(row.source_ref),
        targetKind: row.target_kind as LineageEdgeRecord['targetKind'],
        targetRef: String(row.target_ref),
        transformVersion: String(row.transform_version),
      });
    }

    // Walk backward from targetRef scoped per buildId, AND bridge across builds on matching dataset output refs!
    const frontierByBuild = new Map<string, Set<string>>();
    const crossBuildDatasetRefs = new Set<string>();
    for (const edge of authorized) {
      if (edge.targetRef === targetRef) {
        const set = frontierByBuild.get(edge.buildId) ?? new Set<string>();
        set.add(targetRef);
        frontierByBuild.set(edge.buildId, set);
      }
    }
    const visitedEdges = new Map<string, LineageEdgeRecord>();
    let changed = true;
    while (changed) {
      changed = false;
      for (const edge of authorized) {
        let frontier = frontierByBuild.get(edge.buildId);
        if (crossBuildDatasetRefs.has(edge.targetRef)) {
          if (!frontier) {
            frontier = new Set<string>();
            frontierByBuild.set(edge.buildId, frontier);
          }
          frontier.add(edge.targetRef);
        }
        if (frontier && frontier.has(edge.targetRef) && !visitedEdges.has(edge.id)) {
          visitedEdges.set(edge.id, edge);
          frontier.add(edge.sourceRef);
          if (edge.sourceRef.startsWith('dataset:')) {
            crossBuildDatasetRefs.add(edge.sourceRef);
          }
          changed = true;
        }
      }
    }

    const edges = [...visitedEdges.values()];
    const inputFields = [...new Set(edges.filter(e => e.sourceKind === 'input_field').map(e => e.sourceRef))].sort();
    return { target: targetRef, edges, inputFields };
  }
}
