import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { Conflict, FunctionFailed, InvalidInput, NotFound, PermissionDenied, digest } from '../core/identity.js';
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
import type { FunctionInvocationMetrics, FunctionInvocations } from './function-invocations.js';
import type { Functions } from './functions.js';
import { Indexing, resolveSourcePath } from './indexing.js';
import type { PublishedOntology } from './metadata.js';
import { Objects } from './objects.js';
import { buildVisibility, captureTimeSql, indexCountsSql, type BuildVisibility } from './pipeline-visibility.js';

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

export const pipelineStepSchema = z.discriminatedUnion('kind', [
  z.strictObject({
    id: stepIdSchema,
    kind: z.literal('filter'),
    predicate: rowPredicateSchema,
    dropReason: z.string().min(1).max(200).default('filtered_out'),
  }),
  z.strictObject({
    id: stepIdSchema,
    kind: z.literal('normalize'),
    rules: z.array(normalizeRuleSchema).min(1).max(100),
  }),
  z.strictObject({
    id: stepIdSchema,
    kind: z.literal('map_fields'),
    dropUnmapped: z.boolean().default(true),
    mappings: z.array(fieldMappingRuleSchema).min(1).max(128),
  }),
  z.strictObject({
    id: stepIdSchema,
    kind: z.literal('join'),
    rightInput: aliasSchema,
    leftKey: fieldNameSchema,
    rightKey: fieldNameSchema,
    joinType: z.enum(['left', 'inner']).default('left'),
    selectRight: z.record(fieldNameSchema, fieldNameSchema),
    dropReason: z.string().min(1).max(200).default('join_unmatched'),
  }),
  z.strictObject({
    id: stepIdSchema,
    kind: z.literal('deduplicate'),
    keys: z.array(fieldNameSchema).min(1).max(10),
    orderBy: z.strictObject({
      field: fieldNameSchema,
      direction: z.enum(['asc', 'desc']).default('desc'),
    }).optional(),
    onDuplicate: z.enum(['merge_into_winner', 'drop']).default('merge_into_winner'),
    reason: z.string().min(1).max(200).default('batch_deduplicated'),
  }),
  z.strictObject({
    id: stepIdSchema,
    kind: z.literal('split'),
    predicate: rowPredicateSchema,
    onFalse: z.enum(['drop', 'quarantine']),
    reasonCode: z.string().min(1).max(80).default('split_rejected'),
    reasonDetail: z.string().min(1).max(300).default('Row did not match split condition'),
  }),
  z.strictObject({
    id: stepIdSchema,
    kind: z.literal('wasm_row_transform'),
    functionName: z.string().min(1).max(120),
    inputFields: z.array(fieldNameSchema).min(1).max(50).optional(),
    outputFields: z.array(fieldNameSchema).min(1).max(50),
  }),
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

export const pipelineDefinitionBodySchema = z.strictObject({
  fullSyncBehavior: z.enum(['upsert', 'replace_datasource']).optional(),
  primaryInput: aliasSchema,
  inputs: z.array(z.strictObject({
    alias: aliasSchema,
    connectionName: z.string().min(1).max(80),
  })).min(1).max(16),
  steps: z.array(pipelineStepSchema).max(64).default([]),
  entityResolution: pipelineEntityResolutionSchema.optional(),
  expectations: z.array(dataExpectationSchema).max(64).default([]),
});
export type PipelineDefinitionBody = z.infer<typeof pipelineDefinitionBodySchema>;

export const registerPipelineSchema = z.strictObject({
  name: pipelineNameSchema,
  version: semverSchema,
  targetDatasource: z.string().min(1).max(80),
  definition: pipelineDefinitionBodySchema,
});

export const runPipelineSchema = z.strictObject({
  pipelineId: z.uuid(),
  inputSnapshots: z.record(aliasSchema, z.uuid()),
  mode: z.enum(['full', 'incremental']).default('full'),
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
  pipelineId: z.uuid().optional(),
  targetDatasource: z.string().min(1).max(80).optional(),
  definition: pipelineDefinitionBodySchema.optional(),
  inputSnapshots: z.record(aliasSchema, z.uuid()).optional(),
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
  finish(client: Sql, build: PipelineBuildRecord): Promise<void>;
}

export interface PipelineBuildRecord {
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
    CREATE INDEX IF NOT EXISTS pipeline_builds_lookup
      ON ${s}.pipeline_builds (owner, ontology, pipeline_id, started_at DESC);
    CREATE TABLE IF NOT EXISTS ${s}.quarantined_rows (
      id uuid PRIMARY KEY,
      build_id uuid NOT NULL REFERENCES ${s}.pipeline_builds(id) ON DELETE CASCADE,
      owner text NOT NULL,
      ontology text NOT NULL,
      datasource text NOT NULL,
      input_snapshot_id uuid NOT NULL REFERENCES ${s}.input_snapshots(id),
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
    CREATE INDEX IF NOT EXISTS quarantined_rows_lookup
      ON ${s}.quarantined_rows (owner, ontology, build_id, state);
    CREATE TABLE IF NOT EXISTS ${s}.pipeline_row_outcomes (
      id uuid PRIMARY KEY,
      build_id uuid NOT NULL REFERENCES ${s}.pipeline_builds(id) ON DELETE CASCADE,
      owner text NOT NULL,
      ontology text NOT NULL,
      input_snapshot_id uuid NOT NULL REFERENCES ${s}.input_snapshots(id),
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
    ALTER TABLE ${s}.pipeline_row_outcomes ADD COLUMN IF NOT EXISTS index_payload jsonb;
    CREATE INDEX IF NOT EXISTS pipeline_replacement_page ON ${s}.pipeline_row_outcomes (build_id,id) WHERE index_payload IS NOT NULL;
    CREATE INDEX IF NOT EXISTS pipeline_row_outcomes_object
      ON ${s}.pipeline_row_outcomes (owner, ontology, object_type, object_id, created_at DESC);
    CREATE INDEX IF NOT EXISTS pipeline_row_outcomes_build
      ON ${s}.pipeline_row_outcomes (build_id, outcome);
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
  return row.release === model.release && access.principal.scopes.includes('ontology:write') &&
    access.canWriteScope(access.principal.owner) && access.allows({
      ontology: model.document.id, permission: 'ingest_source',
      resource: resource(model.document.id, 'datasource', String(row.target_datasource)),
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
  reasonCode?: string;
  reasonDetail?: string;
  entityBindingRevision?: number | null;
  detail?: string;
  emittedData?: Record<string, unknown>;
  sourceQuarantinedRowId?: string;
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
): LineageEdgeSpec[] {
  const edges: LineageEdgeSpec[] = [];
  const seen = new Set<string>();
  const add = (edge: LineageEdgeSpec) => {
    const key = `${edge.sourceKind}|${edge.sourceRef}|${edge.targetKind}|${edge.targetRef}`;
    if (seen.has(key)) return;
    seen.add(key);
    edges.push(edge);
  };

  // Track the latest upstream producer reference for each column name
  const fieldProducer = new Map<string, { kind: 'input_field' | 'pipeline_step'; ref: string }>();
  const primarySnap = snapshotsByAlias.get(pipeline.definition.primaryInput);
  if (primarySnap) {
    for (const col of primarySnap.schema.columns) {
      fieldProducer.set(col.name, { kind: 'input_field', ref: `snapshot:${primarySnap.id}:col:${col.name}` });
    }
  }

  for (const step of pipeline.definition.steps) {
    const stepRef = `pipeline:${pipeline.name}@${pipeline.version}:step:${step.id}`;
    if (step.kind === 'normalize') {
      for (const rule of step.rules) {
        const upstream = fieldProducer.get(rule.field) ?? (
          primarySnap ? { kind: 'input_field' as const, ref: `snapshot:${primarySnap.id}:col:${rule.field}` } : undefined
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
            ?? (primarySnap ? { kind: 'input_field' as const, ref: `snapshot:${primarySnap.id}:col:${mapping.sourceField}` } : undefined);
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
      const rightSnap = snapshotsByAlias.get(step.rightInput);
      const leftUpstream = fieldProducer.get(step.leftKey);
      if (leftUpstream) {
        add({ sourceKind: leftUpstream.kind, sourceRef: leftUpstream.ref, targetKind: 'pipeline_step', targetRef: stepRef });
      }
      if (rightSnap) {
        add({
          sourceKind: 'input_field',
          sourceRef: `snapshot:${rightSnap.id}:col:${step.rightKey}`,
          targetKind: 'pipeline_step',
          targetRef: stepRef,
        });
        for (const [rightCol, outCol] of Object.entries(step.selectRight)) {
          add({
            sourceKind: 'input_field',
            sourceRef: `snapshot:${rightSnap.id}:col:${rightCol}`,
            targetKind: 'pipeline_step',
            targetRef: stepRef,
          });
          fieldProducer.set(outCol, { kind: 'pipeline_step', ref: stepRef });
        }
      }
    } else if (step.kind === 'wasm_row_transform') {
      const upstreamSources = step.inputFields
        ? step.inputFields
            .map(field => fieldProducer.get(field) ?? (
              primarySnap ? { kind: 'input_field' as const, ref: `snapshot:${primarySnap.id}:col:${field}` } : undefined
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

  const sourceDef = model.sources.get(pipeline.targetDatasource);
  if (sourceDef) {
    for (const [propName, sourcePath] of Object.entries(sourceDef.properties)) {
      const rootField = sourcePath.split('.')[0]!;
      const outputRef = `pipeline:${pipeline.name}@${pipeline.version}:out:${sourcePath}`;
      const upstream = fieldProducer.get(sourcePath)
        ?? fieldProducer.get(rootField)
        ?? (primarySnap ? { kind: 'input_field' as const, ref: `snapshot:${primarySnap.id}:col:${rootField}` } : undefined);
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

function validatePipelineDefinition(model: PublishedOntology, definition: PipelineDefinitionBody): void {
  const aliases = new Set(definition.inputs.map(i => i.alias));
  if (aliases.size !== definition.inputs.length) {
    throw new InvalidInput('Pipeline input aliases must be unique');
  }
  if (!aliases.has(definition.primaryInput)) {
    throw new InvalidInput('primaryInput must reference a declared input alias');
  }
  const stepIds = new Set<string>();
  for (const step of definition.steps) {
    if (stepIds.has(step.id)) throw new InvalidInput(`Duplicate pipeline step id: ${step.id}`);
    stepIds.add(step.id);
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
      if (!aliases.has(step.rightInput)) {
        throw new InvalidInput(`Join step references undeclared input alias: ${step.rightInput}`);
      }
      assertSafeFieldPath(step.leftKey, 'join.leftKey');
      assertSafeFieldPath(step.rightKey, 'join.rightKey');
      for (const [rightCol, outCol] of Object.entries(step.selectRight)) {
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
    }
  }
  if (definition.entityResolution) {
    assertSafeFieldPath(definition.entityResolution.externalIdField, 'entityResolution.externalIdField');
    assertSafeFieldPath(definition.entityResolution.primaryKeyField, 'entityResolution.primaryKeyField');
    if (definition.entityResolution.quarantineAmbiguousOnField !== undefined) {
      assertSafeFieldPath(definition.entityResolution.quarantineAmbiguousOnField, 'entityResolution.quarantineAmbiguousOnField');
    }
  }
  for (const exp of definition.expectations) {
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
    } else if (step.kind === 'join') {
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
  private readonly indexing: Indexing;
  private readonly functions?: Functions;
  private readonly componentFunctions?: ComponentFunctions;
  private readonly wasmRowTransformTimeoutMs: number;

  constructor(private readonly db: Database, options: PipelinesOptions) {
    this.connections = new DataConnections(db, options);
    this.snapshots = new InputSnapshots(db, options);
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
    authorizeDatasource(access, model, input.targetDatasource, true);
    validatePipelineDefinition(model, input.definition);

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
    authorizeDatasource(access, model, record.targetDatasource, false);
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
        authorizeDatasource(access, model, record.targetDatasource, false);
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
  ): {
    sourceDef: NonNullable<ReturnType<PublishedOntology['sources']['get']>>;
    objType: ReturnType<PublishedOntology['object']>;
    needsDynamicClassification: boolean;
    dynamicClassificationPath: string | undefined;
  } {
    const sourceDef = model.sources.get(pipeline.targetDatasource);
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

    // Execute declarative + Wasm transform steps
    for (const step of pipeline.definition.steps) {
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
        const rightRows = rightRowsByAlias.get(step.rightInput) ?? [];
        const index = new Map<string, Record<string, unknown>>();
        for (const r of rightRows) {
          const key = r[step.rightKey];
          if (key !== null && key !== undefined) index.set(String(key), r);
        }
        const next: WorkingRow[] = [];
        for (const row of active) {
          const leftVal = row.data[step.leftKey];
          const matched = leftVal !== null && leftVal !== undefined ? index.get(String(leftVal)) : undefined;
          if (!matched) {
            if (step.joinType === 'inner') {
              dropRow(row, `${step.id}:${step.dropReason}`);
              continue;
            }
            for (const outCol of Object.values(step.selectRight)) {
              row.data[outCol] = null;
            }
          } else {
            for (const [rightCol, outCol] of Object.entries(step.selectRight)) {
              row.data[outCol] = matched[rightCol] ?? null;
            }
          }
          next.push(row);
        }
        active = next;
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
        if (active.length > 0) {
          const fnGraph = new Objects(this.db, model, access, options.client);
          const fnSignal = AbortSignal.timeout(this.wasmRowTransformTimeoutMs);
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
              const denied = isPermissionDeniedError(error);
              if (denied) throw denied;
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
                      const denied = isPermissionDeniedError(error);
                      if (denied) throw denied;
                      if (!evaluated) throw error;
                    }
                    await access.refresh(options.client);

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
                    const denied = isPermissionDeniedError(error);
                    if (denied) throw denied;
                    const msg = error instanceof Error ? error.message : 'Transform function failed';
                    for (const row of validRows) {
                      quarantineRow(row, 'wasm_transform_error', msg);
                    }
                  }
                }
              }
            }
          } else {
            for (let offset = 0; offset < active.length; offset += WASM_ROW_TRANSFORM_BATCH_SIZE) {
              const chunk = active.slice(offset, offset + WASM_ROW_TRANSFORM_BATCH_SIZE);
              await access.refresh(options.client);
              for (const row of chunk) {
                const payload = step.inputFields
                  ? Object.fromEntries(step.inputFields.map(f => [f, row.data[f]]))
                  : row.data;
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
                    { accessFresh: true, deferPostRefresh: true },
                  );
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
                  const denied = isPermissionDeniedError(error);
                  if (denied) throw denied;
                  quarantineRow(
                    row,
                    'wasm_transform_error',
                    error instanceof Error ? error.message : 'Transform function failed',
                  );
                }
              }
              await access.refresh(options.client);
            }
          }
          active = next;
        }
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
    const totalCount = primaryRows.length;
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
    const snapshotsByAlias = new Map<string, InputSnapshotRecord>();
    const rightRowsByAlias = new Map<string, Record<string, unknown>[]>();
    let primaryRows: WorkingRow[] = [];
    const classifications: (Classification | undefined)[] = [model.document.classification];

    for (const inputDecl of pipeline.definition.inputs) {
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
      if (inputDecl.alias === pipeline.definition.primaryInput) {
        primaryRows = rows.map(r => ({
          inputSnapshotId: snapshot.id,
          rowLocator: r.rowLocator,
          rawRow: structuredClone(r.data),
          data: r.data,
        }));
      } else {
        rightRowsByAlias.set(inputDecl.alias, rows.map(r => r.data));
      }
    }

    const outputClassification = combineClassification(...classifications);
    access.requireDataClassification(outputClassification);
    return { snapshotsByAlias, primaryRows, rightRowsByAlias, outputClassification };
  }

  async evaluateDryRun(
    access: Access,
    model: PublishedOntology,
    pipelineId: string,
    inputSnapshots: Record<string, string>,
    client?: Sql,
    mode: 'full' | 'incremental' = 'full',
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
    const { snapshotsByAlias, primaryRows, rightRowsByAlias, outputClassification } = await this.loadSnapshotsForPipeline(
      access,
      model,
      pipeline,
      inputSnapshots,
      client,
    );
    const { outcomes, expectationReport, aborted } = await this.evaluatePipelineRows(
      access,
      model,
      pipeline,
      primaryRows,
      rightRowsByAlias,
      { outputClassification, client, isPreview: true },
    );
    const replacementFailure = replacementExpectation(pipeline.definition, mode, snapshotsByAlias, outcomes);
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
        if (!input.inputSnapshots) {
          throw new InvalidInput('preview_pipeline requires inputSnapshots or draftInputs');
        }
        const result = await this.evaluateDryRun(access, model, input.pipelineId, input.inputSnapshots, client, input.mode);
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
      if (!input.targetDatasource || !input.definition) {
        throw new InvalidInput('Specify pipelineId, or both targetDatasource and definition');
      }
      const scopeOwner = access.principal.owner;
      access.requireReadScope(scopeOwner);
      authorizeDatasource(access, model, input.targetDatasource, false);
      validatePipelineDefinition(model, input.definition);
      pipeline = {
        id: '00000000-0000-0000-0000-000000000000',
        owner: scopeOwner,
        ontology: model.document.id,
        name: 'draft-preview',
        version: '0.0.0',
        definitionDigest: digest({ targetDatasource: input.targetDatasource, definition: input.definition }),
        definition: input.definition,
        targetDatasource: input.targetDatasource,
        createdBy: access.actorOwner,
        createdAt: new Date().toISOString(),
      };
    }

    const snapshotsByAlias = new Map<string, InputSnapshotRecord>();
    const rightRowsByAlias = new Map<string, Record<string, unknown>[]>();
    let primaryRows: WorkingRow[] = [];
    const classifications: (Classification | undefined)[] = [model.document.classification];

    for (const inputDecl of pipeline.definition.inputs) {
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
        if (inputDecl.alias === pipeline.definition.primaryInput) {
          primaryRows = rows.map(r => ({
            inputSnapshotId: snapshot.id,
            rowLocator: r.rowLocator,
            rawRow: structuredClone(r.data),
            data: r.data,
          }));
        } else {
          rightRowsByAlias.set(inputDecl.alias, rows.map(r => r.data));
        }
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
        if (inputDecl.alias === pipeline.definition.primaryInput) {
          primaryRows = loaded.rows.map(r => ({
            inputSnapshotId: '00000000-0000-0000-0000-000000000000',
            rowLocator: r.rowLocator,
            rawRow: structuredClone(r.data),
            data: r.data,
          }));
        } else {
          rightRowsByAlias.set(inputDecl.alias, loaded.rows.map(r => r.data));
        }
      } else {
        throw new InvalidInput(`Missing input snapshot or draftInput for alias "${inputDecl.alias}"`);
      }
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
    },
  ): Promise<void> {
    const scopeOwner = access.principal.owner;
    await this.db.withOwner(access.actorOwner, () =>
      this.db.transaction(async client => {
        await this.db.query(
          `INSERT INTO ${this.db.schema}.pipeline_builds
            (id, owner, ontology, release, pipeline_id, input_snapshot_ids, parent_build_id, mode, state,
             input_rows, dropped_rows, merged_rows, quarantined_rows, emitted_rows, expectation_report,
             index_tx_ids, output_classification, started_by, finished_at)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'running',0,0,0,0,0,'[]'::jsonb,'{}'::uuid[],$9,$10,NULL)`,
          [
            params.buildId,
            scopeOwner,
            model.document.id,
            model.release,
            pipeline.id,
            params.inputSnapshotIds,
            params.parentBuildId,
            params.mode,
            JSON.stringify(params.outputClassification),
            access.actorOwner,
          ],
          client,
        );
        // Fence inside the same transaction after INSERT so heartbeat renewal is not blocked
        // during INSERT triggers, while any lease expiry rolls back the running row cleanly.
        await params.schedule?.lock(client);
      }),
    );
  }

  private async finalizeFailedBuild(
    access: Access,
    model: PublishedOntology,
    buildId: string,
    error: unknown,
  ): Promise<void> {
    const scopeOwner = access.principal.owner;
    const isFenced = error instanceof Error && error.name === 'ScheduleFenced';
    try {
      await this.db.withOwner(access.actorOwner, async () => {
        if (isFenced) {
          await this.db.query(
            `DELETE FROM ${this.db.schema}.pipeline_builds
             WHERE id=$1 AND owner=$2 AND ontology=$3 AND state='running'`,
            [buildId, scopeOwner, model.document.id],
          );
        } else {
          await this.db.query(
            `UPDATE ${this.db.schema}.pipeline_builds
             SET state='failed', finished_at=now()
             WHERE id=$1 AND owner=$2 AND ontology=$3 AND state='running'`,
            [buildId, scopeOwner, model.document.id],
          );
        }
      });
    } catch {
      // Best-effort failure transition: never mask the original build error.
    }
  }

  private async persistBuildAndEmit(
    access: Access,
    model: PublishedOntology,
    pipeline: PipelineDefinitionRecord,
    params: {
      buildId?: string;
      mode: 'full' | 'incremental' | 'replay_quarantined';
      parentBuildId: string | null;
      inputSnapshotIds: string[];
      snapshotsByAlias: Map<string, InputSnapshotRecord>;
      outputClassification: Classification;
      outcomes: PendingOutcome[];
      expectationReport: ExpectationResult[];
      aborted: boolean;
      observedAt: string;
      stream: string;
      resolutionNote?: string;
      schedule?: ScheduledBuild;
    },
  ): Promise<PipelineBuildRecord> {
    const scopeOwner = access.principal.owner;
    const hasRunningRow = Boolean(params.buildId);
    const buildId = params.buildId ?? randomUUID();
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
    const inputRows = effectiveOutcomes.length;

    const replace = pipeline.definition.fullSyncBehavior === 'replace_datasource' && params.mode === 'full' && !params.aborted;
    const state: PipelineBuildRecord['state'] = params.aborted ? 'aborted' : 'succeeded';
    const lineageEdges = params.aborted ? [] : buildLineageGraph(model, pipeline, params.snapshotsByAlias);

    return this.db.withOwner(access.actorOwner, () =>
      this.db.transaction(async client => {
        // Lock source quarantined rows first so concurrent replays cannot double-emit the same row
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

        const indexTxIds: string[] = [];
        const txByOutcomeIndex = new Map<PendingOutcome, string>();
        if (replace) {
          const submitted = await this.indexing.submitNext(access, model, {
            source: pipeline.targetDatasource, stream: params.stream, mode: 'batch', observedAt: params.observedAt, rows: [],
          }, { client, replacement: { buildId, fingerprint: digest(emitted.map(row => row.emittedData)) } });
          indexTxIds.push(submitted.id);
          for (const row of emitted) txByOutcomeIndex.set(row, submitted.id);
        } else if (!params.aborted && emitted.length > 0) {
          // Submit passing rows atomically in batches of <= 1000 via standard Indexing.submitNext
          for (let i = 0; i < emitted.length; i += 1000) {
            const slice = emitted.slice(i, i + 1000);
            const submitted = await this.indexing.submitNext(
              access,
              model,
              {
                source: pipeline.targetDatasource,
                stream: params.stream,
                mode: 'batch',
                observedAt: params.observedAt,
                rows: slice.map(item => item.emittedData!),
                deleted: [],
              },
              { client, provenance: `pipeline_build:${buildId}` },
            );
            indexTxIds.push(submitted.id);
            for (const item of slice) txByOutcomeIndex.set(item, submitted.id);
          }
        }

        const buildRow = hasRunningRow
          ? (await this.db.query(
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
                     finished_at=now()
                 WHERE id=$1 AND owner=$2 AND ontology=$3 AND state='running'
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
                emitted.length,
                JSON.stringify(params.expectationReport),
                indexTxIds,
                JSON.stringify(params.outputClassification),
              ],
              client,
            )).rows[0]
          : (await this.db.query(
              `WITH inserted AS (INSERT INTO ${this.db.schema}.pipeline_builds
                (id, owner, ontology, release, pipeline_id, input_snapshot_ids, parent_build_id, mode, state,
                 input_rows, dropped_rows, merged_rows, quarantined_rows, emitted_rows, expectation_report,
                 index_tx_ids, output_classification, started_by, finished_at)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,now())
               RETURNING *) SELECT b.*, ${captureTimeSql(this.db.schema)} AS captured_at FROM inserted b`,
              [
                buildId,
                scopeOwner,
                model.document.id,
                model.release,
                pipeline.id,
                params.inputSnapshotIds,
                params.parentBuildId,
                params.mode,
                state,
                inputRows,
                dropped.length,
                merged.length,
                quarantined.length,
                emitted.length,
                JSON.stringify(params.expectationReport),
                indexTxIds,
                JSON.stringify(params.outputClassification),
                access.actorOwner,
              ],
              client,
            )).rows[0];
        if (!buildRow) {
          throw new Conflict(`Pipeline build ${buildId} is no longer in running state`);
        }

        for (const item of effectiveOutcomes) {
          let quarantinedRowId: string | null = null;
          if (item.outcome === 'quarantined') {
            quarantinedRowId = randomUUID();
            await this.db.query(
              `INSERT INTO ${this.db.schema}.quarantined_rows
                (id, build_id, owner, ontology, datasource, input_snapshot_id, row_locator, raw_row, reason_code, reason_detail, classification, state)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'open')`,
              [
                quarantinedRowId,
                buildId,
                scopeOwner,
                model.document.id,
                pipeline.targetDatasource,
                item.inputSnapshotId,
                item.rowLocator,
                JSON.stringify(item.rawRow),
                item.reasonCode ?? 'quarantined',
                item.reasonDetail ?? 'Row quarantined during pipeline build',
                JSON.stringify(params.outputClassification),
              ],
              client,
            );
          }

          await this.db.query(
            `INSERT INTO ${this.db.schema}.pipeline_row_outcomes
              (id, build_id, owner, ontology, input_snapshot_id, row_locator, outcome, object_type, object_id, index_tx_id, quarantined_row_id, entity_binding_revision, detail, index_payload)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)`,
            [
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
            ],
            client,
          );

          // Update source quarantined row atomically: mark replayed on success, supersede on failed replay,
          // or dismiss when filtered/dropped during replay so no resolved row remains stuck open.
          if (!params.aborted && item.sourceQuarantinedRowId) {
            if (item.outcome === 'emitted' || item.outcome === 'merged') {
              await this.db.query(
                `UPDATE ${this.db.schema}.quarantined_rows
                 SET state='replayed', replayed_build_id=$2, resolution_note=$3, resolved_at=now()
                 WHERE id=$1 AND owner=$4 AND state='open'`,
                [item.sourceQuarantinedRowId, buildId, params.resolutionNote ?? null, scopeOwner],
                client,
              );
            } else if (item.outcome === 'quarantined' && quarantinedRowId) {
              await this.db.query(
                `UPDATE ${this.db.schema}.quarantined_rows
                 SET state='dismissed', replayed_build_id=$2, resolution_note=$3, resolved_at=now()
                 WHERE id=$1 AND owner=$4 AND state='open'`,
                [item.sourceQuarantinedRowId, buildId, `superseded_by:${quarantinedRowId}`, scopeOwner],
                client,
              );
            } else if (item.outcome === 'dropped') {
              const note = params.resolutionNote
                ? `${params.resolutionNote} (dropped during replay: ${item.detail ?? 'filtered'})`
                : `dropped_during_replay:${item.detail ?? 'filtered'}`;
              await this.db.query(
                `UPDATE ${this.db.schema}.quarantined_rows
                 SET state='dismissed', replayed_build_id=$2, resolution_note=$3, resolved_at=now()
                 WHERE id=$1 AND owner=$4 AND state='open'`,
                [item.sourceQuarantinedRowId, buildId, note, scopeOwner],
                client,
              );
            }
          }
        }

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
        const build = mapBuildRow({ ...buildRow, known: indexTxIds.length, applied: 0, canceled: 0 });
        // Let the heartbeat renew independently during potentially long persistence.
        // Fence under the schedule lock just before finishing. Losing the claim rolls
        // back the pending build, outcomes and index submissions together.
        await params.schedule?.lock(client);
        await params.schedule?.finish(client, build);
        return build;
      }),
    );
  }

  async run(access: Access, model: PublishedOntology, raw: unknown, schedule?: ScheduledBuild): Promise<PipelineBuildRecord> {
    const input = runPipelineSchema.parse(raw);
    if (model.scenario) throw new Conflict('Pipeline builds require a live publication');
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    const pipeline = await this.get(access, model, input.pipelineId);
    authorizeDatasource(access, model, pipeline.targetDatasource, true);

    const { snapshotsByAlias, primaryRows, rightRowsByAlias, outputClassification } = await this.loadSnapshotsForPipeline(
      access,
      model,
      pipeline,
      input.inputSnapshots,
    );
    this.checkTargetClassificationPreservation(model, pipeline, outputClassification);

    const inputSnapshotIds = [...snapshotsByAlias.values()].map(s => s.id);
    const buildId = randomUUID();
    await this.startBuild(access, model, pipeline, {
      buildId,
      mode: input.mode,
      parentBuildId: null,
      inputSnapshotIds,
      outputClassification,
      schedule,
    });

    try {
      const { outcomes, expectationReport, aborted } = await this.evaluatePipelineRows(
        access,
        model,
        pipeline,
        primaryRows,
        rightRowsByAlias,
        { outputClassification },
      );

      const replace = pipeline.definition.fullSyncBehavior === 'replace_datasource' && input.mode === 'full';
      const replacementFailure = replacementExpectation(pipeline.definition, input.mode, snapshotsByAlias, outcomes);
      if (replacementFailure) expectationReport.push(replacementFailure);
      const observedAt = replace ? snapshotsByAlias.get(pipeline.definition.primaryInput)!.observedAt
        : input.observedAt ?? new Date().toISOString();
      const stream = input.stream ?? `pipeline:${pipeline.name}`;
      return await this.persistBuildAndEmit(access, model, pipeline, {
        buildId,
        mode: input.mode,
        schedule,
        parentBuildId: null,
        inputSnapshotIds,
        snapshotsByAlias,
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
    }
  }

  async getBuild(access: Access, model: PublishedOntology, buildId: string, client?: Sql): Promise<PipelineBuildRecord> {
    const id = z.uuid().parse(buildId);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    const row = await this.db.withOwner(access.actorOwner, async () => {
      const res = await this.db.query(
        `SELECT b.*, p.target_datasource, ${captureTimeSql(this.db.schema)} AS captured_at, ix.*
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
    authorizeDatasource(access, model, String(row.target_datasource), false);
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
    let sql = `SELECT b.*, p.target_datasource, ${captureTimeSql(this.db.schema)} AS captured_at, ix.*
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
        authorizeDatasource(access, model, String(row.target_datasource), false);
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
      authorizeDatasource(access, model, rec.datasource, false);
      access.requireDataClassification(rec.classification);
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
        parentBuildId,
        inputSnapshotIds: replaySnapshotIds,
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
        `SELECT o.*, b.pipeline_id, b.mode, b.output_classification, p.name AS pipeline_name, p.version AS pipeline_version, p.target_datasource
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
        authorizeDatasource(access, model, String(row.target_datasource), false);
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

    const allEdges = await this.db.withOwner(access.actorOwner, async () => {
      const res = await this.db.query(
        `SELECT e.*, b.output_classification, p.target_datasource
         FROM ${this.db.schema}.lineage_edges e
         JOIN ${this.db.schema}.pipeline_builds b ON b.id = e.build_id
         JOIN ${this.db.schema}.pipeline_definitions p ON p.id = b.pipeline_id
         WHERE e.owner=$1 AND e.ontology=$2 AND b.state='succeeded'
         ORDER BY e.created_at DESC`,
        [scopeOwner, model.document.id],
        client,
      );
      return res.rows;
    });

    const authorized: LineageEdgeRecord[] = [];
    for (const row of allEdges) {
      try {
        authorizeDatasource(access, model, String(row.target_datasource), false);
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

    // Walk backward from targetRef scoped per buildId through output_field <- pipeline_step <- input_field
    const frontierByBuild = new Map<string, Set<string>>();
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
        const frontier = frontierByBuild.get(edge.buildId);
        if (frontier && frontier.has(edge.targetRef) && !visitedEdges.has(edge.id)) {
          visitedEdges.set(edge.id, edge);
          frontier.add(edge.sourceRef);
          changed = true;
        }
      }
    }

    const edges = [...visitedEdges.values()];
    const inputFields = [...new Set(edges.filter(e => e.sourceKind === 'input_field').map(e => e.sourceRef))].sort();
    return { target: targetRef, edges, inputFields };
  }
}
