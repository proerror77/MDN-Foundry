import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { jcsDigest } from '../core/canonical-json.js';
import { foundryEnv } from '../core/env-compat.js';
import {
  BudgetExceededError,
  Conflict,
  InvalidInput,
  NotFound,
  PermissionDenied,
  RateLimitedError,
  ServiceUnavailable,
  WorkflowCandidateConflict,
  digest,
  requireScope,
} from '../core/identity.js';
import { validator } from '../ontology/model.js';
import {
  classificationSchema,
  combineClassification,
  internalClassification,
  marksClassification,
  type Classification,
} from '../ontology/classification.js';
import { objectRefSchema, ontologyName, type LinkData, type ObjectRef } from '../ontology/schema.js';
import type { Access } from './access.js';
import type { Actions } from './actions.js';
import { runCognitiveStepTrial, type CognitiveTrialToolTraceEntry } from './agent.js';
import {
  assertOnlyCognitiveConfigChanged,
  computeWorkflowConfigDigest,
  configuredWorkflowSchema,
  mergeWorkflowLlmOverride,
  positiveRevisionInputSchema,
} from './automation.js';
import { authorizeCognitive, cognitiveStepSchema, type CognitiveStep } from './cognitive-workflow.js';
import { workflowLlmClassification } from './configured-workflow.js';
import type { Database, Sql } from './database.js';
import type { Functions } from './functions.js';
import type { Metadata, PublishedOntology } from './metadata.js';
import {
  OutcomeUnknownError,
  configuredModelEgress,
  readModelClearance,
  type ModelEgressGateway,
} from './model-egress.js';
import { Objects } from './objects.js';
import { Scenarios } from './scenarios.js';
import { stageLink, stageObject } from './scenario-store.js';
import {
  configuredDriver,
  validateWorkflowLlmModel,
  workflowLlmOverrideSchema,
  type WorkflowLlm,
  type WorkflowLlmDriver,
  type WorkflowLlmDriverConfiguration,
} from './workflow-llm.js';
import { readWorkflowRevision, readWorkflowRevisionWithMeta } from './workflow-records.js';

const MAX_TRIAL_CASES = 50;
const MAX_TRIAL_VARIANTS = 8;
const MAX_TRIAL_MATRIX_CELLS = 100;
const MAX_TRIAL_CONCURRENCY = 8;
const MAX_TRIAL_COST_USD = 100;
const TRIAL_SCENARIO_TTL_SECONDS = 600;

const labelSchema = z.string().trim().min(1).max(120);
const distinct = (values: string[]) => new Set(values).size === values.length;

const fixtureActionSchema = z.strictObject({
  name: labelSchema.optional(),
  action: ontologyName,
  input: z.record(z.string(), z.unknown()).default({}),
  as: z.string().regex(/^[A-Za-z][A-Za-z0-9_]{0,63}$/).optional(),
});

const fixtureEditSchema = z.discriminatedUnion('op', [
  z.strictObject({
    op: z.literal('create'),
    object: objectRefSchema,
    properties: z.record(z.string(), z.unknown()),
  }),
  z.strictObject({
    op: z.literal('edit'),
    object: objectRefSchema,
    properties: z.record(z.string(), z.unknown()),
  }),
  z.strictObject({
    op: z.literal('delete'),
    object: objectRefSchema,
  }),
  z.strictObject({
    op: z.literal('link'),
    link: z.strictObject({
      type: ontologyName,
      from: objectRefSchema,
      to: objectRefSchema,
      properties: z.record(z.string(), z.unknown()).optional(),
    }),
  }),
  z.strictObject({
    op: z.literal('unlink'),
    link: z.strictObject({
      type: ontologyName,
      from: objectRefSchema,
      to: objectRefSchema,
    }),
  }),
]);

const trialAssertionSchema = z.discriminatedUnion('kind', [
  z.strictObject({
    kind: z.literal('validation_passed'),
    name: labelSchema.optional(),
    expected: z.boolean().default(true),
  }),
  z.strictObject({
    kind: z.literal('object_property'),
    name: labelSchema.optional(),
    object: objectRefSchema.optional(),
    property: ontologyName,
    equals: z.unknown().optional(),
    contains: z.string().max(500).optional(),
    exists: z.boolean().optional(),
  }),
  z.strictObject({
    kind: z.literal('link_exists'),
    name: labelSchema.optional(),
    linkType: ontologyName,
    from: objectRefSchema.optional(),
    to: objectRefSchema.optional(),
    expected: z.boolean().default(true),
  }),
  z.strictObject({
    kind: z.literal('tool_called'),
    name: labelSchema.optional(),
    tool: z.string().min(1).max(80),
    action: ontologyName.optional(),
    functionName: ontologyName.optional(),
    minCalls: z.number().int().min(0).max(100).default(1),
    maxCalls: z.number().int().min(0).max(100).optional(),
  }),
  z.strictObject({
    kind: z.literal('max_latency_ms'),
    name: labelSchema.optional(),
    maxMs: z.number().positive().finite(),
  }),
  z.strictObject({
    kind: z.literal('max_cost_usd'),
    name: labelSchema.optional(),
    maxUsd: z.number().nonnegative().finite(),
  }),
  z.strictObject({
    kind: z.literal('scenario_has_edits'),
    name: labelSchema.optional(),
    expected: z.boolean().default(true),
  }),
]);

const trialEvalFunctionSchema = z.strictObject({
  functionName: ontologyName,
  input: z.record(z.string(), z.unknown()).optional(),
});

const trialVariantInputSchema = z.strictObject({
  name: labelSchema,
  candidateRevision: positiveRevisionInputSchema.optional(),
  llm: workflowLlmOverrideSchema.optional(),
  goal: z.string().trim().min(1).max(2000).optional(),
});

const trialCaseEvidenceSchema = z.strictObject({
  object: objectRefSchema,
  revision: z.number().int().positive(),
});

const trialCaseInputSchema = z.strictObject({
  name: labelSchema,
  object: objectRefSchema.optional(),
  fixtureActions: z.array(fixtureActionSchema).max(20).default([]),
  fixtureEdits: z.array(fixtureEditSchema).max(30).default([]),
  inputs: z.record(z.string(), z.unknown()).default({}),
  evidence: z.array(trialCaseEvidenceSchema).max(20).optional(),
  assertions: z.array(trialAssertionSchema).max(20).default([]),
  evalFunctions: z.array(trialEvalFunctionSchema).max(12).default([]),
});

const trialBudgetSchema = z.strictObject({
  maxCalls: z.number().int().min(1).max(MAX_TRIAL_MATRIX_CELLS).optional(),
  maxCostUsd: z.number().positive().finite().max(MAX_TRIAL_COST_USD).optional(),
  maxConcurrency: z.number().int().min(1).max(MAX_TRIAL_CONCURRENCY).default(2),
});

const trialDatasetSnapshotInputSchema = z.strictObject({
  objectSetId: z.uuid().transform(id => id.toLowerCase()).optional(),
  snapshotDigest: z.string().regex(/^[a-f0-9]{64}$/i).transform(v => v.toLowerCase()).optional(),
});

export const trialWorkflowStepSchema = z.strictObject({
  workflowId: z.uuid().transform(id => id.toLowerCase()),
  baseRevision: positiveRevisionInputSchema,
  candidateRevision: positiveRevisionInputSchema.optional(),
  variants: z.array(trialVariantInputSchema).max(MAX_TRIAL_VARIANTS).default([])
    .refine(items => distinct(items.map(item => item.name)), 'Variant names must be distinct'),
  cases: z.array(trialCaseInputSchema).min(1).max(MAX_TRIAL_CASES)
    .refine(items => distinct(items.map(item => item.name)), 'Case names must be distinct'),
  budget: trialBudgetSchema.optional(),
  datasetSnapshot: trialDatasetSnapshotInputSchema.optional(),
});

export const getTrialWorkflowReceiptSchema = z.strictObject({
  receiptId: z.uuid().transform(id => id.toLowerCase()),
});

export const listTrialWorkflowReceiptsSchema = z.strictObject({
  workflowId: z.uuid().transform(id => id.toLowerCase()).optional(),
  baseRevision: positiveRevisionInputSchema.optional(),
  candidateRevision: positiveRevisionInputSchema.optional(),
  limit: z.number().int().min(1).max(100).default(25),
});

export type TrialBlockedReason =
  | 'model_clearance_denied'
  | 'model_unsupported'
  | 'egress_policy_denied'
  | 'provider_budget_exceeded'
  | 'budget_calls_exceeded'
  | 'budget_cost_exceeded';

export interface TrialEvalFunctionResult {
  functionName: string;
  kind: 'boolean' | 'number' | 'struct' | 'other';
  passed: boolean | null;
  score: number | null;
  output: unknown;
  durationMs: number;
  error: string | null;
}

export interface TrialAssertionResult {
  kind: string;
  name?: string;
  passed: boolean;
  expected?: unknown;
  actual?: unknown;
  message?: string;
}

export interface TrialScenarioDiffSnapshot {
  objects: Array<{ ref: ObjectRef; before: Record<string, unknown> | null; after: Record<string, unknown> | null }>;
  links: Array<{ type: string; from: ObjectRef; to: ObjectRef; removed: boolean }>;
  conflicts: boolean;
  summary: {
    objectsCreated: number;
    objectsEdited: number;
    objectsDeleted: number;
    linksAdded: number;
    linksRemoved: number;
  };
}

export interface TrialCaseObjectVersion {
  caseName: string;
  object: ObjectRef;
  revision: number;
}

export interface TrialDatasetSnapshot {
  objectSetId: string | null;
  release: string;
  caseCount: number;
  caseObjectVersions: TrialCaseObjectVersion[];
  digest: string;
}

export interface TrialCellResult {
  caseName: string;
  variantName: string;
  isBaseline: boolean;
  candidateRevision: number | null;
  status: 'completed' | 'failed' | 'blocked';
  blockedReason: TrialBlockedReason | null;
  blockedMessage: string | null;
  error: string | null;
  trialScenarioId: string | null;
  targetObject: ObjectRef | null;
  contextRevisionsRead: Array<{ object: ObjectRef; revision: number }>;
  effectiveModel: { provider: string; name: string } | null;
  configDigest: string;
  configurationDigest: string | null;
  budgetReservationId?: string | null;
  ledgerEntryId?: string | null;
  toolTrace: CognitiveTrialToolTraceEntry[];
  finalOutput: unknown;
  scenarioDiff: TrialScenarioDiffSnapshot | null;
  stepDiff: Omit<TrialScenarioDiffSnapshot, 'conflicts'> | null;
  validation: {
    functionName: string;
    passed: boolean;
    output: unknown;
    skipped: boolean;
    error: string | null;
  };
  evalFunctions: TrialEvalFunctionResult[];
  assertions: TrialAssertionResult[];
  tokens: { input: number; output: number; total: number; source: 'driver' | 'estimated' };
  latencyMs: number;
  costUsd: number;
}

export interface TrialVariantSummary {
  name: string;
  isBaseline: boolean;
  candidateRevision: number | null;
  effectiveModel: { provider: string; name: string } | null;
  configDigest: string;
  configurationDigest: string | null;
  goal: string;
  totalCases: number;
  completedCases: number;
  failedCases: number;
  blockedCases: number;
  validationPassCount: number;
  validationPassRate: number;
  assertionsPassRate: number;
  meanEvalScore: number | null;
  medianLatencyMs: number | null;
  totalTokens: number;
  totalCostUsd: number;
  medianCostUsd: number | null;
}

export interface WorkflowTrialReceipt {
  version: 'mdn-workflow-trial-receipt-v1';
  receiptId: string;
  ontology: string;
  release: string;
  workflowId: string;
  workflowName: string;
  baseRevision: number;
  candidateRevision: number | null;
  baseConfigDigest: string;
  candidateConfigDigest: string | null;
  configDigest: string;
  targetType: string | null;
  stepName: string;
  status: 'completed' | 'partial_blocked' | 'blocked' | 'failed';
  digestAlgorithm: 'mdn-jcs-v1';
  inputDigest: string;
  resultDigest: string;
  receiptDigest: string;
  caseObjectVersions: TrialCaseObjectVersion[];
  datasetSnapshot: TrialDatasetSnapshot;
  createdAt: string;
  budget: {
    maxCalls: number;
    maxCostUsd: number;
    maxConcurrency: number;
    callsUsed: number;
    costUsd: number;
    exhausted: boolean;
  };
  blockedCounts: {
    total: number;
    egress: number;
    clearance: number;
    unsupportedModel: number;
    budget: number;
  };
  variants: TrialVariantSummary[];
  results: TrialCellResult[];
}

interface WorkflowTrialAccessContext {
  objectTypes: string[];
  linkTypes: string[];
  markings: string[];
  classification: Classification;
  liveObjects: Array<{ type: string; id: string }>;
  objectSnapshots: Array<{ type: string; id: string; properties: Record<string, unknown> }>;
}

const workflowTrialAccessContextSchema = z.object({
  objectTypes: z.array(z.string()).default([]),
  linkTypes: z.array(z.string()).default([]),
  markings: z.array(z.string()).default([]),
  classification: classificationSchema.optional(),
  liveObjects: z.array(z.object({ type: z.string(), id: z.string() })).default([]),
  objectSnapshots: z.array(z.object({
    type: z.string(),
    id: z.string(),
    properties: z.record(z.string(), z.unknown()),
  })).default([]),
});

export async function initializeWorkflowTrials(db: Database, client?: Sql): Promise<void> {
  const s = db.schema;
  const schemaName = s.replace(/^"|"$/g, '').replaceAll('""', '"');
  const exists = (await db.query<{ reg: string | null }>(
    `SELECT to_regclass($1) AS reg`,
    [`${s}.workflow_trial_receipts`],
    client,
  )).rows[0]?.reg;
  if (exists) {
    const { rows: cols } = await db.query<{ column_name: string }>(
      `SELECT column_name FROM information_schema.columns
        WHERE table_schema=$1 AND table_name='workflow_trial_receipts'
          AND column_name IN ('candidate_revision', 'classification', 'access_context')`,
      [schemaName],
      client,
    );
    const existing = new Set(cols.map(c => c.column_name));
    if (!existing.has('candidate_revision')) {
      await db.query(
        `ALTER TABLE ${s}.workflow_trial_receipts
           ADD COLUMN IF NOT EXISTS candidate_revision integer CHECK (candidate_revision IS NULL OR candidate_revision > 0)`,
        [],
        client,
      );
    }
    if (!existing.has('classification')) {
      await db.query(
        `ALTER TABLE ${s}.workflow_trial_receipts
           ADD COLUMN IF NOT EXISTS classification jsonb`,
        [],
        client,
      );
    }
    if (!existing.has('access_context')) {
      await db.query(
        `ALTER TABLE ${s}.workflow_trial_receipts
           ADD COLUMN IF NOT EXISTS access_context jsonb`,
        [],
        client,
      );
    }
    return;
  }
  await db.query(
    `CREATE TABLE IF NOT EXISTS ${s}.workflow_trial_receipts (
       id uuid PRIMARY KEY,
       owner text NOT NULL,
       actor_owner text NOT NULL,
       ontology text NOT NULL,
       release text NOT NULL REFERENCES ${s}.releases(digest),
       workflow_id uuid NOT NULL REFERENCES ${s}.workflows(id),
       base_revision integer NOT NULL CHECK (base_revision > 0),
       candidate_revision integer CHECK (candidate_revision IS NULL OR candidate_revision > 0),
       input_digest text NOT NULL,
       result_digest text NOT NULL,
       receipt_digest text NOT NULL,
       digest_algorithm text NOT NULL DEFAULT 'mdn-jcs-v1',
       status text NOT NULL CHECK (status IN ('completed', 'partial_blocked', 'blocked', 'failed')),
       classification jsonb,
       access_context jsonb,
       receipt jsonb NOT NULL,
       created_at timestamptz NOT NULL DEFAULT now()
     );
     CREATE INDEX IF NOT EXISTS workflow_trial_receipts_owner_idx
       ON ${s}.workflow_trial_receipts (owner, ontology, workflow_id, created_at DESC);`,
    [],
    client,
  );
}

function median(values: number[]): number | null {
  if (!values.length) return null;
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 1 ? sorted[mid]! : Number(((sorted[mid - 1]! + sorted[mid]!) / 2).toFixed(6));
}

function summarizeDiff(
  objects: TrialScenarioDiffSnapshot['objects'],
  links: TrialScenarioDiffSnapshot['links'],
) {
  return {
    objectsCreated: objects.filter(item => item.before === null && item.after !== null).length,
    objectsEdited: objects.filter(item => item.before !== null && item.after !== null).length,
    objectsDeleted: objects.filter(item => item.before !== null && item.after === null).length,
    linksAdded: links.filter(item => !item.removed).length,
    linksRemoved: links.filter(item => item.removed).length,
  };
}

function toScenarioDiffSnapshot(
  raw: Awaited<ReturnType<Scenarios['inspect']>>,
): TrialScenarioDiffSnapshot {
  const objects = raw.objects.map(item => ({
    ref: item.ref,
    before: item.before,
    after: item.after,
  }));
  const links = raw.links.map(item => ({
    type: item.type,
    from: item.from,
    to: item.to,
    removed: item.removed,
  }));
  return {
    objects,
    links,
    conflicts: raw.conflicts,
    summary: summarizeDiff(objects, links),
  };
}

function computeStepDiff(
  pre: TrialScenarioDiffSnapshot,
  post: TrialScenarioDiffSnapshot,
): Omit<TrialScenarioDiffSnapshot, 'conflicts'> {
  const preObjMap = new Map(pre.objects.map(o => [digest(o.ref), o]));
  const stepObjects: TrialScenarioDiffSnapshot['objects'] = [];
  for (const postObj of post.objects) {
    const key = digest(postObj.ref);
    const prev = preObjMap.get(key);
    if (!prev) {
      stepObjects.push(postObj);
    } else if (digest(prev.after) !== digest(postObj.after)) {
      stepObjects.push({ ref: postObj.ref, before: prev.after, after: postObj.after });
    }
  }
  const preLinkKey = (l: { type: string; from: ObjectRef; to: ObjectRef }) =>
    `${l.type}:${l.from.type}:${l.from.id}:${l.to.type}:${l.to.id}`;
  const preLinkMap = new Map(pre.links.map(l => [preLinkKey(l), l]));
  const stepLinks: TrialScenarioDiffSnapshot['links'] = [];
  for (const postLink of post.links) {
    const prev = preLinkMap.get(preLinkKey(postLink));
    if (!prev || prev.removed !== postLink.removed) {
      stepLinks.push(postLink);
    }
  }
  return {
    objects: stepObjects,
    links: stepLinks,
    summary: summarizeDiff(stepObjects, stepLinks),
  };
}

function resolveFixtureBindings(value: unknown, refs: ReadonlyMap<string, ObjectRef>): unknown {
  if (Array.isArray(value)) return value.map(item => resolveFixtureBindings(item, refs));
  if (value && typeof value === 'object') {
    const obj = value as Record<string, unknown>;
    const keys = Object.keys(obj);
    if (keys.length === 1 && keys[0] === '$ref' && typeof obj.$ref === 'string') {
      const [alias, field] = obj.$ref.split('.');
      const target = alias ? refs.get(alias) : undefined;
      if (!target) throw new InvalidInput(`Unknown fixture alias in $ref: ${obj.$ref}`);
      if (!field) return target;
      if (field === 'id') return target.id;
      if (field === 'type') return target.type;
      throw new InvalidInput(`Unsupported $ref field "${field}" on alias "${alias}"`);
    }
    return Object.fromEntries(Object.entries(obj).map(([k, v]) => [k, resolveFixtureBindings(v, refs)]));
  }
  return value;
}

function interpretEvalFunctionOutput(
  functionName: string,
  output: unknown,
  durationMs: number,
): TrialEvalFunctionResult {
  if (typeof output === 'boolean') {
    return { functionName, kind: 'boolean', passed: output, score: output ? 1 : 0, output, durationMs, error: null };
  }
  if (typeof output === 'number' && Number.isFinite(output)) {
    return { functionName, kind: 'number', passed: output > 0, score: output, output, durationMs, error: null };
  }
  if (output && typeof output === 'object' && !Array.isArray(output)) {
    const rec = output as Record<string, unknown>;
    const passed = typeof rec.passed === 'boolean'
      ? rec.passed
      : typeof rec.valid === 'boolean'
        ? rec.valid
        : typeof rec.ok === 'boolean'
          ? rec.ok
          : null;
    const score = typeof rec.score === 'number' && Number.isFinite(rec.score)
      ? rec.score
      : (passed === null ? null : (passed ? 1 : 0));
    return { functionName, kind: 'struct', passed, score, output, durationMs, error: null };
  }
  return { functionName, kind: 'other', passed: null, score: null, output, durationMs, error: null };
}

interface ResolvedTrialVariant {
  name: string;
  isBaseline: boolean;
  candidateRevision: number | null;
  step: CognitiveStep;
  llm?: WorkflowLlm;
  configuration?: WorkflowLlmDriverConfiguration;
  configDigest: string;
  configurationDigest: string | null;
}

function isFailClosedBudgetError(error: unknown): boolean {
  return (
    error instanceof BudgetExceededError
    || error instanceof RateLimitedError
    || error instanceof OutcomeUnknownError
    || (error instanceof ServiceUnavailable && error.details?.failClosed === true)
  );
}

export class WorkflowTrials {
  private readonly scenarios: Scenarios;
  private readonly modelEgress: ModelEgressGateway;
  constructor(
    private readonly db: Database,
    private readonly metadata: Metadata,
    private readonly actions: Actions,
    private readonly functions: Functions,
    private readonly workflowLlmDriver?: WorkflowLlmDriver,
    modelEgress?: ModelEgressGateway,
  ) {
    this.scenarios = new Scenarios(db);
    this.modelEgress = modelEgress ?? configuredModelEgress(db, { resilience: functions.providerResilience });
  }

  private assertTrialAuthorized(access: Access, model: PublishedOntology) {
    requireScope(access.principal, 'ontology:read');
    requireScope(access.principal, 'ontology:write');
    requireScope(access.principal, 'tasks:read');
    requireScope(access.principal, 'tasks:write');
    access.require(model.document.id, 'view_definition', model.document.id);
    access.requireWriteScope(access.principal.owner);
    const hasTrialScope = access.principal.scopes.includes('workflow:trial');
    if (foundryEnv('REQUIRE_WORKFLOW_TRIAL_SCOPE') === 'true') {
      if (!hasTrialScope) throw new PermissionDenied('Permission required: workflow:trial');
      return;
    }
    const canEdit = access.allows({
      ontology: model.document.id,
      resource: model.document.id,
      permission: 'edit_definition',
    });
    if (!hasTrialScope && !canEdit) {
      throw new PermissionDenied('Workflow trials require workflow:trial scope or edit_definition permission');
    }
  }

  private async loadBaseWorkflowRevision(
    access: Access,
    model: PublishedOntology,
    workflowId: string,
    baseRevision: number,
  ) {
    const owner = access.principal.owner;
    const ontology = model.document.id;
    return this.db.withOwner(access.actorOwner, async () => {
      const { rows: [head] } = await this.db.query<{
        id: string;
        name: string;
        body: unknown;
        revision: number;
        published_body: unknown;
        published_revision: number | null;
        published_target: string | null;
      }>(
        `SELECT id, name, body, revision, published_body, published_revision, published_target
           FROM ${this.db.schema}.workflows
          WHERE id=$1 AND owner=$2 AND ontology=$3 AND body->>'kind' IS NULL`,
        [workflowId, owner, ontology],
      );
      if (!head) throw new NotFound('Workflow is unavailable');

      const stored = await readWorkflowRevision(this.db, { id: workflowId, owner, ontology }, baseRevision);
      let body: unknown;
      if (stored) {
        if (stored.body_digest !== digest(stored.body)) {
          throw new Conflict('Workflow base revision does not match immutable history');
        }
        body = stored.body;
      } else if (head.published_revision === baseRevision && head.published_body != null) {
        body = head.published_body;
      } else if (head.revision === baseRevision && head.body != null) {
        body = head.body;
      } else {
        throw new NotFound(`Workflow revision ${baseRevision} is unavailable`);
      }

      const definition = configuredWorkflowSchema.parse(body);
      if (!definition.proposal) {
        throw new Conflict('Workflow has no cognitive proposal step to trial');
      }
      return {
        workflowName: head.name,
        targetType: head.published_target ?? null,
        definition,
        proposal: definition.proposal,
      };
    });
  }

  private async loadCandidateWorkflowRevision(
    access: Access,
    model: PublishedOntology,
    workflowId: string,
    baseRevision: number,
    baseDefinition: z.output<typeof configuredWorkflowSchema>,
    candidateRevision: number,
  ) {
    const owner = access.principal.owner;
    const ontology = model.document.id;
    return this.db.withOwner(access.actorOwner, async () => {
      const stored = await readWorkflowRevisionWithMeta(
        this.db,
        { id: workflowId, owner, ontology },
        candidateRevision,
      );
      if (!stored) {
        throw new NotFound(`Candidate workflow revision ${candidateRevision} is absent from recorded history`);
      }
      if (stored.body_digest !== digest(stored.body)) {
        throw new Conflict('Candidate workflow revision does not match immutable history');
      }
      if (stored.source !== 'evolve_candidate' || stored.base_revision === null) {
        throw new WorkflowCandidateConflict(
          'candidate_mismatch',
          `Revision ${stored.revision} is not an evolve_candidate revision bound to a base revision`,
        );
      }
      if (stored.base_revision !== baseRevision) {
        throw new WorkflowCandidateConflict(
          'stale_base',
          `Candidate revision ${stored.revision} targets base revision ${stored.base_revision}, not ${baseRevision}`,
        );
      }
      const candidateDefinition = configuredWorkflowSchema.parse(stored.body);
      assertOnlyCognitiveConfigChanged(baseDefinition, candidateDefinition);
      const proposal = candidateDefinition.proposal!;
      authorizeCognitive(access, model, proposal);
      return {
        revision: stored.revision,
        bodyDigest: stored.body_digest,
        configDigest: computeWorkflowConfigDigest(proposal),
        proposal,
      };
    });
  }

  private async resolveVariants(
    access: Access,
    model: PublishedOntology,
    workflowId: string,
    baseRevision: number,
    baseDefinition: z.output<typeof configuredWorkflowSchema>,
    baseStep: CognitiveStep,
    rawVariants: z.output<typeof trialWorkflowStepSchema>['variants'],
    topCandidateRevision?: number,
  ): Promise<{
    variants: ResolvedTrialVariant[];
    resolvedCandidateRevision: number | null;
    resolvedCandidateConfigDigest: string | null;
  }> {
    const buildConfig = (
      step: CognitiveStep,
      llm: WorkflowLlm | undefined,
      effectiveRevision: number,
    ): WorkflowLlmDriverConfiguration | undefined =>
      llm
        ? Object.freeze({
            ...llm,
            model: Object.freeze({ ...llm.model }),
            workflow: Object.freeze({ id: workflowId, revision: effectiveRevision, step: step.name }),
          })
        : undefined;

    const baselineEntry = rawVariants.find(v => v.name === 'baseline');
    if (
      baselineEntry
      && (baselineEntry.llm !== undefined
        || baselineEntry.goal !== undefined
        || baselineEntry.candidateRevision !== undefined)
    ) {
      throw new InvalidInput('The baseline variant must reflect baseRevision without overrides');
    }

    const baseConfigDigest = computeWorkflowConfigDigest(baseStep);
    const baselineConfig = buildConfig(baseStep, baseStep.llm, baseRevision);
    const resolved: ResolvedTrialVariant[] = [{
      name: 'baseline',
      isBaseline: true,
      candidateRevision: null,
      step: baseStep,
      llm: baseStep.llm,
      configuration: baselineConfig,
      configDigest: baseConfigDigest,
      configurationDigest: baseStep.llm ? digest(baseStep.llm) : null,
    }];

    const candidateCache = new Map<number, Awaited<ReturnType<WorkflowTrials['loadCandidateWorkflowRevision']>>>();
    const loadCandidate = async (rev: number) => {
      let cached = candidateCache.get(rev);
      if (!cached) {
        cached = await this.loadCandidateWorkflowRevision(access, model, workflowId, baseRevision, baseDefinition, rev);
        candidateCache.set(rev, cached);
      }
      return cached;
    };

    const topCandidate = topCandidateRevision !== undefined
      ? await loadCandidate(topCandidateRevision)
      : undefined;

    const nonBaselineRaw = rawVariants.filter(v => v.name !== 'baseline');
    if (topCandidate && nonBaselineRaw.length === 0) {
      resolved.push({
        name: 'candidate',
        isBaseline: false,
        candidateRevision: topCandidate.revision,
        step: topCandidate.proposal,
        llm: topCandidate.proposal.llm,
        configuration: buildConfig(topCandidate.proposal, topCandidate.proposal.llm, topCandidate.revision),
        configDigest: topCandidate.configDigest,
        configurationDigest: topCandidate.proposal.llm ? digest(topCandidate.proposal.llm) : null,
      });
    } else {
      let topCandidateBound = false;
      for (const candidate of nonBaselineRaw) {
        const explicitRev = candidate.candidateRevision;
        const hasInlineOverride = candidate.llm !== undefined || candidate.goal !== undefined;

        if (explicitRev !== undefined) {
          const loaded = await loadCandidate(explicitRev);
          if (hasInlineOverride) {
            const mergedLlm = mergeWorkflowLlmOverride(baseStep.llm, candidate.llm);
            const inlineStep = cognitiveStepSchema.parse({
              ...baseStep,
              ...(candidate.goal !== undefined ? { goal: candidate.goal } : {}),
              ...(mergedLlm !== undefined ? { llm: mergedLlm } : {}),
            });
            if (mergedLlm === undefined) delete (inlineStep as { llm?: WorkflowLlm }).llm;
            if (computeWorkflowConfigDigest(inlineStep) !== loaded.configDigest) {
              throw new WorkflowCandidateConflict(
                'candidate_mismatch',
                `Variant "${candidate.name}" inline overrides do not match immutable candidateRevision ${loaded.revision}`,
              );
            }
          }
          if (topCandidate && loaded.revision === topCandidate.revision) topCandidateBound = true;
          resolved.push({
            name: candidate.name,
            isBaseline: false,
            candidateRevision: loaded.revision,
            step: loaded.proposal,
            llm: loaded.proposal.llm,
            configuration: buildConfig(loaded.proposal, loaded.proposal.llm, loaded.revision),
            configDigest: loaded.configDigest,
            configurationDigest: loaded.proposal.llm ? digest(loaded.proposal.llm) : null,
          });
          continue;
        }

        if (topCandidate && !hasInlineOverride) {
          topCandidateBound = true;
          resolved.push({
            name: candidate.name,
            isBaseline: false,
            candidateRevision: topCandidate.revision,
            step: topCandidate.proposal,
            llm: topCandidate.proposal.llm,
            configuration: buildConfig(topCandidate.proposal, topCandidate.proposal.llm, topCandidate.revision),
            configDigest: topCandidate.configDigest,
            configurationDigest: topCandidate.proposal.llm ? digest(topCandidate.proposal.llm) : null,
          });
          continue;
        }

        const mergedLlm = mergeWorkflowLlmOverride(baseStep.llm, candidate.llm);
        const stepCandidate = cognitiveStepSchema.parse({
          ...baseStep,
          ...(candidate.goal !== undefined ? { goal: candidate.goal } : {}),
          ...(mergedLlm !== undefined ? { llm: mergedLlm } : {}),
        });
        if (mergedLlm === undefined) {
          delete (stepCandidate as { llm?: WorkflowLlm }).llm;
        }
        authorizeCognitive(access, model, stepCandidate);
        const variantConfigDigest = computeWorkflowConfigDigest(stepCandidate);
        if (topCandidate && nonBaselineRaw.length === 1) {
          if (variantConfigDigest !== topCandidate.configDigest) {
            throw new WorkflowCandidateConflict(
              'candidate_mismatch',
              `Variant "${candidate.name}" inline overrides do not match top-level candidateRevision ${topCandidate.revision}`,
            );
          }
          topCandidateBound = true;
        }
        resolved.push({
          name: candidate.name,
          isBaseline: false,
          candidateRevision: topCandidate && nonBaselineRaw.length === 1 ? topCandidate.revision : null,
          step: stepCandidate,
          llm: mergedLlm,
          configuration: buildConfig(
            stepCandidate,
            mergedLlm,
            topCandidate && nonBaselineRaw.length === 1 ? topCandidate.revision : baseRevision,
          ),
          configDigest: variantConfigDigest,
          configurationDigest: mergedLlm ? digest(mergedLlm) : null,
        });
      }

      if (topCandidate && !topCandidateBound) {
        const autoName = resolved.some(v => v.name === 'candidate')
          ? `candidate-rev-${topCandidate.revision}`
          : 'candidate';
        resolved.push({
          name: autoName,
          isBaseline: false,
          candidateRevision: topCandidate.revision,
          step: topCandidate.proposal,
          llm: topCandidate.proposal.llm,
          configuration: buildConfig(topCandidate.proposal, topCandidate.proposal.llm, topCandidate.revision),
          configDigest: topCandidate.configDigest,
          configurationDigest: topCandidate.proposal.llm ? digest(topCandidate.proposal.llm) : null,
        });
      }
    }

    if (resolved.length > MAX_TRIAL_VARIANTS) {
      throw new InvalidInput(`At most ${MAX_TRIAL_VARIANTS} variants (including baseline) may be trialed per call`);
    }

    const candidateVariantsWithRev = resolved.filter(v => !v.isBaseline && v.candidateRevision !== null);
    const resolvedCandidateRevision = topCandidate
      ? topCandidate.revision
      : (candidateVariantsWithRev.length === 1 ? candidateVariantsWithRev[0]!.candidateRevision : null);
    const resolvedCandidateConfigDigest = topCandidate
      ? topCandidate.configDigest
      : (candidateVariantsWithRev.length === 1 ? candidateVariantsWithRev[0]!.configDigest : null);

    return {
      variants: resolved,
      resolvedCandidateRevision,
      resolvedCandidateConfigDigest,
    };
  }

  private validateCases(
    access: Access,
    model: PublishedOntology,
    cases: z.output<typeof trialWorkflowStepSchema>['cases'],
  ) {
    for (const item of cases) {
      for (const fa of item.fixtureActions) {
        access.action(model, fa.action);
        const def = model.action(fa.action);
        if (def.effects?.length || def.rules?.some(rule => rule.op === 'applyScenario')) {
          throw new Conflict(`Fixture action "${fa.action}" cannot stage external effects or merge a Scenario`);
        }
      }
      for (const fe of item.fixtureEdits) {
        if (fe.op === 'link' || fe.op === 'unlink') {
          const linkDef = model.links.get(fe.link.type);
          if (!linkDef) throw new InvalidInput(`Unknown fixture link type: ${fe.link.type}`);
          if (!model.concreteTypes(linkDef.from.type).includes(fe.link.from.type)
              || !model.concreteTypes(linkDef.to.type).includes(fe.link.to.type)) {
            throw new InvalidInput(`Fixture link "${fe.link.type}" endpoints do not match ontology link definition`);
          }
          access.definition(model, 'link', fe.link.type);
          access.readMetadata(model, fe.link.from.type);
          access.readMetadata(model, fe.link.to.type);
        } else {
          const typeDef = model.object(fe.object.type);
          access.readMetadata(model, typeDef.apiName);
          if (!access.canRead(model, typeDef.apiName)) {
            throw new PermissionDenied(`Fixture edit on "${typeDef.apiName}" is unauthorized`);
          }
        }
      }
      for (const ef of item.evalFunctions) {
        const fnDef = model.functions.get(ef.functionName);
        if (!fnDef || fnDef.edits || fnDef.source) {
          throw new Conflict(`Evaluation function "${ef.functionName}" must be a published read-only Ontology Function`);
        }
        access.function(model, ef.functionName);
      }
    }
  }

  private async applyTrialFixtureEdit(
    access: Access,
    scenarioView: PublishedOntology,
    edit: z.output<typeof fixtureEditSchema>,
    touchedRevisions: Map<string, { object: ObjectRef; revision: number }>,
  ): Promise<ObjectRef | null> {
    if (!scenarioView.scenario) {
      throw new Conflict('Trial fixture edits are strictly limited to isolated trial Scenarios');
    }
    const owner = access.principal.owner;
    return this.db.withOwner(access.actorOwner, () => this.db.transaction(async client => {
      const graph = new Objects(this.db, scenarioView, access, client);
      if (edit.op === 'link' || edit.op === 'unlink') {
        const edge: LinkData = {
          type: edit.link.type,
          from: edit.link.from,
          to: edit.link.to,
          ...(edit.op === 'link' && edit.link.properties ? { properties: edit.link.properties } : {}),
        };
        await stageLink(this.db, scenarioView, owner, edge, edit.op === 'unlink', client);
        return null;
      }
      const typeDef = scenarioView.object(edit.object.type);
      let existing: { revision: number; properties: Record<string, unknown> } | undefined;
      try {
        existing = await graph.read(edit.object);
        touchedRevisions.set(digest(edit.object), { object: edit.object, revision: existing.revision });
      } catch (error) {
        if (!(error instanceof NotFound)) throw error;
      }
      if (edit.op === 'delete') {
        if (!existing) throw new NotFound(`Fixture delete target is absent: ${edit.object.type}/${edit.object.id}`);
        await stageObject(this.db, scenarioView, owner, edit.object, existing.revision + 1, null, client, []);
        return edit.object;
      }
      const merged = edit.op === 'create'
        ? { [typeDef.primaryKey]: edit.object.id, ...edit.properties }
        : { ...(existing?.properties ?? { [typeDef.primaryKey]: edit.object.id }), ...edit.properties };
      // Validate stored properties against ObjectType schema.
      const storedProps: Record<string, Record<string, unknown>> = {};
      const requiredProps: string[] = [];
      for (const [propName, propDef] of Object.entries(typeDef.properties)) {
        if (propDef.derived) continue;
        storedProps[propName] = propDef.schema as Record<string, unknown>;
        if (propDef.required) requiredProps.push(propName);
      }
      const parsedProps = validator({
        type: 'object',
        properties: storedProps,
        required: requiredProps,
        additionalProperties: false,
      }).parse(merged) as Record<string, unknown>;
      const nextRevision = (existing?.revision ?? 0) + 1;
      const editedFields = Object.keys(edit.properties);
      await stageObject(this.db, scenarioView, owner, edit.object, nextRevision, parsedProps, client, editedFields);
      touchedRevisions.set(digest(edit.object), { object: edit.object, revision: nextRevision });
      return edit.object;
    }));
  }

  private async evaluateAssertions(
    scenarioView: PublishedOntology,
    access: Access,
    targetObject: ObjectRef,
    assertions: z.output<typeof trialAssertionSchema>[],
    context: {
      validationPassed: boolean;
      toolTrace: CognitiveTrialToolTraceEntry[];
      latencyMs: number;
      costUsd: number;
      stepDiff: Omit<TrialScenarioDiffSnapshot, 'conflicts'>;
    },
  ): Promise<TrialAssertionResult[]> {
    const graph = new Objects(this.db, scenarioView, access);
    const results: TrialAssertionResult[] = [];
    for (const assertion of assertions) {
      if (assertion.kind === 'validation_passed') {
        const passed = context.validationPassed === assertion.expected;
        results.push({
          kind: assertion.kind,
          ...(assertion.name ? { name: assertion.name } : {}),
          passed,
          expected: assertion.expected,
          actual: context.validationPassed,
        });
      } else if (assertion.kind === 'scenario_has_edits') {
        const hasEdits = context.stepDiff.objects.length > 0 || context.stepDiff.links.length > 0;
        results.push({
          kind: assertion.kind,
          ...(assertion.name ? { name: assertion.name } : {}),
          passed: hasEdits === assertion.expected,
          expected: assertion.expected,
          actual: hasEdits,
        });
      } else if (assertion.kind === 'max_latency_ms') {
        results.push({
          kind: assertion.kind,
          ...(assertion.name ? { name: assertion.name } : {}),
          passed: context.latencyMs <= assertion.maxMs,
          expected: assertion.maxMs,
          actual: context.latencyMs,
        });
      } else if (assertion.kind === 'max_cost_usd') {
        results.push({
          kind: assertion.kind,
          ...(assertion.name ? { name: assertion.name } : {}),
          passed: context.costUsd <= assertion.maxUsd,
          expected: assertion.maxUsd,
          actual: context.costUsd,
        });
      } else if (assertion.kind === 'tool_called') {
        const count = context.toolTrace.filter(entry => {
          if (entry.tool !== assertion.tool) return false;
          if (assertion.action) {
            const inp = entry.input as Record<string, unknown> | undefined;
            if (inp?.action !== assertion.action) return false;
          }
          if (assertion.functionName) {
            const inp = entry.input as Record<string, unknown> | undefined;
            if (inp?.function !== assertion.functionName) return false;
          }
          return true;
        }).length;
        const passed = count >= assertion.minCalls && (assertion.maxCalls === undefined || count <= assertion.maxCalls);
        results.push({
          kind: assertion.kind,
          ...(assertion.name ? { name: assertion.name } : {}),
          passed,
          expected: assertion.maxCalls !== undefined
            ? { minCalls: assertion.minCalls, maxCalls: assertion.maxCalls }
            : { minCalls: assertion.minCalls },
          actual: count,
        });
      } else if (assertion.kind === 'object_property') {
        const ref = assertion.object ?? targetObject;
        try {
          const obj = await graph.read(ref);
          const actual = obj.properties[assertion.property];
          let passed = true;
          if (assertion.exists !== undefined) {
            passed = passed && (Object.hasOwn(obj.properties, assertion.property) && actual !== undefined) === assertion.exists;
          }
          if (assertion.equals !== undefined) {
            passed = passed && digest(actual) === digest(assertion.equals);
          }
          if (assertion.contains !== undefined) {
            passed = passed && typeof actual === 'string' && actual.includes(assertion.contains);
          }
          results.push({
            kind: assertion.kind,
            ...(assertion.name ? { name: assertion.name } : {}),
            passed,
            expected: assertion.equals ?? assertion.contains ?? assertion.exists,
            actual,
          });
        } catch (error) {
          results.push({
            kind: assertion.kind,
            ...(assertion.name ? { name: assertion.name } : {}),
            passed: false,
            message: error instanceof Error ? error.message : String(error),
          });
        }
      } else if (assertion.kind === 'link_exists') {
        const from = assertion.from ?? targetObject;
        try {
          const linked = await graph.follow(from, assertion.linkType, from.type, 100);
          const found = assertion.to
            ? linked.some(item => item.ref.type === assertion.to!.type && item.ref.id === assertion.to!.id)
            : linked.length > 0;
          results.push({
            kind: assertion.kind,
            ...(assertion.name ? { name: assertion.name } : {}),
            passed: found === assertion.expected,
            expected: assertion.expected,
            actual: found,
          });
        } catch (error) {
          results.push({
            kind: assertion.kind,
            ...(assertion.name ? { name: assertion.name } : {}),
            passed: false,
            message: error instanceof Error ? error.message : String(error),
          });
        }
      }
    }
    return results;
  }

  private makeBlockedCell(params: {
    caseName: string;
    variant: ResolvedTrialVariant;
    reason: TrialBlockedReason;
    message: string;
    validationFn: string;
    effectiveModel: { provider: string; name: string } | null;
    latencyMs?: number;
  }): TrialCellResult {
    return {
      caseName: params.caseName,
      variantName: params.variant.name,
      isBaseline: params.variant.isBaseline,
      candidateRevision: params.variant.candidateRevision,
      status: 'blocked',
      blockedReason: params.reason,
      blockedMessage: params.message,
      error: null,
      trialScenarioId: null,
      targetObject: null,
      contextRevisionsRead: [],
      effectiveModel: params.effectiveModel,
      configDigest: params.variant.configDigest,
      configurationDigest: params.variant.configurationDigest,
      toolTrace: [],
      finalOutput: null,
      scenarioDiff: null,
      stepDiff: null,
      validation: {
        functionName: params.validationFn,
        passed: false,
        output: null,
        skipped: true,
        error: null,
      },
      evalFunctions: [],
      assertions: [],
      tokens: { input: 0, output: 0, total: 0, source: 'estimated' },
      latencyMs: params.latencyMs ?? 0,
      costUsd: 0,
    };
  }

  async trialWorkflowStep(access: Access, model: PublishedOntology, raw: unknown): Promise<WorkflowTrialReceipt> {
    if (model.scenario) throw new Conflict('Workflow trials require the current live Ontology release');
    this.assertTrialAuthorized(access, model);
    const input = trialWorkflowStepSchema.parse(raw);

    const base = await this.loadBaseWorkflowRevision(access, model, input.workflowId, input.baseRevision);
    authorizeCognitive(access, model, base.proposal);
    const baseConfigDigest = computeWorkflowConfigDigest(base.proposal);
    const {
      variants,
      resolvedCandidateRevision,
      resolvedCandidateConfigDigest,
    } = await this.resolveVariants(
      access,
      model,
      input.workflowId,
      input.baseRevision,
      base.definition,
      base.proposal,
      input.variants,
      input.candidateRevision,
    );
    const totalCells = input.cases.length * variants.length;
    if (totalCells > MAX_TRIAL_MATRIX_CELLS) {
      throw new InvalidInput(`Trial matrix (${input.cases.length} cases × ${variants.length} variants = ${totalCells}) exceeds cap of ${MAX_TRIAL_MATRIX_CELLS}`);
    }
    this.validateCases(access, model, input.cases);

    // Pre-verify object read permissions and classification clearance on all declared trial object types.
    const preTrialTypes = new Set<string>();
    if (base.targetType) preTrialTypes.add(base.targetType);
    for (const caseItem of input.cases) {
      if (caseItem.object?.type) preTrialTypes.add(caseItem.object.type);
      if (caseItem.inputs.object && typeof caseItem.inputs.object === 'object' && 'type' in caseItem.inputs.object) {
        const t = (caseItem.inputs.object as { type?: unknown }).type;
        if (typeof t === 'string' && t) preTrialTypes.add(t);
      }
      for (const ev of caseItem.evidence ?? []) preTrialTypes.add(ev.object.type);
      for (const fe of caseItem.fixtureEdits) {
        if (fe.op === 'link' || fe.op === 'unlink') {
          preTrialTypes.add(fe.link.from.type);
          preTrialTypes.add(fe.link.to.type);
        } else {
          preTrialTypes.add(fe.object.type);
        }
      }
    }
    const preTrialClassifications: Array<Classification | undefined> = [
      internalClassification,
      model.document.classification,
    ];
    for (const typeName of preTrialTypes) {
      if (model.objects.has(typeName)) {
        access.read(model, typeName);
        access.readMetadata(model, typeName);
        preTrialClassifications.push(model.objects.get(typeName)?.classification);
      }
    }
    access.requireDataClassification(combineClassification(...preTrialClassifications));

    // Pre-verify declared case evidence objects under caller access + FORCE RLS before launching cells.
    const declaredEvidenceVersions = new Map<string, TrialCaseObjectVersion>();
    const observedLiveObjects = new Map<string, { type: string; id: string }>();
    const observedSnapshots = new Map<string, { type: string; id: string; properties: Record<string, unknown> }>();
    const recordSnapshot = (
      target: Map<string, { type: string; id: string; properties: Record<string, unknown> }>,
      refObj: { type: string; id: string },
      properties: Record<string, unknown> | null | undefined,
    ) => {
      if (!properties) return;
      const key = `${refObj.type}\0${refObj.id}\0${digest(properties)}`;
      if (!target.has(key)) {
        target.set(key, { type: refObj.type, id: refObj.id, properties: structuredClone(properties) });
      }
    };
    const liveEvidenceGraph = new Objects(this.db, model, access);
    for (const caseItem of input.cases) {
      if (!caseItem.evidence?.length) continue;
      for (const ev of caseItem.evidence) {
        const readObj = await liveEvidenceGraph.read(ev.object);
        const key = `${caseItem.name}\0${ev.object.type}\0${ev.object.id}`;
        declaredEvidenceVersions.set(key, {
          caseName: caseItem.name,
          object: readObj.ref,
          revision: readObj.revision,
        });
        observedLiveObjects.set(`${readObj.ref.type}\0${readObj.ref.id}`, { type: readObj.ref.type, id: readObj.ref.id });
        recordSnapshot(observedSnapshots, readObj.ref, readObj.properties);
      }
    }

    const maxCalls = Math.min(input.budget?.maxCalls ?? totalCells, MAX_TRIAL_MATRIX_CELLS);
    const maxCostUsd = input.budget?.maxCostUsd ?? 10;
    const maxConcurrency = input.budget?.maxConcurrency ?? 2;
    const receiptId = randomUUID();
    const createdAt = new Date().toISOString();

    const driver = this.workflowLlmDriver;
    const installedDriver = configuredDriver(driver);

    // Build ordered work items (case-major, baseline first per case).
    type WorkItem = { index: number; caseItem: z.output<typeof trialCaseInputSchema>; variant: ResolvedTrialVariant };
    const workItems: WorkItem[] = [];
    let idx = 0;
    for (const caseItem of input.cases) {
      for (const variant of variants) {
        workItems.push({ index: idx++, caseItem, variant });
      }
    }

    const results: TrialCellResult[] = new Array(workItems.length);
    const cellAccessRecords: Array<{
      classification: Classification;
      markings: string[];
      liveObjects: Array<{ type: string; id: string }>;
      snapshots: Array<{ type: string; id: string; properties: Record<string, unknown> }>;
    } | undefined> = new Array(workItems.length);
    const batchAbort = new AbortController();
    let fatalError: unknown = undefined;
    let nextIndex = 0;
    let callsUsed = 0;
    let costUsedUsd = 0;
    let budgetExhausted = false;

    const runCell = async (item: WorkItem): Promise<TrialCellResult> => {
      const { caseItem, variant } = item;
      const validationFn = variant.step.validation.function;
      const effectiveModel = variant.llm
        ? { provider: variant.llm.model.provider, name: variant.llm.model.name }
        : driver
          ? { provider: driver.provider ?? 'local-runtime', name: driver.model }
          : null;

      // 1. Check budget caps atomically before starting a cell (never drop cells silently!).
      if (callsUsed >= maxCalls) {
        budgetExhausted = true;
        return this.makeBlockedCell({
          caseName: caseItem.name,
          variant,
          reason: 'budget_calls_exceeded',
          message: `Trial call budget exhausted (${callsUsed}/${maxCalls})`,
          validationFn,
          effectiveModel,
        });
      }
      if (costUsedUsd >= maxCostUsd) {
        budgetExhausted = true;
        return this.makeBlockedCell({
          caseName: caseItem.name,
          variant,
          reason: 'budget_cost_exceeded',
          message: `Trial cost budget exhausted ($${costUsedUsd.toFixed(4)} / $${maxCostUsd.toFixed(4)})`,
          validationFn,
          effectiveModel,
        });
      }

      // 2. Check driver + model_clearances fail-closed BEFORE creating Scenario or calling driver.
      const caseTargetType = caseItem.object?.type
        ?? (caseItem.inputs.object && typeof caseItem.inputs.object === 'object' && 'type' in caseItem.inputs.object
          ? String((caseItem.inputs.object as { type?: unknown }).type ?? '') || undefined
          : undefined)
        ?? caseItem.evidence?.[0]?.object.type
        ?? base.targetType
        ?? undefined;

      if (variant.llm) {
        const requiredClassification = workflowLlmClassification(
          model,
          caseTargetType && model.objects.has(caseTargetType) ? caseTargetType : undefined,
        );
        const clearance = await readModelClearance(
          this.db,
          access.principal.owner,
          variant.llm.model.provider,
          variant.llm.model.name,
        );
        const admission = validateWorkflowLlmModel(variant.llm.model, {
          owner: access.principal.owner,
          requiredClassification,
          clearance,
          driver: installedDriver,
        });
        if (!admission.allowed) {
          return this.makeBlockedCell({
            caseName: caseItem.name,
            variant,
            reason: admission.reason,
            message: admission.reason === 'model_unsupported'
              ? 'Installed Workflow driver does not support the configured model'
              : 'Owner clearance does not cover the configured Workflow model and classification',
            validationFn,
            effectiveModel,
          });
        }
      } else if (!driver) {
        return this.makeBlockedCell({
          caseName: caseItem.name,
          variant,
          reason: 'model_unsupported',
          message: 'No Workflow driver is installed to execute this cognitive step',
          validationFn,
          effectiveModel,
        });
      }

      // 3. Re-check budget synchronously right before reserving a call so maxCalls/maxCostUsd
      //    remain strictly honored even under maxConcurrency > 1.
      if (callsUsed >= maxCalls) {
        budgetExhausted = true;
        return this.makeBlockedCell({
          caseName: caseItem.name,
          variant,
          reason: 'budget_calls_exceeded',
          message: `Trial call budget exhausted (${callsUsed}/${maxCalls})`,
          validationFn,
          effectiveModel,
        });
      }
      if (costUsedUsd >= maxCostUsd) {
        budgetExhausted = true;
        return this.makeBlockedCell({
          caseName: caseItem.name,
          variant,
          reason: 'budget_cost_exceeded',
          message: `Trial cost budget exhausted ($${costUsedUsd.toFixed(4)} / $${maxCostUsd.toFixed(4)})`,
          validationFn,
          effectiveModel,
        });
      }

      // Reserve one call against budget (synchronous with the checks above).
      callsUsed += 1;

      const cellStart = performance.now();
      const branchAccess = await access.fork();
      const session = await this.scenarios.openSession(branchAccess, TRIAL_SCENARIO_TTL_SECONDS);
      let trialScenarioId: string | null = null;
      const contextRevisions = new Map<string, { object: ObjectRef; revision: number }>();
      const cellLiveObjects = new Map<string, { type: string; id: string }>();
      const cellSnapshots = new Map<string, { type: string; id: string; properties: Record<string, unknown> }>();

      try {
        const created = await this.scenarios.create(branchAccess, model, {
          requestId: randomUUID(),
          name: `trial:${receiptId.slice(0, 8)}:${caseItem.name}:${variant.name}`.slice(0, 200),
          kind: 'temporary',
          sessionId: session.id,
          description: `Isolated AIP Evolve trial scenario for workflow ${input.workflowId} rev ${input.baseRevision}`,
          ttlSeconds: TRIAL_SCENARIO_TTL_SECONDS,
        });
        trialScenarioId = created.id;

        const fixtureRefs = new Map<string, ObjectRef>();
        let lastTouchedRef: ObjectRef | null = null;

        // Apply fixtureActions strictly inside the trial Scenario.
        for (const fa of caseItem.fixtureActions) {
          const scenarioView = await this.scenarios.view(branchAccess, model, trialScenarioId);
          const resolvedInput = resolveFixtureBindings(fa.input, fixtureRefs) as Record<string, unknown>;
          const ref = await this.actions.apply(
            branchAccess,
            scenarioView,
            fa.action,
            resolvedInput,
            randomUUID(),
          );
          if (fa.as) fixtureRefs.set(fa.as, ref);
          lastTouchedRef = ref;
          const postActionGraph = new Objects(this.db, await this.scenarios.view(branchAccess, model, trialScenarioId), branchAccess);
          const readObj = await postActionGraph.read(ref);
          contextRevisions.set(digest(ref), { object: ref, revision: readObj.revision });
        }

        // Apply trial-only fixtureEdits strictly inside the trial Scenario.
        for (const fe of caseItem.fixtureEdits) {
          const scenarioView = await this.scenarios.view(branchAccess, model, trialScenarioId);
          const touched = await this.applyTrialFixtureEdit(branchAccess, scenarioView, fe, contextRevisions);
          if (touched && fe.op !== 'delete') lastTouchedRef = touched;
        }

        // Resolve target object for the cognitive step (supports explicit object, inputs.object, evidence[0], or fixture target).
        const inputObjectCandidate = caseItem.object
          ?? (caseItem.inputs.object !== undefined
            ? objectRefSchema.parse(resolveFixtureBindings(caseItem.inputs.object, fixtureRefs))
            : undefined)
          ?? caseItem.evidence?.[0]?.object
          ?? lastTouchedRef;
        if (!inputObjectCandidate) {
          throw new InvalidInput(`Case "${caseItem.name}" must specify object, inputs.object, evidence, or a fixture creating a target object`);
        }

        const preStepView = await this.scenarios.view(branchAccess, model, trialScenarioId);
        const preStepGraph = new Objects(this.db, preStepView, branchAccess);
        const targetData = await preStepGraph.read(inputObjectCandidate);
        contextRevisions.set(digest(targetData.ref), { object: targetData.ref, revision: targetData.revision });
        cellLiveObjects.set(`${targetData.ref.type}\0${targetData.ref.id}`, { type: targetData.ref.type, id: targetData.ref.id });
        recordSnapshot(cellSnapshots, targetData.ref, targetData.properties);
        const preStepDiff = toScenarioDiffSnapshot(await this.scenarios.inspect(branchAccess, model, trialScenarioId));

        // Execute the real cognitive step through AgentRuntime (prompt assembly, tools, driver, fail-closed ModelEgress).
        const exec = await runCognitiveStepTrial({
          db: this.db,
          metadata: this.metadata,
          model,
          access: branchAccess,
          capabilities: { actions: this.actions, functions: this.functions },
          driver: driver!,
          modelEgress: this.modelEgress,
          receiptId,
          budgetIdempotencyKey: `foundry:trial_workflow_step:${receiptId}:cell:${item.index}:${variant.name}`,
          trialId: `${receiptId}:${caseItem.name}:${variant.name}`,
          workflowId: input.workflowId,
          revision: variant.candidateRevision ?? input.baseRevision,
          step: variant.step,
          scenarioId: trialScenarioId,
          object: targetData.ref,
          objectRevision: targetData.revision,
          configuration: variant.configuration,
          sandbox: this.db.sandboxEnabled,
          signal: batchAbort.signal,
        });

        costUsedUsd = Number((costUsedUsd + exec.costUsd).toFixed(6));

        const postStepInspect = await this.scenarios.inspect(branchAccess, model, trialScenarioId);
        const scenarioDiff = toScenarioDiffSnapshot(postStepInspect);
        const stepDiff = computeStepDiff(preStepDiff, scenarioDiff);
        const postStepView = await this.scenarios.view(branchAccess, model, trialScenarioId);

        if (exec.status === 'blocked') {
          return {
            caseName: caseItem.name,
            variantName: variant.name,
            isBaseline: variant.isBaseline,
            candidateRevision: variant.candidateRevision,
            status: 'blocked',
            blockedReason: exec.blockedReason ?? 'egress_policy_denied',
            blockedMessage: exec.blockedMessage,
            error: null,
            trialScenarioId,
            targetObject: targetData.ref,
            contextRevisionsRead: [...contextRevisions.values()],
            effectiveModel: exec.effectiveModel,
            configDigest: variant.configDigest,
            configurationDigest: exec.configurationDigest,
            ...(exec.budgetReservationId ? { budgetReservationId: exec.budgetReservationId } : {}),
            ...(exec.ledgerEntryId ? { ledgerEntryId: exec.ledgerEntryId } : {}),
            toolTrace: exec.toolTrace,
            finalOutput: exec.finalOutput,
            scenarioDiff,
            stepDiff,
            validation: {
              functionName: validationFn,
              passed: false,
              output: null,
              skipped: true,
              error: null,
            },
            evalFunctions: [],
            assertions: [],
            tokens: exec.tokens,
            latencyMs: exec.latencyMs,
            costUsd: exec.costUsd,
          };
        }

        // Run the published validation function on the post-step trial Scenario view.
        let validationPassed = false;
        let validationOutput: unknown = null;
        let validationError: string | null = null;
        try {
          const valObjects = new Objects(this.db, postStepView, branchAccess);
          validationOutput = await this.functions.invoke(
            postStepView,
            validationFn,
            { [variant.step.validation.objectParameter]: targetData.ref },
            { principal: branchAccess.principal, objects: valObjects, signal: AbortSignal.timeout(30_000) },
          );
          validationPassed = validationOutput === true
            || (Boolean(validationOutput) && typeof validationOutput === 'object'
              && 'valid' in (validationOutput as Record<string, unknown>)
              && (validationOutput as Record<string, unknown>).valid === true);
        } catch (error) {
          validationPassed = false;
          validationError = error instanceof Error ? error.message : String(error);
        }

        // Run custom Foundry evaluation functions (Palantir Ontology Edits Evals) against the trial Scenario!
        const evalFunctionResults: TrialEvalFunctionResult[] = [];
        for (const ef of caseItem.evalFunctions) {
          const fnStart = performance.now();
          try {
            const fnDef = postStepView.functions.get(ef.functionName)!;
            const resolvedFnInput = ef.input
              ? (resolveFixtureBindings(ef.input, fixtureRefs) as Record<string, unknown>)
              : {};
            const boundInput: Record<string, unknown> = { ...resolvedFnInput };
            const paramProps = (fnDef.parameters as { properties?: Record<string, unknown> } | undefined)?.properties;
            if (paramProps && Object.hasOwn(paramProps, 'object') && !Object.hasOwn(boundInput, 'object')) {
              boundInput.object = targetData.ref;
            }
            const evalObjects = new Objects(this.db, postStepView, branchAccess);
            const rawOut = await this.functions.invoke(
              postStepView,
              ef.functionName,
              boundInput,
              { principal: branchAccess.principal, objects: evalObjects, signal: AbortSignal.timeout(30_000) },
            );
            evalFunctionResults.push(
              interpretEvalFunctionOutput(ef.functionName, rawOut, Math.round(performance.now() - fnStart)),
            );
          } catch (error) {
            evalFunctionResults.push({
              functionName: ef.functionName,
              kind: 'other',
              passed: false,
              score: 0,
              output: null,
              durationMs: Math.round(performance.now() - fnStart),
              error: error instanceof Error ? error.message : String(error),
            });
          }
        }

        // Evaluate declarative case assertions against the post-step trial Scenario.
        const assertionResults = await this.evaluateAssertions(
          postStepView,
          branchAccess,
          targetData.ref,
          caseItem.assertions,
          {
            validationPassed,
            toolTrace: exec.toolTrace,
            latencyMs: exec.latencyMs,
            costUsd: exec.costUsd,
            stepDiff,
          },
        );

        return {
          caseName: caseItem.name,
          variantName: variant.name,
          isBaseline: variant.isBaseline,
          candidateRevision: variant.candidateRevision,
          status: exec.status,
          blockedReason: null,
          blockedMessage: null,
          error: exec.error,
          trialScenarioId,
          targetObject: targetData.ref,
          contextRevisionsRead: [...contextRevisions.values()],
          effectiveModel: exec.effectiveModel,
          configDigest: variant.configDigest,
          configurationDigest: exec.configurationDigest,
          ...(exec.budgetReservationId ? { budgetReservationId: exec.budgetReservationId } : {}),
          ...(exec.ledgerEntryId ? { ledgerEntryId: exec.ledgerEntryId } : {}),
          toolTrace: exec.toolTrace,
          finalOutput: exec.finalOutput,
          scenarioDiff,
          stepDiff,
          validation: {
            functionName: validationFn,
            passed: validationPassed,
            output: validationOutput,
            skipped: false,
            error: validationError,
          },
          evalFunctions: evalFunctionResults,
          assertions: assertionResults,
          tokens: exec.tokens,
          latencyMs: exec.latencyMs,
          costUsd: exec.costUsd,
        };
      } catch (error) {
        if (isFailClosedBudgetError(error)) {
          if (fatalError === undefined) fatalError = error;
          batchAbort.abort(error);
          throw error;
        }
        return {
          caseName: caseItem.name,
          variantName: variant.name,
          isBaseline: variant.isBaseline,
          candidateRevision: variant.candidateRevision,
          status: 'failed',
          blockedReason: null,
          blockedMessage: null,
          error: error instanceof Error ? error.message : String(error),
          trialScenarioId,
          targetObject: null,
          contextRevisionsRead: [...contextRevisions.values()],
          effectiveModel,
          configDigest: variant.configDigest,
          configurationDigest: variant.configurationDigest,
          toolTrace: [],
          finalOutput: null,
          scenarioDiff: null,
          stepDiff: null,
          validation: {
            functionName: validationFn,
            passed: false,
            output: null,
            skipped: true,
            error: null,
          },
          evalFunctions: [],
          assertions: [],
          tokens: { input: 0, output: 0, total: 0, source: 'estimated' },
          latencyMs: Math.round(performance.now() - cellStart),
          costUsd: 0,
        };
      } finally {
        cellAccessRecords[item.index] = {
          classification: branchAccess.exportedClassification(),
          markings: branchAccess.readMarkingsSnapshot(),
          liveObjects: [...cellLiveObjects.values()],
          snapshots: [...cellSnapshots.values()],
        };
        // Always close & clean up the temporary trial Scenario session; never route to reviewers or merge!
        await this.scenarios.closeSession(branchAccess, session.id).catch(() => {});
      }
    };

    const workerCount = Math.min(maxConcurrency, workItems.length);
    await Promise.all(
      Array.from({ length: workerCount }, async () => {
        while (true) {
          if (fatalError !== undefined || batchAbort.signal.aborted) break;
          const current = nextIndex++;
          if (current >= workItems.length) break;
          const item = workItems[current]!;
          try {
            results[item.index] = await runCell(item);
          } catch (error) {
            if (fatalError === undefined) fatalError = error;
            batchAbort.abort(error);
            break;
          }
        }
      }),
    );
    if (fatalError !== undefined) {
      throw fatalError;
    }

    // Aggregate per-variant metrics & explicit block counts.
    const blockedCounts = { total: 0, egress: 0, clearance: 0, unsupportedModel: 0, budget: 0 };
    for (const r of results) {
      if (r.status === 'blocked') {
        blockedCounts.total += 1;
        if (r.blockedReason === 'egress_policy_denied') blockedCounts.egress += 1;
        else if (r.blockedReason === 'model_clearance_denied') blockedCounts.clearance += 1;
        else if (r.blockedReason === 'model_unsupported') blockedCounts.unsupportedModel += 1;
        else if (
          r.blockedReason === 'budget_calls_exceeded'
          || r.blockedReason === 'budget_cost_exceeded'
          || r.blockedReason === 'provider_budget_exceeded'
        ) {
          blockedCounts.budget += 1;
        }
      }
    }

    const variantSummaries: TrialVariantSummary[] = variants.map(variant => {
      const cells = results.filter(r => r.variantName === variant.name);
      const completedCells = cells.filter(r => r.status === 'completed');
      const failedCells = cells.filter(r => r.status === 'failed');
      const blockedCells = cells.filter(r => r.status === 'blocked');
      const validationPassCount = cells.filter(r => r.validation.passed).length;
      const allAssertions = cells.flatMap(r => r.assertions);
      const assertionsPassRate = allAssertions.length
        ? Number((allAssertions.filter(a => a.passed).length / allAssertions.length).toFixed(4))
        : (cells.length ? Number((validationPassCount / cells.length).toFixed(4)) : 0);
      const evalScores = cells
        .flatMap(r => r.evalFunctions)
        .map(ef => ef.score)
        .filter((s): s is number => typeof s === 'number' && Number.isFinite(s));
      const meanEvalScore = evalScores.length
        ? Number((evalScores.reduce((sum, s) => sum + s, 0) / evalScores.length).toFixed(4))
        : null;
      const measuredCells = cells.filter(r => r.status !== 'blocked');
      const latencies = measuredCells.map(r => r.latencyMs);
      const costs = measuredCells.map(r => r.costUsd);
      const totalTokens = cells.reduce((sum, r) => sum + r.tokens.total, 0);
      const totalCostUsd = Number(cells.reduce((sum, r) => sum + r.costUsd, 0).toFixed(6));
      const sampleModel = cells.find(r => r.effectiveModel)?.effectiveModel
        ?? (variant.llm ? { provider: variant.llm.model.provider, name: variant.llm.model.name } : null);
      return {
        name: variant.name,
        isBaseline: variant.isBaseline,
        candidateRevision: variant.candidateRevision,
        effectiveModel: sampleModel,
        configDigest: variant.configDigest,
        configurationDigest: variant.configurationDigest,
        goal: variant.step.goal,
        totalCases: cells.length,
        completedCases: completedCells.length,
        failedCases: failedCells.length,
        blockedCases: blockedCells.length,
        validationPassCount,
        validationPassRate: cells.length ? Number((validationPassCount / cells.length).toFixed(4)) : 0,
        assertionsPassRate,
        meanEvalScore,
        medianLatencyMs: median(latencies),
        totalTokens,
        totalCostUsd,
        medianCostUsd: median(costs),
      };
    });

    // Build deterministic caseObjectVersions & datasetSnapshot across all cases.
    const caseVersionMap = new Map<string, TrialCaseObjectVersion>(declaredEvidenceVersions);
    for (const cell of results) {
      for (const readRev of cell.contextRevisionsRead) {
        const key = `${cell.caseName}\0${readRev.object.type}\0${readRev.object.id}`;
        if (!caseVersionMap.has(key)) {
          caseVersionMap.set(key, {
            caseName: cell.caseName,
            object: readRev.object,
            revision: readRev.revision,
          });
        }
      }
    }
    const caseObjectVersions = [...caseVersionMap.values()].sort(
      (a, b) =>
        a.caseName.localeCompare(b.caseName, 'en')
        || a.object.type.localeCompare(b.object.type, 'en')
        || a.object.id.localeCompare(b.object.id, 'en'),
    );
    const datasetSnapshotDigest = jcsDigest({
      objectSetId: input.datasetSnapshot?.objectSetId ?? null,
      ontology: model.document.id,
      release: model.release,
      caseObjectVersions,
    });
    if (
      input.datasetSnapshot?.snapshotDigest
      && input.datasetSnapshot.snapshotDigest !== datasetSnapshotDigest
    ) {
      throw new Conflict('Trial dataset snapshotDigest does not match current authorized object versions');
    }
    const datasetSnapshot: TrialDatasetSnapshot = {
      objectSetId: input.datasetSnapshot?.objectSetId ?? null,
      release: model.release,
      caseCount: input.cases.length,
      caseObjectVersions,
      digest: datasetSnapshotDigest,
    };

    const nonBaselineSummaries = variantSummaries.filter(v => !v.isBaseline);
    const topConfigDigest = resolvedCandidateConfigDigest
      ?? (nonBaselineSummaries.length === 1 ? nonBaselineSummaries[0]!.configDigest : baseConfigDigest);

    const overallStatus: WorkflowTrialReceipt['status'] =
      blockedCounts.total === results.length
        ? 'blocked'
        : blockedCounts.total > 0
          ? 'partial_blocked'
          : results.every(r => r.status === 'failed')
            ? 'failed'
            : 'completed';

    const inputDigest = jcsDigest({
      ontology: model.document.id,
      release: model.release,
      workflowId: input.workflowId,
      baseRevision: input.baseRevision,
      candidateRevision: resolvedCandidateRevision,
      baseConfigDigest,
      candidateConfigDigest: resolvedCandidateConfigDigest,
      variants: variants.map(v => ({
        name: v.name,
        isBaseline: v.isBaseline,
        candidateRevision: v.candidateRevision,
        configDigest: v.configDigest,
        configurationDigest: v.configurationDigest,
        goal: v.step.goal,
        model: v.llm?.model ?? null,
      })),
      cases: input.cases,
      datasetSnapshot,
      budget: { maxCalls, maxCostUsd, maxConcurrency },
    });
    const resultDigest = jcsDigest({
      blockedCounts,
      datasetSnapshot,
      variants: variantSummaries,
      results: results.map(r => ({
        caseName: r.caseName,
        variantName: r.variantName,
        candidateRevision: r.candidateRevision,
        status: r.status,
        blockedReason: r.blockedReason,
        error: r.error,
        targetObject: r.targetObject,
        effectiveModel: r.effectiveModel,
        configDigest: r.configDigest,
        configurationDigest: r.configurationDigest,
        finalOutput: r.finalOutput,
        scenarioDiff: r.scenarioDiff,
        stepDiff: r.stepDiff,
        validation: r.validation,
        evalFunctions: r.evalFunctions.map(({ durationMs: _d, ...rest }) => rest),
        assertions: r.assertions,
      })),
    });
    const receiptDigest = jcsDigest({
      version: 'mdn-workflow-trial-receipt-v1',
      receiptId,
      ontology: model.document.id,
      release: model.release,
      workflowId: input.workflowId,
      baseRevision: input.baseRevision,
      inputDigest,
      resultDigest,
    });

    const receipt: WorkflowTrialReceipt = {
      version: 'mdn-workflow-trial-receipt-v1',
      receiptId,
      ontology: model.document.id,
      release: model.release,
      workflowId: input.workflowId,
      workflowName: base.workflowName,
      baseRevision: input.baseRevision,
      candidateRevision: resolvedCandidateRevision,
      baseConfigDigest,
      candidateConfigDigest: resolvedCandidateConfigDigest,
      configDigest: topConfigDigest,
      targetType: base.targetType,
      stepName: base.proposal.name,
      status: overallStatus,
      digestAlgorithm: 'mdn-jcs-v1',
      inputDigest,
      resultDigest,
      receiptDigest,
      caseObjectVersions,
      datasetSnapshot,
      createdAt,
      budget: {
        maxCalls,
        maxCostUsd,
        maxConcurrency,
        callsUsed,
        costUsd: costUsedUsd,
        exhausted: budgetExhausted,
      },
      blockedCounts,
      variants: variantSummaries,
      results,
    };

    const accessContext = this.buildReceiptAccessContext(
      model,
      access,
      receipt,
      preTrialTypes,
      observedLiveObjects,
      observedSnapshots,
      cellAccessRecords,
    );
    access.requireDataClassification(accessContext.classification);

    await this.db.withOwner(access.actorOwner, async () => {
      await initializeWorkflowTrials(this.db);
      await this.db.query(
        `INSERT INTO ${this.db.schema}.workflow_trial_receipts
           (id, owner, actor_owner, ontology, release, workflow_id, base_revision, candidate_revision,
            input_digest, result_digest, receipt_digest, digest_algorithm, status, classification, access_context, receipt, created_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'mdn-jcs-v1',$12,$13::jsonb,$14::jsonb,$15::jsonb,$16::timestamptz)`,
        [
          receiptId,
          access.principal.owner,
          access.actorOwner,
          model.document.id,
          model.release,
          input.workflowId,
          input.baseRevision,
          resolvedCandidateRevision,
          inputDigest,
          resultDigest,
          receiptDigest,
          overallStatus,
          JSON.stringify(accessContext.classification),
          JSON.stringify(accessContext),
          JSON.stringify(receipt),
          createdAt,
        ],
      );
    });

    return receipt;
  }

  private extractDynamicClassification(
    model: PublishedOntology,
    type: string,
    properties: Record<string, unknown>,
  ): Classification | undefined {
    const def = model.objects.get(type);
    const key = def?.classificationProperty;
    if (!key || properties[key] === undefined) return undefined;
    const parsed = classificationSchema.safeParse(properties[key]);
    return parsed.success ? parsed.data : undefined;
  }

  private buildReceiptAccessContext(
    model: PublishedOntology,
    access: Access,
    receipt: WorkflowTrialReceipt,
    preTrialTypes: ReadonlySet<string>,
    observedLiveObjects: ReadonlyMap<string, { type: string; id: string }>,
    observedSnapshots: ReadonlyMap<string, { type: string; id: string; properties: Record<string, unknown> }>,
    cellAccessRecords: ReadonlyArray<{
      classification: Classification;
      markings: string[];
      liveObjects: Array<{ type: string; id: string }>;
      snapshots: Array<{ type: string; id: string; properties: Record<string, unknown> }>;
    } | undefined>,
  ): WorkflowTrialAccessContext {
    const objectTypes = new Set<string>(preTrialTypes);
    const linkTypes = new Set<string>();
    const markings = new Set<string>(access.readMarkingsSnapshot());
    const liveObjectMap = new Map<string, { type: string; id: string }>(observedLiveObjects);
    const snapshotMap = new Map<string, { type: string; id: string; properties: Record<string, unknown> }>(observedSnapshots);
    const classifications: Array<Classification | undefined> = [
      internalClassification,
      model.document.classification,
      access.exportedClassification(),
    ];

    const addSnapshot = (refObj: { type: string; id: string }, props: Record<string, unknown> | null | undefined) => {
      if (!props) return;
      objectTypes.add(refObj.type);
      const key = `${refObj.type}\0${refObj.id}\0${digest(props)}`;
      if (!snapshotMap.has(key)) {
        snapshotMap.set(key, { type: refObj.type, id: refObj.id, properties: structuredClone(props) });
      }
    };

    if (receipt.targetType) objectTypes.add(receipt.targetType);
    for (const cov of receipt.caseObjectVersions) {
      objectTypes.add(cov.object.type);
      liveObjectMap.set(`${cov.object.type}\0${cov.object.id}`, { type: cov.object.type, id: cov.object.id });
    }
    for (const cell of receipt.results) {
      if (cell.targetObject) {
        objectTypes.add(cell.targetObject.type);
        liveObjectMap.set(`${cell.targetObject.type}\0${cell.targetObject.id}`, {
          type: cell.targetObject.type,
          id: cell.targetObject.id,
        });
      }
      for (const rev of cell.contextRevisionsRead) {
        objectTypes.add(rev.object.type);
        liveObjectMap.set(`${rev.object.type}\0${rev.object.id}`, { type: rev.object.type, id: rev.object.id });
      }
      for (const diff of [cell.scenarioDiff, cell.stepDiff]) {
        if (!diff) continue;
        for (const obj of diff.objects) {
          objectTypes.add(obj.ref.type);
          liveObjectMap.set(`${obj.ref.type}\0${obj.ref.id}`, { type: obj.ref.type, id: obj.ref.id });
          addSnapshot(obj.ref, obj.before);
          addSnapshot(obj.ref, obj.after);
        }
        for (const lnk of diff.links) {
          linkTypes.add(lnk.type);
          objectTypes.add(lnk.from.type);
          objectTypes.add(lnk.to.type);
        }
      }
    }
    for (const rec of cellAccessRecords) {
      if (!rec) continue;
      classifications.push(rec.classification);
      for (const m of rec.markings) markings.add(m);
      for (const lo of rec.liveObjects) {
        objectTypes.add(lo.type);
        liveObjectMap.set(`${lo.type}\0${lo.id}`, lo);
      }
      for (const snap of rec.snapshots) {
        addSnapshot(snap, snap.properties);
      }
    }

    for (const typeName of objectTypes) {
      classifications.push(model.objects.get(typeName)?.classification);
    }
    for (const linkName of linkTypes) {
      classifications.push(model.links.get(linkName)?.classification);
    }
    for (const snap of snapshotMap.values()) {
      classifications.push(this.extractDynamicClassification(model, snap.type, snap.properties));
      const def = model.objects.get(snap.type);
      if (def) {
        for (const field of Object.keys(snap.properties)) {
          classifications.push(def.properties[field]?.classification);
        }
      }
    }
    const sortedMarkings = [...markings].sort();
    if (sortedMarkings.length > 0) {
      classifications.push(marksClassification(sortedMarkings));
    }

    return {
      objectTypes: [...objectTypes].sort(),
      linkTypes: [...linkTypes].sort(),
      markings: sortedMarkings,
      classification: combineClassification(...classifications),
      liveObjects: [...liveObjectMap.values()].sort(
        (a, b) => a.type.localeCompare(b.type, 'en') || a.id.localeCompare(b.id, 'en'),
      ),
      objectSnapshots: [...snapshotMap.values()],
    };
  }

  private async authorizeReceiptRead(
    access: Access,
    model: PublishedOntology,
    receipt: WorkflowTrialReceipt,
    storedClassification: unknown,
    storedAccessContext: unknown,
  ): Promise<void> {
    const parsedCtx = storedAccessContext != null ? workflowTrialAccessContextSchema.safeParse(storedAccessContext) : undefined;
    if (storedAccessContext != null && !parsedCtx?.success) {
      throw new PermissionDenied('Trial receipt access metadata is unreadable');
    }
    const ctx = parsedCtx?.success ? parsedCtx.data : undefined;

    const parsedStoredCls = storedClassification != null ? classificationSchema.safeParse(storedClassification) : undefined;
    if (storedClassification != null && !parsedStoredCls?.success) {
      throw new PermissionDenied('Trial receipt classification metadata is unreadable');
    }

    const objectTypes = new Set<string>(ctx?.objectTypes ?? []);
    const linkTypes = new Set<string>(ctx?.linkTypes ?? []);
    const markings = new Set<string>(ctx?.markings ?? []);
    const liveObjects = new Map<string, { type: string; id: string }>();
    const snapshots = new Map<string, { type: string; id: string; properties: Record<string, unknown> }>();
    const propertiesByType = new Map<string, Set<string>>();

    const addProps = (type: string, props: Record<string, unknown>) => {
      let fields = propertiesByType.get(type);
      if (!fields) {
        fields = new Set<string>();
        propertiesByType.set(type, fields);
      }
      for (const field of Object.keys(props)) fields.add(field);
    };
    const addSnap = (refObj: { type: string; id: string }, props: Record<string, unknown> | null | undefined) => {
      if (!props) return;
      objectTypes.add(refObj.type);
      addProps(refObj.type, props);
      const key = `${refObj.type}\0${refObj.id}\0${digest(props)}`;
      if (!snapshots.has(key)) {
        snapshots.set(key, { type: refObj.type, id: refObj.id, properties: props });
      }
    };

    for (const lo of ctx?.liveObjects ?? []) {
      objectTypes.add(lo.type);
      liveObjects.set(`${lo.type}\0${lo.id}`, lo);
    }
    for (const snap of ctx?.objectSnapshots ?? []) {
      addSnap(snap, snap.properties);
    }
    if (receipt.targetType) objectTypes.add(receipt.targetType);
    for (const cov of receipt.caseObjectVersions ?? []) {
      objectTypes.add(cov.object.type);
      liveObjects.set(`${cov.object.type}\0${cov.object.id}`, { type: cov.object.type, id: cov.object.id });
    }
    for (const cell of receipt.results ?? []) {
      if (cell.targetObject) {
        objectTypes.add(cell.targetObject.type);
        liveObjects.set(`${cell.targetObject.type}\0${cell.targetObject.id}`, {
          type: cell.targetObject.type,
          id: cell.targetObject.id,
        });
      }
      for (const rev of cell.contextRevisionsRead ?? []) {
        objectTypes.add(rev.object.type);
        liveObjects.set(`${rev.object.type}\0${rev.object.id}`, { type: rev.object.type, id: rev.object.id });
      }
      for (const diff of [cell.scenarioDiff, cell.stepDiff]) {
        if (!diff) continue;
        for (const obj of diff.objects) {
          objectTypes.add(obj.ref.type);
          liveObjects.set(`${obj.ref.type}\0${obj.ref.id}`, { type: obj.ref.type, id: obj.ref.id });
          addSnap(obj.ref, obj.before);
          addSnap(obj.ref, obj.after);
        }
        for (const lnk of diff.links) {
          linkTypes.add(lnk.type);
          objectTypes.add(lnk.from.type);
          objectTypes.add(lnk.to.type);
        }
      }
    }

    const classifications: Array<Classification | undefined> = [
      internalClassification,
      model.document.classification,
      parsedStoredCls?.success ? parsedStoredCls.data : undefined,
      ctx?.classification,
    ];

    // 1. Object-type read grants (view_definition + view_objects + sandbox availability).
    for (const typeName of objectTypes) {
      if (!model.objects.has(typeName)) {
        throw new PermissionDenied(`Trial receipt references object type "${typeName}" unavailable in this release`);
      }
      access.read(model, typeName);
      access.readMetadata(model, typeName);
      classifications.push(model.objects.get(typeName)?.classification);
    }

    // 2. Link-type definition grants.
    for (const linkName of linkTypes) {
      if (!model.links.has(linkName) || !access.canDefine(model, 'link', linkName)) {
        throw new PermissionDenied(`Trial receipt references unauthorized link type "${linkName}"`);
      }
      classifications.push(model.links.get(linkName)?.classification);
    }

    // 3. Property & dynamic row classifications on all embedded snapshots.
    for (const snap of snapshots.values()) {
      classifications.push(this.extractDynamicClassification(model, snap.type, snap.properties));
      const def = model.objects.get(snap.type);
      if (def) {
        for (const field of Object.keys(snap.properties)) {
          classifications.push(def.properties[field]?.classification);
        }
      }
    }
    const requiredMarkings = [...markings].sort();
    if (requiredMarkings.length > 0) {
      classifications.push(marksClassification(requiredMarkings));
    }

    // 4. Data classification compartment clearance & exact raw security markings.
    access.requireDataClassification(combineClassification(...classifications));
    if (requiredMarkings.length > 0) {
      await access.restoreReads([], requiredMarkings);
    }

    // 5. Row-level object policies and property security on all embedded snapshots.
    for (const snap of snapshots.values()) {
      if (!access.rowAllowed(model, snap.type, snap.properties)) {
        throw new PermissionDenied('Object policy denied access to trial receipt');
      }
      const def = model.objects.get(snap.type)!;
      for (const field of Object.keys(snap.properties)) {
        if (!Object.hasOwn(def.properties, field)) continue;
        if (!access.cell(model, snap.type, field, snap.properties)) {
          throw new PermissionDenied('Property security denied access to trial receipt');
        }
      }
    }

    // 6. Live object policy & classification re-verification for any referenced objects present in live storage.
    const idsByType = new Map<string, string[]>();
    for (const lo of liveObjects.values()) {
      let ids = idsByType.get(lo.type);
      if (!ids) {
        ids = [];
        idsByType.set(lo.type, ids);
      }
      ids.push(lo.id);
    }
    for (const [typeName, ids] of idsByType) {
      const scopes = access.readScopesForType(model, typeName);
      if (!scopes.length) {
        throw new PermissionDenied(`Read scope denied for object type "${typeName}"`);
      }
      const { rows: liveRows } = await this.db.query<{ id: string; properties: Record<string, unknown> }>(
        `SELECT id, properties
           FROM ${this.db.schema}.objects
          WHERE projection=$1 AND owner=ANY($2::text[]) AND type=$3 AND id=ANY($4::text[])`,
        [model.projection, [...scopes], typeName, ids],
      );
      const def = model.objects.get(typeName)!;
      const checkedFields = propertiesByType.get(typeName);
      for (const liveRow of liveRows) {
        if (!access.rowAllowed(model, typeName, liveRow.properties)) {
          throw new PermissionDenied('Object policy denied access to trial receipt');
        }
        const dynamicCls = this.extractDynamicClassification(model, typeName, liveRow.properties);
        if (dynamicCls) {
          access.requireDataClassification(dynamicCls);
        }
        const fieldsToCheck = checkedFields && checkedFields.size > 0
          ? [...checkedFields]
          : Object.keys(liveRow.properties);
        for (const field of fieldsToCheck) {
          if (!Object.hasOwn(def.properties, field)) continue;
          if (!access.cell(model, typeName, field, liveRow.properties)) {
            throw new PermissionDenied('Property security denied access to trial receipt');
          }
        }
      }
    }

    await access.refresh();
  }

  async getReceipt(access: Access, model: PublishedOntology, raw: unknown): Promise<WorkflowTrialReceipt> {
    requireScope(access.principal, 'ontology:read');
    access.require(model.document.id, 'edit_definition', model.document.id);
    access.requireReadScope(access.principal.owner);
    const input = getTrialWorkflowReceiptSchema.parse(raw);
    return this.db.withOwner(access.actorOwner, async () => {
      await initializeWorkflowTrials(this.db);
      const { rows: [row] } = await this.db.query<{
        receipt: WorkflowTrialReceipt;
        receipt_digest: string;
        classification: unknown;
        access_context: unknown;
      }>(
        `SELECT receipt, receipt_digest, classification, access_context
           FROM ${this.db.schema}.workflow_trial_receipts
          WHERE id=$1 AND owner=$2 AND ontology=$3`,
        [input.receiptId, access.principal.owner, model.document.id],
      );
      if (!row) throw new NotFound('Workflow trial receipt is unavailable');
      if (row.receipt.receiptDigest !== row.receipt_digest) {
        throw new Conflict('Persisted workflow trial receipt failed digest integrity verification');
      }
      await this.authorizeReceiptRead(access, model, row.receipt, row.classification, row.access_context);
      return row.receipt;
    });
  }

  async listReceipts(access: Access, model: PublishedOntology, raw: unknown) {
    requireScope(access.principal, 'ontology:read');
    access.require(model.document.id, 'edit_definition', model.document.id);
    access.requireReadScope(access.principal.owner);
    const input = listTrialWorkflowReceiptsSchema.parse(raw);
    return this.db.withOwner(access.actorOwner, async () => {
      await initializeWorkflowTrials(this.db);
      const params: unknown[] = [access.principal.owner, model.document.id];
      const clauses = [
        'owner=$1',
        'ontology=$2',
        `(classification IS NULL OR ${access.dataClassificationSql(params, 'classification')})`,
      ];
      if (input.workflowId) {
        params.push(input.workflowId);
        clauses.push(`workflow_id=$${params.length}`);
      }
      if (input.baseRevision !== undefined) {
        params.push(input.baseRevision);
        clauses.push(`base_revision=$${params.length}`);
      }
      if (input.candidateRevision !== undefined) {
        params.push(input.candidateRevision);
        clauses.push(`candidate_revision=$${params.length}`);
      }
      const fetchLimit = Math.min(Math.max(input.limit * 4, input.limit), 200);
      params.push(fetchLimit);
      const { rows } = await this.db.query<{
        id: string;
        workflow_id: string;
        base_revision: number;
        candidate_revision: number | null;
        release: string;
        status: string;
        input_digest: string;
        result_digest: string;
        receipt_digest: string;
        classification: unknown;
        access_context: unknown;
        receipt: WorkflowTrialReceipt;
        created_at: Date;
      }>(
        `SELECT id, workflow_id, base_revision, candidate_revision, release, status, input_digest, result_digest, receipt_digest, classification, access_context, receipt, created_at
           FROM ${this.db.schema}.workflow_trial_receipts
          WHERE ${clauses.join(' AND ')}
          ORDER BY created_at DESC
          LIMIT $${params.length}`,
        params,
      );
      const items: Array<{
        receiptId: string;
        workflowId: string;
        workflowName: string;
        baseRevision: number;
        candidateRevision: number | null;
        baseConfigDigest: string | null;
        candidateConfigDigest: string | null;
        configDigest: string | null;
        release: string;
        status: string;
        digestAlgorithm: string;
        inputDigest: string;
        resultDigest: string;
        receiptDigest: string;
        blockedCounts: WorkflowTrialReceipt['blockedCounts'];
        variants: WorkflowTrialReceipt['variants'];
        createdAt: string;
      }> = [];
      for (const row of rows) {
        if (items.length >= input.limit) break;
        if (row.receipt.receiptDigest !== row.receipt_digest) continue;
        const probe = await access.fork();
        try {
          await this.authorizeReceiptRead(probe, model, row.receipt, row.classification, row.access_context);
        } catch (error) {
          if (error instanceof PermissionDenied) continue;
          throw error;
        }
        items.push({
          receiptId: row.id,
          workflowId: row.workflow_id,
          workflowName: row.receipt.workflowName,
          baseRevision: row.base_revision,
          candidateRevision: row.candidate_revision ?? row.receipt.candidateRevision ?? null,
          baseConfigDigest: row.receipt.baseConfigDigest ?? null,
          candidateConfigDigest: row.receipt.candidateConfigDigest ?? null,
          configDigest: row.receipt.configDigest ?? null,
          release: row.release,
          status: row.status,
          digestAlgorithm: row.receipt.digestAlgorithm ?? 'mdn-jcs-v1',
          inputDigest: row.input_digest,
          resultDigest: row.result_digest,
          receiptDigest: row.receipt_digest,
          blockedCounts: row.receipt.blockedCounts,
          variants: row.receipt.variants,
          createdAt: row.created_at instanceof Date ? row.created_at.toISOString() : String(row.created_at),
        });
      }
      return { items };
    });
  }
}
