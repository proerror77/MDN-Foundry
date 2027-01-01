import { FrozenRuleReviews, frozenSnapshot, type FrozenBatch } from './frozen-rule-review.js';
import { checkPolicy, promoteWorkflowGraphSchema, verifyImprovement, type GraphProvenance } from './workflow-graph-policy.js';
import { clockCommitted, clockRun, clockTime, dueAtSchema, dueObservation, isClockRun, validateClock } from './due-clock.js';
import { publicationHistory } from './workflow-evidence.js';
import { assertRelatedPromotion, authorizeRelated, canInspectRelated, executeRelated, rejectUnverifiedGuard, skipIfUnrelatedSchema } from './workflow-related.js';
import { describeStructure, structuralDraft } from './workflow-structure.js';
import { checkWorkflowDependencies } from './workflow-compatibility.js';
import { randomUUID } from 'node:crypto';
import { jcsDigest } from '../core/canonical-json.js';
import { foundryEnv } from '../core/env-compat.js';
import { withOperationTiming } from '../core/operation-timing.js';
import { profileDatabase, profileSummary, type DatabaseProfile } from '../core/database-profile.js';
import type { QueryResultRow } from 'pg';
import { z } from 'zod';
import { Conflict, InvalidInput, LimitExceededError, NotFound, OptimisticLockConflict, WorkflowCandidateConflict, digest, requireScope } from '../core/identity.js';
import { validator } from '../ontology/model.js';
import { collectDerivedWhereFields, ontologyName, objectRefSchema, type DerivedExpression, type ObjectData, type ObjectRef } from '../ontology/schema.js';
import { Access, PermissionDenied, type Requirement } from './access.js';
import { decodePrincipal, encodePrincipalScopes } from './stored-principal.js';
import { ModelEgressDenied } from './model-egress.js';
import { Database, type Sql } from './database.js';
import { Metadata } from './metadata.js';
import type { PublishedOntology } from './published-ontology.js';
import type { Actions } from './actions.js';
import { Objects } from './objects.js';
import { queryFields, querySchema } from './query-contract.js';
import {
  DEFAULT_PROCESS_MAX_FAN_OUT,
  matchingTransition,
  maxFanOutSchema,
  processRelatedPath,
  relatedProcessObjectsBounded,
  processRuleSchema,
  processStatusSchema,
  processTarget,
  readProcessStatus,
} from './process-automation.js';
import { processTriggerSchema } from './process-trigger.js';
import { processLogTarget } from '../ontology/process-definition.js';
import { documentChunkType } from '../ontology/documents.js';
import { withoutExternalDispatch } from './external-operations.js';
import { processStart, readCommittedTransitions, readProcessTransitions, type ProcessPosition } from './process-logs.js';
import { AgentTargetUnavailable, agentBinding } from './agent-run-egress.js';
import { emitCollapsedNotificationTx, notifySchema, queueNotifications, type QueuedNotification } from './process-notifications.js';
import {
  AUTOMATE_GUARDRAILS_INDEXES,
  AUTOMATE_PLATFORM_DEFAULTS,
  AUTOMATE_PLATFORM_LIMITS,
  STORM_BREAKER_PAUSE_REASON,
  automateGuardrailsTableStatements,
  evaluateRuleGuardrailsTx,
  normalizeRuleGuardrailsOnSave,
  pauseRuleSchema,
  resolveRuleGuardrails,
  resumeRuleSchema,
  ruleGuardrailsInputFields,
} from './automate-guardrails.js';
import { queryFootprint, type ChangeFootprint } from './change-feed.js';
import { latestCommit } from './commit-watermarks.js';
import { authorizeCognitive, cognitiveContextSchema, cognitiveManifest, cognitiveResultSchema, cognitiveStepSchema, workflowMerge, type CognitiveStep } from './cognitive-workflow.js';
import { admitWorkflowLlm, ConfiguredWorkflowRejected, pinWorkflowLlm, resolveQueuedWorkflowLlm } from './configured-workflow.js';
import { workflowLlmOverrideSchema, workflowLlmSchema, type WorkflowLlm, type WorkflowLlmDriver } from './workflow-llm.js';
import { lockEdits } from './scenario-store.js';
import { Scenarios } from './scenarios.js';
import { appendTrace } from './execution-trace.js';
import { createWorkflowCandidateRevisionRecord, initializeWorkflowRevisions, lockWorkflowHead, readRuleWorkflowPublication, readWorkflowPublicationSource,
  readWorkflowRecord, readWorkflowRevision, readWorkflowRevisionWithMeta, readWorkflowRollback, recordWorkflowPublication, retainWorkflowHead,
  rollbackReceipt, saveWorkflowRevision } from './workflow-records.js';
import { errorDiagnostic, retryBackoffSeconds } from './effects.js';
import { isTransientError } from './transient-errors.js';

const MAX_TRIGGER_DEPTH = 8;
const RULE_FAILURE_THRESHOLD = 5;
const WHOLE_PROCESS_COMMIT = '9223372036854775807';
const DEFAULT_IDLE_HEARTBEAT_SECONDS = 600;
const missingRulePublication = 'Rule workflow has no published revision. Ask a definition manager to publish an exact draft revision for this Rule target.';
class RulePublicationRequired extends Conflict {
  constructor() { super(missingRulePublication); }
}

function ruleWorkflowResolution() {
  const mode = foundryEnv('RULE_WORKFLOW_RESOLUTION') ?? 'legacy';
  if (mode !== 'legacy' && mode !== 'published-v1')
    throw new Error('FOUNDRY_RULE_WORKFLOW_RESOLUTION must be legacy or published-v1');
  return mode;
}
function publishedRuleOntologies(mode: ReturnType<typeof ruleWorkflowResolution>) {
  const raw = foundryEnv('RULE_PUBLISHED_WORKFLOW_ONTOLOGIES');
  if (raw === undefined) return new Set<string>();
  if (mode === 'published-v1')
    throw new Error('FOUNDRY_RULE_PUBLISHED_WORKFLOW_ONTOLOGIES requires legacy process-wide resolution');
  return new Set(ontologyName.array().parse(raw.split(',').map(value => value.trim())));
}
function idleRuleHeartbeatSeconds(): number {
  const raw = foundryEnv('RULE_IDLE_HEARTBEAT_SECONDS');
  if (raw === undefined || raw.trim() === '') return DEFAULT_IDLE_HEARTBEAT_SECONDS;
  const parsed = Number(raw);
  if (!Number.isFinite(parsed) || parsed < 0) return DEFAULT_IDLE_HEARTBEAT_SECONDS;
  return Math.floor(parsed);
}
const uuidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

const binding = z.union([
  z.strictObject({ literal: z.unknown() }),
  z.strictObject({ property: z.string().min(1).max(500) }),
  z.strictObject({ object: z.literal(true) }),
  z.strictObject({ step: z.string().min(1).max(80) }),
]);
const relatedEffect = z.strictObject({
  path: processRelatedPath,
  sourceParameter: ontologyName,
  transitionParameter: ontologyName,
  targetParameter: ontologyName,
  maxFanOut: maxFanOutSchema.optional(),
});
const singleAction = z.strictObject({
  action: ontologyName,
  input: z.record(z.string(), binding.refine(value => !('step' in value), 'A direct Action has no previous step')),
  related: relatedEffect.optional(),
});
export const workflowActionStepSchema = z.strictObject({
  name: z.string().min(1).max(80),
  action: z.string().min(1).max(80),
  input: z.record(z.string(), binding),
  skipIfUnrelated: skipIfUnrelatedSchema.optional(),
  when: z.strictObject({
    property: ontologyName,
    equals: z.union([z.string().max(2000), z.number(), z.boolean(), z.null()]),
  }).optional(),
  repeat: z.number().int().min(1).max(5).optional(),
});
const step = workflowActionStepSchema;
type WorkflowStep = z.output<typeof step>;

// Keep the reviewed body intact. Expanded positions are stable Action request IDs, including after retries.
export function executionSteps(steps: WorkflowStep[]): WorkflowStep[] {
  return steps.flatMap(item => Array<WorkflowStep>(item.repeat ?? 1).fill(item));
}

export function authorizeCondition(access: Access, model: PublishedOntology, target: string, item: WorkflowStep) {
  if (item.skipIfUnrelated) authorizeRelated(access, model, target, item);
  if (!item.when) return;
  const field = item.when.property;
  const properties = model.object(target).properties;
  if (!Object.hasOwn(properties, field) || properties[field]?.derived)
    throw new Conflict('Workflow conditions require a stored target property');
  if (!access.property(model, target, field))
    throw new PermissionDenied('Workflow condition property is unavailable');
}

// Objects.read applies row and property policies. A masked or absent field must never behave like null.
export async function matchesCondition(graph: Objects, item: WorkflowStep, object: ObjectData): Promise<boolean> {
  if (item.skipIfUnrelated) return executeRelated(graph, object, item);
  if (!item.when) return true;
  const { property, equals } = item.when;
  if (!Object.hasOwn(object.properties, property) || !await graph.propertyVisible(object.ref, property))
    throw new PermissionDenied('Workflow condition property is unavailable');
  return object.properties[property] === equals;
}
const toolList = z.array(ontologyName).max(20).refine(list => new Set(list).size === list.length, 'Duplicate tool');
export const previewWorkflowStructureSchema = z.strictObject({
  workflowId: z.uuid().transform(id => id.toLowerCase()),
  baseRevision: z.number().int().positive().max(2_147_483_647),
  steps: z.array(step).max(20).optional(),
  actions: toolList.optional(),
  functions: toolList.optional(),
  scenario: z.strictObject({ id: z.uuid(), revision: z.number().int().positive(), object: objectRefSchema }).optional(),
}).refine(edit => edit.steps !== undefined || edit.actions !== undefined || edit.functions !== undefined,
  'Provide an ordered list of steps or proposal tools');
export const stageWorkflowStructureSchema = previewWorkflowStructureSchema.safeExtend({
  expectedStructureDigest: z.string().regex(/^[a-f0-9]{64}$/),
});

export const configuredWorkflowSchema = z.strictObject({
  id: z.uuid().optional(),
  revision: z.number().int().min(0).default(0),
  name: z.string().min(1).max(200),
  description: z.string().max(2000).default(''),
  steps: z.array(step).max(20),
  proposal: cognitiveStepSchema.optional(),
}).superRefine((workflow, context) => {
  if (!workflow.steps.length && !workflow.proposal)
    context.addIssue({ code: 'custom', message: 'Workflow requires at least one step', path: ['steps'] });
  if (workflow.steps.reduce((count, item) => count + (item.repeat ?? 1), 0) > 20)
    context.addIssue({ code: 'custom', message: 'Workflow exceeds 20 expanded steps', path: ['steps'] });
  const previous = new Set<string>(), conditional = new Set<string>();
  workflow.steps.forEach((item, index) => {
    if (item.skipIfUnrelated && (workflow.steps.length !== 1 || item.when || item.repeat !== undefined || workflow.proposal))
      context.addIssue({ code: 'custom', message: 'A related guard requires one unconditional Action', path: ['steps', index] });
    if (previous.has(item.name)) {
      context.addIssue({ code: 'custom', message: 'Workflow step names must be unique', path: ['steps', index, 'name'] });
    }
    for (const [parameter, binding] of Object.entries(item.input)) {
      if ('step' in binding && (!previous.has(binding.step) || conditional.has(binding.step))) {
        context.addIssue({
          code: 'custom', message: 'Step bindings must reference a prior named step that cannot be skipped',
          path: ['steps', index, 'input', parameter],
        });
      }
    }
    previous.add(item.name);
    if (item.when) conditional.add(item.name);
  });
});
export const workflowSchema = configuredWorkflowSchema.superRefine((workflow, context) => {
  if (workflow.proposal?.llm !== undefined)
    context.addIssue({ code: 'custom', message: 'Workflow step llm configuration is unsupported by this runtime', path: ['proposal', 'llm'] });
});
const baseRule = z.strictObject({
  id: z.uuid().optional(),
  revision: z.number().int().min(0).default(0),
  name: z.string().min(1).max(200),
  workflow: z.uuid(),
  enabled: z.boolean().default(false),
  maxFanOut: maxFanOutSchema.optional(),
  ...ruleGuardrailsInputFields,
});
const ruleQuerySchema = querySchema.omit({ cursor: true, limit: true, select: true });
/** Object-set and time rules wake every 30s. Only clocks need a fresh query on an unchanged journal. */
const objectRuleSeconds = 30;
/** An object-set rule re-reads its whole set at least this often, besides the changes it consumes. */
const reconcileSeconds = 600;
// A live field watch can observe the normal object-set limit, but one scan may request at most this many runs.
const fieldMatchLimit = 100;
const objectMatchLimit = 10000;
const onModified = z.strictObject({
  watch: z.array(z.strictObject({
    path: z.array(ontologyName).max(3).default([]),
    properties: z.array(ontologyName).min(1).max(12),
    maxFanOut: maxFanOutSchema.optional(),
  })).min(1).max(12),
  includeAdded: z.boolean().default(false),
});
function validClock(rule: { dueAt?: unknown; query?: z.output<typeof ruleQuerySchema>; onModified?: unknown; onRemoved?: boolean }) {
  return !rule.dueAt || !!rule.query && !rule.query.asOf && !rule.query.from && !rule.onModified && rule.onRemoved === undefined;
}
const clockCondition = 'Due time requires a live root query without change or removal triggers';
const objectRule = baseRule.extend({
  query: ruleQuerySchema, onModified: onModified.optional(), onRemoved: z.boolean().optional(), dueAt: dueAtSchema.optional(),
}).refine(validClock, clockCondition);
const processRule = z.union([
  baseRule.extend({ process: processRuleSchema }),
  baseRule.omit({ workflow:true }).extend({ process:processRuleSchema, effect:singleAction, replayFrom: z.string().regex(/^\d{1,19}$/).optional() }),
  // A notification to the rule's owner, instead of a workflow or an Action.
  baseRule.omit({ workflow:true }).extend({ process:processRuleSchema, notify:notifySchema }),
]);
const ruleSchema = z.union([objectRule, processRule]);
export const saveRuleSchema = baseRule.extend({
  workflow: z.uuid().optional(), effect: singleAction.optional(), notify: notifySchema.optional(),
  query: ruleQuerySchema.optional(), onModified: onModified.optional(), onRemoved: z.boolean().optional(), replayFrom: z.string().regex(/^\d{1,19}$/).optional(),
  process: processRuleSchema.optional(), dueAt: dueAtSchema.optional(),
}).refine(validClock, clockCondition).refine(rule => Boolean(rule.query) !== Boolean(rule.process), 'Select one object query or process transition condition')
  .refine(rule => !rule.notify || !rule.workflow && !rule.effect && !!rule.process,
    'A notification rule needs a process condition, without a workflow or an Action')
  .refine(rule => !!rule.notify || Boolean(rule.workflow) !== Boolean(rule.effect) && (!rule.effect || !!rule.process),
    'Select a saved workflow or a single Action for a process trigger')
  .refine(rule => rule.replayFrom === undefined || !!rule.effect?.related, 'Replay requires a related-object Action')
  .refine(rule => rule.onModified === undefined || !!rule.query, 'Field changes require an object-set rule')
  .refine(rule => rule.onRemoved === undefined || !!rule.query, 'Object removal triggers require an object-set rule');
export const processBindingsSchema = z.strictObject({
  type: ontologyName, cursor: z.uuid().optional(),
});
export const runWorkflowSchema = z.strictObject({
  workflow: z.uuid(),
  object: objectRefSchema,
  requestId: z.string().min(1).max(128),
});

export const positiveRevisionInputSchema = z.union([
  z.number().int().positive().max(2_147_483_647),
  z.string().regex(/^[1-9][0-9]{0,9}$/).transform(value => Number(value)).refine(value => value <= 2_147_483_647, 'Revision exceeds maximum'),
]);

export const candidateStepConfigSchema = z.strictObject({
  stepId: z.string().min(1).max(80).optional(),
  llm: workflowLlmOverrideSchema.optional(),
  goal: z.string().trim().min(1).max(2000).optional(),
}).refine(
  config => config.llm !== undefined || config.goal !== undefined,
  'Candidate step configuration must modify llm or goal',
);

export const createWorkflowCandidateSchema = z.strictObject({
  workflowId: z.uuid().transform(id => id.toLowerCase()),
  baseRevision: positiveRevisionInputSchema,
  candidateStepConfig: candidateStepConfigSchema,
  sourceRef: z.string().min(1).max(200).optional(),
});

export const publishWorkflowCandidateSchema = z.strictObject({
  workflowId: z.uuid().transform(id => id.toLowerCase()),
  baseRevision: positiveRevisionInputSchema,
  candidateRevision: positiveRevisionInputSchema.optional(),
  candidateStepConfig: candidateStepConfigSchema.optional(),
  targetType: ontologyName.optional(),
  expectedBodyDigest: z.string().regex(/^[a-f0-9]{64}$/i).transform(v => v.toLowerCase()).optional(),
  expectedConfigDigest: z.string().regex(/^[a-f0-9]{64}$/i).transform(v => v.toLowerCase()).optional(),
  sourceRef: z.string().min(1).max(200).optional(),
}).refine(
  input => input.candidateRevision !== undefined || input.candidateStepConfig !== undefined,
  'Publishing a workflow candidate requires candidateRevision or candidateStepConfig',
);

/**
 * Deterministic RFC 8785 JCS (`mdn-jcs-v1`) digest of a workflow cognitive step configuration.
 * Identical across candidate staging, offline trial receipts, candidate publishing, and revision readback.
 */
export function computeWorkflowConfigDigest(
  proposal: Pick<CognitiveStep, 'name' | 'goal' | 'llm'>,
): string {
  return jcsDigest({
    stepName: proposal.name,
    goal: proposal.goal,
    llm: proposal.llm
      ? {
          model: { provider: proposal.llm.model.provider, name: proposal.llm.model.name },
          systemPrompt: proposal.llm.systemPrompt,
          ...(proposal.llm.noToolReminder !== undefined ? { noToolReminder: proposal.llm.noToolReminder } : {}),
        }
      : null,
  });
}

/** Safely extracts the canonical JCS `configDigest` from a persisted workflow body if it has a cognitive proposal. */
export function tryComputeWorkflowConfigDigest(body: unknown): string | null {
  if (!body || typeof body !== 'object') return null;
  const rawProposal = (body as { proposal?: unknown }).proposal;
  if (!rawProposal) return null;
  const parsed = cognitiveStepSchema.safeParse(rawProposal);
  return parsed.success ? computeWorkflowConfigDigest(parsed.data) : null;
}

export function mergeWorkflowLlmOverride(
  baseLlm: WorkflowLlm | undefined,
  override: z.output<typeof workflowLlmOverrideSchema> | undefined,
): WorkflowLlm | undefined {
  if (!override) return baseLlm;
  const model = override.model ?? baseLlm?.model;
  const systemPrompt = override.systemPrompt ?? baseLlm?.systemPrompt;
  const noToolReminder = override.noToolReminder === null
    ? undefined
    : (override.noToolReminder !== undefined ? override.noToolReminder : baseLlm?.noToolReminder);
  if (!model || systemPrompt === undefined) {
    throw new InvalidInput('Candidate llm configuration requires both model and systemPrompt');
  }
  return workflowLlmSchema.parse({
    model,
    systemPrompt,
    ...(noToolReminder !== undefined ? { noToolReminder } : {}),
  });
}

export function assertOnlyCognitiveConfigChanged(
  baseDefinition: z.output<typeof configuredWorkflowSchema>,
  candidateDefinition: z.output<typeof configuredWorkflowSchema>,
) {
  if (!baseDefinition.proposal || !candidateDefinition.proposal) {
    throw new WorkflowCandidateConflict('structural_change_forbidden', 'Workflow candidate requires a cognitive proposal step');
  }
  const stripEditable = (def: z.output<typeof configuredWorkflowSchema>) => {
    const { proposal, revision: _rev, ...rest } = def;
    const { llm: _llm, goal: _goal, ...proposalStructure } = proposal!;
    return { ...rest, proposalStructure };
  };
  if (digest(stripEditable(baseDefinition)) !== digest(stripEditable(candidateDefinition))) {
    throw new WorkflowCandidateConflict(
      'structural_change_forbidden',
      'Workflow candidate may only change cognitive step llm or goal configuration',
    );
  }
}

export function buildCandidateWorkflowBody(
  rawBaseBody: unknown,
  candidateStepConfig: z.output<typeof candidateStepConfigSchema>,
): {
  baseDefinition: z.output<typeof configuredWorkflowSchema>;
  candidateBody: Record<string, unknown>;
  candidateDefinition: z.output<typeof configuredWorkflowSchema>;
} {
  const baseDefinition = configuredWorkflowSchema.parse(rawBaseBody);
  if (!baseDefinition.proposal) {
    throw new WorkflowCandidateConflict(
      'structural_change_forbidden',
      'Workflow has no cognitive proposal step to evolve',
    );
  }
  if (candidateStepConfig.stepId && candidateStepConfig.stepId !== baseDefinition.proposal.name) {
    throw new WorkflowCandidateConflict(
      'candidate_mismatch',
      `Candidate stepId "${candidateStepConfig.stepId}" does not match workflow proposal step "${baseDefinition.proposal.name}"`,
    );
  }
  const mergedLlm = mergeWorkflowLlmOverride(baseDefinition.proposal.llm, candidateStepConfig.llm);
  const nextProposal: CognitiveStep = {
    ...baseDefinition.proposal,
    ...(candidateStepConfig.goal !== undefined ? { goal: candidateStepConfig.goal } : {}),
    ...(mergedLlm !== undefined ? { llm: mergedLlm } : {}),
  };
  if (mergedLlm === undefined) {
    delete nextProposal.llm;
  }
  const clonedBase = structuredClone(rawBaseBody) as Record<string, unknown>;
  const candidateBody: Record<string, unknown> = {
    ...clonedBase,
    proposal: nextProposal,
  };
  const candidateDefinition = configuredWorkflowSchema.parse(candidateBody);
  assertOnlyCognitiveConfigChanged(baseDefinition, candidateDefinition);
  return { baseDefinition, candidateBody, candidateDefinition };
}

export const publishWorkflowSchema = z.strictObject({
  id:z.uuid(), revision:z.number().int().positive(), targetType:ontologyName,
});
export const rollbackWorkflowSchema = publishWorkflowSchema.extend({
  expectedGeneration: z.string().regex(/^(0|[1-9][0-9]{0,18})$/),
  requestId: z.uuid().transform(id => id.toLowerCase()),
});
const rebindPublishedWorkflowSchema = publishWorkflowSchema.extend({
  expectedGeneration: rollbackWorkflowSchema.shape.expectedGeneration,
  expectedRelease: z.string().regex(/^[0-9a-f]{64}$/),
});
export const withdrawWorkflowSchema = z.strictObject({id:z.uuid(), revision:z.number().int().positive()});
export const runPublishedWorkflowSchema = runWorkflowSchema.extend({revision:z.number().int().positive()});
type PublishedWorkflowRow = {
  id: string; published_body: unknown; published_revision: number; published_release: string; published_target: string;
};
type RuleWorkflowPublication = PublishedWorkflowRow & { publication_generation: string };
export const automationPreviewSchema = z.strictObject({
  rule: z.uuid(), revision: z.number().int().positive(),
  scenarios: z.array(z.strictObject({id:z.uuid(), revision:z.number().int().positive()})).min(1).max(6),
  elapsedSeconds: z.number().int().min(0).max(31*86400).default(0),
}).refine(input=>new Set(input.scenarios.map(item=>item.id)).size===input.scenarios.length, 'Select distinct Scenarios');

export function bindWorkflowInput(item: z.output<typeof step>, object: ObjectData, previousResults: Map<string,ObjectRef>) {
  return Object.fromEntries(Object.entries(item.input).map(([key,binding]) => {
    if ('literal' in binding) return [key,binding.literal];
    if ('object' in binding) return [key,object.ref];
    if ('step' in binding) return [key,previousResults.get(binding.step)!];
    if (binding.property === '$revision') return [key,object.revision];
    let value: unknown = object.properties;
    for (const field of binding.property.split('.'))
      value=value&&typeof value==='object'&&Object.hasOwn(value,field)?Reflect.get(value,field):undefined;
    return [key,value];
  }));
}

type FieldWatch = z.output<typeof onModified>['watch'];

function validateFieldWatch(graph: Objects, type: string, watches?: FieldWatch) {
  for (const watch of watches ?? []) {
    const target = watch.path.reduce((current, link) => {
      const navigation = graph.model.navigation(current, link);
      graph.access.definition(graph.model, 'link', navigation.link);
      graph.access.readMetadata(graph.model, navigation.target);
      return navigation.target;
    }, type);
    const properties = graph.model.object(target).properties;
    if (watch.properties.some(field => !properties[field] || properties[field]!.derived))
      throw new Conflict('Watch stored ontology properties on the selected relationship path');
    if (watch.properties.some(field => !graph.access.property(graph.model, target, field)))
      throw new PermissionDenied('A watched field is unavailable');
  }
}

async function fieldWatchSnapshot(
  graph: Objects,
  root: ObjectData,
  watches: FieldWatch,
  context?: { ruleId?: string; defaultMaxFanOut?: number; rootVisibility?: ReadonlyMap<string, boolean> },
): Promise<{ digest: string; touchedRefs: ObjectRef[] }> {
  const snapshots = [];
  const touchedRefs: ObjectRef[] = [];
  for (const watch of watches) {
    const entries = [];
    let targets: ObjectRef[] = [root.ref];
    if (watch.path.length) {
      const effectiveMaxFanOut = watch.maxFanOut ?? context?.defaultMaxFanOut ?? DEFAULT_PROCESS_MAX_FAN_OUT;
      const related = await relatedProcessObjectsBounded(graph, root.ref, watch.path, { maxFanOut: effectiveMaxFanOut });
      targets = related.targets;
      touchedRefs.push(...targets);
      if (related.truncated) {
        console.warn(JSON.stringify({
          event: 'automation_related_fanout_truncated',
          scope: 'field_watch',
          ...(context?.ruleId ? { ruleId: context.ruleId } : {}),
          owner: graph.owner,
          ontology: graph.model.document.id,
          source: root.ref,
          path: watch.path,
          maxFanOut: related.maxFanOut,
          returned: targets.length,
        }));
      }
    }
    for (const target of targets) {
      const item = watch.path.length ? await graph.read(target) : root;
      const values = [];
      for (const field of watch.properties) {
        const visible = watch.path.length ? undefined : context?.rootVisibility?.get(digest([item.ref, field]));
        if (!(visible ?? await graph.propertyVisible(item.ref, field))) throw new PermissionDenied('A watched field is unavailable');
        values.push(Object.hasOwn(item.properties, field) ? { value: item.properties[field] } : {});
      }
      entries.push({ ref: item.ref, values });
    }
    snapshots.push(entries.sort((a, b) => digest(a.ref).localeCompare(digest(b.ref))));
  }
  return { digest: digest(snapshots), touchedRefs };
}

async function fieldWatchDigest(
  graph: Objects,
  root: ObjectData,
  watches: FieldWatch,
  context?: { ruleId?: string; defaultMaxFanOut?: number },
) {
  return (await fieldWatchSnapshot(graph, root, watches, context)).digest;
}

function collectDerivedLinkedPaths(
  model: PublishedOntology,
  query: z.output<typeof ruleQuerySchema>,
  rootType: string,
): string[][] {
  const paths: string[][] = [];
  const seenProps = new Set<string>();
  const seenPaths = new Set<string>();
  const visitExpr = (type: string, node: DerivedExpression) => {
    if (node.op === 'literal') return;
    if (node.op === 'property' || node.op === 'timeseries') {
      visitProp(type, node.property.split('.')[0]!);
      return;
    }
    if (node.op === 'linked') {
      const linkNames: string[] = [];
      let target = type;
      for (const step of node.path) {
        const nav = model.navigation(target, step.link, step.as ?? target);
        linkNames.push(step.link);
        target = nav.target;
      }
      const key = JSON.stringify(linkNames);
      if (linkNames.length && !seenPaths.has(key)) {
        seenPaths.add(key);
        paths.push(linkNames);
      }
      if (node.where) {
        for (const field of collectDerivedWhereFields(node.where)) {
          visitProp(target, field.split('.')[0]!);
        }
      }
      if (node.property) visitProp(target, node.property.split('.')[0]!);
      return;
    }
    if (node.op === 'coalesce') {
      visitExpr(type, node.value);
      visitExpr(type, node.fallback);
      return;
    }
    if (node.op === 'case') {
      for (const b of node.branches) {
        visitExpr(type, b.when);
        visitExpr(type, b.then);
      }
      visitExpr(type, node.else);
      return;
    }
    visitExpr(type, node.left);
    visitExpr(type, node.right);
  };
  const visitProp = (type: string, prop: string) => {
    const key = `${type}.${prop}`;
    if (seenProps.has(key)) return;
    seenProps.add(key);
    const derived = model.objects.get(type)?.properties[prop]?.derived;
    if (derived) visitExpr(type, derived);
  };
  const view = query.type;
  for (const field of queryFields(query)) {
    const name = field.split('.')[0]!;
    const actual = rootType === view ? name : model.propertyName(rootType, view, name);
    if (actual !== undefined) visitProp(rootType, actual);
  }
  return paths;
}

async function latestCommitForScopes(db: Database, scopes: readonly string[], client: Sql): Promise<string> {
  if (!scopes.length) return '0';
  const { rows: [row] } = await db.query<{ commit: string }>(
    `SELECT coalesce(max(commit_seq),0)::text AS commit FROM ${db.schema}.change_commits WHERE owner=ANY($1::text[])`,
    [[...scopes]],
    client,
  );
  return String(row!.commit);
}

async function latestCommitForActorScope(db: Database, actorOwner: string, owner: string): Promise<string> {
  if (owner === 'shared:public') {
    return latestCommitForScopes(db, ['shared:public'], db.pool);
  }
  if (owner.startsWith('org:')) {
    return latestCommitForScopes(db, [owner, 'shared:public'], db.pool);
  }
  const { rows: [row] } = await db.query<{ commit: string }>(
    `SELECT coalesce(max(commit_seq),0)::text AS commit
     FROM ${db.schema}.change_commits
     WHERE owner = ANY(
       ARRAY[$1::text, 'shared:public'] || COALESCE(
         ARRAY(
           SELECT 'org:' || o.id
           FROM ${db.schema}.organizations o
           JOIN ${db.schema}.organization_members m ON m.organization_id = o.id
           WHERE m.member_owner = $2 AND o.status = 'active'
         ),
         '{}'::text[]
       )
     )`,
    [owner, actorOwner],
  );
  return String(row!.commit);
}

async function changedObjectsForScopes(
  db: Database,
  scopes: readonly string[],
  projection: string,
  types: readonly string[],
  client: Sql,
  after: string,
  through: string,
  limits: { commits?: number; objects?: number } = {},
) {
  const commits = limits.commits ?? 500, objects = limits.objects ?? 1000;
  if (!scopes.length) return { refs: [] as ObjectRef[], end: through };
  const { rows } = await db.query(`WITH commits AS (
      SELECT owner, commit_seq, xact FROM ${db.schema}.change_commits
      WHERE owner=ANY($1::text[]) AND commit_seq>$2::bigint AND commit_seq<=$3::bigint
      ORDER BY commit_seq LIMIT $4
    )
    SELECT (SELECT max(commit_seq) FROM commits)::text AS "windowEnd",
           (SELECT count(*) FROM commits)::int AS "commitCount",
           changed.type, changed.id
    FROM (SELECT 1) one LEFT JOIN LATERAL (
      SELECT DISTINCT h.type, h.id FROM commits c CROSS JOIN LATERAL (
        SELECT h.type, h.id FROM ${db.schema}.edit_history h
        WHERE h.xact=c.xact AND h.xact IS NOT NULL AND h.owner=c.owner AND h.type=ANY($5::text[]) AND h.projection=$6 LIMIT 100000
      ) h
      LIMIT $7
    ) changed ON true`, [[...scopes], after, through, commits, types, projection, objects + 1], client);
  const end = rows[0]!.commitCount < commits ? through : String(rows[0]!.windowEnd ?? through);
  const changed: ObjectRef[] = rows.filter(row => row.type !== null).map(row => ({ type: String(row.type), id: String(row.id) }));
  return { refs: changed.length > objects ? undefined : changed, end };
}

async function footprintChangedForScopes(
  db: Database,
  scopes: readonly string[],
  footprint: ChangeFootprint,
  client: Sql,
  after: string,
  through: string,
  commits = 500,
) {
  if (!scopes.length) return { changed: false, end: through };
  const { rows: [row] } = await db.query(`WITH commits AS (
      SELECT owner, commit_seq, xact FROM ${db.schema}.change_commits
      WHERE owner=ANY($1::text[]) AND commit_seq>$2::bigint AND commit_seq<=$3::bigint
      ORDER BY commit_seq LIMIT $4
    )
    SELECT (SELECT max(commit_seq) FROM commits)::text AS "windowEnd",
           (SELECT count(*) FROM commits)::int AS "commitCount",
      EXISTS (SELECT 1 FROM commits c WHERE
        EXISTS (SELECT 1 FROM ${db.schema}.edit_history h WHERE h.xact=c.xact AND h.xact IS NOT NULL AND h.owner=c.owner AND h.type=ANY($5::text[]) LIMIT 1)
        OR EXISTS (SELECT 1 FROM ${db.schema}.link_history l WHERE l.xact=c.xact AND l.owner=c.owner AND l.type=ANY($6::text[]) LIMIT 1)) AS changed`,
    [[...scopes], after, through, commits, footprint.types, footprint.links], client);
  return { changed: Boolean(row!.changed), end: row!.commitCount < commits ? through : String(row!.windowEnd ?? through) };
}

export async function initializeAutomation(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.workflows(id uuid PRIMARY KEY,owner text NOT NULL,ontology text NOT NULL,name text NOT NULL,body jsonb NOT NULL,revision integer NOT NULL);
    ALTER TABLE ${db.schema}.workflows ADD COLUMN IF NOT EXISTS published_body jsonb,
      ADD COLUMN IF NOT EXISTS published_revision integer,
      ADD COLUMN IF NOT EXISTS published_release text,
      ADD COLUMN IF NOT EXISTS published_target text;
    CREATE TABLE IF NOT EXISTS ${db.schema}.object_rules(id uuid PRIMARY KEY,owner text NOT NULL,ontology text NOT NULL,name text NOT NULL,body jsonb NOT NULL,revision integer NOT NULL,enabled boolean NOT NULL DEFAULT false,last_scan timestamptz,error text);
    ALTER TABLE ${db.schema}.object_rules ADD COLUMN IF NOT EXISTS scopes jsonb;
    ALTER TABLE ${db.schema}.object_rules ADD COLUMN IF NOT EXISTS process_cursor bigint;
    -- A process rule's position is (process_commit, process_cursor); commit 0 is history from before the commit journal.
    ALTER TABLE ${db.schema}.object_rules ADD COLUMN IF NOT EXISTS process_commit bigint NOT NULL DEFAULT 0;
    ALTER TABLE ${db.schema}.object_rules ADD COLUMN IF NOT EXISTS effect_release text REFERENCES ${db.schema}.releases(digest);
    -- An object-set rule's position: the last commit it consumed (NULL until its first full evaluation), and the
    -- publication, visibility and time of its last full evaluation.
    ALTER TABLE ${db.schema}.object_rules ADD COLUMN IF NOT EXISTS match_commit bigint;
    ALTER TABLE ${db.schema}.object_rules ADD COLUMN IF NOT EXISTS match_release text;
    ALTER TABLE ${db.schema}.object_rules ADD COLUMN IF NOT EXISTS match_visibility text;
    ALTER TABLE ${db.schema}.object_rules ADD COLUMN IF NOT EXISTS match_reconciled_at timestamptz;
    ALTER TABLE ${db.schema}.object_rules ADD COLUMN IF NOT EXISTS consecutive_failures integer NOT NULL DEFAULT 0;
    ALTER TABLE ${db.schema}.object_rules ADD COLUMN IF NOT EXISTS actor_owner text;
    ALTER TABLE ${db.schema}.object_rules ADD COLUMN IF NOT EXISTS client_id text, ADD COLUMN IF NOT EXISTS member_access boolean;
    ALTER TABLE ${db.schema}.object_rules ADD COLUMN IF NOT EXISTS status text NOT NULL DEFAULT 'active';
    ALTER TABLE ${db.schema}.object_rules ADD COLUMN IF NOT EXISTS pause_reason text;
    ALTER TABLE ${db.schema}.object_rules ADD COLUMN IF NOT EXISTS paused_at timestamptz;
    ALTER TABLE ${db.schema}.object_rules ADD COLUMN IF NOT EXISTS storm_metrics jsonb;
    UPDATE ${db.schema}.object_rules SET enabled=false,error='Re-save the rule to record its original authorization scopes' WHERE scopes IS NULL AND enabled;
    CREATE TABLE IF NOT EXISTS ${db.schema}.rule_matches(rule_id uuid NOT NULL REFERENCES ${db.schema}.object_rules(id),type text NOT NULL,id text NOT NULL,matched boolean NOT NULL,revision bigint NOT NULL,PRIMARY KEY(rule_id,type,id));
    ALTER TABLE ${db.schema}.rule_matches ADD COLUMN IF NOT EXISTS generation bigint NOT NULL DEFAULT 0;
    ALTER TABLE ${db.schema}.rule_matches ADD COLUMN IF NOT EXISTS observed_digest text;
    CREATE TABLE IF NOT EXISTS ${db.schema}.workflow_runs(id uuid PRIMARY KEY,owner text NOT NULL,ontology text NOT NULL,release text NOT NULL REFERENCES ${db.schema}.releases(digest),request_id text NOT NULL,digest text NOT NULL,workflow_id uuid NOT NULL REFERENCES ${db.schema}.workflows(id),body jsonb NOT NULL,object_ref jsonb NOT NULL,scopes jsonb NOT NULL,step integer NOT NULL DEFAULT 0,state text NOT NULL DEFAULT 'pending',error text,token uuid,lease_until timestamptz,results jsonb NOT NULL DEFAULT '[]',created_at timestamptz NOT NULL DEFAULT now(),updated_at timestamptz NOT NULL DEFAULT now(),UNIQUE(owner,request_id));
    ALTER TABLE ${db.schema}.workflow_runs ALTER COLUMN workflow_id DROP NOT NULL;
    ALTER TABLE ${db.schema}.workflow_runs ADD COLUMN IF NOT EXISTS rule_id uuid;
    ALTER TABLE ${db.schema}.workflow_runs ADD COLUMN IF NOT EXISTS available_at timestamptz NOT NULL DEFAULT now();
    ALTER TABLE ${db.schema}.workflow_runs ADD COLUMN IF NOT EXISTS process_trigger jsonb;
    ALTER TABLE ${db.schema}.workflow_runs ADD COLUMN IF NOT EXISTS proposal_task uuid;
    ALTER TABLE ${db.schema}.workflow_runs ADD COLUMN IF NOT EXISTS proposal_scenario uuid;
    ALTER TABLE ${db.schema}.workflow_runs ADD COLUMN IF NOT EXISTS proposal_deadline timestamptz;
    ALTER TABLE ${db.schema}.workflow_runs ADD COLUMN IF NOT EXISTS attempts integer NOT NULL DEFAULT 0;
    ALTER TABLE ${db.schema}.workflow_runs ADD COLUMN IF NOT EXISTS max_attempts integer NOT NULL DEFAULT 3;
    ALTER TABLE ${db.schema}.workflow_runs ADD COLUMN IF NOT EXISTS trigger_depth integer NOT NULL DEFAULT 0;
    ALTER TABLE ${db.schema}.workflow_runs ADD COLUMN IF NOT EXISTS actor_owner text;
    ALTER TABLE ${db.schema}.workflow_runs ADD COLUMN IF NOT EXISTS workflow_revision integer;
    ALTER TABLE ${db.schema}.workflow_runs ADD COLUMN IF NOT EXISTS workflow_llm_digest text;
    ALTER TABLE ${db.schema}.workflow_runs ADD COLUMN IF NOT EXISTS publication_generation bigint;
    CREATE INDEX IF NOT EXISTS workflow_runs_publication ON ${db.schema}.workflow_runs
      (owner, ontology, workflow_id, publication_generation) WHERE publication_generation IS NOT NULL;
    ALTER TABLE ${db.schema}.tasks ADD COLUMN IF NOT EXISTS cognitive_context jsonb;
    ALTER TABLE ${db.schema}.tasks ADD COLUMN IF NOT EXISTS cognitive_evidence jsonb;
    ALTER TABLE ${db.schema}.tasks ADD COLUMN IF NOT EXISTS cognitive_tool_calls integer NOT NULL DEFAULT 0;
    ALTER TABLE ${db.schema}.tasks ADD COLUMN IF NOT EXISTS attempts integer NOT NULL DEFAULT 0;
    ALTER TABLE ${db.schema}.tasks ADD COLUMN IF NOT EXISTS max_attempts integer NOT NULL DEFAULT 3;
    CREATE TABLE IF NOT EXISTS ${db.schema}.workflow_steps(run_id uuid NOT NULL REFERENCES ${db.schema}.workflow_runs(id),position integer NOT NULL,
      action text NOT NULL,input jsonb NOT NULL,requirements jsonb NOT NULL,request_id text NOT NULL,result jsonb,completed_at timestamptz,
      PRIMARY KEY(run_id,position));
    ALTER TABLE ${db.schema}.workflow_steps ADD COLUMN IF NOT EXISTS read_markings jsonb;
    CREATE INDEX IF NOT EXISTS workflow_runs_queue ON ${db.schema}.workflow_runs(state,created_at);
    CREATE INDEX IF NOT EXISTS workflow_runs_owner_fairness ON ${db.schema}.workflow_runs(owner,updated_at DESC) WHERE attempts>0;
    CREATE INDEX IF NOT EXISTS workflow_runs_process_rule ON ${db.schema}.workflow_runs
      (owner,ontology,(process_trigger->>'ruleId'),(process_trigger->>'revision'),created_at DESC,id DESC)
      WHERE process_trigger IS NOT NULL;
    CREATE INDEX IF NOT EXISTS workflow_runs_due ON ${db.schema}.workflow_runs(available_at) WHERE state='pending';
    CREATE INDEX IF NOT EXISTS workflow_runs_rule_inflight_idx ON ${db.schema}.workflow_runs(rule_id) WHERE state='working' AND rule_id IS NOT NULL;
    ALTER TABLE IF EXISTS ${db.schema}.scheduled_actions ADD COLUMN IF NOT EXISTS trigger_depth integer;
    ALTER TABLE IF EXISTS ${db.schema}.scheduled_actions ADD COLUMN IF NOT EXISTS parent_workflow_run_id uuid;`);
  for (const stmt of automateGuardrailsTableStatements(db.schema)) {
    await db.query(stmt);
  }
  await db.query(`ALTER TABLE ${db.schema}.automation_rule_trigger_events ADD COLUMN IF NOT EXISTS admitted boolean NOT NULL DEFAULT true`);
  for (const idx of AUTOMATE_GUARDRAILS_INDEXES) {
    await db.query(`CREATE INDEX IF NOT EXISTS ${idx.name} ON ${db.schema}.${idx.table} ${idx.definition}`);
  }
  await initializeWorkflowRevisions(db);
}
const failureMessage =
  'Workflow execution failed; check current permissions, publication and Action input before retrying';
class MissingFrozenSecurityContext extends Conflict {}
class ProcessTriggerInactive extends Conflict {}
class RulePausedError extends Conflict {}
const missingSecurityContextMessage =
  'Frozen input security context is unavailable; submit a new workflow run';
const revisionMatches = (id: string | undefined, revision: number) => {
  if (id ? revision < 1 : revision !== 0)
    throw new Conflict('Updates require the current revision; creates use revision zero');
};
type ProcessTrigger = z.output<typeof processTriggerSchema>;
type RuleIdleCheck = {
  revision: number;
  checkedMonoMs: number;
  notifiedAt: string | null;
  securityEpoch: string | null;
  lastScanUs: string | null;
};
type RuleScanCas = {
  revision: number;
  lastScanUs: string | null;
  process: boolean;
  processCommit: string;
  processCursor: string | null;
  matchCommit: string | null;
  matchRelease: string | null;
  matchReconciledAtUs: string | null;
};
type MatchUpsertIntent = {
  type: string;
  id: string;
  revision: number;
  generation: number;
  observedDigest: string | null;
};
type MatchUnmatchIntent = {
  type: string;
  id: string;
  generation: number | null;
};
type WorkflowRunIntent = {
  id: string;
  owner: string;
  actorOwner: string;
  ontology: string;
  release: string;
  requestId: string;
  fingerprint: string;
  workflowId: string | null;
  body: z.output<typeof workflowSchema>;
  objectRef: ObjectRef;
  scopes: string;
  availableAt: Date | null;
  processTrigger: ProcessTrigger | null;
  triggerDepth: number;
};
type RuleScanMutations = {
  matchesToUpsert: MatchUpsertIntent[];
  matchesToUnmatch: MatchUnmatchIntent[];
  runsToInsert: WorkflowRunIntent[];
  notificationsToInsert: QueuedNotification[];
  checkMatchLimit?: number;
  setLastScan: 'now' | 'null' | 'keep';
  matchCommit?: string;
  matchRelease?: string;
  matchVisibility?: string;
  setReconciledAt?: boolean;
  processCommit?: string;
  processCursor?: string;
  moreBacklog?: boolean;
};
type RuleScanPlan = RuleScanMutations & {
  release: string;
  visibilityDigest: string;
  requirements: Requirement[];
  requiresWriteScope: boolean;
  access: Access;
  publication?: RuleWorkflowPublication;
};
export class Automation {
  private readonly ruleWorkflowResolution = ruleWorkflowResolution();
  private readonly publishedRuleOntologies = publishedRuleOntologies(this.ruleWorkflowResolution);
  private readonly objectRuleIdleChecks = new Map<string, RuleIdleCheck>();
  private readonly processRuleIdleChecks = new Map<string, RuleIdleCheck>();
  constructor(
    private readonly db: Database,
    private readonly metadata: Metadata,
    private readonly actions: Actions,
    private readonly workflowLlmDriver?: WorkflowLlmDriver,
  ) {}
  get workflowInputSchema() {
    return this.workflowLlmDriver && this.ruleWorkflowResolution === 'published-v1' ? configuredWorkflowSchema : workflowSchema;
  }
  get workflowHistoryEnabled() {
    return this.ruleWorkflowResolution === 'published-v1';
  }
  private usesPublishedRuleWorkflow(ontology: string) {
    return this.ruleWorkflowResolution === 'published-v1' || this.publishedRuleOntologies.has(ontology);
  }
  private authorize(access: Access, model: PublishedOntology, steps: z.infer<typeof step>[]) {
    for (const item of steps) {
      model.action(item.action);
      access.action(model, item.action);
    }
  }
  private async active(model: PublishedOntology, client: Sql) {
    if (
      model.scenario ||
      (await this.metadata.active(model.document.id, client, true)).release !== model.release
    )
      throw new Conflict('Automation requires the current live publication');
  }
  async workflow(access: Access, model: PublishedOntology, raw: unknown, transaction?: Sql) {
    requireScope(access.principal, 'ontology:write');
    const input = this.workflowInputSchema.parse(raw);
    if (input.steps.some(s => s.skipIfUnrelated)) throw new Conflict('Related guards require graph promotion');
    revisionMatches(input.id, input.revision);
    await access.refresh(transaction);
    access.require(model.document.id, 'view_definition', model.document.id);
    this.authorize(access, model, input.steps);
    if (input.proposal) authorizeCognitive(access, model, input.proposal);
    if (new Set(input.steps.map((item) => item.name)).size !== input.steps.length)
      throw new Conflict('Workflow step names must be unique');
    const id = input.id ?? randomUUID();
    const save = async (client: Sql) => {
      await this.active(model, client);
      if (input.proposal?.llm)
        await admitWorkflowLlm(this.db, model, access, input.proposal.llm, this.workflowLlmDriver, client);
      const revision = await saveWorkflowRevision(this.db, client, {
        id, owner: access.principal.owner, ontology: model.document.id,
        name: input.name, body: input, revision: input.revision, savedBy: access.actorOwner,
      });
      await access.refresh(client);
      return { ...input, id, revision };
    };
    return transaction ? save(transaction) : this.db.transaction(save);
  }
  private async ruleDefinition(rule: z.output<typeof ruleSchema>, graph: Objects, lock = false): Promise<{
    definition: z.output<typeof workflowSchema>; revision: number | null; publication?: RuleWorkflowPublication;
  }> {
    // A notification runs no steps; its scan queues the message instead of a workflow run.
    if ('notify' in rule) return { definition: { name: rule.name, description: '', revision: 0, steps: [] } as z.output<typeof workflowSchema>, revision: null };
    if ('effect' in rule) {
      const definition = workflowSchema.parse({ name:rule.name, steps:[{ name:'Action', action:rule.effect.action, input:rule.effect.input }] });
      return { definition, revision:null };
    }
    const { access, model, owner, client } = graph;
    const identity = { id: rule.workflow, owner, ontology: model.document.id };
    const clock = 'dueAt' in rule && rule.dueAt;
    if (clock || this.usesPublishedRuleWorkflow(identity.ontology)) {
      const row = await readRuleWorkflowPublication(this.db, identity, client, lock);
      if (!row) throw new NotFound('Rule workflow is unavailable');
      const { published_revision, published_body, published_release, published_target } = row;
      if (!published_revision || published_body == null || !published_release || !published_target)
        throw new RulePublicationRequired();
      const publication = { id: row.id, published_revision, published_body, published_release, published_target,
        publication_generation: row.publication_generation };
      const targets = 'query' in rule ? model.concreteTypes(rule.query.type) : [processTarget(graph, rule.process).objectType];
      if (targets.some(type => type !== published_target))
        throw new Conflict('Rule trigger object type must match the published workflow target type');
      const definition = await this.checkPublishedWorkflow(access, model, publication, client);
      if (clock) {
        if (rule.enabled && published_release !== model.release)
          throw new Conflict('Rebind the due-time workflow to the active Ontology release');
        validateClock(graph, published_target, clock, definition);
      }
      if (definition.proposal?.llm) {
        const revision = await readWorkflowRevision(this.db, identity, published_revision, client);
        if (!revision || revision.body_digest !== digest(revision.body) || revision.body_digest !== digest(published_body))
          throw new Conflict('Configured Workflow publication does not match its immutable revision');
        if (rule.enabled)
          await admitWorkflowLlm(this.db, model, access, definition.proposal.llm, this.workflowLlmDriver, client, published_target, owner);
      }
      return { definition, revision: published_revision, publication };
    }
    const record = await readWorkflowRecord(this.db, identity, client, null, lock);
    if (!record) throw new NotFound('Rule workflow is unavailable');
    return { definition:workflowSchema.parse(record.body), revision:Number(record.revision) };
  }
  private relatedContract(graph: Objects, source: string, process: string, actionName: string,
    related: z.output<typeof relatedEffect>, input: Record<string, unknown>) {
    const { access, model } = graph;
    const action = model.action(actionName);
    const fn = action.function && model.functions.get(action.function);
    if (action.effects?.length || (fn && fn.source && !action.typeClasses?.some(tag => tag.kind === 'observation' && tag.name === 'readback')))
      throw new Conflict('Related-object rules require an internal Action or a published observation Action');
    const target = related.path.reduce((type, link) => {
      const nav = model.navigation(type, link);
      access.definition(model, 'link', nav.link);
      access.readMetadata(model, nav.target);
      return nav.target;
    }, source);
    const bindings = [[related.sourceParameter, source], [related.transitionParameter, process], [related.targetParameter, target]] as const;
    if (new Set(bindings.map(([key]) => key)).size !== bindings.length)
      throw new Conflict('Related Action parameters must be distinct');
    for (const [key, type] of bindings) {
      const parameter = action.objectParameters[key];
      if (Object.hasOwn(input, key) || !parameter || !model.concreteTypes(parameter).includes(type))
        throw new Conflict('Related object cannot bind to ' + actionName + '/' + key);
    }
    return bindings.map(([key]) => key);
  }
  private async checkDirectEffect(model: PublishedOntology, rule: Extract<z.output<typeof ruleSchema>,{effect:unknown}>,
    release: string | null, client: Sql) {
    if (!release) throw new Conflict('Re-save the process rule to confirm its Action contract');
    if (release === model.release) return;
    const previous = await this.metadata.get(release, client);
    let sourceType = processLogTarget(previous, rule.process.type)?.objectType;
    const linkTypes = [];
    for (const link of rule.effect.related?.path ?? []) {
      if (!sourceType) throw new Conflict('Original process source type is unavailable');
      const nav = previous.navigation(sourceType, link);
      linkTypes.push(nav.link);
      sourceType = nav.target;
    }
    checkWorkflowDependencies(previous, model, {
      actions: [rule.effect.action], objectTypes: [rule.process.type], linkTypes,
    }, new Set());
  }
  async rule(access: Access, model: PublishedOntology, raw: unknown, transaction?: Sql) {
    requireScope(access.principal, 'ontology:write');
    const parsedInput = ruleSchema.parse(raw);
    const input = normalizeRuleGuardrailsOnSave(parsedInput);
    revisionMatches(input.id, input.revision);
    await access.refresh(transaction);
    access.require(model.document.id, 'view_definition', model.document.id);
    const id = input.id ?? randomUUID();
    const save = async (client: Sql) => {
      let existingRow: { status?: string | null; pause_reason?: string | null } | undefined;
      if (input.id) {
        const lockRes = await this.db.query<{ status: string | null; pause_reason: string | null }>(
          `SELECT status, pause_reason FROM ${this.db.schema}.object_rules WHERE id=$1 AND owner=$2 AND revision=$3 AND ontology=$4 FOR UPDATE`,
          [id, access.principal.owner, input.revision, model.document.id], client);
        if (!lockRes.rowCount) throw new OptimisticLockConflict('Rule changed or is unavailable');
        existingRow = lockRes.rows[0];
        if (
          (existingRow?.status === 'paused' && existingRow?.pause_reason === STORM_BREAKER_PAUSE_REASON)
          || existingRow?.pause_reason === STORM_BREAKER_PAUSE_REASON
        ) {
          if (input.enabled) {
            throw new Conflict('Rule is paused by storm breaker; call resume_rule explicitly before enabling it');
          }
        }
      }
      await this.active(model, client);
      const graph = new Objects(this.db, model, access, client);
      try {
        const { definition } = await this.ruleDefinition(input, graph, Boolean('dueAt' in input && input.dueAt) || this.usesPublishedRuleWorkflow(model.document.id));
        this.authorize(access, model, definition.steps);
        if (definition.proposal) authorizeCognitive(access, model, definition.proposal);
      } catch (error) {
        // Operators can still disable an owned binding after its publication is withdrawn.
        if (input.enabled || !(error instanceof RulePublicationRequired)) throw error;
      }
      const target = 'process' in input ? processTarget(graph, input.process) : undefined;
      if ('notify' in input && input.notify.egressType === 'agent_run') {
        access.requireWriteScope(graph.owner);
        if (input.enabled) {
          await this.db.setOwner(client, access.actorOwner);
          await agentBinding(this.db, graph.owner, model.document.id, input.notify.egressTarget!, client);
        }
      }
      if ('effect' in input && target) {
        const action = model.action(input.effect.action);
        const related = input.effect.related;
        if (input.replayFrom !== undefined && (!related || BigInt(input.replayFrom) > 9223372036854775807n))
          throw new Conflict('Invalid related process replay cursor');
        const bound = related ? this.relatedContract(graph, target.objectType, target.type, action.apiName, related, input.effect.input) : [];
        const required = (action.parameters.required ?? []) as string[];
        if (required.some(key => !Object.hasOwn(input.effect.input,key) && !bound.includes(key))) throw new Conflict('The rule is missing a required Action parameter');
        for (const [key,binding] of Object.entries(input.effect.input)) {
          const type = action.objectParameters[key];
          if ('object' in binding && type && (related || !model.concreteTypes(type).includes(target.objectType)))
            throw new Conflict('The process object cannot bind to '+input.effect.action+'/'+key);
        }
      }
      if ('query' in input) {
        for (const type of model.concreteTypes(input.query.type)) {
          access.read(model, type);
          validateFieldWatch(graph, type, input.onModified?.watch);
        }
      }
      const wasStormPaused = existingRow?.pause_reason === STORM_BREAKER_PAUSE_REASON;
      const nextStatus = input.enabled
        ? 'active'
        : (wasStormPaused ? 'paused' : 'disabled');
      const keepStormPause = wasStormPaused;
      const result = input.id
        ? await this.db.query(
            `UPDATE ${this.db.schema}.object_rules SET name=$3,body=$4,enabled=$5,status=$10,
              pause_reason=CASE WHEN $11::boolean THEN pause_reason ELSE NULL END,
              paused_at=CASE WHEN $11::boolean THEN paused_at ELSE NULL END,
              revision=revision+1,error=NULL,consecutive_failures=0,scopes=$8,actor_owner=$9,last_scan=NULL,process_cursor=NULL,process_commit=0,
              match_commit=NULL,match_release=NULL,match_visibility=NULL,match_reconciled_at=NULL WHERE id=$1 AND owner=$2 AND revision=$6 AND ontology=$7 AND NOT (body ? 'machineryReview') RETURNING revision`,
            [
              id,
              access.principal.owner,
              input.name,
              input,
              input.enabled,
              input.revision,
              model.document.id,
              encodePrincipalScopes(access.principal),
              access.actorOwner,
              nextStatus,
              keepStormPause,
            ],
            client,
          )
        : await this.db.query(
            `INSERT INTO ${this.db.schema}.object_rules(id,owner,actor_owner,ontology,name,body,revision,enabled,status,scopes) VALUES($1,$2,$3,$4,$5,$6,1,$7,$8,$9) RETURNING revision`,
            [
              id,
              access.principal.owner,
              access.actorOwner,
              model.document.id,
              input.name,
              input,
              input.enabled,
              nextStatus,
              encodePrincipalScopes(access.principal),
            ],
            client,
          );
      if (!result.rowCount) throw new OptimisticLockConflict('Rule changed or is unavailable');
      if (input.id)
        await this.db.query(`DELETE FROM ${this.db.schema}.rule_matches WHERE rule_id=$1`, [id], client);
      if ('effect' in input) await this.db.query(`UPDATE ${this.db.schema}.object_rules SET effect_release=$2,match_release=$2 WHERE id=$1`,
        [id,model.release],client);
      if (target) {
        await this.db.setOwner(client, access.actorOwner);
        // Commit numbers follow visibility, so the start needs no write lock: a transition that commits later is after it.
        const start = await processStart(this.db, graph.owner, target, client, 'replayFrom' in input ? input.replayFrom : undefined);
        await this.db.query(`UPDATE ${this.db.schema}.object_rules SET process_commit=$2,process_cursor=$3 WHERE id=$1`,
          [id, start.commit, start.sequence], client);
      }
      await access.refresh(client);
      return { ...input, id, revision: Number(result.rows[0]!.revision) };
    };
    return transaction ? save(transaction) : this.db.transaction(save);
  }
  async disableObjectRule(graph: Objects, id: string) {
    requireScope(graph.access.principal, 'ontology:write');
    await this.active(graph.model, graph.client);
    await this.db.query(`UPDATE ${this.db.schema}.object_rules SET enabled=false,status='disabled',revision=revision+1
      WHERE id=$1 AND owner=$2 AND ontology=$3 AND enabled AND COALESCE(status,'active')<>'paused' AND body ? 'query'`,
    [id, graph.owner, graph.model.document.id], graph.client);
  }
  async pauseRule(access: Access, model: PublishedOntology, raw: unknown) {
    requireScope(access.principal, 'ontology:write');
    const input = pauseRuleSchema.parse(raw);
    await access.refresh();
    access.require(model.document.id, 'view_definition', model.document.id);
    access.requireWriteScope(access.principal.owner);
    return this.db.transaction(async client => {
      await this.active(model, client);
      // Acquire the same per-rule admission advisory lock used by runOne() and executeRun(),
      // canonicalizing the UUID via PostgreSQL `($2::uuid)::text` so uppercase/mixed-case
      // inputs always hash to the exact same advisory lock key.
      await this.db.query(
        `SELECT pg_advisory_xact_lock(hashtextextended($1 || ':' || ($2::uuid)::text, 0))`,
        [`wf_rule_admit:${this.db.schema}`, input.id.trim().toLowerCase()],
        client,
      );
      const reason = input.reason ?? 'MANUAL_PAUSE';
      // Keep STORM_BREAKER_TRIPPED sticky: manual pauseRule must NEVER overwrite or downgrade a
      // storm-breaker pause reason/timestamp so save_rule/runOne protections can never be bypassed.
      const { rows: [row] } = await this.db.query<{ id: string; revision: number; status: string; pause_reason: string; paused_at: Date }>(
        `UPDATE ${this.db.schema}.object_rules
            SET enabled = false,
                status = 'paused',
                pause_reason = CASE
                  WHEN pause_reason = '${STORM_BREAKER_PAUSE_REASON}' THEN pause_reason
                  ELSE $4
                END,
                paused_at = CASE
                  WHEN pause_reason = '${STORM_BREAKER_PAUSE_REASON}' THEN COALESCE(paused_at, now())
                  ELSE now()
                END,
                revision = revision + 1
          WHERE id = $1 AND owner = $2 AND ontology = $3 AND NOT (body ? 'machineryReview')
          RETURNING id, revision, status, pause_reason, paused_at`,
        [input.id, access.principal.owner, model.document.id, reason],
        client,
      );
      if (!row) throw new NotFound('Rule is unavailable');
      this.objectRuleIdleChecks.delete(input.id);
      this.processRuleIdleChecks.delete(input.id);
      return {
        id: String(row.id),
        revision: Number(row.revision),
        enabled: false,
        status: String(row.status),
        pauseReason: String(row.pause_reason),
        pausedAt: row.paused_at instanceof Date ? row.paused_at.toISOString() : String(row.paused_at),
      };
    });
  }
  async resumeRule(access: Access, model: PublishedOntology, raw: unknown) {
    requireScope(access.principal, 'ontology:write');
    const input = resumeRuleSchema.parse(raw);
    await access.refresh();
    access.require(model.document.id, 'view_definition', model.document.id);
    access.requireWriteScope(access.principal.owner);
    return this.db.transaction(async client => {
      await this.active(model, client);
      const { rows: [locked] } = await this.db.query<{ id: string; body: unknown; status: string | null; pause_reason: string | null }>(
        `SELECT id, body, status, pause_reason
           FROM ${this.db.schema}.object_rules
          WHERE id = $1 AND owner = $2 AND ontology = $3 AND NOT (body ? 'machineryReview')
          FOR UPDATE`,
        [input.id, access.principal.owner, model.document.id],
        client,
      );
      if (!locked) throw new NotFound('Rule is unavailable');
      if (input.clearWindow) {
        // Clear sliding-window trigger events so resuming does not immediately re-trip on stale pre-pause events.
        // NEVER clear automation_rule_daily_counters so dailyRunLimit cannot be bypassed by pause/resume cycles.
        await this.db.query(
          `DELETE FROM ${this.db.schema}.automation_rule_trigger_events WHERE rule_id = $1`,
          [input.id],
          client,
        );
      }
      const { rows: [updated] } = await this.db.query<{ id: string; revision: number }>(
        `UPDATE ${this.db.schema}.object_rules
            SET enabled = true,
                status = 'active',
                pause_reason = NULL,
                paused_at = NULL,
                error = NULL,
                consecutive_failures = 0,
                last_scan = NULL,
                revision = revision + 1
          WHERE id = $1
          RETURNING id, revision`,
        [input.id],
        client,
      );
      this.objectRuleIdleChecks.delete(input.id);
      this.processRuleIdleChecks.delete(input.id);
      return {
        id: String(updated!.id),
        revision: Number(updated!.revision),
        enabled: true,
        status: 'active' as const,
        previousPauseReason: locked.pause_reason ?? null,
        guardrails: resolveRuleGuardrails(locked.body),
      };
    });
  }
  async processBindings(access: Access, model: PublishedOntology, raw: unknown) {
    const {type,cursor} = processBindingsSchema.parse(raw);
    requireScope(access.principal,'ontology:read');
    access.require(model.document.id,'view_definition',model.document.id);
    return this.db.withOwner(access.actorOwner,()=>this.db.transaction(async client=>{
      await this.active(model,client);
      await access.refresh(client);
      const graph = new Objects(this.db,model,access,client);
      const target = processTarget(graph,{type});
      if (!access.property(model,target.objectType,target.property)
          || !access.canSeeModelData(model.object(target.objectType).properties[target.property]?.classification))
        throw new PermissionDenied('Process state is unavailable');
      const rows = (await this.db.query(`SELECT rule.id,rule.name,rule.body,rule.revision,rule.enabled,rule.error,rule.last_scan,
          latest.id AS run_id,latest.process_trigger,latest.object_ref,latest.state,latest.updated_at
        FROM ${this.db.schema}.object_rules rule LEFT JOIN LATERAL (
          SELECT id,state,updated_at,process_trigger,object_ref FROM ${this.db.schema}.workflow_runs run
          WHERE run.process_trigger IS NOT NULL AND run.owner=rule.owner AND run.ontology=rule.ontology AND run.process_trigger->>'ruleId'=rule.id::text
            AND run.process_trigger->>'revision'=rule.revision::text
          ORDER BY created_at DESC,id DESC LIMIT 1
        ) latest ON true
        WHERE rule.owner=$1 AND rule.ontology=$2 AND rule.body->'process'->>'type'=$3 AND ($4::uuid IS NULL OR rule.id>$4)
        ORDER BY rule.id LIMIT 51`,[graph.owner,model.document.id,type,cursor??null],client)).rows;
      const items=[];
      for(const row of rows.slice(0,50)){
        const rule=processRule.parse(row.body);
        if('effect' in rule && (!model.actions.has(rule.effect.action) || !access.canDefine(model,'action',rule.effect.action)
            || !access.canSeeModelData(model.action(rule.effect.action).classification)))continue;
        const trigger=row.process_trigger && processTriggerSchema.parse(row.process_trigger);
        const visibleRun = trigger && await this.visibleProcessRun(graph, objectRefSchema.parse(row.object_ref), trigger);
        items.push({id:String(row.id),revision:Number(row.revision),name:String(row.name),process:rule.process,
          enabled:Boolean(row.enabled),error:row.error,lastScan:row.last_scan,
          ...(row.error === missingRulePublication ? { status: 'blocked' } : {}),
          effect:'effect' in rule ? {action:rule.effect.action} : 'notify' in rule ? {notify:true} : {workflow:rule.workflow},
          latestRun:visibleRun ? {id:String(row.run_id),state:String(row.state),updatedAt:row.updated_at} : null});
      }
      await access.refresh(client);
      return {owner:graph.owner,release:model.release,items,cursor:rows.length>50?String(rows[49]!.id):null};
    }));
  }
  async processStatus(access: Access, model: PublishedOntology, raw: unknown) {
    requireScope(access.principal, 'ontology:read');
    const input = processStatusSchema.parse(raw);
    return this.db.withOwner(access.actorOwner, () => this.db.transaction(async (client) => {
      await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
      await this.db.setOwner(client, access.actorOwner);
      await this.active(model, client);
      await access.refresh(client);
      return readProcessStatus(new Objects(this.db, model, access, client), input);
    }));
  }
  async list(access: Access, model: PublishedOntology, kind: 'workflows' | 'object_rules' | 'workflow_runs') {
    requireScope(access.principal, 'ontology:read');
    z.enum(['workflows', 'object_rules', 'workflow_runs']).parse(kind);
    await access.refresh();
    access.require(model.document.id, 'view_definition', model.document.id);
    const rows = (
      await this.db.query(
        `SELECT * FROM ${this.db.schema}.${kind} WHERE owner=$1 AND ontology=$2 ${kind === 'object_rules' ? "AND NOT (body ? 'machineryReview')" : ''} ORDER BY id DESC LIMIT 101`,
        [access.principal.owner, model.document.id],
      )
    ).rows;
    const graph = new Objects(this.db, model, access),
      items = [];
    const visible = async (raw: unknown, guards?: Set<string>) => {
      try {
        const ref = objectRefSchema.parse(raw);
        if (guards?.size && !model.objects.has(ref.type)) return null;
        const target = await graph.read(ref);
        // Masked cells can be present as null. Even the number of receipts reveals a guard's result.
        if (guards?.size) {
          const definitions = model.object(ref.type).properties;
          for (const field of guards) {
            if (!Object.hasOwn(definitions, field) || definitions[field]?.derived ||
                !Object.hasOwn(target.properties, field) || !await graph.propertyVisible(ref, field)) return null;
          }
        }
        return ref;
      } catch (error) {
        if (error instanceof PermissionDenied || error instanceof NotFound) return null;
        throw error;
      }
    };
    for (const row of rows) {
      if (kind === 'workflow_runs') {
        const steps = executionSteps(row.body.steps);
        const trigger = row.process_trigger && processTriggerSchema.parse(row.process_trigger);
        if (trigger && (!model.objects.has(trigger.process.type) ||
            !await this.visibleProcessRun(graph, objectRefSchema.parse(row.object_ref), trigger))) continue;
        const guarded = steps.find(item => item.skipIfUnrelated);
        const guards = new Set(steps.flatMap(item => item.skipIfUnrelated ? [item.skipIfUnrelated.property] : item.when ? [item.when.property] : []));
        const object = await visible(row.object_ref, guards);
        if (guards.size && !object) continue;
        if (guarded && (!object || !await canInspectRelated(graph, object, guarded))) continue;
        const results = [];
        const receipts = (
          await this.db.query(
            `SELECT position,requirements,result FROM ${this.db.schema}.workflow_steps WHERE run_id=$1 AND result IS NOT NULL ORDER BY position`,
            [row.id],
          )
        ).rows;
        for (const receipt of receipts) {
          const allowed = await (
            await Access.load(this.db, access.principal)
          ).canReturn(receipt.requirements as Requirement[]);
          results.push({
            step: steps[receipt.position]?.name,
            object: allowed ? await visible(receipt.result) : null,
          });
        }
        items.push({
          id: row.id,
          name: row.body.name,
          object,
          state: row.state,
          ...(row.workflow_revision != null ? { workflowRevision: row.workflow_revision } : {}),
          step: row.step,
          stepCount: steps.length + Number(Boolean(row.body.proposal)),
          ...(guarded && { skippedSteps: row.step === 1 && !receipts.length ? [guarded.name] : [] }),
          ...(object && row.proposal_task && access.principal.scopes.includes('tasks:read') ? {
            proposal: {
              taskId: row.proposal_task, scenarioId: row.proposal_scenario, deadline: row.proposal_deadline,
              mergeAction: row.body.proposal.mergeAction, mergeObjectParameter: row.body.proposal.mergeObjectParameter,
            },
          } : {}),
          error: row.error,
          results,
          createdAt: row.created_at,
        });
      } else
        items.push({
          ...row.body,
          name: row.name,
          id: row.id,
          revision: row.revision,
          ...(kind==='workflows' && row.body.kind === undefined ? { publicationGeneration: String(row.publication_generation) } : {}),
          ...(kind==='workflows'&&row.published_revision?{publication:{
            revision:Number(row.published_revision),targetType:row.published_target,
          }}:{}),
          enabled: row.enabled,
          lastScan: row.last_scan,
          error: row.error,
          ...(kind === 'object_rules' ? {
            ...(row.error === missingRulePublication
              ? { status: 'blocked' }
              : row.status === 'paused'
                ? { status: 'paused' }
                : {}),
            pauseReason: row.pause_reason ?? null,
            pausedAt: row.paused_at ?? null,
            stormMetrics: row.storm_metrics ?? null,
            guardrails: resolveRuleGuardrails(row.body),
          } : {}),
        });
    }
    await access.refresh();
    return { items: items.slice(0, 100), hasMore: items.length > 100 };
  }
  async preview(access: Access, model: PublishedOntology, raw: unknown) {
    const input=automationPreviewSchema.parse(raw), owner=access.principal.owner;
    requireScope(access.principal,'ontology:read');
    requireScope(access.principal,'ontology:write');
    return this.db.withOwner(access.actorOwner,()=>this.db.transaction(async client=>{
      const rule=(await this.db.query(`SELECT body,scopes,enabled,revision,effect_release,coalesce(actor_owner,owner) AS actor FROM ${this.db.schema}.object_rules
        WHERE id=$1 AND owner=$2 AND ontology=$3 FOR SHARE`,[input.rule,owner,model.document.id],client)).rows[0];
      if(!rule||Number(rule.revision)!==input.revision)throw new Conflict('Automation revision changed or is unavailable');
      const savedIdentity = decodePrincipal(owner, rule.scopes ?? [], String(rule.actor ?? access.actorOwner));
      const savedScopes = savedIdentity.scopes;
      if(!savedScopes.includes('ontology:write'))throw new PermissionDenied('Save the rule with current write permission before previewing');
      const configuration=ruleSchema.parse(rule.body);
      if ('dueAt' in configuration && configuration.dueAt && rule.actor !== access.actorOwner)
        throw new PermissionDenied('Preview a due-time rule as its original actor');
      if ('effect' in configuration && configuration.effect.related)
        throw new Conflict('Preview a related rule with a committed synthetic ProcessLog in an isolated database');
      if ('effect' in configuration) await this.checkDirectEffect(model,configuration,rule.effect_release,client);
      const live=new Objects(this.db,model,access,client);
      const { definition, revision:workflowRevision } = await this.ruleDefinition(configuration, live, true);
      await lockEdits(this.db,model,owner,client);
      await access.refresh(client);
      this.authorize(access,model,definition.steps);
      if (savedIdentity.clientId && savedIdentity.clientId !== access.principal.clientId) {
        const author = await Access.load(this.db, savedIdentity, client);
        if (author.visibilityDigest !== access.visibilityDigest) throw new PermissionDenied('Rule visibility mismatch');
      }
      const runnerPrincipal={...access.principal,scopes:access.principal.scopes.filter(scope=>savedScopes.includes(scope)),
        ...(savedIdentity.memberAccess || access.principal.memberAccess ? { memberAccess: true as const } : {})};
      const clock = 'dueAt' in configuration && configuration.dueAt;
      const evaluatedAt = (clock ? await clockTime(live) : Date.now()) + input.elapsedSeconds * 1000;
      const signal = AbortSignal.timeout(15_000);
      const scenarios=new Scenarios(this.db), reports=[];
      const match=async(graph:Objects,query:z.output<typeof ruleQuerySchema>)=>{
        const page=await graph.query({...query,limit:100});
        if(page.cursor||page.items.length>100)throw new Conflict('Narrow conditions to at most 100 matching objects before previewing');
        return page.items;
      };
      const baseline = new Map<string, { ref: ObjectRef; observed: string | undefined }>();
      if ('query' in configuration && !configuration.dueAt) {
        for (const item of await match(live, configuration.query)) {
          baseline.set(digest(item.ref), {
            ref: item.ref,
            observed: configuration.onModified
              ? await fieldWatchDigest(live, item, configuration.onModified.watch, { ruleId: input.rule, defaultMaxFanOut: configuration.maxFanOut }) : undefined,
          });
        }
      }
      for(const selected of input.scenarios){
        signal.throwIfAborted();
        const view=await scenarios.view(access,model,selected.id,client);
        const diff=await scenarios.inspect(access,model,selected.id,client);
        if(diff.revision!==selected.revision)throw new Conflict('Scenario revision changed; reload the selection');
        if(diff.conflicts)throw new Conflict('Resolve Scenario conflicts before previewing automations');
        const branch=await Access.load(this.db,runnerPrincipal,client), graph=new Objects(this.db,view,branch,client);
        const waiting:ObjectRef[]=[];
        let entered:ObjectRef[];
        if ('query' in configuration && configuration.dueAt) {
          // Time alone can make an existing object eligible. Use the read-only live
          // planner against the Scenario and the persisted matches, without dispatch.
          requireScope(branch.principal, 'ontology:read');
          branch.requireWriteScope(owner);
          const { plan } = await this.#evaluateMatches(graph, input.rule, input.revision,
            configuration, definition, fieldMatchLimit, undefined, { preview: { evaluatedAt, waiting } });
          entered = plan.runsToInsert.map(run => run.objectRef);
        } else if('query' in configuration){
          entered = [];
          const currentKeys = new Set<string>();
          for (const item of await match(graph, configuration.query)) {
            const key = digest(item.ref);
            currentKeys.add(key);
            const watched = configuration.onModified;
            if (!baseline.has(key) ? !watched || watched.includeAdded
              : watched && baseline.get(key)!.observed !== await fieldWatchDigest(graph, item, watched.watch, { ruleId: input.rule, defaultMaxFanOut: configuration.maxFanOut })) {
              entered.push(item.ref);
            }
          }
          if (configuration.onRemoved) {
            for (const [key, entry] of baseline) {
              if (!currentKeys.has(key)) entered.push(entry.ref);
            }
          }
        }else{
          const target=processTarget(graph,configuration.process);
          entered=diff.objects.filter(item=>{
            if(item.ref.type!==target.objectType||!item.after||typeof item.after[target.property]!=='string')return false;
            if(item.before&&!Object.hasOwn(item.before,target.property))return false;
            const prev=item.before?.[target.property]??null,next=item.after[target.property];
            return prev!==next&&(configuration.process.from===undefined||configuration.process.from===prev)
              &&(configuration.process.to===undefined||configuration.process.to===next);
          }).map(item=>item.ref);
          if((configuration.process.dwellSeconds??0)>input.elapsedSeconds)waiting.push(...entered.splice(0));
        }
        const plannedSteps=executionSteps(definition.steps);
        if(entered.length>20||entered.length*Math.max(1,plannedSteps.length)>60)
          throw new Conflict('Automation preview exceeds its execution budget; narrow the condition');
        const results=[];
        for(const ref of entered){
          const steps:{name:string;action:string;status:'completed'|'rejected'|'skipped'}[]=[];
          let status:'completed'|'rejected'|'proposal_required'='completed', reason:string|undefined;
          await this.db.query('SAVEPOINT automation_preview',[],client);
          try{
            const bindings=new Map<string,ObjectRef>();
            for(const item of plannedSteps){
              try{
                authorizeCondition(branch,view,ref.type,item);
                const object=await graph.read(ref);
                if (!await matchesCondition(graph, item, object)) {
                  steps.push({name:item.name,action:item.action,status:'skipped'});
                  continue;
                }
                const apply = () => this.actions.apply(branch,view,item.action,bindWorkflowInput(item,object,bindings),
                  randomUUID(),undefined,undefined,signal,undefined,{client,evaluatedAt});
                const result = await (clock ? withoutExternalDispatch(apply) : apply());
                bindings.set(item.name,result);
                steps.push({name:item.name,action:item.action,status:'completed'});
              }catch(error){
                if(!(error instanceof Conflict||error instanceof NotFound))throw error;
                steps.push({name:item.name,action:item.action,status:'rejected'});
                status='rejected';reason=error.message;break;
              }
            }
            if(status==='completed'&&definition.proposal)status='proposal_required';
            await branch.refresh(client);
          }finally{
            await this.db.query('ROLLBACK TO SAVEPOINT automation_preview',[],client);
            await this.db.query('RELEASE SAVEPOINT automation_preview',[],client);
          }
          results.push({object:ref,status,reason,steps});
        }
        await branch.refresh(client);
        access.adoptReads(branch);
        reports.push({id:selected.id,revision:selected.revision,name:diff.name,waiting,results});
      }
      await access.refresh(client);
      return {rule:input.rule,revision:input.revision,enabled:rule.enabled,workflowRevision,
        release:model.release,mode:'scenario_preview',scenarios:reports};
    }));
  }

  async publishWorkflow(access: Access, model: PublishedOntology, raw: unknown) {
    const input = publishWorkflowSchema.parse(raw), ontology = model.document.id;
    access.require(ontology, 'manage_definition', ontology);
    access.requireWriteScope(access.principal.owner);
    model.object(input.targetType);
    return this.db.transaction(async client => {
      await this.active(model, client);
      const key = { id: input.id, ontology };
      const draft = await lockWorkflowHead(this.db, client, key, access.principal.owner);
      await access.refresh(client);
      access.requireWriteScope(access.principal.owner);
      if (!draft || draft.owner !== access.principal.owner) throw new NotFound('Workflow is unavailable');
      access.requireWriteScope(draft.owner);
      if (draft.revision !== input.revision) throw new Conflict('Workflow draft changed or is unavailable');
      const identity = { ...key, owner: draft.owner };
      await retainWorkflowHead(this.db, client, identity, draft);
      const snapshot = await readWorkflowRevision(this.db, identity, input.revision, client);
      if (!snapshot) throw new Conflict('Workflow draft changed or is unavailable');
      if (snapshot.body_digest !== digest(snapshot.body))
        throw new Conflict('Workflow publication does not match its immutable revision');
      const definition = this.workflowInputSchema.parse(snapshot.body);
      await this.admitWorkflowPublication(access, model, client, draft.owner, input.targetType, definition);
      await access.refresh(client);
      access.requireWriteScope(draft.owner);
      const {rows:[publication]} = await this.db.query<{ publication_generation: string }>(
        `UPDATE ${this.db.schema}.workflows w
         SET published_body=r.body,published_revision=r.revision,published_release=$4,published_target=$5
         FROM ${this.db.schema}.workflow_revisions r
         WHERE w.id=$1 AND w.owner=$6 AND w.ontology=$2 AND r.workflow_id=w.id AND r.owner=w.owner AND r.ontology=w.ontology
           AND r.revision=$3 AND r.revision=w.revision AND r.body=w.body
         RETURNING w.publication_generation::text`,
        [input.id,ontology,input.revision,model.release,input.targetType,draft.owner],client);
      if (!publication) throw new Conflict('Workflow draft changed or is unavailable');
      await recordWorkflowPublication(this.db, client, identity, {
        kind: 'publish', actor: access.actorOwner, generation: publication.publication_generation,
        previousRevision: draft.published_revision, revision: input.revision, release: model.release,
        targetType: input.targetType, bodyDigest: snapshot.body_digest,
      });
      return {id:input.id,revision:input.revision,release:model.release,targetType:input.targetType};
    });
  }

  /** Internal to an engine activation. Never publish the working draft as a side effect of moving the runtime. */
  async rebindPublishedWorkflow(access: Access, model: PublishedOntology,
    raw: z.input<typeof rebindPublishedWorkflowSchema>, client: Sql) {
    requireScope(access.principal, 'ontology:write');
    const input = rebindPublishedWorkflowSchema.parse(raw);
    const ontology = model.document.id;
    const identity = { id: input.id, owner: access.principal.owner, ontology };
    if (!this.db.transactionSecuritySnapshot(client) || model.scenario)
      throw new Conflict('Workflow rebind requires the live activation transaction');
    const live = await this.metadata.active(ontology, client, true);
    if (live.release !== model.release || live.runtimeId !== this.db.runtimeIdForOntology(ontology))
      throw new Conflict('Workflow rebind requires the active runtime');
    // Enabling monitoring takes the publication lock and shares the workflow head.
    // Read committed sees any enable that finished before activation acquired those locks.
    // The active and retired rows must both have been written by this activation.
    // A compatible ancestor, or even a committed upgrade, is not a new authorization.
    const successor = await this.db.query(
      `SELECT 1 FROM ${this.db.schema}.releases c JOIN ${this.db.schema}.releases p ON p.digest=c.prepared_from
       WHERE c.digest=$1 AND c.state='active' AND p.digest=$2 AND p.state='retired'
         AND current_setting('transaction_isolation')='read committed'
         AND c.xmin=pg_current_xact_id()::xid AND p.xmin=c.xmin
         AND p.runtime_id<>c.runtime_id AND p.definition_digest=c.definition_digest AND p.body=c.body
         AND p.projection=c.projection AND p.bindings=c.bindings`,
      [live.release, input.expectedRelease], client);
    if (!successor.rowCount) throw new Conflict('Workflow rebind requires an engine-only activation');
    live.object(input.targetType);
    const head = await lockWorkflowHead(this.db, client, identity, identity.owner);
    const authorize = async () => {
      await access.refresh(client);
      access.require(ontology, 'manage_definition', ontology);
      access.requireWriteScope(identity.owner);
    };
    await authorize();
    if (!head) throw new NotFound('Workflow is unavailable');
    if (head.publication_generation !== input.expectedGeneration || head.published_release !== input.expectedRelease ||
        head.published_revision !== input.revision || head.published_target !== input.targetType)
      throw new Conflict('Workflow publication changed or is unavailable');
    const snapshot = await readWorkflowRevision(this.db, identity, input.revision, client);
    if (!snapshot || digest(snapshot.body) !== snapshot.body_digest || digest(head.published_body) !== snapshot.body_digest)
      throw new Conflict('Workflow publication does not match its immutable revision');
    const definition = this.workflowInputSchema.parse(snapshot.body);
    await this.checkWorkflowRelease(live, input.expectedRelease, input.targetType, definition, client);
    await this.admitWorkflowPublication(access, live, client, identity.owner, input.targetType, definition);
    await authorize();
    const { rows: [publication] } = await this.db.query<{ generation: string }>(
      `UPDATE ${this.db.schema}.workflows w SET published_release=$8
       FROM ${this.db.schema}.workflow_publications p
       JOIN ${this.db.schema}.workflow_revisions r USING (workflow_id, owner, ontology, revision)
       WHERE w.id=$1 AND w.owner=$2 AND w.ontology=$3 AND w.publication_generation=$4
         AND w.published_release=$5 AND w.published_target=$6 AND w.published_revision=$7
         AND p.workflow_id=w.id AND p.owner=w.owner AND p.ontology=w.ontology
         AND p.generation=w.publication_generation AND p.release=w.published_release
         AND p.target_type=w.published_target AND p.revision=w.published_revision
         AND p.body_digest=$9 AND r.body_digest=p.body_digest AND r.body=w.published_body
         AND NOT EXISTS (
           SELECT 1 FROM ${this.db.schema}.workflow_monitor_schedule m
           WHERE m.owner=w.owner AND m.ontology=w.ontology AND m.workflow_id=w.id
             AND m.generation=w.publication_generation AND m.enabled)
         AND ((p.kind='publish' AND p.request_id IS NULL AND p.request_digest IS NULL)
           OR (p.kind='rollback' AND EXISTS (
           SELECT 1 FROM ${this.db.schema}.workflow_publications src
           WHERE src.workflow_id=p.workflow_id AND src.owner=p.owner AND src.ontology=p.ontology
             AND src.kind='publish' AND src.generation=p.source_generation AND src.generation<p.generation
             AND src.request_id IS NULL AND src.request_digest IS NULL
             AND src.revision=p.revision AND src.target_type=p.target_type AND src.body_digest=p.body_digest)))
       RETURNING w.publication_generation::text AS generation`,
      [identity.id, identity.owner, ontology, input.expectedGeneration, input.expectedRelease,
        input.targetType, input.revision, live.release, snapshot.body_digest], client);
    if (!publication) throw new Conflict('Workflow rebind requires matching publication history without promotion receipts or active monitoring');
    await recordWorkflowPublication(this.db, client, identity, {
      kind: 'publish', actor: access.actorOwner, generation: publication.generation,
      previousRevision: input.revision, revision: input.revision, release: live.release,
      targetType: input.targetType, bodyDigest: snapshot.body_digest,
    });
    return { id: input.id, release: live.release, revision: input.revision,
      targetType: input.targetType, generation: publication.generation };
  }

  async withdrawWorkflow(access: Access, model: PublishedOntology, raw: unknown) {
    const input=withdrawWorkflowSchema.parse(raw), ontology=model.document.id;
    access.require(ontology, 'manage_definition', ontology);
    access.requireWriteScope(access.principal.owner);
    return this.db.transaction(async client => {
      await this.active(model,client);
      const key = { id: input.id, ontology };
      const head = await lockWorkflowHead(this.db, client, key, access.principal.owner);
      await access.refresh(client);
      access.requireWriteScope(access.principal.owner);
      if (!head || head.owner !== access.principal.owner) throw new NotFound('Workflow is unavailable');
      access.requireWriteScope(head.owner);
      if (head.published_revision !== input.revision)
        throw new Conflict('Published workflow changed or is unavailable');
      const identity = { ...key, owner: head.owner };
      await retainWorkflowHead(this.db, client, identity, head);
      const {rows:[withdrawal]}=await this.db.query<{ publication_generation: string }>(`UPDATE ${this.db.schema}.workflows
          SET published_body=NULL,published_revision=NULL,published_release=NULL,published_target=NULL
          WHERE id=$1 AND owner=$4 AND ontology=$2 AND published_revision=$3 RETURNING publication_generation::text`,
        [input.id,ontology,input.revision,head.owner],client);
      if (!withdrawal) throw new Conflict('Published workflow changed or is unavailable');
      await recordWorkflowPublication(this.db, client, identity, {
        kind: 'withdraw', actor: access.actorOwner, generation: withdrawal.publication_generation,
        previousRevision: input.revision, release: model.release,
      });
      return {id:input.id,withdrawn:true};
    });
  }

  async rollbackWorkflow(access: Access, model: PublishedOntology, raw: unknown, tx?: Sql) {
    const input = rollbackWorkflowSchema.parse(raw), ontology = model.document.id;
    requireScope(access.principal, 'ontology:write');
    access.require(ontology, 'manage_definition', ontology);
    const identity = { id: input.id, owner: access.principal.owner, ontology };
    const requestDigest = digest(input);
    const execute = async (client: Sql) => {
      await this.active(model, client);
      const head = await lockWorkflowHead(this.db, client, identity, identity.owner);
      await access.refresh(client);
      access.require(ontology, 'manage_definition', ontology);
      access.requireWriteScope(identity.owner);
      if (!head) throw new NotFound('Workflow is unavailable');
      const recorded = await readWorkflowRollback(this.db, client, identity, input.requestId);
      if (recorded) {
        if (recorded.actor !== access.actorOwner || recorded.request_digest !== requestDigest)
          throw new Conflict('Workflow rollback request ID already belongs to a different request');
        return rollbackReceipt(input.id, recorded);
      }
      if (head.publication_generation !== input.expectedGeneration)
        throw new Conflict('Workflow publication generation changed');
      if (head.published_revision === input.revision)
        throw new Conflict('Workflow revision is already published');
      const snapshot = await readWorkflowRevision(this.db, identity, input.revision, client);
      if (!snapshot || snapshot.body_digest !== digest(snapshot.body))
        throw new Conflict('Workflow revision is unavailable or does not match immutable history');
      const source = await readWorkflowPublicationSource(this.db, client, identity, input.revision, input.targetType, snapshot.body_digest);
      if (!source)
        throw new Conflict('Workflow revision has no recorded publication for this target');
      const definition = this.workflowInputSchema.parse(snapshot.body);
      access.readMetadata(model, input.targetType);
      await this.checkWorkflowRelease(model, source.release, input.targetType, definition, client);
      await this.admitWorkflowPublication(access, model, client, identity.owner, input.targetType, definition);
      await access.refresh(client);
      access.require(ontology, 'manage_definition', ontology);
      access.requireWriteScope(identity.owner);
      const {rows:[publication]} = await this.db.query<{ publication_generation: string }>(
        `UPDATE ${this.db.schema}.workflows SET published_body=$4,published_revision=$5,published_release=$6,published_target=$7
         WHERE id=$1 AND owner=$2 AND ontology=$3 RETURNING publication_generation::text`,
        [identity.id, identity.owner, ontology, snapshot.body, snapshot.revision, model.release, input.targetType], client);
      if (!publication) throw new Conflict('Workflow publication changed or is unavailable');
      await recordWorkflowPublication(this.db, client, identity, {
        kind: 'rollback', actor: access.actorOwner, generation: publication.publication_generation,
        previousRevision: head.published_revision, revision: input.revision, release: model.release,
        targetType: input.targetType, bodyDigest: snapshot.body_digest, sourceGeneration: source.generation,
        requestId: input.requestId, requestDigest,
      });
      return rollbackReceipt(input.id, (await readWorkflowRollback(this.db, client, identity, input.requestId))!);
    };
    return tx ? execute(tx) : this.db.transaction(execute);
  }

  async canInspectTrigger(graph:Objects, ref:ObjectRef, raw:unknown) {
    return raw == null || this.visibleProcessRun(graph,ref,processTriggerSchema.parse(raw));
  }

  async promoteWorkflowGraph(access:Access, model:PublishedOntology, raw:unknown) {
    const { readGraphReceipt, assertGraphReceiptAccess } = await import('./workflow-graph-trial.js');
    const input = promoteWorkflowGraphSchema.parse(raw);
    const { workflowId, expectedGeneration, baseRevision, requestId } = input;
    const ontology = model.document.id, owner = access.principal.owner;
    const identity = { owner, ontology, id:workflowId };
    requireScope(access.principal,'ontology:read');
    requireScope(access.principal,'ontology:write');
    requireScope(access.principal,'tasks:read');
    return this.db.withOwner(access.actorOwner, () => this.db.transaction(async client => {
      await this.db.setOwner(client,access.actorOwner);
      await this.active(model,client);
      const head = await lockWorkflowHead(this.db,client,identity,owner);
      const authorize = async () => {
        await access.refresh(client);
        access.require(ontology,'manage_definition',ontology,true);
        access.requireWriteScope(owner);
      };
      await authorize();
      if (!head || !head.published_target) throw new NotFound('Published workflow unavailable');
      const { current,origin } = await publicationHistory(this.db,client,owner,model,workflowId,head.publication_generation);
      if (!current || head.published_release!==model.release || current.target!==head.published_target
        || current.revision!==head.published_revision || current.bodyDigest!==digest(head.published_body))
        throw new Conflict('Unverified publication');
      if (origin?.requestId === requestId && origin.publisher===access.actorOwner
        && origin.receiptId===input.receiptId && origin.variant===input.variant && origin.automatic===input.automatic
        && origin.baseRevision===baseRevision && origin.expectedGeneration===expectedGeneration) {
        return { ...origin,candidateRevision:current.revision,generation:current.generation,
          release:model.release,bodyDigest:current.bodyDigest,adoptedAt:current.recordedAt.toISOString() };
      }
      if (head.publication_generation!==expectedGeneration || current.revision!==baseRevision)
        throw new Conflict('Stale workflow publication');
      // Match trial lock order and keep the checked object revisions stable through publication.
      await lockEdits(this.db,model,owner,client);
      const receipt = await readGraphReceipt(this.db,client,owner,ontology,input.receiptId);
      await assertGraphReceiptAccess(this.db,client,model,access,receipt);
      const age = Date.now()-Date.parse(receipt.createdAt);
      if (age < 0 || age > 24*3600*1000 || receipt.owner!==owner || receipt.ontology!==ontology
        || receipt.receiptId!==input.receiptId || receipt.workflowId!==workflowId || receipt.baseRevision!==baseRevision
        || receipt.release!==model.release || receipt.publicationGeneration!==expectedGeneration
        || receipt.baseBodyDigest!==current.bodyDigest || receipt.targetType!==current.target)
        throw new Conflict('Stale or out-of-scope graph trial');
      const variants=receipt.variants.filter(v => v.name===input.variant);
      if (variants.length!==1) throw new Conflict('Unknown or duplicate graph variant');
      const variant=variants[0]!;
      verifyImprovement(receipt,input.variant);
      const base=this.workflowInputSchema.parse(current.body);
      const steps=configuredWorkflowSchema.parse({ ...base,steps:variant.steps }).steps;
      const candidate=this.workflowInputSchema.parse(structuralDraft(base,{ steps }));
      const candidateBodyDigest=digest(candidate);
      if (candidateBodyDigest!==variant.candidateBodyDigest)
        throw new Conflict('Candidate does not match graph trial');
      describeStructure(model,current.target,base,candidate);
      assertRelatedPromotion(receipt, base, candidate, input.variant);
      await this.admitWorkflowPublication(access,model,client,owner,current.target,candidate,true);
      await authorize();
      const policy = input.automatic ? checkPolicy(model,{
        workflowId,baseRevision,expectedGeneration,owner,actor:access.actorOwner,candidateBodyDigest,
      },base,candidate) : null;
      const approvedBy=policy?.approvedBy ?? access.actorOwner;
      if (approvedBy===receipt.actorOwner) throw new PermissionDenied('Independent graph approval required');
      const source:GraphProvenance={
        ...input,format:'graph-promotion-v1',receiptDigest:receipt.receiptDigest,proposer:receipt.actorOwner,
        publisher:access.actorOwner,approvedBy,policyDigest:policy ? digest(policy) : null,autoRollback:policy?.autoRollback ?? false,
      };
      await retainWorkflowHead(this.db,client,identity,head);
      const created=await createWorkflowCandidateRevisionRecord(this.db,client,identity,{
        headRevision:head.revision,baseRevision,body:candidate,savedBy:access.actorOwner,sourceRef:JSON.stringify(source),
      });
      const { rows:[updated] }=await this.db.query(`UPDATE ${this.db.schema}.workflows
        SET published_body=$4,published_revision=$5 WHERE id=$1 AND owner=$2 AND ontology=$3
          AND publication_generation=$6 AND published_revision=$7 RETURNING publication_generation::text AS generation`,
      [workflowId,owner,ontology,candidate,created.revision,expectedGeneration,baseRevision],client);
      if (!updated) throw new Conflict('Workflow publication changed');
      const generation:string=updated.generation;
      await recordWorkflowPublication(this.db,client,identity,{
        kind:'publish',actor:access.actorOwner,generation,previousRevision:baseRevision,
        revision:created.revision,release:model.release,targetType:current.target,bodyDigest:candidateBodyDigest,
        requestId,requestDigest:digest(source),
      });
      await this.db.query(`INSERT INTO ${this.db.schema}.workflow_monitor_schedule
        (owner,ontology,workflow_id,generation,base_revision,candidate_revision,principal,enabled)
        VALUES ($1,$2,$3,$4,$5,$6,$7,true)`,
      [owner,ontology,workflowId,generation,baseRevision,created.revision,access.principal],client);
      const { current:published }=await publicationHistory(this.db,client,owner,model,workflowId,generation);
      if (!published) throw new Conflict('Missing graph publication');
      return { ...source,candidateRevision:created.revision,generation,release:model.release,
        bodyDigest:candidateBodyDigest,adoptedAt:published.recordedAt.toISOString() };
    }));
  }

  // Structural changes follow a separate path. A fork never enters the cognitive trial or publish-candidate lane.
  async workflowStructure(access: Access, model: PublishedOntology, raw: unknown, stage = false) {
    const edit = stage ? stageWorkflowStructureSchema.parse(raw) : previewWorkflowStructureSchema.parse(raw);
    const ontology = model.document.id, owner = access.principal.owner;
    requireScope(access.principal, 'ontology:read');
    if (stage || edit.scenario) requireScope(access.principal, 'ontology:write');
    access.require(ontology, stage ? 'manage_definition' : 'edit_definition', ontology);
    access.requireReadScope(owner);
    if (stage || edit.scenario) access.requireWriteScope(owner);
    return this.db.withOwner(access.actorOwner, () => this.db.transaction(async client => {
      await this.active(model, client);
      const identity = { id: edit.workflowId, ontology, owner };
      const head = await lockWorkflowHead(this.db, client, identity, owner);
      await access.refresh(client);
      if (!head) throw new NotFound('Workflow is unavailable');
      if (head.published_revision !== edit.baseRevision || !head.published_target || head.published_release !== model.release)
        throw new WorkflowCandidateConflict('stale_base', 'Workflow publication or active ontology changed');
      const snapshot = await readWorkflowRevision(this.db, identity, edit.baseRevision, client);
      if (!snapshot || snapshot.body_digest !== digest(snapshot.body) || snapshot.body_digest !== digest(head.published_body))
        throw new Conflict('Workflow publication does not match immutable history');
      const base = this.workflowInputSchema.parse(snapshot.body);
      access.readMetadata(model, head.published_target);
      this.authorize(access, model, base.steps);
      if (base.proposal) authorizeCognitive(access, model, base.proposal);
      const candidateBody = this.workflowInputSchema.parse(structuralDraft(base, edit));
      await this.admitWorkflowPublication(access, model, client, owner, head.published_target, candidateBody);
      const details = describeStructure(model, head.published_target, base, candidateBody);
      const origin = {
        workflowId: edit.workflowId, baseRevision: edit.baseRevision, ontology, release: model.release,
        publicationGeneration: head.publication_generation, targetType: head.published_target,
        baseBodyDigest: snapshot.body_digest, candidateBodyDigest: digest(candidateBody),
      };
      const structureDigest = digest({ ...origin, owner, scenario: edit.scenario ?? null });
      if (stage) {
        if (!('expectedStructureDigest' in edit) || edit.expectedStructureDigest !== structureDigest)
          throw new WorkflowCandidateConflict('candidate_mismatch', 'Review the current structure preview before staging');
        if (!edit.scenario && digest(base.steps) !== digest(candidateBody.steps))
          throw new Conflict('Changed Action steps require a Scenario preview');
      }
      const checkedSteps: string[] = [], skippedSteps: string[] = [];
      if (edit.scenario) {
        const selected = edit.scenario;
        if (selected.object.type !== head.published_target) throw new Conflict('Scenario target type differs from publication');
        await lockEdits(this.db, model, owner, client);
        const scenarios = new Scenarios(this.db);
        const view = await scenarios.view(access, model, selected.id, client);
        const state = await scenarios.inspect(access, model, selected.id, client);
        if (state.revision !== selected.revision || state.conflicts)
          throw new Conflict('Scenario changed or has unresolved conflicts');
        const graph = new Objects(this.db, view, access, client);
        const results = new Map<string, ObjectRef>(), signal = AbortSignal.timeout(15_000);
        await this.db.query('SAVEPOINT workflow_structure', [], client);
        try {
          await graph.read(selected.object);
          for (const item of executionSteps(candidateBody.steps)) {
            signal.throwIfAborted();
            const object = await graph.read(selected.object);
            if (!await matchesCondition(graph, item, object)) {
              skippedSteps.push(item.name);
              continue;
            }
            const result = await withoutExternalDispatch(() => this.actions.apply(access, view,
              item.action, bindWorkflowInput(item, object, results), randomUUID(),
              undefined, undefined, signal, undefined, { client, evaluatedAt: Date.now() }));
            results.set(item.name, result);
            checkedSteps.push(item.name);
          }
        } finally {
          await this.db.query('ROLLBACK TO SAVEPOINT workflow_structure', [], client);
          await this.db.query('RELEASE SAVEPOINT workflow_structure', [], client);
        }
      }
      const validation = { mode: edit.scenario ? 'scenario' : 'static', checkedSteps, ...(skippedSteps.length ? { skippedSteps } : {}), cognitiveExecuted: false };
      if (stage) {
        await access.refresh(client);
        access.require(ontology, 'manage_definition', ontology);
        access.requireWriteScope(owner);
      }
      const draft = stage ? await this.workflow(access, model, candidateBody, client) : undefined;
      await access.refresh(client);
      if (stage || edit.scenario) access.requireWriteScope(owner);
      return { ...origin, ...details, candidateBody, structureDigest, validation,
        ...(draft ? { draft: { id: draft.id, revision: draft.revision, published: false } } : {}) };
    }));
  }

  /**
   * Create an immutable `evolve_candidate` revision against a currently published base revision
   * without overwriting the human draft. Fails closed with `stale_base` if the base revision is
   * no longer published, or if model clearance / driver admission fails.
   */
  async createWorkflowCandidateRevision(access: Access, model: PublishedOntology, raw: unknown) {
    requireScope(access.principal, 'ontology:write');
    const input = createWorkflowCandidateSchema.parse(raw);
    const ontology = model.document.id;
    access.require(ontology, 'edit_definition', ontology);
    access.requireWriteScope(access.principal.owner);
    return this.db.transaction(async client => {
      await this.active(model, client);
      const key = { id: input.workflowId, ontology };
      const head = await lockWorkflowHead(this.db, client, key, access.principal.owner);
      await access.refresh(client);
      access.requireWriteScope(access.principal.owner);
      if (!head) throw new NotFound('Workflow is unavailable');
      if (head.published_revision !== input.baseRevision || !head.published_target) {
        throw new WorkflowCandidateConflict(
          'stale_base',
          `Workflow base revision ${input.baseRevision} is stale (currently published: ${head.published_revision ?? 'none'})`,
        );
      }
      const identity = { ...key, owner: head.owner };
      await retainWorkflowHead(this.db, client, identity, head);
      const baseSnapshot = await readWorkflowRevision(this.db, identity, input.baseRevision, client);
      if (!baseSnapshot || baseSnapshot.body_digest !== digest(baseSnapshot.body)) {
        throw new Conflict('Workflow base revision is unavailable or does not match immutable history');
      }
      const { candidateBody, candidateDefinition } = buildCandidateWorkflowBody(
        baseSnapshot.body,
        input.candidateStepConfig,
      );
      await this.admitWorkflowPublication(access, model, client, head.owner, head.published_target, candidateDefinition);
      const created = await createWorkflowCandidateRevisionRecord(this.db, client, identity, {
        headRevision: head.revision,
        body: candidateBody,
        savedBy: access.actorOwner,
        baseRevision: input.baseRevision,
        sourceRef: input.sourceRef ?? null,
      });
      await access.refresh(client);
      const configDigest = candidateDefinition.proposal
        ? computeWorkflowConfigDigest(candidateDefinition.proposal)
        : null;
      return {
        workflowId: input.workflowId,
        baseRevision: input.baseRevision,
        candidateRevision: created.revision,
        bodyDigest: created.bodyDigest,
        configDigest,
        configurationDigest: candidateDefinition.proposal?.llm ? digest(candidateDefinition.proposal.llm) : null,
        targetType: head.published_target,
        release: model.release,
        source: 'evolve_candidate' as const,
      };
    });
  }

  /**
   * Atomically publish an exact Evolve candidate revision under `manage_definition` without
   * modifying the human draft. Fails closed with `stale_base` if `baseRevision` is no longer the
   * published revision, or with `candidate_mismatch` if candidate config/digest does not match.
   */
  async publishWorkflowCandidate(access: Access, model: PublishedOntology, raw: unknown) {
    requireScope(access.principal, 'ontology:write');
    const input = publishWorkflowCandidateSchema.parse(raw);
    const ontology = model.document.id;
    access.require(ontology, 'manage_definition', ontology);
    access.requireWriteScope(access.principal.owner);
    return this.db.transaction(async client => {
      await this.active(model, client);
      const key = { id: input.workflowId, ontology };
      const head = await lockWorkflowHead(this.db, client, key, access.principal.owner);
      await access.refresh(client);
      access.requireWriteScope(access.principal.owner);
      if (!head || head.owner !== access.principal.owner) throw new NotFound('Workflow is unavailable');
      access.requireWriteScope(head.owner);
      if (head.published_revision !== input.baseRevision || !head.published_target) {
        throw new WorkflowCandidateConflict(
          'stale_base',
          `Workflow base revision ${input.baseRevision} is stale (currently published: ${head.published_revision ?? 'none'})`,
        );
      }
      const targetType = input.targetType ?? head.published_target;
      if (input.targetType && input.targetType !== head.published_target) {
        throw new WorkflowCandidateConflict(
          'candidate_mismatch',
          `Candidate targetType "${input.targetType}" does not match published target "${head.published_target}"`,
        );
      }
      model.object(targetType);
      const identity = { ...key, owner: head.owner };
      await retainWorkflowHead(this.db, client, identity, head);
      const baseSnapshot = await readWorkflowRevision(this.db, identity, input.baseRevision, client);
      if (!baseSnapshot || baseSnapshot.body_digest !== digest(baseSnapshot.body)) {
        throw new Conflict('Workflow base revision is unavailable or does not match immutable history');
      }
      const baseDefinition = configuredWorkflowSchema.parse(baseSnapshot.body);

      let candidateRevision: number;
      let candidateBodyDigest: string;
      let candidateDefinition: z.output<typeof configuredWorkflowSchema>;

      if (input.candidateRevision !== undefined) {
        const stored = await readWorkflowRevisionWithMeta(this.db, identity, input.candidateRevision, client);
        if (!stored) {
          throw new NotFound('Candidate workflow revision is absent from recorded history');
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
        if (stored.base_revision !== input.baseRevision) {
          throw new WorkflowCandidateConflict(
            'stale_base',
            `Candidate revision ${stored.revision} targets base revision ${stored.base_revision}, not ${input.baseRevision}`,
          );
        }
        candidateDefinition = configuredWorkflowSchema.parse(stored.body);
        assertOnlyCognitiveConfigChanged(baseDefinition, candidateDefinition);
        if (input.candidateStepConfig) {
          const expected = buildCandidateWorkflowBody(baseSnapshot.body, input.candidateStepConfig);
          if (digest(expected.candidateBody) !== stored.body_digest) {
            throw new WorkflowCandidateConflict(
              'candidate_mismatch',
              'Candidate workflow revision body does not match candidateStepConfig',
            );
          }
        }
        candidateRevision = stored.revision;
        candidateBodyDigest = stored.body_digest;
      } else {
        const built = buildCandidateWorkflowBody(baseSnapshot.body, input.candidateStepConfig!);
        const created = await createWorkflowCandidateRevisionRecord(this.db, client, identity, {
          headRevision: head.revision,
          body: built.candidateBody,
          savedBy: access.actorOwner,
          baseRevision: input.baseRevision,
          sourceRef: input.sourceRef ?? null,
        });
        candidateRevision = created.revision;
        candidateBodyDigest = created.bodyDigest;
        candidateDefinition = built.candidateDefinition;
      }

      if (input.expectedBodyDigest && candidateBodyDigest !== input.expectedBodyDigest) {
        throw new WorkflowCandidateConflict(
          'candidate_mismatch',
          'Candidate workflow body digest does not match expectedBodyDigest',
        );
      }
      const candidateConfigDigest = candidateDefinition.proposal
        ? computeWorkflowConfigDigest(candidateDefinition.proposal)
        : null;
      if (input.expectedConfigDigest && candidateConfigDigest !== input.expectedConfigDigest) {
        throw new WorkflowCandidateConflict(
          'candidate_mismatch',
          'Candidate workflow configDigest does not match expectedConfigDigest',
        );
      }

      await this.admitWorkflowPublication(access, model, client, head.owner, targetType, candidateDefinition);
      await access.refresh(client);
      access.requireWriteScope(head.owner);

      const { rows: [publication] } = await this.db.query<{ publication_generation: string }>(
        `UPDATE ${this.db.schema}.workflows w
         SET published_body=r.body,published_revision=r.revision,published_release=$4,published_target=$5
         FROM ${this.db.schema}.workflow_revisions r
         WHERE w.id=$1 AND w.owner=$8 AND w.ontology=$2 AND w.published_revision=$6
           AND r.workflow_id=w.id AND r.owner=w.owner AND r.ontology=w.ontology
           AND r.revision=$3 AND r.body_digest=$7
         RETURNING w.publication_generation::text`,
        [input.workflowId, ontology, candidateRevision, model.release, targetType, input.baseRevision, candidateBodyDigest, head.owner],
        client,
      );
      if (!publication) {
        throw new WorkflowCandidateConflict(
          'stale_base',
          'Workflow publication changed concurrently while publishing candidate revision',
        );
      }
      await recordWorkflowPublication(this.db, client, identity, {
        kind: 'publish',
        actor: access.actorOwner,
        generation: publication.publication_generation,
        previousRevision: head.published_revision,
        revision: candidateRevision,
        release: model.release,
        targetType,
        bodyDigest: candidateBodyDigest,
      });
      return {
        id: input.workflowId,
        workflowId: input.workflowId,
        baseRevision: input.baseRevision,
        candidateRevision,
        publishedRevision: candidateRevision,
        bodyDigest: candidateBodyDigest,
        configDigest: candidateConfigDigest,
        configurationDigest: candidateDefinition.proposal?.llm ? digest(candidateDefinition.proposal.llm) : null,
        release: model.release,
        targetType,
        publicationGeneration: publication.publication_generation,
      };
    });
  }

  private async admitWorkflowPublication(access: Access, model: PublishedOntology, client: Sql, owner: string,
    targetType: string, definition: z.output<typeof configuredWorkflowSchema>, verifiedRelated = false) {
    if (!verifiedRelated) rejectUnverifiedGuard(model.document.id, targetType, definition);
    if (definition.proposal?.llm)
      await admitWorkflowLlm(this.db, model, access, definition.proposal.llm, this.workflowLlmDriver, client, targetType, owner);
    this.authorize(access, model, definition.steps);
    for (const step of definition.steps) {
      authorizeCondition(access, model, targetType, step);
      const parameters = model.action(step.action).objectParameters;
      for (const [key, binding] of Object.entries(step.input)) {
        const required = parameters[key];
        if ('object' in binding && required && !model.concreteTypes(required).includes(targetType))
          throw new Conflict('The workflow target cannot bind to '+step.name+'/'+key);
      }
    }
    if (definition.proposal) authorizeCognitive(access, model, definition.proposal);
  }

  private async checkPublishedWorkflow(access: Access, model: PublishedOntology, row: PublishedWorkflowRow, client?: Sql) {
    const definition=this.workflowInputSchema.parse(row.published_body);
    const ontology=model.document.id;
    access.require(ontology,'view_definition',ontology);
    access.readMetadata(model,row.published_target);
    this.authorize(access,model,definition.steps);
    for (const item of definition.steps) authorizeCondition(access, model, row.published_target, item);
    if (definition.proposal) authorizeCognitive(access,model,definition.proposal);
    await this.checkWorkflowRelease(model, row.published_release, row.published_target, definition, client);
    return definition;
  }

  private async checkWorkflowRelease(model: PublishedOntology, release: string, targetType: string,
    definition: z.output<typeof workflowSchema>, client?: Sql) {
    if (release === model.release) return;
    if (definition.steps.some(step => step.skipIfUnrelated))
      throw new Conflict('Related workflows require a new trial on this Ontology release');
    const prior = await this.metadata.findAncestor(model, release, client, 'release');
    if (!prior) throw new Conflict('Published workflow requires review for this Ontology release');
    const proposal = definition.proposal;
    checkWorkflowDependencies(prior, model, {
      objectTypes: [targetType],
      actions: [...definition.steps.map(step => step.action), ...(proposal ? [...proposal.actions, proposal.mergeAction] : [])],
      functions: proposal ? [...proposal.functions, proposal.validation.function] : [],
    }, new Set());
  }

  async listPublishedWorkflows(access: Access, model: PublishedOntology) {
    access.require(model.document.id,'view_definition',model.document.id);
    const { rows }=await this.db.query<PublishedWorkflowRow>(
      `SELECT id,published_body,published_revision,published_release,published_target FROM ${this.db.schema}.workflows
        WHERE ontology=$1 AND published_body IS NOT NULL ORDER BY published_body->>'name',id LIMIT 101`, [model.document.id]);
    const items=[];
    for (const row of rows.slice(0,100)) {
      const candidate=await access.fork();
      try {
        const body=await this.checkPublishedWorkflow(candidate,model,row);
        await candidate.refresh();
        access.adoptReads(candidate);
        items.push({id:row.id,name:body.name,description:body.description,revision:Number(row.published_revision),targetType:row.published_target});
      } catch (error) {
        if (!(error instanceof NotFound || error instanceof PermissionDenied || error instanceof Conflict || error instanceof ModelEgressDenied)) throw error;
      }
    }
    await access.refresh();
    return {items,hasMore:rows.length>100};
  }

  async runPublishedWorkflow(access: Access, model: PublishedOntology, raw: unknown) {
    const { revision,...input }=runPublishedWorkflowSchema.parse(raw);
    return this.run(access,model,input,revision);
  }

  async run(access: Access, model: PublishedOntology, raw: unknown, publishedRevision?: number) {
    requireScope(access.principal, 'ontology:write');
    const input = runWorkflowSchema.parse(raw);
    await access.refresh();
    return this.db.transaction(async (client) => {
      await this.active(model, client);
      let workflow;
      let publicationGeneration: string | null = null;
      if (publishedRevision !== undefined) {
        const { rows:[published] }=await this.db.query<RuleWorkflowPublication>(
          `SELECT id,published_body,published_revision,published_release,published_target,publication_generation::text FROM ${this.db.schema}.workflows
            WHERE id=$1 AND ontology=$2 AND published_revision=$3 AND published_body IS NOT NULL FOR SHARE`,
          [input.workflow,model.document.id,publishedRevision],client);
        if (!published) throw new NotFound('Published workflow revision is unavailable');
        if (published.published_target !== input.object.type) throw new Conflict('Select an object of the published workflow target type');
        const definition = await this.checkPublishedWorkflow(access,model,published,client);
        if (definition.proposal?.llm) throw new Conflict('Configured Workflows require a published Rule trigger');
        publicationGeneration = published.publication_generation;
        workflow={body:published.published_body,revision:published.published_revision};
      } else {
        workflow=await readWorkflowRecord(this.db,{
          id:input.workflow,owner:access.principal.owner,ontology:model.document.id,
        },client);
        if (!workflow) throw new NotFound('Workflow is unavailable');
        const definition=workflowSchema.parse(workflow.body);
        this.authorize(access,model,definition.steps);
        for (const item of definition.steps) authorizeCondition(access, model, input.object.type, item);
        if (definition.proposal) authorizeCognitive(access,model,definition.proposal);
      }
      await new Objects(this.db, model, access, client).read(input.object);
      const fingerprint = digest({
        input,
        body: workflow.body,
        revision: workflow.revision,
        ...(publishedRevision===undefined?{}:{published:true}),
        release: model.release,
      });
      const inserted = await this.db.query(
        `INSERT INTO ${this.db.schema}.workflow_runs(id,owner,actor_owner,ontology,release,request_id,digest,workflow_id,body,object_ref,scopes,workflow_revision,publication_generation) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) ON CONFLICT(owner,request_id) DO NOTHING RETURNING id`,
        [
          randomUUID(),
          access.principal.owner,
          access.actorOwner,
          model.document.id,
          model.release,
          input.requestId,
          fingerprint,
          input.workflow,
          workflow.body,
          input.object,
          encodePrincipalScopes(access.principal),
          publishedRevision ?? null,
          publicationGeneration,
        ],
        client,
      );
      if (inserted.rowCount) await this.db.query("SELECT pg_notify('eigos_automation','run')", [], client);
      const row = (
        await this.db.query(
          `SELECT id,state,digest FROM ${this.db.schema}.workflow_runs WHERE owner=$1 AND request_id=$2`,
          [access.principal.owner, input.requestId],
          client,
        )
      ).rows[0]!;
      if (row.digest !== fingerprint) throw new Conflict('Workflow request ID has different input');
      await access.refresh(client);
      return { id: String(row.id), state: String(row.state) };
    });
  }
  async scanOne(wake?: Date | string | boolean): Promise<boolean> {
    const object = await this.scanObjectRules(wake);
    const process = await this.scanProcessRules(wake);
    return object || process;
  }
  /** Scans one due object-set rule, reporting whether one performed work or needed retry. */
  scanObjectRules(wake?: Date | string | boolean): Promise<boolean> { return this.scanRule(false, wake); }
  /** Scans one due process rule, reporting whether one performed work or needed retry. */
  scanProcessRules(wake?: Date | string | boolean): Promise<boolean> { return this.scanRule(true, wake); }
  private async resolveTriggerDepth(
    client: Sql,
    scopes: readonly string[],
    refs: readonly ObjectRef[],
    sequence?: string,
  ): Promise<{ depth: number; parentRunId?: string }> {
    const uniqueRefs = [...new Map(refs.map(ref => [digest(ref), ref])).values()];
    if (!uniqueRefs.length || !scopes.length) return { depth: 0 };
    const scopeList = [...scopes];
    let eventOwner: string | null = null;
    let executorKind: string | null = null;
    let executorId: string | null = null;
    let taskId: string | null = null;
    if (sequence !== undefined) {
      const primary = uniqueRefs[0]!;
      const edit = (await this.db.query<{
        owner: string; executor_kind: string | null; executor_id: string | null; task_id: string | null;
      }>(
        `SELECT owner,executor_kind,executor_id,task_id FROM ${this.db.schema}.edit_history
          WHERE owner=ANY($1::text[]) AND type=$2 AND id=$3 AND sequence=$4
          ORDER BY array_position($1::text[], owner) LIMIT 1`,
        [scopeList, primary.type, primary.id, sequence], client,
      )).rows[0];
      eventOwner = edit?.owner ?? null;
      executorKind = edit?.executor_kind ?? null;
      executorId = edit?.executor_id ?? null;
      taskId = edit?.task_id ?? null;
    } else {
      const refsJson = JSON.stringify(uniqueRefs);
      const latest = (await this.db.query<{
        owner: string; executor_kind: string | null; executor_id: string | null; task_id: string | null; happened_at: Date;
      }>(
        `WITH refs AS (
           SELECT type, id FROM jsonb_to_recordset($2::jsonb) AS r(type text, id text)
         ),
         latest_edits AS (
           SELECT h.owner, h.executor_kind, h.executor_id, h.task_id, h.happened_at, h.sequence
           FROM ${this.db.schema}.edit_history h
           JOIN refs r ON h.type = r.type AND h.id = r.id
           WHERE h.owner = ANY($1::text[])
           ORDER BY h.happened_at DESC, h.sequence DESC
           LIMIT 1
         ),
         latest_links AS (
           SELECT l.owner, l.executor_kind, l.executor_id, l.task_id, l.happened_at, l.sequence
           FROM ${this.db.schema}.link_history l
           JOIN refs r ON (l.from_type = r.type AND l.from_id = r.id) OR (l.to_type = r.type AND l.to_id = r.id)
           WHERE l.owner = ANY($1::text[])
           ORDER BY l.happened_at DESC, l.sequence DESC
           LIMIT 1
         )
         SELECT owner, executor_kind, executor_id, task_id, happened_at
         FROM (SELECT * FROM latest_edits UNION ALL SELECT * FROM latest_links) combined
         ORDER BY happened_at DESC, sequence DESC
         LIMIT 1`,
        [scopeList, refsJson], client,
      )).rows[0];
      eventOwner = latest?.owner ?? null;
      executorKind = latest?.executor_kind ?? null;
      executorId = latest?.executor_id ?? null;
      taskId = latest?.task_id ?? null;
    }
    if (executorKind === 'workflow' && executorId && uuidPattern.test(executorId)) {
      const parent = (await this.db.query<{ trigger_depth: number }>(
        `SELECT trigger_depth FROM ${this.db.schema}.workflow_runs WHERE id=$1`,
        [executorId], client,
      )).rows[0];
      return { depth: Number(parent?.trigger_depth ?? 0) + 1, parentRunId: executorId };
    }
    if (executorKind === 'scheduled' && executorId) {
      const sched = (await this.db.query<{
        trigger_depth: number | null;
        parent_workflow_run_id: string | null;
        task_workflow_id: string | null;
        task_workflow_depth: number | null;
      }>(
        `SELECT s.trigger_depth, s.parent_workflow_run_id,
                w.id AS task_workflow_id, w.trigger_depth AS task_workflow_depth
         FROM ${this.db.schema}.scheduled_actions s
         LEFT JOIN ${this.db.schema}.workflow_runs w
           ON s.body->>'sourceTaskId' IS NOT NULL
          AND w.proposal_task::text = s.body->>'sourceTaskId'
         WHERE s.id=$1
         ORDER BY CASE WHEN s.owner=$2 THEN 0 ELSE 1 END, s.trigger_depth DESC NULLS LAST, s.created_at DESC
         LIMIT 1`,
        [executorId, eventOwner ?? scopeList[0]!], client,
      )).rows[0];
      if (sched?.trigger_depth !== null && sched?.trigger_depth !== undefined) {
        return {
          depth: Number(sched.trigger_depth) + 1,
          ...(sched.parent_workflow_run_id ? { parentRunId: sched.parent_workflow_run_id } : {}),
        };
      }
      if (sched?.task_workflow_depth !== null && sched?.task_workflow_depth !== undefined) {
        return {
          depth: Number(sched.task_workflow_depth) + 1,
          ...(sched.task_workflow_id ? { parentRunId: sched.task_workflow_id } : {}),
        };
      }
    }
    if (taskId && uuidPattern.test(taskId)) {
      const parent = (await this.db.query<{ id: string; trigger_depth: number }>(
        `SELECT id, trigger_depth FROM ${this.db.schema}.workflow_runs WHERE proposal_task=$1 LIMIT 1`,
        [taskId], client,
      )).rows[0];
      if (parent) {
        return { depth: Number(parent.trigger_depth ?? 0) + 1, parentRunId: parent.id };
      }
    }
    return { depth: 0 };
  }
  private async collectTriggerCandidateRefs(
    graph: Objects,
    input: z.output<typeof objectRule>,
    rootRef: ObjectRef,
    watchedRefs?: readonly ObjectRef[],
  ): Promise<ObjectRef[]> {
    const refs: ObjectRef[] = [rootRef];
    if (input.query.from) refs.push(input.query.from.object);
    if (watchedRefs?.length) {
      refs.push(...watchedRefs);
    } else if (input.onModified) {
      for (const watch of input.onModified.watch) {
        if (!watch.path.length) continue;
        try {
          const related = await relatedProcessObjectsBounded(graph, rootRef, watch.path, {
            maxFanOut: watch.maxFanOut ?? input.maxFanOut ?? DEFAULT_PROCESS_MAX_FAN_OUT,
          });
          refs.push(...related.targets);
        } catch (error) {
          if (!(error instanceof NotFound || error instanceof PermissionDenied)) throw error;
        }
      }
    }
    const derivedPaths = collectDerivedLinkedPaths(graph.model, input.query, rootRef.type);
    for (const path of derivedPaths) {
      try {
        const related = await relatedProcessObjectsBounded(graph, rootRef, path, {
          maxFanOut: input.maxFanOut ?? DEFAULT_PROCESS_MAX_FAN_OUT,
        });
        refs.push(...related.targets);
      } catch (error) {
        if (!(error instanceof NotFound || error instanceof PermissionDenied)) throw error;
      }
    }
    return [...new Map(refs.map(ref => [digest(ref), ref])).values()];
  }
  private async recordRuleScanFailure(
    ruleId: string,
    cas: RuleScanCas,
    owner: string,
    ontology: string,
    consecutiveFailures: number,
    error: unknown,
  ): Promise<{ retryableConflict: boolean; updated: boolean }> {
    const diag = errorDiagnostic(error);
    const code = (error as { code?: string })?.code;
    const retryableConflict = code === '55P03' || code === '40001' || code === '40P01';
    console.error(JSON.stringify({
      event: 'rule_scan_error', ruleId, owner,
      ontology, process: cas.process, retryableConflict,
      consecutiveFailures,
      errorName: diag.name, errorCode: diag.code, message: diag.message,
    }));
    if (retryableConflict) return { retryableConflict: true, updated: false };
    const permanent = error instanceof PermissionDenied || error instanceof Conflict || error instanceof NotFound
      || error instanceof InvalidInput || error instanceof z.ZodError;
    const storedError = error instanceof AgentTargetUnavailable ? error.message
      : `Rule scan failed; review permissions, publication and trigger before enabling it again [${diag.summary}]`;
    const updated = await this.db.transaction(async (tx) => {
      const casWhere = cas.process
        ? `AND to_char(last_scan AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') IS NOT DISTINCT FROM $5
           AND process_commit=$6::bigint
           AND process_cursor IS NOT DISTINCT FROM $7::bigint
           AND match_release IS NOT DISTINCT FROM $8`
        : `AND to_char(last_scan AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') IS NOT DISTINCT FROM $5
           AND match_commit IS NOT DISTINCT FROM $6::bigint
           AND to_char(match_reconciled_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') IS NOT DISTINCT FROM $7
           AND match_release IS NOT DISTINCT FROM $8`;
      const casParams = cas.process
        ? [cas.lastScanUs, cas.processCommit, cas.processCursor, cas.matchRelease]
        : [cas.lastScanUs, cas.matchCommit, cas.matchReconciledAtUs, cas.matchRelease];
      if (error instanceof RulePublicationRequired) {
        const res = await this.db.query(
          `UPDATE ${this.db.schema}.object_rules SET last_scan=now(),error=$2
           WHERE id=$1 AND revision=$3 AND enabled AND $4::boolean ${casWhere}`,
          [ruleId, missingRulePublication, cas.revision, true, ...casParams], tx,
        );
        return (res.rowCount ?? 0) > 0;
      }
      if (permanent) {
        const res = await this.db.query(
          `UPDATE ${this.db.schema}.object_rules
            SET last_scan=now(),enabled=false,status='disabled',consecutive_failures=consecutive_failures+1,error=$2
            WHERE id=$1 AND revision=$3 AND enabled AND $4::boolean
              ${casWhere}`,
          [ruleId, storedError, cas.revision, true, ...casParams],
          tx,
        );
        return (res.rowCount ?? 0) > 0;
      }
      const res = await this.db.query(
        `UPDATE ${this.db.schema}.object_rules
          SET last_scan=now(),
              consecutive_failures=consecutive_failures+1,
              enabled=CASE WHEN consecutive_failures+1>=$4 THEN false ELSE enabled END,
              status=CASE WHEN consecutive_failures+1>=$4 THEN 'disabled' ELSE status END,
              error=$2
          WHERE id=$1 AND revision=$3 AND enabled
            ${casWhere}`,
        [ruleId, storedError, cas.revision, RULE_FAILURE_THRESHOLD, ...casParams],
        tx,
      );
      return (res.rowCount ?? 0) > 0;
    });
    return { retryableConflict: false, updated };
  }
  /**
   * Two-phase commit-aware rule scan:
   * - Phase 0 (read-only, no locks): discovers enabled rules and skips idle rules whose owner's `change_commits`
   *   watermark (checked inside `db.withOwner(actorOwner)` under RLS) has not advanced and `security_epoch` has
   *   not changed, avoiding idle UPDATE churn.
   * - Phase 1 (REPEATABLE READ, READ ONLY transaction, 0ms advisory lock): evaluates matches or process transitions
   *   in a consistent snapshot without holding `pg_advisory_xact_lock_shared('publication', ontology)` or row locks.
   * - Phase 2 (short write transaction): locks `object_rules` (`FOR UPDATE SKIP LOCKED`) with revision, cursor,
   *   release, and microsecond timestamp CAS, takes `pg_advisory_xact_lock_shared('publication', ontology)` briefly
   *   to verify release and full read/write authorization, applies batched writes, and emits at most one coalesced
   *   conditional `UPDATE object_rules`.
   */
  private async scanRule(process: boolean, wake?: Date | string | boolean): Promise<boolean> {
    const force = wake === true;
    const notifiedAt = wake instanceof Date ? wake.toISOString() : typeof wake === 'string' ? wake : null;
    const heartbeatSeconds = idleRuleHeartbeatSeconds();
    const idleMap = process ? this.processRuleIdleChecks : this.objectRuleIdleChecks;

    // Phase 0: read-only candidate discovery (never joins RLS-protected change_commits before setOwner).
    const candidates = (
      await this.db.query(
        `SELECT rule.*,
            to_char(rule.last_scan AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS last_scan_us,
            to_char(rule.match_reconciled_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS match_reconciled_at_us,
            o.release AS active_release,
            (SELECT epoch::text FROM ${this.db.schema}.security_epoch WHERE singleton=true) AS security_epoch,
            (rule.match_reconciled_at IS NULL OR rule.match_reconciled_at<=now()-$2*interval '1 second') AS reconcile_due,
            ($3 > 0 AND (rule.last_scan IS NULL OR rule.last_scan<=now()-$3*interval '1 second')) AS heartbeat_due,
            (rule.last_scan IS NULL OR rule.last_scan<=now()-(CASE WHEN rule.body ? 'onModified' THEN 5 ELSE $4 END)*interval '1 second') AS retry_due
          FROM ${this.db.schema}.object_rules rule
          LEFT JOIN ${this.db.schema}.ontology o ON o.id=rule.ontology
          WHERE rule.enabled AND COALESCE(rule.status, 'active') <> 'paused' AND NOT (rule.body ? 'machineryReview') AND (rule.process_cursor IS NOT NULL)=$1
          ORDER BY rule.last_scan NULLS FIRST, rule.id`,
        [process, reconcileSeconds, heartbeatSeconds, process ? 1 : objectRuleSeconds],
      )
    ).rows;
    if (!candidates.length) {
      idleMap.clear();
      return false;
    }
    const activeIds = new Set(candidates.map(r => String(r.id)));
    for (const id of idleMap.keys()) {
      if (!activeIds.has(id)) idleMap.delete(id);
    }

    const latestByScope = new Map<string, string>();
    for (const rule of candidates) {
      const ruleId = String(rule.id);
      const revision = Number(rule.revision);
      const owner = String(rule.owner);
      const actorOwner = String(rule.actor_owner ?? rule.owner);
      const hasFailures = Number(rule.consecutive_failures ?? 0) > 0 || rule.error !== null;
      const bodyObj = rule.body && typeof rule.body === 'object' ? (rule.body as Record<string, unknown>) : null;
      const intervalMs = (process ? 1 : (bodyObj && 'onModified' in bodyObj ? 5 : objectRuleSeconds)) * 1000;
      const securityEpoch = rule.security_epoch === null || rule.security_epoch === undefined ? null : String(rule.security_epoch);
      const cached = idleMap.get(ruleId);
      const securityEpochChanged = !cached || cached.revision !== revision || cached.securityEpoch !== securityEpoch;

      // Transient failures obey retry_due pacing so temporary errors don't exhaust all 5 strikes in milliseconds.
      if (hasFailures && !force && !rule.retry_due) {
        continue;
      }

      const activeRelease = rule.active_release === null || rule.active_release === undefined ? null : String(rule.active_release);
      const lastScanUs = rule.last_scan_us === null || rule.last_scan_us === undefined ? null : String(rule.last_scan_us);
      const verifiedEffectRelease = rule.match_release === null || rule.match_release === undefined
        ? (rule.effect_release === null || rule.effect_release === undefined ? null : String(rule.effect_release))
        : String(rule.match_release);
      // An unrelated owner commit must not trigger a full clock scan on every worker tick;
      // also pace idle dueAt rules in-memory so zero-change ticks issue 0 UPDATE object_rules.
      if (bodyObj?.dueAt && !force && !hasFailures && rule.last_scan !== null && !rule.heartbeat_due && rule.match_release === activeRelease) {
        if (!rule.retry_due && !securityEpochChanged) continue;
        if (
          cached
          && cached.revision === revision
          && cached.lastScanUs === lastScanUs
          && cached.securityEpoch === securityEpoch
          && performance.now() - cached.checkedMonoMs < intervalMs
        ) {
          continue;
        }
      }
      const mustRun = rule.last_scan === null
        || hasFailures
        || Boolean(rule.heartbeat_due)
        || Boolean(bodyObj?.dueAt && rule.retry_due)
        || activeRelease === null
        || (!process && (
          rule.match_commit === null
          || Boolean(rule.reconcile_due)
          || rule.match_release !== activeRelease
        ))
        || (process && (
          String(rule.process_cursor) !== WHOLE_PROCESS_COMMIT
          || Boolean(bodyObj && 'effect' in bodyObj && verifiedEffectRelease !== activeRelease)
        ));

      if (!mustRun && !force && !securityEpochChanged) {
        const nowMono = performance.now();
        if (
          cached
          && cached.revision === revision
          && notifiedAt !== null
          && cached.notifiedAt === notifiedAt
          && nowMono - cached.checkedMonoMs < intervalMs
        ) {
          continue;
        }
        const scopeKey = `${process ? 'p' : 'o'}\0${actorOwner}\0${owner}`;
        let latest = latestByScope.get(scopeKey);
        if (latest === undefined) {
          latest = await this.db.withOwner(actorOwner, () =>
            process
              ? latestCommit(this.db, owner, this.db.pool)
              : latestCommitForActorScope(this.db, actorOwner, owner),
          );
          latestByScope.set(scopeKey, latest);
        }
        const cursor = process ? String(rule.process_commit) : String(rule.match_commit);
        if (BigInt(latest) <= BigInt(cursor)) {
          idleMap.set(ruleId, { revision, checkedMonoMs: nowMono, notifiedAt, securityEpoch, lastScanUs });
          continue;
        }
      }

      const cas: RuleScanCas = {
        revision,
        lastScanUs,
        process,
        processCommit: String(rule.process_commit),
        processCursor: rule.process_cursor === null || rule.process_cursor === undefined ? null : String(rule.process_cursor),
        matchCommit: rule.match_commit === null || rule.match_commit === undefined ? null : String(rule.match_commit),
        matchRelease: rule.match_release === null || rule.match_release === undefined ? null : String(rule.match_release),
        matchReconciledAtUs: rule.match_reconciled_at_us === null || rule.match_reconciled_at_us === undefined ? null : String(rule.match_reconciled_at_us),
      };
      // Phase 1: Read-only evaluation in REPEATABLE READ outside any publication advisory lock or row lock.
      let phase1Release: string | null = activeRelease;
      let plan: RuleScanPlan;
      try {
        plan = await this.db.transaction(async (client) => {
          await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY', [], client);
          await this.db.setOwner(client, actorOwner);
          const principal = decodePrincipal(owner, rule.scopes, actorOwner);
          requireScope(principal, 'ontology:write');
          const model = await this.metadata.active(String(rule.ontology), client, false);
          phase1Release = model.release;
          const access = await Access.load(this.db, principal, client);
          const input = ruleSchema.parse(rule.body);
          if ('effect' in input) {
            await this.checkDirectEffect(model, input, rule.effect_release ? String(rule.effect_release) : null, client);
          }
          const graph = new Objects(this.db, model, access, client);
          const { definition: body, publication } = await this.ruleDefinition(input, graph);
          this.authorize(access, model, body.steps);
          const requiresWriteScope = body.steps.length > 0 || Boolean(body.proposal)
            || ('notify' in input && input.notify.egressType === 'agent_run');
          if (requiresWriteScope) access.requireWriteScope(owner);
          const mutations = 'process' in input
            ? await this.planProcessScan(
                graph, rule,
                { commit: String(rule.process_commit), sequence: String(rule.process_cursor) },
                input, body,
              )
            // Pause/resume can change enabled without rewriting the saved body.
            : await this.planMatchScan(graph, rule, { ...input, enabled: rule.enabled }, body);
          await access.refresh(client);
          return {
            ...mutations,
            release: model.release,
            visibilityDigest: access.visibilityDigest,
            requirements: access.dataRequirements(),
            requiresWriteScope,
            access,
            publication,
          };
        });
      } catch (error) {
        // Guard against mid-scan publication or security-epoch switches so concurrent mutations do not count as a strike.
        if (error instanceof PermissionDenied || error instanceof Conflict || error instanceof NotFound) {
          let drifted = false;
          try {
            if (phase1Release !== null && (await this.metadata.active(String(rule.ontology))).release !== phase1Release) {
              drifted = true;
            }
          } catch { /* fall through */ }
          if (!drifted && error instanceof PermissionDenied && error.message === 'Permission changed during execution') {
            try {
              const currentEpoch = (await this.db.query<{ epoch: string }>(
                `SELECT epoch::text AS epoch FROM ${this.db.schema}.security_epoch WHERE singleton=true`,
              )).rows[0]?.epoch ?? null;
              if (currentEpoch !== securityEpoch) drifted = true;
            } catch { /* fall through */ }
          }
          if (drifted) {
            idleMap.delete(ruleId);
            return true;
          }
        }
        const { retryableConflict, updated } = await this.recordRuleScanFailure(
          ruleId, cas, owner, String(rule.ontology),
          Number(rule.consecutive_failures ?? 0), error,
        );
        if (retryableConflict) {
          idleMap.delete(ruleId);
          return true;
        }
        if (!updated) {
          idleMap.delete(ruleId);
          continue;
        }
        idleMap.set(ruleId, { revision, checkedMonoMs: performance.now(), notifiedAt, securityEpoch, lastScanUs });
        return true;
      }

      // Skip Phase 2 completely when Phase 1 produced zero mutations and zero object_rules column updates,
      // preventing 0ms hot-spins and avoiding unnecessary row/advisory lock acquisitions.
      const hasPlannedMutations = plan.matchesToUpsert.length > 0
        || plan.matchesToUnmatch.length > 0
        || plan.runsToInsert.length > 0
        || plan.notificationsToInsert.length > 0
        || plan.setLastScan !== 'keep'
        || plan.matchCommit !== undefined
        || plan.matchRelease !== undefined
        || plan.matchVisibility !== undefined
        || Boolean(plan.setReconciledAt)
        || plan.processCommit !== undefined
        || plan.processCursor !== undefined
        || hasFailures;
      if (!hasPlannedMutations) {
        idleMap.set(ruleId, { revision, checkedMonoMs: performance.now(), notifiedAt, securityEpoch, lastScanUs });
        continue;
      }

      // Phase 2: Short atomic commit transaction.
      // Lock ordering is strictly object_rules (FOR UPDATE SKIP LOCKED) -> publication SHARED,
      // matching Automation.rule / verifyProcessTrigger and preventing 3-way deadlocks with Metadata.activate.
      let commitResult:
        | { status: 'committed'; mutated: boolean }
        | { status: 'skip_candidate' }
        | { status: 'retry_next' };
      try {
        commitResult = await this.db.transaction(async (tx) => {
          const locked = (
            await this.db.query(
              `SELECT id,revision,enabled,status,pause_reason,body,name,last_scan,process_commit,process_cursor,match_commit,match_release,consecutive_failures,error,
                  to_char(last_scan AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS last_scan_us,
                  to_char(match_reconciled_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS match_reconciled_at_us
                FROM ${this.db.schema}.object_rules
                WHERE id=$1 AND enabled AND COALESCE(status, 'active') <> 'paused' AND revision=$2
                FOR UPDATE SKIP LOCKED`,
              [ruleId, revision],
              tx,
            )
          ).rows[0];
          if (!locked) return { status: 'skip_candidate' as const };
          if ((locked.last_scan_us ?? null) !== cas.lastScanUs) {
            return { status: 'skip_candidate' as const };
          }
          if ((locked.match_release ?? null) !== cas.matchRelease) {
            return { status: 'skip_candidate' as const };
          }
          if (process) {
            if (
              String(locked.process_commit) !== cas.processCommit
              || (locked.process_cursor === null || locked.process_cursor === undefined ? null : String(locked.process_cursor)) !== cas.processCursor
            ) {
              return { status: 'skip_candidate' as const };
            }
          } else {
            const lockedMatch = locked.match_commit === null ? null : String(locked.match_commit);
            if (
              lockedMatch !== cas.matchCommit
              || (locked.match_reconciled_at_us ?? null) !== cas.matchReconciledAtUs
            ) {
              return { status: 'skip_candidate' as const };
            }
          }

          const live = await this.metadata.active(String(rule.ontology), tx, true);
          if (live.release !== plan.release) {
            return { status: 'retry_next' as const };
          }

          await this.db.setOwner(tx, actorOwner);
          try {
            await plan.access.refresh(tx);
            if (
              !(await plan.access.canReturn(plan.requirements, tx))
              || plan.access.visibilityDigest !== plan.visibilityDigest
              || !plan.access.canReadScope(owner)
              || (plan.requiresWriteScope && !plan.access.canWriteScope(owner))
            ) {
              return { status: 'retry_next' as const };
            }
          } catch (error) {
            if (error instanceof PermissionDenied) return { status: 'retry_next' as const };
            throw error;
          }

          if (plan.publication) {
            // Do not advance a cursor or queue a run if publication changed while the scan was planning.
            const publication = plan.publication;
            const current = await readRuleWorkflowPublication(this.db, {
              id: publication.id, owner, ontology: live.document.id,
            }, tx, true);
            if (!current || current.publication_generation !== publication.publication_generation
                || current.published_revision !== publication.published_revision
                || current.published_release !== publication.published_release
                || current.published_target !== publication.published_target
                || (plan.runsToInsert.some(run => run.body.proposal?.llm)
                  && digest(current.published_body) !== digest(publication.published_body))) {
              return { status: 'retry_next' as const };
            }
          }

          // Wave 1 F3: Evaluate platform safe defaults, sliding-window storm breaker, cooldown,
          // rate limit, and persisted daily run cap ONLY when triggers were produced (zero idle overhead).
          let admittedRuns = plan.runsToInsert;
          let admittedNotifications = plan.notificationsToInsert;
          const totalTriggers = plan.runsToInsert.length + plan.notificationsToInsert.length;
          if (totalTriggers > 0) {
            const guardrails = resolveRuleGuardrails(locked.body);
            const candidates = [
              ...plan.runsToInsert.map(r => ({ targetKey: `${r.objectRef.type}:${r.objectRef.id}`, objectRef: r.objectRef })),
              ...plan.notificationsToInsert.map(n => ({ targetKey: `${n.object.type}:${n.object.id}`, objectRef: n.object })),
            ];
            const evalRes = await evaluateRuleGuardrailsTx(this.db, tx, {
              ruleId,
              owner,
              ontology: live.document.id,
              guardrails,
              candidates,
            });
            if (evalRes.stormTripped && evalRes.stormMetrics) {
              const metrics = evalRes.stormMetrics;
              const stormError = `Storm breaker tripped: ${metrics.observedTriggers} triggers in ${metrics.windowSeconds}s (limit ${metrics.maxTriggersInWindow})`;
              const parsedNotify = (locked.body && typeof locked.body === 'object' && 'notify' in (locked.body as Record<string, unknown>))
                ? notifySchema.safeParse((locked.body as { notify?: unknown }).notify)
                : undefined;
              // A storm alert belongs in the inbox. It must never start another run.
              const stormNotify = parsedNotify?.success && parsedNotify.data.egressType !== 'agent_run' ? parsedNotify.data : undefined;
              const stormEgressTarget = stormNotify?.egressTarget ?? null;
              const stormEgressType = stormNotify?.egressType ?? null;

              // Atomically pause rule in PG (persists across restarts until explicitly resumed).
              await this.db.query(
                `UPDATE ${this.db.schema}.object_rules
                    SET enabled = false,
                        status = 'paused',
                        pause_reason = $2,
                        paused_at = $3::timestamptz,
                        storm_metrics = $4::jsonb,
                        error = $5,
                        last_scan = now()
                  WHERE id = $1`,
                [
                  ruleId,
                  STORM_BREAKER_PAUSE_REASON,
                  metrics.trippedAt,
                  JSON.stringify(metrics),
                  stormError,
                ],
                tx,
              );

              // Zero-LLM deterministic storm alert persisted into process_notifications.
              await emitCollapsedNotificationTx(this.db, tx, {
                owner,
                actorOwner,
                tenantId: live.document.id,
                ontology: live.document.id,
                ruleId,
                requestId: `storm-breaker:${ruleId}:${metrics.trippedAt}`,
                object: metrics.lastObjectRef ?? { type: 'AutomateRule', id: ruleId },
                trigger: {
                  ruleId,
                  revision,
                  sequence: String(Date.parse(metrics.trippedAt)),
                  process: {
                    type: 'AutomateStormBreaker',
                    to: 'paused',
                  },
                },
                scopes: plan.access.principal.scopes, clientId: plan.access.principal.clientId, memberAccess: plan.access.principal.memberAccess,
                message: `[STORM_BREAKER_TRIPPED] Rule "${String(locked.name)}" auto-paused: ${metrics.observedTriggers} triggers in ${metrics.windowSeconds}s (limit ${metrics.maxTriggersInWindow})`,
                availableAt: new Date(metrics.trippedAt),
                dedupKey: `automate:storm_breaker:${live.document.id}:${ruleId}`,
                collapseWindowSeconds: 300,
                egressTarget: stormEgressTarget,
                egressType: stormEgressType,
                inboxImmediate: true,
                now: new Date(metrics.trippedAt),
              });

              return { status: 'committed' as const, mutated: true };
            }

            const admittedSet = new Set(evalRes.admittedIndices);
            admittedRuns = plan.runsToInsert.filter((_, idx) => admittedSet.has(idx));
            const runOffset = plan.runsToInsert.length;
            admittedNotifications = plan.notificationsToInsert.filter((_, idx) => admittedSet.has(runOffset + idx));
          }

          if (plan.matchesToUpsert.length) {
            await this.db.query(
              `INSERT INTO ${this.db.schema}.rule_matches(rule_id,type,id,matched,revision,generation,observed_digest)
               SELECT $1,u.type,u.id,true,u.revision,u.generation,u.observed_digest
               FROM unnest($2::text[],$3::text[],$4::bigint[],$5::bigint[],$6::text[])
                 AS u(type,id,revision,generation,observed_digest)
               ON CONFLICT(rule_id,type,id)
               DO UPDATE SET matched=true,revision=excluded.revision,generation=excluded.generation,observed_digest=excluded.observed_digest`,
              [
                ruleId,
                plan.matchesToUpsert.map(m => m.type),
                plan.matchesToUpsert.map(m => m.id),
                plan.matchesToUpsert.map(m => m.revision),
                plan.matchesToUpsert.map(m => m.generation),
                plan.matchesToUpsert.map(m => m.observedDigest),
              ],
              tx,
            );
          }

          const unmatchWithGen = plan.matchesToUnmatch.filter(m => m.generation !== null);
          if (unmatchWithGen.length) {
            await this.db.query(
              `UPDATE ${this.db.schema}.rule_matches m
               SET matched=false,generation=u.generation
               FROM unnest($2::text[],$3::text[],$4::bigint[]) AS u(type,id,generation)
               WHERE m.rule_id=$1 AND m.type=u.type AND m.id=u.id`,
              [
                ruleId,
                unmatchWithGen.map(m => m.type),
                unmatchWithGen.map(m => m.id),
                unmatchWithGen.map(m => m.generation!),
              ],
              tx,
            );
          }
          const unmatchPlain = plan.matchesToUnmatch.filter(m => m.generation === null);
          if (unmatchPlain.length) {
            await this.db.query(
              `UPDATE ${this.db.schema}.rule_matches m
               SET matched=false
               FROM unnest($2::text[],$3::text[]) AS u(type,id)
               WHERE m.rule_id=$1 AND m.type=u.type AND m.id=u.id`,
              [
                ruleId,
                unmatchPlain.map(m => m.type),
                unmatchPlain.map(m => m.id),
              ],
              tx,
            );
          }

          if (plan.checkMatchLimit !== undefined && plan.matchesToUpsert.length) {
            const { rows: [count] } = await this.db.query(
              `SELECT count(*)::int AS n FROM ${this.db.schema}.rule_matches WHERE rule_id=$1 AND matched`,
              [ruleId],
              tx,
            );
            if (count!.n > plan.checkMatchLimit) {
              throw new LimitExceededError('Rule matches more than ' + plan.checkMatchLimit + ' objects', { details: { limit: plan.checkMatchLimit } });
            }
          }

          if (admittedNotifications.length) {
            await queueNotifications(this.db, tx, admittedNotifications);
          }

          if (admittedRuns.length) {
            const publication = plan.publication;
            const configured = publication && admittedRuns.some(run => run.body.proposal?.llm);
            const pin = configured ? pinWorkflowLlm(publication.id, publication.published_revision, plan.release, publication.published_body) : null;
            const inserted = await this.db.query(
              `INSERT INTO ${this.db.schema}.workflow_runs(
                 id,owner,actor_owner,ontology,release,request_id,digest,workflow_id,rule_id,body,object_ref,scopes,available_at,process_trigger,trigger_depth,workflow_revision,workflow_llm_digest,publication_generation
               )
               SELECT u.id,u.owner,u.actor_owner,u.ontology,u.release,u.request_id,u.digest,u.workflow_id,$18::uuid,
                      u.body,u.object_ref,u.scopes,COALESCE(u.available_at,now()),u.process_trigger,u.trigger_depth,$15,$16,$17
               FROM unnest(
                 $1::uuid[],$2::text[],$3::text[],$4::text[],$5::text[],$6::text[],$7::text[],$8::uuid[],
                 $9::jsonb[],$10::jsonb[],$11::jsonb[],$12::timestamptz[],$13::jsonb[],$14::integer[]
               ) AS u(id,owner,actor_owner,ontology,release,request_id,digest,workflow_id,body,object_ref,scopes,available_at,process_trigger,trigger_depth)
               ON CONFLICT(owner,request_id) DO NOTHING
               RETURNING id`,
              [
                admittedRuns.map(r => r.id),
                admittedRuns.map(r => r.owner),
                admittedRuns.map(r => r.actorOwner),
                admittedRuns.map(r => r.ontology),
                admittedRuns.map(r => r.release),
                admittedRuns.map(r => r.requestId),
                admittedRuns.map(r => r.fingerprint),
                admittedRuns.map(r => r.workflowId),
                admittedRuns.map(r => JSON.stringify(configured ? publication.published_body : r.body)),
                admittedRuns.map(r => JSON.stringify(r.objectRef)),
                admittedRuns.map(r => r.scopes),
                admittedRuns.map(r => r.availableAt),
                admittedRuns.map(r => (r.processTrigger ? JSON.stringify(r.processTrigger) : null)),
                admittedRuns.map(r => r.triggerDepth),
                publication?.published_revision ?? null,
                pin,
                publication?.publication_generation ?? null,
                ruleId,
              ],
              tx,
            );
            if (inserted.rowCount) {
              await this.db.query("SELECT pg_notify('eigos_automation','run')", [], tx);
            }
          }

          // Emit at most ONE coalesced conditional UPDATE on object_rules.
          const sets: string[] = [];
          const params: unknown[] = [ruleId];
          if (plan.setLastScan === 'now') {
            sets.push('last_scan=now()');
          } else if (plan.setLastScan === 'null') {
            sets.push('last_scan=NULL');
          }
          if (plan.matchCommit !== undefined) {
            params.push(plan.matchCommit);
            sets.push(`match_commit=$${params.length}`);
          }
          if (plan.matchRelease !== undefined) {
            params.push(plan.matchRelease);
            sets.push(`match_release=$${params.length}`);
          }
          if (plan.matchVisibility !== undefined) {
            params.push(plan.matchVisibility);
            sets.push(`match_visibility=$${params.length}`);
          }
          if (plan.setReconciledAt) {
            sets.push('match_reconciled_at=now()');
          }
          if (plan.processCommit !== undefined) {
            params.push(plan.processCommit);
            sets.push(`process_commit=$${params.length}`);
          }
          if (plan.processCursor !== undefined) {
            params.push(plan.processCursor);
            sets.push(`process_cursor=$${params.length}`);
          }
          if (Number(locked.consecutive_failures ?? 0) !== 0 || locked.error !== null) {
            sets.push('consecutive_failures=0,error=NULL');
          }
          if (sets.length) {
            await this.db.query(
              `UPDATE ${this.db.schema}.object_rules SET ${sets.join(',')} WHERE id=$1`,
              params,
              tx,
            );
          }

          const mutated = sets.length > 0
            || plan.matchesToUpsert.length > 0
            || plan.matchesToUnmatch.length > 0
            || plan.runsToInsert.length > 0
            || plan.notificationsToInsert.length > 0;
          return { status: 'committed' as const, mutated };
        });
      } catch (error) {
        const { retryableConflict, updated } = await this.recordRuleScanFailure(
          ruleId, cas, owner, String(rule.ontology),
          Number(rule.consecutive_failures ?? 0), error,
        );
        if (retryableConflict) {
          idleMap.delete(ruleId);
          return true;
        }
        if (!updated) {
          idleMap.delete(ruleId);
          continue;
        }
        idleMap.set(ruleId, { revision, checkedMonoMs: performance.now(), notifiedAt, securityEpoch, lastScanUs });
        return true;
      }

      if (commitResult.status === 'skip_candidate') {
        idleMap.delete(ruleId);
        continue;
      }
      if (commitResult.status === 'retry_next') {
        idleMap.delete(ruleId);
        return true;
      }
      if (!commitResult.mutated) {
        idleMap.set(ruleId, { revision, checkedMonoMs: performance.now(), notifiedAt, securityEpoch, lastScanUs });
        continue;
      }
      if (plan.setLastScan === 'null' || plan.moreBacklog) {
        idleMap.delete(ruleId);
      } else {
        idleMap.set(ruleId, { revision, checkedMonoMs: performance.now(), notifiedAt, securityEpoch, lastScanUs });
      }
      return true;
    }

    return false;
  }
  /**
   * An object-set rule consumes its owner's committed changes from its own position. It re-reads its whole set on its
   * first scan, after the publication or the rule principal's visibility changed, when more objects changed than one
   * scan re-evaluates, when a change touched the footprint of a rule that depends on relationships or derived
   * properties, and once per reconcile interval. Otherwise it re-evaluates only the objects that changed, and a scan
   * without a relevant change short-circuits without writing.
   */
  private async planMatchScan(graph: Objects, rule: Record<string, unknown>,
    input: z.output<typeof objectRule>, body: z.output<typeof workflowSchema>): Promise<RuleScanMutations> {
    const { access, client, model } = graph;
    for (const type of model.concreteTypes(input.query.type)) {
      access.readMetadata(model, type);
      validateFieldWatch(graph, type, input.onModified?.watch);
    }
    const ruleId = String(rule.id), revision = Number(rule.revision);
    const scopes = [...access.readableScopes];
    const latest = await latestCommitForScopes(this.db, scopes, client), visibility = access.visibilityDigest;
    const full = async (): Promise<RuleScanMutations> => {
      const evaluated = await this.planEvaluateMatches(graph, ruleId, revision, input, body);
      // Keep the previous checkpoint until all batches finish. Only committed observations
      // suppress duplicates on a new snapshot. Change last_scan for the Phase 2 CAS.
      if (evaluated.moreBacklog) return { ...evaluated, setLastScan: 'now' };
      const hasWork =
        evaluated.matchesToUpsert.length > 0
        || evaluated.matchesToUnmatch.length > 0
        || evaluated.runsToInsert.length > 0
        || evaluated.notificationsToInsert.length > 0;
      const metadataUnchanged =
        rule.last_scan !== null
        && rule.match_commit !== null
        && String(rule.match_commit) === latest
        && rule.match_release === model.release
        && rule.match_visibility === visibility
        && !rule.reconcile_due
        && !rule.heartbeat_due
        && Number(rule.consecutive_failures ?? 0) === 0
        && rule.error === null;
      // Avoid empty UPDATE object_rules churn on idle dueAt clock scans when nothing became due.
      if (input.dueAt && !hasWork && metadataUnchanged) {
        return {
          ...evaluated,
          setLastScan: 'keep',
        };
      }
      return {
        ...evaluated,
        setLastScan: 'now',
        matchCommit: latest,
        matchRelease: model.release,
        matchVisibility: visibility,
        setReconciledAt: true,
      };
    };
    if (input.dueAt || rule.match_commit === null || rule.match_release !== model.release || rule.match_visibility !== visibility || rule.reconcile_due)
      return full();
    const position = String(rule.match_commit);
    if (BigInt(latest) <= BigInt(position)) {
      const needsTimestamp = rule.last_scan === null || Boolean(rule.heartbeat_due)
        || Number(rule.consecutive_failures ?? 0) !== 0 || rule.error !== null;
      return {
        matchesToUpsert: [],
        matchesToUnmatch: [],
        runsToInsert: [],
        notificationsToInsert: [],
        setLastScan: needsTimestamp ? 'now' : 'keep',
      };
    }
    const footprint = queryFootprint(model, input.query, input.onModified?.watch);
    let end: string;
    let evaluated: Pick<RuleScanMutations, 'matchesToUpsert' | 'matchesToUnmatch' | 'runsToInsert' | 'notificationsToInsert' | 'checkMatchLimit' | 'moreBacklog'> = {
      matchesToUpsert: [],
      matchesToUnmatch: [],
      runsToInsert: [],
      notificationsToInsert: [],
    };
    if (footprint.local) {
      const changed = await changedObjectsForScopes(this.db, scopes, model.projection, footprint.types, client, position, latest);
      if (!changed.refs) return full();
      if (changed.refs.length) evaluated = await this.planEvaluateMatches(graph, ruleId, revision, input, body, changed.refs);
      end = changed.end;
    } else {
      const changed = await footprintChangedForScopes(this.db, scopes, footprint, client, position, latest);
      if (changed.changed) return full();
      end = changed.end;
    }
    if (evaluated.moreBacklog) return { ...evaluated, setLastScan: 'now' };
    // A window that stopped short of the latest commit leaves the rule due, so the backlog drains on the next scans.
    const drained = end === latest;
    const commitMoved = end !== position;
    return {
      ...evaluated,
      ...(commitMoved ? { matchCommit: end } : {}),
      setLastScan: drained ? (commitMoved || rule.last_scan === null || Boolean(rule.heartbeat_due) ? 'now' : 'keep') : 'null',
      moreBacklog: !drained,
    };
  }
  readonly #reviews = new FrozenRuleReviews();
  /** Internal recovery diagnostic. Never returns a plan that the dispatcher can commit. */
  async previewFrozenRule(caller: Access, expected: PublishedOntology, { id, revision }: { id: string; revision: number }) {
    return this.#withFrozenRule(caller, expected, { id, revision }, async (graph, input, workflow) => {
      const { matchedCount, plan } = await this.#evaluateMatches(graph, id, revision, input, workflow.definition, objectMatchLimit);
      return {
        id, revision, release: graph.model.release, commit: await latestCommit(this.db, graph.owner, graph.client),
        matched: matchedCount, plannedRuns: plan.runsToInsert.length, upserts: plan.matchesToUpsert.length,
        removals: plan.matchesToUnmatch.length, dispatchLimit: fieldMatchLimit, overLimit: matchedCount > fieldMatchLimit,
        canDispatch: false as const,
      };
    });
  }
  previewFrozenRuleBatch(caller: Access, expected: PublishedOntology, rule: { id: string; revision: number }, previous?: FrozenBatch) {
    const prior = structuredClone(previous);
    return this.#frozenReview(caller, expected, rule, snapshot => this.#reviews.next(snapshot, prior));
  }
  verifyFrozenRuleBatches(caller: Access, expected: PublishedOntology, rule: { id: string; revision: number }, pages: readonly FrozenBatch[]) {
    const receipts = structuredClone(pages);
    return this.#frozenReview(caller, expected, rule, snapshot => this.#reviews.verify(snapshot, receipts));
  }
  #frozenReview<T>(caller: Access, expected: PublishedOntology, { id, revision }: { id: string; revision: number },
    check: (snapshot: Awaited<ReturnType<typeof frozenSnapshot>>) => Promise<T>) {
    return this.#withFrozenRule(caller, expected, { id, revision }, async (graph, input, workflow, stored) => {
      if (input.query.asOf || input.query.from) throw new Conflict('Frozen batches require a live root query');
      const items = await graph.queryAll(input.query, objectMatchLimit);
      const commit = await latestCommit(this.db, graph.owner, graph.client);
      const binding = { id, revision, stored, workflow, owner: graph.owner, actor: caller.actorOwner,
        ontology: graph.model.document.id, release: graph.model.release, visibility: graph.access.visibilityDigest };
      return check(await frozenSnapshot(graph, id, input.workflow, binding, commit, items, fieldMatchLimit, async refs => {
        const { matchedCount, plan } = await this.#evaluateMatches(graph, id, revision, input, workflow.definition, objectMatchLimit, refs);
        if (matchedCount !== refs.length || plan.matchesToUnmatch.length) throw new Conflict('Frozen page membership changed');
        return plan.runsToInsert;
      }));
    });
  }
  async #withFrozenRule<T>(caller: Access, expected: PublishedOntology, { id, revision }: { id: string; revision: number },
    inspect: (graph: Objects, input: z.output<typeof objectRule>, workflow: Awaited<ReturnType<Automation['ruleDefinition']>>,
      stored: unknown) => Promise<T>) {
    const owner = caller.principal.owner;
    requireScope(caller.principal, 'ontology:read');
    requireScope(caller.principal, 'ontology:write');
    const fetchRule = async (client: Sql) => (await this.db.query(
      `SELECT body,scopes,match_commit,match_release,match_visibility,process_commit,process_cursor FROM ${this.db.schema}.object_rules
       WHERE id=$1 AND revision=$2 AND owner=$3 AND ontology=$4 AND NOT enabled
         AND coalesce(actor_owner,owner)=$5`,
      [id, revision, owner, expected.document.id, caller.actorOwner], client)).rows[0];
    const checked = await this.db.transaction(async client => {
      await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY', [], client);
      await this.db.setOwner(client, caller.actorOwner);
      const model = await this.metadata.active(expected.document.id, client, false);
      if (expected.scenario || model.release !== expected.release) throw new Conflict('Stale rule preview release');
      await caller.refresh(client);
      caller.requireWriteScope(owner);
      caller.require(model.document.id, 'view_definition', model.document.id);
      const rule = await fetchRule(client);
      if (!rule) throw new NotFound('Frozen rule unavailable');
      const input = objectRule.parse(rule.body);
      if (!input.onModified || input.onModified.watch.some(watch => watch.path.length))
        throw new Conflict('Preview requires a root field watch');
      const principal = decodePrincipal(owner, rule.scopes, caller.actorOwner);
      requireScope(principal, 'ontology:write');
      const access = await Access.load(this.db, principal, client);
      access.requireWriteScope(owner);
      if (access.visibilityDigest !== caller.visibilityDigest) throw new PermissionDenied('Rule visibility mismatch');
      const graph = new Objects(this.db, model, access, client);
      const workflow = await this.ruleDefinition(input, graph);
      const { definition } = workflow;
      this.authorize(access, model, definition.steps);
      if (definition.proposal) authorizeCognitive(access, model, definition.proposal);
      for (const type of model.concreteTypes(input.query.type)) {
        access.readMetadata(model, type);
        validateFieldWatch(graph, type, input.onModified.watch);
      }
      const result = await inspect(graph, input, workflow, rule);
      return { result, access, visibility: access.visibilityDigest, stored: digest(rule) };
    });
    // A refresh in the scan's repeatable-read snapshot cannot see a concurrent revocation.
    // Re-authorize both identities and every captured read before releasing any evidence.
    return this.db.transaction(async client => {
      await this.db.query('SET TRANSACTION READ ONLY', [], client);
      await this.db.setOwner(client, caller.actorOwner);
      const model = await this.metadata.active(expected.document.id, client, false);
      const current = await fetchRule(client);
      if (!current || model.release !== expected.release || digest(current) !== checked.stored)
        throw new Conflict('Frozen rule or publication changed during review');
      const requester = await caller.fork(client);
      requester.require(model.document.id, 'view_definition', model.document.id);
      const { access, visibility } = checked;
      await access.refresh(client);
      for (const identity of [requester, access]) {
        identity.requireReadScope(owner);
        identity.requireWriteScope(owner);
        if (identity.actorOwner !== caller.actorOwner || identity.visibilityDigest !== visibility ||
            !await identity.checkReturnRequirements(access.requirements(), client))
          throw new PermissionDenied('Rule visibility changed during review');
      }
      return checked.result;
    });
  }
  /** Evaluates a rule's matches in read-only Phase 1, returning pure write intents for Phase 2 commit. */
  private async planEvaluateMatches(graph: Objects, ruleId: string, revision: number,
    input: z.output<typeof objectRule>, body: z.output<typeof workflowSchema>, candidates?: readonly ObjectRef[]) {
    const liveWatch = input.onModified && input.enabled && !input.query.asOf;
    const limit = input.dueAt || (input.onModified && !liveWatch) ? fieldMatchLimit : objectMatchLimit;
    return (await this.#evaluateMatches(graph, ruleId, revision, input, body, limit, candidates,
      { dispatchLimit: liveWatch ? fieldMatchLimit : Infinity })).plan;
  }
  async #evaluateMatches(graph: Objects, ruleId: string, revision: number,
    input: z.output<typeof objectRule>, body: z.output<typeof workflowSchema>, limit: number, candidates?: readonly ObjectRef[],
    { preview, dispatchLimit = Infinity }: { preview?: { evaluatedAt: number; waiting: ObjectRef[] }; dispatchLimit?: number } = {}) {
    const { access, client, model, owner } = graph;
    const matched = new Map<string, ObjectData>();
    if (candidates) {
      const keys = new Set(candidates.map(ref => digest(ref)));
      for (let i = 0; i < candidates.length; i += 100)
        for (const item of await graph.queryAmong(input.query, candidates.slice(i, i + 100).map(ref => ref.id)))
          if (keys.has(digest(item.ref))) matched.set(digest(item.ref), item);
    } else if (!input.query.asOf && limit === objectMatchLimit) {
      // The read-only transaction already pins the snapshot. Paging a sorted/derived
      // query would rebuild and sort the entire result for every 100 objects.
      for (const item of await graph.queryAll(input.query, limit)) matched.set(digest(item.ref), item);
    } else {
      let cursor: string | undefined;
      do {
        const page = await graph.query({ ...input.query, limit: 100, cursor });
        cursor = page.cursor;
        for (const item of page.items) {
          matched.set(digest(item.ref), item);
          if (matched.size > limit) throw new LimitExceededError('Rule matches more than ' + limit + ' objects', { details: { limit } });
        }
      } while (cursor);
    }
    // Enforce the cap on the whole query before filtering out future or undated objects.
    const observations = new Map<string, string>();
    if (input.dueAt) {
      const now = preview?.evaluatedAt ?? await clockTime(graph);
      for (const [key, item] of matched) {
        const observed = await dueObservation(graph, item, input.dueAt, now, preview?.waiting);
        if (observed) observations.set(key, observed);
        else matched.delete(key);
      }
    }
    const previous = (candidates
      ? await this.db.query(`SELECT m.* FROM ${this.db.schema}.rule_matches m
          JOIN unnest($2::text[],$3::text[]) AS candidate(type,id) ON candidate.type=m.type AND candidate.id=m.id WHERE m.rule_id=$1`,
          [ruleId, candidates.map(ref => ref.type), candidates.map(ref => ref.id)], client)
      : await this.db.query(`SELECT * FROM ${this.db.schema}.rule_matches WHERE rule_id=$1`, [ruleId], client)).rows;
    const prior = new Map(previous.map((item) => [digest({ type: item.type, id: item.id }), item]));
    const matchesToUpsert: MatchUpsertIntent[] = [];
    const matchesToUnmatch: MatchUnmatchIntent[] = [];
    const runsToInsert: WorkflowRunIntent[] = [];
    // Reserve slots for departures so replacing members at the object-set ceiling
    // cannot temporarily overflow it or lose a pending removal.
    const departures = [...prior].filter(([key, row]) => row.matched && !matched.has(key));
    const removalRuns = input.onRemoved ? departures.length : 0;
    const names = [...new Set(input.onModified?.watch.flatMap(w => w.path.length ? [] : w.properties))];
    const rootVisibility = names.length && matched.size > 1 && dispatchLimit !== Infinity
      ? await graph.propertyVisibility([...matched.values()].map(({ ref }) => ({ ref, names })))
      : undefined;
    let newlyMatchedCount = 0, moreBacklog = false;
    const encodedScopes = encodePrincipalScopes(access.principal);
    const depthScopes = [...access.readableScopes];
    for (const [key, item] of matched) {
      const before = prior.get(key);
      let observed: string | null = null;
      let watchedRefs: ObjectRef[] | undefined;
      if (input.dueAt) {
        observed = observations.get(key)!;
      } else if (input.onModified) {
        const snapshot = await fieldWatchSnapshot(graph, item, input.onModified.watch, {
          ruleId,
          defaultMaxFanOut: input.maxFanOut,
          rootVisibility,
        });
        observed = snapshot.digest;
        watchedRefs = snapshot.touchedRefs;
      }
      const revised = input.dueAt && before?.matched && before.observed_digest === observed && Number(before.revision) !== item.revision;
      if (revised && await clockCommitted(graph, clockRun(ruleId, revision, model.release, observed!, Number(before.revision)).requestId))
        continue;
      const triggered = !before?.matched ? !input.onModified || input.onModified.includeAdded
        : Boolean(revised || (input.onModified || input.dueAt) && before.observed_digest !== observed);
      const generation = Number(before?.generation ?? 0) + (triggered ? 1 : 0);
      if (!triggered && before?.matched && Number(before.revision) === item.revision && (before.observed_digest ?? null) === observed) continue;
      if (!before?.matched) newlyMatchedCount++;
      if ((triggered && runsToInsert.length + removalRuns >= dispatchLimit) || (!before?.matched && removalRuns > dispatchLimit)) {
        moreBacklog = true;
        continue; // Leave the old digest and generation intact for the next scan.
      }
      if (triggered) {
        const candidateRefs = await this.collectTriggerCandidateRefs(graph, input, item.ref, watchedRefs);
        const { depth, parentRunId } = await this.resolveTriggerDepth(client, depthScopes, candidateRefs);
        if (depth > MAX_TRIGGER_DEPTH) {
          console.error(JSON.stringify({
            event: 'automation_recursion_limit', ruleId, owner, ontology: model.document.id,
            objectRef: item.ref, parentWorkflowRunId: parentRunId, triggerDepth: depth, maxTriggerDepth: MAX_TRIGGER_DEPTH,
          }));
        } else {
          const due = input.dueAt && clockRun(ruleId, revision, model.release, observed!, item.revision);
          const fingerprint = due?.fingerprint ?? digest([ruleId, revision, item.ref, generation]);
          runsToInsert.push({
            id: randomUUID(),
            owner,
            actorOwner: access.actorOwner,
            ontology: model.document.id,
            release: model.release,
            requestId: due?.requestId ?? 'rule:' + fingerprint,
            fingerprint,
            workflowId: input.workflow,
            body,
            objectRef: item.ref,
            scopes: encodedScopes,
            availableAt: null,
            processTrigger: null,
            triggerDepth: depth,
          });
        }
      }
      matchesToUpsert.push({
        type: item.ref.type,
        id: item.ref.id,
        revision: item.revision,
        generation,
        observedDigest: observed,
      });
    }
    for (const [, item] of departures) {
      if (input.onRemoved) {
        if (runsToInsert.length >= dispatchLimit) {
          moreBacklog = true;
          continue;
        }
        const ref: ObjectRef = { type: String(item.type), id: String(item.id) };
        const generation = Number(item.generation ?? 0) + 1;
        const candidateRefs = await this.collectTriggerCandidateRefs(graph, input, ref);
        const { depth, parentRunId } = await this.resolveTriggerDepth(client, depthScopes, candidateRefs);
        if (depth > MAX_TRIGGER_DEPTH) {
          console.error(JSON.stringify({
            event: 'automation_recursion_limit', ruleId, owner, ontology: model.document.id,
            objectRef: ref, parentWorkflowRunId: parentRunId, triggerDepth: depth, maxTriggerDepth: MAX_TRIGGER_DEPTH,
            trigger: 'onRemoved',
          }));
        } else {
          const fingerprint = digest([ruleId, revision, ref, generation, 'removed']);
          runsToInsert.push({
            id: randomUUID(),
            owner,
            actorOwner: access.actorOwner,
            ontology: model.document.id,
            release: model.release,
            requestId: 'rule:' + fingerprint,
            fingerprint,
            workflowId: input.workflow,
            body,
            objectRef: ref,
            scopes: encodedScopes,
            availableAt: null,
            processTrigger: null,
            triggerDepth: depth,
          });
        }
        matchesToUnmatch.push({ type: String(item.type), id: String(item.id), generation });
      } else {
        matchesToUnmatch.push({ type: String(item.type), id: String(item.id), generation: null });
      }
    }
    if (candidates && newlyMatchedCount > 0) {
      const { rows: [count] } = await this.db.query(
        `SELECT count(*)::int AS n FROM ${this.db.schema}.rule_matches WHERE rule_id=$1 AND matched`,
        [ruleId],
        client,
      );
      if (Number(count!.n) + newlyMatchedCount - departures.length > limit) {
        throw new LimitExceededError('Rule matches more than ' + limit + ' objects', { details: { limit } });
      }
    }
    const plan = {
      matchesToUpsert,
      matchesToUnmatch,
      runsToInsert,
      notificationsToInsert: [] as QueuedNotification[],
      moreBacklog,
      ...(candidates ? { checkMatchLimit: limit } : {}),
    };
    return { matchedCount: matched.size, plan };
  }
  private async visibleProcessRun(graph: Objects, object: ObjectRef, trigger: ProcessTrigger) {
    const log = await matchingTransition(graph, trigger.process, trigger.sequence);
    if (!log) return false;
    if (!trigger.relatedPath) return true;
    const type = processLogTarget(graph.model, trigger.process.type)?.objectType;
    if (!type || typeof log.properties.processId !== 'string') return false;
    try {
      const { targets } = await relatedProcessObjectsBounded(
        graph,
        { type, id: log.properties.processId },
        trigger.relatedPath,
        { maxFanOut: trigger.maxFanOut },
      );
      return targets.some(ref => ref.type === object.type && ref.id === object.id);
    } catch (error) {
      if (error instanceof NotFound || error instanceof PermissionDenied) return false;
      throw error;
    }
  }
  private async planProcessScan(graph: Objects, rule: Record<string, unknown>, position: ProcessPosition,
    input: z.output<typeof processRule>, body: z.output<typeof workflowSchema>): Promise<RuleScanMutations> {
    const { access, client, model, owner } = graph;
    const ruleId = String(rule.id), revision = Number(rule.revision);
    const target = processTarget(graph, input.process);
    // Reading in commit order cannot pass a transition that commits later, so the scan does not block writers.
    const { transitions: page, position: next } = await readCommittedTransitions(this.db, model, owner, target, client, position, 100);
    const latest = await latestCommit(this.db, owner, client);
    const related = 'effect' in input ? input.effect.related : undefined;
    if ('effect' in input && related)
      this.relatedContract(graph, target.objectType, target.type, input.effect.action, related, input.effect.input);
    const runsToInsert: WorkflowRunIntent[] = [];
    const notificationsToInsert: QueuedNotification[] = [];
    const binding = 'notify' in input && input.notify.egressType === 'agent_run'
      ? await agentBinding(this.db, owner, model.document.id, input.notify.egressTarget!, client)
      : undefined;
    const encodedScopes = encodePrincipalScopes(access.principal);
    for (const item of page) {
      const log = await matchingTransition(graph, input.process, item.sequence);
      if (!log) continue;
      const source = { type: target.objectType, id: item.objectId };
      const { depth, parentRunId } = await this.resolveTriggerDepth(client, [...access.readableScopes], [source], item.sequence);
      if (depth > MAX_TRIGGER_DEPTH) {
        console.error(JSON.stringify({
          event: 'automation_recursion_limit', ruleId, owner, ontology: model.document.id,
          objectRef: source, sequence: item.sequence, parentWorkflowRunId: parentRunId,
          triggerDepth: depth, maxTriggerDepth: MAX_TRIGGER_DEPTH,
        }));
        continue;
      }
      const effectiveMaxFanOut = related?.maxFanOut ?? input.maxFanOut;
      const trigger: ProcessTrigger = {
        ruleId, revision, sequence: item.sequence, process: input.process,
        ...(related ? { relatedPath: related.path } : {}),
        ...(related && effectiveMaxFanOut !== undefined ? { maxFanOut: effectiveMaxFanOut } : {}),
      };
      let targets = [source];
      if (related) {
        try {
          const bound = await relatedProcessObjectsBounded(graph, source, related.path, { maxFanOut: effectiveMaxFanOut });
          targets = bound.targets;
          if (bound.truncated) {
            console.warn(JSON.stringify({
              event: 'automation_related_fanout_truncated',
              scope: 'process_rule',
              ruleId,
              owner,
              ontology: model.document.id,
              source,
              sequence: item.sequence,
              path: related.path,
              maxFanOut: bound.maxFanOut,
              returned: targets.length,
            }));
          }
        } catch (error) {
          if (error instanceof NotFound) continue;
          throw error;
        }
      }
      const availableAt = new Date(item.recordedAt.getTime() + (input.process.dwellSeconds ?? 0) * 1000);
      for (const object of targets) {
        const fingerprint = digest(related ? [trigger, object] : trigger);
        if ('notify' in input) {
          notificationsToInsert.push({
            owner,
            actorOwner: access.actorOwner,
            tenantId: model.document.id,
            ontology: model.document.id,
            ruleId,
            requestId: 'process-rule:' + fingerprint,
            object,
            trigger,
            scopes: access.principal.scopes, clientId: access.principal.clientId, memberAccess: access.principal.memberAccess,
            message: input.notify.message,
            availableAt,
            dedupKey: input.notify.dedupKey ?? null,
            collapseWindowSeconds: input.notify.collapseWindowSeconds ?? null,
            egressTarget: input.notify.egressTarget ?? null,
            egressType: input.notify.egressType ?? null,
            agentBinding: binding,
          });
          continue;
        }
        const bound = related ? {
          ...body, steps: [{
            ...body.steps[0]!, input: {
              ...body.steps[0]!.input,
              [related.sourceParameter]: { literal: source },
              [related.transitionParameter]: { literal: log.ref },
              [related.targetParameter]: { literal: object },
            },
          }],
        } : body;
        runsToInsert.push({
          id: randomUUID(),
          owner,
          actorOwner: access.actorOwner,
          ontology: model.document.id,
          release: model.release,
          requestId: 'process-rule:' + fingerprint,
          fingerprint,
          workflowId: 'workflow' in input ? input.workflow : null,
          body: bound,
          objectRef: object,
          scopes: encodedScopes,
          availableAt,
          processTrigger: trigger,
          triggerDepth: depth,
        });
      }
    }
    const cursorMoved = next.commit !== position.commit || next.sequence !== position.sequence;
    const verifiedEffectRelease = rule.match_release === null || rule.match_release === undefined
      ? (rule.effect_release === null || rule.effect_release === undefined ? null : String(rule.effect_release))
      : String(rule.match_release);
    const verifiedReleaseChanged = 'effect' in input && verifiedEffectRelease !== model.release;
    const moreBacklog = next.sequence !== WHOLE_PROCESS_COMMIT || BigInt(next.commit) < BigInt(latest);
    const needsTimestamp = cursorMoved || verifiedReleaseChanged || rule.last_scan === null || Boolean(rule.heartbeat_due)
      || Number(rule.consecutive_failures ?? 0) !== 0 || rule.error !== null;
    return {
      matchesToUpsert: [],
      matchesToUnmatch: [],
      runsToInsert,
      notificationsToInsert,
      ...(cursorMoved ? { processCommit: next.commit, processCursor: next.sequence } : {}),
      ...(verifiedReleaseChanged ? { matchRelease: model.release } : {}),
      setLastScan: needsTimestamp ? 'now' : 'keep',
      moreBacklog,
    };
  }
  private async verifyClock(graph: Objects, object: ObjectRef, row: QueryResultRow) {
    const { access, model, owner, client } = graph;
    await this.db.setOwner(client, access.actorOwner);
    await this.active(model, client);
    await access.refresh(client);
    access.requireWriteScope(owner);
    const [, , ruleId, revision] = String(row.request_id).split(':');
    const { rows: [current] } = await this.db.query(
      `SELECT body FROM ${this.db.schema}.object_rules WHERE id=$1 AND owner=$2 AND ontology=$3
       AND revision=$4 AND enabled AND coalesce(actor_owner, owner)=$5 FOR SHARE`,
      [ruleId, owner, model.document.id, revision, access.actorOwner], client);
    if (!current) throw new ProcessTriggerInactive('Due-time rule changed or was disabled');
    const rule = objectRule.parse(current.body);
    if (!rule.dueAt || rule.workflow !== row.workflow_id) throw new ProcessTriggerInactive('Due-time binding changed');
    const { definition, publication } = await this.ruleDefinition(rule, graph, true);
    if (!publication || publication.published_revision !== row.workflow_revision ||
        publication.publication_generation !== String(row.publication_generation) || digest(definition) !== digest(row.body))
      throw new ProcessTriggerInactive('Due-time workflow publication changed');
    await graph.lockWrites();
    const item = (await graph.queryAmong(rule.query, [object.id])).find(entry => entry.ref.type === object.type);
    if (!item) throw new ProcessTriggerInactive('Object no longer matches the due-time rule');
    const observed = await dueObservation(graph, item, rule.dueAt, await clockTime(graph));
    const key = observed && clockRun(ruleId!, Number(revision), model.release, observed, item.revision);
    if (!key || key.requestId !== row.request_id || key.fingerprint !== row.digest)
      throw new ProcessTriggerInactive('Object is no longer due at the scheduled revision');
  }
  private async verifyProcessTrigger(graph: Objects, object: ObjectRef, trigger: ProcessTrigger, firstStep: boolean) {
    const { access, client, model, owner } = graph;
    await this.db.setOwner(client, access.actorOwner);
    const current = await this.db.query(
      `SELECT 1 FROM ${this.db.schema}.object_rules WHERE id=$1 AND owner=$2 AND ontology=$3 AND revision=$4 AND enabled FOR SHARE`,
      [trigger.ruleId, owner, model.document.id, trigger.revision], client);
    if (!current.rowCount) throw new ProcessTriggerInactive('Process rule changed or was disabled');
    const target = processTarget(graph, trigger.process);
    // The rule lock comes before the owner write lock; scans and rule updates take only the rule lock.
    await graph.lockWrites();
    const log = await matchingTransition(graph, trigger.process, trigger.sequence);
    if (!log || typeof log.properties.processId !== 'string')
      throw new PermissionDenied('The triggering process transition is unavailable');
    const source = { type: target.objectType, id: log.properties.processId };
    if (trigger.relatedPath) {
      const { targets } = await relatedProcessObjectsBounded(graph, source, trigger.relatedPath, { maxFanOut: trigger.maxFanOut });
      if (!targets.some(ref => ref.type === object.type && ref.id === object.id))
        throw new ProcessTriggerInactive('Related object no longer matches this process rule');
    } else if (source.type !== object.type || source.id !== object.id) {
      throw new PermissionDenied('The triggering process transition is unavailable');
    }
    if (firstStep && (trigger.relatedPath || trigger.process.dwellSeconds)) {
      const [latest] = await readProcessTransitions(this.db, model, owner, target, client, { latestFor: source.id });
      const current = await graph.read(source);
      if (latest?.sequence !== trigger.sequence || current.properties[target.property] !== log.properties.newState)
        throw new ProcessTriggerInactive('A later transition ended the state before the workflow could start');
    }
    // A trigger can depend on a historically marked state even after the live object has been cleared.
    const history = (await this.db.query(
      `SELECT before_values,after_values FROM ${this.db.schema}.edit_history WHERE owner=$1 AND sequence=$2 AND type=$3 AND id=$4`,
      [owner, trigger.sequence, source.type, source.id], client)).rows[0]!;
    for (const snapshot of [history.before_values, history.after_values])
      if (snapshot) access.readRow(model, source.type, snapshot);
  }
  async runOne(signal = AbortSignal.timeout(120000)): Promise<boolean> {
    signal.throwIfAborted();
    // Read-only probe skips BEGIN, dead-letter UPDATE, SAVEPOINT, and locking SELECT on idle ticks.
    const hasDue = (await this.db.query(
      `SELECT 1 FROM ${this.db.schema}.workflow_runs r
        WHERE (r.state='pending' AND r.available_at<=now())
           OR (r.state='working' AND r.lease_until<now())
           OR (r.state='waiting-proposal' AND EXISTS (
             SELECT 1 FROM ${this.db.schema}.tasks task WHERE task.id=r.proposal_task
             AND task.state IN ('completed','failed','canceled')))
           OR (r.state IN ('waiting-proposal','waiting-approval') AND r.proposal_deadline<=now())
        LIMIT 1`,
    )).rows.length > 0;
    if (!hasDue) return false;
    const token = randomUUID();
    const claim = await this.db.transaction(async (client) => {
      const deadLettered = await this.db.query<{ id: string; owner: string; ontology: string; proposal_task: string | null }>(
        `WITH dead AS (
          SELECT id FROM ${this.db.schema}.workflow_runs
          WHERE state='working' AND lease_until<now() AND attempts>=max_attempts
          FOR UPDATE SKIP LOCKED LIMIT 100
        )
        UPDATE ${this.db.schema}.workflow_runs r
        SET state='failed',
            error='Workflow run exceeded max attempts after lease expiration (dead-lettered)',
            token=NULL,lease_until=NULL,updated_at=now()
        FROM dead WHERE r.id=dead.id
        RETURNING r.id,r.owner,r.ontology,r.proposal_task`,
        [],
        client,
      );
      for (const dead of deadLettered.rows) {
        if (dead.proposal_task) await this.cancelProposalTask(client, dead.owner, dead.proposal_task);
        console.error(JSON.stringify({
          event: 'workflow_run_dead_letter', workflowRunId: dead.id, owner: dead.owner,
          ontology: dead.ontology, reason: 'max_attempts_exceeded_after_lease_expiration',
        }));
      }

      // Serialize per-rule admission via a transaction-scoped advisory lock on (schema, rule_id)
      // so concurrent workers can never race past `maxInFlightRuns` on the same rule.
      const excludedRuleIds: string[] = [];
      for (let probe = 0; probe < 16; probe++) {
        await this.db.query('SAVEPOINT wf_claim_probe', [], client);
        const candidate = (
          await this.db.query(
            `SELECT r.* FROM ${this.db.schema}.workflow_runs r
              WHERE (
                (r.state='pending' AND r.available_at<=now())
                OR (r.state='working' AND r.lease_until<now() AND r.attempts<r.max_attempts)
                OR (r.state='waiting-proposal' AND EXISTS (
                  SELECT 1 FROM ${this.db.schema}.tasks task WHERE task.id=r.proposal_task
                  AND task.state IN ('completed','failed','canceled')))
                OR (r.state IN ('waiting-proposal','waiting-approval') AND r.proposal_deadline<=now())
              )
              AND (r.rule_id IS NULL OR NOT (r.rule_id = ANY($1::uuid[])))
              AND (
                r.rule_id IS NULL
                OR (
                  NOT EXISTS (
                    SELECT 1 FROM ${this.db.schema}.object_rules orule
                    WHERE orule.id = r.rule_id
                      AND (orule.status = 'paused' OR orule.paused_at IS NOT NULL OR orule.pause_reason = '${STORM_BREAKER_PAUSE_REASON}')
                  )
                  AND (
                    SELECT count(*)
                    FROM ${this.db.schema}.workflow_runs active_rule
                    WHERE active_rule.rule_id = r.rule_id
                      AND active_rule.state = 'working'
                      AND active_rule.lease_until >= now()
                  ) < COALESCE(
                    (SELECT LEAST(${AUTOMATE_PLATFORM_LIMITS.maxInFlightRuns.max}, GREATEST(${AUTOMATE_PLATFORM_LIMITS.maxInFlightRuns.min}, COALESCE((orule.body->>'maxInFlightRuns')::int, ${AUTOMATE_PLATFORM_DEFAULTS.maxInFlightRuns})))
                     FROM ${this.db.schema}.object_rules orule WHERE orule.id = r.rule_id),
                    ${AUTOMATE_PLATFORM_DEFAULTS.maxInFlightRuns}
                  )
                )
              )
              ORDER BY
                (SELECT count(*) FROM ${this.db.schema}.workflow_runs active WHERE active.owner=r.owner AND active.state='working' AND active.lease_until>=now()),
                COALESCE((SELECT max(recent.updated_at) FROM ${this.db.schema}.workflow_runs recent WHERE recent.owner=r.owner AND recent.attempts>0), '-infinity'::timestamptz),
                r.created_at,r.id
              FOR UPDATE OF r SKIP LOCKED LIMIT 1`,
            [excludedRuleIds],
            client,
          )
        ).rows[0];
        if (!candidate) {
          await this.db.query('RELEASE SAVEPOINT wf_claim_probe', [], client);
          return undefined;
        }

        if (candidate.rule_id) {
          const ruleId = String(candidate.rule_id);
          await this.db.query(
            `SELECT pg_advisory_xact_lock(hashtextextended($1 || ':' || ($2::uuid)::text, 0))`,
            [`wf_rule_admit:${this.db.schema}`, ruleId.trim().toLowerCase()],
            client,
          );
          // Re-check storm-breaker pause and live working count under the serialized per-rule lock.
          const { rows: [capCheck] } = await this.db.query<{ allowed: boolean }>(
            `SELECT (
              NOT EXISTS (
                SELECT 1 FROM ${this.db.schema}.object_rules orule
                WHERE orule.id = $1
                  AND (orule.status = 'paused' OR orule.paused_at IS NOT NULL OR orule.pause_reason = '${STORM_BREAKER_PAUSE_REASON}')
              )
              AND (
                SELECT count(*)
                FROM ${this.db.schema}.workflow_runs active_rule
                WHERE active_rule.rule_id = $1
                  AND active_rule.id <> $2
                  AND active_rule.state = 'working'
                  AND active_rule.lease_until >= now()
              ) < COALESCE(
                (SELECT LEAST(${AUTOMATE_PLATFORM_LIMITS.maxInFlightRuns.max}, GREATEST(${AUTOMATE_PLATFORM_LIMITS.maxInFlightRuns.min}, COALESCE((orule.body->>'maxInFlightRuns')::int, ${AUTOMATE_PLATFORM_DEFAULTS.maxInFlightRuns})))
                 FROM ${this.db.schema}.object_rules orule WHERE orule.id = $1),
                ${AUTOMATE_PLATFORM_DEFAULTS.maxInFlightRuns}
              )
            ) AS allowed`,
            [ruleId, candidate.id],
            client,
          );
          if (!capCheck?.allowed) {
            await this.db.query('ROLLBACK TO SAVEPOINT wf_claim_probe', [], client);
            excludedRuleIds.push(ruleId);
            continue;
          }
        }

        // Atomic SQL guard on the parent rule directly inside the working transition UPDATE so
        // any concurrent pause (via pauseRule, storm breaker, or direct status update) aborts
        // with 0 rows updated and 0 side effects.
        const claimed = (await this.db.query<{ updated_at: Date; attempts: number; max_attempts: number }>(
          `UPDATE ${this.db.schema}.workflow_runs r
            SET state='working',token=$2,lease_until=now()+interval '150 seconds',
                attempts=CASE WHEN r.state IN ('pending','working') THEN r.attempts+1 ELSE r.attempts END,
                updated_at=clock_timestamp()
            WHERE r.id=$1
              AND (
                r.rule_id IS NULL
                OR NOT EXISTS (
                  SELECT 1 FROM ${this.db.schema}.object_rules orule
                  WHERE orule.id = r.rule_id
                    AND (orule.status = 'paused' OR orule.paused_at IS NOT NULL OR orule.pause_reason = '${STORM_BREAKER_PAUSE_REASON}')
                )
              )
            RETURNING updated_at,attempts,max_attempts`,
          [candidate.id, token],
          client,
        )).rows[0];
        if (!claimed) {
          await this.db.query('ROLLBACK TO SAVEPOINT wf_claim_probe', [], client);
          if (candidate.rule_id) excludedRuleIds.push(String(candidate.rule_id));
          continue;
        }
        await this.db.query('RELEASE SAVEPOINT wf_claim_probe', [], client);
        return { row: { ...candidate, attempts: claimed.attempts, max_attempts: claimed.max_attempts } as QueryResultRow, claimedAt: claimed.updated_at };
      }
      return undefined;
    });
    if (!claim) return false;
    const { row, claimedAt } = claim, correlation = { workflowRunId: String(row.id), attemptId: token };
    const availableAt = row.available_at instanceof Date ? row.available_at : undefined;
    console.info(JSON.stringify({
      event: 'workflow_claim', ...correlation, runCreatedAt: new Date(row.created_at).toISOString(),
      ...(row.workflow_revision != null ? { workflowId: row.workflow_id, workflowRevision: row.workflow_revision } : {}),
      runAvailableAt: availableAt?.toISOString(), claimedAt: claimedAt.toISOString(),
      queuedMs: availableAt ? claimedAt.getTime() - availableAt.getTime() : undefined,
    }));
    const started = performance.now();
    let profile: DatabaseProfile | undefined;
    let executed = true;
    try {
      const actorOwner = String(row.actor_owner ?? row.owner);
      executed = await this.db.withOwner(actorOwner, () => withOperationTiming(correlation,
        () => profileDatabase(measured => { profile = measured; return this.executeRun(row, token, signal); })));
    } finally {
      console.info(JSON.stringify({
        event: 'workflow_finish', ...correlation, finishedAt: new Date().toISOString(),
        durationMs: Math.round(performance.now() - started), db: profile && profileSummary(profile),
      }));
    }
    return executed;
  }
  private async executeRun(row: QueryResultRow, token: string, signal: AbortSignal): Promise<boolean> {
    const executionSignal = AbortSignal.any([signal, AbortSignal.timeout(120000)]);
    const guard = async (client: Sql, options?: { allowPaused?: boolean }) => {
      executionSignal.throwIfAborted();
      if (
        !(
          await this.db.query(
            `SELECT 1 FROM ${this.db.schema}.workflow_runs WHERE id=$1 AND token=$2 AND state='working' AND lease_until>now() FOR UPDATE`,
            [row.id, token],
            client,
          )
        ).rowCount
      )
        throw new Conflict('Workflow execution lease ended');
      if (row.rule_id && !options?.allowPaused) {
        // Hold a shared transaction-scoped advisory lock on the exact canonical per-rule key
        // that pauseRule() locks exclusively, held through transaction COMMIT so pauseRule()
        // can NEVER return before an in-flight side-effect commit finishes (nor race past it),
        // while concurrent runs with maxInFlightRuns > 1 still execute in parallel.
        await this.db.query(
          `SELECT pg_advisory_xact_lock_shared(hashtextextended($1 || ':' || ($2::uuid)::text, 0))`,
          [`wf_rule_admit:${this.db.schema}`, String(row.rule_id).trim().toLowerCase()],
          client,
        );
        const paused = (
          await this.db.query<{ paused: boolean }>(
            `SELECT (status = 'paused' OR paused_at IS NOT NULL OR pause_reason = '${STORM_BREAKER_PAUSE_REASON}') AS paused
               FROM ${this.db.schema}.object_rules
              WHERE id = $1`,
            [row.rule_id],
            client,
          )
        ).rows[0]?.paused;
        if (paused) throw new RulePausedError('Automation rule is paused');
      }
    };
    try {
      if (Number(row.trigger_depth ?? 0) > MAX_TRIGGER_DEPTH) {
        throw new LimitExceededError(`Workflow recursion limit exceeded (depth ${Number(row.trigger_depth)} > ${MAX_TRIGGER_DEPTH})`, { details: { limit: MAX_TRIGGER_DEPTH } });
      }
      const actorOwner = String(row.actor_owner ?? row.owner);
      const model = await this.metadata.get(row.release),
        access = await Access.load(this.db, decodePrincipal(String(row.owner), row.scopes, actorOwner));
      requireScope(access.principal, 'ontology:write');
      const { steps: sourceSteps, proposal } = this.workflowInputSchema.parse(row.body);
      const steps = executionSteps(sourceSteps);
      const configured = await resolveQueuedWorkflowLlm(this.db, row as Parameters<typeof resolveQueuedWorkflowLlm>[1]);
      const trigger = row.process_trigger ? processTriggerSchema.parse(row.process_trigger) : undefined;
      const due = isClockRun(row.request_id);
      const triggeringObject = objectRefSchema.parse(row.object_ref);
      if (configured) await this.db.transaction(async client => {
        await guard(client);
        await this.active(model, client);
        await admitWorkflowLlm(this.db, model, access, configured.configuration,
          this.workflowLlmDriver, client, triggeringObject.type);
      });
      // A skipped position never starts the process. Dwell checks still apply to the first actual Action.
      let firstAction = row.results.length === 0;
      for (let position = Number(row.step); position < steps.length; position++) {
        const item = steps[position]!,
          requestId = 'workflow:' + row.id + ':' + position;
        const frozen = await this.db.transaction(async (client) => {
          await guard(client);
          await this.active(model, client);
          await access.refresh(client);
          const prior = (
            await this.db.query(
              `SELECT * FROM ${this.db.schema}.workflow_steps WHERE run_id=$1 AND position=$2`,
              [row.id, position],
              client,
            )
          ).rows[0];
          if (prior) return prior;
          authorizeCondition(access, model, triggeringObject.type, item);
          const graph = new Objects(this.db, model, access, client);
          if (due) await this.verifyClock(graph, triggeringObject, row);
          if (item.skipIfUnrelated) await lockEdits(this.db, model, row.owner, client);
          if (trigger && (item.when || item.skipIfUnrelated)) await this.verifyProcessTrigger(graph, triggeringObject, trigger, firstAction);
          let object: ObjectData;
          try {
            object = await graph.read(triggeringObject);
          } catch (error) {
            if (
              !(error instanceof NotFound) ||
              item.when || item.skipIfUnrelated || trigger ||
              triggeringObject.type === documentChunkType ||
              processLogTarget(model, triggeringObject.type)
            ) {
              throw error;
            }
            access.read(model, triggeringObject.type);
            const tombstone = (
              await this.db.query(
                `SELECT h.before_values,h.after_values
                  FROM ${this.db.schema}.edit_history h JOIN ${this.db.schema}.releases r ON r.digest=h.release
                  WHERE r.body->>'id'=$1 AND h.owner=$2 AND h.type=$3 AND h.id=$4
                  ORDER BY h.sequence DESC LIMIT 1`,
                [model.document.id, row.owner, triggeringObject.type, triggeringObject.id],
                client,
              )
            ).rows[0];
            if (!tombstone || tombstone.after_values !== null) throw error;
            let lastProperties = tombstone.before_values as Record<string, unknown> | null;
            if (!lastProperties) {
              const priorSnapshot = (
                await this.db.query(
                  `SELECT COALESCE(h.after_values,h.before_values) AS snapshot
                    FROM ${this.db.schema}.edit_history h JOIN ${this.db.schema}.releases r ON r.digest=h.release
                    WHERE r.body->>'id'=$1 AND h.owner=$2 AND h.type=$3 AND h.id=$4
                      AND (h.after_values IS NOT NULL OR h.before_values IS NOT NULL)
                    ORDER BY h.sequence DESC LIMIT 1`,
                  [model.document.id, row.owner, triggeringObject.type, triggeringObject.id],
                  client,
                )
              ).rows[0];
              lastProperties = (priorSnapshot?.snapshot as Record<string, unknown> | null) ?? null;
            }
            let properties: Record<string, unknown> = {};
            if (lastProperties) {
              const masked = access.maskHistoricalSnapshot(model, triggeringObject.type, lastProperties);
              if (!masked) throw new PermissionDenied('Object policy denied access');
              properties = masked;
            }
            object = { ref: triggeringObject, revision: 0, properties };
          }
          this.authorize(access, model, [item]);
          if (!await matchesCondition(graph, item, object)) {
            if (item.skipIfUnrelated) {
              // A queued run cannot inherit a replacement host contract, even with an identical key.
              const { current, origin } = await publicationHistory(this.db, client, row.owner, model,
                row.workflow_id, String(row.publication_generation));
              if (!origin || !current || current.revision !== row.workflow_revision ||
                  current.target !== triggeringObject.type || current.bodyDigest !== digest(row.body))
                throw new Conflict('Unverified related workflow publication');
              const { readGraphReceipt } = await import('./workflow-graph-trial.js');
              const trial = await readGraphReceipt(this.db, client, row.owner, model.document.id, origin.receiptId);
              const approved = authorizeRelated(access, model, triggeringObject.type, item);
              if (trial.receiptDigest !== origin.receiptDigest || trial.relatedContractDigest !== digest(approved))
                throw new Conflict('Related workflow contract changed since publication');
            }
            // Commit the skip and cursor atomically. There is no Action and no synthetic Action receipt.
            await access.refresh(client);
            await this.db.query(
              `UPDATE ${this.db.schema}.workflow_runs SET step=$3,updated_at=now() WHERE id=$1 AND token=$2 AND state='working'`,
              [row.id, token, position + 1], client,
            );
            return null;
          }
          const previousResults = new Map<string, ObjectRef>();
          for (const binding of Object.values(item.input)) {
            if (!('step' in binding) || previousResults.has(binding.step)) continue;
            const previousPosition = steps.findLastIndex(candidate => candidate.name === binding.step);
            if (previousPosition < 0 || previousPosition >= position) {
              throw new Conflict('Step binding must reference a prior step');
            }
            const receipt = (await this.db.query(
              `SELECT s.action,s.input,s.result,s.request_id,a.digest,a.result AS committed_result FROM ${this.db.schema}.workflow_steps s
               JOIN ${this.db.schema}.actions a ON a.owner=$3 AND a.request_id=s.request_id
               WHERE s.run_id=$1 AND s.position=$2 AND s.result IS NOT NULL AND s.completed_at IS NOT NULL`,
              [row.id, previousPosition, row.owner], client,
            )).rows[0];
            if (!receipt || receipt.digest !== digest({ release: model.release, action: receipt.action, input: receipt.input })) {
              throw new Conflict('Prior workflow step has no committed result');
            }
            if (digest(receipt.result) !== digest(receipt.committed_result)) {
              throw new Conflict('Prior workflow step result differs from its Action receipt');
            }
            const reference = objectRefSchema.parse(receipt.committed_result);
            await graph.read(reference);
            previousResults.set(binding.step, reference);
          }
          const input = bindWorkflowInput(item,object,previousResults);
          const validated = validator(model.action(item.action).parameters).parse(input) as Record<
            string,
            unknown
          >;
          if (JSON.stringify(validated).length > 64000)
            throw new Conflict('Workflow step input exceeds 64000 characters');
          await access.refresh(client);
          return (
            await this.db.query(
              `INSERT INTO ${this.db.schema}.workflow_steps(run_id,position,action,input,requirements,request_id,read_markings) VALUES($1,$2,$3,$4,$5,$6,$7) RETURNING *`,
              [
                row.id,
                position,
                item.action,
                validated,
                JSON.stringify(await access.finalDataRequirements(client)),
                requestId,
                JSON.stringify(access.readMarkingsSnapshot()),
              ],
              client,
            )
          ).rows[0]!;
        });
        if (frozen === null) continue;
        const committed = (
          await this.db.query(
            `SELECT digest,result FROM ${this.db.schema}.actions WHERE owner=$1 AND request_id=$2`,
            [row.owner, requestId],
          )
        ).rows[0];
        let result: ObjectRef;
        if (committed) {
          if (
            committed.digest !==
            digest({ release: model.release, action: frozen.action, input: frozen.input })
          )
            throw new Conflict('Workflow Action receipt has different input');
          result = objectRefSchema.parse(committed.result);
        } else {
          if (frozen.read_markings === null || frozen.read_markings === undefined) {
            throw new MissingFrozenSecurityContext(missingSecurityContextMessage);
          }
          const markings = z.array(z.string()).parse(frozen.read_markings);
          await access.restoreReads(frozen.requirements as Requirement[], markings);
          // A retry can reuse frozen inputs. Recheck before invoking the host as well as at commit.
          if (trigger || due) await this.db.transaction(async client => {
            await guard(client);
            const graph = new Objects(this.db, model, access, client);
            if (due) await this.verifyClock(graph, triggeringObject, row);
            else if (trigger) await this.verifyProcessTrigger(graph, triggeringObject, trigger, firstAction);
          });
          const boundResults = Object.entries(item.input)
            .filter(([, binding]) => 'step' in binding)
            .map(([parameter]) => objectRefSchema.parse(frozen.input[parameter]));
          for (const reference of boundResults) await new Objects(this.db, model, access).read(reference);
          let checkedInputs = false;
          let checkedTransaction: string | undefined;
          let actionCommitXid: string | undefined;
          const stepStartedAt = (
            await this.db.query<{ ts: Date }>('SELECT clock_timestamp() AS ts')
          ).rows[0]!.ts;
          const checkCommit = async (client: Sql) => {
            await guard(client);
            const xidRow = (
              await this.db.query<{ id: string; xid32: string }>(
                'SELECT pg_current_xact_id()::text AS id, pg_current_xact_id()::xid::text AS xid32',
                [],
                client,
              )
            ).rows[0]!;
            actionCommitXid = xidRow.xid32;
            const transaction = trigger || due ? String(xidRow.id) : undefined;
            // Authorize before edits under the write lock; a valid Action may subsequently delete its input.
            if (!checkedInputs || checkedTransaction !== transaction) {
              const graph = new Objects(this.db, model, access, client);
              if (trigger) await this.verifyProcessTrigger(graph, triggeringObject, trigger, firstAction);
              else if (due) await this.verifyClock(graph, triggeringObject, row);
              else await graph.lockWrites();
              await access.restoreReads(frozen.requirements as Requirement[], markings, client);
              if ((item.when || item.skipIfUnrelated) && !await matchesCondition(graph, item, await graph.read(triggeringObject)))
                throw new Conflict('Workflow condition changed after freezing Action input');
              for (const reference of boundResults) await graph.read(reference);
              checkedInputs = true;
              checkedTransaction = transaction;
            }
            await this.db.query(
              `UPDATE ${this.db.schema}.workflow_steps SET requirements=$3,read_markings=$4 WHERE run_id=$1 AND position=$2`,
              [
                row.id,
                position,
                JSON.stringify(await access.finalDataRequirements(client)),
                JSON.stringify(access.readMarkingsSnapshot()),
              ],
              client,
            );
          };
          const commitGuard = (client: Sql) =>
            (trigger || due || row.rule_id) && client === this.db.pool ? this.db.transaction(checkCommit) : checkCommit(client);
          const apply = () => this.actions.apply(
            access,
            model,
            frozen.action,
            frozen.input,
            requestId,
            commitGuard,
            undefined,
            executionSignal,
            { kind: 'workflow', id: String(row.id) },
          );
          result = await (trigger?.relatedPath || due ? withoutExternalDispatch(apply) : apply());
          // Propagate trigger_depth onto any ScheduledActions enqueued during this workflow step
          // (both in-transaction via xmin and out-of-transaction via writableScopes + timestamp window).
          const currentDepth = Number(row.trigger_depth ?? 0);
          const stampScopes = [...new Set([String(row.owner), ...access.writableScopes])];
          await this.db.query(
            `UPDATE ${this.db.schema}.scheduled_actions
             SET trigger_depth = GREATEST(COALESCE(trigger_depth, -1), $2),
                 parent_workflow_run_id = COALESCE(parent_workflow_run_id, $3::uuid)
             WHERE (($1::text IS NOT NULL AND xmin::text = $1::text)
                    OR (owner = ANY($4::text[]) AND created_at >= $5::timestamptz AND trigger_depth IS NULL))
               AND (trigger_depth IS NULL OR trigger_depth < $2)`,
            [actionCommitXid ?? null, currentDepth, row.id, stampScopes, stepStartedAt],
          );
        }
        await this.db.transaction(async (client) => {
          // The Action side effect for this step has already committed; record step progress
          // accurately even if pauseRule paused the rule right after COMMIT.
          await guard(client, { allowPaused: true });
          await this.active(model, client);
          await this.db.query(
            `UPDATE ${this.db.schema}.workflow_steps SET result=$3,completed_at=now() WHERE run_id=$1 AND position=$2`,
            [row.id, position, result],
            client,
          );
          await this.db.query(
            `UPDATE ${this.db.schema}.workflow_runs SET step=$3,results=results||$4::jsonb,updated_at=now() WHERE id=$1 AND token=$2 AND state='working'`,
            [row.id, token, position + 1, JSON.stringify([{ step: item.name, object: result }])],
            client,
          );
        });
        firstAction = false;
      }
      if (proposal) {
        await this.runProposal(row, token, model, access, configured?.step ?? proposal, triggeringObject, trigger, firstAction, guard);
        return true;
      }
      await this.db.transaction(async (client) => {
        // All workflow steps have already committed; finalize completion accurately even if
        // the rule was paused after the final step's side effect committed.
        await guard(client, { allowPaused: true });
        await this.active(model, client);
        await this.db.query(
          `UPDATE ${this.db.schema}.workflow_runs SET state='completed',token=NULL,lease_until=NULL,error=NULL,updated_at=now() WHERE id=$1 AND token=$2`,
          [row.id, token],
          client,
        );
      });
      return true;
    } catch (error) {
      if (error instanceof RulePausedError) {
        await this.db.transaction(async client => {
          // Preserve attempts whenever prior steps already committed (step > 0); only restore
          // attempts when paused before any step side effect committed.
          await this.db.query(
            `UPDATE ${this.db.schema}.workflow_runs
                SET state='pending',token=NULL,lease_until=NULL,
                    attempts=CASE WHEN step > 0 THEN attempts ELSE GREATEST(0, attempts - 1) END,
                    updated_at=now()
              WHERE id=$1 AND token=$2 AND state='working'`,
            [row.id, token],
            client,
          );
        });
        return false;
      }
      const diag = errorDiagnostic(error);
      const attempts = Number(row.attempts ?? 1);
      const maxAttempts = Number(row.max_attempts ?? 3);
      const transient = !signal.aborted && isTransientError(error)
        && !(error instanceof ProcessTriggerInactive)
        && !(error instanceof MissingFrozenSecurityContext);
      const willRetry = transient && attempts < maxAttempts;
      console.error(JSON.stringify({
        event: 'workflow_run_error', workflowRunId: String(row.id), attemptId: token,
        owner: String(row.owner), ontology: String(row.ontology), step: Number(row.step ?? 0),
        attempts, maxAttempts, transient, willRetry,
        errorName: diag.name, errorCode: diag.code, message: diag.message,
      }));
      const storedError = error instanceof ProcessTriggerInactive || error instanceof MissingFrozenSecurityContext || error instanceof ConfiguredWorkflowRejected
        ? error.message : `${failureMessage} [${diag.summary}]`;
      await this.db.transaction(async client => {
        if (willRetry) {
          const backoffSeconds = retryBackoffSeconds(attempts);
          await this.db.query(
            `UPDATE ${this.db.schema}.workflow_runs
              SET state='pending',available_at=now()+$3::int*interval '1 second',error=$4,token=NULL,lease_until=NULL,updated_at=now()
              WHERE id=$1 AND token=$2 AND state='working'`,
            [row.id, token, backoffSeconds, storedError],
            client,
          );
          return;
        }
        const ended = (await this.db.query<{ owner: string; proposal_task: string | null }>(
          `UPDATE ${this.db.schema}.workflow_runs SET state=$3,error=$4,token=NULL,lease_until=NULL,updated_at=now()
            WHERE id=$1 AND token=$2 AND state='working' RETURNING owner,proposal_task`,
          [row.id, token, error instanceof ProcessTriggerInactive ? 'canceled' : 'failed', storedError],
          client,
        )).rows[0];
        if (ended?.proposal_task) await this.cancelProposalTask(client, ended.owner, ended.proposal_task);
        if (ended && error instanceof ProcessTriggerInactive && row.rule_id && Number(row.step ?? 0) === 0) {
          const parsedObj = objectRefSchema.safeParse(row.object_ref);
          if (parsedObj.success) {
            await this.db.query(
              `DELETE FROM ${this.db.schema}.automation_rule_cooldowns WHERE rule_id = $1 AND target_key = $2`,
              [row.rule_id, `${parsedObj.data.type}:${parsedObj.data.id}`],
              client,
            );
          }
        }
      });
      return true;
    }
  }
  private async runProposal(row: QueryResultRow, token: string, model: PublishedOntology, access: Access,
    proposal: CognitiveStep, object: ObjectRef, trigger: ProcessTrigger | undefined, firstAction: boolean, guard: (client: Sql) => Promise<void>) {
    await this.db.transaction(async client => {
      await guard(client);
      const status = row.proposal_task ? (await this.db.query(
        `SELECT task.state,task.result,task.result_permissions,run.proposal_deadline<=clock_timestamp() AS expired,
            scenario.revision,scenario.state AS scenario_state
          FROM ${this.db.schema}.workflow_runs run JOIN ${this.db.schema}.tasks task ON task.id=run.proposal_task AND task.owner=run.owner
          LEFT JOIN ${this.db.schema}.scenarios scenario ON scenario.id=run.proposal_scenario AND scenario.owner=run.owner
          WHERE run.id=$1 AND run.token=$2`, [row.id, token], client,
      )).rows[0] : undefined;
      if (row.proposal_task && !status) throw new Conflict('Workflow proposal task is unavailable');
      // Closing an expired proposal is lifecycle work. It must survive revoked execution access.
      if (status && (status.expired || !status.scenario_state)) {
        await this.finishProposal(client, row, token, model, 'expired');
        return;
      }
      await this.active(model, client);
      await access.refresh(client);
      authorizeCognitive(access, model, proposal);
      const owner = access.principal.owner;
      const graph = new Objects(this.db, model, access, client);
      if (!status) {
        if (trigger) await this.verifyProcessTrigger(graph, object, trigger, firstAction);
        const taskId = randomUUID(), requestId = 'workflow-proposal:' + row.id;
        const { reviewers, timeoutSeconds } = proposal;
        if (proposal.llm)
          await admitWorkflowLlm(this.db, model, access, proposal.llm, this.workflowLlmDriver, client, object.type, owner);
        const scenario = await new Scenarios(this.db).create(access, model, {
          requestId, name: proposal.name, ttlSeconds: timeoutSeconds,
        }, undefined, { client, runId: row.id, reviewers });
        workflowMerge(model, proposal, object, scenario.id, scenario.revision);
        const input = await graph.read(object);
        const context = cognitiveContextSchema.parse({
          ...cognitiveManifest(proposal), runId: row.id, scenarioId: scenario.id, object, revision: input.revision,
          ...(row.workflow_llm_digest ? { workflowLlmDigest: row.workflow_llm_digest } : {}),
        });
        const taskInput = { requestId, message: proposal.goal, ...(access.principal.clientId ? { paClient: access.principal.clientId } : {}), ...(access.principal.memberAccess ? { memberAccess: true } : {}) };
        await this.db.query(
          `INSERT INTO ${this.db.schema}.tasks(id,owner,request_id,input_digest,input,release,scopes,cognitive_context,cognitive_evidence)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,'[]'::jsonb)`,
          [taskId, owner, requestId, digest(taskInput), taskInput, model.release, JSON.stringify(access.principal.scopes), context], client,
        );
        await this.db.query(
          `UPDATE ${this.db.schema}.workflow_runs SET state='waiting-proposal',proposal_task=$2,proposal_scenario=$3,
            proposal_deadline=$4,token=NULL,lease_until=NULL,updated_at=now() WHERE id=$1`,
          [row.id, taskId, scenario.id, scenario.expiresAt], client,
        );
        await appendTrace(this.db, { owner, taskId, scenarioId: scenario.id, release: model.release, projection: model.projection },
          { kind: 'proposal' }, client, await access.finalDataRequirements(client));
        await this.db.query("SELECT pg_notify('eigos_tasks','ready')", [], client);
        return;
      }

      const result = cognitiveResultSchema.safeParse(status.result?.proposal);
      const ready = status.scenario_state === 'open' && status.state === 'completed'
        && result.success && result.data.scenarioId === row.proposal_scenario && result.data.revision === Number(status.revision)
        && status.result_permissions && await access.canReturn(status.result_permissions, client);
      await this.finishProposal(client, row, token, model, ready ? 'waiting-approval' : 'failed',
        await access.finalDataRequirements(client));
    });
  }

  private async finishProposal(client: Sql, row: QueryResultRow, token: string, model: PublishedOntology,
    state: 'expired' | 'waiting-approval' | 'failed', requirements: Requirement[] = []) {
    if (state !== 'waiting-approval') await this.cancelProposalTask(client, row.owner, row.proposal_task);
    await appendTrace(this.db, { owner: row.owner, taskId: row.proposal_task, release: model.release, projection: model.projection },
      { kind: 'workflow', runId: row.id, state }, client, requirements);
    await this.db.query(
      `UPDATE ${this.db.schema}.workflow_runs SET state=$3,error=$4,token=NULL,lease_until=NULL,updated_at=now() WHERE id=$1 AND token=$2`,
      [row.id, token, state, state === 'expired' ? 'Workflow proposal expired'
        : state === 'failed' ? 'Workflow proposal did not complete with a valid Scenario' : null], client,
    );
  }

  private async cancelProposalTask(client: Sql, owner: string, taskId: string) {
    await this.db.query(
      `UPDATE ${this.db.schema}.tasks SET state='canceled',token=NULL,lease_until=NULL,updated_at=now()
        WHERE owner=$1 AND id=$2 AND state IN ('submitted','working','input-required')
        RETURNING pg_notify('eigos_tasks','ready')`,
      [owner, taskId], client,
    );
  }
  async retry(access: Access, model: PublishedOntology, id: string) {
    requireScope(access.principal, 'ontology:write');
    z.uuid().parse(id);
    await access.refresh();
    return this.db.transaction(async (client) => {
      await this.active(model, client);
      const row = (
        await this.db.query(
          `SELECT * FROM ${this.db.schema}.workflow_runs WHERE id=$1 AND owner=$2 AND ontology=$3 AND state='failed' AND proposal_task IS NULL FOR UPDATE`,
          [id, access.principal.owner, model.document.id],
          client,
        )
      ).rows[0];
      if (!row) throw new NotFound('Failed workflow is unavailable');
      if (row.release !== model.release)
        throw new Conflict('Workflow retry requires its original active publication');
      this.authorize(access, model, executionSteps(this.workflowInputSchema.parse(row.body).steps).slice(Number(row.step)));
      await access.refresh(client);
      await this.db.query(
        `UPDATE ${this.db.schema}.workflow_runs SET state='pending',attempts=0,available_at=now(),error=NULL,token=NULL,lease_until=NULL,updated_at=now() WHERE id=$1`,
        [id],
        client,
      );
      await this.db.query("SELECT pg_notify('eigos_automation','run')", [], client);
      return { id, state: 'pending' };
    });
  }
  async cancel(access: Access, model: PublishedOntology, id: string) {
    requireScope(access.principal, 'ontology:write');
    z.uuid().parse(id);
    await access.refresh();
    return this.db.transaction(async (client) => {
      const row = (
        await this.db.query(
          `SELECT * FROM ${this.db.schema}.workflow_runs WHERE id=$1 AND owner=$2 AND ontology=$3 FOR UPDATE`,
          [id, access.principal.owner, model.document.id],
          client,
        )
      ).rows[0];
      if (!row) throw new NotFound('Workflow run is unavailable');
      if (row.state === 'completed') throw new Conflict('Completed workflow cannot be canceled');
      if (row.proposal_task) await this.cancelProposalTask(client, access.principal.owner, row.proposal_task);
      let completed = Number(row.step);
      const results = row.results as { step: string; object: ObjectRef }[];
      const receipts = (
        await this.db.query(
          `SELECT s.position,s.action,s.input,a.digest,a.result FROM ${this.db.schema}.workflow_steps s
        JOIN ${this.db.schema}.actions a ON a.owner=$2 AND a.request_id=s.request_id
        WHERE s.run_id=$1 AND s.position>=$3 ORDER BY s.position`,
          [id, access.principal.owner, completed],
          client,
        )
      ).rows;
      for (const receipt of receipts) {
        if (
          Number(receipt.position) !== completed ||
          receipt.digest !== digest({ release: row.release, action: receipt.action, input: receipt.input })
        )
          break;
        const result = objectRefSchema.parse(receipt.result);
        await this.db.query(
          `UPDATE ${this.db.schema}.workflow_steps SET result=$3,completed_at=coalesce(completed_at,now()) WHERE run_id=$1 AND position=$2`,
          [id, completed, result],
          client,
        );
        results.push({ step: executionSteps(row.body.steps)[completed]!.name, object: result });
        completed++;
      }
      await this.db.query(
        `UPDATE ${this.db.schema}.workflow_runs SET state='canceled',step=$2,results=$3,token=NULL,lease_until=NULL,error=NULL,updated_at=now() WHERE id=$1`,
        [id, completed, JSON.stringify(results)],
        client,
      );
      await access.refresh(client);
      return { id, state: 'canceled', step: completed };
    });
  }
}
