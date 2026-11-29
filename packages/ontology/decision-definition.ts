import { z } from 'zod';
import { objectRefSchema, ontologyName, type OntologyDocument } from './schema.js';

/**
 * P3: Standard Decision Closed-Loop Interfaces and declarative DecisionPolicy schema.
 *
 * Aligns with Palantir Action Log + Ontology Scenario + Submission Criteria:
 * - `DecisionRecord` captures structured review judgment, optional adopted prior lesson,
 *   lifecycle state (`pending_observation` -> `ready_for_review` -> `verified` | `expired`),
 *   and verified retrospective outcome bound to an immutable observation revision + digest.
 * - `DecisionOutcomeObservation` represents an independent observed fact (from Indexing, P1
 *   Webhook, read-only live check, PA report, or synthetic feed) linked back to a DecisionRecord.
 */

export const decisionRecordInterfaceName = 'DecisionRecord';
export const decisionOutcomeObservationInterfaceName = 'DecisionOutcomeObservation';

export const decisionStateSchema = z.enum(['pending_observation', 'ready_for_review', 'verified', 'expired']);
export const decisionAssessmentSchema = z.enum(['supported', 'refuted', 'insufficient']);
export const decisionEvidenceSchema = z.enum(['live_readonly', 'provider_webhook', 'pa_reported', 'synthetic']);

export const decisionLessonRefSchema = z.strictObject({
  decision: objectRefSchema,
  version: z.string().regex(/^[a-f0-9]{64}$/),
});

const explanation = z.string().trim().min(1).max(1000);
export const decisionJudgmentSchema = z.object({
  reason: explanation,
  alternative: explanation,
  rejectedBecause: explanation,
  assumption: explanation.optional(),
  assumptions: z.array(explanation).max(20).optional(),
  expectedMetrics: z.record(z.string(), z.unknown()).optional(),
}).passthrough();

export const decisionApprovalInputSchema = decisionJudgmentSchema.extend({
  adoptedLesson: decisionLessonRefSchema.optional(),
});

export const decisionOutcomeSchema = z.object({
  assessment: decisionAssessmentSchema,
  lesson: explanation,
  appliesWhen: explanation,
  actualMetrics: z.record(z.string(), z.unknown()).optional(),
  observationRevision: z.number().int().positive(),
  observationDigest: z.string().regex(/^[a-f0-9]{64}$/),
  reviewer: z.string().min(1),
  reviewedAt: z.iso.datetime({ offset: true }),
}).passthrough();

export const decisionMatchResultSchema = z.strictObject({
  matched: z.boolean(),
  matchKey: z.string().min(1).max(200).optional(),
  name: z.string().min(1).max(200).optional(),
  date: z.iso.date().optional(),
  verifyBy: z.iso.datetime({ offset: true }).optional(),
  evidence: decisionEvidenceSchema.default('synthetic'),
  extraLinks: z.array(z.strictObject({ type: ontologyName, to: objectRefSchema })).max(10).default([]),
  extraProperties: z.record(z.string(), z.unknown()).default({}),
  context: z.record(z.string(), z.unknown()).default({}),
});

export const decisionPolicySchema = z.strictObject({
  apiName: ontologyName,
  description: z.string().min(1).max(500),
  decisionType: ontologyName,
  observationType: ontologyName,
  observationSource: ontologyName.optional(),
  observationLink: ontologyName.default('observation'),
  adoptedFromLink: ontologyName.optional(),
  matchFunction: ontologyName,
  evaluateOutcomeFunction: ontologyName.optional(),
  maxPriorLessons: z.number().int().min(1).max(20).default(3),
  verifyWindowSeconds: z.number().int().min(60).max(31 * 86_400).default(3600),
  autoObserve: z.strictObject({
    process: ontologyName,
    complete: z.array(z.string().min(1).max(80)).min(1).max(32),
    stop: z.array(z.string().min(1).max(80)).max(32).default([]),
    maxSilenceSeconds: z.number().int().min(1).max(31 * 86_400).default(3600),
  }).optional(),
  sandboxOnly: z.boolean().default(false),
});
export type DecisionPolicy = z.output<typeof decisionPolicySchema>;

const text = { type: 'string' };
const timestamp = { type: 'string', format: 'date-time' };
const refJson = {
  type: 'object',
  properties: { type: text, id: text },
  required: ['type', 'id'],
  additionalProperties: false,
};
const lessonRefJson = {
  type: 'object',
  properties: { decision: refJson, version: { type: 'string', pattern: '^[a-f0-9]{64}$' } },
  required: ['decision', 'version'],
  additionalProperties: false,
};
const judgmentJson = {
  type: 'object',
  properties: {
    reason: text,
    alternative: text,
    rejectedBecause: text,
    assumption: text,
    assumptions: { type: 'array', items: text },
    expectedMetrics: { type: 'object' },
  },
  required: ['reason', 'alternative', 'rejectedBecause'],
};
const outcomeJson = {
  type: 'object',
  properties: {
    assessment: { type: 'string', enum: ['supported', 'refuted', 'insufficient'] },
    lesson: text,
    appliesWhen: text,
    actualMetrics: { type: 'object' },
    observationRevision: { type: 'integer', minimum: 1 },
    observationDigest: { type: 'string', pattern: '^[a-f0-9]{64}$' },
    reviewer: text,
    reviewedAt: timestamp,
  },
  required: ['assessment', 'lesson', 'appliesWhen', 'observationRevision', 'observationDigest', 'reviewer', 'reviewedAt'],
};

export const decisionOutcomeObservationInterface: OntologyDocument['interfaceTypes'][number] = {
  apiName: decisionOutcomeObservationInterfaceName,
  description: 'Independent observed outcome linked to a confirmed DecisionRecord.',
  properties: {
    id: { description: 'Observation identifier', schema: text, required: true },
    decisionId: { description: 'Identifier of the DecisionRecord this observation verifies', schema: text, required: true },
    observedAt: { description: 'Timestamp when the external observation was recorded', schema: timestamp, required: true },
    evidence: {
      description: 'Evidence channel provenance',
      schema: { type: 'string', enum: ['live_readonly', 'provider_webhook', 'pa_reported', 'synthetic'] },
      required: true,
    },
    metrics: { description: 'Optional structured observed measurements', schema: { type: 'object' }, required: false },
  },
  optionalProperties: ['metrics'],
  links: {},
  actions: {},
};

export const decisionRecordInterface: OntologyDocument['interfaceTypes'][number] = {
  apiName: decisionRecordInterfaceName,
  description: 'Platform-standard closed-loop decision record bound to a reviewed Scenario, independent observation, and reusable lesson.',
  properties: {
    id: { description: 'Deterministic decision identifier', schema: text, required: true },
    name: { description: 'Human-readable decision title', schema: text, required: true },
    decisionKind: { description: 'Declared decision policy kind', schema: text, required: false },
    matchKey: { description: 'Recall grouping key for comparable future decisions', schema: text, required: true },
    date: { description: 'Optional calendar date for chronological lesson recall', schema: { type: 'string', format: 'date' }, required: false },
    release: { description: 'Ontology release digest active when approved', schema: text, required: true },
    scenarioId: { description: 'Reviewed Scenario identifier', schema: { type: 'string', format: 'uuid' }, required: true },
    scenarioRevision: { description: 'Reviewed Scenario revision', schema: { type: 'integer', minimum: 1 }, required: true },
    snapshot: { description: 'Reviewed Scenario snapshot digest', schema: text, required: true },
    reviewer: { description: 'Approving reviewer identity', schema: text, required: true },
    approvedAt: { description: 'Timestamp when the reviewer approved the Scenario', schema: timestamp, required: true },
    verifyBy: { description: 'Deadline by which an independent outcome observation should arrive', schema: timestamp, required: true },
    state: {
      description: 'Decision closed-loop lifecycle state',
      schema: { type: 'string', enum: ['pending_observation', 'ready_for_review', 'verified', 'expired'] },
      required: false,
    },
    judgment: { description: 'Structured rationale, rejected alternative, assumptions and expected metrics', schema: judgmentJson, required: true },
    adoptedLesson: { description: 'Reference to a prior verified DecisionRecord lesson adopted in this decision', schema: lessonRefJson, required: false },
    outcome: { description: 'Verified retrospective outcome bound to the observation revision and digest', schema: outcomeJson, required: false },
  },
  optionalProperties: ['decisionKind', 'date', 'state', 'adoptedLesson', 'outcome'],
  links: {
    observation: { target: decisionOutcomeObservationInterfaceName, cardinality: 'one', required: false },
    adoptedFrom: { target: decisionRecordInterfaceName, cardinality: 'one', required: false },
  },
  actions: {
    confirmOutcome: {
      required: false,
      objectParameters: { decision: decisionRecordInterfaceName, observation: decisionOutcomeObservationInterfaceName },
      parameters: {
        type: 'object',
        properties: {
          decision: refJson,
          revision: { type: 'integer', minimum: 1 },
          observation: refJson,
          assessment: { type: 'string', enum: ['supported', 'refuted', 'insufficient'] },
          lesson: text,
          appliesWhen: text,
        },
        required: ['decision', 'revision', 'observation', 'assessment', 'lesson', 'appliesWhen'],
        additionalProperties: false,
      },
    },
  },
};

export const decisionInterfaces = [decisionOutcomeObservationInterface, decisionRecordInterface];
