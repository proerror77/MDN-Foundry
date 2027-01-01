import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { Conflict, InvalidInput, NotFound, PermissionDenied, digest } from '../core/identity.js';
import {
  foundryActionRid,
  foundryAgentProfileRid,
  foundryAutomationRuleRid,
  foundryComputeEndpointRid,
  foundryDataSourceRid,
  foundryDecisionPolicyRid,
  foundryDerivedPropertyRid,
  foundryFunctionRid,
  foundryInterfaceRid,
  foundryLinkTypeRid,
  foundryModelArtifactRid,
  foundryObjectSetRid,
  foundryObjectTypeRid,
  foundryPipelineRid,
  foundryProcessRid,
  foundryPropertyRid,
  foundryQueryRid,
  isValidMdnRid,
} from '../core/rid.js';
import { combineClassification, internalClassification, type Classification } from '../ontology/classification.js';
import { processLogTarget } from '../ontology/process-definition.js';
import { collectDerivedWhereFields, type DerivedExpression } from '../ontology/schema.js';
import { Access } from './access.js';
import type { Database, Sql } from './database.js';
import { resolveSourcePath } from './source-path.js';
import type { PublishedOntology } from './published-ontology.js';
import { Pipelines, type PipelinesOptions } from './pipelines.js';
import { readWorkflowRecord } from './workflow-records.js';

/**
 * Cross-layer Candidate Bundle Manifest, Impact Analysis, Historical Sample Diff, and Synchronous Activation Gate (D2).
 *
 * References:
 * - Global Branching Overview: https://www.palantir.com/docs/foundry/global-branching/overview
 * - Branching Ontology: https://www.palantir.com/docs/foundry/ontologies/branching-ontology
 * - Ontology Edits Evals: https://www.palantir.com/docs/foundry/aip-evals/ontology-edits
 *
 * Design boundary:
 * - Heavyweight evaluations (pipeline sample diffs, AIP agent regressions, human semantic signoff) run asynchronously
 *   and write immutable attestations bound to the exact Candidate Bundle digest (`bundle_digest`).
 * - Activation / merge runs `requireBundleEvaluation()` synchronously inside the database transaction in O(1),
 *   verifying that the latest non-superseded Candidate Bundle for `(ontology, release, projectionFingerprint)` has a
 *   latest passing, non-expired attestation matching each required policy's trusted evaluator kind, and that its
 *   manifest, Wasm component digests, and referenced pipeline definitions remain intact.
 * - Changing ANY layer (pipeline version, Ontology release, projection fingerprint, Wasm component, Agent config, or
 *   solution config) yields a new `bundle_digest`, automatically invalidating stale attestations.
 */

const policyNameSchema = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}$/);
const digestHexSchema = z.string().regex(/^[a-f0-9]{64}$/);
const bundleNameSchema = z.string().min(1).max(120);

export const evaluatorKindSchema = z.enum(['pipeline_diff', 'agent_eval', 'static_check', 'human_signoff']);
export type EvaluatorKind = z.infer<typeof evaluatorKindSchema>;

export const evaluatorRoleSchema = z.enum(['admin', 'editor', 'member']);
export type EvaluatorRole = z.infer<typeof evaluatorRoleSchema>;

export const bundleArtifactKindSchema = z.enum([
  'ontology_release',
  'pipeline',
  'wasm_component',
  'agent_config',
  'solution_config',
  'agent_release',
  'agent_version',
  'policy_revision',
  'compute_endpoint',
  'solution_overlay',
  'model_artifact',
]);
export type BundleArtifactKind = z.infer<typeof bundleArtifactKindSchema>;

export const bundleChangeClassSchema = z.enum([
  'schema_breaking',
  'schema_additive',
  'projection_change',
  'pipeline_change',
  'function_change',
  'agent_change',
  'solution_change',
  'external_artifact_change',
  'model_change',
]);
export type BundleChangeClass = z.infer<typeof bundleChangeClassSchema>;

export const trustedEvaluatorRuleSchema = z.strictObject({
  principals: z.array(z.string().min(1).max(200)).max(100).optional(),
  roles: z.array(evaluatorRoleSchema).max(8).optional(),
  groups: z.array(z.string().min(1).max(120)).max(50).optional(),
  clientIds: z.array(z.string().min(1).max(120)).max(50).optional(),
  requireDistinctFromCreator: z.boolean().optional(),
});
export type TrustedEvaluatorRule = z.infer<typeof trustedEvaluatorRuleSchema>;

export const trustedEvaluatorEntrySchema = z.union([
  z.array(z.string().min(1).max(200)).max(100).transform((principals): TrustedEvaluatorRule => ({ principals })),
  trustedEvaluatorRuleSchema,
]);

export const trustedEvaluatorsByKindSchema = z.strictObject({
  pipeline_diff: trustedEvaluatorEntrySchema.optional(),
  agent_eval: trustedEvaluatorEntrySchema.optional(),
  static_check: trustedEvaluatorEntrySchema.optional(),
  human_signoff: trustedEvaluatorEntrySchema.optional(),
});
export type TrustedEvaluatorsByKind = {
  pipeline_diff?: TrustedEvaluatorRule;
  agent_eval?: TrustedEvaluatorRule;
  static_check?: TrustedEvaluatorRule;
  human_signoff?: TrustedEvaluatorRule;
};

export interface BundleEvaluationPolicyConfig {
  trustedEvaluators?: TrustedEvaluatorsByKind;
  requireDistinctFromCreator?: boolean;
  enforcedArtifactKinds?: BundleArtifactKind[];
  enforcedChangeClasses?: BundleChangeClass[];
}

export interface EvaluatorProvenance {
  principal: string;
  role?: EvaluatorRole;
  groups?: string[];
  clientId?: string | null;
}

export type PolicyGateStatus =
  | 'passed'
  | 'failed'
  | 'missing'
  | 'expired'
  | 'evaluator_mismatch'
  | 'untrusted_evaluator'
  | 'self_signoff_rejected'
  | 'not_applicable';

export interface RequiredPolicySpec {
  policy: string;
  evaluatorKind?: EvaluatorKind;
  trustedEvaluators?: TrustedEvaluatorRule;
  requireDistinctFromCreator?: boolean;
  maxAgeSeconds?: number;
  enforcedArtifactKinds?: BundleArtifactKind[];
  enforcedChangeClasses?: BundleChangeClass[];
}

/** A pending Solution upgrade or release gate caller may add requirements or tighten constraints. */
export function mergeBundlePolicies(
  current: readonly RequiredPolicySpec[],
  requested: readonly RequiredPolicySpec[],
  policyConfig: BundleEvaluationPolicyConfig = {},
) {
  const merged = new Map(current.map(spec => [spec.policy, spec]));
  const configKinds = policyConfig.enforcedArtifactKinds?.length ? policyConfig.enforcedArtifactKinds : undefined;
  const configClasses = policyConfig.enforcedChangeClasses?.length ? policyConfig.enforcedChangeClasses : undefined;
  const configHasScope = Boolean(configKinds || configClasses);

  for (const spec of requested) {
    const prior = merged.get(spec.policy);
    if (prior?.evaluatorKind && spec.evaluatorKind && prior.evaluatorKind !== spec.evaluatorKind) {
      throw new Conflict(`Solution requires a conflicting evaluator kind for policy "${spec.policy}"`);
    }
    if (!prior) {
      const specHasScope = Boolean(spec.enforcedArtifactKinds?.length || spec.enforcedChangeClasses?.length);
      if (!specHasScope && configHasScope) {
        // Explicit unconditional added requirement must not be silently narrowed by inherited policyConfig scope.
        merged.set(spec.policy, {
          ...spec,
          enforcedArtifactKinds: [...bundleArtifactKindSchema.options],
          enforcedChangeClasses: [...bundleChangeClassSchema.options],
        });
      } else {
        merged.set(spec.policy, spec);
      }
    } else {
      const mergedMaxAge =
        prior.maxAgeSeconds !== undefined && spec.maxAgeSeconds !== undefined
          ? Math.min(prior.maxAgeSeconds, spec.maxAgeSeconds)
          : (prior.maxAgeSeconds ?? spec.maxAgeSeconds);
      const priorEffectiveKinds = prior.enforcedArtifactKinds?.length ? prior.enforcedArtifactKinds : configKinds;
      const priorEffectiveClasses = prior.enforcedChangeClasses?.length ? prior.enforcedChangeClasses : configClasses;
      const priorUnconditional = !priorEffectiveKinds?.length && !priorEffectiveClasses?.length;
      const specUnconditional = !spec.enforcedArtifactKinds?.length && !spec.enforcedChangeClasses?.length;

      let mergedArtifactKinds: BundleArtifactKind[] | undefined;
      let mergedChangeClasses: BundleChangeClass[] | undefined;
      if (priorUnconditional || specUnconditional) {
        if (configHasScope) {
          // Preserve universal applicability even when policyConfig defines narrower defaults.
          mergedArtifactKinds = [...bundleArtifactKindSchema.options];
          mergedChangeClasses = [...bundleChangeClassSchema.options];
        } else {
          mergedArtifactKinds = undefined;
          mergedChangeClasses = undefined;
        }
      } else {
        const unionKinds = [...new Set([...(priorEffectiveKinds ?? []), ...(spec.enforcedArtifactKinds ?? [])])].sort();
        const unionClasses = [...new Set([...(priorEffectiveClasses ?? []), ...(spec.enforcedChangeClasses ?? [])])].sort();
        mergedArtifactKinds = unionKinds.length > 0 ? unionKinds : undefined;
        mergedChangeClasses = unionClasses.length > 0 ? unionClasses : undefined;
      }

      const next: RequiredPolicySpec = {
        ...prior,
        ...(spec.evaluatorKind ? { evaluatorKind: spec.evaluatorKind } : {}),
        ...(spec.trustedEvaluators && !prior.trustedEvaluators ? { trustedEvaluators: spec.trustedEvaluators } : {}),
        ...(spec.requireDistinctFromCreator ? { requireDistinctFromCreator: true } : {}),
        ...(mergedMaxAge !== undefined ? { maxAgeSeconds: mergedMaxAge } : {}),
      };
      if (mergedArtifactKinds) {
        next.enforcedArtifactKinds = mergedArtifactKinds;
      } else {
        delete next.enforcedArtifactKinds;
      }
      if (mergedChangeClasses) {
        next.enforcedChangeClasses = mergedChangeClasses;
      } else {
        delete next.enforcedChangeClasses;
      }
      merged.set(spec.policy, next);
    }
  }
  return [...merged.values()];
}

function canonicalTrustedEvaluatorRule(rule?: TrustedEvaluatorRule): Record<string, unknown> | undefined {
  if (!rule) return undefined;
  return {
    ...(rule.principals?.length ? { principals: [...new Set(rule.principals)].sort() } : {}),
    ...(rule.roles?.length ? { roles: [...new Set(rule.roles)].sort() } : {}),
    ...(rule.groups?.length ? { groups: [...new Set(rule.groups)].sort() } : {}),
    ...(rule.clientIds?.length ? { clientIds: [...new Set(rule.clientIds)].sort() } : {}),
    ...(rule.requireDistinctFromCreator !== undefined
      ? { requireDistinctFromCreator: rule.requireDistinctFromCreator }
      : {}),
  };
}

/**
 * Computes a deterministic SHA-256 digest over the effective policy set (Platform ∪ Installation ∪ Solution ∪ Release)
 * and policy enforcement config so gate preflight (`evaluate_bundle_gate`) and final activation
 * (`activate_solution_upgrade`) can be cryptographically compared by Apollo.
 */
export function computeEffectivePolicyDigest(
  requiredPolicies: readonly RequiredPolicySpec[],
  policyConfig: BundleEvaluationPolicyConfig = {},
): string {
  const canonicalPolicies = [...requiredPolicies]
    .map(spec => ({
      policy: spec.policy,
      ...(spec.evaluatorKind ? { evaluatorKind: spec.evaluatorKind } : {}),
      ...(spec.trustedEvaluators ? { trustedEvaluators: canonicalTrustedEvaluatorRule(spec.trustedEvaluators) } : {}),
      ...(spec.requireDistinctFromCreator ? { requireDistinctFromCreator: true } : {}),
      ...(spec.maxAgeSeconds !== undefined ? { maxAgeSeconds: spec.maxAgeSeconds } : {}),
      ...(spec.enforcedArtifactKinds?.length
        ? { enforcedArtifactKinds: [...new Set(spec.enforcedArtifactKinds)].sort() }
        : {}),
      ...(spec.enforcedChangeClasses?.length
        ? { enforcedChangeClasses: [...new Set(spec.enforcedChangeClasses)].sort() }
        : {}),
    }))
    .sort((a, b) => a.policy.localeCompare(b.policy));

  const canonicalTrustedByKind = policyConfig.trustedEvaluators
    ? Object.fromEntries(
      Object.entries(policyConfig.trustedEvaluators)
        .sort(([a], [b]) => a.localeCompare(b))
        .map(([kind, rule]) => [kind, canonicalTrustedEvaluatorRule(rule)]),
    )
    : undefined;

  const canonicalConfig = {
    ...(canonicalTrustedByKind && Object.keys(canonicalTrustedByKind).length
      ? { trustedEvaluators: canonicalTrustedByKind }
      : {}),
    ...(policyConfig.requireDistinctFromCreator !== undefined
      ? { requireDistinctFromCreator: policyConfig.requireDistinctFromCreator }
      : {}),
    ...(policyConfig.enforcedArtifactKinds?.length
      ? { enforcedArtifactKinds: [...new Set(policyConfig.enforcedArtifactKinds)].sort() }
      : {}),
    ...(policyConfig.enforcedChangeClasses?.length
      ? { enforcedChangeClasses: [...new Set(policyConfig.enforcedChangeClasses)].sort() }
      : {}),
  };

  return digest({
    version: 'effective-policy-v1',
    requiredPolicies: canonicalPolicies,
    policyConfig: canonicalConfig,
  });
}

export const policyRequirementInputSchema = z.union([
  policyNameSchema.transform((policy): RequiredPolicySpec => ({ policy })),
  z.strictObject({
    policy: policyNameSchema,
    evaluatorKind: evaluatorKindSchema.optional(),
    trustedEvaluators: trustedEvaluatorEntrySchema.optional(),
    requireDistinctFromCreator: z.boolean().optional(),
    maxAgeSeconds: z.number().int().min(1).max(365 * 86_400).optional(),
    enforcedArtifactKinds: z.array(bundleArtifactKindSchema).max(16).optional(),
    enforcedChangeClasses: z.array(bundleChangeClassSchema).max(16).optional(),
  }),
]);

export const pipelineRefSchema = z.strictObject({
  pipelineId: z.uuid(),
  version: z.string().min(1).max(64),
  definitionDigest: z.string().min(1).max(128),
  buildId: z.uuid().optional(),
});

export const externalArtifactKindSchema = z.enum([
  'agent_release',
  'agent_version',
  'policy_revision',
  'compute_endpoint',
  'solution_overlay',
  'model_artifact',
]);

export const externalArtifactRefSchema = z.strictObject({
  rid: z.string().min(1).max(320).refine(isValidMdnRid, 'Invalid MDN RID'),
  kind: externalArtifactKindSchema,
  version: z.string().min(1).max(128),
  digest: digestHexSchema,
  modelArtifactDigest: digestHexSchema.optional(),
  modelName: z.string().min(1).max(120).optional(),
  modelVersion: z.string().min(1).max(64).optional(),
}).refine(
  v => !(v.modelArtifactDigest && v.modelArtifactDigest !== v.digest),
  { message: 'External artifact modelArtifactDigest must match digest when provided' },
);
export type ExternalArtifactRef = z.infer<typeof externalArtifactRefSchema>;

export const bundleArtifactRefSchema = z.strictObject({
  kind: bundleArtifactKindSchema,
  rid: z.string().min(1).max(320).refine(isValidMdnRid, 'Invalid MDN RID').optional(),
  name: z.string().min(1).max(120).optional(),
  version: z.string().min(1).max(128).optional(),
  digest: digestHexSchema.optional(),
  modelArtifactDigest: digestHexSchema.optional(),
  modelName: z.string().min(1).max(120).optional(),
  modelVersion: z.string().min(1).max(64).optional(),
  endpointId: z.uuid().optional(),
  endpointName: z.string().min(1).max(80).optional(),
  endpointVersion: z.string().min(1).max(64).optional(),
  trainingRunId: z.uuid().optional(),
  artifactUri: z.string().min(1).max(2048).optional(),
}).refine(
  v => Boolean(v.digest ?? v.modelArtifactDigest),
  { message: 'Bundle artifactRef requires digest or modelArtifactDigest' },
).refine(
  v => !(v.digest && v.modelArtifactDigest && v.digest !== v.modelArtifactDigest),
  { message: 'Bundle artifactRef digest and modelArtifactDigest must match when both are provided' },
);
export type BundleArtifactRef = z.infer<typeof bundleArtifactRefSchema>;

export const createCandidateBundleSchema = z.strictObject({
  name: bundleNameSchema,
  baseBundleDigest: z.string().min(1).max(128).optional(),
  ontologyRelease: z.string().min(1).max(128),
  projectionFingerprint: z.string().min(1).max(128).optional(),
  pipelines: z.record(z.string().min(1).max(80), pipelineRefSchema).default({}),
  componentDigests: z.record(z.string().min(1).max(120), digestHexSchema).default({}),
  agentConfigDigest: digestHexSchema.optional(),
  solutionConfigDigest: digestHexSchema.optional(),
  externalArtifacts: z.record(z.string().min(1).max(120), externalArtifactRefSchema).default({}),
  artifactRefs: z.array(bundleArtifactRefSchema).max(128).optional(),
});

export const diffCandidateBundlesSchema = z.strictObject({
  baseBundleDigest: z.string().min(1).max(128),
  targetBundleDigest: z.string().min(1).max(128),
});

export const evaluationCheckSchema = z.strictObject({
  name: z.string().min(1).max(120),
  passed: z.boolean(),
  detail: z.string().max(1000).optional(),
});

export const recordBundleEvaluationSchema = z.strictObject({
  bundleDigest: z.string().min(1).max(128),
  policy: policyNameSchema,
  evaluatorKind: evaluatorKindSchema,
  evalSuiteDigest: z.string().min(1).max(128).optional(),
  passed: z.boolean(),
  checks: z.array(evaluationCheckSchema).min(1).max(200),
  summary: z.record(z.string(), z.unknown()).default({}),
  expiresAt: z.iso.datetime({ offset: true }).optional(),
});

export const setBundlePolicySchema = z.strictObject({
  requiredPolicies: z.array(policyRequirementInputSchema).max(32),
  trustedEvaluators: trustedEvaluatorsByKindSchema.optional(),
  requireDistinctFromCreator: z.boolean().optional(),
  enforcedArtifactKinds: z.array(bundleArtifactKindSchema).max(16).optional(),
  enforcedChangeClasses: z.array(bundleChangeClassSchema).max(16).optional(),
});

export const linkTypeChangeKindSchema = z.enum([
  'removed',
  'endpoint_changed',
  'cardinality_changed',
  'direction_changed',
  'property_changed',
  'modified',
]);

export const changedLinkTypeInputSchema = z.union([
  z.string().min(1).max(120),
  z.strictObject({
    linkType: z.string().min(1).max(120),
    changeKind: linkTypeChangeKindSchema.optional(),
  }),
]);

export const analyzeImpactSchema = z.strictObject({
  changedProperties: z.array(z.strictObject({
    objectType: z.string().min(1).max(120),
    property: z.string().min(1).max(120),
  })).max(100).default([]),
  sourceFields: z.array(z.string().min(1).max(256)).max(100).default([]),
  pipelineId: z.uuid().optional(),
  changedLinkTypes: z.array(changedLinkTypeInputSchema).max(100).default([]),
  changedInterfaces: z.array(z.string().min(1).max(120)).max(100).default([]),
  changedFunctions: z.array(z.string().min(1).max(120)).max(100).default([]),
  changedActions: z.array(z.string().min(1).max(120)).max(100).default([]),
  changedComputeEndpoints: z.array(z.uuid()).max(100).default([]),
});

export const compareSampleBuildsSchema = z.strictObject({
  baselinePipelineId: z.uuid(),
  candidatePipelineId: z.uuid(),
  inputSnapshots: z.record(z.string().min(1).max(64), z.uuid()),
  maxDiffExamples: z.number().int().min(1).max(500).default(100),
});

export interface CandidateBundleManifest {
  owner: string;
  ontology: string;
  ontologyRelease: string;
  projectionFingerprint: string;
  pipelines: Record<string, z.output<typeof pipelineRefSchema>>;
  componentDigests: Record<string, string>;
  agentConfigDigest: string | null;
  solutionConfigDigest: string | null;
  externalArtifacts?: Record<string, ExternalArtifactRef>;
  artifactRefs?: BundleArtifactRef[];
}

export interface ModelArtifactProvenanceEntry {
  rid: string;
  modelArtifactDigest: string;
  modelName: string | null;
  modelVersion: string | null;
  endpointId: string | null;
  endpointName: string | null;
  endpointVersion: string | null;
  trainingRunId: string | null;
  artifactUri: string | null;
}

const SAFE_EVOLVE_ID_REGEX = /^[a-z0-9][a-z0-9_.:-]{0,127}$/i;

export const apolloEvolveProvenanceSchema = z.strictObject({
  candidate_digest: z.string().regex(/^[0-9a-f]{64}$/),
  proposal_id: z.string().regex(SAFE_EVOLVE_ID_REGEX),
  eval_run_id: z.string().regex(SAFE_EVOLVE_ID_REGEX),
  delivery_mode: z.enum(['artifact_backed', 'behavior_config_only']),
  holdout_eval_run_id: z.string().regex(SAFE_EVOLVE_ID_REGEX).optional(),
  agent_version_id: z.string().regex(SAFE_EVOLVE_ID_REGEX).optional(),
});

export type ApolloEvolveProvenance = z.infer<typeof apolloEvolveProvenanceSchema>;

export interface FoundryBundleProvenance {
  candidate_digest: string;
  base_bundle_digest: string | null;
  ontology_release: string;
  model_artifact_digests: string[];
  model_artifacts: ModelArtifactProvenanceEntry[];
  created_by: string;
  created_at: string;
  gate_passed?: boolean;
  verified_policies?: string[];
  evaluations?: {
    policy: string;
    evaluatorKind: EvaluatorKind;
    passed: boolean;
    recordedBy: string;
    recordedAt: string;
    evalSuiteDigest: string | null;
  }[];
}

export interface ApolloDeliveryProvenance {
  candidate_digest: string;
  bundle_digest: string;
  ontology: string;
  ontology_release: string;
  projection_fingerprint: string;
  state: CandidateBundleRecord['state'];
  artifact_kinds: BundleArtifactKind[];
  change_classes: BundleChangeClass[];
  model_artifact_digests: string[];
  model_artifacts: ModelArtifactProvenanceEntry[];
  gate_passed?: boolean;
  verified_policies?: string[];
  evaluations?: FoundryBundleProvenance['evaluations'];
  evolve_provenance: ApolloEvolveProvenance;
  bundle_provenance: FoundryBundleProvenance;
}

export interface CandidateBundleDiff {
  baseBundleDigest: string;
  targetBundleDigest: string;
  identical: boolean;
  changedLayers: string[];
  ontologyRelease: { before: string; after: string; changed: boolean };
  projectionFingerprint: { before: string; after: string; changed: boolean };
  agentConfigDigest: { before: string | null; after: string | null; changed: boolean };
  solutionConfigDigest: { before: string | null; after: string | null; changed: boolean };
  pipelines: { added: string[]; removed: string[]; changed: string[] };
  componentDigests: { added: string[]; removed: string[]; changed: string[] };
  externalArtifacts: { added: string[]; removed: string[]; changed: string[] };
  artifactRefs: { added: string[]; removed: string[]; changed: string[] };
}

export interface CandidateBundleRecord {
  bundleDigest: string;
  sequence: number;
  owner: string;
  ontology: string;
  name: string;
  baseBundleDigest: string | null;
  ontologyRelease: string;
  projectionFingerprint: string;
  manifest: CandidateBundleManifest;
  state: 'draft' | 'evaluated' | 'approved' | 'superseded';
  createdBy: string;
  createdAt: string;
  duplicate: boolean;
}

export interface BundleEvaluationRecord {
  id: string;
  sequence: number;
  bundleDigest: string;
  owner: string;
  ontology: string;
  policy: string;
  evaluatorKind: EvaluatorKind;
  evalSuiteDigest: string | null;
  passed: boolean;
  checks: z.output<typeof evaluationCheckSchema>[];
  summary: Record<string, unknown>;
  recordedBy: string;
  evaluatorProvenance?: EvaluatorProvenance;
  recordedAt: string;
  expiresAt: string | null;
}

export interface ImpactReport {
  ontology: string;
  ontologyRelease: string;
  affectedProperties: { objectType: string; property: string }[];
  affectedObjectTypes: string[];
  affectedLinkTypes: string[];
  affectedObjectSets: { id: string; name: string; mode: string }[];
  affectedQueries: { id: string; kind: 'ontology_sql_function' | 'saved_object_set'; name: string }[];
  affectedDataSources: string[];
  affectedPipelineIds: string[];
  affectedComputeEndpointIds: string[];
  affectedDerivedProperties: { objectType: string; property: string }[];
  affectedInterfaces: string[];
  affectedFunctions: string[];
  affectedActions: string[];
  affectedAgentProfiles: string[];
  affectedProcesses: string[];
  affectedDecisionPolicies: string[];
  affectedAutomationRules: { id: string; name: string; enabled: boolean }[];
  affectedRids: string[];
  impactDigest: string;
}

export interface SampleBuildDiff {
  objectType: string;
  baselineEmitted: number;
  candidateEmitted: number;
  unchangedCount: number;
  totalAddedCount: number;
  totalRemovedCount: number;
  totalChangedCount: number;
  added: { objectId: string; after: Record<string, unknown> }[];
  removed: { objectId: string; before: Record<string, unknown> }[];
  changed: {
    objectId: string;
    changedFields: string[];
    before: Record<string, unknown>;
    after: Record<string, unknown>;
  }[];
  quarantinedDelta: { baseline: number; candidate: number };
  aborted: { baseline: boolean; candidate: boolean };
  outputClassification: Classification;
  diffDigest: string;
}

export async function initializeCandidateBundles(db: Database): Promise<void> {
  const s = db.schema;
  await db.query(`
    CREATE TABLE IF NOT EXISTS ${s}.candidate_bundles (
      bundle_digest text PRIMARY KEY,
      sequence bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
      owner text NOT NULL,
      ontology text NOT NULL,
      name text NOT NULL,
      base_bundle_digest text REFERENCES ${s}.candidate_bundles(bundle_digest),
      ontology_release text NOT NULL REFERENCES ${s}.releases(digest),
      projection_fingerprint text NOT NULL,
      manifest jsonb NOT NULL,
      state text NOT NULL CHECK (state IN ('draft', 'evaluated', 'approved', 'superseded')) DEFAULT 'draft',
      created_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE INDEX IF NOT EXISTS candidate_bundles_release_lookup
      ON ${s}.candidate_bundles (ontology, ontology_release, projection_fingerprint, sequence DESC);
    CREATE TABLE IF NOT EXISTS ${s}.candidate_bundle_evaluations (
      id uuid PRIMARY KEY,
      sequence bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
      bundle_digest text NOT NULL REFERENCES ${s}.candidate_bundles(bundle_digest) ON DELETE CASCADE,
      owner text NOT NULL,
      ontology text NOT NULL,
      policy text NOT NULL,
      evaluator_kind text NOT NULL CHECK (evaluator_kind IN ('pipeline_diff', 'agent_eval', 'static_check', 'human_signoff')),
      eval_suite_digest text,
      passed boolean NOT NULL,
      checks jsonb NOT NULL,
      summary jsonb NOT NULL DEFAULT '{}'::jsonb,
      recorded_by text NOT NULL,
      evaluator_provenance jsonb NOT NULL DEFAULT '{}'::jsonb,
      recorded_at timestamptz NOT NULL DEFAULT now(),
      expires_at timestamptz
    );
    ALTER TABLE ${s}.candidate_bundle_evaluations
      ADD COLUMN IF NOT EXISTS evaluator_provenance jsonb NOT NULL DEFAULT '{}'::jsonb;
    CREATE INDEX IF NOT EXISTS candidate_bundle_evaluations_lookup
      ON ${s}.candidate_bundle_evaluations (bundle_digest, policy, sequence DESC);
    CREATE TABLE IF NOT EXISTS ${s}.bundle_evaluation_policy (
      ontology text PRIMARY KEY,
      required_policies jsonb NOT NULL,
      policy_config jsonb NOT NULL DEFAULT '{}'::jsonb,
      updated_by text NOT NULL,
      updated_at timestamptz NOT NULL DEFAULT now()
    );
    ALTER TABLE ${s}.bundle_evaluation_policy
      ADD COLUMN IF NOT EXISTS policy_config jsonb NOT NULL DEFAULT '{}'::jsonb;
    CREATE TABLE IF NOT EXISTS ${s}.bundle_activation_receipts (
      release text PRIMARY KEY REFERENCES ${s}.releases(digest),
      bundle_digest text NOT NULL REFERENCES ${s}.candidate_bundles(bundle_digest),
      projection_fingerprint text NOT NULL,
      verified_policies jsonb NOT NULL,
      activated_at timestamptz NOT NULL DEFAULT clock_timestamp()
    );
  `);
}

function normalizeTrustedEvaluatorRule(raw: unknown): TrustedEvaluatorRule | undefined {
  if (raw === undefined || raw === null) return undefined;
  const parsed = trustedEvaluatorEntrySchema.safeParse(raw);
  if (!parsed.success) return undefined;
  const rule = parsed.data;
  const normalized: TrustedEvaluatorRule = {
    ...(rule.principals !== undefined ? { principals: [...new Set(rule.principals)] } : {}),
    ...(rule.roles !== undefined ? { roles: [...new Set(rule.roles)] } : {}),
    ...(rule.groups !== undefined ? { groups: [...new Set(rule.groups)] } : {}),
    ...(rule.clientIds !== undefined ? { clientIds: [...new Set(rule.clientIds)] } : {}),
    ...(rule.requireDistinctFromCreator !== undefined ? { requireDistinctFromCreator: rule.requireDistinctFromCreator } : {}),
  };
  return Object.keys(normalized).length > 0 ? normalized : undefined;
}

function normalizePolicyConfig(raw: unknown): BundleEvaluationPolicyConfig {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return {};
  const rec = raw as Record<string, unknown>;
  const config: BundleEvaluationPolicyConfig = {};
  if (rec.trustedEvaluators && typeof rec.trustedEvaluators === 'object' && !Array.isArray(rec.trustedEvaluators)) {
    const teRec = rec.trustedEvaluators as Record<string, unknown>;
    const byKind: TrustedEvaluatorsByKind = {};
    for (const kind of ['pipeline_diff', 'agent_eval', 'static_check', 'human_signoff'] as const) {
      const rule = normalizeTrustedEvaluatorRule(teRec[kind]);
      if (rule) byKind[kind] = rule;
    }
    if (Object.keys(byKind).length > 0) config.trustedEvaluators = byKind;
  }
  if (typeof rec.requireDistinctFromCreator === 'boolean') {
    config.requireDistinctFromCreator = rec.requireDistinctFromCreator;
  }
  if (Array.isArray(rec.enforcedArtifactKinds)) {
    const kinds = [...new Set(rec.enforcedArtifactKinds.map(k => bundleArtifactKindSchema.parse(k)))];
    if (kinds.length > 0) config.enforcedArtifactKinds = kinds;
  }
  if (Array.isArray(rec.enforcedChangeClasses)) {
    const classes = [...new Set(rec.enforcedChangeClasses.map(c => bundleChangeClassSchema.parse(c)))];
    if (classes.length > 0) config.enforcedChangeClasses = classes;
  }
  return config;
}

function normalizeRequiredPolicies(raw: unknown): RequiredPolicySpec[] {
  if (!Array.isArray(raw)) return [];
  const out: RequiredPolicySpec[] = [];
  const seen = new Set<string>();
  for (const item of raw) {
    if (typeof item === 'string') {
      if (!seen.has(item)) {
        seen.add(item);
        out.push({ policy: item });
      }
    } else if (item && typeof item === 'object' && typeof (item as Record<string, unknown>).policy === 'string') {
      const rec = item as Record<string, unknown>;
      const pol = rec.policy as string;
      if (!seen.has(pol)) {
        seen.add(pol);
        const kind = rec.evaluatorKind !== undefined ? evaluatorKindSchema.parse(rec.evaluatorKind) : undefined;
        const trustedEvaluators = normalizeTrustedEvaluatorRule(rec.trustedEvaluators);
        const requireDistinctFromCreator =
          typeof rec.requireDistinctFromCreator === 'boolean' ? rec.requireDistinctFromCreator : undefined;
        const maxAgeSeconds =
          typeof rec.maxAgeSeconds === 'number' && Number.isInteger(rec.maxAgeSeconds) && rec.maxAgeSeconds > 0
            ? rec.maxAgeSeconds
            : undefined;
        const enforcedArtifactKinds = Array.isArray(rec.enforcedArtifactKinds)
          ? [...new Set(rec.enforcedArtifactKinds.map(k => bundleArtifactKindSchema.parse(k)))]
          : undefined;
        const enforcedChangeClasses = Array.isArray(rec.enforcedChangeClasses)
          ? [...new Set(rec.enforcedChangeClasses.map(c => bundleChangeClassSchema.parse(c)))]
          : undefined;
        out.push({
          policy: pol,
          ...(kind ? { evaluatorKind: kind } : {}),
          ...(trustedEvaluators ? { trustedEvaluators } : {}),
          ...(requireDistinctFromCreator !== undefined ? { requireDistinctFromCreator } : {}),
          ...(maxAgeSeconds !== undefined ? { maxAgeSeconds } : {}),
          ...(enforcedArtifactKinds?.length ? { enforcedArtifactKinds } : {}),
          ...(enforcedChangeClasses?.length ? { enforcedChangeClasses } : {}),
        });
      }
    }
  }
  return out;
}

function parseEvaluatorProvenance(raw: unknown, recordedBy: string): EvaluatorProvenance {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    return { principal: recordedBy };
  }
  const rec = raw as Record<string, unknown>;
  const principal = typeof rec.principal === 'string' && rec.principal ? rec.principal : recordedBy;
  const roleParsed = evaluatorRoleSchema.safeParse(rec.role);
  const groups = Array.isArray(rec.groups)
    ? rec.groups.filter((g): g is string => typeof g === 'string' && g.length > 0)
    : undefined;
  const clientId = typeof rec.clientId === 'string' ? rec.clientId : null;
  return {
    principal,
    ...(roleParsed.success ? { role: roleParsed.data } : {}),
    ...(groups ? { groups } : {}),
    ...(clientId !== null ? { clientId } : {}),
  };
}

function evaluatorMatchesRule(provenance: EvaluatorProvenance, rule: TrustedEvaluatorRule): boolean {
  const hasIdentityMatcher =
    rule.principals !== undefined || rule.roles !== undefined || rule.groups !== undefined;
  const hasClientMatcher = rule.clientIds !== undefined;
  if (!hasIdentityMatcher && !hasClientMatcher) {
    return true;
  }

  let identityOk = !hasIdentityMatcher;
  if (hasIdentityMatcher) {
    if (rule.principals?.some(entry => {
      if (entry.startsWith('role:')) return provenance.role === entry.slice('role:'.length);
      if (entry.startsWith('group:')) return Boolean(provenance.groups?.includes(entry.slice('group:'.length)));
      return entry === provenance.principal;
    })) {
      identityOk = true;
    }
    if (!identityOk && provenance.role && rule.roles?.includes(provenance.role)) {
      identityOk = true;
    }
    if (!identityOk && provenance.groups?.some(g => rule.groups?.includes(g))) {
      identityOk = true;
    }
  }
  if (!identityOk) return false;

  if (hasClientMatcher) {
    if (!provenance.clientId || !rule.clientIds?.includes(provenance.clientId)) {
      return false;
    }
  }
  return true;
}

function collectTrustedRules(
  policySpec: RequiredPolicySpec | undefined,
  evaluatorKind: EvaluatorKind,
  policyConfig: BundleEvaluationPolicyConfig,
): TrustedEvaluatorRule[] {
  const rules: TrustedEvaluatorRule[] = [];
  const byKind = policyConfig.trustedEvaluators?.[evaluatorKind];
  if (byKind) rules.push(byKind);
  if (policySpec?.trustedEvaluators) rules.push(policySpec.trustedEvaluators);
  return rules;
}

function requiresDistinctFromCreator(
  policySpec: RequiredPolicySpec | undefined,
  evaluatorKind: EvaluatorKind,
  policyConfig: BundleEvaluationPolicyConfig,
): boolean {
  if (policySpec?.requireDistinctFromCreator === true) return true;
  if (policySpec?.trustedEvaluators?.requireDistinctFromCreator === true) return true;
  if (policyConfig.trustedEvaluators?.[evaluatorKind]?.requireDistinctFromCreator === true) return true;
  if (evaluatorKind === 'human_signoff' && policyConfig.requireDistinctFromCreator === true) return true;
  return false;
}

function normalizeBundleArtifactRef(ref: BundleArtifactRef): BundleArtifactRef {
  const resolvedDigest = (ref.modelArtifactDigest ?? ref.digest)?.toLowerCase();
  if (ref.kind === 'model_artifact' && resolvedDigest) {
    return {
      kind: 'model_artifact',
      rid: ref.rid ?? foundryModelArtifactRid(resolvedDigest),
      ...(ref.name ?? ref.modelName ? { name: ref.name ?? ref.modelName } : {}),
      ...(ref.version ?? ref.modelVersion ? { version: ref.version ?? ref.modelVersion } : {}),
      digest: resolvedDigest,
      modelArtifactDigest: resolvedDigest,
      ...(ref.modelName ? { modelName: ref.modelName } : {}),
      ...(ref.modelVersion ? { modelVersion: ref.modelVersion } : {}),
      ...(ref.endpointId ? { endpointId: ref.endpointId } : {}),
      ...(ref.endpointName ? { endpointName: ref.endpointName } : {}),
      ...(ref.endpointVersion ? { endpointVersion: ref.endpointVersion } : {}),
      ...(ref.trainingRunId ? { trainingRunId: ref.trainingRunId } : {}),
      ...(ref.artifactUri ? { artifactUri: ref.artifactUri } : {}),
    };
  }
  return {
    kind: ref.kind,
    ...(ref.rid ? { rid: ref.rid } : {}),
    ...(ref.name ? { name: ref.name } : {}),
    ...(ref.version ? { version: ref.version } : {}),
    ...(ref.digest ? { digest: ref.digest.toLowerCase() } : {}),
    ...(ref.modelArtifactDigest ? { modelArtifactDigest: ref.modelArtifactDigest.toLowerCase() } : {}),
    ...(ref.modelName ? { modelName: ref.modelName } : {}),
    ...(ref.modelVersion ? { modelVersion: ref.modelVersion } : {}),
    ...(ref.endpointId ? { endpointId: ref.endpointId } : {}),
    ...(ref.endpointName ? { endpointName: ref.endpointName } : {}),
    ...(ref.endpointVersion ? { endpointVersion: ref.endpointVersion } : {}),
    ...(ref.trainingRunId ? { trainingRunId: ref.trainingRunId } : {}),
    ...(ref.artifactUri ? { artifactUri: ref.artifactUri } : {}),
  };
}

function artifactRefSortKey(ref: BundleArtifactRef): string {
  return [
    ref.kind,
    ref.modelName ?? ref.name ?? '',
    ref.modelVersion ?? ref.version ?? '',
    ref.modelArtifactDigest ?? ref.digest ?? '',
    ref.rid ?? '',
    ref.endpointId ?? '',
  ].join('|');
}

function artifactRefDiffKey(ref: BundleArtifactRef): string {
  if (ref.kind === 'model_artifact') {
    if (ref.modelName && ref.modelVersion) return `model_artifact:${ref.modelName}@${ref.modelVersion}`;
    if (ref.modelName) return `model_artifact:${ref.modelName}`;
  }
  if (ref.name) return `${ref.kind}:${ref.name}`;
  if (ref.rid) return ref.rid;
  return `${ref.kind}:${ref.modelArtifactDigest ?? ref.digest ?? 'unknown'}`;
}

export function extractModelArtifactProvenance(manifest: CandidateBundleManifest): ModelArtifactProvenanceEntry[] {
  const entries = new Map<string, ModelArtifactProvenanceEntry>();
  const provenanceKey = (
    artDigest: string,
    modelName: string | null,
    modelVersion: string | null,
    endpointId: string | null,
    endpointName: string | null,
    endpointVersion: string | null,
  ) => `${artDigest}|${modelName ?? ''}|${modelVersion ?? ''}|${endpointId ?? ''}|${endpointName ?? ''}|${endpointVersion ?? ''}`;

  for (const ref of manifest.artifactRefs ?? []) {
    if (ref.kind !== 'model_artifact') continue;
    const artDigest = (ref.modelArtifactDigest ?? ref.digest)?.toLowerCase();
    if (!artDigest) continue;
    const modelName = ref.modelName ?? ref.name ?? null;
    const modelVersion = ref.modelVersion ?? ref.version ?? null;
    const endpointId = ref.endpointId ?? null;
    const endpointName = ref.endpointName ?? null;
    const endpointVersion = ref.endpointVersion ?? null;
    const key = provenanceKey(artDigest, modelName, modelVersion, endpointId, endpointName, endpointVersion);
    entries.set(key, {
      rid: ref.rid ?? foundryModelArtifactRid(artDigest),
      modelArtifactDigest: artDigest,
      modelName,
      modelVersion,
      endpointId,
      endpointName,
      endpointVersion,
      trainingRunId: ref.trainingRunId ?? null,
      artifactUri: ref.artifactUri ?? null,
    });
  }
  for (const [alias, ext] of Object.entries(manifest.externalArtifacts ?? {})) {
    if (ext.kind !== 'model_artifact') continue;
    const artDigest = (ext.modelArtifactDigest ?? ext.digest).toLowerCase();
    const modelName = ext.modelName ?? alias ?? null;
    const modelVersion = ext.modelVersion ?? ext.version ?? null;
    const key = provenanceKey(artDigest, modelName, modelVersion, null, null, null);
    if (!entries.has(key)) {
      entries.set(key, {
        rid: ext.rid,
        modelArtifactDigest: artDigest,
        modelName,
        modelVersion,
        endpointId: null,
        endpointName: null,
        endpointVersion: null,
        trainingRunId: null,
        artifactUri: null,
      });
    }
  }
  return [...entries.values()].sort((a, b) =>
    `${a.modelName ?? ''}|${a.modelVersion ?? ''}|${a.modelArtifactDigest}`.localeCompare(
      `${b.modelName ?? ''}|${b.modelVersion ?? ''}|${b.modelArtifactDigest}`,
    ),
  );
}

function sanitizeSafeEvolveId(raw: unknown, fallback: string): string {
  if (typeof raw === 'string') {
    const trimmed = raw.trim();
    if (SAFE_EVOLVE_ID_REGEX.test(trimmed)) return trimmed;
    const cleaned = trimmed
      .replace(/[^a-z0-9_.:-]+/gi, '-')
      .replace(/^[^a-z0-9]+/i, '')
      .slice(0, 128);
    if (SAFE_EVOLVE_ID_REGEX.test(cleaned)) return cleaned;
  }
  return fallback;
}

function optionalSafeEvolveId(raw: unknown): string | undefined {
  if (typeof raw !== 'string') return undefined;
  const trimmed = raw.trim();
  if (SAFE_EVOLVE_ID_REGEX.test(trimmed)) return trimmed;
  return undefined;
}

export function buildApolloDeliveryProvenance(
  bundle: CandidateBundleRecord,
  options: {
    baseBundle?: CandidateBundleRecord | null;
    gatePassed?: boolean;
    verifiedPolicies?: string[];
    evaluations?: BundleEvaluationRecord[];
  } = {},
): ApolloDeliveryProvenance {
  const artifactKinds = [...deriveBundleArtifactKinds(bundle)].sort();
  const changeClasses = [...deriveBundleChangeClasses(bundle, options.baseBundle)].sort();
  const modelArtifacts = extractModelArtifactProvenance(bundle.manifest);
  const modelArtifactDigests = [...new Set(modelArtifacts.map(m => m.modelArtifactDigest))].sort();
  const mappedEvaluations = options.evaluations?.map(ev => ({
    policy: ev.policy,
    evaluatorKind: ev.evaluatorKind,
    passed: ev.passed,
    recordedBy: ev.recordedBy,
    recordedAt: ev.recordedAt,
    evalSuiteDigest: ev.evalSuiteDigest,
  }));

  const meta = (((bundle.manifest as unknown as Record<string, unknown>).metadata) ?? {}) as Record<string, unknown>;
  const sortedEvals = [...(options.evaluations ?? [])].sort((a, b) => {
    if (a.passed !== b.passed) return a.passed ? -1 : 1;
    return b.sequence - a.sequence;
  });
  const primaryEval = sortedEvals[0];
  const holdoutEval = sortedEvals.find(ev => /holdout/i.test(ev.policy));

  const proposalId = sanitizeSafeEvolveId(
    meta.proposal_id ?? meta.proposalId ?? bundle.name,
    `bundle-${bundle.bundleDigest.slice(0, 16)}`,
  );
  const evalRunId = sanitizeSafeEvolveId(
    meta.eval_run_id ?? meta.evalRunId ?? primaryEval?.id,
    `eval-${bundle.bundleDigest.slice(0, 16)}`,
  );
  const holdoutEvalRunId = optionalSafeEvolveId(
    meta.holdout_eval_run_id ?? meta.holdoutEvalRunId ?? holdoutEval?.id,
  );
  const agentVersionId = optionalSafeEvolveId(
    meta.agent_version_id ?? meta.agentVersionId ?? bundle.manifest.agentConfigDigest,
  );
  const rawMode = meta.delivery_mode ?? meta.deliveryMode;
  const deliveryMode: 'artifact_backed' | 'behavior_config_only' =
    rawMode === 'behavior_config_only' ? 'behavior_config_only' : 'artifact_backed';

  const evolveProvenance: ApolloEvolveProvenance = apolloEvolveProvenanceSchema.parse({
    candidate_digest: bundle.bundleDigest,
    proposal_id: proposalId,
    eval_run_id: evalRunId,
    delivery_mode: deliveryMode,
    ...(holdoutEvalRunId ? { holdout_eval_run_id: holdoutEvalRunId } : {}),
    ...(agentVersionId ? { agent_version_id: agentVersionId } : {}),
  });

  const bundleProvenance: FoundryBundleProvenance = {
    candidate_digest: bundle.bundleDigest,
    base_bundle_digest: bundle.baseBundleDigest,
    ontology_release: bundle.ontologyRelease,
    model_artifact_digests: modelArtifactDigests,
    model_artifacts: modelArtifacts,
    created_by: bundle.createdBy,
    created_at: bundle.createdAt,
    ...(options.gatePassed !== undefined ? { gate_passed: options.gatePassed } : {}),
    ...(options.verifiedPolicies !== undefined ? { verified_policies: options.verifiedPolicies } : {}),
    ...(mappedEvaluations !== undefined ? { evaluations: mappedEvaluations } : {}),
  };

  return {
    candidate_digest: bundle.bundleDigest,
    bundle_digest: bundle.bundleDigest,
    ontology: bundle.ontology,
    ontology_release: bundle.ontologyRelease,
    projection_fingerprint: bundle.projectionFingerprint,
    state: bundle.state,
    artifact_kinds: artifactKinds,
    change_classes: changeClasses,
    model_artifact_digests: modelArtifactDigests,
    model_artifacts: modelArtifacts,
    ...(options.gatePassed !== undefined ? { gate_passed: options.gatePassed } : {}),
    ...(options.verifiedPolicies !== undefined ? { verified_policies: options.verifiedPolicies } : {}),
    ...(mappedEvaluations !== undefined ? { evaluations: mappedEvaluations } : {}),
    evolve_provenance: evolveProvenance,
    bundle_provenance: bundleProvenance,
  };
}

async function verifyModelArtifactRefsIntegrity(
  db: Database,
  scopeOwner: string,
  ontologyId: string,
  manifest: CandidateBundleManifest,
  client?: Sql,
  access?: Access,
): Promise<void> {
  const modelEntries = extractModelArtifactProvenance(manifest);
  if (modelEntries.length === 0) return;

  for (const entry of modelEntries) {
    if (entry.modelName && entry.modelVersion) {
      const nvParams: unknown[] = [scopeOwner, ontologyId, entry.modelName, entry.modelVersion];
      const nvClassFilter = access ? ` AND ${access.dataClassificationSql(nvParams, 'classification')}` : '';
      const existingByNameVersion = (await db.query<{ artifact_digest: string; classification?: Classification }>(
        `SELECT artifact_digest, classification FROM ${db.schema}.ml_model_artifacts
         WHERE owner=$1 AND ontology=$2 AND model_name=$3 AND model_version=$4${nvClassFilter}
         LIMIT 1`,
        nvParams,
        client,
      )).rows[0];
      if (existingByNameVersion) {
        if (access) {
          access.requireDataClassification(existingByNameVersion.classification ?? internalClassification);
        }
        if (existingByNameVersion.artifact_digest.toLowerCase() !== entry.modelArtifactDigest) {
          throw new Conflict(
            `Candidate bundle model_artifact "${entry.modelName}@${entry.modelVersion}" digest (${entry.modelArtifactDigest.slice(0, 12)}) does not match persisted immutable ModelArtifact (${existingByNameVersion.artifact_digest.slice(0, 12)})`,
          );
        }
      }
    }
    const digestParams: unknown[] = [scopeOwner, ontologyId, entry.modelArtifactDigest];
    const digestClassFilter = access ? ` AND ${access.dataClassificationSql(digestParams, 'classification')}` : '';
    const existingByDigest = (await db.query<{ model_name: string; model_version: string; classification?: Classification }>(
      `SELECT model_name, model_version, classification FROM ${db.schema}.ml_model_artifacts
       WHERE owner=$1 AND ontology=$2 AND artifact_digest=$3${digestClassFilter}`,
      digestParams,
      client,
    )).rows;
    if (existingByDigest.length === 0) {
      throw new NotFound(
        `Candidate bundle model_artifact digest (${entry.modelArtifactDigest.slice(0, 12)}) does not match any persisted immutable ModelArtifact in scope`,
      );
    }
    if (access) {
      for (const row of existingByDigest) {
        access.requireDataClassification(row.classification ?? internalClassification);
      }
    }
    if (entry.modelName || entry.modelVersion) {
      const anyMatch = existingByDigest.some(
        row =>
          (!entry.modelName || row.model_name === entry.modelName)
          && (!entry.modelVersion || row.model_version === entry.modelVersion),
      );
      if (!anyMatch) {
        throw new Conflict(
          `Candidate bundle model_artifact digest ${entry.modelArtifactDigest.slice(0, 12)} does not match persisted modelName/modelVersion`,
        );
      }
    }
  }
}

function deriveBundleArtifactKinds(bundle: CandidateBundleRecord): Set<BundleArtifactKind> {
  const kinds = new Set<BundleArtifactKind>(['ontology_release']);
  if (Object.keys(bundle.manifest.pipelines ?? {}).length > 0) kinds.add('pipeline');
  if (Object.keys(bundle.manifest.componentDigests ?? {}).length > 0) kinds.add('wasm_component');
  if (bundle.manifest.agentConfigDigest) kinds.add('agent_config');
  if (bundle.manifest.solutionConfigDigest) kinds.add('solution_config');
  for (const ext of Object.values(bundle.manifest.externalArtifacts ?? {})) {
    kinds.add(ext.kind);
  }
  for (const ref of bundle.manifest.artifactRefs ?? []) {
    kinds.add(ref.kind);
  }
  return kinds;
}

function deriveBundleChangeClasses(
  bundle: CandidateBundleRecord,
  baseBundle?: CandidateBundleRecord | null,
): Set<BundleChangeClass> {
  const classes = new Set<BundleChangeClass>();
  const currentModels = extractModelArtifactProvenance(bundle.manifest);
  const nonModelArtifactRefs = (m: CandidateBundleManifest) =>
    (m.artifactRefs ?? []).filter(r => r.kind !== 'model_artifact');
  const nonModelExternalArtifacts = (m: CandidateBundleManifest) =>
    Object.fromEntries(
      Object.entries(m.externalArtifacts ?? {}).filter(([, v]) => v.kind !== 'model_artifact'),
    );

  if (baseBundle) {
    if (bundle.manifest.projectionFingerprint !== baseBundle.manifest.projectionFingerprint) {
      classes.add('projection_change');
      classes.add('schema_breaking');
    } else if (bundle.manifest.ontologyRelease !== baseBundle.manifest.ontologyRelease) {
      classes.add('schema_additive');
    }
    if (digest(bundle.manifest.pipelines ?? {}) !== digest(baseBundle.manifest.pipelines ?? {})) {
      classes.add('pipeline_change');
    }
    if (digest(bundle.manifest.componentDigests ?? {}) !== digest(baseBundle.manifest.componentDigests ?? {})) {
      classes.add('function_change');
    }
    if (bundle.manifest.agentConfigDigest !== baseBundle.manifest.agentConfigDigest) {
      classes.add('agent_change');
    }
    if (bundle.manifest.solutionConfigDigest !== baseBundle.manifest.solutionConfigDigest) {
      classes.add('solution_change');
    }
    const baseModels = extractModelArtifactProvenance(baseBundle.manifest);
    if (digest(currentModels) !== digest(baseModels)) {
      classes.add('model_change');
    }
    if (
      digest(nonModelExternalArtifacts(bundle.manifest)) !== digest(nonModelExternalArtifacts(baseBundle.manifest))
      || digest(nonModelArtifactRefs(bundle.manifest)) !== digest(nonModelArtifactRefs(baseBundle.manifest))
    ) {
      classes.add('external_artifact_change');
    }
  } else {
    classes.add('schema_additive');
    if (Object.keys(bundle.manifest.pipelines ?? {}).length > 0) classes.add('pipeline_change');
    if (Object.keys(bundle.manifest.componentDigests ?? {}).length > 0) classes.add('function_change');
    if (bundle.manifest.agentConfigDigest) classes.add('agent_change');
    if (bundle.manifest.solutionConfigDigest) classes.add('solution_change');
    if (currentModels.length > 0) classes.add('model_change');
    if (
      Object.keys(nonModelExternalArtifacts(bundle.manifest)).length > 0
      || nonModelArtifactRefs(bundle.manifest).length > 0
    ) {
      classes.add('external_artifact_change');
    }
  }
  return classes;
}

function policyAppliesToBundle(
  req: RequiredPolicySpec,
  policyConfig: BundleEvaluationPolicyConfig,
  artifactKinds: ReadonlySet<BundleArtifactKind>,
  changeClasses: ReadonlySet<BundleChangeClass>,
): boolean {
  const enforcedKinds = req.enforcedArtifactKinds ?? policyConfig.enforcedArtifactKinds;
  const enforcedClasses = req.enforcedChangeClasses ?? policyConfig.enforcedChangeClasses;
  if (!enforcedKinds?.length && !enforcedClasses?.length) {
    return true;
  }
  const matchesKind = Boolean(enforcedKinds?.some(k => artifactKinds.has(k)));
  const matchesClass = Boolean(enforcedClasses?.some(c => changeClasses.has(c)));
  return matchesKind || matchesClass;
}

function evaluatePolicyStatus(
  req: RequiredPolicySpec,
  latest: BundleEvaluationRecord | undefined,
  bundle: CandidateBundleRecord,
  policyConfig: BundleEvaluationPolicyConfig,
  artifactKinds: ReadonlySet<BundleArtifactKind>,
  changeClasses: ReadonlySet<BundleChangeClass>,
  now: number,
): PolicyGateStatus {
  if (!policyAppliesToBundle(req, policyConfig, artifactKinds, changeClasses)) {
    return 'not_applicable';
  }
  if (!latest || latest.bundleDigest !== bundle.bundleDigest) {
    return 'missing';
  }
  if (req.evaluatorKind && latest.evaluatorKind !== req.evaluatorKind) {
    return 'evaluator_mismatch';
  }
  if (requiresDistinctFromCreator(req, latest.evaluatorKind, policyConfig) && latest.recordedBy === bundle.createdBy) {
    return 'self_signoff_rejected';
  }
  const trustedRules = collectTrustedRules(req, latest.evaluatorKind, policyConfig);
  if (trustedRules.length > 0) {
    const provenance = latest.evaluatorProvenance ?? { principal: latest.recordedBy };
    if (!trustedRules.every(rule => evaluatorMatchesRule(provenance, rule))) {
      return 'untrusted_evaluator';
    }
  }
  if (!latest.passed) {
    return 'failed';
  }
  if (latest.expiresAt && Date.parse(latest.expiresAt) <= now) {
    return 'expired';
  }
  if (req.maxAgeSeconds !== undefined && (now - Date.parse(latest.recordedAt)) > req.maxAgeSeconds * 1000) {
    return 'expired';
  }
  return 'passed';
}

function canonicalManifest(manifest: CandidateBundleManifest): CandidateBundleManifest {
  const sortedPipelines = Object.fromEntries(
    Object.keys(manifest.pipelines).sort().map(k => [k, manifest.pipelines[k]!]),
  );
  const sortedComponents = Object.fromEntries(
    Object.keys(manifest.componentDigests).sort().map(k => [k, manifest.componentDigests[k]!]),
  );
  const externalKeys = manifest.externalArtifacts ? Object.keys(manifest.externalArtifacts).sort() : [];
  const sortedExternal = externalKeys.length > 0
    ? Object.fromEntries(externalKeys.map(k => [k, manifest.externalArtifacts![k]!]))
    : undefined;
  const normalizedRefs = manifest.artifactRefs && manifest.artifactRefs.length > 0
    ? manifest.artifactRefs
        .map(normalizeBundleArtifactRef)
        .sort((a, b) => artifactRefSortKey(a).localeCompare(artifactRefSortKey(b)))
    : undefined;
  return {
    owner: manifest.owner,
    ontology: manifest.ontology,
    ontologyRelease: manifest.ontologyRelease,
    projectionFingerprint: manifest.projectionFingerprint,
    pipelines: sortedPipelines,
    componentDigests: sortedComponents,
    agentConfigDigest: manifest.agentConfigDigest,
    solutionConfigDigest: manifest.solutionConfigDigest,
    ...(sortedExternal ? { externalArtifacts: sortedExternal } : {}),
    ...(normalizedRefs ? { artifactRefs: normalizedRefs } : {}),
  };
}

function mapBundleRow(row: Record<string, unknown>, duplicate = false): CandidateBundleRecord {
  return {
    bundleDigest: String(row.bundle_digest),
    sequence: Number(row.sequence),
    owner: String(row.owner),
    ontology: String(row.ontology),
    name: String(row.name),
    baseBundleDigest: row.base_bundle_digest ? String(row.base_bundle_digest) : null,
    ontologyRelease: String(row.ontology_release),
    projectionFingerprint: String(row.projection_fingerprint),
    manifest: row.manifest as CandidateBundleManifest,
    state: row.state as CandidateBundleRecord['state'],
    createdBy: String(row.created_by),
    createdAt: new Date(String(row.created_at)).toISOString(),
    duplicate,
  };
}

function mapEvalRow(row: Record<string, unknown>): BundleEvaluationRecord {
  const recordedBy = String(row.recorded_by);
  const provenance = row.evaluator_provenance && typeof row.evaluator_provenance === 'object' && Object.keys(row.evaluator_provenance as Record<string, unknown>).length > 0
    ? parseEvaluatorProvenance(row.evaluator_provenance, recordedBy)
    : undefined;
  return {
    id: String(row.id),
    sequence: Number(row.sequence),
    bundleDigest: String(row.bundle_digest),
    owner: String(row.owner),
    ontology: String(row.ontology),
    policy: String(row.policy),
    evaluatorKind: row.evaluator_kind as EvaluatorKind,
    evalSuiteDigest: row.eval_suite_digest ? String(row.eval_suite_digest) : null,
    passed: Boolean(row.passed),
    checks: row.checks as z.output<typeof evaluationCheckSchema>[],
    summary: (row.summary as Record<string, unknown>) ?? {},
    recordedBy,
    ...(provenance ? { evaluatorProvenance: provenance } : {}),
    recordedAt: new Date(String(row.recorded_at)).toISOString(),
    expiresAt: row.expires_at ? new Date(String(row.expires_at)).toISOString() : null,
  };
}

function resolveLinkedPathDetails(
  model: PublishedOntology,
  startType: string,
  path: readonly { link: string; as?: string }[],
): {
  targetType: string | null;
  traversedLinkTypes: string[];
  unresolvedSteps: { sourceType: string | null; stepName: string }[];
} {
  let current: string | null = startType;
  const traversedLinkTypes: string[] = [];
  const unresolvedSteps: { sourceType: string | null; stepName: string }[] = [];
  for (const step of path) {
    if (!current) {
      unresolvedSteps.push({ sourceType: null, stepName: step.link });
      continue;
    }
    try {
      const nav = model.navigation(current, step.link, step.as ?? current);
      traversedLinkTypes.push(nav.link);
      current = nav.target;
    } catch {
      unresolvedSteps.push({ sourceType: current, stepName: step.link });
      current = null;
    }
  }
  return { targetType: current, traversedLinkTypes, unresolvedSteps };
}

function derivedExprTouches(
  expr: DerivedExpression,
  currentType: string,
  model: PublishedOntology,
  typeSet: ReadonlySet<string>,
  propSet: ReadonlySet<string>,
  affectedLinkTypes: ReadonlySet<string>,
  affectedQualifiedLinkNavNames: ReadonlySet<string>,
): boolean {
  switch (expr.op) {
    case 'literal':
      return false;
    case 'property':
    case 'timeseries':
      return propSet.has(`${currentType}.${expr.property}`);
    case 'linked': {
      const { targetType, traversedLinkTypes, unresolvedSteps } = resolveLinkedPathDetails(
        model,
        currentType,
        expr.path,
      );
      if (traversedLinkTypes.some(linkApiName => affectedLinkTypes.has(linkApiName))) {
        return true;
      }
      if (
        unresolvedSteps.some(
          ({ sourceType, stepName }) =>
            affectedLinkTypes.has(stepName)
            || (sourceType !== null && affectedQualifiedLinkNavNames.has(`${sourceType}.${stepName}`)),
        )
      ) {
        return true;
      }
      if (!targetType) return false;
      if (expr.where) {
        for (const field of collectDerivedWhereFields(expr.where)) {
          if (propSet.has(`${targetType}.${field.split('.')[0]!}`)) return true;
        }
      }
      return expr.property ? propSet.has(`${targetType}.${expr.property}`) : typeSet.has(targetType);
    }
    case 'coalesce':
      return (
        derivedExprTouches(expr.value, currentType, model, typeSet, propSet, affectedLinkTypes, affectedQualifiedLinkNavNames)
        || derivedExprTouches(expr.fallback, currentType, model, typeSet, propSet, affectedLinkTypes, affectedQualifiedLinkNavNames)
      );
    case 'case':
      return (
        expr.branches.some(
          b =>
            derivedExprTouches(b.when, currentType, model, typeSet, propSet, affectedLinkTypes, affectedQualifiedLinkNavNames)
            || derivedExprTouches(b.then, currentType, model, typeSet, propSet, affectedLinkTypes, affectedQualifiedLinkNavNames),
        )
        || derivedExprTouches(expr.else, currentType, model, typeSet, propSet, affectedLinkTypes, affectedQualifiedLinkNavNames)
      );
    case 'compare':
    case 'add':
    case 'subtract':
    case 'multiply':
    case 'divide':
      return (
        derivedExprTouches(expr.left, currentType, model, typeSet, propSet, affectedLinkTypes, affectedQualifiedLinkNavNames)
        || derivedExprTouches(expr.right, currentType, model, typeSet, propSet, affectedLinkTypes, affectedQualifiedLinkNavNames)
      );
  }
}

function sqlReferencesIdentifier(sql: string, identifier: string): boolean {
  if (!identifier) return false;
  const escaped = identifier.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  return new RegExp(`(?<![A-Za-z0-9_])${escaped}(?![A-Za-z0-9_])`, 'i').test(sql);
}

function objectSetExprTouches(
  expr: unknown,
  typeSet: ReadonlySet<string>,
  propSet: ReadonlySet<string>,
  ifaceSet: ReadonlySet<string>,
  linkTypeSet: ReadonlySet<string>,
  linkNavNames: ReadonlySet<string>,
  processSet: ReadonlySet<string>,
  affectedSetIds: ReadonlySet<string>,
  depth = 0,
): boolean {
  if (depth > 32 || !expr || typeof expr !== 'object') return false;
  const node = expr as Record<string, unknown>;
  switch (node.op) {
    case 'query': {
      const q = (node.query ?? {}) as Record<string, unknown>;
      const qType = typeof q.type === 'string' ? q.type : null;
      if (qType && (typeSet.has(qType) || ifaceSet.has(qType))) return true;
      if (qType && q.where && typeof q.where === 'object') {
        for (const propName of Object.keys(q.where as Record<string, unknown>)) {
          if (propSet.has(`${qType}.${propName}`)) return true;
        }
      }
      return false;
    }
    case 'refs': {
      const refs = Array.isArray(node.objects) ? node.objects : [];
      return refs.some(
        r => r && typeof r === 'object' && typeof (r as Record<string, unknown>).type === 'string'
          && typeSet.has((r as Record<string, unknown>).type as string),
      );
    }
    case 'traverse': {
      const path = Array.isArray(node.path) ? node.path : [];
      for (const step of path) {
        if (!step || typeof step !== 'object') continue;
        const s = step as Record<string, unknown>;
        if (typeof s.link === 'string' && (linkTypeSet.has(s.link) || linkNavNames.has(s.link))) {
          return true;
        }
        if (typeof s.as === 'string' && (typeSet.has(s.as) || ifaceSet.has(s.as))) {
          return true;
        }
      }
      return objectSetExprTouches(
        node.set,
        typeSet,
        propSet,
        ifaceSet,
        linkTypeSet,
        linkNavNames,
        processSet,
        affectedSetIds,
        depth + 1,
      );
    }
    case 'union':
    case 'intersection': {
      const sets = Array.isArray(node.sets) ? node.sets : [];
      return sets.some(child =>
        objectSetExprTouches(
          child,
          typeSet,
          propSet,
          ifaceSet,
          linkTypeSet,
          linkNavNames,
          processSet,
          affectedSetIds,
          depth + 1,
        ),
      );
    }
    case 'difference':
      return (
        objectSetExprTouches(
          node.left,
          typeSet,
          propSet,
          ifaceSet,
          linkTypeSet,
          linkNavNames,
          processSet,
          affectedSetIds,
          depth + 1,
        )
        || objectSetExprTouches(
          node.right,
          typeSet,
          propSet,
          ifaceSet,
          linkTypeSet,
          linkNavNames,
          processSet,
          affectedSetIds,
          depth + 1,
        )
      );
    case 'saved':
      return typeof node.id === 'string' && affectedSetIds.has(node.id);
    case 'machinery': {
      const analysis = (node.analysis ?? {}) as Record<string, unknown>;
      return typeof analysis.process === 'string' && processSet.has(analysis.process);
    }
    case 'sharedProperty': {
      const types = Array.isArray(node.types) ? node.types : [];
      if (types.some(t => typeof t === 'string' && typeSet.has(t))) return true;
      const sp = typeof node.sharedProperty === 'string' ? node.sharedProperty : null;
      if (sp) {
        for (const key of propSet) {
          if (key.endsWith(`.${sp}`)) return true;
        }
      }
      return false;
    }
    default:
      return false;
  }
}

function workflowBodyTouches(
  wfBody: unknown,
  typeSet: ReadonlySet<string>,
  ifaceSet: ReadonlySet<string>,
  actionSet: ReadonlySet<string>,
): boolean {
  if (!wfBody || typeof wfBody !== 'object') return false;
  const wf = wfBody as Record<string, unknown>;
  if (Array.isArray(wf.steps)) {
    for (const s of wf.steps) {
      if (s && typeof s === 'object' && typeof (s as Record<string, unknown>).action === 'string') {
        if (actionSet.has((s as Record<string, unknown>).action as string)) return true;
      }
    }
  }
  if (wf.proposal && typeof wf.proposal === 'object') {
    const prop = wf.proposal as Record<string, unknown>;
    if (Array.isArray(prop.actions) && prop.actions.some(a => typeof a === 'string' && actionSet.has(a))) return true;
    if (Array.isArray(prop.objects) && prop.objects.some(o => typeof o === 'string' && typeSet.has(o))) return true;
    if (Array.isArray(prop.interfaces) && prop.interfaces.some(i => typeof i === 'string' && ifaceSet.has(i))) return true;
  }
  return false;
}

async function automationRuleTouches(
  db: Database,
  scopeOwner: string,
  ontology: string,
  body: unknown,
  typeSet: ReadonlySet<string>,
  ifaceSet: ReadonlySet<string>,
  actionSet: ReadonlySet<string>,
  linkTypeSet: ReadonlySet<string>,
  objectSetIdSet: ReadonlySet<string>,
  workflowCache: Map<string, unknown>,
  client?: Sql,
): Promise<boolean> {
  if (!body || typeof body !== 'object') return false;
  const obj = body as Record<string, unknown>;
  const checkTypeName = (val: unknown) => typeof val === 'string' && (typeSet.has(val) || ifaceSet.has(val));
  const checkActionName = (val: unknown) => typeof val === 'string' && actionSet.has(val);
  const checkLinkName = (val: unknown) => typeof val === 'string' && linkTypeSet.has(val);
  const checkObjectSetId = (val: unknown) => typeof val === 'string' && objectSetIdSet.has(val);

  if (checkTypeName(obj.objectType) || checkTypeName(obj.type) || checkLinkName(obj.linkType) || checkObjectSetId(obj.objectSetId)) return true;

  if (obj.query && typeof obj.query === 'object') {
    const q = obj.query as Record<string, unknown>;
    if (checkTypeName(q.type) || checkTypeName(q.objectType)) return true;
  }
  if (obj.process && typeof obj.process === 'object') {
    const p = obj.process as Record<string, unknown>;
    if (checkTypeName(p.type)) return true;
  }
  if (obj.machineryReview && typeof obj.machineryReview === 'object') {
    const mr = obj.machineryReview as Record<string, unknown>;
    if (checkTypeName(mr.process) || checkTypeName(mr.type)) return true;
  }
  if (obj.effect && typeof obj.effect === 'object') {
    const eff = obj.effect as Record<string, unknown>;
    if (checkActionName(eff.action)) return true;
    if (Array.isArray(eff.steps)) {
      for (const s of eff.steps) {
        if (s && typeof s === 'object' && checkActionName((s as Record<string, unknown>).action)) return true;
      }
    }
  }
  if (typeof obj.workflow === 'string') {
    let wfBody = workflowCache.get(obj.workflow);
    if (!workflowCache.has(obj.workflow)) {
      const record = await readWorkflowRecord(
        db,
        { id: obj.workflow, owner: scopeOwner, ontology },
        client,
      );
      wfBody = record?.body ?? null;
      workflowCache.set(obj.workflow, wfBody);
    }
    if (workflowBodyTouches(wfBody, typeSet, ifaceSet, actionSet)) return true;
  } else if (obj.workflow && typeof obj.workflow === 'object') {
    if (workflowBodyTouches(obj.workflow, typeSet, ifaceSet, actionSet)) return true;
  }
  return false;
}

export interface RequiredComponentBinding {
  kind: 'overlay' | 'function';
  product: string;
  packageDigest: string;
  overlayDigest?: string;
  wasmSha256?: string;
  functionNames?: readonly string[];
}

export interface RequireBundleEvaluationOptions {
  expectedBundleDigest?: string;
  requiredComponent?: RequiredComponentBinding;
  owner?: string;
  additionalRequiredPolicies?: readonly (string | RequiredPolicySpec)[];
}

/**
 * Synchronous O(1) activation gate invoked inside `requireReleaseEvaluation()` during `Metadata.activate()`
 * and inside `ComponentPackageApplier.activatePreparedComponent()` (including when `prepared.unchanged === true`).
 * Verifies that when `bundle_evaluation_policy` is configured for an Ontology (or `expectedBundleDigest` is pinned),
 * the matched non-superseded Candidate Bundle bound to `(ontology, model.release, projectionFingerprint)` has intact
 * manifest/component/pipeline/overlay digests and a latest passing, non-expired attestation matching each required
 * policy's trusted evaluatorKind. Fails closed on the latest bundle so an unevaluated newer bundle cannot silently
 * fall back to an older approved bundle.
 */
export async function requireBundleEvaluation(
  db: Database,
  client: Sql,
  model: PublishedOntology,
  projectionFingerprint: string,
  expectedBundleDigestOrOptions?: string | RequireBundleEvaluationOptions,
): Promise<CandidateBundleRecord | undefined> {
  const expectedBundleDigest = typeof expectedBundleDigestOrOptions === 'string'
    ? expectedBundleDigestOrOptions
    : expectedBundleDigestOrOptions?.expectedBundleDigest;
  const requiredComponent = typeof expectedBundleDigestOrOptions === 'object' && expectedBundleDigestOrOptions !== null
    ? expectedBundleDigestOrOptions.requiredComponent
    : undefined;
  const explicitOwner = typeof expectedBundleDigestOrOptions === 'object' && expectedBundleDigestOrOptions !== null
    ? expectedBundleDigestOrOptions.owner
    : undefined;
  const additionalRequiredPolicies = typeof expectedBundleDigestOrOptions === 'object' && expectedBundleDigestOrOptions !== null
    ? expectedBundleDigestOrOptions.additionalRequiredPolicies
    : undefined;

  const { rows: [policyRow] } = await db.query<{ required_policies: unknown; policy_config?: unknown }>(
    `SELECT required_policies, policy_config FROM ${db.schema}.bundle_evaluation_policy WHERE ontology=$1`,
    [model.document.id],
    client,
  );
  const configuredPolicies = normalizeRequiredPolicies(policyRow?.required_policies);
  const policyConfig = normalizePolicyConfig(policyRow?.policy_config);
  const requiredPolicies = additionalRequiredPolicies?.length
    ? mergeBundlePolicies(configuredPolicies, normalizeRequiredPolicies(additionalRequiredPolicies), policyConfig)
    : configuredPolicies;
  if (requiredPolicies.length === 0 && !expectedBundleDigest) {
    return undefined;
  }

  let bRow: Record<string, unknown> | undefined;
  if (expectedBundleDigest) {
    const params: unknown[] = [model.document.id, model.release, projectionFingerprint, expectedBundleDigest];
    const ownerClause = explicitOwner ? ` AND owner=$${params.push(explicitOwner)}` : '';
    bRow = (await db.query<Record<string, unknown>>(
      `SELECT * FROM ${db.schema}.candidate_bundles
       WHERE ontology=$1 AND ontology_release=$2 AND projection_fingerprint=$3 AND bundle_digest=$4 AND state <> 'superseded'${ownerClause}
       LIMIT 1`,
      params,
      client,
    )).rows[0];
  } else if (explicitOwner) {
    bRow = (await db.query<Record<string, unknown>>(
      `SELECT * FROM ${db.schema}.candidate_bundles
       WHERE ontology=$1 AND ontology_release=$2 AND projection_fingerprint=$3 AND owner=$4 AND state <> 'superseded'
       ORDER BY sequence DESC
       LIMIT 1`,
      [model.document.id, model.release, projectionFingerprint, explicitOwner],
      client,
    )).rows[0];
  } else {
    const sessionActor = (await db.query<{ actor: string | null }>(
      `SELECT NULLIF(pg_catalog.current_setting('eigos.owner', true), '') AS actor`,
      [],
      client,
    )).rows[0]?.actor ?? null;
    if (sessionActor) {
      bRow = (await db.query<Record<string, unknown>>(
        `SELECT * FROM ${db.schema}.candidate_bundles
         WHERE ontology=$1 AND ontology_release=$2 AND projection_fingerprint=$3 AND state <> 'superseded'
           AND (
             owner=$4
             OR owner IN (
               SELECT 'org:' || o.id
               FROM ${db.schema}.organizations o
               JOIN ${db.schema}.organization_members m ON m.organization_id = o.id
               WHERE m.member_owner=$4 AND o.status='active'
             )
           )
         ORDER BY (CASE WHEN owner=$4 THEN 0 ELSE 1 END) ASC, sequence DESC
         LIMIT 1`,
        [model.document.id, model.release, projectionFingerprint, sessionActor],
        client,
      )).rows[0];
    } else {
      const { rows } = await db.query<Record<string, unknown>>(
        `SELECT * FROM ${db.schema}.candidate_bundles
         WHERE ontology=$1 AND ontology_release=$2 AND projection_fingerprint=$3 AND state <> 'superseded'
         ORDER BY sequence DESC`,
        [model.document.id, model.release, projectionFingerprint],
        client,
      );
      const owners = new Set(rows.map(r => String(r.owner)));
      if (owners.size > 1) {
        throw new Conflict(
          `Bundle evaluation gate blocked activation: multiple owners have candidate bundles for release ${model.release}; specify expectedBundleDigest or owner`,
        );
      }
      bRow = rows[0];
    }
  }
  if (!bRow) {
    throw new Conflict(
      expectedBundleDigest
        ? `Bundle evaluation gate blocked activation: expected active candidate bundle ${expectedBundleDigest.slice(0, 12)} not found for release ${model.release} and projection ${projectionFingerprint}`
        : `Bundle evaluation gate blocked activation: no active candidate bundle registered for release ${model.release} and projection ${projectionFingerprint}`,
    );
  }

  const bundle = mapBundleRow(bRow);
  if (digest(canonicalManifest(bundle.manifest)) !== bundle.bundleDigest) {
    throw new Conflict(
      `Bundle evaluation gate blocked activation: bundle ${bundle.bundleDigest.slice(0, 12)} manifest digest integrity mismatch`,
    );
  }

  // Ensure bundle covers every Wasm component Function in the resolved candidate model with exact SHA-256
  for (const fn of model.resolvedDocument.functionTypes) {
    if (fn.implementation?.kind === 'component') {
      if (bundle.manifest.componentDigests[fn.apiName] !== fn.implementation.sha256) {
        throw new Conflict(
          `Bundle evaluation gate blocked activation: bundle ${bundle.bundleDigest.slice(0, 12)} component digest mismatch for ${fn.apiName}`,
        );
      }
    }
  }

  if (requiredComponent?.kind === 'overlay') {
    const matchesSolutionConfig =
      Boolean(requiredComponent.overlayDigest)
      && bundle.manifest.solutionConfigDigest === requiredComponent.overlayDigest;
    const matchesExternalOverlay = Object.values(bundle.manifest.externalArtifacts ?? {}).some(
      artifact =>
        artifact.kind === 'solution_overlay'
        && (artifact.digest === requiredComponent.packageDigest
          || (Boolean(requiredComponent.overlayDigest) && artifact.digest === requiredComponent.overlayDigest)),
    );
    if (!matchesSolutionConfig && !matchesExternalOverlay) {
      throw new Conflict(
        `Bundle evaluation gate blocked activation: candidate bundle ${bundle.bundleDigest.slice(0, 12)} does not cover overlay "${requiredComponent.product}" (${requiredComponent.packageDigest.slice(0, 12)})`,
      );
    }
  } else if (requiredComponent?.kind === 'function' && requiredComponent.wasmSha256) {
    for (const fnName of requiredComponent.functionNames ?? []) {
      if (bundle.manifest.componentDigests[fnName] !== requiredComponent.wasmSha256) {
        throw new Conflict(
          `Bundle evaluation gate blocked activation: bundle ${bundle.bundleDigest.slice(0, 12)} component digest mismatch for ${fnName}`,
        );
      }
    }
  }

  // Ensure every referenced pipeline still matches its immutable version & definitionDigest
  for (const [alias, pRef] of Object.entries(bundle.manifest.pipelines)) {
    const { rows: [pRow] } = await db.query<{ version: string; definition_digest: string }>(
      `SELECT version, definition_digest FROM ${db.schema}.pipeline_definitions
       WHERE id=$1 AND owner=$2 AND ontology=$3`,
      [pRef.pipelineId, bundle.owner, model.document.id],
      client,
    );
    if (!pRow || pRow.version !== pRef.version || pRow.definition_digest !== pRef.definitionDigest) {
      throw new Conflict(
        `Bundle evaluation gate blocked activation: bundle ${bundle.bundleDigest.slice(0, 12)} pipeline mismatch for ${alias}`,
      );
    }
  }

  // Ensure any immutable model_artifact references match persisted ml_model_artifacts (fail closed on digest mismatch)
  await verifyModelArtifactRefsIntegrity(db, bundle.owner, model.document.id, bundle.manifest, client);

  // Load base bundle (when referenced) to evaluate change-class enforcement scope
  let baseBundle: CandidateBundleRecord | null = null;
  if (bundle.baseBundleDigest) {
    const { rows: [baseRow] } = await db.query<Record<string, unknown>>(
      `SELECT * FROM ${db.schema}.candidate_bundles WHERE bundle_digest=$1 AND owner=$2 AND ontology=$3`,
      [bundle.baseBundleDigest, bundle.owner, model.document.id],
      client,
    );
    if (baseRow) baseBundle = mapBundleRow(baseRow);
  }
  const artifactKinds = deriveBundleArtifactKinds(bundle);
  const changeClasses = deriveBundleChangeClasses(bundle, baseBundle);

  // Fetch latest evaluation attestation per policy for this exact bundle_digest & owner
  const { rows: evalRows } = await db.query<Record<string, unknown>>(
    `SELECT DISTINCT ON (policy) *
     FROM ${db.schema}.candidate_bundle_evaluations
     WHERE bundle_digest=$1 AND owner=$2
     ORDER BY policy, sequence DESC`,
    [bundle.bundleDigest, bundle.owner],
    client,
  );
  const latestByPolicy = new Map(evalRows.map(r => [String(r.policy), mapEvalRow(r)]));
  const now = Date.now();
  const missingOrFailed: string[] = [];
  const verifiedPolicyNames: string[] = [];
  for (const req of requiredPolicies) {
    const status = evaluatePolicyStatus(
      req,
      latestByPolicy.get(req.policy),
      bundle,
      policyConfig,
      artifactKinds,
      changeClasses,
      now,
    );
    if (status === 'passed') {
      verifiedPolicyNames.push(req.policy);
    } else if (status !== 'not_applicable') {
      missingOrFailed.push(`${req.policy}:${status}`);
    }
  }
  if (missingOrFailed.length > 0) {
    throw new Conflict(
      `Bundle evaluation gate blocked activation: bundle ${bundle.bundleDigest.slice(0, 12)} failed policies [${missingOrFailed.join(', ')}]`,
    );
  }

  await db.query(
    `INSERT INTO ${db.schema}.bundle_activation_receipts (release, bundle_digest, projection_fingerprint, verified_policies)
     VALUES ($1,$2,$3,$4)
     ON CONFLICT (release) DO UPDATE SET
       bundle_digest = excluded.bundle_digest,
       projection_fingerprint = excluded.projection_fingerprint,
       verified_policies = excluded.verified_policies,
       activated_at = clock_timestamp()`,
    [model.release, bundle.bundleDigest, projectionFingerprint, JSON.stringify(verifiedPolicyNames)],
    client,
  );
  return bundle;
}

async function evaluateCandidateBundleGateInternal(
  db: Database,
  bundle: CandidateBundleRecord,
  requiredPolicies: readonly RequiredPolicySpec[],
  policyConfig: BundleEvaluationPolicyConfig,
  client?: Sql,
  options: {
    extraArtifactKinds?: readonly BundleArtifactKind[];
    extraChangeClasses?: readonly BundleChangeClass[];
  } = {},
): Promise<{
  passed: boolean;
  policies: {
    policy: string;
    status: PolicyGateStatus;
    evaluation?: BundleEvaluationRecord;
  }[];
  artifactKinds: BundleArtifactKind[];
  changeClasses: BundleChangeClass[];
  baseBundle: CandidateBundleRecord | null;
  latestEvaluations: BundleEvaluationRecord[];
}> {
  let baseBundle: CandidateBundleRecord | null = null;
  if (bundle.baseBundleDigest) {
    const { rows: [baseRow] } = await db.query<Record<string, unknown>>(
      `SELECT * FROM ${db.schema}.candidate_bundles
       WHERE bundle_digest=$1 AND owner=$2 AND ontology=$3`,
      [bundle.baseBundleDigest, bundle.owner, bundle.ontology],
      client,
    );
    if (baseRow) baseBundle = mapBundleRow(baseRow, false);
  }
  const artifactKinds = deriveBundleArtifactKinds(bundle);
  for (const kind of options.extraArtifactKinds ?? []) artifactKinds.add(kind);
  const changeClasses = deriveBundleChangeClasses(bundle, baseBundle);
  for (const cls of options.extraChangeClasses ?? []) changeClasses.add(cls);

  const { rows } = await db.query<Record<string, unknown>>(
    `SELECT DISTINCT ON (policy) *
     FROM ${db.schema}.candidate_bundle_evaluations
     WHERE bundle_digest=$1 AND owner=$2
     ORDER BY policy, sequence DESC`,
    [bundle.bundleDigest, bundle.owner],
    client,
  );
  const latestEvaluations = rows.map(mapEvalRow);
  const latestByPolicy = new Map(latestEvaluations.map(ev => [ev.policy, ev]));
  const now = Date.now();
  const policies = requiredPolicies.map(req => {
    const latest = latestByPolicy.get(req.policy);
    const status = evaluatePolicyStatus(req, latest, bundle, policyConfig, artifactKinds, changeClasses, now);
    return latest && status !== 'not_applicable' && status !== 'missing'
      ? { policy: req.policy, status, evaluation: latest }
      : { policy: req.policy, status };
  });
  return {
    passed: policies.every(p => p.status === 'passed' || p.status === 'not_applicable'),
    policies,
    artifactKinds: [...artifactKinds].sort(),
    changeClasses: [...changeClasses].sort(),
    baseBundle,
    latestEvaluations,
  };
}

export interface RequireModelBundleEvaluationTarget {
  bundleDigest?: string | null;
  artifact: {
    artifactDigest: string;
    modelName?: string | null;
    modelVersion?: string | null;
  };
  endpoint: {
    id: string;
    name: string;
    version?: string | null;
  };
  /**
   * When true (used for explicit rollback with an optional bundleDigest), verifies bundle existence,
   * non-superseded state, manifest integrity, and artifact/endpoint provenance coverage without
   * requiring fresh re-approval of evaluation policies.
   */
  allowUnapprovedRollback?: boolean;
}

/**
 * Synchronous governance gate invoked before and inside EndpointModelBinding transitions (`bind` | `promote`).
 *
 * Enforces `bundle_evaluation_policy` whenever any required policy targets `model_artifact` or `model_change`
 * (or whenever `bundleDigest` is explicitly supplied), verifying bundle existence, non-superseded state,
 * canonical manifest digest integrity, persisted immutable ModelArtifact reference integrity, artifact/endpoint
 * coverage, four-eyes `requireDistinctFromCreator`, `trustedEvaluators`, and attestation freshness.
 */
export async function requireModelBundleEvaluation(
  db: Database,
  tx: Sql,
  access: Access,
  model: PublishedOntology,
  target: RequireModelBundleEvaluationTarget,
): Promise<CandidateBundleRecord | undefined> {
  const scopeOwner = access.principal.owner;
  const normalizedBundleDigest = target.bundleDigest ? target.bundleDigest.toLowerCase() : null;

  const verifyBundleIntegrityAndCoverage = async (bundleDigest: string): Promise<CandidateBundleRecord> => {
    const { rows: [bRow] } = await db.query<Record<string, unknown>>(
      `SELECT * FROM ${db.schema}.candidate_bundles
       WHERE bundle_digest=$1 AND owner=$2 AND ontology=$3`,
      [bundleDigest, scopeOwner, model.document.id],
      tx,
    );
    if (!bRow) {
      throw new NotFound(`Candidate bundle (${bundleDigest}) not found`);
    }
    const bundle = mapBundleRow(bRow, false);
    if (bundle.state === 'superseded') {
      throw new Conflict(
        `Cannot bind endpoint model to superseded candidate bundle (${bundleDigest.slice(0, 12)})`,
      );
    }
    if (digest(canonicalManifest(bundle.manifest)) !== bundle.bundleDigest) {
      throw new Conflict(
        `Model bundle evaluation gate blocked endpoint binding: bundle ${bundle.bundleDigest.slice(0, 12)} manifest digest integrity mismatch`,
      );
    }
    await verifyModelArtifactRefsIntegrity(db, scopeOwner, model.document.id, bundle.manifest, tx, access);

    const targetArtifactDigest = target.artifact.artifactDigest.toLowerCase();
    const modelEntries = extractModelArtifactProvenance(bundle.manifest);
    const matchingDigestEntries = modelEntries.filter(entry => entry.modelArtifactDigest === targetArtifactDigest);
    if (matchingDigestEntries.length === 0) {
      throw new Conflict(
        `Model bundle evaluation gate blocked endpoint binding: candidate bundle ${bundle.bundleDigest.slice(0, 12)} does not reference ModelArtifact digest ${targetArtifactDigest.slice(0, 12)}`,
      );
    }
    const matchingPin = matchingDigestEntries.find(entry => {
      if (entry.endpointId && entry.endpointId !== target.endpoint.id) return false;
      if (entry.endpointName && entry.endpointName !== target.endpoint.name) return false;
      if (entry.endpointVersion && target.endpoint.version && entry.endpointVersion !== target.endpoint.version) return false;
      if (entry.modelName && target.artifact.modelName && entry.modelName !== target.artifact.modelName) return false;
      if (entry.modelVersion && target.artifact.modelVersion && entry.modelVersion !== target.artifact.modelVersion) return false;
      return true;
    });
    if (!matchingPin) {
      throw new Conflict(
        `Model bundle evaluation gate blocked endpoint binding: candidate bundle ${bundle.bundleDigest.slice(0, 12)} pins ModelArtifact ${targetArtifactDigest.slice(0, 12)} to a different endpoint or model identity than "${target.endpoint.name}"`,
      );
    }
    return bundle;
  };

  if (target.allowUnapprovedRollback) {
    if (!normalizedBundleDigest) return undefined;
    return verifyBundleIntegrityAndCoverage(normalizedBundleDigest);
  }

  const { rows: [policyRow] } = await db.query<{ required_policies: unknown; policy_config?: unknown }>(
    `SELECT required_policies, policy_config FROM ${db.schema}.bundle_evaluation_policy WHERE ontology=$1`,
    [model.document.id],
    tx,
  );
  let requiredPolicies = normalizeRequiredPolicies(policyRow?.required_policies);
  const policyConfig = normalizePolicyConfig(policyRow?.policy_config);

  if (normalizedBundleDigest) {
    const { rows: [pending] } = await db.query<{ policies?: unknown }>(
      `SELECT details->'requiredPolicies' AS policies FROM ${db.schema}.solution_installations
       WHERE owner=$1 AND ontology=$2 AND bundle_digest=$3 AND state='upgrade_prepared'
       ORDER BY sequence DESC LIMIT 1`,
      [scopeOwner, model.document.id, normalizedBundleDigest],
      tx,
    );
    if (pending?.policies) {
      requiredPolicies = mergeBundlePolicies(requiredPolicies, normalizeRequiredPolicies(pending.policies), policyConfig);
    }
  }

  const modelKinds = new Set<BundleArtifactKind>(['model_artifact']);
  const modelClasses = new Set<BundleChangeClass>(['model_change']);
  const modelPolicyApplies = requiredPolicies.some(req =>
    policyAppliesToBundle(req, policyConfig, modelKinds, modelClasses),
  );

  if (!modelPolicyApplies && !normalizedBundleDigest) {
    return undefined;
  }
  if (!normalizedBundleDigest) {
    throw new Conflict(
      `Model bundle evaluation gate blocked endpoint binding: ontology "${model.document.id}" requires an approved CandidateBundle bundleDigest for model_artifact/model_change transitions`,
    );
  }

  const bundle = await verifyBundleIntegrityAndCoverage(normalizedBundleDigest);
  const gate = await evaluateCandidateBundleGateInternal(
    db,
    bundle,
    requiredPolicies,
    policyConfig,
    tx,
    {
      extraArtifactKinds: ['model_artifact'],
      extraChangeClasses: ['model_change'],
    },
  );
  if (!gate.passed) {
    const failedSummary = gate.policies
      .filter(p => p.status !== 'passed' && p.status !== 'not_applicable')
      .map(p => `${p.policy}:${p.status}`);
    throw new Conflict(
      `Model bundle evaluation gate blocked endpoint binding: bundle ${bundle.bundleDigest.slice(0, 12)} failed policies [${failedSummary.join(', ')}]`,
    );
  }
  return bundle;
}

export class CandidateBundles {
  private readonly pipelines?: Pipelines;

  constructor(private readonly db: Database, pipelineOptions?: PipelinesOptions) {
    this.pipelines = pipelineOptions ? new Pipelines(db, pipelineOptions) : undefined;
  }

  async setPolicy(access: Access, model: PublishedOntology, raw: unknown, client?: Sql): Promise<{
    ontology: string;
    requiredPolicies: RequiredPolicySpec[];
    trustedEvaluators?: TrustedEvaluatorsByKind;
    requireDistinctFromCreator?: boolean;
    enforcedArtifactKinds?: BundleArtifactKind[];
    enforcedChangeClasses?: BundleChangeClass[];
  }> {
    const input = setBundlePolicySchema.parse(raw);
    access.require(model.document.id, 'manage_definition', model.document.id);
    const seen = new Set<string>();
    const normalized: RequiredPolicySpec[] = [];
    for (const req of input.requiredPolicies) {
      if (seen.has(req.policy)) {
        throw new InvalidInput(`Duplicate policy name "${req.policy}" in requiredPolicies`);
      }
      seen.add(req.policy);
      const trustedRule = normalizeTrustedEvaluatorRule(req.trustedEvaluators);
      normalized.push({
        policy: req.policy,
        ...(req.evaluatorKind ? { evaluatorKind: req.evaluatorKind } : {}),
        ...(trustedRule ? { trustedEvaluators: trustedRule } : {}),
        ...(req.requireDistinctFromCreator !== undefined ? { requireDistinctFromCreator: req.requireDistinctFromCreator } : {}),
        ...(req.maxAgeSeconds !== undefined ? { maxAgeSeconds: req.maxAgeSeconds } : {}),
        ...(req.enforcedArtifactKinds?.length ? { enforcedArtifactKinds: [...new Set(req.enforcedArtifactKinds)] } : {}),
        ...(req.enforcedChangeClasses?.length ? { enforcedChangeClasses: [...new Set(req.enforcedChangeClasses)] } : {}),
      });
    }
    const policyConfig = normalizePolicyConfig({
      trustedEvaluators: input.trustedEvaluators,
      requireDistinctFromCreator: input.requireDistinctFromCreator,
      enforcedArtifactKinds: input.enforcedArtifactKinds,
      enforcedChangeClasses: input.enforcedChangeClasses,
    });
    await this.db.query(
      `INSERT INTO ${this.db.schema}.bundle_evaluation_policy (ontology, required_policies, policy_config, updated_by, updated_at)
       VALUES ($1,$2,$3,$4,now())
       ON CONFLICT (ontology) DO UPDATE SET
         required_policies = excluded.required_policies,
         policy_config = excluded.policy_config,
         updated_by = excluded.updated_by,
         updated_at = now()`,
      [model.document.id, JSON.stringify(normalized), JSON.stringify(policyConfig), access.actorOwner],
      client,
    );
    return {
      ontology: model.document.id,
      requiredPolicies: normalized,
      ...(policyConfig.trustedEvaluators ? { trustedEvaluators: policyConfig.trustedEvaluators } : {}),
      ...(policyConfig.requireDistinctFromCreator !== undefined
        ? { requireDistinctFromCreator: policyConfig.requireDistinctFromCreator }
        : {}),
      ...(policyConfig.enforcedArtifactKinds ? { enforcedArtifactKinds: policyConfig.enforcedArtifactKinds } : {}),
      ...(policyConfig.enforcedChangeClasses ? { enforcedChangeClasses: policyConfig.enforcedChangeClasses } : {}),
    };
  }

  async getPolicy(access: Access, model: PublishedOntology, client?: Sql): Promise<RequiredPolicySpec[]> {
    const full = await this.getFullPolicy(access, model, client);
    return full.requiredPolicies;
  }

  async getFullPolicy(access: Access, model: PublishedOntology, client?: Sql): Promise<{
    ontology: string;
    requiredPolicies: RequiredPolicySpec[];
    trustedEvaluators?: TrustedEvaluatorsByKind;
    requireDistinctFromCreator?: boolean;
    enforcedArtifactKinds?: BundleArtifactKind[];
    enforcedChangeClasses?: BundleChangeClass[];
  }> {
    access.require(model.document.id, 'view_definition', model.document.id);
    const { rows: [row] } = await this.db.query<{ required_policies: unknown; policy_config?: unknown }>(
      `SELECT required_policies, policy_config FROM ${this.db.schema}.bundle_evaluation_policy WHERE ontology=$1`,
      [model.document.id],
      client,
    );
    const requiredPolicies = normalizeRequiredPolicies(row?.required_policies);
    const policyConfig = normalizePolicyConfig(row?.policy_config);
    return {
      ontology: model.document.id,
      requiredPolicies,
      ...(policyConfig.trustedEvaluators ? { trustedEvaluators: policyConfig.trustedEvaluators } : {}),
      ...(policyConfig.requireDistinctFromCreator !== undefined
        ? { requireDistinctFromCreator: policyConfig.requireDistinctFromCreator }
        : {}),
      ...(policyConfig.enforcedArtifactKinds ? { enforcedArtifactKinds: policyConfig.enforcedArtifactKinds } : {}),
      ...(policyConfig.enforcedChangeClasses ? { enforcedChangeClasses: policyConfig.enforcedChangeClasses } : {}),
    };
  }

  private async candidatePoliciesWithConfig(access: Access, model: PublishedOntology, bundleDigest: string, client?: Sql): Promise<{
    requiredPolicies: RequiredPolicySpec[];
    policyConfig: BundleEvaluationPolicyConfig;
  }> {
    const full = await this.getFullPolicy(access, model, client);
    const { rows: [pending] } = await this.db.withOwner(access.actorOwner, () => this.db.query(
      `SELECT details->'requiredPolicies' AS policies FROM ${this.db.schema}.solution_installations
       WHERE owner=$1 AND ontology=$2 AND bundle_digest=$3 AND state='upgrade_prepared' ORDER BY sequence DESC LIMIT 1`,
      [access.principal.owner, model.document.id, bundleDigest], client,
    ));
    const policyConfig: BundleEvaluationPolicyConfig = {
      ...(full.trustedEvaluators ? { trustedEvaluators: full.trustedEvaluators } : {}),
      ...(full.requireDistinctFromCreator !== undefined
        ? { requireDistinctFromCreator: full.requireDistinctFromCreator }
        : {}),
      ...(full.enforcedArtifactKinds ? { enforcedArtifactKinds: full.enforcedArtifactKinds } : {}),
      ...(full.enforcedChangeClasses ? { enforcedChangeClasses: full.enforcedChangeClasses } : {}),
    };
    return {
      requiredPolicies: mergeBundlePolicies(full.requiredPolicies, normalizeRequiredPolicies(pending?.policies), policyConfig),
      policyConfig,
    };
  }

  async create(access: Access, model: PublishedOntology, raw: unknown, client?: Sql): Promise<CandidateBundleRecord> {
    const input = createCandidateBundleSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);

    if (input.ontologyRelease !== model.release) {
      throw new Conflict(`Bundle ontologyRelease (${input.ontologyRelease}) must match provided PublishedOntology (${model.release})`);
    }

    // Keep build validation and manifest insertion in the same transaction. The retention
    // sweep takes SHARE before its snapshot, so it cannot miss a publication in progress.
    let buildLock = '';
    if (Object.values(input.pipelines).some(ref => ref.buildId)) {
      if (!client || client === this.db.pool) {
        return this.db.withOwner(access.actorOwner, () =>
          this.db.transaction(tx => this.create(access, model, input, tx)));
      }
      await this.db.query(`LOCK TABLE ${this.db.schema}.candidate_bundles IN ROW EXCLUSIVE MODE NOWAIT`, [], client);
      // Only a transaction with a fixed snapshot can still see a build removed before the
      // table lock. A fresh snapshot needs no row lock (and no UPDATE grant on builds).
      const { rows: [settings] } = await this.db.query('SHOW transaction_isolation', [], client);
      if (!['read committed', 'read uncommitted'].includes(settings?.transaction_isolation)) {
        buildLock = ' FOR KEY SHARE NOWAIT';
      }
    }

    // Resolve projectionFingerprint from prepared release if omitted
    const { rows: [releaseRow] } = await this.db.query<{ projection_fingerprint: string | null }>(
      `SELECT projection_fingerprint FROM ${this.db.schema}.releases WHERE digest=$1`,
      [model.release],
      client,
    );
    if (!releaseRow) {
      throw new NotFound(`Ontology release ${model.release} not found`);
    }
    const projectionFingerprint =
      input.projectionFingerprint
      ?? releaseRow.projection_fingerprint
      ?? digest({ projection: model.projection, definition: model.digest });

    // Verify baseBundleDigest (when supplied) belongs to the same scope & ontology (prevent cross-tenant FK leak)
    // and verify referenced pipelines & optional buildIds exist with exact version & definitionDigest.
    await this.db.withOwner(access.actorOwner, async () => {
      if (input.baseBundleDigest) {
        const { rows: [baseRow] } = await this.db.query<{ bundle_digest: string }>(
          `SELECT bundle_digest FROM ${this.db.schema}.candidate_bundles
           WHERE bundle_digest=$1 AND owner=$2 AND ontology=$3`,
          [input.baseBundleDigest, scopeOwner, model.document.id],
          client,
        );
        if (!baseRow) {
          throw new NotFound(`Base candidate bundle (${input.baseBundleDigest}) not found`);
        }
      }

      for (const [alias, pRef] of Object.entries(input.pipelines)) {
        const { rows: [pRow] } = await this.db.query<{ version: string; definition_digest: string }>(
          `SELECT version, definition_digest FROM ${this.db.schema}.pipeline_definitions
           WHERE id=$1 AND owner=$2 AND ontology=$3`,
          [pRef.pipelineId, scopeOwner, model.document.id],
          client,
        );
        if (!pRow) throw new NotFound(`Referenced pipeline "${alias}" (${pRef.pipelineId}) not found`);
        if (pRow.version !== pRef.version || pRow.definition_digest !== pRef.definitionDigest) {
          throw new Conflict(`Pipeline "${alias}" version/digest does not match persisted immutable definition`);
        }
        if (pRef.buildId) {
          const { rows: [bRow] } = await this.db.query<{ id: string }>(
            `SELECT id FROM ${this.db.schema}.pipeline_builds
             WHERE id=$1 AND pipeline_id=$2 AND owner=$3 AND ontology=$4${buildLock}`,
            [pRef.buildId, pRef.pipelineId, scopeOwner, model.document.id],
            client,
          );
          if (!bRow) {
            throw new NotFound(`Referenced build (${pRef.buildId}) not found for pipeline "${alias}"`);
          }
        }
      }
    });

    // Auto-include Wasm component digests from resolved model if not explicitly provided, and reject mismatches
    const mergedComponents: Record<string, string> = { ...input.componentDigests };
    for (const fn of model.resolvedDocument.functionTypes) {
      if (fn.implementation?.kind === 'component') {
        if (mergedComponents[fn.apiName] && mergedComponents[fn.apiName] !== fn.implementation.sha256) {
          throw new Conflict(`Component digest for ${fn.apiName} does not match Ontology release`);
        }
        mergedComponents[fn.apiName] = fn.implementation.sha256;
      }
    }

    const normalizedArtifactRefs = input.artifactRefs && input.artifactRefs.length > 0
      ? input.artifactRefs.map(normalizeBundleArtifactRef)
      : undefined;

    const manifest = canonicalManifest({
      owner: scopeOwner,
      ontology: model.document.id,
      ontologyRelease: input.ontologyRelease,
      projectionFingerprint,
      pipelines: input.pipelines,
      componentDigests: mergedComponents,
      agentConfigDigest: input.agentConfigDigest ?? null,
      solutionConfigDigest: input.solutionConfigDigest ?? null,
      ...(Object.keys(input.externalArtifacts).length > 0 ? { externalArtifacts: input.externalArtifacts } : {}),
      ...(normalizedArtifactRefs ? { artifactRefs: normalizedArtifactRefs } : {}),
    });
    const bundleDigest = digest(manifest);

    return this.db.withOwner(access.actorOwner, async () => {
      await verifyModelArtifactRefsIntegrity(this.db, scopeOwner, model.document.id, manifest, client, access);
      const inserted = await this.db.query(
        `INSERT INTO ${this.db.schema}.candidate_bundles
          (bundle_digest, owner, ontology, name, base_bundle_digest, ontology_release, projection_fingerprint, manifest, state, created_by)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'draft',$9)
         ON CONFLICT (bundle_digest) DO NOTHING
         RETURNING *`,
        [
          bundleDigest,
          scopeOwner,
          model.document.id,
          input.name,
          input.baseBundleDigest ?? null,
          input.ontologyRelease,
          projectionFingerprint,
          JSON.stringify(manifest),
          access.actorOwner,
        ],
        client,
      );
      if (inserted.rows[0]) {
        return mapBundleRow(inserted.rows[0], false);
      }
      const existing = await this.db.query(
        `SELECT * FROM ${this.db.schema}.candidate_bundles WHERE bundle_digest=$1 AND owner=$2 AND ontology=$3`,
        [bundleDigest, scopeOwner, model.document.id],
        client,
      );
      if (!existing.rows[0]) throw new PermissionDenied('Candidate bundle digest belongs to another scope');
      return mapBundleRow(existing.rows[0], true);
    });
  }

  async get(access: Access, model: PublishedOntology, bundleDigest: string, client?: Sql): Promise<CandidateBundleRecord> {
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);
    const { rows: [row] } = await this.db.withOwner(access.actorOwner, () =>
      this.db.query(
        `SELECT * FROM ${this.db.schema}.candidate_bundles WHERE bundle_digest=$1 AND owner=$2 AND ontology=$3`,
        [bundleDigest, scopeOwner, model.document.id],
        client,
      ),
    );
    if (!row) throw new NotFound('Candidate bundle not found');
    return mapBundleRow(row, false);
  }

  async list(
    access: Access,
    model: PublishedOntology,
    filter: { state?: 'draft' | 'evaluated' | 'approved' | 'superseded'; limit?: number } = {},
    client?: Sql,
  ): Promise<CandidateBundleRecord[]> {
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);
    const limit = Math.min(200, Math.max(1, filter.limit ?? 50));
    const params: unknown[] = [scopeOwner, model.document.id];
    let sql = `SELECT * FROM ${this.db.schema}.candidate_bundles WHERE owner=$1 AND ontology=$2`;
    if (filter.state) {
      params.push(filter.state);
      sql += ` AND state=$${params.length}`;
    }
    params.push(limit);
    sql += ` ORDER BY sequence DESC LIMIT $${params.length}`;
    const { rows } = await this.db.withOwner(access.actorOwner, () => this.db.query(sql, params, client));
    return rows.map(row => mapBundleRow(row, false));
  }

  async supersede(access: Access, model: PublishedOntology, bundleDigest: string, client?: Sql): Promise<CandidateBundleRecord> {
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);
    const { rows: [row] } = await this.db.withOwner(access.actorOwner, () =>
      this.db.query(
        `UPDATE ${this.db.schema}.candidate_bundles
         SET state='superseded'
         WHERE bundle_digest=$1 AND owner=$2 AND ontology=$3
         RETURNING *`,
        [bundleDigest, scopeOwner, model.document.id],
        client,
      ),
    );
    if (!row) throw new NotFound('Candidate bundle not found');
    return mapBundleRow(row, false);
  }

  async recordEvaluation(access: Access, model: PublishedOntology, raw: unknown, client?: Sql): Promise<{
    evaluation: BundleEvaluationRecord;
    bundleState: CandidateBundleRecord['state'];
  }> {
    const input = recordBundleEvaluationSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    if (input.evaluatorKind === 'human_signoff') {
      access.requirePersonalDecision();
      access.require(model.document.id, 'manage_definition', model.document.id);
    } else {
      access.require(model.document.id, 'edit_definition', model.document.id);
    }

    if (new Set(input.checks.map(c => c.name)).size !== input.checks.length) {
      throw new InvalidInput('Evaluation check names must be unique');
    }
    const allChecksPassed = input.checks.every(c => c.passed === true);
    if (input.passed && !allChecksPassed) {
      throw new InvalidInput('Cannot record passed=true when one or more checks failed');
    }

    const id = randomUUID();
    const runTx = async (tx: Sql) => {
      // Lock the bundle row inside the transaction so concurrent supersede() cannot be overwritten.
      const { rows: [lockedRow] } = await this.db.query<Record<string, unknown>>(
        `SELECT * FROM ${this.db.schema}.candidate_bundles
         WHERE bundle_digest=$1 AND owner=$2 AND ontology=$3
         FOR UPDATE`,
        [input.bundleDigest, scopeOwner, model.document.id],
        tx,
      );
      if (!lockedRow) throw new NotFound('Candidate bundle not found');
      const bundle = mapBundleRow(lockedRow, false);
      if (bundle.state === 'superseded') {
        throw new Conflict('Cannot record evaluations on a superseded candidate bundle');
      }

      // Enforce required policy's configured evaluatorKind, trustedEvaluators provenance, and four-eyes separation
      const { requiredPolicies, policyConfig } = await this.candidatePoliciesWithConfig(
        access,
        model,
        bundle.bundleDigest,
        tx,
      );
      const policySpec = requiredPolicies.find(p => p.policy === input.policy);
      if (policySpec?.evaluatorKind) {
        if (policySpec.evaluatorKind === 'human_signoff') {
          access.require(model.document.id, 'manage_definition', model.document.id);
        }
        if (input.evaluatorKind !== policySpec.evaluatorKind) {
          throw new Conflict(
            `Policy "${input.policy}" requires evaluatorKind "${policySpec.evaluatorKind}", received "${input.evaluatorKind}"`,
          );
        }
      }

      const provenance: EvaluatorProvenance = {
        principal: access.actorOwner,
        role: access.workbenchRole(model.document.id),
        groups: [...access.securityGroups],
        ...(access.principal.clientId ? { clientId: access.principal.clientId } : {}),
      };

      // Fail-closed four-eyes check (distinct from bundle creator)
      if (requiresDistinctFromCreator(policySpec, input.evaluatorKind, policyConfig)) {
        // A registered client can act as the service or a person under different owners.
        access.requirePersonalDecision();
        if (access.actorOwner === bundle.createdBy) {
          throw new PermissionDenied(
            `Four-eyes separation violation: ${input.evaluatorKind} for policy "${input.policy}" cannot be recorded by bundle creator "${bundle.createdBy}"`,
          );
        }
      }

      // Fail-closed trusted evaluator allowlist check (per evaluatorKind and/or per policy)
      const trustedRules = collectTrustedRules(policySpec, input.evaluatorKind, policyConfig);
      if (trustedRules.length > 0 && !trustedRules.every(rule => evaluatorMatchesRule(provenance, rule))) {
        throw new PermissionDenied(
          `Principal "${access.actorOwner}" is not a trusted evaluator for policy "${input.policy}" (${input.evaluatorKind})`,
        );
      }

      const { rows: [evalRow] } = await this.db.query(
        `INSERT INTO ${this.db.schema}.candidate_bundle_evaluations
          (id, bundle_digest, owner, ontology, policy, evaluator_kind, eval_suite_digest, passed, checks, summary, recorded_by, evaluator_provenance, expires_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
         RETURNING *`,
        [
          id,
          bundle.bundleDigest,
          scopeOwner,
          model.document.id,
          input.policy,
          input.evaluatorKind,
          input.evalSuiteDigest ?? null,
          input.passed,
          JSON.stringify(input.checks),
          JSON.stringify(input.summary),
          access.actorOwner,
          JSON.stringify(provenance),
          input.expiresAt ?? null,
        ],
        tx,
      );

      // Recompute bundle state against ontology bundle_evaluation_policy
      let nextState: CandidateBundleRecord['state'] = input.passed ? 'evaluated' : 'draft';
      if (requiredPolicies.length > 0) {
        const gate = await this.evaluateGateInternal(bundle, requiredPolicies, policyConfig, tx);
        nextState = gate.passed ? 'approved' : (input.passed ? 'evaluated' : 'draft');
      } else if (input.passed && input.evaluatorKind === 'human_signoff') {
        nextState = 'approved';
      }

      const updated = await this.db.query(
        `UPDATE ${this.db.schema}.candidate_bundles
         SET state=$2
         WHERE bundle_digest=$1 AND owner=$3 AND state <> 'superseded'`,
        [bundle.bundleDigest, nextState, scopeOwner],
        tx,
      );
      if (updated.rowCount !== 1) {
        throw new Conflict('Cannot record evaluations on a superseded candidate bundle');
      }
      return { evaluation: mapEvalRow(evalRow!), bundleState: nextState };
    };

    return this.db.withOwner(access.actorOwner, () => (client ? runTx(client) : this.db.transaction(runTx)));
  }

  private async evaluateGateInternal(
    bundle: CandidateBundleRecord,
    requiredPolicies: readonly RequiredPolicySpec[],
    policyConfig: BundleEvaluationPolicyConfig,
    client?: Sql,
  ): Promise<{
    passed: boolean;
    policies: {
      policy: string;
      status: PolicyGateStatus;
      evaluation?: BundleEvaluationRecord;
    }[];
    artifactKinds: BundleArtifactKind[];
    changeClasses: BundleChangeClass[];
    baseBundle: CandidateBundleRecord | null;
    latestEvaluations: BundleEvaluationRecord[];
  }> {
    return evaluateCandidateBundleGateInternal(this.db, bundle, requiredPolicies, policyConfig, client);
  }

  async evaluateGate(
    access: Access,
    model: PublishedOntology,
    bundleDigest: string,
    additionalRequiredPolicies?: readonly (string | RequiredPolicySpec)[],
    client?: Sql,
  ): Promise<{
    bundleDigest: string;
    candidate_digest: string;
    passed: boolean;
    allowed: boolean;
    effectivePolicyDigest: string;
    effectivePolicies: RequiredPolicySpec[];
    artifactKinds: BundleArtifactKind[];
    changeClasses: BundleChangeClass[];
    policies: {
      policy: string;
      status: PolicyGateStatus;
      evaluation?: BundleEvaluationRecord;
    }[];
    evolve_provenance: ApolloEvolveProvenance;
    bundle_provenance: FoundryBundleProvenance;
  }> {
    const bundle = await this.get(access, model, bundleDigest, client);
    const { requiredPolicies, policyConfig } = await this.candidatePoliciesWithConfig(
      access,
      model,
      bundleDigest,
      client,
    );
    // Effective Policies = Platform/Ontology Policies ∪ Pending Installation/Solution Policies ∪ Additional Release Requirements.
    // Callers may add stricter requirements, never drop configured policies during formal gate evaluation.
    const effectivePolicies = additionalRequiredPolicies?.length
      ? mergeBundlePolicies(requiredPolicies, normalizeRequiredPolicies(additionalRequiredPolicies), policyConfig)
      : requiredPolicies;
    const effectivePolicyDigest = computeEffectivePolicyDigest(effectivePolicies, policyConfig);
    const result = await this.db.withOwner(access.actorOwner, () =>
      this.evaluateGateInternal(bundle, effectivePolicies, policyConfig, client),
    );
    const verifiedPolicies = result.policies.filter(p => p.status === 'passed').map(p => p.policy);
    const apollo = buildApolloDeliveryProvenance(bundle, {
      baseBundle: result.baseBundle,
      gatePassed: result.passed,
      verifiedPolicies,
      evaluations: result.latestEvaluations,
    });
    return {
      bundleDigest: bundle.bundleDigest,
      candidate_digest: apollo.candidate_digest,
      passed: result.passed,
      allowed: result.passed,
      effectivePolicyDigest,
      effectivePolicies,
      artifactKinds: result.artifactKinds,
      changeClasses: result.changeClasses,
      policies: result.policies,
      evolve_provenance: apollo.evolve_provenance,
      bundle_provenance: apollo.bundle_provenance,
    };
  }

  /**
   * Simulates gate evaluation against an explicit alternate policy set for dry-run / what-if analysis.
   * Explicitly marked non-credential (`simulation: true`, `releaseCredentialEligible: false`) and never
   * emits release credentials (`evolve_provenance`).
   */
  async simulateGate(
    access: Access,
    model: PublishedOntology,
    bundleDigest: string,
    simulatedRequiredPolicies: readonly (string | RequiredPolicySpec)[],
    client?: Sql,
  ): Promise<{
    simulation: true;
    releaseCredentialEligible: false;
    bundleDigest: string;
    candidate_digest: string;
    passed: boolean;
    allowed: boolean;
    simulatedPolicyDigest: string;
    effectivePolicyDigest: string;
    simulatedPolicies: RequiredPolicySpec[];
    effectivePolicies: RequiredPolicySpec[];
    artifactKinds: BundleArtifactKind[];
    changeClasses: BundleChangeClass[];
    policies: {
      policy: string;
      status: PolicyGateStatus;
      evaluation?: BundleEvaluationRecord;
    }[];
  }> {
    const bundle = await this.get(access, model, bundleDigest, client);
    const { requiredPolicies, policyConfig } = await this.candidatePoliciesWithConfig(
      access,
      model,
      bundleDigest,
      client,
    );
    const simulatedPolicies = normalizeRequiredPolicies(simulatedRequiredPolicies);
    const simulatedPolicyDigest = computeEffectivePolicyDigest(simulatedPolicies, policyConfig);
    const effectivePolicyDigest = computeEffectivePolicyDigest(requiredPolicies, policyConfig);
    const result = await this.db.withOwner(access.actorOwner, () =>
      this.evaluateGateInternal(bundle, simulatedPolicies, policyConfig, client),
    );
    return {
      simulation: true,
      releaseCredentialEligible: false,
      bundleDigest: bundle.bundleDigest,
      candidate_digest: bundle.bundleDigest,
      passed: result.passed,
      allowed: result.passed,
      simulatedPolicyDigest,
      effectivePolicyDigest,
      simulatedPolicies,
      effectivePolicies: requiredPolicies,
      artifactKinds: result.artifactKinds,
      changeClasses: result.changeClasses,
      policies: result.policies,
    };
  }

  async getDeliveryProvenance(
    access: Access,
    model: PublishedOntology,
    bundleDigest: string,
    client?: Sql,
  ): Promise<ApolloDeliveryProvenance> {
    const bundle = await this.get(access, model, bundleDigest, client);
    const { requiredPolicies, policyConfig } = await this.candidatePoliciesWithConfig(
      access,
      model,
      bundleDigest,
      client,
    );
    const gate = await this.db.withOwner(access.actorOwner, () =>
      this.evaluateGateInternal(bundle, requiredPolicies, policyConfig, client),
    );
    const verifiedPolicies = gate.policies.filter(p => p.status === 'passed').map(p => p.policy);
    return buildApolloDeliveryProvenance(bundle, {
      baseBundle: gate.baseBundle,
      gatePassed: gate.passed,
      verifiedPolicies,
      evaluations: gate.latestEvaluations,
    });
  }

  async diffBundles(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<CandidateBundleDiff> {
    const input = diffCandidateBundlesSchema.parse(raw);
    const base = await this.get(access, model, input.baseBundleDigest, client);
    const target = await this.get(access, model, input.targetBundleDigest, client);

    const diffRecordMap = (
      before: Record<string, unknown>,
      after: Record<string, unknown>,
    ): { added: string[]; removed: string[]; changed: string[] } => {
      const added: string[] = [];
      const removed: string[] = [];
      const changed: string[] = [];
      const keys = [...new Set([...Object.keys(before), ...Object.keys(after)])].sort();
      for (const key of keys) {
        const hasBefore = Object.hasOwn(before, key);
        const hasAfter = Object.hasOwn(after, key);
        if (!hasBefore && hasAfter) added.push(key);
        else if (hasBefore && !hasAfter) removed.push(key);
        else if (digest(before[key]) !== digest(after[key])) changed.push(key);
      }
      return { added, removed, changed };
    };

    const ontologyReleaseChanged = base.manifest.ontologyRelease !== target.manifest.ontologyRelease;
    const projectionChanged = base.manifest.projectionFingerprint !== target.manifest.projectionFingerprint;
    const agentConfigChanged = base.manifest.agentConfigDigest !== target.manifest.agentConfigDigest;
    const solutionConfigChanged = base.manifest.solutionConfigDigest !== target.manifest.solutionConfigDigest;
    const pipelines = diffRecordMap(base.manifest.pipelines ?? {}, target.manifest.pipelines ?? {});
    const componentDigests = diffRecordMap(base.manifest.componentDigests ?? {}, target.manifest.componentDigests ?? {});
    const externalArtifacts = diffRecordMap(
      base.manifest.externalArtifacts ?? {},
      target.manifest.externalArtifacts ?? {},
    );
    const toArtifactRefMap = (refs?: readonly BundleArtifactRef[]): Record<string, BundleArtifactRef> =>
      Object.fromEntries((refs ?? []).map(ref => [artifactRefDiffKey(ref), ref]));
    const artifactRefs = diffRecordMap(
      toArtifactRefMap(base.manifest.artifactRefs),
      toArtifactRefMap(target.manifest.artifactRefs),
    );

    const changedLayers: string[] = [];
    if (ontologyReleaseChanged) changedLayers.push('ontologyRelease');
    if (projectionChanged) changedLayers.push('projectionFingerprint');
    if (pipelines.added.length || pipelines.removed.length || pipelines.changed.length) changedLayers.push('pipelines');
    if (componentDigests.added.length || componentDigests.removed.length || componentDigests.changed.length) {
      changedLayers.push('componentDigests');
    }
    if (agentConfigChanged) changedLayers.push('agentConfigDigest');
    if (solutionConfigChanged) changedLayers.push('solutionConfigDigest');
    if (externalArtifacts.added.length || externalArtifacts.removed.length || externalArtifacts.changed.length) {
      changedLayers.push('externalArtifacts');
    }
    if (artifactRefs.added.length || artifactRefs.removed.length || artifactRefs.changed.length) {
      changedLayers.push('artifactRefs');
    }

    return {
      baseBundleDigest: base.bundleDigest,
      targetBundleDigest: target.bundleDigest,
      identical: changedLayers.length === 0,
      changedLayers,
      ontologyRelease: {
        before: base.manifest.ontologyRelease,
        after: target.manifest.ontologyRelease,
        changed: ontologyReleaseChanged,
      },
      projectionFingerprint: {
        before: base.manifest.projectionFingerprint,
        after: target.manifest.projectionFingerprint,
        changed: projectionChanged,
      },
      agentConfigDigest: {
        before: base.manifest.agentConfigDigest,
        after: target.manifest.agentConfigDigest,
        changed: agentConfigChanged,
      },
      solutionConfigDigest: {
        before: base.manifest.solutionConfigDigest,
        after: target.manifest.solutionConfigDigest,
        changed: solutionConfigChanged,
      },
      pipelines,
      componentDigests,
      externalArtifacts,
      artifactRefs,
    };
  }

  /**
   * Walks D1 lineage_edges + resolved Ontology definition graph (expanded imports + Shared Properties) +
   * Machinery processes + DecisionPolicies + persisted Automate rules & saved workflows to compute the full
   * cross-layer blast radius of changing a source field, pipeline, or property.
   */
  async analyzeImpact(access: Access, model: PublishedOntology, raw: unknown, client?: Sql): Promise<ImpactReport> {
    const input = analyzeImpactSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const doc = model.resolvedDocument;
    const propSet = new Set<string>(input.changedProperties.map(p => `${p.objectType}.${p.property}`));
    const typeSet = new Set<string>(input.changedProperties.map(p => p.objectType));
    const affectedLinkTypes = new Set<string>(
      input.changedLinkTypes.map(entry => (typeof entry === 'string' ? entry : entry.linkType)),
    );
    const affectedLinkNavNames = new Set<string>(affectedLinkTypes);
    const affectedQualifiedLinkNavNames = new Set<string>();
    const addLinkNavNames = (linkApiName: string) => {
      affectedLinkTypes.add(linkApiName);
      affectedLinkNavNames.add(linkApiName);
      const linkDef = model.links.get(linkApiName);
      if (linkDef) {
        affectedLinkNavNames.add(linkDef.from.name);
        affectedLinkNavNames.add(linkDef.to.name);
        affectedQualifiedLinkNavNames.add(`${linkDef.from.type}.${linkDef.from.name}`);
        affectedQualifiedLinkNavNames.add(`${linkDef.to.type}.${linkDef.to.name}`);
      }
    };
    for (const lt of [...affectedLinkTypes]) {
      addLinkNavNames(lt);
    }
    const affectedPipelineIds = new Set<string>();
    if (input.pipelineId) affectedPipelineIds.add(input.pipelineId);

    // 1. Walk D1 lineage_edges forward from sourceFields or pipelineId to discover impacted Ontology properties
    if (input.sourceFields.length > 0 || input.pipelineId) {
      const rawEdgeRows = await this.db.withOwner(access.actorOwner, async () => {
        const params: unknown[] = [scopeOwner, model.document.id];
        let sql = `SELECT e.build_id, b.pipeline_id, e.source_kind, e.source_ref, e.target_kind, e.target_ref, b.output_classification
          FROM ${this.db.schema}.lineage_edges e
          JOIN ${this.db.schema}.pipeline_builds b ON b.id = e.build_id
          WHERE e.owner=$1 AND e.ontology=$2`;
        if (input.pipelineId) {
          params.push(input.pipelineId);
          sql += ` AND b.pipeline_id=$${params.length}`;
        }
        return (await this.db.query(sql, params, client)).rows;
      });
      const edgeRows = rawEdgeRows.filter(row => {
        try {
          access.requireDataClassification(row.output_classification as Classification);
          return true;
        } catch {
          return false;
        }
      });

      const frontierByBuild = new Map<string, Set<string>>();
      for (const row of edgeRows) {
        const buildId = String(row.build_id);
        const srcRef = String(row.source_ref);
        const matchesSource = input.sourceFields.length === 0
          ? Boolean(input.pipelineId)
          : input.sourceFields.some(f => srcRef === f || srcRef.endsWith(`:col:${f}`) || srcRef.endsWith(`:out:${f}`));
        if (matchesSource) {
          const set = frontierByBuild.get(buildId) ?? new Set<string>();
          set.add(srcRef);
          frontierByBuild.set(buildId, set);
          if (row.pipeline_id) affectedPipelineIds.add(String(row.pipeline_id));
        }
      }

      let changed = true;
      while (changed) {
        changed = false;
        for (const row of edgeRows) {
          const buildId = String(row.build_id);
          const frontier = frontierByBuild.get(buildId);
          const srcRef = String(row.source_ref);
          const tgtRef = String(row.target_ref);
          if (frontier && frontier.has(srcRef) && !frontier.has(tgtRef)) {
            frontier.add(tgtRef);
            changed = true;
          }
        }
      }

      for (const frontier of frontierByBuild.values()) {
        for (const ref of frontier) {
          const match = /^object:([^:]+):prop:(.+)$/.exec(ref);
          if (match) {
            typeSet.add(match[1]!);
            propSet.add(`${match[1]!}.${match[2]!}`);
          }
        }
      }
    }

    // 2. Match dataSources in resolved ontology mapping those properties or sourceFields
    const affectedDataSources = new Set<string>();
    for (const ds of doc.dataSources) {
      for (const [propName, sourcePath] of Object.entries(ds.properties)) {
        const root = sourcePath.split('.')[0]!;
        if (
          propSet.has(`${ds.objectType}.${propName}`)
          || input.sourceFields.includes(sourcePath)
          || input.sourceFields.includes(root)
        ) {
          affectedDataSources.add(ds.apiName);
          typeSet.add(ds.objectType);
          propSet.add(`${ds.objectType}.${propName}`);
        }
      }
    }

    // 2b. Propagate affected ObjectTypes to LinkTypes anchored on them (endpoint types)
    const syncAffectedLinkTypesFromObjects = () => {
      for (const link of doc.linkTypes) {
        if (typeSet.has(link.from.type) || typeSet.has(link.to.type)) {
          addLinkNavNames(link.apiName);
        }
      }
    };
    syncAffectedLinkTypesFromObjects();

    // 3. Exact AST walk over resolved derived properties to fixed point (handles inherited Shared Properties, interface aliases, & LinkType traversals)
    const affectedDerivedMap = new Map<string, { objectType: string; property: string }>();
    let derivedChanged = true;
    while (derivedChanged) {
      derivedChanged = false;
      for (const ot of doc.objectTypes) {
        for (const [propName, propDef] of Object.entries(ot.properties)) {
          if (!propDef.derived) continue;
          const key = `${ot.apiName}.${propName}`;
          if (affectedDerivedMap.has(key)) continue;
          if (
            derivedExprTouches(
              propDef.derived,
              ot.apiName,
              model,
              typeSet,
              propSet,
              affectedLinkTypes,
              affectedQualifiedLinkNavNames,
            )
          ) {
            affectedDerivedMap.set(key, { objectType: ot.apiName, property: propName });
            typeSet.add(ot.apiName);
            propSet.add(key);
            syncAffectedLinkTypesFromObjects();
            derivedChanged = true;
          }
        }
      }
    }

    // 4. Match Interfaces implemented by affected ObjectTypes or mapping affected LinkTypes (and transitive extends parents)
    const affectedInterfaces = new Set<string>(input.changedInterfaces);
    for (const ot of doc.objectTypes) {
      for (const [ifaceName, mapping] of Object.entries(ot.interfaces ?? {})) {
        const mapsAffectedProp =
          typeSet.has(ot.apiName)
          && (Object.values(mapping.properties).some(p => propSet.has(`${ot.apiName}.${p}`))
            || Object.keys(mapping.properties).length === 0);
        const mapsAffectedLink = Object.values(mapping.links ?? {}).some(localNavName => {
          if (affectedLinkNavNames.has(localNavName)) return true;
          try {
            const nav = model.navigation(ot.apiName, localNavName);
            return affectedLinkTypes.has(nav.link);
          } catch {
            return false;
          }
        });
        if (mapsAffectedProp || mapsAffectedLink) {
          affectedInterfaces.add(ifaceName);
        }
      }
    }
    for (const iface of doc.interfaceTypes) {
      for (const [linkAlias, constraint] of Object.entries(iface.links ?? {})) {
        if (affectedLinkNavNames.has(linkAlias) || typeSet.has(constraint.target) || affectedInterfaces.has(constraint.target)) {
          affectedInterfaces.add(iface.apiName);
        }
      }
    }
    let ifaceChanged = true;
    while (ifaceChanged) {
      ifaceChanged = false;
      for (const iface of doc.interfaceTypes) {
        if (affectedInterfaces.has(iface.apiName)) {
          for (const parent of iface.extends ?? []) {
            if (!affectedInterfaces.has(parent)) {
              affectedInterfaces.add(parent);
              ifaceChanged = true;
            }
          }
        } else if ((iface.extends ?? []).some(parent => affectedInterfaces.has(parent))) {
          affectedInterfaces.add(iface.apiName);
          ifaceChanged = true;
        }
      }
    }

    // 5. Match Functions & Actions in resolved ontology to fixed point
    const knownFunctions = new Set(doc.functionTypes.map(fn => fn.apiName));
    const affectedFunctions = new Set<string>(input.changedFunctions);
    const affectedActions = new Set<string>(input.changedActions);
    const affectedComputeEndpointIds = new Set<string>();
    if (input.changedComputeEndpoints.length > 0) {
      await this.db.withOwner(access.actorOwner, async () => {
        const rows = (await this.db.query<{
          id: string;
          bound_functions: unknown;
          classification: Classification;
        }>(
          `SELECT id, bound_functions, classification
           FROM ${this.db.schema}.compute_endpoints
           WHERE owner=$1 AND ontology=$2 AND id = ANY($3::uuid[])`,
          [scopeOwner, model.document.id, input.changedComputeEndpoints],
          client,
        )).rows;
        for (const row of rows) {
          try {
            access.requireDataClassification(row.classification);
          } catch {
            continue;
          }
          affectedComputeEndpointIds.add(String(row.id));
          if (Array.isArray(row.bound_functions)) {
            for (const fnName of row.bound_functions) {
              if (typeof fnName === 'string' && knownFunctions.has(fnName)) affectedFunctions.add(fnName);
            }
          }
        }
      });
    }
    let graphChanged = true;
    while (graphChanged) {
      graphChanged = false;
      for (const fn of doc.functionTypes) {
        if (affectedFunctions.has(fn.apiName)) continue;
        const deps = fn.dependencies;
        const touchesObject = deps?.objectTypes?.some(t => typeSet.has(t));
        const touchesIface = deps?.interfaceTypes?.some(i => affectedInterfaces.has(i));
        const touchesLink = deps?.linkTypes?.some(l => affectedLinkTypes.has(l));
        const touchesDs = deps?.dataSources?.some(d => affectedDataSources.has(d));
        const touchesFn = deps?.functions?.some(f => affectedFunctions.has(f));
        const touchesAct = deps?.actions?.some(a => affectedActions.has(a));
        const touchesSql =
          fn.implementation?.kind === 'ontology_sql'
          && (
            [...affectedLinkTypes].some(l => sqlReferencesIdentifier(fn.implementation!.kind === 'ontology_sql' ? fn.implementation!.sql : '', l))
            || [...typeSet].some(t => sqlReferencesIdentifier(fn.implementation!.kind === 'ontology_sql' ? fn.implementation!.sql : '', t))
          );
        if (touchesObject || touchesIface || touchesLink || touchesDs || touchesFn || touchesAct || touchesSql) {
          affectedFunctions.add(fn.apiName);
          graphChanged = true;
        }
      }

      for (const act of doc.actionTypes) {
        if (affectedActions.has(act.apiName)) continue;
        const touchesParam = Object.values(act.objectParameters).some(
          t => typeSet.has(t) || affectedInterfaces.has(t),
        );
        const touchesFn = Boolean(act.function && affectedFunctions.has(act.function));
        const touchesCriteria = act.submissionCriteria.some(c => affectedFunctions.has(c.function));
        const touchesRules = (act.rules ?? []).some(rule => {
          if (rule.op === 'createObject') return typeSet.has(rule.object.type);
          if (rule.op === 'addLink' || rule.op === 'removeLink') {
            return affectedLinkTypes.has(rule.link) || typeSet.has(rule.from.type) || typeSet.has(rule.to.type);
          }
          if (rule.op === 'applyScenario') {
            return rule.objectTypes.some(t => typeSet.has(t)) || rule.linkTypes.some(l => affectedLinkTypes.has(l));
          }
          return false;
        });
        if (touchesParam || touchesFn || touchesCriteria || touchesRules) {
          affectedActions.add(act.apiName);
          graphChanged = true;
        }
      }
    }

    // 5b. Propagate affectedFunctions into pipelines executing them via wasm_row_transform steps,
    // then expand target datasources/objectTypes and re-run function/action convergence if needed.
    if (affectedFunctions.size > 0) {
      const pipeRows = await this.db.withOwner(access.actorOwner, async () =>
        (await this.db.query<{ id: string; definition: Record<string, unknown>; target_datasource: string }>(
          `SELECT id, definition, target_datasource
           FROM ${this.db.schema}.pipeline_definitions
           WHERE owner=$1 AND ontology=$2`,
          [scopeOwner, model.document.id],
          client,
        )).rows,
      );
      let expandedFromPipelines = false;
      for (const row of pipeRows) {
        const steps = Array.isArray(row.definition?.steps) ? row.definition.steps : [];
        const usesAffectedFn = steps.some(
          step => step && typeof step === 'object'
            && (step as Record<string, unknown>).kind === 'wasm_row_transform'
            && typeof (step as Record<string, unknown>).functionName === 'string'
            && affectedFunctions.has((step as Record<string, unknown>).functionName as string),
        );
        if (!usesAffectedFn) continue;
        affectedPipelineIds.add(String(row.id));
        const ds = doc.dataSources.find(d => d.apiName === row.target_datasource);
        if (ds) {
          if (!affectedDataSources.has(ds.apiName)) {
            affectedDataSources.add(ds.apiName);
            expandedFromPipelines = true;
          }
          if (!typeSet.has(ds.objectType)) {
            typeSet.add(ds.objectType);
            expandedFromPipelines = true;
          }
        }
      }
      if (expandedFromPipelines) {
        let converge = true;
        while (converge) {
          converge = false;
          for (const fn of doc.functionTypes) {
            if (affectedFunctions.has(fn.apiName)) continue;
            const deps = fn.dependencies;
            if (
              deps?.objectTypes?.some(t => typeSet.has(t))
              || deps?.interfaceTypes?.some(i => affectedInterfaces.has(i))
              || deps?.linkTypes?.some(l => affectedLinkTypes.has(l))
              || deps?.dataSources?.some(d => affectedDataSources.has(d))
              || deps?.functions?.some(f => affectedFunctions.has(f))
              || deps?.actions?.some(a => affectedActions.has(a))
            ) {
              affectedFunctions.add(fn.apiName);
              converge = true;
            }
          }
          for (const act of doc.actionTypes) {
            if (affectedActions.has(act.apiName)) continue;
            const touchesParam = Object.values(act.objectParameters).some(
              t => typeSet.has(t) || affectedInterfaces.has(t),
            );
            const touchesFn = Boolean(act.function && affectedFunctions.has(act.function));
            const touchesCriteria = act.submissionCriteria.some(c => affectedFunctions.has(c.function));
            const touchesRules = (act.rules ?? []).some(rule => {
              if (rule.op === 'createObject') return typeSet.has(rule.object.type);
              if (rule.op === 'addLink' || rule.op === 'removeLink') {
                return affectedLinkTypes.has(rule.link) || typeSet.has(rule.from.type) || typeSet.has(rule.to.type);
              }
              if (rule.op === 'applyScenario') {
                return rule.objectTypes.some(t => typeSet.has(t)) || rule.linkTypes.some(l => affectedLinkTypes.has(l));
              }
              return false;
            });
            if (touchesParam || touchesFn || touchesCriteria || touchesRules) {
              affectedActions.add(act.apiName);
              converge = true;
            }
          }
        }
      }
    }

    // 6. Match AgentProfiles referencing any affected ObjectType, LinkType, Interface, Function, Action, or DataSource
    const affectedAgentProfiles = new Set<string>();
    for (const prof of doc.agentProfiles ?? []) {
      const hitsObj = prof.objects?.some(o => typeSet.has(o));
      const hitsLink = prof.links?.some(l => affectedLinkTypes.has(l) || affectedLinkNavNames.has(l));
      const hitsIface = prof.interfaces?.some(i => affectedInterfaces.has(i));
      const hitsFn = prof.functions?.some(fn => affectedFunctions.has(fn));
      const hitsAct = prof.actions?.some(a => affectedActions.has(a));
      const hitsSrc = prof.sources?.some(s => affectedDataSources.has(s));
      const hitsInst = prof.instructions?.some(
        inst => (inst.action && affectedActions.has(inst.action)) || (inst.function && affectedFunctions.has(inst.function)),
      );
      if (hitsObj || hitsLink || hitsIface || hitsFn || hitsAct || hitsSrc || hitsInst) {
        affectedAgentProfiles.add(prof.apiName);
      }
    }

    // 7. Match Machinery processes (ProcessLog object types with `machinery` definitions)
    const affectedProcesses = new Set<string>();
    for (const ot of doc.objectTypes) {
      if (!ot.machinery) continue;
      const target = processLogTarget(model, ot.apiName);
      const tracksAffectedType = Boolean(target && typeSet.has(target.objectType));
      const tracksAffectedProp = Boolean(target && propSet.has(`${target.objectType}.${target.property}`));
      const usesAffectedAction = ot.machinery.transitions.some(t => t.action && affectedActions.has(t.action));
      const usesAffectedLink =
        ot.machinery.transitions.some(t =>
          t.execution?.requires?.some(r => r.link && (affectedLinkTypes.has(r.link) || affectedLinkNavNames.has(r.link))),
        )
        || (ot.machinery.subprocesses ?? []).some(sp => affectedLinkTypes.has(sp.link) || affectedLinkNavNames.has(sp.link));
      const aggregatesAffectedProp = [ot.machinery.metrics?.node, ot.machinery.metrics?.edge].some(m => {
        if (!m || m.aggregation.op === 'count') return false;
        return Boolean(target && propSet.has(`${target.objectType}.${m.aggregation.property}`));
      });
      if (
        typeSet.has(ot.apiName)
        || tracksAffectedType
        || tracksAffectedProp
        || usesAffectedAction
        || usesAffectedLink
        || aggregatesAffectedProp
      ) {
        affectedProcesses.add(ot.apiName);
      }
    }

    // 8. Match DecisionPolicies referencing affected types, links, sources, functions, or processes
    const affectedDecisionPolicies = new Set<string>();
    for (const dp of doc.decisionPolicies ?? []) {
      const touchesObsLink =
        Boolean(dp.observationLink && (affectedLinkTypes.has(dp.observationLink) || affectedLinkNavNames.has(dp.observationLink)));
      const touchesAdoptedLink =
        Boolean(dp.adoptedFromLink && (affectedLinkTypes.has(dp.adoptedFromLink) || affectedLinkNavNames.has(dp.adoptedFromLink)));
      if (
        typeSet.has(dp.decisionType)
        || typeSet.has(dp.observationType)
        || touchesObsLink
        || touchesAdoptedLink
        || (dp.observationSource && affectedDataSources.has(dp.observationSource))
        || affectedFunctions.has(dp.matchFunction)
        || (dp.evaluateOutcomeFunction && affectedFunctions.has(dp.evaluateOutcomeFunction))
        || (dp.autoObserve && affectedProcesses.has(dp.autoObserve.process))
      ) {
        affectedDecisionPolicies.add(dp.apiName);
      }
    }

    // 8b. Match persisted ObjectSets and Ontology SQL Queries (fixed-point over nested `saved` object sets)
    const affectedObjectSets: { id: string; name: string; mode: string }[] = [];
    const affectedObjectSetIds = new Set<string>();
    await this.db.withOwner(access.actorOwner, async () => {
      const setRows = (await this.db.query<{ id: string; name: string; mode: string; expression: unknown }>(
        `SELECT id, name, mode, expression
         FROM ${this.db.schema}.object_sets
         WHERE ontology=$1 AND (owner=$2 OR owner=ANY($3::text[]) OR (readers ? $4 AND (owner NOT LIKE 'org:%' OR owner=ANY($3::text[]))))
         ORDER BY name, id`,
        [model.document.id, scopeOwner, access.readableScopes, access.actorOwner],
        client,
      )).rows;
      let setsChanged = true;
      while (setsChanged) {
        setsChanged = false;
        for (const row of setRows) {
          const id = String(row.id);
          if (affectedObjectSetIds.has(id)) continue;
          if (
            objectSetExprTouches(
              row.expression,
              typeSet,
              propSet,
              affectedInterfaces,
              affectedLinkTypes,
              affectedLinkNavNames,
              affectedProcesses,
              affectedObjectSetIds,
            )
          ) {
            affectedObjectSetIds.add(id);
            affectedObjectSets.push({ id, name: String(row.name), mode: String(row.mode) });
            setsChanged = true;
          }
        }
      }
    });
    affectedObjectSets.sort((a, b) => a.name.localeCompare(b.name) || a.id.localeCompare(b.id));

    const affectedQueries: { id: string; kind: 'ontology_sql_function' | 'saved_object_set'; name: string }[] = [];
    for (const fn of doc.functionTypes) {
      if (fn.implementation?.kind === 'ontology_sql' && affectedFunctions.has(fn.apiName)) {
        affectedQueries.push({ id: fn.apiName, kind: 'ontology_sql_function', name: fn.apiName });
      }
    }
    for (const setEntry of affectedObjectSets) {
      if (setEntry.mode === 'dynamic') {
        affectedQueries.push({ id: setEntry.id, kind: 'saved_object_set', name: setEntry.name });
      }
    }
    affectedQueries.sort((a, b) => a.kind.localeCompare(b.kind) || a.name.localeCompare(b.name) || a.id.localeCompare(b.id));

    // 9. Match persisted Automate object_rules (including resolving saved workflow UUIDs, link types, & object sets)
    const affectedAutomationRules: { id: string; name: string; enabled: boolean }[] = [];
    await this.db.withOwner(access.actorOwner, async () => {
      const ruleRows = (await this.db.query<{ id: string; name: string; body: unknown; enabled: boolean }>(
        `SELECT id, name, body, enabled FROM ${this.db.schema}.object_rules WHERE owner=$1 AND ontology=$2 ORDER BY name`,
        [scopeOwner, model.document.id],
        client,
      )).rows;
      const ruleTypes = new Set([...typeSet, ...affectedProcesses]);
      const workflowCache = new Map<string, unknown>();
      for (const r of ruleRows) {
        if (await automationRuleTouches(
          this.db,
          scopeOwner,
          model.document.id,
          r.body,
          ruleTypes,
          affectedInterfaces,
          affectedActions,
          affectedLinkTypes,
          affectedObjectSetIds,
          workflowCache,
          client,
        )) {
          affectedAutomationRules.push({ id: String(r.id), name: String(r.name), enabled: Boolean(r.enabled) });
        }
      }
    });

    const affectedProperties = [...propSet].sort().map(key => {
      const dot = key.indexOf('.');
      return { objectType: key.slice(0, dot), property: key.slice(dot + 1) };
    });
    const sortedObjectTypes = [...typeSet].sort();
    const sortedLinkTypes = [...affectedLinkTypes].sort();
    const sortedDataSources = [...affectedDataSources].sort();
    const sortedPipelineIds = [...affectedPipelineIds].sort();
    const sortedComputeEndpointIds = [...affectedComputeEndpointIds].sort();
    const sortedDerivedProperties = [...affectedDerivedMap.values()].sort((a, b) =>
      `${a.objectType}.${a.property}`.localeCompare(`${b.objectType}.${b.property}`),
    );
    const sortedInterfaces = [...affectedInterfaces].sort();
    const sortedFunctions = [...affectedFunctions].sort();
    const sortedActions = [...affectedActions].sort();
    const sortedAgentProfiles = [...affectedAgentProfiles].sort();
    const sortedProcesses = [...affectedProcesses].sort();
    const sortedDecisionPolicies = [...affectedDecisionPolicies].sort();

    const ontologyId = model.document.id;
    const ridSet = new Set<string>();
    for (const p of affectedProperties) ridSet.add(foundryPropertyRid(ontologyId, p.objectType, p.property));
    for (const dp of sortedDerivedProperties) ridSet.add(foundryDerivedPropertyRid(ontologyId, dp.objectType, dp.property));
    for (const ot of sortedObjectTypes) ridSet.add(foundryObjectTypeRid(ontologyId, ot));
    for (const lt of sortedLinkTypes) ridSet.add(foundryLinkTypeRid(ontologyId, lt));
    for (const os of affectedObjectSets) ridSet.add(foundryObjectSetRid(os.id));
    for (const q of affectedQueries) {
      if (q.kind === 'ontology_sql_function') ridSet.add(foundryQueryRid(ontologyId, q.id));
    }
    for (const ds of sortedDataSources) ridSet.add(foundryDataSourceRid(ontologyId, ds));
    for (const pid of sortedPipelineIds) ridSet.add(foundryPipelineRid(pid));
    for (const cid of sortedComputeEndpointIds) ridSet.add(foundryComputeEndpointRid(cid));
    for (const iface of sortedInterfaces) ridSet.add(foundryInterfaceRid(ontologyId, iface));
    for (const fn of sortedFunctions) ridSet.add(foundryFunctionRid(ontologyId, fn));
    for (const act of sortedActions) ridSet.add(foundryActionRid(ontologyId, act));
    for (const prof of sortedAgentProfiles) ridSet.add(foundryAgentProfileRid(ontologyId, prof));
    for (const proc of sortedProcesses) ridSet.add(foundryProcessRid(ontologyId, proc));
    for (const dp of sortedDecisionPolicies) ridSet.add(foundryDecisionPolicyRid(ontologyId, dp));
    for (const rule of affectedAutomationRules) ridSet.add(foundryAutomationRuleRid(rule.id));
    const affectedRids = [...ridSet].sort();

    const reportBody = {
      ontology: ontologyId,
      ontologyRelease: model.release,
      affectedProperties,
      affectedObjectTypes: sortedObjectTypes,
      affectedLinkTypes: sortedLinkTypes,
      affectedObjectSets,
      affectedQueries,
      affectedDataSources: sortedDataSources,
      affectedPipelineIds: sortedPipelineIds,
      affectedComputeEndpointIds: sortedComputeEndpointIds,
      affectedDerivedProperties: sortedDerivedProperties,
      affectedInterfaces: sortedInterfaces,
      affectedFunctions: sortedFunctions,
      affectedActions: sortedActions,
      affectedAgentProfiles: sortedAgentProfiles,
      affectedProcesses: sortedProcesses,
      affectedDecisionPolicies: sortedDecisionPolicies,
      affectedAutomationRules,
      affectedRids,
    };

    return {
      ...reportBody,
      impactDigest: digest(reportBody),
    };
  }

  /**
   * Dual-runs baseline and candidate pipelines in dry-run mode against the exact same fixed historical snapshots
   * and returns the deterministic per-object business diff without mutating live Ontology state.
   * Preserves the distinction between absent fields (omitted) and explicit `null` values.
   */
  async compareSampleBuilds(
    access: Access,
    baselineModel: PublishedOntology,
    candidateModel: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<SampleBuildDiff> {
    if (!this.pipelines) {
      throw new Conflict('compareSampleBuilds requires CandidateBundles to be constructed with pipelineOptions');
    }
    if (baselineModel.document.id !== candidateModel.document.id) {
      throw new Conflict(
        `Cannot compare pipelines from different ontologies (${baselineModel.document.id} vs ${candidateModel.document.id})`,
      );
    }
    const input = compareSampleBuildsSchema.parse(raw);
    const baseline = await this.pipelines.evaluateDryRun(access, baselineModel, input.baselinePipelineId, input.inputSnapshots, client);
    const candidate = await this.pipelines.evaluateDryRun(access, candidateModel, input.candidatePipelineId, input.inputSnapshots, client);

    const combinedClassification = combineClassification(baseline.outputClassification, candidate.outputClassification);
    access.requireDataClassification(combinedClassification);

    const baseSource = baselineModel.sources.get(baseline.pipeline.targetDatasource);
    const candSource = candidateModel.sources.get(candidate.pipeline.targetDatasource);
    if (!baseSource || !candSource) throw new NotFound('Datasource mapping is unavailable for sample comparison');
    if (baseSource.objectType !== candSource.objectType) {
      throw new Conflict(`Cannot compare pipelines targeting different object types (${baseSource.objectType} vs ${candSource.objectType})`);
    }

    // Preserve absent (omitted) vs explicit null to match Indexing / resolveObjectState semantics
    const projectRow = (sourceProps: Record<string, string>, data: Record<string, unknown>) => {
      const projected: Record<string, unknown> = {};
      for (const [field, path] of Object.entries(sourceProps).sort(([a], [b]) => a.localeCompare(b))) {
        const val = resolveSourcePath(data, path);
        if (val !== undefined) projected[field] = val;
      }
      return projected;
    };

    const baseMap = new Map<string, Record<string, unknown>>();
    for (const item of baseline.emitted) {
      baseMap.set(item.objectId, projectRow(baseSource.properties, item.data));
    }
    const candMap = new Map<string, Record<string, unknown>>();
    for (const item of candidate.emitted) {
      candMap.set(item.objectId, projectRow(candSource.properties, item.data));
    }

    const allIds = [...new Set([...baseMap.keys(), ...candMap.keys()])].sort();
    const allAdded: SampleBuildDiff['added'] = [];
    const allRemoved: SampleBuildDiff['removed'] = [];
    const allChanged: SampleBuildDiff['changed'] = [];
    let unchangedCount = 0;

    for (const objectId of allIds) {
      const before = baseMap.get(objectId);
      const after = candMap.get(objectId);
      if (!before && after) {
        allAdded.push({ objectId, after });
      } else if (before && !after) {
        allRemoved.push({ objectId, before });
      } else if (before && after) {
        const fields = [...new Set([...Object.keys(before), ...Object.keys(after)])].sort();
        const changedFields = fields.filter(f => {
          const inBefore = Object.hasOwn(before, f);
          const inAfter = Object.hasOwn(after, f);
          if (inBefore !== inAfter) return true;
          return digest(before[f]) !== digest(after[f]);
        });
        if (changedFields.length === 0) {
          unchangedCount += 1;
        } else {
          allChanged.push({ objectId, changedFields, before, after });
        }
      }
    }

    const diffDigest = digest({
      objectType: candSource.objectType,
      baselinePipelineId: input.baselinePipelineId,
      candidatePipelineId: input.candidatePipelineId,
      inputSnapshots: input.inputSnapshots,
      baselineEmitted: baseline.emittedRows,
      candidateEmitted: candidate.emittedRows,
      unchangedCount,
      added: allAdded,
      removed: allRemoved,
      changed: allChanged,
      quarantinedDelta: { baseline: baseline.quarantinedRows, candidate: candidate.quarantinedRows },
    });

    return {
      objectType: candSource.objectType,
      baselineEmitted: baseline.emittedRows,
      candidateEmitted: candidate.emittedRows,
      unchangedCount,
      totalAddedCount: allAdded.length,
      totalRemovedCount: allRemoved.length,
      totalChangedCount: allChanged.length,
      added: allAdded.slice(0, input.maxDiffExamples),
      removed: allRemoved.slice(0, input.maxDiffExamples),
      changed: allChanged.slice(0, input.maxDiffExamples),
      quarantinedDelta: { baseline: baseline.quarantinedRows, candidate: candidate.quarantinedRows },
      aborted: { baseline: baseline.aborted, candidate: candidate.aborted },
      outputClassification: combinedClassification,
      diffDigest,
    };
  }
}
