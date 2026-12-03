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
  foundryObjectTypeRid,
  foundryPipelineRid,
  foundryProcessRid,
  foundryPropertyRid,
  isValidMdnRid,
} from '../core/rid.js';
import { combineClassification, type Classification } from '../ontology/classification.js';
import { processLogTarget } from '../ontology/process-definition.js';
import type { DerivedExpression } from '../ontology/schema.js';
import { Access } from './access.js';
import type { Database, Sql } from './database.js';
import { resolveSourcePath } from './indexing.js';
import type { PublishedOntology } from './metadata.js';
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

export interface RequiredPolicySpec {
  policy: string;
  evaluatorKind?: EvaluatorKind;
}

/** A pending Solution upgrade may add requirements or specify a previously untyped evaluator. */
export function mergeBundlePolicies(current: readonly RequiredPolicySpec[], requested: readonly RequiredPolicySpec[]) {
  const merged = new Map(current.map(spec => [spec.policy, spec]));
  for (const spec of requested) {
    const prior = merged.get(spec.policy);
    if (prior?.evaluatorKind && spec.evaluatorKind && prior.evaluatorKind !== spec.evaluatorKind) {
      throw new Conflict(`Solution requires a conflicting evaluator kind for policy "${spec.policy}"`);
    }
    if (!prior?.evaluatorKind) merged.set(spec.policy, spec);
  }
  return [...merged.values()];
}

export const policyRequirementInputSchema = z.union([
  policyNameSchema.transform((policy): RequiredPolicySpec => ({ policy })),
  z.strictObject({
    policy: policyNameSchema,
    evaluatorKind: evaluatorKindSchema.optional(),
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
]);

export const externalArtifactRefSchema = z.strictObject({
  rid: z.string().min(1).max(320).refine(isValidMdnRid, 'Invalid MDN RID'),
  kind: externalArtifactKindSchema,
  version: z.string().min(1).max(128),
  digest: digestHexSchema,
});
export type ExternalArtifactRef = z.infer<typeof externalArtifactRefSchema>;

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
});

export const analyzeImpactSchema = z.strictObject({
  changedProperties: z.array(z.strictObject({
    objectType: z.string().min(1).max(120),
    property: z.string().min(1).max(120),
  })).max(100).default([]),
  sourceFields: z.array(z.string().min(1).max(256)).max(100).default([]),
  pipelineId: z.uuid().optional(),
  changedInterfaces: z.array(z.string().min(1).max(120)).max(100).default([]),
  changedFunctions: z.array(z.string().min(1).max(120)).max(100).default([]),
  changedActions: z.array(z.string().min(1).max(120)).max(100).default([]),
  changedComputeEndpoints: z.array(z.uuid()).max(50).default([]),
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
  recordedAt: string;
  expiresAt: string | null;
}

export interface ImpactReport {
  ontology: string;
  ontologyRelease: string;
  affectedProperties: { objectType: string; property: string }[];
  affectedObjectTypes: string[];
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
      recorded_at timestamptz NOT NULL DEFAULT now(),
      expires_at timestamptz
    );
    CREATE INDEX IF NOT EXISTS candidate_bundle_evaluations_lookup
      ON ${s}.candidate_bundle_evaluations (bundle_digest, policy, sequence DESC);
    CREATE TABLE IF NOT EXISTS ${s}.bundle_evaluation_policy (
      ontology text PRIMARY KEY,
      required_policies jsonb NOT NULL,
      updated_by text NOT NULL,
      updated_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE TABLE IF NOT EXISTS ${s}.bundle_activation_receipts (
      release text PRIMARY KEY REFERENCES ${s}.releases(digest),
      bundle_digest text NOT NULL REFERENCES ${s}.candidate_bundles(bundle_digest),
      projection_fingerprint text NOT NULL,
      verified_policies jsonb NOT NULL,
      activated_at timestamptz NOT NULL DEFAULT clock_timestamp()
    );
  `);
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
        out.push(kind ? { policy: pol, evaluatorKind: kind } : { policy: pol });
      }
    }
  }
  return out;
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
    recordedBy: String(row.recorded_by),
    recordedAt: new Date(String(row.recorded_at)).toISOString(),
    expiresAt: row.expires_at ? new Date(String(row.expires_at)).toISOString() : null,
  };
}

function resolveLinkedPathTarget(
  model: PublishedOntology,
  startType: string,
  path: readonly { link: string; as?: string }[],
): string | null {
  let current = startType;
  for (const step of path) {
    try {
      const nav = model.navigation(current, step.link, step.as ?? current);
      current = nav.target;
    } catch {
      return null;
    }
  }
  return current;
}

function derivedExprTouches(
  expr: DerivedExpression,
  currentType: string,
  model: PublishedOntology,
  typeSet: ReadonlySet<string>,
  propSet: ReadonlySet<string>,
): boolean {
  switch (expr.op) {
    case 'literal':
      return false;
    case 'property':
    case 'timeseries':
      return propSet.has(`${currentType}.${expr.property}`);
    case 'linked': {
      const targetType = resolveLinkedPathTarget(model, currentType, expr.path);
      if (!targetType) return false;
      return expr.property ? propSet.has(`${targetType}.${expr.property}`) : typeSet.has(targetType);
    }
    case 'add':
    case 'subtract':
    case 'multiply':
    case 'divide':
      return (
        derivedExprTouches(expr.left, currentType, model, typeSet, propSet)
        || derivedExprTouches(expr.right, currentType, model, typeSet, propSet)
      );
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
  workflowCache: Map<string, unknown>,
  client?: Sql,
): Promise<boolean> {
  if (!body || typeof body !== 'object') return false;
  const obj = body as Record<string, unknown>;
  const checkTypeName = (val: unknown) => typeof val === 'string' && (typeSet.has(val) || ifaceSet.has(val));
  const checkActionName = (val: unknown) => typeof val === 'string' && actionSet.has(val);

  if (checkTypeName(obj.objectType) || checkTypeName(obj.type)) return true;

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

  const { rows: [policyRow] } = await db.query<{ required_policies: unknown }>(
    `SELECT required_policies FROM ${db.schema}.bundle_evaluation_policy WHERE ontology=$1`,
    [model.document.id],
    client,
  );
  const requiredPolicies = normalizeRequiredPolicies(policyRow?.required_policies);
  if (requiredPolicies.length === 0 && !expectedBundleDigest) {
    return undefined;
  }

  const { rows: [bRow] } = expectedBundleDigest
    ? await db.query<Record<string, unknown>>(
        `SELECT * FROM ${db.schema}.candidate_bundles
         WHERE ontology=$1 AND ontology_release=$2 AND projection_fingerprint=$3 AND bundle_digest=$4 AND state <> 'superseded'
         LIMIT 1`,
        [model.document.id, model.release, projectionFingerprint, expectedBundleDigest],
        client,
      )
    : await db.query<Record<string, unknown>>(
        `SELECT * FROM ${db.schema}.candidate_bundles
         WHERE ontology=$1 AND ontology_release=$2 AND projection_fingerprint=$3 AND state <> 'superseded'
         ORDER BY sequence DESC
         LIMIT 1`,
        [model.document.id, model.release, projectionFingerprint],
        client,
      );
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

  // Fetch latest evaluation attestation per policy for this exact bundle_digest & owner
  const { rows: evalRows } = await db.query<Record<string, unknown>>(
    `SELECT DISTINCT ON (policy) policy, evaluator_kind, passed, expires_at, sequence
     FROM ${db.schema}.candidate_bundle_evaluations
     WHERE bundle_digest=$1 AND owner=$2
     ORDER BY policy, sequence DESC`,
    [bundle.bundleDigest, bundle.owner],
    client,
  );
  const latestByPolicy = new Map(evalRows.map(r => [String(r.policy), r]));
  const now = Date.now();
  const missingOrFailed: string[] = [];
  for (const req of requiredPolicies) {
    const latest = latestByPolicy.get(req.policy);
    if (!latest) {
      missingOrFailed.push(`${req.policy}:missing`);
    } else if (req.evaluatorKind && String(latest.evaluator_kind) !== req.evaluatorKind) {
      missingOrFailed.push(`${req.policy}:evaluator_mismatch`);
    } else if (latest.passed !== true) {
      missingOrFailed.push(`${req.policy}:failed`);
    } else if (latest.expires_at && Date.parse(String(latest.expires_at)) <= now) {
      missingOrFailed.push(`${req.policy}:expired`);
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
    [model.release, bundle.bundleDigest, projectionFingerprint, JSON.stringify(requiredPolicies.map(r => r.policy))],
    client,
  );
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
      normalized.push(req.evaluatorKind ? { policy: req.policy, evaluatorKind: req.evaluatorKind } : { policy: req.policy });
    }
    await this.db.query(
      `INSERT INTO ${this.db.schema}.bundle_evaluation_policy (ontology, required_policies, updated_by, updated_at)
       VALUES ($1,$2,$3,now())
       ON CONFLICT (ontology) DO UPDATE SET
         required_policies = excluded.required_policies,
         updated_by = excluded.updated_by,
         updated_at = now()`,
      [model.document.id, JSON.stringify(normalized), access.actorOwner],
      client,
    );
    return { ontology: model.document.id, requiredPolicies: normalized };
  }

  async getPolicy(access: Access, model: PublishedOntology, client?: Sql): Promise<RequiredPolicySpec[]> {
    access.require(model.document.id, 'view_definition', model.document.id);
    const { rows: [row] } = await this.db.query<{ required_policies: unknown }>(
      `SELECT required_policies FROM ${this.db.schema}.bundle_evaluation_policy WHERE ontology=$1`,
      [model.document.id],
      client,
    );
    return normalizeRequiredPolicies(row?.required_policies);
  }

  private async candidatePolicies(access: Access, model: PublishedOntology, bundleDigest: string, client?: Sql) {
    const current = await this.getPolicy(access, model, client);
    const { rows: [pending] } = await this.db.withOwner(access.actorOwner, () => this.db.query(
      `SELECT details->'requiredPolicies' AS policies FROM ${this.db.schema}.solution_installations
       WHERE owner=$1 AND ontology=$2 AND bundle_digest=$3 AND state='upgrade_prepared' ORDER BY sequence DESC LIMIT 1`,
      [access.principal.owner, model.document.id, bundleDigest], client,
    ));
    return mergeBundlePolicies(current, normalizeRequiredPolicies(pending?.policies));
  }

  async create(access: Access, model: PublishedOntology, raw: unknown, client?: Sql): Promise<CandidateBundleRecord> {
    const input = createCandidateBundleSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);

    if (input.ontologyRelease !== model.release) {
      throw new Conflict(`Bundle ontologyRelease (${input.ontologyRelease}) must match provided PublishedOntology (${model.release})`);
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
             WHERE id=$1 AND pipeline_id=$2 AND owner=$3 AND ontology=$4`,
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
    });
    const bundleDigest = digest(manifest);

    return this.db.withOwner(access.actorOwner, async () => {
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

      // Enforce required policy's configured evaluatorKind (and manage_definition for human_signoff)
      const requiredPolicies = await this.candidatePolicies(access, model, bundle.bundleDigest, tx);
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

      const { rows: [evalRow] } = await this.db.query(
        `INSERT INTO ${this.db.schema}.candidate_bundle_evaluations
          (id, bundle_digest, owner, ontology, policy, evaluator_kind, eval_suite_digest, passed, checks, summary, recorded_by, expires_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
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
          input.expiresAt ?? null,
        ],
        tx,
      );

      // Recompute bundle state against ontology bundle_evaluation_policy
      let nextState: CandidateBundleRecord['state'] = input.passed ? 'evaluated' : 'draft';
      if (requiredPolicies.length > 0) {
        const gate = await this.evaluateGateInternal(bundle.bundleDigest, scopeOwner, requiredPolicies, tx);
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
    bundleDigest: string,
    owner: string,
    requiredPolicies: readonly RequiredPolicySpec[],
    client?: Sql,
  ): Promise<{
    passed: boolean;
    policies: {
      policy: string;
      status: 'passed' | 'failed' | 'missing' | 'expired' | 'evaluator_mismatch';
      evaluation?: BundleEvaluationRecord;
    }[];
  }> {
    const { rows } = await this.db.query<Record<string, unknown>>(
      `SELECT DISTINCT ON (policy) *
       FROM ${this.db.schema}.candidate_bundle_evaluations
       WHERE bundle_digest=$1 AND owner=$2
       ORDER BY policy, sequence DESC`,
      [bundleDigest, owner],
      client,
    );
    const latestByPolicy = new Map(rows.map(r => [String(r.policy), mapEvalRow(r)]));
    const now = Date.now();
    const policies = requiredPolicies.map(req => {
      const latest = latestByPolicy.get(req.policy);
      if (!latest) return { policy: req.policy, status: 'missing' as const };
      if (req.evaluatorKind && latest.evaluatorKind !== req.evaluatorKind) {
        return { policy: req.policy, status: 'evaluator_mismatch' as const, evaluation: latest };
      }
      if (!latest.passed) return { policy: req.policy, status: 'failed' as const, evaluation: latest };
      if (latest.expiresAt && Date.parse(latest.expiresAt) <= now) {
        return { policy: req.policy, status: 'expired' as const, evaluation: latest };
      }
      return { policy: req.policy, status: 'passed' as const, evaluation: latest };
    });
    return {
      passed: policies.every(p => p.status === 'passed'),
      policies,
    };
  }

  async evaluateGate(
    access: Access,
    model: PublishedOntology,
    bundleDigest: string,
    overrideRequiredPolicies?: readonly (string | RequiredPolicySpec)[],
    client?: Sql,
  ): Promise<{
    bundleDigest: string;
    passed: boolean;
    policies: {
      policy: string;
      status: 'passed' | 'failed' | 'missing' | 'expired' | 'evaluator_mismatch';
      evaluation?: BundleEvaluationRecord;
    }[];
  }> {
    const bundle = await this.get(access, model, bundleDigest, client);
    const required = overrideRequiredPolicies
      ? normalizeRequiredPolicies(overrideRequiredPolicies)
      : await this.candidatePolicies(access, model, bundleDigest, client);
    const result = await this.db.withOwner(access.actorOwner, () =>
      this.evaluateGateInternal(bundle.bundleDigest, bundle.owner, required, client),
    );
    return { bundleDigest: bundle.bundleDigest, ...result };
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

    // 3. Exact AST walk over resolved derived properties to fixed point (handles inherited Shared Properties & interface aliases)
    const affectedDerivedMap = new Map<string, { objectType: string; property: string }>();
    let derivedChanged = true;
    while (derivedChanged) {
      derivedChanged = false;
      for (const ot of doc.objectTypes) {
        for (const [propName, propDef] of Object.entries(ot.properties)) {
          if (!propDef.derived) continue;
          const key = `${ot.apiName}.${propName}`;
          if (affectedDerivedMap.has(key)) continue;
          if (derivedExprTouches(propDef.derived, ot.apiName, model, typeSet, propSet)) {
            affectedDerivedMap.set(key, { objectType: ot.apiName, property: propName });
            typeSet.add(ot.apiName);
            propSet.add(key);
            derivedChanged = true;
          }
        }
      }
    }

    // 4. Match Interfaces implemented by affected ObjectTypes (and transitive extends parents)
    const affectedInterfaces = new Set<string>(input.changedInterfaces);
    for (const ot of doc.objectTypes) {
      if (!typeSet.has(ot.apiName)) continue;
      for (const [ifaceName, mapping] of Object.entries(ot.interfaces ?? {})) {
        const mapsAffectedProp = Object.values(mapping.properties).some(p => propSet.has(`${ot.apiName}.${p}`));
        if (mapsAffectedProp || Object.keys(mapping.properties).length === 0) {
          affectedInterfaces.add(ifaceName);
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
        const touchesDs = deps?.dataSources?.some(d => affectedDataSources.has(d));
        const touchesFn = deps?.functions?.some(f => affectedFunctions.has(f));
        const touchesAct = deps?.actions?.some(a => affectedActions.has(a));
        if (touchesObject || touchesIface || touchesDs || touchesFn || touchesAct) {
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
            return typeSet.has(rule.from.type) || typeSet.has(rule.to.type);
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
                return typeSet.has(rule.from.type) || typeSet.has(rule.to.type);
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

    // 6. Match AgentProfiles referencing any affected ObjectType, Interface, Function, Action, or DataSource
    const affectedAgentProfiles = new Set<string>();
    for (const prof of doc.agentProfiles ?? []) {
      const hitsObj = prof.objects?.some(o => typeSet.has(o));
      const hitsIface = prof.interfaces?.some(i => affectedInterfaces.has(i));
      const hitsFn = prof.functions?.some(fn => affectedFunctions.has(fn));
      const hitsAct = prof.actions?.some(a => affectedActions.has(a));
      const hitsSrc = prof.sources?.some(s => affectedDataSources.has(s));
      const hitsInst = prof.instructions?.some(
        inst => (inst.action && affectedActions.has(inst.action)) || (inst.function && affectedFunctions.has(inst.function)),
      );
      if (hitsObj || hitsIface || hitsFn || hitsAct || hitsSrc || hitsInst) {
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
      const aggregatesAffectedProp = [ot.machinery.metrics?.node, ot.machinery.metrics?.edge].some(m => {
        if (!m || m.aggregation.op === 'count') return false;
        return Boolean(target && propSet.has(`${target.objectType}.${m.aggregation.property}`));
      });
      if (typeSet.has(ot.apiName) || tracksAffectedType || tracksAffectedProp || usesAffectedAction || aggregatesAffectedProp) {
        affectedProcesses.add(ot.apiName);
      }
    }

    // 8. Match DecisionPolicies referencing affected types, sources, functions, or processes
    const affectedDecisionPolicies = new Set<string>();
    for (const dp of doc.decisionPolicies ?? []) {
      if (
        typeSet.has(dp.decisionType)
        || typeSet.has(dp.observationType)
        || (dp.observationSource && affectedDataSources.has(dp.observationSource))
        || affectedFunctions.has(dp.matchFunction)
        || (dp.evaluateOutcomeFunction && affectedFunctions.has(dp.evaluateOutcomeFunction))
        || (dp.autoObserve && affectedProcesses.has(dp.autoObserve.process))
      ) {
        affectedDecisionPolicies.add(dp.apiName);
      }
    }

    // 9. Match persisted Automate object_rules (including resolving saved workflow UUIDs)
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
