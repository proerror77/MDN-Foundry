import { randomUUID } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { isAbsolute } from 'node:path';
import { z } from 'zod';
import { Conflict, InvalidInput, NotFound, digest, requireScope } from '../core/identity.js';
import { Ontology } from '../ontology/model.js';
import { ontologyName, type OntologyDocument } from '../ontology/schema.js';
import { evaluationActor, readSolutionEvaluationGuard, requireSolutionEvidence, solutionEvaluationGuard, staleEvidence, type SolutionEvaluationGuard } from './solution-evaluation-evidence.js';
import { lockRuntimeSuccessors, migrationGuard, retirePrepared, verifiedApproval } from './solution-alignment-successors.js';
import { residentSuccessor, residentApproval, lockResidentChain, type ResidentSuccessor } from './resident-alignment.js';
import { Access, resource } from './access.js';
import {
  CandidateBundles,
  computeEffectivePolicyDigest,
  mergeBundlePolicies,
  requireBundleEvaluation,
  policyRequirementInputSchema,
  type CandidateBundleRecord,
  type RequiredPolicySpec,
} from './candidate-bundles.js';
import {
  DataConnections,
  registerDataConnectionSchema,
  type DataConnectionOptions,
  type DataConnectionRecord,
} from './data-connections.js';
import type { Database, Sql } from './database.js';
import type { ReviewedDwellContinuity } from './reviewed-dwell.js';
import type { Bindings, Metadata } from './metadata.js';
import type { PublishedOntology } from './published-ontology.js';
import { ontologyPackageSchema } from './ontology-packages.js';
import { organizationIdSchema } from './organizations.js';
import {
  Pipelines,
  pipelineDefinitionBodySchema,
  registerPipelineSchema,
  type PipelineDefinitionRecord,
  type PipelinesOptions,
} from './pipelines.js';

/**
 * Multi-Customer Parameterized Solution Packaging & Isolated Installation (D4a / Foundry Marketplace semantics).
 *
 * Reference:
 * - Palantir Foundry Marketplace Overview: https://www.palantir.com/docs/foundry/marketplace/overview
 *
 * Design boundary:
 * - A `SolutionPackage` (`mdn-solution-package-v1`) bundles an immutable `eigos-ontology-package-v1` document,
 *   declared installation parameters, reusable D1 pipeline templates, declarative workbench view specs, and
 *   mandatory D2 evaluation policies under a canonical SHA-256 `packageDigest`.
 * - Installing the same SolutionPackage into two or more isolated customer environments (separate DB schemas or
 *   separate `Organizations` partitions) requires only a customer-specific `SolutionOverlay` (`mdn-solution-overlay-v1`)
 *   supplying parameter values, customer data connections (with secret refs, never raw secrets), datasource property
 *   path overrides, and pipeline column/connection overrides.
 * - Customer overlays are monotonic on security/governance: they may add required D2 policies but cannot remove or
 *   weaken mandatory policies declared by the SolutionPackage.
 * - Upgrades prepare a candidate Ontology release and D2 `CandidateBundle` (binding `solutionConfigDigest` + new
 *   pipelines) so activation flows through Foundry's existing synchronous `Metadata.activate()` gate.
 */

const slugSchema = z.string().regex(/^[a-z0-9][a-z0-9_-]{0,63}$/);
const semverSchema = z.string().regex(/^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-[A-Za-z0-9.-]+)?$/);
const digestHexSchema = z.string().regex(/^[a-f0-9]{64}$/);
const paramNameSchema = z.string().regex(/^[A-Za-z][A-Za-z0-9_.-]{0,63}$/);
const scalarParamValueSchema = z.union([z.string().max(500), z.number().finite(), z.boolean()]);

export const solutionParameterSpecSchema = z.strictObject({
  name: paramNameSchema,
  kind: z.enum(['string', 'number', 'boolean', 'connection_ref', 'secret_ref']),
  required: z.boolean().default(true),
  default: scalarParamValueSchema.optional(),
  description: z.string().min(1).max(300),
});

export const solutionPipelineTemplateSchema = z.strictObject({
  alias: z.string().regex(/^[a-zA-Z][a-zA-Z0-9_-]{0,63}$/),
  name: z.string().min(1).max(80),
  version: z.string().min(1).max(64),
  targetDatasource: ontologyName,
  definition: pipelineDefinitionBodySchema,
});

export const solutionViewSpecSchema = z.strictObject({
  id: slugSchema,
  title: z.string().min(1).max(120),
  kind: z.enum(['list', 'detail', 'action_form', 'approval_queue', 'metric', 'widget']),
  widget: z.strictObject({
    name: slugSchema,
    bindings: z.record(ontologyName, ontologyName),
    refreshSeconds: z.number().int().min(5).max(300).optional(),
  }).optional(),
  objectType: ontologyName,
  action: ontologyName.optional(),
  columns: z.array(ontologyName).max(32).optional(),
  where: z.record(ontologyName, z.union([z.string(), z.number(), z.boolean(), z.null()])).optional(),
}).refine(view => {
  if (view.kind !== 'widget') return !view.widget;
  if (!view.widget || view.action || !view.columns?.length) return false;
  const fields = Object.values(view.widget.bindings);
  return fields.length > 0 && fields.length <= 32 && fields.every(field => view.columns!.includes(field));
}, 'A widget needs a trusted name and bindings to declared columns, without an inline Action');

export const solutionPackageInputSchema = z.strictObject({
  solutionId: slugSchema,
  version: semverSchema,
  description: z.string().min(1).max(1000),
  ontologyPackage: ontologyPackageSchema,
  parameters: z.array(solutionParameterSpecSchema).max(64).default([]),
  pipelineTemplates: z.array(solutionPipelineTemplateSchema).max(32).default([]),
  requiredPolicies: z.array(policyRequirementInputSchema).max(32).default([]),
  views: z.array(solutionViewSpecSchema).max(64).default([]),
});

export const solutionPackageSchema = z.strictObject({
  format: z.literal('mdn-solution-package-v1'),
  solutionId: slugSchema,
  version: semverSchema,
  description: z.string().min(1).max(1000),
  ontologyPackage: ontologyPackageSchema,
  parameters: z.array(solutionParameterSpecSchema).max(64),
  pipelineTemplates: z.array(solutionPipelineTemplateSchema).max(32),
  requiredPolicies: z.array(z.strictObject({
    policy: z.string().min(1).max(80),
    evaluatorKind: z.enum(['pipeline_diff', 'agent_eval', 'static_check', 'human_signoff']).optional(),
  })).max(32),
  views: z.array(solutionViewSpecSchema).max(64),
  packageDigest: digestHexSchema,
});

export type SolutionPackage = z.infer<typeof solutionPackageSchema>;

export const pipelineInputOverrideSchema = z.strictObject({
  /** Maps a template input alias to a customer-registered connectionName. */
  connectionNames: z.record(z.string().min(1).max(64), z.string().min(1).max(80)).default({}),
  /** Maps customer raw source column names -> template expected column names (prepended as a normalize step). */
  columnMappings: z.record(z.string().min(1).max(128), z.string().min(1).max(128)).default({}),
});

export const solutionOverlaySchema = z.strictObject({
  format: z.literal('mdn-solution-overlay-v1'),
  customerId: slugSchema,
  organizationId: organizationIdSchema.optional(),
  /** Optional customer-specific Ontology ID when multiple organizations share a PostgreSQL schema. */
  ontologyId: ontologyName.optional(),
  parameters: z.record(paramNameSchema, scalarParamValueSchema).default({}),
  dataConnections: z.array(registerDataConnectionSchema).max(64).default([]),
  datasourcePropertyOverrides: z.record(ontologyName, z.record(ontologyName, z.string().min(1).max(256))).default({}),
  pipelineInputOverrides: z.record(z.string().min(1).max(64), pipelineInputOverrideSchema).default({}),
  extraRequiredPolicies: z.array(policyRequirementInputSchema).max(32).default([]),
});

/**
 * Pre-substitution overlay schema that permits `{{param}}` / `{ $param }` placeholders inside
 * `ontologyId`, `dataConnections`, `datasourcePropertyOverrides`, and `pipelineInputOverrides`
 * before final strict validation through `solutionOverlaySchema`.
 */
const rawSolutionOverlaySchema = z.strictObject({
  format: z.literal('mdn-solution-overlay-v1'),
  customerId: slugSchema,
  organizationId: organizationIdSchema.optional(),
  ontologyId: z.string().min(1).max(256).optional(),
  parameters: z.record(paramNameSchema, scalarParamValueSchema).default({}),
  dataConnections: z.array(z.record(z.string(), z.unknown())).max(64).default([]),
  datasourcePropertyOverrides: z.record(ontologyName, z.record(ontologyName, z.string().min(1).max(256))).default({}),
  pipelineInputOverrides: z.record(z.string().min(1).max(64), pipelineInputOverrideSchema).default({}),
  extraRequiredPolicies: z.array(policyRequirementInputSchema).max(32).default([]),
});

export type SolutionOverlay = z.infer<typeof solutionOverlaySchema>;

export interface ResolvedCustomerSolution {
  solutionId: string;
  solutionVersion: string;
  packageDigest: string;
  customerId: string;
  organizationId: string | null;
  overlayDigest: string;
  solutionConfigDigest: string;
  resolvedParameters: Record<string, string | number | boolean>;
  resolvedDocument: OntologyDocument;
  resolvedOntologyDigest: string;
  dataConnections: z.output<typeof registerDataConnectionSchema>[];
  pipelines: {
    alias: string;
    name: string;
    version: string;
    targetDatasource: string;
    definition: z.output<typeof pipelineDefinitionBodySchema>;
  }[];
  requiredPolicies: RequiredPolicySpec[];
  views: z.output<typeof solutionViewSpecSchema>[];
}

export const alignSolutionInstallationSchema = z.strictObject({
  installationId: z.uuid(),
  expectedInstallationRelease: digestHexSchema,
  expectedLiveRelease: digestHexSchema,
  expectedLiveRuntimeId: digestHexSchema,
  package: z.record(z.string(), z.unknown()),
  overlay: z.record(z.string(), z.unknown()),
});

export const alignmentMigrationSchema = alignSolutionInstallationSchema.extend({
  expectedAlignmentRelease: digestHexSchema,
  expectedAlignmentBundleDigest: digestHexSchema,
  expectedReleaseChain: z.array(digestHexSchema).min(2).max(128),
  newEvaluationGuard: solutionEvaluationGuard.optional(),
  prepared: z.strictObject({
    installationId: z.uuid(), release: digestHexSchema, bundleDigest: digestHexSchema, expectedEvaluationPlanDigest: digestHexSchema,
  }),
  archiveDigest: digestHexSchema,
  changeRequestId: z.uuid(),
  planDigest: digestHexSchema,
  reason: z.string().trim().min(1).max(1000),
});
const alignmentMigration = alignmentMigrationSchema;

export type AlignmentMigration = z.infer<typeof alignmentMigration>;

const solutionRollbackRequestSchema = z.object({
  installationId: z.uuid(),
  expectedRelease: digestHexSchema,
  expectedBundleDigest: digestHexSchema,
  targetRelease: digestHexSchema,
  expectedRuntimeId: digestHexSchema,
});
export const prepareSolutionRollbackSchema = z.strictObject(solutionRollbackRequestSchema.shape)
  .extend(solutionEvaluationGuard.partial().shape);

type SolutionRollbackRequest = z.infer<typeof solutionRollbackRequestSchema>;

interface SolutionAlignmentReceipt {
  installationId: string;
  owner: string;
  ontology: string;
  customerId: string;
  solutionId: string;
  originalRelease: string;
  originalBundleDigest: string;
  ontologyRelease: string;
  bundleDigest: string;
  definitionDigest: string;
  runtimeId: string;
  version: string;
  packageDigest: string;
  solutionConfigDigest: string;
  alignedBy: string;
  alignedAt: string;
}

export interface SolutionInstallationRecord {
  id: string;
  sequence: number;
  owner: string;
  customerId: string;
  ontology: string;
  solutionId: string;
  solutionVersion: string;
  packageDigest: string;
  overlayDigest: string;
  solutionConfigDigest: string;
  ontologyRelease: string;
  bundleDigest: string | null;
  state: 'installed' | 'upgrade_prepared' | 'superseded';
  details: {
    parameters: Record<string, string | number | boolean>;
    connectionNames: string[];
    baseInstallationId?: string;
    alignmentBundleDigest?: string;
    evaluationGuard?: SolutionEvaluationGuard;
    evaluationActivation?: { actor: string; evidenceIds: string[] };
    rollback?: {
      request: SolutionRollbackRequest;
      targetInstallationId: string;
      targetBundleDigest: string;
      targetDefinitionDigest: string;
      targetPackageDigest: string;
      sourceDefinitionDigest: string;
      sourceRuntimeId: string;
      sourcePackageDigest: string;
      historicalRuntimeId: string;
      restorePolicies?: boolean;
      previousRequiredPolicies?: RequiredPolicySpec[];
    };
    requiredPolicies?: RequiredPolicySpec[];
    previousRequiredPolicies?: RequiredPolicySpec[];
    connectionSpecs?: z.output<typeof registerDataConnectionSchema>[];
    previousConnectionSpecs?: z.output<typeof registerDataConnectionSchema>[];
    stagedConnectionBaselines?: Record<string, string>;
    stagedConnections?: z.output<typeof registerDataConnectionSchema>[];
    stagedPipelines?: {
      alias: string;
      spec: z.output<typeof registerPipelineSchema>;
      definitionDigest: string;
    }[];
    pipelines: Record<string, { pipelineId: string; version: string; definitionDigest: string }>;
    views: z.output<typeof solutionViewSpecSchema>[];
  };
  installedBy: string;
  installedAt: string;
}

function boundedPipelineName(templateName: string, customerId: string): string {
  const direct = `${templateName}-${customerId}`;
  if (direct.length <= 80) return direct;
  const suffix = digest([templateName, customerId]).slice(0, 12);
  return `${templateName.slice(0, 48)}-${customerId.slice(0, 17)}-${suffix}`;
}

function serializePolicyInputs(policies: readonly RequiredPolicySpec[]): (string | { policy: string; evaluatorKind: RequiredPolicySpec['evaluatorKind'] })[] {
  return policies.map(p => (p.evaluatorKind ? { policy: p.policy, evaluatorKind: p.evaluatorKind } : p.policy));
}

function connectionConfigDigest(conn: z.output<typeof registerDataConnectionSchema>): string {
  return digest({
    kind: conn.kind,
    datasource: conn.datasource ?? null,
    config: conn.config,
    secretRef: conn.secretRef ?? null,
    classification: conn.classification,
    syncMode: conn.syncMode,
    watermarkColumn: conn.watermarkColumn ?? null,
  });
}

function existingConnectionConfigDigest(existing: DataConnectionRecord): string {
  return digest({
    kind: existing.kind,
    datasource: existing.datasource,
    config: existing.config,
    secretRef: existing.secretRef,
    classification: existing.classification,
    syncMode: existing.syncMode,
    watermarkColumn: existing.watermarkColumn,
  });
}

function connectionRecordToSpec(existing: DataConnectionRecord): z.output<typeof registerDataConnectionSchema> {
  return registerDataConnectionSchema.parse({
    name: existing.name,
    kind: existing.kind,
    ...(existing.datasource ? { datasource: existing.datasource } : {}),
    config: existing.config,
    ...(existing.secretRef ? { secretRef: existing.secretRef } : {}),
    classification: existing.classification,
    syncMode: existing.syncMode,
    ...(existing.watermarkColumn ? { watermarkColumn: existing.watermarkColumn } : {}),
  });
}

const WHOLE_PARAM_PLACEHOLDER_RE = /^\{\{\s*([A-Za-z0-9_.-]+)\s*\}\}$/;
const INLINE_PARAM_PLACEHOLDER_RE = /\{\{\s*([A-Za-z0-9_.-]+)\s*\}\}/g;

function resolveParamPlaceholder(
  name: string,
  resolvedParameters: Record<string, string | number | boolean>,
  declaredSpecs: ReadonlyMap<string, z.output<typeof solutionParameterSpecSchema>>,
): string | number | boolean {
  if (!declaredSpecs.has(name)) {
    throw new InvalidInput(`Unknown solution parameter reference "${name}"`);
  }
  if (!Object.hasOwn(resolvedParameters, name)) {
    throw new InvalidInput(`Unresolved solution parameter "${name}" referenced in template`);
  }
  return resolvedParameters[name]!;
}

/**
 * Recursively substitutes validated solution parameters into strings (`{{param}}` whole-value typed
 * or inline string interpolation) and structured parameter bindings (`{ $param: "param" }`).
 */
function substituteSolutionParameters<T>(
  value: T,
  resolvedParameters: Record<string, string | number | boolean>,
  declaredSpecs: ReadonlyMap<string, z.output<typeof solutionParameterSpecSchema>>,
): T {
  if (typeof value === 'string') {
    const whole = WHOLE_PARAM_PLACEHOLDER_RE.exec(value);
    if (whole) {
      return resolveParamPlaceholder(whole[1]!, resolvedParameters, declaredSpecs) as T;
    }
    if (value.includes('{{')) {
      return value.replace(INLINE_PARAM_PLACEHOLDER_RE, (_, name: string) =>
        String(resolveParamPlaceholder(name, resolvedParameters, declaredSpecs)),
      ) as T;
    }
    return value;
  }
  if (Array.isArray(value)) {
    return value.map(item => substituteSolutionParameters(item, resolvedParameters, declaredSpecs)) as T;
  }
  if (value && typeof value === 'object') {
    const record = value as Record<string, unknown>;
    const keys = Object.keys(record);
    if (keys.length === 1 && keys[0] === '$param' && typeof record.$param === 'string') {
      return resolveParamPlaceholder(record.$param, resolvedParameters, declaredSpecs) as T;
    }
    const out: Record<string, unknown> = {};
    for (const key of keys) {
      out[key] = substituteSolutionParameters(record[key], resolvedParameters, declaredSpecs);
    }
    return out as T;
  }
  return value;
}

function checkParamValueKind(name: string, kind: z.output<typeof solutionParameterSpecSchema>['kind'], value: unknown): void {
  switch (kind) {
    case 'string':
      if (typeof value !== 'string') throw new InvalidInput(`Parameter "${name}" must be a string`);
      return;
    case 'connection_ref':
    case 'secret_ref':
      if (typeof value !== 'string' || value.trim().length === 0) {
        throw new InvalidInput(`Parameter "${name}" (${kind}) must be a non-empty string reference`);
      }
      return;
    case 'number':
      if (typeof value !== 'number' || !Number.isFinite(value)) throw new InvalidInput(`Parameter "${name}" must be a finite number`);
      return;
    case 'boolean':
      if (typeof value !== 'boolean') throw new InvalidInput(`Parameter "${name}" must be a boolean`);
      return;
  }
}

function computePackageDigest(payload: Omit<SolutionPackage, 'packageDigest'>): string {
  return digest({
    format: payload.format,
    solutionId: payload.solutionId,
    version: payload.version,
    description: payload.description,
    ontologyPackage: {
      format: payload.ontologyPackage.format,
      ontology: payload.ontologyPackage.ontology,
      version: payload.ontologyPackage.version,
      digest: payload.ontologyPackage.digest,
    },
    parameters: payload.parameters,
    pipelineTemplates: payload.pipelineTemplates,
    requiredPolicies: payload.requiredPolicies,
    views: payload.views,
  });
}

function validateSolutionViews(model: Ontology, views: SolutionPackage['views']): void {
  const viewIds = new Set<string>();
  for (const view of views) {
    if (viewIds.has(view.id)) throw new InvalidInput(`Duplicate view id "${view.id}"`);
    viewIds.add(view.id);
    const ot = model.objects.get(view.objectType);
    if (!ot) throw new InvalidInput(`View "${view.id}" references unknown ObjectType "${view.objectType}"`);
    if (view.kind === 'action_form' && !view.action) {
      throw new InvalidInput(`Action form "${view.id}" requires an Action`);
    }
    if (view.action && !model.actions.has(view.action)) {
      throw new InvalidInput(`View "${view.id}" references unknown Action "${view.action}"`);
    }
    for (const col of [...(view.columns ?? []), ...Object.keys(view.where ?? {})]) {
      if (!ot.properties[col]) {
        throw new InvalidInput(`View "${view.id}" references unknown property "${view.objectType}.${col}"`);
      }
    }
  }
}

/**
 * Deterministically validates and seals an immutable `SolutionPackage` (`mdn-solution-package-v1`)
 * that can be installed across multiple isolated customer environments.
 */
export function packageSolution(raw: unknown): SolutionPackage {
  const input = solutionPackageInputSchema.parse(raw);

  // Verify embedded ontologyPackage identity and compile Ontology
  const model = new Ontology(input.ontologyPackage.document);
  if (
    input.ontologyPackage.ontology !== model.document.id
    || input.ontologyPackage.version !== model.document.version
    || input.ontologyPackage.digest !== model.digest
  ) {
    throw new Conflict('Embedded ontologyPackage identity or digest does not match its document');
  }

  // Validate unique parameter names and default value types
  const paramNames = new Set<string>();
  for (const param of input.parameters) {
    if (paramNames.has(param.name)) throw new InvalidInput(`Duplicate solution parameter "${param.name}"`);
    paramNames.add(param.name);
    if (param.default !== undefined) {
      checkParamValueKind(param.name, param.kind, param.default);
    }
  }

  // Validate pipeline templates against Ontology dataSources
  const templateAliases = new Set<string>();
  for (const tpl of input.pipelineTemplates) {
    if (templateAliases.has(tpl.alias)) throw new InvalidInput(`Duplicate pipeline template alias "${tpl.alias}"`);
    templateAliases.add(tpl.alias);
    if (!model.sources.has(tpl.targetDatasource)) {
      throw new InvalidInput(`Pipeline template "${tpl.alias}" targets unknown DataSource "${tpl.targetDatasource}"`);
    }
  }

  // Validate requiredPolicies uniqueness
  const normalizedPolicies: RequiredPolicySpec[] = [];
  const policyNames = new Set<string>();
  for (const pol of input.requiredPolicies) {
    if (policyNames.has(pol.policy)) throw new InvalidInput(`Duplicate required policy "${pol.policy}"`);
    policyNames.add(pol.policy);
    normalizedPolicies.push(pol.evaluatorKind ? { policy: pol.policy, evaluatorKind: pol.evaluatorKind } : { policy: pol.policy });
  }

  validateSolutionViews(model, input.views);

  const unsigned: Omit<SolutionPackage, 'packageDigest'> = {
    format: 'mdn-solution-package-v1',
    solutionId: input.solutionId,
    version: input.version,
    description: input.description,
    ontologyPackage: input.ontologyPackage,
    parameters: input.parameters,
    pipelineTemplates: input.pipelineTemplates,
    requiredPolicies: normalizedPolicies,
    views: input.views,
  };
  return {
    ...unsigned,
    packageDigest: computePackageDigest(unsigned),
  };
}

/**
 * Pure deterministic resolver that combines an immutable `SolutionPackage` with a customer-specific
 * `SolutionOverlay` to produce the customer's concrete Ontology document, D1 pipelines, merged D2
 * activation policies, and canonical `solutionConfigDigest` (ready for D2 `CandidateBundles`).
 */
export function resolveSolutionForCustomer(rawPkg: unknown, rawOverlay: unknown): ResolvedCustomerSolution {
  const pkg = solutionPackageSchema.parse(rawPkg);
  const { packageDigest, ...unsigned } = pkg;
  if (computePackageDigest(unsigned) !== packageDigest) {
    throw new Conflict('Solution package digest integrity mismatch');
  }
  const baseModel = new Ontology(pkg.ontologyPackage.document);
  if (baseModel.digest !== pkg.ontologyPackage.digest) {
    throw new Conflict('Solution ontology package digest integrity mismatch');
  }

  const rawOverlayParsed = rawSolutionOverlaySchema.parse(rawOverlay);

  // 1. Validate & resolve parameters (reject undeclared keys, enforce required & types)
  const specByName = new Map(pkg.parameters.map(p => [p.name, p]));
  for (const suppliedKey of Object.keys(rawOverlayParsed.parameters)) {
    if (!specByName.has(suppliedKey)) {
      throw new InvalidInput(`Unknown overlay parameter "${suppliedKey}" not declared by solution ${pkg.solutionId}`);
    }
  }
  const resolvedParameters: Record<string, string | number | boolean> = {};
  for (const spec of pkg.parameters) {
    const val = rawOverlayParsed.parameters[spec.name] !== undefined ? rawOverlayParsed.parameters[spec.name] : spec.default;
    if (val === undefined) {
      if (spec.required) throw new InvalidInput(`Missing required solution parameter "${spec.name}"`);
      continue;
    }
    checkParamValueKind(spec.name, spec.kind, val);
    resolvedParameters[spec.name] = val;
  }

  // Substitute validated parameters into overlay templates before strict schema validation
  const overlay = solutionOverlaySchema.parse({
    ...rawOverlayParsed,
    ...(rawOverlayParsed.ontologyId !== undefined
      ? { ontologyId: substituteSolutionParameters(rawOverlayParsed.ontologyId, resolvedParameters, specByName) }
      : {}),
    dataConnections: rawOverlayParsed.dataConnections.map(conn =>
      substituteSolutionParameters(structuredClone(conn), resolvedParameters, specByName),
    ),
    datasourcePropertyOverrides: substituteSolutionParameters(
      structuredClone(rawOverlayParsed.datasourcePropertyOverrides),
      resolvedParameters,
      specByName,
    ),
    pipelineInputOverrides: substituteSolutionParameters(
      structuredClone(rawOverlayParsed.pipelineInputOverrides),
      resolvedParameters,
      specByName,
    ),
  });

  // 2. Apply validated parameter substitution, optional ontologyId override, and datasourcePropertyOverrides
  const resolvedDoc: OntologyDocument = substituteSolutionParameters(
    structuredClone(pkg.ontologyPackage.document),
    resolvedParameters,
    specByName,
  );
  if (overlay.ontologyId) {
    resolvedDoc.id = overlay.ontologyId;
  }
  for (const [dsName, propOverrides] of Object.entries(overlay.datasourcePropertyOverrides)) {
    const ds = resolvedDoc.dataSources.find(d => d.apiName === dsName);
    if (!ds) throw new InvalidInput(`Datasource override targets unknown DataSource "${dsName}"`);
    for (const [propName, sourcePath] of Object.entries(propOverrides)) {
      if (!Object.hasOwn(ds.properties, propName)) {
        throw new InvalidInput(`Datasource override targets unknown property "${dsName}.${propName}"`);
      }
      ds.properties[propName] = sourcePath;
    }
  }
  const resolvedOntology = new Ontology(resolvedDoc);
  const resolvedViews = pkg.views.map(v =>
    solutionViewSpecSchema.parse(substituteSolutionParameters(structuredClone(v), resolvedParameters, specByName)),
  );
  validateSolutionViews(resolvedOntology, resolvedViews);

  // 3. Validate customer connections (already parameter-substituted above) and enforce unique names
  const resolvedConnections = overlay.dataConnections.map(conn => structuredClone(conn));
  const connectionNames = new Set<string>();
  for (const conn of resolvedConnections) {
    if (connectionNames.has(conn.name)) {
      throw new InvalidInput(`Duplicate customer dataConnection name "${conn.name}"`);
    }
    if (conn.datasource && !resolvedOntology.sources.has(conn.datasource)) {
      throw new InvalidInput(`Customer connection "${conn.name}" targets unknown DataSource "${conn.datasource}"`);
    }
    connectionNames.add(conn.name);
  }

  // 4. Resolve pipeline templates with parameter substitution + customer connection & column mapping overrides
  const templateAliases = new Set(pkg.pipelineTemplates.map(t => t.alias));
  for (const overrideAlias of Object.keys(overlay.pipelineInputOverrides)) {
    if (!templateAliases.has(overrideAlias)) {
      throw new InvalidInput(`Pipeline override targets unknown template alias "${overrideAlias}"`);
    }
  }
  const resolvedPipelines = pkg.pipelineTemplates.map(tpl => {
    const override = overlay.pipelineInputOverrides[tpl.alias];
    const def = substituteSolutionParameters(structuredClone(tpl.definition), resolvedParameters, specByName);
    if (override) {
      const validInputAliases = new Set(def.inputs.map(i => i.alias));
      for (const [inputAlias, connName] of Object.entries(override.connectionNames)) {
        if (!validInputAliases.has(inputAlias)) {
          throw new InvalidInput(`Pipeline "${tpl.alias}" override targets unknown input alias "${inputAlias}"`);
        }
        const entry = def.inputs.find(i => i.alias === inputAlias)!;
        entry.connectionName = connName;
      }
      const colEntries = Object.entries(override.columnMappings).sort(([a], [b]) => a.localeCompare(b));
      if (colEntries.length > 0) {
        const REMAP_PREFIX = '__solution_remap_';
        for (const [customerCol, templateCol] of colEntries) {
          if (customerCol.startsWith(REMAP_PREFIX) || templateCol.startsWith(REMAP_PREFIX)) {
            throw new InvalidInput(`Column mapping cannot use reserved prefix "${REMAP_PREFIX}"`);
          }
        }
        const sources = new Set(colEntries.map(([src]) => src));
        const hasOverlap = colEntries.some(([src, tgt]) => src !== tgt && sources.has(tgt));
        const remapSteps = hasOverlap
          ? [
              {
                id: 'customer_column_remap_stage',
                kind: 'normalize' as const,
                rules: colEntries.map(([customerCol], idx) => ({
                  field: customerCol,
                  targetField: `${REMAP_PREFIX}${idx}`,
                })),
              },
              {
                id: 'customer_column_remap',
                kind: 'normalize' as const,
                rules: colEntries.map(([, templateCol], idx) => ({
                  field: `${REMAP_PREFIX}${idx}`,
                  targetField: templateCol,
                })),
              },
            ]
          : [
              {
                id: 'customer_column_remap',
                kind: 'normalize' as const,
                rules: colEntries.map(([customerCol, templateCol]) => ({
                  field: customerCol,
                  targetField: templateCol,
                })),
              },
            ];
        for (const step of remapSteps) {
          if (def.steps.some(s => s.id === step.id)) {
            throw new Conflict(`Pipeline template "${tpl.alias}" reserves step id "${step.id}"`);
          }
        }
        def.steps = [...remapSteps, ...def.steps];
      }
    }
    for (const inp of def.inputs) {
      if (!connectionNames.has(inp.connectionName)) {
        throw new InvalidInput(
          `Resolved pipeline "${tpl.alias}" references connection "${inp.connectionName}" not present in customer overlay.dataConnections`,
        );
      }
    }
    const pipelineName = boundedPipelineName(tpl.name, overlay.customerId);
    // Validate full registration payload eagerly so resolution never accepts a pipeline that would fail at register()
    registerPipelineSchema.parse({
      name: pipelineName,
      version: tpl.version,
      targetDatasource: tpl.targetDatasource,
      definition: def,
    });
    return {
      alias: tpl.alias,
      name: pipelineName,
      version: tpl.version,
      targetDatasource: tpl.targetDatasource,
      definition: def,
    };
  });

  // 5. Monotonically merge requiredPolicies (customer overlay may strengthen, never weaken or drop package policies)
  const mergedPolicies = new Map<string, RequiredPolicySpec>();
  for (const pol of pkg.requiredPolicies) {
    mergedPolicies.set(pol.policy, pol.evaluatorKind ? { policy: pol.policy, evaluatorKind: pol.evaluatorKind } : { policy: pol.policy });
  }
  for (const extra of overlay.extraRequiredPolicies) {
    const existing = mergedPolicies.get(extra.policy);
    if (existing) {
      if (existing.evaluatorKind && extra.evaluatorKind !== existing.evaluatorKind) {
        throw new Conflict(
          `Customer overlay cannot weaken or change evaluatorKind for mandatory policy "${extra.policy}" (${existing.evaluatorKind})`,
        );
      }
      if (!existing.evaluatorKind && extra.evaluatorKind) {
        mergedPolicies.set(extra.policy, { policy: extra.policy, evaluatorKind: extra.evaluatorKind });
      }
    } else {
      mergedPolicies.set(extra.policy, extra.evaluatorKind ? { policy: extra.policy, evaluatorKind: extra.evaluatorKind } : { policy: extra.policy });
    }
  }
  const requiredPolicies = [...mergedPolicies.values()];

  const overlayDigest = digest({
    format: overlay.format,
    customerId: overlay.customerId,
    organizationId: overlay.organizationId ?? null,
    ontologyId: overlay.ontologyId ?? null,
    parameters: resolvedParameters,
    dataConnections: overlay.dataConnections,
    datasourcePropertyOverrides: overlay.datasourcePropertyOverrides,
    pipelineInputOverrides: overlay.pipelineInputOverrides,
    extraRequiredPolicies: overlay.extraRequiredPolicies,
  });
  const solutionConfigDigest = digest({
    packageDigest: pkg.packageDigest,
    customerId: overlay.customerId,
    organizationId: overlay.organizationId ?? null,
    overlayDigest,
    resolvedOntologyDigest: resolvedOntology.digest,
  });

  return {
    solutionId: pkg.solutionId,
    solutionVersion: pkg.version,
    packageDigest: pkg.packageDigest,
    customerId: overlay.customerId,
    organizationId: overlay.organizationId ?? null,
    overlayDigest,
    solutionConfigDigest,
    resolvedParameters,
    resolvedDocument: resolvedDoc,
    resolvedOntologyDigest: resolvedOntology.digest,
    dataConnections: resolvedConnections,
    pipelines: resolvedPipelines,
    requiredPolicies,
    views: resolvedViews,
  };
}

/**
 * Loads and validates a `SolutionPackage` and customer `SolutionOverlay` from absolute file paths.
 */
export async function loadCustomerSolution(packagePath: string, overlayPath: string): Promise<{
  pkg: SolutionPackage;
  overlay: SolutionOverlay;
  resolved: ResolvedCustomerSolution;
}> {
  if (!isAbsolute(packagePath) || !isAbsolute(overlayPath)) {
    throw new InvalidInput('Use absolute paths for SolutionPackage and SolutionOverlay manifests');
  }
  const pkg = solutionPackageSchema.parse(JSON.parse(await readFile(packagePath, 'utf8')));
  const rawOverlay = rawSolutionOverlaySchema.parse(JSON.parse(await readFile(overlayPath, 'utf8')));
  const resolved = resolveSolutionForCustomer(pkg, rawOverlay);
  const specByName = new Map(pkg.parameters.map(p => [p.name, p]));
  const overlay = solutionOverlaySchema.parse({
    ...rawOverlay,
    ...(rawOverlay.ontologyId !== undefined
      ? { ontologyId: substituteSolutionParameters(rawOverlay.ontologyId, resolved.resolvedParameters, specByName) }
      : {}),
    dataConnections: resolved.dataConnections,
    datasourcePropertyOverrides: substituteSolutionParameters(
      structuredClone(rawOverlay.datasourcePropertyOverrides),
      resolved.resolvedParameters,
      specByName,
    ),
    pipelineInputOverrides: substituteSolutionParameters(
      structuredClone(rawOverlay.pipelineInputOverrides),
      resolved.resolvedParameters,
      specByName,
    ),
  });
  return { pkg, overlay, resolved };
}

// Mirror existing installation isolation on databases upgraded before these tables existed.
const solutionReceiptTableDdl = (s: string, table: string, columns: string, privileges: string, afterCreate = '') => `
  DO $receipt$
  DECLARE permission record;
  BEGIN
    IF to_regclass('${s}.${table}') IS NOT NULL THEN RETURN; END IF;
    CREATE TABLE ${s}.${table} (${columns});
    ${afterCreate}
    -- Existing installations may already have tenant RLS and a separate runtime database role.
    IF (SELECT relrowsecurity FROM pg_class WHERE oid = '${s}.solution_installations'::regclass) THEN
      IF to_regprocedure('${s}.rls_readable_scopes()') IS NOT NULL THEN
        CREATE POLICY eigos_owner_isolation ON ${s}.${table} AS RESTRICTIVE
          USING (owner IS NOT NULL AND owner = ANY((SELECT ${s}.rls_readable_scopes())::text[])) WITH CHECK (${s}.rls_can_write_scope(owner));
      ELSE
        CREATE POLICY eigos_owner_isolation ON ${s}.${table} AS RESTRICTIVE
          USING (${s}.rls_can_read_scope(owner)) WITH CHECK (${s}.rls_can_write_scope(owner));
      END IF;
      CREATE POLICY eigos_owner_isolation_write ON ${s}.${table} AS RESTRICTIVE FOR UPDATE
        USING (${s}.rls_can_write_scope(owner)) WITH CHECK (${s}.rls_can_write_scope(owner));
      CREATE POLICY eigos_owner_isolation_delete ON ${s}.${table} AS RESTRICTIVE FOR DELETE
        USING (${s}.rls_can_write_scope(owner));
      CREATE POLICY eigos_owner_isolation_access ON ${s}.${table} USING (true) WITH CHECK (true);
      ALTER TABLE ${s}.${table} ENABLE ROW LEVEL SECURITY;
      IF (SELECT relforcerowsecurity FROM pg_class WHERE oid = '${s}.solution_installations'::regclass) THEN
        ALTER TABLE ${s}.${table} FORCE ROW LEVEL SECURITY;
      END IF;
    END IF;
    FOR permission IN
      SELECT a.privilege_type, a.grantee FROM pg_class c, aclexplode(c.relacl) a
      WHERE c.oid='${s}.solution_installations'::regclass AND a.grantee<>c.relowner
        AND a.privilege_type = ANY(${privileges})
    LOOP
      EXECUTE format('GRANT %s ON TABLE ${s}.${table} TO %s', permission.privilege_type,
        CASE WHEN permission.grantee=0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(permission.grantee)) END);
    END LOOP;
  END $receipt$`;

export const solutionInstallJobsDdl = (s: string) => solutionReceiptTableDdl(s, 'solution_install_jobs', `
  owner text NOT NULL, ontology text NOT NULL, config_digest text NOT NULL,
  customer_id text NOT NULL, solution_id text NOT NULL, package_digest text NOT NULL, overlay_digest text NOT NULL,
  attempt uuid NOT NULL, state text NOT NULL CHECK (state IN ('pending','failed','installed')),
  installation_id uuid REFERENCES ${s}.solution_installations(id), updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (owner,ontology,config_digest)
`, "ARRAY['SELECT','INSERT','UPDATE']");

export const solutionAlignmentDdl = (s: string) => solutionReceiptTableDdl(s, 'solution_installation_alignments', `
  installation_id uuid PRIMARY KEY REFERENCES ${s}.solution_installations(id),
  owner text NOT NULL,
  ontology_release text NOT NULL UNIQUE REFERENCES ${s}.releases(digest),
  receipt jsonb NOT NULL,
  aligned_at timestamptz NOT NULL DEFAULT now()
`, "ARRAY['SELECT','INSERT']");

// Only the trusted catalog role may append these receipts. A tenant role gets readback only.
const successorKindCheck = `(prepared_id IS NOT NULL AND NOT (evidence ? 'residentSuccessor'))
  OR (prepared_id IS NULL AND (evidence->>'residentSuccessor'='v1') IS TRUE
      AND evidence ?& ARRAY['approval','releaseChain','previousBundleDigest','archiveDigest']
      AND NOT (evidence ?| ARRAY['prepared','evaluationGuard']))`;

// The original reader already follows this table by release. Keep all foreign keys, uniqueness
// and the append-only trigger. Only the new, explicitly tagged kind can omit a prepared archive.
export const residentAlignmentDdl = (s: string) => `
  DO $resident$
  BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='${s}.solution_alignment_successors'::regclass
                   AND conname='alignment_successor_kind') THEN
      ALTER TABLE ${s}.solution_alignment_successors
        ADD CONSTRAINT alignment_successor_kind CHECK (${successorKindCheck}) NOT VALID,
        ALTER COLUMN prepared_id DROP NOT NULL;
    END IF;
  END $resident$`;
export const residentAlignmentValidateDdl = (s: string) =>
  `ALTER TABLE ${s}.solution_alignment_successors VALIDATE CONSTRAINT alignment_successor_kind`;

export const solutionAlignmentSuccessorDdl = (s: string) => solutionReceiptTableDdl(s, 'solution_alignment_successors', `
  installation_id uuid NOT NULL REFERENCES ${s}.solution_installation_alignments(installation_id),
  owner text NOT NULL,
  previous_release text NOT NULL UNIQUE REFERENCES ${s}.releases(digest),
  ontology_release text PRIMARY KEY REFERENCES ${s}.releases(digest),
  prepared_id uuid UNIQUE REFERENCES ${s}.solution_installations(id),
  request_id uuid NOT NULL UNIQUE,
  input_digest text NOT NULL,
  receipt jsonb NOT NULL,
  evidence jsonb NOT NULL,
  CONSTRAINT alignment_successor_kind CHECK (${successorKindCheck}),
  CHECK (ontology_release <> previous_release)
`, "ARRAY['SELECT']", `
    -- Only propagate write access to an existing catalog writer, never to a tenant or PUBLIC.
    FOR permission IN
      SELECT r.rolname FROM pg_class c, aclexplode(c.relacl) a JOIN pg_roles r ON r.oid=a.grantee
      WHERE c.oid='${s}.solution_installations'::regclass AND a.privilege_type='INSERT' AND r.rolbypassrls
    LOOP
      EXECUTE format('GRANT INSERT ON TABLE ${s}.solution_alignment_successors TO %I', permission.rolname);
    END LOOP;
    CREATE FUNCTION ${s}.guard_alignment_successor() RETURNS trigger LANGUAGE plpgsql AS $immutable$
      BEGIN
        IF TG_OP <> 'INSERT' THEN RAISE EXCEPTION 'Solution alignment successors are append-only'; END IF;
        IF row_security_active(TG_RELID) OR NOT EXISTS (
          SELECT 1 FROM pg_catalog.pg_roles r JOIN pg_catalog.pg_class c ON c.oid=TG_RELID
          WHERE r.rolname=current_user AND (r.rolsuper OR r.rolbypassrls OR r.oid=c.relowner)
        ) THEN RAISE EXCEPTION 'Only the trusted catalog may append an alignment successor'; END IF;
        RETURN NULL;
      END;
    $immutable$;
    CREATE TRIGGER immutable_alignment_successor BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON ${s}.solution_alignment_successors
      FOR EACH STATEMENT EXECUTE FUNCTION ${s}.guard_alignment_successor();
`);

export async function initializeSolutionPackages(db: Database): Promise<void> {
  const s = db.schema;
  await db.query(`
    CREATE TABLE IF NOT EXISTS ${s}.solution_installations (
      id uuid PRIMARY KEY,
      sequence bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
      owner text NOT NULL,
      customer_id text NOT NULL,
      ontology text NOT NULL,
      solution_id text NOT NULL,
      solution_version text NOT NULL,
      package_digest text NOT NULL,
      overlay_digest text NOT NULL,
      solution_config_digest text NOT NULL,
      ontology_release text NOT NULL REFERENCES ${s}.releases(digest),
      bundle_digest text REFERENCES ${s}.candidate_bundles(bundle_digest),
      state text NOT NULL CHECK (state IN ('installed', 'upgrade_prepared', 'superseded')),
      details jsonb NOT NULL DEFAULT '{}'::jsonb,
      installed_by text NOT NULL,
      installed_at timestamptz NOT NULL DEFAULT now()
    );
    ALTER TABLE ${s}.releases ADD COLUMN IF NOT EXISTS solution_installation_id uuid;
    ${solutionInstallJobsDdl(s)};
    ${solutionAlignmentDdl(s)};
    ${solutionAlignmentSuccessorDdl(s)};
    ${residentAlignmentDdl(s)};
    ${residentAlignmentValidateDdl(s)};
    CREATE INDEX IF NOT EXISTS solution_installations_lookup
      ON ${s}.solution_installations (owner, customer_id, solution_id, sequence DESC);
  `);
}

function mapInstallationRow(row: Record<string, unknown>): SolutionInstallationRecord {
  return {
    id: String(row.id),
    sequence: Number(row.sequence),
    owner: String(row.owner),
    customerId: String(row.customer_id),
    ontology: String(row.ontology),
    solutionId: String(row.solution_id),
    solutionVersion: String(row.solution_version),
    packageDigest: String(row.package_digest),
    overlayDigest: String(row.overlay_digest),
    solutionConfigDigest: String(row.solution_config_digest),
    ontologyRelease: String(row.ontology_release),
    bundleDigest: row.bundle_digest ? String(row.bundle_digest) : null,
    state: row.state as SolutionInstallationRecord['state'],
    details: row.details as SolutionInstallationRecord['details'],
    installedBy: String(row.installed_by),
    installedAt: new Date(String(row.installed_at)).toISOString(),
  };
}

export interface SolutionInstallerOptions {
  dataConnections?: DataConnectionOptions;
  pipelines?: PipelinesOptions;
}

export class SolutionInstaller {
  private readonly connections: DataConnections;
  private readonly pipelines?: Pipelines;
  private readonly bundles: CandidateBundles;

  constructor(private readonly db: Database, options: SolutionInstallerOptions = {}) {
    const connOpts = options.dataConnections;
    const pipelineOpts: PipelinesOptions | undefined = options.pipelines ?? connOpts;
    this.connections = new DataConnections(db, connOpts ?? { allowedInputRoots: [] });
    this.pipelines = pipelineOpts?.snapshotStorageRoot ? new Pipelines(db, pipelineOpts) : undefined;
    this.bundles = new CandidateBundles(db, pipelineOpts?.snapshotStorageRoot ? pipelineOpts : undefined);
  }

  private requirePipelines(): Pipelines {
    if (!this.pipelines) {
      throw new Conflict('Pipeline runtime is not configured (set EIGOS_PIPELINE_SNAPSHOT_DIR or HostAppOptions.dataConnections)');
    }
    return this.pipelines;
  }

  private resolve(access: Access, metadata: Metadata, pkg: unknown, overlay: unknown) {
    const resolved = resolveSolutionForCustomer(pkg, overlay);
    access.requireWriteScope(access.principal.owner);
    if (resolved.resolvedDocument.id !== metadata.ontologyId) {
      throw new Conflict(`Solution Ontology "${resolved.resolvedDocument.id}" does not match Metadata target "${metadata.ontologyId}"`);
    }
    if (resolved.organizationId && access.principal.owner !== `org:${resolved.organizationId}`) {
      throw new Conflict(`Overlay targets organization "${resolved.organizationId}" but Access scope is "${access.principal.owner}"`);
    }
    return resolved;
  }

  private async current(access: Access, resolved: ResolvedCustomerSolution, tx: Sql) {
    const { rows } = await this.db.query(
      `SELECT * FROM ${this.db.schema}.solution_installations
       WHERE owner=$1 AND ontology=$2 AND customer_id=$3 AND solution_id=$4 AND state='installed'
       ORDER BY sequence DESC LIMIT 1 FOR UPDATE`,
      [access.principal.owner, resolved.resolvedDocument.id, resolved.customerId, resolved.solutionId], tx,
    );
    return rows[0] && mapInstallationRow(rows[0]);
  }

  private async readReceipt(access: Access, metadata: Metadata, bindings: Bindings, resolved: ResolvedCustomerSolution,
    installation: SolutionInstallationRecord, tx: Sql) {
    const model = await metadata.get(installation.ontologyRelease, tx);
    metadata.checkBindings(model, bindings);
    if (!installation.bundleDigest) throw new Conflict('Installation has no baseline candidate bundle');
    const bundle = await this.bundles.get(access, model, installation.bundleDigest, tx);
    const stagedNewConnectionNames = new Set(
      (installation.details.stagedConnections ?? [])
        .filter(c => !installation.details.stagedConnectionBaselines?.[c.name])
        .map(c => c.name),
    );
    const connections: DataConnectionRecord[] = [];
    for (const name of installation.details.connectionNames) {
      if (installation.state === 'upgrade_prepared' && stagedNewConnectionNames.has(name)) continue;
      connections.push(await this.connections.get(access, model, name, tx));
    }
    const pipelines: Record<string, PipelineDefinitionRecord> = {};
    for (const [alias, ref] of Object.entries(installation.details.pipelines)) {
      pipelines[alias] = await this.requirePipelines().get(access, model, ref.pipelineId, tx);
    }
    return { installation, model, connections, pipelines, bundle, resolved };
  }

  private async stage(access: Access, model: PublishedOntology, resolved: ResolvedCustomerSolution,
    tx: Sql, previous?: SolutionInstallationRecord, alignment?: SolutionAlignmentReceipt, evaluationGuard?: SolutionEvaluationGuard) {
    const isUpgrade = Boolean(previous);
    const connections: DataConnectionRecord[] = [];
    const stagedConnections: z.output<typeof registerDataConnectionSchema>[] = [];
    const stagedConnectionBaselines: Record<string, string> = {};
    for (const spec of resolved.dataConnections) {
      const present = isUpgrade && (await this.db.query(
        `SELECT 1 FROM ${this.db.schema}.data_connections WHERE owner=$1 AND ontology=$2 AND name=$3`,
        [access.principal.owner, model.document.id, spec.name], tx,
      )).rowCount;
      if (present) {
        const current = await this.connections.get(access, model, spec.name, tx);
        const baseline = existingConnectionConfigDigest(current);
        if (baseline !== connectionConfigDigest(spec)) {
          stagedConnections.push(spec);
          stagedConnectionBaselines[spec.name] = baseline;
        }
        connections.push(current);
      } else if (isUpgrade) {
        // Stage brand-new upgrade connections without mutating live data_connections until activateUpgrade.
        const parsedSpec = registerDataConnectionSchema.parse(spec);
        access.requireWriteScope(access.principal.owner);
        access.require(model.document.id, 'edit_definition', model.document.id);
        if (parsedSpec.datasource) {
          access.require(model.document.id, 'ingest_source', resource(model.document.id, 'datasource', parsedSpec.datasource));
        }
        stagedConnections.push(parsedSpec);
      } else {
        connections.push(await this.connections.register(access, model, spec, tx));
      }
    }
    const pipelines: Record<string, PipelineDefinitionRecord> = {};
    const refs: SolutionInstallationRecord['details']['pipelines'] = {};
    const stagedPipelines: NonNullable<SolutionInstallationRecord['details']['stagedPipelines']> = [];
    for (const { alias, ...spec } of resolved.pipelines) {
      if (isUpgrade) {
        const parsedSpec = registerPipelineSchema.parse(spec);
        access.requireWriteScope(access.principal.owner);
        access.require(model.document.id, 'edit_definition', model.document.id);
        access.require(model.document.id, 'ingest_source', resource(model.document.id, 'datasource', parsedSpec.targetDatasource));
        const defDigest = digest({ targetDatasource: parsedSpec.targetDatasource, definition: parsedSpec.definition });
        const { rows: [existingPipe] } = await this.db.query<{ id: string; definition_digest: string }>(
          `SELECT id, definition_digest FROM ${this.db.schema}.pipeline_definitions
           WHERE owner=$1 AND ontology=$2 AND name=$3 AND version=$4`,
          [access.principal.owner, model.document.id, parsedSpec.name, parsedSpec.version],
          tx,
        );
        if (existingPipe) {
          if (existingPipe.definition_digest !== defDigest) {
            throw new Conflict(`Pipeline ${parsedSpec.name}@${parsedSpec.version} is immutable; bump version for changes`);
          }
          const rec = await this.requirePipelines().get(access, model, existingPipe.id, tx);
          pipelines[alias] = rec;
          refs[alias] = { pipelineId: rec.id, version: rec.version, definitionDigest: rec.definitionDigest };
        } else {
          // Stage new/updated pipeline definitions without mutating live pipeline_definitions until activateUpgrade.
          stagedPipelines.push({ alias, spec: parsedSpec, definitionDigest: defDigest });
        }
      } else {
        const rec = await this.requirePipelines().register(access, model, spec, tx);
        pipelines[alias] = rec;
        refs[alias] = { pipelineId: rec.id, version: rec.version, definitionDigest: rec.definitionDigest };
      }
    }
    const bundle = await this.bundles.create(access, model, {
      name: `${resolved.solutionId}@${resolved.solutionVersion}-${resolved.customerId}`,
      ...(previous?.bundleDigest ? { baseBundleDigest: alignment?.bundleDigest ?? previous.bundleDigest } : {}),
      ontologyRelease: model.release, pipelines: refs, solutionConfigDigest: resolved.solutionConfigDigest,
    }, tx);
    const details: SolutionInstallationRecord['details'] = {
      parameters: resolved.resolvedParameters,
      connectionNames: resolved.dataConnections.map(c => c.name),
      ...(resolved.dataConnections.length ? { connectionSpecs: resolved.dataConnections } : {}),
      ...(stagedConnections.length ? { stagedConnections, stagedConnectionBaselines } : {}),
      ...(stagedPipelines.length ? { stagedPipelines } : {}),
      ...(previous ? { baseInstallationId: previous.id, requiredPolicies: resolved.requiredPolicies } : {
        ...(resolved.requiredPolicies.length ? { requiredPolicies: resolved.requiredPolicies } : {}),
      }),
      ...(alignment ? { alignmentBundleDigest: alignment.bundleDigest } : {}),
      ...(evaluationGuard ? { evaluationGuard } : {}),
      pipelines: refs, views: resolved.views,
    };
    const installation = await this.insertReceipt(access, model, resolved, bundle.bundleDigest, details, tx, isUpgrade);
    return { installation, model, connections, pipelines, bundle, resolved };
  }

  private async insertReceipt(access: Access, model: PublishedOntology,
    identity: Pick<SolutionInstallationRecord, 'customerId' | 'solutionId' | 'solutionVersion' | 'packageDigest' | 'overlayDigest' | 'solutionConfigDigest'>,
    bundleDigest: string, details: SolutionInstallationRecord['details'], tx: Sql, prepared: boolean) {
    const { rows } = await this.db.query(
      `INSERT INTO ${this.db.schema}.solution_installations
        (id, owner, customer_id, ontology, solution_id, solution_version, package_digest, overlay_digest,
         solution_config_digest, ontology_release, bundle_digest, state, details, installed_by)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) RETURNING *`,
      [randomUUID(), access.principal.owner, identity.customerId, model.document.id, identity.solutionId, identity.solutionVersion,
        identity.packageDigest, identity.overlayDigest, identity.solutionConfigDigest, model.release, bundleDigest,
        prepared ? 'upgrade_prepared' : 'installed', JSON.stringify(details), access.actorOwner], tx,
    );
    return mapInstallationRow(rows[0]!);
  }

  private async applyPolicy(publisher: Access, model: PublishedOntology, requested: RequiredPolicySpec[], tx: Sql) {
    if (!requested.length) return;
    publisher.require(model.document.id, 'manage_definition', model.document.id);
    // The upsert locks both a new policy and one concurrently edited through setPolicy.
    await this.db.query(
      `INSERT INTO ${this.db.schema}.bundle_evaluation_policy AS existing (ontology, required_policies, updated_by)
       VALUES ($1,'[]',$2) ON CONFLICT (ontology) DO UPDATE SET ontology=existing.ontology`,
      [model.document.id, publisher.actorOwner], tx,
    );
    const currentFull = await this.bundles.getFullPolicy(publisher, model, tx);
    const currentConfig = {
      ...(currentFull.trustedEvaluators ? { trustedEvaluators: currentFull.trustedEvaluators } : {}),
      ...(currentFull.requireDistinctFromCreator !== undefined
        ? { requireDistinctFromCreator: currentFull.requireDistinctFromCreator }
        : {}),
      ...(currentFull.enforcedArtifactKinds ? { enforcedArtifactKinds: currentFull.enforcedArtifactKinds } : {}),
      ...(currentFull.enforcedChangeClasses ? { enforcedChangeClasses: currentFull.enforcedChangeClasses } : {}),
    };
    await this.bundles.setPolicy(
      publisher,
      model,
      { requiredPolicies: serializePolicyInputs(mergeBundlePolicies(currentFull.requiredPolicies, requested, currentConfig)) },
      tx,
    );
  }

  install(access: Access, metadata: Metadata, bindings: Bindings, publisher: Access, pkg: unknown, overlay: unknown) {
    return this.runInstall(access, metadata, bindings, publisher, pkg, overlay);
  }

  /** Trusted deployment operator recovery for a legacy publication that never received a Solution receipt. */
  reconcileLegacyInstall(access: Access, metadata: Metadata, bindings: Bindings, publisher: Access,
    pkg: unknown, overlay: unknown, expectedRelease: string) {
    if (!digestHexSchema.safeParse(expectedRelease).success) throw new InvalidInput('Provide the exact legacy release digest');
    return this.runInstall(access, metadata, bindings, publisher, pkg, overlay, expectedRelease);
  }

  private async assertLegacyOwner(access: Access, ontology: string, tx: Sql) {
    // Scope-local absence is insufficient: a receiptless publication may belong to another customer.
    const tables = ['solution_installations', 'data_connections', 'pipeline_definitions', 'candidate_bundles'];
    for (const table of tables) {
      const relation = `${this.db.schema}.${table}`;
      const { rows: [guard] } = await this.db.query(
        `SELECT row_security_active($1::regclass) AS restricted, EXISTS (
           SELECT 1 FROM ${relation} WHERE ontology=$2 AND ($3 OR owner<>$4)
         ) AS occupied`, [relation, ontology, table === 'solution_installations', access.principal.owner], tx,
      );
      if (guard?.restricted || guard?.occupied) {
        throw new Conflict('Legacy recovery requires an unrestricted catalog and an unclaimed publication');
      }
    }
  }

  private async runInstall(access: Access, metadata: Metadata, bindings: Bindings, publisher: Access,
    pkg: unknown, overlay: unknown, expectedLegacyRelease?: string) {
    const resolved = this.resolve(access, metadata, pkg, overlay);
    await access.refresh();
    await publisher.refresh();
    access.require(metadata.ontologyId, 'edit_definition', metadata.ontologyId);
    publisher.require(metadata.ontologyId, 'manage_definition', metadata.ontologyId);
    const key = [access.principal.owner, metadata.ontologyId, resolved.solutionConfigDigest];
    const attempt = randomUUID();
    return this.db.withOwner(access.actorOwner, async () => {
      await this.db.query(
        `INSERT INTO ${this.db.schema}.solution_install_jobs(owner,ontology,config_digest,customer_id,solution_id,package_digest,overlay_digest,attempt,state)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'pending')
         ON CONFLICT (owner,ontology,config_digest) DO UPDATE SET state='pending',attempt=excluded.attempt,updated_at=now()
         WHERE solution_install_jobs.state<>'installed'`,
        [...key, resolved.customerId, resolved.solutionId, resolved.packageDigest, resolved.overlayDigest, attempt],
      );
      try {
        return await metadata.publicationTransaction(this.db, access.actorOwner, async (tx, asCatalog) => {
          await access.refresh(tx);
          const previous = await this.current(access, resolved, tx);
          const active = (await this.db.query<{ release: string }>(`SELECT release FROM ${this.db.schema}.ontology WHERE id=$1`, [metadata.ontologyId], tx)).rows[0];
          const orphan = active && !previous && expectedLegacyRelease === active.release;
          if (expectedLegacyRelease && active?.release !== expectedLegacyRelease) throw new Conflict('Legacy release changed');
          if (!orphan && active && (previous?.solutionConfigDigest !== resolved.solutionConfigDigest || previous.ontologyRelease !== active.release)) {
            throw new Conflict(`Ontology "${metadata.ontologyId}" is already published in this schema; verify its installation receipt or use an isolated schema or distinct overlay.ontologyId`);
          }
          if (orphan) await asCatalog(() => this.assertLegacyOwner(access, metadata.ontologyId, tx));
          let result;
          if (previous && active) {
            result = await this.readReceipt(access, metadata, bindings, resolved, previous, tx);
          } else {
            const model = orphan
              ? await metadata.get(active.release, tx)
              : await asCatalog(() => metadata.prepare(resolved.resolvedDocument, bindings, publisher, undefined, undefined, undefined, tx));
            if (orphan) {
              if (model.digest !== resolved.resolvedOntologyDigest) throw new Conflict('Legacy definition does not match the resolved Solution');
              metadata.checkBindings(model, bindings);
              for (const spec of resolved.dataConnections) {
                const exists = await this.db.query(
                  `SELECT 1 FROM ${this.db.schema}.data_connections WHERE owner=$1 AND ontology=$2 AND name=$3 FOR UPDATE`,
                  [access.principal.owner, model.document.id, spec.name], tx,
                );
                if (!exists.rowCount) continue;
                const prior = await this.connections.get(access, model, spec.name, tx);
                if (existingConnectionConfigDigest(prior) !== connectionConfigDigest(spec)) {
                  throw new Conflict(`Legacy connection "${spec.name}" differs from the requested overlay`);
                }
              }
            }
            result = await this.stage(access, model, resolved, tx);
            await asCatalog(async () => {
              await metadata.activate(model.release, bindings, publisher, tx);
              await this.applyPolicy(publisher, model, resolved.requiredPolicies, tx);
            });
          }
          await this.db.query(
            `UPDATE ${this.db.schema}.solution_install_jobs SET state='installed',installation_id=$4,updated_at=now()
             WHERE owner=$1 AND ontology=$2 AND config_digest=$3`, [...key, result.installation.id], tx,
          );
          return result;
        });
      } catch (error) {
        await this.db.query(
          `UPDATE ${this.db.schema}.solution_install_jobs SET state='failed',updated_at=now()
           WHERE owner=$1 AND ontology=$2 AND config_digest=$3 AND attempt=$4 AND state='pending'`, [...key, attempt],
        );
        throw error;
      }
    });
  }

  async getAlignment(access: Access, metadata: Metadata, installationId: string, tx?: Sql) {
    access.require(metadata.ontologyId, 'view_definition', metadata.ontologyId);
    const installation = await this.getInstallation(access, installationId, tx);
    if (installation.ontology !== metadata.ontologyId) throw new NotFound('Solution installation not found');
    return this.db.withOwner(access.actorOwner, () => this.alignment(installation, tx));
  }

  private async alignment(installation: SolutionInstallationRecord, tx?: Sql) {
    const { rows: [row] } = await this.db.query<{ receipt: SolutionAlignmentReceipt }>(
      `WITH history AS (
         SELECT ontology_release, NULL::text AS previous_release, receipt FROM ${this.db.schema}.solution_installation_alignments
         WHERE installation_id=$1 AND owner=$2
         UNION ALL
         SELECT ontology_release, previous_release, receipt FROM ${this.db.schema}.solution_alignment_successors
         WHERE installation_id=$1 AND owner=$2
       ) SELECT receipt FROM history h WHERE NOT EXISTS (SELECT 1 FROM history n WHERE n.previous_release=h.ontology_release)`,
      [installation.id, installation.owner], tx,
    );
    return row?.receipt;
  }

  async alignInstallation(access: Access, metadata: Metadata, bindings: Bindings, publisher: Access, raw: unknown) {
    const input = alignSolutionInstallationSchema.parse(raw);
    const resolved = this.resolve(access, metadata, input.package, input.overlay);
    if (resolved.pipelines.length || resolved.requiredPolicies.length || resolved.views.length) {
      throw new Conflict('Alignment proof must contain only the resident Ontology and its customer parameters');
    }
    return this.db.withOwner(access.actorOwner, () => metadata.publicationTransaction(this.db, access.actorOwner, async (tx, asCatalog) => {
      await access.refresh(tx);
      await publisher.refresh(tx);
      access.requireWriteScope(access.principal.owner);
      access.require(metadata.ontologyId, 'edit_definition', metadata.ontologyId);
      publisher.require(metadata.ontologyId, 'manage_definition', metadata.ontologyId);
      const original = await this.current(access, resolved, tx);
      if (!original || original.id !== input.installationId || original.ontologyRelease !== input.expectedInstallationRelease
        || !original.bundleDigest || original.overlayDigest !== resolved.overlayDigest) {
        throw new Conflict('Alignment requires the exact current installation and its original customer overlay');
      }
      const existing = await this.alignment(original, tx);
      const live = await asCatalog(async () => {
        const model = await metadata.lockSolutionPublication(tx);
        if (model.release === original.ontologyRelease || model.release !== input.expectedLiveRelease
          || model.runtimeId !== input.expectedLiveRuntimeId || model.digest !== resolved.resolvedOntologyDigest
          || model.document.version !== resolved.solutionVersion) {
          throw new Conflict('Alignment proof does not match the persisted live release, runtime and definition');
        }
        // The persisted runtime identity may be from the previous engine. The host must still provide its binding contract.
        metadata.checkBindings(model, bindings, { allowCompatibleRuntime: true });
        if (existing) return model;
        const { rows: [claim] } = await this.db.query(
          `SELECT r.state, r.solution_installation_id,
             EXISTS (SELECT 1 FROM ${this.db.schema}.solution_installations WHERE ontology_release=r.digest AND bundle_digest IS NOT NULL)
               OR EXISTS (SELECT 1 FROM ${this.db.schema}.solution_installation_alignments WHERE ontology_release=r.digest)
               OR EXISTS (SELECT 1 FROM ${this.db.schema}.solution_alignment_successors WHERE ontology_release=r.digest) AS claimed,
             row_security_active($2::regclass) OR row_security_active($3::regclass) OR row_security_active($4::regclass) AS restricted
           FROM ${this.db.schema}.releases r WHERE r.digest=$1`, [model.release,
            `${this.db.schema}.solution_installations`, `${this.db.schema}.solution_installation_alignments`, `${this.db.schema}.solution_alignment_successors`], tx,
        );
        if (claim?.state !== 'active' || claim.solution_installation_id || claim.claimed || claim.restricted
          || !await metadata.findAncestor(model, original.ontologyRelease, tx, 'release')) {
          throw new Conflict('Alignment requires an unclaimed active descendant of this installation release and unrestricted catalog visibility');
        }
        return model;
      });
      if (existing) {
        if (existing.ontologyRelease !== live.release || existing.packageDigest !== resolved.packageDigest) {
          throw new Conflict('Installation already has a different alignment receipt');
        }
        return existing;
      }
      const receipt = await this.makeAlignment(access, original, resolved, live, tx);
      await this.db.query(
        `INSERT INTO ${this.db.schema}.solution_installation_alignments(installation_id,owner,ontology_release,receipt)
         VALUES ($1,$2,$3,$4)`, [original.id, original.owner, live.release, JSON.stringify(receipt)], tx,
      );
      return receipt;
    }));
  }

  private async makeAlignment(access: Access, original: SolutionInstallationRecord, resolved: ResolvedCustomerSolution,
    live: PublishedOntology, tx: Sql) {
    if (!original.bundleDigest) throw new Conflict('Missing original alignment bundle');
    const bundle = await this.bundles.create(access, live, {
      name: `${resolved.solutionId}@${resolved.solutionVersion}-alignment`,
      baseBundleDigest: original.bundleDigest, ontologyRelease: live.release, pipelines: original.details.pipelines,
      solutionConfigDigest: original.solutionConfigDigest,
    }, tx);
    if (bundle.baseBundleDigest !== original.bundleDigest || bundle.state === 'superseded') {
      throw new Conflict('Alignment bundle has conflicting or superseded lineage');
    }
    const { rows: [clock] } = await this.db.query<{ at: Date }>('SELECT transaction_timestamp() AS at', [], tx);
    const receipt: SolutionAlignmentReceipt = {
      installationId: original.id, owner: original.owner, ontology: original.ontology,
      customerId: original.customerId, solutionId: original.solutionId, originalRelease: original.ontologyRelease,
      originalBundleDigest: original.bundleDigest, ontologyRelease: live.release, bundleDigest: bundle.bundleDigest,
      definitionDigest: live.digest, runtimeId: live.runtimeId, version: live.document.version,
      packageDigest: resolved.packageDigest, solutionConfigDigest: resolved.solutionConfigDigest,
      alignedBy: access.actorOwner, alignedAt: clock!.at.toISOString(),
    };
    return receipt;
  }

  /** Trusted maintenance only. Never retire a prepared release, mutate the anchor or publish an Ontology. */
  async alignResidentSuccessor(access: Access, metadata: Metadata, bindings: Bindings, publisher: Access,
    raw: unknown, verifyApproval: (scope: ResidentSuccessor) => Promise<unknown>) {
    const input = residentSuccessor.parse(structuredClone(raw));
    const resolved = this.resolve(access, metadata, input.package, input.overlay);
    const s = this.db.schema;
    if (resolved.pipelines.length || resolved.requiredPolicies.length || resolved.views.length
      || input.owner !== access.principal.owner || input.actor !== access.actorOwner || input.ontology !== metadata.ontologyId
      || publisher.actorOwner !== input.actor || publisher.principal.owner !== input.owner) {
      throw new Conflict('Expected a scoped resident proof and matching maintenance identity');
    }
    return this.db.withOwner(access.actorOwner, () => metadata.publicationTransaction(this.db, access.actorOwner, async (tx, asCatalog) => {
      const { rows: [settings] } = await this.db.query('SHOW transaction_isolation', [], tx);
      if (settings?.transaction_isolation !== 'read committed') throw new Conflict('Resident alignment requires READ COMMITTED');
      const authorize = async () => {
        await access.refresh(tx);
        await publisher.refresh(tx);
        requireScope(access.principal, 'ontology:write');
        access.requireWriteScope(input.owner);
        access.require(input.ontology, 'edit_definition', input.ontology);
        access.require(input.ontology, 'manage_definition', input.ontology);
        publisher.require(input.ontology, 'manage_definition', input.ontology);
      };
      await authorize();
      const anchor = await this.current(access, resolved, tx);
      if (!anchor || anchor.id !== input.installationId || anchor.ontologyRelease !== input.expectedInstallationRelease
        || anchor.bundleDigest !== input.expectedInstallationBundleDigest || anchor.overlayDigest !== resolved.overlayDigest) {
        throw new Conflict('Expected the exact installed anchor and original overlay');
      }
      const live = await asCatalog(async () => {
        await metadata.requireSolutionEvaluationCatalog(tx);
        return metadata.lockSolutionPublication(tx);
      });
      metadata.checkBindings(live, bindings, { allowCompatibleRuntime: true });
      if (live.release !== input.expectedLiveRelease || live.runtimeId !== input.expectedLiveRuntimeId
        || live.digest !== resolved.resolvedOntologyDigest || live.document.version !== resolved.solutionVersion) {
        throw new Conflict('Expected the live resident definition and runtime');
      }
      const old = await this.alignment(anchor, tx);
      if (!old || old.originalRelease !== anchor.ontologyRelease || old.originalBundleDigest !== anchor.bundleDigest
        || old.installationId !== anchor.id || old.owner !== anchor.owner || old.ontology !== anchor.ontology
        || old.customerId !== anchor.customerId || old.solutionId !== anchor.solutionId) {
        throw new Conflict('Expected a prior alignment of the same installation');
      }
      const { rows: [result] } = await this.db.query(
        `SELECT input_digest, receipt, evidence FROM ${s}.solution_alignment_successors
         WHERE request_id=$1 AND installation_id=$2 AND owner=$3 AND prepared_id IS NULL`,
        [input.changeRequestId,anchor.id,anchor.owner],tx);
      if (result) {
        if (result.input_digest !== digest(input) || old.ontologyRelease !== live.release || digest(result.receipt) !== digest(old)) {
          throw new Conflict('Resident approval already consumed or no longer current');
        }
        return { idempotent: true, alignment: old, approval: result.evidence.approval };
      }
      if (old.ontologyRelease !== input.expectedAlignmentRelease || old.bundleDigest !== input.expectedAlignmentBundleDigest
        || digest(old) !== input.expectedAlignmentReceiptDigest) throw new Conflict('Expected exact previous alignment receipt');
      await asCatalog(() => lockResidentChain(this.db, tx, input, anchor.solutionId, old, live.digest));
      const approval = await residentApproval(this.db, tx, input, verifyApproval);
      const alignment = await this.makeAlignment(access, anchor, resolved, live, tx);
      const confirmed = await residentApproval(this.db, tx, input, verifyApproval);
      if (digest(confirmed) !== digest(approval)) throw new Conflict('Resident approval changed during alignment');
      await authorize();
      const evidence = { residentSuccessor: 'v1', approval, archiveDigest: input.archiveDigest, reason: input.reason,
        releaseChain: input.expectedReleaseChain, previousBundleDigest: old.bundleDigest,
        previousReceiptDigest: input.expectedAlignmentReceiptDigest, extensions: input.expectedExtensions };
      const appended = await asCatalog(() => this.db.query(
        `INSERT INTO ${s}.solution_alignment_successors
         (installation_id,owner,previous_release,ontology_release,prepared_id,request_id,input_digest,receipt,evidence)
         SELECT $1,$2,$3,$4,NULL,$5,$6,$7,$8 WHERE clock_timestamp() < $9::timestamptz`,
        [anchor.id,anchor.owner,old.ontologyRelease,live.release,input.changeRequestId,digest(input),
          JSON.stringify(alignment),JSON.stringify(evidence),approval.expiresAt],tx));
      if (appended.rowCount !== 1) throw new Conflict('Resident approval expired before commit');
      return { idempotent: false, alignment, approval };
    }));
  }

  /** Maintenance-only. Never register this on the ordinary gateway or accept approval identity in raw input. */
  async migratePreparedAlignment(access: Access, metadata: Metadata, bindings: Bindings, publisher: Access,
    raw: unknown, verifyApproval: (checked: AlignmentMigration) => Promise<unknown>) {
    const input = alignmentMigration.parse(structuredClone(raw));
    const resolved = this.resolve(access, metadata, input.package, input.overlay);
    const s = this.db.schema;
    const inputDigest = digest(input);
    if (resolved.pipelines.length || resolved.requiredPolicies.length || resolved.views.length) {
      throw new Conflict('Alignment migration must use the original resident proof');
    }
    return this.db.withOwner(access.actorOwner, () => metadata.publicationTransaction(this.db, access.actorOwner, async (tx, asCatalog) => {
      const { rows: [settings] } = await this.db.query('SHOW transaction_isolation', [], tx);
      if (settings?.transaction_isolation !== 'read committed') throw new Conflict('Alignment migration requires READ COMMITTED');
      await access.refresh(tx);
      await publisher.refresh(tx);
      requireScope(access.principal, 'ontology:write');
      access.requireWriteScope(access.principal.owner);
      access.require(metadata.ontologyId, 'edit_definition', metadata.ontologyId);
      access.require(metadata.ontologyId, 'manage_definition', metadata.ontologyId);
      publisher.require(metadata.ontologyId, 'manage_definition', metadata.ontologyId);
      const anchor = await this.current(access, resolved, tx);
      if (!anchor || anchor.id !== input.installationId || !anchor.bundleDigest || anchor.ontologyRelease !== input.expectedInstallationRelease
        || anchor.overlayDigest !== resolved.overlayDigest) throw new Conflict('Expected the exact current installation and original overlay');
      const live = await asCatalog(async () => {
        await metadata.requireSolutionEvaluationCatalog(tx);
        return metadata.lockSolutionPublication(tx);
      });
      metadata.checkBindings(live, bindings, { allowCompatibleRuntime: true });
      if (live.release !== input.expectedLiveRelease || live.runtimeId !== input.expectedLiveRuntimeId
        || live.digest !== resolved.resolvedOntologyDigest || live.document.version !== resolved.solutionVersion) {
        throw new Conflict('Alignment migration target is not the exact live resident definition and runtime');
      }
      const old = await this.alignment(anchor, tx);
      if (!old || old.installationId !== anchor.id || old.originalRelease !== anchor.ontologyRelease
        || old.originalBundleDigest !== anchor.bundleDigest || old.owner !== anchor.owner || old.ontology !== anchor.ontology
        || old.customerId !== anchor.customerId || old.solutionId !== anchor.solutionId || old.packageDigest !== resolved.packageDigest
        || old.solutionConfigDigest !== resolved.solutionConfigDigest || old.definitionDigest !== live.digest
        || old.version !== live.document.version) throw new Conflict('Original alignment proof does not match this installation');
      const { rows: [existing] } = await this.db.query(
        `SELECT input_digest, receipt, evidence FROM ${s}.solution_alignment_successors
         WHERE request_id=$1 AND installation_id=$2 AND owner=$3`, [input.changeRequestId, anchor.id, anchor.owner], tx,
      );
      const p = input.prepared;
      if (existing) {
        const installation = await this.getInstallation(access, p.installationId, tx);
        if (inputDigest !== existing.input_digest || old.ontologyRelease !== live.release || digest(existing.receipt) !== digest(old)
          || installation.state !== 'superseded' || installation.ontologyRelease !== p.release || installation.bundleDigest !== p.bundleDigest) {
          throw new Conflict('Approval was already consumed by a different migration or the result changed');
        }
        return { idempotent: true, alignment: old, installation, approval: existing.evidence.approval };
      }
      if (old.ontologyRelease !== input.expectedAlignmentRelease || old.bundleDigest !== input.expectedAlignmentBundleDigest) {
        throw new Conflict('Expected the exact previous alignment release and bundle');
      }
      await asCatalog(() => lockRuntimeSuccessors(this.db, tx, input, anchor, old.runtimeId, live.digest));
      const pending = await this.getInstallation(access, p.installationId, tx);
      if (pending.state !== 'upgrade_prepared' || pending.ontologyRelease !== p.release || pending.bundleDigest !== p.bundleDigest
        || pending.details.baseInstallationId !== anchor.id || pending.details.alignmentBundleDigest !== old.bundleDigest
        || pending.details.rollback || pending.details.evaluationActivation || !pending.details.evaluationGuard
        || solutionEvaluationGuard.parse(pending.details.evaluationGuard).evaluationPlanDigest !== p.expectedEvaluationPlanDigest) {
        throw new Conflict('Expected the exact preactivation evaluation guard and alignment');
      }
      const evaluationGuard = migrationGuard(pending.details.evaluationGuard, input.newEvaluationGuard);
      if (digest(await this.bundles.getFullPolicy(access, live, tx)) !== evaluationGuard.evaluationPolicyDigest) throw staleEvidence();
      const approval = await verifiedApproval(this.db, tx, input, verifyApproval);
      const alignment = await this.makeAlignment(access, anchor, resolved, live, tx);
      await retirePrepared(this.db, tx, input, anchor.owner, access.actorOwner, approval.approvedBy, asCatalog);
      const evidence = { approval, archiveDigest: input.archiveDigest, releaseChain: input.expectedReleaseChain,
        previousBundleDigest: old.bundleDigest, reason: input.reason, prepared: p, evaluationGuard };
      const appended = await asCatalog(() => this.db.query(
        `INSERT INTO ${s}.solution_alignment_successors
         (installation_id,owner,previous_release,ontology_release,prepared_id,request_id,input_digest,receipt,evidence)
         SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9 WHERE clock_timestamp() < $10::timestamptz`,
        [anchor.id, anchor.owner, old.ontologyRelease, live.release, p.installationId, input.changeRequestId, inputDigest,
          JSON.stringify(alignment), JSON.stringify(evidence), approval.expiresAt], tx,
      ));
      if (appended.rowCount !== 1) throw new Conflict('Approval expired during alignment migration');
      return { idempotent: false, alignment, installation: await this.getInstallation(access, p.installationId, tx), approval };
    }));
  }

  async prepareUpgrade(access: Access, metadata: Metadata, bindings: Bindings, publisher: Access, pkg: unknown, overlay: unknown,
    evidence?: Partial<SolutionEvaluationGuard>) {
    const guard = evidence && readSolutionEvaluationGuard(evidence);
    const resolved = this.resolve(access, metadata, pkg, overlay);
    return this.db.withOwner(access.actorOwner, () => metadata.publicationTransaction(this.db, access.actorOwner, async (tx, asCatalog) => {
      await access.refresh(tx);
      access.require(metadata.ontologyId, 'edit_definition', metadata.ontologyId);
      const previous = await this.current(access, resolved, tx);
      if (!previous) throw new NotFound(`No active installation found for customer "${resolved.customerId}" and solution "${resolved.solutionId}"`);
      const active = await metadata.active(metadata.ontologyId, tx);
      if (guard && digest(await this.bundles.getFullPolicy(access, active, tx)) !== guard.evaluationPolicyDigest) throw staleEvidence();
      const alignment = await this.alignment(previous, tx);
      if (active.release !== (alignment?.ontologyRelease ?? previous.ontologyRelease)) throw new Conflict('Live Ontology no longer matches the installed Solution release');
      if (alignment) {
        const { rows: [migrated] } = await this.db.query(
          `SELECT a.evidence->'evaluationGuard' AS guard FROM ${this.db.schema}.solution_alignment_successors a
           JOIN ${this.db.schema}.solution_installations p ON p.id=a.prepared_id AND p.owner=a.owner
           WHERE a.installation_id=$1 AND a.ontology_release=$2 AND p.solution_config_digest=$3`,
          [previous.id, active.release, resolved.solutionConfigDigest], tx,
        );
        if (migrated && (!guard || digest(migrated.guard) !== digest(guard))) {
          throw new Conflict('Migrated upgrade requires a fresh guarded evaluation under the exact approved plan and suites');
        }
      }
      const { rows } = await this.db.query(
        `SELECT * FROM ${this.db.schema}.solution_installations
         WHERE owner=$1 AND ontology=$2 AND solution_config_digest=$3 AND state='upgrade_prepared' AND details->>'baseInstallationId'=$4
           AND details->>'alignmentBundleDigest' IS NOT DISTINCT FROM $5 AND NOT(details ? 'rollback')
         ORDER BY sequence DESC LIMIT 1`, [access.principal.owner, metadata.ontologyId, resolved.solutionConfigDigest, previous.id,
          alignment?.bundleDigest ?? null], tx,
      );
      let result;
      if (rows[0]) {
        const existing = mapInstallationRow(rows[0]);
        if (digest(existing.details.evaluationGuard ?? null) !== digest(guard ?? null)) {
          throw new Conflict('The prepared upgrade already belongs to a different evaluation plan');
        }
        result = await this.readReceipt(access, metadata, bindings, resolved, existing, tx);
        if (result.bundle.state === 'superseded') throw new Conflict('Prepared Solution bundle has been superseded');
      } else {
        const model = await asCatalog(() => metadata.prepare(resolved.resolvedDocument, bindings, publisher, undefined, undefined, undefined, tx));
        const staged = await this.stage(access, model, resolved, tx, previous, alignment, guard);
        result = staged;
        await asCatalog(() => this.db.query(
          `UPDATE ${this.db.schema}.releases SET solution_installation_id=$2 WHERE digest=$1`,
          [model.release, staged.installation.id], tx,
        ));
      }
      const { model: preparedModel, ...rest } = result;
      return { ...rest, preparedModel };
    }, true));
  }

  async prepareRollback(access: Access, metadata: Metadata, bindings: Bindings, publisher: Access, raw: unknown) {
    const input = prepareSolutionRollbackSchema.parse(raw);
    const guard = readSolutionEvaluationGuard(input);
    const request = solutionRollbackRequestSchema.parse(input);
    return this.db.withOwner(access.actorOwner, () => metadata.publicationTransaction(this.db, access.actorOwner, async (tx, asCatalog) => {
      await access.refresh(tx);
      await publisher.refresh(tx);
      access.requireWriteScope(access.principal.owner);
      access.require(metadata.ontologyId, 'edit_definition', metadata.ontologyId);
      publisher.require(metadata.ontologyId, 'manage_definition', metadata.ontologyId);
      const source = await this.getInstallation(access, request.installationId, tx);
      if (source.ontology !== metadata.ontologyId || source.ontologyRelease !== request.expectedRelease
        || source.bundleDigest !== request.expectedBundleDigest || !source.details.baseInstallationId) {
        throw new Conflict('Rollback requires the exact activated Solution upgrade');
      }
      const target = await this.getInstallation(access, source.details.baseInstallationId, tx);
      const alignment = await this.alignment(target, tx);
      if (target.owner !== source.owner || target.customerId !== source.customerId || target.solutionId !== source.solutionId
        || target.ontology !== source.ontology || target.state !== 'superseded' || request.targetRelease !== (alignment?.ontologyRelease ?? target.ontologyRelease)
        || (alignment?.bundleDigest ?? null) !== (source.details.alignmentBundleDigest ?? null)) {
        throw new Conflict('Rollback target is not the original upgrade baseline');
      }
      const targetBundleDigest = alignment?.bundleDigest ?? target.bundleDigest;
      if (!targetBundleDigest) throw new Conflict('Rollback baseline has no Solution bundle');
      const targetModel = await metadata.get(request.targetRelease, tx);
      const targetPackageDigest = alignment?.packageDigest ?? target.packageDigest;
      const live = await asCatalog(() => metadata.lockSolutionPublication(tx));
      const { rows: [existing] } = await this.db.query(
        `SELECT * FROM ${this.db.schema}.solution_installations
         WHERE owner=$1 AND ontology=$2 AND details->'rollback'->'request'=$3::jsonb
           AND state IN ('upgrade_prepared','installed')
         ORDER BY sequence DESC LIMIT 1`, [source.owner, source.ontology, JSON.stringify(request)], tx,
      );
      const existingInstallation = existing && mapInstallationRow(existing);
      if (existingInstallation && digest(existingInstallation.details.evaluationGuard ?? null) !== digest(guard ?? null)) {
        throw staleEvidence();
      }
      if (existingInstallation && ((existing.state === 'upgrade_prepared' && source.state === 'installed' && live.release === source.ontologyRelease)
        || (existing.state === 'installed' && source.state === 'superseded' && live.release === existing.ontology_release))) {
        return { installation: existingInstallation, preparedRelease: String(existing.ontology_release),
          bundleDigest: String(existing.bundle_digest) };
      }
      if (guard && digest(await this.bundles.getFullPolicy(access, live, tx)) !== guard.evaluationPolicyDigest) throw staleEvidence();
      if (source.details.evaluationGuard && !guard) throw staleEvidence();
      if (source.state !== 'installed' || live.release !== source.ontologyRelease) {
        throw new Conflict('Rollback source is no longer the active installation and publication');
      }
      const { rows: [publication] } = await this.db.query(
        `SELECT prepared_from, solution_installation_id FROM ${this.db.schema}.releases WHERE digest=$1`, [live.release], tx,
      );
      if (publication?.prepared_from !== targetModel.release || publication.solution_installation_id !== source.id) {
        throw new Conflict('Rollback source publication is not bound to this installation and baseline');
      }
      // Verify immutable baseline pipelines still exist and stage connection/policy rollback cleanly.
      const rollbackPipelines: SolutionInstallationRecord['details']['pipelines'] = {};
      for (const [alias, ref] of Object.entries(target.details.pipelines ?? {})) {
        const { rows: [pRow] } = await this.db.query<{ version: string; definition_digest: string }>(
          `SELECT version, definition_digest FROM ${this.db.schema}.pipeline_definitions
           WHERE id=$1 AND owner=$2 AND ontology=$3`,
          [ref.pipelineId, target.owner, target.ontology],
          tx,
        );
        if (!pRow || pRow.version !== ref.version || pRow.definition_digest !== ref.definitionDigest) {
          throw new Conflict(`Rollback baseline pipeline "${alias}" (${ref.pipelineId}) is missing or modified`);
        }
        rollbackPipelines[alias] = ref;
      }

      const targetConnectionSpecs = target.details.connectionSpecs ?? source.details.previousConnectionSpecs ?? [];
      const stagedRollbackConnections: z.output<typeof registerDataConnectionSchema>[] = [];
      const stagedRollbackConnectionBaselines: Record<string, string> = {};
      for (const spec of targetConnectionSpecs) {
        const present = (await this.db.query(
          `SELECT 1 FROM ${this.db.schema}.data_connections WHERE owner=$1 AND ontology=$2 AND name=$3`,
          [target.owner, target.ontology, spec.name], tx,
        )).rowCount;
        if (present) {
          const currentConn = await this.connections.get(access, live, spec.name, tx);
          const baselineDigest = existingConnectionConfigDigest(currentConn);
          if (baselineDigest !== connectionConfigDigest(spec)) {
            stagedRollbackConnections.push(spec);
            stagedRollbackConnectionBaselines[spec.name] = baselineDigest;
          }
        } else {
          stagedRollbackConnections.push(spec);
        }
      }
      const hasManagedPolicies = Boolean(
        source.details.previousRequiredPolicies !== undefined
        || target.details.requiredPolicies?.length
        || source.details.requiredPolicies?.length,
      );
      const targetRequiredPolicies = source.details.previousRequiredPolicies ?? target.details.requiredPolicies ?? [];

      if (metadata.compatibilityDigest(targetModel, bindings) !== metadata.compatibilityDigest(targetModel)) {
        throw new Conflict('Rollback host does not provide the historical binding contract');
      }
      const model = await asCatalog(async () => {
        const staged = await metadata.prepareRollback(targetModel.release, bindings, publisher, undefined, undefined, { client: tx });
        if (staged.runtimeId !== request.expectedRuntimeId) throw new Conflict('Rollback host runtime changed');
        await metadata.requireLosslessRollback(live, staged, tx);
        return staged;
      });
      const identity = {
        ...target,
        packageDigest: targetPackageDigest,
        solutionConfigDigest: alignment?.solutionConfigDigest ?? target.solutionConfigDigest,
        solutionVersion: alignment?.version ?? target.solutionVersion,
      };
      const bundle = await this.bundles.create(access, model, {
        name: `${source.solutionId}@${identity.solutionVersion}-rollback`,
        baseBundleDigest: source.bundleDigest, ontologyRelease: model.release,
        pipelines: rollbackPipelines, solutionConfigDigest: identity.solutionConfigDigest,
      }, tx);
      const installation = await this.insertReceipt(access, model, identity, bundle.bundleDigest, {
        parameters: target.details.parameters,
        connectionNames: target.details.connectionNames,
        ...(targetConnectionSpecs.length ? { connectionSpecs: targetConnectionSpecs } : {}),
        ...(stagedRollbackConnections.length
          ? {
              stagedConnections: stagedRollbackConnections,
              stagedConnectionBaselines: stagedRollbackConnectionBaselines,
            }
          : {}),
        ...(hasManagedPolicies ? { requiredPolicies: targetRequiredPolicies } : {}),
        pipelines: rollbackPipelines,
        views: target.details.views,
        baseInstallationId: source.id,
        ...(guard ? { evaluationGuard: guard } : {}),
        rollback: {
          request, targetInstallationId: target.id, targetBundleDigest, targetPackageDigest,
          targetDefinitionDigest: targetModel.digest, historicalRuntimeId: targetModel.runtimeId,
          sourceDefinitionDigest: live.digest, sourceRuntimeId: live.runtimeId, sourcePackageDigest: source.packageDigest,
          ...(hasManagedPolicies
            ? { restorePolicies: true, previousRequiredPolicies: targetRequiredPolicies }
            : {}),
        },
      }, tx, true);
      await asCatalog(() => this.db.query(
        `UPDATE ${this.db.schema}.releases SET solution_installation_id=$2 WHERE digest=$1`, [model.release, installation.id], tx,
      ));
      return { installation, preparedRelease: model.release, bundleDigest: bundle.bundleDigest };
    }, true));
  }

  async activateUpgrade(access: Access, metadata: Metadata, bindings: Bindings, publisher: Access, installationId: string,
    evidenceIds: readonly string[] = [], reviewedDwell?: ReviewedDwellContinuity,
    options?: {
      additionalRequiredPolicies?: readonly (string | RequiredPolicySpec)[];
      expectedEffectivePolicyDigest?: string;
      online?: boolean;
      allowLiveApprovals?: boolean;
    }) {
    return this.db.withOwner(access.actorOwner, () => metadata.publicationTransaction(this.db, access.actorOwner, async (tx, asCatalog) => {
      await access.refresh(tx);
      access.requireWriteScope(access.principal.owner);
      const pending = await this.getInstallation(access, installationId, tx);
      if (pending.ontology !== metadata.ontologyId) throw new Conflict('Installation Ontology does not match the publication target');
      const live = await metadata.active(metadata.ontologyId, tx);
      await publisher.refresh(tx);
      publisher.require(metadata.ontologyId, 'manage_definition', metadata.ontologyId);
      const guard = pending.details.evaluationGuard;
      if (reviewedDwell && (!guard || pending.details.rollback || reviewedDwell.installationId !== pending.id
        || reviewedDwell.targetRelease !== pending.ontologyRelease))
        throw new Conflict('Reviewed dwell continuity requires the exact guarded Solution upgrade');
      const extraPolicies = options?.additionalRequiredPolicies?.length
        ? options.additionalRequiredPolicies.map(p => (typeof p === 'string' ? { policy: p } : p))
        : [];
      if (pending.state === 'installed' && live.release === pending.ontologyRelease) {
        const activation = pending.details.evaluationActivation;
        if (guard && (!activation || activation.actor !== evaluationActor(access)
          || (evidenceIds.length && digest([...evidenceIds].sort()) !== digest(activation.evidenceIds)))) throw staleEvidence();
        metadata.checkBindings(live, bindings);
        const liveFull = await this.bundles.getFullPolicy(publisher, live, tx);
        const livePolicyConfig = {
          ...(liveFull.trustedEvaluators ? { trustedEvaluators: liveFull.trustedEvaluators } : {}),
          ...(liveFull.requireDistinctFromCreator !== undefined
            ? { requireDistinctFromCreator: liveFull.requireDistinctFromCreator }
            : {}),
          ...(liveFull.enforcedArtifactKinds ? { enforcedArtifactKinds: liveFull.enforcedArtifactKinds } : {}),
          ...(liveFull.enforcedChangeClasses ? { enforcedChangeClasses: liveFull.enforcedChangeClasses } : {}),
        };
        const liveEffectivePolicies = extraPolicies.length
          ? mergeBundlePolicies(liveFull.requiredPolicies, extraPolicies, livePolicyConfig)
          : liveFull.requiredPolicies;
        const liveEffectivePolicyDigest = computeEffectivePolicyDigest(liveEffectivePolicies, livePolicyConfig);
        if (options?.expectedEffectivePolicyDigest && liveEffectivePolicyDigest !== options.expectedEffectivePolicyDigest) {
          throw new Conflict(
            `Effective policy digest mismatch on activated upgrade: expected ${options.expectedEffectivePolicyDigest}, actual ${liveEffectivePolicyDigest}`,
          );
        }
        return {
          installation: pending,
          model: live,
          effectivePolicyDigest: liveEffectivePolicyDigest,
          effectivePolicies: liveEffectivePolicies,
        };
      }
      if (guard && (pending.state !== 'upgrade_prepared' || !pending.bundleDigest)) throw staleEvidence();
      if (pending.state !== 'upgrade_prepared' || !pending.bundleDigest) throw new Conflict('Installation is not a prepared Solution upgrade');
      const model = await metadata.get(pending.ontologyRelease, tx);
      const bundle = await this.bundles.get(access, model, pending.bundleDigest, tx);
      if (guard && bundle.state === 'superseded') throw staleEvidence();
      if (bundle.state === 'superseded') throw new Conflict('Prepared Solution bundle has been superseded');
      const { rows: [base] } = await this.db.query(
        `SELECT * FROM ${this.db.schema}.solution_installations WHERE owner=$1 AND ontology=$2 AND customer_id=$3 AND solution_id=$4 AND state='installed'
         ORDER BY sequence DESC LIMIT 1 FOR UPDATE`, [pending.owner, pending.ontology, pending.customerId, pending.solutionId], tx,
      );
      const alignment = base && await this.alignment(mapInstallationRow(base), tx);
      if (!base || (pending.details.baseInstallationId && base.id !== pending.details.baseInstallationId)
        || (pending.details.alignmentBundleDigest ?? null) !== (alignment?.bundleDigest ?? null)
        || bundle.baseBundleDigest !== (alignment?.bundleDigest ?? base.bundle_digest)
        || ((alignment?.ontologyRelease ?? base.ontology_release) !== live.release && live.release !== pending.ontologyRelease)) {
        if (guard) throw staleEvidence();
        throw new Conflict('Prepared upgrade no longer matches the current installation');
      }
      if (!guard && evidenceIds.length) throw staleEvidence();
      if (guard) {
        try {
          await asCatalog(() => metadata.fenceSolutionEvaluation(tx));
        } catch (error) {
          if ((error as { code?: string }).code === '55P03') throw staleEvidence();
          throw error;
        }
      }
      await asCatalog(async () => {
        if (pending.details.rollback) {
          const { request } = pending.details.rollback;
          if (base.id !== request.installationId || live.release !== request.expectedRelease
            || base.bundle_digest !== request.expectedBundleDigest || model.runtimeId !== request.expectedRuntimeId) {
            throw new Conflict('Rollback no longer owns the active installation and release');
          }
          await metadata.requireLosslessRollback(live, model, tx);
        }
      });
      if (guard) {
        await access.refresh(tx);
        access.requireWriteScope(access.principal.owner);
        await publisher.refresh(tx);
        publisher.require(metadata.ontologyId, 'manage_definition', metadata.ontologyId);
        const currentBundle = await this.bundles.get(access, model, bundle.bundleDigest, tx);
        if (currentBundle.state === 'superseded'
          || digest(await this.bundles.getFullPolicy(access, model, tx)) !== guard.evaluationPolicyDigest) throw staleEvidence();
        const basis = await asCatalog(() => metadata.solutionEvaluationBasis(live, model, access.readableScopes, tx));
        await requireSolutionEvidence(this.db, access, pending, live.release, model, basis, evidenceIds, tx);
      }
      const previousConnectionSpecs: z.output<typeof registerDataConnectionSchema>[] = [];
      for (const spec of pending.details.stagedConnections ?? []) {
        const baseline = pending.details.stagedConnectionBaselines?.[spec.name];
        if (baseline) {
          await this.db.query(
            `SELECT 1 FROM ${this.db.schema}.data_connections WHERE owner=$1 AND ontology=$2 AND name=$3 FOR UPDATE`,
            [pending.owner, pending.ontology, spec.name], tx,
          );
          const current = await this.connections.get(access, model, spec.name, tx);
          if (existingConnectionConfigDigest(current) !== baseline) throw new Conflict(`Connection "${spec.name}" changed after preparation`);
          previousConnectionSpecs.push(connectionRecordToSpec(current));
        } else {
          const existing = (await this.db.query(
            `SELECT 1 FROM ${this.db.schema}.data_connections WHERE owner=$1 AND ontology=$2 AND name=$3 FOR UPDATE`,
            [pending.owner, pending.ontology, spec.name], tx,
          )).rowCount;
          if (existing) {
            const current = await this.connections.get(access, model, spec.name, tx);
            if (existingConnectionConfigDigest(current) !== connectionConfigDigest(spec)) {
              throw new Conflict(`Connection "${spec.name}" was created concurrently with a different configuration`);
            }
          }
        }
        await this.connections.register(access, model, spec, tx);
      }
      const activatedPipelines: SolutionInstallationRecord['details']['pipelines'] = {
        ...pending.details.pipelines,
      };
      for (const stagedPipe of pending.details.stagedPipelines ?? []) {
        const rec = await this.requirePipelines().register(access, model, stagedPipe.spec, tx);
        activatedPipelines[stagedPipe.alias] = {
          pipelineId: rec.id,
          version: rec.version,
          definitionDigest: rec.definitionDigest,
        };
      }
      let previousRequiredPolicies: RequiredPolicySpec[] | undefined;
      let effectivePolicyDigest = '';
      let effectivePolicies: RequiredPolicySpec[] = [];
      await asCatalog(async () => {
        if (!pending.details.rollback?.restorePolicies) {
          previousRequiredPolicies = await this.bundles.getPolicy(publisher, model, tx);
          await this.applyPolicy(publisher, model, pending.details.requiredPolicies ?? [], tx);
        }
        const activeFullPolicy = await this.bundles.getFullPolicy(publisher, model, tx);
        const activePolicyConfig = {
          ...(activeFullPolicy.trustedEvaluators ? { trustedEvaluators: activeFullPolicy.trustedEvaluators } : {}),
          ...(activeFullPolicy.requireDistinctFromCreator !== undefined
            ? { requireDistinctFromCreator: activeFullPolicy.requireDistinctFromCreator }
            : {}),
          ...(activeFullPolicy.enforcedArtifactKinds ? { enforcedArtifactKinds: activeFullPolicy.enforcedArtifactKinds } : {}),
          ...(activeFullPolicy.enforcedChangeClasses ? { enforcedChangeClasses: activeFullPolicy.enforcedChangeClasses } : {}),
        };
        effectivePolicies = extraPolicies.length
          ? mergeBundlePolicies(activeFullPolicy.requiredPolicies, extraPolicies, activePolicyConfig)
          : activeFullPolicy.requiredPolicies;
        effectivePolicyDigest = computeEffectivePolicyDigest(effectivePolicies, activePolicyConfig);
        if (options?.expectedEffectivePolicyDigest && effectivePolicyDigest !== options.expectedEffectivePolicyDigest) {
          throw new Conflict(
            `Effective policy digest mismatch between gate preflight and activation: expected ${options.expectedEffectivePolicyDigest}, actual ${effectivePolicyDigest}`,
          );
        }
        if (live.release === pending.ontologyRelease) {
          // Pre-atomicity versions could publish the release and crash before updating the installation.
          // Recheck its exact bundle even though Metadata.activate will return early.
          await requireBundleEvaluation(this.db, tx, model, bundle.manifest.projectionFingerprint, {
            expectedBundleDigest: bundle.bundleDigest,
            owner: pending.owner,
            ...(extraPolicies.length ? { additionalRequiredPolicies: extraPolicies } : {}),
          });
        }
        await metadata.activate(model.release, bindings, publisher, tx, {
          solutionInstallationId: pending.id,
          reviewedDwell,
          expectedBundleDigest: bundle.bundleDigest,
          ...(extraPolicies.length ? { additionalRequiredPolicies: extraPolicies } : {}),
          ...(options?.online !== undefined ? { online: options.online } : {}),
          ...(options?.allowLiveApprovals !== undefined ? { allowLiveApprovals: options.allowLiveApprovals } : {}),
        });
        if (pending.details.rollback?.restorePolicies) {
          const restoreList = pending.details.rollback.previousRequiredPolicies ?? [];
          const fullPolicy = await this.bundles.getFullPolicy(publisher, model, tx);
          const preservedConfig = {
            ...(fullPolicy.trustedEvaluators ? { trustedEvaluators: fullPolicy.trustedEvaluators } : {}),
            ...(fullPolicy.requireDistinctFromCreator !== undefined
              ? { requireDistinctFromCreator: fullPolicy.requireDistinctFromCreator }
              : {}),
            ...(fullPolicy.enforcedArtifactKinds ? { enforcedArtifactKinds: fullPolicy.enforcedArtifactKinds } : {}),
            ...(fullPolicy.enforcedChangeClasses ? { enforcedChangeClasses: fullPolicy.enforcedChangeClasses } : {}),
          };
          if (restoreList.length === 0 && Object.keys(preservedConfig).length === 0) {
            await this.db.query(
              `DELETE FROM ${this.db.schema}.bundle_evaluation_policy WHERE ontology=$1`,
              [model.document.id],
              tx,
            );
          } else {
            await this.bundles.setPolicy(
              publisher,
              model,
              { requiredPolicies: serializePolicyInputs(restoreList), ...preservedConfig },
              tx,
            );
          }
        }
      });
      await this.db.query(`UPDATE ${this.db.schema}.solution_installations SET state='superseded' WHERE id=$1 AND owner=$2`, [base.id, pending.owner], tx);
      const activationDetailsPatch: Record<string, unknown> = {
        pipelines: activatedPipelines,
        ...(previousConnectionSpecs.length ? { previousConnectionSpecs } : {}),
        ...(previousRequiredPolicies !== undefined ? { previousRequiredPolicies } : {}),
        ...(guard ? { evaluationActivation: { actor: evaluationActor(access), evidenceIds: [...evidenceIds].sort() } } : {}),
      };
      const { rows: [row] } = await this.db.query(
        `UPDATE ${this.db.schema}.solution_installations SET state='installed', details=details || $3::jsonb
         WHERE id=$1 AND owner=$2 AND state='upgrade_prepared' RETURNING *`,
        [pending.id, pending.owner, JSON.stringify(activationDetailsPatch)], tx,
      );
      if (!row) throw new Conflict('Prepared installation changed concurrently');
      return { installation: mapInstallationRow(row), model, effectivePolicyDigest, effectivePolicies };
    }));
  }

  async getInstallation(access: Access, installationId: string, client?: Sql): Promise<SolutionInstallationRecord> {
    return getSolutionInstallation(this.db, access, installationId, client);
  }

  async listInstallations(
    access: Access,
    filter?: { customerId?: string; solutionId?: string },
    client?: Sql,
  ): Promise<SolutionInstallationRecord[]> {
    return listSolutionInstallations(this.db, access, filter, client);
  }
}

export async function listSolutionInstallJobs(db: Database, access: Access, ontology: string,
  filter: { customerId?: string; solutionId?: string } = {}) {
  access.requireReadScope(access.principal.owner);
  access.require(ontology, 'view_definition', ontology);
  return db.withOwner(access.actorOwner, async () => (await db.query(
    `SELECT ontology,customer_id AS "customerId",solution_id AS "solutionId",package_digest AS "packageDigest",
       overlay_digest AS "overlayDigest",config_digest AS "solutionConfigDigest",state,installation_id AS "installationId",updated_at AS "updatedAt"
     FROM ${db.schema}.solution_install_jobs WHERE owner=$1 AND ontology=$2 AND ($3::text IS NULL OR customer_id=$3)
       AND ($4::text IS NULL OR solution_id=$4) ORDER BY updated_at DESC,config_digest`,
    [access.principal.owner, ontology, filter.customerId ?? null, filter.solutionId ?? null],
  )).rows);
}

export async function getSolutionInstallation(
  db: Database,
  access: Access,
  installationId: string,
  client?: Sql,
): Promise<SolutionInstallationRecord> {
  const scopeOwner = access.principal.owner;
  access.requireReadScope(scopeOwner);
  const row = await db.withOwner(access.actorOwner, async () => {
    const res = await db.query<Record<string, unknown>>(
      `SELECT * FROM ${db.schema}.solution_installations WHERE id=$1 AND owner=$2`,
      [installationId, scopeOwner],
      client,
    );
    return res.rows[0];
  });
  if (!row) throw new NotFound('Solution installation not found');
  return mapInstallationRow(row);
}

export async function listSolutionInstallations(
  db: Database,
  access: Access,
  filter?: { customerId?: string; solutionId?: string },
  client?: Sql,
): Promise<SolutionInstallationRecord[]> {
  const scopeOwner = access.principal.owner;
  access.requireReadScope(scopeOwner);
  const rows = await db.withOwner(access.actorOwner, async () => {
    const params: unknown[] = [scopeOwner];
    let sql = `SELECT * FROM ${db.schema}.solution_installations WHERE owner=$1`;
    if (filter?.customerId) {
      params.push(filter.customerId);
      sql += ` AND customer_id=$${params.length}`;
    }
    if (filter?.solutionId) {
      params.push(filter.solutionId);
      sql += ` AND solution_id=$${params.length}`;
    }
    sql += ' ORDER BY sequence DESC LIMIT 100';
    return (await db.query<Record<string, unknown>>(sql, params, client)).rows;
  });
  return rows.map(mapInstallationRow);
}
