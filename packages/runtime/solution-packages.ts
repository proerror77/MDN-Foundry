import { randomUUID } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { isAbsolute } from 'node:path';
import { z } from 'zod';
import { Conflict, InvalidInput, NotFound, digest } from '../core/identity.js';
import { Ontology } from '../ontology/model.js';
import { ontologyName, type OntologyDocument } from '../ontology/schema.js';
import { Access } from './access.js';
import {
  CandidateBundles,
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
import type { Bindings, Metadata, PublishedOntology } from './metadata.js';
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
  kind: z.enum(['list', 'detail', 'action_form', 'approval_queue', 'metric']),
  objectType: ontologyName,
  action: ontologyName.optional(),
  columns: z.array(ontologyName).max(32).optional(),
  where: z.record(ontologyName, z.union([z.string(), z.number(), z.boolean(), z.null()])).optional(),
});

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
    stagedConnections?: z.output<typeof registerDataConnectionSchema>[];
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

  // Validate declarative view definitions against resolved Ontology
  const viewIds = new Set<string>();
  for (const view of input.views) {
    if (viewIds.has(view.id)) throw new InvalidInput(`Duplicate view id "${view.id}"`);
    viewIds.add(view.id);
    const ot = model.objects.get(view.objectType);
    if (!ot) throw new InvalidInput(`View "${view.id}" references unknown ObjectType "${view.objectType}"`);
    if (view.action && !model.actions.has(view.action)) {
      throw new InvalidInput(`View "${view.id}" references unknown Action "${view.action}"`);
    }
    for (const col of [...(view.columns ?? []), ...Object.keys(view.where ?? {})]) {
      if (!ot.properties[col]) {
        throw new InvalidInput(`View "${view.id}" references unknown property "${view.objectType}.${col}"`);
      }
    }
  }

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

  const overlay = solutionOverlaySchema.parse(rawOverlay);

  // 1. Validate & resolve parameters (reject undeclared keys, enforce required & types)
  const specByName = new Map(pkg.parameters.map(p => [p.name, p]));
  for (const suppliedKey of Object.keys(overlay.parameters)) {
    if (!specByName.has(suppliedKey)) {
      throw new InvalidInput(`Unknown overlay parameter "${suppliedKey}" not declared by solution ${pkg.solutionId}`);
    }
  }
  const resolvedParameters: Record<string, string | number | boolean> = {};
  for (const spec of pkg.parameters) {
    const val = overlay.parameters[spec.name] !== undefined ? overlay.parameters[spec.name] : spec.default;
    if (val === undefined) {
      if (spec.required) throw new InvalidInput(`Missing required solution parameter "${spec.name}"`);
      continue;
    }
    checkParamValueKind(spec.name, spec.kind, val);
    resolvedParameters[spec.name] = val;
  }

  // 2. Apply optional ontologyId override and datasourcePropertyOverrides to a fresh OntologyDocument clone & compile
  const resolvedDoc: OntologyDocument = structuredClone(pkg.ontologyPackage.document);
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

  // 3. Validate customer connection names are unique
  const connectionNames = new Set<string>();
  for (const conn of overlay.dataConnections) {
    if (connectionNames.has(conn.name)) {
      throw new InvalidInput(`Duplicate customer dataConnection name "${conn.name}"`);
    }
    if (conn.datasource && !resolvedOntology.sources.has(conn.datasource)) {
      throw new InvalidInput(`Customer connection "${conn.name}" targets unknown DataSource "${conn.datasource}"`);
    }
    connectionNames.add(conn.name);
  }

  // 4. Resolve pipeline templates with customer connection & column mapping overrides
  const templateAliases = new Set(pkg.pipelineTemplates.map(t => t.alias));
  for (const overrideAlias of Object.keys(overlay.pipelineInputOverrides)) {
    if (!templateAliases.has(overrideAlias)) {
      throw new InvalidInput(`Pipeline override targets unknown template alias "${overrideAlias}"`);
    }
  }
  const resolvedPipelines = pkg.pipelineTemplates.map(tpl => {
    const override = overlay.pipelineInputOverrides[tpl.alias];
    const def = structuredClone(tpl.definition);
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
    dataConnections: overlay.dataConnections,
    pipelines: resolvedPipelines,
    requiredPolicies,
    views: pkg.views,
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
  const overlay = solutionOverlaySchema.parse(JSON.parse(await readFile(overlayPath, 'utf8')));
  const resolved = resolveSolutionForCustomer(pkg, overlay);
  return { pkg, overlay, resolved };
}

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
  dataConnections: DataConnectionOptions;
  pipelines?: PipelinesOptions;
}

export class SolutionInstaller {
  private readonly connections: DataConnections;
  private readonly pipelines: Pipelines;
  private readonly bundles: CandidateBundles;

  constructor(private readonly db: Database, options: SolutionInstallerOptions) {
    const pipelineOpts: PipelinesOptions = options.pipelines ?? options.dataConnections;
    this.connections = new DataConnections(db, {
      allowedInputRoots: options.dataConnections.allowedInputRoots,
      secrets: options.dataConnections.secrets,
    });
    this.pipelines = new Pipelines(db, pipelineOpts);
    this.bundles = new CandidateBundles(db, pipelineOpts);
  }

  /**
   * Installs a parameterized `SolutionPackage` into a fresh customer environment (isolated PostgreSQL
   * schema or isolated Organization scope), publishing the customer's resolved Ontology, registering D1
   * connections & pipelines, configuring D2 bundle activation policies, creating the baseline Candidate Bundle,
   * and recording an immutable `solution_installations` receipt.
   */
  async install(
    access: Access,
    metadata: Metadata,
    bindings: Bindings,
    publisher: Access,
    rawPkg: unknown,
    rawOverlay: unknown,
  ): Promise<{
    installation: SolutionInstallationRecord;
    model: PublishedOntology;
    connections: DataConnectionRecord[];
    pipelines: Record<string, PipelineDefinitionRecord>;
    bundle: CandidateBundleRecord;
    resolved: ResolvedCustomerSolution;
  }> {
    const resolved = resolveSolutionForCustomer(rawPkg, rawOverlay);
    if (resolved.resolvedDocument.id !== metadata.ontologyId) {
      throw new Conflict(`Solution Ontology "${resolved.resolvedDocument.id}" does not match Metadata target "${metadata.ontologyId}"`);
    }
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    if (resolved.organizationId && scopeOwner !== `org:${resolved.organizationId}`) {
      throw new Conflict(`Overlay targets organization "${resolved.organizationId}" but Access scope is "${scopeOwner}"`);
    }

    // Fail closed if this Ontology ID is already published in this schema: a single schema-global
    // Ontology cannot be independently owned by multiple customer organizations. Use an isolated
    // database schema per customer or supply a unique `overlay.ontologyId`.
    const alreadyActive = await this.db.query<{ release: string }>(
      `SELECT release FROM ${this.db.schema}.ontology WHERE id=$1`,
      [resolved.resolvedDocument.id],
    );
    if (alreadyActive.rows.length > 0) {
      throw new Conflict(
        `Ontology "${resolved.resolvedDocument.id}" is already published in this schema; use an isolated database schema per customer or supply a unique overlay.ontologyId`,
      );
    }

    // Initial install publishes the customer's resolved Ontology release
    const model = await metadata.publish(resolved.resolvedDocument, bindings, publisher);

    // Refresh grants/visibility on the newly published Ontology before registering D1/D2 resources
    await access.refresh();
    await publisher.refresh();

    const registeredConnections: DataConnectionRecord[] = [];
    for (const connSpec of resolved.dataConnections) {
      registeredConnections.push(await this.connections.register(access, model, connSpec));
    }

    const registeredPipelines: Record<string, PipelineDefinitionRecord> = {};
    const bundlePipelineRefs: Record<string, { pipelineId: string; version: string; definitionDigest: string }> = {};
    for (const pipeSpec of resolved.pipelines) {
      const rec = await this.pipelines.register(access, model, {
        name: pipeSpec.name,
        version: pipeSpec.version,
        targetDatasource: pipeSpec.targetDatasource,
        definition: pipeSpec.definition,
      });
      registeredPipelines[pipeSpec.alias] = rec;
      bundlePipelineRefs[pipeSpec.alias] = {
        pipelineId: rec.id,
        version: rec.version,
        definitionDigest: rec.definitionDigest,
      };
    }

    // Configure D2 required activation policies (for subsequent upgrades!)
    if (resolved.requiredPolicies.length > 0) {
      await this.bundles.setPolicy(publisher, model, {
        requiredPolicies: serializePolicyInputs(resolved.requiredPolicies),
      });
    }

    const bundle = await this.bundles.create(access, model, {
      name: `${resolved.solutionId}@${resolved.solutionVersion}-${resolved.customerId}`,
      ontologyRelease: model.release,
      pipelines: bundlePipelineRefs,
      solutionConfigDigest: resolved.solutionConfigDigest,
    });

    const id = randomUUID();
    const details: SolutionInstallationRecord['details'] = {
      parameters: resolved.resolvedParameters,
      connectionNames: registeredConnections.map(c => c.name),
      pipelines: bundlePipelineRefs,
      views: resolved.views,
    };

    const row = await this.db.withOwner(access.actorOwner, async () => {
      const res = await this.db.query<Record<string, unknown>>(
        `INSERT INTO ${this.db.schema}.solution_installations
          (id, owner, customer_id, ontology, solution_id, solution_version, package_digest, overlay_digest,
           solution_config_digest, ontology_release, bundle_digest, state, details, installed_by)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'installed',$12,$13)
         RETURNING *`,
        [
          id,
          scopeOwner,
          resolved.customerId,
          model.document.id,
          resolved.solutionId,
          resolved.solutionVersion,
          resolved.packageDigest,
          resolved.overlayDigest,
          resolved.solutionConfigDigest,
          model.release,
          bundle.bundleDigest,
          JSON.stringify(details),
          access.actorOwner,
        ],
      );
      return res.rows[0]!;
    });

    return {
      installation: mapInstallationRow(row),
      model,
      connections: registeredConnections,
      pipelines: registeredPipelines,
      bundle,
      resolved,
    };
  }

  /**
   * Prepares an upgrade of a customer installation to a newer `SolutionPackage` version WITHOUT
   * activating it yet: prepares the candidate Ontology release, registers updated D1 pipelines,
   * monotonically updates D2 policies, creates a D2 Candidate Bundle chained to the prior installed
   * bundle (`baseBundleDigest`), and records an `'upgrade_prepared'` installation receipt.
   * Callers run D2 evaluations against the returned `bundle.bundleDigest`, then call `activateUpgrade()`.
   */
  async prepareUpgrade(
    access: Access,
    metadata: Metadata,
    bindings: Bindings,
    publisher: Access,
    rawPkg: unknown,
    rawOverlay: unknown,
  ): Promise<{
    installation: SolutionInstallationRecord;
    preparedModel: PublishedOntology;
    connections: DataConnectionRecord[];
    pipelines: Record<string, PipelineDefinitionRecord>;
    bundle: CandidateBundleRecord;
    resolved: ResolvedCustomerSolution;
  }> {
    const resolved = resolveSolutionForCustomer(rawPkg, rawOverlay);
    if (resolved.resolvedDocument.id !== metadata.ontologyId) {
      throw new Conflict(`Solution Ontology "${resolved.resolvedDocument.id}" does not match Metadata target "${metadata.ontologyId}"`);
    }
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    if (resolved.organizationId && scopeOwner !== `org:${resolved.organizationId}`) {
      throw new Conflict(`Overlay targets organization "${resolved.organizationId}" but Access scope is "${scopeOwner}"`);
    }

    // Locate latest active installation for this customer + solution
    const previous = await this.db.withOwner(access.actorOwner, async () => {
      const res = await this.db.query<Record<string, unknown>>(
        `SELECT * FROM ${this.db.schema}.solution_installations
         WHERE owner=$1 AND customer_id=$2 AND solution_id=$3 AND state='installed'
         ORDER BY sequence DESC LIMIT 1`,
        [scopeOwner, resolved.customerId, resolved.solutionId],
      );
      return res.rows[0] ? mapInstallationRow(res.rows[0]) : undefined;
    });
    if (!previous) {
      throw new NotFound(`No active installation found for customer "${resolved.customerId}" and solution "${resolved.solutionId}"`);
    }

    const preparedModel = await metadata.prepare(resolved.resolvedDocument, bindings, publisher);

    // Stage mutated connection configs rather than overwriting live connections before activation.
    // Brand-new connection names are registered immediately; unchanged existing connections are reused.
    const existingConnections = new Map(
      (await this.connections.list(access, preparedModel)).map(c => [c.name, c]),
    );
    const registeredConnections: DataConnectionRecord[] = [];
    const stagedConnections: z.output<typeof registerDataConnectionSchema>[] = [];
    for (const connSpec of resolved.dataConnections) {
      const existing = existingConnections.get(connSpec.name);
      if (!existing) {
        registeredConnections.push(await this.connections.register(access, preparedModel, connSpec));
      } else if (existingConnectionConfigDigest(existing) === connectionConfigDigest(connSpec)) {
        registeredConnections.push(existing);
      } else {
        stagedConnections.push(connSpec);
        registeredConnections.push(existing);
      }
    }

    const registeredPipelines: Record<string, PipelineDefinitionRecord> = {};
    const bundlePipelineRefs: Record<string, { pipelineId: string; version: string; definitionDigest: string }> = {};
    for (const pipeSpec of resolved.pipelines) {
      const rec = await this.pipelines.register(access, preparedModel, {
        name: pipeSpec.name,
        version: pipeSpec.version,
        targetDatasource: pipeSpec.targetDatasource,
        definition: pipeSpec.definition,
      });
      registeredPipelines[pipeSpec.alias] = rec;
      bundlePipelineRefs[pipeSpec.alias] = {
        pipelineId: rec.id,
        version: rec.version,
        definitionDigest: rec.definitionDigest,
      };
    }

    if (resolved.requiredPolicies.length > 0) {
      await this.bundles.setPolicy(publisher, preparedModel, {
        requiredPolicies: serializePolicyInputs(resolved.requiredPolicies),
      });
    }

    const bundle = await this.bundles.create(access, preparedModel, {
      name: `${resolved.solutionId}@${resolved.solutionVersion}-${resolved.customerId}`,
      ...(previous.bundleDigest ? { baseBundleDigest: previous.bundleDigest } : {}),
      ontologyRelease: preparedModel.release,
      pipelines: bundlePipelineRefs,
      solutionConfigDigest: resolved.solutionConfigDigest,
    });

    const id = randomUUID();
    const details: SolutionInstallationRecord['details'] = {
      parameters: resolved.resolvedParameters,
      connectionNames: resolved.dataConnections.map(c => c.name),
      ...(stagedConnections.length > 0 ? { stagedConnections } : {}),
      pipelines: bundlePipelineRefs,
      views: resolved.views,
    };

    const row = await this.db.withOwner(access.actorOwner, async () => {
      const res = await this.db.query<Record<string, unknown>>(
        `INSERT INTO ${this.db.schema}.solution_installations
          (id, owner, customer_id, ontology, solution_id, solution_version, package_digest, overlay_digest,
           solution_config_digest, ontology_release, bundle_digest, state, details, installed_by)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'upgrade_prepared',$12,$13)
         RETURNING *`,
        [
          id,
          scopeOwner,
          resolved.customerId,
          preparedModel.document.id,
          resolved.solutionId,
          resolved.solutionVersion,
          resolved.packageDigest,
          resolved.overlayDigest,
          resolved.solutionConfigDigest,
          preparedModel.release,
          bundle.bundleDigest,
          JSON.stringify(details),
          access.actorOwner,
        ],
      );
      return res.rows[0]!;
    });

    return {
      installation: mapInstallationRow(row),
      preparedModel,
      connections: registeredConnections,
      pipelines: registeredPipelines,
      bundle,
      resolved,
    };
  }

  /**
   * Activates a prepared solution upgrade through Foundry's synchronous `Metadata.activate()` gate
   * (enforcing D2 `requireBundleEvaluation`), then transitions the prior installation to `'superseded'`
   * and the new installation to `'installed'`.
   */
  async activateUpgrade(
    access: Access,
    metadata: Metadata,
    bindings: Bindings,
    publisher: Access,
    installationId: string,
  ): Promise<{ installation: SolutionInstallationRecord; model: PublishedOntology }> {
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);

    const pending = await this.getInstallation(access, installationId);
    if (pending.state !== 'upgrade_prepared') {
      throw new Conflict(`Installation ${installationId} is in state "${pending.state}", expected "upgrade_prepared"`);
    }
    if (pending.ontology !== metadata.ontologyId) {
      throw new Conflict(`Installation Ontology "${pending.ontology}" does not match Metadata target "${metadata.ontologyId}"`);
    }
    if (pending.bundleDigest) {
      const preparedModel = await metadata.get(pending.ontologyRelease);
      const bundle = await this.bundles.get(access, preparedModel, pending.bundleDigest);
      if (bundle.state === 'superseded') {
        throw new Conflict(`Prepared upgrade bundle ${pending.bundleDigest.slice(0, 12)} has been superseded`);
      }
    }

    // Synchronous D2 activation gate runs atomically inside Metadata.activate(), bound to this exact bundleDigest!
    const model = await metadata.activate(
      pending.ontologyRelease,
      bindings,
      publisher,
      undefined,
      pending.bundleDigest ? { expectedBundleDigest: pending.bundleDigest } : undefined,
    );

    // Apply any staged connection updates ONLY after activation succeeded
    for (const stagedConn of pending.details.stagedConnections ?? []) {
      await this.connections.register(access, model, stagedConn);
    }

    const updated = await this.db.withOwner(access.actorOwner, () =>
      this.db.transaction(async tx => {
        await this.db.query(
          `UPDATE ${this.db.schema}.solution_installations
           SET state='superseded'
           WHERE owner=$1 AND customer_id=$2 AND solution_id=$3 AND state='installed' AND id <> $4`,
          [scopeOwner, pending.customerId, pending.solutionId, pending.id],
          tx,
        );
        const res = await this.db.query<Record<string, unknown>>(
          `UPDATE ${this.db.schema}.solution_installations
           SET state='installed'
           WHERE id=$1 AND owner=$2 AND state='upgrade_prepared'
           RETURNING *`,
          [pending.id, scopeOwner],
          tx,
        );
        if (!res.rows[0]) throw new Conflict('Prepared upgrade state changed concurrently');
        return mapInstallationRow(res.rows[0]);
      }),
    );

    return { installation: updated, model };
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
