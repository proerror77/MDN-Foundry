import { createHash } from 'node:crypto';
import { z } from 'zod';
import { Conflict, InvalidInput, NotFound, digest } from '../core/identity.js';
import { Ontology } from '../ontology/model.js';
import {
  componentImplementationSchema,
  ontologyName,
  type OntologyDocument,
} from '../ontology/schema.js';
import type { Access } from './access.js';
import { CandidateBundles } from './candidate-bundles.js';
import { ComponentFunctions, componentWorld } from './component-functions.js';
import { DataConnections, type DataConnectionOptions } from './data-connections.js';
import type { Database, Sql } from './database.js';
import { canReuseProjectionInPlace, type Bindings, type Metadata, type PublishedOntology } from './metadata.js';
import { solutionOverlaySchema, type SolutionOverlay } from './solution-packages.js';

/**
 * Independent WASM Function (`mdn-function-v1`) and Customer Overlay (`mdn-overlay-v1`)
 * hot-update component packages for Apollo multi-component `apply_plan` rollouts.
 *
 * Unlike full `eigos-vm-v1` releases, component packages:
 * - Carry only the WASM binary + function contract patches OR the customer overlay JSON;
 * - Validate in-place projection compatibility (`canReuseProjectionInPlace`) and fail closed
 *   if a breaking schema change is attempted;
 * - Publish atomically via `Metadata.publish(..., { online: true })` so live Gateway, Worker,
 *   and Indexer processes pick up the updated Function/Overlay on the next request with ZERO
 *   process restarts and ZERO `npm ci`;
 * - Record `previous_release` in `applied_component_packages` + append-only `applied_component_history`
 *   for instant online rollback.
 */

const slugSchema = z.string().regex(/^[a-z0-9][a-z0-9_.-]{0,63}$/);
const semverSchema = z.string().regex(/^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-[A-Za-z0-9.-]+)?$/);
const sha256Schema = z.string().regex(/^[0-9a-f]{64}$/);
const relativeFileSchema = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_./-]{0,200}$/).refine(
  p => !p.includes('..') && !p.startsWith('/'),
  'wasmFile must be a safe relative path',
);

const compatibilityRangeSchema = z.strictObject({
  foundry: z.string().min(1).max(64),
  solution: z.string().min(1).max(64).optional(),
  ontology: z.string().min(1).max(64).optional(),
  apollo: z.string().min(1).max(64).optional(),
});

const componentMigrationSchema = z.strictObject({
  mode: z.literal('online').default('online'),
  reversible: z.literal(true).default(true),
});

export const functionPatchSchema = z.strictObject({
  apiName: ontologyName,
  description: z.string().min(1).max(1000).optional(),
  version: semverSchema,
  parameters: z.record(z.string(), z.unknown()).optional(),
  returns: z.record(z.string(), z.unknown()).optional(),
  source: ontologyName.optional(),
  edits: z.boolean().optional(),
  models: componentImplementationSchema.shape.models,
  stream: componentImplementationSchema.shape.stream,
  limits: componentImplementationSchema.shape.limits.default({
    fuel: 100_000_000,
    memoryMb: 64,
    deadlineMs: 5_000,
  }),
});

export type FunctionPatch = z.infer<typeof functionPatchSchema>;

export const functionPackageManifestInputSchema = z.strictObject({
  product: slugSchema,
  version: semverSchema,
  ontology: ontologyName,
  world: z.literal(componentWorld).default(componentWorld),
  wasmFile: relativeFileSchema.default('function.wasm'),
  wasmSha256: sha256Schema,
  functions: z.array(functionPatchSchema).min(1).max(32),
  compatibility: compatibilityRangeSchema,
  migration: componentMigrationSchema.default({ mode: 'online', reversible: true }),
});

export const functionPackageManifestSchema = functionPackageManifestInputSchema.extend({
  format: z.literal('mdn-function-v1'),
  kind: z.literal('function'),
  packageDigest: sha256Schema,
});

export type FunctionPackageManifest = z.infer<typeof functionPackageManifestSchema>;

export const overlayPackageManifestInputSchema = z.strictObject({
  product: slugSchema,
  version: semverSchema,
  solutionId: slugSchema,
  ontology: ontologyName,
  overlay: solutionOverlaySchema,
  compatibility: compatibilityRangeSchema,
  migration: componentMigrationSchema.default({ mode: 'online', reversible: true }),
});

export const overlayPackageManifestSchema = overlayPackageManifestInputSchema.extend({
  format: z.literal('mdn-overlay-v1'),
  kind: z.literal('overlay'),
  packageDigest: sha256Schema,
});

export type OverlayPackageManifest = z.infer<typeof overlayPackageManifestSchema>;

export interface AppliedComponentPackageRecord {
  ontology: string;
  kind: 'function' | 'overlay';
  product: string;
  version: string;
  packageDigest: string;
  archiveDigest: string | null;
  activeRelease: string;
  previousRelease: string | null;
  manifest: Record<string, unknown>;
  appliedBy: string;
  appliedAt: string;
}

function computeFunctionPackageDigest(payload: Omit<FunctionPackageManifest, 'packageDigest'>): string {
  return digest({
    format: payload.format,
    kind: payload.kind,
    product: payload.product,
    version: payload.version,
    ontology: payload.ontology,
    world: payload.world,
    wasmFile: payload.wasmFile,
    wasmSha256: payload.wasmSha256,
    functions: payload.functions,
    compatibility: payload.compatibility,
    migration: payload.migration,
  });
}

function computeOverlayPackageDigest(payload: Omit<OverlayPackageManifest, 'packageDigest'>): string {
  return digest({
    format: payload.format,
    kind: payload.kind,
    product: payload.product,
    version: payload.version,
    solutionId: payload.solutionId,
    ontology: payload.ontology,
    overlay: payload.overlay,
    compatibility: payload.compatibility,
    migration: payload.migration,
  });
}

export function createFunctionPackageManifest(
  raw: z.input<typeof functionPackageManifestInputSchema>,
): FunctionPackageManifest {
  const input = functionPackageManifestInputSchema.parse(raw);
  const body = {
    format: 'mdn-function-v1' as const,
    kind: 'function' as const,
    ...input,
  };
  return {
    ...body,
    packageDigest: computeFunctionPackageDigest(body),
  };
}

export function verifyFunctionPackageManifest(raw: unknown): FunctionPackageManifest {
  const manifest = functionPackageManifestSchema.parse(raw);
  const expected = computeFunctionPackageDigest({
    format: manifest.format,
    kind: manifest.kind,
    product: manifest.product,
    version: manifest.version,
    ontology: manifest.ontology,
    world: manifest.world,
    wasmFile: manifest.wasmFile,
    wasmSha256: manifest.wasmSha256,
    functions: manifest.functions,
    compatibility: manifest.compatibility,
    migration: manifest.migration,
  });
  if (expected !== manifest.packageDigest) {
    throw new InvalidInput('Function package manifest packageDigest does not match canonical contents');
  }
  return manifest;
}

export function createOverlayPackageManifest(
  raw: z.input<typeof overlayPackageManifestInputSchema>,
): OverlayPackageManifest {
  const input = overlayPackageManifestInputSchema.parse(raw);
  const body = {
    format: 'mdn-overlay-v1' as const,
    kind: 'overlay' as const,
    ...input,
  };
  return {
    ...body,
    packageDigest: computeOverlayPackageDigest(body),
  };
}

export function verifyOverlayPackageManifest(raw: unknown): OverlayPackageManifest {
  const manifest = overlayPackageManifestSchema.parse(raw);
  const expected = computeOverlayPackageDigest({
    format: manifest.format,
    kind: manifest.kind,
    product: manifest.product,
    version: manifest.version,
    solutionId: manifest.solutionId,
    ontology: manifest.ontology,
    overlay: manifest.overlay,
    compatibility: manifest.compatibility,
    migration: manifest.migration,
  });
  if (expected !== manifest.packageDigest) {
    throw new InvalidInput('Overlay package manifest packageDigest does not match canonical contents');
  }
  return manifest;
}

export async function initializeComponentPackages(db: Database, client?: Sql): Promise<void> {
  const s = db.schema;
  await db.query(
    `CREATE TABLE IF NOT EXISTS ${s}.applied_component_packages (
       ontology text NOT NULL,
       kind text NOT NULL CHECK (kind IN ('function', 'overlay')),
       product text NOT NULL,
       version text NOT NULL,
       package_digest text NOT NULL,
       archive_digest text,
       active_release text NOT NULL REFERENCES ${s}.releases(digest),
       previous_release text REFERENCES ${s}.releases(digest),
       manifest jsonb NOT NULL,
       applied_by text NOT NULL,
       applied_at timestamptz NOT NULL DEFAULT now(),
       PRIMARY KEY (ontology, kind, product)
     );
     CREATE TABLE IF NOT EXISTS ${s}.applied_component_history (
       sequence bigserial PRIMARY KEY,
       ontology text NOT NULL,
       kind text NOT NULL CHECK (kind IN ('function', 'overlay')),
       product text NOT NULL,
       action text NOT NULL CHECK (action IN ('apply', 'rollback')),
       version text NOT NULL,
       package_digest text NOT NULL,
       archive_digest text,
       active_release text NOT NULL REFERENCES ${s}.releases(digest),
       previous_release text REFERENCES ${s}.releases(digest),
       applied_by text NOT NULL,
       applied_at timestamptz NOT NULL DEFAULT now()
     );
     CREATE INDEX IF NOT EXISTS applied_component_history_lookup
       ON ${s}.applied_component_history (ontology, kind, product, sequence DESC);`,
    [],
    client,
  );
}

function mapAppliedComponentRow(row: Record<string, unknown>): AppliedComponentPackageRecord {
  return {
    ontology: String(row.ontology),
    kind: row.kind as 'function' | 'overlay',
    product: String(row.product),
    version: String(row.version),
    packageDigest: String(row.package_digest),
    archiveDigest: row.archive_digest ? String(row.archive_digest) : null,
    activeRelease: String(row.active_release),
    previousRelease: row.previous_release ? String(row.previous_release) : null,
    manifest: (row.manifest ?? {}) as Record<string, unknown>,
    appliedBy: String(row.applied_by),
    appliedAt: new Date(String(row.applied_at)).toISOString(),
  };
}

export async function listAppliedComponentPackages(
  db: Database,
  ontology: string,
  filter?: { kind?: 'function' | 'overlay'; product?: string },
  client?: Sql,
): Promise<AppliedComponentPackageRecord[]> {
  const reg = (await db.query<{ reg: string | null }>(`SELECT to_regclass($1) AS reg`, [`${db.schema}.applied_component_packages`], client)).rows[0]?.reg;
  if (!reg) return [];
  const params: unknown[] = [ontology];
  let sql = `SELECT * FROM ${db.schema}.applied_component_packages WHERE ontology = $1`;
  if (filter?.kind) {
    params.push(filter.kind);
    sql += ` AND kind = $${params.length}`;
  }
  if (filter?.product) {
    params.push(filter.product);
    sql += ` AND product = $${params.length}`;
  }
  sql += ` ORDER BY kind ASC, product ASC`;
  return (await db.query(sql, params, client)).rows.map(mapAppliedComponentRow);
}

function patchOntologyWithFunctions(
  baseDoc: OntologyDocument,
  manifest: FunctionPackageManifest,
): OntologyDocument {
  const next = structuredClone(baseDoc);
  for (const patch of manifest.functions) {
    const idx = next.functionTypes.findIndex(fn => fn.apiName === patch.apiName);
    const implementation = {
      kind: 'component' as const,
      sha256: manifest.wasmSha256,
      limits: patch.limits,
      ...(patch.models ? { models: patch.models } : {}),
      ...(patch.stream ? { stream: patch.stream } : {}),
    };
    if (idx >= 0) {
      const existing = next.functionTypes[idx]!;
      next.functionTypes[idx] = {
        ...existing,
        ...(patch.description !== undefined ? { description: patch.description } : {}),
        ...(patch.parameters !== undefined ? { parameters: patch.parameters } : {}),
        ...(patch.returns !== undefined ? { returns: patch.returns } : {}),
        ...(patch.source !== undefined ? { source: patch.source } : {}),
        ...(patch.edits !== undefined ? { edits: patch.edits } : {}),
        version: patch.version,
        implementation,
      };
    } else {
      if (!patch.description || !patch.parameters || !patch.returns) {
        throw new InvalidInput(
          `New component Function "${patch.apiName}" must declare description, parameters, and returns`,
        );
      }
      next.functionTypes.push({
        apiName: patch.apiName,
        description: patch.description,
        version: patch.version,
        parameters: patch.parameters,
        returns: patch.returns,
        ...(patch.source !== undefined ? { source: patch.source } : {}),
        ...(patch.edits !== undefined ? { edits: patch.edits } : {}),
        implementation,
      });
    }
  }
  return next;
}

function patchOntologyWithOverlay(
  baseDoc: OntologyDocument,
  overlay: SolutionOverlay,
): OntologyDocument {
  const next = structuredClone(baseDoc);
  for (const [datasourceName, fieldOverrides] of Object.entries(overlay.datasourcePropertyOverrides)) {
    const ds = next.dataSources?.find(item => item.apiName === datasourceName);
    if (!ds) {
      throw new InvalidInput(`Overlay references unknown datasource "${datasourceName}" in Ontology "${baseDoc.id}"`);
    }
    for (const [propName, pathExpr] of Object.entries(fieldOverrides)) {
      if (!(propName in ds.properties)) {
        throw new InvalidInput(`Overlay references unknown property "${propName}" on datasource "${datasourceName}"`);
      }
      ds.properties[propName] = pathExpr;
    }
  }
  return next;
}

export interface ComponentApplyReceipt {
  product: string;
  kind: 'function' | 'overlay';
  version: string;
  packageDigest: string;
  archiveDigest: string | null;
  ontology: string;
  release: string;
  previousRelease: string;
  definitionDigest: string;
  projection: string;
  inPlace: true;
  wasmSha256?: string;
  overlayDigest?: string;
}

/**
 * Hot-applies independent `mdn-function-v1` (WASM) and `mdn-overlay-v1` (Customer Overlay)
 * component packages online with zero process restart and instant rollback tracking.
 */
export class ComponentPackageApplier {
  constructor(
    private readonly db: Database,
    private readonly options: {
      componentFunctions?: ComponentFunctions;
      dataConnections?: DataConnectionOptions;
      /**
       * Allow persisting WASM bytes directly to `function_artifacts` when no native `function-host`
       * is configured (e.g. control-plane / pure-JS profile). Defaults to false (fail closed).
       */
      allowOfflineArtifactStore?: boolean;
    } = {},
  ) {}

  async applyFunctionPackage(
    metadata: Metadata,
    bindings: Bindings,
    access: Access,
    input: {
      manifest: unknown;
      wasmBytes: Buffer;
      archiveDigest?: string;
    },
  ): Promise<ComponentApplyReceipt> {
    const manifest = verifyFunctionPackageManifest(input.manifest);
    const actualSha = createHash('sha256').update(input.wasmBytes).digest('hex');
    if (actualSha !== manifest.wasmSha256) {
      throw new InvalidInput(
        `WASM artifact SHA-256 mismatch: expected ${manifest.wasmSha256}, got ${actualSha}`,
      );
    }
    const active = await metadata.active(manifest.ontology);
    access.require(manifest.ontology, 'manage_definition', manifest.ontology);

    // 1. Validate & upload WASM binary into function_artifacts (and precompile in function-host when available).
    if (this.options.componentFunctions) {
      await this.options.componentFunctions.upload(input.wasmBytes, access.principal);
    } else if (this.options.allowOfflineArtifactStore) {
      await this.db.query(
        `INSERT INTO ${this.db.schema}.function_artifacts(sha256, bytes, size, world, uploaded_by)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (sha256) DO NOTHING`,
        [actualSha, input.wasmBytes, input.wasmBytes.length, manifest.world, access.actorOwner],
      );
    } else {
      const cf = new ComponentFunctions(this.db);
      await cf.upload(input.wasmBytes, access.principal);
    }

    // 2. Patch Ontology function definitions & verify in-place compatibility (fail closed).
    const nextDoc = patchOntologyWithFunctions(active.document, manifest);
    const nextModel = new Ontology(nextDoc);
    if (!canReuseProjectionInPlace(active, nextModel)) {
      throw new Conflict(
        `Function package "${manifest.product}@${manifest.version}" is not in-place compatible with active projection`,
      );
    }

    // 3. Publish online with zero downtime (same projection, no process restart required).
    const published =
      nextModel.digest === active.digest
        ? active
        : await metadata.publish(nextDoc, bindings, access, undefined, { online: true });

    await this.recordApplication({
      ontology: manifest.ontology,
      kind: 'function',
      product: manifest.product,
      version: manifest.version,
      packageDigest: manifest.packageDigest,
      archiveDigest: input.archiveDigest ?? null,
      activeRelease: published.release,
      previousRelease: active.release,
      manifest: manifest as unknown as Record<string, unknown>,
      appliedBy: access.actorOwner,
    });

    return {
      product: manifest.product,
      kind: 'function',
      version: manifest.version,
      packageDigest: manifest.packageDigest,
      archiveDigest: input.archiveDigest ?? null,
      ontology: manifest.ontology,
      release: published.release,
      previousRelease: active.release,
      definitionDigest: published.digest,
      projection: published.projection,
      inPlace: true,
      wasmSha256: actualSha,
    };
  }

  async applyOverlayPackage(
    metadata: Metadata,
    bindings: Bindings,
    access: Access,
    input: {
      manifest: unknown;
      archiveDigest?: string;
    },
  ): Promise<ComponentApplyReceipt> {
    const manifest = verifyOverlayPackageManifest(input.manifest);
    const active = await metadata.active(manifest.ontology);
    access.require(manifest.ontology, 'manage_definition', manifest.ontology);

    // 1. Register / update customer dataConnections declared in the overlay (if any).
    if (manifest.overlay.dataConnections.length > 0) {
      if (!this.options.dataConnections) {
        throw new Conflict('Overlay declares dataConnections but pipeline DataConnectionOptions are not configured');
      }
      const connections = new DataConnections(this.db, this.options.dataConnections);
      for (const conn of manifest.overlay.dataConnections) {
        await connections.register(access, active, conn);
      }
    }

    // 2. Patch Ontology datasource overrides & verify in-place compatibility (fail closed).
    const nextDoc = patchOntologyWithOverlay(active.document, manifest.overlay);
    const nextModel = new Ontology(nextDoc);
    if (!canReuseProjectionInPlace(active, nextModel)) {
      throw new Conflict(
        `Overlay package "${manifest.product}@${manifest.version}" is not in-place compatible with active projection`,
      );
    }

    const published =
      nextModel.digest === active.digest
        ? active
        : await metadata.publish(nextDoc, bindings, access, undefined, { online: true });

    // 3. Apply monotonic extra D2 evaluation policies declared in the overlay after activation
    //    so existing policies still gate this rollout and new policies gate all subsequent releases.
    if (manifest.overlay.extraRequiredPolicies.length > 0) {
      const bundles = new CandidateBundles(this.db);
      const currentPolicies = await bundles.getPolicy(access, published);
      const merged = new Map<string, string | { policy: string; evaluatorKind: 'pipeline_diff' | 'agent_eval' | 'static_check' | 'human_signoff' }>();
      for (const p of currentPolicies) {
        merged.set(p.policy, p.evaluatorKind ? { policy: p.policy, evaluatorKind: p.evaluatorKind } : p.policy);
      }
      for (const extra of manifest.overlay.extraRequiredPolicies) {
        merged.set(extra.policy, extra.evaluatorKind ? { policy: extra.policy, evaluatorKind: extra.evaluatorKind } : extra.policy);
      }
      await bundles.setPolicy(access, published, {
        requiredPolicies: [...merged.values()],
      });
    }

    await this.recordApplication({
      ontology: manifest.ontology,
      kind: 'overlay',
      product: manifest.product,
      version: manifest.version,
      packageDigest: manifest.packageDigest,
      archiveDigest: input.archiveDigest ?? null,
      activeRelease: published.release,
      previousRelease: active.release,
      manifest: manifest as unknown as Record<string, unknown>,
      appliedBy: access.actorOwner,
    });

    return {
      product: manifest.product,
      kind: 'overlay',
      version: manifest.version,
      packageDigest: manifest.packageDigest,
      archiveDigest: input.archiveDigest ?? null,
      ontology: manifest.ontology,
      release: published.release,
      previousRelease: active.release,
      definitionDigest: published.digest,
      projection: published.projection,
      inPlace: true,
      overlayDigest: digest(manifest.overlay),
    };
  }

  async rollbackComponentPackage(
    metadata: Metadata,
    bindings: Bindings,
    access: Access,
    input: { ontology: string; kind: 'function' | 'overlay'; product: string },
  ): Promise<ComponentApplyReceipt> {
    access.require(input.ontology, 'manage_definition', input.ontology);
    const existing = (await listAppliedComponentPackages(this.db, input.ontology, {
      kind: input.kind,
      product: input.product,
    }))[0];
    if (!existing) {
      throw new NotFound(`No applied ${input.kind} component "${input.product}" found for Ontology "${input.ontology}"`);
    }
    if (!existing.previousRelease) {
      throw new Conflict(`Component "${input.product}" has no previous release recorded for rollback`);
    }
    const current = await metadata.active(input.ontology);
    const rolledBack =
      current.release === existing.previousRelease
        ? current
        : await metadata.rollback(existing.previousRelease, bindings, access, { online: true });

    await this.db.transaction(async client => {
      await this.db.query(
        `DELETE FROM ${this.db.schema}.applied_component_packages WHERE ontology=$1 AND kind=$2 AND product=$3`,
        [input.ontology, input.kind, input.product],
        client,
      );
      await this.db.query(
        `INSERT INTO ${this.db.schema}.applied_component_history
          (ontology, kind, product, action, version, package_digest, archive_digest, active_release, previous_release, applied_by)
         VALUES ($1,$2,$3,'rollback',$4,$5,$6,$7,$8,$9)`,
        [
          input.ontology,
          input.kind,
          input.product,
          existing.version,
          existing.packageDigest,
          existing.archiveDigest,
          rolledBack.release,
          current.release,
          access.actorOwner,
        ],
        client,
      );
    });

    return {
      product: input.product,
      kind: input.kind,
      version: existing.version,
      packageDigest: existing.packageDigest,
      archiveDigest: existing.archiveDigest,
      ontology: input.ontology,
      release: rolledBack.release,
      previousRelease: current.release,
      definitionDigest: rolledBack.digest,
      projection: rolledBack.projection,
      inPlace: true,
    };
  }

  private async recordApplication(entry: {
    ontology: string;
    kind: 'function' | 'overlay';
    product: string;
    version: string;
    packageDigest: string;
    archiveDigest: string | null;
    activeRelease: string;
    previousRelease: string;
    manifest: Record<string, unknown>;
    appliedBy: string;
  }): Promise<void> {
    await initializeComponentPackages(this.db);
    await this.db.transaction(async client => {
      await this.db.query(
        `INSERT INTO ${this.db.schema}.applied_component_packages
          (ontology, kind, product, version, package_digest, archive_digest, active_release, previous_release, manifest, applied_by, applied_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,now())
         ON CONFLICT (ontology, kind, product) DO UPDATE SET
           version = excluded.version,
           package_digest = excluded.package_digest,
           archive_digest = excluded.archive_digest,
           active_release = excluded.active_release,
           previous_release = excluded.previous_release,
           manifest = excluded.manifest,
           applied_by = excluded.applied_by,
           applied_at = now()`,
        [
          entry.ontology,
          entry.kind,
          entry.product,
          entry.version,
          entry.packageDigest,
          entry.archiveDigest,
          entry.activeRelease,
          entry.previousRelease,
          JSON.stringify(entry.manifest),
          entry.appliedBy,
        ],
        client,
      );
      await this.db.query(
        `INSERT INTO ${this.db.schema}.applied_component_history
          (ontology, kind, product, action, version, package_digest, archive_digest, active_release, previous_release, applied_by)
         VALUES ($1,$2,$3,'apply',$4,$5,$6,$7,$8,$9)`,
        [
          entry.ontology,
          entry.kind,
          entry.product,
          entry.version,
          entry.packageDigest,
          entry.archiveDigest,
          entry.activeRelease,
          entry.previousRelease,
          entry.appliedBy,
        ],
        client,
      );
    });
  }
}
