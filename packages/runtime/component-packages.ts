import { createHash } from 'node:crypto';
import { z } from 'zod';
import { Conflict, InvalidInput, NotFound, PermissionDenied, digest } from '../core/identity.js';
import { Ontology } from '../ontology/model.js';
import {
  componentImplementationSchema,
  ontologyName,
  type OntologyDocument,
} from '../ontology/schema.js';
import type { Access } from './access.js';
import {
  CandidateBundles,
  apolloEvolveProvenanceSchema,
  requireBundleEvaluation,
  type ApolloEvolveProvenance,
  type RequiredComponentBinding,
  type RequiredPolicySpec,
} from './candidate-bundles.js';
import { ComponentFunctions, componentWorld, initializeFunctionArtifacts } from './component-functions.js';
import { DataConnections, type DataConnectionOptions } from './data-connections.js';
import type { Database, Sql } from './database.js';
import { canReuseProjectionInPlace, type Bindings, type Metadata } from './metadata.js';
import type { PublishedOntology } from './published-ontology.js';
import {
  checkFunctionSourceSafety,
  computeFunctionSourceDigest,
  RUNTIME_SANDBOX_DEFAULT_TIMEOUT_MS,
  RUNTIME_SANDBOX_MAX_TIMEOUT_MS,
  verifyFunctionInQuickJsSandbox,
} from './sandbox-function-runner.js';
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
  overlayDigest?: string;
  wasmSha256?: string | null;
  evolve_provenance?: ApolloEvolveProvenance;
}

export const applyComponentPackageSchema = z.strictObject({
  kind: z.enum(['function', 'overlay']),
  manifest: z.record(z.string(), z.unknown()),
  wasmBase64: z.string().min(1).max(32 * 1024 * 1024).optional(),
  archiveDigest: sha256Schema.optional(),
  expectedBundleDigest: sha256Schema.optional(),
  evolve_provenance: apolloEvolveProvenanceSchema.optional(),
});
export type ApplyComponentPackageInput = z.infer<typeof applyComponentPackageSchema>;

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

function assertUniqueOverlayDataConnections(overlay: SolutionOverlay): void {
  const seen = new Set<string>();
  for (const conn of overlay.dataConnections) {
    if (seen.has(conn.name)) {
      throw new InvalidInput(`Overlay declares duplicate dataConnection name "${conn.name}"`);
    }
    seen.add(conn.name);
  }
}

export function createOverlayPackageManifest(
  raw: z.input<typeof overlayPackageManifestInputSchema>,
): OverlayPackageManifest {
  const input = overlayPackageManifestInputSchema.parse(raw);
  assertUniqueOverlayDataConnections(input.overlay);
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
  assertUniqueOverlayDataConnections(manifest.overlay);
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
  const manifest = (row.manifest ?? {}) as Record<string, unknown>;
  const rawProv = manifest._evolveProvenance;
  const parsedProv = rawProv ? apolloEvolveProvenanceSchema.safeParse(rawProv) : undefined;
  const overlayDigest = typeof manifest._overlayDigest === 'string'
    ? manifest._overlayDigest
    : (manifest.overlay && typeof manifest.overlay === 'object' ? digest(manifest.overlay) : undefined);
  const wasmSha256 = typeof manifest.wasmSha256 === 'string' ? manifest.wasmSha256 : undefined;
  return {
    ontology: String(row.ontology),
    kind: row.kind as 'function' | 'overlay',
    product: String(row.product),
    version: String(row.version),
    packageDigest: String(row.package_digest),
    archiveDigest: row.archive_digest ? String(row.archive_digest) : null,
    activeRelease: String(row.active_release),
    previousRelease: row.previous_release ? String(row.previous_release) : null,
    manifest,
    appliedBy: String(row.applied_by),
    appliedAt: new Date(String(row.applied_at)).toISOString(),
    ...(overlayDigest ? { overlayDigest } : {}),
    ...(wasmSha256 ? { wasmSha256 } : {}),
    ...(parsedProv?.success ? { evolve_provenance: parsedProv.data } : {}),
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

const functionTestCaseSchema = z.strictObject({
  name: z.string().min(1).max(120),
  input: z.unknown(),
  expectedOutput: z.unknown(),
  mockCompute: z.record(z.string(), z.unknown()).optional(),
});

const defaultWasmLimits = {
  fuel: 100_000_000,
  memoryMb: 64,
  deadlineMs: 5_000,
} as const;

export const registerFunctionComponentSchema = z.strictObject({
  name: z.string().regex(/^[A-Za-z][A-Za-z0-9_]{0,79}$/),
  functionKind: z.enum(['row_transform', 'query_function']).default('row_transform'),
  language: z.enum(['typescript', 'javascript']).default('javascript'),
  version: semverSchema.default('1.0.0'),
  description: z.string().min(1).max(1000).default('AI FDE verified Foundry function'),
  source: z.string().min(1).max(32_768).optional(),
  sourceDigest: sha256Schema.optional(),
  testCases: z.array(functionTestCaseSchema).min(1).max(20).optional(),
  wasmBase64: z.string().min(1).max(24 * 1024 * 1024).optional(),
  wasmSha256: sha256Schema.optional(),
  wasmLimits: componentImplementationSchema.shape.limits.optional(),
  timeoutMs: z.number().int().min(50).max(RUNTIME_SANDBOX_MAX_TIMEOUT_MS).optional(),
  targetObjectType: ontologyName.optional(),
  proposalId: z.string().regex(/^[A-Za-z0-9_-]{1,128}$/).optional(),
}).refine(
  val => Boolean(val.wasmBase64 && val.wasmSha256) || Boolean(val.source && val.sourceDigest && val.testCases?.length),
  { message: 'Function component requires either verified JS/TS (source, sourceDigest, testCases) or Wasm (wasmBase64, wasmSha256)' },
);

export type RegisterFunctionComponentInput = z.infer<typeof registerFunctionComponentSchema>;

export type AppliedFunctionRuntimeKind = 'sandbox_js' | 'wasm_component';

export interface VerifiedAppliedFunctionComponent {
  ontology: string;
  product: string;
  name: string;
  version: string;
  functionKind: 'row_transform' | 'query_function';
  language: 'typescript' | 'javascript';
  runtimeKind: AppliedFunctionRuntimeKind;
  description: string;
  functionDigest: string;
  packageDigest: string;
  source?: string;
  sourceDigest?: string;
  wasmSha256?: string;
  wasmLimits?: z.output<typeof componentImplementationSchema.shape.limits>;
  timeoutMs: number;
  targetObjectType?: string;
  proposalId?: string;
  appliedBy: string;
  appliedAt: string;
}

export interface RegisterFunctionComponentOptions {
  onRegistered?: (binding: VerifiedAppliedFunctionComponent) => void;
  componentFunctions?: ComponentFunctions;
}

export function computeFunctionComponentDigest(spec: {
  ontology: string;
  name: string;
  version: string;
  functionKind: 'row_transform' | 'query_function';
  runtimeKind: AppliedFunctionRuntimeKind;
  language?: 'typescript' | 'javascript';
  sourceDigest?: string;
  wasmSha256?: string;
  targetObjectType?: string;
}): string {
  return digest({
    ontology: spec.ontology,
    name: spec.name,
    version: spec.version,
    functionKind: spec.functionKind,
    runtimeKind: spec.runtimeKind,
    ...(spec.language ? { language: spec.language } : {}),
    ...(spec.sourceDigest ? { sourceDigest: spec.sourceDigest.toLowerCase() } : {}),
    ...(spec.wasmSha256 ? { wasmSha256: spec.wasmSha256.toLowerCase() } : {}),
    ...(spec.targetObjectType ? { targetObjectType: spec.targetObjectType } : {}),
  });
}

function functionComponentProductSlug(name: string): string {
  const slugBase = name
    .replace(/([a-z0-9])([A-Z])/g, '$1-$2')
    .replace(/[^a-zA-Z0-9._-]+/g, '-')
    .toLowerCase()
    .replace(/^-+|-+$/g, '')
    .slice(0, 56) || 'function';
  return `fn-${slugBase}`;
}

/**
 * Registers a sandbox-verified Foundry Function component (JS/TS sandboxed component and/or
 * Wasm component artifact) into Foundry's governed `applied_component_packages` and append-only
 * `applied_component_history` ledger, and binds it as a callable Ontology Function without
 * mutating active Ontology projections.
 */
export async function registerFunctionComponent(
  db: Database,
  access: Access,
  model: PublishedOntology,
  raw: unknown,
  options?: RegisterFunctionComponentOptions,
): Promise<AppliedComponentPackageRecord & {
  name: string;
  functionKind: 'row_transform' | 'query_function';
  language: 'typescript' | 'javascript';
  runtimeKind: AppliedFunctionRuntimeKind;
  callable: true;
  functionDigest: string;
  sourceDigest: string | null;
  wasmSha256: string | null;
  testCount: number;
}> {
  const input = registerFunctionComponentSchema.parse(raw);
  access.require(model.document.id, 'edit_definition', model.document.id);
  if (input.targetObjectType && !model.objects.has(input.targetObjectType)) {
    throw new InvalidInput(`Unknown targetObjectType "${input.targetObjectType}"`);
  }

  let actualSourceDigest: string | undefined;
  let actualWasmSha256: string | undefined;
  let wasmBytes: Buffer | undefined;

  if (input.wasmBase64 || input.wasmSha256) {
    if (!input.wasmBase64 || !input.wasmSha256) {
      throw new InvalidInput('Both wasmBase64 and wasmSha256 are required when registering a Wasm component artifact');
    }
    wasmBytes = Buffer.from(input.wasmBase64, 'base64');
    if (wasmBytes.length === 0 || wasmBytes.length > (16 << 20)) {
      throw new InvalidInput('Wasm component artifact must be between 1 byte and 16 MiB');
    }
    actualWasmSha256 = createHash('sha256').update(wasmBytes).digest('hex');
    if (actualWasmSha256 !== input.wasmSha256.toLowerCase()) {
      throw new Conflict('Function wasmSha256 does not match decoded Wasm bytes');
    }
  }

  if (input.source !== undefined) {
    if (!input.sourceDigest) {
      throw new InvalidInput('Function source requires sourceDigest');
    }
    actualSourceDigest = computeFunctionSourceDigest(input.source);
    if (actualSourceDigest !== input.sourceDigest.toLowerCase()) {
      throw new Conflict('Function sourceDigest does not match source bytes');
    }
    const safetyViolations = checkFunctionSourceSafety(input.source);
    if (safetyViolations.length > 0) {
      throw new PermissionDenied(safetyViolations[0]!);
    }
    if (!input.testCases || input.testCases.length === 0) {
      throw new InvalidInput('Verified JS/TS function component requires at least 1 passing unit test');
    }
    const verification = await verifyFunctionInQuickJsSandbox({
      name: input.name,
      kind: input.functionKind,
      language: input.language,
      source: input.source,
      testCases: input.testCases,
    });
    if (verification.securityRejected) {
      throw new PermissionDenied(verification.diagnostics[0]?.error ?? 'Function source rejected by sandbox security policy');
    }
    if (!verification.ok) {
      throw new Conflict(
        verification.diagnostics[0]?.error
        ?? `Function sandbox verification failed (${verification.passedCount}/${verification.totalCount})`,
      );
    }
  }

  const runtimeKind: AppliedFunctionRuntimeKind = actualWasmSha256 ? 'wasm_component' : 'sandbox_js';
  const wasmLimits = actualWasmSha256 ? (input.wasmLimits ?? { ...defaultWasmLimits }) : undefined;
  const timeoutMs = input.timeoutMs ?? RUNTIME_SANDBOX_DEFAULT_TIMEOUT_MS;
  const product = functionComponentProductSlug(input.name);
  const functionDigest = computeFunctionComponentDigest({
    ontology: model.document.id,
    name: input.name,
    version: input.version,
    functionKind: input.functionKind,
    runtimeKind,
    language: input.language,
    sourceDigest: actualSourceDigest,
    wasmSha256: actualWasmSha256,
    targetObjectType: input.targetObjectType,
  });

  if (wasmBytes && actualWasmSha256) {
    if (options?.componentFunctions) {
      try {
        await options.componentFunctions.upload(wasmBytes, access.principal);
      } catch (err) {
        // If no external function-host is configured, persist verified artifact bytes in DB so digest verification still holds.
        await initializeFunctionArtifacts(db);
        await db.query(
          `INSERT INTO ${db.schema}.function_artifacts(sha256, bytes, size, world, uploaded_by)
           VALUES ($1, $2, $3, $4, $5)
           ON CONFLICT (sha256) DO NOTHING`,
          [actualWasmSha256, wasmBytes, wasmBytes.length, componentWorld, access.actorOwner],
        );
        if (err instanceof InvalidInput || err instanceof Conflict || err instanceof PermissionDenied) {
          throw err;
        }
      }
    } else {
      await initializeFunctionArtifacts(db);
      await db.query(
        `INSERT INTO ${db.schema}.function_artifacts(sha256, bytes, size, world, uploaded_by)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (sha256) DO NOTHING`,
        [actualWasmSha256, wasmBytes, wasmBytes.length, componentWorld, access.actorOwner],
      );
    }
  }

  const archiveDigest = actualWasmSha256 ?? actualSourceDigest ?? functionDigest;
  const manifest: Record<string, unknown> = {
    format: runtimeKind === 'wasm_component' ? 'mdn-function-wasm-v1' : 'mdn-function-source-v1',
    kind: 'function',
    runtimeKind,
    callable: true,
    product,
    name: input.name,
    functionKind: input.functionKind,
    language: input.language,
    version: input.version,
    description: input.description,
    ontology: model.document.id,
    functionDigest,
    timeoutMs,
    ...(input.source !== undefined ? { source: input.source, sourceDigest: actualSourceDigest } : {}),
    ...(input.testCases ? { testCases: input.testCases } : {}),
    ...(actualWasmSha256 ? { wasmSha256: actualWasmSha256, wasmLimits } : {}),
    ...(input.targetObjectType ? { targetObjectType: input.targetObjectType } : {}),
    ...(input.proposalId ? { proposalId: input.proposalId } : {}),
  };
  const packageDigest = digest(manifest);

  const saved = await db.transaction(async client => {
    await initializeComponentPackages(db, client);
    const existing = (
      await db.query<{ active_release: string }>(
        `SELECT active_release FROM ${db.schema}.applied_component_packages WHERE ontology=$1 AND kind='function' AND product=$2`,
        [model.document.id, product],
        client,
      )
    ).rows[0];
    const previousRelease = existing?.active_release ?? model.release;
    const { rows } = await db.query(
      `INSERT INTO ${db.schema}.applied_component_packages
        (ontology, kind, product, version, package_digest, archive_digest, active_release, previous_release, manifest, applied_by)
       VALUES ($1, 'function', $2, $3, $4, $5, $6, $7, $8::jsonb, $9)
       ON CONFLICT (ontology, kind, product) DO UPDATE SET
         version = EXCLUDED.version,
         package_digest = EXCLUDED.package_digest,
         archive_digest = EXCLUDED.archive_digest,
         active_release = EXCLUDED.active_release,
         previous_release = EXCLUDED.previous_release,
         manifest = EXCLUDED.manifest,
         applied_by = EXCLUDED.applied_by,
         applied_at = now()
       RETURNING *`,
      [
        model.document.id,
        product,
        input.version,
        packageDigest,
        archiveDigest,
        model.release,
        previousRelease,
        JSON.stringify(manifest),
        access.actorOwner,
      ],
      client,
    );
    await db.query(
      `INSERT INTO ${db.schema}.applied_component_history
        (ontology, kind, product, action, version, package_digest, archive_digest, active_release, previous_release, applied_by)
       VALUES ($1, 'function', $2, 'apply', $3, $4, $5, $6, $7, $8)`,
      [
        model.document.id,
        product,
        input.version,
        packageDigest,
        archiveDigest,
        model.release,
        previousRelease,
        access.actorOwner,
      ],
      client,
    );
    return mapAppliedComponentRow(rows[0]!);
  });

  const binding: VerifiedAppliedFunctionComponent = {
    ontology: model.document.id,
    product,
    name: input.name,
    version: input.version,
    functionKind: input.functionKind,
    language: input.language,
    runtimeKind,
    description: input.description,
    functionDigest,
    packageDigest,
    ...(input.source !== undefined ? { source: input.source, sourceDigest: actualSourceDigest } : {}),
    ...(actualWasmSha256 ? { wasmSha256: actualWasmSha256, wasmLimits } : {}),
    timeoutMs,
    ...(input.targetObjectType ? { targetObjectType: input.targetObjectType } : {}),
    ...(input.proposalId ? { proposalId: input.proposalId } : {}),
    appliedBy: saved.appliedBy,
    appliedAt: saved.appliedAt,
  };
  options?.onRegistered?.(binding);

  return {
    ...saved,
    name: input.name,
    functionKind: input.functionKind,
    language: input.language,
    runtimeKind,
    callable: true,
    functionDigest,
    sourceDigest: actualSourceDigest ?? null,
    wasmSha256: actualWasmSha256 ?? null,
    testCount: input.testCases?.length ?? 0,
  };
}

/**
 * Loads and cryptographically verifies a registered FDE/component Function from PostgreSQL
 * `applied_component_packages`. Fails closed with `Conflict` on ANY manifest, packageDigest,
 * sourceDigest, wasmSha256, or functionDigest mismatch!
 */
export async function loadVerifiedAppliedFunctionComponent(
  db: Database,
  ontology: string,
  name: string,
  client?: Sql,
): Promise<VerifiedAppliedFunctionComponent | null> {
  const reg = (
    await db.query<{ reg: string | null }>(
      `SELECT to_regclass($1) AS reg`,
      [`${db.schema}.applied_component_packages`],
      client,
    )
  ).rows[0]?.reg;
  if (!reg) return null;

  const expectedProduct = functionComponentProductSlug(name);
  const { rows } = await db.query<Record<string, unknown>>(
    `SELECT * FROM ${db.schema}.applied_component_packages
     WHERE ontology = $1 AND kind = 'function'
       AND (manifest->>'name' = $2 OR product = $3)
     ORDER BY applied_at DESC
     LIMIT 1`,
    [ontology, name, expectedProduct],
    client,
  );
  const row = rows[0];
  if (!row) return null;

  const record = mapAppliedComponentRow(row);
  const manifest = record.manifest;
  const format = typeof manifest.format === 'string' ? manifest.format : '';
  if (format !== 'mdn-function-source-v1' && format !== 'mdn-function-wasm-v1') {
    return null;
  }

  // Fail-closed manifest packageDigest integrity check
  const recomputedPackageDigest = digest(manifest);
  if (recomputedPackageDigest !== record.packageDigest) {
    throw new Conflict(
      `Applied function component "${name}" failed packageDigest integrity check (expected ${record.packageDigest}, computed ${recomputedPackageDigest})`,
    );
  }

  const storedName = typeof manifest.name === 'string' ? manifest.name : '';
  if (storedName !== name) {
    return null;
  }

  const runtimeKind: AppliedFunctionRuntimeKind =
    manifest.runtimeKind === 'wasm_component' || format === 'mdn-function-wasm-v1'
      ? 'wasm_component'
      : 'sandbox_js';
  const functionKind = manifest.functionKind === 'query_function' ? 'query_function' : 'row_transform';
  const language = manifest.language === 'typescript' ? 'typescript' : 'javascript';
  const version = typeof manifest.version === 'string' ? manifest.version : record.version;
  const description = typeof manifest.description === 'string' ? manifest.description : '';
  const targetObjectType = typeof manifest.targetObjectType === 'string' ? manifest.targetObjectType : undefined;
  const proposalId = typeof manifest.proposalId === 'string' ? manifest.proposalId : undefined;
  const timeoutMs =
    typeof manifest.timeoutMs === 'number' && Number.isFinite(manifest.timeoutMs)
      ? Math.max(50, Math.min(RUNTIME_SANDBOX_MAX_TIMEOUT_MS, Math.trunc(manifest.timeoutMs)))
      : RUNTIME_SANDBOX_DEFAULT_TIMEOUT_MS;

  let source: string | undefined;
  let sourceDigest: string | undefined;
  let wasmSha256: string | undefined;
  let wasmLimits: z.output<typeof componentImplementationSchema.shape.limits> | undefined;

  if (runtimeKind === 'sandbox_js') {
    if (typeof manifest.source !== 'string' || typeof manifest.sourceDigest !== 'string') {
      throw new Conflict(`Applied function component "${name}" is missing source or sourceDigest`);
    }
    const recomputedSourceDigest = computeFunctionSourceDigest(manifest.source);
    if (recomputedSourceDigest !== manifest.sourceDigest.toLowerCase()) {
      throw new Conflict(
        `Applied function component "${name}" sourceDigest mismatch: stored ${manifest.sourceDigest}, computed ${recomputedSourceDigest}`,
      );
    }
    if (record.archiveDigest && record.archiveDigest.toLowerCase() !== recomputedSourceDigest) {
      throw new Conflict(
        `Applied function component "${name}" archiveDigest mismatch: stored ${record.archiveDigest}, computed ${recomputedSourceDigest}`,
      );
    }
    source = manifest.source;
    sourceDigest = recomputedSourceDigest;
  } else {
    if (typeof manifest.wasmSha256 !== 'string' || !/^[0-9a-f]{64}$/i.test(manifest.wasmSha256)) {
      throw new Conflict(`Applied Wasm function component "${name}" is missing valid wasmSha256`);
    }
    wasmSha256 = manifest.wasmSha256.toLowerCase();
    if (record.archiveDigest && record.archiveDigest.toLowerCase() !== wasmSha256) {
      throw new Conflict(`Applied Wasm function component "${name}" archiveDigest mismatch`);
    }
    const artifactRow = (
      await db.query<{ bytes: Buffer }>(
        `SELECT bytes FROM ${db.schema}.function_artifacts WHERE sha256 = $1`,
        [wasmSha256],
        client,
      )
    ).rows[0];
    if (!artifactRow) {
      throw new Conflict(`Applied Wasm function component "${name}" artifact ${wasmSha256} is missing from function_artifacts`);
    }
    const actualWasmDigest = createHash('sha256').update(artifactRow.bytes).digest('hex');
    if (actualWasmDigest !== wasmSha256) {
      throw new Conflict(`Applied Wasm function component "${name}" artifact bytes failed SHA-256 verification`);
    }
    wasmLimits = manifest.wasmLimits
      ? componentImplementationSchema.shape.limits.parse(manifest.wasmLimits)
      : { ...defaultWasmLimits };
    if (typeof manifest.source === 'string' && typeof manifest.sourceDigest === 'string') {
      const recomputedSourceDigest = computeFunctionSourceDigest(manifest.source);
      if (recomputedSourceDigest !== manifest.sourceDigest.toLowerCase()) {
        throw new Conflict(`Applied function component "${name}" sourceDigest mismatch`);
      }
      source = manifest.source;
      sourceDigest = recomputedSourceDigest;
    }
  }

  const expectedFunctionDigest = computeFunctionComponentDigest({
    ontology,
    name,
    version,
    functionKind,
    runtimeKind,
    language,
    sourceDigest,
    wasmSha256,
    targetObjectType,
  });
  const storedFunctionDigest = typeof manifest.functionDigest === 'string' ? manifest.functionDigest.toLowerCase() : undefined;
  if (storedFunctionDigest && storedFunctionDigest !== expectedFunctionDigest) {
    throw new Conflict(
      `Applied function component "${name}" functionDigest mismatch: stored ${storedFunctionDigest}, computed ${expectedFunctionDigest}`,
    );
  }

  return {
    ontology,
    product: record.product,
    name,
    version,
    functionKind,
    language,
    runtimeKind,
    description,
    functionDigest: expectedFunctionDigest,
    packageDigest: record.packageDigest,
    ...(source !== undefined ? { source, sourceDigest } : {}),
    ...(wasmSha256 ? { wasmSha256, wasmLimits } : {}),
    timeoutMs,
    ...(targetObjectType ? { targetObjectType } : {}),
    ...(proposalId ? { proposalId } : {}),
    appliedBy: record.appliedBy,
    appliedAt: record.appliedAt,
  };
}

/**
 * Lists names of all registered callable FDE/component functions for an ontology
 * (used by ComputeRegistry to validate `boundFunctions` for FDE-authored functions).
 */
export async function listAppliedFunctionNames(
  db: Database,
  ontology: string,
  client?: Sql,
): Promise<string[]> {
  const reg = (
    await db.query<{ reg: string | null }>(
      `SELECT to_regclass($1) AS reg`,
      [`${db.schema}.applied_component_packages`],
      client,
    )
  ).rows[0]?.reg;
  if (!reg) return [];
  const { rows } = await db.query<{ name: string | null }>(
    `SELECT manifest->>'name' AS name
     FROM ${db.schema}.applied_component_packages
     WHERE ontology = $1 AND kind = 'function' AND manifest->>'name' IS NOT NULL`,
    [ontology],
    client,
  );
  return rows.map(r => r.name).filter((n): n is string => typeof n === 'string' && n.length > 0);
}

export type FunctionRollbackState = {
  kind: 'function';
  previousFunctions: Record<string, OntologyDocument['functionTypes'][number] | null>;
  appliedFunctions?: Record<string, string>;
};

export type OverlayRollbackState = {
  kind: 'overlay';
  previousDatasourceProperties: Record<string, Record<string, string>>;
  appliedDatasourceProperties?: Record<string, Record<string, string>>;
  previousDataConnections?: Record<string, Record<string, unknown> | null>;
  appliedDataConnectionDigests?: Record<string, string>;
  dataConnectionOwner?: string;
  previousRequiredPolicies?: RequiredPolicySpec[] | null;
  previousPolicyMap?: Record<string, RequiredPolicySpec | null>;
  appliedRequiredPolicies?: Record<string, RequiredPolicySpec>;
  addedPolicies?: string[];
};

export type ComponentRollbackState = FunctionRollbackState | OverlayRollbackState;

function snapshotConnectionRow(row: Record<string, unknown>): Record<string, unknown> {
  return {
    id: String(row.id),
    owner: String(row.owner),
    ontology: String(row.ontology),
    name: String(row.name),
    datasource: row.datasource !== null && row.datasource !== undefined ? String(row.datasource) : null,
    kind: String(row.kind),
    config: structuredClone((row.config ?? {}) as Record<string, unknown>),
    secret_ref: row.secret_ref !== null && row.secret_ref !== undefined ? String(row.secret_ref) : null,
    classification: structuredClone((row.classification ?? {}) as Record<string, unknown>),
    sync_mode: String(row.sync_mode),
    watermark_column: row.watermark_column !== null && row.watermark_column !== undefined ? String(row.watermark_column) : null,
    created_by: String(row.created_by),
    created_at: new Date(String(row.created_at)).toISOString(),
    updated_at: new Date(String(row.updated_at)).toISOString(),
  };
}

function dataConnectionRowDigest(row: Record<string, unknown>): string {
  return digest({
    datasource: row.datasource !== null && row.datasource !== undefined ? String(row.datasource) : null,
    kind: String(row.kind),
    config: (row.config ?? {}) as Record<string, unknown>,
    secretRef: row.secret_ref !== null && row.secret_ref !== undefined ? String(row.secret_ref) : null,
    classification: (row.classification ?? {}) as Record<string, unknown>,
    syncMode: String(row.sync_mode),
    watermarkColumn: row.watermark_column !== null && row.watermark_column !== undefined ? String(row.watermark_column) : null,
  });
}

async function resolveReleaseProjectionFingerprint(
  db: Database,
  model: PublishedOntology,
  client: Sql,
): Promise<string> {
  const row = (
    await db.query<{ projection_fingerprint: string | null }>(
      `SELECT projection_fingerprint FROM ${db.schema}.releases WHERE digest = $1`,
      [model.release],
      client,
    )
  ).rows[0];
  return row?.projection_fingerprint ?? digest({ projection: model.projection, definition: model.digest });
}

function patchOntologyWithFunctions(
  baseDoc: OntologyDocument,
  manifest: FunctionPackageManifest,
): {
  next: OntologyDocument;
  previousFunctions: Record<string, OntologyDocument['functionTypes'][number] | null>;
  appliedFunctions: Record<string, string>;
} {
  const next = structuredClone(baseDoc);
  const previousFunctions: Record<string, OntologyDocument['functionTypes'][number] | null> = {};
  const appliedFunctions: Record<string, string> = {};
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
      previousFunctions[patch.apiName] = structuredClone(existing);
      const updated = {
        ...existing,
        ...(patch.description !== undefined ? { description: patch.description } : {}),
        ...(patch.parameters !== undefined ? { parameters: patch.parameters } : {}),
        ...(patch.returns !== undefined ? { returns: patch.returns } : {}),
        ...(patch.source !== undefined ? { source: patch.source } : {}),
        ...(patch.edits !== undefined ? { edits: patch.edits } : {}),
        version: patch.version,
        implementation,
      };
      next.functionTypes[idx] = updated;
      appliedFunctions[patch.apiName] = digest(updated);
    } else {
      if (!patch.description || !patch.parameters || !patch.returns) {
        throw new InvalidInput(
          `New component Function "${patch.apiName}" must declare description, parameters, and returns`,
        );
      }
      previousFunctions[patch.apiName] = null;
      const created = {
        apiName: patch.apiName,
        description: patch.description,
        version: patch.version,
        parameters: patch.parameters,
        returns: patch.returns,
        ...(patch.source !== undefined ? { source: patch.source } : {}),
        ...(patch.edits !== undefined ? { edits: patch.edits } : {}),
        implementation,
      };
      next.functionTypes.push(created);
      appliedFunctions[patch.apiName] = digest(created);
    }
  }
  return { next, previousFunctions, appliedFunctions };
}

function patchOntologyWithOverlay(
  baseDoc: OntologyDocument,
  overlay: SolutionOverlay,
): {
  next: OntologyDocument;
  previousDatasourceProperties: Record<string, Record<string, string>>;
  appliedDatasourceProperties: Record<string, Record<string, string>>;
} {
  if (Object.keys(overlay.pipelineInputOverrides).length > 0) {
    throw new InvalidInput(
      'Hot-apply overlay packages do not support pipelineInputOverrides; use SolutionInstaller.prepareUpgrade/activateUpgrade for pipeline topology changes',
    );
  }
  const next = structuredClone(baseDoc);
  const previousDatasourceProperties: Record<string, Record<string, string>> = {};
  const appliedDatasourceProperties: Record<string, Record<string, string>> = {};
  for (const [datasourceName, fieldOverrides] of Object.entries(overlay.datasourcePropertyOverrides)) {
    const ds = next.dataSources?.find(item => item.apiName === datasourceName);
    if (!ds) {
      throw new InvalidInput(`Overlay references unknown datasource "${datasourceName}" in Ontology "${baseDoc.id}"`);
    }
    previousDatasourceProperties[datasourceName] = {};
    appliedDatasourceProperties[datasourceName] = {};
    for (const [propName, pathExpr] of Object.entries(fieldOverrides)) {
      if (!(propName in ds.properties)) {
        throw new InvalidInput(`Overlay references unknown property "${propName}" on datasource "${datasourceName}"`);
      }
      previousDatasourceProperties[datasourceName]![propName] = ds.properties[propName]!;
      ds.properties[propName] = pathExpr;
      appliedDatasourceProperties[datasourceName]![propName] = pathExpr;
    }
  }
  return { next, previousDatasourceProperties, appliedDatasourceProperties };
}

function revertComponentOnDocument(
  currentDoc: OntologyDocument,
  state: ComponentRollbackState,
  product: string,
): OntologyDocument {
  const next = structuredClone(currentDoc);
  if (state.kind === 'function') {
    for (const [apiName, prevFn] of Object.entries(state.previousFunctions)) {
      const idx = next.functionTypes.findIndex(fn => fn.apiName === apiName);
      const expectedDigest = state.appliedFunctions?.[apiName];
      if (expectedDigest !== undefined) {
        if (idx < 0) {
          throw new Conflict(`Cannot roll back function "${product}": function "${apiName}" was subsequently deleted`);
        }
        if (digest(next.functionTypes[idx]!) !== expectedDigest) {
          throw new Conflict(`Cannot roll back function "${product}": function "${apiName}" was subsequently modified`);
        }
      }
      if (prevFn === null) {
        if (idx >= 0) next.functionTypes.splice(idx, 1);
      } else if (idx >= 0) {
        next.functionTypes[idx] = structuredClone(prevFn);
      } else {
        next.functionTypes.push(structuredClone(prevFn));
      }
    }
    return next;
  }
  for (const [datasourceName, prevProps] of Object.entries(state.previousDatasourceProperties)) {
    const ds = next.dataSources?.find(item => item.apiName === datasourceName);
    if (!ds) {
      throw new Conflict(`Cannot roll back overlay "${product}": datasource "${datasourceName}" is no longer present`);
    }
    for (const [propName, prevPath] of Object.entries(prevProps)) {
      if (!(propName in ds.properties)) {
        throw new Conflict(`Cannot roll back overlay "${product}": property "${propName}" on "${datasourceName}" is no longer present`);
      }
      const expectedApplied = state.appliedDatasourceProperties?.[datasourceName]?.[propName];
      if (expectedApplied !== undefined && ds.properties[propName] !== expectedApplied) {
        throw new Conflict(
          `Cannot roll back overlay "${product}": property "${datasourceName}.${propName}" was subsequently modified`,
        );
      }
      ds.properties[propName] = prevPath;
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
  idempotent?: boolean;
  bundleDigest?: string;
  wasmSha256?: string;
  overlayDigest?: string;
  evolve_provenance?: ApolloEvolveProvenance;
}

export interface PreparedComponentPackage {
  product: string;
  kind: 'function' | 'overlay';
  version: string;
  packageDigest: string;
  archiveDigest: string | null;
  ontology: string;
  preparedRelease: string;
  previousRelease: string;
  definitionDigest: string;
  projection: string;
  unchanged: boolean;
  manifest: FunctionPackageManifest | OverlayPackageManifest;
  rollbackState: ComponentRollbackState;
  wasmSha256?: string;
  overlayDigest?: string;
}

function extractStoredRollbackState(manifestBlob: Record<string, unknown>): ComponentRollbackState | undefined {
  const rb = manifestBlob._rollbackState;
  if (!rb || typeof rb !== 'object' || Array.isArray(rb)) return undefined;
  const kind = (rb as { kind?: unknown }).kind;
  if (kind === 'function' || kind === 'overlay') return rb as ComponentRollbackState;
  return undefined;
}

function mergeRollbackState(
  existing: ComponentRollbackState | undefined,
  fresh: ComponentRollbackState,
): ComponentRollbackState {
  if (!existing || existing.kind !== fresh.kind) return fresh;
  if (existing.kind === 'function' && fresh.kind === 'function') {
    const mergedApplied = {
      ...(existing.appliedFunctions ?? {}),
      ...(fresh.appliedFunctions ?? {}),
    };
    return {
      kind: 'function',
      previousFunctions: {
        ...fresh.previousFunctions,
        ...existing.previousFunctions,
      },
      ...(Object.keys(mergedApplied).length > 0 ? { appliedFunctions: mergedApplied } : {}),
    };
  }
  if (existing.kind === 'overlay' && fresh.kind === 'overlay') {
    const mergedPrevProps: Record<string, Record<string, string>> = {};
    for (const [ds, props] of Object.entries(fresh.previousDatasourceProperties)) {
      mergedPrevProps[ds] = { ...props };
    }
    for (const [ds, props] of Object.entries(existing.previousDatasourceProperties)) {
      mergedPrevProps[ds] = { ...(mergedPrevProps[ds] ?? {}), ...props };
    }

    const mergedAppliedProps: Record<string, Record<string, string>> = {};
    for (const [ds, props] of Object.entries(existing.appliedDatasourceProperties ?? {})) {
      mergedAppliedProps[ds] = { ...props };
    }
    for (const [ds, props] of Object.entries(fresh.appliedDatasourceProperties ?? {})) {
      mergedAppliedProps[ds] = { ...(mergedAppliedProps[ds] ?? {}), ...props };
    }

    const mergedPrevConns: Record<string, Record<string, unknown> | null> = {
      ...(fresh.previousDataConnections ?? {}),
      ...(existing.previousDataConnections ?? {}),
    };
    const mergedAppliedConnDigests: Record<string, string> = {
      ...(existing.appliedDataConnectionDigests ?? {}),
      ...(fresh.appliedDataConnectionDigests ?? {}),
    };

    const hasPolicyState =
      existing.previousRequiredPolicies !== undefined || fresh.previousRequiredPolicies !== undefined;
    const mergedPrevPolicies =
      existing.previousRequiredPolicies !== undefined
        ? existing.previousRequiredPolicies
        : fresh.previousRequiredPolicies;
    const mergedPrevPolicyMap: Record<string, RequiredPolicySpec | null> = {
      ...(fresh.previousPolicyMap ?? {}),
      ...(existing.previousPolicyMap ?? {}),
    };
    const mergedAppliedPolicies: Record<string, RequiredPolicySpec> = {
      ...(existing.appliedRequiredPolicies ?? {}),
      ...(fresh.appliedRequiredPolicies ?? {}),
    };
    const mergedAddedPolicies = [
      ...new Set([
        ...(existing.addedPolicies ?? []),
        ...(fresh.addedPolicies ?? []).filter(
          p => !(p in (existing.previousPolicyMap ?? {})) || existing.previousPolicyMap?.[p] === null,
        ),
      ]),
    ];

    return {
      kind: 'overlay',
      previousDatasourceProperties: mergedPrevProps,
      ...(Object.keys(mergedAppliedProps).length > 0 ? { appliedDatasourceProperties: mergedAppliedProps } : {}),
      ...(Object.keys(mergedPrevConns).length > 0
        ? {
            previousDataConnections: mergedPrevConns,
            appliedDataConnectionDigests: mergedAppliedConnDigests,
            dataConnectionOwner: existing.dataConnectionOwner ?? fresh.dataConnectionOwner,
          }
        : {}),
      ...(hasPolicyState
        ? {
            previousRequiredPolicies: mergedPrevPolicies,
            previousPolicyMap: mergedPrevPolicyMap,
            appliedRequiredPolicies: mergedAppliedPolicies,
            addedPolicies: mergedAddedPolicies,
          }
        : {}),
    };
  }
  return fresh;
}

/**
 * Hot-applies independent `mdn-function-v1` (WASM) and `mdn-overlay-v1` (Customer Overlay)
 * component packages online with zero process restart, two-phase D2 bundle-gate support,
 * atomic overlay connection updates, and isolated per-component rollback.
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

  async prepareFunctionPackage(
    metadata: Metadata,
    bindings: Bindings,
    access: Access,
    input: {
      manifest: unknown;
      wasmBytes: Buffer;
      archiveDigest?: string;
    },
  ): Promise<PreparedComponentPackage> {
    const manifest = verifyFunctionPackageManifest(input.manifest);
    const actualSha = createHash('sha256').update(input.wasmBytes).digest('hex');
    if (actualSha !== manifest.wasmSha256) {
      throw new InvalidInput(
        `WASM artifact SHA-256 mismatch: expected ${manifest.wasmSha256}, got ${actualSha}`,
      );
    }
    const active = await metadata.active(manifest.ontology);
    access.require(manifest.ontology, 'manage_definition', manifest.ontology);

    // Validate ontology compatibility BEFORE mutating function_artifacts.
    const { next: nextDoc, previousFunctions, appliedFunctions } = patchOntologyWithFunctions(active.document, manifest);
    const nextModel = new Ontology(nextDoc);
    if (!canReuseProjectionInPlace(active, nextModel)) {
      throw new Conflict(
        `Function package "${manifest.product}@${manifest.version}" is not in-place compatible with active projection`,
      );
    }

    // Upload validated WASM binary into function_artifacts (and precompile in function-host when available).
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

    const unchanged = nextModel.digest === active.digest;
    const prepared = unchanged
      ? active
      : await metadata.prepare(nextDoc, bindings, access);

    return {
      product: manifest.product,
      kind: 'function',
      version: manifest.version,
      packageDigest: manifest.packageDigest,
      archiveDigest: input.archiveDigest ?? null,
      ontology: manifest.ontology,
      preparedRelease: prepared.release,
      previousRelease: active.release,
      definitionDigest: prepared.digest,
      projection: prepared.projection,
      unchanged,
      manifest,
      rollbackState: { kind: 'function', previousFunctions, appliedFunctions },
      wasmSha256: actualSha,
    };
  }

  async prepareOverlayPackage(
    metadata: Metadata,
    bindings: Bindings,
    access: Access,
    input: {
      manifest: unknown;
      archiveDigest?: string;
    },
  ): Promise<PreparedComponentPackage> {
    const manifest = verifyOverlayPackageManifest(input.manifest);
    const active = await metadata.active(manifest.ontology);
    access.require(manifest.ontology, 'manage_definition', manifest.ontology);

    // Validate complete overlay (including rejecting pipelineInputOverrides and missing dataConnection options)
    // BEFORE mutating any database state!
    if (manifest.overlay.dataConnections.length > 0 && !this.options.dataConnections) {
      throw new Conflict('Overlay declares dataConnections but pipeline DataConnectionOptions are not configured');
    }
    const {
      next: nextDoc,
      previousDatasourceProperties,
      appliedDatasourceProperties,
    } = patchOntologyWithOverlay(active.document, manifest.overlay);
    const nextModel = new Ontology(nextDoc);
    if (!canReuseProjectionInPlace(active, nextModel)) {
      throw new Conflict(
        `Overlay package "${manifest.product}@${manifest.version}" is not in-place compatible with active projection`,
      );
    }

    const unchanged = nextModel.digest === active.digest;
    const prepared = unchanged
      ? active
      : await metadata.prepare(nextDoc, bindings, access);

    return {
      product: manifest.product,
      kind: 'overlay',
      version: manifest.version,
      packageDigest: manifest.packageDigest,
      archiveDigest: input.archiveDigest ?? null,
      ontology: manifest.ontology,
      preparedRelease: prepared.release,
      previousRelease: active.release,
      definitionDigest: prepared.digest,
      projection: prepared.projection,
      unchanged,
      manifest,
      rollbackState: {
        kind: 'overlay',
        previousDatasourceProperties,
        ...(Object.keys(appliedDatasourceProperties).length > 0
          ? { appliedDatasourceProperties }
          : {}),
      },
      overlayDigest: digest(manifest.overlay),
    };
  }

  async activatePreparedComponent(
    metadata: Metadata,
    bindings: Bindings,
    access: Access,
    prepared: PreparedComponentPackage,
    options?: { expectedBundleDigest?: string; evolve_provenance?: ApolloEvolveProvenance },
  ): Promise<ComponentApplyReceipt> {
    access.require(prepared.ontology, 'manage_definition', prepared.ontology);
    await initializeComponentPackages(this.db);

    const requiredComponent: RequiredComponentBinding = prepared.kind === 'overlay'
      ? {
          kind: 'overlay',
          product: prepared.product,
          packageDigest: prepared.packageDigest,
          overlayDigest: prepared.overlayDigest ?? digest((prepared.manifest as OverlayPackageManifest).overlay),
        }
      : {
          kind: 'function',
          product: prepared.product,
          packageDigest: prepared.packageDigest,
          wasmSha256: prepared.wasmSha256,
          functionNames: (prepared.manifest as FunctionPackageManifest).functions.map(fn => fn.apiName),
        };

    // Activate ontology release, enforce CandidateBundle gate (even when prepared.unchanged === true),
    // and commit overlay dataConnections + extraRequiredPolicies + component ledger atomically!
    const txOutcome = await this.db.transaction(async client => {
      const existingRow = (
        await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${this.db.schema}.applied_component_packages
           WHERE ontology = $1 AND kind = $2 AND product = $3
           FOR UPDATE`,
          [prepared.ontology, prepared.kind, prepared.product],
          client,
        )
      ).rows[0];
      const existing = existingRow ? mapAppliedComponentRow(existingRow) : undefined;

      // Idempotent reapply of the exact already-active package digest: still enforce bundle gate if requested/configured,
      // while preserving the original rollback baseline!
      if (existing && existing.packageDigest === prepared.packageDigest && prepared.unchanged) {
        const active = await metadata.active(prepared.ontology, client);
        const projFp = await resolveReleaseProjectionFingerprint(this.db, active, client);
        const verified = await requireBundleEvaluation(this.db, client, active, projFp, {
          expectedBundleDigest: options?.expectedBundleDigest,
          requiredComponent,
          owner: access.principal.owner,
        });
        return {
          idempotent: true as const,
          published: active,
          previousRelease: existing.previousRelease ?? active.release,
          archiveDigest: prepared.archiveDigest ?? existing.archiveDigest,
          bundleDigest: verified?.bundleDigest ?? (typeof existing.manifest._bundleDigest === 'string' ? existing.manifest._bundleDigest : undefined),
          evolveProvenance: options?.evolve_provenance ?? existing.evolve_provenance,
        };
      }

      let targetModel: PublishedOntology;
      let verifiedBundleDigest: string | undefined;
      if (prepared.unchanged) {
        targetModel = await metadata.active(prepared.ontology, client);
        const projFp = await resolveReleaseProjectionFingerprint(this.db, targetModel, client);
        const verified = await requireBundleEvaluation(this.db, client, targetModel, projFp, {
          expectedBundleDigest: options?.expectedBundleDigest,
          requiredComponent,
          owner: access.principal.owner,
        });
        verifiedBundleDigest = verified?.bundleDigest;
      } else {
        targetModel = await metadata.activate(prepared.preparedRelease, bindings, access, client, {
          online: true,
          expectedBundleDigest: options?.expectedBundleDigest,
          requiredComponent,
        });
        const receiptRow = (
          await this.db.query<{ bundle_digest: string }>(
            `SELECT bundle_digest FROM ${this.db.schema}.bundle_activation_receipts WHERE release = $1`,
            [targetModel.release],
            client,
          )
        ).rows[0];
        verifiedBundleDigest = receiptRow?.bundle_digest;
      }

      let freshRollback: ComponentRollbackState = structuredClone(prepared.rollbackState);

      if (prepared.kind === 'overlay') {
        const overlayManifest = prepared.manifest as OverlayPackageManifest;
        const overlayRollback = freshRollback as OverlayRollbackState;
        if (overlayManifest.overlay.dataConnections.length > 0) {
          assertUniqueOverlayDataConnections(overlayManifest.overlay);
          if (!this.options.dataConnections) {
            throw new Conflict('Overlay declares dataConnections but pipeline DataConnectionOptions are not configured');
          }
          const scopeOwner = access.principal.owner;
          const connections = new DataConnections(this.db, this.options.dataConnections);
          const previousDataConnections: Record<string, Record<string, unknown> | null> = {};
          const appliedDataConnectionDigests: Record<string, string> = {};
          const sortedConnNames = [...new Set(overlayManifest.overlay.dataConnections.map(c => c.name))].sort();
          for (const connName of sortedConnNames) {
            await this.db.query(
              'SELECT pg_advisory_xact_lock(hashtextextended($1, 0))',
              [this.db.lockKey(`overlay-conn:${targetModel.document.id}:${connName}`)],
              client,
            );
          }
          for (const conn of overlayManifest.overlay.dataConnections) {
            const priorConnRow = (
              await this.db.withOwner(access.actorOwner, () =>
                this.db.query<Record<string, unknown>>(
                  `SELECT * FROM ${this.db.schema}.data_connections
                   WHERE owner = $1 AND ontology = $2 AND name = $3
                   FOR UPDATE`,
                  [scopeOwner, targetModel.document.id, conn.name],
                  client,
                ),
              )
            ).rows[0];
            if (!(conn.name in previousDataConnections)) {
              previousDataConnections[conn.name] = priorConnRow ? snapshotConnectionRow(priorConnRow) : null;
            }
            const registered = await connections.register(access, targetModel, conn, client);
            const afterConnRow = (
              await this.db.withOwner(access.actorOwner, () =>
                this.db.query<Record<string, unknown>>(
                  `SELECT * FROM ${this.db.schema}.data_connections WHERE id = $1`,
                  [registered.id],
                  client,
                ),
              )
            ).rows[0]!;
            appliedDataConnectionDigests[conn.name] = dataConnectionRowDigest(afterConnRow);
          }
          overlayRollback.previousDataConnections = previousDataConnections;
          overlayRollback.appliedDataConnectionDigests = appliedDataConnectionDigests;
          overlayRollback.dataConnectionOwner = scopeOwner;
        }
        if (overlayManifest.overlay.extraRequiredPolicies.length > 0) {
          const bundles = new CandidateBundles(this.db);
          const existingPolicyRow = (
            await this.db.query<{ required_policies: unknown }>(
              `SELECT required_policies FROM ${this.db.schema}.bundle_evaluation_policy
               WHERE ontology = $1
               FOR UPDATE`,
              [targetModel.document.id],
              client,
            )
          ).rows[0];
          const fullPolicy = await bundles.getFullPolicy(access, targetModel, client);
          const currentPolicies = fullPolicy.requiredPolicies;
          const currentByName = new Map(currentPolicies.map(p => [p.policy, p]));
          const previousPolicyMap: Record<string, RequiredPolicySpec | null> = {};
          const appliedRequiredPolicies: Record<string, RequiredPolicySpec> = {};
          const addedPolicies: string[] = [];

          const merged = new Map<string, RequiredPolicySpec>();
          for (const p of currentPolicies) {
            merged.set(p.policy, p);
          }
          for (const extra of overlayManifest.overlay.extraRequiredPolicies) {
            const prior = currentByName.get(extra.policy) ?? null;
            previousPolicyMap[extra.policy] = prior ? { ...prior } : null;
            if (!prior) addedPolicies.push(extra.policy);
            const appliedSpec: RequiredPolicySpec = extra.evaluatorKind
              ? { policy: extra.policy, evaluatorKind: extra.evaluatorKind }
              : { policy: extra.policy };
            appliedRequiredPolicies[extra.policy] = appliedSpec;
            merged.set(extra.policy, appliedSpec);
          }
          await bundles.setPolicy(
            access,
            targetModel,
            {
              requiredPolicies: [...merged.values()],
              ...(fullPolicy.trustedEvaluators ? { trustedEvaluators: fullPolicy.trustedEvaluators } : {}),
              ...(fullPolicy.requireDistinctFromCreator !== undefined
                ? { requireDistinctFromCreator: fullPolicy.requireDistinctFromCreator }
                : {}),
              ...(fullPolicy.enforcedArtifactKinds ? { enforcedArtifactKinds: fullPolicy.enforcedArtifactKinds } : {}),
              ...(fullPolicy.enforcedChangeClasses ? { enforcedChangeClasses: fullPolicy.enforcedChangeClasses } : {}),
            },
            client,
          );
          overlayRollback.previousRequiredPolicies = existingPolicyRow ? currentPolicies : null;
          overlayRollback.previousPolicyMap = previousPolicyMap;
          overlayRollback.appliedRequiredPolicies = appliedRequiredPolicies;
          overlayRollback.addedPolicies = addedPolicies;
        }
      }

      const existingRollback = existing ? extractStoredRollbackState(existing.manifest) : undefined;
      const mergedRollback = mergeRollbackState(existingRollback, freshRollback);
      const baselinePreviousRelease = existing?.previousRelease ?? prepared.previousRelease;

      const priorHistory = Array.isArray(existing?.manifest._previousVersions)
        ? (existing!.manifest._previousVersions as Record<string, unknown>[])
        : [];
      const nextHistory = existing
        ? [
            ...priorHistory.slice(-15),
            {
              version: existing.version,
              packageDigest: existing.packageDigest,
              archiveDigest: existing.archiveDigest,
              activeRelease: existing.activeRelease,
            },
          ]
        : [];

      const storedManifest: Record<string, unknown> = {
        ...(prepared.manifest as unknown as Record<string, unknown>),
        _rollbackState: mergedRollback,
        ...(verifiedBundleDigest ? { _bundleDigest: verifiedBundleDigest } : {}),
        ...(prepared.overlayDigest ? { _overlayDigest: prepared.overlayDigest } : {}),
        ...(options?.evolve_provenance ? { _evolveProvenance: options.evolve_provenance } : {}),
        ...(nextHistory.length > 0 ? { _previousVersions: nextHistory } : {}),
      };
      await this.recordApplication(
        {
          ontology: prepared.ontology,
          kind: prepared.kind,
          product: prepared.product,
          version: prepared.version,
          packageDigest: prepared.packageDigest,
          archiveDigest: prepared.archiveDigest,
          activeRelease: targetModel.release,
          previousRelease: baselinePreviousRelease,
          manifest: storedManifest,
          appliedBy: access.actorOwner,
        },
        client,
      );
      return {
        idempotent: false as const,
        published: targetModel,
        previousRelease: baselinePreviousRelease,
        archiveDigest: prepared.archiveDigest,
        bundleDigest: verifiedBundleDigest,
        evolveProvenance: options?.evolve_provenance,
      };
    });

    return {
      product: prepared.product,
      kind: prepared.kind,
      version: prepared.version,
      packageDigest: prepared.packageDigest,
      archiveDigest: txOutcome.archiveDigest,
      ontology: prepared.ontology,
      release: txOutcome.published.release,
      previousRelease: txOutcome.previousRelease,
      definitionDigest: txOutcome.published.digest,
      projection: txOutcome.published.projection,
      inPlace: true,
      ...(txOutcome.idempotent ? { idempotent: true } : {}),
      ...(txOutcome.bundleDigest ? { bundleDigest: txOutcome.bundleDigest } : {}),
      ...(prepared.wasmSha256 ? { wasmSha256: prepared.wasmSha256 } : {}),
      ...(prepared.overlayDigest ? { overlayDigest: prepared.overlayDigest } : {}),
      ...(txOutcome.evolveProvenance ? { evolve_provenance: txOutcome.evolveProvenance } : {}),
    };
  }

  async applyFunctionPackage(
    metadata: Metadata,
    bindings: Bindings,
    access: Access,
    input: {
      manifest: unknown;
      wasmBytes: Buffer;
      archiveDigest?: string;
      expectedBundleDigest?: string;
      evolve_provenance?: ApolloEvolveProvenance;
    },
  ): Promise<ComponentApplyReceipt> {
    const prepared = await this.prepareFunctionPackage(metadata, bindings, access, input);
    return this.activatePreparedComponent(metadata, bindings, access, prepared, {
      expectedBundleDigest: input.expectedBundleDigest,
      evolve_provenance: input.evolve_provenance,
    });
  }

  async applyOverlayPackage(
    metadata: Metadata,
    bindings: Bindings,
    access: Access,
    input: {
      manifest: unknown;
      archiveDigest?: string;
      expectedBundleDigest?: string;
      evolve_provenance?: ApolloEvolveProvenance;
    },
  ): Promise<ComponentApplyReceipt> {
    const prepared = await this.prepareOverlayPackage(metadata, bindings, access, input);
    return this.activatePreparedComponent(metadata, bindings, access, prepared, {
      expectedBundleDigest: input.expectedBundleDigest,
      evolve_provenance: input.evolve_provenance,
    });
  }

  async rollbackComponentPackage(
    metadata: Metadata,
    bindings: Bindings,
    access: Access,
    input: { ontology: string; kind: 'function' | 'overlay'; product: string; expectedBundleDigest?: string },
  ): Promise<ComponentApplyReceipt> {
    access.require(input.ontology, 'manage_definition', input.ontology);
    const reg = (
      await this.db.query<{ reg: string | null }>(
        `SELECT to_regclass($1) AS reg`,
        [`${this.db.schema}.applied_component_packages`],
      )
    ).rows[0]?.reg;
    if (!reg) {
      throw new NotFound(`No applied ${input.kind} component "${input.product}" found for Ontology "${input.ontology}"`);
    }

    return this.db.transaction(async client => {
      const existingRow = (
        await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${this.db.schema}.applied_component_packages
           WHERE ontology = $1 AND kind = $2 AND product = $3
           FOR UPDATE`,
          [input.ontology, input.kind, input.product],
          client,
        )
      ).rows[0];
      if (!existingRow) {
        throw new NotFound(`No applied ${input.kind} component "${input.product}" found for Ontology "${input.ontology}"`);
      }
      const existing = mapAppliedComponentRow(existingRow);
      const current = await metadata.active(input.ontology, client);
      const rollbackState = extractStoredRollbackState(existing.manifest);

      let rolledBack: PublishedOntology;
      if (rollbackState) {
        if (rollbackState.kind === 'overlay') {
          if (rollbackState.previousDataConnections) {
            const connOwner = rollbackState.dataConnectionOwner ?? access.principal.owner;
            const sortedConnNames = Object.keys(rollbackState.previousDataConnections).sort();
            for (const connName of sortedConnNames) {
              await this.db.query(
                'SELECT pg_advisory_xact_lock(hashtextextended($1, 0))',
                [this.db.lockKey(`overlay-conn:${input.ontology}:${connName}`)],
                client,
              );
            }
            await this.db.withOwner(access.actorOwner, async () => {
              for (const [connName, prevConn] of Object.entries(rollbackState.previousDataConnections!)) {
                const currentConnRow = (
                  await this.db.query<Record<string, unknown>>(
                    `SELECT * FROM ${this.db.schema}.data_connections
                     WHERE owner = $1 AND ontology = $2 AND name = $3
                     FOR UPDATE`,
                    [connOwner, input.ontology, connName],
                    client,
                  )
                ).rows[0];
                const expectedConnDigest = rollbackState.appliedDataConnectionDigests?.[connName];
                if (expectedConnDigest !== undefined) {
                  if (!currentConnRow) {
                    throw new Conflict(
                      `DataConnection "${connName}" was deleted after overlay "${input.product}" was applied`,
                    );
                  }
                  if (dataConnectionRowDigest(currentConnRow) !== expectedConnDigest) {
                    throw new Conflict(
                      `DataConnection "${connName}" was modified after overlay "${input.product}" was applied`,
                    );
                  }
                }
                if (prevConn === null) {
                  await this.db.query(
                    `DELETE FROM ${this.db.schema}.data_connections
                     WHERE owner = $1 AND ontology = $2 AND name = $3`,
                    [connOwner, input.ontology, connName],
                    client,
                  );
                } else {
                  await this.db.query(
                    `INSERT INTO ${this.db.schema}.data_connections
                      (id, owner, ontology, name, datasource, kind, config, secret_ref, classification, sync_mode, watermark_column, created_by, created_at, updated_at)
                     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
                     ON CONFLICT (owner, ontology, name) DO UPDATE SET
                       datasource = excluded.datasource,
                       kind = excluded.kind,
                       config = excluded.config,
                       secret_ref = excluded.secret_ref,
                       classification = excluded.classification,
                       sync_mode = excluded.sync_mode,
                       watermark_column = excluded.watermark_column,
                       created_by = excluded.created_by,
                       created_at = excluded.created_at,
                       updated_at = excluded.updated_at`,
                    [
                      String(prevConn.id),
                      String(prevConn.owner),
                      String(prevConn.ontology),
                      String(prevConn.name),
                      prevConn.datasource ?? null,
                      String(prevConn.kind),
                      JSON.stringify(prevConn.config ?? {}),
                      prevConn.secret_ref ?? null,
                      JSON.stringify(prevConn.classification ?? {}),
                      String(prevConn.sync_mode),
                      prevConn.watermark_column ?? null,
                      String(prevConn.created_by),
                      String(prevConn.created_at),
                      String(prevConn.updated_at),
                    ],
                    client,
                  );
                }
              }
            });
          }

          if (rollbackState.previousRequiredPolicies !== undefined) {
            await this.db.query(
              `SELECT required_policies FROM ${this.db.schema}.bundle_evaluation_policy
               WHERE ontology = $1
               FOR UPDATE`,
              [input.ontology],
              client,
            );
            const bundles = new CandidateBundles(this.db);
            const fullPolicy = await bundles.getFullPolicy(access, current, client);
            const currentPolicies = fullPolicy.requiredPolicies;
            const currentByName = new Map<string, RequiredPolicySpec>(currentPolicies.map(p => [p.policy, p]));
            const preservedConfig = {
              ...(fullPolicy.trustedEvaluators ? { trustedEvaluators: fullPolicy.trustedEvaluators } : {}),
              ...(fullPolicy.requireDistinctFromCreator !== undefined
                ? { requireDistinctFromCreator: fullPolicy.requireDistinctFromCreator }
                : {}),
              ...(fullPolicy.enforcedArtifactKinds ? { enforcedArtifactKinds: fullPolicy.enforcedArtifactKinds } : {}),
              ...(fullPolicy.enforcedChangeClasses ? { enforcedChangeClasses: fullPolicy.enforcedChangeClasses } : {}),
            };

            for (const [polName, appliedSpec] of Object.entries(rollbackState.appliedRequiredPolicies ?? {})) {
              const currentSpec = currentByName.get(polName);
              if (!currentSpec || digest(currentSpec) !== digest(appliedSpec)) {
                throw new Conflict(
                  `Cannot roll back overlay "${input.product}": required policy "${polName}" was subsequently modified`,
                );
              }
            }

            if (rollbackState.previousPolicyMap) {
              for (const [polName, prevSpec] of Object.entries(rollbackState.previousPolicyMap)) {
                if (prevSpec === null) currentByName.delete(polName);
                else currentByName.set(polName, prevSpec);
              }
              const restored = [...currentByName.values()];
              if (rollbackState.previousRequiredPolicies === null && restored.length === 0 && Object.keys(preservedConfig).length === 0) {
                await this.db.query(
                  `DELETE FROM ${this.db.schema}.bundle_evaluation_policy WHERE ontology = $1`,
                  [input.ontology],
                  client,
                );
              } else {
                await bundles.setPolicy(access, current, { requiredPolicies: restored, ...preservedConfig }, client);
              }
            } else if (rollbackState.previousRequiredPolicies === null && Object.keys(preservedConfig).length === 0) {
              await this.db.query(
                `DELETE FROM ${this.db.schema}.bundle_evaluation_policy WHERE ontology = $1`,
                [input.ontology],
                client,
              );
            } else {
              const restored = rollbackState.previousRequiredPolicies ?? [];
              await bundles.setPolicy(access, current, { requiredPolicies: restored, ...preservedConfig }, client);
            }
          }
        }

        // Apply ONLY this component's inverse patch onto the current active document so intervening
        // components remain completely intact, while failing closed on overlapping modifications!
        const revertedDoc = revertComponentOnDocument(current.document, rollbackState, input.product);
        const revertedModel = new Ontology(revertedDoc);
        if (!canReuseProjectionInPlace(current, revertedModel)) {
          throw new Conflict(`Online rollback of ${input.kind} "${input.product}" is not in-place compatible`);
        }
        if (revertedModel.digest === current.digest) {
          const projFp = await resolveReleaseProjectionFingerprint(this.db, current, client);
          await requireBundleEvaluation(this.db, client, current, projFp, {
            expectedBundleDigest: input.expectedBundleDigest,
            owner: access.principal.owner,
          });
          rolledBack = current;
        } else {
          const prepared = await metadata.prepare(revertedDoc, bindings, access, undefined, undefined, { client }, client);
          rolledBack = await metadata.activate(prepared.release, bindings, access, client, {
            online: true,
            expectedBundleDigest: input.expectedBundleDigest,
          });
        }
      } else if (existing.previousRelease && current.release === existing.activeRelease) {
        // Legacy fallback only when no intervening releases have occurred.
        rolledBack =
          current.release === existing.previousRelease
            ? current
            : await metadata.rollback(existing.previousRelease, bindings, access, { online: true, client });
      } else {
        throw new Conflict(
          `Cannot safely roll back ${input.kind} "${input.product}": missing component rollback snapshot and intervening releases exist`,
        );
      }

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
    });
  }

  private async recordApplication(
    entry: {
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
    },
    client: Sql,
  ): Promise<void> {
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
  }
}
