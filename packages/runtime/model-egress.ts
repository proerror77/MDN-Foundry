import { z } from 'zod';
import { jcsDigest } from '../core/canonical-json.js';
import { digest, requireScope } from '../core/identity.js';
import { allowsClassification, classificationSchema, combineClassification, internalClassification, type Classification } from '../ontology/classification.js';
import { ontologyName } from '../ontology/schema.js';
import type { Access } from './access.js';
import type { Database, Sql } from './database.js';
import type { PublishedOntology } from './metadata.js';
import { configuredDriver, type WorkflowLlmDriver } from './workflow-llm.js';

const name = z.string().min(1).max(160).regex(/^[A-Za-z0-9_.:/-]+$/);
export const modelClearanceSchema = z.strictObject({
  owner: z.string().min(1).max(200),
  provider: name,
  model: name,
  clearance: classificationSchema,
  active: z.boolean().default(true),
});
export const checkModelClearanceSchema = z.strictObject({
  provider: name,
  model: name,
  classification: classificationSchema.optional(),
  targetType: ontologyName.optional(),
});
export const listClearedModelsSchema = z.strictObject({
  classification: classificationSchema.optional(),
  targetType: ontologyName.optional(),
  onlyDriverSupported: z.boolean().default(false),
});
export type ModelClearance = z.output<typeof modelClearanceSchema>;
export const harnessProvider = 'openai-codex';

export async function initializeModelEgress(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.model_clearances (
    owner text NOT NULL, provider text NOT NULL, model text NOT NULL,
    active boolean NOT NULL, clearance jsonb NOT NULL, PRIMARY KEY(owner,provider,model));`);
}

export async function setModelClearance(db: Database, raw: unknown, client: Sql = db.pool) {
  const input = modelClearanceSchema.parse(raw);
  await db.query(`INSERT INTO ${db.schema}.model_clearances(owner,provider,model,active,clearance)
    VALUES($1,$2,$3,$4,$5) ON CONFLICT(owner,provider,model)
    DO UPDATE SET active=excluded.active,clearance=excluded.clearance`,
  [input.owner, input.provider, input.model, input.active, input.clearance], client);
}

export class ModelEgressDenied extends Error {
  constructor() { super('Data is unavailable to the selected model'); }
}

async function modelClearanceRow(db: Database, owner: string, provider: string, model: string, client?: Sql) {
  const { rows: [row] } = await db.query(`SELECT active,clearance FROM ${db.schema}.model_clearances
    WHERE owner=$1 AND provider=$2 AND model=$3`, [owner, provider, model], client);
  return row;
}

export async function readModelClearance(db: Database, owner: string, provider: string, model: string, client?: Sql) {
  const row = await modelClearanceRow(db, owner, provider, model, client);
  return row?.active === true ? modelClearanceSchema.parse({ owner, provider, model, ...row }) : undefined;
}

export async function listOwnerModelClearances(db: Database, owner: string, client: Sql = db.pool): Promise<ModelClearance[]> {
  const { rows } = await db.query<{ provider: string; model: string; active: boolean; clearance: unknown }>(
    `SELECT provider, model, active, clearance
       FROM ${db.schema}.model_clearances
      WHERE owner=$1 AND active=true
      ORDER BY provider ASC, model ASC`,
    [owner],
    client,
  );
  return rows.map(row => modelClearanceSchema.parse({ owner, ...row }));
}

function requiredClassificationForOntology(
  model: PublishedOntology,
  classification?: Classification,
  targetType?: string,
): Classification {
  const base = combineClassification(
    internalClassification,
    model.document.classification,
    targetType ? model.object(targetType).classification : undefined,
  );
  return classification ? combineClassification(base, classification) : base;
}

function driverSupportsModel(driver: WorkflowLlmDriver | undefined, provider: string, modelName: string): boolean {
  const installed = configuredDriver(driver);
  if (!installed) return false;
  return Boolean(installed.supportedModels?.some(item => item.provider === provider && item.name === modelName));
}

function listedDriverModels(driver: WorkflowLlmDriver | undefined): Array<{ provider: string; model: string }> {
  const installed = configuredDriver(driver);
  if (!installed?.supportedModels?.length) return [];
  const seen = new Set<string>();
  const out: Array<{ provider: string; model: string }> = [];
  for (const item of installed.supportedModels) {
    const key = `${item.provider}\0${item.name}`;
    if (seen.has(key)) continue;
    seen.add(key);
    out.push({ provider: item.provider, model: item.name });
  }
  return out.sort((a, b) => a.provider.localeCompare(b.provider, 'en') || a.model.localeCompare(b.model, 'en'));
}

/**
 * Read-only, fail-closed model clearance decision for MDN-Agents specialists, judges, and Workbench.
 * Requires BOTH an active `model_clearances` grant covering the effective classification AND an
 * installed configured driver declaring support for `(provider, model)`.
 */
export async function checkModelClearance(
  db: Database,
  access: Access,
  ontologyModel: PublishedOntology,
  raw: unknown,
  driver?: WorkflowLlmDriver,
) {
  requireScope(access.principal, 'ontology:read');
  access.require(ontologyModel.document.id, 'view_definition', ontologyModel.document.id);
  const input = checkModelClearanceSchema.parse(raw);
  if (input.targetType) access.readMetadata(ontologyModel, input.targetType);
  const owner = access.principal.owner;
  const requiredClassification = requiredClassificationForOntology(ontologyModel, input.classification, input.targetType);
  const activeGrants = await listOwnerModelClearances(db, owner);
  const matchingGrant = activeGrants.find(item => item.provider === input.provider && item.model === input.model);
  const cleared = Boolean(matchingGrant && allowsClassification(matchingGrant.clearance, requiredClassification));
  const installed = configuredDriver(driver);
  const driverSupported = driverSupportsModel(driver, input.provider, input.model);
  const allowed = cleared && driverSupported;
  const reason: 'model_clearance_denied' | 'driver_unavailable' | 'model_unsupported' | null = allowed
    ? null
    : !cleared
      ? 'model_clearance_denied'
      : !installed
        ? 'driver_unavailable'
        : 'model_unsupported';

  const clearedModels = activeGrants
    .filter(item => allowsClassification(item.clearance, requiredClassification))
    .map(item => {
      const supported = driverSupportsModel(driver, item.provider, item.model);
      return {
        provider: item.provider,
        model: item.model,
        clearance: item.clearance,
        driverSupported: supported,
        allowed: supported,
      };
    });
  const allowedModels = clearedModels
    .filter(item => item.allowed)
    .map(item => ({ provider: item.provider, model: item.model }));

  const policyDigest = jcsDigest({
    owner,
    ontology: ontologyModel.document.id,
    release: ontologyModel.release,
    provider: input.provider,
    model: input.model,
    requiredClassification,
    cleared,
    driverSupported,
    allowed,
    reason,
  });

  return {
    owner,
    ontology: ontologyModel.document.id,
    release: ontologyModel.release,
    provider: input.provider,
    model: input.model,
    requiredClassification,
    cleared,
    driverSupported,
    allowed,
    reason,
    policyDigest,
    clearedModels,
    allowedModels,
  };
}

/**
 * Read-only listing of active owner model clearances and their intersection with the installed driver.
 */
export async function listClearedModels(
  db: Database,
  access: Access,
  ontologyModel: PublishedOntology,
  raw: unknown,
  driver?: WorkflowLlmDriver,
) {
  requireScope(access.principal, 'ontology:read');
  access.require(ontologyModel.document.id, 'view_definition', ontologyModel.document.id);
  const input = listClearedModelsSchema.parse(raw);
  if (input.targetType) access.readMetadata(ontologyModel, input.targetType);
  const owner = access.principal.owner;
  const requiredClassification = requiredClassificationForOntology(ontologyModel, input.classification, input.targetType);
  const activeGrants = await listOwnerModelClearances(db, owner);
  const driverModels = listedDriverModels(driver);
  const driverConfigured = Boolean(configuredDriver(driver));
  const clearedModels = activeGrants
    .map(item => {
      const coversRequiredClassification = allowsClassification(item.clearance, requiredClassification);
      const driverSupported = driverSupportsModel(driver, item.provider, item.model);
      const allowed = coversRequiredClassification && driverSupported;
      return {
        provider: item.provider,
        model: item.model,
        clearance: item.clearance,
        active: true as const,
        coversRequiredClassification,
        driverSupported,
        allowed,
      };
    })
    .filter(item => !input.onlyDriverSupported || item.driverSupported);
  const allowedModels = clearedModels
    .filter(item => item.allowed)
    .map(item => ({ provider: item.provider, model: item.model }));

  return {
    owner,
    ontology: ontologyModel.document.id,
    release: ontologyModel.release,
    requiredClassification,
    driverConfigured,
    driverModels,
    clearedModels,
    allowedModels,
  };
}

export class ModelEgress {
  constructor(private readonly db: Database, private readonly owner: string,
    private readonly model: string, private readonly provider?: string) {}
  async decide(required: Classification, requireExplicit = false) {
    const provider = this.provider;
    const row = provider ? await modelClearanceRow(this.db, this.owner, provider, this.model) : undefined;
    // The built-in transport has a pinned provider. Other external destinations require an exact grant.
    const clearance = row ? (row.active === true ? classificationSchema.parse(row.clearance) : undefined)
      : !requireExplicit && (!provider || provider === harnessProvider) ? internalClassification : undefined;
    const allowed = Boolean(clearance && allowsClassification(clearance, required));
    return { allowed, clearance, policyDigest: digest({ provider: provider ?? 'local-runtime', model: this.model, clearance: clearance ?? null }) };
  }
}
