import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { jcsDigest } from '../core/canonical-json.js';
import { foundryEnv } from '../core/env-compat.js';
import { OutcomeUnknownError } from '../core/errors.js';
import { Conflict, InvalidInput, NotFound, PermissionDenied, ServiceUnavailable, StructuredError, digest, requireScope } from '../core/identity.js';
import { allowsClassification, classificationSchema, combineClassification, internalClassification, intersectClearances, type Classification } from '../ontology/classification.js';
import { ontologyName } from '../ontology/schema.js';
import type { Access } from './access.js';
import {
  AiBudgetGate,
  MODEL_EGRESS_ROUTES,
  configuredAiBudgetGateConfig,
  modelEgressRouteSchema,
  type AiBudgetGateConfig,
  type AiBudgetGateInput,
  type AiBudgetGatePermit,
  type AiBudgetGateScope,
  type ModelEgressRoute,
} from './ai-budget-gate.js';
import {
  AgentsBudgetLedgerClient,
  MDN_BUDGET_LEDGER_CONTRACT_VERSION,
  configuredAgentsBudgetLedger,
  extractConsistentReservedAmounts,
  normalizeOptionalUuid,
  validateTerminalAccountingFields,
  type AgentsBudgetLedgerClientOptions,
  type BudgetDispatchResponse,
  type BudgetLedgerEntryLookupResult,
  type BudgetLedgerEntryReadback,
  type BudgetReconcileActual,
  type BudgetReconcileOutcome,
  type BudgetReconcileRequest,
  type BudgetReconcileResponse,
  type BudgetReservationAuthoritativeReadback,
  type BudgetReservationContext,
  type BudgetReservationEstimate,
  type BudgetReservationLookupResult,
  type BudgetReservationReadback,
  type BudgetReservationRequest,
  type BudgetReservationResponse,
  type BudgetReservationScope,
  type BudgetReservationStatus,
  type TerminalBudgetReconcileOutcome,
  type ValidatedSettledBreakdown,
} from './agents-budget-ledger.js';
import type { Database, Sql } from './database.js';
import type { PublishedOntology } from './published-ontology.js';
import type { ProviderResilience } from './provider-budgets.js';
import { configuredDriver, type WorkflowLlmDriver } from './workflow-llm.js';

export {
  AiBudgetGate,
  MODEL_EGRESS_ROUTES,
  configuredAiBudgetGateConfig,
  modelEgressRouteSchema,
  type AiBudgetGateConfig,
  type AiBudgetGateInput,
  type AiBudgetGatePermit,
  type AiBudgetGateScope,
  type ModelEgressRoute,
  AgentsBudgetLedgerClient,
  MDN_BUDGET_LEDGER_CONTRACT_VERSION,
  OutcomeUnknownError,
  configuredAgentsBudgetLedger,
  normalizeOptionalUuid,
  type AgentsBudgetLedgerClientOptions,
  type BudgetDispatchResponse,
  type BudgetLedgerEntryLookupResult,
  type BudgetLedgerEntryReadback,
  type BudgetReconcileActual,
  type BudgetReconcileOutcome,
  type BudgetReconcileRequest,
  type BudgetReconcileResponse,
  type BudgetReservationAuthoritativeReadback,
  type BudgetReservationContext,
  type BudgetReservationEstimate,
  type BudgetReservationLookupResult,
  type BudgetReservationReadback,
  type BudgetReservationRequest,
  type BudgetReservationResponse,
  type BudgetReservationScope,
  type BudgetReservationStatus,
  type TerminalBudgetReconcileOutcome,
  type ValidatedSettledBreakdown,
};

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
  await ensureReconciliationsOutboxTable(db);
}

const REQUIRED_OUTBOX_COLUMNS = [
  'reservation_id',
  'idempotency_key',
  'owner',
  'tenant_id',
  'route',
  'provider',
  'model',
  'status',
  'outcome',
  'reconcile_pending',
  'actual_input_tokens',
  'actual_output_tokens',
  'actual_cost_microusd',
  'reserved_tokens',
  'reserved_cost_microusd',
  'ledger_entry_id',
  'provider_request_id',
  'provider_request_id_bound',
  'provider_request_id_claim_token',
  'error_code',
  'expires_at',
  'created_at',
  'updated_at',
] as const;

async function ensureReconciliationsOutboxTable(db: Database) {
  // Fast read-only schema check BEFORE attempting any DDL so restricted non-DDL runtime
  // PG roles (SELECT/INSERT/UPDATE/DELETE only, no CREATE/ALTER) execute cleanly once
  // `upgradePublicationStorage` has applied the schema migrations.
  const schemaName = db.schema.replace(/^"|"$/g, '').replaceAll('""', '"');
  const existingCols = await db.query<{ column_name: string }>(
    `SELECT column_name
       FROM information_schema.columns
      WHERE table_schema = $1 AND table_name = 'model_egress_reconciliations'`,
    [schemaName],
  );
  if (existingCols.rows.length > 0) {
    const present = new Set(existingCols.rows.map(row => row.column_name));
    if (REQUIRED_OUTBOX_COLUMNS.every(col => present.has(col))) {
      return;
    }
  }
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.model_egress_reconciliations (
    reservation_id text PRIMARY KEY,
    idempotency_key text NOT NULL,
    owner text NOT NULL,
    tenant_id text NOT NULL,
    route text NOT NULL,
    provider text NOT NULL,
    model text NOT NULL,
    status text NOT NULL,
    outcome text,
    reconcile_pending boolean NOT NULL DEFAULT false,
    actual_input_tokens bigint,
    actual_output_tokens bigint,
    actual_cost_microusd bigint,
    reserved_tokens bigint,
    reserved_cost_microusd bigint,
    ledger_entry_id text,
    provider_request_id text,
    provider_request_id_bound boolean NOT NULL DEFAULT false,
    provider_request_id_claim_token text,
    error_code text,
    expires_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
  );`);
  await db.query(`ALTER TABLE ${db.schema}.model_egress_reconciliations ADD COLUMN IF NOT EXISTS actual_input_tokens bigint;`);
  await db.query(`ALTER TABLE ${db.schema}.model_egress_reconciliations ADD COLUMN IF NOT EXISTS actual_output_tokens bigint;`);
  await db.query(`ALTER TABLE ${db.schema}.model_egress_reconciliations ADD COLUMN IF NOT EXISTS actual_cost_microusd bigint;`);
  await db.query(`ALTER TABLE ${db.schema}.model_egress_reconciliations ADD COLUMN IF NOT EXISTS reserved_tokens bigint;`);
  await db.query(`ALTER TABLE ${db.schema}.model_egress_reconciliations ADD COLUMN IF NOT EXISTS reserved_cost_microusd bigint;`);
  await db.query(`ALTER TABLE ${db.schema}.model_egress_reconciliations ADD COLUMN IF NOT EXISTS provider_request_id_bound boolean NOT NULL DEFAULT false;`);
  await db.query(`ALTER TABLE ${db.schema}.model_egress_reconciliations ADD COLUMN IF NOT EXISTS provider_request_id_claim_token text;`);
  await db.query(`UPDATE ${db.schema}.model_egress_reconciliations
    SET provider_request_id_bound = true
    WHERE provider_request_id_bound = false
      AND (
        provider_request_id IS NOT NULL
        OR status IN ('settled', 'released')
        OR outcome IN ('succeeded', 'failed', 'canceled', 'failed_unbilled', 'unsent')
      );`);
  await db.query(`CREATE INDEX IF NOT EXISTS model_egress_reconciliations_owner_status_idx
    ON ${db.schema}.model_egress_reconciliations (owner, tenant_id, status, updated_at DESC);`);
  await db.query(`CREATE UNIQUE INDEX IF NOT EXISTS model_egress_reconciliations_owner_tenant_idem_idx
    ON ${db.schema}.model_egress_reconciliations (owner, tenant_id, idempotency_key);`);
}

export async function setModelClearance(db: Database, raw: unknown, client: Sql = db.pool) {
  const input = modelClearanceSchema.parse(raw);
  await db.query(`INSERT INTO ${db.schema}.model_clearances(owner,provider,model,active,clearance)
    VALUES($1,$2,$3,$4,$5) ON CONFLICT(owner,provider,model)
    DO UPDATE SET active=excluded.active,clearance=excluded.clearance`,
  [input.owner, input.provider, input.model, input.active, input.clearance], client);
}

export class ModelEgressDenied extends Error {
  constructor(deniedBy?: DeniedBy) {
    super(deniedBy ? modelClearanceDenial(deniedBy) : 'Data is unavailable to the selected model');
  }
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

type DeniedBy = 'person' | 'service' | 'both';

export function modelClearanceDenial(deniedBy?: DeniedBy) {
  const who = deniedBy === 'both' ? 'Person and service' : deniedBy === 'person' ? 'Person' : deniedBy === 'service' ? 'Service' : 'Owner';
  return deniedBy ? who + ' clearance does not cover this model and classification'
    : 'Owner clearance does not cover the configured Workflow model and classification';
}

/** Read both grants in one snapshot. Discovery is about the service's model.
 * A model run by Foundry additionally requires the initiating person's grant. */
async function modelPolicies(db: Database, subject: Access | string, client?: Sql,
  key?: { provider: string; model: string }, scopeOwner?: string) {
  const service = typeof subject === 'string' ? undefined : subject.serviceOwner;
  const person = typeof subject === 'string' ? subject : service ? subject.actorOwner : scopeOwner ?? subject.principal.owner;
  const { rows } = await db.query(
    `SELECT owner, provider, model, active, clearance FROM ${db.schema}.model_clearances
     WHERE owner=ANY($1::text[]) ${key ? 'AND provider=$2 AND model=$3' : 'AND active'}
     ORDER BY provider, model`,
    [[person, ...(service ? [service] : [])], ...(key ? [key.provider, key.model] : [])], client);
  const grants = rows.map(row => modelClearanceSchema.parse(row));
  const candidates = grants.filter(grant => grant.owner === (service ?? person) && grant.active);
  const byOwner = new Map(grants.map(grant => [JSON.stringify([grant.owner, grant.provider, grant.model]), grant]));
  function evaluate(provider: string, model: string, required: Classification) {
    const lookup = (owner: string) => byOwner.get(JSON.stringify([owner, provider, model]));
    const own = lookup(person), other = service ? lookup(service) : undefined;
    const personal = own?.active ? own.clearance : undefined;
    const external = other?.active ? other.clearance : undefined;
    const effective = !service ? personal : personal && external && intersectClearances(personal, external);
    const grant = effective && { owner: person, provider, model, active: true, clearance: effective };
    const personAllowed = Boolean(personal && allowsClassification(personal, required));
    const serviceAllowed = Boolean(external && allowsClassification(external, required));
    const deniedBy: DeniedBy | undefined = !service || personAllowed && serviceAllowed ? undefined
      : !personAllowed && !serviceAllowed ? 'both' : personAllowed ? 'service' : 'person';
    const evidence = service ? { person, service, personal: personal ?? null, external: external ?? null } : undefined;
    return { owner: person, grant, deniedBy, evidence, configured: Boolean(own), allowed: personAllowed && (!service || serviceAllowed) };
  }
  return { owner: service ?? person, candidates, evaluate };
}

export async function executionModelPolicy(db: Database, subject: Access | string, provider: string, model: string,
  required: Classification, client?: Sql, scopeOwner?: string) {
  const policy = await modelPolicies(db, subject, client, { provider, model }, scopeOwner);
  return policy.evaluate(provider, model, required);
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
 * The service runs its own cleared models. The installed driver can run only models
 * also cleared for the initiating person.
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
  const policy = await modelPolicies(db, access);
  const owner = policy.owner;
  const requiredClassification = requiredClassificationForOntology(ontologyModel, input.classification, input.targetType);
  access.observeRequestClassification(requiredClassification);
  const activeGrants = policy.candidates;
  const matchingGrant = activeGrants.find(item => item.provider === input.provider && item.model === input.model);
  const cleared = Boolean(matchingGrant && allowsClassification(matchingGrant.clearance, requiredClassification));
  const installed = configuredDriver(driver);
  const driverSupported = driverSupportsModel(driver, input.provider, input.model);
  const decision = policy.evaluate(input.provider, input.model, requiredClassification);
  const allowed = decision.allowed && driverSupported;
  const reason: 'model_clearance_denied' | 'driver_unavailable' | 'model_unsupported' | null = allowed
    ? null
    : !decision.allowed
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
    .filter(item => item.allowed && policy.evaluate(item.provider, item.model, requiredClassification).allowed)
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
    ...(decision.evidence && { grants: decision.evidence }),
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
    ...(decision.deniedBy && { deniedBy: decision.deniedBy }),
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
  const policy = await modelPolicies(db, access);
  const owner = policy.owner;
  const requiredClassification = requiredClassificationForOntology(ontologyModel, input.classification, input.targetType);
  access.observeRequestClassification(requiredClassification);
  const activeGrants = policy.candidates;
  const driverModels = listedDriverModels(driver);
  const driverConfigured = Boolean(configuredDriver(driver));
  const clearedModels = activeGrants
    .flatMap(candidate => {
      const item = policy.evaluate(candidate.provider, candidate.model, requiredClassification).grant;
      if (!item) return [];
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

export interface ModelUsageReport {
  inputTokens?: number;
  outputTokens?: number;
  actualCostMicrousd?: number;
  providerRequestId?: string | null;
}

export interface ModelEgressCallRequest {
  route: ModelEgressRoute;
  provider: string;
  model: string;
  owner: string;
  tenantId?: string | null;
  ontologyId?: string | null;
  workflowId?: string | null;
  stepId?: string | null;
  actorId?: string | null;
  agentId?: string | null;
  sessionId?: string | null;
  runId?: string | null;
  idempotencyKey?: string;
  estimate?: Partial<BudgetReservationEstimate>;
  leaseTtlSeconds?: number;
  operation?: string;
  signal?: AbortSignal;
}

export interface ModelEgressSettlement {
  reservationId: string | null;
  idempotencyKey?: string;
  ledgerEntryId: string | null;
  outcome: BudgetReconcileOutcome;
  ledgerStatus?: BudgetReservationStatus;
  reconcilePending?: boolean;
  /** True only when the ledger `/reconcile` HTTP call itself failed or timed out. */
  reconcileFailed?: boolean;
  reconciliation?: BudgetReconcileResponse;
  /** Non-retryable `OutcomeUnknownError` built whenever post-send outcome is ambiguous or reconcile is pending. */
  unknownError?: OutcomeUnknownError;
}

export interface ModelEgressFailOptions {
  canceled?: boolean;
  errorCode?: string | null;
  callerSignal?: AbortSignal;
  recordProviderError?: boolean;
  /** Explicit socket/transport evidence: `false` ONLY when provably unsent before crossing the network send boundary. */
  requestSent?: boolean;
  /** Confirmed HTTP status code returned directly by the upstream provider. */
  httpStatus?: number;
  /** Whether any streaming output chunk was received/emitted before failure. */
  chunksEmitted?: boolean;
  /** Any reported usage tokens before failure (>0 forbids `failed_unbilled`). */
  reportedUsageTokens?: number;
  /** Provider request ID header if received before failure. */
  providerRequestId?: string | null;
  /** Explicit override when caller has authoritative proof of outcome class. */
  explicitOutcome?: 'unsent' | 'failed_unbilled' | 'outcome_unknown';
}

export interface ModelEgressSession {
  readonly idempotencyKey: string;
  readonly reservation?: BudgetReservationResponse;
  readonly permit: AiBudgetGatePermit;
  readonly ledgerActive: boolean;
  readonly dispatched: boolean;
  /**
   * Pre-send dispatch fence (`POST /v1/budgets/reservations/{reservation_id}/dispatch`).
   * MUST be awaited immediately BEFORE initiating the outbound provider HTTP request.
   * Fail-closed: if the fence fails/times out, aborts BEFORE provider send and releases via `reconcile(outcome="unsent")`.
   */
  markDispatching(signal?: AbortSignal): Promise<BudgetDispatchResponse | undefined>;
  succeed(actual?: Partial<BudgetReconcileActual> & { providerRequestId?: string | null }): Promise<ModelEgressSettlement>;
  fail(error: unknown, options?: ModelEgressFailOptions): Promise<ModelEgressSettlement>;
  cancel(errorCode?: string | null): Promise<ModelEgressSettlement>;
  release(): Promise<void>;
}

export interface ModelEgressReconciliationHandle {
  reservationId: string;
  idempotencyKey: string;
  owner: string;
  tenantId: string;
  route: ModelEgressRoute;
  provider: string;
  model: string;
  status: BudgetReservationStatus;
  outcome: BudgetReconcileOutcome | null;
  reconcilePending: boolean;
  actualInputTokens: number | null;
  actualOutputTokens: number | null;
  actualCostMicrousd: number | null;
  reservedTokens: number | null;
  reservedCostMicrousd: number | null;
  ledgerEntryId: string | null;
  providerRequestId: string | null;
  providerRequestIdBound: boolean;
  errorCode: string | null;
  expiresAt: string | null;
  createdAt: string;
  updatedAt: string;
}

/**
 * Dedicated OAuth/principal scope required to settle an unknown-outcome ModelEgress
 * reservation when no immutable provider facts (`outcome` + `actual_*`) were persisted in PG.
 * Ordinary callers (who only have `ontology:read` / `ontology:write` / `tasks:*`) can ONLY
 * trigger idempotent replay of already-persisted PG facts.
 */
export const MODEL_EGRESS_RECONCILE_OVERRIDE_SCOPE = 'budget:reconcile:override';

export interface LateReconcileReservationInput {
  ontologyId?: string;
  reservationId: string;
  owner?: string;
  tenantId?: string | null;
  provider?: string;
  model?: string;
  route?: ModelEgressRoute;
  outcome?: BudgetReconcileOutcome;
  actual?: Partial<BudgetReconcileActual>;
  providerRequestId?: string | null;
  errorCode?: string | null;
  /**
   * Explicit operator authorization to supply final settlement (`succeeded`, `failed`, `canceled`,
   * `failed_unbilled`, or `unsent`) when the local PG handle has NO persisted final provider facts.
   * Defaults to `false` (fail-closed `403 Forbidden`). Never allows overwriting persisted final facts.
   */
  authorizedOverride?: boolean;
  signal?: AbortSignal;
}

function isBillableOutcome(outcome: BudgetReconcileOutcome): boolean {
  return outcome === 'succeeded' || outcome === 'failed' || outcome === 'canceled';
}

function isExplicitUnbilledOutcome(outcome: BudgetReconcileOutcome): boolean {
  return outcome === 'unsent' || outcome === 'failed_unbilled';
}

function terminalStatusForOutcome(outcome: BudgetReconcileOutcome): 'settled' | 'released' {
  return isExplicitUnbilledOutcome(outcome) ? 'released' : 'settled';
}

function assertValidRawReconcileResponse(
  response: BudgetReconcileResponse,
  requestedOutcome: BudgetReconcileOutcome,
  meta: { reservationId: string; provider: string; model: string; route: ModelEgressRoute },
): void {
  const isNonTerminalStatus = response.status !== 'settled' && response.status !== 'released';
  if (isNonTerminalStatus) {
    if (
      response.outcome !== 'outcome_unknown'
      || (response.ledger_entry_id !== undefined && response.ledger_entry_id !== null)
    ) {
      throw new ServiceUnavailable('Agents budget reconcile returned non-terminal hold with contradictory outcome or ledger_entry_id', {
        retryable: false,
        details: {
          failClosed: true,
          reason: 'ledger_malformed_response',
          reservationId: meta.reservationId,
          returnedStatus: response.status,
          returnedOutcome: response.outcome,
          provider: meta.provider,
          model: meta.model,
          route: meta.route,
        },
      });
    }
    return;
  }
  if (response.outcome === 'outcome_unknown') {
    throw new ServiceUnavailable('Agents budget reconcile returned terminal status with non-terminal outcome_unknown', {
      retryable: false,
      details: {
        failClosed: true,
        reason: 'ledger_malformed_response',
        reservationId: meta.reservationId,
        returnedStatus: response.status,
        returnedOutcome: response.outcome,
        provider: meta.provider,
        model: meta.model,
        route: meta.route,
      },
    });
  }
  if (response.status === 'released' && isBillableOutcome(response.outcome)) {
    throw new ServiceUnavailable(`Agents budget reconcile returned incompatible status 'released' for billable outcome '${response.outcome}'`, {
      retryable: false,
      details: {
        failClosed: true,
        reason: 'ledger_malformed_response',
        reservationId: meta.reservationId,
        returnedStatus: response.status,
        returnedOutcome: response.outcome,
        provider: meta.provider,
        model: meta.model,
        route: meta.route,
      },
    });
  }
  if (requestedOutcome === 'outcome_unknown' && response.replayed !== true) {
    throw new ServiceUnavailable('Agents budget reconcile returned non-replayed terminal receipt for outcome_unknown hold refresh', {
      retryable: false,
      details: {
        failClosed: true,
        reason: 'ledger_malformed_response',
        reservationId: meta.reservationId,
        requestedOutcome,
        returnedStatus: response.status,
        returnedOutcome: response.outcome,
        provider: meta.provider,
        model: meta.model,
        route: meta.route,
      },
    });
  }
}

function isPostDispatchHandleStatus(status: BudgetReservationStatus): boolean {
  return status === 'dispatching' || status === 'dispatched' || status === 'held_unknown' || status === 'expired_held_unknown';
}

function isIncompleteTerminalMirror(handle: ModelEgressReconciliationHandle): boolean {
  return (handle.status === 'settled' || handle.status === 'released')
    && handle.outcome === null
    && handle.ledgerEntryId === null
    && handle.actualInputTokens === null
    && handle.actualOutputTokens === null
    && handle.actualCostMicrousd === null;
}

function assertWireProviderRequestIdMatches(params: {
  response: BudgetReconcileResponse;
  expectedProviderRequestId: string | null;
  bindingEnforced: boolean;
  reservationId: string;
}): void {
  const { response, expectedProviderRequestId, bindingEnforced, reservationId } = params;
  if (!bindingEnforced) return;
  const rawRecord = response as Record<string, unknown>;
  if (!Object.prototype.hasOwnProperty.call(rawRecord, 'provider_request_id')) return;
  const wireVal = rawRecord.provider_request_id;
  if (wireVal === undefined) return;
  if (
    wireVal !== null
    && (
      typeof wireVal !== 'string'
      || wireVal.length === 0
      || wireVal.trim().length === 0
      || wireVal !== wireVal.trim()
      || wireVal.length > 256
    )
  ) {
    throw new ServiceUnavailable('Agents budget reconcile returned invalid wire provider_request_id', {
      retryable: false,
      details: {
        failClosed: true,
        reason: 'ledger_malformed_response',
        reservationId,
      },
    });
  }
  const normalizedWire = wireVal;
  if (normalizedWire !== expectedProviderRequestId) {
    throw new Conflict(
      `Budget reconciliation wire provider_request_id '${normalizedWire ?? 'null'}' conflicts with sealed PG provider_request_id '${expectedProviderRequestId ?? 'null'}'`,
      {
        code: 'CONFLICT',
        retryable: false,
        details: {
          failClosed: true,
          reason: 'provider_request_id_mismatch',
          ledgerCode: 'RECONCILE_CONFLICT',
          reservationId,
          expectedProviderRequestId,
          returnedProviderRequestId: normalizedWire,
        },
      },
    );
  }
}

function assertAccountingMatchesPg(params: {
  rawResponse: Record<string, unknown>;
  isTerminal: boolean;
  settled: ValidatedSettledBreakdown | null;
  pgReservedTokens: number | null;
  pgReservedCostMicrousd: number | null;
  reservationId: string;
  provider: string;
  model: string;
  route: ModelEgressRoute;
}): void {
  const { rawResponse, isTerminal, settled, pgReservedTokens, pgReservedCostMicrousd, reservationId, provider, model, route } = params;
  const expectedReserved = {
    tokens: pgReservedTokens,
    cost_microusd: pgReservedCostMicrousd,
  };
  if (isTerminal && settled) {
    const err = validateTerminalAccountingFields(rawResponse, settled, expectedReserved);
    if (err) {
      throw new ServiceUnavailable(`Agents budget reconcile returned invalid terminal accounting: ${err}`, {
        retryable: false,
        details: {
          failClosed: true,
          reason: 'ledger_malformed_response',
          reservationId,
          provider,
          model,
          route,
        },
      });
    }
    return;
  }
  const reservedCheck = extractConsistentReservedAmounts(rawResponse);
  if (!reservedCheck.ok) {
    throw new ServiceUnavailable(`Agents budget reconcile returned invalid reserved amounts: ${reservedCheck.message}`, {
      retryable: false,
      details: { failClosed: true, reason: 'ledger_malformed_response', reservationId, provider, model, route },
    });
  }
  if (
    (pgReservedTokens !== null && reservedCheck.reserved.tokens !== null && reservedCheck.reserved.tokens !== pgReservedTokens)
    || (pgReservedCostMicrousd !== null && reservedCheck.reserved.cost_microusd !== null && reservedCheck.reserved.cost_microusd !== pgReservedCostMicrousd)
  ) {
    throw new ServiceUnavailable('Agents budget reconcile wire reserved amounts disagree with persisted PG reserved amounts', {
      retryable: false,
      details: { failClosed: true, reason: 'ledger_malformed_response', reservationId, provider, model, route },
    });
  }
}

function assertTerminalResponseMatchesPersistedHandle(params: {
  persisted: ModelEgressReconciliationHandle;
  reservationId: string;
  status: BudgetReservationStatus;
  outcome: BudgetReconcileOutcome;
  ledgerEntryId: string | null;
  inputTokens: number;
  outputTokens: number;
  costMicrousd: number;
  providerRequestId?: string | null;
}): void {
  const { persisted, reservationId, status, outcome, ledgerEntryId, inputTokens, outputTokens, costMicrousd, providerRequestId } = params;
  if (isIncompleteTerminalMirror(persisted)) {
    return;
  }
  const persistedIsTerminal = persisted.status === 'settled' || persisted.status === 'released';
  if (!persistedIsTerminal && persisted.ledgerEntryId === null) {
    return;
  }
  if (persisted.ledgerEntryId !== null && ledgerEntryId !== persisted.ledgerEntryId) {
    throw new Conflict(
      `Budget reconciliation ledger_entry_id mismatch: persisted '${persisted.ledgerEntryId}' differs from returned '${ledgerEntryId ?? 'null'}'`,
      {
        code: 'CONFLICT',
        retryable: false,
        details: {
          failClosed: true,
          reason: 'ledger_entry_id_mismatch',
          ledgerCode: 'RECONCILE_CONFLICT',
          reservationId,
          persistedLedgerEntryId: persisted.ledgerEntryId,
          returnedLedgerEntryId: ledgerEntryId,
        },
      },
    );
  }
  if (persistedIsTerminal) {
    if (
      status !== persisted.status
      || (persisted.outcome !== null && outcome !== persisted.outcome)
      || (persisted.actualInputTokens !== null && inputTokens !== persisted.actualInputTokens)
      || (persisted.actualOutputTokens !== null && outputTokens !== persisted.actualOutputTokens)
      || (persisted.actualCostMicrousd !== null && costMicrousd !== persisted.actualCostMicrousd)
      || (
        persisted.providerRequestIdBound
        && providerRequestId !== undefined
        && providerRequestId !== persisted.providerRequestId
      )
    ) {
      throw new Conflict('Budget reconciliation receipt conflicts with immutable persisted terminal PG record', {
        code: 'CONFLICT',
        retryable: false,
        details: {
          failClosed: true,
          reason: 'reconcile_facts_immutable',
          ledgerCode: 'RECONCILE_CONFLICT',
          reservationId,
          persistedStatus: persisted.status,
          returnedStatus: status,
          persistedOutcome: persisted.outcome,
          returnedOutcome: outcome,
        },
      });
    }
  }
}

function isCompleteTerminalHandle(handle: ModelEgressReconciliationHandle): boolean {
  return (handle.status === 'settled' || handle.status === 'released')
    && handle.reconcilePending === false
    && handle.outcome !== null
    && handle.outcome !== 'outcome_unknown'
    && handle.ledgerEntryId !== null
    && handle.actualInputTokens !== null
    && handle.actualOutputTokens !== null
    && handle.actualCostMicrousd !== null
    && handle.providerRequestIdBound === true;
}

function assertCompleteTerminalPersistedReadback(params: {
  persisted: ModelEgressReconciliationHandle | null;
  reservationId: string;
  status: BudgetReservationStatus;
  outcome: BudgetReconcileOutcome;
  ledgerEntryId: string | null;
  inputTokens: number;
  outputTokens: number;
  costMicrousd: number;
  providerRequestId: string | null;
  provider: string;
  model: string;
  route: ModelEgressRoute;
  cause?: unknown;
}): void {
  const {
    persisted,
    reservationId,
    status,
    outcome,
    ledgerEntryId,
    inputTokens,
    outputTokens,
    costMicrousd,
    providerRequestId,
    provider,
    model,
    route,
    cause,
  } = params;
  if (!persisted) {
    throw new ServiceUnavailable('ModelEgress failed to persist complete terminal reconciliation handle in PG', {
      retryable: false,
      cause,
      details: {
        failClosed: true,
        reason: 'pg_outbox_persist_failed',
        reservationId,
        provider,
        model,
        route,
      },
    });
  }
  const incompleteMirror = isIncompleteTerminalMirror(persisted);
  if (persisted.ledgerEntryId !== null && persisted.ledgerEntryId !== ledgerEntryId) {
    throw new Conflict(
      `Budget reconciliation ledger_entry_id mismatch: persisted '${persisted.ledgerEntryId}' differs from returned '${ledgerEntryId ?? 'null'}'`,
      {
        code: 'CONFLICT',
        retryable: false,
        details: {
          failClosed: true,
          reason: 'ledger_entry_id_mismatch',
          ledgerCode: 'RECONCILE_CONFLICT',
          reservationId,
          persistedLedgerEntryId: persisted.ledgerEntryId,
          returnedLedgerEntryId: ledgerEntryId,
        },
      },
    );
  }
  const persistedHasConcreteBinding = persisted.providerRequestIdBound
    && (!incompleteMirror || persisted.providerRequestId !== null);
  if (persistedHasConcreteBinding && persisted.providerRequestId !== providerRequestId) {
    throw new Conflict(
      `Budget reconciliation provider_request_id mismatch: persisted '${persisted.providerRequestId ?? 'null'}' differs from returned '${providerRequestId ?? 'null'}'`,
      {
        code: 'CONFLICT',
        retryable: false,
        details: {
          failClosed: true,
          reason: 'provider_request_id_mismatch',
          ledgerCode: 'RECONCILE_CONFLICT',
          reservationId,
          persistedProviderRequestId: persisted.providerRequestId,
          returnedProviderRequestId: providerRequestId,
        },
      },
    );
  }
  if (
    ((persisted.status === 'settled' || persisted.status === 'released') && !incompleteMirror && persisted.status !== status)
    || (persisted.outcome !== null && persisted.outcome !== 'outcome_unknown' && persisted.outcome !== outcome)
    || (persisted.actualInputTokens !== null && persisted.actualInputTokens !== inputTokens)
    || (persisted.actualOutputTokens !== null && persisted.actualOutputTokens !== outputTokens)
    || (persisted.actualCostMicrousd !== null && persisted.actualCostMicrousd !== costMicrousd)
  ) {
    throw new Conflict('Budget reconciliation receipt conflicts with persisted PG reconciliation facts', {
      code: 'CONFLICT',
      retryable: false,
      details: {
        failClosed: true,
        reason: 'reconcile_facts_immutable',
        ledgerCode: 'RECONCILE_CONFLICT',
        reservationId,
        persistedStatus: persisted.status,
        returnedStatus: status,
        persistedOutcome: persisted.outcome,
        returnedOutcome: outcome,
      },
    });
  }
  if (
    !isCompleteTerminalHandle(persisted)
    || persisted.status !== status
    || persisted.outcome !== outcome
    || persisted.ledgerEntryId !== ledgerEntryId
    || persisted.actualInputTokens !== inputTokens
    || persisted.actualOutputTokens !== outputTokens
    || persisted.actualCostMicrousd !== costMicrousd
    || persisted.providerRequestId !== providerRequestId
  ) {
    throw new ServiceUnavailable('ModelEgress failed to persist complete terminal reconciliation handle in PG', {
      retryable: false,
      cause,
      details: {
        failClosed: true,
        reason: 'pg_outbox_persist_failed',
        reservationId,
        persistedStatus: persisted.status,
        persistedPending: persisted.reconcilePending,
        persistedOutcome: persisted.outcome,
        persistedLedgerEntryId: persisted.ledgerEntryId,
        provider,
        model,
        route,
      },
    });
  }
}

function normalizeReconcileResponseStatus(response: BudgetReconcileResponse): BudgetReconcileResponse {
  if (response.outcome === 'outcome_unknown') {
    return response;
  }
  const normalizedStatus = terminalStatusForOutcome(response.outcome);
  if (response.status === normalizedStatus) {
    return response;
  }
  return {
    ...response,
    status: normalizedStatus,
  };
}

function extractValidatedReconcileSettled(response: BudgetReconcileResponse): ValidatedSettledBreakdown | null {
  const raw = response.settled;
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null;
  const rec = raw as Record<string, unknown>;
  if (
    typeof rec.input_tokens !== 'number' || !Number.isSafeInteger(rec.input_tokens) || rec.input_tokens < 0
    || typeof rec.output_tokens !== 'number' || !Number.isSafeInteger(rec.output_tokens) || rec.output_tokens < 0
    || typeof rec.actual_cost_microusd !== 'number' || !Number.isSafeInteger(rec.actual_cost_microusd) || rec.actual_cost_microusd < 0
  ) {
    return null;
  }
  return {
    input_tokens: rec.input_tokens,
    output_tokens: rec.output_tokens,
    total_tokens: rec.input_tokens + rec.output_tokens,
    actual_cost_microusd: rec.actual_cost_microusd,
  };
}

interface AuthoritativeTerminalFacts {
  outcome: TerminalBudgetReconcileOutcome;
  ledgerEntryId: string;
  inputTokens: number;
  outputTokens: number;
  costMicrousd: number;
  providerRequestId: string | null;
  errorCode: string | null;
  reservedTokens: number | null;
  reservedCostMicrousd: number | null;
}

function validateAuthoritativeTerminalFacts(input: {
  outcome: BudgetReconcileOutcome | null | undefined;
  ledgerEntryId: string | null | undefined;
  inputTokens: number | null | undefined;
  outputTokens: number | null | undefined;
  costMicrousd: number | null | undefined;
  providerRequestId: string | null | undefined;
  errorCode?: string | null;
  reservedTokens?: number | null;
  reservedCostMicrousd?: number | null;
}): AuthoritativeTerminalFacts | null {
  if (!input.outcome || input.outcome === 'outcome_unknown') return null;
  const cleanLedgerEntryId = typeof input.ledgerEntryId === 'string' ? input.ledgerEntryId.trim() : '';
  if (!cleanLedgerEntryId) return null;
  if (
    typeof input.inputTokens !== 'number' || !Number.isSafeInteger(input.inputTokens) || input.inputTokens < 0
    || typeof input.outputTokens !== 'number' || !Number.isSafeInteger(input.outputTokens) || input.outputTokens < 0
    || typeof input.costMicrousd !== 'number' || !Number.isSafeInteger(input.costMicrousd) || input.costMicrousd < 0
  ) {
    return null;
  }
  let cleanProviderRequestId: string | null;
  if (input.providerRequestId === null) {
    cleanProviderRequestId = null;
  } else if (typeof input.providerRequestId === 'string') {
    const trimmed = input.providerRequestId.trim();
    if (!trimmed || trimmed.length > 256) return null;
    cleanProviderRequestId = trimmed;
  } else {
    return null;
  }
  if (isExplicitUnbilledOutcome(input.outcome)) {
    if (input.inputTokens !== 0 || input.outputTokens !== 0 || input.costMicrousd !== 0) {
      return null;
    }
  } else if (
    (input.outcome === 'failed' || input.outcome === 'canceled')
    && input.inputTokens + input.outputTokens === 0
    && input.costMicrousd === 0
  ) {
    return null;
  }
  const cleanReservedTokens = typeof input.reservedTokens === 'number' && Number.isSafeInteger(input.reservedTokens) && input.reservedTokens >= 0
    ? input.reservedTokens
    : null;
  const cleanReservedCost = typeof input.reservedCostMicrousd === 'number' && Number.isSafeInteger(input.reservedCostMicrousd) && input.reservedCostMicrousd >= 0
    ? input.reservedCostMicrousd
    : null;
  return {
    outcome: input.outcome,
    ledgerEntryId: cleanLedgerEntryId,
    inputTokens: input.inputTokens,
    outputTokens: input.outputTokens,
    costMicrousd: input.costMicrousd,
    providerRequestId: cleanProviderRequestId,
    errorCode: input.outcome === 'succeeded' ? null : sanitizeNullableId(input.errorCode ?? null, 160),
    reservedTokens: cleanReservedTokens,
    reservedCostMicrousd: cleanReservedCost,
  };
}

function hasPersistedFinalFacts(handle: ModelEgressReconciliationHandle): boolean {
  if (handle.outcome && isBillableOutcome(handle.outcome)) {
    return handle.actualInputTokens !== null
      && handle.actualOutputTokens !== null
      && handle.actualCostMicrousd !== null;
  }
  return handle.outcome === 'failed_unbilled' || handle.outcome === 'unsent';
}

// Persist the scope in the durable fence key. Older outbox rows have no ontology column.
const scopedKeyRoot = 'foundry:scoped-compute:';
interface ComputeBudgetScope {
  owner: string;
  ontologyId: string;
  tenantId: string;
  prefix: string;
  ledger: AgentsBudgetLedgerClient;
}

function configuredComputeBudget(env: Record<string, string | undefined>): ComputeBudgetScope | undefined {
  const read = (name: string) => foundryEnv('COMPUTE_BUDGET_' + name, env);
  const fields = ['URL', 'TOKEN', 'TENANT_ID', 'SUBJECT', 'ALLOW_PRIVATE_HTTP',
    'ALLOWED_PRIVATE_HOSTS', 'ALLOWED_PRIVATE_CIDRS', 'LEASE_TTL_SECONDS', 'TIMEOUT_MS'];
  if (!['OWNER', 'ONTOLOGY', ...fields].some(key => read(key) !== undefined)) return;
  const owner = read('OWNER');
  const ontologyId = read('ONTOLOGY');
  const tenantId = normalizeOptionalUuid(read('TENANT_ID'));
  if (!owner || !/^[^\s\x00-\x1f]{1,200}$/u.test(owner) ||
      !ontologyId || !ontologyName.safeParse(ontologyId).success ||
      !tenantId || !read('TOKEN')?.trim() || !read('URL')?.trim()) {
    throw new InvalidInput('Incomplete or invalid compute budget scope');
  }
  const url = URL.parse(read('URL')!);
  if (!url || !['https:', 'http:'].includes(url.protocol) || url.username || url.password || url.search || url.hash ||
      url.pathname.startsWith('//') || (url.protocol === 'http:' && read('ALLOW_PRIVATE_HTTP') !== 'true')) {
    throw new InvalidInput('Invalid compute budget URL');
  }
  for (const name of ['LEASE_TTL_SECONDS', 'TIMEOUT_MS']) {
    const value = read(name);
    if (value !== undefined && (!Number.isSafeInteger(Number(value)) || Number(value) <= 0)) {
      throw new InvalidInput('Invalid compute budget interval');
    }
  }
  // Project only this binding. The global ledger must never inherit its bearer or tenant.
  const scopedEnv = Object.fromEntries(fields.map(k => ['FOUNDRY_AGENTS_BUDGET_' + k, read(k)]));
  const ledger = configuredAgentsBudgetLedger(scopedEnv);
  if (!ledger) throw new InvalidInput('Invalid compute budget ledger');
  return { owner, ontologyId, tenantId, ledger,
    prefix: scopedKeyRoot + digest({ owner, ontologyId, tenantId }) + ':' };
}

export interface ModelEgressGatewayOptions {
  db?: Database;
  resilience?: ProviderResilience;
  aiBudgetGate?: AiBudgetGate;
  aiBudgetGateConfig?: AiBudgetGateInput;
  ledger?: AgentsBudgetLedgerClient;
  /**
   * Explicit fail-closed enforcement flag.
   * Defaults to active whenever a ledger client/URL is configured, `FOUNDRY_AGENTS_BUDGET_ENFORCE=true`,
   * or `NODE_ENV=production` (unless `FOUNDRY_AGENTS_BUDGET_ENFORCE=false`).
   */
  enforceLedger?: boolean;
  defaultLeaseTtlSeconds?: number;
  defaultTenantId?: string;
  reconcileTimeoutMs?: number;
  env?: Record<string, string | undefined>;
}

export function estimateTokensFromText(text: string): number {
  const bytes = Buffer.byteLength(text, 'utf8');
  return Math.max(1, Math.ceil(bytes / 4));
}

export function estimateTokensFromUnknown(value: unknown): number {
  if (typeof value === 'string') return estimateTokensFromText(value);
  try {
    return estimateTokensFromText(JSON.stringify(value ?? ''));
  } catch {
    return 64;
  }
}

export function estimateCostMicrousd(inputTokens: number, outputTokens: number): number {
  const safeIn = Math.max(0, Math.trunc(Number.isFinite(inputTokens) ? inputTokens : 0));
  const safeOut = Math.max(0, Math.trunc(Number.isFinite(outputTokens) ? outputTokens : 0));
  return safeIn + safeOut * 3;
}

function sanitizeEstimate(estimate?: Partial<BudgetReservationEstimate>): BudgetReservationEstimate {
  const input_tokens = Math.max(0, Math.trunc(estimate?.input_tokens ?? 0));
  const max_output_tokens = Math.max(0, Math.trunc(estimate?.max_output_tokens ?? 0));
  const estimated_cost_microusd = estimate?.estimated_cost_microusd !== undefined
    ? Math.max(0, Math.trunc(estimate.estimated_cost_microusd))
    : estimateCostMicrousd(input_tokens, max_output_tokens);
  return { input_tokens, max_output_tokens, estimated_cost_microusd };
}

function sanitizeNullableId(value?: string | null, maxLen = 160): string | null {
  if (!value) return null;
  const trimmed = value.trim();
  if (!trimmed) return null;
  return trimmed.length > maxLen ? trimmed.slice(0, maxLen) : trimmed;
}

const CONFIRMED_UNBILLED_HTTP_STATUSES = new Set([400, 401, 403, 404, 405, 413, 415, 422, 429]);
const PRE_CONNECT_ERROR_CODES = new Set([
  'ECONNREFUSED',
  'ENOTFOUND',
  'EAI_AGAIN',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'EADDRNOTAVAIL',
]);
const POST_CONNECT_ERROR_CODES = new Set([
  'ECONNRESET',
  'EPIPE',
  'ETIMEDOUT',
  'UND_ERR_SOCKET',
  'UND_ERR_BODY_TIMEOUT',
  'UND_ERR_HEADERS_TIMEOUT',
  'UND_ERR_ABORTED',
  'ERR_STREAM_PREMATURE_CLOSE',
  'ABORT_ERR',
]);

export function isConfirmedPreExecutionUnbilledHttpStatus(status?: number): boolean {
  return typeof status === 'number' && CONFIRMED_UNBILLED_HTTP_STATUSES.has(status);
}

export function extractErrorHttpStatus(error: unknown): number | undefined {
  let cur: unknown = error;
  for (let depth = 0; depth < 4 && cur && typeof cur === 'object'; depth++) {
    const rec = cur as { status?: unknown; statusCode?: unknown; cause?: unknown };
    if (typeof rec.status === 'number' && rec.status >= 100 && rec.status <= 599) return rec.status;
    if (typeof rec.statusCode === 'number' && rec.statusCode >= 100 && rec.statusCode <= 599) return rec.statusCode;
    cur = rec.cause;
  }
  return undefined;
}

export function isProvablyPreConnectError(error: unknown): boolean {
  let sawPreConnect = false;
  let cur: unknown = error;
  for (let depth = 0; depth < 5 && cur && typeof cur === 'object'; depth++) {
    const rec = cur as { code?: unknown; cause?: unknown; requestSent?: unknown };
    if (rec.requestSent === true) return false;
    if (rec.requestSent === false) sawPreConnect = true;
    if (typeof rec.code === 'string') {
      const code = rec.code.toUpperCase();
      if (POST_CONNECT_ERROR_CODES.has(code)) return false;
      if (PRE_CONNECT_ERROR_CODES.has(code)) sawPreConnect = true;
    }
    cur = rec.cause;
  }
  return sawPreConnect;
}

/**
 * Classifies a failed model call strictly per the conservative hold contract:
 *  - `unsent`: ONLY when provably never transmitted across the outbound send boundary;
 *  - `failed_unbilled`: ONLY when the provider explicitly returned a non-billing pre-execution
 *    HTTP rejection (400/401/403/404/405/413/415/422/429) with zero usage and zero emitted chunks;
 *  - `outcome_unknown`: ALL post-send ambiguities (socket disconnect, mid-stream abort, read timeout,
 *    HTTP 5xx, process interruption, unknown failure after dispatch) — retains 100% hold!
 */
export function classifyModelFailureOutcome(
  error: unknown,
  dispatched: boolean,
  options?: ModelEgressFailOptions,
): 'unsent' | 'failed_unbilled' | 'outcome_unknown' {
  if (!dispatched) {
    return 'unsent';
  }
  const hasChunks = options?.chunksEmitted === true;
  const hasUsage = (options?.reportedUsageTokens ?? 0) > 0;
  const httpStatus = options?.httpStatus ?? extractErrorHttpStatus(error);
  // Once POST /dispatch has crossed, `unsent` is forbidden (`409` on Agents ledger);
  // provably pre-connect errors (`ECONNREFUSED` / `ENOTFOUND` with 0 bytes sent) or confirmed
  // pre-execution non-billing HTTP rejections (400/401/403/404/405/413/415/422/429) settle as `failed_unbilled`.
  if (
    !hasChunks
    && !hasUsage
    && (
      (httpStatus === undefined && (options?.requestSent === false || isProvablyPreConnectError(error)))
      || options?.explicitOutcome === 'failed_unbilled'
      || isConfirmedPreExecutionUnbilledHttpStatus(httpStatus)
    )
  ) {
    return 'failed_unbilled';
  }
  return 'outcome_unknown';
}

function isProvablyPreDispatchError(error: unknown): boolean {
  if (error instanceof StructuredError) {
    return error.details?.preConnect === true || error.details?.preDispatchRejected === true;
  }
  return false;
}

function isPgUniqueViolation(error: unknown): boolean {
  return Boolean(error && typeof error === 'object' && (error as { code?: unknown }).code === '23505');
}

function toNullableNonNegInt(val: unknown): number | null {
  if (val === null || val === undefined) return null;
  const n = Number(val);
  return Number.isFinite(n) && n >= 0 ? Math.trunc(n) : null;
}

function mapOutboxRow(row: Record<string, unknown>): ModelEgressReconciliationHandle {
  const toIso = (val: unknown): string =>
    val instanceof Date ? val.toISOString() : String(val ?? new Date().toISOString());
  return {
    reservationId: String(row.reservation_id),
    idempotencyKey: String(row.idempotency_key),
    owner: String(row.owner),
    tenantId: String(row.tenant_id ?? ''),
    route: modelEgressRouteSchema.parse(row.route),
    provider: String(row.provider),
    model: String(row.model),
    status: String(row.status) as BudgetReservationStatus,
    outcome: row.outcome ? (String(row.outcome) as BudgetReconcileOutcome) : null,
    reconcilePending: Boolean(row.reconcile_pending),
    actualInputTokens: toNullableNonNegInt(row.actual_input_tokens),
    actualOutputTokens: toNullableNonNegInt(row.actual_output_tokens),
    actualCostMicrousd: toNullableNonNegInt(row.actual_cost_microusd),
    reservedTokens: toNullableNonNegInt(row.reserved_tokens),
    reservedCostMicrousd: toNullableNonNegInt(row.reserved_cost_microusd),
    ledgerEntryId: row.ledger_entry_id ? String(row.ledger_entry_id) : null,
    providerRequestId: row.provider_request_id ? String(row.provider_request_id) : null,
    providerRequestIdBound: Boolean(row.provider_request_id_bound) || row.provider_request_id !== null,
    errorCode: row.error_code ? String(row.error_code) : null,
    expiresAt: row.expires_at ? toIso(row.expires_at) : null,
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
  };
}

function isDeterministicLedgerRejection(error: unknown): boolean {
  if (error instanceof Conflict) {
    const details = error.details as { ledgerStatus?: unknown; ledgerCode?: unknown } | undefined;
    return details?.ledgerStatus === 409
      || details?.ledgerCode === 'RECONCILE_CONFLICT'
      || details?.ledgerCode === 'IDEMPOTENCY_CONFLICT';
  }
  if (error instanceof ServiceUnavailable) {
    const details = error.details as { ledgerStatus?: unknown; reason?: unknown } | undefined;
    if (details?.reason === 'ledger_malformed_response') return false;
    const status = details?.ledgerStatus;
    return status === 400 || status === 403 || status === 422;
  }
  return false;
}

function deriveErrorCode(error: unknown, explicit?: string | null): string | null {
  if (explicit && explicit.trim()) return explicit.trim().slice(0, 160);
  if (error && typeof error === 'object') {
    const rec = error as { code?: unknown; name?: unknown; status?: unknown; statusCode?: unknown };
    if (typeof rec.code === 'string' && rec.code.trim()) return rec.code.trim().slice(0, 160);
    if (typeof rec.status === 'number') return `http_${rec.status}`;
    if (typeof rec.statusCode === 'number') return `http_${rec.statusCode}`;
    if (typeof rec.name === 'string' && rec.name.trim()) return rec.name.trim().slice(0, 160);
  }
  return 'provider_error';
}

/**
 * Unified fail-closed outbound Model Egress boundary for all Foundry LLM/model calls:
 *   1. Local `AiBudgetGate` / `ProviderResilience` protection check (429 `RATE_LIMITED` if tripped);
 *   2. Synchronous `reserve` against MDN-Agents unified budget ledger (`POST /v1/budgets/reservations`);
 *   3. Synchronous pre-send dispatch fence (`POST /v1/budgets/reservations/{reservation_id}/dispatch`)
 *      immediately before initiating the outbound provider HTTP request (fail-closed -> `unsent`);
 *   4. Provider HTTP execution ONLY upon `2xx` reservation + dispatch approval (zero auto-retry post-send);
 *   5. Mandatory conservative `reconcile`:
 *      - `succeeded` with actual tokens/microusd on confirmed response;
 *      - `unsent` (0) ONLY when provably never sent across the network boundary;
 *      - `failed_unbilled` (0) ONLY on explicit pre-execution non-billing rejection with zero usage;
 *      - `outcome_unknown` on ANY post-send ambiguity (disconnect, mid-stream abort, timeout, 5xx,
 *        reconcile timeout) keeping 100% hold (`held_unknown` / `expired_held_unknown`) until late settlement.
 */
export class ModelEgressGateway {
  readonly aiBudgetGate: AiBudgetGate;
  private readonly db?: Database;
  private readonly explicitLedger?: AgentsBudgetLedgerClient;
  private readonly computeBudget?: ComputeBudgetScope;
  private readonly explicitEnforceLedger?: boolean;
  private readonly defaultLeaseTtlSeconds: number;
  private readonly defaultTenantId?: string;
  private readonly reconcileTimeoutMs: number;
  private readonly envSource?: Record<string, string | undefined>;
  private cachedEnvLedgerKey?: string;
  private cachedEnvLedger?: AgentsBudgetLedgerClient;
  private outboxEnsured = false;

  constructor(options: ModelEgressGatewayOptions = {}) {
    this.db = options.db;
    this.envSource = options.env;
    this.explicitLedger = options.ledger;
    this.computeBudget = configuredComputeBudget(options.env ?? process.env);
    if (this.computeBudget && (options.ledger || foundryEnv('AGENTS_BUDGET_URL', options.env)?.trim())) {
      throw new InvalidInput('Configure either a scoped compute ledger or a global ledger');
    }
    this.explicitEnforceLedger = options.enforceLedger;
    this.defaultLeaseTtlSeconds = Math.max(1, Math.trunc(options.defaultLeaseTtlSeconds ?? options.ledger?.leaseTtlSeconds ?? 300));
    this.defaultTenantId = normalizeOptionalUuid(options.defaultTenantId) ?? options.ledger?.tenantId;
    this.reconcileTimeoutMs = Math.max(50, Math.trunc(options.reconcileTimeoutMs ?? 8_000));
    this.aiBudgetGate = options.aiBudgetGate ?? new AiBudgetGate(
      options.aiBudgetGateConfig ?? configuredAiBudgetGateConfig(foundryEnv('AI_BUDGET_GATE', options.env)),
      {
        db: options.db,
        resilience: options.resilience,
      },
    );
  }

  private async ensureOutboxStrict(): Promise<boolean> {
    if (!this.db) return false;
    if (this.outboxEnsured) return true;
    await ensureReconciliationsOutboxTable(this.db);
    this.outboxEnsured = true;
    return true;
  }

  private async upsertOutboxHandle(
    params: {
      reservationId: string;
      idempotencyKey: string;
      owner: string;
      tenantId: string;
      route: ModelEgressRoute;
      provider: string;
      model: string;
      status: BudgetReservationStatus;
      outcome?: BudgetReconcileOutcome | null;
      reconcilePending?: boolean;
      actualInputTokens?: number | null;
      actualOutputTokens?: number | null;
      actualCostMicrousd?: number | null;
      reservedTokens?: number | null;
      reservedCostMicrousd?: number | null;
      ledgerEntryId?: string | null;
      providerRequestId?: string | null;
      providerRequestIdBound?: boolean;
      clearClaimToken?: boolean;
      expectedBinding?: {
        providerRequestId: string | null;
        providerRequestIdBound: boolean;
        claimToken: string | null;
      };
      errorCode?: string | null;
      expiresAt?: string | null;
    },
    strict = false,
  ): Promise<{ updated: boolean }> {
    if (!this.db) return { updated: false };
    const run = async (): Promise<{ updated: boolean }> => {
      await this.ensureOutboxStrict();
      const isTerminalWrite = params.status === 'settled' || params.status === 'released';
      const hasConcreteTerminalFacts = isTerminalWrite && params.outcome != null && params.ledgerEntryId != null;
      const providerRequestIdBound = params.providerRequestIdBound === true
        || (params.providerRequestId != null && params.providerRequestId !== '')
        || hasConcreteTerminalFacts
        || (params.outcome != null && params.outcome !== 'outcome_unknown');
      const clearClaimToken = params.clearClaimToken === true
        || isTerminalWrite;
      const safeLedgerEntryId = isTerminalWrite ? (params.ledgerEntryId ?? null) : null;
      const canHydrateIncompleteMirror = isTerminalWrite && params.outcome != null && safeLedgerEntryId !== null;
      const enforceTerminalFactCas = hasConcreteTerminalFacts;
      const enforceExpectedBinding = params.expectedBinding !== undefined;
      const expectedClaimToken = params.expectedBinding?.claimToken ?? null;
      const expectedBound = params.expectedBinding?.providerRequestIdBound ?? false;
      const expectedProviderRequestId = params.expectedBinding?.providerRequestId ?? null;
      const tbl = `${this.db!.schema}.model_egress_reconciliations`;
      const result = await this.db!.query(
        `INSERT INTO ${tbl}
           (reservation_id, idempotency_key, owner, tenant_id, route, provider, model, status, outcome,
            reconcile_pending, actual_input_tokens, actual_output_tokens, actual_cost_microusd,
            reserved_tokens, reserved_cost_microusd,
            ledger_entry_id, provider_request_id, provider_request_id_bound, provider_request_id_claim_token,
            error_code, expires_at, created_at, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $24, $25, $14, $15, $16, NULL, $17, $18, clock_timestamp(), clock_timestamp())
         ON CONFLICT (reservation_id) DO UPDATE SET
           status = EXCLUDED.status,
           outcome = CASE
             WHEN ${tbl}.outcome IN ('succeeded', 'failed', 'canceled', 'failed_unbilled', 'unsent')
               THEN ${tbl}.outcome
             ELSE COALESCE(EXCLUDED.outcome, ${tbl}.outcome)
           END,
           reconcile_pending = EXCLUDED.reconcile_pending,
           actual_input_tokens = COALESCE(${tbl}.actual_input_tokens, EXCLUDED.actual_input_tokens),
           actual_output_tokens = COALESCE(${tbl}.actual_output_tokens, EXCLUDED.actual_output_tokens),
           actual_cost_microusd = COALESCE(${tbl}.actual_cost_microusd, EXCLUDED.actual_cost_microusd),
           reserved_tokens = COALESCE(${tbl}.reserved_tokens, EXCLUDED.reserved_tokens),
           reserved_cost_microusd = COALESCE(${tbl}.reserved_cost_microusd, EXCLUDED.reserved_cost_microusd),
           ledger_entry_id = CASE
             WHEN EXCLUDED.status IN ('settled', 'released')
               THEN COALESCE(${tbl}.ledger_entry_id, EXCLUDED.ledger_entry_id)
             ELSE ${tbl}.ledger_entry_id
           END,
           provider_request_id = CASE
             WHEN EXCLUDED.status NOT IN ('settled', 'released') THEN
               CASE
                 WHEN ${tbl}.provider_request_id_bound
                   THEN ${tbl}.provider_request_id
                 ELSE COALESCE(${tbl}.provider_request_id, EXCLUDED.provider_request_id)
               END
             WHEN $26::boolean
                  AND ${tbl}.status IN ('settled', 'released')
                  AND ${tbl}.provider_request_id IS NULL
                  AND ${tbl}.outcome IS NULL
                  AND ${tbl}.ledger_entry_id IS NULL
                  AND ${tbl}.actual_input_tokens IS NULL
                  AND ${tbl}.actual_output_tokens IS NULL
                  AND ${tbl}.actual_cost_microusd IS NULL
               THEN EXCLUDED.provider_request_id
             WHEN ${tbl}.provider_request_id_bound
                  AND ${tbl}.provider_request_id_claim_token IS NULL
               THEN ${tbl}.provider_request_id
             ELSE EXCLUDED.provider_request_id
           END,
           provider_request_id_bound = (
             ${tbl}.provider_request_id_bound
             OR EXCLUDED.provider_request_id_bound
           ),
           provider_request_id_claim_token = CASE
             WHEN EXCLUDED.status IN ('settled', 'released') THEN NULL
             WHEN $19::boolean AND (
               NOT $20::boolean
               OR ${tbl}.provider_request_id_claim_token IS NOT DISTINCT FROM $21::text
             ) THEN NULL
             ELSE ${tbl}.provider_request_id_claim_token
           END,
           error_code = CASE
             WHEN EXCLUDED.status IN ('settled', 'released') THEN EXCLUDED.error_code
             ELSE COALESCE(${tbl}.error_code, EXCLUDED.error_code)
           END,
           expires_at = COALESCE(${tbl}.expires_at, EXCLUDED.expires_at),
           updated_at = clock_timestamp()
         WHERE (
             ${tbl}.status NOT IN ('settled', 'released')
             OR (
               $26::boolean
               AND (
                 (
                   ${tbl}.outcome IS NULL
                   AND ${tbl}.ledger_entry_id IS NULL
                   AND ${tbl}.actual_input_tokens IS NULL
                   AND ${tbl}.actual_output_tokens IS NULL
                   AND ${tbl}.actual_cost_microusd IS NULL
                 )
                 OR (
                   ${tbl}.reconcile_pending = true
                   AND (
                     ${tbl}.outcome IS NULL
                     OR ${tbl}.ledger_entry_id IS NULL
                     OR ${tbl}.actual_input_tokens IS NULL
                     OR ${tbl}.actual_output_tokens IS NULL
                     OR ${tbl}.actual_cost_microusd IS NULL
                   )
                 )
               )
             )
           )
           AND (
             NOT $20::boolean
             OR (
               ${tbl}.provider_request_id_bound IS NOT DISTINCT FROM $22::boolean
               AND ${tbl}.provider_request_id IS NOT DISTINCT FROM $23::text
               AND (
                 ${tbl}.provider_request_id_claim_token IS NOT DISTINCT FROM $21::text
                 OR (
                   $27::boolean
                   AND $22::boolean
                   AND ${tbl}.provider_request_id_claim_token IS NULL
                 )
               )
             )
           )
           AND (
             NOT $27::boolean
             OR (
               (${tbl}.outcome IS NULL OR ${tbl}.outcome = 'outcome_unknown' OR ${tbl}.outcome = EXCLUDED.outcome)
               AND (${tbl}.actual_input_tokens IS NULL OR ${tbl}.actual_input_tokens = EXCLUDED.actual_input_tokens)
               AND (${tbl}.actual_output_tokens IS NULL OR ${tbl}.actual_output_tokens = EXCLUDED.actual_output_tokens)
               AND (${tbl}.actual_cost_microusd IS NULL OR ${tbl}.actual_cost_microusd = EXCLUDED.actual_cost_microusd)
               AND (${tbl}.ledger_entry_id IS NULL OR ${tbl}.ledger_entry_id = EXCLUDED.ledger_entry_id)
               AND (
                 ${tbl}.provider_request_id_bound = false
                 OR ${tbl}.provider_request_id_claim_token IS NOT NULL
                 OR (
                   $26::boolean
                   AND ${tbl}.status IN ('settled', 'released')
                   AND ${tbl}.provider_request_id IS NULL
                   AND ${tbl}.outcome IS NULL
                   AND ${tbl}.ledger_entry_id IS NULL
                   AND ${tbl}.actual_input_tokens IS NULL
                   AND ${tbl}.actual_output_tokens IS NULL
                   AND ${tbl}.actual_cost_microusd IS NULL
                 )
                 OR ${tbl}.provider_request_id IS NOT DISTINCT FROM EXCLUDED.provider_request_id
               )
             )
           )`,
        [
          params.reservationId,
          params.idempotencyKey,
          params.owner,
          params.tenantId,
          params.route,
          params.provider,
          params.model,
          params.status,
          params.outcome ?? null,
          params.reconcilePending === true,
          params.actualInputTokens ?? null,
          params.actualOutputTokens ?? null,
          params.actualCostMicrousd ?? null,
          safeLedgerEntryId,
          params.providerRequestId ?? null,
          providerRequestIdBound,
          params.errorCode ?? null,
          params.expiresAt ?? null,
          clearClaimToken,
          enforceExpectedBinding,
          expectedClaimToken,
          expectedBound,
          expectedProviderRequestId,
          params.reservedTokens ?? null,
          params.reservedCostMicrousd ?? null,
          canHydrateIncompleteMirror,
          enforceTerminalFactCas,
        ],
      );
      return { updated: (result.rowCount ?? 0) > 0 };
    };
    if (strict) {
      return await run();
    }
    return await run().catch(() => ({ updated: false }));
  }

  /**
   * Atomically heals a non-terminal outbox row directly to validated authoritative terminal truth
   * read back from `GET /v1/budgets/reservations/{id}` or `GET /v1/budgets/ledger` (clearing any
   * unconfirmed tentative claim token and persisting exact validated usage & normalized terminal status).
   */
  private async healOutboxFromAuthoritativeTerminalFacts(params: {
    existing: ModelEgressReconciliationHandle;
    facts: AuthoritativeTerminalFacts;
  }): Promise<ModelEgressReconciliationHandle | null> {
    if (!this.db) return null;
    await this.ensureOutboxStrict();
    const { existing, facts } = params;
    const authoritativeStatus = terminalStatusForOutcome(facts.outcome);
    await this.db.query(
      `UPDATE ${this.db.schema}.model_egress_reconciliations
          SET status = $4,
              outcome = $5,
              reconcile_pending = false,
              actual_input_tokens = $6,
              actual_output_tokens = $7,
              actual_cost_microusd = $8,
              ledger_entry_id = $9,
              provider_request_id = $10,
              provider_request_id_bound = true,
              provider_request_id_claim_token = NULL,
              error_code = $11,
              reserved_tokens = COALESCE(reserved_tokens, $12),
              reserved_cost_microusd = COALESCE(reserved_cost_microusd, $13),
              updated_at = clock_timestamp()
        WHERE owner = $1
          AND tenant_id = $2
          AND reservation_id = $3
          AND (
            status NOT IN ('settled', 'released')
            OR (
              outcome IS NULL
              AND ledger_entry_id IS NULL
              AND actual_input_tokens IS NULL
              AND actual_output_tokens IS NULL
              AND actual_cost_microusd IS NULL
            )
          )
          AND (outcome IS NULL OR outcome = 'outcome_unknown' OR outcome = $5)
          AND (actual_input_tokens IS NULL OR actual_input_tokens = $6)
          AND (actual_output_tokens IS NULL OR actual_output_tokens = $7)
          AND (actual_cost_microusd IS NULL OR actual_cost_microusd = $8)
          AND (ledger_entry_id IS NULL OR ledger_entry_id = $9)`,
      [
        existing.owner,
        existing.tenantId,
        existing.reservationId,
        authoritativeStatus,
        facts.outcome,
        facts.inputTokens,
        facts.outputTokens,
        facts.costMicrousd,
        facts.ledgerEntryId,
        facts.providerRequestId,
        facts.errorCode,
        facts.reservedTokens,
        facts.reservedCostMicrousd,
      ],
    );
    return await this.loadReconciliationHandle(existing.reservationId, {
      owner: existing.owner,
      tenantId: existing.tenantId,
    });
  }

  /**
   * Atomically syncs a non-terminal outbox row to a server-confirmed non-terminal reservation binding
   * (`provider_request_id_bound === true` from `GET /v1/budgets/reservations/{id}`), preserving the
   * confirmed `provider_request_id`, clearing any stale tentative claim token, and keeping `reconcile_pending = true`.
   */
  private async syncOutboxFromAuthoritativeNonTerminalReservation(params: {
    existing: ModelEgressReconciliationHandle;
    reservation: BudgetReservationAuthoritativeReadback;
  }): Promise<ModelEgressReconciliationHandle | null> {
    if (!this.db) return null;
    await this.ensureOutboxStrict();
    const { existing, reservation } = params;
    const confirmedProviderRequestId = sanitizeNullableId(reservation.provider_request_id, 256);
    await this.db.query(
      `UPDATE ${this.db.schema}.model_egress_reconciliations
          SET status = $4,
              outcome = CASE
                WHEN outcome IS NULL AND $4 IN ('held_unknown', 'expired_held_unknown') THEN 'outcome_unknown'
                ELSE outcome
              END,
              reconcile_pending = true,
              provider_request_id = $5,
              provider_request_id_bound = true,
              provider_request_id_claim_token = NULL,
              reserved_tokens = COALESCE(reserved_tokens, $6),
              reserved_cost_microusd = COALESCE(reserved_cost_microusd, $7),
              updated_at = clock_timestamp()
        WHERE owner = $1
          AND tenant_id = $2
          AND reservation_id = $3
          AND status NOT IN ('settled', 'released')`,
      [
        existing.owner,
        existing.tenantId,
        existing.reservationId,
        reservation.status,
        confirmedProviderRequestId,
        reservation.reserved_tokens,
        reservation.reserved_cost_microusd,
      ],
    );
    return await this.loadReconciliationHandle(existing.reservationId, {
      owner: existing.owner,
      tenantId: existing.tenantId,
    });
  }

  /**
   * Fallback metadata-only update used when persisting `actual_*` columns fails after outbound send:
   * NEVER writes `actual_*`, NEVER marks terminal `settled`/`released`, NEVER writes `ledger_entry_id`,
   * and ALWAYS keeps `reconcile_pending = true` so subsequent replay can repair all missing columns.
   */
  private async fallbackUpdateOutboxMetadataOnly(params: {
    reservationId: string;
    owner: string;
    tenantId: string;
    status: BudgetReservationStatus;
    outcome: BudgetReconcileOutcome;
    reconcilePending: boolean;
    ledgerEntryId?: string | null;
    providerRequestId?: string | null;
    errorCode?: string | null;
  }): Promise<{ updated: boolean }> {
    if (!this.db) return { updated: false };
    const safeStatus: BudgetReservationStatus =
      params.status === 'reserved'
        || params.status === 'dispatching'
        || params.status === 'dispatched'
        || params.status === 'held_unknown'
        || params.status === 'expired_held_unknown'
        ? params.status
        : 'dispatched';
    const result = await this.db.query(
      `UPDATE ${this.db.schema}.model_egress_reconciliations
          SET status = $4,
              outcome = CASE
                WHEN outcome IN ('succeeded', 'failed', 'canceled', 'failed_unbilled', 'unsent') THEN outcome
                ELSE 'outcome_unknown'
              END,
              reconcile_pending = true,
              provider_request_id = CASE
                WHEN provider_request_id_bound THEN provider_request_id
                ELSE COALESCE(provider_request_id, $5)
              END,
              provider_request_id_bound = (
                provider_request_id_bound
                OR ($5 IS NOT NULL)
              ),
              error_code = COALESCE(error_code, $6),
              updated_at = clock_timestamp()
        WHERE reservation_id = $1 AND owner = $2 AND tenant_id = $3
          AND status NOT IN ('settled', 'released')`,
      [
        params.reservationId,
        params.owner,
        params.tenantId,
        safeStatus,
        params.providerRequestId ?? null,
        params.errorCode ?? 'pg_actuals_persist_failed',
      ],
    ).catch(() => ({ rowCount: 0 }));
    return { updated: (result.rowCount ?? 0) > 0 };
  }

  private async getBindingSnapshot(params: {
    owner: string;
    tenantId: string;
    reservationId: string;
  }): Promise<{
    providerRequestId: string | null;
    providerRequestIdBound: boolean;
    claimToken: string | null;
  } | null> {
    if (!this.db) return null;
    await this.ensureOutboxStrict();
    const res = await this.db.query<{
      provider_request_id: string | null;
      provider_request_id_bound: boolean;
      provider_request_id_claim_token: string | null;
    }>(
      `SELECT provider_request_id, provider_request_id_bound, provider_request_id_claim_token
         FROM ${this.db.schema}.model_egress_reconciliations
        WHERE owner = $1 AND tenant_id = $2 AND reservation_id = $3`,
      [params.owner, params.tenantId, params.reservationId],
    );
    const row = res.rows[0];
    if (!row) return null;
    return {
      providerRequestId: row.provider_request_id ?? null,
      providerRequestIdBound: Boolean(row.provider_request_id_bound) || row.provider_request_id !== null,
      claimToken: row.provider_request_id_claim_token ?? null,
    };
  }

  private async lookupAuthoritativeTerminalFacts(params: {
    ledger: AgentsBudgetLedgerClient;
    tenantId: string;
    reservationId: string;
    provider: string;
    model: string;
    route: ModelEgressRoute;
    pgReservedTokens: number | null;
    pgReservedCostMicrousd: number | null;
  }): Promise<AuthoritativeTerminalFacts | null> {
    const {
      ledger,
      tenantId,
      reservationId,
      provider,
      model,
      route,
      pgReservedTokens,
      pgReservedCostMicrousd,
    } = params;
    const verifyRes = await ledger.getReservationById(
      tenantId,
      reservationId,
      { provider, model, route },
      AbortSignal.timeout(Math.min(this.reconcileTimeoutMs, 4_000)),
    );
    if (verifyRes.status === 'found') {
      const snap = verifyRes.reservation;
      if (
        snap.reservation_id === reservationId
        && snap.tenant_id === tenantId
        && (snap.status === 'settled' || snap.status === 'released')
      ) {
        const snapFacts = validateAuthoritativeTerminalFacts({
          outcome: snap.settled_outcome,
          ledgerEntryId: snap.ledger_entry_id,
          inputTokens: snap.actual_input_tokens,
          outputTokens: snap.actual_output_tokens,
          costMicrousd: snap.actual_cost_microusd,
          providerRequestId: snap.provider_request_id,
          errorCode: snap.error_code,
          reservedTokens: snap.reserved_tokens,
          reservedCostMicrousd: snap.reserved_cost_microusd,
        });
        if (snapFacts) {
          const effResTokens = pgReservedTokens ?? snapFacts.reservedTokens;
          const effResCost = pgReservedCostMicrousd ?? snapFacts.reservedCostMicrousd;
          const snapTotal = snapFacts.inputTokens + snapFacts.outputTokens;
          const reservedMismatch =
            (pgReservedTokens !== null && snapFacts.reservedTokens !== null && snapFacts.reservedTokens !== pgReservedTokens)
            || (pgReservedCostMicrousd !== null && snapFacts.reservedCostMicrousd !== null && snapFacts.reservedCostMicrousd !== pgReservedCostMicrousd);
          const releasedMismatch =
            (effResTokens !== null && snap.released_tokens !== undefined && snap.released_tokens !== null && snap.released_tokens !== Math.max(0, effResTokens - snapTotal))
            || (effResCost !== null && snap.released_cost_microusd !== undefined && snap.released_cost_microusd !== null && snap.released_cost_microusd !== Math.max(0, effResCost - snapFacts.costMicrousd));
          if (!reservedMismatch && !releasedMismatch) {
            return snapFacts;
          }
        }
      }
      return null;
    }
    if (
      verifyRes.status === 'lookup_failed'
      && (verifyRes.statusCode === 404 || verifyRes.statusCode === 405 || verifyRes.statusCode === 501)
    ) {
      const verifyLedger = await ledger.findLedgerEntryByReservation(
        reservationId,
        {
          provider,
          model,
          route,
          tenantId,
          expectedReserved: { tokens: pgReservedTokens, cost_microusd: pgReservedCostMicrousd },
        },
        AbortSignal.timeout(Math.min(this.reconcileTimeoutMs, 4_000)),
      );
      if (verifyLedger.status === 'found') {
        const ent = verifyLedger.entry;
        const entAcctErr = validateTerminalAccountingFields(
          ent as Record<string, unknown>,
          {
            input_tokens: ent.settled.input_tokens,
            output_tokens: ent.settled.output_tokens,
            total_tokens: ent.settled.input_tokens + ent.settled.output_tokens,
            actual_cost_microusd: ent.settled.actual_cost_microusd,
          },
          { tokens: pgReservedTokens, cost_microusd: pgReservedCostMicrousd },
        );
        if (ent.reservation_id === reservationId && ent.tenant_id === tenantId && !entAcctErr) {
          return validateAuthoritativeTerminalFacts({
            outcome: ent.outcome,
            ledgerEntryId: ent.ledger_entry_id,
            inputTokens: ent.settled.input_tokens,
            outputTokens: ent.settled.output_tokens,
            costMicrousd: ent.settled.actual_cost_microusd,
            providerRequestId: ent.provider_request_id,
            errorCode: ent.error_code ?? null,
            reservedTokens: ent.reserved?.tokens ?? null,
            reservedCostMicrousd: ent.reserved?.cost_microusd ?? null,
          });
        }
      }
    }
    return null;
  }

  private async verifyAndValidateReconcileResponse(params: {
    ledger: AgentsBudgetLedgerClient;
    tenantId: string;
    requestedReservationId: string;
    requestedOutcome: BudgetReconcileOutcome;
    requestedInputTokens: number;
    requestedOutputTokens: number;
    requestedCostMicrousd: number;
    requestedProviderRequestId: string | null;
    dispatchedOrPostDispatch: boolean;
    existing: ModelEgressReconciliationHandle | null;
    expectedBinding: {
      providerRequestId: string | null;
      providerRequestIdBound: boolean;
      claimToken: string | null;
    };
    pgReservedTokens: number | null;
    pgReservedCostMicrousd: number | null;
    rawReconciliation: BudgetReconcileResponse;
    provider: string;
    model: string;
    route: ModelEgressRoute;
  }): Promise<{
    reconciliation: BudgetReconcileResponse;
    stillPending: boolean;
    ledgerEntryId: string | null;
    settledBreakdown: ValidatedSettledBreakdown | null;
    resolvedProviderRequestId: string | null;
  }> {
    const {
      ledger,
      tenantId,
      requestedReservationId,
      requestedOutcome,
      requestedInputTokens,
      requestedOutputTokens,
      requestedCostMicrousd,
      requestedProviderRequestId,
      dispatchedOrPostDispatch,
      existing,
      expectedBinding,
      pgReservedTokens,
      pgReservedCostMicrousd,
      rawReconciliation,
      provider,
      model,
      route,
    } = params;

    assertValidRawReconcileResponse(rawReconciliation, requestedOutcome, {
      reservationId: requestedReservationId,
      provider,
      model,
      route,
    });
    const reconciliation = normalizeReconcileResponseStatus(rawReconciliation);
    if (reconciliation.reservation_id !== requestedReservationId) {
      throw new ServiceUnavailable('Agents budget reconcile returned padded or mismatched reservation_id', {
        retryable: false,
        details: {
          failClosed: true,
          reason: 'ledger_malformed_response',
          reservationId: requestedReservationId,
          returnedReservationId: reconciliation.reservation_id,
          provider,
          model,
          route,
        },
      });
    }
    const stillPending = reconciliation.status !== 'settled' && reconciliation.status !== 'released';
    const ledgerEntryId = stillPending ? null : (reconciliation.ledger_entry_id ?? null);
    if (stillPending && reconciliation.ledger_entry_id !== undefined && reconciliation.ledger_entry_id !== null) {
      throw new ServiceUnavailable('Agents budget reconcile returned bogus ledger_entry_id on non-terminal hold', {
        retryable: false,
        details: {
          failClosed: true,
          reason: 'ledger_malformed_response',
          reservationId: requestedReservationId,
          provider,
          model,
          route,
        },
      });
    }
    const settledBreakdown = stillPending ? null : extractValidatedReconcileSettled(reconciliation);
    if (
      !stillPending
      && (
        !settledBreakdown
        || !ledgerEntryId
        || (
          (reconciliation.outcome === 'failed' || reconciliation.outcome === 'canceled')
          && settledBreakdown.total_tokens === 0
          && settledBreakdown.actual_cost_microusd === 0
        )
      )
    ) {
      throw new ServiceUnavailable('Agents budget reconcile returned incomplete or invalid terminal usage', {
        retryable: false,
        details: {
          failClosed: true,
          reason: 'ledger_malformed_response',
          reservationId: requestedReservationId,
          provider,
          model,
          route,
        },
      });
    }
    if (dispatchedOrPostDispatch && reconciliation.outcome === 'unsent') {
      throw new Conflict('Cannot settle an already-dispatched ModelEgress reservation as unsent', {
        code: 'CONFLICT',
        retryable: false,
        details: {
          failClosed: true,
          reason: 'dispatched_unsent_forbidden',
          ledgerCode: 'RECONCILE_CONFLICT',
          reservationId: requestedReservationId,
        },
      });
    }
    assertAccountingMatchesPg({
      rawResponse: rawReconciliation as Record<string, unknown>,
      isTerminal: !stillPending,
      settled: settledBreakdown,
      pgReservedTokens,
      pgReservedCostMicrousd,
      reservationId: requestedReservationId,
      provider,
      model,
      route,
    });

    let resolvedProviderRequestId = requestedProviderRequestId;
    if (requestedOutcome !== 'outcome_unknown') {
      const expectedBillable = isBillableOutcome(requestedOutcome);
      const expectedIn = expectedBillable ? requestedInputTokens : 0;
      const expectedOut = expectedBillable ? requestedOutputTokens : 0;
      const expectedCost = expectedBillable ? requestedCostMicrousd : 0;
      if (
        stillPending
        || !settledBreakdown
        || reconciliation.outcome !== requestedOutcome
        || settledBreakdown.input_tokens !== expectedIn
        || settledBreakdown.output_tokens !== expectedOut
        || settledBreakdown.total_tokens !== expectedIn + expectedOut
        || settledBreakdown.actual_cost_microusd !== expectedCost
      ) {
        throw new ServiceUnavailable('Agents budget reconcile returned mismatched outcome or settled usage', {
          retryable: false,
          details: {
            failClosed: true,
            reason: 'ledger_malformed_response',
            reservationId: requestedReservationId,
            requestedOutcome,
            returnedOutcome: reconciliation.outcome,
            provider,
            model,
            route,
          },
        });
      }
      assertWireProviderRequestIdMatches({
        response: reconciliation,
        expectedProviderRequestId: resolvedProviderRequestId,
        bindingEnforced: true,
        reservationId: requestedReservationId,
      });
    } else if (!stillPending && settledBreakdown) {
      // `outcome_unknown` (hold refresh / session fail / session cancel) received a terminal receipt:
      // 1) Reject non-replayed terminal receipts;
      // 2) Cross-check against persisted PG facts;
      // 3) Require authoritative GET verification (`/reservations/{id}`, or `/ledger` on 404/405/501)
      //    confirming exact terminal facts before finalizing any non-terminal or incomplete PG handle!
      if (reconciliation.replayed !== true) {
        throw new ServiceUnavailable('Agents budget reconcile returned non-replayed terminal receipt for outcome_unknown hold refresh', {
          retryable: false,
          details: {
            failClosed: true,
            reason: 'ledger_malformed_response',
            reservationId: requestedReservationId,
            requestedOutcome,
            returnedOutcome: reconciliation.outcome,
            provider,
            model,
            route,
          },
        });
      }
      if (existing) {
        assertWireProviderRequestIdMatches({
          response: reconciliation,
          expectedProviderRequestId: expectedBinding.providerRequestId,
          bindingEnforced: expectedBinding.providerRequestIdBound && expectedBinding.claimToken === null,
          reservationId: requestedReservationId,
        });
        if (
          (existing.outcome !== null && existing.outcome !== 'outcome_unknown' && existing.outcome !== reconciliation.outcome)
          || (existing.actualInputTokens !== null && existing.actualInputTokens !== settledBreakdown.input_tokens)
          || (existing.actualOutputTokens !== null && existing.actualOutputTokens !== settledBreakdown.output_tokens)
          || (existing.actualCostMicrousd !== null && existing.actualCostMicrousd !== settledBreakdown.actual_cost_microusd)
        ) {
          throw new Conflict('Replayed terminal receipt contradicts persisted PG reconciliation facts', {
            code: 'CONFLICT',
            retryable: false,
            details: {
              failClosed: true,
              reason: 'reconcile_facts_immutable',
              ledgerCode: 'RECONCILE_CONFLICT',
              reservationId: requestedReservationId,
            },
          });
        }
      }
      const needsAuthoritativeGetVerification = !existing
        || (existing.status !== 'settled' && existing.status !== 'released')
        || isIncompleteTerminalMirror(existing);
      if (needsAuthoritativeGetVerification) {
        const verifiedFacts = await this.lookupAuthoritativeTerminalFacts({
          ledger,
          tenantId,
          reservationId: requestedReservationId,
          provider,
          model,
          route,
          pgReservedTokens,
          pgReservedCostMicrousd,
        });
        const verifiedMatchesPost = verifiedFacts !== null
          && !(dispatchedOrPostDispatch && verifiedFacts.outcome === 'unsent')
          && terminalStatusForOutcome(verifiedFacts.outcome) === reconciliation.status
          && verifiedFacts.outcome === reconciliation.outcome
          && verifiedFacts.ledgerEntryId === ledgerEntryId
          && verifiedFacts.inputTokens === settledBreakdown.input_tokens
          && verifiedFacts.outputTokens === settledBreakdown.output_tokens
          && verifiedFacts.costMicrousd === settledBreakdown.actual_cost_microusd
          && (
            !expectedBinding.providerRequestIdBound
            || expectedBinding.claimToken !== null
            || (existing !== null && isIncompleteTerminalMirror(existing) && existing.providerRequestId === null)
            || verifiedFacts.providerRequestId === expectedBinding.providerRequestId
          );
        if (!verifiedMatchesPost || !verifiedFacts) {
          throw new ServiceUnavailable(
            'Agents budget outcome_unknown refresh returned terminal replay that failed authoritative GET verification',
            {
              retryable: false,
              details: {
                failClosed: true,
                reason: 'ledger_malformed_response',
                reservationId: requestedReservationId,
                requestedOutcome,
                returnedOutcome: reconciliation.outcome,
                provider,
                model,
                route,
              },
            },
          );
        }
        assertWireProviderRequestIdMatches({
          response: reconciliation,
          expectedProviderRequestId: verifiedFacts.providerRequestId,
          bindingEnforced: true,
          reservationId: requestedReservationId,
        });
        resolvedProviderRequestId = verifiedFacts.providerRequestId;
      }
    }

    return {
      reconciliation,
      stillPending,
      ledgerEntryId,
      settledBreakdown,
      resolvedProviderRequestId,
    };
  }

  private computeScope(owner?: string, ontologyId?: string | null, tenantId?: string | null) {
    const scope = this.computeBudget;
    if (!scope || owner !== scope.owner || ontologyId !== scope.ontologyId) return;
    if (tenantId != null && normalizeOptionalUuid(tenantId) !== scope.tenantId) {
      throw new NotFound('Compute budget scope not found');
    }
    return scope;
  }

  resolveReconciliationTenant(owner: string, ontologyId: string): string | undefined {
    return this.computeScope(owner, ontologyId)?.tenantId ?? this.resolveEffectiveTenantId();
  }

  private resolveLedgerState(): { ledger?: AgentsBudgetLedgerClient; enforced: boolean } {
    const env = this.envSource ?? process.env;
    let ledger = this.explicitLedger;
    if (!ledger) {
      const url = foundryEnv('AGENTS_BUDGET_URL', env)?.trim() ?? '';
      if (url) {
        if (this.computeBudget) throw new InvalidInput('A scoped compute ledger cannot use a global ledger');
        const key = JSON.stringify([
          url,
          foundryEnv('AGENTS_BUDGET_TOKEN', env) ?? '',
          foundryEnv('AGENTS_BUDGET_TENANT_ID', env) ?? '',
          foundryEnv('AGENTS_TENANT_ID', env) ?? '',
          foundryEnv('AGENTS_BUDGET_SUBJECT', env) ?? '',
          foundryEnv('AGENTS_BUDGET_TIMEOUT_MS', env) ?? '',
          foundryEnv('AGENTS_BUDGET_LEASE_TTL_SECONDS', env) ?? '',
          foundryEnv('AGENTS_BUDGET_ALLOW_PRIVATE_HTTP', env) ?? '',
          foundryEnv('AGENTS_BUDGET_ALLOWED_PRIVATE_CIDRS', env) ?? '',
          foundryEnv('AGENTS_BUDGET_ALLOWED_PRIVATE_HOSTS', env) ?? '',
        ]);
        if (this.cachedEnvLedgerKey !== key) {
          this.cachedEnvLedger = configuredAgentsBudgetLedger(env);
          this.cachedEnvLedgerKey = key;
        }
        ledger = this.cachedEnvLedger;
      } else {
        this.cachedEnvLedgerKey = undefined;
        this.cachedEnvLedger = undefined;
      }
    }

    if (ledger) {
      return { ledger, enforced: true };
    }
    if (this.explicitEnforceLedger !== undefined) {
      return { ledger: undefined, enforced: this.explicitEnforceLedger };
    }
    const envEnforce = foundryEnv('AGENTS_BUDGET_ENFORCE', env)?.trim().toLowerCase();
    if (envEnforce === 'true') return { ledger: undefined, enforced: true };
    if (envEnforce === 'false') return { ledger: undefined, enforced: false };
    if (env.NODE_ENV === 'production') return { ledger: undefined, enforced: true };
    return { ledger: undefined, enforced: false };
  }

  /**
   * Resolves the active Agents tenant UUID across explicit request overrides, Gateway/client config,
   * and `FOUNDRY_AGENTS_BUDGET_TENANT_ID` / `FOUNDRY_AGENTS_TENANT_ID` environment variables.
   */
  resolveEffectiveTenantId(explicitTenantId?: string | null, ledger?: AgentsBudgetLedgerClient): string | undefined {
    const env = this.envSource ?? process.env;
    const activeLedger = ledger ?? this.resolveLedgerState().ledger;
    return (
      normalizeOptionalUuid(explicitTenantId)
      ?? this.defaultTenantId
      ?? activeLedger?.tenantId
      ?? normalizeOptionalUuid(foundryEnv('AGENTS_BUDGET_TENANT_ID', env))
      ?? normalizeOptionalUuid(foundryEnv('AGENTS_TENANT_ID', env))
    );
  }

  get isLedgerEnforced(): boolean {
    return this.resolveLedgerState().enforced;
  }

  private async findFenceHandle(
    owner: string,
    tenantId: string,
    idempotencyKey: string,
  ): Promise<ModelEgressReconciliationHandle | null> {
    if (!this.db) return null;
    await this.ensureOutboxStrict();
    const { rows } = await this.db.query<Record<string, unknown>>(
      `SELECT * FROM ${this.db.schema}.model_egress_reconciliations
        WHERE owner = $1 AND tenant_id = $2 AND idempotency_key = $3
        LIMIT 1`,
      [owner, tenantId, idempotencyKey],
    );
    return rows[0] ? mapOutboxRow(rows[0]) : null;
  }

  /**
   * Begins an outbound model call:
   *   1. Acquires local `AiBudgetGate` / `ProviderResilience` permit (`429 RATE_LIMITED` on trip).
   *   2. Checks durable PG pre-send fence keyed by `(owner, tenant_id, idempotency_key)`.
   *   3. Reserves budget synchronously against MDN-Agents unified ledger (strict fail-closed),
   *      blocking any replayed or non-fresh reservation (`replayed === true || status !== 'reserved'`).
   *   4. Durably persists the `reserved` handle in PG (strict fail-closed BEFORE `/dispatch` & provider).
   */
  async begin(request: ModelEgressCallRequest): Promise<ModelEgressSession> {
    const route = modelEgressRouteSchema.parse(request.route);
    const provider = request.provider.trim() || 'local-runtime';
    const model = request.model.trim() || 'unknown';
    const scope = route === 'compute_registry'
      ? this.computeScope(request.owner, request.ontologyId, request.tenantId) : undefined;
    if (scope && !this.db) throw new ServiceUnavailable('Scoped compute requires durable reconciliation storage');
    const { ledger, enforced } = scope ? { ledger: scope.ledger, enforced: true } : this.resolveLedgerState();
    const tenantId = scope?.tenantId ?? this.resolveEffectiveTenantId(request.tenantId, ledger);
    const logicalKey = request.idempotencyKey?.trim()
      || `foundry:${route}:${digest({ owner: request.owner, ontologyId: request.ontologyId ?? null, provider, model, nonce: randomUUID() }).slice(0, 48)}`;
    if (logicalKey.startsWith(scopedKeyRoot)) throw new InvalidInput('Reserved compute budget key prefix');
    const idempotencyKey = scope ? scope.prefix + digest(logicalKey) : logicalKey;
    const estimate = sanitizeEstimate(request.estimate);

    // Step 1: Local protection guardrail (rate limit, concurrency, circuit breaker).
    const permit = await this.aiBudgetGate.acquire({
      provider,
      tenantId,
      owner: request.owner,
      ontologyId: request.ontologyId,
      route,
      operation: request.operation ?? route,
    });

    // Step 2: Synchronous fail-closed budget reservation + durable PG pre-send fence.
    let reservation: BudgetReservationResponse | undefined;
    let reservedTokens: number | null = null;
    let reservedCostMicrousd: number | null = null;
    if (enforced) {
      if (!ledger) {
        permit.recordNeutral();
        await permit.release();
        throw new ServiceUnavailable('Model call blocked: Agents budget ledger is not configured', {
          retryable: false,
          details: {
            failClosed: true,
            reason: 'ledger_unconfigured',
            provider,
            model,
            route,
          },
        });
      }
      if (!tenantId) {
        permit.recordNeutral();
        await permit.release();
        throw new ServiceUnavailable('Model call blocked: Agents budget tenant_id is not configured', {
          retryable: false,
          details: {
            failClosed: true,
            reason: 'ledger_tenant_unconfigured',
            provider,
            model,
            route,
          },
        });
      }

      // Step 2a: Durable PG pre-send fence check keyed by (owner, tenant_id, idempotency_key).
      if (this.db) {
        let existingFence: ModelEgressReconciliationHandle | null;
        try {
          existingFence = await this.findFenceHandle(request.owner, tenantId, idempotencyKey);
        } catch (pgError) {
          permit.recordNeutral();
          await permit.release();
          throw new ServiceUnavailable('Model call blocked: failed to verify durable reconciliation fence before send', {
            retryable: false,
            cause: pgError,
            details: {
              failClosed: true,
              reason: 'reconciliation_handle_persist_failed',
              idempotencyKey,
              provider,
              model,
              route,
            },
          });
        }
        if (existingFence) {
          permit.recordNeutral();
          await permit.release();
          throw new OutcomeUnknownError(
            'Model call blocked by durable pre-send fence: logical call already has a budget reservation; reconcile existing handle instead of re-sending',
            {
              code: 'OUTCOME_UNKNOWN',
              reservationId: existingFence.reservationId,
              idempotencyKey: existingFence.idempotencyKey,
              ledgerStatus: existingFence.status,
              reason: 'pre_send_fence_blocked',
              details: { provider, model, route },
            },
          );
        }
      }

      const reservePayload: BudgetReservationRequest = {
        idempotency_key: idempotencyKey,
        tenant_id: tenantId,
        scope: {
          agent_id: sanitizeNullableId(request.agentId, 200),
          session_id: sanitizeNullableId(request.sessionId, 200),
          run_id: sanitizeNullableId(request.runId, 200),
        },
        context: {
          source_service: 'mdn-foundry',
          ontology_id: sanitizeNullableId(request.ontologyId, 160),
          workflow_id: sanitizeNullableId(request.workflowId, 160),
          step_id: sanitizeNullableId(request.stepId, 160),
          actor_id: sanitizeNullableId(request.actorId ?? request.owner, 200),
          provider,
          model,
          route,
        },
        estimate,
        lease_ttl_seconds: Math.max(1, Math.trunc(request.leaseTtlSeconds ?? ledger.leaseTtlSeconds ?? this.defaultLeaseTtlSeconds)),
      };
      try {
        reservation = await ledger.reserve(reservePayload, request.signal);
      } catch (error) {
        // Ledger denial / outage is not a model provider failure; mark neutral and release slot immediately.
        permit.recordNeutral();
        await permit.release();
        throw error;
      }

      reservedTokens = typeof reservation.reserved?.tokens === 'number' && Number.isFinite(reservation.reserved.tokens)
        ? Math.max(0, Math.trunc(reservation.reserved.tokens))
        : (estimate.input_tokens + estimate.max_output_tokens);
      reservedCostMicrousd = typeof reservation.reserved?.cost_microusd === 'number' && Number.isFinite(reservation.reserved.cost_microusd)
        ? Math.max(0, Math.trunc(reservation.reserved.cost_microusd))
        : (typeof reservation.reserved_held === 'number' && Number.isFinite(reservation.reserved_held)
          ? Math.max(0, Math.trunc(reservation.reserved_held))
          : estimate.estimated_cost_microusd);

      // Step 2b: Block re-send on ANY replayed or non-fresh reservation (reconcile-only!).
      if (reservation.replayed === true || reservation.status !== 'reserved') {
        const observedStatus: BudgetReservationStatus = reservation.status;
        try {
          await this.upsertOutboxHandle(
            {
              reservationId: reservation.reservation_id,
              idempotencyKey,
              owner: request.owner,
              tenantId,
              route,
              provider,
              model,
              status: observedStatus,
              reconcilePending: observedStatus !== 'settled' && observedStatus !== 'released',
              reservedTokens,
              reservedCostMicrousd,
              expiresAt: reservation.expires_at ?? null,
            },
            true,
          );
        } catch {
          // Even if local handle mirror fails on replay, NEVER dispatch or send to provider!
        }
        permit.recordNeutral();
        await permit.release();
        throw new OutcomeUnknownError(
          `Model call blocked: reservation ${reservation.reservation_id} was replayed or is already in status '${observedStatus}'; reconcile existing handle without re-sending`,
          {
            code: 'OUTCOME_UNKNOWN',
            reservationId: reservation.reservation_id,
            idempotencyKey,
            ledgerStatus: observedStatus,
            reason: 'reservation_replayed_or_non_fresh',
            details: { provider, model, route, replayed: reservation.replayed },
          },
        );
      }

      // Step 2c: Strictly fail-closed durable PG handle write BEFORE /dispatch and BEFORE provider!
      if (this.db) {
        try {
          await this.ensureOutboxStrict();
          await this.db.query(
            `INSERT INTO ${this.db.schema}.model_egress_reconciliations
               (reservation_id, idempotency_key, owner, tenant_id, route, provider, model, status,
                reconcile_pending, reserved_tokens, reserved_cost_microusd, expires_at, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, 'reserved', false, $8, $9, $10, clock_timestamp(), clock_timestamp())`,
            [
              reservation.reservation_id,
              idempotencyKey,
              request.owner,
              tenantId,
              route,
              provider,
              model,
              reservedTokens,
              reservedCostMicrousd,
              reservation.expires_at ?? null,
            ],
          );
        } catch (pgError) {
          if (isPgUniqueViolation(pgError)) {
            const winner = await this.findFenceHandle(request.owner, tenantId, idempotencyKey).catch(() => null);
            permit.recordNeutral();
            await permit.release();
            throw new OutcomeUnknownError(
              'Model call blocked by concurrent durable pre-send fence: logical call already has a budget reservation',
              {
                code: 'OUTCOME_UNKNOWN',
                reservationId: winner?.reservationId ?? reservation.reservation_id,
                idempotencyKey,
                ledgerStatus: winner?.status ?? 'reserved',
                reason: 'pre_send_fence_blocked',
                cause: pgError,
                details: { provider, model, route },
              },
            );
          }
          // Pre-dispatch PG persistence failure: /dispatch has NOT been called yet -> safely release fresh hold as unsent!
          await ledger.reconcile(
            reservation.reservation_id,
            {
              outcome: 'unsent',
              actual: { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
              provider_request_id: null,
              error_code: 'pg_outbox_write_failed',
            },
            { provider, model, route, tenantId },
            AbortSignal.timeout(this.reconcileTimeoutMs),
          ).catch(() => undefined);
          permit.recordNeutral();
          await permit.release();
          throw new ServiceUnavailable('Model call blocked: failed to persist durable reconciliation handle before send', {
            retryable: false,
            cause: pgError,
            details: {
              failClosed: true,
              reason: 'reconciliation_handle_persist_failed',
              reservationId: reservation.reservation_id,
              idempotencyKey,
              provider,
              model,
              route,
            },
          });
        }
      }
    }

    let dispatched = false;
    let settled = false;
    const settleLedger = async (
      outcome: BudgetReconcileOutcome,
      actual: BudgetReconcileActual,
      providerRequestId: string | null,
      errorCode: string | null,
      rethrowReconcileError: boolean,
      providerRequestIdSpecified = false,
    ): Promise<ModelEgressSettlement> => {
      if (!reservation || !ledger || !tenantId) {
        return { reservationId: null, idempotencyKey, ledgerEntryId: null, outcome };
      }
      const cleanInputTokens = Math.max(0, Math.trunc(actual.input_tokens));
      const cleanOutputTokens = Math.max(0, Math.trunc(actual.output_tokens));
      const cleanCostMicrousd = Math.max(0, Math.trunc(actual.actual_cost_microusd));
      let effectiveProviderReqId = sanitizeNullableId(providerRequestId, 256);
      const cleanErrorCode = sanitizeNullableId(errorCode, 160);
      const reconcileSignal = AbortSignal.timeout(this.reconcileTimeoutMs);

      let preForwardHandle: ModelEgressReconciliationHandle | null = null;
      let preForwardBinding: {
        providerRequestId: string | null;
        providerRequestIdBound: boolean;
        claimToken: string | null;
      } = {
        providerRequestId: null,
        providerRequestIdBound: false,
        claimToken: null,
      };
      if (this.db) {
        preForwardHandle = await this.loadReconciliationHandle(reservation.reservation_id, {
          owner: request.owner,
          tenantId,
        }).catch(() => null);
        const snapBinding = await this.getBindingSnapshot({
          owner: request.owner,
          tenantId,
          reservationId: reservation.reservation_id,
        }).catch(() => null);
        if (snapBinding) {
          preForwardBinding = snapBinding;
        } else if (preForwardHandle) {
          preForwardBinding = {
            providerRequestId: preForwardHandle.providerRequestId,
            providerRequestIdBound: preForwardHandle.providerRequestIdBound,
            claimToken: null,
          };
        }
        const preForwardHasSealedBinding = preForwardBinding.providerRequestIdBound
          && (!preForwardHandle || !isIncompleteTerminalMirror(preForwardHandle) || preForwardBinding.providerRequestId !== null);
        if (preForwardHasSealedBinding) {
          if (providerRequestIdSpecified && effectiveProviderReqId !== preForwardBinding.providerRequestId) {
            throw new Conflict('Cannot override immutable persisted ModelEgress providerRequestId', {
              code: 'CONFLICT',
              retryable: false,
              details: {
                failClosed: true,
                reason: 'reconcile_facts_immutable',
                ledgerCode: 'RECONCILE_CONFLICT',
                reservationId: reservation.reservation_id,
              },
            });
          }
          if (!providerRequestIdSpecified) {
            effectiveProviderReqId = preForwardBinding.providerRequestId;
          }
        }
        if (preForwardHandle && hasPersistedFinalFacts(preForwardHandle)) {
          if (outcome !== 'outcome_unknown') {
            const pOutcome = preForwardHandle.outcome!;
            const pBillable = isBillableOutcome(pOutcome);
            const pIn = pBillable ? preForwardHandle.actualInputTokens! : 0;
            const pOut = pBillable ? preForwardHandle.actualOutputTokens! : 0;
            const pCost = pBillable ? preForwardHandle.actualCostMicrousd! : 0;
            const reqBillable = isBillableOutcome(outcome);
            const rIn = reqBillable ? cleanInputTokens : 0;
            const rOut = reqBillable ? cleanOutputTokens : 0;
            const rCost = reqBillable ? cleanCostMicrousd : 0;
            if (pOutcome !== outcome || pIn !== rIn || pOut !== rOut || pCost !== rCost) {
              throw new Conflict('Cannot override immutable persisted ModelEgress reconciliation facts', {
                code: 'CONFLICT',
                retryable: false,
                details: {
                  failClosed: true,
                  reason: 'reconcile_facts_immutable',
                  ledgerCode: 'RECONCILE_CONFLICT',
                  reservationId: reservation.reservation_id,
                },
              });
            }
          }
        }
      }

      try {
        const rawReconciliation = await ledger.reconcile(
          reservation.reservation_id,
          {
            outcome,
            actual: {
              input_tokens: cleanInputTokens,
              output_tokens: cleanOutputTokens,
              actual_cost_microusd: cleanCostMicrousd,
            },
            provider_request_id: effectiveProviderReqId,
            error_code: cleanErrorCode,
          },
          { provider, model, route, tenantId },
          reconcileSignal,
        );
        const verified = await this.verifyAndValidateReconcileResponse({
          ledger,
          tenantId,
          requestedReservationId: reservation.reservation_id,
          requestedOutcome: outcome,
          requestedInputTokens: cleanInputTokens,
          requestedOutputTokens: cleanOutputTokens,
          requestedCostMicrousd: cleanCostMicrousd,
          requestedProviderRequestId: effectiveProviderReqId,
          dispatchedOrPostDispatch: dispatched || Boolean(preForwardHandle && isPostDispatchHandleStatus(preForwardHandle.status)),
          existing: preForwardHandle,
          expectedBinding: preForwardBinding,
          pgReservedTokens: preForwardHandle?.reservedTokens ?? reservedTokens,
          pgReservedCostMicrousd: preForwardHandle?.reservedCostMicrousd ?? reservedCostMicrousd,
          rawReconciliation,
          provider,
          model,
          route,
        });
        const {
          reconciliation,
          stillPending,
          ledgerEntryId,
          settledBreakdown,
          resolvedProviderRequestId,
        } = verified;

        let settleWriteResult = { updated: false };
        try {
          settleWriteResult = await this.upsertOutboxHandle(
            {
              reservationId: reservation.reservation_id,
              idempotencyKey,
              owner: request.owner,
              tenantId,
              route,
              provider,
              model,
              status: reconciliation.status,
              outcome: reconciliation.outcome,
              reconcilePending: stillPending,
              actualInputTokens: settledBreakdown ? settledBreakdown.input_tokens : null,
              actualOutputTokens: settledBreakdown ? settledBreakdown.output_tokens : null,
              actualCostMicrousd: settledBreakdown ? settledBreakdown.actual_cost_microusd : null,
              ledgerEntryId: stillPending ? null : ledgerEntryId,
              providerRequestId: resolvedProviderRequestId,
              clearClaimToken: !stillPending || preForwardBinding.claimToken !== null,
              expectedBinding: preForwardHandle ? preForwardBinding : undefined,
              errorCode: cleanErrorCode,
              expiresAt: reservation.expires_at ?? null,
            },
            true,
          );
        } catch (pgWriteError) {
          if (!stillPending && settledBreakdown && this.db) {
            const persistedOnErr = await this.loadReconciliationHandle(reservation.reservation_id, {
              owner: request.owner,
              tenantId,
            }).catch(() => null);
            if (persistedOnErr && isCompleteTerminalHandle(persistedOnErr)) {
              assertCompleteTerminalPersistedReadback({
                persisted: persistedOnErr,
                reservationId: reservation.reservation_id,
                status: reconciliation.status,
                outcome: reconciliation.outcome,
                ledgerEntryId,
                inputTokens: settledBreakdown.input_tokens,
                outputTokens: settledBreakdown.output_tokens,
                costMicrousd: settledBreakdown.actual_cost_microusd,
                providerRequestId: resolvedProviderRequestId,
                provider,
                model,
                route,
                cause: pgWriteError,
              });
              settleWriteResult = { updated: true };
            } else {
              if (persistedOnErr) {
                // Check for hard conflicts (e.g. concurrent L !== L2 or provider_request_id mismatch) first!
                assertTerminalResponseMatchesPersistedHandle({
                  persisted: persistedOnErr,
                  reservationId: reservation.reservation_id,
                  status: reconciliation.status,
                  outcome: reconciliation.outcome,
                  ledgerEntryId,
                  inputTokens: settledBreakdown.input_tokens,
                  outputTokens: settledBreakdown.output_tokens,
                  costMicrousd: settledBreakdown.actual_cost_microusd,
                  providerRequestId: resolvedProviderRequestId,
                });
              }
              const nonTerminalFallbackStatus: BudgetReservationStatus =
                preForwardHandle && (preForwardHandle.status === 'held_unknown' || preForwardHandle.status === 'expired_held_unknown')
                  ? preForwardHandle.status
                  : (dispatched ? 'dispatched' : 'reserved');
              await this.fallbackUpdateOutboxMetadataOnly({
                reservationId: reservation.reservation_id,
                owner: request.owner,
                tenantId,
                status: nonTerminalFallbackStatus,
                outcome: 'outcome_unknown',
                reconcilePending: true,
                providerRequestId: resolvedProviderRequestId,
                errorCode: 'pg_actuals_persist_failed',
              });
              throw new ServiceUnavailable('ModelEgress failed to persist complete terminal reconciliation handle in PG', {
                retryable: false,
                cause: pgWriteError,
                details: {
                  failClosed: true,
                  reason: 'pg_outbox_persist_failed',
                  reservationId: reservation.reservation_id,
                  provider,
                  model,
                  route,
                },
              });
            }
          } else {
            const nonTerminalFallbackStatus: BudgetReservationStatus =
              preForwardHandle && (preForwardHandle.status === 'held_unknown' || preForwardHandle.status === 'expired_held_unknown')
                ? preForwardHandle.status
                : (dispatched ? 'dispatched' : 'reserved');
            await this.fallbackUpdateOutboxMetadataOnly({
              reservationId: reservation.reservation_id,
              owner: request.owner,
              tenantId,
              status: nonTerminalFallbackStatus,
              outcome: 'outcome_unknown',
              reconcilePending: true,
              providerRequestId: resolvedProviderRequestId,
              errorCode: cleanErrorCode ?? 'pg_actuals_persist_failed',
            });
            throw pgWriteError;
          }
        }
        if (!stillPending && !settleWriteResult.updated && settledBreakdown && this.db) {
          const persistedAfterNoop = await this.loadReconciliationHandle(reservation.reservation_id, {
            owner: request.owner,
            tenantId,
          });
          assertCompleteTerminalPersistedReadback({
            persisted: persistedAfterNoop,
            reservationId: reservation.reservation_id,
            status: reconciliation.status,
            outcome: reconciliation.outcome,
            ledgerEntryId,
            inputTokens: settledBreakdown.input_tokens,
            outputTokens: settledBreakdown.output_tokens,
            costMicrousd: settledBreakdown.actual_cost_microusd,
            providerRequestId: resolvedProviderRequestId,
            provider,
            model,
            route,
          });
        }
        return {
          reservationId: reservation.reservation_id,
          idempotencyKey,
          ledgerEntryId,
          outcome: reconciliation.outcome,
          ledgerStatus: reconciliation.status,
          reconcilePending: stillPending,
          reconcileFailed: false,
          reconciliation,
        };
      } catch (reconcileError) {
        if (reconcileError instanceof Conflict) {
          throw reconcileError;
        }
        const fallbackStatus: BudgetReservationStatus =
          preForwardHandle && (preForwardHandle.status === 'held_unknown' || preForwardHandle.status === 'expired_held_unknown')
            ? preForwardHandle.status
            : (dispatched ? 'dispatched' : 'reserved');
        try {
          await this.upsertOutboxHandle(
            {
              reservationId: reservation.reservation_id,
              idempotencyKey,
              owner: request.owner,
              tenantId,
              route,
              provider,
              model,
              status: fallbackStatus,
              outcome,
              reconcilePending: true,
              actualInputTokens: isBillableOutcome(outcome) ? cleanInputTokens : (isExplicitUnbilledOutcome(outcome) ? 0 : null),
              actualOutputTokens: isBillableOutcome(outcome) ? cleanOutputTokens : (isExplicitUnbilledOutcome(outcome) ? 0 : null),
              actualCostMicrousd: isBillableOutcome(outcome) ? cleanCostMicrousd : (isExplicitUnbilledOutcome(outcome) ? 0 : null),
              providerRequestId: effectiveProviderReqId,
              errorCode: cleanErrorCode,
              expiresAt: reservation.expires_at ?? null,
            },
            true,
          );
        } catch {
          // PG rejected persisting `actual_*` (e.g. constraint/transient write failure): never swallow into
          // `pending=false` / `outcome=null`; record `outcome_unknown` + `reconcile_pending=true` without `actual_*`.
          await this.fallbackUpdateOutboxMetadataOnly({
            reservationId: reservation.reservation_id,
            owner: request.owner,
            tenantId,
            status: fallbackStatus,
            outcome: 'outcome_unknown',
            reconcilePending: true,
            providerRequestId: effectiveProviderReqId,
            errorCode: 'pg_actuals_persist_failed',
          });
        }
        if (rethrowReconcileError) {
          throw new OutcomeUnknownError(
            'Model call crossed outbound send boundary, but budget reconciliation did not complete; do not retry provider call',
            {
              code: 'BUDGET_RECONCILE_PENDING',
              reservationId: reservation.reservation_id,
              idempotencyKey,
              ledgerStatus: fallbackStatus,
              cause: reconcileError,
              details: { provider, model, route, outcome },
            },
          );
        }
        return {
          reservationId: reservation.reservation_id,
          idempotencyKey,
          ledgerEntryId: null,
          outcome,
          ledgerStatus: fallbackStatus,
          reconcilePending: true,
          reconcileFailed: true,
        };
      }
    };

    const session: ModelEgressSession = {
      idempotencyKey,
      reservation,
      permit,
      ledgerActive: Boolean(reservation && ledger),
      get dispatched() {
        return dispatched;
      },
      markDispatching: async dispatchSignal => {
        if (dispatched) {
          throw new Conflict('Duplicate outbound model dispatch blocked for existing budget reservation', {
            code: 'CONFLICT',
            retryable: false,
            details: {
              reason: 'duplicate_dispatch_blocked',
              ...(reservation ? { reservationId: reservation.reservation_id } : {}),
              idempotencyKey,
              provider,
              model,
              route,
            },
          });
        }
        if (settled) {
          throw new Conflict('Cannot dispatch model call on an already settled budget reservation', {
            code: 'CONFLICT',
            retryable: false,
            details: {
              reason: 'reservation_already_settled',
              ...(reservation ? { reservationId: reservation.reservation_id } : {}),
              idempotencyKey,
            },
          });
        }
        if (!reservation || !ledger || !tenantId) {
          dispatched = true;
          return undefined;
        }

        // Step 3a: Atomically mark PG fence `dispatching` BEFORE transmitting POST /dispatch (fail-closed!).
        if (this.db) {
          try {
            const transition = await this.db.query<{ reservation_id: string; status: string }>(
              `UPDATE ${this.db.schema}.model_egress_reconciliations
                  SET status = 'dispatching', updated_at = clock_timestamp()
                WHERE reservation_id = $1 AND owner = $2 AND tenant_id = $3 AND status = 'reserved'
                RETURNING reservation_id, status`,
              [reservation.reservation_id, request.owner, tenantId],
            );
            if (transition.rowCount !== 1 || transition.rows.length !== 1 || transition.rows[0]?.status !== 'dispatching') {
              settled = true;
              permit.recordNeutral();
              await permit.release();
              throw new OutcomeUnknownError(
                'Model call blocked: durable pre-send fence is no longer in reserved state',
                {
                  code: 'OUTCOME_UNKNOWN',
                  reservationId: reservation.reservation_id,
                  idempotencyKey,
                  ledgerStatus: 'dispatched',
                  reason: 'pre_send_fence_blocked',
                  details: { provider, model, route },
                },
              );
            }
          } catch (pgError) {
            if (pgError instanceof OutcomeUnknownError) throw pgError;
            settled = true;
            permit.recordNeutral();
            await settleLedger(
              'unsent',
              { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
              null,
              'pg_outbox_dispatch_fence_failed',
              false,
            ).catch(() => undefined);
            await permit.release();
            throw new ServiceUnavailable('Model call blocked: failed to persist pre-dispatch fence in PG', {
              retryable: false,
              cause: pgError,
              details: {
                failClosed: true,
                reason: 'reconciliation_handle_persist_failed',
                reservationId: reservation.reservation_id,
                idempotencyKey,
                provider,
                model,
                route,
              },
            });
          }
        }

        // Step 3b: Call POST /v1/budgets/reservations/{reservation_id}/dispatch.
        try {
          const fence = await ledger.dispatch(
            reservation.reservation_id,
            { provider, model, route, tenantId, idempotencyKey },
            dispatchSignal ?? request.signal,
          );
          if (fence.replayed === true || fence.status !== 'dispatched') {
            dispatched = true;
            settled = true;
            await this.upsertOutboxHandle({
              reservationId: reservation.reservation_id,
              idempotencyKey,
              owner: request.owner,
              tenantId,
              route,
              provider,
              model,
              status: fence.status,
              reconcilePending: fence.status !== 'settled' && fence.status !== 'released',
              expiresAt: reservation.expires_at ?? null,
            });
            permit.recordNeutral();
            await permit.release();
            throw new OutcomeUnknownError(
              `Model call blocked: dispatch fence returned replayed or non-fresh status '${fence.status}'`,
              {
                code: 'OUTCOME_UNKNOWN',
                reservationId: reservation.reservation_id,
                idempotencyKey,
                ledgerStatus: fence.status,
                reason: 'dispatch_fence_replayed_or_non_fresh',
                details: { provider, model, route },
              },
            );
          }

          // Step 3c: Atomically persist `dispatched` + `reconcile_pending = true` in PG BEFORE sending to provider!
          // Assert strictly 1 returned row with status='dispatched' & reconcile_pending=true (catches trigger/race 0-row updates!).
          if (this.db) {
            try {
              const committed = await this.db.query<{
                reservation_id: string;
                status: string;
                reconcile_pending: boolean;
              }>(
                `UPDATE ${this.db.schema}.model_egress_reconciliations
                    SET status = 'dispatched',
                        reconcile_pending = true,
                        updated_at = clock_timestamp()
                  WHERE reservation_id = $1 AND owner = $2 AND tenant_id = $3 AND status = 'dispatching'
                  RETURNING reservation_id, status, reconcile_pending`,
                [reservation.reservation_id, request.owner, tenantId],
              );
              if (
                committed.rowCount !== 1
                || committed.rows.length !== 1
                || committed.rows[0]?.status !== 'dispatched'
                || committed.rows[0]?.reconcile_pending !== true
              ) {
                throw new Error(
                  `Expected 1 updated row transitioning model_egress_reconciliations to dispatched/pending, got ${committed.rowCount ?? 0}`,
                );
              }
            } catch (pgError) {
              dispatched = true;
              settled = true;
              permit.recordNeutral();
              await permit.release();
              throw new OutcomeUnknownError(
                'Model call blocked: Agents committed dispatch fence but durable PG dispatched/pending transition did not commit; budget remains conservatively held without calling provider',
                {
                  code: 'OUTCOME_UNKNOWN',
                  reservationId: reservation.reservation_id,
                  idempotencyKey,
                  ledgerStatus: 'dispatched',
                  reason: 'reconciliation_handle_persist_failed',
                  cause: pgError,
                  details: { provider, model, route },
                },
              );
            }
          }
          dispatched = true;
          return fence;
        } catch (dispatchError) {
          if (dispatchError instanceof OutcomeUnknownError) {
            throw dispatchError;
          }
          // ONLY compensate with `unsent` when provably pre-dispatch (pre-connect ECONNREFUSED/DNS or explicit non-409 4xx)!
          if (isProvablyPreDispatchError(dispatchError)) {
            settled = true;
            permit.recordNeutral();
            try {
              await settleLedger(
                'unsent',
                { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
                null,
                deriveErrorCode(dispatchError, 'dispatch_fence_rejected'),
                false,
              ).catch(() => undefined);
            } finally {
              await permit.release();
            }
            throw dispatchError;
          }

          // Ambiguous /dispatch failure (dropped response, timeout, 5xx, 409, malformed JSON):
          // Server MAY have committed `dispatched` — NEVER call `unsent` and NEVER send to provider!
          dispatched = true;
          settled = true;
          permit.recordNeutral();
          const errorCode = deriveErrorCode(dispatchError, 'dispatch_fence_ambiguous');
          try {
            await this.upsertOutboxHandle({
              reservationId: reservation.reservation_id,
              idempotencyKey,
              owner: request.owner,
              tenantId,
              route,
              provider,
              model,
              status: 'dispatched',
              outcome: 'outcome_unknown',
              reconcilePending: true,
              errorCode,
              expiresAt: reservation.expires_at ?? null,
            });
          } finally {
            await permit.release();
          }
          throw new OutcomeUnknownError(
            'Model call blocked: dispatch fence outcome is ambiguous (lost response, timeout, or upstream error); budget remains conservatively held without calling provider or releasing unsent',
            {
              code: 'OUTCOME_UNKNOWN',
              reservationId: reservation.reservation_id,
              idempotencyKey,
              ledgerStatus: 'dispatched',
              reason: 'dispatch_fence_ambiguous',
              cause: dispatchError,
              details: { provider, model, route, ...(errorCode ? { errorCode } : {}) },
            },
          );
        }
      },
      succeed: async actualInput => {
        if (settled) {
          return {
            reservationId: reservation?.reservation_id ?? null,
            idempotencyKey,
            ledgerEntryId: null,
            outcome: 'succeeded',
          };
        }
        settled = true;
        permit.recordSuccess();
        try {
          const inputTokens = Math.max(0, Math.trunc(actualInput?.input_tokens ?? estimate.input_tokens));
          const outputTokens = Math.max(0, Math.trunc(actualInput?.output_tokens ?? 0));
          const actualCostMicrousd = actualInput?.actual_cost_microusd !== undefined
            ? Math.max(0, Math.trunc(actualInput.actual_cost_microusd))
            : estimateCostMicrousd(inputTokens, outputTokens);
          const cleanProviderReqId = sanitizeNullableId(actualInput?.providerRequestId ?? null, 256);
          const providerReqIdSpecified = actualInput?.providerRequestId !== undefined;
          let effectiveSucceedProviderReqId = cleanProviderReqId;
          // Check live PG provider_request_id binding & immutable facts BEFORE pre-reconcile write or HTTP!
          if (reservation && ledger && tenantId && this.db) {
            const preCheckHandle = await this.loadReconciliationHandle(reservation.reservation_id, {
              owner: request.owner,
              tenantId,
            }).catch(() => null);
            const preCheckBinding = await this.getBindingSnapshot({
              owner: request.owner,
              tenantId,
              reservationId: reservation.reservation_id,
            }).catch(() => null);
            const hasSealedBinding = Boolean(
              preCheckBinding?.providerRequestIdBound
              && (!preCheckHandle || !isIncompleteTerminalMirror(preCheckHandle) || preCheckBinding.providerRequestId !== null),
            );
            if (hasSealedBinding) {
              if (providerReqIdSpecified && cleanProviderReqId !== preCheckBinding!.providerRequestId) {
                throw new Conflict('Cannot override immutable persisted ModelEgress providerRequestId', {
                  code: 'CONFLICT',
                  retryable: false,
                  details: {
                    failClosed: true,
                    reason: 'reconcile_facts_immutable',
                    ledgerCode: 'RECONCILE_CONFLICT',
                    reservationId: reservation.reservation_id,
                  },
                });
              }
              if (!providerReqIdSpecified) {
                effectiveSucceedProviderReqId = preCheckBinding!.providerRequestId;
              }
            }
            if (preCheckHandle && hasPersistedFinalFacts(preCheckHandle)) {
              const pOutcome = preCheckHandle.outcome!;
              const pBillable = isBillableOutcome(pOutcome);
              const pIn = pBillable ? preCheckHandle.actualInputTokens! : 0;
              const pOut = pBillable ? preCheckHandle.actualOutputTokens! : 0;
              const pCost = pBillable ? preCheckHandle.actualCostMicrousd! : 0;
              if (pOutcome !== 'succeeded' || pIn !== inputTokens || pOut !== outputTokens || pCost !== actualCostMicrousd) {
                throw new Conflict('Cannot override immutable persisted ModelEgress reconciliation facts', {
                  code: 'CONFLICT',
                  retryable: false,
                  details: {
                    failClosed: true,
                    reason: 'reconcile_facts_immutable',
                    ledgerCode: 'RECONCILE_CONFLICT',
                    reservationId: reservation.reservation_id,
                  },
                });
              }
            }
            // Durably persist exact actual usage BEFORE calling ledger reconcile so crash/timeout recovery settles deterministically!
            try {
              const preWrite = await this.upsertOutboxHandle(
                {
                  reservationId: reservation.reservation_id,
                  idempotencyKey,
                  owner: request.owner,
                  tenantId,
                  route,
                  provider,
                  model,
                  status: 'dispatched',
                  outcome: 'succeeded',
                  reconcilePending: true,
                  actualInputTokens: inputTokens,
                  actualOutputTokens: outputTokens,
                  actualCostMicrousd,
                  providerRequestId: effectiveSucceedProviderReqId,
                  expectedBinding: preCheckBinding ?? undefined,
                  errorCode: null,
                  expiresAt: reservation.expires_at ?? null,
                },
                true,
              );
              if (!preWrite.updated) {
                const racedHandle = await this.loadReconciliationHandle(reservation.reservation_id, {
                  owner: request.owner,
                  tenantId,
                }).catch(() => null);
                if (
                  racedHandle
                  && racedHandle.providerRequestIdBound
                  && (!isIncompleteTerminalMirror(racedHandle) || racedHandle.providerRequestId !== null)
                  && providerReqIdSpecified
                  && cleanProviderReqId !== racedHandle.providerRequestId
                ) {
                  throw new Conflict('Cannot override immutable persisted ModelEgress providerRequestId', {
                    code: 'CONFLICT',
                    retryable: false,
                    details: {
                      failClosed: true,
                      reason: 'reconcile_facts_immutable',
                      ledgerCode: 'RECONCILE_CONFLICT',
                      reservationId: reservation.reservation_id,
                    },
                  });
                }
              }
            } catch (preWriteError) {
              if (preWriteError instanceof Conflict) {
                throw preWriteError;
              }
              await this.fallbackUpdateOutboxMetadataOnly({
                reservationId: reservation.reservation_id,
                owner: request.owner,
                tenantId,
                status: 'dispatched',
                outcome: 'outcome_unknown',
                reconcilePending: true,
                providerRequestId: effectiveSucceedProviderReqId,
                errorCode: 'pg_actuals_persist_failed',
              });
            }
          }
          return await settleLedger(
            'succeeded',
            { input_tokens: inputTokens, output_tokens: outputTokens, actual_cost_microusd: actualCostMicrousd },
            effectiveSucceedProviderReqId,
            null,
            true,
            providerReqIdSpecified,
          );
        } finally {
          await permit.release();
        }
      },
      fail: async (error, opts) => {
        if (settled) {
          return {
            reservationId: reservation?.reservation_id ?? null,
            idempotencyKey,
            ledgerEntryId: null,
            outcome: dispatched ? 'outcome_unknown' : 'unsent',
          };
        }
        settled = true;
        const outcome = classifyModelFailureOutcome(error, dispatched, opts);
        if (opts?.recordProviderError === false || outcome === 'unsent') {
          permit.recordNeutral();
        } else {
          permit.recordError(error, opts?.callerSignal);
        }
        const errorCode = deriveErrorCode(error, opts?.errorCode);
        try {
          const settlement = await settleLedger(
            outcome,
            { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
            opts?.providerRequestId ?? null,
            errorCode,
            false,
            opts?.providerRequestId !== undefined,
          );
          if (outcome === 'outcome_unknown' && reservation && ledger) {
            const unknownError = new OutcomeUnknownError(
              settlement.reconcileFailed
                ? 'Model call outcome is unknown and budget reconciliation timed out; budget remains conservatively held without retry'
                : 'Model call outcome is unknown after outbound dispatch; budget remains conservatively held until late reconciliation',
              {
                code: settlement.reconcileFailed ? 'BUDGET_RECONCILE_PENDING' : 'OUTCOME_UNKNOWN',
                reservationId: reservation.reservation_id,
                idempotencyKey,
                ledgerStatus: settlement.ledgerStatus ?? 'dispatched',
                cause: error,
                details: {
                  provider,
                  model,
                  route,
                  ...(errorCode ? { errorCode } : {}),
                },
              },
            );
            return { ...settlement, unknownError };
          }
          return settlement;
        } finally {
          await permit.release();
        }
      },
      cancel: async errorCode => {
        if (settled) {
          return {
            reservationId: reservation?.reservation_id ?? null,
            idempotencyKey,
            ledgerEntryId: null,
            outcome: dispatched ? 'outcome_unknown' : 'unsent',
          };
        }
        settled = true;
        permit.recordNeutral();
        const outcome: BudgetReconcileOutcome = dispatched ? 'outcome_unknown' : 'unsent';
        try {
          const settlement = await settleLedger(
            outcome,
            { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
            null,
            errorCode ?? (dispatched ? 'aborted_after_dispatch' : 'unsent'),
            false,
          );
          if (outcome === 'outcome_unknown' && reservation && ledger) {
            return {
              ...settlement,
              unknownError: new OutcomeUnknownError(
                'Model call was interrupted after outbound dispatch; budget remains conservatively held until late reconciliation',
                {
                  code: settlement.reconcileFailed ? 'BUDGET_RECONCILE_PENDING' : 'OUTCOME_UNKNOWN',
                  reservationId: reservation.reservation_id,
                  idempotencyKey,
                  ledgerStatus: settlement.ledgerStatus ?? 'dispatched',
                  details: { provider, model, route, errorCode: errorCode ?? 'aborted_after_dispatch' },
                },
              ),
            };
          }
          return settlement;
        } finally {
          await permit.release();
        }
      },
      release: async () => {
        if (!settled) {
          await session.cancel(dispatched ? 'aborted_after_dispatch' : 'released_before_dispatch');
          return;
        }
        await permit.release();
      },
    };
    return session;
  }

  /** Reads back a persisted recoverable reconciliation handle from Foundry's PG outbox. */
  async getReconciliationHandle(
    reservationId: string,
    ownerOrScope?: string | { owner?: string; ontologyId?: string; tenantId?: string },
  ): Promise<ModelEgressReconciliationHandle | null> {
    const meta = typeof ownerOrScope === 'string' ? { owner: ownerOrScope } : ownerOrScope;
    const scope = this.computeScope(meta?.owner, meta?.ontologyId, meta?.tenantId);
    const handle = await this.loadReconciliationHandle(reservationId, ownerOrScope);
    if (!handle) return null;
    if (!scope) return handle.idempotencyKey.startsWith(scopedKeyRoot) ? null : handle;
    return handle.tenantId === scope.tenantId && handle.route === 'compute_registry'
      && handle.idempotencyKey.startsWith(scope.prefix) ? handle : null;
  }

  private async loadReconciliationHandle(
    reservationId: string,
    ownerOrScope?: string | { owner?: string; tenantId?: string },
  ): Promise<ModelEgressReconciliationHandle | null> {
    if (!this.db) return null;
    await this.ensureOutboxStrict();
    const scope = typeof ownerOrScope === 'string' ? { owner: ownerOrScope } : (ownerOrScope ?? {});
    const where: string[] = ['reservation_id = $1'];
    const params: unknown[] = [reservationId.trim()];
    if (scope.owner) {
      params.push(scope.owner);
      where.push(`owner = $${params.length}`);
    }
    if (scope.tenantId) {
      params.push(scope.tenantId);
      where.push(`tenant_id = $${params.length}`);
    }
    const { rows } = await this.db.query<Record<string, unknown>>(
      `SELECT * FROM ${this.db.schema}.model_egress_reconciliations WHERE ${where.join(' AND ')}`,
      params,
    );
    return rows[0] ? mapOutboxRow(rows[0]) : null;
  }

  /** Lists persisted recoverable reconciliation handles strictly scoped by `(owner, tenant_id)`. */
  async listReconciliationHandles(
    owner: string,
    options?: { ontologyId?: string; tenantId?: string; status?: BudgetReservationStatus; limit?: number },
  ): Promise<ModelEgressReconciliationHandle[]> {
    if (!this.db) return [];
    await this.ensureOutboxStrict();
    const scope = this.computeScope(owner, options?.ontologyId, options?.tenantId);
    const tenantId = scope?.tenantId ?? this.resolveEffectiveTenantId(options?.tenantId);
    if (!tenantId) {
      if (this.isLedgerEnforced) {
        throw new ServiceUnavailable('Cannot list ModelEgress reconciliations: Agents budget tenant_id is not configured', {
          retryable: false,
          details: { failClosed: true, reason: 'ledger_tenant_unconfigured' },
        });
      }
      return [];
    }
    const limit = Math.max(1, Math.min(200, Math.trunc(options?.limit ?? 50)));
    const filter = scope
      ? "route = 'compute_registry' AND starts_with(idempotency_key, $3)"
      : 'NOT starts_with(idempotency_key, $3)';
    const { rows } = await this.db.query<Record<string, unknown>>(
      `SELECT * FROM ${this.db.schema}.model_egress_reconciliations
        WHERE owner = $1 AND tenant_id = $2 AND ${filter} AND ($4::text IS NULL OR status = $4)
        ORDER BY updated_at DESC LIMIT $5`,
      [owner, tenantId, scope?.prefix ?? scopedKeyRoot, options?.status ?? null, limit],
    );
    return rows.map(mapOutboxRow);
  }

  /**
   * Delivers a late final reconciliation (`succeeded`, `failed_unbilled`, `unsent`, or conservative
   * `outcome_unknown`) for a verified local `model_egress_reconciliations` handle matching
   * `(owner, tenant_id)`.
   *
   * Security & immutability guarantees (strict fail-closed):
   * - `404 NotFound` when the local handle is missing or belongs to another owner/tenant (0 ledger calls).
   * - `409 Conflict` (`dispatched_unsent_forbidden`) when `outcome === 'unsent'` targets a handle whose
   *   persisted state is already `status !== 'reserved'` (0 ledger calls).
   * - **Immutable persisted facts**: Once PG has persisted final facts (`outcome` + `actual_*`), ONLY
   *   those exact persisted facts may be replayed. Any caller (ordinary or operator) attempting to supply
   *   conflicting `outcome`, `actual`, or `providerRequestId` is rejected fail-closed with `409 Conflict`
   *   (`reconcile_facts_immutable`, `ledgerCode: 'RECONCILE_CONFLICT'`) without altering PG or hitting ledger.
   * - **No unverified settlement of unknown outcomes**: When PG has NO persisted final facts (`outcome`
   *   is `null` or `'outcome_unknown'`), supplying any balance-settling / hold-releasing outcome
   *   (`failed_unbilled`, `succeeded`, `unsent`) requires explicit `authorizedOverride === true` (mapped
   *   from dedicated scope `budget:reconcile:override` on HTTP), otherwise fails closed with `403 Forbidden`
   *   (`reconcile_override_unauthorized`, 0 ledger calls, 100% hold preserved). Reconciling as
   *   `outcome_unknown` (conservative hold refresh only, 0 release) remains permitted for recovery.
   */
  async reconcileReservation(input: LateReconcileReservationInput): Promise<ModelEgressSettlement> {
    const scope = this.computeScope(input.owner, input.ontologyId, input.tenantId);
    if (scope && (!this.db || (input.route && input.route !== 'compute_registry'))) {
      throw new NotFound('ModelEgress reconciliation handle not found');
    }
    const ledger = scope?.ledger ?? this.resolveLedgerState().ledger;
    if (!ledger) {
      throw new ServiceUnavailable('Cannot reconcile reservation: Agents budget ledger is not configured', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_unconfigured', reservationId: input.reservationId },
      });
    }
    const tenantId = scope?.tenantId ?? this.resolveEffectiveTenantId(input.tenantId, ledger);
    if (!tenantId) {
      throw new ServiceUnavailable('Cannot reconcile reservation: Agents budget tenant_id is not configured', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_tenant_unconfigured', reservationId: input.reservationId },
      });
    }

    let existing: ModelEgressReconciliationHandle | null = null;
    if (this.db) {
      existing = await this.getReconciliationHandle(input.reservationId, {
        ontologyId: input.ontologyId,
        ...(input.owner ? { owner: input.owner } : {}),
        tenantId,
      });
      if (!existing) {
        throw new NotFound('ModelEgress reconciliation handle not found');
      }
    }

    if (existing && input.outcome === 'unsent' && existing.status !== 'reserved') {
      throw new Conflict('Cannot reconcile an already-dispatched or settled ModelEgress reservation as unsent', {
        code: 'CONFLICT',
        retryable: false,
        details: {
          failClosed: true,
          reason: 'dispatched_unsent_forbidden',
          ledgerCode: 'RECONCILE_CONFLICT',
          reservationId: existing.reservationId,
          status: existing.status,
        },
      });
    }

    const provider = input.provider ?? existing?.provider ?? 'unknown';
    const model = input.model ?? existing?.model ?? 'unknown';
    const route: ModelEgressRoute = input.route ?? existing?.route ?? 'compute_registry';

    let effectiveOutcome: BudgetReconcileOutcome;
    let inputTokens: number;
    let outputTokens: number;
    let actualCostMicrousd: number;
    let providerRequestId: string | null;
    let errorCode: string | null;

    if (existing && hasPersistedFinalFacts(existing)) {
      // Immutable persisted PG facts: strictly replay ONLY persisted facts; reject any conflicting override!
      const persistedOutcome = existing.outcome!;
      const persistedBillable = isBillableOutcome(persistedOutcome);
      const persistedInput = persistedBillable ? existing.actualInputTokens! : 0;
      const persistedOutput = persistedBillable ? existing.actualOutputTokens! : 0;
      const persistedCost = persistedBillable ? existing.actualCostMicrousd! : 0;
      const persistedProviderReqId = existing.providerRequestId ?? null;

      if (input.outcome !== undefined && input.outcome !== persistedOutcome) {
        throw new Conflict('Cannot override immutable persisted ModelEgress reconciliation outcome', {
          code: 'CONFLICT',
          retryable: false,
          details: {
            failClosed: true,
            reason: 'reconcile_facts_immutable',
            ledgerCode: 'RECONCILE_CONFLICT',
            reservationId: existing.reservationId,
          },
        });
      }
      if (input.actual !== undefined) {
        const reqIn = input.actual.input_tokens !== undefined ? Math.max(0, Math.trunc(input.actual.input_tokens)) : persistedInput;
        const reqOut = input.actual.output_tokens !== undefined ? Math.max(0, Math.trunc(input.actual.output_tokens)) : persistedOutput;
        const reqCost = input.actual.actual_cost_microusd !== undefined
          ? Math.max(0, Math.trunc(input.actual.actual_cost_microusd))
          : persistedCost;
        if (reqIn !== persistedInput || reqOut !== persistedOutput || reqCost !== persistedCost) {
          throw new Conflict('Cannot override immutable persisted ModelEgress actual usage', {
            code: 'CONFLICT',
            retryable: false,
            details: {
              failClosed: true,
              reason: 'reconcile_facts_immutable',
              ledgerCode: 'RECONCILE_CONFLICT',
              reservationId: existing.reservationId,
            },
          });
        }
      }
      if (input.providerRequestId !== undefined) {
        const reqProviderId = sanitizeNullableId(input.providerRequestId, 256);
        if (reqProviderId !== persistedProviderReqId) {
          throw new Conflict('Cannot override immutable persisted ModelEgress providerRequestId', {
            code: 'CONFLICT',
            retryable: false,
            details: {
              failClosed: true,
              reason: 'reconcile_facts_immutable',
              ledgerCode: 'RECONCILE_CONFLICT',
              reservationId: existing.reservationId,
            },
          });
        }
      }
      if (input.errorCode !== undefined && persistedOutcome === 'succeeded' && sanitizeNullableId(input.errorCode, 160) !== null) {
        throw new Conflict('Cannot attach errorCode to an immutable succeeded ModelEgress handle', {
          code: 'CONFLICT',
          retryable: false,
          details: {
            failClosed: true,
            reason: 'reconcile_facts_immutable',
            ledgerCode: 'RECONCILE_CONFLICT',
            reservationId: existing.reservationId,
          },
        });
      }

      effectiveOutcome = persistedOutcome;
      inputTokens = persistedInput;
      outputTokens = persistedOutput;
      actualCostMicrousd = persistedCost;
      providerRequestId = persistedProviderReqId;
      errorCode = persistedOutcome === 'succeeded' ? null : existing.errorCode;
    } else {
      // Unknown-outcome handle (no persisted final provider facts in PG).
      // Any already-bound provider_request_id (either bound-value OR bound-absent) is strictly immutable,
      // EXCEPT an unhydrated incomplete terminal mirror (status='settled'/'released' with all concrete facts NULL
      // and provider_request_id=NULL) whose remote identity has not yet been hydrated!
      const existingIsUnhydratedMirror = Boolean(
        existing && isIncompleteTerminalMirror(existing) && existing.providerRequestId === null,
      );
      if (existing && existing.providerRequestIdBound && !existingIsUnhydratedMirror && input.providerRequestId !== undefined) {
        const reqProviderId = sanitizeNullableId(input.providerRequestId, 256);
        if (reqProviderId !== existing.providerRequestId) {
          throw new Conflict('Cannot override immutable persisted ModelEgress providerRequestId', {
            code: 'CONFLICT',
            retryable: false,
            details: {
              failClosed: true,
              reason: 'reconcile_facts_immutable',
              ledgerCode: 'RECONCILE_CONFLICT',
              reservationId: existing.reservationId,
            },
          });
        }
      }

      const inferredOutcome: BudgetReconcileOutcome | undefined = input.outcome
        ?? (existing?.outcome === 'outcome_unknown'
          || existing?.status === 'dispatching'
          || existing?.status === 'dispatched'
          || existing?.status === 'held_unknown'
          || existing?.status === 'expired_held_unknown'
          ? 'outcome_unknown'
          : undefined);
      if (!inferredOutcome) {
        throw new Conflict('Late reconciliation requires an explicit outcome when no persisted outcome exists', {
          code: 'CONFLICT',
          retryable: false,
          details: { reason: 'missing_reconcile_outcome', reservationId: input.reservationId },
        });
      }
      if (existing && inferredOutcome === 'unsent' && existing.status !== 'reserved') {
        throw new Conflict('Cannot reconcile an already-dispatched or settled ModelEgress reservation as unsent', {
          code: 'CONFLICT',
          retryable: false,
          details: {
            failClosed: true,
            reason: 'dispatched_unsent_forbidden',
            ledgerCode: 'RECONCILE_CONFLICT',
            reservationId: existing.reservationId,
            status: existing.status,
          },
        });
      }

      effectiveOutcome = inferredOutcome;
      if (effectiveOutcome === 'outcome_unknown') {
        // Conservative hold refresh only (zero budget release): reject non-zero actuals and
        // forbid ordinary callers from setting or altering providerRequestId.
        if (
          input.actual !== undefined
          && (
            (input.actual.input_tokens ?? 0) > 0
            || (input.actual.output_tokens ?? 0) > 0
            || (input.actual.actual_cost_microusd ?? 0) > 0
          )
        ) {
          throw new InvalidInput('Conservative outcome_unknown reconciliation cannot carry non-zero actual usage');
        }
        if (input.authorizedOverride !== true && input.providerRequestId !== undefined) {
          throw new PermissionDenied(
            'Ordinary outcome_unknown refresh is freeze-only and cannot set or alter providerRequestId',
            {
              details: {
                failClosed: true,
                reason: 'reconcile_override_unauthorized',
                reservationId: existing?.reservationId ?? input.reservationId,
                ...(existing ? { status: existing.status } : {}),
                requiredScope: MODEL_EGRESS_RECONCILE_OVERRIDE_SCOPE,
              },
            },
          );
        }
        inputTokens = 0;
        outputTokens = 0;
        actualCostMicrousd = 0;
        providerRequestId = existing?.providerRequestId
          ?? (input.authorizedOverride === true ? sanitizeNullableId(input.providerRequestId, 256) : null);
        errorCode = sanitizeNullableId(input.errorCode ?? existing?.errorCode, 160);
      } else {
        // Balance-settling or hold-releasing outcome on unknown-outcome handle requires dedicated override authorization!
        if (input.authorizedOverride !== true) {
          throw new PermissionDenied(
            'Settling an unknown-outcome ModelEgress reservation without persisted provider facts requires dedicated reconciliation override authorization',
            {
              details: {
                failClosed: true,
                reason: 'reconcile_override_unauthorized',
                reservationId: existing?.reservationId ?? input.reservationId,
                ...(existing ? { status: existing.status } : {}),
                requiredScope: MODEL_EGRESS_RECONCILE_OVERRIDE_SCOPE,
              },
            },
          );
        }
        if (isBillableOutcome(effectiveOutcome)) {
          if (!input.actual) {
            throw new InvalidInput(`Authorized settlement of a ${effectiveOutcome} unknown-outcome reservation requires explicit actual usage`);
          }
          inputTokens = Math.max(0, Math.trunc(input.actual.input_tokens ?? 0));
          outputTokens = Math.max(0, Math.trunc(input.actual.output_tokens ?? 0));
          actualCostMicrousd = input.actual.actual_cost_microusd !== undefined
            ? Math.max(0, Math.trunc(input.actual.actual_cost_microusd))
            : estimateCostMicrousd(inputTokens, outputTokens);
          providerRequestId = sanitizeNullableId(input.providerRequestId ?? existing?.providerRequestId, 256);
          errorCode = effectiveOutcome === 'succeeded'
            ? null
            : sanitizeNullableId(input.errorCode ?? existing?.errorCode, 160);
        } else {
          inputTokens = 0;
          outputTokens = 0;
          actualCostMicrousd = 0;
          providerRequestId = sanitizeNullableId(input.providerRequestId ?? existing?.providerRequestId, 256);
          errorCode = sanitizeNullableId(input.errorCode ?? existing?.errorCode, 160);
        }
      }
    }

    // Atomically serialize `provider_request_id` in PG BEFORE forwarding to Agents ledger using the
    // 3-state model (`unbound` | `bound-absent` | `bound-value`) with an in-flight tentative claim token:
    //   - Non-null `providerRequestId`: binds `<id>` only when `unbound` or already equal to `<id>`;
    //     if already `bound-absent` or bound to a different `<id>`, rejects locally with 409 (0 ledger calls).
    //   - Explicit `input.providerRequestId === null` (or blank normalized to null): requires `provider_request_id IS NULL`
    //     (rejects 409 if already `bound-value`) and seals `bound-absent` on final outcomes.
    //   - Omitted `input.providerRequestId === undefined`:
    //       * Final outcomes (`succeeded` / `failed` / `canceled` / `failed_unbilled` / `unsent`): atomically seals
    //         `provider_request_id_bound = true` (`unbound` -> `bound-absent`, or inherits existing `bound-value`).
    //       * Non-terminal `outcome_unknown`: reads latest binding snapshot without sealing `unbound`, and guards
    //         its post-response write with `expectedBinding` so a delayed refresh NEVER overwrites a newer
    //         authorized binding or claim token.
    //   - On deterministic ledger rejection (`409`/`400`/`403`/`422`) with an unconfirmed tentative claim:
    //       * `{ status: 'found', entry }` -> atomically heal PG to authoritative ledger truth (all outcomes & actuals);
    //       * `{ status: 'not_found' }` -> CAS-revert ONLY if exact tentative claim token is still unchanged;
    //       * `{ status: 'lookup_failed' }` -> NEVER clear `provider_request_id`, `bound`, or `claim_token`!
    const claimToken = randomUUID();
    let acquiredTentativeClaim = false;
    let effectiveTentativeClaimToken: string | null = null;
    let expectedProviderRequestId: string | null = existing?.providerRequestId ?? null;
    let expectedBound: boolean = existing?.providerRequestIdBound ?? false;
    let expectedClaimToken: string | null = null;
    const callerOmittedProviderRequestId = input.providerRequestId === undefined;
    const isIncompleteMirror = Boolean(existing && isIncompleteTerminalMirror(existing));
    if (this.db && existing) {
      const isFinalOutcome = effectiveOutcome !== 'outcome_unknown';
      const explicitNull = input.providerRequestId !== undefined && sanitizeNullableId(input.providerRequestId, 256) === null;
      if (isIncompleteMirror && existing.providerRequestId === null && isFinalOutcome && (callerOmittedProviderRequestId || explicitNull)) {
        // Incomplete terminal mirror with omitted or null providerRequestId: NEVER prematurely seal
        // `bound-absent` (`NULL`) locally! Hydrate remote identity from verified authoritative GET first.
        const snapshotFacts = await this.lookupAuthoritativeTerminalFacts({
          ledger,
          tenantId,
          reservationId: existing.reservationId,
          provider,
          model,
          route,
          pgReservedTokens: existing.reservedTokens,
          pgReservedCostMicrousd: existing.reservedCostMicrousd,
        });
        if (!snapshotFacts) {
          throw new ServiceUnavailable(
            'ModelEgress incomplete terminal mirror hydration requires verified authoritative GET identity before persisting',
            {
              retryable: true,
              details: {
                failClosed: true,
                reason: 'ledger_lookup_failed',
                reservationId: existing.reservationId,
                provider,
                model,
                route,
              },
            },
          );
        }
        if (explicitNull && snapshotFacts.providerRequestId !== null) {
          throw new Conflict('Cannot override immutable persisted ModelEgress providerRequestId', {
            code: 'CONFLICT',
            retryable: false,
            details: {
              failClosed: true,
              reason: 'reconcile_facts_immutable',
              ledgerCode: 'RECONCILE_CONFLICT',
              reservationId: existing.reservationId,
            },
          });
        }
        if (callerOmittedProviderRequestId) {
          providerRequestId = snapshotFacts.providerRequestId;
        }
        const snapBinding = await this.getBindingSnapshot({
          owner: existing.owner,
          tenantId: existing.tenantId,
          reservationId: existing.reservationId,
        });
        effectiveTentativeClaimToken = snapBinding?.claimToken ?? null;
        expectedProviderRequestId = snapBinding?.providerRequestId ?? existing.providerRequestId;
        expectedBound = snapBinding?.providerRequestIdBound ?? existing.providerRequestIdBound;
        expectedClaimToken = snapBinding?.claimToken ?? null;
      } else if (providerRequestId !== null) {
        const bound = await this.db.query<{
          provider_request_id: string | null;
          provider_request_id_bound: boolean;
          provider_request_id_claim_token: string | null;
          status: string;
        }>(
          `UPDATE ${this.db.schema}.model_egress_reconciliations
              SET provider_request_id = $4,
                  provider_request_id_bound = true,
                  provider_request_id_claim_token = CASE
                    WHEN provider_request_id_bound = false
                      OR (
                        status IN ('settled', 'released')
                        AND provider_request_id IS NULL
                        AND outcome IS NULL
                        AND ledger_entry_id IS NULL
                        AND actual_input_tokens IS NULL
                        AND actual_output_tokens IS NULL
                        AND actual_cost_microusd IS NULL
                      )
                      THEN $5
                    ELSE provider_request_id_claim_token
                  END,
                  updated_at = clock_timestamp()
            WHERE owner = $1 AND tenant_id = $2 AND reservation_id = $3
              AND (
                (
                  provider_request_id_bound = false
                  AND status NOT IN ('settled', 'released')
                )
                OR (
                  status IN ('settled', 'released')
                  AND provider_request_id IS NULL
                  AND outcome IS NULL
                  AND ledger_entry_id IS NULL
                  AND actual_input_tokens IS NULL
                  AND actual_output_tokens IS NULL
                  AND actual_cost_microusd IS NULL
                )
                OR provider_request_id = $4
              )
            RETURNING provider_request_id, provider_request_id_bound, provider_request_id_claim_token, status`,
          [existing.owner, existing.tenantId, existing.reservationId, providerRequestId, claimToken],
        );
        if (bound.rowCount !== 1 || bound.rows.length !== 1) {
          throw new Conflict('Cannot override immutable persisted ModelEgress providerRequestId', {
            code: 'CONFLICT',
            retryable: false,
            details: {
              failClosed: true,
              reason: 'reconcile_facts_immutable',
              ledgerCode: 'RECONCILE_CONFLICT',
              reservationId: existing.reservationId,
            },
          });
        }
        const row = bound.rows[0]!;
        const rowClaimToken = row.provider_request_id_claim_token ?? null;
        acquiredTentativeClaim = rowClaimToken === claimToken;
        effectiveTentativeClaimToken = rowClaimToken;
        expectedProviderRequestId = row.provider_request_id ?? null;
        expectedBound = Boolean(row.provider_request_id_bound);
        expectedClaimToken = rowClaimToken;
      } else if (explicitNull) {
        const bound = isFinalOutcome
          ? await this.db.query<{
              provider_request_id: string | null;
              provider_request_id_bound: boolean;
              provider_request_id_claim_token: string | null;
              status: string;
            }>(
              `UPDATE ${this.db.schema}.model_egress_reconciliations
                  SET provider_request_id_bound = true,
                      provider_request_id_claim_token = CASE
                        WHEN provider_request_id_bound = false THEN $4
                        ELSE provider_request_id_claim_token
                      END,
                      updated_at = clock_timestamp()
                WHERE owner = $1 AND tenant_id = $2 AND reservation_id = $3
                  AND provider_request_id IS NULL
                RETURNING provider_request_id, provider_request_id_bound, provider_request_id_claim_token, status`,
              [existing.owner, existing.tenantId, existing.reservationId, claimToken],
            )
          : await this.db.query<{
              provider_request_id: string | null;
              provider_request_id_bound: boolean;
              provider_request_id_claim_token: string | null;
              status: string;
            }>(
              `SELECT provider_request_id, provider_request_id_bound, provider_request_id_claim_token, status
                 FROM ${this.db.schema}.model_egress_reconciliations
                WHERE owner = $1 AND tenant_id = $2 AND reservation_id = $3
                  AND provider_request_id IS NULL`,
              [existing.owner, existing.tenantId, existing.reservationId],
            );
        if (bound.rows.length !== 1) {
          throw new Conflict('Cannot override immutable persisted ModelEgress providerRequestId', {
            code: 'CONFLICT',
            retryable: false,
            details: {
              failClosed: true,
              reason: 'reconcile_facts_immutable',
              ledgerCode: 'RECONCILE_CONFLICT',
              reservationId: existing.reservationId,
            },
          });
        }
        const row = bound.rows[0]!;
        const rowClaimToken = row.provider_request_id_claim_token ?? null;
        acquiredTentativeClaim = isFinalOutcome && rowClaimToken === claimToken;
        effectiveTentativeClaimToken = rowClaimToken;
        expectedProviderRequestId = row.provider_request_id ?? null;
        expectedBound = Boolean(row.provider_request_id_bound);
        expectedClaimToken = rowClaimToken;
      } else if (isFinalOutcome) {
        const sealed = await this.db.query<{
          provider_request_id: string | null;
          provider_request_id_bound: boolean;
          provider_request_id_claim_token: string | null;
          status: string;
        }>(
          `UPDATE ${this.db.schema}.model_egress_reconciliations
              SET provider_request_id_bound = true,
                  provider_request_id_claim_token = CASE
                    WHEN provider_request_id_bound = false THEN $4
                    ELSE provider_request_id_claim_token
                  END,
                  updated_at = clock_timestamp()
            WHERE owner = $1 AND tenant_id = $2 AND reservation_id = $3
            RETURNING provider_request_id, provider_request_id_bound, provider_request_id_claim_token, status`,
          [existing.owner, existing.tenantId, existing.reservationId, claimToken],
        );
        const row = sealed.rows[0];
        if (row?.provider_request_id) {
          providerRequestId = row.provider_request_id;
        }
        const rowClaimToken = row?.provider_request_id_claim_token ?? null;
        acquiredTentativeClaim = rowClaimToken === claimToken;
        effectiveTentativeClaimToken = rowClaimToken;
        expectedProviderRequestId = row?.provider_request_id ?? null;
        expectedBound = Boolean(row?.provider_request_id_bound ?? true);
        expectedClaimToken = rowClaimToken;
      } else {
        const latest = await this.db.query<{
          provider_request_id: string | null;
          provider_request_id_bound: boolean;
          provider_request_id_claim_token: string | null;
        }>(
          `SELECT provider_request_id, provider_request_id_bound, provider_request_id_claim_token
             FROM ${this.db.schema}.model_egress_reconciliations
            WHERE owner = $1 AND tenant_id = $2 AND reservation_id = $3`,
          [existing.owner, existing.tenantId, existing.reservationId],
        );
        const row = latest.rows[0];
        if (row?.provider_request_id) {
          providerRequestId = row.provider_request_id;
        }
        const rowClaimToken = row?.provider_request_id_claim_token ?? null;
        effectiveTentativeClaimToken = rowClaimToken;
        expectedProviderRequestId = row?.provider_request_id ?? null;
        expectedBound = Boolean(row?.provider_request_id_bound);
        expectedClaimToken = rowClaimToken;
      }
    }

    let reconciliation: BudgetReconcileResponse;
    let rawReconciliation: BudgetReconcileResponse;
    try {
      const effectiveBillable = isBillableOutcome(effectiveOutcome);
      rawReconciliation = await ledger.reconcile(
        input.reservationId,
        {
          outcome: effectiveOutcome,
          actual: {
            input_tokens: effectiveBillable ? inputTokens : 0,
            output_tokens: effectiveBillable ? outputTokens : 0,
            actual_cost_microusd: effectiveBillable ? actualCostMicrousd : 0,
          },
          provider_request_id: providerRequestId,
          error_code: errorCode,
        },
        { provider, model, route, tenantId },
        input.signal ?? AbortSignal.timeout(this.reconcileTimeoutMs),
      );
      assertValidRawReconcileResponse(rawReconciliation, effectiveOutcome, {
        reservationId: existing?.reservationId ?? input.reservationId.trim(),
        provider,
        model,
        route,
      });
      reconciliation = normalizeReconcileResponseStatus(rawReconciliation);
    } catch (reconcileError) {
      const tentativeClaimToRecover = acquiredTentativeClaim ? claimToken : effectiveTentativeClaimToken;
      if (this.db && existing && tentativeClaimToRecover !== null && isDeterministicLedgerRejection(reconcileError)) {
        const healAndMaybeReplay = async (
          rawFacts: Parameters<typeof validateAuthoritativeTerminalFacts>[0],
        ): Promise<BudgetReconcileResponse> => {
          const facts = validateAuthoritativeTerminalFacts(rawFacts);
          if (!facts) {
            // Incomplete/corrupt terminal facts: FAIL CLOSED and preserve PG non-terminal pending state!
            throw reconcileError;
          }
          if (isPostDispatchHandleStatus(existing.status) && facts.outcome === 'unsent') {
            throw reconcileError;
          }
          if (
            (existing.reservedTokens !== null && facts.reservedTokens !== null && facts.reservedTokens !== existing.reservedTokens)
            || (existing.reservedCostMicrousd !== null && facts.reservedCostMicrousd !== null && facts.reservedCostMicrousd !== existing.reservedCostMicrousd)
          ) {
            throw reconcileError;
          }
          await this.healOutboxFromAuthoritativeTerminalFacts({ existing, facts }).catch(() => null);
          const authoritativeBillable = isBillableOutcome(facts.outcome);
          const callerMatchesAuthoritative = callerOmittedProviderRequestId
            && effectiveOutcome === facts.outcome
            && (
              !authoritativeBillable
              || (
                inputTokens === facts.inputTokens
                && outputTokens === facts.outputTokens
                && actualCostMicrousd === facts.costMicrousd
              )
            );
          if (!callerMatchesAuthoritative) {
            throw reconcileError;
          }
          providerRequestId = facts.providerRequestId;
          const replayedRaw = await ledger.reconcile(
            input.reservationId,
            {
              outcome: facts.outcome,
              actual: {
                input_tokens: facts.inputTokens,
                output_tokens: facts.outputTokens,
                actual_cost_microusd: facts.costMicrousd,
              },
              provider_request_id: facts.providerRequestId,
              error_code: facts.errorCode,
            },
            { provider, model, route, tenantId },
            input.signal ?? AbortSignal.timeout(this.reconcileTimeoutMs),
          );
          assertValidRawReconcileResponse(replayedRaw, facts.outcome, {
            reservationId: existing.reservationId,
            provider,
            model,
            route,
          });
          return normalizeReconcileResponseStatus(replayedRaw);
        };

        // Step A: Query authoritative reservation state FIRST (`GET /v1/budgets/reservations/{id}`).
        // Only a confirmed non-terminal reservation with `provider_request_id_bound === false &&
        // provider_request_id === null` proves the server is unbound and authorizes CAS-reverting a
        // tentative claim. Empty `/v1/budgets/ledger` or 404/405/501/503 NEVER clears a tentative claim!
        const resLookup = await ledger.getReservationById(
          tenantId,
          existing.reservationId,
          { provider, model, route },
          AbortSignal.timeout(Math.min(this.reconcileTimeoutMs, 4_000)),
        );

        if (resLookup.status === 'found') {
          const remoteRes = resLookup.reservation;
          if (
            remoteRes.reservation_id !== existing.reservationId
            || remoteRes.tenant_id !== tenantId
            || (existing.reservedTokens !== null && remoteRes.reserved_tokens !== null && remoteRes.reserved_tokens !== existing.reservedTokens)
            || (existing.reservedCostMicrousd !== null && remoteRes.reserved_cost_microusd !== null && remoteRes.reserved_cost_microusd !== existing.reservedCostMicrousd)
          ) {
            throw reconcileError;
          }
          if (remoteRes.status === 'settled' || remoteRes.status === 'released') {
            const remoteTotal = (remoteRes.actual_input_tokens ?? 0) + (remoteRes.actual_output_tokens ?? 0);
            const remoteCost = remoteRes.actual_cost_microusd ?? 0;
            const effResTokens = existing.reservedTokens ?? remoteRes.reserved_tokens;
            const effResCost = existing.reservedCostMicrousd ?? remoteRes.reserved_cost_microusd;
            if (
              (effResTokens !== null && remoteRes.released_tokens !== undefined && remoteRes.released_tokens !== null && remoteRes.released_tokens !== Math.max(0, effResTokens - remoteTotal))
              || (effResCost !== null && remoteRes.released_cost_microusd !== undefined && remoteRes.released_cost_microusd !== null && remoteRes.released_cost_microusd !== Math.max(0, effResCost - remoteCost))
            ) {
              throw reconcileError;
            }
            reconciliation = await healAndMaybeReplay({
              outcome: remoteRes.settled_outcome,
              ledgerEntryId: remoteRes.ledger_entry_id,
              inputTokens: remoteRes.actual_input_tokens,
              outputTokens: remoteRes.actual_output_tokens,
              costMicrousd: remoteRes.actual_cost_microusd,
              providerRequestId: remoteRes.provider_request_id,
              errorCode: remoteRes.error_code,
              reservedTokens: remoteRes.reserved_tokens,
              reservedCostMicrousd: remoteRes.reserved_cost_microusd,
            });
          } else if (remoteRes.provider_request_id_bound) {
            // Confirmed non-terminal bound reservation (e.g. `held_unknown` with `provider_request_id='X'`):
            // sync/preserve server's confirmed binding and NEVER clear `provider_request_id`!
            await this.syncOutboxFromAuthoritativeNonTerminalReservation({
              existing,
              reservation: remoteRes,
            }).catch(() => null);
            throw reconcileError;
          } else if (remoteRes.provider_request_id === null) {
            // Authoritatively proven non-terminal AND unbound (`provider_request_id_bound === false &&
            // provider_request_id === null`): safely CAS-revert ONLY if exact tentative claim token matches.
            const reverted = await this.db.query(
              `UPDATE ${this.db.schema}.model_egress_reconciliations
                  SET provider_request_id = NULL,
                      provider_request_id_bound = false,
                      provider_request_id_claim_token = NULL,
                      updated_at = clock_timestamp()
                WHERE owner = $1
                  AND tenant_id = $2
                  AND reservation_id = $3
                  AND provider_request_id_claim_token = $4
                  AND status NOT IN ('settled', 'released')`,
              [existing.owner, existing.tenantId, existing.reservationId, tentativeClaimToRecover],
            ).catch(() => ({ rowCount: 0 }));

            if (
              callerOmittedProviderRequestId
              && !acquiredTentativeClaim
              && providerRequestId !== null
              && (reverted.rowCount ?? 0) === 1
              && effectiveOutcome !== 'outcome_unknown'
            ) {
              const retryClaimToken = randomUUID();
              const reSealed = await this.db.query<{
                provider_request_id: string | null;
                provider_request_id_bound: boolean;
                provider_request_id_claim_token: string | null;
              }>(
                `UPDATE ${this.db.schema}.model_egress_reconciliations
                    SET provider_request_id_bound = true,
                        provider_request_id_claim_token = CASE
                          WHEN provider_request_id_bound = false THEN $4
                          ELSE provider_request_id_claim_token
                        END,
                        updated_at = clock_timestamp()
                  WHERE owner = $1 AND tenant_id = $2 AND reservation_id = $3
                    AND status NOT IN ('settled', 'released')
                  RETURNING provider_request_id, provider_request_id_bound, provider_request_id_claim_token`,
                [existing.owner, existing.tenantId, existing.reservationId, retryClaimToken],
              );
              let retryProviderId: string | null = reSealed.rows[0]?.provider_request_id ?? null;
              const retryAcquired = reSealed.rows[0]?.provider_request_id_claim_token === retryClaimToken;
              if (reSealed.rows.length === 0) {
                const latestHandle = await this.loadReconciliationHandle(existing.reservationId, {
                  owner: existing.owner,
                  tenantId: existing.tenantId,
                });
                retryProviderId = latestHandle?.providerRequestId ?? null;
              }
              providerRequestId = retryProviderId;
              expectedProviderRequestId = retryProviderId;
              expectedBound = Boolean(reSealed.rows[0]?.provider_request_id_bound ?? true);
              expectedClaimToken = reSealed.rows[0]?.provider_request_id_claim_token ?? null;
              const retryBillable = isBillableOutcome(effectiveOutcome);
              try {
                const retryRaw = await ledger.reconcile(
                  input.reservationId,
                  {
                    outcome: effectiveOutcome,
                    actual: {
                      input_tokens: retryBillable ? inputTokens : 0,
                      output_tokens: retryBillable ? outputTokens : 0,
                      actual_cost_microusd: retryBillable ? actualCostMicrousd : 0,
                    },
                    provider_request_id: retryProviderId,
                    error_code: errorCode,
                  },
                  { provider, model, route, tenantId },
                  input.signal ?? AbortSignal.timeout(this.reconcileTimeoutMs),
                );
                assertValidRawReconcileResponse(retryRaw, effectiveOutcome, {
                  reservationId: existing.reservationId,
                  provider,
                  model,
                  route,
                });
                reconciliation = normalizeReconcileResponseStatus(retryRaw);
              } catch (retryError) {
                if (retryAcquired && isDeterministicLedgerRejection(retryError)) {
                  const recheck = await ledger.getReservationById(
                    tenantId,
                    existing.reservationId,
                    { provider, model, route },
                    AbortSignal.timeout(Math.min(this.reconcileTimeoutMs, 4_000)),
                  );
                  if (
                    recheck.status === 'found'
                    && recheck.reservation.reservation_id === existing.reservationId
                    && recheck.reservation.tenant_id === tenantId
                    && recheck.reservation.status !== 'settled'
                    && recheck.reservation.status !== 'released'
                    && !recheck.reservation.provider_request_id_bound
                    && recheck.reservation.provider_request_id === null
                  ) {
                    await this.db.query(
                      `UPDATE ${this.db.schema}.model_egress_reconciliations
                          SET provider_request_id = NULL,
                              provider_request_id_bound = false,
                              provider_request_id_claim_token = NULL,
                              updated_at = clock_timestamp()
                        WHERE owner = $1
                          AND tenant_id = $2
                          AND reservation_id = $3
                          AND provider_request_id_claim_token = $4
                          AND status NOT IN ('settled', 'released')`,
                      [existing.owner, existing.tenantId, existing.reservationId, retryClaimToken],
                    ).catch(() => {});
                  }
                }
                throw retryError;
              }
            } else {
              throw reconcileError;
            }
          } else {
            throw reconcileError;
          }
        } else {
          // Step B: Reservation readback unavailable (`404`/`405`/`501`/`503`/malformed/incomplete).
          // Still query `GET /v1/budgets/ledger` to heal if a complete, validated terminal ledger
          // entry exists; otherwise (`not_found` OR `lookup_failed`) FAIL CLOSED and RETAIN
          // `provider_request_id`, `provider_request_id_bound=true`, `claim_token`, `reconcile_pending=true`!
          const lookup = await ledger.findLedgerEntryByReservation(
            existing.reservationId,
            {
              provider,
              model,
              route,
              tenantId,
              expectedReserved: { tokens: existing.reservedTokens, cost_microusd: existing.reservedCostMicrousd },
            },
            AbortSignal.timeout(Math.min(this.reconcileTimeoutMs, 4_000)),
          );
          if (lookup.status === 'found') {
            const authoritativeEntry = lookup.entry;
            if (authoritativeEntry.reservation_id !== existing.reservationId || authoritativeEntry.tenant_id !== tenantId) {
              throw reconcileError;
            }
            const ledgerAcctErr = validateTerminalAccountingFields(
              authoritativeEntry as Record<string, unknown>,
              {
                input_tokens: authoritativeEntry.settled.input_tokens,
                output_tokens: authoritativeEntry.settled.output_tokens,
                total_tokens: authoritativeEntry.settled.input_tokens + authoritativeEntry.settled.output_tokens,
                actual_cost_microusd: authoritativeEntry.settled.actual_cost_microusd,
              },
              { tokens: existing.reservedTokens, cost_microusd: existing.reservedCostMicrousd },
            );
            if (ledgerAcctErr) {
              throw reconcileError;
            }
            reconciliation = await healAndMaybeReplay({
              outcome: authoritativeEntry.outcome,
              ledgerEntryId: authoritativeEntry.ledger_entry_id,
              inputTokens: authoritativeEntry.settled.input_tokens,
              outputTokens: authoritativeEntry.settled.output_tokens,
              costMicrousd: authoritativeEntry.settled.actual_cost_microusd,
              providerRequestId: authoritativeEntry.provider_request_id,
              errorCode: authoritativeEntry.error_code ?? null,
              reservedTokens: authoritativeEntry.reserved?.tokens ?? null,
              reservedCostMicrousd: authoritativeEntry.reserved?.cost_microusd ?? null,
            });
          } else {
            // `not_found` (empty final ledger) OR `lookup_failed` (`404`/`405`/`501`/`503`/corrupt/truncated):
            // NEVER clear `provider_request_id`, `provider_request_id_bound`, or `provider_request_id_claim_token`!
            throw reconcileError;
          }
        }
      } else {
        throw reconcileError;
      }
    }

    const requestedReservationId = existing?.reservationId ?? input.reservationId.trim();
    const verified = await this.verifyAndValidateReconcileResponse({
      ledger,
      tenantId,
      requestedReservationId,
      requestedOutcome: effectiveOutcome,
      requestedInputTokens: inputTokens,
      requestedOutputTokens: outputTokens,
      requestedCostMicrousd: actualCostMicrousd,
      requestedProviderRequestId: providerRequestId,
      dispatchedOrPostDispatch: Boolean(existing && isPostDispatchHandleStatus(existing.status)),
      existing,
      expectedBinding: {
        providerRequestId: expectedProviderRequestId,
        providerRequestIdBound: expectedBound,
        claimToken: expectedClaimToken,
      },
      pgReservedTokens: existing?.reservedTokens ?? null,
      pgReservedCostMicrousd: existing?.reservedCostMicrousd ?? null,
      rawReconciliation: reconciliation,
      provider,
      model,
      route,
    });
    reconciliation = verified.reconciliation;
    const stillPending = verified.stillPending;
    const ledgerEntryId = verified.ledgerEntryId;
    const settledBreakdown = verified.settledBreakdown;
    providerRequestId = verified.resolvedProviderRequestId;

    if (!stillPending && settledBreakdown && existing) {
      assertTerminalResponseMatchesPersistedHandle({
        persisted: existing,
        reservationId: requestedReservationId,
        status: reconciliation.status,
        outcome: reconciliation.outcome,
        ledgerEntryId,
        inputTokens: settledBreakdown.input_tokens,
        outputTokens: settledBreakdown.output_tokens,
        costMicrousd: settledBreakdown.actual_cost_microusd,
        providerRequestId,
      });
    }
    let authoritativeHandle: ModelEgressReconciliationHandle | null = null;
    if (existing) {
      const writeResult = await this.upsertOutboxHandle({
        reservationId: existing.reservationId,
        idempotencyKey: existing.idempotencyKey,
        owner: existing.owner,
        tenantId: existing.tenantId,
        route,
        provider,
        model,
        status: reconciliation.status,
        outcome: reconciliation.outcome,
        reconcilePending: stillPending,
        actualInputTokens: settledBreakdown ? settledBreakdown.input_tokens : null,
        actualOutputTokens: settledBreakdown ? settledBreakdown.output_tokens : null,
        actualCostMicrousd: settledBreakdown ? settledBreakdown.actual_cost_microusd : null,
        reservedTokens: existing.reservedTokens,
        reservedCostMicrousd: existing.reservedCostMicrousd,
        ledgerEntryId: stillPending ? null : ledgerEntryId,
        providerRequestId,
        clearClaimToken: !stillPending || expectedClaimToken !== null,
        expectedBinding: {
          providerRequestId: expectedProviderRequestId,
          providerRequestIdBound: expectedBound,
          claimToken: expectedClaimToken,
        },
        errorCode,
        expiresAt: existing.expiresAt,
      });
      if (!writeResult.updated) {
        authoritativeHandle = await this.loadReconciliationHandle(existing.reservationId, {
          owner: existing.owner,
          tenantId: existing.tenantId,
        });
        if (!stillPending && settledBreakdown) {
          assertCompleteTerminalPersistedReadback({
            persisted: authoritativeHandle,
            reservationId: requestedReservationId,
            status: reconciliation.status,
            outcome: reconciliation.outcome,
            ledgerEntryId,
            inputTokens: settledBreakdown.input_tokens,
            outputTokens: settledBreakdown.output_tokens,
            costMicrousd: settledBreakdown.actual_cost_microusd,
            providerRequestId,
            provider,
            model,
            route,
          });
          if (authoritativeHandle) {
            assertWireProviderRequestIdMatches({
              response: reconciliation,
              expectedProviderRequestId: authoritativeHandle.providerRequestId,
              bindingEnforced: authoritativeHandle.providerRequestIdBound,
              reservationId: requestedReservationId,
            });
          }
        }
      }
    }

    // If a delayed/stale non-terminal write collided with an already-terminal PG row (`settled` / `released`),
    // rebuild the nested `reconciliation` breakdown cleanly from the authoritative PG terminal row so callers
    // never see stale `held`/`settled`/`released` numbers or unaligned status from the outdated `held_unknown` response.
    if (stillPending && authoritativeHandle && (authoritativeHandle.status === 'settled' || authoritativeHandle.status === 'released')) {
      const authoritativeOutcome = authoritativeHandle.outcome;
      const validAuthoritative = validateAuthoritativeTerminalFacts({
        outcome: authoritativeOutcome,
        ledgerEntryId: authoritativeHandle.ledgerEntryId,
        inputTokens: authoritativeOutcome && isBillableOutcome(authoritativeOutcome) ? authoritativeHandle.actualInputTokens : 0,
        outputTokens: authoritativeOutcome && isBillableOutcome(authoritativeOutcome) ? authoritativeHandle.actualOutputTokens : 0,
        costMicrousd: authoritativeOutcome && isBillableOutcome(authoritativeOutcome) ? authoritativeHandle.actualCostMicrousd : 0,
        providerRequestId: authoritativeHandle.providerRequestId,
        errorCode: authoritativeHandle.errorCode,
        reservedTokens: authoritativeHandle.reservedTokens,
        reservedCostMicrousd: authoritativeHandle.reservedCostMicrousd,
      });
      if (validAuthoritative) {
        const authoritativeStatus = terminalStatusForOutcome(validAuthoritative.outcome);
        const authoritativeTotalTokens = validAuthoritative.inputTokens + validAuthoritative.outputTokens;
        const priorHeldTokens = typeof reconciliation.held?.tokens === 'number'
          && Number.isFinite(reconciliation.held.tokens)
          && reconciliation.held.tokens >= 0
          ? Math.trunc(reconciliation.held.tokens)
          : 0;
        const priorHeldCost = typeof reconciliation.held?.cost_microusd === 'number'
          && Number.isFinite(reconciliation.held.cost_microusd)
          && reconciliation.held.cost_microusd >= 0
          ? Math.trunc(reconciliation.held.cost_microusd)
          : (typeof reconciliation.reserved_held === 'number'
            && Number.isFinite(reconciliation.reserved_held)
            && reconciliation.reserved_held >= 0
            ? Math.trunc(reconciliation.reserved_held)
            : 0);
        const reservedTokens = authoritativeHandle.reservedTokens ?? priorHeldTokens;
        const reservedCost = authoritativeHandle.reservedCostMicrousd ?? priorHeldCost;
        const releasedTokens = Math.max(0, reservedTokens - authoritativeTotalTokens);
        const releasedCost = Math.max(0, reservedCost - validAuthoritative.costMicrousd);
        const rebuiltReconciliation: BudgetReconcileResponse = {
          ledger_entry_id: validAuthoritative.ledgerEntryId,
          reservation_id: authoritativeHandle.reservationId,
          status: authoritativeStatus,
          outcome: validAuthoritative.outcome,
          replayed: true,
          held: { tokens: 0, cost_microusd: 0 },
          settled: {
            tokens: authoritativeTotalTokens,
            input_tokens: validAuthoritative.inputTokens,
            output_tokens: validAuthoritative.outputTokens,
            total_tokens: authoritativeTotalTokens,
            cost_microusd: validAuthoritative.costMicrousd,
            actual_cost_microusd: validAuthoritative.costMicrousd,
          },
          released: {
            tokens: releasedTokens,
            cost_microusd: releasedCost,
          },
          reserved_held: 0,
          actual_settled: validAuthoritative.costMicrousd,
        };
        return {
          reservationId: authoritativeHandle.reservationId,
          idempotencyKey: authoritativeHandle.idempotencyKey,
          ledgerEntryId: validAuthoritative.ledgerEntryId,
          outcome: validAuthoritative.outcome,
          ledgerStatus: authoritativeStatus,
          reconcilePending: false,
          reconciliation: rebuiltReconciliation,
        };
      }
    }

    return {
      reservationId: requestedReservationId,
      idempotencyKey: existing?.idempotencyKey,
      ledgerEntryId,
      outcome: reconciliation.outcome,
      ledgerStatus: reconciliation.status,
      reconcilePending: stillPending,
      reconciliation,
    };
  }

  /** Reads back reservation state directly from the Agents budget ledger (`GET /v1/budgets/reservations/{id}`). */
  async readLedgerReservation(
    reservationId: string,
    meta: { owner?: string; ontologyId?: string; provider?: string; model?: string; route?: ModelEgressRoute; tenantId?: string } = {},
    signal?: AbortSignal,
  ): Promise<BudgetReservationReadback> {
    const scope = this.computeScope(meta.owner, meta.ontologyId, meta.tenantId);
    if (scope && ((meta.route && meta.route !== 'compute_registry') ||
        !await this.getReconciliationHandle(reservationId, meta))) {
      throw new NotFound('ModelEgress reconciliation handle not found');
    }
    const ledger = scope?.ledger ?? this.resolveLedgerState().ledger;
    if (!ledger) {
      throw new ServiceUnavailable('Cannot read reservation: Agents budget ledger is not configured', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_unconfigured', reservationId },
      });
    }
    return ledger.getReservation(
      reservationId,
      {
        provider: meta.provider ?? 'unknown',
        model: meta.model ?? 'unknown',
        route: meta.route ?? 'compute_registry',
        tenantId: scope?.tenantId ?? this.resolveEffectiveTenantId(meta.tenantId, ledger),
      },
      signal ?? AbortSignal.timeout(this.reconcileTimeoutMs),
    );
  }

  /** Executes a single outbound model provider call strictly inside `AiBudgetGate -> reserve -> dispatch -> provider -> reconcile`. */
  async execute<T>(
    request: ModelEgressCallRequest,
    run: (session: ModelEgressSession) => Promise<{
      value: T;
      usage?: Partial<BudgetReconcileActual>;
      providerRequestId?: string | null;
      failed?: {
        errorCode?: string | null;
        error?: unknown;
        canceled?: boolean;
        recordProviderError?: boolean;
        requestSent?: boolean;
        httpStatus?: number;
        explicitOutcome?: 'unsent' | 'failed_unbilled' | 'outcome_unknown';
      };
    }>,
  ): Promise<{
    value: T;
    reservation?: BudgetReservationResponse;
    reconciliation?: BudgetReconcileResponse;
    reservationId: string | null;
    ledgerEntryId: string | null;
  }> {
    const session = await this.begin(request);
    try {
      await session.markDispatching(request.signal);
      const outcome = await run(session);
      if (outcome.failed) {
        const settlement = await session.fail(outcome.failed.error ?? new Error(outcome.failed.errorCode ?? 'provider_error'), {
          canceled: outcome.failed.canceled,
          errorCode: outcome.failed.errorCode,
          callerSignal: request.signal,
          recordProviderError: outcome.failed.recordProviderError,
          requestSent: outcome.failed.requestSent,
          httpStatus: outcome.failed.httpStatus,
          explicitOutcome: outcome.failed.explicitOutcome,
        });
        if (session.ledgerActive && settlement.unknownError) {
          throw settlement.unknownError;
        }
        return {
          value: outcome.value,
          reservation: session.reservation,
          reconciliation: settlement.reconciliation,
          reservationId: settlement.reservationId,
          ledgerEntryId: settlement.ledgerEntryId,
        };
      }
      const settlement = await session.succeed({
        ...outcome.usage,
        providerRequestId: outcome.providerRequestId ?? null,
      });
      return {
        value: outcome.value,
        reservation: session.reservation,
        reconciliation: settlement.reconciliation,
        reservationId: settlement.reservationId,
        ledgerEntryId: settlement.ledgerEntryId,
      };
    } catch (error) {
      if (error instanceof OutcomeUnknownError || error instanceof Conflict) {
        throw error;
      }
      const settlement = await session.fail(error, {
        canceled: Boolean(request.signal?.aborted),
        callerSignal: request.signal,
      });
      if (session.ledgerActive && settlement.unknownError) {
        throw settlement.unknownError;
      }
      throw error;
    } finally {
      await session.release();
    }
  }
}

export function configuredModelEgress(
  db?: Database,
  options: Omit<ModelEgressGatewayOptions, 'db'> = {},
): ModelEgressGateway {
  return new ModelEgressGateway({ ...options, db });
}

export class ModelEgress {
  constructor(
    private readonly db: Database,
    private readonly subject: string | Access,
    private readonly model: string,
    private readonly provider?: string,
    private readonly gateway?: ModelEgressGateway,
  ) {}

  // Budgets and audit remain with the initiating scope.
  private get owner() { return typeof this.subject === 'string' ? this.subject : this.subject.principal.owner; }

  async decide(required: Classification, requireExplicit = false) {
    const provider = this.provider;
    const delegated = typeof this.subject !== 'string' && this.subject.serviceOwner;
    const policy = provider || delegated
      ? await executionModelPolicy(this.db, this.subject, provider ?? 'local-runtime', this.model, required)
      : undefined;
    // Only ordinary calls retain the implicit clearance for a pinned local transport.
    const clearance = policy?.grant?.clearance ?? (!delegated && !policy?.configured && !requireExplicit && (!provider || provider === harnessProvider)
      ? internalClassification : undefined);
    const allowed = Boolean(clearance && allowsClassification(clearance, required));
    return { allowed, clearance, deniedBy: policy?.deniedBy, policyDigest: digest({
      provider: provider ?? 'local-runtime', model: this.model, clearance: clearance ?? null,
      ...(policy?.evidence && { grants: policy.evidence }),
    }) };
  }

  private resolveGateway(): ModelEgressGateway {
    return this.gateway ?? configuredModelEgress(this.db);
  }

  begin(request: Omit<ModelEgressCallRequest, 'owner' | 'model' | 'provider'> & { provider?: string }): Promise<ModelEgressSession> {
    return this.resolveGateway().begin({
      ...request,
      owner: this.owner,
      model: this.model,
      provider: request.provider ?? this.provider ?? 'local-runtime',
    });
  }

  execute<T>(
    request: Omit<ModelEgressCallRequest, 'owner' | 'model' | 'provider'> & { provider?: string },
    run: (session: ModelEgressSession) => Promise<{
      value: T;
      usage?: Partial<BudgetReconcileActual>;
      providerRequestId?: string | null;
      failed?: {
        errorCode?: string | null;
        error?: unknown;
        canceled?: boolean;
        recordProviderError?: boolean;
        requestSent?: boolean;
        httpStatus?: number;
        explicitOutcome?: 'unsent' | 'failed_unbilled' | 'outcome_unknown';
      };
    }>,
  ) {
    return this.resolveGateway().execute(
      {
        ...request,
        owner: this.owner,
        model: this.model,
        provider: request.provider ?? this.provider ?? 'local-runtime',
      },
      run,
    );
  }
}
