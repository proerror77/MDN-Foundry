import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { foundryEnv } from '../core/env-compat.js';
import { ServiceUnavailable, digest } from '../core/identity.js';
import { allowsClassification, classificationSchema, internalClassification, type Classification } from '../ontology/classification.js';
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
  normalizeOptionalUuid,
  type AgentsBudgetLedgerClientOptions,
  type BudgetReconcileActual,
  type BudgetReconcileOutcome,
  type BudgetReconcileRequest,
  type BudgetReconcileResponse,
  type BudgetReservationContext,
  type BudgetReservationEstimate,
  type BudgetReservationRequest,
  type BudgetReservationResponse,
  type BudgetReservationScope,
} from './agents-budget-ledger.js';
import type { Database, Sql } from './database.js';
import type { ProviderResilience } from './provider-budgets.js';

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
  configuredAgentsBudgetLedger,
  normalizeOptionalUuid,
  type AgentsBudgetLedgerClientOptions,
  type BudgetReconcileActual,
  type BudgetReconcileOutcome,
  type BudgetReconcileRequest,
  type BudgetReconcileResponse,
  type BudgetReservationContext,
  type BudgetReservationEstimate,
  type BudgetReservationRequest,
  type BudgetReservationResponse,
  type BudgetReservationScope,
};

const name = z.string().min(1).max(160).regex(/^[A-Za-z0-9_.:/-]+$/);
export const modelClearanceSchema = z.strictObject({
  owner: z.string().min(1).max(200),
  provider: name,
  model: name,
  clearance: classificationSchema,
  active: z.boolean().default(true),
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
  ledgerEntryId: string | null;
  outcome: BudgetReconcileOutcome;
  reconciliation?: BudgetReconcileResponse;
}

export interface ModelEgressSession {
  readonly idempotencyKey: string;
  readonly reservation?: BudgetReservationResponse;
  readonly permit: AiBudgetGatePermit;
  readonly ledgerActive: boolean;
  succeed(actual?: Partial<BudgetReconcileActual> & { providerRequestId?: string | null }): Promise<ModelEgressSettlement>;
  fail(
    error: unknown,
    options?: {
      canceled?: boolean;
      errorCode?: string | null;
      callerSignal?: AbortSignal;
      recordProviderError?: boolean;
    },
  ): Promise<ModelEgressSettlement>;
  cancel(errorCode?: string | null): Promise<ModelEgressSettlement>;
  release(): Promise<void>;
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
 *   3. Provider HTTP execution ONLY upon `2xx` reservation approval;
 *   4. Mandatory `reconcile` (`POST /v1/budgets/reservations/{reservation_id}/reconcile`) on both
 *      success (actual tokens/microusd) and failure/cancellation (0 actuals to release hold),
 *      returning immutable `ledger_entry_id`.
 */
export class ModelEgressGateway {
  readonly aiBudgetGate: AiBudgetGate;
  private readonly explicitLedger?: AgentsBudgetLedgerClient;
  private readonly explicitEnforceLedger?: boolean;
  private readonly defaultLeaseTtlSeconds: number;
  private readonly defaultTenantId?: string;
  private readonly reconcileTimeoutMs: number;
  private readonly envSource?: Record<string, string | undefined>;
  private cachedEnvLedgerKey?: string;
  private cachedEnvLedger?: AgentsBudgetLedgerClient;

  constructor(options: ModelEgressGatewayOptions = {}) {
    this.envSource = options.env;
    this.explicitLedger = options.ledger;
    this.explicitEnforceLedger = options.enforceLedger;
    this.defaultLeaseTtlSeconds = Math.max(1, Math.trunc(options.defaultLeaseTtlSeconds ?? options.ledger?.leaseTtlSeconds ?? 300));
    this.defaultTenantId = normalizeOptionalUuid(options.defaultTenantId) ?? options.ledger?.tenantId;
    this.reconcileTimeoutMs = Math.max(500, Math.trunc(options.reconcileTimeoutMs ?? 8_000));
    this.aiBudgetGate = options.aiBudgetGate ?? new AiBudgetGate(
      options.aiBudgetGateConfig ?? configuredAiBudgetGateConfig(foundryEnv('AI_BUDGET_GATE', options.env)),
      {
        db: options.db,
        resilience: options.resilience,
      },
    );
  }

  private resolveLedgerState(): { ledger?: AgentsBudgetLedgerClient; enforced: boolean } {
    const env = this.envSource ?? process.env;
    let ledger = this.explicitLedger;
    if (!ledger) {
      const url = foundryEnv('AGENTS_BUDGET_URL', env)?.trim() ?? '';
      if (url) {
        const key = JSON.stringify([
          url,
          foundryEnv('AGENTS_BUDGET_TOKEN', env) ?? '',
          foundryEnv('AGENTS_BUDGET_TENANT_ID', env) ?? '',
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

  get isLedgerEnforced(): boolean {
    return this.resolveLedgerState().enforced;
  }

  /**
   * Begins an outbound model call:
   *   1. Acquires local `AiBudgetGate` / `ProviderResilience` permit (`429 RATE_LIMITED` on trip).
   *   2. Reserves budget synchronously against MDN-Agents unified ledger (strict fail-closed).
   * Never returns unless both local protection and ledger reservation succeed.
   */
  async begin(request: ModelEgressCallRequest): Promise<ModelEgressSession> {
    const route = modelEgressRouteSchema.parse(request.route);
    const provider = request.provider.trim() || 'local-runtime';
    const model = request.model.trim() || 'unknown';
    const tenantId = normalizeOptionalUuid(request.tenantId) ?? this.defaultTenantId;
    const idempotencyKey = request.idempotencyKey?.trim()
      || `foundry:${route}:${digest({ owner: request.owner, ontologyId: request.ontologyId ?? null, provider, model, nonce: randomUUID() }).slice(0, 48)}`;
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

    // Step 2: Synchronous fail-closed budget reservation against MDN-Agents ledger.
    const { ledger, enforced } = this.resolveLedgerState();
    let reservation: BudgetReservationResponse | undefined;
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
      const reservePayload: BudgetReservationRequest = {
        idempotency_key: idempotencyKey,
        ...(tenantId ? { tenant_id: tenantId } : {}),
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
    }

    let settled = false;
    const settleLedger = async (
      outcome: BudgetReconcileOutcome,
      actual: BudgetReconcileActual,
      providerRequestId: string | null,
      errorCode: string | null,
      rethrowReconcileError: boolean,
    ): Promise<ModelEgressSettlement> => {
      if (!reservation || !ledger) {
        return { reservationId: null, ledgerEntryId: null, outcome };
      }
      const reconcileSignal = AbortSignal.timeout(this.reconcileTimeoutMs);
      try {
        const reconciliation = await ledger.reconcile(
          reservation.reservation_id,
          {
            outcome,
            actual: {
              input_tokens: Math.max(0, Math.trunc(actual.input_tokens)),
              output_tokens: Math.max(0, Math.trunc(actual.output_tokens)),
              actual_cost_microusd: Math.max(0, Math.trunc(actual.actual_cost_microusd)),
            },
            provider_request_id: sanitizeNullableId(providerRequestId, 256),
            error_code: sanitizeNullableId(errorCode, 160),
          },
          { provider, model, route, tenantId },
          reconcileSignal,
        );
        return {
          reservationId: reconciliation.reservation_id,
          ledgerEntryId: reconciliation.ledger_entry_id,
          outcome: reconciliation.outcome,
          reconciliation,
        };
      } catch (reconcileError) {
        if (rethrowReconcileError) throw reconcileError;
        return {
          reservationId: reservation.reservation_id,
          ledgerEntryId: null,
          outcome,
        };
      }
    };

    const session: ModelEgressSession = {
      idempotencyKey,
      reservation,
      permit,
      ledgerActive: Boolean(reservation && ledger),
      succeed: async actualInput => {
        if (settled) {
          return {
            reservationId: reservation?.reservation_id ?? null,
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
          return await settleLedger(
            'succeeded',
            { input_tokens: inputTokens, output_tokens: outputTokens, actual_cost_microusd: actualCostMicrousd },
            actualInput?.providerRequestId ?? null,
            null,
            true,
          );
        } finally {
          await permit.release();
        }
      },
      fail: async (error, opts) => {
        if (settled) {
          return {
            reservationId: reservation?.reservation_id ?? null,
            ledgerEntryId: null,
            outcome: opts?.canceled ? 'canceled' : 'failed',
          };
        }
        settled = true;
        const canceled = opts?.canceled === true || Boolean(opts?.callerSignal?.aborted);
        if (opts?.recordProviderError === false) {
          permit.recordNeutral();
        } else {
          permit.recordError(error, opts?.callerSignal);
        }
        try {
          return await settleLedger(
            canceled ? 'canceled' : 'failed',
            { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
            null,
            deriveErrorCode(error, opts?.errorCode),
            false,
          );
        } finally {
          await permit.release();
        }
      },
      cancel: async errorCode => {
        if (settled) {
          return {
            reservationId: reservation?.reservation_id ?? null,
            ledgerEntryId: null,
            outcome: 'canceled',
          };
        }
        settled = true;
        permit.recordNeutral();
        try {
          return await settleLedger(
            'canceled',
            { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
            null,
            errorCode ?? 'canceled',
            false,
          );
        } finally {
          await permit.release();
        }
      },
      release: async () => {
        if (!settled) {
          await session.cancel('released_before_settlement');
          return;
        }
        await permit.release();
      },
    };
    return session;
  }

  /** Executes a single outbound model provider call strictly inside `AiBudgetGate -> reserve -> provider -> reconcile`. */
  async execute<T>(
    request: ModelEgressCallRequest,
    run: (session: ModelEgressSession) => Promise<{
      value: T;
      usage?: Partial<BudgetReconcileActual>;
      providerRequestId?: string | null;
      failed?: { errorCode?: string | null; error?: unknown; canceled?: boolean; recordProviderError?: boolean };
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
      const outcome = await run(session);
      if (outcome.failed) {
        const settlement = await session.fail(outcome.failed.error ?? new Error(outcome.failed.errorCode ?? 'provider_error'), {
          canceled: outcome.failed.canceled,
          errorCode: outcome.failed.errorCode,
          callerSignal: request.signal,
          recordProviderError: outcome.failed.recordProviderError,
        });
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
      await session.fail(error, {
        canceled: Boolean(request.signal?.aborted),
        callerSignal: request.signal,
      });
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
    private readonly owner: string,
    private readonly model: string,
    private readonly provider?: string,
    private readonly gateway?: ModelEgressGateway,
  ) {}

  async decide(required: Classification, requireExplicit = false) {
    const provider = this.provider;
    const row = provider ? await modelClearanceRow(this.db, this.owner, provider, this.model) : undefined;
    // The built-in transport has a pinned provider. Other external destinations require an exact grant.
    const clearance = row ? (row.active === true ? classificationSchema.parse(row.clearance) : undefined)
      : !requireExplicit && (!provider || provider === harnessProvider) ? internalClassification : undefined;
    const allowed = Boolean(clearance && allowsClassification(clearance, required));
    return { allowed, clearance, policyDigest: digest({ provider: provider ?? 'local-runtime', model: this.model, clearance: clearance ?? null }) };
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
      failed?: { errorCode?: string | null; error?: unknown; canceled?: boolean; recordProviderError?: boolean };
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
