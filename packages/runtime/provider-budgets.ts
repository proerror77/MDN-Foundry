import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { BudgetExceededError, Conflict, InvalidInput, NotFound, PermissionDenied, SourceReadFailure } from '../core/identity.js';
import { foundryEnv } from '../core/env-compat.js';
import { bindProviderMetrics, metrics, startSpan, type MetricsRegistry, type ProviderMetrics } from '../core/metrics.js';
import { recordOperationEvent } from '../core/operation-timing.js';
import type { Database, Sql } from './database.js';

/**
 * Provider budgets (runtime budget 06.3): each owner may call each provider at a bounded rate. A token bucket per owner
 * and provider, kept in PostgreSQL so every process shares it, refills at `perMinute` tokens a minute up to `burst`.
 * A call without a token is deferred, not failed: a task resumes when the bucket has refilled, and a direct request
 * learns when to retry.
 */
const rateLimit = z.strictObject({ perMinute: z.number().positive().max(100000), burst: z.number().int().min(1).max(100000) });
export const providerRatesSchema = z.record(z.string().min(1).max(80), rateLimit);
const actionWriteRatesSchema = z.record(z.string().regex(/^[^/]+\/[^/]+$/).max(161), rateLimit);
export type ProviderRates = z.output<typeof providerRatesSchema>;

const providerQuotasSchema = z.record(z.string().min(1).max(80),
  z.strictObject({ period: z.enum(['day', 'month']), calls: z.number().int().min(1).max(2147483647) }));
type ProviderQuotas = z.output<typeof providerQuotasSchema>;

/** The rates of FOUNDRY_PROVIDER_RATES (or legacy EIGOS_PROVIDER_RATES), a JSON object by source name; providers not named are not limited. */
export function configuredProviderRates(text = foundryEnv('PROVIDER_RATES')): ProviderRates {
  return text ? providerRatesSchema.parse(JSON.parse(text)) : {};
}

function configuredProviderQuotas(text = foundryEnv('PROVIDER_QUOTAS')): ProviderQuotas {
  return text ? providerQuotasSchema.parse(JSON.parse(text)) : {};
}

export type ProviderBudgetReason = 'rate' | 'quota' | 'concurrency' | 'circuit_open' | 'half_open_limit' | 'budget';

/** A provider call over its owner's budget or resilience gate. A Worker defers the task until `until`; a request answers 429. */
export class ProviderBudgetExceeded extends Error {
  constructor(readonly provider: string, readonly until: string, readonly reason?: ProviderBudgetReason) {
    super(
      reason === 'circuit_open' ? `The ${provider} circuit breaker is open until ${until}`
      : reason === 'concurrency' ? `The ${provider} concurrency limit is reached until ${until}`
      : reason === 'half_open_limit' ? `The ${provider} half-open probe limit is reached until ${until}`
      : reason === 'budget' ? `The ${provider} hard budget limit is exceeded until ${until}`
      : `The ${provider} budget is used up until ${until}`,
    );
  }
}

export async function initializeProviderBudgets(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.provider_budgets (
    owner text NOT NULL, provider text NOT NULL, tokens double precision NOT NULL, refilled_at timestamptz NOT NULL,
    PRIMARY KEY (owner, provider))`);
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.provider_quotas (
    owner text NOT NULL, provider text NOT NULL, period text NOT NULL CHECK (period IN ('day','month')),
    period_start timestamptz NOT NULL, calls integer NOT NULL CHECK (calls > 0),
    PRIMARY KEY (owner, provider, period))`);
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.action_write_budgets (
    owner text NOT NULL, action_key text NOT NULL, tokens double precision NOT NULL, refilled_at timestamptz NOT NULL,
    PRIMARY KEY (owner, action_key))`);
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.provider_concurrency_leases (
    provider text NOT NULL,
    lease_id uuid NOT NULL,
    owner text,
    mode text NOT NULL CHECK (mode IN ('normal', 'probe', 'reconcile')),
    generation integer NOT NULL DEFAULT 0,
    owner_generation integer NOT NULL DEFAULT 0,
    instance_id text NOT NULL,
    acquired_at_ms bigint NOT NULL,
    expires_at_ms bigint NOT NULL,
    PRIMARY KEY (provider, lease_id))`);
  await db.query(`CREATE INDEX IF NOT EXISTS provider_concurrency_leases_expiry_idx
    ON ${db.schema}.provider_concurrency_leases (provider, expires_at_ms)`);
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.provider_circuit_states (
    provider text NOT NULL,
    scope text NOT NULL CHECK (scope IN ('provider', 'owner')),
    owner_key text NOT NULL,
    state text NOT NULL CHECK (state IN ('closed', 'open', 'half_open')),
    generation integer NOT NULL DEFAULT 0,
    consecutive_failures integer NOT NULL DEFAULT 0,
    samples jsonb NOT NULL DEFAULT '[]'::jsonb,
    opened_until_ms bigint NOT NULL DEFAULT 0,
    half_open_successes integer NOT NULL DEFAULT 0,
    half_open_allowed_concurrency integer NOT NULL DEFAULT 1,
    updated_at_ms bigint NOT NULL,
    PRIMARY KEY (provider, scope, owner_key))`);
}

export class ProviderBudgets {
  constructor(private readonly db: Database, private readonly rates: ProviderRates = configuredProviderRates(),
    private readonly quotas: ProviderQuotas = configuredProviderQuotas()) {}

  /** Admits one attempt across the configured budgets, or throws with the time to try again. */
  async take(owner: string, provider: string) {
    const rate = Object.hasOwn(this.rates, provider) ? this.rates[provider] : undefined;
    const quota = Object.hasOwn(this.quotas, provider) ? this.quotas[provider] : undefined;
    if (!quota) {
      if (rate) await takeRate(this.db, 'provider_budgets', owner, provider, rate);
      return;
    }
    if (!rate) return this.takeQuota(owner, provider, quota);
    await this.db.transaction(async client => {
      await this.takeQuota(owner, provider, quota, client);
      await takeRate(this.db, 'provider_budgets', owner, provider, rate, client);
    });
  }

  /** Storing the current UTC window per period bounds the table to two rows per owner and provider. */
  private async takeQuota(owner: string, provider: string, quota: ProviderQuotas[string], client?: Sql) {
    const window = "date_trunc($3, statement_timestamp(), 'UTC')";
    const key = [owner, provider, quota.period];
    const taken = await this.db.query(`INSERT INTO ${this.db.schema}.provider_quotas AS q(owner,provider,period,period_start,calls)
      VALUES($1,$2,$3,${window},1)
      ON CONFLICT(owner,provider,period) DO UPDATE SET calls=CASE
        WHEN q.period_start=excluded.period_start THEN q.calls+1 ELSE 1 END,
        period_start=excluded.period_start
      WHERE q.period_start<excluded.period_start OR q.period_start=excluded.period_start AND q.calls<$4
      RETURNING calls`, [...key, quota.calls], client);
    if (taken.rowCount) return;
    const { rows: [current] } = await this.db.query<{ until: Date }>(`SELECT
      ((period_start AT TIME ZONE 'UTC') + CASE period WHEN 'day' THEN interval '1 day' ELSE interval '1 month' END)
        AT TIME ZONE 'UTC' AS until
      FROM ${this.db.schema}.provider_quotas WHERE owner=$1 AND provider=$2 AND period=$3`, key, client);
    if (!current) throw new Error('Provider quota window is unavailable');
    throw new ProviderBudgetExceeded(provider, current.until.toISOString(), 'quota');
  }
}

const actionWriting = new AsyncLocalStorage<string>();

export function withActionWriteBudget<T>(ontology: string, action: string, run: () => Promise<T>) {
  return actionWriting.run(`${ontology}/${action}`, run);
}

/** Source reads and external Action writes use independent buckets. */
export class ActionWriteBudgets {
  private readonly rates: z.output<typeof actionWriteRatesSchema>;
  constructor(private readonly db: Database, text = foundryEnv('ACTION_WRITE_RATES')) {
    this.rates = text ? actionWriteRatesSchema.parse(JSON.parse(text)) : {};
  }

  async take(owner: string, client?: Sql, action = actionWriting.getStore()) {
    if (action && Object.hasOwn(this.rates, action))
      await takeRate(this.db, 'action_write_budgets', owner, action, this.rates[action]!, client);
  }
}

async function takeRate(db: Database, table: 'provider_budgets' | 'action_write_budgets',
  owner: string, key: string, rate: z.output<typeof rateLimit>, client?: Sql) {
  const column = table === 'provider_budgets' ? 'provider' : 'action_key';
  const perSecond = rate.perMinute / 60;
  // Refill since the last take, capped at the burst, then take one token if there is one.
  const refilled = `least($3::double precision, b.tokens + extract(epoch FROM clock_timestamp()-b.refilled_at)::double precision*$4::double precision)`;
  const args = [owner, key, rate.burst, perSecond];
  const taken = await db.query(`INSERT INTO ${db.schema}.${table} AS b(owner,${column},tokens,refilled_at)
    VALUES($1,$2,$3::double precision-1,clock_timestamp())
    ON CONFLICT (owner,${column}) DO UPDATE SET tokens=${refilled}-1, refilled_at=clock_timestamp() WHERE ${refilled}>=1
    RETURNING tokens`, args, client);
  if (taken.rowCount) return;
  const { rows: [left] } = await db.query<{ tokens: number }>(`SELECT ${refilled} AS tokens FROM ${db.schema}.${table} b
    WHERE owner=$1 AND ${column}=$2`, args, client);
  const seconds = Math.max(0, (1 - Number(left?.tokens ?? 0)) / perSecond);
  throw new ProviderBudgetExceeded(key, new Date(Date.now() + Math.ceil(seconds * 1000)).toISOString(), 'rate');
}

// --- Provider Resilience Governance (docs/scaling.md 09.4): Bulkhead Concurrency & Circuit Breaker ---

export type CircuitState = 'closed' | 'open' | 'half_open';
export type ProviderFailureKind = 'rate_limited' | 'server_error' | 'timeout' | 'connection_error' | 'client_error' | 'aborted';
export type ProviderExecutionMode = 'normal' | 'probe' | 'reconcile';

export const circuitBreakerSchema = z.strictObject({
  failureThreshold: z.number().int().min(1).max(10000).optional(),
  failureRateThreshold: z.number().gt(0).lte(1).optional(),
  minSamples: z.number().int().min(1).max(10000).default(5),
  windowMs: z.number().int().min(50).max(3_600_000).default(60_000),
  cooldownMs: z.number().int().min(10).max(3_600_000).default(30_000),
  maxRetryAfterMs: z.number().int().min(100).max(3_600_000).default(300_000),
  halfOpenMaxConcurrent: z.number().int().min(1).max(100).default(1),
  halfOpenSuccessThreshold: z.number().int().min(1).max(100).default(2),
  halfOpenRampStep: z.number().int().min(0).max(100).default(1),
  allowReadReconcile: z.boolean().default(true),
}).refine(
  value => value.failureThreshold !== undefined || value.failureRateThreshold !== undefined,
  'Configure failureThreshold or failureRateThreshold for circuitBreaker',
);

export const providerResilienceRuleSchema = z.strictObject({
  maxConcurrent: z.number().int().min(1).max(10000).optional(),
  maxConcurrentPerOwner: z.number().int().min(1).max(10000).optional(),
  concurrencyBackoffMs: z.number().int().min(10).max(600_000).default(1000),
  reconcileMaxConcurrent: z.number().int().min(1).max(1000).optional(),
  circuitBreaker: circuitBreakerSchema.optional(),
  ownerCircuitBreaker: circuitBreakerSchema.optional(),
});

export const providerResilienceSchema = z.record(z.string().min(1).max(80), providerResilienceRuleSchema);

export type CircuitBreakerConfig = z.output<typeof circuitBreakerSchema>;
export type ProviderResilienceRule = z.output<typeof providerResilienceRuleSchema>;
export type ProviderResilienceConfig = z.output<typeof providerResilienceSchema>;
export type ProviderResilienceInput = z.input<typeof providerResilienceSchema>;

/** Parses FOUNDRY_PROVIDER_RESILIENCE (or legacy EIGOS_PROVIDER_RESILIENCE) JSON; unconfigured providers keep default unlimited behavior. */
export function configuredProviderResilience(text = foundryEnv('PROVIDER_RESILIENCE')): ProviderResilienceConfig {
  return text ? providerResilienceSchema.parse(JSON.parse(text)) : {};
}

const TIMEOUT_ERROR_CODES = new Set([
  'ETIMEDOUT', 'UND_ERR_CONNECT_TIMEOUT', 'UND_ERR_HEADERS_TIMEOUT', 'UND_ERR_BODY_TIMEOUT',
]);

const CONNECTION_ERROR_CODES = new Set([
  'ECONNRESET', 'ECONNREFUSED', 'EPIPE', 'EAI_AGAIN', 'ENOTFOUND', 'EHOSTUNREACH',
  'ENETUNREACH', 'UND_ERR_SOCKET', 'ERR_SOCKET_CLOSED', 'ECONNABORTED', 'ERR_STREAM_PREMATURE_CLOSE',
]);

/** Parses an RFC 9110 Retry-After value (delay-seconds or HTTP-date) into clamped milliseconds. */
export function parseRetryAfterMs(
  header: string | number | null | undefined,
  now = Date.now(),
  maxMs = 300_000,
): number | undefined {
  if (header === null || header === undefined) return undefined;
  if (typeof header === 'number') {
    if (!Number.isFinite(header) || header < 0) return undefined;
    return Math.min(maxMs, Math.ceil(header * 1000));
  }
  const trimmed = header.trim();
  if (!trimmed) return undefined;
  if (/^\d+(?:\.\d+)?$/.test(trimmed)) {
    const seconds = Number(trimmed);
    if (!Number.isFinite(seconds) || seconds < 0) return undefined;
    return Math.min(maxMs, Math.ceil(seconds * 1000));
  }
  const target = Date.parse(trimmed);
  if (!Number.isFinite(target)) return undefined;
  return Math.min(maxMs, Math.max(0, Math.ceil(target - now)));
}

export interface ClassifiedProviderFailure {
  kind: ProviderFailureKind;
  tripWorthy: boolean;
  status?: number;
  retryAfterMs?: number;
}

export function classifyProviderFailure(error: unknown, callerSignal?: AbortSignal, now = Date.now()): ClassifiedProviderFailure {
  if (callerSignal?.aborted) {
    return { kind: 'aborted', tripWorthy: false };
  }
  if (
    error instanceof PermissionDenied ||
    error instanceof InvalidInput ||
    error instanceof NotFound ||
    error instanceof Conflict ||
    error instanceof BudgetExceededError ||
    error instanceof ProviderBudgetExceeded ||
    error instanceof z.ZodError
  ) {
    return { kind: 'client_error', tripWorthy: false };
  }

  const candidates = [error, (error as { cause?: unknown } | null)?.cause];
  let retryAfterMs: number | undefined;
  let status: number | undefined;

  for (const candidate of candidates) {
    if (!candidate || typeof candidate !== 'object') continue;
    const rec = candidate as {
      status?: unknown;
      statusCode?: unknown;
      retryAfterMs?: unknown;
      retryAfter?: unknown;
      headers?: Record<string, unknown>;
    };
    if (status === undefined) {
      if (typeof rec.status === 'number') status = rec.status;
      else if (typeof rec.statusCode === 'number') status = rec.statusCode;
    }
    if (retryAfterMs === undefined) {
      if (typeof rec.retryAfterMs === 'number' && Number.isFinite(rec.retryAfterMs) && rec.retryAfterMs >= 0) {
        retryAfterMs = Math.ceil(rec.retryAfterMs);
      } else if (typeof rec.retryAfter === 'string' || typeof rec.retryAfter === 'number') {
        retryAfterMs = parseRetryAfterMs(rec.retryAfter, now);
      } else if (rec.headers && typeof rec.headers === 'object') {
        const raw = rec.headers['retry-after'] ?? rec.headers['Retry-After'];
        if (typeof raw === 'string' || typeof raw === 'number') retryAfterMs = parseRetryAfterMs(raw, now);
      }
    }
  }

  if (status !== undefined) {
    if (status === 429) return { kind: 'rate_limited', tripWorthy: true, status, retryAfterMs };
    if (status === 408) return { kind: 'timeout', tripWorthy: true, status, retryAfterMs };
    if (status >= 500) return { kind: 'server_error', tripWorthy: true, status, retryAfterMs };
    if (status >= 400 && status < 500) return { kind: 'client_error', tripWorthy: false, status };
  }

  for (const candidate of candidates) {
    if (!candidate || typeof candidate !== 'object') continue;
    const rec = candidate as { name?: unknown; code?: unknown; message?: unknown };
    if (rec.name === 'TimeoutError' || (typeof rec.code === 'string' && TIMEOUT_ERROR_CODES.has(rec.code))) {
      return { kind: 'timeout', tripWorthy: true, retryAfterMs };
    }
    if (typeof rec.code === 'string' && CONNECTION_ERROR_CODES.has(rec.code)) {
      return { kind: 'connection_error', tripWorthy: true, retryAfterMs };
    }
    if (rec.name === 'AbortError') {
      return { kind: 'aborted', tripWorthy: false };
    }
  }

  if (error instanceof SourceReadFailure) {
    return { kind: 'connection_error', tripWorthy: true, retryAfterMs };
  }

  return { kind: 'connection_error', tripWorthy: true, retryAfterMs };
}

interface BreakerRecord {
  state: CircuitState;
  generation: number;
  consecutiveFailures: number;
  samples: Array<{ at: number; failed: boolean }>;
  openedUntil: number;
  halfOpenInFlight: number;
  halfOpenSuccesses: number;
  halfOpenAllowedConcurrency: number;
}

export interface CircuitSnapshot {
  state: CircuitState;
  consecutiveFailures: number;
  openedUntil: number;
  halfOpenInFlight: number;
  halfOpenSuccesses: number;
  halfOpenAllowedConcurrency: number;
  windowSamples: number;
  windowFailures: number;
}

export interface ProviderResilienceSnapshot {
  configured: boolean;
  inflight: number;
  ownerInflight: number;
  openOwnerCircuits: number;
  providerCircuit: CircuitSnapshot | null;
  ownerCircuit: CircuitSnapshot | null;
}

export interface ProviderResilienceOptions {
  owner?: string;
  /** Exempts a read-only reconciliation call from an open circuit when allowed by the rule. */
  allowReadReconcile?: boolean;
  /** Optional low-cardinality operation tag for telemetry. */
  operation?: string;
}

export interface ProviderResiliencePermit {
  readonly provider: string;
  readonly mode: ProviderExecutionMode;
  recordSuccess(): void;
  recordNeutral(): void;
  recordHttpStatus(status: number, retryAfter?: string | number | null): void;
  recordFailure(failure: { kind: ProviderFailureKind; retryAfter?: string | number | null; retryAfterMs?: number; status?: number }): void;
  recordError(error: unknown, callerSignal?: AbortSignal): void;
  release(): void;
  releaseAsync?(): Promise<void>;
}

export interface ActiveProviderResilienceScope {
  provider: string;
  resilience: ProviderResilience;
  permitHeld: boolean;
  sourcePermit?: { owner: string; permit: ProviderResiliencePermit };
  signal?: AbortSignal;
}

export const activeProviderResilienceScope = new AsyncLocalStorage<ActiveProviderResilienceScope>();

export async function withProviderPermit<T>(
  resilience: ProviderResilience,
  permit: ProviderResiliencePermit,
  owner: string,
  signal: AbortSignal,
  run: () => Promise<T>,
): Promise<T> {
  const scope: ActiveProviderResilienceScope = {
    provider: permit.provider, resilience, permitHeld: resilience.hasPolicy(permit.provider),
    sourcePermit: { owner, permit }, signal,
  };
  try {
    return await activeProviderResilienceScope.run(scope, run);
  } finally {
    // A scheduled continuation may retain the async scope after the call ends.
    scope.permitHeld = false;
    delete scope.sourcePermit;
  }
}

// The host may finish while its HTTP callback is still running. The last user
// releases the slot. Only the outer call settles success or a neutral outcome.
const borrowedReads = new WeakMap<ProviderResiliencePermit, { outerEnded: boolean }>();

async function releaseProviderPermit(permit: ProviderResiliencePermit) {
  if (permit.releaseAsync) await permit.releaseAsync();
  else permit.release();
}

export function borrowProviderPermit(resilience: ProviderResilience, provider: string, owner?: string) {
  const scope = activeProviderResilienceScope.getStore();
  if (!scope?.permitHeld || scope.provider !== provider || scope.resilience !== resilience ||
      !scope.sourcePermit || scope.sourcePermit.owner !== owner) return;
  const { permit } = scope.sourcePermit;
  if (borrowedReads.has(permit)) return;
  const read = { outerEnded: false };
  borrowedReads.set(permit, read);
  return {
    permit,
    async finish() {
      borrowedReads.delete(permit);
      if (!read.outerEnded) return;
      try { await releaseProviderPermit(permit); }
      catch { console.warn('Could not release a provider slot after the enclosing call ended'); }
    },
  };
}

export interface ProviderResilienceInit {
  now?: () => number;
  registry?: MetricsRegistry;
  emitEvents?: boolean;
  /** Optional PostgreSQL coordinator for cross-instance concurrency leases & circuit-breaker state. */
  db?: Database;
  /** TTL in milliseconds for active concurrency lease rows in PostgreSQL (default: 60000). */
  leaseTtlMs?: number;
  /** Identifier for this runtime instance recorded on concurrency leases. */
  instanceId?: string;
}

interface ProviderBucket {
  inflight: number;
  reconcileInflight: number;
  ownerInflight: Map<string, number>;
  providerCircuit?: BreakerRecord;
  ownerCircuits: Map<string, BreakerRecord>;
}

const CIRCUIT_STATE_NUM: Record<CircuitState, number> = { closed: 0, half_open: 1, open: 2 };
const MAX_OWNER_CIRCUITS_PER_PROVIDER = 4096;

function createBreakerRecord(cfg: CircuitBreakerConfig): BreakerRecord {
  return {
    state: 'closed',
    generation: 0,
    consecutiveFailures: 0,
    samples: [],
    openedUntil: 0,
    halfOpenInFlight: 0,
    halfOpenSuccesses: 0,
    halfOpenAllowedConcurrency: cfg.halfOpenMaxConcurrent,
  };
}

function pruneSamples(breaker: BreakerRecord, windowMs: number, now: number, maxSamples: number) {
  const cutoff = now - windowMs;
  let firstValid = 0;
  while (firstValid < breaker.samples.length && breaker.samples[firstValid]!.at < cutoff) firstValid++;
  if (firstValid > 0) breaker.samples.splice(0, firstValid);
  if (breaker.samples.length > maxSamples) {
    breaker.samples.splice(0, breaker.samples.length - maxSamples);
  }
}

const noopPermit = (provider: string): ProviderResiliencePermit => ({
  provider,
  mode: 'normal',
  recordSuccess() {},
  recordNeutral() {},
  recordHttpStatus() {},
  recordFailure() {},
  recordError() {},
  release() {},
});

/**
 * Per-provider and per-(owner, provider) bulkhead concurrency isolation and circuit breaker
 * (docs/scaling.md 09.4). Unconfigured providers pass through with zero overhead.
 */
export class ProviderResilience {
  private readonly config: ProviderResilienceConfig;
  private readonly buckets = new Map<string, ProviderBucket>();
  private readonly now: () => number;
  private readonly providerMetrics: ProviderMetrics;
  private readonly emitEvents: boolean;
  private readonly db?: Database;
  private readonly leaseTtlMs: number;
  private readonly instanceId: string;

  constructor(config?: ProviderResilienceInput, init: ProviderResilienceInit = {}) {
    this.config = config ? providerResilienceSchema.parse(config) : configuredProviderResilience();
    this.now = init.now ?? (() => Date.now());
    this.providerMetrics = bindProviderMetrics(init.registry ?? metrics);
    this.emitEvents = init.emitEvents ?? true;
    this.db = init.db;
    this.leaseTtlMs = Math.max(100, Math.trunc(init.leaseTtlMs ?? 60_000));
    this.instanceId = init.instanceId ?? randomUUID();
  }

  get isDistributed(): boolean {
    return Boolean(this.db);
  }

  hasPolicy(provider: string): boolean {
    return Object.hasOwn(this.config, provider);
  }

  hasOwnerPolicy(provider: string): boolean {
    const rule = Object.hasOwn(this.config, provider) ? this.config[provider] : undefined;
    return Boolean(rule && (rule.maxConcurrentPerOwner !== undefined || rule.ownerCircuitBreaker !== undefined));
  }

  private bucket(provider: string): ProviderBucket {
    let entry = this.buckets.get(provider);
    if (!entry) {
      entry = { inflight: 0, reconcileInflight: 0, ownerInflight: new Map(), ownerCircuits: new Map() };
      this.buckets.set(provider, entry);
    }
    return entry;
  }

  private getOrCreateBreaker(bucket: ProviderBucket, scope: 'provider' | 'owner', cfg: CircuitBreakerConfig, owner?: string): BreakerRecord {
    if (scope === 'provider') {
      bucket.providerCircuit ??= createBreakerRecord(cfg);
      return bucket.providerCircuit;
    }
    let rec = bucket.ownerCircuits.get(owner!);
    if (!rec) {
      if (bucket.ownerCircuits.size >= MAX_OWNER_CIRCUITS_PER_PROVIDER) {
        const now = this.now();
        for (const [key, candidate] of bucket.ownerCircuits) {
          if (candidate.state === 'closed' && candidate.consecutiveFailures === 0 && candidate.halfOpenInFlight === 0) {
            pruneSamples(candidate, cfg.windowMs, now, Math.max(cfg.minSamples * 20, 500));
            if (!candidate.samples.length) {
              bucket.ownerCircuits.delete(key);
              if (bucket.ownerCircuits.size < MAX_OWNER_CIRCUITS_PER_PROVIDER) break;
            }
          }
        }
      }
      rec = createBreakerRecord(cfg);
      bucket.ownerCircuits.set(owner!, rec);
    }
    return rec;
  }

  private countOpenOwnerCircuits(bucket: ProviderBucket, now: number): number {
    let open = 0;
    for (const rec of bucket.ownerCircuits.values()) {
      if (rec.state === 'open' && now < rec.openedUntil) open++;
    }
    return open;
  }

  private transitionBreaker(
    provider: string,
    bucket: ProviderBucket,
    scope: 'provider' | 'owner',
    breaker: BreakerRecord,
    to: CircuitState,
    now: number,
    details: { reason?: string; cooldownMs?: number; retryAfterMs?: number } = {},
  ) {
    const from = breaker.state;
    if (from === to) return;
    breaker.state = to;
    breaker.generation += 1;
    if (from === 'half_open') {
      breaker.halfOpenInFlight = 0;
    }
    this.providerMetrics.providerCircuitTransitionsTotal.inc({ provider, scope, from, to });
    if (scope === 'provider') {
      this.providerMetrics.providerCircuitState.set(CIRCUIT_STATE_NUM[to], { provider, scope: 'provider' });
    }
    const openOwners = this.countOpenOwnerCircuits(bucket, now);
    this.providerMetrics.providerOwnerCircuitsOpen.set(openOwners, { provider });
    if (this.emitEvents) {
      // Per docs/scaling.md 09.4: alerts include only source alias, category, and aggregate metrics.
      recordOperationEvent('provider_resilience_alert', {
        provider,
        scope,
        from,
        to,
        reason: details.reason,
        cooldownMs: details.cooldownMs,
        retryAfterMs: details.retryAfterMs,
        openOwnerCircuits: openOwners,
      });
    }
  }

  private evaluateBreakerGate(
    provider: string,
    bucket: ProviderBucket,
    scope: 'provider' | 'owner',
    breaker: BreakerRecord,
    cfg: CircuitBreakerConfig,
    rule: ProviderResilienceRule,
    wantsReconcile: boolean,
    now: number,
  ): { admitted: true; mode: ProviderExecutionMode } | { admitted: false; reason: 'circuit_open' | 'half_open_limit'; untilMs: number } {
    if (breaker.state === 'open') {
      if (now >= breaker.openedUntil) {
        breaker.halfOpenInFlight = 0;
        breaker.halfOpenSuccesses = 0;
        breaker.halfOpenAllowedConcurrency = cfg.halfOpenMaxConcurrent;
        this.transitionBreaker(provider, bucket, scope, breaker, 'half_open', now, { reason: 'cooldown_elapsed' });
      } else {
        if (wantsReconcile && cfg.allowReadReconcile) {
          return { admitted: true, mode: 'reconcile' };
        }
        return { admitted: false, reason: 'circuit_open', untilMs: breaker.openedUntil };
      }
    }

    if (breaker.state === 'half_open') {
      if (breaker.halfOpenInFlight < breaker.halfOpenAllowedConcurrency) {
        return { admitted: true, mode: 'probe' };
      }
      if (wantsReconcile && cfg.allowReadReconcile) {
        return { admitted: true, mode: 'reconcile' };
      }
      return { admitted: false, reason: 'half_open_limit', untilMs: now + rule.concurrencyBackoffMs };
    }

    return { admitted: true, mode: 'normal' };
  }

  private recordRejection(provider: string, scope: 'provider' | 'owner', reason: 'circuit_open' | 'concurrency' | 'half_open_limit', bucket: ProviderBucket, now: number) {
    this.providerMetrics.providerResilienceRejectionsTotal.inc({ provider, scope, reason });
    if (this.emitEvents) {
      recordOperationEvent('provider_resilience_alert', {
        provider,
        scope,
        reason,
        inflight: bucket.inflight,
        openOwnerCircuits: this.countOpenOwnerCircuits(bucket, now),
      });
    }
  }

  /** Acquires bulkhead concurrency and circuit-breaker admission synchronously, or throws ProviderBudgetExceeded. */
  acquire(provider: string, options: ProviderResilienceOptions = {}): ProviderResiliencePermit {
    const rule = Object.hasOwn(this.config, provider) ? this.config[provider] : undefined;
    if (!rule) return noopPermit(provider);

    const now = this.now();
    const startedPerf = performance.now();
    const bucket = this.bucket(provider);
    const owner = options.owner;
    if (!owner && (rule.ownerCircuitBreaker !== undefined || rule.maxConcurrentPerOwner !== undefined)) {
      throw new PermissionDenied(`Provider ${provider} requires an authenticated owner for owner-scoped resilience policies`);
    }
    const wantsReconcile = options.allowReadReconcile === true;

    let ownerBreaker: BreakerRecord | undefined;
    let ownerGate: { admitted: true; mode: ProviderExecutionMode } | undefined;
    if (rule.ownerCircuitBreaker && owner) {
      ownerBreaker = this.getOrCreateBreaker(bucket, 'owner', rule.ownerCircuitBreaker, owner);
      const result = this.evaluateBreakerGate(provider, bucket, 'owner', ownerBreaker, rule.ownerCircuitBreaker, rule, wantsReconcile, now);
      if (!result.admitted) {
        this.recordRejection(provider, 'owner', result.reason, bucket, now);
        throw new ProviderBudgetExceeded(provider, new Date(result.untilMs).toISOString(), result.reason);
      }
      ownerGate = result;
    }

    let providerBreaker: BreakerRecord | undefined;
    let providerGate: { admitted: true; mode: ProviderExecutionMode } | undefined;
    if (rule.circuitBreaker) {
      providerBreaker = this.getOrCreateBreaker(bucket, 'provider', rule.circuitBreaker);
      const result = this.evaluateBreakerGate(provider, bucket, 'provider', providerBreaker, rule.circuitBreaker, rule, wantsReconcile, now);
      if (!result.admitted) {
        this.recordRejection(provider, 'provider', result.reason, bucket, now);
        throw new ProviderBudgetExceeded(provider, new Date(result.untilMs).toISOString(), result.reason);
      }
      providerGate = result;
    }

    const mode: ProviderExecutionMode =
      ownerGate?.mode === 'reconcile' || providerGate?.mode === 'reconcile' ? 'reconcile'
      : ownerGate?.mode === 'probe' || providerGate?.mode === 'probe' ? 'probe'
      : 'normal';

    // Bulkhead concurrency checks (atomic before mutating any counter).
    if (mode === 'reconcile' && rule.reconcileMaxConcurrent !== undefined) {
      if (bucket.reconcileInflight >= rule.reconcileMaxConcurrent) {
        this.recordRejection(provider, 'provider', 'concurrency', bucket, now);
        throw new ProviderBudgetExceeded(provider, new Date(now + rule.concurrencyBackoffMs).toISOString(), 'concurrency');
      }
    }
    if (rule.maxConcurrent !== undefined && bucket.inflight >= rule.maxConcurrent) {
      this.recordRejection(provider, 'provider', 'concurrency', bucket, now);
      throw new ProviderBudgetExceeded(provider, new Date(now + rule.concurrencyBackoffMs).toISOString(), 'concurrency');
    }
    if (rule.maxConcurrentPerOwner !== undefined && owner) {
      const currentOwner = bucket.ownerInflight.get(owner) ?? 0;
      if (currentOwner >= rule.maxConcurrentPerOwner) {
        this.recordRejection(provider, 'owner', 'concurrency', bucket, now);
        throw new ProviderBudgetExceeded(provider, new Date(now + rule.concurrencyBackoffMs).toISOString(), 'concurrency');
      }
    }

    // All gates admitted: reserve slots atomically and capture breaker generations to isolate stale permits.
    bucket.inflight += 1;
    if (mode === 'reconcile') bucket.reconcileInflight += 1;
    if (owner) bucket.ownerInflight.set(owner, (bucket.ownerInflight.get(owner) ?? 0) + 1);
    const providerProbe = providerGate?.mode === 'probe' && providerBreaker !== undefined;
    const ownerProbe = ownerGate?.mode === 'probe' && ownerBreaker !== undefined;
    const providerGeneration = providerBreaker?.generation;
    const ownerGeneration = ownerBreaker?.generation;
    if (providerProbe) providerBreaker!.halfOpenInFlight += 1;
    if (ownerProbe) ownerBreaker!.halfOpenInFlight += 1;
    this.providerMetrics.providerInflight.set(bucket.inflight, { provider });
    if (providerBreaker) {
      this.providerMetrics.providerCircuitState.set(CIRCUIT_STATE_NUM[providerBreaker.state], { provider, scope: 'provider' });
    }

    let recorded = false;
    let released = false;

    const recordOutcomeMetrics = (outcome: string) => {
      const elapsedMs = Math.max(0, performance.now() - startedPerf);
      this.providerMetrics.providerCallsTotal.inc({ provider, mode, outcome });
      this.providerMetrics.providerCallDurationMs.observe(elapsedMs, { provider, mode, outcome });
    };

    const applySuccessToBreaker = (
      scope: 'provider' | 'owner',
      breaker: BreakerRecord,
      cfg: CircuitBreakerConfig,
      permitGeneration: number,
      wasProbe: boolean,
      wasReconcile: boolean,
      at: number,
    ) => {
      if (wasReconcile) return;
      if (permitGeneration !== breaker.generation) return;
      if (breaker.state === 'half_open' && wasProbe) {
        breaker.halfOpenSuccesses += 1;
        if (breaker.halfOpenSuccesses >= cfg.halfOpenSuccessThreshold) {
          breaker.consecutiveFailures = 0;
          breaker.samples.length = 0;
          breaker.openedUntil = 0;
          breaker.halfOpenSuccesses = 0;
          breaker.halfOpenAllowedConcurrency = cfg.halfOpenMaxConcurrent;
          this.transitionBreaker(provider, bucket, scope, breaker, 'closed', at, { reason: 'probe_recovered' });
        } else if (cfg.halfOpenRampStep > 0) {
          const ceiling = rule.maxConcurrent ?? Number.MAX_SAFE_INTEGER;
          breaker.halfOpenAllowedConcurrency = Math.min(ceiling, breaker.halfOpenAllowedConcurrency + cfg.halfOpenRampStep);
        }
        return;
      }
      if (breaker.state === 'closed') {
        breaker.consecutiveFailures = 0;
        const maxSamples = Math.max(cfg.minSamples * 20, 500);
        breaker.samples.push({ at, failed: false });
        pruneSamples(breaker, cfg.windowMs, at, maxSamples);
      }
    };

    const applyFailureToBreaker = (
      scope: 'provider' | 'owner',
      breaker: BreakerRecord,
      cfg: CircuitBreakerConfig,
      permitGeneration: number,
      wasProbe: boolean,
      wasReconcile: boolean,
      failure: { kind: ProviderFailureKind; retryAfterMs?: number },
      at: number,
    ) => {
      const clampedRetryAfter = failure.retryAfterMs !== undefined
        ? Math.min(cfg.maxRetryAfterMs, Math.max(0, failure.retryAfterMs))
        : undefined;
      const effectiveCooldown = Math.max(cfg.cooldownMs, clampedRetryAfter ?? 0);

      if (permitGeneration !== breaker.generation) {
        // Stale probes or outcomes from prior generations must never mutate the current recovery cycle.
        // Only an in-flight normal call from the immediately preceding closed epoch may extend Retry-After while still open.
        if (!wasProbe && !wasReconcile && breaker.state === 'open' && permitGeneration + 1 === breaker.generation && clampedRetryAfter !== undefined) {
          breaker.openedUntil = Math.max(breaker.openedUntil, at + clampedRetryAfter);
        }
        return;
      }

      if (breaker.state === 'open') {
        // Respect a fresher Retry-After even while already open (e.g., reconcile).
        if (clampedRetryAfter !== undefined) {
          breaker.openedUntil = Math.max(breaker.openedUntil, at + clampedRetryAfter);
        }
        return;
      }

      if (breaker.state === 'half_open' && wasProbe) {
        breaker.halfOpenSuccesses = 0;
        breaker.halfOpenAllowedConcurrency = cfg.halfOpenMaxConcurrent;
        breaker.openedUntil = at + effectiveCooldown;
        this.transitionBreaker(provider, bucket, scope, breaker, 'open', at, {
          reason: failure.kind,
          cooldownMs: effectiveCooldown,
          retryAfterMs: clampedRetryAfter,
        });
        return;
      }

      if (breaker.state === 'closed') {
        breaker.consecutiveFailures += 1;
        const maxSamples = Math.max(cfg.minSamples * 20, 500);
        breaker.samples.push({ at, failed: true });
        pruneSamples(breaker, cfg.windowMs, at, maxSamples);

        const consecutiveHit = cfg.failureThreshold !== undefined && breaker.consecutiveFailures >= cfg.failureThreshold;
        let rateHit = false;
        if (cfg.failureRateThreshold !== undefined && breaker.samples.length >= cfg.minSamples) {
          let failures = 0;
          for (const sample of breaker.samples) if (sample.failed) failures++;
          rateHit = (failures / breaker.samples.length) >= cfg.failureRateThreshold;
        }

        if (consecutiveHit || rateHit) {
          breaker.openedUntil = at + effectiveCooldown;
          breaker.halfOpenSuccesses = 0;
          breaker.halfOpenAllowedConcurrency = cfg.halfOpenMaxConcurrent;
          this.transitionBreaker(provider, bucket, scope, breaker, 'open', at, {
            reason: failure.kind,
            cooldownMs: effectiveCooldown,
            retryAfterMs: clampedRetryAfter,
          });
        }
      }
    };

    const permit: ProviderResiliencePermit = {
      provider,
      mode,
      recordSuccess: () => {
        if (recorded) return;
        recorded = true;
        const at = this.now();
        if (ownerBreaker && rule.ownerCircuitBreaker) {
          applySuccessToBreaker('owner', ownerBreaker, rule.ownerCircuitBreaker, ownerGeneration!, ownerProbe, ownerGate?.mode === 'reconcile', at);
        }
        if (providerBreaker && rule.circuitBreaker) {
          applySuccessToBreaker('provider', providerBreaker, rule.circuitBreaker, providerGeneration!, providerProbe, providerGate?.mode === 'reconcile', at);
        }
        recordOutcomeMetrics('success');
      },
      recordNeutral: () => {
        if (recorded) return;
        recorded = true;
        recordOutcomeMetrics('client_error');
      },
      recordHttpStatus: (status, retryAfter) => {
        if (recorded) return;
        if (status === 429) {
          permit.recordFailure({ kind: 'rate_limited', status, retryAfter });
        } else if (status === 408) {
          permit.recordFailure({ kind: 'timeout', status, retryAfter });
        } else if (status >= 500) {
          permit.recordFailure({ kind: 'server_error', status, retryAfter });
        } else if (status >= 200 && status < 300) {
          permit.recordSuccess();
        } else {
          permit.recordNeutral();
        }
      },
      recordFailure: failure => {
        if (recorded) return;
        recorded = true;
        const at = this.now();
        const retryAfterMs = failure.retryAfterMs !== undefined
          ? failure.retryAfterMs
          : parseRetryAfterMs(failure.retryAfter, at, 3_600_000);
        if (failure.kind !== 'client_error' && failure.kind !== 'aborted') {
          if (ownerBreaker && rule.ownerCircuitBreaker) {
            applyFailureToBreaker('owner', ownerBreaker, rule.ownerCircuitBreaker, ownerGeneration!, ownerProbe, ownerGate?.mode === 'reconcile', { kind: failure.kind, retryAfterMs }, at);
          }
          if (providerBreaker && rule.circuitBreaker) {
            applyFailureToBreaker('provider', providerBreaker, rule.circuitBreaker, providerGeneration!, providerProbe, providerGate?.mode === 'reconcile', { kind: failure.kind, retryAfterMs }, at);
          }
        }
        recordOutcomeMetrics(failure.kind);
      },
      recordError: (error, callerSignal) => {
        if (recorded) return;
        const classified = classifyProviderFailure(error, callerSignal, this.now());
        if (!classified.tripWorthy) {
          recorded = true;
          recordOutcomeMetrics(classified.kind);
          return;
        }
        permit.recordFailure({
          kind: classified.kind,
          status: classified.status,
          retryAfterMs: classified.retryAfterMs,
        });
      },
      release: () => {
        if (released) return;
        released = true;
        bucket.inflight = Math.max(0, bucket.inflight - 1);
        if (mode === 'reconcile') bucket.reconcileInflight = Math.max(0, bucket.reconcileInflight - 1);
        if (owner) {
          const next = (bucket.ownerInflight.get(owner) ?? 1) - 1;
          if (next <= 0) bucket.ownerInflight.delete(owner);
          else bucket.ownerInflight.set(owner, next);
        }
        if (providerProbe && providerBreaker && providerGeneration === providerBreaker.generation && providerBreaker.state === 'half_open') {
          providerBreaker.halfOpenInFlight = Math.max(0, providerBreaker.halfOpenInFlight - 1);
        }
        if (ownerProbe && ownerBreaker && ownerGeneration === ownerBreaker.generation && ownerBreaker.state === 'half_open') {
          ownerBreaker.halfOpenInFlight = Math.max(0, ownerBreaker.halfOpenInFlight - 1);
        }
        this.providerMetrics.providerInflight.set(bucket.inflight, { provider });
      },
    };

    return permit;
  }

  private async loadCircuitRow(
    db: Database,
    client: Sql,
    provider: string,
    scope: 'provider' | 'owner',
    ownerKey: string,
    cfg: CircuitBreakerConfig,
  ): Promise<BreakerRecord> {
    const res = await db.query<{
      state: CircuitState;
      generation: number;
      consecutive_failures: number;
      samples: unknown;
      opened_until_ms: string | number;
      half_open_successes: number;
      half_open_allowed_concurrency: number;
    }>(
      `SELECT state, generation, consecutive_failures, samples, opened_until_ms,
              half_open_successes, half_open_allowed_concurrency
         FROM ${db.schema}.provider_circuit_states
        WHERE provider = $1 AND scope = $2 AND owner_key = $3`,
      [provider, scope, ownerKey],
      client,
    );
    const row = res.rows[0];
    if (!row) return createBreakerRecord(cfg);
    const rawSamples = Array.isArray(row.samples) ? row.samples : [];
    const samples: Array<{ at: number; failed: boolean }> = [];
    for (const entry of rawSamples) {
      if (entry && typeof entry === 'object') {
        const rec = entry as { at?: unknown; failed?: unknown };
        if (typeof rec.at === 'number' && Number.isFinite(rec.at) && typeof rec.failed === 'boolean') {
          samples.push({ at: rec.at, failed: rec.failed });
        }
      }
    }
    return {
      state: row.state,
      generation: Number(row.generation) || 0,
      consecutiveFailures: Number(row.consecutive_failures) || 0,
      samples,
      openedUntil: Number(row.opened_until_ms) || 0,
      halfOpenInFlight: 0,
      halfOpenSuccesses: Number(row.half_open_successes) || 0,
      halfOpenAllowedConcurrency: Math.max(1, Number(row.half_open_allowed_concurrency) || cfg.halfOpenMaxConcurrent),
    };
  }

  private async saveCircuitRow(
    db: Database,
    client: Sql,
    provider: string,
    scope: 'provider' | 'owner',
    ownerKey: string,
    breaker: BreakerRecord,
    atMs: number,
  ): Promise<void> {
    await db.query(
      `INSERT INTO ${db.schema}.provider_circuit_states (
         provider, scope, owner_key, state, generation, consecutive_failures,
         samples, opened_until_ms, half_open_successes, half_open_allowed_concurrency, updated_at_ms
       ) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9, $10, $11)
       ON CONFLICT (provider, scope, owner_key) DO UPDATE SET
         state = EXCLUDED.state,
         generation = EXCLUDED.generation,
         consecutive_failures = EXCLUDED.consecutive_failures,
         samples = EXCLUDED.samples,
         opened_until_ms = EXCLUDED.opened_until_ms,
         half_open_successes = EXCLUDED.half_open_successes,
         half_open_allowed_concurrency = EXCLUDED.half_open_allowed_concurrency,
         updated_at_ms = EXCLUDED.updated_at_ms`,
      [
        provider,
        scope,
        ownerKey,
        breaker.state,
        breaker.generation,
        breaker.consecutiveFailures,
        JSON.stringify(breaker.samples),
        breaker.openedUntil,
        breaker.halfOpenSuccesses,
        breaker.halfOpenAllowedConcurrency,
        atMs,
      ],
      client,
    );
  }

  private applyBreakerSuccessOutcome(
    provider: string,
    bucket: ProviderBucket,
    rule: ProviderResilienceRule,
    scope: 'provider' | 'owner',
    breaker: BreakerRecord,
    cfg: CircuitBreakerConfig,
    permitGeneration: number,
    wasProbe: boolean,
    wasReconcile: boolean,
    at: number,
  ): boolean {
    if (wasReconcile) return false;
    if (permitGeneration !== breaker.generation) return false;
    if (breaker.state === 'half_open' && wasProbe) {
      breaker.halfOpenSuccesses += 1;
      if (breaker.halfOpenSuccesses >= cfg.halfOpenSuccessThreshold) {
        breaker.consecutiveFailures = 0;
        breaker.samples.length = 0;
        breaker.openedUntil = 0;
        breaker.halfOpenSuccesses = 0;
        breaker.halfOpenAllowedConcurrency = cfg.halfOpenMaxConcurrent;
        this.transitionBreaker(provider, bucket, scope, breaker, 'closed', at, { reason: 'probe_recovered' });
      } else if (cfg.halfOpenRampStep > 0) {
        const ceiling = rule.maxConcurrent ?? Number.MAX_SAFE_INTEGER;
        breaker.halfOpenAllowedConcurrency = Math.min(ceiling, breaker.halfOpenAllowedConcurrency + cfg.halfOpenRampStep);
      }
      return true;
    }
    if (breaker.state === 'closed') {
      breaker.consecutiveFailures = 0;
      const maxSamples = Math.max(cfg.minSamples * 20, 500);
      breaker.samples.push({ at, failed: false });
      pruneSamples(breaker, cfg.windowMs, at, maxSamples);
      return true;
    }
    return false;
  }

  private applyBreakerFailureOutcome(
    provider: string,
    bucket: ProviderBucket,
    scope: 'provider' | 'owner',
    breaker: BreakerRecord,
    cfg: CircuitBreakerConfig,
    permitGeneration: number,
    wasProbe: boolean,
    wasReconcile: boolean,
    failure: { kind: ProviderFailureKind; retryAfterMs?: number },
    at: number,
  ): boolean {
    const clampedRetryAfter = failure.retryAfterMs !== undefined
      ? Math.min(cfg.maxRetryAfterMs, Math.max(0, failure.retryAfterMs))
      : undefined;
    const effectiveCooldown = Math.max(cfg.cooldownMs, clampedRetryAfter ?? 0);

    if (permitGeneration !== breaker.generation) {
      if (!wasProbe && !wasReconcile && breaker.state === 'open' && permitGeneration + 1 === breaker.generation && clampedRetryAfter !== undefined) {
        breaker.openedUntil = Math.max(breaker.openedUntil, at + clampedRetryAfter);
        return true;
      }
      return false;
    }

    if (breaker.state === 'open') {
      if (clampedRetryAfter !== undefined) {
        breaker.openedUntil = Math.max(breaker.openedUntil, at + clampedRetryAfter);
        return true;
      }
      return false;
    }

    if (breaker.state === 'half_open' && wasProbe) {
      breaker.halfOpenSuccesses = 0;
      breaker.halfOpenAllowedConcurrency = cfg.halfOpenMaxConcurrent;
      breaker.openedUntil = at + effectiveCooldown;
      this.transitionBreaker(provider, bucket, scope, breaker, 'open', at, {
        reason: failure.kind,
        cooldownMs: effectiveCooldown,
        retryAfterMs: clampedRetryAfter,
      });
      return true;
    }

    if (breaker.state === 'closed') {
      breaker.consecutiveFailures += 1;
      const maxSamples = Math.max(cfg.minSamples * 20, 500);
      breaker.samples.push({ at, failed: true });
      pruneSamples(breaker, cfg.windowMs, at, maxSamples);

      const consecutiveHit = cfg.failureThreshold !== undefined && breaker.consecutiveFailures >= cfg.failureThreshold;
      let rateHit = false;
      if (cfg.failureRateThreshold !== undefined && breaker.samples.length >= cfg.minSamples) {
        let failures = 0;
        for (const sample of breaker.samples) if (sample.failed) failures++;
        rateHit = (failures / breaker.samples.length) >= cfg.failureRateThreshold;
      }

      if (consecutiveHit || rateHit) {
        breaker.openedUntil = at + effectiveCooldown;
        breaker.halfOpenSuccesses = 0;
        breaker.halfOpenAllowedConcurrency = cfg.halfOpenMaxConcurrent;
        this.transitionBreaker(provider, bucket, scope, breaker, 'open', at, {
          reason: failure.kind,
          cooldownMs: effectiveCooldown,
          retryAfterMs: clampedRetryAfter,
        });
      }
      return true;
    }
    return false;
  }

  /**
   * Acquires bulkhead concurrency and circuit-breaker admission across all runtime instances
   * sharing PostgreSQL when `db` is configured (or falls back to synchronous `acquire` otherwise).
   */
  async acquireAsync(provider: string, options: ProviderResilienceOptions = {}): Promise<ProviderResiliencePermit> {
    if (!this.db) return this.acquire(provider, options);
    const db = this.db;
    const rule = Object.hasOwn(this.config, provider) ? this.config[provider] : undefined;
    if (!rule) return noopPermit(provider);

    const owner = options.owner;
    if (!owner && (rule.ownerCircuitBreaker !== undefined || rule.maxConcurrentPerOwner !== undefined)) {
      throw new PermissionDenied(`Provider ${provider} requires an authenticated owner for owner-scoped resilience policies`);
    }
    const now = this.now();
    const startedPerf = performance.now();
    const bucket = this.bucket(provider);
    const wantsReconcile = options.allowReadReconcile === true;
    const lockTarget = `${db.schema}:${provider}`;

    type TxDecision =
      | {
          admitted: false;
          scope: 'provider' | 'owner';
          reason: 'circuit_open' | 'concurrency' | 'half_open_limit';
          untilMs: number;
        }
      | {
          admitted: true;
          leaseId: string;
          mode: ProviderExecutionMode;
          providerProbe: boolean;
          ownerProbe: boolean;
          ownerWasReconcile: boolean;
          providerWasReconcile: boolean;
          providerGeneration: number;
          ownerGeneration: number;
        };

    const decision = await db.transaction<TxDecision>(async client => {
      await db.query(`SELECT pg_advisory_xact_lock(hashtext('mdn_resilience:' || $1))`, [lockTarget], client);
      await db.query(
        `DELETE FROM ${db.schema}.provider_concurrency_leases WHERE provider = $1 AND expires_at_ms <= $2`,
        [provider, now],
        client,
      );

      const activeRes = await db.query<{
        lease_id: string;
        owner: string | null;
        mode: ProviderExecutionMode;
        generation: number;
        owner_generation: number;
      }>(
        `SELECT lease_id, owner, mode, generation, owner_generation
           FROM ${db.schema}.provider_concurrency_leases
          WHERE provider = $1 AND expires_at_ms > $2`,
        [provider, now],
        client,
      );
      const activeLeases = activeRes.rows;

      let inflight = 0;
      let reconcileInflight = 0;
      const ownerCounts = new Map<string, number>();
      for (const l of activeLeases) {
        inflight++;
        if (l.mode === 'reconcile') reconcileInflight++;
        if (l.owner) ownerCounts.set(l.owner, (ownerCounts.get(l.owner) ?? 0) + 1);
      }
      bucket.inflight = inflight;
      bucket.reconcileInflight = reconcileInflight;
      bucket.ownerInflight.clear();
      for (const [k, v] of ownerCounts) bucket.ownerInflight.set(k, v);

      let ownerBreaker: BreakerRecord | undefined;
      let ownerGate: { admitted: true; mode: ProviderExecutionMode } | undefined;
      if (rule.ownerCircuitBreaker && owner) {
        ownerBreaker = await this.loadCircuitRow(db, client, provider, 'owner', owner, rule.ownerCircuitBreaker);
        if (ownerBreaker.state === 'half_open') {
          let probeCount = 0;
          for (const l of activeLeases) {
            if (l.owner === owner && l.mode === 'probe' && Number(l.owner_generation) === ownerBreaker.generation) {
              probeCount++;
            }
          }
          ownerBreaker.halfOpenInFlight = probeCount;
        }
        bucket.ownerCircuits.set(owner, ownerBreaker);
        const prevState = ownerBreaker.state;
        const result = this.evaluateBreakerGate(provider, bucket, 'owner', ownerBreaker, rule.ownerCircuitBreaker, rule, wantsReconcile, now);
        if (ownerBreaker.state !== prevState) {
          await this.saveCircuitRow(db, client, provider, 'owner', owner, ownerBreaker, now);
        }
        if (!result.admitted) {
          return { admitted: false, scope: 'owner', reason: result.reason, untilMs: result.untilMs };
        }
        ownerGate = result;
      }

      let providerBreaker: BreakerRecord | undefined;
      let providerGate: { admitted: true; mode: ProviderExecutionMode } | undefined;
      if (rule.circuitBreaker) {
        providerBreaker = await this.loadCircuitRow(db, client, provider, 'provider', '', rule.circuitBreaker);
        if (providerBreaker.state === 'half_open') {
          let probeCount = 0;
          for (const l of activeLeases) {
            if (l.mode === 'probe' && Number(l.generation) === providerBreaker.generation) {
              probeCount++;
            }
          }
          providerBreaker.halfOpenInFlight = probeCount;
        }
        bucket.providerCircuit = providerBreaker;
        const prevState = providerBreaker.state;
        const result = this.evaluateBreakerGate(provider, bucket, 'provider', providerBreaker, rule.circuitBreaker, rule, wantsReconcile, now);
        if (providerBreaker.state !== prevState) {
          await this.saveCircuitRow(db, client, provider, 'provider', '', providerBreaker, now);
        }
        if (!result.admitted) {
          return { admitted: false, scope: 'provider', reason: result.reason, untilMs: result.untilMs };
        }
        providerGate = result;
      }

      const mode: ProviderExecutionMode =
        ownerGate?.mode === 'reconcile' || providerGate?.mode === 'reconcile' ? 'reconcile'
        : ownerGate?.mode === 'probe' || providerGate?.mode === 'probe' ? 'probe'
        : 'normal';

      if (mode === 'reconcile' && rule.reconcileMaxConcurrent !== undefined && reconcileInflight >= rule.reconcileMaxConcurrent) {
        return { admitted: false, scope: 'provider', reason: 'concurrency', untilMs: now + rule.concurrencyBackoffMs };
      }
      if (rule.maxConcurrent !== undefined && inflight >= rule.maxConcurrent) {
        return { admitted: false, scope: 'provider', reason: 'concurrency', untilMs: now + rule.concurrencyBackoffMs };
      }
      if (rule.maxConcurrentPerOwner !== undefined && owner) {
        const currentOwner = ownerCounts.get(owner) ?? 0;
        if (currentOwner >= rule.maxConcurrentPerOwner) {
          return { admitted: false, scope: 'owner', reason: 'concurrency', untilMs: now + rule.concurrencyBackoffMs };
        }
      }

      const leaseId = randomUUID();
      const providerProbe = providerGate?.mode === 'probe' && providerBreaker !== undefined;
      const ownerProbe = ownerGate?.mode === 'probe' && ownerBreaker !== undefined;
      const providerGeneration = providerBreaker?.generation ?? 0;
      const ownerGeneration = ownerBreaker?.generation ?? 0;

      await db.query(
        `INSERT INTO ${db.schema}.provider_concurrency_leases (
           provider, lease_id, owner, mode, generation, owner_generation, instance_id, acquired_at_ms, expires_at_ms
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
        [provider, leaseId, owner ?? null, mode, providerGeneration, ownerGeneration, this.instanceId, now, now + this.leaseTtlMs],
        client,
      );

      bucket.inflight = inflight + 1;
      if (mode === 'reconcile') bucket.reconcileInflight = reconcileInflight + 1;
      if (owner) bucket.ownerInflight.set(owner, (ownerCounts.get(owner) ?? 0) + 1);
      if (providerProbe && providerBreaker) providerBreaker.halfOpenInFlight += 1;
      if (ownerProbe && ownerBreaker) ownerBreaker.halfOpenInFlight += 1;
      this.providerMetrics.providerInflight.set(bucket.inflight, { provider });
      if (providerBreaker) {
        this.providerMetrics.providerCircuitState.set(CIRCUIT_STATE_NUM[providerBreaker.state], { provider, scope: 'provider' });
      }

      return {
        admitted: true,
        leaseId,
        mode,
        providerProbe,
        ownerProbe,
        ownerWasReconcile: ownerGate?.mode === 'reconcile',
        providerWasReconcile: providerGate?.mode === 'reconcile',
        providerGeneration,
        ownerGeneration,
      };
    });

    if (!decision.admitted) {
      this.recordRejection(provider, decision.scope, decision.reason, bucket, now);
      throw new ProviderBudgetExceeded(provider, new Date(decision.untilMs).toISOString(), decision.reason);
    }

    type RecordedOutcome =
      | { type: 'success'; at: number }
      | { type: 'neutral'; at: number }
      | { type: 'failure'; at: number; kind: ProviderFailureKind; retryAfterMs?: number };

    let recordedOutcome: RecordedOutcome | undefined;
    let releasePromise: Promise<void> | undefined;
    let releasing = false;
    let renewInFlight: Promise<void> | undefined;

    const renewIntervalMs = Math.max(50, Math.floor(this.leaseTtlMs / 3));
    const renewTimer = setInterval(() => {
      if (releasing || renewInFlight) return;
      const renewAt = this.now();
      renewInFlight = db
        .query(
          `UPDATE ${db.schema}.provider_concurrency_leases
              SET expires_at_ms = $3
            WHERE provider = $1 AND lease_id = $2`,
          [provider, decision.leaseId, renewAt + this.leaseTtlMs],
        )
        .then(() => {})
        .catch(() => {})
        .finally(() => {
          renewInFlight = undefined;
        });
    }, renewIntervalMs);
    renewTimer.unref?.();

    const recordOutcomeMetrics = (outcome: string) => {
      const elapsedMs = Math.max(0, performance.now() - startedPerf);
      this.providerMetrics.providerCallsTotal.inc({ provider, mode: decision.mode, outcome });
      this.providerMetrics.providerCallDurationMs.observe(elapsedMs, { provider, mode: decision.mode, outcome });
    };

    const settleAndRelease = (): Promise<void> => {
      if (releasePromise) return releasePromise;
      releasing = true;
      clearInterval(renewTimer);
      releasePromise = (async () => {
        if (renewInFlight) {
          await renewInFlight;
        }
        const releaseAt = recordedOutcome?.at ?? this.now();
        await db.transaction(async client => {
          await db.query(`SELECT pg_advisory_xact_lock(hashtext('mdn_resilience:' || $1))`, [lockTarget], client);

          if (recordedOutcome?.type === 'success') {
            if (rule.ownerCircuitBreaker && owner) {
              const ob = await this.loadCircuitRow(db, client, provider, 'owner', owner, rule.ownerCircuitBreaker);
              bucket.ownerCircuits.set(owner, ob);
              if (this.applyBreakerSuccessOutcome(provider, bucket, rule, 'owner', ob, rule.ownerCircuitBreaker, decision.ownerGeneration, decision.ownerProbe, decision.ownerWasReconcile, releaseAt)) {
                await this.saveCircuitRow(db, client, provider, 'owner', owner, ob, releaseAt);
              }
            }
            if (rule.circuitBreaker) {
              const pb = await this.loadCircuitRow(db, client, provider, 'provider', '', rule.circuitBreaker);
              bucket.providerCircuit = pb;
              if (this.applyBreakerSuccessOutcome(provider, bucket, rule, 'provider', pb, rule.circuitBreaker, decision.providerGeneration, decision.providerProbe, decision.providerWasReconcile, releaseAt)) {
                await this.saveCircuitRow(db, client, provider, 'provider', '', pb, releaseAt);
              }
            }
          } else if (recordedOutcome?.type === 'failure' && recordedOutcome.kind !== 'client_error' && recordedOutcome.kind !== 'aborted') {
            if (rule.ownerCircuitBreaker && owner) {
              const ob = await this.loadCircuitRow(db, client, provider, 'owner', owner, rule.ownerCircuitBreaker);
              bucket.ownerCircuits.set(owner, ob);
              if (this.applyBreakerFailureOutcome(provider, bucket, 'owner', ob, rule.ownerCircuitBreaker, decision.ownerGeneration, decision.ownerProbe, decision.ownerWasReconcile, { kind: recordedOutcome.kind, retryAfterMs: recordedOutcome.retryAfterMs }, releaseAt)) {
                await this.saveCircuitRow(db, client, provider, 'owner', owner, ob, releaseAt);
              }
            }
            if (rule.circuitBreaker) {
              const pb = await this.loadCircuitRow(db, client, provider, 'provider', '', rule.circuitBreaker);
              bucket.providerCircuit = pb;
              if (this.applyBreakerFailureOutcome(provider, bucket, 'provider', pb, rule.circuitBreaker, decision.providerGeneration, decision.providerProbe, decision.providerWasReconcile, { kind: recordedOutcome.kind, retryAfterMs: recordedOutcome.retryAfterMs }, releaseAt)) {
                await this.saveCircuitRow(db, client, provider, 'provider', '', pb, releaseAt);
              }
            }
          }

          await db.query(
            `DELETE FROM ${db.schema}.provider_concurrency_leases WHERE provider = $1 AND lease_id = $2`,
            [provider, decision.leaseId],
            client,
          );

          const remainingRes = await db.query<{ owner: string | null; mode: ProviderExecutionMode }>(
            `SELECT owner, mode FROM ${db.schema}.provider_concurrency_leases WHERE provider = $1 AND expires_at_ms > $2`,
            [provider, releaseAt],
            client,
          );
          let remInflight = 0;
          let remReconcile = 0;
          const remOwners = new Map<string, number>();
          for (const l of remainingRes.rows) {
            remInflight++;
            if (l.mode === 'reconcile') remReconcile++;
            if (l.owner) remOwners.set(l.owner, (remOwners.get(l.owner) ?? 0) + 1);
          }
          bucket.inflight = remInflight;
          bucket.reconcileInflight = remReconcile;
          bucket.ownerInflight.clear();
          for (const [k, v] of remOwners) bucket.ownerInflight.set(k, v);
          this.providerMetrics.providerInflight.set(bucket.inflight, { provider });
        });
      })();
      return releasePromise;
    };

    const permit: ProviderResiliencePermit = {
      provider,
      mode: decision.mode,
      recordSuccess: () => {
        if (recordedOutcome) return;
        recordedOutcome = { type: 'success', at: this.now() };
        recordOutcomeMetrics('success');
      },
      recordNeutral: () => {
        if (recordedOutcome) return;
        recordedOutcome = { type: 'neutral', at: this.now() };
        recordOutcomeMetrics('client_error');
      },
      recordHttpStatus: (status, retryAfter) => {
        if (recordedOutcome) return;
        if (status === 429) {
          permit.recordFailure({ kind: 'rate_limited', status, retryAfter });
        } else if (status === 408) {
          permit.recordFailure({ kind: 'timeout', status, retryAfter });
        } else if (status >= 500) {
          permit.recordFailure({ kind: 'server_error', status, retryAfter });
        } else if (status >= 200 && status < 300) {
          permit.recordSuccess();
        } else {
          permit.recordNeutral();
        }
      },
      recordFailure: failure => {
        if (recordedOutcome) return;
        const at = this.now();
        const retryAfterMs = failure.retryAfterMs !== undefined
          ? failure.retryAfterMs
          : parseRetryAfterMs(failure.retryAfter, at, 3_600_000);
        recordedOutcome = { type: 'failure', at, kind: failure.kind, retryAfterMs };
        recordOutcomeMetrics(failure.kind);
      },
      recordError: (error, callerSignal) => {
        if (recordedOutcome) return;
        const at = this.now();
        const classified = classifyProviderFailure(error, callerSignal, at);
        if (!classified.tripWorthy) {
          recordedOutcome = { type: 'neutral', at };
          recordOutcomeMetrics(classified.kind);
          return;
        }
        permit.recordFailure({
          kind: classified.kind,
          status: classified.status,
          retryAfterMs: classified.retryAfterMs,
        });
      },
      release: () => {
        void settleAndRelease().catch(() => {});
      },
      releaseAsync: () => settleAndRelease(),
    };

    return permit;
  }

  /** Runs a provider operation under bulkhead concurrency and circuit-breaker protection. */
  async execute<T>(
    provider: string,
    options: ProviderResilienceOptions,
    run: (permit: ProviderResiliencePermit) => Promise<T>,
    callerSignal?: AbortSignal,
  ): Promise<T> {
    if (!this.hasPolicy(provider)) {
      return run(noopPermit(provider));
    }
    const permit = this.db ? await this.acquireAsync(provider, options) : this.acquire(provider, options);
    const span = startSpan('provider.egress', {
      kind: 'client',
      attributes: {
        'provider.name': provider,
        'provider.mode': permit.mode,
        ...(options.operation ? { 'provider.operation': options.operation } : {}),
      },
    });
    try {
      const result = await run(permit);
      permit.recordSuccess();
      span.setStatus('ok');
      return result;
    } catch (error) {
      permit.recordError(error, callerSignal);
      span.recordException(error);
      span.setStatus('error', error instanceof Error ? error.message : String(error));
      throw error;
    } finally {
      const read = borrowedReads.get(permit);
      if (read) read.outerEnded = true;
      else await releaseProviderPermit(permit);
      span.end();
    }
  }

  /** Reads an authoritative snapshot directly from PostgreSQL when `db` is configured (or local memory otherwise). */
  async snapshotAsync(provider: string, owner?: string): Promise<ProviderResilienceSnapshot> {
    if (!this.db) return this.snapshot(provider, owner);
    const rule = Object.hasOwn(this.config, provider) ? this.config[provider] : undefined;
    if (!rule) {
      return { configured: false, inflight: 0, ownerInflight: 0, openOwnerCircuits: 0, providerCircuit: null, ownerCircuit: null };
    }
    const db = this.db;
    const now = this.now();
    return db.transaction(async client => {
      const activeRes = await db.query<{
        owner: string | null;
        mode: ProviderExecutionMode;
        generation: number;
        owner_generation: number;
      }>(
        `SELECT owner, mode, generation, owner_generation
           FROM ${db.schema}.provider_concurrency_leases
          WHERE provider = $1 AND expires_at_ms > $2`,
        [provider, now],
        client,
      );
      const activeLeases = activeRes.rows;
      const inflight = activeLeases.length;
      const ownerInflight = owner ? activeLeases.filter(l => l.owner === owner).length : 0;
      const openOwnersRes = await db.query<{ cnt: number }>(
        `SELECT count(*)::int AS cnt
           FROM ${db.schema}.provider_circuit_states
          WHERE provider = $1 AND scope = 'owner' AND state = 'open' AND opened_until_ms > $2`,
        [provider, now],
        client,
      );
      const openOwnerCircuits = Number(openOwnersRes.rows[0]?.cnt ?? 0);

      const toSnap = (rec: BreakerRecord | undefined, cfg: CircuitBreakerConfig | undefined): CircuitSnapshot | null => {
        if (!rec || !cfg) return null;
        pruneSamples(rec, cfg.windowMs, now, Math.max(cfg.minSamples * 20, 500));
        let windowFailures = 0;
        for (const s of rec.samples) if (s.failed) windowFailures++;
        const effectiveState: CircuitState = rec.state === 'open' && now >= rec.openedUntil ? 'half_open' : rec.state;
        return {
          state: effectiveState,
          consecutiveFailures: rec.consecutiveFailures,
          openedUntil: rec.openedUntil,
          halfOpenInFlight: rec.halfOpenInFlight,
          halfOpenSuccesses: rec.halfOpenSuccesses,
          halfOpenAllowedConcurrency: rec.halfOpenAllowedConcurrency,
          windowSamples: rec.samples.length,
          windowFailures,
        };
      };

      let providerRec: BreakerRecord | undefined;
      if (rule.circuitBreaker) {
        providerRec = await this.loadCircuitRow(db, client, provider, 'provider', '', rule.circuitBreaker);
        providerRec.halfOpenInFlight = activeLeases.filter(
          l => l.mode === 'probe' && Number(l.generation) === providerRec!.generation,
        ).length;
      }
      let ownerRec: BreakerRecord | undefined;
      if (owner && rule.ownerCircuitBreaker) {
        ownerRec = await this.loadCircuitRow(db, client, provider, 'owner', owner, rule.ownerCircuitBreaker);
        ownerRec.halfOpenInFlight = activeLeases.filter(
          l => l.owner === owner && l.mode === 'probe' && Number(l.owner_generation) === ownerRec!.generation,
        ).length;
      }

      return {
        configured: true,
        inflight,
        ownerInflight,
        openOwnerCircuits,
        providerCircuit: toSnap(providerRec, rule.circuitBreaker),
        ownerCircuit: toSnap(ownerRec, rule.ownerCircuitBreaker),
      };
    });
  }

  /** Clears both in-memory and PostgreSQL-backed leases/circuit state when `db` is configured. */
  async resetAsync(provider?: string): Promise<void> {
    this.reset(provider);
    if (!this.db) return;
    if (provider !== undefined) {
      await this.db.query(`DELETE FROM ${this.db.schema}.provider_concurrency_leases WHERE provider = $1`, [provider]);
      await this.db.query(`DELETE FROM ${this.db.schema}.provider_circuit_states WHERE provider = $1`, [provider]);
    } else {
      await this.db.query(`DELETE FROM ${this.db.schema}.provider_concurrency_leases`);
      await this.db.query(`DELETE FROM ${this.db.schema}.provider_circuit_states`);
    }
  }

  snapshot(provider: string, owner?: string): ProviderResilienceSnapshot {
    const rule = Object.hasOwn(this.config, provider) ? this.config[provider] : undefined;
    if (!rule) {
      return { configured: false, inflight: 0, ownerInflight: 0, openOwnerCircuits: 0, providerCircuit: null, ownerCircuit: null };
    }
    const now = this.now();
    const bucket = this.buckets.get(provider);
    const toSnap = (rec: BreakerRecord | undefined, cfg: CircuitBreakerConfig | undefined): CircuitSnapshot | null => {
      if (!rec || !cfg) return null;
      pruneSamples(rec, cfg.windowMs, now, Math.max(cfg.minSamples * 20, 500));
      let windowFailures = 0;
      for (const s of rec.samples) if (s.failed) windowFailures++;
      const effectiveState: CircuitState = rec.state === 'open' && now >= rec.openedUntil ? 'half_open' : rec.state;
      return {
        state: effectiveState,
        consecutiveFailures: rec.consecutiveFailures,
        openedUntil: rec.openedUntil,
        halfOpenInFlight: rec.halfOpenInFlight,
        halfOpenSuccesses: rec.halfOpenSuccesses,
        halfOpenAllowedConcurrency: rec.halfOpenAllowedConcurrency,
        windowSamples: rec.samples.length,
        windowFailures,
      };
    };
    return {
      configured: true,
      inflight: bucket?.inflight ?? 0,
      ownerInflight: owner ? (bucket?.ownerInflight.get(owner) ?? 0) : 0,
      openOwnerCircuits: bucket ? this.countOpenOwnerCircuits(bucket, now) : 0,
      providerCircuit: toSnap(bucket?.providerCircuit, rule.circuitBreaker),
      ownerCircuit: owner ? toSnap(bucket?.ownerCircuits.get(owner), rule.ownerCircuitBreaker) : null,
    };
  }

  reset(provider?: string): void {
    if (provider !== undefined) {
      this.buckets.delete(provider);
      this.providerMetrics.providerInflight.set(0, { provider });
      this.providerMetrics.providerCircuitState.set(0, { provider, scope: 'provider' });
      this.providerMetrics.providerOwnerCircuitsOpen.set(0, { provider });
      return;
    }
    for (const name of this.buckets.keys()) {
      this.providerMetrics.providerInflight.set(0, { provider: name });
      this.providerMetrics.providerCircuitState.set(0, { provider: name, scope: 'provider' });
      this.providerMetrics.providerOwnerCircuitsOpen.set(0, { provider: name });
    }
    this.buckets.clear();
  }
}
