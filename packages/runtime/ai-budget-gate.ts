import { z } from 'zod';
import { foundryEnv } from '../core/env-compat.js';
import { RateLimitedError, digest } from '../core/identity.js';
import type { MetricsRegistry } from '../core/metrics.js';
import type { Database } from './database.js';
import {
  ProviderBudgetExceeded,
  ProviderResilience,
  type ProviderFailureKind,
  type ProviderResilienceInput,
  type ProviderResiliencePermit,
  type ProviderResilienceSnapshot,
} from './provider-budgets.js';

export const MODEL_EGRESS_ROUTES = [
  'compute_registry',
  'component_model',
  'ontology_agent',
  'workflow_step',
  'trial_workflow_step',
] as const;

export const modelEgressRouteSchema = z.enum(MODEL_EGRESS_ROUTES);
export type ModelEgressRoute = z.infer<typeof modelEgressRouteSchema>;

export const aiRateLimitRuleSchema = z.strictObject({
  perMinute: z.number().positive().max(1_000_000),
  burst: z.number().int().min(1).max(1_000_000),
});

export const aiCircuitBreakerRuleSchema = z.strictObject({
  failureThreshold: z.number().int().min(1).max(10_000).optional(),
  failureRateThreshold: z.number().gt(0).lte(1).optional(),
  minSamples: z.number().int().min(1).max(10_000).default(5),
  windowMs: z.number().int().min(50).max(3_600_000).default(60_000),
  cooldownMs: z.number().int().min(10).max(3_600_000).default(30_000),
  maxRetryAfterMs: z.number().int().min(100).max(3_600_000).default(300_000),
  halfOpenMaxConcurrent: z.number().int().min(1).max(100).default(1),
  halfOpenSuccessThreshold: z.number().int().min(1).max(100).default(2),
  halfOpenRampStep: z.number().int().min(0).max(100).default(1),
  allowReadReconcile: z.boolean().default(false),
}).refine(
  value => value.failureThreshold !== undefined || value.failureRateThreshold !== undefined,
  'Configure failureThreshold or failureRateThreshold for circuitBreaker',
);

export const aiBudgetGateRuleSchema = z.strictObject({
  rateLimit: aiRateLimitRuleSchema.optional(),
  maxConcurrent: z.number().int().min(1).max(10_000).optional(),
  maxConcurrentPerTenant: z.number().int().min(1).max(10_000).optional(),
  concurrencyBackoffMs: z.number().int().min(10).max(600_000).default(1000),
  circuitBreaker: aiCircuitBreakerRuleSchema.optional(),
  tenantCircuitBreaker: aiCircuitBreakerRuleSchema.optional(),
});

export const aiBudgetGateConfigSchema = z.strictObject({
  default: aiBudgetGateRuleSchema.optional(),
  providers: z.record(z.string().min(1).max(160), aiBudgetGateRuleSchema).optional(),
  routes: z.partialRecord(modelEgressRouteSchema, aiBudgetGateRuleSchema).optional(),
  tenants: z.record(z.string().min(1).max(200), aiBudgetGateRuleSchema).optional(),
  ontologies: z.record(z.string().min(1).max(160), aiBudgetGateRuleSchema).optional(),
});

export type AiRateLimitRule = z.output<typeof aiRateLimitRuleSchema>;
export type AiCircuitBreakerRule = z.output<typeof aiCircuitBreakerRuleSchema>;
export type AiBudgetGateRule = z.output<typeof aiBudgetGateRuleSchema>;
export type AiBudgetGateConfig = z.output<typeof aiBudgetGateConfigSchema>;
export type AiBudgetGateInput = z.input<typeof aiBudgetGateConfigSchema>;

/** Parses FOUNDRY_AI_BUDGET_GATE (or legacy EIGOS_AI_BUDGET_GATE) local guardrail configuration. */
export function configuredAiBudgetGateConfig(text = foundryEnv('AI_BUDGET_GATE')): AiBudgetGateConfig {
  return text ? aiBudgetGateConfigSchema.parse(JSON.parse(text)) : {};
}

export interface AiBudgetGateScope {
  provider: string;
  tenantId?: string | null;
  owner?: string;
  ontologyId?: string | null;
  route: ModelEgressRoute;
  operation?: string;
}

export interface AiBudgetGatePermit {
  readonly scope: AiBudgetGateScope;
  recordSuccess(): void;
  recordNeutral(): void;
  recordHttpStatus(status: number, retryAfter?: string | number | null): void;
  recordFailure(failure: {
    kind: ProviderFailureKind;
    retryAfter?: string | number | null;
    retryAfterMs?: number;
    status?: number;
  }): void;
  recordError(error: unknown, callerSignal?: AbortSignal): void;
  release(): Promise<void>;
}

export interface AiBudgetGateInit {
  /** Optional PostgreSQL handle for distributed concurrency & circuit-breaker coordination. */
  db?: Database;
  /** Optional shared ProviderResilience also checked for provider-level policies. */
  resilience?: ProviderResilience;
  now?: () => number;
  registry?: MetricsRegistry;
  emitEvents?: boolean;
  leaseTtlMs?: number;
  instanceId?: string;
}

interface RateBucketState {
  tokens: number;
  refilledAtMs: number;
}

interface MatchedRule {
  dimension: 'default' | 'route' | 'provider' | 'ontology' | 'tenant';
  label: string;
  resilienceKey: string;
  rateBucketKey: string;
  rule: AiBudgetGateRule;
}

const MAX_RATE_BUCKETS = 8192;

function toResilienceKey(prefix: string, raw: string): string {
  const candidate = `ai:${prefix}:${raw}`;
  if (candidate.length <= 80) return candidate;
  return `ai:${prefix}:${digest(raw).slice(0, 40)}`;
}

function hasResilienceRule(rule: AiBudgetGateRule): boolean {
  return (
    rule.maxConcurrent !== undefined
    || rule.maxConcurrentPerTenant !== undefined
    || rule.circuitBreaker !== undefined
    || rule.tenantCircuitBreaker !== undefined
  );
}

function buildResilienceConfig(config: AiBudgetGateConfig): ProviderResilienceInput {
  const out: ProviderResilienceInput = {};
  const addRule = (key: string, rule: AiBudgetGateRule) => {
    if (!hasResilienceRule(rule)) return;
    out[key] = {
      ...(rule.maxConcurrent !== undefined ? { maxConcurrent: rule.maxConcurrent } : {}),
      ...(rule.maxConcurrentPerTenant !== undefined ? { maxConcurrentPerOwner: rule.maxConcurrentPerTenant } : {}),
      concurrencyBackoffMs: rule.concurrencyBackoffMs,
      ...(rule.circuitBreaker ? { circuitBreaker: rule.circuitBreaker } : {}),
      ...(rule.tenantCircuitBreaker ? { ownerCircuitBreaker: rule.tenantCircuitBreaker } : {}),
    };
  };
  if (config.default) addRule('ai:default', config.default);
  for (const [route, rule] of Object.entries(config.routes ?? {})) {
    if (rule) addRule(toResilienceKey('rt', route), rule);
  }
  for (const [provider, rule] of Object.entries(config.providers ?? {})) {
    addRule(toResilienceKey('pr', provider), rule);
  }
  for (const [ontology, rule] of Object.entries(config.ontologies ?? {})) {
    addRule(toResilienceKey('on', ontology), rule);
  }
  for (const [tenant, rule] of Object.entries(config.tenants ?? {})) {
    addRule(toResilienceKey('tn', tenant), rule);
  }
  return out;
}

function retryAfterSecondsFromIso(untilIso: string, nowMs: number): number {
  const targetMs = Date.parse(untilIso);
  if (!Number.isFinite(targetMs)) return 1;
  return Math.max(1, Math.ceil((targetMs - nowMs) / 1000));
}

function mapGateRateLimitedError(
  scope: AiBudgetGateScope,
  dimension: string,
  reason: string,
  retryAfterSeconds: number,
  message: string,
): RateLimitedError {
  return new RateLimitedError(message, {
    retryAfter: Math.max(1, Math.ceil(retryAfterSeconds)),
    details: {
      gate: 'ai_budget_gate',
      reason,
      scope: dimension,
      provider: scope.provider,
      route: scope.route,
      ...(scope.ontologyId ? { ontologyId: scope.ontologyId } : {}),
    },
  });
}

/**
 * Foundry's converged local protection guardrail for AI/model egress.
 *
 * Enforces ONLY local protection controls: per-(provider, tenant, ontology, route) rate limiting,
 * concurrency slots, and circuit breaking — returning structured `429 RATE_LIMITED` (`retryable: true`,
 * `retryAfter`) when tripped.
 *
 * Never allocates, stores, or deducts token or USD budget balances: all authoritative token/cost
 * accounting belongs solely to MDN-Agents' unified budget ledger (`AgentsBudgetLedgerClient`).
 */
export class AiBudgetGate {
  private readonly config: AiBudgetGateConfig;
  private readonly now: () => number;
  private readonly gateResilience: ProviderResilience;
  private readonly sharedResilience?: ProviderResilience;
  private readonly rateBuckets = new Map<string, RateBucketState>();

  constructor(config?: AiBudgetGateInput, init: AiBudgetGateInit = {}) {
    this.config = config ? aiBudgetGateConfigSchema.parse(config) : configuredAiBudgetGateConfig();
    this.now = init.now ?? (() => Date.now());
    this.sharedResilience = init.resilience;
    this.gateResilience = new ProviderResilience(buildResilienceConfig(this.config), {
      db: init.db,
      now: this.now,
      registry: init.registry,
      emitEvents: init.emitEvents,
      leaseTtlMs: init.leaseTtlMs,
      instanceId: init.instanceId,
    });
  }

  get isDistributed(): boolean {
    return this.gateResilience.isDistributed || Boolean(this.sharedResilience?.isDistributed);
  }

  private matchRules(scope: AiBudgetGateScope): MatchedRule[] {
    const matched: MatchedRule[] = [];
    const tenantKey = scope.tenantId ?? scope.owner ?? undefined;
    if (this.config.default) {
      matched.push({
        dimension: 'default',
        label: 'default',
        resilienceKey: 'ai:default',
        rateBucketKey: `default:${tenantKey ?? 'global'}`,
        rule: this.config.default,
      });
    }
    const routeRule = this.config.routes && Object.hasOwn(this.config.routes, scope.route)
      ? this.config.routes[scope.route]
      : undefined;
    if (routeRule) {
      matched.push({
        dimension: 'route',
        label: `route:${scope.route}`,
        resilienceKey: toResilienceKey('rt', scope.route),
        rateBucketKey: `route:${scope.route}`,
        rule: routeRule,
      });
    }
    const providerRule = this.config.providers && Object.hasOwn(this.config.providers, scope.provider)
      ? this.config.providers[scope.provider]
      : undefined;
    if (providerRule) {
      matched.push({
        dimension: 'provider',
        label: `provider:${scope.provider}`,
        resilienceKey: toResilienceKey('pr', scope.provider),
        rateBucketKey: `provider:${scope.provider}`,
        rule: providerRule,
      });
    }
    const ontologyId = scope.ontologyId ?? undefined;
    const ontologyRule = ontologyId && this.config.ontologies && Object.hasOwn(this.config.ontologies, ontologyId)
      ? this.config.ontologies[ontologyId]
      : undefined;
    if (ontologyId && ontologyRule) {
      matched.push({
        dimension: 'ontology',
        label: `ontology:${ontologyId}`,
        resilienceKey: toResilienceKey('on', ontologyId),
        rateBucketKey: `ontology:${ontologyId}`,
        rule: ontologyRule,
      });
    }
    const tenantRule = tenantKey && this.config.tenants && Object.hasOwn(this.config.tenants, tenantKey)
      ? this.config.tenants[tenantKey]
      : undefined;
    if (tenantKey && tenantRule) {
      matched.push({
        dimension: 'tenant',
        label: `tenant:${tenantKey}`,
        resilienceKey: toResilienceKey('tn', tenantKey),
        rateBucketKey: `tenant:${tenantKey}`,
        rule: tenantRule,
      });
    }
    return matched;
  }

  private checkAndConsumeRates(matched: readonly MatchedRule[], scope: AiBudgetGateScope): void {
    const nowMs = this.now();
    const pending: Array<{ key: string; nextTokens: number; nowMs: number }> = [];

    // Phase 1: check every matched rate bucket before mutating any bucket.
    for (const item of matched) {
      const rate = item.rule.rateLimit;
      if (!rate) continue;
      const perMs = rate.perMinute / 60_000;
      const existing = this.rateBuckets.get(item.rateBucketKey);
      const currentTokens = existing
        ? Math.min(rate.burst, existing.tokens + Math.max(0, nowMs - existing.refilledAtMs) * perMs)
        : rate.burst;
      if (currentTokens < 1) {
        const waitMs = Math.ceil((1 - currentTokens) / perMs);
        const retryAfterSeconds = Math.max(1, Math.ceil(waitMs / 1000));
        throw mapGateRateLimitedError(
          scope,
          item.label,
          'rate_limit',
          retryAfterSeconds,
          `AI local rate limit exceeded for ${item.label} (retry after ${retryAfterSeconds}s)`,
        );
      }
      pending.push({ key: item.rateBucketKey, nextTokens: currentTokens - 1, nowMs });
    }

    // Phase 2: commit consumption across all matched buckets atomically in memory.
    if (pending.length > 0 && this.rateBuckets.size + pending.length > MAX_RATE_BUCKETS) {
      for (const [key, state] of this.rateBuckets) {
        if (nowMs - state.refilledAtMs > 600_000) {
          this.rateBuckets.delete(key);
          if (this.rateBuckets.size + pending.length <= MAX_RATE_BUCKETS) break;
        }
      }
    }
    for (const entry of pending) {
      this.rateBuckets.set(entry.key, { tokens: entry.nextTokens, refilledAtMs: entry.nowMs });
    }
  }

  private async releasePermits(permits: readonly ProviderResiliencePermit[]): Promise<void> {
    for (let i = permits.length - 1; i >= 0; i--) {
      const permit = permits[i]!;
      if (permit.releaseAsync) {
        await permit.releaseAsync();
      } else {
        permit.release();
      }
    }
  }

  /**
   * Acquires all local protection gates (circuit breaker, concurrency slots, and rate limit)
   * for a model egress call. Throws `RateLimitedError` (`429`, `retryable: true`, `retryAfter`)
   * if any protection limit trips.
   */
  async acquire(scope: AiBudgetGateScope): Promise<AiBudgetGatePermit> {
    const matched = this.matchRules(scope);
    const owner = scope.tenantId ?? scope.owner ?? undefined;
    const operation = scope.operation ?? scope.route;
    const acquired: ProviderResiliencePermit[] = [];

    try {
      // 1. Check shared ProviderResilience policy for the raw provider if configured.
      if (this.sharedResilience?.hasPolicy(scope.provider)) {
        try {
          const permit = this.sharedResilience.isDistributed
            ? await this.sharedResilience.acquireAsync(scope.provider, { owner, operation })
            : this.sharedResilience.acquire(scope.provider, { owner, operation });
          acquired.push(permit);
        } catch (error) {
          if (error instanceof ProviderBudgetExceeded) {
            const retryAfter = retryAfterSecondsFromIso(error.until, this.now());
            throw mapGateRateLimitedError(
              scope,
              `provider:${scope.provider}`,
              error.reason ?? 'concurrency',
              retryAfter,
              error.message,
            );
          }
          throw error;
        }
      }

      // 2. Check AiBudgetGate per-dimension circuit breakers & concurrency slots.
      for (const item of matched) {
        if (!this.gateResilience.hasPolicy(item.resilienceKey)) continue;
        try {
          const permit = this.gateResilience.isDistributed
            ? await this.gateResilience.acquireAsync(item.resilienceKey, { owner, operation })
            : this.gateResilience.acquire(item.resilienceKey, { owner, operation });
          acquired.push(permit);
        } catch (error) {
          if (error instanceof ProviderBudgetExceeded) {
            const retryAfter = retryAfterSecondsFromIso(error.until, this.now());
            throw mapGateRateLimitedError(
              scope,
              item.label,
              error.reason ?? 'concurrency',
              retryAfter,
              `AI local protection gate tripped for ${item.label} (${error.reason ?? 'limit'})`,
            );
          }
          throw error;
        }
      }

      // 3. Check & consume local request-rate limits (no token/USD balances).
      this.checkAndConsumeRates(matched, scope);
    } catch (error) {
      for (const permit of acquired) permit.recordNeutral();
      await this.releasePermits(acquired);
      throw error;
    }

    let released = false;
    return {
      scope,
      recordSuccess: () => {
        for (const permit of acquired) permit.recordSuccess();
      },
      recordNeutral: () => {
        for (const permit of acquired) permit.recordNeutral();
      },
      recordHttpStatus: (status, retryAfter) => {
        for (const permit of acquired) permit.recordHttpStatus(status, retryAfter);
      },
      recordFailure: failure => {
        for (const permit of acquired) permit.recordFailure(failure);
      },
      recordError: (error, callerSignal) => {
        for (const permit of acquired) permit.recordError(error, callerSignal);
      },
      release: async () => {
        if (released) return;
        released = true;
        await this.releasePermits(acquired);
      },
    };
  }

  /** Runs an outbound model operation under local protection guardrails. */
  async execute<T>(
    scope: AiBudgetGateScope,
    run: (permit: AiBudgetGatePermit) => Promise<T>,
    callerSignal?: AbortSignal,
  ): Promise<T> {
    const permit = await this.acquire(scope);
    try {
      const result = await run(permit);
      permit.recordSuccess();
      return result;
    } catch (error) {
      permit.recordError(error, callerSignal);
      throw error;
    } finally {
      await permit.release();
    }
  }

  async snapshotAsync(
    dimension: 'default' | 'route' | 'provider' | 'ontology' | 'tenant',
    key = '',
    tenant?: string,
  ): Promise<ProviderResilienceSnapshot> {
    const resilienceKey =
      dimension === 'default' ? 'ai:default'
      : dimension === 'route' ? toResilienceKey('rt', key)
      : dimension === 'provider' ? toResilienceKey('pr', key)
      : dimension === 'ontology' ? toResilienceKey('on', key)
      : toResilienceKey('tn', key);
    return this.gateResilience.snapshotAsync(resilienceKey, tenant);
  }

  async resetAsync(): Promise<void> {
    this.rateBuckets.clear();
    await this.gateResilience.resetAsync();
  }

  reset(): void {
    this.rateBuckets.clear();
    this.gateResilience.reset();
  }
}
