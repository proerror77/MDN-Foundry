import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import type { ObjectRef } from '../ontology/schema.js';
import type { Database, Sql } from './database.js';

/**
 * Palantir-native Automate Platform Guardrails & Sliding-Window Storm Breaker (Wave 1 F3 / P0-2b).
 *
 * Hard Architectural Invariants:
 * 1. ZERO-LLM INVARIANT: Guardrail evaluation, storm-breaker surge detection, rule auto-pause,
 *    and storm alert emission are 100% deterministic PostgreSQL/TypeScript logic with ZERO LLM calls.
 * 2. RESTART DURABILITY: Sliding-window trigger events, per-target cooldowns, daily execution caps,
 *    and storm-breaker pause state are all persisted atomically in PostgreSQL so worker/indexer/gateway
 *    restarts can NEVER bypass `dailyRunLimit`, `cooldownSeconds`, `rateLimit`, or `STORM_BREAKER_TRIPPED`.
 * 3. SAFE DEFAULTS + CLAMPING: Omitted guardrails automatically resolve to safe platform defaults,
 *    and unsafe extreme overrides are clamped into `AUTOMATE_PLATFORM_LIMITS`.
 */

export const STORM_BREAKER_PAUSE_REASON = 'STORM_BREAKER_TRIPPED' as const;

export const AUTOMATE_PLATFORM_DEFAULTS = {
  rateLimit: {
    maxTriggers: 200,
    windowSeconds: 60,
  },
  cooldownSeconds: 10,
  maxInFlightRuns: 10,
  dailyRunLimit: 1000,
  stormBreaker: {
    enabled: true,
    windowSeconds: 60,
    maxTriggersInWindow: 250,
  },
} as const;

export const AUTOMATE_PLATFORM_LIMITS = {
  rateLimit: {
    minTriggers: 1,
    maxTriggers: 1000,
    minWindowSeconds: 1,
    maxWindowSeconds: 86_400,
  },
  cooldownSeconds: {
    min: 0,
    max: 86_400,
  },
  maxInFlightRuns: {
    min: 1,
    max: 100,
  },
  dailyRunLimit: {
    min: 1,
    max: 10_000,
  },
  stormBreaker: {
    minWindowSeconds: 5,
    maxWindowSeconds: 3_600,
    minTriggers: 2,
    maxTriggers: 2_000,
  },
} as const;

export const AUTOMATE_GUARDRAILS_TABLES = [
  'automation_rule_trigger_events',
  'automation_rule_daily_counters',
  'automation_rule_cooldowns',
] as const;

export const ruleRateLimitInputSchema = z.strictObject({
  maxTriggers: z.number().int().positive(),
  windowSeconds: z.number().int().positive(),
});

export const ruleStormBreakerInputSchema = z.strictObject({
  enabled: z.boolean().optional(),
  windowSeconds: z.number().int().positive().optional(),
  maxTriggersInWindow: z.number().int().positive().optional(),
});

export const ruleGuardrailsInputFields = {
  rateLimit: ruleRateLimitInputSchema.optional(),
  cooldownSeconds: z.number().int().min(0).optional(),
  maxInFlightRuns: z.number().int().positive().optional(),
  dailyRunLimit: z.number().int().positive().optional(),
  stormBreaker: ruleStormBreakerInputSchema.optional(),
};

export const pauseRuleSchema = z.strictObject({
  id: z.uuid(),
  reason: z.string().trim().min(1).max(200).optional(),
});

export const resumeRuleSchema = z.strictObject({
  id: z.uuid(),
  clearWindow: z.boolean().default(true),
});

export interface ResolvedRuleGuardrails {
  rateLimit: {
    maxTriggers: number;
    windowSeconds: number;
  };
  cooldownSeconds: number;
  maxInFlightRuns: number;
  dailyRunLimit: number;
  stormBreaker: {
    enabled: boolean;
    windowSeconds: number;
    maxTriggersInWindow: number;
  };
  clampedFields: string[];
}

export interface StormBreakerMetrics {
  windowSeconds: number;
  maxTriggersInWindow: number;
  existingTriggersInWindow: number;
  incomingTriggers: number;
  observedTriggers: number;
  trippedAt: string;
  lastObjectRef: ObjectRef | null;
}

function clampInt(value: number, min: number, max: number, field: string, clamped: string[]): number {
  const n = Math.floor(value);
  if (n < min) {
    clamped.push(field);
    return min;
  }
  if (n > max) {
    clamped.push(field);
    return max;
  }
  return n;
}

/**
 * Resolves effective platform-safe guardrails for an Automate rule body, applying safe defaults
 * when omitted and clamping unsafe extremes into `AUTOMATE_PLATFORM_LIMITS`.
 */
export function resolveRuleGuardrails(raw: unknown): ResolvedRuleGuardrails {
  const obj = raw && typeof raw === 'object' ? (raw as Record<string, unknown>) : {};
  const clampedFields: string[] = [];

  const rawRate = obj.rateLimit && typeof obj.rateLimit === 'object' ? (obj.rateLimit as Record<string, unknown>) : undefined;
  const rateMaxTriggers = typeof rawRate?.maxTriggers === 'number' && Number.isFinite(rawRate.maxTriggers)
    ? clampInt(rawRate.maxTriggers, AUTOMATE_PLATFORM_LIMITS.rateLimit.minTriggers, AUTOMATE_PLATFORM_LIMITS.rateLimit.maxTriggers, 'rateLimit.maxTriggers', clampedFields)
    : AUTOMATE_PLATFORM_DEFAULTS.rateLimit.maxTriggers;
  const rateWindowSeconds = typeof rawRate?.windowSeconds === 'number' && Number.isFinite(rawRate.windowSeconds)
    ? clampInt(rawRate.windowSeconds, AUTOMATE_PLATFORM_LIMITS.rateLimit.minWindowSeconds, AUTOMATE_PLATFORM_LIMITS.rateLimit.maxWindowSeconds, 'rateLimit.windowSeconds', clampedFields)
    : AUTOMATE_PLATFORM_DEFAULTS.rateLimit.windowSeconds;

  const cooldownSeconds = typeof obj.cooldownSeconds === 'number' && Number.isFinite(obj.cooldownSeconds)
    ? clampInt(obj.cooldownSeconds, AUTOMATE_PLATFORM_LIMITS.cooldownSeconds.min, AUTOMATE_PLATFORM_LIMITS.cooldownSeconds.max, 'cooldownSeconds', clampedFields)
    : AUTOMATE_PLATFORM_DEFAULTS.cooldownSeconds;

  const maxInFlightRuns = typeof obj.maxInFlightRuns === 'number' && Number.isFinite(obj.maxInFlightRuns)
    ? clampInt(obj.maxInFlightRuns, AUTOMATE_PLATFORM_LIMITS.maxInFlightRuns.min, AUTOMATE_PLATFORM_LIMITS.maxInFlightRuns.max, 'maxInFlightRuns', clampedFields)
    : AUTOMATE_PLATFORM_DEFAULTS.maxInFlightRuns;

  const dailyRunLimit = typeof obj.dailyRunLimit === 'number' && Number.isFinite(obj.dailyRunLimit)
    ? clampInt(obj.dailyRunLimit, AUTOMATE_PLATFORM_LIMITS.dailyRunLimit.min, AUTOMATE_PLATFORM_LIMITS.dailyRunLimit.max, 'dailyRunLimit', clampedFields)
    : AUTOMATE_PLATFORM_DEFAULTS.dailyRunLimit;

  const rawStorm = obj.stormBreaker && typeof obj.stormBreaker === 'object' ? (obj.stormBreaker as Record<string, unknown>) : undefined;
  const stormEnabled = typeof rawStorm?.enabled === 'boolean' ? rawStorm.enabled : AUTOMATE_PLATFORM_DEFAULTS.stormBreaker.enabled;
  const stormWindowSeconds = typeof rawStorm?.windowSeconds === 'number' && Number.isFinite(rawStorm.windowSeconds)
    ? clampInt(rawStorm.windowSeconds, AUTOMATE_PLATFORM_LIMITS.stormBreaker.minWindowSeconds, AUTOMATE_PLATFORM_LIMITS.stormBreaker.maxWindowSeconds, 'stormBreaker.windowSeconds', clampedFields)
    : AUTOMATE_PLATFORM_DEFAULTS.stormBreaker.windowSeconds;
  const stormMaxTriggers = typeof rawStorm?.maxTriggersInWindow === 'number' && Number.isFinite(rawStorm.maxTriggersInWindow)
    ? clampInt(rawStorm.maxTriggersInWindow, AUTOMATE_PLATFORM_LIMITS.stormBreaker.minTriggers, AUTOMATE_PLATFORM_LIMITS.stormBreaker.maxTriggers, 'stormBreaker.maxTriggersInWindow', clampedFields)
    : AUTOMATE_PLATFORM_DEFAULTS.stormBreaker.maxTriggersInWindow;

  return {
    rateLimit: {
      maxTriggers: rateMaxTriggers,
      windowSeconds: rateWindowSeconds,
    },
    cooldownSeconds,
    maxInFlightRuns,
    dailyRunLimit,
    stormBreaker: {
      enabled: stormEnabled,
      windowSeconds: stormWindowSeconds,
      maxTriggersInWindow: stormMaxTriggers,
    },
    clampedFields,
  };
}

/**
 * Returns a copy of `input` with any provided guardrail fields clamped to platform safe limits.
 * Preserves omitted fields as omitted so stored rule bodies stay backward compatible while
 * clamping unsafe extremes on write.
 */
export function normalizeRuleGuardrailsOnSave<T extends Record<string, unknown>>(input: T): T {
  const resolved = resolveRuleGuardrails(input);
  const out: Record<string, unknown> = { ...input };
  if (input.rateLimit !== undefined) {
    out.rateLimit = { ...resolved.rateLimit };
  }
  if (input.cooldownSeconds !== undefined) {
    out.cooldownSeconds = resolved.cooldownSeconds;
  }
  if (input.maxInFlightRuns !== undefined) {
    out.maxInFlightRuns = resolved.maxInFlightRuns;
  }
  if (input.dailyRunLimit !== undefined) {
    out.dailyRunLimit = resolved.dailyRunLimit;
  }
  if (input.stormBreaker !== undefined) {
    out.stormBreaker = { ...resolved.stormBreaker };
  }
  return out as T;
}

export const AUTOMATE_GUARDRAILS_INDEXES = [
  {
    name: 'automation_rule_trigger_events_window_idx',
    table: 'automation_rule_trigger_events',
    definition: '(rule_id, triggered_at DESC)',
  },
] as const;

export function automateGuardrailsTableStatements(schema: string): string[] {
  return [
    `CREATE TABLE IF NOT EXISTS ${schema}.automation_rule_trigger_events (
      id uuid PRIMARY KEY,
      rule_id uuid NOT NULL REFERENCES ${schema}.object_rules(id) ON DELETE CASCADE,
      owner text NOT NULL,
      ontology text NOT NULL,
      target_key text NOT NULL,
      admitted boolean NOT NULL DEFAULT true,
      triggered_at timestamptz NOT NULL DEFAULT clock_timestamp()
    )`,
    `CREATE TABLE IF NOT EXISTS ${schema}.automation_rule_daily_counters (
      rule_id uuid NOT NULL REFERENCES ${schema}.object_rules(id) ON DELETE CASCADE,
      utc_day date NOT NULL,
      owner text NOT NULL,
      ontology text NOT NULL,
      execution_count integer NOT NULL DEFAULT 0,
      delivery_count integer NOT NULL DEFAULT 0,
      updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
      PRIMARY KEY (rule_id, utc_day)
    )`,
    `CREATE TABLE IF NOT EXISTS ${schema}.automation_rule_cooldowns (
      rule_id uuid NOT NULL REFERENCES ${schema}.object_rules(id) ON DELETE CASCADE,
      target_key text NOT NULL,
      owner text NOT NULL,
      last_triggered_at timestamptz NOT NULL,
      cooldown_until timestamptz NOT NULL,
      PRIMARY KEY (rule_id, target_key)
    )`,
  ];
}

export interface GuardrailCandidate {
  targetKey: string;
  objectRef: ObjectRef;
}

export interface GuardrailEvaluationResult {
  stormTripped: boolean;
  stormMetrics?: StormBreakerMetrics;
  admittedIndices: number[];
  suppressedByCooldown: number;
  suppressedByRateLimit: number;
  suppressedByDailyLimit: number;
  dailyExecutionCount: number;
}

/**
 * Atomically evaluates sliding-window storm breaker, per-target cooldown, sliding-window rate limit,
 * and persisted daily execution cap inside an active Phase 2 rule-scan transaction (where `object_rules`
 * row `ruleId` is already locked `FOR UPDATE`).
 */
export async function evaluateRuleGuardrailsTx(
  db: Database,
  tx: Sql,
  params: {
    ruleId: string;
    owner: string;
    ontology: string;
    guardrails: ResolvedRuleGuardrails;
    candidates: readonly GuardrailCandidate[];
    now?: Date;
  },
): Promise<GuardrailEvaluationResult> {
  const { ruleId, owner, ontology, guardrails, candidates } = params;
  if (candidates.length === 0) {
    return {
      stormTripped: false,
      admittedIndices: [],
      suppressedByCooldown: 0,
      suppressedByRateLimit: 0,
      suppressedByDailyLimit: 0,
      dailyExecutionCount: 0,
    };
  }

  const s = db.schema;
  const now = params.now ?? new Date();
  const nowIso = now.toISOString();
  const utcDay = nowIso.slice(0, 10);

  // 1. Sliding-window storm breaker check (always evaluated BEFORE admission so a sudden surge
  //    immediately trips the breaker and halts execution before enqueueing surging runs).
  if (guardrails.stormBreaker.enabled) {
    const stormSinceIso = new Date(now.getTime() - guardrails.stormBreaker.windowSeconds * 1000).toISOString();
    const { rows: [stormRow] } = await db.query<{ count: string }>(
      `SELECT count(*)::text AS count
         FROM ${s}.automation_rule_trigger_events
        WHERE rule_id = $1 AND triggered_at >= $2::timestamptz AND triggered_at <= $3::timestamptz`,
      [ruleId, stormSinceIso, nowIso],
      tx,
    );
    const existingTriggersInWindow = Number(stormRow?.count ?? 0);
    const observedTriggers = existingTriggersInWindow + candidates.length;
    if (observedTriggers > guardrails.stormBreaker.maxTriggersInWindow) {
      const stormMetrics: StormBreakerMetrics = {
        windowSeconds: guardrails.stormBreaker.windowSeconds,
        maxTriggersInWindow: guardrails.stormBreaker.maxTriggersInWindow,
        existingTriggersInWindow,
        incomingTriggers: candidates.length,
        observedTriggers,
        trippedAt: nowIso,
        lastObjectRef: candidates[candidates.length - 1]?.objectRef ?? null,
      };
      return {
        stormTripped: true,
        stormMetrics,
        admittedIndices: [],
        suppressedByCooldown: 0,
        suppressedByRateLimit: 0,
        suppressedByDailyLimit: 0,
        dailyExecutionCount: 0,
      };
    }
  }

  // 2. Per-target cooldown filter (persisted in PG across restarts).
  let afterCooldownIndices: number[] = [];
  let suppressedByCooldown = 0;
  if (guardrails.cooldownSeconds > 0) {
    const uniqueTargets = [...new Set(candidates.map(c => c.targetKey))];
    const { rows: cooldownRows } = await db.query<{ target_key: string }>(
      `SELECT target_key
         FROM ${s}.automation_rule_cooldowns
        WHERE rule_id = $1 AND target_key = ANY($2::text[]) AND cooldown_until > $3::timestamptz`,
      [ruleId, uniqueTargets, nowIso],
      tx,
    );
    const activeCooldowns = new Set(cooldownRows.map(r => String(r.target_key)));
    const admittedTargetsInBatch = new Set<string>();
    for (let i = 0; i < candidates.length; i++) {
      const targetKey = candidates[i]!.targetKey;
      if (activeCooldowns.has(targetKey) || admittedTargetsInBatch.has(targetKey)) {
        suppressedByCooldown++;
      } else {
        admittedTargetsInBatch.add(targetKey);
        afterCooldownIndices.push(i);
      }
    }
  } else {
    afterCooldownIndices = candidates.map((_, idx) => idx);
  }

  let admittedIndices: number[] = [];
  let suppressedByRateLimit = 0;
  let suppressedByDailyLimit = 0;
  let currentDailyCount = 0;

  if (afterCooldownIndices.length > 0) {
    // 3. Sliding-window rate limit check (counts admitted triggers only so suppressed attempts
    //    do not prevent recovery once admitted triggers age out, while still feeding storm breaker).
    const rateSinceIso = new Date(now.getTime() - guardrails.rateLimit.windowSeconds * 1000).toISOString();
    const { rows: [rateRow] } = await db.query<{ count: string }>(
      `SELECT count(*)::text AS count
         FROM ${s}.automation_rule_trigger_events
        WHERE rule_id = $1 AND admitted = true AND triggered_at >= $2::timestamptz AND triggered_at <= $3::timestamptz`,
      [ruleId, rateSinceIso, nowIso],
      tx,
    );
    const existingRateCount = Number(rateRow?.count ?? 0);
    const rateAllowance = Math.max(0, guardrails.rateLimit.maxTriggers - existingRateCount);
    const afterRateIndices = afterCooldownIndices.slice(0, rateAllowance);
    suppressedByRateLimit = afterCooldownIndices.length - afterRateIndices.length;

    // 4. Persisted per-rule daily execution cap (cannot be bypassed by worker/gateway restarts).
    const { rows: [dailyRow] } = await db.query<{ execution_count: number }>(
      `INSERT INTO ${s}.automation_rule_daily_counters (rule_id, utc_day, owner, ontology, execution_count, delivery_count, updated_at)
       VALUES ($1, $2::date, $3, $4, 0, 0, $5::timestamptz)
       ON CONFLICT (rule_id, utc_day) DO UPDATE SET updated_at = excluded.updated_at
       RETURNING execution_count`,
      [ruleId, utcDay, owner, ontology, nowIso],
      tx,
    );
    currentDailyCount = Number(dailyRow?.execution_count ?? 0);
    const dailyAllowance = Math.max(0, guardrails.dailyRunLimit - currentDailyCount);
    admittedIndices = afterRateIndices.slice(0, dailyAllowance);
    suppressedByDailyLimit = afterRateIndices.length - admittedIndices.length;
  }

  // 5. Persist ALL attempted trigger events (admitted = true for admitted, admitted = false for
  //    suppressed) so multi-batch surges suppressed by cooldown/rate/daily limits still accumulate
  //    in the storm-breaker sliding window and accurately trip the breaker.
  const admittedIndexSet = new Set(admittedIndices);
  await db.query(
    `INSERT INTO ${s}.automation_rule_trigger_events (id, rule_id, owner, ontology, target_key, admitted, triggered_at)
     SELECT u.id, $2, $3, $4, u.target_key, u.admitted, $5::timestamptz
       FROM unnest($1::uuid[], $6::text[], $7::boolean[]) AS u(id, target_key, admitted)`,
    [
      candidates.map(() => randomUUID()),
      ruleId,
      owner,
      ontology,
      nowIso,
      candidates.map(c => c.targetKey),
      candidates.map((_, idx) => admittedIndexSet.has(idx)),
    ],
    tx,
  );

  // 6. Atomically update daily execution counter & per-target cooldowns for admitted triggers only.
  if (admittedIndices.length > 0) {
    const admittedTargets = admittedIndices.map(idx => candidates[idx]!.targetKey);

    await db.query(
      `UPDATE ${s}.automation_rule_daily_counters
          SET execution_count = execution_count + $3,
              updated_at = $4::timestamptz
        WHERE rule_id = $1 AND utc_day = $2::date`,
      [ruleId, utcDay, admittedIndices.length, nowIso],
      tx,
    );

    if (guardrails.cooldownSeconds > 0) {
      const cooldownUntilIso = new Date(now.getTime() + guardrails.cooldownSeconds * 1000).toISOString();
      const distinctTargets = [...new Set(admittedTargets)];
      await db.query(
        `INSERT INTO ${s}.automation_rule_cooldowns (rule_id, target_key, owner, last_triggered_at, cooldown_until)
         SELECT $1, t, $2, $3::timestamptz, $4::timestamptz
           FROM unnest($5::text[]) AS t
         ON CONFLICT (rule_id, target_key) DO UPDATE SET
           last_triggered_at = excluded.last_triggered_at,
           cooldown_until = excluded.cooldown_until`,
        [ruleId, owner, nowIso, cooldownUntilIso, distinctTargets],
        tx,
      );
    }
  }

  // Prune stale trigger events beyond 2x max window (only on active trigger writes, never on idle scans).
  const retentionSeconds = Math.max(guardrails.rateLimit.windowSeconds, guardrails.stormBreaker.windowSeconds) * 2;
  const pruneBeforeIso = new Date(now.getTime() - retentionSeconds * 1000).toISOString();
  await db.query(
    `DELETE FROM ${s}.automation_rule_trigger_events
      WHERE rule_id = $1 AND triggered_at < $2::timestamptz`,
    [ruleId, pruneBeforeIso],
    tx,
  );

  return {
    stormTripped: false,
    admittedIndices,
    suppressedByCooldown,
    suppressedByRateLimit,
    suppressedByDailyLimit,
    dailyExecutionCount: currentDailyCount + admittedIndices.length,
  };
}
