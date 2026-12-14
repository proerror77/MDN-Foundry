import { lookup } from 'node:dns/promises';
import { request as httpRequest } from 'node:http';
import { request as httpsRequest } from 'node:https';
import { BlockList, isIP } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import { z } from 'zod';
import { foundryEnv } from '../core/env-compat.js';
import {
  BudgetExceededError,
  Conflict,
  RateLimitedError,
  ServiceUnavailable,
  TimeoutError,
  normalizeRetryAfterSeconds,
} from '../core/identity.js';
import { OutcomeUnknownError } from '../core/errors.js';
export { OutcomeUnknownError };
import { modelEgressRouteSchema, type ModelEgressRoute } from './ai-budget-gate.js';
import { isAllowedPublicIpAddress, isLoopbackIpAddress } from './component-source-egress.js';

export const MDN_BUDGET_LEDGER_CONTRACT_VERSION = 'mdn-budget-ledger-v1';
const DEFAULT_TIMEOUT_MS = 8_000;
const DEFAULT_LEASE_TTL_SECONDS = 300;
const DEFAULT_MAX_RESPONSE_BYTES = 1024 * 1024;
const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

const cloudMetadataIps = (() => {
  const list = new BlockList();
  list.addSubnet('169.254.0.0', 16, 'ipv4');
  list.addSubnet('100.100.100.200', 32, 'ipv4');
  list.addSubnet('fd00:ec2::254', 128, 'ipv6');
  return list;
})();

const cloudMetadataHosts = new Set([
  'metadata',
  'metadata.google.internal',
  'metadata.goog',
  'instance-data',
  'instance-data.ec2.internal',
]);

export const budgetReservationScopeSchema = z.strictObject({
  agent_id: z.string().min(1).max(200).nullable(),
  session_id: z.string().min(1).max(200).nullable(),
  run_id: z.string().min(1).max(200).nullable(),
});
export type BudgetReservationScope = z.output<typeof budgetReservationScopeSchema>;

export const budgetReservationContextSchema = z.strictObject({
  source_service: z.literal('mdn-foundry'),
  ontology_id: z.string().min(1).max(160).nullable(),
  workflow_id: z.string().min(1).max(160).nullable(),
  step_id: z.string().min(1).max(160).nullable(),
  actor_id: z.string().min(1).max(200).nullable(),
  provider: z.string().min(1).max(160),
  model: z.string().min(1).max(160),
  route: modelEgressRouteSchema,
});
export type BudgetReservationContext = z.output<typeof budgetReservationContextSchema>;

export const budgetReservationEstimateSchema = z.strictObject({
  input_tokens: z.number().int().nonnegative(),
  max_output_tokens: z.number().int().nonnegative(),
  estimated_cost_microusd: z.number().int().nonnegative(),
});
export type BudgetReservationEstimate = z.output<typeof budgetReservationEstimateSchema>;

export const budgetReservationRequestSchema = z.strictObject({
  idempotency_key: z.string().min(1).max(256),
  tenant_id: z.uuid().optional(),
  scope: budgetReservationScopeSchema,
  context: budgetReservationContextSchema,
  estimate: budgetReservationEstimateSchema,
  lease_ttl_seconds: z.number().int().min(1).max(86_400),
});
export type BudgetReservationRequest = z.output<typeof budgetReservationRequestSchema>;

export const budgetReservationStatusSchema = z.enum([
  'reserved',
  'dispatching',
  'dispatched',
  'held_unknown',
  'expired_held_unknown',
  'settled',
  'released',
]);
export type BudgetReservationStatus = z.output<typeof budgetReservationStatusSchema>;

export const budgetReservationResponseSchema = z.object({
  reservation_id: z.string().min(1).max(200),
  status: budgetReservationStatusSchema,
  replayed: z.boolean(),
  expires_at: z.string().min(1).optional(),
  reserved: z.object({
    tokens: z.number().nonnegative(),
    cost_microusd: z.number().nonnegative(),
  }).passthrough().optional(),
}).passthrough();
export type BudgetReservationResponse = z.output<typeof budgetReservationResponseSchema>;

export const budgetDispatchResponseSchema = z.object({
  reservation_id: z.string().min(1).max(200),
  status: budgetReservationStatusSchema,
  replayed: z.boolean().optional(),
  dispatched_at: z.string().optional(),
}).passthrough();
export type BudgetDispatchResponse = z.output<typeof budgetDispatchResponseSchema>;

export const budgetReconcileOutcomeSchema = z.enum([
  'succeeded',
  'unsent',
  'failed_unbilled',
  'outcome_unknown',
  'failed',
  'canceled',
]);
export type BudgetReconcileOutcome = z.output<typeof budgetReconcileOutcomeSchema>;

export const terminalBudgetReconcileOutcomeSchema = z.enum([
  'succeeded',
  'unsent',
  'failed_unbilled',
  'failed',
  'canceled',
]);
export type TerminalBudgetReconcileOutcome = z.output<typeof terminalBudgetReconcileOutcomeSchema>;

export const budgetReconcileActualSchema = z.strictObject({
  input_tokens: z.number().int().nonnegative(),
  output_tokens: z.number().int().nonnegative(),
  actual_cost_microusd: z.number().int().nonnegative(),
});
export type BudgetReconcileActual = z.output<typeof budgetReconcileActualSchema>;

export const budgetReconcileRequestSchema = z.strictObject({
  outcome: budgetReconcileOutcomeSchema,
  actual: budgetReconcileActualSchema,
  provider_request_id: z.string().min(1).max(256).nullable(),
  error_code: z.string().min(1).max(160).nullable(),
});
export type BudgetReconcileRequest = z.output<typeof budgetReconcileRequestSchema>;

function isNonNegSafeInt(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return Boolean(value && typeof value === 'object' && !Array.isArray(value));
}

function isExactNonEmptyUnpaddedId(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0 && value.length <= 200 && value === value.trim();
}

function ledgerEntriesEquivalent(a: BudgetLedgerEntryReadback, b: BudgetLedgerEntryReadback): boolean {
  const aRaw = a as Record<string, unknown>;
  const bRaw = b as Record<string, unknown>;
  const aRes = extractConsistentReservedAmounts(aRaw);
  const bRes = extractConsistentReservedAmounts(bRaw);
  if (!aRes.ok || !bRes.ok) return false;
  const aRel = extractConsistentReleasedAmounts(aRaw);
  const bRel = extractConsistentReleasedAmounts(bRaw);
  if (!aRel.ok || !bRel.ok) return false;
  const aHeld = extractConsistentHeldAmounts(aRaw);
  const bHeld = extractConsistentHeldAmounts(bRaw);
  if (!aHeld.ok || !bHeld.ok) return false;
  const aId = aRaw.id;
  const bId = bRaw.id;
  const aCanonicalId = typeof aId === 'string' && aId.length > 0 ? aId : a.ledger_entry_id;
  const bCanonicalId = typeof bId === 'string' && bId.length > 0 ? bId : b.ledger_entry_id;
  return a.ledger_entry_id === b.ledger_entry_id
    && aCanonicalId === bCanonicalId
    && a.reservation_id === b.reservation_id
    && a.tenant_id === b.tenant_id
    && a.outcome === b.outcome
    && a.provider_request_id === b.provider_request_id
    && (a.error_code ?? null) === (b.error_code ?? null)
    && a.settled.input_tokens === b.settled.input_tokens
    && a.settled.output_tokens === b.settled.output_tokens
    && a.settled.actual_cost_microusd === b.settled.actual_cost_microusd
    && aRes.reserved.tokens === bRes.reserved.tokens
    && aRes.reserved.cost_microusd === bRes.reserved.cost_microusd
    && aRel.released.tokens === bRel.released.tokens
    && aRel.released.cost_microusd === bRel.released.cost_microusd
    && aHeld.held.tokens === bHeld.held.tokens
    && aHeld.held.cost_microusd === bHeld.held.cost_microusd;
}

export interface ValidatedSettledBreakdown {
  input_tokens: number;
  output_tokens: number;
  total_tokens: number;
  actual_cost_microusd: number;
}

export interface ConsistentTokenCostAmounts {
  tokens: number | null;
  cost_microusd: number | null;
}

export function extractConsistentReservedAmounts(
  raw: Record<string, unknown>,
): { ok: true; reserved: ConsistentTokenCostAmounts } | { ok: false; message: string } {
  const tokenVals: number[] = [];
  const costVals: number[] = [];

  for (const key of ['reserved_original', 'reserved'] as const) {
    const val = raw[key];
    if (val === undefined || val === null) continue;
    if (!isPlainRecord(val)) {
      return { ok: false, message: `Invalid non-object ${key} representation` };
    }
    if (val.tokens !== undefined && val.tokens !== null) {
      if (!isNonNegSafeInt(val.tokens)) {
        return { ok: false, message: `Invalid ${key}.tokens` };
      }
      tokenVals.push(val.tokens);
    }
    if (val.cost_microusd !== undefined && val.cost_microusd !== null) {
      if (!isNonNegSafeInt(val.cost_microusd)) {
        return { ok: false, message: `Invalid ${key}.cost_microusd` };
      }
      costVals.push(val.cost_microusd);
    }
    if (val.microusd !== undefined && val.microusd !== null) {
      if (!isNonNegSafeInt(val.microusd)) {
        return { ok: false, message: `Invalid ${key}.microusd` };
      }
      costVals.push(val.microusd);
    }
  }

  if (raw.reserved_tokens !== undefined && raw.reserved_tokens !== null) {
    if (!isNonNegSafeInt(raw.reserved_tokens)) {
      return { ok: false, message: 'Invalid reserved_tokens' };
    }
    tokenVals.push(raw.reserved_tokens);
  }
  for (const key of ['reserved_cost_microusd', 'reserved_microusd'] as const) {
    const val = raw[key];
    if (val === undefined || val === null) continue;
    if (!isNonNegSafeInt(val)) {
      return { ok: false, message: `Invalid ${key}` };
    }
    costVals.push(val);
  }

  for (let i = 1; i < tokenVals.length; i += 1) {
    if (tokenVals[i] !== tokenVals[0]) {
      return { ok: false, message: 'Conflicting reserved token representations' };
    }
  }
  for (let i = 1; i < costVals.length; i += 1) {
    if (costVals[i] !== costVals[0]) {
      return { ok: false, message: 'Conflicting reserved cost representations' };
    }
  }

  return {
    ok: true,
    reserved: {
      tokens: tokenVals.length > 0 ? tokenVals[0]! : null,
      cost_microusd: costVals.length > 0 ? costVals[0]! : null,
    },
  };
}

export function extractConsistentReleasedAmounts(
  raw: Record<string, unknown>,
): { ok: true; released: ConsistentTokenCostAmounts } | { ok: false; message: string } {
  const tokenVals: number[] = [];
  const costVals: number[] = [];

  if (raw.released !== undefined && raw.released !== null) {
    if (!isPlainRecord(raw.released)) {
      return { ok: false, message: 'Invalid non-object released representation' };
    }
    if (raw.released.tokens !== undefined && raw.released.tokens !== null) {
      if (!isNonNegSafeInt(raw.released.tokens)) {
        return { ok: false, message: 'Invalid released.tokens' };
      }
      tokenVals.push(raw.released.tokens);
    }
    if (raw.released.cost_microusd !== undefined && raw.released.cost_microusd !== null) {
      if (!isNonNegSafeInt(raw.released.cost_microusd)) {
        return { ok: false, message: 'Invalid released.cost_microusd' };
      }
      costVals.push(raw.released.cost_microusd);
    }
    if (raw.released.microusd !== undefined && raw.released.microusd !== null) {
      if (!isNonNegSafeInt(raw.released.microusd)) {
        return { ok: false, message: 'Invalid released.microusd' };
      }
      costVals.push(raw.released.microusd);
    }
  }
  if (raw.released_tokens !== undefined && raw.released_tokens !== null) {
    if (!isNonNegSafeInt(raw.released_tokens)) {
      return { ok: false, message: 'Invalid released_tokens' };
    }
    tokenVals.push(raw.released_tokens);
  }
  for (const key of ['released_cost_microusd', 'released_microusd'] as const) {
    const val = raw[key];
    if (val === undefined || val === null) continue;
    if (!isNonNegSafeInt(val)) {
      return { ok: false, message: `Invalid ${key}` };
    }
    costVals.push(val);
  }

  for (let i = 1; i < tokenVals.length; i += 1) {
    if (tokenVals[i] !== tokenVals[0]) {
      return { ok: false, message: 'Conflicting released token representations' };
    }
  }
  for (let i = 1; i < costVals.length; i += 1) {
    if (costVals[i] !== costVals[0]) {
      return { ok: false, message: 'Conflicting released cost representations' };
    }
  }

  return {
    ok: true,
    released: {
      tokens: tokenVals.length > 0 ? tokenVals[0]! : null,
      cost_microusd: costVals.length > 0 ? costVals[0]! : null,
    },
  };
}

export function extractConsistentHeldAmounts(
  raw: Record<string, unknown>,
): { ok: true; held: ConsistentTokenCostAmounts } | { ok: false; message: string } {
  const tokenVals: number[] = [];
  const costVals: number[] = [];

  if (raw.held !== undefined && raw.held !== null) {
    if (!isPlainRecord(raw.held)) {
      return { ok: false, message: 'Invalid non-object held representation' };
    }
    if (raw.held.tokens !== undefined && raw.held.tokens !== null) {
      if (!isNonNegSafeInt(raw.held.tokens)) {
        return { ok: false, message: 'Invalid held.tokens' };
      }
      tokenVals.push(raw.held.tokens);
    }
    if (raw.held.cost_microusd !== undefined && raw.held.cost_microusd !== null) {
      if (!isNonNegSafeInt(raw.held.cost_microusd)) {
        return { ok: false, message: 'Invalid held.cost_microusd' };
      }
      costVals.push(raw.held.cost_microusd);
    }
    if (raw.held.microusd !== undefined && raw.held.microusd !== null) {
      if (!isNonNegSafeInt(raw.held.microusd)) {
        return { ok: false, message: 'Invalid held.microusd' };
      }
      costVals.push(raw.held.microusd);
    }
  }
  if (raw.reserved_held !== undefined && raw.reserved_held !== null) {
    if (typeof raw.reserved_held === 'number') {
      if (!isNonNegSafeInt(raw.reserved_held)) {
        return { ok: false, message: 'Invalid reserved_held' };
      }
      costVals.push(raw.reserved_held);
    } else if (isPlainRecord(raw.reserved_held)) {
      if (raw.reserved_held.tokens !== undefined && raw.reserved_held.tokens !== null) {
        if (!isNonNegSafeInt(raw.reserved_held.tokens)) {
          return { ok: false, message: 'Invalid reserved_held.tokens' };
        }
        tokenVals.push(raw.reserved_held.tokens);
      }
      for (const key of ['cost_microusd', 'microusd'] as const) {
        const val = raw.reserved_held[key];
        if (val === undefined || val === null) continue;
        if (!isNonNegSafeInt(val)) {
          return { ok: false, message: `Invalid reserved_held.${key}` };
        }
        costVals.push(val);
      }
    } else {
      return { ok: false, message: 'Invalid reserved_held type' };
    }
  }
  if (raw.held_tokens !== undefined && raw.held_tokens !== null) {
    if (!isNonNegSafeInt(raw.held_tokens)) {
      return { ok: false, message: 'Invalid held_tokens' };
    }
    tokenVals.push(raw.held_tokens);
  }
  for (const key of ['held_cost_microusd', 'held_microusd'] as const) {
    const val = raw[key];
    if (val === undefined || val === null) continue;
    if (!isNonNegSafeInt(val)) {
      return { ok: false, message: `Invalid ${key}` };
    }
    costVals.push(val);
  }

  for (let i = 1; i < tokenVals.length; i += 1) {
    if (tokenVals[i] !== tokenVals[0]) {
      return { ok: false, message: 'Conflicting held token representations' };
    }
  }
  for (let i = 1; i < costVals.length; i += 1) {
    if (costVals[i] !== costVals[0]) {
      return { ok: false, message: 'Conflicting held cost representations' };
    }
  }

  return {
    ok: true,
    held: {
      tokens: tokenVals.length > 0 ? tokenVals[0]! : null,
      cost_microusd: costVals.length > 0 ? costVals[0]! : null,
    },
  };
}

export function validateTerminalAccountingFields(
  raw: Record<string, unknown>,
  settled: ValidatedSettledBreakdown,
  expectedReserved?: ConsistentTokenCostAmounts,
): string | null {
  const reservedCheck = extractConsistentReservedAmounts(raw);
  if (!reservedCheck.ok) {
    return reservedCheck.message;
  }
  if (expectedReserved) {
    if (
      expectedReserved.tokens !== null
      && reservedCheck.reserved.tokens !== null
      && reservedCheck.reserved.tokens !== expectedReserved.tokens
    ) {
      return `Wire reserved.tokens (${reservedCheck.reserved.tokens}) disagrees with persisted reserved_tokens (${expectedReserved.tokens})`;
    }
    if (
      expectedReserved.cost_microusd !== null
      && reservedCheck.reserved.cost_microusd !== null
      && reservedCheck.reserved.cost_microusd !== expectedReserved.cost_microusd
    ) {
      return `Wire reserved.cost_microusd (${reservedCheck.reserved.cost_microusd}) disagrees with persisted reserved_cost_microusd (${expectedReserved.cost_microusd})`;
    }
  }

  if (raw.held !== undefined && raw.held !== null) {
    if (!isPlainRecord(raw.held)) {
      return 'Terminal response contains invalid non-object held field';
    }
    for (const [k, v] of Object.entries(raw.held)) {
      if (v !== 0) {
        return `Terminal response cannot carry non-zero held.${k} (${String(v)})`;
      }
    }
  }
  if (raw.reserved_held !== undefined && raw.reserved_held !== null) {
    if (typeof raw.reserved_held === 'number') {
      if (raw.reserved_held !== 0) {
        return `Terminal response cannot carry non-zero reserved_held (${raw.reserved_held})`;
      }
    } else if (isPlainRecord(raw.reserved_held)) {
      for (const [k, v] of Object.entries(raw.reserved_held)) {
        if (v !== 0) {
          return `Terminal response cannot carry non-zero reserved_held.${k} (${String(v)})`;
        }
      }
    } else {
      return 'Terminal response contains invalid reserved_held field';
    }
  }
  for (const key of ['held_tokens', 'held_cost_microusd', 'held_microusd'] as const) {
    const val = raw[key];
    if (val !== undefined && val !== null && val !== 0) {
      return `Terminal response cannot carry non-zero ${key} (${String(val)})`;
    }
  }

  const releasedCheck = extractConsistentReleasedAmounts(raw);
  if (!releasedCheck.ok) {
    return releasedCheck.message;
  }
  const effectiveReservedTokens = expectedReserved?.tokens ?? reservedCheck.reserved.tokens;
  const effectiveReservedCost = expectedReserved?.cost_microusd ?? reservedCheck.reserved.cost_microusd;
  if (effectiveReservedTokens !== null && releasedCheck.released.tokens !== null) {
    const expectedReleasedTokens = Math.max(0, effectiveReservedTokens - settled.total_tokens);
    if (releasedCheck.released.tokens !== expectedReleasedTokens) {
      return `Terminal response released.tokens (${releasedCheck.released.tokens}) does not match expected max(0, ${effectiveReservedTokens} - ${settled.total_tokens}) = ${expectedReleasedTokens}`;
    }
  }
  if (effectiveReservedCost !== null && releasedCheck.released.cost_microusd !== null) {
    const expectedReleasedCost = Math.max(0, effectiveReservedCost - settled.actual_cost_microusd);
    if (releasedCheck.released.cost_microusd !== expectedReleasedCost) {
      return `Terminal response released.cost_microusd (${releasedCheck.released.cost_microusd}) does not match expected max(0, ${effectiveReservedCost} - ${settled.actual_cost_microusd}) = ${expectedReleasedCost}`;
    }
  }
  return null;
}

function extractStrictSettledBreakdown(raw: unknown): ValidatedSettledBreakdown | null {
  if (!isPlainRecord(raw)) return null;
  if (
    !isNonNegSafeInt(raw.input_tokens)
    || !isNonNegSafeInt(raw.output_tokens)
    || !isNonNegSafeInt(raw.actual_cost_microusd)
  ) {
    return null;
  }
  const total = raw.input_tokens + raw.output_tokens;
  if (raw.total_tokens !== undefined && (!isNonNegSafeInt(raw.total_tokens) || raw.total_tokens !== total)) {
    return null;
  }
  if (raw.tokens !== undefined && (!isNonNegSafeInt(raw.tokens) || raw.tokens !== total)) {
    return null;
  }
  if (raw.settled_tokens !== undefined && (!isNonNegSafeInt(raw.settled_tokens) || raw.settled_tokens !== total)) {
    return null;
  }
  if (raw.cost_microusd !== undefined && (!isNonNegSafeInt(raw.cost_microusd) || raw.cost_microusd !== raw.actual_cost_microusd)) {
    return null;
  }
  if (raw.microusd !== undefined && (!isNonNegSafeInt(raw.microusd) || raw.microusd !== raw.actual_cost_microusd)) {
    return null;
  }
  if (raw.settled_microusd !== undefined && (!isNonNegSafeInt(raw.settled_microusd) || raw.settled_microusd !== raw.actual_cost_microusd)) {
    return null;
  }
  return {
    input_tokens: raw.input_tokens,
    output_tokens: raw.output_tokens,
    total_tokens: total,
    actual_cost_microusd: raw.actual_cost_microusd,
  };
}

function extractStrictFlatSettledBreakdown(raw: Record<string, unknown>): ValidatedSettledBreakdown | null {
  if (
    !isNonNegSafeInt(raw.actual_input_tokens)
    || !isNonNegSafeInt(raw.actual_output_tokens)
    || !isNonNegSafeInt(raw.actual_cost_microusd)
  ) {
    return null;
  }
  const total = raw.actual_input_tokens + raw.actual_output_tokens;
  if (raw.actual_total_tokens !== undefined && raw.actual_total_tokens !== null) {
    if (!isNonNegSafeInt(raw.actual_total_tokens) || raw.actual_total_tokens !== total) {
      return null;
    }
  }
  return {
    input_tokens: raw.actual_input_tokens,
    output_tokens: raw.actual_output_tokens,
    total_tokens: total,
    actual_cost_microusd: raw.actual_cost_microusd,
  };
}

function extractConsistentOutcome(
  raw: Record<string, unknown>,
  options: { requireTerminal: boolean },
): { ok: true; outcome: BudgetReconcileOutcome | null } | { ok: false; message: string } {
  if (raw.settlement !== undefined && raw.settlement !== null && !isPlainRecord(raw.settlement)) {
    return { ok: false, message: 'Invalid non-object settlement property' };
  }
  const sources: Array<{ name: string; value: unknown; present: boolean }> = [
    { name: 'outcome', value: raw.outcome, present: Object.prototype.hasOwnProperty.call(raw, 'outcome') && raw.outcome !== undefined },
    { name: 'settled_outcome', value: raw.settled_outcome, present: Object.prototype.hasOwnProperty.call(raw, 'settled_outcome') && raw.settled_outcome !== undefined },
    { name: 'settlement_outcome', value: raw.settlement_outcome, present: Object.prototype.hasOwnProperty.call(raw, 'settlement_outcome') && raw.settlement_outcome !== undefined },
    ...(isPlainRecord(raw.settlement)
      ? [{
          name: 'settlement.outcome',
          value: raw.settlement.outcome,
          present: Object.prototype.hasOwnProperty.call(raw.settlement, 'outcome') && raw.settlement.outcome !== undefined,
        }]
      : []),
  ];

  let chosen: BudgetReconcileOutcome | null = null;
  let sawExplicitNull = false;
  for (const src of sources) {
    if (!src.present) continue;
    if (src.value === null) {
      sawExplicitNull = true;
      continue;
    }
    const parsed = budgetReconcileOutcomeSchema.safeParse(src.value);
    if (!parsed.success) {
      return { ok: false, message: `Invalid outcome value in ${src.name}: '${String(src.value)}'` };
    }
    if (chosen !== null && chosen !== parsed.data) {
      return { ok: false, message: `Conflicting outcomes across representations (${chosen} vs ${src.name}=${parsed.data})` };
    }
    chosen = parsed.data;
  }

  if (options.requireTerminal) {
    if (sawExplicitNull) {
      return { ok: false, message: 'Terminal record contains null outcome alongside terminal status' };
    }
    if (!chosen || chosen === 'outcome_unknown') {
      return { ok: false, message: 'Terminal record missing valid terminal outcome' };
    }
  }
  return { ok: true, outcome: chosen };
}

function extractConsistentTerminalSettledUsage(
  raw: Record<string, unknown>,
): { ok: true; breakdown: ValidatedSettledBreakdown } | { ok: false; message: string } {
  const breakdowns: Array<{ source: string; value: ValidatedSettledBreakdown }> = [];

  if (raw.settled !== undefined) {
    const parsed = extractStrictSettledBreakdown(raw.settled);
    if (!parsed) {
      return { ok: false, message: 'Invalid or incomplete settled usage breakdown' };
    }
    breakdowns.push({ source: 'settled', value: parsed });
  }

  let scalarActualSettled: number | null = null;
  if (raw.actual_settled !== undefined) {
    if (isPlainRecord(raw.actual_settled)) {
      const parsed = extractStrictSettledBreakdown(raw.actual_settled);
      if (!parsed) {
        return { ok: false, message: 'Invalid or incomplete nested actual_settled usage breakdown' };
      }
      breakdowns.push({ source: 'actual_settled', value: parsed });
    } else if (typeof raw.actual_settled === 'number') {
      if (!isNonNegSafeInt(raw.actual_settled)) {
        return { ok: false, message: 'Invalid numeric actual_settled' };
      }
      scalarActualSettled = raw.actual_settled;
    } else {
      return { ok: false, message: 'Invalid actual_settled type' };
    }
  }

  if (raw.settlement !== undefined && raw.settlement !== null) {
    if (!isPlainRecord(raw.settlement)) {
      return { ok: false, message: 'Invalid non-object settlement property' };
    }
    if (raw.settlement.settled !== undefined) {
      const parsed = extractStrictSettledBreakdown(raw.settlement.settled);
      if (!parsed) {
        return { ok: false, message: 'Invalid or incomplete settlement.settled usage breakdown' };
      }
      breakdowns.push({ source: 'settlement.settled', value: parsed });
    }
    if (
      raw.settlement.input_tokens !== undefined
      || raw.settlement.output_tokens !== undefined
      || raw.settlement.actual_cost_microusd !== undefined
    ) {
      const parsed = extractStrictSettledBreakdown(raw.settlement);
      if (!parsed) {
        return { ok: false, message: 'Invalid or incomplete settlement usage fields' };
      }
      breakdowns.push({ source: 'settlement', value: parsed });
    }
  }

  const hasFlatActual =
    raw.actual_input_tokens !== undefined
    || raw.actual_output_tokens !== undefined
    || raw.actual_cost_microusd !== undefined;
  if (hasFlatActual) {
    const flat = extractStrictFlatSettledBreakdown(raw);
    if (!flat) {
      return { ok: false, message: 'Invalid or incomplete flat actual_* usage fields' };
    }
    breakdowns.push({ source: 'flat_actual', value: flat });
  }

  if (breakdowns.length === 0) {
    return { ok: false, message: 'Terminal record missing complete settled usage breakdown' };
  }

  const canonical = breakdowns[0]!.value;
  for (let i = 1; i < breakdowns.length; i += 1) {
    const other = breakdowns[i]!.value;
    if (
      other.input_tokens !== canonical.input_tokens
      || other.output_tokens !== canonical.output_tokens
      || other.total_tokens !== canonical.total_tokens
      || other.actual_cost_microusd !== canonical.actual_cost_microusd
    ) {
      return {
        ok: false,
        message: `Conflicting settled usage between ${breakdowns[0]!.source} and ${breakdowns[i]!.source}`,
      };
    }
  }

  if (scalarActualSettled !== null && scalarActualSettled !== canonical.actual_cost_microusd) {
    return { ok: false, message: 'Numeric actual_settled disagrees with actual_cost_microusd' };
  }
  if (raw.actual_total_tokens !== undefined) {
    if (!isNonNegSafeInt(raw.actual_total_tokens) || raw.actual_total_tokens !== canonical.total_tokens) {
      return { ok: false, message: 'actual_total_tokens disagrees with settled total_tokens' };
    }
  }
  if (raw.settled_tokens !== undefined) {
    if (!isNonNegSafeInt(raw.settled_tokens) || raw.settled_tokens !== canonical.total_tokens) {
      return { ok: false, message: 'settled_tokens disagrees with settled total_tokens' };
    }
  }
  for (const key of ['settled_microusd', 'settled_cost_microusd'] as const) {
    const val = raw[key];
    if (val !== undefined) {
      if (!isNonNegSafeInt(val) || val !== canonical.actual_cost_microusd) {
        return { ok: false, message: `${key} disagrees with actual_cost_microusd` };
      }
    }
  }

  return { ok: true, breakdown: canonical };
}

function validateTerminalStatusOutcomeUsage(
  status: 'settled' | 'released' | null,
  outcome: TerminalBudgetReconcileOutcome,
  breakdown: ValidatedSettledBreakdown,
): string | null {
  const isUnbilled = outcome === 'unsent' || outcome === 'failed_unbilled';
  if (status === 'released') {
    if (!isUnbilled) {
      return `Status 'released' is incompatible with billable outcome '${outcome}'`;
    }
    if (breakdown.input_tokens !== 0 || breakdown.output_tokens !== 0 || breakdown.actual_cost_microusd !== 0) {
      return `Status 'released' requires explicit zero settled usage`;
    }
  }
  if (isUnbilled) {
    // Note: approved MDN-Agents PR #131 (store_budget_ledger.rs:2835) persists `status='settled'`
    // for all 5 terminal outcomes including `unsent`/`failed_unbilled` (with 0/0/0 usage),
    // which Foundry normalizes to `status='released'` in PG.
    if (breakdown.input_tokens !== 0 || breakdown.output_tokens !== 0 || breakdown.actual_cost_microusd !== 0) {
      return `Unbilled terminal outcome '${outcome}' must report explicit zero settled usage`;
    }
  } else if (
    (outcome === 'failed' || outcome === 'canceled')
    && breakdown.total_tokens === 0
    && breakdown.actual_cost_microusd === 0
  ) {
    return `Billable terminal outcome '${outcome}' cannot report zero tokens and zero actual_cost_microusd`;
  }
  return null;
}

function validateNonTerminalHoldFields(
  raw: Record<string, unknown>,
  status: BudgetReservationStatus,
  options: { allowZeroSettledObject: boolean },
): string | null {
  if (raw.ledger_entry_id !== undefined && raw.ledger_entry_id !== null) {
    return `Non-terminal status (${status}) cannot carry non-null ledger_entry_id`;
  }
  if (raw.settled_at !== undefined && raw.settled_at !== null) {
    return `Non-terminal status (${status}) cannot carry non-null settled_at`;
  }
  if (raw.settlement !== undefined && raw.settlement !== null) {
    return `Non-terminal status (${status}) cannot carry non-null settlement evidence`;
  }
  for (const key of ['settlement_id', 'settlement_proof', 'settled_by', 'actual'] as const) {
    const val = raw[key];
    if (val !== undefined && val !== null) {
      return `Non-terminal status (${status}) cannot carry non-null ${key}`;
    }
  }
  const outcomeCheck = extractConsistentOutcome(raw, { requireTerminal: false });
  if (!outcomeCheck.ok) {
    return outcomeCheck.message;
  }
  const allowOutcomeUnknown = status === 'held_unknown' || status === 'expired_held_unknown';
  if (outcomeCheck.outcome !== null) {
    if (!allowOutcomeUnknown || outcomeCheck.outcome !== 'outcome_unknown') {
      return `Non-terminal status (${status}) cannot carry contradictory outcome '${outcomeCheck.outcome}'`;
    }
  }
  for (const key of [
    'actual_input_tokens',
    'actual_output_tokens',
    'actual_total_tokens',
    'actual_cost_microusd',
    'settled_tokens',
    'settled_microusd',
    'settled_cost_microusd',
  ] as const) {
    const val = raw[key];
    if (val !== undefined && val !== null) {
      return `Non-terminal status (${status}) cannot carry non-null ${key}`;
    }
  }
  if (raw.settled !== undefined && raw.settled !== null) {
    if (!options.allowZeroSettledObject || !isPlainRecord(raw.settled)) {
      return `Non-terminal status (${status}) cannot carry non-null settled object`;
    }
    for (const [k, v] of Object.entries(raw.settled)) {
      if (v !== 0) {
        return `Non-terminal status (${status}) cannot carry non-zero settled.${k}`;
      }
    }
  }
  if (raw.actual_settled !== undefined && raw.actual_settled !== null && raw.actual_settled !== 0) {
    return `Non-terminal status (${status}) cannot carry non-zero or structured actual_settled`;
  }
  if (raw.released !== undefined && raw.released !== null) {
    if (!isPlainRecord(raw.released) || Object.values(raw.released).some(v => v !== 0)) {
      return `Non-terminal status (${status}) cannot carry non-zero released amounts`;
    }
  }
  for (const key of ['released_tokens', 'released_cost_microusd', 'released_microusd'] as const) {
    const val = raw[key];
    if (val !== undefined && val !== null && val !== 0) {
      return `Non-terminal status (${status}) cannot carry non-zero ${key}`;
    }
  }
  return null;
}

export const budgetReconcileResponseSchema = z.object({
  ledger_entry_id: z.string().min(1).max(200).nullable().optional(),
  reservation_id: z.string().min(1).max(200),
  status: z.enum(['settled', 'released', 'held_unknown', 'expired_held_unknown']),
  outcome: budgetReconcileOutcomeSchema,
  replayed: z.boolean().optional().default(false),
  settled: z.record(z.string(), z.unknown()).optional(),
  released: z.record(z.string(), z.unknown()).optional(),
  held: z.record(z.string(), z.unknown()).optional(),
  reserved_held: z.number().nonnegative().optional(),
  actual_settled: z.union([z.number().nonnegative(), z.record(z.string(), z.unknown())]).optional(),
}).passthrough().superRefine((val, ctx) => {
  const raw = val as Record<string, unknown>;
  const reservedCheck = extractConsistentReservedAmounts(raw);
  if (!reservedCheck.ok) {
    ctx.addIssue({ code: 'custom', path: ['reserved'], message: reservedCheck.message });
    return;
  }
  if (val.status === 'held_unknown' || val.status === 'expired_held_unknown' || val.outcome === 'outcome_unknown') {
    if ((val.status !== 'held_unknown' && val.status !== 'expired_held_unknown') || val.outcome !== 'outcome_unknown') {
      ctx.addIssue({
        code: 'custom',
        path: ['status'],
        message: `Non-terminal reconciliation must pair held_unknown/expired_held_unknown with outcome_unknown, got status='${val.status}' outcome='${val.outcome}'`,
      });
      return;
    }
    const holdErr = validateNonTerminalHoldFields(raw, val.status, { allowZeroSettledObject: true });
    if (holdErr) {
      ctx.addIssue({ code: 'custom', path: ['ledger_entry_id'], message: holdErr });
    }
    return;
  }

  const outcomeCheck = extractConsistentOutcome(raw, { requireTerminal: true });
  if (!outcomeCheck.ok || !outcomeCheck.outcome || outcomeCheck.outcome === 'outcome_unknown') {
    ctx.addIssue({
      code: 'custom',
      path: ['outcome'],
      message: outcomeCheck.ok ? 'Terminal budget reconciliation missing valid terminal outcome' : outcomeCheck.message,
    });
    return;
  }
  const terminalOutcome = outcomeCheck.outcome;

  if (typeof val.ledger_entry_id !== 'string' || val.ledger_entry_id.trim().length === 0) {
    ctx.addIssue({
      code: 'custom',
      path: ['ledger_entry_id'],
      message: `Terminal budget reconciliation (${terminalOutcome}) must return a non-empty ledger_entry_id`,
    });
  }

  const usageCheck = extractConsistentTerminalSettledUsage(raw);
  if (!usageCheck.ok) {
    ctx.addIssue({
      code: 'custom',
      path: ['settled'],
      message: usageCheck.message,
    });
    return;
  }
  const settled = usageCheck.breakdown;
  if (val.settled === undefined) {
    ctx.addIssue({
      code: 'custom',
      path: ['settled'],
      message: `Terminal budget reconciliation (${terminalOutcome}) must include explicit settled usage breakdown`,
    });
    return;
  }

  const compatErr = validateTerminalStatusOutcomeUsage(val.status, terminalOutcome, settled);
  if (compatErr) {
    ctx.addIssue({
      code: 'custom',
      path: ['status'],
      message: compatErr,
    });
    return;
  }

  const accountingErr = validateTerminalAccountingFields(raw, settled);
  if (accountingErr) {
    ctx.addIssue({
      code: 'custom',
      path: ['released'],
      message: accountingErr,
    });
  }

  if (Object.prototype.hasOwnProperty.call(raw, 'provider_request_id') && raw.provider_request_id !== undefined) {
    if (
      raw.provider_request_id !== null
      && (
        typeof raw.provider_request_id !== 'string'
        || raw.provider_request_id.length === 0
        || raw.provider_request_id.trim().length === 0
        || raw.provider_request_id !== raw.provider_request_id.trim()
        || raw.provider_request_id.length > 256
      )
    ) {
      ctx.addIssue({
        code: 'custom',
        path: ['provider_request_id'],
        message: 'Terminal budget reconciliation returned invalid provider_request_id',
      });
    }
  }
});
export type BudgetReconcileResponse = z.output<typeof budgetReconcileResponseSchema>;

export const budgetLedgerEntryReadbackSchema = z.object({
  ledger_entry_id: z.string().min(1).max(200),
  reservation_id: z.string().min(1).max(200).nullable().optional(),
  tenant_id: z.string().min(1).max(200).optional(),
  outcome: terminalBudgetReconcileOutcomeSchema,
  settled: z.object({
    input_tokens: z.number().int().nonnegative(),
    output_tokens: z.number().int().nonnegative(),
    total_tokens: z.number().int().nonnegative().optional(),
    actual_cost_microusd: z.number().int().nonnegative(),
  }).passthrough(),
  reserved: z.object({
    tokens: z.number().int().nonnegative(),
    cost_microusd: z.number().int().nonnegative(),
  }).passthrough().optional(),
  provider_request_id: z.union([z.string().trim().min(1).max(256), z.null()]),
  error_code: z.string().min(1).max(160).nullable().optional(),
}).passthrough().superRefine((val, ctx) => {
  const settled = extractStrictSettledBreakdown(val.settled);
  if (!settled) {
    ctx.addIssue({
      code: 'custom',
      path: ['settled'],
      message: 'Ledger entry must contain valid non-negative integer settled usage',
    });
    return;
  }
  if (val.outcome === 'unsent' || val.outcome === 'failed_unbilled') {
    if (settled.input_tokens !== 0 || settled.output_tokens !== 0 || settled.actual_cost_microusd !== 0) {
      ctx.addIssue({
        code: 'custom',
        path: ['settled'],
        message: `Unbilled ledger entry (${val.outcome}) must have explicit zero settled usage`,
      });
    }
  } else if (
    (val.outcome === 'failed' || val.outcome === 'canceled')
    && settled.total_tokens === 0
    && settled.actual_cost_microusd === 0
  ) {
    ctx.addIssue({
      code: 'custom',
      path: ['settled'],
      message: `Billable ledger entry (${val.outcome}) cannot have zero tokens and zero actual_cost_microusd`,
    });
  }
});
export type BudgetLedgerEntryReadback = z.output<typeof budgetLedgerEntryReadbackSchema>;

export type BudgetLedgerEntryLookupResult =
  | { status: 'found'; entry: BudgetLedgerEntryReadback }
  | { status: 'not_found' }
  | { status: 'lookup_failed'; errorCode: string; statusCode?: number; message: string };

export interface BudgetReservationAuthoritativeReadback {
  reservation_id: string;
  idempotency_key?: string;
  tenant_id?: string;
  status: BudgetReservationStatus;
  provider_request_id: string | null;
  provider_request_id_bound: boolean;
  settled_outcome: TerminalBudgetReconcileOutcome | null;
  ledger_entry_id: string | null;
  actual_input_tokens: number | null;
  actual_output_tokens: number | null;
  actual_cost_microusd: number | null;
  error_code: string | null;
  reserved_tokens: number | null;
  reserved_cost_microusd: number | null;
  released_tokens?: number | null;
  released_cost_microusd?: number | null;
}

export type BudgetReservationLookupResult =
  | { status: 'found'; reservation: BudgetReservationAuthoritativeReadback }
  | { status: 'not_found' }
  | { status: 'lookup_failed'; errorCode: string; statusCode?: number; message: string };

export const budgetReservationReadbackSchema = z.object({
  reservation_id: z.string().min(1).max(200),
  idempotency_key: z.string().min(1).max(256).optional(),
  status: budgetReservationStatusSchema,
  expires_at: z.string().optional(),
  reserved_held: z.number().nonnegative().optional(),
  actual_settled: z.number().nonnegative().optional(),
  ledger_entry_id: z.string().min(1).max(200).nullable().optional(),
}).passthrough();
export type BudgetReservationReadback = z.output<typeof budgetReservationReadbackSchema>;

function parseStrictLedgerEntryReadback(raw: unknown): BudgetLedgerEntryReadback | null {
  if (!isPlainRecord(raw)) return null;
  if (!Object.prototype.hasOwnProperty.call(raw, 'provider_request_id')) return null;
  if (raw.id !== undefined && raw.id !== null) {
    if (typeof raw.id !== 'string' || !raw.id.trim() || raw.id !== raw.ledger_entry_id) {
      return null;
    }
  }
  let normalizedProviderRequestId: string | null;
  if (raw.provider_request_id === null) {
    normalizedProviderRequestId = null;
  } else if (typeof raw.provider_request_id === 'string') {
    const trimmed = raw.provider_request_id.trim();
    if (!trimmed || trimmed.length > 256) return null;
    normalizedProviderRequestId = trimmed;
  } else {
    return null;
  }
  const outcomeCheck = extractConsistentOutcome(raw, { requireTerminal: true });
  if (!outcomeCheck.ok || !outcomeCheck.outcome || outcomeCheck.outcome === 'outcome_unknown') {
    return null;
  }
  const usageCheck = extractConsistentTerminalSettledUsage(raw);
  if (!usageCheck.ok) {
    return null;
  }
  const reservedCheck = extractConsistentReservedAmounts(raw);
  if (!reservedCheck.ok) {
    return null;
  }
  let explicitStatus: 'settled' | 'released' | null = null;
  if (raw.status !== undefined && raw.status !== null) {
    if (raw.status !== 'settled' && raw.status !== 'released') {
      return null;
    }
    explicitStatus = raw.status;
  }
  if (validateTerminalStatusOutcomeUsage(explicitStatus, outcomeCheck.outcome, usageCheck.breakdown)) {
    return null;
  }
  if (validateTerminalAccountingFields(raw, usageCheck.breakdown)) {
    return null;
  }
  const candidate: Record<string, unknown> = {
    ...raw,
    outcome: outcomeCheck.outcome,
    provider_request_id: normalizedProviderRequestId,
    settled: usageCheck.breakdown,
  };
  if (
    candidate.reserved === undefined
    && reservedCheck.reserved.tokens !== null
    && reservedCheck.reserved.cost_microusd !== null
  ) {
    candidate.reserved = {
      tokens: reservedCheck.reserved.tokens,
      cost_microusd: reservedCheck.reserved.cost_microusd,
    };
  }
  const checked = budgetLedgerEntryReadbackSchema.safeParse(candidate);
  return checked.success ? checked.data : null;
}

function parseAuthoritativeReservationReadback(
  raw: unknown,
  expectedReservationId: string,
  expectedTenantId?: string,
): { ok: true; reservation: BudgetReservationAuthoritativeReadback } | { ok: false; errorCode: string; message: string } {
  if (!isPlainRecord(raw)) {
    return {
      ok: false,
      errorCode: 'reservation_lookup_malformed_response',
      message: 'Authoritative reservation lookup returned non-object payload',
    };
  }
  if (
    !Object.prototype.hasOwnProperty.call(raw, 'reservation_id')
    || typeof raw.reservation_id !== 'string'
    || raw.reservation_id !== expectedReservationId
  ) {
    return {
      ok: false,
      errorCode: 'reservation_lookup_malformed_response',
      message: 'Authoritative reservation lookup reservation_id missing, padded, or mismatched',
    };
  }
  const reservationId = raw.reservation_id;
  let tenantId: string | undefined;
  if (expectedTenantId !== undefined) {
    if (
      !Object.prototype.hasOwnProperty.call(raw, 'tenant_id')
      || typeof raw.tenant_id !== 'string'
      || raw.tenant_id.length === 0
    ) {
      return {
        ok: false,
        errorCode: 'reservation_lookup_malformed_response',
        message: 'Authoritative reservation lookup missing exact string tenant_id',
      };
    }
    if (raw.tenant_id !== expectedTenantId) {
      return {
        ok: false,
        errorCode: 'reservation_lookup_tenant_mismatch',
        message: 'Authoritative reservation lookup returned padded or mismatched tenant_id',
      };
    }
    tenantId = raw.tenant_id;
  } else if (Object.prototype.hasOwnProperty.call(raw, 'tenant_id') && raw.tenant_id !== undefined) {
    if (!isExactNonEmptyUnpaddedId(raw.tenant_id)) {
      return {
        ok: false,
        errorCode: 'reservation_lookup_malformed_response',
        message: 'Authoritative reservation lookup returned invalid or padded tenant_id',
      };
    }
    tenantId = raw.tenant_id;
  }

  const statusParsed = budgetReservationStatusSchema.safeParse(raw.status);
  if (!statusParsed.success) {
    return {
      ok: false,
      errorCode: 'reservation_lookup_malformed_response',
      message: 'Authoritative reservation lookup returned invalid reservation status',
    };
  }
  const status = statusParsed.data;

  if (
    !Object.prototype.hasOwnProperty.call(raw, 'provider_request_id_bound')
    || typeof raw.provider_request_id_bound !== 'boolean'
  ) {
    return {
      ok: false,
      errorCode: 'reservation_lookup_malformed_response',
      message: 'Authoritative reservation lookup missing explicit boolean provider_request_id_bound',
    };
  }
  const providerRequestIdBound = raw.provider_request_id_bound;

  if (!Object.prototype.hasOwnProperty.call(raw, 'provider_request_id')) {
    return {
      ok: false,
      errorCode: 'reservation_lookup_malformed_response',
      message: 'Authoritative reservation lookup missing explicit provider_request_id property',
    };
  }
  let providerRequestId: string | null;
  if (raw.provider_request_id === null) {
    providerRequestId = null;
  } else if (typeof raw.provider_request_id === 'string') {
    const trimmed = raw.provider_request_id.trim();
    if (!trimmed || trimmed.length > 256) {
      return {
        ok: false,
        errorCode: 'reservation_lookup_malformed_response',
        message: 'Authoritative reservation lookup returned empty or oversized provider_request_id',
      };
    }
    providerRequestId = trimmed;
  } else {
    return {
      ok: false,
      errorCode: 'reservation_lookup_malformed_response',
      message: 'Authoritative reservation lookup missing explicit provider_request_id (string | null)',
    };
  }

  if (providerRequestId !== null && !providerRequestIdBound) {
    return {
      ok: false,
      errorCode: 'reservation_lookup_corrupt_record',
      message: 'Authoritative reservation lookup returned non-null provider_request_id with provider_request_id_bound=false',
    };
  }

  let errorCode: string | null = null;
  if (raw.error_code !== undefined && raw.error_code !== null) {
    if (typeof raw.error_code !== 'string') {
      return {
        ok: false,
        errorCode: 'reservation_lookup_malformed_response',
        message: 'Authoritative reservation lookup returned non-string error_code',
      };
    }
    const trimmed = raw.error_code.trim();
    errorCode = trimmed ? trimmed.slice(0, 160) : null;
  }

  const reservedCheck = extractConsistentReservedAmounts(raw);
  if (!reservedCheck.ok) {
    return {
      ok: false,
      errorCode: 'reservation_lookup_corrupt_record',
      message: reservedCheck.message,
    };
  }
  const reservedTokens = reservedCheck.reserved.tokens;
  const reservedCostMicrousd = reservedCheck.reserved.cost_microusd;

  const idempotencyKey = typeof raw.idempotency_key === 'string' && raw.idempotency_key.trim().length > 0
    ? raw.idempotency_key.trim()
    : undefined;

  if (status === 'settled' || status === 'released') {
    if (!providerRequestIdBound) {
      return {
        ok: false,
        errorCode: 'reservation_lookup_corrupt_record',
        message: 'Terminal reservation readback must have provider_request_id_bound=true',
      };
    }
    const outcomeCheck = extractConsistentOutcome(raw, { requireTerminal: true });
    if (!outcomeCheck.ok || !outcomeCheck.outcome || outcomeCheck.outcome === 'outcome_unknown') {
      const isConflict = !outcomeCheck.ok && outcomeCheck.message.startsWith('Conflicting outcomes');
      return {
        ok: false,
        errorCode: isConflict ? 'reservation_lookup_corrupt_record' : 'reservation_lookup_incomplete_terminal_facts',
        message: outcomeCheck.ok ? 'Terminal reservation readback missing valid settled_outcome' : outcomeCheck.message,
      };
    }
    const settledOutcome = outcomeCheck.outcome;
    const ledgerEntryId = typeof raw.ledger_entry_id === 'string' && raw.ledger_entry_id.trim().length > 0
      ? raw.ledger_entry_id.trim()
      : null;
    if (!ledgerEntryId) {
      return {
        ok: false,
        errorCode: 'reservation_lookup_incomplete_terminal_facts',
        message: 'Terminal reservation readback missing non-empty ledger_entry_id',
      };
    }

    const usageCheck = extractConsistentTerminalSettledUsage(raw);
    if (!usageCheck.ok) {
      const isConflict = usageCheck.message.startsWith('Conflicting')
        || usageCheck.message.includes('disagrees');
      return {
        ok: false,
        errorCode: isConflict ? 'reservation_lookup_corrupt_record' : 'reservation_lookup_incomplete_terminal_facts',
        message: usageCheck.message,
      };
    }
    const breakdown = usageCheck.breakdown;
    const compatErr = validateTerminalStatusOutcomeUsage(status, settledOutcome, breakdown);
    if (compatErr) {
      return {
        ok: false,
        errorCode: 'reservation_lookup_corrupt_record',
        message: compatErr,
      };
    }
    if (settledOutcome === 'unsent' && raw.dispatched_at !== undefined && raw.dispatched_at !== null) {
      return {
        ok: false,
        errorCode: 'reservation_lookup_corrupt_record',
        message: 'Post-dispatch reservation (non-null dispatched_at) cannot carry terminal outcome unsent',
      };
    }
    const accountingErr = validateTerminalAccountingFields(raw, breakdown);
    if (accountingErr) {
      return {
        ok: false,
        errorCode: 'reservation_lookup_corrupt_record',
        message: accountingErr,
      };
    }
    const releasedCheck = extractConsistentReleasedAmounts(raw);
    if (!releasedCheck.ok) {
      return {
        ok: false,
        errorCode: 'reservation_lookup_corrupt_record',
        message: releasedCheck.message,
      };
    }

    return {
      ok: true,
      reservation: {
        reservation_id: reservationId,
        ...(idempotencyKey ? { idempotency_key: idempotencyKey } : {}),
        ...(tenantId ? { tenant_id: tenantId } : {}),
        status,
        provider_request_id: providerRequestId,
        provider_request_id_bound: providerRequestIdBound,
        settled_outcome: settledOutcome,
        ledger_entry_id: ledgerEntryId,
        actual_input_tokens: breakdown.input_tokens,
        actual_output_tokens: breakdown.output_tokens,
        actual_cost_microusd: breakdown.actual_cost_microusd,
        error_code: errorCode,
        reserved_tokens: reservedTokens,
        reserved_cost_microusd: reservedCostMicrousd,
        released_tokens: releasedCheck.released.tokens,
        released_cost_microusd: releasedCheck.released.cost_microusd,
      },
    };
  }

  // Non-terminal reservation snapshot (`reserved`, `dispatching`, `dispatched`, `held_unknown`, `expired_held_unknown`):
  // reject fail-closed if ANY terminal settlement field contradicts the non-terminal status!
  const holdErr = validateNonTerminalHoldFields(raw, status, { allowZeroSettledObject: false });
  if (holdErr) {
    return {
      ok: false,
      errorCode: 'reservation_lookup_corrupt_record',
      message: holdErr,
    };
  }

  return {
    ok: true,
    reservation: {
      reservation_id: reservationId,
      ...(idempotencyKey ? { idempotency_key: idempotencyKey } : {}),
      ...(tenantId ? { tenant_id: tenantId } : {}),
      status,
      provider_request_id: providerRequestId,
      provider_request_id_bound: providerRequestIdBound,
      settled_outcome: null,
      ledger_entry_id: null,
      actual_input_tokens: null,
      actual_output_tokens: null,
      actual_cost_microusd: null,
      error_code: errorCode,
      reserved_tokens: reservedTokens,
      reserved_cost_microusd: reservedCostMicrousd,
    },
  };
}

export interface AgentsBudgetLedgerClientOptions {
  baseUrl: string;
  authToken?: string;
  tenantId?: string;
  subject?: string;
  headers?: Readonly<Record<string, string>>;
  timeoutMs?: number;
  leaseTtlSeconds?: number;
  maxResponseBytes?: number;
  reconcileMaxRetries?: number;
  allowedPrivateCidrs?: readonly string[];
  allowedPrivateHosts?: readonly string[];
  allowPrivateHttp?: boolean;
  dnsLookup?: (hostname: string) => Promise<Array<{ address: string; family: number }>>;
}

interface ParsedLedgerErrorBody {
  code?: string;
  message?: string;
  reason?: string;
  scopeLevel?: string;
  retryable?: boolean;
  retryAfterSeconds?: number;
}

function buildBlockList(cidrs?: readonly string[]): BlockList | undefined {
  if (!cidrs || cidrs.length === 0) return undefined;
  const list = new BlockList();
  for (const raw of cidrs) {
    const trimmed = raw.trim();
    if (!trimmed) continue;
    const [address, prefixStr, extra] = trimmed.split('/');
    const family = isIP(address ?? '');
    const prefix = Number(prefixStr);
    if (!family || extra !== undefined || !prefixStr || !/^\d+$/.test(prefixStr) || prefix > (family === 4 ? 32 : 128)) {
      throw new Error(`Invalid CIDR in Agents budget ledger allowlist: ${trimmed}`);
    }
    list.addSubnet(address!, prefix, family === 4 ? 'ipv4' : 'ipv6');
  }
  return list;
}

function matchesAllowedPrivateHost(hostname: string, allowlist?: readonly string[]): boolean {
  if (!allowlist || allowlist.length === 0) return false;
  const lower = hostname.toLowerCase();
  if (cloudMetadataHosts.has(lower)) return false;
  for (const raw of allowlist) {
    const pattern = raw.trim().toLowerCase();
    if (!pattern) continue;
    if (pattern.startsWith('*.')) {
      const suffix = pattern.slice(1);
      if (lower.endsWith(suffix) && lower.length > suffix.length) return true;
    } else if (lower === pattern) {
      return true;
    }
  }
  return false;
}

function parseLedgerErrorBody(raw: unknown): ParsedLedgerErrorBody | null {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null;
  const top = raw as Record<string, unknown>;
  const nested = top.error && typeof top.error === 'object' && !Array.isArray(top.error)
    ? (top.error as Record<string, unknown>)
    : undefined;
  const src = nested ?? top;
  const code = typeof src.code === 'string' && src.code.trim() ? src.code.trim() : undefined;
  const message = typeof src.message === 'string' && src.message.trim()
    ? src.message.trim()
    : (typeof top.message === 'string' && top.message.trim()
      ? top.message.trim()
      : (typeof top.error === 'string' && top.error.trim() ? top.error.trim() : undefined));
  const reason = typeof src.reason === 'string' && src.reason.trim() ? src.reason.trim() : undefined;
  const scopeLevel = typeof src.scope_level === 'string' && src.scope_level.trim()
    ? src.scope_level.trim()
    : (typeof src.scopeLevel === 'string' && src.scopeLevel.trim() ? src.scopeLevel.trim() : undefined);
  const retryable = typeof src.retryable === 'boolean' ? src.retryable : undefined;
  const rawRetryAfter = src.retry_after_seconds ?? src.retryAfterSeconds ?? src.retryAfter;
  const retryAfterSeconds = typeof rawRetryAfter === 'number' && Number.isFinite(rawRetryAfter)
    ? rawRetryAfter
    : (typeof rawRetryAfter === 'string' ? normalizeRetryAfterSeconds(rawRetryAfter) : undefined);
  return { code, message, reason, scopeLevel, retryable, retryAfterSeconds };
}

class LedgerHttpTimeoutError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'LedgerHttpTimeoutError';
  }
}

class LedgerHttpRedirectError extends Error {
  constructor(readonly status: number) {
    super(`Budget ledger returned forbidden redirect (HTTP ${status})`);
    this.name = 'LedgerHttpRedirectError';
  }
}

const LEDGER_PRE_CONNECT_CODES = new Set([
  'ECONNREFUSED',
  'ENOTFOUND',
  'EAI_AGAIN',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'EADDRNOTAVAIL',
]);

function isLedgerPreConnectErr(error: unknown): boolean {
  let cur: unknown = error;
  for (let depth = 0; depth < 4 && cur && typeof cur === 'object'; depth++) {
    const rec = cur as { code?: unknown; cause?: unknown };
    if (typeof rec.code === 'string' && LEDGER_PRE_CONNECT_CODES.has(rec.code.toUpperCase())) {
      return true;
    }
    cur = rec.cause;
  }
  return false;
}

class LedgerHttpTransportError extends Error {
  readonly preConnect: boolean;
  constructor(message: string, options?: ErrorOptions & { preConnect?: boolean }) {
    super(message, options);
    this.name = 'LedgerHttpTransportError';
    this.preConnect = options?.preConnect === true;
  }
}

interface LedgerHttpResponse {
  status: number;
  body: string;
  retryAfterHeader: string | null;
}

export function normalizeOptionalUuid(value?: string | null): string | undefined {
  if (!value) return undefined;
  const trimmed = value.trim();
  return UUID_REGEX.test(trimmed) ? trimmed.toLowerCase() : undefined;
}

/**
 * Strict fail-closed HTTP client for the MDN-Agents unified budget ledger (`mdn-budget-ledger-v1`).
 *
 * - `POST /v1/budgets/reservations`
 * - `POST /v1/budgets/reservations/{reservation_id}/reconcile`
 */
export class AgentsBudgetLedgerClient {
  private readonly rawBaseUrl: string;
  private readonly authToken?: string;
  private readonly defaultTenantId?: string;
  private readonly subject?: string;
  private readonly extraHeaders: Record<string, string>;
  private readonly timeoutMs: number;
  readonly leaseTtlSeconds: number;
  private readonly maxResponseBytes: number;
  private readonly reconcileMaxRetries: number;
  private readonly allowedPrivateCidrs?: BlockList;
  private readonly allowedPrivateHosts?: readonly string[];
  private readonly allowPrivateHttp: boolean;
  private readonly dnsLookup: (hostname: string) => Promise<Array<{ address: string; family: number }>>;

  constructor(options: AgentsBudgetLedgerClientOptions) {
    this.rawBaseUrl = options.baseUrl.trim();
    this.authToken = options.authToken?.trim() || undefined;
    this.defaultTenantId = normalizeOptionalUuid(options.tenantId);
    this.subject = options.subject?.trim() || undefined;
    this.extraHeaders = { ...(options.headers ?? {}) };
    this.timeoutMs = Math.max(50, Math.trunc(options.timeoutMs ?? DEFAULT_TIMEOUT_MS));
    this.leaseTtlSeconds = Math.max(1, Math.trunc(options.leaseTtlSeconds ?? DEFAULT_LEASE_TTL_SECONDS));
    this.maxResponseBytes = Math.max(4096, Math.trunc(options.maxResponseBytes ?? DEFAULT_MAX_RESPONSE_BYTES));
    this.reconcileMaxRetries = Math.max(0, Math.min(3, Math.trunc(options.reconcileMaxRetries ?? 1)));
    this.allowedPrivateCidrs = buildBlockList(options.allowedPrivateCidrs);
    this.allowedPrivateHosts = options.allowedPrivateHosts;
    this.allowPrivateHttp = options.allowPrivateHttp === true;
    this.dnsLookup = options.dnsLookup ?? (hostname => lookup(hostname, { all: true }));
  }

  get tenantId(): string | undefined {
    return this.defaultTenantId;
  }

  private resolveTargetUrl(pathSuffix: string, meta: { provider: string; model: string; route: ModelEgressRoute }): URL {
    let base: URL;
    try {
      base = new URL(this.rawBaseUrl);
    } catch {
      throw new ServiceUnavailable('Model call blocked: Agents budget ledger URL is invalid', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_invalid_url', ...meta },
      });
    }
    if (base.username || base.password || base.hash || base.search) {
      throw new ServiceUnavailable('Model call blocked: Agents budget ledger URL must not contain credentials, query, or fragment', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_invalid_url', ...meta },
      });
    }
    if (base.protocol !== 'https:' && base.protocol !== 'http:') {
      throw new ServiceUnavailable('Model call blocked: Agents budget ledger URL requires http or https', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_invalid_url', ...meta },
      });
    }
    const cleanPath = base.pathname.replace(/\/+$/, '');
    const target = new URL(`${cleanPath}${pathSuffix}`, base.origin);
    return target;
  }

  private async resolvePinnedAddress(
    url: URL,
    meta: { provider: string; model: string; route: ModelEgressRoute },
  ): Promise<{ address: string; family: number }> {
    const cleanHost = url.hostname.replace(/^\[|\]$/g, '');
    const lowerHost = cleanHost.toLowerCase();
    if (cloudMetadataHosts.has(lowerHost)) {
      throw new ServiceUnavailable('Model call blocked: Agents budget ledger host is forbidden', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_egress_blocked', ...meta },
      });
    }
    const literalFamily = isIP(cleanHost);
    let addresses: Array<{ address: string; family: number }>;
    try {
      addresses = literalFamily
        ? [{ address: cleanHost, family: literalFamily }]
        : await this.dnsLookup(cleanHost);
    } catch (error) {
      throw new LedgerHttpTransportError('Could not resolve Agents budget ledger host', { cause: error, preConnect: true });
    }
    if (!addresses.length) {
      throw new LedgerHttpTransportError('Agents budget ledger host returned no addresses', { preConnect: true });
    }
    const hostAllowlisted = matchesAllowedPrivateHost(cleanHost, this.allowedPrivateHosts);
    for (const { address, family } of addresses) {
      const ipType = family === 4 ? 'ipv4' : 'ipv6';
      if (cloudMetadataIps.check(address, ipType)) {
        throw new ServiceUnavailable('Model call blocked: Agents budget ledger resolved to metadata IP', {
          retryable: false,
          details: { failClosed: true, reason: 'ledger_egress_blocked', ...meta },
        });
      }
      const isLoopback = isLoopbackIpAddress(address, family);
      const isPublic = isAllowedPublicIpAddress(address, family);
      const isAllowedPrivate = Boolean(this.allowedPrivateCidrs?.check(address, ipType)) || hostAllowlisted;
      if (url.protocol === 'http:') {
        if (!isLoopback && !(this.allowPrivateHttp && isAllowedPrivate)) {
          throw new ServiceUnavailable('Model call blocked: plain HTTP budget ledger is restricted to loopback or allowlisted private endpoints', {
            retryable: false,
            details: { failClosed: true, reason: 'ledger_egress_blocked', ...meta },
          });
        }
      } else if (!isPublic && !isLoopback && !isAllowedPrivate) {
        throw new ServiceUnavailable('Model call blocked: Agents budget ledger resolved outside allowed networks', {
          retryable: false,
          details: { failClosed: true, reason: 'ledger_egress_blocked', ...meta },
        });
      }
    }
    return addresses[0]!;
  }

  private async postJson(
    url: URL,
    payload: unknown,
    extraHeaders: Record<string, string>,
    meta: { provider: string; model: string; route: ModelEgressRoute },
    callerSignal?: AbortSignal,
  ): Promise<LedgerHttpResponse> {
    return this.sendHttpJson('POST', url, payload, extraHeaders, meta, callerSignal);
  }

  private async sendHttpJson(
    method: 'GET' | 'POST',
    url: URL,
    payload: unknown,
    extraHeaders: Record<string, string>,
    meta: { provider: string; model: string; route: ModelEgressRoute },
    callerSignal?: AbortSignal,
  ): Promise<LedgerHttpResponse> {
    if (callerSignal?.aborted) {
      throw callerSignal.reason instanceof Error ? callerSignal.reason : new Error('Model egress aborted by caller');
    }
    const pinned = await this.resolvePinnedAddress(url, meta);
    const bodyBytes = method === 'POST' ? Buffer.from(JSON.stringify(payload ?? {}), 'utf8') : undefined;
    const cleanHost = url.hostname.replace(/^\[|\]$/g, '');
    const headers: Record<string, string> = {
      ...this.extraHeaders,
      ...extraHeaders,
      accept: 'application/json',
      ...(bodyBytes !== undefined
        ? {
            'content-type': 'application/json',
            'content-length': String(bodyBytes.byteLength),
          }
        : {}),
      'x-foundry-budget-contract': MDN_BUDGET_LEDGER_CONTRACT_VERSION,
    };
    if (this.authToken) {
      headers.authorization = `Bearer ${this.authToken}`;
    }
    if (this.subject) {
      headers['x-mdn-agents-subject'] = this.subject;
    }

    const doRequest = url.protocol === 'https:' ? httpsRequest : httpRequest;
    return await new Promise<LedgerHttpResponse>((resolvePromise, rejectPromise) => {
      let settled = false;
      let timedOut = false;
      let connected = false;
      const finish = (err?: unknown, response?: LedgerHttpResponse) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (callerSignal) callerSignal.removeEventListener('abort', onCallerAbort);
        if (err !== undefined) rejectPromise(err);
        else resolvePromise(response!);
      };

      const req = doRequest(
        {
          protocol: url.protocol,
          hostname: cleanHost,
          port: url.port ? Number(url.port) : undefined,
          path: `${url.pathname}${url.search}`,
          method,
          headers,
          agent: false,
          family: pinned.family,
          lookup: (_hostname, _opts, cb) => cb(null, pinned.address, pinned.family),
          ...(url.protocol === 'https:'
            ? { rejectUnauthorized: true, ...(isIP(cleanHost) ? {} : { servername: cleanHost }) }
            : {}),
        },
        res => {
          connected = true;
          const status = res.statusCode ?? 0;
          if (status >= 300 && status < 400) {
            res.resume();
            req.destroy();
            finish(new LedgerHttpRedirectError(status));
            return;
          }
          const rawRetryAfter = res.headers['retry-after'];
          const retryAfterHeader = Array.isArray(rawRetryAfter) ? (rawRetryAfter[0] ?? null) : (rawRetryAfter ?? null);
          const chunks: Buffer[] = [];
          let totalBytes = 0;
          res.on('data', (chunk: Buffer) => {
            if (settled) return;
            totalBytes += chunk.byteLength;
            if (totalBytes > this.maxResponseBytes) {
              res.destroy();
              req.destroy();
              finish(new LedgerHttpTransportError(`Budget ledger response exceeded ${this.maxResponseBytes} bytes`, { preConnect: false }));
              return;
            }
            chunks.push(chunk);
          });
          res.on('aborted', () => {
            finish(new LedgerHttpTransportError('Budget ledger response stream aborted', { preConnect: false }));
          });
          res.on('error', err => {
            finish(new LedgerHttpTransportError(err.message, { cause: err, preConnect: false }));
          });
          res.on('end', () => {
            if (!res.complete) {
              finish(new LedgerHttpTransportError('Budget ledger closed connection before completing response', { preConnect: false }));
              return;
            }
            finish(undefined, {
              status,
              body: Buffer.concat(chunks).toString('utf8'),
              retryAfterHeader,
            });
          });
        },
      );

      req.on('socket', socket => {
        if (url.protocol === 'https:') {
          const tlsSocket = socket as { authorized?: boolean; readyState?: string };
          if (tlsSocket.authorized && tlsSocket.readyState === 'open') {
            connected = true;
          } else {
            socket.once('secureConnect', () => { connected = true; });
          }
        } else if (socket.readyState === 'open') {
          connected = true;
        } else {
          socket.once('connect', () => { connected = true; });
        }
      });

      const onCallerAbort = () => {
        const reason = callerSignal?.reason instanceof Error
          ? callerSignal.reason
          : new Error('Model egress aborted by caller');
        req.destroy(reason);
        finish(reason);
      };
      if (callerSignal) {
        callerSignal.addEventListener('abort', onCallerAbort, { once: true });
      }

      const timer = setTimeout(() => {
        timedOut = true;
        const err = new LedgerHttpTimeoutError(`Agents budget ledger timed out after ${this.timeoutMs}ms`);
        req.destroy(err);
        finish(err);
      }, this.timeoutMs);
      timer.unref?.();

      req.on('error', err => {
        if (timedOut || err instanceof LedgerHttpTimeoutError) {
          finish(err instanceof LedgerHttpTimeoutError ? err : new LedgerHttpTimeoutError(err.message));
          return;
        }
        if (callerSignal?.aborted) {
          finish(callerSignal.reason instanceof Error ? callerSignal.reason : err);
          return;
        }
        const preConnect = isLedgerPreConnectErr(err) || !connected;
        finish(new LedgerHttpTransportError(err.message, { cause: err, preConnect }));
      });
      if (bodyBytes !== undefined) {
        req.end(bodyBytes);
      } else {
        req.end();
      }
    });
  }

  /**
   * Synchronously reserves budget in MDN-Agents (`POST /v1/budgets/reservations`).
   * Strictly fail-closed: throws a structured Foundry error on ANY denial, auth failure,
   * conflict, 5xx, timeout, network error, redirect, or malformed JSON response.
   */
  async reserve(rawRequest: BudgetReservationRequest, signal?: AbortSignal): Promise<BudgetReservationResponse> {
    const validated = budgetReservationRequestSchema.parse({
      ...rawRequest,
      ...(rawRequest.tenant_id ? {} : (this.defaultTenantId ? { tenant_id: this.defaultTenantId } : {})),
    });
    const meta = {
      provider: validated.context.provider,
      model: validated.context.model,
      route: validated.context.route,
    };
    const url = this.resolveTargetUrl('/v1/budgets/reservations', meta);
    const headers: Record<string, string> = {
      'idempotency-key': validated.idempotency_key,
    };
    if (validated.tenant_id) {
      headers['x-mdn-agents-tenant-id'] = validated.tenant_id;
    }

    let response: LedgerHttpResponse;
    try {
      response = await this.postJson(url, validated, headers, meta, signal);
    } catch (error) {
      if (signal?.aborted) throw error;
      if (error instanceof ServiceUnavailable) throw error;
      if (error instanceof LedgerHttpTimeoutError) {
        throw new TimeoutError('Model call blocked: Agents budget ledger timed out', {
          retryable: true,
          details: { failClosed: true, reason: 'ledger_timeout', ...meta },
          cause: error,
        });
      }
      if (error instanceof LedgerHttpRedirectError) {
        throw new ServiceUnavailable('Model call blocked: Agents budget ledger returned a redirect', {
          retryable: false,
          details: { failClosed: true, reason: 'ledger_redirect_blocked', ledgerStatus: error.status, ...meta },
          cause: error,
        });
      }
      throw new ServiceUnavailable('Model call blocked: Agents budget ledger is unreachable', {
        retryable: true,
        details: { failClosed: true, reason: 'ledger_unreachable', ...meta },
        cause: error,
      });
    }

    let parsedJson: unknown;
    try {
      parsedJson = response.body.trim().length > 0 ? JSON.parse(response.body) : null;
    } catch {
      if (response.status === 401 || response.status === 403) {
        throw new ServiceUnavailable(`Model call blocked: Agents budget ledger rejected credentials (HTTP ${response.status})`, {
          retryable: false,
          details: { failClosed: true, reason: 'ledger_auth_failed', ledgerStatus: response.status, ...meta },
        });
      }
      if (response.status >= 500) {
        throw new ServiceUnavailable(`Model call blocked: Agents budget ledger returned HTTP ${response.status}`, {
          retryable: true,
          details: { failClosed: true, reason: 'ledger_unavailable', ledgerStatus: response.status, ...meta },
        });
      }
      throw new ServiceUnavailable('Model call blocked: Agents budget ledger returned malformed JSON', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_malformed_response', ledgerStatus: response.status, ...meta },
      });
    }

    if (response.status === 200 || response.status === 201) {
      const checked = budgetReservationResponseSchema.safeParse(parsedJson);
      if (!checked.success) {
        throw new ServiceUnavailable('Model call blocked: Agents budget ledger returned invalid reservation payload', {
          retryable: false,
          details: { failClosed: true, reason: 'ledger_malformed_response', ledgerStatus: response.status, ...meta },
        });
      }
      return checked.data;
    }

    const errBody = parseLedgerErrorBody(parsedJson);
    const ledgerCode = errBody?.code;

    if (ledgerCode === 'KILL_SWITCH_ACTIVE') {
      const scopeLevel = errBody?.scopeLevel ?? 'global';
      throw new BudgetExceededError(
        errBody?.message ?? 'Model call blocked: kill switch active',
        {
          reason: 'kill_switch_active',
          scopeLevel,
          details: {
            failClosed: true,
            reason: 'kill_switch_active',
            scopeLevel,
            ledgerCode: 'KILL_SWITCH_ACTIVE',
            ...meta,
          },
        },
      );
    }

    if (ledgerCode === 'BUDGET_EXCEEDED') {
      const scopeLevel = errBody?.scopeLevel ?? 'unknown';
      throw new BudgetExceededError(
        errBody?.message ?? 'Model call blocked: budget exhausted',
        {
          reason: 'budget_exhausted',
          scopeLevel,
          details: {
            failClosed: true,
            reason: 'budget_exhausted',
            scopeLevel,
            ledgerCode: 'BUDGET_EXCEEDED',
            ...meta,
          },
        },
      );
    }

    if (ledgerCode === 'RATE_LIMITED') {
      const retryAfter = normalizeRetryAfterSeconds(errBody?.retryAfterSeconds ?? response.retryAfterHeader ?? undefined) ?? 1;
      throw new RateLimitedError(
        errBody?.message ?? 'Model call rate limited by budget ledger',
        {
          retryAfter: Math.max(1, retryAfter),
          details: {
            failClosed: true,
            reason: 'rate_limited',
            ...(errBody?.scopeLevel ? { scopeLevel: errBody.scopeLevel } : {}),
            ledgerCode: 'RATE_LIMITED',
            ...meta,
          },
        },
      );
    }

    if (response.status === 409 || ledgerCode === 'IDEMPOTENCY_CONFLICT') {
      throw new Conflict(
        errBody?.message ?? 'Model call blocked: budget reservation idempotency conflict',
        {
          code: 'CONFLICT',
          retryable: false,
          details: {
            failClosed: true,
            reason: 'idempotency_conflict',
            ledgerCode: ledgerCode ?? 'IDEMPOTENCY_CONFLICT',
            ledgerStatus: response.status,
            ...meta,
          },
        },
      );
    }

    if (response.status === 401 || response.status === 403) {
      throw new ServiceUnavailable(
        `Model call blocked: Agents budget ledger rejected credentials (HTTP ${response.status})`,
        {
          retryable: false,
          details: {
            failClosed: true,
            reason: 'ledger_auth_failed',
            ...(ledgerCode ? { ledgerCode } : {}),
            ledgerStatus: response.status,
            ...meta,
          },
        },
      );
    }

    if (response.status >= 500) {
      throw new ServiceUnavailable(
        errBody?.message ?? `Model call blocked: Agents budget ledger returned HTTP ${response.status}`,
        {
          retryable: true,
          details: {
            failClosed: true,
            reason: 'ledger_unavailable',
            ...(ledgerCode ? { ledgerCode } : {}),
            ledgerStatus: response.status,
            ...meta,
          },
        },
      );
    }

    throw new ServiceUnavailable(
      errBody?.message ?? `Model call blocked: Agents budget ledger rejected reservation (HTTP ${response.status})`,
      {
        retryable: false,
        details: {
          failClosed: true,
          reason: 'ledger_rejected',
          ...(ledgerCode ? { ledgerCode } : {}),
          ledgerStatus: response.status,
          ...meta,
        },
      },
    );
  }

  /**
   * Pre-send dispatch fence (`POST /v1/budgets/reservations/{reservation_id}/dispatch`).
   * MUST succeed immediately before initiating any outbound provider HTTP request so Agents
   * marks the reservation `dispatched` (conservative hold on expiry / crash / disconnect).
   * Strictly fail-closed: any transport, timeout, auth, policy, conflict, or schema failure
   * aborts before provider egress.
   */
  async dispatch(
    reservationId: string,
    meta: { provider: string; model: string; route: ModelEgressRoute; tenantId?: string; idempotencyKey?: string },
    signal?: AbortSignal,
  ): Promise<BudgetDispatchResponse> {
    const cleanId = reservationId.trim();
    if (!cleanId || cleanId.includes('/') || cleanId.includes('..') || /[\u0000-\u001f\u007f]/u.test(cleanId)) {
      throw new ServiceUnavailable('Model call blocked: invalid budget reservation ID for dispatch fence', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_invalid_reservation_id', ...meta },
      });
    }
    const url = this.resolveTargetUrl(`/v1/budgets/reservations/${encodeURIComponent(cleanId)}/dispatch`, meta);
    const tenantId = normalizeOptionalUuid(meta.tenantId) ?? this.defaultTenantId;
    const headers: Record<string, string> = {};
    if (tenantId) headers['x-mdn-agents-tenant-id'] = tenantId;
    if (meta.idempotencyKey) headers['idempotency-key'] = meta.idempotencyKey;

    let response: LedgerHttpResponse;
    try {
      response = await this.postJson(url, {}, headers, meta, signal);
    } catch (error) {
      if (signal?.aborted) throw error;
      if (error instanceof ServiceUnavailable) throw error;
      if (error instanceof LedgerHttpTimeoutError) {
        throw new TimeoutError('Model call blocked: Agents budget dispatch fence timed out', {
          retryable: false,
          details: { failClosed: true, reason: 'dispatch_fence_timeout', preConnect: false, reservationId: cleanId, ...meta },
          cause: error,
        });
      }
      if (error instanceof LedgerHttpRedirectError) {
        throw new ServiceUnavailable('Model call blocked: Agents budget dispatch fence returned a redirect', {
          retryable: false,
          details: { failClosed: true, reason: 'ledger_redirect_blocked', preConnect: false, ledgerStatus: error.status, reservationId: cleanId, ...meta },
          cause: error,
        });
      }
      const preConnect = error instanceof LedgerHttpTransportError ? error.preConnect : false;
      throw new ServiceUnavailable('Model call blocked: Agents budget dispatch fence is unreachable', {
        retryable: preConnect,
        details: { failClosed: true, reason: 'dispatch_fence_unreachable', preConnect, reservationId: cleanId, ...meta },
        cause: error,
      });
    }

    let parsedJson: unknown;
    try {
      parsedJson = response.body.trim().length > 0 ? JSON.parse(response.body) : null;
    } catch {
      if (response.status === 401 || response.status === 403) {
        throw new ServiceUnavailable(`Model call blocked: Agents budget dispatch fence rejected credentials (HTTP ${response.status})`, {
          retryable: false,
          details: { failClosed: true, reason: 'ledger_auth_failed', preDispatchRejected: true, ledgerStatus: response.status, reservationId: cleanId, ...meta },
        });
      }
      if (response.status >= 500) {
        throw new ServiceUnavailable(`Model call blocked: Agents budget dispatch fence returned HTTP ${response.status}`, {
          retryable: false,
          details: { failClosed: true, reason: 'dispatch_fence_unavailable', ledgerStatus: response.status, reservationId: cleanId, ...meta },
        });
      }
      throw new ServiceUnavailable('Model call blocked: Agents budget dispatch fence returned malformed JSON', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_malformed_response', ledgerStatus: response.status, reservationId: cleanId, ...meta },
      });
    }

    if (response.status === 200 || response.status === 201) {
      const checked = budgetDispatchResponseSchema.safeParse(parsedJson);
      const rawResId = isPlainRecord(parsedJson) ? parsedJson.reservation_id : undefined;
      const hasRawTenant = isPlainRecord(parsedJson)
        && Object.prototype.hasOwnProperty.call(parsedJson, 'tenant_id')
        && parsedJson.tenant_id !== undefined;
      const rawTenant = hasRawTenant ? (parsedJson as Record<string, unknown>).tenant_id : undefined;
      const tenantMismatch = hasRawTenant && (
        typeof rawTenant !== 'string'
        || !isExactNonEmptyUnpaddedId(rawTenant)
        || (tenantId !== undefined && rawTenant !== tenantId)
      );
      const nonTerminalDispatchInvalid = checked.success
        && checked.data.status !== 'settled'
        && checked.data.status !== 'released'
        && isPlainRecord(parsedJson)
        && validateNonTerminalHoldFields(parsedJson, checked.data.status, { allowZeroSettledObject: true }) !== null;
      if (
        !checked.success
        || typeof rawResId !== 'string'
        || rawResId !== cleanId
        || checked.data.reservation_id !== cleanId
        || tenantMismatch
        || nonTerminalDispatchInvalid
      ) {
        throw new ServiceUnavailable('Model call blocked: Agents budget dispatch fence returned invalid payload', {
          retryable: false,
          details: { failClosed: true, reason: 'ledger_malformed_response', ledgerStatus: response.status, reservationId: cleanId, ...meta },
        });
      }
      return checked.data;
    }

    const errBody = parseLedgerErrorBody(parsedJson);
    const ledgerCode = errBody?.code;

    if (ledgerCode === 'KILL_SWITCH_ACTIVE') {
      const scopeLevel = errBody?.scopeLevel ?? 'global';
      throw new BudgetExceededError(errBody?.message ?? 'Model call blocked: kill switch active', {
        reason: 'kill_switch_active',
        scopeLevel,
        details: {
          failClosed: true,
          preDispatchRejected: true,
          reason: 'kill_switch_active',
          scopeLevel,
          ledgerCode: 'KILL_SWITCH_ACTIVE',
          reservationId: cleanId,
          ...meta,
        },
      });
    }

    if (ledgerCode === 'BUDGET_EXCEEDED') {
      const scopeLevel = errBody?.scopeLevel ?? 'unknown';
      throw new BudgetExceededError(errBody?.message ?? 'Model call blocked: budget exhausted', {
        reason: 'budget_exhausted',
        scopeLevel,
        details: {
          failClosed: true,
          preDispatchRejected: true,
          reason: 'budget_exhausted',
          scopeLevel,
          ledgerCode: 'BUDGET_EXCEEDED',
          reservationId: cleanId,
          ...meta,
        },
      });
    }

    if (ledgerCode === 'RATE_LIMITED') {
      const retryAfter = normalizeRetryAfterSeconds(errBody?.retryAfterSeconds ?? response.retryAfterHeader ?? undefined) ?? 1;
      throw new RateLimitedError(errBody?.message ?? 'Model call rate limited by budget ledger', {
        retryAfter: Math.max(1, retryAfter),
        details: {
          failClosed: true,
          preDispatchRejected: true,
          reason: 'rate_limited',
          ...(errBody?.scopeLevel ? { scopeLevel: errBody.scopeLevel } : {}),
          ledgerCode: 'RATE_LIMITED',
          reservationId: cleanId,
          ...meta,
        },
      });
    }

    if (response.status === 409) {
      throw new Conflict(errBody?.message ?? 'Model call blocked: budget reservation dispatch conflict', {
        code: 'CONFLICT',
        retryable: false,
        details: {
          failClosed: true,
          reason: 'dispatch_fence_conflict',
          ...(ledgerCode ? { ledgerCode } : {}),
          ledgerStatus: response.status,
          reservationId: cleanId,
          ...meta,
        },
      });
    }

    if (response.status === 401 || response.status === 403) {
      throw new ServiceUnavailable(`Model call blocked: Agents budget dispatch fence rejected credentials (HTTP ${response.status})`, {
        retryable: false,
        details: {
          failClosed: true,
          preDispatchRejected: true,
          reason: 'ledger_auth_failed',
          ...(ledgerCode ? { ledgerCode } : {}),
          ledgerStatus: response.status,
          reservationId: cleanId,
          ...meta,
        },
      });
    }

    if (response.status >= 500) {
      throw new ServiceUnavailable(errBody?.message ?? `Model call blocked: Agents budget dispatch fence returned HTTP ${response.status}`, {
        retryable: false,
        details: {
          failClosed: true,
          reason: 'dispatch_fence_unavailable',
          ...(ledgerCode ? { ledgerCode } : {}),
          ledgerStatus: response.status,
          reservationId: cleanId,
          ...meta,
        },
      });
    }

    throw new ServiceUnavailable(errBody?.message ?? `Model call blocked: Agents budget dispatch fence failed (HTTP ${response.status})`, {
      retryable: false,
      details: {
        failClosed: true,
        preDispatchRejected: response.status >= 400 && response.status < 500 && response.status !== 409,
        reason: 'dispatch_fence_rejected',
        ...(ledgerCode ? { ledgerCode } : {}),
        ledgerStatus: response.status,
        reservationId: cleanId,
        ...meta,
      },
    });
  }

  /**
   * Reconciles a previously reserved budget lease (`POST /v1/budgets/reservations/{reservation_id}/reconcile`).
   * Supports final settlement (`succeeded`, `unsent`, `failed_unbilled`), conservative hold
   * (`outcome_unknown` -> `held_unknown`), idempotent replay (identical `ledger_entry_id`),
   * and 409 `RECONCILE_CONFLICT` on conflicting late settlement.
   */
  async reconcile(
    reservationId: string,
    rawRequest: BudgetReconcileRequest,
    meta: { provider: string; model: string; route: ModelEgressRoute; tenantId?: string },
    signal?: AbortSignal,
  ): Promise<BudgetReconcileResponse> {
    const cleanId = reservationId.trim();
    if (!cleanId || cleanId.includes('/') || cleanId.includes('..') || /[\u0000-\u001f\u007f]/u.test(cleanId)) {
      throw new ServiceUnavailable('Invalid budget reservation ID for reconciliation', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_invalid_reservation_id', ...meta },
      });
    }
    const validated = budgetReconcileRequestSchema.parse(rawRequest);
    const url = this.resolveTargetUrl(`/v1/budgets/reservations/${encodeURIComponent(cleanId)}/reconcile`, meta);
    const tenantId = normalizeOptionalUuid(meta.tenantId) ?? this.defaultTenantId;
    const headers: Record<string, string> = {};
    if (tenantId) headers['x-mdn-agents-tenant-id'] = tenantId;

    let lastError: unknown;
    for (let attempt = 0; attempt <= this.reconcileMaxRetries; attempt++) {
      if (attempt > 0) {
        await delay(50 * attempt);
      }
      try {
        const response = await this.postJson(url, validated, headers, meta, signal);
        let parsedJson: unknown;
        try {
          parsedJson = response.body.trim().length > 0 ? JSON.parse(response.body) : null;
        } catch {
          if (response.status >= 500 && attempt < this.reconcileMaxRetries) {
            lastError = new ServiceUnavailable(`Agents budget reconcile returned HTTP ${response.status}`, {
              retryable: true,
              details: { failClosed: true, reason: 'ledger_reconcile_failed', ledgerStatus: response.status, ...meta },
            });
            continue;
          }
          throw new ServiceUnavailable('Agents budget reconcile returned malformed JSON', {
            retryable: false,
            details: { failClosed: true, reason: 'ledger_malformed_response', ledgerStatus: response.status, ...meta },
          });
        }
        if (response.status === 200 || response.status === 201) {
          const checked = budgetReconcileResponseSchema.safeParse(parsedJson);
          if (!checked.success) {
            throw new ServiceUnavailable('Agents budget reconcile returned invalid settlement payload', {
              retryable: false,
              details: { failClosed: true, reason: 'ledger_malformed_response', ledgerStatus: response.status, ...meta },
            });
          }
          const rawResId = isPlainRecord(parsedJson) ? parsedJson.reservation_id : undefined;
          if (typeof rawResId !== 'string' || rawResId !== cleanId || checked.data.reservation_id !== cleanId) {
            throw new ServiceUnavailable('Agents budget reconcile returned padded or mismatched reservation_id', {
              retryable: false,
              details: {
                failClosed: true,
                reason: 'ledger_malformed_response',
                ledgerStatus: response.status,
                reservationId: cleanId,
                returnedReservationId: checked.data.reservation_id,
                ...meta,
              },
            });
          }
          const hasRawTenant = isPlainRecord(parsedJson)
            && Object.prototype.hasOwnProperty.call(parsedJson, 'tenant_id')
            && parsedJson.tenant_id !== undefined;
          if (hasRawTenant) {
            const rawTenant = (parsedJson as Record<string, unknown>).tenant_id;
            if (
              typeof rawTenant !== 'string'
              || !isExactNonEmptyUnpaddedId(rawTenant)
              || (tenantId !== undefined && rawTenant !== tenantId)
            ) {
              throw new ServiceUnavailable('Agents budget reconcile returned invalid, padded, or mismatched tenant_id', {
                retryable: false,
                details: {
                  failClosed: true,
                  reason: 'ledger_malformed_response',
                  ledgerStatus: response.status,
                  reservationId: cleanId,
                  ...meta,
                },
              });
            }
          }
          if (validated.outcome === 'outcome_unknown') {
            const isTerminalResponse = checked.data.status === 'settled' || checked.data.status === 'released';
            if (isTerminalResponse) {
              if (checked.data.replayed !== true) {
                throw new ServiceUnavailable(
                  'Agents budget reconcile returned non-replayed terminal receipt for outcome_unknown hold refresh',
                  {
                    retryable: false,
                    details: {
                      failClosed: true,
                      reason: 'ledger_malformed_response',
                      ledgerStatus: response.status,
                      reservationId: cleanId,
                      requestedOutcome: validated.outcome,
                      returnedOutcome: checked.data.outcome,
                      returnedStatus: checked.data.status,
                      ...meta,
                    },
                  },
                );
              }
            } else if (
              checked.data.outcome !== 'outcome_unknown'
              || (checked.data.ledger_entry_id !== undefined && checked.data.ledger_entry_id !== null)
            ) {
              throw new ServiceUnavailable(
                'Agents budget reconcile returned non-terminal hold with contradictory outcome or ledger_entry_id',
                {
                  retryable: false,
                  details: {
                    failClosed: true,
                    reason: 'ledger_malformed_response',
                    ledgerStatus: response.status,
                    reservationId: cleanId,
                    requestedOutcome: validated.outcome,
                    returnedOutcome: checked.data.outcome,
                    ...meta,
                  },
                },
              );
            }
          } else {
            const expectedInput = validated.actual.input_tokens;
            const expectedOutput = validated.actual.output_tokens;
            const expectedTotal = expectedInput + expectedOutput;
            const expectedCost = validated.actual.actual_cost_microusd;
            const settled = extractStrictSettledBreakdown(checked.data.settled);
            if (
              checked.data.outcome !== validated.outcome
              || (checked.data.status !== 'settled' && checked.data.status !== 'released')
              || !settled
              || settled.input_tokens !== expectedInput
              || settled.output_tokens !== expectedOutput
              || settled.total_tokens !== expectedTotal
              || settled.actual_cost_microusd !== expectedCost
            ) {
              throw new ServiceUnavailable('Agents budget reconcile returned mismatched outcome or settled usage', {
                retryable: false,
                details: {
                  failClosed: true,
                  reason: 'ledger_malformed_response',
                  ledgerStatus: response.status,
                  reservationId: cleanId,
                  requestedOutcome: validated.outcome,
                  returnedOutcome: checked.data.outcome,
                  ...meta,
                },
              });
            }
          }
          return checked.data;
        }
        const errBody = parseLedgerErrorBody(parsedJson);
        if (response.status === 409 || errBody?.code === 'RECONCILE_CONFLICT' || errBody?.code === 'IDEMPOTENCY_CONFLICT') {
          throw new Conflict(
            errBody?.message ?? 'Budget reconciliation conflict: reservation already settled with different parameters',
            {
              code: 'CONFLICT',
              retryable: false,
              details: {
                failClosed: true,
                reason: 'reconcile_conflict',
                ledgerCode: errBody?.code ?? 'RECONCILE_CONFLICT',
                ledgerStatus: response.status,
                reservationId: cleanId,
                ...meta,
              },
            },
          );
        }
        if (response.status >= 500 && attempt < this.reconcileMaxRetries) {
          lastError = new ServiceUnavailable(
            errBody?.message ?? `Agents budget reconcile returned HTTP ${response.status}`,
            {
              retryable: true,
              details: { failClosed: true, reason: 'ledger_reconcile_failed', ledgerStatus: response.status, ...meta },
            },
          );
          continue;
        }
        throw new ServiceUnavailable(
          errBody?.message ?? `Agents budget reconcile failed (HTTP ${response.status})`,
          {
            retryable: response.status >= 500,
            details: {
              failClosed: true,
              reason: 'ledger_reconcile_failed',
              ...(errBody?.code ? { ledgerCode: errBody.code } : {}),
              ledgerStatus: response.status,
              ...meta,
            },
          },
        );
      } catch (error) {
        if (signal?.aborted) throw error;
        if (error instanceof Conflict) throw error;
        if (error instanceof ServiceUnavailable) {
          lastError = error;
          if (!error.retryable || attempt >= this.reconcileMaxRetries) throw error;
          continue;
        }
        const retryableErr = error instanceof LedgerHttpTimeoutError
          ? new TimeoutError('Agents budget reconcile timed out', {
              retryable: true,
              details: { failClosed: true, reason: 'ledger_reconcile_timeout', ...meta },
              cause: error,
            })
          : new ServiceUnavailable('Agents budget reconcile failed: ledger unreachable', {
              retryable: true,
              details: { failClosed: true, reason: 'ledger_reconcile_failed', ...meta },
              cause: error,
            });
        lastError = retryableErr;
        if (attempt >= this.reconcileMaxRetries) throw retryableErr;
      }
    }
    throw lastError;
  }

  /**
   * Reads back reservation state (`GET /v1/budgets/reservations/{reservation_id}`) for inspection
   * and two-service reconciliation verification.
   */
  async getReservation(
    reservationId: string,
    meta: { provider: string; model: string; route: ModelEgressRoute; tenantId?: string },
    signal?: AbortSignal,
  ): Promise<BudgetReservationReadback> {
    const cleanId = reservationId.trim();
    if (!cleanId || cleanId.includes('/') || cleanId.includes('..') || /[\u0000-\u001f\u007f]/u.test(cleanId)) {
      throw new ServiceUnavailable('Invalid budget reservation ID for readback', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_invalid_reservation_id', ...meta },
      });
    }
    const url = this.resolveTargetUrl(`/v1/budgets/reservations/${encodeURIComponent(cleanId)}`, meta);
    const tenantId = normalizeOptionalUuid(meta.tenantId) ?? this.defaultTenantId;
    const headers: Record<string, string> = {};
    if (tenantId) headers['x-mdn-agents-tenant-id'] = tenantId;
    const response = await this.sendHttpJson('GET', url, undefined, headers, meta, signal);
    const parsedJson = response.body.trim().length > 0 ? JSON.parse(response.body) : null;
    if (response.status !== 200) {
      const errBody = parseLedgerErrorBody(parsedJson);
      throw new ServiceUnavailable(errBody?.message ?? `Failed to read budget reservation (HTTP ${response.status})`, {
        retryable: response.status >= 500,
        details: {
          failClosed: true,
          reason: 'ledger_readback_failed',
          ledgerStatus: response.status,
          reservationId: cleanId,
          ...meta,
        },
      });
    }
    const parsed = budgetReservationReadbackSchema.parse(parsedJson);
    const rawResId = isPlainRecord(parsedJson) ? parsedJson.reservation_id : undefined;
    const hasRawTenant = isPlainRecord(parsedJson)
      && Object.prototype.hasOwnProperty.call(parsedJson, 'tenant_id')
      && parsedJson.tenant_id !== undefined;
    const rawTenant = hasRawTenant ? (parsedJson as Record<string, unknown>).tenant_id : undefined;
    const tenantMismatch = tenantId !== undefined
      ? (!hasRawTenant || typeof rawTenant !== 'string' || rawTenant !== tenantId)
      : (hasRawTenant && !isExactNonEmptyUnpaddedId(rawTenant));
    if (typeof rawResId !== 'string' || rawResId !== cleanId || parsed.reservation_id !== cleanId || tenantMismatch) {
      throw new ServiceUnavailable('Agents budget reservation readback returned padded, missing, or mismatched reservation_id or tenant_id', {
        retryable: false,
        details: {
          failClosed: true,
          reason: 'ledger_malformed_response',
          ledgerStatus: response.status,
          reservationId: cleanId,
          ...meta,
        },
      });
    }
    return parsed;
  }

  /**
   * Authoritative reservation readback (`GET /v1/budgets/reservations/{reservation_id}`), returning
   * a strict 3-state discriminated result:
   *   - `{ status: 'found', reservation }` (strictly validated `status`, boolean `provider_request_id_bound`,
   *     explicit `provider_request_id`, and complete terminal facts when `settled`/`released`)
   *   - `{ status: 'not_found' }`
   *   - `{ status: 'lookup_failed', errorCode, statusCode?, message }`
   *
   * Fail-closed rule: HTTP `404`/`405`/`501`/`401`/`403`/`429`/`5xx`, timeouts, network errors,
   * and incomplete/malformed payloads ALL return `lookup_failed` (NEVER treated as proven unbound!).
   */
  async getReservationById(
    tenantId: string | undefined,
    reservationId: string,
    meta: { provider?: string; model?: string; route?: ModelEgressRoute } = {},
    signal?: AbortSignal,
  ): Promise<BudgetReservationLookupResult> {
    const cleanId = reservationId.trim();
    if (!cleanId || cleanId.includes('/') || cleanId.includes('..') || /[\u0000-\u001f\u007f]/u.test(cleanId)) {
      return {
        status: 'lookup_failed',
        errorCode: 'reservation_lookup_invalid_id',
        message: 'Invalid reservation ID for authoritative reservation lookup',
      };
    }
    const effectiveTenantId = normalizeOptionalUuid(tenantId) ?? this.defaultTenantId;
    const reqMeta = {
      provider: meta.provider ?? 'unknown',
      model: meta.model ?? 'unknown',
      route: meta.route ?? ('compute_registry' as ModelEgressRoute),
      ...(effectiveTenantId ? { tenantId: effectiveTenantId } : {}),
    };
    const headers: Record<string, string> = {};
    if (effectiveTenantId) headers['x-mdn-agents-tenant-id'] = effectiveTenantId;

    try {
      if (signal?.aborted) {
        return {
          status: 'lookup_failed',
          errorCode: 'reservation_lookup_aborted',
          message: 'Authoritative reservation lookup aborted or timed out',
        };
      }
      const url = this.resolveTargetUrl(`/v1/budgets/reservations/${encodeURIComponent(cleanId)}`, reqMeta);
      const response = await this.sendHttpJson('GET', url, undefined, headers, reqMeta, signal);
      if (response.status !== 200) {
        return {
          status: 'lookup_failed',
          errorCode: `reservation_lookup_http_${response.status}`,
          statusCode: response.status,
          message: `Authoritative reservation lookup returned HTTP ${response.status}`,
        };
      }
      let parsedJson: unknown;
      try {
        parsedJson = response.body.trim().length > 0 ? JSON.parse(response.body) : null;
      } catch {
        return {
          status: 'lookup_failed',
          errorCode: 'reservation_lookup_malformed_response',
          statusCode: response.status,
          message: 'Authoritative reservation lookup returned malformed JSON',
        };
      }
      const parsed = parseAuthoritativeReservationReadback(parsedJson, cleanId, effectiveTenantId);
      if (!parsed.ok) {
        return {
          status: 'lookup_failed',
          errorCode: parsed.errorCode,
          statusCode: response.status,
          message: parsed.message,
        };
      }
      return { status: 'found', reservation: parsed.reservation };
    } catch (error) {
      const errorCode = error instanceof LedgerHttpTimeoutError
        ? 'reservation_lookup_timeout'
        : (error instanceof LedgerHttpRedirectError ? 'reservation_lookup_redirect_blocked' : 'reservation_lookup_transport_error');
      return {
        status: 'lookup_failed',
        errorCode,
        message: error instanceof Error ? error.message : String(error),
      };
    }
  }

  /**
   * Authoritative readback of a settled entry from `GET /v1/budgets/ledger` (supported by live
   * MDN-Agents). Queries `?reservation_id=...&limit=200` first, and if talking to an older
   * server/mock that ignores `reservation_id` or clamps page sizes (e.g., 100/page), paginates
   * dynamically via `next_cursor`/`cursor` (including following `next_cursor` across empty pages)
   * or `offset += entries.length` (capped at 25 pages).
   *
   * Returns a strict 3-state discriminated result so callers NEVER mistake HTTP `404`/`405`/`501`,
   * transient lookup errors (`503`, `429`, timeouts, transport/parse errors, `401`/`403`),
   * truncated pagination, or corrupt/incomplete target rows for a confirmed `not_found`:
   *   - `{ status: 'found', entry }`
   *   - `{ status: 'not_found' }` (explicit `200` exhausted with 0 matches and no `next_cursor`)
   *   - `{ status: 'lookup_failed', errorCode, statusCode?, message }`
   */
  async findLedgerEntryByReservation(
    reservationId: string,
    meta: {
      provider: string;
      model: string;
      route: ModelEgressRoute;
      tenantId?: string;
      expectedReserved?: ConsistentTokenCostAmounts;
    },
    signal?: AbortSignal,
  ): Promise<BudgetLedgerEntryLookupResult> {
    const cleanId = reservationId.trim();
    if (!cleanId || cleanId.includes('/') || cleanId.includes('..') || /[\u0000-\u001f\u007f]/u.test(cleanId)) {
      return {
        status: 'lookup_failed',
        errorCode: 'ledger_invalid_reservation_id',
        message: 'Invalid reservation ID for authoritative ledger lookup',
      };
    }
    const pageSize = 200;
    const maxPages = 25;
    const tenantId = normalizeOptionalUuid(meta.tenantId) ?? this.defaultTenantId;
    const headers: Record<string, string> = {};
    if (tenantId) headers['x-mdn-agents-tenant-id'] = tenantId;

    const seenEntryKeys = new Set<string>();
    const seenCursors = new Set<string>();
    let offset = 0;
    let cursor: string | null = null;
    let usedCursorPagination = false;
    let matchedEntry: BudgetLedgerEntryReadback | null = null;

    try {
      for (let page = 0; page < maxPages; page += 1) {
        if (signal?.aborted) {
          return {
            status: 'lookup_failed',
            errorCode: 'ledger_lookup_aborted',
            message: 'Authoritative ledger lookup aborted or timed out',
          };
        }
        const query = new URLSearchParams({
          reservation_id: cleanId,
          limit: String(pageSize),
        });
        if (cursor) {
          query.set('cursor', cursor);
        } else if (page > 0) {
          query.set('offset', String(offset));
        }
        const url = this.resolveTargetUrl(`/v1/budgets/ledger?${query.toString()}`, meta);
        const response = await this.sendHttpJson('GET', url, undefined, headers, meta, signal);
        if (response.status !== 200) {
          return {
            status: 'lookup_failed',
            errorCode: `ledger_lookup_http_${response.status}`,
            statusCode: response.status,
            message: `Authoritative ledger lookup returned HTTP ${response.status}`,
          };
        }
        let parsedJson: unknown;
        try {
          parsedJson = response.body.trim().length > 0 ? JSON.parse(response.body) : null;
        } catch {
          return {
            status: 'lookup_failed',
            errorCode: 'ledger_lookup_malformed_response',
            statusCode: response.status,
            message: 'Authoritative ledger lookup returned malformed JSON',
          };
        }
        if (!isPlainRecord(parsedJson)) {
          return {
            status: 'lookup_failed',
            errorCode: 'ledger_lookup_malformed_response',
            statusCode: response.status,
            message: 'Authoritative ledger lookup returned non-object payload',
          };
        }
        const payload = parsedJson as {
          tenant_id?: unknown;
          entries?: unknown;
          next_cursor?: unknown;
          cursor?: unknown;
          has_more?: unknown;
        };
        if (tenantId !== undefined) {
          if (
            !Object.prototype.hasOwnProperty.call(payload, 'tenant_id')
            || typeof payload.tenant_id !== 'string'
            || payload.tenant_id.length === 0
          ) {
            return {
              status: 'lookup_failed',
              errorCode: 'ledger_lookup_malformed_response',
              statusCode: response.status,
              message: 'Authoritative ledger lookup missing exact string tenant_id',
            };
          }
          if (payload.tenant_id !== tenantId) {
            return {
              status: 'lookup_failed',
              errorCode: 'ledger_lookup_tenant_mismatch',
              statusCode: response.status,
              message: 'Authoritative ledger lookup returned padded or mismatched tenant_id',
            };
          }
        } else if (Object.prototype.hasOwnProperty.call(payload, 'tenant_id') && payload.tenant_id !== undefined) {
          if (!isExactNonEmptyUnpaddedId(payload.tenant_id)) {
            return {
              status: 'lookup_failed',
              errorCode: 'ledger_lookup_malformed_response',
              statusCode: response.status,
              message: 'Authoritative ledger lookup returned invalid or padded tenant_id',
            };
          }
        }
        if (!Array.isArray(payload.entries)) {
          return {
            status: 'lookup_failed',
            errorCode: 'ledger_lookup_malformed_response',
            statusCode: response.status,
            message: 'Authoritative ledger lookup response missing entries array',
          };
        }
        if (payload.has_more !== undefined && typeof payload.has_more !== 'boolean') {
          return {
            status: 'lookup_failed',
            errorCode: 'ledger_lookup_malformed_response',
            statusCode: response.status,
            message: 'Authoritative ledger lookup response contains non-boolean has_more',
          };
        }
        if (
          (
            payload.next_cursor !== undefined
            && payload.next_cursor !== null
            && (typeof payload.next_cursor !== 'string' || payload.next_cursor.trim().length === 0)
          )
          || (
            payload.cursor !== undefined
            && payload.cursor !== null
            && (typeof payload.cursor !== 'string' || payload.cursor.trim().length === 0)
          )
        ) {
          return {
            status: 'lookup_failed',
            errorCode: 'ledger_lookup_malformed_response',
            statusCode: response.status,
            message: 'Authoritative ledger lookup response contains invalid or blank pagination cursor',
          };
        }
        const rawNextCursor = typeof payload.next_cursor === 'string'
          ? payload.next_cursor.trim()
          : (typeof payload.cursor === 'string' ? payload.cursor.trim() : null);
        if (payload.has_more === false && rawNextCursor !== null) {
          return {
            status: 'lookup_failed',
            errorCode: 'ledger_lookup_malformed_response',
            statusCode: response.status,
            message: 'Authoritative ledger lookup response returned contradictory has_more=false with non-empty next_cursor',
          };
        }
        if (rawNextCursor !== null || payload.next_cursor === null || payload.cursor === null) {
          usedCursorPagination = true;
        }

        const entries = payload.entries;
        if (entries.length === 0) {
          if (rawNextCursor) {
            if (seenCursors.has(rawNextCursor)) {
              return {
                status: 'lookup_failed',
                errorCode: 'ledger_lookup_truncated',
                statusCode: response.status,
                message: 'Authoritative ledger pagination repeated cursor on empty page without exhausting results',
              };
            }
            seenCursors.add(rawNextCursor);
            cursor = rawNextCursor;
            continue;
          }
          if (payload.has_more === true) {
            return {
              status: 'lookup_failed',
              errorCode: 'ledger_lookup_truncated',
              statusCode: response.status,
              message: 'Authoritative ledger pagination reported has_more=true on empty page without next_cursor',
            };
          }
          return matchedEntry ? { status: 'found', entry: matchedEntry } : { status: 'not_found' };
        }

        let newlySeen = 0;
        for (const raw of entries) {
          if (!isPlainRecord(raw)) {
            return {
              status: 'lookup_failed',
              errorCode: 'ledger_lookup_malformed_response',
              statusCode: response.status,
              message: 'Authoritative ledger lookup page contains non-object entry',
            };
          }
          const isCandidateReservationMatch = typeof raw.reservation_id === 'string'
            && (raw.reservation_id === cleanId || raw.reservation_id.trim() === cleanId);
          if (isCandidateReservationMatch) {
            if (raw.reservation_id !== cleanId) {
              return {
                status: 'lookup_failed',
                errorCode: 'ledger_lookup_malformed_response',
                statusCode: response.status,
                message: 'Authoritative ledger entry returned padded or mismatched reservation_id',
              };
            }
            if (tenantId !== undefined) {
              if (
                !Object.prototype.hasOwnProperty.call(raw, 'tenant_id')
                || typeof raw.tenant_id !== 'string'
                || raw.tenant_id.length === 0
              ) {
                return {
                  status: 'lookup_failed',
                  errorCode: 'ledger_lookup_corrupt_entry',
                  statusCode: response.status,
                  message: 'Authoritative ledger entry for reservation missing exact string tenant_id',
                };
              }
              if (raw.tenant_id !== tenantId) {
                return {
                  status: 'lookup_failed',
                  errorCode: 'ledger_lookup_tenant_mismatch',
                  statusCode: response.status,
                  message: 'Authoritative ledger entry for reservation returned padded or mismatched tenant_id',
                };
              }
            } else if (Object.prototype.hasOwnProperty.call(raw, 'tenant_id') && raw.tenant_id !== undefined) {
              if (!isExactNonEmptyUnpaddedId(raw.tenant_id)) {
                return {
                  status: 'lookup_failed',
                  errorCode: 'ledger_lookup_corrupt_entry',
                  statusCode: response.status,
                  message: 'Authoritative ledger entry for reservation returned invalid or padded tenant_id',
                };
              }
            }
            const parsedEntry = parseStrictLedgerEntryReadback(raw);
            if (
              !parsedEntry
              || parsedEntry.reservation_id !== cleanId
              || (tenantId !== undefined && parsedEntry.tenant_id !== tenantId)
            ) {
              return {
                status: 'lookup_failed',
                errorCode: 'ledger_lookup_corrupt_entry',
                statusCode: response.status,
                message: 'Authoritative ledger entry for reservation has incomplete or corrupt terminal facts',
              };
            }
            if (meta.expectedReserved) {
              const acctErr = validateTerminalAccountingFields(
                parsedEntry as Record<string, unknown>,
                {
                  input_tokens: parsedEntry.settled.input_tokens,
                  output_tokens: parsedEntry.settled.output_tokens,
                  total_tokens: parsedEntry.settled.input_tokens + parsedEntry.settled.output_tokens,
                  actual_cost_microusd: parsedEntry.settled.actual_cost_microusd,
                },
                meta.expectedReserved,
              );
              if (acctErr) {
                return {
                  status: 'lookup_failed',
                  errorCode: 'ledger_lookup_corrupt_entry',
                  statusCode: response.status,
                  message: acctErr,
                };
              }
            }
            if (matchedEntry === null) {
              matchedEntry = parsedEntry;
            } else if (!ledgerEntriesEquivalent(matchedEntry, parsedEntry)) {
              return {
                status: 'lookup_failed',
                errorCode: 'ledger_lookup_contradictory_entries',
                statusCode: response.status,
                message: 'Authoritative ledger lookup returned contradictory entries for the same reservation_id',
              };
            }
          }
          const dedupKey = (() => {
            if (typeof raw.ledger_entry_id === 'string' && raw.ledger_entry_id.length > 0) {
              return `${raw.ledger_entry_id}:${String(raw.reservation_id ?? '')}:${String(raw.tenant_id ?? '')}`;
            }
            try {
              return JSON.stringify(raw);
            } catch {
              return '';
            }
          })();
          if (dedupKey && !seenEntryKeys.has(dedupKey)) {
            seenEntryKeys.add(dedupKey);
            newlySeen += 1;
          }
        }

        // Server ignored offset/cursor and repeated already-seen entries without exhausting pages.
        if (newlySeen === 0) {
          return {
            status: 'lookup_failed',
            errorCode: 'ledger_lookup_truncated',
            statusCode: response.status,
            message: 'Authoritative ledger pagination repeated seen entries without exhausting results',
          };
        }

        if (rawNextCursor) {
          if (seenCursors.has(rawNextCursor)) {
            return {
              status: 'lookup_failed',
              errorCode: 'ledger_lookup_truncated',
              statusCode: response.status,
              message: 'Authoritative ledger pagination repeated cursor without exhausting results',
            };
          }
          seenCursors.add(rawNextCursor);
          cursor = rawNextCursor;
          continue;
        }

        if (payload.has_more === false) {
          return matchedEntry ? { status: 'found', entry: matchedEntry } : { status: 'not_found' };
        }
        if (usedCursorPagination) {
          if (payload.has_more === true) {
            return {
              status: 'lookup_failed',
              errorCode: 'ledger_lookup_truncated',
              statusCode: response.status,
              message: 'Authoritative ledger pagination reported has_more=true without next_cursor',
            };
          }
          return matchedEntry ? { status: 'found', entry: matchedEntry } : { status: 'not_found' };
        }
        // Offset pagination (no cursor): ALWAYS advance until explicit exhaustion
        // (`entries.length === 0` or `has_more === false`). Never stop early on clamped
        // or shrinking pages (e.g. size 1 or 200 -> 100); if maxPages is hit first, fail closed.
        offset += entries.length;
        cursor = null;
      }
      return {
        status: 'lookup_failed',
        errorCode: 'ledger_lookup_truncated',
        statusCode: 200,
        message: `Authoritative ledger lookup reached page cap (${maxPages} pages) without exhausting results`,
      };
    } catch (error) {
      const errorCode = error instanceof LedgerHttpTimeoutError
        ? 'ledger_lookup_timeout'
        : (error instanceof LedgerHttpRedirectError ? 'ledger_lookup_redirect_blocked' : 'ledger_lookup_transport_error');
      return {
        status: 'lookup_failed',
        errorCode,
        message: error instanceof Error ? error.message : String(error),
      };
    }
  }

  async findSettledLedgerEntry(
    reservationId: string,
    meta: { provider: string; model: string; route: ModelEgressRoute; tenantId?: string },
    signal?: AbortSignal,
  ): Promise<BudgetLedgerEntryReadback | null> {
    const result = await this.findLedgerEntryByReservation(reservationId, meta, signal);
    return result.status === 'found' ? result.entry : null;
  }
}

function parseCsvEnv(raw?: string): string[] | undefined {
  if (!raw) return undefined;
  const parts = raw.split(',').map(s => s.trim()).filter(Boolean);
  return parts.length > 0 ? parts : undefined;
}

/** Constructs an `AgentsBudgetLedgerClient` from `FOUNDRY_AGENTS_BUDGET_*` (or legacy `EIGOS_*`) env vars. */
export function configuredAgentsBudgetLedger(
  env: Record<string, string | undefined> = process.env,
): AgentsBudgetLedgerClient | undefined {
  const baseUrl = foundryEnv('AGENTS_BUDGET_URL', env)?.trim();
  if (!baseUrl) return undefined;
  const timeoutRaw = foundryEnv('AGENTS_BUDGET_TIMEOUT_MS', env);
  const leaseRaw = foundryEnv('AGENTS_BUDGET_LEASE_TTL_SECONDS', env);
  return new AgentsBudgetLedgerClient({
    baseUrl,
    authToken: foundryEnv('AGENTS_BUDGET_TOKEN', env),
    tenantId: foundryEnv('AGENTS_BUDGET_TENANT_ID', env) ?? foundryEnv('AGENTS_TENANT_ID', env),
    subject: foundryEnv('AGENTS_BUDGET_SUBJECT', env),
    timeoutMs: timeoutRaw ? Number(timeoutRaw) : undefined,
    leaseTtlSeconds: leaseRaw ? Number(leaseRaw) : undefined,
    allowPrivateHttp: foundryEnv('AGENTS_BUDGET_ALLOW_PRIVATE_HTTP', env) === 'true',
    allowedPrivateCidrs: parseCsvEnv(foundryEnv('AGENTS_BUDGET_ALLOWED_PRIVATE_CIDRS', env)),
    allowedPrivateHosts: parseCsvEnv(foundryEnv('AGENTS_BUDGET_ALLOWED_PRIVATE_HOSTS', env)),
  });
}
