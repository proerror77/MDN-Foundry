import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { existsSync } from 'node:fs';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { resolve } from 'node:path';
import { test, type TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import { createHostApp } from '../apps/gateway/host.js';
import { publicError } from '../apps/gateway/public-error.js';
import { createWorker } from '../apps/worker/start.js';
import { readConfig } from '../packages/core/config.js';
import {
  BudgetExceededError,
  Conflict,
  RateLimitedError,
  ServiceUnavailable,
  SourceReadFailure,
  TimeoutError,
  digest,
} from '../packages/core/identity.js';
import { ontologySchema } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { AgentsBudgetLedgerClient } from '../packages/runtime/agents-budget-ledger.js';
import { AiBudgetGate } from '../packages/runtime/ai-budget-gate.js';
import { OntologyAgent, type AgentDriver } from '../packages/runtime/agent.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation } from '../packages/runtime/automation.js';
import { ComponentModels } from '../packages/runtime/component-models.js';
import { ComputeRegistry } from '../packages/runtime/compute-registry.js';
import { ExecutionTrace } from '../packages/runtime/execution-trace.js';
import { Functions, type FunctionContext } from '../packages/runtime/functions.js';
import {
  ModelEgressGateway,
  OutcomeUnknownError,
  setModelClearance,
  type BudgetReconcileRequest,
  type BudgetReservationRequest,
} from '../packages/runtime/model-egress.js';
import { Objects } from '../packages/runtime/objects.js';
import { ProviderBudgetExceeded, ProviderResilience } from '../packages/runtime/provider-budgets.js';
import { Sources } from '../packages/runtime/sources.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import type { WorkflowLlm, WorkflowLlmDriver } from '../packages/runtime/workflow-llm.js';
import { fixture, principal } from './platform-fixture.js';

const DEV_TOKEN = 'wave1-f2-model-egress-dev-token-'.repeat(2);
const TENANT_UUID = '11111111-2222-4333-8444-555555555555';

async function readRequestBody(req: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  return Buffer.concat(chunks).toString('utf8');
}

type MockLedgerMode =
  | { kind: 'allow'; budgetMicrousd?: number }
  | { kind: 'budget_exceeded'; scopeLevel?: string }
  | { kind: 'kill_switch'; scopeLevel?: string }
  | { kind: 'rate_limited'; retryAfterSeconds?: number }
  | { kind: 'idempotency_conflict' }
  | { kind: 'http_error'; status: number; body?: string }
  | { kind: 'malformed_json' }
  | { kind: 'invalid_schema' }
  | { kind: 'hang'; delayMs: number };

type MockDispatchMode =
  | { kind: 'ok' }
  | { kind: 'http_error'; status: number; body?: string }
  | { kind: 'hang'; delayMs: number }
  | { kind: 'malformed_json' }
  | { kind: 'drop_after_commit' }
  | { kind: 'override_response'; payload: Record<string, unknown> };

type MockReconcileMode =
  | { kind: 'ok' }
  | { kind: 'http_error'; status: number }
  | { kind: 'hang'; delayMs: number }
  | { kind: 'drop_after_commit' }
  | { kind: 'drop_conflict_once'; remainingDrops: number }
  | { kind: 'reject_failed_unbilled_missing_proof' }
  | { kind: 'omit_settled_once'; remaining: number }
  | { kind: 'return_mismatched_reservation_id'; wrongReservationId: string; remaining: number }
  | { kind: 'return_zero_actual_billable_once'; remaining: number }
  | { kind: 'override_response_once'; payload: Record<string, unknown>; remaining: number }
  | { kind: 'gate_outcome_unknown'; failedUnbilledStatus?: 'settled' | 'released' }
  | {
      kind: 'delay_outcome_unknown';
      delayMs: number;
      matchErrorCode?: string;
      settleDelayMs?: number;
      failedUnbilledStatus?: 'settled' | 'released';
    };

type MockReservationGetMode =
  | {
      kind: 'enabled';
      useNestedActualSettled?: boolean;
      corruptTerminal?: boolean;
      overrideResponse?: Record<string, unknown>;
      beforeRespond?: (reservationId: string) => Promise<void>;
    }
  | { kind: 'http_error'; status: number }
  | { kind: 'malformed_json' };

type MockLedgerListMode =
  | { kind: 'disabled' }
  | { kind: 'http_error'; status: number }
  | {
      kind: 'enabled';
      ignoreReservationIdFilter?: boolean;
      ignoreOffset?: boolean;
      prependDummyEntries?: number;
      maxPageSize?: number;
      useCursor?: boolean;
      emptyFirstPageNextCursor?: string;
      repeatEmptyCursor?: string;
      rawEmptyPageNextCursor?: unknown;
      corruptTargetReservationId?: string;
      omitProviderRequestIdForReservationId?: string;
      zeroActualBillableForReservationId?: string;
      overrideResponse?: Record<string, unknown>;
      overrideHandler?: (parsedUrl: URL) => Record<string, unknown>;
    };

interface RecordedReservation {
  headers: IncomingMessage['headers'];
  body: BudgetReservationRequest;
  reservationId: string;
}

interface RecordedDispatch {
  reservationId: string;
  headers: IncomingMessage['headers'];
}

interface RecordedReconcile {
  reservationId: string;
  body: BudgetReconcileRequest;
  ledgerEntryId: string | null;
  status: 'settled' | 'released' | 'held_unknown' | 'expired_held_unknown';
}

interface MockReservationEntry {
  reservationId: string;
  idempotencyKey: string;
  reservedTokens: number;
  reservedMicrousd: number;
  expiresAtMs: number;
  status: 'reserved' | 'dispatched' | 'held_unknown' | 'expired_held_unknown' | 'settled' | 'released';
  reservedHeld: number;
  actualSettled: number;
  ledgerEntryId: string | null;
  settledPayloadDigest?: string;
  settledOutcome?: BudgetReconcileRequest['outcome'];
  settledActual?: BudgetReconcileRequest['actual'];
  settledErrorCode?: string | null;
  providerRequestId?: string | null;
  providerRequestIdBound: boolean;
}

async function startMockAgentsLedger(t: TestContext) {
  let mode: MockLedgerMode = { kind: 'allow' };
  let dispatchMode: MockDispatchMode = { kind: 'ok' };
  let reconcileMode: MockReconcileMode = { kind: 'ok' };
  let reservationGetMode: MockReservationGetMode = { kind: 'enabled' };
  let ledgerListMode: MockLedgerListMode = { kind: 'disabled' };
  let clockOffsetMs = 0;
  let remainingBudgetMicrousd = Number.POSITIVE_INFINITY;
  let reservationAttempts = 0;
  let reconcileAttempts = 0;
  const reservationGetRequests: string[] = [];
  const ledgerListRequests: string[] = [];
  const attemptWaiters: Array<{ target: number; resolve: () => void }> = [];
  const outcomeUnknownGateWaiters: Array<() => void> = [];
  const outcomeUnknownArrivalWaiters: Array<() => void> = [];
  let outcomeUnknownGateCount = 0;
  const reservations: RecordedReservation[] = [];
  const dispatches: RecordedDispatch[] = [];
  const reconciles: RecordedReconcile[] = [];
  const reconcileWireLog: Array<{
    reservationId: string;
    outcome: BudgetReconcileRequest['outcome'];
    provider_request_id: string | null;
    actual: BudgetReconcileRequest['actual'];
  }> = [];
  const activeReservations = new Map<string, MockReservationEntry>();
  const byIdempotencyKey = new Map<string, { reservationId: string; bodyDigest: string }>();

  const nowMs = () => Date.now() + clockOffsetMs;

  const sweepExpirations = () => {
    const current = nowMs();
    for (const entry of activeReservations.values()) {
      if (current <= entry.expiresAtMs) continue;
      if (entry.status === 'reserved') {
        // Un-dispatched lease expired before outbound send: safe to release hold.
        entry.status = 'released';
        remainingBudgetMicrousd += entry.reservedHeld;
        entry.reservedHeld = 0;
      } else if (entry.status === 'dispatched' || entry.status === 'held_unknown') {
        // Conservative hold invariant: dispatched or held_unknown NEVER auto-releases on expiry!
        entry.status = 'expired_held_unknown';
      }
    }
  };

  const recordReservationAttempt = () => {
    reservationAttempts += 1;
    for (let i = attemptWaiters.length - 1; i >= 0; i -= 1) {
      if (reservationAttempts >= attemptWaiters[i]!.target) {
        const waiter = attemptWaiters.splice(i, 1)[0]!;
        waiter.resolve();
      }
    }
  };

  const server = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    const url = req.url ?? '';
    const rawBody = await readRequestBody(req);
    sweepExpirations();

    if (req.method === 'POST' && url === '/v1/budgets/reservations') {
      recordReservationAttempt();
      if (mode.kind === 'hang') {
        await delay(mode.delayMs);
        if (!res.writableEnded) {
          res.writeHead(200, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ reservation_id: 'too-late' }));
        }
        return;
      }
      if (mode.kind === 'http_error') {
        res.writeHead(mode.status, { 'content-type': 'application/json' });
        res.end(mode.body ?? JSON.stringify({ error: { code: 'UPSTREAM_ERROR', message: `Injected HTTP ${mode.status}` } }));
        return;
      }
      if (mode.kind === 'malformed_json') {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end('{not-valid-json');
        return;
      }
      if (mode.kind === 'invalid_schema') {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ status: 'reserved', missing_reservation_id: true }));
        return;
      }
      if (mode.kind === 'budget_exceeded') {
        res.writeHead(429, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          error: {
            code: 'BUDGET_EXCEEDED',
            reason: 'budget_exhausted',
            scope_level: mode.scopeLevel ?? 'tenant',
            retryable: false,
            message: 'Tenant monthly token budget exhausted',
          },
        }));
        return;
      }
      if (mode.kind === 'kill_switch') {
        res.writeHead(403, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          error: {
            code: 'KILL_SWITCH_ACTIVE',
            reason: 'kill_switch_active',
            scope_level: mode.scopeLevel ?? 'global',
            retryable: false,
            message: 'Global AI egress kill switch active',
          },
        }));
        return;
      }
      if (mode.kind === 'rate_limited') {
        res.writeHead(429, {
          'content-type': 'application/json',
          'retry-after': String(mode.retryAfterSeconds ?? 11),
        });
        res.end(JSON.stringify({
          error: {
            code: 'RATE_LIMITED',
            retryable: true,
            retry_after_seconds: mode.retryAfterSeconds ?? 11,
            scope_level: 'tenant',
            message: 'Ledger rate limit exceeded',
          },
        }));
        return;
      }
      if (mode.kind === 'idempotency_conflict') {
        res.writeHead(409, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          error: {
            code: 'IDEMPOTENCY_CONFLICT',
            retryable: false,
            message: 'Idempotency key already bound to different reservation parameters',
          },
        }));
        return;
      }

      const body = JSON.parse(rawBody) as BudgetReservationRequest;
      const bodyDigest = digest(body);
      const existing = byIdempotencyKey.get(body.idempotency_key);
      if (existing) {
        if (existing.bodyDigest !== bodyDigest) {
          res.writeHead(409, { 'content-type': 'application/json' });
          res.end(JSON.stringify({
            error: { code: 'IDEMPOTENCY_CONFLICT', retryable: false, message: 'Idempotency payload mismatch' },
          }));
          return;
        }
        const entry = activeReservations.get(existing.reservationId)!;
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          reservation_id: existing.reservationId,
          status: entry.status,
          replayed: true,
          expires_at: new Date(entry.expiresAtMs).toISOString(),
          reserved: {
            tokens: entry.reservedTokens,
            cost_microusd: entry.reservedMicrousd,
          },
          reserved_held: entry.reservedHeld,
          actual_settled: entry.actualSettled,
        }));
        return;
      }

      const estimatedCost = Math.max(1, body.estimate.estimated_cost_microusd || 1);
      if (remainingBudgetMicrousd < estimatedCost) {
        res.writeHead(429, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          error: {
            code: 'BUDGET_EXCEEDED',
            reason: 'budget_exhausted',
            scope_level: 'tenant',
            retryable: false,
            message: 'Insufficient remaining tenant budget for reservation',
          },
        }));
        return;
      }

      remainingBudgetMicrousd -= estimatedCost;
      const reservationId = `res_${randomUUID()}`;
      const expiresAtMs = nowMs() + body.lease_ttl_seconds * 1000;
      const reservedTokens = body.estimate.input_tokens + body.estimate.max_output_tokens;
      byIdempotencyKey.set(body.idempotency_key, { reservationId, bodyDigest });
      activeReservations.set(reservationId, {
        reservationId,
        idempotencyKey: body.idempotency_key,
        reservedTokens,
        reservedMicrousd: estimatedCost,
        expiresAtMs,
        status: 'reserved',
        reservedHeld: estimatedCost,
        actualSettled: 0,
        ledgerEntryId: null,
        providerRequestId: null,
        providerRequestIdBound: false,
      });
      reservations.push({ headers: req.headers, body, reservationId });

      res.writeHead(201, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        reservation_id: reservationId,
        status: 'reserved',
        replayed: false,
        expires_at: new Date(expiresAtMs).toISOString(),
        reserved: {
          tokens: reservedTokens,
          cost_microusd: estimatedCost,
        },
      }));
      return;
    }

    const dispatchMatch = /^\/v1\/budgets\/reservations\/([^/]+)\/dispatch$/.exec(url);
    if (req.method === 'POST' && dispatchMatch) {
      const reservationId = decodeURIComponent(dispatchMatch[1]!);
      if (dispatchMode.kind === 'hang') {
        await delay(dispatchMode.delayMs);
        if (!res.writableEnded) {
          res.writeHead(200, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ reservation_id: reservationId, status: 'dispatched' }));
        }
        return;
      }
      if (dispatchMode.kind === 'http_error') {
        res.writeHead(dispatchMode.status, { 'content-type': 'application/json' });
        res.end(dispatchMode.body ?? JSON.stringify({ error: { code: 'DISPATCH_FENCE_ERROR', message: `Injected dispatch HTTP ${dispatchMode.status}` } }));
        return;
      }
      if (dispatchMode.kind === 'malformed_json') {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end('{bad-dispatch-json');
        return;
      }
      if (dispatchMode.kind === 'override_response') {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify(dispatchMode.payload));
        return;
      }
      const entry = activeReservations.get(reservationId);
      if (!entry) {
        res.writeHead(404, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { code: 'NOT_FOUND', message: 'Reservation not found' } }));
        return;
      }
      if (entry.status === 'settled' || entry.status === 'released') {
        res.writeHead(409, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { code: 'DISPATCH_CONFLICT', retryable: false, message: 'Reservation already terminal' } }));
        return;
      }
      const replayed = entry.status !== 'reserved';
      if (entry.status === 'reserved') {
        entry.status = 'dispatched';
      }
      dispatches.push({ reservationId, headers: req.headers });
      if (dispatchMode.kind === 'drop_after_commit') {
        res.socket?.destroy();
        return;
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        reservation_id: reservationId,
        status: entry.status,
        replayed,
        dispatched_at: new Date(nowMs()).toISOString(),
      }));
      return;
    }

    const getMatch = /^\/v1\/budgets\/reservations\/([^/]+)$/.exec(url);
    if (req.method === 'GET' && getMatch) {
      reservationGetRequests.push(url);
      if (reservationGetMode.kind === 'http_error') {
        res.writeHead(reservationGetMode.status, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { code: 'RESERVATION_GET_ERROR', message: `Injected HTTP ${reservationGetMode.status}` } }));
        return;
      }
      if (reservationGetMode.kind === 'malformed_json') {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end('{corrupt-reservation');
        return;
      }
      const reservationId = decodeURIComponent(getMatch[1]!);
      if (reservationGetMode.beforeRespond) {
        await reservationGetMode.beforeRespond(reservationId);
      }
      if (reservationGetMode.overrideResponse) {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify(reservationGetMode.overrideResponse));
        return;
      }
      const entry = activeReservations.get(reservationId);
      if (!entry) {
        res.writeHead(404, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { code: 'NOT_FOUND', message: 'Reservation not found' } }));
        return;
      }
      const isTerminal = entry.status === 'settled' || entry.status === 'released';
      const settledInput = entry.settledActual?.input_tokens ?? 0;
      const settledOutput = entry.settledActual?.output_tokens ?? 0;
      const settledCost = entry.actualSettled;
      const terminalFields = !isTerminal
        ? {}
        : (reservationGetMode.corruptTerminal
          ? { settled_outcome: entry.settledOutcome ?? 'failed', ledger_entry_id: entry.ledgerEntryId }
          : (reservationGetMode.useNestedActualSettled
            ? {
                settled_outcome: entry.settledOutcome ?? 'succeeded',
                ledger_entry_id: entry.ledgerEntryId,
                actual_settled: {
                  input_tokens: settledInput,
                  output_tokens: settledOutput,
                  total_tokens: settledInput + settledOutput,
                  actual_cost_microusd: settledCost,
                },
                reserved_original: {
                  tokens: entry.reservedTokens,
                  cost_microusd: entry.reservedMicrousd,
                },
              }
            : {
                settled_outcome: entry.settledOutcome ?? 'succeeded',
                ledger_entry_id: entry.ledgerEntryId,
                actual_input_tokens: settledInput,
                actual_output_tokens: settledOutput,
                actual_cost_microusd: settledCost,
                actual_settled: settledCost,
              }));
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        reservation_id: entry.reservationId,
        idempotency_key: entry.idempotencyKey,
        tenant_id: TENANT_UUID,
        status: entry.status,
        expires_at: new Date(entry.expiresAtMs).toISOString(),
        reserved_held: entry.reservedHeld,
        reserved_tokens: entry.reservedTokens,
        reserved_cost_microusd: entry.reservedMicrousd,
        ...(!isTerminal ? { actual_settled: entry.actualSettled, ledger_entry_id: entry.ledgerEntryId } : {}),
        provider_request_id: entry.providerRequestId ?? null,
        provider_request_id_bound: entry.providerRequestIdBound,
        error_code: entry.settledErrorCode ?? null,
        ...terminalFields,
      }));
      return;
    }

    if (req.method === 'GET' && url.startsWith('/v1/budgets/ledger')) {
      ledgerListRequests.push(url);
      if (ledgerListMode.kind === 'http_error') {
        res.writeHead(ledgerListMode.status, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { code: 'LEDGER_LIST_UNAVAILABLE', message: `Injected HTTP ${ledgerListMode.status}` } }));
        return;
      }
      if (ledgerListMode.kind !== 'enabled') {
        res.writeHead(404, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { code: 'NOT_FOUND', message: 'Ledger list disabled on mock' } }));
        return;
      }
      const parsedUrl = new URL(url, 'http://127.0.0.1');
      if (ledgerListMode.overrideHandler) {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify(ledgerListMode.overrideHandler(parsedUrl)));
        return;
      }
      if (ledgerListMode.overrideResponse) {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify(ledgerListMode.overrideResponse));
        return;
      }
      const incomingCursor = parsedUrl.searchParams.get('cursor');
      if (Object.prototype.hasOwnProperty.call(ledgerListMode, 'rawEmptyPageNextCursor')) {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ tenant_id: TENANT_UUID, entries: [], next_cursor: ledgerListMode.rawEmptyPageNextCursor }));
        return;
      }
      if (ledgerListMode.repeatEmptyCursor) {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ tenant_id: TENANT_UUID, entries: [], next_cursor: ledgerListMode.repeatEmptyCursor }));
        return;
      }
      if (ledgerListMode.emptyFirstPageNextCursor && !incomingCursor && !parsedUrl.searchParams.get('offset')) {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ tenant_id: TENANT_UUID, entries: [], next_cursor: ledgerListMode.emptyFirstPageNextCursor }));
        return;
      }
      const filterReservationId = parsedUrl.searchParams.get('reservation_id');
      const requestedLimit = Math.max(1, Math.min(200, Number(parsedUrl.searchParams.get('limit') ?? '200') || 200));
      const limit = ledgerListMode.maxPageSize ? Math.min(requestedLimit, ledgerListMode.maxPageSize) : requestedLimit;
      const rawOffset = incomingCursor
        ? Number(incomingCursor.replace(/^offset:/, '')) || 0
        : (Number(parsedUrl.searchParams.get('offset') ?? '0') || 0);
      const effectiveOffset = ledgerListMode.ignoreOffset ? 0 : Math.max(0, rawOffset);

      const allEntries: Array<Record<string, unknown>> = [];
      const dummyCount = ledgerListMode.prependDummyEntries ?? 0;
      for (let i = 0; i < dummyCount; i += 1) {
        allEntries.push({
          ledger_entry_id: `le_dummy_${String(i).padStart(4, '0')}`,
          reservation_id: `res_dummy_${String(i).padStart(4, '0')}`,
          tenant_id: TENANT_UUID,
          outcome: 'succeeded',
          settled: { input_tokens: 1, output_tokens: 1, actual_cost_microusd: 1 },
          provider_request_id: `dummy-req-${i}`,
          error_code: null,
        });
      }
      for (const item of activeReservations.values()) {
        if ((item.status === 'settled' || item.status === 'released') && item.ledgerEntryId) {
          if (ledgerListMode.corruptTargetReservationId && item.reservationId === ledgerListMode.corruptTargetReservationId) {
            allEntries.push({
              ledger_entry_id: item.ledgerEntryId,
              reservation_id: item.reservationId,
              tenant_id: TENANT_UUID,
              outcome: item.settledOutcome ?? 'failed',
              // Deliberately omit `settled` to verify fail-closed corrupt-row detection!
              provider_request_id: item.providerRequestId ?? null,
              error_code: item.settledErrorCode ?? null,
            });
          } else {
            const row: Record<string, unknown> = {
              ledger_entry_id: item.ledgerEntryId,
              reservation_id: item.reservationId,
              tenant_id: TENANT_UUID,
              outcome: item.settledOutcome ?? 'succeeded',
              settled: ledgerListMode.zeroActualBillableForReservationId === item.reservationId
                ? { input_tokens: 0, output_tokens: 0, total_tokens: 0, actual_cost_microusd: 0 }
                : (item.settledActual ?? { input_tokens: 0, output_tokens: 0, actual_cost_microusd: item.actualSettled }),
              reserved: { tokens: item.reservedTokens, cost_microusd: item.reservedMicrousd },
              error_code: item.settledErrorCode ?? null,
            };
            if (ledgerListMode.omitProviderRequestIdForReservationId !== item.reservationId) {
              row.provider_request_id = item.providerRequestId ?? null;
            }
            allEntries.push(row);
          }
        }
      }
      const corruptTargetId = ledgerListMode.corruptTargetReservationId;
      if (
        corruptTargetId
        && !allEntries.some(e => e.reservation_id === corruptTargetId)
      ) {
        allEntries.push({
          ledger_entry_id: `le_corrupt_${randomUUID().slice(0, 8)}`,
          reservation_id: corruptTargetId,
          tenant_id: TENANT_UUID,
          outcome: 'failed',
          // Deliberately omit `settled` to verify fail-closed corrupt-row detection!
          provider_request_id: 'X',
          error_code: 'corrupt_row',
        });
      }
      const filtered = (!ledgerListMode.ignoreReservationIdFilter && filterReservationId)
        ? allEntries.filter(e => e.reservation_id === filterReservationId)
        : allEntries;
      const pageEntries = filtered.slice(effectiveOffset, effectiveOffset + limit);
      const nextOffset = effectiveOffset + pageEntries.length;
      const nextCursor = ledgerListMode.useCursor && nextOffset < filtered.length
        ? `offset:${nextOffset}`
        : null;
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        tenant_id: TENANT_UUID,
        entries: pageEntries,
        ...(nextCursor ? { next_cursor: nextCursor } : {}),
      }));
      return;
    }

    const reconcileMatch = /^\/v1\/budgets\/reservations\/([^/]+)\/reconcile$/.exec(url);
    if (req.method === 'POST' && reconcileMatch) {
      reconcileAttempts += 1;
      const reservationId = decodeURIComponent(reconcileMatch[1]!);
      if (reconcileMode.kind === 'hang') {
        await delay(reconcileMode.delayMs);
        if (!res.writableEnded) {
          res.writeHead(504, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: { code: 'TIMEOUT', message: 'Reconcile timed out' } }));
        }
        return;
      }
      if (reconcileMode.kind === 'http_error') {
        res.writeHead(reconcileMode.status, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { code: 'RECONCILE_ERROR', message: `Injected reconcile HTTP ${reconcileMode.status}` } }));
        return;
      }
      const entry = activeReservations.get(reservationId);
      if (!entry) {
        res.writeHead(404, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { code: 'NOT_FOUND', message: 'Reservation not found' } }));
        return;
      }
      const body = JSON.parse(rawBody) as BudgetReconcileRequest;
      reconcileWireLog.push({
        reservationId,
        outcome: body.outcome,
        provider_request_id: body.provider_request_id ?? null,
        actual: body.actual,
      });
      const settlementSig = digest({ outcome: body.outcome, actual: body.actual });
      const incomingProviderReqId = body.provider_request_id ?? null;

      if (reconcileMode.kind === 'override_response_once' && reconcileMode.remaining > 0) {
        reconcileMode.remaining -= 1;
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify(reconcileMode.payload));
        return;
      }

      if (entry.status === 'settled' || entry.status === 'released') {
        const existingProviderReqId = entry.providerRequestId ?? null;
        const providerIdConflict =
          (existingProviderReqId !== null && incomingProviderReqId !== null && existingProviderReqId !== incomingProviderReqId)
          || (existingProviderReqId === null && incomingProviderReqId !== null);
        if (entry.settledPayloadDigest !== settlementSig || providerIdConflict) {
          if (reconcileMode.kind === 'drop_conflict_once' && reconcileMode.remainingDrops > 0) {
            reconcileMode.remainingDrops -= 1;
            res.socket?.destroy();
            return;
          }
          res.writeHead(409, { 'content-type': 'application/json' });
          res.end(JSON.stringify({
            error: {
              code: 'RECONCILE_CONFLICT',
              retryable: false,
              message: 'Reservation already settled with conflicting outcome, actuals, or provider_request_id',
            },
          }));
          return;
        }
        const settledInput = entry.settledActual?.input_tokens ?? 0;
        const settledOutput = entry.settledActual?.output_tokens ?? 0;
        const settledTotal = settledInput + settledOutput;
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          ledger_entry_id: entry.ledgerEntryId,
          reservation_id: reservationId,
          status: entry.status,
          outcome: entry.settledOutcome,
          replayed: true,
          settled: {
            tokens: settledTotal,
            input_tokens: settledInput,
            output_tokens: settledOutput,
            total_tokens: settledTotal,
            cost_microusd: entry.actualSettled,
            actual_cost_microusd: entry.actualSettled,
          },
          released: {
            tokens: Math.max(0, entry.reservedTokens - settledTotal),
            cost_microusd: Math.max(0, entry.reservedMicrousd - entry.actualSettled),
          },
          reserved_held: 0,
          actual_settled: entry.actualSettled,
        }));
        return;
      }

      if (reconcileMode.kind === 'reject_failed_unbilled_missing_proof' && body.outcome === 'failed_unbilled') {
        res.writeHead(422, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          error: {
            code: 'UNBILLED_PROOF_REQUIRED',
            retryable: false,
            message: 'failed_unbilled settlement requires verifiable zero-usage proof',
          },
        }));
        return;
      }

      if (reconcileMode.kind === 'omit_settled_once' && reconcileMode.remaining > 0 && body.outcome !== 'outcome_unknown') {
        reconcileMode.remaining -= 1;
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          ledger_entry_id: `le_incomplete_${randomUUID().slice(0, 8)}`,
          reservation_id: reservationId,
          status: 'settled',
          outcome: body.outcome,
          replayed: false,
        }));
        return;
      }

      if (reconcileMode.kind === 'return_mismatched_reservation_id' && reconcileMode.remaining > 0) {
        reconcileMode.remaining -= 1;
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          ledger_entry_id: `le_mismatch_${randomUUID().slice(0, 8)}`,
          reservation_id: reconcileMode.wrongReservationId,
          status: 'settled',
          outcome: body.outcome === 'outcome_unknown' ? 'succeeded' : body.outcome,
          replayed: false,
          settled: {
            tokens: 40,
            input_tokens: 17,
            output_tokens: 23,
            total_tokens: 40,
            cost_microusd: 88,
            actual_cost_microusd: 88,
          },
          released: { tokens: 60, cost_microusd: 224 },
          reserved_held: 0,
          actual_settled: 88,
        }));
        return;
      }

      if (reconcileMode.kind === 'return_zero_actual_billable_once' && reconcileMode.remaining > 0) {
        reconcileMode.remaining -= 1;
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          ledger_entry_id: `le_zero_billable_${randomUUID().slice(0, 8)}`,
          reservation_id: reservationId,
          status: 'settled',
          outcome: body.outcome === 'canceled' ? 'canceled' : 'failed',
          replayed: false,
          settled: {
            tokens: 0,
            input_tokens: 0,
            output_tokens: 0,
            total_tokens: 0,
            cost_microusd: 0,
            actual_cost_microusd: 0,
          },
          released: { tokens: entry.reservedTokens, cost_microusd: entry.reservedMicrousd },
          reserved_held: 0,
          actual_settled: 0,
        }));
        return;
      }

      if (
        entry.providerRequestId !== undefined
        && entry.providerRequestId !== null
        && incomingProviderReqId !== null
        && entry.providerRequestId !== incomingProviderReqId
      ) {
        res.writeHead(409, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          error: {
            code: 'RECONCILE_CONFLICT',
            retryable: false,
            message: 'provider_request_id is immutable once bound on the reservation',
          },
        }));
        return;
      }

      // Hardened ledger invariant: `unsent` is strictly FORBIDDEN (409) once reservation left `reserved`!
      if (body.outcome === 'unsent' && entry.status !== 'reserved') {
        res.writeHead(409, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          error: {
            code: 'RECONCILE_CONFLICT',
            retryable: false,
            message: `Cannot reconcile reservation in status '${entry.status}' as unsent`,
          },
        }));
        return;
      }

      if (body.outcome === 'outcome_unknown') {
        const replayed = entry.status === 'held_unknown' || entry.status === 'expired_held_unknown';
        if (entry.status !== 'expired_held_unknown') {
          entry.status = 'held_unknown';
        }
        if (body.provider_request_id !== undefined && body.provider_request_id !== null) {
          entry.providerRequestId = body.provider_request_id;
          entry.providerRequestIdBound = true;
        }
        // Conservative hold: 100% of reserved estimate remains held (`reservedHeld` unchanged, `remainingBudget` unchanged).
        const record: RecordedReconcile = { reservationId, body, ledgerEntryId: null, status: entry.status };
        reconciles.push(record);
        if (reconcileMode.kind === 'drop_after_commit') {
          res.socket?.destroy();
          return;
        }
        const payload = JSON.stringify({
          ledger_entry_id: null,
          reservation_id: reservationId,
          status: entry.status,
          outcome: 'outcome_unknown',
          replayed,
          held: {
            tokens: entry.reservedTokens,
            cost_microusd: entry.reservedHeld,
          },
          settled: { tokens: 0, cost_microusd: 0 },
          released: { tokens: 0, cost_microusd: 0 },
          reserved_held: entry.reservedHeld,
          actual_settled: 0,
        });
        if (reconcileMode.kind === 'gate_outcome_unknown') {
          outcomeUnknownGateCount += 1;
          while (outcomeUnknownArrivalWaiters.length > 0) {
            outcomeUnknownArrivalWaiters.shift()!();
          }
          await new Promise<void>(resolveGate => {
            outcomeUnknownGateWaiters.push(resolveGate);
          });
        } else if (
          reconcileMode.kind === 'delay_outcome_unknown'
          && (!reconcileMode.matchErrorCode || body.error_code === reconcileMode.matchErrorCode)
        ) {
          await delay(reconcileMode.delayMs);
        }
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(payload);
        return;
      }

      const isBillable = body.outcome === 'succeeded' || body.outcome === 'failed' || body.outcome === 'canceled';
      const settledInput = isBillable ? body.actual.input_tokens : 0;
      const settledOutput = isBillable ? body.actual.output_tokens : 0;
      const settledTotal = settledInput + settledOutput;
      const settledCost = isBillable ? body.actual.actual_cost_microusd : 0;
      const releasedTokens = Math.max(0, entry.reservedTokens - settledTotal);
      const releasedCost = Math.max(0, entry.reservedHeld - settledCost);
      const extraCharge = Math.max(0, settledCost - entry.reservedHeld);
      remainingBudgetMicrousd = remainingBudgetMicrousd + releasedCost - extraCharge;
      const terminalStatus: 'settled' | 'released' =
        body.outcome === 'failed_unbilled'
        && (
          (reconcileMode.kind === 'delay_outcome_unknown' && reconcileMode.failedUnbilledStatus === 'released')
          || (reconcileMode.kind === 'gate_outcome_unknown' && reconcileMode.failedUnbilledStatus === 'released')
        )
          ? 'released'
          : 'settled';
      const ledgerEntryId = `le_${randomUUID()}`;
      entry.status = terminalStatus;
      entry.reservedHeld = 0;
      entry.actualSettled = settledCost;
      entry.ledgerEntryId = ledgerEntryId;
      entry.settledPayloadDigest = settlementSig;
      entry.settledOutcome = body.outcome;
      entry.settledActual = {
        input_tokens: settledInput,
        output_tokens: settledOutput,
        actual_cost_microusd: settledCost,
      };
      entry.settledErrorCode = body.error_code ?? null;
      if (body.provider_request_id !== undefined && body.provider_request_id !== null) {
        entry.providerRequestId = body.provider_request_id;
      }
      entry.providerRequestIdBound = true;

      const record: RecordedReconcile = { reservationId, body, ledgerEntryId, status: terminalStatus };
      reconciles.push(record);
      if (reconcileMode.kind === 'drop_after_commit') {
        res.socket?.destroy();
        return;
      }
      const settlePayload = JSON.stringify({
        ledger_entry_id: ledgerEntryId,
        reservation_id: reservationId,
        status: terminalStatus,
        outcome: body.outcome,
        replayed: false,
        settled: {
          tokens: settledTotal,
          input_tokens: settledInput,
          output_tokens: settledOutput,
          total_tokens: settledTotal,
          cost_microusd: settledCost,
          actual_cost_microusd: settledCost,
        },
        released: {
          tokens: releasedTokens,
          cost_microusd: releasedCost,
        },
        reserved_held: 0,
        actual_settled: settledCost,
      });
      if (reconcileMode.kind === 'delay_outcome_unknown' && reconcileMode.settleDelayMs) {
        await delay(reconcileMode.settleDelayMs);
      }

      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(settlePayload);
      return;
    }

    res.writeHead(404, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: { code: 'NOT_FOUND', message: 'Unknown mock ledger route' } }));
  });

  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolveClose => {
    while (outcomeUnknownGateWaiters.length > 0) {
      outcomeUnknownGateWaiters.shift()!();
    }
    server.close(() => resolveClose());
    server.closeAllConnections?.();
  }));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  return {
    baseUrl,
    reservations,
    dispatches,
    reconciles,
    reconcileWireLog,
    reservationGetRequests,
    ledgerListRequests,
    setMode(next: MockLedgerMode) {
      mode = next;
      if (next.kind === 'allow') {
        remainingBudgetMicrousd = next.budgetMicrousd ?? Number.POSITIVE_INFINITY;
      }
    },
    setDispatchMode(next: MockDispatchMode) {
      dispatchMode = next;
    },
    setReconcileMode(next: MockReconcileMode) {
      reconcileMode = next;
      if (next.kind !== 'gate_outcome_unknown') {
        while (outcomeUnknownGateWaiters.length > 0) {
          outcomeUnknownGateWaiters.shift()!();
        }
      }
    },
    waitForGatedOutcomeUnknown(expectedCount = outcomeUnknownGateCount + 1, timeoutMs = 5000): Promise<void> {
      if (outcomeUnknownGateCount >= expectedCount) return Promise.resolve();
      return new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => {
          reject(new Error(`Timed out waiting for gated outcome_unknown #${expectedCount} (saw ${outcomeUnknownGateCount})`));
        }, timeoutMs);
        const check = () => {
          if (outcomeUnknownGateCount >= expectedCount) {
            clearTimeout(timer);
            resolve();
          } else {
            outcomeUnknownArrivalWaiters.push(check);
          }
        };
        outcomeUnknownArrivalWaiters.push(check);
      });
    },
    releaseGatedOutcomeUnknown() {
      while (outcomeUnknownGateWaiters.length > 0) {
        outcomeUnknownGateWaiters.shift()!();
      }
    },
    gatedOutcomeUnknownCount: () => outcomeUnknownGateCount,
    setReservationGetMode(next: MockReservationGetMode) {
      reservationGetMode = next;
    },
    setLedgerListMode(next: MockLedgerListMode) {
      ledgerListMode = next;
    },
    advanceTimeMs(ms: number) {
      clockOffsetMs += ms;
      sweepExpirations();
    },
    getReservationState(reservationId: string) {
      sweepExpirations();
      return activeReservations.get(reservationId);
    },
    resetCounts() {
      reservationAttempts = 0;
      reconcileAttempts = 0;
      clockOffsetMs = 0;
      reservations.length = 0;
      dispatches.length = 0;
      reconciles.length = 0;
      reconcileWireLog.length = 0;
      reservationGetRequests.length = 0;
      ledgerListRequests.length = 0;
      activeReservations.clear();
      byIdempotencyKey.clear();
      remainingBudgetMicrousd = Number.POSITIVE_INFINITY;
      mode = { kind: 'allow' };
      dispatchMode = { kind: 'ok' };
      reconcileMode = { kind: 'ok' };
      reservationGetMode = { kind: 'enabled' };
      ledgerListMode = { kind: 'disabled' };
    },
    reservationAttemptCount: () => reservationAttempts,
    reconcileAttemptCount: () => reconcileAttempts,
    waitForReservationAttempts(target: number, timeoutMs = 5000): Promise<void> {
      if (reservationAttempts >= target) return Promise.resolve();
      return new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => {
          reject(new Error(`Timed out waiting for ${target} reservation attempts (saw ${reservationAttempts})`));
        }, timeoutMs);
        attemptWaiters.push({
          target,
          resolve: () => {
            clearTimeout(timer);
            resolve();
          },
        });
      });
    },
    remainingBudget: () => {
      sweepExpirations();
      return remainingBudgetMicrousd;
    },
  };
}

type MockProviderMode =
  | { kind: 'ok'; delayMs?: number; gate?: Promise<void> }
  | { kind: 'http_error'; status: number }
  | { kind: 'hang'; delayMs: number }
  | { kind: 'disconnect_after_headers' }
  | { kind: 'disconnect_after_accept' };

async function startMockModelProvider(t: TestContext) {
  let mode: MockProviderMode = { kind: 'ok' };
  const requests: Array<{ path: string; body: unknown }> = [];

  const server = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    const url = req.url ?? '/';
    const rawBody = await readRequestBody(req);
    let parsedBody: unknown = rawBody;
    try { parsedBody = rawBody ? JSON.parse(rawBody) : null; } catch { /* keep string */ }
    requests.push({ path: url, body: parsedBody });

    if (mode.kind === 'disconnect_after_accept') {
      res.socket?.destroy();
      return;
    }
    if (mode.kind === 'disconnect_after_headers') {
      if (url === '/v1/chat/completions') {
        res.writeHead(200, {
          'content-type': 'text/event-stream; charset=utf-8',
          'x-request-id': `prov_drop_${requests.length}`,
        });
        res.write(`data: ${JSON.stringify({ choices: [{ delta: { content: 'partial-' } }] })}\n\n`);
      } else {
        res.writeHead(200, {
          'content-type': 'application/json',
          'x-request-id': `prov_drop_${requests.length}`,
          'content-length': '2048',
        });
        res.write('{"partial":true');
      }
      await delay(15);
      res.socket?.destroy();
      return;
    }
    if (mode.kind === 'hang') {
      await delay(mode.delayMs);
      if (!res.writableEnded) {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: true }));
      }
      return;
    }
    if (mode.kind === 'http_error') {
      res.writeHead(mode.status, { 'content-type': 'application/json', 'x-request-id': `prov_err_${requests.length}` });
      res.end(JSON.stringify({ error: `Provider failure ${mode.status}` }));
      return;
    }
    if (mode.delayMs) {
      await delay(mode.delayMs);
    }
    if (mode.gate) {
      await mode.gate;
    }

    if (url === '/compute/infer') {
      res.writeHead(200, {
        'content-type': 'application/json',
        'x-request-id': `prov_compute_${requests.length}`,
      });
      res.end(JSON.stringify({
        score: 0.91,
        label: 'approved',
        usage: { input_tokens: 42, output_tokens: 18, actual_cost_microusd: 150 },
      }));
      return;
    }

    if (url === '/v1/chat/completions') {
      res.writeHead(200, {
        'content-type': 'text/event-stream; charset=utf-8',
        'x-request-id': `prov_stream_${requests.length}`,
      });
      res.write(`data: ${JSON.stringify({ choices: [{ delta: { content: 'hello ' } }], usage: { prompt_tokens: 12, completion_tokens: 1 } })}\n\n`);
      res.write(`data: ${JSON.stringify({ choices: [{ delta: { content: 'world' } }], usage: { prompt_tokens: 12, completion_tokens: 2 } })}\n\n`);
      res.write('data: [DONE]\n\n');
      res.end();
      return;
    }

    if (url === '/agent/complete') {
      const payload = parsedBody as { prompt?: string } | null;
      const contextLine = payload?.prompt?.split('\n').at(-1) ?? '{}';
      const ctx = JSON.parse(contextLine) as {
        scenarioId?: string;
        object?: { type: string; id: string };
        revision?: number;
      };
      res.writeHead(200, {
        'content-type': 'application/json',
        'x-request-id': `prov_agent_${requests.length}`,
      });
      if (ctx.scenarioId && ctx.object && ctx.revision !== undefined) {
        res.end(JSON.stringify({
          calls: [
            { tool: 'apply_action', input: { action: 'StageEdit', scenarioId: ctx.scenarioId, input: { object: ctx.object, revision: ctx.revision } } },
            { tool: 'evaluate_function', input: { function: 'ValidateEdit', scenarioId: ctx.scenarioId, input: { object: ctx.object } } },
            { tool: 'submit_workflow_proposal', input: {} },
          ],
          usage: { input_tokens: 120, output_tokens: 45, actual_cost_microusd: 320 },
        }));
        return;
      }
      res.end(JSON.stringify({
        calls: [
          { tool: 'complete_with_function', input: { function: 'EchoSummary', input: { text: 'provider-answer' } } },
        ],
        usage: { input_tokens: 80, output_tokens: 25, actual_cost_microusd: 210 },
      }));
      return;
    }

    res.writeHead(404).end();
  });

  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolveClose => {
    server.close(() => resolveClose());
    server.closeAllConnections?.();
  }));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  return {
    baseUrl,
    requests,
    count: () => requests.length,
    setMode(next: MockProviderMode) { mode = next; },
    reset() { requests.length = 0; mode = { kind: 'ok' }; },
  };
}

async function getUnreachableLoopbackPort(): Promise<number> {
  const srv = createServer();
  srv.listen(0, '127.0.0.1');
  await once(srv, 'listening');
  const port = (srv.address() as AddressInfo).port;
  await new Promise<void>(resolveClose => srv.close(() => resolveClose()));
  return port;
}

function createLoopbackDriver(providerUrl: string, model = 'gpt-test-1', provider = 'synthetic-llm'): WorkflowLlmDriver {
  const runTurn = async (
    prompt: string,
    tools: ReadonlyMap<string, { invoke(input: unknown): Promise<unknown> }>,
    signal: AbortSignal,
    authorizeSend?: () => Promise<void>,
  ) => {
    await authorizeSend?.();
    const res = await fetch(`${providerUrl}/agent/complete`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ prompt }),
      signal,
    });
    if (!res.ok) {
      throw Object.assign(new Error(`Model provider HTTP ${res.status}`), { status: res.status });
    }
    const payload = await res.json() as {
      calls: Array<{ tool: string; input: unknown }>;
      usage?: { input_tokens: number; output_tokens: number; actual_cost_microusd: number };
    };
    for (const call of payload.calls) {
      await tools.get(call.tool)!.invoke(call.input);
    }
    return {
      inputTokens: payload.usage?.input_tokens ?? 10,
      outputTokens: payload.usage?.output_tokens ?? 5,
      actualCostMicrousd: payload.usage?.actual_cost_microusd ?? 25,
      providerRequestId: res.headers.get('x-request-id'),
    };
  };

  return {
    model,
    provider,
    supportedModels: [{ provider, name: model }],
    async run(prompt, tools, signal) {
      return runTurn(prompt, tools, signal);
    },
    async runConfigured(prompt, tools, signal, _configuration, authorizeSend) {
      return runTurn(prompt, tools, signal, authorizeSend);
    },
  };
}

async function setupRichFixture(t: TestContext) {
  const f = await fixture();
  t.after(f.close);

  const targetType = 'TestRecord';
  const objectParameter = {
    type: 'object',
    properties: { type: { const: targetType }, id: { type: 'string' } },
    required: ['type', 'id'],
    additionalProperties: false,
  } as const;

  const doc = structuredClone(f.model.document);
  doc.version = '2';
  doc.functionTypes = [
    ...doc.functionTypes,
    {
      apiName: 'ValidateEdit',
      description: 'Validate Scenario edit',
      parameters: { type: 'object', properties: { object: objectParameter }, required: ['object'], additionalProperties: false },
      returns: { type: 'boolean' },
    },
    {
      apiName: 'EchoSummary',
      description: 'Echo summary text',
      parameters: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'], additionalProperties: false },
      returns: { type: 'object', properties: { summary: { type: 'string' } }, required: ['summary'], additionalProperties: false },
    },
  ];
  doc.actionTypes = [
    {
      apiName: 'StageEdit',
      description: 'Stage Scenario edit',
      parameters: {
        type: 'object',
        properties: { object: objectParameter, revision: { type: 'integer' } },
        required: ['object', 'revision'],
        additionalProperties: false,
      },
      objectParameters: { object: targetType },
      submissionCriteria: [],
      result: { type: targetType, id: { parameter: 'object', path: ['id'] } },
      rules: [{
        op: 'editObject',
        object: { parameter: 'object' },
        expectedRevision: { parameter: 'revision' },
        properties: { name: { literal: 'edited-by-model' } },
      }],
    },
    {
      apiName: 'MergeEdit',
      description: 'Merge Scenario edit',
      parameters: {
        type: 'object',
        properties: { object: objectParameter, revision: { type: 'integer' }, scenarioId: { type: 'string' } },
        required: ['object', 'revision', 'scenarioId'],
        additionalProperties: false,
      },
      objectParameters: { object: targetType },
      submissionCriteria: [],
      result: { type: targetType, id: { parameter: 'object', path: ['id'] } },
      rules: [{
        op: 'applyScenario',
        scenario: { parameter: 'scenarioId' },
        expectedRevision: { parameter: 'revision' },
        objectTypes: [targetType],
        linkTypes: [],
      }],
    },
  ];
  const parsed = ontologySchema.safeParse(doc);
  assert.ok(parsed.success, JSON.stringify(parsed.error?.issues));

  const handlers = new Map<string, (input: Record<string, unknown>, context: FunctionContext) => Promise<unknown>>([
    ['ReadInventory', async () => ({ ok: true })],
    ['ValidateEdit', async (input, ctx) => {
      assert.ok(ctx.objects.model.scenario);
      return (await ctx.objects.read(input.object as { type: string; id: string })).properties.name === 'edited-by-model';
    }],
    ['EchoSummary', async input => ({ summary: String(input.text ?? '') })],
  ]);
  const projections = new Map([
    ['TestInventory', {
      async assertCurrent() {},
      async apply() { throw new Error('unused'); },
    }],
  ]);
  const capabilities = {
    ...assembleRuntime(f.db, doc.functionTypes, handlers, projections),
    projectTaskResult: (result: unknown) => result,
  };
  const model = await f.metadata.publish(doc, capabilities, f.publisher);
  await setGrants(f.db, principal.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'manage_definition' },
    { resource: doc.id, permission: 'edit_definition' },
  ]);
  const access = await Access.load(f.db, principal);
  const objects = new Objects(f.db, model, access);
  return { ...f, model, capabilities, access, objects, handlers, projections, doc };
}

test('1. Distributed ProviderResilience PG17: assembly/functions/sources wire db (isDistributed=true) and share cross-instance concurrency & circuit state', async t => {
  const f = await fixture();
  t.after(f.close);

  const prevResilience = process.env.FOUNDRY_PROVIDER_RESILIENCE;
  process.env.FOUNDRY_PROVIDER_RESILIENCE = JSON.stringify({
    TestInventory: {
      maxConcurrent: 1,
      concurrencyBackoffMs: 1500,
      circuitBreaker: {
        failureThreshold: 2,
        cooldownMs: 30_000,
        minSamples: 1,
        allowReadReconcile: false,
      },
    },
  });
  t.after(() => {
    if (prevResilience === undefined) delete process.env.FOUNDRY_PROVIDER_RESILIENCE;
    else process.env.FOUNDRY_PROVIDER_RESILIENCE = prevResilience;
  });

  // Verify default wiring in assembly, Functions({ db }), and Sources(db) all have isDistributed === true!
  let releaseFirst!: () => void;
  const firstStarted = new Promise<void>(resolveStart => {
    // captured in handler below
    void resolveStart;
  });
  let markFirstStarted!: () => void;
  const firstInFlight = new Promise<void>(r => { markFirstStarted = r; });
  const holdFirst = new Promise<void>(r => { releaseFirst = r; });
  let failOnNodeA = false;

  const runtimeA = assembleRuntime(
    f.db,
    f.model.document.functionTypes,
    new Map([
      ['ReadInventory', async () => {
        if (failOnNodeA) throw Object.assign(new SourceReadFailure('upstream 503'), { status: 503 });
        markFirstStarted();
        await holdFirst;
        return { node: 'A' };
      }],
    ]),
    new Map([['TestInventory', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }]]),
  );

  const runtimeB = assembleRuntime(
    f.db,
    f.model.document.functionTypes,
    new Map([['ReadInventory', async () => ({ node: 'B' })]]),
    new Map([['TestInventory', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }]]),
  );

  assert.equal(runtimeA.resilience.isDistributed, true, 'assembly resilience must be PG-distributed');
  assert.equal(runtimeA.functions.providerResilience.isDistributed, true, 'Functions resilience must be PG-distributed');
  assert.equal(runtimeA.sources.providerResilience.isDistributed, true, 'Sources resilience must be PG-distributed');
  assert.equal(runtimeA.functions.providerResilience, runtimeA.sources.providerResilience, 'assembly shares one distributed resilience instance');

  // Direct default constructors with db also activate distributed PG resilience!
  const standaloneFns = new Functions(new Map(), f.model.document.functionTypes, [], undefined, undefined, undefined, undefined, { db: f.db });
  const standaloneSources = new Sources(f.db, standaloneFns, new Map());
  assert.equal(standaloneFns.providerResilience.isDistributed, true);
  assert.equal(standaloneSources.providerResilience.isDistributed, true);

  // Cross-instance concurrency slot enforcement in PG 17:
  // Node A holds the single slot via Sources.read -> Functions.invoke (proving NO self-deadlock on shared resilience!),
  // while Node B in a completely separate runtime instance is rejected with concurrency limit from PG leases!
  const signal = AbortSignal.timeout(10_000);
  const callA = runtimeA.sources.read(f.model, 'TestInventory', {}, f.access, undefined, undefined, signal);
  await firstInFlight;
  void firstStarted;

  const pgLeaseCount = (await f.db.query<{ cnt: number }>(
    `SELECT count(*)::int AS cnt FROM ${f.db.schema}.provider_concurrency_leases WHERE provider='TestInventory'`,
  )).rows[0]!.cnt;
  assert.equal(pgLeaseCount, 1, 'PG must hold exactly 1 active lease without self-duplication across Sources->Functions');

  await assert.rejects(
    runtimeB.sources.read(f.model, 'TestInventory', {}, f.access, undefined, undefined, signal),
    err => err instanceof ProviderBudgetExceeded && err.reason === 'concurrency',
    'Second runtime instance must observe distributed maxConcurrent=1 from PG 17',
  );

  releaseFirst();
  assert.deepEqual(await callA, { node: 'A' });

  // Cross-instance circuit-breaker state in PG 17:
  // Two 503 failures on Node A trip the shared PG circuit open -> Node B immediately rejects with circuit_open!
  failOnNodeA = true;
  await assert.rejects(runtimeA.sources.read(f.model, 'TestInventory', {}, f.access, undefined, undefined, signal), SourceReadFailure);
  await assert.rejects(runtimeA.sources.read(f.model, 'TestInventory', {}, f.access, undefined, undefined, signal), SourceReadFailure);

  const snapB = await runtimeB.resilience.snapshotAsync('TestInventory');
  assert.equal(snapB.providerCircuit?.state, 'open', 'Node B must observe open circuit persisted in PG 17');

  await assert.rejects(
    runtimeB.sources.read(f.model, 'TestInventory', {}, f.access, undefined, undefined, signal),
    err => err instanceof ProviderBudgetExceeded && err.reason === 'circuit_open',
  );
});

test('2. AiBudgetGate local protection guardrail: per provider/tenant/ontology/route rate limit, concurrency, circuit breaker -> 429 RATE_LIMITED without any token/USD ledger', async t => {
  const f = await fixture();
  t.after(f.close);

  let clock = 1_700_000_000_000;
  const gate = new AiBudgetGate(
    {
      providers: {
        'provider-rate': { rateLimit: { perMinute: 60, burst: 2 } },
        'provider-conc': { maxConcurrent: 1, concurrencyBackoffMs: 2500 },
        'provider-cb': {
          circuitBreaker: { failureThreshold: 2, cooldownMs: 12_000, minSamples: 1 },
        },
      },
      tenants: {
        'tenant-tight': { rateLimit: { perMinute: 60, burst: 1 } },
      },
      ontologies: {
        'OntoTight': { rateLimit: { perMinute: 60, burst: 1 } },
      },
      routes: {
        trial_workflow_step: { rateLimit: { perMinute: 60, burst: 1 } },
      },
    },
    { db: f.db, now: () => clock, emitEvents: false },
  );

  assert.equal(gate.isDistributed, true);

  // 2a. Per-provider rate limit -> 3rd call returns structured 429 RATE_LIMITED (retryable: true, retryAfter >= 1)
  await gate.execute({ provider: 'provider-rate', owner: 'alice', route: 'compute_registry' }, async () => 'ok1');
  await gate.execute({ provider: 'provider-rate', owner: 'alice', route: 'compute_registry' }, async () => 'ok2');
  await assert.rejects(
    gate.execute({ provider: 'provider-rate', owner: 'alice', route: 'compute_registry' }, async () => 'blocked'),
    err => {
      assert.ok(err instanceof RateLimitedError);
      assert.equal(err.code, 'RATE_LIMITED');
      assert.equal(err.retryable, true);
      assert.ok(typeof err.retryAfter === 'number' && err.retryAfter >= 1);
      const pub = publicError(err);
      assert.equal(pub.status, 429);
      assert.equal(pub.code, 'RATE_LIMITED');
      assert.equal(pub.retryable, true);
      assert.equal(pub.retryAfter, err.retryAfter);
      assert.equal(pub.details?.reason, 'rate_limit');
      return true;
    },
  );

  // 2b. Per-tenant isolation: tenant-tight trips on 2nd call, other-tenant still passes
  await gate.execute({ provider: 'p-other', owner: 'tenant-tight', route: 'ontology_agent' }, async () => 'ok');
  await assert.rejects(
    gate.execute({ provider: 'p-other', owner: 'tenant-tight', route: 'ontology_agent' }, async () => 'blocked'),
    err => err instanceof RateLimitedError && err.code === 'RATE_LIMITED' && err.retryable === true && (err.retryAfter ?? 0) >= 1,
  );
  assert.equal(
    await gate.execute({ provider: 'p-other', owner: 'tenant-other', route: 'ontology_agent' }, async () => 'ok'),
    'ok',
  );

  // 2c. Per-ontology & per-route rate limits
  await gate.execute({ provider: 'p-other', owner: 'bob', ontologyId: 'OntoTight', route: 'component_model' }, async () => 'ok');
  await assert.rejects(
    gate.execute({ provider: 'p-other', owner: 'bob', ontologyId: 'OntoTight', route: 'component_model' }, async () => 'blocked'),
    err => err instanceof RateLimitedError && err.details?.scope === 'ontology:OntoTight',
  );
  await gate.execute({ provider: 'p-other', owner: 'bob', ontologyId: 'OntoOpen', route: 'trial_workflow_step' }, async () => 'ok');
  await assert.rejects(
    gate.execute({ provider: 'p-other', owner: 'bob', ontologyId: 'OntoOpen', route: 'trial_workflow_step' }, async () => 'blocked'),
    err => err instanceof RateLimitedError && err.details?.scope === 'route:trial_workflow_step',
  );

  // 2d. Concurrency slot (PG-distributed) -> 2nd concurrent call returns 429 RATE_LIMITED with retryAfter
  const held = await gate.acquire({ provider: 'provider-conc', owner: 'alice', route: 'compute_registry' });
  try {
    await assert.rejects(
      gate.acquire({ provider: 'provider-conc', owner: 'alice', route: 'compute_registry' }),
      err => err instanceof RateLimitedError && err.code === 'RATE_LIMITED' && err.retryable === true && err.retryAfter === 3 && err.details?.reason === 'concurrency',
    );
  } finally {
    await held.release();
  }

  // 2e. Circuit breaker trip -> subsequent call returns 429 RATE_LIMITED with retryAfter matching cooldown
  for (let i = 0; i < 2; i++) {
    await assert.rejects(
      gate.execute({ provider: 'provider-cb', owner: 'alice', route: 'compute_registry' }, async () => {
        throw Object.assign(new Error('upstream 503'), { status: 503 });
      }),
    );
  }
  await assert.rejects(
    gate.execute({ provider: 'provider-cb', owner: 'alice', route: 'compute_registry' }, async () => 'never'),
    err => err instanceof RateLimitedError && err.code === 'RATE_LIMITED' && err.retryable === true && err.retryAfter === 12 && err.details?.reason === 'circuit_open',
  );

  // 2f. Verify NO parallel Foundry token/USD budget tables exist in PG schema!
  const budgetTables = (await f.db.query<{ tablename: string }>(
    `SELECT tablename FROM pg_tables WHERE schemaname = $1 AND tablename ~ '(token_budget|ai_budget|usd_budget|budget_ledger)'`,
    [f.schema],
  )).rows;
  assert.deepEqual(budgetTables, [], 'Foundry must NOT create a parallel PG token/USD budget ledger table');
});

test('3. Zero-bypass ModelEgress across ALL 5 paths (ComputeRegistry, ComponentModels, OntologyAgent, workflow_step, trial_workflow_step) + ledger_entry_id persistence & trace readback', async t => {
  const prevWorkflowMode = process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION;
  process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION = 'published-v1';
  t.after(() => {
    if (prevWorkflowMode === undefined) delete process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION;
    else process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION = prevWorkflowMode;
  });

  const f = await setupRichFixture(t);
  const ledger = await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);
  const ledgerClient = new AgentsBudgetLedgerClient({
    baseUrl: ledger.baseUrl,
    authToken: 'svc-agents-secret',
    tenantId: TENANT_UUID,
    timeoutMs: 3000,
  });
  const modelEgress = new ModelEgressGateway({
    db: f.db,
    resilience: f.capabilities.resilience,
    ledger: ledgerClient,
  });

  // Verify online migration 0.20.2-compute-invocation-budget-ledger-entry applies idempotently!
  await f.db.query(`DELETE FROM ${f.db.schema}.schema_migrations WHERE id = '0.20.2-compute-invocation-budget-ledger-entry'`);
  const mig1 = await upgradePublicationStorage(f.db, { mode: 'online' });
  assert.ok(mig1.applied.includes('0.20.2-compute-invocation-budget-ledger-entry'));
  const mig2 = await upgradePublicationStorage(f.db, { mode: 'online' });
  assert.ok(mig2.skipped.includes('0.20.2-compute-invocation-budget-ledger-entry'));

  // --- Path 1: ComputeRegistry (`route: 'compute_registry'`) ---
  const compute = new ComputeRegistry(f.db, { allowLocalHttp: true, modelEgress });
  const endpoint = await compute.register(f.access, f.model, {
    name: 'llm-scorer',
    version: '1.0.0',
    kind: 'llm_model',
    endpointUrl: `${provider.baseUrl}/compute/infer`,
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
  });
  await setModelClearance(f.db, {
    owner: f.access.principal.owner,
    provider: 'llm-scorer',
    model: 'llm-scorer:1.0.0',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });
  const inv = await compute.invoke(f.access, f.model, {
    endpointId: endpoint.id,
    input: { prompt: 'score claim 42' },
    idempotencyKey: 'compute-happy-1',
  });
  assert.equal(inv.status, 'succeeded');
  assert.equal(provider.count(), 1, 'ComputeRegistry must emit exactly 1 provider HTTP request');
  assert.equal(ledger.reservations.length, 1);
  assert.equal(ledger.reconciles.length, 1);
  assert.equal(ledger.reservations[0]!.body.context.source_service, 'mdn-foundry');
  assert.equal(ledger.reservations[0]!.body.context.route, 'compute_registry');
  assert.equal(ledger.reservations[0]!.body.tenant_id, TENANT_UUID);
  assert.equal(ledger.reservations[0]!.headers.authorization, 'Bearer svc-agents-secret');
  assert.equal(ledger.reconciles[0]!.body.outcome, 'succeeded');
  assert.deepEqual(ledger.reconciles[0]!.body.actual, { input_tokens: 42, output_tokens: 18, actual_cost_microusd: 150 });
  assert.equal(ledger.reconciles[0]!.body.provider_request_id, 'prov_compute_1');
  const computeLedgerEntryId = ledger.reconciles[0]!.ledgerEntryId;
  assert.equal(inv.ledgerEntryId, computeLedgerEntryId);

  // Readback from PG compute_invocations AND execution_trace!
  const invReadback = await compute.getInvocation(f.access, f.model, inv.id);
  assert.equal(invReadback.ledgerEntryId, computeLedgerEntryId);
  const computeTrace = await new ExecutionTrace(f.db, f.metadata).read(f.access, f.model.document.id, { externalRunId: inv.id });
  assert.ok(computeTrace.events.some(ev => ev.kind === 'compute' && ev.ledgerEntryId === computeLedgerEntryId));

  // --- Path 2: ComponentModels (`route: 'component_model'`) ---
  await setModelClearance(f.db, {
    owner: principal.owner,
    provider: 'loopback-openai',
    model: 'stream-v1',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });
  const componentModels = new ComponentModels(
    f.db,
    {
      Writer: {
        provider: 'loopback-openai',
        model: 'stream-v1',
        endpoint: `${provider.baseUrl}/v1/chat/completions`,
        secret: 'k',
        maxTokens: 64,
      },
    },
    { get: async () => 'test-secret' },
    fetch,
    { modelEgress, allowLocalHttp: true },
  );
  const compOpId = `comp-op-${randomUUID()}`;
  const compMetrics: { modelUsage?: Array<{ alias: string; ledgerEntryIds?: string[] }>; callbacks: Record<string, { count: number; durationMs: number }> } = { callbacks: {} };
  const chunks: string[] = [];
  for await (const chunk of componentModels.generate(
    'Writer',
    [{ role: 'user', content: 'say hello' }],
    {
      principal,
      objects: f.objects,
      signal: AbortSignal.timeout(10_000),
      operationId: compOpId,
    },
    AbortSignal.timeout(10_000),
    compMetrics as never,
  )) {
    chunks.push(chunk);
  }
  assert.equal(chunks.join(''), 'hello world');
  assert.equal(provider.count(), 2);
  assert.equal(ledger.reservations.length, 2);
  assert.equal(ledger.reconciles.length, 2);
  assert.equal(ledger.reservations[1]!.body.context.route, 'component_model');
  assert.equal(ledger.reconciles[1]!.body.outcome, 'succeeded');
  assert.equal(ledger.reconciles[1]!.body.actual.input_tokens, 12);
  assert.equal(ledger.reconciles[1]!.body.actual.output_tokens, 2);
  const compLedgerEntryId = ledger.reconciles[1]!.ledgerEntryId;
  assert.deepEqual(compMetrics.modelUsage?.[0]?.ledgerEntryIds, [compLedgerEntryId]);
  const compTrace = await new ExecutionTrace(f.db, f.metadata).read(f.access, f.model.document.id, { externalRunId: compOpId });
  assert.ok(compTrace.events.some(ev => ev.kind === 'model-egress' && ev.route === 'component_model' && ev.ledgerEntryId === compLedgerEntryId));

  // --- Path 3: OntologyAgent (`route: 'ontology_agent'`) ---
  await setModelClearance(f.db, {
    owner: principal.owner,
    provider: 'synthetic-llm',
    model: 'gpt-test-1',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });
  const driver = createLoopbackDriver(provider.baseUrl, 'gpt-test-1', 'synthetic-llm');
  const tasks = new Tasks(f.db, f.metadata);
  const agentTask = await tasks.submit(principal, { requestId: `agent-req-${randomUUID()}`, message: 'summarize please' });
  const claimedAgentTask = await tasks.claim();
  assert.equal(claimedAgentTask?.id, agentTask.id);
  const agent = new OntologyAgent(f.db, f.metadata, tasks, f.capabilities, driver, { modelEgress });
  const agentResult = await agent.run(claimedAgentTask!, AbortSignal.timeout(10_000));
  const agentExec = (agentResult.value as { execution: { ledgerEntryId?: string; budgetReservationId?: string } }).execution;
  assert.equal(provider.count(), 3);
  assert.equal(ledger.reservations.length, 3);
  assert.equal(ledger.reconciles.length, 3);
  assert.equal(ledger.reservations[2]!.body.context.route, 'ontology_agent');
  assert.equal(ledger.reconciles[2]!.body.outcome, 'succeeded');
  assert.deepEqual(ledger.reconciles[2]!.body.actual, { input_tokens: 80, output_tokens: 25, actual_cost_microusd: 210 });
  const agentLedgerEntryId = ledger.reconciles[2]!.ledgerEntryId;
  assert.equal(agentExec.ledgerEntryId, agentLedgerEntryId);
  const agentTrace = await new ExecutionTrace(f.db, f.metadata).read(f.access, f.model.document.id, { taskId: agentTask.id });
  assert.ok(agentTrace.events.some(ev => ev.kind === 'model' && ev.state === 'completed' && ev.ledgerEntryId === agentLedgerEntryId));
  assert.ok(agentTrace.events.some(ev => ev.kind === 'model-egress' && ev.route === 'ontology_agent' && ev.ledgerEntryId === agentLedgerEntryId));

  // Finish the manually claimed agent task so worker claims only our next workflow task.
  await tasks.finish(claimedAgentTask!, 'completed', agentResult.value, undefined, agentResult.permissions);

  // --- Path 4 & Path 5: Workflow cognitive step (`route: 'workflow_step'`) AND Evolve `trial_workflow_step` (`route: 'trial_workflow_step'`) ---
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: DEV_TOKEN,
  });
  const host = createHostApp(
    config,
    f.db,
    f.capabilities,
    f.model.document.id,
    async () => principal,
    undefined,
    {
      licenseGate: false,
      warmKernel: false,
      workflowLlmDriver: driver,
      modelEgress,
      compute: { allowLocalHttp: true, modelEgress },
    },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolveClose => {
    server.close(() => resolveClose());
    server.closeAllConnections?.();
  }));
  const gwBase = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const callService = async (operation: string, body: unknown, expectedStatus = 200) => {
    const res = await fetch(`${gwBase}/ontology/services/${operation}`, {
      method: 'POST',
      headers: { authorization: `Bearer ${DEV_TOKEN}`, 'content-type': 'application/json' },
      body: JSON.stringify(body),
    });
    const json = await res.json();
    assert.equal(res.status, expectedStatus, JSON.stringify(json));
    return { status: res.status, headers: res.headers, json };
  };

  const wfLlm: WorkflowLlm = {
    model: { provider: 'synthetic-llm', name: 'gpt-test-1' },
    systemPrompt: 'Stage the edit cleanly.',
  };
  const savedWf = (await callService('save_workflow', {
    name: 'Evolve Cognitive Workflow',
    steps: [],
    proposal: {
      name: 'ProposeRecordUpdate',
      goal: 'Propose one Scenario edit',
      actions: ['StageEdit'],
      functions: ['ValidateEdit'],
      mergeAction: 'MergeEdit',
      mergeObjectParameter: 'object',
      validation: { function: 'ValidateEdit', objectParameter: 'object' },
      reviewers: ['independent-reviewer'],
      llm: wfLlm,
    },
  })).json as { id: string; revision: number };
  await callService('publish_workflow', { id: savedWf.id, revision: savedWf.revision, targetType: 'TestRecord' });
  await callService('save_rule', {
    name: 'TriggerWorkflow',
    workflow: savedWf.id,
    query: { type: 'TestRecord', where: { name: 'trigger-wf' } },
    enabled: true,
  });

  // Path 4: Workflow cognitive step (`route: 'workflow_step'`)
  await f.objects.create({ type: 'TestRecord', id: 'wf-rec-1' }, { id: 'wf-rec-1', name: 'trigger-wf' });
  const automation = new Automation(f.db, f.metadata, f.capabilities.actions, driver);
  assert.equal(await automation.scanObjectRules(true), true);
  assert.equal(await automation.runOne(), true);
  const worker = createWorker(f.db, f.metadata, f.capabilities, driver, {}, { configuredWorkflows: true, modelEgress });
  assert.equal(await worker.runOne(), true);
  assert.equal(await automation.runOne(), true);

  assert.equal(provider.count(), 4);
  assert.equal(ledger.reservations.length, 4);
  assert.equal(ledger.reconciles.length, 4);
  assert.equal(ledger.reservations[3]!.body.context.route, 'workflow_step');
  assert.equal(ledger.reservations[3]!.body.context.workflow_id, savedWf.id);
  assert.equal(ledger.reservations[3]!.body.context.step_id, 'ProposeRecordUpdate');
  assert.equal(ledger.reconciles[3]!.body.outcome, 'succeeded');
  assert.deepEqual(ledger.reconciles[3]!.body.actual, { input_tokens: 120, output_tokens: 45, actual_cost_microusd: 320 });
  const wfLedgerEntryId = ledger.reconciles[3]!.ledgerEntryId;

  const wfTaskRow = (await f.db.query<{ id: string; state: string; result: { execution: { ledgerEntryId?: string } } }>(
    `SELECT t.id, t.state, t.result FROM ${f.db.schema}.workflow_runs r
     JOIN ${f.db.schema}.tasks t ON t.id = r.proposal_task
     WHERE r.object_ref->>'id' = 'wf-rec-1'`,
  )).rows[0]!;
  assert.equal(wfTaskRow.state, 'completed');
  assert.equal(wfTaskRow.result.execution.ledgerEntryId, wfLedgerEntryId);
  const wfTrace = (await callService('execution_trace', { taskId: wfTaskRow.id })).json as { events: Array<Record<string, unknown>> };
  assert.ok(wfTrace.events.some(ev => ev.kind === 'model' && ev.state === 'completed' && ev.ledgerEntryId === wfLedgerEntryId));
  assert.ok(wfTrace.events.some(ev => ev.kind === 'model-egress' && ev.route === 'workflow_step' && ev.ledgerEntryId === wfLedgerEntryId));

  // Path 5: Evolve `trial_workflow_step` (`route: 'trial_workflow_step'`) via live Gateway HTTP + receipt readback!
  await f.objects.create({ type: 'TestRecord', id: 'trial-rec-1' }, { id: 'trial-rec-1', name: 'untouched-live' });
  const trialRes = (await callService('trial_workflow_step', {
    workflowId: savedWf.id,
    revision: savedWf.revision,
    object: { type: 'TestRecord', id: 'trial-rec-1' },
    requestId: 'evolve-trial-req-1',
  })).json as {
    trialId: string;
    status: string;
    ledgerEntryId: string;
    budgetReservationId: string;
    proposalSubmitted: boolean;
    changes: { objectsEdited: number };
  };
  assert.equal(trialRes.status, 'completed');
  assert.equal(trialRes.proposalSubmitted, true);
  assert.equal(trialRes.changes.objectsEdited, 1);
  assert.equal(provider.count(), 5);
  assert.equal(ledger.reservations.length, 5);
  assert.equal(ledger.dispatches.length, 5, 'All 5 model paths must execute the pre-send dispatch fence');
  assert.equal(ledger.reconciles.length, 5);
  assert.equal(ledger.reservations[4]!.body.context.route, 'trial_workflow_step');
  assert.equal(ledger.reservations[4]!.body.context.workflow_id, savedWf.id);
  assert.equal(ledger.reservations[4]!.body.context.step_id, 'ProposeRecordUpdate');
  assert.equal(ledger.reconciles[4]!.body.outcome, 'succeeded');
  const trialLedgerEntryId = ledger.reconciles[4]!.ledgerEntryId;
  assert.equal(trialRes.ledgerEntryId, trialLedgerEntryId);

  // Verify live Ontology object was NOT mutated by offline trial, AND persisted Evolve trial receipt + execution_trace carry ledgerEntryId!
  assert.equal((await f.objects.read({ type: 'TestRecord', id: 'trial-rec-1' })).properties.name, 'untouched-live');
  const receiptReadback = (await callService('get_workflow_step_trial_receipt', { trialId: trialRes.trialId })).json as {
    trialId: string;
    ledgerEntryId: string;
    budgetReservationId: string;
  };
  assert.equal(receiptReadback.trialId, trialRes.trialId);
  assert.equal(receiptReadback.ledgerEntryId, trialLedgerEntryId);
  assert.equal(receiptReadback.budgetReservationId, ledger.reservations[4]!.reservationId);

  const trialTrace = (await callService('execution_trace', { externalRunId: trialRes.trialId })).json as {
    events: Array<Record<string, unknown>>;
  };
  assert.ok(trialTrace.events.some(ev => ev.kind === 'model' && ev.state === 'completed' && ev.ledgerEntryId === trialLedgerEntryId));
  assert.ok(trialTrace.events.some(ev => ev.kind === 'model-egress' && ev.route === 'trial_workflow_step' && ev.ledgerEntryId === trialLedgerEntryId));
});

test('4. Comprehensive Fail-Closed Matrix (unconfigured, unreachable, timeout, 500, 401, 403, malformed JSON, BUDGET_EXCEEDED, KILL_SWITCH_ACTIVE, RATE_LIMITED, IDEMPOTENCY_CONFLICT) -> 0 provider HTTP requests empirically!', async t => {
  const prevWorkflowMode = process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION;
  process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION = 'published-v1';
  t.after(() => {
    if (prevWorkflowMode === undefined) delete process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION;
    else process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION = prevWorkflowMode;
  });

  const f = await setupRichFixture(t);
  const ledger = await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);
  const closedPort = await getUnreachableLoopbackPort();

  await setModelClearance(f.db, {
    owner: principal.owner,
    provider: 'synthetic-llm',
    model: 'gpt-test-1',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });

  // 4a. Unconfigured ledger in fail-closed enforced mode -> blocks BEFORE provider HTTP (0 provider calls)
  const unconfiguredGateway = new ModelEgressGateway({ db: f.db, enforceLedger: true, env: {} });
  const unconfiguredCompute = new ComputeRegistry(f.db, { allowLocalHttp: true, modelEgress: unconfiguredGateway });
  const epUnconf = await unconfiguredCompute.register(f.access, f.model, {
    name: 'unconf-llm',
    version: '1.0.0',
    kind: 'llm_model',
    endpointUrl: `${provider.baseUrl}/compute/infer`,
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
  });
  await setModelClearance(f.db, {
    owner: f.access.principal.owner,
    provider: 'unconf-llm',
    model: 'unconf-llm:1.0.0',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await assert.rejects(
    unconfiguredCompute.invoke(f.access, f.model, { endpointId: epUnconf.id, input: { q: 'blocked' } }),
    err => err instanceof ServiceUnavailable && err.retryable === false && err.details?.failClosed === true && err.details?.reason === 'ledger_unconfigured',
  );
  assert.equal(provider.count(), 0, 'Unconfigured enforced ledger must emit 0 provider HTTP requests');

  // 4b. Unreachable ledger (connection refused) & missing tenant_id -> fail-closed, 0 provider HTTP calls
  const missingTenantGateway = new ModelEgressGateway({
    db: f.db,
    ledger: new AgentsBudgetLedgerClient({ baseUrl: ledger.baseUrl, timeoutMs: 1500 }),
  });
  const missingTenantCompute = new ComputeRegistry(f.db, { allowLocalHttp: true, modelEgress: missingTenantGateway });
  await assert.rejects(
    missingTenantCompute.invoke(f.access, f.model, { endpointId: epUnconf.id, input: { q: 'missing-tenant' } }),
    err => err instanceof ServiceUnavailable && err.retryable === false && err.details?.failClosed === true && err.details?.reason === 'ledger_tenant_unconfigured',
  );
  assert.equal(provider.count(), 0, 'Missing tenant_id must fail closed with 0 provider HTTP requests');

  const unreachableGateway = new ModelEgressGateway({
    db: f.db,
    ledger: new AgentsBudgetLedgerClient({ baseUrl: `http://127.0.0.1:${closedPort}`, tenantId: TENANT_UUID, timeoutMs: 1500 }),
  });
  const unreachableCompute = new ComputeRegistry(f.db, { allowLocalHttp: true, modelEgress: unreachableGateway });
  await assert.rejects(
    unreachableCompute.invoke(f.access, f.model, { endpointId: epUnconf.id, input: { q: 'unreachable' } }),
    err => err instanceof ServiceUnavailable && err.details?.failClosed === true && err.details?.reason === 'ledger_unreachable',
  );
  assert.equal(provider.count(), 0, 'Unreachable ledger must emit 0 provider HTTP requests');

  // 4c. Live loopback ledger failure matrix via ComputeRegistry + Gateway HTTP!
  const shortTimeoutLedger = new AgentsBudgetLedgerClient({
    baseUrl: ledger.baseUrl,
    tenantId: TENANT_UUID,
    timeoutMs: 200,
  });
  const liveGateway = new ModelEgressGateway({ db: f.db, ledger: shortTimeoutLedger });
  const liveCompute = new ComputeRegistry(f.db, { allowLocalHttp: true, modelEgress: liveGateway });

  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: DEV_TOKEN,
  });
  const driver = createLoopbackDriver(provider.baseUrl, 'gpt-test-1', 'synthetic-llm');
  const host = createHostApp(
    config,
    f.db,
    f.capabilities,
    f.model.document.id,
    async () => principal,
    undefined,
    {
      licenseGate: false,
      warmKernel: false,
      workflowLlmDriver: driver,
      modelEgress: liveGateway,
      compute: { allowLocalHttp: true, modelEgress: liveGateway },
    },
  );
  const srv = host.app.listen(0, '127.0.0.1');
  await once(srv, 'listening');
  t.after(() => new Promise<void>(resolveClose => srv.close(() => resolveClose())));
  const gwUrl = `http://127.0.0.1:${(srv.address() as AddressInfo).port}`;

  const invokeViaHttp = async (payload: unknown) => {
    const res = await fetch(`${gwUrl}/ontology/services/invoke_compute_endpoint`, {
      method: 'POST',
      headers: { authorization: `Bearer ${DEV_TOKEN}`, 'content-type': 'application/json' },
      body: JSON.stringify(payload),
    });
    return { status: res.status, headers: res.headers, json: await res.json() as Record<string, unknown> };
  };

  // Timeout
  ledger.setMode({ kind: 'hang', delayMs: 600 });
  await assert.rejects(
    liveCompute.invoke(f.access, f.model, { endpointId: epUnconf.id, input: { q: 'timeout' } }),
    err => err instanceof TimeoutError && err.code === 'TIMEOUT' && err.details?.failClosed === true && err.details?.reason === 'ledger_timeout',
  );
  assert.equal(provider.count(), 0, 'Timed-out ledger must emit 0 provider HTTP requests');

  // HTTP 500
  ledger.setMode({ kind: 'http_error', status: 500 });
  const r500 = await invokeViaHttp({ endpointId: epUnconf.id, input: { q: '500' } });
  assert.equal(r500.status, 503);
  assert.equal(r500.json.code, 'UNAVAILABLE');
  assert.equal((r500.json.details as Record<string, unknown>)?.failClosed, true);
  assert.equal(provider.count(), 0, 'Ledger 500 must emit 0 provider HTTP requests');

  // HTTP 401
  ledger.setMode({ kind: 'http_error', status: 401 });
  const r401 = await invokeViaHttp({ endpointId: epUnconf.id, input: { q: '401' } });
  assert.equal(r401.status, 503);
  assert.equal(r401.json.code, 'UNAVAILABLE');
  assert.equal(r401.json.retryable, false);
  assert.equal((r401.json.details as Record<string, unknown>)?.reason, 'ledger_auth_failed');
  assert.equal(provider.count(), 0, 'Ledger 401 must emit 0 provider HTTP requests');

  // HTTP 403 (non-kill-switch)
  ledger.setMode({ kind: 'http_error', status: 403 });
  const r403 = await invokeViaHttp({ endpointId: epUnconf.id, input: { q: '403' } });
  assert.equal(r403.status, 503);
  assert.equal(r403.json.retryable, false);
  assert.equal((r403.json.details as Record<string, unknown>)?.reason, 'ledger_auth_failed');
  assert.equal(provider.count(), 0, 'Ledger 403 must emit 0 provider HTTP requests');

  // Malformed JSON
  ledger.setMode({ kind: 'malformed_json' });
  const rMalformed = await invokeViaHttp({ endpointId: epUnconf.id, input: { q: 'malformed' } });
  assert.equal(rMalformed.status, 503);
  assert.equal((rMalformed.json.details as Record<string, unknown>)?.reason, 'ledger_malformed_response');
  assert.equal(provider.count(), 0, 'Malformed ledger JSON must emit 0 provider HTTP requests');

  // Invalid reservation schema on 200
  ledger.setMode({ kind: 'invalid_schema' });
  const rSchema = await invokeViaHttp({ endpointId: epUnconf.id, input: { q: 'invalid-schema' } });
  assert.equal(rSchema.status, 503);
  assert.equal((rSchema.json.details as Record<string, unknown>)?.reason, 'ledger_malformed_response');
  assert.equal(provider.count(), 0, 'Invalid reservation schema must emit 0 provider HTTP requests');

  // 429 BUDGET_EXCEEDED -> mapped cleanly to Foundry BUDGET_EXCEEDED (retryable: false, scopeLevel, reason: 'budget_exhausted')
  ledger.setMode({ kind: 'budget_exceeded', scopeLevel: 'tenant' });
  await assert.rejects(
    liveCompute.invoke(f.access, f.model, { endpointId: epUnconf.id, input: { q: 'budget' } }),
    err => err instanceof BudgetExceededError
      && err.code === 'BUDGET_EXCEEDED'
      && err.retryable === false
      && err.reason === 'budget_exhausted'
      && err.scopeLevel === 'tenant',
  );
  const rBudget = await invokeViaHttp({ endpointId: epUnconf.id, input: { q: 'budget-http' } });
  assert.equal(rBudget.status, 429);
  assert.equal(rBudget.json.code, 'BUDGET_EXCEEDED');
  assert.equal(rBudget.json.retryable, false);
  assert.equal(rBudget.json.reason, 'budget_exhausted');
  assert.equal((rBudget.json.details as Record<string, unknown>)?.scopeLevel, 'tenant');
  assert.equal((rBudget.json.details as Record<string, unknown>)?.reason, 'budget_exhausted');
  assert.equal(provider.count(), 0, 'BUDGET_EXCEEDED must emit 0 provider HTTP requests');

  // 403 KILL_SWITCH_ACTIVE -> mapped cleanly to Foundry BUDGET_EXCEEDED (retryable: false, scopeLevel, reason: 'kill_switch_active')
  ledger.setMode({ kind: 'kill_switch', scopeLevel: 'global' });
  await assert.rejects(
    liveCompute.invoke(f.access, f.model, { endpointId: epUnconf.id, input: { q: 'kill' } }),
    err => err instanceof BudgetExceededError
      && err.code === 'BUDGET_EXCEEDED'
      && err.retryable === false
      && err.reason === 'kill_switch_active'
      && err.scopeLevel === 'global',
  );
  const rKill = await invokeViaHttp({ endpointId: epUnconf.id, input: { q: 'kill-http' } });
  assert.equal(rKill.status, 429);
  assert.equal(rKill.json.code, 'BUDGET_EXCEEDED');
  assert.equal(rKill.json.retryable, false);
  assert.equal(rKill.json.reason, 'kill_switch_active');
  assert.equal((rKill.json.details as Record<string, unknown>)?.scopeLevel, 'global');
  assert.equal(provider.count(), 0, 'KILL_SWITCH_ACTIVE must emit 0 provider HTTP requests');

  // 429 RATE_LIMITED -> mapped to Foundry RATE_LIMITED (429, retryable: true, retryAfter)
  ledger.setMode({ kind: 'rate_limited', retryAfterSeconds: 14 });
  const rRate = await invokeViaHttp({ endpointId: epUnconf.id, input: { q: 'rate' } });
  assert.equal(rRate.status, 429);
  assert.equal(rRate.json.code, 'RATE_LIMITED');
  assert.equal(rRate.json.retryable, true);
  assert.equal(rRate.json.retryAfter, 14);
  assert.equal(rRate.headers.get('retry-after'), '14');
  assert.equal(provider.count(), 0, 'Ledger RATE_LIMITED must emit 0 provider HTTP requests');

  // 409 IDEMPOTENCY_CONFLICT -> fail-closed CONFLICT (retryable: false)
  ledger.setMode({ kind: 'idempotency_conflict' });
  await assert.rejects(
    liveCompute.invoke(f.access, f.model, { endpointId: epUnconf.id, input: { q: 'conflict' } }),
    err => err instanceof Conflict && err.code === 'CONFLICT' && err.retryable === false && err.details?.reason === 'idempotency_conflict',
  );
  assert.equal(provider.count(), 0, 'IDEMPOTENCY_CONFLICT must emit 0 provider HTTP requests');

  // Verify 0 provider HTTP calls on KILL_SWITCH_ACTIVE across the OTHER 4 routes too (ComponentModels, OntologyAgent, workflow_step, trial_workflow_step)!
  ledger.setMode({ kind: 'kill_switch', scopeLevel: 'global' });

  // ComponentModels blocked before transport
  const cm = new ComponentModels(
    f.db,
    { W: { provider: 'synthetic-llm', model: 'gpt-test-1', endpoint: `${provider.baseUrl}/v1/chat/completions`, secret: 's', maxTokens: 32 } },
    { get: async () => 'sec' },
    fetch,
    { modelEgress: liveGateway, allowLocalHttp: true },
  );
  await assert.rejects(
    cm.generate('W', [{ role: 'user', content: 'hi' }], { principal, objects: f.objects, signal: AbortSignal.timeout(5000) }, AbortSignal.timeout(5000)).next(),
    err => err instanceof BudgetExceededError && err.reason === 'kill_switch_active',
  );
  assert.equal(provider.count(), 0, 'ComponentModels kill-switch must emit 0 provider HTTP requests');

  // OntologyAgent blocked before driver
  const tasks = new Tasks(f.db, f.metadata);
  const blockedTask = await tasks.submit(principal, { requestId: `blocked-${randomUUID()}`, message: 'blocked task' });
  const claimed = await tasks.claim();
  assert.equal(claimed?.id, blockedTask.id);
  const agent = new OntologyAgent(f.db, f.metadata, tasks, f.capabilities, driver, { modelEgress: liveGateway });
  await assert.rejects(
    agent.run(claimed!, AbortSignal.timeout(5000)),
    err => err instanceof BudgetExceededError && err.reason === 'kill_switch_active',
  );
  assert.equal(provider.count(), 0, 'OntologyAgent kill-switch must emit 0 provider HTTP requests');
  await tasks.finish(claimed!, 'failed', null, 'blocked');

  // trial_workflow_step blocked before driver
  const wfSaveRes = await fetch(`${gwUrl}/ontology/services/save_workflow`, {
    method: 'POST',
    headers: { authorization: `Bearer ${DEV_TOKEN}`, 'content-type': 'application/json' },
    body: JSON.stringify({
      name: 'BlockedTrialWf',
      steps: [],
      proposal: {
        name: 'BlockedStep',
        goal: 'Should be blocked before provider',
        actions: ['StageEdit'],
        functions: ['ValidateEdit'],
        mergeAction: 'MergeEdit',
        mergeObjectParameter: 'object',
        validation: { function: 'ValidateEdit', objectParameter: 'object' },
        reviewers: ['independent-reviewer'],
        llm: { model: { provider: 'synthetic-llm', name: 'gpt-test-1' }, systemPrompt: 'Blocked prompt' },
      },
    }),
  });
  const savedWf = await wfSaveRes.json() as { id: string; revision: number };
  assert.equal(wfSaveRes.status, 200);
  await f.objects.create({ type: 'TestRecord', id: 'trial-blocked-1' }, { id: 'trial-blocked-1', name: 'stay-clean' });
  const trialBlockedRes = await fetch(`${gwUrl}/ontology/services/trial_workflow_step`, {
    method: 'POST',
    headers: { authorization: `Bearer ${DEV_TOKEN}`, 'content-type': 'application/json' },
    body: JSON.stringify({ workflowId: savedWf.id, revision: savedWf.revision, object: { type: 'TestRecord', id: 'trial-blocked-1' } }),
  });
  const trialBlockedJson = await trialBlockedRes.json() as Record<string, unknown>;
  assert.equal(trialBlockedRes.status, 429);
  assert.equal(trialBlockedJson.code, 'BUDGET_EXCEEDED');
  assert.equal(trialBlockedJson.reason, 'kill_switch_active');
  assert.equal(trialBlockedJson.retryable, false);
  assert.equal(provider.count(), 0, 'trial_workflow_step kill-switch must emit 0 provider HTTP requests');
});

test('5. Amended Contract: provably unsent / explicitly unbilled release 100%, post-send disconnect/timeout/5xx hold conservatively as outcome_unknown with 0 retries, and concurrent contention enforces tight budget', async t => {
  const f = await setupRichFixture(t);
  const ledger = await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);

  const ledgerClient = new AgentsBudgetLedgerClient({
    baseUrl: ledger.baseUrl,
    tenantId: TENANT_UUID,
    timeoutMs: 3000,
    reconcileMaxRetries: 0,
  });
  const modelEgress = new ModelEgressGateway({ db: f.db, ledger: ledgerClient, defaultLeaseTtlSeconds: 60 });
  const compute = new ComputeRegistry(f.db, { allowLocalHttp: true, modelEgress });

  const ep = await compute.register(f.access, f.model, {
    name: 'flaky-llm',
    version: '1.0.0',
    kind: 'llm_model',
    endpointUrl: `${provider.baseUrl}/compute/infer`,
    timeoutMs: 500,
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
  });
  await setModelClearance(f.db, {
    owner: f.access.principal.owner,
    provider: 'flaky-llm',
    model: 'flaky-llm:1.0.0',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });

  // 5a. Provably pre-dispatch 4xx rejection on /dispatch aborts BEFORE outbound HTTP -> 0 provider requests & reconcile(outcome="unsent", actual=0)!
  ledger.setMode({ kind: 'allow', budgetMicrousd: 100_000 });
  ledger.setDispatchMode({ kind: 'http_error', status: 400 });
  await assert.rejects(
    compute.invoke(f.access, f.model, { endpointId: ep.id, input: { prompt: 'dispatch-rejected-400' } }),
    err => err instanceof ServiceUnavailable && err.details?.reason === 'dispatch_fence_rejected',
  );
  assert.equal(provider.count(), 0, 'Provably pre-dispatch 400 rejection must emit 0 provider HTTP requests');
  assert.equal(ledger.reservations.length, 1);
  assert.equal(ledger.dispatches.length, 0);
  assert.equal(ledger.reconciles.length, 1);
  assert.equal(ledger.reconciles[0]!.body.outcome, 'unsent');
  assert.deepEqual(ledger.reconciles[0]!.body.actual, { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 });
  const unsentState = await modelEgress.readLedgerReservation(ledger.reservations[0]!.reservationId);
  assert.equal(unsentState.reserved_held, 0);
  assert.equal(unsentState.actual_settled, 0);
  assert.equal(ledger.remainingBudget(), 100_000, 'Full reserved budget must be released for provably pre-dispatch 400 rejection');

  // Ambiguous /dispatch 503 MUST NOT call unsent: 0 provider requests, 0 unsent compensation, conservative hold retained!
  ledger.setDispatchMode({ kind: 'http_error', status: 503 });
  await assert.rejects(
    compute.invoke(f.access, f.model, { endpointId: ep.id, input: { prompt: 'dispatch-ambiguous-503' } }),
    err => err instanceof OutcomeUnknownError && err.code === 'OUTCOME_UNKNOWN' && err.retryable === false,
  );
  assert.equal(provider.count(), 0, 'Ambiguous dispatch fence 503 must emit 0 provider HTTP requests');
  assert.equal(ledger.reconciles.length, 1, 'Ambiguous dispatch fence 503 MUST NOT call unsent compensation');
  ledger.setDispatchMode({ kind: 'ok' });
  // Release that ambiguous test hold cleanly so remaining tests start from full budget:
  await modelEgress.reconcileReservation({
    reservationId: ledger.reservations[1]!.reservationId,
    owner: principal.owner,
    outcome: 'failed_unbilled',
    actual: { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
    authorizedOverride: true,
  });
  assert.equal(ledger.remainingBudget(), 100_000);

  // 5b. Post-dispatch ECONNREFUSED before TCP connect -> 0 provider requests & reconcile(outcome="failed_unbilled", actual=0)!
  const closedPort = await getUnreachableLoopbackPort();
  const deadEp = await compute.register(f.access, f.model, {
    name: 'dead-llm',
    version: '1.0.0',
    kind: 'llm_model',
    endpointUrl: `http://127.0.0.1:${closedPort}/compute/infer`,
    timeoutMs: 1000,
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
  });
  await setModelClearance(f.db, {
    owner: f.access.principal.owner,
    provider: 'dead-llm',
    model: 'dead-llm:1.0.0',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });
  const refusedInv = await compute.invoke(f.access, f.model, { endpointId: deadEp.id, input: { prompt: 'conn-refused' } });
  assert.equal(refusedInv.status, 'failed');
  assert.equal(provider.count(), 0, 'ECONNREFUSED must emit 0 provider HTTP requests');
  assert.equal(ledger.reconciles.at(-1)!.body.outcome, 'failed_unbilled');
  assert.deepEqual(ledger.reconciles.at(-1)!.body.actual, { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 });
  assert.equal(ledger.remainingBudget(), 100_000, 'Full reserved budget must be released for pre-connect ECONNREFUSED');

  // 5c. Explicitly unbilled: Provider returns pre-execution HTTP 400 (and HTTP 429) with zero usage -> provider_requests=1, failed_unbilled, 100% released!
  provider.setMode({ kind: 'http_error', status: 400 });
  const unbilledInv = await compute.invoke(f.access, f.model, { endpointId: ep.id, input: { prompt: 'invalid-payload-400' } });
  assert.equal(unbilledInv.status, 'failed');
  assert.equal(provider.count(), 1);
  assert.equal(ledger.reconciles.at(-1)!.body.outcome, 'failed_unbilled');
  assert.deepEqual(ledger.reconciles.at(-1)!.body.actual, { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 });
  assert.equal(ledger.reconciles.at(-1)!.body.error_code, 'http_400');
  const unbilledState = await modelEgress.readLedgerReservation(ledger.reservations.at(-1)!.reservationId);
  assert.equal(unbilledState.reserved_held, 0);
  assert.equal(unbilledState.actual_settled, 0);
  assert.equal(ledger.remainingBudget(), 100_000, 'Full reserved budget must be released after explicit unbilled HTTP 400');

  // 5d. Post-send ambiguity: Provider accepts request and returns HTTP 500 or times out -> MUST NOT release hold; holds 100% as held_unknown & throws non-retryable OUTCOME_UNKNOWN!
  provider.setMode({ kind: 'http_error', status: 500 });
  let err500: unknown;
  try {
    await compute.invoke(f.access, f.model, { endpointId: ep.id, input: { prompt: 'ambiguous-500' } });
  } catch (err) {
    err500 = err;
  }
  assert.ok(err500 instanceof OutcomeUnknownError, 'Post-send HTTP 500 must throw non-retryable OutcomeUnknownError');
  assert.equal(err500.code, 'OUTCOME_UNKNOWN');
  assert.equal(err500.retryable, false);
  assert.equal(err500.reservationId, ledger.reservations.at(-1)!.reservationId);
  assert.ok(err500.idempotencyKey.length > 0);
  assert.equal(provider.count(), 2, 'Zero duplicate retry after post-send 500');
  assert.equal(ledger.reconciles.at(-1)!.body.outcome, 'outcome_unknown');
  const held500State = await modelEgress.readLedgerReservation(err500.reservationId);
  assert.equal(held500State.status, 'held_unknown');
  assert.ok((held500State.reserved_held ?? 0) > 0, '100% of reserved estimate must remain conservatively held');
  assert.equal(held500State.actual_settled, 0);
  assert.equal(ledger.remainingBudget(), 100_000 - (held500State.reserved_held ?? 0));

  // Post-send read timeout also retains 100% hold as held_unknown with zero retry!
  provider.setMode({ kind: 'hang', delayMs: 900 });
  let errTimeout: unknown;
  try {
    await compute.invoke(f.access, f.model, { endpointId: ep.id, input: { prompt: 'ambiguous-timeout' } });
  } catch (err) {
    errTimeout = err;
  }
  assert.ok(errTimeout instanceof OutcomeUnknownError);
  assert.equal(errTimeout.code, 'OUTCOME_UNKNOWN');
  assert.equal(errTimeout.retryable, false);
  assert.equal(provider.count(), 3, 'Zero duplicate retry after post-send read timeout');
  assert.equal(ledger.reconciles.at(-1)!.body.outcome, 'outcome_unknown');
  const heldTimeoutState = await modelEgress.readLedgerReservation(errTimeout.reservationId);
  assert.equal(heldTimeoutState.status, 'held_unknown');
  assert.ok((heldTimeoutState.reserved_held ?? 0) > 0);
  assert.equal(heldTimeoutState.actual_settled, 0);

  // 5e. Concurrent contention: 6 simultaneous ModelEgress / ComputeRegistry calls racing against a tight budget for ONLY 2 reservations!
  ledger.resetCounts();
  provider.reset();
  const raceEp = await compute.register(f.access, f.model, {
    name: 'race-llm',
    version: '1.0.0',
    kind: 'llm_model',
    endpointUrl: `${provider.baseUrl}/compute/infer`,
    timeoutMs: 5_000,
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
  });
  await setModelClearance(f.db, {
    owner: f.access.principal.owner,
    provider: 'race-llm',
    model: 'race-llm:1.0.0',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });
  // Each compute call estimates input_tokens (~10) + max_output_tokens (1024) => estimated_cost_microusd = ~3082.
  // Give budget for exactly 2 concurrent reservations (7000 microusd < 3 * 3082) and hold the 2 admitted provider
  // responses behind a deterministic barrier until all 6 racing calls have reached POST /v1/budgets/reservations!
  ledger.setMode({ kind: 'allow', budgetMicrousd: 7_000 });
  let releaseProvider!: () => void;
  const providerGate = new Promise<void>(resolve => { releaseProvider = resolve; });
  provider.setMode({ kind: 'ok', gate: providerGate });

  const resultsPromise = Promise.allSettled(
    Array.from({ length: 6 }, (_, i) =>
      compute.invoke(f.access, f.model, { endpointId: raceEp.id, input: { prompt: `race-${i}` } }),
    ),
  );
  await ledger.waitForReservationAttempts(6, 5_000);
  releaseProvider();
  const results = await resultsPromise;
  const succeeded = results.filter(r => r.status === 'fulfilled');
  const rejected = results.filter(r => r.status === 'rejected') as PromiseRejectedResult[];

  assert.equal(succeeded.length, 2, 'Exactly 2 concurrent calls must pass the tight ledger budget');
  assert.equal(rejected.length, 4, 'Remaining 4 racing calls must fail closed');
  for (const r of rejected) {
    assert.ok(r.reason instanceof BudgetExceededError);
    assert.equal(r.reason.code, 'BUDGET_EXCEEDED');
    assert.equal(r.reason.retryable, false);
    assert.equal(r.reason.reason, 'budget_exhausted');
  }
  assert.equal(provider.count(), 2, 'Mock provider MUST receive exactly 2 HTTP requests (0 extra requests from blocked racers)');
  assert.equal(ledger.reservations.length, 2);
  assert.equal(ledger.dispatches.length, 2);
  assert.equal(ledger.reconciles.length, 2);
  for (const r of succeeded) {
    assert.ok((r.value as { ledgerEntryId?: string }).ledgerEntryId?.startsWith('le_'));
  }
});

test('6. Compiled dist/engine runtime verification: PG17 + loopback HTTP mock Agents Ledger + countable mock Provider — happy path, unsent/unbilled, mid-stream disconnect, past-expiry conservative hold, and late receipt replay/conflict', async t => {
  const distRoot = resolve('dist/engine');
  if (!existsSync(resolve(distRoot, 'packages/runtime/model-egress.js'))) {
    t.skip('dist/engine not built');
    return;
  }

  const distModelEgress = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/model-egress.js')).href);
  const distAssembly = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/assembly.js')).href);
  const distCompute = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/compute-registry.js')).href);
  const distComponentModels = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/component-models.js')).href);
  const distDatabase = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/database.js')).href);
  const { initializeDatabase } = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/schema.js')).href);
  const distMetadata = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/metadata.js')).href);
  const distAccess = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/access.js')).href);
  const distObjects = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/objects.js')).href);
  const distTrace = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/execution-trace.js')).href);

  const schema = 'eigos_dist_f2_' + randomUUID().replaceAll('-', '');
  const db = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
  t.after(async () => {
    try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); } finally { await db.close(); }
  });
  await initializeDatabase(db);

  const ledger = await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);

  const ledgerClient = new distModelEgress.AgentsBudgetLedgerClient({
    baseUrl: ledger.baseUrl,
    tenantId: TENANT_UUID,
    timeoutMs: 3000,
    leaseTtlSeconds: 30,
    reconcileMaxRetries: 0,
  });
  const gateway = new distModelEgress.ModelEgressGateway({ db, ledger: ledgerClient, defaultLeaseTtlSeconds: 30 });

  const def = {
    id: 'DistF2Fixture',
    version: '1',
    objectTypes: [{
      apiName: 'Item',
      displayName: 'Item',
      description: 'Item',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: true },
      },
      interfaces: {},
    }],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [],
    dataSources: [],
  };

  const runtime = distAssembly.assembleRuntime(db, [], new Map(), new Map(), { modelEgress: gateway });
  assert.equal(runtime.resilience.isDistributed, true, 'Compiled dist/engine assembly must wire distributed ProviderResilience');
  assert.equal(runtime.functions.providerResilience.isDistributed, true);
  assert.equal(runtime.sources.providerResilience.isDistributed, true);

  const metadata = new distMetadata.Metadata(db, def.id);
  await distAccess.setGrants(db, 'pub', [{ resource: def.id, permission: 'manage_definition' }]);
  const publisher = await distAccess.Access.load(db, { owner: 'pub', scopes: [] });
  const model = await metadata.publish(def, runtime, publisher);
  await distAccess.setGrants(db, principal.owner, [
    ...distAccess.businessGrants(model),
    { resource: def.id, permission: 'edit_definition' },
  ]);
  const access = await distAccess.Access.load(db, principal);

  const compute = new distCompute.ComputeRegistry(db, { allowLocalHttp: true, modelEgress: gateway });
  const ep = await compute.register(access, model, {
    name: 'dist-llm',
    version: '1.0.0',
    kind: 'llm_model',
    endpointUrl: `${provider.baseUrl}/compute/infer`,
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
  });
  await distModelEgress.setModelClearance(db, {
    owner: access.principal.owner,
    provider: 'dist-llm',
    model: 'dist-llm:1.0.0',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });

  // 6a. Happy path via compiled dist/engine: reserve -> dispatch -> provider -> reconcile(succeeded)
  const inv = await compute.invoke(access, model, { endpointId: ep.id, input: { hello: 'dist-engine' } });
  assert.equal(inv.status, 'succeeded');
  assert.equal(provider.count(), 1);
  assert.equal(ledger.reservations.length, 1);
  assert.equal(ledger.dispatches.length, 1);
  assert.equal(ledger.reconciles.length, 1);
  const expectedLedgerEntryId = ledger.reconciles[0]!.ledgerEntryId;
  assert.ok(expectedLedgerEntryId);
  assert.equal(inv.ledgerEntryId, expectedLedgerEntryId);
  const happyReadback = await gateway.readLedgerReservation(ledger.reservations[0]!.reservationId);
  assert.equal(happyReadback.status, 'settled');
  assert.equal(happyReadback.reserved_held, 0);
  assert.equal(happyReadback.actual_settled, 150);
  assert.equal(happyReadback.ledger_entry_id, expectedLedgerEntryId);

  const trace = await new distTrace.ExecutionTrace(db, metadata).read(access, def.id, { externalRunId: inv.id });
  assert.ok(trace.events.some((ev: Record<string, unknown>) => ev.kind === 'compute' && ev.ledgerEntryId === expectedLedgerEntryId));

  // 6b. Fail-closed via compiled dist/engine: KILL_SWITCH_ACTIVE -> 0 extra provider calls!
  ledger.setMode({ kind: 'kill_switch', scopeLevel: 'global' });
  await assert.rejects(
    compute.invoke(access, model, { endpointId: ep.id, input: { hello: 'blocked-dist' } }),
    (err: { code?: string; retryable?: boolean; reason?: string; scopeLevel?: string }) =>
      err.code === 'BUDGET_EXCEEDED'
      && err.retryable === false
      && err.reason === 'kill_switch_active'
      && err.scopeLevel === 'global',
  );
  assert.equal(provider.count(), 1, 'Compiled dist/engine must emit 0 additional provider HTTP requests on kill switch');

  // 6c. Compiled dist/engine: Provably pre-dispatch 400 (unsent) & Explicitly unbilled (HTTP 429) release 100% hold!
  ledger.resetCounts();
  provider.reset();
  ledger.setMode({ kind: 'allow', budgetMicrousd: 10_000 });
  ledger.setDispatchMode({ kind: 'http_error', status: 400 });
  await assert.rejects(
    compute.invoke(access, model, { endpointId: ep.id, input: { hello: 'unsent-dist' } }),
    (err: { code?: string }) => err.code === 'UNAVAILABLE',
  );
  assert.equal(provider.count(), 0, 'Provably pre-dispatch 400 rejection must emit 0 provider requests');
  const unsentReadback = await gateway.readLedgerReservation(ledger.reservations[0]!.reservationId);
  assert.equal(unsentReadback.reserved_held, 0);
  assert.equal(unsentReadback.actual_settled, 0);
  assert.equal(ledger.remainingBudget(), 10_000);
  ledger.setDispatchMode({ kind: 'ok' });

  provider.setMode({ kind: 'http_error', status: 429 });
  const unbilled429 = await compute.invoke(access, model, { endpointId: ep.id, input: { hello: 'unbilled-429' } });
  assert.equal(unbilled429.status, 'failed');
  assert.equal(provider.count(), 1);
  assert.equal(ledger.reconciles[1]!.body.outcome, 'failed_unbilled');
  const unbilled429Readback = await gateway.readLedgerReservation(ledger.reservations[1]!.reservationId);
  assert.equal(unbilled429Readback.reserved_held, 0);
  assert.equal(unbilled429Readback.actual_settled, 0);
  assert.equal(ledger.remainingBudget(), 10_000);

  // 6d. Compiled dist/engine: Provider accepts SSE request, emits partial chunk, then destroys socket ->
  //     NO retry (requests_received stays strictly 1), non-retryable OUTCOME_UNKNOWN with reservation_id,
  //     100% hold retained EVEN PAST lease expiry against concurrent new calls (0 extra provider calls!),
  //     then late final receipt settles idempotently and rejects conflicting receipt with 409 RECONCILE_CONFLICT!
  ledger.resetCounts();
  provider.reset();
  // Budget fits ONLY 1 reservation (ComponentModels maxTokens=1024 -> estimate ~3080 microusd < 4500 < 2 * 3080)!
  ledger.setMode({ kind: 'allow', budgetMicrousd: 4_500 });
  await distModelEgress.setModelClearance(db, {
    owner: principal.owner,
    provider: 'dist-stream',
    model: 'stream-drop-v1',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });
  const distCm = new distComponentModels.ComponentModels(
    db,
    {
      DropStream: {
        provider: 'dist-stream',
        model: 'stream-drop-v1',
        endpoint: `${provider.baseUrl}/v1/chat/completions`,
        secret: 'k',
        maxTokens: 1024,
      },
    },
    { get: async () => 'sec' },
    fetch,
    { modelEgress: gateway, allowLocalHttp: true },
  );
  provider.setMode({ kind: 'disconnect_after_headers' });
  const distOpId = `dist-drop-op-${randomUUID()}`;
  const receivedChunks: string[] = [];
  let dropErr: unknown;
  try {
    for await (const chunk of distCm.generate(
      'DropStream',
      [{ role: 'user', content: 'stream and drop mid-flight' }],
      { principal, objects: new distObjects.Objects(db, model, access), signal: AbortSignal.timeout(5000), operationId: distOpId },
      AbortSignal.timeout(5000),
    )) {
      receivedChunks.push(chunk);
    }
  } catch (err) {
    dropErr = err;
  }
  assert.deepEqual(receivedChunks, ['partial-'], 'Provider must have sent headers + partial chunk before destroying socket');
  assert.equal(provider.count(), 1, 'Foundry MUST NOT retry after post-send mid-stream disconnect (requests_received === 1)');
  assert.ok(dropErr && typeof dropErr === 'object');
  const unknown = dropErr as { code?: string; retryable?: boolean; reservationId?: string; idempotencyKey?: string; details?: Record<string, unknown> };
  assert.equal(unknown.code, 'OUTCOME_UNKNOWN');
  assert.equal(unknown.retryable, false);
  const heldReservationId = unknown.reservationId!;
  assert.ok(heldReservationId && heldReservationId.startsWith('res_'));
  assert.ok(unknown.idempotencyKey && unknown.idempotencyKey.length > 0);
  assert.equal(unknown.details?.reservation_id, heldReservationId);
  assert.equal(unknown.details?.idempotency_key, unknown.idempotencyKey);

  // Verify ledger state & Foundry PG outbox + execution_trace handle!
  const heldBeforeExpiry = await gateway.readLedgerReservation(heldReservationId);
  assert.equal(heldBeforeExpiry.status, 'held_unknown');
  assert.ok((heldBeforeExpiry.reserved_held ?? 0) >= 3000, '100% of reserved estimate must stay held');
  assert.equal(heldBeforeExpiry.actual_settled, 0);
  assert.equal(heldBeforeExpiry.ledger_entry_id, null);

  const outboxHandle = await gateway.getReconciliationHandle(heldReservationId, principal.owner);
  assert.ok(outboxHandle, 'Recoverable handle must be persisted in model_egress_reconciliations');
  assert.equal(outboxHandle.reservationId, heldReservationId);
  assert.equal(outboxHandle.idempotencyKey, unknown.idempotencyKey);
  assert.equal(outboxHandle.status, 'held_unknown');

  const dropTrace = await new distTrace.ExecutionTrace(db, metadata).read(access, def.id, { externalRunId: distOpId });
  assert.ok(
    dropTrace.events.some((ev: Record<string, unknown>) =>
      ev.kind === 'model-egress'
      && ev.outcome === 'outcome_unknown'
      && ev.budgetReservationId === heldReservationId
      && ev.idempotencyKey === unknown.idempotencyKey,
    ),
    'execution_trace must persist recoverable (reservation_id, idempotency_key, outcome_unknown) handle',
  );

  // Advance clock PAST lease expires_at (30s TTL -> +45s) and fire 4 concurrent requests against remaining budget!
  ledger.advanceTimeMs(45_000);
  const expiredReadback = await gateway.readLedgerReservation(heldReservationId);
  assert.equal(expiredReadback.status, 'expired_held_unknown', 'Past-expiry dispatched/held_unknown must transition to expired_held_unknown without releasing');
  assert.equal(expiredReadback.reserved_held, heldBeforeExpiry.reserved_held, '100% hold MUST remain retained past expiry');
  assert.equal(expiredReadback.actual_settled, 0);

  provider.setMode({ kind: 'ok' });
  const concurrentPastExpiry = await Promise.allSettled(
    Array.from({ length: 4 }, (_, i) =>
      compute.invoke(access, model, { endpointId: ep.id, input: { hello: `post-expiry-race-${i}` } }),
    ),
  );
  for (const res of concurrentPastExpiry) {
    assert.equal(res.status, 'rejected', 'Conservative hold past expiry MUST block overdraft concurrent calls');
    const reason = (res as PromiseRejectedResult).reason as { code?: string; retryable?: boolean; reason?: string };
    assert.equal(reason.code, 'BUDGET_EXCEEDED');
    assert.equal(reason.retryable, false);
    assert.equal(reason.reason, 'budget_exhausted');
  }
  assert.equal(provider.count(), 1, 'Past-expiry conservative hold MUST emit 0 additional provider HTTP requests (requests_received stays strictly 1!)');

  // Conflicting providerRequestId against persisted 'prov_drop_1' must reject 409 even when authorized!
  await assert.rejects(
    gateway.reconcileReservation({
      reservationId: heldReservationId,
      owner: principal.owner,
      outcome: 'succeeded',
      actual: { input_tokens: 15, output_tokens: 40, actual_cost_microusd: 420 },
      providerRequestId: 'prov_forged_override',
      authorizedOverride: true,
    }),
    (err: { code?: string; details?: Record<string, unknown> }) =>
      err.code === 'CONFLICT' && err.details?.reason === 'reconcile_facts_immutable',
  );

  // Late final usage receipt settles expired_held_unknown -> settled with immutable ledger_entry_id!
  const late1 = await gateway.reconcileReservation({
    reservationId: heldReservationId,
    owner: principal.owner,
    outcome: 'succeeded',
    actual: { input_tokens: 15, output_tokens: 40, actual_cost_microusd: 420 },
    providerRequestId: 'prov_drop_1',
    authorizedOverride: true,
  });
  assert.equal(late1.ledgerStatus, 'settled');
  assert.ok(late1.ledgerEntryId?.startsWith('le_'));
  assert.equal(late1.reconciliation?.replayed, false);
  const settledReadback = await gateway.readLedgerReservation(heldReservationId);
  assert.equal(settledReadback.status, 'settled');
  assert.equal(settledReadback.reserved_held, 0);
  assert.equal(settledReadback.actual_settled, 420);
  assert.equal(settledReadback.ledger_entry_id, late1.ledgerEntryId);
  assert.equal(ledger.remainingBudget(), 4_500 - 420, 'Difference between reserved estimate and actual settled spend is released cleanly');

  // Duplicate identical late receipt -> idempotent replay with EXACT SAME ledger_entry_id!
  const lateReplay = await gateway.reconcileReservation({
    reservationId: heldReservationId,
    owner: principal.owner,
    outcome: 'succeeded',
    actual: { input_tokens: 15, output_tokens: 40, actual_cost_microusd: 420 },
    providerRequestId: 'prov_drop_1',
  });
  assert.equal(lateReplay.reconciliation?.replayed, true);
  assert.equal(lateReplay.ledgerEntryId, late1.ledgerEntryId, 'Duplicate late settlement MUST return identical ledger_entry_id');
  assert.equal(lateReplay.reconciliation?.reserved_held, 0);
  assert.equal(lateReplay.reconciliation?.actual_settled, 420);

  // Conflicting late receipt -> 409 RECONCILE_CONFLICT!
  await assert.rejects(
    gateway.reconcileReservation({
      reservationId: heldReservationId,
      owner: principal.owner,
      outcome: 'succeeded',
      actual: { input_tokens: 15, output_tokens: 99, actual_cost_microusd: 999 },
    }),
    (err: { code?: string; retryable?: boolean; details?: Record<string, unknown> }) =>
      err.code === 'CONFLICT'
      && err.retryable === false
      && err.details?.ledgerCode === 'RECONCILE_CONFLICT',
  );
  assert.equal(ledger.remainingBudget(), 4_500 - 420, 'Conflicting late receipt must not alter settled spend');
});

test('7. Env-driven FOUNDRY_AGENTS_BUDGET_URL & FOUNDRY_AGENTS_BUDGET_ENFORCE zero-bypass + workflow_step fail-closed + OntologyAgent post-send 500 conservative hold (zero worker retry)', async t => {
  const prevUrl = process.env.FOUNDRY_AGENTS_BUDGET_URL;
  const prevTenant = process.env.FOUNDRY_AGENTS_BUDGET_TENANT_ID;
  const prevEnforce = process.env.FOUNDRY_AGENTS_BUDGET_ENFORCE;
  const prevWorkflowMode = process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION;
  t.after(() => {
    if (prevUrl === undefined) delete process.env.FOUNDRY_AGENTS_BUDGET_URL;
    else process.env.FOUNDRY_AGENTS_BUDGET_URL = prevUrl;
    if (prevTenant === undefined) delete process.env.FOUNDRY_AGENTS_BUDGET_TENANT_ID;
    else process.env.FOUNDRY_AGENTS_BUDGET_TENANT_ID = prevTenant;
    if (prevEnforce === undefined) delete process.env.FOUNDRY_AGENTS_BUDGET_ENFORCE;
    else process.env.FOUNDRY_AGENTS_BUDGET_ENFORCE = prevEnforce;
    if (prevWorkflowMode === undefined) delete process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION;
    else process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION = prevWorkflowMode;
  });

  process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION = 'published-v1';
  const f = await setupRichFixture(t);
  const ledger = await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);

  await setModelClearance(f.db, {
    owner: principal.owner,
    provider: 'synthetic-llm',
    model: 'gpt-test-1',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });

  // 7a. FOUNDRY_AGENTS_BUDGET_ENFORCE=true with NO URL -> default ComputeRegistry blocks BEFORE provider HTTP (0 provider calls)
  delete process.env.FOUNDRY_AGENTS_BUDGET_URL;
  delete process.env.FOUNDRY_AGENTS_BUDGET_TENANT_ID;
  process.env.FOUNDRY_AGENTS_BUDGET_ENFORCE = 'true';
  const defaultCompute = new ComputeRegistry(f.db, { allowLocalHttp: true });
  const ep = await defaultCompute.register(f.access, f.model, {
    name: 'env-llm',
    version: '1.0.0',
    kind: 'llm_model',
    endpointUrl: `${provider.baseUrl}/compute/infer`,
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
  });
  await setModelClearance(f.db, {
    owner: f.access.principal.owner,
    provider: 'env-llm',
    model: 'env-llm:1.0.0',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await assert.rejects(
    defaultCompute.invoke(f.access, f.model, { endpointId: ep.id, input: { q: 'env-fail-closed' } }),
    err => err instanceof ServiceUnavailable && err.details?.reason === 'ledger_unconfigured' && err.details?.failClosed === true,
  );
  assert.equal(provider.count(), 0);

  // 7b. Missing tenant_id with FOUNDRY_AGENTS_BUDGET_URL set -> fails closed BEFORE provider HTTP (0 provider calls)!
  process.env.FOUNDRY_AGENTS_BUDGET_URL = ledger.baseUrl;
  delete process.env.FOUNDRY_AGENTS_BUDGET_ENFORCE;
  await assert.rejects(
    defaultCompute.invoke(f.access, f.model, { endpointId: ep.id, input: { q: 'env-missing-tenant' } }),
    err => err instanceof ServiceUnavailable && err.details?.reason === 'ledger_tenant_unconfigured' && err.details?.failClosed === true,
  );
  assert.equal(provider.count(), 0);

  // Set FOUNDRY_AGENTS_BUDGET_TENANT_ID -> default ComputeRegistry automatically reserves, dispatches & reconciles with non-null PG tenant_id!
  process.env.FOUNDRY_AGENTS_BUDGET_TENANT_ID = TENANT_UUID;
  const envOk = await defaultCompute.invoke(f.access, f.model, { endpointId: ep.id, input: { q: 'env-happy' } });
  assert.equal(envOk.status, 'succeeded');
  assert.equal(provider.count(), 1);
  assert.equal(ledger.reservations.length, 1);
  assert.equal(ledger.dispatches.length, 1);
  assert.equal(ledger.reconciles.length, 1);
  assert.equal(envOk.ledgerEntryId, ledger.reconciles[0]!.ledgerEntryId);
  const envPgRow = (await f.db.query<{ tenant_id: string | null }>(
    `SELECT tenant_id FROM ${f.db.schema}.model_egress_reconciliations WHERE reservation_id=$1`,
    [ledger.reservations[0]!.reservationId],
  )).rows[0];
  assert.equal(envPgRow?.tenant_id, TENANT_UUID, 'Env-configured ComputeRegistry must persist non-null tenant_id in PG');

  // 7c. OntologyAgent provider 500 after dispatch -> conservative hold (outcome_unknown -> held_unknown) + non-retryable OutcomeUnknownError + Worker fails without retrying!
  const driver = createLoopbackDriver(provider.baseUrl, 'gpt-test-1', 'synthetic-llm');
  const tasks = new Tasks(f.db, f.metadata);
  ledger.setMode({ kind: 'allow', budgetMicrousd: 100_000 });
  provider.setMode({ kind: 'http_error', status: 500 });
  const failingTask = await tasks.submit(principal, { requestId: `agent-500-${randomUUID()}`, message: 'fail at provider' });
  const workerFor500 = createWorker(f.db, f.metadata, f.capabilities, driver, process.env, { configuredWorkflows: true });
  assert.equal(await workerFor500.runOne(), true);
  // Second worker tick MUST find no retried task (zero duplicate send)!
  assert.equal(await workerFor500.runOne(), false, 'Worker MUST NOT auto-retry an OutcomeUnknownError task');
  const [failedAgentTask] = (await f.db.query<{ state: string; error: string }>(
    `SELECT state, error FROM ${f.db.schema}.tasks WHERE id=$1`,
    [failingTask.id],
  )).rows;
  assert.equal(failedAgentTask?.state, 'failed');
  assert.match(failedAgentTask?.error ?? '', /outcome is unknown/i);
  assert.equal(provider.count(), 2, 'OntologyAgent must emit strictly 1 provider call for the failed task (0 retries)');
  assert.equal(ledger.reservations.length, 2);
  assert.equal(ledger.dispatches.length, 2);
  assert.equal(ledger.reconciles.length, 2);
  assert.equal(ledger.reconciles[1]!.body.outcome, 'outcome_unknown');
  const heldAgentResId = ledger.reservations[1]!.reservationId;
  const heldAgentState = ledger.getReservationState(heldAgentResId)!;
  assert.equal(heldAgentState.status, 'held_unknown');
  assert.ok(heldAgentState.reservedHeld > 0, '100% hold must be retained on post-send OntologyAgent 500');
  assert.equal(ledger.remainingBudget(), 100_000 - heldAgentState.reservedHeld);

  // 7d. workflow_step fail-closed on BUDGET_EXCEEDED via Worker -> task fails cleanly AND 0 provider requests emitted!
  provider.reset();
  ledger.resetCounts();
  const automation = new Automation(f.db, f.metadata, f.capabilities.actions, driver);
  const saved = await automation.workflow(f.access, f.model, {
    name: 'BlockedWorkflowStep',
    steps: [],
    proposal: {
      name: 'BlockedCogStep',
      goal: 'Must fail closed on BUDGET_EXCEEDED',
      actions: ['StageEdit'],
      functions: ['ValidateEdit'],
      mergeAction: 'MergeEdit',
      mergeObjectParameter: 'object',
      validation: { function: 'ValidateEdit', objectParameter: 'object' },
      reviewers: ['independent-reviewer'],
      llm: { model: { provider: 'synthetic-llm', name: 'gpt-test-1' }, systemPrompt: 'Stay safe.' },
    },
  });
  await automation.publishWorkflow(f.access, f.model, { id: saved.id, revision: saved.revision, targetType: 'TestRecord' });
  await automation.rule(f.access, f.model, {
    name: 'RuleBlockedWf',
    workflow: saved.id,
    query: { type: 'TestRecord', where: { name: 'trigger-blocked-wf' } },
    enabled: true,
  });
  await f.objects.create({ type: 'TestRecord', id: 'wf-blocked-1' }, { id: 'wf-blocked-1', name: 'trigger-blocked-wf' });
  assert.equal(await automation.scanObjectRules(true), true);
  assert.equal(await automation.runOne(), true);

  ledger.setMode({ kind: 'budget_exceeded', scopeLevel: 'tenant' });
  const worker = createWorker(f.db, f.metadata, f.capabilities, driver, process.env, { configuredWorkflows: true });
  assert.equal(await worker.runOne(), true);
  const [wfTask] = (await f.db.query<{ state: string; error: string }>(
    `SELECT t.state, t.error FROM ${f.db.schema}.workflow_runs r
     JOIN ${f.db.schema}.tasks t ON t.id = r.proposal_task
     WHERE r.object_ref->>'id' = 'wf-blocked-1'`,
  )).rows;
  assert.equal(wfTask?.state, 'failed', 'BUDGET_EXCEEDED (non-retryable) must fail the workflow_step task cleanly');
  assert.match(wfTask?.error ?? '', /budget/i);
  assert.equal(provider.count(), 0, 'workflow_step BUDGET_EXCEEDED must emit 0 provider HTTP requests');
});

test('8. Reconcile timeout (BUDGET_RECONCILE_PENDING), past-expiry conservative hold, Gateway HTTP late reconciliation & publicError mapping (live mdn-agents-api compatible)', async t => {
  const f = await setupRichFixture(t);
  const ledger = await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);

  // Verify publicError maps OutcomeUnknownError cleanly (HTTP 502, non-retryable, reservation_id + idempotency_key preserved).
  const mappedUnknown = publicError(new OutcomeUnknownError('Ambiguous post-send outcome', {
    code: 'OUTCOME_UNKNOWN',
    reservationId: 'res_test_1',
    idempotencyKey: 'idem_test_1',
    ledgerStatus: 'held_unknown',
  }));
  assert.equal(mappedUnknown.status, 502);
  assert.equal(mappedUnknown.code, 'OUTCOME_UNKNOWN');
  assert.equal(mappedUnknown.retryable, false);
  assert.equal(mappedUnknown.details?.reservation_id, 'res_test_1');
  assert.equal(mappedUnknown.details?.idempotency_key, 'idem_test_1');

  const mappedPending = publicError(new OutcomeUnknownError('Reconcile timed out', {
    code: 'BUDGET_RECONCILE_PENDING',
    reservationId: 'res_test_2',
    idempotencyKey: 'idem_test_2',
    ledgerStatus: 'dispatched',
  }));
  assert.equal(mappedPending.status, 502);
  assert.equal(mappedPending.code, 'BUDGET_RECONCILE_PENDING');
  assert.equal(mappedPending.retryable, false);

  const ledgerClient = new AgentsBudgetLedgerClient({
    baseUrl: ledger.baseUrl,
    tenantId: TENANT_UUID,
    timeoutMs: 300,
    leaseTtlSeconds: 20,
    reconcileMaxRetries: 0,
  });
  const modelEgress = new ModelEgressGateway({
    db: f.db,
    ledger: ledgerClient,
    defaultLeaseTtlSeconds: 20,
    reconcileTimeoutMs: 250,
  });
  const compute = new ComputeRegistry(f.db, { allowLocalHttp: true, modelEgress });

  const ep = await compute.register(f.access, f.model, {
    name: 'reconcile-timeout-llm',
    version: '1.0.0',
    kind: 'llm_model',
    endpointUrl: `${provider.baseUrl}/compute/infer`,
    timeoutMs: 3000,
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
  });
  await setModelClearance(f.db, {
    owner: f.access.principal.owner,
    provider: 'reconcile-timeout-llm',
    model: 'reconcile-timeout-llm:1.0.0',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });

  // 8a. Reconcile times out after provider returned 200 -> Foundry MUST throw non-retryable BUDGET_RECONCILE_PENDING,
  //     NOT retry the provider (requests_received === 1), persist outbox handle with reconcilePending=true,
  //     and ledger MUST keep 100% hold past expiry against concurrent new calls (0 extra provider requests)!
  ledger.setMode({ kind: 'allow', budgetMicrousd: 4_500 });
  ledger.setReconcileMode({ kind: 'hang', delayMs: 800 });
  provider.setMode({ kind: 'ok' });

  let reconcileErr: unknown;
  try {
    await compute.invoke(f.access, f.model, { endpointId: ep.id, input: { prompt: 'reconcile-hang' } });
  } catch (err) {
    reconcileErr = err;
  }
  assert.ok(reconcileErr instanceof OutcomeUnknownError, 'Reconcile timeout after send must throw non-retryable OutcomeUnknownError');
  assert.equal(reconcileErr.code, 'BUDGET_RECONCILE_PENDING');
  assert.equal(reconcileErr.retryable, false);
  assert.equal(provider.count(), 1, 'Reconcile timeout MUST NOT retry the provider HTTP call');
  const pendingResId = reconcileErr.reservationId;
  const pendingHandle = await modelEgress.getReconciliationHandle(pendingResId, principal.owner);
  assert.ok(pendingHandle);
  assert.equal(pendingHandle.status, 'dispatched');
  assert.equal(pendingHandle.reconcilePending, true);
  assert.equal(pendingHandle.idempotencyKey, reconcileErr.idempotencyKey);

  // Advance clock past lease expiry (20s -> +35s): dispatched reservation MUST become expired_held_unknown (100% hold retained!)
  ledger.setReconcileMode({ kind: 'ok' });
  ledger.advanceTimeMs(35_000);
  const expiredDispatched = await modelEgress.readLedgerReservation(pendingResId);
  assert.equal(expiredDispatched.status, 'expired_held_unknown');
  assert.ok((expiredDispatched.reserved_held ?? 0) >= 3000);
  assert.equal(expiredDispatched.actual_settled, 0);

  // Fire 3 concurrent calls past expiry -> ALL MUST fail-closed with BUDGET_EXCEEDED & 0 additional provider requests!
  const blockedPastExpiry = await Promise.allSettled(
    Array.from({ length: 3 }, (_, i) =>
      compute.invoke(f.access, f.model, { endpointId: ep.id, input: { prompt: `overdraft-check-${i}` } }),
    ),
  );
  for (const r of blockedPastExpiry) {
    assert.equal(r.status, 'rejected');
    assert.ok((r as PromiseRejectedResult).reason instanceof BudgetExceededError);
  }
  assert.equal(provider.count(), 1, 'Zero additional provider requests permitted while expired_held_unknown holds budget');

  // 8b. Gateway HTTP late reconciliation services: list_model_egress_reconciliations + reconcile_model_egress_reservation
  //     (settle -> replay same ledger_entry_id -> conflicting 409 RECONCILE_CONFLICT)!
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: DEV_TOKEN,
  });
  const host = createHostApp(
    config,
    f.db,
    f.capabilities,
    f.model.document.id,
    async () => principal,
    undefined,
    {
      licenseGate: false,
      warmKernel: false,
      modelEgress,
      compute: { allowLocalHttp: true, modelEgress },
    },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolveClose => {
    server.close(() => resolveClose());
    server.closeAllConnections?.();
  }));
  const gwBase = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const postGw = async (operation: string, body: unknown) => {
    const res = await fetch(`${gwBase}/ontology/services/${operation}`, {
      method: 'POST',
      headers: { authorization: `Bearer ${DEV_TOKEN}`, 'content-type': 'application/json' },
      body: JSON.stringify(body),
    });
    return { status: res.status, json: await res.json() as Record<string, unknown> };
  };

  const listed = await postGw('list_model_egress_reconciliations', { status: 'dispatched' });
  assert.equal(listed.status, 200);
  const items = listed.json.items as Array<{ reservationId: string; idempotencyKey: string; reconcilePending: boolean }>;
  assert.ok(items.some(item => item.reservationId === pendingResId && item.reconcilePending === true));

  // Late final settlement via Gateway HTTP!
  const settledHttp = await postGw('reconcile_model_egress_reservation', {
    reservationId: pendingResId,
    outcome: 'succeeded',
    actual: { input_tokens: 42, output_tokens: 18, actual_cost_microusd: 150 },
    providerRequestId: 'prov_compute_1',
  });
  assert.equal(settledHttp.status, 200, JSON.stringify(settledHttp.json));
  assert.equal(settledHttp.json.status, 'settled');
  assert.equal(settledHttp.json.replayed, false);
  assert.equal(settledHttp.json.reservedHeld, 0);
  assert.equal(settledHttp.json.actualSettled, 150);
  const immutableEntryId = String(settledHttp.json.ledgerEntryId);
  assert.ok(immutableEntryId.startsWith('le_'));

  // Identical replay via Gateway HTTP -> 200, replayed: true, EXACT SAME ledgerEntryId!
  const replayHttp = await postGw('reconcile_model_egress_reservation', {
    reservationId: pendingResId,
    outcome: 'succeeded',
    actual: { input_tokens: 42, output_tokens: 18, actual_cost_microusd: 150 },
    providerRequestId: 'prov_compute_1',
  });
  assert.equal(replayHttp.status, 200);
  assert.equal(replayHttp.json.replayed, true);
  assert.equal(replayHttp.json.ledgerEntryId, immutableEntryId);

  // Conflicting late settlement via Gateway HTTP -> 409 CONFLICT (RECONCILE_CONFLICT)!
  const conflictHttp = await postGw('reconcile_model_egress_reservation', {
    reservationId: pendingResId,
    outcome: 'failed_unbilled',
    actual: { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
  });
  assert.equal(conflictHttp.status, 409);
  assert.equal(conflictHttp.json.code, 'CONFLICT');
  assert.equal(conflictHttp.json.retryable, false);
  assert.equal((conflictHttp.json.details as Record<string, unknown>)?.ledgerCode, 'RECONCILE_CONFLICT');

  // After late settlement released reserved - actual (4500 - 150 = 4350 remaining), a new call succeeds cleanly!
  assert.equal(ledger.remainingBudget(), 4_500 - 150);
  const nextOk = await compute.invoke(f.access, f.model, { endpointId: ep.id, input: { prompt: 'after-late-settle' } });
  assert.equal(nextOk.status, 'succeeded');
  assert.equal(provider.count(), 2);
});

test('9. Two-service compatible FOUNDRY_AGENTS_BUDGET_URL harness (supports both loopback mock and live mdn-agents-api via FOUNDRY_TEST_LIVE_AGENTS_BUDGET_URL) over compiled dist/engine', async t => {
  const distRoot = resolve('dist/engine');
  if (!existsSync(resolve(distRoot, 'packages/runtime/model-egress.js'))) {
    t.skip('dist/engine not built');
    return;
  }
  const distModelEgress = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/model-egress.js')).href);
  const distCompute = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/compute-registry.js')).href);
  const distDatabase = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/database.js')).href);
  const { initializeDatabase } = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/schema.js')).href);
  const distMetadata = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/metadata.js')).href);
  const distAccess = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/access.js')).href);
  const distAssembly = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/assembly.js')).href);

  const liveUrl = process.env.FOUNDRY_TEST_LIVE_AGENTS_BUDGET_URL?.trim();
  const mockLedger = liveUrl ? undefined : await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);

  const targetBudgetUrl = liveUrl ?? mockLedger!.baseUrl;
  const leaseTtlSeconds = liveUrl ? Number(process.env.FOUNDRY_TEST_LIVE_LEASE_TTL_SECONDS ?? '2') : 2;
  const envCopy: Record<string, string | undefined> = {
    ...process.env,
    FOUNDRY_AGENTS_BUDGET_URL: targetBudgetUrl,
    FOUNDRY_AGENTS_BUDGET_TENANT_ID: process.env.FOUNDRY_AGENTS_BUDGET_TENANT_ID ?? TENANT_UUID,
    FOUNDRY_AGENTS_BUDGET_LEASE_TTL_SECONDS: String(leaseTtlSeconds),
    FOUNDRY_AGENTS_BUDGET_TIMEOUT_MS: '5000',
  };

  const schema = 'eigos_twosvc_f2_' + randomUUID().replaceAll('-', '');
  const db = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
  t.after(async () => {
    try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); } finally { await db.close(); }
  });
  await initializeDatabase(db);

  const gateway = distModelEgress.configuredModelEgress(db, { env: envCopy });
  const runtime = distAssembly.assembleRuntime(db, [], new Map(), new Map(), { modelEgress: gateway });
  const def = {
    id: 'TwoSvcF2Fixture',
    version: '1',
    objectTypes: [{
      apiName: 'Item',
      displayName: 'Item',
      description: 'Item',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: true },
      },
      interfaces: {},
    }],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [],
    dataSources: [],
  };
  const metadata = new distMetadata.Metadata(db, def.id);
  await distAccess.setGrants(db, 'pub', [{ resource: def.id, permission: 'manage_definition' }]);
  const publisher = await distAccess.Access.load(db, { owner: 'pub', scopes: [] });
  const model = await metadata.publish(def, runtime, publisher);
  await distAccess.setGrants(db, principal.owner, [
    ...distAccess.businessGrants(model),
    { resource: def.id, permission: 'edit_definition' },
  ]);
  const access = await distAccess.Access.load(db, principal);

  const compute = new distCompute.ComputeRegistry(db, { allowLocalHttp: true, modelEgress: gateway });
  const closedPort = await getUnreachableLoopbackPort();
  const deadEp = await compute.register(access, model, {
    name: 'twosvc-dead',
    version: '1.0.0',
    kind: 'llm_model',
    endpointUrl: `http://127.0.0.1:${closedPort}/compute/infer`,
    timeoutMs: 1500,
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
  });
  const liveEp = await compute.register(access, model, {
    name: 'twosvc-llm',
    version: '1.0.0',
    kind: 'llm_model',
    endpointUrl: `${provider.baseUrl}/compute/infer`,
    timeoutMs: 3000,
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
  });
  await distModelEgress.setModelClearance(db, {
    owner: access.principal.owner,
    provider: 'twosvc-dead',
    model: 'twosvc-dead:1.0.0',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await distModelEgress.setModelClearance(db, {
    owner: access.principal.owner,
    provider: 'twosvc-llm',
    model: 'twosvc-llm:1.0.0',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });

  if (mockLedger) {
    // Tight budget allowing ONLY 1 active reservation (~3082 microusd < 4500 < 2 * 3082)
    mockLedger.setMode({ kind: 'allow', budgetMicrousd: 4_500 });
  }

  // (1a) Provably unsent (ECONNREFUSED): provider requests === 0, reserved_held === 0, actual_settled === 0!
  const unsentInv = await compute.invoke(access, model, { endpointId: deadEp.id, input: { p: 'unsent' } });
  assert.equal(unsentInv.status, 'failed');
  assert.equal(provider.count(), 0);
  const unsentResId = unsentInv.budgetReservationId!;
  assert.ok(unsentResId);
  const unsentRead = await gateway.readLedgerReservation(unsentResId);
  assert.equal(unsentRead.reserved_held, 0);
  assert.equal(unsentRead.actual_settled, 0);

  // (1b) Explicitly unbilled (HTTP 400): provider requests === 1, reserved_held === 0, actual_settled === 0!
  provider.setMode({ kind: 'http_error', status: 400 });
  const unbilledInv = await compute.invoke(access, model, { endpointId: liveEp.id, input: { p: 'unbilled-400' } });
  assert.equal(unbilledInv.status, 'failed');
  assert.equal(provider.count(), 1);
  const unbilledRead = await gateway.readLedgerReservation(unbilledInv.budgetReservationId!);
  assert.equal(unbilledRead.reserved_held, 0);
  assert.equal(unbilledRead.actual_settled, 0);

  // (2) Provider accepts request, sends headers + partial payload, then destroys socket ->
  //     NO retry (provider requests === 2), non-retryable OUTCOME_UNKNOWN with reservation_id & idempotency_key,
  //     100% hold retained (`held_unknown`, reserved_held > 0, actual_settled === 0)!
  provider.setMode({ kind: 'disconnect_after_headers' });
  let disconnectErr: unknown;
  try {
    await compute.invoke(access, model, { endpointId: liveEp.id, input: { p: 'disconnect-mid-body' } });
  } catch (err) {
    disconnectErr = err;
  }
  assert.equal(provider.count(), 2, 'Countable provider must record strictly +1 request (zero retry)');
  const errObj = disconnectErr as { code?: string; retryable?: boolean; reservationId?: string; idempotencyKey?: string };
  assert.equal(errObj.code, 'OUTCOME_UNKNOWN');
  assert.equal(errObj.retryable, false);
  const heldId = errObj.reservationId!;
  assert.ok(heldId && errObj.idempotencyKey);
  const heldRead = await gateway.readLedgerReservation(heldId);
  assert.equal(heldRead.status, 'held_unknown');
  assert.ok((heldRead.reserved_held ?? 0) > 0);
  assert.equal(heldRead.actual_settled, 0);

  // (3) Advance past expires_at (virtual clock in mock mode, wall-clock delay in live mode) + fire concurrent calls!
  if (mockLedger) {
    mockLedger.advanceTimeMs((leaseTtlSeconds + 3) * 1000);
  } else {
    await delay((leaseTtlSeconds + 1) * 1000);
  }
  const pastExpiryRead = await gateway.readLedgerReservation(heldId);
  assert.ok(pastExpiryRead.status === 'expired_held_unknown' || pastExpiryRead.status === 'held_unknown');
  assert.equal(pastExpiryRead.reserved_held, heldRead.reserved_held, 'Conservative hold must retain 100% past lease expiry');
  assert.equal(pastExpiryRead.actual_settled, 0);

  if (mockLedger || process.env.FOUNDRY_TEST_LIVE_ASSERT_TIGHT_BUDGET === 'true') {
    provider.setMode({ kind: 'ok' });
    const racing = await Promise.allSettled(
      Array.from({ length: 3 }, (_, i) =>
        compute.invoke(access, model, { endpointId: liveEp.id, input: { p: `past-expiry-${i}` } }),
      ),
    );
    for (const r of racing) {
      assert.equal(r.status, 'rejected');
      assert.equal((r as PromiseRejectedResult).reason.code, 'BUDGET_EXCEEDED');
    }
    assert.equal(provider.count(), 2, '0 additional provider requests allowed while expired_held_unknown holds budget');
  }

  // (4) Late final usage receipt + duplicate replay + conflicting late receipt (409 RECONCILE_CONFLICT)!
  const settled = await gateway.reconcileReservation({
    reservationId: heldId,
    owner: principal.owner,
    outcome: 'succeeded',
    actual: { input_tokens: 42, output_tokens: 18, actual_cost_microusd: 150 },
    providerRequestId: 'prov_twosvc_late_1',
    authorizedOverride: true,
  });
  assert.equal(settled.ledgerStatus, 'settled');
  assert.ok(settled.ledgerEntryId);
  const finalRead = await gateway.readLedgerReservation(heldId);
  assert.equal(finalRead.status, 'settled');
  assert.equal(finalRead.reserved_held, 0);
  assert.equal(finalRead.actual_settled, 150);
  assert.equal(finalRead.ledger_entry_id, settled.ledgerEntryId);

  const replayed = await gateway.reconcileReservation({
    reservationId: heldId,
    owner: principal.owner,
    outcome: 'succeeded',
    actual: { input_tokens: 42, output_tokens: 18, actual_cost_microusd: 150 },
    providerRequestId: 'prov_twosvc_late_1',
  });
  assert.equal(replayed.reconciliation?.replayed, true);
  assert.equal(replayed.ledgerEntryId, settled.ledgerEntryId);

  await assert.rejects(
    gateway.reconcileReservation({
      reservationId: heldId,
      owner: principal.owner,
      outcome: 'succeeded',
      actual: { input_tokens: 99, output_tokens: 99, actual_cost_microusd: 999 },
    }),
    (err: { code?: string; retryable?: boolean }) => err.code === 'CONFLICT' && err.retryable === false,
  );
});

test('10. Fix Round 1 audit regressions over compiled dist/engine + PG17: Worker crash reclaim fence, replay/dispatch-drop conservative hold, fail-closed PG handle & actuals recovery, and strict (owner, tenant_id) Gateway binding', async t => {
  const distRoot = resolve('dist/engine');
  if (!existsSync(resolve(distRoot, 'packages/runtime/model-egress.js'))) {
    t.skip('dist/engine not built');
    return;
  }

  const distDatabase = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/database.js')).href);
  const { initializeDatabase } = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/schema.js')).href);
  const distMetadata = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/metadata.js')).href);
  const distAccess = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/access.js')).href);
  const distAssembly = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/assembly.js')).href);
  const distTasks = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/tasks.js')).href);
  const distModelEgress = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/model-egress.js')).href);
  const distHost = await import(pathToFileURL(resolve(distRoot, 'apps/gateway/host.js')).href);
  const distConfig = await import(pathToFileURL(resolve(distRoot, 'packages/core/config.js')).href);

  const runNodeChild = async (
    script: string,
    args: string[],
    envOverrides: Record<string, string | undefined> = {},
  ): Promise<{ code: number | null; stdout: string; stderr: string }> => {
    const child = spawn(process.execPath, ['--input-type=module', '-e', script, ...args], {
      cwd: resolve('.'),
      env: { ...process.env, ...envOverrides },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', chunk => { stdout += String(chunk); });
    child.stderr.on('data', chunk => { stderr += String(chunk); });
    const [code] = await once(child, 'exit') as [number | null];
    return { code, stdout, stderr };
  };

  const schema = 'eigos_audit_r1_' + randomUUID().replaceAll('-', '');
  const db = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
  t.after(async () => {
    try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); } finally { await db.close(); }
  });
  await initializeDatabase(db);

  const ledger = await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);
  ledger.setMode({ kind: 'allow', budgetMicrousd: 100_000 });

  const def = {
    id: 'AuditR1Fixture',
    version: '1',
    objectTypes: [{
      apiName: 'Item',
      displayName: 'Item',
      description: 'Item',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: true },
      },
      interfaces: {},
    }],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [],
    dataSources: [],
  };
  const runtime = distAssembly.assembleRuntime(db, [], new Map(), new Map());
  const metadata = new distMetadata.Metadata(db, def.id);
  await distAccess.setGrants(db, 'pub', [{ resource: def.id, permission: 'manage_definition' }]);
  const publisher = await distAccess.Access.load(db, { owner: 'pub', scopes: [] });
  const model = await metadata.publish(def, runtime, publisher);
  await distAccess.setGrants(db, principal.owner, [
    ...distAccess.businessGrants(model),
    { resource: def.id, permission: 'edit_definition' },
  ]);
  await distModelEgress.setModelClearance(db, {
    owner: principal.owner,
    provider: 'synthetic-llm',
    model: 'gpt-test-1',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });

  // =========================================================================
  // 10a. Finding #1: Real child-process Worker crash after provider headers ->
  //      reclaim increments `attempts` (1 -> 2, step = 0) but keeps stable logical
  //      idempotency_key & hits durable PG pre-send fence: 0 duplicate provider
  //      requests, 1 reservation total, and non-null PG tenant_id!
  // =========================================================================
  const tasks = new distTasks.Tasks(db, metadata);
  const crashTask = await tasks.submit(principal, { requestId: randomUUID(), message: 'crash after headers' });
  const workerChildScript = `
    import { pathToFileURL } from 'node:url';
    import { resolve } from 'node:path';
    const [schemaName, ontologyId, providerUrl, mode] = process.argv.slice(1);
    const { Database } = await import(pathToFileURL(resolve('dist/engine/packages/runtime/database.js')).href);
    const { Metadata } = await import(pathToFileURL(resolve('dist/engine/packages/runtime/metadata.js')).href);
    const { assembleRuntime } = await import(pathToFileURL(resolve('dist/engine/packages/runtime/assembly.js')).href);
    const { createWorker } = await import(pathToFileURL(resolve('dist/engine/apps/worker/start.js')).href);
    const db = new Database(process.env.EIGOS_TEST_DATABASE_URL, schemaName);
    const metadata = new Metadata(db, ontologyId);
    const runtime = assembleRuntime(db, [], new Map(), new Map());
    const driver = {
      model: 'gpt-test-1',
      provider: 'synthetic-llm',
      supportedModels: [{ provider: 'synthetic-llm', name: 'gpt-test-1' }],
      async run(prompt, _tools, signal) {
        const res = await fetch(providerUrl + '/agent/complete', {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ prompt }),
          signal,
        });
        if (mode === 'die') process.exit(38);
        await res.text();
        return { inputTokens: 10, outputTokens: 5, actualCostMicrousd: 25 };
      },
    };
    const worker = createWorker(db, metadata, runtime, driver, process.env);
    const ran = await worker.runOne();
    console.log(JSON.stringify({ ran }));
    await db.close();
  `;

  const workerEnv = {
    FOUNDRY_AGENTS_BUDGET_URL: ledger.baseUrl,
    FOUNDRY_AGENTS_BUDGET_TENANT_ID: TENANT_UUID,
    FOUNDRY_AGENTS_BUDGET_LEASE_TTL_SECONDS: '30',
  };
  const crashRun = await runNodeChild(workerChildScript, [schema, def.id, provider.baseUrl, 'die'], workerEnv);
  assert.equal(crashRun.code, 38, `Worker crash child should exit 38 (stderr=${crashRun.stderr})`);
  assert.equal(provider.count(), 1, 'Initial Worker run must send exactly 1 provider request before crash');
  assert.equal(ledger.reservations.length, 1);
  assert.equal(ledger.dispatches.length, 1);

  const workerReservationId = ledger.reservations[0]!.reservationId;
  const expectedWorkerKey = `foundry:ontology_agent:${crashTask.id}:step:0`;
  assert.equal(
    ledger.reservations[0]!.body.idempotency_key,
    expectedWorkerKey,
    'Worker idempotency_key must derive from stable logical call identity (taskId + step), never attempt',
  );
  const workerPgRows = (await db.query(
    `SELECT reservation_id, idempotency_key, owner, tenant_id, status
       FROM ${db.schema}.model_egress_reconciliations
      WHERE reservation_id = $1`,
    [workerReservationId],
  )).rows as Array<{
    reservation_id: string;
    idempotency_key: string;
    owner: string;
    tenant_id: string | null;
    status: string;
  }>;
  assert.equal(workerPgRows.length, 1);
  assert.equal(workerPgRows[0]!.tenant_id, TENANT_UUID, 'Worker PG handle must persist non-null tenant_id');
  assert.equal(workerPgRows[0]!.status, 'dispatched');
  assert.equal(workerPgRows[0]!.idempotency_key, expectedWorkerKey);

  // Expire task lease + ledger reservation lease, then spawn 2nd Worker reclaiming the same task!
  await db.query(`UPDATE ${db.schema}.tasks SET lease_until = now() - interval '1 second' WHERE id = $1`, [crashTask.id]);
  ledger.advanceTimeMs(120_000);
  const workerHeldBeforeReclaim = ledger.getReservationState(workerReservationId)!;
  assert.equal(workerHeldBeforeReclaim.status, 'expired_held_unknown');
  const budgetAfterFirstWorker = ledger.remainingBudget();

  const reclaimRun = await runNodeChild(workerChildScript, [schema, def.id, provider.baseUrl, 'restart'], workerEnv);
  assert.equal(reclaimRun.code, 0, `Reclaim Worker child must exit cleanly (stderr=${reclaimRun.stderr})`);
  assert.equal(provider.count(), 1, 'Reclaimed Worker MUST NOT emit a 2nd provider HTTP request (stays strictly 1)');
  assert.equal(ledger.reservations.length, 1, 'Reclaimed Worker MUST NOT allocate a 2nd reservation');
  assert.equal(ledger.dispatches.length, 1, 'Reclaimed Worker MUST NOT call /dispatch a 2nd time');
  assert.equal(ledger.remainingBudget(), budgetAfterFirstWorker, 'Budget must remain held once, zero double hold');

  const [reclaimedTaskRow] = (await db.query(
    `SELECT state, attempts, error FROM ${db.schema}.tasks WHERE id = $1`,
    [crashTask.id],
  )).rows as Array<{ state: string; attempts: number; error: string | null }>;
  assert.equal(reclaimedTaskRow?.attempts, 2, 'Task reclaim should have incremented attempts to 2');
  assert.equal(reclaimedTaskRow?.state, 'failed', 'Blocked reclaim must transition task to terminal failed without re-queuing');
  assert.match(reclaimedTaskRow?.error ?? '', /pre-send fence|reconcile existing handle/i);

  // =========================================================================
  // 10b. Finding #2: Block re-send on replayed/non-fresh reservations (BOTH
  //      with PG fence AND fresh PG schema) + NEVER compensate dropped
  //      /dispatch response with `unsent`!
  // =========================================================================
  const egressChildScript = `
    import { pathToFileURL } from 'node:url';
    import { resolve } from 'node:path';
    const [schemaName, ledgerUrl, providerUrl, reqJson, mode] = process.argv.slice(1);
    const { Database } = await import(pathToFileURL(resolve('dist/engine/packages/runtime/database.js')).href);
    const { AgentsBudgetLedgerClient, ModelEgressGateway } = await import(pathToFileURL(resolve('dist/engine/packages/runtime/model-egress.js')).href);
    const db = new Database(process.env.EIGOS_TEST_DATABASE_URL, schemaName);
    const gateway = new ModelEgressGateway({
      db,
      ledger: new AgentsBudgetLedgerClient({ baseUrl: ledgerUrl, reconcileMaxRetries: 0 }),
    });
    let result = { ok: true };
    try {
      await gateway.execute(JSON.parse(reqJson), async () => {
        await fetch(providerUrl + '/compute/infer', { method: 'POST', body: '{}' });
        if (mode === 'exit') process.exit(37);
        return { value: 1, usage: { input_tokens: 1, output_tokens: 1, actual_cost_microusd: 8 } };
      });
    } catch (err) {
      result = {
        ok: false,
        code: err.code ?? null,
        retryable: err.retryable ?? null,
        reason: err.reason ?? err.details?.reason ?? null,
        reservationId: err.reservationId ?? null,
      };
    }
    console.log(JSON.stringify(result));
    await db.close();
  `;
  const restartReq = {
    owner: principal.owner,
    tenantId: TENANT_UUID,
    route: 'compute_registry',
    provider: 'sim',
    model: 'llm',
    idempotencyKey: `audit-restart-${randomUUID()}`,
    estimate: { input_tokens: 12, max_output_tokens: 100 },
    leaseTtlSeconds: 2,
  };

  const exitChild = await runNodeChild(egressChildScript, [schema, ledger.baseUrl, provider.baseUrl, JSON.stringify(restartReq), 'exit']);
  assert.equal(exitChild.code, 37, `Egress crash child should exit 37 (stderr=${exitChild.stderr})`);
  assert.equal(provider.count(), 2, 'Crash child should have issued exactly 1 provider call (total 2)');
  const restartResId = ledger.reservations.at(-1)!.reservationId;
  const dispatchesAfterRestartCrash = ledger.dispatches.length;

  ledger.advanceTimeMs(5_000);
  assert.equal(ledger.getReservationState(restartResId)!.status, 'expired_held_unknown');

  // Replay same key with SAME PG schema -> blocked at durable PG pre-send fence!
  const replaySameDb = await runNodeChild(egressChildScript, [schema, ledger.baseUrl, provider.baseUrl, JSON.stringify(restartReq), 'retry']);
  assert.equal(replaySameDb.code, 0, replaySameDb.stderr);
  const replaySameJson = JSON.parse(replaySameDb.stdout.trim()) as Record<string, unknown>;
  assert.equal(replaySameJson.ok, false);
  assert.equal(replaySameJson.code, 'OUTCOME_UNKNOWN');
  assert.equal(replaySameJson.retryable, false);
  assert.equal(replaySameJson.reason, 'pre_send_fence_blocked');
  assert.equal(replaySameJson.reservationId, restartResId);
  assert.equal(provider.count(), 2, 'Same-DB replay must emit 0 additional provider requests');
  assert.equal(ledger.dispatches.length, dispatchesAfterRestartCrash);

  // Replay same key against a FRESH empty PG schema -> hits POST /v1/budgets/reservations (replayed=true, status=expired_held_unknown) -> MUST STILL BLOCK before /dispatch & provider!
  const freshSchema = 'eigos_audit_fresh_' + randomUUID().replaceAll('-', '');
  const freshDb = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, freshSchema);
  t.after(async () => {
    try { await freshDb.query(`DROP SCHEMA IF EXISTS ${freshDb.schema} CASCADE`); } finally { await freshDb.close(); }
  });
  await initializeDatabase(freshDb);
  const replayFreshDb = await runNodeChild(egressChildScript, [freshSchema, ledger.baseUrl, provider.baseUrl, JSON.stringify(restartReq), 'retry']);
  assert.equal(replayFreshDb.code, 0, replayFreshDb.stderr);
  const replayFreshJson = JSON.parse(replayFreshDb.stdout.trim()) as Record<string, unknown>;
  assert.equal(replayFreshJson.ok, false);
  assert.equal(replayFreshJson.code, 'OUTCOME_UNKNOWN');
  assert.equal(replayFreshJson.retryable, false);
  assert.equal(replayFreshJson.reason, 'reservation_replayed_or_non_fresh');
  assert.equal(replayFreshJson.reservationId, restartResId);
  assert.equal(provider.count(), 2, 'Fresh-DB replay after non-fresh reserve response MUST emit 0 provider requests');
  assert.equal(ledger.dispatches.length, dispatchesAfterRestartCrash, 'Fresh-DB replay MUST NOT call /dispatch');

  // Dropped /dispatch response after ledger committed `dispatched` -> MUST NOT call `unsent` & MUST emit 0 provider requests!
  const ledgerClient = new distModelEgress.AgentsBudgetLedgerClient({
    baseUrl: ledger.baseUrl,
    tenantId: TENANT_UUID,
    authToken: 'synthetic-only',
    reconcileMaxRetries: 0,
  });
  const gateway = new distModelEgress.ModelEgressGateway({ db, ledger: ledgerClient });
  const reconcilesBeforeDispatchDrop = ledger.reconcileAttemptCount();
  ledger.setDispatchMode({ kind: 'drop_after_commit' });
  let dispatchDropErr: unknown;
  try {
    await gateway.execute(
      {
        owner: principal.owner,
        tenantId: TENANT_UUID,
        route: 'compute_registry',
        provider: 'sim',
        model: 'llm',
        idempotencyKey: `audit-dispatch-drop-${randomUUID()}`,
        estimate: { input_tokens: 12, max_output_tokens: 100 },
        leaseTtlSeconds: 30,
      },
      async () => {
        await fetch(`${provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
        return { value: 1 };
      },
    );
  } catch (err) {
    dispatchDropErr = err;
  }
  ledger.setDispatchMode({ kind: 'ok' });
  const dropErrObj = dispatchDropErr as { code?: string; retryable?: boolean; reason?: string; reservationId?: string };
  assert.equal(dropErrObj.code, 'OUTCOME_UNKNOWN');
  assert.equal(dropErrObj.retryable, false);
  assert.equal(dropErrObj.reason, 'dispatch_fence_ambiguous');
  assert.equal(provider.count(), 2, 'Dropped /dispatch response must emit 0 provider requests');
  assert.equal(
    ledger.reconcileAttemptCount(),
    reconcilesBeforeDispatchDrop,
    'Dropped /dispatch response MUST NOT send reconcile(outcome="unsent") compensation',
  );
  const droppedDispatchState = ledger.getReservationState(dropErrObj.reservationId!)!;
  assert.equal(droppedDispatchState.status, 'dispatched');
  assert.ok(droppedDispatchState.reservedHeld > 0, 'Hold must remain 100% intact when /dispatch response was dropped');

  // Verify hardened mock ledger directly rejects `unsent` on already-dispatched reservation with 409!
  const directUnsentRes = await fetch(`${ledger.baseUrl}/v1/budgets/reservations/${encodeURIComponent(dropErrObj.reservationId!)}/reconcile`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      outcome: 'unsent',
      actual: { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
      provider_request_id: null,
      error_code: 'forged_unsent',
    }),
  });
  assert.equal(directUnsentRes.status, 409, 'Hardened ledger must reject `unsent` on dispatched reservation with 409');
  assert.equal(ledger.getReservationState(dropErrObj.reservationId!)!.reservedHeld, droppedDispatchState.reservedHeld);

  // =========================================================================
  // 10c. Finding #3: Fail-closed durable PG handle write BEFORE /dispatch &
  //      provider (CHECK(false) -> 0 provider requests, fresh reservation
  //      released via `unsent`) + complete `actual_*` persistence & deterministic
  //      recovery when reconcile drops response after commit!
  // =========================================================================
  const budgetBeforeCheckFail = ledger.remainingBudget();
  const dispatchesBeforeCheckFail = ledger.dispatches.length;
  await db.query(`ALTER TABLE ${db.schema}.model_egress_reconciliations ADD CONSTRAINT reject_new CHECK(false) NOT VALID`);
  let checkFailErr: unknown;
  try {
    await gateway.execute(
      {
        owner: principal.owner,
        tenantId: TENANT_UUID,
        route: 'compute_registry',
        provider: 'sim',
        model: 'llm',
        idempotencyKey: `audit-pg-check-fail-${randomUUID()}`,
        estimate: { input_tokens: 12, max_output_tokens: 100 },
        leaseTtlSeconds: 30,
      },
      async () => {
        await fetch(`${provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
        return { value: 1 };
      },
    );
  } catch (err) {
    checkFailErr = err;
  } finally {
    await db.query(`ALTER TABLE ${db.schema}.model_egress_reconciliations DROP CONSTRAINT IF EXISTS reject_new`);
  }
  const pgErrObj = checkFailErr as { code?: string; retryable?: boolean; details?: Record<string, unknown> };
  assert.equal(pgErrObj.code, 'UNAVAILABLE');
  assert.equal(pgErrObj.retryable, false);
  assert.equal(pgErrObj.details?.failClosed, true);
  assert.equal(pgErrObj.details?.reason, 'reconciliation_handle_persist_failed');
  assert.equal(provider.count(), 2, 'PG handle write failure MUST block BEFORE provider HTTP (0 provider requests)');
  assert.equal(ledger.dispatches.length, dispatchesBeforeCheckFail, 'PG handle write failure MUST block BEFORE /dispatch');
  assert.equal(ledger.remainingBudget(), budgetBeforeCheckFail, 'Pre-dispatch PG write failure must release fresh hold via unsent');
  assert.equal(ledger.reconciles.at(-1)!.body.outcome, 'unsent');

  // Reconcile response dropped after ledger settled -> PG handle MUST already hold exact actuals (`17, 23, 88, prov_exact_88`),
  // enabling deterministic recovery WITHOUT resupplying `outcome` or `actual`!
  const budgetBeforeExact = ledger.remainingBudget();
  ledger.setReconcileMode({ kind: 'drop_after_commit' });
  let dropSettleErr: unknown;
  try {
    await gateway.execute(
      {
        owner: principal.owner,
        tenantId: TENANT_UUID,
        route: 'compute_registry',
        provider: 'sim',
        model: 'llm',
        idempotencyKey: `audit-exact-actuals-${randomUUID()}`,
        estimate: { input_tokens: 12, max_output_tokens: 100 },
        leaseTtlSeconds: 30,
      },
      async () => {
        await fetch(`${provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
        return {
          value: 1,
          usage: { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 },
          providerRequestId: 'prov_exact_88',
        };
      },
    );
  } catch (err) {
    dropSettleErr = err;
  }
  ledger.setReconcileMode({ kind: 'ok' });
  assert.equal(provider.count(), 3, 'Dropped reconcile response must emit strictly 1 provider call (zero retry)');
  const settlePendingObj = dropSettleErr as { code?: string; retryable?: boolean; reservationId?: string };
  assert.equal(settlePendingObj.code, 'BUDGET_RECONCILE_PENDING');
  assert.equal(settlePendingObj.retryable, false);
  const exactResId = settlePendingObj.reservationId!;

  const persistedExact = await gateway.getReconciliationHandle(exactResId, { owner: principal.owner, tenantId: TENANT_UUID });
  assert.ok(persistedExact);
  assert.equal(persistedExact.reconcilePending, true);
  assert.equal(persistedExact.outcome, 'succeeded');
  assert.equal(persistedExact.actualInputTokens, 17);
  assert.equal(persistedExact.actualOutputTokens, 23);
  assert.equal(persistedExact.actualCostMicrousd, 88);
  assert.equal(persistedExact.providerRequestId, 'prov_exact_88');

  // 6 concurrent recovery calls omitting `outcome`/`actual` (reconstructed from PG!) + 1 conflicting call (999)!
  const recoveryResults = await Promise.allSettled([
    ...Array.from({ length: 6 }, () => gateway.reconcileReservation({ reservationId: exactResId, owner: principal.owner })),
    gateway.reconcileReservation({
      reservationId: exactResId,
      owner: principal.owner,
      outcome: 'succeeded',
      actual: { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 999 },
    }),
  ]);
  const okEntries = recoveryResults.slice(0, 6).map(r => {
    assert.equal(r.status, 'fulfilled');
    return (r as PromiseFulfilledResult<{ ledgerEntryId: string | null }>).value.ledgerEntryId;
  });
  assert.ok(okEntries[0]?.startsWith('le_'));
  assert.ok(okEntries.every(id => id === okEntries[0]), 'All 6 concurrent recovery replays must return identical ledgerEntryId');
  assert.equal(recoveryResults[6]!.status, 'rejected');
  assert.equal(((recoveryResults[6] as PromiseRejectedResult).reason as { code?: string }).code, 'CONFLICT');
  assert.equal(ledger.remainingBudget(), budgetBeforeExact - 88, 'Deterministic recovery must deduct exact persisted 88 microusd once');

  // =========================================================================
  // 10d. Finding #4: Strict local handle binding, dispatched-`unsent` 409
  //      rejection, and mandatory `(owner, tenant_id)` isolation on Gateway!
  // =========================================================================
  const config = distConfig.readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: DEV_TOKEN,
  });
  const host = distHost.createHostApp(
    config,
    db,
    runtime,
    def.id,
    async (tok: string) => (tok === DEV_TOKEN ? principal : undefined),
    undefined,
    { licenseGate: false, warmKernel: false, modelEgress: gateway },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolveClose => {
    server.close(() => resolveClose());
    server.closeAllConnections?.();
  }));
  const gwBase = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const postGw = async (operation: string, body: unknown, auth = true) => {
    const res = await fetch(`${gwBase}/ontology/services/${operation}`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        ...(auth ? { authorization: `Bearer ${DEV_TOKEN}` } : {}),
      },
      body: JSON.stringify(body),
    });
    return { status: res.status, json: await res.json() as Record<string, unknown> };
  };

  // Unauthenticated request -> 401
  assert.equal((await postGw('list_model_egress_reconciliations', {}, false)).status, 401);

  // Create a handle under the SAME owner (`principal.owner`) for Tenant B!
  const TENANT_B = '22222222-2222-4333-8444-555555555555';
  const tenantBSession = await gateway.begin({
    owner: principal.owner,
    tenantId: TENANT_B,
    route: 'compute_registry',
    provider: 'sim',
    model: 'llm',
    estimate: { input_tokens: 100, max_output_tokens: 100 },
    leaseTtlSeconds: 30,
  });
  await tenantBSession.markDispatching();
  await tenantBSession.cancel();
  const tenantBResId = tenantBSession.reservation!.reservation_id;

  // Default Tenant A listing MUST NOT see Tenant B handles and MUST contain ZERO null tenantIds!
  const listedA = await postGw('list_model_egress_reconciliations', {});
  assert.equal(listedA.status, 200);
  const listedItems = listedA.json.items as Array<{ reservationId: string; tenantId: string | null }>;
  assert.ok(listedItems.length >= 2, 'Tenant A should see its own handles (including Worker handle)');
  assert.ok(listedItems.some(i => i.reservationId === workerReservationId), 'Worker handle must be visible under Tenant A');
  assert.ok(listedItems.every(i => i.tenantId === TENANT_UUID), `All listed handles must belong strictly to Tenant A (got ${JSON.stringify(listedItems.map(i => i.tenantId))})`);
  assert.ok(!listedItems.some(i => i.reservationId === tenantBResId), 'Tenant B handle MUST NOT leak into Tenant A list');

  const ledgerAttemptsBeforeRejections = ledger.reconcileAttemptCount();

  // Cross-tenant reconcile (Tenant A targeting Tenant B handle under same owner) -> 404, 0 ledger calls!
  const crossTenantRes = await postGw('reconcile_model_egress_reservation', {
    reservationId: tenantBResId,
    outcome: 'failed_unbilled',
  });
  assert.equal(crossTenantRes.status, 404);
  assert.equal(ledger.reconcileAttemptCount(), ledgerAttemptsBeforeRejections, 'Cross-tenant reconcile MUST NOT hit Agents ledger');

  // Different-owner handle -> 404, 0 ledger calls!
  await db.query(`UPDATE ${db.schema}.model_egress_reconciliations SET owner = 'different-owner' WHERE reservation_id = $1`, [tenantBResId]);
  const diffOwnerRes = await postGw('reconcile_model_egress_reservation', {
    reservationId: tenantBResId,
    outcome: 'failed_unbilled',
  });
  assert.equal(diffOwnerRes.status, 404);
  assert.equal(ledger.reconcileAttemptCount(), ledgerAttemptsBeforeRejections, 'Different-owner reconcile MUST NOT hit Agents ledger');

  // Missing local PG handle (deleted row) -> 404 fail-closed, 0 ledger calls!
  await db.query(`DELETE FROM ${db.schema}.model_egress_reconciliations WHERE reservation_id = $1`, [tenantBResId]);
  const missingLocalRes = await postGw('reconcile_model_egress_reservation', {
    reservationId: tenantBResId,
    outcome: 'failed_unbilled',
  });
  assert.equal(missingLocalRes.status, 404);
  assert.equal(ledger.reconcileAttemptCount(), ledgerAttemptsBeforeRejections, 'Missing local PG handle MUST NOT forward to Agents ledger');

  // Caller's OWN Tenant A already-dispatched handle submitting `outcome: 'unsent'` -> 409 CONFLICT, 0 ledger calls, hold preserved!
  const workerHeldBeforeUnsent = ledger.getReservationState(workerReservationId)!.reservedHeld;
  assert.ok(workerHeldBeforeUnsent > 0);
  const ownerUnsentRes = await postGw('reconcile_model_egress_reservation', {
    reservationId: workerReservationId,
    outcome: 'unsent',
  });
  assert.equal(ownerUnsentRes.status, 409);
  assert.equal(ownerUnsentRes.json.code, 'CONFLICT');
  assert.equal(ownerUnsentRes.json.retryable, false);
  assert.equal((ownerUnsentRes.json.details as Record<string, unknown>)?.reason, 'dispatched_unsent_forbidden');
  assert.equal(ledger.reconcileAttemptCount(), ledgerAttemptsBeforeRejections, 'Dispatched-unsent rejection MUST happen locally before hitting Agents ledger');
  assert.equal(ledger.getReservationState(workerReservationId)!.reservedHeld, workerHeldBeforeUnsent, 'Hold must remain 100% preserved');
});

test('11. Fix Round 2 audit regressions over compiled dist/engine + PG17: trusted/immutable reconciliation receipts, reclaim-stable multi-function invocation keys, post-send actual_* failure recovery, and pre-send 0-row UPDATE guard', async t => {
  const distRoot = resolve('dist/engine');
  if (!existsSync(resolve(distRoot, 'packages/runtime/model-egress.js'))) {
    t.skip('dist/engine not built');
    return;
  }

  const distDatabase = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/database.js')).href);
  const { initializeDatabase } = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/schema.js')).href);
  const distMetadata = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/metadata.js')).href);
  const distAccess = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/access.js')).href);
  const distAssembly = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/assembly.js')).href);
  const distObjects = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/objects.js')).href);
  const distModelEgress = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/model-egress.js')).href);
  const distComponentModels = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/component-models.js')).href);
  const distFnInvocations = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/function-invocations.js')).href);
  const distHost = await import(pathToFileURL(resolve(distRoot, 'apps/gateway/host.js')).href);
  const distConfig = await import(pathToFileURL(resolve(distRoot, 'packages/core/config.js')).href);

  const schema = 'eigos_audit_r2_' + randomUUID().replaceAll('-', '');
  const db = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
  t.after(async () => {
    try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); } finally { await db.close(); }
  });
  await initializeDatabase(db);

  const ledger = await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);
  ledger.setMode({ kind: 'allow', budgetMicrousd: 100_000 });

  const def = {
    id: 'AuditR2Fixture',
    version: '1',
    objectTypes: [{
      apiName: 'Item',
      displayName: 'Item',
      description: 'Item',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: true },
      },
      interfaces: {},
    }],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [],
    dataSources: [],
  };
  const runtime = distAssembly.assembleRuntime(db, [], new Map(), new Map());
  const metadata = new distMetadata.Metadata(db, def.id);
  await distAccess.setGrants(db, 'pub', [{ resource: def.id, permission: 'manage_definition' }]);
  const publisher = await distAccess.Access.load(db, { owner: 'pub', scopes: [] });
  const model = await metadata.publish(def, runtime, publisher);
  await distAccess.setGrants(db, principal.owner, [
    ...distAccess.businessGrants(model),
    { resource: def.id, permission: 'manage_definition' },
    { resource: def.id, permission: 'edit_definition' },
  ]);
  const access = await distAccess.Access.load(db, principal);
  const objects = new distObjects.Objects(db, model, access);
  await distModelEgress.setModelClearance(db, {
    owner: principal.owner,
    provider: 'synthetic-llm',
    model: 'gpt-test-1',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });

  const ledgerClient = new distModelEgress.AgentsBudgetLedgerClient({
    baseUrl: ledger.baseUrl,
    tenantId: TENANT_UUID,
    reconcileMaxRetries: 0,
  });
  const gateway = new distModelEgress.ModelEgressGateway({ db, ledger: ledgerClient });

  const OPERATOR_TOKEN = 'wave1-f2-reconcile-operator-token-'.repeat(2);
  const operatorPrincipal = {
    ...principal,
    scopes: [...principal.scopes, distModelEgress.MODEL_EGRESS_RECONCILE_OVERRIDE_SCOPE],
  };

  const config = distConfig.readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: DEV_TOKEN,
  });
  const host = distHost.createHostApp(
    config,
    db,
    runtime,
    def.id,
    async (tok: string) => (tok === DEV_TOKEN ? principal : tok === OPERATOR_TOKEN ? operatorPrincipal : undefined),
    undefined,
    { licenseGate: false, warmKernel: false, modelEgress: gateway },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolveClose => {
    server.close(() => resolveClose());
    server.closeAllConnections?.();
  }));
  const gwBase = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const postGw = async (operation: string, body: unknown, token: string = DEV_TOKEN) => {
    const res = await fetch(`${gwBase}/ontology/services/${operation}`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${token}`,
      },
      body: JSON.stringify(body),
    });
    return { status: res.status, json: await res.json() as Record<string, unknown> };
  };

  // =========================================================================
  // 11a. Probe 1: Trusted reconciliation receipts & immutable persisted facts!
  //      - Unknown-outcome handle: ordinary caller gets 409 on `unsent` and
  //        403 FORBIDDEN on unverified `failed_unbilled`/`succeeded` (0 ledger calls);
  //        dedicated operator scope `budget:reconcile:override` settles cleanly.
  //      - Persisted final facts (17/23/88, record-88): conflicting override
  //        (0/0/0, override) rejected 409 for BOTH ordinary & operator callers
  //        without touching PG or ledger; ordinary caller replay succeeds with 88!
  // =========================================================================
  const unknownSession = await gateway.begin({
    owner: principal.owner,
    tenantId: TENANT_UUID,
    route: 'compute_registry',
    provider: 'sim',
    model: 'llm',
    idempotencyKey: `r2-unknown-${randomUUID()}`,
    estimate: { input_tokens: 20, max_output_tokens: 100 },
    leaseTtlSeconds: 10,
  });
  await unknownSession.markDispatching();
  const unknownResId = unknownSession.reservation!.reservation_id;
  // Simulate crash after dispatch + lease expiry -> expired_held_unknown with no persisted final outcome!
  const unknownHandleAfterDispatch = await gateway.getReconciliationHandle(unknownResId, { owner: principal.owner, tenantId: TENANT_UUID });
  assert.equal(unknownHandleAfterDispatch?.status, 'dispatched');
  assert.equal(unknownHandleAfterDispatch?.reconcilePending, true, 'Pre-send dispatched transition must atomically mark reconcilePending=true');
  ledger.advanceTimeMs(60_000);
  const heldUnknownBefore = ledger.getReservationState(unknownResId)!.reservedHeld;
  assert.ok(heldUnknownBefore > 0);
  const attemptsBeforeProbe1 = ledger.reconcileAttemptCount();

  // Ordinary caller: `unsent` -> 409, `failed_unbilled` -> 403, `succeeded` -> 403 (0 ledger calls, hold untouched!)
  const ordUnsent = await postGw('reconcile_model_egress_reservation', { reservationId: unknownResId, outcome: 'unsent' });
  assert.equal(ordUnsent.status, 409);
  assert.equal((ordUnsent.json.details as Record<string, unknown>)?.reason, 'dispatched_unsent_forbidden');

  const ordFailedUnbilled = await postGw('reconcile_model_egress_reservation', { reservationId: unknownResId, outcome: 'failed_unbilled' });
  assert.equal(ordFailedUnbilled.status, 403, `Ordinary caller must get 403 on unknown failed_unbilled (got ${JSON.stringify(ordFailedUnbilled)})`);
  assert.equal(ordFailedUnbilled.json.code, 'FORBIDDEN');
  assert.equal(ordFailedUnbilled.json.retryable, false);
  assert.equal((ordFailedUnbilled.json.details as Record<string, unknown>)?.reason, 'reconcile_override_unauthorized');
  assert.equal((ordFailedUnbilled.json.details as Record<string, unknown>)?.requiredScope, distModelEgress.MODEL_EGRESS_RECONCILE_OVERRIDE_SCOPE);

  const ordArbitrarySucceeded = await postGw('reconcile_model_egress_reservation', {
    reservationId: unknownResId,
    outcome: 'succeeded',
    actual: { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
  });
  assert.equal(ordArbitrarySucceeded.status, 403);
  assert.equal(ordArbitrarySucceeded.json.code, 'FORBIDDEN');
  assert.equal(ledger.reconcileAttemptCount(), attemptsBeforeProbe1, 'Blocked ordinary calls MUST NOT hit Agents ledger');
  assert.equal(ledger.getReservationState(unknownResId)!.reservedHeld, heldUnknownBefore, 'Conservative hold must stay 100% untouched');

  // Dedicated operator scope (`budget:reconcile:override`) settles unknown outcome cleanly!
  const opSettled = await postGw(
    'reconcile_model_egress_reservation',
    { reservationId: unknownResId, outcome: 'failed_unbilled', errorCode: 'operator_verified_unbilled' },
    OPERATOR_TOKEN,
  );
  assert.equal(opSettled.status, 200, JSON.stringify(opSettled));
  assert.equal(opSettled.json.status, 'released');
  assert.equal(opSettled.json.outcome, 'failed_unbilled');
  assert.equal(opSettled.json.reservedHeld, 0);
  assert.equal(opSettled.json.actualSettled, 0);
  assert.equal(ledger.remainingBudget(), 100_000, 'Authorized operator settlement releases unknown hold cleanly');

  // Reconcile 503 while PG persisted exact facts (17/23/88, record-88):
  ledger.setReconcileMode({ kind: 'http_error', status: 503 });
  let pending503Err: unknown;
  try {
    await gateway.execute(
      {
        owner: principal.owner,
        tenantId: TENANT_UUID,
        route: 'compute_registry',
        provider: 'sim',
        model: 'llm',
        idempotencyKey: `r2-immutable-${randomUUID()}`,
        estimate: { input_tokens: 20, max_output_tokens: 100 },
        leaseTtlSeconds: 60,
      },
      async () => {
        await fetch(`${provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
        return {
          value: 1,
          usage: { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 },
          providerRequestId: 'record-88',
        };
      },
    );
  } catch (err) {
    pending503Err = err;
  }
  assert.equal((pending503Err as { code?: string }).code, 'BUDGET_RECONCILE_PENDING');
  const immutableResId = (pending503Err as { reservationId: string }).reservationId;
  assert.equal(provider.count(), 1);
  ledger.setReconcileMode({ kind: 'ok' });

  const attemptsBeforeOverride = ledger.reconcileAttemptCount();
  // Conflicting override by ordinary caller -> 409 CONFLICT, 0 ledger calls, PG facts untouched!
  const ordOverride = await postGw('reconcile_model_egress_reservation', {
    reservationId: immutableResId,
    outcome: 'succeeded',
    actual: { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
    providerRequestId: 'override',
  });
  assert.equal(ordOverride.status, 409);
  assert.equal(ordOverride.json.code, 'CONFLICT');
  assert.equal((ordOverride.json.details as Record<string, unknown>)?.reason, 'reconcile_facts_immutable');
  assert.equal((ordOverride.json.details as Record<string, unknown>)?.ledgerCode, 'RECONCILE_CONFLICT');

  // Even authorized operator CANNOT overwrite immutable persisted PG facts -> 409 CONFLICT!
  const opOverride = await postGw(
    'reconcile_model_egress_reservation',
    {
      reservationId: immutableResId,
      outcome: 'succeeded',
      actual: { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
      providerRequestId: 'override',
    },
    OPERATOR_TOKEN,
  );
  assert.equal(opOverride.status, 409);
  assert.equal(ledger.reconcileAttemptCount(), attemptsBeforeOverride, 'Conflicting overrides MUST reject locally with 0 ledger calls');

  const pgBeforeReplay = await gateway.getReconciliationHandle(immutableResId, { owner: principal.owner, tenantId: TENANT_UUID });
  assert.equal(pgBeforeReplay?.actualInputTokens, 17);
  assert.equal(pgBeforeReplay?.actualOutputTokens, 23);
  assert.equal(pgBeforeReplay?.actualCostMicrousd, 88);
  assert.equal(pgBeforeReplay?.providerRequestId, 'record-88');
  assert.equal(pgBeforeReplay?.reconcilePending, true);

  // Ordinary caller replays immutable persisted PG facts -> 200 OK, settles exact 88, PG preserved!
  const ordReplay = await postGw('reconcile_model_egress_reservation', { reservationId: immutableResId });
  assert.equal(ordReplay.status, 200, JSON.stringify(ordReplay));
  assert.equal(ordReplay.json.status, 'settled');
  assert.equal(ordReplay.json.actualSettled, 88);
  assert.equal(ordReplay.json.reservedHeld, 0);
  const pgAfterReplay = await gateway.getReconciliationHandle(immutableResId, { owner: principal.owner, tenantId: TENANT_UUID });
  assert.equal(pgAfterReplay?.status, 'settled');
  assert.equal(pgAfterReplay?.reconcilePending, false);
  assert.equal(pgAfterReplay?.actualInputTokens, 17);
  assert.equal(pgAfterReplay?.actualOutputTokens, 23);
  assert.equal(pgAfterReplay?.actualCostMicrousd, 88);
  assert.equal(pgAfterReplay?.providerRequestId, 'record-88');

  // =========================================================================
  // 11b. Probe 2: Reclaim-stable logical invocation identity across distinct
  //      Functions within the same taskId (no operationId):
  //      FnA (2 calls to W) + FnB (1st call to W) ALL succeed (+3 provider calls),
  //      while reclaiming FnA call #1 hits the durable pre-send fence (0 re-send)!
  // =========================================================================
  const distCm = new distComponentModels.ComponentModels(
    db,
    {
      W: {
        provider: 'synthetic-llm',
        model: 'gpt-test-1',
        endpoint: `${provider.baseUrl}/v1/chat/completions`,
        secret: 's',
        maxTokens: 32,
      },
    },
    { get: async () => 'sec' },
    fetch,
    { modelEgress: gateway, allowLocalHttp: true },
  );
  const sharedTaskId = randomUUID();
  const baseCtx = { principal, objects, taskId: sharedTaskId, signal: AbortSignal.timeout(30_000) };
  const runModelCall = async (msg: string, ctx: Record<string, unknown>, metrics?: unknown) => {
    for await (const _chunk of distCm.generate('W', [{ role: 'user', content: msg }], ctx, ctx.signal, metrics)) {
      // consume stream
    }
  };
  const fnInvocations = new distFnInvocations.FunctionInvocations(db);
  const countBeforeMulti = provider.count();
  const resCountBeforeMulti = ledger.reservations.length;

  await fnInvocations.measure(model, 'FnA', '1', principal, baseCtx.signal, async (metrics: unknown) => {
    await runModelCall('first', baseCtx, metrics);
    await runModelCall('second', baseCtx, metrics);
  });
  await fnInvocations.measure(model, 'FnB', '1', principal, baseCtx.signal, async (metrics: unknown) => {
    await runModelCall('third', baseCtx, metrics);
  });
  assert.equal(provider.count(), countBeforeMulti + 3, 'FnA (2 calls) + FnB (1st call) under same taskId must all succeed (+3 calls)');
  const multiKeys = ledger.reservations.slice(resCountBeforeMulti).map(r => r.body.idempotency_key);
  assert.equal(multiKeys.length, 3);
  assert.ok(multiKeys[0]!.includes(':fn:FnA:W:1'), `Unexpected FnA #1 key: ${multiKeys[0]}`);
  assert.ok(multiKeys[1]!.includes(':fn:FnA:W:2'), `Unexpected FnA #2 key: ${multiKeys[1]}`);
  assert.ok(multiKeys[2]!.includes(':fn:FnB:W:1'), `Unexpected FnB #1 key: ${multiKeys[2]}`);

  // Reclaiming the SAME logical call (FnA call #1 on same taskId) MUST collide on the exact fence -> 0 re-sends!
  await assert.rejects(
    fnInvocations.measure(model, 'FnA', '1', principal, baseCtx.signal, async (metrics: unknown) => {
      await runModelCall('first-reclaimed', baseCtx, metrics);
    }),
    (err: { code?: string; retryable?: boolean; reason?: string }) =>
      err.code === 'OUTCOME_UNKNOWN' && err.retryable === false && err.reason === 'pre_send_fence_blocked',
  );
  assert.equal(provider.count(), countBeforeMulti + 3, 'Reclaimed FnA call #1 must emit 0 additional provider HTTP requests');

  // Verify explicit FunctionContext.invocationKey (agent.ts step:0:fn:1:FnA vs step:0:fn:2:FnA) allows calling the SAME function twice in one task step while blocking reclaim of slot 1!
  await fnInvocations.measure(
    model,
    'FnA',
    '1',
    principal,
    baseCtx.signal,
    async (metrics: unknown) => {
      await runModelCall('agent-slot-1', { ...baseCtx, invocationKey: 'step:0:fn:1:FnA' }, metrics);
    },
    { invocationKey: 'step:0:fn:1:FnA' },
  );
  await fnInvocations.measure(
    model,
    'FnA',
    '1',
    principal,
    baseCtx.signal,
    async (metrics: unknown) => {
      await runModelCall('agent-slot-2', { ...baseCtx, invocationKey: 'step:0:fn:2:FnA' }, metrics);
    },
    { invocationKey: 'step:0:fn:2:FnA' },
  );
  assert.equal(provider.count(), countBeforeMulti + 5);
  await assert.rejects(
    fnInvocations.measure(
      model,
      'FnA',
      '1',
      principal,
      baseCtx.signal,
      async (metrics: unknown) => {
        await runModelCall('agent-slot-1-reclaimed', { ...baseCtx, invocationKey: 'step:0:fn:1:FnA' }, metrics);
      },
      { invocationKey: 'step:0:fn:1:FnA' },
    ),
    (err: { code?: string; reason?: string }) => err.code === 'OUTCOME_UNKNOWN' && err.reason === 'pre_send_fence_blocked',
  );
  assert.equal(provider.count(), countBeforeMulti + 5);

  // =========================================================================
  // 11c. Probe 3: (a) Post-send actual_cost_microusd write rejection + 503
  //      reconcile leaves pending=true, discoverable, zero re-send, and
  //      recovers cleanly without CONFLICT; (b) BEFORE UPDATE 0-row trigger
  //      on `dispatched` blocks BEFORE provider send (0 extra sends)!
  // =========================================================================
  const tableName = `${db.schema}.model_egress_reconciliations`;
  const countBeforePostFail = provider.count();
  ledger.setReconcileMode({ kind: 'http_error', status: 503 });
  await db.query(`ALTER TABLE ${tableName} ADD CONSTRAINT reject_actual CHECK(actual_cost_microusd IS NULL) NOT VALID`);
  const postFailKey = `r2-postfail-${randomUUID()}`;
  let postFailErr: unknown;
  try {
    await gateway.execute(
      {
        owner: principal.owner,
        tenantId: TENANT_UUID,
        route: 'compute_registry',
        provider: 'sim',
        model: 'llm',
        idempotencyKey: postFailKey,
        estimate: { input_tokens: 12, max_output_tokens: 100 },
        leaseTtlSeconds: 60,
      },
      async () => {
        await fetch(`${provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
        return {
          value: 1,
          usage: { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 },
          providerRequestId: 'real-88',
        };
      },
    );
  } catch (err) {
    postFailErr = err;
  } finally {
    await db.query(`ALTER TABLE ${tableName} DROP CONSTRAINT IF EXISTS reject_actual`);
  }
  ledger.setReconcileMode({ kind: 'ok' });

  assert.equal((postFailErr as { code?: string }).code, 'BUDGET_RECONCILE_PENDING');
  assert.equal((postFailErr as { retryable?: boolean }).retryable, false);
  assert.equal(provider.count(), countBeforePostFail + 1, 'Post-send failure must emit strictly 1 provider call (zero retry)');
  const postFailResId = (postFailErr as { reservationId: string }).reservationId;

  const postFailHandle = await gateway.getReconciliationHandle(postFailResId, { owner: principal.owner, tenantId: TENANT_UUID });
  assert.ok(postFailHandle);
  assert.equal(postFailHandle.status, 'dispatched');
  assert.equal(postFailHandle.reconcilePending, true, 'Post-send PG actuals failure MUST leave reconcilePending=true');
  assert.equal(postFailHandle.outcome, 'outcome_unknown');
  assert.equal(postFailHandle.actualCostMicrousd, null);
  assert.equal(postFailHandle.errorCode, 'pg_actuals_persist_failed');

  // Must be discoverable via list_model_egress_reconciliations!
  const listedPending = await postGw('list_model_egress_reconciliations', { status: 'dispatched' });
  assert.equal(listedPending.status, 200);
  assert.ok(
    (listedPending.json.items as Array<{ reservationId: string; reconcilePending: boolean }>).some(
      i => i.reservationId === postFailResId && i.reconcilePending === true,
    ),
    'Post-send failed handle must remain discoverable as pending',
  );

  // Replaying same idempotencyKey MUST NOT re-send!
  await assert.rejects(
    gateway.execute(
      {
        owner: principal.owner,
        tenantId: TENANT_UUID,
        route: 'compute_registry',
        provider: 'sim',
        model: 'llm',
        idempotencyKey: postFailKey,
        estimate: { input_tokens: 12, max_output_tokens: 100 },
        leaseTtlSeconds: 60,
      },
      async () => {
        await fetch(`${provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
        return { value: 1 };
      },
    ),
    (err: { code?: string; reason?: string }) => err.code === 'OUTCOME_UNKNOWN' && err.reason === 'pre_send_fence_blocked',
  );
  assert.equal(provider.count(), countBeforePostFail + 1, 'Replay after postfail must emit 0 extra sends');

  // Once fault clears, handle recovery WITHOUT explicit outcome succeeds cleanly (transitions dispatched -> held_unknown, 100% hold preserved, NO CONFLICT)!
  const recoveredHold = await gateway.reconcileReservation({ owner: principal.owner, reservationId: postFailResId });
  assert.equal(recoveredHold.ledgerStatus, 'held_unknown');
  assert.equal(recoveredHold.outcome, 'outcome_unknown');
  assert.equal(recoveredHold.reconcilePending, true);
  assert.ok((recoveredHold.reconciliation?.reserved_held ?? 0) > 0, 'Recovery of unpersisted actuals keeps 100% conservative hold');
  assert.equal(recoveredHold.reconciliation?.actual_settled, 0);

  // Ordinary HTTP caller still cannot release via failed_unbilled (403); authorized operator settles final 88 cleanly!
  const ordAfterRecover = await postGw('reconcile_model_egress_reservation', { reservationId: postFailResId, outcome: 'failed_unbilled' });
  assert.equal(ordAfterRecover.status, 403);
  const opFinalSettle = await postGw(
    'reconcile_model_egress_reservation',
    {
      reservationId: postFailResId,
      outcome: 'succeeded',
      actual: { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 },
      providerRequestId: 'real-88',
    },
    OPERATOR_TOKEN,
  );
  assert.equal(opFinalSettle.status, 200, JSON.stringify(opFinalSettle));
  assert.equal(opFinalSettle.json.status, 'settled');
  assert.equal(opFinalSettle.json.actualSettled, 88);

  // 3b: BEFORE UPDATE trigger suppressing `dispatched` 0-row update MUST block BEFORE provider send (0 extra sends)!
  const countBeforeZeroRows = provider.count();
  await db.query(
    `CREATE FUNCTION ${db.schema}.suppress_dispatched() RETURNS trigger LANGUAGE plpgsql AS $$
     BEGIN
       IF NEW.status = 'dispatched' AND NEW.outcome IS NULL THEN RETURN NULL; END IF;
       RETURN NEW;
     END $$`,
  );
  await db.query(
    `CREATE TRIGGER suppress_dispatched BEFORE UPDATE ON ${tableName}
     FOR EACH ROW EXECUTE FUNCTION ${db.schema}.suppress_dispatched()`,
  );
  let zeroRowErr: unknown;
  try {
    await gateway.execute(
      {
        owner: principal.owner,
        tenantId: TENANT_UUID,
        route: 'compute_registry',
        provider: 'sim',
        model: 'llm',
        idempotencyKey: `r2-zero-rows-${randomUUID()}`,
        estimate: { input_tokens: 12, max_output_tokens: 100 },
        leaseTtlSeconds: 60,
      },
      async () => {
        await fetch(`${provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
        return { value: 1 };
      },
    );
  } catch (err) {
    zeroRowErr = err;
  } finally {
    await db.query(`DROP TRIGGER IF EXISTS suppress_dispatched ON ${tableName}`);
  }
  const zeroRowObj = zeroRowErr as { code?: string; retryable?: boolean; reason?: string; reservationId?: string };
  assert.equal(zeroRowObj.code, 'OUTCOME_UNKNOWN');
  assert.equal(zeroRowObj.retryable, false);
  assert.equal(zeroRowObj.reason, 'reconciliation_handle_persist_failed');
  assert.equal(provider.count(), countBeforeZeroRows, '0-row dispatched PG UPDATE MUST fail-closed BEFORE provider send (0 extra sends!)');
  assert.ok(ledger.getReservationState(zeroRowObj.reservationId!)!.reservedHeld > 0, 'Budget stays conservatively held after post-dispatch 0-row PG guard');
});

test('12. Fix Round 3 audit regressions over compiled dist/engine + PG17: immutable persisted providerRequestId on ordinary/authorized refresh and atomic PG terminal-state monotonicity under delayed held_unknown race', async t => {
  const distRoot = resolve('dist/engine');
  if (!existsSync(resolve(distRoot, 'packages/runtime/model-egress.js'))) {
    t.skip('dist/engine not built');
    return;
  }

  const distDatabase = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/database.js')).href);
  const { initializeDatabase } = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/schema.js')).href);
  const distMetadata = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/metadata.js')).href);
  const distAccess = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/access.js')).href);
  const distAssembly = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/assembly.js')).href);
  const distModelEgress = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/model-egress.js')).href);

  const runNodeChild = async (
    script: string,
    args: string[],
  ): Promise<{ code: number | null; stdout: string; stderr: string }> => {
    const child = spawn(process.execPath, ['--input-type=module', '-e', script, ...args], {
      cwd: resolve('.'),
      env: { ...process.env },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', chunk => { stdout += String(chunk); });
    child.stderr.on('data', chunk => { stderr += String(chunk); });
    const [code] = await once(child, 'exit') as [number | null];
    return { code, stdout, stderr };
  };

  const setupSchema = async (prefix: string) => {
    const schema = prefix + randomUUID().replaceAll('-', '');
    const db = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
    t.after(async () => {
      try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); } finally { await db.close(); }
    });
    await initializeDatabase(db);
    const def = {
      id: 'AuditR3Fixture',
      version: '1',
      objectTypes: [{
        apiName: 'Item',
        displayName: 'Item',
        description: 'Item',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      }],
      interfaceTypes: [],
      linkTypes: [],
      actionTypes: [],
      functionTypes: [],
      dataSources: [],
    };
    const runtime = distAssembly.assembleRuntime(db, [], new Map(), new Map());
    const metadata = new distMetadata.Metadata(db, def.id);
    await distAccess.setGrants(db, 'pub', [{ resource: def.id, permission: 'manage_definition' }]);
    const publisher = await distAccess.Access.load(db, { owner: 'pub', scopes: [] });
    const model = await metadata.publish(def, runtime, publisher);
    await distAccess.setGrants(db, principal.owner, distAccess.businessGrants(model));
    return { schema, db };
  };

  const childDriverScript = `
    import assert from 'node:assert/strict';
    import { once } from 'node:events';
    import { resolve } from 'node:path';
    import { setTimeout as delay } from 'node:timers/promises';
    import { pathToFileURL } from 'node:url';

    const [schemaName, ledgerUrl, providerUrl, mode, variant] = process.argv.slice(1);
    const TENANT = '${TENANT_UUID}';
    const DEV_TOK = '${DEV_TOKEN}';
    const OP_TOK = DEV_TOK + 'op';
    const principal = { owner: 'platform-owner', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] };

    const { Database } = await import(pathToFileURL(resolve('dist/engine/packages/runtime/database.js')).href);
    const { assembleRuntime } = await import(pathToFileURL(resolve('dist/engine/packages/runtime/assembly.js')).href);
    const { AgentsBudgetLedgerClient, ModelEgressGateway, MODEL_EGRESS_RECONCILE_OVERRIDE_SCOPE } = await import(
      pathToFileURL(resolve('dist/engine/packages/runtime/model-egress.js')).href,
    );
    const { createHostApp } = await import(pathToFileURL(resolve('dist/engine/apps/gateway/host.js')).href);
    const { readConfig } = await import(pathToFileURL(resolve('dist/engine/packages/core/config.js')).href);

    const db = new Database(process.env.EIGOS_TEST_DATABASE_URL, schemaName);
    const ledger = new AgentsBudgetLedgerClient({ baseUrl: ledgerUrl, tenantId: TENANT, reconcileMaxRetries: 0 });
    const gateway = new ModelEgressGateway({ db, ledger });
    const table = db.schema + '.model_egress_reconciliations';
    const req = {
      route: 'compute_registry',
      owner: principal.owner,
      tenantId: TENANT,
      provider: 'mock',
      model: 'llm',
      idempotencyKey: 'r3-fault-' + variant,
      estimate: { input_tokens: 12, max_output_tokens: 100 },
    };
    const actual = { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 };
    const send = () => gateway.execute(req, async () => {
      await fetch(providerUrl + '/compute/infer', { method: 'POST', body: '{}' });
      return { value: 1, usage: actual, providerRequestId: 'record-88' };
    });

    await gateway.listReconciliationHandles(principal.owner);
    if (mode === 'send') {
      await db.query('ALTER TABLE ' + table + ' ADD CONSTRAINT reject_actual CHECK(actual_cost_microusd IS NULL) NOT VALID');
      await assert.rejects(send(), err => err.code === 'BUDGET_RECONCILE_PENDING');
      process.exit(37);
    }

    const [handle] = await gateway.listReconciliationHandles(principal.owner);
    const id = handle.reservationId;
    if (mode === 'read') {
      const remote = await gateway.readLedgerReservation(id);
      console.log(JSON.stringify({ pg: handle, remote }));
      await db.close();
      process.exit(0);
    }

    await db.query('ALTER TABLE ' + table + ' DROP CONSTRAINT reject_actual');
    await assert.rejects(send(), err => err.code === 'OUTCOME_UNKNOWN');

    const config = readConfig({
      DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
      EIGOS_AUTH_MODE: 'development',
      EIGOS_DEV_TOKEN: DEV_TOK,
    });
    const host = createHostApp(
      config,
      db,
      assembleRuntime(db, [], new Map(), new Map()),
      'AuditR3Fixture',
      async tok => tok === DEV_TOK
        ? principal
        : tok === OP_TOK
          ? { ...principal, scopes: [...principal.scopes, MODEL_EGRESS_RECONCILE_OVERRIDE_SCOPE] }
          : undefined,
      undefined,
      { licenseGate: false, warmKernel: false, modelEgress: gateway },
    );
    const server = host.app.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const port = server.address().port;
    const post = async (body, token = DEV_TOK) => {
      const r = await fetch('http://127.0.0.1:' + port + '/ontology/services/reconcile_model_egress_reservation', {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: 'Bearer ' + token },
        body: JSON.stringify({ reservationId: id, ...body }),
      });
      return { status: r.status, json: await r.json() };
    };

    const metaEditDiff = await post({ outcome: 'outcome_unknown', providerRequestId: 'different', errorCode: 'custom' });
    const metaEditSame = await post({ outcome: 'outcome_unknown', providerRequestId: 'record-88' });
    const opMetaDiff = await post({ outcome: 'succeeded', actual, providerRequestId: 'different' }, OP_TOK);
    const afterMetaPg = await gateway.getReconciliationHandle(id, { owner: principal.owner, tenantId: TENANT });
    const holdRes = await post({});

    let delayedRes = null;
    let receipts;
    if (variant === 'race') {
      const stalePromise = post({ outcome: 'outcome_unknown', errorCode: 'delay-hold' });
      await delay(100);
      receipts = await Promise.all(
        Array.from({ length: 6 }, () => post({ outcome: 'succeeded', actual, providerRequestId: 'record-88' }, OP_TOK)),
      );
      delayedRes = await stalePromise;
    } else {
      // Omit providerRequestId on authorized settlement: must inherit immutable 'record-88' from PG!
      receipts = await Promise.all(
        Array.from({ length: 6 }, () => post({ outcome: 'succeeded', actual }, OP_TOK)),
      );
    }
    const conflict999 = await post({ outcome: 'succeeded', actual: { ...actual, actual_cost_microusd: 999 } }, OP_TOK);
    const ordReplay = await post({});

    console.log(JSON.stringify({
      metaEditDiff,
      metaEditSame,
      opMetaDiff,
      afterMetaProviderRequestId: afterMetaPg?.providerRequestId ?? null,
      holdRes,
      receipts,
      delayedRes,
      conflict999,
      ordReplay,
    }));
    server.close();
    server.closeAllConnections?.();
    await db.close();
  `;

  // =========================================================================
  // 12a. Probe 1: Dual-fault restart with persisted `record-88` -> ordinary
  //      refresh cannot mutate `providerRequestId` (`different` -> 409, same
  //      -> 403), authorized settlement omitting `providerRequestId` inherits
  //      `record-88`, and third process reads back `record-88`!
  // =========================================================================
  {
    const { schema, db } = await setupSchema('eigos_r3_meta_');
    const ledger = await startMockAgentsLedger(t);
    const provider = await startMockModelProvider(t);
    ledger.setMode({ kind: 'allow', budgetMicrousd: 100_000 });
    ledger.setReconcileMode({ kind: 'http_error', status: 503 });

    const p1 = await runNodeChild(childDriverScript, [schema, ledger.baseUrl, provider.baseUrl, 'send', 'meta']);
    assert.equal(p1.code, 37, p1.stderr);
    assert.equal(provider.count(), 1);
    ledger.setReconcileMode({ kind: 'ok' });

    const p2 = await runNodeChild(childDriverScript, [schema, ledger.baseUrl, provider.baseUrl, 'recover', 'meta']);
    assert.equal(p2.code, 0, p2.stderr);
    const r2 = JSON.parse(p2.stdout.trim()) as {
      metaEditDiff: { status: number; json: Record<string, unknown> };
      metaEditSame: { status: number; json: Record<string, unknown> };
      opMetaDiff: { status: number; json: Record<string, unknown> };
      afterMetaProviderRequestId: string | null;
      holdRes: { status: number; json: Record<string, unknown> };
      receipts: Array<{ status: number; json: Record<string, unknown> }>;
      conflict999: { status: number; json: Record<string, unknown> };
      ordReplay: { status: number; json: Record<string, unknown> };
    };
    assert.equal(r2.metaEditDiff.status, 409, 'Ordinary refresh with different providerRequestId must reject 409');
    assert.equal((r2.metaEditDiff.json.details as Record<string, unknown>)?.reason, 'reconcile_facts_immutable');
    assert.equal(r2.metaEditSame.status, 403, 'Ordinary refresh setting providerRequestId must reject 403 (freeze-only)');
    assert.equal(r2.opMetaDiff.status, 409, 'Even authorized settlement with different providerRequestId must reject 409');
    assert.equal(r2.afterMetaProviderRequestId, 'record-88', 'PG providerRequestId must stay record-88');
    assert.equal(r2.holdRes.status, 200);
    assert.equal(r2.holdRes.json.status, 'held_unknown');
    assert.equal(r2.receipts.length, 6);
    const entryId = r2.receipts[0]!.json.ledgerEntryId;
    assert.ok(typeof entryId === 'string' && entryId.startsWith('le_'));
    assert.equal(r2.receipts.filter(r => r.json.replayed === false).length, 1, 'Strictly 1 concurrent settler must report replayed=false');
    assert.equal(r2.receipts.filter(r => r.json.replayed === true).length, 5, 'Remaining 5 concurrent settlers must report replayed=true');
    for (const r of r2.receipts) {
      assert.equal(r.status, 200);
      assert.equal(r.json.ledgerEntryId, entryId);
      assert.equal(r.json.actualSettled, 88);
    }
    assert.equal(r2.conflict999.status, 409);
    assert.equal(r2.ordReplay.status, 200);
    assert.equal(r2.ordReplay.json.status, 'settled');
    assert.equal(r2.ordReplay.json.actualSettled, 88);
    assert.equal(provider.count(), 1);
    assert.equal(ledger.remainingBudget(), 100_000 - 88);

    // Third process reads back immutable `record-88`!
    const p3 = await runNodeChild(childDriverScript, [schema, ledger.baseUrl, provider.baseUrl, 'read', 'meta']);
    assert.equal(p3.code, 0, p3.stderr);
    const r3 = JSON.parse(p3.stdout.trim()) as { pg: Record<string, unknown>; remote: Record<string, unknown> };
    assert.equal(r3.pg.status, 'settled');
    assert.equal(r3.pg.reconcilePending, false);
    assert.equal(r3.pg.outcome, 'succeeded');
    assert.equal(r3.pg.actualCostMicrousd, 88);
    assert.equal(r3.pg.providerRequestId, 'record-88', 'Third process MUST read back immutable record-88');
    assert.equal(r3.pg.ledgerEntryId, entryId);
    assert.equal(r3.remote.status, 'settled');
    assert.equal(r3.remote.reserved_held, 0);
    assert.equal(r3.remote.actual_settled, 88);

    // Also verify ordinary refresh cannot inject a providerRequestId when PG had null!
    const nullGateway = new distModelEgress.ModelEgressGateway({
      db,
      ledger: new distModelEgress.AgentsBudgetLedgerClient({ baseUrl: ledger.baseUrl, tenantId: TENANT_UUID, reconcileMaxRetries: 0 }),
    });
    const nullSession = await nullGateway.begin({
      owner: principal.owner,
      tenantId: TENANT_UUID,
      route: 'compute_registry',
      provider: 'mock',
      model: 'llm',
      idempotencyKey: `r3-null-reqid-${randomUUID()}`,
      estimate: { input_tokens: 10, max_output_tokens: 10 },
    });
    await nullSession.markDispatching();
    await assert.rejects(
      nullGateway.reconcileReservation({
        reservationId: nullSession.reservation!.reservation_id,
        owner: principal.owner,
        outcome: 'outcome_unknown',
        providerRequestId: 'injected-id',
      }),
      (err: { code?: string; details?: Record<string, unknown> }) =>
        err.code === 'FORBIDDEN' && err.details?.reason === 'reconcile_override_unauthorized',
    );
    const nullHandle = await nullGateway.getReconciliationHandle(nullSession.reservation!.reservation_id, {
      owner: principal.owner,
      tenantId: TENANT_UUID,
    });
    assert.equal(nullHandle?.providerRequestId, null, 'Ordinary refresh must never inject providerRequestId when null');
  }

  // =========================================================================
  // 12b. Probe 2: Delayed `held_unknown` refresh response (450ms) racing
  //      against authorized settlement at 100ms MUST NOT regress PG from
  //      `settled` back to `held_unknown` / `pending=true`!
  // =========================================================================
  {
    const { schema } = await setupSchema('eigos_r3_race_');
    const ledger = await startMockAgentsLedger(t);
    const provider = await startMockModelProvider(t);
    ledger.setMode({ kind: 'allow', budgetMicrousd: 100_000 });
    ledger.setReconcileMode({ kind: 'http_error', status: 503 });

    const p1 = await runNodeChild(childDriverScript, [schema, ledger.baseUrl, provider.baseUrl, 'send', 'race']);
    assert.equal(p1.code, 37, p1.stderr);
    assert.equal(provider.count(), 1);

    // Delay ONLY `outcome_unknown` with `error_code === 'delay-hold'` by 1200ms while settlement runs at 100ms!
    ledger.setReconcileMode({ kind: 'delay_outcome_unknown', delayMs: 1200, matchErrorCode: 'delay-hold' });

    const p2 = await runNodeChild(childDriverScript, [schema, ledger.baseUrl, provider.baseUrl, 'recover', 'race']);
    assert.equal(p2.code, 0, p2.stderr);
    const r2 = JSON.parse(p2.stdout.trim()) as {
      receipts: Array<{ status: number; json: Record<string, unknown> }>;
      delayedRes: { status: number; json: Record<string, unknown> };
      conflict999: { status: number; json: Record<string, unknown> };
      ordReplay: { status: number; json: Record<string, unknown> };
    };
    const entryId = r2.receipts[0]!.json.ledgerEntryId;
    assert.ok(typeof entryId === 'string' && entryId.startsWith('le_'));
    assert.equal(r2.receipts.filter(r => r.json.replayed === false).length, 1, 'Strictly 1 concurrent settler must report replayed=false');
    assert.equal(r2.receipts.filter(r => r.json.replayed === true).length, 5, 'Remaining 5 concurrent settlers must report replayed=true');
    assert.equal(r2.delayedRes.status, 200);
    assert.equal(r2.delayedRes.json.status, 'settled', 'Delayed held_unknown response must return authoritative settled state');
    assert.equal(r2.delayedRes.json.ledgerEntryId, entryId);
    assert.equal(r2.delayedRes.json.reservedHeld, 0);
    assert.equal(r2.delayedRes.json.actualSettled, 88);
    assert.equal(r2.conflict999.status, 409);
    assert.equal(r2.ordReplay.status, 200);
    assert.equal(r2.ordReplay.json.status, 'settled');
    assert.equal(provider.count(), 1);
    assert.equal(ledger.remainingBudget(), 100_000 - 88);

    // Third process restart readback: PG and independent ledger GET MUST match 100%!
    const p3 = await runNodeChild(childDriverScript, [schema, ledger.baseUrl, provider.baseUrl, 'read', 'race']);
    assert.equal(p3.code, 0, p3.stderr);
    const r3 = JSON.parse(p3.stdout.trim()) as { pg: Record<string, unknown>; remote: Record<string, unknown> };
    assert.equal(r3.pg.status, 'settled', 'PG must NOT regress to held_unknown after delayed response');
    assert.equal(r3.pg.reconcilePending, false, 'PG reconcilePending must stay false after settlement');
    assert.equal(r3.pg.outcome, 'succeeded');
    assert.equal(r3.pg.actualInputTokens, 17);
    assert.equal(r3.pg.actualOutputTokens, 23);
    assert.equal(r3.pg.actualCostMicrousd, 88);
    assert.equal(r3.pg.ledgerEntryId, entryId);
    assert.equal(r3.pg.providerRequestId, 'record-88');
    assert.equal(r3.pg.errorCode, null, 'Delayed hold error_code must NOT clobber settled row');
    assert.equal(r3.remote.status, 'settled');
    assert.equal(r3.remote.reserved_held, 0);
    assert.equal(r3.remote.actual_settled, 88);
    assert.equal(r3.remote.ledger_entry_id, entryId);
  }
});

test('13. Fix Round 4 audit regressions over compiled dist/engine + PG17: atomic pre-forward provider_request_id binding (both interleaving orders) and rebuilt nested reconciliation breakdown on settled & released terminal fallback', async t => {
  const distRoot = resolve('dist/engine');
  if (!existsSync(resolve(distRoot, 'packages/runtime/model-egress.js'))) {
    t.skip('dist/engine not built');
    return;
  }

  const distDatabase = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/database.js')).href);
  const { initializeDatabase } = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/schema.js')).href);
  const distMetadata = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/metadata.js')).href);
  const distAccess = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/access.js')).href);
  const distAssembly = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/assembly.js')).href);
  const distModelEgress = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/model-egress.js')).href);
  const distHost = await import(pathToFileURL(resolve(distRoot, 'apps/gateway/host.js')).href);
  const distConfig = await import(pathToFileURL(resolve(distRoot, 'packages/core/config.js')).href);

  const setupIsolated = async (prefix: string) => {
    const schema = prefix + randomUUID().replaceAll('-', '');
    const db = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
    t.after(async () => {
      try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); } finally { await db.close(); }
    });
    await initializeDatabase(db);
    const def = {
      id: 'AuditR4Fixture',
      version: '1',
      objectTypes: [{
        apiName: 'Item',
        displayName: 'Item',
        description: 'Item',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      }],
      interfaceTypes: [],
      linkTypes: [],
      actionTypes: [],
      functionTypes: [],
      dataSources: [],
    };
    const runtime = distAssembly.assembleRuntime(db, [], new Map(), new Map());
    const metadata = new distMetadata.Metadata(db, def.id);
    await distAccess.setGrants(db, 'pub', [{ resource: def.id, permission: 'manage_definition' }]);
    const publisher = await distAccess.Access.load(db, { owner: 'pub', scopes: [] });
    const model = await metadata.publish(def, runtime, publisher);
    await distAccess.setGrants(db, principal.owner, distAccess.businessGrants(model));
    const ledger = await startMockAgentsLedger(t);
    const provider = await startMockModelProvider(t);
    ledger.setMode({ kind: 'allow', budgetMicrousd: 100_000 });
    const ledgerClient = new distModelEgress.AgentsBudgetLedgerClient({
      baseUrl: ledger.baseUrl,
      tenantId: TENANT_UUID,
      reconcileMaxRetries: 0,
    });
    const gateway = new distModelEgress.ModelEgressGateway({ db, ledger: ledgerClient });
    const OP_TOK = `${DEV_TOKEN}op`;
    const config = distConfig.readConfig({
      DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
      EIGOS_AUTH_MODE: 'development',
      EIGOS_DEV_TOKEN: DEV_TOKEN,
    });
    const host = distHost.createHostApp(
      config,
      db,
      runtime,
      def.id,
      async (tok: string) => tok === DEV_TOKEN
        ? principal
        : tok === OP_TOK
          ? { ...principal, scopes: [...principal.scopes, distModelEgress.MODEL_EGRESS_RECONCILE_OVERRIDE_SCOPE] }
          : undefined,
      undefined,
      { licenseGate: false, warmKernel: false, modelEgress: gateway },
    );
    const server = host.app.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => new Promise<void>(resolveClose => server.close(() => resolveClose())));
    const gwPort = (server.address() as AddressInfo).port;
    const postReconcile = async (body: Record<string, unknown>, token: string = DEV_TOKEN) => {
      const res = await fetch(`http://127.0.0.1:${gwPort}/ontology/services/reconcile_model_egress_reservation`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${token}` },
        body: JSON.stringify(body),
      });
      return { status: res.status, json: await res.json() as Record<string, unknown> };
    };
    return { schema, db, ledger, provider, gateway, OP_TOK, postReconcile };
  };

  const actual = { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 };

  // =========================================================================
  // 13a. Probe 1: Atomic pre-forward `provider_request_id` binding when initial
  //      provider_request_id is NULL — test BOTH interleaving orders + 0ms race!
  // =========================================================================

  // Order A: Authorized refresh ('hold-X', delayed 220ms) starts first; 75ms later
  // authorized settlement ('record-88') arrives -> MUST reject 409 BEFORE ledger!
  {
    const env = await setupIsolated('eigos_r4_race_a_');
    const table = `${env.db.schema}.model_egress_reconciliations`;
    await env.gateway.listReconciliationHandles(principal.owner);
    env.ledger.setReconcileMode({ kind: 'http_error', status: 503 });
    await env.db.query(`ALTER TABLE ${table} ADD CONSTRAINT reject_actual CHECK(actual_cost_microusd IS NULL) NOT VALID`);
    let pendingErr: unknown;
    try {
      await env.gateway.execute(
        {
          route: 'compute_registry',
          owner: principal.owner,
          tenantId: TENANT_UUID,
          provider: 'mock',
          model: 'llm',
          idempotencyKey: 'race-a',
          estimate: { input_tokens: 12, max_output_tokens: 100 },
        },
        async () => {
          await fetch(`${env.provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
          return { value: 1, usage: actual, providerRequestId: null };
        },
      );
    } catch (err) {
      pendingErr = err;
    } finally {
      await env.db.query(`ALTER TABLE ${table} DROP CONSTRAINT IF EXISTS reject_actual`);
    }
    const resId = (pendingErr as { reservationId: string }).reservationId;
    assert.equal(env.provider.count(), 1);
    const beforePg = await env.gateway.getReconciliationHandle(resId, { owner: principal.owner, tenantId: TENANT_UUID });
    assert.equal(beforePg?.providerRequestId, null);

    env.ledger.setReconcileMode({ kind: 'delay_outcome_unknown', delayMs: 220, matchErrorCode: 'delay-hold', settleDelayMs: 450 });
    const refreshP = env.postReconcile(
      { reservationId: resId, outcome: 'outcome_unknown', providerRequestId: 'hold-X', errorCode: 'delay-hold' },
      env.OP_TOK,
    );
    await delay(75);
    const conflictSettle = await env.postReconcile(
      { reservationId: resId, outcome: 'succeeded', actual, providerRequestId: 'record-88' },
      env.OP_TOK,
    );
    const refreshRes = await refreshP;

    assert.equal(refreshRes.status, 200);
    assert.equal(refreshRes.json.status, 'held_unknown');
    assert.equal(conflictSettle.status, 409, 'Conflicting concurrent settlement must reject 409 BEFORE forwarding to ledger');
    assert.equal((conflictSettle.json.details as Record<string, unknown>)?.reason, 'reconcile_facts_immutable');
    assert.equal(
      env.ledger.reconciles.filter(r => r.body.provider_request_id === 'record-88').length,
      0,
      'Conflicting loser record-88 MUST NOT be forwarded to Agents ledger',
    );
    const afterConflictPg = await env.gateway.getReconciliationHandle(resId, { owner: principal.owner, tenantId: TENANT_UUID });
    const afterConflictRemote = await env.gateway.readLedgerReservation(resId) as Record<string, unknown>;
    assert.equal(afterConflictPg?.providerRequestId, 'hold-X');
    assert.equal(afterConflictRemote.provider_request_id, 'hold-X');

    // Authorized settlement matching bound 'hold-X' (or omitting providerRequestId) succeeds & stays 100% consistent!
    env.ledger.setReconcileMode({ kind: 'ok' });
    const settledOk = await env.postReconcile({ reservationId: resId, outcome: 'succeeded', actual }, env.OP_TOK);
    assert.equal(settledOk.status, 200);
    assert.equal(settledOk.json.status, 'settled');
    assert.equal(settledOk.json.actualSettled, 88);
    const finalPg = await env.gateway.getReconciliationHandle(resId, { owner: principal.owner, tenantId: TENANT_UUID });
    const finalRemote = await env.gateway.readLedgerReservation(resId) as Record<string, unknown>;
    assert.equal(finalPg?.providerRequestId, 'hold-X');
    assert.equal(finalRemote.provider_request_id, 'hold-X');
    assert.equal(finalPg?.status, 'settled');
    assert.equal(finalRemote.status, 'settled');
  }

  // Order B: Authorized settlement ('record-88', delayed 220ms) starts first; 50ms later
  // authorized refresh ('hold-X') arrives -> refresh rejects 409 BEFORE ledger, PG & ledger both 'record-88'!
  {
    const env = await setupIsolated('eigos_r4_race_b_');
    const table = `${env.db.schema}.model_egress_reconciliations`;
    await env.gateway.listReconciliationHandles(principal.owner);
    env.ledger.setReconcileMode({ kind: 'http_error', status: 503 });
    await env.db.query(`ALTER TABLE ${table} ADD CONSTRAINT reject_actual CHECK(actual_cost_microusd IS NULL) NOT VALID`);
    let pendingErr: unknown;
    try {
      await env.gateway.execute(
        {
          route: 'compute_registry',
          owner: principal.owner,
          tenantId: TENANT_UUID,
          provider: 'mock',
          model: 'llm',
          idempotencyKey: 'race-b',
          estimate: { input_tokens: 12, max_output_tokens: 100 },
        },
        async () => {
          await fetch(`${env.provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
          return { value: 1, usage: actual, providerRequestId: null };
        },
      );
    } catch (err) {
      pendingErr = err;
    } finally {
      await env.db.query(`ALTER TABLE ${table} DROP CONSTRAINT IF EXISTS reject_actual`);
    }
    const resId = (pendingErr as { reservationId: string }).reservationId;

    env.ledger.setReconcileMode({ kind: 'delay_outcome_unknown', delayMs: 220, matchErrorCode: 'delay-hold', settleDelayMs: 220 });
    const settleP = env.postReconcile(
      { reservationId: resId, outcome: 'succeeded', actual, providerRequestId: 'record-88' },
      env.OP_TOK,
    );
    await delay(50);
    const conflictRefresh = await env.postReconcile(
      { reservationId: resId, outcome: 'outcome_unknown', providerRequestId: 'hold-X', errorCode: 'delay-hold' },
      env.OP_TOK,
    );
    const settleRes = await settleP;

    assert.equal(settleRes.status, 200);
    assert.equal(settleRes.json.status, 'settled');
    assert.equal(conflictRefresh.status, 409, 'Conflicting concurrent refresh must reject 409 BEFORE ledger');
    assert.equal((conflictRefresh.json.details as Record<string, unknown>)?.reason, 'reconcile_facts_immutable');
    assert.equal(
      env.ledger.reconciles.filter(r => r.body.provider_request_id === 'hold-X').length,
      0,
      'Conflicting loser hold-X MUST NOT be forwarded to Agents ledger',
    );
    // Exact retry of winning receipt returns 200 replayed:true (never 409)!
    env.ledger.setReconcileMode({ kind: 'ok' });
    const exactRetry = await env.postReconcile(
      { reservationId: resId, outcome: 'succeeded', actual, providerRequestId: 'record-88' },
      env.OP_TOK,
    );
    assert.equal(exactRetry.status, 200);
    assert.equal(exactRetry.json.replayed, true);
    const finalPg = await env.gateway.getReconciliationHandle(resId, { owner: principal.owner, tenantId: TENANT_UUID });
    const finalRemote = await env.gateway.readLedgerReservation(resId) as Record<string, unknown>;
    assert.equal(finalPg?.providerRequestId, 'record-88');
    assert.equal(finalRemote.provider_request_id, 'record-88');
    assert.equal(finalPg?.status, 'settled');
    assert.equal(finalRemote.status, 'settled');
  }

  // Order C: Simultaneous 0ms Promise.all race between 'hold-X' and 'record-88' -> strictly 1 wins (200), 1 loses (409), 0 divergence!
  {
    const env = await setupIsolated('eigos_r4_race_c_');
    const session = await env.gateway.begin({
      route: 'compute_registry',
      owner: principal.owner,
      tenantId: TENANT_UUID,
      provider: 'mock',
      model: 'llm',
      idempotencyKey: 'race-c',
      estimate: { input_tokens: 12, max_output_tokens: 100 },
    });
    await session.markDispatching();
    const resId = session.reservation!.reservation_id;
    const [rHold, rSettle] = await Promise.all([
      env.postReconcile({ reservationId: resId, outcome: 'outcome_unknown', providerRequestId: 'hold-X' }, env.OP_TOK),
      env.postReconcile({ reservationId: resId, outcome: 'succeeded', actual, providerRequestId: 'record-88' }, env.OP_TOK),
    ]);
    assert.deepEqual([rHold.status, rSettle.status].sort((a, b) => a - b), [200, 409]);
    const winnerId = rHold.status === 200 ? 'hold-X' : 'record-88';
    const pgRow = await env.gateway.getReconciliationHandle(resId, { owner: principal.owner, tenantId: TENANT_UUID });
    const remoteRow = await env.gateway.readLedgerReservation(resId) as Record<string, unknown>;
    assert.equal(pgRow?.providerRequestId, winnerId);
    assert.equal(remoteRow.provider_request_id, winnerId);
  }

  // =========================================================================
  // 13b. Probe 2: Direct `ModelEgressGateway.reconcileReservation` delayed
  //      `held_unknown` fallback MUST rebuild nested `reconciliation.held`,
  //      `reconciliation.settled`, and `reconciliation.released` cleanly from
  //      the authoritative PG terminal row for BOTH `settled` AND `released`!
  // =========================================================================

  // 2a: `settled` terminal row (`17/23/88`, prior hold `112/312`)
  {
    const env = await setupIsolated('eigos_r4_paid_');
    const table = `${env.db.schema}.model_egress_reconciliations`;
    await env.gateway.listReconciliationHandles(principal.owner);
    env.ledger.setReconcileMode({ kind: 'http_error', status: 503 });
    await env.db.query(`ALTER TABLE ${table} ADD CONSTRAINT reject_actual CHECK(actual_cost_microusd IS NULL) NOT VALID`);
    let pendingErr: unknown;
    try {
      await env.gateway.execute(
        {
          route: 'compute_registry',
          owner: principal.owner,
          tenantId: TENANT_UUID,
          provider: 'mock',
          model: 'llm',
          idempotencyKey: 'paid-breakdown',
          estimate: { input_tokens: 12, max_output_tokens: 100 },
        },
        async () => {
          await fetch(`${env.provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
          return { value: 1, usage: actual, providerRequestId: 'record-88' };
        },
      );
    } catch (err) {
      pendingErr = err;
    } finally {
      await env.db.query(`ALTER TABLE ${table} DROP CONSTRAINT IF EXISTS reject_actual`);
    }
    const resId = (pendingErr as { reservationId: string }).reservationId;

    const gateTarget2a = env.ledger.gatedOutcomeUnknownCount() + 1;
    env.ledger.setReconcileMode({ kind: 'gate_outcome_unknown' });
    const delayedDirectP = env.gateway.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      outcome: 'outcome_unknown',
      errorCode: 'delay-hold',
    });
    await env.ledger.waitForGatedOutcomeUnknown(gateTarget2a);
    const settledRes = await env.postReconcile(
      { reservationId: resId, outcome: 'succeeded', actual, providerRequestId: 'record-88' },
      env.OP_TOK,
    );
    assert.equal(settledRes.status, 200);
    const entryId = settledRes.json.ledgerEntryId as string;

    env.ledger.releaseGatedOutcomeUnknown();
    const delayedDirect = await delayedDirectP;
    env.ledger.setReconcileMode({ kind: 'ok' });
    assert.equal(delayedDirect.ledgerStatus, 'settled');
    assert.equal(delayedDirect.outcome, 'succeeded');
    assert.equal(delayedDirect.reconcilePending, false);
    assert.equal(delayedDirect.ledgerEntryId, entryId);
    assert.equal(delayedDirect.reconciliation?.status, 'settled');
    assert.equal(delayedDirect.reconciliation?.outcome, 'succeeded');
    assert.equal(delayedDirect.reconciliation?.replayed, true);
    assert.equal(delayedDirect.reconciliation?.reserved_held, 0);
    assert.equal(delayedDirect.reconciliation?.actual_settled, 88);
    assert.deepEqual(delayedDirect.reconciliation?.held, { tokens: 0, cost_microusd: 0 });
    assert.equal(delayedDirect.reconciliation?.settled?.cost_microusd, 88);
    assert.equal(delayedDirect.reconciliation?.settled?.actual_cost_microusd, 88);
    assert.equal(delayedDirect.reconciliation?.settled?.input_tokens, 17);
    assert.equal(delayedDirect.reconciliation?.settled?.output_tokens, 23);
    assert.equal(delayedDirect.reconciliation?.settled?.total_tokens, 40);
    assert.equal(delayedDirect.reconciliation?.settled?.tokens, 40);
    assert.deepEqual(delayedDirect.reconciliation?.released, { tokens: 72, cost_microusd: 224 });
  }

  // 2b: `released` terminal row (`failed_unbilled`, prior hold `112/312`)
  {
    const env = await setupIsolated('eigos_r4_released_');
    const table = `${env.db.schema}.model_egress_reconciliations`;
    await env.gateway.listReconciliationHandles(principal.owner);
    env.ledger.setReconcileMode({ kind: 'http_error', status: 503 });
    await env.db.query(`ALTER TABLE ${table} ADD CONSTRAINT reject_actual CHECK(actual_cost_microusd IS NULL) NOT VALID`);
    let pendingErr: unknown;
    try {
      await env.gateway.execute(
        {
          route: 'compute_registry',
          owner: principal.owner,
          tenantId: TENANT_UUID,
          provider: 'mock',
          model: 'llm',
          idempotencyKey: 'released-breakdown',
          estimate: { input_tokens: 12, max_output_tokens: 100 },
        },
        async () => {
          await fetch(`${env.provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
          return { value: 1, usage: actual, providerRequestId: 'record-88' };
        },
      );
    } catch (err) {
      pendingErr = err;
    } finally {
      await env.db.query(`ALTER TABLE ${table} DROP CONSTRAINT IF EXISTS reject_actual`);
    }
    const resId = (pendingErr as { reservationId: string }).reservationId;

    const gateTarget2b = env.ledger.gatedOutcomeUnknownCount() + 1;
    env.ledger.setReconcileMode({
      kind: 'gate_outcome_unknown',
      failedUnbilledStatus: 'released',
    });
    const delayedDirectP = env.gateway.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      outcome: 'outcome_unknown',
      errorCode: 'delay-hold',
    });
    await env.ledger.waitForGatedOutcomeUnknown(gateTarget2b);
    const releasedRes = await env.postReconcile(
      { reservationId: resId, outcome: 'failed_unbilled', providerRequestId: 'record-88' },
      env.OP_TOK,
    );
    assert.equal(releasedRes.status, 200);
    assert.equal(releasedRes.json.status, 'released');
    const releasedEntryId = releasedRes.json.ledgerEntryId as string;
    assert.ok(releasedEntryId, 'Released failed_unbilled settlement must carry valid ledger_entry_id');

    env.ledger.releaseGatedOutcomeUnknown();
    const delayedDirect = await delayedDirectP;
    env.ledger.setReconcileMode({ kind: 'ok' });
    assert.equal(delayedDirect.ledgerStatus, 'released');
    assert.equal(delayedDirect.outcome, 'failed_unbilled');
    assert.equal(delayedDirect.reconcilePending, false);
    assert.equal(delayedDirect.ledgerEntryId, releasedEntryId);
    assert.equal(delayedDirect.reconciliation?.status, 'released');
    assert.equal(delayedDirect.reconciliation?.outcome, 'failed_unbilled');
    assert.equal(delayedDirect.reconciliation?.replayed, true);
    assert.equal(delayedDirect.reconciliation?.ledger_entry_id, releasedEntryId);
    assert.equal(delayedDirect.reconciliation?.reserved_held, 0);
    assert.equal(delayedDirect.reconciliation?.actual_settled, 0);
    assert.deepEqual(delayedDirect.reconciliation?.held, { tokens: 0, cost_microusd: 0 });
    assert.equal(delayedDirect.reconciliation?.settled?.cost_microusd, 0);
    assert.equal(delayedDirect.reconciliation?.settled?.actual_cost_microusd, 0);
    assert.equal(delayedDirect.reconciliation?.settled?.tokens, 0);
    assert.deepEqual(delayedDirect.reconciliation?.released, { tokens: 112, cost_microusd: 312 });

    const finalPg = await env.gateway.getReconciliationHandle(resId, { owner: principal.owner, tenantId: TENANT_UUID });
    const finalRemote = await env.gateway.readLedgerReservation(resId) as Record<string, unknown>;
    assert.equal(finalPg?.status, 'released');
    assert.equal(finalPg?.reconcilePending, false);
    assert.equal(finalPg?.providerRequestId, 'record-88');
    assert.equal(finalRemote.status, 'released');
    assert.equal(finalRemote.provider_request_id, 'record-88');
    assert.equal(finalRemote.reserved_held, 0);
    assert.equal(finalRemote.actual_settled, 0);
  }
});

test('14. Round-5 Audit Regressions (compiled dist/engine + PG17): atomic 3-state provider_request_id_bound (unbound/bound-absent/bound-value) with wire-body, PG, ledger, and restart parity', async t => {
  const distRoot = resolve('dist/engine');
  if (!existsSync(resolve(distRoot, 'packages/runtime/model-egress.js'))) {
    t.skip('dist/engine not built');
    return;
  }

  const distDatabase = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/database.js')).href);
  const { initializeDatabase } = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/schema.js')).href);
  const distMetadata = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/metadata.js')).href);
  const distAccess = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/access.js')).href);
  const distAssembly = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/assembly.js')).href);
  const distModelEgress = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/model-egress.js')).href);
  const distHost = await import(pathToFileURL(resolve(distRoot, 'apps/gateway/host.js')).href);
  const distConfig = await import(pathToFileURL(resolve(distRoot, 'packages/core/config.js')).href);

  const schema = 'eigos_r5_3state_' + randomUUID().replaceAll('-', '');
  const db = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
  t.after(async () => {
    try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); } finally { await db.close(); }
  });
  await initializeDatabase(db);

  const ledger = await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);
  ledger.setMode({ kind: 'allow', budgetMicrousd: 100_000 });

  const def = {
    id: 'Round5ThreeStateFixture',
    version: '1',
    objectTypes: [{
      apiName: 'Item',
      displayName: 'Item',
      description: 'Item',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: true },
      },
      interfaces: {},
    }],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [],
    dataSources: [],
  };
  const runtime = distAssembly.assembleRuntime(db, [], new Map(), new Map());
  const metadata = new distMetadata.Metadata(db, def.id);
  await distAccess.setGrants(db, 'pub', [{ resource: def.id, permission: 'manage_definition' }]);
  const publisher = await distAccess.Access.load(db, { owner: 'pub', scopes: [] });
  const model = await metadata.publish(def, runtime, publisher);
  await distAccess.setGrants(db, principal.owner, [
    ...distAccess.businessGrants(model),
    { resource: def.id, permission: 'edit_definition' },
  ]);

  const OP_TOK = `${DEV_TOKEN}r5op`;
  const gateway = new distModelEgress.ModelEgressGateway({
    db,
    ledger: new distModelEgress.AgentsBudgetLedgerClient({
      baseUrl: ledger.baseUrl,
      tenantId: TENANT_UUID,
      reconcileMaxRetries: 0,
    }),
  });
  const config = distConfig.readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: DEV_TOKEN,
  });
  const host = distHost.createHostApp(
    config,
    db,
    runtime,
    def.id,
    async (tok: string) => tok === OP_TOK
      ? { ...principal, scopes: [...principal.scopes, distModelEgress.MODEL_EGRESS_RECONCILE_OVERRIDE_SCOPE] }
      : undefined,
    undefined,
    { licenseGate: false, warmKernel: false, modelEgress: gateway },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolveClose => {
    server.close(() => resolveClose());
    server.closeAllConnections?.();
  }));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const postReconcile = async (body: Record<string, unknown>) => {
    const res = await fetch(`${baseUrl}/ontology/services/reconcile_model_egress_reservation`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${OP_TOK}`,
      },
      body: JSON.stringify(body),
    });
    return { status: res.status, json: await res.json() as Record<string, unknown> };
  };

  const openDispatched = async (key: string): Promise<string> => {
    const session = await gateway.begin({
      route: 'compute_registry',
      owner: principal.owner,
      tenantId: TENANT_UUID,
      provider: 'mock',
      model: 'llm',
      idempotencyKey: key,
      estimate: { input_tokens: 12, max_output_tokens: 100 },
    });
    await session.markDispatching();
    await fetch(`${provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
    return ledger.reservations.at(-1)!.reservationId;
  };

  const actual = { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 };
  const wireFor = (id: string) =>
    ledger.reconcileWireLog.filter(w => w.reservationId === id).map(w => [w.outcome, w.provider_request_id]);

  // 14a. Omitted-ID succeeded first (210ms delay) + hold-X refresh at 50ms ->
  //      hold-X rejected 409 locally (0 ledger forward), PG bound-absent (NULL, bound=true),
  //      ledger NULL, and restart replay forwards exact provider_request_id: null on the wire!
  const omitFirstId = await openDispatched('r5-omit-first');
  ledger.setReconcileMode({ kind: 'delay_outcome_unknown', delayMs: 150, settleDelayMs: 210 });
  const omitFirstWireBefore = wireFor(omitFirstId).length;
  const omitFirstA = postReconcile({ reservationId: omitFirstId, outcome: 'succeeded', actual });
  await delay(50);
  const omitFirstB = postReconcile({ reservationId: omitFirstId, outcome: 'outcome_unknown', providerRequestId: 'hold-X' });
  const [omitA, omitB] = await Promise.all([omitFirstA, omitFirstB]);
  assert.equal(omitA.status, 200);
  assert.equal(omitA.json.status, 'settled');
  assert.equal(omitB.status, 409, `Delayed hold-X after omitted succeeded must fail closed locally with 409, got ${JSON.stringify(omitB)}`);
  assert.equal((omitB.json.details as Record<string, unknown>)?.reason, 'reconcile_facts_immutable');
  assert.deepEqual(
    wireFor(omitFirstId).slice(omitFirstWireBefore),
    [['succeeded', null]],
    'Only the omitted-ID succeeded call may reach the ledger wire; conflicting hold-X must emit 0 wire calls',
  );
  ledger.setReconcileMode({ kind: 'ok' });

  const omitFirstPg = await gateway.getReconciliationHandle(omitFirstId, { owner: principal.owner, tenantId: TENANT_UUID });
  const omitFirstRemote = await gateway.readLedgerReservation(omitFirstId) as Record<string, unknown>;
  assert.equal(omitFirstPg?.providerRequestId, null);
  assert.equal(omitFirstPg?.providerRequestIdBound, true);
  assert.equal(omitFirstPg?.status, 'settled');
  assert.equal(omitFirstPg?.reconcilePending, false);
  assert.equal(omitFirstRemote.provider_request_id ?? null, null);
  assert.equal(omitFirstRemote.status, 'settled');
  assert.equal(omitFirstRemote.actual_settled, 88);

  // 14b. Reverse order: hold-X refresh first (150ms delay) + omitted succeeded at 50ms ->
  //      omitted succeeded cleanly inherits hold-X on the wire; PG & ledger both hold-X!
  const inheritId = await openDispatched('r5-inherit');
  ledger.setReconcileMode({ kind: 'delay_outcome_unknown', delayMs: 150, settleDelayMs: 210 });
  const inheritA = postReconcile({ reservationId: inheritId, outcome: 'outcome_unknown', providerRequestId: 'hold-X' });
  await delay(50);
  const inheritB = postReconcile({ reservationId: inheritId, outcome: 'succeeded', actual });
  const [inhA, inhB] = await Promise.all([inheritA, inheritB]);
  assert.equal(inhA.status, 200);
  assert.equal(inhB.status, 200);
  assert.equal(inhB.json.status, 'settled');
  assert.deepEqual(wireFor(inheritId), [['outcome_unknown', 'hold-X'], ['succeeded', 'hold-X']]);
  ledger.setReconcileMode({ kind: 'ok' });
  const inheritPg = await gateway.getReconciliationHandle(inheritId, { owner: principal.owner, tenantId: TENANT_UUID });
  const inheritRemote = await gateway.readLedgerReservation(inheritId) as Record<string, unknown>;
  assert.equal(inheritPg?.providerRequestId, 'hold-X');
  assert.equal(inheritPg?.providerRequestIdBound, true);
  assert.equal(inheritRemote.provider_request_id, 'hold-X');
  assert.equal(inheritRemote.status, 'settled');

  // 14c. Simultaneous (0ms) race between omitted succeeded and hold-X refresh (BOTH launch orders) ->
  //      strict atomic serialization at PG, zero PG/ledger divergence, wire matches winning state!
  for (const [label, firstBody, secondBody] of [
    ['r5-simul-omit-first', { outcome: 'succeeded', actual }, { outcome: 'outcome_unknown', providerRequestId: 'hold-X' }],
    ['r5-simul-hold-first', { outcome: 'outcome_unknown', providerRequestId: 'hold-X' }, { outcome: 'succeeded', actual }],
  ] as Array<[string, Record<string, unknown>, Record<string, unknown>]>) {
    const raceId = await openDispatched(label);
    ledger.setReconcileMode({ kind: 'delay_outcome_unknown', delayMs: 150, settleDelayMs: 210 });
    const [r1, r2] = await Promise.all([
      postReconcile({ reservationId: raceId, ...firstBody }),
      postReconcile({ reservationId: raceId, ...secondBody }),
    ]);
    ledger.setReconcileMode({ kind: 'ok' });

    const settledAlready = r1.json.status === 'settled' || r2.json.status === 'settled';
    assert.equal(settledAlready, true, `${label}: omitted succeeded must complete settlement (got r1=${JSON.stringify(r1)} r2=${JSON.stringify(r2)})`);

    const racePg = await gateway.getReconciliationHandle(raceId, { owner: principal.owner, tenantId: TENANT_UUID });
    const raceRemote = await gateway.readLedgerReservation(raceId) as Record<string, unknown>;
    const expectedWinnerId = raceRemote.provider_request_id ?? null;
    assert.equal(racePg?.providerRequestId ?? null, expectedWinnerId, `${label}: PG & ledger provider_request_id must match 100%`);
    assert.equal(racePg?.providerRequestIdBound, true);
    assert.equal(racePg?.status, 'settled');
    assert.equal(racePg?.reconcilePending, false);
    assert.equal(raceRemote.status, 'settled');
    assert.equal(raceRemote.actual_settled, 88);
    assert.equal(raceRemote.reserved_held, 0);
    // Every wire call for this reservation that settled must match the single winning provider_request_id!
    const settledWires = wireFor(raceId).filter(([o]) => o === 'succeeded');
    assert.ok(settledWires.length >= 1);
    for (const [, wirePid] of settledWires) {
      assert.equal(wirePid, expectedWinnerId, `${label}: settled wire provider_request_id must equal winning ID`);
    }
    if (expectedWinnerId === null) {
      // Omitted succeeded won -> hold-X MUST have been rejected locally with 409 and 0 wire forwards!
      const holdResp = firstBody.outcome === 'outcome_unknown' ? r1 : r2;
      assert.equal(holdResp.status, 409, `${label}: losing hold-X must return 409 when omitted succeeded wins`);
      assert.deepEqual(wireFor(raceId), [['succeeded', null]]);
    }
  }

  // 14d. Same-amount succeeded WITH record-88 at 50ms after omitted succeeded (210ms delay) ->
  //      rejected 409 reconcile_facts_immutable locally (0 wire forward!), PG & ledger both NULL!
  const omitVsFinalId = await openDispatched('r5-omit-vs-final');
  ledger.setReconcileMode({ kind: 'delay_outcome_unknown', delayMs: 150, settleDelayMs: 210 });
  const ovfA = postReconcile({ reservationId: omitVsFinalId, outcome: 'succeeded', actual });
  await delay(50);
  const ovfB = postReconcile({ reservationId: omitVsFinalId, outcome: 'succeeded', actual, providerRequestId: 'record-88' });
  const [resOvfA, resOvfB] = await Promise.all([ovfA, ovfB]);
  assert.equal(resOvfA.status, 200);
  assert.equal(resOvfA.json.status, 'settled');
  assert.equal(resOvfB.status, 409, `Same-amount succeeded with record-88 after omitted succeeded must return 409 locally, got ${JSON.stringify(resOvfB)}`);
  assert.equal((resOvfB.json.details as Record<string, unknown>)?.reason, 'reconcile_facts_immutable');
  assert.deepEqual(
    wireFor(omitVsFinalId),
    [['succeeded', null]],
    'Only the original omitted-ID succeeded call may hit the ledger wire; conflicting record-88 must emit 0 wire calls',
  );
  ledger.setReconcileMode({ kind: 'ok' });

  // 14e. Non-terminal empty refresh (outcome_unknown without providerRequestId) leaves unbound ->
  //      subsequent authorized succeeded with record-88 binds cleanly!
  const emptyRefreshId = await openDispatched('r5-empty-refresh-then-id');
  const emptyRefRes = await postReconcile({ reservationId: emptyRefreshId, outcome: 'outcome_unknown' });
  assert.equal(emptyRefRes.status, 200);
  const pgAfterEmpty = await gateway.getReconciliationHandle(emptyRefreshId, { owner: principal.owner, tenantId: TENANT_UUID });
  assert.equal(pgAfterEmpty?.providerRequestId, null);
  assert.equal(pgAfterEmpty?.providerRequestIdBound, false, 'Empty non-terminal refresh must NOT prematurely seal bound-absent');
  const bindLaterRes = await postReconcile({ reservationId: emptyRefreshId, outcome: 'succeeded', actual, providerRequestId: 'record-88' });
  assert.equal(bindLaterRes.status, 200);
  assert.equal(bindLaterRes.json.status, 'settled');
  assert.deepEqual(wireFor(emptyRefreshId), [['outcome_unknown', null], ['succeeded', 'record-88']]);

  // 14f. Fresh restarted gateway reader/replayer: verify replay HTTP wire payloads AND PG + ledger readback!
  const freshDb = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
  t.after(async () => { await freshDb.close(); });
  const freshGateway = new distModelEgress.ModelEgressGateway({
    db: freshDb,
    ledger: new distModelEgress.AgentsBudgetLedgerClient({
      baseUrl: ledger.baseUrl,
      tenantId: TENANT_UUID,
      reconcileMaxRetries: 0,
    }),
  });

  const replayBeforeOmitFirst = wireFor(omitFirstId).length;
  const replayedOmitFirst = await freshGateway.reconcileReservation({
    reservationId: omitFirstId,
    owner: principal.owner,
    tenantId: TENANT_UUID,
    outcome: 'succeeded',
    actual,
  });
  assert.equal(replayedOmitFirst.ledgerStatus, 'settled');
  assert.equal(replayedOmitFirst.reconciliation?.replayed, true);
  assert.equal(replayedOmitFirst.ledgerEntryId, omitA.json.ledgerEntryId);
  assert.deepEqual(
    wireFor(omitFirstId).slice(replayBeforeOmitFirst),
    [['succeeded', null]],
    'Restarted replay of omitted-ID settlement MUST forward provider_request_id: null (never polluted hold-X)',
  );

  const replayBeforeOvf = wireFor(omitVsFinalId).length;
  const replayedOvf = await freshGateway.reconcileReservation({
    reservationId: omitVsFinalId,
    owner: principal.owner,
    tenantId: TENANT_UUID,
    outcome: 'succeeded',
    actual,
  });
  assert.equal(replayedOvf.ledgerStatus, 'settled');
  assert.equal(replayedOvf.reconciliation?.replayed, true);
  assert.equal(replayedOvf.ledgerEntryId, resOvfA.json.ledgerEntryId);
  assert.deepEqual(
    wireFor(omitVsFinalId).slice(replayBeforeOvf),
    [['succeeded', null]],
    'Restarted replay of omitVsFinal MUST forward provider_request_id: null (never polluted record-88)',
  );

  const freshPgOvf = await freshGateway.getReconciliationHandle(omitVsFinalId, { owner: principal.owner, tenantId: TENANT_UUID });
  const freshRemoteOvf = await freshGateway.readLedgerReservation(omitVsFinalId) as Record<string, unknown>;
  assert.equal(freshPgOvf?.providerRequestId, null);
  assert.equal(freshPgOvf?.providerRequestIdBound, true);
  assert.equal(freshPgOvf?.status, 'settled');
  assert.equal(freshPgOvf?.reconcilePending, false);
  assert.equal(freshPgOvf?.actualCostMicrousd, 88);
  assert.equal(freshRemoteOvf.provider_request_id ?? null, null);
  assert.equal(freshRemoteOvf.status, 'settled');
  assert.equal(freshRemoteOvf.actual_settled, 88);
  assert.equal(freshRemoteOvf.reserved_held, 0);
});

test('15. Round-6 Audit Regressions (compiled dist/engine + PG17): independent online migration step ID, non-DDL runtime role compatibility, and tentative claim revert on legacy 409 without PG poisoning', async t => {
  const distRoot = resolve('dist/engine');
  if (!existsSync(resolve(distRoot, 'packages/runtime/model-egress.js'))) {
    t.skip('dist/engine not built');
    return;
  }

  const distDatabase = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/database.js')).href);
  const { initializeDatabase } = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/schema.js')).href);
  const distModelEgress = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/model-egress.js')).href);
  const distUpgrade = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/upgrade.js')).href);

  const schema = 'eigos_r6_upgrade_' + randomUUID().replaceAll('-', '');
  const db = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
  const restrictedRole = `r6_noddl_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  t.after(async () => {
    try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); } catch {}
    try { await db.query(`DROP ROLE IF EXISTS ${restrictedRole}`); } catch {}
    await db.close();
  });
  await initializeDatabase(db);

  const ledger = await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);
  ledger.setMode({ kind: 'allow', budgetMicrousd: 100_000 });

  // 15a. Simulate exact d8b48a1f upgraded schema state:
  //      `0.20.2-model-egress-reconciliations-outbox` is already recorded as applied,
  //      `0.20.2-model-egress-reconciliations-request-id-bound` has NOT been applied,
  //      and columns `provider_request_id_bound` / `provider_request_id_claim_token` do NOT exist yet!
  const initialUpgrade = await distUpgrade.upgradePublicationStorage(db, { mode: 'online' });
  assert.ok(initialUpgrade.applied.includes('0.20.2-model-egress-reconciliations-outbox'));
  assert.ok(initialUpgrade.applied.includes('0.20.2-model-egress-reconciliations-request-id-bound'));
  assert.ok(initialUpgrade.applied.includes('0.20.2-model-egress-reconciliations-reserved-amounts'));

  await db.query(`ALTER TABLE ${db.schema}.model_egress_reconciliations DROP COLUMN IF EXISTS provider_request_id_bound`);
  await db.query(`ALTER TABLE ${db.schema}.model_egress_reconciliations DROP COLUMN IF EXISTS provider_request_id_claim_token`);
  await db.query(`ALTER TABLE ${db.schema}.model_egress_reconciliations DROP COLUMN IF EXISTS reserved_tokens`);
  await db.query(`ALTER TABLE ${db.schema}.model_egress_reconciliations DROP COLUMN IF EXISTS reserved_cost_microusd`);
  await db.query(
    `DELETE FROM ${db.schema}.schema_migrations WHERE id IN (
       '0.20.2-model-egress-reconciliations-request-id-bound',
       '0.20.2-model-egress-reconciliations-reserved-amounts'
     )`,
  );

  // Seed all 6 representative legacy rows (reserved, unknown, known, success, pending, lost)
  const legacyRows = [
    { id: 'res_r6_reserved', key: 'reserved', status: 'reserved', outcome: null, pending: false, pid: null, cost: null, entry: null },
    { id: 'res_r6_unknown', key: 'unknown', status: 'held_unknown', outcome: 'outcome_unknown', pending: true, pid: null, cost: null, entry: null },
    { id: 'res_r6_known', key: 'known', status: 'held_unknown', outcome: 'outcome_unknown', pending: true, pid: 'trusted', cost: null, entry: null },
    { id: 'res_r6_success', key: 'success', status: 'settled', outcome: 'succeeded', pending: false, pid: null, cost: 88, entry: 'le_r6_success' },
    { id: 'res_r6_pending', key: 'pending', status: 'dispatched', outcome: 'succeeded', pending: true, pid: null, cost: 88, entry: null },
    { id: 'res_r6_lost', key: 'lost', status: 'dispatched', outcome: null, pending: true, pid: null, cost: null, entry: null },
  ];
  for (const r of legacyRows) {
    await db.query(
      `INSERT INTO ${db.schema}.model_egress_reconciliations
         (reservation_id, idempotency_key, owner, tenant_id, route, provider, model, status, outcome,
          reconcile_pending, actual_input_tokens, actual_output_tokens, actual_cost_microusd,
          ledger_entry_id, provider_request_id, created_at, updated_at)
       VALUES ($1, $2, $3, $4, 'compute_registry', 'mock', 'llm', $5, $6, $7, $8, $9, $10, $11, $12, clock_timestamp(), clock_timestamp())`,
      [r.id, r.key, principal.owner, TENANT_UUID, r.status, r.outcome, r.pending, r.cost ? 17 : null, r.cost ? 23 : null, r.cost, r.entry, r.pid],
    );
  }

  const hasCol = async (col: string) => {
    const res = await db.query(
      `SELECT 1 FROM information_schema.columns WHERE table_schema = $1 AND table_name = 'model_egress_reconciliations' AND column_name = $2`,
      [schema, col],
    );
    return (res.rowCount ?? 0) === 1;
  };
  assert.equal(await hasCol('provider_request_id_bound'), false);
  assert.equal(await hasCol('provider_request_id_claim_token'), false);

  // Run online upgrade from d8b48a1f -> new independent steps MUST apply and backfill immediately!
  const upgraded = await distUpgrade.upgradePublicationStorage(db, { mode: 'online' });
  assert.ok(upgraded.skipped.includes('0.20.2-model-egress-reconciliations-outbox'));
  assert.ok(upgraded.applied.includes('0.20.2-model-egress-reconciliations-request-id-bound'));
  assert.ok(upgraded.applied.includes('0.20.2-model-egress-reconciliations-reserved-amounts'));
  assert.equal(await hasCol('provider_request_id_bound'), true, 'provider_request_id_bound must exist immediately after online upgrade');
  assert.equal(await hasCol('provider_request_id_claim_token'), true, 'provider_request_id_claim_token must exist immediately after online upgrade');
  assert.equal(await hasCol('reserved_tokens'), true, 'reserved_tokens must exist immediately after online upgrade');
  assert.equal(await hasCol('reserved_cost_microusd'), true, 'reserved_cost_microusd must exist immediately after online upgrade');

  // Repeat online upgrade -> 100% idempotent!
  const upgradedAgain = await distUpgrade.upgradePublicationStorage(db, { mode: 'online' });
  assert.ok(upgradedAgain.skipped.includes('0.20.2-model-egress-reconciliations-outbox'));
  assert.ok(upgradedAgain.skipped.includes('0.20.2-model-egress-reconciliations-request-id-bound'));
  assert.ok(upgradedAgain.skipped.includes('0.20.2-model-egress-reconciliations-reserved-amounts'));
  assert.equal(upgradedAgain.applied.length, 0);

  // Verify exact backfill state on all 6 legacy rows
  const backfilled = (await db.query(
    `SELECT idempotency_key, provider_request_id_bound FROM ${db.schema}.model_egress_reconciliations`,
  )).rows as Array<{ idempotency_key: string; provider_request_id_bound: boolean }>;
  const boundByKey = new Map(backfilled.map(r => [r.idempotency_key, r.provider_request_id_bound]));
  assert.equal(boundByKey.get('reserved'), false);
  assert.equal(boundByKey.get('unknown'), false);
  assert.equal(boundByKey.get('lost'), false);
  assert.equal(boundByKey.get('known'), true);
  assert.equal(boundByKey.get('success'), true);
  assert.equal(boundByKey.get('pending'), true);

  // 15b. Strictly restricted non-DDL runtime PG role (NOSUPERUSER, NOCREATEDB, no CREATE/ALTER)
  //      runs listReconciliationHandles & reconcileReservation with ZERO DDL errors!
  await db.query(`CREATE ROLE ${restrictedRole} LOGIN PASSWORD 'noddl_pw' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS`);
  await db.query(`GRANT USAGE ON SCHEMA ${db.schema} TO ${restrictedRole}`);
  await db.query(`REVOKE CREATE ON SCHEMA ${db.schema} FROM ${restrictedRole}`);
  await db.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE ${db.schema}.model_egress_reconciliations TO ${restrictedRole}`);

  const baseDbUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  baseDbUrl.username = restrictedRole;
  baseDbUrl.password = 'noddl_pw';
  const restrictedDb = new distDatabase.Database(baseDbUrl.toString(), schema);
  t.after(async () => { await restrictedDb.close(); });

  const ledgerClient = new distModelEgress.AgentsBudgetLedgerClient({
    baseUrl: ledger.baseUrl,
    tenantId: TENANT_UUID,
    reconcileMaxRetries: 0,
  });
  const restrictedGw = new distModelEgress.ModelEgressGateway({ db: restrictedDb, ledger: ledgerClient });

  // First call on fresh restrictedGw (outboxEnsured === false!) MUST succeed with ZERO DDL!
  const listedAsRestricted = await restrictedGw.listReconciliationHandles(principal.owner);
  assert.equal(listedAsRestricted.length, 6);

  // Confirmed legacy row (`known`, pid='trusted', bound=true, claim_token=null) MUST reject conflicting ID locally
  // with 0 wire calls and NEVER revert `'trusted'`!
  const wireBeforeKnownConflict = ledger.reconcileWireLog.length;
  await assert.rejects(
    restrictedGw.reconcileReservation({
      reservationId: 'res_r6_known',
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'outcome_unknown',
      providerRequestId: 'other-Y',
    }),
    (err: { code?: string; details?: { reason?: string } }) =>
      err.code === 'CONFLICT' && err.details?.reason === 'reconcile_facts_immutable',
  );
  assert.equal(ledger.reconcileWireLog.length, wireBeforeKnownConflict, 'Confirmed bound row must reject locally with 0 wire calls');
  const knownAfter = await restrictedGw.getReconciliationHandle('res_r6_known', { owner: principal.owner, tenantId: TENANT_UUID });
  assert.equal(knownAfter?.providerRequestId, 'trusted');
  assert.equal(knownAfter?.providerRequestIdBound, true);

  // 15c. Legacy unbound in-flight row already settled downstream with NULL (dropped response) ->
  //      `wrong-X` returns 409 AND reverts tentative claim (ZERO PG poisoning!) ->
  //      subsequent omitted-ID replay forwards ['succeeded', null], succeeds with replayed=true
  //      and identical ledger_entry_id, and seals settled/pending=false/pid=null/bound=true!
  const actual = { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 };
  const s = await restrictedGw.begin({
    route: 'compute_registry',
    owner: principal.owner,
    tenantId: TENANT_UUID,
    provider: 'mock',
    model: 'llm',
    idempotencyKey: 'r6-legacy-lost',
    estimate: { input_tokens: 12, max_output_tokens: 100 },
  });
  await s.markDispatching();
  await fetch(`${provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
  const lostId = ledger.reservations.at(-1)!.reservationId;

  // Simulate legacy pre-Round-5 dropped settlement directly on ledger (leaving PG unbound: dispatched/null/bound=false)
  ledger.setReconcileMode({ kind: 'drop_after_commit' });
  await assert.rejects(
    ledgerClient.reconcile(
      lostId,
      { outcome: 'succeeded', actual, provider_request_id: null, error_code: null },
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    ),
  );
  ledger.setReconcileMode({ kind: 'ok' });

  const ledgerSettledState = ledger.getReservationState(lostId)!;
  assert.equal(ledgerSettledState.status, 'settled');
  assert.equal(ledgerSettledState.actualSettled, 88);
  assert.equal(ledgerSettledState.providerRequestId ?? null, null);
  const origLedgerEntryId = ledgerSettledState.ledgerEntryId!;
  assert.ok(origLedgerEntryId);

  const pgBeforeWrongX = await restrictedGw.getReconciliationHandle(lostId, { owner: principal.owner, tenantId: TENANT_UUID });
  assert.equal(pgBeforeWrongX?.status, 'dispatched');
  assert.equal(pgBeforeWrongX?.providerRequestId, null);
  assert.equal(pgBeforeWrongX?.providerRequestIdBound, false);

  // Authorized caller submits `wrong-X` -> ledger returns 409 RECONCILE_CONFLICT -> tentative claim MUST revert!
  const wireBeforeRecovery = ledger.reconcileWireLog.filter(w => w.reservationId === lostId).length;
  await assert.rejects(
    restrictedGw.reconcileReservation({
      reservationId: lostId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'succeeded',
      actual,
      providerRequestId: 'wrong-X',
    }),
    (err: { code?: string; details?: { reason?: string } }) =>
      err.code === 'CONFLICT' && err.details?.reason === 'reconcile_conflict',
  );

  // PG must NOT be permanently poisoned with `wrong-X` — authoritative GET /v1/budgets/reservations/{id}
  // immediately heals PG to the settled `null` record!
  const pgAfterWrongX = await restrictedGw.getReconciliationHandle(lostId, { owner: principal.owner, tenantId: TENANT_UUID });
  assert.equal(pgAfterWrongX?.providerRequestId, null, 'Rejected wrong-X must NOT remain persisted in PG');
  assert.equal(pgAfterWrongX?.providerRequestIdBound, true, 'Authoritative terminal heal binds null provider_request_id');
  assert.equal(pgAfterWrongX?.status, 'settled');
  assert.equal(pgAfterWrongX?.reconcilePending, false);
  assert.equal(pgAfterWrongX?.ledgerEntryId, origLedgerEntryId);

  // Exact omitted-ID replay MUST now forward ['succeeded', null], get 200 replayed=true + origLedgerEntryId, and seal PG!
  const recovered = await restrictedGw.reconcileReservation({
    reservationId: lostId,
    owner: principal.owner,
    authorizedOverride: true,
    outcome: 'succeeded',
    actual,
  });
  assert.equal(recovered.ledgerStatus, 'settled');
  assert.equal(recovered.reconciliation?.replayed, true);
  assert.equal(recovered.ledgerEntryId, origLedgerEntryId);

  const recoveryWires = ledger.reconcileWireLog
    .filter(w => w.reservationId === lostId)
    .slice(wireBeforeRecovery)
    .map(w => [w.outcome, w.provider_request_id]);
  assert.deepEqual(recoveryWires, [['succeeded', 'wrong-X'], ['succeeded', null]]);

  const pgFinal = await restrictedGw.getReconciliationHandle(lostId, { owner: principal.owner, tenantId: TENANT_UUID });
  assert.equal(pgFinal?.status, 'settled');
  assert.equal(pgFinal?.reconcilePending, false);
  assert.equal(pgFinal?.providerRequestId, null);
  assert.equal(pgFinal?.providerRequestIdBound, true);
  assert.equal(pgFinal?.ledgerEntryId, origLedgerEntryId);

  // 15d. Ambiguous transport drop (`drop_after_commit` on a new-version call) MUST NOT revert tentative bound-absent!
  const sAmb = await restrictedGw.begin({
    route: 'compute_registry',
    owner: principal.owner,
    tenantId: TENANT_UUID,
    provider: 'mock',
    model: 'llm',
    idempotencyKey: 'r6-ambiguous-no-revert',
    estimate: { input_tokens: 12, max_output_tokens: 100 },
  });
  await sAmb.markDispatching();
  await fetch(`${provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
  const ambId = ledger.reservations.at(-1)!.reservationId;

  ledger.setReconcileMode({ kind: 'drop_after_commit' });
  await assert.rejects(
    restrictedGw.reconcileReservation({
      reservationId: ambId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'succeeded',
      actual,
    }),
  );
  ledger.setReconcileMode({ kind: 'ok' });

  // Tentative bound-absent MUST remain sealed after ambiguous transport drop so conflicting `late-wrong` is blocked locally!
  const pgAmb = await restrictedGw.getReconciliationHandle(ambId, { owner: principal.owner, tenantId: TENANT_UUID });
  assert.equal(pgAmb?.providerRequestId, null);
  assert.equal(pgAmb?.providerRequestIdBound, true, 'Ambiguous transport drop must NOT revert tentative bound-absent');

  const ambWireBefore = ledger.reconcileWireLog.filter(w => w.reservationId === ambId).length;
  await assert.rejects(
    restrictedGw.reconcileReservation({
      reservationId: ambId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'succeeded',
      actual,
      providerRequestId: 'late-wrong',
    }),
    (err: { code?: string; details?: { reason?: string } }) =>
      err.code === 'CONFLICT' && err.details?.reason === 'reconcile_facts_immutable',
  );
  assert.equal(ledger.reconcileWireLog.filter(w => w.reservationId === ambId).length, ambWireBefore, 'Conflicting ID after ambiguous drop must emit 0 wire forwards');

  const ambReplay = await restrictedGw.reconcileReservation({
    reservationId: ambId,
    owner: principal.owner,
    authorizedOverride: true,
    outcome: 'succeeded',
    actual,
  });
  assert.equal(ambReplay.ledgerStatus, 'settled');
  assert.equal(ambReplay.reconciliation?.replayed, true);
});

test('16. Round-7 double-fault recovery on unconfirmed tentative claims, >200-entry ledger pagination & active concurrent claim protection (compiled dist/engine + non-DDL PG role)', async t => {
  const distRoot = resolve('dist/engine');
  if (!existsSync(resolve(distRoot, 'packages/runtime/model-egress.js'))) {
    t.skip('dist/engine not built');
    return;
  }

  const distDatabase = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/database.js')).href);
  const { initializeDatabase } = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/schema.js')).href);
  const distUpgrade = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/upgrade.js')).href);
  const distModelEgress = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/model-egress.js')).href);

  const schema = `eigos_f2_r7_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const adminDb = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
  await initializeDatabase(adminDb);
  const extraDbsR7: Array<{ close: () => Promise<void> }> = [];
  let restrictedRoleToDrop: string | null = null;
  t.after(async () => {
    await Promise.all(extraDbsR7.map(db => db.close().catch(() => {})));
    if (restrictedRoleToDrop) {
      await adminDb.query(`REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA ${schema} FROM ${restrictedRoleToDrop}`).catch(() => {});
      await adminDb.query(`REVOKE USAGE ON SCHEMA ${schema} FROM ${restrictedRoleToDrop}`).catch(() => {});
      await adminDb.query(`DROP ROLE IF EXISTS ${restrictedRoleToDrop}`).catch(() => {});
    }
    await adminDb.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`).catch(() => {});
    await adminDb.close();
  });

  // Simulate pre-Round-5 DB (d8b48a1f) where `0.20.2-model-egress-reconciliations-outbox` already applied
  // WITHOUT `provider_request_id_bound` / `provider_request_id_claim_token`.
  const initialUpgrade = await distUpgrade.upgradePublicationStorage(adminDb, { mode: 'online' });
  assert.ok(initialUpgrade.applied.includes('0.20.2-model-egress-reconciliations-outbox'));
  await adminDb.query(
    `DELETE FROM ${schema}.schema_migrations WHERE id IN ($1, $2)`,
    [
      '0.20.2-model-egress-reconciliations-request-id-bound',
      '0.20.2-model-egress-reconciliations-reserved-amounts',
    ],
  );
  await adminDb.query(
    `ALTER TABLE ${schema}.model_egress_reconciliations
       DROP COLUMN IF EXISTS provider_request_id_bound,
       DROP COLUMN IF EXISTS provider_request_id_claim_token,
       DROP COLUMN IF EXISTS reserved_tokens,
       DROP COLUMN IF EXISTS reserved_cost_microusd`,
  );

  // Run online migration twice: pass 1 applies only the two new steps, pass 2 is idempotent.
  const up1 = await distUpgrade.upgradePublicationStorage(adminDb, { mode: 'online' });
  assert.deepEqual(up1.applied, [
    '0.20.2-model-egress-reconciliations-request-id-bound',
    '0.20.2-model-egress-reconciliations-reserved-amounts',
  ]);
  assert.ok(up1.skipped.includes('0.20.2-model-egress-reconciliations-outbox'));
  const up2 = await distUpgrade.upgradePublicationStorage(adminDb, { mode: 'online' });
  assert.equal(up2.applied.length, 0);

  // Create strictly non-DDL PG runtime role (no ALTER/CREATE privileges).
  const restrictedRole = `noddl_r7_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  restrictedRoleToDrop = restrictedRole;
  const restrictedPw = randomUUID();
  await adminDb.query(`CREATE ROLE ${restrictedRole} LOGIN PASSWORD '${restrictedPw}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS`);
  await adminDb.query(`GRANT USAGE ON SCHEMA ${schema} TO ${restrictedRole}`);
  await adminDb.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ${schema}.model_egress_reconciliations TO ${restrictedRole}`);

  const restrictedUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  restrictedUrl.username = restrictedRole;
  restrictedUrl.password = restrictedPw;
  const openRestrictedDb = () => {
    const db = new distDatabase.Database(restrictedUrl.toString(), schema);
    extraDbsR7.push(db);
    return db;
  };
  interface InspectOutboxRow {
    status: string;
    outcome: string | null;
    reconcile_pending: boolean;
    actual_input_tokens: number | null;
    actual_output_tokens: number | null;
    actual_cost_microusd: string | number | null;
    ledger_entry_id: string | null;
    provider_request_id: string | null;
    provider_request_id_bound: boolean;
    provider_request_id_claim_token: string | null;
  }
  const inspectPgRow = async (db: { query: (sql: string, params?: unknown[]) => Promise<{ rows: InspectOutboxRow[] }> }, reservationId: string) => {
    const res = await db.query(
      `SELECT status, outcome, reconcile_pending, actual_input_tokens, actual_output_tokens, actual_cost_microusd,
              ledger_entry_id, provider_request_id, provider_request_id_bound, provider_request_id_claim_token
         FROM ${schema}.model_egress_reconciliations
        WHERE reservation_id = $1`,
      [reservationId],
    );
    return res.rows[0] ?? null;
  };

  const ledger = await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);
  const actual = { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 };
  const makeFreshGw = () => {
    const db = openRestrictedDb();
    const client = new distModelEgress.AgentsBudgetLedgerClient({
      baseUrl: ledger.baseUrl,
      tenantId: TENANT_UUID,
      reconcileMaxRetries: 0,
    });
    return { db, client, gw: new distModelEgress.ModelEgressGateway({ db, ledger: client }) };
  };

  // Helper to seed an upgraded legacy unbound row whose omitted-ID settlement committed on ledger (dropped response).
  const seedLegacyLostRow = async (key: string) => {
    const { gw, client } = makeFreshGw();
    const s = await gw.begin({
      route: 'compute_registry',
      owner: principal.owner,
      tenantId: TENANT_UUID,
      provider: 'mock',
      model: 'llm',
      idempotencyKey: key,
      estimate: { input_tokens: 12, max_output_tokens: 100 },
    });
    await s.markDispatching();
    await fetch(`${provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
    const resId = ledger.reservations.at(-1)!.reservationId;
    ledger.setReconcileMode({ kind: 'drop_after_commit' });
    await assert.rejects(
      client.reconcile(
        resId,
        { outcome: 'succeeded', actual, provider_request_id: null, error_code: null },
        { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
      ),
    );
    ledger.setReconcileMode({ kind: 'ok' });
    const entryId = ledger.getReservationState(resId)!.ledgerEntryId!;
    assert.ok(entryId);
    return { resId, entryId };
  };

  // --- 16a. Exact double-fault (`double.js`) + >200-entry pagination fallback under non-DDL PG role ---
  const { resId: lostId, entryId: lostEntryId } = await seedLegacyLostRow('r7-double-fault-250');
  const providerCountAfterSeed = provider.count();
  // Simulate older Agents without GET /v1/budgets/reservations/{id} (404) AND bury target entry
  // behind 250 newer dummy entries while ignoring `reservation_id` filter on GET /v1/budgets/ledger!
  ledger.setReservationGetMode({ kind: 'http_error', status: 404 });
  ledger.setLedgerListMode({
    kind: 'enabled',
    ignoreReservationIdFilter: true,
    prependDummyEntries: 250,
  });

  // Call 1 (`wrong-X`): ledger rejects & drops 409 response -> UNAVAILABLE, conservative claim retained!
  ledger.setReconcileMode({ kind: 'drop_conflict_once', remainingDrops: 1 });
  const c1 = makeFreshGw();
  await assert.rejects(
    c1.gw.reconcileReservation({
      reservationId: lostId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'succeeded',
      actual,
      providerRequestId: 'wrong-X',
    }),
    (err: { code?: string }) => err.code === 'UNAVAILABLE',
  );
  ledger.setReconcileMode({ kind: 'ok' });

  const afterCall1 = await inspectPgRow(c1.db, lostId);
  assert.equal(afterCall1?.status, 'dispatched');
  assert.equal(afterCall1?.provider_request_id, 'wrong-X');
  assert.equal(afterCall1?.provider_request_id_bound, true);
  assert.ok(afterCall1?.provider_request_id_claim_token, 'Dropped 409 must retain tentative claim token');
  assert.equal(afterCall1?.reconcile_pending, true);
  assert.equal(ledger.ledgerListRequests.length, 0, 'Ambiguous transport drop must not clear or sync claim');

  // Call 2 (fresh DB + GW) retries `wrong-X` -> explicit 409 -> paginates >200 entries -> heals PG atomically!
  const c2 = makeFreshGw();
  await assert.rejects(
    c2.gw.reconcileReservation({
      reservationId: lostId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'succeeded',
      actual,
      providerRequestId: 'wrong-X',
    }),
    (err: { code?: string; details?: { reason?: string; ledgerStatus?: number } }) =>
      err.code === 'CONFLICT' && err.details?.reason === 'reconcile_conflict' && err.details?.ledgerStatus === 409,
  );
  assert.equal(ledger.ledgerListRequests.length, 3, 'Must paginate past 200 entries via offset=200 and scan to empty exhaustion in 3 requests');
  assert.ok(ledger.ledgerListRequests[0]!.includes(`reservation_id=${encodeURIComponent(lostId)}`));
  assert.ok(ledger.ledgerListRequests[0]!.includes('limit=200'));
  assert.ok(ledger.ledgerListRequests[1]!.includes('offset=200'));
  assert.ok(ledger.ledgerListRequests[2]!.includes('offset=251'));

  const afterCall2 = await inspectPgRow(c2.db, lostId);
  assert.equal(afterCall2?.status, 'settled');
  assert.equal(afterCall2?.outcome, 'succeeded');
  assert.equal(afterCall2?.reconcile_pending, false);
  assert.equal(Number(afterCall2?.actual_input_tokens), 17);
  assert.equal(Number(afterCall2?.actual_output_tokens), 23);
  assert.equal(Number(afterCall2?.actual_cost_microusd), 88);
  assert.equal(afterCall2?.ledger_entry_id, lostEntryId);
  assert.equal(afterCall2?.provider_request_id, null);
  assert.equal(afterCall2?.provider_request_id_bound, true);
  assert.equal(afterCall2?.provider_request_id_claim_token, null);

  // Call 3 (fresh DB + GW, omitted providerRequestId) & Call 4 (fresh DB + GW, explicit null):
  // BOTH succeed cleanly with 0 wrong-X forwards and 0 extra provider HTTP calls!
  const wireBeforeC3 = ledger.reconcileWireLog.filter(w => w.reservationId === lostId).length;
  const c3 = makeFreshGw();
  const r3 = await c3.gw.reconcileReservation({
    reservationId: lostId,
    owner: principal.owner,
    authorizedOverride: true,
    outcome: 'succeeded',
    actual,
  });
  assert.equal(r3.ledgerStatus, 'settled');
  assert.equal(r3.reconciliation?.replayed, true);
  assert.equal(r3.ledgerEntryId, lostEntryId);

  const c4 = makeFreshGw();
  const r4 = await c4.gw.reconcileReservation({
    reservationId: lostId,
    owner: principal.owner,
    authorizedOverride: true,
    outcome: 'succeeded',
    actual,
    providerRequestId: null,
  });
  assert.equal(r4.ledgerStatus, 'settled');
  assert.equal(r4.reconciliation?.replayed, true);
  assert.equal(r4.ledgerEntryId, lostEntryId);

  const c3c4Wires = ledger.reconcileWireLog
    .filter(w => w.reservationId === lostId)
    .slice(wireBeforeC3)
    .map(w => [w.outcome, w.provider_request_id]);
  assert.deepEqual(c3c4Wires, [['succeeded', null], ['succeeded', null]], 'Zero wrong-X forwards on Call 3/4');
  assert.equal(provider.count(), providerCountAfterSeed, 'Zero extra provider HTTP calls during recovery');

  // --- 16b. Proven-unbound CAS-revert vs 404 fail-closed retention ---
  // Subcase 16b-i: Proven-unbound server reservation (GET /v1/budgets/reservations/{id} returns
  // `status='dispatched', provider_request_id=null, provider_request_id_bound=false`):
  // deterministic 422 on failed_unbilled without proof safely CAS-reverts tentative `wrong-X` back to unbound!
  ledger.setReservationGetMode({ kind: 'enabled' });
  ledger.setLedgerListMode({ kind: 'enabled' });
  const unboundSeed = makeFreshGw();
  const sUnbound = await unboundSeed.gw.begin({
    route: 'compute_registry',
    owner: principal.owner,
    tenantId: TENANT_UUID,
    provider: 'mock',
    model: 'llm',
    idempotencyKey: 'r7-proven-unbound-cas',
    estimate: { input_tokens: 12, max_output_tokens: 100 },
  });
  await sUnbound.markDispatching();
  await fetch(`${provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
  const unboundId = ledger.reservations.at(-1)!.reservationId;

  ledger.setReconcileMode({ kind: 'reject_failed_unbilled_missing_proof' });
  await assert.rejects(
    makeFreshGw().gw.reconcileReservation({
      reservationId: unboundId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed_unbilled',
      providerRequestId: 'wrong-X',
    }),
    (err: { code?: string; details?: { ledgerStatus?: number } }) =>
      err.code === 'UNAVAILABLE' && err.details?.ledgerStatus === 422,
  );
  ledger.setReconcileMode({ kind: 'ok' });

  const afterProvenUnboundCas = await inspectPgRow(unboundSeed.db, unboundId);
  assert.equal(afterProvenUnboundCas?.provider_request_id, null);
  assert.equal(afterProvenUnboundCas?.provider_request_id_bound, false);
  assert.equal(afterProvenUnboundCas?.provider_request_id_claim_token, null);

  const unboundSettled = await makeFreshGw().gw.reconcileReservation({
    reservationId: unboundId,
    owner: principal.owner,
    authorizedOverride: true,
    outcome: 'succeeded',
    actual,
  });
  assert.equal(unboundSettled.ledgerStatus, 'settled');
  assert.equal((await inspectPgRow(unboundSeed.db, unboundId))?.provider_request_id, null);

  // Subcase 16b-ii: When BOTH GET /v1/budgets/reservations/{id} AND GET /v1/budgets/ledger return 404,
  // Foundry MUST FAIL CLOSED and NEVER clear tentative `wrong-X`; once readback is restored it heals cleanly!
  ledger.setReservationGetMode({ kind: 'http_error', status: 404 });
  ledger.setLedgerListMode({ kind: 'disabled' });
  const { resId: noRbId1, entryId: noRbEntry1 } = await seedLegacyLostRow('r7-double-404-fail-closed');
  ledger.setReconcileMode({ kind: 'drop_conflict_once', remainingDrops: 1 });
  await assert.rejects(
    makeFreshGw().gw.reconcileReservation({
      reservationId: noRbId1,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'succeeded',
      actual,
      providerRequestId: 'wrong-X',
    }),
    (err: { code?: string }) => err.code === 'UNAVAILABLE',
  );
  ledger.setReconcileMode({ kind: 'ok' });

  const noRb2 = makeFreshGw();
  await assert.rejects(
    noRb2.gw.reconcileReservation({
      reservationId: noRbId1,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'succeeded',
      actual,
      providerRequestId: 'wrong-X',
    }),
    (err: { code?: string; details?: { reason?: string } }) =>
      err.code === 'CONFLICT' && err.details?.reason === 'reconcile_conflict',
  );
  // 404 readback MUST preserve wrong-X + bound=true + claim_token (NEVER clear on 404!)
  const noRbRowAfter404 = await inspectPgRow(noRb2.db, noRbId1);
  assert.equal(noRbRowAfter404?.provider_request_id, 'wrong-X');
  assert.equal(noRbRowAfter404?.provider_request_id_bound, true);
  assert.ok(noRbRowAfter404?.provider_request_id_claim_token);

  // Once authoritative GET /v1/budgets/reservations/{id} is restored, direct omitted-ID heals and recovers in one call!
  ledger.setReservationGetMode({ kind: 'enabled' });
  const noRb3 = makeFreshGw();
  const noRbRes3 = await noRb3.gw.reconcileReservation({
    reservationId: noRbId1,
    owner: principal.owner,
    authorizedOverride: true,
    outcome: 'succeeded',
    actual,
  });
  assert.equal(noRbRes3.ledgerStatus, 'settled');
  assert.equal(noRbRes3.reconciliation?.replayed, true);
  assert.equal(noRbRes3.ledgerEntryId, noRbEntry1);
  const healedDirectPg = await inspectPgRow(noRb3.db, noRbId1);
  assert.equal(healedDirectPg?.status, 'settled');
  assert.equal(healedDirectPg?.provider_request_id, null);
  assert.equal(healedDirectPg?.provider_request_id_bound, true);
  assert.equal(healedDirectPg?.provider_request_id_claim_token, null);

  // --- 16c. Positive no-drop control (`positive.js`) + repeated-page infinite-loop guard ---
  const { resId: posId, entryId: posEntryId } = await seedLegacyLostRow('r7-positive-nodrop');
  ledger.ledgerListRequests.length = 0;
  ledger.setReservationGetMode({ kind: 'http_error', status: 404 });
  ledger.setLedgerListMode({
    kind: 'enabled',
    ignoreReservationIdFilter: false,
    prependDummyEntries: 250,
  });
  const pos1 = makeFreshGw();
  await assert.rejects(
    pos1.gw.reconcileReservation({
      reservationId: posId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'succeeded',
      actual,
      providerRequestId: 'wrong-X',
    }),
    (err: { code?: string; details?: { reason?: string } }) =>
      err.code === 'CONFLICT' && err.details?.reason === 'reconcile_conflict',
  );
  assert.equal(ledger.ledgerListRequests.length, 2, 'Filtered reservation_id query finds entry on page 1 and verifies exhaustion on page 2');
  const posPg = await inspectPgRow(pos1.db, posId);
  assert.equal(posPg?.status, 'settled');
  assert.equal(posPg?.provider_request_id, null);
  assert.equal(posPg?.provider_request_id_bound, true);
  assert.equal(posPg?.provider_request_id_claim_token, null);
  assert.equal(posPg?.ledger_entry_id, posEntryId);

  const posReplay = await makeFreshGw().gw.reconcileReservation({
    reservationId: posId,
    owner: principal.owner,
    authorizedOverride: true,
    outcome: 'succeeded',
    actual,
  });
  assert.equal(posReplay.ledgerStatus, 'settled');
  assert.equal(posReplay.reconciliation?.replayed, true);
  assert.equal(posReplay.ledgerEntryId, posEntryId);

  // Infinite-loop guard: mock ignores BOTH reservation_id AND offset -> stops after 2 requests cleanly!
  ledger.ledgerListRequests.length = 0;
  ledger.setLedgerListMode({
    kind: 'enabled',
    ignoreReservationIdFilter: true,
    ignoreOffset: true,
    prependDummyEntries: 250,
  });
  const loopGuardResult = await makeFreshGw().client.findLedgerEntryByReservation(
    `res_missing_${randomUUID()}`,
    { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
  );
  assert.equal(loopGuardResult.status, 'lookup_failed');
  assert.equal(loopGuardResult.errorCode, 'ledger_lookup_truncated');
  assert.equal(ledger.ledgerListRequests.length, 2, 'Repeated-page guard must halt after 2 requests');

  // --- 16d. Active concurrent claim protection: mismatch while hold-X is in flight MUST fail locally (0 wire) ---
  ledger.setLedgerListMode({ kind: 'disabled' });
  const activeSeed = makeFreshGw();
  const sActive = await activeSeed.gw.begin({
    route: 'compute_registry',
    owner: principal.owner,
    tenantId: TENANT_UUID,
    provider: 'mock',
    model: 'llm',
    idempotencyKey: 'r7-active-claim-race',
    estimate: { input_tokens: 12, max_output_tokens: 100 },
  });
  await sActive.markDispatching();
  await fetch(`${provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
  const activeResId = ledger.reservations.at(-1)!.reservationId;

  const gateTarget16d = ledger.gatedOutcomeUnknownCount() + 1;
  ledger.setReconcileMode({ kind: 'gate_outcome_unknown' });
  const activeWireBefore = ledger.reconcileWireLog.filter(w => w.reservationId === activeResId).length;
  const holdPromise = makeFreshGw().gw.reconcileReservation({
    reservationId: activeResId,
    owner: principal.owner,
    authorizedOverride: true,
    outcome: 'outcome_unknown',
    providerRequestId: 'hold-X',
  });
  await ledger.waitForGatedOutcomeUnknown(gateTarget16d);

  // While hold-X is actively in flight (claim_token set), conflicting record-88 and explicit null
  // MUST fail locally with 409 reconcile_facts_immutable, 0 wire forwards, and leave hold-X intact!
  const wireMidFlight = ledger.reconcileWireLog.filter(w => w.reservationId === activeResId).length;
  assert.equal(wireMidFlight - activeWireBefore, 1, 'Only hold-X should be in flight on the wire');
  const midFlightPg = await inspectPgRow(activeSeed.db, activeResId);
  assert.equal(midFlightPg?.provider_request_id, 'hold-X');
  assert.ok(midFlightPg?.provider_request_id_claim_token, 'In-flight hold-X must hold an active claim token');
  await assert.rejects(
    makeFreshGw().gw.reconcileReservation({
      reservationId: activeResId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'succeeded',
      actual,
      providerRequestId: 'record-88',
    }),
    (err: { code?: string; details?: { reason?: string } }) =>
      err.code === 'CONFLICT' && err.details?.reason === 'reconcile_facts_immutable',
  );
  await assert.rejects(
    makeFreshGw().gw.reconcileReservation({
      reservationId: activeResId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'succeeded',
      actual,
      providerRequestId: null,
    }),
    (err: { code?: string; details?: { reason?: string } }) =>
      err.code === 'CONFLICT' && err.details?.reason === 'reconcile_facts_immutable',
  );
  assert.equal(
    ledger.reconcileWireLog.filter(w => w.reservationId === activeResId).length,
    wireMidFlight,
    'Conflicting concurrent callers must emit 0 wire forwards and never clear active hold-X claim',
  );

  ledger.releaseGatedOutcomeUnknown();
  const holdDone = await holdPromise;
  assert.equal(holdDone.ledgerStatus, 'held_unknown');
  ledger.setReconcileMode({ kind: 'ok' });

  const afterHoldPg = await inspectPgRow(activeSeed.db, activeResId);
  assert.equal(afterHoldPg?.provider_request_id, 'hold-X');
  assert.equal(afterHoldPg?.provider_request_id_bound, true);
  assert.equal(afterHoldPg?.provider_request_id_claim_token, null);

  const finalActive = await makeFreshGw().gw.reconcileReservation({
    reservationId: activeResId,
    owner: principal.owner,
    authorizedOverride: true,
    outcome: 'succeeded',
    actual,
  });
  assert.equal(finalActive.ledgerStatus, 'settled');
  const finalActivePg = await inspectPgRow(activeSeed.db, activeResId);
  assert.equal(finalActivePg?.status, 'settled');
  assert.equal(finalActivePg?.provider_request_id, 'hold-X');
  assert.equal(ledger.getReservationState(activeResId)?.providerRequestId, 'hold-X');
});

test('17. Round-8 P1 regressions (compiled dist/engine + PG17): claim-version refresh guard, 3-state lookup_failed on 503/truncation, all-outcome billable actuals, and dynamic multi-page offset pagination', async t => {
  const distRoot = resolve('dist/engine');
  if (!existsSync(resolve(distRoot, 'packages/runtime/model-egress.js'))) {
    t.skip('dist/engine not built');
    return;
  }

  const distDatabase = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/database.js')).href);
  const { initializeDatabase } = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/schema.js')).href);
  const distUpgrade = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/upgrade.js')).href);
  const distModelEgress = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/model-egress.js')).href);

  const schema = `eigos_f2_r8_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const adminDb = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
  await initializeDatabase(adminDb);
  await distUpgrade.upgradePublicationStorage(adminDb, { mode: 'online' });
  const extraDbsR8: Array<{ close: () => Promise<void> }> = [];
  t.after(async () => {
    await Promise.all(extraDbsR8.map(db => db.close().catch(() => {})));
    await adminDb.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`).catch(() => {});
    await adminDb.close();
  });

  const ledger = await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);
  ledger.setMode({ kind: 'allow', budgetMicrousd: 1_000_000 });

  interface OutboxRowR8 {
    status: string;
    outcome: string | null;
    reconcile_pending: boolean;
    actual_input_tokens: string | number | null;
    actual_output_tokens: string | number | null;
    actual_cost_microusd: string | number | null;
    ledger_entry_id: string | null;
    provider_request_id: string | null;
    provider_request_id_bound: boolean;
    provider_request_id_claim_token: string | null;
    error_code: string | null;
  }
  const inspectPg = async (reservationId: string): Promise<OutboxRowR8 | null> => {
    const res = await adminDb.query(
      `SELECT status, outcome, reconcile_pending, actual_input_tokens, actual_output_tokens, actual_cost_microusd,
              ledger_entry_id, provider_request_id, provider_request_id_bound, provider_request_id_claim_token, error_code
         FROM ${schema}.model_egress_reconciliations
        WHERE reservation_id = $1`,
      [reservationId],
    );
    return (res.rows[0] as OutboxRowR8 | undefined) ?? null;
  };
  const makeFreshGw = () => {
    const db = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
    extraDbsR8.push(db);
    const client = new distModelEgress.AgentsBudgetLedgerClient({
      baseUrl: ledger.baseUrl,
      tenantId: TENANT_UUID,
      reconcileMaxRetries: 0,
    });
    return { db, client, gw: new distModelEgress.ModelEgressGateway({ db, ledger: client }) };
  };
  const openDispatched = async (key: string) => {
    const { gw, client } = makeFreshGw();
    const s = await gw.begin({
      route: 'compute_registry',
      owner: principal.owner,
      tenantId: TENANT_UUID,
      provider: 'mock',
      model: 'llm',
      idempotencyKey: key,
      estimate: { input_tokens: 12, max_output_tokens: 100 },
    });
    await s.markDispatching();
    await fetch(`${provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
    return { resId: ledger.reservations.at(-1)!.reservationId, gw, client };
  };
  const actual88 = { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 };

  // --- 17a. P1-1: Delayed ordinary omitted-ID refresh MUST NEVER clobber newer authorized trusted-X claim/settlement ---
  for (const label of ['refresh-finishes-while-settle-inflight', 'refresh-finishes-after-settle-committed'] as const) {
    const { resId } = await openDispatched(`r8-p1-1-${label}`);
    // Pre-warm both fresh gateways before starting the race so cold PG connections never skew ordering.
    const refreshEnv = makeFreshGw();
    const settleEnv = makeFreshGw();
    await refreshEnv.gw.getReconciliationHandle(resId, { owner: principal.owner, tenantId: TENANT_UUID });
    await settleEnv.gw.getReconciliationHandle(resId, { owner: principal.owner, tenantId: TENANT_UUID });

    let refreshRes: Awaited<ReturnType<typeof refreshEnv.gw.reconcileReservation>>;
    let settleRes: Awaited<ReturnType<typeof settleEnv.gw.reconcileReservation>>;

    if (label === 'refresh-finishes-while-settle-inflight') {
      ledger.setReconcileMode({ kind: 'delay_outcome_unknown', delayMs: 220, settleDelayMs: 650 });
      const wireBefore = ledger.reconcileWireLog.filter(w => w.reservationId === resId).length;
      const ordinaryRefreshP = refreshEnv.gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: false,
        outcome: 'outcome_unknown',
      });
      const waitStart = Date.now();
      while (ledger.reconcileWireLog.filter(w => w.reservationId === resId).length === wireBefore) {
        if (Date.now() - waitStart > 2_000) break;
        await delay(10);
      }
      const authorizedSettleP = settleEnv.gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'succeeded',
        actual: actual88,
        providerRequestId: 'trusted-X',
      });
      [refreshRes, settleRes] = await Promise.all([ordinaryRefreshP, authorizedSettleP]);
      ledger.setReconcileMode({ kind: 'ok' });
    } else {
      // Deterministic barrier: hold ordinary refresh on wire until authorized trusted-X settle commits to PG!
      const targetGate = ledger.gatedOutcomeUnknownCount() + 1;
      ledger.setReconcileMode({ kind: 'gate_outcome_unknown' });
      const ordinaryRefreshP = refreshEnv.gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: false,
        outcome: 'outcome_unknown',
      });
      await ledger.waitForGatedOutcomeUnknown(targetGate);
      settleRes = await settleEnv.gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'succeeded',
        actual: actual88,
        providerRequestId: 'trusted-X',
      });
      ledger.releaseGatedOutcomeUnknown();
      refreshRes = await ordinaryRefreshP;
      ledger.setReconcileMode({ kind: 'ok' });
    }

    assert.equal(settleRes.ledgerStatus, 'settled', `${label}: authorized trusted-X settle must succeed`);
    assert.ok(settleRes.ledgerEntryId);
    if (label === 'refresh-finishes-after-settle-committed') {
      assert.equal(refreshRes.ledgerStatus, 'settled', `${label}: delayed refresh after terminal must return rebuilt settled`);
      assert.equal(refreshRes.reconcilePending, false);
    }

    const pgRow = await inspectPg(resId);
    assert.equal(pgRow?.status, 'settled', `${label}: PG status must be settled`);
    assert.equal(pgRow?.reconcile_pending, false);
    assert.equal(pgRow?.provider_request_id, 'trusted-X', `${label}: delayed ordinary refresh MUST NOT clobber trusted-X`);
    assert.equal(pgRow?.provider_request_id_bound, true);
    assert.equal(pgRow?.provider_request_id_claim_token, null);
    assert.equal(Number(pgRow?.actual_cost_microusd), 88);
    assert.equal(pgRow?.ledger_entry_id, settleRes.ledgerEntryId);

    // 3. Exact trusted-X replay MUST return 200 replayed=true with identical ledger_entry_id!
    const replay = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'succeeded',
      actual: actual88,
      providerRequestId: 'trusted-X',
    });
    assert.equal(replay.ledgerStatus, 'settled');
    assert.equal(replay.reconciliation?.replayed, true);
    assert.equal(replay.ledgerEntryId, settleRes.ledgerEntryId);
  }

  // --- 17b. P1-2: 503 on GET /v1/budgets/ledger returns lookup_failed and MUST NOT clear tentative claim X ---
  {
    const { resId, client } = await openDispatched('r8-p1-2-503');
    // Commit X / 88 downstream with dropped receipt (leaving PG unbound: dispatched / null / bound=false).
    ledger.setReconcileMode({ kind: 'drop_after_commit' });
    await assert.rejects(
      client.reconcile(
        resId,
        { outcome: 'succeeded', actual: actual88, provider_request_id: 'X', error_code: null },
        { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
      ),
    );
    ledger.setReconcileMode({ kind: 'ok' });
    const origEntryId = ledger.getReservationState(resId)!.ledgerEntryId!;
    assert.ok(origEntryId);

    // Inject HTTP 503 on BOTH reservation and ledger readback; submit X / 89 -> explicit 409 + 503 lookup_failed!
    ledger.setReservationGetMode({ kind: 'http_error', status: 503 });
    ledger.setLedgerListMode({ kind: 'http_error', status: 503 });
    const actual89 = { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 89 };
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'succeeded',
        actual: actual89,
        providerRequestId: 'X',
      }),
      (err: { code?: string; details?: { reason?: string; ledgerStatus?: number } }) =>
        err.code === 'CONFLICT' && err.details?.reason === 'reconcile_conflict' && err.details?.ledgerStatus === 409,
    );

    // PG MUST preserve X + bound=true + claim_token != null (NEVER cleared to unbound on 503!).
    const pgAfter503 = await inspectPg(resId);
    assert.equal(pgAfter503?.status, 'dispatched');
    assert.equal(pgAfter503?.provider_request_id, 'X', '503 lookup_failed MUST preserve X in PG');
    assert.equal(pgAfter503?.provider_request_id_bound, true);
    assert.ok(pgAfter503?.provider_request_id_claim_token, '503 lookup_failed MUST preserve claim_token');
    assert.equal(pgAfter503?.reconcile_pending, true);

    // Explicit null MUST fail locally (0 wire forwards) and MUST NOT seal bound-absent!
    const wireBeforeNull = ledger.reconcileWireLog.filter(w => w.reservationId === resId).length;
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'succeeded',
        actual: actual88,
        providerRequestId: null,
      }),
      (err: { code?: string; details?: { reason?: string } }) =>
        err.code === 'CONFLICT' && err.details?.reason === 'reconcile_facts_immutable',
    );
    assert.equal(ledger.reconcileWireLog.filter(w => w.reservationId === resId).length, wireBeforeNull);

    // Omitted-ID 89 while 503 persists inherits X, gets 409, and STILL preserves X + claim_token!
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'succeeded',
        actual: actual89,
      }),
      (err: { code?: string; details?: { reason?: string } }) =>
        err.code === 'CONFLICT' && err.details?.reason === 'reconcile_conflict',
    );
    const pgStillPreserved = await inspectPg(resId);
    assert.equal(pgStillPreserved?.provider_request_id, 'X');
    assert.ok(pgStillPreserved?.provider_request_id_claim_token);

    // Restore GET /v1/budgets/ledger (while reservation GET returns 404) -> retry X/89 locates { status: 'found', entry } and heals PG to X/88/settled!
    ledger.setReservationGetMode({ kind: 'http_error', status: 404 });
    ledger.setLedgerListMode({ kind: 'enabled' });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'succeeded',
        actual: actual89,
        providerRequestId: 'X',
      }),
      (err: { code?: string; details?: { reason?: string } }) =>
        err.code === 'CONFLICT' && err.details?.reason === 'reconcile_conflict',
    );
    const pgHealed = await inspectPg(resId);
    assert.equal(pgHealed?.status, 'settled');
    assert.equal(pgHealed?.outcome, 'succeeded');
    assert.equal(pgHealed?.reconcile_pending, false);
    assert.equal(Number(pgHealed?.actual_input_tokens), 17);
    assert.equal(Number(pgHealed?.actual_output_tokens), 23);
    assert.equal(Number(pgHealed?.actual_cost_microusd), 88);
    assert.equal(pgHealed?.provider_request_id, 'X');
    assert.equal(pgHealed?.provider_request_id_bound, true);
    assert.equal(pgHealed?.provider_request_id_claim_token, null);
    assert.equal(pgHealed?.ledger_entry_id, origEntryId);

    // Exact X/88 replay returns 200 replayed=true with identical ledger_entry_id!
    const exactReplay = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'succeeded',
      actual: actual88,
      providerRequestId: 'X',
    });
    assert.equal(exactReplay.ledgerStatus, 'settled');
    assert.equal(exactReplay.reconciliation?.replayed, true);
    assert.equal(exactReplay.ledgerEntryId, origEntryId);
  }

  // --- 17c. P1-3: Authoritative readback preserves exact actual usage & terminal status for ALL outcomes ---
  ledger.setLedgerListMode({ kind: 'enabled' });
  const outcomeCases = [
    {
      label: 'billable-failed',
      dispatchFirst: true,
      outcome: 'failed' as const,
      actual: { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 },
      providerRequestId: 'fail-req-17',
      errorCode: 'provider_stream_aborted',
      expectedStatus: 'settled',
    },
    {
      label: 'billable-canceled',
      dispatchFirst: true,
      outcome: 'canceled' as const,
      actual: { input_tokens: 11, output_tokens: 19, actual_cost_microusd: 65 },
      providerRequestId: 'cancel-req-11',
      errorCode: 'caller_canceled',
      expectedStatus: 'settled',
    },
    {
      label: 'unbilled-failed_unbilled',
      dispatchFirst: true,
      outcome: 'failed_unbilled' as const,
      actual: { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
      providerRequestId: 'unbilled-req-400',
      errorCode: 'http_400',
      expectedStatus: 'released',
    },
    {
      label: 'unbilled-unsent',
      dispatchFirst: false,
      outcome: 'unsent' as const,
      actual: { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
      providerRequestId: null,
      errorCode: 'local_preflight_failed',
      expectedStatus: 'released',
    },
  ];
  for (const tc of outcomeCases) {
    const { gw, client } = makeFreshGw();
    const s = await gw.begin({
      route: 'compute_registry',
      owner: principal.owner,
      tenantId: TENANT_UUID,
      provider: 'mock',
      model: 'llm',
      idempotencyKey: `r8-p1-3-${tc.label}`,
      estimate: { input_tokens: 12, max_output_tokens: 100 },
    });
    if (tc.dispatchFirst) {
      await s.markDispatching();
      await fetch(`${provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
    }
    const resId = ledger.reservations.at(-1)!.reservationId;

    // Commit downstream directly with dropped receipt so PG stays non-terminal/unbound.
    ledger.setReconcileMode({ kind: 'drop_after_commit' });
    await assert.rejects(
      client.reconcile(
        resId,
        { outcome: tc.outcome, actual: tc.actual, provider_request_id: tc.providerRequestId, error_code: tc.errorCode },
        { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
      ),
    );
    ledger.setReconcileMode({ kind: 'ok' });
    const entryId = ledger.getReservationState(resId)!.ledgerEntryId!;

    // Trigger authoritative heal via conflicting wrong-X call (409) -> heals PG from GET /v1/budgets/ledger!
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'succeeded',
        actual: actual88,
        providerRequestId: 'wrong-X',
      }),
      (err: { code?: string; details?: { reason?: string } }) =>
        err.code === 'CONFLICT' && err.details?.reason === 'reconcile_conflict',
    );

    const healedPg = await inspectPg(resId);
    assert.equal(healedPg?.status, tc.expectedStatus, `${tc.label}: PG status mismatch`);
    assert.equal(healedPg?.outcome, tc.outcome, `${tc.label}: PG outcome mismatch`);
    assert.equal(healedPg?.reconcile_pending, false);
    assert.equal(Number(healedPg?.actual_input_tokens), tc.actual.input_tokens, `${tc.label}: input_tokens must be preserved`);
    assert.equal(Number(healedPg?.actual_output_tokens), tc.actual.output_tokens, `${tc.label}: output_tokens must be preserved`);
    assert.equal(Number(healedPg?.actual_cost_microusd), tc.actual.actual_cost_microusd, `${tc.label}: cost_microusd must be preserved`);
    assert.equal(healedPg?.provider_request_id, tc.providerRequestId);
    assert.equal(healedPg?.provider_request_id_bound, true);
    assert.equal(healedPg?.provider_request_id_claim_token, null);
    assert.equal(healedPg?.ledger_entry_id, entryId);
    assert.equal(healedPg?.error_code, tc.errorCode);

    // Replay on healed handle preserves exact outcome, aligned status, & actuals!
    const replay = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: false,
    });
    assert.equal(replay.ledgerStatus, tc.expectedStatus);
    assert.equal(replay.reconciliation?.status, tc.expectedStatus);
    assert.equal(replay.outcome, tc.outcome);
    assert.equal(replay.reconciliation?.replayed, true);
    assert.equal(replay.ledgerEntryId, entryId);
    assert.equal(replay.reconciliation?.actual_settled, tc.actual.actual_cost_microusd);
  }

  // Also prove delayed held_unknown hitting an already-settled billable `failed` (17/23/88) row rebuilds exact 17/23/88!
  {
    const { resId } = await openDispatched('r8-p1-3-failed-fallback');
    const gateTarget = ledger.gatedOutcomeUnknownCount() + 1;
    ledger.setReconcileMode({ kind: 'gate_outcome_unknown' });
    const delayedHoldP = makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: false,
      outcome: 'outcome_unknown',
    });
    await ledger.waitForGatedOutcomeUnknown(gateTarget);
    const failedSettled = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: actual88,
      providerRequestId: 'fail-fb-88',
      errorCode: 'provider_stream_aborted',
    });
    assert.equal(failedSettled.ledgerStatus, 'settled');
    assert.equal(failedSettled.outcome, 'failed');

    ledger.releaseGatedOutcomeUnknown();
    const delayedRes = await delayedHoldP;
    ledger.setReconcileMode({ kind: 'ok' });
    assert.equal(delayedRes.ledgerStatus, 'settled');
    assert.equal(delayedRes.outcome, 'failed');
    assert.equal(delayedRes.reconcilePending, false);
    assert.deepEqual(delayedRes.reconciliation?.held, { tokens: 0, cost_microusd: 0 });
    assert.equal(delayedRes.reconciliation?.settled?.input_tokens, 17);
    assert.equal(delayedRes.reconciliation?.settled?.output_tokens, 23);
    assert.equal(delayedRes.reconciliation?.settled?.total_tokens, 40);
    assert.equal(delayedRes.reconciliation?.settled?.actual_cost_microusd, 88);
    assert.equal(delayedRes.reconciliation?.actual_settled, 88);
  }

  // --- 17d. Dynamic multi-page offset pagination past 445 entries + truncation cap returns lookup_failed ---
  {
    const { resId, client } = await openDispatched('r8-p1-4-offset-445');
    const s = await client.reconcile(
      resId,
      { outcome: 'succeeded', actual: actual88, provider_request_id: 'pid-445', error_code: null },
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.ok(s.ledger_entry_id);

    // 444 prepended dummy entries + mock IGNORES reservation_id => entry sits at index >= 444 (page 3: offset=400)!
    ledger.ledgerListRequests.length = 0;
    ledger.setLedgerListMode({
      kind: 'enabled',
      ignoreReservationIdFilter: true,
      prependDummyEntries: 444,
    });
    const pageLookup = await makeFreshGw().client.findLedgerEntryByReservation(
      resId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(pageLookup.status, 'found');
    assert.equal(pageLookup.entry.reservation_id, resId);
    assert.equal(pageLookup.entry.ledger_entry_id, s.ledger_entry_id);
    assert.equal(pageLookup.entry.provider_request_id, 'pid-445');
    assert.equal(ledger.ledgerListRequests.length, 4, 'Must paginate across 3 populated pages + exhaustion probe (offset 0, 200, 400, >400)');
    assert.ok(!ledger.ledgerListRequests[0]!.includes('offset='));
    assert.ok(ledger.ledgerListRequests[1]!.includes('offset=200'));
    assert.ok(ledger.ledgerListRequests[2]!.includes('offset=400'));
    assert.ok(ledger.ledgerListRequests[3]!.includes('offset='));

    // Truncated pagination (> 25 pages = 5,000 entries without exhausting) MUST return lookup_failed (NOT not_found)
    // and MUST NOT clear a tentative claim!
    const { resId: truncId, client: truncClient } = await openDispatched('r8-p1-4-truncated');
    ledger.setReconcileMode({ kind: 'drop_after_commit' });
    await assert.rejects(
      truncClient.reconcile(
        truncId,
        { outcome: 'succeeded', actual: actual88, provider_request_id: 'trunc-X', error_code: null },
        { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
      ),
    );
    ledger.setReconcileMode({ kind: 'ok' });

    ledger.ledgerListRequests.length = 0;
    ledger.setReservationGetMode({ kind: 'http_error', status: 404 });
    ledger.setLedgerListMode({
      kind: 'enabled',
      ignoreReservationIdFilter: true,
      prependDummyEntries: 5_100,
    });
    const truncLookup = await makeFreshGw().client.findLedgerEntryByReservation(
      truncId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(truncLookup.status, 'lookup_failed');
    assert.equal(truncLookup.errorCode, 'ledger_lookup_truncated');
    assert.equal(ledger.ledgerListRequests.length, 25, 'Must stop cleanly at 25-page cap');

    // Verify 409 reconcile against truncated ledger preserves tentative claim rather than clearing it!
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: truncId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'succeeded',
        actual: { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 89 },
        providerRequestId: 'trunc-X',
      }),
      (err: { code?: string; details?: { reason?: string } }) =>
        err.code === 'CONFLICT' && err.details?.reason === 'reconcile_conflict',
    );
    const pgTrunc = await inspectPg(truncId);
    assert.equal(pgTrunc?.provider_request_id, 'trunc-X', 'Truncated lookup_failed MUST NOT clear tentative claim');
    assert.ok(pgTrunc?.provider_request_id_claim_token);
  }
});

test('18. Round-9 P1/P2 regressions (compiled dist/engine + PG17): reservation-first recovery (no clear on empty ledger/404/405/501/corrupt), fail-closed incomplete terminal facts, exact released.tokens (60/224), aligned released status, and 100-page + empty-cursor pagination', async t => {
  const distRoot = resolve('dist/engine');
  if (!existsSync(resolve(distRoot, 'packages/runtime/model-egress.js'))) {
    t.skip('dist/engine not built');
    return;
  }

  const distDatabase = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/database.js')).href);
  const { initializeDatabase } = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/schema.js')).href);
  const distUpgrade = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/upgrade.js')).href);
  const distModelEgress = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/model-egress.js')).href);

  const schema = `eigos_f2_r9_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const adminDb = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
  await initializeDatabase(adminDb);
  await distUpgrade.upgradePublicationStorage(adminDb, { mode: 'online' });
  const extraDbsR9: Array<{ close: () => Promise<void> }> = [];
  t.after(async () => {
    await Promise.all(extraDbsR9.map(db => db.close().catch(() => {})));
    await adminDb.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`).catch(() => {});
    await adminDb.close();
  });

  const ledger = await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);
  ledger.setMode({ kind: 'allow', budgetMicrousd: 1_000_000 });

  interface OutboxRowR9 {
    status: string;
    outcome: string | null;
    reconcile_pending: boolean;
    actual_input_tokens: string | number | null;
    actual_output_tokens: string | number | null;
    actual_cost_microusd: string | number | null;
    reserved_tokens: string | number | null;
    reserved_cost_microusd: string | number | null;
    ledger_entry_id: string | null;
    provider_request_id: string | null;
    provider_request_id_bound: boolean;
    provider_request_id_claim_token: string | null;
    error_code: string | null;
  }
  const inspectPg = async (reservationId: string): Promise<OutboxRowR9 | null> => {
    const res = await adminDb.query(
      `SELECT status, outcome, reconcile_pending, actual_input_tokens, actual_output_tokens, actual_cost_microusd,
              reserved_tokens, reserved_cost_microusd, ledger_entry_id, provider_request_id,
              provider_request_id_bound, provider_request_id_claim_token, error_code
         FROM ${schema}.model_egress_reconciliations
        WHERE reservation_id = $1`,
      [reservationId],
    );
    return (res.rows[0] as OutboxRowR9 | undefined) ?? null;
  };
  const makeFreshGw = () => {
    const db = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
    extraDbsR9.push(db);
    const client = new distModelEgress.AgentsBudgetLedgerClient({
      baseUrl: ledger.baseUrl,
      tenantId: TENANT_UUID,
      reconcileMaxRetries: 0,
    });
    return { db, client, gw: new distModelEgress.ModelEgressGateway({ db, ledger: client }) };
  };
  const openDispatched = async (
    key: string,
    estimate = { input_tokens: 12, max_output_tokens: 88, estimated_cost_microusd: 312 },
  ) => {
    const { gw, client } = makeFreshGw();
    const session = await gw.begin({
      route: 'compute_registry',
      owner: principal.owner,
      tenantId: TENANT_UUID,
      provider: 'mock',
      model: 'llm',
      idempotencyKey: key,
      estimate,
    });
    await session.markDispatching();
    await fetch(`${provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
    return { resId: ledger.reservations.at(-1)!.reservationId, session, gw, client };
  };
  const actual88 = { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 };

  // --- 18a. P1-1: unknown/X dropped -> 422 missing proof -> empty /ledger + held_unknown/X reservation ---
  {
    const { resId } = await openDispatched('r9-p1-1-held-unknown-x');

    // Step 1: outcome_unknown with 'X' commits on ledger (held_unknown, pid='X', bound=true) but response drops!
    ledger.setReconcileMode({ kind: 'drop_after_commit' });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'outcome_unknown',
        providerRequestId: 'X',
      }),
      (err: { code?: string }) => err.code === 'UNAVAILABLE',
    );
    const pgAfterDrop = await inspectPg(resId);
    assert.equal(pgAfterDrop?.provider_request_id, 'X');
    assert.equal(pgAfterDrop?.provider_request_id_bound, true);
    assert.ok(pgAfterDrop?.provider_request_id_claim_token);

    // Step 2: failed_unbilled with 'X' & missing proof -> 422; /ledger is empty (200 {entries:[]})
    // while GET /v1/budgets/reservations/{id} returns held_unknown / pid='X' / bound=true!
    ledger.setReconcileMode({ kind: 'reject_failed_unbilled_missing_proof' });
    ledger.setReservationGetMode({ kind: 'enabled' });
    ledger.setLedgerListMode({ kind: 'enabled' });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed_unbilled',
        providerRequestId: 'X',
      }),
      (err: { code?: string; details?: { ledgerStatus?: number } }) =>
        err.code === 'UNAVAILABLE' && err.details?.ledgerStatus === 422,
    );
    ledger.setReconcileMode({ kind: 'ok' });

    // PG MUST KEEP 'X' (synced to server's confirmed held_unknown/X/bound=true, claim_token=null)!
    const pgAfter422 = await inspectPg(resId);
    assert.equal(pgAfter422?.status, 'held_unknown');
    assert.equal(pgAfter422?.provider_request_id, 'X', 'Empty /ledger + held_unknown/X MUST NOT clear X');
    assert.equal(pgAfter422?.provider_request_id_bound, true);
    assert.equal(pgAfter422?.provider_request_id_claim_token, null);
    assert.equal(pgAfter422?.reconcile_pending, true);

    // Explicit null MUST be rejected locally (0 wire calls) and cannot seal null!
    const wireBeforeNull = ledger.reconcileWireLog.filter(w => w.reservationId === resId).length;
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'succeeded',
        actual: actual88,
        providerRequestId: null,
      }),
      (err: { code?: string; details?: { reason?: string } }) =>
        err.code === 'CONFLICT' && err.details?.reason === 'reconcile_facts_immutable',
    );
    assert.equal(ledger.reconcileWireLog.filter(w => w.reservationId === resId).length, wireBeforeNull);

    // Omitted-ID settlement inherits 'X' (NEVER seals null!) and succeeds with 200; exact 'X' replay also 200!
    const settledViaOmit = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'succeeded',
      actual: actual88,
    });
    assert.equal(settledViaOmit.ledgerStatus, 'settled');
    assert.equal(ledger.reconcileWireLog.filter(w => w.reservationId === resId).at(-1)?.provider_request_id, 'X');

    const exactReplay = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'succeeded',
      actual: actual88,
      providerRequestId: 'X',
    });
    assert.equal(exactReplay.ledgerStatus, 'settled');
    assert.equal(exactReplay.reconciliation?.replayed, true);
    assert.equal(exactReplay.ledgerEntryId, settledViaOmit.ledgerEntryId);
    assert.equal((await inspectPg(resId))?.provider_request_id, 'X');
  }

  // 18a-ii: 404, 405, 501 on reservation & ledger readback, corrupt ledger target row, and corrupt terminal reservation
  // ALL MUST return lookup_failed and NEVER clear tentative 'X'!
  for (const status of [404, 405, 501] as const) {
    const { resId, client } = await openDispatched(`r9-p1-1-http-${status}`);
    ledger.setReconcileMode({ kind: 'drop_after_commit' });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'outcome_unknown',
        providerRequestId: 'X',
      }),
      (err: { code?: string }) => err.code === 'UNAVAILABLE',
    );
    ledger.setReservationGetMode({ kind: 'http_error', status });
    ledger.setLedgerListMode({ kind: 'http_error', status });

    const directResLookup = await client.getReservationById(TENANT_UUID, resId);
    assert.equal(directResLookup.status, 'lookup_failed', `getReservationById HTTP ${status} must return lookup_failed`);
    assert.equal(directResLookup.statusCode, status);
    const directLedgerLookup = await client.findLedgerEntryByReservation(
      resId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(directLedgerLookup.status, 'lookup_failed', `findLedgerEntryByReservation HTTP ${status} must return lookup_failed`);
    assert.equal(directLedgerLookup.statusCode, status);

    // Even if /ledger returns empty 200 while reservation GET returns 404/405/501, 422 MUST NOT clear 'X'!
    ledger.setLedgerListMode({ kind: 'enabled' });
    ledger.setReconcileMode({ kind: 'reject_failed_unbilled_missing_proof' });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed_unbilled',
        providerRequestId: 'X',
      }),
      (err: { code?: string; details?: { ledgerStatus?: number } }) =>
        err.code === 'UNAVAILABLE' && err.details?.ledgerStatus === 422,
    );
    const pgStillHeld = await inspectPg(resId);
    assert.equal(pgStillHeld?.provider_request_id, 'X', `HTTP ${status} reservation lookup + empty /ledger MUST retain X`);
    assert.equal(pgStillHeld?.provider_request_id_bound, true);
    assert.ok(pgStillHeld?.provider_request_id_claim_token);
    assert.equal(pgStillHeld?.reconcile_pending, true);
    ledger.setReconcileMode({ kind: 'ok' });
  }

  // Corrupt target row in GET /v1/budgets/ledger AND corrupt terminal reservation in GET /v1/budgets/reservations/{id}
  {
    const { resId, client } = await openDispatched('r9-p1-1-corrupt-row');
    ledger.setReconcileMode({ kind: 'drop_after_commit' });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'outcome_unknown',
        providerRequestId: 'X',
      }),
    );

    // Corrupt target row in /ledger (missing `settled`) + 404 reservation GET -> lookup_failed, keeps X!
    ledger.setReservationGetMode({ kind: 'http_error', status: 404 });
    ledger.setLedgerListMode({ kind: 'enabled', corruptTargetReservationId: resId });
    const corruptLedgerLookup = await client.findLedgerEntryByReservation(
      resId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(corruptLedgerLookup.status, 'lookup_failed');
    assert.equal(corruptLedgerLookup.errorCode, 'ledger_lookup_corrupt_entry');

    ledger.setReconcileMode({ kind: 'reject_failed_unbilled_missing_proof' });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed_unbilled',
        providerRequestId: 'X',
      }),
    );
    const pgAfterCorruptLedger = await inspectPg(resId);
    assert.equal(pgAfterCorruptLedger?.provider_request_id, 'X');
    assert.equal(pgAfterCorruptLedger?.reconcile_pending, true);
    assert.equal(pgAfterCorruptLedger?.status, 'dispatched');

    // Also test corrupt terminal reservation readback (nested actual_settled & flat actual_* both omitted) -> lookup_failed!
    const { resId: corruptTermId, client: ctClient } = await openDispatched('r9-p1-1-corrupt-terminal-res');
    ledger.setReconcileMode({ kind: 'drop_after_commit' });
    await assert.rejects(
      ctClient.reconcile(
        corruptTermId,
        { outcome: 'failed', actual: actual88, provider_request_id: 'X', error_code: 'err' },
        { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
      ),
    );
    ledger.setReconcileMode({ kind: 'ok' });
    ledger.setReservationGetMode({ kind: 'enabled', corruptTerminal: true });
    ledger.setLedgerListMode({ kind: 'disabled' });
    const corruptResLookup = await ctClient.getReservationById(TENANT_UUID, corruptTermId);
    assert.equal(corruptResLookup.status, 'lookup_failed');
    assert.equal(corruptResLookup.errorCode, 'reservation_lookup_incomplete_terminal_facts');

    // Nested live MDN-Agents `actual_settled` shape (`BudgetReservationView`) heals cleanly!
    ledger.setReservationGetMode({ kind: 'enabled', useNestedActualSettled: true });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: corruptTermId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'succeeded',
        actual: actual88,
        providerRequestId: 'wrong-nested',
      }),
      (err: { code?: string; details?: { reason?: string } }) =>
        err.code === 'CONFLICT' && err.details?.reason === 'reconcile_conflict',
    );
    const healedNested = await inspectPg(corruptTermId);
    assert.equal(healedNested?.status, 'settled');
    assert.equal(healedNested?.outcome, 'failed');
    assert.equal(healedNested?.reconcile_pending, false);
    assert.equal(Number(healedNested?.actual_input_tokens), 17);
    assert.equal(Number(healedNested?.actual_output_tokens), 23);
    assert.equal(Number(healedNested?.actual_cost_microusd), 88);
    assert.equal(healedNested?.provider_request_id, 'X');
    ledger.setReservationGetMode({ kind: 'enabled' });
  }

  // --- 18b. P1-2: Incomplete `failed` response missing `settled` fails closed (pending=true), then valid 17/23/88 recovers ---
  {
    const { resId } = await openDispatched('r9-p1-2-incomplete-failed');
    ledger.setReconcileMode({ kind: 'omit_settled_once', remaining: 1 });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed',
        actual: actual88,
        providerRequestId: 'fail-p1-2',
        errorCode: 'provider_stream_aborted',
      }),
      (err: { code?: string; details?: { reason?: string } }) =>
        err.code === 'UNAVAILABLE' && err.details?.reason === 'ledger_malformed_response',
    );
    ledger.setReconcileMode({ kind: 'ok' });

    const pgAfterIncomplete = await inspectPg(resId);
    assert.equal(pgAfterIncomplete?.status, 'dispatched', 'Incomplete terminal facts MUST NOT seal PG');
    assert.equal(pgAfterIncomplete?.reconcile_pending, true, 'Incomplete terminal facts MUST keep reconcile_pending=true');
    assert.equal(pgAfterIncomplete?.outcome, null);
    assert.equal(pgAfterIncomplete?.actual_input_tokens, null);
    assert.equal(pgAfterIncomplete?.actual_output_tokens, null);
    assert.equal(pgAfterIncomplete?.actual_cost_microusd, null);
    assert.equal(pgAfterIncomplete?.ledger_entry_id, null);

    // Subsequent valid `failed` 17/23/88 succeeds cleanly and seals authoritative facts!
    const recovered = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: actual88,
      providerRequestId: 'fail-p1-2',
      errorCode: 'provider_stream_aborted',
    });
    assert.equal(recovered.ledgerStatus, 'settled');
    assert.equal(recovered.reconciliation?.status, 'settled');
    assert.equal(recovered.outcome, 'failed');
    assert.equal(recovered.reconcilePending, false);
    assert.deepEqual(recovered.reconciliation?.released, { tokens: 60, cost_microusd: 224 });

    const pgRecovered = await inspectPg(resId);
    assert.equal(pgRecovered?.status, 'settled');
    assert.equal(pgRecovered?.outcome, 'failed');
    assert.equal(pgRecovered?.reconcile_pending, false);
    assert.equal(Number(pgRecovered?.actual_input_tokens), 17);
    assert.equal(Number(pgRecovered?.actual_output_tokens), 23);
    assert.equal(Number(pgRecovered?.actual_cost_microusd), 88);
    assert.equal(pgRecovered?.provider_request_id, 'fail-p1-2');
    assert.equal(pgRecovered?.ledger_entry_id, recovered.ledgerEntryId);
  }

  // --- 18c. P2: Exact released.tokens (60/224 on 100/312 vs 40/88) AND aligned `status='released'` for failed_unbilled & unsent ---
  {
    // 18c-i: Delayed `held 100/312` vs `failed 40/88` -> exact `released = { tokens: 60, cost_microusd: 224 }`!
    const { resId } = await openDispatched('r9-p2-released-60-224', {
      input_tokens: 12,
      max_output_tokens: 88,
      estimated_cost_microusd: 312,
    });
    const seededPg = await inspectPg(resId);
    assert.equal(Number(seededPg?.reserved_tokens), 100);
    assert.equal(Number(seededPg?.reserved_cost_microusd), 312);

    const gateTarget1 = ledger.gatedOutcomeUnknownCount() + 1;
    ledger.setReconcileMode({ kind: 'gate_outcome_unknown' });
    const delayedHoldP = makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: false,
      outcome: 'outcome_unknown',
    });
    await ledger.waitForGatedOutcomeUnknown(gateTarget1);

    const failedSettled = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: actual88,
      providerRequestId: 'fail-60-224',
      errorCode: 'provider_abort',
    });
    ledger.releaseGatedOutcomeUnknown();
    const delayedRes = await delayedHoldP;
    ledger.setReconcileMode({ kind: 'ok' });

    assert.equal(failedSettled.ledgerStatus, 'settled');
    assert.equal(failedSettled.reconciliation?.status, 'settled');
    assert.deepEqual(failedSettled.reconciliation?.released, { tokens: 60, cost_microusd: 224 });

    assert.equal(delayedRes.ledgerStatus, 'settled');
    assert.equal(delayedRes.reconciliation?.status, 'settled');
    assert.equal(delayedRes.outcome, 'failed');
    assert.equal(delayedRes.reconcilePending, false);
    assert.deepEqual(delayedRes.reconciliation?.held, { tokens: 0, cost_microusd: 0 });
    assert.equal(delayedRes.reconciliation?.settled?.input_tokens, 17);
    assert.equal(delayedRes.reconciliation?.settled?.output_tokens, 23);
    assert.equal(delayedRes.reconciliation?.settled?.total_tokens, 40);
    assert.equal(delayedRes.reconciliation?.settled?.actual_cost_microusd, 88);
    assert.deepEqual(delayedRes.reconciliation?.released, { tokens: 60, cost_microusd: 224 });

    // 18c-ii: `failed_unbilled` aligns to `status = 'released'` across first call, delayed reconstruction, replay, and PG readback
    // even when downstream Agents ledger returns raw `status: 'settled'`!
    const { resId: unbilledId } = await openDispatched('r9-p2-failed-unbilled-aligned');
    const gateTarget2 = ledger.gatedOutcomeUnknownCount() + 1;
    ledger.setReconcileMode({ kind: 'gate_outcome_unknown', failedUnbilledStatus: 'settled' });
    const unbilledDelayedP = makeFreshGw().gw.reconcileReservation({
      reservationId: unbilledId,
      owner: principal.owner,
      authorizedOverride: false,
      outcome: 'outcome_unknown',
    });
    await ledger.waitForGatedOutcomeUnknown(gateTarget2);

    const unbilledFirst = await makeFreshGw().gw.reconcileReservation({
      reservationId: unbilledId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed_unbilled',
      providerRequestId: 'unbilled-aligned-1',
      errorCode: 'http_400',
    });
    ledger.releaseGatedOutcomeUnknown();
    const unbilledDelayed = await unbilledDelayedP;
    ledger.setReconcileMode({ kind: 'ok' });

    const unbilledPg = await inspectPg(unbilledId);
    const unbilledReplay = await makeFreshGw().gw.reconcileReservation({
      reservationId: unbilledId,
      owner: principal.owner,
      authorizedOverride: false,
    });

    assert.equal(unbilledFirst.ledgerStatus, 'released');
    assert.equal(unbilledFirst.reconciliation?.status, 'released');
    assert.equal(unbilledFirst.outcome, 'failed_unbilled');
    assert.deepEqual(unbilledFirst.reconciliation?.released, { tokens: 100, cost_microusd: 312 });
    assert.equal(unbilledDelayed.ledgerStatus, 'released');
    assert.equal(unbilledDelayed.reconciliation?.status, 'released');
    assert.equal(unbilledDelayed.outcome, 'failed_unbilled');
    assert.deepEqual(unbilledDelayed.reconciliation?.released, { tokens: 100, cost_microusd: 312 });
    assert.equal(unbilledDelayed.ledgerEntryId, unbilledFirst.ledgerEntryId);
    assert.equal(unbilledPg?.status, 'released');
    assert.equal(unbilledPg?.outcome, 'failed_unbilled');
    assert.equal(unbilledPg?.reconcile_pending, false);
    assert.equal(unbilledReplay.ledgerStatus, 'released');
    assert.equal(unbilledReplay.reconciliation?.status, 'released');
    assert.equal(unbilledReplay.reconciliation?.replayed, true);
    assert.equal(unbilledReplay.ledgerEntryId, unbilledFirst.ledgerEntryId);

    // 18c-iii: `unsent` aligns to `status = 'released'` across initial settleLedger, PG readback, and replay!
    const { gw: unsentGw } = makeFreshGw();
    const unsentSession = await unsentGw.begin({
      route: 'compute_registry',
      owner: principal.owner,
      tenantId: TENANT_UUID,
      provider: 'mock',
      model: 'llm',
      idempotencyKey: 'r9-p2-unsent-aligned',
      estimate: { input_tokens: 12, max_output_tokens: 88, estimated_cost_microusd: 312 },
    });
    const unsentResId = unsentSession.reservation!.reservation_id;
    const unsentInitial = await unsentSession.fail(new Error('preflight'), { requestSent: false, errorCode: 'preflight_fail' });
    await unsentSession.release();
    const unsentPg = await inspectPg(unsentResId);
    const unsentReplay = await makeFreshGw().gw.reconcileReservation({
      reservationId: unsentResId,
      owner: principal.owner,
      authorizedOverride: false,
    });

    assert.equal(unsentInitial.outcome, 'unsent');
    assert.equal(unsentInitial.ledgerStatus, 'released');
    assert.equal(unsentInitial.reconciliation?.status, 'released');
    assert.equal(unsentPg?.status, 'released');
    assert.equal(unsentPg?.outcome, 'unsent');
    assert.equal(unsentPg?.reconcile_pending, false);
    assert.equal(unsentReplay.outcome, 'unsent');
    assert.equal(unsentReplay.ledgerStatus, 'released');
    assert.equal(unsentReplay.reconciliation?.status, 'released');
    assert.equal(unsentReplay.reconciliation?.replayed, true);
    assert.equal(unsentReplay.ledgerEntryId, unsentInitial.ledgerEntryId);
  }

  // --- 18d. Dynamic 5-page offset pagination (0 -> 100 -> 200 -> 300 -> 400 across 450 entries) + empty-page-with-next_cursor ---
  {
    const { resId, client } = await openDispatched('r9-p1-pagination-450');
    const settled = await client.reconcile(
      resId,
      { outcome: 'succeeded', actual: actual88, provider_request_id: 'pid-450', error_code: null },
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.ok(settled.ledger_entry_id);

    // Server caps page size to 100 and ignores reservation_id filter -> 449 dummies + target at index >= 449!
    ledger.ledgerListRequests.length = 0;
    ledger.setLedgerListMode({
      kind: 'enabled',
      ignoreReservationIdFilter: true,
      prependDummyEntries: 449,
      maxPageSize: 100,
    });
    const fivePageLookup = await makeFreshGw().client.findLedgerEntryByReservation(
      resId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(fivePageLookup.status, 'found');
    assert.equal(fivePageLookup.entry.reservation_id, resId);
    assert.equal(fivePageLookup.entry.ledger_entry_id, settled.ledger_entry_id);
    assert.equal(fivePageLookup.entry.provider_request_id, 'pid-450');
    assert.ok(ledger.ledgerListRequests.length >= 5, `Expected >=5 pages across 450+ entries at 100/page, got ${ledger.ledgerListRequests.length}`);
    assert.ok(!ledger.ledgerListRequests[0]!.includes('offset='));
    assert.ok(ledger.ledgerListRequests[1]!.includes('offset=100'));
    assert.ok(ledger.ledgerListRequests[2]!.includes('offset=200'));
    assert.ok(ledger.ledgerListRequests[3]!.includes('offset=300'));
    assert.ok(ledger.ledgerListRequests[4]!.includes('offset=400'));

    // Empty page 0 (`entries: [], next_cursor: 'offset:0'`) MUST continue to page 1 -> page 2 and find the entry!
    ledger.ledgerListRequests.length = 0;
    ledger.setLedgerListMode({
      kind: 'enabled',
      ignoreReservationIdFilter: true,
      prependDummyEntries: 150,
      maxPageSize: 100,
      useCursor: true,
      emptyFirstPageNextCursor: 'offset:0',
    });
    const emptyCursorLookup = await makeFreshGw().client.findLedgerEntryByReservation(
      resId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(emptyCursorLookup.status, 'found', 'Empty page with non-null next_cursor MUST NOT terminate early as not_found');
    assert.equal(emptyCursorLookup.entry.reservation_id, resId);
    assert.equal(emptyCursorLookup.entry.ledger_entry_id, settled.ledger_entry_id);
    assert.ok(ledger.ledgerListRequests.length >= 3, `Expected empty page + 2 cursor pages, got ${ledger.ledgerListRequests.length}`);
    assert.ok(ledger.ledgerListRequests[1]!.includes('cursor=offset%3A0'));
    assert.ok(ledger.ledgerListRequests[2]!.includes('cursor=offset%3A100'));

    // Exhausted cursor pagination (empty page 0 -> cursor pages -> end of stream) for an absent ID MUST return not_found cleanly!
    ledger.ledgerListRequests.length = 0;
    const absentCursorLookup = await makeFreshGw().client.findLedgerEntryByReservation(
      `res_absent_cursor_${randomUUID()}`,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(absentCursorLookup.status, 'not_found', 'Exhausted cursor stream with no match must return not_found');
    assert.ok(ledger.ledgerListRequests.length >= 3, `Expected empty page + exhausted cursor pages, got ${ledger.ledgerListRequests.length}`);

    // Repeated cursor on empty pages MUST return lookup_failed (never infinite loop or not_found)!
    ledger.ledgerListRequests.length = 0;
    ledger.setLedgerListMode({
      kind: 'enabled',
      repeatEmptyCursor: 'stuck-empty-cursor',
    });
    const stuckCursorLookup = await makeFreshGw().client.findLedgerEntryByReservation(
      resId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(stuckCursorLookup.status, 'lookup_failed');
    assert.equal(stuckCursorLookup.errorCode, 'ledger_lookup_truncated');
    assert.equal(ledger.ledgerListRequests.length, 2);
  }
});

test('19. Round-10 P1/P2 regressions (compiled dist/engine + PG17): omitted provider_request_id fail-closed, contradictory non-terminal snapshot rejection, mismatched reconcile reservation_id isolation, failed/canceled 0/0/0 rejection, and whitespace-only next_cursor lookup_failed', async t => {
  const distRoot = resolve('dist/engine');
  if (!existsSync(resolve(distRoot, 'packages/runtime/model-egress.js'))) {
    t.skip('dist/engine not built');
    return;
  }

  const distDatabase = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/database.js')).href);
  const { initializeDatabase } = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/schema.js')).href);
  const distUpgrade = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/upgrade.js')).href);
  const distModelEgress = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/model-egress.js')).href);

  const schema = `eigos_f2_r10_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const adminDb = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
  await initializeDatabase(adminDb);
  await distUpgrade.upgradePublicationStorage(adminDb, { mode: 'online' });
  const extraDbsR10: Array<{ close: () => Promise<void> }> = [];
  t.after(async () => {
    await Promise.all(extraDbsR10.map(db => db.close().catch(() => {})));
    await adminDb.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`).catch(() => {});
    await adminDb.close();
  });

  const ledger = await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);
  ledger.setMode({ kind: 'allow', budgetMicrousd: 1_000_000 });

  interface OutboxRowR10 {
    status: string;
    outcome: string | null;
    reconcile_pending: boolean;
    actual_input_tokens: string | number | null;
    actual_output_tokens: string | number | null;
    actual_cost_microusd: string | number | null;
    ledger_entry_id: string | null;
    provider_request_id: string | null;
    provider_request_id_bound: boolean;
    provider_request_id_claim_token: string | null;
    error_code: string | null;
  }
  const inspectPg = async (reservationId: string): Promise<OutboxRowR10 | null> => {
    const res = await adminDb.query(
      `SELECT status, outcome, reconcile_pending, actual_input_tokens, actual_output_tokens, actual_cost_microusd,
              ledger_entry_id, provider_request_id, provider_request_id_bound, provider_request_id_claim_token, error_code
         FROM ${schema}.model_egress_reconciliations
        WHERE reservation_id = $1`,
      [reservationId],
    );
    return (res.rows[0] as OutboxRowR10 | undefined) ?? null;
  };
  const makeFreshGw = () => {
    const db = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
    extraDbsR10.push(db);
    const client = new distModelEgress.AgentsBudgetLedgerClient({
      baseUrl: ledger.baseUrl,
      tenantId: TENANT_UUID,
      reconcileMaxRetries: 0,
    });
    return { db, client, gw: new distModelEgress.ModelEgressGateway({ db, ledger: client }) };
  };
  const openDispatched = async (key: string) => {
    const { gw, client } = makeFreshGw();
    const session = await gw.begin({
      route: 'compute_registry',
      owner: principal.owner,
      tenantId: TENANT_UUID,
      provider: 'mock',
      model: 'llm',
      idempotencyKey: key,
      estimate: { input_tokens: 12, max_output_tokens: 88, estimated_cost_microusd: 312 },
    });
    await session.markDispatching();
    await fetch(`${provider.baseUrl}/compute/infer`, { method: 'POST', body: '{}' });
    return { resId: ledger.reservations.at(-1)!.reservationId, gw, client };
  };
  const actual88 = { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 };

  // --- 19a. P1-1: Omitted `provider_request_id` property on ledger entry MUST return lookup_failed & preserve X/pending (NEVER coerce to null / bound-absent!) ---
  {
    const { resId, client } = await openDispatched('r10-p1-1-omitted-pid');
    // Commit failed/X (17/23/88) on ledger with dropped response -> PG tentatively binds 'X' with claim_token + pending=true.
    ledger.setReconcileMode({ kind: 'drop_after_commit' });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed',
        actual: actual88,
        providerRequestId: 'X',
        errorCode: 'provider_stream_aborted',
      }),
      (err: { code?: string }) => err.code === 'UNAVAILABLE',
    );
    ledger.setReconcileMode({ kind: 'ok' });
    const expectedEntryId = ledger.getReservationState(resId)!.ledgerEntryId!;
    assert.ok(expectedEntryId);

    // Reservation GET returns 404; ledger entry omits the `provider_request_id` property completely!
    ledger.setReservationGetMode({ kind: 'http_error', status: 404 });
    ledger.setLedgerListMode({ kind: 'enabled', omitProviderRequestIdForReservationId: resId });

    const directLookup = await client.findLedgerEntryByReservation(
      resId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(directLookup.status, 'lookup_failed', 'Ledger entry omitting provider_request_id must return lookup_failed');
    assert.equal(directLookup.errorCode, 'ledger_lookup_corrupt_entry');

    // Conflicting 409 triggers recovery: MUST NOT heal to bound-absent (null); MUST preserve X, claim_token, pending=true!
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'succeeded',
        actual: { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 89 },
        providerRequestId: 'X',
      }),
      (err: { code?: string; details?: { reason?: string } }) =>
        err.code === 'CONFLICT' && err.details?.reason === 'reconcile_conflict',
    );

    const pgPreserved = await inspectPg(resId);
    assert.equal(pgPreserved?.status, 'dispatched', 'Omitted provider_request_id MUST NOT seal PG');
    assert.equal(pgPreserved?.reconcile_pending, true);
    assert.equal(pgPreserved?.provider_request_id, 'X', 'Omitted provider_request_id MUST NOT coerce PG to bound-absent null');
    assert.equal(pgPreserved?.provider_request_id_bound, true);
    assert.ok(pgPreserved?.provider_request_id_claim_token);

    // Restore valid ledger/reservation -> valid failed/X replay succeeds and heals PG cleanly!
    ledger.setReservationGetMode({ kind: 'enabled' });
    ledger.setLedgerListMode({ kind: 'enabled' });
    const replayed = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: actual88,
      providerRequestId: 'X',
      errorCode: 'provider_stream_aborted',
    });
    assert.equal(replayed.ledgerStatus, 'settled');
    assert.equal(replayed.outcome, 'failed');
    assert.equal(replayed.reconciliation?.replayed, true);
    assert.equal(replayed.ledgerEntryId, expectedEntryId);
    const pgFinal = await inspectPg(resId);
    assert.equal(pgFinal?.status, 'settled');
    assert.equal(pgFinal?.provider_request_id, 'X');
    assert.equal(pgFinal?.provider_request_id_bound, true);
    assert.equal(pgFinal?.provider_request_id_claim_token, null);
    assert.equal(pgFinal?.reconcile_pending, false);
  }

  // --- 19b. P1-2: Contradictory non-terminal reservation snapshots (e.g. held_unknown + bound=false + pid=null carrying ledger_entry_id / settled_outcome / settled_at / actual_*) MUST return lookup_failed & NEVER CAS-clear X ---
  {
    const { resId, client } = await openDispatched('r10-p1-2-contradictory-snap');
    ledger.setReconcileMode({ kind: 'drop_after_commit' });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'outcome_unknown',
        providerRequestId: 'X',
      }),
      (err: { code?: string }) => err.code === 'UNAVAILABLE',
    );
    ledger.setReconcileMode({ kind: 'ok' });

    const contradictorySnapshots: Array<{ label: string; payload: Record<string, unknown> }> = [
      {
        label: 'held_unknown-with-ledger_entry_id-and-settled_outcome',
        payload: {
          reservation_id: resId,
          tenant_id: TENANT_UUID,
          status: 'held_unknown',
          provider_request_id_bound: false,
          provider_request_id: null,
          ledger_entry_id: 'le_contradictory_1',
          settled_outcome: 'failed',
        },
      },
      {
        label: 'held_unknown-with-settled_at-and-actuals',
        payload: {
          reservation_id: resId,
          tenant_id: TENANT_UUID,
          status: 'held_unknown',
          provider_request_id_bound: false,
          provider_request_id: null,
          ledger_entry_id: null,
          settled_outcome: null,
          settled_at: new Date().toISOString(),
          actual_input_tokens: 17,
          actual_output_tokens: 23,
          actual_cost_microusd: 88,
        },
      },
      {
        label: 'dispatched-with-settled_outcome',
        payload: {
          reservation_id: resId,
          tenant_id: TENANT_UUID,
          status: 'dispatched',
          provider_request_id_bound: false,
          provider_request_id: null,
          ledger_entry_id: null,
          settled_outcome: 'outcome_unknown',
        },
      },
      {
        label: 'unbound-with-non-null-pid',
        payload: {
          reservation_id: resId,
          tenant_id: TENANT_UUID,
          status: 'held_unknown',
          provider_request_id_bound: false,
          provider_request_id: 'X',
          ledger_entry_id: null,
          settled_outcome: null,
        },
      },
    ];

    ledger.setLedgerListMode({ kind: 'enabled' });
    for (const tc of contradictorySnapshots) {
      ledger.setReservationGetMode({ kind: 'enabled', overrideResponse: tc.payload });
      const resLookup = await client.getReservationById(TENANT_UUID, resId);
      assert.equal(resLookup.status, 'lookup_failed', `${tc.label}: must return lookup_failed`);
      assert.equal(resLookup.errorCode, 'reservation_lookup_corrupt_record', `${tc.label}: errorCode mismatch`);
    }

    // Trigger 422 recovery while reservation GET serves contradictory held_unknown false/null + ledger_entry_id/settled_outcome -> MUST NOT CAS-clear X!
    ledger.setReservationGetMode({ kind: 'enabled', overrideResponse: contradictorySnapshots[0]!.payload });
    ledger.setReconcileMode({ kind: 'reject_failed_unbilled_missing_proof' });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed_unbilled',
        providerRequestId: 'X',
      }),
      (err: { code?: string; details?: { ledgerStatus?: number } }) =>
        err.code === 'UNAVAILABLE' && err.details?.ledgerStatus === 422,
    );
    ledger.setReconcileMode({ kind: 'ok' });
    ledger.setReservationGetMode({ kind: 'enabled' });

    const pgAfterContradiction = await inspectPg(resId);
    assert.equal(pgAfterContradiction?.status, 'dispatched');
    assert.equal(pgAfterContradiction?.provider_request_id, 'X', 'Contradictory snapshot MUST NOT CAS-clear X');
    assert.equal(pgAfterContradiction?.provider_request_id_bound, true);
    assert.ok(pgAfterContradiction?.provider_request_id_claim_token);
    assert.equal(pgAfterContradiction?.reconcile_pending, true);
  }

  // --- 19c. P1-3: POST /reservations/{A}/reconcile returning reservation_id=B MUST fail closed leaving BOTH A and B uncorrupted ---
  {
    const { resId: resA } = await openDispatched('r10-p1-3-res-a');
    const { resId: resB } = await openDispatched('r10-p1-3-res-b');

    ledger.setReconcileMode({ kind: 'return_mismatched_reservation_id', wrongReservationId: resB, remaining: 1 });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resA,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'succeeded',
        actual: actual88,
        providerRequestId: 'pid-a',
      }),
      (err: { code?: string; details?: { reason?: string } }) =>
        err.code === 'UNAVAILABLE' && err.details?.reason === 'ledger_malformed_response',
    );
    ledger.setReconcileMode({ kind: 'ok' });

    // BOTH A and B MUST remain non-terminal / pending / uncorrupted in PG!
    const pgA = await inspectPg(resA);
    const pgB = await inspectPg(resB);
    assert.equal(pgA?.status, 'dispatched', 'Reservation A must not be settled on mismatched receipt');
    assert.equal(pgA?.reconcile_pending, true);
    assert.equal(pgA?.outcome, null);
    assert.equal(pgA?.ledger_entry_id, null);
    assert.equal(pgB?.status, 'dispatched', 'Reservation B must NEVER be corrupted by A receiving B receipt');
    assert.equal(pgB?.reconcile_pending, true);
    assert.equal(pgB?.outcome, null);
    assert.equal(pgB?.actual_cost_microusd, null);
    assert.equal(pgB?.ledger_entry_id, null);
    assert.equal(pgB?.provider_request_id, null);
    assert.equal(pgB?.provider_request_id_bound, false);

    // Both A and B can subsequently settle cleanly and independently!
    const settleA = await makeFreshGw().gw.reconcileReservation({
      reservationId: resA,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'succeeded',
      actual: actual88,
      providerRequestId: 'pid-a',
    });
    const settleB = await makeFreshGw().gw.reconcileReservation({
      reservationId: resB,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'succeeded',
      actual: { input_tokens: 11, output_tokens: 19, actual_cost_microusd: 65 },
      providerRequestId: 'pid-b',
    });
    assert.equal(settleA.reservationId, resA);
    assert.equal(settleB.reservationId, resB);
    assert.equal(settleA.ledgerStatus, 'settled');
    assert.equal(settleB.ledgerStatus, 'settled');
    assert.equal(Number((await inspectPg(resA))?.actual_cost_microusd), 88);
    assert.equal(Number((await inspectPg(resB))?.actual_cost_microusd), 65);
  }

  // --- 19d. P1-4: `failed` / `canceled` with 0/0/0 actuals MUST fail closed (leaving pending=true) so valid 17/23/88 recovers ---
  {
    const { resId, client } = await openDispatched('r10-p1-4-zero-failed');

    // Reconcile response returning `failed` with 0/0/0 -> rejected fail-closed as ledger_malformed_response!
    ledger.setReconcileMode({ kind: 'return_zero_actual_billable_once', remaining: 1 });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed',
        actual: { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
        providerRequestId: 'fail-p1-4',
        errorCode: 'provider_stream_aborted',
      }),
      (err: { code?: string; details?: { reason?: string } }) =>
        err.code === 'UNAVAILABLE' && err.details?.reason === 'ledger_malformed_response',
    );
    // Also verify `canceled` with 0/0/0 is rejected identically!
    ledger.setReconcileMode({ kind: 'return_zero_actual_billable_once', remaining: 1 });
    await assert.rejects(
      client.reconcile(
        resId,
        { outcome: 'canceled', actual: { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 }, provider_request_id: 'fail-p1-4', error_code: 'caller_canceled' },
        { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
      ),
      (err: { code?: string; details?: { reason?: string } }) =>
        err.code === 'UNAVAILABLE' && err.details?.reason === 'ledger_malformed_response',
    );
    ledger.setReconcileMode({ kind: 'ok' });

    const pgAfterZero = await inspectPg(resId);
    assert.equal(pgAfterZero?.status, 'dispatched', 'failed 0/0/0 MUST NOT seal PG');
    assert.equal(pgAfterZero?.reconcile_pending, true);
    assert.equal(pgAfterZero?.outcome, null);
    assert.equal(pgAfterZero?.actual_input_tokens, null);
    assert.equal(pgAfterZero?.actual_output_tokens, null);
    assert.equal(pgAfterZero?.actual_cost_microusd, null);
    assert.equal(pgAfterZero?.ledger_entry_id, null);

    // Reservation snapshot & ledger readback parsers must ALSO reject `failed`/`canceled` 0/0/0 as lookup_failed!
    ledger.setReservationGetMode({
      kind: 'enabled',
      overrideResponse: {
        reservation_id: resId,
        tenant_id: TENANT_UUID,
        status: 'settled',
        settled_outcome: 'failed',
        ledger_entry_id: 'le_zero_snap',
        provider_request_id: 'fail-p1-4',
        provider_request_id_bound: true,
        actual_input_tokens: 0,
        actual_output_tokens: 0,
        actual_total_tokens: 0,
        actual_cost_microusd: 0,
      },
    });
    const zeroSnapLookup = await client.getReservationById(TENANT_UUID, resId);
    assert.equal(zeroSnapLookup.status, 'lookup_failed');
    assert.equal(zeroSnapLookup.errorCode, 'reservation_lookup_corrupt_record');
    ledger.setReservationGetMode({ kind: 'enabled' });

    // Subsequent valid `failed` 17/23/88 recovers cleanly!
    const recovered = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: actual88,
      providerRequestId: 'fail-p1-4',
      errorCode: 'provider_stream_aborted',
    });
    assert.equal(recovered.ledgerStatus, 'settled');
    assert.equal(recovered.outcome, 'failed');
    assert.equal(recovered.reconcilePending, false);
    assert.deepEqual(recovered.reconciliation?.released, { tokens: 60, cost_microusd: 224 });

    // Also verify ledger readback rejects `failed` 0/0/0 entry as lookup_failed!
    ledger.setLedgerListMode({ kind: 'enabled', zeroActualBillableForReservationId: resId });
    const zeroLedgerLookup = await client.findLedgerEntryByReservation(
      resId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(zeroLedgerLookup.status, 'lookup_failed');
    assert.equal(zeroLedgerLookup.errorCode, 'ledger_lookup_corrupt_entry');
    ledger.setLedgerListMode({ kind: 'enabled' });

    const pgRecovered = await inspectPg(resId);
    assert.equal(pgRecovered?.status, 'settled');
    assert.equal(pgRecovered?.outcome, 'failed');
    assert.equal(pgRecovered?.reconcile_pending, false);
    assert.equal(Number(pgRecovered?.actual_input_tokens), 17);
    assert.equal(Number(pgRecovered?.actual_output_tokens), 23);
    assert.equal(Number(pgRecovered?.actual_cost_microusd), 88);
    assert.equal(pgRecovered?.provider_request_id, 'fail-p1-4');
  }

  // --- 19e. P2: Non-null whitespace-only / blank `next_cursor` on empty page MUST return lookup_failed (NEVER not_found!) ---
  {
    const { client } = makeFreshGw();
    for (const blankCursor of ['   ', '\t\n', '']) {
      ledger.setLedgerListMode({ kind: 'enabled', rawEmptyPageNextCursor: blankCursor });
      const lookup = await client.findLedgerEntryByReservation(
        `res_blank_cursor_${randomUUID()}`,
        { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
      );
      assert.equal(lookup.status, 'lookup_failed', `Whitespace/blank next_cursor ${JSON.stringify(blankCursor)} must return lookup_failed, not not_found`);
      assert.equal(lookup.errorCode, 'ledger_lookup_malformed_response');
    }
    ledger.setLedgerListMode({ kind: 'enabled' });
  }
});

test('20. Round-11 P1/P2 regressions (compiled dist/engine + PG17): affirmative exact tenant_id on authoritative GETs, wrong-tenant/mixed/contradictory ledger entries fail closed, no .trim() on IDs across all 4 paths, and strict POST /reconcile outcome & usage equality', async t => {
  const distRoot = resolve('dist/engine');
  const distDbMod = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/database.js')).href) as typeof import('../packages/runtime/database.js');
  const { initializeDatabase } = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/schema.js')).href) as typeof import('../packages/runtime/schema.js');
  const distUpgradeMod = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/upgrade.js')).href) as typeof import('../packages/runtime/upgrade.js');
  const distLedgerMod = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/agents-budget-ledger.js')).href) as typeof import('../packages/runtime/agents-budget-ledger.js');
  const distEgressMod = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/model-egress.js')).href) as typeof import('../packages/runtime/model-egress.js');

  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');

  const schema = `eigos_f2_r11_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const adminDb = new distDbMod.Database(url, schema);
  t.after(async () => {
    try {
      await adminDb.query(`DROP SCHEMA IF EXISTS ${adminDb.schema} CASCADE`);
    } finally {
      await adminDb.close();
    }
  });
  await initializeDatabase(adminDb);
  await distUpgradeMod.upgradePublicationStorage(adminDb, { mode: 'online' });

  const ledger = await startMockAgentsLedger(t);
  const OTHER_TENANT_UUID = '22222222-2222-4222-8222-222222222222';
  const makeFreshGw = () => {
    const client = new distLedgerMod.AgentsBudgetLedgerClient({
      baseUrl: ledger.baseUrl,
      authToken: 'r11-test-token',
      tenantId: TENANT_UUID,
      timeoutMs: 2_500,
      reconcileMaxRetries: 0,
    });
    const gw = new distEgressMod.ModelEgressGateway({
      db: adminDb,
      ledger: client,
      reconcileTimeoutMs: 2_500,
    });
    return { client, gw };
  };

  const inspectPg = async (reservationId: string) => {
    const res = await adminDb.query<{
      status: string;
      outcome: string | null;
      reconcile_pending: boolean;
      actual_input_tokens: string | null;
      actual_output_tokens: string | null;
      actual_cost_microusd: string | null;
      ledger_entry_id: string | null;
      provider_request_id: string | null;
      provider_request_id_bound: boolean;
      provider_request_id_claim_token: string | null;
    }>(
      `SELECT status, outcome, reconcile_pending, actual_input_tokens, actual_output_tokens,
              actual_cost_microusd, ledger_entry_id, provider_request_id, provider_request_id_bound,
              provider_request_id_claim_token
         FROM ${adminDb.schema}.model_egress_reconciliations
        WHERE reservation_id = $1`,
      [reservationId],
    );
    return res.rows[0] ?? null;
  };

  const seedDispatched = async (tag: string) => {
    ledger.setMode({ kind: 'allow' });
    ledger.setDispatchMode({ kind: 'ok' });
    ledger.setReconcileMode({ kind: 'ok' });
    ledger.setReservationGetMode({ kind: 'enabled' });
    ledger.setLedgerListMode({ kind: 'enabled' });
    const { gw } = makeFreshGw();
    const session = await gw.begin({
      route: 'compute_registry',
      provider: 'mock',
      model: 'llm',
      owner: principal.owner,
      tenantId: TENANT_UUID,
      idempotencyKey: `r11-${tag}-${randomUUID()}`,
      estimate: { input_tokens: 60, max_output_tokens: 40, estimated_cost_microusd: 312 },
    });
    await session.markDispatching();
    const resId = session.reservation!.reservation_id;
    await session.release();
    return resId;
  };

  const seedDroppedClaimX = async (tag: string, claimId = 'X') => {
    const resId = await seedDispatched(tag);
    // Server has bound `claimId` on `held_unknown` and socket drops so PG retains tentative claim `claimId` + claim_token!
    ledger.setReconcileMode({ kind: 'drop_after_commit' });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'outcome_unknown',
        providerRequestId: claimId,
        errorCode: 'r11_drop_unknown',
      }),
    );
    ledger.setReconcileMode({ kind: 'ok' });
    const pgAfterDrop = await inspectPg(resId);
    assert.equal(pgAfterDrop?.provider_request_id, claimId);
    assert.equal(pgAfterDrop?.provider_request_id_bound, true);
    assert.ok(pgAfterDrop?.provider_request_id_claim_token, 'Dropped claim must leave non-null tentative claim token');
    assert.equal(pgAfterDrop?.reconcile_pending, true);
    return { resId, claimToken: pgAfterDrop!.provider_request_id_claim_token! };
  };

  // --- 20a. Cases 1 & 2 (P1-1): GET /reservations/{id} held_unknown false/null with missing or null tenant_id -> lookup_failed, X preserved ---
  {
    const { resId, claimToken } = await seedDroppedClaimX('p1-1-res-tenant', 'X-r11-res');
    const { client } = makeFreshGw();

    // Case 1: missing `tenant_id`
    const missingTenantSnapshot = {
      reservation_id: resId,
      status: 'held_unknown',
      provider_request_id_bound: false,
      provider_request_id: null,
      ledger_entry_id: null,
      settled_outcome: null,
    };
    ledger.setReservationGetMode({ kind: 'enabled', overrideResponse: missingTenantSnapshot });
    ledger.setLedgerListMode({ kind: 'http_error', status: 404 });
    const missingLookup = await client.getReservationById(TENANT_UUID, resId);
    assert.equal(missingLookup.status, 'lookup_failed', 'GET /reservations/{id} omitting tenant_id must fail closed');
    assert.equal(missingLookup.errorCode, 'reservation_lookup_malformed_response');

    // Trigger 409 recovery with conflicting `wrong-X` while GET /reservations returns missing tenant_id -> MUST NOT CAS-clear X!
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed',
        actual: { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 },
        providerRequestId: 'wrong-X-trigger',
      }),
      (err: { code?: string }) => err.code === 'CONFLICT',
    );
    // Also trigger 422 recovery with matching claimId -> MUST NOT CAS-clear X!
    ledger.setReconcileMode({ kind: 'reject_failed_unbilled_missing_proof' });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed_unbilled',
        providerRequestId: 'X-r11-res',
      }),
    );
    const pgAfterMissing = await inspectPg(resId);
    assert.equal(pgAfterMissing?.provider_request_id, 'X-r11-res', 'Missing tenant_id on GET /reservations MUST preserve X');
    assert.equal(pgAfterMissing?.provider_request_id_bound, true);
    assert.equal(pgAfterMissing?.provider_request_id_claim_token, claimToken);
    assert.equal(pgAfterMissing?.reconcile_pending, true);

    // Case 2: `tenant_id: null`
    const nullTenantSnapshot = { ...missingTenantSnapshot, tenant_id: null };
    ledger.setReservationGetMode({ kind: 'enabled', overrideResponse: nullTenantSnapshot });
    const nullLookup = await client.getReservationById(TENANT_UUID, resId);
    assert.equal(nullLookup.status, 'lookup_failed', 'GET /reservations/{id} with tenant_id:null must fail closed');
    assert.equal(nullLookup.errorCode, 'reservation_lookup_malformed_response');

    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed_unbilled',
        providerRequestId: 'X-r11-res',
      }),
    );
    const pgAfterNull = await inspectPg(resId);
    assert.equal(pgAfterNull?.provider_request_id, 'X-r11-res', 'tenant_id:null on GET /reservations MUST preserve X');
    assert.equal(pgAfterNull?.provider_request_id_bound, true);
    assert.equal(pgAfterNull?.provider_request_id_claim_token, claimToken);
    assert.equal(pgAfterNull?.reconcile_pending, true);

    ledger.setReconcileMode({ kind: 'ok' });
    ledger.setReservationGetMode({ kind: 'enabled' });
    ledger.setLedgerListMode({ kind: 'enabled' });
  }

  // --- 20b. Cases 3, 4 & 5 (P1-1 + P2-1): GET /ledger missing/null tenant_id, wrong-tenant entry alone, mixed page, and contradictory entries ---
  {
    const { resId, claimToken } = await seedDroppedClaimX('p1-1-p2-1-ledger', 'X-r11-ledger');
    const { client } = makeFreshGw();
    ledger.setReservationGetMode({ kind: 'http_error', status: 404 });

    const baseValidEntry = {
      ledger_entry_id: `le_r11_valid_${randomUUID().slice(0, 8)}`,
      reservation_id: resId,
      tenant_id: TENANT_UUID,
      outcome: 'failed',
      settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
      provider_request_id: null,
      error_code: 'provider_failed',
    };
    const entryMissingTenant = { ...baseValidEntry } as Record<string, unknown>;
    delete entryMissingTenant.tenant_id;
    const entryNullTenant = { ...baseValidEntry, tenant_id: null };
    const entryWrongTenant = { ...baseValidEntry, ledger_entry_id: 'le_other_tenant', tenant_id: OTHER_TENANT_UUID };
    const entryContradictory = {
      ...baseValidEntry,
      ledger_entry_id: 'le_contradictory',
      settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 99 },
    };

    const ledgerFailCases: Array<{ label: string; payload: Record<string, unknown>; expectedErrorCode: string }> = [
      {
        label: 'Case 3a: envelope missing tenant_id',
        payload: { entries: [baseValidEntry] },
        expectedErrorCode: 'ledger_lookup_malformed_response',
      },
      {
        label: 'Case 3b: envelope tenant_id:null',
        payload: { tenant_id: null, entries: [baseValidEntry] },
        expectedErrorCode: 'ledger_lookup_malformed_response',
      },
      {
        label: 'Case 3c: entry missing tenant_id',
        payload: { tenant_id: TENANT_UUID, entries: [entryMissingTenant] },
        expectedErrorCode: 'ledger_lookup_corrupt_entry',
      },
      {
        label: 'Case 3d: entry tenant_id:null',
        payload: { tenant_id: TENANT_UUID, entries: [entryNullTenant] },
        expectedErrorCode: 'ledger_lookup_corrupt_entry',
      },
      {
        label: 'Case 4: same-ID wrong-tenant entry alone (MUST be lookup_failed, NEVER not_found)',
        payload: { tenant_id: TENANT_UUID, entries: [entryWrongTenant] },
        expectedErrorCode: 'ledger_lookup_tenant_mismatch',
      },
      {
        label: 'Case 5a: mixed page [valid, wrongTenant]',
        payload: { tenant_id: TENANT_UUID, entries: [baseValidEntry, entryWrongTenant] },
        expectedErrorCode: 'ledger_lookup_tenant_mismatch',
      },
      {
        label: 'Case 5b: mixed page [wrongTenant, valid]',
        payload: { tenant_id: TENANT_UUID, entries: [entryWrongTenant, baseValidEntry] },
        expectedErrorCode: 'ledger_lookup_tenant_mismatch',
      },
      {
        label: 'Case 5c: mixed page [valid, contradictory]',
        payload: { tenant_id: TENANT_UUID, entries: [baseValidEntry, entryContradictory] },
        expectedErrorCode: 'ledger_lookup_contradictory_entries',
      },
    ];

    for (const tc of ledgerFailCases) {
      ledger.setLedgerListMode({ kind: 'enabled', overrideResponse: tc.payload });
      const lookup = await client.findLedgerEntryByReservation(
        resId,
        { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
      );
      assert.equal(lookup.status, 'lookup_failed', `${tc.label}: must return lookup_failed`);
      assert.equal(lookup.errorCode, tc.expectedErrorCode, `${tc.label}: unexpected errorCode`);

      // Trigger fallback recovery through ModelEgressGateway -> MUST NOT seal null/pending=false!
      ledger.setReconcileMode({ kind: 'reject_failed_unbilled_missing_proof' });
      await assert.rejects(
        makeFreshGw().gw.reconcileReservation({
          reservationId: resId,
          owner: principal.owner,
          authorizedOverride: true,
          outcome: 'failed_unbilled',
          providerRequestId: 'X-r11-ledger',
        }),
      );
      const pgRow = await inspectPg(resId);
      assert.equal(pgRow?.reconcile_pending, true, `${tc.label}: PG must stay reconcile_pending=true`);
      assert.equal(pgRow?.provider_request_id, 'X-r11-ledger', `${tc.label}: PG must NOT seal null or clear X`);
      assert.equal(pgRow?.provider_request_id_claim_token, claimToken, `${tc.label}: PG must retain claim_token`);
      assert.equal(pgRow?.ledger_entry_id, null, `${tc.label}: PG must NOT persist unverified ledger_entry_id`);
    }

    ledger.setReconcileMode({ kind: 'ok' });
    ledger.setReservationGetMode({ kind: 'enabled' });
    ledger.setLedgerListMode({ kind: 'enabled' });
  }

  // --- 20c. Case 6 (P2-2): Padded " resId " / " tenantId " rejected fail-closed on ALL 4 paths ---
  {
    const { client } = makeFreshGw();

    // Path 1: dispatch with padded reservation_id AND padded tenant_id
    const resDispatch = await ledger.baseUrl ? await seedDispatched('p2-2-dispatch-base') : '';
    assert.ok(resDispatch);
    ledger.setDispatchMode({
      kind: 'override_response',
      payload: { reservation_id: ` ${resDispatch} `, tenant_id: TENANT_UUID, status: 'dispatched', replayed: false },
    });
    await assert.rejects(
      client.dispatch(resDispatch, { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID }),
      (err: { details?: { reason?: string } }) => err.details?.reason === 'ledger_malformed_response',
    );
    ledger.setDispatchMode({
      kind: 'override_response',
      payload: { reservation_id: resDispatch, tenant_id: ` ${TENANT_UUID} `, status: 'dispatched', replayed: false },
    });
    await assert.rejects(
      client.dispatch(resDispatch, { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID }),
      (err: { details?: { reason?: string } }) => err.details?.reason === 'ledger_malformed_response',
    );
    ledger.setDispatchMode({ kind: 'ok' });

    // Path 2: reconcile with padded reservation_id AND padded tenant_id
    const resReconcile = await seedDispatched('p2-2-reconcile');
    const validFailedBody = {
      outcome: 'failed' as const,
      actual: { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 },
      provider_request_id: 'pad-rec',
      error_code: 'err',
    };
    const baseReconcileResp = {
      ledger_entry_id: 'le_pad_rec',
      reservation_id: resReconcile,
      tenant_id: TENANT_UUID,
      status: 'settled',
      outcome: 'failed',
      replayed: false,
      settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
      released: { tokens: 60, cost_microusd: 224 },
      reserved_held: 0,
      actual_settled: 88,
    };
    ledger.setReconcileMode({
      kind: 'override_response_once',
      remaining: 1,
      payload: { ...baseReconcileResp, reservation_id: ` ${resReconcile} ` },
    });
    await assert.rejects(
      client.reconcile(resReconcile, validFailedBody, { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID }),
      (err: { details?: { reason?: string } }) => err.details?.reason === 'ledger_malformed_response',
    );
    ledger.setReconcileMode({
      kind: 'override_response_once',
      remaining: 1,
      payload: { ...baseReconcileResp, tenant_id: ` ${TENANT_UUID} ` },
    });
    await assert.rejects(
      client.reconcile(resReconcile, validFailedBody, { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID }),
      (err: { details?: { reason?: string } }) => err.details?.reason === 'ledger_malformed_response',
    );
    ledger.setReconcileMode({ kind: 'ok' });

    // Path 3: getReservationById with padded reservation_id AND padded tenant_id
    ledger.setReservationGetMode({
      kind: 'enabled',
      overrideResponse: {
        reservation_id: ` ${resReconcile} `,
        tenant_id: TENANT_UUID,
        status: 'held_unknown',
        provider_request_id: null,
        provider_request_id_bound: false,
      },
    });
    const padResIdSnap = await client.getReservationById(TENANT_UUID, resReconcile);
    assert.equal(padResIdSnap.status, 'lookup_failed');
    assert.equal(padResIdSnap.errorCode, 'reservation_lookup_malformed_response');

    ledger.setReservationGetMode({
      kind: 'enabled',
      overrideResponse: {
        reservation_id: resReconcile,
        tenant_id: ` ${TENANT_UUID} `,
        status: 'held_unknown',
        provider_request_id: null,
        provider_request_id_bound: false,
      },
    });
    const padTenantSnap = await client.getReservationById(TENANT_UUID, resReconcile);
    assert.equal(padTenantSnap.status, 'lookup_failed');
    assert.equal(padTenantSnap.errorCode, 'reservation_lookup_tenant_mismatch');
    ledger.setReservationGetMode({ kind: 'enabled' });

    // Path 4: findLedgerEntryByReservation with padded reservation_id, padded entry tenant_id, AND padded envelope tenant_id
    const baseLedgerEntry = {
      ledger_entry_id: 'le_pad_ledger',
      reservation_id: resReconcile,
      tenant_id: TENANT_UUID,
      outcome: 'failed',
      settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
      provider_request_id: 'pad-rec',
      error_code: null,
    };
    ledger.setLedgerListMode({
      kind: 'enabled',
      overrideResponse: {
        tenant_id: TENANT_UUID,
        entries: [{ ...baseLedgerEntry, reservation_id: ` ${resReconcile} ` }],
      },
    });
    const padLedgerResId = await client.findLedgerEntryByReservation(
      resReconcile,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(padLedgerResId.status, 'lookup_failed');
    assert.equal(padLedgerResId.errorCode, 'ledger_lookup_malformed_response');

    ledger.setLedgerListMode({
      kind: 'enabled',
      overrideResponse: {
        tenant_id: TENANT_UUID,
        entries: [{ ...baseLedgerEntry, tenant_id: ` ${TENANT_UUID} ` }],
      },
    });
    const padLedgerEntryTenant = await client.findLedgerEntryByReservation(
      resReconcile,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(padLedgerEntryTenant.status, 'lookup_failed');
    assert.equal(padLedgerEntryTenant.errorCode, 'ledger_lookup_tenant_mismatch');

    ledger.setLedgerListMode({
      kind: 'enabled',
      overrideResponse: {
        tenant_id: ` ${TENANT_UUID} `,
        entries: [baseLedgerEntry],
      },
    });
    const padLedgerEnvTenant = await client.findLedgerEntryByReservation(
      resReconcile,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(padLedgerEnvTenant.status, 'lookup_failed');
    assert.equal(padLedgerEnvTenant.errorCode, 'ledger_lookup_tenant_mismatch');
    ledger.setLedgerListMode({ kind: 'enabled' });
  }

  // --- 20d. Cases 7 & 8 (P1-2): Strict POST /reconcile outcome & usage equality before PG persistence ---
  {
    const actual88 = { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 };

    // Case 7: POST failed 17/23/88 answered with 200 failed_unbilled 0/0/0 -> fail-closed, PG stays pending=true, valid retry succeeds!
    const resCase7 = await seedDispatched('p1-2-outcome-mismatch');
    ledger.setReconcileMode({
      kind: 'override_response_once',
      remaining: 1,
      payload: {
        ledger_entry_id: 'le_spoof_unbilled',
        reservation_id: resCase7,
        status: 'released',
        outcome: 'failed_unbilled',
        replayed: false,
        settled: { input_tokens: 0, output_tokens: 0, total_tokens: 0, actual_cost_microusd: 0 },
        released: { tokens: 100, cost_microusd: 312 },
        reserved_held: 0,
        actual_settled: 0,
      },
    });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resCase7,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed',
        actual: actual88,
        providerRequestId: 'p1-2-case7',
        errorCode: 'provider_stream_aborted',
      }),
      (err: { details?: { reason?: string } }) => err.details?.reason === 'ledger_malformed_response',
    );
    const pgAfterCase7 = await inspectPg(resCase7);
    assert.equal(pgAfterCase7?.reconcile_pending, true, 'Case 7: PG must stay reconcile_pending=true on outcome mismatch');
    assert.notEqual(pgAfterCase7?.status, 'settled');
    assert.notEqual(pgAfterCase7?.status, 'released');
    assert.equal(pgAfterCase7?.actual_input_tokens, null);
    assert.equal(pgAfterCase7?.actual_output_tokens, null);
    assert.equal(pgAfterCase7?.actual_cost_microusd, null);
    assert.equal(pgAfterCase7?.ledger_entry_id, null);

    // Subsequent valid retry succeeds cleanly!
    ledger.setReconcileMode({ kind: 'ok' });
    const recovered7 = await makeFreshGw().gw.reconcileReservation({
      reservationId: resCase7,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: actual88,
      providerRequestId: 'p1-2-case7',
      errorCode: 'provider_stream_aborted',
    });
    assert.equal(recovered7.ledgerStatus, 'settled');
    assert.equal(recovered7.outcome, 'failed');
    assert.equal(recovered7.reconcilePending, false);
    const pgRecovered7 = await inspectPg(resCase7);
    assert.equal(pgRecovered7?.status, 'settled');
    assert.equal(pgRecovered7?.outcome, 'failed');
    assert.equal(pgRecovered7?.reconcile_pending, false);
    assert.equal(Number(pgRecovered7?.actual_input_tokens), 17);
    assert.equal(Number(pgRecovered7?.actual_output_tokens), 23);
    assert.equal(Number(pgRecovered7?.actual_cost_microusd), 88);

    // Case 8: POST failed 17/23/88 answered with 200 failed 17/23/89 -> fail-closed, PG stays pending=true, valid retry succeeds!
    const resCase8 = await seedDispatched('p1-2-usage-mismatch');
    ledger.setReconcileMode({
      kind: 'override_response_once',
      remaining: 1,
      payload: {
        ledger_entry_id: 'le_spoof_89',
        reservation_id: resCase8,
        status: 'settled',
        outcome: 'failed',
        replayed: false,
        settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 89 },
        released: { tokens: 60, cost_microusd: 223 },
        reserved_held: 0,
        actual_settled: 89,
      },
    });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resCase8,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed',
        actual: actual88,
        providerRequestId: 'p1-2-case8',
        errorCode: 'provider_stream_aborted',
      }),
      (err: { details?: { reason?: string } }) => err.details?.reason === 'ledger_malformed_response',
    );
    const pgAfterCase8 = await inspectPg(resCase8);
    assert.equal(pgAfterCase8?.reconcile_pending, true, 'Case 8: PG must stay reconcile_pending=true on usage mismatch');
    assert.notEqual(pgAfterCase8?.status, 'settled');
    assert.notEqual(pgAfterCase8?.status, 'released');
    assert.equal(pgAfterCase8?.actual_input_tokens, null);
    assert.equal(pgAfterCase8?.actual_output_tokens, null);
    assert.equal(pgAfterCase8?.actual_cost_microusd, null);
    assert.equal(pgAfterCase8?.ledger_entry_id, null);

    // Subsequent valid retry succeeds cleanly!
    ledger.setReconcileMode({ kind: 'ok' });
    const recovered8 = await makeFreshGw().gw.reconcileReservation({
      reservationId: resCase8,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: actual88,
      providerRequestId: 'p1-2-case8',
      errorCode: 'provider_stream_aborted',
    });
    assert.equal(recovered8.ledgerStatus, 'settled');
    assert.equal(recovered8.outcome, 'failed');
    assert.equal(recovered8.reconcilePending, false);
    const pgRecovered8 = await inspectPg(resCase8);
    assert.equal(pgRecovered8?.status, 'settled');
    assert.equal(pgRecovered8?.outcome, 'failed');
    assert.equal(pgRecovered8?.reconcile_pending, false);
    assert.equal(Number(pgRecovered8?.actual_input_tokens), 17);
    assert.equal(Number(pgRecovered8?.actual_output_tokens), 23);
    assert.equal(Number(pgRecovered8?.actual_cost_microusd), 88);

    // Control: outcome_unknown refresh still works cleanly!
    const resRefresh = await seedDispatched('p1-2-refresh-control');
    const refreshed = await makeFreshGw().gw.reconcileReservation({
      reservationId: resRefresh,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'outcome_unknown',
    });
    assert.equal(refreshed.ledgerStatus, 'held_unknown');
    assert.equal(refreshed.reconcilePending, true);
  }
});

test('21. Round-12 P1/P2 regressions (compiled dist/engine + PG17): full-page ledger pagination exhaustion & boolean has_more, hold-only outcome_unknown receipts & zero bogus non-terminal ledger_entry_id, cross-field outcome/usage/status consistency, duplicate reserved mismatch, and terminal ledger_entry_id immutability', async t => {
  const distRoot = resolve('dist/engine');
  if (!existsSync(resolve(distRoot, 'packages/runtime/model-egress.js'))) {
    t.skip('dist/engine not built');
    return;
  }
  const distDbMod = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/database.js')).href) as typeof import('../packages/runtime/database.js');
  const { initializeDatabase } = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/schema.js')).href) as typeof import('../packages/runtime/schema.js');
  const distUpgradeMod = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/upgrade.js')).href) as typeof import('../packages/runtime/upgrade.js');
  const distLedgerMod = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/agents-budget-ledger.js')).href) as typeof import('../packages/runtime/agents-budget-ledger.js');
  const distEgressMod = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/model-egress.js')).href) as typeof import('../packages/runtime/model-egress.js');

  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');

  const schema = `eigos_f2_r12_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const adminDb = new distDbMod.Database(url, schema);
  t.after(async () => {
    try {
      await adminDb.query(`DROP SCHEMA IF EXISTS ${adminDb.schema} CASCADE`);
    } finally {
      await adminDb.close();
    }
  });
  await initializeDatabase(adminDb);
  await distUpgradeMod.upgradePublicationStorage(adminDb, { mode: 'online' });

  const ledger = await startMockAgentsLedger(t);
  const OTHER_TENANT_UUID = '22222222-2222-4222-8222-222222222222';
  const makeFreshGw = () => {
    const client = new distLedgerMod.AgentsBudgetLedgerClient({
      baseUrl: ledger.baseUrl,
      authToken: 'r12-test-token',
      tenantId: TENANT_UUID,
      timeoutMs: 2_500,
      reconcileMaxRetries: 0,
    });
    const gw = new distEgressMod.ModelEgressGateway({
      db: adminDb,
      ledger: client,
      reconcileTimeoutMs: 2_500,
    });
    return { client, gw };
  };

  const inspectPg = async (reservationId: string) => {
    const res = await adminDb.query<{
      status: string;
      outcome: string | null;
      reconcile_pending: boolean;
      actual_input_tokens: string | null;
      actual_output_tokens: string | null;
      actual_cost_microusd: string | null;
      ledger_entry_id: string | null;
      provider_request_id: string | null;
      provider_request_id_bound: boolean;
      provider_request_id_claim_token: string | null;
    }>(
      `SELECT status, outcome, reconcile_pending, actual_input_tokens, actual_output_tokens,
              actual_cost_microusd, ledger_entry_id, provider_request_id, provider_request_id_bound,
              provider_request_id_claim_token
         FROM ${adminDb.schema}.model_egress_reconciliations
        WHERE reservation_id = $1`,
      [reservationId],
    );
    return res.rows[0] ?? null;
  };

  const seedDispatched = async (tag: string) => {
    ledger.setMode({ kind: 'allow' });
    ledger.setDispatchMode({ kind: 'ok' });
    ledger.setReconcileMode({ kind: 'ok' });
    ledger.setReservationGetMode({ kind: 'enabled' });
    ledger.setLedgerListMode({ kind: 'enabled' });
    const { gw } = makeFreshGw();
    const session = await gw.begin({
      route: 'compute_registry',
      provider: 'mock',
      model: 'llm',
      owner: principal.owner,
      tenantId: TENANT_UUID,
      idempotencyKey: `r12-${tag}-${randomUUID()}`,
      estimate: { input_tokens: 60, max_output_tokens: 40, estimated_cost_microusd: 312 },
    });
    await session.markDispatching();
    const resId = session.reservation!.reservation_id;
    await session.release();
    return resId;
  };

  const makeDummyEntry = (idx: number) => ({
    ledger_entry_id: `le_r12_dummy_${String(idx).padStart(4, '0')}`,
    reservation_id: `res_r12_dummy_${String(idx).padStart(4, '0')}`,
    tenant_id: TENANT_UUID,
    outcome: 'succeeded',
    settled: { input_tokens: 1, output_tokens: 1, total_tokens: 2, actual_cost_microusd: 1 },
    reserved: { tokens: 10, cost_microusd: 10 },
    provider_request_id: `dummy-r12-${idx}`,
    error_code: null,
  });

  // --- 21a. P1-1: Full 200-row page + offset exhaustion catching page-2 conflict, non-boolean has_more, contradictory has_more=false+cursor, and page-cap truncation ---
  {
    const { client } = makeFreshGw();
    const resId = `res_r12_p1_1_${randomUUID()}`;
    const validMatch = {
      ledger_entry_id: 'le_r12_p1_1_valid',
      reservation_id: resId,
      tenant_id: TENANT_UUID,
      outcome: 'failed',
      settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
      reserved: { tokens: 100, cost_microusd: 312 },
      provider_request_id: 'X-r12',
      error_code: 'err',
    };

    const page0Full = [validMatch, ...Array.from({ length: 199 }, (_, i) => makeDummyEntry(i))];
    const page2Conflicts: Array<{ label: string; secondEntry: Record<string, unknown>; expectedCode: string }> = [
      {
        label: 'page-2 wrong-tenant entry',
        secondEntry: { ...validMatch, ledger_entry_id: 'le_r12_wrong_tenant', tenant_id: OTHER_TENANT_UUID },
        expectedCode: 'ledger_lookup_tenant_mismatch',
      },
      {
        label: 'page-2 conflicting provider_request_id',
        secondEntry: { ...validMatch, ledger_entry_id: 'le_r12_pid_conflict', provider_request_id: 'Y-r12' },
        expectedCode: 'ledger_lookup_contradictory_entries',
      },
      {
        label: 'page-2 conflicting cost/outcome',
        secondEntry: {
          ...validMatch,
          ledger_entry_id: 'le_r12_cost_conflict',
          outcome: 'succeeded',
          settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 99 },
        },
        expectedCode: 'ledger_lookup_contradictory_entries',
      },
    ];

    for (const tc of page2Conflicts) {
      ledger.ledgerListRequests.length = 0;
      ledger.setLedgerListMode({
        kind: 'enabled',
        overrideHandler: parsedUrl => {
          const offset = Number(parsedUrl.searchParams.get('offset') ?? '0') || 0;
          if (offset === 0) {
            return { tenant_id: TENANT_UUID, entries: page0Full };
          }
          return { tenant_id: TENANT_UUID, entries: [tc.secondEntry] };
        },
      });
      const lookup = await client.findLedgerEntryByReservation(
        resId,
        { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
      );
      assert.equal(lookup.status, 'lookup_failed', `${tc.label}: full 200-row page MUST scan page 2 and fail closed`);
      assert.equal(lookup.errorCode, tc.expectedCode, `${tc.label}: unexpected errorCode`);
      assert.equal(ledger.ledgerListRequests.length, 2, `${tc.label}: must fetch page 2 via offset=200`);
    }

    // Full 200-row page followed by genuine empty page 2 MUST exhaust cleanly and return found!
    ledger.ledgerListRequests.length = 0;
    ledger.setLedgerListMode({
      kind: 'enabled',
      overrideHandler: parsedUrl => {
        const offset = Number(parsedUrl.searchParams.get('offset') ?? '0') || 0;
        return { tenant_id: TENANT_UUID, entries: offset === 0 ? page0Full : [] };
      },
    });
    const cleanExhausted = await client.findLedgerEntryByReservation(
      resId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(cleanExhausted.status, 'found');
    assert.equal(cleanExhausted.entry.ledger_entry_id, 'le_r12_p1_1_valid');
    assert.equal(ledger.ledgerListRequests.length, 2);

    // Non-boolean has_more ("true", 1, null) MUST fail closed as lookup_failed!
    for (const badHasMore of ['true', 'false', 1, 0, null]) {
      ledger.setLedgerListMode({
        kind: 'enabled',
        overrideResponse: { tenant_id: TENANT_UUID, entries: [validMatch], has_more: badHasMore },
      });
      const resBad = await client.findLedgerEntryByReservation(
        resId,
        { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
      );
      assert.equal(resBad.status, 'lookup_failed', `Non-boolean has_more=${JSON.stringify(badHasMore)} must return lookup_failed`);
      assert.equal(resBad.errorCode, 'ledger_lookup_malformed_response');
    }

    // Contradictory has_more=false with non-empty next_cursor on full page MUST return lookup_failed!
    ledger.setLedgerListMode({
      kind: 'enabled',
      overrideResponse: {
        tenant_id: TENANT_UUID,
        entries: page0Full,
        has_more: false,
        next_cursor: 'cursor-page-2',
      },
    });
    const resContradictoryCursor = await client.findLedgerEntryByReservation(
      resId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(resContradictoryCursor.status, 'lookup_failed');
    assert.equal(resContradictoryCursor.errorCode, 'ledger_lookup_malformed_response');

    // Safety cap hit before exhaustion (even when matchedEntry found on page 0!) MUST return lookup_failed!
    ledger.setLedgerListMode({
      kind: 'enabled',
      overrideHandler: parsedUrl => {
        const offset = Number(parsedUrl.searchParams.get('offset') ?? '0') || 0;
        return {
          tenant_id: TENANT_UUID,
          entries: [offset === 0 ? validMatch : makeDummyEntry(10_000 + offset)],
          has_more: true,
        };
      },
    });
    const resTruncated = await client.findLedgerEntryByReservation(
      resId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(resTruncated.status, 'lookup_failed');
    assert.equal(resTruncated.errorCode, 'ledger_lookup_truncated');
    ledger.setLedgerListMode({ kind: 'enabled' });
  }

  // --- 21b. P1-2: Hold-only receipts on outcome_unknown refresh & zero bogus ledger_entry_id on non-terminal holds ---
  {
    const resId = await seedDispatched('p1-2-hold-only');
    // Put row into held_unknown first via legitimate refresh
    const hold1 = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'outcome_unknown',
      providerRequestId: 'X-hold',
    });
    assert.equal(hold1.ledgerStatus, 'held_unknown');
    assert.equal(hold1.ledgerEntryId, null);

    // Non-replayed failed_unbilled / released response on outcome_unknown refresh MUST be rejected fail-closed!
    ledger.setReconcileMode({
      kind: 'override_response_once',
      remaining: 1,
      payload: {
        ledger_entry_id: 'le_rogue_release',
        reservation_id: resId,
        status: 'released',
        outcome: 'failed_unbilled',
        replayed: false,
        settled: { input_tokens: 0, output_tokens: 0, total_tokens: 0, actual_cost_microusd: 0 },
        released: { tokens: 100, cost_microusd: 312 },
        reserved_held: 0,
        actual_settled: 0,
      },
    });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'outcome_unknown',
      }),
      (err: { details?: { reason?: string } }) => err.details?.reason === 'ledger_malformed_response',
    );
    const pgAfterRogueRelease = await inspectPg(resId);
    assert.equal(pgAfterRogueRelease?.status, 'held_unknown', 'Non-replayed release on outcome_unknown MUST NOT release PG hold');
    assert.equal(pgAfterRogueRelease?.reconcile_pending, true);
    assert.equal(pgAfterRogueRelease?.ledger_entry_id, null);

    // Non-terminal held_unknown response carrying bogus ledger_entry_id MUST be rejected and NEVER poison PG!
    ledger.setReconcileMode({
      kind: 'override_response_once',
      remaining: 1,
      payload: {
        ledger_entry_id: 'le_bogus_non_terminal',
        reservation_id: resId,
        status: 'held_unknown',
        outcome: 'outcome_unknown',
        replayed: true,
        held: { tokens: 100, cost_microusd: 312 },
        settled: { input_tokens: 0, output_tokens: 0, total_tokens: 0, actual_cost_microusd: 0 },
        released: { tokens: 0, cost_microusd: 0 },
        reserved_held: 312,
        actual_settled: 0,
      },
    });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'outcome_unknown',
      }),
      (err: { details?: { reason?: string } }) => err.details?.reason === 'ledger_malformed_response',
    );
    const pgAfterBogusId = await inspectPg(resId);
    assert.equal(pgAfterBogusId?.status, 'held_unknown');
    assert.equal(pgAfterBogusId?.reconcile_pending, true);
    assert.equal(pgAfterBogusId?.ledger_entry_id, null, 'Bogus non-terminal ledger_entry_id must NEVER persist to PG');

    // Subsequent truthful settlement L persists exact L cleanly (no bogus ID survived)!
    ledger.setReconcileMode({ kind: 'ok' });
    const settled = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 },
      providerRequestId: 'X-hold',
      errorCode: 'stream_abort',
    });
    assert.ok(settled.ledgerEntryId && settled.ledgerEntryId !== 'le_bogus_non_terminal');
    const pgSettled = await inspectPg(resId);
    assert.equal(pgSettled?.status, 'settled');
    assert.equal(pgSettled?.reconcile_pending, false);
    assert.equal(pgSettled?.ledger_entry_id, settled.ledgerEntryId);
  }

  // --- 21c. P1-3: Cross-check EVERY supplied outcome, settled usage, and status<->outcome<->usage representation ---
  {
    const { client } = makeFreshGw();
    const resId = await seedDispatched('p1-3-cross-field');

    // 1. Conflicting outcome fields (`settled_outcome: "failed"` vs `outcome: "succeeded"`) on GET /reservations/{id}
    ledger.setReservationGetMode({
      kind: 'enabled',
      overrideResponse: {
        reservation_id: resId,
        tenant_id: TENANT_UUID,
        status: 'settled',
        settled_outcome: 'failed',
        outcome: 'succeeded',
        ledger_entry_id: 'le_conflict_outcome',
        provider_request_id: 'X-cf',
        provider_request_id_bound: true,
        actual_input_tokens: 17,
        actual_output_tokens: 23,
        actual_cost_microusd: 88,
      },
    });
    const resOutcomeConflict = await client.getReservationById(TENANT_UUID, resId);
    assert.equal(resOutcomeConflict.status, 'lookup_failed', 'Conflicting settled_outcome vs outcome must fail closed');

    // 2. Conflicting nested `actual_settled` (89) vs `settled` (88) on GET /reservations/{id}
    ledger.setReservationGetMode({
      kind: 'enabled',
      overrideResponse: {
        reservation_id: resId,
        tenant_id: TENANT_UUID,
        status: 'settled',
        settled_outcome: 'failed',
        ledger_entry_id: 'le_conflict_nested',
        provider_request_id: 'X-cf',
        provider_request_id_bound: true,
        actual_settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 89 },
        settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
      },
    });
    const resNestedConflict = await client.getReservationById(TENANT_UUID, resId);
    assert.equal(resNestedConflict.status, 'lookup_failed', 'Conflicting actual_settled (89) vs settled (88) must fail closed');

    // 3. Incompatible `status: "released"` with billable `outcome: "failed"` (or non-zero settled usage) on GET /reservations/{id}
    for (const billableOutcome of ['failed', 'succeeded', 'canceled'] as const) {
      ledger.setReservationGetMode({
        kind: 'enabled',
        overrideResponse: {
          reservation_id: resId,
          tenant_id: TENANT_UUID,
          status: 'released',
          settled_outcome: billableOutcome,
          ledger_entry_id: `le_rel_${billableOutcome}`,
          provider_request_id: 'Y-bad',
          provider_request_id_bound: true,
          actual_input_tokens: 17,
          actual_output_tokens: 23,
          actual_cost_microusd: 88,
        },
      });
      const resBadRel = await client.getReservationById(TENANT_UUID, resId);
      assert.equal(resBadRel.status, 'lookup_failed', `status=released with billable outcome=${billableOutcome} must fail closed`);
    }
    ledger.setReservationGetMode({ kind: 'enabled' });

    // Same cross-field checks on GET /v1/budgets/ledger
    const badLedgerEntries: Array<{ label: string; entry: Record<string, unknown> }> = [
      {
        label: 'ledger outcome vs settled_outcome conflict',
        entry: {
          ledger_entry_id: 'le_l_out',
          reservation_id: resId,
          tenant_id: TENANT_UUID,
          outcome: 'succeeded',
          settled_outcome: 'failed',
          settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
          provider_request_id: 'X-cf',
        },
      },
      {
        label: 'ledger actual_settled (89) vs settled (88) conflict',
        entry: {
          ledger_entry_id: 'le_l_use',
          reservation_id: resId,
          tenant_id: TENANT_UUID,
          outcome: 'failed',
          actual_settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 89 },
          settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
          provider_request_id: 'X-cf',
        },
      },
      {
        label: 'ledger status=released with billable outcome=failed',
        entry: {
          ledger_entry_id: 'le_l_rel',
          reservation_id: resId,
          tenant_id: TENANT_UUID,
          status: 'released',
          outcome: 'failed',
          settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
          provider_request_id: 'Y-bad',
        },
      },
    ];
    for (const tc of badLedgerEntries) {
      ledger.setLedgerListMode({
        kind: 'enabled',
        overrideResponse: { tenant_id: TENANT_UUID, entries: [tc.entry] },
      });
      const lookup = await client.findLedgerEntryByReservation(
        resId,
        { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
      );
      assert.equal(lookup.status, 'lookup_failed', `${tc.label}: must return lookup_failed`);
    }
    ledger.setLedgerListMode({ kind: 'enabled' });

    // Same cross-field checks on POST /reconcile: status=released + outcome=failed AND actual_settled 89 vs settled 88 AND settled_outcome conflict!
    const badPostPayloads: Array<{ label: string; payload: Record<string, unknown> }> = [
      {
        label: 'POST reconcile status=released + outcome=failed',
        payload: {
          ledger_entry_id: 'le_post_rel_fail',
          reservation_id: resId,
          status: 'released',
          outcome: 'failed',
          replayed: false,
          settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
          released: { tokens: 60, cost_microusd: 224 },
          reserved_held: 0,
          actual_settled: 88,
        },
      },
      {
        label: 'POST reconcile actual_settled 89 vs settled 88',
        payload: {
          ledger_entry_id: 'le_post_usage_diff',
          reservation_id: resId,
          status: 'settled',
          outcome: 'failed',
          replayed: false,
          settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
          actual_settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 89 },
          released: { tokens: 60, cost_microusd: 224 },
          reserved_held: 0,
        },
      },
      {
        label: 'POST reconcile outcome=failed vs settled_outcome=succeeded',
        payload: {
          ledger_entry_id: 'le_post_outcome_diff',
          reservation_id: resId,
          status: 'settled',
          outcome: 'failed',
          settled_outcome: 'succeeded',
          replayed: false,
          settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
          released: { tokens: 60, cost_microusd: 224 },
          reserved_held: 0,
          actual_settled: 88,
        },
      },
    ];
    for (const tc of badPostPayloads) {
      ledger.setReconcileMode({ kind: 'override_response_once', remaining: 1, payload: tc.payload });
      await assert.rejects(
        makeFreshGw().gw.reconcileReservation({
          reservationId: resId,
          owner: principal.owner,
          authorizedOverride: true,
          outcome: 'failed',
          actual: { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 },
          providerRequestId: 'X-cf',
        }),
        (err: { details?: { reason?: string } }) => err.details?.reason === 'ledger_malformed_response',
        `${tc.label}: must reject fail-closed`,
      );
      const pgCheck = await inspectPg(resId);
      assert.equal(pgCheck?.reconcile_pending, true, `${tc.label}: PG must remain non-terminal pending=true`);
      assert.equal(pgCheck?.ledger_entry_id, null);
    }
    ledger.setReconcileMode({ kind: 'ok' });
  }

  // --- 21d. P2-1: Duplicate ledger entries with different `reserved` (100/312 vs 200/900) MUST return lookup_failed ---
  {
    const { client } = makeFreshGw();
    const resId = `res_r12_p2_1_${randomUUID()}`;
    const entryResA = {
      ledger_entry_id: 'le_r12_dup_res',
      reservation_id: resId,
      tenant_id: TENANT_UUID,
      outcome: 'failed',
      settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
      reserved: { tokens: 100, cost_microusd: 312 },
      provider_request_id: 'X-dup',
      error_code: 'err',
    };
    const entryResB = {
      ...entryResA,
      reserved: { tokens: 200, cost_microusd: 900 },
    };
    ledger.setLedgerListMode({
      kind: 'enabled',
      overrideResponse: { tenant_id: TENANT_UUID, entries: [entryResA, entryResB] },
    });
    const dupResLookup = await client.findLedgerEntryByReservation(
      resId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(dupResLookup.status, 'lookup_failed', 'Duplicate entries with reserved 100/312 vs 200/900 must return lookup_failed');
    assert.equal(dupResLookup.errorCode, 'ledger_lookup_contradictory_entries');

    // Also reject single entry with internally conflicting `reserved` vs `reserved_tokens`/`reserved_microusd`!
    ledger.setLedgerListMode({
      kind: 'enabled',
      overrideResponse: {
        tenant_id: TENANT_UUID,
        entries: [{ ...entryResA, reserved_tokens: 200, reserved_microusd: 900 }],
      },
    });
    const internalResConflict = await client.findLedgerEntryByReservation(
      resId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(internalResConflict.status, 'lookup_failed');
    assert.equal(internalResConflict.errorCode, 'ledger_lookup_corrupt_entry');
    ledger.setLedgerListMode({ kind: 'enabled' });
  }

  // --- 21e. P2-2: Reject terminal `ledger_entry_id` mismatch (L2 vs immutable PG L) ---
  {
    const resId = await seedDispatched('p2-2-ledger-id-immutability');
    const actual88 = { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 };

    // First settle cleanly to immutable PG row with ledger_entry_id = L
    const first = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: actual88,
      providerRequestId: 'X-imm',
      errorCode: 'stream_abort',
    });
    const ledgerEntryIdL = first.ledgerEntryId!;
    assert.ok(ledgerEntryIdL);
    const pgL = await inspectPg(resId);
    assert.equal(pgL?.status, 'settled');
    assert.equal(pgL?.ledger_entry_id, ledgerEntryIdL);

    // Replayed reconcile returning different ledger_entry_id = L2 for identical failed 17/23/88 MUST throw fail-closed!
    const ledgerEntryIdL2 = `le_mismatch_L2_${randomUUID().slice(0, 8)}`;
    ledger.setReconcileMode({
      kind: 'override_response_once',
      remaining: 1,
      payload: {
        ledger_entry_id: ledgerEntryIdL2,
        reservation_id: resId,
        status: 'settled',
        outcome: 'failed',
        replayed: true,
        settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
        released: { tokens: 60, cost_microusd: 224 },
        reserved_held: 0,
        actual_settled: 88,
      },
    });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed',
        actual: actual88,
        providerRequestId: 'X-imm',
        errorCode: 'stream_abort',
      }),
      (err: { code?: string; details?: { reason?: string; persistedLedgerEntryId?: string; returnedLedgerEntryId?: string } }) =>
        err.code === 'CONFLICT'
        && err.details?.reason === 'ledger_entry_id_mismatch'
        && err.details?.persistedLedgerEntryId === ledgerEntryIdL
        && err.details?.returnedLedgerEntryId === ledgerEntryIdL2,
      'Replayed reconcile with mismatched ledger_entry_id L2 vs PG L must fail closed',
    );
    // PG must remain untouched with L!
    const pgAfterL2 = await inspectPg(resId);
    assert.equal(pgAfterL2?.status, 'settled');
    assert.equal(pgAfterL2?.ledger_entry_id, ledgerEntryIdL);

    // Positive control: identical replay returning exact matching L succeeds cleanly!
    ledger.setReconcileMode({ kind: 'ok' });
    const replayOk = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: actual88,
      providerRequestId: 'X-imm',
      errorCode: 'stream_abort',
    });
    assert.equal(replayOk.ledgerEntryId, ledgerEntryIdL);
    assert.equal(replayOk.reconciliation?.replayed, true);
  }
});

test('22. Round-13 P1/P2 regressions (compiled dist/engine + PG17): authoritative GET verification on outcome_unknown terminal replay + zero post-dispatch unsent, non-terminal settlement evidence rejection, clamped/shrinking offset exhaustion, incomplete reserve-replay mirror hydration, session.succeed PG CHECK fallback L2 rejection, wire provider_request_id enforcement, and reserved/held/released accounting validation', async t => {
  const distRoot = resolve('dist/engine');
  if (!existsSync(resolve(distRoot, 'packages/runtime/model-egress.js'))) {
    t.skip('dist/engine not built');
    return;
  }
  const distDbMod = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/database.js')).href) as typeof import('../packages/runtime/database.js');
  const { initializeDatabase } = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/schema.js')).href) as typeof import('../packages/runtime/schema.js');
  const distUpgradeMod = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/upgrade.js')).href) as typeof import('../packages/runtime/upgrade.js');
  const distLedgerMod = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/agents-budget-ledger.js')).href) as typeof import('../packages/runtime/agents-budget-ledger.js');
  const distEgressMod = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/model-egress.js')).href) as typeof import('../packages/runtime/model-egress.js');

  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');

  const schema = `eigos_f2_r13_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const adminDb = new distDbMod.Database(url, schema);
  t.after(async () => {
    try {
      await adminDb.query(`DROP SCHEMA IF EXISTS ${adminDb.schema} CASCADE`);
    } finally {
      await adminDb.close();
    }
  });
  await initializeDatabase(adminDb);
  await distUpgradeMod.upgradePublicationStorage(adminDb, { mode: 'online' });

  const ledger = await startMockAgentsLedger(t);
  const makeFreshGw = (targetDb = adminDb) => {
    const client = new distLedgerMod.AgentsBudgetLedgerClient({
      baseUrl: ledger.baseUrl,
      authToken: 'r13-test-token',
      tenantId: TENANT_UUID,
      timeoutMs: 2_500,
      reconcileMaxRetries: 0,
    });
    const gw = new distEgressMod.ModelEgressGateway({
      db: targetDb,
      ledger: client,
      reconcileTimeoutMs: 2_500,
    });
    return { client, gw };
  };

  const inspectPg = async (reservationId: string, targetDb = adminDb) => {
    const res = await targetDb.query<{
      status: string;
      outcome: string | null;
      reconcile_pending: boolean;
      actual_input_tokens: string | null;
      actual_output_tokens: string | null;
      actual_cost_microusd: string | null;
      reserved_tokens: string | null;
      reserved_cost_microusd: string | null;
      ledger_entry_id: string | null;
      provider_request_id: string | null;
      provider_request_id_bound: boolean;
      provider_request_id_claim_token: string | null;
    }>(
      `SELECT status, outcome, reconcile_pending, actual_input_tokens, actual_output_tokens,
              actual_cost_microusd, reserved_tokens, reserved_cost_microusd, ledger_entry_id,
              provider_request_id, provider_request_id_bound, provider_request_id_claim_token
         FROM ${targetDb.schema}.model_egress_reconciliations
        WHERE reservation_id = $1`,
      [reservationId],
    );
    return res.rows[0] ?? null;
  };

  const seedDispatched = async (tag: string, targetDb = adminDb) => {
    ledger.setMode({ kind: 'allow' });
    ledger.setDispatchMode({ kind: 'ok' });
    ledger.setReconcileMode({ kind: 'ok' });
    ledger.setReservationGetMode({ kind: 'enabled' });
    ledger.setLedgerListMode({ kind: 'enabled' });
    const { gw } = makeFreshGw(targetDb);
    const idempotencyKey = `r13-${tag}-${randomUUID()}`;
    const session = await gw.begin({
      route: 'compute_registry',
      provider: 'mock',
      model: 'llm',
      owner: principal.owner,
      tenantId: TENANT_UUID,
      idempotencyKey,
      estimate: { input_tokens: 60, max_output_tokens: 40, estimated_cost_microusd: 312 },
    });
    await session.markDispatching();
    const resId = session.reservation!.reservation_id;
    await session.release();
    return { resId, idempotencyKey };
  };

  const makeDummy = (idx: number) => ({
    ledger_entry_id: `le_r13_dummy_${String(idx).padStart(4, '0')}`,
    reservation_id: `res_r13_dummy_${String(idx).padStart(4, '0')}`,
    tenant_id: TENANT_UUID,
    outcome: 'succeeded',
    settled: { input_tokens: 1, output_tokens: 1, total_tokens: 2, actual_cost_microusd: 1 },
    reserved: { tokens: 10, cost_microusd: 10 },
    provider_request_id: `dummy-r13-${idx}`,
    error_code: null,
  });

  // --- 22a. P1-1: Authoritative GET verification for changed outcome on outcome_unknown replay & zero post-dispatch unsent ---
  {
    const { resId } = await seedDispatched('p1-1-unknown-replay');
    const hold = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'outcome_unknown',
      providerRequestId: 'X-p1-1',
    });
    assert.equal(hold.ledgerStatus, 'held_unknown');

    // 1. replayed:true claiming post-dispatch `unsent` 0/0/0 MUST be rejected fail-closed!
    ledger.setReconcileMode({
      kind: 'override_response_once',
      remaining: 1,
      payload: {
        ledger_entry_id: 'le_illegal_unsent',
        reservation_id: resId,
        status: 'released',
        outcome: 'unsent',
        replayed: true,
        settled: { input_tokens: 0, output_tokens: 0, total_tokens: 0, actual_cost_microusd: 0 },
        released: { tokens: 100, cost_microusd: 312 },
        held: { tokens: 0, cost_microusd: 0 },
        reserved_held: 0,
        actual_settled: 0,
      },
    });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'outcome_unknown',
      }),
      (err: { code?: string; details?: { reason?: string } }) =>
        err.code === 'CONFLICT' && err.details?.reason === 'dispatched_unsent_forbidden',
    );
    const pgAfterUnsent = await inspectPg(resId);
    assert.equal(pgAfterUnsent?.status, 'held_unknown');
    assert.equal(pgAfterUnsent?.reconcile_pending, true);
    assert.equal(pgAfterUnsent?.ledger_entry_id, null);

    // 2. replayed:true claiming `failed_unbilled` 0/0/0 while GET /reservations/{id} still reports `held_unknown` -> MUST fail closed!
    ledger.setReconcileMode({
      kind: 'override_response_once',
      remaining: 1,
      payload: {
        ledger_entry_id: 'le_unverified_unbilled',
        reservation_id: resId,
        status: 'released',
        outcome: 'failed_unbilled',
        replayed: true,
        settled: { input_tokens: 0, output_tokens: 0, total_tokens: 0, actual_cost_microusd: 0 },
        released: { tokens: 100, cost_microusd: 312 },
        held: { tokens: 0, cost_microusd: 0 },
        reserved_held: 0,
        actual_settled: 0,
      },
    });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'outcome_unknown',
      }),
      (err: { details?: { reason?: string } }) => err.details?.reason === 'ledger_malformed_response',
    );
    const pgAfterUnverified = await inspectPg(resId);
    assert.equal(pgAfterUnverified?.status, 'held_unknown', 'Unverified failed_unbilled replay MUST keep PG held_unknown');
    assert.equal(pgAfterUnverified?.reconcile_pending, true);
    assert.equal(pgAfterUnverified?.ledger_entry_id, null);

    // 3. GET /reservations/{id} with non-null dispatched_at + settled_outcome=unsent MUST return lookup_failed!
    ledger.setReservationGetMode({
      kind: 'enabled',
      overrideResponse: {
        reservation_id: resId,
        tenant_id: TENANT_UUID,
        status: 'released',
        settled_outcome: 'unsent',
        ledger_entry_id: 'le_bad_post_dispatch_unsent',
        provider_request_id: 'X-p1-1',
        provider_request_id_bound: true,
        dispatched_at: new Date().toISOString(),
        actual_input_tokens: 0,
        actual_output_tokens: 0,
        actual_cost_microusd: 0,
      },
    });
    const badUnsentSnap = await makeFreshGw().client.getReservationById(TENANT_UUID, resId);
    assert.equal(badUnsentSnap.status, 'lookup_failed');
    ledger.setReservationGetMode({ kind: 'enabled' });

    // 4. Positive control: authoritative GET confirms terminal settled failed 17/23/88 -> outcome_unknown refresh heals PG cleanly!
    const { client } = makeFreshGw();
    const realSettled = await client.reconcile(
      resId,
      {
        outcome: 'failed',
        actual: { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 },
        provider_request_id: 'X-p1-1',
        error_code: 'stream_abort',
      },
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    ledger.setReconcileMode({
      kind: 'override_response_once',
      remaining: 1,
      payload: {
        ledger_entry_id: realSettled.ledger_entry_id,
        reservation_id: resId,
        status: 'settled',
        outcome: 'failed',
        replayed: true,
        settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
        released: { tokens: 60, cost_microusd: 224 },
        held: { tokens: 0, cost_microusd: 0 },
        reserved_held: 0,
        actual_settled: 88,
      },
    });
    const verifiedRefresh = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'outcome_unknown',
    });
    assert.equal(verifiedRefresh.ledgerStatus, 'settled');
    assert.equal(verifiedRefresh.ledgerEntryId, realSettled.ledger_entry_id);
    const pgVerified = await inspectPg(resId);
    assert.equal(pgVerified?.status, 'settled');
    assert.equal(pgVerified?.reconcile_pending, false);
    assert.equal(pgVerified?.ledger_entry_id, realSettled.ledger_entry_id);
  }

  // --- 22b. P1-2: Reject nested/inline `settlement` evidence on non-terminal holds before ANY claim change ---
  {
    const { resId } = await seedDispatched('p1-2-nested-settlement');
    ledger.setReconcileMode({ kind: 'drop_after_commit' });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'outcome_unknown',
        providerRequestId: 'X-nested',
      }),
    );
    ledger.setReconcileMode({ kind: 'ok' });
    const pgDropped = await inspectPg(resId);
    const claimToken = pgDropped!.provider_request_id_claim_token!;
    assert.equal(pgDropped?.provider_request_id, 'X-nested');
    assert.ok(claimToken);

    const nestedSettlementPayloads = [
      {
        label: 'nested settlement.settled 17/23/88',
        settlement: { settled: { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 } },
      },
      {
        label: 'inline settlement 17/23/88',
        settlement: { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 },
      },
      {
        label: 'nested settlement.ledger_entry_id',
        settlement: { ledger_entry_id: 'le_hidden' },
      },
    ];

    ledger.setLedgerListMode({ kind: 'http_error', status: 404 });
    for (const tc of nestedSettlementPayloads) {
      ledger.setReservationGetMode({
        kind: 'enabled',
        overrideResponse: {
          reservation_id: resId,
          tenant_id: TENANT_UUID,
          status: 'held_unknown',
          provider_request_id_bound: false,
          provider_request_id: null,
          settlement: tc.settlement,
        },
      });
      const snap = await makeFreshGw().client.getReservationById(TENANT_UUID, resId);
      assert.equal(snap.status, 'lookup_failed', `GET ${tc.label} must return lookup_failed`);

      // Trigger an actual server 409 using exact sealed `X-nested` so the request reaches the server,
      // runs authoritative GET recovery, and rejects nested/inline settlement without CAS-clearing X-nested!
      ledger.setReconcileMode({
        kind: 'http_error',
        status: 409,
      });
      const getsBeforeNested409 = ledger.reservationGetRequests.length;
      await assert.rejects(
        makeFreshGw().gw.reconcileReservation({
          reservationId: resId,
          owner: principal.owner,
          authorizedOverride: true,
          outcome: 'failed',
          actual: { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 },
          providerRequestId: 'X-nested',
        }),
        (err: { code?: string }) => err.code === 'CONFLICT',
      );
      ledger.setReconcileMode({ kind: 'ok' });
      assert.ok(
        ledger.reservationGetRequests.length > getsBeforeNested409,
        `GET ${tc.label} must actually be queried during server 409 recovery`,
      );
      const pgStill = await inspectPg(resId);
      assert.equal(pgStill?.provider_request_id, 'X-nested', `GET ${tc.label} MUST preserve X-nested`);
      assert.equal(pgStill?.provider_request_id_claim_token, claimToken, `GET ${tc.label} MUST preserve claim_token`);

      // Also verify POST /reconcile non-terminal hold carrying nested/inline settlement is rejected!
      ledger.setReconcileMode({
        kind: 'override_response_once',
        remaining: 1,
        payload: {
          ledger_entry_id: null,
          reservation_id: resId,
          status: 'held_unknown',
          outcome: 'outcome_unknown',
          replayed: true,
          held: { tokens: 100, cost_microusd: 312 },
          settlement: tc.settlement,
        },
      });
      await assert.rejects(
        makeFreshGw().gw.reconcileReservation({
          reservationId: resId,
          owner: principal.owner,
          authorizedOverride: true,
          outcome: 'outcome_unknown',
        }),
        (err: { details?: { reason?: string } }) => err.details?.reason === 'ledger_malformed_response',
        `POST ${tc.label} must fail closed`,
      );
    }
    ledger.setReconcileMode({ kind: 'ok' });
    ledger.setReservationGetMode({ kind: 'enabled' });
    ledger.setLedgerListMode({ kind: 'enabled' });
  }

  // --- 22c. P1-3: Clamped page-size-1 and shrinking (200 -> 100 -> 1) offset pagination MUST scan until explicit exhaustion ---
  {
    const { client } = makeFreshGw();
    const resId = `res_r13_p1_3_${randomUUID()}`;
    const validX = {
      ledger_entry_id: 'le_r13_x',
      reservation_id: resId,
      tenant_id: TENANT_UUID,
      outcome: 'failed',
      settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
      reserved: { tokens: 100, cost_microusd: 312 },
      provider_request_id: 'X',
      error_code: 'err',
    };
    const conflictY = {
      ...validX,
      ledger_entry_id: 'le_r13_y',
      provider_request_id: 'Y',
    };

    // 1. Clamped page size 1: offset=0 returns [validX], offset=1 returns [conflictY] -> MUST fetch offset=1 and return lookup_failed!
    ledger.ledgerListRequests.length = 0;
    ledger.setLedgerListMode({
      kind: 'enabled',
      overrideHandler: parsedUrl => {
        const offset = Number(parsedUrl.searchParams.get('offset') ?? '0') || 0;
        if (offset === 0) return { tenant_id: TENANT_UUID, entries: [validX] };
        if (offset === 1) return { tenant_id: TENANT_UUID, entries: [conflictY] };
        return { tenant_id: TENANT_UUID, entries: [] };
      },
    });
    const clamped1 = await client.findLedgerEntryByReservation(
      resId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(clamped1.status, 'lookup_failed', 'Clamped page-size-1 MUST scan offset=1 and catch conflict Y');
    assert.equal(clamped1.errorCode, 'ledger_lookup_contradictory_entries');
    assert.equal(ledger.ledgerListRequests.length, 2);

    // 2. Shrinking pages (200 -> 100 -> 1): offset=0 [200 dummies], offset=200 [99 dummies + validX], offset=300 [conflictY] -> MUST scan offset=300!
    ledger.ledgerListRequests.length = 0;
    const p0Dummies = Array.from({ length: 200 }, (_, i) => makeDummy(i));
    const p1Shrink = [...Array.from({ length: 99 }, (_, i) => makeDummy(200 + i)), validX];
    ledger.setLedgerListMode({
      kind: 'enabled',
      overrideHandler: parsedUrl => {
        const offset = Number(parsedUrl.searchParams.get('offset') ?? '0') || 0;
        if (offset === 0) return { tenant_id: TENANT_UUID, entries: p0Dummies };
        if (offset === 200) return { tenant_id: TENANT_UUID, entries: p1Shrink };
        if (offset === 300) return { tenant_id: TENANT_UUID, entries: [conflictY] };
        return { tenant_id: TENANT_UUID, entries: [] };
      },
    });
    const shrinking = await client.findLedgerEntryByReservation(
      resId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(shrinking.status, 'lookup_failed', 'Shrinking pages (200 -> 100) MUST NOT stop early before offset=300');
    assert.equal(shrinking.errorCode, 'ledger_lookup_contradictory_entries');
    assert.equal(ledger.ledgerListRequests.length, 3);

    // 3. Positive exhaustion control: offset=0 [validX], offset=1 [] -> returns found!
    ledger.ledgerListRequests.length = 0;
    ledger.setLedgerListMode({
      kind: 'enabled',
      overrideHandler: parsedUrl => {
        const offset = Number(parsedUrl.searchParams.get('offset') ?? '0') || 0;
        return { tenant_id: TENANT_UUID, entries: offset === 0 ? [validX] : [] };
      },
    });
    const exhaustedOk = await client.findLedgerEntryByReservation(
      resId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(exhaustedOk.status, 'found');
    assert.equal(exhaustedOk.entry.ledger_entry_id, 'le_r13_x');
    assert.equal(ledger.ledgerListRequests.length, 2);
    ledger.setLedgerListMode({ kind: 'enabled' });
  }

  // --- 22d. P2-1 Regression Fix: Incomplete `settled` mirror from `reserve` replay hydrates cleanly on `failed_unbilled` 0/0/0 ---
  {
    const { resId, idempotencyKey } = await seedDispatched('p2-1-mirror-hydrate');
    // Settle on ledger as failed_unbilled 0/0/0 (mock returns status='settled', matching real Agents 6cbcc708!)
    const settledOnLedger = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed_unbilled',
      actual: { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
      providerRequestId: 'X-unbilled',
      errorCode: 'provider_pre_exec_reject',
    });
    assert.equal(settledOnLedger.ledgerStatus, 'released');

    // Now simulate a fresh PG schema encountering a replayed `reserve` (`status: 'settled'`) -> writes incomplete PG mirror!
    const mirrorSchema = `eigos_f2_r13m_${randomUUID().replaceAll('-', '').slice(0, 10)}`;
    const mirrorDb = new distDbMod.Database(url, mirrorSchema);
    t.after(async () => {
      try {
        await mirrorDb.query(`DROP SCHEMA IF EXISTS ${mirrorDb.schema} CASCADE`);
      } finally {
        await mirrorDb.close();
      }
    });
    await initializeDatabase(mirrorDb);
    await distUpgradeMod.upgradePublicationStorage(mirrorDb, { mode: 'online' });

    await assert.rejects(
      makeFreshGw(mirrorDb).gw.begin({
        route: 'compute_registry',
        provider: 'mock',
        model: 'llm',
        owner: principal.owner,
        tenantId: TENANT_UUID,
        idempotencyKey,
        estimate: { input_tokens: 60, max_output_tokens: 40, estimated_cost_microusd: 312 },
      }),
      (err: { code?: string }) => err.code === 'OUTCOME_UNKNOWN',
    );
    const mirrorBefore = await inspectPg(resId, mirrorDb);
    assert.equal(mirrorBefore?.status, 'settled');
    assert.equal(mirrorBefore?.outcome, null);
    assert.equal(mirrorBefore?.ledger_entry_id, null);
    assert.equal(mirrorBefore?.actual_input_tokens, null);
    assert.equal(mirrorBefore?.provider_request_id_bound, false);

    // Subsequent authorized failed_unbilled replay MUST hydrate cleanly (NO reconcile_facts_immutable)!
    const hydrated = await makeFreshGw(mirrorDb).gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed_unbilled',
      actual: { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
      providerRequestId: 'X-unbilled',
      errorCode: 'provider_pre_exec_reject',
    });
    assert.equal(hydrated.ledgerStatus, 'released');
    assert.equal(hydrated.outcome, 'failed_unbilled');
    assert.equal(hydrated.ledgerEntryId, settledOnLedger.ledgerEntryId);
    const mirrorAfter = await inspectPg(resId, mirrorDb);
    assert.equal(mirrorAfter?.status, 'released', 'Hydrated incomplete mirror must update to normalized status=released');
    assert.equal(mirrorAfter?.outcome, 'failed_unbilled');
    assert.equal(mirrorAfter?.ledger_entry_id, settledOnLedger.ledgerEntryId);
    assert.equal(Number(mirrorAfter?.actual_cost_microusd), 0);
    assert.equal(mirrorAfter?.provider_request_id, 'X-unbilled');
    assert.equal(mirrorAfter?.provider_request_id_bound, true);
    assert.equal(mirrorAfter?.reconcile_pending, false);

    // Once hydrated, immutability MUST hold against conflicting outcome!
    await assert.rejects(
      makeFreshGw(mirrorDb).gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed',
        actual: { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 },
        providerRequestId: 'X-unbilled',
      }),
      (err: { code?: string; details?: { reason?: string } }) =>
        err.code === 'CONFLICT' && err.details?.reason === 'reconcile_facts_immutable',
    );
  }

  // --- 22e. P2-2: session.succeed / PG CHECK fallback MUST re-read PG and reject L2 !== L ---
  {
    ledger.setMode({ kind: 'allow' });
    ledger.setDispatchMode({ kind: 'ok' });
    ledger.setReconcileMode({ kind: 'ok' });
    const { gw } = makeFreshGw();
    const session = await gw.begin({
      route: 'compute_registry',
      provider: 'mock',
      model: 'llm',
      owner: principal.owner,
      tenantId: TENANT_UUID,
      idempotencyKey: `r13-p2-2-check-${randomUUID()}`,
      estimate: { input_tokens: 60, max_output_tokens: 40, estimated_cost_microusd: 312 },
    });
    await session.markDispatching();
    const resId = session.reservation!.reservation_id;

    // Simulate concurrent settlement committing L into PG AND a CHECK constraint rejecting L2!
    const ledgerEntryL = `le_concurrent_L_${randomUUID().slice(0, 8)}`;
    const ledgerEntryL2 = `le_bad_L2_${randomUUID().slice(0, 8)}`;
    await adminDb.query(
      `UPDATE ${adminDb.schema}.model_egress_reconciliations
          SET status = 'settled',
              outcome = 'succeeded',
              reconcile_pending = false,
              actual_input_tokens = 17,
              actual_output_tokens = 23,
              actual_cost_microusd = 88,
              ledger_entry_id = $2,
              provider_request_id = 'X-p2-2',
              provider_request_id_bound = true,
              provider_request_id_claim_token = NULL
        WHERE reservation_id = $1`,
      [resId, ledgerEntryL],
    );
    await adminDb.query(
      `ALTER TABLE ${adminDb.schema}.model_egress_reconciliations
         ADD CONSTRAINT r13_reject_l2_chk CHECK (ledger_entry_id IS DISTINCT FROM '${ledgerEntryL2}')`,
    );
    try {
      ledger.setReconcileMode({
        kind: 'override_response_once',
        remaining: 1,
        payload: {
          ledger_entry_id: ledgerEntryL2,
          reservation_id: resId,
          status: 'settled',
          outcome: 'succeeded',
          replayed: true,
          settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
          released: { tokens: 60, cost_microusd: 224 },
          held: { tokens: 0, cost_microusd: 0 },
          reserved_held: 0,
          actual_settled: 88,
        },
      });
      await assert.rejects(
        session.succeed({
          input_tokens: 17,
          output_tokens: 23,
          actual_cost_microusd: 88,
          providerRequestId: 'X-p2-2',
        }),
        (err: { code?: string; details?: { reason?: string; persistedLedgerEntryId?: string; returnedLedgerEntryId?: string } }) =>
          err.code === 'CONFLICT'
          && err.details?.reason === 'ledger_entry_id_mismatch'
          && err.details?.persistedLedgerEntryId === ledgerEntryL
          && err.details?.returnedLedgerEntryId === ledgerEntryL2,
        'session.succeed PG CHECK fallback MUST reject mismatched L2 vs PG L',
      );
      const pgAfter = await inspectPg(resId);
      assert.equal(pgAfter?.ledger_entry_id, ledgerEntryL);
    } finally {
      await adminDb.query(
        `ALTER TABLE ${adminDb.schema}.model_egress_reconciliations DROP CONSTRAINT IF EXISTS r13_reject_l2_chk`,
      );
      await session.release();
      ledger.setReconcileMode({ kind: 'ok' });
    }
  }

  // --- 22f. P2-3: Compare EVERY supplied wire `provider_request_id` against sealed PG on terminal POST & replay ---
  {
    const actual88 = { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 };
    const { resId } = await seedDispatched('p2-3-wire-pid');

    // First terminal POST for X receiving wire provider_request_id='Y' (and explicit null) -> MUST fail closed!
    for (const badWirePid of ['Y-spoof', null] as const) {
      ledger.setReconcileMode({
        kind: 'override_response_once',
        remaining: 1,
        payload: {
          ledger_entry_id: 'le_wire_pid_bad',
          reservation_id: resId,
          status: 'settled',
          outcome: 'failed',
          replayed: false,
          provider_request_id: badWirePid,
          settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
          released: { tokens: 60, cost_microusd: 224 },
          held: { tokens: 0, cost_microusd: 0 },
          reserved_held: 0,
          actual_settled: 88,
        },
      });
      await assert.rejects(
        makeFreshGw().gw.reconcileReservation({
          reservationId: resId,
          owner: principal.owner,
          authorizedOverride: true,
          outcome: 'failed',
          actual: actual88,
          providerRequestId: 'X-sealed',
          errorCode: 'err',
        }),
        (err: { code?: string; details?: { reason?: string } }) =>
          err.code === 'CONFLICT' && err.details?.reason === 'provider_request_id_mismatch',
        `First terminal POST returning wire provider_request_id=${String(badWirePid)} against X-sealed must fail closed`,
      );
      const pgCheck = await inspectPg(resId);
      assert.equal(pgCheck?.reconcile_pending, true);
      assert.equal(pgCheck?.ledger_entry_id, null);
    }

    // Valid settlement commits X-sealed
    ledger.setReconcileMode({ kind: 'ok' });
    const settled = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: actual88,
      providerRequestId: 'X-sealed',
      errorCode: 'err',
    });
    assert.equal(settled.ledgerStatus, 'settled');

    // Replay returning wire provider_request_id='Y-replay' against sealed X-sealed -> MUST fail closed!
    ledger.setReconcileMode({
      kind: 'override_response_once',
      remaining: 1,
      payload: {
        ledger_entry_id: settled.ledgerEntryId,
        reservation_id: resId,
        status: 'settled',
        outcome: 'failed',
        replayed: true,
        provider_request_id: 'Y-replay',
        settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
        released: { tokens: 60, cost_microusd: 224 },
        held: { tokens: 0, cost_microusd: 0 },
        reserved_held: 0,
        actual_settled: 88,
      },
    });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: resId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed',
        actual: actual88,
        providerRequestId: 'X-sealed',
        errorCode: 'err',
      }),
      (err: { code?: string; details?: { reason?: string } }) =>
        err.code === 'CONFLICT' && err.details?.reason === 'provider_request_id_mismatch',
      'Replay returning wire provider_request_id=Y against sealed PG X must fail closed',
    );
    const pgStillX = await inspectPg(resId);
    assert.equal(pgStillX?.provider_request_id, 'X-sealed');
    ledger.setReconcileMode({ kind: 'ok' });
  }

  // --- 22g. P2-4: Validate supplied `reserved`, `held`, and `released` accounting amounts against PG ---
  {
    const actual88 = { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 };
    const { resId } = await seedDispatched('p2-4-accounting');
    const pgInit = await inspectPg(resId);
    assert.equal(Number(pgInit?.reserved_tokens), 100);
    assert.equal(Number(pgInit?.reserved_cost_microusd), 312);

    const badAccountingPayloads: Array<{ label: string; payload: Record<string, unknown> }> = [
      {
        label: 'non-zero terminal held 100/312',
        payload: {
          ledger_entry_id: 'le_acct_held',
          reservation_id: resId,
          status: 'settled',
          outcome: 'failed',
          replayed: false,
          settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
          released: { tokens: 60, cost_microusd: 224 },
          held: { tokens: 100, cost_microusd: 312 },
          reserved_held: 0,
          actual_settled: 88,
        },
      },
      {
        label: 'full released 100/312 on failed 17/23/88 (expected 60/224)',
        payload: {
          ledger_entry_id: 'le_acct_rel',
          reservation_id: resId,
          status: 'settled',
          outcome: 'failed',
          replayed: false,
          settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
          released: { tokens: 100, cost_microusd: 312 },
          held: { tokens: 0, cost_microusd: 0 },
          reserved_held: 0,
          actual_settled: 88,
        },
      },
      {
        label: 'wire reserved 200/900 disagreeing with PG 100/312',
        payload: {
          ledger_entry_id: 'le_acct_res',
          reservation_id: resId,
          status: 'settled',
          outcome: 'failed',
          replayed: false,
          reserved: { tokens: 200, cost_microusd: 900 },
          settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
          released: { tokens: 160, cost_microusd: 812 },
          held: { tokens: 0, cost_microusd: 0 },
          reserved_held: 0,
          actual_settled: 88,
        },
      },
    ];

    for (const tc of badAccountingPayloads) {
      ledger.setReconcileMode({ kind: 'override_response_once', remaining: 1, payload: tc.payload });
      await assert.rejects(
        makeFreshGw().gw.reconcileReservation({
          reservationId: resId,
          owner: principal.owner,
          authorizedOverride: true,
          outcome: 'failed',
          actual: actual88,
          providerRequestId: 'X-acct',
          errorCode: 'err',
        }),
        (err: { details?: { reason?: string } }) => err.details?.reason === 'ledger_malformed_response',
        `POST ${tc.label} must fail closed`,
      );
      const pgStill = await inspectPg(resId);
      assert.equal(pgStill?.reconcile_pending, true, `POST ${tc.label}: PG must remain non-terminal`);
      assert.equal(pgStill?.ledger_entry_id, null);
    }

    // Valid failed 17/23/88 with exact released 60/224 & held 0/0 succeeds cleanly!
    ledger.setReconcileMode({ kind: 'ok' });
    const okAcct = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: actual88,
      providerRequestId: 'X-acct',
      errorCode: 'err',
    });
    assert.equal(okAcct.ledgerStatus, 'settled');
    assert.deepEqual(okAcct.reconciliation?.released, { tokens: 60, cost_microusd: 224 });

    // Overage control (settled 150/0/500 > reserved 100/312 -> released MUST be 0/0, non-zero rejected!)
    const { resId: overResId } = await seedDispatched('p2-4-overage');
    const overActual = { input_tokens: 150, output_tokens: 0, actual_cost_microusd: 500 };
    ledger.setReconcileMode({
      kind: 'override_response_once',
      remaining: 1,
      payload: {
        ledger_entry_id: 'le_over_bad_rel',
        reservation_id: overResId,
        status: 'settled',
        outcome: 'failed',
        replayed: false,
        settled: { input_tokens: 150, output_tokens: 0, total_tokens: 150, actual_cost_microusd: 500 },
        released: { tokens: 1, cost_microusd: 0 },
        held: { tokens: 0, cost_microusd: 0 },
        reserved_held: 0,
        actual_settled: 500,
      },
    });
    await assert.rejects(
      makeFreshGw().gw.reconcileReservation({
        reservationId: overResId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed',
        actual: overActual,
        providerRequestId: 'X-over',
      }),
      (err: { details?: { reason?: string } }) => err.details?.reason === 'ledger_malformed_response',
    );
    ledger.setReconcileMode({ kind: 'ok' });
    const overOk = await makeFreshGw().gw.reconcileReservation({
      reservationId: overResId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: overActual,
      providerRequestId: 'X-over',
    });
    assert.equal(overOk.ledgerStatus, 'settled');
    assert.deepEqual(overOk.reconciliation?.released, { tokens: 0, cost_microusd: 0 });
  }
});

test('23. Round-14 P1/P2 regressions (compiled dist/engine + PG17): unified session.fail/cancel authoritative GET gate, atomic terminal CAS under concurrent session.succeed vs refresh GET, pre-forward & commit provider_request_id enforcement, parent & fresh incomplete mirror hydration without premature NULL sealing, duplicate ledger released/held validation, PG CHECK metadata fallback stays pending & repairable, and incomplete mirror CHECK no-op fails closed', async t => {
  const distRoot = resolve('dist/engine');
  const distDbMod = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/database.js')).href) as typeof import('../packages/runtime/database.js');
  const { initializeDatabase } = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/schema.js')).href) as typeof import('../packages/runtime/schema.js');
  const distUpgradeMod = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/upgrade.js')).href) as typeof import('../packages/runtime/upgrade.js');
  const distLedgerMod = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/agents-budget-ledger.js')).href) as typeof import('../packages/runtime/agents-budget-ledger.js');
  const distEgressMod = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/model-egress.js')).href) as typeof import('../packages/runtime/model-egress.js');

  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');

  const schema = `eigos_f2_r14_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const adminDb = new distDbMod.Database(url, schema);
  t.after(async () => {
    try {
      await adminDb.query(`DROP SCHEMA IF EXISTS ${adminDb.schema} CASCADE`);
    } finally {
      await adminDb.close();
    }
  });
  await initializeDatabase(adminDb);
  await distUpgradeMod.upgradePublicationStorage(adminDb, { mode: 'online' });

  const ledger = await startMockAgentsLedger(t);

  const makeFreshGw = (targetDb = adminDb) => {
    const client = new distLedgerMod.AgentsBudgetLedgerClient({
      baseUrl: ledger.baseUrl,
      authToken: DEV_TOKEN,
      tenantId: TENANT_UUID,
      timeoutMs: 8_000,
      reconcileMaxRetries: 0,
    });
    return {
      client,
      gw: new distEgressMod.ModelEgressGateway({
        db: targetDb,
        ledger: client,
        reconcileTimeoutMs: 8_000,
      }),
    };
  };

  type PgRow = {
    status: string;
    outcome: string | null;
    reconcile_pending: boolean;
    actual_input_tokens: number | null;
    actual_output_tokens: number | null;
    actual_cost_microusd: number | null;
    reserved_tokens: number | null;
    reserved_cost_microusd: number | null;
    ledger_entry_id: string | null;
    provider_request_id: string | null;
    provider_request_id_bound: boolean;
    provider_request_id_claim_token: string | null;
    error_code: string | null;
  };
  const inspectPg = async (resId: string, targetDb = adminDb): Promise<PgRow | null> => {
    const { rows } = await targetDb.query<PgRow>(
      `SELECT status, outcome, reconcile_pending, actual_input_tokens, actual_output_tokens, actual_cost_microusd,
              reserved_tokens, reserved_cost_microusd, ledger_entry_id, provider_request_id,
              provider_request_id_bound, provider_request_id_claim_token, error_code
         FROM ${targetDb.schema}.model_egress_reconciliations
        WHERE reservation_id = $1`,
      [resId],
    );
    return rows[0] ?? null;
  };

  const openDispatchedSession = async (tag: string, targetDb = adminDb) => {
    const { gw, client } = makeFreshGw(targetDb);
    const idempotencyKey = `r14-${tag}-${randomUUID()}`;
    const session = await gw.begin({
      route: 'compute_registry',
      provider: 'mock',
      model: 'llm',
      owner: principal.owner,
      tenantId: TENANT_UUID,
      idempotencyKey,
      estimate: { input_tokens: 60, max_output_tokens: 40, estimated_cost_microusd: 312 },
    });
    await session.markDispatching();
    return { gw, client, session, resId: session.reservation!.reservation_id, idempotencyKey };
  };

  const actual88 = { input_tokens: 17, output_tokens: 23, actual_cost_microusd: 88 };

  // --- 23a. P1-1: Dispatched session.fail & session.cancel share the authoritative GET verification gate ---
  for (const mode of ['fail', 'cancel'] as const) {
    const { session, resId } = await openDispatchedSession(`p1-1-session-${mode}`);
    // Server snapshot is still held_unknown, while POST /reconcile maliciously replies replayed:true failed_unbilled 0/0/0!
    ledger.setReservationGetMode({
      kind: 'enabled',
      overrideResponse: {
        reservation_id: resId,
        tenant_id: TENANT_UUID,
        status: 'held_unknown',
        provider_request_id: null,
        provider_request_id_bound: false,
        reserved_tokens: 100,
        reserved_cost_microusd: 312,
      },
    });
    ledger.setReconcileMode({
      kind: 'override_response_once',
      remaining: 1,
      payload: {
        ledger_entry_id: `le_spoof_${mode}`,
        reservation_id: resId,
        status: 'settled',
        outcome: 'failed_unbilled',
        replayed: true,
        settled: { input_tokens: 0, output_tokens: 0, total_tokens: 0, actual_cost_microusd: 0 },
        released: { tokens: 100, cost_microusd: 312 },
        held: { tokens: 0, cost_microusd: 0 },
        reserved_held: 0,
        actual_settled: 0,
      },
    });
    const getsBefore = ledger.reservationGetRequests.length;
    const settlement = mode === 'fail'
      ? await session.fail(new Error('provider socket hangup'))
      : await session.cancel('caller_aborted_after_send');
    assert.ok(ledger.reservationGetRequests.length > getsBefore, `session.${mode} MUST query authoritative GET before finalizing`);
    assert.equal(settlement.reconcilePending, true, `session.${mode} must stay reconcilePending=true when GET is held_unknown`);
    assert.equal(settlement.reconcileFailed, true);
    assert.equal(settlement.ledgerEntryId, null);
    assert.equal(settlement.unknownError?.code, 'BUDGET_RECONCILE_PENDING');

    const pgAfter = await inspectPg(resId);
    assert.equal(pgAfter?.status, 'dispatched', `session.${mode} must NOT mark PG released when GET is still held_unknown`);
    assert.equal(pgAfter?.reconcile_pending, true);
    assert.equal(pgAfter?.ledger_entry_id, null);
    ledger.setReconcileMode({ kind: 'ok' });
    ledger.setReservationGetMode({ kind: 'enabled' });
  }

  // --- 23b. P1-2: Atomic terminal SQL CAS prevents split state when session.succeed races an in-flight refresh GET ---
  {
    const { session, resId } = await openDispatchedSession('p1-2-atomic-cas-race');
    let getEnteredResolve!: () => void;
    const getEntered = new Promise<void>(resolve => { getEnteredResolve = resolve; });
    let releaseGetResolve!: () => void;
    const releaseGet = new Promise<void>(resolve => { releaseGetResolve = resolve; });

    ledger.setReconcileMode({
      kind: 'override_response_once',
      remaining: 1,
      payload: {
        ledger_entry_id: 'le_r14_stale_rel',
        reservation_id: resId,
        status: 'settled',
        outcome: 'failed_unbilled',
        replayed: true,
        settled: { input_tokens: 0, output_tokens: 0, total_tokens: 0, actual_cost_microusd: 0 },
        released: { tokens: 100, cost_microusd: 312 },
        held: { tokens: 0, cost_microusd: 0 },
        reserved_held: 0,
        actual_settled: 0,
      },
    });
    ledger.setReservationGetMode({
      kind: 'enabled',
      beforeRespond: async () => {
        getEnteredResolve();
        await releaseGet;
      },
      overrideResponse: {
        reservation_id: resId,
        tenant_id: TENANT_UUID,
        status: 'settled',
        settled_outcome: 'failed_unbilled',
        ledger_entry_id: 'le_r14_stale_rel',
        actual_input_tokens: 0,
        actual_output_tokens: 0,
        actual_cost_microusd: 0,
        reserved_tokens: 100,
        reserved_cost_microusd: 312,
        provider_request_id: null,
        provider_request_id_bound: true,
      },
    });

    const staleRefreshPromise = makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      outcome: 'outcome_unknown',
    });

    await getEntered;

    // While refresh GET is paused, session.succeed persists outcome='succeeded', actual=17/23/88 to PG and hits HTTP 503!
    ledger.setReconcileMode({ kind: 'http_error', status: 503 });
    await assert.rejects(
      session.succeed({ ...actual88, providerRequestId: 'X-succeed-race' }),
      (err: { code?: string }) => err.code === 'BUDGET_RECONCILE_PENDING',
    );
    const pgMidRace = await inspectPg(resId);
    assert.equal(pgMidRace?.status, 'dispatched');
    assert.equal(pgMidRace?.outcome, 'succeeded');
    assert.equal(Number(pgMidRace?.actual_cost_microusd), 88);
    assert.equal(pgMidRace?.reconcile_pending, true);

    // Release paused GET -> stale refresh MUST fail closed via atomic SQL CAS and NEVER leave split state!
    releaseGetResolve();
    await assert.rejects(
      staleRefreshPromise,
      (err: { code?: string }) => err.code === 'CONFLICT',
      'Stale failed_unbilled refresh racing persisted succeeded actuals must fail closed with CONFLICT',
    );
    const pgAfterRace = await inspectPg(resId);
    assert.equal(pgAfterRace?.status, 'dispatched', 'PG status must remain dispatched (NEVER split status=released + outcome=succeeded!)');
    assert.equal(pgAfterRace?.outcome, 'succeeded');
    assert.equal(Number(pgAfterRace?.actual_input_tokens), 17);
    assert.equal(Number(pgAfterRace?.actual_output_tokens), 23);
    assert.equal(Number(pgAfterRace?.actual_cost_microusd), 88);
    assert.equal(pgAfterRace?.provider_request_id, 'X-succeed-race');
    assert.equal(pgAfterRace?.ledger_entry_id, null);
    assert.equal(pgAfterRace?.reconcile_pending, true);

    ledger.setReconcileMode({ kind: 'ok' });
    ledger.setReservationGetMode({ kind: 'enabled' });
  }

  // --- 23c. P2-1: Enforce PG provider_request_id binding BEFORE forwarding in session.succeed AND at commit on refresh race ---
  {
    // Part 1: session.succeed('Y') against held row with sealed 'X' MUST reject locally BEFORE HTTP!
    const { session, resId } = await openDispatchedSession('p2-1-session-sealed-x');
    await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'outcome_unknown',
      providerRequestId: 'X-sealed',
    });
    const wireBefore = ledger.reconcileWireLog.filter(w => w.reservationId === resId).length;
    await assert.rejects(
      session.succeed({ ...actual88, providerRequestId: 'Y-conflict' }),
      (err: { code?: string; details?: { reason?: string } }) =>
        err.code === 'CONFLICT' && err.details?.reason === 'reconcile_facts_immutable',
    );
    assert.equal(
      ledger.reconcileWireLog.filter(w => w.reservationId === resId).length,
      wireBefore,
      'session.succeed(Y) against sealed X must reject locally with 0 HTTP calls',
    );
    const pgStillX = await inspectPg(resId);
    assert.equal(pgStillX?.provider_request_id, 'X-sealed');
    assert.equal(pgStillX?.reconcile_pending, true);
    assert.equal(pgStillX?.status, 'held_unknown');

    // Part 2: Refresh whose GET races a concurrent new 'X-concurrent' binding MUST fail closed at commit!
    const { resId: raceId } = await openDispatchedSession('p2-1-refresh-race-x');
    let getHitResolve!: () => void;
    const getHit = new Promise<void>(resolve => { getHitResolve = resolve; });
    let releaseGet2Resolve!: () => void;
    const releaseGet2 = new Promise<void>(resolve => { releaseGet2Resolve = resolve; });

    ledger.setReconcileMode({
      kind: 'override_response_once',
      remaining: 1,
      payload: {
        ledger_entry_id: 'le_r14_race_y',
        reservation_id: raceId,
        status: 'settled',
        outcome: 'failed_unbilled',
        replayed: true,
        provider_request_id: 'Y-stale',
        settled: { input_tokens: 0, output_tokens: 0, total_tokens: 0, actual_cost_microusd: 0 },
        released: { tokens: 100, cost_microusd: 312 },
        held: { tokens: 0, cost_microusd: 0 },
        reserved_held: 0,
        actual_settled: 0,
      },
    });
    ledger.setReservationGetMode({
      kind: 'enabled',
      beforeRespond: async () => {
        getHitResolve();
        await releaseGet2;
      },
      overrideResponse: {
        reservation_id: raceId,
        tenant_id: TENANT_UUID,
        status: 'settled',
        settled_outcome: 'failed_unbilled',
        ledger_entry_id: 'le_r14_race_y',
        actual_input_tokens: 0,
        actual_output_tokens: 0,
        actual_cost_microusd: 0,
        reserved_tokens: 100,
        reserved_cost_microusd: 312,
        provider_request_id: 'Y-stale',
        provider_request_id_bound: true,
      },
    });

    const refreshYPromise = makeFreshGw().gw.reconcileReservation({
      reservationId: raceId,
      owner: principal.owner,
      outcome: 'outcome_unknown',
    });
    await getHit;

    // Concurrent caller binds X-concurrent in PG while refresh GET is paused!
    ledger.setReconcileMode({ kind: 'ok' });
    await makeFreshGw().gw.reconcileReservation({
      reservationId: raceId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'outcome_unknown',
      providerRequestId: 'X-concurrent',
    });
    releaseGet2Resolve();

    await assert.rejects(
      refreshYPromise,
      (err: { code?: string; details?: { reason?: string } }) =>
        err.code === 'CONFLICT' && err.details?.reason === 'provider_request_id_mismatch',
      'Refresh returning Y after concurrent X binding must fail closed (NEVER return Y with pending=false!)',
    );
    const pgRaceFinal = await inspectPg(raceId);
    assert.equal(pgRaceFinal?.provider_request_id, 'X-concurrent');
    assert.equal(pgRaceFinal?.reconcile_pending, true);
    assert.equal(pgRaceFinal?.status, 'held_unknown');
    ledger.setReservationGetMode({ kind: 'enabled' });
  }

  // --- 23d. P2-2: Parent-created & fresh incomplete `settled` mirrors hydrate remote identity without premature NULL sealing ---
  {
    // Part 1: Parent-created incomplete mirror (status='settled', all facts NULL, provider_request_id=NULL, provider_request_id_bound=true)
    const { resId: parentResId, idempotencyKey: parentIdem } = await openDispatchedSession('p2-2-parent-mirror');
    const remoteSettled = await makeFreshGw().gw.reconcileReservation({
      reservationId: parentResId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: actual88,
      providerRequestId: 'X-parent-mirror',
      errorCode: 'err',
    });
    assert.equal(remoteSettled.ledgerStatus, 'settled');

    const parentMirrorSchema = `eigos_f2_r14p_${randomUUID().replaceAll('-', '').slice(0, 10)}`;
    const parentMirrorDb = new distDbMod.Database(url, parentMirrorSchema);
    t.after(async () => {
      try {
        await parentMirrorDb.query(`DROP SCHEMA IF EXISTS ${parentMirrorDb.schema} CASCADE`);
      } finally {
        await parentMirrorDb.close();
      }
    });
    await initializeDatabase(parentMirrorDb);
    await distUpgradeMod.upgradePublicationStorage(parentMirrorDb, { mode: 'online' });
    await parentMirrorDb.query(
      `INSERT INTO ${parentMirrorDb.schema}.model_egress_reconciliations
         (reservation_id, idempotency_key, owner, tenant_id, route, provider, model, status, outcome,
          reconcile_pending, actual_input_tokens, actual_output_tokens, actual_cost_microusd,
          reserved_tokens, reserved_cost_microusd, ledger_entry_id, provider_request_id,
          provider_request_id_bound, provider_request_id_claim_token, error_code, created_at, updated_at)
       VALUES ($1, $2, $3, $4, 'compute_registry', 'mock', 'llm', 'settled', NULL,
               false, NULL, NULL, NULL, 100, 312, NULL, NULL, true, NULL, NULL, clock_timestamp(), clock_timestamp())`,
      [parentResId, parentIdem, principal.owner, TENANT_UUID],
    );

    // Valid X-parent-mirror MUST NOT be rejected before HTTP and MUST hydrate cleanly!
    const parentHydrated = await makeFreshGw(parentMirrorDb).gw.reconcileReservation({
      reservationId: parentResId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: actual88,
      providerRequestId: 'X-parent-mirror',
      errorCode: 'err',
    });
    assert.equal(parentHydrated.ledgerEntryId, remoteSettled.ledgerEntryId);
    const parentPg = await inspectPg(parentResId, parentMirrorDb);
    assert.equal(parentPg?.status, 'settled');
    assert.equal(parentPg?.outcome, 'failed');
    assert.equal(parentPg?.ledger_entry_id, remoteSettled.ledgerEntryId);
    assert.equal(parentPg?.provider_request_id, 'X-parent-mirror');
    assert.equal(parentPg?.provider_request_id_bound, true);
    assert.equal(parentPg?.reconcile_pending, false);

    // Part 2: Fresh incomplete mirror with OMITTED providerRequestId MUST hydrate remote X from snapshot (NEVER seal NULL!)
    const { resId: omitResId, idempotencyKey: omitIdem } = await openDispatchedSession('p2-2-omit-mirror');
    const omitRemote = await makeFreshGw().gw.reconcileReservation({
      reservationId: omitResId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: actual88,
      providerRequestId: 'X-remote-snap',
      errorCode: 'err',
    });
    const omitMirrorSchema = `eigos_f2_r14o_${randomUUID().replaceAll('-', '').slice(0, 10)}`;
    const omitMirrorDb = new distDbMod.Database(url, omitMirrorSchema);
    t.after(async () => {
      try {
        await omitMirrorDb.query(`DROP SCHEMA IF EXISTS ${omitMirrorDb.schema} CASCADE`);
      } finally {
        await omitMirrorDb.close();
      }
    });
    await initializeDatabase(omitMirrorDb);
    await distUpgradeMod.upgradePublicationStorage(omitMirrorDb, { mode: 'online' });
    await assert.rejects(
      makeFreshGw(omitMirrorDb).gw.begin({
        route: 'compute_registry',
        provider: 'mock',
        model: 'llm',
        owner: principal.owner,
        tenantId: TENANT_UUID,
        idempotencyKey: omitIdem,
        estimate: { input_tokens: 60, max_output_tokens: 40, estimated_cost_microusd: 312 },
      }),
      (err: { code?: string }) => err.code === 'OUTCOME_UNKNOWN',
    );
    const omitBefore = await inspectPg(omitResId, omitMirrorDb);
    assert.equal(omitBefore?.provider_request_id, null);
    assert.equal(omitBefore?.provider_request_id_bound, false);

    // If GET is temporarily 503, omitted providerRequestId MUST fail closed WITHOUT sealing bound-absent NULL!
    ledger.setReservationGetMode({ kind: 'http_error', status: 503 });
    ledger.setLedgerListMode({ kind: 'http_error', status: 503 });
    await assert.rejects(
      makeFreshGw(omitMirrorDb).gw.reconcileReservation({
        reservationId: omitResId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed',
        actual: actual88,
        errorCode: 'err',
      }),
      (err: { details?: { reason?: string } }) => err.details?.reason === 'ledger_lookup_failed',
    );
    const omitAfter503 = await inspectPg(omitResId, omitMirrorDb);
    assert.equal(omitAfter503?.provider_request_id_bound, false, '503 during incomplete mirror hydration must NOT seal bound-absent NULL');
    assert.equal(omitAfter503?.provider_request_id, null);

    // Once GET recovers (with POST response omitting provider_request_id like real Agents!), MUST hydrate X-remote-snap!
    ledger.setReservationGetMode({ kind: 'enabled' });
    ledger.setLedgerListMode({ kind: 'enabled' });
    const omitHydrated = await makeFreshGw(omitMirrorDb).gw.reconcileReservation({
      reservationId: omitResId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: actual88,
      errorCode: 'err',
    });
    assert.equal(omitHydrated.ledgerEntryId, omitRemote.ledgerEntryId);
    const omitAfterOk = await inspectPg(omitResId, omitMirrorDb);
    assert.equal(omitAfterOk?.status, 'settled');
    assert.equal(omitAfterOk?.outcome, 'failed');
    assert.equal(omitAfterOk?.ledger_entry_id, omitRemote.ledgerEntryId);
    assert.equal(omitAfterOk?.provider_request_id, 'X-remote-snap', 'Omitted providerRequestId on incomplete mirror must hydrate remote X from snapshot');
    assert.equal(omitAfterOk?.provider_request_id_bound, true);
    assert.equal(omitAfterOk?.reconcile_pending, false);

    // Once hydrated, immutability MUST hold against conflicting providerRequestId!
    await assert.rejects(
      makeFreshGw(omitMirrorDb).gw.reconcileReservation({
        reservationId: omitResId,
        owner: principal.owner,
        authorizedOverride: true,
        outcome: 'failed',
        actual: actual88,
        providerRequestId: 'Y-after-hydrate',
      }),
      (err: { code?: string }) => err.code === 'CONFLICT',
    );
  }

  // --- 23e. P2-3: Duplicate ledger rows omitting `reserved` with conflicting `released` (or `held`) MUST return lookup_failed ---
  {
    const { client } = makeFreshGw();
    const dupId = `res_r14_dup_rel_${randomUUID()}`;
    ledger.setLedgerListMode({
      kind: 'enabled',
      overrideResponse: {
        tenant_id: TENANT_UUID,
        has_more: false,
        entries: [
          {
            ledger_entry_id: 'le_r14_dup',
            reservation_id: dupId,
            tenant_id: TENANT_UUID,
            outcome: 'failed',
            settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
            released: { tokens: 60, cost_microusd: 224 },
            provider_request_id: 'X-dup',
            error_code: 'err',
          },
          {
            ledger_entry_id: 'le_r14_dup',
            reservation_id: dupId,
            tenant_id: TENANT_UUID,
            outcome: 'failed',
            settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
            released: { tokens: 100, cost_microusd: 312 },
            provider_request_id: 'X-dup',
            error_code: 'err',
          },
        ],
      },
    });
    const dupRes = await client.findLedgerEntryByReservation(
      dupId,
      { provider: 'mock', model: 'llm', route: 'compute_registry', tenantId: TENANT_UUID },
    );
    assert.equal(dupRes.status, 'lookup_failed', 'Duplicate ledger rows with conflicting released (60/224 vs 100/312) must fail closed');
    assert.equal(dupRes.errorCode, 'ledger_lookup_contradictory_entries');

    // Single ledger row omitting `reserved` whose `released` contradicts PG expectedReserved (100/312 - 40/88 = 60/224, NOT 100/312)!
    ledger.setLedgerListMode({
      kind: 'enabled',
      overrideResponse: {
        tenant_id: TENANT_UUID,
        has_more: false,
        entries: [
          {
            ledger_entry_id: 'le_r14_bad_rel',
            reservation_id: dupId,
            tenant_id: TENANT_UUID,
            outcome: 'failed',
            settled: { input_tokens: 17, output_tokens: 23, total_tokens: 40, actual_cost_microusd: 88 },
            released: { tokens: 100, cost_microusd: 312 },
            provider_request_id: 'X-dup',
            error_code: 'err',
          },
        ],
      },
    });
    const badRelVsPg = await client.findLedgerEntryByReservation(
      dupId,
      {
        provider: 'mock',
        model: 'llm',
        route: 'compute_registry',
        tenantId: TENANT_UUID,
        expectedReserved: { tokens: 100, cost_microusd: 312 },
      },
    );
    assert.equal(badRelVsPg.status, 'lookup_failed', 'Ledger row omitting reserved with released != PG reserved-settled must fail closed');
    ledger.setLedgerListMode({ kind: 'enabled' });
  }

  // --- 23f. P2-4: PG CHECK rejecting non-null cost after successful POST keeps pending=true & allows full repair on replay ---
  {
    const { session, resId } = await openDispatchedSession('p2-4-check-actual-cost');
    const tableName = `${adminDb.schema}.model_egress_reconciliations`;
    await adminDb.query(
      `ALTER TABLE ${tableName} ADD CONSTRAINT r14_reject_cost_for_res CHECK (reservation_id <> '${resId}' OR actual_cost_microusd IS NULL)`,
    );
    try {
      await assert.rejects(
        session.succeed({ ...actual88, providerRequestId: 'X-p2-4' }),
        (err: { code?: string }) => err.code === 'BUDGET_RECONCILE_PENDING',
        'PG CHECK rejecting non-null cost after 200 POST must fail closed (NEVER return pending=false with NULL actuals!)',
      );
      const pgDuringCheck = await inspectPg(resId);
      assert.equal(pgDuringCheck?.status, 'dispatched', 'Metadata fallback must remain non-terminal dispatched');
      assert.equal(pgDuringCheck?.reconcile_pending, true, 'Metadata fallback must remain reconcile_pending=true');
      assert.equal(pgDuringCheck?.actual_cost_microusd, null);
      assert.equal(pgDuringCheck?.ledger_entry_id, null);
    } finally {
      await adminDb.query(`ALTER TABLE ${tableName} DROP CONSTRAINT IF EXISTS r14_reject_cost_for_res`);
    }

    // Once constraint clears, replay MUST populate all missing terminal columns cleanly!
    const repaired = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'succeeded',
      actual: actual88,
      providerRequestId: 'X-p2-4',
    });
    assert.equal(repaired.ledgerStatus, 'settled');
    assert.equal(repaired.reconcilePending, false);
    assert.ok(repaired.ledgerEntryId);
    const pgRepaired = await inspectPg(resId);
    assert.equal(pgRepaired?.status, 'settled');
    assert.equal(pgRepaired?.outcome, 'succeeded');
    assert.equal(Number(pgRepaired?.actual_input_tokens), 17);
    assert.equal(Number(pgRepaired?.actual_output_tokens), 23);
    assert.equal(Number(pgRepaired?.actual_cost_microusd), 88);
    assert.equal(pgRepaired?.ledger_entry_id, repaired.ledgerEntryId);
    assert.equal(pgRepaired?.reconcile_pending, false);
  }

  // --- 23g. P2-5: PG CHECK rejecting ledger_entry_id during incomplete mirror hydration MUST fail closed (NEVER return L/pending=false!) ---
  {
    const { resId, idempotencyKey } = await openDispatchedSession('p2-5-mirror-check-fail');
    const settledRemote = await makeFreshGw().gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: actual88,
      providerRequestId: 'X-p2-5',
      errorCode: 'err',
    });
    assert.ok(settledRemote.ledgerEntryId);

    const mSchema = `eigos_f2_r14c_${randomUUID().replaceAll('-', '').slice(0, 10)}`;
    const mDb = new distDbMod.Database(url, mSchema);
    t.after(async () => {
      try {
        await mDb.query(`DROP SCHEMA IF EXISTS ${mDb.schema} CASCADE`);
      } finally {
        await mDb.close();
      }
    });
    await initializeDatabase(mDb);
    await distUpgradeMod.upgradePublicationStorage(mDb, { mode: 'online' });
    await assert.rejects(
      makeFreshGw(mDb).gw.begin({
        route: 'compute_registry',
        provider: 'mock',
        model: 'llm',
        owner: principal.owner,
        tenantId: TENANT_UUID,
        idempotencyKey,
        estimate: { input_tokens: 60, max_output_tokens: 40, estimated_cost_microusd: 312 },
      }),
      (err: { code?: string }) => err.code === 'OUTCOME_UNKNOWN',
    );

    const mTable = `${mDb.schema}.model_egress_reconciliations`;
    await mDb.query(
      `ALTER TABLE ${mTable} ADD CONSTRAINT r14_reject_le_id CHECK (ledger_entry_id IS NULL)`,
    );
    try {
      await assert.rejects(
        makeFreshGw(mDb).gw.reconcileReservation({
          reservationId: resId,
          owner: principal.owner,
          authorizedOverride: true,
          outcome: 'failed',
          actual: actual88,
          providerRequestId: 'X-p2-5',
          errorCode: 'err',
        }),
        (err: { code?: string; details?: { reason?: string } }) =>
          err.code === 'UNAVAILABLE' && err.details?.reason === 'pg_outbox_persist_failed',
        'Incomplete mirror hydration rejected by PG CHECK must fail closed (NEVER return L with pending=false!)',
      );
      const pgStillNull = await inspectPg(resId, mDb);
      assert.equal(pgStillNull?.ledger_entry_id, null);
      assert.equal(pgStillNull?.outcome, null);
    } finally {
      await mDb.query(`ALTER TABLE ${mTable} DROP CONSTRAINT IF EXISTS r14_reject_le_id`);
    }

    // Once constraint clears, hydration succeeds completely!
    const okHydrate = await makeFreshGw(mDb).gw.reconcileReservation({
      reservationId: resId,
      owner: principal.owner,
      authorizedOverride: true,
      outcome: 'failed',
      actual: actual88,
      providerRequestId: 'X-p2-5',
      errorCode: 'err',
    });
    assert.equal(okHydrate.ledgerEntryId, settledRemote.ledgerEntryId);
    assert.equal(okHydrate.reconcilePending, false);
    const pgDone = await inspectPg(resId, mDb);
    assert.equal(pgDone?.ledger_entry_id, settledRemote.ledgerEntryId);
    assert.equal(pgDone?.outcome, 'failed');
    assert.equal(Number(pgDone?.actual_cost_microusd), 88);
    assert.equal(pgDone?.reconcile_pending, false);
  }
});

test('Scoped compute budget binds deployment identity through dispatch, durable replay and late readback', async t => {
  const f = await setupRichFixture(t);
  const ledger = await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);
  const owner = f.access.principal.owner;
  const ontologyId = f.model.document.id;
  const env = {
    FOUNDRY_COMPUTE_BUDGET_OWNER: owner,
    FOUNDRY_COMPUTE_BUDGET_ONTOLOGY: ontologyId,
    FOUNDRY_COMPUTE_BUDGET_TENANT_ID: TENANT_UUID,
    FOUNDRY_COMPUTE_BUDGET_URL: ledger.baseUrl,
    FOUNDRY_COMPUTE_BUDGET_TOKEN: 'synthetic-budget-service',
    FOUNDRY_COMPUTE_BUDGET_ALLOW_PRIVATE_HTTP: 'true',
    FOUNDRY_COMPUTE_BUDGET_ALLOWED_PRIVATE_HOSTS: '127.0.0.1',
  };
  const modelEgress = new ModelEgressGateway({ db: f.db, env });
  const compute = new ComputeRegistry(f.db, { allowLocalHttp: true, modelEgress });
  const ep = await compute.register(f.access, f.model, {
    name: 'scoped-test', version: '1.0.0', kind: 'llm_model', endpointUrl: provider.baseUrl + '/compute/infer',
    inputSchema: { type: 'object' }, outputSchema: { type: 'object' },
  });
  await setModelClearance(f.db, {
    owner: f.access.principal.owner,
    provider: 'scoped-test',
    model: 'scoped-test:1.0.0',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });
  const invocation = await compute.invoke(f.access, f.model, {
    endpointId: ep.id, input: { message: 'synthetic' }, idempotencyKey: 'scope-example',
  });
  assert.ok(ledger.reservations[0]);
  const { reservationId, body, headers } = ledger.reservations[0];
  assert.equal(invocation.status, 'succeeded');
  assert.equal(invocation.budgetReservationId, reservationId);
  assert.equal(invocation.ledgerEntryId, ledger.reconciles[0]!.ledgerEntryId);
  assert.equal(ledger.dispatches.length, 1);
  assert.equal(headers.authorization, 'Bearer synthetic-budget-service');
  assert.equal(body.tenant_id, TENANT_UUID);
  assert.equal(body.context.ontology_id, ontologyId);
  assert.match(body.idempotency_key, /^foundry:scoped-compute:/);
  const scope = { owner, ontologyId };
  const fresh = new ModelEgressGateway({ db: f.db, env });
  assert.equal(fresh.resolveReconciliationTenant(owner, ontologyId), TENANT_UUID);
  const [handle] = await fresh.listReconciliationHandles(owner, { ontologyId, status: 'settled' });
  assert.equal(handle?.reservationId, reservationId);
  assert.equal((await fresh.readLedgerReservation(reservationId, scope)).ledger_entry_id, invocation.ledgerEntryId);
  const reconciled = await fresh.reconcileReservation({ ...scope, reservationId });
  assert.equal(reconciled.ledgerEntryId, invocation.ledgerEntryId);
  assert.equal(provider.count(), 1);

  const config = readConfig({ DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: DEV_TOKEN });
  const host = createHostApp(config, f.db, f.capabilities, ontologyId, async () => principal, undefined,
    { licenseGate: false, warmKernel: false, modelEgress: fresh });
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => {
    server.close(() => resolve());
    server.closeAllConnections();
  }));
  const replay = (args: object) => fetch(
    `http://127.0.0.1:${(server.address() as AddressInfo).port}/ontology/services/reconcile_model_egress_reservation`,
    { method: 'POST', headers: { authorization: 'Bearer ' + DEV_TOKEN, 'content-type': 'application/json' },
      body: JSON.stringify(args) },
  );
  const response = await replay({ reservationId });
  assert.equal(response.status, 200);
  assert.equal((await response.json() as { ledgerEntryId: string }).ledgerEntryId, invocation.ledgerEntryId);
  assert.equal((await replay({ reservationId, ontologyId: 'Other' })).status, 400);
  assert.equal((await replay({ reservationId, owner: 'other' })).status, 400);

  const reads = ledger.reservationGetRequests.length;
  const writes = ledger.reconciles.length;
  const request = { ...scope, route: 'compute_registry' as const, provider: 'test', model: 'synthetic' };
  for (const meta of [{ owner: 'other', ontologyId }, { owner, ontologyId: 'Other' }, { owner }]) {
    const session = await fresh.begin({ ...request, ...meta, ontologyId: meta.ontologyId });
    assert.equal(session.ledgerActive, false);
    await session.cancel();
    assert.deepEqual(await fresh.listReconciliationHandles(meta.owner, { ontologyId: meta.ontologyId, tenantId: TENANT_UUID }), []);
    assert.equal(await fresh.getReconciliationHandle(reservationId, { ...meta, tenantId: TENANT_UUID }), null);
    await assert.rejects(fresh.readLedgerReservation(reservationId, meta));
    await assert.rejects(fresh.reconcileReservation({ ...meta, reservationId, authorizedOverride: true }));
  }
  const wrongRoute = await fresh.begin({ ...request, route: 'workflow_step' });
  assert.equal(wrongRoute.ledgerActive, false);
  await wrongRoute.cancel();
  await assert.rejects(fresh.reconcileReservation({ ...scope, reservationId, route: 'workflow_step' }));
  await assert.rejects(fresh.readLedgerReservation(reservationId, { ...scope, route: 'workflow_step' }));
  await assert.rejects(fresh.begin({ ...request, tenantId: randomUUID() }));
  await assert.rejects(fresh.begin({ ...request, owner: 'other', idempotencyKey: body.idempotency_key }));
  await assert.rejects(fresh.reconcileReservation({ ...scope, reservationId, tenantId: randomUUID() }));
  // Rebinding an installation must not reassign historical handles.
  const rebound = new ModelEgressGateway({ db: f.db, env: { ...env, FOUNDRY_COMPUTE_BUDGET_ONTOLOGY: 'Other' } });
  await assert.rejects(rebound.reconcileReservation({ owner, ontologyId: 'Other', reservationId }));
  assert.deepEqual(await rebound.listReconciliationHandles(owner, { ontologyId: 'Other' }), []);
  assert.equal(ledger.reservationGetRequests.length, reads);
  assert.equal(ledger.reconciles.length, writes);
  assert.equal(ledger.reservations.length, 1);

  const strict = new ModelEgressGateway({ db: f.db, env: { ...env, NODE_ENV: 'production' } });
  await assert.rejects(strict.begin({ ...request, owner: 'other' }), /not configured/);
  await assert.rejects(new ModelEgressGateway({ env }).begin(request), /durable/);
  for (const key of ['OWNER', 'ONTOLOGY', 'URL', 'TOKEN', 'TENANT_ID']) {
    assert.throws(() => new ModelEgressGateway({ env: { ...env, ['FOUNDRY_COMPUTE_BUDGET_' + key]: '' } }), /invalid compute budget/);
  }
  assert.throws(() => new ModelEgressGateway({ env: { ...env, FOUNDRY_AGENTS_BUDGET_URL: ledger.baseUrl } }), /global ledger/);
});
