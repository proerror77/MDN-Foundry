import assert from 'node:assert/strict';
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

interface RecordedReservation {
  headers: IncomingMessage['headers'];
  body: BudgetReservationRequest;
  reservationId: string;
}

interface RecordedReconcile {
  reservationId: string;
  body: BudgetReconcileRequest;
  ledgerEntryId: string;
}

async function startMockAgentsLedger(t: TestContext) {
  let mode: MockLedgerMode = { kind: 'allow' };
  let remainingBudgetMicrousd = Number.POSITIVE_INFINITY;
  let reservationAttempts = 0;
  const attemptWaiters: Array<{ target: number; resolve: () => void }> = [];
  const reservations: RecordedReservation[] = [];
  const reconciles: RecordedReconcile[] = [];
  const activeReservations = new Map<string, { idempotencyKey: string; reservedMicrousd: number; settled?: RecordedReconcile }>();
  const byIdempotencyKey = new Map<string, { reservationId: string; bodyDigest: string }>();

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
          status: 'reserved',
          replayed: true,
          expires_at: new Date(Date.now() + body.lease_ttl_seconds * 1000).toISOString(),
          reserved: {
            tokens: body.estimate.input_tokens + body.estimate.max_output_tokens,
            cost_microusd: entry.reservedMicrousd,
          },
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
      byIdempotencyKey.set(body.idempotency_key, { reservationId, bodyDigest });
      activeReservations.set(reservationId, { idempotencyKey: body.idempotency_key, reservedMicrousd: estimatedCost });
      reservations.push({ headers: req.headers, body, reservationId });

      res.writeHead(201, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        reservation_id: reservationId,
        status: 'reserved',
        replayed: false,
        expires_at: new Date(Date.now() + body.lease_ttl_seconds * 1000).toISOString(),
        reserved: {
          tokens: body.estimate.input_tokens + body.estimate.max_output_tokens,
          cost_microusd: estimatedCost,
        },
      }));
      return;
    }

    const reconcileMatch = /^\/v1\/budgets\/reservations\/([^/]+)\/reconcile$/.exec(url);
    if (req.method === 'POST' && reconcileMatch) {
      const reservationId = decodeURIComponent(reconcileMatch[1]!);
      const entry = activeReservations.get(reservationId);
      if (!entry) {
        res.writeHead(404, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { code: 'NOT_FOUND', message: 'Reservation not found' } }));
        return;
      }
      const body = JSON.parse(rawBody) as BudgetReconcileRequest;
      if (entry.settled) {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          ledger_entry_id: entry.settled.ledgerEntryId,
          reservation_id: reservationId,
          status: 'settled',
          outcome: entry.settled.body.outcome,
          replayed: true,
          settled: {
            tokens: entry.settled.body.actual.input_tokens + entry.settled.body.actual.output_tokens,
            cost_microusd: entry.settled.body.actual.actual_cost_microusd,
          },
          released: {
            tokens: 0,
            cost_microusd: Math.max(0, entry.reservedMicrousd - entry.settled.body.actual.actual_cost_microusd),
          },
        }));
        return;
      }

      const settledCost = body.outcome === 'succeeded' ? body.actual.actual_cost_microusd : 0;
      const releasedCost = Math.max(0, entry.reservedMicrousd - settledCost);
      remainingBudgetMicrousd += releasedCost;
      const ledgerEntryId = `le_${randomUUID()}`;
      const record: RecordedReconcile = { reservationId, body, ledgerEntryId };
      entry.settled = record;
      reconciles.push(record);

      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        ledger_entry_id: ledgerEntryId,
        reservation_id: reservationId,
        status: 'settled',
        outcome: body.outcome,
        replayed: false,
        settled: {
          tokens: body.actual.input_tokens + body.actual.output_tokens,
          cost_microusd: settledCost,
        },
        released: {
          tokens: 0,
          cost_microusd: releasedCost,
        },
      }));
      return;
    }

    res.writeHead(404, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: { code: 'NOT_FOUND', message: 'Unknown mock ledger route' } }));
  });

  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolveClose => server.close(() => resolveClose())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  return {
    baseUrl,
    reservations,
    reconciles,
    setMode(next: MockLedgerMode) {
      mode = next;
      if (next.kind === 'allow') {
        remainingBudgetMicrousd = next.budgetMicrousd ?? Number.POSITIVE_INFINITY;
      }
    },
    resetCounts() {
      reservationAttempts = 0;
      reservations.length = 0;
      reconciles.length = 0;
      activeReservations.clear();
      byIdempotencyKey.clear();
      remainingBudgetMicrousd = Number.POSITIVE_INFINITY;
      mode = { kind: 'allow' };
    },
    reservationAttemptCount: () => reservationAttempts,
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
    remainingBudget: () => remainingBudgetMicrousd,
  };
}

type MockProviderMode =
  | { kind: 'ok'; delayMs?: number; gate?: Promise<void> }
  | { kind: 'http_error'; status: number }
  | { kind: 'hang'; delayMs: number };

async function startMockModelProvider(t: TestContext) {
  let mode: MockProviderMode = { kind: 'ok' };
  const requests: Array<{ path: string; body: unknown }> = [];

  const server = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    const url = req.url ?? '/';
    const rawBody = await readRequestBody(req);
    let parsedBody: unknown = rawBody;
    try { parsedBody = rawBody ? JSON.parse(rawBody) : null; } catch { /* keep string */ }
    requests.push({ path: url, body: parsedBody });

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
  t.after(() => new Promise<void>(resolveClose => server.close(() => resolveClose())));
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
  t.after(() => new Promise<void>(resolveClose => server.close(() => resolveClose())));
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
  await assert.rejects(
    unconfiguredCompute.invoke(f.access, f.model, { endpointId: epUnconf.id, input: { q: 'blocked' } }),
    err => err instanceof ServiceUnavailable && err.retryable === false && err.details?.failClosed === true && err.details?.reason === 'ledger_unconfigured',
  );
  assert.equal(provider.count(), 0, 'Unconfigured enforced ledger must emit 0 provider HTTP requests');

  // 4b. Unreachable ledger (connection refused) -> fail-closed, 0 provider HTTP calls
  const unreachableGateway = new ModelEgressGateway({
    db: f.db,
    ledger: new AgentsBudgetLedgerClient({ baseUrl: `http://127.0.0.1:${closedPort}`, timeoutMs: 1500 }),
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

test('5. Provider failure after reserve releases reservation cleanly via reconcile(outcome="failed", actual=0), and concurrent contention enforces tight ledger budget with 0 extra provider requests', async t => {
  const f = await setupRichFixture(t);
  const ledger = await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);

  const ledgerClient = new AgentsBudgetLedgerClient({
    baseUrl: ledger.baseUrl,
    tenantId: TENANT_UUID,
    timeoutMs: 3000,
  });
  const modelEgress = new ModelEgressGateway({ db: f.db, ledger: ledgerClient });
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

  // 5a. Provider returns HTTP 500 after reserve -> Foundry calls reconcile(outcome="failed", actual=0) to release hold!
  ledger.setMode({ kind: 'allow', budgetMicrousd: 100_000 });
  provider.setMode({ kind: 'http_error', status: 500 });
  const failedInv = await compute.invoke(f.access, f.model, { endpointId: ep.id, input: { prompt: 'trigger 500' } });
  assert.equal(failedInv.status, 'failed');
  assert.equal(provider.count(), 1);
  assert.equal(ledger.reservations.length, 1);
  assert.equal(ledger.reconciles.length, 1);
  assert.equal(ledger.reconciles[0]!.body.outcome, 'failed');
  assert.deepEqual(ledger.reconciles[0]!.body.actual, { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 });
  assert.equal(ledger.reconciles[0]!.body.error_code, 'http_500');
  assert.equal(ledger.remainingBudget(), 100_000, 'Full reserved budget must be released after provider 500');

  // 5b. Provider times out after reserve -> Foundry calls reconcile(outcome="failed", actual=0) to release hold!
  provider.setMode({ kind: 'hang', delayMs: 1200 });
  const timedOutInv = await compute.invoke(f.access, f.model, { endpointId: ep.id, input: { prompt: 'trigger timeout' } });
  assert.ok(timedOutInv.status === 'failed' || timedOutInv.status === 'unknown');
  assert.equal(ledger.reservations.length, 2);
  assert.equal(ledger.reconciles.length, 2);
  assert.equal(ledger.reconciles[1]!.body.outcome, 'failed');
  assert.deepEqual(ledger.reconciles[1]!.body.actual, { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 });
  assert.equal(ledger.remainingBudget(), 100_000, 'Full reserved budget must be released after provider timeout');

  // 5c. ComponentModels provider 500 after reserve -> reconcile(outcome="failed", actual=0)
  await setModelClearance(f.db, {
    owner: principal.owner,
    provider: 'flaky-stream',
    model: 'stream-v1',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });
  provider.setMode({ kind: 'http_error', status: 500 });
  const cm = new ComponentModels(
    f.db,
    { S: { provider: 'flaky-stream', model: 'stream-v1', endpoint: `${provider.baseUrl}/v1/chat/completions`, secret: 'k', maxTokens: 32 } },
    { get: async () => 'sec' },
    fetch,
    { modelEgress, allowLocalHttp: true },
  );
  await assert.rejects(
    cm.generate('S', [{ role: 'user', content: 'fail me' }], { principal, objects: f.objects, signal: AbortSignal.timeout(5000) }, AbortSignal.timeout(5000)).next(),
    ServiceUnavailable,
  );
  assert.equal(ledger.reservations.length, 3);
  assert.equal(ledger.reconciles.length, 3);
  assert.equal(ledger.reconciles[2]!.body.outcome, 'failed');
  assert.deepEqual(ledger.reconciles[2]!.body.actual, { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 });
  assert.equal(ledger.remainingBudget(), 100_000, 'Full reserved budget must be released after ComponentModels provider 500');

  // 5d. Concurrent contention: 6 simultaneous ModelEgress / ComputeRegistry calls racing against a tight budget for ONLY 2 reservations!
  ledger.resetCounts();
  provider.reset();
  // Each compute call estimates input_tokens (~10) + max_output_tokens (1024) => estimated_cost_microusd = ~3082.
  // Give budget for exactly 2 concurrent reservations (7000 microusd < 3 * 3082) and hold the 2 admitted provider
  // responses behind a deterministic barrier until all 6 racing calls have reached POST /v1/budgets/reservations!
  ledger.setMode({ kind: 'allow', budgetMicrousd: 7_000 });
  let releaseProvider!: () => void;
  const providerGate = new Promise<void>(resolve => { releaseProvider = resolve; });
  provider.setMode({ kind: 'ok', gate: providerGate });

  const resultsPromise = Promise.allSettled(
    Array.from({ length: 6 }, (_, i) =>
      compute.invoke(f.access, f.model, { endpointId: ep.id, input: { prompt: `race-${i}` } }),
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
  assert.equal(ledger.reconciles.length, 2);
  for (const r of succeeded) {
    assert.ok((r.value as { ledgerEntryId?: string }).ledgerEntryId?.startsWith('le_'));
  }
});

test('6. Compiled dist/engine runtime verification: PG17 + loopback HTTP mock Agents Ledger + mock Provider happy path & fail-closed 0-request proof', async t => {
  const distRoot = resolve('dist/engine');
  if (!existsSync(resolve(distRoot, 'packages/runtime/model-egress.js'))) {
    t.skip('dist/engine not built');
    return;
  }

  const distModelEgress = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/model-egress.js')).href);
  const distAssembly = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/assembly.js')).href);
  const distCompute = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/compute-registry.js')).href);
  const distDatabase = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/database.js')).href);
  const distMetadata = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/metadata.js')).href);
  const distAccess = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/access.js')).href);
  const distTrace = await import(pathToFileURL(resolve(distRoot, 'packages/runtime/execution-trace.js')).href);

  const schema = 'eigos_dist_f2_' + randomUUID().replaceAll('-', '');
  const db = new distDatabase.Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
  t.after(async () => {
    try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); } finally { await db.close(); }
  });
  await db.initialize();

  const ledger = await startMockAgentsLedger(t);
  const provider = await startMockModelProvider(t);

  const ledgerClient = new distModelEgress.AgentsBudgetLedgerClient({
    baseUrl: ledger.baseUrl,
    tenantId: TENANT_UUID,
    timeoutMs: 3000,
  });
  const gateway = new distModelEgress.ModelEgressGateway({ db, ledger: ledgerClient });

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

  // Happy path via compiled dist/engine
  const inv = await compute.invoke(access, model, { endpointId: ep.id, input: { hello: 'dist-engine' } });
  assert.equal(inv.status, 'succeeded');
  assert.equal(provider.count(), 1);
  assert.equal(ledger.reservations.length, 1);
  assert.equal(ledger.reconciles.length, 1);
  const expectedLedgerEntryId = ledger.reconciles[0]!.ledgerEntryId;
  assert.equal(inv.ledgerEntryId, expectedLedgerEntryId);

  const trace = await new distTrace.ExecutionTrace(db, metadata).read(access, def.id, { externalRunId: inv.id });
  assert.ok(trace.events.some((ev: Record<string, unknown>) => ev.kind === 'compute' && ev.ledgerEntryId === expectedLedgerEntryId));

  // Fail-closed via compiled dist/engine: KILL_SWITCH_ACTIVE -> 0 extra provider calls!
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
});

test('7. Env-driven FOUNDRY_AGENTS_BUDGET_URL & FOUNDRY_AGENTS_BUDGET_ENFORCE zero-bypass + workflow_step fail-closed + OntologyAgent provider-500 release', async t => {
  const prevUrl = process.env.FOUNDRY_AGENTS_BUDGET_URL;
  const prevEnforce = process.env.FOUNDRY_AGENTS_BUDGET_ENFORCE;
  const prevWorkflowMode = process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION;
  t.after(() => {
    if (prevUrl === undefined) delete process.env.FOUNDRY_AGENTS_BUDGET_URL;
    else process.env.FOUNDRY_AGENTS_BUDGET_URL = prevUrl;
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
  await assert.rejects(
    defaultCompute.invoke(f.access, f.model, { endpointId: ep.id, input: { q: 'env-fail-closed' } }),
    err => err instanceof ServiceUnavailable && err.details?.reason === 'ledger_unconfigured' && err.details?.failClosed === true,
  );
  assert.equal(provider.count(), 0);

  // 7b. Set FOUNDRY_AGENTS_BUDGET_URL -> default ComputeRegistry automatically reserves & reconciles without explicit injection!
  process.env.FOUNDRY_AGENTS_BUDGET_URL = ledger.baseUrl;
  delete process.env.FOUNDRY_AGENTS_BUDGET_ENFORCE;
  const envOk = await defaultCompute.invoke(f.access, f.model, { endpointId: ep.id, input: { q: 'env-happy' } });
  assert.equal(envOk.status, 'succeeded');
  assert.equal(provider.count(), 1);
  assert.equal(ledger.reservations.length, 1);
  assert.equal(ledger.reconciles.length, 1);
  assert.equal(envOk.ledgerEntryId, ledger.reconciles[0]!.ledgerEntryId);

  // 7c. OntologyAgent provider 500 after reserve -> calls reconcile(outcome="failed", actual=0) to release hold!
  const driver = createLoopbackDriver(provider.baseUrl, 'gpt-test-1', 'synthetic-llm');
  const tasks = new Tasks(f.db, f.metadata);
  ledger.setMode({ kind: 'allow', budgetMicrousd: 100_000 });
  provider.setMode({ kind: 'http_error', status: 500 });
  const failingTask = await tasks.submit(principal, { requestId: `agent-500-${randomUUID()}`, message: 'fail at provider' });
  const claimedFail = await tasks.claim();
  assert.equal(claimedFail?.id, failingTask.id);
  const agent = new OntologyAgent(f.db, f.metadata, tasks, f.capabilities, driver);
  await assert.rejects(agent.run(claimedFail!, AbortSignal.timeout(5000)));
  assert.equal(provider.count(), 2);
  assert.equal(ledger.reservations.length, 2);
  assert.equal(ledger.reconciles.length, 2);
  assert.equal(ledger.reconciles[1]!.body.outcome, 'failed');
  assert.deepEqual(ledger.reconciles[1]!.body.actual, { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 });
  assert.equal(ledger.remainingBudget(), 100_000, 'OntologyAgent provider 500 must release reservation cleanly');
  await tasks.finish(claimedFail!, 'failed', null, 'provider 500');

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
