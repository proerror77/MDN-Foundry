import assert from 'node:assert/strict';
import { AsyncLocalStorage } from 'node:async_hooks';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import { test, type TestContext } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { gatewayMetricsOptions } from '../apps/gateway/start.js';
import { readConfig } from '../packages/core/config.js';
import { InvalidInput, PermissionDenied, SourceReadFailure } from '../packages/core/identity.js';
import {
  PROMETHEUS_CONTENT_TYPE,
  InMemorySpanRecorder,
  MetricsRegistry,
  createMetricsHandler,
  metrics,
  metricsTextResponse,
  registerSpanRecorder,
  runtimeMetrics,
} from '../packages/core/metrics.js';
import { recordOperationEvent, timeOperation, withOperationTiming } from '../packages/core/operation-timing.js';
import {
  ProviderBudgetExceeded,
  ProviderResilience,
  configuredProviderResilience,
  parseRetryAfterMs,
} from '../packages/runtime/provider-budgets.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { ActionSourceWebhooks } from '../packages/runtime/action-webhooks.js';
import { FunctionHostClient, type FunctionCallback } from '../packages/function-host/client.js';
import { ComponentFunctions } from '../packages/runtime/component-functions.js';
import { ComponentSourceEgress } from '../packages/runtime/component-source-egress.js';
import { withProviderPermit } from '../packages/runtime/external-operations.js';
import { Database } from '../packages/runtime/database.js';
import { Functions } from '../packages/runtime/functions.js';
import { KernelFailed } from '../packages/runtime/kernel/client.js';
import { kernelAnswer } from '../packages/runtime/kernel/routing.js';
import { Objects } from '../packages/runtime/objects.js';
import { Sources } from '../packages/runtime/sources.js';
import { fixture, principal } from './platform-fixture.js';

function deferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

test('unconfigured provider resilience keeps default unlimited pass-through behavior', async () => {
  const prev = process.env.EIGOS_PROVIDER_RESILIENCE;
  delete process.env.EIGOS_PROVIDER_RESILIENCE;
  try {
    assert.deepEqual(configuredProviderResilience(), {});
    const resilience = new ProviderResilience();
    assert.equal(resilience.hasPolicy('ProviderA'), false);

    // Repeated 429s and concurrent calls pass through freely when unconfigured.
    for (let i = 0; i < 10; i++) {
      await assert.rejects(
        resilience.execute('ProviderA', { owner: 'owner-1' }, async () => {
          throw Object.assign(new SourceReadFailure('rate limited'), { status: 429, retryAfter: '60' });
        }),
        SourceReadFailure,
      );
    }
    const ok = await resilience.execute('ProviderA', { owner: 'owner-1' }, async () => 'still-allowed');
    assert.equal(ok, 'still-allowed');
  } finally {
    if (prev !== undefined) process.env.EIGOS_PROVIDER_RESILIENCE = prev;
  }
});

test('Provider A 429/timeout/disconnect trips circuit with Retry-After, isolates Provider B, allows read-reconcile, and recovers via half-open probe', async () => {
  let clock = 1_700_000_000_000;
  const registry = new MetricsRegistry();
  const resilience = new ProviderResilience(
    {
      ProviderA: {
        maxConcurrent: 4,
        concurrencyBackoffMs: 500,
        circuitBreaker: {
          failureThreshold: 3,
          cooldownMs: 10_000,
          maxRetryAfterMs: 120_000,
          halfOpenMaxConcurrent: 1,
          halfOpenSuccessThreshold: 3,
          halfOpenRampStep: 1,
          allowReadReconcile: true,
        },
      },
      ProviderB: {
        maxConcurrent: 4,
        circuitBreaker: {
          failureThreshold: 3,
          cooldownMs: 10_000,
        },
      },
    },
    { now: () => clock, registry, emitEvents: false },
  );

  // Client errors and caller aborts must never trip the circuit breaker.
  await assert.rejects(
    resilience.execute('ProviderA', { owner: 'alice' }, async () => { throw new InvalidInput('bad query'); }),
    InvalidInput,
  );
  await assert.rejects(
    resilience.execute('ProviderA', { owner: 'alice' }, async () => { throw new PermissionDenied('forbidden'); }),
    PermissionDenied,
  );
  const callerAbort = new AbortController();
  callerAbort.abort(new Error('caller canceled'));
  await assert.rejects(
    resilience.execute('ProviderA', { owner: 'alice' }, async () => { throw callerAbort.signal.reason; }, callerAbort.signal),
    /caller canceled/,
  );
  assert.equal(resilience.snapshot('ProviderA').providerCircuit?.state ?? 'closed', 'closed');
  assert.equal(resilience.snapshot('ProviderA').providerCircuit?.consecutiveFailures ?? 0, 0);

  // Inject timeout, connection drop (ECONNRESET), and 429 with Retry-After: 45s (> cooldownMs 10s).
  await assert.rejects(
    resilience.execute('ProviderA', { owner: 'alice' }, async () => {
      throw Object.assign(new Error('timed out'), { name: 'TimeoutError' });
    }),
  );
  await assert.rejects(
    resilience.execute('ProviderA', { owner: 'alice' }, async () => {
      throw Object.assign(new Error('socket hang up'), { code: 'ECONNRESET' });
    }),
  );
  assert.equal(resilience.snapshot('ProviderA').providerCircuit?.state, 'closed');
  assert.equal(resilience.snapshot('ProviderA').providerCircuit?.consecutiveFailures, 2);

  await assert.rejects(
    resilience.execute('ProviderA', { owner: 'alice' }, async () => {
      throw Object.assign(new SourceReadFailure('429'), { status: 429, headers: { 'retry-after': '45' } });
    }),
  );

  const openSnap = resilience.snapshot('ProviderA');
  assert.equal(openSnap.providerCircuit?.state, 'open');
  assert.equal(openSnap.providerCircuit?.openedUntil, clock + 45_000);

  // New normal dispatches to Provider A are immediately rejected honoring Retry-After (45s).
  let rejectedErr: unknown;
  try {
    await resilience.execute('ProviderA', { owner: 'alice' }, async () => 'should-not-run');
  } catch (err) {
    rejectedErr = err;
  }
  assert(rejectedErr instanceof ProviderBudgetExceeded);
  assert.equal(rejectedErr.provider, 'ProviderA');
  assert.equal(rejectedErr.reason, 'circuit_open');
  assert.equal(Date.parse(rejectedErr.until), clock + 45_000);

  // Provider B remains completely unaffected while Provider A is open.
  const bRes = await resilience.execute('ProviderB', { owner: 'alice' }, async () => 'provider-b-healthy');
  assert.equal(bRes, 'provider-b-healthy');
  assert.equal(resilience.snapshot('ProviderB').providerCircuit?.state, 'closed');

  // Read-only reconciliation bypasses Provider A's open circuit during cooldown without prematurely closing it.
  const reconcileRes = await resilience.execute(
    'ProviderA',
    { owner: 'alice', allowReadReconcile: true },
    async permit => {
      assert.equal(permit.mode, 'reconcile');
      return 'reconciled-order-123';
    },
  );
  assert.equal(reconcileRes, 'reconciled-order-123');
  assert.equal(resilience.snapshot('ProviderA').providerCircuit?.state, 'open');

  // Even after cooldownMs (10s), Retry-After (45s) is still strictly enforced.
  clock += 20_000;
  await assert.rejects(
    resilience.execute('ProviderA', { owner: 'alice' }, async () => 'too-early'),
    err => err instanceof ProviderBudgetExceeded && err.reason === 'circuit_open',
  );

  // Advance past Retry-After (45s total) -> enters half_open with bounded probe concurrency = 1.
  clock += 25_000;
  assert.equal(resilience.snapshot('ProviderA').providerCircuit?.state, 'half_open');

  const probe1Gate = deferred<string>();
  const probe1 = resilience.execute('ProviderA', { owner: 'alice' }, async permit => {
    assert.equal(permit.mode, 'probe');
    return probe1Gate.promise;
  });

  // Second concurrent dispatch during half-open probe is rejected with half_open_limit.
  await assert.rejects(
    resilience.execute('ProviderA', { owner: 'alice' }, async () => 'blocked-concurrent-probe'),
    err => err instanceof ProviderBudgetExceeded && err.reason === 'half_open_limit',
  );

  // If the probe fails, the breaker immediately re-opens!
  probe1Gate.reject(Object.assign(new SourceReadFailure('503'), { status: 503, retryAfter: new Date(clock + 15_000).toUTCString() }));
  await assert.rejects(probe1, SourceReadFailure);
  assert.equal(resilience.snapshot('ProviderA').providerCircuit?.state, 'open');
  assert.equal(resilience.snapshot('ProviderA').providerCircuit?.openedUntil, clock + 15_000);

  // Advance past HTTP-date Retry-After (15s) -> half-open probe succeeds 3 times with gradual concurrency ramp (1 -> 2 -> closed).
  clock += 15_000;
  assert.equal(
    await resilience.execute('ProviderA', { owner: 'alice' }, async permit => {
      assert.equal(permit.mode, 'probe');
      return 'ok-1';
    }),
    'ok-1',
  );
  assert.equal(resilience.snapshot('ProviderA').providerCircuit?.state, 'half_open');
  assert.equal(resilience.snapshot('ProviderA').providerCircuit?.halfOpenAllowedConcurrency, 2);

  // Now 2 concurrent half-open probes are allowed (gradual ramp-up!).
  const p2 = deferred<string>();
  const p3 = deferred<string>();
  const run2 = resilience.execute('ProviderA', { owner: 'alice' }, async () => p2.promise);
  const run3 = resilience.execute('ProviderA', { owner: 'alice' }, async () => p3.promise);
  assert.equal(resilience.snapshot('ProviderA').providerCircuit?.halfOpenInFlight, 2);
  p2.resolve('ok-2');
  p3.resolve('ok-3');
  assert.deepEqual(await Promise.all([run2, run3]), ['ok-2', 'ok-3']);

  assert.equal(resilience.snapshot('ProviderA').providerCircuit?.state, 'closed');
  assert.equal(resilience.snapshot('ProviderA').inflight, 0);

  // Verify Prometheus text rendered for this isolated registry.
  const prom = registry.renderPrometheus();
  assert.match(prom, /eigos_provider_circuit_state\{provider="ProviderA",scope="provider"\} 0/);
  assert.match(prom, /eigos_provider_resilience_rejections_total\{provider="ProviderA",scope="provider",reason="circuit_open"\} 2/);
  assert.match(prom, /eigos_provider_resilience_rejections_total\{provider="ProviderA",scope="provider",reason="half_open_limit"\} 1/);
  assert.match(prom, /eigos_provider_circuit_transitions_total\{provider="ProviderA",scope="provider",from="closed",to="open"\} 1/);
  assert.match(prom, /eigos_provider_circuit_transitions_total\{provider="ProviderA",scope="provider",from="half_open",to="closed"\} 1/);

  // Verify parseRetryAfterMs parses both delay-seconds and HTTP-date and clamps maxMs.
  assert.equal(parseRetryAfterMs('12', 1000, 60_000), 12_000);
  assert.equal(parseRetryAfterMs('999', 1000, 60_000), 60_000);
  assert.equal(parseRetryAfterMs(new Date(20_000).toUTCString(), 5_000, 60_000), 15_000);
  assert.equal(parseRetryAfterMs('invalid-date', 5_000, 60_000), undefined);
});

test('bulkhead concurrency limits and owner-isolated circuit breaker prevent noisy neighbor impact without high-cardinality labels', async () => {
  let clock = 1_700_000_000_000;
  const registry = new MetricsRegistry();
  const resilience = new ProviderResilience(
    {
      SharedProvider: {
        maxConcurrent: 3,
        maxConcurrentPerOwner: 1,
        concurrencyBackoffMs: 250,
        ownerCircuitBreaker: {
          failureThreshold: 2,
          cooldownMs: 5_000,
          halfOpenMaxConcurrent: 1,
          halfOpenSuccessThreshold: 1,
        },
      },
      FastProvider: {
        maxConcurrent: 2,
      },
    },
    { now: () => clock, registry, emitEvents: false },
  );

  // Per-owner concurrency bulkhead: owner-1 holds 1 slot, 2nd call for owner-1 deferred, owner-2 proceeds!
  const owner1Gate = deferred<string>();
  const owner1Run = resilience.execute('SharedProvider', { owner: 'owner-1' }, () => owner1Gate.promise);

  await assert.rejects(
    resilience.execute('SharedProvider', { owner: 'owner-1' }, async () => 'blocked'),
    err => err instanceof ProviderBudgetExceeded && err.reason === 'concurrency' && Date.parse(err.until) === clock + 250,
  );

  const owner2Gate = deferred<string>();
  const owner2Run = resilience.execute('SharedProvider', { owner: 'owner-2' }, () => owner2Gate.promise);
  const owner3Gate = deferred<string>();
  const owner3Run = resilience.execute('SharedProvider', { owner: 'owner-3' }, () => owner3Gate.promise);

  // Now provider-wide maxConcurrent=3 is saturated: owner-4 is deferred, while FastProvider still works!
  await assert.rejects(
    resilience.execute('SharedProvider', { owner: 'owner-4' }, async () => 'provider-saturated'),
    err => err instanceof ProviderBudgetExceeded && err.reason === 'concurrency',
  );
  assert.equal(await resilience.execute('FastProvider', { owner: 'owner-4' }, async () => 'fast-ok'), 'fast-ok');

  owner1Gate.resolve('o1');
  owner2Gate.resolve('o2');
  owner3Gate.resolve('o3');
  assert.deepEqual(await Promise.all([owner1Run, owner2Run, owner3Run]), ['o1', 'o2', 'o3']);
  assert.equal(resilience.snapshot('SharedProvider').inflight, 0);

  // Owner-isolated circuit breaker: owner-1 trips its own circuit; owner-2 is completely unaffected!
  for (let i = 0; i < 2; i++) {
    await assert.rejects(
      resilience.execute('SharedProvider', { owner: 'owner-1' }, async () => {
        throw Object.assign(new SourceReadFailure('429'), { status: 429 });
      }),
    );
  }
  assert.equal(resilience.snapshot('SharedProvider', 'owner-1').ownerCircuit?.state, 'open');
  assert.equal(resilience.snapshot('SharedProvider', 'owner-1').openOwnerCircuits, 1);

  await assert.rejects(
    resilience.execute('SharedProvider', { owner: 'owner-1' }, async () => 'blocked'),
    err => err instanceof ProviderBudgetExceeded && err.reason === 'circuit_open',
  );
  assert.equal(
    await resilience.execute('SharedProvider', { owner: 'owner-2' }, async () => 'owner-2-ok'),
    'owner-2-ok',
  );

  // Ensure owner IDs never appear in Prometheus output (aggregate gauge only).
  const prom = registry.renderPrometheus();
  assert(!prom.includes('owner-1'), 'Prometheus metrics must never leak raw owner identifiers');
  assert(!prom.includes('owner-2'), 'Prometheus metrics must never leak raw owner identifiers');
  assert.match(prom, /eigos_provider_owner_circuits_open\{provider="SharedProvider"\} 1/);
});

test('ProviderResilience isolates half-open probe outcomes and releases by recovery generation', async () => {
  let clock = 1_700_000_000_000;
  const registry = new MetricsRegistry();
  const resilience = new ProviderResilience(
    {
      GenProvider: {
        maxConcurrent: 4,
        circuitBreaker: {
          failureThreshold: 1,
          cooldownMs: 5_000,
          halfOpenMaxConcurrent: 2,
          halfOpenSuccessThreshold: 1,
        },
        ownerCircuitBreaker: {
          failureThreshold: 1,
          cooldownMs: 5_000,
          halfOpenMaxConcurrent: 2,
          halfOpenSuccessThreshold: 1,
        },
      },
    },
    { now: () => clock, registry, emitEvents: false },
  );

  // 1. Trip provider & owner breakers to open (Gen 1).
  await assert.rejects(
    resilience.execute('GenProvider', { owner: 'alice' }, async () => {
      throw Object.assign(new SourceReadFailure('503'), { status: 503 });
    }),
    SourceReadFailure,
  );
  assert.equal(resilience.snapshot('GenProvider', 'alice').providerCircuit?.state, 'open');
  assert.equal(resilience.snapshot('GenProvider', 'alice').ownerCircuit?.state, 'open');

  // 2. Cooldown elapses -> enters half_open (Gen 2) with 2 concurrent probe slots.
  clock += 5_000;
  const slowProbeAGate = deferred<string>();
  const fastFailProbeBGate = deferred<string>();
  const slowProbeA = resilience.execute('GenProvider', { owner: 'alice' }, async permit => {
    assert.equal(permit.mode, 'probe');
    return slowProbeAGate.promise;
  });
  const fastFailProbeB = resilience.execute('GenProvider', { owner: 'alice' }, async permit => {
    assert.equal(permit.mode, 'probe');
    return fastFailProbeBGate.promise;
  });
  assert.equal(resilience.snapshot('GenProvider', 'alice').providerCircuit?.halfOpenInFlight, 2);
  assert.equal(resilience.snapshot('GenProvider', 'alice').ownerCircuit?.halfOpenInFlight, 2);

  // 3. fastFailProbeB fails -> immediately re-opens circuit (Gen 3), resetting halfOpenInFlight to 0.
  fastFailProbeBGate.reject(Object.assign(new SourceReadFailure('still failing'), { status: 503 }));
  await assert.rejects(fastFailProbeB, SourceReadFailure);
  assert.equal(resilience.snapshot('GenProvider', 'alice').providerCircuit?.state, 'open');
  assert.equal(resilience.snapshot('GenProvider', 'alice').providerCircuit?.halfOpenInFlight, 0);
  assert.equal(resilience.snapshot('GenProvider', 'alice').ownerCircuit?.state, 'open');
  assert.equal(resilience.snapshot('GenProvider', 'alice').ownerCircuit?.halfOpenInFlight, 0);

  // 4. Cooldown elapses -> enters a NEW half_open generation (Gen 4) and admits probe C.
  clock += 5_000;
  const gen4ProbeCGate = deferred<string>();
  const gen4ProbeC = resilience.execute('GenProvider', { owner: 'alice' }, async permit => {
    assert.equal(permit.mode, 'probe');
    return gen4ProbeCGate.promise;
  });
  assert.equal(resilience.snapshot('GenProvider', 'alice').providerCircuit?.state, 'half_open');
  assert.equal(resilience.snapshot('GenProvider', 'alice').providerCircuit?.halfOpenInFlight, 1);
  assert.equal(resilience.snapshot('GenProvider', 'alice').inflight, 2); // slowProbeA + gen4ProbeC

  // 5. Stale Gen-2 slowProbeA finally SUCCEEDS during Gen 4:
  //    MUST NOT close Gen-4's half_open circuit, MUST NOT decrement Gen-4's halfOpenInFlight,
  //    but MUST release its bulkhead inflight slot!
  slowProbeAGate.resolve('stale-success');
  assert.equal(await slowProbeA, 'stale-success');
  const snapAfterStaleSuccess = resilience.snapshot('GenProvider', 'alice');
  assert.equal(snapAfterStaleSuccess.providerCircuit?.state, 'half_open', 'Stale probe success must not prematurely close circuit');
  assert.equal(snapAfterStaleSuccess.providerCircuit?.halfOpenSuccesses, 0);
  assert.equal(snapAfterStaleSuccess.providerCircuit?.halfOpenInFlight, 1, 'Stale probe release must not decrement Gen-4 halfOpenInFlight');
  assert.equal(snapAfterStaleSuccess.ownerCircuit?.state, 'half_open');
  assert.equal(snapAfterStaleSuccess.ownerCircuit?.halfOpenInFlight, 1);
  assert.equal(snapAfterStaleSuccess.inflight, 1, 'Stale probe must still release bulkhead inflight slot');

  // 6. Now also test stale Gen-4 probe FAILING during Gen 6:
  const gen4SlowFailGate = deferred<string>();
  const gen4SlowFail = resilience.execute('GenProvider', { owner: 'alice' }, async permit => {
    assert.equal(permit.mode, 'probe');
    return gen4SlowFailGate.promise;
  });
  assert.equal(resilience.snapshot('GenProvider', 'alice').providerCircuit?.halfOpenInFlight, 2);
  // Fail gen4ProbeC -> re-opens (Gen 5)
  gen4ProbeCGate.reject(Object.assign(new SourceReadFailure('503'), { status: 503 }));
  await assert.rejects(gen4ProbeC, SourceReadFailure);
  assert.equal(resilience.snapshot('GenProvider', 'alice').providerCircuit?.state, 'open');

  // Advance cooldown -> Gen 6 half_open, admit gen6ProbeD
  clock += 5_000;
  const gen6ProbeDGate = deferred<string>();
  const gen6ProbeD = resilience.execute('GenProvider', { owner: 'alice' }, async permit => {
    assert.equal(permit.mode, 'probe');
    return gen6ProbeDGate.promise;
  });
  assert.equal(resilience.snapshot('GenProvider', 'alice').providerCircuit?.halfOpenInFlight, 1);

  // Stale Gen-4 probe fails during Gen 6 -> MUST NOT re-open Gen 6!
  gen4SlowFailGate.reject(Object.assign(new SourceReadFailure('stale-503'), { status: 503 }));
  await assert.rejects(gen4SlowFail, SourceReadFailure);
  const snapAfterStaleFailure = resilience.snapshot('GenProvider', 'alice');
  assert.equal(snapAfterStaleFailure.providerCircuit?.state, 'half_open', 'Stale probe failure must not trip Gen-6 half_open');
  assert.equal(snapAfterStaleFailure.providerCircuit?.halfOpenInFlight, 1);
  assert.equal(snapAfterStaleFailure.ownerCircuit?.state, 'half_open');
  assert.equal(snapAfterStaleFailure.inflight, 1);

  // 7. Gen-6 probe succeeds -> circuit cleanly recovers to closed with 0 inflight!
  gen6ProbeDGate.resolve('gen6-ok');
  assert.equal(await gen6ProbeD, 'gen6-ok');
  const finalSnap = resilience.snapshot('GenProvider', 'alice');
  assert.equal(finalSnap.providerCircuit?.state, 'closed');
  assert.equal(finalSnap.ownerCircuit?.state, 'closed');
  assert.equal(finalSnap.inflight, 0);
  assert.equal(finalSnap.ownerInflight, 0);
});

test('ComponentFunctions and ActionSourceWebhooks pass authenticated owner into ComponentSourceEgress for per-owner concurrency and circuit breaking', async () => {
  const f = await fixture();
  let clock = 1_700_000_000_000;
  const registry = new MetricsRegistry();
  try {
    const resilience = new ProviderResilience(
      {
        TenantApi: {
          maxConcurrentPerOwner: 1,
          concurrencyBackoffMs: 250,
          ownerCircuitBreaker: {
            failureThreshold: 2,
            cooldownMs: 5_000,
            halfOpenMaxConcurrent: 1,
            halfOpenSuccessThreshold: 1,
          },
        },
      },
      { now: () => clock, registry, emitEvents: false },
    );

    const ownerAGate = deferred<{ status: number; contentType: string; body: string }>();
    let holdFirstReadFor = '';
    let holdFirstWebhookFor = '';
    let webhookGate = deferred<{ status: number; contentType: string; body: string }>();
    let failOwnerA = false;
    let transportCalls = 0;

    const egress = new ComponentSourceEgress(
      {
        TenantApi: {
          baseUrl: 'https://tenant.example.test/v1/',
          methods: ['GET', 'POST'],
          webhooks: [{ method: 'POST', path: '/v1/notify', clearance: { sensitivity: 'PUBLIC', compartments: [] } }],
        },
      },
      async (url, opts) => {
        transportCalls++;
        if (opts.method === 'GET') {
          if (holdFirstReadFor && url.pathname.includes(holdFirstReadFor)) {
            holdFirstReadFor = '';
            return ownerAGate.promise;
          }
          if (failOwnerA && url.pathname.includes('/owner-a')) {
            return { status: 503, contentType: 'application/json', body: '{"error":"down"}' };
          }
          return { status: 200, contentType: 'application/json', body: JSON.stringify({ path: url.pathname }) };
        }
        if (holdFirstWebhookFor && opts.body?.includes(holdFirstWebhookFor)) {
          holdFirstWebhookFor = '';
          return webhookGate.promise;
        }
        if (failOwnerA && opts.body?.includes('"owner":"owner-a"')) {
          return { status: 503, contentType: 'application/json', body: '{"error":"webhook-down"}' };
        }
        return { status: 200, contentType: 'application/json', body: '{"accepted":true}' };
      },
      () => {},
      undefined,
      resilience,
    );

    const readBinding = egress.binding('TenantApi');
    const webhookBinding = egress.webhookBinding('TenantApi', 'POST', '/v1/notify');

    // Grant owner-a and owner-b access to source/action.
    const modelWithWebhook = Object.create(f.model) as typeof f.model;
    const baseDoc = structuredClone(f.model.document);
    const modelAction = baseDoc.actionTypes[0]!;
    const webhookEffectName = 'NotifyTenant';
    const fakeModel = {
      ...f.model,
      bindings: { ...f.model.bindings, webhooks: { TenantApi: webhookBinding } },
      action: (name: string) => ({
        ...modelAction,
        apiName: name,
        effects: [{ name: webhookEffectName, webhook: { source: 'TenantApi', method: 'POST', path: '/v1/notify' } }],
      }),
    } as unknown as typeof f.model;

    await setGrants(f.db, 'owner-a', [
      ...businessGrants(f.model),
      { resource: `${f.model.document.id}/source/TenantApi`, permission: 'read_source' },
      { resource: `${f.model.document.id}/source/TenantApi`, permission: 'dispatch_source' },
      { resource: `${f.model.document.id}/action/NotifyAction`, permission: 'apply_action' },
    ]);
    await setGrants(f.db, 'owner-b', [
      ...businessGrants(f.model),
      { resource: `${f.model.document.id}/source/TenantApi`, permission: 'read_source' },
      { resource: `${f.model.document.id}/source/TenantApi`, permission: 'dispatch_source' },
      { resource: `${f.model.document.id}/action/NotifyAction`, permission: 'apply_action' },
    ]);
    const accessA = await Access.load(f.db, { owner: 'owner-a', scopes: ['ontology:read', 'ontology:write'] });
    const accessB = await Access.load(f.db, { owner: 'owner-b', scopes: ['ontology:read', 'ontology:write'] });

    // --- Part 1: ComponentFunctions.invoke passes context.principal.owner to egress.send ---
    const fakeHost = {
      supports: async () => true,
      health: async () => ({ maxima: { fuel: 1e9, memoryMb: 64, deadlineMs: 30_000, inputBytes: 1e6, outputBytes: 1e6 } }),
      upload: async () => ({}),
      invoke: async (_sha: string, inputJson: string, _limits: unknown, _signal: AbortSignal, callback?: { url: string; token: string }) => {
        const input = JSON.parse(inputJson) as { path: string };
        const res = await fetch(callback!.url, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ token: callback!.token, operation: 'outgoing', arguments: { request: { method: 'GET', path: input.path } } }),
        });
        const payload = await res.json() as { result?: unknown; error?: { code: string; message: string } };
        if (payload.error) {
          return { output: '', fuelUsed: 1, ms: 1, error: { kind: 'failure' as const, code: payload.error.code, message: payload.error.message } };
        }
        return { output: JSON.stringify(payload.result), fuelUsed: 1, ms: 1 };
      },
    };
    const components = new ComponentFunctions(f.db, async () => fakeHost as any, { egress });
    const impl = { kind: 'component' as const, sha256: 'a'.repeat(64), limits: { fuel: 1_000_000, memoryMb: 32, deadlineMs: 5000 } };
    const ctxFor = (access: Access) => ({
      principal: access.principal,
      objects: new Objects(f.db, f.model, access),
      signal: AbortSignal.timeout(5000),
    });

    // Per-owner maxConcurrentPerOwner=1 via ComponentFunctions: owner-a blocked, owner-b succeeds!
    holdFirstReadFor = '/owner-a-slow';
    const slowA = components.invoke('FetchTenant', impl, { path: '/v1/owner-a-slow' }, AbortSignal.timeout(5000), ctxFor(accessA), {
      source: { name: 'TenantApi', binding: readBinding },
    });
    // Wait a tick for callback to acquire owner-a's bulkhead slot.
    await new Promise(resolve => setTimeout(resolve, 25));
    await assert.rejects(
      components.invoke('FetchTenant', impl, { path: '/v1/owner-a-2' }, AbortSignal.timeout(5000), ctxFor(accessA), {
        source: { name: 'TenantApi', binding: readBinding },
      }),
      /concurrency limit is reached/,
    );
    const okB = await components.invoke('FetchTenant', impl, { path: '/v1/owner-b' }, AbortSignal.timeout(5000), ctxFor(accessB), {
      source: { name: 'TenantApi', binding: readBinding },
    }) as { status: number };
    assert.equal(okB.status, 200);
    ownerAGate.resolve({ status: 200, contentType: 'application/json', body: '{"ok":true}' });
    assert.equal(((await slowA) as { status: number }).status, 200);

    // Per-owner ownerCircuitBreaker via ComponentFunctions: 2x 503 trips owner-a, owner-b stays unaffected!
    failOwnerA = true;
    assert.equal(((await components.invoke('FetchTenant', impl, { path: '/v1/owner-a' }, AbortSignal.timeout(5000), ctxFor(accessA), {
      source: { name: 'TenantApi', binding: readBinding },
    })) as { status: number }).status, 503);
    assert.equal(((await components.invoke('FetchTenant', impl, { path: '/v1/owner-a' }, AbortSignal.timeout(5000), ctxFor(accessA), {
      source: { name: 'TenantApi', binding: readBinding },
    })) as { status: number }).status, 503);
    assert.equal(resilience.snapshot('TenantApi', 'owner-a').ownerCircuit?.state, 'open');

    const callsBeforeOpen = transportCalls;
    await assert.rejects(
      components.invoke('FetchTenant', impl, { path: '/v1/owner-a' }, AbortSignal.timeout(5000), ctxFor(accessA), {
        source: { name: 'TenantApi', binding: readBinding },
      }),
      /circuit breaker is open/,
    );
    assert.equal(transportCalls, callsBeforeOpen, 'Open owner circuit must reject ComponentFunctions call before transport');
    assert.equal(((await components.invoke('FetchTenant', impl, { path: '/v1/owner-b' }, AbortSignal.timeout(5000), ctxFor(accessB), {
      source: { name: 'TenantApi', binding: readBinding },
    })) as { status: number }).status, 200);

    // Reset circuit for Part 2.
    resilience.reset();
    failOwnerA = false;

    // --- Part 2: ActionSourceWebhooks.deliver passes access.principal.owner to egress.send ---
    const webhooks = new ActionSourceWebhooks({ egress }, new Functions(new Map(), []));
    const makePayload = (owner: string, tag: string) => ({
      input: { owner, tag },
      classification: { sensitivity: 'PUBLIC', compartments: [] },
    });

    // Per-owner maxConcurrentPerOwner=1 via ActionSourceWebhooks: owner-a blocked, owner-b succeeds!
    holdFirstWebhookFor = 'slow-wh-a';
    webhookGate = deferred();
    const slowWhA = webhooks.deliver(
      fakeModel, 'NotifyAction', webhookEffectName, makePayload('owner-a', 'slow-wh-a'),
      accessA, '1'.repeat(64), AbortSignal.timeout(5000), async () => {}, async () => {},
    );
    await new Promise(resolve => setTimeout(resolve, 25));
    await assert.rejects(
      webhooks.deliver(
        fakeModel, 'NotifyAction', webhookEffectName, makePayload('owner-a', 'second-wh-a'),
        accessA, '2'.repeat(64), AbortSignal.timeout(5000), async () => {}, async () => {},
      ),
      err => err instanceof ProviderBudgetExceeded && err.reason === 'concurrency',
    );
    await webhooks.deliver(
      fakeModel, 'NotifyAction', webhookEffectName, makePayload('owner-b', 'wh-b'),
      accessB, '3'.repeat(64), AbortSignal.timeout(5000), async () => {}, async () => {},
    );
    webhookGate.resolve({ status: 200, contentType: 'application/json', body: '{"accepted":true}' });
    await slowWhA;

    // Per-owner ownerCircuitBreaker via ActionSourceWebhooks: 2x 503 trips owner-a, owner-b succeeds!
    failOwnerA = true;
    await assert.rejects(
      webhooks.deliver(
        fakeModel, 'NotifyAction', webhookEffectName, makePayload('owner-a', 'fail-1'),
        accessA, '4'.repeat(64), AbortSignal.timeout(5000), async () => {}, async () => {},
      ),
      /not accepted/,
    );
    await assert.rejects(
      webhooks.deliver(
        fakeModel, 'NotifyAction', webhookEffectName, makePayload('owner-a', 'fail-2'),
        accessA, '5'.repeat(64), AbortSignal.timeout(5000), async () => {}, async () => {},
      ),
      /not accepted/,
    );
    assert.equal(resilience.snapshot('TenantApi', 'owner-a').ownerCircuit?.state, 'open');

    const whCallsBeforeOpen = transportCalls;
    await assert.rejects(
      webhooks.deliver(
        fakeModel, 'NotifyAction', webhookEffectName, makePayload('owner-a', 'blocked-3'),
        accessA, '6'.repeat(64), AbortSignal.timeout(5000), async () => {}, async () => {},
      ),
      err => err instanceof ProviderBudgetExceeded && err.reason === 'circuit_open',
    );
    assert.equal(transportCalls, whCallsBeforeOpen, 'Open owner circuit must reject webhook delivery before transport');
    await webhooks.deliver(
      fakeModel, 'NotifyAction', webhookEffectName, makePayload('owner-b', 'ok-b'),
      accessB, '7'.repeat(64), AbortSignal.timeout(5000), async () => {}, async () => {},
    );

    // Fail-closed guard: direct egress.send without owner is denied when owner-scoped resilience policy is configured.
    await assert.rejects(
      egress.send('TenantApi', readBinding, { method: 'GET', path: '/v1/items' }, {
        mode: 'read',
        signal: AbortSignal.timeout(5000),
        authorize: async () => {},
        secret: async () => '',
      }),
      PermissionDenied,
    );
    void modelWithWebhook;
  } finally {
    await f.close();
  }
});

test('ComponentSourceEgress integrates circuit breaker, Retry-After, read-reconcile exemption, and blocks effect bypass', async () => {
  let clock = 1_700_000_000_000;
  const registry = new MetricsRegistry();
  const resilience = new ProviderResilience(
    {
      AlphaApi: {
        maxConcurrent: 2,
        circuitBreaker: {
          failureThreshold: 2,
          cooldownMs: 5_000,
          halfOpenMaxConcurrent: 1,
          halfOpenSuccessThreshold: 1,
          allowReadReconcile: true,
        },
      },
      BetaApi: {
        maxConcurrent: 2,
        circuitBreaker: { failureThreshold: 2, cooldownMs: 5_000 },
      },
    },
    { now: () => clock, registry, emitEvents: false },
  );

  let alphaMode: '429' | 'ok' = '429';
  let transportCalls = 0;
  const egress = new ComponentSourceEgress(
    {
      AlphaApi: {
        baseUrl: 'https://alpha.example.test/v1/',
        methods: ['GET', 'POST'],
        webhooks: [{ method: 'POST', path: '/v1/orders', clearance: { sensitivity: 'PUBLIC', compartments: [] } }],
      },
      BetaApi: {
        baseUrl: 'https://beta.example.test/v1/',
        methods: ['GET'],
      },
    },
    async url => {
      transportCalls++;
      if (url.hostname === 'alpha.example.test') {
        if (alphaMode === '429') {
          return { status: 429, contentType: 'application/json', body: '{"error":"slow down"}', retryAfter: '30' };
        }
        return { status: 200, contentType: 'application/json', body: '{"status":"confirmed"}' };
      }
      return { status: 200, contentType: 'application/json', body: '{"beta":"ok"}' };
    },
    () => {},
    undefined,
    resilience,
  );

  const alphaBinding = egress.binding('AlphaApi');
  const betaBinding = egress.binding('BetaApi');
  const baseCtx = {
    mode: 'read' as const,
    owner: 'tenant-1',
    signal: AbortSignal.timeout(5000),
    authorize: async () => {},
    secret: async () => '',
  };

  // Two 429 responses trip AlphaApi's circuit breaker with Retry-After: 30s.
  const r1 = await egress.send('AlphaApi', alphaBinding, { method: 'GET', path: '/v1/items' }, baseCtx);
  assert.equal(r1.status, 429);
  const r2 = await egress.send('AlphaApi', alphaBinding, { method: 'GET', path: '/v1/items' }, baseCtx);
  assert.equal(r2.status, 429);
  assert.equal(resilience.snapshot('AlphaApi').providerCircuit?.state, 'open');

  // Normal read to AlphaApi is rejected BEFORE hitting transport, propagating ProviderBudgetExceeded with 30s Retry-After.
  const callsBeforeReject = transportCalls;
  await assert.rejects(
    egress.send('AlphaApi', alphaBinding, { method: 'GET', path: '/v1/items' }, baseCtx),
    err => err instanceof ProviderBudgetExceeded && err.reason === 'circuit_open' && Date.parse(err.until) === clock + 30_000,
  );
  assert.equal(transportCalls, callsBeforeReject);

  // BetaApi continues serving normally.
  const betaRes = await egress.send('BetaApi', betaBinding, { method: 'GET', path: '/v1/ping' }, baseCtx);
  assert.equal(betaRes.status, 200);

  // Mutating webhook effect cannot use allowReadReconcile to bypass an open circuit!
  await assert.rejects(
    egress.send('AlphaApi', alphaBinding, { method: 'POST', path: '/v1/orders', body: '{}' }, {
      mode: 'effect',
      idempotencyKey: 'a'.repeat(64),
      classification: { sensitivity: 'PUBLIC', compartments: [] },
      owner: 'tenant-1',
      allowReadReconcile: true,
      signal: AbortSignal.timeout(5000),
      authorize: async () => {},
      secret: async () => '',
    }),
    err => err instanceof ProviderBudgetExceeded && err.reason === 'circuit_open',
  );

  // Read-only reconciliation call IS allowed through while circuit is open!
  alphaMode = 'ok';
  const reconcile = await egress.send(
    'AlphaApi',
    alphaBinding,
    { method: 'GET', path: '/v1/orders/ord-1' },
    { ...baseCtx, allowReadReconcile: true },
  );
  assert.equal(reconcile.status, 200);
  assert.equal(resilience.snapshot('AlphaApi').providerCircuit?.state, 'open');

  // After 30s Retry-After expires, half-open probe succeeds and closes the circuit.
  clock += 30_000;
  const recovered = await egress.send('AlphaApi', alphaBinding, { method: 'GET', path: '/v1/items' }, baseCtx);
  assert.equal(recovered.status, 200);
  assert.equal(resilience.snapshot('AlphaApi').providerCircuit?.state, 'closed');
});

for (const kind of ['in-process', 'component', 'component with PostgreSQL permits']) {
  const routes = kind === 'in-process' ? ['source', 'direct'] : ['source', 'direct', 'nested', 'batch'];
  for (const route of routes) test(`one provider slot is enough for ${route} reads (${kind})`, async t => {
    const f = await fixture();
    t.after(f.close);
    const provider = 'TestInventory';
    const resilience = new ProviderResilience({
      [provider]: { maxConcurrent: 1, maxConcurrentPerOwner: 1, circuitBreaker: { failureThreshold: 1, cooldownMs: 60_000 } },
    }, { emitEvents: false, ...(kind === 'component with PostgreSQL permits' && { db: f.db }) });
    const snapshot = () => resilience.snapshotAsync(provider, principal.owner);
    const intermediateStatus = route === 'nested' ? 404 : 200;
    const entered = deferred(), release = deferred();
    const later = deferred<ReturnType<typeof AsyncLocalStorage.snapshot>>();
    let calls = 0;
    const fetchInventory = async () => {
      const held = await snapshot();
      assert.equal(held.inflight, 1);
      assert.equal(held.ownerInflight, 1);
      later.resolve(AsyncLocalStorage.snapshot());
      if (++calls === 2) {
        if (kind === 'in-process') throw Object.assign(new SourceReadFailure('Inventory unavailable'), { status: 503 });
        entered.resolve();
        await release.promise;
      }
      return { status: calls === 1 ? 200 : calls === 2 ? intermediateStatus : 503, contentType: 'application/json', body: '{}' };
    };
    const egress = new ComponentSourceEgress({ [provider]: { baseUrl: 'https://inventory.example.test/', methods: ['GET'] } },
      fetchInventory, () => {}, undefined, resilience);
    const host = FunctionHostClient.connect('http://127.0.0.1:0');
    const limits = { fuel: 10_000, memoryMb: 16, deadlineMs: 5000 };
    t.mock.method(host, 'health', async () => ({ protocol: 3, maxima: limits }));
    t.mock.method(host, 'upload', async () => ({ cached: false }));
    const invoke = async (callback: FunctionCallback) => {
      const outgoing = async () => {
        const response = await fetch(callback.url, { method: 'POST', headers: { 'content-type': 'application/json', connection: 'close' },
          body: JSON.stringify({ token: callback.token, operation: 'outgoing', arguments: { request: { method: 'GET', path: '/items' } } }) });
        return response.json();
      };
      if (calls === 1) {
        // A simultaneous callback needs its own slot. A subsequent one can reuse the first.
        const active = outgoing();
        try {
          await Promise.race([entered.promise, active]);
          assert.equal((await outgoing()).error?.code, 'unavailable');
        } finally { release.resolve(); }
        assert.equal((await active).result.status, intermediateStatus);
      }
      const answer = await outgoing();
      assert.equal((await snapshot()).inflight, route === 'source' || route === 'nested' ? 1 : 0);
      return { output: JSON.stringify(answer.result ?? answer.error), fuelUsed: 1, ms: 1 };
    };
    t.mock.method(host, 'invoke', (_sha: string, _input: string, _limits: unknown, _signal: unknown, callback: FunctionCallback) =>
      invoke(callback));
    t.mock.method(host, 'invokeBatch', (_sha: string, _inputs: string[], _limits: unknown, _signal: unknown, callbacks: FunctionCallback[]) =>
      Promise.all(callbacks.map(invoke)));
    const components = new ComponentFunctions(f.db, async () => host, { egress });
    const document = structuredClone(f.model.document);
    if (kind !== 'in-process') {
      const { sha256 } = await components.upload(Buffer.from('fixture'), principal);
      document.functionTypes[0] = { ...document.functionTypes[0]!, version: '1.0.0', implementation: { kind: 'component', sha256, limits } };
    }
    const functions = new Functions(new Map([['ReadInventory', fetchInventory]]), document.functionTypes, [], components,
      undefined, undefined, resilience);
    const projections = new Map([[provider, { async assertCurrent() {}, async apply() { throw new Error('unused'); } }]]);
    const sources = new Sources(f.db, functions, projections, resilience);
    const model = await f.metadata.publish({ ...document, version: '2' }, {
      describe: m => ({ functions: functions.bindings(m), sources: sources.bindings(m) }),
      checkRelease: m => functions.checkRelease(m),
    }, f.publisher);
    const context = (release = model) => ({
      principal, objects: new Objects(f.db, release, f.access), signal: AbortSignal.timeout(5000),
    });
    const direct = () => functions.invoke(model, 'ReadInventory', {}, context());
    const read = async () => {
      if (route === 'direct') return direct();
      if (route === 'nested') {
        const outer = new Functions(new Map([['ReadInventory', direct]]), f.model.document.functionTypes, [],
          undefined, undefined, undefined, resilience);
        return outer.invoke(f.model, 'ReadInventory', {}, context(f.model));
      }
      if (route === 'batch') {
        const impl = document.functionTypes[0]!.implementation;
        assert.ok(impl?.kind === 'component');
        const ctx = context();
        const [result] = await components.invokeBatch('ReadInventory', impl, [{}], ctx.signal, ctx,
          { source: { name: provider, binding: egress.binding(provider) } });
        assert.ok(result?.ok);
        return result.value;
      }
      return sources.read(model, provider, {}, f.access, undefined, undefined, AbortSignal.timeout(5000));
    };
    assert.deepEqual(await read(), { status: 200, contentType: 'application/json', body: '{}' });
    assert.equal(calls, 1);
    assert.equal((await snapshot()).inflight, 0);
    if (kind === 'in-process') {
      // Work scheduled in the source scope must use a new permit after the source returns.
      const resume = await later.promise;
      const occupied = resilience.acquire(provider, { owner: principal.owner });
      try {
        await assert.rejects(resume(() => egress.send(provider, egress.binding(provider), { method: 'GET', path: '/items' }, {
          mode: 'read', owner: principal.owner, signal: AbortSignal.timeout(5000), authorize: async () => {}, secret: async () => '',
        })), ProviderBudgetExceeded);
      } finally { occupied.release(); }
      assert.equal(calls, 1);
      await assert.rejects(read(), SourceReadFailure);
    } else {
      // The component can return a normal result for an HTTP failure. Keep the provider outcome.
      assert.deepEqual(await read(), { status: 503, contentType: 'application/json', body: '{}' });
    }
    assert.equal((await snapshot()).providerCircuit?.state, 'open');
    if (route === 'batch' || route === 'direct' && kind !== 'in-process') {
      assert.equal((await read() as { code: string }).code, 'unavailable');
    } else {
      await assert.rejects(read(), err => err instanceof ProviderBudgetExceeded && err.reason === 'circuit_open');
    }
    assert.equal(calls, kind === 'in-process' ? 2 : 3);
  });
}

for (const store of ['memory', 'PostgreSQL']) {
  const provider = 'Inventory', owner = principal.owner;
  const connection = { baseUrl: 'https://inventory.example.test/', methods: ['GET'] };
  async function setup(t: TestContext, failureThreshold = 1) {
    const f = store === 'PostgreSQL' ? await fixture() : undefined;
    if (f) t.after(f.close);
    const signal = AbortSignal.timeout(5000);
    const resilience = new ProviderResilience({
      [provider]: { maxConcurrent: 1, circuitBreaker: { failureThreshold, cooldownMs: 60_000 } },
    }, { emitEvents: false, db: f?.db });
    const run = (work: () => Promise<unknown>) => resilience.execute(provider, { owner }, permit =>
      withProviderPermit(resilience, permit, owner, signal, work));
    const read = (egress: ComponentSourceEgress) => egress.send(provider, egress.binding(provider), { method: 'GET', path: '/items' }, {
      mode: 'read', owner, signal, authorize: async () => {}, secret: async () => 'fixture',
    });
    return { resilience, run, read };
  }

  for (const [first, last] of [[404, 503], ['OAuth refusal', 503], [404, 200]] as const) {
    test(`borrowed provider slot counts ${first} then ${last} once (${store})`, async t => {
      const { resilience, run, read } = await setup(t);
      const oauth = { grant: 'client_credentials', tokenUrl: 'https://inventory.example.test/token', clientId: 'test', clientSecret: 'test' };
      let initial = true;
      const egress = new ComponentSourceEgress({ [provider]: { ...connection, ...(first === 'OAuth refusal' && { oauth }) } },
        async url => {
          const start = initial;
          initial = false;
          if (url.pathname === '/token') {
            return { status: start ? 400 : 200, contentType: 'application/json',
              body: JSON.stringify(start ? { error: 'invalid_client' } : { access_token: 'test', token_type: 'bearer' }) };
          }
          return { status: start ? 404 : last, contentType: 'application/json', body: '{}' };
        }, () => {}, undefined, resilience);
      await run(async () => {
        if (first === 'OAuth refusal') await assert.rejects(read(egress), SourceReadFailure);
        else assert.equal((await read(egress)).status, first);
        assert.equal((await read(egress)).status, last);
      });
      const circuit = (await resilience.snapshotAsync(provider)).providerCircuit!;
      assert.equal(circuit.state, last === 503 ? 'open' : 'closed');
      if (last === 200) assert.deepEqual([circuit.windowSamples, circuit.windowFailures], [1, 0]);
    });
  }

  test(`a borrowed provider slot outlives the host deadline until HTTP finishes (${store})`, { timeout: 10_000 }, async t => {
    const { resilience, run, read } = await setup(t, 2);
    const entered = deferred(), finish = deferred();
    const egress = new ComponentSourceEgress({ [provider]: connection }, async () => {
      entered.resolve();
      await finish.promise;
      return { status: 200, contentType: 'application/json', body: '{}' };
    }, () => {}, undefined, resilience);
    let callback: Promise<unknown> | undefined;
    const host = run(async () => {
      callback = read(egress);
      await entered.promise;
      throw new Error('Host deadline');
    });
    try {
      await assert.rejects(host, /Host deadline/);
      assert.equal((await resilience.snapshotAsync(provider)).inflight, 1);
      await assert.rejects(run(async () => true), err => err instanceof ProviderBudgetExceeded && err.reason === 'concurrency');
    } finally {
      finish.resolve();
      await callback;
    }
    assert.equal((await resilience.snapshotAsync(provider)).inflight, 0);
    assert.equal(await run(async () => true), true);
  });
}

test('Sources integrates ProviderResilience with read-reconcile exemption and failure rate threshold', async () => {
  const f = await fixture();
  let clock = 1_700_000_000_000;
  const registry = new MetricsRegistry();
  try {
    let failNext = true;
    const resilience = new ProviderResilience(
      {
        TestInventory: {
          circuitBreaker: {
            failureRateThreshold: 0.5,
            minSamples: 4,
            windowMs: 60_000,
            cooldownMs: 10_000,
            halfOpenMaxConcurrent: 1,
            halfOpenSuccessThreshold: 1,
            allowReadReconcile: true,
          },
        },
      },
      { now: () => clock, registry, emitEvents: false },
    );

    const functions = new Functions(
      new Map([
        ['ReadInventory', async (input: Record<string, unknown>) => {
          if (input.reconcile) return { reconciled: true };
          if (failNext) throw Object.assign(new SourceReadFailure('upstream 503'), { status: 503 });
          return { ok: true };
        }],
      ]),
      f.model.document.functionTypes,
    );
    const projections = new Map([
      ['TestInventory', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }],
    ]);
    const sources = new Sources(f.db, functions, projections, resilience);
    const signal = AbortSignal.timeout(5000);

    // 2 successes + 2 failures = 4 samples with 50% failure rate -> trips circuit open.
    failNext = false;
    await sources.read(f.model, 'TestInventory', {}, f.access, undefined, undefined, signal);
    await sources.read(f.model, 'TestInventory', {}, f.access, undefined, undefined, signal);
    failNext = true;
    await assert.rejects(sources.read(f.model, 'TestInventory', {}, f.access, undefined, undefined, signal), SourceReadFailure);
    assert.equal(resilience.snapshot('TestInventory').providerCircuit?.state, 'closed');
    await assert.rejects(sources.read(f.model, 'TestInventory', {}, f.access, undefined, undefined, signal), SourceReadFailure);
    assert.equal(resilience.snapshot('TestInventory').providerCircuit?.state, 'open');

    // Normal read rejected while open; read-reconcile passes through.
    await assert.rejects(
      sources.read(f.model, 'TestInventory', {}, f.access, undefined, undefined, signal),
      err => err instanceof ProviderBudgetExceeded && err.reason === 'circuit_open',
    );
    const reconciled = await sources.read(
      f.model,
      'TestInventory',
      { reconcile: true },
      f.access,
      undefined,
      undefined,
      signal,
      { allowReadReconcile: true },
    );
    assert.deepEqual(reconciled, { reconciled: true });

    // Cooldown elapses -> half-open probe succeeds -> closes circuit.
    clock += 10_000;
    failNext = false;
    assert.deepEqual(await sources.read(f.model, 'TestInventory', {}, f.access, undefined, undefined, signal), { ok: true });
    assert.equal(resilience.snapshot('TestInventory').providerCircuit?.state, 'closed');
  } finally {
    await f.close();
  }
});

test('Prometheus 0.0.4 exposition, operation-timing bridge, OTel SpanRecorder hooks, and cardinality cap', async () => {
  metrics.reset();
  const recorder = new InMemorySpanRecorder();
  const unregister = registerSpanRecorder(recorder);
  try {
    // 1. Timed operations (both correlated and direct) + error counting + OTel spans.
    await withOperationTiming({ mcpRequestId: 'req-obs-1' }, async () => {
      const value = await timeOperation('function', async () => 'done', 'SearchTrips');
      assert.equal(value, 'done');
      await assert.rejects(
        timeOperation('action_apply', async () => { throw new Error('boom'); }, 'BookTrip'),
        /boom/,
      );
    });
    assert.equal(await timeOperation('result_read', async () => 42, 'CheckReceipt'), 42);

    // 2. Runtime operation event bridging.
    recordOperationEvent('hot_edit_batch', { requests: 5 });
    recordOperationEvent('commit_fallback', { operation: 'BookTrip', reason: 'deadlock', code: '40P01' });
    recordOperationEvent('object_lock_wait', { objectKey: 'high-card-secret-key-999999', mode: 'exclusive', waitMs: 37 });
    recordOperationEvent('provider_circuit_transition', { provider: 'MapApi', scope: 'provider', from: 'closed', to: 'open' });
    recordOperationEvent('provider_resilience_rejected', { provider: 'MapApi', scope: 'provider', reason: 'circuit_open' });

    // 3. HTTP response helper & Express/Node handler factory.
    const textResp = metricsTextResponse();
    assert.equal(textResp.status, 200);
    assert.equal(textResp.contentType, PROMETHEUS_CONTENT_TYPE);
    assert.equal(textResp.headers['content-type'], PROMETHEUS_CONTENT_TYPE);
    assert.equal(textResp.headers['cache-control'], 'no-store');

    let handledStatus = 0;
    let handledHeaders: Record<string, string> = {};
    let handledBody = '';
    const handler = createMetricsHandler();
    handler({}, {
      status(code) { handledStatus = code; return this; },
      set(headers) { handledHeaders = headers; return this; },
      send(body) { handledBody = body; },
    });
    assert.equal(handledStatus, 200);
    assert.equal(handledHeaders['content-type'], PROMETHEUS_CONTENT_TYPE);
    assert.equal(handledBody, textResp.body);

    const prom = textResp.body;
    // Validate Prometheus 0.0.4 structure & contents.
    assert.match(prom, /^# HELP eigos_operation_duration_ms /m);
    assert.match(prom, /^# TYPE eigos_operation_duration_ms histogram$/m);
    assert.match(prom, /eigos_operations_total\{stage="function",operation="SearchTrips",outcome="returned"\} 1/);
    assert.match(prom, /eigos_operations_total\{stage="action_apply",operation="BookTrip",outcome="threw"\} 1/);
    assert.match(prom, /eigos_operation_errors_total\{stage="action_apply",operation="BookTrip"\} 1/);
    assert.match(prom, /eigos_operation_duration_ms_bucket\{stage="function",operation="SearchTrips",outcome="returned",le="\+Inf"\} 1/);
    assert.match(prom, /eigos_operation_duration_ms_count\{stage="function",operation="SearchTrips",outcome="returned"\} 1/);
    assert.match(prom, /eigos_hot_edit_batches_total 1/);
    assert.match(prom, /eigos_hot_edit_batch_size_sum 5/);
    assert.match(prom, /eigos_commit_fallbacks_total\{operation="BookTrip",reason="deadlock"\} 1/);
    assert.match(prom, /eigos_object_lock_waits_total\{mode="exclusive"\} 1/);
    assert.match(prom, /eigos_object_lock_wait_ms_sum\{mode="exclusive"\} 37/);
    assert.match(prom, /eigos_provider_circuit_state\{provider="MapApi",scope="provider"\} 2/);
    assert.match(prom, /eigos_provider_circuit_transitions_total\{provider="MapApi",scope="provider",from="closed",to="open"\} 1/);
    assert.match(prom, /eigos_provider_resilience_rejections_total\{provider="MapApi",scope="provider",reason="circuit_open"\} 1/);
    assert(!prom.includes('high-card-secret-key-999999'), 'objectKey must never appear in Prometheus output');
    assert(!prom.includes('req-obs-1'), 'correlation IDs must never appear in Prometheus output');

    // Verify OTel SpanRecorder received all 3 spans with proper statuses and attributes.
    assert.equal(recorder.spans.length, 3);
    assert.equal(recorder.spans[0]!.name, 'eigos.function');
    assert.equal(recorder.spans[0]!.status, 'ok');
    assert.equal(recorder.spans[0]!.attributes['eigos.operation'], 'SearchTrips');
    assert.equal(recorder.spans[1]!.name, 'eigos.action_apply');
    assert.equal(recorder.spans[1]!.status, 'error');
    assert.equal(recorder.spans[1]!.events.some(e => e.name === 'exception'), true);
    assert.equal(recorder.spans[2]!.name, 'eigos.result_read');
    assert.equal(recorder.spans[2]!.status, 'ok');

    // 4. Verify strict cardinality protection & Prometheus label escaping on a dedicated registry.
    const bounded = new MetricsRegistry({ defaultMaxSeries: 3 });
    const boundedCounter = bounded.counter({
      name: 'test_bounded_requests_total',
      help: 'Help with "quotes"\nand \\slash',
      labelNames: ['route'],
      maxSeries: 3,
    });
    for (let i = 0; i < 20; i++) {
      // Undeclared high-cardinality label `userId` must be ignored; >3 distinct routes fold into __overflow__.
      boundedCounter.inc({ route: `/item/${i}`, userId: `user-${i}` } as Record<string, string>);
    }
    assert.equal(boundedCounter.seriesCount, 4); // 3 normal + 1 __overflow__
    assert.equal(boundedCounter.overflowCount, 17);
    const boundedText = bounded.renderPrometheus();
    assert(!boundedText.includes('user-0'));
    assert.match(boundedText, /test_bounded_requests_total\{route="__overflow__"\} 17/);
    assert.match(boundedText, /# HELP test_bounded_requests_total Help with "quotes"\\nand \\\\slash/);

    // Verify histogram bucket monotonicity & escaping.
    const hist = bounded.histogram({
      name: 'test_latency_ms',
      help: 'Latency',
      labelNames: ['tag'],
      buckets: [10, 50, 100],
    });
    hist.observe(5, { tag: 'a"b\\c' });
    hist.observe(25, { tag: 'a"b\\c' });
    hist.observe(250, { tag: 'a"b\\c' });
    const hText = bounded.renderPrometheus();
    assert.match(hText, /test_latency_ms_bucket\{tag="a\\"b\\\\c",le="10"\} 1/);
    assert.match(hText, /test_latency_ms_bucket\{tag="a\\"b\\\\c",le="50"\} 2/);
    assert.match(hText, /test_latency_ms_bucket\{tag="a\\"b\\\\c",le="100"\} 2/);
    assert.match(hText, /test_latency_ms_bucket\{tag="a\\"b\\\\c",le="\+Inf"\} 3/);
    assert.match(hText, /test_latency_ms_sum\{tag="a\\"b\\\\c"\} 280/);
    assert.match(hText, /test_latency_ms_count\{tag="a\\"b\\\\c"\} 3/);
  } finally {
    unregister();
    metrics.reset();
    // Touch runtimeMetrics to verify reset cleared series cleanly.
    assert.equal(runtimeMetrics.hotEditBatchesTotal.get(), 0);
  }
});

test('Gateway EIGOS_METRICS_ENABLED wiring and runtime event aggregation (access cache, replica & kernel fallbacks)', async () => {
  metrics.reset();
  const f = await fixture();
  const servers: Array<ReturnType<ReturnType<typeof createHostApp>['app']['listen']>> = [];
  let replicaDb: Database | undefined;
  try {
    const token = 'metrics-wiring-integration-token-'.repeat(2);
    const baseEnv = {
      DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
      EIGOS_AUTH_MODE: 'development' as const,
      EIGOS_DEV_TOKEN: token,
    };
    const runtime = { ...f.capabilities, projectTaskResult: (result: unknown) => result };
    const verify = async (t: string) => {
      if (t !== token) throw new Error('bad token');
      return principal;
    };

    // 1. Default config leaves metrics disabled.
    const defaultCfg = readConfig(baseEnv);
    assert.equal(gatewayMetricsOptions(defaultCfg), undefined);

    // 2. EIGOS_METRICS_ENABLED=true mounts Prometheus /metrics via gatewayMetricsOptions & createHostApp.
    const enabledCfg = readConfig({ ...baseEnv, EIGOS_METRICS_ENABLED: 'true' });
    const opts = gatewayMetricsOptions(enabledCfg);
    assert(opts?.metricsHandler);
    assert.equal(opts.metricsRequireAuth, false);

    // Trigger real runtime events: Access cache miss + hit, read-replica fallback, kernel fallback (declined + lost).
    const secretOwner = 'owner-secret-never-in-labels';
    const ownerPrincipal = { owner: secretOwner, scopes: ['ontology:read'] };
    await Access.load(f.db, ownerPrincipal);
    await Access.load(f.db, ownerPrincipal);

    replicaDb = new Database(process.env.EIGOS_TEST_DATABASE_URL!, f.schema.replaceAll('"', ''), f.db.runtimeId, 'postgres://127.0.0.1:1/unreachable');
    const fallbackRows = await replicaDb.readQuery<{ ok: number }>('SELECT 1 AS ok');
    assert.equal(fallbackRows.rows[0]?.ok, 1);

    let lostCount = 0;
    const fakeRegistry = {
      kernelFor: async () => undefined,
      lost: () => { lostCount++; },
    };
    assert.equal(await kernelAnswer(f.db, fakeRegistry, f.model, async () => undefined), undefined);
    assert.equal(await kernelAnswer(f.db, fakeRegistry, f.model, async () => { throw new KernelFailed('restarted', true); }), undefined);
    assert.equal(lostCount, 1);

    const openGateway = createHostApp(enabledCfg, f.db, runtime, f.model.document.id, verify, undefined, opts);
    const openServer = openGateway.app.listen(0, '127.0.0.1');
    servers.push(openServer);
    await once(openServer, 'listening');
    const openBase = `http://127.0.0.1:${(openServer.address() as AddressInfo).port}`;

    const res = await fetch(`${openBase}/metrics`);
    assert.equal(res.status, 200);
    assert.equal(res.headers.get('content-type'), PROMETHEUS_CONTENT_TYPE);
    const body = await res.text();
    assert.match(body, /eigos_access_cache_total\{result="miss"\} [1-9]\d*/);
    assert.match(body, /eigos_access_cache_total\{result="hit"\} [1-9]\d*/);
    assert.match(body, /eigos_read_replica_fallbacks_total\{reason="replica_error"\} 1/);
    assert.match(body, /eigos_kernel_fallbacks_total\{reason="declined"\} 1/);
    assert.match(body, /eigos_kernel_fallbacks_total\{reason="lost"\} 1/);
    assert(!body.includes(secretOwner), 'Owner must never be leaked into Prometheus labels');

    // 3. EIGOS_METRICS_REQUIRE_AUTH=true + custom EIGOS_METRICS_PATH enforces Bearer auth (even when options omitted).
    const authedCfg = readConfig({
      ...baseEnv,
      EIGOS_METRICS_ENABLED: 'true',
      EIGOS_METRICS_REQUIRE_AUTH: 'true',
      EIGOS_METRICS_PATH: '/internal/metrics',
    });
    const authedGateway = createHostApp(authedCfg, f.db, runtime, f.model.document.id, verify);
    const authedServer = authedGateway.app.listen(0, '127.0.0.1');
    servers.push(authedServer);
    await once(authedServer, 'listening');
    const authedBase = `http://127.0.0.1:${(authedServer.address() as AddressInfo).port}`;

    assert.equal((await fetch(`${authedBase}/internal/metrics`)).status, 401);
    const authedRes = await fetch(`${authedBase}/internal/metrics`, { headers: { Authorization: `Bearer ${token}` } });
    assert.equal(authedRes.status, 200);
    assert.match(await authedRes.text(), /eigos_kernel_fallbacks_total\{reason="lost"\} 1/);
  } finally {
    await Promise.all(servers.map(s => {
      s.closeAllConnections();
      return new Promise<void>(resolve => s.close(() => resolve()));
    }));
    await replicaDb?.close();
    await f.close();
    metrics.reset();
  }
});
