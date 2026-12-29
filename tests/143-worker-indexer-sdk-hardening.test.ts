import assert from 'node:assert/strict';
import { EventEmitter, once } from 'node:events';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import type pg from 'pg';
import { createHostApp } from '../apps/gateway/host.js';
import { dispatchAutomation } from '../apps/indexer/dispatch.js';
import { createWorker } from '../apps/worker/start.js';
import { Worker } from '../apps/worker/worker.js';
import { readConfig } from '../packages/core/config.js';
import { geopointJsonSchema } from '../packages/ontology/geospatial.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { DATA_HEALTH_NOTIFY_CHANNEL, DataHealthEngine } from '../packages/runtime/data-health.js';
import { Database } from '../packages/runtime/database.js';
import { ModelEgressGateway } from '../packages/runtime/model-egress.js';
import { Objects } from '../packages/runtime/objects.js';
import { Tasks } from '../packages/runtime/tasks.js';
import {
  ObjectSetBudgetError,
  OntologyClient,
  filterAnd,
  filterNot,
  filterOr,
  geoNear,
  geoWithinBox,
  geoWithinPolygon,
} from '../packages/sdk/client.js';
import { sseData } from '../packages/sdk/event-stream.js';
import { TypedOntologyClient } from '../packages/sdk/typed-client.js';
import { fixture, principal } from './platform-fixture.js';

function deferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

test('Worker renews an active task while every normal connection is checked out', async t => {
  const f = await fixture();
  t.after(() => f.close());
  const tasks = new Tasks(f.db, f.metadata);
  const task = await tasks.submit(principal, { requestId: 'saturated', message: 'hold normal connections' });
  const renew = t.mock.method(tasks, 'renew');
  // Advance only the heartbeat. Connection acquisition and PostgreSQL clocks stay real.
  t.mock.timers.enable({ apis: ['setInterval'] });
  const worker = new Worker(tasks, {
    async run(_task, signal) {
      const held: pg.PoolClient[] = [];
      try {
        while (held.length < f.db.pool.options.max) held.push(await f.db.pool.connect());
        assert.equal(f.db.pool.idleCount, 0);
        t.mock.timers.tick(10_000);
        await renew.mock.calls[0]!.result;
        signal.throwIfAborted();
        return { ok: true };
      } finally {
        for (const connection of held) connection.release();
      }
    },
  });
  await worker.runOne('interactive');
  assert.equal(renew.mock.callCount(), 1);
  const result = await f.db.query(`SELECT state, attempts FROM ${f.db.schema}.tasks WHERE id=$1`, [task.id]);
  assert.deepEqual(result.rows, [{ state: 'completed', attempts: 1 }]);
});

test('renewals share one primary connection without carrying owner permissions or reviving lost leases', async () => {
  const f = await fixture();
  const role = 'eigos_renew_' + f.schema.slice(-24);
  const url = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  url.username = role;
  const db = new Database(url.href, f.schema, f.db.runtimeId, undefined, true);
  const pool = () => db['taskRenewalPool'];
  let roleCreated = false;
  try {
    const queue = new Tasks(f.db, f.metadata);
    await queue.submit(principal, { requestId: 'renew', message: 'scoped renewal' });
    const task = await queue.claim('interactive');
    assert.ok(task);
    await f.db.query(`CREATE ROLE "${role}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS;
      GRANT USAGE ON SCHEMA ${f.db.schema} TO "${role}";
      GRANT SELECT, UPDATE ON ${f.db.schema}.tasks TO "${role}";
      ALTER TABLE ${f.db.schema}.tasks ENABLE ROW LEVEL SECURITY;
      CREATE POLICY renew_scope ON ${f.db.schema}.tasks USING (owner=current_setting('eigos.owner',true))`);
    roleCreated = true;
    const tasks = new Tasks(db, f.metadata);
    const renew = () => db.withOwner(task.owner, () => tasks.renew(task));
    const lease = async () => (await f.db.query<{ until: Date }>(
      `SELECT lease_until AS until FROM ${f.db.schema}.tasks WHERE id=$1`, [task.id],
    )).rows[0]!.until;
    const initial = await lease();
    assert.equal(pool(), undefined);
    await Promise.all([renew(), renew(), renew()]);
    assert.ok(await lease() > initial);
    assert.equal(pool()?.totalCount, 1);
    await assert.rejects(tasks.renew(task), /Execution lease ended/);
    await assert.rejects(db.withOwner('other', () => tasks.renew(task)), /Execution lease ended/);
    await assert.rejects(db.withOwner(task.owner, () => tasks.renew({ ...task, token: null })), /Execution lease ended/);
    await renew();
    await f.db.query(`UPDATE ${f.db.schema}.tasks SET lease_until=now()-interval '1 second' WHERE id=$1`, [task.id]);
    await assert.rejects(renew(), /Execution lease ended/);
  } finally {
    await db.close();
    try {
      if (roleCreated) await f.db.query(`DROP OWNED BY "${role}"; DROP ROLE "${role}"`);
    } finally { await f.close(); }
  }
  assert.equal(pool()?.totalCount, 0);
  await assert.rejects(db.taskRenewalTransaction(async () => {}), /closed/);
});

test('renewal cannot revive a lease that expires while waiting for the task row lock, nor can stale writes commit', async t => {
  const f = await fixture();
  t.after(() => f.close());
  const tasks = new Tasks(f.db, f.metadata, 4);
  const claim = async (requestId: string) => {
    await tasks.submit(principal, { requestId, message: 'write during contention' });
    const task = await tasks.claim('interactive');
    assert.ok(task);
    return task;
  };
  const renew = await claim('locked-renewal');
  const stop = await claim('locked-stop');
  const finish = await claim('locked-finish');
  const postpone = await claim('locked-postpone');
  await tasks.renew(renew); // Warm the dedicated connection before shortening the leases.
  const table = `${f.db.schema}.tasks`;
  const ids = [renew.id, stop.id, finish.id, postpone.id];
  await f.db.query(`UPDATE ${table} SET lease_until=statement_timestamp()+interval '1 second' WHERE id=ANY($1)`, [ids]);
  const { writes, staleRead } = await f.db.transaction(async blocker => {
    await blocker.query(`SELECT id FROM ${table} WHERE id=ANY($1) FOR UPDATE`, [ids]);
    const writes = Promise.allSettled([
      tasks.renew(renew), tasks.requeueAfterStop(stop), tasks.finish(finish, 'completed', null),
      tasks.postpone(postpone, new Date(Date.now() + 60_000).toISOString()),
    ]);
    // Each write waits on a distinct row behind this same transaction and deadline.
    for (;;) {
      const { rows } = await blocker.query(`
        SELECT lease_until > clock_timestamp() AS valid,
          (SELECT count(DISTINCT pid)::int FROM pg_locks WHERE NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid))) AS waiting
        FROM ${table} WHERE id=$1`, [renew.id]);
      assert.ok(rows[0].valid, 'all writes must be blocked before expiry');
      if (rows[0].waiting === ids.length) break;
      await delay(10);
    }
    await blocker.query(`SELECT pg_sleep(GREATEST(0,extract(epoch FROM lease_until-clock_timestamp())))
      FROM ${table} WHERE id=$1`, [renew.id]);
    // This transaction began before expiry. An unlocked read must still check the current time.
    const staleRead = await tasks.current(renew, blocker).catch(error => error);
    return { writes, staleRead };
  });
  for (const result of await writes) {
    assert.equal(result.status, 'rejected');
    assert.match(result.reason.message, /execution lease ended/i);
  }
  assert.match(staleRead?.message ?? '', /execution lease ended/i);
  const result = await f.db.query(`SELECT id FROM ${table} WHERE id=ANY($1) AND state='working'
    AND lease_until<=clock_timestamp() AND attempts=1 AND cooperative_refunds=0`, [ids]);
  assert.equal(result.rowCount, ids.length);
  const next = await new Tasks(f.db, f.metadata).claim('interactive');
  assert.ok(next && ids.includes(next.id));
  assert.equal(next.attempts, 2);
});

test('Worker requeues in-flight tasks cleanly on SIGTERM/stop() instead of marking them failed', async t => {
  const f = await fixture();
  t.after(() => f.close());

  const tasks = new Tasks(f.db, f.metadata);

  // Case 1: agent.run() rejects with AbortError when worker.stop() aborts signal
  const task1 = await tasks.submit(principal, { requestId: 'stop-requeue-abort', message: 'abort during run' });
  const entered1 = deferred<void>();
  const worker1 = new Worker(tasks, {
    async run(_task, signal) {
      entered1.resolve();
      await new Promise<void>((_res, rej) => {
        signal.addEventListener('abort', () => rej(new DOMException('Worker shutting down', 'AbortError')), { once: true });
      });
    },
  });
  const run1 = worker1.runOne();
  await entered1.promise;
  // A worker clock ahead of PostgreSQL must not delay the next claim on shutdown.
  t.mock.timers.enable({ apis: ['Date'], now: Date.now() + 30_000 });
  worker1.stop();
  assert.equal(await run1, true);
  t.mock.timers.reset();

  const row1 = (
    await f.db.query<{ state: string; attempts: number; cooperative_refunds: number; error: string | null; ready: boolean }>(
      `SELECT state, attempts, cooperative_refunds, error, available_at<=clock_timestamp() AS ready
       FROM ${f.db.schema}.tasks WHERE id=$1`,
      [task1.id],
    )
  ).rows[0]!;
  assert.equal(row1.state, 'submitted', 'Aborted in-flight task must be requeued as submitted, not failed');
  assert.equal(row1.attempts, 0, 'Graceful shutdown must refund attempt count');
  assert.equal(row1.cooperative_refunds, 1);
  assert.equal(row1.error, null);
  assert.equal(row1.ready, true, 'Shutdown must make the task immediately available on the database clock');

  // Case 2: agent.run() returns normally after worker.stop() -> signal.throwIfAborted() triggers requeue, NOT failed
  const entered2 = deferred<void>();
  const release2 = deferred<void>();
  const worker2 = new Worker(tasks, {
    async run() {
      entered2.resolve();
      await release2.promise;
      return { done: true };
    },
  });
  const run2 = worker2.runOne();
  await entered2.promise;
  worker2.stop();
  release2.resolve();
  assert.equal(await run2, true);

  const row2 = (
    await f.db.query<{ state: string; attempts: number; cooperative_refunds: number; error: string | null }>(
      `SELECT state, attempts, cooperative_refunds, error FROM ${f.db.schema}.tasks WHERE id=$1`,
      [task1.id],
    )
  ).rows[0]!;
  assert.equal(row2.state, 'submitted', 'Post-run throwIfAborted during worker shutdown must requeue, not fail');
  assert.equal(row2.attempts, 0);
  assert.equal(row2.cooperative_refunds, 2);
  assert.equal(row2.error, null);

  // Case 3: Normal error without worker shutdown still marks task failed
  const worker3 = new Worker(tasks, {
    async run() {
      throw new Error('unexpected business error');
    },
  });
  assert.equal(await worker3.runOne(), true);
  const row3 = (
    await f.db.query<{ state: string; error: string | null }>(
      `SELECT state, error FROM ${f.db.schema}.tasks WHERE id=$1`,
      [task1.id],
    )
  ).rows[0]!;
  assert.equal(row3.state, 'failed');
  assert.ok(row3.error);
});

test('Refunding an attempt keeps an explicit retry deadline', async t => {
  const f = await fixture();
  t.after(() => f.close());
  const tasks = new Tasks(f.db, f.metadata);
  await tasks.submit(principal, { requestId: 'retry-deadline', message: 'retry later' });
  const task = await tasks.claim();
  assert.ok(task);
  await assert.rejects(tasks.postpone(task, 'invalid', { refundAttempt: true }), /Invalid task retry time/);
  const until = new Date(Date.now() + 60_000).toISOString();
  await tasks.postpone(task, until, { refundAttempt: true });
  const row = (await f.db.query<{ available_at: Date; attempts: number }>(
    `SELECT available_at, attempts FROM ${f.db.schema}.tasks WHERE id=$1`, [task.id],
  )).rows[0]!;
  assert.equal(row.available_at.toISOString(), until);
  assert.equal(row.attempts, 0);
  assert.equal(await tasks.claim(), undefined);
});

test('Worker.run() survives initial LISTEN connection failures with retry/backoff and processes tasks after recovery', async t => {
  const f = await fixture();
  t.after(() => f.close());

  const tasks = new Tasks(f.db, f.metadata);
  let listenAttempts = 0;
  let listenSucceeded = false;

  const origConnect = f.db.pool.connect.bind(f.db.pool);
  f.db.pool.connect = ((cb?: unknown) => {
    if (typeof cb === 'function') return (origConnect as (fn: unknown) => unknown)(cb);
    return origConnect().then(client => {
      const origQuery = client.query.bind(client);
      client.query = ((...args: unknown[]) => {
        if (typeof args[0] === 'string' && args[0].includes('LISTEN eigos_tasks') && !args[0].includes('UNLISTEN')) {
          listenAttempts++;
          if (listenAttempts <= 2) {
            return Promise.reject(new Error(`Simulated startup PG hiccup #${listenAttempts}`));
          }
          listenSucceeded = true;
        }
        return (origQuery as (...a: unknown[]) => unknown)(...args);
      }) as typeof client.query;
      return client;
    });
  }) as typeof f.db.pool.connect;
  t.after(() => {
    f.db.pool.connect = origConnect;
  });

  const completed = deferred<string>();
  const worker = new Worker(
    tasks,
    {
      async run(task) {
        completed.resolve(task.id);
        return { ok: true };
      },
    },
    undefined,
    undefined,
    150,
  );

  const loop = worker.run();
  try {
    const deadline = Date.now() + 5_000;
    while (!listenSucceeded) {
      if (Date.now() > deadline) throw new Error(`Timed out waiting for LISTEN recovery (attempts=${listenAttempts})`);
      await delay(25);
    }
    assert.ok(listenAttempts >= 3, 'Expected initial failure + retries before LISTEN succeeded');

    const submitted = await tasks.submit(principal, { requestId: 'post-startup-hiccup', message: 'run after retry' });
    const winner = await Promise.race([completed.promise, delay(5_000).then(() => 'timeout')]);
    assert.equal(winner, submitted.id);
  } finally {
    worker.stop();
    await loop;
  }
});

test('createWorker() always attaches ComputeRegistry runtime even when optional secret/http/dns flags are unset', async t => {
  const f = await fixture();
  t.after(() => f.close());

  const assembled = assembleRuntime(f.db, f.model.resolvedDocument.functionTypes, new Map(), new Map());
  // Clear any previously attached computeRegistry to verify createWorker() attaches unconditionally.
  (assembled.functions as unknown as { computeRegistry?: unknown }).computeRegistry = undefined;

  const customEgress = new ModelEgressGateway({ db: f.db });
  const installed = { ...assembled, projectTaskResult: (value: unknown) => value };
  const worker = createWorker(
    f.db,
    f.metadata,
    installed,
    { model: 'test-noop', async run() {} },
    {},
    { modelEgress: customEgress, dataHealth: false },
  );
  assert.ok(worker);

  const attached = (assembled.functions as unknown as {
    computeRegistry?: { modelEgress?: unknown };
  }).computeRegistry;
  assert.ok(attached, 'createWorker() must unconditionally attach ComputeRegistry');
  assert.equal(attached?.modelEgress, customEgress, 'Attached ComputeRegistry must receive workerModelEgress');
});

test('Worker data-health and data-health-alerts lanes support runOne, startup backlog sweep, NOTIFY wake, backoff, and UNLISTEN', async t => {
  const f = await fixture();
  t.after(() => f.close());

  const tasks = new Tasks(f.db, f.metadata);
  let tickCalls = 0;
  let sweepCalls = 0;
  let sweepMode: 'backlog' | 'empty' | 'unknown' = 'backlog';
  const wakeReceived = deferred<void>();

  const listenedChannels: string[] = [];
  const unlistenedChannels: string[] = [];
  const origConnect = f.db.pool.connect.bind(f.db.pool);
  f.db.pool.connect = ((cb?: unknown) => {
    if (typeof cb === 'function') return (origConnect as (fn: unknown) => unknown)(cb);
    return origConnect().then(client => {
      const origQuery = client.query.bind(client);
      client.query = ((...args: unknown[]) => {
        if (typeof args[0] === 'string') {
          const sql = args[0];
          if (sql.startsWith('LISTEN ')) listenedChannels.push(sql.slice('LISTEN '.length).trim());
          if (sql.startsWith('UNLISTEN ')) unlistenedChannels.push(sql.slice('UNLISTEN '.length).trim());
        }
        return (origQuery as (...a: unknown[]) => unknown)(...args);
      }) as typeof client.query;
      return client;
    });
  }) as typeof f.db.pool.connect;
  t.after(() => {
    f.db.pool.connect = origConnect;
  });

  // 1. Direct runOne('data-health') and runOne('data-health-alerts')
  let oneShotTick = 0;
  let oneShotSweep = 0;
  const directWorker = new Worker(
    tasks,
    { run: async () => null },
    undefined,
    undefined,
    500,
    undefined,
    undefined,
    {
      tickOne: async () => (++oneShotTick === 1 ? { checkId: 'chk-1', status: 'healthy' } : undefined),
      sweepAlerts: async () => (++oneShotSweep === 1
        ? { swept: 2, delivered: 2, unknown: 0, rejected: 0, errors: 0 }
        : { swept: 0, delivered: 0, unknown: 0, rejected: 0, errors: 0 }),
    },
  );
  assert.equal(await directWorker.runOne('data-health'), true);
  assert.equal(await directWorker.runOne('data-health'), false);
  assert.equal(await directWorker.runOne('data-health-alerts'), true);
  assert.equal(await directWorker.runOne('data-health-alerts'), false);

  // 2. Worker.run() autonomous loops + LISTEN eigos_data_health immediate wake + UNLISTEN on stop
  const worker = new Worker(
    tasks,
    { run: async () => null },
    undefined,
    undefined,
    500,
    undefined,
    undefined,
    {
      checkIntervalMs: 120,
      alertSweepIntervalMs: 30_000,
      tickOne: async () => {
        tickCalls++;
        if (tickCalls === 1) throw new Error('transient data-health tick error');
        return undefined;
      },
      sweepAlerts: async () => {
        sweepCalls++;
        if (sweepMode === 'backlog') {
          sweepMode = 'empty';
          return { swept: 1, delivered: 1, unknown: 0, rejected: 0, errors: 0 };
        }
        if (sweepMode === 'unknown') {
          return { swept: 1, delivered: 0, unknown: 1, rejected: 0, errors: 0 };
        }
        if (sweepCalls >= 3) wakeReceived.resolve();
        return { swept: 0, delivered: 0, unknown: 0, rejected: 0, errors: 0 };
      },
    },
  );

  const loop = worker.run();
  try {
    // Wait until startup backlog sweep (call 1) + drain check (call 2) + LISTEN eigos_data_health are established.
    const deadline1 = Date.now() + 5_000;
    while (!listenedChannels.includes(DATA_HEALTH_NOTIFY_CHANNEL) || sweepCalls < 2 || tickCalls < 2) {
      if (Date.now() > deadline1) {
        throw new Error(`Timed out waiting for startup sweep/listen (sweepCalls=${sweepCalls}, tickCalls=${tickCalls}, channels=${listenedChannels})`);
      }
      await delay(25);
    }

    // Trigger PG NOTIFY eigos_data_health -> must wake consumeDataHealthAlerts IMMEDIATELY despite 30s fallback!
    const t0 = performance.now();
    await f.db.query(`SELECT pg_notify($1, $2)`, [DATA_HEALTH_NOTIFY_CHANNEL, JSON.stringify({ type: 'data_health_alert_wake' })]);
    await Promise.race([wakeReceived.promise, delay(3_000).then(() => { throw new Error('Timed out waiting for NOTIFY eigos_data_health wake'); })]);
    assert.ok(performance.now() - t0 < 3_000, 'NOTIFY eigos_data_health must wake alert sweep immediately');

    // Verify delivery_unknown backs off cleanly (does NOT tight-loop!)
    sweepMode = 'unknown';
    const beforeUnknown = sweepCalls;
    await f.db.query(`SELECT pg_notify($1, $2)`, [DATA_HEALTH_NOTIFY_CHANNEL, JSON.stringify({ type: 'data_health_alert_wake' })]);
    await delay(150);
    assert.ok(sweepCalls - beforeUnknown <= 2, `delivery_unknown must back off instead of tight-looping (got ${sweepCalls - beforeUnknown} calls in 150ms)`);
  } finally {
    worker.stop();
    await loop;
  }

  assert.ok(listenedChannels.includes('eigos_tasks'));
  assert.ok(listenedChannels.includes(DATA_HEALTH_NOTIFY_CHANNEL));
  assert.ok(unlistenedChannels.includes('eigos_tasks'));
  assert.ok(unlistenedChannels.includes(DATA_HEALTH_NOTIFY_CHANNEL));
});

test('Worker data-health notifications cannot bypass unresolved backoff or delay shutdown', async t => {
  const f = await fixture();
  t.after(() => f.close());
  let calls = 0;
  const worker = new Worker(
    new Tasks(f.db, f.metadata),
    { run: async () => null },
    undefined, undefined, undefined, undefined, undefined,
    {
      alertSweepIntervalMs: 400,
      tickOne: async () => undefined,
      sweepAlerts: async () => {
        calls++;
        if (calls === 2) return { swept: 1, errors: 1 };
        if (calls === 3) return { swept: 1, delivered: 1 };
        if (calls === 4) return { swept: 0 };
        return { swept: 1, unknown: 1 };
      },
    },
  );

  // Isolate the alert lane so notifications and retry deadlines can be ordered exactly.
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const advance = async (ms: number) => {
    t.mock.timers.tick(ms);
    await new Promise<void>(resolve => setImmediate(resolve));
  };
  const loop = worker['consumeDataHealthAlerts']();
  try {
    worker['wakeDataHealthAlerts'](); // Arrives before the first sweep has settled.
    await advance(0);
    assert.equal(calls, 1, 'in-flight notification must not trigger an immediate retry');
    for (let i = 0; i < 7; i++) worker['wakeDataHealthAlerts']();
    await advance(249);
    assert.equal(calls, 1, 'notifications during backoff must not wake the lane');
    await advance(1);
    assert.equal(calls, 2, 'retry without another notification');
    await advance(399);
    assert.equal(calls, 2, 'a second unresolved sweep must increase the delay');
    await advance(1);
    assert.equal(calls, 4, 'retry at the interval cap and drain a successful batch immediately');
    worker['wakeDataHealthAlerts']();
    await advance(0);
    assert.equal(calls, 5, 'ordinary idle waits must still wake immediately');
  } finally {
    worker.stop();
    t.mock.timers.reset();
  }
  // Stop must interrupt the final unresolved wait without advancing the clock.
  const stopped = await Promise.race([
    loop.then(() => true),
    new Promise<boolean>(resolve => setImmediate(() => resolve(false))),
  ]);
  assert.ok(stopped, 'stop must interrupt backoff');
});

test('Worker notification-egress and alert lanes both resist notifications while delivery is unresolved', async t => {
  const f = await fixture();
  t.after(() => f.close());
  let alerts = 0, egress = 0;
  const worker = new Worker(
    new Tasks(f.db, f.metadata),
    { run: async () => null },
    undefined, undefined, undefined, undefined, undefined,
    {
      tickOne: async () => undefined,
      sweepAlerts: async () => ++alerts === 2 ? { swept: 0 } : { swept: 1, unknown: 1 },
    },
    {
      sweepDeliveries: async () => {
        if (++egress === 2) return { swept: 1, delivered: 1 };
        if (egress === 3) return { swept: 0 };
        return { swept: 1, deliveryUnknown: 1 };
      },
    },
  );
  const notify = () => {
    worker['wakeDataHealthAlerts']();
    worker['wakeNotificationEgress']();
  };
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const advance = async (ms: number) => {
    t.mock.timers.tick(ms);
    await new Promise<void>(resolve => setImmediate(resolve));
  };
  const loops = Promise.all([worker['consumeDataHealthAlerts'](), worker['consumeNotificationEgress']()]);
  try {
    notify();
    await advance(0);
    assert.deepEqual([alerts, egress], [1, 1], 'ignore notifications during the unresolved sweeps');
    for (let i = 0; i < 7; i++) notify();
    await advance(249);
    assert.deepEqual([alerts, egress], [1, 1], 'neither lane should retry early');
    await advance(1);
    assert.deepEqual([alerts, egress], [2, 3], 'both retry on time and egress drains a delivered batch');
    notify();
    await advance(0);
    assert.deepEqual([alerts, egress], [3, 4], 'both idle lanes wake immediately');
  } finally {
    worker.stop();
    t.mock.timers.reset();
  }
  const stopped = await Promise.race([
    loops.then(() => true),
    new Promise<boolean>(resolve => setImmediate(() => resolve(false))),
  ]);
  assert.ok(stopped, 'stop must interrupt both unresolved waits');
});

test('createWorker() wires real DataHealthEngine tickOne and sweepPendingAlertsForWorker end-to-end', async t => {
  const f = await fixture();
  t.after(() => f.close());

  const access = await Access.load(f.db, principal);
  const health = new DataHealthEngine(f.db);
  // Register a check targeting a missing data connection -> deterministic fail-closed 'error' evaluation + external alert!
  const check = await health.registerCheck(access, f.model, {
    name: 'worker-wired-freshness',
    kind: 'freshness',
    target: { kind: 'data_connection', connectionName: 'missing-feed' },
    config: { maxStalenessSeconds: 60 },
    egressTarget: 'webhook:ops-pager',
  });

  const deliveredAlerts: string[] = [];
  const capabilities = {
    ...assembleRuntime(f.db, f.model.resolvedDocument.functionTypes, new Map(), new Map()),
    projectTaskResult: (value: unknown) => value,
  };
  const worker = createWorker(
    f.db,
    f.metadata,
    capabilities,
    { model: 'test-noop', async run() {} },
    {},
    {
      dataHealthIntervalSeconds: 60,
      dataHealthAlertDeliverer: {
        async deliver(alert) {
          deliveredAlerts.push(alert.id);
          return {
            attemptId: `att-${alert.id}`,
            outcome: 'delivered',
            httpStatus: 200,
            receiptId: `rcpt-${alert.id}`,
          };
        },
      },
    },
  );

  // 1. Run autonomous data-health check tick -> evaluates check & emits external pending alert
  assert.equal(await worker.runOne('data-health'), true);
  assert.equal(await worker.runOne('data-health'), false, 'Check should not immediately re-run before interval elapses');

  const pendingBefore = await health.listAlerts(access, f.model, { checkId: check.id });
  assert.equal(pendingBefore.length, 1);
  assert.equal(pendingBefore[0]!.deliveryState, 'pending');

  // 2. Run autonomous data-health-alerts sweep -> delivers alert via configured deliverer & transitions to delivered
  assert.equal(await worker.runOne('data-health-alerts'), true);
  assert.deepEqual(deliveredAlerts, [pendingBefore[0]!.id]);

  const afterSweep = await health.listAlerts(access, f.model, { checkId: check.id });
  assert.equal(afterSweep[0]!.deliveryState, 'delivered');
  assert.equal(afterSweep[0]!.deliveryReceiptId, `rcpt-${pendingBefore[0]!.id}`);
  assert.equal(await worker.runOne('data-health-alerts'), false);
});

class FakePgClient extends EventEmitter {
  released = 0;
  lastReleaseArg: unknown;
  queries: string[] = [];
  constructor(
    private readonly onQuery?: (sql: string) => Promise<void> | void,
    private readonly throwOnRelease = false,
  ) {
    super();
  }
  async query(sql: string) {
    this.queries.push(sql);
    if (this.onQuery) await this.onQuery(sql);
    return { rows: [], rowCount: 0 };
  }
  release(err?: unknown) {
    this.released++;
    this.lastReleaseArg = err;
    if (this.throwOnRelease) throw new Error('client already released by pool');
  }
}

test('dispatchAutomation() never leaks PoolClient on LISTEN failure, mid-connect abort, in-flight reconnect, or release() error', async () => {
  // Case 1: 2nd LISTEN throws after 1st LISTEN succeeded -> client MUST be released with destroy=true
  {
    const created: FakePgClient[] = [];
    const pool = {
      async connect() {
        const client = new FakePgClient(async sql => {
          if (sql.includes('LISTEN eigos_changes')) throw new Error('LISTEN failed');
        });
        created.push(client);
        return client as unknown as pg.PoolClient;
      },
    };
    const ac = new AbortController();
    const run = dispatchAutomation(
      {
        pool,
        cleanup: async () => {
          ac.abort();
          return { more: false };
        },
        scans: [],
        run: async () => false,
      },
      ac.signal,
      20,
    );
    await run;
    assert.ok(created.length >= 1);
    assert.equal(created[0]!.released, 1, 'Initial client whose LISTEN failed must be released exactly once');
    assert.equal(created[0]!.lastReleaseArg, true, 'Initial client whose LISTEN failed must be destroyed on release');
    for (const c of created) {
      assert.equal(c.released, 1, 'Every acquired PoolClient must be released exactly once');
      if (c.queries.some(q => q.includes('LISTEN eigos_changes'))) {
        assert.equal(c.lastReleaseArg, true, 'Client whose LISTEN failed must be destroyed on release');
      }
    }
  }

  // Case 2: signal aborts while pool.connect() is pending -> client released immediately on connect resolution
  {
    const connectStarted = deferred<void>();
    const releaseConnect = deferred<void>();
    const created: FakePgClient[] = [];
    const pool = {
      async connect() {
        connectStarted.resolve();
        await releaseConnect.promise;
        const client = new FakePgClient();
        created.push(client);
        return client as unknown as pg.PoolClient;
      },
    };
    const ac = new AbortController();
    const run = dispatchAutomation(
      {
        pool,
        cleanup: async () => ({ more: false }),
        scans: [],
        run: async () => false,
      },
      ac.signal,
      20,
    );
    await connectStarted.promise;
    ac.abort();
    releaseConnect.resolve();
    await run;
    assert.equal(created.length, 1);
    assert.equal(created[0]!.released, 1, 'Client connected after abort must be released immediately');
    assert.deepEqual(created[0]!.queries, [], 'Aborted client must not execute LISTEN');
  }

  // Case 3: prev.release(true) throws on reconnect + signal aborts while reconnect LISTEN is in flight -> finally awaits reconnecting & releases cleanly
  {
    let connectCount = 0;
    const created: FakePgClient[] = [];
    const reconnectListenStarted = deferred<void>();
    const releaseReconnectListen = deferred<void>();
    const pool = {
      async connect() {
        connectCount++;
        const isFirst = connectCount === 1;
        const client = new FakePgClient(
          isFirst
            ? undefined
            : async sql => {
                if (sql.includes('LISTEN eigos_automation')) {
                  reconnectListenStarted.resolve();
                  await releaseReconnectListen.promise;
                }
              },
          isFirst, // 1st client throws on prev.release(true)
        );
        created.push(client);
        return client as unknown as pg.PoolClient;
      },
    };
    const ac = new AbortController();
    const run = dispatchAutomation(
      {
        pool,
        cleanup: async () => ({ more: false }),
        scans: [async () => false],
        run: async () => false,
      },
      ac.signal,
      15,
    );
    const deadline = Date.now() + 2_000;
    while (created.length < 1 || created[0]!.queries.length < 2) {
      if (Date.now() > deadline) throw new Error('Timed out waiting for initial LISTEN');
      await delay(5);
    }
    // Simulate connection drop -> triggers reconnect on next loop tick
    created[0]!.emit('error', new Error('pg disconnect'));
    await reconnectListenStarted.promise;

    // Abort while reconnect's LISTEN is still in flight; dispatchAutomation must await reconnecting and release client #2!
    ac.abort();
    await delay(30);
    releaseReconnectListen.resolve();
    await run;

    assert.equal(created.length, 2);
    assert.equal(created[0]!.released, 1, 'Broken prev client release attempt must occur once even if it throws');
    assert.equal(created[1]!.released, 1, 'Reconnecting client must be released cleanly in finally/abort path');
  }
});

test('OntologyClient forwards organization in sql(), evaluate(), evaluateStream(), describe() and preserves AbortSignal in getComputeInvocation()', async () => {
  const calls: Array<{ url: string; method: string; body: unknown; signal: AbortSignal | null | undefined }> = [];
  const client = new OntologyClient({
    baseUrl: 'https://sdk.example',
    token: 'tok-org',
    ontology: 'Ops',
    organization: 'org-default',
    fetch: async (input, init) => {
      const url = String(input);
      const body = init?.body ? JSON.parse(String(init.body)) : undefined;
      calls.push({ url, method: init?.method ?? 'GET', body, signal: init?.signal });
      if (init?.headers && new Headers(init.headers).get('accept') === 'text/event-stream') {
        return new Response('data: {"type":"chunk","text":"hi"}\n\ndata: {"type":"result","value":null}\n\n', {
          headers: { 'Content-Type': 'TEXT/EVENT-STREAM; charset=utf-8' },
        });
      }
      return Response.json({ ok: true });
    },
  });

  // 1. sql() forwards default org and supports per-call override
  await client.sql('SELECT 1');
  await client.sql('SELECT 2', { organization: 'org-override' });
  assert.equal(calls[0]!.url, 'https://sdk.example/api/v2/ontologies/Ops/sql/query');
  assert.equal((calls[0]!.body as Record<string, unknown>).organization, 'org-default');
  assert.equal((calls[1]!.body as Record<string, unknown>).organization, 'org-override');

  // 2. evaluate() forwards default org and supports per-call override
  await client.evaluate('ScoreOrder', { id: '1' });
  await client.evaluate('ScoreOrder', { id: '2' }, { organization: 'org-fn' });
  assert.equal(calls[2]!.url, 'https://sdk.example/ontology/functions');
  assert.equal((calls[2]!.body as Record<string, unknown>).organization, 'org-default');
  assert.equal((calls[3]!.body as Record<string, unknown>).organization, 'org-fn');

  // 3. evaluateStream() forwards default org, supports override, and yields { type: 'result', value: null } cleanly
  const streamed: unknown[] = [];
  for await (const ev of client.evaluateStream<null>('StreamOrder', { id: '1' })) streamed.push(ev);
  assert.deepEqual(streamed, [{ type: 'chunk', text: 'hi' }, { type: 'result', value: null }]);
  assert.equal((calls[4]!.body as Record<string, unknown>).organization, 'org-default');

  const streamedOverride: unknown[] = [];
  for await (const ev of client.evaluateStream<null>('StreamOrder', { id: '2' }, { organization: 'org-stream' })) {
    streamedOverride.push(ev);
  }
  assert.equal((calls[5]!.body as Record<string, unknown>).organization, 'org-stream');

  // 4. describe() forwards default org via query param and supports AbortSignal + per-call override
  const describeAc = new AbortController();
  await client.describe(describeAc.signal);
  assert.equal(calls[6]!.url, 'https://sdk.example/ontology?ontology=Ops&organization=org-default');
  assert.equal(calls[6]!.signal, describeAc.signal);

  await client.describe({ organization: 'org-desc', signal: describeAc.signal });
  assert.equal(calls[7]!.url, 'https://sdk.example/ontology?ontology=Ops&organization=org-desc');
  assert.equal(calls[7]!.signal, describeAc.signal);

  // 5. getComputeInvocation() forwards bare AbortSignal AND options object { signal, includeOutcomes, organization }
  const bareAc = new AbortController();
  await client.getComputeInvocation('inv-1', bareAc.signal);
  assert.equal(calls[8]!.signal, bareAc.signal, 'Bare AbortSignal must be forwarded to fetch');
  assert.deepEqual(calls[8]!.body, { invocationId: 'inv-1', _ontology: 'Ops', _organization: 'org-default' });

  const optAc = new AbortController();
  await client.getComputeInvocation('inv-2', { signal: optAc.signal, organization: 'org-comp', includeOutcomes: true });
  assert.equal(calls[9]!.signal, optAc.signal, 'Options.signal must be forwarded to fetch');
  assert.deepEqual(calls[9]!.body, {
    invocationId: 'inv-2',
    includeOutcomes: true,
    _ontology: 'Ops',
    _organization: 'org-comp',
  });
});

test('sseData() handles case-insensitive Content-Type, split UTF-8 BOM, and data: null payloads', async () => {
  const byteResponse = (bytes: Uint8Array, contentType: string) =>
    new Response(
      new ReadableStream({
        start(controller) {
          for (const b of bytes) controller.enqueue(new Uint8Array([b]));
          controller.close();
        },
      }),
      { headers: { 'Content-Type': contentType } },
    );

  const collect = async (res: Response) => {
    const out: string[] = [];
    for await (const item of sseData(res, 4096)) out.push(item);
    return out;
  };

  // Case-insensitive Content-Type + split UTF-8 BOM + data: null + empty data + internal BOM preserved
  const payload = new TextEncoder().encode('\uFEFFdata: null\n\ndata: {"a":1}\n\ndata:\n\ndata: \uFEFFinner\n\n');
  const events = await collect(byteResponse(payload, 'TEXT/EVENT-STREAM; charset=UTF-8'));
  assert.deepEqual(events, ['null', '{"a":1}', '', '\uFEFFinner']);

  // Mixed casing without charset
  const simple = new TextEncoder().encode('data: null\r\n\r\n');
  assert.deepEqual(await collect(byteResponse(simple, 'Text/Event-Stream')), ['null']);

  // BOM-only empty stream ends cleanly with 0 events
  assert.deepEqual(await collect(byteResponse(new Uint8Array([0xef, 0xbb, 0xbf]), 'text/event-stream')), []);

  // evaluateStream rejects bare `data: null` cleanly with Error('Function stream failed'), never TypeError
  const badStreamClient = new OntologyClient({
    baseUrl: 'https://sdk.example',
    token: 'tok',
    fetch: async () => new Response('data: null\n\n', { headers: { 'Content-Type': 'Text/Event-Stream' } }),
  });
  await assert.rejects(
    async () => {
      for await (const _ev of badStreamClient.evaluateStream('Fn', {})) {
        // unreachable
      }
    },
    (err: unknown) => err instanceof Error && err.message === 'Function stream failed',
  );
});

test('SDK ObjectSet & TypedObjectSet query combinators ($or, $not, geospatial) execute end-to-end against Gateway + Postgres', async t => {
  const f = await fixture();
  t.after(() => f.close());

  const doc: OntologyDocument = {
    id: 'GeoSdkOps',
    version: '1.0.0',
    objectTypes: [
      {
        apiName: 'Place',
        displayName: 'Place',
        description: 'Geolocated place',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'Place ID', schema: { type: 'string' }, required: true },
          name: { description: 'Place name', schema: { type: 'string' }, required: true },
          category: { description: 'Category', schema: { type: 'string' }, required: true },
          rating: { description: 'Rating', schema: { type: 'number' }, required: true },
          archived: { description: 'Archived flag', schema: { type: 'boolean' }, required: true },
          location: { description: 'Coordinates', schema: geopointJsonSchema, required: true },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    functionTypes: [],
    actionTypes: [],
    dataSources: [],
  };

  await setGrants(f.db, 'publisher', [
    { resource: 'PlatformFixture', permission: 'manage_definition' },
    { resource: 'GeoSdkOps', permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const runtime = assembleRuntime(f.db, [], new Map(), new Map());
  const model = await f.metadata.publish(doc, runtime, f.publisher);
  await setGrants(f.db, principal.owner, businessGrants(model));
  const access = await Access.load(f.db, principal);
  const objects = new Objects(f.db, model, access);

  await objects.create(
    { type: 'Place', id: 'p-bund' },
    { id: 'p-bund', name: 'Bund Cafe', category: 'cafe', rating: 4.8, archived: false, location: { lat: 31.2397, lng: 121.4906, crs: 'WGS84' } },
  );
  await objects.create(
    { type: 'Place', id: 'p-square' },
    { id: 'p-square', name: 'Peoples Square Bakery', category: 'bakery', rating: 4.5, archived: false, location: { lat: 31.2304, lng: 121.4737, crs: 'WGS84' } },
  );
  await objects.create(
    { type: 'Place', id: 'p-hole' },
    { id: 'p-hole', name: 'Hole Park', category: 'park', rating: 4.9, archived: false, location: { lat: 31.235, lng: 121.482, crs: 'WGS84' } },
  );
  await objects.create(
    { type: 'Place', id: 'p-archived' },
    { id: 'p-archived', name: 'Old Cafe', category: 'cafe', rating: 4.9, archived: true, location: { lat: 31.2305, lng: 121.4738, crs: 'WGS84' } },
  );
  await objects.create(
    { type: 'Place', id: 'p-far' },
    { id: 'p-far', name: 'Pudong Hub', category: 'hub', rating: 3.9, archived: false, location: { lat: 31.1443, lng: 121.8083, crs: 'WGS84' } },
  );

  const token = 'geo-combinator-sdk-token-'.repeat(2);
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: token,
  });
  const server = createHostApp(
    config,
    f.db,
    { ...runtime, projectTaskResult: value => value },
    'GeoSdkOps',
    async () => principal,
  ).app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  type GeoBindings = {
    objects: {
      Place: {
        id: string;
        name: string;
        category: string;
        rating: number;
        archived: boolean;
        location: { lat: number; lng: number; crs: 'WGS84' | 'GCJ-02' };
      };
    };
    actions: {};
    functions: {};
  };

  const client = new OntologyClient({ baseUrl, token, ontology: 'GeoSdkOps' });
  const typed = new TypedOntologyClient<GeoBindings>(client);

  // 1. Wire-format inspection: whereOr/or + whereNot/not + near + bbox + immutability
  const baseSet = typed.objectSet('Place');
  const composed = baseSet
    .where({ archived: false })
    .or({ category: 'cafe' }, { rating: { $gte: 4.9 } })
    .not({ name: 'Hole Park' })
    .near('location', { crs: 'WGS84', lat: 31.235, lng: 121.482, meters: 2_500 });
  assert.deepEqual(baseSet.toQuery(), { type: 'Place' }, 'ObjectSet builder must stay immutable');
  assert.deepEqual(composed.toQuery(), {
    type: 'Place',
    where: { archived: false },
    filter: {
      op: 'all',
      predicates: [
        {
          op: 'any',
          predicates: [
            { op: 'eq', property: 'category', value: 'cafe' },
            { op: 'gte', property: 'rating', value: 4.9 },
          ],
        },
        { op: 'not', predicate: { op: 'eq', property: 'name', value: 'Hole Park' } },
        { op: 'withinDistanceMeters', property: 'location', crs: 'WGS84', lat: 31.235, lng: 121.482, meters: 2_500 },
      ],
    },
  });

  // Execute live against Gateway!
  const composedRes = await composed.orderBy([{ property: 'id', direction: 'asc' }]).all();
  assert.deepEqual(composedRes.map(p => p.ref.id), ['p-bund']);

  // 2. Untyped client.objectSet() with filter-object DSL ($or + $not + $near)
  const nearCentral = await client
    .objectSet('Place')
    .where({
      $or: [{ category: 'cafe' }, { category: 'bakery' }],
      $not: { archived: true },
      location: { $near: { crs: 'WGS84', lat: 31.2304, lng: 121.4737, meters: 2_500 } },
    })
    .orderBy([{ property: 'id', direction: 'asc' }])
    .all();
  assert.deepEqual(nearCentral.map(p => p.ref.id), ['p-bund', 'p-square']);

  // 3. withinBox / bbox + intersects (bbox & polygon with hole exclusion!)
  const bboxRes = await typed
    .objectSet('Place')
    .withinBox('location', { crs: 'WGS84', minLat: 31.233, minLng: 121.480, maxLat: 31.242, maxLng: 121.495 })
    .orderBy([{ property: 'id', direction: 'asc' }])
    .all();
  assert.deepEqual(bboxRes.map(p => p.ref.id), ['p-bund', 'p-hole']);

  const polygonWithHole = {
    type: 'Polygon' as const,
    coordinates: [
      [
        [121.470, 31.228],
        [121.495, 31.228],
        [121.495, 31.243],
        [121.470, 31.243],
        [121.470, 31.228],
      ] as [number, number][],
      [
        [121.480, 31.233],
        [121.485, 31.233],
        [121.485, 31.237],
        [121.480, 31.237],
        [121.480, 31.233],
      ] as [number, number][],
    ],
  };
  const polygonRes = await typed
    .objectSet('Place')
    .within('location', { crs: 'WGS84', polygon: polygonWithHole })
    .whereNot({ archived: true })
    .orderBy([{ property: 'id', direction: 'asc' }])
    .all();
  assert.deepEqual(polygonRes.map(p => p.ref.id), ['p-bund', 'p-square']);

  const intersectsRes = await client
    .objectSet('Place')
    .intersects('location', { crs: 'WGS84', polygon: polygonWithHole })
    .not({ archived: true })
    .orderBy([{ property: 'id', direction: 'asc' }])
    .all();
  assert.deepEqual(intersectsRes.map(p => p.ref.id), ['p-bund', 'p-square']);

  // 4. Standalone helpers + TypedOntologyClient.query() with filter-object DSL
  const helperQuery = await typed.query({
    type: 'Place',
    filter: filterAnd(
      filterOr(
        geoNear('location', { crs: 'WGS84', lat: 31.1443, lng: 121.8083, meters: 500 }),
        geoWithinBox('location', { crs: 'WGS84', minLat: 31.239, minLng: 121.490, maxLat: 31.241, maxLng: 121.492 }),
      ),
      filterNot({ archived: true }),
    ),
    orderBy: [{ property: 'id', direction: 'asc' }],
  });
  assert.deepEqual(helperQuery.items.map(p => p.ref.id), ['p-bund', 'p-far']);

  // Direct geoWithinPolygon helper check
  assert.deepEqual(
    geoWithinPolygon('location', { crs: 'WGS84', polygon: polygonWithHole }),
    { op: 'withinPolygon', property: 'location', crs: 'WGS84', polygon: polygonWithHole },
  );

  // 5. Untyped ObjectSet budget guard throws ObjectSetBudgetError
  await assert.rejects(
    client.objectSet('Place').all({ maxObjects: 1 }),
    (err: unknown) => err instanceof ObjectSetBudgetError && err.budget === 'maxObjects',
  );

  // 6. Fail-closed validation on empty/unknown combinators
  assert.throws(() => client.objectSet('Place').whereOr([]), /at least one/);
  assert.throws(() => client.objectSet('Place').where({ $bogus: 1 } as never), /Unsupported filter combinator/);
  assert.throws(() => client.objectSet('Place').where({ name: { $bogus: 1 } as never }), /Unsupported filter operator/);
});
