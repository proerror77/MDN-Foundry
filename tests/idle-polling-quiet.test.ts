import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { test, type TestContext } from 'node:test';
import type pg from 'pg';
import { dispatchAutomation } from '../apps/indexer/dispatch.js';
import { Worker } from '../apps/worker/worker.js';
import { Actions } from '../packages/runtime/actions.js';
import { Automation } from '../packages/runtime/automation.js';
import { Database } from '../packages/runtime/database.js';
import { Effects } from '../packages/runtime/effects.js';
import { Functions } from '../packages/runtime/functions.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { PipelineSyncScheduler } from '../packages/runtime/pipeline-sync.js';
import {
  PROCESS_NOTIFICATION_INBOX_NOTIFY_CHANNEL,
  PROCESS_NOTIFICATIONS_NOTIFY_CHANNEL,
  PROCESS_NOTIFICATIONS_WAKE_PAYLOAD,
  ProcessNotifications,
  queueNotifications,
} from '../packages/runtime/process-notifications.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { ScheduledActions } from '../packages/runtime/scheduled-actions.js';
import { Tasks, type Task } from '../packages/runtime/tasks.js';

function fakeDatabase(t: TestContext, execute: (sql: string, inTransaction: boolean) => unknown[]) {
  const db = new Database('postgres://127.0.0.1:1/test', 'eigos', 'test', undefined, true);
  t.after(() => db.close());
  const statements: { sql: string; tx: boolean }[] = [];
  const run = (tx: boolean) => async (text: string) => {
    const sql = text.replace(/\s+/g, ' ').trim();
    statements.push({ sql, tx });
    const rows = execute(sql, tx);
    return { rows, rowCount: rows.length };
  };
  Object.assign(db.pool, {
    query: run(false),
    connect: async () => Object.assign(new EventEmitter(), { query: run(true), release() {} }),
  });
  return { db, statements };
}

test('empty-queue runtime probes skip BEGIN/UPDATE/SAVEPOINT/COMMIT across all background queues', async t => {
  const { db, statements } = fakeDatabase(t, (sql) => {
    if (sql.startsWith('SELECT to_regclass')) return [{ present: 'eigos.process_notification_dispatch' }];
    return [];
  });
  const metadata = new Metadata(db);
  const functions = new Functions(new Map(), []);
  const actions = new Actions(db, functions);
  const effects = new Effects(db, new Map());
  const automation = new Automation(db, metadata, actions);
  const scheduled = new ScheduledActions(db, metadata);
  const tasks = new Tasks(db, metadata);
  const pipelineSync = new PipelineSyncScheduler(db, { snapshotStorageRoot: '/tmp', allowedInputRoots: [] });
  const notifications = new ProcessNotifications(db, metadata);
  const scenarios = new Scenarios(db);
  const indexing = new Indexing(db, metadata);

  for (let i = 0; i < 5; i++) {
    assert.equal(await effects.runOne(), false);
    assert.equal(await automation.runOne(), false);
    assert.equal(await scheduled.promoteOne(), false);
    assert.equal(await tasks.claim('scheduled'), undefined);
    assert.equal(await tasks.claim('interactive'), undefined);
    assert.equal(await pipelineSync.tickOne(metadata), null);
    assert.equal(await notifications.deliverOne(), false);
    assert.equal(await scenarios.syncOne(metadata), false);
    assert.equal(await indexing.runOne(), false);
  }

  assert.equal(statements.filter(s => s.tx).length, 0, 'no empty poll should open a transaction');
  assert.equal(statements.filter(s => s.sql.startsWith('BEGIN')).length, 0);
  assert.equal(statements.filter(s => s.sql.startsWith('UPDATE')).length, 0);
  assert.equal(statements.filter(s => s.sql.startsWith('SAVEPOINT')).length, 0);
  for (const table of [
    'action_effects',
    'workflow_runs',
    'scheduled_actions',
    'tasks',
    'pipeline_sync_schedules',
    'process_notification_dispatch',
    'scenarios',
    'index_transactions',
  ]) {
    assert.ok(
      statements.some(s => !s.tx && s.sql.includes(`${db.schema}.${table}`)),
      `expected read-only probe against ${db.schema}.${table}`,
    );
  }
  assert.ok(
    statements.some(s => !s.tx && s.sql.includes(`${db.schema}.index_transactions`) && s.sql.includes('applied_at IS NULL')),
    'index_transactions probe must ignore already-applied canceled rows via applied_at IS NULL',
  );
  assert.equal(
    statements.filter(s => s.sql.startsWith('SELECT to_regclass')).length,
    1,
    'positive process_notification_dispatch table presence should be cached per Database',
  );
});

test('positive read-only probe always rechecks inside a locking transaction', async t => {
  const { db, statements } = fakeDatabase(t, (sql, tx) => {
    if (sql.startsWith('SELECT 1 FROM "eigos".action_effects')) {
      assert.equal(tx, false);
      return [{}];
    }
    if (sql.startsWith('SELECT 1 FROM "eigos".scheduled_actions')) {
      assert.equal(tx, false);
      return [{}];
    }
    if (sql.startsWith('SELECT 1 FROM "eigos".pipeline_sync_schedules')) {
      assert.equal(tx, false);
      return [{}];
    }
    if (sql.startsWith('SELECT 1 FROM "eigos".scenarios')) {
      assert.equal(tx, false);
      return [{}];
    }
    if (sql.startsWith('SELECT 1 FROM "eigos".workflow_runs')) {
      assert.equal(tx, false);
      return [{}];
    }
    if (sql.startsWith('SELECT 1 FROM "eigos".tasks')) {
      assert.equal(tx, false);
      return [{}];
    }
    if (sql.startsWith('SELECT to_regclass')) {
      return [{ present: 'eigos.process_notification_dispatch' }];
    }
    if (sql.startsWith('SELECT 1 FROM "eigos".process_notification_dispatch')) {
      assert.equal(tx, false);
      return [{}];
    }
    if (sql.startsWith('SELECT 1 FROM "eigos".index_transactions')) {
      assert.equal(tx, false);
      return [{}];
    }
    return [];
  });
  const metadata = new Metadata(db);
  const actions = new Actions(db, new Functions(new Map(), []));
  assert.equal(await new Effects(db, new Map()).runOne(), false);
  assert.equal(await new ScheduledActions(db, metadata).promoteOne(), false);
  assert.equal(await new PipelineSyncScheduler(db, { snapshotStorageRoot: '/tmp', allowedInputRoots: [] }).tickOne(metadata), null);
  assert.equal(await new Scenarios(db).syncOne(metadata), false);
  assert.equal(await new Automation(db, metadata, actions).runOne(), false);
  assert.equal(await new Tasks(db, metadata).claim('scheduled'), undefined);
  assert.equal(await new ProcessNotifications(db, metadata).deliverOne(), false);
  assert.equal(await new Indexing(db, metadata).runOne(), false);

  // Every positive probe must open its locking transaction and recheck under lock.
  assert.equal(statements.filter(s => s.sql === 'BEGIN').length, 8);
  assert.equal(statements.filter(s => s.sql === 'COMMIT').length, 8);
  assert.ok(statements.some(s => s.tx && s.sql.includes('action_effects') && s.sql.includes('FOR UPDATE')));
  assert.ok(statements.some(s => s.tx && s.sql.includes('scheduled_actions') && s.sql.includes('FOR UPDATE')));
  assert.ok(statements.some(s => s.tx && s.sql.includes('pipeline_sync_schedules') && s.sql.includes('FOR UPDATE')));
  assert.ok(statements.some(s => s.tx && s.sql.includes('scenarios') && s.sql.includes('FOR UPDATE')));
  assert.ok(statements.some(s => s.tx && s.sql.includes('workflow_runs') && s.sql.includes('FOR UPDATE')));
  assert.ok(statements.some(s => s.tx && s.sql.includes('tasks') && s.sql.includes('FOR UPDATE')));
  assert.ok(statements.some(s => s.tx && s.sql.includes('process_notification_dispatch') && s.sql.includes('FOR UPDATE')));
  assert.ok(statements.some(s => s.tx && s.sql.includes('index_transactions') && s.sql.includes('FOR UPDATE')));
});

test('dispatchAutomation uses listenerIdleMs while LISTEN is healthy, wakes immediately on NOTIFY, and falls back to 1s on disconnect', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 1_000_000 });
  const listener = Object.assign(new EventEmitter(), {
    channels: [] as string[],
    async query(sql: string) {
      if (sql.startsWith('LISTEN ')) this.channels.push(sql.slice(7));
    },
    release() {},
  });
  let connectCount = 0;
  const controller = new AbortController();
  const counts = { obs: 0, changeScan: 0, notifScan: 0, runner: 0, effectWake: 0 };
  const listenerStates: boolean[] = [];

  const loop = dispatchAutomation({
    cleanup: async () => ({ more: false }),
    scans: [
      async () => { counts.obs++; return false; },
      { run: async () => { counts.changeScan++; return false; }, listenerIdleMs: 5000 },
      { run: async () => { counts.notifScan++; return false; }, listenerIdleMs: 5000, wakeOn: 'notifications' },
    ],
    run: async () => { counts.runner++; return false; },
    pool: {
      async connect() {
        connectCount++;
        if (connectCount === 1) return listener as unknown as pg.PoolClient;
        throw new Error('pg unavailable');
      },
    },
  }, controller.signal, 1000, {
    concurrency: 1,
    notificationChannel: PROCESS_NOTIFICATION_INBOX_NOTIFY_CHANNEL,
    runnerListenerIdleMs: 5000,
    onAutomationNotification: () => { counts.effectWake++; },
    onListenerState: (healthy) => { listenerStates.push(healthy); },
  });

  const tick = async (ms: number) => {
    t.mock.timers.tick(ms);
    await new Promise<void>(resolve => setImmediate(() => setImmediate(resolve)));
  };

  try {
    await tick(0);
    assert.deepEqual(listener.channels, ['eigos_automation', 'eigos_changes', PROCESS_NOTIFICATION_INBOX_NOTIFY_CHANNEL]);
    assert.equal(listenerStates.at(-1), true);

    // 60 seconds completely idle with healthy LISTEN:
    // obs stays at 1s (61 ticks); changeScan, notifScan, runner drop from 61 -> 13 ticks (-79%).
    for (let i = 0; i < 60; i++) await tick(1000);
    assert.equal(counts.obs, 61);
    assert.equal(counts.changeScan, 13);
    assert.equal(counts.notifScan, 13);
    assert.equal(counts.runner, 13);

    // Instant wakeup on NOTIFY (0ms delay):
    const beforeChange = counts.changeScan;
    const beforeNotif = counts.notifScan;
    const beforeRunner = counts.runner;
    listener.emit('notification', { channel: 'eigos_changes', payload: new Date().toISOString() });
    listener.emit('notification', { channel: PROCESS_NOTIFICATION_INBOX_NOTIFY_CHANNEL, payload: 'wake' });
    listener.emit('notification', { channel: 'eigos_automation', payload: 'effect' });
    await tick(0);
    assert.equal(counts.changeScan, beforeChange + 1);
    assert.equal(counts.notifScan, beforeNotif + 1);
    assert.equal(counts.runner, beforeRunner + 1);
    assert.equal(counts.effectWake, 1);

    // Disconnect LISTEN -> must revert to 1000ms fallback automatically!
    const preDiscChange = counts.changeScan;
    const preDiscRunner = counts.runner;
    listener.emit('error', new Error('connection lost'));
    await tick(0);
    assert.equal(listenerStates.at(-1), false);
    // Advance 3 seconds while disconnected (reconnect throws): must run at 1s cadence.
    await tick(1000);
    await tick(1000);
    await tick(1000);
    assert.ok(counts.changeScan - preDiscChange >= 3, `expected >=3 disconnected polls, got ${counts.changeScan - preDiscChange}`);
    assert.ok(counts.runner - preDiscRunner >= 3, `expected >=3 disconnected runner polls, got ${counts.runner - preDiscRunner}`);
  } finally {
    controller.abort();
    await loop;
  }
});

test('Worker uses scheduled & pipelineSync nextDelayMs while LISTEN is healthy and wakes immediately on NOTIFY', async t => {
  const prevSlots = process.env.FOUNDRY_WORKER_SLOTS;
  process.env.FOUNDRY_WORKER_SLOTS = '1';
  t.after(() => {
    if (prevSlots === undefined) delete process.env.FOUNDRY_WORKER_SLOTS;
    else process.env.FOUNDRY_WORKER_SLOTS = prevSlots;
  });
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
  const advance = async (ms = 0) => {
    t.mock.timers.tick(ms);
    await new Promise<void>(resolve => setImmediate(() => setImmediate(resolve)));
  };
  const counters = { scheduledPromote: 0, scheduledClaim: 0, scheduledDelayMax: [] as number[], pipelineTick: 0 };
  let listener!: EventEmitter;
  const tasks = {
    db: {
      pool: {
        async connect() {
          listener = new EventEmitter();
          return Object.assign(listener, { async query() {}, release() {} });
        },
      },
      withOwner(_owner: string, fn: () => unknown) { return fn(); },
    },
    registerBackgroundReaper() { return () => {}; },
    async reapDeadLetters() {},
    async claim(lane?: string) {
      if (lane === 'scheduled') counters.scheduledClaim++;
      return undefined;
    },
    async nextInboxDelay() { return 5000; },
    async finish(_task: Task) {},
    async postpone() {},
  };
  const worker = new Worker(
    tasks as unknown as Tasks,
    { async run() {} },
    {
      async promoteOne() { counters.scheduledPromote++; return false; },
      async nextDelayMs(maxMs = 5000) { counters.scheduledDelayMax.push(maxMs); return maxMs; },
    },
    { async run() {} },
    5000,
    {
      async tickOne() { counters.pipelineTick++; return null; },
      async nextDelayMs(maxMs = 5000) { return maxMs; },
    },
  );
  const loop = worker.run();
  t.after(async () => { worker.stop(); await loop; });

  await advance();
  for (let i = 0; i < 60; i++) await advance(1000);
  // Both scheduled & pipelineSync drop from 61 ticks -> 13 ticks in 60s (-79%).
  assert.equal(counters.scheduledPromote, 13);
  assert.equal(counters.scheduledClaim, 13);
  assert.equal(counters.pipelineTick, 13);
  assert.ok(counters.scheduledDelayMax.every(m => m === 5000));

  // NOTIFY eigos_tasks wakes scheduled lane immediately without waiting 5s.
  listener.emit('notification', { channel: 'eigos_tasks', payload: 'scheduled' });
  await advance(0);
  assert.equal(counters.scheduledPromote, 14);
  assert.equal(counters.scheduledClaim, 14);
});

test('ScheduledActions.nextDelayMs and PipelineSyncScheduler.nextDelayMs clamp bounds cleanly', async t => {
  const responses: unknown[][] = [
    [{ delay_ms: 0 }],
    [{ delay_ms: 750 }],
    [{}],
    [{ delay_ms: 99999 }],
    [{ delay_ms: 0 }],
    [{ delay_ms: 1500 }],
    [{}],
  ];
  const { db } = fakeDatabase(t, () => responses.shift() ?? []);
  const metadata = new Metadata(db);
  const scheduled = new ScheduledActions(db, metadata);
  const pipelineSync = new PipelineSyncScheduler(db, { snapshotStorageRoot: '/tmp', allowedInputRoots: [] });

  assert.equal(await scheduled.nextDelayMs(5000), 10);
  assert.equal(await scheduled.nextDelayMs(5000), 750);
  assert.equal(await scheduled.nextDelayMs(5000), 5000);
  assert.equal(await scheduled.nextDelayMs(5000), 5000);

  assert.equal(await pipelineSync.nextDelayMs(5000), 100);
  assert.equal(await pipelineSync.nextDelayMs(5000), 1500);
  assert.equal(await pipelineSync.nextDelayMs(5000), 5000);
});

test('Indexing.run idles at 5s while LISTEN eigos_indexing is healthy, wakes on NOTIFY, and falls back to 1s on disconnect', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 2_000_000 });
  const listener = Object.assign(new EventEmitter(), {
    channels: [] as string[],
    async query(sql: string) {
      if (sql.startsWith('LISTEN ')) this.channels.push(sql.slice(7));
      return { rows: [], rowCount: 0 };
    },
    release() {},
  });
  let connectCount = 0;
  let probes = 0;
  const db = new Database('postgres://127.0.0.1:1/test', 'eigos', 'test', undefined, true);
  t.after(() => db.close());
  Object.assign(db.pool, {
    async query(text: string) {
      if (text.includes('index_transactions')) probes++;
      return { rows: [], rowCount: 0 };
    },
    async connect() {
      connectCount++;
      if (connectCount === 1) return listener;
      throw new Error('pg unavailable');
    },
  });
  const indexing = new Indexing(db, new Metadata(db));
  const controller = new AbortController();
  const tick = async (ms: number) => {
    t.mock.timers.tick(ms);
    await new Promise<void>(resolve => setImmediate(() => setImmediate(resolve)));
  };
  const loop = indexing.run(controller.signal, { partitionCount: 1, workerConcurrency: 1 });
  try {
    await tick(0);
    assert.deepEqual(listener.channels, ['eigos_indexing']);
    for (let i = 0; i < 60; i++) await tick(1000);
    assert.equal(probes, 13, 'healthy LISTEN should reduce 60s idle probes from 61 to 13');

    const beforeNotify = probes;
    listener.emit('notification', { channel: 'eigos_indexing', payload: 'wake' });
    await tick(0);
    assert.equal(probes, beforeNotify + 1, 'NOTIFY eigos_indexing should wake immediately');

    const beforeDisconnect = probes;
    listener.emit('error', new Error('connection lost'));
    await tick(0);
    await tick(1000);
    await tick(1000);
    await tick(1000);
    assert.ok(probes - beforeDisconnect >= 3, `expected >=3 disconnected 1s probes, got ${probes - beforeDisconnect}`);
  } finally {
    controller.abort();
    await loop;
  }
});

test('queueNotifications emits inbox wake on eigos_process_notification_inbox without waking external egress prematurely', async () => {
  const notifies: Array<[string, string]> = [];
  const db = new Database('postgres://127.0.0.1:1/test', 'eigos', 'test', undefined, true);
  try {
    const fakeClient = {
      async query(text: string, params: unknown[] = []) {
        if (text.includes('to_regclass')) return { rows: [{ present: 'eigos.process_notification_dispatch' }], rowCount: 1 };
        if (text.includes('pg_notify')) {
          notifies.push([String(params[0]), String(params[1])]);
          return { rows: [], rowCount: 1 };
        }
        if (text.includes('INSERT INTO') && text.includes('process_notifications')) {
          return {
            rows: [{
              id: params[0],
              owner: params[1],
              actor_owner: params[2],
              tenant_id: params[3],
              ontology: params[4],
              rule_id: params[5],
              request_id: params[6],
              object_ref: JSON.parse(String(params[7])),
              trigger: JSON.parse(String(params[8])),
              scopes: JSON.parse(String(params[9])),
              message: params[10],
              state: params[11],
              available_at: params[12],
              delivered_at: params[13],
              created_at: new Date().toISOString(),
              dedup_key: params[14],
              collapse_window_seconds: params[15],
              collapse_window_until: params[16],
              occurrence_count: 1,
              first_seen_at: params[17],
              last_seen_at: params[17],
              delivery_id: params[18],
              delivery_state: params[19],
              attempt_count: 0,
              egress_target: params[20],
              egress_type: params[21],
              delivery_semantics: params[22],
            }],
            rowCount: 1,
          };
        }
        return { rows: [], rowCount: 0 };
      },
    };
    await queueNotifications(db, fakeClient as never, [{
      owner: 'org:monday',
      ontology: 'MondayV3',
      ruleId: '11111111-1111-4111-8111-111111111111',
      requestId: 'req-inbox-wake-1',
      object: { type: 'Order', id: 'ord-1' },
      trigger: {
        ruleId: '11111111-1111-4111-8111-111111111111',
        revision: 1,
        sequence: '1',
        process: { type: 'Order', to: 'open' },
      },
      scopes: ['ontology:read'],
      message: 'Entered open',
      availableAt: new Date(),
    }]);
    assert.deepEqual(notifies, [[PROCESS_NOTIFICATION_INBOX_NOTIFY_CHANNEL, PROCESS_NOTIFICATIONS_WAKE_PAYLOAD]]);
    assert.equal(notifies.some(([ch]) => ch === PROCESS_NOTIFICATIONS_NOTIFY_CHANNEL), false);
  } finally {
    await db.close();
  }
});
