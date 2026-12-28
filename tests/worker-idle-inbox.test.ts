import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { test, type TestContext } from 'node:test';
import { Worker } from '../apps/worker/worker.js';
import { RateLimitedError } from '../packages/core/errors.js';
import type { Task, Tasks } from '../packages/runtime/tasks.js';

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>(done => { resolve = done; });
  return { promise, resolve };
}

async function fixture(t: TestContext, dedicated = true, initialDelay = async () => 5000) {
  const slots = process.env.FOUNDRY_WORKER_SLOTS;
  process.env.FOUNDRY_WORKER_SLOTS = '4';
  t.after(() => {
    if (slots === undefined) delete process.env.FOUNDRY_WORKER_SLOTS;
    else process.env.FOUNDRY_WORKER_SLOTS = slots;
  });
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
  const advance = async (ms = 0) => {
    t.mock.timers.tick(ms);
    // One turn for the claims and another for the batched delay read.
    await new Promise<void>(resolve => setImmediate(() => setImmediate(resolve)));
  };
  const counters = { claims: 0, delays: 0, scheduled: 0, connects: 0, releases: 0 };
  const queue: string[] = [];
  const running: string[] = [];
  const finished: string[] = [];
  const callers = {
    delay: initialDelay,
    claim: async () => queue.shift(),
    run: async () => {},
  };
  let listener: EventEmitter;
  const tasks = {
    db: {
      pool: {
        async connect() {
          counters.connects++;
          listener = new EventEmitter();
          return Object.assign(listener, { async query() {}, release() { counters.releases++; } });
        },
      },
      withOwner(_owner: string, fn: () => unknown) { return fn(); },
    },
    registerBackgroundReaper() { return () => {}; },
    async reapDeadLetters() {},
    async claim(lane?: string) {
      if (lane === 'scheduled') { counters.scheduled++; return; }
      counters.claims++;
      const id = await callers.claim();
      if (id) return { id, owner: 'test', input: {}, created_at: new Date(), updated_at: new Date() };
    },
    async nextInboxDelay() { counters.delays++; return callers.delay(); },
    async finish(task: Task) { finished.push(task.id); },
    async postpone() {},
  };
  const worker = new Worker(
    tasks as unknown as Tasks,
    { async run(task) { running.push(task.id); await callers.run(); } },
    dedicated ? { async promoteOne() { return false; } } : undefined,
    dedicated ? { async run() {} } : undefined,
  );
  const loop = worker.run();
  t.after(async () => { worker.stop(); await loop; });
  await advance();
  return {
    counters, callers, queue, running, finished, advance, worker, loop,
    notify: () => listener.emit('notification', { channel: 'eigos_tasks' }),
    disconnect: () => listener.emit('error', new Error('listener lost')),
  };
}

for (const dedicated of [true, false]) {
  test('empty inbox batches concurrent deadline reads across four slots, dedicated schedule = ' + dedicated, async t => {
    const { counters, advance } = await fixture(t, dedicated);
    assert.equal(counters.claims, 4, 'startup checks all slots concurrently');
    assert.equal(counters.delays, 1);
    for (let tick = 0; tick < 600; tick++) await advance(100);
    assert.equal(counters.claims, 52, '4 startup calls plus four independent claims every 5 seconds');
    assert.equal(counters.delays, 13);
    assert.equal(counters.scheduled, dedicated ? 61 : 0);
  });
}

test('separate callbacks in one turn share one read and leave only the four polling timers', async t => {
  const { callers, counters, notify, advance, worker, loop } = await fixture(t, false);
  callers.claim = () => new Promise(resolve => setImmediate(() => resolve(undefined)));
  notify();
  await advance();
  await advance();
  assert.equal(counters.claims, 8);
  assert.equal(counters.delays, 2);
  assert.equal(worker['waiters'].size, 4);
  worker.stop();
  await loop;
  assert.equal(worker['waiters'].size, 0);
});

test('a notification fans out to all slots even with one claim still pending', async t => {
  const { callers, notify, advance, running, finished, queue } = await fixture(t);
  const held = deferred<string | undefined>();
  const finish = deferred<void>();
  const prior = callers.claim;
  callers.claim = () => { callers.claim = prior; return held.promise; };
  callers.run = () => finish.promise;
  queue.push('a', 'b', 'c');
  notify();
  await advance();
  assert.deepEqual(running, ['a', 'b', 'c']);
  held.resolve('d');
  await advance();
  assert.deepEqual(running, ['a', 'b', 'c', 'd']);
  finish.resolve();
  await advance();
  assert.deepEqual(finished.sort(), ['a', 'b', 'c', 'd']);
});

test('a missed notification drains a backlog before execution finishes', async t => {
  const { callers, queue, running, advance } = await fixture(t);
  const finish = deferred<void>();
  callers.run = () => finish.promise;
  queue.push('a', 'b', 'c', 'd');
  await advance(5000);
  assert.deepEqual(running, ['a', 'b', 'c', 'd']);
  finish.resolve();
  await advance();
});

test('a stalled fallback claim cannot block peers beyond the original five-second deadline', async t => {
  const { callers, counters, queue, running, advance } = await fixture(t);
  const held = deferred<string | undefined>();
  const prior = callers.claim;
  callers.claim = () => { callers.claim = prior; return held.promise; };
  await advance(4900);
  assert.equal(counters.claims, 4);
  queue.push('ready');
  await advance(100);
  assert.deepEqual(running, ['ready']);
  held.resolve(undefined);
  await advance();
});

test('a notification during a delay lookup invalidates the old deadline and preserves a shorter one', async t => {
  const { callers, counters, notify, advance } = await fixture(t);
  const held = deferred<number>();
  callers.delay = () => held.promise;
  notify();
  await advance();
  assert.equal(counters.delays, 2);
  callers.delay = async () => 125;
  notify();
  await advance();
  assert.equal(counters.claims, 11, 'three peers woke without waiting for the old query');
  held.resolve(5000);
  await advance();
  const before = counters.claims;
  await advance(124);
  assert.equal(counters.claims, before);
  await advance(1);
  assert.equal(counters.claims, before + 4);
});

test('one failed delay read backs off only its owner while peers find earlier work', async t => {
  const { callers, counters, notify, advance, queue, running } = await fixture(t);
  const errors = t.mock.method(console, 'error', () => {});
  callers.delay = async () => {
    callers.delay = async () => 100;
    throw new Error('single failure');
  };
  notify();
  await advance();
  assert.equal(counters.delays, 5, 'three peers retry once independently');
  assert.equal(errors.mock.callCount(), 1);
  assert.equal(counters.claims, 8);
  await advance(99);
  assert.equal(counters.claims, 8);
  queue.push('ready');
  await advance(1);
  assert.deepEqual(running, ['ready']);
  assert.equal(counters.claims, 12, 'three peers claimed and one drained after execution');
});

test('all failed delay reads back off independently, reconnect wakes consumers and stop releases sleepers', async t => {
  const errors = t.mock.method(console, 'error', () => {});
  const { callers, counters, notify, disconnect, advance, worker, loop } = await fixture(t);
  callers.delay = async () => { throw new Error('inbox read failed'); };
  notify();
  await advance();
  assert.equal(counters.claims, 8);
  assert.equal(counters.delays, 5);
  assert.equal(errors.mock.callCount(), 4);
  assert.equal(worker['waiters'].size, 5, 'only the schedule and four backoff timers remain');
  callers.delay = async () => 5000;
  await advance(249);
  assert.equal(counters.claims, 8);
  await advance(1);
  assert.equal(counters.claims, 12);
  assert.equal(counters.delays, 6, 'the peers have converged to one healthy read');
  disconnect();
  await advance();
  assert.equal(counters.connects, 2);
  assert.ok(counters.claims >= 16);
  worker.stop();
  await loop;
  const before = counters.claims;
  await advance(30_000);
  assert.equal(counters.claims, before);
  assert.equal(counters.releases, 2);
});

test('a postponement changes the next deadline without waiting for an external notification', async t => {
  const { callers, counters, queue, notify, advance } = await fixture(t);
  const held = deferred<void>();
  callers.run = async () => { await held.promise; throw new RateLimitedError('retry'); };
  queue.push('retrying');
  notify();
  await advance();
  // The other three slots have already seen an empty queue.
  callers.delay = async () => 1000;
  held.resolve();
  await advance();
  const before = counters.claims;
  await advance(999);
  assert.equal(counters.claims, before);
  await advance(1);
  assert.equal(counters.claims, before + 1, 'the returning slot reads its new deadline independently');
});

test('a stalled first delay query does not hide a one-second deadline without NOTIFY', async t => {
  const slow = deferred<number>();
  let initial = true;
  let remaining = 1000;
  const { queue, running, advance, counters } = await fixture(t, true, async () => {
    if (initial) { initial = false; return slow.promise; }
    return remaining;
  });
  try {
    remaining = 990;
    await advance(10);
    assert.equal(counters.delays, 4, 'three healthy slots queried on their own connections');
    await advance(989);
    assert.equal(counters.claims, 4);
    queue.push('due');
    await advance(1);
    assert.deepEqual(running, ['due']);
  } finally {
    slow.resolve(5000);
    await advance();
  }
});

test('a non-conversation task due at 4950 ms is claimed at 5000 ms without NOTIFY', async t => {
  const { queue, running, advance } = await fixture(t);
  await advance(4900);
  await advance(50);
  queue.push('newly-due');
  await advance(49);
  assert.deepEqual(running, []);
  await advance(1);
  assert.deepEqual(running, ['newly-due']);
});

test('claims completed after a remote postponement never reuse an older SQL snapshot', async t => {
  const { callers, counters, notify, advance, queue, running } = await fixture(t);
  const heldClaims = deferred<undefined>();
  const heldDelay = deferred<number>();
  const original = callers.claim;
  callers.claim = () => { callers.claim = () => heldClaims.promise; return original(); };
  callers.delay = () => heldDelay.promise;
  try {
    notify();
    await advance();
    assert.equal(counters.delays, 2, 'first query in flight');
    await advance(2);
    // A different process commits a one-second postponement without NOTIFY.
    callers.delay = async () => 999;
    await advance(1);
    callers.claim = original;
    heldClaims.resolve(undefined);
    await advance();
    assert.equal(counters.delays, 3, 'the late peers share a fresh read immediately');
    await advance(2);
    heldDelay.resolve(5000);
    await advance();
    await advance(996);
    assert.equal(counters.claims, 8);
    queue.push('postponed');
    await advance(1);
    assert.deepEqual(running, ['postponed']);
  } finally {
    heldClaims.resolve(undefined);
    heldDelay.resolve(5000);
    await advance();
  }
});
