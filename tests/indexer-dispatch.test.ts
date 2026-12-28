import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { test, type TestContext } from 'node:test';
import type pg from 'pg';
import { dispatchAutomation } from '../apps/indexer/dispatch.js';
import { Access } from '../packages/runtime/access.js';
import { Database } from '../packages/runtime/database.js';
import { Objects } from '../packages/runtime/objects.js';
import { ObservationInterests } from '../packages/runtime/observation-interests.js';

// Exercise the real Database query/transaction paths. Only replace the pg transport.
function database(t: TestContext, execute: (sql: string, inTransaction: boolean) => unknown[]) {
  const db = new Database('postgres://127.0.0.1:1/test', 'eigos', 'test', undefined, true);
  t.after(() => db.close());
  const statements: string[] = [];
  const query = (inTransaction: boolean) => async (text: string) => {
    const sql = text.replace(/\s+/g, ' ').trim();
    statements.push(sql);
    const rows = execute(sql, inTransaction);
    return { rows, rowCount: rows.length };
  };
  Object.assign(db.pool, {
    query: query(false),
    connect: async () => Object.assign(new EventEmitter(), { query: query(true), release() {} }),
  });
  return { db, statements };
}

test('idle observation scans replace BEGIN, locking SELECT and COMMIT with one primary probe', async t => {
  const { db, statements } = database(t, () => []);
  const interests = new ObservationInterests(db);
  const predicate = `FROM ${db.schema}.observation_interests WHERE state='watching' AND next_scan<=now()`;
  for (let i = 0; i < 60; i++) {
    await db.transaction(client => db.query(
      `SELECT * ${predicate} ORDER BY next_scan,id FOR UPDATE SKIP LOCKED LIMIT 1`, [], client,
    ));
  }
  assert.equal(statements.length, 180);
  assert.equal(statements.filter(sql => sql === 'BEGIN').length, 60);
  statements.length = 0;
  for (let i = 0; i < 60; i++) assert.equal(await interests.scanOne(), false);
  assert.equal(statements.length, 60);
  assert.deepEqual([...new Set(statements)], [`SELECT 1 ${predicate} LIMIT 1`]);
  statements.length = 0;
  assert.equal(await db.withOwner('test-owner', () => interests.scanOne()), false);
  assert.match(statements[0]!, /^BEGIN; SET LOCAL eigos.owner TO 'test-owner'/);
  assert.equal(statements.at(-1), 'COMMIT');
});

test('a due probe never substitutes for the ordered locked recheck if a different worker wins', async t => {
  const { db, statements } = database(t, (sql, tx) => {
    if (sql.startsWith('SELECT 1')) {
      assert.equal(tx, false);
      return [{}]; // Another worker resolves or reschedules the row before we acquire a lock.
    }
    if (sql.startsWith('SELECT *')) {
      assert.equal(tx, true);
      assert.match(sql, /WHERE state='watching' AND next_scan<=now\(\) ORDER BY next_scan,id FOR UPDATE SKIP LOCKED LIMIT 1$/);
    }
    return [];
  });
  assert.equal(await new ObservationInterests(db).scanOne(), false);
  assert.deepEqual(statements.map(sql => sql.split(' ')[0]), ['SELECT', 'BEGIN', 'SELECT', 'COMMIT']);
});

test('a notified change with two skipped locks still accelerates a short watch on the third tick', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 100_000 });
  const listener = Object.assign(new EventEmitter(), { query: async () => {}, release() {} });
  const controller = new AbortController();
  const watch = {
    id: 'watch', owner: 'test-owner', watch_commit: '1', watch_scan: null,
    phase: 0, plan: { phases: [{}], object: { type: 'Example', id: 'one' } },
  };
  const attempts: number[] = [];
  let notified = false, acceleratedAt: number | undefined;
  const { db } = database(t, (sql, tx) => {
    if (sql.startsWith('SELECT i.*')) {
      if (!notified || attempts.length >= 3) return [];
      if (!tx) return [watch];
      assert.match(sql, /FOR UPDATE OF i SKIP LOCKED/);
      attempts.push(Date.now());
      return attempts.length <= 2 ? [] : [watch];
    }
    if (sql.startsWith('SELECT coalesce(max(commit_seq)')) return [{ commit: '2' }];
    if (sql.includes('AS touched')) return [{ touched: true, commitCount: 1, windowEnd: '2' }];
    if (sql.includes('next_scan=LEAST(next_scan, now())')) acceleratedAt = Date.now();
    return [];
  });
  const interests = new ObservationInterests(db);
  const loop = dispatchAutomation({
    scans: [since => interests.scanCommittedChanges(since)],
    pool: { connect: async () => listener as unknown as pg.PoolClient },
    cleanup: async () => ({ more: false }),
    run: async () => false,
  }, controller.signal, 1000, { concurrency: 1 });
  const tick = async (ms: number) => {
    t.mock.timers.tick(ms);
    await new Promise<void>(resolve => setImmediate(resolve));
  };
  try {
    await tick(0);
    for (let i = 0; i < 7; i++) await tick(1000);
    await tick(200);
    notified = true;
    const now = Date.now(), deadline = now + 2500;
    listener.emit('notification', { channel: 'eigos_changes', payload: new Date().toISOString() });
    await tick(0);
    await tick(1000);
    await tick(1000);
    assert.deepEqual(attempts, [now, now + 1000, now + 2000]);
    assert.ok(acceleratedAt !== undefined && acceleratedAt < deadline);
  } finally {
    controller.abort();
    await loop;
  }
});

test('two dispatchers skip a locked watch twice, drain other work and retry before a short deadline', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 100_000 });
  const started = Date.now();
  const pending = new Set(['short', 'other']);
  const visits: [string, number][] = [];
  const probes: number[] = [];
  const { db } = database(t, (sql, tx) => {
    const elapsed = Date.now() - started;
    if (sql.startsWith('SELECT 1')) {
      probes.push(elapsed);
      return pending.size ? [{}] : [];
    }
    if (sql.includes('FOR UPDATE SKIP LOCKED')) {
      assert.equal(tx, true);
      // The first row is locked during both the 0s and 1s polling rounds.
      const id = [...pending].find(id => id !== 'short' || elapsed >= 1500);
      if (!id) return [];
      pending.delete(id);
      return [{ id, owner: 'test-owner', scopes: [], ontology: 'test', plan: {} }];
    }
    return [];
  });
  // Record the dispatch time at the handler boundary. No business data or actions are needed.
  t.mock.method(Access, 'load', async () => ({ refresh: async () => {} }));
  t.mock.method(Objects.prototype, 'lockWrites', async () => {});
  const controller = new AbortController();
  const loops = [1, 2].map(() => {
    const interests = new ObservationInterests(db);
    t.mock.method(interests['metadata'], 'active', async () => ({}));
    Object.assign(interests, {
      validate: async () => {},
      drive: async (_graph: Objects, row: { id: string }) => visits.push([row.id, Date.now() - started]),
    });
    return dispatchAutomation({
      scans: [() => interests.scanOne()],
      cleanup: async () => ({ more: false }),
      run: async () => false,
    }, controller.signal, 1000, { concurrency: 1 });
  });
  try {
    for (const ms of [0, 1000, 1000, 499]) {
      t.mock.timers.tick(ms);
      await new Promise<void>(resolve => setImmediate(resolve));
    }
    assert.deepEqual(visits, [['other', 0], ['short', 2000]]);
    assert.equal(pending.size, 0);
    assert.equal(probes.filter(ms => ms === 1000).length, 2);
    assert.equal(probes.filter(ms => ms === 2000).length, 3, 'successful scan immediately checks for backlog');
  } finally {
    controller.abort();
    await Promise.all(loops);
  }
  const count = probes.length;
  t.mock.timers.tick(10000);
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.equal(probes.length, count, 'no polls remain after shutdown');
});
