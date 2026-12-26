import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { test } from 'node:test';
import { setImmediate } from 'node:timers/promises';
import type pg from 'pg';
import { Database } from '../packages/runtime/database.js';

const url = 'postgres://127.0.0.1:1/synthetic';

function checkout(pool: pg.Pool, run: (sql: string) => unknown[] = () => []) {
  const statements: string[] = [];
  const releases: (boolean | Error | undefined)[] = [];
  const client = Object.assign(new EventEmitter(), {
    async query(sql: string) {
      statements.push(sql);
      return { rows: run(sql) };
    },
    release(discard?: boolean | Error) { releases.push(discard); },
  });
  Object.assign(pool, { connect: async () => client });
  return { client, statements, releases };
}

test('idle transaction timeout between statements rejects the transaction and evicts the client', async t => {
  const db = new Database(url, 'eigos', 'synthetic');
  t.after(() => db.close());
  const { client, statements, releases } = checkout(db.pool);
  const timeout = Object.assign(new Error('idle-in-transaction timeout'), { code: '25P03' });
  await assert.rejects(db.transaction(async () => {
    // pg emits asynchronously, outside the promise for any individual query.
    process.nextTick(() => {
      client.emit('error', timeout);
      client.emit('error', new Error('connection terminated'));
    });
    await setImmediate();
    return 'must never be committed';
  }), error => error === timeout);
  assert.deepEqual(statements, ['BEGIN']);
  assert.deepEqual(releases, [true]);
  assert.equal(client.listenerCount('error'), 0);

  const replacement = checkout(db.pool);
  assert.equal(await db.transaction(async () => 7), 7);
  assert.deepEqual(replacement.statements, ['BEGIN', 'COMMIT']);
});

test('failed rollback discards the connection while preserving the original transaction error', async t => {
  const db = new Database(url, 'eigos', 'synthetic');
  t.after(() => db.close());
  const original = new Error('action failed');
  const { client, statements, releases } = checkout(db.pool, sql => {
    if (sql === 'ROLLBACK') throw new Error('rollback failed');
    return [];
  });
  await assert.rejects(db.transaction(async () => { throw original; }), error => error === original);
  assert.deepEqual(statements, ['BEGIN', 'ROLLBACK']);
  assert.deepEqual(releases, [true]);
  assert.equal(client.listenerCount('error'), 0);
});

test('healthy transactions and successful rollbacks do not accumulate error listeners or evict the client', async t => {
  const db = new Database(url, 'eigos', 'synthetic');
  t.after(() => db.close());
  const { client, releases } = checkout(db.pool);
  const otherListener = () => {};
  client.on('error', otherListener);
  for (let i = 0; i < 12; i++) {
    assert.equal(await db.transaction(async () => i), i);
    await assert.rejects(db.transaction(async () => { throw new Error('cancelled'); }), /cancelled/);
    assert.deepEqual(client.listeners('error'), [otherListener]);
  }
  assert.equal(releases.length, 24);
  assert.ok(releases.every(value => !value));
});

test('disconnected read-only replica is discarded and existing read-only primary fallback remains intact', async t => {
  const db = new Database(url, 'eigos', 'synthetic', url, false, false, 'strong');
  t.after(() => db.close());
  Object.assign(db.pool, { query: async () => ({ rows: [{ id: 'test', position: '0/1' }] }) });
  const replica = checkout(db.queryPool!, sql => {
    if (sql.includes('storage_identity')) return [{ id: 'test', current: true }];
    if (sql === 'SELECT 1') replica.client.emit('error', new Error('lost connection'));
    return [];
  });
  const primary = checkout(db.pool, () => [{ value: 1 }]);
  assert.deepEqual((await db.readQuery('SELECT 1')).rows, [{ value: 1 }]);
  assert.equal(replica.statements.includes('COMMIT'), false);
  assert.deepEqual(replica.releases, [true]);
  assert.deepEqual(primary.statements, ['BEGIN READ ONLY', 'SELECT 1', 'COMMIT']);
  assert.equal(replica.client.listenerCount('error'), 0);
  assert.equal(primary.client.listenerCount('error'), 0);
});
