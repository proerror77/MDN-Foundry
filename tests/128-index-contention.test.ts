import assert from 'node:assert/strict';
import { test, type TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { fixture, principal } from './platform-fixture.js';

async function setup(t: TestContext, lockTimeout = 100) {
  const old = process.env.FOUNDRY_DB_LOCK_TIMEOUT_MS;
  process.env.FOUNDRY_DB_LOCK_TIMEOUT_MS = String(lockTimeout);
  const f = await fixture().finally(() => {
    if (old === undefined) delete process.env.FOUNDRY_DB_LOCK_TIMEOUT_MS;
    else process.env.FOUNDRY_DB_LOCK_TIMEOUT_MS = old;
  });
  t.after(f.close);
  const { db, model } = f;
  const worker = new Indexing(db, f.metadata);
  const source = 'TestInventory';
  const writer = async (owner: string) => {
    await setGrants(db, owner, [...businessGrants(model),
      { resource: resource(model.document.id, 'datasource', source), permission: 'ingest_source' }]);
    return Access.load(db, { ...principal, owner });
  };
  const access = await writer(principal.owner);
  const submit = (name: string, actor = access) => worker.submitNext(actor, model, {
    source, stream: 'records', observedAt: new Date().toISOString(), rows: [{ id: 'record', name }],
  });
  const inspect = (id: string, actor = access) => worker.inspect(actor, model, id);
  const block = (run: () => Promise<void>) => db.transaction(async client => {
    await db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))',
      [db.lockKey('objects', model.release, principal.owner)], client);
    await run();
  });
  return { ...f, worker, writer, submit, inspect, block, access };
}

test('a timed-out head yields to another owner and resumes in order after worker restart', async t => {
  const { db, model, worker, writer, submit, inspect, block } = await setup(t, 30_000);
  const other = await writer('other-owner');
  const first = await submit('first');
  const second = await submit('second');
  const independent = await submit('other', other);
  const original = await inspect(first.id);
  const started = performance.now();
  await block(async () => {
    assert.equal(await worker.runOne(), true);
    const head = await inspect(first.id);
    assert.equal(head.applied_offset, '0');
    assert.equal(head.attempts, 1);
    assert.equal((await inspect(second.id)).attempts, 0);
    assert.equal(await worker.runOne(), true);
    assert.equal((await inspect(independent.id, other)).state, 'applied');
    t.diagnostic('first attempt ' + head.state + ', independent applied at ' + Math.round(performance.now() - started) + ' ms');
  });
  const freshWorker = new Indexing(db);
  await delay(1250);
  for (let i = 0; i < 2; i++) await freshWorker.runOne();
  const head = await inspect(first.id), next = await inspect(second.id);
  t.diagnostic('head ' + head.state + ', attempts ' + head.attempts + ', tail ' + next.state + ', offset ' + next.applied_offset);
  assert.equal(head.state, 'applied');
  assert.equal(head.attempts, 2);
  assert.equal(head.digest, original.digest);
  assert.equal(head.release, original.release);
  assert.equal(next.state, 'applied');
  assert.equal(next.applied_offset, '2');
  const history = await db.query(`SELECT index_tx FROM ${db.schema}.edit_history WHERE projection=$1 AND owner=$2 ORDER BY sequence`,
    [model.projection, principal.owner]);
  assert.deepEqual(history.rows.map(r => r.index_tx), [first.id, second.id]);
  assert.equal((await db.query('SHOW lock_timeout')).rows[0]!.lock_timeout, '30s');
});

test('lock retries stop at the head, roll back partial writes and allow authorized recovery', async t => {
  const { db, schema, worker, model, access, submit, inspect } = await setup(t);
  const first = await submit('first');
  const next = await submit('second');
  // Block the cursor write after ingestBatch has written objects and history.
  await db.query(`CREATE FUNCTION ${db.schema}.stall_cursor() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN PERFORM pg_advisory_xact_lock(hashtextextended(TG_TABLE_SCHEMA,0)); RETURN NEW; END $$;
    CREATE TRIGGER stall_cursor BEFORE UPDATE ON ${db.schema}.index_streams
    FOR EACH ROW EXECUTE FUNCTION ${db.schema}.stall_cursor()`);
  await db.transaction(async client => {
    await db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))', [schema], client);
    for (let attempt = 1; attempt <= 3; attempt++) {
      assert.equal(await worker.runOne(), true);
      const head = await inspect(first.id);
      assert.equal(head.applied_offset, '0');
      assert.equal(head.attempts, attempt);
      assert.equal(head.state, attempt < 3 ? 'pending' : 'failed');
      assert.equal(head.error, 'LockUnavailable');
      assert.equal((await inspect(next.id)).attempts, 0);
      assert.equal((await db.query(`SELECT 1 FROM ${db.schema}.objects WHERE id='record'`)).rowCount, 0);
      assert.equal((await db.query(`SELECT 1 FROM ${db.schema}.edit_history WHERE id='record'`)).rowCount, 0);
      assert.equal(await worker.runOne(), false);
      // Move only the test clock gate, keeping the attempt count and offset intact.
      await db.query(`UPDATE ${db.schema}.index_transactions SET retry_at=now() WHERE id=$1 AND state='pending'`, [first.id]);
    }
  });
  assert.equal(await worker.runOne(), false);
  await worker.retry(access, model, first.id);
  assert.equal(await worker.runOne(), true);
  assert.equal((await inspect(first.id)).attempts, 4);
  assert.equal((await inspect(first.id)).state, 'applied');
  assert.equal(await worker.runOne(), true);
  assert.equal((await inspect(next.id)).applied_offset, '2');
});

test('revocation during lock backoff fails closed on the next attempt', async t => {
  const { db, worker, model, submit, block } = await setup(t);
  const first = await submit('first');
  await block(async () => { assert.equal(await worker.runOne(), true); });
  await setGrants(db, principal.owner, businessGrants(model));
  await db.query(`UPDATE ${db.schema}.index_transactions SET retry_at=now() WHERE id=$1`, [first.id]);
  assert.equal(await worker.runOne(), true);
  const { rows } = await db.query(`SELECT state,attempts,retry_at FROM ${db.schema}.index_transactions WHERE id=$1`, [first.id]);
  assert.deepEqual(rows, [{ state: 'failed', attempts: 2, retry_at: null }]);
  assert.equal(await worker.runOne(), false);
  assert.equal((await db.query(`SELECT 1 FROM ${db.schema}.objects WHERE id='record'`)).rowCount, 0);
});

test('a non-lock cancellation is terminal and does not expose server details', async t => {
  const { db, worker, submit, inspect } = await setup(t);
  const first = await submit('first');
  await db.query(`CREATE FUNCTION ${db.schema}.cancel_cursor() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN RAISE EXCEPTION 'sensitive-detail' USING ERRCODE='57014'; END $$;
    CREATE TRIGGER cancel_cursor BEFORE UPDATE ON ${db.schema}.index_streams
    FOR EACH ROW EXECUTE FUNCTION ${db.schema}.cancel_cursor()`);
  assert.equal(await worker.runOne(), true);
  const head = await inspect(first.id);
  assert.equal(head.state, 'failed');
  assert.equal(head.attempts, 1);
  assert.equal(head.applied_offset, '0');
  assert.doesNotMatch(head.error ?? '', /sensitive-detail/);
  assert.equal(await worker.runOne(), false);
});
