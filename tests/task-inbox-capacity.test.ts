import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { on } from 'node:events';
import { test } from 'node:test';
import { Automation } from '../packages/runtime/automation.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { fixture, principal } from './platform-fixture.js';

test('a full owner does not keep the inbox polling or hide the next runnable deadline', async t => {
  const f = await fixture();
  t.after(() => f.close());
  const tasks = new Tasks(f.db, f.metadata, 1);
  const table = f.db.schema + '.tasks';
  await tasks.submit(principal, { requestId: 'busy', message: 'working' });
  const busy = await tasks.claim('interactive');
  assert.ok(busy);
  const queued = await tasks.submit(principal, { requestId: 'pending', message: 'waiting', conversationId: 'a' });
  await f.db.query(`UPDATE ${table} SET available_at=now() WHERE id=$1`, [queued.id]);
  assert.equal(await tasks.claim('interactive'), undefined);
  assert.equal(await tasks.nextInboxDelay(), 5000);

  const other = { ...principal, owner: 'another-owner' };
  const job = await tasks.submit(other, { requestId: 'other', message: 'ready', conversationId: 'b' });
  const delay = await tasks.nextInboxDelay();
  assert.ok(delay > 10 && delay <= 2000, `expected the other owner's batch deadline, got ${delay}`);
  await f.db.query(`UPDATE ${table} SET available_at=now() WHERE id=$1`, [job.id]);
  assert.equal((await tasks.claim('interactive'))?.id, job.id);

  // Expiry frees the slot without a notification, even if the old task ran out of attempts.
  await f.db.query(`UPDATE ${table} SET lease_until=now()+interval '3 seconds', attempts=max_attempts WHERE id=$1`, [busy.id]);
  const expiry = await tasks.nextInboxDelay();
  assert.ok(expiry > 10 && expiry <= 3000, `expected a wakeup by lease expiry, got ${expiry}`);
  await f.db.query(`UPDATE ${table} SET lease_until=now()-interval '1 second' WHERE id=$1`, [busy.id]);
  assert.equal((await tasks.claim('interactive'))?.id, queued.id);
});

test('a missed claim backs off on locked conversations and expired leases without hiding nearer deadlines', async t => {
  const f = await fixture();
  t.after(() => f.close());
  const tasks = new Tasks(f.db, f.metadata, 1);
  const table = f.db.schema + '.tasks';
  const job = await tasks.submit(principal, { requestId: 'locked', message: 'ready', conversationId: 'a' });
  const other = await tasks.submit(principal, { requestId: 'other', message: 'later', conversationId: 'b' });
  await f.db.query(`UPDATE ${table} SET available_at=now() WHERE id=$1`, [job.id]);
  for (const state of ['submitted', 'expired']) {
    await f.db.query(`UPDATE ${table} SET available_at=now()+interval '1 minute' WHERE id=$1`, [other.id]);
    if (state === 'expired') {
      await f.db.query(`UPDATE ${table} SET lease_until=now()-interval '1 second' WHERE id=$1`, [job.id]);
    }
    await f.db.transaction(async client => {
      await f.db.query(`SELECT id FROM ${table} WHERE id=$1 FOR UPDATE`, [job.id], client);
      assert.equal(await tasks.claim('interactive'), undefined);
      assert.equal(await tasks.nextInboxDelay(), 250, state);
      await f.db.query(`UPDATE ${table} SET available_at=now()+interval '150 ms' WHERE id=$1`, [other.id]);
      const delay = await tasks.nextInboxDelay();
      assert.ok(delay > 0 && delay <= 150, `nearer deadline was hidden by ${state} retry`);
    });
    assert.equal((await tasks.claim('interactive'))?.id, job.id);
  }
});

test('an expired lease can be retried without blocking another conversation behind its lock', async t => {
  const f = await fixture();
  t.after(() => f.close());
  const tasks = new Tasks(f.db, f.metadata, 1);
  const table = f.db.schema + '.tasks';
  const first = await tasks.submit(principal, { requestId: 'first', message: 'retry', conversationId: 'a' });
  await f.db.query(`UPDATE ${table} SET available_at=now()-interval '1 minute' WHERE id=$1`, [first.id]);
  assert.equal((await tasks.claim('interactive'))?.id, first.id);
  await f.db.query(`UPDATE ${table} SET lease_until=now()-interval '1 second' WHERE id=$1`, [first.id]);
  assert.equal(await tasks.nextInboxDelay(), 250);
  const second = await tasks.submit(principal, { requestId: 'second', message: 'ready', conversationId: 'b' });
  await f.db.query(`UPDATE ${table} SET available_at=now() WHERE id=$1`, [second.id]);
  await f.db.transaction(async client => {
    await f.db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))',
      [f.db.lockKey('task-inbox-claim', principal.owner, 'a')], client);
    const claimed = await tasks.claim('interactive');
    assert.ok(claimed);
    assert.equal(claimed.id, second.id);
    assert.equal(await tasks.nextInboxDelay(), 5000, 'expired work must also wait for an owner slot');
    await tasks.finish(claimed, 'completed', null);
  });
  assert.equal((await tasks.claim('interactive'))?.id, first.id);
});

test('releasing an owner slot wakes another worker even when the running task has no conversation', async t => {
  const f = await fixture();
  t.after(() => f.close());
  const tasks = new Tasks(f.db, f.metadata, 1);
  const listener = await f.db.pool.connect();
  try {
    for (const state of ['completed', 'failed', 'canceled', 'postponed', 'proposal-canceled'] as const) {
      await tasks.submit(principal, { requestId: state, message: 'occupy slot' });
      const active = await tasks.claim('interactive');
      assert.ok(active);
      const runId = randomUUID();
      if (state === 'proposal-canceled') {
        await f.db.query(`INSERT INTO ${f.db.schema}.workflow_runs
          (id,owner,ontology,release,request_id,digest,body,object_ref,scopes,state,proposal_task)
          VALUES ($1,$2,$3,$4,'proposal','d','{}','{}','[]','waiting-proposal',$5)`,
          [runId, principal.owner, f.model.document.id, f.model.release, active.id]);
      }
      const waiting = await tasks.submit(principal, { requestId: 'waiting-' + state, message: 'waiting', conversationId: state });
      await f.db.query(`UPDATE ${f.db.schema}.tasks SET available_at=now() WHERE id=$1`, [waiting.id]);
      await listener.query('LISTEN eigos_tasks');
      // LISTEN is database-wide. Ignore other test schemas using the same channel.
      const { rows: [sender] } = await f.db.query<{ pid: number }>('SELECT pg_backend_pid() AS pid');
      const wakes = on(listener, 'notification', { signal: AbortSignal.timeout(5000) });
      if (state === 'canceled') assert.ok(!('wake' in await tasks.cancel(principal, active.id)));
      else if (state === 'proposal-canceled') {
        const automation = new Automation(f.db, f.metadata, f.capabilities.actions);
        await automation.cancel(f.access, f.model, runId);
        assert.equal((await tasks.get(principal, active.id)).state, 'canceled');
      }
      else if (state === 'postponed') await tasks.postpone(active, new Date(Date.now() + 60_000).toISOString());
      else await tasks.finish(active, state, null);
      for await (const [wake] of wakes) {
        if (wake.processId !== sender!.pid) continue;
        assert.equal(wake.payload, 'ready', state);
        break;
      }
      await listener.query('UNLISTEN eigos_tasks');
      const next = await tasks.claim('interactive');
      assert.ok(next);
      assert.equal(next.id, waiting.id, state);
      await tasks.finish(next, 'completed', null);
    }
  } finally { listener.release(true); }
});
