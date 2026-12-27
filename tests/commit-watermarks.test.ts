import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { versionOf, type KernelClient } from '../packages/runtime/kernel/client.js';
import { Objects } from '../packages/runtime/objects.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { fixture } from './platform-fixture.js';

test('commit watermarks probe only requested scopes, including sparse and missing owners', async t => {
  const { db, close } = await fixture();
  t.after(close);
  // Most history belongs to a single owner. A reverse scan on commit_seq alone
  // would read all of it looking for the missing owner, or the oldest one.
  await db.query(`INSERT INTO ${db.schema}.change_commits(owner, xact)
    SELECT CASE WHEN n=1 THEN 'rare' WHEN n=24001 THEN 'other' ELSE 'busy' END, n::text::xid8
    FROM generate_series(1, 24001) AS n ORDER BY n`);
  await db.query(`ANALYZE ${db.schema}.change_commits`);
  const scopes = ['missing', 'rare', 'busy', 'rare'];
  const reference = await db.query(`SELECT owner, max(commit_seq)::text AS commit
    FROM ${db.schema}.change_commits WHERE owner=ANY($1::text[]) GROUP BY owner`, [scopes]);
  const calls = t.mock.method(db, 'query').mock;
  assert.deepEqual(await db.getCommitWatermarks([]), {});
  assert.equal(calls.callCount(), 0);
  assert.deepEqual(await db.getCommitWatermarks(scopes), {
    missing: 0,
    ...Object.fromEntries(reference.rows.map(row => [row.owner, Number(row.commit)])),
  });
  assert.equal(calls.callCount(), 1);
  const [sql, values] = calls.calls[0]!.arguments;
  calls.restore();
  const result = await db.query(sql, values);
  assert.equal(result.rows.length, 2, 'Duplicate and missing inputs must not add watermark rows');
  const explained = await db.query('EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) ' + sql, values);
  const plan = explained.rows[0]!['QUERY PLAN'][0].Plan;
  const buffers = plan['Shared Hit Blocks'] + plan['Shared Read Blocks'];
  t.diagnostic(`24,001 commits, three distinct scopes, one statement, ${buffers} shared blocks`);
  assert.ok(buffers < 80, `Three scope probes should not read the history (${buffers} blocks)`);
});

test('kernel watermarks read transaction-local changes and Scenario revision in one statement', async t => {
  const { db, model, access, close } = await fixture();
  t.after(close);
  const kernel = { supports: async () => true } as unknown as KernelClient;
  const scenarios = new Scenarios(db);
  const scenario = await scenarios.create(access, model, { name: 'Watermarks', requestId: randomUUID() });
  const view = await scenarios.view(access, model, scenario.id);
  await db.transaction(async client => {
    const read = async (target: typeof model) => {
      const before = db.queries;
      const version = await versionOf(kernel, target, access, new Objects(db, target, access, client));
      assert.equal(db.queries - before, 1);
      assert.ok(version);
      return version;
    };
    const { rows: [commit] } = await db.query(`INSERT INTO ${db.schema}.change_commits(owner, xact)
      VALUES ($1,pg_current_xact_id()) RETURNING commit_seq`, [access.actorOwner], client);
    const live = await read(model);
    assert.deepEqual(live.scopes, access.readableScopes);
    assert.deepEqual(live.minCommits, { [access.actorOwner]: Number(commit!.commit_seq) });
    await db.query(`UPDATE ${db.schema}.scenarios SET revision=revision+1 WHERE id=$1`, [scenario.id], client);
    const { rows: [shared] } = await db.query(`INSERT INTO ${db.schema}.change_commits(owner, xact)
      VALUES ('shared:public',pg_current_xact_id()) RETURNING commit_seq`, [], client);
    const current = await read(view);
    assert.equal(current.scenario?.revision, scenario.revision + 1);
    assert.deepEqual(current.minCommits, { ...live.minCommits, 'shared:public': Number(shared!.commit_seq) });
  });
});
