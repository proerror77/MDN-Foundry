import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createHash } from 'node:crypto';
import { runLoad } from './bench-kernel-load.mjs';
import { checkpointFixture, createFixtureSchema, freezeData, prepareTables, schema } from './bench-kernel-database.mjs';

test('closed warmup and measurement repeat identical whole blocks, retaining the tail block and raw timings', async t => {
  let clock = 0;
  t.mock.method(performance, 'now', () => clock);
  const observations = [], rows = [];
  const args = {
    rate:0, duration:0.045, count:20, concurrency:1, objects:100000, operations:['query','follow'],
    request:async (op, n, record) => {
      clock += n === 20 ? 2 : 1;
      record.route = 'served';
      observations.push([op, n]);
    },
    emit:row => rows.push(row),
  };
  const warm = await runLoad({...args, measured:false});
  assert.equal(warm.requests, 60);
  assert.equal(rows.length, 0);
  const result = await runLoad({...args, measured:true});
  assert.equal(result.requests, 60);
  assert.equal(result.sequenceSha256, warm.sequenceSha256);
  assert.deepEqual(rows.map(r => r.offset), [0,20,40]);
  const block = Array.from({length:20}, (_, i) => [args.operations[i%2], i+1]);
  const serialized = block.map(([op,n], i) => JSON.stringify([i,op,n,null])+'\n').join('');
  assert.equal(result.blockSha256, createHash('sha256').update(serialized).digest('hex'));
  assert.equal(result.sequenceSha256, createHash('sha256').update(serialized.repeat(3)).digest('hex'));
  assert.deepEqual(observations, Array(6).fill(block).flat());
  assert.equal(result.p95Ms, 1);
  assert.equal(result.p99Ms, 2);
  assert.equal(result.elapsedMs, 63);
  assert.equal(result.blocks.length, 3);
  assert.deepEqual(result.routeCounts, {'query/served':30, 'follow/served':30});
});

test('fixed schedule includes queued delay and does not change object counts when overloaded', async t => {
  let clock = 0;
  t.mock.method(performance, 'now', () => clock);
  const samples = [];
  const result = await runLoad({rate:20, duration:1, count:20, measured:true, concurrency:1, objects:100000,
    operations:['query'], request:async () => { clock += 60; }, emit:row => samples.push(row)});
  assert.equal(result.requests, 20);
  assert.equal(result.elapsedMs, 1200);
  assert.equal(result.p99Ms, 250);
  assert.equal(samples[0].queueUs.at(-1), 190000);
  assert.equal(result.sequenceSha256, result.blockSha256);
});

test('fixture maintenance stays in the dedicated PG17 schema and fails on remaining GIN writes', async () => {
  const calls = [];
  const db = {schema:'"' + schema + '"', pool:{query:async (sql, values) => {
    calls.push([sql, values]);
    return {rows: [sql.includes('current_database') ? { db:'f01', major:17 } : {pages:1}]};
  }}};
  await createFixtureSchema(db);
  await prepareTables(db);
  await assert.rejects(freezeData(db, 'projection', 10), /pending list/);
  assert.deepEqual(calls.map(([q])=>q.split(' ')[0]), ['SELECT','CREATE','ALTER','ALTER','SELECT','VACUUM','SELECT']);
  assert.equal(calls[1][0], 'CREATE SCHEMA "' + schema + '"');
  assert.deepEqual(calls[4][1], [db.schema + '.objects_properties']);
  assert(calls[5][0].includes(db.schema + '.objects, ' + db.schema + '.links'));
  await assert.rejects(createFixtureSchema({...db, schema:'public'}));
});

test('checkpoints require the exact disposable CI database and a matching run marker', async () => {
  const env = { GITHUB_ACTIONS:'true', GITHUB_RUN_ID:'123', GITHUB_RUN_ATTEMPT:'4',
    PG_CONTAINER:'a'.repeat(64), EIGOS_TEST_DATABASE_URL:'postgres://postgres:synthetic-only@127.0.0.1:5432/f01' };
  let markers = 0, checkpoints = 0;
  const db = { pool:{ query:async sql => {
    if (sql === 'CHECKPOINT') checkpoints++;
    else markers++;
    return {rows:[{ tag:'foundry-f01-123-4' }]};
  }}};
  assert.equal(await checkpointFixture(db, {}), false);
  await assert.rejects(checkpointFixture(db, {...env, EIGOS_TEST_DATABASE_URL:'postgres://localhost/postgres'}));
  await assert.rejects(checkpointFixture(db, {...env, GITHUB_RUN_ATTEMPT:'5'}));
  assert.equal(markers, 1);
  assert.equal(checkpoints, 0);
  assert.equal(await checkpointFixture(db, env), true);
  assert.equal(checkpoints, 1);
});
