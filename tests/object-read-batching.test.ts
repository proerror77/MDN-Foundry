import assert from 'node:assert/strict';
import test from 'node:test';
import { LimitExceededError } from '../packages/core/identity.js';
import type { ObjectData } from '../packages/ontology/schema.js';
import { Objects } from '../packages/runtime/objects.js';
import { closeRegexWorkerPool } from '../packages/runtime/query-filter.js';
import { fixture, principal } from './platform-fixture.js';

const type = 'TestRecord';

async function seededGraph() {
  const f = await fixture();
  try {
    await f.db.query(`INSERT INTO ${f.db.schema}.objects (projection,owner,type,id,revision,properties)
      SELECT $1, CASE WHEN n=0 THEN 'unrelated-owner' ELSE $2 END, $3, n::text, 1,
        jsonb_build_object('id',n::text,'name',CASE WHEN n%2=0 THEN 'even' ELSE 'odd' END)
      FROM generate_series(0,2025) n`, [f.model.projection, principal.owner, type]);
    return { ...f, graph: new Objects(f.db, f.model, f.access) };
  } catch (error) {
    await f.close();
    throw error;
  }
}

test('complete stored reads batch SQL while preserving public cursor order, projection and scopes', async t => {
  const { db, graph, close } = await seededGraph();
  t.after(close);
  const reads = t.mock.method(db, 'readQuery');
  const expected: ObjectData[] = [];
  let cursor: string | undefined;
  do {
    const page = await graph.query({ type, limit: 100, cursor });
    assert.ok(page.items.length <= 100);
    expected.push(...page.items);
    cursor = page.cursor;
  } while (cursor);
  assert.equal(expected.length, 2025);
  assert.ok(expected.every(item => item.ref.id !== '0'));
  await assert.rejects(graph.query({ type, limit: 101 }), { name: 'ZodError' });
  const publicReads = reads.mock.callCount();
  const complete = await graph.queryAll({ type });
  const completeReads = reads.mock.callCount() - publicReads;
  t.diagnostic(`2025 rows: public SELECTs=${publicReads}, complete SELECTs=${completeReads}`);
  assert.deepEqual(complete, expected);
  assert.deepEqual(await graph.queryAll({ type, where: { name: 'even' }, select: ['id'] }),
    expected.filter(item => item.properties.name === 'even').map(item => ({ ...item, properties: { id: item.ref.id } })));
  assert.deepEqual(await graph.withAllowedScopes(['unrelated-owner']).queryAll({ type }), []);
  assert.equal(publicReads, 21);
  assert.ok(completeReads > 0 && completeReads <= 5, 'expected at most five bounded batches');
});

test('complete read limits preserve the last authorized page and the over-limit error', async t => {
  const { db, graph, access, close } = await seededGraph();
  t.after(close);
  assert.equal((await graph.queryAll({ type }, 2025)).length, 2025);
  assert.deepEqual(await graph.queryAll({ type, where: { name: 'none' } }, 0), []);
  const reads = t.mock.method(db, 'readQuery');
  const checks = t.mock.method(access, 'readRow');
  for (const limit of [0, 1, 100, 499, 500, 501, 2024]) {
    reads.mock.resetCalls();
    checks.mock.resetCalls();
    await assert.rejects(graph.queryAll({ type }, limit), (error: unknown) => {
      assert.ok(error instanceof LimitExceededError);
      assert.equal(error.code, 'LIMIT_EXCEEDED');
      assert.deepEqual(error.details, { limit });
      return true;
    });
    assert.equal(checks.mock.callCount(), Math.min(2025, 100 * (1 + Math.floor(limit / 100))));
    if (limit < 100) {
      assert.equal(reads.mock.callCount(), 1);
      assert.equal(reads.mock.calls[0]!.arguments[1]?.at(-1), 101);
    }
  }
});

test('complete regex fallback batches candidate reads but keeps captured reads on ordinary pages', async t => {
  const { db, graph, access, close } = await seededGraph();
  t.after(close);
  t.after(closeRegexWorkerPool);
  const reads = t.mock.method(db, 'readQuery');
  const matches = await graph.queryAll({ type, filter: { op: 'regex', property: 'name', value: '^odd$' } });
  assert.equal(matches.length, 1013);
  assert.ok(matches.every(item => item.properties.name === 'odd'));
  const candidateReads = reads.mock.calls.filter(call => call.arguments[0].includes('SELECT o.type,o.id,o.revision,o.properties')).length;
  t.diagnostic(`2025 regex candidates: SELECTs=${candidateReads}`);
  access.enableObjectReadCapture();
  reads.mock.resetCalls();
  await assert.rejects(graph.queryAll({ type, select: ['id'] }, 109), LimitExceededError);
  assert.equal(reads.mock.callCount(), 2);
  assert.equal(access.capturedObjectReadsSnapshot().length, 200);
  assert.ok(candidateReads > 0 && candidateReads <= 5, 'expected at most five candidate batches');
});
