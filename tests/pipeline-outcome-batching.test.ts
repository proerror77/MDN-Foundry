import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test, type TestContext } from 'node:test';
import { businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { PipelineSyncScheduler } from '../packages/runtime/pipeline-sync.js';
import { fixture, principal } from './platform-fixture.js';

async function lab(t: TestContext, csv: string, definition: Record<string, unknown> = {}) {
  const { db, model, access, close } = await fixture();
  t.after(close);
  const dir = mkdtempSync(join(tmpdir(), 'foundry-outcomes-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const path = join(dir, 'input.csv');
  writeFileSync(path, csv);
  const options = { allowedInputRoots: [dir], snapshotStorageRoot: join(dir, 'snapshots') };
  await setGrants(db, principal.owner, [
    ...businessGrants(model), { resource: model.document.id, permission: 'edit_definition' },
    { resource: resource(model.document.id, 'datasource', 'TestInventory'), permission: 'ingest_source' },
  ]);
  await access.refresh();
  await new DataConnections(db, options).register(access, model, {
    name: 'inventory', kind: 'file_csv', datasource: 'TestInventory', config: { path },
  });
  const pipelines = new Pipelines(db, options);
  const pipe = await pipelines.register(access, model, {
    name: 'inventory', version: '1.0.0', targetDatasource: 'TestInventory',
    definition: { primaryInput: 'raw', inputs: [{ alias: 'raw', connectionName: 'inventory' }], ...definition },
  });
  const snapshot = await new InputSnapshots(db, options).capture(access, model, { connectionName: 'inventory' });
  const run = (reuseScheduledBuild = false) => pipelines.run(access, model, {
    pipelineId: pipe.id, inputSnapshots: { raw: snapshot.id }, reuseScheduledBuild,
  });
  const query = db.query.bind(db);
  const batches: unknown[][] = [];
  const quarantineBatches: unknown[][] = [];
  const events: string[] = [];
  t.mock.method(db, 'query', (sql: string, values: unknown[] = [], client?: Parameters<typeof query>[2]) => {
    if (sql.includes(`INSERT INTO ${db.schema}.pipeline_row_outcomes`)) {
      assert.ok(client);
      assert.equal(values.length % 14, 0);
      batches.push(values);
      events.push(values.filter((_, i) => i % 14 === 6).join(','));
    } else if (sql.includes(`INSERT INTO ${db.schema}.quarantined_rows`)) {
      assert.ok(client);
      assert.equal(values.length % 15, 0);
      quarantineBatches.push(values);
      events.push('quarantine');
    } else if (sql.includes(`UPDATE ${db.schema}.quarantined_rows`)) {
      events.push('resolve');
    }
    return query(sql, values, client);
  });
  return { db, model, access, options, pipelines, pipe, snapshot, run, batches, quarantineBatches, events };
}

const inventory = (size: number) =>
  'id,name\n' + Array.from({ length: size }, (_, i) => `${i},Item${i}\n`).join('');

test('1,607 outcomes use 13 ordered inserts across two index receipts and still prove reuse', async t => {
  const { db, model, access, options, pipe, snapshot, run, batches } = await lab(t, inventory(1607));
  await new PipelineSyncScheduler(db, options).configure(access, model, {
    pipelineId: pipe.id, mode: 'full', intervalSeconds: 60, skipUnchanged: true, startImmediately: true,
  });
  const build = await run(true);
  assert.equal(build.emittedRows, 1607);
  assert.equal(build.indexTxIds.length, 2);
  assert.equal(batches.length, 13);
  assert.deepEqual(batches.map(v => v.length / 14), [...Array(12).fill(128), 71]);
  let i = 0;
  for (const values of batches) {
    for (let j = 0; j < values.length; j += 14, i++) {
      assert.deepEqual(values.slice(j + 1, j + 14), [
        build.id, principal.owner, model.document.id, snapshot.id, `csv:line=${i + 2}`,
        'emitted', 'TestRecord', String(i), build.indexTxIds[Math.floor(i / 1000)], null, null, null, null,
      ]);
    }
  }
  assert.equal((await run(true)).id, build.id);
  assert.equal(batches.length, 13);
  const { rows } = await db.query(
    `SELECT index_tx_id, count(*)::int AS n FROM ${db.schema}.pipeline_row_outcomes
     WHERE build_id=$1 AND index_payload IS NULL GROUP BY index_tx_id ORDER BY n DESC`, [build.id],
  );
  assert.deepEqual(rows, [{ index_tx_id: build.indexTxIds[0], n: 1000 }, { index_tx_id: build.indexTxIds[1], n: 607 }]);
});

test('mixed outcomes flush before each quarantine and replay resolves each source after its receipt', async t => {
  const csv = 'id,name,flag\n0,skip,no\n1,one,yes\n1,one,yes\n1,bad,yes\n2,two,yes\n2,bad2,yes\n3,three,yes\n4,four,yes\n';
  const { db, model, access, pipelines, run, events } = await lab(t, csv, { steps: [
    { id: 'keep', kind: 'filter', predicate: { op: 'eq', field: 'flag', value: 'yes' }, dropReason: 'skip' },
    { id: 'dedup', kind: 'deduplicate', keys: ['name'] },
  ] });
  const build = await run();
  assert.deepEqual(events, [
    'dropped,emitted,merged', 'quarantine', 'quarantined', 'emitted', 'quarantine', 'quarantined', 'emitted,emitted',
  ]);
  const { rows } = await db.query(
    `SELECT o.outcome, o.object_id, o.index_tx_id, o.detail, q.id FROM ${db.schema}.pipeline_row_outcomes o
     LEFT JOIN ${db.schema}.quarantined_rows q ON q.id=o.quarantined_row_id AND q.row_locator=o.row_locator
     WHERE o.build_id=$1 ORDER BY o.row_locator`, [build.id],
  );
  assert.deepEqual(rows[0], { outcome: 'dropped', object_id: null, index_tx_id: null, detail: 'keep:skip', id: null });
  assert.deepEqual(rows[2], {
    outcome: 'merged', object_id: '1', index_tx_id: null, detail: 'dedup:batch_deduplicated -> csv:line=3', id: null,
  });
  const ids = rows.filter(row => row.id).map(row => row.id);
  assert.equal(ids.length, 2);
  events.length = 0;
  const replay = await pipelines.replayQuarantined(access, model, { quarantinedRowIds: ids });
  assert.deepEqual(events, ['emitted', 'resolve', 'emitted', 'resolve']);
  const resolved = await db.query(
    `SELECT id FROM ${db.schema}.quarantined_rows WHERE id=ANY($1) AND state='replayed' AND replayed_build_id=$2`,
    [ids, replay.id],
  );
  assert.equal(resolved.rowCount, 2);
});

test('replacement JSON is bounded in UTF-8 bytes and an oversized row stays intact on its own', async t => {
  const names = ['small', '甲'.repeat(48_000), '乙'.repeat(48_000), '丙'.repeat(90_000), 'last', 'tail'];
  const csv = 'id,name\n' + names.map((name, i) => `${i},${name}\n`).join('');
  const { db, batches, run } = await lab(t, csv, { fullSyncBehavior: 'replace_datasource' });
  const build = await run();
  assert.equal(build.state, 'succeeded');
  assert.deepEqual(batches.map(v => v.length / 14), [2, 1, 1, 2]);
  const { rows } = await db.query(
    `SELECT index_payload, index_tx_id FROM ${db.schema}.pipeline_row_outcomes WHERE build_id=$1 ORDER BY object_id`, [build.id],
  );
  assert.deepEqual(rows, names.map((name, i) => ({ index_payload: { id: String(i), name }, index_tx_id: build.indexTxIds[0] })));
});

test('a late outcome constraint failure rolls back earlier batches, quarantine, index and lineage', async t => {
  const { db, run, batches } = await lab(t, 'id,name\n,invalid\n' + inventory(260).slice('id,name\n'.length));
  await db.query(`ALTER TABLE ${db.schema}.pipeline_row_outcomes
    ADD CONSTRAINT reject_last_batch CHECK (object_id IS DISTINCT FROM '258')`);
  await assert.rejects(run(), /reject_last_batch/);
  assert.deepEqual(batches.map(v => v.length / 14), [1, 128, 128, 4]);
  const { rows } = await db.query(`SELECT state, index_tx_ids FROM ${db.schema}.pipeline_builds`);
  assert.deepEqual(rows, [{ state: 'failed', index_tx_ids: [] }]);
  for (const table of ['pipeline_row_outcomes', 'quarantined_rows', 'index_transactions', 'lineage_edges']) {
    assert.equal((await db.query(`SELECT 1 FROM ${db.schema}.${table} LIMIT 1`)).rowCount, 0, table);
  }
});

const missingIds = (names: string[]) => 'id,name\n' + names.map(name => `,${name}\n`).join('');

test('a fully quarantined input writes paired batches and preserves each row identity', async t => {
  const names = Array.from({ length: 260 }, (_, i) => `Item${i}`);
  const { db, model, snapshot, run, batches, quarantineBatches, events } = await lab(t, missingIds(names));
  const build = await run();
  assert.equal(build.quarantinedRows, names.length);
  assert.deepEqual(build.indexTxIds, []);
  assert.deepEqual(quarantineBatches.map(v => v.length / 15), [128, 128, 4]);
  assert.deepEqual(batches.map(v => v.length / 14), [128, 128, 4]);
  assert.deepEqual(events, [128, 128, 4].flatMap(n => ['quarantine', Array(n).fill('quarantined').join(',')]));
  const { rows } = await db.query(
    `SELECT o.row_locator, q.raw_row->>'name' AS name, q.id
     FROM ${db.schema}.pipeline_row_outcomes o JOIN ${db.schema}.quarantined_rows q
       ON q.id=o.quarantined_row_id AND q.row_locator=o.row_locator AND q.input_snapshot_id=o.input_snapshot_id
       AND q.build_id=o.build_id AND q.owner=o.owner AND q.tenant_id=o.owner AND q.ontology=o.ontology
     WHERE o.build_id=$1 AND o.input_snapshot_id=$2 AND o.owner=$3 AND o.ontology=$4
       AND o.outcome='quarantined' AND o.index_tx_id IS NULL AND q.state='open' AND q.reason_detail=o.detail
     ORDER BY split_part(o.row_locator,'=',2)::int`, [build.id, snapshot.id, principal.owner, model.document.id],
  );
  assert.equal(new Set(rows.map(r => r.id)).size, names.length);
  assert.deepEqual(rows.map(r => [r.row_locator, r.name]), names.map((name, i) => [`csv:line=${i + 2}`, name]));
});

test('quarantine raw rows have their own UTF-8 budget and oversized rows stay intact', async t => {
  const names = ['small', '甲'.repeat(48_000), '乙'.repeat(48_000), '丙'.repeat(90_000), 'last', 'tail'];
  const { db, run, batches, quarantineBatches } = await lab(t, missingIds(names));
  const build = await run();
  assert.deepEqual(quarantineBatches.map(v => v.length / 15), [2, 1, 1, 2]);
  assert.deepEqual(batches.map(v => v.length / 14), [2, 1, 1, 2]);
  const { rows } = await db.query(
    `SELECT raw_row->>'name' AS name FROM ${db.schema}.quarantined_rows
     WHERE build_id=$1 ORDER BY split_part(row_locator,'=',2)::int`, [build.id],
  );
  assert.deepEqual(rows.map(r => r.name), names);
});

test('a rejected final quarantine receipt rolls back all earlier pairs', async t => {
  const { db, run, batches, quarantineBatches } = await lab(t, missingIds(Array(260).fill('bad')));
  await db.query(`ALTER TABLE ${db.schema}.pipeline_row_outcomes
    ADD CONSTRAINT reject_last_receipt CHECK (row_locator <> 'csv:line=261')`);
  await assert.rejects(run(), /reject_last_receipt/);
  assert.deepEqual(quarantineBatches.map(v => v.length / 15), [128, 128, 4]);
  assert.deepEqual(batches.map(v => v.length / 14), [128, 128, 4]);
  for (const table of ['quarantined_rows', 'pipeline_row_outcomes', 'index_transactions', 'lineage_edges']) {
    assert.equal((await db.query(`SELECT 1 FROM ${db.schema}.${table} LIMIT 1`)).rowCount, 0, table);
  }
  assert.deepEqual((await db.query(`SELECT state FROM ${db.schema}.pipeline_builds`)).rows, [{ state: 'failed' }]);
});
