import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test, type TestContext } from 'node:test';
import { Conflict, digest } from '../packages/core/identity.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { Database } from '../packages/runtime/database.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { Objects } from '../packages/runtime/objects.js';
import { PipelineSyncScheduler } from '../packages/runtime/pipeline-sync.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import { fixture, principal } from './platform-fixture.js';

function gate() {
  let resolve!: () => void;
  const promise = new Promise<void>(done => { resolve = done; });
  return { promise, resolve };
}

async function lab(t: TestContext, abortBadBatch = false, extraSteps: unknown[] = []) {
  const { db, metadata, model, close, publisher, capabilities } = await fixture();
  t.after(close);
  const root = mkdtempSync(join(tmpdir(), 'foundry-reuse-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const files = join(root, 'input');
  mkdirSync(files);
  const options = { allowedInputRoots: [files], snapshotStorageRoot: join(root, 'snapshots') };
  const write = (name?: string) => writeFileSync(join(files, 'orders.csv'), name === undefined ? 'id,name\n' : `id,name\n1,${name}\n`);
  write('Alpha');
  const grants = [...businessGrants(model), { resource: model.document.id, permission: 'edit_definition' as const },
    { resource: resource(model.document.id, 'datasource', 'TestInventory'), permission: 'ingest_source' as const }];
  await setGrants(db, principal.owner, grants);
  const access = await Access.load(db, principal);
  const connection = await new DataConnections(db, options).register(access, model, {
    name: 'orders', kind: 'file_csv', datasource: 'TestInventory', config: { path: 'orders.csv' },
  });
  const pipelines = new Pipelines(db, options);
  const pipe = await pipelines.register(access, model, {
    name: 'orders', version: '1.0.0', targetDatasource: 'TestInventory',
    definition: {
      primaryInput: 'raw', inputs: [{ alias: 'raw', connectionName: 'orders' }],
      steps: [{ id: 'trim', kind: 'normalize', rules: [{ field: 'name', trim: true }] }, ...extraSteps],
      expectations: [
        { name: 'required', kind: 'enum_in', field: 'name', values: ['Alpha', 'Beta', 'Gamma'], onFailure: 'quarantine_row' },
        ...(abortBadBatch ? [{
          name: 'batch_health', kind: 'row_count_bounds', minRows: 1, maxQuarantineRatio: 0.5, onFailure: 'abort_build',
        }] : []),
      ],
    },
  });
  const scheduler = new PipelineSyncScheduler(db, options);
  const schedule = await scheduler.configure(access, model, {
    pipelineId: pipe.id, mode: 'full', intervalSeconds: 60, skipUnchanged: true, startImmediately: true,
  });
  let now = Date.now();
  const tick = async () => scheduler.tickOne(metadata, new Date(now += 62_000));
  const snapshots = new InputSnapshots(db, options);
  const capture = (observedAt?: string) => snapshots.capture(access, model, { connectionName: connection.name, observedAt });
  const run = (id: string, extra: Record<string, unknown> = {}) => pipelines.run(access, model, {
    pipelineId: pipe.id, inputSnapshots: { raw: id }, reuseScheduledBuild: true, ...extra,
  });
  const counts = async () => (await db.query(
    `SELECT count(*)::int AS builds,
       (SELECT count(*)::int FROM ${db.schema}.index_transactions) AS receipts,
       (SELECT count(*)::int FROM ${db.schema}.pipeline_row_outcomes) AS outcomes
     FROM ${db.schema}.pipeline_builds`,
  )).rows[0];
  const verifySchedule = async (id: string) => {
    const { rows } = await db.query(
      `SELECT last_build_id, claim_token, lease_until, last_error FROM ${db.schema}.pipeline_sync_schedules WHERE id=$1`,
      [schedule.id],
    );
    assert.deepEqual(rows, [{ last_build_id: id, claim_token: null, lease_until: null, last_error: null }]);
  };
  return { db, metadata, model, publisher, capabilities, access, options, pipe, pipelines, scheduler, schedule, write,
    connection, tick, capture, run, counts, verifySchedule, grants };
}

test('client first: schedule adopts the committed batch and a changed run invalidates its old skip marker', async t => {
  const { db, model, access, pipelines, capture, run, tick, write, counts, verifySchedule } = await lab(t);
  const input = await capture();
  const first = await run(input.id);
  assert.equal(first.reusedInput, undefined);
  assert.equal((await tick())?.skipped, true);
  await verifySchedule(first.id);
  const repeated = await run(input.id);
  assert.equal(repeated.id, first.id);
  assert.equal(repeated.reusedInput, undefined);
  assert.deepEqual(await counts(), { builds: 1, receipts: 1, outcomes: 1 });
  write('Beta');
  const second = await run((await capture()).id);
  assert.notEqual(second.id, first.id);
  write('Alpha');
  const third = await tick();
  assert.ok(third?.build, third?.error);
  assert.notEqual(third.build.id, first.id);
  await verifySchedule(third.build.id);
  assert.deepEqual(await counts(), { builds: 3, receipts: 3, outcomes: 3 });
  assert.equal((await pipelines.getBuild(access, model, first.id)).reusedInput, undefined);
  assert.equal((await db.query(`SELECT count(*)::int AS n FROM ${db.schema}.pipeline_builds WHERE execution_lease_until IS NOT NULL`)).rows[0]?.n, 0);
});

test('schedule first: queued and applied receipts preserve real lineage; explicit recompute stays independent', async t => {
  const { db, metadata, model, access, pipe, pipelines, tick, capture, run, counts } = await lab(t);
  const first = await tick();
  assert.ok(first?.build, first?.error);
  const source = first.build;
  const input = await capture();
  const reuse = await run(input.id);
  assert.equal(reuse.id, source.id);
  assert.deepEqual(reuse.inputSnapshotIds, source.inputSnapshotIds);
  assert.deepEqual(reuse.indexTxIds, source.indexTxIds);
  assert.equal(reuse.visibility.state, 'waiting');
  assert.deepEqual(reuse.reusedInput, {
    requestedSnapshotId: input.id, sourceSnapshotId: source.inputSnapshotIds[0],
    snapshotDigest: input.snapshotDigest, connectionId: input.connectionId,
  });
  const idx = new Indexing(db, metadata);
  assert.ok(await idx.runOne());
  assert.equal((await run(input.id)).visibility.state, 'applied');
  assert.deepEqual(await counts(), { builds: 1, receipts: 1, outcomes: 1 });
  const manual = await pipelines.run(access, model, { pipelineId: pipe.id, inputSnapshots: { raw: input.id } });
  assert.notEqual(manual.id, source.id);
  assert.notEqual((await run(input.id, { reuseScheduledBuild: false })).id, manual.id);
  assert.deepEqual(await counts(), { builds: 3, receipts: 3, outcomes: 3 });
});

for (const leader of ['schedule', 'client']) {
  test(`concurrent ${leader} leader: independent pools join exactly one in-flight build`, async t => {
    const { db, model, options, pipe, capture, tick, verifySchedule, counts } = await lab(t);
    const peer = new Database(process.env.EIGOS_TEST_DATABASE_URL!, db.schema.replaceAll('"', ''));
    t.after(() => peer.close());
    const access = await Access.load(peer, principal);
    const pipelines = new Pipelines(peer, options);
    const input = await capture();
    const run = () => pipelines.run(access, model, { pipelineId: pipe.id, inputSnapshots: { raw: input.id }, reuseScheduledBuild: true });
    const origin = leader === 'client' ? peer : db;
    const follower = leader === 'client' ? db : peer;
    const started = gate();
    const release = gate();
    const joined = gate();
    const transaction = origin.transaction.bind(origin);
    // Hold persistence before it locks the running row. The other pool must see and join it.
    t.mock.method(origin, 'transaction', async (action: Parameters<typeof transaction>[0]) => {
      const result = await transaction(action);
      if ((await origin.query(`SELECT id FROM ${db.schema}.pipeline_builds WHERE state='running'`)).rowCount) {
        started.resolve();
        await release.promise;
      }
      return result;
    });
    const query = follower.query.bind(follower);
    t.mock.method(follower, 'query', async (sql: string, values?: unknown[], client?: Parameters<typeof query>[2]) => {
      const result = await query(sql, values, client);
      if (sql.includes('pipeline_builds') && result.rows?.some(row => row.state === 'running')) joined.resolve();
      return result;
    });
    const begin = leader === 'client' ? run() : tick();
    await Promise.race([started.promise, begin]);
    const follow = leader === 'client' ? tick() : run();
    try {
      await Promise.race([joined.promise, follow]);
      assert.deepEqual(await counts(), { builds: 1, receipts: 0, outcomes: 0 });
    } finally {
      release.resolve();
    }
    const [client, scheduled] = await Promise.all(leader === 'client' ? [begin, follow] : [follow, begin]);
    assert.ok(client && 'id' in client);
    assert.ok(scheduled && 'ok' in scheduled && scheduled.ok);
    if (leader === 'client') assert.equal(scheduled.skipped, true);
    else assert.equal(scheduled.build?.id, client.id);
    await verifySchedule(client.id);
    assert.deepEqual(await counts(), { builds: 1, receipts: 1, outcomes: 1 });
  });
}

const groupOrders = { id: 'group', kind: 'aggregate', groupBy: ['id', 'name'], metrics: [{ op: 'count', as: 'total' }] };

test('native aggregate schedules skip unchanged CSV even when two rows form one group', async t => {
  const { options, tick, counts, verifySchedule, capture, run } = await lab(t, false, [groupOrders]);
  writeFileSync(join(options.allowedInputRoots[0]!, 'orders.csv'), 'id,name\n1,Alpha\n1,Alpha\n');
  const first = await tick();
  assert.ok(first?.build, first?.error);
  assert.equal(first.build.inputRows, 1);
  assert.equal(first.build.emittedRows, 1);
  const next = await tick();
  assert.ok(next?.ok && next.skipped, next?.error);
  await verifySchedule(first.build.id);
  assert.deepEqual(await counts(), { builds: 1, receipts: 1, outcomes: 1 });
  const input = await capture();
  assert.equal(input.rowCount, 2);
  const manual = await run(input.id, { reuseScheduledBuild: false });
  assert.equal(manual.state, 'succeeded');
  assert.notEqual(manual.id, first.build.id);
});

for (const step of [
  groupOrders,
  { id: 'match', kind: 'join', rightInput: 'raw', leftKey: 'id', rightKey: 'id' },
  { id: 'append', kind: 'union', rightInput: 'raw' },
]) {
  test(`single-input ${step.kind} rejects explicit reuse before creating a build`, async t => {
    const { capture, run, counts } = await lab(t, false, [step]);
    await assert.rejects(run((await capture()).id), /scheduled reuse/i);
    assert.deepEqual(await counts(), { builds: 0, receipts: 0, outcomes: 0 });
  });
}

test('deduplication still shares a receipt because merged rows keep their outcomes', async t => {
  const { options, tick, capture, run, counts } = await lab(t, false, [{ id: 'dedup', kind: 'deduplicate', keys: ['id'] }]);
  writeFileSync(join(options.allowedInputRoots[0]!, 'orders.csv'), 'id,name\n1,Alpha\n1,Alpha\n');
  const first = await tick();
  assert.ok(first?.build, first?.error);
  assert.equal(first.build.mergedRows, 1);
  assert.equal((await run((await capture()).id)).id, first.build.id);
  assert.deepEqual(await counts(), { builds: 1, receipts: 1, outcomes: 2 });
});

test('only a matching enabled full skip schedule, complete capture and current publication are eligible', async t => {
  const { db, model, access, scheduler, pipe, schedule, capture, run, counts, publisher, metadata, capabilities } = await lab(t);
  const s = db.schema;
  const input = await capture();
  for (const override of [
    { stream: 'other' }, { observedAt: input.observedAt }, { mode: 'incremental' }, { datasetTransactions: {} },
    { inputSnapshots: { raw: input.id, unused: input.id } },
  ]) await assert.rejects(run(input.id, override), /reuse|scheduled/i);
  // Engines with an additional execution selector must also reject overrides.
  for (const executionEngine of ['auto', 'datafusion', 'in_memory']) {
    await assert.rejects(run(input.id, { executionEngine }), error =>
      error instanceof Error && (error.name === 'ZodError' || /reuse|scheduled/i.test(error.message)));
  }
  for (const [column, value, initial] of [
    ['mode', 'incremental', 'full'], ['skip_unchanged', false, true], ['created_by', 'other', principal.owner],
  ] as const) {
    await db.query(`UPDATE ${s}.pipeline_sync_schedules SET ${column}=$2 WHERE id=$1`, [schedule.id, value]);
    await assert.rejects(run(input.id), /reuse|scheduled/i);
    await db.query(`UPDATE ${s}.pipeline_sync_schedules SET ${column}=$2 WHERE id=$1`, [schedule.id, initial]);
  }
  await db.query(`UPDATE ${s}.input_snapshots SET complete_input=false WHERE id=$1`, [input.id]);
  await assert.rejects(run(input.id), /reuse|scheduled/i);
  await db.query(`UPDATE ${s}.input_snapshots SET complete_input=true WHERE id=$1`, [input.id]);
  await scheduler.setEnabled(access, model, { pipelineId: pipe.id, enabled: false });
  await assert.rejects(run(input.id), /reuse|scheduled/i);
  await scheduler.setEnabled(access, model, { pipelineId: pipe.id, enabled: true });
  await metadata.publish({ ...model.document, version: '2' }, capabilities, publisher);
  await assert.rejects(run(input.id), /reuse|scheduled|publication/i);
  assert.deepEqual(await counts(), { builds: 0, receipts: 0, outcomes: 0 });
});

test('unavailable, failed, canceled or superseded index receipts never produce a success or a second build', async t => {
  const { db, run, capture, counts } = await lab(t);
  const first = await run((await capture()).id);
  const input = await capture();
  for (const [state, applied] of [['failed', null], ['canceled', null], ['applied', false]] as const) {
    await db.query(`UPDATE ${db.schema}.index_transactions SET state=$2,applied_to_projection=$3 WHERE id=$1`,
      [first.indexTxIds[0], state, applied]);
    await assert.rejects(run(input.id), /receipt|index|projection/i);
  }
  await db.query(`UPDATE ${db.schema}.pipeline_builds SET index_tx_ids=ARRAY[$2::uuid] WHERE id=$1`, [first.id, randomUUID()]);
  await assert.rejects(run(input.id), /receipt|index|projection/i);
  assert.deepEqual(await counts(), { builds: 1, receipts: 1, outcomes: 1 });
});

test('the online expansion is idempotent and leaves previous manual builds unmarked', async t => {
  const { db, run, capture } = await lab(t);
  const step = 'pipeline-build-sync-schedule-v1';
  const manual = await run((await capture()).id, { reuseScheduledBuild: false });
  await db.query(`ALTER TABLE ${db.schema}.pipeline_builds DROP COLUMN sync_schedule_id`);
  await db.query(`ALTER TABLE ${db.schema}.input_snapshots DROP COLUMN capture_started_at`);
  await db.query(`ALTER TABLE ${db.schema}.pipeline_sync_schedules DROP COLUMN confirmed_capture_at`);
  await db.query(`DELETE FROM ${db.schema}.schema_migrations WHERE id=$1`, [step]);
  assert.ok((await upgradePublicationStorage(db, { mode: 'online' })).applied.includes(step));
  assert.ok((await upgradePublicationStorage(db, { mode: 'online' })).skipped.includes(step));
  const rows = await db.query(`SELECT sync_schedule_id FROM ${db.schema}.pipeline_builds WHERE id=$1`, [manual.id]);
  assert.deepEqual(rows.rows, [{ sync_schedule_id: null }]);
  const observations = await db.query(`SELECT capture_started_at FROM ${db.schema}.input_snapshots`);
  assert.deepEqual(observations.rows, [{ capture_started_at: null }]);
  const confirmation = await db.query(`SELECT confirmed_capture_at FROM ${db.schema}.pipeline_sync_schedules`);
  assert.deepEqual(confirmation.rows, [{ confirmed_capture_at: null }]);
});

test('native-only empty inputs stay successful, skip unchanged and honor skip=false', async t => {
  const { model, access, scheduler, pipe, tick, write, counts, verifySchedule } = await lab(t);
  write();
  const first = await tick();
  assert.ok(first?.ok && first.build, first?.error);
  assert.equal(first.build.visibility.state, 'no_change');
  assert.equal((await tick())?.skipped, true);
  await verifySchedule(first.build.id);
  assert.deepEqual(await counts(), { builds: 1, receipts: 0, outcomes: 0 });
  await scheduler.configure(access, model, {
    pipelineId: pipe.id, intervalSeconds: 60, mode: 'full', skipUnchanged: false, startImmediately: true,
  });
  assert.ok((await tick())?.build);
  assert.ok((await tick())?.build);
  assert.deepEqual(await counts(), { builds: 3, receipts: 0, outcomes: 0 });
});

for (const leader of ['client', 'schedule']) {
  test(`a failed ${leader} index head blocks automatic builds until the original transaction is retried`, async t => {
    const { db, model, metadata, access, capture, run, tick, counts, write, grants, verifySchedule } = await lab(t);
    const first = leader === 'client' ? await run((await capture()).id) : (await tick())?.build;
    assert.ok(first);
    const id = first.indexTxIds[0]!;
    const idx = new Indexing(db, metadata);
    // Exercise the worker's actual failed-head transition and retry protocol.
    await setGrants(db, principal.owner, businessGrants(model));
    assert.ok(await idx.runOne());
    await setGrants(db, principal.owner, grants);
    await access.refresh();
    const failed = await idx.inspect(access, model, id, true);
    assert.equal(failed.state, 'failed');
    assert.equal(failed.applied_offset, '0');
    assert.equal(failed.streamStatus?.head?.id, id);
    assert.equal(failed.streamStatus?.head?.retryEligible, true);
    await assert.rejects(run((await capture()).id), /retry.*index/i);
    const scheduled = await tick();
    assert.equal(scheduled?.ok, false);
    assert.match(scheduled?.error ?? '', /retry.*index/i);
    write('Beta');
    await assert.rejects(run((await capture()).id), /retry.*index/i);
    assert.equal((await tick())?.ok, false);
    assert.equal(await idx.runOne(), false);
    assert.deepEqual(await counts(), { builds: 1, receipts: 1, outcomes: 1 });
    assert.equal((await idx.inspect(access, model, id, true)).streamStatus?.outstanding, 1);
    const graph = new Objects(db, model, access);
    assert.equal((await graph.query({ type: 'TestRecord' })).items.length, 0);
    assert.equal((await idx.retry(access, model, id)).id, id);
    assert.ok(await idx.runOne());
    const applied = await idx.inspect(access, model, id, true);
    assert.equal(applied.state, 'applied');
    assert.equal(applied.applied_offset, '1');
    assert.equal(applied.streamStatus?.outstanding, 0);
    assert.equal((await graph.read({ type: 'TestRecord', id: '1' })).properties.name, 'Alpha');
    write('Alpha');
    assert.equal((await run((await capture()).id)).id, first.id);
    assert.equal(await tick(), null, 'two failures keep the original schedule backoff');
    const adopted = await tick();
    assert.equal(adopted?.skipped, true, adopted?.error);
    await verifySchedule(first.id);
    assert.deepEqual(await counts(), { builds: 1, receipts: 1, outcomes: 1 });
  });
}

test('resolved or missing quarantine details block downstream reuse without reopening rows', async t => {
  const { db, write, tick, run, capture, counts } = await lab(t);
  write('Invalid');
  const first = await tick();
  assert.ok(first?.build, first?.error);
  assert.equal(first.build.quarantinedRows, 1);
  const input = await capture();
  assert.equal((await run(input.id)).id, first.build.id);
  await db.query(`UPDATE ${db.schema}.quarantined_rows SET state='dismissed' WHERE build_id=$1`, [first.build.id]);
  await assert.rejects(run(input.id), /quarantine/i);
  await db.query(`UPDATE ${db.schema}.quarantined_rows SET state='open',input_snapshot_id=$2 WHERE build_id=$1`,
    [first.build.id, randomUUID()]);
  await assert.rejects(run(input.id), /quarantine/i);
  assert.equal((await tick())?.skipped, true);
  assert.deepEqual(await counts(), { builds: 1, receipts: 0, outcomes: 1 });
});

test('a fresh capture with changed parsing options cannot reuse matching bytes', async t => {
  const { db, run, capture, counts } = await lab(t);
  const input = await capture();
  const first = await run(input.id);
  const next = await capture();
  await db.query(`UPDATE ${db.schema}.input_snapshots SET capture_options=capture_options || '{"delimiter":";"}' WHERE id=$1`, [input.id]);
  const second = await run(next.id);
  assert.notEqual(second.id, first.id);
  assert.deepEqual(await counts(), { builds: 2, receipts: 2, outcomes: 2 });
});

test('a delayed older capture cannot replace a newer build; a fresh A after B still runs', async t => {
  const { capture, run, write, counts } = await lab(t);
  const stale = await capture();
  write('Beta');
  const current = await run((await capture()).id);
  await assert.rejects(run(stale.id), /newer|different/i);
  write('Alpha');
  assert.notEqual((await run((await capture()).id)).id, current.id);
  assert.deepEqual(await counts(), { builds: 2, receipts: 2, outcomes: 2 });
});

test('a follower never starts a replacement if its leader fails while it waits', async t => {
  const { db, run, capture, counts, pipe, model, schedule } = await lab(t);
  const input = await capture();
  const leader = randomUUID();
  await db.query(
    `INSERT INTO ${db.schema}.pipeline_builds
      (id,owner,ontology,release,pipeline_id,input_snapshot_ids,mode,state,expectation_report,
       output_classification,started_by,execution_lease_until,sync_schedule_id)
     VALUES ($1,$2,$3,$4,$5,$6,'full','running','[]',$7,$2,clock_timestamp()+interval '1 hour',$8)`,
    [leader, principal.owner, model.document.id, model.release, pipe.id, [input.id], JSON.stringify(input.classification), schedule.id],
  );
  const query = db.query.bind(db);
  let failed = false;
  t.mock.method(db, 'query', async (sql: string, values?: unknown[], client?: Parameters<typeof query>[2]) => {
    if (!failed && sql.includes('SELECT state FROM') && sql.includes('pipeline_builds') && values?.[0] === leader) {
      failed = true;
      await query(`UPDATE ${db.schema}.pipeline_builds SET state='failed',finished_at=now(),execution_lease_until=NULL WHERE id=$1`, [leader]);
    }
    return query(sql, values, client);
  });
  await assert.rejects(run(input.id), /failed.*scheduler to retry/i);
  assert.ok(failed);
  await assert.rejects(run(input.id), /failed.*scheduler to retry/i);
  assert.deepEqual(await counts(), { builds: 1, receipts: 0, outcomes: 0 });
});

for (const leader of ['client', 'schedule']) {
  test(`only the scheduler retries the same input after a shared ${leader} failure`, async t => {
    const { db, schedule, run, capture, counts, tick, verifySchedule } = await lab(t);
    const failures = leader === 'client' ? 1 : 2;
    t.mock.method(Indexing.prototype, 'submitNext', async () => {
      throw new Error('synthetic build failure');
    }, { times: failures });
    if (leader === 'client') {
      await assert.rejects(run((await capture()).id), /synthetic build failure/);
    } else {
      for (let n = 0; n < failures; n++) {
        const attempt = await tick();
        assert.equal(attempt?.ok, false);
        assert.match(attempt?.error ?? '', /synthetic build failure/);
      }
    }
    const scheduleState = async () => (await db.query(
      `SELECT to_jsonb(sc) AS state FROM ${db.schema}.pipeline_sync_schedules sc WHERE id=$1`, [schedule.id],
    )).rows;
    const before = await scheduleState();
    for (let n = 0; n < 2; n++) {
      await assert.rejects(run((await capture()).id),
        error => error instanceof Conflict && /failed.*scheduler to retry/i.test(error.message));
    }
    assert.deepEqual(await scheduleState(), before);
    assert.deepEqual(await counts(), { builds: failures, receipts: 0, outcomes: 0 });
    if (leader === 'schedule') assert.equal(await tick(), null, 'the second failure keeps its backoff');
    const recovered = await tick();
    assert.ok(recovered?.build, recovered?.error);
    assert.equal(recovered.build.state, 'succeeded');
    await verifySchedule(recovered.build.id);
    assert.equal((await run((await capture()).id)).id, recovered.build.id);
    assert.deepEqual(await counts(), { builds: failures + 1, receipts: 1, outcomes: 1 });
  });
}

test('a failed shared build still permits explicit same-input recomputation', async t => {
  const { run, capture, counts } = await lab(t);
  const input = await capture();
  t.mock.method(Indexing.prototype, 'submitNext', async () => { throw new Error('synthetic build failure'); }, { times: 1 });
  await assert.rejects(run(input.id), /synthetic build failure/);
  await assert.rejects(run(input.id), /failed.*scheduler to retry/i);
  assert.equal((await run(input.id, { reuseScheduledBuild: false })).state, 'succeeded');
  assert.deepEqual(await counts(), { builds: 2, receipts: 1, outcomes: 1 });
});

test('canceling an index transaction is not undone by either automatic entry', async t => {
  const { db, run, tick, capture, counts, metadata, model, access, write } = await lab(t);
  const first = await run((await capture()).id);
  const idx = new Indexing(db, metadata);
  const id = first.indexTxIds[0]!;
  await idx.cancel(access, model, id);
  assert.ok(await idx.runOne());
  const canceled = await idx.inspect(access, model, id, true);
  assert.equal(canceled.state, 'canceled');
  assert.equal(canceled.applied_offset, '1');
  await assert.rejects(run((await capture()).id), /canceled/i);
  const result = await tick();
  assert.equal(result?.ok, false);
  assert.match(result?.error ?? '', /canceled/i);
  assert.deepEqual(await counts(), { builds: 1, receipts: 1, outcomes: 1 });
  write('Beta');
  const next = await run((await capture()).id);
  assert.notEqual(next.id, first.id);
  assert.ok(await idx.runOne());
  assert.equal((await new Objects(db, model, access).read({ type: 'TestRecord', id: '1' })).properties.name, 'Beta');
});

test('a missing receipt blocks the scheduler even before it has adopted the client batch', async t => {
  const { db, run, tick, capture, counts } = await lab(t);
  const first = await run((await capture()).id);
  await db.query(`UPDATE ${db.schema}.pipeline_builds SET index_tx_ids=ARRAY[$2::uuid] WHERE id=$1`, [first.id, randomUUID()]);
  const next = await tick();
  assert.equal(next?.ok, false);
  assert.match(next?.error ?? '', /index/i);
  assert.deepEqual(await counts(), { builds: 1, receipts: 1, outcomes: 1 });
});

for (const previous of [false, true]) {
  test(`a replay of ${previous ? 'an earlier' : 'the current'} batch is never an ordinary new input`, async t => {
    const { pipelines, model, access, write, run, tick, capture, counts } = await lab(t);
    write('Invalid');
    const first = await run((await capture()).id);
    const [row] = await pipelines.listQuarantined(access, model, first.id, 'open');
    assert.ok(row);
    if (previous) {
      write('Beta');
      await run((await capture()).id);
    }
    const replay = await pipelines.replayQuarantined(access, model, {
      quarantinedRowIds: [row.id], patches: { [row.id]: { name: 'Alpha' } },
    });
    assert.equal(replay.state, 'succeeded');
    assert.equal(replay.emittedRows, 1);
    const before = await counts();
    await assert.rejects(run((await capture()).id), previous ? /replay/i : /quarantine/i);
    const scheduled = await tick();
    if (previous) assert.match(scheduled?.error ?? '', /replay/i);
    else assert.equal(scheduled?.skipped, true);
    assert.deepEqual(await counts(), before);
  });
}

test('a manual write finishing later fences the old automatic receipt', async t => {
  const { db, run, capture, counts } = await lab(t);
  const input = await capture();
  const manual = await run(input.id, { reuseScheduledBuild: false });
  const shared = await run(input.id);
  assert.notEqual(shared.id, manual.id);
  await db.query(`UPDATE ${db.schema}.pipeline_builds SET finished_at=clock_timestamp() WHERE id=$1`, [manual.id]);
  await assert.rejects(run(input.id), /manual/i);
  assert.deepEqual(await counts(), { builds: 2, receipts: 2, outcomes: 2 });
});

test('an applied chunk beside a failed one cannot cause a full batch retry', async t => {
  const { db, run, tick, capture, options, counts, metadata, model, access } = await lab(t);
  const csv = ['id,name', ...Array.from({ length: 1001 }, (_, i) => `${i},Alpha`), ''].join('\n');
  writeFileSync(join(options.allowedInputRoots[0]!, 'orders.csv'), csv);
  const input = await capture();
  let first = await run(input.id);
  assert.ok(first.indexTxIds.length === 1 || first.indexTxIds.length === 2);
  assert.equal((await run(input.id)).id, first.id);
  if (first.indexTxIds.length === 1) {
    // A bulk writer already proved the single-receipt shape. Recreate the
    // historical 1000 + 1 split to exercise the same partial-apply path.
    const head = first.indexTxIds[0]!;
    const stored = (await db.query(`SELECT input FROM ${db.schema}.index_transactions WHERE id=$1`, [head])).rows[0]!.input;
    const { rows, offset, ...base } = stored;
    const tail = await new Indexing(db, metadata).submitNext(access, model, { ...base, rows: rows.slice(1000) });
    const part = { ...base, offset, rows: rows.slice(0, 1000) };
    await db.query(`UPDATE ${db.schema}.index_transactions SET input=$2,digest=$3 WHERE id=$1`,
      [head, part, digest({ input: part, release: model.release })]);
    await db.query(`UPDATE ${db.schema}.pipeline_row_outcomes SET index_tx_id=$2 WHERE build_id=$1 AND object_id='1000'`,
      [first.id, tail.id]);
    await db.query(`UPDATE ${db.schema}.pipeline_builds SET index_tx_ids=$2 WHERE id=$1`, [first.id, [head, tail.id]]);
    first = await run(input.id);
  }
  assert.equal(first.indexTxIds.length, 2);
  const moved = await db.query(`UPDATE ${db.schema}.pipeline_row_outcomes SET index_tx_id=$3
    WHERE build_id=$1 AND index_tx_id=$2 AND object_id='999' RETURNING id`, [first.id, first.indexTxIds[0], first.indexTxIds[1]]);
  assert.equal(moved.rows.length, 1);
  await assert.rejects(run(input.id), /index receipt/i, 'a 999 + 2 split cannot replace the recorded 1000 + 1 split');
  await db.query(`UPDATE ${db.schema}.pipeline_row_outcomes SET index_tx_id=$2 WHERE id=$1`, [moved.rows[0]!.id, first.indexTxIds[0]]);
  await db.query(`UPDATE ${db.schema}.pipeline_builds SET index_tx_ids=$2 WHERE id=$1`, [first.id, [...first.indexTxIds].reverse()]);
  await assert.rejects(run(input.id), /index receipt/i, 'a short chunk cannot precede a full one');
  await db.query(`UPDATE ${db.schema}.pipeline_builds SET index_tx_ids=$2 WHERE id=$1`, [first.id, first.indexTxIds]);
  const last = (await db.query(`UPDATE ${db.schema}.pipeline_row_outcomes SET index_tx_id=$3
    WHERE build_id=$1 AND index_tx_id=$2 RETURNING id`, [first.id, first.indexTxIds[1], first.indexTxIds[0]])).rows;
  assert.equal(last.length, 1);
  await assert.rejects(run(input.id), /index receipt/i, 'all emitted rows remain, but one chunk lost all associations');
  await db.query(`UPDATE ${db.schema}.pipeline_row_outcomes SET index_tx_id=$2 WHERE id=$1`, [last[0]!.id, first.indexTxIds[1]]);
  // Prevent a bulk worker from coalescing both offsets into the same claim.
  await db.query(`UPDATE ${db.schema}.index_transactions SET retry_at=now()+interval '1 hour' WHERE id=$1`, [first.indexTxIds[1]]);
  assert.ok(await new Indexing(db, metadata).runOne());
  assert.equal((await run(input.id)).visibility.state, 'partial');
  await db.query(`UPDATE ${db.schema}.index_transactions SET state='failed' WHERE id=$1`, [first.indexTxIds[1]]);
  await assert.rejects(run(input.id), /index/i);
  const next = await tick();
  assert.equal(next?.ok, false);
  assert.match(next?.error ?? '', /index/i);
  assert.deepEqual(await counts(), { builds: 1, receipts: 2, outcomes: 1001 });
});

for (const leader of ['client', 'schedule']) {
  test(`a row-count abort from the ${leader} entry cannot recreate quarantine for the same input`, async t => {
    const { db, run, tick, capture, options, counts, write } = await lab(t, true);
    writeFileSync(join(options.allowedInputRoots[0]!, 'orders.csv'), 'id,name\n1,Alpha\n2,Invalid\n3,Invalid\n');
    const first = leader === 'client' ? await run((await capture()).id) : (await tick())?.build;
    assert.equal(first?.state, 'aborted');
    assert.equal(first?.quarantinedRows, 2);
    const input = await capture();
    await assert.rejects(run(input.id), /aborted/i);
    const again = await tick();
    assert.equal(again?.ok, false);
    assert.match(again?.error ?? '', /aborted/i);
    assert.deepEqual(await counts(), { builds: 1, receipts: 0, outcomes: 3 });
    const quarantines = await db.query(`SELECT build_id FROM ${db.schema}.quarantined_rows`);
    assert.deepEqual(quarantines.rows, [{ build_id: first.id }, { build_id: first.id }]);
    const manual = await run(input.id, { reuseScheduledBuild: false });
    assert.notEqual(manual.id, first.id);
    assert.equal(manual.state, 'aborted');
    write('Alpha');
    assert.equal((await run((await capture()).id)).state, 'succeeded');
  });
}

test('failed C cannot erase the ordering boundary for a delayed A after successful B', async t => {
  const { capture, write, run, counts } = await lab(t);
  const stale = await capture('2030-01-01T00:00:00Z');
  write('Beta');
  await run((await capture('2024-01-01T00:00:00Z')).id);
  write('Gamma');
  const c = await capture();
  t.mock.method(Indexing.prototype, 'submitNext', async () => { throw new Error('synthetic build failure'); }, { times: 1 });
  await assert.rejects(run(c.id), /synthetic build failure/);
  await assert.rejects(run(stale.id), /newer|stale/i);
  assert.deepEqual(await counts(), { builds: 2, receipts: 1, outcomes: 1 });
  write('Alpha');
  assert.equal((await run((await capture()).id)).state, 'succeeded');
});

test('a slow CSV capture cannot finish late and overwrite a newer completed observation', async t => {
  const { db, capture, run, write, counts } = await lab(t);
  const transaction = db.transaction.bind(db);
  const read = gate(), resume = gate();
  // The capture has consumed its bytes. Delay the transaction that publishes them.
  t.mock.method(db, 'transaction', async (action: Parameters<typeof transaction>[0]) => {
    read.resolve();
    await resume.promise;
    return transaction(action);
  }, { times: 1 });
  const slow = capture('2031-01-01T00:00:00Z');
  await Promise.race([read.promise, slow]);
  let newer;
  try {
    write('Beta');
    newer = await capture('2022-01-01T00:00:00Z');
    await run(newer.id);
  } finally {
    resume.resolve();
  }
  const old = await slow;
  assert.notEqual(old.snapshotDigest, newer.snapshotDigest);
  await assert.rejects(run(old.id), /newer|stale/i);
  const { rows } = await db.query(
    `SELECT a.capture_started_at < b.created_at AS earlier_read, a.created_at > b.created_at AS later_save
     FROM ${db.schema}.input_snapshots a, ${db.schema}.input_snapshots b WHERE a.id=$1 AND b.id=$2`,
    [old.id, newer.id],
  );
  assert.deepEqual(rows, [{ earlier_read: true, later_save: true }]);
  assert.deepEqual(await counts(), { builds: 1, receipts: 1, outcomes: 1 });
});

for (const empty of [true, false]) {
  test(`native unchanged ${empty ? 'empty billing' : 'CSV'} input still skips after an explicit same-input recompute`, async t => {
    const { run, tick, capture, write, counts, verifySchedule } = await lab(t);
    if (empty) write();
    const first = await tick();
    assert.ok(first?.build);
    const manual = await run((await capture()).id, { reuseScheduledBuild: false });
    assert.notEqual(manual.id, first.build.id);
    const repeated = await tick();
    assert.equal(repeated?.skipped, true, repeated?.error);
    await verifySchedule(first.build.id);
    assert.deepEqual(await counts(), { builds: 2, receipts: empty ? 0 : 2, outcomes: empty ? 0 : 2 });
    assert.notEqual((await run((await capture()).id)).id, manual.id);
  });
}

for (const corruption of ['missing index', 'wrong actor', 'wrong row count', 'superseded index']) {
  test(`a matching manual recompute cannot hide the scheduled receipt's ${corruption}`, async t => {
    const { db, tick, capture, run, counts, schedule } = await lab(t);
    const first = (await tick())?.build;
    assert.ok(first);
    const manual = await run((await capture()).id, { reuseScheduledBuild: false });
    assert.notEqual(manual.id, first.id);
    const s = db.schema;
    if (corruption === 'missing index') {
      await db.query(`UPDATE ${s}.pipeline_builds SET index_tx_ids=ARRAY[$2::uuid] WHERE id=$1`, [first.id, randomUUID()]);
    } else if (corruption === 'wrong actor') {
      await db.query(`UPDATE ${s}.pipeline_builds SET started_by='other' WHERE id=$1`, [first.id]);
    } else if (corruption === 'wrong row count') {
      await db.query(`UPDATE ${s}.input_snapshots SET row_count=row_count+1 WHERE id=$1`, [first.inputSnapshotIds[0]]);
    } else {
      await db.query(`UPDATE ${s}.index_transactions SET state='applied',applied_to_projection=false WHERE id=$1`,
        [first.indexTxIds[0]]);
    }
    const repeated = await tick();
    assert.equal(repeated?.ok, false);
    assert.match(repeated?.error ?? '', /receipt/i);
    const saved = await db.query(`SELECT last_build_id, claim_token FROM ${s}.pipeline_sync_schedules WHERE id=$1`, [schedule.id]);
    assert.deepEqual(saved.rows, [{ last_build_id: first.id, claim_token: null }]);
    assert.deepEqual(await counts(), { builds: 2, receipts: 2, outcomes: 2 });
  });
}

for (const confirmation of ['client', 'schedule', 'adoption']) {
  test(`a later ${confirmation} confirmation of A fences a delayed B without rewriting the original receipt`, async t => {
    const { db, metadata, model, access, scheduler, schedule, pipe, pipelines, options, run, tick, capture, write, counts } = await lab(t);
    // Use the real worker clock for the leading write, so the later direct
    // write is not compared with a deliberately future-dated observation.
    const first = confirmation === 'schedule' ? (await scheduler.tickOne(metadata))?.build : await run((await capture()).id);
    assert.ok(first);
    const idx = new Indexing(db, metadata);
    assert.ok(await idx.runOne());
    write('Beta');
    const delayed = await capture('2030-04-01T00:00:00Z');
    write('Alpha');
    if (confirmation === 'client') assert.equal((await run((await capture('2020-01-02T00:00:00Z')).id)).id, first.id);
    else assert.equal((await tick())?.skipped, true);
    // Reading an older equivalent input again cannot move the boundary back.
    assert.equal((await run(first.inputSnapshotIds[0]!)).id, first.id);
    await scheduler.configure(access, model, {
      pipelineId: pipe.id, intervalSeconds: 90, mode: 'full', startImmediately: true, skipUnchanged: true,
    });
    const peer = new Database(process.env.EIGOS_TEST_DATABASE_URL!, db.schema.replaceAll('"', ''));
    t.after(() => peer.close());
    const caller = await Access.load(peer, principal);
    await assert.rejects(new Pipelines(peer, options).run(caller, model, {
      pipelineId: pipe.id, inputSnapshots: { raw: delayed.id }, reuseScheduledBuild: true,
    }), /stale|newer/i);
    assert.deepEqual(await counts(), { builds: 1, receipts: 1, outcomes: 1 });
    const original = await pipelines.getBuild(access, model, first.id);
    assert.deepEqual(original.inputSnapshotIds, first.inputSnapshotIds);
    assert.deepEqual(original.indexTxIds, first.indexTxIds);
    const { rows } = await db.query(
      `SELECT sc.confirmed_capture_at>i.created_at AS newer, sc.last_build_id AS last
       FROM ${db.schema}.pipeline_sync_schedules sc JOIN ${db.schema}.input_snapshots i ON i.id=$2
       WHERE sc.id=$1`, [schedule.id, delayed.id],
    );
    assert.deepEqual(rows, [{ newer: true, last: confirmation === 'client' ? null : first.id }]);
    const objects = new Objects(db, model, access);
    assert.equal((await objects.read({ type: 'TestRecord', id: '1' })).properties.name, 'Alpha');
    write('Beta');
    const fresh = await run((await capture('2020-01-03T00:00:00Z')).id);
    assert.notEqual(fresh.id, first.id);
    assert.ok(await idx.runOne());
    assert.equal((await objects.read({ type: 'TestRecord', id: '1' })).properties.name, 'Beta');
  });
}

test('mere captures never advance the successful input boundary', async t => {
  const { run, capture, write, tick, counts } = await lab(t);
  assert.ok((await tick())?.build);
  write('Beta');
  const valid = await capture();
  write('Gamma');
  await capture();
  const result = await run(valid.id);
  assert.equal(result.state, 'succeeded');
  assert.deepEqual(await counts(), { builds: 2, receipts: 2, outcomes: 2 });
});

for (const disposition of ['applied', 'missing', 'failed', 'superseded']) {
  test(`an independent manual stream with ${disposition} receipts cannot replace the automatic build`, async t => {
    const { db, metadata, model, access, schedule, run, capture, tick, counts, grants } = await lab(t);
    const idx = new Indexing(db, metadata);
    const first = (await tick())?.build;
    assert.ok(first);
    assert.ok(await idx.runOne());
    const manual = await run((await capture()).id, { reuseScheduledBuild: false, stream: 'explicit-manual' });
    const id = manual.indexTxIds[0]!;
    if (disposition === 'failed') await setGrants(db, principal.owner, businessGrants(model));
    assert.ok(await idx.runOne());
    await setGrants(db, principal.owner, grants);
    await access.refresh();
    const receipt = await idx.inspect(access, model, id);
    assert.equal(receipt.stream, 'explicit-manual');
    assert.equal(receipt.state, disposition === 'failed' ? 'failed' : 'applied');
    if (disposition === 'missing') {
      await db.query(`UPDATE ${db.schema}.pipeline_builds SET index_tx_ids=ARRAY[$2::uuid] WHERE id=$1`, [manual.id, randomUUID()]);
    } else if (disposition === 'superseded') {
      await db.query(`UPDATE ${db.schema}.index_transactions SET applied_to_projection=false WHERE id=$1`, [id]);
    }
    const result = await tick();
    if (disposition === 'applied') {
      assert.equal(result?.skipped, true, result?.error);
      assert.equal(result?.ok, true);
    } else {
      assert.equal(result?.ok, false);
      assert.match(result?.error ?? '', /receipt|index/i);
    }
    const { rows } = await db.query(`SELECT last_build_id,claim_token FROM ${db.schema}.pipeline_sync_schedules WHERE id=$1`, [schedule.id]);
    assert.deepEqual(rows, [{ last_build_id: first.id, claim_token: null }]);
    assert.deepEqual(await counts(), { builds: 2, receipts: 2, outcomes: 2 });
  });
}

test('a rolled-back native skip cannot advance the confirmed capture time', async t => {
  const { db, schedule, capture, write, run, tick } = await lab(t);
  const first = (await tick())?.build;
  assert.ok(first);
  const read = async () => (await db.query(
    `SELECT confirmed_capture_at::text AS boundary,last_build_id FROM ${db.schema}.pipeline_sync_schedules WHERE id=$1`,
    [schedule.id],
  )).rows[0]!;
  const before = await read();
  assert.ok(before.boundary);
  write('Beta');
  const pending = await capture();
  write('Alpha');
  let interrupted = false;
  const query = db.query.bind(db);
  t.mock.method(db, 'query', async (sql: string, values?: unknown[], client?: Parameters<typeof query>[2]) => {
    const result = await query(sql, values, client);
    if (!interrupted && sql.includes('SET confirmed_capture_at=')) {
      interrupted = true;
      throw new Error('synthetic failed skip commit');
    }
    return result;
  });
  const skipped = await tick();
  assert.ok(interrupted);
  assert.equal(skipped?.ok, false);
  assert.deepEqual(await read(), before);
  assert.equal((await run(pending.id)).state, 'succeeded');
});

test('an older applied index ID cannot certify a different build whose own transaction is pending', async t => {
  const { db, metadata, access, model, run, capture, write, tick, counts } = await lab(t);
  const idx = new Indexing(db, metadata);
  const a = await run((await capture()).id);
  assert.ok(await idx.runOne());
  write('Beta');
  const b = await run((await capture()).id);
  const again = await capture();
  const replaceIds = (ids: string[]) => db.query(
    `UPDATE ${db.schema}.pipeline_builds SET index_tx_ids=$2 WHERE id=$1`, [b.id, ids],
  );
  await replaceIds(a.indexTxIds);
  await assert.rejects(run(again.id), /index receipt/i);
  assert.equal((await tick())?.ok, false);
  assert.deepEqual(await counts(), { builds: 2, receipts: 2, outcomes: 2 });
  const graph = new Objects(db, model, access);
  assert.equal((await graph.read({ type: 'TestRecord', id: '1' })).properties.name, 'Alpha');
  assert.equal((await idx.inspect(access, model, b.indexTxIds[0]!)).state, 'pending');
  await replaceIds(b.indexTxIds);
  assert.equal((await run(again.id)).visibility.state, 'waiting');
  assert.ok(await idx.runOne());
  assert.equal((await run(again.id)).visibility.state, 'applied');
  assert.equal((await graph.read({ type: 'TestRecord', id: '1' })).properties.name, 'Beta');
});

test('missing, extra or incorrectly scoped emitted outcomes invalidate the build receipt', async t => {
  const { db, run, capture, counts } = await lab(t);
  const a = await run((await capture()).id);
  const again = await capture();
  const table = `${db.schema}.pipeline_row_outcomes`;
  const { rows: [original] } = await db.query(`SELECT * FROM ${table} WHERE build_id=$1`, [a.id]);
  for (const [column, value] of [
    ['owner', 'other'], ['ontology', 'Other'], ['input_snapshot_id', again.id],
    ['index_tx_id', null], ['index_tx_id', randomUUID()], ['outcome', 'dropped'],
  ] as const) {
    const change = (next: unknown) => db.query(`UPDATE ${table} SET ${column}=$2 WHERE id=$1`, [original!.id, next]);
    await change(value);
    await assert.rejects(run(again.id), /index receipt/i, column);
    await change(original![column]);
  }
  assert.equal((await run(again.id)).id, a.id);
  await db.query(
    `INSERT INTO ${table} (id, build_id, owner, ontology, input_snapshot_id, row_locator, outcome, index_tx_id)
     SELECT gen_random_uuid(),build_id,owner,ontology,input_snapshot_id,'extra','emitted',index_tx_id FROM ${table} WHERE id=$1`,
    [original!.id],
  );
  await assert.rejects(run(again.id), /index receipt/i);
  assert.deepEqual(await counts(), { builds: 1, receipts: 1, outcomes: 2 });
});

for (const corrupt of ['manual', 'scheduled']) {
  test(`preserving a native result checks the ${corrupt} build's own index associations`, async t => {
    const { db, metadata, run, capture, tick, counts } = await lab(t);
    const idx = new Indexing(db, metadata);
    const scheduled = (await tick())?.build;
    assert.ok(scheduled);
    assert.ok(await idx.runOne());
    const manual = await run((await capture()).id, { reuseScheduledBuild: false });
    assert.ok(await idx.runOne());
    const [target, other] = corrupt === 'manual' ? [manual, scheduled] : [scheduled, manual];
    await db.query(`UPDATE ${db.schema}.pipeline_builds SET index_tx_ids=$2 WHERE id=$1`, [target.id, other.indexTxIds]);
    const result = await tick();
    assert.equal(result?.ok, false);
    assert.match(result?.error ?? '', /index receipt/i);
    assert.deepEqual(await counts(), { builds: 2, receipts: 2, outcomes: 2 });
  });
}

test('legacy native receipts retain valid row associations and remain reusable', async t => {
  const { db, run, capture, tick, counts } = await lab(t);
  const original = (await tick())?.build;
  assert.ok(original);
  await db.query(`UPDATE ${db.schema}.pipeline_builds SET sync_schedule_id=NULL WHERE id=$1`, [original.id]);
  await db.query(`UPDATE ${db.schema}.input_snapshots SET capture_started_at=NULL WHERE id=$1`, [original.inputSnapshotIds[0]]);
  await db.query(`UPDATE ${db.schema}.pipeline_sync_schedules SET confirmed_capture_at=NULL WHERE last_build_id=$1`, [original.id]);
  assert.equal((await run((await capture()).id)).id, original.id);
  assert.equal((await tick())?.skipped, true);
  assert.deepEqual(await counts(), { builds: 1, receipts: 1, outcomes: 1 });
});

for (const size of [1001, 2025]) {
  test(`a retained ${size}-row bulk receipt is reusable independently of the current writer width`, async t => {
    const { db, run, capture, options, counts, model } = await lab(t);
    const csv = ['id,name', ...Array.from({ length: size }, (_, i) => `${i},Alpha`), ''].join('\n');
    writeFileSync(join(options.allowedInputRoots[0]!, 'orders.csv'), csv);
    const first = await run((await capture()).id);
    const [head, ...rest] = first.indexTxIds;
    assert.ok(head);
    if (rest.length) {
      // Model an existing bulk receipt, without changing the local enqueue API.
      const tx = await db.query(`SELECT input FROM ${db.schema}.index_transactions WHERE id=ANY($1) ORDER BY offset_value`,
        [first.indexTxIds]);
      const bulk = { ...tx.rows[0]!.input, rows: tx.rows.flatMap(r => r.input.rows) };
      assert.equal(bulk.rows.length, size);
      await db.query(`UPDATE ${db.schema}.index_transactions SET input=$2,digest=$3 WHERE id=$1`,
        [head, bulk, digest({ input: bulk, release: model.release })]);
      await db.query(`UPDATE ${db.schema}.pipeline_row_outcomes SET index_tx_id=$2 WHERE build_id=$1`, [first.id, head]);
      await db.query(`UPDATE ${db.schema}.pipeline_builds SET index_tx_ids=$2 WHERE id=$1`, [first.id, [head]]);
      await db.query(`DELETE FROM ${db.schema}.index_transactions WHERE id=ANY($1)`, [rest]);
    }
    const repeated = await run((await capture()).id);
    assert.equal(repeated.id, first.id);
    assert.deepEqual(repeated.indexTxIds, [head]);
    assert.equal(repeated.visibility.state, 'waiting');
    assert.deepEqual(await counts(), { builds: 1, receipts: 1, outcomes: size });
    await db.query(`UPDATE ${db.schema}.pipeline_row_outcomes SET index_tx_id=NULL WHERE build_id=$1 AND object_id=$2`, [first.id, String(size - 1)]);
    await assert.rejects(async () => run((await capture()).id), /index receipt/i);
  });
}
