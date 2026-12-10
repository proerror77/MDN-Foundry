import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { randomBytes, randomUUID } from 'node:crypto';
import { chmod, mkdir, mkdtemp, rename, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import { promisify } from 'node:util';
import { Conflict, NotFound, PermissionDenied, digest, type Principal } from '../../../packages/core/identity.js';
import { Access, businessGrants, setGrants } from '../../../packages/runtime/access.js';
import { Database } from '../../../packages/runtime/database.js';
import { PublishedOntology } from '../../../packages/runtime/metadata.js';
import { objectPolicySchema } from '../../../packages/runtime/security.js';
import {
  BallistaStagedAdapter, ballistaStagedPlanDigest, type BallistaStagedTransport,
} from '../../../packages/runtime/query-execution/ballista-staged.js';
import type { QueryInputSnapshot } from '../../../packages/runtime/query-execution/contracts.js';
import {
  hashSnapshotBytes, LocalInputSnapshotCatalog, snapshotCatalogId, verifyInputSnapshot,
} from '../../../packages/runtime/query-execution/input-snapshot-catalog.js';
import { InputSnapshotParquetCodec } from '../../../packages/runtime/query-execution/input-snapshot-parquet.js';
import { QueryInputSnapshotExporter } from '../../../packages/runtime/query-execution/input-snapshot.js';
import { parquetQueryResultCodec } from '../../../packages/runtime/query-execution/result-codec.js';
import { QueryResultService } from '../../../packages/runtime/query-execution/result-service.js';
import { initializeQueryExecution, QueryExecutionStore } from '../../../packages/runtime/query-execution/store.js';

const run = promisify(execFile);
const signal = AbortSignal.timeout(150_000);
const approvedPlan = 'order-ids-with-at-least-three-units-v1';

function gate() {
  let release!: () => void;
  const wait = new Promise<void>(resolve => { release = resolve; });
  return { wait, release };
}

test('publishes only the authorized results of the pinned Ballista staged job', { timeout: 150_000 }, async t => {
  const { EIGOS_TEST_DATABASE_URL: connection, EIGOS_INPUT_SNAPSHOT_BIN: codecPath,
    FOUNDRY_BALLISTA_FIXTURE: fixture, FOUNDRY_BALLISTA_INPUTS: inputRoot } = process.env;
  assert.ok(connection && codecPath && fixture && inputRoot, 'Run the disposable replay.sh harness');
  const endpoint = new URL(connection);
  assert.equal(endpoint.hostname, '127.0.0.1');
  assert.equal(endpoint.password, 'synthetic-only');
  assert.match(fixture, /^foundry-p5-[a-z0-9]+$/);
  const db = new Database(connection, 'eigos_ballista_' + randomUUID().replaceAll('-', ''));
  t.after(() => db.close());
  await db.initialize();
  await initializeQueryExecution(db);
  const installation = { tenantId: randomUUID(), installationId: 'isolated-p5' };
  const principal: Principal = { owner: 'user:fixture-owner', clientId: 'fixture-client', scopes: ['ontology:read'] };
  const model = new PublishedOntology({
    id: 'FixtureOrders', version: '1', interfaceTypes: [], linkTypes: [], functionTypes: [], actionTypes: [], dataSources: [],
    objectTypes: [{
      apiName: 'Order', displayName: 'Order', description: 'Synthetic order', primaryKey: 'id', titleProperty: 'id',
      scope: 'owner', interfaces: {},
      properties: {
        id: { description: 'Order ID', schema: { type: 'string' }, required: true },
        units: { description: 'Purchased units', schema: { type: 'integer' } },
        visible: { description: 'Row visibility', schema: { type: 'boolean' } },
        unitsVisible: { description: 'Cell visibility', schema: { type: 'boolean' } },
        privateNote: { description: 'Excluded property', schema: { type: 'string' } },
      },
    }],
  }, digest('fixture-orders-v1'), randomUUID(), 'fixture-runtime', { functions: {}, sources: {} });
  await db.query(`INSERT INTO ${db.schema}.releases(digest,body,definition_digest,projection,runtime_id,bindings,state,machinery_states)
    VALUES($1,$2,$3,$4,$5,$6,'active','{}')`, [model.release, model.document, model.digest, model.projection, model.runtimeId, model.bindings]);
  await db.query(`INSERT INTO ${db.schema}.ontology VALUES($1,$2)`, [model.document.id, model.release]);
  const grants = businessGrants(model);
  await setGrants(db, principal.owner, grants);
  await db.query(`INSERT INTO ${db.schema}.object_policies VALUES($1,'Order',$2)`, [
    model.document.id, objectPolicySchema.parse({
      read: { all: [{ op: 'equals', property: 'visible', value: true }] },
      properties: { units: { all: [{ op: 'equals', property: 'unitsVisible', value: true }] } },
    }),
  ]);
  const seed = [
    ['03-猫', 3, true, true, principal.owner], ['09-null', null, true, true, principal.owner],
    ['01-first', 7, true, true, principal.owner], ['02-small', 2, true, true, principal.owner],
    ['04-last', 12, true, true, principal.owner], ['05-hidden', 100, false, true, principal.owner],
    ['06-masked', 100, true, false, principal.owner], ['07-other-owner', 100, true, true, 'user:other-fixture'],
    ['03-a', 3, true, true, principal.owner], ['03-é', 3, true, true, principal.owner],
  ] as const;
  for (const [id, units, visible, unitsVisible, owner] of seed) {
    await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties) VALUES($1,$2,'Order',$3,$4)`,
      [model.projection, owner, id, { id, units, visible, unitsVisible, privateNote: 'fixture-only' }]);
  }

  const catalogRoot = join(dirname(inputRoot), 'catalog');
  const catalog = new LocalInputSnapshotCatalog(catalogRoot);
  const codec = new InputSnapshotParquetCodec(codecPath);
  const context = { access: await Access.load(db, principal, undefined, [model.document.id]), model };
  const exporter = new QueryInputSnapshotExporter(db, installation, catalog, { pageRows: 1 }, codec);
  const request = {
    requestId: 'approved-orders', kind: 'owner-projection', format: 'foundry-input-parquet-v1',
    objects: [{ type: 'Order', fields: ['units'] }], links: [],
  };
  const reference = () => db.transaction(async client => {
    await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY', [], client);
    const { rows: [cut] } = await db.query<{ cut: string }>('SELECT pg_current_snapshot()::text AS cut', [], client);
    const { rows } = await db.query<{ id: string }>(`
      SELECT id FROM ${db.schema}.objects
      WHERE projection=$1 AND owner=$2 AND type='Order'
        AND properties->'visible'='true'::jsonb AND properties->'unitsVisible'='true'::jsonb
        AND (properties->>'units')::bigint >= 3
      ORDER BY id COLLATE "C"
    `, [model.projection, principal.owner], client);
    return { cut: digest(cut!.cut), rows };
  });
  const before = await reference();
  const input = await exporter.export({ principal, model }, request, signal);
  assert.equal(input.commitVector[0]?.commit, before.cut);
  assert.deepEqual(before.rows.map(row => row.id), ['01-first', '03-a', '03-é', '03-猫', '04-last']);
  // Change PostgreSQL after the cut. A live read now gives a different answer.
  await db.query(`UPDATE ${db.schema}.objects SET properties=jsonb_set(properties,'{units}','0') WHERE id='01-first'`);
  assert.notDeepEqual((await reference()).rows, before.rows);
  const scope = { ...installation, actorId: principal.owner, ontologyId: model.document.id };
  const snapshot = await verifyInputSnapshot(catalog, scope, request.requestId, input.manifest, signal, codec);
  const snapshotId = snapshotCatalogId(scope, request.requestId);
  assert.equal(snapshot.rows, 8);
  assert.equal(snapshot.partitions.length, 8);
  t.diagnostic(JSON.stringify({ snapshot: input.manifest.sha256, cut: before.cut, inputPartitions: snapshot.partitions,
    referenceHash: digest(before.rows) }));

  let submissions = 0;
  let collectInterception: ((output: Awaited<ReturnType<BallistaStagedTransport['collect']>>) =>
    Promise<Awaited<ReturnType<BallistaStagedTransport['collect']>>>) | undefined;
  async function native(action: string, id: string) {
    const { stdout, stderr } = await run('docker', ['exec', fixture + '-client', 'python', 'client.py', action, id],
      { timeout: 15_000, maxBuffer: 4 * 1024 * 1024 });
    if (stderr.trim()) t.diagnostic(stderr.trim());
    return JSON.parse(stdout);
  }
  const transport: BallistaStagedTransport = {
    async submitOrderFilter(attempt, files) {
      submissions++;
      const candidate = await mkdtemp(join(dirname(inputRoot!), '.dispatch-'));
      for (const [index, bytes] of files.entries()) {
        await writeFile(join(candidate, `p${String(index).padStart(4, '0')}.parquet`), bytes, { mode: 0o444, flag: 'wx' });
      }
      const published = join(inputRoot!, attempt);
      await rename(candidate, published);
      await chmod(published, 0o555);
      const result = await native('submit', attempt);
      assert.deepEqual(result.inputHashes, files.map(bytes => hashSnapshotBytes(Buffer.from(bytes))));
      t.diagnostic(JSON.stringify(result));
      return result.jobId;
    },
    async status(id) { return (await native('status', id)).status; },
    async cancel(id) { return (await native('cancel', id)).acknowledged; },
    async collect(id) {
      const result = await native('collect', id);
      const bytes = Buffer.from(result.parquet, 'base64');
      assert.equal(result.jobId, id);
      assert.equal(result.ordinal, 0);
      assert.equal(result.sha256, hashSnapshotBytes(bytes));
      const { schema, rows } = await parquetQueryResultCodec.decode(bytes);
      assert.equal(rows.length, result.rows);
      t.diagnostic(JSON.stringify({ flightJobId: id, rows: rows.length, parquetSha256: result.sha256 }));
      const output = { schema, partitions: (async function* () { yield { ordinal: 0, source: bytes }; })() };
      return collectInterception ? collectInterception(output) : output;
    },
  };
  const store = new QueryExecutionStore(db, installation);
  const resultRoot = join(dirname(inputRoot), 'results');
  await mkdir(resultRoot);
  const key = randomBytes(32);
  const results = new QueryResultService(db, installation, resultRoot, key);
  const adapter = new BallistaStagedAdapter(db, installation, catalog, codec, results, transport);
  const accept = (snapshot: QueryInputSnapshot = input, queryDigest = ballistaStagedPlanDigest) => store.accept(context, {
    queryDigest, resultKind: 'table',
    idempotencyKey: randomUUID(), logicalOperationId: randomUUID(),
    expiresAt: new Date(Date.now() + 90_000).toISOString(), budget: null, input: snapshot,
  });
  const start = (jobId: string) => adapter.start(context, { jobId, requestId: request.requestId, plan: approvedPlan }, signal);
  const runJob = async () => start((await accept()).id);
  async function waitForStatus(id: string, expected: 'running' | 'successful' | 'cancelled') {
    const deadline = Date.now() + 15_000;
    for (;;) {
      const status = await transport.status(id);
      if (status === expected) return;
      assert.ok((status === 'queued' || status === 'running') && Date.now() < deadline, `unexpected native status: ${status}`);
      await delay(100);
    }
  }
  const waitForSuccess = (id: string) => waitForStatus(id, 'successful');
  async function outstanding(jobId: string, expectedState: string) {
    const job = await store.getJob(context, jobId);
    assert.equal(job.state, expectedState);
    assert.equal(job.resultId, null);
    assert.equal(job.generation, 1);
    const attempt = await store.getAttempt(context, jobId, job.generation);
    assert.equal(attempt.state, 'running');
    assert.equal(attempt.usage, null);
    assert.equal(attempt.finishedAt, null);
    await assert.rejects(store.claimAttempt(context, jobId, 1_000, null), Conflict);
    return attempt;
  }

  await t.test('rejects unreviewed requests, mismatched provenance and altered bytes before dispatch', async () => {
    const job = await accept();
    const selection = { jobId: job.id, requestId: request.requestId, plan: approvedPlan };
    await assert.rejects(adapter.start(context, { ...selection, plan: 'arbitrary' }, signal));
    for (const extra of ['sql', 'path', 'endpoint', 'config', 'credentials']) {
      await assert.rejects(adapter.start(context, { ...selection, [extra]: 'fixture' }, signal));
    }
    await assert.rejects(adapter.start(context, { ...selection, requestId: 'another-scope' }, signal), /outside its scope/);
    const wrongTenant = { ...installation, tenantId: randomUUID() };
    const other = new BallistaStagedAdapter(db, wrongTenant, catalog, codec, results, transport);
    await assert.rejects(other.start(context, selection, signal), NotFound);
    await assert.rejects(start((await accept(input, digest('unsupported'))).id), /outside the reviewed/);
    await assert.rejects(start((await accept({ ...input, actualTime: '2000-01-01T00:00:00.000Z' })).id),
      /Snapshot is outside/);
    const jsonl = await exporter.export({ principal, model }, { ...request, requestId: 'plain', format: 'foundry-input-jsonl-v1' }, signal);
    await assert.rejects(adapter.start(context, { ...selection, requestId: 'plain', jobId: (await accept(jsonl)).id }, signal),
      /Snapshot is outside/);
    const extra = await exporter.export({ principal, model }, {
      ...request, requestId: 'extra-column', objects: [{ type: 'Order', fields: ['units', 'privateNote'] }],
    }, signal);
    await assert.rejects(adapter.start(context, { ...selection, requestId: 'extra-column', jobId: (await accept(extra)).id }, signal),
      /Snapshot is outside/);
    const partition = snapshot.partitions[0]!;
    const saved = await catalog.read(snapshotId, partition.file, partition.bytes, signal);
    const file = join(catalogRoot, snapshotId, partition.file);
    try {
      await writeFile(file, Buffer.alloc(saved.length));
      await assert.rejects(start(job.id), /partition checksum differs/);
    } finally {
      await writeFile(file, saved);
    }
    assert.equal(submissions, 0);
    assert.equal((await store.getJob(context, job.id)).generation, 0);
  });

  await t.test('rejects missing output, then publishes and pages the complete same-job result', async () => {
    const receipt = await runJob();
    await waitForSuccess(receipt.executorJobId);
    collectInterception = async output => ({ ...output, partitions: (async function* () {})() });
    try {
      await assert.rejects(adapter.observe(context, receipt), /Missing query result partitions/);
      await outstanding(receipt.jobId, 'running');
    } finally {
      collectInterception = undefined;
    }
    const { status, resultId } = await adapter.observe(context, receipt);
    assert.equal(status, 'successful');
    assert.ok(resultId);
    const observed = [];
    const pageSizes = [];
    for await (const page of results.readPages(context, receipt.jobId, resultId, { limit: 2 })) {
      pageSizes.push(page.rows.length);
      observed.push(...page.rows);
    }
    assert.deepEqual(pageSizes, [2, 2, 1]);
    assert.deepEqual(observed, before.rows);
    const manifest = await store.getResult(context, receipt.jobId, resultId);
    assert.equal(manifest.complete, true);
    assert.equal(manifest.partitions.length, 1);
    assert.equal(manifest.rows, observed.length);
    assert.equal((await store.getAttempt(context, receipt.jobId, 1)).state, 'succeeded');
    t.diagnostic(JSON.stringify({ ...receipt, resultId, pageSizes, observedHash: digest(observed), checksum: manifest.checksum }));
    const stranger = new QueryResultService(db, { ...installation, tenantId: randomUUID() }, resultRoot, key);
    await assert.rejects(stranger.readPage(context, receipt.jobId, resultId), NotFound);
    try {
      await setGrants(db, principal.owner, []);
      await assert.rejects(results.readPage(context, receipt.jobId, resultId), PermissionDenied);
    } finally {
      await setGrants(db, principal.owner, grants);
    }
  });

  async function racePublication(phase: 'handoff' | 'staging',
    block: (receipt: Awaited<ReturnType<typeof start>>) => Promise<void>) {
    const receipt = await runJob();
    await waitForSuccess(receipt.executorJobId);
    const entered = gate();
    const release = gate();
    const hold = async () => { entered.release(); await release.wait; };
    collectInterception = async output => {
      if (phase === 'staging') {
        const partitions = (async function* () { await hold(); yield* output.partitions; })();
        return { ...output, partitions };
      }
      await hold();
      return output;
    };
    const publishing = adapter.observe(context, receipt);
    const publicationRefused = assert.rejects(publishing, /attempt no longer holds/);
    try {
      await Promise.race([entered.wait, publishing]);
      await block(receipt);
    } finally {
      release.release();
      collectInterception = undefined;
      await publicationRefused;
    }
    assert.equal((await store.getJob(context, receipt.jobId)).resultId, null);
  }

  await t.test('blocks publication after cancellation and leaves a cancel acknowledgement unsettled', async () => {
    await racePublication('staging', async receipt => {
      assert.equal((await adapter.forwardCancellation(context, receipt)).acknowledged, false);
      assert.equal((await store.cancel(context, receipt.jobId)).state, 'cancelling');
      assert.equal((await adapter.forwardCancellation(context, receipt)).acknowledged, true);
      await outstanding(receipt.jobId, 'cancelling');
    });
  });

  await t.test('blocks publication after the database attempt lease expires during Flight handoff', async () => {
    await racePublication('handoff', async receipt => {
      const attempt = await outstanding(receipt.jobId, 'running');
      await delay(Math.max(0, Date.parse(attempt.leaseExpiresAt) - Date.now() + 150));
      await outstanding(receipt.jobId, 'reconciling');
    });
  });

  await t.test('scheduler Cancelled leaves the attempt outstanding before executors resume', async () => {
    const executors = [1, 2, 3].map(index => `${fixture}-executor-${index}`);
    await run('docker', ['pause', ...executors], { timeout: 10_000 });
    try {
      const receipt = await runJob();
      await waitForStatus(receipt.executorJobId, 'running');
      assert.equal((await store.cancel(context, receipt.jobId)).state, 'cancelling');
      assert.equal((await adapter.forwardCancellation(context, receipt)).acknowledged, true);
      await waitForStatus(receipt.executorJobId, 'cancelled');
      assert.deepEqual(await adapter.observe(context, receipt), { status: 'cancelled' });
      const { stdout } = await run('docker', ['inspect', '--format', '{{.State.Paused}}', ...executors]);
      assert.deepEqual(stdout.trim().split('\n'), ['true', 'true', 'true']);
      const attempt = await outstanding(receipt.jobId, 'cancelling');
      t.diagnostic(JSON.stringify({ schedulerCancelled: receipt.executorJobId, executorsPaused: executors.length,
        attemptState: attempt.state, finishedAt: attempt.finishedAt, usage: attempt.usage }));
    } finally {
      await run('docker', ['unpause', ...executors], { timeout: 10_000 });
    }
  });

  await t.test('scheduler restart loses status and cancellation acknowledgement does not settle it', async () => {
    const receipt = await runJob();
    await waitForSuccess(receipt.executorJobId);
    await run('docker', ['restart', fixture + '-scheduler'], { timeout: 15_000 });
    const deadline = Date.now() + 10_000;
    for (;;) {
      const status = await native('status', receipt.executorJobId);
      if (status.reachable) {
        assert.deepEqual(status, { status: 'unknown', present: false, reachable: true });
        break;
      }
      assert.ok(Date.now() < deadline, 'restarted scheduler is unavailable');
      await delay(100);
    }
    assert.deepEqual(await adapter.observe(context, receipt), { status: 'unknown' });
    await outstanding(receipt.jobId, 'running');
    assert.equal((await store.cancel(context, receipt.jobId)).state, 'cancelling');
    assert.equal((await adapter.forwardCancellation(context, receipt)).acknowledged, true);
    assert.deepEqual(await adapter.observe(context, receipt), { status: 'unknown' });
    assert.deepEqual(await native('status', receipt.executorJobId), { status: 'unknown', present: false, reachable: true });
    await outstanding(receipt.jobId, 'cancelling');
    assert.equal(submissions, 5);
  });
});
