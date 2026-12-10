import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { randomBytes, randomUUID } from 'node:crypto';
import { mkdir, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import { promisify } from 'node:util';
import { Conflict, NotFound, PermissionDenied, digest, type Principal } from '../../../packages/core/identity.js';
import { Access, businessGrants, setGrants } from '../../../packages/runtime/access.js';
import { Database } from '../../../packages/runtime/database.js';
import { PublishedOntology } from '../../../packages/runtime/metadata.js';
import { objectPolicySchema } from '../../../packages/runtime/security.js';
import {
  BallistaStagedAdapter, ballistaStagedPlanDigest, type BallistaStagedTransport, type BallistaStagedReconciliation,
} from '../../../packages/runtime/query-execution/ballista-staged.js';
import type { QueryInputSnapshot } from '../../../packages/runtime/query-execution/contracts.js';
import {
  LocalInputSnapshotCatalog, snapshotCatalogId, verifyInputSnapshot,
} from '../../../packages/runtime/query-execution/input-snapshot-catalog.js';
import { InputSnapshotParquetCodec } from '../../../packages/runtime/query-execution/input-snapshot-parquet.js';
import { QueryInputSnapshotExporter } from '../../../packages/runtime/query-execution/input-snapshot.js';
import { fixtureTransport } from './transport.js';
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
  const schema = 'eigos_ballista_' + randomUUID().replaceAll('-', '');
  const db = new Database(connection, schema);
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
  let transportUnavailable = false;
  let submitInterception: ((upstreamId: string) => Promise<string>) | undefined;
  let collectInterception: ((output: Awaited<ReturnType<BallistaStagedTransport['collect']>>) =>
    Promise<Awaited<ReturnType<BallistaStagedTransport['collect']>>>) | undefined;
  const { native, transport: bridge } = fixtureTransport(fixture, inputRoot, message => t.diagnostic(message));
  const transport: BallistaStagedTransport = {
    ...bridge,
    async status(id) {
      if (transportUnavailable) throw new Error('fixture transport unavailable');
      return bridge.status(id);
    },
    async submitOrderFilter(attempt, files) {
      submissions++;
      const id = await bridge.submitOrderFilter(attempt, files);
      return submitInterception ? submitInterception(id) : id;
    },
    async collect(id) {
      const output = await bridge.collect(id);
      return collectInterception ? collectInterception(output) : output;
    },
  };
  const store = new QueryExecutionStore(db, installation);
  const resultRoot = join(dirname(inputRoot), 'results');
  await mkdir(resultRoot);
  const key = randomBytes(32);
  const results = new QueryResultService(db, installation, resultRoot, key);
  let reconciliation!: BallistaStagedReconciliation;
  const adapter = new BallistaStagedAdapter(db, installation, catalog, codec, results, transport, fixture,
    capability => { reconciliation = capability; });
  async function child(mode: 'submit' | 'observe', jobId: string) {
    const { stdout, stderr } = await run(process.execPath, ['--import', 'tsx',
      fileURLToPath(new URL('./restart.ts', import.meta.url)), mode, jobId], {
      env: { ...process.env, FOUNDRY_FIXTURE_SCHEMA: schema, FOUNDRY_FIXTURE_TENANT: installation.tenantId,
        FOUNDRY_FIXTURE_KEY: key.toString('hex') },
      timeout: 25_000,
    });
    if (stderr.trim()) t.diagnostic(stderr.trim());
    return JSON.parse(stdout);
  }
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
    const other = new BallistaStagedAdapter(db, wrongTenant, catalog, codec, results, transport, fixture);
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
    const job = await accept();
    const producer = await child('submit', job.id);
    const { receipt } = producer;
    const persisted = await adapter.getDispatch(context, job.id);
    assert.equal(persisted.upstreamId, receipt.executorJobId);
    assert.equal(persisted.fence.id, receipt.attemptId);
    await waitForSuccess(receipt.executorJobId);
    transportUnavailable = true;
    try {
      await assert.rejects(reconciliation.observe(persisted.fence.id), /transport unavailable/);
      await outstanding(job.id, 'running');
    } finally {
      transportUnavailable = false;
    }
    collectInterception = async output => ({ ...output, partitions: (async function* () {})() });
    try {
      await assert.rejects(adapter.observe(context, receipt.jobId), /Missing query result partitions/);
      await outstanding(receipt.jobId, 'running');
    } finally {
      collectInterception = undefined;
    }
    const observer = await child('observe', job.id);
    assert.notEqual(producer.pid, observer.pid);
    assert.notEqual(producer.backend, observer.backend);
    assert.notEqual(process.pid, observer.pid);
    assert.equal(observer.upstreamId, receipt.executorJobId);
    assert.equal(observer.fenceId, receipt.attemptId);
    const { status, resultId } = observer.observation;
    t.diagnostic(JSON.stringify({ producerPid: producer.pid, observerPid: observer.pid,
      producerBackend: producer.backend, observerBackend: observer.backend, observedOriginal: observer.upstreamId }));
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
    block: (receipt: Awaited<ReturnType<typeof start>>) => Promise<void>, expected = /attempt no longer holds/) {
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
    const publishing = adapter.observe(context, receipt.jobId);
    const publicationRefused = assert.rejects(publishing, expected);
    try {
      await Promise.race([entered.wait, publishing]);
      await block(receipt);
    } finally {
      release.release();
      collectInterception = undefined;
      await publicationRefused;
    }
    const { rows: [row] } = await db.query(`SELECT result_id FROM ${db.schema}.query_jobs WHERE id=$1`, [receipt.jobId]);
    assert.equal(row?.result_id, null);
  }

  await t.test('blocks publication when reads are revoked during Flight handoff', async () => {
    let jobId!: string;
    try {
      await racePublication('handoff', async receipt => {
        jobId = receipt.jobId;
        await setGrants(db, principal.owner, []);
      }, /denied|changed/i);
    } finally {
      await setGrants(db, principal.owner, grants);
    }
    await outstanding(jobId, 'running');
  });

  await t.test('blocks publication after cancellation and leaves a cancel acknowledgement unsettled', async () => {
    await racePublication('staging', async receipt => {
      assert.equal((await reconciliation.forwardCancellation(receipt.attemptId)).acknowledged, false);
      assert.equal((await store.cancel(context, receipt.jobId)).state, 'cancelling');
      assert.equal((await reconciliation.forwardCancellation(receipt.attemptId)).acknowledged, true);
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
      assert.equal((await reconciliation.forwardCancellation(receipt.attemptId)).acknowledged, true);
      await waitForStatus(receipt.executorJobId, 'cancelled');
      assert.deepEqual(await adapter.observe(context, receipt.jobId), { status: 'cancelled' });
      const { stdout } = await run('docker', ['inspect', '--format', '{{.State.Paused}}', ...executors]);
      assert.deepEqual(stdout.trim().split('\n'), ['true', 'true', 'true']);
      const attempt = await outstanding(receipt.jobId, 'cancelling');
      t.diagnostic(JSON.stringify({ schedulerCancelled: receipt.executorJobId, executorsPaused: executors.length,
        attemptState: attempt.state, finishedAt: attempt.finishedAt, usage: attempt.usage }));
    } finally {
      await run('docker', ['unpause', ...executors], { timeout: 10_000 });
    }
  });

  await t.test('lost acknowledgement preserves an uncertain attempt after the real scheduler accepted the query', async () => {
    const job = await accept();
    let lostId!: string;
    submitInterception = async id => {
      lostId = id;
      throw new Error('fixture dropped the acknowledgement');
    };
    try {
      await assert.rejects(start(job.id), /dropped the acknowledgement/);
    } finally {
      submitInterception = undefined;
    }
    await waitForSuccess(lostId);
    const dispatch = await adapter.getDispatch(context, job.id);
    assert.equal(dispatch.upstreamId, null);
    const beforeRetry = submissions;
    await assert.rejects(start(job.id), Conflict);
    assert.equal(submissions, beforeRetry);
    assert.equal(await reconciliation.observe(dispatch.fence.id), 'unknown');
    assert.deepEqual(await reconciliation.forwardCancellation(dispatch.fence.id), { acknowledged: false });
    await outstanding(job.id, 'reconciling');
    t.diagnostic(JSON.stringify({ lostNativeReceipt: lostId, persistedUpstreamId: dispatch.upstreamId, usage: null }));
  });

  await t.test('attaches a late native receipt after cancellation and revocation without exposing it to the caller', async () => {
    const job = await accept();
    const entered = gate();
    const release = gate();
    const peer = new Database(connection, schema);
    const otherStore = new QueryExecutionStore(peer, installation);
    let lateUpstreamId!: string;
    submitInterception = async id => {
      lateUpstreamId = id;
      entered.release();
      await release.wait;
      return id;
    };
    const pending = start(job.id);
    void pending.catch(() => {});
    try {
      await Promise.race([entered.wait, pending]);
      const dispatch = await adapter.getDispatch(context, job.id);
      assert.equal(dispatch.upstreamId, null);
      const access = await Access.load(peer, principal, undefined, [model.document.id]);
      assert.equal((await otherStore.cancel({ access, model }, job.id)).state, 'cancelling');
      assert.deepEqual(await reconciliation.forwardCancellation(dispatch.fence.id), { acknowledged: false });

      let foreign!: BallistaStagedReconciliation;
      const capture = (control: BallistaStagedReconciliation) => { foreign = control; };
      const wrongScheduler = new BallistaStagedAdapter(peer, installation, catalog, codec, results, transport, 'another-scheduler', capture);
      await assert.rejects(wrongScheduler.getDispatch(context, job.id), NotFound);
      await assert.rejects(foreign.observe(dispatch.fence.id), NotFound);
      const tenant = { ...installation, tenantId: randomUUID() };
      const wrongTenant = new BallistaStagedAdapter(peer, tenant, catalog, codec, results, transport, fixture, capture);
      await assert.rejects(wrongTenant.getDispatch(context, job.id), NotFound);
      await assert.rejects(foreign.forwardCancellation(dispatch.fence.id), NotFound);

      await setGrants(peer, principal.owner, []);
      release.release();
      await assert.rejects(pending, PermissionDenied);
      await assert.rejects(adapter.getDispatch(context, job.id), PermissionDenied);
      await assert.rejects(adapter.observe(context, job.id), PermissionDenied);
      assert.equal((await reconciliation.forwardCancellation(dispatch.fence.id)).acknowledged, true);
      await setGrants(peer, principal.owner, grants);
      assert.equal((await adapter.getDispatch(context, job.id)).upstreamId, lateUpstreamId);
      await outstanding(job.id, 'cancelling');
    } finally {
      release.release();
      submitInterception = undefined;
      await pending.catch(() => {});
      await setGrants(peer, principal.owner, grants);
      await peer.close();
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
    assert.deepEqual(await adapter.observe(context, receipt.jobId), { status: 'unknown' });
    await outstanding(receipt.jobId, 'running');
    assert.equal((await store.cancel(context, receipt.jobId)).state, 'cancelling');
    assert.equal((await reconciliation.forwardCancellation(receipt.attemptId)).acknowledged, true);
    assert.deepEqual(await adapter.observe(context, receipt.jobId), { status: 'unknown' });
    assert.deepEqual(await native('status', receipt.executorJobId), { status: 'unknown', present: false, reachable: true });
    await outstanding(receipt.jobId, 'cancelling');
    assert.equal(submissions, 7);
  });
});
