import assert from 'node:assert/strict';
import { randomBytes, randomUUID } from 'node:crypto';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { Conflict, InvalidInput, NotFound, PermissionDenied, digest, type Principal } from '../packages/core/identity.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { PublishedOntology } from '../packages/runtime/metadata.js';
import type { QueryAttemptControl } from '../packages/runtime/query-execution/contracts.js';
import { parquetQueryResultCodec, type QueryResultCodec, type ResultRow } from '../packages/runtime/query-execution/result-codec.js';
import { resultLimits, type PartitionSource } from '../packages/runtime/query-execution/result-files.js';
import { QueryResultService, type QueryResultOutput } from '../packages/runtime/query-execution/result-service.js';
import { initializeQueryExecution, QueryExecutionStore } from '../packages/runtime/query-execution/store.js';

const schema = { fields: ['id'] };
const testCodec: QueryResultCodec = {
  id: 'fixture-json-v1',
  async decode(bytes) {
    const rows = JSON.parse(bytes.toString('utf8')) as ResultRow[];
    if (!Array.isArray(rows)) throw new InvalidInput('Expected fixture rows');
    return { schema, rows };
  },
};
const expiresIn = (ms = 60_000) => new Date(Date.now() + ms).toISOString();
function gate() {
  let resolve!: () => void;
  const promise = new Promise<void>(ready => { resolve = ready; });
  return { promise, resolve };
}
const partition = (...ids: number[]) => Buffer.from(JSON.stringify(ids.map(id => ({ id }))));
const output = (sources: PartitionSource[], overrides: Partial<QueryResultOutput> = {}): QueryResultOutput => ({
  schema, expiresAt: expiresIn(), partitionCount: sources.length,
  partitions: (async function* () {
    for (const [ordinal, source] of sources.entries()) yield { ordinal, source };
  })(),
  ...overrides,
});

test('verified local query results on PostgreSQL', { timeout: 60_000 }, async t => {
  const connection = process.env.EIGOS_TEST_DATABASE_URL;
  assert.ok(connection, 'Use the repository PostgreSQL test runner');
  const endpoint = new URL(connection);
  assert.equal(endpoint.hostname, '127.0.0.1');
  assert.equal(endpoint.password, 'synthetic-only');
  const db = new Database(connection, 'eigos_queryresults_' + randomUUID().replaceAll('-', ''));
  const root = await mkdtemp(join(tmpdir(), 'query-results-'));
  t.after(async () => {
    try { await db.query(`DROP SCHEMA ${db.schema} CASCADE`); }
    finally {
      await db.close();
      await rm(root, { recursive: true, force: true });
    }
  });
  await initializeDatabase(db);
  await initializeQueryExecution(db);

  const installation = { tenantId: randomUUID(), installationId: 'installation-1' };
  let control!: QueryAttemptControl;
  const store = new QueryExecutionStore(db, installation, capability => { control = capability; });
  const key = randomBytes(32);
  const service = new QueryResultService(db, installation, root, key, testCodec);
  const model = new PublishedOntology({
    id: 'QueryResults', version: '1', interfaceTypes: [], linkTypes: [], functionTypes: [], actionTypes: [], dataSources: [],
    objectTypes: [{
      apiName: 'Order', displayName: 'Order', description: 'Fixture order', primaryKey: 'id', titleProperty: 'id',
      properties: { id: { description: 'Order ID', required: true, schema: { type: 'string' } } }, interfaces: {},
    }],
  }, digest('QueryResults'), 'projection-1', 'fixture-runtime', { functions: {}, sources: {} });
  const principal: Principal = { owner: 'user:result-owner', scopes: ['ontology:read'], clientId: 'reader-1' };
  const contextFor = async (actor = principal) => ({ access: await Access.load(db, actor, undefined, [model.document.id]), model });
  await setGrants(db, principal.owner, businessGrants(model));
  let context = await contextFor();
  const claim = async (jobs = store) => {
    const job = await jobs.accept(context, {
      idempotencyKey: randomUUID(), logicalOperationId: randomUUID(), queryDigest: digest('select id from Order'), resultKind: 'table',
      input: {
        version: 1, release: model.release, schemaDigest: model.digest, projection: model.projection,
        commitVector: [{ source: 'orders', commit: 'pinned-orders' }],
        manifest: { ref: 'frozen-snapshot', sha256: digest('frozen-snapshot') },
        actualTime: new Date().toISOString(), scenario: null, policyDigest: context.access.visibilityDigest,
        dependencies: { digest: digest(['Order']), objectTypes: ['Order'], linkTypes: [] },
      },
      expiresAt: expiresIn(),
      budget: null,
    });
    const attempt = await jobs.claimAttempt(context, job.id, 30_000, null);
    return { job, fence: { id: attempt.id, generation: attempt.generation } };
  };
  const collect = async (pages: ReturnType<QueryResultService['readPages']>) => {
    const rows = [];
    for await (const page of pages) rows.push(...page.rows);
    return rows;
  };
  const batchDirectory = async (ref: string) => {
    const base = join(root, 'query-results-v1');
    for (const namespace of await readdir(base)) {
      const path = join(base, namespace);
      if ((await readdir(path)).includes(ref.split('/')[0]!)) return join(path, ref.split('/')[0]!);
    }
    throw new Error('Expected fixture batch');
  };
  const reap = async (reader: QueryResultService) => {
    let removed = 0;
    for await (const count of reader.reapExpired()) removed += count;
    return removed;
  };

  await t.test('a capped client cannot read a saved query result from an uncapped client of the same owner', async () => {
    const { job, fence } = await claim();
    const result = await service.publish(context, job.id, fence, output([partition(1, 2)]));
    await db.query(`INSERT INTO ${db.schema}.client_clearances VALUES ($1,$2)`,
      ['limited', { sensitivity: 'INTERNAL', compartments: [] }]);
    const capped = await contextFor({ ...principal, clientId: 'limited' });
    assert.equal((await service.readPage(context, job.id, result)).rows.length, 2);
    await assert.rejects(store.getResult(capped, job.id, result), PermissionDenied);
    await assert.rejects(service.readPage(capped, job.id, result), PermissionDenied);
  });

  await t.test('frozen partition and row order, exact measurement and traversal across multiple pages', async () => {
    const { job, fence } = await claim();
    const sources = [partition(9, 1, 7, 3, 2), partition(), partition(6, 5, 4)];
    const result = await service.publish(context, job.id, fence, output(sources));
    const manifest = await store.getResult(context, job.id, result);
    const verifiedBytes = sources.reduce((sum, source) => sum + source.length, 0);
    assert.equal(manifest.bytes, verifiedBytes);
    assert.equal(manifest.rows, 8);
    assert.deepEqual(manifest.partitions.map(p => p.rows), [5, 0, 3]);
    const usage = (await store.getAttempt(context, job.id, fence.generation)).usage!;
    assert.equal(usage.resultRows, 8);
    assert.equal(usage.resultBytes, verifiedBytes);
    assert.equal(usage.scannedBytes, null);
    const pages = [];
    for await (const page of service.readPages(context, job.id, result, { limit: 2 })) {
      assert.equal(page.rowsJsonBytes, Buffer.byteLength(JSON.stringify(page.rows)));
      pages.push(page.rows.map(row => row.id));
    }
    assert.deepEqual(pages, [[9, 1], [7, 3], [2], [6, 5], [4]]);
    const short = await service.readPage(context, job.id, result, { byteLimit: 10, limit: 100 });
    assert.deepEqual(short.rows, [{ id: 9 }]);
    assert.ok(short.nextCursor);
    await assert.rejects(service.readPage(context, job.id, result, { byteLimit: 9 }), InvalidInput);
    await assert.rejects(service.readPage(context, job.id, result, { limit: resultLimits.pageRows + 1, cursor: short.nextCursor }));
    await assert.rejects(service.readPage(context, job.id, result, { byteLimit: resultLimits.pageBytes + 1, cursor: short.nextCursor }));
    const empty = await claim();
    const emptyResult = await service.publish(context, empty.job.id, empty.fence, output([]));
    assert.deepEqual(await service.readPage(context, empty.job.id, emptyResult), { rows: [], rowsJsonBytes: 2, nextCursor: null });
  });

  await t.test('current grants, installation, tenant, actor, scope and signed reader/result cursor', async () => {
    const left = await claim();
    const right = await claim();
    const result = await service.publish(context, left.job.id, left.fence, output([partition(1, 2)]));
    const other = await service.publish(context, right.job.id, right.fence, output([partition(3, 4)]));
    const { nextCursor } = await service.readPage(context, left.job.id, result, { limit: 1 });
    assert.ok(nextCursor);
    const replacement = nextCursor.endsWith('a') ? 'b' : 'a';
    await assert.rejects(service.readPage(context, left.job.id, result, { cursor: nextCursor.slice(0, -1) + replacement }), InvalidInput);
    await assert.rejects(service.readPage(context, left.job.id, other), NotFound);
    await assert.rejects(service.readPage(context, right.job.id, other, { cursor: nextCursor }), InvalidInput);
    const otherClient = await contextFor({ ...principal, clientId: 'reader-2' });
    await assert.rejects(service.readPage(otherClient, left.job.id, result, { cursor: nextCursor }), InvalidInput);
    const stranger = { ...principal, owner: 'user:stranger' };
    await setGrants(db, stranger.owner, businessGrants(model));
    await assert.rejects(service.readPage(await contextFor(stranger), left.job.id, result), NotFound);
    await assert.rejects(service.readPage(await contextFor({ ...principal, scopes: [] }), left.job.id, result), PermissionDenied);
    for (const different of [{ ...installation, tenantId: randomUUID() }, { ...installation, installationId: 'other' }]) {
      const isolated = new QueryResultService(db, different, root, key, testCodec);
      await assert.rejects(isolated.readPage(context, left.job.id, result, { cursor: nextCursor }), NotFound);
    }

    const decoding = gate();
    const resume = gate();
    const delayed = new QueryResultService(db, installation, root, key, {
      ...testCodec, async decode(bytes) {
        decoding.resolve();
        await resume.promise;
        return testCodec.decode(bytes);
      },
    });
    const pending = delayed.readPage(await contextFor(), left.job.id, result, { cursor: nextCursor });
    await decoding.promise;
    try {
      await setGrants(db, principal.owner, []);
      await assert.rejects(service.readPage(context, left.job.id, result, { cursor: nextCursor }), PermissionDenied);
      resume.resolve();
      await assert.rejects(pending, PermissionDenied);
    } finally {
      resume.resolve();
      await setGrants(db, principal.owner, businessGrants(model));
      context = await contextFor();
    }
  });

  await t.test('missing, duplicate, oversized, corrupt and schema-mismatched partitions cannot publish', async () => {
    const { job, fence } = await claim();
    await assert.rejects(service.publish(context, job.id, fence, output([partition(1)], { partitionCount: 2 })), /Missing/);
    const duplicate = (async function* () {
      yield { ordinal: 0, source: partition(1) };
      yield { ordinal: 0, source: partition(2) };
    })();
    await assert.rejects(service.publish(context, job.id, fence, output([], { partitionCount: 2, partitions: duplicate })), /ordinal/);
    await assert.rejects(service.publish(context, job.id, fence, output([Buffer.alloc(resultLimits.partitionBytes + 1)])), /byte limit/);
    await assert.rejects(service.publish(context, job.id, fence, output([partition(1), Buffer.from('partial[')])), SyntaxError);
    await assert.rejects(service.publish(context, job.id, fence, output([partition(1)], { schema: { fields: ['wrong'] } })), /schema/);
    const stillRunning = await store.getJob(context, job.id);
    assert.equal(stillRunning.state, 'running');
    assert.equal(stillRunning.resultId, null);
    const result = await service.publish(context, job.id, fence, output([partition(1, 2), partition(3)]));
    const manifest = await store.getResult(context, job.id, result);
    const directory = await batchDirectory(manifest.schema.ref);
    const first = await service.readPage(context, job.id, result);
    assert.deepEqual(first.rows, [{ id: 1 }, { id: 2 }]);
    assert.ok(first.nextCursor);
    await writeFile(join(directory, 'p1'), partition(9)); // same length and row count, different bytes
    await assert.rejects(service.readPage(context, job.id, result, { cursor: first.nextCursor }), /checksum mismatch/);
    await rm(join(directory, 'p1'));
    await assert.rejects(service.readPage(context, job.id, result, { cursor: first.nextCursor }), Conflict);
  });

  await t.test('cancellation during verification and a superseded generation cannot expose staged files', async () => {
    const { job, fence } = await claim();
    const decoding = gate();
    const resume = gate();
    const delayed = new QueryResultService(db, installation, root, key, {
      ...testCodec, async decode(bytes) {
        decoding.resolve();
        await resume.promise;
        return testCodec.decode(bytes);
      },
    });
    const publishing = delayed.publish(await contextFor(), job.id, fence, output([partition(1, 2)]));
    await decoding.promise;
    try {
      assert.equal((await store.getJob(context, job.id)).resultId, null);
      await assert.rejects(service.readPage(context, job.id, randomUUID()), NotFound);
      assert.equal((await store.cancel(context, job.id)).state, 'cancelling');
    } finally { resume.resolve(); }
    await assert.rejects(publishing, Conflict);
    assert.equal((await store.getJob(context, job.id)).resultId, null);

    const retry = await claim();
    await control.settle({ jobId: retry.job.id, scope: retry.job.scope, dataOwner: principal.owner, fence: retry.fence },
      { settlementId: randomUUID(), outcome: 'failed', retry: true, usage: null });
    const next = await store.claimAttempt(context, retry.job.id, 30_000, null);
    await assert.rejects(service.publish(context, retry.job.id, retry.fence, output([partition(99)])), Conflict);
    const result = await service.publish(context, retry.job.id, { id: next.id, generation: next.generation }, output([partition(42)]));
    assert.equal((await store.cancel(context, retry.job.id)).state, 'succeeded');
    assert.deepEqual(await collect(service.readPages(context, retry.job.id, result)), [{ id: 42 }]);
  });

  await t.test('expiry fences cursors and cleanup preserves live and foreign batches during staging', async () => {
    const foreignScope = { ...installation, tenantId: randomUUID() };
    const foreignJobs = new QueryExecutionStore(db, foreignScope);
    const foreign = new QueryResultService(db, foreignScope, root, key, testCodec);
    const ownJob = await claim();
    const foreignJob = await claim(foreignJobs);
    const live = await claim();
    const { rows: [deadline] } = await db.query<{ at: Date }>("SELECT clock_timestamp() + interval '2 seconds' AS at");
    const expiring = deadline!.at.toISOString();
    const result = await service.publish(context, ownJob.job.id, ownJob.fence, output([partition(1, 2)], { expiresAt: expiring }));
    await foreign.publish(context, foreignJob.job.id, foreignJob.fence, output([partition(3)], { expiresAt: expiring }));
    const liveResult = await service.publish(context, live.job.id, live.fence, output([partition(4)]));
    const { nextCursor } = await service.readPage(context, ownJob.job.id, result, { limit: 1 });
    assert.ok(nextCursor);
    assert.equal(await reap(service), 0);
    const staged = await claim();
    const streaming = gate();
    const resume = gate();
    const source = (async function* () {
      yield Buffer.from('[');
      streaming.resolve();
      await resume.promise;
      yield Buffer.from('{"id":5}]');
    })();
    const pending = service.publish(await contextFor(), staged.job.id, staged.fence, output([source], { expiresAt: expiring }));
    const rejected = assert.rejects(pending, Conflict);
    await streaming.promise;
    try {
      const { rows: [remaining] } = await db.query<{ ms: number }>(
        'SELECT GREATEST(0, ceil(extract(epoch FROM ($1::timestamptz - clock_timestamp())) * 1000))::int AS ms', [expiring]);
      await delay(remaining!.ms + 50);
      assert.equal(await reap(service), 2);
      assert.equal(await reap(service), 0);
      assert.equal(await reap(foreign), 1);
      await assert.rejects(service.readPage(context, ownJob.job.id, result, { cursor: nextCursor }), NotFound);
      assert.deepEqual(await collect(service.readPages(context, live.job.id, liveResult)), [{ id: 4 }]);
    } finally { resume.resolve(); }
    await rejected;
    assert.equal((await store.getJob(context, staged.job.id)).resultId, null);
  });

  await t.test('native Parquet path decodes and pages existing Zstd row groups', async () => {
    const bytes = await readFile(new URL('./fixtures/customers.parquet', import.meta.url));
    const decoded = await parquetQueryResultCodec.decode(bytes);
    const native = new QueryResultService(db, installation, root, key);
    const { job, fence } = await claim();
    const result = await native.publish(context, job.id, fence, output([bytes], { schema: decoded.schema }));
    assert.equal((await store.getResult(context, job.id, result)).bytes, 3735);
    assert.equal((await store.getResult(context, job.id, result)).rows, 3);
    const restarted = new QueryResultService(db, installation, root, key);
    const rows = await collect(restarted.readPages(await contextFor(), job.id, result, { limit: 1 }));
    assert.deepEqual(rows.map(row => row.id), ['A', 'B', 'C']);
    assert.equal(rows[0]!.revenue, '123456789012345678.90');
    assert.equal(rows[1]!.seq, '9007199254740993');
    assert.equal(rows[2]!.recorded, '1970-01-01T00:00:00.123456789Z');
  });
});
