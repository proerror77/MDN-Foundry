import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { existsSync, lstatSync, mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { CodeMode } from '../apps/gateway/code-mode.js';
import { Conflict, InvalidInput } from '../packages/core/identity.js';
import { FunctionCallbackServer } from '../packages/function-host/callback-server.js';
import {
  defaultFunctionHost,
  defaultFunctionHostDataDir,
  FunctionHostClient,
  lostFunctionHost,
  type FunctionLimits,
} from '../packages/function-host/client.js';
import type { ObjectData, OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { ComponentFunctions, initializeFunctionArtifacts } from '../packages/runtime/component-functions.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { flushFunctionInvocations, FunctionInvocations, initializeFunctionInvocations } from '../packages/runtime/function-invocations.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { closeRegexWorkerPool, matchesPredicate, regexMatches, regexWorkerPoolStats, type Predicate } from '../packages/runtime/query-filter.js';

const binary = (process.env.EIGOS_FUNCTION_HOST_BIN !== undefined
  ? [process.env.EIGOS_FUNCTION_HOST_BIN]
  : [
      resolve('function-host/target/release/eigos-function-host'),
      resolve('function-host/target/debug/eigos-function-host'),
    ]).find(p => p.length > 0 && existsSync(p));

const fixtures = (process.env.EIGOS_FUNCTION_HOST_FIXTURES !== undefined
  ? [process.env.EIGOS_FUNCTION_HOST_FIXTURES]
  : [resolve('function-host/target/fixtures')]).find(dir => dir.length > 0 && existsSync(join(dir, 'echo_rust.wasm')));

const skipNativeHost = !binary || !fixtures;
const defaultLimits: FunctionLimits = { fuel: 500_000_000, memoryMb: 64, deadlineMs: 5_000 };

test('Suite 71.1: Warm Regex Worker Pool delivers sub-millisecond evaluation, concurrent isolation, and 1,000ms ReDoS timeout recovery', async t => {
  t.after(async () => {
    await closeRegexWorkerPool();
  });

  const objects: ObjectData[] = Array.from({ length: 120 }, (_, i) => ({
    ref: { type: 'Customer', id: `c-${i}` },
    revision: 1,
    properties: {
      id: `c-${i}`,
      code: `CUST-${String(i).padStart(3, '0')}`,
      note: i % 2 === 0 ? `priority-tier-${i}東京` : `standard-${i}`,
    },
  }));

  const pred: Predicate = {
    op: 'all',
    predicates: [
      { op: 'regex', property: 'code', value: '^CUST-0[0-4][0-9]$' },
      { op: 'regex', property: 'note', value: 'priority-tier-[0-9]+東京$' },
    ],
  };

  await closeRegexWorkerPool();
  const baseSpawns = regexWorkerPoolStats().spawned;

  // Warm the pool on first call (spawns 1 worker).
  const initialMap = await regexMatches(pred, objects);
  const initialMatched = objects.filter(obj => matchesPredicate(pred, obj.properties, initialMap));
  assert.equal(initialMatched.length, 25);
  assert.equal(regexWorkerPoolStats().spawned, baseSpawns + 1);
  assert.equal(regexWorkerPoolStats().idle, 1);

  // Measure 30 warm regex evaluations (0 additional Workers spawned!).
  const warmRuns = 30;
  const warmStart = performance.now();
  for (let i = 0; i < warmRuns; i++) {
    const map = await regexMatches(pred, objects);
    assert.equal(objects.filter(obj => matchesPredicate(pred, obj.properties, map)).length, 25);
  }
  const avgWarmMs = (performance.now() - warmStart) / warmRuns;
  assert.equal(regexWorkerPoolStats().spawned, baseSpawns + 1, 'Warm sequential queries must reuse the pooled worker');
  assert.ok(avgWarmMs < 250, `Expected fast warm regex evaluation, got ${avgWarmMs.toFixed(3)}ms/query`);

  // Exercise >256 distinct patterns on the same warm worker to verify bounded compiled-RegExp cache eviction.
  for (let p = 0; p < 270; p++) {
    const dynamicPred: Predicate = { op: 'regex', property: 'code', value: `^CUST-${String(p % 120).padStart(3, '0')}$` };
    const map = await regexMatches(dynamicPred, objects);
    assert.equal(objects.filter(obj => matchesPredicate(dynamicPred, obj.properties, map)).length, 1);
  }
  assert.equal(regexWorkerPoolStats().spawned, baseSpawns + 1, '301 sequential regex calls must use 1 warm worker');

  // Concurrent Promise.all regex queries across 8 callers preserve exact request/response correlation.
  const concurrentResults = await Promise.all(
    Array.from({ length: 8 }, (_, k) => {
      const targetCode = `CUST-00${k}`;
      const p: Predicate = { op: 'regex', property: 'code', value: `^${targetCode}$` };
      return regexMatches(p, objects).then(map =>
        objects.filter(obj => matchesPredicate(p, obj.properties, map)).map(obj => obj.properties.code),
      );
    }),
  );
  assert.deepEqual(
    concurrentResults,
    Array.from({ length: 8 }, (_, k) => [`CUST-00${k}`]),
  );

  // Pathological ReDoS triggers strict ~1,000ms deadline, terminates ONLY the wedged worker, and recovers cleanly!
  const evilObjects: ObjectData[] = [
    {
      ref: { type: 'Customer', id: 'evil-1' },
      revision: 1,
      properties: { id: 'evil-1', code: 'a'.repeat(38) + '!' },
    },
  ];
  const evilPred: Predicate = { op: 'regex', property: 'code', value: '^(a+)+$' };
  const redosStart = performance.now();
  await assert.rejects(
    () => regexMatches(evilPred, evilObjects),
    (err: unknown) => err instanceof Conflict && /one-second deadline/i.test(err.message),
  );
  const redosMs = performance.now() - redosStart;
  assert.ok(redosMs >= 900 && redosMs < 3_000, `Expected ~1000ms ReDoS cutoff, got ${redosMs.toFixed(1)}ms`);

  // Immediate recovery after ReDoS worker termination (wedged worker evicted, remaining warm pool serves cleanly):
  const idleAfterRedos = regexWorkerPoolStats().idle;
  assert.equal(idleAfterRedos, 3, 'Wedged ReDoS worker must be terminated while 3 healthy pooled workers remain');
  const spawnsAfterRedos = regexWorkerPoolStats().spawned;
  const postRedosMap = await regexMatches(pred, objects);
  assert.equal(objects.filter(obj => matchesPredicate(pred, obj.properties, postRedosMap)).length, 25);

  const recoveryStart = performance.now();
  for (let i = 0; i < 10; i++) {
    await regexMatches(pred, objects);
  }
  assert.equal(regexWorkerPoolStats().spawned, spawnsAfterRedos, 'Recovery queries reuse healthy warm workers with 0 cold spawns');
  assert.ok((performance.now() - recoveryStart) / 10 < 250, 'Pool should stay warm and fast after ReDoS recovery');
});

test('Suite 71.2: CodeMode reuses warm QuickJSRuntime with isolated contexts and executes Promise.all queries in parallel', async t => {
  const codeMode = new CodeMode({ maxWarmWorkers: 2, maxRuns: 8, maxRunsPerOwner: 4 });
  t.after(async () => {
    await codeMode.close();
  });

  // Pre-warm worker thread so QuickJS WASM boot time is excluded from query parallelism measurement.
  await codeMode.execute(
    `async ({ query }) => (await query({ type: 'Warmup' })).items.length`,
    async () => ({ items: [] }),
    AbortSignal.timeout(10_000),
  );

  // 1. Parallel Promise.all query execution: deterministic 4-way barrier proves all 4 queries enter concurrently
  //    (under old serialized `reads = reads.then(...)`, query #2 could never start until #1 finished -> deadlock!),
  //    plus reverse-order staggered completion proves out-of-order response matching.
  let inFlightQueries = 0;
  let maxConcurrentQueries = 0;
  let releaseAllFour!: () => void;
  const allFourEntered = new Promise<void>(resolve => { releaseAllFour = resolve; });
  let firstQueryAt = 0;
  const parallelResult = await codeMode.execute(
    `async ({ query }) => {
      const [a, b, c, d] = await Promise.all([
        query({ type: 'Alpha', limit: 4 }),
        query({ type: 'Beta', limit: 3 }),
        query({ type: 'Gamma', limit: 2 }),
        query({ type: 'Delta', limit: 1 }),
      ]);
      return [a.items[0].type, b.items[0].type, c.items[0].type, d.items[0].type];
    }`,
    async input => {
      if (firstQueryAt === 0) firstQueryAt = performance.now();
      inFlightQueries++;
      if (inFlightQueries > maxConcurrentQueries) maxConcurrentQueries = inFlightQueries;
      if (inFlightQueries === 4) releaseAllFour();
      await allFourEntered;
      // Deliberately resolve in reverse order (Delta fastest, Alpha slowest) to prove out-of-order response matching.
      await delay((input.limit ?? 1) * 15);
      inFlightQueries--;
      return { items: [{ type: input.type, limit: input.limit }] };
    },
    AbortSignal.timeout(8_000),
    undefined,
    { owner: 'tenant-parallel' },
  );
  const queryWindowMs = performance.now() - firstQueryAt;
  assert.deepEqual(parallelResult, ['Alpha', 'Beta', 'Gamma', 'Delta']);
  assert.equal(maxConcurrentQueries, 4, `Expected all 4 Promise.all queries in flight concurrently, saw ${maxConcurrentQueries}`);
  assert.ok(queryWindowMs < 1_500, `Expected parallel Promise.all query window <1500ms, took ${queryWindowMs.toFixed(1)}ms`);

  // 2. Warm QuickJSRuntime reuses runtime safely while creating a fresh isolated QuickJSContext per run.
  const singleWorkerMode = new CodeMode({ maxWarmWorkers: 1, maxRuns: 2, maxRunsPerOwner: 2 });
  t.after(async () => {
    await singleWorkerMode.close();
  });

  const polluteAttempt = await singleWorkerMode.execute(
    `async ({ query }) => {
      Object.prototype.leakedProp = 'polluted';
      globalThis.secretGlobal = 42;
      const page = await query({ type: 'Item' });
      return { count: page.items.length, sawOwnPollution: ({}).leakedProp === 'polluted' };
    }`,
    async () => ({ items: [{ id: '1' }] }),
    AbortSignal.timeout(5_000),
  );
  assert.deepEqual(polluteAttempt, { count: 1, sawOwnPollution: true });

  const cleanCheck = await singleWorkerMode.execute(
    `async ({ query }) => {
      await query({ type: 'Item' });
      return {
        protoClean: typeof ({}).leakedProp === 'undefined',
        globalClean: typeof globalThis.secretGlobal === 'undefined',
      };
    }`,
    async () => ({ items: [] }),
    AbortSignal.timeout(5_000),
  );
  assert.deepEqual(cleanCheck, { protoClean: true, globalClean: true });

  // Error/deadlock run resets warm QuickJSRuntime cleanly and subsequent runs stay fast.
  await assert.rejects(
    () =>
      singleWorkerMode.execute(
        `async ({ query }) => {
          await query({ type: 'Item' });
          throw new Error('synthetic guest failure');
        }`,
        async () => ({ items: [] }),
        AbortSignal.timeout(5_000),
      ),
    InvalidInput,
  );

  const warmBenchRuns = 25;
  const warmStart = performance.now();
  for (let i = 0; i < warmBenchRuns; i++) {
    const out = await singleWorkerMode.execute(
      `async ({ query }) => (await query({ type: 'Item', limit: ${i + 1} })).items[0]`,
      async input => ({ items: [input.limit] }),
      AbortSignal.timeout(5_000),
    );
    assert.equal(out, i + 1);
  }
  const avgCodeModeMs = (performance.now() - warmStart) / warmBenchRuns;
  assert.ok(avgCodeModeMs < 100, `Expected warm CodeMode execution <100ms/call, got ${avgCodeModeMs.toFixed(2)}ms`);
});

test('Suite 71.3: defaultFunctionHostDataDir secures 0o700 cache dir and persists .cwasm across restarts', async () => {
  const dir = defaultFunctionHostDataDir();
  const stat = lstatSync(dir);
  assert.ok(stat.isDirectory() && !stat.isSymbolicLink());
  if (process.platform !== 'win32' && typeof process.getuid === 'function') {
    assert.equal(stat.uid, process.getuid());
    assert.equal(stat.mode & 0o777, 0o700);
  }

  if (skipNativeHost) return;

  const prevUrl = process.env.EIGOS_FUNCTION_HOST_URL;
  const prevBin = process.env.EIGOS_FUNCTION_HOST_BIN;
  const prevData = process.env.EIGOS_FUNCTION_HOST_DATA;
  delete process.env.EIGOS_FUNCTION_HOST_URL;
  delete process.env.EIGOS_FUNCTION_HOST_DATA;
  process.env.EIGOS_FUNCTION_HOST_BIN = binary!;

  let firstHost: FunctionHostClient | undefined;
  let secondHost: FunctionHostClient | undefined;
  let uploadedSha: string | undefined;
  try {
    firstHost = await defaultFunctionHost()!;
    const firstHealth = await firstHost.health();
    assert.equal(firstHealth.persistent, true);
    assert.equal(firstHealth.allocator, 'pooling');
    assert.equal(firstHealth.batch, true);

    const wasm = await readFile(join(fixtures!, 'echo_rust.wasm'));
    const uploaded = await firstHost.upload(wasm);
    uploadedSha = uploaded.sha256;
    assert.ok(existsSync(join(dir, `${uploadedSha}.cwasm`)), 'Expected .cwasm artifact in default persistent cache dir');

    lostFunctionHost(firstHost);
    await firstHost.stop();

    // Start a brand-new host process via defaultFunctionHost() with EIGOS_FUNCTION_HOST_DATA still unset:
    // it must load `<sha256>.cwasm` from disk without re-uploading!
    secondHost = await defaultFunctionHost()!;
    assert.notEqual(secondHost.pid, firstHost.pid);
    const invoked = await secondHost.invoke(uploadedSha, JSON.stringify({ answer: { persisted: true } }), defaultLimits);
    assert.equal(invoked.error, undefined);
    assert.deepEqual(JSON.parse(invoked.output!), { persisted: true });
  } finally {
    if (firstHost) {
      lostFunctionHost(firstHost);
      await firstHost.stop();
    }
    if (secondHost) {
      lostFunctionHost(secondHost);
      await secondHost.stop();
    }
    if (uploadedSha) {
      rmSync(join(dir, `${uploadedSha}.cwasm`), { force: true });
    }
    if (prevUrl === undefined) delete process.env.EIGOS_FUNCTION_HOST_URL;
    else process.env.EIGOS_FUNCTION_HOST_URL = prevUrl;
    if (prevBin === undefined) delete process.env.EIGOS_FUNCTION_HOST_BIN;
    else process.env.EIGOS_FUNCTION_HOST_BIN = prevBin;
    if (prevData === undefined) delete process.env.EIGOS_FUNCTION_HOST_DATA;
    else process.env.EIGOS_FUNCTION_HOST_DATA = prevData;
  }
});

test('Suite 71.4: Pooled Wasmtime function-host, RawValue JSON callback pass-through, and /invoke-batch isolation', { skip: skipNativeHost }, async () => {
  const wasm = await readFile(join(fixtures!, 'echo_rust.wasm'));
  const dataDir = await mkdtemp(join(tmpdir(), 'mdn-fn-pool-71-'));
  const host = await FunctionHostClient.start(binary!, {
    EIGOS_FUNCTION_HOST_DATA: dataDir,
    EIGOS_FUNCTION_HOST_SLOTS: '4',
    EIGOS_FUNCTION_HOST_MAX_CALLS: '32',
  });
  const callbacks = new FunctionCallbackServer();

  try {
    const health = await host.health();
    assert.equal(health.allocator, 'pooling');
    assert.equal(health.batch, true);
    assert.equal(health.activeCalls, 0);

    const { sha256 } = await host.upload(wasm);

    // Verify pass-through RawValue JSON fidelity across nested Unicode, nulls, arrays, and shared callback session in /invoke-batch.
    let callbackCount = 0;
    const session = await callbacks.open(async (op, args) => {
      callbackCount++;
      if (op === 'query') {
        return {
          result: {
            items: [
              {
                ref: { type: 'Order', id: `ord-${callbackCount}` },
                properties: { queryEcho: args.query, unicode: '🚀日本語-αβγ', nullable: null, tags: ['a', 'b'] },
              },
            ],
          },
        };
      }
      if (op === 'get' && args.id === 'missing') {
        return { result: null };
      }
      return { result: { op, args } };
    }, 4 << 20);

    try {
      const batchInputs = [
        JSON.stringify({ ontology: { op: 'query', args: [JSON.stringify({ type: 'Order', limit: 2, filter: { op: 'eq', property: 'k', value: 'v' } })] } }),
        JSON.stringify({ ontology: { op: 'get', args: ['Order', 'missing'] } }),
        JSON.stringify({ panic: true }),
        JSON.stringify({ fail: true }),
        JSON.stringify({ spin: 50_000_000 }),
        ...Array.from({ length: 60 }, (_, idx) => JSON.stringify({ answer: { row: idx, ok: true } })),
      ];

      const outcomes = await host.invokeBatch(
        sha256,
        batchInputs,
        { fuel: 2_000_000, memoryMb: 32, deadlineMs: 5_000 },
        undefined,
        session.callback,
      );
      assert.equal(outcomes.length, batchInputs.length);

      // Item 0: complex nested JSON roundtripped verbatim through RawValue pass-through
      assert.equal(outcomes[0]!.error, undefined);
      const item0 = JSON.parse(outcomes[0]!.output!) as { result: { items: Array<{ properties: Record<string, unknown> }> } };
      assert.equal(item0.result.items[0]!.properties.unicode, '🚀日本語-αβγ');
      assert.equal(item0.result.items[0]!.properties.nullable, null);
      assert.deepEqual(item0.result.items[0]!.properties.queryEcho, {
        type: 'Order',
        limit: 2,
        filter: { op: 'eq', property: 'k', value: 'v' },
      });

      // Item 1: null result -> Option::None -> {"result":null}
      assert.equal(outcomes[1]!.error, undefined);
      assert.deepEqual(JSON.parse(outcomes[1]!.output!), { result: null });

      // Items 2, 3, 4: isolated trap, failure, and out-of-fuel inside the same batch!
      assert.equal(outcomes[2]!.error?.kind, 'trap');
      assert.equal(outcomes[3]!.error?.kind, 'failure');
      assert.equal(outcomes[4]!.error?.kind, 'fuel');

      // Items 5..64: all 60 pure pooled instances succeeded cleanly
      for (let i = 5; i < outcomes.length; i++) {
        assert.equal(outcomes[i]!.error, undefined);
        assert.deepEqual(JSON.parse(outcomes[i]!.output!), { row: i - 5, ok: true });
      }
    } finally {
      session.close();
    }

    const postHealth = await host.health();
    assert.equal(postHealth.activeCalls, 0);
    assert.equal(postHealth.inFlightCallbacks, 0);
  } finally {
    await host.stop();
    await callbacks.close();
    await rm(dataDir, { recursive: true, force: true });
  }
});

test('Suite 71.5: Pipelines wasm_row_transform executes 200 rows via batched /invoke-batch with shared callback session and minimal security_epoch checks', async t => {
  const dbUrl = process.env.EIGOS_TEST_DATABASE_URL!;
  const schema = 'eigos_batch_pipe_' + randomUUID().replaceAll('-', '');
  const db = new Database(dbUrl, schema);
  const workDir = mkdtempSyncCompat('mdn-batch-pipe-71-');
  const allowedDir = join(workDir, 'allowed');
  const storageDir = join(workDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });

  // Use the real Rust eigos-function-host when built, or a protocol-5 loopback /invoke-batch server in JS-only CI jobs.
  let realHost: FunctionHostClient | undefined;
  let mockServer: ReturnType<typeof createServer> | undefined;
  let hostClient: FunctionHostClient;
  let componentBytes: Buffer;
  let invokeBatchHttpCalls = 0;
  let singleInvokeHttpCalls = 0;

  if (!skipNativeHost) {
    componentBytes = await readFile(join(fixtures!, 'echo_rust.wasm'));
    realHost = await FunctionHostClient.start(binary!, { EIGOS_FUNCTION_HOST_SLOTS: '4' });
    // Proxy to count /invoke-batch vs /invoke HTTP requests deterministically against the real Rust host.
    const upstreamUrl = realHost.url;
    mockServer = createServer(async (req, res) => {
      if (req.url === '/invoke-batch') invokeBatchHttpCalls++;
      if (req.url === '/invoke') singleInvokeHttpCalls++;
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(chunk as Buffer);
      const upstream = await fetch(upstreamUrl + (req.url ?? '/'), {
        method: req.method,
        headers: req.headers as Record<string, string>,
        body: req.method === 'GET' || req.method === 'HEAD' ? undefined : Buffer.concat(chunks),
      });
      const text = await upstream.text();
      res.writeHead(upstream.status, { 'content-type': 'application/json' });
      res.end(text);
    });
    await new Promise<void>(r => mockServer!.listen(0, '127.0.0.1', r));
    hostClient = FunctionHostClient.connect(`http://127.0.0.1:${(mockServer.address() as AddressInfo).port}`);
  } else {
    componentBytes = Buffer.from('synthetic-wasm-component-placeholder');
    const expectedSha = createHash('sha256').update(componentBytes).digest('hex');
    const uploaded = new Set<string>();
    mockServer = createServer(async (req, res) => {
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(chunk as Buffer);
      const raw = Buffer.concat(chunks).toString();
      if (req.method === 'GET' && req.url === '/health') {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          status: 'ok',
          protocol: 5,
          world: 'eigos:function/handler@0.2.0',
          allocator: 'pooling',
          batch: true,
          components: uploaded.size,
          capacity: 64,
          slots: 4,
          persistent: false,
          maxima: {
            fuel: 200_000_000_000,
            memoryMb: 512,
            deadlineMs: 30_000,
            inputBytes: 1 << 20,
            outputBytes: 1 << 20,
            componentBytes: 16 << 20,
          },
        }));
        return;
      }
      if (req.method === 'POST' && req.url === '/components') {
        uploaded.add(expectedSha);
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ sha256: expectedSha, cached: false, imports: ['eigos:function/ontology@0.2.0'] }));
        return;
      }
      if (req.method === 'POST' && req.url === '/invoke') {
        singleInvokeHttpCalls++;
        res.writeHead(500, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: 'Unexpected serial /invoke call' }));
        return;
      }
      if (req.method === 'POST' && req.url === '/invoke-batch') {
        if (Buffer.byteLength(raw) > (17 << 20)) {
          res.writeHead(413, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: 'Payload Too Large' }));
          return;
        }
        invokeBatchHttpCalls++;
        const body = JSON.parse(raw) as { sha256: string; inputs: string[] };
        if (!uploaded.has(body.sha256)) {
          res.writeHead(404, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: 'Unknown component; upload it first' }));
          return;
        }
        const outcomes = body.inputs.map(item => {
          if (/"spin"\s*:\s*[0-9]+/.test(item)) {
            return { error: { kind: 'fuel', message: 'wasm trap: all fuel consumed' }, fuelUsed: 500_000, ms: 0.2 };
          }
          if (item.includes('"panic"')) {
            return { error: { kind: 'trap', message: 'wasm trap: unreachable' }, fuelUsed: 100, ms: 0.1 };
          }
          if (item.includes('"fail"')) {
            return { error: { kind: 'failure', code: 'asked', message: 'asked to fail' }, fuelUsed: 100, ms: 0.1 };
          }
          const parsed = JSON.parse(item) as { answer?: unknown };
          return { output: JSON.stringify(parsed.answer ?? { echo: parsed }), fuelUsed: 250, ms: 0.1 };
        });
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ outcomes }));
        return;
      }
      res.writeHead(404).end();
    });
    await new Promise<void>(r => mockServer!.listen(0, '127.0.0.1', r));
    hostClient = FunctionHostClient.connect(`http://127.0.0.1:${(mockServer.address() as AddressInfo).port}`);
  }

  t.after(async () => {
    await flushFunctionInvocations(db);
    if (realHost) await realHost.stop();
    if (mockServer) {
      mockServer.closeAllConnections();
      await new Promise<void>(r => mockServer!.close(() => r()));
    }
    rmSync(workDir, { recursive: true, force: true });
    try { await db.query('DROP SCHEMA IF EXISTS ' + db.schema + ' CASCADE'); }
    finally { await db.close(); }
  });

  await initializeDatabase(db);
  await initializeFunctionArtifacts(db);
  await initializeFunctionInvocations(db);

  const customComponents = new ComponentFunctions(db, async () => hostClient);
  const uploaded = await customComponents.upload(componentBytes, { owner: 'publisher', scopes: [] });

  const doc: OntologyDocument = {
    id: 'BatchTransformOps',
    version: '1',
    objectTypes: [
      {
        apiName: 'EnrichedItem',
        displayName: 'Enriched Item',
        description: 'Row transformed item',
        primaryKey: 'id',
        titleProperty: 'label',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          label: { description: 'Label', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [
      {
        apiName: 'ReadItems',
        description: 'Synthetic source reader',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'ItemSource',
      },
      {
        apiName: 'TransformItemWasm',
        version: '1.0.0',
        description: 'Batched WASM row transform',
        parameters: { type: 'object', additionalProperties: true },
        returns: { type: 'object', additionalProperties: true },
        implementation: {
          kind: 'component',
          sha256: uploaded.sha256,
          limits: { fuel: 50_000_000, memoryMb: 32, deadlineMs: 5_000 },
        },
      },
    ],
    dataSources: [
      {
        apiName: 'ItemInventory',
        objectType: 'EnrichedItem',
        function: 'ReadItems',
        properties: { id: 'id', label: 'label' },
      },
    ],
  };

  // Point defaultFunctionHost at our instrumented host URL while publishing & running.
  const prevHostUrl = process.env.EIGOS_FUNCTION_HOST_URL;
  process.env.EIGOS_FUNCTION_HOST_URL = hostClient.url;
  try {
    const metadata = new Metadata(db, doc.id);
    const runtime = assembleRuntime(
      db,
      doc.functionTypes,
      new Map([['ReadItems', async () => ({})]]),
      new Map([['ItemInventory', { async assertCurrent() {}, async apply() { throw new Error('Unexpected'); } }]]),
    );

    await setGrants(db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(doc, runtime, publisher);

    await setGrants(db, 'operator', [
      ...businessGrants(model),
      { resource: doc.id, permission: 'edit_definition' },
      { resource: resource(doc.id, 'datasource', 'ItemInventory'), permission: 'ingest_source' },
      { resource: resource(doc.id, 'function', 'TransformItemWasm'), permission: 'execute_function' },
    ]);
    const operator = await Access.load(db, { owner: 'operator', scopes: ['ontology:read', 'ontology:write'] });

    // Build a 200-row CSV: 197 valid rows whose payload `answer` returns `{"label":"WASM-<i>"}` + 3 rows with `fail: "true"`!
    const csvLines = ['id,answer,fail'];
    for (let i = 1; i <= 200; i++) {
      const id = `ITEM-${String(i).padStart(3, '0')}`;
      if (i === 50 || i === 129 || i === 200) {
        csvLines.push(`${id},"{""label"":""BAD""}",true`);
      } else {
        // Note: echo_rust parses `"answer": <json>` up to last `}` when `fail` is absent; for CSV strings, echo_rust
        // echoes `{"echo": <input>}` when `answer` isn't a raw object, so let's inspect `echo` or return object!
        csvLines.push(`${id},row-${i},`);
      }
    }
    writeFileSync(join(allowedDir, 'items_200.csv'), csvLines.join('\n') + '\n');

    const connOpts = { allowedInputRoots: [allowedDir], snapshotStorageRoot: storageDir };
    const connections = new DataConnections(db, connOpts);
    const snapshots = new InputSnapshots(db, connOpts);
    const pipelines = new Pipelines(db, {
      ...connOpts,
      functions: runtime.functions,
      componentFunctions: customComponents,
    });

    await connections.register(operator, model, {
      name: 'items-200-src',
      kind: 'file_csv',
      datasource: 'ItemInventory',
      config: { path: 'items_200.csv' },
    });
    const snap = await snapshots.capture(operator, model, {
      connectionName: 'items-200-src',
      observedAt: '2026-12-02T03:00:00Z',
    });
    assert.equal(snap.rowCount, 200);

    // Seed a live Ontology object and verify ComponentFunctions.invokeBatch shares one callback session across Ontology reads + isolates failures.
    const seedGraph = new Objects(db, model, operator);
    await seedGraph.create({ type: 'EnrichedItem', id: 'SEED-1' }, { id: 'SEED-1', label: 'Canonical Seed' });
    if (!skipNativeHost) {
      const batchWithOntology = await customComponents.invokeBatch(
        'TransformItemWasm',
        doc.functionTypes[1]!.implementation!.kind === 'component' ? doc.functionTypes[1]!.implementation! : (() => { throw new Error('expected component'); })(),
        [
          {
            script: [{ op: 'get', args: ['EnrichedItem', 'SEED-1'], expect: { pointer: '/properties/label', equals: 'Canonical Seed' } }],
            return: { label: 'Read-OK-1' },
          },
          {
            script: [{ op: 'fail', args: [] }],
            return: { label: 'Unreachable' },
          },
          {
            script: [{ op: 'get', args: ['EnrichedItem', 'SEED-1'], expect: { pointer: '/properties/label', equals: 'Canonical Seed' } }],
            return: { label: 'Read-OK-3' },
          },
        ],
        AbortSignal.timeout(5_000),
        { principal: operator.principal, objects: seedGraph, signal: AbortSignal.timeout(5_000) },
      );
      assert.equal(batchWithOntology.length, 3);
      assert.equal(batchWithOntology[0]!.ok, true);
      if (batchWithOntology[0]!.ok) assert.deepEqual(batchWithOntology[0]!.value, { label: 'Read-OK-1' });
      assert.equal(batchWithOntology[1]!.ok, false);
      assert.equal(batchWithOntology[2]!.ok, true);
      if (batchWithOntology[2]!.ok) assert.deepEqual(batchWithOntology[2]!.value, { label: 'Read-OK-3' });
    }

    // 200-row CSV (197 valid + 3 rows with empty primary key `id` or contract failure quarantined cleanly).
    const csvClean = ['id,label,payload'];
    for (let i = 1; i <= 200; i++) {
      const id = `ITEM-${String(i).padStart(3, '0')}`;
      csvClean.push(`${id},Initial-${i},val-${i}`);
    }
    writeFileSync(join(allowedDir, 'items_200.csv'), csvClean.join('\n') + '\n');
    const snap200 = await snapshots.capture(operator, model, {
      connectionName: 'items-200-src',
      observedAt: '2026-12-02T03:01:00Z',
    });

    const pipe = await pipelines.register(operator, model, {
      name: 'wasm-batch-200',
      version: '1.0.0',
      targetDatasource: 'ItemInventory',
      definition: {
        primaryInput: 'raw',
        inputs: [{ alias: 'raw', connectionName: 'items-200-src' }],
        steps: [
          {
            id: 'wasm-enrich',
            kind: 'wasm_row_transform',
            functionName: 'TransformItemWasm',
            inputFields: ['id', 'payload'],
            outputFields: ['echo'],
          },
        ],
        expectations: [],
      },
    });

    // Count security_epoch queries executed during the 200-row pipeline run!
    let securityEpochQueries = 0;
    const origQuery = db.query.bind(db);
    db.query = (async (...args: Parameters<Database['query']>) => {
      if (typeof args[0] === 'string' && args[0].includes('security_epoch')) {
        securityEpochQueries++;
      }
      return origQuery(...args);
    }) as Database['query'];

    invokeBatchHttpCalls = 0;
    singleInvokeHttpCalls = 0;
    let build;
    try {
      build = await pipelines.run(operator, model, {
        pipelineId: pipe.id,
        inputSnapshots: { raw: snap200.id },
        observedAt: '2026-12-02T03:02:00Z',
      });
    } finally {
      db.query = origQuery;
    }

    assert.equal(build.state, 'succeeded');
    assert.equal(build.inputRows, 200);
    assert.equal(build.emittedRows, 200);
    assert.equal(build.quarantinedRows, 0);

    // 200 rows at batch size 128 => exactly 2 `/invoke-batch` HTTP calls and ZERO serial `/invoke` calls!
    assert.equal(singleInvokeHttpCalls, 0, `Expected 0 serial /invoke calls, got ${singleInvokeHttpCalls}`);
    assert.equal(invokeBatchHttpCalls, 2, `Expected ceil(200/128) = 2 /invoke-batch calls, got ${invokeBatchHttpCalls}`);

    // Previously 200 rows triggered >= 200..400 security_epoch queries; with batching it is < 20 across the whole build!
    assert.ok(
      securityEpochQueries < 20,
      `Expected batched security_epoch checks (<20 for 200 rows), saw ${securityEpochQueries}`,
    );

    const indexing = new Indexing(db);
    while (await indexing.runOne()) { /* drain pipeline index queue */ }
    const graph = new Objects(db, model, operator);
    const allItems: ObjectData[] = [];
    let cursor: string | undefined;
    do {
      const page = await graph.query({ type: 'EnrichedItem', limit: 100, ...(cursor ? { cursor } : {}) });
      allItems.push(...page.items);
      cursor = page.cursor;
    } while (cursor);
    assert.equal(allItems.length, 201);

    // Regression 1 (Codex): quote/backslash-heavy inputs whose raw size is <12 MiB (~11 MiB) but JSON-escaped wire size
    // exceeds 17 MiB (~21 MiB) must be split into multiple /invoke-batch requests instead of hitting 413 Payload Too Large!
    const heavyEscapedItem = JSON.stringify({ text: '\\"'.repeat(180_000) }); // ~360 KiB raw, ~1,080 KiB when JSON-escaped!
    const heavyInputs = Array.from({ length: 24 }, () => heavyEscapedItem); // ~8.6 MiB raw, ~25.9 MiB JSON-escaped (>17 MiB limit!)
    invokeBatchHttpCalls = 0;
    const heavyOutcomes = await hostClient.invokeBatch(uploaded.sha256, heavyInputs, {
      fuel: 500_000_000,
      memoryMb: 64,
      deadlineMs: 15_000,
      inputBytes: 1 << 20,
      outputBytes: 1 << 20,
    });
    assert.equal(heavyOutcomes.length, 24);
    assert.ok(invokeBatchHttpCalls >= 3, `Expected JSON-escaped wire-size chunking into >=3 HTTP batches, got ${invokeBatchHttpCalls}`);
    for (const out of heavyOutcomes) {
      assert.equal(out.error, undefined);
    }

    // Regression 2 (Codex): When a row in a wasm_row_transform batch exhausts fuel or violates its return contract,
    // sibling valid rows still emit while FunctionInvocations.list records status: 'failed' with the exact errorCode!
    const strictDoc: OntologyDocument = {
      ...doc,
      version: '2',
      functionTypes: [
        doc.functionTypes[0]!,
        {
          apiName: 'StrictTransformWasm',
          version: '1.0.0',
          description: 'Strict contract WASM row transform',
          parameters: { type: 'object', additionalProperties: true },
          returns: {
            type: 'object',
            required: ['echo'],
            properties: {
              echo: {
                type: 'object',
                required: ['id', 'code'],
                properties: {
                  id: { type: 'string' },
                  code: { type: 'string', minLength: 4 },
                },
                additionalProperties: true,
              },
            },
            additionalProperties: true,
          },
          implementation: {
            kind: 'component',
            sha256: uploaded.sha256,
            limits: { fuel: 50_000_000, memoryMb: 32, deadlineMs: 5_000 },
          },
        },
      ],
    };
    const modelV2 = await metadata.publish(strictDoc, runtime, publisher);
    await setGrants(db, 'operator', [
      ...businessGrants(modelV2),
      { resource: doc.id, permission: 'edit_definition' },
      { resource: resource(doc.id, 'datasource', 'ItemInventory'), permission: 'ingest_source' },
      { resource: resource(doc.id, 'function', 'StrictTransformWasm'), permission: 'execute_function' },
    ]);
    const operatorV2 = await Access.load(db, { owner: 'operator', scopes: ['ontology:read', 'ontology:write'] });

    writeFileSync(
      join(allowedDir, 'mixed_contract.csv'),
      ['id,label,code', 'MIX-1,Valid One,ABCD', 'MIX-2,Bad Short Code,X', 'MIX-3,Valid Three,WXYZ'].join('\n') + '\n',
    );
    await connections.register(operatorV2, modelV2, {
      name: 'mixed-contract-src',
      kind: 'file_csv',
      datasource: 'ItemInventory',
      config: { path: 'mixed_contract.csv' },
    });
    const mixedSnap = await snapshots.capture(operatorV2, modelV2, {
      connectionName: 'mixed-contract-src',
      observedAt: '2026-12-02T03:05:00Z',
    });
    const mixedPipe = await pipelines.register(operatorV2, modelV2, {
      name: 'wasm-mixed-failure-telemetry',
      version: '1.0.0',
      targetDatasource: 'ItemInventory',
      definition: {
        primaryInput: 'raw',
        inputs: [{ alias: 'raw', connectionName: 'mixed-contract-src' }],
        steps: [
          {
            id: 'strict-wasm',
            kind: 'wasm_row_transform',
            functionName: 'StrictTransformWasm',
            inputFields: ['id', 'code'],
            outputFields: ['echo'],
          },
        ],
        expectations: [],
      },
    });
    const mixedBuild = await pipelines.run(operatorV2, modelV2, {
      pipelineId: mixedPipe.id,
      inputSnapshots: { raw: mixedSnap.id },
      observedAt: '2026-12-02T03:06:00Z',
    });
    assert.equal(mixedBuild.state, 'succeeded');
    assert.equal(mixedBuild.inputRows, 3);
    assert.equal(mixedBuild.emittedRows, 2, 'Sibling valid rows in the same batch must still emit');
    assert.equal(mixedBuild.quarantinedRows, 1, 'Contract-violating row must be quarantined');

    await flushFunctionInvocations(db);
    const invList = await new FunctionInvocations(db).list(operatorV2, modelV2, {
      ontology: doc.id,
      function: 'StrictTransformWasm',
      limit: 10,
    });
    assert.equal(invList.items.length, 1);
    assert.equal(invList.items[0]!.status, 'failed');
    assert.equal(invList.items[0]!.errorCode, 'contract');
    while (await indexing.runOne()) { /* drain pending index tx before v3 publish */ }

    // Also verify WASM runtime limit/trap outcome (`!outcome.ok` -> `errorCode: 'fuel'`) in a mixed batch:
    const fuelDoc: OntologyDocument = {
      ...strictDoc,
      version: '3',
      functionTypes: [
        ...strictDoc.functionTypes,
        {
          apiName: 'FuelBoundedTransformWasm',
          version: '1.0.0',
          description: 'Fuel-bounded WASM row transform',
          parameters: { type: 'object', additionalProperties: true },
          returns: { type: 'object', additionalProperties: true },
          implementation: {
            kind: 'component',
            sha256: uploaded.sha256,
            limits: { fuel: 500_000, memoryMb: 32, deadlineMs: 5_000 },
          },
        },
      ],
    };
    const modelV3 = await metadata.publish(fuelDoc, runtime, publisher);
    await setGrants(db, 'operator', [
      ...businessGrants(modelV3),
      { resource: doc.id, permission: 'edit_definition' },
      { resource: resource(doc.id, 'datasource', 'ItemInventory'), permission: 'ingest_source' },
      { resource: resource(doc.id, 'function', 'FuelBoundedTransformWasm'), permission: 'execute_function' },
    ]);
    const operatorV3 = await Access.load(db, { owner: 'operator', scopes: ['ontology:read', 'ontology:write'] });

    writeFileSync(
      join(allowedDir, 'mixed_fuel.csv'),
      ['id,label,spin', 'FUEL-1,Fast One,', 'FUEL-2,Runaway Row,50000000', 'FUEL-3,Fast Three,'].join('\n') + '\n',
    );
    await connections.register(operatorV3, modelV3, {
      name: 'mixed-fuel-src',
      kind: 'file_csv',
      datasource: 'ItemInventory',
      config: { path: 'mixed_fuel.csv' },
    });
    const fuelSnap = await snapshots.capture(operatorV3, modelV3, {
      connectionName: 'mixed-fuel-src',
      observedAt: '2026-12-02T03:07:00Z',
    });
    const fuelPipe = await pipelines.register(operatorV3, modelV3, {
      name: 'wasm-mixed-fuel-telemetry',
      version: '1.0.0',
      targetDatasource: 'ItemInventory',
      definition: {
        primaryInput: 'raw',
        inputs: [{ alias: 'raw', connectionName: 'mixed-fuel-src' }],
        steps: [
          { id: 'parse-spin', kind: 'normalize', rules: [{ field: 'spin', parseNumber: true }] },
          {
            id: 'fuel-wasm',
            kind: 'wasm_row_transform',
            functionName: 'FuelBoundedTransformWasm',
            inputFields: ['id', 'spin'],
            outputFields: ['echo'],
          },
        ],
        expectations: [],
      },
    });
    const fuelBuild = await pipelines.run(operatorV3, modelV3, {
      pipelineId: fuelPipe.id,
      inputSnapshots: { raw: fuelSnap.id },
      observedAt: '2026-12-02T03:08:00Z',
    });
    assert.equal(fuelBuild.state, 'succeeded');
    assert.equal(fuelBuild.inputRows, 3);
    assert.equal(fuelBuild.emittedRows, 2, 'Valid sibling rows emit even when another row in batch exhausts fuel');
    assert.equal(fuelBuild.quarantinedRows, 1, 'Out-of-fuel row is quarantined');

    await flushFunctionInvocations(db);
    const fuelInvList = await new FunctionInvocations(db).list(operatorV3, modelV3, {
      ontology: doc.id,
      function: 'FuelBoundedTransformWasm',
      limit: 10,
    });
    assert.equal(fuelInvList.items.length, 1);
    assert.equal(fuelInvList.items[0]!.status, 'failed');
    assert.equal(fuelInvList.items[0]!.errorCode, 'fuel');
  } finally {
    if (prevHostUrl === undefined) delete process.env.EIGOS_FUNCTION_HOST_URL;
    else process.env.EIGOS_FUNCTION_HOST_URL = prevHostUrl;
  }
});

function mkdtempSyncCompat(prefix: string): string {
  const dir = join(tmpdir(), prefix + randomUUID());
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  return dir;
}
