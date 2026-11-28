import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { Agent, createServer, request as httpRequest } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { FunctionCallbackServer } from '../packages/function-host/callback-server.js';
import { FunctionHostClient, FunctionHostError, type FunctionLimits } from '../packages/function-host/client.js';

const binary = process.env.EIGOS_FUNCTION_HOST_BIN
  ?? [
    resolve('function-host/target/release/eigos-function-host'),
    resolve('function-host/target/debug/eigos-function-host'),
  ].find(existsSync);

const fixtures = process.env.EIGOS_FUNCTION_HOST_FIXTURES
  ?? [resolve('function-host/target/fixtures')].find(dir => existsSync(join(dir, 'echo_rust.wasm')));

const skip = !binary || !fixtures;
const defaultLimits: FunctionLimits = { fuel: 500_000_000, memoryMb: 64, deadlineMs: 5_000 };

function postRaw(url: string, body: string, agent: Agent) {
  return new Promise<{ status: number; connection?: string; body: string }>((resolvePromise, reject) => {
    const req = httpRequest(url, {
      method: 'POST',
      agent,
      headers: {
        'content-type': 'application/json',
        'content-length': Buffer.byteLength(body),
        connection: 'keep-alive',
      },
    }, res => {
      const chunks: Buffer[] = [];
      res.on('data', chunk => chunks.push(chunk as Buffer));
      res.on('end', () => resolvePromise({
        status: res.statusCode ?? 0,
        connection: res.headers.connection,
        body: Buffer.concat(chunks).toString(),
      }));
    });
    req.on('error', reject);
    req.end(body);
  });
}

test('FunctionCallbackServer maintains keep-alive, closes on 413, and shuts down promptly', async () => {
  const callbacks = new FunctionCallbackServer();
  const agent = new Agent({ keepAlive: true, maxSockets: 1 });
  let count = 0;
  try {
    const session = await callbacks.open(async (operation, args) => {
      count++;
      return { result: { operation, args, count } };
    }, 1 << 20);
    const payload = JSON.stringify({ token: session.callback.token, operation: 'get', arguments: { id: 'a' } });
    const first = await postRaw(session.callback.url, payload, agent);
    const second = await postRaw(session.callback.url, payload, agent);
    assert.equal(first.status, 200);
    assert.equal(second.status, 200);
    assert.equal(first.connection?.toLowerCase(), 'keep-alive');
    assert.equal(second.connection?.toLowerCase(), 'keep-alive');
    assert.equal(JSON.parse(second.body).result.count, 2);

    // Oversized body (> 1 MiB) must respond 413 with Connection: close to avoid keep-alive desync.
    const huge = JSON.stringify({
      token: session.callback.token,
      operation: 'get',
      arguments: { pad: 'x'.repeat((1 << 20) + 128) },
    });
    const oversized = await postRaw(session.callback.url, huge, agent);
    assert.equal(oversized.status, 413);
    assert.equal(oversized.connection?.toLowerCase(), 'close');

    // Follow-up valid call on fresh socket succeeds cleanly.
    const third = await postRaw(session.callback.url, payload, agent);
    assert.equal(third.status, 200);
    assert.equal(JSON.parse(third.body).result.count, 3);

    // Closing while idle keep-alive socket is open must finish immediately (not wait for keepAliveTimeout).
    const started = performance.now();
    await callbacks.close();
    assert.ok(performance.now() - started < 1_000, 'FunctionCallbackServer.close() stalled on idle keep-alive sockets');
  } finally {
    agent.destroy();
    await callbacks.close();
  }
});

test('callback HTTP/1.1 Keep-Alive reuses persistent connections across many callbacks and calls', { skip }, async () => {
  const wasm = await readFile(join(fixtures!, 'echo_rust.wasm'));
  const host = await FunctionHostClient.start(binary!, { EIGOS_FUNCTION_HOST_SLOTS: '2' });
  let tcpConnections = 0;
  let httpRequests = 0;
  const activeTokens = new Map<string, string>();
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', chunk => chunks.push(chunk as Buffer));
    req.on('end', () => {
      httpRequests++;
      const parsed = JSON.parse(Buffer.concat(chunks).toString()) as { token: string; operation: string; arguments: { id?: string } };
      const label = activeTokens.get(parsed.token);
      if (!label) {
        const body = JSON.stringify({ error: { code: 'not-found', message: 'unknown token' } });
        res.writeHead(404, { 'content-type': 'application/json', 'content-length': Buffer.byteLength(body), connection: 'close' });
        res.end(body);
        return;
      }
      const body = JSON.stringify({ result: { label, seen: httpRequests, id: parsed.arguments.id } });
      res.writeHead(200, {
        'content-type': 'application/json',
        'content-length': Buffer.byteLength(body),
        connection: 'keep-alive',
        'keep-alive': 'timeout=30',
      });
      res.end(body);
    });
  });
  server.keepAliveTimeout = 30_000;
  server.headersTimeout = 35_000;
  server.on('connection', socket => {
    tcpConnections++;
    socket.setNoDelay(true);
  });
  await new Promise<void>(resolveListen => server.listen(0, '127.0.0.1', resolveListen));
  const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}/ontology`;

  try {
    const { sha256 } = await host.upload(wasm);
    const token1 = 'token-keepalive-first-call-0000000001';
    activeTokens.set(token1, 'call-1');
    const first = await host.invoke(
      sha256,
      JSON.stringify({ ontology: { op: 'get', args: ['TestRecord', 'rec-1'], times: 50 } }),
      defaultLimits,
      undefined,
      { url, token: token1 },
    );
    assert.equal(first.error, undefined);
    assert.deepEqual(JSON.parse(first.output!), { result: { label: 'call-1', seen: 50, id: 'rec-1' } });
    assert.equal(httpRequests, 50);
    assert.equal(tcpConnections, 1, `expected 1 persistent TCP connection for 50 callbacks, got ${tcpConnections}`);

    // Second call with a different token reuses the same pooled connection without cross-token contamination.
    const token2 = 'token-keepalive-second-call-000000002';
    activeTokens.delete(token1);
    activeTokens.set(token2, 'call-2');
    const second = await host.invoke(
      sha256,
      JSON.stringify({ ontology: { op: 'get', args: ['TestRecord', 'rec-2'], times: 20 } }),
      defaultLimits,
      undefined,
      { url, token: token2 },
    );
    assert.equal(second.error, undefined);
    assert.deepEqual(JSON.parse(second.output!), { result: { label: 'call-2', seen: 70, id: 'rec-2' } });
    assert.equal(httpRequests, 70);
    assert.equal(tcpConnections, 1, `expected keep-alive reuse across calls, got ${tcpConnections}`);
  } finally {
    await host.stop();
    server.closeAllConnections();
    await new Promise<void>(resolveClose => server.close(() => resolveClose()));
  }
});

test('async Wasmtime releases CPU compute slots during slow callbacks (4 concurrent calls with slot_count=2)', { skip }, async () => {
  const wasm = await readFile(join(fixtures!, 'echo_rust.wasm'));
  const host = await FunctionHostClient.start(binary!, { EIGOS_FUNCTION_HOST_SLOTS: '2' });
  const callbacks = new FunctionCallbackServer();

  try {
    const { sha256 } = await host.upload(wasm);
    let inFlight = 0;
    let maxInFlight = 0;
    let releaseBarrier!: () => void;
    const barrier = new Promise<void>(resolveBarrier => { releaseBarrier = resolveBarrier; });
    let allArrived!: () => void;
    const fourArrived = new Promise<void>(resolveArrived => { allArrived = resolveArrived; });

    const sessions = await Promise.all([0, 1, 2, 3].map(index =>
      callbacks.open(async (_op, args) => {
        inFlight++;
        if (inFlight > maxInFlight) maxInFlight = inFlight;
        if (inFlight === 4) allArrived();
        await barrier;
        inFlight--;
        return { result: { call: index, id: args.id } };
      }, 1 << 20),
    ));

    // Launch 4 concurrent calls on a host with only 2 compute slots.
    const pending = sessions.map((session, index) =>
      host.invoke(
        sha256,
        JSON.stringify({ ontology: { op: 'get', args: ['Item', `item-${index}`], times: 1 } }),
        { ...defaultLimits, deadlineMs: 5_000 },
        undefined,
        session.callback,
      ).finally(() => session.close()),
    );

    // If compute slots were held across callback I/O, only 2 callbacks could ever arrive and this would time out.
    await Promise.race([
      fourArrived,
      delay(3_000).then(() => { throw new Error(`Only ${maxInFlight}/4 callbacks arrived concurrently with slot_count=2`); }),
    ]);
    assert.equal(maxInFlight, 4);

    // Health endpoint accurately reports activeCalls=4 and inFlightCallbacks=4 while slots remain free.
    const during = await host.health();
    assert.equal(during.slots, 2);
    assert.equal(during.activeCalls, 4);
    assert.equal(during.inFlightCallbacks, 4);

    // A 5th pure-compute call completes immediately while all 4 slow callbacks are still paused!
    const fastStart = performance.now();
    const fast = await host.invoke(sha256, JSON.stringify({ answer: { fast: true } }), defaultLimits);
    assert.equal(fast.error, undefined);
    assert.deepEqual(JSON.parse(fast.output!), { fast: true });
    assert.ok(performance.now() - fastStart < 1_000, 'fast compute call was blocked by slow callbacks');

    // Release all 4 callbacks and verify each call receives its own isolated result.
    releaseBarrier();
    const outcomes = await Promise.all(pending);
    outcomes.forEach((outcome, index) => {
      assert.equal(outcome.error, undefined, `call ${index} failed: ${JSON.stringify(outcome.error)}`);
      assert.deepEqual(JSON.parse(outcome.output!), { result: { call: index, id: `item-${index}` } });
    });

    const after = await host.health();
    assert.equal(after.activeCalls, 0);
    assert.equal(after.inFlightCallbacks, 0);
  } finally {
    await host.stop();
    await callbacks.close();
  }
});

test('deadlines strictly interrupt slow callbacks and CPU spins without dirty reads or metric leaks', { skip }, async () => {
  const wasm = await readFile(join(fixtures!, 'echo_rust.wasm'));
  const host = await FunctionHostClient.start(binary!, { EIGOS_FUNCTION_HOST_SLOTS: '2' });
  const callbacks = new FunctionCallbackServer();

  try {
    const { sha256 } = await host.upload(wasm);
    let releaseSlow!: () => void;
    const slowGate = new Promise<void>(resolveGate => { releaseSlow = resolveGate; });

    // Slow callback exceeds call deadline (150 ms) — must return deadline error promptly.
    const slowSession = await callbacks.open(async () => {
      await Promise.race([slowGate, delay(2_000)]);
      return { result: { stale: true } };
    }, 1 << 20);
    const slowStarted = performance.now();
    const slowOutcome = await host.invoke(
      sha256,
      JSON.stringify({ ontology: { op: 'get', args: ['Item', 'slow'], times: 1 } }),
      { fuel: 500_000_000, memoryMb: 64, deadlineMs: 150 },
      undefined,
      slowSession.callback,
    );
    const slowElapsed = performance.now() - slowStarted;
    slowSession.close();
    releaseSlow();
    assert.equal(slowOutcome.error?.kind, 'deadline');
    assert.ok(slowElapsed < 1_000, `slow callback deadline took too long: ${slowElapsed}ms`);

    // Next call on the same callback server receives a clean fresh response (no dirty read from dropped socket).
    const freshSession = await callbacks.open(async () => ({ result: { fresh: true } }), 1 << 20);
    const freshOutcome = await host.invoke(
      sha256,
      JSON.stringify({ ontology: { op: 'get', args: ['Item', 'fresh'], times: 1 } }),
      defaultLimits,
      undefined,
      freshSession.callback,
    );
    freshSession.close();
    assert.equal(freshOutcome.error, undefined);
    assert.deepEqual(JSON.parse(freshOutcome.output!), { result: { fresh: true } });

    // CPU spin strictly obeys deadline while keeping /health responsive.
    const spinStarted = performance.now();
    const spinOutcome = await host.invoke(
      sha256,
      JSON.stringify({ spin: 5_000_000_000 }),
      { fuel: 200_000_000_000, memoryMb: 64, deadlineMs: 120 },
    );
    const spinElapsed = performance.now() - spinStarted;
    assert.equal(spinOutcome.error?.kind, 'deadline');
    assert.ok(spinElapsed < 1_000, `CPU spin deadline took too long: ${spinElapsed}ms`);

    const health = await host.health();
    assert.equal(health.activeCalls, 0);
    assert.equal(health.inFlightCallbacks, 0);
  } finally {
    await host.stop();
    await callbacks.close();
  }
});

test('async Wasmtime preserves fuel, memory, output, trap, failure, stderr, import whitelist, and loopback security', { skip }, async () => {
  const echoWasm = await readFile(join(fixtures!, 'echo_rust.wasm'));
  const netWasm = await readFile(join(fixtures!, 'net_rust.wasm'));
  const wrongWasm = await readFile(join(fixtures!, 'wrong_rust.wasm'));
  const host = await FunctionHostClient.start(binary!, { EIGOS_FUNCTION_HOST_SLOTS: '2' });

  try {
    // Disallowed imports (wasi:sockets) and wrong export signature are rejected with 422.
    await assert.rejects(host.upload(netWasm), err => err instanceof FunctionHostError && err.status === 422);
    await assert.rejects(host.upload(wrongWasm), err => err instanceof FunctionHostError && err.status === 422);

    const { sha256 } = await host.upload(echoWasm);

    // Fuel limit.
    const outOfFuel = await host.invoke(sha256, JSON.stringify({ spin: 10_000_000 }), {
      fuel: 10_000, memoryMb: 64, deadlineMs: 5_000,
    });
    assert.equal(outOfFuel.error?.kind, 'fuel');
    assert.ok(outOfFuel.fuelUsed > 0);

    // Memory limit.
    const outOfMemory = await host.invoke(sha256, JSON.stringify({ allocate: 16 }), {
      fuel: 500_000_000, memoryMb: 4, deadlineMs: 5_000,
    });
    assert.equal(outOfMemory.error?.kind, 'memory');

    // Output byte limit.
    const tooLarge = await host.invoke(sha256, JSON.stringify({ repeat: 2048 }), {
      fuel: 500_000_000, memoryMb: 64, deadlineMs: 5_000, outputBytes: 512,
    });
    assert.equal(tooLarge.error?.kind, 'output');

    // Guest failure + stderr capture.
    const failed = await host.invoke(sha256, JSON.stringify({ fail: true, log: true }), defaultLimits);
    assert.equal(failed.error?.kind, 'failure');
    if (failed.error?.kind === 'failure') assert.equal(failed.error.code, 'asked');
    assert.match(failed.stderr ?? '', /diagnostic line/);

    // Guest panic -> trap.
    const trapped = await host.invoke(sha256, JSON.stringify({ panic: true }), defaultLimits);
    assert.equal(trapped.error?.kind, 'trap');

    // Non-loopback callback URL and malformed token are refused with 400.
    await assert.rejects(
      host.invoke(sha256, '{}', defaultLimits, undefined, { url: 'http://example.com:80/ontology', token: 'a'.repeat(32) }),
      err => err instanceof FunctionHostError && err.status === 400,
    );
    await assert.rejects(
      host.invoke(sha256, '{}', defaultLimits, undefined, { url: 'http://127.0.0.1:4321/ontology', token: 'too-short' }),
      err => err instanceof FunctionHostError && err.status === 400,
    );
  } finally {
    await host.stop();
  }
});

test('LRU cache defaults to 64, singleflight deduplicates concurrent uploads and cold .cwasm loads, and tracks slotWaitMsTotal', { skip }, async () => {
  const echoWasm = await readFile(join(fixtures!, 'echo_rust.wasm'));
  const dataDir = await mkdtemp(join(tmpdir(), 'eigos-func-host-sf-'));
  let host1: FunctionHostClient | undefined;
  let host2: FunctionHostClient | undefined;
  let host3: FunctionHostClient | undefined;

  try {
    // 1. Default component cache capacity is 64 and concurrent uploads compile only once.
    host1 = await FunctionHostClient.start(binary!, { EIGOS_FUNCTION_HOST_DATA: dataDir, EIGOS_FUNCTION_HOST_SLOTS: '2' });
    const initialHealth = await host1.health();
    assert.equal(initialHealth.capacity, 64);
    assert.equal(initialHealth.persistent, true);
    assert.equal(initialHealth.cacheHits, 0);
    assert.equal(initialHealth.cacheMisses, 0);

    const uploads = await Promise.all(Array.from({ length: 6 }, () => host1!.upload(echoWasm)));
    const sha256 = uploads[0]!.sha256;
    assert.equal(uploads.filter(u => !u.cached).length, 1, 'concurrent upload should compile exactly once');
    assert.equal(uploads.filter(u => u.cached).length, 5, 'followers should observe cached=true');
    const afterUpload = await host1.health();
    assert.equal(afterUpload.components, 1);
    assert.equal(afterUpload.cacheMisses, 1);
    assert.equal(afterUpload.cacheHits, 5);
    await host1.stop();
    host1 = undefined;

    // 2. Restart against persisted .cwasm: 8 concurrent cold invokes deserialize once via singleflight.
    host2 = await FunctionHostClient.start(binary!, { EIGOS_FUNCTION_HOST_DATA: dataDir, EIGOS_FUNCTION_HOST_SLOTS: '4' });
    const coldHealth = await host2.health();
    assert.equal(coldHealth.components, 0);
    assert.equal(coldHealth.cacheHits, 0);
    assert.equal(coldHealth.cacheMisses, 0);

    const coldCalls = await Promise.all(
      Array.from({ length: 8 }, (_, i) => host2!.invoke(sha256, JSON.stringify({ answer: { idx: i } }), defaultLimits)),
    );
    coldCalls.forEach((outcome, i) => {
      assert.equal(outcome.error, undefined);
      assert.deepEqual(JSON.parse(outcome.output!), { idx: i });
    });
    const warmHealth = await host2.health();
    assert.equal(warmHealth.components, 1);
    assert.equal(warmHealth.cacheMisses, 1, 'cold .cwasm load must execute once under concurrent invokes');
    assert.equal(warmHealth.cacheHits, 7, 'remaining concurrent invokes must hit populated cache');
    await host2.stop();
    host2 = undefined;

    // 3. Slot contention increments slotWaitMsTotal.
    host3 = await FunctionHostClient.start(binary!, { EIGOS_FUNCTION_HOST_DATA: dataDir, EIGOS_FUNCTION_HOST_SLOTS: '1' });
    const [spinA, spinB] = await Promise.all([
      host3.invoke(sha256, JSON.stringify({ spin: 5_000_000_000 }), { fuel: 200_000_000_000, memoryMb: 64, deadlineMs: 80 }),
      host3.invoke(sha256, JSON.stringify({ spin: 5_000_000_000 }), { fuel: 200_000_000_000, memoryMb: 64, deadlineMs: 80 }),
    ]);
    assert.equal(spinA.error?.kind, 'deadline');
    assert.equal(spinB.error?.kind, 'deadline');
    const contendedHealth = await host3.health();
    assert.ok((contendedHealth.slotWaitMsTotal ?? 0) >= 30, `expected slotWaitMsTotal >= 30ms, got ${contendedHealth.slotWaitMsTotal}`);
  } finally {
    await host1?.stop();
    await host2?.stop();
    await host3?.stop();
    await rm(dataDir, { recursive: true, force: true });
  }
});
