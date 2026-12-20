import assert from 'node:assert/strict';
import { test, type TestContext } from 'node:test';
import { setImmediate } from 'node:timers/promises';
import { metrics, runtimeMetrics } from '../packages/core/metrics.js';
import type { Access } from '../packages/runtime/access.js';
import type { Database } from '../packages/runtime/database.js';
import { KernelFailed, type KernelClient } from '../packages/runtime/kernel/client.js';
import { compareWithKernel, kernelAnswer } from '../packages/runtime/kernel/routing.js';
import type { PublishedOntology } from '../packages/runtime/metadata.js';
import { ObjectSets } from '../packages/runtime/object-sets.js';
import { Objects } from '../packages/runtime/objects.js';
import { markReadRoute, measureReadRoute } from '../packages/runtime/query-usage.js';

const model = {} as PublishedOntology;
const client = {} as KernelClient;
const registry = { kernelFor: async () => client };
const { kernelRouteDurationMs: duration, kernelShadowTotal: shadows } = runtimeMetrics;

function setup(t: TestContext) {
  metrics.reset();
  const saved = {...process.env};
  t.after(() => {
    metrics.reset();
    for (const key of ['FOUNDRY_KERNEL_ROUTE_METRICS', 'FOUNDRY_KERNEL_SHADOW_STRICT']) {
      if (saved[key] === undefined) delete process.env[key];
      else process.env[key] = saved[key];
    }
  });
  process.env.FOUNDRY_KERNEL_ROUTE_METRICS = 'true';
  process.env.FOUNDRY_KERNEL_SHADOW_STRICT = 'true';
}

test('route histograms time the complete outer read, including fallback, and isolate concurrent reads', async t => {
  setup(t);
  const db = {} as Database;
  const answer = (value?: number) => kernelAnswer(db, registry, model, async () => value);
  await Promise.all([
    measureReadRoute('query', async () => {
      assert.equal(await answer(), undefined);
      await measureReadRoute('follow', () => answer(1));
      // No sample until the reference returns.
      assert.equal(duration.get({operation:'query', route:'declined', outcome:'returned'}), undefined);
      await setImmediate();
    }),
    measureReadRoute('query', () => answer(2)),
    measureReadRoute('follow', async () => markReadRoute('unavailable')),
    measureReadRoute('aggregate', async () => 1),
  ]);
  assert.equal(duration.seriesCount, 4);
  for (const [operation, route] of [['query','declined'], ['query','served'], ['follow','unavailable'], ['aggregate','reference']]) {
    const sample = duration.get({operation, route, outcome:'returned'});
    assert.equal(sample?.count, 1);
    assert(sample.sum > 0);
  }
  await assert.rejects(measureReadRoute('evaluate', async () => {
    await answer(42);
    throw new Error('sensitive cursor');
  }), /sensitive cursor/);
  assert.equal(duration.get({operation:'evaluate', route:'served', outcome:'error'})?.count, 1);
  assert.doesNotMatch(metrics.renderPrometheus(), /sensitive cursor/);
});

test('each public read counts malformed requests once, and disabling telemetry stops observation', async t => {
  setup(t);
  const db = {objectScoped: () => false, requireExclusive: () => {}} as unknown as Database, access = {} as Access;
  const sets = new ObjectSets(db);
  const graph = new Objects(db, model, access);
  const invalid = () => Promise.all([
    assert.rejects(graph.query({type: 'TestRecord', limit: -1}), {name:'ZodError'}),
    assert.rejects(graph.follow({type:'TestRecord',id:'sensitive-id'}, 'children', 'TestRecord', 0)),
    assert.rejects(sets.evaluate(access, model, {})),
    assert.rejects(sets.aggregate(access, model, {})),
  ]);
  await invalid();
  process.env.FOUNDRY_KERNEL_ROUTE_METRICS = 'false';
  await invalid();
  assert.equal(duration.seriesCount, 4);
  for (const operation of ['query','follow','evaluate','aggregate'])
    assert.equal(duration.get({operation, route:'reference', outcome:'error'})?.count, 1);
  assert.doesNotMatch(metrics.renderPrometheus(), /sensitive-id/);
});

test('a fallback request may itself fail; a non-kernel exception propagates', async t => {
  setup(t);
  const db = {} as Database;
  let losses = 0;
  for (const lost of [false, true]) {
    await assert.rejects(measureReadRoute('query', async () => {
      const result = await kernelAnswer(db, {...registry, lost: () => { losses++; }}, model,
        async () => { throw new KernelFailed('kernel down', lost); });
      assert.equal(result, undefined);
      throw new Error('reference failed');
    }), /reference failed/);
    assert.equal(duration.get({operation:'query', route:lost ? 'lost':'failed', outcome:'error'})?.count, 1);
  }
  assert.equal(losses, 1);
  await assert.rejects(measureReadRoute('query', () => kernelAnswer(db, registry, model,
    async () => { throw new Error('query error'); })), /query error/);
  assert.equal(duration.get({operation:'query', route:'error', outcome:'error'})?.count, 1);
});

test('shadow comparisons are separate from foreground requests, including strict errors and background failures', async t => {
  setup(t);
  let stamp = 0;
  const db = {queries: 0, query: async () => ({rows: [{owner:'private-owner', commit:String(stamp)}]})} as unknown as Database;
  const access = {
    readableScopes: ['private-owner'], actorOwner:'private-owner', fork: async () => access,
    measureEgress: async (fn: () => Promise<unknown>) => ({result: await fn(), classification: {}, requirements: []}),
    readMarkingsSnapshot: () => [],
  } as unknown as Access;
  const shadow = (run: () => Promise<unknown>, kernelFor: () => Promise<KernelClient | undefined> = registry.kernelFor) =>
    measureReadRoute('query', () => compareWithKernel(db, {kernelFor, reload: async () => {}},
      access, model, 'query', {id:'private-id'}, async () => 1, run));
  await shadow(async () => 1);
  await shadow(async () => undefined);
  await shadow(async () => 1, async () => undefined);
  await shadow(async () => { stamp++; return 1; });
  await shadow(async () => { stamp++; return undefined; });
  // Strict mode must not reject a request or report stale/declined across commits.
  for (const second of [0, 1, undefined]) {
    let calls = 0;
    await shadow(async () => {
      if (++calls === 1) return 0;
      stamp++;
      return second;
    });
    assert.equal(calls, 2);
  }
  let first = true;
  await shadow(async () => { if (first) { first = false; return 0; } return 1; });
  await assert.rejects(shadow(async () => 0), /^Error: Query kernel shadow mismatch \(result\)$/);
  await assert.rejects(shadow(async () => { throw new Error('comparison interrupted'); }), /interrupted/);
  process.env.FOUNDRY_KERNEL_SHADOW_STRICT = 'false';
  await shadow(async () => { throw new Error('late failure'); });
  await setImmediate();
  process.env.FOUNDRY_KERNEL_ROUTE_METRICS = 'false';
  await shadow(async () => 1);
  await setImmediate();
  for (const outcome of ['compared','declined','unavailable','skipped','stale','mismatch','aborted'])
    assert.equal(shadows.get({operation:'query', outcome}), outcome === 'skipped' ? 5 : outcome === 'aborted' ? 2 : 1, outcome);
  assert.equal(duration.get({operation:'query', route:'shadow', outcome:'returned'})?.count, 10);
  assert.equal(duration.get({operation:'query', route:'shadow', outcome:'error'})?.count, 2);
  assert.doesNotMatch(metrics.renderPrometheus(), /private-owner|private-id/);
});
