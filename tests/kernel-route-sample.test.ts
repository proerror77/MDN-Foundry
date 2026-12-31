import assert from 'node:assert/strict';
import { setImmediate as nextTurn, setTimeout as delay } from 'node:timers/promises';
import { test, type TestContext } from 'node:test';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { KernelClient } from '../packages/runtime/kernel/client.js';
import { kernelMode } from '../packages/runtime/kernel/registry.js';
import { ObjectSets } from '../packages/runtime/object-sets.js';
import { Objects } from '../packages/runtime/objects.js';
import { fixture, principal } from './platform-fixture.js';

const secret = 'synthetic-private-filter';
const type = 'TestRecord';
const set = { op: 'query', query: { type, where: { name: secret } } };
const setting = 'FOUNDRY_KERNEL_ROUTE_SAMPLE';

function sampling(t: TestContext, rate?: string) {
  const keys = [setting, 'MDN_' + setting, 'EIGOS_KERNEL_ROUTE_SAMPLE', 'EIGOS_KERNEL_SHADOW_STRICT'];
  const saved = keys.map(key => process.env[key]);
  for (const key of keys) delete process.env[key];
  if (rate !== undefined) process.env[setting] = rate;
  t.after(() => keys.forEach((key, i) => {
    if (saved[i] === undefined) delete process.env[key];
    else process.env[key] = saved[i];
  }));
  const events: { operation: string; outcome: string; mismatch?: string; inputDigest: string; release: string }[] = [];
  t.mock.method(console, 'info', (line: string) => {
    if (line.includes('"event":"kernel_route_sample"')) events.push(JSON.parse(line));
  });
  return { events, async next() {
    const deadline = Date.now() + 4000;
    while (!events.length && Date.now() < deadline) await delay(10);
    assert.ok(events.length, 'expected a sampled comparison');
    return events.shift()!;
  } };
}

test('route sampling validates both setting names during kernel configuration', t => {
  sampling(t);
  process.env.EIGOS_KERNEL_ROUTE_SAMPLE = '1.1';
  assert.throws(kernelMode, /KERNEL_ROUTE_SAMPLE/);
  process.env[setting] = '0.25';
  assert.doesNotThrow(kernelMode);
  for (const bad of ['-0.1', 'NaN', '', 'Infinity', '1.001', '0.1x']) {
    process.env[setting] = bad;
    assert.throws(kernelMode, /KERNEL_ROUTE_SAMPLE/);
  }
});

async function standIn(t: TestContext, mode: 'route' | 'shadow' = 'route') {
  const f = await fixture();
  t.after(f.close);
  let comparisons = 0, reloads = 0;
  let onCompare: (() => Promise<void>) | undefined;
  const kernel = {
    supports: async () => true, supportsHydrate: async () => true,
    page: async () => ({ total: 2, membership: 'page', types: [type], reads: [], refs: [{type, id: 'a'}],
      hydrated: [{type, id: 'a', revision: 1, properties: {id: 'a', name: secret}}] }),
  } as unknown as KernelClient;
  const sets = new ObjectSets(f.db, 10000, { mode, registry: {
    async kernelFor(_db, _model, wait) {
      if (wait === true) { comparisons++; await onCompare?.(); }
      return kernel;
    },
    async reload() { reloads++; },
  } });
  return { ...f, counts: () => ({comparisons, reloads}), onCompare: (run?: () => Promise<void>) => { onCompare = run; },
    read: async (cursor?: string) => sets.evaluate(await Access.load(f.db, principal), f.model, {set, limit: 1, cursor}) };
}

test('route sampling is off by default and never samples cursor continuations', async t => {
  const { events } = sampling(t);
  const f = await standIn(t);
  const first = await f.read();
  assert.ok(first.cursor);
  await nextTurn();
  assert.equal(f.counts().comparisons, 0);
  process.env.EIGOS_KERNEL_ROUTE_SAMPLE = '1';
  await f.read(first.cursor);
  await nextTurn();
  assert.equal(f.counts().comparisons, 0);
  assert.deepEqual(events, []);
});

test('a sampled bad page is reported after the response, without input, reload or queued work', async t => {
  const { events, next } = sampling(t, '1');
  process.env.EIGOS_KERNEL_SHADOW_STRICT = 'true';
  const f = await standIn(t);
  let release!: () => void;
  const gate = new Promise<void>(resolve => { release = resolve; });
  f.onCompare(() => gate);
  try {
    const page = await f.read();
    assert.equal(page.items[0]?.properties.name, secret);
    assert.equal(f.counts().comparisons, 0);
    await nextTurn();
    assert.equal(f.counts().comparisons, 1);
    await Promise.all([f.read(), f.read()]);
    await nextTurn();
    assert.equal(f.counts().comparisons, 1);
  } finally { release(); }
  const event = await next();
  assert.equal(event.operation, 'evaluate');
  assert.equal(event.outcome, 'mismatch');
  assert.equal(event.mismatch, 'result');
  assert.equal(event.release, f.model.release);
  assert.match(event.inputDigest, /^[a-f0-9]{64}$/);
  assert.ok(!JSON.stringify(event).includes(secret));
  await nextTurn();
  assert.deepEqual(f.counts(), { comparisons: 1, reloads: 0 });
  assert.deepEqual(events, []);
});

test('comparison failures stay out of the response and release the sample slot', async t => {
  const { next } = sampling(t, '1');
  const f = await standIn(t);
  f.onCompare(async () => { throw new Error(secret); });
  assert.equal((await f.read()).total, 2);
  const aborted = await next();
  assert.equal(aborted.outcome, 'aborted');
  assert.ok(!JSON.stringify(aborted).includes(secret));
  f.onCompare();
  await f.read();
  assert.equal((await next()).outcome, 'mismatch');
});

test('strict shadow still reloads and rejects a persistent mismatch', async t => {
  const { events } = sampling(t, '1');
  process.env.EIGOS_KERNEL_SHADOW_STRICT = 'true';
  const f = await standIn(t, 'shadow');
  await assert.rejects(f.read(), /shadow mismatch/);
  assert.equal(f.counts().reloads, 1);
  assert.deepEqual(events, []);
});

test('a missing row dependency is reported even if the first page matches', async t => {
  const { next } = sampling(t);
  process.env.EIGOS_KERNEL_ROUTE_SAMPLE = '1';
  const f = await standIn(t);
  const graph = new Objects(f.db, f.model, f.access);
  for (const id of ['a','b']) await graph.create({type, id}, {id, name: secret});
  await f.db.query(`INSERT INTO ${f.db.schema}.object_policies(ontology,type,policy) VALUES($1,$2,$3)`,
    [f.model.document.id, type, { read: { all: [], any: [{ op: 'equals', property: 'name', value: secret }] }, properties: {} }]);
  assert.equal((await f.read()).total, 2);
  assert.equal((await next()).mismatch, 'row dependencies');
});

test('sampled query, follow, evaluate and aggregate match PostgreSQL with the native kernel',
  { skip: !process.env.EIGOS_KERNEL_BIN }, async t => {
  const { next } = sampling(t, '1');
  const f = await fixture();
  t.after(f.close);
  const doc = structuredClone(f.model.document);
  doc.version = '2';
  doc.linkTypes.push({apiName: 'RecordChildren', description: 'Synthetic hierarchy',
    from: {type, name: 'children', cardinality: 'many'}, to: {type, name: 'parents', cardinality: 'many'}});
  const model = await f.metadata.publish(doc, f.capabilities, f.publisher);
  await setGrants(f.db, principal.owner, businessGrants(model));
  const graph = new Objects(f.db, model, await Access.load(f.db, principal));
  const ref = { type, id: 'a' };
  await graph.create(ref, {id: ref.id, name: secret});
  const kernel = await KernelClient.start(process.env.EIGOS_KERNEL_BIN!);
  t.after(() => kernel.stop());
  await kernel.load(f.db, model, process.env.EIGOS_TEST_DATABASE_URL!);
  const registry = { kernelFor: async () => kernel };
  t.mock.method(Objects, 'kernels', () => ({mode: 'route', registry}));
  const sets = new ObjectSets(f.db, 10000, {mode: 'route', registry});
  const check = async (operation: string) => {
    const event = await next();
    assert.equal(event.operation, operation);
    assert.equal(event.outcome, 'compared', JSON.stringify(event));
  };
  await graph.query({type, orderBy: [{property: 'id'}], limit: 1});
  await check('query');
  await graph.follow(ref, 'children');
  await check('follow');
  await sets.evaluate(await Access.load(f.db, principal), model, {set, limit: 1});
  await check('evaluate');
  await sets.aggregate(await Access.load(f.db, principal), model, {set, groupBy: [], metrics: {members: {op: 'count'}}});
  await check('aggregate');
});
