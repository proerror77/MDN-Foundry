import assert from 'node:assert/strict';
import { test, type TestContext } from 'node:test';
import type { Database } from '../packages/runtime/database.js';
import { KernelClient } from '../packages/runtime/kernel/client.js';
import { KernelRegistry } from '../packages/runtime/kernel/registry.js';
import type { PublishedOntology } from '../packages/runtime/published-ontology.js';
import { ObjectSets } from '../packages/runtime/object-sets.js';
import { Objects } from '../packages/runtime/objects.js';
import { fixture } from './platform-fixture.js';

function coldLoad(t: TestContext) {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let finish!: () => void;
  let fail!: (error: Error) => void;
  const loading = new Promise<void>((resolve, reject) => { finish = resolve; fail = reject; });
  const client = KernelClient.connect('http://127.0.0.1');
  const start = t.mock.method(KernelClient, 'start', async () => client);
  t.mock.method(client, 'load', () => loading);
  const registry = new KernelRegistry('', 'synthetic', 1, 'synthetic');
  t.after(() => registry.stop());
  const db = { schema: 'synthetic' } as Database;
  const model = { projection: 'p', release: 'r', digest: 'd' } as PublishedOntology;
  const get = (wait: boolean | 'route') => registry.kernelFor(db, model, wait);
  return { get, client, start, finish, fail, invalidate: () => registry.invalidateProjection(db, model.projection) };
}

test('concurrent routed reads join one cold kernel load without delaying nonblocking lookups', async t => {
  const { get, client, start, finish } = coldLoad(t);
  const reads = Array.from({ length: 8 }, () => get('route'));
  assert.equal(await get(false), undefined);
  finish();
  for (const result of await Promise.all(reads)) assert.equal(result, client);
  assert.equal(await get(false), client);
  assert.equal(start.mock.callCount(), 1);
});

test('a stalled load has one shared route deadline and can still finish later', async t => {
  const { get, client, finish } = coldLoad(t);
  const full = get(true);
  const first = get('route');
  t.mock.timers.tick(490);
  const late = get('route');
  t.mock.timers.tick(10);
  assert.equal(await first, undefined);
  assert.equal(await late, undefined);
  assert.equal(await get('route'), undefined);
  finish();
  assert.equal(await full, client);
  assert.equal(await get('route'), client);
});

test('failed loads fall back and respect the registry retry delay', async t => {
  const { get, start, fail } = coldLoad(t);
  const read = get('route');
  fail(new Error('load failed'));
  assert.equal(await read, undefined);
  assert.equal(await get('route'), undefined);
  assert.equal(start.mock.callCount(), 1);
});

test('invalidating during load cannot hand a closed client to a waiting caller', async t => {
  const { get, finish, invalidate } = coldLoad(t);
  const read = get('route');
  const full = get(true);
  assert.equal(await get(false), undefined);
  invalidate();
  finish();
  assert.equal(await read, undefined);
  assert.equal(await full, undefined);
});

test('only extended queries and set reads request the bounded wait and retain reference fallback', async t => {
  const { db, model, access, close } = await fixture();
  t.after(close);
  const registry = new KernelRegistry('', '');
  const lookup = t.mock.method(registry, 'kernelFor');
  const kernels = { mode: 'route' as const, registry };
  t.mock.method(Objects, 'kernels', () => kernels);
  const graph = new Objects(db, model, access);
  const sets = new ObjectSets(db, 10000, kernels);
  const query = { type: 'TestRecord' };
  const set = { op: 'query', query };
  assert.deepEqual((await graph.query(query)).items, []);
  assert.equal(lookup.mock.callCount(), 0);
  assert.deepEqual((await graph.query({ ...query, orderBy: [{ property: 'name', direction: 'asc' }] })).items, []);
  assert.equal((await sets.evaluate(access, model, { set })).total, 0);
  assert.equal((await sets.aggregate(access, model, { set, metrics: { n: { op: 'count' } } })).count, 0);
  assert.deepEqual(lookup.mock.calls.map(call => call.arguments[2]), ['route', 'route', 'route']);
});
