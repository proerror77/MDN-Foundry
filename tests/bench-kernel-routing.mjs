// Run from either checkout with the same external driver: node --import tsx /path/to/bench-kernel-routing.mjs
// --mode route --path available --objects 100000 --concurrency 1 --warmup 120 --seconds 600 --requests 12000 --rate 20 --revision head
// Closed: --rate 0 --requests 10000 --warmup 120 --seconds 600. Use a disposable loopback PG17 database named f01. Collect PG and
// process-tree resources separately. stdout is NDJSON, including the ordered per-request samples.
import { AsyncLocalStorage } from 'node:async_hooks';
import assert from 'node:assert/strict';
import { schema, createFixtureSchema, prepareTables, freezeData, databaseEvidence } from './bench-kernel-database.mjs';
import { runLoad } from './bench-kernel-load.mjs';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';

const { values } = parseArgs({ options: Object.fromEntries(
  ['mode', 'path', 'objects', 'concurrency', 'warmup', 'seconds', 'requests', 'rate', 'revision'].map(name => [name, { type: 'string' }])) });
const { mode = 'route', path = 'available', revision = 'head' } = values;
assert(['base', 'head'].includes(revision));
assert(['route', 'shadow', 'off'].includes(mode));
assert(['available', 'unavailable'].includes(path));
function count(key, fallback, min) {
  const n = Number(values[key] ?? fallback);
  assert(Number.isSafeInteger(n) && n >= min, 'invalid ' + key);
  return n;
}
const objects = count('objects', 100, 2), concurrency = count('concurrency', 1, 1);
const warmup = count('warmup', 1, 0), seconds = count('seconds', 0, 0), requests = count('requests', 100, 20);
const rate = count('rate', 0, 0);
if (rate) {
  assert.equal(concurrency, 1, 'fixed arrivals require a single serial consumer');
  assert.equal(requests, rate * seconds, 'rate and duration must specify exactly the requested sequence');
}
const url = process.env.EIGOS_TEST_DATABASE_URL;
const endpoint = new URL(url);
if (!['postgres:', 'postgresql:'].includes(endpoint.protocol) || endpoint.hostname !== '127.0.0.1' ||
    endpoint.username !== 'postgres' || endpoint.pathname !== '/f01' || endpoint.password !== 'synthetic-only' || endpoint.search || endpoint.hash) throw new Error('Requires isolated loopback synthetic PostgreSQL');
process.env.FOUNDRY_KERNEL_SHADOW_STRICT = 'true'; // drain every comparison before measuring or cleaning up
const load = name => import(pathToFileURL(resolve('packages', name + '.ts')).href);
const { Access, businessGrants, setGrants } = await load('runtime/access');
const { Database } = await load('runtime/database');
const { loadInstallation } = await load('runtime/installation');
const { KernelClient } = await load('runtime/kernel/client');
const { Metadata } = await load('runtime/metadata');
const { ObjectSets } = await load('runtime/object-sets');
const { Objects } = await load('runtime/objects');
const { metrics, runtimeMetrics } = await load('core/metrics');

const metric = runtimeMetrics.kernelRouteDurationMs;
if (revision === 'head') {
  assert.equal(process.env.FOUNDRY_KERNEL_ROUTE_METRICS, 'true');
  assert(metric, 'candidate is missing kernelRouteDurationMs');
}

const db = new Database(url, schema);
let kernel, owned = false;
try {
  await createFixtureSchema(db);
  owned = true;
  await db.initialize();
  const installation = await loadInstallation(resolve('tests/fixtures/installed-ontology/installation.json'));
  const doc = structuredClone(installation.model.document);
  doc.linkTypes.push({ apiName: 'TestRecordChildren', description: 'Synthetic hierarchy',
    from: { type: 'TestRecord', name: 'children', cardinality: 'many' },
    to: { type: 'TestRecord', name: 'parents', cardinality: 'many' } });
  await setGrants(db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
  const model = await new Metadata(db, doc.id).publish(doc, installation.assemble(db),
    await Access.load(db, { owner: 'publisher', scopes: [] }));
  const principal = { owner: 'bench', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(db, principal.owner, businessGrants(model));
  await prepareTables(db);
  await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
    SELECT $1,$2,'TestRecord',i::text,jsonb_build_object('id',i::text,'name',i::text,'state','open')
    FROM generate_series(1,$3::int) i`, [model.projection, principal.owner, objects]);
  await db.query(`INSERT INTO ${db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to)
    SELECT $1,$2,'TestRecordChildren','TestRecord',i::text,'TestRecord',(i+1)::text,false,false
    FROM generate_series(1,$3::int) i`, [model.projection, principal.owner, objects - 1]);
  const data = await freezeData(db, model.projection, objects);
  if (mode !== 'off' && path === 'available') {
    assert(process.env.EIGOS_KERNEL_BIN, 'set EIGOS_KERNEL_BIN to the release binary');
    kernel = await KernelClient.start(process.env.EIGOS_KERNEL_BIN);
    await kernel.load(db, model, url);
  }
  let attempts = 0;
  // The parent revision has no per-request metrics. Observe its existing fallback counter
  // and registry from the driver, identically on both sides, without touching source.
  const sample = new AsyncLocalStorage();
  const counter = runtimeMetrics.kernelFallbacksTotal;
  const increment = counter.inc.bind(counter);
  counter.inc = (labels, amount) => {
    sample.getStore().route = labels.reason;
    increment(labels, amount);
  };
  const routing = { mode, registry: { kernelFor: async () => {
    attempts++;
    sample.getStore().route = mode === 'shadow' ? 'shadow' : kernel ? 'served' : 'unavailable';
    return kernel;
  } } };
  Objects.kernels = () => routing;
  const sets = new ObjectSets(db, 10000, routing);
  const operations = [...Array(14).fill('query'), 'follow', 'follow', 'follow', 'evaluate', 'evaluate', 'aggregate'];
  const ref = n => ({ type: 'TestRecord', id: String(n) });
  async function request(operation, n) {
    const access = await Access.load(db, principal);
    const graph = new Objects(db, model, access);
    const set = { op: 'refs', objects: [ref(n)] };
    switch (operation) {
      case 'query': {
        const page = await graph.query({ type: 'TestRecord', where: {id: String(n)}, orderBy: [{property: 'id'}], limit: 2 });
        assert.equal(page.cursor, undefined);
        assert.equal(page.items.length, 1);
        assert.equal(page.items[0].ref.id, String(n));
        break;
      }
      case 'follow': {
        const result = await graph.follow(ref(n), 'children');
        assert.equal(result.length, 1);
        assert.equal(result[0].ref.id, String(n + 1));
        break;
      }
      case 'evaluate': {
        const page = await sets.evaluate(access, model, { set, limit: 2 });
        assert.equal(page.total, 1);
        assert.equal(page.items[0].ref.id, String(n));
        break;
      }
      case 'aggregate': {
        const result = await sets.aggregate(access, model, {set, groupBy: ['state'], metrics: {members: {op:'count'}}});
        assert.deepEqual(result, {count: 1, items: [{group: {state: 'open'}, metrics: {members: 1}}]});
      }
    }
  }
  const run = (duration, count, measured) => runLoad({
    rate, duration, count, measured, concurrency, objects, operations,
    request: (operation, n, record) => sample.run(record, () => request(operation, n)),
  });
  console.log(JSON.stringify({event:'fixture', revision, mode, path, objects, concurrency, warmup, seconds, requests, rate, operations,
    ...data, nodePid: process.pid, kernelPid: kernel?.child?.pid}));
  if (warmup) {
    const preheat = await run(warmup, rate ? warmup * rate : requests, false);
    assert.deepEqual(preheat.errors, []);
    console.log(JSON.stringify({event:'warmup', ...preheat}));
  }
  await databaseEvidence(db, model.projection, 'before');
  const before = await kernel?.health();
  metrics.reset();
  attempts = 0;
  const result = await run(seconds, requests, true);
  const after = await kernel?.health();
  await databaseEvidence(db, model.projection, 'after');
  const fellBack = ['declined', 'lost', 'failed'].reduce((sum, reason) => sum + runtimeMetrics.kernelFallbacksTotal.get({reason}), 0);
  const expected = new Map(Object.entries(result.routeCounts));
  const fallback = path === 'unavailable' ? attempts : fellBack;
  console.log(JSON.stringify({ event: 'measured', ...result,
    load: rate ? 'fixed' : 'closed', rate,
    attempts, kernelQueries: kernel ? after.queries - before.queries : 0,
    served: mode === 'route' ? attempts - fallback : 0, fallback: mode === 'route' ? fallback : 0,
    metrics: metrics.renderPrometheus().split('\n').filter(line => /^eigos_kernel_(route|shadow)/.test(line)) }));
  assert.equal(result.errors.length, 0);
  assert.equal(attempts, mode === 'off' ? 0 : result.requests, 'unaccounted routes');
  assert.equal(result.observedServed, mode === 'route' ? attempts - fallback : 0);
  if (revision === 'head') {
    assert.equal(metric.seriesCount, expected.size);
    let total = 0;
    for (const [key, count] of expected) {
      const [operation, route] = key.split('/');
      const observed = metric.get({operation, route, outcome:'returned'})?.count;
      assert.equal(observed, count, key);
      total += observed;
    }
    assert.equal(total, result.requests, 'metric denominator');
  }
  if (kernel) assert(after.queries > before.queries, 'expected real kernel traffic');
} finally {
  try { await kernel?.stop(); }
  finally {
    try { if (owned) await db.query('DROP SCHEMA IF EXISTS ' + db.schema + ' CASCADE'); }
    finally { await db.close(); }
  }
}
