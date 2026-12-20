// Run from either checkout with the same external driver: node --import tsx /path/to/bench-kernel-routing.mjs
// --mode route --path available --objects 100000 --concurrency 1 --warmup 120 --seconds 600 --requests 12000 --rate 20 --revision head
// Omit --rate for a separate closed-loop throughput probe. Collect PG and
// process-tree resources separately. stdout is NDJSON, including the ordered per-request samples.
import { AsyncLocalStorage } from 'node:async_hooks';
import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
import { createHash, randomUUID } from 'node:crypto';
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
    endpoint.password !== 'synthetic-only' || endpoint.search || endpoint.hash) throw new Error('Requires isolated loopback synthetic PostgreSQL');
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

const db = new Database(url, 'foundry_f01_' + randomUUID().replaceAll('-', ''));
let kernel;
try {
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
  await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
    SELECT $1,$2,'TestRecord',i::text,jsonb_build_object('id',i::text,'name',i::text,'state','open')
    FROM generate_series(1,$3::int) i`, [model.projection, principal.owner, objects]);
  await db.query(`INSERT INTO ${db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to)
    SELECT $1,$2,'TestRecordChildren','TestRecord',i::text,'TestRecord',(i+1)::text,false,false
    FROM generate_series(1,$3::int) i`, [model.projection, principal.owner, objects - 1]);
  await db.query(`ANALYZE ${db.schema}.objects, ${db.schema}.links`);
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
  async function waitUntil(due) {
    for (;;) {
      const remaining = due - performance.now();
      if (remaining <= 0) return;
      await sleep(remaining);
    }
  }
  async function run(minimum, duration, measured) {
    const sequence = createHash('sha256');
    const started = performance.now();
    const cpu = process.cpuUsage();
    const raw = [], service = [], queue = [], routes = [], failures = [];
    let next = 0;
    await Promise.all(Array.from({length: concurrency}, async () => {
      while (next < minimum || (!rate && performance.now() - started < duration * 1000)) {
        const i = next++;
        const operation = operations[i % operations.length], n = i % (objects - 1) + 1;
        const offset = rate ? i * 1000 / rate : null;
        sequence.update(JSON.stringify([i, operation, n, offset]) + '\n');
        // Deadlines stay anchored to the first scheduled arrival even under overload.
        const due = offset === null ? null : started + offset;
        if (due !== null) await waitUntil(due);
        const begin = performance.now();
        const record = {route: 'reference'};
        try { await sample.run(record, () => request(operation, n)); }
        catch (err) {
          if (!failures.length) console.error(err);
          failures.push(i);
        }
        if (measured) {
          service[i] = Math.round((performance.now() - begin) * 1000);
          queue[i] = due === null ? 0 : Math.round((begin - due) * 1000);
          raw[i] = queue[i] + service[i];
          routes[i] = record.route;
        }
      }
    }));
    if (rate) {
      assert.equal(next, duration * rate);
      await waitUntil(started + duration * 1000);
    }
    return { elapsedMs: performance.now() - started, nodeCpuUs: process.cpuUsage(cpu),
      nodeMaxRssKiB: process.resourceUsage().maxRSS, errors: failures, requests: next,
      sequenceSha256: sequence.digest('hex'), raw, routes, service, queue };
  }

  console.log(JSON.stringify({event:'fixture', revision, mode, path, objects, concurrency, warmup, seconds, requests, rate, operations,
    nodePid: process.pid, kernelPid: kernel?.child?.pid}));
  if (warmup) {
    const {requests, errors, sequenceSha256, elapsedMs} = await run(rate ? warmup * rate : 20, warmup, false);
    assert.deepEqual(errors, []);
    console.log(JSON.stringify({event:'warmup', requests, sequenceSha256, elapsedMs}));
  }
  const before = await kernel?.health();
  metrics.reset();
  attempts = 0;
  const { raw, routes, service, queue, ...result } = await run(requests, seconds, true);
  const after = await kernel?.health();
  const fellBack = ['declined', 'lost', 'failed'].reduce((sum, reason) => sum + runtimeMetrics.kernelFallbacksTotal.get({reason}), 0);
  for (let i = 0; i < raw.length; i += 10000)
    console.log(JSON.stringify({event:'latency', offset:i, routes:routes.slice(i, i+10000),
      microseconds:raw.slice(i, i+10000), serviceUs:service.slice(i, i+10000), queueUs:queue.slice(i, i+10000)}));
  const expected = new Map();
  routes.forEach((route, i) => {
    const key = operations[i % operations.length] + '/' + route;
    expected.set(key, (expected.get(key) ?? 0) + 1);
  });
  const sorted = raw.sort((a,b) => a-b);
  const percentile = p => sorted[Math.ceil(p * raw.length)-1] / 1000;
  const fallback = path === 'unavailable' ? attempts : fellBack;
  console.log(JSON.stringify({ event: 'measured', ...result, p95Ms: percentile(.95), p99Ms: percentile(.99),
    load: rate ? 'fixed' : 'closed', rate, routeCounts: Object.fromEntries(expected),
    attempts, kernelQueries: kernel ? after.queries - before.queries : 0,
    served: mode === 'route' ? attempts - fallback : 0, fallback: mode === 'route' ? fallback : 0,
    metrics: metrics.renderPrometheus().split('\n').filter(line => /^eigos_kernel_(route|shadow)/.test(line)) }));
  assert.equal(result.errors.length, 0);
  assert.equal(attempts, mode === 'off' ? 0 : result.requests, 'unaccounted routes');
  assert.equal(routes.filter(r => r === 'served').length, mode === 'route' ? attempts - fallback : 0);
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
    try { await db.query('DROP SCHEMA IF EXISTS ' + db.schema + ' CASCADE'); }
    finally { await db.close(); }
  }
}
