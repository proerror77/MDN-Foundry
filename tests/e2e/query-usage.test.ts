import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer, type Server } from 'node:http';
import { resolve } from 'node:path';
import { test } from 'node:test';
import { generateKeyPair, SignJWT } from 'jose';
import type { QueryResultRow } from 'pg';
import { jwtVerifier } from '../../apps/gateway/auth.js';
import { createHostApp } from '../../apps/gateway/host.js';
import { Worker } from '../../apps/worker/worker.js';
import { readConfig } from '../../packages/core/config.js';
import { Access, businessGrants, setGrants } from '../../packages/runtime/access.js';
import { OntologyAgent, type AgentDriver } from '../../packages/runtime/agent.js';
import { Database, type Sql } from '../../packages/runtime/database.js';
import { initializeDatabase } from '../../packages/runtime/schema.js';
import { loadInstallation } from '../../packages/runtime/installation.js';
import { KernelClient } from '../../packages/runtime/kernel/client.js';
import { defaultKernels } from '../../packages/runtime/kernel/registry.js';
import { Metadata } from '../../packages/runtime/metadata.js';
import { Objects } from '../../packages/runtime/objects.js';
import { beginQueryUsage, sealQueryUsage } from '../../packages/runtime/query-usage.js';
import { currentTaskExecution, type Task } from '../../packages/runtime/tasks.js';

async function loopback(server: Server) {
  await once(server, 'listening');
  const address = server.address();
  assert(address && typeof address !== 'string');
  return 'http://127.0.0.1:' + address.port;
}

test('worker query usage persists only scoped measurements and survives an ambiguous seal', async t => {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');
  const db = new Database(url, 'eigos_usage_' + randomUUID().replaceAll('-', ''));
  t.after(async () => {
    await db.query('DROP SCHEMA IF EXISTS ' + db.schema + ' CASCADE');
    await db.close();
  });
  await initializeDatabase(db);
  const installation = await loadInstallation(resolve('tests/fixtures/installed-ontology/installation.json'));
  const document = installation.model.document;
  const bindings = installation.assemble(db);
  const metadata = new Metadata(db, document.id);
  await setGrants(db, 'publisher', [{resource: document.id, permission: 'manage_definition'}]);
  const model = await metadata.publish(document, bindings, await Access.load(db, {owner: 'publisher', scopes: []}));

  const issuer = 'https://query-usage.test', audience = 'query-usage-fixture';
  const { privateKey, publicKey } = await generateKeyPair('EdDSA');
  const verify = jwtVerifier(issuer, audience, async () => publicKey);
  const token = (sub: string, tenant: string) => new SignJWT({tenant_id: tenant, scope: 'tasks:read tasks:write ontology:read ontology:write'})
    .setProtectedHeader({alg: 'EdDSA'}).setIssuer(issuer).setAudience(audience).setSubject(sub)
    .setIssuedAt().setExpirationTime('5m').sign(privateKey);
  const [ownerToken, sameTenantToken, foreignToken] = await Promise.all([
    token('fixture-actor', 'fixture-home-tenant'), token('different-actor', 'fixture-home-tenant'),
    token('fixture-actor', 'fixture-foreign-tenant'),
  ]);
  const owner = await verify(ownerToken);
  for (const bearer of [ownerToken, sameTenantToken, foreignToken]) {
    const principal = await verify(bearer);
    await setGrants(db, principal.owner, businessGrants(model));
    await new Objects(db, model, await Access.load(db, principal)).create({type: 'TestRecord', id: 'fixture-row'}, {
      id: 'fixture-row', name: principal.owner === owner.owner ? 'fixture-private-result' : 'fixture-decoy', state: 'open',
    });
  }

  const binary = process.env.EIGOS_KERNEL_BIN;
  const native = binary ? await KernelClient.start(binary, {EIGOS_KERNEL_POLL_MS: '0'}) : undefined;
  if (native) {
    t.after(() => native.stop());
    await native.load(db, model, url);
  }
  let kernelRequests = 0;
  const kernelLink = createServer(async (req, res) => {
    if (req.url === '/health') {
      res.end(JSON.stringify({
        loaded: true,
        projection: model.projection,
        release: model.release,
        definitionDigest: model.digest,
        protocol: 4,
        hydrate: true,
      }));
      return;
    }
    assert.equal(req.url, '/query');
    kernelRequests++;
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(Buffer.from(chunk));
    if (native && kernelRequests === 1) {
      const response = await fetch(native.url + '/query', {method: 'POST', body: Buffer.concat(chunks),
        headers: {'Content-Type': 'application/json', Authorization: 'Bearer ' + native.authToken}});
      res.writeHead(response.status).end(await response.text());
    } else {
      res.writeHead(422).end();
    }
  }).listen(0, '127.0.0.1');
  t.after(() => new Promise<void>((done, reject) => kernelLink.close(error => error ? reject(error) : done())));
  const previousEnv = { ...process.env };
  t.after(() => {
    for (const key of ['FOUNDRY_KERNEL', 'FOUNDRY_KERNEL_URL', 'FOUNDRY_QUERY_USAGE_RECEIPTS']) {
      if (previousEnv[key] === undefined) delete process.env[key];
      else process.env[key] = previousEnv[key];
    }
    return defaultKernels().stop();
  });
  process.env.FOUNDRY_KERNEL = 'route';
  process.env.FOUNDRY_KERNEL_URL = await loopback(kernelLink);
  process.env.FOUNDRY_QUERY_USAGE_RECEIPTS = 'true';
  assert(await defaultKernels().kernelFor(db, model, true));
  const config = readConfig({DATABASE_URL: url, EIGOS_AUTH_MODE: 'jwt', OAUTH_ISSUER: issuer,
    OAUTH_AUDIENCE: audience, OAUTH_JWKS_URL: issuer + '/keys', EIGOS_METRICS_ENABLED: 'true'});
  const host = createHostApp(config, db, bindings, document.id, verify, undefined, {licenseGate: false, warmKernel: false});
  const server = host.app.listen(0, '127.0.0.1');
  t.after(() => new Promise<void>((done, reject) => server.close(error => error ? reject(error) : done())));
  const base = await loopback(server);
  const api = (path: string, body?: unknown, bearer = ownerToken) => fetch(base + path, {
    method: body ? 'POST' : 'GET', body: body ? JSON.stringify(body) : undefined,
    headers: {Authorization: 'Bearer ' + bearer, 'Content-Type': 'application/json'},
  });
  const original = {requestId: 'fixture-request', message: 'Read an authorized test record'};
  const submit = await api('/tasks', original);
  assert.equal(submit.status, 200);
  const { id: taskId } = await submit.json();
  const query = {type: 'TestRecord', where: {id: 'fixture-row'}, orderBy: [{property: 'id'}], limit: 1};
  for (const bearer of [sameTenantToken, foreignToken]) {
    assert.equal((await api('/ontology/query', {taskId, query}, bearer)).status, 404);
    assert.equal((await api('/tasks/' + taskId, undefined, bearer)).status, 404);
  }
  const graphState = async () => (await db.query(`SELECT
    (SELECT jsonb_agg(to_jsonb(o) ORDER BY o.owner) FROM ${db.schema}.objects o) AS objects,
    (SELECT count(*) FROM ${db.schema}.actions) AS actions,
    (SELECT count(*) FROM ${db.schema}.change_commits) AS commits`)).rows[0];
  const before = await graphState();
  const readReceipts = async () => (await db.query(`SELECT * FROM ${db.schema}.query_usage_v1 ORDER BY started_at`)).rows;
  assert.deepEqual(await readReceipts(), []);

  const counts: number[] = [];
  let currentCount: number | undefined, lostAcks = 0, lostBeforeCommit = 0;
  const originalQuery = db.query.bind(db);
  db.query = async <T extends QueryResultRow>(sql: string, values?: unknown[], client?: Sql) => {
    if (sql.startsWith(`UPDATE ${db.schema}.query_usage_v1 SET measured`) && currentCount !== undefined) {
      counts.push(currentCount);
      currentCount = undefined;
      if (counts.length === 3) {
        lostBeforeCommit++;
        throw new Error('synthetic seal interruption before commit');
      }
      const result = await originalQuery<T>(sql, values, client);
      if (counts.length === 1) {
        lostAcks++;
        throw new Error('synthetic lost acknowledgement after commit');
      }
      return result;
    }
    if (currentCount !== undefined) currentCount++;
    const result = await originalQuery<T>(sql, values, client);
    if (sql.startsWith(`INSERT INTO ${db.schema}.query_usage_v1`) && result.rowCount) currentCount = 0;
    return result;
  };

  let claimed: Task | undefined, runId: string | undefined;
  const log = console.info.bind(console);
  t.mock.method(console, 'info', (line: string) => {
    if (line.startsWith('{"event":"worker_claim"')) {
      const event = JSON.parse(line);
      if (event.taskId === taskId) runId = event.workerRunId;
    }
    log(line);
  });
  const driver: AgentDriver = {model: 'query-usage-fixture', async run(_prompt, tools) {
    claimed = currentTaskExecution.getStore()?.task;
    const invoke = tools.get('query_ontology')!.invoke;
    // Discard the first tool reply and deliberately invoke the same query again.
    await invoke({queries: [query]});
    const pages = await invoke({queries: [query]}) as {items: {properties: {name: string}}[]}[];
    assert.deepEqual(pages.map(page => page.items.map(item => item.properties.name)), [['fixture-private-result']]);
    process.env.FOUNDRY_KERNEL = 'off';
    await assert.rejects(invoke({queries: [query]}), /synthetic seal interruption/);
    assert.equal(kernelRequests, 2);
    await tools.get('complete_with_object_set')!.invoke({set: {op: 'refs', objects: [{type: 'TestRecord', id: 'fixture-row'}]}, limit: 1});
  }};
  const worker = new Worker(host.tasks, new OntologyAgent(db, metadata, host.tasks, bindings, driver));
  assert.equal(await worker.runOne(), true);
  assert.equal(lostAcks, 1);
  assert.equal(lostBeforeCommit, 1);
  const completed = await api('/tasks/' + taskId);
  assert.equal(completed.status, 200);
  const task = await completed.json();
  assert.equal(task.id, taskId);
  assert.equal(task.state, 'completed');
  assert.equal(task.result.items[0].properties.name, 'fixture-private-result');
  assert.equal((await (await api('/tasks', original)).json()).id, taskId);
  assert.equal(await worker.runOne(), false);
  assert.deepEqual(await graphState(), before);

  db.query = originalQuery;
  const receipts = await readReceipts();
  assert.equal(receipts.length, 3);
  assert.equal(new Set(receipts.map(row => row.operation_id)).size, 3);
  assert.equal(new Set(receipts.map(row => row.fingerprint)).size, 1);
  const installationId = (await db.query(`SELECT id FROM ${db.schema}.storage_identity`)).rows[0]!.id;
  assert(runId && claimed);
  const workerRunId = runId;
  for (const row of receipts) {
    assert.deepEqual([row.task_id, row.worker_run_id, row.actor_owner, row.release, row.projection, row.storage_id, row.logical_requests],
      [taskId, runId, owner.owner, model.release, model.projection, installationId, 1]);
  }
  const [first, second, unknown] = receipts;
  assert(first && second && unknown);
  assert.deepEqual(first.measured.kernelRoutes, {served: native ? 1 : 0, fallback: native ? 0 : 1, error: 0});
  assert.deepEqual(second.measured.kernelRoutes, {served: 0, fallback: 1, error: 0});
  for (const [index, row] of [first, second].entries()) {
    assert.equal(row.measured.outcome, 'returned');
    assert.equal(row.measured.databaseCalls, counts[index]);
    assert(row.measured.databaseCalls > 0);
    assert(row.measured.databaseRoundTripMs > 0);
  }
  assert(counts[2]! > 0);
  assert.equal(unknown.measured, null);
  assert.equal(unknown.finished_at, null);
  t.diagnostic(JSON.stringify({
    native: Boolean(native), completed: [first.measured, second.measured],
    unresolved: {logicalRequests: unknown.logical_requests, measured: unknown.measured},
  }));
  const operation = (row: typeof first) => ({
    id: row.operation_id, taskId, workerRunId, actorOwner: owner.owner, release: model.release,
    projection: model.projection, fingerprint: row.fingerprint,
  });
  await Promise.all([
    sealQueryUsage(db, operation(first), first.measured),
    sealQueryUsage(db, operation(first), first.measured),
  ]);
  await assert.rejects(sealQueryUsage(db, {...operation(first), fingerprint: 'different'}, first.measured), /conflicts/);
  await assert.rejects(sealQueryUsage(db, operation(first), {...first.measured, databaseCalls: 0}), /conflicts/);
  await assert.rejects(beginQueryUsage(db, operation(first), claimed), /already completed/);
  await assert.rejects(beginQueryUsage(db, operation(unknown), claimed), /outcome is unknown/);
  await assert.rejects(beginQueryUsage(db, {...operation(first), fingerprint: 'different'}, claimed), /different input/);
  await assert.rejects(beginQueryUsage(db, {...operation(first), actorOwner: (await verify(foreignToken)).owner}, claimed), /not be admitted/);
  assert.deepEqual(await readReceipts(), receipts);
  const metrics = await api('/metrics');
  assert.equal(metrics.status, 200);
  const body = await metrics.text();
  assert.match(body, /kernel_fallbacks_total/);
  const sensitive = [taskId, runId, owner.owner, model.release, model.projection, installationId, original.requestId,
    'fixture-home-tenant', 'fixture-actor', 'fixture-row', 'fixture-private-result', first.operation_id, first.fingerprint];
  for (const value of sensitive) assert(!body.includes(value), 'raw Prometheus exposition contains scoped data');
  for (const value of [original.requestId, 'fixture-home-tenant', 'fixture-actor', 'fixture-row', 'fixture-private-result']) {
    assert(!JSON.stringify(receipts).includes(value), 'receipt contains unneeded source data');
  }
});
