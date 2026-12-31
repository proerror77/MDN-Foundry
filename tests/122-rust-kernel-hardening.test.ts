import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { InvalidInput, type Principal } from '../packages/core/identity.js';
import { Ontology } from '../packages/ontology/model.js';
import { scenarioInterface, scenarioObjectType, scenarioReviewDefinitions } from '../packages/ontology/scenario-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { evaluateWithKernel, KernelClient } from '../packages/runtime/kernel/client.js';
import { compileSet } from '../packages/runtime/kernel/plan.js';
import { KernelRegistry } from '../packages/runtime/kernel/registry.js';
import { Metadata, PublishedOntology } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { executeOntologySql } from '../packages/runtime/ontology-sql.js';
import { installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { initializeTimeSeries } from '../packages/runtime/time-series-sync.js';

function resolveKernelBinary(): string | undefined {
  for (const key of ['FOUNDRY_KERNEL_BIN', 'MDN_FOUNDRY_KERNEL_BIN', 'EIGOS_KERNEL_BIN']) {
    const val = process.env[key];
    if (val && existsSync(val)) return val;
  }
  const debug = resolve('kernel/target/debug/eigos-kernel');
  if (existsSync(debug)) return debug;
  const release = resolve('kernel/target/release/eigos-kernel');
  if (existsSync(release)) return release;
  return undefined;
}

function makeDoc(id: string, version = '1'): OntologyDocument {
  return new Ontology({
    id,
    version,
    interfaceTypes: [
      scenarioInterface,
      {
        apiName: 'TaggedView',
        description: 'Compartment-classified interface view',
        classification: { sensitivity: 'PUBLIC', compartments: ['VIEW_COMP'] },
        properties: {
          id: { description: 'Identifier', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          restrictedField: {
            description: 'Compartment-classified interface field',
            schema: { type: 'string' },
            required: false,
            classification: { sensitivity: 'PUBLIC', compartments: ['FIELD_COMP'] },
          },
        },
        optionalProperties: ['restrictedField'],
        links: {},
        actions: {},
      },
    ],
    dataSources: [],
    functionTypes: [],
    objectTypes: [
      {
        apiName: 'Node',
        displayName: 'Node',
        description: 'Generic graph node',
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {},
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          score: { description: 'Score', schema: { type: 'integer' }, required: false },
        },
      },
      {
        apiName: 'ClassifiedDoc',
        displayName: 'ClassifiedDoc',
        description: 'Row-classified document for CBAC verification',
        primaryKey: 'id',
        titleProperty: 'title',
        classificationProperty: 'classification',
        interfaces: {
          TaggedView: {
            properties: { id: 'id', title: 'title', restrictedField: 'secretNote' },
            links: {},
            actions: {},
          },
        },
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          classification: {
            description: 'Row classification',
            schema: {
              type: 'object',
              properties: {
                sensitivity: { type: 'string' },
                compartments: { type: 'array', items: { type: 'string' } },
              },
            },
            required: false,
          },
          secretNote: {
            description: 'Compartment-classified stored field',
            schema: { type: 'string' },
            required: false,
            classification: { sensitivity: 'INTERNAL', compartments: ['TOP'] },
          },
        },
      },
      scenarioObjectType,
    ],
    linkTypes: [
      {
        apiName: 'Connects',
        description: 'Node to Node link',
        from: { type: 'Node', name: 'targets', cardinality: 'many' },
        to: { type: 'Node', name: 'sources', cardinality: 'many' },
      },
      {
        apiName: 'RestrictedLink',
        description: 'Compartment-classified link',
        classification: { sensitivity: 'PUBLIC', compartments: ['LINK_COMP'] },
        from: { type: 'Node', name: 'restrictedTargets', cardinality: 'many' },
        to: { type: 'Node', name: 'restrictedSources', cardinality: 'many' },
      },
    ],
    actionTypes: [...scenarioReviewDefinitions],
  }).document;
}

test('122a: KernelRegistry versioned keys, /health release+definitionDigest validation, and invalidateProjection()', async t => {
  let healthState: {
    loaded: boolean;
    projection?: string;
    release?: string;
    definitionDigest?: string;
  } = {
    loaded: true,
    projection: 'proj-1',
    release: 'rel-1',
    definitionDigest: 'dig-1',
  };
  let healthCalls = 0;
  const loadPayloads: Record<string, unknown>[] = [];

  const server = createServer((req, res) => {
    if (req.method === 'GET' && req.url === '/health') {
      healthCalls++;
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ status: 'ok', protocol: 4, hydrate: true, sql: true, ...healthState }));
      return;
    }
    if (req.method === 'POST' && req.url === '/load') {
      let body = '';
      req.on('data', chunk => { body += chunk; });
      req.on('end', () => {
        const parsed = JSON.parse(body) as Record<string, unknown>;
        loadPayloads.push(parsed);
        healthState = {
          loaded: true,
          projection: String(parsed.projection ?? ''),
          release: typeof parsed.release === 'string' ? parsed.release : undefined,
          definitionDigest: typeof parsed.definitionDigest === 'string' ? parsed.definitionDigest : undefined,
        };
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ objects: 0, edges: 0, bytes: 0, owners: 0, restored: false, elapsedMs: 1 }));
      });
      return;
    }
    res.writeHead(404);
    res.end();
  });
  await new Promise<void>(resolveListen => server.listen(0, '127.0.0.1', resolveListen));
  t.after(() => new Promise<void>(resolveClose => server.close(() => resolveClose())));
  const port = (server.address() as AddressInfo).port;
  const url = `http://127.0.0.1:${port}`;

  const docV1 = makeDoc('RegOps', '1');
  const docV2 = makeDoc('RegOps', '2');
  const modelV1 = new PublishedOntology(docV1, 'rel-1', 'proj-1', 'rt-1', { functions: {}, sources: {} });
  const modelV2SameProj = new PublishedOntology(docV2, 'rel-2', 'proj-1', 'rt-1', { functions: {}, sources: {} });
  // Match mock initial digest to modelV1.digest
  healthState.definitionDigest = modelV1.digest;

  const fakeDb = {
    schema: '"eigos_reg_test"',
    pool: { options: { connectionString: 'postgres://postgres:synthetic-only@127.0.0.1:5432/postgres' } },
  } as unknown as Database;

  const registry = new KernelRegistry(url, undefined, 2, 'postgres://postgres:synthetic-only@127.0.0.1:5432/postgres');

  // 1. Exact match on (loaded, projection, release, definitionDigest) skips /load.
  const c1 = await registry.kernelFor(fakeDb, modelV1, true);
  assert.ok(c1, 'matching remote kernel should become ready');
  assert.equal(loadPayloads.length, 0, 'exact release+digest match must reuse loaded remote kernel without /load');
  assert.equal(healthCalls, 1);

  // 2. In-place upgrade: SAME projection ('proj-1'), NEW release + digest MUST trigger /load with release & definitionDigest!
  const c2 = await registry.kernelFor(fakeDb, modelV2SameProj, true);
  assert.ok(c2, 'upgraded model should load cleanly');
  assert.equal(loadPayloads.length, 1, 'same projection with new release/digest must NOT reuse stale instance');
  assert.equal(loadPayloads[0]?.projection, 'proj-1');
  assert.equal(loadPayloads[0]?.release, 'rel-2');
  assert.equal(loadPayloads[0]?.definitionDigest, modelV2SameProj.digest);

  // 3. reload(db, model) still unconditionally reloads the versioned entry.
  await registry.reload(fakeDb, modelV2SameProj);
  assert.equal(loadPayloads.length, 2, 'explicit reload() must call /load again');

  // 4. invalidateProjection(db, projection) evicts matching projection so next kernelFor re-validates /health.
  const healthBeforeInvalidate = healthCalls;
  healthState = { loaded: true, projection: 'proj-1', release: 'rel-stale', definitionDigest: 'dig-stale' };
  // Before invalidation, cached instance is returned without re-checking /health.
  await registry.kernelFor(fakeDb, modelV2SameProj, true);
  assert.equal(healthCalls, healthBeforeInvalidate);
  // After invalidateProjection('proj-1'), next kernelFor sees stale remote health and reloads.
  registry.invalidateProjection(fakeDb, 'proj-1');
  await registry.kernelFor(fakeDb, modelV2SameProj, true);
  assert.ok(healthCalls > healthBeforeInvalidate, 'invalidateProjection must evict cached instance');
  assert.equal(loadPayloads.length, 3, 're-opened instance after invalidateProjection must reload mismatched remote kernel');

  // 5. invalidateProjection must only evict matching projection, leaving unrelated projections cached.
  const modelOther = new PublishedOntology(docV1, 'rel-1', 'proj-other', 'rt-1', { functions: {}, sources: {} });
  const multiRegistry = new KernelRegistry(undefined, '/nonexistent', 4, 'postgres://postgres:synthetic-only@127.0.0.1:5432/postgres');
  const instances = (multiRegistry as unknown as { instances: Map<string, { database: string; schema: string; projection: string; closed?: true }> }).instances;
  const dbConn = 'postgres://postgres:synthetic-only@127.0.0.1:5432/postgres';
  instances.set(JSON.stringify([dbConn, fakeDb.schema, 'proj-1', 'rel-1', modelV1.digest]), {
    database: dbConn, schema: fakeDb.schema, projection: 'proj-1',
  });
  instances.set(JSON.stringify([dbConn, fakeDb.schema, 'proj-1', 'rel-2', modelV2SameProj.digest]), {
    database: dbConn, schema: fakeDb.schema, projection: 'proj-1',
  });
  instances.set(JSON.stringify([dbConn, fakeDb.schema, 'proj-other', 'rel-1', modelOther.digest]), {
    database: dbConn, schema: fakeDb.schema, projection: 'proj-other',
  });
  multiRegistry.invalidateProjection(fakeDb, 'proj-1');
  assert.equal(instances.size, 1, 'invalidateProjection must evict all releases/digests of proj-1 and keep proj-other');
  assert.ok([...instances.keys()][0]?.includes('proj-other'));
});

test('122b: plan.ts CBAC alignment emits $compartments subset without modelClearance and enforces compartment markings', async t => {
  const url = process.env.EIGOS_TEST_DATABASE_URL;
  if (!url) {
    t.skip('EIGOS_TEST_DATABASE_URL is not set');
    return;
  }
  const schema = 'eigos_cbac_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema);
  t.after(async () => {
    try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); } finally { await db.close(); }
  });
  await initializeDatabase(db);

  const doc = makeDoc('CbacOps', '1');
  const metadata = new Metadata(db, doc.id);
  const runtime = assembleRuntime(db, new Ontology(doc).resolvedDocument.functionTypes, new Map(), new Map());
  await setGrants(db, 'pub', [{ resource: doc.id, permission: 'manage_definition' }]);
  const pub = await Access.load(db, { owner: 'pub', scopes: [] });
  const model = await metadata.publish(doc, runtime, pub);

  const grants = [
    { resource: doc.id, permission: 'view_definition' as const },
    { resource: `${doc.id}/object/Node`, permission: 'view_objects' as const },
    { resource: `${doc.id}/object/ClassifiedDoc`, permission: 'view_objects' as const },
    { resource: `${doc.id}/interface/TaggedView`, permission: 'view_definition' as const },
    { resource: `${doc.id}/link/RestrictedLink`, permission: 'view_definition' as const },
  ];
  await setGrants(db, 'user-no-marks', grants);
  await setGrants(db, 'user-nato', grants);
  await db.query(
    `INSERT INTO ${db.schema}.security_memberships(subject, kind, name)
     VALUES ('user-nato', 'marking', 'NATO'),
            ('user-nato', 'marking', 'TOP'),
            ('user-nato', 'marking', 'VIEW_COMP'),
            ('user-nato', 'marking', 'FIELD_COMP'),
            ('user-nato', 'marking', 'LINK_COMP')`,
  );

  const accessNone = await Access.load(db, { owner: 'user-no-marks', scopes: ['ontology:read'] }, undefined, [doc.id]);
  const graphNone = new Objects(db, model, accessNone);
  const accessNato = await Access.load(db, { owner: 'user-nato', scopes: ['ontology:read'] }, undefined, [doc.id]);
  const graphNato = new Objects(db, model, accessNato);

  // 1. Even WITHOUT modelClearance, rowPredicate MUST emit { op: 'subset', column: '$compartments', values: rule.markings }!
  const planNone = await compileSet(model, accessNone, graphNone, { op: 'query', query: { type: 'ClassifiedDoc' } }, undefined, { protocol: 4 });
  assert.ok(planNone, 'ClassifiedDoc scan must compile');
  assert.deepEqual(planNone.rows.ClassifiedDoc, { op: 'subset', column: '$compartments', values: [] });

  const planNato = await compileSet(model, accessNato, graphNato, { op: 'query', query: { type: 'ClassifiedDoc' } }, undefined, { protocol: 4 });
  assert.ok(planNato, 'ClassifiedDoc scan for NATO user must compile');
  assert.deepEqual(
    planNato.rows.ClassifiedDoc,
    { op: 'subset', column: '$compartments', values: ['FIELD_COMP', 'LINK_COMP', 'NATO', 'TOP', 'VIEW_COMP'] },
  );

  // 2. Property compartment check: secretNote (compartments=['TOP']) is hidden for user-no-marks and visible for user-nato.
  const filterHidden = await compileSet(
    model,
    accessNone,
    graphNone,
    { op: 'query', query: { type: 'ClassifiedDoc', where: { secretNote: 'alpha' } } },
    undefined,
    { protocol: 4 },
  );
  assert.ok(filterHidden);
  assert.equal(filterHidden.set.op, 'scan');
  assert.deepEqual((filterHidden.set as { filter?: unknown }).filter, { op: 'const', value: false });
  assert.equal(filterHidden.members.get('ClassifiedDoc')?.classifiedFields, undefined);

  const filterVisible = await compileSet(
    model,
    accessNato,
    graphNato,
    { op: 'query', query: { type: 'ClassifiedDoc', where: { secretNote: 'alpha' } } },
    undefined,
    { protocol: 4 },
  );
  assert.ok(filterVisible);
  assert.deepEqual((filterVisible.set as { filter?: unknown }).filter, { op: 'eq', column: 'secretNote', value: 'alpha' });
  assert.deepEqual(filterVisible.members.get('ClassifiedDoc')?.classifiedFields, [{ name: 'secretNote' }]);

  // 3. Interface compartment check: TaggedView (compartments=['VIEW_COMP']) yields empty set without VIEW_COMP.
  const viewDenied = await compileSet(
    model,
    accessNone,
    graphNone,
    { op: 'query', query: { type: 'TaggedView' } },
    undefined,
    { protocol: 4 },
  );
  assert.ok(viewDenied);
  assert.deepEqual(viewDenied.set, { op: 'empty' });

  const viewAllowed = await compileSet(
    model,
    accessNato,
    graphNato,
    { op: 'query', query: { type: 'TaggedView' } },
    undefined,
    { protocol: 4 },
  );
  assert.ok(viewAllowed);
  assert.equal(viewAllowed.set.op, 'scan');

  // 4. Link compartment check: RestrictedLink (compartments=['LINK_COMP']) produces empty traverse step without LINK_COMP.
  const linkDenied = await compileSet(
    model,
    accessNone,
    graphNone,
    { op: 'traverse', set: { op: 'query', query: { type: 'Node' } }, path: [{ link: 'restrictedTargets' }] },
    undefined,
    { protocol: 4 },
  );
  assert.ok(linkDenied);
  assert.equal(linkDenied.set.op, 'traverse');
  assert.deepEqual((linkDenied.set as { steps: unknown[][] }).steps, [[]]);

  const linkAllowed = await compileSet(
    model,
    accessNato,
    graphNato,
    { op: 'traverse', set: { op: 'query', query: { type: 'Node' } }, path: [{ link: 'restrictedTargets' }] },
    undefined,
    { protocol: 4 },
  );
  assert.ok(linkAllowed);
  assert.equal((linkAllowed.set as { steps: unknown[][] }).steps[0]?.length, 1);
});

async function spawnRawKernel(binary: string, env: Record<string, string>) {
  const childEnv: NodeJS.ProcessEnv = { ...process.env };
  for (const k of Object.keys(childEnv)) {
    if (k.startsWith('FOUNDRY_KERNEL_') || k.startsWith('MDN_FOUNDRY_KERNEL_') || k.startsWith('EIGOS_KERNEL_')) {
      delete childEnv[k];
    }
  }
  Object.assign(childEnv, env);
  const child = spawn(binary, [], { env: childEnv, stdio: ['ignore', 'pipe', 'inherit'] });
  const lines = createInterface({ input: child.stdout! });
  const port = await new Promise<number>((resolvePort, rejectPort) => {
    child.once('error', rejectPort);
    child.once('exit', (code, sig) => rejectPort(new Error(`kernel exited ${code ?? sig}`)));
    lines.once('line', line => {
      try {
        resolvePort((JSON.parse(line) as { port: number }).port);
      } catch (e) {
        rejectPort(e);
      }
    });
  });
  lines.close();
  const stop = async () => {
    if (child.exitCode !== null) return;
    const done = new Promise<void>(r => child.once('exit', () => r()));
    child.kill('SIGTERM');
    await done;
  };
  return { url: `http://127.0.0.1:${port}`, stop };
}

test('122c: Rust kernel binary env precedence (FOUNDRY_KERNEL_* > MDN_FOUNDRY_KERNEL_* > EIGOS_KERNEL_*), /health release+digest, and checkpoint invalidation', async t => {
  const binary = resolveKernelBinary();
  if (!binary) {
    t.skip('eigos-kernel binary is not built');
    return;
  }

  // 1. FOUNDRY_KERNEL_* beats MDN_FOUNDRY_KERNEL_* and EIGOS_KERNEL_*.
  const k1 = await spawnRawKernel(binary, {
    FOUNDRY_KERNEL_PORT: '0',
    MDN_FOUNDRY_KERNEL_PORT: '65535',
    EIGOS_KERNEL_PORT: '65535',
    FOUNDRY_KERNEL_AUTH_TOKEN: 'tok-foundry',
    MDN_FOUNDRY_KERNEL_AUTH_TOKEN: 'tok-mdn',
    EIGOS_KERNEL_AUTH_TOKEN: 'tok-eigos',
  });
  t.after(() => k1.stop());
  assert.equal((await fetch(`${k1.url}/health`, { headers: { authorization: 'Bearer tok-foundry' } })).status, 200);
  assert.equal((await fetch(`${k1.url}/health`, { headers: { authorization: 'Bearer tok-mdn' } })).status, 401);
  assert.equal((await fetch(`${k1.url}/health`, { headers: { authorization: 'Bearer tok-eigos' } })).status, 401);
  await k1.stop();

  // 2. MDN_FOUNDRY_KERNEL_* beats EIGOS_KERNEL_* when FOUNDRY_KERNEL_* is unset.
  const k2 = await spawnRawKernel(binary, {
    MDN_FOUNDRY_KERNEL_PORT: '0',
    EIGOS_KERNEL_PORT: '65535',
    MDN_FOUNDRY_KERNEL_AUTH_TOKEN: 'tok-mdn-only',
    EIGOS_KERNEL_AUTH_TOKEN: 'tok-eigos-low',
  });
  t.after(() => k2.stop());
  assert.equal((await fetch(`${k2.url}/health`, { headers: { authorization: 'Bearer tok-mdn-only' } })).status, 200);
  assert.equal((await fetch(`${k2.url}/health`, { headers: { authorization: 'Bearer tok-eigos-low' } })).status, 401);
  await k2.stop();

  // 3. KernelClient.start ignores conflicting FOUNDRY_KERNEL_PORT / MDN_FOUNDRY_KERNEL_PORT from parent env.
  const k3 = await KernelClient.start(binary, {
    FOUNDRY_KERNEL_PORT: '65535',
    MDN_FOUNDRY_KERNEL_PORT: '65535',
  });
  t.after(() => k3.stop());
  assert.equal((await k3.health()).loaded, false);
  await k3.stop();

  // 4. Live PG: /health returns release & definitionDigest; checkpoint validates release & definitionDigest.
  const dbUrl = process.env.EIGOS_TEST_DATABASE_URL;
  if (!dbUrl) return;
  const schema = 'eigos_ckpt_' + randomUUID().replaceAll('-', '');
  const db = new Database(dbUrl, schema);
  const dataDir = mkdtempSync(join(tmpdir(), 'foundry-kernel-ckpt-'));
  t.after(async () => {
    rmSync(dataDir, { recursive: true, force: true });
    try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); } finally { await db.close(); }
  });
  await initializeDatabase(db);

  const doc1 = makeDoc('CkptOps', '1');
  const doc2 = makeDoc('CkptOps', '2');
  const metadata = new Metadata(db, doc1.id);
  const runtime = assembleRuntime(db, new Ontology(doc1).resolvedDocument.functionTypes, new Map(), new Map());
  await setGrants(db, 'pub', [{ resource: doc1.id, permission: 'manage_definition' }]);
  const pub = await Access.load(db, { owner: 'pub', scopes: [] });
  const modelV1 = await metadata.publish(doc1, runtime, pub);

  const ka = await KernelClient.start(binary, { FOUNDRY_KERNEL_DATA: dataDir });
  t.after(() => ka.stop());
  const loaded1 = await ka.load(db, modelV1, dbUrl);
  assert.equal(loaded1.restored, false);
  const health1 = await ka.health();
  assert.equal(health1.loaded, true);
  assert.equal(health1.projection, modelV1.projection);
  assert.equal(health1.release, modelV1.release);
  assert.equal(health1.definitionDigest, modelV1.digest);
  await ka.checkpoint();
  await ka.stop();

  // Restart with same (projection, release, digest) -> restored: true.
  const kb = await KernelClient.start(binary, { FOUNDRY_KERNEL_DATA: dataDir });
  t.after(() => kb.stop());
  const loaded2 = await kb.load(db, modelV1, dbUrl);
  assert.equal(loaded2.restored, true, 'checkpoint with matching release+digest must restore');
  await kb.stop();

  // Restart with SAME projection but DIFFERENT release/digest (in-place upgrade!) -> restored: false.
  const modelV2SameProj = new PublishedOntology(doc2, 'rel-upgraded', modelV1.projection, modelV1.runtimeId, modelV1.bindings);
  const kc = await KernelClient.start(binary, { FOUNDRY_KERNEL_DATA: dataDir });
  t.after(() => kc.stop());
  const loaded3 = await kc.load(db, modelV2SameProj, dbUrl);
  assert.equal(loaded3.restored, false, 'checkpoint with mismatched release/digest MUST NOT restore');
  const health3 = await kc.health();
  assert.equal(health3.release, 'rel-upgraded');
  assert.equal(health3.definitionDigest, modelV2SameProj.digest);
  await kc.stop();
});

test('122d: End-to-end PG + Rust kernel hardening (SQL sandbox, edge scopes, Scenario precedence & link delta, TimeSeries LIMIT, RLS periodic sweep)', async t => {
  const binary = resolveKernelBinary();
  const dbUrl = process.env.EIGOS_TEST_DATABASE_URL;
  if (!binary || !dbUrl) {
    t.skip('requires built eigos-kernel binary and EIGOS_TEST_DATABASE_URL');
    return;
  }

  const schema = 'eigos_hard_' + randomUUID().replaceAll('-', '');
  const rlsRole = 'rls_kern_' + randomUUID().replaceAll('-', '').slice(0, 14);
  const db = new Database(dbUrl, schema);
  t.after(async () => {
    try {
      await db.query(
        `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1 AND pid <> pg_backend_pid()`,
        [rlsRole],
      ).catch(() => {});
      await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`);
      await db.query(`DROP ROLE IF EXISTS "${rlsRole}"`);
    } finally {
      await db.close();
    }
  });
  await initializeDatabase(db);
  await initializeTimeSeries(db);

  const doc = makeDoc('HardOps', '1');
  const metadata = new Metadata(db, doc.id);
  const runtime = assembleRuntime(db, new Ontology(doc).resolvedDocument.functionTypes, new Map(), new Map());
  await setGrants(db, 'pub', [{ resource: doc.id, permission: 'manage_definition' }]);
  const pub = await Access.load(db, { owner: 'pub', scopes: [] });
  const model = await metadata.publish(doc, runtime, pub);

  const grants = [
    { resource: doc.id, permission: 'view_definition' as const },
    { resource: `${doc.id}/object/Node`, permission: 'view_objects' as const },
    { resource: `${doc.id}/object/ClassifiedDoc`, permission: 'view_objects' as const },
    { resource: `${doc.id}/object/OntologyScenario`, permission: 'view_objects' as const },
    { resource: `${doc.id}/link/Connects`, permission: 'view_definition' as const },
  ];
  await setGrants(db, 'alice', grants);

  // Enroll alice into org:alpha (first) and org:beta (second) so org:alpha shadows org:beta.
  await db.query(
    `INSERT INTO ${db.schema}.organizations(id, display_name, status, created_by)
     VALUES ('alpha', 'Alpha', 'active', 'pub'), ('beta', 'Beta', 'active', 'pub')`,
  );
  await db.query(
    `INSERT INTO ${db.schema}.organization_members(organization_id, member_owner, role, added_by)
     VALUES ('alpha', 'alice', 'admin', 'pub'), ('beta', 'alice', 'admin', 'pub')`,
  );

  const alicePrincipal: Principal = { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] };
  const aliceAccess = await Access.load(db, alicePrincipal, undefined, [doc.id]);
  const aliceObjects = new Objects(db, model, aliceAccess);

  // Seed objects across scopes:
  // - dup-1 in BOTH alice (private, score=100) and org:alpha (score=50)
  // - shared-tgt in BOTH org:alpha (score=10) and org:beta (score=20), plus beta-only in org:beta
  // - src-1 in alice, live-a & live-b in alice for Scenario link delta tests
  await aliceObjects.create({ type: 'Node', id: 'dup-1' }, { id: 'dup-1', name: 'OrgAlpha-Dup', score: 50 }, { scope: 'org:alpha' });
  await aliceObjects.create({ type: 'Node', id: 'dup-1' }, { id: 'dup-1', name: 'Private-Dup', score: 100 });
  await aliceObjects.create({ type: 'Node', id: 'src-1' }, { id: 'src-1', name: 'Source', score: 1 });
  await aliceObjects.create({ type: 'Node', id: 'shared-tgt' }, { id: 'shared-tgt', name: 'OrgAlpha-Shared', score: 10 }, { scope: 'org:alpha' });
  await aliceObjects.create({ type: 'Node', id: 'shared-tgt' }, { id: 'shared-tgt', name: 'OrgBeta-Shared', score: 20 }, { scope: 'org:beta' });
  await aliceObjects.create({ type: 'Node', id: 'beta-only' }, { id: 'beta-only', name: 'OrgBeta-Only', score: 77 }, { scope: 'org:beta' });
  await aliceObjects.create({ type: 'Node', id: 'live-a' }, { id: 'live-a', name: 'LiveA', score: 1 });
  await aliceObjects.create({ type: 'Node', id: 'live-b' }, { id: 'live-b', name: 'LiveB', score: 2 });
  await aliceObjects.create({ type: 'Node', id: 'live-c' }, { id: 'live-c', name: 'LiveC', score: 3 });

  // Live link live-a -> live-b (for remove-then-readd Scenario test)
  await aliceObjects.link({ type: 'Connects', from: { type: 'Node', id: 'live-a' }, to: { type: 'Node', id: 'live-b' } });

  // Cross-scope links with explicit from_scope / to_scope:
  // - src-1 (alice) -> shared-tgt (org:beta): MUST NOT match visible org:alpha shared-tgt!
  // - src-1 (alice) -> beta-only (org:beta): MUST match org:beta's beta-only!
  await db.query(
    `INSERT INTO ${db.schema}.links(owner, projection, type, from_type, from_id, to_type, to_id, single_from, single_to, from_scope, to_scope)
     VALUES ('alice', $1, 'Connects', 'Node', 'src-1', 'Node', 'shared-tgt', false, false, 'alice', 'org:beta'),
            ('alice', $1, 'Connects', 'Node', 'src-1', 'Node', 'beta-only', false, false, 'alice', 'org:beta')`,
    [model.projection],
  );

  // Seed time-series points: 5 outside bbox then 5 inside bbox across two 1h buckets.
  const baseMs = Math.floor(Date.UTC(2026, 5, 1, 0, 0, 0) / 3_600_000) * 3_600_000;
  for (let i = 0; i < 10; i++) {
    const inside = i >= 5;
    const ts = new Date(baseMs + i * 60_000).toISOString();
    await db.query(
      `INSERT INTO ${db.schema}.time_series_points(owner, projection, sync, series_id, ts, value_num, lat, lng, crs, observed_at)
       VALUES ('alice', $1, 'sync-geo', 's1', $2::timestamptz, $3, $4, $5, 'WGS84', $2::timestamptz)`,
      [model.projection, ts, i + 1, inside ? 35.1 : 0.0, inside ? 125.1 : 0.0],
    );
  }
  for (let i = 0; i < 10; i++) {
    const ts = new Date(baseMs + (i < 5 ? i * 60_000 : 3_600_000 + (i - 5) * 60_000)).toISOString();
    await db.query(
      `INSERT INTO ${db.schema}.time_series_points(owner, projection, sync, series_id, ts, value_num, lat, lng, crs, observed_at)
       VALUES ('alice', $1, 'sync-win', 's2', $2::timestamptz, 10.0, 35.1, 125.1, 'WGS84', $2::timestamptz)`,
      [model.projection, ts],
    );
  }

  const kernel = await KernelClient.start(binary);
  t.after(() => kernel.stop());
  await kernel.load(db, model, dbUrl);

  // --- 1. DataFusion SQL Sandbox Hardening ---
  for (const badSql of [
    'SELECT * FROM range(1, 5)',
    'SELECT * FROM generate_series(1, 5)',
    `SELECT * FROM 'file:///etc/passwd'`,
  ]) {
    await assert.rejects(
      () => kernel.sqlQuery({
        owner: 'alice',
        scopes: ['alice'],
        sql: badSql,
        parameters: {},
        objectTypes: [],
        interfaces: [],
        linkTypes: [],
        members: [],
        rows: {},
        derived: {},
        projection: model.projection,
      }),
      (err: unknown) => err instanceof InvalidInput,
      `DataFusion sandbox must reject ${badSql} with 400 InvalidInput`,
    );
  }

  // --- 2. Edge Endpoint Scopes (from_scope/to_scope) in Ontology SQL ---
  const sqlLinks = await executeOntologySql({
    db,
    model,
    access: aliceAccess,
    graph: aliceObjects,
    kernel,
    query: `SELECT "from_id", "to_id" FROM "links"."Connects" WHERE "from_id" = 'src-1' ORDER BY "to_id"`,
  });
  assert.deepEqual(
    sqlLinks.rows,
    [{ from_id: 'src-1', to_id: 'beta-only' }],
    'Ontology SQL link view must match (to_id, to_scope) and NOT collide org:beta edge with shadowing org:alpha object',
  );

  // --- 3. Scenario Overlay Precedence & Link Delta Filter ---
  const scenarios = new Scenarios(db);
  const scn = await scenarios.create(aliceAccess, model, { requestId: 'scn-hard-1', name: 'Hardening Scenario' });
  const scnModel = await scenarios.view(aliceAccess, model, scn.id);
  const scnObjects = new Objects(db, scnModel, aliceAccess);

  // 3a. Delete alice's private dup-1 in Scenario -> MUST reveal org:alpha's dup-1 (score=50), matching PG reference!
  await scnObjects.remove({ type: 'Node', id: 'dup-1' }, 1);

  // 3b. Link delta: add-then-remove (live-a -> live-c: not in live, added then removed)
  //     and remove-then-readd (live-a -> live-b: in live, removed then re-added).
  await scnObjects.link({ type: 'Connects', from: { type: 'Node', id: 'live-a' }, to: { type: 'Node', id: 'live-c' } });
  await scnObjects.unlink({ type: 'Connects', from: { type: 'Node', id: 'live-a' }, to: { type: 'Node', id: 'live-c' } });
  await scnObjects.unlink({ type: 'Connects', from: { type: 'Node', id: 'live-a' }, to: { type: 'Node', id: 'live-b' } });
  await scnObjects.link({ type: 'Connects', from: { type: 'Node', id: 'live-a' }, to: { type: 'Node', id: 'live-b' } });

  const scnDupRes = await evaluateWithKernel(kernel, scnModel, aliceAccess, scnObjects, {
    set: { op: 'query', query: { type: 'Node', where: { id: 'dup-1' } } },
    limit: 10,
  });
  assert.ok(scnDupRes, 'Scenario query must be served by kernel');
  assert.equal(scnDupRes.total, 1, 'Deleting private override in Scenario must reveal org:alpha row');
  assert.equal(scnDupRes.items[0]?.properties.name, 'OrgAlpha-Dup');
  assert.equal(scnDupRes.items[0]?.properties.score, 50);

  // Verify Scenario link delta via SQL link view (live-a -> live-b present; live-a -> live-c absent)
  const scnLinksSql = await executeOntologySql({
    db,
    model: scnModel,
    access: aliceAccess,
    graph: scnObjects,
    kernel,
    query: `SELECT "from_id", "to_id" FROM "links"."Connects" WHERE "from_id" = 'live-a' ORDER BY "to_id"`,
  });
  assert.deepEqual(
    scnLinksSql.rows,
    [{ from_id: 'live-a', to_id: 'live-b' }],
    'Scenario link overlay must preserve remove-then-readd (live-b) and exclude add-then-remove (live-c)',
  );

  // --- 4. Time-Series LIMIT Order (after spatial filter and windowing) ---
  const tsSpatial = await kernel.queryTimeSeries({
    owner: 'alice',
    projection: model.projection,
    sync: 'sync-geo',
    seriesId: 's1',
    limit: 3,
    spatialFilter: { op: 'withinBBox', crs: 'WGS84', minLat: 35.0, minLng: 125.0, maxLat: 36.0, maxLng: 126.0 },
  });
  assert.ok(tsSpatial?.points);
  assert.equal(tsSpatial.points.length, 3, 'LIMIT must run AFTER spatial filter, returning 3 matching points');
  assert.deepEqual(tsSpatial.points.map(p => p.value), [6, 7, 8]);

  const tsWindow = await kernel.queryTimeSeries({
    owner: 'alice',
    projection: model.projection,
    sync: 'sync-win',
    seriesId: 's2',
    limit: 1,
    window: { kind: 'tumbling', sizeMs: 3_600_000, aggregate: 'count' },
  });
  assert.ok(tsWindow?.buckets);
  assert.equal(tsWindow.buckets.length, 1, 'LIMIT must run AFTER windowing');
  assert.equal(tsWindow.buckets[0]?.count, 5, 'First bucket must aggregate all 5 points before limiting buckets to 1');

  await kernel.stop();

  // --- 5. RLS Periodic Sweep (`rls_restricted == true`) ---
  await installOwnerIsolation(db);
  await db.query(`CREATE ROLE "${rlsRole}" LOGIN PASSWORD 'rls-kern-pw' NOSUPERUSER NOBYPASSRLS`);
  await db.query(`
    GRANT USAGE ON SCHEMA ${db.schema} TO "${rlsRole}";
    GRANT SELECT ON ALL TABLES IN SCHEMA ${db.schema} TO "${rlsRole}";
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${db.schema} TO "${rlsRole}";
  `);
  const rlsUrl = new URL(dbUrl);
  rlsUrl.username = rlsRole;
  rlsUrl.password = 'rls-kern-pw';

  const rlsKernel = await KernelClient.start(binary, { FOUNDRY_KERNEL_POLL_MS: '50' });
  t.after(() => rlsKernel.stop());
  await rlsKernel.load(db, model, rlsUrl.href);

  // Trigger lazy scope load for alice under rls_restricted == true
  const initialRes = await evaluateWithKernel(rlsKernel, model, aliceAccess, aliceObjects, {
    set: { op: 'query', query: { type: 'Node', where: { id: 'rls-sweep-new' } } },
    limit: 10,
  });
  assert.ok(initialRes);
  assert.equal(initialRes.total, 0);

  // Record alice's position BEFORE committing a new object so the 50ms periodic sweep cannot race ahead of beforePos.
  const beforePos = (await rlsKernel.positions()).alice ?? 0;

  // Commit a new object for alice directly into PG while rlsKernel is running
  await aliceObjects.create({ type: 'Node', id: 'rls-sweep-new' }, { id: 'rls-sweep-new', name: 'SweptUnderRLS', score: 42 });

  // Poll /positions (without sending a query with minCommit!) until background RLS periodic sweep catches up!
  let caughtUp = false;
  const deadline = Date.now() + 5000;
  while (Date.now() < deadline) {
    const pos = await rlsKernel.positions();
    if ((pos.alice ?? 0) > beforePos) {
      caughtUp = true;
      break;
    }
    await delay(50);
  }
  assert.equal(caughtUp, true, 'Background RLS periodic sweep must advance alice position under rls_restricted=true');

  // Verify the kernel answers from its swept snapshot even with minCommit=0 (no on-demand catch_up!)
  const planSweep = await compileSet(
    model,
    aliceAccess,
    aliceObjects,
    { op: 'query', query: { type: 'Node', where: { id: 'rls-sweep-new' } } },
    undefined,
    { protocol: 4 },
  );
  assert.ok(planSweep);
  const pageAfterSweep = await rlsKernel.page('alice', planSweep, 0, 10, {
    projection: model.projection,
    minCommit: 0,
    scopes: ['alice'],
  }, true);
  assert.ok(pageAfterSweep);
  assert.equal(pageAfterSweep.total, 1, 'Background RLS periodic sweep must make new commits visible without minCommit');
  assert.equal(pageAfterSweep.hydrated?.[0]?.properties.name, 'SweptUnderRLS');
  await rlsKernel.stop();
});
