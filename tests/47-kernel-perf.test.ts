import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { test } from 'node:test';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { scenarioInterface, scenarioObjectType, scenarioReviewDefinitions } from '../packages/ontology/scenario-definition.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import {
  aggregateWithKernel, evaluateWithKernel, KernelClient, KernelFailed,
} from '../packages/runtime/kernel/client.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { ObjectSets, type SetExpression } from '../packages/runtime/object-sets.js';
import { Objects, querySchema } from '../packages/runtime/objects.js';
import { Scenarios } from '../packages/runtime/scenarios.js';

function resolveKernelBinary(): string | undefined {
  if (process.env.EIGOS_KERNEL_BIN && existsSync(process.env.EIGOS_KERNEL_BIN)) return process.env.EIGOS_KERNEL_BIN;
  const release = resolve('kernel/target/release/eigos-kernel');
  if (existsSync(release)) return release;
  const debug = resolve('kernel/target/debug/eigos-kernel');
  if (existsSync(debug)) return debug;
  return undefined;
}

const binary = resolveKernelBinary();

const classificationSchema = {
  type: 'object',
  properties: {
    sensitivity: { type: 'string', enum: ['PUBLIC', 'INTERNAL', 'CONFIDENTIAL', 'RESTRICTED'] },
    compartments: { type: 'array', items: { type: 'string' } },
  },
  required: ['sensitivity'],
};

const fixtureDocument: OntologyDocument = new Ontology({
  id: 'KernelPerfFixture',
  version: '1',
  interfaceTypes: [scenarioInterface],
  dataSources: [],
  functionTypes: [],
  objectTypes: [
    {
      apiName: 'Item',
      displayName: 'Item',
      description: 'Synthetic item for kernel partitioning, delta, scenario, and shadow verification',
      primaryKey: 'id',
      titleProperty: 'id',
      classificationProperty: 'cls',
      interfaces: {},
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: false },
        category: { description: 'Category', schema: { type: 'string' }, required: false },
        score: { description: 'Score', schema: { type: 'integer' }, required: false },
        ratio: { description: 'Ratio', schema: { type: 'number' }, required: false },
        active: { description: 'Active', schema: { type: 'boolean' }, required: false },
        tags: { description: 'Tags', schema: { type: 'array', items: { type: 'string' } }, required: false },
        cls: { description: 'Classification', schema: classificationSchema, required: false },
        endpointCount: {
          description: 'Derived count of linked endpoints',
          schema: { type: 'integer' },
          required: false,
          derived: { op: 'linked', path: [{ link: 'endpoints' }], aggregate: 'count' },
        },
        weightedScore: {
          description: 'Derived arithmetic score',
          schema: { type: 'integer' },
          required: false,
          derived: { op: 'multiply', left: { op: 'property', property: 'score' }, right: { op: 'literal', value: 2 } },
        },
      },
    },
    {
      apiName: 'Endpoint',
      displayName: 'Endpoint',
      description: 'Linked target endpoint',
      primaryKey: 'id',
      titleProperty: 'name',
      interfaces: {},
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: true },
        weight: { description: 'Weight', schema: { type: 'integer' }, required: false },
      },
    },
    scenarioObjectType,
  ],
  actionTypes: scenarioReviewDefinitions,
  linkTypes: [
    {
      apiName: 'ItemPrimaryEndpoint',
      description: 'Single-from link for scenario replacement testing',
      from: { type: 'Item', name: 'primaryEndpoint', cardinality: 'one' },
      to: { type: 'Endpoint', name: 'primaryItems', cardinality: 'many' },
    },
    {
      apiName: 'ItemEndpoints',
      description: 'Many-to-many link for traversal and derived aggregation',
      from: { type: 'Item', name: 'endpoints', cardinality: 'many' },
      to: { type: 'Endpoint', name: 'items', cardinality: 'many' },
    },
  ],
}).document;

async function createFixture() {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');
  const schema = 'eigos_kperf_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema);
  const close = async () => {
    try { await db.query('DROP SCHEMA IF EXISTS ' + db.schema + ' CASCADE'); }
    finally { await db.close(); }
  };
  try {
    await initializeDatabase(db);
    const metadata = new Metadata(db, fixtureDocument.id);
    const capabilities = assembleRuntime(db, new Ontology(fixtureDocument).resolvedDocument.functionTypes, new Map(), new Map());
    await setGrants(db, 'kperf-publisher', [{ resource: fixtureDocument.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'kperf-publisher', scopes: [] });
    const model = await metadata.publish(fixtureDocument, capabilities, publisher);
    const grantOwner = async (owner: string) => {
      await setGrants(db, owner, businessGrants(model));
      await db.query(
        `INSERT INTO ${db.schema}.security_memberships(subject, kind, name)
         VALUES ($1, 'marking', 'T-COMP'), ($1, 'marking', 'A'), ($1, 'marking', 'B')
         ON CONFLICT DO NOTHING`,
        [owner],
      );
      const principal = { owner, scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] };
      return { principal, loadAccess: () => Access.load(db, principal) };
    };
    return { url, db, model, grantOwner, close };
  } catch (error) {
    await close();
    throw error;
  }
}

function median(values: number[]) {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.floor(sorted.length / 2)] ?? 0;
}

test('multi-owner partitioning isolates tenants and keeps target-owner latency unaffected by heavy tenant data', { skip: !binary }, async () => {
  const f = await createFixture();
  let kernelBaseline: KernelClient | undefined;
  let kernelLoaded: KernelClient | undefined;
  try {
    const target = await f.grantOwner('owner-target');
    const heavy = await f.grantOwner('owner-heavy');
    await f.db.query(
      `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
       VALUES ('owner-heavy', 'marking', 'HEAVY-ONLY')
       ON CONFLICT DO NOTHING`,
    );
    const targetGraph = new Objects(f.db, f.model, await target.loadAccess());

    // Seed target owner with 40 items + 5 endpoints + links.
    for (let i = 0; i < 5; i++) {
      await targetGraph.create({ type: 'Endpoint', id: `ep-${i}` }, { id: `ep-${i}`, name: `Endpoint ${i}`, weight: (i + 1) * 10 });
    }
    for (let i = 0; i < 40; i++) {
      await targetGraph.create({ type: 'Item', id: `t-${String(i).padStart(3, '0')}` }, {
        id: `t-${String(i).padStart(3, '0')}`,
        name: `Target Item ${i}`,
        category: i % 2 === 0 ? 'alpha' : 'beta',
        score: i * 3,
        ratio: i + 0.5,
        active: i % 3 === 0,
        tags: ['target-only'],
        cls: { sensitivity: i % 4 === 0 ? 'INTERNAL' : 'PUBLIC', compartments: ['T-COMP'] },
      });
      await targetGraph.link({ type: 'ItemEndpoints', from: { type: 'Item', id: `t-${String(i).padStart(3, '0')}` }, to: { type: 'Endpoint', id: `ep-${i % 5}` } });
    }

    // Measure baseline kernel latency with ONLY owner-target loaded.
    kernelBaseline = await KernelClient.start(binary!, { EIGOS_KERNEL_POLL_MS: '0' });
    await kernelBaseline.load(f.db, f.model, f.url);
    const baseHealth = await kernelBaseline.health();
    assert.equal(baseHealth.loaded, true);
    assert.equal(baseHealth.owners, 1);
    assert(baseHealth.bytes! > 0);

    const setExpr: SetExpression = { op: 'query', query: { type: 'Item', where: { category: 'alpha' } } };
    const measureOwnerTarget = async (client: KernelClient) => {
      const times: number[] = [];
      for (let i = 0; i < 12; i++) {
        const access = await target.loadAccess();
        const res = await evaluateWithKernel(client, f.model, access, new Objects(f.db, f.model, access), { set: setExpr, limit: 20 });
        assert(res);
        assert.equal(res.total, 20);
        if (i >= 2) times.push(res.elapsedMs);
      }
      return median(times);
    };
    const baselineMs = await measureOwnerTarget(kernelBaseline);
    await kernelBaseline.stop();
    kernelBaseline = undefined;

    // Now bulk-insert 20,000 objects for owner-heavy directly into PG.
    await f.db.query(
      `INSERT INTO ${f.db.schema}.objects(projection, owner, type, id, revision, properties)
       SELECT $1, 'owner-heavy', 'Item', 'h-' || i, 1,
              jsonb_build_object(
                'id', 'h-' || i,
                'name', 'Heavy Item ' || i,
                'category', CASE WHEN i % 2 = 0 THEN 'alpha' ELSE 'gamma' END,
                'score', i,
                'active', true,
                'tags', jsonb_build_array('heavy-secret'),
                'cls', jsonb_build_object('sensitivity', 'CONFIDENTIAL', 'compartments', jsonb_build_array('HEAVY-ONLY'))
              )
       FROM generate_series(1, 20000) i`,
      [f.model.projection],
    );

    kernelLoaded = await KernelClient.start(binary!, { EIGOS_KERNEL_POLL_MS: '0' });
    const loaded = await kernelLoaded.load(f.db, f.model, f.url);
    assert.equal(loaded.objects, 20045);
    assert.equal(loaded.owners, 2);

    const loadedHealth = await kernelLoaded.health();
    assert.equal(loadedHealth.owners, 2);
    assert(loadedHealth.bytes! > baseHealth.bytes!);

    // Verify strict tenant isolation: target owner sees ONLY its 20 alpha items, never heavy's rows or classification.
    const targetAccess = await target.loadAccess();
    const targetEgress = await targetAccess.measureEgress(
      () => evaluateWithKernel(kernelLoaded!, f.model, targetAccess, new Objects(f.db, f.model, targetAccess), { set: setExpr, limit: 100 }),
      { sensitivity: 'INTERNAL', compartments: ['T-COMP'] },
    );
    assert(targetEgress.result);
    assert.equal(targetEgress.result.total, 20);
    assert(targetEgress.result.items.every(item => item.ref.id.startsWith('t-')));
    assert.equal(targetEgress.classification.sensitivity, 'INTERNAL');
    assert.deepEqual(targetEgress.classification.compartments, ['T-COMP']);

    // Verify heavy owner sees ONLY its 10,000 alpha items.
    const heavyAccess = await heavy.loadAccess();
    const heavyAgg = await aggregateWithKernel(kernelLoaded, f.model, heavyAccess, new Objects(f.db, f.model, heavyAccess), {
      set: setExpr, groupBy: ['category'], metrics: { n: { op: 'count' }, maxScore: { op: 'max', property: 'score' } },
    });
    assert(heavyAgg);
    assert.equal(heavyAgg.count, 10000);
    assert.equal(heavyAgg.items[0]!.metrics.maxScore, 20000);

    // Target-owner kernel execution latency must remain tiny despite 20,000 rows in owner-heavy (zero cross-tenant scan).
    const withHeavyMs = await measureOwnerTarget(kernelLoaded);
    console.log(JSON.stringify({ bench: 'kernel-owner-isolation', baselineMs: +baselineMs.toFixed(2), withHeavyMs: +withHeavyMs.toFixed(2), heavyRows: 20000 }));
    assert(withHeavyMs < Math.max(baselineMs * 4, 25), `target owner latency degraded too much: baseline=${baselineMs}ms vs withHeavy=${withHeavyMs}ms`);
  } finally {
    await kernelBaseline?.stop();
    await kernelLoaded?.stop();
    await f.close();
  }
});

test('incremental catch_up, per-owner compaction, Parquet FORMAT=2 checkpoint restore/fallback, and Scenario overlay match Reference', { skip: !binary }, async () => {
  const f = await createFixture();
  const ckptDir = mkdtempSync(join(tmpdir(), 'eigos-kperf-ckpt-'));
  let kernel1: KernelClient | undefined;
  let kernel2: KernelClient | undefined;
  let kernel3: KernelClient | undefined;
  const prevStrict = process.env.EIGOS_KERNEL_SHADOW_STRICT;
  process.env.EIGOS_KERNEL_SHADOW_STRICT = 'true';
  try {
    const alice = await f.grantOwner('alice');
    const bob = await f.grantOwner('bob');
    const aliceGraph = new Objects(f.db, f.model, await alice.loadAccess());
    const bobGraph = new Objects(f.db, f.model, await bob.loadAccess());

    await aliceGraph.create({ type: 'Endpoint', id: 'ep-a1' }, { id: 'ep-a1', name: 'A1', weight: 10 });
    await aliceGraph.create({ type: 'Endpoint', id: 'ep-a2' }, { id: 'ep-a2', name: 'A2', weight: 20 });
    await aliceGraph.create({ type: 'Item', id: 'a-1' }, { id: 'a-1', name: 'Alpha 1', category: 'c1', score: 10 });
    await aliceGraph.create({ type: 'Item', id: 'a-2' }, { id: 'a-2', name: 'Alpha 2', category: 'c1', score: 20 });
    await aliceGraph.link({ type: 'ItemPrimaryEndpoint', from: { type: 'Item', id: 'a-1' }, to: { type: 'Endpoint', id: 'ep-a1' } });
    await aliceGraph.link({ type: 'ItemEndpoints', from: { type: 'Item', id: 'a-1' }, to: { type: 'Endpoint', id: 'ep-a1' } });
    await bobGraph.create({ type: 'Item', id: 'b-1' }, { id: 'b-1', name: 'Bob 1', category: 'c1', score: 99 });

    // Start kernel 1 with low compaction threshold and checkpoint directory, tagged for pool reconnect verification.
    const kernelUrl = f.url + (f.url.includes('?') ? '&' : '?') + 'application_name=eigos-kernel-pool-test';
    kernel1 = await KernelClient.start(binary!, {
      EIGOS_KERNEL_DATA: ckptDir,
      EIGOS_KERNEL_COMPACT: '4',
      EIGOS_KERNEL_POLL_MS: '0',
      EIGOS_KERNEL_CHECKPOINT_S: '0',
    });
    const load1 = await kernel1.load(f.db, f.model, kernelUrl);
    assert.equal(load1.restored, false);

    // Apply incremental commits on alice (create 3, edit 1, delete 1 -> 5 changed entries > threshold 4 -> triggers alice compaction!).
    await aliceGraph.create({ type: 'Item', id: 'a-3' }, { id: 'a-3', name: 'Alpha 3', category: 'c2', score: 30 });
    await aliceGraph.create({ type: 'Item', id: 'a-4' }, { id: 'a-4', name: 'Alpha 4', category: 'c2', score: 40 });
    await aliceGraph.create({ type: 'Item', id: 'a-5' }, { id: 'a-5', name: 'Alpha 5', category: 'c2', score: 50 });
    const a1 = await aliceGraph.read({ type: 'Item', id: 'a-1' });
    await aliceGraph.edit({ type: 'Item', id: 'a-1' }, a1.revision, { score: 15 });
    const a2 = await aliceGraph.read({ type: 'Item', id: 'a-2' });
    await aliceGraph.remove({ type: 'Item', id: 'a-2' }, a2.revision);
    await aliceGraph.link({ type: 'ItemEndpoints', from: { type: 'Item', id: 'a-1' }, to: { type: 'Endpoint', id: 'ep-a2' } });

    // Single edit on bob (1 change <= 4 -> stays in bob's uncompacted delta!).
    await bobGraph.create({ type: 'Item', id: 'b-2' }, { id: 'b-2', name: 'Bob 2', category: 'c1', score: 100 });

    // Query alice -> triggers catch_up + per-owner compaction for alice.
    const aliceAccess1 = await alice.loadAccess();
    const setsRef = new ObjectSets(f.db, 10000, { mode: 'off', registry: { kernelFor: async () => undefined } });
    const aliceSet: SetExpression = { op: 'query', query: { type: 'Item' } };
    const alicePage = await evaluateWithKernel(kernel1, f.model, aliceAccess1, new Objects(f.db, f.model, aliceAccess1), { set: aliceSet, limit: 20 });
    const aliceRef = await setsRef.evaluate(await alice.loadAccess(), f.model, { set: aliceSet, limit: 20 });
    assert(alicePage);
    assert.deepEqual(alicePage.items.map(i => ({ ref: i.ref, score: i.properties.score })), aliceRef.items.map(i => ({ ref: i.ref, score: i.properties.score })));

    // Query bob -> catches up bob (uncompacted change count = 1).
    const bobAccess1 = await bob.loadAccess();
    const bobPage = await evaluateWithKernel(kernel1, f.model, bobAccess1, new Objects(f.db, f.model, bobAccess1), { set: aliceSet, limit: 20 });
    assert(bobPage);
    assert.equal(bobPage.total, 2);

    const h1 = await kernel1.health();
    assert.equal(h1.changed, 2); // bob's 1 object edit + alice's 1 link edit (alice's 5 object edits were compacted!)
    assert(h1.queries! >= 2);
    assert(h1.poolIdle! >= 1, `expected pooled PG connection reuse, got poolIdle=${h1.poolIdle}`);

    // Terminate ALL idle kernel PG connections server-side and verify PgPool transparently reconnects on next catch_up!
    const terminated = await f.db.query<{ pid: number }>(
      `SELECT pid, pg_terminate_backend(pid) FROM pg_stat_activity
       WHERE application_name = 'eigos-kernel-pool-test' AND pid <> pg_backend_pid()`,
    );
    assert(terminated.rows.length >= 1, 'expected at least one pooled kernel PG connection to terminate');
    await bobGraph.create({ type: 'Item', id: 'b-reconnect' }, { id: 'b-reconnect', name: 'After Reconnect', category: 'c1', score: 101 });
    const bobAfterReconnect = await evaluateWithKernel(kernel1, f.model, await bob.loadAccess(), new Objects(f.db, f.model, await bob.loadAccess()), { set: aliceSet, limit: 20 });
    assert(bobAfterReconnect);
    assert.equal(bobAfterReconnect.total, 3); // b-1, b-2, b-reconnect

    // Write Parquet FORMAT=2 checkpoint and stop kernel 1.
    await kernel1.checkpoint();
    await kernel1.stop();
    kernel1 = undefined;

    // Add one MORE commit on alice while kernel is stopped, to test post-restore catch-up too!
    await aliceGraph.create({ type: 'Item', id: 'a-6' }, { id: 'a-6', name: 'Alpha 6', category: 'c3', score: 60 });

    // Start kernel 2 pointing at the same checkpoint directory -> must restore from Parquet FORMAT=2!
    kernel2 = await KernelClient.start(binary!, { EIGOS_KERNEL_DATA: ckptDir, EIGOS_KERNEL_POLL_MS: '0', EIGOS_KERNEL_CHECKPOINT_S: '0' });
    const load2 = await kernel2.load(f.db, f.model, f.url);
    assert.equal(load2.restored, true);

    const aliceAfterRestore = await evaluateWithKernel(kernel2, f.model, await alice.loadAccess(), new Objects(f.db, f.model, await alice.loadAccess()), { set: aliceSet, limit: 20 });
    assert(aliceAfterRestore);
    assert.equal(aliceAfterRestore.total, 5); // a-1, a-3, a-4, a-5, a-6 (a-2 deleted)
    const bobAfterRestore = await evaluateWithKernel(kernel2, f.model, await bob.loadAccess(), new Objects(f.db, f.model, await bob.loadAccess()), { set: aliceSet, limit: 20 });
    assert(bobAfterRestore);
    assert.equal(bobAfterRestore.total, 3); // b-1, b-2, b-reconnect

    // Scenario overlay verification (staged create, edit, delete, and single-from link replacement) + strict shadow comparison!
    const scenarios = new Scenarios(f.db);
    const scn = await scenarios.create(await alice.loadAccess(), f.model, { requestId: 'kperf-scn', name: 'Kernel Scenario' });
    const scnModel = await scenarios.view(await alice.loadAccess(), f.model, scn.id);
    const scnGraph = new Objects(f.db, scnModel, await alice.loadAccess());
    const a1Scn = await scnGraph.read({ type: 'Item', id: 'a-1' });
    await scnGraph.edit({ type: 'Item', id: 'a-1' }, a1Scn.revision, { name: 'Alpha 1 Scenario', score: 150 });
    const a3Scn = await scnGraph.read({ type: 'Item', id: 'a-3' });
    await scnGraph.remove({ type: 'Item', id: 'a-3' }, a3Scn.revision);
    await scnGraph.create({ type: 'Item', id: 'a-scn' }, { id: 'a-scn', name: 'Staged Only', category: 'c2', score: 500 });
    // Re-point single-from link in Scenario (unlink live a-1 -> ep-a1, link a-1 -> ep-a2).
    await scnGraph.unlink({ type: 'ItemPrimaryEndpoint', from: { type: 'Item', id: 'a-1' }, to: { type: 'Endpoint', id: 'ep-a1' } });
    await scnGraph.link({ type: 'ItemPrimaryEndpoint', from: { type: 'Item', id: 'a-1' }, to: { type: 'Endpoint', id: 'ep-a2' } });
    // Also exercise single-valued shadowing: stage a-4 -> ep-a2 in Scenario, then commit competing live a-4 -> ep-a1!
    await scnGraph.link({ type: 'ItemPrimaryEndpoint', from: { type: 'Item', id: 'a-4' }, to: { type: 'Endpoint', id: 'ep-a2' } });
    await aliceGraph.link({ type: 'ItemPrimaryEndpoint', from: { type: 'Item', id: 'a-4' }, to: { type: 'Endpoint', id: 'ep-a1' } });

    const shadowSets = new ObjectSets(f.db, 10000, { mode: 'shadow', registry: { kernelFor: async () => kernel2 } });
    // Evaluate, Aggregate, Query, and Follow in Scenario under strict shadow mode (asserts exact result + row deps + markings + classification)!
    const prevKernels = Objects.kernels;
    Objects.kernels = () => ({ mode: 'shadow', registry: { kernelFor: async () => kernel2 } });
    try {
      const evalScn = await shadowSets.evaluate(await alice.loadAccess(), scnModel, { set: { op: 'query', query: { type: 'Item' } }, limit: 20 });
      assert.equal(evalScn.total, 5);
      const aggScn = await shadowSets.aggregate(await alice.loadAccess(), scnModel, {
        set: { op: 'query', query: { type: 'Item' } },
        groupBy: ['category'],
        metrics: { n: { op: 'count' }, sumScore: { op: 'sum', property: 'score' }, avgScore: { op: 'avg', property: 'score' } },
      });
      assert.equal(aggScn.count, 5);
      const scnQueryObjects = new Objects(f.db, scnModel, await alice.loadAccess());
      const qScn = await scnQueryObjects.query(querySchema.parse({ type: 'Item', orderBy: [{ property: 'score', direction: 'desc' }], limit: 10 }));
      assert.equal(qScn.items[0]!.ref.id, 'a-scn');
      const followed = await scnQueryObjects.follow({ type: 'Item', id: 'a-1' }, 'primaryEndpoint', 'Item', 10);
      assert.deepEqual(followed.map(o => o.ref.id), ['ep-a2']);
      const shadowed = await scnQueryObjects.follow({ type: 'Item', id: 'a-4' }, 'primaryEndpoint', 'Item', 10);
      assert.deepEqual(shadowed.map(o => o.ref.id), ['ep-a2']);

      // Verify Scenario kernel path uses merged SQL in versionOf & unchangedSince (<= 3 SQL statements for an empty Scenario query: versionOf + unchangedSince!).
      const qAccess = await alice.loadAccess();
      const beforeQueries = f.db.queries;
      const emptyScnEval = await evaluateWithKernel(kernel2, scnModel, qAccess, new Objects(f.db, scnModel, qAccess), {
        set: { op: 'query', query: { type: 'Item', where: { category: 'no-such-category' } } }, limit: 10,
      });
      const scnSqlCount = f.db.queries - beforeQueries;
      assert(emptyScnEval);
      assert.equal(emptyScnEval.total, 0);
      assert(scnSqlCount <= 2, `expected merged Scenario SQL (versionOf + unchangedSince = 2), got ${scnSqlCount}`);
    } finally {
      Objects.kernels = prevKernels;
    }

    // Verify discarded Scenario cleanly returns undefined from kernel path (delegates to Reference).
    const detail = await scenarios.inspect(await alice.loadAccess(), f.model, scn.id);
    await scenarios.discard(await alice.loadAccess(), f.model, scn.id, detail.revision);
    const closedResult = await evaluateWithKernel(kernel2, scnModel, await alice.loadAccess(), new Objects(f.db, scnModel, await alice.loadAccess()), {
      set: { op: 'query', query: { type: 'Item' } }, limit: 10,
    });
    assert.equal(closedResult, undefined);

    const h2 = await kernel2.health();
    assert(h2.overlays! >= 1, `expected cached Scenario overlay, got overlays=${h2.overlays}`);
    await kernel2.stop();
    kernel2 = undefined;

    // Downgrade checkpoint manifest on disk to an older FORMAT -> kernel 3 must reject it and fall back cleanly to PG load!
    const projDir = join(ckptDir, f.model.projection.replace(/[^a-zA-Z0-9_-]/g, '_'));
    const currentId = readFileSync(join(projDir, 'current'), 'utf8').trim();
    const manifestPath = join(projDir, currentId, 'manifest.json');
    const manifest = JSON.parse(readFileSync(manifestPath, 'utf8'));
    assert.equal(manifest.format, 3);
    manifest.format = 1;
    writeFileSync(manifestPath, JSON.stringify(manifest));

    kernel3 = await KernelClient.start(binary!, { EIGOS_KERNEL_DATA: ckptDir, EIGOS_KERNEL_POLL_MS: '0', EIGOS_KERNEL_CHECKPOINT_S: '0' });
    const load3 = await kernel3.load(f.db, f.model, f.url);
    assert.equal(load3.restored, false);
    const aliceAfterFallback = await evaluateWithKernel(kernel3, f.model, await alice.loadAccess(), new Objects(f.db, f.model, await alice.loadAccess()), { set: aliceSet, limit: 20 });
    assert(aliceAfterFallback);
    assert.equal(aliceAfterFallback.total, 5);
  } finally {
    if (prevStrict === undefined) delete process.env.EIGOS_KERNEL_SHADOW_STRICT;
    else process.env.EIGOS_KERNEL_SHADOW_STRICT = prevStrict;
    await kernel1?.stop();
    await kernel2?.stop();
    await kernel3?.stop();
    rmSync(ckptDir, { recursive: true, force: true });
    await f.close();
  }
});

test('Output::Page, Output::Query, Output::Aggregate, derived properties, UTF-16/nulls-last ordering, and cursor pagination strictly match Reference', { skip: !binary }, async () => {
  const f = await createFixture();
  let kernel: KernelClient | undefined;
  const prevStrict = process.env.EIGOS_KERNEL_SHADOW_STRICT;
  process.env.EIGOS_KERNEL_SHADOW_STRICT = 'true';
  try {
    const owner = await f.grantOwner('shadow-owner');
    const graph = new Objects(f.db, f.model, await owner.loadAccess());
    await graph.create({ type: 'Endpoint', id: 'e1' }, { id: 'e1', name: 'E1', weight: 5 });
    await graph.create({ type: 'Endpoint', id: 'e2' }, { id: 'e2', name: 'E2', weight: 15 });

    const fixtures = [
      { id: 'u-e000', name: '\u{e000}', category: 'g1', score: 10, ratio: 1.25, active: true, tags: ['x', 'y'], cls: { sensitivity: 'INTERNAL', compartments: ['A'] } },
      { id: 'u-emoji', name: '\u{1f600}', category: 'g1', score: 10, ratio: 2.5, active: false, tags: ['y'] },
      { id: 'u-null', category: 'g2', ratio: -0.0, active: true },
      { id: 'a', name: 'same', category: 'g2', score: 30, ratio: 3.75, active: false, cls: { sensitivity: 'CONFIDENTIAL', compartments: ['B'] } },
      { id: 'a!', name: 'same', category: 'g2', score: 30, ratio: 3.75, active: true },
    ];
    for (const item of fixtures) await graph.create({ type: 'Item', id: item.id }, item);
    await graph.link({ type: 'ItemEndpoints', from: { type: 'Item', id: 'u-e000' }, to: { type: 'Endpoint', id: 'e1' } });
    await graph.link({ type: 'ItemEndpoints', from: { type: 'Item', id: 'u-e000' }, to: { type: 'Endpoint', id: 'e2' } });
    await graph.link({ type: 'ItemEndpoints', from: { type: 'Item', id: 'a' }, to: { type: 'Endpoint', id: 'e1' } });

    kernel = await KernelClient.start(binary!, { EIGOS_KERNEL_POLL_MS: '0' });
    await kernel.load(f.db, f.model, f.url);

    const shadowSets = new ObjectSets(f.db, 10000, { mode: 'shadow', registry: { kernelFor: async () => kernel } });
    const prevKernels = Objects.kernels;
    Objects.kernels = () => ({ mode: 'shadow', registry: { kernelFor: async () => kernel } });
    try {
      // 1. Page evaluation with derived filter & traversal under shadow strict mode.
      await shadowSets.evaluate(await owner.loadAccess(), f.model, { set: { op: 'query', query: { type: 'Item' } }, limit: 2 });
      await shadowSets.evaluate(await owner.loadAccess(), f.model, {
        set: { op: 'query', query: { type: 'Item', filter: { op: 'gte', property: 'weightedScore', value: 20 } } }, limit: 10,
      });
      await shadowSets.evaluate(await owner.loadAccess(), f.model, {
        set: { op: 'traverse', set: { op: 'refs', objects: [{ type: 'Item', id: 'u-e000' }] }, path: [{ link: 'endpoints' }] }, limit: 10,
      });

      // 2. Query ordering: UTF-16 asc & desc, nulls last, JSON tie-breaker, boolean, numeric, derived property.
      const qGraph = new Objects(f.db, f.model, await owner.loadAccess());
      for (const orderBy of [
        [{ property: 'name', direction: 'asc' as const }],
        [{ property: 'name', direction: 'desc' as const }],
        [{ property: 'score', direction: 'asc' as const }, { property: 'active', direction: 'desc' as const }],
        [{ property: 'ratio', direction: 'desc' as const }],
        [{ property: 'endpointCount', direction: 'desc' as const }],
      ]) {
        const res = await qGraph.query(querySchema.parse({ type: 'Item', orderBy, limit: 10 }));
        assert.equal(res.items.length, 5);
        if (orderBy[0]!.property === 'name' && orderBy[0]!.direction === 'asc') {
          assert.deepEqual(res.items.map(i => i.ref.id), ['a!', 'a', 'u-emoji', 'u-e000', 'u-null']);
        }
        if (orderBy[0]!.property === 'name' && orderBy[0]!.direction === 'desc') {
          assert.deepEqual(res.items.map(i => i.ref.id), ['u-e000', 'u-emoji', 'a!', 'a', 'u-null']);
        }
      }

      // 3. Aggregations: grouped, ungrouped, and empty sets (both grouped and ungrouped).
      await shadowSets.aggregate(await owner.loadAccess(), f.model, {
        set: { op: 'query', query: { type: 'Item' } },
        groupBy: ['category'],
        metrics: {
          n: { op: 'count' },
          nonNullScore: { op: 'count', property: 'score' },
          sumScore: { op: 'sum', property: 'score' },
          minRatio: { op: 'min', property: 'ratio' },
          maxRatio: { op: 'max', property: 'ratio' },
          avgScore: { op: 'avg', property: 'score' },
          sumEndpoints: { op: 'sum', property: 'endpointCount' },
        },
      });
      // Empty set ungrouped & grouped aggregates.
      const emptySet: SetExpression = { op: 'query', query: { type: 'Item', where: { category: 'does-not-exist' } } };
      await shadowSets.aggregate(await owner.loadAccess(), f.model, {
        set: emptySet, groupBy: [], metrics: { n: { op: 'count' }, s: { op: 'sum', property: 'score' } },
      });
      await shadowSets.aggregate(await owner.loadAccess(), f.model, {
        set: emptySet, groupBy: ['category'], metrics: { n: { op: 'count' } },
      });

      // 4. Routed cursor pagination across pages + membership invalidation on edit.
      Objects.kernels = () => ({ mode: 'route', registry: { kernelFor: async () => kernel } });
      const routedGraph = new Objects(f.db, f.model, await owner.loadAccess());
      const page1 = await routedGraph.query(querySchema.parse({ type: 'Item', orderBy: [{ property: 'name', direction: 'asc' }], limit: 2 }));
      assert.equal(page1.items.length, 2);
      assert(page1.cursor);
      const page2 = await routedGraph.query(querySchema.parse({ type: 'Item', orderBy: [{ property: 'name', direction: 'asc' }], limit: 2, cursor: page1.cursor }));
      assert.deepEqual(page2.items.map(i => i.ref.id), ['u-emoji', 'u-e000']);

      // Edit an order key -> continuing with old cursor must fail membership check!
      const rec = await graph.read({ type: 'Item', id: 'a' });
      await graph.edit({ type: 'Item', id: 'a' }, rec.revision, { name: 'changed-name' });
      await assert.rejects(
        routedGraph.query(querySchema.parse({ type: 'Item', orderBy: [{ property: 'name', direction: 'asc' }], limit: 2, cursor: page1.cursor })),
        /changed since the previous page/,
      );
    } finally {
      Objects.kernels = prevKernels;
    }
  } finally {
    if (prevStrict === undefined) delete process.env.EIGOS_KERNEL_SHADOW_STRICT;
    else process.env.EIGOS_KERNEL_SHADOW_STRICT = prevStrict;
    await kernel?.stop();
    await f.close();
  }
});

test('EIGOS_KERNEL_MAX_BYTES prevents OOM on load and catch_up while exposing overBudget in /health', { skip: !binary }, async () => {
  const f = await createFixture();
  let tightKernel: KernelClient | undefined;
  let growthKernel: KernelClient | undefined;
  try {
    const owner = await f.grantOwner('budget-owner');
    const graph = new Objects(f.db, f.model, await owner.loadAccess());
    for (let i = 0; i < 10; i++) {
      await graph.create({ type: 'Item', id: `b-${i}` }, { id: `b-${i}`, name: 'x'.repeat(200), score: i });
    }

    // 1. Tiny budget: /load aborts early (507) instead of OOMing, and /health reports overBudget=true.
    tightKernel = await KernelClient.start(binary!, { EIGOS_KERNEL_MAX_BYTES: '64', EIGOS_KERNEL_POLL_MS: '0' });
    await assert.rejects(tightKernel.load(f.db, f.model, f.url), (err: unknown) => err instanceof KernelFailed && /507/.test(err.message));
    const tightHealth = await tightKernel.health();
    assert.equal(tightHealth.loaded, false);
    assert.equal(tightHealth.maxBytes, 64);
    assert.equal(tightHealth.overBudget, true);
    await tightKernel.stop();
    tightKernel = undefined;

    // 2. Measure initial loaded size, then start a kernel with budget just above initial size.
    const probe = await KernelClient.start(binary!, { EIGOS_KERNEL_POLL_MS: '0' });
    const probed = await probe.load(f.db, f.model, f.url);
    await probe.stop();

    const ceiling = probed.bytes + 512;
    growthKernel = await KernelClient.start(binary!, { EIGOS_KERNEL_MAX_BYTES: String(ceiling), EIGOS_KERNEL_POLL_MS: '0' });
    const loaded = await growthKernel.load(f.db, f.model, f.url);
    assert(loaded.bytes <= ceiling);
    assert.equal((await growthKernel.health()).overBudget, false);

    // Commit more data exceeding the memory budget.
    for (let i = 10; i < 40; i++) {
      await graph.create({ type: 'Item', id: `b-${i}` }, { id: `b-${i}`, name: 'y'.repeat(1000), score: i });
    }

    // Query triggers catch_up which detects budget overflow -> returns 409 stale -> evaluateWithKernel returns undefined (clean Reference fallback)!
    const access = await owner.loadAccess();
    const fallbackRes = await evaluateWithKernel(growthKernel, f.model, access, new Objects(f.db, f.model, access), {
      set: { op: 'query', query: { type: 'Item' } }, limit: 10,
    });
    assert.equal(fallbackRes, undefined);

    const growthHealth = await growthKernel.health();
    assert.equal(growthHealth.overBudget, true);
    assert.equal(growthHealth.maxBytes, ceiling);
    assert(growthHealth.stale! >= 1);
    assert(growthHealth.queries! >= 1);
    await growthKernel.stop();
    growthKernel = undefined;

    // 3. Multi-tenant small-batch load (200 distinct owners * 5 rows each << BATCH 65536):
    //    unfinished owner builders must count incrementally toward EIGOS_KERNEL_MAX_BYTES and return 507 immediately!
    await f.db.query(
      `INSERT INTO ${f.db.schema}.objects(projection, owner, type, id, revision, properties)
       SELECT $1, 'small-tenant-' || o, 'Item', 'it-' || r, 1,
              jsonb_build_object('id', 'it-' || r, 'name', repeat('m', 400), 'score', r)
       FROM generate_series(1, 200) o, generate_series(1, 5) r`,
      [f.model.projection],
    );
    tightKernel = await KernelClient.start(binary!, { EIGOS_KERNEL_MAX_BYTES: '65536', EIGOS_KERNEL_POLL_MS: '0' });
    await assert.rejects(
      tightKernel.load(f.db, f.model, f.url),
      (err: unknown) => err instanceof KernelFailed && /507/.test(err.message),
    );
    const multiTenantHealth = await tightKernel.health();
    assert.equal(multiTenantHealth.loaded, false);
    assert.equal(multiTenantHealth.overBudget, true);
  } finally {
    await tightKernel?.stop();
    await growthKernel?.stop();
    await f.close();
  }
});
