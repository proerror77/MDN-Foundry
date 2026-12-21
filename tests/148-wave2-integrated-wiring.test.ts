import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { resolve } from 'node:path';
import { test } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import type { Principal } from '../packages/core/identity.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import { DATASET_TABLES, Datasets } from '../packages/runtime/datasets.js';
import { FullTextSearch } from '../packages/runtime/full-text-search.js';
import { KernelClient } from '../packages/runtime/kernel/client.js';
import { compileSet } from '../packages/runtime/kernel/plan.js';
import { KernelRegistry } from '../packages/runtime/kernel/registry.js';
import { evaluateTokenReplayConformance } from '../packages/runtime/machinery-ocpm.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { executeOntologySql } from '../packages/runtime/ontology-sql.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import { OAuthError, TokenManager } from '../packages/sdk/auth.js';
import { fixture } from './platform-fixture.js';

function resolveKernelBinary(): string | undefined {
  if (process.env.EIGOS_KERNEL_BIN && existsSync(process.env.EIGOS_KERNEL_BIN)) return process.env.EIGOS_KERNEL_BIN;
  if (process.env.FOUNDRY_KERNEL_BIN && existsSync(process.env.FOUNDRY_KERNEL_BIN)) return process.env.FOUNDRY_KERNEL_BIN;
  const debug = resolve('kernel/target/debug/eigos-kernel');
  if (existsSync(debug)) return debug;
  const release = resolve('kernel/target/release/eigos-kernel');
  if (existsSync(release)) return release;
  return undefined;
}

async function grantMarkings(db: Database, subject: string, markings: string[]) {
  await db.query(`DELETE FROM ${db.schema}.security_memberships WHERE subject=$1 AND kind='marking'`, [subject]);
  for (const name of markings) {
    await db.query(
      `INSERT INTO ${db.schema}.security_memberships(subject, kind, name) VALUES ($1, 'marking', $2)`,
      [subject, name],
    );
  }
}

async function openRlsRoleDatabase(adminDb: Database) {
  const rlsRole = 'eigos_rls_148_' + randomUUID().replaceAll('-', '').slice(0, 12);
  const schemaName = adminDb.schema.slice(1, -1);
  await adminDb.query(`
    CREATE ROLE "${rlsRole}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS;
    GRANT USAGE ON SCHEMA ${adminDb.schema} TO "${rlsRole}";
    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${adminDb.schema} TO "${rlsRole}";
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} TO "${rlsRole}";
  `);
  const rlsUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  rlsUrl.username = rlsRole;
  rlsUrl.password = 'synthetic-only';
  const rlsDb = new Database(rlsUrl.toString(), schemaName, adminDb.runtimeId, undefined, true);
  await assertOwnerIsolation(rlsDb);
  return {
    rlsRole,
    rlsDb,
    close: async () => {
      await rlsDb.close().catch(() => {});
      await adminDb.query(`REVOKE ALL ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} FROM "${rlsRole}"`).catch(() => {});
      await adminDb.query(`REVOKE ALL ON ALL TABLES IN SCHEMA ${adminDb.schema} FROM "${rlsRole}"`).catch(() => {});
      await adminDb.query(`REVOKE USAGE ON SCHEMA ${adminDb.schema} FROM "${rlsRole}"`).catch(() => {});
      await adminDb.query(`DROP ROLE IF EXISTS "${rlsRole}"`).catch(() => {});
    },
  };
}

function buildIntegratedOntology(id = 'Wave2Integrated'): OntologyDocument {
  const doc: OntologyDocument = {
    id,
    version: '1.0.0',
    interfaceTypes: [],
    dataSources: [],
    functionTypes: [],
    objectTypes: [
      {
        apiName: 'Article',
        displayName: 'Article',
        description: 'Searchable operational knowledge article with compartment-classified notes',
        primaryKey: 'id',
        titleProperty: 'title',
        interfaces: {},
        properties: {
          id: { description: 'Article ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          body: { description: 'Body text', schema: { type: 'string' }, required: true },
          category: { description: 'Category', schema: { type: 'string' }, required: true },
          scoreHint: { description: 'Numeric weight', schema: { type: 'number' }, required: true },
          secretNotes: {
            description: 'Compartment-classified notes',
            schema: { type: 'string' },
            required: false,
            classification: { sensitivity: 'CONFIDENTIAL', compartments: ['ALPHA'] },
          },
        },
      },
      {
        apiName: 'Order',
        displayName: 'Order',
        description: 'Customer order tracked by OCPM process log',
        primaryKey: 'id',
        titleProperty: 'id',
        interfaces: {},
        properties: {
          id: { description: 'Order ID', schema: { type: 'string' }, required: true },
          status: {
            description: 'Order status',
            schema: { type: 'string', enum: ['Created', 'Approved', 'Completed'] },
            required: true,
          },
        },
      },
      {
        apiName: 'Shipment',
        displayName: 'Shipment',
        description: 'Order shipment tracked by OCPM process log',
        primaryKey: 'id',
        titleProperty: 'id',
        interfaces: {},
        properties: {
          id: { description: 'Shipment ID', schema: { type: 'string' }, required: true },
          status: {
            description: 'Shipment status',
            schema: { type: 'string', enum: ['Packed', 'Dispatched'] },
            required: true,
          },
        },
      },
    ],
    linkTypes: [
      {
        apiName: 'HasShipment',
        description: 'Order -> Shipment',
        from: { type: 'Order', name: 'shipments', cardinality: 'many' },
        to: { type: 'Shipment', name: 'order', cardinality: 'one' },
      },
    ],
    actionTypes: [],
  };
  addProcessLogs(doc, [
    { type: 'Order', property: 'status' },
    { type: 'Shipment', property: 'status' },
  ]);
  return doc;
}

async function postJson(baseUrl: string, token: string, path: string, body: Record<string, unknown>) {
  const res = await fetch(`${baseUrl}${path}`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${token}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify(body),
  });
  const json = await res.json();
  return { status: res.status, body: json };
}

async function getJson(baseUrl: string, token: string, path: string) {
  const res = await fetch(`${baseUrl}${path}`, {
    method: 'GET',
    headers: { Authorization: `Bearer ${token}` },
  });
  const json = await res.json();
  return { status: res.status, body: json };
}

test('148.1 — Live Gateway /ontology/services/* wiring for datasets, media_sets, full_text_search, workshop apps, and ocpm_mine under NOSUPERUSER NOBYPASSRLS', async t => {
  const f = await fixture();
  t.after(f.close);

  const doc = buildIntegratedOntology('Wave2SvcOnt');
  const adminMeta = new Metadata(f.db, doc.id);
  const adminCaps = assembleRuntime(f.db, [], new Map(), new Map());
  await setGrants(f.db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
  const publisher = await Access.load(f.db, { owner: 'publisher', scopes: [] });
  const model = await adminMeta.publish(doc, adminCaps, publisher);

  const alice: Principal = { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] };
  const bob: Principal = { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, alice.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'edit_definition' },
  ]);
  await setGrants(f.db, bob.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'edit_definition' },
  ]);
  await grantMarkings(f.db, alice.owner, ['ALPHA']);

  await installOwnerIsolation(f.db);
  const { rlsDb, close: closeRls } = await openRlsRoleDatabase(f.db);
  t.after(closeRls);

  const rlsCaps = {
    ...assembleRuntime(rlsDb, [], new Map(), new Map()),
    projectTaskResult: (result: unknown) => result,
  };
  const server = createServer();
  await new Promise<void>(resolveListen => server.listen(0, '127.0.0.1', resolveListen));
  let closeSubs: (() => void) | undefined;
  t.after(async () => {
    closeSubs?.();
    server.closeAllConnections();
    await new Promise<void>(resolveClose => server.close(() => resolveClose()));
  });
  const port = (server.address() as AddressInfo).port;
  const baseUrl = `http://127.0.0.1:${port}`;
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    EIGOS_PG_SCHEMA: f.schema,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: 'w2-integrated-dev-token-0123456789abcdef',
    HOST: '127.0.0.1',
    PORT: String(port),
    PUBLIC_URL: baseUrl,
  });
  const tokens: Record<string, Principal> = {
    'alice-tok': alice,
    'bob-tok': bob,
  };
  const host = createHostApp(
    config,
    rlsDb,
    rlsCaps,
    doc.id,
    async token => {
      const p = tokens[token];
      if (!p) throw new Error('unauthorized');
      return p;
    },
    undefined,
    { warmKernel: false, licenseGate: false },
  );
  closeSubs = host.closeSubscriptions;
  server.on('request', host.app);

  // --- (a) Datasets via /ontology/services/* + REST /api/v2/datasets parity ---
  const dsCreate = await postJson(baseUrl, 'alice-tok', '/ontology/services/create_dataset', {
    name: 'integrated-telemetry',
    primaryKey: ['id'],
    schema: {
      columns: [
        { name: 'id', type: 'string', nullable: false },
        { name: 'reading', type: 'number', nullable: false },
      ],
    },
  });
  assert.equal(dsCreate.status, 200, `create_dataset failed: ${JSON.stringify(dsCreate.body)}`);
  const datasetId = String(dsCreate.body.id);

  const dsCommit = await postJson(baseUrl, 'alice-tok', '/ontology/services/commit_dataset_transaction', {
    datasetId,
    kind: 'SNAPSHOT',
    rows: [
      { id: 'r1', reading: 42.5 },
      { id: 'r2', reading: 88.0 },
    ],
  });
  assert.equal(dsCommit.status, 200, `commit_dataset_transaction failed: ${JSON.stringify(dsCommit.body)}`);
  assert.equal(dsCommit.body.rowCount, 2);

  const dsListSvc = await postJson(baseUrl, 'alice-tok', '/ontology/services/list_datasets', {});
  assert.equal(dsListSvc.status, 200);
  assert.equal(dsListSvc.body.items.length, 1);
  assert.equal(dsListSvc.body.items[0].id, datasetId);

  const dsListRest = await getJson(baseUrl, 'alice-tok', '/api/v2/datasets');
  assert.equal(dsListRest.status, 200);
  assert.equal(dsListRest.body.items.length, 1);
  assert.equal(dsListRest.body.items[0].id, datasetId);

  const dsView = await postJson(baseUrl, 'alice-tok', '/ontology/services/read_dataset_view', { datasetId });
  assert.equal(dsView.status, 200);
  assert.equal(dsView.body.totalRows, 2);

  // Bob must NOT see Alice's private dataset under RLS
  const bobDsList = await postJson(baseUrl, 'bob-tok', '/ontology/services/list_datasets', {});
  assert.equal(bobDsList.status, 200);
  assert.equal(bobDsList.body.items.length, 0);

  // --- (b) Media Sets via /ontology/services/* ---
  const msCreate = await postJson(baseUrl, 'alice-tok', '/ontology/services/create_media_set', {
    apiName: 'InspectionPhotos',
    displayName: 'Inspection Photos',
    allowedMimeTypes: ['text/plain', 'image/*'],
  });
  assert.equal(msCreate.status, 200, `create_media_set failed: ${JSON.stringify(msCreate.body)}`);
  const mediaSetRid = String(msCreate.body.rid);

  const msList = await postJson(baseUrl, 'alice-tok', '/ontology/services/list_media_sets', {});
  assert.equal(msList.status, 200);
  assert.equal(msList.body.items.length, 1);
  assert.equal(msList.body.items[0].rid, mediaSetRid);

  const payloadBytes = Buffer.from('turbine-inspection-log-v2', 'utf8');
  const payloadBase64 = payloadBytes.toString('base64');
  const payloadSha256 = createHash('sha256').update(payloadBytes).digest('hex');

  const msUpload = await postJson(baseUrl, 'alice-tok', '/ontology/services/upload_media_item', {
    mediaSetRid,
    filename: 'inspection.txt',
    mimeType: 'text/plain',
    contentBase64: payloadBase64,
    sha256: payloadSha256,
    commit: false,
  });
  assert.equal(msUpload.status, 200, `upload_media_item failed: ${JSON.stringify(msUpload.body)}`);
  assert.equal(msUpload.body.item.state, 'open');
  const mediaItemRid = String(msUpload.body.item.rid);

  const msCommit = await postJson(baseUrl, 'alice-tok', '/ontology/services/commit_media_item', {
    mediaSetRid,
    mediaItemRid,
  });
  assert.equal(msCommit.status, 200);
  assert.equal(msCommit.body.item.state, 'committed');

  const msGet = await postJson(baseUrl, 'alice-tok', '/ontology/services/get_media_item', {
    mediaSetRid,
    mediaItemRid,
    includeContent: true,
  });
  assert.equal(msGet.status, 200);
  assert.equal(msGet.body.contentBase64, payloadBase64);
  assert.equal(msGet.body.content, undefined, 'HTTP service response must omit raw Buffer copy');

  const msItems = await postJson(baseUrl, 'alice-tok', '/ontology/services/list_media_items', { mediaSetRid });
  assert.equal(msItems.status, 200);
  assert.equal(msItems.body.items.length, 1);

  const msDel = await postJson(baseUrl, 'alice-tok', '/ontology/services/delete_media_item', {
    mediaSetRid,
    mediaItemRid,
  });
  assert.equal(msDel.status, 200);
  assert.equal(msDel.body.deleted, true);
  assert.equal(msDel.body.blobGarbageCollected, true);

  // --- (c) Full-Text Search & Reindex via /ontology/services/* ---
  const aliceAccess = await rlsDb.withOwner(alice.owner, () => Access.load(rlsDb, alice, undefined, [doc.id]));
  const aliceObjects = new Objects(rlsDb, model, aliceAccess);
  await rlsDb.withOwner(alice.owner, async () => {
    await aliceObjects.create(
      { type: 'Article', id: 'a1' },
      {
        id: 'a1',
        title: 'Turbo Engine Overhaul',
        body: 'Turbo engine turbine diagnostics and engine turbo maintenance checklist.',
        category: 'propulsion',
        scoreHint: 10,
        secretNotes: 'classified alpha overhaul notes',
      },
    );
    await aliceObjects.create(
      { type: 'Article', id: 'a2' },
      {
        id: 'a2',
        title: 'Avionics Calibration',
        body: 'Satellite avionics calibration and turboprop compass check.',
        category: 'avionics',
        scoreHint: 5,
        secretNotes: 'classified alpha avionics',
      },
    );
  });

  const ftsRes = await postJson(baseUrl, 'alice-tok', '/ontology/services/full_text_search', {
    query: 'engine turbo',
    mode: 'phrase',
    types: ['Article'],
  });
  assert.equal(ftsRes.status, 200, `full_text_search failed: ${JSON.stringify(ftsRes.body)}`);
  assert.equal(ftsRes.body.items.length, 1);
  assert.equal(ftsRes.body.items[0].ref.id, 'a1');
  assert.ok(ftsRes.body.items[0].score > 0);
  assert.ok(String(ftsRes.body.items[0].highlights?.body ?? '').includes('<mark>'));

  const reindexRes = await postJson(baseUrl, 'alice-tok', '/ontology/services/reindex_full_text_search', {
    types: ['Article'],
  });
  assert.equal(reindexRes.status, 200, `reindex_full_text_search failed: ${JSON.stringify(reindexRes.body)}`);
  assert.equal(reindexRes.body.indexed, 2);

  // --- (d) Reactive Workshop App save_workshop_app & list_workshop_apps via /ontology/services/* ---
  const saveAppRes = await postJson(baseUrl, 'alice-tok', '/ontology/services/save_workshop_app', {
    id: 'propulsion-ops',
    title: 'Propulsion Operations',
    version: '1.0.0',
    variables: [
      { name: 'categoryFilter', kind: 'filter', defaultValue: {} },
      { name: 'articles', kind: 'objectSet', objectType: 'Article', filterVar: 'categoryFilter' },
      { name: 'articleCount', kind: 'derived', expression: { op: 'count', source: 'articles' } },
    ],
    widgets: [
      {
        id: 'articles-table',
        title: 'Articles',
        kind: 'table',
        objectType: 'Article',
        columns: ['id', 'title', 'category'],
        bindings: { items: 'articles' },
      },
      {
        id: 'count-card',
        title: 'Total Articles',
        kind: 'metric-card',
        bindings: { value: 'articleCount' },
      },
    ],
  });
  assert.equal(saveAppRes.status, 200, `save_workshop_app failed: ${JSON.stringify(saveAppRes.body)}`);
  assert.equal(saveAppRes.body.id, 'propulsion-ops');
  assert.deepEqual(saveAppRes.body.variableOrder, ['categoryFilter', 'articles', 'articleCount']);

  const listAppsRes = await postJson(baseUrl, 'alice-tok', '/ontology/services/list_workshop_apps', {});
  assert.equal(listAppsRes.status, 200);
  assert.equal(listAppsRes.body.items.length, 1);
  assert.equal(listAppsRes.body.items[0].id, 'propulsion-ops');

  // --- (e) Multi-object OCPM mining via /ontology/services/ocpm_mine ---
  const ocpmFrom = new Date(Date.now() - 60_000).toISOString();
  await rlsDb.withOwner(alice.owner, async () => {
    await aliceObjects.create({ type: 'Order', id: 'ord-1' }, { id: 'ord-1', status: 'Created' });
    await aliceObjects.create({ type: 'Shipment', id: 'shp-1' }, { id: 'shp-1', status: 'Packed' });
    await aliceObjects.link({
      type: 'HasShipment',
      from: { type: 'Order', id: 'ord-1' },
      to: { type: 'Shipment', id: 'shp-1' },
    });
    const ord1 = await aliceObjects.read({ type: 'Order', id: 'ord-1' });
    await aliceObjects.edit({ type: 'Order', id: 'ord-1' }, ord1.revision, { status: 'Approved' });
    const shp1 = await aliceObjects.read({ type: 'Shipment', id: 'shp-1' });
    await aliceObjects.edit({ type: 'Shipment', id: 'shp-1' }, shp1.revision, { status: 'Dispatched' });
    const ord1b = await aliceObjects.read({ type: 'Order', id: 'ord-1' });
    await aliceObjects.edit({ type: 'Order', id: 'ord-1' }, ord1b.revision, { status: 'Completed' });
  });
  const ocpmTo = new Date(Date.now() + 60_000).toISOString();

  const ocpmRes = await postJson(baseUrl, 'alice-tok', '/ontology/services/ocpm_mine', {
    objectTypes: ['Order', 'Shipment'],
    linkPaths: [{ fromType: 'Order', link: 'HasShipment', toType: 'Shipment', forward: true }],
    from: ocpmFrom,
    to: ocpmTo,
  });
  assert.equal(ocpmRes.status, 200, `ocpm_mine failed: ${JSON.stringify(ocpmRes.body)}`);
  assert.equal(ocpmRes.body.totalCases, 1);
  assert.ok(ocpmRes.body.totalEvents >= 5);
  assert.ok(
    (ocpmRes.body.transitions as Array<{ crossObject: boolean }>).some(tr => tr.crossObject),
    'Expected at least one cross-object Order<->Shipment transition in ocpm_mine output',
  );
});

test('148.2 — Compiled Rust eigos-kernel executes fullText/phrase/prefix predicates and DataFusion SQL ft_match/ft_score on ontology-indexed objects with CBAC masking', async t => {
  const binary = resolveKernelBinary();
  if (!binary) {
    if (process.env.EIGOS_KERNEL_BIN || process.env.FOUNDRY_KERNEL_BIN) {
      assert.fail(`Configured eigos-kernel binary does not exist: ${process.env.EIGOS_KERNEL_BIN ?? process.env.FOUNDRY_KERNEL_BIN}`);
    }
    t.skip('eigos-kernel binary is not built');
    return;
  }

  const f = await fixture();
  const kernels = new KernelRegistry(undefined, binary);
  t.after(async () => {
    await kernels.stop();
    await f.close();
  });

  const doc = buildIntegratedOntology('Wave2KernelSeam');
  const metadata = new Metadata(f.db, doc.id);
  const caps = assembleRuntime(f.db, [], new Map(), new Map());
  await setGrants(f.db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
  const publisher = await Access.load(f.db, { owner: 'publisher', scopes: [] });
  const model = await metadata.publish(doc, caps, publisher);

  const cleared: Principal = { owner: 'cleared-user', scopes: ['ontology:read', 'ontology:write'] };
  const restricted: Principal = { owner: 'restricted-user', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, cleared.owner, businessGrants(model));
  await setGrants(f.db, restricted.owner, businessGrants(model));
  await grantMarkings(f.db, cleared.owner, ['ALPHA']);
  await grantMarkings(f.db, restricted.owner, ['ALPHA']);

  const clearedAccess = await Access.load(f.db, cleared, undefined, [doc.id]);
  const clearedObjects = new Objects(f.db, model, clearedAccess);
  await clearedObjects.create(
    { type: 'Article', id: 'k1' },
    {
      id: 'k1',
      title: 'Jet Turbo Spec',
      body: 'Engine turbo compressor and turbo engine diagnostics for turbine turbo reliability.',
      category: 'jet',
      scoreHint: 1,
      secretNotes: 'classified alpha specification',
    },
  );
  await clearedObjects.create(
    { type: 'Article', id: 'k2' },
    {
      id: 'k2',
      title: 'Single Mention',
      body: 'Brief maintenance note covering turbo and engine calibration.',
      category: 'jet',
      scoreHint: 2,
      secretNotes: 'public note',
    },
  );
  await clearedObjects.create(
    { type: 'Article', id: 'k3' },
    {
      id: 'k3',
      title: 'Avionics Prefix',
      body: 'Modern turboprop navigation telemetry handbook.',
      category: 'avionics',
      scoreHint: 3,
      secretNotes: 'classified alpha telemetry',
    },
  );

  // Seed restricted-user's own object WITH secretNotes, then revoke ALPHA marking to verify zero side-channel
  const restrictedSeedAccess = await Access.load(f.db, restricted, undefined, [doc.id]);
  const restrictedSeedObjects = new Objects(f.db, model, restrictedSeedAccess);
  await restrictedSeedObjects.create(
    { type: 'Article', id: 'r1' },
    {
      id: 'r1',
      title: 'Public Summary',
      body: 'General engine turbo overview.',
      category: 'jet',
      scoreHint: 1,
      secretNotes: 'classified alpha topsecret',
    },
  );
  await grantMarkings(f.db, restricted.owner, []);
  const restrictedAccess = await Access.load(f.db, restricted, undefined, [doc.id]);
  const restrictedObjects = new Objects(f.db, model, restrictedAccess);

  // Confirm w2/foundry-ontology PG trigger populated object_search_index for all 4 objects
  const idxCount = await f.db.query<{ c: string }>(
    `SELECT count(*)::text AS c FROM ${f.db.schema}.object_search_index WHERE projection=$1`,
    [model.projection],
  );
  assert.equal(Number(idxCount.rows[0]?.c), 4, 'PG trigger must index all 4 objects into object_search_index');

  const kernel = await kernels.kernelFor(f.db, model, true);
  assert.ok(kernel instanceof KernelClient, 'Expected live Rust eigos-kernel client');
  assert.equal(await kernel.supportsSql(), true);

  // Verify compileSet compiles fullText, phrase, and prefix predicates into KernelPlan for protocol 4
  const runCompiledKernelQuery = async (filter: Record<string, unknown>) => {
    const compiled = await compileSet(
      model,
      clearedAccess,
      clearedObjects,
      { op: 'query', query: { type: 'Article', filter: filter as never } },
      undefined,
      { protocol: 4 },
    );
    assert.ok(compiled, `Expected compileSet to produce KernelPlan for ${JSON.stringify(filter)}`);
    const page = await kernel.page(cleared.owner, compiled, 0, 20, { projection: model.projection, minCommit: 0 });
    assert.ok(page, 'Expected compiled Rust kernel page result');
    return page.refs.map(r => r.id).sort();
  };

  const fullTextIds = await runCompiledKernelQuery({ op: 'fullText', property: 'body', value: 'engine turbo', match: 'all' });
  const phraseIds = await runCompiledKernelQuery({ op: 'phrase', property: 'body', value: 'engine turbo' });
  const prefixIds = await runCompiledKernelQuery({ op: 'prefix', property: 'body', value: 'turbopr' });

  assert.deepEqual(fullTextIds, ['k1', 'k2']);
  assert.deepEqual(phraseIds, ['k1'], 'phrase must match exact token adjacency "engine turbo"');
  assert.deepEqual(prefixIds, ['k3'], 'prefix must match "turboprop"');

  // Verify exact parity with w2/foundry-ontology PG FullTextSearch service
  const fts = new FullTextSearch(f.db);
  const pgFullText = await fts.search(clearedAccess, model, { query: 'engine turbo', mode: 'fullText', types: ['Article'] });
  const pgPhrase = await fts.search(clearedAccess, model, { query: 'engine turbo', mode: 'phrase', types: ['Article'] });
  const pgPrefix = await fts.search(clearedAccess, model, { query: 'turbopr', mode: 'prefix', types: ['Article'] });
  assert.deepEqual(pgFullText.items.map(i => i.ref.id).sort(), fullTextIds);
  assert.deepEqual(pgPhrase.items.map(i => i.ref.id).sort(), phraseIds);
  assert.deepEqual(pgPrefix.items.map(i => i.ref.id).sort(), prefixIds);

  // Verify Rust DataFusion SQL ft_match + ft_score BM25 ranking
  const sqlRanked = await executeOntologySql({
    db: f.db,
    model,
    access: clearedAccess,
    graph: clearedObjects,
    kernel,
    query: `SELECT "id", ft_score("body", 'engine turbo') AS "score" FROM "Article" WHERE ft_match("body", 'engine turbo') ORDER BY "score" DESC`,
  });
  assert.deepEqual(sqlRanked.rows.map(r => r.id), ['k1', 'k2']);
  assert.ok((sqlRanked.rows[0]!.score as number) > (sqlRanked.rows[1]!.score as number));

  // Verify pre-query CBAC column masking in DataFusion SQL ft_match / ft_score (zero side-channel)
  const maskedWhere = await executeOntologySql({
    db: f.db,
    model,
    access: restrictedAccess,
    graph: restrictedObjects,
    kernel,
    query: `SELECT "id" FROM "Article" WHERE ft_match("secretNotes", 'classified alpha')`,
  });
  assert.equal(maskedWhere.rows.length, 0);

  const maskedScore = await executeOntologySql({
    db: f.db,
    model,
    access: restrictedAccess,
    graph: restrictedObjects,
    kernel,
    query: `SELECT "id", ft_score("secretNotes", 'classified alpha') AS "score" FROM "Article"`,
  });
  assert.equal(maskedScore.rows.length, 1);
  assert.equal(maskedScore.rows[0]!.score, null);
});

test('148.3 — Versioned Datasets tables support zero-downtime online & maintenance upgrade with Owner RLS, FORCE RLS, and non-owner grants', async t => {
  const f = await fixture();
  t.after(f.close);

  const doc = buildIntegratedOntology('Wave2DsUpgrade');
  const metadata = new Metadata(f.db, doc.id);
  const caps = assembleRuntime(f.db, [], new Map(), new Map());
  await setGrants(f.db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
  const publisher = await Access.load(f.db, { owner: 'publisher', scopes: [] });
  const model = await metadata.publish(doc, caps, publisher);

  const alice: Principal = { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] };
  const bob: Principal = { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, alice.owner, [...businessGrants(model), { resource: doc.id, permission: 'edit_definition' }]);
  await setGrants(f.db, bob.owner, [...businessGrants(model), { resource: doc.id, permission: 'edit_definition' }]);

  await installOwnerIsolation(f.db);
  await f.db.query(`ALTER TABLE ${f.db.schema}.objects FORCE ROW LEVEL SECURITY`);
  const { rlsDb, close: closeRls } = await openRlsRoleDatabase(f.db);
  t.after(closeRls);

  for (const mode of ['online', 'maintenance'] as const) {
    await f.db.query(`
      DROP TABLE IF EXISTS ${f.db.schema}.dataset_rows CASCADE;
      DROP TABLE IF EXISTS ${f.db.schema}.dataset_files CASCADE;
      DROP TABLE IF EXISTS ${f.db.schema}.dataset_transactions CASCADE;
      DROP TABLE IF EXISTS ${f.db.schema}.dataset_branches CASCADE;
      DROP TABLE IF EXISTS ${f.db.schema}.datasets CASCADE;
      DELETE FROM ${f.db.schema}.schema_migrations WHERE id = 'osv2-datasets-v1';
    `);

    await upgradePublicationStorage(f.db, { mode });
    await assertOwnerIsolation(rlsDb);

    // Verify all 5 DATASET_TABLES inherited RLS + FORCE RLS from objects
    const flags = await f.db.query<{ relname: string; relrowsecurity: boolean; relforcerowsecurity: boolean }>(
      `SELECT c.relname, c.relrowsecurity, c.relforcerowsecurity
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relname = ANY($2::text[])`,
      [f.db.schema.slice(1, -1), [...DATASET_TABLES]],
    );
    assert.equal(flags.rows.length, DATASET_TABLES.length);
    for (const row of flags.rows) {
      assert.equal(row.relrowsecurity, true, `${mode}: expected RLS on ${row.relname}`);
      assert.equal(row.relforcerowsecurity, true, `${mode}: expected FORCE RLS propagated to ${row.relname}`);
    }

    // Verify non-owner NOSUPERUSER NOBYPASSRLS role can write & read datasets with full tenant isolation
    const rlsDatasets = new Datasets(rlsDb);
    const aliceAccess = await rlsDb.withOwner(alice.owner, () => Access.load(rlsDb, alice, undefined, [doc.id]));
    const bobAccess = await rlsDb.withOwner(bob.owner, () => Access.load(rlsDb, bob, undefined, [doc.id]));
    const created = await rlsDatasets.createDataset(aliceAccess, model, { name: `ds-${mode}` });
    const bobList = await rlsDatasets.listDatasets(bobAccess, model);
    assert.equal(bobList.items.some(item => item.id === created.id), false);
  }
});

test('148.4 — Wave 2 review regressions: OCPM explicit endActivities, TokenManager generation invalidation, dataset explicit schema validation & paginated pipeline inputs', async t => {
  // 1. OCPM conformance honors explicit endActivities even for sink activities without outgoing edges.
  const ocpmRef = {
    transitions: [
      { from: 'A', to: 'B' },
      { from: 'A', to: 'C' },
    ],
    startActivities: ['A'],
    endActivities: ['B'],
  };
  const validTrace = evaluateTokenReplayConformance(
    [{ caseId: 'c-ok', events: [{ activity: 'A' }, { activity: 'B' }] }],
    ocpmRef,
  );
  assert.equal(validTrace.conformingCases, 1);
  assert.equal(validTrace.fitness, 1);
  const invalidEndTrace = evaluateTokenReplayConformance(
    [{ caseId: 'c-bad-end', events: [{ activity: 'A' }, { activity: 'C' }] }],
    ocpmRef,
  );
  assert.equal(invalidEndTrace.conformingCases, 0);
  assert.equal(invalidEndTrace.deviatingCases, 1);
  assert.ok(invalidEndTrace.fitness < 1);

  // 2. TokenManager rejects stale refresh results invalidated by clear() or setToken().
  {
    let resolveRefresh!: (val: { accessToken: string; tokenType: string; expiresAt: number }) => void;
    const tm = new TokenManager({
      initialToken: { accessToken: 'old-expired', tokenType: 'Bearer', expiresAt: 1, refreshToken: 'rt-1' },
      now: () => 10_000,
      refresh: () => new Promise(res => { resolveRefresh = res; }),
    });
    const pending = tm.getAccessToken();
    tm.clear();
    resolveRefresh({ accessToken: 'stale-refreshed', tokenType: 'Bearer', expiresAt: 99_999 });
    await assert.rejects(
      pending,
      err => err instanceof OAuthError && err.oauthError === 'token_generation_invalidated',
    );
  }
  {
    let resolveRefresh!: (val: { accessToken: string; tokenType: string; expiresAt: number }) => void;
    const tm = new TokenManager({
      initialToken: { accessToken: 'acct-a-expired', tokenType: 'Bearer', expiresAt: 1, refreshToken: 'rt-a' },
      now: () => 10_000,
      refresh: () => new Promise(res => { resolveRefresh = res; }),
    });
    const pending = tm.getAccessToken();
    tm.setToken({ accessToken: 'acct-b-fresh', tokenType: 'Bearer', expiresAt: 99_999 });
    resolveRefresh({ accessToken: 'acct-a-stale', tokenType: 'Bearer', expiresAt: 99_999 });
    await assert.rejects(
      pending,
      err => err instanceof OAuthError && err.oauthError === 'token_generation_invalidated',
    );
    assert.equal(await tm.getAccessToken(), 'acct-b-fresh');
  }

  // 3. Datasets explicit input.schema validates committed row types and non-nullable columns,
  //    and Pipelines paginates multi-page dataset inputs against a pinned transaction.
  const f = await fixture();
  t.after(f.close);
  const doc = buildIntegratedOntology('Wave2ReviewReg');
  const metadata = new Metadata(f.db, doc.id);
  const caps = assembleRuntime(f.db, [], new Map(), new Map());
  await setGrants(f.db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
  const publisher = await Access.load(f.db, { owner: 'publisher', scopes: [] });
  const model = await metadata.publish(doc, caps, publisher);

  const alice: Principal = { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, alice.owner, [...businessGrants(model), { resource: doc.id, permission: 'edit_definition' }]);
  const aliceAccess = await Access.load(f.db, alice);

  const datasets = new Datasets(f.db);
  const strictSchema = {
    columns: [
      { name: 'id', type: 'string' as const, nullable: false },
      { name: 'qty', type: 'integer' as const, nullable: false },
    ],
  };
  const ds = await datasets.createDataset(aliceAccess, model, { name: 'strict-ds', schema: strictSchema });
  await assert.rejects(
    () =>
      datasets.commitTransaction(aliceAccess, model, {
        datasetId: ds.id,
        kind: 'APPEND',
        schema: strictSchema,
        rows: [{ id: 'r1', qty: 'not-an-integer' }],
      }),
    /expects integer/,
  );
  await assert.rejects(
    () =>
      datasets.commitTransaction(aliceAccess, model, {
        datasetId: ds.id,
        kind: 'APPEND',
        schema: strictSchema,
        rows: [{ id: 'r2' }],
      }),
    /non-nullable column "qty"/,
  );
  const tx1 = await datasets.commitTransaction(aliceAccess, model, {
    datasetId: ds.id,
    kind: 'APPEND',
    schema: strictSchema,
    rows: [
      { id: 'r1', qty: 10 },
      { id: 'r2', qty: 20 },
      { id: 'r3', qty: 30 },
    ],
  });
  assert.equal(tx1.rowCount, 3);

  // Verify Pipelines paginates across multiple pages in BOTH preview and run when readBranchView returns partial pages.
  const outDs = await datasets.createDataset(aliceAccess, model, { name: 'strict-ds-out', schema: strictSchema });
  const pagedDatasets = new Datasets(f.db);
  const origRead = pagedDatasets.readBranchView.bind(pagedDatasets);
  const offsetsSeen: number[] = [];
  const pinnedTxsSeen: Array<string | undefined> = [];
  pagedDatasets.readBranchView = async (access, m, raw, client) => {
    const req = raw as { datasetId: string; branch?: string; limit?: number; offset?: number; asOfTransactionId?: string };
    offsetsSeen.push(req.offset ?? 0);
    pinnedTxsSeen.push(req.asOfTransactionId);
    return origRead(access, m, { ...req, limit: 2, offset: req.offset ?? 0 }, client);
  };
  const pipes = new Pipelines(f.db, { snapshotStorageRoot: tmpdir(), datasets: pagedDatasets });
  const dagDef = {
    inputs: [{ alias: 'src', kind: 'dataset' as const, datasetId: ds.id, branch: 'master' }],
    dag: {
      nodes: [
        { id: 'in1', kind: 'input' as const, inputAlias: 'src' },
        { id: 'out', kind: 'dataset_output' as const, datasetId: outDs.id, branch: 'master', transactionKind: 'SNAPSHOT' as const },
      ],
      edges: [{ from: 'in1', to: 'out' }],
    },
  };
  const preview = await pipes.preview(aliceAccess, model, { definition: dagDef });
  assert.equal(preview.inputRows, 3);
  assert.deepEqual(offsetsSeen, [0, 2]);
  assert.deepEqual(pinnedTxsSeen, [undefined, tx1.id]);

  offsetsSeen.length = 0;
  pinnedTxsSeen.length = 0;
  const regPipe = await pipes.register(aliceAccess, model, { name: 'paged-ds-pipe', version: '1.0.0', definition: dagDef });
  const build = await pipes.run(aliceAccess, model, { pipelineId: regPipe.id });
  assert.equal(build.state, 'succeeded');
  assert.deepEqual(offsetsSeen, [0, 2]);
  assert.deepEqual(pinnedTxsSeen, [undefined, tx1.id]);
  const outView = await datasets.readBranchView(aliceAccess, model, { datasetId: outDs.id, branch: 'master' });
  assert.equal(outView.totalRows, 3);
});
