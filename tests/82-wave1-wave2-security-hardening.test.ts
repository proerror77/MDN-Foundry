import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { existsSync, mkdirSync, utimesSync, writeFileSync } from 'node:fs';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import { chromium } from 'playwright-core';
import { createHostApp } from '../apps/gateway/host.js';
import { dispatchAutomation } from '../apps/indexer/dispatch.js';
import { Worker } from '../apps/worker/worker.js';
import { readConfig } from '../packages/core/config.js';
import { InvalidInput } from '../packages/core/identity.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { Applications } from '../packages/runtime/applications.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation } from '../packages/runtime/automation.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { Effects, type EffectHandler } from '../packages/runtime/effects.js';
import { EntityResolution } from '../packages/runtime/entity-resolution.js';
import type { FunctionHandler } from '../packages/runtime/functions.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { KernelClient } from '../packages/runtime/kernel/client.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { ObjectSets } from '../packages/runtime/object-sets.js';
import { Objects } from '../packages/runtime/objects.js';
import { executeOntologySql } from '../packages/runtime/ontology-sql.js';
import { Organizations, SHARED_PUBLIC_SCOPE } from '../packages/runtime/organizations.js';
import { installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { PipelineSyncScheduler } from '../packages/runtime/pipeline-sync.js';
import { Lineage, Pipelines, setNestedSourcePath } from '../packages/runtime/pipelines.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { objectPolicySchema } from '../packages/runtime/security.js';
import { SnapshotPayloadRetention } from '../packages/runtime/snapshot-retention.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import { fixture } from './platform-fixture.js';

function securityDoc(): OntologyDocument {
  return {
    id: 'WaveSec',
    version: '1',
    interfaceTypes: [],
    linkTypes: [],
    functionTypes: [
      {
        apiName: 'ReadCaseFeed',
        description: 'Synthetic case feed',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'CaseSource',
      },
      {
        apiName: 'ReadSharedFeed',
        description: 'Shared catalog feed',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'SharedSource',
      },
      {
        apiName: 'SlowTransform',
        description: 'Transform that honors abort signal',
        parameters: { type: 'object', properties: { id: { type: 'string' }, name: { type: 'string' } } },
        returns: { type: 'object', properties: { enriched: { type: 'string' } }, required: ['enriched'] },
      },
      {
        apiName: 'CountOrgCases',
        description: 'Count visible cases in current scope',
        parameters: { type: 'object' },
        returns: { type: 'object', properties: { count: { type: 'integer' }, scope: { type: 'string' } }, required: ['count', 'scope'] },
      },
    ],
    objectTypes: [
      {
        apiName: 'PolicyCase',
        displayName: 'Policy Case',
        description: 'Policy-bound organization case',
        primaryKey: 'id',
        titleProperty: 'title',
        scope: 'organization',
        interfaces: {},
        properties: {
          id: { description: 'Case ID', required: true, schema: { type: 'string' } },
          title: { description: 'Title', required: true, schema: { type: 'string' } },
          region: { description: 'Region', required: true, schema: { type: 'string' } },
          status: { description: 'Status', required: true, schema: { type: 'string' } },
        },
      },
      {
        apiName: 'PrivateNote',
        displayName: 'Private Note',
        description: 'Owner-scoped private note',
        primaryKey: 'id',
        titleProperty: 'body',
        scope: 'owner',
        interfaces: {},
        properties: {
          id: { description: 'Note ID', required: true, schema: { type: 'string' } },
          body: { description: 'Body', required: true, schema: { type: 'string' } },
        },
      },
      {
        apiName: 'SharedCatalogItem',
        displayName: 'Shared Catalog Item',
        description: 'Shared public catalog item',
        primaryKey: 'id',
        titleProperty: 'label',
        scope: 'shared',
        interfaces: {},
        properties: {
          id: { description: 'Item ID', required: true, schema: { type: 'string' } },
          label: { description: 'Label', required: true, schema: { type: 'string' } },
        },
      },
    ],
    dataSources: [
      {
        apiName: 'CaseFeed',
        objectType: 'PolicyCase',
        function: 'ReadCaseFeed',
        properties: { id: 'id', title: 'title', region: 'region', status: 'status' },
      },
      {
        apiName: 'SharedFeed',
        objectType: 'SharedCatalogItem',
        function: 'ReadSharedFeed',
        properties: { id: 'id', label: 'label' },
      },
    ],
    actionTypes: [
      {
        apiName: 'CreateCase',
        description: 'Create an org-scoped PolicyCase and emit an effect',
        parameters: {
          type: 'object',
          properties: {
            id: { type: 'string' },
            title: { type: 'string' },
            region: { type: 'string' },
            status: { type: 'string' },
          },
          required: ['id', 'title', 'region', 'status'],
        },
        objectParameters: {},
        submissionCriteria: [],
        rules: [
          {
            op: 'createObject',
            object: { type: 'PolicyCase', id: { parameter: 'id' } },
            properties: {
              id: { parameter: 'id' },
              title: { parameter: 'title' },
              region: { parameter: 'region' },
              status: { parameter: 'status' },
            },
          },
        ],
        effects: [
          {
            name: 'notifyCase',
            handler: 'recordCaseEffect',
            payload: { caseId: { parameter: 'id' } },
          },
        ],
        result: { type: 'PolicyCase', id: { parameter: 'id' } },
      },
      {
        apiName: 'EscalateCase',
        description: 'Mark a PolicyCase as escalated',
        parameters: {
          type: 'object',
          properties: {
            caseRef: { type: 'object', properties: { type: { type: 'string' }, id: { type: 'string' } }, required: ['type', 'id'] },
          },
          required: ['caseRef'],
        },
        objectParameters: { caseRef: 'PolicyCase' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'caseRef' },
            expectedRevision: { literal: 1 },
            properties: { status: { literal: 'escalated' } },
          },
        ],
        result: { type: 'PolicyCase', id: { parameter: 'caseRef', path: ['id'] } },
      },
    ],
  };
}

async function callJson(
  origin: string,
  token: string,
  path: string,
  body?: unknown,
  headers: Record<string, string> = {},
) {
  const res = await fetch(origin + path, {
    method: body === undefined ? 'GET' : 'POST',
    headers: {
      Authorization: 'Bearer ' + token,
      ...(body !== undefined ? { 'Content-Type': 'application/json' } : {}),
      ...headers,
    },
    ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
  });
  const data = await res.json().catch(() => null);
  return { status: res.status, headers: res.headers, data };
}

async function callMcp(origin: string, token: string, toolName: string, args: Record<string, unknown>) {
  const res = await fetch(origin + '/mcp/admin', {
    method: 'POST',
    headers: {
      Authorization: 'Bearer ' + token,
      'Content-Type': 'application/json',
      Accept: 'application/json, text/event-stream',
    },
    body: JSON.stringify({
      jsonrpc: '2.0',
      id: randomUUID(),
      method: 'tools/call',
      params: { name: toolName, arguments: args },
    }),
  });
  const payload = await res.json() as { result?: { isError?: boolean; content?: { text?: string }[]; structuredContent?: unknown }; error?: unknown };
  const text = payload.result?.content?.[0]?.text;
  let parsed: unknown = text;
  if (typeof text === 'string') {
    try { parsed = JSON.parse(text); } catch { /* keep text */ }
  }
  return {
    status: res.status,
    headers: res.headers,
    isError: Boolean(payload.result?.isError || payload.error),
    data: parsed,
    raw: payload,
  };
}

async function drainIndexing(indexing: Indexing): Promise<number> {
  let count = 0;
  while (await indexing.runOne()) count++;
  return count;
}

test('P0-1: setNestedSourcePath, register_pipeline, and preview_pipeline reject prototype pollution paths with InvalidInput', async t => {
  const f = await fixture();
  t.after(f.close);
  const root = await mkdtemp(join(tmpdir(), 'mdn-p01-'));
  t.after(() => rm(root, { recursive: true, force: true }));

  // Direct unit check on setNestedSourcePath
  for (const dangerous of ['__proto__.polluted', 'constructor.prototype.polluted', 'a.__proto__.b', 'prototype.x']) {
    assert.throws(() => setNestedSourcePath({}, dangerous, 'yes'), InvalidInput);
  }
  assert.equal(({} as Record<string, unknown>).polluted, undefined);

  const doc = securityDoc();
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([['ReadCaseFeed', async () => ({})], ['ReadSharedFeed', async () => ({})], ['SlowTransform', async () => ({ enriched: 'ok' })], ['CountOrgCases', async () => ({ count: 0, scope: '' })]]),
    new Map([
      ['CaseFeed', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }],
      ['SharedFeed', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }],
    ]),
    { effects: new Map([['recordCaseEffect', async () => {}]]) },
  );
  const meta = new Metadata(f.db, doc.id);
  const admin = { owner: 'user:p01-admin', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, admin.owner, [
    ...businessGrants(modelDef),
    { resource: resource(doc.id, 'datasource', 'CaseFeed'), permission: 'ingest_source' },
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  const access = await Access.load(f.db, admin);
  const model = await meta.publish(doc, capabilities, access);

  const opts = { allowedInputRoots: [root], snapshotStorageRoot: join(root, 'snaps') };
  const csvPath = join(root, 'cases.csv');
  await writeFile(csvPath, 'id,title,region,status\nc1,Hello,US,open\n', 'utf8');
  const connections = new DataConnections(f.db, opts);
  await connections.register(access, model, {
    name: 'cases-csv',
    kind: 'file_csv',
    datasource: 'CaseFeed',
    config: { path: csvPath },
  });
  const snapshots = new InputSnapshots(f.db, opts);
  const snap = await snapshots.capture(access, model, { connectionName: 'cases-csv' });
  const pipelines = new Pipelines(f.db, opts);

  for (const targetField of ['__proto__.polluted', 'constructor.prototype.polluted']) {
    const maliciousDef = {
      primaryInput: 'raw',
      inputs: [{ alias: 'raw', connectionName: 'cases-csv' }],
      steps: [
        {
          id: 'map',
          kind: 'map_fields',
          dropUnmapped: false,
          mappings: [{ targetField, sourceField: 'title' }],
        },
      ],
      expectations: [],
    };
    await assert.rejects(
      () => pipelines.register(access, model, {
        name: 'evil-pipe',
        version: '1.0.0',
        targetDatasource: 'CaseFeed',
        definition: maliciousDef,
      }),
      InvalidInput,
      `register_pipeline must reject ${targetField} with InvalidInput`,
    );
    await assert.rejects(
      () => pipelines.preview(access, model, {
        targetDatasource: 'CaseFeed',
        definition: maliciousDef,
        inputSnapshots: { raw: snap.id },
      }),
      InvalidInput,
      `preview_pipeline must reject ${targetField} with InvalidInput`,
    );
  }
  assert.equal(({} as Record<string, unknown>).polluted, undefined, 'Object.prototype must remain clean');
});

test('P0-2: policy-bound ObjectTypes succeed (200) on object_view, trace_property_lineage, trace_object_lineage, and lookup_entity while enforcing row & grant checks (403)', async t => {
  const f = await fixture();
  t.after(f.close);
  const root = await mkdtemp(join(tmpdir(), 'mdn-p02-'));
  t.after(() => rm(root, { recursive: true, force: true }));

  const doc = securityDoc();
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([
      ['ReadCaseFeed', async () => ({})],
      ['ReadSharedFeed', async () => ({})],
      ['SlowTransform', async () => ({ enriched: 'ok' })],
      ['CountOrgCases', async () => ({ count: 0, scope: '' })],
    ]),
    new Map([
      ['CaseFeed', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }],
      ['SharedFeed', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }],
    ]),
    { effects: new Map([['recordCaseEffect', async () => {}]]) },
  );
  const meta = new Metadata(f.db, doc.id);
  const alice = { owner: 'user:p02-alice', scopes: ['ontology:read', 'ontology:write'] };
  const bob = { owner: 'user:p02-bob', scopes: ['ontology:read', 'ontology:write'] };
  const noViewUser = { owner: 'user:p02-noview', scopes: ['ontology:read'] };

  const fullGrants = [
    ...businessGrants(modelDef),
    { resource: resource(doc.id, 'datasource', 'CaseFeed'), permission: 'ingest_source' as const },
    { resource: doc.id, permission: 'edit_definition' as const },
    { resource: doc.id, permission: 'manage_definition' as const },
  ];
  await setGrants(f.db, alice.owner, fullGrants);
  await setGrants(f.db, bob.owner, fullGrants);
  // noViewUser gets only view_definition on ontology, NO view_objects on PolicyCase
  await setGrants(f.db, noViewUser.owner, [{ resource: doc.id, permission: 'view_definition' }]);

  // Attach a row policy on PolicyCase: only members of group matching `region` can read rows!
  const casePolicy = objectPolicySchema.parse({ read: { all: [{ property: 'region', op: 'member' }] } });
  await f.db.query(
    `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy)
     VALUES ($1, 'PolicyCase', $2::jsonb)`,
    [doc.id, JSON.stringify(casePolicy)],
  );
  await f.db.query(
    `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
     VALUES ($1, 'group', 'US'), ($2, 'group', 'EU')`,
    [alice.owner, bob.owner],
  );

  const pubAccess = await Access.load(f.db, alice);
  const model = await meta.publish(doc, capabilities, pubAccess);
  const orgs = new Organizations(f.db);
  await orgs.create(pubAccess, {
    id: 'sec-org',
    displayName: 'Security Org',
    members: [
      { memberOwner: bob.owner, role: 'editor' },
      { memberOwner: noViewUser.owner, role: 'viewer' },
    ],
  });
  await pubAccess.refresh();
  const aliceOrg = pubAccess.forOrganization('sec-org');

  // Seed one US case via Pipeline so lineage & object both exist
  const opts = { allowedInputRoots: [root], snapshotStorageRoot: join(root, 'snaps') };
  const csvPath = join(root, 'us-cases.csv');
  await writeFile(csvPath, 'id,title,region,status\nCASE-US-1,US Deal,US,open\n', 'utf8');
  const connections = new DataConnections(f.db, opts);
  await connections.register(aliceOrg, model, {
    name: 'us-cases',
    kind: 'file_csv',
    datasource: 'CaseFeed',
    config: { path: csvPath },
  });
  const snapshots = new InputSnapshots(f.db, opts);
  const snap = await snapshots.capture(aliceOrg, model, { connectionName: 'us-cases' });
  const pipelines = new Pipelines(f.db, opts);
  const pipe = await pipelines.register(aliceOrg, model, {
    name: 'case-ingest',
    version: '1.0.0',
    targetDatasource: 'CaseFeed',
    definition: {
      primaryInput: 'raw',
      inputs: [{ alias: 'raw', connectionName: 'us-cases' }],
      steps: [],
      expectations: [{ name: 'pk', kind: 'primary_key', field: 'id', onFailure: 'quarantine_row' }],
    },
  });
  await pipelines.run(aliceOrg, model, { pipelineId: pipe.id, inputSnapshots: { raw: snap.id }, mode: 'full' });
  assert.equal(await drainIndexing(new Indexing(f.db, meta)), 1);

  // Bind an entity resolution record to CASE-US-1
  const er = new EntityResolution(f.db);
  await er.bind(aliceOrg, model, {
    source: 'CaseFeed',
    externalId: 'EXT-US-1',
    target: { type: 'PolicyCase', id: 'CASE-US-1' },
    expectedRevision: 0,
    reason: 'Initial binding',
  });

  // Start HTTP gateway
  const server = createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolveClose => server.close(() => resolveClose())));
  const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const aliceToken = 'alice-tok-'.repeat(4);
  const bobToken = 'bob-tok-00'.repeat(4);
  const noViewToken = 'noview-tk-'.repeat(4);
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    HOST: '127.0.0.1',
    PORT: '0',
    PUBLIC_URL: origin,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: aliceToken,
  });
  const tokenMap = new Map([
    [aliceToken, alice],
    [bobToken, bob],
    [noViewToken, noViewUser],
  ]);
  const { app } = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: value => value },
    doc.id,
    async token => {
      const p = tokenMap.get(token);
      if (!p) throw new Error('bad token');
      return p;
    },
    undefined,
    { dataConnections: opts },
  );
  server.on('request', app);

  // 1. Authorized Alice (group=US) succeeds (200) on all 4 endpoints!
  const ovAlice = await callJson(origin, aliceToken, '/ontology/services/object_view', {
    _ontology: doc.id, _organization: 'sec-org', type: 'PolicyCase',
  });
  assert.equal(ovAlice.status, 200, `object_view must return 200, got ${JSON.stringify(ovAlice.data)}`);
  assert.equal(ovAlice.data.type, 'PolicyCase');

  const propLinAlice = await callJson(origin, aliceToken, '/ontology/services/trace_property_lineage', {
    _ontology: doc.id, _organization: 'sec-org', objectType: 'PolicyCase', property: 'title',
  });
  assert.equal(propLinAlice.status, 200, `trace_property_lineage must return 200, got ${JSON.stringify(propLinAlice.data)}`);
  assert.equal(propLinAlice.data.target, 'object:PolicyCase:prop:title');

  const objLinAlice = await callJson(origin, aliceToken, '/ontology/services/trace_object_lineage', {
    _ontology: doc.id, _organization: 'sec-org', object: { type: 'PolicyCase', id: 'CASE-US-1' },
  });
  assert.equal(objLinAlice.status, 200, `trace_object_lineage must return 200 for allowed row, got ${JSON.stringify(objLinAlice.data)}`);
  assert.equal(objLinAlice.data.records.length, 1);

  const lookupUnbound = await callJson(origin, aliceToken, '/ontology/services/lookup_entity', {
    _ontology: doc.id, _organization: 'sec-org', source: 'CaseFeed', externalId: 'EXT-UNKNOWN-999',
  });
  assert.equal(lookupUnbound.status, 200, `unbound lookup_entity must return 200, got ${JSON.stringify(lookupUnbound.data)}`);
  assert.equal(lookupUnbound.data.bound, false);

  const lookupBound = await callJson(origin, aliceToken, '/ontology/services/lookup_entity', {
    _ontology: doc.id, _organization: 'sec-org', source: 'CaseFeed', externalId: 'EXT-US-1',
  });
  assert.equal(lookupBound.status, 200, `bound lookup_entity must return 200 for allowed row, got ${JSON.stringify(lookupBound.data)}`);
  assert.equal(lookupBound.data.bound, true);
  assert.equal(lookupBound.data.ref.id, 'CASE-US-1');

  // 2. Bob (group=EU) has view_objects, so metadata endpoints succeed (200),
  //    but row-level endpoints on US row CASE-US-1 are DENIED (403)!
  const ovBob = await callJson(origin, bobToken, '/ontology/services/object_view', {
    _ontology: doc.id, _organization: 'sec-org', type: 'PolicyCase',
  });
  assert.equal(ovBob.status, 200);

  const objLinBob = await callJson(origin, bobToken, '/ontology/services/trace_object_lineage', {
    _ontology: doc.id, _organization: 'sec-org', object: { type: 'PolicyCase', id: 'CASE-US-1' },
  });
  assert.equal(objLinBob.status, 403, 'trace_object_lineage must enforce row policy and return 403 for EU user on US case');

  const lookupBob = await callJson(origin, bobToken, '/ontology/services/lookup_entity', {
    _ontology: doc.id, _organization: 'sec-org', source: 'CaseFeed', externalId: 'EXT-US-1',
  });
  assert.equal(lookupBob.status, 403, 'bound lookup_entity must enforce row policy and return 403 for EU user on US case');

  // 3. Unauthorized user lacking view_objects gets 403 on all 4 endpoints!
  for (const [svc, payload] of [
    ['object_view', { _ontology: doc.id, _organization: 'sec-org', type: 'PolicyCase' }],
    ['trace_property_lineage', { _ontology: doc.id, _organization: 'sec-org', objectType: 'PolicyCase', property: 'title' }],
    ['trace_object_lineage', { _ontology: doc.id, _organization: 'sec-org', object: { type: 'PolicyCase', id: 'CASE-US-1' } }],
    ['lookup_entity', { _ontology: doc.id, _organization: 'sec-org', source: 'CaseFeed', externalId: 'EXT-UNKNOWN' }],
  ] as const) {
    const res = await callJson(origin, noViewToken, `/ontology/services/${svc}`, payload);
    assert.equal(res.status, 403, `Unauthorized caller must get 403 on ${svc}`);
  }

  // 4. Optional Playwright check when WORKBENCH_CHROME is set: graceful fallback & keyboard accessibility
  if (process.env.WORKBENCH_CHROME) {
    const browser = await chromium.launch({ executablePath: process.env.WORKBENCH_CHROME, headless: true });
    t.after(() => browser.close());
    const page = await browser.newPage();
    page.setDefaultTimeout(10_000);
    const pageErrors: string[] = [];
    page.on('pageerror', err => pageErrors.push(err.message));

    await page.goto(origin + '/workbench/');
    await page.locator('#welcome-connect').click();
    await page.locator('#login input[type=password]').fill(aliceToken);
    await page.locator('#login').getByRole('button', { name: '连接', exact: true }).click();
    await page.locator('#login').waitFor({ state: 'hidden' });
    await page.locator('#organization-scope').selectOption('sec-org');

    // Policy-bound PolicyCase inspector loads cleanly with keyboard-accessible rows
    const row = page.locator('tbody tr.selectable').first();
    await row.waitFor();
    assert.equal(await row.getAttribute('tabindex'), '0');
    assert.equal(await row.getAttribute('aria-selected'), 'true');
    await page.locator('.inspector-card h2', { hasText: 'US Deal' }).waitFor();

    // Force object_view to fail -> showObject must degrade gracefully to default schema columns with 0 pageerrors!
    await page.route('**/ontology/services/object_view', route =>
      route.fulfill({ status: 500, contentType: 'application/json', body: JSON.stringify({ error: 'Simulated failure' }) }),
    );
    await row.focus();
    await page.keyboard.press('Enter');
    await page.locator('.inspector-card h2', { hasText: 'US Deal' }).waitFor();
    assert.deepEqual(pageErrors, [], `Expected zero unhandled rejections in Workbench, got: ${pageErrors.join('; ')}`);
  }
});

test('P0-3: org-scoped Ontology SQL query returns 0 rows for scope: "owner" ObjectTypes instead of leaking actorOwner rows', async t => {
  const f = await fixture();
  t.after(f.close);
  const doc = securityDoc();
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([
      ['ReadCaseFeed', async () => ({})],
      ['ReadSharedFeed', async () => ({})],
      ['SlowTransform', async () => ({ enriched: 'ok' })],
      ['CountOrgCases', async () => ({ count: 0, scope: '' })],
    ]),
    new Map([
      ['CaseFeed', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }],
      ['SharedFeed', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }],
    ]),
    { effects: new Map([['recordCaseEffect', async () => {}]]) },
  );
  const meta = new Metadata(f.db, doc.id);
  const alice = { owner: 'user:sql-alice', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, alice.owner, [
    ...businessGrants(modelDef),
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  const aliceAccess = await Access.load(f.db, alice);
  const model = await meta.publish(doc, capabilities, aliceAccess);
  const orgs = new Organizations(f.db);
  await orgs.create(aliceAccess, { id: 'sql-org', displayName: 'SQL Org', members: [] });
  await aliceAccess.refresh();

  // Seed a private owner-scoped PrivateNote owned by alice
  await new Objects(f.db, model, aliceAccess).create(
    { type: 'PrivateNote', id: 'NOTE-SECRET-1' },
    { id: 'NOTE-SECRET-1', body: 'My private diary' },
  );

  // Run org-scoped Ontology SQL query against PrivateNote
  const aliceOrg = aliceAccess.forOrganization('sql-org');
  let capturedTypeScopes: Record<string, string[]> | undefined;
  const fakeKernel = {
    supportsSql: async () => true,
    sqlQuery: async (req: { typeScopes?: Record<string, string[]> }) => {
      capturedTypeScopes = req.typeScopes;
      return {
        columns: [{ name: 'id', dataType: 'string' }],
        rows: [],
        rowCount: 0,
        truncated: false,
        executionMs: 1,
        reads: [],
        commit: 0,
      };
    },
  } as unknown as KernelClient;

  const stubResult = await executeOntologySql({
    db: f.db,
    model,
    access: aliceOrg,
    graph: new Objects(f.db, model, aliceOrg),
    query: 'SELECT "id", "body" FROM "PrivateNote"',
    kernel: fakeKernel,
  });
  assert.deepEqual(
    capturedTypeScopes?.PrivateNote,
    [],
    'Org-scoped SQL query must pass empty typeScopes for scope: "owner" types (never falling back to actorOwner)',
  );
  assert.equal(stubResult.rowCount, 0);

  // If native eigos-kernel binary is available locally, verify end-to-end against DataFusion too!
  const kernelBin = process.env.EIGOS_KERNEL_BIN || [
    resolve('kernel/target/debug/eigos-kernel'),
    resolve('kernel/target/release/eigos-kernel'),
  ].find(p => existsSync(p));
  if (kernelBin) {
    const realKernel = await KernelClient.start(kernelBin);
    t.after(() => realKernel.stop());
    await realKernel.load(f.db, model, process.env.EIGOS_TEST_DATABASE_URL!);
    const orgSql = await executeOntologySql({
      db: f.db,
      model,
      access: aliceOrg,
      graph: new Objects(f.db, model, aliceOrg),
      query: 'SELECT "id", "body" FROM "PrivateNote"',
      kernel: realKernel,
    });
    assert.equal(orgSql.rowCount, 0, 'Real DataFusion kernel must return 0 private rows for org-scoped SQL');

    const privateSql = await executeOntologySql({
      db: f.db,
      model,
      access: aliceAccess,
      graph: new Objects(f.db, model, aliceAccess),
      query: 'SELECT "id", "body" FROM "PrivateNote"',
      kernel: realKernel,
    });
    assert.equal(privateSql.rowCount, 1, 'Private-scoped SQL must still see Alice private note');
  }
});

test('Wave 2 P1-1: org-scoped action_effects, object_rules, workflow_runs, shared:public pipeline sync, MCP organization param, online migration, and object_views/object_sets RLS', async t => {
  const f = await fixture();
  t.after(f.close);
  const root = await mkdtemp(join(tmpdir(), 'mdn-p11-'));
  t.after(() => rm(root, { recursive: true, force: true }));

  // 1. Verify online expand-only migration records async-runtime-actor-owner cleanly
  const upgrade = await upgradePublicationStorage(f.db, { mode: 'online' });
  assert.ok(
    upgrade.applied.includes('async-runtime-actor-owner') || upgrade.skipped.includes('async-runtime-actor-owner'),
    'async-runtime-actor-owner migration must be registered in online upgrade steps',
  );

  const deliveredEffects: { caseId: unknown; owner: string; actorOwner?: string }[] = [];
  const doc = securityDoc();
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map<string, FunctionHandler>([
      ['ReadCaseFeed', async () => ({})],
      ['ReadSharedFeed', async () => ({})],
      ['SlowTransform', async () => ({ enriched: 'ok' })],
      ['CountOrgCases', async (_input, ctx) => {
        const page = await ctx.objects.query({ type: 'PolicyCase', limit: 50 });
        return { count: page.items.length, scope: ctx.principal.owner };
      }],
    ]),
    new Map([
      ['CaseFeed', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }],
      ['SharedFeed', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }],
    ]),
    {
      effects: new Map<string, EffectHandler>([
        ['recordCaseEffect', async (payload, ctx) => {
          deliveredEffects.push({
            caseId: payload.caseId,
            owner: ctx.principal.owner,
            actorOwner: (ctx.principal as { actorOwner?: string }).actorOwner,
          });
        }],
      ]),
    },
  );

  const meta = new Metadata(f.db, doc.id);
  const alice = { owner: 'user:p11-alice', scopes: ['ontology:read', 'ontology:write'] };
  const bob = { owner: 'user:p11-bob', scopes: ['ontology:read', 'ontology:write'] };
  const outsider = { owner: 'user:p11-outsider', scopes: ['ontology:read', 'ontology:write'] };
  const fullGrants = [
    ...businessGrants(modelDef),
    { resource: resource(doc.id, 'datasource', 'CaseFeed'), permission: 'ingest_source' as const },
    { resource: resource(doc.id, 'datasource', 'SharedFeed'), permission: 'ingest_source' as const },
    { resource: doc.id, permission: 'edit_definition' as const },
    { resource: doc.id, permission: 'manage_definition' as const },
  ];
  await setGrants(f.db, alice.owner, fullGrants);
  await setGrants(f.db, bob.owner, fullGrants);
  await setGrants(f.db, outsider.owner, fullGrants);

  const aliceAccess = await Access.load(f.db, alice);
  const model = await meta.publish(doc, capabilities, aliceAccess);
  const orgs = new Organizations(f.db);
  await orgs.create(aliceAccess, {
    id: 'async-org',
    displayName: 'Async Org',
    members: [{ memberOwner: bob.owner, role: 'viewer' }],
  });
  await aliceAccess.refresh();
  const aliceOrg = aliceAccess.forOrganization('async-org');

  // Install RLS and test with owner-isolated connection for object_views, object_sets, action_effects, object_rules, workflow_runs!
  await installOwnerIsolation(f.db);

  // 2. Test org-scoped action_effects (enqueue + runOne reconstructs actorOwner!)
  await f.db.withOwner(alice.owner, () =>
    capabilities.actions.apply(
      aliceOrg,
      model,
      'CreateCase',
      { id: 'ORG-CASE-1', title: 'Org Case', region: 'US', status: 'open' },
      'req-org-case-1',
    ),
  );
  const effectRow = (await f.db.query<{ owner: string; actor_owner: string | null }>(
    `SELECT owner, actor_owner FROM ${f.db.schema}.action_effects WHERE request_id='req-org-case-1'`,
  )).rows[0]!;
  assert.equal(effectRow.owner, 'org:async-org');
  assert.equal(effectRow.actor_owner, alice.owner);
  assert.equal(await capabilities.effects.runOne(), true);
  assert.equal(deliveredEffects.length, 1);
  assert.equal(deliveredEffects[0]!.owner, 'org:async-org');
  assert.equal(deliveredEffects[0]!.actorOwner, alice.owner);

  // 3. Test org-scoped object_rules + workflow_runs
  const automation = new Automation(f.db, meta, capabilities.actions);
  const wf = await f.db.withOwner(alice.owner, () =>
    automation.workflow(aliceOrg, model, {
      name: 'Escalate Org Case',
      steps: [{ name: 'esc', action: 'EscalateCase', input: { caseRef: { object: true } } }],
    }),
  );
  const rule = await f.db.withOwner(alice.owner, () =>
    automation.rule(aliceOrg, model, {
      name: 'Auto-escalate open org cases',
      workflow: wf.id,
      enabled: true,
      query: { type: 'PolicyCase', where: { status: 'open' } },
    }),
  );
  const ruleDbRow = (await f.db.query<{ owner: string; actor_owner: string | null }>(
    `SELECT owner, actor_owner FROM ${f.db.schema}.object_rules WHERE id=$1`,
    [rule.id],
  )).rows[0]!;
  assert.equal(ruleDbRow.owner, 'org:async-org');
  assert.equal(ruleDbRow.actor_owner, alice.owner);

  assert.equal(await automation.scanObjectRules(), true);
  const runDbRow = (await f.db.query<{ owner: string; actor_owner: string | null }>(
    `SELECT owner, actor_owner FROM ${f.db.schema}.workflow_runs WHERE owner='org:async-org'`,
  )).rows[0]!;
  assert.equal(runDbRow.owner, 'org:async-org');
  assert.equal(runDbRow.actor_owner, alice.owner);

  assert.equal(await automation.runOne(), true);
  const escalated = await f.db.withOwner(alice.owner, () =>
    new Objects(f.db, model, aliceOrg).read({ type: 'PolicyCase', id: 'ORG-CASE-1' }),
  );
  assert.equal(escalated.properties.status, 'escalated', 'Org-scoped workflow run must mutate org object cleanly');

  // 4. Test shared:public pipeline sync schedule + non-inverted failure backoff for intervalSeconds > 3600
  const opts = { allowedInputRoots: [root], snapshotStorageRoot: join(root, 'snaps') };
  const sharedCsv = join(root, 'shared.csv');
  await writeFile(sharedCsv, 'id,label\nS-1,Public Alpha\n', 'utf8');
  const aliceShared = aliceAccess.forSharedCatalog();
  const connections = new DataConnections(f.db, opts);
  await connections.register(aliceShared, model, {
    name: 'shared-csv',
    kind: 'file_csv',
    datasource: 'SharedFeed',
    config: { path: sharedCsv },
  });
  const pipelines = new Pipelines(f.db, opts);
  const sharedPipe = await pipelines.register(aliceShared, model, {
    name: 'shared-catalog-sync',
    version: '1.0.0',
    targetDatasource: 'SharedFeed',
    definition: {
      primaryInput: 'raw',
      inputs: [{ alias: 'raw', connectionName: 'shared-csv' }],
      steps: [],
      expectations: [{ name: 'pk', kind: 'primary_key', field: 'id', onFailure: 'quarantine_row' }],
    },
  });
  const scheduler = new PipelineSyncScheduler(f.db, opts);
  const sched = await scheduler.configure(aliceShared, model, {
    pipelineId: sharedPipe.id,
    intervalSeconds: 7200, // > 3600s to test non-inverted failure backoff too!
    mode: 'full',
    enabled: true,
    startImmediately: true,
  });
  assert.equal(sched.owner, SHARED_PUBLIC_SCOPE);

  const tick1 = await scheduler.tickOne(meta);
  assert.ok(tick1 && tick1.ok, `shared:public sync tick must succeed, got: ${JSON.stringify(tick1)}`);
  assert.equal(tick1!.owner, SHARED_PUBLIC_SCOPE);

  // Trigger a failure by removing the backing file and check next_run_at >= now + 7200s (not reduced to 3600s!)
  await rm(sharedCsv);
  const failNow = new Date(Date.now() + 10_000);
  await f.db.query(`UPDATE ${f.db.schema}.pipeline_sync_schedules SET next_run_at = $2 WHERE id = $1`, [sched.id, new Date(failNow.getTime() - 1000)]);
  const tickFail = await scheduler.tickOne(meta, failNow);
  assert.ok(tickFail && !tickFail.ok);
  const afterFail = (await f.db.query<{ next_run_at: Date }>(
    `SELECT next_run_at FROM ${f.db.schema}.pipeline_sync_schedules WHERE id=$1`,
    [sched.id],
  )).rows[0]!;
  const delaySec = (afterFail.next_run_at.getTime() - failNow.getTime()) / 1000;
  assert.ok(delaySec >= 7200, `Failure backoff must never shrink below intervalSeconds (7200s); got ${delaySec}s`);

  // 5. Test MCP `organization` param on query_ontology, evaluate_ontology, and apply_ontology_action (including org scenario!)
  //    AND dual X-Foundry-MCP-Request-Id / X-EIGOS-MCP-Request-Id headers!
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    HOST: '127.0.0.1',
    PORT: '0',
    PUBLIC_URL: 'http://127.0.0.1:4780',
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: 't'.repeat(40),
  });
  const { app } = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: value => value },
    doc.id,
    async token => {
      if (token === 'alice-tok') return alice;
      if (token === 'outsider-tok') return outsider;
      throw new Error('bad token');
    },
    undefined,
    { dataConnections: opts },
  );
  const server = createServer(app);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolveClose => server.close(() => resolveClose())));
  const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const mcpQuery = await callMcp(origin, 'alice-tok', 'query_ontology', {
    ontology: doc.id,
    organization: 'async-org',
    query: { type: 'PolicyCase', limit: 20 },
  });
  assert.equal(mcpQuery.isError, false, `MCP query_ontology failed: ${JSON.stringify(mcpQuery.data)}`);
  assert.equal((mcpQuery.data as { items: unknown[] }).items.length, 1);

  // Verify dual MCP request ID headers on timed MCP task call (submit_task / get_task)
  const mcpTimed = await callMcp(origin, 'alice-tok', 'get_task', { taskId: randomUUID() });
  assert.ok(mcpTimed.headers.get('x-foundry-mcp-request-id'), 'Must emit X-Foundry-MCP-Request-Id');
  assert.equal(mcpTimed.headers.get('x-foundry-mcp-request-id'), mcpTimed.headers.get('x-eigos-mcp-request-id'));

  const mcpEval = await callMcp(origin, 'alice-tok', 'evaluate_ontology', {
    ontology: doc.id,
    organization: 'async-org',
    function: 'CountOrgCases',
    input: {},
  });
  assert.equal(mcpEval.isError, false, `MCP evaluate_ontology failed: ${JSON.stringify(mcpEval.data)}`);
  assert.deepEqual(mcpEval.data, { count: 1, scope: 'org:async-org' });

  // Create an org-scoped Scenario, then apply an org-scoped Action inside that Scenario via MCP!
  const orgScenario = await f.db.withOwner(alice.owner, () =>
    new Scenarios(f.db).create(aliceOrg, model, { name: 'org-whatif', requestId: 'scen-req-1' }),
  );
  const mcpAction = await callMcp(origin, 'alice-tok', 'apply_ontology_action', {
    ontology: doc.id,
    organization: 'async-org',
    scenarioId: orgScenario.id,
    action: 'CreateCase',
    requestId: 'mcp-org-scenario-act-1',
    input: { id: 'ORG-CASE-SCEN', title: 'Scenario Case', region: 'US', status: 'draft' },
  });
  assert.equal(mcpAction.isError, false, `MCP apply_ontology_action in org scenario failed: ${JSON.stringify(mcpAction.data)}`);

  // 6. Verify object_views and object_sets RLS policies are installed and enforce isolation + shared readers
  const rlsRole = 'eigos_rls_test_' + randomUUID().replace(/-/g, '').slice(0, 12);
  const rlsDb = await f.db.query(`SELECT current_database() AS db`).then(async () => {
    await f.db.query(`CREATE ROLE ${rlsRole} LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS`);
    await f.db.query(`GRANT USAGE ON SCHEMA ${f.db.schema} TO ${rlsRole}`);
    await f.db.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${f.db.schema} TO ${rlsRole}`);
    const url = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
    url.username = rlsRole;
    url.password = 'synthetic-only';
    const { Database } = await import('../packages/runtime/database.js');
    return new Database(url.toString(), f.db.schema.slice(1, -1), f.db.runtimeId, undefined, true);
  });
  t.after(async () => {
    await rlsDb.close();
    await f.db.query(`REVOKE ALL ON ALL TABLES IN SCHEMA ${f.db.schema} FROM ${rlsRole}`).catch(() => {});
    await f.db.query(`REVOKE USAGE ON SCHEMA ${f.db.schema} FROM ${rlsRole}`).catch(() => {});
    await f.db.query(`DROP ROLE IF EXISTS ${rlsRole}`).catch(() => {});
  });

  // Save a private object_view and private object_set (shared with bob via readers)
  const apps = new Applications(rlsDb);
  await rlsDb.withOwner(alice.owner, () =>
    apps.saveView(aliceAccess, model, {
      type: 'PrivateNote',
      title: 'Alice Private View',
      properties: ['id', 'body'],
      links: [],
      actions: [],
      revision: 0,
    }),
  );
  const sets = new ObjectSets(rlsDb);
  const sharedSet = await rlsDb.withOwner(alice.owner, () =>
    sets.save(aliceAccess, model, {
      requestId: 'set-rls-1',
      name: 'Alice Shared Notes',
      mode: 'dynamic',
      set: { op: 'query', query: { type: 'PrivateNote' } },
      readers: [bob.owner],
    }),
  );
  // Outsider sees 0 rows in both object_views and object_sets under RLS!
  const outsiderViews = await rlsDb.withOwner(outsider.owner, () =>
    rlsDb.query<{ cnt: number }>(`SELECT count(*)::int AS cnt FROM ${f.db.schema}.object_views`),
  );
  assert.equal(outsiderViews.rows[0]!.cnt, 0, 'Outsider must see 0 rows in object_views under RLS');
  const outsiderSets = await rlsDb.withOwner(outsider.owner, () =>
    rlsDb.query<{ cnt: number }>(`SELECT count(*)::int AS cnt FROM ${f.db.schema}.object_sets`),
  );
  assert.equal(outsiderSets.rows[0]!.cnt, 0, 'Outsider must see 0 rows in object_sets under RLS');

  // Bob (explicit reader on private object_set) CAN still read the shared object_set under RLS!
  const bobSets = await rlsDb.withOwner(bob.owner, () =>
    rlsDb.query<{ id: string }>(`SELECT id FROM ${f.db.schema}.object_sets WHERE id=$1`, [sharedSet.id]),
  );
  assert.equal(bobSets.rows.length, 1, 'Explicit reader must still see shared private object_set under RLS');
});

test('Wave 2 P1-2/P1-4/P1-5: orphaned _uploads retention, wasm_row_transform timeout, Worker lane separation & loop resilience', async t => {
  const f = await fixture();
  t.after(f.close);
  const root = await mkdtemp(join(tmpdir(), 'mdn-p12-'));
  t.after(() => rm(root, { recursive: true, force: true }));

  const doc = securityDoc();
  const modelDef = new Ontology(doc);
  let transformAborted = false;
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map<string, FunctionHandler>([
      ['ReadCaseFeed', async () => ({})],
      ['ReadSharedFeed', async () => ({})],
      ['CountOrgCases', async () => ({ count: 0, scope: '' })],
      ['SlowTransform', async (_input, ctx) => {
        await new Promise<void>((_resolve, reject) => {
          const onAbort = () => {
            transformAborted = true;
            reject(ctx.signal.reason ?? new Error('Aborted'));
          };
          if (ctx.signal.aborted) onAbort();
          else ctx.signal.addEventListener('abort', onAbort, { once: true });
        });
        return { enriched: 'never' };
      }],
    ]),
    new Map([
      ['CaseFeed', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }],
      ['SharedFeed', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }],
    ]),
    { effects: new Map([['recordCaseEffect', async () => {}]]) },
  );
  const meta = new Metadata(f.db, doc.id);
  const alice = { owner: 'user:p12-alice', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, alice.owner, [
    ...businessGrants(modelDef),
    { resource: resource(doc.id, 'datasource', 'CaseFeed'), permission: 'ingest_source' },
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  const access = await Access.load(f.db, alice);
  const model = await meta.publish(doc, capabilities, access);

  // 1. SnapshotPayloadRetention prunes old unreferenced _uploads files while keeping referenced + fresh files
  const snapRoot = join(root, 'snaps');
  const opts = { allowedInputRoots: [root], snapshotStorageRoot: snapRoot, functions: capabilities.functions, wasmRowTransformTimeoutMs: 120 };
  const connections = new DataConnections(f.db, opts);

  const activeUpload = await connections.stageUpload(access, model, Buffer.from('id,title,region,status\nc1,Active,US,open\n'), { filename: 'active.csv' });
  await connections.register(access, model, {
    name: 'active-upload-conn',
    kind: 'file_csv',
    datasource: 'CaseFeed',
    config: { path: activeUpload.path },
  });
  const orphanOld = await connections.stageUpload(access, model, Buffer.from('id,title,region,status\nc2,OldOrphan,US,open\n'), { filename: 'orphan-old.csv' });
  const orphanFresh = await connections.stageUpload(access, model, Buffer.from('id,title,region,status\nc3,FreshOrphan,US,open\n'), { filename: 'orphan-fresh.csv' });

  const ownerHash = createHash('sha256').update(alice.owner).digest('hex').slice(0, 24);
  const ontHash = createHash('sha256').update(doc.id).digest('hex').slice(0, 24);
  const uploadDir = join(snapRoot, '_uploads', ownerHash, ontHash);
  const activeDisk = join(uploadDir, activeUpload.path.slice('upload:'.length));
  const orphanOldDisk = join(uploadDir, orphanOld.path.slice('upload:'.length));
  const orphanFreshDisk = join(uploadDir, orphanFresh.path.slice('upload:'.length));

  const now = new Date();
  const twoDaysAgo = new Date(now.getTime() - 48 * 3600_000);
  const oneHourAgo = new Date(now.getTime() - 3600_000);
  utimesSync(activeDisk, twoDaysAgo, twoDaysAgo);
  utimesSync(orphanOldDisk, twoDaysAgo, twoDaysAgo);
  utimesSync(orphanFreshDisk, oneHourAgo, oneHourAgo);

  const retention = new SnapshotPayloadRetention(f.db, snapRoot);
  const dry = await retention.prune({ days: 7, now, dryRun: true });
  assert.equal(dry.orphanedUploads, 1, 'Dry run must report 1 orphaned old upload');
  assert.equal(existsSync(orphanOldDisk), true);

  const real = await retention.prune({ days: 7, now });
  assert.equal(real.orphanedUploads, 1);
  assert.equal(existsSync(orphanOldDisk), false, 'Old unreferenced upload must be deleted');
  assert.equal(existsSync(activeDisk), true, 'Upload referenced by active data_connection must stay');
  assert.equal(existsSync(orphanFreshDisk), true, 'Fresh unreferenced upload within TTL must stay');

  // 2. wasm_row_transform binds AbortSignal.timeout(...) so hanging transforms abort cleanly
  const snapshots = new InputSnapshots(f.db, opts);
  const snap = await snapshots.capture(access, model, { connectionName: 'active-upload-conn' });
  const pipelines = new Pipelines(f.db, opts);
  const preview = await pipelines.preview(access, model, {
    targetDatasource: 'CaseFeed',
    inputSnapshots: { raw: snap.id },
    definition: {
      primaryInput: 'raw',
      inputs: [{ alias: 'raw', connectionName: 'active-upload-conn' }],
      steps: [
        { id: 'slow', kind: 'wasm_row_transform', functionName: 'SlowTransform', inputFields: ['id'], outputFields: ['enriched'] },
      ],
      expectations: [],
    },
  });
  assert.equal(transformAborted, true, 'Slow wasm_row_transform must receive an aborted signal from AbortSignal.timeout');
  assert.equal(preview.quarantinedRows, 1);

  // 3. Worker separates pipelineSync from scheduled lane AND recovers from transient consume errors
  let releaseSync!: () => void;
  let syncStarted!: () => void;
  const syncStartedPromise = new Promise<void>(r => { syncStarted = r; });
  const syncGate = new Promise<void>(r => { releaseSync = r; });
  let scheduledPromotions = 0;
  let promoteDone!: () => void;
  const promoteDonePromise = new Promise<void>(r => { promoteDone = r; });

  const tasks = new Tasks(f.db, meta);
  let transientClaimFailures = 1;
  const origClaim = tasks.claim.bind(tasks);
  tasks.claim = async (lane) => {
    if (lane === 'scheduled' && transientClaimFailures > 0) {
      transientClaimFailures--;
      throw new Error('Simulated transient DB disconnect');
    }
    return origClaim(lane);
  };

  const worker = new Worker(
    tasks,
    { run: async () => null },
    {
      promoteOne: async () => {
        scheduledPromotions++;
        if (scheduledPromotions >= 2) promoteDone();
        return false;
      },
    },
    { run: async () => null },
    5000,
    {
      tickOne: async () => {
        syncStarted();
        await syncGate;
        return false;
      },
    },
  );
  const workerRun = worker.run();
  try {
    await Promise.race([syncStartedPromise, delay(3000).then(() => { throw new Error('pipelineSync never started'); })]);
    // Even while pipelineSync.tickOne() is blocked indefinitely AND claim threw a transient error,
    // the scheduled lane recovers and continues promoting scheduled actions!
    await Promise.race([promoteDonePromise, delay(5000).then(() => { throw new Error('Scheduled lane was starved or crashed'); })]);
    assert.ok(scheduledPromotions >= 2);
  } finally {
    releaseSync();
    worker.stop();
    await workerRun;
  }

  // 4. dispatchAutomation isolates transient errors in cleanup/scan/run loops without crashing siblings
  const dispCtrl = new AbortController();
  let scanErrors = 0;
  let scanRecovered = false;
  let runCount = 0;
  let bothOk!: () => void;
  const bothOkPromise = new Promise<void>(r => { bothOk = r; });
  const checkDone = () => { if (scanRecovered && runCount >= 2) bothOk(); };

  const disp = dispatchAutomation({
    cleanup: async () => ({ more: false }),
    scans: [
      async () => {
        if (scanErrors === 0) {
          scanErrors++;
          throw new Error('Transient scan DB glitch');
        }
        scanRecovered = true;
        checkDone();
        return false;
      },
    ],
    run: async () => {
      runCount++;
      checkDone();
      return false;
    },
  }, dispCtrl.signal, 50);
  try {
    await Promise.race([bothOkPromise, delay(4000).then(() => { throw new Error('dispatchAutomation failed to recover after transient scan error'); })]);
    assert.equal(scanRecovered, true);
    assert.ok(runCount >= 2);
  } finally {
    dispCtrl.abort();
    await disp;
  }
});
