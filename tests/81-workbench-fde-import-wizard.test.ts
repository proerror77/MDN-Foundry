import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import { chromium } from 'playwright-core';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { Lineage, Pipelines } from '../packages/runtime/pipelines.js';
import { fixture } from './platform-fixture.js';

function crmImportDocument(): OntologyDocument {
  return {
    id: 'FdeImportLab',
    version: '1',
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [
      {
        apiName: 'ReadCustomerDeals',
        description: 'Synthetic deal feed',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'DealSource',
      },
    ],
    objectTypes: [
      {
        apiName: 'CustomerDeal',
        displayName: '客户商机',
        description: 'Imported customer deal',
        primaryKey: 'dealId',
        titleProperty: 'customerName',
        scope: 'organization',
        interfaces: {},
        properties: {
          dealId: { description: '商机编号', required: true, schema: { type: 'string' } },
          customerName: { description: '客户名称', required: true, schema: { type: 'string' } },
          status: { description: '商机状态', required: true, schema: { type: 'string' } },
          dealAmount: { description: '商机金额', required: true, schema: { type: 'number' } },
          priorityRank: { description: '优先级', required: false, schema: { type: 'integer' } },
          isVip: { description: '是否 VIP', required: false, schema: { type: 'boolean' } },
          note: { description: '备注', required: false, schema: { type: 'string' } },
        },
      },
    ],
    dataSources: [
      {
        apiName: 'CustomerDealFeed',
        objectType: 'CustomerDeal',
        function: 'ReadCustomerDeals',
        properties: {
          dealId: 'dealId',
          customerName: 'customerName',
          status: 'status',
          dealAmount: 'dealAmount',
          priorityRank: 'priorityRank',
          isVip: 'isVip',
          note: 'note',
        },
      },
    ],
  };
}

async function setupImportLab(t: import('node:test').TestContext, opts: { maxUploadBytes?: number; includeSnapshotAsInputRoot?: boolean } = {}) {
  const f = await fixture();
  t.after(f.close);
  const doc = crmImportDocument();
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([['ReadCustomerDeals', async () => ({})]]),
    new Map([['CustomerDealFeed', { async assertCurrent() {}, async apply() { throw new Error('Unexpected direct source write'); } }]]),
  );
  const meta = new Metadata(f.db, doc.id);
  const publisher = { owner: 'user:fde-admin', scopes: ['ontology:read', 'ontology:write'] };
  const readOnlyUser = { owner: 'user:fde-readonly', scopes: ['ontology:read'] };
  const noEditUser = { owner: 'user:fde-noedit', scopes: ['ontology:read', 'ontology:write'] };
  const otherTenant = { owner: 'user:fde-other', scopes: ['ontology:read', 'ontology:write'] };
  const orgViewer = { owner: 'user:fde-org-viewer', scopes: ['ontology:read', 'ontology:write'] };

  const adminGrants = [
    ...businessGrants(modelDef),
    { resource: resource(doc.id, 'datasource', 'CustomerDealFeed'), permission: 'ingest_source' as const },
    { resource: doc.id, permission: 'edit_definition' as const },
    { resource: doc.id, permission: 'manage_definition' as const },
  ];
  await setGrants(f.db, publisher.owner, adminGrants);
  await setGrants(f.db, otherTenant.owner, adminGrants);
  await setGrants(f.db, readOnlyUser.owner, adminGrants);
  await setGrants(f.db, noEditUser.owner, businessGrants(modelDef));
  await setGrants(f.db, orgViewer.owner, adminGrants);

  const pubAccess = await Access.load(f.db, publisher);
  const published = await meta.publish(doc, capabilities, pubAccess);

  const orgs = new Organizations(f.db);
  await orgs.create(pubAccess, {
    id: 'acme-fde',
    displayName: 'ACME FDE Workspace',
    members: [{ memberOwner: orgViewer.owner, role: 'viewer' }],
  });
  await pubAccess.refresh();

  const root = await mkdtemp(join(tmpdir(), 'foundry-fde-import-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const snapshotDir = join(root, 'snapshots');
  const allowedDir = join(root, 'allowed');

  const dataConnectionOptions = {
    snapshotStorageRoot: snapshotDir,
    allowedInputRoots: opts.includeSnapshotAsInputRoot ? [snapshotDir, allowedDir] : [],
    ...(opts.maxUploadBytes !== undefined ? { maxUploadBytes: opts.maxUploadBytes } : {}),
  };

  const tokens: Record<string, typeof publisher> = {
    ['tok-admin-'.repeat(4)]: publisher,
    ['tok-readonly-'.repeat(4)]: readOnlyUser,
    ['tok-noedit-'.repeat(4)]: noEditUser,
    ['tok-other-'.repeat(4)]: otherTenant,
    ['tok-orgviewer-'.repeat(4)]: orgViewer,
  };

  const server = createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const origin = 'http://127.0.0.1:' + (server.address() as AddressInfo).port;
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    PUBLIC_URL: origin,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: 'tok-admin-'.repeat(4),
  });
  const host = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: value => value },
    doc.id,
    async supplied => {
      const p = tokens[supplied];
      if (!p) throw new Error('Invalid token');
      return p;
    },
    undefined,
    { dataConnections: dataConnectionOptions },
  );
  server.on('request', host.app);

  return {
    f,
    doc,
    published,
    origin,
    root,
    snapshotDir,
    allowedDir,
    dataConnectionOptions,
    publisher,
    otherTenant,
    adminToken: 'tok-admin-'.repeat(4),
    readOnlyToken: 'tok-readonly-'.repeat(4),
    noEditToken: 'tok-noedit-'.repeat(4),
    otherToken: 'tok-other-'.repeat(4),
    orgViewerToken: 'tok-orgviewer-'.repeat(4),
  };
}

async function uploadRaw(
  origin: string,
  token: string | null,
  body: Buffer | string,
  headers: Record<string, string> = {},
  query = '',
) {
  const res = await fetch(`${origin}/ontology/pipeline-uploads${query}`, {
    method: 'POST',
    headers: {
      ...(token ? { Authorization: `Bearer ${token}` } : {}),
      'Content-Type': 'application/octet-stream',
      ...headers,
    },
    body: typeof body === 'string' ? body : new Uint8Array(body),
  });
  return { status: res.status, data: await res.json().catch(() => ({})) };
}

async function callService(origin: string, token: string, op: string, body: Record<string, unknown>) {
  const res = await fetch(`${origin}/ontology/services/${op}`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  return { status: res.status, data: await res.json().catch(() => ({})) };
}

test('upload endpoint enforces auth, RBAC, organization write scope, size limits, path traversal, binary/malformed rejection, and tenant isolation', async t => {
  const lab = await setupImportLab(t, { maxUploadBytes: 2048, includeSnapshotAsInputRoot: true });
  const validCsv = 'deal_id,customer_name,deal_amount\nD-1,北辰科技,1200\n';

  // 1. Unauthenticated -> 401
  assert.equal((await uploadRaw(lab.origin, null, validCsv, { 'x-upload-filename': 'leads.csv' })).status, 401);

  // 2. Read-only token (missing ontology:write) -> 403
  assert.equal((await uploadRaw(lab.origin, lab.readOnlyToken, validCsv, { 'x-upload-filename': 'leads.csv' })).status, 403);

  // 3. Missing edit_definition permission -> 403
  assert.equal((await uploadRaw(lab.origin, lab.noEditToken, validCsv, { 'x-upload-filename': 'leads.csv' })).status, 403);

  // 4. Organization viewer trying to upload into organization scope -> 403
  assert.equal(
    (await uploadRaw(lab.origin, lab.orgViewerToken, validCsv, { 'x-upload-filename': 'leads.csv' }, '?organization=acme-fde')).status,
    403,
  );

  // 5. Oversized payload (> 2048 bytes) -> 413
  const bigCsv = 'deal_id,customer_name,deal_amount\n' + 'D-1,ACME,100\n'.repeat(300);
  assert.equal((await uploadRaw(lab.origin, lab.adminToken, bigCsv, { 'x-upload-filename': 'big.csv' })).status, 413);

  // 6. Path traversal in filename -> 400
  const traversalFilename = await uploadRaw(lab.origin, lab.adminToken, validCsv, {
    'x-upload-filename': encodeURIComponent('../../etc/passwd.csv'),
  });
  assert.equal(traversalFilename.status, 400);
  assert.match(String(traversalFilename.data.error), /path separators|traversal/i);

  // 7. Binary garbage (NUL bytes & invalid UTF-8) -> 400
  const binaryPng = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0xff, 0xfe]);
  const binRes = await uploadRaw(lab.origin, lab.adminToken, binaryPng, { 'x-upload-filename': 'fake.csv' });
  assert.equal(binRes.status, 400);
  assert.match(String(binRes.data.error), /binary|UTF-8/i);

  const badUtf8 = Buffer.from([0x61, 0x2c, 0x62, 0x0a, 0xc3, 0x28]);
  assert.equal((await uploadRaw(lab.origin, lab.adminToken, badUtf8, { 'x-upload-filename': 'bad-utf8.csv' })).status, 400);

  // 8. Empty file, empty CSV header, duplicate CSV header, header-only CSV, unterminated quote -> 400
  assert.equal((await uploadRaw(lab.origin, lab.adminToken, '', { 'x-upload-filename': 'empty.csv' })).status, 400);
  const emptyHdr = await uploadRaw(lab.origin, lab.adminToken, 'id,,name\n1,x,y\n', { 'x-upload-filename': 'badhdr.csv' });
  assert.equal(emptyHdr.status, 400);
  assert.match(String(emptyHdr.data.error), /empty column name/i);

  const dupHdr = await uploadRaw(lab.origin, lab.adminToken, 'id,name,name\n1,a,b\n', { 'x-upload-filename': 'duphdr.csv' });
  assert.equal(dupHdr.status, 400);
  assert.match(String(dupHdr.data.error), /duplicate column/i);

  assert.equal((await uploadRaw(lab.origin, lab.adminToken, 'id,name\n', { 'x-upload-filename': 'nodata.csv' })).status, 400);
  assert.equal((await uploadRaw(lab.origin, lab.adminToken, 'id,name\n1,"unterminated\n', { 'x-upload-filename': 'badquote.csv' })).status, 400);

  // 9. Malformed JSON, non-array JSON, malformed NDJSON -> 400
  assert.equal((await uploadRaw(lab.origin, lab.adminToken, '{bad json', { 'x-upload-filename': 'bad.json' })).status, 400);
  assert.equal((await uploadRaw(lab.origin, lab.adminToken, '{"id":"1"}', { 'x-upload-filename': 'obj.json' })).status, 400);
  assert.equal((await uploadRaw(lab.origin, lab.adminToken, '[]', { 'x-upload-filename': 'empty.json' })).status, 400);
  assert.equal((await uploadRaw(lab.origin, lab.adminToken, '{"id":"1"}\n{broken}\n', { 'x-upload-filename': 'bad.ndjson' })).status, 400);

  // 10. UTF-8 BOM handling succeeds cleanly with clean header name 'deal_id'
  const bomCsv = Buffer.concat([Buffer.from([0xef, 0xbb, 0xbf]), Buffer.from(validCsv, 'utf8')]);
  const bomUpload = await uploadRaw(lab.origin, lab.adminToken, bomCsv, { 'x-upload-filename': 'bom_deals.csv' });
  assert.equal(bomUpload.status, 200);
  assert.match(String(bomUpload.data.path), /^upload:[0-9a-f-]{36}\.csv$/);
  assert.equal(bomUpload.data.schema.columns[0].name, 'deal_id');
  assert.equal(bomUpload.data.rowCount, 1);
  assert.equal(bomUpload.data.sampleRows.length, 1);

  // 11. Path traversal in register_data_connection upload: path -> 403
  const badUploadRef = await callService(lab.origin, lab.adminToken, 'register_data_connection', {
    name: 'bad-ref',
    kind: 'file_csv',
    datasource: 'CustomerDealFeed',
    config: { path: 'upload:../../etc/passwd' },
  });
  assert.equal(badUploadRef.status, 403);

  // 12. Cross-tenant isolation: another tenant cannot reference admin's staged upload via upload: OR via raw _uploads path even when snapshotDir is in allowedInputRoots
  const crossRef = await callService(lab.origin, lab.otherToken, 'register_data_connection', {
    name: 'stolen-ref',
    kind: 'file_csv',
    datasource: 'CustomerDealFeed',
    config: { path: bomUpload.data.path },
  });
  assert.equal(crossRef.status, 404);

  const rawUploadsEscape = await callService(lab.origin, lab.otherToken, 'register_data_connection', {
    name: 'raw-uploads-bypass',
    kind: 'file_csv',
    datasource: 'CustomerDealFeed',
    config: { path: join(lab.snapshotDir, '_uploads') },
  });
  assert.equal(rawUploadsEscape.status, 403);
});

test('JSON/NDJSON uploads, declarative map_fields (coercion, defaults, swap, unmap, dedup), quarantine, lineage, and idempotent re-run', async t => {
  const lab = await setupImportLab(t);
  const org = 'acme-fde';

  // Upload JSON array into organization scope (works even with allowedInputRoots: [])
  const jsonPayload = JSON.stringify([
    { ext_id: ' D-101 ', company_name: ' 星河制造 ', amount_str: '9800.5', rank: '1', vip_flag: 'true', note: '', extra_leak: 'should_not_appear' },
    { ext_id: 'D-101', company_name: '星河制造重复', amount_str: '9800.5', rank: '1', vip_flag: 'true', note: '' },
    { ext_id: 'D-102', company_name: '深蓝物流', amount_str: 'not-a-number', rank: '2', vip_flag: 'false', note: 'bad amount' },
    { ext_id: 'D-103', company_name: '晨光能源', amount_str: '4500', rank: '', vip_flag: 'false', note: '' },
  ]);
  const uploaded = await uploadRaw(lab.origin, lab.adminToken, jsonPayload, { 'x-upload-filename': 'deals.json' }, `?organization=${org}`);
  assert.equal(uploaded.status, 200);
  assert.equal(uploaded.data.detectedFormat, 'json');
  assert.equal(uploaded.data.rowCount, 4);

  // Draft preview_pipeline WITHOUT registering any connection/snapshot/pipeline yet
  const definition = {
    primaryInput: 'raw',
    inputs: [{ alias: 'raw', connectionName: 'deals-json-conn' }],
    steps: [
      {
        id: 'map_columns',
        kind: 'map_fields',
        dropUnmapped: true,
        mappings: [
          { targetField: 'dealId', sourceField: 'ext_id', trim: true, unicodeNfc: true, cast: 'string', omitEmpty: false },
          { targetField: 'customerName', sourceField: 'company_name', trim: true, unicodeNfc: true, cast: 'string', omitEmpty: false },
          { targetField: 'status', defaultValue: 'open', cast: 'string', omitEmpty: false },
          { targetField: 'dealAmount', sourceField: 'amount_str', trim: true, cast: 'number', omitEmpty: false },
          { targetField: 'priorityRank', sourceField: 'rank', trim: true, cast: 'integer', omitEmpty: true },
          { targetField: 'isVip', sourceField: 'vip_flag', trim: true, cast: 'boolean', omitEmpty: true },
          // Deliberately omit 'note' mapping to prove unmapped CSV/JSON column does not leak when dropUnmapped=true
        ],
      },
      {
        id: 'dedup_pk',
        kind: 'deduplicate',
        keys: ['dealId'],
        onDuplicate: 'merge_into_winner',
        reason: 'pk_dedup',
      },
    ],
    expectations: [
      { name: 'pk-present', kind: 'primary_key', field: 'dealId', onFailure: 'quarantine_row' },
      { name: 'name-required', kind: 'not_null', field: 'customerName', onFailure: 'quarantine_row' },
    ],
  };

  const preview = await callService(lab.origin, lab.adminToken, 'preview_pipeline', {
    _organization: org,
    targetDatasource: 'CustomerDealFeed',
    definition,
    draftInputs: { raw: { kind: 'staged_upload', path: uploaded.data.path } },
    sampleLimit: 10,
  });
  assert.equal(preview.status, 200, JSON.stringify(preview.data));
  assert.equal(preview.data.inputRows, 4);
  assert.equal(preview.data.emittedRows, 2);
  assert.equal(preview.data.mergedRows, 1);
  assert.equal(preview.data.quarantinedRows, 1);
  assert.equal(preview.data.sampleEmitted[0].dealId, 'D-101');
  assert.equal(preview.data.sampleEmitted[0].customerName, '星河制造');
  assert.equal(preview.data.sampleEmitted[0].status, 'open');
  assert.equal(preview.data.sampleEmitted[0].dealAmount, 9800.5);
  assert.equal(preview.data.sampleEmitted[0].priorityRank, 1);
  assert.equal(preview.data.sampleEmitted[0].isVip, true);
  assert.equal('note' in preview.data.sampleEmitted[0], false, 'Unmapped column must not leak');
  assert.equal('priorityRank' in preview.data.sampleEmitted[1], false, 'Empty optional integer must be omitted');
  assert.equal(preview.data.sampleQuarantined.length, 1);
  assert.equal(preview.data.sampleQuarantined[0].reasonCode, 'ontology_mapping_error');

  // Verify zero pipelines/connections were persisted by draft preview
  assert.equal((await callService(lab.origin, lab.adminToken, 'list_pipelines', { _organization: org })).data.items.length, 0);

  // Full governed execution: register connection -> capture snapshot -> register pipeline -> run pipeline -> index
  const conn = await callService(lab.origin, lab.adminToken, 'register_data_connection', {
    _organization: org,
    name: 'deals-json-conn',
    kind: 'file_csv',
    datasource: 'CustomerDealFeed',
    config: { path: uploaded.data.path },
  });
  assert.equal(conn.status, 200);

  const probe = await callService(lab.origin, lab.adminToken, 'probe_data_connection', {
    _organization: org,
    connectionName: 'deals-json-conn',
  });
  assert.equal(probe.status, 200);
  assert.equal(probe.data.sampleRows.length, 4);

  const snap = await callService(lab.origin, lab.adminToken, 'capture_input_snapshot', {
    _organization: org,
    connectionName: 'deals-json-conn',
  });
  assert.equal(snap.status, 200);
  assert.equal(snap.data.rowCount, 4);

  const pipe = await callService(lab.origin, lab.adminToken, 'register_pipeline', {
    _organization: org,
    name: 'import-deals-json',
    version: '1.0.0',
    targetDatasource: 'CustomerDealFeed',
    definition,
  });
  assert.equal(pipe.status, 200);

  const run1 = await callService(lab.origin, lab.adminToken, 'run_pipeline', {
    _organization: org,
    pipelineId: pipe.data.id,
    inputSnapshots: { raw: snap.data.id },
    mode: 'full',
  });
  assert.equal(run1.status, 200);
  assert.equal(run1.data.emittedRows, 2);
  assert.equal(run1.data.mergedRows, 1);
  assert.equal(run1.data.quarantinedRows, 1);

  const indexer = new Indexing(lab.f.db);
  while (await indexer.runOne()) { /* drain */ }

  // Verify Lineage traces Ontology property back to uploaded source column
  const lineage = await callService(lab.origin, lab.adminToken, 'trace_property_lineage', {
    _organization: org,
    objectType: 'CustomerDeal',
    property: 'customerName',
  });
  assert.equal(lineage.status, 200);
  assert.ok(lineage.data.inputFields.some((ref: string) => ref.endsWith(':col:company_name')), JSON.stringify(lineage.data));

  // Verify idempotent re-run produces identical objects without duplicates
  const run2 = await callService(lab.origin, lab.adminToken, 'run_pipeline', {
    _organization: org,
    pipelineId: pipe.data.id,
    inputSnapshots: { raw: snap.data.id },
    mode: 'full',
  });
  assert.equal(run2.status, 200);
  while (await indexer.runOne()) { /* drain */ }

  const adminAccess = (await Access.load(lab.f.db, lab.publisher)).forOrganization(org);
  const objects = new Objects(lab.f.db, lab.published, adminAccess);
  const queried = await objects.query({ type: 'CustomerDeal' });
  assert.equal(queried.items.length, 2);
  const d101 = queried.items.find(item => item.ref.id === 'D-101');
  assert.equal(d101?.properties.customerName, '星河制造');
  assert.equal(d101?.properties.status, 'open');
  assert.equal(d101?.properties.dealAmount, 9800.5);
  assert.equal(d101?.properties.priorityRank, 1);
  assert.equal(d101?.properties.isVip, true);

  // Also test NDJSON upload + simultaneous column swap (dealId <-> customerName) in map_fields without collision
  const ndjson = '{"dealId":"天穹智能","customerName":"N-1","dealAmount":"500"}\n{"dealId":"极光数据","customerName":"N-2","dealAmount":"600"}\n';
  const ndUp = await uploadRaw(lab.origin, lab.adminToken, ndjson, { 'x-upload-filename': 'swap.ndjson' }, `?organization=${org}`);
  assert.equal(ndUp.status, 200);
  assert.equal(ndUp.data.detectedFormat, 'ndjson');
  assert.equal(ndUp.data.rowCount, 2);

  const swapPreview = await callService(lab.origin, lab.adminToken, 'preview_pipeline', {
    _organization: org,
    targetDatasource: 'CustomerDealFeed',
    definition: {
      primaryInput: 'raw',
      inputs: [{ alias: 'raw', connectionName: 'swap-ndjson' }],
      steps: [
        {
          id: 'swap_map',
          kind: 'map_fields',
          dropUnmapped: true,
          mappings: [
            { targetField: 'dealId', sourceField: 'customerName', trim: true, cast: 'string', omitEmpty: false },
            { targetField: 'customerName', sourceField: 'dealId', trim: true, cast: 'string', omitEmpty: false },
            { targetField: 'status', defaultValue: 'open', cast: 'string', omitEmpty: false },
            { targetField: 'dealAmount', sourceField: 'dealAmount', trim: true, cast: 'number', omitEmpty: false },
          ],
        },
      ],
      expectations: [],
    },
    draftInputs: { raw: { kind: 'staged_upload', path: ndUp.data.path } },
    sampleLimit: 10,
  });
  assert.equal(swapPreview.status, 200);
  assert.equal(swapPreview.data.emittedRows, 2);
  assert.equal(swapPreview.data.sampleEmitted[0].dealId, 'N-1');
  assert.equal(swapPreview.data.sampleEmitted[0].customerName, '天穹智能');
});

test('import-wizard pure helpers auto-match columns, suggest SemVer bumps, and build valid map_fields definitions', async () => {
  const mod = await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/import-wizard.js')).href) as {
    autoMatchColumns: (cols: { name: string; type: string }[], ds: unknown, ot: unknown) => Record<string, { sourceField: string; defaultText: string }>;
    suggestNextPipelineVersion: (name: string, existing: { name: string; version: string }[]) => string;
    buildImportPipelineDefinition: (args: Record<string, unknown>) => { steps: Record<string, unknown>[]; expectations: Record<string, unknown>[] };
  };
  const doc = crmImportDocument();
  const ds = doc.dataSources[0]!;
  const ot = doc.objectTypes[0]!;

  const matched = mod.autoMatchColumns(
    [
      { name: 'deal_id', type: 'string' },
      { name: 'Customer_Name', type: 'string' },
      { name: 'DEAL-AMOUNT', type: 'number' },
      { name: 'is_vip', type: 'boolean' },
    ],
    ds,
    ot,
  );
  assert.equal(matched.dealId!.sourceField, 'deal_id');
  assert.equal(matched.customerName!.sourceField, 'Customer_Name');
  assert.equal(matched.dealAmount!.sourceField, 'DEAL-AMOUNT');
  assert.equal(matched.isVip!.sourceField, 'is_vip');
  assert.equal(matched.status!.sourceField, '');

  assert.equal(mod.suggestNextPipelineVersion('import-deals', []), '1.0.0');
  assert.equal(
    mod.suggestNextPipelineVersion('import-deals', [
      { name: 'import-deals', version: '1.0.0' },
      { name: 'import-deals', version: '1.0.2' },
    ]),
    '1.0.3',
  );

  matched.status!.defaultText = 'open';
  const def = mod.buildImportPipelineDefinition({
    connectionName: 'upload-test',
    dataSource: ds,
    objectType: ot,
    mappings: matched,
    deduplicateByPk: true,
    trim: true,
    unicodeNfc: true,
  });
  assert.equal(def.steps.length, 2);
  assert.equal(def.steps[0]!.kind, 'map_fields');
  assert.equal(def.steps[1]!.kind, 'deduplicate');
  assert.ok(def.expectations.some(e => e.kind === 'primary_key' && e.field === 'dealId'));
});

test('Playwright E2E: FDE uploads CSV with valid + invalid rows via Workbench Import Wizard, previews, imports, inspects quarantine and explores objects', {
  skip: !process.env.WORKBENCH_CHROME && 'Set WORKBENCH_CHROME to run the real browser',
}, async t => {
  const lab = await setupImportLab(t);

  // Create a local CSV fixture (UTF-8 BOM, snake_case columns, 2 valid rows + 1 duplicate row + 1 invalid row with non-numeric deal_amount)
  const csvFixturePath = join(lab.root, 'customer_deals.csv');
  const csvText = [
    'deal_id,customer_name,deal_amount,priority_rank,is_vip',
    'DEAL-001, 北辰工业 ,15000,1,true',
    'DEAL-001,北辰工业重复,15000,1,true',
    'DEAL-002,华光半导体,8200.5,,false',
    'DEAL-BAD,异常商机,not-a-number,3,false',
  ].join('\n') + '\n';
  await writeFile(csvFixturePath, Buffer.concat([Buffer.from([0xef, 0xbb, 0xbf]), Buffer.from(csvText, 'utf8')]));

  const browser = await chromium.launch({ executablePath: process.env.WORKBENCH_CHROME, headless: true });
  t.after(() => browser.close());
  const page = await browser.newPage();
  page.setDefaultTimeout(10000);
  const errors: string[] = [];
  page.on('pageerror', error => errors.push(error.message));

  await page.goto(lab.origin + '/workbench/');
  await page.locator('#welcome-connect').click();
  await page.locator('#login input[type=password]').fill(lab.adminToken);
  await page.locator('#login').getByRole('button', { name: '连接', exact: true }).click();
  await page.locator('#login').waitFor({ state: 'hidden' });

  // Switch to organization scope so organization-scoped CustomerDeal objects are visible in 对象探索
  await page.locator('#organization-scope').selectOption('acme-fde');

  // Navigate to 数据管道
  await page.getByRole('button', { name: '数据管道', exact: true }).click();
  await page.getByRole('heading', { name: 'D1 数据连接、管道与隔离行' }).waitFor();

  // Verify 新建数据连接 button exists and opens structured modal cleanly
  await page.getByRole('button', { name: '新建数据连接', exact: true }).click();
  await page.getByRole('heading', { name: '新建数据连接（Data Connection）' }).waitFor();
  await page.locator('#editor').getByRole('button', { name: '关闭' }).click();
  await page.locator('#editor').waitFor({ state: 'hidden' });

  // Open 一键导入数据 wizard
  await page.getByRole('button', { name: '一键导入数据', exact: true }).click();
  await page.getByRole('heading', { name: '一键导入数据（FDE 向导）' }).waitFor();

  // Step 1: Upload CSV fixture
  await page.locator('#fde-wizard-file-input').setInputFiles(csvFixturePath);
  await page.locator('#editor').getByText('已探测 5 列', { exact: true }).waitFor();
  await page.locator('#editor').getByText('共 4 行', { exact: true }).waitFor();
  await page.locator('#editor').getByRole('cell', { name: 'DEAL-001' }).first().waitFor();

  // Advance to Step 2: verify smart auto-matching matched snake_case -> camelCase
  await page.locator('#editor').getByRole('button', { name: '下一步：映射目标对象', exact: true }).click();
  assert.equal(await page.locator('#editor').getByLabel('映射源列 dealId').inputValue(), 'deal_id');
  assert.equal(await page.locator('#editor').getByLabel('映射源列 customerName').inputValue(), 'customer_name');
  assert.equal(await page.locator('#editor').getByLabel('映射源列 dealAmount').inputValue(), 'deal_amount');
  assert.equal(await page.locator('#editor').getByLabel('映射源列 priorityRank').inputValue(), 'priority_rank');
  assert.equal(await page.locator('#editor').getByLabel('映射源列 isVip').inputValue(), 'is_vip');

  // Set static default value 'open' for missing required 'status' column
  await page.locator('#editor').getByLabel('静态默认值 status').fill('open');

  // Advance to Step 3: Dry-Run Preview
  await page.locator('#editor').getByRole('button', { name: '下一步：试跑预览', exact: true }).click();
  await page.locator('#editor').getByText('转换后对象预览（前 2 条）').waitFor();
  const statCards = page.locator('#editor .stat-card');
  assert.equal(await statCards.nth(0).locator('strong').textContent(), '4'); // 输入行
  assert.equal(await statCards.nth(1).locator('strong').textContent(), '2'); // 产出行
  assert.equal(await statCards.nth(2).locator('strong').textContent(), '1'); // 去重合并
  assert.equal(await statCards.nth(3).locator('strong').textContent(), '1'); // 隔离行
  await page.locator('#editor').getByRole('cell', { name: '北辰工业', exact: true }).waitFor();
  await page.locator('#editor').getByText('ontology_mapping_error', { exact: true }).waitFor();

  // Verify back-navigation to Step 2 and back to Step 3 works cleanly
  await page.locator('#editor').getByRole('button', { name: '上一步：调整映射', exact: true }).click();
  assert.equal(await page.locator('#editor').getByLabel('静态默认值 status').inputValue(), 'open');
  await page.locator('#editor').getByRole('button', { name: '下一步：试跑预览', exact: true }).click();
  await page.locator('#editor').getByText('转换后对象预览（前 2 条）').waitFor();

  // Advance to Step 4: One-click Import
  await page.locator('#editor').getByRole('button', { name: '下一步：配置并落地导入', exact: true }).click();
  await page.locator('#editor').getByRole('button', { name: '确认并导入', exact: true }).click();
  await page.locator('#editor').getByText('导入已落地执行', { exact: true }).waitFor();

  // Drain indexing so objects become queryable and receipt transitions to 已可查
  const indexer = new Indexing(lab.f.db);
  assert.equal(await indexer.runOne(), true);
  await page.locator('#editor').getByText('索引状态：已可查', { exact: true }).waitFor();

  // Click 处理隔离行 (1) directly from the receipt and verify quarantined row DEAL-BAD is shown
  await page.locator('#editor').getByRole('button', { name: '处理隔离行 (1)', exact: true }).click();
  await page.locator('#editor').getByRole('heading', { name: /^隔离行检查/ }).waitFor();
  await page.locator('#editor').getByText('ontology_mapping_error', { exact: true }).waitFor();
  await page.locator('#editor').getByRole('button', { name: '修补并重放', exact: true }).waitFor();
  await page.locator('#editor').getByRole('button', { name: '关闭' }).click();
  await page.locator('#editor').waitFor({ state: 'hidden' });

  // Verify newly imported objects appear in 对象探索
  await page.getByRole('button', { name: '对象探索', exact: true }).click();
  await page.getByRole('cell', { name: '北辰工业' }).waitFor();
  await page.getByRole('cell', { name: '华光半导体' }).waitFor();
  assert.equal(await page.getByRole('cell', { name: '异常商机' }).count(), 0);

  // Verify DB state directly as well
  const orgAccess = (await Access.load(lab.f.db, lab.publisher)).forOrganization('acme-fde');
  const objects = new Objects(lab.f.db, lab.published, orgAccess);
  const deal1 = await objects.read({ type: 'CustomerDeal', id: 'DEAL-001' });
  assert.equal(deal1.properties.customerName, '北辰工业');
  assert.equal(deal1.properties.status, 'open');
  assert.equal(deal1.properties.dealAmount, 15000);
  assert.equal(deal1.properties.isVip, true);
  const deal2 = await objects.read({ type: 'CustomerDeal', id: 'DEAL-002' });
  assert.equal(deal2.properties.customerName, '华光半导体');
  assert.equal(deal2.properties.status, 'open');
  assert.equal(deal2.properties.dealAmount, 8200.5);

  assert.deepEqual(errors, []);
});
