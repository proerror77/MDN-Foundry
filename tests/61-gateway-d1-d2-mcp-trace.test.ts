import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import type { Principal } from '../packages/core/identity.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { connectionSecretResource } from '../packages/runtime/data-connections.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Organizations } from '../packages/runtime/organizations.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { fixture } from './platform-fixture.js';

function gatewayTestDoc(version = '1'): OntologyDocument {
  return {
    id: 'GatewayOps',
    version,
    objectTypes: [
      {
        apiName: 'TestRecord',
        displayName: 'Record',
        description: 'Gateway D1/D2 test record',
        primaryKey: 'id',
        titleProperty: 'name',
        classificationProperty: 'dataClassification',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          dataClassification: {
            description: 'Row classification',
            required: false,
            schema: {
              type: 'object',
              properties: {
                sensitivity: { type: 'string' },
                compartments: { type: 'array', items: { type: 'string' } },
              },
              required: ['sensitivity'],
            },
          },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [
      {
        apiName: 'CreateTestRecord',
        description: 'Create a TestRecord object',
        parameters: {
          type: 'object',
          properties: {
            id: { type: 'string' },
            name: { type: 'string' },
          },
          required: ['id', 'name'],
        },
        objectParameters: {},
        submissionCriteria: [],
        rules: [
          {
            op: 'createObject',
            object: { type: 'TestRecord', id: { parameter: 'id' } },
            properties: {
              id: { parameter: 'id' },
              name: { parameter: 'name' },
            },
          },
        ],
        result: { type: 'TestRecord', id: { parameter: 'id' } },
      },
    ],
    functionTypes: [
      {
        apiName: 'ReadInventory',
        description: 'Synthetic inventory',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'TestInventory',
      },
    ],
    dataSources: [
      {
        apiName: 'TestInventory',
        objectType: 'TestRecord',
        function: 'ReadInventory',
        properties: { id: 'id', name: 'name', dataClassification: 'dataClassification' },
      },
    ],
  };
}

function sha256Hex(input: string): string {
  return createHash('sha256').update(input).digest('hex');
}

async function drainIndexing(indexing: Indexing) {
  let processed = 0;
  while (await indexing.runOne()) processed += 1;
  return processed;
}

async function postJson(baseUrl: string, path: string, token: string, body: unknown) {
  const res = await fetch(`${baseUrl}${path}`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
    },
    body: JSON.stringify(body),
  });
  const data = await res.json();
  return { status: res.status, data };
}

async function callMcp(baseUrl: string, token: string, method: string, params?: unknown) {
  const res = await fetch(`${baseUrl}/mcp/admin`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
      accept: 'application/json, text/event-stream',
    },
    body: JSON.stringify({ jsonrpc: '2.0', id: randomUUID(), method, ...(params !== undefined ? { params } : {}) }),
  });
  const data = await res.json() as { result?: { tools?: { name: string }[]; content?: { text: string }[]; isError?: boolean }; error?: unknown };
  return { status: res.status, data };
}

test('Gateway HTTP + MCP end-to-end exposure of D1 (connections/snapshots/pipelines/quarantine/replay/lineage), D2 (bundles/impact/sample diff/gate), and cross-system trace correlation', async t => {
  const f = await fixture();
  t.after(f.close);

  const workDir = mkdtempSync(join(tmpdir(), 'mdn-gw-d1d2-'));
  const allowedDir = join(workDir, 'allowed');
  const snapshotDir = join(workDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  mkdirSync(snapshotDir, { recursive: true });
  t.after(() => rmSync(workDir, { recursive: true, force: true }));

  writeFileSync(
    join(allowedDir, 'records.csv'),
    [
      'ext_id,raw_name,alt_name',
      'R-1,"  Alpha  ","Alpha Alt"',
      'R-2,"  Beta  ","Beta"',
      ',"Missing Key","Missing Alt"',
    ].join('\n') + '\n',
  );

  const docV1 = gatewayTestDoc('1');
  const gwCapabilities = assembleRuntime(
    f.db,
    docV1.functionTypes,
    new Map([['ReadInventory', async () => ({})]]),
    new Map([['TestInventory', { async assertCurrent() {}, async apply() { throw new Error('Unexpected'); } }]]),
  );
  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: 'GatewayOps', permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const gwMeta = new Metadata(f.db, 'GatewayOps');
  const gwModel = await gwMeta.publish(docV1, gwCapabilities, f.publisher);

  const owner = 'gw-lead';
  const token = 'gw-d1d2-dev-token-'.repeat(2);
  const leadPrincipal: Principal = {
    owner,
    scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
  };
  await setGrants(f.db, owner, [
    ...businessGrants(gwModel),
    { resource: 'GatewayOps', permission: 'view_definition' },
    { resource: 'GatewayOps', permission: 'edit_definition' },
    { resource: 'GatewayOps', permission: 'manage_definition' },
    { resource: resource('GatewayOps', 'datasource', 'TestInventory'), permission: 'ingest_source' },
  ]);

  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: token,
    EIGOS_PIPELINE_INPUT_ROOTS: allowedDir,
    EIGOS_PIPELINE_SNAPSHOT_DIR: snapshotDir,
  });
  const runtime = { ...gwCapabilities, projectTaskResult: (result: unknown) => result };
  const host = createHostApp(
    config,
    f.db,
    runtime,
    'GatewayOps',
    async (supplied) => {
      if (supplied === token) return leadPrincipal;
      throw new Error('Unauthorized');
    },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  // 1. Verify MCP tools/list exposes D1, D2, and Trace Correlation tools
  const toolsList = await callMcp(baseUrl, token, 'tools/list', {});
  assert.equal(toolsList.status, 200);
  const toolNames = new Set((toolsList.data.result?.tools ?? []).map(tool => tool.name));
  for (const expected of [
    'ontology_register_data_connection',
    'ontology_list_data_connections',
    'ontology_probe_data_connection',
    'ontology_capture_input_snapshot',
    'ontology_list_input_snapshots',
    'ontology_preview_input_snapshot',
    'ontology_register_pipeline',
    'ontology_get_pipeline',
    'ontology_preview_pipeline',
    'ontology_run_pipeline',
    'ontology_get_pipeline_build',
    'ontology_list_quarantined_rows',
    'ontology_replay_quarantined_rows',
    'ontology_trace_object_lineage',
    'ontology_trace_property_lineage',
    'ontology_set_bundle_policy',
    'ontology_get_bundle_policy',
    'ontology_create_candidate_bundle',
    'ontology_get_candidate_bundle',
    'ontology_supersede_candidate_bundle',
    'ontology_record_bundle_evaluation',
    'ontology_evaluate_bundle_gate',
    'ontology_analyze_change_impact',
    'ontology_compare_sample_builds',
    'ontology_record_trace_correlation',
    'ontology_execution_trace',
  ]) {
    assert.ok(toolNames.has(expected), `MCP tools/list must expose ${expected}`);
  }

  // 2. D1 over HTTP: register connection -> probe -> capture snapshot -> preview snapshot -> register v1 & v2 pipelines -> run -> quarantine -> replay
  const regConn = await postJson(baseUrl, '/ontology/services/register_data_connection', token, {
    name: 'crm-feed',
    kind: 'file_csv',
    datasource: 'TestInventory',
    config: { path: 'records.csv' },
  });
  assert.equal(regConn.status, 200);

  const probed = await postJson(baseUrl, '/ontology/services/probe_data_connection', token, {
    connectionName: 'crm-feed',
  });
  assert.equal(probed.status, 200);
  assert.equal(probed.data.schema.columns.length, 3);

  const captured = await postJson(baseUrl, '/ontology/services/capture_input_snapshot', token, {
    connectionName: 'crm-feed',
    observedAt: '2026-11-30T05:00:00Z',
  });
  assert.equal(captured.status, 200);
  assert.equal(captured.data.rowCount, 3);
  const snapshotId = captured.data.id as string;

  const snapPreview = await postJson(baseUrl, '/ontology/services/preview_input_snapshot', token, {
    snapshotId,
    limit: 2,
  });
  assert.equal(snapPreview.status, 200);
  assert.equal(snapPreview.data.rows.length, 2);

  const pipeV1 = await postJson(baseUrl, '/ontology/services/register_pipeline', token, {
    name: 'gw-crm',
    version: '1.0.0',
    targetDatasource: 'TestInventory',
    definition: {
      primaryInput: 'src',
      inputs: [{ alias: 'src', connectionName: 'crm-feed' }],
      steps: [
        {
          id: 'norm-v1',
          kind: 'normalize',
          rules: [
            { field: 'ext_id', targetField: 'id', trim: true },
            { field: 'raw_name', targetField: 'name', trim: true },
          ],
        },
      ],
      expectations: [{ name: 'pk-present', kind: 'primary_key', field: 'id', onFailure: 'quarantine_row' }],
    },
  });
  assert.equal(pipeV1.status, 200);

  const pipeV2 = await postJson(baseUrl, '/ontology/services/register_pipeline', token, {
    name: 'gw-crm',
    version: '2.0.0',
    targetDatasource: 'TestInventory',
    definition: {
      primaryInput: 'src',
      inputs: [{ alias: 'src', connectionName: 'crm-feed' }],
      steps: [
        {
          id: 'norm-v2',
          kind: 'normalize',
          rules: [
            { field: 'ext_id', targetField: 'id', trim: true },
            { field: 'alt_name', targetField: 'name', trim: true },
          ],
        },
      ],
      expectations: [{ name: 'pk-present', kind: 'primary_key', field: 'id', onFailure: 'quarantine_row' }],
    },
  });
  assert.equal(pipeV2.status, 200);

  const runV1 = await postJson(baseUrl, '/ontology/services/run_pipeline', token, {
    pipelineId: pipeV1.data.id,
    inputSnapshots: { src: snapshotId },
    observedAt: '2026-11-30T05:05:00Z',
  });
  assert.equal(runV1.status, 200);
  assert.equal(runV1.data.emittedRows, 2);
  assert.equal(runV1.data.quarantinedRows, 1);
  const buildId = runV1.data.id as string;

  const qList = await postJson(baseUrl, '/ontology/services/list_quarantined_rows', token, { buildId });
  assert.equal(qList.status, 200);
  assert.equal(qList.data.items.length, 1);
  const qRowId = qList.data.items[0].id as string;

  const replayed = await postJson(baseUrl, '/ontology/services/replay_quarantined_rows', token, {
    quarantinedRowIds: [qRowId],
    patches: { [qRowId]: { ext_id: 'R-3' } },
  });
  assert.equal(replayed.status, 200);
  assert.equal(replayed.data.emittedRows, 1);

  assert.equal(await drainIndexing(new Indexing(f.db)), 2);

  // 3. D1 Lineage & D2 Impact + Sample Diff over MCP tools/call
  const mcpTrace = await callMcp(baseUrl, token, 'tools/call', {
    name: 'ontology_trace_object_lineage',
    arguments: { object: { type: 'TestRecord', id: 'R-1' } },
  });
  assert.equal(mcpTrace.status, 200);
  assert.equal(mcpTrace.data.result?.isError, undefined);
  const tracePayload = JSON.parse(mcpTrace.data.result!.content![0]!.text);
  assert.equal(tracePayload.records.length, 1);
  assert.equal(tracePayload.records[0].buildId, buildId);

  const mcpImpact = await callMcp(baseUrl, token, 'tools/call', {
    name: 'ontology_analyze_change_impact',
    arguments: { sourceFields: ['raw_name'] },
  });
  assert.equal(mcpImpact.status, 200);
  const impactPayload = JSON.parse(mcpImpact.data.result!.content![0]!.text);
  assert.ok(impactPayload.affectedProperties.some((p: { objectType: string; property: string }) => p.objectType === 'TestRecord' && p.property === 'name'));

  const mcpDiff = await callMcp(baseUrl, token, 'tools/call', {
    name: 'ontology_compare_sample_builds',
    arguments: {
      baselinePipelineId: pipeV1.data.id,
      candidatePipelineId: pipeV2.data.id,
      inputSnapshots: { src: snapshotId },
    },
  });
  assert.equal(mcpDiff.status, 200);
  const diffPayload = JSON.parse(mcpDiff.data.result!.content![0]!.text);
  assert.equal(diffPayload.totalChangedCount, 1); // R-1: Alpha -> Alpha Alt
  assert.equal(diffPayload.unchangedCount, 1); // R-2: Beta -> Beta

  // 4. D2 Candidate Bundle & Gate over HTTP (targeting a prepared v2 release!)
  const policyRes = await postJson(baseUrl, '/ontology/services/set_bundle_policy', token, {
    requiredPolicies: [
      { policy: 'sample_diff', evaluatorKind: 'pipeline_diff' },
      { policy: 'signoff', evaluatorKind: 'human_signoff' },
    ],
  });
  assert.equal(policyRes.status, 200);

  const preparedV2 = await gwMeta.prepare(
    gatewayTestDoc('2'),
    gwCapabilities,
    f.publisher,
  );
  const bundleRes = await postJson(baseUrl, '/ontology/services/create_candidate_bundle', token, {
    name: 'gw-v2-bundle',
    ontologyRelease: preparedV2.release,
    pipelines: {
      crm: {
        pipelineId: pipeV2.data.id,
        version: pipeV2.data.version,
        definitionDigest: pipeV2.data.definitionDigest,
      },
    },
    agentConfigDigest: sha256Hex('gw-agent-v2'),
  });
  assert.equal(bundleRes.status, 200);
  const bundleDigest = bundleRes.data.bundleDigest as string;

  await postJson(baseUrl, '/ontology/services/record_bundle_evaluation', token, {
    bundleDigest,
    policy: 'sample_diff',
    evaluatorKind: 'pipeline_diff',
    passed: true,
    checks: [{ name: 'diff-reviewed', passed: true }],
  });
  await postJson(baseUrl, '/ontology/services/record_bundle_evaluation', token, {
    bundleDigest,
    policy: 'signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'approved', passed: true }],
  });
  const gateRes = await postJson(baseUrl, '/ontology/services/evaluate_bundle_gate', token, { bundleDigest });
  assert.equal(gateRes.status, 200);
  assert.equal(gateRes.data.passed, true);

  // Activation now passes synchronously!
  const activeV2 = await gwMeta.activate(preparedV2.release, gwCapabilities, f.publisher);
  assert.equal(activeV2.release, preparedV2.release);

  // 5. Cross-system trace correlation: execute Action -> record_trace_correlation -> query execution_trace by externalRunId & pipelineBuildId
  const actionReqId = `req-fde-${randomUUID()}`;
  const actionRes = await postJson(baseUrl, '/ontology/actions', token, {
    requestId: actionReqId,
    action: 'CreateTestRecord',
    input: { id: 'R-ACT-1', name: 'Created By External Agent' },
  });
  assert.equal(actionRes.status, 200);

  const corrRes = await postJson(baseUrl, '/ontology/services/record_trace_correlation', token, {
    requestId: actionReqId,
    externalRunId: 'ext-fde-run-42',
    sourceSystem: 'external-fde',
    pipelineBuildId: buildId,
    bundleDigest,
  });
  assert.equal(corrRes.status, 200);
  assert.equal(corrRes.data.externalRunId, 'ext-fde-run-42');
  assert.equal(corrRes.data.pipelineBuildId, buildId);

  const byExternalRun = await postJson(baseUrl, '/ontology/services/execution_trace', token, {
    externalRunId: 'ext-fde-run-42',
  });
  assert.equal(byExternalRun.status, 200);
  assert.deepEqual(byExternalRun.data.externalRunIds, ['ext-fde-run-42']);
  assert.deepEqual(byExternalRun.data.pipelineBuildIds, [buildId]);
  assert.equal(byExternalRun.data.actions.length, 1);
  assert.equal(byExternalRun.data.actions[0].requestId, actionReqId);
  assert.equal(byExternalRun.data.events.some((e: { kind: string; bundleDigest?: string }) => e.kind === 'external-run' && e.bundleDigest === bundleDigest), true);

  const byBuild = await callMcp(baseUrl, token, 'tools/call', {
    name: 'ontology_execution_trace',
    arguments: { pipelineBuildId: buildId },
  });
  assert.equal(byBuild.status, 200);
  const byBuildPayload = JSON.parse(byBuild.data.result!.content![0]!.text);
  assert.deepEqual(byBuildPayload.externalRunIds, ['ext-fde-run-42']);
  assert.equal(byBuildPayload.actions[0].requestId, actionReqId);
});

test('Gateway _organization scoping enforces member RBAC and classification-filtered execution_trace across HTTP and MCP', async t => {
  const f = await fixture();
  t.after(f.close);

  const workDir = mkdtempSync(join(tmpdir(), 'mdn-gw-org-'));
  const allowedDir = join(workDir, 'allowed');
  const snapshotDir = join(workDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  mkdirSync(snapshotDir, { recursive: true });
  t.after(() => rmSync(workDir, { recursive: true, force: true }));
  writeFileSync(join(allowedDir, 'org.csv'), 'id,name\nO-1,Org Secret\n');

  const docV1 = gatewayTestDoc('1');
  const gwCapabilities = assembleRuntime(
    f.db,
    docV1.functionTypes,
    new Map([['ReadInventory', async () => ({})]]),
    new Map([['TestInventory', { async assertCurrent() {}, async apply() { throw new Error('Unexpected'); } }]]),
  );
  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: 'GatewayOps', permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const gwMeta = new Metadata(f.db, 'GatewayOps');
  const gwModel = await gwMeta.publish(docV1, gwCapabilities, f.publisher);

  const aliceToken = 'alice-org-token-'.repeat(2);
  const bobToken = 'bob-org-token-'.repeat(2);
  const charlieToken = 'charlie-org-token-'.repeat(2);
  const principals = new Map<string, Principal>([
    [aliceToken, { owner: 'alice', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] }],
    [bobToken, { owner: 'bob', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] }],
    [charlieToken, { owner: 'charlie', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] }],
  ]);

  for (const subject of ['alice', 'bob', 'charlie']) {
    await setGrants(f.db, subject, [
      ...businessGrants(gwModel),
      { resource: 'GatewayOps', permission: 'view_definition' },
      { resource: 'GatewayOps', permission: 'edit_definition' },
      { resource: resource('GatewayOps', 'datasource', 'TestInventory'), permission: 'ingest_source' },
    ]);
  }
  await f.db.query(`INSERT INTO ${f.schema}.security_memberships(subject, kind, name) VALUES ('alice', 'marking', 'PII') ON CONFLICT DO NOTHING`);

  const orgs = new Organizations(f.db);
  const aliceAccess = await Access.load(f.db, principals.get(aliceToken)!);
  await orgs.create(aliceAccess, {
    id: 'acme-corp',
    displayName: 'Acme Corp',
    members: [
      { memberOwner: 'alice', role: 'editor' },
      { memberOwner: 'bob', role: 'viewer' },
    ],
  });

  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: aliceToken,
  });
  const runtime = { ...gwCapabilities, projectTaskResult: (result: unknown) => result };
  const host = createHostApp(
    config,
    f.db,
    runtime,
    'GatewayOps',
    async (supplied) => {
      const p = principals.get(supplied);
      if (!p) throw new Error('Unauthorized');
      return p;
    },
    undefined,
    { dataConnections: { allowedInputRoots: [allowedDir], snapshotStorageRoot: snapshotDir, allowLocalHttp: true } },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  // Alice (org editor with PII marking) registers classified connection, captures snapshot, runs pipeline, creates bundle in org:acme-corp
  const connRes = await postJson(baseUrl, '/ontology/services/register_data_connection', aliceToken, {
    _organization: 'acme-corp',
    name: 'acme-pii',
    kind: 'file_csv',
    datasource: 'TestInventory',
    classification: { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] },
    config: { path: 'org.csv' },
  });
  assert.equal(connRes.status, 200);

  const snapRes = await postJson(baseUrl, '/ontology/services/capture_input_snapshot', aliceToken, {
    _organization: 'acme-corp',
    connectionName: 'acme-pii',
    observedAt: '2026-11-30T06:00:00Z',
  });
  assert.equal(snapRes.status, 200);

  const pipeRes = await postJson(baseUrl, '/ontology/services/register_pipeline', aliceToken, {
    _organization: 'acme-corp',
    name: 'acme-pipe',
    version: '1.0.0',
    targetDatasource: 'TestInventory',
    definition: {
      primaryInput: 'src',
      inputs: [{ alias: 'src', connectionName: 'acme-pii' }],
      steps: [],
    },
  });
  assert.equal(pipeRes.status, 200);

  const buildRes = await postJson(baseUrl, '/ontology/services/run_pipeline', aliceToken, {
    _organization: 'acme-corp',
    pipelineId: pipeRes.data.id,
    inputSnapshots: { src: snapRes.data.id },
    observedAt: '2026-11-30T06:05:00Z',
  });
  assert.equal(buildRes.status, 200);
  const piiBuildId = buildRes.data.id as string;

  const bundleRes = await postJson(baseUrl, '/ontology/services/create_candidate_bundle', aliceToken, {
    _organization: 'acme-corp',
    name: 'acme-bundle',
    ontologyRelease: gwModel.release,
  });
  assert.equal(bundleRes.status, 200);

  // Bob (org viewer) CAN read bundle via MCP with _organization, but CANNOT write (403)
  const bobRead = await callMcp(baseUrl, bobToken, 'tools/call', {
    name: 'ontology_get_candidate_bundle',
    arguments: { _organization: 'acme-corp', bundleDigest: bundleRes.data.bundleDigest },
  });
  assert.equal(bobRead.status, 200);
  assert.equal(bobRead.data.result?.isError, undefined);
  assert.equal(JSON.parse(bobRead.data.result!.content![0]!.text).owner, 'org:acme-corp');

  const bobWrite = await postJson(baseUrl, '/ontology/services/create_candidate_bundle', bobToken, {
    _organization: 'acme-corp',
    name: 'bob-forbidden',
    ontologyRelease: gwModel.release,
  });
  assert.equal(bobWrite.status, 403);

  // Charlie (non-member) is rejected on both read & write with _organization: 'acme-corp'
  const charlieRead = await postJson(baseUrl, '/ontology/services/get_candidate_bundle', charlieToken, {
    _organization: 'acme-corp',
    bundleDigest: bundleRes.data.bundleDigest,
  });
  assert.equal(charlieRead.status, 403);

  // Record a PII-build-linked trace correlation under org:acme-corp and verify Bob (without PII marking) cannot see it
  const orgReqId = `req-org-${randomUUID()}`;
  const aliceOrgAccess = aliceAccess.forOrganization('acme-corp');
  await gwCapabilities.actions.apply(aliceOrgAccess, gwModel, 'CreateTestRecord', { id: 'ORG-ACT-1', name: 'Org Action' }, orgReqId);

  const corrOrg = await postJson(baseUrl, '/ontology/services/record_trace_correlation', aliceToken, {
    _organization: 'acme-corp',
    requestId: orgReqId,
    externalRunId: 'org-run-99',
    pipelineBuildId: piiBuildId,
  });
  assert.equal(corrOrg.status, 200);

  // Alice (with PII marking) sees the build-linked event and can query by pipelineBuildId
  const aliceTrace = await postJson(baseUrl, '/ontology/services/execution_trace', aliceToken, {
    _organization: 'acme-corp',
    pipelineBuildId: piiBuildId,
  });
  assert.equal(aliceTrace.status, 200);
  assert.deepEqual(aliceTrace.data.pipelineBuildIds, [piiBuildId]);

  // Bob (without PII marking) gets 404 when querying by piiBuildId AND does NOT see the PII-linked event when querying by requestId
  const bobByBuild = await postJson(baseUrl, '/ontology/services/execution_trace', bobToken, {
    _organization: 'acme-corp',
    pipelineBuildId: piiBuildId,
  });
  assert.equal(bobByBuild.status, 404);

  const bobByReq = await postJson(baseUrl, '/ontology/services/execution_trace', bobToken, {
    _organization: 'acme-corp',
    requestId: orgReqId,
  });
  assert.equal(bobByReq.status, 200);
  assert.deepEqual(bobByReq.data.pipelineBuildIds, []);
  assert.equal(bobByReq.data.events.some((e: { kind: string }) => e.kind === 'external-run'), false);
});

test('Gateway regressions: cross-ontology externalRunId isolation, secretRef/watermarkColumn registration, datasource read_source gating on build correlations, and >100 correlation rows anchor discovery', async t => {
  const f = await fixture();
  t.after(f.close);

  const workDir = mkdtempSync(join(tmpdir(), 'mdn-gw-reg-'));
  const allowedDir = join(workDir, 'allowed');
  const snapshotDir = join(workDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  mkdirSync(snapshotDir, { recursive: true });
  t.after(() => rmSync(workDir, { recursive: true, force: true }));
  writeFileSync(join(allowedDir, 'inc.csv'), 'id,name,updated_at\nI-1,One,2026-11-30T01:00:00Z\n');

  const docA = gatewayTestDoc('1');
  const docB: OntologyDocument = { ...gatewayTestDoc('1'), id: 'OtherOps' };
  const capA = assembleRuntime(
    f.db,
    docA.functionTypes,
    new Map([['ReadInventory', async () => ({})]]),
    new Map([['TestInventory', { async assertCurrent() {}, async apply() { throw new Error('Unexpected'); } }]]),
  );
  const capB = assembleRuntime(
    f.db,
    docB.functionTypes,
    new Map([['ReadInventory', async () => ({})]]),
    new Map([['TestInventory', { async assertCurrent() {}, async apply() { throw new Error('Unexpected'); } }]]),
  );
  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: 'GatewayOps', permission: 'manage_definition' },
    { resource: 'OtherOps', permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metaA = new Metadata(f.db, 'GatewayOps');
  const metaB = new Metadata(f.db, 'OtherOps');
  const modelA = await metaA.publish(docA, capA, f.publisher);
  const modelB = await metaB.publish(docB, capB, f.publisher);

  const leadToken = 'reg-lead-token-'.repeat(3);
  const noSourceToken = 'reg-nosrc-token-'.repeat(3);
  const principals = new Map<string, Principal>([
    [leadToken, { owner: 'lead', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] }],
    [noSourceToken, { owner: 'nosrc', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] }],
  ]);

  await setGrants(f.db, 'lead', [
    ...businessGrants(modelA),
    ...businessGrants(modelB),
    { resource: 'GatewayOps', permission: 'view_definition' },
    { resource: 'GatewayOps', permission: 'edit_definition' },
    { resource: 'OtherOps', permission: 'view_definition' },
    { resource: 'OtherOps', permission: 'edit_definition' },
    { resource: resource('GatewayOps', 'datasource', 'TestInventory'), permission: 'ingest_source' },
    { resource: connectionSecretResource('GatewayOps', 'org:reg-org', 'postgres_readonly', 'pg-ro-dsn-secret'), permission: 'ingest_source' },
  ]);
  // `nosrc` is in the same org with PII marking + view_definition + apply_action, but NO read_source on TestInventory!
  await setGrants(f.db, 'nosrc', [
    { resource: 'GatewayOps', permission: 'view_definition' },
    { resource: resource('GatewayOps', 'object', 'TestRecord'), permission: 'view_objects' },
    { resource: resource('GatewayOps', 'action', 'CreateTestRecord'), permission: 'apply_action' },
    { resource: resource('GatewayOps', 'datasource', 'TestInventory'), permission: 'view_definition' },
  ]);
  await f.db.query(`INSERT INTO ${f.schema}.security_memberships(subject, kind, name) VALUES ('nosrc', 'marking', 'PII') ON CONFLICT DO NOTHING`);

  const orgs = new Organizations(f.db);
  const leadAccess = await Access.load(f.db, principals.get(leadToken)!);
  await orgs.create(leadAccess, {
    id: 'reg-org',
    displayName: 'Reg Org',
    members: [
      { memberOwner: 'lead', role: 'editor' },
      { memberOwner: 'nosrc', role: 'viewer' },
    ],
  });

  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: leadToken,
  });
  const runtime = { ...capA, projectTaskResult: (result: unknown) => result };
  const host = createHostApp(
    config,
    f.db,
    runtime,
    'GatewayOps',
    async (supplied) => {
      const p = principals.get(supplied);
      if (!p) throw new Error('Unauthorized');
      return p;
    },
    undefined,
    { dataConnections: { allowedInputRoots: [allowedDir], snapshotStorageRoot: snapshotDir, allowLocalHttp: true } },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  // 1. P2: register_data_connection accepts watermarkColumn (incremental CSV) and secretRef (postgres_readonly)
  const incConn = await postJson(baseUrl, '/ontology/services/register_data_connection', leadToken, {
    _organization: 'reg-org',
    name: 'inc-csv',
    kind: 'file_csv',
    datasource: 'TestInventory',
    syncMode: 'incremental',
    watermarkColumn: 'updated_at',
    config: { path: 'inc.csv' },
  });
  assert.equal(incConn.status, 200);
  assert.equal(incConn.data.watermarkColumn, 'updated_at');

  const pgConn = await postJson(baseUrl, '/ontology/services/register_data_connection', leadToken, {
    _organization: 'reg-org',
    name: 'pg-ro',
    kind: 'postgres_readonly',
    datasource: 'TestInventory',
    syncMode: 'incremental',
    watermarkColumn: 'updated_at',
    secretRef: 'pg-ro-dsn-secret',
    config: { host: '127.0.0.1', database: 'crm_ro', schema: 'public', table: 'accounts' },
  });
  assert.equal(pgConn.status, 200);
  assert.equal(pgConn.data.secretRef, 'pg-ro-dsn-secret');

  // Create a pipeline build under org:reg-org
  const snapRes = await postJson(baseUrl, '/ontology/services/capture_input_snapshot', leadToken, {
    _organization: 'reg-org',
    connectionName: 'inc-csv',
    observedAt: '2026-11-30T08:00:00Z',
  });
  assert.equal(snapRes.status, 200);
  const pipeRes = await postJson(baseUrl, '/ontology/services/register_pipeline', leadToken, {
    _organization: 'reg-org',
    name: 'reg-pipe',
    version: '1.0.0',
    targetDatasource: 'TestInventory',
    definition: { primaryInput: 'src', inputs: [{ alias: 'src', connectionName: 'inc-csv' }], steps: [] },
  });
  assert.equal(pipeRes.status, 200);
  const buildRes = await postJson(baseUrl, '/ontology/services/run_pipeline', leadToken, {
    _organization: 'reg-org',
    pipelineId: pipeRes.data.id,
    inputSnapshots: { src: snapRes.data.id },
    observedAt: '2026-11-30T08:01:00Z',
  });
  assert.equal(buildRes.status, 200);
  const buildId = buildRes.data.id as string;

  // 2. P1: Cross-ontology externalRunId isolation — same externalRunId recorded on BOTH GatewayOps and OtherOps
  const leadOrg = leadAccess.forOrganization('reg-org');
  const reqA1 = `req-a1-${randomUUID()}`;
  const reqA2 = `req-a2-${randomUUID()}`;
  const reqB = `req-b-${randomUUID()}`;
  await capA.actions.apply(leadOrg, modelA, 'CreateTestRecord', { id: 'A-1', name: 'A1' }, reqA1);
  await capA.actions.apply(leadOrg, modelA, 'CreateTestRecord', { id: 'A-2', name: 'A2' }, reqA2);
  await capB.actions.apply(leadOrg, modelB, 'CreateTestRecord', { id: 'B-1', name: 'B1' }, reqB);

  const sharedRunId = 'shared-ext-run-777';
  const corrA1 = await postJson(baseUrl, '/ontology/services/record_trace_correlation', leadToken, {
    _organization: 'reg-org',
    requestId: reqA1,
    externalRunId: sharedRunId,
    pipelineBuildId: buildId,
  });
  assert.equal(corrA1.status, 200);

  const corrB = await postJson(baseUrl, '/ontology/services/record_trace_correlation', leadToken, {
    _ontology: 'OtherOps',
    _organization: 'reg-org',
    requestId: reqB,
    externalRunId: sharedRunId,
    sourceSystem: 'other-ontology-agent',
  });
  assert.equal(corrB.status, 200);

  // 3. P2: >100 correlation rows on reqA1 before reqA2 — DISTINCT anchor discovery must still find reqA2!
  const dupEvent = JSON.stringify({ kind: 'external-run', externalRunId: sharedRunId });
  await f.db.query(
    `INSERT INTO ${f.schema}.execution_trace(owner,release,projection,request_id,external_run_id,event,requirements)
     SELECT 'org:reg-org',$1,$2,$3,$4,$5::jsonb,'[]'::jsonb FROM generate_series(1, 105)`,
    [modelA.release, modelA.projection, reqA1, sharedRunId, dupEvent],
  );
  const corrA2 = await postJson(baseUrl, '/ontology/services/record_trace_correlation', leadToken, {
    _organization: 'reg-org',
    requestId: reqA2,
    externalRunId: sharedRunId,
  });
  assert.equal(corrA2.status, 200);

  const traceA = await postJson(baseUrl, '/ontology/services/execution_trace', leadToken, {
    _organization: 'reg-org',
    externalRunId: sharedRunId,
  });
  assert.equal(traceA.status, 200);
  const actionReqIds = traceA.data.actions.map((a: { requestId: string }) => a.requestId).sort();
  assert.deepEqual(actionReqIds, [reqA1, reqA2].sort(), 'Must discover reqA2 beyond 100 rows AND exclude OtherOps reqB');
  assert.equal(
    traceA.data.events.some((e: { sourceSystem?: string }) => e.sourceSystem === 'other-ontology-agent'),
    false,
    'Must never leak events from OtherOps when querying GatewayOps',
  );

  // 4. P2: `nosrc` lacks read_source on TestInventory -> cannot view build correlation via pipelineBuildId OR requestId
  const noSrcByBuild = await postJson(baseUrl, '/ontology/services/execution_trace', noSourceToken, {
    _organization: 'reg-org',
    pipelineBuildId: buildId,
  });
  assert.equal(noSrcByBuild.status, 404);

  const noSrcByReq = await postJson(baseUrl, '/ontology/services/execution_trace', noSourceToken, {
    _organization: 'reg-org',
    requestId: reqA1,
  });
  assert.equal(noSrcByReq.status, 200);
  assert.deepEqual(noSrcByReq.data.pipelineBuildIds, []);
  assert.equal(
    noSrcByReq.data.events.some((e: { pipelineBuildId?: string }) => e.pipelineBuildId === buildId),
    false,
    'Caller without read_source must not see build-linked correlation events',
  );
});
