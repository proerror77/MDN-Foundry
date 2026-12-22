import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { readdirSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { gzipSync } from 'node:zlib';
import { createHostApp } from '../apps/gateway/host.js';
import { createWorker } from '../apps/worker/start.js';
import { Worker } from '../apps/worker/worker.js';
import { readConfig } from '../packages/core/config.js';
import { digest, type Principal } from '../packages/core/identity.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { connectionSecretResource, DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { Database } from '../packages/runtime/database.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { PipelineSyncScheduler } from '../packages/runtime/pipeline-sync.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { packageSolution } from '../packages/runtime/solution-packages.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { OntologyClient } from '../packages/sdk/client.js';
import { fixture } from './platform-fixture.js';

function baseDoc(id: string, version: string): OntologyDocument {
  return {
    id,
    version,
    objectTypes: [
      {
        apiName: 'Order',
        displayName: 'Order',
        description: 'Order record',
        primaryKey: 'id',
        titleProperty: 'code',
        properties: {
          id: { description: 'Order ID', schema: { type: 'string', minLength: 1 }, required: true },
          code: { description: 'Order code', schema: { type: 'string', minLength: 1 }, required: true },
          updatedAt: { description: 'Update timestamp', schema: { type: 'string', format: 'date-time' }, required: true },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    functionTypes: [
      {
        apiName: 'ReadOrders',
        description: 'Source reader for orders',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'OrderApi',
      },
    ],
    dataSources: [
      {
        apiName: 'OrdersFeed',
        objectType: 'Order',
        function: 'ReadOrders',
        properties: { id: 'id', code: 'code', updatedAt: 'updatedAt' },
      },
    ],
    actionTypes: [],
  };
}

const emptyBindings = {
  describe: () => ({
    functions: { ReadOrders: 'ReadOrders:v1' },
    sources: { OrderApi: 'OrderApi:v1' },
  }),
};

test('D1 http_json SSRF guard, automated Worker incremental PipelineSyncScheduler, D4a Gateway/MCP SolutionInstaller, and @mdn-foundry/sdk typed client', async t => {
  const f = await fixture();
  t.after(f.close);

  const workDir = mkdtempSync(join(tmpdir(), 'foundry-p1-'));
  const allowedDir = join(workDir, 'allowed');
  const snapshotDir = join(workDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  mkdirSync(snapshotDir, { recursive: true });
  t.after(() => rmSync(workDir, { recursive: true, force: true }));

  const doc = baseDoc('SyncOps', '1');
  await setGrants(f.db, 'publisher', [
    { resource: 'PlatformFixture', permission: 'manage_definition' },
    { resource: 'SyncOps', permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, 'SyncOps');
  const model = await metadata.publish(doc, emptyBindings, f.publisher);

  const adminOwner = 'user:p1-admin';
  await setGrants(f.db, adminOwner, [
    ...businessGrants(model),
    { resource: 'SyncOps', permission: 'view_definition' },
    { resource: 'SyncOps', permission: 'edit_definition' },
    { resource: 'SyncOps', permission: 'manage_definition' },
    { resource: 'CustomerAlphaOps', permission: 'view_definition' },
    { resource: 'CustomerAlphaOps', permission: 'edit_definition' },
    { resource: 'CustomerAlphaOps', permission: 'manage_definition' },
    { resource: resource('SyncOps', 'datasource', 'OrdersFeed'), permission: 'ingest_source' },
    { resource: connectionSecretResource('SyncOps', 'org:org-alpha', 'http_json', 'orders_api_key'), permission: 'ingest_source' },
    { resource: resource('CustomerAlphaOps', 'datasource', 'OrdersFeed'), permission: 'ingest_source' },
    { resource: resource('CustomerAlphaOps', 'source', 'OrderApi'), permission: 'read_source' },
  ]);
  const adminAccess = await Access.load(f.db, {
    owner: adminOwner,
    scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write', 'tasks:read', 'tasks:write'],
  });

  // 1. Default http_json SSRF protection blocks loopback/HTTP URLs
  const strictConnections = new DataConnections(f.db, { allowedInputRoots: [allowedDir] });
  await assert.rejects(
    () =>
      strictConnections.register(adminAccess, model, {
        name: 'blocked-local',
        kind: 'http_json',
        datasource: 'OrdersFeed',
        config: { url: 'http://127.0.0.1:9999/orders' },
      }),
    /must use https/,
  );
  await assert.rejects(
    () =>
      strictConnections.register(adminAccess, model, {
        name: 'blocked-private-https',
        kind: 'http_json',
        datasource: 'OrdersFeed',
        config: { url: 'https://169.254.169.254/latest/meta-data/' },
      }),
    /private or loopback/,
  );

  // 2. Local mock upstream HTTP JSON API with Bearer token & incremental ?since= watermark
  const rows: { id: string; code: string; updatedAt: string }[] = [
    { id: 'ord-1', code: 'ORD-001', updatedAt: '2026-11-30T01:00:00Z' },
    { id: 'ord-2', code: 'ORD-002', updatedAt: '2026-11-30T02:00:00Z' },
  ];
  const seenSinceParams: (string | null)[] = [];
  const upstream = createServer((req, res) => {
    if (req.headers.authorization !== 'Bearer secret-api-key-123') {
      res.writeHead(401, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: 'Unauthorized' }));
      return;
    }
    const u = new URL(req.url ?? '/', 'http://127.0.0.1');
    const since = u.searchParams.get('since');
    seenSinceParams.push(since);
    const items = since ? rows.filter(r => r.updatedAt > since) : rows;
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ data: { items } }));
  });
  upstream.listen(0, '127.0.0.1');
  await once(upstream, 'listening');
  t.after(() => new Promise<void>(resolve => upstream.close(() => resolve())));
  const upstreamUrl = `http://127.0.0.1:${(upstream.address() as AddressInfo).port}/orders`;

  const secrets = {
    async get(name: string) {
      if (name === 'orders_api_key') return 'secret-api-key-123';
      throw new Error('Unknown secret');
    },
  };
  const dataConnectionsOpts = {
    allowedInputRoots: [allowedDir],
    snapshotStorageRoot: snapshotDir,
    secrets,
    allowLocalHttp: true,
  };

  // 3. Start Gateway host with D1/D2/D4a/Sync services and connect via @mdn-foundry/sdk OntologyClient
  const devToken = 'foundry-p1-sdk-token-'.repeat(2);
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: devToken,
  });
  const principal: Principal = {
    owner: adminOwner,
    scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write', 'tasks:read', 'tasks:write'],
  };
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([['ReadOrders', async () => []]]),
    new Map([['OrdersFeed', { version: 'v1', assertCurrent: async () => {}, apply: async () => ({ receipt: { type: 'Order', id: '0' }, objects: [] }) }]]),
  );
  const runtime = { ...capabilities, projectTaskResult: (value: unknown) => value };
  const host = createHostApp(
    config,
    f.db,
    runtime,
    'SyncOps',
    async token => {
      if (token === devToken) return principal;
      if (token === 'reader') return { ...principal, scopes: ['ontology:read'] };
      if (token === 'outsider') return { ...principal, owner: 'user:outsider' };
      throw new Error('Unauthorized');
    },
    undefined,
    { dataConnections: dataConnectionsOpts },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  // Verify admin MCP tool surface exposes new D4a + D1 sync + list tools
  const mcpRes = await fetch(`${baseUrl}/mcp/admin`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${devToken}`,
      'content-type': 'application/json',
      accept: 'application/json, text/event-stream',
    },
    body: JSON.stringify({ jsonrpc: '2.0', id: randomUUID(), method: 'tools/list', params: {} }),
  });
  assert.equal(mcpRes.status, 200);
  const mcpTools = new Set(
    (((await mcpRes.json()) as { result?: { tools?: { name: string }[] } }).result?.tools ?? []).map(x => x.name),
  );
  for (const name of [
    'ontology_list_pipelines',
    'ontology_list_pipeline_builds',
    'ontology_configure_pipeline_sync_schedule',
    'ontology_list_pipeline_sync_schedules',
    'ontology_set_pipeline_sync_schedule_enabled',
    'ontology_delete_pipeline_sync_schedule',
    'ontology_list_candidate_bundles',
    'ontology_resolve_solution_for_customer',
    'ontology_install_solution_package',
    'ontology_prepare_solution_upgrade',
    'ontology_activate_solution_upgrade',
    'ontology_get_solution_installation',
    'ontology_list_solution_install_jobs',
    'ontology_list_solution_installations',
  ]) {
    assert.ok(mcpTools.has(name), `MCP must expose ${name}`);
  }

  // 4. Exercise Organizations + D1 http_json + PipelineSyncScheduler via @mdn-foundry/sdk OntologyClient
  const sdk = new OntologyClient({ baseUrl, token: devToken, ontology: 'SyncOps' });
  await sdk.createOrganization({ id: 'org-alpha', displayName: 'Alpha Org' });
  const orgs = await sdk.listOrganizations();
  assert.ok(orgs.some(o => o.id === 'org-alpha'));

  const orgSdk = sdk.withOrganization('org-alpha');
  await orgSdk.registerDataConnection({
    name: 'orders-http',
    kind: 'http_json',
    datasource: 'OrdersFeed',
    syncMode: 'incremental',
    watermarkColumn: 'updatedAt',
    secretRef: 'orders_api_key',
    config: {
      url: upstreamUrl,
      itemsPath: 'data.items',
      watermarkParam: 'since',
    },
  });

  const probed = await orgSdk.probeDataConnection<{ rowCount: number; schema: { format: string; columns: { name: string }[] } }>('orders-http');
  assert.equal(probed.schema.format, 'json');
  assert.equal(probed.rowCount, 2);

  const pipe = await orgSdk.registerPipeline<{ id: string }>({
    name: 'orders-incremental-pipe',
    version: '1.0.0',
    targetDatasource: 'OrdersFeed',
    definition: {
      primaryInput: 'orders',
      inputs: [{ alias: 'orders', connectionName: 'orders-http' }],
      steps: [],
      expectations: [],
    },
  });
  const listedPipes = await orgSdk.listPipelines();
  assert.equal(listedPipes.items.length, 1);

  const sched = await orgSdk.configurePipelineSyncSchedule<{ id: string; enabled: boolean }>({
    pipelineId: pipe.id,
    intervalSeconds: 60,
    mode: 'incremental',
    enabled: true,
    startImmediately: true,
  });
  assert.equal(sched.enabled, true);

  // Run Worker tick #1 (initial incremental sync captures 2 rows, watermarkTo = 02:00:00Z)
  const syncScheduler = new PipelineSyncScheduler(f.db, dataConnectionsOpts);
  const worker = new Worker(
    new Tasks(f.db, metadata),
    { run: async () => null },
    undefined,
    undefined,
    5000,
    { tickOne: () => syncScheduler.tickOne(metadata) },
  );
  assert.equal(await worker.runOne('scheduled'), true);

  const buildsAfter1 = await orgSdk.listPipelineBuilds<{ id: string; emittedRows: number }>({ pipelineId: pipe.id });
  assert.equal(buildsAfter1.items.length, 1);
  assert.equal(buildsAfter1.items[0]!.emittedRows, 2);

  // Add 1 new row upstream, advance schedule due time, and run Worker tick #2 -> should fetch ONLY ?since=02:00:00Z (1 row)!
  rows.push({ id: 'ord-3', code: 'ORD-003', updatedAt: '2026-11-30T03:00:00Z' });
  await f.db.query(`UPDATE ${f.db.schema}.pipeline_sync_schedules SET next_run_at = now() - interval '1 second' WHERE id=$1`, [sched.id]);
  assert.equal(await worker.runOne('scheduled'), true);

  const buildsAfter2 = await orgSdk.listPipelineBuilds<{ id: string; emittedRows: number }>({ pipelineId: pipe.id });
  assert.equal(buildsAfter2.items.length, 2);
  assert.equal(buildsAfter2.items[0]!.emittedRows, 1, 'incremental tick #2 should emit only the 1 new row');
  assert.ok(seenSinceParams.includes('2026-11-30T02:00:00Z'), 'incremental sync must pass prior watermarkTo as ?since=');

  // Pause schedule via SDK
  const paused = await orgSdk.setPipelineSyncScheduleEnabled<{ enabled: boolean }>({ pipelineId: pipe.id, enabled: false });
  assert.equal(paused.enabled, false);

  const mcpDelete = async (token: string, path = '/mcp/admin') => {
    const response = await fetch(baseUrl + path, {
      method: 'POST',
      headers: {
        authorization: 'Bearer ' + token, 'content-type': 'application/json', accept: 'application/json, text/event-stream',
      },
      body: JSON.stringify({
        jsonrpc: '2.0', id: randomUUID(), method: 'tools/call',
        params: { name: 'ontology_delete_pipeline_sync_schedule', arguments: { _organization: 'org-alpha', pipelineId: pipe.id } },
      }),
    });
    assert.equal(response.status, 200);
    return (await response.json() as { result: {
      isError?: boolean; structuredContent?: { status: number; code?: string }; content: { text: string }[];
    } }).result;
  };
  const remove = (client: OntologyClient) =>
    client.service<{ id: string; deleted: boolean }>('delete_pipeline_sync_schedule', { pipelineId: pipe.id });
  for (const token of ['reader', 'outsider']) {
    const client = new OntologyClient({ baseUrl, token, ontology: 'SyncOps' }).withOrganization('org-alpha');
    await assert.rejects(remove(client), { status: 403 });
    const denied = await mcpDelete(token);
    assert.equal(denied.isError, true);
    assert.equal(denied.structuredContent?.status, 403);
  }
  await sdk.createOrganization({ id: 'org-beta', displayName: 'Beta Org' });
  await assert.rejects(remove(sdk.withOrganization('org-beta')), { status: 404 });
  await orgSdk.setPipelineSyncScheduleEnabled({ pipelineId: pipe.id, enabled: true });
  await f.db.query(`UPDATE ${f.db.schema}.pipeline_sync_schedules SET claim_token=gen_random_uuid(),
    lease_until=now()+interval '5 minutes', next_run_at=now() WHERE id=$1`, [sched.id]);
  await assert.rejects(remove(orgSdk), { status: 409 });
  await f.db.query(`UPDATE ${f.db.schema}.pipeline_sync_schedules SET lease_until=now()-interval '1 second' WHERE id=$1`, [sched.id]);
  const results = await Promise.allSettled([remove(orgSdk), remove(orgSdk)]);
  assert.deepEqual(results.filter(r => r.status === 'fulfilled').map(r => r.value), [{ id: sched.id, deleted: true }]);
  assert.deepEqual(results.filter(r => r.status === 'rejected').map(r => r.reason.status), [404]);
  await assert.rejects(remove(orgSdk), { status: 404 });
  const restarted = new Database(process.env.EIGOS_TEST_DATABASE_URL!, f.schema);
  try {
    assert.equal((await restarted.query(`SELECT id FROM ${f.db.schema}.pipeline_sync_schedules`)).rowCount, 0);
    assert.deepEqual((await restarted.query(
      `SELECT schedule_id, pipeline_id, owner, ontology, deleted_by FROM ${f.db.schema}.pipeline_sync_schedule_deletions`,
    )).rows, [{ schedule_id: sched.id, pipeline_id: pipe.id, owner: 'org:org-alpha', ontology: 'SyncOps', deleted_by: adminOwner }]);
    const freshScheduler = new PipelineSyncScheduler(restarted, dataConnectionsOpts);
    assert.equal(await freshScheduler.tickOne(new Metadata(restarted, 'SyncOps'), new Date(Date.now() + 3600_000)), null);
    assert.equal((await orgSdk.listPipelineBuilds({ pipelineId: pipe.id })).items.length, 2);
  } finally {
    await restarted.close();
  }

  const recreated = await orgSdk.configurePipelineSyncSchedule<{ id: string }>({ pipelineId: pipe.id, intervalSeconds: 60 });
  const deleted = await mcpDelete(devToken);
  assert.deepEqual(JSON.parse(deleted.content[0]!.text), { id: recreated.id, deleted: true });
  assert.equal((await orgSdk.listPipelineSyncSchedules()).items.length, 0);

  // 5. D4a SolutionInstaller lifecycle end-to-end via @mdn-foundry/sdk over HTTP!
  const v1Doc = baseDoc('SolutionTemplate', '1');
  const v1Compiled = new Ontology(v1Doc);
  const pkgV1 = packageSolution({
    solutionId: 'order-suite',
    version: '1.0.0',
    description: 'Order suite v1',
    ontologyPackage: {
      format: 'eigos-ontology-package-v1',
      ontology: v1Doc.id,
      version: v1Doc.version,
      digest: v1Compiled.digest,
      document: v1Doc,
    },
    parameters: [{ name: 'region', kind: 'string', required: true, description: 'Region' }],
    requiredPolicies: [{ policy: 'semantic_signoff', evaluatorKind: 'human_signoff' }],
  });
  const overlayAlpha = {
    format: 'mdn-solution-overlay-v1',
    customerId: 'customer-alpha',
    ontologyId: 'CustomerAlphaOps',
    parameters: { region: 'cn-shanghai' },
  };

  const resolvedPreview = await sdk.resolveSolutionForCustomer<{ solutionConfigDigest: string }>({
    package: pkgV1 as unknown as Record<string, unknown>,
    overlay: overlayAlpha,
  });
  assert.ok(resolvedPreview.solutionConfigDigest);

  const installed = await sdk.installSolutionPackage<{
    installation: { id: string; state: string };
    ontologyRelease: string;
    bundleDigest: string;
  }>({
    package: pkgV1 as unknown as Record<string, unknown>,
    overlay: overlayAlpha,
  });
  assert.equal(installed.installation.state, 'installed');

  const installJobs = await sdk.listSolutionInstallJobs<{ installationId: string; state: string }>({
    targetOntology: 'CustomerAlphaOps', customerId: 'customer-alpha',
  });
  assert.equal(installJobs.items.length, 1);
  assert.equal(installJobs.items[0]!.installationId, installed.installation.id);
  assert.equal(installJobs.items[0]!.state, 'installed');
  const listedInstalls = await sdk.listSolutionInstallations({ customerId: 'customer-alpha' });
  assert.equal(listedInstalls.items.length, 1);
  const fetchedInstall = await sdk.getSolutionInstallation<{ id: string; state: string }>(installed.installation.id);
  assert.equal(fetchedInstall.id, installed.installation.id);

  // Upgrade to v2 via prepareSolutionUpgrade -> recordBundleEvaluation -> activateSolutionUpgrade
  const v2Doc = baseDoc('SolutionTemplate', '2');
  const v2Compiled = new Ontology(v2Doc);
  const pkgV2 = packageSolution({
    solutionId: 'order-suite',
    version: '2.0.0',
    description: 'Order suite v2',
    ontologyPackage: {
      format: 'eigos-ontology-package-v1',
      ontology: v2Doc.id,
      version: v2Doc.version,
      digest: v2Compiled.digest,
      document: v2Doc,
    },
    parameters: [{ name: 'region', kind: 'string', required: true, description: 'Region' }],
    requiredPolicies: [{ policy: 'semantic_signoff', evaluatorKind: 'human_signoff' }],
  });
  const preparedUpgrade = await sdk.prepareSolutionUpgrade<{
    installation: { id: string; state: string };
    bundleDigest: string;
  }>({
    package: pkgV2 as unknown as Record<string, unknown>,
    overlay: overlayAlpha,
  });
  assert.equal(preparedUpgrade.installation.state, 'upgrade_prepared');

  // Record signoff for the customer ontology's candidate bundle using a client pointing at CustomerAlphaOps
  const alphaSdk = new OntologyClient({ baseUrl, token: devToken, ontology: 'CustomerAlphaOps' });
  const bundlesList = await alphaSdk.listCandidateBundles<{ bundleDigest: string }>();
  assert.ok(bundlesList.items.some(b => b.bundleDigest === preparedUpgrade.bundleDigest));

  await alphaSdk.recordBundleEvaluation({
    bundleDigest: preparedUpgrade.bundleDigest,
    policy: 'semantic_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'qa-approved', passed: true }],
  });

  const activated = await sdk.activateSolutionUpgrade<{ installation: { id: string; state: string } }>(
    preparedUpgrade.installation.id,
  );
  assert.equal(activated.installation.state, 'installed');
});

test('PR #26 regressions: IPv4-mapped IPv6 SSRF, oversized HTTP stream abort, NOBYPASSRLS schedule tick, per-schedule checkpoints on failure, and claim_token lease fencing', async t => {
  const f = await fixture();
  const rlsRole = 'rls_sync_' + randomUUID().replaceAll('-', '').slice(0, 14);
  const workDir = mkdtempSync(join(tmpdir(), 'foundry-p1-reg-'));
  const allowedDir = join(workDir, 'allowed');
  const snapshotDir = join(workDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  mkdirSync(snapshotDir, { recursive: true });
  t.after(() => rmSync(workDir, { recursive: true, force: true }));

  try {
    const doc = baseDoc('SyncRegOps', '1');
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'SyncRegOps', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const metadata = new Metadata(f.db, 'SyncRegOps');
    const model = await metadata.publish(doc, emptyBindings, f.publisher);

    const owner = 'user:sync-reg-owner';
    await setGrants(f.db, owner, [
      ...businessGrants(model),
      { resource: 'SyncRegOps', permission: 'view_definition' },
      { resource: 'SyncRegOps', permission: 'edit_definition' },
      { resource: 'SyncRegOps', permission: 'manage_definition' },
      { resource: resource('SyncRegOps', 'datasource', 'OrdersFeed'), permission: 'ingest_source' },
    ]);
    const access = await Access.load(f.db, {
      owner,
      scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write'],
    });

    // 1. IPv4-mapped IPv6 and NAT64 SSRF addresses must be rejected
    const strictConnections = new DataConnections(f.db, { allowedInputRoots: [allowedDir] });
    for (const badUrl of [
      'https://[::ffff:127.0.0.1]/orders',
      'https://[::ffff:10.0.0.1]/orders',
      'https://[::ffff:169.254.169.254]/latest/meta-data/',
      'https://[64:ff9b::127.0.0.1]/orders',
    ]) {
      await assert.rejects(
        () =>
          strictConnections.register(access, model, {
            name: 'bad-v6',
            kind: 'http_json',
            datasource: 'OrdersFeed',
            config: { url: badUrl },
          }),
        /private or loopback/,
        `Must reject SSRF URL ${badUrl}`,
      );
    }

    // 2. Oversized HTTP stream must abort the upstream connection promptly
    let upstreamClosed = false;
    const oversizedServer = createServer((req, res) => {
      res.writeHead(200, { 'content-type': 'application/json' });
      const chunk = 'x'.repeat(2048);
      const iv = setInterval(() => {
        if (!res.destroyed) res.write(chunk);
      }, 10);
      req.on('close', () => {
        upstreamClosed = true;
        clearInterval(iv);
      });
    });
    oversizedServer.listen(0, '127.0.0.1');
    await once(oversizedServer, 'listening');
    t.after(() => new Promise<void>(resolve => oversizedServer.close(() => resolve())));
    const oversizedUrl = `http://127.0.0.1:${(oversizedServer.address() as AddressInfo).port}/stream`;

    const localOpts = { allowedInputRoots: [allowedDir], snapshotStorageRoot: snapshotDir, allowLocalHttp: true };
    const localConns = new DataConnections(f.db, localOpts);
    const localSnaps = new InputSnapshots(f.db, localOpts);
    await localConns.register(access, model, {
      name: 'oversized-http',
      kind: 'http_json',
      datasource: 'OrdersFeed',
      config: { url: oversizedUrl, maxBytes: 1024, timeoutMs: 10_000 },
    });
    await assert.rejects(
      () => localSnaps.capture(access, model, { connectionName: 'oversized-http' }),
      /exceeded maxBytes/,
    );
    await new Promise(resolve => setTimeout(resolve, 100));
    assert.equal(upstreamClosed, true, 'Upstream HTTP connection must be aborted on maxBytes violation');

    // 3. Real NOBYPASSRLS role + ownerIsolation=true: tickOne discovers schedules, ignores manual snapshots,
    //    preserves checkpoints when a build aborts, and advances only on succeeded builds!
    let batchMode: 'abort' | 'good' = 'abort';
    const feedServer = createServer((req, res) => {
      const u = new URL(req.url ?? '/', 'http://127.0.0.1');
      const since = u.searchParams.get('since');
      const items =
        batchMode === 'abort'
          ? [{ id: 'bad-1', code: '', updatedAt: '2026-11-30T05:00:00Z' }]
          : [{ id: 'good-1', code: 'ORD-GOOD', updatedAt: '2026-11-30T05:00:00Z' }];
      const filtered = since ? items.filter(r => r.updatedAt > since) : items;
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify(filtered));
    });
    feedServer.listen(0, '127.0.0.1');
    await once(feedServer, 'listening');
    t.after(() => new Promise<void>(resolve => feedServer.close(() => resolve())));
    const feedUrl = `http://127.0.0.1:${(feedServer.address() as AddressInfo).port}/feed`;

    await installOwnerIsolation(f.db);
    await f.db.query(`CREATE ROLE "${rlsRole}" LOGIN PASSWORD 'rls-sync-pw' NOSUPERUSER NOBYPASSRLS`);
    await f.db.query(`
      GRANT USAGE ON SCHEMA ${f.schema} TO "${rlsRole}";
      GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${f.schema} TO "${rlsRole}";
      GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${f.schema} TO "${rlsRole}";
    `);

    const rlsUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
    rlsUrl.username = rlsRole;
    rlsUrl.password = 'rls-sync-pw';
    const rlsDb = new Database(rlsUrl.href, f.schema, f.db.runtimeId, undefined, true);
    try {
      const rlsAccess = await Access.load(rlsDb, {
        owner,
        scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write'],
      });
      const rlsConns = new DataConnections(rlsDb, localOpts);
      const rlsSnaps = new InputSnapshots(rlsDb, localOpts);
      const rlsPipes = new Pipelines(rlsDb, localOpts);
      const rlsSched = new PipelineSyncScheduler(rlsDb, localOpts);
      const rlsMeta = new Metadata(rlsDb, 'SyncRegOps');

      await rlsConns.register(rlsAccess, model, {
        name: 'feed-http',
        kind: 'http_json',
        datasource: 'OrdersFeed',
        syncMode: 'incremental',
        watermarkColumn: 'updatedAt',
        config: { url: feedUrl, watermarkParam: 'since' },
      });
      // Unrelated manual capture must NOT advance the schedule's checkpoint!
      await rlsSnaps.capture(rlsAccess, model, { connectionName: 'feed-http', observedAt: '2026-11-30T04:00:00Z' });

      const pipe = await rlsPipes.register(rlsAccess, model, {
        name: 'strict-orders-pipe',
        version: '1.0.0',
        targetDatasource: 'OrdersFeed',
        definition: {
          primaryInput: 'raw',
          inputs: [{ alias: 'raw', connectionName: 'feed-http' }],
          steps: [],
          expectations: [{ name: 'code-required', kind: 'not_null', field: 'code', onFailure: 'abort_build' }],
        },
      });
      const sched = await rlsSched.configure(rlsAccess, model, {
        pipelineId: pipe.id,
        intervalSeconds: 60,
        mode: 'incremental',
        enabled: true,
        startImmediately: true,
      });

      const baseNow = Date.now() + 10_000;
      // Tick #1: build aborts because code is empty -> checkpoints MUST remain empty!
      const tick1 = await rlsSched.tickOne(rlsMeta, new Date(baseNow));
      assert.ok(tick1);
      assert.equal(tick1.ok, false);
      assert.equal(tick1.build?.state, 'aborted');
      const afterAbort = (await rlsSched.list(rlsAccess, model))[0]!;
      assert.deepEqual(afterAbort.checkpoints, {}, 'Aborted build must NOT advance incremental checkpoints');

      // Tick #2: upstream fixes row -> schedule retries from empty checkpoint (NOT skipped by manual snapshot or aborted build!)
      batchMode = 'good';
      // Keep persistence open longer than a full lease. A healthy worker must be able
      // to renew from another connection while the build and index writes are pending.
      await f.db.query(`CREATE FUNCTION ${f.schema}.slow_build() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          PERFORM pg_sleep(2.5);
          RETURN NEW;
        END $$;
        CREATE TRIGGER slow_build AFTER INSERT ON ${f.schema}.pipeline_builds
        FOR EACH ROW EXECUTE FUNCTION ${f.schema}.slow_build()`);
      const tick2 = await rlsSched.tickOne(rlsMeta, new Date(baseNow + 5 * 60_000), {
        leaseDurationMs: 2_000, renewIntervalMs: 250,
      });
      await f.db.query(`DROP TRIGGER slow_build ON ${f.schema}.pipeline_builds`);
      assert.ok(tick2);
      assert.notEqual(tick2.fenced, true, 'slow persistence must not block renewal');
      assert.equal(tick2.ok, true);
      assert.equal(tick2.build?.emittedRows, 1);
      const afterSuccess = (await rlsSched.list(rlsAccess, model))[0]!;
      assert.equal(afterSuccess.checkpoints['feed-http'], '2026-11-30T05:00:00Z');
      assert.equal(afterSuccess.consecutiveFailures, 0);

      const counts = async () => (await f.db.query(`SELECT
        (SELECT count(*) FROM ${f.schema}.pipeline_builds) AS builds,
        (SELECT count(*) FROM ${f.schema}.index_transactions) AS writes,
        (SELECT count(*) FROM ${f.schema}.pipeline_row_outcomes) AS outcomes,
        (SELECT count(*) FROM ${f.schema}.input_snapshots) AS snapshots`)).rows[0]!;
      const before = await counts();
      const due = async () => f.db.query(`UPDATE ${f.schema}.pipeline_sync_schedules
        SET next_run_at=now(), lease_until=NULL, claim_token=NULL WHERE pipeline_id=$1`, [pipe.id]);
      const expire = async () => f.db.query(`UPDATE ${f.schema}.pipeline_sync_schedules
        SET lease_until=clock_timestamp()-interval '1 second' WHERE pipeline_id=$1`, [pipe.id]);

      // Losing the lease in the INSERT must leave neither a row nor raw bytes.
      const files = () => readdirSync(snapshotDir, { recursive: true }).sort();
      const originals = files();
      await due();
      await f.db.query(`CREATE FUNCTION ${f.schema}.expire_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          UPDATE ${f.schema}.pipeline_sync_schedules SET lease_until=clock_timestamp();
          RETURN NEW;
        END $$;
        CREATE TRIGGER expire_snapshot AFTER INSERT ON ${f.schema}.input_snapshots
        FOR EACH ROW EXECUTE FUNCTION ${f.schema}.expire_snapshot()`);
      const special = new PipelineSyncScheduler(rlsDb, {
        ...localOpts,
        httpFetch: async () => Response.json([{ id: 'orphan', code: 'ORPHAN', updatedAt: '2026-11-30T07:00:00Z' }]),
      });
      assert.equal((await special.tickOne(rlsMeta, new Date(Date.now() + 1000)))?.fenced, true);
      assert.deepEqual(await counts(), before);
      assert.deepEqual(files(), originals);
      await f.db.query(`DROP TRIGGER expire_snapshot ON ${f.schema}.input_snapshots`);

      // Stop at the actual source boundary, without holding the schedule lock during I/O.
      for (const race of ['takeover', 'expired', 'deleted', 'recreated']) {
        await due();
        let enter!: () => void, release!: () => void;
        const entered = new Promise<void>(resolve => { enter = resolve; });
        const barrier = new Promise<void>(resolve => { release = resolve; });
        const slow = new PipelineSyncScheduler(rlsDb, {
          ...localOpts,
          httpFetch: async () => {
            enter();
            await barrier;
            return Response.json([{ id: 'late', code: 'LATE', updatedAt: '2026-11-30T06:00:00Z' }]);
          },
        });
        const pending = slow.tickOne(rlsMeta, new Date(Date.now() + 1000), { renewIntervalMs: 120_000 });
        const token = randomUUID();
        const active = (await rlsSched.list(rlsAccess, model))[0]!;
        try {
          await Promise.race([entered, pending.then(() => assert.fail('Expected a blocked fetch'))]);
          await assert.rejects(rlsSched.remove(rlsAccess, model, pipe.id), /running/);
          if (race === 'takeover') {
            await f.db.query(`UPDATE ${f.schema}.pipeline_sync_schedules SET claim_token=$2 WHERE id=$1`, [active.id, token]);
          } else {
            await expire();
            if (race === 'deleted' || race === 'recreated') {
              await f.db.query(`REVOKE INSERT ON ${f.schema}.pipeline_sync_schedule_deletions FROM "${rlsRole}"`);
              await assert.rejects(rlsSched.remove(rlsAccess, model, pipe.id), /permission denied/);
              assert.equal((await rlsSched.list(rlsAccess, model))[0]?.id, active.id);
              await f.db.query(`GRANT INSERT ON ${f.schema}.pipeline_sync_schedule_deletions TO "${rlsRole}"`);
              assert.deepEqual(await rlsSched.remove(rlsAccess, model, pipe.id), { id: active.id, deleted: true });
              assert.equal((await rlsSched.list(rlsAccess, model)).length, 0);
              if (race === 'recreated') {
                const replacement = await rlsSched.configure(rlsAccess, model, { pipelineId: pipe.id, intervalSeconds: 60 });
                assert.notEqual(replacement.id, active.id);
              }
            }
          }
        } finally {
          release();
        }
        const late = await pending;
        assert.equal(late?.fenced, true, race);
        assert.equal(late?.build, undefined, race);
        assert.deepEqual(await counts(), before, race);
        const current = (await rlsSched.list(rlsAccess, model))[0];
        if (race === 'takeover' || race === 'expired') {
          assert.equal(current?.lastBuildId, tick2.build?.id);
          assert.deepEqual(current?.checkpoints, afterSuccess.checkpoints);
          if (race === 'takeover') assert.equal((await f.db.query(
            `SELECT claim_token FROM ${f.schema}.pipeline_sync_schedules WHERE id=$1`, [sched.id],
          )).rows[0]?.claim_token, token);
        } else if (race === 'deleted') {
          assert.equal(current, undefined);
          await rlsSched.configure(rlsAccess, model, { pipelineId: pipe.id, intervalSeconds: 60 });
        } else {
          assert.equal(current?.lastBuildId, null);
          assert.deepEqual(current?.checkpoints, {});
        }
      }

      // Force expiry after Indexing submission but before commit. Both writes must roll back.
      await due();
      await f.db.query(`CREATE FUNCTION ${f.schema}.expire_build() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          UPDATE ${f.schema}.pipeline_sync_schedules SET lease_until=clock_timestamp() WHERE pipeline_id=NEW.pipeline_id;
          RETURN NEW;
        END $$;
        CREATE TRIGGER expire_build AFTER INSERT ON ${f.schema}.pipeline_builds
        FOR EACH ROW EXECUTE FUNCTION ${f.schema}.expire_build()`);
      const rolledBack = await rlsSched.tickOne(rlsMeta, new Date(Date.now() + 2000));
      assert.equal(rolledBack?.fenced, true);
      assert.equal(rolledBack?.build, undefined);
      const after = await counts();
      assert.equal(after.builds, before.builds);
      assert.equal(after.writes, before.writes);
      assert.equal(after.outcomes, before.outcomes);
      await f.db.query(`DROP TRIGGER expire_build ON ${f.schema}.pipeline_builds`);
      await expire();
      const retry = await rlsSched.tickOne(rlsMeta, new Date(Date.now() + 3000));
      assert.equal(retry?.build?.emittedRows, 1);
    } finally {
      await rlsDb.close();
    }
  } finally {
    await f.db.query(`REVOKE ALL ON ALL TABLES IN SCHEMA ${f.schema} FROM "${rlsRole}"`).catch(() => {});
    await f.db.query(`REVOKE ALL ON ALL SEQUENCES IN SCHEMA ${f.schema} FROM "${rlsRole}"`).catch(() => {});
    await f.db.query(`REVOKE ALL ON SCHEMA ${f.schema} FROM "${rlsRole}"`).catch(() => {});
    await f.db.query(`DROP ROLE IF EXISTS "${rlsRole}"`).catch(() => {});
    await f.close();
  }
});

test('Foundry 0.11.1 hardening: DNS-rebinding connect-time SSRF pinning, redirect rejection, and createWorker PipelineSyncScheduler wiring', async t => {
  const f = await fixture();
  const workDir = mkdtempSync(join(tmpdir(), 'foundry-0111-'));
  const allowedDir = join(workDir, 'allowed');
  const snapshotDir = join(workDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  mkdirSync(snapshotDir, { recursive: true });
  t.after(async () => {
    rmSync(workDir, { recursive: true, force: true });
    await f.close();
  });

  const doc = baseDoc('HardeningOps', '1');
  await setGrants(f.db, 'publisher', [
    { resource: 'PlatformFixture', permission: 'manage_definition' },
    { resource: 'HardeningOps', permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, 'HardeningOps');
  const model = await metadata.publish(doc, emptyBindings, f.publisher);

  const owner = 'user:hardening-owner';
  await setGrants(f.db, owner, [
    ...businessGrants(model),
    { resource: 'HardeningOps', permission: 'view_definition' },
    { resource: 'HardeningOps', permission: 'edit_definition' },
    { resource: 'HardeningOps', permission: 'manage_definition' },
    { resource: resource('HardeningOps', 'datasource', 'OrdersFeed'), permission: 'ingest_source' },
  ]);
  const access = await Access.load(f.db, {
    owner,
    scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write'],
  });

  // 1. DNS rebinding SSRF defense: first lookup during register() returns a public IP,
  //    then connect-time lookup during capture() rebinds to 127.0.0.1 -> MUST be blocked at socket connect time!
  let lookupCalls = 0;
  const rebindingLookup = async () => {
    lookupCalls++;
    if (lookupCalls === 1) return [{ address: '93.184.216.34', family: 4 }];
    if (lookupCalls === 2) return [{ address: '127.0.0.1', family: 4 }];
    return [{ address: '::ffff:127.0.0.1', family: 6 }];
  };
  const strictOpts = {
    allowedInputRoots: [allowedDir],
    snapshotStorageRoot: snapshotDir,
    dnsLookup: rebindingLookup,
  };
  const strictConns = new DataConnections(f.db, strictOpts);
  const strictSnaps = new InputSnapshots(f.db, strictOpts);

  await strictConns.register(access, model, {
    name: 'rebind-feed',
    kind: 'http_json',
    datasource: 'OrdersFeed',
    config: { url: 'https://rebind.example.test/orders' },
  });
  assert.equal(lookupCalls, 1, 'register() performed initial DNS check');

  await assert.rejects(
    () => strictSnaps.capture(access, model, { connectionName: 'rebind-feed' }),
    /private or loopback IP address/,
    'connect-time DNS rebinding to 127.0.0.1 must be rejected',
  );
  assert.equal(lookupCalls, 2, 'capture() performed a single connect-time DNS lookup without double resolution');

  await assert.rejects(
    () => strictConns.probeSchema(access, model, 'rebind-feed'),
    /private or loopback IP address/,
    'connect-time DNS rebinding to ::ffff:127.0.0.1 must be rejected',
  );
  assert.equal(lookupCalls, 3);

  // 2. Built-in pinned HTTP client must reject 3xx redirects without following them
  let redirectTargetHit = false;
  const redirectServer = createServer((req, res) => {
    if (req.url === '/target') {
      redirectTargetHit = true;
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify([{ id: 'ord-r', code: 'REDIRECTED' }]));
      return;
    }
    res.writeHead(302, { location: '/target' });
    res.end();
  });
  redirectServer.listen(0, '127.0.0.1');
  await once(redirectServer, 'listening');
  t.after(() => new Promise<void>(resolve => redirectServer.close(() => resolve())));
  const redirectUrl = `http://127.0.0.1:${(redirectServer.address() as AddressInfo).port}/start`;

  const localOpts = { allowedInputRoots: [allowedDir], snapshotStorageRoot: snapshotDir, allowLocalHttp: true };
  const localConns = new DataConnections(f.db, localOpts);
  const localSnaps = new InputSnapshots(f.db, localOpts);
  await localConns.register(access, model, {
    name: 'redirect-feed',
    kind: 'http_json',
    datasource: 'OrdersFeed',
    config: { url: redirectUrl },
  });
  await assert.rejects(
    () => localSnaps.capture(access, model, { connectionName: 'redirect-feed' }),
    /redirects are forbidden/,
  );
  assert.equal(redirectTargetHit, false, 'Built-in pinned HTTP client must never follow redirects');

  // 2b. Built-in pinned HTTP client decodes gzip Content-Encoding and enforces maxBytes on decompressed output
  const gzipServer = createServer((req, res) => {
    if (req.url === '/bomb') {
      const huge = JSON.stringify([{ id: 'b1', code: 'A'.repeat(4096) }]);
      const gz = gzipSync(Buffer.from(huge, 'utf8'));
      res.writeHead(200, { 'content-type': 'application/json', 'content-encoding': 'gzip' });
      res.end(gz);
      return;
    }
    const payload = JSON.stringify([{ id: 'ord-gz', code: 'ORD-GZIP', updatedAt: '2026-11-30T09:00:00Z' }]);
    res.writeHead(200, { 'content-type': 'application/json', 'content-encoding': 'gzip' });
    res.end(gzipSync(Buffer.from(payload, 'utf8')));
  });
  gzipServer.listen(0, '127.0.0.1');
  await once(gzipServer, 'listening');
  t.after(() => new Promise<void>(resolve => gzipServer.close(() => resolve())));
  const gzipPort = (gzipServer.address() as AddressInfo).port;

  await localConns.register(access, model, {
    name: 'gzip-feed',
    kind: 'http_json',
    datasource: 'OrdersFeed',
    config: { url: `http://127.0.0.1:${gzipPort}/items`, headers: { 'Accept-Encoding': 'gzip' } },
  });
  const gzSnap = await localSnaps.capture(access, model, { connectionName: 'gzip-feed' });
  assert.equal(gzSnap.rowCount, 1);
  const gzPreview = await localSnaps.previewRows(access, model, { snapshotId: gzSnap.id });
  assert.equal(gzPreview.rows[0]?.code, 'ORD-GZIP');

  await localConns.register(access, model, {
    name: 'gzip-bomb',
    kind: 'http_json',
    datasource: 'OrdersFeed',
    config: { url: `http://127.0.0.1:${gzipPort}/bomb`, headers: { 'Accept-Encoding': 'gzip' }, maxBytes: 1024 },
  });
  await assert.rejects(
    () => localSnaps.capture(access, model, { connectionName: 'gzip-bomb' }),
    /exceeded maxBytes/,
    'Decompressed gzip payload exceeding maxBytes must be rejected',
  );

  // 3. Shipped createWorker() factory wires PipelineSyncScheduler from EIGOS_PIPELINE_SNAPSHOT_DIR / EIGOS_PIPELINE_INPUT_ROOTS
  const csvPath = join(allowedDir, 'worker-orders.csv');
  writeFileSync(csvPath, 'id,code,updatedAt\nord-w1,ORD-WORKER-1,2026-11-30T08:00:00Z\n', 'utf8');
  await localConns.register(access, model, {
    name: 'worker-csv',
    kind: 'file_csv',
    datasource: 'OrdersFeed',
    config: { path: csvPath },
  });
  const pipes = new Pipelines(f.db, localOpts);
  const pipe = await pipes.register(access, model, {
    name: 'worker-csv-pipe',
    version: '1.0.0',
    targetDatasource: 'OrdersFeed',
    definition: {
      primaryInput: 'raw',
      inputs: [{ alias: 'raw', connectionName: 'worker-csv' }],
      steps: [],
    },
  });
  const scheduler = new PipelineSyncScheduler(f.db, localOpts);
  await scheduler.configure(access, model, {
    pipelineId: pipe.id,
    intervalSeconds: 60,
    mode: 'full',
    enabled: true,
    startImmediately: true,
  });

  const capabilities = {
    ...assembleRuntime(f.db, doc.functionTypes, new Map(), new Map()),
    projectTaskResult: (value: unknown) => value,
  };
  const worker = createWorker(
    f.db,
    metadata,
    capabilities,
    { model: 'test-noop', async run() {} },
    {
      EIGOS_PIPELINE_SNAPSHOT_DIR: snapshotDir,
      EIGOS_PIPELINE_INPUT_ROOTS: allowedDir,
    },
  );
  const didWork = await worker.runOne('scheduled');
  assert.equal(didWork, true, 'createWorker() must wire PipelineSyncScheduler and execute due schedules');

  const schedulesAfter = await scheduler.list(access, model);
  assert.equal(schedulesAfter.length, 1);
  assert.ok(schedulesAfter[0]!.lastBuildId, 'Scheduled sync must record lastBuildId after worker.runOne()');
  assert.equal(schedulesAfter[0]!.lastError, null);
});

test('Gateway resolves external listener credentials on creation and delivery without disclosing them', async t => {
  const f = await fixture();
  t.after(f.close);
  const owner = 'listener-owner';
  const base = [
    ...businessGrants(f.model),
    { resource: 'PlatformFixture/datasource/TestInventory', permission: 'ingest_source' as const },
    { resource: 'PlatformFixture/listener/TestInventory', permission: 'ingest_listener' as const },
  ];
  const grant = (ref: string) => ({
    permission: 'ingest_listener' as const,
    resource: 'PlatformFixture/listener-secret/' + digest([owner, 'TestInventory', 'bearer_token', ref]),
  });
  const grants = [...base, grant('listener_key'), grant('missing')];
  await setGrants(f.db, owner, grants);
  // Even a copied grant for the same reference cannot cross tenant boundaries.
  await setGrants(f.db, 'other-owner', grants);
  const token = 'listener-test-admin-'.repeat(3);
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: token,
  });
  const credential = randomUUID();
  let failure: 'sync' | 'async' | 'empty' | undefined;
  let duringLookup: (() => Promise<void>) | undefined;
  const lookups: string[] = [];
  const logs: string[] = [];
  t.mock.method(process.stderr, 'write', (chunk: unknown) => { logs.push(String(chunk)); return true; });
  const secrets = {
    get(name: string): Promise<string> {
      lookups.push(name);
      if (duringLookup) return duringLookup().then(() => credential);
      if (failure === 'sync') throw new Error('sync failure ' + credential);
      if (failure === 'async' || name === 'missing') return Promise.reject(new Error('async failure ' + credential));
      return Promise.resolve(failure === 'empty' ? '' : credential);
    },
  };
  const runtime = { ...f.capabilities, projectTaskResult: (value: unknown) => value };
  const { app } = createHostApp(config, f.db, runtime, 'PlatformFixture',
    async bearer => ({ owner: bearer === token ? owner : 'other-owner', scopes: ['ontology:read', 'ontology:write', 'data:write', 'data:read'] }),
    undefined, { dataConnections: { allowedInputRoots: [], snapshotStorageRoot: tmpdir(), secrets } });
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const client = new OntologyClient({ baseUrl, token, ontology: 'PlatformFixture' });
  const other = new OntologyClient({ baseUrl, token: 'other-token', ontology: 'PlatformFixture' });
  const create = (secretRef: string, sdk = client, authKind = 'bearer_token') =>
    sdk.service<{ id: string; endpoint: string }>('create_inbound_listener', {
      datasource: 'TestInventory', stream: 'inventory', authKind, secretRef,
      rateLimit: { perMinute: 60, burst: 10 }, expiresAt: new Date(Date.now() + 3600_000).toISOString(),
    });
  await assert.rejects(create('listener_key', other), { status: 403 });
  await assert.rejects(create('missing', other), { status: 403 });
  await assert.rejects(create('listener_key', client, 'hmac_sha256'), { status: 403 });
  await assert.rejects(create('compute_key'), { status: 403 });
  assert.deepEqual(lookups, []);
  const unavailable = (error: Error & { status?: number }) =>
    error.status === 409 && !JSON.stringify(error).includes(credential) && !error.message.includes(credential);
  await assert.rejects(create('missing'), unavailable);
  for (failure of ['sync', 'async', 'empty'] as const) await assert.rejects(create('listener_key'), unavailable);
  failure = undefined;
  const listener = await create('listener_key');
  assert.equal(Object.hasOwn(listener, 'secret'), false);
  assert.ok(!JSON.stringify([listener, await client.service('list_inbound_listeners', {})]).includes(credential));
  const deliver = async (bearer: string | undefined, status: number) => {
    const response = await fetch(baseUrl + listener.endpoint, {
      method: 'POST',
      headers: {
        'content-type': 'application/json', 'x-foundry-delivery-id': randomUUID(),
        ...(bearer ? { authorization: 'Bearer ' + bearer } : {}),
      },
      body: JSON.stringify({ observedAt: new Date().toISOString(), rows: [{ id: 'one', name: 'One' }] }),
    });
    const text = await response.text();
    assert.ok(!text.includes(credential) && !text.includes('wrong-token'));
    assert.equal(response.status, status, text);
  };
  await deliver(undefined, 401);
  await deliver('wrong-token', 401);
  for (failure of ['sync', 'async', 'empty'] as const) await deliver(credential, 401);
  failure = undefined;
  const priorLookups = lookups.length;
  await setGrants(f.db, owner, base);
  await deliver(credential, 403);
  assert.equal(lookups.length, priorLookups);
  await setGrants(f.db, owner, grants);
  await deliver(credential, 202);
  // Change the binding after the initial read, before the resolver returns.
  duringLookup = async () => {
    await f.db.query(`UPDATE ${f.db.schema}.inbound_listeners SET stream='changed' WHERE id=$1`, [listener.id]);
  };
  await deliver(credential, 401);
  await f.db.query(`UPDATE ${f.db.schema}.inbound_listeners SET stream='inventory' WHERE id=$1`, [listener.id]);
  duringLookup = async () => {
    await f.db.query(`UPDATE ${f.db.schema}.inbound_listeners SET expires_at=clock_timestamp() WHERE id=$1`, [listener.id]);
  };
  await deliver(credential, 401);
  await f.db.query(`UPDATE ${f.db.schema}.inbound_listeners SET expires_at=now()+interval '1 hour' WHERE id=$1`, [listener.id]);
  let acknowledged = false;
  duringLookup = async () => {
    const revoked = await client.service<{ enabled: boolean }>('revoke_inbound_listener', { id: listener.id });
    acknowledged = !revoked.enabled;
  };
  await deliver(credential, 401);
  assert.equal(acknowledged, true);
  duringLookup = undefined;
  await deliver(credential, 401);
  const deliveries = await f.db.query(`SELECT * FROM ${f.db.schema}.inbound_deliveries WHERE listener_id=$1`, [listener.id]);
  assert.equal(deliveries.rowCount, 1);
  assert.equal(deliveries.rows[0]?.state, 'enqueued');
  const stored = await f.db.query(`SELECT * FROM ${f.db.schema}.inbound_listeners WHERE id=$1`, [listener.id]);
  const queued = await f.db.query(`SELECT * FROM ${f.db.schema}.index_transactions`);
  assert.equal(queued.rowCount, 1);
  assert.ok(!JSON.stringify([stored.rows, deliveries.rows, queued.rows, logs]).includes(credential));
});
