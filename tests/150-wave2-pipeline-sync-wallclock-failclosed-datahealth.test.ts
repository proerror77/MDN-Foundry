import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { existsSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { createHostApp } from '../apps/gateway/host.js';
import { createWorker } from '../apps/worker/start.js';
import { readConfig } from '../packages/core/config.js';
import { Conflict, InvalidInput, type Principal } from '../packages/core/identity.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import {
  DataConnections,
  HttpJsonUpstreamError,
  InputSnapshots,
  configuredAllowLocalHttp,
  configuredDataConnectionOptions,
} from '../packages/runtime/data-connections.js';
import { DataHealthEngine } from '../packages/runtime/data-health.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import {
  PipelineSyncScheduler,
  computeNextWallClockRunAt,
} from '../packages/runtime/pipeline-sync.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import { OntologyClient } from '../packages/sdk/client.js';

const xhsLeadOntology: OntologyDocument = {
  id: 'XhsLeadSyncOps',
  version: '1',
  objectTypes: [
    {
      apiName: 'SocialLead',
      displayName: 'Social Lead',
      description: 'Social recruitment / B2B lead ingested from loopback source agent',
      primaryKey: 'leadKey',
      titleProperty: 'leadKey',
      properties: {
        leadKey: { description: 'Stable lead primary key', schema: { type: 'string' }, required: true },
        noteId: { description: 'Note ID', schema: { type: 'string' }, required: true },
        sourceUrl: { description: 'Source URL', schema: { type: 'string' }, required: true },
        sourceChannel: { description: 'Source channel', schema: { type: 'string' }, required: true },
        followUpChannel: { description: 'Follow up channel', schema: { type: 'string' }, required: true },
        capturedAt: { description: 'Capture timestamp', schema: { type: 'string' }, required: false },
      },
      interfaces: {},
    },
  ],
  interfaceTypes: [],
  linkTypes: [],
  actionTypes: [],
  functionTypes: [
    {
      apiName: 'ReadSocialLeads',
      description: 'Read social leads datasource',
      parameters: { type: 'object' },
      returns: { type: 'object' },
      source: 'SocialLeadApi',
    },
  ],
  dataSources: [
    {
      apiName: 'SocialLeadRawSource',
      objectType: 'SocialLead',
      function: 'ReadSocialLeads',
      properties: {
        leadKey: 'leadKey',
        noteId: 'noteId',
        sourceUrl: 'sourceUrl',
        sourceChannel: 'sourceChannel',
        followUpChannel: 'followUpChannel',
        capturedAt: 'capturedAt',
      },
    },
  ],
};

async function createRlsFixture() {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');
  const schema = 'eigos_w2_' + randomUUID().replaceAll('-', '');
  const workDir = mkdtempSync(join(tmpdir(), 'foundry-w2-196-'));
  const inputDir = join(workDir, 'inputs');
  const snapshotDir = join(workDir, 'snapshots');
  mkdirSync(inputDir, { recursive: true });
  mkdirSync(snapshotDir, { recursive: true });

  const adminDb = new Database(url, schema);
  const roleName = 'w2_rls_' + randomUUID().replaceAll('-', '').slice(0, 12);
  let rlsDb: Database | undefined;

  const close = async () => {
    try {
      await rlsDb?.close();
    } finally {
      try {
        await adminDb.query(`REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} FROM "${roleName}"`).catch(() => {});
        await adminDb.query(`REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA ${adminDb.schema} FROM "${roleName}"`).catch(() => {});
        await adminDb.query(`REVOKE USAGE ON SCHEMA ${adminDb.schema} FROM "${roleName}"`).catch(() => {});
        await adminDb.query(`DROP SCHEMA IF EXISTS ${adminDb.schema} CASCADE`).catch(() => {});
        await adminDb.query(`DROP ROLE IF EXISTS "${roleName}"`).catch(() => {});
      } finally {
        await adminDb.close();
        rmSync(workDir, { recursive: true, force: true });
      }
    }
  };

  try {
    await initializeDatabase(adminDb);
    const { tables } = await installOwnerIsolation(adminDb);
    for (const table of tables) {
      await adminDb.query(`ALTER TABLE ${adminDb.schema}.${table} FORCE ROW LEVEL SECURITY`);
    }
    await adminDb.query(`CREATE ROLE "${roleName}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS`);
    await adminDb.query(`GRANT USAGE ON SCHEMA ${adminDb.schema} TO "${roleName}"`);
    await adminDb.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${adminDb.schema} TO "${roleName}"`);
    await adminDb.query(`GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} TO "${roleName}"`);

    const roleUrl = new URL(url);
    roleUrl.username = roleName;
    roleUrl.password = 'synthetic-only';
    rlsDb = new Database(roleUrl.toString(), schema, undefined, undefined, true);
    await assertOwnerIsolation(rlsDb);

    const capabilities = {
      ...assembleRuntime(
        rlsDb,
        xhsLeadOntology.functionTypes,
        new Map([['ReadSocialLeads', async () => []]]),
        new Map([
          [
            'SocialLeadRawSource',
            {
              async assertCurrent() {},
              async apply() {
                return { receipt: { type: 'SocialLead', id: '0' }, objects: [] };
              },
            },
          ],
        ]),
      ),
      projectTaskResult: (value: unknown) => value,
    };

    await setGrants(adminDb, 'publisher', [{ resource: xhsLeadOntology.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(adminDb, { owner: 'publisher', scopes: [] });
    const adminMeta = new Metadata(adminDb, xhsLeadOntology.id);
    const model = await adminMeta.publish(xhsLeadOntology, capabilities, publisher);

    const ownerA = 'user:xhs-tenant-a';
    const ownerB = 'user:xhs-tenant-b';
    const grants = [
      ...businessGrants(model),
      { resource: xhsLeadOntology.id, permission: 'view_definition' as const },
      { resource: xhsLeadOntology.id, permission: 'edit_definition' as const },
      { resource: xhsLeadOntology.id, permission: 'manage_definition' as const },
      { resource: resource(xhsLeadOntology.id, 'datasource', 'SocialLeadRawSource'), permission: 'ingest_source' as const },
      { resource: resource(xhsLeadOntology.id, 'source', 'SocialLeadApi'), permission: 'read_source' as const },
    ];
    await setGrants(adminDb, ownerA, grants);
    await setGrants(adminDb, ownerB, grants);

    const principalA: Principal = {
      owner: ownerA,
      scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write', 'tasks:read', 'tasks:write'],
    };
    const principalB: Principal = {
      owner: ownerB,
      scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write', 'tasks:read', 'tasks:write'],
    };
    const accessA = await Access.load(rlsDb, principalA);
    const accessB = await Access.load(rlsDb, principalB);
    const metadata = new Metadata(rlsDb, xhsLeadOntology.id);

    return {
      url,
      roleUrl: roleUrl.toString(),
      schema,
      roleName,
      adminDb,
      rlsDb,
      metadata,
      model,
      capabilities,
      ownerA,
      ownerB,
      principalA,
      principalB,
      accessA,
      accessB,
      workDir,
      inputDir,
      snapshotDir,
      close,
    };
  } catch (error) {
    await close();
    throw error;
  }
}

test('Gap A: allowLocalHttp env precedence, loopback-only SSRF boundary, and Gateway/Worker parity', async t => {
  // 1. Env parsing & precedence matrix
  assert.equal(configuredAllowLocalHttp({}), false);
  assert.equal(configuredAllowLocalHttp({ FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '1' }), true);
  assert.equal(configuredAllowLocalHttp({ FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: ' TRUE ' }), true);
  assert.equal(configuredAllowLocalHttp({ FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: 'yes' }), true);
  assert.equal(configuredAllowLocalHttp({ MDN_COMPUTE_ALLOW_LOCAL_HTTP: '1' }), true);
  assert.equal(configuredAllowLocalHttp({ MDN_COMPUTE_ALLOW_LOCAL_HTTP: 'true' }), true);
  assert.equal(configuredAllowLocalHttp({ MDN_COMPUTE_ALLOW_LOCAL_HTTP: 'Yes' }), true);
  // Explicit falsy primary MUST override truthy MDN_COMPUTE_ALLOW_LOCAL_HTTP fallback!
  assert.equal(
    configuredAllowLocalHttp({
      FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '0',
      MDN_COMPUTE_ALLOW_LOCAL_HTTP: '1',
    }),
    false,
  );
  assert.equal(
    configuredAllowLocalHttp({
      FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: 'false',
      MDN_COMPUTE_ALLOW_LOCAL_HTTP: 'true',
    }),
    false,
  );
  assert.equal(
    configuredAllowLocalHttp({
      FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: 'NO',
      MDN_COMPUTE_ALLOW_LOCAL_HTTP: '1',
    }),
    false,
  );
  // Invalid non-empty primary fails closed without crashing
  assert.equal(
    configuredAllowLocalHttp({
      FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: 'invalid-bool',
      MDN_COMPUTE_ALLOW_LOCAL_HTTP: '1',
    }),
    false,
  );
  // Empty primary falls back cleanly to MDN_COMPUTE_ALLOW_LOCAL_HTTP
  assert.equal(
    configuredAllowLocalHttp({
      FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '   ',
      MDN_COMPUTE_ALLOW_LOCAL_HTTP: '1',
    }),
    true,
  );

  const f = await createRlsFixture();
  t.after(f.close);

  const optsPrimary = configuredDataConnectionOptions({
    FOUNDRY_PIPELINE_SNAPSHOT_DIR: f.snapshotDir,
    FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '1',
  });
  assert.equal(optsPrimary?.allowLocalHttp, true);

  const optsFallback = configuredDataConnectionOptions({
    FOUNDRY_PIPELINE_SNAPSHOT_DIR: f.snapshotDir,
    MDN_COMPUTE_ALLOW_LOCAL_HTTP: '1',
  });
  assert.equal(optsFallback?.allowLocalHttp, true);

  const optsOverrideFalse = configuredDataConnectionOptions({
    FOUNDRY_PIPELINE_SNAPSHOT_DIR: f.snapshotDir,
    FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '0',
    MDN_COMPUTE_ALLOW_LOCAL_HTTP: '1',
  });
  assert.equal(optsOverrideFalse?.allowLocalHttp, false);

  const optsDefault = configuredDataConnectionOptions({
    FOUNDRY_PIPELINE_SNAPSHOT_DIR: f.snapshotDir,
  });
  assert.equal(optsDefault?.allowLocalHttp ?? false, false);

  // 2. Real loopback HTTP server
  let hits = 0;
  const server = createServer((req, res) => {
    hits++;
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(
      JSON.stringify({
        complete: true,
        totalRows: 1,
        items: [
          {
            leadKey: 'xhs:note-1',
            noteId: 'note-1',
            sourceUrl: 'https://www.xiaohongshu.com/explore/note-1',
            sourceChannel: 'xiaohongshu',
            followUpChannel: 'email',
            capturedAt: '2026-12-17T01:20:00Z',
          },
        ],
      }),
    );
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolveClose => server.close(() => resolveClose())));
  const port = (server.address() as AddressInfo).port;
  const loopbackUrl = `http://127.0.0.1:${port}/v1/xhs/leads`;

  // 3. Default allowLocalHttp=false rejects 127.0.0.1
  const strictConns = new DataConnections(f.rlsDb, optsDefault);
  await assert.rejects(
    () =>
      strictConns.register(f.accessA, f.model, {
        name: 'blocked-loopback',
        kind: 'http_json',
        datasource: 'SocialLeadRawSource',
        config: { url: loopbackUrl },
      }),
    /must use https/,
  );

  // 4. allowLocalHttp=true allows loopback (127.0.0.1, localhost, ::1) but STILL blocks metadata/RFC1918/private/DNS rebind!
  const localConns = new DataConnections(f.rlsDb, {
    ...optsPrimary!,
    dnsLookup: async host => {
      if (host === 'localhost') return [{ address: '127.0.0.1', family: 4 }];
      if (host === 'imds-rebind.example.test') return [{ address: '169.254.169.254', family: 4 }];
      if (host === 'rfc1918-rebind.example.test') return [{ address: '10.0.0.1', family: 4 }];
      if (host === 'loopback-rebind.example.test') return [{ address: '127.0.0.1', family: 4 }];
      return [{ address: '93.184.216.34', family: 4 }];
    },
  });

  // Allowed loopback targets
  await localConns.register(f.accessA, f.model, {
    name: 'ok-127',
    kind: 'http_json',
    datasource: 'SocialLeadRawSource',
    config: { url: loopbackUrl, itemsPath: 'items' },
  });
  await localConns.register(f.accessA, f.model, {
    name: 'ok-localhost',
    kind: 'http_json',
    datasource: 'SocialLeadRawSource',
    config: { url: `http://localhost:${port}/v1/xhs/leads`, itemsPath: 'items' },
  });
  await localConns.register(f.accessA, f.model, {
    name: 'ok-ipv6-loopback',
    kind: 'http_json',
    datasource: 'SocialLeadRawSource',
    config: { url: `http://[::1]:${port}/v1/xhs/leads`, itemsPath: 'items' },
  });

  // Blocked non-loopback private/link-local/metadata/plain-http targets even when allowLocalHttp=true!
  const blockedUrls = [
    'http://169.254.169.254/latest/meta-data/',
    'https://169.254.169.254/latest/meta-data/',
    'http://10.0.0.1/internal',
    'https://10.0.0.1/internal',
    'https://172.16.0.1/internal',
    'https://192.168.1.1/internal',
    'https://[::ffff:169.254.169.254]/latest/meta-data/',
    'https://[::ffff:10.0.0.1]/internal',
    'https://[fe80::1]/link-local',
    'https://0.0.0.0/zero',
    'https://[::]/zero',
    'http://public.example.com/plain-http-forbidden',
    'https://printer.local/mdns',
    'https://imds-rebind.example.test/meta',
    'https://rfc1918-rebind.example.test/internal',
    'https://loopback-rebind.example.test/rebind',
  ];
  for (const badUrl of blockedUrls) {
    await assert.rejects(
      () =>
        localConns.register(f.accessA, f.model, {
          name: 'blocked-' + randomUUID().slice(0, 8),
          kind: 'http_json',
          datasource: 'SocialLeadRawSource',
          config: { url: badUrl },
        }),
      /must use https|private|link-local|localhost|local domains/i,
      `allowLocalHttp=true must still block SSRF target: ${badUrl}`,
    );
  }

  // 5. Real Gateway + real Worker parity using env vars (NO manual options.dataConnections override!)
  const devToken = 'foundry-w2-gap-a-token-'.repeat(2);
  const startGatewayWithEnv = async (extraEnv: Record<string, string>) => {
    const config = readConfig({
      DATABASE_URL: f.roleUrl,
      EIGOS_AUTH_MODE: 'development',
      EIGOS_DEV_TOKEN: devToken,
      FOUNDRY_PIPELINE_SNAPSHOT_DIR: f.snapshotDir,
      FOUNDRY_PIPELINE_INPUT_ROOTS: f.inputDir,
      ...extraEnv,
    });
    const host = createHostApp(
      config,
      f.rlsDb,
      f.capabilities,
      xhsLeadOntology.id,
      async token => {
        if (token === devToken) return f.principalA;
        throw new Error('Unauthorized');
      },
      undefined,
      { licenseGate: false },
    );
    const srv = host.app.listen(0, '127.0.0.1');
    await once(srv, 'listening');
    const baseUrl = `http://127.0.0.1:${(srv.address() as AddressInfo).port}`;
    return { baseUrl, close: () => new Promise<void>(r => srv.close(() => r())) };
  };

  // 5a. Gateway rejects loopback when FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP=0 overrides MDN_COMPUTE_ALLOW_LOCAL_HTTP=1
  const gwDenied = await startGatewayWithEnv({
    FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '0',
    MDN_COMPUTE_ALLOW_LOCAL_HTTP: '1',
  });
  t.after(gwDenied.close);
  const deniedSdk = new OntologyClient({ baseUrl: gwDenied.baseUrl, token: devToken, ontology: xhsLeadOntology.id });
  await assert.rejects(
    () =>
      deniedSdk.registerDataConnection({
        name: 'gw-denied-loopback',
        kind: 'http_json',
        datasource: 'SocialLeadRawSource',
        config: { url: loopbackUrl, itemsPath: 'items' },
      }),
    { status: 400 },
  );

  // 5b. Gateway + Worker BOTH succeed via MDN_COMPUTE_ALLOW_LOCAL_HTTP=1 fallback
  const gwFallback = await startGatewayWithEnv({
    MDN_COMPUTE_ALLOW_LOCAL_HTTP: '1',
  });
  t.after(gwFallback.close);
  const fallbackSdk = new OntologyClient({ baseUrl: gwFallback.baseUrl, token: devToken, ontology: xhsLeadOntology.id });
  await fallbackSdk.registerDataConnection({
    name: 'gw-worker-parity-conn',
    kind: 'http_json',
    datasource: 'SocialLeadRawSource',
    syncMode: 'snapshot',
    config: { url: loopbackUrl, itemsPath: 'items' },
  });
  const probed = await fallbackSdk.probeDataConnection<{ rowCount: number }>('gw-worker-parity-conn');
  assert.equal(probed.rowCount, 1);

  const pipe = await fallbackSdk.registerPipeline<{ id: string }>({
    name: 'parity-pipe',
    version: '1.0.0',
    targetDatasource: 'SocialLeadRawSource',
    definition: {
      primaryInput: 'xhs',
      inputs: [{ alias: 'xhs', connectionName: 'gw-worker-parity-conn' }],
      steps: [],
      expectations: [],
    },
  });
  await fallbackSdk.configurePipelineSyncSchedule({
    pipelineId: pipe.id,
    intervalSeconds: 60,
    mode: 'full',
    enabled: true,
    startImmediately: true,
  });

  const hitsBeforeWorker = hits;
  const worker = createWorker(
    f.rlsDb,
    f.metadata,
    f.capabilities,
    { model: 'noop', async run() {} },
    {
      FOUNDRY_PIPELINE_SNAPSHOT_DIR: f.snapshotDir,
      FOUNDRY_PIPELINE_INPUT_ROOTS: f.inputDir,
      MDN_COMPUTE_ALLOW_LOCAL_HTTP: '1',
    },
  );
  const didWork = await worker.runOne('pipeline-sync');
  assert.equal(didWork, true);
  assert.equal(hits, hitsBeforeWorker + 1, 'Worker must reach loopback upstream via MDN_COMPUTE_ALLOW_LOCAL_HTTP=1 fallback');
  const schedules = await fallbackSdk.listPipelineSyncSchedules<{ pipelineId: string; lastBuildId: string | null; lastError: string | null }>();
  const sched = schedules.items.find(s => s.pipelineId === pipe.id);
  assert.ok(sched?.lastBuildId, 'Worker scheduled build must succeed via loopback connection');
  assert.equal(sched?.lastError, null);

  // 5c. Gateway with explicit options.dataConnections omitting allowLocalHttp MUST still propagate env allowLocalHttp
  // to InputSnapshots, Pipelines, and PipelineSyncScheduler (not just DataConnections!)
  const cfgWithEnvAllow = readConfig({
    DATABASE_URL: f.roleUrl,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: devToken,
    FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '1',
  });
  const hostMergedOpts = createHostApp(
    cfgWithEnvAllow,
    f.rlsDb,
    f.capabilities,
    xhsLeadOntology.id,
    async token => {
      if (token === devToken) return f.principalA;
      throw new Error('Unauthorized');
    },
    undefined,
    {
      licenseGate: false,
      dataConnections: {
        allowedInputRoots: [f.inputDir],
        snapshotStorageRoot: f.snapshotDir,
      },
    },
  );
  const srvMerged = hostMergedOpts.app.listen(0, '127.0.0.1');
  await once(srvMerged, 'listening');
  t.after(() => new Promise<void>(r => srvMerged.close(() => r())));
  const mergedSdk = new OntologyClient({
    baseUrl: `http://127.0.0.1:${(srvMerged.address() as AddressInfo).port}`,
    token: devToken,
    ontology: xhsLeadOntology.id,
  });
  await mergedSdk.registerDataConnection({
    name: 'gw-merged-allow-conn',
    kind: 'http_json',
    datasource: 'SocialLeadRawSource',
    syncMode: 'snapshot',
    config: { url: loopbackUrl, itemsPath: 'items' },
  });
  const capturedMerged = await mergedSdk.captureInputSnapshot<{ id: string; rowCount: number }>({
    connectionName: 'gw-merged-allow-conn',
  });
  assert.equal(capturedMerged.rowCount, 1, 'InputSnapshots must inherit resolved allowLocalHttp when options.dataConnections omits it');

  // 5d. Worker parity: createWorker with explicit options.dataConnections omitting allowLocalHttp MUST inherit
  // FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP / MDN_COMPUTE_ALLOW_LOCAL_HTTP from env and honor explicit 0 override!
  const workerDataConnOpts = {
    allowedInputRoots: [f.inputDir],
    snapshotStorageRoot: f.snapshotDir,
  };
  const makeScheduleDue = async () => {
    await f.adminDb.query(
      `UPDATE ${f.adminDb.schema}.pipeline_sync_schedules SET next_run_at = now() - interval '1 second', last_error = NULL WHERE pipeline_id = $1`,
      [pipe.id],
    );
  };

  // Primary FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP=1 with explicit options.dataConnections (no allowLocalHttp)
  await makeScheduleDue();
  const hitsBeforePrimary = hits;
  const workerMergedPrimary = createWorker(
    f.rlsDb,
    f.metadata,
    f.capabilities,
    { model: 'noop', async run() {} },
    { FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '1' },
    { dataConnections: workerDataConnOpts },
  );
  assert.equal(await workerMergedPrimary.runOne('pipeline-sync'), true);
  assert.equal(hits, hitsBeforePrimary + 1, 'Worker with explicit dataConnections omitting allowLocalHttp must inherit FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP=1');
  const schedAfterPrimary = (await fallbackSdk.listPipelineSyncSchedules<{ pipelineId: string; lastError: string | null }>()).items.find(s => s.pipelineId === pipe.id);
  assert.equal(schedAfterPrimary?.lastError, null);

  // Fallback MDN_COMPUTE_ALLOW_LOCAL_HTTP=1 with explicit options.dataConnections (no allowLocalHttp)
  await makeScheduleDue();
  const hitsBeforeFallbackMerged = hits;
  const workerMergedFallback = createWorker(
    f.rlsDb,
    f.metadata,
    f.capabilities,
    { model: 'noop', async run() {} },
    { MDN_COMPUTE_ALLOW_LOCAL_HTTP: '1' },
    { dataConnections: workerDataConnOpts },
  );
  assert.equal(await workerMergedFallback.runOne('pipeline-sync'), true);
  assert.equal(hits, hitsBeforeFallbackMerged + 1, 'Worker with explicit dataConnections omitting allowLocalHttp must inherit MDN_COMPUTE_ALLOW_LOCAL_HTTP=1 fallback');
  const schedAfterFallback = (await fallbackSdk.listPipelineSyncSchedules<{ pipelineId: string; lastError: string | null }>()).items.find(s => s.pipelineId === pipe.id);
  assert.equal(schedAfterFallback?.lastError, null);

  // Explicit FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP=0 overriding MDN_COMPUTE_ALLOW_LOCAL_HTTP=1 MUST reject loopback!
  await makeScheduleDue();
  const hitsBeforeDenied = hits;
  const workerMergedDenied = createWorker(
    f.rlsDb,
    f.metadata,
    f.capabilities,
    { model: 'noop', async run() {} },
    { FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '0', MDN_COMPUTE_ALLOW_LOCAL_HTTP: '1' },
    { dataConnections: workerDataConnOpts },
  );
  assert.equal(await workerMergedDenied.runOne('pipeline-sync'), true);
  assert.equal(hits, hitsBeforeDenied, 'Worker with FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP=0 override must not hit loopback upstream');
  const schedAfterDenied = (await fallbackSdk.listPipelineSyncSchedules<{ pipelineId: string; lastError: string | null }>()).items.find(s => s.pipelineId === pipe.id);
  assert.match(schedAfterDenied?.lastError ?? '', /must use https/i);

  // P2 isolation: when process.env had MDN_COMPUTE_ALLOW_LOCAL_HTTP=1 during assembleRuntime(), createWorker with custom
  // env disabling loopback MUST override ComputeRegistry.allowLocalHttp to false!
  const prevComputeAllow = process.env.MDN_COMPUTE_ALLOW_LOCAL_HTTP;
  const prevDcAllow = process.env.FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP;
  try {
    delete process.env.FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP;
    process.env.MDN_COMPUTE_ALLOW_LOCAL_HTTP = '1';
    const isolatedCap = {
      ...assembleRuntime(f.rlsDb, xhsLeadOntology.functionTypes, new Map([['ReadSocialLeads', async () => []]]), new Map()),
      projectTaskResult: (value: unknown) => value,
    };
    const beforeAttach = (isolatedCap.functions as unknown as { computeRegistry?: { allowLocalHttp?: boolean } }).computeRegistry;
    assert.equal(beforeAttach?.allowLocalHttp, true, 'assembleRuntime picks up process.env.MDN_COMPUTE_ALLOW_LOCAL_HTTP=1');
    createWorker(
      f.rlsDb,
      f.metadata,
      isolatedCap,
      { model: 'noop', async run() {} },
      { FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '0', MDN_COMPUTE_ALLOW_LOCAL_HTTP: '1' },
    );
    const afterAttach = (isolatedCap.functions as unknown as { computeRegistry?: { allowLocalHttp?: boolean } }).computeRegistry;
    assert.equal(afterAttach?.allowLocalHttp, false, 'createWorker custom env overriding loopback to 0 must isolate ComputeRegistry to allowLocalHttp=false');
  } finally {
    if (prevComputeAllow === undefined) delete process.env.MDN_COMPUTE_ALLOW_LOCAL_HTTP;
    else process.env.MDN_COMPUTE_ALLOW_LOCAL_HTTP = prevComputeAllow;
    if (prevDcAllow === undefined) delete process.env.FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP;
    else process.env.FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP = prevDcAllow;
  }
});

test('Gap B: http_json timeoutMs <= 600_000 validation, Forge PR #59 contract, and lease renewal across slow capture', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  let delayMs = 0;
  let concurrentSeen = 0;
  let inFlight = 0;
  let requests = 0;
  const expectedToken = 'forge-pr59-xhs-token-0123456789abcdef';

  const server = createServer(async (req, res) => {
    requests++;
    if (req.headers.authorization !== `Bearer ${expectedToken}`) {
      res.writeHead(401, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: 'unauthorized' }));
      return;
    }
    inFlight++;
    if (inFlight > concurrentSeen) concurrentSeen = inFlight;
    try {
      if (delayMs > 0) await new Promise(r => setTimeout(r, delayMs));
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(
        JSON.stringify({
          complete: true,
          totalRows: 1,
          items: [
            {
              leadKey: 'xhs:slow-1',
              noteId: 'slow-1',
              sourceUrl: 'https://www.xiaohongshu.com/explore/slow-1',
              sourceChannel: 'xiaohongshu',
              followUpChannel: 'email',
              capturedAt: '2026-12-17T01:20:00Z',
            },
          ],
        }),
      );
    } finally {
      inFlight--;
    }
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(r => server.close(() => r())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const secrets = {
    async get(ref: string) {
      if (ref === 'xhs_source_agent_token') return expectedToken;
      throw new Error('Unknown secret');
    },
  };
  const connOpts = {
    allowedInputRoots: [f.inputDir],
    snapshotStorageRoot: f.snapshotDir,
    allowLocalHttp: true,
    secrets,
    allowedSecretRefs: ['xhs_source_agent_token'],
  };

  // Start Gateway to verify HTTP 400 validation via real HTTP service endpoint
  const devToken = 'foundry-w2-gap-b-token-'.repeat(2);
  const config = readConfig({
    DATABASE_URL: f.roleUrl,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: devToken,
  });
  const host = createHostApp(
    config,
    f.rlsDb,
    f.capabilities,
    xhsLeadOntology.id,
    async token => {
      if (token === devToken) return f.principalA;
      throw new Error('Unauthorized');
    },
    undefined,
    { dataConnections: connOpts, licenseGate: false },
  );
  const gw = host.app.listen(0, '127.0.0.1');
  await once(gw, 'listening');
  t.after(() => new Promise<void>(r => gw.close(() => r())));
  const gwUrl = `http://127.0.0.1:${(gw.address() as AddressInfo).port}`;
  const sdk = new OntologyClient({ baseUrl: gwUrl, token: devToken, ontology: xhsLeadOntology.id });

  // 1. Forge PR #59 exact config (timeoutMs: 480_000) + upper bound (600_000) + default (10_000)
  const forgeConn = await sdk.registerDataConnection<{ config: { timeoutMs: number } }>({
    name: 'mdn-xhs-social-leads-http',
    kind: 'http_json',
    datasource: 'SocialLeadRawSource',
    secretRef: 'xhs_source_agent_token',
    syncMode: 'snapshot',
    config: {
      url: `${baseUrl}/v1/xhs/leads`,
      itemsPath: 'items',
      completeExport: { completePath: 'complete', totalRowsPath: 'totalRows' },
      authHeader: 'Authorization',
      authPrefix: 'Bearer ',
      timeoutMs: 480_000,
    },
  });
  assert.equal(forgeConn.config.timeoutMs, 480_000);

  const maxConn = await sdk.registerDataConnection<{ config: { timeoutMs: number } }>({
    name: 'max-timeout-conn',
    kind: 'http_json',
    datasource: 'SocialLeadRawSource',
    secretRef: 'xhs_source_agent_token',
    config: { url: `${baseUrl}/v1/xhs/leads`, itemsPath: 'items', timeoutMs: 600_000 },
  });
  assert.equal(maxConn.config.timeoutMs, 600_000);

  const defaultConn = await sdk.registerDataConnection<{ config: { timeoutMs: number } }>({
    name: 'default-timeout-conn',
    kind: 'http_json',
    datasource: 'SocialLeadRawSource',
    secretRef: 'xhs_source_agent_token',
    config: { url: `${baseUrl}/v1/xhs/leads`, itemsPath: 'items' },
  });
  assert.equal(defaultConn.config.timeoutMs, 10_000);

  // 2. Reject invalid timeoutMs with HTTP 400
  for (const badTimeout of [600_001, 0, -1000, 499, 1000.5]) {
    await assert.rejects(
      () =>
        sdk.registerDataConnection({
          name: 'bad-timeout-conn',
          kind: 'http_json',
          datasource: 'SocialLeadRawSource',
          config: { url: `${baseUrl}/v1/xhs/leads`, timeoutMs: badTimeout },
        }),
      { status: 400 },
      `timeoutMs=${badTimeout} must be rejected with HTTP 400`,
    );
  }

  // 3. Lease renewal keeps schedule fenced and alive during slow http_json capture exceeding leaseDurationMs
  const pipe = await sdk.registerPipeline<{ id: string }>({
    name: 'slow-xhs-pipe',
    version: '1.0.0',
    targetDatasource: 'SocialLeadRawSource',
    definition: {
      primaryInput: 'xhs',
      inputs: [{ alias: 'xhs', connectionName: 'mdn-xhs-social-leads-http' }],
      steps: [],
      expectations: [],
    },
  });
  const scheduler = new PipelineSyncScheduler(f.rlsDb, { ...connOpts, functions: f.capabilities.functions });
  await scheduler.configure(f.accessA, f.model, {
    pipelineId: pipe.id,
    intervalSeconds: 300,
    mode: 'full',
    enabled: true,
    startImmediately: true,
  });

  delayMs = 1500;
  const tick1Promise = scheduler.tickOne(f.metadata, new Date(), { leaseDurationMs: 1000, renewIntervalMs: 250 });
  // Wait long enough that without renewal the 1000ms lease would have expired, then attempt a concurrent claim!
  await new Promise(r => setTimeout(r, 1150));
  const concurrentTick = await scheduler.tickOne(f.metadata, new Date(), { leaseDurationMs: 1000, renewIntervalMs: 250 });
  assert.equal(concurrentTick, null, 'Renewed lease must prevent duplicate concurrent run');

  const tick1 = await tick1Promise;
  assert.ok(tick1?.ok, `Slow capture must complete cleanly with lease renewal; got ${JSON.stringify(tick1)}`);
  assert.equal(concurrentSeen, 1, 'Upstream must never see concurrent duplicate scrape');
  assert.equal(requests, 1);
});

test('Pipeline build leases online expansion preserves legacy rows and is idempotent', async t => {
  const f = await createRlsFixture();
  t.after(f.close);
  const db = f.adminDb;
  const s = db.schema;
  const step = 'pipeline-build-execution-lease-v1';
  await db.query(`ALTER TABLE ${s}.pipeline_builds DROP COLUMN IF EXISTS execution_lease_until`);
  await db.query(`DELETE FROM ${s}.schema_migrations WHERE id=$1`, [step]);
  const pipelineId = randomUUID(), buildId = randomUUID();
  await db.query(`INSERT INTO ${s}.pipeline_definitions
      (id, owner, ontology, name, version, definition_digest, definition, target_datasource, created_by)
      VALUES ($1,$2,$3,'legacy','1.0.0','legacy','{}','SocialLeadRawSource',$2)`, [pipelineId, f.ownerA, xhsLeadOntology.id]);
  await db.query(`INSERT INTO ${s}.pipeline_builds
      (id,owner,ontology,release,pipeline_id,input_snapshot_ids,mode,state,expectation_report,output_classification,started_by)
      VALUES ($1,$2,$3,$4,$5,'{}','full','running','[]','{}',$2)`, [buildId, f.ownerA, xhsLeadOntology.id, f.model.release, pipelineId]);
  const first = await upgradePublicationStorage(db, { mode: 'online' });
  assert.ok(first.applied.includes(step));
  const second = await upgradePublicationStorage(db, { mode: 'online' });
  assert.ok(second.skipped.includes(step));
  assert.deepEqual(second.applied, []);
  const column = await db.query(`SELECT is_nullable, column_default, data_type FROM information_schema.columns
    WHERE table_schema=$1 AND table_name='pipeline_builds' AND column_name='execution_lease_until'`, [f.schema]);
  assert.deepEqual(column.rows, [{ is_nullable: 'YES', column_default: null, data_type: 'timestamp with time zone' }]);
  const existing = await db.query(`SELECT state, finished_at, execution_lease_until FROM ${s}.pipeline_builds WHERE id=$1`, [buildId]);
  assert.deepEqual(existing.rows, [{ state: 'running', finished_at: null, execution_lease_until: null }]);
  await upgradePublicationStorage(db, { mode: 'maintenance' });
  const afterMaintenance = await db.query(`SELECT state, finished_at, execution_lease_until FROM ${s}.pipeline_builds WHERE id=$1`, [buildId]);
  assert.deepEqual(afterMaintenance.rows, existing.rows);
});

test('Gap C1: wall-clock dailyAt+timezone math (DST, restart stability), validation, and online migration parity', async t => {
  // 1. Asia/Shanghai 09:20 math & restart stability (zero drift)
  assert.equal(
    computeNextWallClockRunAt(new Date('2026-12-17T01:19:59.000Z'), '09:20', 'Asia/Shanghai').toISOString(),
    '2026-12-17T01:20:00.000Z',
  );
  assert.equal(
    computeNextWallClockRunAt(new Date('2026-12-17T01:20:00.000Z'), '09:20', 'Asia/Shanghai').toISOString(),
    '2026-12-18T01:20:00.000Z',
  );
  assert.equal(
    computeNextWallClockRunAt(new Date('2026-12-17T01:27:43.000Z'), '09:20', 'Asia/Shanghai').toISOString(),
    '2026-12-18T01:20:00.000Z',
  );
  // Midnight rollover in Asia/Shanghai (2026-12-17T16:30Z = 2026-12-18 00:30 CST)
  assert.equal(
    computeNextWallClockRunAt(new Date('2026-12-17T16:30:00.000Z'), '09:20', 'Asia/Shanghai').toISOString(),
    '2026-12-18T01:20:00.000Z',
  );
  // Default UTC
  assert.equal(
    computeNextWallClockRunAt(new Date('2026-12-31T23:59:00.000Z'), '00:15').toISOString(),
    '2027-01-01T00:15:00.000Z',
  );
  // Leap year Feb 28 -> Feb 29 -> Mar 1
  assert.equal(
    computeNextWallClockRunAt(new Date('2028-02-28T10:00:00.000Z'), '09:00', 'UTC').toISOString(),
    '2028-02-29T09:00:00.000Z',
  );
  assert.equal(
    computeNextWallClockRunAt(new Date('2028-02-29T09:00:00.000Z'), '09:00', 'UTC').toISOString(),
    '2028-03-01T09:00:00.000Z',
  );

  // 2. DST spring-forward nonexistent wall time (America/New_York 2026-03-08 02:30 -> jumps 01:59:59 EST to 03:00:00 EDT = 07:00Z)
  assert.equal(
    computeNextWallClockRunAt(new Date('2026-03-08T06:30:00.000Z'), '02:30', 'America/New_York').toISOString(),
    '2026-03-08T07:00:00.000Z',
  );
  assert.equal(
    computeNextWallClockRunAt(new Date('2026-03-08T07:00:00.000Z'), '02:30', 'America/New_York').toISOString(),
    '2026-03-09T06:30:00.000Z',
  );

  // 3. DST fall-back repeated wall time (America/New_York 2026-11-01 01:30 occurs at 05:30Z EDT and 06:30Z EST)
  assert.equal(
    computeNextWallClockRunAt(new Date('2026-11-01T05:00:00.000Z'), '01:30', 'America/New_York').toISOString(),
    '2026-11-01T05:30:00.000Z',
  );
  // After executing at 05:30Z (and even 15 min later before second 01:30 at 06:30Z), MUST advance to 2026-11-02 (no double-fire!)
  assert.equal(
    computeNextWallClockRunAt(new Date('2026-11-01T05:30:00.000Z'), '01:30', 'America/New_York').toISOString(),
    '2026-11-02T06:30:00.000Z',
  );
  assert.equal(
    computeNextWallClockRunAt(new Date('2026-11-01T05:45:00.000Z'), '01:30', 'America/New_York').toISOString(),
    '2026-11-02T06:30:00.000Z',
  );

  // 4. HTTP validation, persistence, restart stability, and online upgrade parity
  const f = await createRlsFixture();
  t.after(f.close);

  const server = createServer((_req, res) => {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(
      JSON.stringify({
        complete: true,
        totalRows: 1,
        items: [
          {
            leadKey: 'xhs:wc-1',
            noteId: 'wc-1',
            sourceUrl: 'https://www.xiaohongshu.com/explore/wc-1',
            sourceChannel: 'xiaohongshu',
            followUpChannel: 'email',
            capturedAt: '2026-12-17T01:20:00Z',
          },
        ],
      }),
    );
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(r => server.close(() => r())));
  const upstreamUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}/v1/xhs/leads`;

  const connOpts = {
    allowedInputRoots: [f.inputDir],
    snapshotStorageRoot: f.snapshotDir,
    allowLocalHttp: true,
  };
  const devToken = 'foundry-w2-gap-c1-token-'.repeat(2);
  const config = readConfig({
    DATABASE_URL: f.roleUrl,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: devToken,
  });
  const host = createHostApp(
    config,
    f.rlsDb,
    f.capabilities,
    xhsLeadOntology.id,
    async token => {
      if (token === devToken) return f.principalA;
      throw new Error('Unauthorized');
    },
    undefined,
    { dataConnections: connOpts, licenseGate: false },
  );
  const gw = host.app.listen(0, '127.0.0.1');
  await once(gw, 'listening');
  t.after(() => new Promise<void>(r => gw.close(() => r())));
  const gwUrl = `http://127.0.0.1:${(gw.address() as AddressInfo).port}`;
  const sdk = new OntologyClient({ baseUrl: gwUrl, token: devToken, ontology: xhsLeadOntology.id });

  await sdk.registerDataConnection({
    name: 'wc-conn',
    kind: 'http_json',
    datasource: 'SocialLeadRawSource',
    config: { url: upstreamUrl, itemsPath: 'items' },
  });
  const pipe = await sdk.registerPipeline<{ id: string }>({
    name: 'wc-pipe',
    version: '1.0.0',
    targetDatasource: 'SocialLeadRawSource',
    definition: {
      primaryInput: 'xhs',
      inputs: [{ alias: 'xhs', connectionName: 'wc-conn' }],
      steps: [],
      expectations: [],
    },
  });

  // Mutual exclusivity & invalid format rejections -> HTTP 400
  const invalidSchedules: Record<string, unknown>[] = [
    { pipelineId: pipe.id }, // neither
    { pipelineId: pipe.id, intervalSeconds: 60, dailyAt: '09:20' }, // both
    { pipelineId: pipe.id, intervalSeconds: 60, timezone: 'Asia/Shanghai' }, // timezone without dailyAt
    { pipelineId: pipe.id, dailyAt: '24:00', timezone: 'UTC' },
    { pipelineId: pipe.id, dailyAt: '9:20', timezone: 'Asia/Shanghai' },
    { pipelineId: pipe.id, dailyAt: '09:60', timezone: 'Asia/Shanghai' },
    { pipelineId: pipe.id, dailyAt: '09:20', timezone: 'Mars/Olympus' },
    { pipelineId: pipe.id, dailyAt: '09:20', timezone: ' Asia/Shanghai ' },
    { pipelineId: pipe.id, dailyAt: '09:20', pauseOnFatalHttpStatuses: [200] },
    { pipelineId: pipe.id, dailyAt: '09:20', pauseOnFatalHttpStatuses: [600] },
  ];
  for (const bad of invalidSchedules) {
    await assert.rejects(
      () => sdk.service('configure_pipeline_sync_schedule', bad),
      { status: 400 },
      `Invalid schedule must return HTTP 400: ${JSON.stringify(bad)}`,
    );
  }

  // Forge PR #59 exact schedule config via SDK
  const configured = await sdk.configurePipelineSyncSchedule<{
    id: string;
    intervalSeconds: number | null;
    dailyAt: string | null;
    timezone: string | null;
    pauseOnFatalHttpStatuses: number[];
    pauseOnFailClosedHeader: boolean;
    skipUnchanged: boolean;
    nextRunAt: string;
  }>({
    pipelineId: pipe.id,
    dailyAt: '09:20',
    timezone: 'Asia/Shanghai',
    mode: 'incremental',
    enabled: true,
    skipUnchanged: true,
    pauseOnFatalHttpStatuses: [423, 451],
    pauseOnFailClosedHeader: true,
  });
  assert.equal(configured.intervalSeconds, null);
  assert.equal(configured.dailyAt, '09:20');
  assert.equal(configured.timezone, 'Asia/Shanghai');
  assert.deepEqual(configured.pauseOnFatalHttpStatuses, [423, 451]);
  assert.equal(configured.pauseOnFailClosedHeader, true);
  assert.equal(configured.skipUnchanged, true);

  // Simulate late wake-up after restart (09:25 CST = 01:25Z) -> nextRunAt snaps strictly to next day's 09:20 CST (01:20Z)!
  await f.adminDb.query(
    `UPDATE ${f.adminDb.schema}.pipeline_sync_schedules SET next_run_at = $2 WHERE id = $1`,
    [configured.id, new Date('2026-12-17T01:20:00.000Z')],
  );
  const scheduler = new PipelineSyncScheduler(f.rlsDb, { ...connOpts, functions: f.capabilities.functions });
  const tick = await scheduler.tickOne(f.metadata, new Date('2026-12-17T01:25:00.000Z'));
  assert.ok(tick?.ok);

  const afterList = await sdk.listPipelineSyncSchedules<{ id: string; nextRunAt: string; dailyAt: string; timezone: string }>();
  assert.equal(afterList.items[0]!.nextRunAt, '2026-12-18T01:20:00.000Z', 'Wall-clock schedule must never drift after late start');

  // Verify MCP tool surface (admin profile per PR #148) registers & accepts dailyAt + timezone cleanly
  const mcpRes = await fetch(`${gwUrl}/mcp/admin`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${devToken}`,
      'content-type': 'application/json',
      accept: 'application/json, text/event-stream',
    },
    body: JSON.stringify({
      jsonrpc: '2.0',
      id: randomUUID(),
      method: 'tools/call',
      params: {
        name: 'ontology_configure_pipeline_sync_schedule',
        arguments: {
          pipelineId: pipe.id,
          dailyAt: '09:20',
          timezone: 'Asia/Shanghai',
          pauseOnFatalHttpStatuses: [423, 451],
          pauseOnFailClosedHeader: true,
        },
      },
    }),
  });
  assert.equal(mcpRes.status, 200);
  const mcpBody = (await mcpRes.json()) as {
    error?: { code?: number; message?: string };
    result?: {
      isError?: boolean;
      structuredContent?: {
        pipelineId?: string;
        intervalSeconds?: number | null;
        dailyAt?: string | null;
        timezone?: string | null;
        pauseOnFatalHttpStatuses?: number[];
        pauseOnFailClosedHeader?: boolean;
      };
      content?: { type: string; text?: string }[];
    };
  };
  assert.equal(mcpBody.error, undefined, `MCP JSON-RPC must not return error: ${JSON.stringify(mcpBody.error)}`);
  assert.ok(mcpBody.result, `MCP JSON-RPC must return result: ${JSON.stringify(mcpBody)}`);
  assert.notEqual(mcpBody.result.isError, true, `MCP tool call must succeed: ${JSON.stringify(mcpBody.result)}`);
  const mcpSchedule =
    mcpBody.result.structuredContent
    ?? (mcpBody.result.content?.[0]?.text ? JSON.parse(mcpBody.result.content[0].text) : undefined);
  assert.equal(mcpSchedule?.pipelineId, pipe.id);
  assert.equal(mcpSchedule?.intervalSeconds, null);
  assert.equal(mcpSchedule?.dailyAt, '09:20');
  assert.equal(mcpSchedule?.timezone, 'Asia/Shanghai');
  assert.deepEqual(mcpSchedule?.pauseOnFatalHttpStatuses, [423, 451]);
  assert.equal(mcpSchedule?.pauseOnFailClosedHeader, true);

  // Online upgrade step `0.20.2-pipeline-sync-wallclock-failclosed` parity from pre-step DB state!
  await f.adminDb.query(`DELETE FROM ${f.adminDb.schema}.pipeline_sync_schedules`);
  await f.adminDb.query(`
    ALTER TABLE ${f.adminDb.schema}.pipeline_sync_schedules DROP CONSTRAINT IF EXISTS pipeline_sync_schedules_timing_check;
    ALTER TABLE ${f.adminDb.schema}.pipeline_sync_schedules DROP COLUMN IF EXISTS daily_at;
    ALTER TABLE ${f.adminDb.schema}.pipeline_sync_schedules DROP COLUMN IF EXISTS timezone;
    ALTER TABLE ${f.adminDb.schema}.pipeline_sync_schedules DROP COLUMN IF EXISTS pause_on_fatal_http_statuses;
    ALTER TABLE ${f.adminDb.schema}.pipeline_sync_schedules DROP COLUMN IF EXISTS pause_on_fail_closed_header;
    ALTER TABLE ${f.adminDb.schema}.pipeline_sync_schedules ALTER COLUMN interval_seconds SET NOT NULL;
    DELETE FROM ${f.adminDb.schema}.schema_migrations WHERE id = '0.20.2-pipeline-sync-wallclock-failclosed';
  `);
  // Insert a legacy interval row before upgrading
  await f.adminDb.query(
    `INSERT INTO ${f.adminDb.schema}.pipeline_sync_schedules
       (id, owner, ontology, pipeline_id, interval_seconds, mode, enabled, next_run_at, created_by)
     VALUES ($1,$2,$3,$4,120,'incremental',true,now() + interval '2 minutes',$5)`,
    [randomUUID(), f.ownerA, xhsLeadOntology.id, pipe.id, f.ownerA],
  );
  const up1 = await upgradePublicationStorage(f.adminDb, { mode: 'online' });
  assert.ok(up1.applied.includes('0.20.2-pipeline-sync-wallclock-failclosed'));
  const up2 = await upgradePublicationStorage(f.adminDb, { mode: 'online' });
  assert.ok(up2.skipped.includes('0.20.2-pipeline-sync-wallclock-failclosed'));
  // Legacy row survives & can be updated to wall-clock seamlessly!
  const migrated = await sdk.configurePipelineSyncSchedule<{ dailyAt: string; intervalSeconds: number | null }>({
    pipelineId: pipe.id,
    dailyAt: '09:20',
    timezone: 'Asia/Shanghai',
  });
  assert.equal(migrated.dailyAt, '09:20');
  assert.equal(migrated.intervalSeconds, null);
});

test('Gap C2 & Gap D: FAIL_CLOSED zero-retry auto-pause, 2xx failClosed safety, transient retry, and DataHealth SCHEDULE_PAUSED under FORCE RLS', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  type Mode =
    | 'ok_batch1'
    | 'ok_batch2'
    | 'fail_423_forge'
    | 'fail_451_status_only'
    | 'fail_200_body'
    | 'fail_200_html_header'
    | 'fail_423_stalled_body'
    | 'transient_503'
    | 'transient_503_with_header';
  let mode: Mode = 'ok_batch1';
  let requestCount = 0;

  const openStalledResponses = new Set<import('node:http').ServerResponse>();
  const server = createServer((_req, res) => {
    requestCount++;
    if (mode === 'ok_batch1') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(
        JSON.stringify({
          complete: true,
          totalRows: 1,
          items: [
            {
              leadKey: 'xhs:fc-1',
              noteId: 'fc-1',
              sourceUrl: 'https://www.xiaohongshu.com/explore/fc-1',
              sourceChannel: 'xiaohongshu',
              followUpChannel: 'email',
              capturedAt: '2026-12-16T01:20:00Z',
            },
          ],
        }),
      );
      return;
    }
    if (mode === 'ok_batch2') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(
        JSON.stringify({
          complete: true,
          totalRows: 1,
          items: [
            {
              leadKey: 'xhs:fc-2',
              noteId: 'fc-2',
              sourceUrl: 'https://www.xiaohongshu.com/explore/fc-2',
              sourceChannel: 'xiaohongshu',
              followUpChannel: 'xhs_manual_dm',
              capturedAt: '2026-12-18T01:20:00Z',
            },
          ],
        }),
      );
      return;
    }
    if (mode === 'fail_423_forge') {
      res.writeHead(423, {
        'content-type': 'application/json; charset=utf-8',
        'x-foundry-fail-closed': 'true',
      });
      res.end(
        JSON.stringify({
          failClosed: true,
          code: 'captcha_required',
          message: '需要安全验证',
          rotationBucket: 'odd',
        }),
      );
      return;
    }
    if (mode === 'fail_451_status_only') {
      res.writeHead(451, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ message: 'blocked by upstream policy' }));
      return;
    }
    if (mode === 'fail_200_body') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(
        JSON.stringify({
          failClosed: true,
          code: 'rate_limited_risk',
          message: '访问频次异常\n暂停采集',
          items: [
            {
              leadKey: 'xhs:must-never-ingest',
              noteId: 'poison',
              sourceUrl: 'https://www.xiaohongshu.com/explore/poison',
              sourceChannel: 'xiaohongshu',
              followUpChannel: 'email',
              capturedAt: '2026-12-17T09:99:99Z',
            },
          ],
        }),
      );
      return;
    }
    if (mode === 'fail_200_html_header') {
      res.writeHead(200, {
        'content-type': 'text/html; charset=utf-8',
        'x-foundry-fail-closed': 'true',
      });
      res.end('<html><body>Captcha Challenge</body></html>');
      return;
    }
    if (mode === 'fail_423_stalled_body') {
      res.writeHead(423, {
        'content-type': 'application/json',
        'x-foundry-fail-closed': 'true',
      });
      res.flushHeaders();
      openStalledResponses.add(res);
      res.on('close', () => openStalledResponses.delete(res));
      // Intentionally stall without calling res.end() to trigger client timeout!
      return;
    }
    if (mode === 'transient_503') {
      res.writeHead(503, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: 'temporarily_unavailable' }));
      return;
    }
    res.writeHead(503, {
      'content-type': 'application/json',
      'x-foundry-fail-closed': 'true',
    });
    res.end(JSON.stringify({ error: 'header_only_signal' }));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => {
    for (const r of openStalledResponses) r.destroy();
    return new Promise<void>(r => server.close(() => r()));
  });
  const upstreamUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}/v1/xhs/leads`;

  const connOpts = {
    allowedInputRoots: [f.inputDir],
    snapshotStorageRoot: f.snapshotDir,
    allowLocalHttp: true,
  };
  const conns = new DataConnections(f.rlsDb, connOpts);
  const snaps = new InputSnapshots(f.rlsDb, connOpts);
  const pipes = new Pipelines(f.rlsDb, { ...connOpts, functions: f.capabilities.functions });
  const scheduler = new PipelineSyncScheduler(f.rlsDb, { ...connOpts, functions: f.capabilities.functions });
  const health = new DataHealthEngine(f.rlsDb);

  await conns.register(f.accessA, f.model, {
    name: 'xhs-fc-conn',
    kind: 'http_json',
    datasource: 'SocialLeadRawSource',
    syncMode: 'incremental',
    watermarkColumn: 'capturedAt',
    config: { url: upstreamUrl, itemsPath: 'items', timeoutMs: 480_000 },
  });
  const pipe = await pipes.register(f.accessA, f.model, {
    name: 'xhs-fc-pipe',
    version: '1.0.0',
    targetDatasource: 'SocialLeadRawSource',
    definition: {
      primaryInput: 'xhs',
      inputs: [{ alias: 'xhs', connectionName: 'xhs-fc-conn' }],
      steps: [],
      expectations: [],
    },
  });

  // Gap D validation: alertOnSchedulePaused: true MUST be rejected on non-pipeline targets!
  await assert.rejects(
    () =>
      health.registerCheck(f.accessA, f.model, {
        name: 'bad-conn-paused-check',
        kind: 'freshness',
        target: { kind: 'data_connection', connectionName: 'xhs-fc-conn' },
        config: { maxStalenessSeconds: 3600, alertOnSchedulePaused: true },
      }),
    /alertOnSchedulePaused is only supported for pipeline freshness targets/,
  );
  await assert.rejects(
    () =>
      health.registerCheck(f.accessA, f.model, {
        name: 'bad-obj-paused-check',
        kind: 'freshness',
        target: { kind: 'object_type', objectType: 'SocialLead' },
        config: { maxStalenessSeconds: 3600, alertOnSchedulePaused: true },
      }),
    /alertOnSchedulePaused is only supported for pipeline freshness targets/,
  );

  // Register Forge PR #59 exact freshness check + backward-compat control check (without alertOnSchedulePaused)
  const pausedCheck = await health.registerCheck(f.accessA, f.model, {
    name: 'mdn-xhs-freshness',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: pipe.id },
    config: {
      maxStalenessSeconds: 129600,
      warningStalenessSeconds: 100800,
      maxConsecutiveFailures: 1,
      alertOnSchedulePaused: true,
    },
    cooldownSeconds: 3600,
    enabled: true,
  });
  const controlCheck = await health.registerCheck(f.accessA, f.model, {
    name: 'mdn-xhs-freshness-control',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: pipe.id },
    config: {
      maxStalenessSeconds: 129600,
      maxConsecutiveFailures: 1,
    },
    cooldownSeconds: 3600,
    enabled: true,
  });

  // Configure Forge PR #59 exact schedule
  const sched = await scheduler.configure(f.accessA, f.model, {
    pipelineId: pipe.id,
    dailyAt: '09:20',
    timezone: 'Asia/Shanghai',
    mode: 'incremental',
    enabled: true,
    startImmediately: true,
    skipUnchanged: true,
    pauseOnFatalHttpStatuses: [423, 451],
    pauseOnFailClosedHeader: true,
  });

  // Baseline healthy tick establishes checkpoint = '2026-12-16T01:20:00Z'
  const t0 = new Date('2026-12-16T01:20:00.000Z');
  await f.adminDb.query(`UPDATE ${f.adminDb.schema}.pipeline_sync_schedules SET next_run_at=$2 WHERE id=$1`, [sched.id, t0]);
  const baseTick = await scheduler.tickOne(f.metadata, t0);
  assert.ok(baseTick?.ok);
  const [afterBase] = await scheduler.list(f.accessA, f.model);
  assert.deepEqual(afterBase!.checkpoints, { 'xhs-fc-conn': '2026-12-16T01:20:00Z' });
  assert.equal(afterBase!.nextRunAt, '2026-12-17T01:20:00.000Z');

  // --- Scenario (i): HTTP 423 + X-Foundry-Fail-Closed: true + Forge PR #59 JSON body ---
  mode = 'fail_423_forge';
  const t1 = new Date('2026-12-17T01:20:00.000Z');
  const reqBefore423 = requestCount;
  const tick423 = await scheduler.tickOne(f.metadata, t1);
  assert.equal(tick423?.ok, false);
  assert.equal(tick423?.paused, true);
  assert.equal(tick423?.failClosed, true);
  assert.equal(tick423?.error, 'FAIL_CLOSED(423:captcha_required): 需要安全验证');
  assert.equal(requestCount, reqBefore423 + 1);

  const [after423] = await scheduler.list(f.accessA, f.model);
  assert.equal(after423!.enabled, false, 'Schedule must atomically pause on fail-closed 423');
  assert.equal(after423!.lastError, 'FAIL_CLOSED(423:captcha_required): 需要安全验证');
  assert.equal(after423!.consecutiveFailures, 1);
  assert.deepEqual(after423!.checkpoints, { 'xhs-fc-conn': '2026-12-16T01:20:00Z' }, 'Checkpoints must remain 100% unchanged');

  // Verify ZERO retries across multiple subsequent scheduler ticks (even hours later!)
  assert.equal(await scheduler.tickOne(f.metadata, new Date(t1.getTime() + 60_000)), null);
  assert.equal(await scheduler.tickOne(f.metadata, new Date(t1.getTime() + 7_200_000)), null);
  assert.equal(await scheduler.tickOne(f.metadata, new Date(t1.getTime() + 86_400_000)), null);
  assert.equal(requestCount, reqBefore423 + 1, 'Zero automatic retries must be sent after fail-closed auto-pause');

  // Gap D: Immediate SCHEDULE_PAUSED critical alert MUST already exist!
  const alerts423 = await health.listAlerts(f.accessA, f.model, { checkId: pausedCheck.id });
  assert.equal(alerts423.length, 1, 'Auto-pause must immediately trigger DataHealth SCHEDULE_PAUSED alert');
  assert.equal(alerts423[0]!.status, 'critical');
  assert.equal(alerts423[0]!.reasonCode, 'SCHEDULE_PAUSED');
  assert.equal(alerts423[0]!.details.failClosed, true);
  assert.equal(alerts423[0]!.details.scheduleLastError, 'FAIL_CLOSED(423:captcha_required): 需要安全验证');
  assert.equal(alerts423[0]!.recoveredAt, null);

  // Cooldown dedup: re-evaluating within 3600s suppresses duplicate alert
  const evalSuppressed = await health.evaluateCheck(
    f.accessA,
    f.model,
    { checkId: pausedCheck.id },
    { now: new Date(t1.getTime() + 60_000) },
  );
  assert.equal(evalSuppressed.status, 'critical');
  assert.equal(evalSuppressed.statusCode, 2);
  assert.equal(evalSuppressed.reasonCode, 'SCHEDULE_PAUSED');
  assert.equal(evalSuppressed.alert.action, 'suppressed');
  assert.equal(evalSuppressed.alert.suppressedCount, 1);
  assert.equal((await health.listAlerts(f.accessA, f.model, { checkId: pausedCheck.id })).length, 1);

  // Control check (alertOnSchedulePaused omitted/false) stays healthy (within 36h staleness)
  const evalControl = await health.evaluateCheck(f.accessA, f.model, { checkId: controlCheck.id }, { now: t1 });
  assert.equal(evalControl.status, 'healthy');
  assert.equal(evalControl.reasonCode, 'OK');

  // Tenant B isolation under FORCE RLS + NOSUPERUSER NOBYPASSRLS
  assert.equal((await health.listAlerts(f.accessB, f.model)).length, 0);
  const tenantBCrossCheck = await health.registerCheck(f.accessB, f.model, {
    name: 'tenant-b-probe-a',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: pipe.id },
    config: { maxStalenessSeconds: 3600, alertOnSchedulePaused: true },
  });
  const tenantBEval = await health.evaluateCheck(f.accessB, f.model, { checkId: tenantBCrossCheck.id }, { now: t1 });
  assert.equal(tenantBEval.status, 'error');
  assert.equal(tenantBEval.reasonCode, 'CHECK_EVALUATION_ERROR');
  assert.equal(JSON.stringify(tenantBEval).includes('captcha_required'), false, 'Tenant B must never see Tenant A fail-closed details');

  // Operator re-enables schedule -> clears SCHEDULE_PAUSED and recovers cleanly!
  const reenabled = await scheduler.setEnabled(f.accessA, f.model, { pipelineId: pipe.id, enabled: true });
  assert.equal(reenabled.enabled, true);
  assert.ok(Date.parse(reenabled.nextRunAt) > Date.now(), 'Re-enabling must compute a fresh future nextRunAt');
  const evalRecovered = await health.evaluateCheck(
    f.accessA,
    f.model,
    { checkId: pausedCheck.id },
    { now: new Date(t1.getTime() + 120_000) },
  );
  assert.equal(evalRecovered.status, 'healthy');
  assert.equal(evalRecovered.statusCode, 0);
  assert.equal(evalRecovered.reasonCode, 'OK');
  assert.equal(evalRecovered.recovered, true);
  const alertsAfterRecover = await health.listAlerts(f.accessA, f.model, { checkId: pausedCheck.id });
  assert.ok(alertsAfterRecover[0]!.recoveredAt, 'Alert recoveredAt must be stamped upon schedule recovery');

  // --- Scenario (ii): HTTP 451 via pauseOnFatalHttpStatuses (no fail-closed header or failClosed body) ---
  mode = 'fail_451_status_only';
  const t2 = new Date('2026-12-17T02:00:00.000Z');
  await f.adminDb.query(`UPDATE ${f.adminDb.schema}.pipeline_sync_schedules SET next_run_at=$2 WHERE id=$1`, [sched.id, t2]);
  const tick451 = await scheduler.tickOne(f.metadata, t2);
  assert.equal(tick451?.paused, true);
  assert.equal(tick451?.error, 'FAIL_CLOSED(451): blocked by upstream policy');
  const [after451] = await scheduler.list(f.accessA, f.model);
  assert.equal(after451!.enabled, false);
  assert.deepEqual(after451!.checkpoints, { 'xhs-fc-conn': '2026-12-16T01:20:00Z' });
  const alertsAfter451 = await health.listAlerts(f.accessA, f.model, { checkId: pausedCheck.id });
  assert.equal(alertsAfter451.length, 2, 'New pause after recovery must emit a fresh SCHEDULE_PAUSED alert');
  assert.equal(alertsAfter451[0]!.reasonCode, 'SCHEDULE_PAUSED');

  // Re-enable for scenario (iii)
  await scheduler.setEnabled(f.accessA, f.model, { pipelineId: pipe.id, enabled: true });
  await health.evaluateCheck(f.accessA, f.model, { checkId: pausedCheck.id }, { now: new Date(t2.getTime() + 60_000) });

  // --- Scenario (iii): HTTP 200 + { failClosed: true, code, message, items } -> ZERO snapshot, ZERO build, ZERO checkpoint advance, auto-pause! ---
  mode = 'fail_200_body';
  const snapsBefore200 = (await snaps.list(f.accessA, f.model, 'xhs-fc-conn')).length;
  const buildsBefore200 = (await pipes.listBuilds(f.accessA, f.model, { pipelineId: pipe.id })).length;
  const t3 = new Date('2026-12-17T03:00:00.000Z');
  await f.adminDb.query(`UPDATE ${f.adminDb.schema}.pipeline_sync_schedules SET next_run_at=$2 WHERE id=$1`, [sched.id, t3]);
  const tick200Fc = await scheduler.tickOne(f.metadata, t3);
  assert.equal(tick200Fc?.ok, false);
  assert.equal(tick200Fc?.paused, true);
  assert.equal(tick200Fc?.failClosed, true);
  assert.equal(tick200Fc?.error, 'FAIL_CLOSED(200:rate_limited_risk): 访问频次异常 暂停采集');

  assert.equal((await snaps.list(f.accessA, f.model, 'xhs-fc-conn')).length, snapsBefore200, '2xx failClosed must NOT commit any input snapshot');
  assert.equal((await pipes.listBuilds(f.accessA, f.model, { pipelineId: pipe.id })).length, buildsBefore200, '2xx failClosed must NOT create any pipeline build');
  const [after200Fc] = await scheduler.list(f.accessA, f.model);
  assert.equal(after200Fc!.enabled, false);
  assert.deepEqual(after200Fc!.checkpoints, { 'xhs-fc-conn': '2026-12-16T01:20:00Z' });
  const reqAfter200Fc = requestCount;
  assert.equal(await scheduler.tickOne(f.metadata, new Date(t3.getTime() + 600_000)), null);
  assert.equal(requestCount, reqAfter200Fc, 'Zero retries after 2xx failClosed auto-pause');

  // --- Scenario (iv): Transient HTTP 503 does NOT auto-pause, uses backoff retry, then recovers cleanly to wall-clock ---
  await scheduler.setEnabled(f.accessA, f.model, { pipelineId: pipe.id, enabled: true });
  mode = 'transient_503';
  const t4 = new Date('2026-12-17T04:00:00.000Z');
  await f.adminDb.query(`UPDATE ${f.adminDb.schema}.pipeline_sync_schedules SET next_run_at=$2 WHERE id=$1`, [sched.id, t4]);
  const tick503 = await scheduler.tickOne(f.metadata, t4);
  assert.equal(tick503?.ok, false);
  assert.equal(tick503?.paused, undefined);
  const [after503] = await scheduler.list(f.accessA, f.model);
  assert.equal(after503!.enabled, true, 'Transient 503 must NOT auto-pause schedule');
  assert.ok(Date.parse(after503!.nextRunAt) > t4.getTime(), 'Transient 503 must schedule backoff retry');
  assert.deepEqual(after503!.checkpoints, { 'xhs-fc-conn': '2026-12-16T01:20:00Z' });

  // Upstream recovers -> retry succeeds and snaps nextRunAt right back to wall-clock 09:20 Asia/Shanghai!
  mode = 'ok_batch2';
  const retryAt = new Date(Date.parse(after503!.nextRunAt));
  const tickRecover = await scheduler.tickOne(f.metadata, retryAt);
  assert.ok(tickRecover?.ok);
  const [afterRecover] = await scheduler.list(f.accessA, f.model);
  assert.equal(afterRecover!.enabled, true);
  assert.equal(afterRecover!.lastError, null);
  assert.equal(afterRecover!.consecutiveFailures, 0);
  assert.deepEqual(afterRecover!.checkpoints, { 'xhs-fc-conn': '2026-12-18T01:20:00Z' });
  assert.equal(afterRecover!.nextRunAt, '2026-12-18T01:20:00.000Z');

  // --- Scenario (v): pauseOnFailClosedHeader: false ignores X-Foundry-Fail-Closed header on non-fatal status ---
  await scheduler.configure(f.accessA, f.model, {
    pipelineId: pipe.id,
    dailyAt: '09:20',
    timezone: 'Asia/Shanghai',
    mode: 'incremental',
    enabled: true,
    pauseOnFatalHttpStatuses: [423],
    pauseOnFailClosedHeader: false,
  });
  mode = 'transient_503_with_header';
  const t5 = new Date('2026-12-18T01:20:00.000Z');
  await f.adminDb.query(`UPDATE ${f.adminDb.schema}.pipeline_sync_schedules SET next_run_at=$2 WHERE id=$1`, [sched.id, t5]);
  const tickIgnoredHeader = await scheduler.tickOne(f.metadata, t5);
  assert.equal(tickIgnoredHeader?.ok, false);
  assert.equal(tickIgnoredHeader?.paused, undefined);
  const [afterIgnored] = await scheduler.list(f.accessA, f.model);
  assert.equal(afterIgnored!.enabled, true, 'pauseOnFailClosedHeader=false must not auto-pause on header-only 503');

  // --- Scenario (vi): HTTP 200 + X-Foundry-Fail-Closed: true + HTML/non-JSON body with itemsPath MUST pause (no SyntaxError retry!) ---
  await scheduler.configure(f.accessA, f.model, {
    pipelineId: pipe.id,
    dailyAt: '09:20',
    timezone: 'Asia/Shanghai',
    mode: 'incremental',
    enabled: true,
    pauseOnFatalHttpStatuses: [423, 451],
    pauseOnFailClosedHeader: true,
  });
  mode = 'fail_200_html_header';
  const t6 = new Date('2026-12-19T01:20:00.000Z');
  await f.adminDb.query(`UPDATE ${f.adminDb.schema}.pipeline_sync_schedules SET next_run_at=$2 WHERE id=$1`, [sched.id, t6]);
  const tick200Html = await scheduler.tickOne(f.metadata, t6);
  assert.equal(tick200Html?.paused, true, '2xx with X-Foundry-Fail-Closed: true and non-JSON HTML body must auto-pause');
  assert.equal(tick200Html?.failClosed, true);
  assert.match(tick200Html?.error ?? '', /^FAIL_CLOSED\(200\):/);

  // --- Scenario (vii): HTTP 423 whose error body stalls until client timeout MUST preserve status/header and auto-pause! ---
  await conns.register(f.accessA, f.model, {
    name: 'xhs-fc-conn',
    kind: 'http_json',
    datasource: 'SocialLeadRawSource',
    syncMode: 'incremental',
    watermarkColumn: 'capturedAt',
    config: { url: upstreamUrl, itemsPath: 'items', timeoutMs: 500 },
  });
  await scheduler.setEnabled(f.accessA, f.model, { pipelineId: pipe.id, enabled: true });
  mode = 'fail_423_stalled_body';
  const t7 = new Date('2026-12-20T01:20:00.000Z');
  await f.adminDb.query(`UPDATE ${f.adminDb.schema}.pipeline_sync_schedules SET next_run_at=$2 WHERE id=$1`, [sched.id, t7]);
  const tickStalled423 = await scheduler.tickOne(f.metadata, t7);
  assert.equal(tickStalled423?.paused, true, 'Stalled 423 error body timeout must preserve HttpJsonUpstreamError and auto-pause');
  assert.equal(tickStalled423?.failClosed, true);
  assert.match(tickStalled423?.error ?? '', /^FAIL_CLOSED\(423\):/);
  const [afterStalled] = await scheduler.list(f.accessA, f.model);
  assert.equal(afterStalled!.enabled, false);
});

test('Compiled dist/engine live E2E: Gateway + Worker + PG17 FORCE RLS + simulated Forge PR #59 /v1/xhs/leads', async t => {
  const engineRoot = resolve('dist/engine');
  assert.ok(
    existsSync(join(engineRoot, 'apps/gateway/host.js')),
    'dist/engine must be compiled (run npm run build before npm test)',
  );

  const loadEngine = (rel: string) => import(pathToFileURL(join(engineRoot, rel)).href);
  const [
    cfgMod,
    dbMod,
    schemaMod,
    metaMod,
    asmMod,
    rlsMod,
    accessMod,
    hostMod,
    workerMod,
  ] = await Promise.all([
    loadEngine('packages/core/config.js'),
    loadEngine('packages/runtime/database.js'),
    loadEngine('packages/runtime/schema.js'),
    loadEngine('packages/runtime/metadata.js'),
    loadEngine('packages/runtime/assembly.js'),
    loadEngine('packages/runtime/owner-isolation.js'),
    loadEngine('packages/runtime/access.js'),
    loadEngine('apps/gateway/host.js'),
    loadEngine('apps/worker/start.js'),
  ]);

  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');
  const schema = 'eigos_dist_e2e_' + randomUUID().replaceAll('-', '');
  const roleName = 'dist_rls_' + randomUUID().replaceAll('-', '').slice(0, 12);
  const workDir = mkdtempSync(join(tmpdir(), 'foundry-dist-e2e-'));
  const snapshotDir = join(workDir, 'snapshots');
  const inputDir = join(workDir, 'inputs');
  mkdirSync(snapshotDir, { recursive: true });
  mkdirSync(inputDir, { recursive: true });

  const adminDb = new dbMod.Database(url, schema);
  let rlsDb: InstanceType<typeof dbMod.Database> | undefined;
  t.after(async () => {
    try {
      await rlsDb?.close();
    } finally {
      try {
        await adminDb.query(`REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} FROM "${roleName}"`).catch(() => {});
        await adminDb.query(`REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA ${adminDb.schema} FROM "${roleName}"`).catch(() => {});
        await adminDb.query(`REVOKE USAGE ON SCHEMA ${adminDb.schema} FROM "${roleName}"`).catch(() => {});
        await adminDb.query(`DROP SCHEMA IF EXISTS ${adminDb.schema} CASCADE`).catch(() => {});
        await adminDb.query(`DROP ROLE IF EXISTS "${roleName}"`).catch(() => {});
      } finally {
        await adminDb.close();
        rmSync(workDir, { recursive: true, force: true });
      }
    }
  });

  await schemaMod.initializeDatabase(adminDb);
  const { tables } = await rlsMod.installOwnerIsolation(adminDb);
  for (const table of tables) {
    await adminDb.query(`ALTER TABLE ${adminDb.schema}.${table} FORCE ROW LEVEL SECURITY`);
  }
  await adminDb.query(`CREATE ROLE "${roleName}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS`);
  await adminDb.query(`GRANT USAGE ON SCHEMA ${adminDb.schema} TO "${roleName}"`);
  await adminDb.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${adminDb.schema} TO "${roleName}"`);
  await adminDb.query(`GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} TO "${roleName}"`);

  const roleUrl = new URL(url);
  roleUrl.username = roleName;
  roleUrl.password = 'synthetic-only';
  rlsDb = new dbMod.Database(roleUrl.toString(), schema, undefined, undefined, true);
  await rlsMod.assertOwnerIsolation(rlsDb);

  const capabilities = {
    ...asmMod.assembleRuntime(
      rlsDb,
      xhsLeadOntology.functionTypes,
      new Map([['ReadSocialLeads', async () => []]]),
      new Map([
        [
          'SocialLeadRawSource',
          {
            async assertCurrent() {},
            async apply() {
              return { receipt: { type: 'SocialLead', id: '0' }, objects: [] };
            },
          },
        ],
      ]),
    ),
    projectTaskResult: (value: unknown) => value,
  };

  await accessMod.setGrants(adminDb, 'publisher', [{ resource: xhsLeadOntology.id, permission: 'manage_definition' }]);
  const publisher = await accessMod.Access.load(adminDb, { owner: 'publisher', scopes: [] });
  const model = await new metaMod.Metadata(adminDb, xhsLeadOntology.id).publish(xhsLeadOntology, capabilities, publisher);

  const owner = 'user:compiled-xhs-ops';
  await accessMod.setGrants(adminDb, owner, [
    ...accessMod.businessGrants(model),
    { resource: xhsLeadOntology.id, permission: 'view_definition' },
    { resource: xhsLeadOntology.id, permission: 'edit_definition' },
    { resource: xhsLeadOntology.id, permission: 'manage_definition' },
    { resource: accessMod.resource(xhsLeadOntology.id, 'datasource', 'SocialLeadRawSource'), permission: 'ingest_source' },
    { resource: accessMod.resource(xhsLeadOntology.id, 'source', 'SocialLeadApi'), permission: 'read_source' },
  ]);

  // Simulated Forge PR #59 loopback /v1/xhs/leads server + 302 body-only fail-closed endpoint
  let failClosedMode = false;
  let body302FailClosedMode = false;
  let agentHits = 0;
  let body302Hits = 0;
  let redirectTargetHits = 0;
  let agentBaseUrl = '';
  const agentServer = createServer((req, res) => {
    if (req.url?.startsWith('/v1/xhs/leads')) {
      agentHits++;
      if (failClosedMode) {
        res.writeHead(423, {
          'content-type': 'application/json; charset=utf-8',
          'x-foundry-fail-closed': 'true',
        });
        res.end(
          JSON.stringify({
            failClosed: true,
            code: 'captcha_required',
            message: '需要安全验证',
            rotationBucket: 'odd',
            queriedAt: new Date().toISOString(),
          }),
        );
        return;
      }
      res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
      res.end(
        JSON.stringify({
          complete: true,
          totalRows: 1,
          sourceChannel: 'xiaohongshu',
          bossPaused: true,
          rotationBucket: 'odd',
          items: [
            {
              leadKey: 'xhs:e2e-1',
              noteId: 'e2e-1',
              sourceUrl: 'https://www.xiaohongshu.com/explore/e2e-1',
              sourceChannel: 'xiaohongshu',
              followUpChannel: 'email',
              capturedAt: '2026-12-17T01:20:00Z',
            },
          ],
        }),
      );
      return;
    }
    if (req.url?.startsWith('/v1/xhs/body-302')) {
      body302Hits++;
      if (body302FailClosedMode) {
        res.writeHead(302, {
          location: `${agentBaseUrl}/v1/xhs/redirect-target`,
          'content-type': 'application/json; charset=utf-8',
        });
        res.end(JSON.stringify({ failClosed: true, code: 'denied' }));
        return;
      }
      res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
      res.end(
        JSON.stringify({
          complete: true,
          totalRows: 1,
          items: [
            {
              leadKey: 'xhs:e2e-302-1',
              noteId: 'e2e-302-1',
              sourceUrl: 'https://www.xiaohongshu.com/explore/e2e-302-1',
              sourceChannel: 'xiaohongshu',
              followUpChannel: 'email',
              capturedAt: '2026-12-17T08:00:00Z',
            },
          ],
        }),
      );
      return;
    }
    if (req.url?.startsWith('/v1/xhs/redirect-target')) {
      redirectTargetHits++;
      res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ items: [{ leadKey: 'forbidden-target' }] }));
      return;
    }
    res.writeHead(404);
    res.end();
  });
  agentServer.listen(0, '127.0.0.1');
  await once(agentServer, 'listening');
  t.after(() => new Promise<void>(r => agentServer.close(() => r())));
  const agentPort = (agentServer.address() as AddressInfo).port;
  agentBaseUrl = `http://127.0.0.1:${agentPort}`;
  const agentUrl = `${agentBaseUrl}/v1/xhs/leads`;
  const body302Url = `${agentBaseUrl}/v1/xhs/body-302`;

  // Boot compiled Gateway & compiled Worker using identical FOUNDRY_* env vars!
  const devToken = 'compiled-dist-engine-e2e-token-'.repeat(2);
  const sharedEnv = {
    FOUNDRY_PIPELINE_SNAPSHOT_DIR: snapshotDir,
    FOUNDRY_PIPELINE_INPUT_ROOTS: inputDir,
    FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '1',
  };
  const gwConfig = cfgMod.readConfig({
    DATABASE_URL: roleUrl.toString(),
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: devToken,
    ...sharedEnv,
  });
  const principal: Principal = {
    owner,
    scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write', 'tasks:read', 'tasks:write'],
  };
  const compiledHost = hostMod.createHostApp(
    gwConfig,
    rlsDb,
    capabilities,
    xhsLeadOntology.id,
    async (token: string) => {
      if (token === devToken) return principal;
      throw new Error('Unauthorized');
    },
    undefined,
    { licenseGate: false },
  );
  const gwServer = compiledHost.app.listen(0, '127.0.0.1');
  await once(gwServer, 'listening');
  t.after(() => new Promise<void>(r => gwServer.close(() => r())));
  const gwUrl = `http://127.0.0.1:${(gwServer.address() as AddressInfo).port}`;

  const compiledWorker = workerMod.createWorker(
    rlsDb,
    new metaMod.Metadata(rlsDb, xhsLeadOntology.id),
    capabilities,
    { model: 'noop', async run() {} },
    sharedEnv,
  );

  const sdk = new OntologyClient({ baseUrl: gwUrl, token: devToken, ontology: xhsLeadOntology.id });

  // 1. Register Forge PR #59 connection, pipeline, wall-clock schedule, and DataHealth check over live HTTP!
  await sdk.registerDataConnection({
    name: 'mdn-xhs-social-leads-http',
    kind: 'http_json',
    datasource: 'SocialLeadRawSource',
    syncMode: 'snapshot',
    config: {
      url: agentUrl,
      itemsPath: 'items',
      completeExport: { completePath: 'complete', totalRowsPath: 'totalRows' },
      authHeader: 'Authorization',
      authPrefix: 'Bearer ',
      timeoutMs: 480_000,
    },
  });
  const probe = await sdk.probeDataConnection<{ rowCount: number }>('mdn-xhs-social-leads-http');
  assert.equal(probe.rowCount, 1);

  const pipe = await sdk.registerPipeline<{ id: string }>({
    name: 'pipe-mdn-xhs-social-leads',
    version: '1.0.0',
    targetDatasource: 'SocialLeadRawSource',
    definition: {
      primaryInput: 'xhs',
      inputs: [{ alias: 'xhs', connectionName: 'mdn-xhs-social-leads-http' }],
      steps: [],
      expectations: [
        { name: 'pk', kind: 'primary_key', field: 'leadKey' },
        { name: 'channel', kind: 'enum_in', field: 'sourceChannel', values: ['xiaohongshu'] },
      ],
    },
  });

  const sched = await sdk.configurePipelineSyncSchedule<{ id: string; dailyAt: string; timezone: string }>({
    pipelineId: pipe.id,
    dailyAt: '09:20',
    timezone: 'Asia/Shanghai',
    mode: 'incremental',
    enabled: true,
    startImmediately: true,
    skipUnchanged: true,
    pauseOnFatalHttpStatuses: [423, 451],
    pauseOnFailClosedHeader: true,
  });
  assert.equal(sched.dailyAt, '09:20');
  assert.equal(sched.timezone, 'Asia/Shanghai');

  const dhCheck = await sdk.service<{ id: string }>('register_data_health_check', {
    name: 'mdn-xhs-freshness',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: pipe.id },
    cooldownSeconds: 3600,
    enabled: true,
    config: {
      maxStalenessSeconds: 129600,
      warningStalenessSeconds: 100800,
      maxConsecutiveFailures: 1,
      alertOnSchedulePaused: true,
    },
  });

  // 2. Compiled Worker tick #1 (healthy 200)
  assert.equal(await compiledWorker.runOne('pipeline-sync'), true);
  const evalHealthy = await sdk.service<{ status: string; reasonCode: string }>('evaluate_data_health_check', {
    checkId: dhCheck.id,
  });
  assert.equal(evalHealthy.status, 'healthy');
  assert.equal(evalHealthy.reasonCode, 'OK');

  // 3. Flip agent to Forge PR #59 fail-closed HTTP 423 -> compiled Worker tick #2 pauses atomically & emits SCHEDULE_PAUSED!
  failClosedMode = true;
  await adminDb.query(
    `UPDATE ${adminDb.schema}.pipeline_sync_schedules SET next_run_at = now() - interval '1 second' WHERE id = $1`,
    [sched.id],
  );
  const hitsBeforeFailClosed = agentHits;
  assert.equal(await compiledWorker.runOne('pipeline-sync'), true);
  assert.equal(agentHits, hitsBeforeFailClosed + 1);

  // Subsequent compiled Worker tick MUST perform 0 retries!
  assert.equal(await compiledWorker.runOne('pipeline-sync'), false);
  assert.equal(agentHits, hitsBeforeFailClosed + 1);

  const schedList = await sdk.listPipelineSyncSchedules<{ id: string; enabled: boolean; lastError: string | null }>();
  assert.equal(schedList.items[0]!.enabled, false);
  assert.equal(schedList.items[0]!.lastError, 'FAIL_CLOSED(423:captcha_required): 需要安全验证');

  const alerts = await sdk.service<{
    items: { status: string; reasonCode: string; details: { failClosed?: boolean; scheduleLastError?: string }; recoveredAt: string | null }[];
  }>('list_data_health_alerts', { checkId: dhCheck.id });
  assert.equal(alerts.items.length, 1);
  assert.equal(alerts.items[0]!.status, 'critical');
  assert.equal(alerts.items[0]!.reasonCode, 'SCHEDULE_PAUSED');
  assert.equal(alerts.items[0]!.details.failClosed, true);
  assert.equal(alerts.items[0]!.details.scheduleLastError, 'FAIL_CLOSED(423:captcha_required): 需要安全验证');

  // 4. Operator re-enables schedule over Gateway HTTP -> health check cleanly recovers to healthy!
  failClosedMode = false;
  const resumed = await sdk.setPipelineSyncScheduleEnabled<{ enabled: boolean; nextRunAt: string }>({
    pipelineId: pipe.id,
    enabled: true,
  });
  assert.equal(resumed.enabled, true);
  assert.ok(Date.parse(resumed.nextRunAt) > Date.now());

  const evalResumed = await sdk.service<{ status: string; reasonCode: string; recovered: boolean }>('evaluate_data_health_check', {
    checkId: dhCheck.id,
  });
  assert.equal(evalResumed.status, 'healthy');
  assert.equal(evalResumed.reasonCode, 'OK');
  assert.equal(evalResumed.recovered, true);

  // 5. Compiled dist/engine/apps/worker/start.js Gap A.3 parity: explicit options.dataConnections omitting allowLocalHttp
  // MUST still inherit FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP=1 from env during worker.runOne('pipeline-sync')!
  await adminDb.query(
    `UPDATE ${adminDb.schema}.pipeline_sync_schedules SET next_run_at = now() - interval '1 second' WHERE id = $1`,
    [sched.id],
  );
  const hitsBeforeCompiledMerged = agentHits;
  const compiledWorkerMerged = workerMod.createWorker(
    rlsDb,
    new metaMod.Metadata(rlsDb, xhsLeadOntology.id),
    capabilities,
    { model: 'noop', async run() {} },
    { FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '1' },
    { dataConnections: { snapshotStorageRoot: snapshotDir, allowedInputRoots: [inputDir] } },
  );
  assert.equal(await compiledWorkerMerged.runOne('pipeline-sync'), true);
  assert.equal(agentHits, hitsBeforeCompiledMerged + 1, 'Compiled worker with explicit dataConnections omitting allowLocalHttp must reach loopback when FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP=1');
  const schedAfterCompiledMerged = await sdk.listPipelineSyncSchedules<{ id: string; lastError: string | null }>();
  assert.equal(schedAfterCompiledMerged.items[0]!.lastError, null);

  // 6. Compiled dist/engine Gateway + Worker P1-2 parity: empty primary + EIGOS=false + MDN_COMPUTE=1 MUST disable loopback on BOTH!
  const compiledDenyEnv = {
    FOUNDRY_PIPELINE_SNAPSHOT_DIR: snapshotDir,
    FOUNDRY_PIPELINE_INPUT_ROOTS: inputDir,
    FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '',
    EIGOS_DATA_CONNECTION_ALLOW_LOCAL_HTTP: 'false',
    MDN_COMPUTE_ALLOW_LOCAL_HTTP: '1',
  };
  const compiledDenyCfg = cfgMod.readConfig({
    DATABASE_URL: roleUrl.toString(),
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: devToken,
    ...compiledDenyEnv,
  });
  const compiledDenyHost = hostMod.createHostApp(
    compiledDenyCfg,
    rlsDb,
    capabilities,
    xhsLeadOntology.id,
    async (token: string) => {
      if (token === devToken) return principal;
      throw new Error('Unauthorized');
    },
    undefined,
    { licenseGate: false },
  );
  const denySrv = compiledDenyHost.app.listen(0, '127.0.0.1');
  await once(denySrv, 'listening');
  t.after(() => new Promise<void>(r => denySrv.close(() => r())));
  const denySdk = new OntologyClient({
    baseUrl: `http://127.0.0.1:${(denySrv.address() as AddressInfo).port}`,
    token: devToken,
    ontology: xhsLeadOntology.id,
  });
  await assert.rejects(
    () =>
      denySdk.registerDataConnection({
        name: 'compiled-deny-loopback',
        kind: 'http_json',
        datasource: 'SocialLeadRawSource',
        config: { url: agentUrl, itemsPath: 'items' },
      }),
    { status: 400 },
    'Compiled Gateway must disable loopback when FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP="" and EIGOS=false even if MDN_COMPUTE=1',
  );
  await adminDb.query(
    `UPDATE ${adminDb.schema}.pipeline_sync_schedules SET enabled = true, next_run_at = now() - interval '1 second', last_error = NULL WHERE id = $1`,
    [sched.id],
  );
  const hitsBeforeCompiledDeny = agentHits;
  const compiledWorkerDeny = workerMod.createWorker(
    rlsDb,
    new metaMod.Metadata(rlsDb, xhsLeadOntology.id),
    capabilities,
    { model: 'noop', async run() {} },
    compiledDenyEnv,
  );
  assert.equal(await compiledWorkerDeny.runOne('pipeline-sync'), true);
  assert.equal(agentHits, hitsBeforeCompiledDeny, 'Compiled Worker must NOT hit loopback when FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP="" and EIGOS=false');
  const denySchedRow = (await adminDb.query(
    `SELECT last_error FROM ${adminDb.schema}.pipeline_sync_schedules WHERE id = $1`,
    [sched.id],
  )).rows[0] as { last_error: string | null };
  assert.match(denySchedRow.last_error ?? '', /must use https/i);

  // Disable original schedule so Section 7 tests the compiled 302 body-only schedule deterministically
  await sdk.setPipelineSyncScheduleEnabled({ pipelineId: pipe.id, enabled: false });

  // 7. Compiled dist/engine Gateway + Worker + PG17 FORCE RLS E2E for 302 WITHOUT X-Foundry-Fail-Closed header
  //    but WITH JSON body {"failClosed":true,"code":"denied"} + Location header:
  //    proves source hit once, redirect target 0 hits, persistent enabled=false, 0 retries, checkpoints unchanged, and SCHEDULE_PAUSED!
  await sdk.registerDataConnection({
    name: 'mdn-xhs-302-body-http',
    kind: 'http_json',
    datasource: 'SocialLeadRawSource',
    syncMode: 'incremental',
    watermarkColumn: 'capturedAt',
    config: {
      url: body302Url,
      itemsPath: 'items',
      watermarkParam: 'since',
      timeoutMs: 60_000,
    },
  });
  const pipe302 = await sdk.registerPipeline<{ id: string }>({
    name: 'mdn-xhs-302-body-pipeline',
    version: '1.0.0',
    targetDatasource: 'SocialLeadRawSource',
    definition: {
      primaryInput: 'xhs302',
      inputs: [{ alias: 'xhs302', connectionName: 'mdn-xhs-302-body-http' }],
      steps: [],
      expectations: [],
    },
  });
  const sched302 = await sdk.configurePipelineSyncSchedule<{ id: string }>({
    pipelineId: pipe302.id,
    dailyAt: '09:20',
    timezone: 'Asia/Shanghai',
    mode: 'incremental',
    enabled: true,
    startImmediately: true,
    pauseOnFailClosedHeader: true,
  });
  const health302 = await sdk.service<{ id: string }>('register_data_health_check', {
    name: 'mdn-xhs-302-body-freshness',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: pipe302.id },
    cooldownSeconds: 3600,
    enabled: true,
    config: {
      maxStalenessSeconds: 129600,
      maxConsecutiveFailures: 1,
      alertOnSchedulePaused: true,
    },
  });

  // Tick 1 (healthy 200): establishes real incremental checkpoint '2026-12-17T08:00:00Z'
  assert.equal(await compiledWorker.runOne('pipeline-sync'), true);
  assert.equal(body302Hits, 1);
  assert.equal(redirectTargetHits, 0);
  const cpBefore = (await adminDb.query(
    `SELECT checkpoints FROM ${adminDb.schema}.pipeline_sync_schedules WHERE id = $1`,
    [sched302.id],
  )).rows[0] as { checkpoints: Record<string, string> };
  assert.deepEqual(cpBefore.checkpoints, { 'mdn-xhs-302-body-http': '2026-12-17T08:00:00Z' });

  // Tick 2 (302 + Location + NO fail-closed header + body {"failClosed":true,"code":"denied"}):
  body302FailClosedMode = true;
  await adminDb.query(
    `UPDATE ${adminDb.schema}.pipeline_sync_schedules SET next_run_at = now() - interval '1 second' WHERE id = $1`,
    [sched302.id],
  );
  const hitsBefore302Body = body302Hits;
  assert.equal(await compiledWorker.runOne('pipeline-sync'), true);
  assert.equal(body302Hits, hitsBefore302Body + 1, 'Compiled 302 body-only source must be hit exactly once');
  assert.equal(redirectTargetHits, 0, 'Compiled 302 body-only redirect Location target must receive 0 requests');

  // Tick 3: ZERO automatic retries on subsequent compiled Worker run!
  assert.equal(await compiledWorker.runOne('pipeline-sync'), false);
  assert.equal(body302Hits, hitsBefore302Body + 1);
  assert.equal(redirectTargetHits, 0);

  const row302 = (await adminDb.query(
    `SELECT enabled, last_error, checkpoints FROM ${adminDb.schema}.pipeline_sync_schedules WHERE id = $1`,
    [sched302.id],
  )).rows[0] as { enabled: boolean; last_error: string | null; checkpoints: Record<string, string> };
  assert.equal(row302.enabled, false, 'Compiled 302 body-only failClosed must persistently disable schedule');
  assert.equal(row302.last_error, 'FAIL_CLOSED(302:denied): http_json upstream returned HTTP 302');
  assert.deepEqual(row302.checkpoints, { 'mdn-xhs-302-body-http': '2026-12-17T08:00:00Z' }, 'Checkpoints must remain 100% unchanged after 302 fail-closed pause');

  const alerts302 = await sdk.service<{
    items: { status: string; reasonCode: string; details: { failClosed?: boolean; scheduleLastError?: string } }[];
  }>('list_data_health_alerts', { checkId: health302.id });
  assert.equal(alerts302.items.length, 1, 'Compiled 302 body-only pause must immediately fire SCHEDULE_PAUSED alert');
  assert.equal(alerts302.items[0]!.status, 'critical');
  assert.equal(alerts302.items[0]!.reasonCode, 'SCHEDULE_PAUSED');
  assert.equal(alerts302.items[0]!.details.failClosed, true);
  assert.equal(alerts302.items[0]!.details.scheduleLastError, 'FAIL_CLOSED(302:denied): http_json upstream returned HTTP 302');
});

test('Gate-2 P1-1: application/x-ndjson single-object single-line import (with/without newline), multi-line NDJSON, failClosed NDJSON, and JSON array parity', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  const server = createServer((req, res) => {
    const pathname = new URL(req.url ?? '/', 'http://127.0.0.1').pathname;
    if (pathname === '/ndjson-single-no-nl') {
      res.writeHead(200, { 'content-type': 'application/x-ndjson' });
      res.end('{"leadId":"n1","title":"Single without newline"}');
      return;
    }
    if (pathname === '/ndjson-single-with-nl') {
      res.writeHead(200, { 'content-type': 'application/x-ndjson; charset=utf-8' });
      res.end('{"leadId":"n2","title":"Single with newline"}\n');
      return;
    }
    if (pathname === '/ndjson-multi') {
      res.writeHead(200, { 'content-type': 'application/x-ndjson' });
      res.end('{"leadId":"m1","title":"Line 1"}\n{"leadId":"m2","title":"Line 2"}\n');
      return;
    }
    if (pathname === '/ndjson-multi-no-nl') {
      res.writeHead(200, { 'content-type': 'application/x-ndjson' });
      res.end('{"leadId":"m3","title":"Line 3"}\n{"leadId":"m4","title":"Line 4"}');
      return;
    }
    if (pathname === '/ndjson-fail-closed') {
      res.writeHead(200, { 'content-type': 'application/x-ndjson' });
      res.end('{"failClosed":true,"code":"captcha_required","message":"blocked"}\n');
      return;
    }
    if (pathname === '/json-array') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify([{ leadId: 'a1', title: 'Array 1' }, { leadId: 'a2', title: 'Array 2' }]));
      return;
    }
    if (pathname === '/json-single-object') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ leadId: 'bad', title: 'Not an array' }));
      return;
    }
    res.writeHead(404).end();
  });
  await new Promise<void>(resolveListen => server.listen(0, '127.0.0.1', resolveListen));
  t.after(() => new Promise<void>(resolveClose => server.close(() => resolveClose())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const connOpts = {
    allowedInputRoots: [f.inputDir],
    snapshotStorageRoot: f.snapshotDir,
    allowLocalHttp: true,
  };
  const conns = new DataConnections(f.rlsDb, connOpts);
  const snaps = new InputSnapshots(f.rlsDb, connOpts);

  const registerAndCapture = async (name: string, path: string) => {
    await conns.register(f.accessA, f.model, {
      name,
      kind: 'http_json',
      datasource: 'SocialLeadRawSource',
      config: { url: `${baseUrl}${path}` },
    });
    const probe = await conns.probeSchema(f.accessA, f.model, name);
    const snap = await snaps.capture(f.accessA, f.model, { connectionName: name });
    const preview = await snaps.previewRows(f.accessA, f.model, { snapshotId: snap.id, limit: 10 });
    return { probe, snap, preview };
  };

  // 1a. Single-object NDJSON without trailing newline
  const singleNoNl = await registerAndCapture('ndjson-single-no-nl', '/ndjson-single-no-nl');
  assert.equal(singleNoNl.probe.rowCount, 1);
  assert.equal(singleNoNl.snap.rowCount, 1);
  assert.deepEqual(singleNoNl.preview.rows[0], { leadId: 'n1', title: 'Single without newline' });

  // 1b. Single-object NDJSON with trailing newline
  const singleWithNl = await registerAndCapture('ndjson-single-with-nl', '/ndjson-single-with-nl');
  assert.equal(singleWithNl.probe.rowCount, 1);
  assert.equal(singleWithNl.snap.rowCount, 1);
  assert.deepEqual(singleWithNl.preview.rows[0], { leadId: 'n2', title: 'Single with newline' });

  // 1c. Multi-line NDJSON with & without trailing newline
  const multiWithNl = await registerAndCapture('ndjson-multi', '/ndjson-multi');
  assert.equal(multiWithNl.snap.rowCount, 2);
  assert.deepEqual(multiWithNl.preview.rows.map(r => r.leadId), ['m1', 'm2']);

  const multiNoNl = await registerAndCapture('ndjson-multi-no-nl', '/ndjson-multi-no-nl');
  assert.equal(multiNoNl.snap.rowCount, 2);
  assert.deepEqual(multiNoNl.preview.rows.map(r => r.leadId), ['m3', 'm4']);

  // 1d. Fail-closed single-object NDJSON envelope still triggers HttpJsonUpstreamError (zero rows ingested)
  await conns.register(f.accessA, f.model, {
    name: 'ndjson-fail-closed',
    kind: 'http_json',
    datasource: 'SocialLeadRawSource',
    config: { url: `${baseUrl}/ndjson-fail-closed` },
  });
  await assert.rejects(
    () => snaps.capture(f.accessA, f.model, { connectionName: 'ndjson-fail-closed' }),
    (err: unknown) => err instanceof HttpJsonUpstreamError && err.failClosedBody === true && err.upstreamCode === 'captcha_required',
  );

  // 1e. Original JSON array behavior preserved
  const jsonArr = await registerAndCapture('json-array', '/json-array');
  assert.equal(jsonArr.snap.rowCount, 2);
  assert.deepEqual(jsonArr.preview.rows.map(r => r.leadId), ['a1', 'a2']);

  // 1f. Non-NDJSON single JSON object without itemsPath still rejected
  await conns.register(f.accessA, f.model, {
    name: 'json-single-object',
    kind: 'http_json',
    datasource: 'SocialLeadRawSource',
    config: { url: `${baseUrl}/json-single-object` },
  });
  await assert.rejects(
    () => snaps.capture(f.accessA, f.model, { connectionName: 'json-single-object' }),
    (err: unknown) => err instanceof Conflict && /must be a JSON array/i.test(err.message),
  );
});

test('Gate-2 P1-2: unified Gateway & Worker allowLocalHttp alias precedence (empty primary + EIGOS=false + MDN_COMPUTE=1, defaults, explicit enable)', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  let hits = 0;
  const upstream = createServer((_req, res) => {
    hits += 1;
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ items: [{ leadId: `p1-2-${hits}`, title: 'Alias precedence probe' }] }));
  });
  await new Promise<void>(resolveListen => upstream.listen(0, '127.0.0.1', resolveListen));
  t.after(() => new Promise<void>(resolveClose => upstream.close(() => resolveClose())));
  const loopbackUrl = `http://127.0.0.1:${(upstream.address() as AddressInfo).port}/v1/leads`;

  // Pre-register a loopback connection + pipeline + schedule via direct allowLocalHttp=true fixture so Worker ticks can test each env combination cleanly
  const seedOpts = { allowedInputRoots: [f.inputDir], snapshotStorageRoot: f.snapshotDir, allowLocalHttp: true };
  const seedConns = new DataConnections(f.rlsDb, seedOpts);
  const seedPipes = new Pipelines(f.rlsDb, { ...seedOpts, functions: f.capabilities.functions });
  const seedSched = new PipelineSyncScheduler(f.rlsDb, { ...seedOpts, functions: f.capabilities.functions });
  await seedConns.register(f.accessA, f.model, {
    name: 'p1-2-loopback-conn',
    kind: 'http_json',
    datasource: 'SocialLeadRawSource',
    config: { url: loopbackUrl, itemsPath: 'items' },
  });
  const pipe = await seedPipes.register(f.accessA, f.model, {
    name: 'p1-2-alias-pipe',
    version: '1.0.0',
    targetDatasource: 'SocialLeadRawSource',
    definition: {
      primaryInput: 'src',
      inputs: [{ alias: 'src', connectionName: 'p1-2-loopback-conn' }],
      steps: [],
      expectations: [],
    },
  });
  await seedSched.configure(f.accessA, f.model, {
    pipelineId: pipe.id,
    intervalSeconds: 60,
    mode: 'full',
    enabled: true,
    startImmediately: true,
  });

  const devToken = 'foundry-w2-p1-2-token-'.repeat(2);
  const verifyGatewayAndWorker = async (
    label: string,
    extraEnv: Record<string, string>,
    expectAllowed: boolean,
    alsoTestProcessEnvFallback = false,
  ) => {
    assert.equal(configuredAllowLocalHttp(extraEnv), expectAllowed, `[configuredAllowLocalHttp] ${label}`);

    // 1. Gateway via readConfig(extraEnv) -> createHostApp
    const cfg = readConfig({
      DATABASE_URL: f.roleUrl,
      EIGOS_AUTH_MODE: 'development',
      EIGOS_DEV_TOKEN: devToken,
      FOUNDRY_PIPELINE_SNAPSHOT_DIR: f.snapshotDir,
      FOUNDRY_PIPELINE_INPUT_ROOTS: f.inputDir,
      ...extraEnv,
    });
    const host = createHostApp(
      cfg,
      f.rlsDb,
      f.capabilities,
      xhsLeadOntology.id,
      async token => {
        if (token === devToken) return f.principalA;
        throw new Error('Unauthorized');
      },
      undefined,
      { licenseGate: false },
    );
    const srv = host.app.listen(0, '127.0.0.1');
    await once(srv, 'listening');
    const gwUrl = `http://127.0.0.1:${(srv.address() as AddressInfo).port}`;
    try {
      const sdk = new OntologyClient({ baseUrl: gwUrl, token: devToken, ontology: xhsLeadOntology.id });
      const connName = `gw-${randomUUID().slice(0, 8)}`;
      if (expectAllowed) {
        await sdk.registerDataConnection({
          name: connName,
          kind: 'http_json',
          datasource: 'SocialLeadRawSource',
          config: { url: loopbackUrl, itemsPath: 'items' },
        });
      } else {
        await assert.rejects(
          () =>
            sdk.registerDataConnection({
              name: connName,
              kind: 'http_json',
              datasource: 'SocialLeadRawSource',
              config: { url: loopbackUrl, itemsPath: 'items' },
            }),
          { status: 400 },
          `[Gateway readConfig] ${label} must reject loopback`,
        );
      }
    } finally {
      await new Promise<void>(r => srv.close(() => r()));
    }

    // 2. Optional Gateway process.env fallback check (minimal config omitting allowLocalHttp fields while process.env carries extraEnv)
    if (alsoTestProcessEnvFallback) {
      const envKeys = [
        'FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP',
        'MDN_FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP',
        'EIGOS_DATA_CONNECTION_ALLOW_LOCAL_HTTP',
        'MDN_COMPUTE_ALLOW_LOCAL_HTTP',
      ] as const;
      const saved = Object.fromEntries(envKeys.map(k => [k, process.env[k]]));
      try {
        for (const k of envKeys) delete process.env[k];
        for (const [k, v] of Object.entries(extraEnv)) process.env[k] = v;
        const minimalCfg = readConfig({
          DATABASE_URL: f.roleUrl,
          EIGOS_AUTH_MODE: 'development',
          EIGOS_DEV_TOKEN: devToken,
          FOUNDRY_PIPELINE_SNAPSHOT_DIR: f.snapshotDir,
          FOUNDRY_PIPELINE_INPUT_ROOTS: f.inputDir,
        });
        const hostEnv = createHostApp(
          minimalCfg,
          f.rlsDb,
          f.capabilities,
          xhsLeadOntology.id,
          async token => {
            if (token === devToken) return f.principalA;
            throw new Error('Unauthorized');
          },
          undefined,
          { licenseGate: false },
        );
        const srvEnv = hostEnv.app.listen(0, '127.0.0.1');
        await once(srvEnv, 'listening');
        try {
          const sdkEnv = new OntologyClient({
            baseUrl: `http://127.0.0.1:${(srvEnv.address() as AddressInfo).port}`,
            token: devToken,
            ontology: xhsLeadOntology.id,
          });
          const connName = `gw-env-${randomUUID().slice(0, 8)}`;
          if (expectAllowed) {
            await sdkEnv.registerDataConnection({
              name: connName,
              kind: 'http_json',
              datasource: 'SocialLeadRawSource',
              config: { url: loopbackUrl, itemsPath: 'items' },
            });
          } else {
            await assert.rejects(
              () =>
                sdkEnv.registerDataConnection({
                  name: connName,
                  kind: 'http_json',
                  datasource: 'SocialLeadRawSource',
                  config: { url: loopbackUrl, itemsPath: 'items' },
                }),
              { status: 400 },
              `[Gateway process.env fallback] ${label} must reject loopback`,
            );
          }
        } finally {
          await new Promise<void>(r => srvEnv.close(() => r()));
        }
      } finally {
        for (const k of envKeys) {
          if (saved[k] === undefined) delete process.env[k];
          else process.env[k] = saved[k];
        }
      }
    }

    // 3. Worker parity with the exact same extraEnv
    await f.adminDb.query(
      `UPDATE ${f.adminDb.schema}.pipeline_sync_schedules SET enabled = true, next_run_at = now() - interval '1 second', last_error = NULL WHERE pipeline_id = $1`,
      [pipe.id],
    );
    const hitsBefore = hits;
    const worker = createWorker(
      f.rlsDb,
      f.metadata,
      f.capabilities,
      { model: 'noop', async run() {} },
      {
        FOUNDRY_PIPELINE_SNAPSHOT_DIR: f.snapshotDir,
        FOUNDRY_PIPELINE_INPUT_ROOTS: f.inputDir,
        ...extraEnv,
      },
    );
    assert.equal(await worker.runOne('pipeline-sync'), true);
    const row = (await f.adminDb.query<{ last_error: string | null }>(
      `SELECT last_error FROM ${f.adminDb.schema}.pipeline_sync_schedules WHERE pipeline_id = $1`,
      [pipe.id],
    )).rows[0]!;
    if (expectAllowed) {
      assert.equal(hits, hitsBefore + 1, `[Worker] ${label} must hit loopback`);
      assert.equal(row.last_error, null, `[Worker] ${label} must succeed cleanly`);
    } else {
      assert.equal(hits, hitsBefore, `[Worker] ${label} must NOT hit loopback`);
      assert.match(row.last_error ?? '', /must use https/i, `[Worker] ${label} must reject loopback`);
    }
  };

  // Primary empty + EIGOS=false + MDN_COMPUTE=1 -> MUST disable loopback on BOTH Gateway & Worker!
  await verifyGatewayAndWorker(
    'empty FOUNDRY + EIGOS=false + MDN_COMPUTE=1',
    {
      FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '',
      EIGOS_DATA_CONNECTION_ALLOW_LOCAL_HTTP: 'false',
      MDN_COMPUTE_ALLOW_LOCAL_HTTP: '1',
    },
    false,
    true,
  );

  // Whitespace primary + MDN_FOUNDRY=false + EIGOS=1 + MDN_COMPUTE=1 -> MUST disable loopback on BOTH!
  await verifyGatewayAndWorker(
    'whitespace FOUNDRY + MDN_FOUNDRY=false + EIGOS=1 + MDN_COMPUTE=1',
    {
      FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '   ',
      MDN_FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: 'false',
      EIGOS_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '1',
      MDN_COMPUTE_ALLOW_LOCAL_HTTP: '1',
    },
    false,
    true,
  );

  // Default (all unset) and all empty -> MUST disable loopback on BOTH!
  await verifyGatewayAndWorker('default unset', {}, false, false);
  await verifyGatewayAndWorker(
    'all empty strings',
    {
      FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '',
      EIGOS_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '',
      MDN_COMPUTE_ALLOW_LOCAL_HTTP: '',
    },
    false,
    false,
  );

  // Explicit enable via canonical FOUNDRY=true (overriding EIGOS=false), via EIGOS=1 (with empty FOUNDRY & MDN_COMPUTE=0), and via MDN_COMPUTE=1 (with empty primary)
  await verifyGatewayAndWorker(
    'explicit FOUNDRY=true overriding EIGOS=false',
    {
      FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: 'true',
      EIGOS_DATA_CONNECTION_ALLOW_LOCAL_HTTP: 'false',
    },
    true,
    false,
  );
  await verifyGatewayAndWorker(
    'empty FOUNDRY + EIGOS=1 overriding MDN_COMPUTE=0',
    {
      FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '',
      EIGOS_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '1',
      MDN_COMPUTE_ALLOW_LOCAL_HTTP: '0',
    },
    true,
    true,
  );
  await verifyGatewayAndWorker(
    'empty FOUNDRY + MDN_COMPUTE=1 fallback',
    {
      FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: '',
      MDN_COMPUTE_ALLOW_LOCAL_HTTP: '1',
    },
    true,
    true,
  );
});

test('Gate-2 P1-3: allowLocalHttp must NOT exempt non-loopback PostgreSQL TLS (config ssl=false and secret sslmode=disable rejected for remote, loopback & TLS preserved)', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  const localPgUrl = new URL(f.url);
  const localPort = Number(localPgUrl.port || 5432);
  const localDbName = localPgUrl.pathname.replace(/^\/+/, '');
  const localUser = decodeURIComponent(localPgUrl.username);
  const localPassword = decodeURIComponent(localPgUrl.password);

  // Create a synthetic table in our isolated test schema on the ephemeral PG17 container for legitimate local PG reads
  await f.adminDb.query(`CREATE TABLE ${f.adminDb.schema}.p1_3_local_src (id integer PRIMARY KEY, label text NOT NULL)`);
  await f.adminDb.query(`INSERT INTO ${f.adminDb.schema}.p1_3_local_src VALUES (1, 'ok')`);
  const schemaIdent = f.schema;

  const secretMap = new Map<string, string>([
    ['pg-remote-disable', 'postgres://u:p@db.example.com:5432/prod_db?sslmode=disable'],
    ['pg-remote-require', 'postgres://u:p@db.example.com:5432/prod_db?sslmode=require'],
    ['pg-remote-json', JSON.stringify({ user: 'u', password: 'p' })],
    ['pg-local-disable', `postgres://${encodeURIComponent(localUser)}:${encodeURIComponent(localPassword)}@127.0.0.1:${localPort}/${encodeURIComponent(localDbName)}?sslmode=disable`],
    ['pg-local-require', `postgres://${encodeURIComponent(localUser)}:${encodeURIComponent(localPassword)}@127.0.0.1:${localPort}/${encodeURIComponent(localDbName)}?sslmode=require`],
    ['pg-local-json', JSON.stringify({ user: localUser, password: localPassword })],
  ]);

  const conns = new DataConnections(f.rlsDb, {
    allowedInputRoots: [f.inputDir],
    snapshotStorageRoot: f.snapshotDir,
    allowLocalHttp: true,
    secrets: {
      async get(ref: string) {
        const v = secretMap.get(ref);
        if (!v) throw new Error(`Unknown secret: ${ref}`);
        return v;
      },
    },
    allowedSecretRefs: [...secretMap.keys()],
    dnsLookup: async host => {
      if (host === 'db.example.com') return [{ address: '198.51.100.1', family: 4 }];
      if (host === 'localhost') return [{ address: '127.0.0.1', family: 4 }];
      return [{ address: '198.51.100.1', family: 4 }];
    },
  });

  // 3a. Remote PG with config ssl=false MUST be rejected at register even when allowLocalHttp=true!
  await assert.rejects(
    () =>
      conns.register(f.accessA, f.model, {
        name: 'pg-remote-ssl-false',
        kind: 'postgres_readonly',
        secretRef: 'pg-remote-json',
        config: { host: 'db.example.com', port: 5432, database: 'prod_db', table: 'orders', ssl: false },
      }),
    (err: unknown) => err instanceof InvalidInput && /require SSL/i.test(err.message),
    'Remote PG with ssl=false must be rejected even when allowLocalHttp=true',
  );

  // 3b. Remote PG with secret URL sslmode=disable MUST be rejected at connect/probe time (no plaintext downgrade!)
  await conns.register(f.accessA, f.model, {
    name: 'pg-remote-secret-disable',
    kind: 'postgres_readonly',
    secretRef: 'pg-remote-disable',
    config: { host: 'db.example.com', port: 5432, database: 'prod_db', table: 'orders' },
  });
  await assert.rejects(
    () => conns.probeSchema(f.accessA, f.model, 'pg-remote-secret-disable'),
    (err: unknown) => err instanceof InvalidInput && /require SSL/i.test(err.message) && /sslmode=disable/i.test(err.message),
    'Remote PG with secret sslmode=disable must fail closed with InvalidInput',
  );

  // 3c. Remote PG whose stored config already has ssl=false (e.g. legacy row / DNS change) MUST also fail closed in withReadOnlyPostgres
  const remoteJsonConn = await conns.register(f.accessA, f.model, {
    name: 'pg-remote-tls-default',
    kind: 'postgres_readonly',
    secretRef: 'pg-remote-json',
    config: { host: 'db.example.com', port: 5432, database: 'prod_db', table: 'orders' },
  });
  assert.equal(remoteJsonConn.kind, 'postgres_readonly');
  await f.adminDb.query(
    `UPDATE ${f.adminDb.schema}.data_connections SET config = jsonb_set(config, '{ssl}', 'false'::jsonb) WHERE id = $1`,
    [remoteJsonConn.id],
  );
  await assert.rejects(
    () => conns.probeSchema(f.accessA, f.model, 'pg-remote-tls-default'),
    (err: unknown) => err instanceof InvalidInput && /require SSL/i.test(err.message),
    'withReadOnlyPostgres must reject config ssl=false for remote hosts even when allowLocalHttp=true',
  );

  // 3d. Remote PG with valid TLS config (ssl: true + sslmode=require) is still permitted to register
  const remoteTls = await conns.register(f.accessA, f.model, {
    name: 'pg-remote-tls-valid',
    kind: 'postgres_readonly',
    secretRef: 'pg-remote-require',
    config: { host: 'db.example.com', port: 5432, database: 'prod_db', table: 'orders', ssl: true },
  });
  assert.equal(remoteTls.config.ssl, true);

  // 3e. Legitimate loopback PG (127.0.0.1) with allowLocalHttp=true STILL allows ssl=false and secret sslmode=disable
  await conns.register(f.accessA, f.model, {
    name: 'pg-local-ssl-false',
    kind: 'postgres_readonly',
    secretRef: 'pg-local-json',
    config: { host: '127.0.0.1', port: localPort, database: localDbName, schema: schemaIdent, table: 'p1_3_local_src', ssl: false },
  });
  const probedLocalFalse = await conns.probeSchema(f.accessA, f.model, 'pg-local-ssl-false');
  assert.equal(probedLocalFalse.rowCount, 1);

  await conns.register(f.accessA, f.model, {
    name: 'pg-local-secret-disable',
    kind: 'postgres_readonly',
    secretRef: 'pg-local-disable',
    config: { host: '127.0.0.1', port: localPort, database: localDbName, schema: schemaIdent, table: 'p1_3_local_src' },
  });
  const probedLocalDisable = await conns.probeSchema(f.accessA, f.model, 'pg-local-secret-disable');
  assert.equal(probedLocalDisable.rowCount, 1);

  // 3f. Legitimate loopback PG with explicit TLS (ssl: true or secret sslmode=require) still enforces TLS (never downgraded to plaintext)
  await conns.register(f.accessA, f.model, {
    name: 'pg-local-ssl-true',
    kind: 'postgres_readonly',
    secretRef: 'pg-local-json',
    config: { host: '127.0.0.1', port: localPort, database: localDbName, schema: schemaIdent, table: 'p1_3_local_src', ssl: true },
  });
  await assert.rejects(
    () => conns.probeSchema(f.accessA, f.model, 'pg-local-ssl-true'),
    /does not support SSL/i,
    'Explicit ssl=true on loopback PG must request TLS rather than downgrading',
  );

  await conns.register(f.accessA, f.model, {
    name: 'pg-local-secret-require',
    kind: 'postgres_readonly',
    secretRef: 'pg-local-require',
    config: { host: '127.0.0.1', port: localPort, database: localDbName, schema: schemaIdent, table: 'p1_3_local_src' },
  });
  await assert.rejects(
    () => conns.probeSchema(f.accessA, f.model, 'pg-local-secret-require'),
    /does not support SSL/i,
    'Secret sslmode=require on loopback PG must request TLS rather than downgrading',
  );
});

test('Gate-2 P1-4 (ctx_362ac0dbc769 + ctx_3cb97616ba62): 302 redirect fail-closed via header OR body-only {"failClosed":true} pauses without following Location across both native pinnedHttpGet and custom httpFetch, while plain / failClosed:false / invalid-body 302 forbids redirects without mis-pausing', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  let sourceFailClosedHits = 0;
  let sourceFailClosedBodyOnlyHits = 0;
  let sourceFailClosedEmptyHits = 0;
  let sourcePlainHits = 0;
  let sourceFalseBodyHits = 0;
  let sourceInvalidBodyHits = 0;
  let targetHits = 0;

  let baseUrl = '';
  const server = createServer((req, res) => {
    const pathname = new URL(req.url ?? '/', 'http://127.0.0.1').pathname;
    if (pathname === '/source-302-fail-closed') {
      sourceFailClosedHits += 1;
      res.writeHead(302, {
        location: `${baseUrl}/redirect-target`,
        'x-foundry-fail-closed': 'true',
        'content-type': 'application/json',
      });
      res.end(JSON.stringify({
        failClosed: true,
        code: 'captcha_redirect',
        message: 'Redirected to security verification',
      }));
      return;
    }
    if (pathname === '/source-302-body-only') {
      sourceFailClosedBodyOnlyHits += 1;
      res.writeHead(302, {
        location: `${baseUrl}/redirect-target`,
        'content-type': 'application/json',
      });
      res.end(JSON.stringify({ failClosed: true, code: 'denied' }));
      return;
    }
    if (pathname === '/source-302-fail-closed-empty') {
      sourceFailClosedEmptyHits += 1;
      res.writeHead(302, {
        location: `${baseUrl}/redirect-target`,
        'x-foundry-fail-closed': 'true',
      });
      res.end();
      return;
    }
    if (pathname === '/source-302-plain') {
      sourcePlainHits += 1;
      res.writeHead(302, {
        location: `${baseUrl}/redirect-target`,
        'content-type': 'text/plain',
      });
      res.end('Redirecting to login');
      return;
    }
    if (pathname === '/source-302-false-body') {
      sourceFalseBodyHits += 1;
      res.writeHead(302, {
        location: `${baseUrl}/redirect-target`,
        'content-type': 'application/json',
      });
      res.end(JSON.stringify({ failClosed: false, code: 'denied' }));
      return;
    }
    if (pathname === '/source-302-invalid-body') {
      sourceInvalidBodyHits += 1;
      res.writeHead(302, {
        location: `${baseUrl}/redirect-target`,
        'content-type': 'application/json',
      });
      res.end('{not-valid-json');
      return;
    }
    if (pathname === '/redirect-target') {
      targetHits += 1;
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ items: [{ leadId: 'must-never-fetch', title: 'Forbidden redirect target' }] }));
      return;
    }
    res.writeHead(404).end();
  });
  await new Promise<void>(resolveListen => server.listen(0, '127.0.0.1', resolveListen));
  t.after(() => new Promise<void>(resolveClose => server.close(() => resolveClose())));
  baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const health = new DataHealthEngine(f.rlsDb);

  const runRedirectPair = async (pathLabel: 'native' | 'custom-fetch', httpFetch?: typeof fetch) => {
    const connOpts = {
      allowedInputRoots: [f.inputDir],
      snapshotStorageRoot: f.snapshotDir,
      allowLocalHttp: true,
      ...(httpFetch ? { httpFetch } : {}),
    };
    const conns = new DataConnections(f.rlsDb, connOpts);
    const pipes = new Pipelines(f.rlsDb, { ...connOpts, functions: f.capabilities.functions });
    const scheduler = new PipelineSyncScheduler(f.rlsDb, { ...connOpts, functions: f.capabilities.functions });

    // 1. 302 + Location + X-Foundry-Fail-Closed: true -> source hit once, target 0 hits, zero retries, persistent pause + SCHEDULE_PAUSED!
    const fcConnName = `redir-fc-${pathLabel}`;
    await conns.register(f.accessA, f.model, {
      name: fcConnName,
      kind: 'http_json',
      datasource: 'SocialLeadRawSource',
      config: { url: `${baseUrl}/source-302-fail-closed`, itemsPath: 'items' },
    });
    const fcPipe = await pipes.register(f.accessA, f.model, {
      name: `redir-fc-pipe-${pathLabel}`,
      version: '1.0.0',
      targetDatasource: 'SocialLeadRawSource',
      definition: {
        primaryInput: 'src',
        inputs: [{ alias: 'src', connectionName: fcConnName }],
        steps: [],
        expectations: [],
      },
    });
    const fcSched = await scheduler.configure(f.accessA, f.model, {
      pipelineId: fcPipe.id,
      dailyAt: '09:20',
      timezone: 'Asia/Shanghai',
      mode: 'incremental',
      enabled: true,
      startImmediately: true,
      pauseOnFailClosedHeader: true,
    });
    const fcHealth = await health.registerCheck(f.accessA, f.model, {
      name: `redir-fc-health-${pathLabel}`,
      kind: 'freshness',
      target: { kind: 'pipeline', pipelineId: fcPipe.id },
      cooldownSeconds: 3600,
      enabled: true,
      config: { maxStalenessSeconds: 86_400, maxConsecutiveFailures: 1, alertOnSchedulePaused: true },
    });

    const fcHitsBefore = sourceFailClosedHits;
    const tickNow = new Date(Date.now() + 5_000);
    const tick1 = await scheduler.tickOne(f.metadata, tickNow);
    assert.ok(tick1, `[${pathLabel}] expected claimed fail-closed 302 schedule`);
    assert.equal(tick1.pipelineId, fcPipe.id);
    assert.equal(tick1.ok, false);
    assert.equal(tick1.paused, true, `[${pathLabel}] 302 with X-Foundry-Fail-Closed=true must auto-pause`);
    assert.equal(tick1.failClosed, true, `[${pathLabel}] 302 with X-Foundry-Fail-Closed=true must flag failClosed`);
    assert.equal(sourceFailClosedHits, fcHitsBefore + 1, `[${pathLabel}] source must be hit exactly once`);
    assert.equal(targetHits, 0, `[${pathLabel}] redirect Location target must receive 0 requests`);

    // Subsequent ticks (even far in the future) MUST perform 0 retries and keep schedule persistently paused!
    const tick2 = await scheduler.tickOne(f.metadata, new Date(tickNow.getTime() + 48 * 3_600_000));
    assert.equal(tick2, null, `[${pathLabel}] paused schedule must perform 0 automatic retries`);
    assert.equal(sourceFailClosedHits, fcHitsBefore + 1, `[${pathLabel}] zero retries means source hit count stays 1`);
    assert.equal(targetHits, 0, `[${pathLabel}] redirect target remains at 0 hits`);

    const fcRow = (await f.adminDb.query<{ enabled: boolean; last_error: string | null; checkpoints: Record<string, string> }>(
      `SELECT enabled, last_error, checkpoints FROM ${f.adminDb.schema}.pipeline_sync_schedules WHERE id = $1`,
      [fcSched.id],
    )).rows[0]!;
    assert.equal(fcRow.enabled, false, `[${pathLabel}] schedule must persist enabled=false`);
    assert.equal(fcRow.last_error, 'FAIL_CLOSED(302:captcha_redirect): Redirected to security verification');
    assert.deepEqual(fcRow.checkpoints, {});

    const fcAlerts = await health.listAlerts(f.accessA, f.model, { checkId: fcHealth.id });
    assert.equal(fcAlerts.length, 1, `[${pathLabel}] DataHealth must immediately emit SCHEDULE_PAUSED alert`);
    assert.equal(fcAlerts[0]!.status, 'critical');
    assert.equal(fcAlerts[0]!.reasonCode, 'SCHEDULE_PAUSED');
    assert.equal(fcAlerts[0]!.details.failClosed, true);

    // 1b. 302 + Location + NO header + JSON body {"failClosed":true,"code":"denied"} -> MUST auto-pause fail-closed, 0 target hits, 0 retries, SCHEDULE_PAUSED!
    const bodyOnlyConnName = `redir-body-only-${pathLabel}`;
    await conns.register(f.accessA, f.model, {
      name: bodyOnlyConnName,
      kind: 'http_json',
      datasource: 'SocialLeadRawSource',
      config: { url: `${baseUrl}/source-302-body-only`, itemsPath: 'items' },
    });
    const bodyOnlyPipe = await pipes.register(f.accessA, f.model, {
      name: `redir-body-only-pipe-${pathLabel}`,
      version: '1.0.0',
      targetDatasource: 'SocialLeadRawSource',
      definition: {
        primaryInput: 'src',
        inputs: [{ alias: 'src', connectionName: bodyOnlyConnName }],
        steps: [],
        expectations: [],
      },
    });
    const bodyOnlySched = await scheduler.configure(f.accessA, f.model, {
      pipelineId: bodyOnlyPipe.id,
      dailyAt: '09:20',
      timezone: 'Asia/Shanghai',
      mode: 'incremental',
      enabled: true,
      startImmediately: true,
      pauseOnFailClosedHeader: true,
    });
    const bodyOnlyHealth = await health.registerCheck(f.accessA, f.model, {
      name: `redir-body-only-health-${pathLabel}`,
      kind: 'freshness',
      target: { kind: 'pipeline', pipelineId: bodyOnlyPipe.id },
      cooldownSeconds: 3600,
      enabled: true,
      config: { maxStalenessSeconds: 86_400, maxConsecutiveFailures: 1, alertOnSchedulePaused: true },
    });
    const bodyOnlyHitsBefore = sourceFailClosedBodyOnlyHits;
    const bodyOnlyTickNow = new Date(Date.now() + 5_000);
    const bodyOnlyTick1 = await scheduler.tickOne(f.metadata, bodyOnlyTickNow);
    assert.ok(bodyOnlyTick1, `[${pathLabel}] expected claimed body-only 302 schedule`);
    assert.equal(bodyOnlyTick1.pipelineId, bodyOnlyPipe.id);
    assert.equal(bodyOnlyTick1.ok, false);
    assert.equal(bodyOnlyTick1.paused, true, `[${pathLabel}] 302 without header but with body failClosed=true must auto-pause`);
    assert.equal(bodyOnlyTick1.failClosed, true, `[${pathLabel}] 302 body-only failClosed=true must flag failClosed`);
    assert.equal(sourceFailClosedBodyOnlyHits, bodyOnlyHitsBefore + 1, `[${pathLabel}] body-only 302 source hit once`);
    assert.equal(targetHits, 0, `[${pathLabel}] body-only 302 must NOT follow Location`);
    const bodyOnlyTick2 = await scheduler.tickOne(f.metadata, new Date(bodyOnlyTickNow.getTime() + 48 * 3_600_000));
    assert.equal(bodyOnlyTick2, null, `[${pathLabel}] paused body-only 302 schedule must perform 0 retries`);
    assert.equal(sourceFailClosedBodyOnlyHits, bodyOnlyHitsBefore + 1);
    const bodyOnlyRow = (await f.adminDb.query<{ enabled: boolean; last_error: string | null; checkpoints: Record<string, string> }>(
      `SELECT enabled, last_error, checkpoints FROM ${f.adminDb.schema}.pipeline_sync_schedules WHERE id = $1`,
      [bodyOnlySched.id],
    )).rows[0]!;
    assert.equal(bodyOnlyRow.enabled, false, `[${pathLabel}] body-only 302 schedule must persist enabled=false`);
    assert.equal(bodyOnlyRow.last_error, 'FAIL_CLOSED(302:denied): http_json upstream returned HTTP 302');
    assert.deepEqual(bodyOnlyRow.checkpoints, {});
    const bodyOnlyAlerts = await health.listAlerts(f.accessA, f.model, { checkId: bodyOnlyHealth.id });
    assert.equal(bodyOnlyAlerts.length, 1, `[${pathLabel}] body-only 302 must immediately emit SCHEDULE_PAUSED`);
    assert.equal(bodyOnlyAlerts[0]!.status, 'critical');
    assert.equal(bodyOnlyAlerts[0]!.reasonCode, 'SCHEDULE_PAUSED');
    assert.equal(bodyOnlyAlerts[0]!.details.failClosed, true);

    // 2. 302 + Location + X-Foundry-Fail-Closed: true with EMPTY body -> still pauses fail-closed with HTTP 302!
    const emptyConnName = `redir-fc-empty-${pathLabel}`;
    await conns.register(f.accessA, f.model, {
      name: emptyConnName,
      kind: 'http_json',
      datasource: 'SocialLeadRawSource',
      config: { url: `${baseUrl}/source-302-fail-closed-empty`, itemsPath: 'items' },
    });
    const emptyPipe = await pipes.register(f.accessA, f.model, {
      name: `redir-fc-empty-pipe-${pathLabel}`,
      version: '1.0.0',
      targetDatasource: 'SocialLeadRawSource',
      definition: {
        primaryInput: 'src',
        inputs: [{ alias: 'src', connectionName: emptyConnName }],
        steps: [],
        expectations: [],
      },
    });
    const emptySched = await scheduler.configure(f.accessA, f.model, {
      pipelineId: emptyPipe.id,
      intervalSeconds: 300,
      mode: 'full',
      enabled: true,
      startImmediately: true,
      pauseOnFailClosedHeader: true,
    });
    const emptyHitsBefore = sourceFailClosedEmptyHits;
    const emptyTick = await scheduler.tickOne(f.metadata, new Date(Date.now() + 5_000));
    assert.ok(emptyTick);
    assert.equal(emptyTick.paused, true, `[${pathLabel}] empty-body 302 with X-Foundry-Fail-Closed=true must auto-pause`);
    assert.equal(emptyTick.failClosed, true);
    assert.equal(sourceFailClosedEmptyHits, emptyHitsBefore + 1);
    assert.equal(targetHits, 0);
    const emptyRow = (await f.adminDb.query<{ enabled: boolean; last_error: string | null }>(
      `SELECT enabled, last_error FROM ${f.adminDb.schema}.pipeline_sync_schedules WHERE id = $1`,
      [emptySched.id],
    )).rows[0]!;
    assert.equal(emptyRow.enabled, false);
    assert.equal(emptyRow.last_error, 'FAIL_CLOSED(302): http_json upstream returned HTTP 302');

    // 3. Control: plain 302 + Location WITHOUT X-Foundry-Fail-Closed -> redirect forbidden (0 target hits) AND MUST NOT mis-pause!
    const plainConnName = `redir-plain-${pathLabel}`;
    await conns.register(f.accessA, f.model, {
      name: plainConnName,
      kind: 'http_json',
      datasource: 'SocialLeadRawSource',
      config: { url: `${baseUrl}/source-302-plain`, itemsPath: 'items' },
    });
    const plainPipe = await pipes.register(f.accessA, f.model, {
      name: `redir-plain-pipe-${pathLabel}`,
      version: '1.0.0',
      targetDatasource: 'SocialLeadRawSource',
      definition: {
        primaryInput: 'src',
        inputs: [{ alias: 'src', connectionName: plainConnName }],
        steps: [],
        expectations: [],
      },
    });
    const plainSched = await scheduler.configure(f.accessA, f.model, {
      pipelineId: plainPipe.id,
      intervalSeconds: 300,
      mode: 'full',
      enabled: true,
      startImmediately: true,
      pauseOnFailClosedHeader: true,
    });
    const plainHealth = await health.registerCheck(f.accessA, f.model, {
      name: `redir-plain-health-${pathLabel}`,
      kind: 'freshness',
      target: { kind: 'pipeline', pipelineId: plainPipe.id },
      cooldownSeconds: 3600,
      enabled: true,
      config: { maxStalenessSeconds: 86_400, maxConsecutiveFailures: 1, alertOnSchedulePaused: true },
    });

    const plainHitsBefore = sourcePlainHits;
    const plainTick = await scheduler.tickOne(f.metadata, new Date(Date.now() + 5_000));
    assert.ok(plainTick);
    assert.equal(plainTick.pipelineId, plainPipe.id);
    assert.equal(plainTick.ok, false);
    assert.notEqual(plainTick.paused, true, `[${pathLabel}] plain 302 without fail-closed header must NOT auto-pause`);
    assert.notEqual(plainTick.failClosed, true);
    assert.equal(sourcePlainHits, plainHitsBefore + 1, `[${pathLabel}] plain 302 source hit once`);
    assert.equal(targetHits, 0, `[${pathLabel}] plain 302 must NOT follow redirect Location`);
    assert.match(plainTick.error ?? '', /redirects are forbidden/i);

    const plainRow = (await f.adminDb.query<{ enabled: boolean; last_error: string | null }>(
      `SELECT enabled, last_error FROM ${f.adminDb.schema}.pipeline_sync_schedules WHERE id = $1`,
      [plainSched.id],
    )).rows[0]!;
    assert.equal(plainRow.enabled, true, `[${pathLabel}] plain 302 must leave schedule enabled`);
    assert.match(plainRow.last_error ?? '', /redirects are forbidden/i);

    const plainEval = await health.evaluateCheck(f.accessA, f.model, { checkId: plainHealth.id });
    assert.notEqual(plainEval.reasonCode, 'SCHEDULE_PAUSED', `[${pathLabel}] plain 302 must NOT trigger SCHEDULE_PAUSED`);

    // Disable plain schedule so subsequent path checks don't claim it
    await scheduler.setEnabled(f.accessA, f.model, { pipelineId: plainPipe.id, enabled: false });

    // 4. Controls: 302 + Location + NO header + {"failClosed":false} OR invalid JSON -> redirect forbidden, NO mis-pause, NO SCHEDULE_PAUSED!
    const assertNonFailClosedControl = async (
      controlKey: string,
      routePath: string,
      getHits: () => number,
    ) => {
      const ctrlConnName = `redir-${controlKey}-${pathLabel}`;
      await conns.register(f.accessA, f.model, {
        name: ctrlConnName,
        kind: 'http_json',
        datasource: 'SocialLeadRawSource',
        config: { url: `${baseUrl}${routePath}`, itemsPath: 'items' },
      });
      const ctrlPipe = await pipes.register(f.accessA, f.model, {
        name: `redir-${controlKey}-pipe-${pathLabel}`,
        version: '1.0.0',
        targetDatasource: 'SocialLeadRawSource',
        definition: {
          primaryInput: 'src',
          inputs: [{ alias: 'src', connectionName: ctrlConnName }],
          steps: [],
          expectations: [],
        },
      });
      const ctrlSched = await scheduler.configure(f.accessA, f.model, {
        pipelineId: ctrlPipe.id,
        intervalSeconds: 300,
        mode: 'full',
        enabled: true,
        startImmediately: true,
        pauseOnFailClosedHeader: true,
      });
      const ctrlHealth = await health.registerCheck(f.accessA, f.model, {
        name: `redir-${controlKey}-health-${pathLabel}`,
        kind: 'freshness',
        target: { kind: 'pipeline', pipelineId: ctrlPipe.id },
        cooldownSeconds: 3600,
        enabled: true,
        config: { maxStalenessSeconds: 86_400, maxConsecutiveFailures: 1, alertOnSchedulePaused: true },
      });
      const before = getHits();
      const ctrlTick = await scheduler.tickOne(f.metadata, new Date(Date.now() + 5_000));
      assert.ok(ctrlTick, `[${pathLabel}:${controlKey}] expected claimed control schedule`);
      assert.equal(ctrlTick.pipelineId, ctrlPipe.id);
      assert.equal(ctrlTick.ok, false);
      assert.notEqual(ctrlTick.paused, true, `[${pathLabel}:${controlKey}] must NOT auto-pause`);
      assert.notEqual(ctrlTick.failClosed, true);
      assert.equal(getHits(), before + 1);
      assert.equal(targetHits, 0);
      assert.match(ctrlTick.error ?? '', /redirects are forbidden/i);
      const ctrlRow = (await f.adminDb.query<{ enabled: boolean; last_error: string | null }>(
        `SELECT enabled, last_error FROM ${f.adminDb.schema}.pipeline_sync_schedules WHERE id = $1`,
        [ctrlSched.id],
      )).rows[0]!;
      assert.equal(ctrlRow.enabled, true, `[${pathLabel}:${controlKey}] schedule must stay enabled`);
      assert.match(ctrlRow.last_error ?? '', /redirects are forbidden/i);
      const ctrlEval = await health.evaluateCheck(f.accessA, f.model, { checkId: ctrlHealth.id });
      assert.notEqual(ctrlEval.reasonCode, 'SCHEDULE_PAUSED', `[${pathLabel}:${controlKey}] must NOT emit SCHEDULE_PAUSED`);
      await scheduler.setEnabled(f.accessA, f.model, { pipelineId: ctrlPipe.id, enabled: false });
    };

    await assertNonFailClosedControl('false-body', '/source-302-false-body', () => sourceFalseBodyHits);
    await assertNonFailClosedControl('invalid-body', '/source-302-invalid-body', () => sourceInvalidBodyHits);
  };

  await runRedirectPair('native');
  await runRedirectPair('custom-fetch', globalThis.fetch);
  assert.equal(targetHits, 0, 'Redirect target must NEVER be contacted across either native or custom fetch path');
});
