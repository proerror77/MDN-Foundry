import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import {
  computeHostFingerprint,
  createLicenseGate,
  generateLicenseKeyPair,
  issueLicense,
  LicenseGateError,
  normalizeLicensePath,
} from '../apps/gateway/license-gate.js';
import {
  BundleCryptoError,
  generatePublisherKeyPair,
  generateRecipientKeyPair,
  sealCommercialSolution,
} from '../apps/gateway/sealed-bundle.js';
import {
  isSealedSolutionPath,
  loadSealedCommercialInstallation,
  resolveGatewayInstallation,
} from '../apps/gateway/start.js';
import {
  computeCanonicalArtifactDigest,
  parseConfiguredAiFdeUrl,
} from '../apps/gateway/workbench-aifde-proxy.js';
import { readConfig } from '../packages/core/config.js';
import { digest, type Principal } from '../packages/core/identity.js';
import { foundryEngineVersion } from '../packages/core/version.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { InMemoryAiFdeApplyOutboxStore } from '../packages/runtime/aifde-apply-outbox.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { implementationDigest } from '../packages/runtime/implementation.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { computeOntologyRuntimeId } from '../packages/runtime/runtime-id.js';
import {
  checkFunctionSourceSafety,
  closeSandboxFunctionWorkers,
  stripCommentsPreserveLines,
  verifyFunctionInQuickJsSandbox,
} from '../packages/runtime/sandbox-function-runner.js';
import { resolveUpgradeMigrationMode } from '../scripts/manage-installation.js';
import { fixture, principal } from './platform-fixture.js';

const MINIMAL_WASM = Buffer.from([0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00]);

function customOntology(id = 'CustomOps'): OntologyDocument {
  return {
    id,
    version: '1.0.0',
    interfaceTypes: [],
    functionTypes: [
      {
        apiName: 'ReadSecretNote',
        description: 'Read a test note',
        parameters: {
          type: 'object',
          properties: { note: { type: 'object' } },
          required: ['note'],
          additionalProperties: false,
        },
        returns: { type: 'object' },
      },
    ],
    objectTypes: [
      {
        apiName: 'Note',
        displayName: 'Note',
        description: 'Test note object',
        primaryKey: 'id',
        titleProperty: 'title',
        interfaces: {},
        properties: {
          id: { description: 'ID', required: true, schema: { type: 'string' } },
          title: { description: 'Title', required: true, schema: { type: 'string' } },
        },
      },
    ],
    actionTypes: [
      {
        apiName: 'CreateNote',
        description: 'Create a note',
        parameters: {
          type: 'object',
          properties: {
            id: { type: 'string' },
            title: { type: 'string' },
          },
          required: ['id', 'title'],
          additionalProperties: false,
        },
        objectParameters: {},
        submissionCriteria: [],
        rules: [
          {
            op: 'createObject',
            object: { type: 'Note', id: { parameter: 'id' } },
            properties: {
              id: { parameter: 'id' },
              title: { parameter: 'title' },
            },
          },
        ],
        result: { type: 'Note', id: { parameter: 'id' } },
      },
    ],
    linkTypes: [],
    dataSources: [],
  };
}

async function listenHost(
  t: import('node:test').TestContext,
  f: Awaited<ReturnType<typeof fixture>>,
  ontologyId: string,
  verifyToken: (token: string) => Promise<Principal>,
  options?: Parameters<typeof createHostApp>[6],
  configOverrides?: Record<string, string>,
) {
  const probe = createServer();
  probe.listen(0, '127.0.0.1');
  await once(probe, 'listening');
  const { port } = probe.address() as AddressInfo;
  await new Promise<void>(resolve => probe.close(() => resolve()));

  const publicUrl = `http://127.0.0.1:${port}`;
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    EIGOS_PG_SCHEMA: f.schema,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: 'dev-fallback-token-0123456789abcdef',
    HOST: '127.0.0.1',
    PORT: String(port),
    PUBLIC_URL: publicUrl,
    ...configOverrides,
  });
  const host = createHostApp(
    config,
    f.db,
    { ...f.capabilities, projectTaskResult: v => v },
    ontologyId,
    verifyToken,
    undefined,
    options,
  );
  const server = host.app.listen(port, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => { server.closeAllConnections(); server.close(() => resolve()); }));
  return { baseUrl: publicUrl, host };
}

test('P0 #1 — Sandbox tokenizer defeats comment/template/unicode smuggling and worker QuickJS isolates CPU/OOM without blocking main thread', async t => {
  t.after(() => closeSandboxFunctionWorkers());

  // 1. Comment smuggling via strings & template literals & unicode escapes MUST be caught!
  const commentSmuggle = 'function f(x) { const a = "/*"; process.exit(1); const b = "*/"; return x; }';
  assert.ok(stripCommentsPreserveLines(commentSmuggle).includes('process.exit(1)'));
  assert.ok(checkFunctionSourceSafety(commentSmuggle).length > 0);

  const lineCommentSmuggle = 'function f(x) { const u = "http://"; require("fs"); return x; }';
  assert.ok(checkFunctionSourceSafety(lineCommentSmuggle).length > 0);

  const templateSmuggle = 'function f(x) { const s = `/* ${process.exit(1)} */`; return s; }';
  assert.ok(checkFunctionSourceSafety(templateSmuggle).length > 0);

  const unicodeSmuggle = 'function f(x) { return pr\\u006fcess.env; }';
  assert.ok(checkFunctionSourceSafety(unicodeSmuggle).length > 0);

  const braceUnicodeSmuggle = 'function f(x) { return \\u{65}val("1+1"); }';
  assert.ok(checkFunctionSourceSafety(braceUnicodeSmuggle).length > 0);

  // Regex-after-control-paren and regex-after-statement-block smuggling MUST be caught!
  for (const [label, payload] of [
    ['if-paren-regex', 'function f(){ if (true) /[/*]/; process.exit(1); const b = /[*/]/; return 1; }'],
    ['block-brace-regex', 'function f(){ {} /[/*]/; process.exit(1); const b = /[*/]/; return 1; }'],
    ['while-paren-regex', 'function f(){ while (false) /[/*]/; process.exit(1); const b = /[*/]/; return 1; }'],
    ['for-paren-regex', 'function f(){ for (;;) /[/*]/; process.exit(1); const b = /[*/]/; return 1; }'],
    ['label-block-regex', 'function f(){ L: {} /[/*]/; process.exit(1); const b = /[*/]/; return 1; }'],
    ['arrow-block-regex', 'function f(){ const g = () => {}\n/[/*]/; process.exit(1); const b = /[*/]/; return 1; }'],
  ] as const) {
    assert.ok(
      checkFunctionSourceSafety(payload).length > 0,
      `Regex comment-smuggling (${label}) must be rejected by checkFunctionSourceSafety`,
    );
  }

  // Legitimate comments (including after expr-paren and expr-brace division) are cleanly stripped.
  const legitComment = 'function f(x) { // process input safely\n/* require no external fetch */\nreturn { ok: true, v: (x.v + 1) / 2 }; }';
  assert.equal(checkFunctionSourceSafety(legitComment).length, 0);
  assert.equal(
    checkFunctionSourceSafety('function f(){ return ({ a: 1 } / 2); /* process.exit(1) */ }').length,
    0,
  );

  // 2. Infinite loop runs inside worker_threads QuickJS and times out without starving main thread event loop.
  let mainThreadTicks = 0;
  const tickTimer = setInterval(() => { mainThreadTicks += 1; }, 20);
  const loopRes = await verifyFunctionInQuickJsSandbox({
    name: 'spin',
    kind: 'row_transform',
    language: 'javascript',
    source: 'function spin(x) { while (true) {} }',
    testCases: [{ name: 't1', input: { a: 1 }, expectedOutput: { a: 1 } }],
  });
  clearInterval(tickTimer);
  assert.equal(loopRes.ok, false);
  assert.equal(loopRes.compiled, true);
  assert.match(loopRes.diagnostics[0]!.error, /timed out/i);
  assert.ok(mainThreadTicks >= 3, `Expected main thread to keep ticking during worker loop (ticks=${mainThreadTicks})`);

  // 3. Memory bomb fails cleanly without crashing host.
  const oomRes = await verifyFunctionInQuickJsSandbox({
    name: 'oom',
    kind: 'row_transform',
    language: 'javascript',
    source: 'function oom() { let s = "x".repeat(1024); while (true) { s = s + s; } }',
    testCases: [{ name: 't1', input: {}, expectedOutput: {} }],
  });
  assert.equal(oomRes.ok, false);
  assert.equal(oomRes.compiled, true);

  // 4. Unhandled async rejection inside sandbox fails cleanly without crashing host.
  const rejRes = await verifyFunctionInQuickJsSandbox({
    name: 'rejector',
    kind: 'row_transform',
    language: 'javascript',
    source: 'async function rejector() { Promise.reject(new Error("unhandled-boom")); throw new Error("boom"); }',
    testCases: [{ name: 't1', input: {}, expectedOutput: {} }],
  });
  assert.equal(rejRes.ok, false);
  assert.equal(rejRes.compiled, true);

  // 5. HTTP POST /workbench/aifde/functions/sandbox-test enforces feature gate + ontology:write + edit_definition RBAC.
  const f = await fixture();
  t.after(f.close);

  const editorPrincipal: Principal = { owner: 'user:editor', scopes: ['ontology:read', 'ontology:write'] };
  const writerNoEditDef: Principal = { owner: 'user:writer-no-edit', scopes: ['ontology:read', 'ontology:write'] };
  const readerOnly: Principal = { owner: 'user:reader', scopes: ['ontology:read'] };

  await setGrants(f.db, editorPrincipal.owner, [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
  ]);
  await setGrants(f.db, writerNoEditDef.owner, businessGrants(f.model));
  await setGrants(f.db, readerOnly.owner, businessGrants(f.model));

  const validPayload = {
    name: 'doubleIt',
    language: 'javascript',
    source: 'function doubleIt(row) { return { doubled: row.n * 2 }; }',
    testCases: [{ name: 'c1', input: { n: 21 }, expectedOutput: { doubled: 42 } }],
  };

  // Feature gate disabled -> 403 even for editor
  const disabledSrv = await listenHost(
    t,
    f,
    f.model.document.id,
    async tok => (tok === 'editor' ? editorPrincipal : readerOnly),
    { aiFde: { env: {}, functionSandboxEnabled: false } },
  );
  const disabledRes = await fetch(`${disabledSrv.baseUrl}/workbench/aifde/functions/sandbox-test`, {
    method: 'POST',
    headers: { Authorization: 'Bearer editor', 'Content-Type': 'application/json' },
    body: JSON.stringify(validPayload),
  });
  assert.equal(disabledRes.status, 403);
  assert.equal(((await disabledRes.json()) as { code: string }).code, 'function_sandbox_disabled');

  // Feature gate enabled -> enforces ontology:write AND edit_definition RBAC
  const enabledSrv = await listenHost(
    t,
    f,
    f.model.document.id,
    async tok => {
      if (tok === 'editor') return editorPrincipal;
      if (tok === 'writer-no-edit') return writerNoEditDef;
      if (tok === 'reader') return readerOnly;
      throw new Error('Unauthorized');
    },
    { aiFde: { env: {}, functionSandboxEnabled: true } },
  );

  const readerRes = await fetch(`${enabledSrv.baseUrl}/workbench/aifde/functions/sandbox-test`, {
    method: 'POST',
    headers: { Authorization: 'Bearer reader', 'Content-Type': 'application/json' },
    body: JSON.stringify(validPayload),
  });
  assert.equal(readerRes.status, 403);

  const noEditDefRes = await fetch(`${enabledSrv.baseUrl}/workbench/aifde/functions/sandbox-test`, {
    method: 'POST',
    headers: { Authorization: 'Bearer writer-no-edit', 'Content-Type': 'application/json' },
    body: JSON.stringify(validPayload),
  });
  assert.equal(noEditDefRes.status, 403);

  const editorRes = await fetch(`${enabledSrv.baseUrl}/workbench/aifde/functions/sandbox-test`, {
    method: 'POST',
    headers: { Authorization: 'Bearer editor', 'Content-Type': 'application/json' },
    body: JSON.stringify(validPayload),
  });
  assert.equal(editorRes.status, 200);
  const editorBody = (await editorRes.json()) as { ok: boolean; passedCount: number };
  assert.equal(editorBody.ok, true);
  assert.equal(editorBody.passedCount, 1);
});

test('P0 #3 — Commercial LicenseGate: path normalization, strictEntitlements default, MCP tool gating, quotas & clock rollback', async t => {
  // 1. Path normalization unit checks
  assert.equal(normalizeLicensePath('/WORKBENCH/AIFDE/chat/'), '/workbench/aifde/chat');
  assert.equal(normalizeLicensePath('/ontology/services/register%5Fpipeline/'), '/ontology/services/register_pipeline');
  assert.equal(normalizeLicensePath('/ontology//services/./REGISTER_PIPELINE///'), '/ontology/services/register_pipeline');
  assert.throws(() => normalizeLicensePath('/ontology/%ZZ'), /Invalid percent-encoding/);

  const f = await fixture();
  t.after(f.close);

  const keys = generateLicenseKeyPair('lic-hardening-2026');
  const fp = computeHostFingerprint({
    machineId: 'hardening-node-1',
    hostname: 'gw-hardening',
    platform: 'linux',
    arch: 'x64',
    macAddresses: ['02:11:22:33:44:55'],
  });

  // License OMITS pipelineBuilder/machinery/multiOrg/aiFde -> strictEntitlements defaults to true -> MUST DENY!
  const minimalLicense = issueLicense(
    {
      customer: 'StrictCorp',
      tenantId: 'tenant-strict',
      product: 'mdn-foundry',
      edition: 'enterprise',
      issuedAt: '2026-01-01T00:00:00.000Z',
      notBefore: '2026-01-01T00:00:00.000Z',
      expiresAt: '2026-06-01T00:00:00.000Z',
      gracePeriodHours: 24,
      entitlements: {
        maxOntologies: 1,
        maxNodes: 2,
      },
      binding: { mode: 'strict', machineFingerprint: fp },
    },
    keys.privateKeyPem,
    keys.keyId,
  );

  // 2. Startup maxNodes quota enforcement
  const overNodesGate = createLicenseGate({
    required: true,
    license: minimalLicense,
    publicKey: keys.publicKeyPem,
    machineFingerprint: fp,
    currentNodes: 3,
    now: () => '2026-02-01T00:00:00.000Z',
  });
  assert.throws(
    () => overNodesGate.assertStartupAllowed(),
    (err: unknown) => err instanceof LicenseGateError && err.status === 'quota_exceeded',
  );

  // 3. Monotonic clock-rollback detection
  let wallMs = Date.parse('2026-03-01T00:00:00.000Z');
  let monoMs = 1_000;
  const rollbackGate = createLicenseGate({
    required: true,
    license: minimalLicense,
    publicKey: keys.publicKeyPem,
    machineFingerprint: fp,
    now: () => wallMs,
    monotonicNowMs: () => monoMs,
    clockRollbackToleranceMs: 60_000,
    cacheTtlMs: 5_000,
  });
  assert.equal(rollbackGate.evaluate().status, 'valid');
  // Advance monotonic clock by 1s -> cache hit still valid
  monoMs += 1_000;
  wallMs += 1_000;
  assert.equal(rollbackGate.evaluate().status, 'valid');
  // Roll wall clock backward by 10 hours -> fail-closed clock_rollback!
  monoMs += 10_000;
  wallMs -= 10 * 3600 * 1000;
  const rolled = rollbackGate.evaluate();
  assert.equal(rolled.valid, false);
  assert.equal(rolled.status, 'clock_rollback');
  assert.equal(rolled.reason, 'clock_rollback_detected');

  // 4. HTTP route normalization bypasses + MCP tool dispatch gating + strictEntitlements default true
  const strictGate = createLicenseGate({
    required: true,
    license: minimalLicense,
    publicKey: keys.publicKeyPem,
    machineFingerprint: fp,
    now: () => '2026-02-01T00:00:00.000Z',
  });
  assert.equal(strictGate.strictEntitlements, true);

  const srv = await listenHost(
    t,
    f,
    f.model.document.id,
    async () => principal,
    { licenseGate: strictGate },
  );

  // Encoded/uppercase/trailing-slash paths MUST be blocked!
  for (const [path, expectedFeature] of [
    ['/WORKBENCH/AIFDE/status/', 'aiFde'],
    ['/workbench/aifde%2Fstatus', 'aiFde'],
    ['/ontology/services/REGISTER_PIPELINE/', 'pipelineBuilder'],
    ['/ontology/services/register%5Fpipeline', 'pipelineBuilder'],
    ['/ontology/services/MACHINERY_PROCESSES/', 'machinery'],
    ['/ontology/services/CREATE_ORGANIZATION/', 'multiOrg'],
    ['/ontology/pipeline-uploads/', 'pipelineBuilder'],
  ] as const) {
    const res = await fetch(`${srv.baseUrl}${path}`, {
      method: 'POST',
      headers: { Authorization: 'Bearer dev', 'Content-Type': 'application/json' },
      body: '{}',
    });
    assert.equal(res.status, 403, `Expected 403 on ${path}`);
    const body = (await res.json()) as { code: string; feature: string };
    assert.equal(body.code, 'license_entitlement_denied', `Path ${path} body=${JSON.stringify(body)}`);
    assert.equal(body.feature, expectedFeature);
  }

  // MCP tools/call MUST enforce module entitlements (single and JSON-RPC batch)!
  for (const [toolName, expectedFeature] of [
    ['ontology_register_pipeline', 'pipelineBuilder'],
    ['ontology_machinery_processes', 'machinery'],
    ['ontology_create_organization', 'multiOrg'],
    ['ontology_prepare_evolve_ontology_branch', 'aiFde'],
  ] as const) {
    const res = await fetch(`${srv.baseUrl}/mcp`, {
      method: 'POST',
      headers: {
        Authorization: 'Bearer dev',
        'Content-Type': 'application/json',
        Accept: 'application/json, text/event-stream',
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: '1',
        method: 'tools/call',
        params: { name: toolName, arguments: {} },
      }),
    });
    assert.equal(res.status, 403, `Expected 403 for MCP tool ${toolName}`);
    const body = (await res.json()) as { code: string; feature: string };
    assert.equal(body.code, 'license_entitlement_denied');
    assert.equal(body.feature, expectedFeature);
  }

  // Non-gated MCP call (`describe_ontology`) MUST still work under strictEntitlements!
  const allowedMcp = await fetch(`${srv.baseUrl}/mcp`, {
    method: 'POST',
    headers: {
      Authorization: 'Bearer dev',
      'Content-Type': 'application/json',
      Accept: 'application/json, text/event-stream',
    },
    body: JSON.stringify({
      jsonrpc: '2.0',
      id: '2',
      method: 'tools/call',
      params: { name: 'describe_ontology', arguments: {} },
    }),
  });
  assert.equal(allowedMcp.status, 200);

  // Runtime maxOntologies quota enforcement when dynamic ontology count > maxOntologies
  const overQuotaGate = createLicenseGate({
    required: true,
    license: minimalLicense,
    publicKey: keys.publicKeyPem,
    machineFingerprint: fp,
    now: () => '2026-02-01T00:00:00.000Z',
    quotaProvider: () => ({ ontologies: 2, nodes: 1 }),
  });
  const quotaSrv = await listenHost(
    t,
    f,
    f.model.document.id,
    async () => principal,
    {
      licenseGate: createLicenseGate({
        required: true,
        license: minimalLicense,
        publicKey: keys.publicKeyPem,
        machineFingerprint: fp,
        currentNodes: 3,
        now: () => '2026-02-01T00:00:00.000Z',
      }),
    },
  );
  assert.equal(overQuotaGate.evaluateQuotas({ ontologies: 2 }).allowed, false);
  const overNodesRes = await fetch(`${quotaSrv.baseUrl}/ontology`, {
    headers: { Authorization: 'Bearer dev' },
  });
  assert.equal(overNodesRes.status, 403);
  assert.equal(((await overNodesRes.json()) as { code: string }).code, 'license_quota_exceeded');
});

test('P0 #4 — AI FDE Proxy IDOR isolation (outbox, sessions, proposals, evolve runs) & IPv6 ULA vs DNS hostname fix', async t => {
  // 1. DNS hostnames starting with `fc`/`fd` MUST be allowed; real IPv6 ULA & link-local MUST be blocked!
  assert.equal(parseConfiguredAiFdeUrl('http://fde.internal:8080').error, undefined);
  assert.equal(parseConfiguredAiFdeUrl('https://fc-gateway.internal').error, undefined);
  assert.equal(parseConfiguredAiFdeUrl('https://fd00-prod.example.com').error, undefined);
  assert.ok(parseConfiguredAiFdeUrl('http://[fc00::1]:8080').error);
  assert.ok(parseConfiguredAiFdeUrl('http://[fd12:3456::1]:8080').error);
  assert.ok(parseConfiguredAiFdeUrl('http://[fe80::1]:8080').error);
  assert.ok(parseConfiguredAiFdeUrl('http://169.254.169.254').error);
  assert.ok(parseConfiguredAiFdeUrl('http://[::ffff:169.254.169.254]').error);

  // 2. Cross-user IDOR enforcement with shared FOUNDRY_AIFDE_TOKEN
  const f = await fixture();
  t.after(f.close);

  const alice: Principal = { owner: 'user:alice', scopes: ['ontology:read', 'ontology:write'] };
  const bob: Principal = { owner: 'user:bob', scopes: ['ontology:read', 'ontology:write'] };
  const viewer: Principal = { owner: 'user:viewer', scopes: ['ontology:read'] };

  await setGrants(f.db, alice.owner, [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
  ]);
  await setGrants(f.db, bob.owner, [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
  ]);
  await setGrants(f.db, viewer.owner, businessGrants(f.model));

  const runId = randomUUID();
  const artifact = { kind: 'workshop_view', ontology: f.model.document.id };
  const artifactDigest = computeCanonicalArtifactDigest(artifact);
  const recordedBodies: Array<{ method: string; path: string; body: Record<string, unknown> }> = [];
  const readBodyJson = async (req: IncomingMessage): Promise<Record<string, unknown>> => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    const raw = Buffer.concat(chunks).toString('utf8');
    return raw ? (JSON.parse(raw) as Record<string, unknown>) : {};
  };
  const mockUpstream = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const json = (status: number, body: unknown) => {
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(body));
    };
    if (req.method === 'POST' && url.pathname === '/api/sessions') {
      const body = await readBodyJson(req);
      recordedBodies.push({ method: 'POST', path: url.pathname, body });
      const createdBy = typeof (body.metadata as Record<string, unknown> | undefined)?.created_by === 'string'
        ? String((body.metadata as Record<string, unknown>).created_by)
        : 'user:alice';
      const id = createdBy === 'user:bob' ? 'sess-bob' : 'sess-alice';
      return json(201, { id, created_by: createdBy, mode: 'exploration' });
    }
    if (req.method === 'GET' && url.pathname === '/api/sessions') {
      return json(200, { items: [{ id: 'sess-alice', created_by: 'user:alice', mode: 'exploration' }] });
    }
    if (req.method === 'GET' && url.pathname === '/api/sessions/sess-alice') {
      return json(200, { id: 'sess-alice', created_by: 'user:alice', mode: 'exploration' });
    }
    if (req.method === 'GET' && url.pathname === '/api/sessions/sess-alice/events') {
      return json(200, { events: [{ seq: 1, text: 'secret alice message' }] });
    }
    if (req.method === 'POST' && url.pathname === '/api/sessions/sess-alice/messages') {
      return json(200, { ok: true });
    }
    if (req.method === 'POST' && url.pathname === '/api/fde/proposals') {
      const body = await readBodyJson(req);
      recordedBodies.push({ method: 'POST', path: url.pathname, body });
      return json(200, { id: 'prop-bob', status: 'draft', created_by: 'user:bob' });
    }
    if (req.method === 'GET' && url.pathname === '/api/fde/proposals/prop-alice') {
      return json(200, {
        id: 'prop-alice',
        status: 'approved',
        created_by: 'user:alice',
        approved_by: 'user:reviewer',
        artifact,
        artifact_digest: artifactDigest,
      });
    }
    if (req.method === 'POST' && url.pathname === '/api/fde/proposals/prop-alice/cancel') {
      return json(200, { ok: true });
    }
    if (req.method === 'POST' && url.pathname === '/api/fde/proposals/prop-alice/verify-apply') {
      return json(200, { ok: true });
    }
    if (req.method === 'GET' && url.pathname === '/api/evolve/runs') {
      return json(200, {
        runs: [{ id: runId, created_by: 'user:alice', target: { target_ontology: f.model.document.id } }],
      });
    }
    if (req.method === 'GET' && url.pathname === `/api/evolve/runs/${runId}`) {
      return json(200, {
        run: {
          id: runId,
          created_by: 'user:alice',
          target: { target_ontology: f.model.document.id },
        },
      });
    }
    if (req.method === 'GET' && url.pathname === `/api/evolve/runs/${runId}/graph`) {
      return json(200, { nodes: [], edges: [] });
    }
    if (req.method === 'POST' && url.pathname === `/api/evolve/runs/${runId}/execute`) {
      return json(200, { ok: true });
    }
    if (req.method === 'POST' && url.pathname === '/api/fde/proposals/prop-outbox-alice/apply-receipt') {
      return json(200, {
        id: 'prop-outbox-alice',
        status: 'applied',
        execution_receipt: {
          outcome: 'applied',
          digest_verified: true,
          artifact_digest: artifactDigest,
          expected_artifact_digest: artifactDigest,
          result: { ok: true },
        },
      });
    }
    return json(404, { error: 'not found' });
  });
  mockUpstream.listen(0, '127.0.0.1');
  await once(mockUpstream, 'listening');
  t.after(() => new Promise<void>(resolve => { mockUpstream.closeAllConnections(); mockUpstream.close(() => resolve()); }));
  const upstreamUrl = `http://127.0.0.1:${(mockUpstream.address() as AddressInfo).port}`;

  const outbox = new InMemoryAiFdeApplyOutboxStore();
  await outbox.recordApplied({
    proposalId: 'prop-outbox-alice',
    artifactDigest,
    artifactKind: 'workshop_view',
    appliedBy: alice.owner,
    applyResult: { ok: true },
    receiptPayload: { outcome: 'applied', artifact_digest: artifactDigest, result: { ok: true } },
  });

  const srv = await listenHost(
    t,
    f,
    f.model.document.id,
    async tok => {
      if (tok === 'alice') return alice;
      if (tok === 'bob') return bob;
      if (tok === 'viewer') return viewer;
      throw new Error('Unauthorized');
    },
    {
      aiFde: {
        baseUrl: upstreamUrl,
        token: 'shared-operator-service-token',
        outboxStore: outbox,
        outboxReconcileIntervalMs: 0,
      },
    },
  );

  // Outbox isolation: Bob sees 0 of Alice's rows, cannot request all_owners, viewer gets 403 on reconcile
  const bobOutbox = await fetch(`${srv.baseUrl}/workbench/aifde/apply-outbox`, {
    headers: { Authorization: 'Bearer bob' },
  });
  assert.equal(bobOutbox.status, 200);
  const bobOutboxBody = (await bobOutbox.json()) as { pendingCount: number; items: unknown[] };
  assert.equal(bobOutboxBody.pendingCount, 0);
  assert.equal(bobOutboxBody.items.length, 0);

  const bobAllOutbox = await fetch(`${srv.baseUrl}/workbench/aifde/apply-outbox?all_owners=true`, {
    headers: { Authorization: 'Bearer bob' },
  });
  assert.equal(bobAllOutbox.status, 403);

  const viewerReconcile = await fetch(`${srv.baseUrl}/workbench/aifde/apply-outbox/reconcile`, {
    method: 'POST',
    headers: { Authorization: 'Bearer viewer', 'Content-Type': 'application/json' },
    body: '{}',
  });
  assert.equal(viewerReconcile.status, 403);

  const bobReconcile = await fetch(`${srv.baseUrl}/workbench/aifde/apply-outbox/reconcile`, {
    method: 'POST',
    headers: { Authorization: 'Bearer bob', 'Content-Type': 'application/json' },
    body: JSON.stringify({ dueOnly: false }),
  });
  assert.equal(bobReconcile.status, 200);
  assert.equal(((await bobReconcile.json()) as { attempted: number }).attempted, 0);

  // Alice CAN inspect and reconcile her own outbox entry
  const aliceOutbox = await fetch(`${srv.baseUrl}/workbench/aifde/apply-outbox`, {
    headers: { Authorization: 'Bearer alice' },
  });
  assert.equal(aliceOutbox.status, 200);
  assert.equal(((await aliceOutbox.json()) as { pendingCount: number }).pendingCount, 1);

  // Session IDOR: Alice creates/reads/posts; Bob gets 403 on GET, events, and messages!
  const createSess = await fetch(`${srv.baseUrl}/workbench/aifde/sessions`, {
    method: 'POST',
    headers: { Authorization: 'Bearer alice', 'Content-Type': 'application/json' },
    body: JSON.stringify({ mode: 'exploration' }),
  });
  assert.equal(createSess.status, 201);

  for (const [method, path, body] of [
    ['GET', '/workbench/aifde/sessions/sess-alice', undefined],
    ['GET', '/workbench/aifde/sessions/sess-alice/events', undefined],
    ['POST', '/workbench/aifde/sessions/sess-alice/messages', { message: 'hijack' }],
    ['GET', '/workbench/aifde/proposals/prop-alice', undefined],
    ['POST', '/workbench/aifde/proposals/prop-alice/cancel', {}],
    ['POST', '/workbench/aifde/proposals/prop-alice/verify-apply', {}],
    ['GET', `/workbench/aifde/evolve/runs/${runId}`, undefined],
    ['GET', `/workbench/aifde/evolve/runs/${runId}/graph`, undefined],
    ['POST', `/workbench/aifde/evolve/runs/${runId}/execute`, {}],
  ] as const) {
    const bobRes = await fetch(`${srv.baseUrl}${path}`, {
      method,
      headers: {
        Authorization: 'Bearer bob',
        ...(body !== undefined ? { 'Content-Type': 'application/json' } : {}),
      },
      ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
    });
    assert.equal(bobRes.status, 403, `Bob must receive 403 on ${method} ${path}`);

    const aliceRes = await fetch(`${srv.baseUrl}${path}`, {
      method,
      headers: {
        Authorization: 'Bearer alice',
        ...(body !== undefined ? { 'Content-Type': 'application/json' } : {}),
      },
      ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
    });
    assert.equal(aliceRes.status, 200, `Alice must receive 200 on ${method} ${path}`);
  }

  // Unverified fake X-Reviewer-Authorization MUST NEVER bypass IDOR on operator-token routes!
  for (const [method, path, body] of [
    ['GET', '/workbench/aifde/sessions/sess-alice', undefined],
    ['GET', '/workbench/aifde/sessions/sess-alice/events', undefined],
    ['POST', '/workbench/aifde/sessions/sess-alice/messages', { message: 'fake-reviewer-hijack' }],
    ['POST', '/workbench/aifde/proposals/prop-alice/verify-apply', {}],
    ['POST', '/workbench/aifde/proposals/prop-alice/apply', { expectedArtifactDigest: artifactDigest }],
    ['POST', '/workbench/aifde/proposals/prop-outbox-alice/apply', { expectedArtifactDigest: artifactDigest }],
    ['GET', `/workbench/aifde/evolve/runs/${runId}`, undefined],
    ['GET', `/workbench/aifde/evolve/runs/${runId}/graph`, undefined],
    ['POST', `/workbench/aifde/evolve/runs/${runId}/execute`, {}],
  ] as const) {
    const fakeReviewerRes = await fetch(`${srv.baseUrl}${path}`, {
      method,
      headers: {
        Authorization: 'Bearer bob',
        'X-Reviewer-Authorization': 'Bearer totally-fake-unverified-reviewer-token',
        ...(body !== undefined ? { 'Content-Type': 'application/json' } : {}),
      },
      ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
    });
    assert.equal(
      fakeReviewerRes.status,
      403,
      `Fake X-Reviewer-Authorization must receive 403 on ${method} ${path}`,
    );
  }

  // List routes with fake X-Reviewer-Authorization MUST still filter out Alice's resources!
  const fakeSessList = await fetch(`${srv.baseUrl}/workbench/aifde/sessions`, {
    headers: {
      Authorization: 'Bearer bob',
      'X-Reviewer-Authorization': 'Bearer totally-fake-unverified-reviewer-token',
    },
  });
  assert.equal(fakeSessList.status, 200);
  assert.equal(((await fakeSessList.json()) as { items: unknown[] }).items.length, 0);

  const fakeRunsList = await fetch(`${srv.baseUrl}/workbench/aifde/evolve/runs`, {
    headers: {
      Authorization: 'Bearer bob',
      'X-Reviewer-Authorization': 'Bearer totally-fake-unverified-reviewer-token',
    },
  });
  assert.equal(fakeRunsList.status, 200);
  assert.equal(((await fakeRunsList.json()) as { runs: unknown[] }).runs.length, 0);

  // Spoofed metadata.created_by / owner / foundry_actor on POST /sessions & POST /proposals MUST be overwritten!
  const spoofSessRes = await fetch(`${srv.baseUrl}/workbench/aifde/sessions`, {
    method: 'POST',
    headers: { Authorization: 'Bearer bob', 'Content-Type': 'application/json' },
    body: JSON.stringify({
      mode: 'exploration',
      metadata: { created_by: 'user:alice', owner: 'user:alice', foundry_actor: 'user:alice' },
    }),
  });
  assert.equal(spoofSessRes.status, 201);
  const forwardedSess = recordedBodies.filter(r => r.path === '/api/sessions').at(-1)?.body;
  assert.equal((forwardedSess?.metadata as Record<string, unknown>)?.created_by, 'user:bob');
  assert.equal((forwardedSess?.metadata as Record<string, unknown>)?.owner, undefined);
  assert.equal((forwardedSess?.metadata as Record<string, unknown>)?.foundry_actor, undefined);

  const spoofPropRes = await fetch(`${srv.baseUrl}/workbench/aifde/proposals`, {
    method: 'POST',
    headers: { Authorization: 'Bearer bob', 'Content-Type': 'application/json' },
    body: JSON.stringify({
      title: 'spoof attempt',
      goal: 'test',
      metadata: { created_by: 'user:alice', owner: 'user:alice', foundry_actor: 'user:alice' },
    }),
  });
  assert.equal(spoofPropRes.status, 200);
  const forwardedProp = recordedBodies.filter(r => r.path === '/api/fde/proposals').at(-1)?.body;
  assert.equal((forwardedProp?.metadata as Record<string, unknown>)?.created_by, 'user:bob');
  assert.equal((forwardedProp?.metadata as Record<string, unknown>)?.owner, undefined);
  assert.equal((forwardedProp?.metadata as Record<string, unknown>)?.foundry_actor, undefined);
});

test('P1 #6 — A2A ontology:read on memberAction read.function, ontology-agnostic MCP, /health provenance, and upgrade --online', async t => {
  // 1. CLI upgrade mode parser (`scripts/manage-installation.ts`)
  assert.equal(resolveUpgradeMigrationMode([], {}), 'maintenance');
  assert.equal(resolveUpgradeMigrationMode(['--online'], {}), 'online');
  assert.equal(resolveUpgradeMigrationMode(['--mode=online'], {}), 'online');
  assert.equal(resolveUpgradeMigrationMode([], { MDN_MIGRATION_MODE: 'online' }), 'online');
  assert.equal(resolveUpgradeMigrationMode(['--maintenance'], { MDN_MIGRATION_MODE: 'online' }), 'maintenance');
  assert.throws(() => resolveUpgradeMigrationMode(['--mode=bogus'], {}), /Unsupported upgrade mode/);
  assert.throws(() => resolveUpgradeMigrationMode([], { MDN_MIGRATION_MODE: 'bogus' }), /Invalid MDN_MIGRATION_MODE/);

  // 2. Host with non-Eigos primary ontology + solution-bound per-ontology runtimeId
  const f = await fixture();
  t.after(f.close);

  const doc = customOntology('CustomOps');
  const model = new Ontology(doc);
  const runtime = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([['ReadSecretNote', async () => ({ secret: true })]]),
  );
  const metadata = new Metadata(f.db, doc.id);
  const customAdmin: Principal = { owner: 'custom-admin', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] };
  const writeOnly: Principal = { owner: 'custom-write-only', scopes: ['ontology:write', 'tasks:write', 'tasks:read'] };
  const operatorNoOntoRead: Principal = { owner: 'custom-operator', clientId: 'op-client', scopes: ['tasks:read'] };

  await setGrants(f.db, customAdmin.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  await setGrants(f.db, writeOnly.owner, businessGrants(model));
  await setGrants(f.db, operatorNoOntoRead.owner, [{ resource: doc.id, permission: 'view_definition' }]);

  // Register a solution-bound runtimeId distinct from core implementationDigest() BEFORE publishing
  const solutionImplSha = 'b'.repeat(64);
  const solutionRuntimeId = computeOntologyRuntimeId(implementationDigest(), solutionImplSha);
  f.db.setOntologyRuntimeId(doc.id, solutionRuntimeId);

  const published = await metadata.publish(doc, runtime, await Access.load(f.db, customAdmin));

  // Seed applied_component_packages overlay row to verify genuine live /health readback
  await f.db.query(
    `CREATE TABLE IF NOT EXISTS ${f.db.schema}.applied_component_packages (
       ontology text NOT NULL,
       kind text NOT NULL,
       product text NOT NULL,
       version text NOT NULL,
       package_digest text NOT NULL,
       archive_digest text,
       active_release text NOT NULL,
       previous_release text,
       manifest jsonb NOT NULL,
       applied_by text NOT NULL,
       applied_at timestamptz NOT NULL DEFAULT now(),
       PRIMARY KEY (ontology, kind, product)
     )`,
  );
  const overlayArchiveDigest = 'c'.repeat(64);
  const overlayConfigDigest = 'd'.repeat(64);
  await f.db.query(
    `INSERT INTO ${f.db.schema}.applied_component_packages(
       ontology, kind, product, version, package_digest, archive_digest, active_release, manifest, applied_by
     ) VALUES ($1, 'overlay', 'custom-overlay', '1.0.0', $2, $3, $4, $5::jsonb, $6)`,
    [
      doc.id,
      'e'.repeat(64),
      overlayArchiveDigest,
      published.release,
      JSON.stringify({ overlayConfigDigest, overlay: { k: 'v' } }),
      customAdmin.owner,
    ],
  );

  const probe = createServer();
  probe.listen(0, '127.0.0.1');
  await once(probe, 'listening');
  const { port } = probe.address() as AddressInfo;
  await new Promise<void>(resolve => probe.close(() => resolve()));

  const publicUrl = `http://127.0.0.1:${port}`;
  const snapDir = await mkdtemp(join(tmpdir(), 'foundry-gw-allowlist-'));
  t.after(() => rm(snapDir, { recursive: true, force: true }));
  const prevSecretAllowlist = process.env.FOUNDRY_DATA_CONNECTION_SECRET_ALLOWLIST;
  process.env.FOUNDRY_DATA_CONNECTION_SECRET_ALLOWLIST = 'CustomOps:env-allow-secret';
  t.after(() => {
    if (prevSecretAllowlist === undefined) delete process.env.FOUNDRY_DATA_CONNECTION_SECRET_ALLOWLIST;
    else process.env.FOUNDRY_DATA_CONNECTION_SECRET_ALLOWLIST = prevSecretAllowlist;
  });

  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    EIGOS_PG_SCHEMA: f.schema,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: 'dev-custom-token-0123456789abcdef',
    EIGOS_PIPELINE_SNAPSHOT_DIR: snapDir,
    HOST: '127.0.0.1',
    PORT: String(port),
    PUBLIC_URL: publicUrl,
  });
  const host = createHostApp(
    config,
    f.db,
    { ...runtime, projectTaskResult: v => v },
    doc.id,
    async tok => {
      if (tok === 'admin') return customAdmin;
      if (tok === 'write-only') return writeOnly;
      if (tok === 'operator') return operatorNoOntoRead;
      throw new Error('Unauthorized');
    },
  );
  const server = host.app.listen(port, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => { server.closeAllConnections(); server.close(() => resolve()); }));

  // 3. GET /health exposes foundryVersion, distinct engineCoreDigest vs implementationDigest, and overlay metadata
  const healthRes = await fetch(`${publicUrl}/health`);
  assert.equal(healthRes.status, 200);
  const health = (await healthRes.json()) as Record<string, unknown>;
  assert.equal(health.status, 'ok');
  assert.equal(health.foundryVersion, foundryEngineVersion());
  assert.equal(health.engineCoreDigest, implementationDigest());
  assert.equal(health.implementationDigest, solutionRuntimeId);
  assert.notEqual(health.engineCoreDigest, health.implementationDigest);
  assert.equal(health.ontologyRelease, published.release);
  assert.equal(health.definitionDigest, published.digest);
  assert.equal(health.overlayDigest, overlayArchiveDigest);
  assert.equal(health.overlayConfigDigest, overlayConfigDigest);
  assert.ok(Array.isArray(health.appliedComponents) && health.appliedComponents.length === 1);

  // 3b. GET /health reads manifest._evolveProvenance & manifest._overlayDigest (persisted by component-packages.ts)
  const explicitOverlayDigest = 'f'.repeat(64);
  const evolveCandidateDigest = '9'.repeat(64);
  const evolveProvenance = {
    candidate_digest: evolveCandidateDigest,
    proposal_id: 'prop-evolve-90',
    eval_run_id: 'eval-evolve-90',
    delivery_mode: 'component_overlay',
  };
  await f.db.query(
    `UPDATE ${f.db.schema}.applied_component_packages
     SET manifest = $1::jsonb
     WHERE ontology = $2 AND kind = 'overlay' AND product = 'custom-overlay'`,
    [
      JSON.stringify({
        overlayConfigDigest,
        _overlayDigest: explicitOverlayDigest,
        _evolveProvenance: evolveProvenance,
        overlay: { k: 'v' },
      }),
      doc.id,
    ],
  );
  const healthProvRes = await fetch(`${publicUrl}/health`);
  assert.equal(healthProvRes.status, 200);
  const healthProv = (await healthProvRes.json()) as Record<string, unknown>;
  assert.equal(healthProv.activeCandidateDigest, evolveCandidateDigest);
  assert.equal(healthProv.active_candidate_digest, evolveCandidateDigest);
  assert.equal(healthProv.activeProposalId, 'prop-evolve-90');
  assert.equal(healthProv.activeEvalRunId, 'eval-evolve-90');
  assert.equal(healthProv.overlayDigest, explicitOverlayDigest);
  const comp0 = (healthProv.appliedComponents as Array<Record<string, unknown>>)[0]!;
  assert.equal(comp0.overlayDigest, explicitOverlayDigest);
  assert.deepEqual(comp0.evolve_provenance, evolveProvenance);

  // 4. A2A memberAction with read.function MUST reject caller lacking ontology:read!
  const makeA2aPayload = (messageId: string) => ({
    jsonrpc: '2.0',
    id: messageId,
    method: 'SendMessage',
    params: {
      message: {
        messageId,
        role: 'ROLE_USER',
        parts: [
          {
            data: {
              action: { action: 'CreateNote', input: { id: 'n-' + messageId, title: 'hi' } },
              read: { function: 'ReadSecretNote', resultParameter: 'note', input: {} },
            },
          },
        ],
      },
    },
  });
  const a2aDenied = await fetch(`${publicUrl}/a2a`, {
    method: 'POST',
    headers: { Authorization: 'Bearer write-only', 'Content-Type': 'application/json', 'a2a-version': '1.0' },
    body: JSON.stringify(makeA2aPayload('a2a-denied-' + randomUUID())),
  });
  const a2aDeniedJson = (await a2aDenied.json()) as { error?: { code?: number; message?: string } };
  assert.ok(a2aDeniedJson.error, `Expected A2A error without ontology:read, got ${JSON.stringify(a2aDeniedJson)}`);
  assert.match(String(a2aDeniedJson.error?.message ?? ''), /ontology:read/i);

  const a2aAllowed = await fetch(`${publicUrl}/a2a`, {
    method: 'POST',
    headers: { Authorization: 'Bearer admin', 'Content-Type': 'application/json', 'a2a-version': '1.0' },
    body: JSON.stringify(makeA2aPayload('a2a-allowed-' + randomUUID())),
  });
  const a2aAllowedJson = (await a2aAllowed.json()) as { result?: { task?: { id?: string } }; error?: unknown };
  assert.equal(a2aAllowedJson.error, undefined, `Expected A2A success with ontology:read+write: ${JSON.stringify(a2aAllowedJson)}`);
  assert.ok(a2aAllowedJson.result?.task?.id);

  // 5. Cross-ontology query() preserves task.input.classification (does not lose it when reloading Access for task's ontology)
  await setGrants(f.db, customAdmin.owner, [
    ...businessGrants(model),
    ...businessGrants(f.model),
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  const crossTask = await host.tasks.submit(
    customAdmin,
    {
      requestId: 'cross-onto-task-' + randomUUID(),
      message: 'Cross-ontology classified query',
      classification: { sensitivity: 'RESTRICTED', compartments: ['TOP_SECRET_LAB'] },
    },
    { ontologyId: f.model.document.id },
  );
  let observedOnCrossQuery: ReturnType<Access['exportedClassification']> | undefined;
  const origQuery = Objects.prototype.query;
  Objects.prototype.query = function (this: Objects, ...args: Parameters<Objects['query']>) {
    observedOnCrossQuery = (this as unknown as { access: Access }).access.exportedClassification();
    return origQuery.apply(this, args);
  };
  try {
    const crossQueryRes = await fetch(`${publicUrl}/ontology/query`, {
      method: 'POST',
      headers: { Authorization: 'Bearer admin', 'Content-Type': 'application/json' },
      body: JSON.stringify({ taskId: crossTask.id, query: { type: 'TestRecord' } }),
    });
    assert.equal(crossQueryRes.status, 200);
  } finally {
    Objects.prototype.query = origQuery;
  }
  assert.equal(observedOnCrossQuery?.sensitivity, 'RESTRICTED');
  assert.deepEqual(observedOnCrossQuery?.compartments, ['TOP_SECRET_LAB']);

  // 6. Ontology-agnostic MCP: describe_ontology works for CustomOps without hardcoded Eigos
  const mcpDescribe = await fetch(`${publicUrl}/mcp`, {
    method: 'POST',
    headers: {
      Authorization: 'Bearer admin',
      'Content-Type': 'application/json',
      Accept: 'application/json, text/event-stream',
    },
    body: JSON.stringify({
      jsonrpc: '2.0',
      id: '3',
      method: 'tools/call',
      params: { name: 'describe_ontology', arguments: { ontology: 'CustomOps' } },
    }),
  });
  assert.equal(mcpDescribe.status, 200);
  const mcpDescribeBody = (await mcpDescribe.json()) as { result?: { isError?: boolean; content?: Array<{ text: string }> } };
  assert.notEqual(mcpDescribeBody.result?.isError, true);
  assert.match(mcpDescribeBody.result?.content?.[0]?.text ?? '', /CustomOps|Note/);

  // 7. Gateway createHostApp forwards FOUNDRY_DATA_CONNECTION_SECRET_ALLOWLIST into configuredDataConnectionOptions
  const allowedConnRes = await fetch(`${publicUrl}/ontology/services/register_data_connection`, {
    method: 'POST',
    headers: { Authorization: 'Bearer admin', 'Content-Type': 'application/json' },
    body: JSON.stringify({
      _ontology: 'CustomOps',
      name: 'env-allowlisted-http',
      kind: 'http_json',
      secretRef: 'env-allow-secret',
      config: { url: 'https://93.184.216.34/items' },
    }),
  });
  assert.equal(allowedConnRes.status, 200);

  const deniedConnRes = await fetch(`${publicUrl}/ontology/services/register_data_connection`, {
    method: 'POST',
    headers: { Authorization: 'Bearer admin', 'Content-Type': 'application/json' },
    body: JSON.stringify({
      _ontology: 'CustomOps',
      name: 'env-denied-http',
      kind: 'http_json',
      secretRef: 'unlisted-secret',
      config: { url: 'https://93.184.216.34/items' },
    }),
  });
  assert.equal(deniedConnRes.status, 403);
});

test('P2 #10 — Gateway sealed commercial solution (.mdn-sealed) loads strictly in memory and fails closed without keys', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'mdn-sealed-gw-'));
  t.after(() => rm(dir, { recursive: true, force: true }));

  const publisher = generatePublisherKeyPair('pub-gw-2026');
  const recipient = generateRecipientKeyPair('site-gw-1');
  const doc = customOntology('SealedCommercialOps');
  const model = new Ontology(doc);

  const sealed = sealCommercialSolution(
    {
      definition: {
        format: 'eigos-ontology-package-v1',
        ontology: doc.id,
        version: doc.version,
        digest: model.digest,
        document: doc,
      },
      wasmComponents: [{ name: 'scorer', bytes: MINIMAL_WASM }],
      metadata: { edition: 'enterprise' },
    },
    {
      product: 'mdn-foundry-solution',
      version: '1.0.0',
      customer: 'SealedCorp',
      tenantId: 'tenant-sealed',
      publisherKeyId: publisher.keyId,
      publisherPrivateKeyPem: publisher.privateKeyPem,
      recipientId: recipient.recipientId,
      recipientPublicKeyPem: recipient.publicKeyPem,
    },
  );

  const sealedPath = join(dir, 'sealed-ops.mdn-sealed');
  await writeFile(sealedPath, sealed.bundle);
  assert.equal(isSealedSolutionPath(sealedPath), true);

  // Fail closed when keys are missing
  await assert.rejects(
    loadSealedCommercialInstallation(sealedPath, {}),
    (err: unknown) => err instanceof BundleCryptoError && err.code === 'MISSING_PUBLISHER_KEY',
  );
  await assert.rejects(
    loadSealedCommercialInstallation(sealedPath, {
      FOUNDRY_SEALED_PUBLISHER_PUBLIC_KEY: publisher.publicKeyPem,
    }),
    (err: unknown) => err instanceof BundleCryptoError && err.code === 'MISSING_DECRYPTION_KEY',
  );

  // Unseal strictly in memory via resolveGatewayInstallation using FOUNDRY_SEALED_SOLUTION_PATH
  const resolved = await resolveGatewayInstallation(undefined, {
    FOUNDRY_SEALED_SOLUTION_PATH: sealedPath,
    FOUNDRY_SEALED_PUBLISHER_KEYRING: JSON.stringify({ keys: { [publisher.keyId]: publisher.publicKeyPem } }),
    FOUNDRY_SEALED_RECIPIENT_PRIVATE_KEY: recipient.privateKeyPem,
    FOUNDRY_SEALED_EXPECTED_CUSTOMER: 'SealedCorp',
  });
  assert.equal(resolved.installation.model.document.id, 'SealedCommercialOps');
  assert.equal(resolved.installation.expectedDefinition, model.digest);
  assert.equal(resolved.sealed?.wasmComponents.size, 1);
  assert.equal(
    resolved.sealed?.wasmComponents.get('scorer')?.sha256,
    createHash('sha256').update(MINIMAL_WASM).digest('hex'),
  );
  // Zero plaintext files written to disk!
  const entries = await readdir(dir);
  assert.deepEqual(entries, ['sealed-ops.mdn-sealed']);
});
