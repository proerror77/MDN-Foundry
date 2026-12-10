import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { mkdirSync, readFileSync } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import { chromium } from 'playwright-core';
import { createHostApp } from '../apps/gateway/host.js';
import {
  canonicalizeArtifactJson,
  computeCanonicalArtifactDigest,
  type WorkbenchAiFdeProxyOptions,
} from '../apps/gateway/workbench-aifde-proxy.js';
import { readConfig } from '../packages/core/config.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { fixture } from './platform-fixture.js';

function applyLabOntology(): OntologyDocument {
  return {
    id: 'AiFdeApplyLab',
    version: '1',
    interfaceTypes: [],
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
    typeGroups: [
      {
        apiName: 'Commercial',
        displayName: '商业与客户',
        description: '客户与商机对象',
        objectTypes: ['Account', 'CustomerDeal'],
      },
    ],
    objectTypes: [
      {
        apiName: 'Account',
        displayName: '客户企业',
        description: '企业客户主数据',
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {},
        properties: {
          id: { description: '客户编号', required: true, schema: { type: 'string' } },
          name: { description: '客户名称', required: true, schema: { type: 'string' } },
          tier: { description: '等级', required: false, schema: { type: 'string' } },
        },
      },
      {
        apiName: 'CustomerDeal',
        displayName: '客户商机',
        description: '企业销售商机对象',
        primaryKey: 'dealId',
        titleProperty: 'customerName',
        interfaces: {},
        properties: {
          dealId: { description: '商机编号', required: true, schema: { type: 'string' } },
          customerName: { description: '客户名称', required: true, schema: { type: 'string' } },
          status: { description: '商机阶段', required: true, schema: { type: 'string' } },
          dealAmount: { description: '商机金额', required: true, schema: { type: 'number' } },
        },
      },
    ],
    linkTypes: [
      {
        apiName: 'AccountHasDeal',
        description: '客户关联商机',
        from: { type: 'Account', name: 'deals', cardinality: 'many' },
        to: { type: 'CustomerDeal', name: 'account', cardinality: 'one' },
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
        },
      },
    ],
  };
}

function samplePipelineSpec(name = 'deals-q4-etl', version = '1.0.0') {
  return {
    name,
    version,
    targetDatasource: 'CustomerDealFeed',
    definition: {
      fullSyncBehavior: 'upsert',
      primaryInput: 'raw',
      inputs: [{ alias: 'raw', connectionName: 'staged_upload_source' }],
      steps: [
        {
          id: 'normalize_status',
          kind: 'normalize',
          rules: [
            { field: 'status', trim: true, lowercase: true },
            { field: 'customerName', trim: true, unicodeNfc: true },
          ],
        },
        {
          id: 'map_deals_clean',
          kind: 'map_fields',
          dropUnmapped: true,
          mappings: [
            { targetField: 'dealId', sourceField: 'dealId', trim: true },
            { targetField: 'customerName', sourceField: 'customerName', trim: true },
            { targetField: 'status', sourceField: 'status', trim: true },
            { targetField: 'dealAmount', sourceField: 'dealAmount', trim: true, cast: 'number' },
          ],
        },
        {
          id: 'dedup_deals',
          kind: 'deduplicate',
          keys: ['dealId'],
          onDuplicate: 'merge_into_winner',
          reason: 'batch_deduplicated',
        },
      ],
      expectations: [
        { name: 'deal-pk', kind: 'primary_key', field: 'dealId', onFailure: 'quarantine_row' },
        {
          name: 'status-enum-lower',
          kind: 'enum_in',
          field: 'status',
          values: ['open', 'proposal', 'negotiation', 'won'],
          onFailure: 'quarantine_row',
        },
        { name: 'amount-positive', kind: 'range', field: 'dealAmount', min: 1, onFailure: 'quarantine_row' },
      ],
    },
  };
}

interface RecordedReceiptCall {
  proposalId: string;
  endpoint: 'apply-receipt' | 'continue';
  body: Record<string, unknown>;
  authorization?: string;
}

async function startGovernedMockMdnAgents(
  t: import('node:test').TestContext,
  opts: { supportApplyReceiptEndpoint?: boolean; reviewerToken?: string } = {},
) {
  const supportApplyReceipt = opts.supportApplyReceiptEndpoint !== false;
  const reviewerToken = opts.reviewerToken ?? 'mdn-agents-p1-reviewer-token';
  const proposals = new Map<string, Record<string, unknown>>();
  const artifactJsonById = new Map<string, string>();
  const receiptCalls: RecordedReceiptCall[] = [];

  const readJson = async (req: IncomingMessage): Promise<Record<string, unknown> | undefined> => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) {
      chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    }
    if (!chunks.length) return undefined;
    try {
      return JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown>;
    } catch {
      return undefined;
    }
  };

  const sendJson = (res: ServerResponse, status: number, payload: unknown) => {
    res.writeHead(status, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(payload));
  };

  const server = createServer(async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const auth = typeof req.headers.authorization === 'string' ? req.headers.authorization : undefined;

    if (req.method === 'GET' && url.pathname === '/healthz') {
      sendJson(res, 200, { status: 'ok', service: 'mdn-agents-p1-mock' });
      return;
    }
    if (req.method === 'GET' && url.pathname === '/api/providers') {
      sendJson(res, 200, [{ id: 'prov-1', name: 'DeepSeek' }]);
      return;
    }
    if (req.method === 'GET' && url.pathname === '/api/fde/modes') {
      sendJson(res, 404, { error: 'use builtin' });
      return;
    }
    if (req.method === 'GET' && url.pathname === '/api/fde/proposals') {
      const statusFilter = url.searchParams.get('status');
      const items = [...proposals.values()].filter((p) => !statusFilter || p.status === statusFilter);
      sendJson(res, 200, items);
      return;
    }

    const detailMatch = /^\/api\/fde\/proposals\/([A-Za-z0-9_-]+)$/.exec(url.pathname);
    if (req.method === 'GET' && detailMatch) {
      const prop = proposals.get(detailMatch[1]!);
      if (!prop) {
        sendJson(res, 404, { error: 'proposal not found' });
        return;
      }
      const artifactJson = artifactJsonById.get(detailMatch[1]!);
      if (artifactJson !== undefined) {
        const { artifact: _, ...metadata } = prop;
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(`${JSON.stringify(metadata).slice(0, -1)},"artifact":${artifactJson}}`);
      } else {
        sendJson(res, 200, prop);
      }
      return;
    }

    const approveMatch = /^\/api\/fde\/proposals\/([A-Za-z0-9_-]+)\/approve$/.exec(url.pathname);
    if (req.method === 'POST' && approveMatch) {
      const prop = proposals.get(approveMatch[1]!);
      if (!prop) {
        sendJson(res, 404, { error: 'proposal not found' });
        return;
      }
      if (auth !== `Bearer ${reviewerToken}`) {
        sendJson(res, 403, { error: 'four-eyes violation: distinct reviewer required' });
        return;
      }
      const body = (await readJson(req)) ?? {};
      prop.status = 'approved';
      prop.approved_by = 'reviewer@mdn.local';
      prop.viewer_can_approve = false;
      const history = Array.isArray(prop.audit_history) ? prop.audit_history : [];
      history.push({
        id: `aud-approve-${Date.now()}`,
        action: 'fde.proposal_approved',
        actor_type: 'reviewer',
        comment: body.comment ?? '',
      });
      prop.audit_history = history;
      sendJson(res, 200, prop);
      return;
    }

    const receiptMatch = /^\/api\/fde\/proposals\/([A-Za-z0-9_-]+)\/apply-receipt$/.exec(url.pathname);
    if (req.method === 'POST' && receiptMatch) {
      if (!supportApplyReceipt) {
        sendJson(res, 404, { error: 'apply-receipt not deployed yet' });
        return;
      }
      const id = receiptMatch[1]!;
      const prop = proposals.get(id);
      if (!prop) {
        sendJson(res, 404, { error: 'proposal not found' });
        return;
      }
      const body = (await readJson(req)) ?? {};
      receiptCalls.push({ proposalId: id, endpoint: 'apply-receipt', body, authorization: auth });
      if (body.expected_artifact_digest !== prop.artifact_digest) {
        sendJson(res, 409, { error: 'artifact_digest_mismatch' });
        return;
      }
      prop.execution_receipt = { ...body, artifact_digest: prop.artifact_digest, digest_verified: true };
      prop.status = body.outcome;
      const history = Array.isArray(prop.audit_history) ? prop.audit_history : [];
      history.push({
        id: `aud-apply-${Date.now()}`,
        action: body.outcome === 'applied' ? 'fde.proposal_applied' : 'fde.proposal_apply_failed',
        actor_type: 'operator',
      });
      prop.audit_history = history;
      sendJson(res, 200, prop);
      return;
    }

    const continueMatch = /^\/api\/fde\/proposals\/([A-Za-z0-9_-]+)\/continue$/.exec(url.pathname);
    if (req.method === 'POST' && continueMatch) {
      const id = continueMatch[1]!;
      const prop = proposals.get(id);
      if (!prop) {
        sendJson(res, 404, { error: 'proposal not found' });
        return;
      }
      const body = (await readJson(req)) ?? {};
      receiptCalls.push({ proposalId: id, endpoint: 'continue', body, authorization: auth });
      prop.status = 'continued';
      if (body.apply_receipt && typeof body.apply_receipt === 'object') {
        prop.apply_receipt = body.apply_receipt;
      }
      sendJson(res, 200, prop);
      return;
    }

    sendJson(res, 404, { error: `Unhandled mock route: ${req.method} ${url.pathname}` });
  });

  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  return { baseUrl, proposals, artifactJsonById, receiptCalls, reviewerToken };
}

async function setupApplyLabHost(
  t: import('node:test').TestContext,
  aiFdeProxy?: WorkbenchAiFdeProxyOptions,
) {
  const f = await fixture();
  t.after(f.close);
  const doc = applyLabOntology();
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([['ReadCustomerDeals', async () => ({})]]),
    new Map([
      [
        'CustomerDealFeed',
        {
          async assertCurrent() {},
          async apply() {
            throw new Error('Unexpected direct source write');
          },
        },
      ],
    ]),
  );
  const meta = new Metadata(f.db, doc.id);
  const adminPrincipal = { owner: 'user:p1-apply-admin', scopes: ['ontology:read', 'ontology:write'] };

  await setGrants(f.db, adminPrincipal.owner, [
    ...businessGrants(modelDef),
    { resource: resource(doc.id, 'datasource', 'CustomerDealFeed'), permission: 'ingest_source' as const },
    { resource: doc.id, permission: 'edit_definition' as const },
    { resource: doc.id, permission: 'manage_definition' as const },
  ]);

  const adminAccess = await Access.load(f.db, adminPrincipal);
  const published = await meta.publish(doc, capabilities, adminAccess);
  const objects = new Objects(f.db, published, adminAccess);
  await objects.create({ type: 'Account', id: 'acct-01' }, { id: 'acct-01', name: '星云智能', tier: 'enterprise' });
  await objects.create(
    { type: 'CustomerDeal', id: 'deal-100' },
    {
      dealId: 'deal-100',
      customerName: '星云智能',
      status: 'proposal',
      dealAmount: 480000,
    },
  );
  await objects.link({
    type: 'AccountHasDeal',
    from: { type: 'Account', id: 'acct-01' },
    to: { type: 'CustomerDeal', id: 'deal-100' },
  });

  const root = await mkdtemp(join(tmpdir(), 'mdn-aifde-p1-uploads-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const snapshotDir = join(root, 'snapshots');

  const adminToken = 'dev-p1-apply-admin-token-'.repeat(2);
  const server = createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));
  const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    PUBLIC_URL: origin,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: adminToken,
  });

  const host = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: (value) => value },
    doc.id,
    async (supplied) => {
      if (supplied === adminToken) return adminPrincipal;
      throw new Error('Unauthorized');
    },
    undefined,
    {
      dataConnections: { snapshotStorageRoot: snapshotDir, allowedInputRoots: [] },
      aiFde: aiFdeProxy ?? { env: {} },
    },
  );
  server.on('request', host.app);

  const callService = async (operation: string, body: Record<string, unknown> = {}) => {
    const res = await fetch(`${origin}/ontology/services/${operation}`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${adminToken}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ _ontology: doc.id, ...body }),
    });
    const data = await res.json();
    return { status: res.status, data };
  };

  return { origin, adminToken, doc, liveRelease: published.release, callService };
}

test('Static audit: ZERO <svg> and ZERO innerHTML/outerHTML/insertAdjacentHTML/document.write + canonical digest & diff helpers', async () => {
  const filesToAudit = [
    'apps/ontology-workbench/ai-fde-drawer.js',
    'apps/gateway/workbench-aifde-proxy.ts',
  ];

  for (const rel of filesToAudit) {
    const abs = join(process.cwd(), rel);
    const src = readFileSync(abs, 'utf8');
    assert.equal(src.includes('<svg'), false, `${rel} must contain ZERO <svg>`);
    assert.equal(/\binnerHTML\b/.test(src), false, `${rel} must contain ZERO innerHTML`);
    assert.equal(/\bouterHTML\b/.test(src), false, `${rel} must contain ZERO outerHTML`);
    assert.equal(/\binsertAdjacentHTML\b/.test(src), false, `${rel} must contain ZERO insertAdjacentHTML`);
    assert.equal(/\bdocument\.write\b/.test(src), false, `${rel} must contain ZERO document.write`);
  }

  // Canonical JSON & SHA-256 digest must match identically between backend TS and browser JS regardless of key order
  const drawerMod = (await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/ai-fde-drawer.js')).href)) as {
    canonicalizeArtifactJson: (v: unknown) => string;
    computeArtifactDigestHex: (v: unknown) => Promise<string>;
    buildStructuredProposalDiff: (p: Record<string, unknown>) => {
      counts: { add: number; modify: number; remove: number };
      sections: Array<{ title: string; rows: Array<{ op: string; name: string }> }>;
    };
    formatVerificationReceiptSummary: (p: Record<string, unknown>) => { verified: boolean; headline: string };
  };

  const objA = { b: 2, a: { z: true, m: [3, { y: 1, x: 2 }] } };
  const objB = { a: { m: [3, { x: 2, y: 1 }], z: true }, b: 2 };
  assert.equal(canonicalizeArtifactJson(objA), canonicalizeArtifactJson(objB));
  assert.equal(drawerMod.canonicalizeArtifactJson(objA), canonicalizeArtifactJson(objA));
  const backendDigest = computeCanonicalArtifactDigest(objA);
  const frontendDigest = await drawerMod.computeArtifactDigestHex(objB);
  assert.equal(frontendDigest, backendDigest);
  assert.match(backendDigest, /^[0-9a-f]{64}$/);

  const diff = drawerMod.buildStructuredProposalDiff({
    artifact: { kind: 'pipeline_draft', spec: samplePipelineSpec() },
    diff_summary: { kind: 'pipeline_draft', removed_steps: ['legacy_clean'] },
  });
  assert.ok(diff.counts.add >= 7);
  assert.equal(diff.counts.remove, 1);

  const recSummary = drawerMod.formatVerificationReceiptSummary({
    artifact: { kind: 'pipeline_draft' },
    verification_receipt: { verified: true, iterations: 2, quarantined_rows: 0, input_rows: 4, emitted_rows: 4 },
  });
  assert.equal(recSummary.verified, true);
  assert.match(recSummary.headline, /2 轮自修/);
  assert.match(recSummary.headline, /0 隔离/);
});

test('Governed apply verifies and preserves the stored legacy artifact digest', async (t) => {
  const mock = await startGovernedMockMdnAgents(t);
  const lab = await setupApplyLabHost(t, {
    baseUrl: mock.baseUrl,
    token: 'mdn-agents-p1-operator-token',
    outboxReconcileIntervalMs: 0,
  });
  for (const [name, metadata] of [
    ['control', '{}'],
    ['integer-keys', '{"nested":{"10":"ten","2":"two"}}'],
    ['legacy-floats', '{"floats":[1.0,1e+20]}'],
  ]) {
    const artifact = {
      kind: 'pipeline_draft',
      ontology: lab.doc.id,
      base_release_digest: lab.liveRelease,
      spec: samplePipelineSpec(name),
    };
    const artifactJson = `${canonicalizeArtifactJson(artifact).slice(0, -1)},"suffix":${metadata}}`;
    const storedDigest = createHash('sha256').update(artifactJson).digest('hex');
    const id = `prop-${name}`;
    mock.proposals.set(id, {
      id, status: 'approved', created_by: 'alice', approved_by: 'bob', artifact_digest: storedDigest,
    });
    const apply = (expectedArtifactDigest: string) => fetch(`${lab.origin}/workbench/aifde/proposals/${id}/apply`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${lab.adminToken}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ expectedArtifactDigest, expectedBaseReleaseDigest: lab.liveRelease }),
    });
    const before = await lab.callService('list_pipelines');
    mock.artifactJsonById.set(id, artifactJson.replace(`"name":"${name}"`, '"name":"tampered"'));
    assert.equal((await apply(storedDigest)).status, 409);
    assert.equal(mock.receiptCalls.some((call) => call.proposalId === id), false);
    assert.deepEqual(await lab.callService('list_pipelines'), before);
    if (name === 'legacy-floats') {
      mock.artifactJsonById.set(id, artifactJson.replace('[1.0,1e+20]', '[1,1e+20]'));
      assert.equal((await apply(storedDigest)).status, 409);
      assert.deepEqual(await lab.callService('list_pipelines'), before);
    }
    mock.artifactJsonById.set(id, artifactJson);
    assert.equal((await apply('a'.repeat(64))).status, 409);
    const jcsDigest = computeCanonicalArtifactDigest(JSON.parse(artifactJson));
    if (jcsDigest !== storedDigest) assert.equal((await apply(jcsDigest)).status, 409);
    const applied = await apply(storedDigest);
    const body = await applied.json();
    assert.equal(applied.status, 200, `${name}: ${JSON.stringify(body)}`);
    assert.equal(body.artifactDigest, storedDigest);
    assert.equal(body.receiptRecorded, true);
    const replay = await apply(storedDigest);
    assert.equal(replay.status, 409);
    assert.equal((await replay.json()).code, 'proposal_already_applied');
    const calls = mock.receiptCalls.filter((call) => call.proposalId === id);
    assert.equal(calls.length, 1);
    assert.equal(calls[0]!.body.expected_artifact_digest, storedDigest);
    const stored = mock.proposals.get(id)!;
    assert.equal(stored.status, 'applied');
    assert.equal((stored.execution_receipt as Record<string, unknown>).digest_verified, true);
  }
  const after = await lab.callService('list_pipelines');
  assert.deepEqual(after.data.items.map((row: { name: string }) => row.name).sort(),
    ['control', 'integer-keys', 'legacy-floats']);
});

test('Fail-Closed Security Matrix for POST /workbench/aifde/proposals/:id/apply (anti-TOCTOU, four eyes, replay, and receipt outbox)', async (t) => {
  const mock = await startGovernedMockMdnAgents(t, { supportApplyReceiptEndpoint: true });
  const lab = await setupApplyLabHost(t, {
    baseUrl: mock.baseUrl,
    token: 'mdn-agents-p1-operator-token',
  });

  const postApply = (id: string, body: Record<string, unknown>) =>
    fetch(`${lab.origin}/workbench/aifde/proposals/${id}/apply`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${lab.adminToken}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify(body),
    });

  const validPipelineArtifact = {
    kind: 'pipeline_draft',
    ontology: lab.doc.id,
    base_release_digest: lab.liveRelease,
    spec: samplePipelineSpec('sec-matrix-pipe', '1.0.0'),
  };
  const validPipelineDigest = computeCanonicalArtifactDigest(validPipelineArtifact);

  // 1. Unapproved proposal (awaiting_human_approval) -> 409 proposal_not_approved
  mock.proposals.set('prop-unapproved', {
    id: 'prop-unapproved',
    title: 'Unapproved Pipeline',
    status: 'awaiting_human_approval',
    created_by: 'operator@mdn.local',
    artifact: validPipelineArtifact,
    artifact_digest: validPipelineDigest,
  });
  const resUnapproved = await postApply('prop-unapproved', {
    expectedArtifactDigest: validPipelineDigest,
    expectedBaseReleaseDigest: lab.liveRelease,
  });
  assert.equal(resUnapproved.status, 409);
  assert.equal(((await resUnapproved.json()) as { code: string }).code, 'proposal_not_approved');

  // 2. Self-approved metadata (approved_by === created_by) -> 403 four_eyes_violation
  mock.proposals.set('prop-self-approved', {
    id: 'prop-self-approved',
    title: 'Self Approved Pipeline',
    status: 'approved',
    created_by: 'alice@mdn.local',
    approved_by: 'alice@mdn.local',
    artifact: validPipelineArtifact,
    artifact_digest: validPipelineDigest,
  });
  const resSelfApproved = await postApply('prop-self-approved', {
    expectedArtifactDigest: validPipelineDigest,
    expectedBaseReleaseDigest: lab.liveRelease,
  });
  assert.equal(resSelfApproved.status, 403);
  assert.equal(((await resSelfApproved.json()) as { code: string }).code, 'four_eyes_violation');

  // 2b. Missing approver identity -> 403 four_eyes_missing_approver
  mock.proposals.set('prop-no-approver', {
    id: 'prop-no-approver',
    title: 'Missing Approver',
    status: 'approved',
    created_by: 'alice@mdn.local',
    artifact: validPipelineArtifact,
    artifact_digest: validPipelineDigest,
  });
  const resMissingApprover = await postApply('prop-no-approver', {
    expectedArtifactDigest: validPipelineDigest,
  });
  assert.equal(resMissingApprover.status, 403);
  assert.equal(((await resMissingApprover.json()) as { code: string }).code, 'four_eyes_missing_approver');

  // 3. Tampered / wrong expectedArtifactDigest -> 409 artifact_digest_mismatch
  mock.proposals.set('prop-approved-ok', {
    id: 'prop-approved-ok',
    title: 'Approved Pipeline',
    status: 'approved',
    created_by: 'alice@mdn.local',
    approved_by: 'bob@mdn.local',
    artifact: validPipelineArtifact,
    artifact_digest: validPipelineDigest,
  });
  const wrongDigest = 'a'.repeat(64);
  const resWrongDigest = await postApply('prop-approved-ok', {
    expectedArtifactDigest: wrongDigest,
    expectedBaseReleaseDigest: lab.liveRelease,
  });
  assert.equal(resWrongDigest.status, 409);
  assert.equal(((await resWrongDigest.json()) as { code: string }).code, 'artifact_digest_mismatch');

  // 3b. Upstream tampered artifact (stored artifact_digest no longer matches recomputed canonical SHA-256) -> 409 artifact_digest_mismatch
  const tamperedArtifact = {
    ...validPipelineArtifact,
    spec: samplePipelineSpec('tampered-pipe', '9.9.9'),
  };
  mock.proposals.set('prop-upstream-tampered', {
    id: 'prop-upstream-tampered',
    title: 'Tampered Upstream Artifact',
    status: 'approved',
    created_by: 'alice@mdn.local',
    approved_by: 'bob@mdn.local',
    artifact: tamperedArtifact,
    artifact_digest: validPipelineDigest, // stale digest!
  });
  const resUpstreamTampered = await postApply('prop-upstream-tampered', {
    expectedArtifactDigest: validPipelineDigest,
    expectedBaseReleaseDigest: lab.liveRelease,
  });
  assert.equal(resUpstreamTampered.status, 409);
  assert.equal(((await resUpstreamTampered.json()) as { code: string }).code, 'artifact_digest_mismatch');

  // 4. Drifted base_release_digest -> 409 base_release_drifted
  const driftedRelease = 'b'.repeat(64);
  const driftedArtifact = {
    ...validPipelineArtifact,
    base_release_digest: driftedRelease,
  };
  const driftedDigest = computeCanonicalArtifactDigest(driftedArtifact);
  mock.proposals.set('prop-drifted-base', {
    id: 'prop-drifted-base',
    title: 'Drifted Base Release',
    status: 'approved',
    created_by: 'alice@mdn.local',
    approved_by: 'bob@mdn.local',
    artifact: driftedArtifact,
    artifact_digest: driftedDigest,
  });
  const resDrifted = await postApply('prop-drifted-base', {
    expectedArtifactDigest: driftedDigest,
    expectedBaseReleaseDigest: driftedRelease,
  });
  assert.equal(resDrifted.status, 409);
  assert.equal(((await resDrifted.json()) as { code: string }).code, 'base_release_drifted');

  // 5. Unsupported artifact kind (read_only_analysis) -> 400 unsupported_apply_artifact_kind
  const roArtifact = {
    kind: 'read_only_analysis',
    ontology: lab.doc.id,
    base_release_digest: lab.liveRelease,
    summary: 'read-only report',
  };
  const roDigest = computeCanonicalArtifactDigest(roArtifact);
  mock.proposals.set('prop-readonly', {
    id: 'prop-readonly',
    title: 'Read-Only Analysis',
    status: 'approved',
    created_by: 'alice@mdn.local',
    approved_by: 'bob@mdn.local',
    artifact: roArtifact,
    artifact_digest: roDigest,
  });
  const resReadOnly = await postApply('prop-readonly', {
    expectedArtifactDigest: roDigest,
    expectedBaseReleaseDigest: lab.liveRelease,
  });
  assert.equal(resReadOnly.status, 400);
  assert.equal(((await resReadOnly.json()) as { code: string }).code, 'unsupported_apply_artifact_kind');

  // 6. Drifted ontology_branch candidate_digest -> 409 branch_drifted
  const branchCreate = await lab.callService('create_branch', {
    ontology: lab.doc.id,
    name: 'p1-drift-check-branch',
    body: {
      ...lab.doc,
      objectTypes: [
        ...lab.doc.objectTypes,
        {
          apiName: 'AuditTag',
          displayName: '审计标签',
          description: 'Drift test object',
          primaryKey: 'id',
          titleProperty: 'label',
          interfaces: {},
          properties: {
            id: { description: 'ID', required: true, schema: { type: 'string' } },
            label: { description: '标签', required: true, schema: { type: 'string' } },
          },
        },
      ],
    },
  });
  assert.equal(branchCreate.status, 200);
  const createdBranch = branchCreate.data as { id: string; revision: number; base_release: string };
  const branchPrep = await lab.callService('prepare_branch', {
    id: createdBranch.id,
    revision: createdBranch.revision,
  });
  assert.equal(branchPrep.status, 200);

  const driftedBranchArtifact = {
    kind: 'ontology_branch',
    ontology: lab.doc.id,
    branch_id: createdBranch.id,
    base_release_digest: lab.liveRelease,
    candidate_digest: 'c'.repeat(64), // does NOT match real prepared candidate!
  };
  const driftedBranchDigest = computeCanonicalArtifactDigest(driftedBranchArtifact);
  mock.proposals.set('prop-branch-drifted', {
    id: 'prop-branch-drifted',
    title: 'Drifted Branch Candidate',
    status: 'approved',
    created_by: 'alice@mdn.local',
    approved_by: 'bob@mdn.local',
    artifact: driftedBranchArtifact,
    artifact_digest: driftedBranchDigest,
  });
  const resBranchDrifted = await postApply('prop-branch-drifted', {
    expectedArtifactDigest: driftedBranchDigest,
    expectedBaseReleaseDigest: lab.liveRelease,
  });
  assert.equal(resBranchDrifted.status, 409);
  assert.equal(((await resBranchDrifted.json()) as { code: string }).code, 'branch_drifted');

  // Assert ZERO Foundry mutations occurred across all rejected security checks!
  const pipelinesBefore = await lab.callService('list_pipelines', {});
  assert.equal(pipelinesBefore.status, 200);
  assert.equal(((pipelinesBefore.data as { items: unknown[] }).items ?? []).length, 0);

  // 7. Valid governed apply succeeds (HTTP 200), registers pipeline, records receipt, and blocks replay (409 proposal_already_applied)
  const resApplyOk = await postApply('prop-approved-ok', {
    expectedArtifactDigest: validPipelineDigest,
    expectedBaseReleaseDigest: lab.liveRelease,
    note: 'verified in security matrix',
  });
  assert.equal(resApplyOk.status, 200);
  const applyPayload = (await resApplyOk.json()) as {
    ok: boolean;
    outcome: string;
    artifactDigest: string;
    receiptRecorded: boolean;
    result: { pipeline_id: string; name: string; version: string };
  };
  assert.equal(applyPayload.ok, true);
  assert.equal(applyPayload.outcome, 'applied');
  assert.equal(applyPayload.artifactDigest, validPipelineDigest);
  assert.equal(applyPayload.receiptRecorded, true);
  assert.ok(applyPayload.result.pipeline_id);
  assert.equal(applyPayload.result.name, 'sec-matrix-pipe');

  // Verify pipeline is genuinely registered in Foundry!
  const pipelinesAfter = await lab.callService('list_pipelines', {});
  const itemsAfter = (pipelinesAfter.data as { items: Array<{ id: string; name: string; version: string }> }).items;
  assert.equal(itemsAfter.length, 1);
  assert.equal(itemsAfter[0]!.id, applyPayload.result.pipeline_id);

  // Replay attempt -> 409 proposal_already_applied
  const resReplay = await postApply('prop-approved-ok', {
    expectedArtifactDigest: validPipelineDigest,
    expectedBaseReleaseDigest: lab.liveRelease,
  });
  assert.equal(resReplay.status, 409);
  assert.equal(((await resReplay.json()) as { code: string }).code, 'proposal_already_applied');

  // A missing receipt endpoint leaves the outbox pending and must not invoke /continue.
  const legacyMock = await startGovernedMockMdnAgents(t, { supportApplyReceiptEndpoint: false });
  const legacyLab = await setupApplyLabHost(t, {
    baseUrl: legacyMock.baseUrl,
    token: 'mdn-agents-legacy-op-token',
  });
  const legacyArtifact = {
    kind: 'pipeline_draft',
    ontology: legacyLab.doc.id,
    base_release_digest: legacyLab.liveRelease,
    spec: samplePipelineSpec('legacy-fallback-pipe', '1.0.0'),
  };
  const legacyDigest = computeCanonicalArtifactDigest(legacyArtifact);
  legacyMock.proposals.set('prop-legacy', {
    id: 'prop-legacy',
    title: 'Legacy Receipt Fallback',
    status: 'approved',
    created_by: 'alice@mdn.local',
    approved_by: 'carol@mdn.local',
    artifact: legacyArtifact,
    artifact_digest: legacyDigest,
  });
  const resLegacy = await fetch(`${legacyLab.origin}/workbench/aifde/proposals/prop-legacy/apply`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${legacyLab.adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ expectedArtifactDigest: legacyDigest, expectedBaseReleaseDigest: legacyLab.liveRelease }),
  });
  assert.equal(resLegacy.status, 200);
  const legacyPayload = (await resLegacy.json()) as {
    ok: boolean; receiptRecorded: boolean; receiptEndpoint: string | null; receiptStatus: string;
  };
  assert.equal(legacyPayload.ok, true);
  assert.equal(legacyPayload.receiptRecorded, false);
  assert.equal(legacyPayload.receiptEndpoint, null);
  assert.equal(legacyPayload.receiptStatus, 'pending');
  assert.equal(legacyMock.receiptCalls.length, 0);
  assert.equal(legacyMock.proposals.get('prop-legacy')?.status, 'approved');
});

test('Playwright Chrome E2E: Structured Diff Review + Four-Eyes Governed Apply for Pipeline Draft & Ontology Branch + 1440x900 screenshot', async (t) => {
  const reviewerToken = 'mdn-agents-p1-independent-reviewer-token';
  const mock = await startGovernedMockMdnAgents(t, {
    supportApplyReceiptEndpoint: true,
    reviewerToken,
  });
  const lab = await setupApplyLabHost(t, {
    baseUrl: mock.baseUrl,
    token: 'mdn-agents-p1-operator-token',
  });

  // 1. Seed Pipeline Draft proposal in awaiting_human_approval state (to verify disabled apply -> four-eyes approve -> enabled apply)
  const pipelineArtifact = {
    kind: 'pipeline_draft',
    ontology: lab.doc.id,
    base_release_digest: lab.liveRelease,
    spec: samplePipelineSpec('deals-q4-etl', '1.0.0'),
  };
  const pipelineDigest = computeCanonicalArtifactDigest(pipelineArtifact);
  mock.proposals.set('prop-pipe-1', {
    id: 'prop-pipe-1',
    proposal_id: 'prop-pipe-1',
    title: 'Pipeline Draft: deals-q4-etl → CustomerDealFeed',
    goal: '经 2 轮干跑自修验证的 Q4 商机标准化清洗与质量门禁管道，通过四眼审阅后受控注册到 Foundry。',
    mode: 'data_integration',
    status: 'awaiting_human_approval',
    created_by: 'operator@mdn.local',
    viewer_subject_id: 'operator@mdn.local',
    viewer_can_approve: false,
    viewer_approval_block_reason: 'four-eyes policy: proposal creator cannot self-approve',
    artifact: pipelineArtifact,
    artifact_digest: pipelineDigest,
    diff_summary: {
      kind: 'pipeline_draft',
      target_datasource: 'CustomerDealFeed',
      inputs_count: 1,
      steps_count: 3,
      expectations_count: 3,
      summary: 'Pipeline Draft deals-q4-etl@1.0.0 → CustomerDealFeed（3 变换步骤，3 质量门禁）',
    },
    verification_receipt: {
      verified: true,
      iterations: 2,
      max_iterations: 3,
      input_rows: 5,
      emitted_rows: 4,
      merged_rows: 1,
      dropped_rows: 0,
      quarantined_rows: 0,
      expectations_passed: 3,
      expectations_total: 3,
    },
    generated_changes: { summary: '注册 deals-q4-etl@1.0.0 到 CustomerDealFeed' },
    audit_history: [{ id: 'aud-1', action: 'fde.proposal_created', actor_type: 'operator' }],
  });

  // 2. Prepare a REAL isolated Foundry Ontology Branch adding RiskAlert + CustomerDeal.riskScore + DealHasRiskAlert
  const candidateDoc: OntologyDocument = {
    ...lab.doc,
    objectTypes: [
      ...lab.doc.objectTypes.map((ot) =>
        ot.apiName === 'CustomerDeal'
          ? {
              ...ot,
              properties: {
                ...ot.properties,
                riskScore: { description: 'AI 商机风险评分', required: false, schema: { type: 'number' } },
              },
            }
          : ot,
      ),
      {
        apiName: 'RiskAlert',
        displayName: '风险告警',
        description: '自动识别的大额商机异常风控告警',
        primaryKey: 'alertId',
        titleProperty: 'title',
        interfaces: {},
        properties: {
          alertId: { description: '告警编号', required: true, schema: { type: 'string' } },
          title: { description: '告警标题', required: true, schema: { type: 'string' } },
          severity: { description: '严重级别', required: true, schema: { type: 'string' } },
        },
      },
    ],
    linkTypes: [
      ...lab.doc.linkTypes,
      {
        apiName: 'DealHasRiskAlert',
        description: '商机关联风控告警',
        from: { type: 'CustomerDeal', name: 'riskAlerts', cardinality: 'many' },
        to: { type: 'RiskAlert', name: 'deal', cardinality: 'one' },
      },
    ],
  };

  const createdBranchRes = await lab.callService('create_branch', {
    ontology: lab.doc.id,
    name: 'ai-fde-risk-alert-model',
    body: candidateDoc,
  });
  assert.equal(createdBranchRes.status, 200);
  const realBranch = createdBranchRes.data as { id: string; revision: number; base_release: string };
  const prepBranchRes = await lab.callService('prepare_branch', {
    id: realBranch.id,
    revision: realBranch.revision,
  });
  assert.equal(prepBranchRes.status, 200);
  const preparedBranch = prepBranchRes.data as { id: string; revision: number; release: string; state: string };

  // Confirm live ontology does NOT yet contain RiskAlert before governed apply!
  const beforeOntologyRes = await fetch(`${lab.origin}/ontology?ontology=${encodeURIComponent(lab.doc.id)}`, {
    headers: { Authorization: `Bearer ${lab.adminToken}` },
  });
  const beforeOntology = (await beforeOntologyRes.json()) as { objectTypes: Array<{ apiName: string }> };
  assert.equal(beforeOntology.objectTypes.some((t) => t.apiName === 'RiskAlert'), false);

  const branchArtifact = {
    kind: 'ontology_branch',
    ontology: lab.doc.id,
    branch_id: realBranch.id,
    branch_name: 'ai-fde-risk-alert-model',
    revision: preparedBranch.revision,
    base_release_digest: lab.liveRelease,
    candidate_digest: preparedBranch.release,
  };
  const branchDigest = computeCanonicalArtifactDigest(branchArtifact);
  mock.proposals.set('prop-branch-1', {
    id: 'prop-branch-1',
    proposal_id: 'prop-branch-1',
    title: 'Ontology Branch: ai-fde-risk-alert-model (3 项变更)',
    goal: '为客户商机引入 riskScore 评分属性并新增 RiskAlert 风险告警对象与关联关系。',
    mode: 'ontology_editing',
    status: 'approved',
    created_by: 'operator@mdn.local',
    approved_by: 'reviewer@mdn.local',
    viewer_subject_id: 'operator@mdn.local',
    viewer_can_approve: false,
    artifact: branchArtifact,
    artifact_digest: branchDigest,
    diff_summary: {
      kind: 'ontology_branch',
      total_changes: 3,
      added_object_types: ['RiskAlert'],
      updated_object_types: ['CustomerDeal'],
      added_link_types: ['DealHasRiskAlert'],
      entries: [
        { op: 'add', kind: 'objectType', name: 'RiskAlert', detail: '新增对象类型（3 个属性：alertId, title, severity）' },
        { op: 'modify', kind: 'property', name: 'CustomerDeal.riskScore', detail: '新增属性 riskScore (number)' },
        { op: 'add', kind: 'linkType', name: 'DealHasRiskAlert', detail: 'CustomerDeal → RiskAlert' },
      ],
      summary: '新增 1 个对象类型、1 个属性、1 条关系类型',
    },
    verification_receipt: {
      verified: true,
      iterations: 2,
      max_iterations: 3,
      branch_id: realBranch.id,
      revision: preparedBranch.revision,
      candidate_release: preparedBranch.release,
      main_untouched: true,
    },
    generated_changes: { summary: '新增 RiskAlert 对象、CustomerDeal.riskScore 属性与 DealHasRiskAlert 关系' },
    audit_history: [
      { id: 'aud-b1', action: 'fde.proposal_created', actor_type: 'operator' },
      { id: 'aud-b2', action: 'fde.proposal_approved', actor_type: 'reviewer' },
    ],
  });

  // Launch headless Playwright Chrome at 1440x900
  let browser;
  try {
    browser = await chromium.launch({
      executablePath: process.env.WORKBENCH_CHROME || undefined,
      headless: true,
    });
  } catch (err) {
    if (!process.env.WORKBENCH_CHROME) {
      t.skip(`Chromium unavailable without WORKBENCH_CHROME: ${(err as Error).message}`);
      return;
    }
    throw err;
  }
  t.after(() => browser.close());
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  const page = await context.newPage();

  const pageErrors: string[] = [];
  const consoleErrors: string[] = [];
  const unexpectedHttpErrors: string[] = [];
  page.on('pageerror', (err) => pageErrors.push(err.message));
  page.on('console', (msg) => {
    if (msg.type() === 'error') {
      const locUrl = msg.location()?.url ?? '';
      if (locUrl.endsWith('/favicon.ico')) return;
      consoleErrors.push(`${msg.text()} (${locUrl})`);
    }
  });
  page.on('response', (res) => {
    if (res.status() >= 400 && !res.url().includes('/favicon')) {
      unexpectedHttpErrors.push(`${res.status()} ${res.url()}`);
    }
  });

  await page.goto(`${lab.origin}/workbench/`, { waitUntil: 'networkidle' });
  await page.locator('#welcome-connect').click();
  await page.locator('#login input[type="password"]').fill(lab.adminToken);
  await page.locator('#login').getByRole('button', { name: '连接', exact: true }).click();
  await page.locator('#definition-status[data-release]').waitFor({ timeout: 10_000 });

  // Navigate left side to Pipelines so newly registered pipeline shows up live!
  await page.locator('nav [data-page="pipelines"]').click();
  await page.locator('#ai-fde-toggle .aifde-dot.connected').waitFor({ state: 'visible', timeout: 10_000 });
  await page.locator('#ai-fde-toggle').click();
  await page.locator('#ai-fde-drawer').waitFor({ state: 'visible', timeout: 10_000 });

  // Switch to FDE 提案 & 审批 tab
  await page.locator('[data-aifde-tab="proposals"]').click();
  await page.locator('[data-proposal-id="prop-pipe-1"]').waitFor({ state: 'visible' });
  await page.locator('[data-proposal-id="prop-branch-1"]').waitFor({ state: 'visible' });

  // Verify Pipeline proposal BEFORE approval: structured diff & digest pill visible, apply button DISABLED with four-eyes hint
  const pipeCard = page.locator('[data-proposal-id="prop-pipe-1"]');
  await pipeCard.locator('[data-testid="aifde-digest-pill-prop-pipe-1"]').waitFor({ state: 'visible' });
  await pipeCard.locator('[data-testid="aifde-receipt-strip-prop-pipe-1"]').waitFor({ state: 'visible' });
  await pipeCard.locator('[data-testid="aifde-diff-body-prop-pipe-1"]').waitFor({ state: 'visible' });
  assert.equal(await pipeCard.locator('[data-testid="aifde-apply-btn-prop-pipe-1"]').isDisabled(), true);
  assert.match(await pipeCard.textContent() ?? '', /需独立审阅人四眼批准后方可受控落地/);

  // Approve Pipeline proposal with independent reviewer token (four-eyes!)
  await pipeCard.locator('input.aifde-reviewer-input').fill(reviewerToken);
  await pipeCard.locator('input.aifde-comment-input').fill('结构化 Diff 与 0 隔离干跑回执确认通过');
  await pipeCard.locator('button', { hasText: '批准' }).click();

  // Wait for four-eyes verified badge & enabled Governed Apply button!
  await pipeCard.locator('[data-testid="aifde-four-eyes-badge-prop-pipe-1"]').waitFor({ state: 'visible' });
  await page.waitForFunction(
    () => {
      const btn = document.querySelector('[data-testid="aifde-apply-btn-prop-pipe-1"]') as HTMLButtonElement | null;
      return Boolean(btn && !btn.disabled);
    },
    null,
    { timeout: 10_000 },
  );

  // Trigger Governed Apply for Pipeline Draft -> Confirmation panel -> Confirm!
  await pipeCard.locator('[data-testid="aifde-apply-btn-prop-pipe-1"]').click();
  await pipeCard.locator('[data-testid="aifde-apply-confirm-prop-pipe-1"]').waitFor({ state: 'visible' });
  const confirmText = (await pipeCard.locator('[data-testid="aifde-apply-confirm-prop-pipe-1"]').textContent()) ?? '';
  assert.ok(confirmText.includes(pipelineDigest), 'Confirmation panel must show exact SHA-256 artifact digest');
  assert.ok(confirmText.includes('register_pipeline'), 'Confirmation panel must show register_pipeline target');

  await pipeCard.locator('[data-testid="aifde-apply-confirm-btn-prop-pipe-1"]').click();
  await pipeCard.locator('[data-testid="aifde-apply-receipt-prop-pipe-1"]').waitFor({ state: 'visible', timeout: 10_000 });

  // Verify real Foundry register_pipeline succeeded & list_pipelines contains deals-q4-etl!
  const listPipelinesRes = await lab.callService('list_pipelines', {});
  assert.equal(listPipelinesRes.status, 200);
  const registeredPipelines = (listPipelinesRes.data as { items: Array<{ name: string; version: string }> }).items;
  assert.ok(
    registeredPipelines.some((p) => p.name === 'deals-q4-etl' && p.version === '1.0.0'),
    'Foundry list_pipelines must contain governed-applied deals-q4-etl@1.0.0',
  );
  assert.ok(
    mock.receiptCalls.some((c) => c.proposalId === 'prop-pipe-1' && c.endpoint === 'apply-receipt' && c.body.outcome === 'applied'),
    'Mock MDN-Agents must record immutable pipeline apply receipt',
  );

  // 3. Navigate left side to Ontology Model Canvas and trigger Governed Apply for Ontology Branch!
  await page.locator('nav [data-page="model"]').click();
  await page.locator('.model-graph-canvas-host canvas.graph-canvas').waitFor({ state: 'visible' });

  const branchCard = page.locator('[data-proposal-id="prop-branch-1"]');
  await branchCard.scrollIntoViewIfNeeded();
  await branchCard.locator('[data-testid="aifde-diff-body-prop-branch-1"]').waitFor({ state: 'visible' });
  await branchCard.locator('[data-testid="aifde-four-eyes-badge-prop-branch-1"]').waitFor({ state: 'visible' });

  await branchCard.locator('[data-testid="aifde-apply-btn-prop-branch-1"]').click();
  await branchCard.locator('[data-testid="aifde-apply-confirm-prop-branch-1"]').waitFor({ state: 'visible' });
  const branchConfirmText = (await branchCard.locator('[data-testid="aifde-apply-confirm-prop-branch-1"]').textContent()) ?? '';
  assert.ok(branchConfirmText.includes(branchDigest), 'Branch confirmation panel must display exact SHA-256 digest');
  assert.ok(branchConfirmText.includes('merge_branch'), 'Branch confirmation panel must display merge_branch target');

  await branchCard.locator('[data-testid="aifde-apply-confirm-btn-prop-branch-1"]').click();
  await branchCard.locator('[data-testid="aifde-apply-receipt-prop-branch-1"]').waitFor({ state: 'visible', timeout: 10_000 });

  // Verify RiskAlert & CustomerDeal.riskScore are NOW live in Foundry!
  const afterOntologyRes = await fetch(`${lab.origin}/ontology?ontology=${encodeURIComponent(lab.doc.id)}`, {
    headers: { Authorization: `Bearer ${lab.adminToken}` },
  });
  const afterOntology = (await afterOntologyRes.json()) as {
    objectTypes: Array<{ apiName: string; properties: Record<string, unknown> }>;
  };
  assert.ok(afterOntology.objectTypes.some((ot) => ot.apiName === 'RiskAlert'), 'RiskAlert must now be live after merge_branch');
  const liveDeal = afterOntology.objectTypes.find((ot) => ot.apiName === 'CustomerDeal');
  assert.ok(liveDeal && Object.hasOwn(liveDeal.properties, 'riskScore'), 'CustomerDeal.riskScore must now be live');
  assert.ok(
    mock.receiptCalls.some((c) => c.proposalId === 'prop-branch-1' && c.endpoint === 'apply-receipt' && c.body.outcome === 'applied'),
    'Mock MDN-Agents must record immutable branch merge receipt',
  );

  // Scroll the applied ontology branch card cleanly to the top of the drawer body & hide transient toast for crisp inspection
  await page.evaluate(() => {
    const noticeEl = document.querySelector('#notice') as HTMLElement | null;
    if (noticeEl) noticeEl.hidden = true;
    const body = document.querySelector('#ai-fde-drawer .aifde-body') as HTMLElement | null;
    const card = document.querySelector('[data-proposal-id="prop-branch-1"]') as HTMLElement | null;
    if (body && card) {
      const bodyRect = body.getBoundingClientRect();
      const cardRect = card.getBoundingClientRect();
      body.scrollTop += cardRect.top - bodyRect.top - 6;
    }
  });
  await page.waitForTimeout(250);

  const layoutCheck = await page.evaluate(() => {
    const drawer = document.querySelector('#ai-fde-drawer');
    const card = document.querySelector('[data-proposal-id="prop-branch-1"]');
    if (!drawer || !card) return { ok: false, reason: 'missing drawer or card' };
    const drawerRect = drawer.getBoundingClientRect();
    const cardRect = card.getBoundingClientRect();
    const digestEl = card.querySelector('[data-testid="aifde-digest-pill-prop-branch-1"]');
    const receiptEl = card.querySelector('[data-testid="aifde-apply-receipt-prop-branch-1"]');
    const diffEl = card.querySelector('[data-testid="aifde-diff-body-prop-branch-1"]');
    const horizOverflow = card.scrollWidth > card.clientWidth + 4;
    const withinDrawer = cardRect.left >= drawerRect.left - 2 && cardRect.right <= drawerRect.right + 2;
    return {
      ok: !horizOverflow && withinDrawer && Boolean(digestEl) && Boolean(receiptEl) && Boolean(diffEl),
      horizOverflow,
      withinDrawer,
      drawerWidth: drawerRect.width,
      cardWidth: cardRect.width,
    };
  });
  assert.equal(layoutCheck.ok, true, `Drawer layout check failed: ${JSON.stringify(layoutCheck)}`);

  // Capture 1440x900 desktop screenshot to scratch/screenshots/aifde-p1-diff-and-apply.png
  const screenshotDir = process.env.WORKBENCH_SCREENSHOT_DIR || join(process.cwd(), 'scratch', 'screenshots');
  mkdirSync(screenshotDir, { recursive: true });
  await page.screenshot({ path: join(screenshotDir, 'aifde-p1-diff-and-apply.png'), fullPage: false });

  // A fresh Workbench page has no local apply state and must render the Agents receipt.
  const freshPage = await context.newPage();
  await freshPage.goto(`${lab.origin}/workbench/`, { waitUntil: 'networkidle' });
  const connectButton = freshPage.locator('#welcome-connect');
  if (await connectButton.isVisible()) {
    await connectButton.click();
    await freshPage.locator('#login input[type="password"]').fill(lab.adminToken);
    await freshPage.locator('#login').getByRole('button', { name: '连接', exact: true }).click();
  }
  await freshPage.locator('#definition-status[data-release]').waitFor({ timeout: 10_000 });
  await freshPage.locator('#ai-fde-toggle .aifde-dot.connected').waitFor({ state: 'visible', timeout: 10_000 });
  await freshPage.locator('#ai-fde-toggle').click();
  await freshPage.locator('[data-aifde-tab="proposals"]').click();
  const persistedReceipt = freshPage.locator('[data-testid="aifde-apply-receipt-prop-pipe-1"]');
  await persistedReceipt.waitFor({ state: 'visible', timeout: 10_000 });
  assert.match(await persistedReceipt.textContent() ?? '', /deals-q4-etl/);

  assert.deepEqual(pageErrors, [], `Unexpected page errors: ${pageErrors.join('; ')}`);
  assert.deepEqual(consoleErrors, [], `Unexpected console errors: ${consoleErrors.join('; ')}`);
  assert.deepEqual(unexpectedHttpErrors, [], `Unexpected HTTP 4xx/5xx responses: ${unexpectedHttpErrors.join('; ')}`);
});
