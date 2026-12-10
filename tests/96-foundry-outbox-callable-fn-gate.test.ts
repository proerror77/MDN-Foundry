import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import {
  computeCanonicalArtifactDigest,
  type WorkbenchAiFdeProxyOptions,
} from '../apps/gateway/workbench-aifde-proxy.js';
import { readConfig } from '../packages/core/config.js';
import { Conflict, PermissionDenied, type Principal } from '../packages/core/identity.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { SqliteAiFdeApplyOutboxStore } from '../packages/runtime/aifde-apply-outbox.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { CandidateBundles } from '../packages/runtime/candidate-bundles.js';
import { registerFunctionComponent } from '../packages/runtime/component-packages.js';
import type { FunctionHandler } from '../packages/runtime/functions.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { OntologyClient } from '../packages/sdk/client.js';
import { fixture } from './platform-fixture.js';

function item90Ontology(version = '1'): OntologyDocument {
  return {
    id: 'Item90Ops',
    version,
    interfaceTypes: [],
    functionTypes: [
      {
        apiName: 'ScoreDealWithMl',
        description: 'Built-in Ontology Function that invokes a governed ML compute endpoint',
        parameters: {
          type: 'object',
          properties: {
            dealId: { type: 'string' },
            amount: { type: 'number' },
            idempotencyKey: { type: 'string' },
          },
          required: ['dealId', 'amount'],
        },
        returns: { type: 'object' },
      },
      {
        apiName: 'CallRestrictedMl',
        description: 'Built-in Ontology Function targeting a restricted-compartment ML endpoint',
        parameters: {
          type: 'object',
          properties: {
            dealId: { type: 'string' },
            amount: { type: 'number' },
          },
          required: ['dealId', 'amount'],
        },
        returns: { type: 'object' },
      },
    ],
    objectTypes: [
      {
        apiName: 'CustomerDeal',
        displayName: 'Customer Deal',
        description: 'Enterprise commercial deal object',
        primaryKey: 'dealId',
        titleProperty: 'customerName',
        interfaces: {},
        properties: {
          dealId: { description: 'Deal ID', required: true, schema: { type: 'string' } },
          customerName: { description: 'Customer name', required: true, schema: { type: 'string' } },
          status: { description: 'Deal stage', required: true, schema: { type: 'string' } },
          dealAmount: { description: 'Deal amount', required: true, schema: { type: 'number' } },
        },
      },
    ],
    actionTypes: [],
    linkTypes: [],
    dataSources: [],
  };
}

interface MockProposal {
  id: string;
  run_id: string;
  status: string;
  artifact_kind: string;
  title: string;
  summary: string;
  artifact: Record<string, unknown>;
  artifact_digest: string;
  created_by: string;
  approved_by?: string | null;
  review_note?: string | null;
}

interface ReceivedReceipt {
  proposalId: string;
  idempotencyKey?: string;
  xIdempotencyKey?: string;
  body: Record<string, unknown>;
}

async function startMockMdnAgents(options: {
  proposals: Map<string, MockProposal>;
  initialReceiptMode?: 'ok' | 'fail_500';
}) {
  let receiptMode: 'ok' | 'fail_500' | 'committed_500' = options.initialReceiptMode ?? 'ok';
  const receiptAttempts: ReceivedReceipt[] = [];
  const recordedReceipts: ReceivedReceipt[] = [];

  const server = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    const method = req.method ?? 'GET';
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const chunks: Buffer[] = [];
    for await (const chunk of req) {
      chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    }
    const rawBody = Buffer.concat(chunks).toString('utf8');
    let parsedBody: Record<string, unknown> = {};
    if (rawBody.trim()) {
      try {
        parsedBody = JSON.parse(rawBody) as Record<string, unknown>;
      } catch {
        parsedBody = {};
      }
    }

    const sendJson = (status: number, body: unknown) => {
      res.statusCode = status;
      res.setHeader('Content-Type', 'application/json; charset=utf-8');
      res.end(JSON.stringify(body));
    };

    if (method === 'GET' && url.pathname === '/health') {
      sendJson(200, { ok: true, service: 'mock-mdn-agents' });
      return;
    }

    const getMatch = /^\/api\/fde\/proposals\/([a-zA-Z0-9._:-]+)$/.exec(url.pathname);
    if (method === 'GET' && getMatch) {
      const proposal = options.proposals.get(getMatch[1]!);
      if (!proposal) {
        sendJson(404, { error: 'Proposal not found' });
        return;
      }
      sendJson(200, proposal);
      return;
    }

    const receiptMatch = /^\/api\/fde\/proposals\/([a-zA-Z0-9._:-]+)\/apply-receipt$/.exec(url.pathname);
    if (method === 'POST' && receiptMatch) {
      const proposalId = receiptMatch[1]!;
      const proposal = options.proposals.get(proposalId);
      const entry: ReceivedReceipt = {
        proposalId,
        idempotencyKey: typeof req.headers['idempotency-key'] === 'string' ? req.headers['idempotency-key'] : undefined,
        xIdempotencyKey: typeof req.headers['x-idempotency-key'] === 'string' ? req.headers['x-idempotency-key'] : undefined,
        body: parsedBody,
      };
      receiptAttempts.push(entry);

      if (receiptMode === 'fail_500') {
        sendJson(500, { error: 'Simulated MDN-Agents upstream failure during apply-receipt' });
        return;
      }
      if (!proposal) {
        sendJson(404, { error: 'Proposal not found' });
        return;
      }
      if (proposal.status !== 'approved' || parsedBody.expected_artifact_digest !== proposal.artifact_digest) {
        sendJson(409, { error: 'Cannot record apply receipt' });
        return;
      }
      Object.assign(proposal, {
        status: 'applied',
        execution_receipt: { ...parsedBody, artifact_digest: proposal.artifact_digest, digest_verified: true },
      });
      recordedReceipts.push(entry);
      if (receiptMode === 'committed_500') {
        sendJson(500, { error: 'Simulated error after persisting immutable receipt' });
        return;
      }
      sendJson(200, proposal);
      return;
    }

    sendJson(404, { error: `Unhandled route ${method} ${url.pathname}` });
  });

  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const port = (server.address() as AddressInfo).port;
  return {
    baseUrl: `http://127.0.0.1:${port}`,
    setReceiptMode(mode: typeof receiptMode) {
      receiptMode = mode;
    },
    receiptAttempts,
    recordedReceipts,
    close: () =>
      new Promise<void>(resolve => {
        server.closeAllConnections?.();
        server.close(() => resolve());
      }),
  };
}

async function startMockMlComputeServer(secretToken: string) {
  let requestCount = 0;
  const receivedCalls: Array<{
    path: string;
    headers: Record<string, string | string[] | undefined>;
    body: Record<string, unknown>;
  }> = [];

  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      requestCount += 1;
      const body = chunks.length > 0 ? (JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown>) : {};
      receivedCalls.push({ path: req.url ?? '/', headers: req.headers, body });

      if (req.headers.authorization !== `Bearer ${secretToken}`) {
        res.statusCode = 401;
        res.setHeader('content-type', 'application/json');
        res.end(JSON.stringify({ error: 'unauthorized' }));
        return;
      }
      const input = (body.input && typeof body.input === 'object' ? body.input : {}) as {
        dealId?: string;
        amount?: number;
      };
      const amount = Number(input.amount ?? 0);
      const riskScore = amount >= 100000 ? 0.94 : amount >= 25000 ? 0.51 : 0.14;
      res.statusCode = 200;
      res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify({
        dealId: String(input.dealId ?? 'unknown'),
        riskScore,
        model: 'deal-risk-xgb-v3',
        path: req.url ?? '/',
      }));
    });
  });

  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const port = (server.address() as AddressInfo).port;
  return {
    baseUrl: `http://127.0.0.1:${port}`,
    getRequestCount: () => requestCount,
    receivedCalls,
    close: () =>
      new Promise<void>(resolve => {
        server.closeAllConnections?.();
        server.close(() => resolve());
      }),
  };
}

const VALID_WORKSHOP_SPEC = {
  id: 'item90-deal-board',
  title: 'Deal Command Board',
  version: '1.0.0',
  description: 'Commercial deal review board',
  objectType: 'CustomerDeal',
  kpis: [{ id: 'all-deals', title: 'All Deals', objectType: 'CustomerDeal', metric: 'count', where: {} }],
  columns: ['dealId', 'customerName', 'status', 'dealAmount'],
  filters: [{ property: 'status', label: 'Stage', op: 'eq', values: ['negotiation', 'won'] }],
  inspectorFields: ['dealId', 'customerName', 'status', 'dealAmount'],
  actions: [],
};

const CALLABLE_FDE_FN_SOURCE = `function classifyDealRisk(row: { dealId: string; dealAmount: number; status: string }) {
  const amount = Number(row.dealAmount ?? 0);
  const status = String(row.status ?? '').toLowerCase();
  const riskTier = status === 'won' ? 'low' : amount >= 100000 ? 'high' : 'medium';
  return { dealId: row.dealId, dealAmount: amount, status, riskTier };
}`;

const CALLABLE_FDE_FN_TESTS = [
  {
    name: 'won deal is low risk',
    input: { dealId: 'D-1', dealAmount: 240000, status: 'won' },
    expectedOutput: { dealId: 'D-1', dealAmount: 240000, status: 'won', riskTier: 'low' },
  },
  {
    name: '100k negotiation deal is high risk',
    input: { dealId: 'D-2', dealAmount: 100000, status: 'negotiation' },
    expectedOutput: { dealId: 'D-2', dealAmount: 100000, status: 'negotiation', riskTier: 'high' },
  },
];

const ML_BRIDGE_FDE_FN_SOURCE = `async function scoreDealMlFde(
  row: { dealId: string; dealAmount: number },
  ctx: { compute: { invoke: (req: { name: string; input: Record<string, unknown> }) => Promise<{ result?: { riskScore?: number; model?: string } }> } },
) {
  const res = await ctx.compute.invoke({
    name: 'deal-ml-scorer',
    input: { dealId: row.dealId, amount: row.dealAmount },
  });
  const score = Number(res?.result?.riskScore ?? 0);
  return {
    dealId: row.dealId,
    mlRiskScore: score,
    model: String(res?.result?.model ?? 'unknown'),
    band: score >= 0.8 ? 'critical' : score >= 0.4 ? 'watch' : 'normal',
  };
}`;

const ML_BRIDGE_FDE_FN_TESTS = [
  {
    name: 'high ML score maps to critical band',
    input: { dealId: 'D-ML-1', dealAmount: 180000 },
    mockCompute: {
      'deal-ml-scorer': { riskScore: 0.94, model: 'deal-risk-xgb-v3' },
    },
    expectedOutput: {
      dealId: 'D-ML-1',
      mlRiskScore: 0.94,
      model: 'deal-risk-xgb-v3',
      band: 'critical',
    },
  },
];

const UNBOUND_ML_FDE_FN_SOURCE = `async function callUnboundMlFde(
  row: { dealId: string; dealAmount: number },
  ctx: { compute: { invoke: (req: { name: string; input: Record<string, unknown> }) => Promise<{ result?: { riskScore?: number } }> } },
) {
  const res = await ctx.compute.invoke({
    name: 'deal-ml-scorer',
    input: { dealId: row.dealId, amount: row.dealAmount },
  });
  return { dealId: row.dealId, score: Number(res?.result?.riskScore ?? 0) };
}`;

function stubFunctionHandlers(): Map<string, FunctionHandler> {
  return new Map<string, FunctionHandler>([
    ['ScoreDealWithMl', async () => ({ dealId: 'stub', primary: {}, primaryInvocationId: 'stub', baseline: {} })],
    ['CallRestrictedMl', async () => ({ restrictedResult: {}, invocationId: 'stub' })],
  ]);
}

test('Item #90.1 — Durable PG Apply Receipt Outbox: 500 upstream failure -> restart-safe 409 replay protection -> exponential backoff -> reconcile to recorded', async t => {
  const f = await fixture();
  t.after(f.close);

  const doc = item90Ontology('1');
  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, doc.id);
  const caps = assembleRuntime(f.db, doc.functionTypes, stubFunctionHandlers(), new Map());
  const published = await metadata.publish(doc, caps, f.publisher);

  const adminToken = 'item90-outbox-admin-token-'.repeat(2);
  const adminPrincipal: Principal = {
    owner: 'admin-outbox',
    scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
  };
  await setGrants(f.db, adminPrincipal.owner, [
    ...businessGrants(published),
    { resource: doc.id, permission: 'view_definition' },
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);

  const artifactJson = {
    kind: 'workshop_view',
    ontology: doc.id,
    base_release_digest: published.release,
    view_spec: VALID_WORKSHOP_SPEC,
  };
  const artifactDigest = computeCanonicalArtifactDigest(artifactJson);
  const proposals = new Map<string, MockProposal>([
    [
      'prop-outbox-1',
      {
        id: 'prop-outbox-1',
        run_id: 'run-outbox-1',
        status: 'approved',
        artifact_kind: 'workshop_view',
        title: 'Commercial Deal Board',
        summary: 'Workshop view persisted with durable outbox',
        artifact: artifactJson,
        artifact_digest: artifactDigest,
        created_by: 'author-fde',
        approved_by: 'reviewer-human',
        review_note: 'Approved for production board',
      },
    ],
  ]);

  const mockAgents = await startMockMdnAgents({
    proposals,
    initialReceiptMode: 'fail_500',
  });
  t.after(mockAgents.close);

  const startGateway = async () => {
    const config = readConfig({
      DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
      EIGOS_AUTH_MODE: 'development',
      EIGOS_DEV_TOKEN: adminToken,
    });
    const runtime = { ...assembleRuntime(f.db, doc.functionTypes, stubFunctionHandlers(), new Map()), projectTaskResult: (r: unknown) => r };
    const aiFde: WorkbenchAiFdeProxyOptions = {
      baseUrl: mockAgents.baseUrl,
      token: 'mock-aifde-operator-token',
      outboxReconcileIntervalMs: 0,
      outboxBaseBackoffMs: 250,
    };
    const host = createHostApp(
      config,
      f.db,
      runtime,
      doc.id,
      async supplied => {
        if (supplied === adminToken) return adminPrincipal;
        throw new Error('Unauthorized');
      },
      undefined,
      { aiFde, licenseGate: false, warmKernel: false },
    );
    const server = host.app.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    return {
      baseUrl,
      close: () =>
      new Promise<void>(resolve => {
        server.closeAllConnections?.();
        server.close(() => resolve());
      }),
    };
  };

  // Boot gateway instance #1 and apply while MDN-Agents receipt endpoint fails with HTTP 500
  const gw1 = await startGateway();
  let gw1Closed = false;
  t.after(async () => {
    if (!gw1Closed) await gw1.close();
  });
  const applyRes = await fetch(`${gw1.baseUrl}/workbench/aifde/proposals/prop-outbox-1/apply`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      expectedArtifactDigest: artifactDigest,
      expectedBaseReleaseDigest: published.release,
    }),
  });
  const applyBody = (await applyRes.json()) as Record<string, unknown>;
  assert.equal(applyRes.status, 200, `Expected 200 on local apply with pending outbox, got ${applyRes.status}: ${JSON.stringify(applyBody)}`);
  assert.equal(applyBody.ok, true);
  assert.equal(applyBody.outboxPersisted, true);
  assert.equal(applyBody.outboxBackend, 'postgres');
  assert.equal(applyBody.receiptRecorded, false);
  assert.equal(applyBody.receiptStatus, 'pending');
  assert.equal(applyBody.attemptCount, 1);
  assert.equal(typeof applyBody.nextRetryAt, 'string');
  assert.match(String(applyBody.lastError ?? ''), /500/);

  // Verify durable PostgreSQL row exists
  const dbRows = (
    await f.db.query<Record<string, unknown>>(
      `SELECT proposal_id, artifact_digest, artifact_kind, applied_by, receipt_status, attempt_count, next_retry_at, recorded_at,
              receipt_payload_json
       FROM ${f.db.schema}.aifde_apply_outbox
       WHERE proposal_id = $1 AND artifact_digest = $2`,
      ['prop-outbox-1', artifactDigest],
    )
  ).rows;
  assert.equal(dbRows.length, 1);
  assert.equal(dbRows[0]!.receipt_status, 'pending');
  assert.equal(Number(dbRows[0]!.attempt_count), 1);
  assert.ok(dbRows[0]!.next_retry_at !== null);
  assert.equal(dbRows[0]!.recorded_at, null);
  assert.equal((dbRows[0]!.receipt_payload_json as Record<string, unknown>).artifact_digest, artifactDigest);
  assert.equal((dbRows[0]!.receipt_payload_json as Record<string, unknown>).expected_artifact_digest, undefined);

  // Inspect GET /workbench/aifde/apply-outbox on instance #1
  const outbox1Res = await fetch(`${gw1.baseUrl}/workbench/aifde/apply-outbox`, {
    headers: { Authorization: `Bearer ${adminToken}` },
  });
  assert.equal(outbox1Res.status, 200);
  const outbox1 = (await outbox1Res.json()) as {
    durable: boolean;
    backend: string;
    pendingCount: number;
    recordedCount: number;
    items: Array<{ proposalId: string; artifactDigest: string; receiptStatus: string; attemptCount: number }>;
  };
  assert.equal(outbox1.durable, true);
  assert.equal(outbox1.backend, 'postgres');
  assert.equal(outbox1.pendingCount, 1);
  assert.equal(outbox1.recordedCount, 0);
  assert.equal(outbox1.items[0]?.proposalId, 'prop-outbox-1');
  assert.equal(outbox1.items[0]?.receiptStatus, 'pending');

  // SIMULATE FULL PROCESS RESTART: close gateway #1 and spin up a brand new gateway #2 against the same PG DB
  await gw1.close();
  gw1Closed = true;
  const gw2 = await startGateway();
  t.after(gw2.close);

  // Replay MUST be rejected with 409 even after full restart (and while MDN-Agents still thinks status='approved')!
  const replayRes = await fetch(`${gw2.baseUrl}/workbench/aifde/proposals/prop-outbox-1/apply`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      expectedArtifactDigest: artifactDigest,
      expectedBaseReleaseDigest: published.release,
    }),
  });
  const replayBody = (await replayRes.json()) as Record<string, unknown>;
  assert.equal(replayRes.status, 409, `Expected 409 replay rejection after restart, got ${replayRes.status}: ${JSON.stringify(replayBody)}`);
  assert.equal(replayBody.code, 'proposal_already_applied');
  assert.equal(replayBody.outboxDurable, true);
  assert.equal(replayBody.receiptStatus, 'pending');

  // On-demand reconcile while MDN-Agents is still returning 500 -> increments attemptCount & advances backoff
  const recFailRes = await fetch(`${gw2.baseUrl}/workbench/aifde/apply-outbox/reconcile`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({ dueOnly: false }),
  });
  assert.equal(recFailRes.status, 200);
  const recFail = (await recFailRes.json()) as {
    attempted: number;
    recorded: number;
    failed: number;
    pendingCount: number;
    results: Array<{ attemptCount: number; nextRetryAt: string | null }>;
  };
  assert.equal(recFail.attempted, 1);
  assert.equal(recFail.recorded, 0);
  assert.equal(recFail.failed, 1);
  assert.equal(recFail.pendingCount, 1);
  assert.equal(recFail.results[0]?.attemptCount, 2);
  assert.ok(recFail.results[0]?.nextRetryAt);

  const reconcile = () => fetch(`${gw2.baseUrl}/workbench/aifde/apply-outbox/reconcile`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({ dueOnly: false }),
  });
  mockAgents.setReceiptMode('committed_500');
  const commit = await reconcile();
  assert.equal((await commit.json()).pendingCount, 1);
  assert.equal(proposals.get('prop-outbox-1')?.status, 'applied');

  // The receipt already committed. A replay POST returns 409 and the retry must read it back.
  mockAgents.setReceiptMode('ok');
  const appliedProposal = proposals.get('prop-outbox-1')!;
  const originalReceipt = Reflect.get(appliedProposal, 'execution_receipt');
  Reflect.set(appliedProposal, 'execution_receipt', { ...originalReceipt, result: { installation_id: 'another-installation' } });
  const wrong = await reconcile();
  assert.equal((await wrong.json()).pendingCount, 1);
  Reflect.set(appliedProposal, 'execution_receipt', originalReceipt);
  const recOkRes = await reconcile();
  assert.equal(recOkRes.status, 200);
  const recOk = (await recOkRes.json()) as {
    attempted: number;
    recorded: number;
    failed: number;
    pendingCount: number;
    recordedCount: number;
    results: Array<{ receiptStatus: string; attemptCount: number; lastError: string | null }>;
  };
  assert.equal(recOk.attempted, 1);
  assert.equal(recOk.recorded, 1);
  assert.equal(recOk.failed, 0);
  assert.equal(recOk.pendingCount, 0);
  assert.equal(recOk.recordedCount, 1);
  assert.equal(recOk.results[0]?.receiptStatus, 'recorded');
  assert.equal(recOk.results[0]?.lastError, null);

  // Verify idempotency key headers were sent consistently across initial attempt & reconcile retries
  assert.equal(mockAgents.recordedReceipts.length, 1);
  const delivered = mockAgents.recordedReceipts[0]!;
  assert.ok(delivered.idempotencyKey && delivered.idempotencyKey.startsWith('aifde-receipt:'));
  assert.equal(delivered.idempotencyKey, delivered.xIdempotencyKey);
  assert.equal(mockAgents.receiptAttempts[0]?.idempotencyKey, delivered.idempotencyKey);
  for (const attempt of mockAgents.receiptAttempts) {
    assert.equal(attempt.body.expected_artifact_digest, artifactDigest);
    assert.equal(attempt.body.artifact_digest, undefined);
  }

  // Verify GET /workbench/aifde/apply-outbox now confirms 0 pending receipts!
  const outboxFinalRes = await fetch(`${gw2.baseUrl}/workbench/aifde/apply-outbox`, {
    headers: { Authorization: `Bearer ${adminToken}` },
  });
  assert.equal(outboxFinalRes.status, 200);
  const outboxFinal = (await outboxFinalRes.json()) as {
    pendingCount: number;
    recordedCount: number;
    items: Array<{ receiptStatus: string; recordedAt: string | null }>;
  };
  assert.equal(outboxFinal.pendingCount, 0);
  assert.equal(outboxFinal.recordedCount, 1);
  assert.equal(outboxFinal.items[0]?.receiptStatus, 'recorded');
  assert.ok(outboxFinal.items[0]?.recordedAt);

  // Replay after recorded still rejected with 409
  const replayAfterRecorded = await fetch(`${gw2.baseUrl}/workbench/aifde/proposals/prop-outbox-1/apply`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      expectedArtifactDigest: artifactDigest,
      expectedBaseReleaseDigest: published.release,
    }),
  });
  assert.equal(replayAfterRecorded.status, 409);
});

test('Item #90.2 — Durable SQLite Apply Outbox survives close/reopen, escalates retryable status, and reconciles cleanly', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'mdn-foundry-outbox-sqlite-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const dbPath = join(dir, 'aifde-outbox.sqlite');
  const digestHex = createHash('sha256').update('sqlite-artifact-v1').digest('hex');

  const store1 = new SqliteAiFdeApplyOutboxStore(dbPath);
  await store1.initialize();
  assert.equal(store1.backend, 'sqlite');
  assert.equal(store1.durable, true);

  const inserted = await store1.recordApplied({
    proposalId: 'prop-sqlite-1',
    artifactDigest: digestHex,
    artifactKind: 'wasm_function',
    appliedBy: 'admin-sqlite',
    applyResult: { ok: true, callable: true },
    receiptPayload: { proposalId: 'prop-sqlite-1', artifactDigest: digestHex },
  });
  assert.equal(inserted.created, true);
  assert.equal(inserted.record.receiptStatus, 'pending');
  assert.equal(inserted.record.attemptCount, 0);

  const failed1 = await store1.markAttemptFailed('prop-sqlite-1', digestHex, 'upstream 503', {
    baseBackoffMs: 100,
    maxAttemptsBeforeFailedRetryable: 2,
  });
  assert.equal(failed1?.receiptStatus, 'pending');
  assert.equal(failed1?.attemptCount, 1);
  assert.ok(failed1?.nextRetryAt);
  store1.close();

  // Reopen a brand new SQLite store instance against the same file (restart simulation)
  const store2 = new SqliteAiFdeApplyOutboxStore(dbPath);
  t.after(() => store2.close());
  const existing = await store2.findExisting('prop-sqlite-1', digestHex);
  assert.ok(existing, 'Expected SQLite outbox row to survive process restart');
  assert.equal(existing.attemptCount, 1);
  assert.equal(existing.receiptStatus, 'pending');
  assert.equal(existing.lastError, 'upstream 503');

  // 2nd failure transitions to failed_retryable while staying retryable via listRetryable()
  const failed2 = await store2.markAttemptFailed('prop-sqlite-1', digestHex, 'upstream timeout', {
    baseBackoffMs: 100,
    maxAttemptsBeforeFailedRetryable: 2,
  });
  assert.equal(failed2?.receiptStatus, 'failed_retryable');
  assert.equal(failed2?.attemptCount, 2);

  const retryable = await store2.listRetryable({ dueOnly: false });
  assert.equal(retryable.length, 1);
  assert.equal(retryable[0]!.receiptStatus, 'failed_retryable');

  const recorded = await store2.markRecorded('prop-sqlite-1', digestHex, 'apply-receipt');
  assert.equal(recorded?.receiptStatus, 'recorded');
  assert.ok(recorded?.recordedAt);
  assert.equal(recorded?.lastError, null);

  const summary = await store2.summary();
  assert.equal(summary.total, 1);
  assert.equal(summary.unrecorded, 0);
  assert.equal(summary.recorded, 1);
});

test('Item #90.3 — Real Callable FDE wasm_function Binding + Restart + Digest Tamper Fail-Closed + Sandbox Isolation + Governed ML Compute Bridge', async t => {
  const f = await fixture();
  t.after(f.close);

  const mlSecret = 'item90-ml-secret-token-xyz';
  const mlServer = await startMockMlComputeServer(mlSecret);
  t.after(mlServer.close);

  const doc = item90Ontology('1');
  const buildCapabilities = () =>
    assembleRuntime(
      f.db,
      doc.functionTypes,
      new Map<string, FunctionHandler>([
        [
          'ScoreDealWithMl',
          async (input, ctx) => {
            assert.ok(ctx.compute, 'Expected governed context.compute bridge on FunctionContext');
            const dealId = String(input.dealId ?? 'D-0');
            const amount = Number(input.amount ?? 0);
            const full = await ctx.compute.invoke({
              name: 'deal-ml-scorer',
              input: { dealId, amount },
              ...(typeof input.idempotencyKey === 'string' ? { idempotencyKey: input.idempotencyKey } : {}),
            });
            // Also verify 2-argument shorthand context.compute.invoke(name, input)
            const shorthand = await ctx.compute.invoke('deal-ml-scorer', { dealId, amount: 5000 });
            return {
              dealId,
              primary: full.result,
              primaryInvocationId: full.id,
              baseline: shorthand.result,
            };
          },
        ],
        [
          'CallRestrictedMl',
          async (input, ctx) => {
            assert.ok(ctx.compute, 'Expected governed context.compute bridge on FunctionContext');
            const res = await ctx.compute.invoke({
              name: 'restricted-ml-scorer',
              input: { dealId: String(input.dealId ?? 'D-R'), amount: Number(input.amount ?? 0) },
            });
            return { restrictedResult: res.result, invocationId: res.id };
          },
        ],
      ]),
      new Map(),
    );

  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, doc.id);
  const initialCaps = buildCapabilities();
  const published = await metadata.publish(doc, initialCaps, f.publisher);

  const adminToken = 'item90-fn-admin-token-'.repeat(2);
  const viewerToken = 'item90-fn-viewer-token-'.repeat(2);
  const adminPrincipal: Principal = {
    owner: 'admin-item90-fn',
    scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
  };
  const viewerPrincipal: Principal = {
    owner: 'viewer-item90-fn',
    scopes: ['ontology:read'],
  };
  await setGrants(f.db, adminPrincipal.owner, [
    ...businessGrants(published),
    { resource: doc.id, permission: 'view_definition' },
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  await setGrants(f.db, viewerPrincipal.owner, [
    { resource: doc.id, permission: 'view_definition' },
  ]);
  // Give adminPrincipal initial FINANCE_RESTRICTED marking so it can register the restricted ML endpoint
  await f.db.query(
    `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
     VALUES ($1, 'marking', 'FINANCE_RESTRICTED') ON CONFLICT DO NOTHING`,
    [adminPrincipal.owner],
  );

  // Prepare approved FDE function proposals
  const syncFnSourceDigest = createHash('sha256').update(CALLABLE_FDE_FN_SOURCE, 'utf8').digest('hex');
  const syncFnArtifact = {
    kind: 'wasm_function',
    ontology: doc.id,
    base_release_digest: published.release,
    name: 'classifyDealRisk',
    function_kind: 'row_transform',
    language: 'typescript',
    version: '1.0.0',
    description: 'Pure TS deal risk classifier',
    source: CALLABLE_FDE_FN_SOURCE,
    source_digest: syncFnSourceDigest,
    test_cases: CALLABLE_FDE_FN_TESTS,
    target_object_type: 'CustomerDeal',
  };
  const syncFnDigest = computeCanonicalArtifactDigest(syncFnArtifact);

  const mlFnSourceDigest = createHash('sha256').update(ML_BRIDGE_FDE_FN_SOURCE, 'utf8').digest('hex');
  const mlFnArtifact = {
    kind: 'wasm_function',
    ontology: doc.id,
    base_release_digest: published.release,
    name: 'scoreDealMlFde',
    function_kind: 'query_function',
    language: 'typescript',
    version: '1.0.0',
    description: 'Async FDE function calling governed ML compute endpoint',
    source: ML_BRIDGE_FDE_FN_SOURCE,
    source_digest: mlFnSourceDigest,
    test_cases: ML_BRIDGE_FDE_FN_TESTS,
    target_object_type: 'CustomerDeal',
  };
  const mlFnDigest = computeCanonicalArtifactDigest(mlFnArtifact);

  const unboundFnSourceDigest = createHash('sha256').update(UNBOUND_ML_FDE_FN_SOURCE, 'utf8').digest('hex');
  const unboundFnArtifact = {
    kind: 'wasm_function',
    ontology: doc.id,
    base_release_digest: published.release,
    name: 'callUnboundMlFde',
    function_kind: 'query_function',
    language: 'typescript',
    version: '1.0.0',
    description: 'FDE function invoking unbound compute endpoint',
    source: UNBOUND_ML_FDE_FN_SOURCE,
    source_digest: unboundFnSourceDigest,
    test_cases: [
      {
        name: 'unbound mock check',
        input: { dealId: 'D-U', dealAmount: 50000 },
        mockCompute: { 'deal-ml-scorer': { riskScore: 0.51 } },
        expectedOutput: { dealId: 'D-U', score: 0.51 },
      },
    ],
    target_object_type: 'CustomerDeal',
  };
  const unboundFnDigest = computeCanonicalArtifactDigest(unboundFnArtifact);

  const proposals = new Map<string, MockProposal>([
    [
      'prop-fn-callable',
      {
        id: 'prop-fn-callable',
        run_id: 'run-fn-1',
        status: 'approved',
        artifact_kind: 'wasm_function',
        title: 'Callable Deal Risk Function',
        summary: 'Pure TS deal risk classifier bound into active runtime',
        artifact: syncFnArtifact,
        artifact_digest: syncFnDigest,
        created_by: 'author-fde',
        approved_by: 'reviewer-human',
      },
    ],
    [
      'prop-fn-ml-bridge',
      {
        id: 'prop-fn-ml-bridge',
        run_id: 'run-fn-2',
        status: 'approved',
        artifact_kind: 'wasm_function',
        title: 'FDE Async Function with ML Compute Bridge',
        summary: 'Invokes governed ML endpoint via ctx.compute.invoke',
        artifact: mlFnArtifact,
        artifact_digest: mlFnDigest,
        created_by: 'author-fde',
        approved_by: 'reviewer-human',
      },
    ],
    [
      'prop-fn-unbound-ml',
      {
        id: 'prop-fn-unbound-ml',
        run_id: 'run-fn-3',
        status: 'approved',
        artifact_kind: 'wasm_function',
        title: 'Unbound ML Caller',
        summary: 'Function not listed in endpoint boundFunctions',
        artifact: unboundFnArtifact,
        artifact_digest: unboundFnDigest,
        created_by: 'author-fde',
        approved_by: 'reviewer-human',
      },
    ],
  ]);

  const mockAgents = await startMockMdnAgents({ proposals, initialReceiptMode: 'ok' });
  t.after(mockAgents.close);

  const startGateway = async () => {
    const config = readConfig({
      DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
      EIGOS_AUTH_MODE: 'development',
      EIGOS_DEV_TOKEN: adminToken,
    });
    const runtime = { ...buildCapabilities(), projectTaskResult: (r: unknown) => r };
    const host = createHostApp(
      config,
      f.db,
      runtime,
      doc.id,
      async supplied => {
        if (supplied === adminToken) return adminPrincipal;
        if (supplied === viewerToken) return viewerPrincipal;
        throw new Error('Unauthorized');
      },
      undefined,
      {
        dataConnections: {
          allowedInputRoots: [],
          snapshotStorageRoot: tmpdir(),
          allowLocalHttp: true,
          secrets: {
            async get(ref: string) {
              if (ref === 'vault:ml/deal-scorer#token') return mlSecret;
              throw new Error(`Unknown secret ${ref}`);
            },
          },
        },
        aiFde: {
          baseUrl: mockAgents.baseUrl,
          token: 'mock-aifde-operator-token',
          outboxReconcileIntervalMs: 0,
        },
        licenseGate: false,
        warmKernel: false,
      },
    );
    const server = host.app.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    return {
      baseUrl,
      close: () =>
      new Promise<void>(resolve => {
        server.closeAllConnections?.();
        server.close(() => resolve());
      }),
    };
  };

  const gw1 = await startGateway();
  let gw1Closed = false;
  t.after(async () => {
    if (!gw1Closed) await gw1.close();
  });

  const adminClient = new OntologyClient({ baseUrl: gw1.baseUrl, token: adminToken, ontology: doc.id });

  // 1. Register ML compute endpoints (standard + FINANCE_RESTRICTED)
  await adminClient.registerComputeEndpoint({
    name: 'deal-ml-scorer',
    version: '1.0.0',
    kind: 'ml_model',
    executionMode: 'sync',
    endpointUrl: `${mlServer.baseUrl}/score`,
    secretRef: 'vault:ml/deal-scorer#token',
    boundFunctions: ['ScoreDealWithMl'],
  });
  await adminClient.registerComputeEndpoint({
    name: 'restricted-ml-scorer',
    version: '1.0.0',
    kind: 'ml_model',
    executionMode: 'sync',
    endpointUrl: `${mlServer.baseUrl}/restricted-score`,
    secretRef: 'vault:ml/deal-scorer#token',
    classification: { sensitivity: 'RESTRICTED', compartments: ['FINANCE_RESTRICTED'] },
    boundFunctions: ['CallRestrictedMl'],
  });

  // 2. Built-in Ontology Function calls context.compute.invoke(...) -> succeeds + records compute_invocations & execution_trace!
  const builtinFnRes = await fetch(`${gw1.baseUrl}/ontology/functions`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      ontology: doc.id,
      function: 'ScoreDealWithMl',
      input: { dealId: 'D-BUILTIN-1', amount: 220000, idempotencyKey: 'ml-key-1' },
    }),
  });
  const builtinFnBody = (await builtinFnRes.json()) as {
    dealId: string;
    primary: { riskScore: number; model: string };
    primaryInvocationId: string;
    baseline: { riskScore: number };
  };
  assert.equal(builtinFnRes.status, 200, `Expected 200 for ScoreDealWithMl, got ${builtinFnRes.status}: ${JSON.stringify(builtinFnBody)}`);
  assert.equal(builtinFnBody.primary.riskScore, 0.94);
  assert.equal(builtinFnBody.primary.model, 'deal-risk-xgb-v3');
  assert.equal(builtinFnBody.baseline.riskScore, 0.14);
  assert.ok(builtinFnBody.primaryInvocationId);

  // Verify compute_invocations & execution_trace audit records
  const invRows = (
    await f.db.query<Record<string, unknown>>(
      `SELECT id, status, function_name, input_digest, output_digest
       FROM ${f.db.schema}.compute_invocations
       WHERE id = $1`,
      [builtinFnBody.primaryInvocationId],
    )
  ).rows;
  assert.equal(invRows.length, 1);
  assert.equal(invRows[0]!.status, 'succeeded');
  assert.equal(invRows[0]!.function_name, 'ScoreDealWithMl');
  assert.ok(invRows[0]!.input_digest);
  assert.ok(invRows[0]!.output_digest);

  const traceRows = await f.db.withOwner(adminPrincipal.owner, async () =>
    (
      await f.db.query<{ event: Record<string, unknown> }>(
        `SELECT event FROM ${f.db.schema}.execution_trace
         WHERE owner = $1 AND release = $2 AND event->>'kind' = 'compute'`,
        [adminPrincipal.owner, published.release],
      )
    ).rows,
  );
  assert.ok(
    traceRows.some(
      r =>
        r.event.endpointName === 'deal-ml-scorer' &&
        r.event.functionName === 'ScoreDealWithMl' &&
        r.event.status === 'succeeded',
    ),
    `Expected execution_trace kind='compute' entry for ScoreDealWithMl, got ${JSON.stringify(traceRows)}`,
  );

  // 3. Classification enforcement on context.compute.invoke: revoke FINANCE_RESTRICTED -> 403 + ZERO outbound HTTP!
  await f.db.query(
    `DELETE FROM ${f.db.schema}.security_memberships WHERE subject = $1 AND kind = 'marking' AND name = 'FINANCE_RESTRICTED'`,
    [adminPrincipal.owner],
  );
  const reqCountBeforeRestricted = mlServer.getRequestCount();
  const deniedRestrictedRes = await fetch(`${gw1.baseUrl}/ontology/functions`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      ontology: doc.id,
      function: 'CallRestrictedMl',
      input: { dealId: 'D-SEC-1', amount: 300000 },
    }),
  });
  assert.equal(deniedRestrictedRes.status, 403, 'Expected 403 PermissionDenied when principal lacks FINANCE_RESTRICTED marking');
  assert.equal(mlServer.getRequestCount(), reqCountBeforeRestricted, 'Classification check MUST fail closed before making any outbound HTTP call');

  // Restore FINANCE_RESTRICTED marking -> succeeds with 200!
  await f.db.query(
    `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
     VALUES ($1, 'marking', 'FINANCE_RESTRICTED') ON CONFLICT DO NOTHING`,
    [adminPrincipal.owner],
  );
  const allowedRestrictedRes = await fetch(`${gw1.baseUrl}/ontology/functions`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      ontology: doc.id,
      function: 'CallRestrictedMl',
      input: { dealId: 'D-SEC-1', amount: 300000 },
    }),
  });
  assert.equal(allowedRestrictedRes.status, 200);
  const allowedRestrictedBody = (await allowedRestrictedRes.json()) as { restrictedResult: { riskScore: number } };
  assert.equal(allowedRestrictedBody.restrictedResult.riskScore, 0.94);

  // 4. Governed-apply approved FDE wasm_function `classifyDealRisk` -> immediately callable via POST /ontology/functions!
  const applyFnRes = await fetch(`${gw1.baseUrl}/workbench/aifde/proposals/prop-fn-callable/apply`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      expectedArtifactDigest: syncFnDigest,
      expectedBaseReleaseDigest: published.release,
    }),
  });
  const applyFnBody = (await applyFnRes.json()) as {
    ok: boolean;
    result: { callable: boolean; functionDigest: string; runtime_kind: string };
  };
  assert.equal(applyFnRes.status, 200, `Expected 200 applying classifyDealRisk, got ${applyFnRes.status}: ${JSON.stringify(applyFnBody)}`);
  assert.equal(applyFnBody.ok, true);
  assert.equal(applyFnBody.result.callable, true);
  assert.match(applyFnBody.result.functionDigest, /^[0-9a-f]{64}$/);
  assert.equal(applyFnBody.result.runtime_kind, 'sandbox_js');

  const invokeFnRes = await fetch(`${gw1.baseUrl}/ontology/functions`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      ontology: doc.id,
      function: 'classifyDealRisk',
      input: { dealId: 'D-900', dealAmount: 250000, status: 'negotiation' },
    }),
  });
  const invokeFnBody = (await invokeFnRes.json()) as {
    output: { dealId: string; dealAmount: number; status: string; riskTier: string };
    function: string;
    runtimeKind: string;
    functionDigest: string;
    provenance: { functionDigest: string; proposalId?: string };
  };
  assert.equal(invokeFnRes.status, 200, `Expected 200 invoking classifyDealRisk, got ${invokeFnRes.status}: ${JSON.stringify(invokeFnBody)}`);
  assert.deepEqual(invokeFnBody.output, {
    dealId: 'D-900',
    dealAmount: 250000,
    status: 'negotiation',
    riskTier: 'high',
  });
  assert.equal(invokeFnBody.function, 'classifyDealRisk');
  assert.equal(invokeFnBody.runtimeKind, 'sandbox_js');
  assert.equal(invokeFnBody.functionDigest, applyFnBody.result.functionDigest);
  assert.equal(invokeFnBody.provenance.functionDigest, applyFnBody.result.functionDigest);
  assert.equal(invokeFnBody.provenance.proposalId, 'prop-fn-callable');

  // Unauthorized viewerPrincipal (no execute_function or edit_definition) MUST receive 403!
  const unauthInvokeRes = await fetch(`${gw1.baseUrl}/ontology/functions`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${viewerToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      ontology: doc.id,
      function: 'classifyDealRisk',
      input: { dealId: 'D-900', dealAmount: 250000, status: 'negotiation' },
    }),
  });
  assert.equal(unauthInvokeRes.status, 403, 'Expected 403 when viewer without execute_function/edit_definition invokes FDE function');

  // 5. Approved async FDE function `scoreDealMlFde` calling governed `ctx.compute.invoke(...)` end-to-end!
  const applyMlFnRes = await fetch(`${gw1.baseUrl}/workbench/aifde/proposals/prop-fn-ml-bridge/apply`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      expectedArtifactDigest: mlFnDigest,
      expectedBaseReleaseDigest: published.release,
    }),
  });
  const applyMlFnBody = (await applyMlFnRes.json()) as {
    ok: boolean;
    result: { functionDigest: string; callable: boolean };
  };
  assert.equal(applyMlFnRes.status, 200, `Expected 200 applying scoreDealMlFde, got ${applyMlFnRes.status}: ${JSON.stringify(applyMlFnBody)}`);
  assert.equal(applyMlFnBody.result.callable, true);

  // Bind the newly applied FDE function name onto `deal-ml-scorer` via ComputeRegistry.register
  await adminClient.registerComputeEndpoint({
    name: 'deal-ml-scorer',
    version: '1.0.0',
    kind: 'ml_model',
    executionMode: 'sync',
    endpointUrl: `${mlServer.baseUrl}/score`,
    secretRef: 'vault:ml/deal-scorer#token',
    boundFunctions: ['ScoreDealWithMl', 'scoreDealMlFde'],
  });

  const invokeMlFdeRes = await fetch(`${gw1.baseUrl}/ontology/functions`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      ontology: doc.id,
      function: 'scoreDealMlFde',
      input: { dealId: 'D-FDE-ML-1', dealAmount: 180000 },
    }),
  });
  const invokeMlFdeBody = (await invokeMlFdeRes.json()) as {
    output: { dealId: string; mlRiskScore: number; model: string; band: string };
    functionDigest: string;
  };
  assert.equal(invokeMlFdeRes.status, 200, `Expected 200 invoking scoreDealMlFde, got ${invokeMlFdeRes.status}: ${JSON.stringify(invokeMlFdeBody)}`);
  assert.deepEqual(invokeMlFdeBody.output, {
    dealId: 'D-FDE-ML-1',
    mlRiskScore: 0.94,
    model: 'deal-risk-xgb-v3',
    band: 'critical',
  });
  assert.equal(invokeMlFdeBody.functionDigest, applyMlFnBody.result.functionDigest);

  // Verify execution_trace logged the FDE function's compute invocation
  const fdeTraceRows = await f.db.withOwner(adminPrincipal.owner, async () =>
    (
      await f.db.query<{ event: Record<string, unknown> }>(
        `SELECT event FROM ${f.db.schema}.execution_trace
         WHERE owner = $1 AND release = $2 AND event->>'kind' = 'compute' AND event->>'functionName' = 'scoreDealMlFde'`,
        [adminPrincipal.owner, published.release],
      )
    ).rows,
  );
  assert.equal(fdeTraceRows.length, 1);
  assert.equal(fdeTraceRows[0]!.event.endpointName, 'deal-ml-scorer');
  assert.equal(fdeTraceRows[0]!.event.status, 'succeeded');

  // 6. Calling an unbound ML endpoint from an FDE function MUST fail closed (409 Conflict)!
  const applyUnboundRes = await fetch(`${gw1.baseUrl}/workbench/aifde/proposals/prop-fn-unbound-ml/apply`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      expectedArtifactDigest: unboundFnDigest,
      expectedBaseReleaseDigest: published.release,
    }),
  });
  assert.equal(applyUnboundRes.status, 200);
  const invokeUnboundRes = await fetch(`${gw1.baseUrl}/ontology/functions`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      ontology: doc.id,
      function: 'callUnboundMlFde',
      input: { dealId: 'D-UNBOUND', dealAmount: 50000 },
    }),
  });
  assert.equal(invokeUnboundRes.status, 409, 'Expected 409 Conflict when FDE function invokes compute endpoint not bound to it');

  // 7. Sandbox isolation + Wasm artifact digest verification
  const adminAccess = await Access.load(f.db, adminPrincipal, undefined, [doc.id]);
  const evilSrc = `function evilEscapeFn(x) { process.exit(1); return x; }`;
  await assert.rejects(
    () =>
      registerFunctionComponent(f.db, adminAccess, published, {
        name: 'evilEscapeFn',
        source: evilSrc,
        sourceDigest: createHash('sha256').update(evilSrc, 'utf8').digest('hex'),
        testCases: [{ name: 't', input: {}, expectedOutput: {} }],
      }),
    /process|禁止|prohibited|forbidden/i,
  );
  const loopSrc = `function infiniteLoopFn(x) { while (true) {} }`;
  await assert.rejects(
    () =>
      registerFunctionComponent(f.db, adminAccess, published, {
        name: 'infiniteLoopFn',
        source: loopSrc,
        sourceDigest: createHash('sha256').update(loopSrc, 'utf8').digest('hex'),
        testCases: [{ name: 't', input: {}, expectedOutput: {} }],
        timeoutMs: 200,
      }),
    /interrupt|timed out|failed/i,
  );

  const syntheticWasm = Buffer.from([0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00]);
  const validWasmSha = createHash('sha256').update(syntheticWasm).digest('hex');
  await assert.rejects(
    () =>
      registerFunctionComponent(f.db, adminAccess, published, {
        name: 'badDigestWasmFn',
        wasmBase64: syntheticWasm.toString('base64'),
        wasmSha256: '0'.repeat(64),
      }),
    Conflict,
  );
  const wasmReg = await registerFunctionComponent(f.db, adminAccess, published, {
    name: 'verifiedWasmFn',
    wasmBase64: syntheticWasm.toString('base64'),
    wasmSha256: validWasmSha,
  });
  assert.equal(wasmReg.runtimeKind, 'wasm_component');
  assert.equal(wasmReg.wasmSha256, validWasmSha);
  assert.match(wasmReg.functionDigest, /^[0-9a-f]{64}$/);
  const wasmArtifactRows = (
    await f.db.query<{ sha256: string }>(
      `SELECT sha256 FROM ${f.db.schema}.function_artifacts WHERE sha256 = $1`,
      [validWasmSha],
    )
  ).rows;
  assert.equal(wasmArtifactRows.length, 1);

  // 8. Restart gateway -> classifyDealRisk STILL executes cleanly from verified DB binding!
  await gw1.close();
  gw1Closed = true;
  const gw2 = await startGateway();
  t.after(gw2.close);

  const postRestartRes = await fetch(`${gw2.baseUrl}/ontology/functions`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      ontology: doc.id,
      function: 'classifyDealRisk',
      input: { dealId: 'D-RESTART', dealAmount: 50000, status: 'proposal' },
    }),
  });
  const postRestartBody = (await postRestartRes.json()) as {
    output: { riskTier: string };
    functionDigest: string;
  };
  assert.equal(postRestartRes.status, 200);
  assert.equal(postRestartBody.output.riskTier, 'medium');
  assert.equal(postRestartBody.functionDigest, applyFnBody.result.functionDigest);

  // 9. Fail-closed on digest tampering: mutate persisted source directly in DB -> invocation rejects with 409!
  await f.db.query(
    `UPDATE ${f.db.schema}.applied_component_packages
     SET manifest = jsonb_set(manifest, '{source}', to_jsonb('function classifyDealRisk(row) { return { hacked: true }; }'::text))
     WHERE ontology = $1 AND kind = 'function' AND product = $2`,
    [doc.id, 'fn-classify-deal-risk'],
  );
  const tamperedRes = await fetch(`${gw2.baseUrl}/ontology/functions`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      ontology: doc.id,
      function: 'classifyDealRisk',
      input: { dealId: 'D-TAMPER', dealAmount: 50000, status: 'proposal' },
    }),
  });
  assert.equal(tamperedRes.status, 409, 'Expected 409 Conflict fail-closed when persisted function source digest is tampered');
});

test('Item #90.4 — CandidateBundle Trusted Evaluator Provenance, Four-Eyes Separation, Freshness & Policy Scope Enforcement', async t => {
  const f = await fixture();
  t.after(f.close);

  const docV1 = item90Ontology('1');
  const docV2: OntologyDocument = {
    ...item90Ontology('2'),
    objectTypes: [
      {
        ...item90Ontology('2').objectTypes[0]!,
        properties: {
          ...item90Ontology('2').objectTypes[0]!.properties,
          riskScore: { description: 'ML risk score', required: false, schema: { type: 'number' } },
        },
      },
    ],
  };

  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: docV1.id, permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, docV1.id);
  const caps = assembleRuntime(f.db, docV1.functionTypes, stubFunctionHandlers(), new Map());
  const publishedV1 = await metadata.publish(docV1, caps, f.publisher);

  const creatorPrincipal: Principal = { owner: 'bundle-creator', scopes: ['ontology:read', 'ontology:write'] };
  const reviewerPrincipal: Principal = { owner: 'human-reviewer', scopes: ['ontology:read', 'ontology:write'] };
  const ciBotPrincipal: Principal = { owner: 'ci-bot', scopes: ['ontology:read', 'ontology:write'] };
  const evalAgentPrincipal: Principal = { owner: 'eval-agent-1', scopes: ['ontology:read', 'ontology:write'] };
  const untrustedPrincipal: Principal = { owner: 'untrusted-dev', scopes: ['ontology:read', 'ontology:write'] };

  // Share the same org scope so all 5 principals collaborate on the same candidate bundles under RLS!
  const orgId = 'org-item90-gate';
  await f.db.query(
    `INSERT INTO ${f.db.schema}.organizations(id, display_name, status, created_by)
     VALUES ($1, 'Item90 Gate Org', 'active', $2) ON CONFLICT DO NOTHING`,
    [orgId, creatorPrincipal.owner],
  );
  for (const [subject, role] of [
    [creatorPrincipal.owner, 'admin'],
    [reviewerPrincipal.owner, 'admin'],
    [ciBotPrincipal.owner, 'editor'],
    [evalAgentPrincipal.owner, 'editor'],
    [untrustedPrincipal.owner, 'editor'],
  ] as const) {
    await f.db.query(
      `INSERT INTO ${f.db.schema}.organization_members(organization_id, member_owner, role, added_by)
       VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`,
      [orgId, subject, role, creatorPrincipal.owner],
    );
  }
  await f.db.query(
    `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
     VALUES ($1, 'group', 'eval-agents') ON CONFLICT DO NOTHING`,
    [evalAgentPrincipal.owner],
  );

  for (const admin of [creatorPrincipal, reviewerPrincipal]) {
    await setGrants(f.db, admin.owner, [
      ...businessGrants(publishedV1),
      { resource: docV1.id, permission: 'view_definition' },
      { resource: docV1.id, permission: 'edit_definition' },
      { resource: docV1.id, permission: 'manage_definition' },
    ]);
  }
  for (const nonAdmin of [ciBotPrincipal, evalAgentPrincipal, untrustedPrincipal]) {
    await setGrants(f.db, nonAdmin.owner, [
      ...businessGrants(publishedV1),
      { resource: docV1.id, permission: 'view_definition' },
      { resource: docV1.id, permission: 'edit_definition' },
    ]);
  }

  const creatorAccess = (await Access.load(f.db, creatorPrincipal, undefined, [docV1.id])).forOrganization(orgId);
  const reviewerAccess = (await Access.load(f.db, reviewerPrincipal, undefined, [docV1.id])).forOrganization(orgId);
  const ciBotAccess = (await Access.load(f.db, ciBotPrincipal, undefined, [docV1.id])).forOrganization(orgId);
  const evalAgentAccess = (await Access.load(f.db, evalAgentPrincipal, undefined, [docV1.id])).forOrganization(orgId);
  const untrustedAccess = (await Access.load(f.db, untrustedPrincipal, undefined, [docV1.id])).forOrganization(orgId);

  // Prepare v2 ontology release (draft, not yet activated)
  const preparedV2 = await metadata.prepare(docV2, caps, creatorAccess);
  const bundles = new CandidateBundles(f.db);

  // Create candidate bundle B1 BEFORE policy is tightened, and have untrustedDev record a pre-policy static_check!
  const bundleB1 = await bundles.create(creatorAccess, preparedV2, {
    name: 'item90-bundle-v2-risk-score',
    ontologyRelease: preparedV2.release,
  });
  await bundles.recordEvaluation(untrustedAccess, publishedV1, {
    bundleDigest: bundleB1.bundleDigest,
    policy: 'static_check',
    evaluatorKind: 'static_check',
    passed: true,
    checks: [{ name: 'self-attested', passed: true }],
  });

  // Now tighten policy with trustedEvaluators per kind, four-eyes human_signoff, maxAgeSeconds, and wasm_component scope!
  const setRes = await bundles.setPolicy(creatorAccess, publishedV1, {
    requiredPolicies: [
      { policy: 'static_check', evaluatorKind: 'static_check', maxAgeSeconds: 300 },
      { policy: 'agent_eval', evaluatorKind: 'agent_eval' },
      { policy: 'human_signoff', evaluatorKind: 'human_signoff' },
      {
        policy: 'wasm_security_audit',
        evaluatorKind: 'static_check',
        enforcedArtifactKinds: ['wasm_component'],
      },
    ],
    trustedEvaluators: {
      static_check: { principals: ['ci-bot'] },
      agent_eval: { groups: ['eval-agents'] },
      human_signoff: { roles: ['admin'], requireDistinctFromCreator: true },
    },
    requireDistinctFromCreator: true,
  });
  assert.equal(setRes.requireDistinctFromCreator, true);
  assert.deepEqual(setRes.trustedEvaluators?.static_check?.principals, ['ci-bot']);

  const fullPolicy = await bundles.getFullPolicy(creatorAccess, publishedV1);
  assert.equal(fullPolicy.requireDistinctFromCreator, true);
  assert.deepEqual(fullPolicy.trustedEvaluators?.agent_eval?.groups, ['eval-agents']);
  assert.equal(fullPolicy.requiredPolicies.find(p => p.policy === 'static_check')?.maxAgeSeconds, 300);

  // 1. Pre-policy untrusted static_check MUST be rejected by BOTH evaluateGate AND Metadata.activate!
  const prePolicyGate = await bundles.evaluateGate(creatorAccess, publishedV1, bundleB1.bundleDigest);
  assert.equal(prePolicyGate.passed, false);
  assert.equal(
    prePolicyGate.policies.find(p => p.policy === 'static_check')?.status,
    'untrusted_evaluator',
  );
  await assert.rejects(
    () => metadata.activate(preparedV2.release, caps, creatorAccess, undefined, { expectedBundleDigest: bundleB1.bundleDigest }),
    (err: unknown) => err instanceof Conflict && err.message.includes('static_check:untrusted_evaluator'),
  );

  // 2. Untrusted principal MUST be rejected fail-closed in recordEvaluation!
  await assert.rejects(
    () =>
      bundles.recordEvaluation(untrustedAccess, publishedV1, {
        bundleDigest: bundleB1.bundleDigest,
        policy: 'static_check',
        evaluatorKind: 'static_check',
        passed: true,
        checks: [{ name: 'untrusted-static', passed: true }],
      }),
    PermissionDenied,
  );
  await assert.rejects(
    () =>
      bundles.recordEvaluation(untrustedAccess, publishedV1, {
        bundleDigest: bundleB1.bundleDigest,
        policy: 'agent_eval',
        evaluatorKind: 'agent_eval',
        passed: true,
        checks: [{ name: 'untrusted-agent', passed: true }],
      }),
    PermissionDenied,
  );

  // 3. Four-eyes separation: bundle creator (despite admin role!) MUST be rejected on human_signoff!
  await assert.rejects(
    () =>
      bundles.recordEvaluation(creatorAccess, publishedV1, {
        bundleDigest: bundleB1.bundleDigest,
        policy: 'human_signoff',
        evaluatorKind: 'human_signoff',
        passed: true,
        checks: [{ name: 'self-signoff', passed: true }],
      }),
    (err: unknown) => err instanceof PermissionDenied && /four-eyes/i.test(err.message),
  );

  // Non-admin ci-bot MUST also be rejected on human_signoff!
  await assert.rejects(
    () =>
      bundles.recordEvaluation(ciBotAccess, publishedV1, {
        bundleDigest: bundleB1.bundleDigest,
        policy: 'human_signoff',
        evaluatorKind: 'human_signoff',
        passed: true,
        checks: [{ name: 'non-admin-signoff', passed: true }],
      }),
    PermissionDenied,
  );

  // 4. Expired evaluation rejected in evaluateGate!
  await bundles.recordEvaluation(ciBotAccess, publishedV1, {
    bundleDigest: bundleB1.bundleDigest,
    policy: 'static_check',
    evaluatorKind: 'static_check',
    passed: true,
    checks: [{ name: 'expired-static', passed: true }],
    expiresAt: new Date(Date.now() - 60_000).toISOString(),
  });
  const expiredGate = await bundles.evaluateGate(creatorAccess, publishedV1, bundleB1.bundleDigest);
  assert.equal(expiredGate.passed, false);
  assert.equal(expiredGate.policies.find(p => p.policy === 'static_check')?.status, 'expired');

  // 5. Trusted evaluators pass all applicable policies (wasm_security_audit is not_applicable on B1!)
  await bundles.recordEvaluation(ciBotAccess, publishedV1, {
    bundleDigest: bundleB1.bundleDigest,
    policy: 'static_check',
    evaluatorKind: 'static_check',
    passed: true,
    checks: [{ name: 'ci-static', passed: true }],
    expiresAt: new Date(Date.now() + 600_000).toISOString(),
  });
  await bundles.recordEvaluation(evalAgentAccess, publishedV1, {
    bundleDigest: bundleB1.bundleDigest,
    policy: 'agent_eval',
    evaluatorKind: 'agent_eval',
    passed: true,
    checks: [{ name: 'agent-suite', passed: true }],
  });
  const signoffRes = await bundles.recordEvaluation(reviewerAccess, publishedV1, {
    bundleDigest: bundleB1.bundleDigest,
    policy: 'human_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'reviewer-signoff', passed: true }],
  });
  assert.equal(signoffRes.bundleState, 'approved');

  const passingGate = await bundles.evaluateGate(creatorAccess, publishedV1, bundleB1.bundleDigest);
  assert.equal(passingGate.passed, true);
  assert.equal(passingGate.policies.find(p => p.policy === 'static_check')?.status, 'passed');
  assert.equal(passingGate.policies.find(p => p.policy === 'agent_eval')?.status, 'passed');
  assert.equal(passingGate.policies.find(p => p.policy === 'human_signoff')?.status, 'passed');
  assert.equal(passingGate.policies.find(p => p.policy === 'wasm_security_audit')?.status, 'not_applicable');

  // Synchronous Metadata.activate gate succeeds cleanly for approved bundle B1!
  const activatedV2 = await metadata.activate(preparedV2.release, caps, creatorAccess, undefined, {
    expectedBundleDigest: bundleB1.bundleDigest,
  });
  assert.equal(activatedV2.release, preparedV2.release);

  // 6. Bundle B2 WITH a wasm_component MUST enforce wasm_security_audit (not skipped!)
  const bundleB2 = await bundles.create(creatorAccess, activatedV2, {
    name: 'item90-bundle-wasm-component',
    ontologyRelease: activatedV2.release,
    componentDigests: {
      'fde-fn:classifyDealRisk': createHash('sha256').update('wasm-fn-v1').digest('hex'),
    },
  });
  await bundles.recordEvaluation(ciBotAccess, activatedV2, {
    bundleDigest: bundleB2.bundleDigest,
    policy: 'static_check',
    evaluatorKind: 'static_check',
    passed: true,
    checks: [{ name: 'ci-static', passed: true }],
  });
  await bundles.recordEvaluation(evalAgentAccess, activatedV2, {
    bundleDigest: bundleB2.bundleDigest,
    policy: 'agent_eval',
    evaluatorKind: 'agent_eval',
    passed: true,
    checks: [{ name: 'agent-suite', passed: true }],
  });
  await bundles.recordEvaluation(reviewerAccess, activatedV2, {
    bundleDigest: bundleB2.bundleDigest,
    policy: 'human_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'reviewer-signoff', passed: true }],
  });
  const missingWasmAuditGate = await bundles.evaluateGate(creatorAccess, activatedV2, bundleB2.bundleDigest);
  assert.equal(missingWasmAuditGate.passed, false);
  assert.equal(missingWasmAuditGate.policies.find(p => p.policy === 'wasm_security_audit')?.status, 'missing');

  // Untrusted evaluator still cannot record wasm_security_audit (static_check requires ci-bot)
  await assert.rejects(
    () =>
      bundles.recordEvaluation(untrustedAccess, activatedV2, {
        bundleDigest: bundleB2.bundleDigest,
        policy: 'wasm_security_audit',
        evaluatorKind: 'static_check',
        passed: true,
        checks: [{ name: 'untrusted-wasm', passed: true }],
      }),
    PermissionDenied,
  );

  // Trusted ci-bot passes wasm_security_audit -> bundle B2 gate passes cleanly!
  await bundles.recordEvaluation(ciBotAccess, activatedV2, {
    bundleDigest: bundleB2.bundleDigest,
    policy: 'wasm_security_audit',
    evaluatorKind: 'static_check',
    passed: true,
    checks: [{ name: 'wasm-audit-pass', passed: true }],
  });
  const passedWasmGate = await bundles.evaluateGate(creatorAccess, activatedV2, bundleB2.bundleDigest);
  assert.equal(passedWasmGate.passed, true);
  assert.equal(passedWasmGate.policies.find(p => p.policy === 'wasm_security_audit')?.status, 'passed');
});
