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
  AIFDE_MODES,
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

function p2LabOntology(): OntologyDocument {
  return {
    id: 'AiFdeP2Lab',
    version: '1',
    interfaceTypes: [],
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
          ownerRegion: { description: '大区', required: false, schema: { type: 'string' } },
        },
      },
    ],
    actionTypes: [
      {
        apiName: 'ApproveDeal',
        description: '批准商机进入赢单阶段',
        parameters: {
          type: 'object',
          additionalProperties: false,
          properties: {
            deal: { type: 'object' },
            expectedRevision: { type: 'integer' },
          },
          required: ['deal', 'expectedRevision'],
        },
        objectParameters: { deal: 'CustomerDeal' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'deal' },
            expectedRevision: { parameter: 'expectedRevision' },
            properties: { status: { literal: 'won' } },
          },
        ],
        result: { type: 'CustomerDeal', id: { parameter: 'deal', path: ['id'] } },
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
          ownerRegion: 'ownerRegion',
        },
      },
    ],
  };
}

const VALID_FN_SOURCE = `function classifyDealRisk(row: { dealId: string; dealAmount: number; status: string }) {
  const amount = Number(row.dealAmount ?? 0);
  const status = String(row.status ?? '').toLowerCase();
  const riskTier = status === 'won' ? 'low' : amount >= 100000 ? 'high' : 'medium';
  return { ...row, riskTier };
}`;

const BUGGY_FN_SOURCE = `function classifyDealRisk(row: { dealId: string; dealAmount: number; status: string }) {
  const amount = Number(row.dealAmount ?? 0);
  const status = String(row.status ?? '').toLowerCase();
  // Bug on turn 1: strict > misses boundary amount === 100000
  const riskTier = status === 'won' ? 'low' : amount > 100000 ? 'high' : 'medium';
  return { ...row, riskTier };
}`;

const FN_TEST_CASES = [
  {
    name: '赢单商机归类为 low 风险',
    input: { dealId: 'D-101', dealAmount: 240000, status: 'won' },
    expectedOutput: { dealId: 'D-101', dealAmount: 240000, status: 'won', riskTier: 'low' },
  },
  {
    name: '10 万边界商机归类为 high 风险',
    input: { dealId: 'D-102', dealAmount: 100000, status: 'negotiation' },
    expectedOutput: { dealId: 'D-102', dealAmount: 100000, status: 'negotiation', riskTier: 'high' },
  },
];

const BUGGY_WORKSHOP_VIEW_SPEC = {
  id: 'deal-command-center',
  title: '大客户商机指挥台',
  version: '1.0.0',
  description: '实时监控重点客户商机与赢单审批队列',
  objectType: 'CustomerDeal',
  kpis: [
    { id: 'all-deals', title: '全部商机数', objectType: 'CustomerDeal', metric: 'count', where: {} },
    { id: 'won-deals', title: '已赢单商机', objectType: 'CustomerDeal', metric: 'count', where: { status: 'won' } },
  ],
  columns: ['dealId', 'customerName', 'nonExistentField', 'dealAmount'],
  filters: [{ property: 'status', label: '阶段', op: 'eq', values: ['negotiation', 'proposal', 'won'] }],
  inspectorFields: ['dealId', 'customerName', 'status', 'dealAmount', 'ownerRegion'],
  actions: ['ApproveDeal'],
};

const VALID_WORKSHOP_VIEW_SPEC = {
  id: 'deal-command-center',
  title: '大客户商机指挥台',
  version: '1.0.0',
  description: '实时监控重点客户商机与赢单审批队列',
  objectType: 'CustomerDeal',
  kpis: [
    { id: 'all-deals', title: '全部商机数', objectType: 'CustomerDeal', metric: 'count', where: {} },
    { id: 'negotiation-deals', title: '商务谈判中', objectType: 'CustomerDeal', metric: 'count', where: { status: 'negotiation' } },
    { id: 'won-deals', title: '已赢单商机', objectType: 'CustomerDeal', metric: 'count', where: { status: 'won' } },
  ],
  columns: ['dealId', 'customerName', 'status', 'dealAmount', 'ownerRegion'],
  filters: [{ property: 'status', label: '商机阶段', op: 'eq', values: ['negotiation', 'proposal', 'won'] }],
  inspectorFields: ['dealId', 'customerName', 'status', 'dealAmount', 'ownerRegion'],
  actions: ['ApproveDeal'],
};

interface RecordedReceiptCall {
  proposalId: string;
  endpoint: 'apply-receipt' | 'continue';
  body: Record<string, unknown>;
  authorization?: string;
}

async function startP2MockMdnAgents(
  t: import('node:test').TestContext,
  opts: { reviewerToken?: string } = {},
) {
  const reviewerToken = opts.reviewerToken ?? 'mdn-agents-p2-reviewer-token';
  const sessions = new Map<string, { id: string; mode: string; turn: number; events: Array<Record<string, unknown>> }>();
  const proposals = new Map<string, Record<string, unknown>>();
  const receiptCalls: RecordedReceiptCall[] = [];
  let seqCounter = 0;
  let proposalSeq = 0;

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

  const buildAssistantReply = (mode: string, turn: number, userMessage: string): string => {
    if (mode === 'functions_editing') {
      if (turn === 1) {
        return `已起草初版行变换函数 \`classifyDealRisk\`：\n\`\`\`json\n${JSON.stringify({
          name: 'classifyDealRisk',
          kind: 'row_transform',
          language: 'typescript',
          version: '1.0.0',
          description: '按商机金额与阶段计算风险分级',
          targetObjectType: 'CustomerDeal',
          source: BUGGY_FN_SOURCE,
          testCases: FN_TEST_CASES,
        })}\n\`\`\``;
      }
      assert.match(userMessage, /100000|riskTier|不匹配|medium|high/i, 'Turn 2 must receive concrete sandbox assertion failure diagnostic');
      return `已根据沙箱诊断修复边界条件（改为 \`amount >= 100000\`）：\n\`\`\`json\n${JSON.stringify({
        name: 'classifyDealRisk',
        kind: 'row_transform',
        language: 'typescript',
        version: '1.0.0',
        description: '按商机金额与阶段计算风险分级',
        targetObjectType: 'CustomerDeal',
        source: VALID_FN_SOURCE,
        testCases: FN_TEST_CASES,
      })}\n\`\`\``;
    }
    if (mode === 'workshop_builder') {
      if (turn === 1) {
        return `已起草初版 Workshop 商机视图：\n\`\`\`json\n${JSON.stringify(BUGGY_WORKSHOP_VIEW_SPEC)}\n\`\`\``;
      }
      assert.match(userMessage, /nonExistentField|unknown_property/i, 'Turn 2 must receive exact unknown property diagnostic');
      return `已移除不存在字段 \`nonExistentField\` 并对齐真实 \`CustomerDeal\` 属性：\n\`\`\`json\n${JSON.stringify(VALID_WORKSHOP_VIEW_SPEC)}\n\`\`\``;
    }
    return `已收到模式 ${mode} 的消息。`;
  };

  const server = createServer(async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const auth = typeof req.headers.authorization === 'string' ? req.headers.authorization : undefined;

    if (req.method === 'GET' && url.pathname === '/healthz') {
      sendJson(res, 200, { status: 'ok', service: 'mdn-agents-p2-mock' });
      return;
    }
    if (req.method === 'GET' && url.pathname === '/api/providers') {
      sendJson(res, 200, [{ id: 'prov-1', name: 'DeepSeek' }]);
      return;
    }
    if (req.method === 'GET' && url.pathname === '/api/fde/modes') {
      sendJson(res, 200, { modes: [...AIFDE_MODES] });
      return;
    }

    const detail = /^\/api\/sessions\/([^/]+)$/.exec(url.pathname);
    if (req.method === 'GET' && detail && sessions.has(detail[1]!)) {
      return sendJson(res, 200, { id: detail[1], created_by: 'p2-operator' });
    }
    if (req.method === 'POST' && url.pathname === '/api/sessions') {
      const body = (await readJson(req)) ?? {};
      const id = `sess-p2-${++seqCounter}`;
      const mode = typeof body.mode === 'string' ? body.mode : 'exploration';
      const sess = { id, mode, turn: 0, events: [] as Array<Record<string, unknown>> };
      if (typeof body.message === 'string' && body.message.trim()) {
        sess.turn += 1;
        sess.events.push({ seq: ++seqCounter, event_type: 'user.message', payload: { message: body.message } });
        sess.events.push({
          seq: ++seqCounter,
          event_type: 'assistant.message',
          payload: { message: buildAssistantReply(mode, sess.turn, body.message) },
        });
      }
      sessions.set(id, sess);
      sendJson(res, 201, { id, created_by: req.headers['x-mdn-agents-subject'], mode, title: body.title ?? 'P2 Session' });
      return;
    }

    const msgMatch = /^\/api\/sessions\/([A-Za-z0-9_-]+)\/messages$/.exec(url.pathname);
    if (req.method === 'POST' && msgMatch) {
      const sess = sessions.get(msgMatch[1]!);
      if (!sess) {
        sendJson(res, 404, { error: 'session not found' });
        return;
      }
      const body = (await readJson(req)) ?? {};
      const msg = typeof body.message === 'string' ? body.message : '';
      const mode = typeof body.mode === 'string' ? body.mode : sess.mode;
      sess.turn += 1;
      sess.events.push({ seq: ++seqCounter, event_type: 'user.message', payload: { message: msg } });
      const reply = buildAssistantReply(mode, sess.turn, msg);
      sess.events.push({ seq: ++seqCounter, event_type: 'assistant.message', payload: { message: reply } });
      sendJson(res, 200, { ok: true, seq: seqCounter, reply });
      return;
    }

    const evtMatch = /^\/api\/sessions\/([A-Za-z0-9_-]+)\/events$/.exec(url.pathname);
    if (req.method === 'GET' && evtMatch) {
      const sess = sessions.get(evtMatch[1]!);
      if (!sess) {
        sendJson(res, 404, { error: 'session not found' });
        return;
      }
      sendJson(res, 200, { events: sess.events });
      return;
    }

    if (req.method === 'GET' && url.pathname === '/api/fde/proposals') {
      const statusFilter = url.searchParams.get('status');
      const items = [...proposals.values()].filter((p) => !statusFilter || p.status === statusFilter);
      sendJson(res, 200, items);
      return;
    }

    if (req.method === 'POST' && url.pathname === '/api/fde/proposals') {
      const body = (await readJson(req)) ?? {};
      const id = `prop-p2-${++proposalSeq}`;
      const artifact = body.artifact && typeof body.artifact === 'object' ? (body.artifact as Record<string, unknown>) : undefined;
      const artifactDigest = artifact ? computeCanonicalArtifactDigest(artifact) : undefined;
      const actor = typeof req.headers['x-foundry-actor'] === 'string' ? req.headers['x-foundry-actor'] : 'user:p2-operator';
      const prop: Record<string, unknown> = {
        id,
        title: body.title ?? `Proposal ${id}`,
        goal: body.goal ?? '',
        mode: body.mode ?? 'functions_editing',
        status: 'awaiting_human_approval',
        created_by: actor,
        viewer_can_approve: false,
        viewer_approval_block_reason: '四眼原则禁止发起人自审，请提供独立审阅人 Token',
        ...(artifact ? { artifact, artifact_digest: artifactDigest } : {}),
        ...(body.diff_summary ? { diff_summary: body.diff_summary } : {}),
        ...(body.verification_receipt ? { verification_receipt: body.verification_receipt } : {}),
        ...(body.ontology_release ? { ontology_release: body.ontology_release, base_release_digest: body.ontology_release } : {}),
        ...(body.generated_changes ? { generated_changes: body.generated_changes } : {}),
        audit_history: [{ id: `aud-create-${proposalSeq}`, action: 'fde.proposal_created', actor_type: 'operator' }],
      };
      proposals.set(id, prop);
      sendJson(res, 201, prop);
      return;
    }

    const detailMatch = /^\/api\/fde\/proposals\/([A-Za-z0-9_-]+)$/.exec(url.pathname);
    if (req.method === 'GET' && detailMatch) {
      const prop = proposals.get(detailMatch[1]!);
      if (!prop) {
        sendJson(res, 404, { error: 'proposal not found' });
        return;
      }
      sendJson(res, 200, prop);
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
      history.push({ id: `aud-approve-${Date.now()}`, action: 'fde.proposal_approved', actor_type: 'reviewer', comment: body.comment ?? '' });
      prop.audit_history = history;
      sendJson(res, 200, prop);
      return;
    }

    const receiptMatch = /^\/api\/fde\/proposals\/([A-Za-z0-9_-]+)\/apply-receipt$/.exec(url.pathname);
    if (req.method === 'POST' && receiptMatch) {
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
      history.push({ id: `aud-apply-${Date.now()}`, action: 'fde.proposal_applied', actor_type: 'operator' });
      prop.audit_history = history;
      sendJson(res, 200, prop);
      return;
    }

    sendJson(res, 404, { error: `Unhandled P2 mock route: ${req.method} ${url.pathname}` });
  });

  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));
  const port = (server.address() as AddressInfo).port;
  return {
    baseUrl: `http://127.0.0.1:${port}`,
    reviewerToken,
    proposals,
    receiptCalls,
    seedProposal(proposal: Record<string, unknown>) {
      proposals.set(String(proposal.id), proposal);
    },
  };
}

async function setupP2LabHost(
  t: import('node:test').TestContext,
  aiFde?: WorkbenchAiFdeProxyOptions,
) {
  const f = await fixture();
  t.after(f.close);

  const doc = p2LabOntology();
  const model = new Ontology(doc);
  const adminPrincipal = { owner: 'user:p2-operator', subject: 'p2-operator', scopes: ['ontology:read', 'ontology:write'] };

  await setGrants(f.db, adminPrincipal.owner, [
    ...businessGrants(model),
    { resource: resource(doc.id, 'datasource', 'CustomerDealFeed'), permission: 'ingest_source' },
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);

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
            throw new Error('Unexpected source write');
          },
        },
      ],
    ]),
  );

  const access = await Access.load(f.db, adminPrincipal);
  const metadata = new Metadata(f.db, doc.id);
  const published = await metadata.publish(doc, capabilities, access);

  // Seed real CustomerDeal records in PostgreSQL for live Workshop read-only preview!
  const objects = new Objects(f.db, published, access);
  await objects.create(
    { type: 'CustomerDeal', id: 'DEAL-001' },
    {
      dealId: 'DEAL-001',
      customerName: '星辰制造集团',
      status: 'negotiation',
      dealAmount: 180000,
      ownerRegion: '华东区',
    },
  );
  await objects.create(
    { type: 'CustomerDeal', id: 'DEAL-002' },
    {
      dealId: 'DEAL-002',
      customerName: '极光智能科技',
      status: 'won',
      dealAmount: 320000,
      ownerRegion: '华北区',
    },
  );
  await objects.create(
    { type: 'CustomerDeal', id: 'DEAL-003' },
    {
      dealId: 'DEAL-003',
      customerName: '青云能源系统',
      status: 'proposal',
      dealAmount: 95000,
      ownerRegion: '华南区',
    },
  );

  const root = await mkdtemp(join(tmpdir(), 'mdn-aifde-p2-'));
  t.after(() => rm(root, { recursive: true, force: true }));

  const adminToken = 'dev-p2-operator-token-'.repeat(2);
  const server = createServer();
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));

  const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    PUBLIC_URL: origin,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: adminToken,
    EIGOS_PIPELINE_SNAPSHOT_DIR: root,
    EIGOS_PIPELINE_INPUT_ROOTS: root,
  });

  const host = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: (v) => v },
    doc.id,
    async (supplied) => {
      assert.equal(supplied, adminToken);
      return adminPrincipal;
    },
    undefined,
    {
      dataConnections: { snapshotStorageRoot: root, allowedInputRoots: [root] },
      aiFde: aiFde ?? { env: {} },
    },
  );
  server.on('request', host.app);

  return { origin, adminToken, doc, published };
}

test('Static audit: ZERO <svg> and ZERO innerHTML/outerHTML/insertAdjacentHTML/document.write + 6 canonical modes', async () => {
  const files = [
    'apps/ontology-workbench/ai-fde-drawer.js',
    'apps/ontology-workbench/solution-views.js',
    'apps/ontology-workbench/core.js',
  ];
  for (const rel of files) {
    const src = readFileSync(join(process.cwd(), rel), 'utf8');
    assert.doesNotMatch(src, /<svg\b/i, `${rel} must contain ZERO <svg>`);
    assert.doesNotMatch(src, /\.innerHTML\s*=/, `${rel} must contain ZERO .innerHTML assignments`);
    assert.doesNotMatch(src, /\.outerHTML\s*=/, `${rel} must contain ZERO .outerHTML assignments`);
    assert.doesNotMatch(src, /insertAdjacentHTML\s*\(/, `${rel} must contain ZERO insertAdjacentHTML calls`);
    assert.doesNotMatch(src, /document\.write\s*\(/, `${rel} must contain ZERO document.write calls`);
  }

  assert.deepEqual(
    AIFDE_MODES.map((m) => m.id),
    [
      'ontology_assistant',
      'data_integration',
      'ontology_editing',
      'functions_editing',
      'workshop_builder',
      'governance_triage',
      'exploration',
      'evolve',
    ],
  );

  const drawerMod = (await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/ai-fde-drawer.js')).href)) as {
    DEFAULT_AIFDE_MODES: Array<{ id: string }>;
    formatArtifactKind: (kind: string) => { label: string; applyable: boolean };
  };
  assert.deepEqual(
    drawerMod.DEFAULT_AIFDE_MODES.map((m) => m.id),
    AIFDE_MODES.map((m) => m.id),
  );
  assert.equal(drawerMod.formatArtifactKind('wasm_function').applyable, true);
  assert.equal(drawerMod.formatArtifactKind('workshop_view').applyable, true);
});

test('Sandbox security & Workshop validator: reject process.exit, require(fs), infinite loop timeout, and hallucinated properties', async (t) => {
  const host = await setupP2LabHost(t);

  // 1. Unauthenticated sandbox-test & validate-view -> 401
  assert.equal(
    (await fetch(`${host.origin}/workbench/aifde/functions/sandbox-test`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}' })).status,
    401,
  );
  assert.equal(
    (await fetch(`${host.origin}/workbench/aifde/workshop/validate-view`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}' })).status,
    401,
  );

  const postSandbox = async (payload: unknown) => {
    const res = await fetch(`${host.origin}/workbench/aifde/functions/sandbox-test`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${host.adminToken}`, 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    return { status: res.status, data: (await res.json()) as Record<string, unknown> };
  };

  // 2. Reject process.exit
  const procRes = await postSandbox({
    name: 'badProc',
    source: 'function badProc(x) { process.exit(1); return x; }',
    testCases: [{ name: 't1', input: {}, expectedOutput: {} }],
  });
  assert.equal(procRes.status, 400);
  assert.equal(procRes.data.ok, false);
  assert.equal(procRes.data.code, 'unsafe_function_source');

  // 3. Reject require('fs')
  const fsRes = await postSandbox({
    name: 'badFs',
    source: "function badFs(x) { const f = require('fs'); return f.readFileSync('/etc/passwd'); }",
    testCases: [{ name: 't1', input: {}, expectedOutput: {} }],
  });
  assert.equal(fsRes.status, 400);
  assert.equal(fsRes.data.ok, false);
  assert.equal(fsRes.data.code, 'unsafe_function_source');

  // 4. Reject globalThis.process / eval / Function / fetch
  for (const [label, code] of [
    ['globalThis', 'function f(x) { return globalThis.process; }'],
    ['eval', 'function f(x) { return eval("1+1"); }'],
    ['Function', 'function f(x) { return new Function("return 1")(); }'],
    ['fetch', 'function f(x) { return fetch("http://127.0.0.1"); }'],
  ]) {
    const r = await postSandbox({
      name: 'f',
      source: code,
      testCases: [{ name: label, input: {}, expectedOutput: {} }],
    });
    assert.equal(r.status, 400, `${label} must be rejected with 400`);
    assert.equal(r.data.code, 'unsafe_function_source');
  }

  // 5. Infinite loop times out cleanly (<= 250ms) without crashing host!
  const t0 = Date.now();
  const loopRes = await postSandbox({
    name: 'spin',
    source: 'function spin(x) { while (true) {} }',
    testCases: [{ name: 'infinite', input: { a: 1 }, expectedOutput: { a: 1 } }],
  });
  const elapsed = Date.now() - t0;
  assert.equal(loopRes.status, 200);
  assert.equal(loopRes.data.ok, false);
  assert.equal(loopRes.data.compiled, true);
  assert.equal(loopRes.data.failedCount, 1);
  const diags = loopRes.data.diagnostics as Array<{ stage: string; error: string }>;
  assert.match(diags[0]!.error, /timed out/i);
  assert.ok(elapsed < 4000, `Infinite loop must abort quickly via vm timeout (took ${elapsed}ms)`);

  // 6. Valid TypeScript row transform passes all unit tests cleanly!
  const goodFn = await postSandbox({
    name: 'classifyDealRisk',
    kind: 'row_transform',
    language: 'typescript',
    source: VALID_FN_SOURCE,
    testCases: FN_TEST_CASES,
  });
  assert.equal(goodFn.status, 200);
  assert.equal(goodFn.data.ok, true);
  assert.equal(goodFn.data.compiled, true);
  assert.equal(goodFn.data.passedCount, 2);
  assert.equal(goodFn.data.failedCount, 0);
  assert.equal(goodFn.data.sourceDigest, createHash('sha256').update(VALID_FN_SOURCE, 'utf8').digest('hex'));

  // 7. Workshop validate-view catches hallucinated property & unknown Action, and passes valid view with ZERO DB mutation!
  const postValidate = async (viewSpec: unknown) => {
    const res = await fetch(`${host.origin}/workbench/aifde/workshop/validate-view`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${host.adminToken}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ viewSpec, ontology: host.doc.id }),
    });
    return { status: res.status, data: (await res.json()) as Record<string, unknown> };
  };

  const badView = await postValidate({
    ...BUGGY_WORKSHOP_VIEW_SPEC,
    actions: ['GhostAction'],
  });
  assert.equal(badView.status, 200);
  assert.equal(badView.data.ok, false);
  const errs = badView.data.errors as Array<{ code: string; message: string }>;
  assert.ok(errs.some((e) => e.code === 'unknown_property' && e.message.includes('nonExistentField')));
  assert.ok(errs.some((e) => e.code === 'unknown_action' && e.message.includes('GhostAction')));

  const goodView = await postValidate(VALID_WORKSHOP_VIEW_SPEC);
  assert.equal(goodView.status, 200);
  assert.equal(goodView.data.ok, true);
  assert.equal((goodView.data.errors as unknown[]).length, 0);
  const norm = goodView.data.normalizedViewSpec as { id: string; views: Array<{ kind: string }> };
  assert.equal(norm.id, 'deal-command-center');
  assert.ok(norm.views.some((v) => v.kind === 'metric'));
  assert.ok(norm.views.some((v) => v.kind === 'list'));
  assert.ok(norm.views.some((v) => v.kind === 'action_form'));

  // Confirm ZERO mutations to installed_solution_views during validation!
  const installedRes = await fetch(`${host.origin}/ontology/services/installed_solution_views`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${host.adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ _ontology: host.doc.id }),
  });
  assert.equal(installedRes.status, 200);
  const installed = (await installedRes.json()) as { items: unknown[] };
  assert.equal(installed.items.length, 0, 'validate-view must NEVER mutate installed_solution_views');
});

test('HTTP Fail-Closed Anti-TOCTOU Governed Apply for wasm_function and workshop_view', async (t) => {
  const mock = await startP2MockMdnAgents(t);
  const host = await setupP2LabHost(t, {
    baseUrl: mock.baseUrl,
    token: 'mdn-agents-p2-operator-token',
    defaultMcpServerId: 'mcp-p2-lab',
  });

  const fnSourceDigest = createHash('sha256').update(VALID_FN_SOURCE, 'utf8').digest('hex');
  const fnArtifact = {
    kind: 'wasm_function',
    ontology: host.doc.id,
    base_release_digest: host.published.release,
    name: 'classifyDealRisk',
    function_kind: 'row_transform',
    language: 'typescript',
    version: '1.0.0',
    description: '商机风险分级行变换函数',
    source: VALID_FN_SOURCE,
    source_digest: fnSourceDigest,
    test_cases: FN_TEST_CASES,
    target_object_type: 'CustomerDeal',
  };
  const fnDigest = computeCanonicalArtifactDigest(fnArtifact);

  // 1. Unapproved wasm_function -> 409 proposal_not_approved
  mock.seedProposal({
    id: 'prop-fn-unapproved',
    status: 'awaiting_human_approval',
    created_by: 'user:p2-operator',
    artifact: fnArtifact,
    artifact_digest: fnDigest,
  });
  const unapprovedRes = await fetch(`${host.origin}/workbench/aifde/proposals/prop-fn-unapproved/apply`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${host.adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ expectedArtifactDigest: fnDigest }),
  });
  assert.equal(unapprovedRes.status, 409);
  assert.equal(((await unapprovedRes.json()) as { code: string }).code, 'proposal_not_approved');

  // 2. Approved wasm_function with tampered digest -> 409 artifact_digest_mismatch
  mock.seedProposal({
    id: 'prop-fn-ok',
    status: 'approved',
    created_by: 'user:p2-operator',
    approved_by: 'reviewer@mdn.local',
    artifact: fnArtifact,
    artifact_digest: fnDigest,
  });
  const tamperedRes = await fetch(`${host.origin}/workbench/aifde/proposals/prop-fn-ok/apply`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${host.adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ expectedArtifactDigest: 'f'.repeat(64) }),
  });
  assert.equal(tamperedRes.status, 409);
  assert.equal(((await tamperedRes.json()) as { code: string }).code, 'artifact_digest_mismatch');

  // 3. Approved wasm_function with valid digest -> 200 & persisted in applied_component_packages!
  const applyFnRes = await fetch(`${host.origin}/workbench/aifde/proposals/prop-fn-ok/apply`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${host.adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({
      expectedArtifactDigest: fnDigest,
      expectedBaseReleaseDigest: host.published.release,
      note: 'Approved P2 function apply',
    }),
  });
  assert.equal(applyFnRes.status, 200);
  const applyFnBody = (await applyFnRes.json()) as { ok: boolean; artifactKind: string; receiptRecorded: boolean; result: { name: string; product: string } };
  assert.equal(applyFnBody.ok, true);
  assert.equal(applyFnBody.artifactKind, 'wasm_function');
  assert.equal(applyFnBody.receiptRecorded, true);
  assert.equal(applyFnBody.result.name, 'classifyDealRisk');

  // Verify real PostgreSQL applied_component_packages contains the function!
  const compListRes = await fetch(`${host.origin}/ontology/services/list_applied_components`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${host.adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ _ontology: host.doc.id, kind: 'function' }),
  });
  assert.equal(compListRes.status, 200);
  const compList = (await compListRes.json()) as { items: Array<{ product: string; archiveDigest: string }> };
  assert.ok(compList.items.some((item) => item.product === applyFnBody.result.product && item.archiveDigest === fnSourceDigest));

  // Replay blocked 409 proposal_already_applied
  const replayFn = await fetch(`${host.origin}/workbench/aifde/proposals/prop-fn-ok/apply`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${host.adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ expectedArtifactDigest: fnDigest }),
  });
  assert.equal(replayFn.status, 409);
  assert.equal(((await replayFn.json()) as { code: string }).code, 'proposal_already_applied');

  // 4. Approved workshop_view -> 200 & persisted in installed_solution_views + object_view!
  const wsArtifact = {
    kind: 'workshop_view',
    ontology: host.doc.id,
    base_release_digest: host.published.release,
    view_spec: VALID_WORKSHOP_VIEW_SPEC,
  };
  const wsDigest = computeCanonicalArtifactDigest(wsArtifact);
  mock.seedProposal({
    id: 'prop-ws-ok',
    status: 'approved',
    created_by: 'user:p2-operator',
    approved_by: 'reviewer@mdn.local',
    artifact: wsArtifact,
    artifact_digest: wsDigest,
  });

  const applyWsRes = await fetch(`${host.origin}/workbench/aifde/proposals/prop-ws-ok/apply`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${host.adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({
      expectedArtifactDigest: wsDigest,
      expectedBaseReleaseDigest: host.published.release,
    }),
  });
  assert.equal(applyWsRes.status, 200);
  const applyWsBody = (await applyWsRes.json()) as { ok: boolean; artifactKind: string; receiptRecorded: boolean; result: { solution_id: string; installation_id: string } };
  assert.equal(applyWsBody.ok, true);
  assert.equal(applyWsBody.artifactKind, 'workshop_view');
  assert.equal(applyWsBody.receiptRecorded, true);
  assert.equal(applyWsBody.result.solution_id, 'deal-command-center');

  const viewsRes = await fetch(`${host.origin}/ontology/services/installed_solution_views`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${host.adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ _ontology: host.doc.id }),
  });
  assert.equal(viewsRes.status, 200);
  const viewsData = (await viewsRes.json()) as { items: Array<{ solution: string; title?: string; views: unknown[] }> };
  assert.ok(viewsData.items.some((item) => item.solution === 'deal-command-center' && item.views.length >= 4));
  assert.equal(mock.receiptCalls.filter((c) => c.endpoint === 'apply-receipt').length, 2);
});

test('Playwright Chrome E2E (1440x900): 8-mode bar, Functions Editing 2-iter self-repair + apply, Workshop Builder 2-iter self-repair + instant read-only live preview + apply & 2 screenshots', async (t) => {
  const mock = await startP2MockMdnAgents(t);
  const host = await setupP2LabHost(t, {
    baseUrl: mock.baseUrl,
    token: 'mdn-agents-p2-operator-token',
    defaultMcpServerId: 'mcp-p2-lab',
    defaultProjectId: 'proj-p2-lab',
  });

  const browser = await chromium.launch({
    executablePath: process.env.WORKBENCH_CHROME || undefined,
    headless: true,
  });
  t.after(() => browser.close());

  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  const page = await context.newPage();
  page.setDefaultTimeout(12_000);

  const pageErrors: string[] = [];
  page.on('pageerror', (err) => pageErrors.push(err.message));

  // Connect to Workbench and select CustomerDeal so real records are visible in the left pane
  await page.goto(`${host.origin}/workbench/`);
  await page.locator('#welcome-connect').click();
  await page.locator('#login input[type=password]').fill(host.adminToken);
  await page.locator('#login').getByRole('button', { name: '连接', exact: true }).click();
  await page.locator('#login').waitFor({ state: 'hidden' });
  const typeSelect = page.locator('#main select').nth(1);
  if ((await typeSelect.count()) > 0) {
    await typeSelect.selectOption('CustomerDeal').catch(() => {});
    await page.locator('#main table').getByText('星辰制造集团').first().waitFor({ state: 'visible', timeout: 5000 }).catch(() => {});
  }

  // Open AI FDE drawer
  await page.locator('#ai-fde-toggle').click();
  await page.locator('#ai-fde-drawer').waitFor({ state: 'visible' });

  // Verify all 8 mode tabs (including evolve / AIP 演进) render with zero overflow/clipping at 1440x900
  const modeTabs = page.locator('[data-aifde-mode]');
  assert.equal(await modeTabs.count(), 8);
  assert.equal(await page.locator('[data-aifde-mode="evolve"]').count(), 1);
  const overflowCheck = await page.evaluate(() => {
    const container = document.querySelector('.aifde-mode-tabs');
    if (!container) return { ok: false, reason: 'missing .aifde-mode-tabs' };
    const cRect = container.getBoundingClientRect();
    const tabs = Array.from(container.querySelectorAll('.aifde-mode-tab'));
    for (const tab of tabs) {
      const r = tab.getBoundingClientRect();
      if (r.right > cRect.right + 1 || r.left < cRect.left - 1) {
        return { ok: false, reason: `tab overflow: ${tab.textContent}` };
      }
      if (tab.scrollWidth > tab.clientWidth + 1) {
        return { ok: false, reason: `tab text clipped: ${tab.textContent}` };
      }
    }
    return { ok: true, count: tabs.length };
  });
  assert.equal(overflowCheck.ok, true, JSON.stringify(overflowCheck));

  // =========================================================================
  // Flow A: Functions Editing 2-Iteration Self-Repair Loop + Screenshot #1 + Four-Eyes Governed Apply
  // =========================================================================
  await page.locator('[data-aifde-mode="functions_editing"]').click();
  await page.locator('[data-testid="aifde-fn-workspace"]').waitFor({ state: 'visible' });
  assert.equal(await page.locator('[data-testid="aifde-mode-scope-pill"]').textContent(), '隔离沙箱 · 仅单测');

  await page.locator('[data-testid="aifde-fn-instruction"]').fill('编写 classifyDealRisk 行变换函数，按 dealAmount >= 100000 划分 high 风险并附带边界单测');
  await page.locator('[data-testid="aifde-fn-run-btn"]').click();

  // Wait for 2-iteration pass receipt
  await page.locator('[data-testid="aifde-fn-receipt"]').waitFor({ state: 'visible' });
  const fnTraceText = await page.locator('[data-testid="aifde-fn-trace"]').textContent();
  assert.match(fnTraceText ?? '', /第 1 轮：沙箱单测失败/);
  assert.match(fnTraceText ?? '', /第 2 轮：编译与单测全部通过 \(2\/2\)/);
  const codeText = await page.locator('[data-testid="aifde-fn-code-preview"]').textContent();
  assert.match(codeText ?? '', /amount >= 100000/);

  // Submit structured FDE proposal (mode: functions_editing, artifact.kind: wasm_function)
  await page.locator('[data-testid="aifde-fn-propose-btn"]').click();
  await page.waitForFunction(() => {
    const btn = document.querySelector('[data-testid="aifde-fn-propose-btn"]');
    return Boolean(btn && /已提交四眼提案/.test(btn.textContent || ''));
  });

  // Scroll drawer trace into view so 2-iteration sandbox pass trace, code preview, and proposal status are all crisp in Screenshot #1
  await page.locator('[data-testid="aifde-fn-trace"]').scrollIntoViewIfNeeded();
  const screenshotDir = join(process.cwd(), 'scratch', 'screenshots');
  mkdirSync(screenshotDir, { recursive: true });
  await page.screenshot({ path: join(screenshotDir, 'aifde-p2-functions-editing.png') });

  // Switch to Proposals tab, approve as distinct reviewer, and execute governed apply!
  await page.locator('[data-aifde-tab="proposals"]').click();
  const fnPropId = [...mock.proposals.values()].find((p) => p.mode === 'functions_editing')?.id as string;
  assert.ok(fnPropId, 'functions_editing proposal must be recorded');
  const fnCard = page.locator(`[data-proposal-id="${fnPropId}"]`);
  await fnCard.waitFor({ state: 'visible' });
  assert.match((await fnCard.textContent()) ?? '', /函数编写/);
  assert.match((await fnCard.textContent()) ?? '', /函数代码/);

  await fnCard.locator('.aifde-reviewer-input').fill(mock.reviewerToken);
  await fnCard.locator('.aifde-comment-input').fill('沙箱单测与代码逻辑审核通过');
  await fnCard.getByRole('button', { name: '批准', exact: true }).click();
  await page.locator(`[data-testid="aifde-apply-btn-${fnPropId}"]`).waitFor({ state: 'visible' });
  await page.waitForFunction((id) => {
    const btn = document.querySelector(`[data-testid="aifde-apply-btn-${id}"]`) as HTMLButtonElement | null;
    return Boolean(btn && !btn.disabled);
  }, fnPropId);
  await page.locator(`[data-testid="aifde-apply-btn-${fnPropId}"]`).click();
  await page.locator(`[data-testid="aifde-apply-confirm-btn-${fnPropId}"]`).click();
  await page.locator(`[data-testid="aifde-apply-receipt-${fnPropId}"]`).waitFor({ state: 'visible' });

  // Verify function component is durably stored in PostgreSQL
  const fnAppliedCheck = await fetch(`${host.origin}/ontology/services/list_applied_components`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${host.adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ _ontology: host.doc.id, kind: 'function' }),
  });
  assert.equal(fnAppliedCheck.status, 200);
  const fnAppliedItems = ((await fnAppliedCheck.json()) as { items: Array<{ manifest?: { name?: string } }> }).items;
  assert.ok(fnAppliedItems.some((item) => item.manifest?.name === 'classifyDealRisk'));

  // =========================================================================
  // Flow B: Workshop Builder 2-Iteration Self-Repair + Instant Read-Only Preview + Screenshot #2 + Governed Apply
  // =========================================================================
  await page.locator('[data-aifde-tab="chat"]').click();
  await page.locator('[data-aifde-mode="workshop_builder"]').click();
  await page.locator('[data-testid="aifde-ws-workspace"]').waitFor({ state: 'visible' });
  assert.equal(await page.locator('[data-testid="aifde-mode-scope-pill"]').textContent(), '只读预览 · 不落库');

  await page.locator('[data-testid="aifde-ws-instruction"]').fill('围绕 CustomerDeal 构建大客户商机指挥台，含 KPI 指标、状态筛选、商机列表与赢单审批操作');
  await page.locator('[data-testid="aifde-ws-run-btn"]').click();

  await page.locator('[data-testid="aifde-ws-receipt"]').waitFor({ state: 'visible' });
  const wsTraceText = await page.locator('[data-testid="aifde-ws-trace"]').textContent();
  assert.match(wsTraceText ?? '', /第 1 轮：字段校验失败/);
  assert.match(wsTraceText ?? '', /nonExistentField/);
  assert.match(wsTraceText ?? '', /第 2 轮：Schema 与本体绑定校验通过/);

  // Launch Instant Read-Only Preview in left Workshop pane!
  await page.locator('[data-testid="aifde-ws-preview-btn"]').click();
  await page.locator('[data-testid="aifde-workshop-preview-banner"]').waitFor({ state: 'visible' });
  const bannerText = await page.locator('[data-testid="aifde-workshop-preview-banner"]').textContent();
  assert.match(bannerText ?? '', /AI FDE 只读预览/);

  // Verify live KPI strip + real Ontology CustomerDeal rows are rendered!
  await page.locator('.kpi-strip .kpi-card').first().waitFor({ state: 'visible' });
  await page.locator('#main table').getByText('星辰制造集团').first().waitFor({ state: 'visible' });
  await page.locator('#main table').getByText('极光智能科技').first().waitFor({ state: 'visible' });
  const kpiValues = await page.locator('.kpi-strip .kpi-value').allTextContents();
  assert.ok(kpiValues.includes('3'), `Expected total KPI count 3 from live DB, got ${JSON.stringify(kpiValues)}`);

  // Verify ZERO mutation to installed_solution_views during read-only preview!
  const beforeInstallCheck = await fetch(`${host.origin}/ontology/services/installed_solution_views`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${host.adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ _ontology: host.doc.id }),
  });
  assert.equal(((await beforeInstallCheck.json()) as { items: unknown[] }).items.length, 0, 'Preview must NOT mutate installed_solution_views');

  // Scroll Workshop Builder 2-iteration trace into view and capture Screenshot #2
  await page.locator('[data-testid="aifde-ws-trace"]').scrollIntoViewIfNeeded();
  await page.screenshot({ path: join(screenshotDir, 'aifde-p2-workshop-builder-preview.png') });

  // Submit Workshop View as Four-Eyes FDE Proposal, approve as distinct reviewer, and execute governed apply!
  await page.locator('[data-testid="aifde-ws-propose-btn"]').click();
  await page.waitForFunction(() => {
    const btn = document.querySelector('[data-testid="aifde-ws-propose-btn"]');
    return Boolean(btn && /已提交四眼提案/.test(btn.textContent || ''));
  });

  await page.locator('[data-aifde-tab="proposals"]').click();
  const wsPropId = [...mock.proposals.values()].find((p) => p.mode === 'workshop_builder')?.id as string;
  assert.ok(wsPropId, 'workshop_builder proposal must be recorded');
  const wsCard = page.locator(`[data-proposal-id="${wsPropId}"]`);
  await wsCard.waitFor({ state: 'visible' });
  assert.match((await wsCard.textContent()) ?? '', /应用构建/);
  assert.match((await wsCard.textContent()) ?? '', /Workshop 视图/);

  await wsCard.locator('.aifde-reviewer-input').fill(mock.reviewerToken);
  await wsCard.locator('.aifde-comment-input').fill('Workshop 视图只读预览与字段绑定校验通过');
  await wsCard.getByRole('button', { name: '批准', exact: true }).click();
  await page.waitForFunction((id) => {
    const btn = document.querySelector(`[data-testid="aifde-apply-btn-${id}"]`) as HTMLButtonElement | null;
    return Boolean(btn && !btn.disabled);
  }, wsPropId);
  await page.locator(`[data-testid="aifde-apply-btn-${wsPropId}"]`).click();
  await page.locator(`[data-testid="aifde-apply-confirm-btn-${wsPropId}"]`).click();
  await page.locator(`[data-testid="aifde-apply-receipt-${wsPropId}"]`).waitFor({ state: 'visible' });

  // Verify Workshop view is NOW durably installed in installed_solution_views!
  const afterInstallCheck = await fetch(`${host.origin}/ontology/services/installed_solution_views`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${host.adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ _ontology: host.doc.id }),
  });
  const afterItems = ((await afterInstallCheck.json()) as { items: Array<{ solution: string; title?: string }> }).items;
  assert.ok(afterItems.some((item) => item.solution === 'deal-command-center' && item.title === '大客户商机指挥台'));

  // Zero uncaught page errors across the entire E2E flow!
  assert.deepEqual(pageErrors, []);
});
