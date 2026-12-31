import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdirSync, readFileSync } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import express from 'express';
import { chromium } from 'playwright-core';
import { createHostApp } from '../apps/gateway/host.js';
import { mountOntologyWorkbench, WORKBENCH_MODULES } from '../apps/gateway/ontology-workbench.js';
import {
  parseConfiguredAiFdeUrl,
  resolveAiFdeConfig,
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

function aiFdeOntology(): OntologyDocument {
  return {
    id: 'AiFdeLab',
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
        description: '客户、商机与交付对象',
        objectTypes: ['Account', 'CustomerDeal', 'Owner'],
      },
      {
        apiName: 'Governance',
        displayName: '治理与交付',
        description: '里程碑与风险审阅',
        objectTypes: ['Milestone', 'RiskReview'],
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
        description: '可自助导入的商机对象',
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
      {
        apiName: 'Owner',
        displayName: '负责人',
        description: '负责交付的工程师或客户经理',
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {},
        properties: {
          id: { description: '负责人编号', required: true, schema: { type: 'string' } },
          name: { description: '姓名', required: true, schema: { type: 'string' } },
        },
      },
      {
        apiName: 'Milestone',
        displayName: '交付里程碑',
        description: '项目推进节点',
        primaryKey: 'id',
        titleProperty: 'title',
        interfaces: {},
        properties: {
          id: { description: '节点编号', required: true, schema: { type: 'string' } },
          title: { description: '里程碑名称', required: true, schema: { type: 'string' } },
        },
      },
      {
        apiName: 'RiskReview',
        displayName: '治理审阅',
        description: '四眼审批与风险核查记录',
        primaryKey: 'id',
        titleProperty: 'summary',
        interfaces: {},
        properties: {
          id: { description: '审阅编号', required: true, schema: { type: 'string' } },
          summary: { description: '审阅结论', required: true, schema: { type: 'string' } },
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
      {
        apiName: 'OwnerManagesDeal',
        description: '负责人跟进商机',
        from: { type: 'Owner', name: 'deals', cardinality: 'many' },
        to: { type: 'CustomerDeal', name: 'owner', cardinality: 'one' },
      },
      {
        apiName: 'DealHasMilestone',
        description: '商机拆解为交付里程碑',
        from: { type: 'CustomerDeal', name: 'milestones', cardinality: 'many' },
        to: { type: 'Milestone', name: 'deal', cardinality: 'one' },
      },
      {
        apiName: 'DealHasRiskReview',
        description: '商机关联治理审阅',
        from: { type: 'CustomerDeal', name: 'reviews', cardinality: 'many' },
        to: { type: 'RiskReview', name: 'deal', cardinality: 'one' },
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

interface MockAgentsRecordedRequest {
  method: string;
  url: string;
  authorization?: string;
  foundryActor?: string;
  body?: unknown;
}

async function startMockMdnAgentsServer(t: import('node:test').TestContext) {
  const recorded: MockAgentsRecordedRequest[] = [];
  const proposals: Array<Record<string, unknown>> = [
    {
      id: 'prop-1001',
      proposal_id: 'prop-1001',
      title: 'CustomerDeal 新增风险评分字段与导入管道方案',
      goal: '将客户商机 CSV 样本映射至 CustomerDealFeed，并评估下游审阅视图影响面。',
      status: 'awaiting_human_approval',
      approval_required: true,
      blocking_reasons: [],
      created_by: 'operator@mdn.local',
      viewer_subject_id: 'operator@mdn.local',
      viewer_can_approve: false,
      viewer_approval_block_reason:
        'four-eyes policy: proposal creator cannot self-approve; an independent reviewer must approve this proposal',
      impact_plan: {
        matched_targets: [
          { target_kind: 'pipeline', target_name: 'import-customer-deal' },
          { target_kind: 'object_type', target_name: 'CustomerDeal' },
        ],
      },
      generated_changes: {
        summary: '新增 CustomerDealFeed 映射规则 4 项，影响下游对象视图 2 个',
      },
      audit_history: [
        {
          id: 'aud-1',
          action: 'fde.proposal_created',
          actor_type: 'user',
          details: { subject: 'operator@mdn.local' },
          created_at: '2026-12-08T07:00:00Z',
        },
      ],
    },
  ];
  const sessions = new Map<string, { id: string; events: Array<Record<string, unknown>> }>();
  let proposalSeq = 1002;
  let sessionSeq = 1;

  const readJson = async (req: IncomingMessage): Promise<unknown> => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    const raw = Buffer.concat(chunks).toString('utf8');
    if (!raw) return {};
    return JSON.parse(raw);
  };

  const server = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    const url = req.url ?? '/';
    const parsedUrl = new URL(url, 'http://127.0.0.1');
    const body = req.method === 'POST' ? await readJson(req) : undefined;
    recorded.push({
      method: req.method ?? 'GET',
      url,
      authorization: req.headers.authorization,
      foundryActor: typeof req.headers['x-foundry-actor'] === 'string' ? req.headers['x-foundry-actor'] : undefined,
      body,
    });

    const json = (status: number, data: unknown) => {
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(data));
    };

    if (req.method === 'GET' && parsedUrl.pathname === '/healthz') {
      return json(200, { status: 'ok', service: 'mdn-agents-mock' });
    }
    if (req.method === 'GET' && parsedUrl.pathname === '/api/providers') {
      return json(200, [
        { id: 'prov-1', name: 'openai-primary', status: 'active' },
        { id: 'prov-2', name: 'anthropic-secondary', status: 'active' },
      ]);
    }
    if (req.method === 'GET' && parsedUrl.pathname === '/api/fde/proposals') {
      const statusFilter = parsedUrl.searchParams.get('status');
      const filtered = statusFilter ? proposals.filter((p) => p.status === statusFilter) : proposals;
      return json(200, filtered);
    }
    if (req.method === 'POST' && parsedUrl.pathname === '/api/fde/proposals') {
      const input = (body ?? {}) as Record<string, unknown>;
      const id = `prop-${proposalSeq++}`;
      const created: Record<string, unknown> = {
        id,
        proposal_id: id,
        mcp_server_id: input.mcp_server_id ?? null,
        project_id: input.project_id ?? null,
        title: String(input.title ?? 'Untitled Proposal'),
        goal: String(input.goal ?? ''),
        status: 'awaiting_human_approval',
        approval_required: true,
        blocking_reasons: [],
        created_by: 'operator@mdn.local',
        viewer_subject_id: 'operator@mdn.local',
        viewer_can_approve: false,
        viewer_approval_block_reason: 'four-eyes policy: proposal creator cannot self-approve',
        impact_plan: {
          matched_targets: [{ target_kind: 'datasource', target_name: 'CustomerDealFeed' }],
        },
        generated_changes: input.generated_changes ?? { summary: '只读提案已创建' },
        input_samples: input.input_samples ?? {},
        audit_history: [
          {
            id: `aud-${id}`,
            action: 'fde.proposal_created',
            actor_type: 'user',
            created_at: '2026-12-08T07:10:00Z',
          },
        ],
      };
      proposals.unshift(created);
      return json(200, created);
    }

    const proposalDetailMatch = /^\/api\/fde\/proposals\/([^/]+)$/.exec(parsedUrl.pathname);
    if (req.method === 'GET' && proposalDetailMatch) {
      const found = proposals.find((p) => p.id === proposalDetailMatch[1]);
      if (!found) return json(404, { error: 'Proposal not found' });
      return json(200, found);
    }

    const proposalActionMatch = /^\/api\/fde\/proposals\/([^/]+)\/(approve|reject|continue|cancel)$/.exec(
      parsedUrl.pathname,
    );
    if (req.method === 'POST' && proposalActionMatch) {
      const [, id, action] = proposalActionMatch;
      const found = proposals.find((p) => p.id === id);
      if (!found) return json(404, { error: 'Proposal not found' });
      if (action === 'approve') {
        found.status = 'approved';
        found.approved_by = 'reviewer@mdn.local';
        found.viewer_can_approve = false;
        found.viewer_approval_block_reason = null;
      } else if (action === 'reject') {
        found.status = 'rejected';
        found.rejected_by = 'reviewer@mdn.local';
      } else if (action === 'continue') {
        found.status = 'continued';
      } else if (action === 'cancel') {
        found.status = 'cancelled';
      }
      return json(200, found);
    }

    const detail = /^\/api\/sessions\/([^/]+)$/.exec(parsedUrl.pathname);
    if (req.method === 'GET' && detail && sessions.has(detail[1]!)) {
      return json(200, { id: detail[1], created_by: 'aifde-admin' });
    }
    if (req.method === 'POST' && parsedUrl.pathname === '/api/sessions') {
      const input = (body ?? {}) as Record<string, unknown>;
      const sid = `sess-${sessionSeq++}`;
      const prompt = String(input.message ?? '');
      const reply = prompt.includes('customer_deals.csv')
        ? '已完成 customer_deals.csv（3 行，4 列）的只读结构分析：建议通过 CustomerDealFeed 映射 dealId/customerName/status/dealAmount，并生成受四眼审批保护的 FDE 提案。'
        : '已收到当前工作台上下文与指令，建议先查看变更影响面并生成只读提案。';
      sessions.set(sid, {
        id: sid,
        events: [
          { id: 'ev-1', session_id: sid, seq: 1, event_type: 'user.message', payload: { message: prompt } },
          { id: 'ev-2', session_id: sid, seq: 2, event_type: 'assistant.message', payload: { message: reply } },
        ],
      });
      return json(200, { id: sid, created_by: req.headers['x-mdn-agents-subject'], title: input.title ?? 'AI FDE', reply });
    }

    const sessionMsgMatch = /^\/api\/sessions\/([^/]+)\/messages$/.exec(parsedUrl.pathname);
    if (req.method === 'POST' && sessionMsgMatch) {
      const sid = sessionMsgMatch[1]!;
      const sess = sessions.get(sid);
      if (!sess) return json(404, { error: 'Session not found' });
      const input = (body ?? {}) as Record<string, unknown>;
      const nextSeq = sess.events.length + 1;
      const reply = `AI FDE 回复（会话 ${sid}）：已结合实时上下文分析「${String(input.message ?? '').slice(0, 48)}」。`;
      sess.events.push({ id: `ev-${nextSeq}`, session_id: sid, seq: nextSeq, event_type: 'user.message', payload: input });
      sess.events.push({
        id: `ev-${nextSeq + 1}`,
        session_id: sid,
        seq: nextSeq + 1,
        event_type: 'assistant.message',
        payload: { message: reply },
      });
      return json(200, { id: `ev-${nextSeq}`, session_id: sid, seq: nextSeq, reply });
    }

    const sessionEventsMatch = /^\/api\/sessions\/([^/]+)\/events$/.exec(parsedUrl.pathname);
    if (req.method === 'GET' && sessionEventsMatch) {
      const sess = sessions.get(sessionEventsMatch[1]!);
      if (!sess) return json(404, { error: 'Session not found' });
      return json(200, sess.events);
    }

    return json(404, { error: `Unexpected mock MDN-Agents route: ${req.method} ${url}` });
  });

  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  return { baseUrl, recorded, proposals };
}

async function setupAiFdeHost(
  t: import('node:test').TestContext,
  aiFdeOptions?: WorkbenchAiFdeProxyOptions,
) {
  const f = await fixture();
  t.after(f.close);
  const doc = aiFdeOntology();
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([['ReadCustomerDeals', async () => ({})]]),
    new Map([['CustomerDealFeed', { async assertCurrent() {}, async apply() { throw new Error('Unexpected direct source write'); } }]]),
  );
  const meta = new Metadata(f.db, doc.id);
  const admin = { owner: 'user:aifde-admin', subject: 'aifde-admin', scopes: ['ontology:read', 'ontology:write'] };
  const reviewer = { owner: 'user:aifde-reviewer', subject: 'aifde-reviewer', scopes: ['ontology:read', 'ontology:write'] };
  const grants = [
    ...businessGrants(modelDef),
    { resource: resource(doc.id, 'datasource', 'CustomerDealFeed'), permission: 'ingest_source' as const },
    { resource: doc.id, permission: 'edit_definition' as const },
    { resource: doc.id, permission: 'manage_definition' as const },
  ];
  await setGrants(f.db, admin.owner, grants);
  await setGrants(f.db, reviewer.owner, grants);

  const access = await Access.load(f.db, admin);
  const published = await meta.publish(doc, capabilities, access);
  const objects = new Objects(f.db, published, access);
  await objects.create({ type: 'Account', id: 'acc-1' }, { id: 'acc-1', name: '星云科技', tier: 'Enterprise' });
  await objects.create(
    { type: 'CustomerDeal', id: 'deal-101' },
    { dealId: 'deal-101', customerName: '星云科技', status: 'qualified', dealAmount: 480000 },
  );
  await objects.create({ type: 'Owner', id: 'own-1' }, { id: 'own-1', name: '林致远' });
  await objects.link({
    type: 'AccountHasDeal',
    from: { type: 'Account', id: 'acc-1' },
    to: { type: 'CustomerDeal', id: 'deal-101' },
  });

  const root = await mkdtemp(join(tmpdir(), 'foundry-aifde-drawer-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const snapshotDir = join(root, 'snapshots');

  const adminToken = 'tok-aifde-admin-'.repeat(3);
  const reviewerToken = 'tok-aifde-review-'.repeat(3);
  const tokens: Record<string, typeof admin> = {
    [adminToken]: admin,
    [reviewerToken]: reviewer,
  };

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
      const p = tokens[supplied];
      if (!p) throw new Error('Invalid token');
      return p;
    },
    undefined,
    {
      dataConnections: { snapshotStorageRoot: snapshotDir, allowedInputRoots: [] },
      aiFde: aiFdeOptions ?? { env: {} },
    },
  );
  server.on('request', host.app);

  return { origin, adminToken, reviewerToken, doc };
}

test('ai-fde-drawer.js static asset hygiene, CSP safety, and pure helper exports', async (t) => {
  const app = express();
  const config = readConfig({
    DATABASE_URL: 'postgresql://postgres:postgres@127.0.0.1:5432/postgres',
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: 'dev-aifde-asset-token-'.repeat(2),
  });
  mountOntologyWorkbench(
    app,
    config,
    async () => ({ owner: 'user:wb', scopes: ['ontology:read', 'ontology:write'] }),
    'AiFdeLab',
  );
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const htmlRes = await fetch(`${baseUrl}/workbench/`);
  assert.equal(htmlRes.status, 200);
  const csp = htmlRes.headers.get('content-security-policy') ?? '';
  assert.ok(csp.includes("connect-src 'self'"), 'CSP must retain connect-src self');
  assert.ok(csp.includes("script-src 'self'"), 'CSP must retain script-src self');
  const html = await htmlRes.text();
  const match = html.match(/src="(\/workbench\/build\/[^/]+)\/core\.js"/);
  assert.ok(match, 'HTML should include versioned build root');
  const buildRoot = match[1];

  assert.ok(WORKBENCH_MODULES.includes('ai-fde-drawer.js'), 'WORKBENCH_MODULES must register ai-fde-drawer.js');
  assert.ok(WORKBENCH_MODULES.includes('pipeline-builder.js'), 'WORKBENCH_MODULES must retain pipeline-builder.js');
  const drawerRes = await fetch(`${baseUrl}${buildRoot}/ai-fde-drawer.js`);
  assert.equal(drawerRes.status, 200);
  assert.equal(drawerRes.headers.get('cache-control'), 'public, max-age=31536000, immutable');
  const source = await drawerRes.text();
  const onDiskPath = join(process.cwd(), 'apps/ontology-workbench/ai-fde-drawer.js');
  assert.equal(source, readFileSync(onDiskPath, 'utf8'));
  assert.equal(/\binnerHTML\b/.test(source), false, 'ai-fde-drawer.js must contain zero innerHTML');
  assert.equal(/\bouterHTML\b/.test(source), false, 'ai-fde-drawer.js must contain zero outerHTML');
  assert.equal(/https?:\/\/(?:cdn|unpkg|jsdelivr)/i.test(source), false, 'ai-fde-drawer.js must contain zero external CDN URLs');

  const mod = (await import(pathToFileURL(onDiskPath).href)) as {
    classifyDroppedFile: (name: string, mime?: string) => string;
    uploadOptionsForFile: (name: string) => { format: string; delimiter: string; hasHeader: boolean };
    buildLiveContextSnapshot: (state: unknown) => { chips: Array<{ id: string; label: string }> };
    formatProposalStatus: (status: string) => { label: string; tone: string };
  };
  assert.equal(mod.classifyDroppedFile('deals.csv'), 'structured');
  assert.equal(mod.classifyDroppedFile('deals.tsv'), 'structured');
  assert.equal(mod.classifyDroppedFile('events.jsonl'), 'structured');
  assert.equal(mod.classifyDroppedFile('schema.json'), 'json');
  assert.equal(mod.classifyDroppedFile('spec.md'), 'text');
  assert.equal(mod.classifyDroppedFile('query.sql'), 'text');
  assert.equal(mod.classifyDroppedFile('config.yaml'), 'text');
  assert.equal(mod.classifyDroppedFile('binary.exe'), 'unsupported');
  assert.equal(mod.uploadOptionsForFile('deals.tsv').delimiter, '\t');
  assert.equal(mod.uploadOptionsForFile('events.jsonl').format, 'ndjson');
  assert.equal(mod.formatProposalStatus('awaiting_human_approval').tone, 'warning');

  const snap = mod.buildLiveContextSnapshot({
    ontology: 'AiFdeLab',
    page: 'model',
    activeType: 'CustomerDeal',
    membership: { version: '2', release: 'rel-2' },
    selected: { ref: { type: 'CustomerDeal', id: 'deal-101' }, properties: { customerName: '星云科技' } },
    lastError: { message: '示例错误摘要' },
  });
  assert.ok(snap.chips.some((c) => c.id === 'ontology' && c.label.includes('AiFdeLab v2')));
  assert.ok(snap.chips.some((c) => c.id === 'page' && c.label.includes('本体建模')));
  assert.ok(snap.chips.some((c) => c.id === 'objectRef' && c.label.includes('CustomerDeal/deal-101')));
  assert.ok(snap.chips.some((c) => c.id === 'lastError' && c.label.includes('示例错误摘要')));
});

test('AI FDE URL parser and foundryEnv precedence enforce fail-closed SSRF boundaries', () => {
  assert.equal(parseConfiguredAiFdeUrl(undefined).url, undefined);
  assert.ok(parseConfiguredAiFdeUrl('http://127.0.0.1:4780').url);
  assert.ok(parseConfiguredAiFdeUrl('http://localhost:4780').url);
  assert.ok(parseConfiguredAiFdeUrl('http://[::1]:4780').url);
  assert.ok(parseConfiguredAiFdeUrl('https://agents.internal.example').url);

  // Blocked SSRF / malformed targets
  assert.ok(parseConfiguredAiFdeUrl('http://169.254.169.254/latest/meta-data').error);
  assert.ok(parseConfiguredAiFdeUrl('http://0.0.0.0:4780').error);
  assert.ok(parseConfiguredAiFdeUrl('file:///etc/passwd').error);
  assert.ok(parseConfiguredAiFdeUrl('http://user:pass@127.0.0.1:4780').error);
  assert.ok(parseConfiguredAiFdeUrl('http://127.0.0.1:4780/?evil=1').error);

  // Precedence: FOUNDRY_AIFDE_URL > MDN_FOUNDRY_AIFDE_URL
  const resolved = resolveAiFdeConfig({
    env: {
      MDN_FOUNDRY_AIFDE_URL: 'http://127.0.0.1:4789',
      FOUNDRY_AIFDE_URL: 'http://127.0.0.1:4780',
      FOUNDRY_AIFDE_DEFAULT_MCP_SERVER_ID: 'mcp-srv-1',
      FOUNDRY_AIFDE_PROJECT_ID: 'proj-1',
    },
  });
  assert.equal(resolved.configured, true);
  assert.equal(resolved.baseUrl?.origin, 'http://127.0.0.1:4780');
  assert.equal(resolved.defaultMcpServerId, 'mcp-srv-1');
  assert.equal(resolved.defaultProjectId, 'proj-1');
});

test('Gateway /workbench/aifde/* enforces auth, graceful unconfigured status, four-eyes separation, and SSRF guards', async (t) => {
  // 1. Unconfigured host
  const unconfigured = await setupAiFdeHost(t, { env: {} });

  // Unauthenticated must return 401
  const unauthStatus = await fetch(`${unconfigured.origin}/workbench/aifde/status`);
  assert.equal(unauthStatus.status, 401);
  const unauthProposals = await fetch(`${unconfigured.origin}/workbench/aifde/proposals`);
  assert.equal(unauthProposals.status, 401);
  const unauthSessions = await fetch(`${unconfigured.origin}/workbench/aifde/sessions`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ title: 'x' }),
  });
  assert.equal(unauthSessions.status, 401);

  // Authenticated unconfigured status returns graceful { configured: false }
  const statusRes = await fetch(`${unconfigured.origin}/workbench/aifde/status`, {
    headers: { Authorization: `Bearer ${unconfigured.adminToken}` },
  });
  assert.equal(statusRes.status, 200);
  assert.equal(statusRes.headers.get('cache-control'), 'no-store');
  const statusBody = (await statusRes.json()) as { configured: boolean; healthy: boolean; capabilities: string[] };
  assert.equal(statusBody.configured, false);
  assert.equal(statusBody.healthy, false);
  assert.ok(statusBody.capabilities.includes('local_impact_analysis'));

  const uncfgPropsRes = await fetch(`${unconfigured.origin}/workbench/aifde/proposals`, {
    headers: { Authorization: `Bearer ${unconfigured.adminToken}` },
  });
  assert.equal(uncfgPropsRes.status, 503);

  // 2. Configured host pointing at mock MDN-Agents
  const mock = await startMockMdnAgentsServer(t);
  const operatorSvcToken = 'mdn-agents-operator-token-xyz';
  const distinctReviewerToken = 'mdn-agents-reviewer-token-abc';
  const configured = await setupAiFdeHost(t, {
    baseUrl: mock.baseUrl,
    token: operatorSvcToken,
    defaultMcpServerId: 'mcp-default-01',
    defaultProjectId: 'proj-default-01',
  });

  const cfgStatusRes = await fetch(`${configured.origin}/workbench/aifde/status`, {
    headers: { Authorization: `Bearer ${configured.adminToken}` },
  });
  assert.equal(cfgStatusRes.status, 200);
  const cfgStatus = (await cfgStatusRes.json()) as {
    configured: boolean;
    healthy: boolean;
    providersCount?: number;
    capabilities: string[];
  };
  assert.equal(cfgStatus.configured, true);
  assert.equal(cfgStatus.healthy, true);
  assert.equal(cfgStatus.providersCount, 2);
  assert.ok(cfgStatus.capabilities.includes('four_eyes_approval'));

  // List & create proposals (verifying defaultMcpServerId & defaultProjectId injection)
  const createPropRes = await fetch(`${configured.origin}/workbench/aifde/proposals`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${configured.adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      title: '测试只读变更提案',
      goal: '验证默认 MCP server 注入与四眼策略',
    }),
  });
  assert.equal(createPropRes.status, 200);
  const createdProp = (await createPropRes.json()) as { id: string; mcp_server_id: string; project_id: string };
  assert.equal(createdProp.mcp_server_id, 'mcp-default-01');
  assert.equal(createdProp.project_id, 'proj-default-01');

  // Four-eyes check A: approving without X-Reviewer-Authorization MUST be blocked 403 (no silent self-approval!)
  const beforeApproveCalls = mock.recorded.length;
  const selfApproveRes = await fetch(`${configured.origin}/workbench/aifde/proposals/${createdProp.id}/approve`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${configured.adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({ comment: 'trying self approve' }),
  });
  assert.equal(selfApproveRes.status, 403);
  assert.equal(mock.recorded.length, beforeApproveCalls, 'Blocked self-approval must never reach upstream MDN-Agents');

  // Four-eyes check B: approving with X-Reviewer-Authorization identical to operator token MUST be blocked 403
  const sameCredApproveRes = await fetch(`${configured.origin}/workbench/aifde/proposals/${createdProp.id}/approve`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${configured.adminToken}`,
      'X-Reviewer-Authorization': `Bearer ${operatorSvcToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({ comment: 'same token attempt' }),
  });
  assert.equal(sameCredApproveRes.status, 403);
  assert.equal(mock.recorded.length, beforeApproveCalls);

  // Four-eyes check C: approving with distinct X-Reviewer-Authorization succeeds & forwards reviewer token upstream
  const validApproveRes = await fetch(`${configured.origin}/workbench/aifde/proposals/${createdProp.id}/approve`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${configured.adminToken}`,
      'X-Reviewer-Authorization': `Bearer ${distinctReviewerToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({ comment: 'LGTM from independent reviewer' }),
  });
  assert.equal(validApproveRes.status, 200);
  const approvedProp = (await validApproveRes.json()) as { status: string };
  assert.equal(approvedProp.status, 'approved');
  const lastApproveUpstream = mock.recorded.at(-1);
  assert.equal(lastApproveUpstream?.url, `/api/fde/proposals/${createdProp.id}/approve`);
  assert.equal(lastApproveUpstream?.authorization, `Bearer ${distinctReviewerToken}`);

  // SSRF / path-traversal / invalid action rejection
  const traversalRes = await fetch(`${configured.origin}/workbench/aifde/proposals/..%2F..%2Fetc%2Fpasswd`, {
    headers: { Authorization: `Bearer ${configured.adminToken}` },
  });
  assert.equal(traversalRes.status, 400);

  const urlOverrideBodyRes = await fetch(`${configured.origin}/workbench/aifde/proposals`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${configured.adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({ title: 'x', upstreamUrl: 'http://169.254.169.254' }),
  });
  assert.equal(urlOverrideBodyRes.status, 400);

  const urlOverrideHeaderRes = await fetch(`${configured.origin}/workbench/aifde/proposals`, {
    headers: {
      Authorization: `Bearer ${configured.adminToken}`,
      'X-Upstream-Url': 'http://169.254.169.254',
    },
  });
  assert.equal(urlOverrideHeaderRes.status, 400);

  const badActionRes = await fetch(`${configured.origin}/workbench/aifde/proposals/${createdProp.id}/delete`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${configured.adminToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({}),
  });
  assert.equal(badActionRes.status, 400);
});

test('Playwright Chrome E2E: right-side AI FDE drawer, live context, drag-and-drop CSV staging, chat & four-eyes proposals', async (t) => {
  const mock = await startMockMdnAgentsServer(t);
  const lab = await setupAiFdeHost(t, {
    baseUrl: mock.baseUrl,
    token: 'mdn-agents-operator-e2e-token',
    defaultMcpServerId: 'mcp-e2e-server',
    defaultProjectId: 'proj-e2e',
  });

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
  t.after(() => browser?.close());

  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  const page = await context.newPage();
  page.setDefaultTimeout(12000);
  const pageErrors: string[] = [];
  const consoleErrors: string[] = [];
  const failedRequests: string[] = [];
  page.on('pageerror', (e) => pageErrors.push(e.message));
  page.on('console', (msg) => {
    if (msg.type() === 'error') {
      const locUrl = msg.location()?.url ?? '';
      if (locUrl.endsWith('/favicon.ico')) return;
      consoleErrors.push(`${msg.text()} (${locUrl})`);
    }
  });
  page.on('response', (res) => {
    if (res.status() >= 400 && !res.url().endsWith('/favicon.ico')) {
      failedRequests.push(`${res.status()} ${res.url()}`);
    }
  });

  // Connect to Workbench
  await page.goto(`${lab.origin}/workbench/`);
  await page.locator('#welcome-connect').click();
  await page.locator('#login input[type="password"]').fill(lab.adminToken);
  await page.locator('#login').getByRole('button', { name: '连接', exact: true }).click();
  await page.locator('#definition-status[data-release]').waitFor();

  // Navigate to Canvas Ontology Graph ('model') so left side shows the interactive graph
  await page.locator('nav [data-page="model"]').click();
  await page.locator('.model-graph-canvas-host canvas.graph-canvas').waitFor({ state: 'visible' });
  await page.waitForTimeout(250);

  // Topbar AI FDE toggle button visible with green connected dot
  const toggleBtn = page.locator('#ai-fde-toggle');
  await toggleBtn.waitFor({ state: 'visible' });
  await page.locator('#ai-fde-toggle .aifde-dot.connected').waitFor({ state: 'visible' });

  // Open via button click
  await toggleBtn.click();
  const drawer = page.locator('#ai-fde-drawer');
  await drawer.waitFor({ state: 'visible' });
  assert.equal(await toggleBtn.getAttribute('aria-expanded'), 'true');

  // Verify live context chips reflect current ontology & page
  await page.locator('[data-context-chip="ontology"]').waitFor({ state: 'visible' });
  assert.ok((await page.locator('[data-context-chip="ontology"]').textContent())?.includes('AiFdeLab'));
  assert.ok((await page.locator('[data-context-chip="page"]').textContent())?.includes('本体建模'));

  // Esc collapses drawer; Ctrl+K re-opens drawer
  await page.keyboard.press('Escape');
  await drawer.waitFor({ state: 'hidden' });
  await page.keyboard.press('Control+k');
  await drawer.waitFor({ state: 'visible' });

  // Simulate drag-and-drop CSV file onto #ai-fde-drawer
  const csvContent = [
    'dealId,customerName,status,dealAmount',
    'deal-201,启明智造,proposal,620000',
    'deal-202,蓝海能源,negotiation,950000',
    'deal-203,云桥物流,qualified,310000',
  ].join('\n');

  await page.evaluate((csv) => {
    const target = document.querySelector('#ai-fde-drawer');
    if (!target) throw new Error('Drawer element missing');
    const file = new File([csv], 'customer_deals.csv', { type: 'text/csv' });
    const dt = new DataTransfer();
    dt.items.add(file);
    target.dispatchEvent(new DragEvent('dragenter', { bubbles: true, cancelable: true, dataTransfer: dt }));
    target.dispatchEvent(new DragEvent('dragover', { bubbles: true, cancelable: true, dataTransfer: dt }));
    target.dispatchEvent(new DragEvent('drop', { bubbles: true, cancelable: true, dataTransfer: dt }));
  }, csvContent);

  // Verify attachment card rendered with detected columns & row count
  const csvCard = page.locator('.aifde-file-card.structured');
  await csvCard.waitFor({ state: 'visible' });
  const cardText = await csvCard.textContent();
  assert.ok(cardText?.includes('customer_deals.csv'), `Expected filename in card: ${cardText}`);
  assert.ok(cardText?.includes('3 行'), `Expected 3 rows in card: ${cardText}`);
  assert.ok(cardText?.includes('dealId') && cardText?.includes('customerName'), `Expected column summary: ${cardText}`);

  // Verify "一键带入数据导入向导" opens pre-populated Step 2 with auto-matched columns
  await csvCard.getByRole('button', { name: '一键带入数据导入向导', exact: true }).click();
  await page.locator('#editor[open] .fde-wizard').waitFor({ state: 'visible' });
  const wizardText = await page.locator('#editor[open] .fde-wizard').textContent();
  assert.ok(wizardText?.includes('CustomerDealFeed') || wizardText?.includes('目标对象与字段映射'));
  await page.locator('#editor button[aria-label="关闭"]').click();
  await page.locator('#editor[open]').waitFor({ state: 'hidden' });

  // Click "让 AI FDE 分析并起草导入/变更方案" -> dispatches to mock MDN-Agents /api/sessions and renders reply
  await csvCard.getByRole('button', { name: '让 AI FDE 分析并起草导入/变更方案', exact: true }).click();
  await page.locator('.aifde-msg-assistant').first().waitFor({ state: 'visible' });
  const assistantText = await page.locator('.aifde-msg-assistant').first().textContent();
  assert.ok(assistantText?.includes('customer_deals.csv'), `Expected assistant analysis reply: ${assistantText}`);

  // Switch to FDE Proposals & Approval tab
  await page.locator('[data-aifde-tab="proposals"]').click();
  const proposalCard = page.locator('.aifde-proposal-card[data-proposal-id="prop-1001"]');
  await proposalCard.waitFor({ state: 'visible' });
  assert.equal(await page.locator('[data-aifde-tab="proposals"]').getAttribute('aria-selected'), 'true');
  assert.equal(await page.locator('[data-aifde-tab="chat"]').getAttribute('aria-selected'), 'false');
  const propText = await proposalCard.textContent();
  assert.ok(propText?.includes('待人工审批'), `Expected pending badge: ${propText}`);
  assert.ok(propText?.includes('import-customer-deal'), `Expected matched_targets chip: ${propText}`);
  assert.ok(propText?.includes('四眼审批保护'), `Expected four-eyes guard banner: ${propText}`);

  // Approve button must be disabled when viewer_can_approve === false and no reviewer token entered
  const approveBtn = proposalCard.getByRole('button', { name: '批准', exact: true });
  assert.equal(await approveBtn.isDisabled(), true, 'Approve button must stay disabled without distinct reviewer token');

  // Re-fit Canvas graph after drawer opened & wait for CSS transitions before capturing 1440x900 desktop screenshot
  const fitCanvasBtn = page.getByRole('button', { name: '适应画布', exact: true });
  if (await fitCanvasBtn.isVisible()) {
    await fitCanvasBtn.click();
  }
  await page.waitForTimeout(250);

  // Capture crisp 1440x900 desktop screenshot showing Canvas Graph + AI FDE Drawer (dropped CSV card + proposal card)
  const screenshotDir = process.env.WORKBENCH_SCREENSHOT_DIR;
  if (screenshotDir) {
    mkdirSync(screenshotDir, { recursive: true });
    await page.screenshot({ path: join(screenshotDir, 'workbench-aifde-drawer.png'), fullPage: false });
  }

  // Enter independent reviewer token -> approve button enables -> approve succeeds with X-Reviewer-Authorization
  await proposalCard.locator('.aifde-reviewer-input').fill('Bearer e2e-independent-reviewer-token');
  assert.equal(await approveBtn.isDisabled(), false, 'Approve button should enable once distinct reviewer token is entered');
  await proposalCard.locator('.aifde-comment-input').fill('独立审阅通过');
  await approveBtn.click();
  await proposalCard.locator('.aifde-badge.success', { hasText: '已批准' }).waitFor({ state: 'visible' });
  const approveReq = mock.recorded.find((r) => r.url === '/api/fde/proposals/prop-1001/approve');
  assert.equal(approveReq?.authorization, 'Bearer e2e-independent-reviewer-token');

  // Switch to Quick Actions tab and run local Foundry read-only impact analysis
  await page.locator('[data-aifde-tab="actions"]').click();
  await page.locator('.aifde-action-card', { hasText: '检查当前对象变更影响' }).click();
  await page.locator('.aifde-msg-assistant', { hasText: '已对对象类型' }).waitFor({ state: 'visible' });

  assert.deepEqual(pageErrors, [], `Unexpected page errors: ${pageErrors.join('; ')}`);
  assert.deepEqual(consoleErrors, [], `Unexpected console errors (${failedRequests.join(', ')}): ${consoleErrors.join('; ')}`);
});
