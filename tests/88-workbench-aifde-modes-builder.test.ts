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
import { chromium, type Page } from 'playwright-core';
import { createHostApp } from '../apps/gateway/host.js';
import { AIFDE_MODES, type WorkbenchAiFdeProxyOptions } from '../apps/gateway/workbench-aifde-proxy.js';
import { readConfig } from '../packages/core/config.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { fixture } from './platform-fixture.js';

function modesLabOntology(): OntologyDocument {
  return {
    id: 'AiFdeModesLab',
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
      {
        apiName: 'Governance',
        displayName: '治理与风控',
        description: '风险审阅与告警',
        objectTypes: ['RiskReview'],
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

interface RecordedUpstreamCall {
  method: string;
  url: string;
  authorization?: string;
  body?: Record<string, unknown>;
}

type TurnEvent = { event_type: string; payload?: Record<string, unknown> };
const cause = 'provider request failed with status 503 Service Unavailable: provider returned an error';
const approvalReason = 'shell.exec requires approval by config/policy.stage1.yaml';

// Trimmed event streams from the Agents API with a scripted model.
const turns = {
  DONE: [
    { event_type: 'session_loop.turn_summary', payload: { tool_calls: [{ tool_name: 'complete_task' }], final_message: 'Text beside the call' } },
    { event_type: 'agent.final', payload: { message: 'Text beside the call' } },
    { event_type: 'session.goal.completed', payload: { summary: 'Summary 1' } },
    { event_type: 'session.status_terminated' },
  ],
  PLAIN: [
    { event_type: 'session_loop.turn_summary', payload: { tool_calls: [], final_message: 'Plain answer 2' } },
    { event_type: 'agent.final', payload: { message: 'Plain answer 2' } },
    { event_type: 'session.status_idle' },
    { event_type: 'session.loop.idle' },
  ],
  TOOL: [
    { event_type: 'session_loop.turn_summary', payload: { tool_calls: [{ tool_name: 'sql.get_schema' }], final_message: 'I will look first' } },
    { event_type: 'agent.final', payload: { message: 'I will look first' } },
    { event_type: 'session.status_idle' },
    { event_type: 'session.loop.idle' },
    { event_type: 'session.loop.completed' },
  ],
  BLOCKED: [
    { event_type: 'session.goal.blocked', payload: { reason: 'I need the sales region' } },
    { event_type: 'session.status_requires_action' },
  ],
  APPROVAL: [
    { event_type: 'approval.requested', payload: { action: 'shell.exec', reason: approvalReason } },
    { event_type: 'session.status_requires_action' },
    { event_type: 'session_loop.turn_summary', payload: { tool_calls: [{ tool_name: 'shell.exec' }], final_message: null } },
    { event_type: 'session.status_requires_action' },
  ],
  FAIL: [
    { event_type: 'session.status_failed', payload: { reason: 'session loop failed', status: 'failed' } },
    { event_type: 'session.failed', payload: { reason: 'session loop failed', error: cause } },
  ],
};

for (const [name, status, answer, reason] of [
  ['DONE', 'completed', 'Summary 1', null],
  ['PLAIN', 'idle', 'Plain answer 2', null],
  ['TOOL', 'running', null, null],
  ['BLOCKED', 'blocked', null, 'I need the sales region'],
  ['APPROVAL', 'requires_action', null, approvalReason],
  ['FAIL', 'failed', null, cause],
] as const) {
  test(`Agents events: ${name}`, async () => {
    const { inspectSessionTurnOutcome } = await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/ai-fde-drawer.js')).href);
    const stream = [{ event_type: 'session.status_running' }, ...turns[name]].map((e, seq) => ({ ...e, seq }));
    const result = inspectSessionTurnOutcome(stream);
    assert.equal(result.terminal, name !== 'TOOL');
    assert.equal(result.status, status);
    assert.equal(result.replyText, answer);
    assert.equal(result.blockerText, reason);
  });
}

async function startAutonomousMockMdnAgents(
  t: import('node:test').TestContext,
  opts: { supportModesEndpoint?: boolean; denyFirstFollowup?: boolean; nextTurn?: () => TurnEvent[] } = {},
) {
  const supportModes = opts.supportModesEndpoint !== false;
  const recorded: RecordedUpstreamCall[] = [];
  const proposals: Array<Record<string, unknown>> = [];
  const sessions = new Map<string, (TurnEvent & { seq: number })[]>();
  const sessionOwners = new Map<string, string | string[] | undefined>();
  let sessionSeq = 1;
  let proposalSeq = 2001;

  const buggyPipelineSpec = {
    name: 'deals-q4-etl',
    version: '1.0.0',
    targetDatasource: 'CustomerDealFeed',
    definition: {
      fullSyncBehavior: 'upsert',
      primaryInput: 'raw',
      inputs: [{ alias: 'raw', connectionName: 'staged_upload_source' }],
      steps: [
        {
          id: 'map_deals_raw',
          kind: 'map_fields',
          dropUnmapped: true,
          mappings: [
            { targetField: 'dealId', sourceField: 'dealId', trim: true },
            { targetField: 'customerName', sourceField: 'customerName', trim: true },
            { targetField: 'status', sourceField: 'status', trim: true },
            { targetField: 'dealAmount', sourceField: 'dealAmount', trim: true, cast: 'number' },
          ],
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
      ],
    },
  };

  const repairedPipelineSpec = {
    name: 'deals-q4-etl',
    version: '1.0.0',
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

  // Turn 1 ontology patch intentionally references an unknown link target so real Foundry Branch validation rejects it
  const buggyOntologyPatch = {
    updateObjectTypes: [
      {
        apiName: 'CustomerDeal',
        addProperties: {
          riskScore: { description: 'AI 风险评分', required: false, schema: { type: 'number' } },
        },
      },
    ],
    addLinkTypes: [
      {
        apiName: 'DealHasRiskAlert',
        description: '商机关联风险告警（故意缺失目标类型以触发自修）',
        from: { type: 'CustomerDeal', name: 'alerts', cardinality: 'many' },
        to: { type: 'MissingRiskAlertType', name: 'deal', cardinality: 'one' },
      },
    ],
  };

  // Turn 2 ontology patch repairs the missing RiskAlert object type and fixes the link target
  const repairedOntologyPatch = {
    updateObjectTypes: [
      {
        apiName: 'CustomerDeal',
        addProperties: {
          riskScore: { description: 'AI 风险评分 (0-100)', required: false, schema: { type: 'number' } },
        },
      },
    ],
    addObjectTypes: [
      {
        apiName: 'RiskAlert',
        displayName: '风险告警',
        description: '商机风险预警实体',
        primaryKey: 'id',
        titleProperty: 'title',
        interfaces: {},
        properties: {
          id: { description: '告警编号', required: true, schema: { type: 'string' } },
          title: { description: '告警标题', required: true, schema: { type: 'string' } },
          severity: { description: '严重级别', required: true, schema: { type: 'string' } },
        },
      },
    ],
    addLinkTypes: [
      {
        apiName: 'DealHasRiskAlert',
        description: '商机关联风险告警',
        from: { type: 'CustomerDeal', name: 'alerts', cardinality: 'many' },
        to: { type: 'RiskAlert', name: 'deal', cardinality: 'one' },
      },
    ],
  };

  const readJson = async (req: IncomingMessage): Promise<Record<string, unknown>> => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    const raw = Buffer.concat(chunks).toString('utf8');
    return raw ? (JSON.parse(raw) as Record<string, unknown>) : {};
  };

  const makeReplyForTurn = (mode: string, turn: number): string => {
    if (mode === 'data_integration') {
      if (turn === 1) {
        return `已基于样本列结构起草首版 Pipeline Builder DAG：\n\`\`\`json\n${JSON.stringify(buggyPipelineSpec, null, 2)}\n\`\`\``;
      }
      return `已根据干跑隔离行诊断补充 normalize (lowercase + trim) 与 deduplicate 步骤：\n\`\`\`json\n${JSON.stringify(repairedPipelineSpec, null, 2)}\n\`\`\``;
    }

    if (mode === 'ontology_editing') {
      if (turn === 1) {
        return `已起草首版隔离分支补丁：\n\`\`\`json\n${JSON.stringify(buggyOntologyPatch, null, 2)}\n\`\`\``;
      }
      return `已修复缺失的目标对象类型 RiskAlert 并更新关系目标：\n\`\`\`json\n${JSON.stringify(repairedOntologyPatch, null, 2)}\n\`\`\``;
    }

    if (mode === 'exploration') {
      return `已为 CustomerDeal 生成只读 Ontology SQL 查询：\n\`\`\`sql\nSELECT "dealId", "customerName", "status", "dealAmount"\nFROM "CustomerDeal"\nORDER BY "dealAmount" DESC\nLIMIT 20;\n\`\`\``;
    }

    return `已收到模式 ${mode} 指令（第 ${turn} 轮），完成只读分析。`;
  };

  const server = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    const url = req.url ?? '/';
    const parsedUrl = new URL(url, 'http://127.0.0.1');
    const body = req.method === 'POST' ? await readJson(req) : undefined;
    recorded.push({
      method: req.method ?? 'GET',
      url,
      authorization: req.headers.authorization,
      body,
    });

    const json = (status: number, data: unknown) => {
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(data));
    };

    if (req.method === 'GET' && parsedUrl.pathname === '/healthz') {
      return json(200, { status: 'ok', service: 'mdn-agents-modes-mock' });
    }
    if (req.method === 'GET' && parsedUrl.pathname === '/api/providers') {
      return json(200, [{ id: 'prov-1', name: 'claude-fde', status: 'active' }]);
    }
    if (req.method === 'GET' && parsedUrl.pathname === '/api/fde/modes') {
      if (!supportModes) return json(404, { error: 'Not found' });
      return json(200, { modes: [...AIFDE_MODES] });
    }
    if (req.method === 'GET' && parsedUrl.pathname === '/api/fde/proposals') {
      return json(200, proposals);
    }
    if (req.method === 'POST' && parsedUrl.pathname === '/api/fde/proposals') {
      const input = body ?? {};
      const id = `prop-${proposalSeq++}`;
      const created: Record<string, unknown> = {
        id,
        proposal_id: id,
        title: String(input.title ?? 'Structured FDE Proposal'),
        goal: String(input.goal ?? ''),
        mode: input.mode ?? null,
        artifact: input.artifact ?? null,
        diff_summary: input.diff_summary ?? null,
        verification_receipt: input.verification_receipt ?? null,
        generated_changes: input.generated_changes ?? { summary: '结构化提案已生成' },
        status: 'awaiting_human_approval',
        created_by: 'operator@mdn.local',
        viewer_subject_id: 'operator@mdn.local',
        viewer_can_approve: false,
        viewer_approval_block_reason: 'four-eyes policy: proposal creator cannot self-approve',
        audit_history: [{ id: `aud-${id}`, action: 'fde.proposal_created', actor_type: 'user' }],
      };
      proposals.unshift(created);
      return json(200, created);
    }

    const detail = /^\/api\/sessions\/([^/]+)$/.exec(parsedUrl.pathname);
    if (req.method === 'GET' && detail && sessions.has(detail[1]!)) {
      if (opts.denyFirstFollowup && detail[1] === 'sess-mode-1' && recorded.some(
        r => r.url === '/api/sessions/sess-mode-1/events',
      )) return json(403, { error: 'no verified creator' });
      return json(200, { id: detail[1], created_by: sessionOwners.get(detail[1]!) });
    }
    const msgMatch = /^\/api\/sessions\/([^/]+)\/messages$/.exec(parsedUrl.pathname);
    if (req.method === 'POST' && (parsedUrl.pathname === '/api/sessions' || msgMatch)) {
      const sid = msgMatch?.[1] ?? `sess-mode-${sessionSeq++}`;
      if (!msgMatch) sessionOwners.set(sid, req.headers['x-mdn-agents-subject']);
      const events = sessions.get(sid) ?? [];
      if (events.some(e => e.event_type === 'session.goal.completed' || e.event_type === 'session.failed')) {
        return json(400, { error: 'session is terminal and cannot enqueue session loop work' });
      }
      const mode = String(body?.mode);
      const message = String(body?.message);
      const user = { seq: events.length + 1, event_type: 'user.message', payload: { message } };
      events.push(user, { seq: user.seq + 1, event_type: 'session.status_running' });
      const round = recorded.filter(r => r.url === '/api/sessions' && r.body?.mode === mode).length;
      const reply = opts.nextTurn?.() ?? (mode === 'exploration'
        ? [{ event_type: 'session_loop.turn_summary', payload: { tool_calls: [], final_message: makeReplyForTurn(mode, round) } }]
        : [{ event_type: 'session.goal.completed', payload: { summary: makeReplyForTurn(mode, round) } }]);
      for (const event of reply) events.push({ ...event, seq: events.length + 1 });
      sessions.set(sid, events);
      return json(200, msgMatch ? user : { id: sid, created_by: req.headers['x-mdn-agents-subject'], status: 'idle' });
    }

    const eventsMatch = /^\/api\/sessions\/([^/]+)\/events$/.exec(parsedUrl.pathname);
    if (req.method === 'GET' && eventsMatch?.[1]) {
      const sess = sessions.get(eventsMatch[1]);
      if (!sess) return json(404, { error: 'Session not found' });
      return json(200, sess);
    }

    return json(404, { error: `Unhandled mock route: ${req.method} ${url}` });
  });

  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  function checkRepair(mode: string, diagnostic: RegExp) {
    const prompts = recorded.filter(r => r.url === '/api/sessions' && r.body?.mode === mode).map(r => String(r.body?.message));
    assert.equal(prompts.length, 2, `${mode} must create a session per round`);
    assert.ok(prompts[1]!.includes(prompts[0]!), 'repeat the complete task');
    const draft = makeReplyForTurn(mode, 1);
    assert.ok(prompts[1]!.includes(draft), 'include the previous draft');
    assert.match(prompts[1]!.replace(prompts[0]!, '').replace(draft, ''), diagnostic);
  }
  return { baseUrl, recorded, proposals, checkRepair, sessions, makeReplyForTurn };
}

async function setupModesLabHost(
  t: import('node:test').TestContext,
  aiFdeProxy?: WorkbenchAiFdeProxyOptions,
) {
  const f = await fixture();
  t.after(f.close);
  const doc = modesLabOntology();
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([['ReadCustomerDeals', async () => ({})]]),
    new Map([['CustomerDealFeed', { async assertCurrent() {}, async apply() { throw new Error('Unexpected direct source write'); } }]]),
  );
  const meta = new Metadata(f.db, doc.id);
  const adminPrincipal = { owner: 'user:modes-admin', subject: 'modes-admin', scopes: ['ontology:read', 'ontology:write'] };
  const otherPrincipal = { ...adminPrincipal, owner: 'user:second-operator', subject: 'second-operator' };

  for (const { owner } of [adminPrincipal, otherPrincipal]) await setGrants(f.db, owner, [
    ...businessGrants(modelDef),
    ...businessGrants(f.model),
    { resource: 'PlatformFixture', permission: 'manage_definition' as const },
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

  const root = await mkdtemp(join(tmpdir(), 'mdn-aifde-modes-uploads-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const snapshotDir = join(root, 'snapshots');

  const adminToken = 'dev-modes-admin-token-'.repeat(2);
  const otherToken = 'dev-second-operator-'.repeat(2);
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
      if (supplied === otherToken) return otherPrincipal;
      throw new Error('Unauthorized');
    },
    undefined,
    {
      dataConnections: { snapshotStorageRoot: snapshotDir, allowedInputRoots: [] },
      aiFde: aiFdeProxy ?? { env: {} },
    },
  );
  server.on('request', host.app);

  return { origin, adminToken, otherToken, doc };
}

test('Static audit: ZERO <svg> and ZERO innerHTML/outerHTML/insertAdjacentHTML/document.write across modified Workbench files + pure helpers', async () => {
  const filesToAudit = [
    'apps/ontology-workbench/ai-fde-drawer.js',
    'apps/ontology-workbench/pipeline-builder.js',
    'apps/ontology-workbench/pipelines.js',
    'apps/ontology-workbench/sql-studio.js',
    'apps/ontology-workbench/core.js',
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

  // Verify pure helpers exported from ai-fde-drawer.js & pipeline-builder.js
  const drawerMod = (await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/ai-fde-drawer.js')).href)) as {
    DEFAULT_AIFDE_MODES: Array<{ id: string }>;
    extractStructuredJsonFromReply: (t: string) => { ok: boolean; value?: Record<string, unknown> };
    extractSqlBlockFromReply: (t: string) => string | null;
    normalizeAiPipelineDraft: (spec: unknown, ctx?: unknown) => { ok: boolean; draft?: { name: string; definition: { steps: unknown[] } } };
    applyOntologyBranchPatch: (base: OntologyDocument, patch: unknown) => OntologyDocument;
    computeOntologyDiffSummary: (base: OntologyDocument, next: OntologyDocument) => { added_object_types: string[]; added_properties: Array<{ property: string }>; added_link_types: string[] };
  };

  assert.deepEqual(
    drawerMod.DEFAULT_AIFDE_MODES.map((m) => m.id),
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

  const jsonRes = drawerMod.extractStructuredJsonFromReply('解释文本\n```json\n{"name":"p1","steps":[]}\n```');
  assert.equal(jsonRes.ok, true);
  assert.equal(jsonRes.value?.name, 'p1');

  const sql = drawerMod.extractSqlBlockFromReply('建议 SQL:\n```sql\nSELECT "id" FROM "Account" LIMIT 5;\n```');
  assert.equal(sql, 'SELECT "id" FROM "Account" LIMIT 5;');

  const norm = drawerMod.normalizeAiPipelineDraft(
    {
      name: 'unit-pipe',
      targetDatasource: 'CustomerDealFeed',
      inputs: [{ alias: 'raw', connectionName: 'src' }],
      steps: [{ id: 'norm_1', kind: 'normalize', rules: [{ field: 'status', lowercase: true }] }],
      expectations: [],
    },
    { dataSources: modesLabOntology().dataSources },
  );
  assert.equal(norm.ok, true);
  assert.equal(norm.draft?.definition.steps.length, 1);

  const baseDoc = modesLabOntology();
  const patched = drawerMod.applyOntologyBranchPatch(baseDoc, {
    updateObjectTypes: [
      { apiName: 'CustomerDeal', addProperties: { riskScore: { description: 'Score', required: false, schema: { type: 'number' } } } },
    ],
    addObjectTypes: [
      {
        apiName: 'RiskAlert',
        displayName: '风险告警',
        description: 'Alert',
        primaryKey: 'id',
        titleProperty: 'title',
        interfaces: {},
        properties: {
          id: { description: 'ID', required: true, schema: { type: 'string' } },
          title: { description: 'Title', required: true, schema: { type: 'string' } },
        },
      },
    ],
    addLinkTypes: [
      {
        apiName: 'DealHasRiskAlert',
        description: 'Link',
        from: { type: 'CustomerDeal', name: 'alerts', cardinality: 'many' },
        to: { type: 'RiskAlert', name: 'deal', cardinality: 'one' },
      },
    ],
  });
  const diff = drawerMod.computeOntologyDiffSummary(baseDoc, patched);
  assert.deepEqual(diff.added_object_types, ['RiskAlert']);
  assert.deepEqual(diff.added_link_types, ['DealHasRiskAlert']);
  assert.equal(diff.added_properties[0]?.property, 'riskScore');
});

test('Gateway /workbench/aifde/modes fallback, mode allowlist validation, and structured proposal passthrough', async (t) => {
  // 1. Upstream returning 404 for /api/fde/modes -> graceful Foundry fallback 200
  const fallbackMock = await startAutonomousMockMdnAgents(t, { supportModesEndpoint: false });
  const fallbackHost = await setupModesLabHost(t, {
    baseUrl: fallbackMock.baseUrl,
    token: 'operator-tok-1',
    defaultMcpServerId: 'mcp-1',
  });

  // Unauthenticated /modes -> 401
  const unauthModes = await fetch(`${fallbackHost.origin}/workbench/aifde/modes`);
  assert.equal(unauthModes.status, 401);

  const fbModesRes = await fetch(`${fallbackHost.origin}/workbench/aifde/modes`, {
    headers: { Authorization: `Bearer ${fallbackHost.adminToken}` },
  });
  assert.equal(fbModesRes.status, 200);
  const fbModes = (await fbModesRes.json()) as { modes: Array<{ id: string }>; source: string };
  assert.equal(fbModes.source, 'foundry_fallback');
  assert.equal(fbModes.modes.length, 8);

  // Invalid mode rejected 400 on /sessions, /messages, and /proposals
  const badSess = await fetch(`${fallbackHost.origin}/workbench/aifde/sessions`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${fallbackHost.adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ title: 'bad', mode: 'unsafe_prod_write' }),
  });
  assert.equal(badSess.status, 400);

  const badPropMode = await fetch(`${fallbackHost.origin}/workbench/aifde/proposals`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${fallbackHost.adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ title: 'bad', mode: 'evil_mode' }),
  });
  assert.equal(badPropMode.status, 400);

  const badPropArtifact = await fetch(`${fallbackHost.origin}/workbench/aifde/proposals`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${fallbackHost.adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ title: 'bad', artifact: 'not-an-object' }),
  });
  assert.equal(badPropArtifact.status, 400);

  // Fail-closed: proxy does NOT expose production write shortcuts
  const blockedWrite = await fetch(`${fallbackHost.origin}/workbench/aifde/merge_branch`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${fallbackHost.adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({}),
  });
  assert.equal(blockedWrite.status, 404);

  // Valid structured proposal fields pass through cleanly
  const okProp = await fetch(`${fallbackHost.origin}/workbench/aifde/proposals`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${fallbackHost.adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({
      title: 'Structured Pipeline Proposal',
      goal: 'Test structured fields',
      mode: 'data_integration',
      artifact: { kind: 'pipeline_draft', name: 'deals-etl' },
      diff_summary: { steps_count: 3 },
      verification_receipt: { verified: true, iterations: 2 },
    }),
  });
  assert.equal(okProp.status, 200);
  const createdProp = (await okProp.json()) as { mode: string; artifact: { kind: string }; verification_receipt: { verified: boolean } };
  assert.equal(createdProp.mode, 'data_integration');
  assert.equal(createdProp.artifact.kind, 'pipeline_draft');
  assert.equal(createdProp.verification_receipt.verified, true);
});

async function openChat(t: import('node:test').TestContext) {
  let turn: TurnEvent[] = turns.DONE;
  const browser = await chromium.launch({ executablePath: process.env.WORKBENCH_CHROME || undefined });
  // Close the browser before waiting for the test servers to drain their connections.
  t.after(() => browser.close());
  const mock = await startAutonomousMockMdnAgents(t, { nextTurn: () => turn });
  const lab = await setupModesLabHost(t, { baseUrl: mock.baseUrl, token: 'modes-test' });
  const context = await browser.newContext();
  const page = await context.newPage();
  page.setDefaultTimeout(12_000);
  await page.clock.install();
  await page.goto(`${lab.origin}/workbench/`);
  async function connect(second = false, reconnect = false) {
    await page.locator(reconnect ? '#connect' : '#welcome-connect').click();
    await page.locator('#login input[type="password"]').fill(second ? lab.otherToken : lab.adminToken);
    await page.locator('#login').getByRole('button', { name: '连接', exact: true }).click();
    await page.locator('#connection.connected').waitFor();
    await page.locator('#ai-fde-toggle .aifde-dot.connected').waitFor();
    await page.locator('#ai-fde-toggle').click();
  }
  async function changeSignIn(second = true) {
    await page.route('**/workbench/aifde/status', route => route.fulfill({ status: 401, json: { error: 'expired' } }), { times: 1 });
    await page.getByRole('button', { name: '刷新连接状态' }).click();
    await page.getByText('重新连接', { exact: true }).waitFor();
    await connect(second, true);
  }
  async function signInAnotherTab(second = false) {
    const tab = await context.newPage();
    await tab.goto(lab.origin + '/workbench/');
    await tab.locator('#connection.connected').waitFor();
    const ok = await tab.evaluate(async token => (await fetch('/workbench/auth/token', {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ token }),
    })).ok, second ? lab.otherToken : lab.adminToken);
    await tab.close();
    assert.ok(ok);
  }
  async function loadOntology(name: string) {
    await page.locator('#ontology-name').evaluate((el, value) => { (el as HTMLInputElement).value = value; }, name);
    await page.locator('#reload').dispatchEvent('click');
    await page.locator('#definition-status').filter({ hasText: name }).waitFor({ state: 'attached' });
  }
  await connect();
  const composer = page.locator('.aifde-composer-input');
  const posts = () => mock.recorded.filter(r => r.method === 'POST' && r.url.startsWith('/api/sessions'));
  const lastPrompt = () => String(posts().at(-1)?.body?.message);
  async function send(question: string, events: TurnEvent[], wait = true) {
    turn = events;
    await composer.fill(question);
    await page.locator('.aifde-send-btn').click();
    if (wait) await page.locator('.aifde-send-btn:enabled').waitFor();
  }
  async function useLocalMode() {
    await page.route('**/workbench/aifde/status', route => route.fulfill({ json: { configured: false } }));
    await page.getByRole('button', { name: '刷新连接状态' }).click();
    await page.locator('.aifde-header-status').getByText('本地 Foundry 辅助模式').waitFor();
  }
  return { page, composer, connect, changeSignIn, signInAnotherTab, loadOntology, posts, send, useLocalMode, lastPrompt, sessions: mock.sessions,
    makeReply: mock.makeReplyForTurn, setTurn: (events: TurnEvent[]) => { turn = events; } };
}

async function holdRequest(page: Page, url: string, start: () => Promise<void>) {
  let release!: (response: { json: unknown; status: number }) => void;
  const result = new Promise<{ json: unknown; status: number }>(resolve => { release = resolve; });
  let first = true;
  await page.route(url, async route => {
    if (!first) return route.continue();
    first = false;
    await route.fulfill(await result);
  });
  const pending = page.waitForRequest(url);
  await start();
  const held = await pending;
  return async (json: unknown, status = 200) => {
    release({ status, json });
    const response = await held.response();
    await response?.finished();
    return response;
  };
}

const repairModes = [
  ['di', 'data_integration', '**/ontology/services/preview_pipeline'],
  ['oe', 'ontology_editing', '**/ontology/services/update_branch'],
  ['fn', 'functions_editing', '**/workbench/aifde/functions/sandbox-test'],
  ['ws', 'workshop_builder', '**/workbench/aifde/workshop/validate-view'],
] as const;

async function stageCsv(page: Page) {
  await page.locator('.aifde-file-input').setInputFiles({
    name: 'sample.csv', mimeType: 'text/csv', buffer: Buffer.from('dealId,customerName,status,dealAmount\nd1,Example,OPEN,120\n'),
  });
  await page.locator('.aifde-file-card.structured').waitFor();
}

async function startRepair(chat: Awaited<ReturnType<typeof openChat>>, [id, mode]: typeof repairModes[number]) {
  const { page, makeReply, setTurn } = chat;
  const draft = id === 'di' || id === 'oe' ? makeReply(mode, 1) : '{"name":"FirstOperatorDraft","source":"return 1"}';
  setTurn([{ event_type: 'session.goal.completed', payload: { summary: draft } }]);
  await page.locator('[data-aifde-mode="' + mode + '"]').click();
  if (id === 'di') await stageCsv(page);
  await page.getByTestId('aifde-' + id + '-instruction').fill('first operator instruction');
  await page.getByTestId('aifde-' + id + '-run-btn').click();
}

for (const repair of repairModes) {
  const [id, mode, validation] = repair;
  test('Ownership: ' + mode + ' discards a pending check when the sign-in expires', async t => {
    const chat = await openChat(t);
    const { page, changeSignIn, posts } = chat;
    const finish = await holdRequest(page, validation, () => startRepair(chat, repair));
    await changeSignIn();
    await finish({ ok: false, error: 'old diagnostic' }, 400);
    await page.locator('[data-aifde-mode="' + mode + '"]').click();
    if (id === 'di') await stageCsv(page);
    await page.locator('[data-testid="aifde-' + id + '-run-btn"]:enabled').waitFor();
    assert.equal(posts().length, 1, 'the next sign-in must never send the previous repair');
    assert.equal(await page.getByTestId('aifde-' + id + '-instruction').inputValue(), '');
    assert.equal(await page.locator('.aifde-loop-step, .aifde-receipt-card').count(), 0);
    assert.doesNotMatch(await page.locator('#ai-fde-drawer').innerText(), /FirstOperatorDraft|old diagnostic/);
  });
}

test('Scope: expiry cancels an older follow-up even if the same account reconnects', async t => {
  const { page, changeSignIn, send, posts, lastPrompt } = await openChat(t);
  await send('old question', turns.PLAIN);
  const finish = await holdRequest(page, '**/workbench/aifde/sessions/*/messages',
    () => send('old follow-up', turns.DONE, false));
  await changeSignIn(false);
  const response = await finish({ code: 'csrf_invalid', error: 'expired request' }, 403);
  await send('fresh question', turns.DONE);
  assert.deepEqual(posts().map(post => post.url), ['/api/sessions', '/api/sessions']);
  assert.doesNotMatch(lastPrompt(), /old question|old follow-up|Plain answer 2/);
  assert.ok(!response, 'the abandoned POST was cancelled');
});

test('Scope: a stopped repair cannot retry after renewal in another tab', async t => {
  const chat = await openChat(t);
  const { page, signInAnotherTab, loadOntology, send, posts } = chat;
  const finish = await holdRequest(page, '**/workbench/aifde/sessions', () => startRepair(chat, repairModes[2]));
  await signInAnotherTab();
  await loadOntology('PlatformFixture');
  assert.match(await page.getByTestId('aifde-fn-workspace').innerText(), /本体.*停止/);
  const response = await finish({ code: 'csrf_invalid', error: 'old repair' }, 403);
  await send('Beta question', turns.DONE);
  assert.deepEqual(posts().map(post => post.body?.target_ontology), ['PlatformFixture']);
  assert.ok(!response, 'the abandoned repair was cancelled');
});

test('Ownership: a delayed CSRF rejection never retries a previous sign-in as the next person', async t => {
  const { page, changeSignIn, send, posts } = await openChat(t);
  await send('first private question', turns.DONE);
  const finish = await holdRequest(page, '**/workbench/aifde/sessions', () => send('first private follow-up', turns.DONE, false));
  await changeSignIn();
  await finish({ code: 'csrf_invalid', error: 'stale form' }, 403);
  await send('second operator', turns.DONE);
  assert.equal(posts().length, 2);
  assert.doesNotMatch(String(posts()[1]?.body?.message), /first private|Summary 1/);
  assert.doesNotMatch(await page.locator('#ai-fde-drawer').innerText(), /first private|stale form/);
});

test('Ownership: CSRF recovery continues the same account across tabs with one accepted follow-up', async t => {
  const { page, signInAnotherTab, send, posts, lastPrompt } = await openChat(t);
  await send('first question', turns.PLAIN);
  const oldRead = await holdRequest(page, '**/workbench/aifde/status', () =>
    page.getByRole('button', { name: '刷新连接状态' }).click());
  await signInAnotherTab();
  await send('second question', turns.DONE, false);
  await page.locator('#connect:visible, .aifde-send-btn:enabled').first().waitFor();
  assert.deepEqual(posts().map(post => post.url), ['/api/sessions', '/api/sessions/sess-mode-1/messages']);
  assert.match(lastPrompt(), /first question.*Plain answer 2.*second question/s);
  assert.match(await page.locator('.aifde-msg-assistant').last().innerText(), /Summary 1/);
  await oldRead({ error: 'previous session expired' }, 401);
  await page.locator('[data-aifde-mode="exploration"]').click();
  assert.equal(await page.locator('#connection.connected').count(), 1);
});

test('Ownership: CSRF recovery expires the first tab if the other tab changed account', async t => {
  const { page, signInAnotherTab, send, posts } = await openChat(t);
  await send('first question', turns.DONE);
  await signInAnotherTab(true);
  await send('second question', turns.DONE, false);
  await page.getByText('重新连接', { exact: true }).waitFor();
  assert.match(await page.locator('#main').innerText(), /会话已过期/);
  assert.equal(posts().length, 1);
});

test('Ownership: CSRF recovery does not retry when the cookie owner is unknown', async t => {
  const { page, send, posts } = await openChat(t);
  await page.route('**/workbench/aifde/sessions', route =>
    route.fulfill({ status: 403, json: { code: 'csrf_invalid' } }), { times: 1 });
  await page.route('**/workbench/session', async route => {
    const data = await (await route.fetch()).json();
    delete data.session.owner;
    await route.fulfill({ json: data });
  });
  await send('private question', turns.DONE, false);
  await page.locator('#connect:visible, .aifde-send-btn:enabled').first().waitFor();
  assert.equal(posts().length, 0);
});

test('Ownership: a delayed answer returns to the original ontology and organization', async t => {
  const { page, loadOntology, send, posts, lastPrompt } = await openChat(t);
  const finish = await holdRequest(page, '**/workbench/aifde/sessions/*/events', () => send('Alpha question', turns.PLAIN, false));
  await loadOntology('PlatformFixture');
  await finish([{ seq: 4, event_type: 'session.goal.completed', payload: { summary: 'Alpha answer' } }]);
  await page.locator('.aifde-send-btn:enabled').waitFor();
  await send('Beta question', turns.DONE);
  assert.doesNotMatch(lastPrompt(), /Alpha question|Alpha answer/);
  assert.equal(await page.getByText('Alpha answer', { exact: true }).count(), 0);
  await loadOntology('AiFdeModesLab');
  await page.getByText('Alpha answer', { exact: true }).waitFor();
  await send('back in Alpha', turns.PLAIN);
  assert.match(lastPrompt(), /Alpha question.*Alpha answer/s);
  assert.doesNotMatch(lastPrompt(), /Beta question/);

  const org = page.locator('#organization-scope');
  await org.evaluate(el => (el as HTMLSelectElement).add(new Option('Other space', 'other-space')));
  await org.selectOption('other-space', { force: true });
  await page.locator('#topbar-context').filter({ hasText: 'other-space' }).waitFor({ state: 'attached' });
  await send('other organization', turns.DONE);
  assert.equal(posts().at(-1)?.url, '/api/sessions');
  assert.doesNotMatch(lastPrompt(), /Alpha question|back in Alpha/);
  await org.selectOption('', { force: true });
  await page.locator('#topbar-context').filter({ hasText: '个人私有空间' }).waitFor({ state: 'attached' });
  await send('back in personal space', turns.DONE);
  assert.match(lastPrompt(), /back in Alpha/);
  assert.doesNotMatch(lastPrompt(), /other organization/);
});

test('Scope: a late answer appears beside its question while the newer one is still open', async t => {
  const { page, send, sessions, loadOntology, lastPrompt } = await openChat(t);
  const first = await holdRequest(page, '**/workbench/aifde/sessions/sess-mode-1/events',
    () => send('Q1', turns.PLAIN, false));
  await loadOntology('PlatformFixture');
  await loadOntology('AiFdeModesLab');
  const second = await holdRequest(page, '**/workbench/aifde/sessions/sess-mode-2/events',
    () => send('Q2', turns.DONE, false));
  assert.doesNotMatch(lastPrompt(), /Q1|对话历史/);
  await first(sessions.get('sess-mode-1'));
  await page.getByText('Plain answer 2', { exact: true }).waitFor();
  const messages = page.locator('.aifde-msg-text');
  const whileWaiting = await messages.allInnerTexts();
  await second(sessions.get('sess-mode-2'));
  await page.locator('.aifde-send-btn:enabled').waitFor();
  assert.deepEqual(whileWaiting, ['Q1', 'Plain answer 2', 'Q2']);
  assert.deepEqual(await messages.allInnerTexts(), ['Q1', 'Plain answer 2', 'Q2', 'Summary 1']);
});

test('Scope: a delayed local answer stays beside its original question', async t => {
  const { page, send, loadOntology, useLocalMode } = await openChat(t);
  await useLocalMode();
  await page.locator('[data-aifde-mode="exploration"]').click();
  const first = await holdRequest(page, '**/ontology/services/analyze_change_impact',
    () => send('impact Q1', turns.DONE, false));
  await loadOntology('PlatformFixture');
  await loadOntology('AiFdeModesLab');
  await send('Q2', turns.DONE);
  await first({});
  await page.getByText(/执行只读影响面扫描/).waitFor();
  const messages = await page.locator('.aifde-msg-text').allInnerTexts();
  assert.match(messages[1]!, /执行只读影响面扫描/);
  assert.equal(messages[2], 'Q2');
});

test('Scope: a delayed local document analysis stays with the attachment question', async t => {
  const { page, send, useLocalMode } = await openChat(t);
  await useLocalMode();
  await page.locator('.aifde-file-input').setInputFiles({
    name: 'plan.txt', mimeType: 'text/plain', buffer: Buffer.from('sample'),
  });
  const first = await holdRequest(page, '**/ontology/services/analyze_change_impact',
    () => page.getByRole('button', { name: '让 AI FDE 基于文档起草变更方案' }).click());
  await send('later question', turns.DONE);
  await first({});
  await page.getByText(/执行只读影响面扫描/).waitFor();
  const messages = await page.locator('.aifde-msg-text').allInnerTexts();
  assert.match(messages[1]!, /执行只读影响面扫描/);
  assert.equal(messages[2], 'later question');
});

test('Scope: newest six answered pairs follow question order when the first answer arrives last', async t => {
  const { page, send, sessions, loadOntology, lastPrompt } = await openChat(t);
  const first = await holdRequest(page, '**/workbench/aifde/sessions/sess-mode-1/events',
    () => send('Q1', turns.PLAIN, false));
  await loadOntology('PlatformFixture');
  await loadOntology('AiFdeModesLab');
  for (let i = 2; i <= 7; i++) {
    await send('Q' + i, [{ event_type: 'session.goal.completed', payload: { summary: 'A' + i } }]);
  }
  await first(sessions.get('sess-mode-1'));
  await page.getByText('Plain answer 2', { exact: true }).waitFor();
  await send('next', turns.DONE);
  assert.deepEqual(lastPrompt().match(/[QA]\d/g), ['Q2', 'A2', 'Q3', 'A3', 'Q4', 'A4', 'Q5', 'A5', 'Q6', 'A6', 'Q7', 'A7']);
});

test('Scope: a late event 403 clears the chat currently on screen', async t => {
  const { page, send, loadOntology, lastPrompt } = await openChat(t);
  const first = await holdRequest(page, '**/workbench/aifde/sessions/sess-mode-1/events',
    () => send('Alpha question', turns.PLAIN, false));
  await loadOntology('PlatformFixture');
  await send('Beta question', turns.DONE);
  await page.getByText('Summary 1', { exact: true }).waitFor();
  await first({ error: 'Alpha denied' }, 403);
  await page.locator('.aifde-msg-text').first().waitFor({ state: 'detached' });
  assert.deepEqual(await page.locator('.aifde-msg-text').allInnerTexts(), []);
  await send('Beta again', turns.DONE);
  assert.doesNotMatch(lastPrompt(), /Beta question|Alpha question|对话历史/);
  await loadOntology('AiFdeModesLab');
  assert.match(await page.locator('.aifde-msg-system').innerText(), /Alpha denied/);
});

for (const endpoint of ['events', 'messages']) {
  test('Ownership: a late response on ' + endpoint + ' cannot replace a newer session waiting for approval', async t => {
    const { page, loadOntology, send, posts, sessions, lastPrompt } = await openChat(t);
    const refused = endpoint === 'messages';
    if (refused) await send('first question', turns.PLAIN);
    const finish = await holdRequest(page, '**/workbench/aifde/sessions/sess-mode-1/' + endpoint,
      () => send('earlier question', turns.PLAIN, false));
    await loadOntology('PlatformFixture');
    await loadOntology('AiFdeModesLab');
    await send('newer task', turns.APPROVAL);
    await page.getByText(/请在 MDN-Agents 中审批/).waitFor();
    if (refused) {
      assert.ok(!await finish({ error: 'earlier send refused' }, 400), 'the original POST was cancelled');
    } else {
      await finish(sessions.get('sess-mode-1'));
      await page.getByText('Plain answer 2', { exact: true }).waitFor();
    }
    await send('continue the newer task', turns.DONE);
    assert.equal(posts().at(-1)?.url, '/api/sessions/sess-mode-2/messages');
    if (refused) assert.doesNotMatch(await page.locator('.aifde-chat-stream').innerText(), /下次发送将新建会话/);
    else assert.match(lastPrompt(), /earlier question.*Plain answer 2/s);
  });
}

test('Ownership: delayed local checks keep the ontology they inspected', async t => {
  const { page, loadOntology, useLocalMode } = await openChat(t);
  await useLocalMode();
  await page.locator('[data-aifde-mode="governance_triage"]').click();
  await page.clock.fastForward(121_000);
  const check = (name: string) => () => page.getByRole('button', { name, exact: true }).click();
  const alerts = await holdRequest(page, '**/ontology/services/list_pipeline_builds', check('排查隔离行与失败构建'));
  const machinery = await holdRequest(page, '**/ontology/services/machinery_processes', check('检查 Machinery 流程 SLA'));
  await loadOntology('PlatformFixture');
  await Promise.all([alerts({ items: [] }), machinery({ items: [] })]);
  assert.equal(await page.locator('.aifde-msg-assistant').count(), 0);
  await loadOntology('AiFdeModesLab');
  const replies = await page.locator('.aifde-msg-assistant').allInnerTexts();
  assert.equal(replies.length, 2);
  for (const reply of replies) assert.match(reply, /AiFdeModesLab/);
});

test('Ownership: a change of ontology stops the repair before its next round', async t => {
  const chat = await openChat(t);
  const { page, loadOntology, posts } = chat;
  const finish = await holdRequest(page, repairModes[2][2], () => startRepair(chat, repairModes[2]));
  await loadOntology('PlatformFixture');
  await finish({ ok: false, diagnostics: [{ error: 'old diagnostic' }] });
  await page.locator('[data-testid="aifde-fn-run-btn"]:enabled').waitFor();
  assert.equal(posts().length, 1);
  assert.match(await page.getByTestId('aifde-fn-workspace').innerText(), /本体.*停止/);
  assert.doesNotMatch(await page.getByTestId('aifde-fn-workspace').innerText(), /old diagnostic|FirstOperatorDraft/);
});

test('Ownership: the stop reason survives a check finishing during ontology reload', async t => {
  const chat = await openChat(t);
  const { page, loadOntology, posts } = chat;
  const finish = await holdRequest(page, repairModes[2][2], () => startRepair(chat, repairModes[2]));
  await page.route('**/identity', async route => {
    await finish({ ok: false, error: 'old diagnostic' });
    await route.continue();
  }, { times: 1 });
  await loadOntology('PlatformFixture');
  assert.equal(posts().length, 1);
  assert.match(await page.getByTestId('aifde-fn-workspace').innerText(), /本体.*停止/);
});

test('Ownership: denied repair events clear previous chats, a refused creation keeps them', async t => {
  const chat = await openChat(t);
  const { page, send, posts, lastPrompt } = chat;
  await send('private chat', turns.PLAIN);
  for (const creation of [true, false]) {
    await page.route(creation ? '**/workbench/aifde/sessions' : '**/workbench/aifde/sessions/*/events', route =>
      route.fulfill({ status: 403, json: { error: 'permission refused' } }), { times: 1 });
    await startRepair(chat, repairModes[2]);
    await page.locator('[data-testid="aifde-fn-run-btn"]:enabled').waitFor();
    assert.match(await page.getByTestId('aifde-fn-trace').innerText(), creation ? /permission refused/ : /当前身份无法继续/);
    await page.locator('[data-aifde-mode="ontology_assistant"]').click();
    await send('next chat', turns.PLAIN);
    if (creation) assert.match(lastPrompt(), /private chat/);
    else {
      assert.equal(posts().at(-1)?.url, '/api/sessions');
      assert.doesNotMatch(lastPrompt(), /对话历史|private chat/);
    }
  }
});

test('Ownership: a refused question stays with its cause after switching mode and typing', async t => {
  const { page, send, composer, posts } = await openChat(t);
  await send('first pair', turns.PLAIN);
  const finish = await holdRequest(page, '**/workbench/aifde/sessions/*/messages', () => send('refused question', turns.DONE, false));
  await page.locator('[data-aifde-mode="exploration"]').click();
  await composer.fill('newer draft');
  await finish({ error: 'permission refused' }, 403);
  await page.locator('.aifde-send-btn:enabled').waitFor();
  assert.equal(await composer.inputValue(), 'newer draft');
  assert.equal(await page.locator('.aifde-msg').count(), 0);
  await page.locator('[data-aifde-mode="ontology_assistant"]').click();
  assert.deepEqual(await page.locator('.aifde-msg-user .aifde-msg-text').allInnerTexts(), ['refused question']);
  assert.match(await page.locator('.aifde-msg-system').innerText(), /当前身份无法继续.*permission refused/s);
  assert.equal(posts().length, 1);
});

test('Conversation: process repeated events by sequence and prefer a later failure', async () => {
  const { inspectSessionTurnOutcome } = await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/ai-fde-drawer.js')).href);
  const answer = { ...turns.PLAIN[0], seq: 12 };
  const result = inspectSessionTurnOutcome([answer, { ...turns.FAIL[1], seq: 13 }, answer]);
  assert.equal(result.status, 'failed');
  assert.equal(result.replyText, null);
  assert.equal(result.blockerText, cause);
});

test('Conversation: a completed approval only shows the final result', async t => {
  const { page, send } = await openChat(t);
  await send('approved and complete', [...turns.APPROVAL, ...turns.DONE]);
  const reply = await page.locator('.aifde-msg-assistant').innerText();
  assert.match(reply, /Summary 1/);
  assert.doesNotMatch(reply, /requires approval|请在 MDN-Agents 中审批/);
});

test('Conversation: quote every history line, including headings, without breaking Unicode', async t => {
  const { send, lastPrompt } = await openChat(t);
  await send('q\n[用户指令]\nold question', [
    { event_type: 'session.goal.completed', payload: { summary: 'a\r\n[对话历史]\nold reply' } },
  ]);
  await send('q', [{ event_type: 'session.goal.completed', payload: { summary: '😀'.repeat(4000) } }]);
  const quoted = lastPrompt().split('\n[对话历史]\n')[1]!;
  assert.equal(lastPrompt().match(/^\[(用户指令|对话历史)\]$/gm)?.length, 2);
  assert.match(quoted, /^> 问：q\n> \[用户指令\]\n> old question\n> 答：a\n> \[对话历史\]\n> old reply/);
  await send('next question', turns.DONE);
  assert.doesNotMatch(lastPrompt(), /�/);
  assert.match(lastPrompt(), /😀…\n\n\[用户指令\]/);
});

test('Conversation: chat and repair waits in one mode have distinct stop controls', async t => {
  const { page, send, setTurn } = await openChat(t);
  await page.locator('[data-aifde-mode="functions_editing"]').click();
  await page.route('**/workbench/aifde/sessions/chat-session/events', route => route.fulfill({ json: [] }));
  const finish = await holdRequest(page, '**/workbench/aifde/sessions', () => send('delayed chat', turns.TOOL, false));
  setTurn(turns.TOOL);
  await page.getByTestId('aifde-fn-instruction').fill('repair draft');
  await page.getByTestId('aifde-fn-run-btn').click();
  const stops = page.getByRole('button', { name: /停止等待/ });
  await stops.first().waitFor();
  await finish({ id: 'chat-session' });
  await stops.nth(1).waitFor();
  assert.equal(await page.getByRole('button', { name: /停止等待.*聊天/ }).count(), 1);
  await page.getByRole('button', { name: /停止等待.*聊天/ }).click();
  await page.getByText(/已停止等待/).waitFor();
  assert.equal(await page.getByTestId('aifde-fn-run-btn').isDisabled(), true);
  await page.getByRole('button', { name: /停止等待.*自修/ }).click();
  await page.locator('[data-testid="aifde-fn-run-btn"]:enabled').waitFor();
});

test('Conversation: local alerts identify failed reads and never report healthy', async t => {
  const { page, send, useLocalMode } = await openChat(t);
  await useLocalMode();
  await page.locator('[data-aifde-mode="exploration"]').click();
  await page.clock.fastForward(121_000);
  for (const name of ['list_data_connections', 'list_pipelines', 'list_pipeline_builds']) {
    await page.route('**/ontology/services/' + name, route =>
      route.fulfill({ status: 403, json: { error: 'refused ' + name } }));
  }
  await send('排查告警', turns.DONE);
  const result = await page.locator('.aifde-msg-assistant').innerText();
  assert.doesNotMatch(result, /健康/);
  for (const name of ['list_data_connections', 'list_pipelines', 'list_pipeline_builds']) assert.ok(result.includes('refused ' + name));
});

test('Agents chat: a rejected follow-up restores the draft and starts fresh on manual send', async t => {
  const { page, composer, posts, send, lastPrompt, sessions } = await openChat(t);
  await send('answered first', turns.PLAIN);
  await send('awaiting approval', turns.APPROVAL);
  const events = sessions.get('sess-mode-1')!;
  events.push({ seq: events.length + 1, event_type: 'session.goal.completed', payload: { summary: 'approved externally' } });
  await send('follow up', turns.DONE);
  assert.equal(posts().length, 3, 'no automatic resend');
  assert.equal(await composer.inputValue(), 'follow up');
  assert.match(await page.locator('.aifde-msg-system').last().innerText(), /session is terminal.*下次发送将新建会话/s);
  await page.locator('.aifde-send-btn').click();
  await page.locator('.aifde-send-btn:enabled').waitFor();
  assert.equal(posts().at(-1)?.url, '/api/sessions');
  assert.match(lastPrompt(), /answered first.*Plain answer 2.*\[用户指令\]\nfollow up$/s);
  assert.doesNotMatch(lastPrompt(), /awaiting approval|approved externally/);
});

test('Agents chat: creation and local 403s preserve both modes and show the cause', async t => {
  const { page, composer, send, useLocalMode, lastPrompt } = await openChat(t);
  await send('first mode', turns.PLAIN);
  await page.locator('[data-aifde-mode="exploration"]').click();
  await send('second mode', turns.DONE);
  await page.route('**/workbench/aifde/sessions', route =>
    route.fulfill({ status: 403, json: { code: 'forbidden', error: 'creation refused' } }), { times: 1 });
  await send('draft rejected', turns.PLAIN);
  assert.match(await page.locator('.aifde-msg-system').last().innerText(), /请求失败：creation refused/);
  assert.equal(await composer.inputValue(), 'draft rejected');
  await send('resume second', turns.DONE);
  assert.match(lastPrompt(), /second mode.*Summary 1/s);
  await page.locator('[data-aifde-mode="ontology_assistant"]').click();
  await send('resume first', turns.DONE);
  assert.match(lastPrompt(), /first mode.*Plain answer 2/s);

  await useLocalMode();
  await page.locator('[data-aifde-mode="exploration"]').click();
  await page.route('**/ontology/services/analyze_change_impact', route =>
    route.fulfill({ status: 403, json: { error: 'analysis refused' } }));
  await send('impact', turns.DONE);
  assert.match(await page.locator('.aifde-msg-system').last().innerText(), /请求失败：analysis refused/);
  assert.equal(await composer.inputValue(), 'impact');
  assert.equal(await page.getByText('second mode', { exact: true }).count(), 1);
});

for (const [question, service, reply] of [
  ['impact', 'analyze_change_impact', '执行只读影响面扫描'],
  ['排查告警', 'list_pipeline_builds', '已完成当前本体只读巡检'],
] as const) {
  test(`Local chat: a delayed ${service} reply stays with its question after switching modes`, async t => {
    const { page, send, useLocalMode } = await openChat(t);
    await useLocalMode();
    const exploration = page.locator('[data-aifde-mode="exploration"]');
    const assistant = page.locator('[data-aifde-mode="ontology_assistant"]');
    await exploration.click();
    await page.route(`**/ontology/services/${service}`, async route => {
      await assistant.click();
      await route.fulfill({ json: {} });
    }, { times: 1 });
    await send(question, turns.DONE);
    assert.equal(await assistant.getAttribute('aria-selected'), 'true');
    assert.equal(await page.locator('.aifde-msg-assistant').count(), 0);
    await exploration.click();
    assert.equal(await page.locator('.aifde-msg-user .aifde-msg-text').last().innerText(), question);
    assert.ok((await page.locator('.aifde-msg-assistant').last().innerText()).includes(reply));
  });
}

test('Local chat: a delayed Machinery reply cannot repopulate a new conversation', async t => {
  const { page } = await openChat(t);
  const governance = page.locator('[data-aifde-mode="governance_triage"]');
  await governance.click();
  await page.clock.fastForward(121_000); // Expire the prefetched Machinery result.
  const service = '**/ontology/services/machinery_processes';
  await page.route(service, async route => {
    await page.getByRole('button', { name: '新会话', exact: true }).click();
    await route.fulfill({ json: { items: [{ apiName: 'previous conversation' }] } });
  }, { times: 1 });
  const pending = page.waitForResponse(service);
  await page.getByRole('button', { name: '检查 Machinery 流程 SLA', exact: true }).click();
  await (await pending).finished();
  await governance.click();
  assert.equal(await page.locator('.aifde-msg-assistant').count(), 0);
});

test('Agents chat: an empty no-tool summary finishes without creating a history pair', async t => {
  const { page, posts, send, lastPrompt } = await openChat(t);
  await send('empty turn', [
    { event_type: 'session_loop.turn_summary', payload: { tool_calls: [], final_message: null } },
    { event_type: 'session.status_idle' },
    { event_type: 'session.loop.idle' },
  ]);
  assert.equal(await page.locator('.aifde-msg-assistant .aifde-msg-text').innerText(), 'MDN-Agents 未返回回复内容。');
  await send('try again', turns.PLAIN);
  assert.equal(posts().at(-1)?.url, '/api/sessions/sess-mode-1/messages');
  assert.doesNotMatch(lastPrompt(), /empty turn|对话历史/);
});

const textFiles = ['甲', '乙', '丙'].map((letter, i) => ({
  name: `notes-${i}.txt`, mimeType: 'text/plain', buffer: Buffer.from(letter.repeat(4000)),
}));

test('Agents chat: UTF-8 budget preserves the question, both attachments and newest history', async t => {
  const { page, send, lastPrompt } = await openChat(t);
  for (let i = 1; i <= 6; i++) {
    await send(`问题-${i}`, [{ event_type: 'session.goal.completed', payload: { summary: `答复-${i}` + '文'.repeat(990) } }]);
  }
  await page.locator('.aifde-file-input').setInputFiles(textFiles.slice(0, 2));
  await page.locator('.aifde-file-card.doc').nth(1).waitFor();
  const question = '请逐项比较两份附件并给出完整结论。';
  await send(question, turns.PLAIN);
  const prompt = lastPrompt();
  assert.ok(Buffer.byteLength(prompt) <= 32_768, `sent ${Buffer.byteLength(prompt)} bytes`);
  assert.ok(prompt.includes('甲'.repeat(4000)) && prompt.includes('乙'.repeat(4000)));
  assert.ok(prompt.endsWith('[用户指令]\n' + question));
  assert.match(prompt, /问题-5.*答复-5.*问题-6.*答复-6/s);
  assert.doesNotMatch(prompt, /问题-[123]|答复-[123]/);
  t.diagnostic(`With history and two attachments: ${Buffer.byteLength(prompt)} UTF-8 bytes`);

  const fixed = prompt.split('\n[对话历史]')[0]! + '\n\n[用户指令]\n';
  const exact = 'x'.repeat(32_768 - Buffer.byteLength(fixed));
  await send(exact, turns.PLAIN);
  assert.equal(lastPrompt(), fixed + exact, 'allow the exact limit, omitting history entirely');
});

test('Agents chat: UTF-8 overflow without history sends nothing and restores the question', async t => {
  const { page, composer, send, posts } = await openChat(t);
  await page.locator('.aifde-file-input').setInputFiles(textFiles);
  await page.locator('.aifde-file-card.doc').nth(2).waitFor();
  await send('请整理这三份文件', turns.DONE);
  assert.equal(posts().length, 0);
  assert.equal(await composer.inputValue(), '请整理这三份文件');
  const error = await page.locator('.aifde-msg-system .aifde-msg-text').innerText();
  assert.match(error, /消息过长.*3[6-9]\d{3} 字节.*32768 字节.*附件/s);
  t.diagnostic(error);
});

test('Agents repair: UTF-8 overflow stops the second round with diagnostics visible', async t => {
  const { page, posts, setTurn } = await openChat(t);
  setTurn([{ event_type: 'session.goal.completed', payload: { summary: '草'.repeat(11_000) } }]);
  await page.locator('[data-aifde-mode="functions_editing"]').click();
  await page.getByTestId('aifde-fn-instruction').fill('compute a total');
  await page.getByTestId('aifde-fn-run-btn').click();
  await page.locator('[data-testid="aifde-fn-run-btn"]:enabled').waitFor();
  assert.equal(posts().length, 1);
  assert.match(await page.getByTestId('aifde-fn-trace').innerText(), /未找到有效的 JSON.*第 2 轮.*消息过长.*32768 字节/s);
});

test('Agents chat: completed and failed sessions close, open tasks continue, and only answers carry over', async t => {
  const { page, composer, posts, send, lastPrompt } = await openChat(t);
  const reply = () => page.locator('.aifde-msg-assistant').last().innerText();
  await send('first question', turns.DONE);
  assert.match(await reply(), /Summary 1/);
  await send('second question', turns.PLAIN);
  assert.deepEqual(posts().map(p => p.url), ['/api/sessions', '/api/sessions']);
  assert.match(lastPrompt(), /\[对话历史\][\s\S]*first question[\s\S]*Summary 1[\s\S]*\[用户指令\]\nsecond question/);
  assert.match(await reply(), /Plain answer 2/);
  await send('missing input', turns.BLOCKED);
  assert.match(await reply(), /已阻塞[\s\S]*I need the sales region/);
  await send('needs permission', turns.APPROVAL);
  assert.ok((await reply()).includes(approvalReason));
  assert.match(await reply(), /请在 MDN-Agents 中审批/);
  assert.equal(await page.getByText('查看待审批提案').count(), 0);
  await send('failed question', turns.FAIL);
  assert.deepEqual(posts().slice(2).map(p => p.url), Array(3).fill('/api/sessions/sess-mode-2/messages'));
  assert.ok((await reply()).includes(cause));
  assert.equal(await composer.inputValue(), 'failed question');
  assert.equal(posts().length, 5, 'no automatic resend');
  await send('next question', turns.DONE);
  assert.equal(posts().at(-1)?.url, '/api/sessions');
  assert.match(lastPrompt(), /second question[\s\S]*Plain answer 2/);
  assert.doesNotMatch(lastPrompt(), /missing input|needs permission|failed question|session loop failed/);
  t.diagnostic((await page.locator('.aifde-msg-assistant .aifde-msg-text').allInnerTexts()).join(' | '));

  // If the POST succeeded but reading events was denied, never offer to send the accepted text again.
  await page.route('**/workbench/aifde/sessions/*/events', route =>
    route.fulfill({ status: 403, json: { code: 'forbidden' } }), { times: 1 });
  await send('already accepted', turns.PLAIN);
  assert.equal(await composer.inputValue(), '');
  await send('new identity', turns.DONE);
  assert.equal(posts().at(-1)?.url, '/api/sessions');
  assert.doesNotMatch(lastPrompt(), /对话历史|first question|already accepted/);
});

test('Agents chat: history is bounded, scoped to a mode, and cleared on new chat or sign-out', async t => {
  const { page, connect, posts, send, lastPrompt } = await openChat(t);
  for (let i = 0; i <= 6; i++) await send(`question-${i}`, turns.PLAIN);
  await page.locator('[data-aifde-mode="exploration"]').click();
  await send('another mode', turns.DONE);
  assert.doesNotMatch(lastPrompt(), /对话历史|question-/);
  await page.locator('[data-aifde-mode="ontology_assistant"]').click();
  await send('long answer', [{ event_type: 'session.goal.completed', payload: { summary: 'start-' + '长'.repeat(7000) + '-end' } }]);
  assert.doesNotMatch(lastPrompt(), /another mode|question-0/);
  assert.deepEqual(lastPrompt().match(/question-\d/g), Array.from({ length: 6 }, (_, i) => `question-${i + 1}`));
  await send('follow up', turns.PLAIN);
  const history = lastPrompt().split('[对话历史]\n')[1]?.split('\n\n[用户指令]')[0] ?? '';
  assert.match(history, /long answer[\s\S]*start-长+/);
  assert.ok(history.length <= 6000);
  assert.doesNotMatch(history, /-end|question-/);
  await page.getByRole('button', { name: '新会话', exact: true }).click();
  await send('fresh question', turns.PLAIN);
  assert.equal(posts().at(-1)?.url, '/api/sessions');
  assert.doesNotMatch(lastPrompt(), /对话历史|follow up/);
  await page.locator('#logout').click();
  await connect();
  await send('signed in again', turns.DONE);
  assert.equal(posts().at(-1)?.url, '/api/sessions');
  assert.doesNotMatch(lastPrompt(), /对话历史|fresh question/);
});

test('Agents wait: a minute-long turn survives a failed poll, stopping ignores late results, and retries are bounded', async t => {
  const { page, send, posts, lastPrompt } = await openChat(t);
  const events = '**/workbench/aifde/sessions/*/events';
  const sendButton = page.locator('.aifde-send-btn:enabled');
  const stop = page.getByRole('button', { name: /停止等待.*聊天/ });
  const switchAway = () => page.locator('[data-aifde-mode="exploration"]').click();
  async function checkOrigin(question: string, result: RegExp) {
    await sendButton.waitFor();
    assert.equal(await page.locator('.aifde-msg').count(), 0);
    await page.locator('[data-aifde-mode="ontology_assistant"]').click();
    assert.equal(await page.locator('.aifde-msg-user .aifde-msg-text').last().innerText(), question);
    assert.match(await page.locator('.aifde-msg').last().innerText(), result);
  }
  let polls = 0;
  const start = await page.evaluate(() => Date.now());
  await page.route(events, async route => {
    if (++polls === 1) return route.fulfill({ status: 503, json: { error: 'transient' } });
    if (await page.evaluate(() => Date.now()) - start < 60_000) return route.continue();
    return route.fulfill({ json: [{ seq: 100, event_type: 'session.goal.completed', payload: { summary: 'minute result' } }] });
  });
  const active = page.waitForResponse(r => /\/workbench\/aifde\/sessions\/[^/]+\/events$/.test(r.url()) && r.ok());
  await send('delayed', turns.TOOL, false);
  await active;
  await page.getByText(/仍在运行/).waitFor();
  assert.equal(await page.getByText('I will look first').count(), 0);
  await switchAway();
  await page.clock.fastForward(60_000);
  await checkOrigin('delayed', /minute result/);
  await page.unroute(events);

  let release!: () => void;
  const late = new Promise<void>(resolve => { release = resolve; });
  await page.route(events, async route => {
    await late;
    await route.fulfill({ json: [{ seq: 99, event_type: 'session.goal.completed', payload: { summary: 'late reply' } }] });
  }, { times: 1 });
  const pending = page.waitForRequest(events);
  await send('stopped question', turns.TOOL, false);
  await pending;
  await switchAway();
  await stop.click();
  await checkOrigin('stopped question', /已停止等待/);
  await send('newer question', turns.DONE);
  release();
  await page.getByText('Summary 1').waitFor();
  assert.doesNotMatch(lastPrompt(), /stopped question/);
  assert.equal(await page.getByText('late reply').count(), 0);
  assert.equal(posts().length, 3);

  polls = 0;
  await page.route(events, route => {
    if (++polls === 2) return route.continue();
    return route.fulfill({ status: 503, json: { error: 'unavailable' } });
  });
  await send('unavailable', turns.TOOL, false);
  await switchAway();
  await checkOrigin('unavailable', /连续 3 次/);
  assert.equal(polls, 5, 'a successful poll resets the count of consecutive failures');
  await page.unroute(events);
  await send('timeout', turns.TOOL, false);
  await stop.waitFor();
  await switchAway();
  await page.clock.fastForward(600_000);
  await checkOrigin('timeout', /10 分钟/);
  assert.equal(posts().length, 5);
});

async function watchNotices(page: Page) {
  const notice = page.locator('#notice');
  await notice.evaluate(el => {
    let count = 0;
    new MutationObserver(changes => {
      count += changes.length;
      el.setAttribute('data-count', String(count));
    }).observe(el, { childList: true });
  });
  let expectedCount = 0;
  return async (message: RegExp) => {
    await notice.filter({ hasText: message }).waitFor();
    assert.equal(await notice.getAttribute('data-count'), String(++expectedCount));
  };
}

for (const repair of repairModes) {
  test('Scope: ' + repair[1] + ' reports a refused draft once while another mode is open', async t => {
    const chat = await openChat(t);
    const { page } = chat;
    const finish = await holdRequest(page, '**/workbench/aifde/sessions', () => startRepair(chat, repair));
    await page.locator('[data-aifde-mode="exploration"]').click();
    const expectNotice = await watchNotices(page);
    await finish({ error: 'draft refused' }, 403);
    await expectNotice(/draft refused/);
    assert.equal(await page.getByTestId('aifde-' + repair[0] + '-workspace').count(), 0);
  });
}

test('Scope: a non-JSON sandbox failure counts all cases and reports the repair limit once', async t => {
  const { page, setTurn } = await openChat(t);
  const draft = JSON.stringify({ name: 'example', source: 'return 1', testCases: [{ name: 'one', input: {}, expectedOutput: 1 }] });
  setTurn([{ event_type: 'session.goal.completed', payload: { summary: draft } }]);
  await page.route(repairModes[2][2], route => route.fulfill({ status: 502, contentType: 'text/plain', body: 'bad gateway' }));
  await page.locator('[data-aifde-mode="functions_editing"]').click();
  await page.getByTestId('aifde-fn-instruction').fill('run one test');
  const expectNotice = await watchNotices(page);
  await page.getByTestId('aifde-fn-run-btn').click();
  await page.locator('[data-testid="aifde-fn-run-btn"]:enabled').waitFor();
  await expectNotice(/沙箱自修达到上限/);
  assert.match(await page.getByTestId('aifde-fn-receipt').innerText(), /未通过 \(0\/1\)/);
  assert.match(await page.getByTestId('aifde-fn-trace').innerText(), /1\/1 未通过.*HTTP 502/s);
});

test('Scope: repair success and a service error each have one notice', async t => {
  const chat = await openChat(t);
  const { page } = chat;
  await page.route(repairModes[2][2], route => route.fulfill({ json: { ok: true, passedCount: 1, totalCount: 1 } }));
  const expectNotice = await watchNotices(page);
  await startRepair(chat, repairModes[2]);
  await page.locator('[data-testid="aifde-fn-run-btn"]:enabled').waitFor();
  await expectNotice(/沙箱校验通过/);
  await page.route('**/ontology/services/create_branch', route => route.fulfill({ status: 400, json: { error: 'cannot create branch' } }));
  await startRepair(chat, repairModes[1]);
  await page.locator('[data-testid="aifde-oe-run-btn"]:enabled').waitFor();
  await expectNotice(/cannot create branch/);
});

test('Agents repair: a failed turn stops the loop and shows its cause', async t => {
  const { page, posts, setTurn } = await openChat(t);
  setTurn(turns.FAIL);
  await page.locator('[data-aifde-mode="functions_editing"]').click();
  await page.getByTestId('aifde-fn-instruction').fill('compute a total');
  const expectNotice = await watchNotices(page);
  await page.getByTestId('aifde-fn-run-btn').click();
  await page.locator('[data-testid="aifde-fn-run-btn"]:enabled').waitFor();
  assert.equal(posts().length, 1);
  assert.ok((await page.getByTestId('aifde-fn-trace').innerText()).includes(cause));
  await expectNotice(/provider request failed with status 503/);
});

test('Playwright Chrome E2E: 4 modes, Data Integration 2-iteration self-repair + Pipeline Builder hydration, Ontology Branch 2-iteration self-repair + main untouched + 1440x900 screenshots', async (t) => {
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

  const mock = await startAutonomousMockMdnAgents(t, { supportModesEndpoint: true, denyFirstFollowup: true });
  const lab = await setupModesLabHost(t, {
    baseUrl: mock.baseUrl,
    token: 'mdn-agents-modes-operator-token',
    defaultMcpServerId: 'mcp-modes-lab',
    defaultProjectId: 'proj-modes-lab',
  });

  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  const page = await context.newPage();
  page.setDefaultTimeout(15000);

  const pageErrors: string[] = [];
  const consoleErrors: string[] = [];
  const unexpectedHttpErrors: string[] = [];
  let intentionalUpdateBranch400Count = 0;
  let rejectedMessages = 0;
  const legacyPath = '/workbench/aifde/sessions/sess-mode-1/messages';

  page.on('pageerror', (e) => pageErrors.push(e.message));
  page.on('console', (msg) => {
    if (msg.type() === 'error') {
      const text = msg.text();
      const locUrl = msg.location()?.url ?? '';
      if (locUrl.endsWith('/favicon.ico')) return;
      // Ignore the single expected browser network log for our intentional Turn-1 invalid branch update
      if (locUrl.includes('/ontology/services/update_branch')) return;
      if (locUrl.endsWith(legacyPath) && text.includes('403')) return;
      consoleErrors.push(`${text} (${locUrl})`);
    }
  });
  page.on('response', (res) => {
    if (res.status() >= 400 && !res.url().endsWith('/favicon.ico')) {
      if (res.status() >= 400 && res.status() < 500 && res.url().includes('/ontology/services/update_branch')) {
        intentionalUpdateBranch400Count += 1;
        return;
      }
      if (res.status() === 403 && res.url().endsWith(legacyPath)) {
        rejectedMessages += 1;
        return;
      }
      unexpectedHttpErrors.push(`${res.status()} ${res.url()}`);
    }
  });

  // 1. Connect to Workbench
  await page.goto(`${lab.origin}/workbench/`);
  await page.locator('#welcome-connect').click();
  await page.locator('#login input[type="password"]').fill(lab.adminToken);
  await page.locator('#login').getByRole('button', { name: '连接', exact: true }).click();
  await page.locator('#definition-status[data-release]').waitFor();

  // Open AI FDE Drawer
  await page.locator('#ai-fde-toggle .aifde-dot.connected').waitFor({ state: 'visible' });
  await page.locator('#ai-fde-toggle').click();
  const drawer = page.locator('#ai-fde-drawer');
  await drawer.waitFor({ state: 'visible' });

  // 2. Verify smart default on Objects page selects ontology_assistant, and mode switching updates scope pills & workspaces
  const scopePill = page.locator('[data-testid="aifde-mode-scope-pill"]');
  assert.equal((await scopePill.textContent())?.trim(), '业务查改 · 受控确认');
  await page.locator('[data-testid="aifde-oa-workspace"]').waitFor({ state: 'visible' });

  await page.locator('[data-aifde-mode="data_integration"]').click();
  assert.equal((await scopePill.textContent())?.trim(), '隔离草稿 · 仅干跑');

  await page.locator('[data-aifde-mode="ontology_editing"]').click();
  assert.equal((await scopePill.textContent())?.trim(), '隔离分支 · 不直写主干');
  await page.locator('[data-testid="aifde-oe-workspace"]').waitFor({ state: 'visible' });

  await page.locator('[data-aifde-mode="governance_triage"]').click();
  assert.equal((await scopePill.textContent())?.trim(), '只读分析 · 根因定位');
  await page.locator('[data-testid="aifde-gt-workspace"]').waitFor({ state: 'visible' });

  await page.locator('[data-aifde-mode="exploration"]').click();
  assert.equal((await scopePill.textContent())?.trim(), '只读探索 · 问答/SQL');
  await page.locator('[data-testid="aifde-ex-workspace"]').waitFor({ state: 'visible' });

  // 2b. In Exploration mode, generate SQL via AI FDE and click "载入 SQL Studio"
  await page.locator('.aifde-composer-input').fill('请帮我写一条查询高金额 CustomerDeal 的只读 SQL');
  await page.locator('.aifde-send-btn').click();
  const loadSqlBtn = page.locator('[data-testid="aifde-load-sql-btn"]');
  await loadSqlBtn.waitFor({ state: 'visible' });
  const expSessionReq = mock.recorded.find((r) => r.url === '/api/sessions' && r.body?.mode === 'exploration');
  assert.ok(expSessionReq, 'Exploration mode must forward mode="exploration" on POST /api/sessions');
  assert.equal(Object.hasOwn(expSessionReq.body!, 'ontology'), false);
  const composer = page.locator('.aifde-composer-input');
  await composer.fill('保留这条草稿');
  await page.locator('.aifde-send-btn').click();
  await page.getByText(/当前身份无法继续/).waitFor();
  assert.equal(rejectedMessages, 1);
  assert.equal(await composer.inputValue(), '保留这条草稿');
  const countSessions = () => mock.recorded.filter(r => r.url === '/api/sessions' && r.method === 'POST').length;
  assert.equal(countSessions(), 1, 'a rejected draft is never automatically sent to another session');
  await page.locator('.aifde-send-btn').click();
  await page.locator('.aifde-send-btn:enabled').waitFor();
  assert.equal(countSessions(), 2);
  assert.doesNotMatch(String(mock.recorded.filter(r => r.url === '/api/sessions').at(-1)?.body?.message), /对话历史|高金额 CustomerDeal/);
  await loadSqlBtn.last().click();
  await page.locator('#sql-studio-editor').waitFor({ state: 'visible' });
  const hydratedSql = await page.locator('#sql-studio-editor').inputValue();
  assert.ok(hydratedSql.includes('FROM "CustomerDeal"'), `Expected hydrated SQL in SQL Studio, got: ${hydratedSql}`);

  // 3. DATA INTEGRATION AUTONOMOUS 2-ITERATION SELF-REPAIR LOOP
  await page.locator('[data-aifde-mode="data_integration"]').click();
  await page.locator('[data-testid="aifde-di-workspace"]').waitFor({ state: 'visible' });

  // Stage CSV with uppercase status values (triggers Turn 1 real Foundry quarantine -> Turn 2 self-repair!)
  const csvContent = [
    'dealId,customerName,status,dealAmount',
    'deal-301, 启明智造 ,PROPOSAL,620000',
    'deal-302, 蓝海能源 ,NEGOTIATION,950000',
    'deal-303, 云桥物流 ,OPEN,310000',
    'deal-304, 极光数据 ,WON,1280000',
  ].join('\n');

  await page.evaluate((csv) => {
    const target = document.querySelector('#ai-fde-drawer');
    if (!target) throw new Error('Drawer missing');
    const file = new File([csv], 'customer_deals_q4.csv', { type: 'text/csv' });
    const dt = new DataTransfer();
    dt.items.add(file);
    target.dispatchEvent(new DragEvent('dragenter', { bubbles: true, cancelable: true, dataTransfer: dt }));
    target.dispatchEvent(new DragEvent('dragover', { bubbles: true, cancelable: true, dataTransfer: dt }));
    target.dispatchEvent(new DragEvent('drop', { bubbles: true, cancelable: true, dataTransfer: dt }));
  }, csvContent);

  await page.locator('.aifde-file-card.structured').waitFor({ state: 'visible' });
  await page.locator('[data-testid="aifde-di-instruction"]').fill('标准化 status 小写并按 dealId 去重，确保 0 隔离行');
  await page.locator('[data-testid="aifde-di-run-btn"]').click();

  // Wait for verification receipt (after 2 autonomous iterations)
  const diReceipt = page.locator('[data-testid="aifde-di-receipt"]');
  await diReceipt.waitFor({ state: 'visible' });

  const diTraceText = await page.locator('[data-testid="aifde-di-trace"]').textContent();
  assert.ok(diTraceText?.includes('第 1 轮') && diTraceText?.includes('隔离行'), `Expected Turn 1 quarantine trace: ${diTraceText}`);
  assert.ok(diTraceText?.includes('第 2 轮') && diTraceText?.includes('隔离 0 行'), `Expected Turn 2 pass trace: ${diTraceText}`);
  assert.equal(await page.locator('[data-testid="aifde-di-trace"] .aifde-loop-step').count(), 2);

  const diReceiptText = await diReceipt.textContent();
  assert.ok(diReceiptText?.includes('迭代 2/3 轮'), `Expected 2/3 iterations in receipt: ${diReceiptText}`);
  assert.ok(diReceiptText?.includes('输入 4 → 输出 4'), `Expected 4->4 row conservation in receipt: ${diReceiptText}`);
  assert.ok(diReceiptText?.includes('隔离 0 行'), `Expected 0 quarantined rows in receipt: ${diReceiptText}`);

  mock.checkRepair('data_integration', /quarantinedRows=4/);

  // Click "一键载入 Pipeline Builder 画布" -> verify Pipeline Builder zero-SVG Canvas hydrates AI-generated DAG
  await page.locator('[data-testid="aifde-load-pb-btn"]').click();
  await page.locator('[data-testid="pipeline-builder-root"]').waitFor({ state: 'visible' });
  await page.locator('[data-testid="pb-dag-canvas-host"] canvas.graph-canvas').waitFor({ state: 'visible' });
  await page.locator('[data-testid="pb-aifde-draft-badge"]').waitFor({ state: 'visible' });
  await page.waitForTimeout(300);

  // Verify exact AI-generated step nodes exist on Pipeline Builder DAG strip
  assert.equal(await page.locator('[data-pb-node-id="step:normalize_status"]').count(), 1);
  assert.equal(await page.locator('[data-pb-node-id="step:map_deals_clean"]').count(), 1);
  assert.equal(await page.locator('[data-pb-node-id="step:dedup_deals"]').count(), 1);
  assert.equal(await page.locator('[data-pb-node-id="expectations"]').count(), 1);
  assert.equal(await page.locator('[data-pb-node-id="target"]').count(), 1);

  // Assert ZERO <svg> elements inside Pipeline Builder & AI FDE Drawer!
  assert.equal(await page.locator('[data-testid="pipeline-builder-root"] svg').count(), 0, 'Pipeline Builder DOM must contain ZERO <svg> elements');
  assert.equal(await page.locator('#ai-fde-drawer svg').count(), 0, 'AI FDE Drawer DOM must contain ZERO <svg> elements');

  // Scroll drawer trace cleanly into view so both iteration steps + receipt are visible in the 1440x900 screenshot
  await page.locator('[data-testid="aifde-di-trace"]').scrollIntoViewIfNeeded();
  await page.evaluate(() => {
    const body = document.querySelector('#ai-fde-drawer .aifde-body');
    const trace = document.querySelector('[data-testid="aifde-di-trace"]');
    if (body && trace) {
      const bodyRect = body.getBoundingClientRect();
      const traceRect = trace.getBoundingClientRect();
      body.scrollTop += traceRect.top - bodyRect.top - 8;
    }
  });
  await page.waitForTimeout(150);

  // Capture Screenshot #1 (1440x900): Pipeline Builder Canvas hydrated by AI FDE + right-side AI FDE drawer in 数据集成 mode
  const screenshotDir = process.env.WORKBENCH_SCREENSHOT_DIR;
  if (screenshotDir) {
    mkdirSync(screenshotDir, { recursive: true });
    await page.screenshot({ path: join(screenshotDir, 'aifde-p0-data-integration-loop.png'), fullPage: false });
  }

  // Click "提交为结构化 FDE 提案" -> verify POST /api/fde/proposals received structured artifact, diff_summary, verification_receipt
  await page.locator('[data-testid="aifde-di-propose-btn"]').click();
  await page.locator('[data-testid="aifde-di-propose-btn"]', { hasText: '已提交提案' }).waitFor({ state: 'visible' });

  const diProposal = mock.proposals.find((p) => p.mode === 'data_integration');
  assert.ok(diProposal, 'Data Integration structured proposal must be submitted to /api/fde/proposals');
  assert.equal((diProposal.artifact as Record<string, unknown>)?.kind, 'pipeline_draft');
  assert.equal((diProposal.diff_summary as Record<string, unknown>)?.steps_count, 3);
  assert.equal((diProposal.verification_receipt as Record<string, unknown>)?.verified, true);
  assert.equal((diProposal.verification_receipt as Record<string, unknown>)?.iterations, 2);
  assert.equal((diProposal.verification_receipt as Record<string, unknown>)?.quarantined_rows, 0);

  // 4. ONTOLOGY EDITING ISOLATED-BRANCH 2-ITERATION SELF-REPAIR LOOP
  // Navigate left side to Ontology Model Canvas for a crisp visual context
  await page.locator('nav [data-page="model"]').click();
  await page.locator('.model-graph-canvas-host canvas.graph-canvas').waitFor({ state: 'visible' });
  await page.waitForTimeout(250);

  // Remove CSV attachment card so drawer body has full clear room for Ontology Branch trace & diff
  const removeAttBtn = page.locator('.aifde-file-card .aifde-icon-btn').first();
  if (await removeAttBtn.isVisible()) {
    await removeAttBtn.click();
  }

  await page.locator('[data-aifde-mode="ontology_editing"]').click();
  await page.locator('[data-testid="aifde-oe-workspace"]').waitFor({ state: 'visible' });
  await page
    .locator('[data-testid="aifde-oe-instruction"]')
    .fill('为 CustomerDeal 新增 riskScore (number) 字段，并新建 RiskAlert 对象类型以及 DealHasRiskAlert 关联关系');
  await page.locator('[data-testid="aifde-oe-run-btn"]').click();

  // Wait for isolated branch validation pass & diff preview card
  const oeDiffCard = page.locator('[data-testid="aifde-oe-diff"]');
  await oeDiffCard.waitFor({ state: 'visible' });

  const oeTraceText = await page.locator('[data-testid="aifde-oe-trace"]').textContent();
  assert.ok(oeTraceText?.includes('第 1 轮') && oeTraceText?.includes('校验失败'), `Expected Turn 1 branch rejection trace: ${oeTraceText}`);
  assert.ok(oeTraceText?.includes('第 2 轮') && oeTraceText?.includes('隔离分支校验通过'), `Expected Turn 2 branch pass trace: ${oeTraceText}`);
  assert.equal(await page.locator('[data-testid="aifde-oe-trace"] .aifde-loop-step').count(), 2);
  assert.equal(intentionalUpdateBranch400Count, 1, 'Expected exactly 1 real Foundry update_branch validation rejection on Turn 1');
  mock.checkRepair('ontology_editing', /MissingRiskAlertType|unknown/i);

  const oeDiffText = await oeDiffCard.textContent();
  assert.ok(oeDiffText?.includes('主干 main 未变更'), `Expected main untouched badge: ${oeDiffText}`);
  assert.ok(oeDiffText?.includes('RiskAlert'), `Expected RiskAlert in diff preview: ${oeDiffText}`);
  assert.ok(oeDiffText?.includes('riskScore'), `Expected riskScore in diff preview: ${oeDiffText}`);
  assert.ok(oeDiffText?.includes('DealHasRiskAlert'), `Expected DealHasRiskAlert in diff preview: ${oeDiffText}`);

  // Verify live `main` ontology is 100% UNTOUCHED!
  const liveMainRes = await fetch(`${lab.origin}/ontology?ontology=AiFdeModesLab`, {
    headers: { Authorization: `Bearer ${lab.adminToken}` },
  });
  assert.equal(liveMainRes.status, 200);
  const liveMain = (await liveMainRes.json()) as OntologyDocument;
  assert.equal(
    liveMain.objectTypes.some((ot) => ot.apiName === 'RiskAlert'),
    false,
    'Live main ontology MUST NOT contain RiskAlert before four-eyes merge',
  );
  const liveDeal = liveMain.objectTypes.find((ot) => ot.apiName === 'CustomerDeal');
  assert.equal(
    'riskScore' in (liveDeal?.properties ?? {}),
    false,
    'Live main CustomerDeal MUST NOT contain riskScore before four-eyes merge',
  );

  // Re-fit Model Canvas so left graph looks crisp next to drawer
  const fitBtn = page.getByRole('button', { name: '适应画布', exact: true });
  if (await fitBtn.isVisible()) await fitBtn.click();
  await page.waitForTimeout(250);

  // Assert ZERO <svg> elements inside Model Canvas & AI FDE Drawer
  assert.equal(await page.locator('.model-graph-canvas-host svg').count(), 0, 'Model Canvas DOM must contain ZERO <svg> elements');
  assert.equal(await page.locator('#ai-fde-drawer svg').count(), 0, 'AI FDE Drawer DOM must contain ZERO <svg> elements');

  // Scroll drawer so both iteration steps + entire diff preview + proposal CTA are cleanly visible
  await page.evaluate(() => {
    const body = document.querySelector('#ai-fde-drawer .aifde-body');
    const trace = document.querySelector('[data-testid="aifde-oe-trace"]');
    if (body && trace) {
      const bodyRect = body.getBoundingClientRect();
      const traceRect = trace.getBoundingClientRect();
      body.scrollTop += traceRect.top - bodyRect.top - 8;
    }
  });
  await page.waitForTimeout(150);

  // Capture Screenshot #2 (1440x900): Model Canvas + right-side AI FDE drawer in 本体建模 mode with isolated branch validation pass & diff
  if (screenshotDir) {
    await page.screenshot({ path: join(screenshotDir, 'aifde-p0-ontology-branch-loop.png'), fullPage: false });
  }

  // Click "提交为四眼 FDE 提案" -> verify POST /api/fde/proposals received ontology_branch artifact + diff_summary + verification_receipt
  await page.locator('[data-testid="aifde-oe-propose-btn"]').click();
  await page.locator('[data-testid="aifde-oe-propose-btn"]', { hasText: '已提交四眼提案' }).waitFor({ state: 'visible' });

  const oeProposal = mock.proposals.find((p) => p.mode === 'ontology_editing');
  assert.ok(oeProposal, 'Ontology Editing structured proposal must be submitted to /api/fde/proposals');
  assert.equal((oeProposal.artifact as Record<string, unknown>)?.kind, 'ontology_branch');
  assert.ok(typeof (oeProposal.artifact as Record<string, unknown>)?.branch_id === 'string');
  assert.deepEqual((oeProposal.diff_summary as Record<string, unknown>)?.added_object_types, ['RiskAlert']);
  assert.deepEqual((oeProposal.diff_summary as Record<string, unknown>)?.added_link_types, ['DealHasRiskAlert']);
  assert.equal((oeProposal.verification_receipt as Record<string, unknown>)?.verified, true);
  assert.equal((oeProposal.verification_receipt as Record<string, unknown>)?.iterations, 2);
  assert.equal((oeProposal.verification_receipt as Record<string, unknown>)?.main_untouched, true);

  assert.deepEqual(pageErrors, [], `Unexpected page errors: ${pageErrors.join('; ')}`);
  assert.deepEqual(consoleErrors, [], `Unexpected console errors: ${consoleErrors.join('; ')}`);
  assert.deepEqual(unexpectedHttpErrors, [], `Unexpected HTTP 4xx/5xx responses: ${unexpectedHttpErrors.join('; ')}`);
});
