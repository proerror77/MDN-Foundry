import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdirSync, readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { join } from 'node:path';
import { test } from 'node:test';
import express from 'express';
import { chromium } from 'playwright-core';
import { createHostApp } from '../apps/gateway/host.js';
import { mountOntologyWorkbench } from '../apps/gateway/ontology-workbench.js';
import { readConfig } from '../packages/core/config.js';
import { Conflict } from '../packages/core/identity.js';
import { Ontology } from '../packages/ontology/model.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Applications } from '../packages/runtime/applications.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { fixture } from './platform-fixture.js';

function canvasGraphOntology(): OntologyDocument {
  const doc: OntologyDocument = {
    id: 'CanvasGraphLab',
    version: '1',
    interfaceTypes: [],
    functionTypes: [],
    actionTypes: [],
    dataSources: [],
    structTypes: [
      {
        apiName: 'ContractTerms',
        description: '结构化条款规格',
        fields: {
          multiplier: { type: 'string' },
          settlementAsset: { type: 'string' },
        },
        required: ['multiplier'],
        mainField: 'multiplier',
        renderHints: {
          label_multiplier: '合约乘数',
          label_settlementAsset: '结算币种',
        },
      },
      {
        apiName: 'MoneyAmount',
        description: '精确十进制金额',
        fields: {
          amount: { type: 'string' },
          assetId: { type: 'string' },
        },
        required: ['amount', 'assetId'],
        mainField: 'amount',
        renderHints: {
          displayStyle: 'money',
          label_amount: '金额',
          label_assetId: '币种',
        },
      },
    ],
    typeGroups: [
      {
        apiName: 'PeopleAndMatters',
        displayName: '人物与事项',
        description: '核心主体与事务',
        objectTypes: ['Person', 'Matter'],
      },
      {
        apiName: 'Execution',
        displayName: '执行与承诺',
        description: '承诺、任务与日程',
        objectTypes: ['Commitment', 'Task', 'Event'],
      },
      {
        apiName: 'Governance',
        displayName: '决策与证据',
        description: '决策记录与支撑证据',
        objectTypes: ['Decision', 'Evidence'],
      },
    ],
    objectTypes: [
      {
        apiName: 'Person',
        displayName: '人物',
        description: '核心联系人与协作者',
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {},
        properties: {
          id: { description: '标识', required: true, schema: { type: 'string' } },
          name: { description: '姓名', required: true, schema: { type: 'string' } },
          role: { description: '角色', required: false, schema: { type: 'string' }, renderHints: { label: '核心职责' } },
          hiddenBackingRef: {
            description: '隐藏关系支撑外键',
            required: false,
            schema: { type: 'string' },
            renderHints: { hidden: true, label: '底层外键' },
          },
          irrelevantSubtypeSpec: {
            description: '不适用子类型专属空字段',
            required: false,
            schema: { type: 'string' },
            renderHints: { label: '预测专属字段', visibleWhenField: 'role', visibleWhenIn: 'WorldEventOnly' },
          },
          optionalBio: {
            description: '未填可选备注',
            required: false,
            schema: { type: 'string' },
            renderHints: { label: '个人补充备注' },
          },
          terms: {
            description: '结构化条款',
            required: false,
            schema: {},
            struct: { type: 'ContractTerms' },
            renderHints: { label: '衍生品条款' },
          },
          exactNotional: {
            description: '超 53 位精确十进制金额',
            required: false,
            schema: {},
            struct: { type: 'MoneyAmount' },
            renderHints: { label: '精确名义本金' },
          },
        },
      },
      {
        apiName: 'Matter',
        displayName: '事项',
        description: '持续推进的重点事务',
        primaryKey: 'id',
        titleProperty: 'title',
        interfaces: {},
        properties: {
          id: { description: '标识', required: true, schema: { type: 'string' } },
          title: { description: '事项名称', required: true, schema: { type: 'string' } },
          status: { description: '状态', required: false, schema: { type: 'string' } },
        },
      },
      {
        apiName: 'Commitment',
        displayName: '承诺',
        description: '明确的对内或对外承诺',
        primaryKey: 'id',
        titleProperty: 'title',
        interfaces: {},
        properties: {
          id: { description: '标识', required: true, schema: { type: 'string' } },
          title: { description: '承诺内容', required: true, schema: { type: 'string' } },
          state: { description: '履约状态', required: false, schema: { type: 'string', enum: ['open', 'done'] } },
        },
      },
      {
        apiName: 'Task',
        displayName: '任务',
        description: '可执行的待办事项',
        primaryKey: 'id',
        titleProperty: 'title',
        interfaces: {},
        properties: {
          id: { description: '标识', required: true, schema: { type: 'string' } },
          title: { description: '任务标题', required: true, schema: { type: 'string' } },
          status: { description: '执行状态', required: false, schema: { type: 'string', enum: ['todo', 'doing', 'done'] } },
        },
      },
      {
        apiName: 'Event',
        displayName: '日程事件',
        description: '会议与关键节点安排',
        primaryKey: 'id',
        titleProperty: 'title',
        interfaces: {},
        properties: {
          id: { description: '标识', required: true, schema: { type: 'string' } },
          title: { description: '日程标题', required: true, schema: { type: 'string' } },
        },
      },
      {
        apiName: 'Decision',
        displayName: '决策',
        description: '关键方向与方案拍板',
        primaryKey: 'id',
        titleProperty: 'title',
        interfaces: {},
        properties: {
          id: { description: '标识', required: true, schema: { type: 'string' } },
          title: { description: '决策主题', required: true, schema: { type: 'string' } },
        },
      },
      {
        apiName: 'Evidence',
        displayName: '证据',
        description: '支撑决策与事实的原始依据',
        primaryKey: 'id',
        titleProperty: 'summary',
        interfaces: {},
        properties: {
          id: { description: '标识', required: true, schema: { type: 'string' } },
          summary: { description: '摘要', required: true, schema: { type: 'string' } },
        },
      },
    ],
    linkTypes: [
      {
        apiName: 'PersonOwnsMatter',
        description: '人物负责事项',
        from: { type: 'Person', name: 'ownsMatters', cardinality: 'many' },
        to: { type: 'Matter', name: 'owner', cardinality: 'one' },
      },
      {
        apiName: 'PersonCollaboratesMatter',
        description: '人物协作参与事项（平行关系测试）',
        from: { type: 'Person', name: 'collaboratesOn', cardinality: 'many' },
        to: { type: 'Matter', name: 'collaborators', cardinality: 'many' },
      },
      {
        apiName: 'PersonKnowsPerson',
        description: '人物自环社交关系',
        from: { type: 'Person', name: 'knows', cardinality: 'many' },
        to: { type: 'Person', name: 'knownBy', cardinality: 'many' },
      },
      {
        apiName: 'MatterHasCommitment',
        description: '事项关联承诺',
        from: { type: 'Matter', name: 'commitments', cardinality: 'many' },
        to: { type: 'Commitment', name: 'matter', cardinality: 'one' },
      },
      {
        apiName: 'CommitmentHasTask',
        description: '承诺拆分为任务',
        from: { type: 'Commitment', name: 'tasks', cardinality: 'many' },
        to: { type: 'Task', name: 'commitment', cardinality: 'one' },
      },
      {
        apiName: 'MatterHasDecision',
        description: '事项关联决策',
        from: { type: 'Matter', name: 'decisions', cardinality: 'many' },
        to: { type: 'Decision', name: 'matter', cardinality: 'one' },
      },
      {
        apiName: 'DecisionBackedByEvidence',
        description: '决策由证据支撑',
        from: { type: 'Decision', name: 'evidences', cardinality: 'many' },
        to: { type: 'Evidence', name: 'decisions', cardinality: 'many' },
      },
      {
        apiName: 'PersonAttendsEvent',
        description: '人物参加日程事件',
        from: { type: 'Person', name: 'events', cardinality: 'many' },
        to: { type: 'Event', name: 'attendees', cardinality: 'many' },
      },
    ],
  };
  addProcessLogs(doc, [
    { type: 'Task', property: 'status' },
    { type: 'Commitment', property: 'state' },
  ]);
  return doc;
}

test('Workbench gateway sets Cache-Control: no-store on HTML and immutable on versioned graph-canvas.js', async (t) => {
  const app = express();
  const config = readConfig({
    DATABASE_URL: 'postgresql://postgres:postgres@127.0.0.1:5432/postgres',
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: 'dev-canvas-token-'.repeat(2),
  });
  mountOntologyWorkbench(
    app,
    config,
    async () => ({ owner: 'user:wb', scopes: ['ontology:read', 'ontology:write'] }),
    'CanvasGraphLab',
  );
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const htmlRes = await fetch(`${baseUrl}/workbench/`);
  assert.equal(htmlRes.status, 200);
  assert.equal(htmlRes.headers.get('cache-control'), 'no-store');
  const html = await htmlRes.text();

  const indexRes = await fetch(`${baseUrl}/workbench/index.html`);
  assert.equal(indexRes.status, 200);
  assert.equal(indexRes.headers.get('cache-control'), 'no-store');

  // Extract versioned build root from script tag
  const match = html.match(/src="(\/workbench\/build\/[^/]+)\/core\.js"/);
  assert.ok(match, 'HTML should reference versioned build root');
  const buildRoot = match[1];

  const versionedRes = await fetch(`${baseUrl}${buildRoot}/graph-canvas.js`);
  assert.equal(versionedRes.status, 200);
  assert.equal(versionedRes.headers.get('cache-control'), 'public, max-age=31536000, immutable');
  const source = await versionedRes.text();
  const onDisk = join(process.cwd(), 'apps/ontology-workbench/graph-canvas.js');
  assert.equal(source, readFileSync(onDisk, 'utf8'));
  assert.equal(source.includes('<svg'), false, 'graph-canvas.js must contain zero SVG');
  assert.equal(/\binnerHTML\b/.test(source), false, 'graph-canvas.js must contain zero innerHTML');

  // Verify valid ES module export
  const mod = await import(onDisk);
  assert.equal(typeof mod.createGraphCanvas, 'function');
  assert.equal(typeof mod.categoryColor, 'function');
});

test('Applications.graph preserves 409 on truncate=false/omitted and bounds results cleanly on truncate=true', async (t) => {
  const f = await fixture();
  t.after(f.close);

  const doc = canvasGraphOntology();
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(f.db, doc.functionTypes, new Map(), new Map());
  const meta = new Metadata(f.db, doc.id);
  const owner = { owner: 'user:graph-unit', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, owner.owner, [
    ...businessGrants(modelDef),
    { resource: doc.id, permission: 'edit_definition' as const },
    { resource: doc.id, permission: 'manage_definition' as const },
  ]);
  const access = await Access.load(f.db, owner);
  const published = await meta.publish(doc, capabilities, access);
  const objects = new Objects(f.db, published, access);

  // Seed root Person -> 3 Matters, each Matter -> 3 Commitments (total 1 + 3 + 9 = 13 nodes)
  // Plus cross-link between Person and a second Person, and Matter collaborations
  await objects.create({ type: 'Person', id: 'p-root' }, { id: 'p-root', name: '张明' });
  await objects.create({ type: 'Person', id: 'p-peer' }, { id: 'p-peer', name: '李华' });
  await objects.link({
    type: 'PersonKnowsPerson',
    from: { type: 'Person', id: 'p-root' },
    to: { type: 'Person', id: 'p-peer' },
  });

  for (let m = 1; m <= 3; m++) {
    const mid = `m-${m}`;
    await objects.create({ type: 'Matter', id: mid }, { id: mid, title: `核心事项 ${m}`, status: 'active' });
    await objects.link({
      type: 'PersonOwnsMatter',
      from: { type: 'Person', id: 'p-root' },
      to: { type: 'Matter', id: mid },
    });
    await objects.link({
      type: 'PersonCollaboratesMatter',
      from: { type: 'Person', id: 'p-peer' },
      to: { type: 'Matter', id: mid },
    });
    for (let c = 1; c <= 3; c++) {
      const cid = `c-${m}-${c}`;
      await objects.create({ type: 'Commitment', id: cid }, { id: cid, title: `承诺 ${m}.${c}`, state: 'open' });
      await objects.link({
        type: 'MatterHasCommitment',
        from: { type: 'Matter', id: mid },
        to: { type: 'Commitment', id: cid },
      });
    }
  }
  // Also create a hub with 8 direct events to test single-link overflow when truncate=true
  for (let e = 1; e <= 8; e++) {
    const eid = `ev-${e}`;
    await objects.create({ type: 'Event', id: eid }, { id: eid, title: `例会 ${e}` });
    await objects.link({
      type: 'PersonAttendsEvent',
      from: { type: 'Person', id: 'p-root' },
      to: { type: 'Event', id: eid },
    });
  }

  const apps = new Applications(f.db);

  // 1. Omitted truncate -> preserves exact 409 Conflict behavior
  await assert.rejects(
    () => apps.graph(access, published, { object: { type: 'Person', id: 'p-root' }, depth: 2, limit: 5 }),
    (err: unknown) => err instanceof Conflict && /exceeds/i.test((err as Error).message),
  );

  // 2. Explicit truncate: false -> preserves exact 409 Conflict behavior
  await assert.rejects(
    () =>
      apps.graph(access, published, {
        object: { type: 'Person', id: 'p-root' },
        depth: 2,
        limit: 5,
        truncate: false,
      }),
    (err: unknown) => err instanceof Conflict,
  );

  // 3. truncate: true with small limit -> 200 bounded result with truncated=true and valid edges only
  const bounded = await apps.graph(access, published, {
    object: { type: 'Person', id: 'p-root' },
    depth: 3,
    limit: 6,
    truncate: true,
  });
  assert.equal(bounded.nodes.length, 6);
  assert.equal(bounded.truncated, true);
  assert.equal(bounded.limit, 6);
  const includedKeys = new Set(bounded.nodes.map((n) => JSON.stringify(n.ref)));
  assert.ok(bounded.edges.length > 0, 'bounded graph must include edges between included nodes');
  for (const edge of bounded.edges as Array<{ from: unknown; to: unknown }>) {
    assert.ok(includedKeys.has(JSON.stringify(edge.from)), 'edge.from must be an included node');
    assert.ok(includedKeys.has(JSON.stringify(edge.to)), 'edge.to must be an included node');
  }

  // 4. Single-link hub overflow (8 events > limit 4) with truncate=true -> succeeds cleanly without 409!
  const hubBounded = await apps.graph(access, published, {
    object: { type: 'Person', id: 'p-root' },
    depth: 1,
    limit: 4,
    truncate: true,
  });
  assert.equal(hubBounded.nodes.length, 4);
  assert.equal(hubBounded.truncated, true);
  assert.equal(hubBounded.limit, 4);

  // 5. Full graph within limit -> truncated=false
  const full = await apps.graph(access, published, {
    object: { type: 'Person', id: 'p-root' },
    depth: 3,
    limit: 100,
    truncate: true,
  });
  assert.equal(full.truncated, false);
  assert.equal(full.limit, 100);
  assert.equal(full.nodes.length, 31); // 2 Persons + 3 Matters + 9 Commitments + 9 CommitmentStateLogs + 8 Events
});

test('Workbench Chrome E2E: Zero-SVG Canvas graph in Model & Relations views + stale-import recovery', async (t) => {
  const f = await fixture();
  t.after(f.close);

  const doc = canvasGraphOntology();
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(f.db, doc.functionTypes, new Map(), new Map());
  const meta = new Metadata(f.db, doc.id);
  const admin = { owner: 'user:canvas-admin', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, admin.owner, [
    ...businessGrants(modelDef),
    { resource: doc.id, permission: 'edit_definition' as const },
    { resource: doc.id, permission: 'manage_definition' as const },
  ]);
  const access = await Access.load(f.db, admin);
  const published = await meta.publish(doc, capabilities, access);
  const objects = new Objects(f.db, published, access);

  // Seed rich connected objects including long titles to verify clean rendering & inspector
  await objects.create(
    { type: 'Person', id: 'person-ceo' },
    {
      id: 'person-ceo',
      name: '陈思远 · 首席产品与技术负责人（核心枢纽节点）',
      role: 'Founder',
      hiddenBackingRef: 'src:backing:should-not-render',
      terms: { multiplier: '1000', settlementAsset: 'USDT' },
      exactNotional: { amount: '9007199254740993.00000001', assetId: 'USD' },
    },
  );
  await objects.create({ type: 'Person', id: 'person-cto' }, { id: 'person-cto', name: '林致远', role: 'Architect' });
  await objects.link({
    type: 'PersonKnowsPerson',
    from: { type: 'Person', id: 'person-ceo' },
    to: { type: 'Person', id: 'person-cto' },
  });

  await objects.create(
    { type: 'Matter', id: 'matter-q4' },
    { id: 'matter-q4', title: 'Q4 本体工作台零 SVG 60fps 画布引擎发布计划', status: 'active' },
  );
  await objects.create(
    { type: 'Matter', id: 'matter-crm' },
    { id: 'matter-crm', title: '大客户 CRM 管道同步与门禁治理', status: 'active' },
  );
  await objects.link({
    type: 'PersonOwnsMatter',
    from: { type: 'Person', id: 'person-ceo' },
    to: { type: 'Matter', id: 'matter-q4' },
  });
  await objects.link({
    type: 'PersonCollaboratesMatter',
    from: { type: 'Person', id: 'person-ceo' },
    to: { type: 'Matter', id: 'matter-q4' },
  });
  await objects.link({
    type: 'PersonCollaboratesMatter',
    from: { type: 'Person', id: 'person-cto' },
    to: { type: 'Matter', id: 'matter-q4' },
  });
  await objects.link({
    type: 'PersonOwnsMatter',
    from: { type: 'Person', id: 'person-ceo' },
    to: { type: 'Matter', id: 'matter-crm' },
  });

  await objects.create(
    { type: 'Commitment', id: 'commit-1' },
    { id: 'commit-1', title: '完成 Canvas 2D 引擎与 1-Hop 邻接聚光灯验证', state: 'open' },
  );
  await objects.link({
    type: 'MatterHasCommitment',
    from: { type: 'Matter', id: 'matter-q4' },
    to: { type: 'Commitment', id: 'commit-1' },
  });

  await objects.create(
    { type: 'Task', id: 'task-1' },
    { id: 'task-1', title: '自动化 Playwright 视觉与像素回归测试', status: 'doing' },
  );
  await objects.link({
    type: 'CommitmentHasTask',
    from: { type: 'Commitment', id: 'commit-1' },
    to: { type: 'Task', id: 'task-1' },
  });

  await objects.create(
    { type: 'Decision', id: 'dec-1' },
    { id: 'dec-1', title: '采用纯原生 HTML5 Canvas 2D 零依赖渲染方案' },
  );
  await objects.link({
    type: 'MatterHasDecision',
    from: { type: 'Matter', id: 'matter-q4' },
    to: { type: 'Decision', id: 'dec-1' },
  });

  await objects.create(
    { type: 'Evidence', id: 'evid-1' },
    { id: 'evid-1', summary: '30 节点 60fps 基准测试与 CSP 合规性审计报告' },
  );
  await objects.link({
    type: 'DecisionBackedByEvidence',
    from: { type: 'Decision', id: 'dec-1' },
    to: { type: 'Evidence', id: 'evid-1' },
  });

  await objects.create({ type: 'Event', id: 'event-1' }, { id: 'event-1', title: '周四架构评审与发布前走查会议' });
  await objects.link({
    type: 'PersonAttendsEvent',
    from: { type: 'Person', id: 'person-ceo' },
    to: { type: 'Event', id: 'event-1' },
  });

  const token = 'tok-canvas-admin-'.repeat(2);
  const server = createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));
  const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    PUBLIC_URL: origin,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: token,
  });
  const host = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: (value) => value },
    doc.id,
    async (presented) => {
      if (presented === token) return admin;
      throw new Error('Invalid token');
    },
  );
  server.on('request', host.app);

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
  page.setDefaultTimeout(10000);
  const pageErrors: string[] = [];
  const consoleErrors: string[] = [];
  const failedRequests: string[] = [];
  page.on('pageerror', (e) => pageErrors.push(e.message));
  page.on('console', (msg) => {
    if (msg.type() === 'error') {
      const locUrl = msg.location()?.url ?? '';
      // Ignore browser's automatic unauthenticated /favicon.ico probe on Express auth middleware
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
  await page.goto(`${origin}/workbench/`);
  await page.locator('#welcome-connect').click();
  await page.locator('#login input[type="password"]').fill(token);
  await page.locator('#login').getByRole('button', { name: '连接', exact: true }).click();
  await page.locator('#definition-status[data-release]').waitFor();

  // Helper: verify canvas renders non-blank distinct pixels (cards + edges + labels)
  async function assertCanvasNonBlank(selector: string) {
    const result = await page.locator(selector).evaluate((el) => {
      const canvas = el as HTMLCanvasElement;
      const rect = canvas.getBoundingClientRect();
      const ctx = canvas.getContext('2d');
      if (!ctx || canvas.width === 0 || canvas.height === 0) {
        return { width: rect.width, height: rect.height, distinctColors: 0, nonBgPixels: 0 };
      }
      const data = ctx.getImageData(0, 0, canvas.width, canvas.height).data;
      const colors = new Set<string>();
      let nonBg = 0;
      const step = 16;
      for (let i = 0; i < data.length; i += 4 * step) {
        const r = data[i] ?? 0;
        const g = data[i + 1] ?? 0;
        const b = data[i + 2] ?? 0;
        const a = data[i + 3] ?? 0;
        if (a === 0) continue;
        // Background is #f8fafc (248,250,252)
        if (Math.abs(r - 248) > 8 || Math.abs(g - 250) > 8 || Math.abs(b - 252) > 8) {
          nonBg++;
          if (colors.size < 64) colors.add(`${r >> 3},${g >> 3},${b >> 3}`);
        }
      }
      return { width: rect.width, height: rect.height, distinctColors: colors.size, nonBgPixels: nonBg };
    });
    assert.ok(result.width > 400, `Canvas width ${result.width} should be > 400`);
    assert.ok(result.height > 400, `Canvas height ${result.height} should be > 400`);
    assert.ok(result.nonBgPixels > 100, `Canvas must render visible graphics (nonBgPixels=${result.nonBgPixels})`);
    assert.ok(result.distinctColors >= 4, `Canvas must render distinct UI colors (got ${result.distinctColors})`);
  }

  // === PART A: 「本体建模」Interactive Schema Network Graph ===
  await page.locator('nav [data-page="model"]').click();
  const modelCanvas = page.locator('.model-graph-canvas-host canvas.graph-canvas');
  await modelCanvas.waitFor({ state: 'visible' });
  await page.waitForTimeout(250);

  // Zero SVG inside graph viewport
  assert.equal(await page.locator('.model-graph-canvas-host svg').count(), 0, 'Model graph viewport must have 0 <svg>');
  await assertCanvasNonBlank('.model-graph-canvas-host canvas.graph-canvas');

  // Verify noise filter pill default ON (7 core types, hiding 2 process log types)
  const noiseBtn = page.getByRole('button', { name: '隐藏流程日志 (2)', exact: true });
  await noiseBtn.waitFor({ state: 'visible' });
  assert.equal(await noiseBtn.getAttribute('aria-pressed'), 'true');
  assert.equal(await page.locator('.model-graph-canvas-host .graph-viewport').getAttribute('data-node-count'), '7');

  // Toggle noise filter OFF -> 9 types
  await noiseBtn.click();
  assert.equal(await noiseBtn.getAttribute('aria-pressed'), 'false');
  assert.equal(await page.locator('.model-graph-canvas-host .graph-viewport').getAttribute('data-node-count'), '9');
  // Toggle back ON -> 7 core types
  await noiseBtn.click();
  assert.equal(await page.locator('.model-graph-canvas-host .graph-viewport').getAttribute('data-node-count'), '7');

  // Test search fly-to: search "Matter" -> selects Matter and opens its editor + neighbor chips
  const searchBox = page.locator('.graph-search-input');
  await searchBox.fill('Matter');
  await searchBox.press('Enter');
  await page.waitForTimeout(250);
  assert.equal(await page.getByLabel('API 名称', { exact: true }).inputValue(), 'Matter');
  assert.ok((await page.locator('.neighbor-chip').count()) >= 3, 'Matter should show linked neighbor chips');

  // Clear search so spotlight shows selected Matter + its 1-hop neighborhood cleanly
  await searchBox.fill('');
  await page.waitForTimeout(350);

  const screenshotDir = process.env.WORKBENCH_SCREENSHOT_DIR;
  if (screenshotDir) {
    mkdirSync(screenshotDir, { recursive: true });
    await page.screenshot({ path: join(screenshotDir, 'model-canvas-graph.png'), fullPage: false });
  }

  // Click neighbor chip to fly to Person
  await page.locator('.neighbor-chip', { hasText: '人物' }).first().click();
  await page.waitForTimeout(200);
  assert.equal(await page.getByLabel('API 名称', { exact: true }).inputValue(), 'Person');

  // Test layout mode switchers
  await page.getByRole('button', { name: '环形', exact: true }).click();
  assert.equal(await page.locator('.model-graph-canvas-host .graph-viewport').getAttribute('data-layout'), 'radial');
  await page.getByRole('button', { name: '分层', exact: true }).click();
  assert.equal(
    await page.locator('.model-graph-canvas-host .graph-viewport').getAttribute('data-layout'),
    'hierarchical',
  );
  await page.getByRole('button', { name: '力导向', exact: true }).click();
  assert.equal(await page.locator('.model-graph-canvas-host .graph-viewport').getAttribute('data-layout'), 'force');

  // Switch to 列表表单 and back to 网状图谱
  await page.getByRole('tab', { name: '列表表单', exact: true }).click();
  await page.locator('.model-tree').waitFor({ state: 'visible' });
  assert.equal(await page.locator('.model-graph-canvas-host canvas').count(), 0);
  await page.getByRole('tab', { name: '网状图谱', exact: true }).click();
  await modelCanvas.waitFor({ state: 'visible' });
  assert.equal(await page.locator('.model-graph-canvas-host svg').count(), 0);

  // === PART B: 「关系与模拟」Interactive Object Network Graph ===
  await page.locator('nav [data-page="graph"]').click();
  const relCanvas = page.locator('.relations-graph-canvas-host canvas.graph-canvas');
  await relCanvas.waitFor({ state: 'visible' });

  // Verify searchable object picker datalist is populated with human titles
  const optionCount = await page.locator('datalist option').count();
  assert.ok(optionCount >= 2, `Object picker datalist should list objects (got ${optionCount})`);

  // Expand to depth 3 so full connected subgraph renders
  await page.locator('.graph-query-toolbar select').nth(1).selectOption('3');
  await page.getByRole('button', { name: '展开关系', exact: true }).click();
  await page.waitForTimeout(350);

  // Zero SVG inside relations graph viewport
  assert.equal(
    await page.locator('.relations-graph-canvas-host svg').count(),
    0,
    'Relations graph viewport must have 0 <svg>',
  );
  await assertCanvasNonBlank('.relations-graph-canvas-host canvas.graph-canvas');

  // Verify full unwrapped long title renders cleanly in right-side inspector
  const graphInspector = page.locator('.relations-graph-layout .inspector-card');
  await graphInspector.locator('h2', { hasText: '陈思远' }).waitFor({ state: 'visible' });

  // Verify Chinese renderHints labels, expanded StructType grid, clickable relation chips, hidden backing key suppression,
  // subtype visibleWhenField pruning, and collapsed empty optional fields!
  await graphInspector.locator('dt', { hasText: '核心职责' }).waitFor({ state: 'visible' });
  await graphInspector.locator('.inspector-struct-grid', { hasText: '合约乘数' }).waitFor({ state: 'visible' });
  await graphInspector.locator('.inspector-struct-grid', { hasText: '1000' }).waitFor({ state: 'visible' });
  await graphInspector.locator('.inspector-struct-grid', { hasText: '结算币种' }).waitFor({ state: 'visible' });
  await graphInspector.locator('dd', { hasText: '9,007,199,254,740,993.00000001 USD' }).waitFor({ state: 'visible' });
  assert.equal(await graphInspector.locator('dt', { hasText: '底层外键' }).count(), 0, 'hidden backing *Ref must not render in properties');
  assert.equal(await graphInspector.locator('dt', { hasText: '预测专属字段' }).count(), 0, 'mismatching visibleWhenField subtype property must be pruned');
  assert.equal(await graphInspector.locator('dt', { hasText: 'name' }).count(), 0, 'titleProperty must not duplicate inside inspector-props');
  await graphInspector.locator('.graph-inspector-relations .inspector-ref-chip', { hasText: '林致远' }).waitFor({ state: 'visible' });
  await graphInspector.locator('.inspector-empty-fold summary', { hasText: '已折叠 1 项未填可选属性' }).waitFor({ state: 'visible' });

  // Test wheel zoom + drag pan interaction without errors
  const box = await relCanvas.boundingBox();
  assert.ok(box && box.width > 400 && box.height > 400);
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
  await page.mouse.wheel(0, -120);
  await page.waitForTimeout(100);
  await page.mouse.down();
  await page.mouse.move(box.x + box.width / 2 + 40, box.y + box.height / 2 + 25, { steps: 5 });
  await page.mouse.up();
  await page.getByRole('button', { name: '适应画布', exact: true }).click();
  await page.waitForTimeout(350);

  if (screenshotDir) {
    await page.screenshot({ path: join(screenshotDir, 'relations-canvas-graph.png'), fullPage: false });
  }

  // Verify calm inline truncation banner when explore_graph returns truncated: true
  await page.route('**/ontology/services/explore_graph', async (route) => {
    const response = await route.fetch();
    const json = await response.json();
    await route.fulfill({ response, json: { ...json, truncated: true } });
  });
  await page.getByRole('button', { name: '展开关系', exact: true }).click();
  await page.locator('.graph-truncate-banner').waitFor({ state: 'visible' });
  assert.ok(
    (await page.locator('.graph-truncate-banner').textContent())?.includes('已展示前') &&
      (await page.locator('.graph-truncate-banner').textContent())?.includes('可双击任意节点切换中心继续展开'),
  );
  await page.unroute('**/ontology/services/explore_graph');

  assert.deepEqual(pageErrors, [], `Unexpected page errors: ${pageErrors.join('; ')}`);
  assert.deepEqual(consoleErrors, [], `Unexpected console errors (${failedRequests.join(', ')}): ${consoleErrors.join('; ')}`);

  // === PART C: Stale-Build Dynamic Import Recovery ===
  await page.route('**/sql-studio.js', (route) => route.abort('failed'));
  await page.locator('nav [data-page="sqlStudio"]').click();
  await page.locator('.upgrade-banner').waitFor({ state: 'visible' });
  assert.ok(
    (await page.locator('.upgrade-banner').textContent())?.includes('工作台已升级到新版本，请刷新页面加载最新界面'),
  );
  await page.locator('.upgrade-banner').getByRole('button', { name: '刷新页面', exact: true }).waitFor({ state: 'visible' });
});

test('FOUNDRY_WORKBENCH_DEFAULT_ORGANIZATION auto-selects configured org while respecting explicit personal opt-out and single-org object_view fallback', async (t) => {
  const f = await fixture();
  t.after(f.close);

  const doc = canvasGraphOntology();
  const model = new Ontology(doc);
  const adminPrincipal = { owner: 'user:default-org-admin', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, adminPrincipal.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'edit_definition' as const },
    { resource: doc.id, permission: 'manage_definition' as const },
  ]);

  const metadata = new Metadata(f.db, doc.id);
  const capabilities = assembleRuntime(f.db, doc.functionTypes, new Map(), new Map());
  const published = await metadata.publish(doc, capabilities, await Access.load(f.db, adminPrincipal));

  const { Organizations } = await import('../packages/runtime/organizations.js');
  const orgs = new Organizations(f.db);
  const personalAccess = await Access.load(f.db, adminPrincipal);
  await orgs.create(personalAccess, { id: 'monday-ops', displayName: 'Monday Quantitative' });
  await personalAccess.refresh();

  const apps = new Applications(f.db);
  const orgAccess = personalAccess.forOrganization('monday-ops');
  await apps.saveView(orgAccess, published, {
    type: 'Person',
    title: '组织级定制人物视图',
    properties: ['role', 'optionalBio'],
    links: ['ownsMatters'],
    actions: [],
    revision: 0,
  });

  // In personal scope with 0 personal views and 1 active org membership, view() falls back to org view with revision 0
  const fallbackView = await apps.view(await Access.load(f.db, adminPrincipal), published, 'Person');
  assert.equal(fallbackView.title, '组织级定制人物视图');
  assert.deepEqual(fallbackView.properties, ['role', 'optionalBio']);
  assert.equal(fallbackView.revision, 0);

  // Personal scope can still save its own override cleanly at revision 0 -> 1 without conflicting with org view
  const savedPersonal = await apps.saveView(await Access.load(f.db, adminPrincipal), published, {
    ...fallbackView,
    title: '个人覆盖人物视图',
  });
  assert.equal(savedPersonal.revision, 1);

  const devToken = 'default-org-workbench-dev-token-0123456789abcdef';
  const server = createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));
  const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    PUBLIC_URL: origin,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: devToken,
    FOUNDRY_WORKBENCH_DEFAULT_ORGANIZATION: 'monday-ops',
  });

  const host = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: (value) => value },
    doc.id,
    async (presented) => {
      if (presented === devToken) return adminPrincipal;
      throw new Error('Invalid token');
    },
  );
  server.on('request', host.app);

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
  page.setDefaultTimeout(10000);

  await page.goto(`${origin}/workbench/`);
  await page.locator('#welcome-connect').click();
  await page.locator('#login input[type=password]').fill(devToken);
  await page.locator('#login').getByRole('button', { name: '连接', exact: true }).click();
  await page.locator('#login').waitFor({ state: 'hidden' });

  // Fresh login automatically boots into the configured default organization ('monday-ops')
  await page.waitForFunction(() => {
    const el = document.querySelector('#organization-scope') as HTMLSelectElement | null;
    return el?.value === 'monday-ops';
  });
  assert.equal(await page.locator('#organization-scope').inputValue(), 'monday-ops');

  // Explicit user switch back to 个人私有空间 ('') is remembered across reloads within the session
  await page.locator('#organization-scope').selectOption('');
  assert.equal(await page.locator('#organization-scope').inputValue(), '');
  await page.reload();
  await page.locator('#connection').waitFor({ state: 'visible' });
  await page.locator('#organization-scope').waitFor({ state: 'visible' });
  assert.equal(await page.locator('#organization-scope').inputValue(), '');
  await context.close();
});
