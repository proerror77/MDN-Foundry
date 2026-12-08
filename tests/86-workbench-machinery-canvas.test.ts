import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdirSync, readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { join } from 'node:path';
import { test } from 'node:test';
import { chromium } from 'playwright-core';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { Ontology } from '../packages/ontology/model.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { fixture } from './platform-fixture.js';

function dealStageAction(apiName: string, description: string, targetStage: string) {
  return {
    apiName,
    description,
    parameters: {
      type: 'object' as const,
      properties: {
        deal: {
          type: 'object' as const,
          properties: { type: { type: 'string' as const }, id: { type: 'string' as const } },
          required: ['type', 'id'],
        },
      },
      required: ['deal'],
      additionalProperties: false,
    },
    objectParameters: { deal: 'Deal' },
    submissionCriteria: [],
    rules: [
      {
        op: 'editObject' as const,
        object: { parameter: 'deal' },
        expectedRevision: { literal: 1 },
        properties: { stage: { literal: targetStage } },
      },
    ],
    result: { type: 'Deal', id: { parameter: 'deal', path: ['id'] } },
  };
}

function machineryCanvasOntology(): OntologyDocument {
  const doc: OntologyDocument = {
    id: 'MachineryCanvasLab',
    version: '1',
    interfaceTypes: [],
    functionTypes: [],
    dataSources: [],
    actionTypes: [
      dealStageAction('QualifyDeal', '完成商机资质评估', 'qualified'),
      dealStageAction('SendProposal', '提交正式方案与报价', 'proposal'),
      dealStageAction('StartNegotiation', '进入商务谈判阶段', 'negotiation'),
      dealStageAction('WinDeal', '赢单签约归档', 'closed_won'),
      dealStageAction('LoseDeal', '输单归档复盘', 'closed_lost'),
    ],
    objectTypes: [
      {
        apiName: 'Deal',
        displayName: '企业商机流程',
        description: '大客户商机推进与 SLA 监控对象',
        primaryKey: 'id',
        titleProperty: 'title',
        interfaces: {},
        properties: {
          id: { description: '标识', required: true, schema: { type: 'string' } },
          title: { description: '商机名称', required: true, schema: { type: 'string' } },
          stage: {
            description: '当前推进阶段',
            required: true,
            schema: {
              type: 'string',
              enum: ['lead', 'qualified', 'proposal', 'negotiation', 'closed_won', 'closed_lost'],
            },
          },
          amount: { description: '商机金额 (USD)', required: true, schema: { type: 'number' } },
        },
      },
    ],
    linkTypes: [],
  };
  addProcessLogs(doc, [{ type: 'Deal', property: 'stage' }]);
  const logType = doc.objectTypes.find((type) => type.apiName === 'DealStageLog')!;
  logType.machinery = {
    states: [
      { name: 'lead', dwellSeconds: 86400 },
      { name: 'qualified', dwellSeconds: 259200 },
      { name: 'proposal', dwellSeconds: 86400 },
      { name: 'negotiation', dwellSeconds: 604800 },
      { name: 'closed_won', terminal: true },
      { name: 'closed_lost', terminal: true },
    ],
    transitions: [
      { from: null, to: 'lead' },
      { from: 'lead', to: 'qualified', action: 'QualifyDeal', execution: { subject: 'deal' } },
      { from: 'qualified', to: 'proposal', action: 'SendProposal', execution: { subject: 'deal' } },
      { from: 'proposal', to: 'negotiation', action: 'StartNegotiation', execution: { subject: 'deal' } },
      { from: 'negotiation', to: 'closed_won', action: 'WinDeal', execution: { subject: 'deal' } },
      { from: 'negotiation', to: 'closed_lost', action: 'LoseDeal', execution: { subject: 'deal' } },
    ],
    metrics: {
      node: {
        label: '金额',
        aggregation: { op: 'sum', property: 'amount' },
        unit: '$',
        decimals: 0,
      },
    },
  };
  return doc;
}

test('machinery.js contains zero SVG creation or <svg> markup and imports createCanvasGraph', async () => {
  const machineryPath = join(process.cwd(), 'apps/ontology-workbench/machinery.js');
  const canvasPath = join(process.cwd(), 'apps/ontology-workbench/graph-canvas.js');
  const machinerySource = readFileSync(machineryPath, 'utf8');
  const canvasSource = readFileSync(canvasPath, 'utf8');

  assert.equal(machinerySource.includes('http://www.w3.org/2000/svg'), false, 'machinery.js must not reference SVG namespace');
  assert.equal(/<svg\b/i.test(machinerySource), false, 'machinery.js must not contain <svg markup');
  assert.equal(/\bcreateElementNS\b/.test(machinerySource), false, 'machinery.js must not call createElementNS');
  assert.equal(/\binnerHTML\b/.test(machinerySource), false, 'machinery.js must not use innerHTML');
  assert.match(machinerySource, /createCanvasGraph/, 'machinery.js must reuse createCanvasGraph from graph-canvas.js');

  assert.equal(canvasSource.includes('http://www.w3.org/2000/svg'), false, 'graph-canvas.js must contain zero SVG namespace');
  assert.equal(/<svg\b/i.test(canvasSource), false, 'graph-canvas.js must contain zero <svg markup');
  assert.equal(/\binnerHTML\b/.test(canvasSource), false, 'graph-canvas.js must contain zero innerHTML');

  const mod = await import(canvasPath);
  assert.equal(typeof mod.createCanvasGraph, 'function');
  assert.equal(typeof mod.createGraphCanvas, 'function');
});

test('Workbench Chrome E2E: Zero-SVG Canvas Machinery Process Graph with SLA breaches, deviations, metrics, and interactive inspection', async (t) => {
  const f = await fixture();
  let server: ReturnType<typeof createServer> | undefined;
  let browser: Awaited<ReturnType<typeof chromium.launch>> | undefined;
  t.after(async () => {
    await browser?.close();
    server?.closeAllConnections?.();
    if (server?.listening) {
      await new Promise<void>((resolve) => server!.close(() => resolve()));
    }
    await f.close();
  });

  const doc = machineryCanvasOntology();
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(f.db, doc.functionTypes, new Map(), new Map());
  const meta = new Metadata(f.db, doc.id);
  const admin = { owner: 'user:machinery-admin', scopes: ['ontology:read', 'ontology:write', 'tasks:read'] };
  await setGrants(f.db, admin.owner, [
    ...businessGrants(modelDef),
    { resource: doc.id, permission: 'edit_definition' as const },
    { resource: doc.id, permission: 'manage_definition' as const },
  ]);
  const access = await Access.load(f.db, admin);
  const published = await meta.publish(doc, capabilities, access);
  const objects = new Objects(f.db, published, access);

  // Seed conforming deals, SLA-breaching deals in proposal ($800k total), skip deviation, and rework deviation
  await objects.create({ type: 'Deal', id: 'deal-alpha' }, { id: 'deal-alpha', title: '华东金融云平台', stage: 'lead', amount: 450000 });
  await objects.edit({ type: 'Deal', id: 'deal-alpha' }, 1, { stage: 'qualified' });
  await objects.edit({ type: 'Deal', id: 'deal-alpha' }, 2, { stage: 'proposal' });
  await objects.edit({ type: 'Deal', id: 'deal-alpha' }, 3, { stage: 'negotiation' });
  await objects.edit({ type: 'Deal', id: 'deal-alpha' }, 4, { stage: 'closed_won' });

  await objects.create({ type: 'Deal', id: 'deal-beta' }, { id: 'deal-beta', title: '智能制造供应链中台', stage: 'lead', amount: 350000 });
  await objects.edit({ type: 'Deal', id: 'deal-beta' }, 1, { stage: 'qualified' });
  await objects.edit({ type: 'Deal', id: 'deal-beta' }, 2, { stage: 'proposal' });

  await objects.create({ type: 'Deal', id: 'deal-gamma' }, { id: 'deal-gamma', title: '跨境结算风控本体', stage: 'lead', amount: 450000 });
  await objects.edit({ type: 'Deal', id: 'deal-gamma' }, 1, { stage: 'qualified' });
  await objects.edit({ type: 'Deal', id: 'deal-gamma' }, 2, { stage: 'proposal' });

  await objects.create({ type: 'Deal', id: 'deal-delta' }, { id: 'deal-delta', title: '能源调度自动化协同', stage: 'lead', amount: 220000 });
  await objects.edit({ type: 'Deal', id: 'deal-delta' }, 1, { stage: 'qualified' });
  await objects.edit({ type: 'Deal', id: 'deal-delta' }, 2, { stage: 'proposal' });
  await objects.edit({ type: 'Deal', id: 'deal-delta' }, 3, { stage: 'negotiation' });

  // Deviation 1: skip qualified (lead -> proposal directly)
  await objects.create({ type: 'Deal', id: 'deal-skip' }, { id: 'deal-skip', title: '快速直签试点项目', stage: 'lead', amount: 180000 });
  await objects.edit({ type: 'Deal', id: 'deal-skip' }, 1, { stage: 'proposal' });

  // Deviation 2: rework loop (proposal -> qualified)
  await objects.create({ type: 'Deal', id: 'deal-rework' }, { id: 'deal-rework', title: '政企数据治理回退单', stage: 'lead', amount: 140000 });
  await objects.edit({ type: 'Deal', id: 'deal-rework' }, 1, { stage: 'qualified' });
  await objects.edit({ type: 'Deal', id: 'deal-rework' }, 2, { stage: 'proposal' });
  await objects.edit({ type: 'Deal', id: 'deal-rework' }, 3, { stage: 'qualified' });

  // Backdate edit_history timestamps so proposal dwell times cleanly exceed the 24h SLA (86400s)
  const now = Date.now();
  const hoursAgo = (hours: number) => new Date(now - hours * 3600_000).toISOString();
  const logs = await objects.query({ type: 'DealStageLog' });
  const scheduleByCase: Record<string, number[]> = {
    'deal-alpha': [96, 84, 72, 48, 24],
    'deal-beta': [72, 60, 38], // dwelling in proposal for 38h (> 24h SLA -> breach!)
    'deal-gamma': [66, 54, 30], // dwelling in proposal for 30h (> 24h SLA -> breach!)
    'deal-delta': [60, 48, 36, 12],
    'deal-skip': [20, 10],
    'deal-rework': [50, 42, 32, 8],
  };
  for (const [caseId, offsets] of Object.entries(scheduleByCase)) {
    const caseLogs = logs.items
      .filter((entry) => entry.properties.processId === caseId)
      .sort((a, b) => Number(a.properties.sequence) - Number(b.properties.sequence));
    for (const [idx, entry] of caseLogs.entries()) {
      const h = offsets[idx];
      if (h !== undefined) {
        await f.db.query(`UPDATE ${f.db.schema}.edit_history SET happened_at=$1 WHERE sequence=$2`, [
          hoursAgo(h),
          entry.properties.sequence,
        ]);
      }
    }
  }

  const token = 'tok-machinery-canvas-'.repeat(2);
  server = createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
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

  const chromeEnv = process.env.WORKBENCH_CHROME;
  const executablePath = chromeEnv && chromeEnv !== '1' && chromeEnv !== 'true' ? chromeEnv : undefined;
  try {
    browser = await chromium.launch({
      executablePath,
      headless: true,
    });
  } catch (err) {
    if (!chromeEnv) {
      t.skip(`Chromium unavailable without WORKBENCH_CHROME: ${(err as Error).message}`);
      return;
    }
    throw err;
  }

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

  // Open 「流程运行」(Machinery) and launch Process Analysis
  await page.locator('nav [data-page="processes"]').click();
  await page.getByRole('button', { name: '打开流程分析', exact: true }).click();

  const graphShell = page.locator('.machinery-canvas-shell');
  const graphHost = page.locator('.machinery-canvas-host');
  const canvas = graphHost.locator('canvas.graph-canvas');
  await canvas.waitFor({ state: 'visible' });
  await page.waitForTimeout(300);

  // 1. ZERO <svg> elements anywhere inside the Machinery process graph container!
  assert.equal(await graphShell.locator('svg').count(), 0, 'Machinery process graph shell must have 0 <svg> elements');
  assert.equal(await graphHost.locator('svg').count(), 0, 'Machinery canvas host must have 0 <svg> elements');

  // 2. Verify non-blank HiDPI <canvas> with distinct visual accents (teal conforming, red SLA breach/deviation, green terminal)
  const canvasMetrics = await canvas.evaluate((el) => {
    const c = el as HTMLCanvasElement;
    const rect = c.getBoundingClientRect();
    const ctx = c.getContext('2d');
    if (!ctx || c.width === 0 || c.height === 0) {
      return { width: rect.width, height: rect.height, nonBg: 0, colors: 0, hasRedAccent: false, hasTealAccent: false };
    }
    const data = ctx.getImageData(0, 0, c.width, c.height).data;
    const colors = new Set<string>();
    let nonBg = 0;
    let hasRedAccent = false;
    let hasTealAccent = false;
    for (let i = 0; i < data.length; i += 4 * 12) {
      const r = data[i] ?? 0;
      const g = data[i + 1] ?? 0;
      const b = data[i + 2] ?? 0;
      const a = data[i + 3] ?? 0;
      if (a === 0) continue;
      if (Math.abs(r - 248) > 8 || Math.abs(g - 250) > 8 || Math.abs(b - 252) > 8) {
        nonBg++;
        if (colors.size < 96) colors.add(`${r >> 3},${g >> 3},${b >> 3}`);
        if (r > 180 && g < 90 && b < 90) hasRedAccent = true;
        if (r < 45 && g > 85 && b > 75) hasTealAccent = true;
      }
    }
    return { width: rect.width, height: rect.height, nonBg, colors: colors.size, hasRedAccent, hasTealAccent };
  });
  assert.ok(canvasMetrics.width > 400, `Canvas width ${canvasMetrics.width} should be > 400`);
  assert.ok(canvasMetrics.height >= 400, `Canvas height ${canvasMetrics.height} should be >= 400`);
  assert.ok(canvasMetrics.nonBg > 200, `Canvas must render non-blank graphics (nonBg=${canvasMetrics.nonBg})`);
  assert.ok(canvasMetrics.colors >= 6, `Canvas must render rich distinct UI colors (got ${canvasMetrics.colors})`);
  assert.equal(canvasMetrics.hasRedAccent, true, 'Canvas should highlight SLA breaches and deviation edges in red');
  assert.equal(canvasMetrics.hasTealAccent, true, 'Canvas should highlight conforming transitions in deep teal');

  // 3. Verify default layout is hierarchical and summary pills report deviations + SLA breaches
  const viewportEl = graphHost.locator('.graph-viewport');
  assert.equal(await viewportEl.getAttribute('data-layout'), 'hierarchical');
  const initialEdgeCount = Number(await viewportEl.getAttribute('data-edge-count'));
  assert.ok(initialEdgeCount >= 6, `Expected observed transitions on canvas (got ${initialEdgeCount})`);
  await graphShell.locator('.machinery-canvas-toolbar').getByText('偏离', { exact: false }).first().waitFor();
  await graphShell.locator('.machinery-canvas-toolbar').getByText('SLA 超标', { exact: false }).first().waitFor();

  // 4. Toggle 「显示未触发参考边」 pill -> reveals unused expectedOnly transition (negotiation -> closed_lost)
  const unusedBtn = graphShell.getByRole('button', { name: /显示未触发参考边/ });
  assert.equal(await unusedBtn.getAttribute('aria-pressed'), 'false');
  await unusedBtn.click();
  await page.waitForTimeout(200);
  assert.equal(await unusedBtn.getAttribute('aria-pressed'), 'true');
  const expandedEdgeCount = Number(await viewportEl.getAttribute('data-edge-count'));
  assert.equal(expandedEdgeCount, initialEdgeCount + 1, 'Toggling unused reference edges should add negotiation -> closed_lost');

  // 5. Click state node (proposal) via inspector/overview to inspect SLA breach, P50/P95, metric, cases, and machinery_next_actions
  await page.locator('.machinery-canvas-inspector').getByRole('button', { name: /proposal/ }).first().click();
  await page.waitForTimeout(350);
  const inspectorText = (await page.locator('.machinery-canvas-inspector').textContent()) ?? '';
  assert.match(inspectorText, /proposal/, 'Inspector should display selected state proposal');
  assert.match(inspectorText, /24h/, 'Inspector should format 86400s SLA threshold as 24h');
  assert.match(inspectorText, /SLA 超标/, 'Inspector should display SLA breach badge');
  assert.match(inspectorText, /历史 P95/, 'Inspector should display P95 dwell duration');
  assert.match(inspectorText, /\$800,000/, 'Inspector should display aggregated node metric ($800,000)');
  assert.equal(/\bfalse\b/.test(inspectorText), false, 'Inspector must not render stray boolean false text');
  assert.match(inspectorText, /StartNegotiation/, 'Inspector should surface live machinery_next_actions for active proposal deals');
  assert.match(inspectorText, /deal-beta|deal-gamma/, 'Inspector should list active cases currently in proposal');

  // Verify breakdown table rows below are highlighted for the selected state
  const highlightedRows = await page.locator('tbody tr.machinery-canvas-row-match').count();
  assert.ok(highlightedRows >= 2, `Expected matching rows in bottleneck/dwell/cases tables (got ${highlightedRows})`);

  // Capture crisp 1440x900 desktop screenshot of the Canvas Machinery Process Graph with SLA breach, deviations, metrics, and inspector
  const screenshotDir = process.env.WORKBENCH_SCREENSHOT_DIR;
  if (screenshotDir) {
    mkdirSync(screenshotDir, { recursive: true });
    await graphShell.scrollIntoViewIfNeeded();
    await page.waitForTimeout(250);
    await page.screenshot({ path: join(screenshotDir, 'machinery-canvas-graph.png'), fullPage: false });
  }

  // 6. Click a deviation transition edge from inspector -> verify transition inspector shows observed count & deviation status
  await page.locator('.machinery-canvas-inspector').getByRole('button', { name: /lead → proposal/ }).first().click();
  await page.waitForTimeout(250);
  const edgeInspectorText = (await page.locator('.machinery-canvas-inspector').textContent()) ?? '';
  assert.match(edgeInspectorText, /偏离 \/ 未定义/, 'Edge inspector should flag unexpected lead -> proposal transition as deviation');
  assert.match(edgeInspectorText, /1 次/, 'Edge inspector should show observed count');

  // 7. Toggle layout switchers: 力导向 -> 环形 -> 分层 without errors
  await graphShell.getByRole('button', { name: '力导向', exact: true }).click();
  assert.equal(await viewportEl.getAttribute('data-layout'), 'force');
  await page.waitForTimeout(180);
  await graphShell.getByRole('button', { name: '环形', exact: true }).click();
  assert.equal(await viewportEl.getAttribute('data-layout'), 'radial');
  await page.waitForTimeout(180);
  await graphShell.getByRole('button', { name: '分层', exact: true }).click();
  assert.equal(await viewportEl.getAttribute('data-layout'), 'hierarchical');
  await page.waitForTimeout(180);

  // 8. Wheel zoom + fit-to-view interaction
  const box = await canvas.boundingBox();
  assert.ok(box && box.width > 400 && box.height >= 400);
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
  await page.mouse.wheel(0, -100);
  await page.waitForTimeout(100);
  await graphHost.getByRole('button', { name: '适应画布', exact: true }).click();
  await page.waitForTimeout(200);

  // 9. Verify existing Machinery controls remain intact (view switcher, author modal, rule button, reviews panel)
  await page.getByRole('button', { name: '历史停留', exact: true }).click();
  await page.locator('.machinery-canvas-host canvas.graph-canvas').waitFor({ state: 'visible' });
  assert.equal(await page.locator('.machinery-canvas-shell svg').count(), 0);
  await page.getByRole('button', { name: '编辑流程模型', exact: true }).waitFor({ state: 'visible' });
  await page.getByRole('button', { name: '配置状态规则', exact: true }).waitFor({ state: 'visible' });
  await page.getByRole('button', { name: '配置复盘', exact: true }).waitFor({ state: 'visible' });

  assert.deepEqual(pageErrors, [], `Unexpected page errors: ${pageErrors.join('; ')}`);
  assert.deepEqual(consoleErrors, [], `Unexpected console errors (${failedRequests.join(', ')}): ${consoleErrors.join('; ')}`);
});
