import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdirSync, readFileSync } from 'node:fs';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import express from 'express';
import { chromium } from 'playwright-core';
import { createHostApp } from '../apps/gateway/host.js';
import { mountOntologyWorkbench, WORKBENCH_MODULES } from '../apps/gateway/ontology-workbench.js';
import { readConfig } from '../packages/core/config.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { PipelineSyncScheduler } from '../packages/runtime/pipeline-sync.js';
import { pipelineDefinitionBodySchema, Pipelines } from '../packages/runtime/pipelines.js';
import { fixture } from './platform-fixture.js';
import { workbenchBrowser } from './workbench-browser.js';

function pipelineBuilderOntology(): OntologyDocument {
  return {
    id: 'PipelineBuilderLab',
    version: '1',
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [
      {
        apiName: 'ReadOrderPipeline',
        description: 'Synthetic order feed',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'OrderSource',
      },
      {
        apiName: 'EnrichOrderScore',
        description: 'WASM row enrichment helper',
        parameters: { type: 'object' },
        returns: { type: 'object' },
      },
    ],
    objectTypes: [
      {
        apiName: 'SalesOrder',
        displayName: '销售订单',
        description: 'Multi-source transformed sales order',
        primaryKey: 'orderId',
        titleProperty: 'customerName',
        interfaces: {},
        properties: {
          orderId: { description: '订单号', required: true, schema: { type: 'string' } },
          customerName: { description: '客户名称', required: true, schema: { type: 'string' } },
          tier: { description: '客户等级', required: false, schema: { type: 'string' } },
          status: { description: '订单状态', required: true, schema: { type: 'string' } },
          amount: { description: '订单金额', required: true, schema: { type: 'number' } },
        },
      },
    ],
    dataSources: [
      {
        apiName: 'SalesOrderFeed',
        objectType: 'SalesOrder',
        function: 'ReadOrderPipeline',
        properties: {
          orderId: 'orderId',
          customerName: 'customerName',
          tier: 'tier',
          status: 'status',
          amount: 'amount',
        },
      },
    ],
  };
}

test('Workbench gateway registers and serves pipeline-builder.js with zero SVG and zero DOM-markup injection', async (t) => {
  assert.ok(WORKBENCH_MODULES.includes('pipeline-builder.js'), 'WORKBENCH_MODULES must register pipeline-builder.js');

  const app = express();
  const config = readConfig({
    DATABASE_URL: 'postgresql://postgres:postgres@127.0.0.1:5432/postgres',
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: 'dev-pb-token-'.repeat(3),
  });
  mountOntologyWorkbench(
    app,
    config,
    async () => ({ owner: 'user:pb', scopes: ['ontology:read', 'ontology:write'] }),
    'PipelineBuilderLab',
  );
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const html = await fetch(`${baseUrl}/workbench/`).then((r) => r.text());
  const match = html.match(/src="(\/workbench\/build\/[^/]+)\/core\.js"/);
  assert.ok(match, 'HTML should include versioned build root');
  const buildRoot = match[1];

  const versionedRes = await fetch(`${baseUrl}${buildRoot}/pipeline-builder.js`);
  assert.equal(versionedRes.status, 200);
  assert.equal(versionedRes.headers.get('cache-control'), 'public, max-age=31536000, immutable');
  const source = await versionedRes.text();
  const onDisk = join(process.cwd(), 'apps/ontology-workbench/pipeline-builder.js');
  assert.equal(source, readFileSync(onDisk, 'utf8'));
  assert.equal(source.includes('<svg'), false, 'pipeline-builder.js must contain zero <svg>');
  assert.equal(/\binnerHTML\b/.test(source), false, 'pipeline-builder.js must contain zero innerHTML');

  const mod = await import(onDisk);
  assert.equal(typeof mod.renderPipelineBuilder, 'function');
  assert.equal(typeof mod.buildPipelineDagModel, 'function');
  assert.equal(typeof mod.cleanDefinitionForSubmission, 'function');
});

test('pipeline-builder pure helpers support all 7 transform steps, all 7 expectations, multi-input join DAG edges, and lineage', async () => {
  const onDisk = join(process.cwd(), 'apps/ontology-workbench/pipeline-builder.js');
  const mod = await import(onDisk);

  assert.equal(mod.STEP_KINDS.length, 7);
  assert.equal(mod.EXPECTATION_KINDS.length, 7);

  const ctx = {
    primaryKey: 'orderId',
    targetFields: ['orderId', 'customerName', 'tier', 'status', 'amount'],
    inputs: [
      { alias: 'orders', connectionName: 'orders-csv' },
      { alias: 'accounts', connectionName: 'accounts-csv' },
    ],
    primaryInput: 'orders',
    functions: ['EnrichOrderScore'],
  };

  const steps: Record<string, unknown>[] = [];
  for (const kind of mod.STEP_KINDS) {
    steps.push(mod.createDefaultStep(kind, steps, ctx));
  }
  const expectations: Record<string, unknown>[] = [];
  for (const kind of mod.EXPECTATION_KINDS) {
    expectations.push(mod.createDefaultExpectation(kind, expectations, ctx));
  }

  const rawDef = {
    fullSyncBehavior: 'upsert',
    primaryInput: 'orders',
    inputs: ctx.inputs,
    steps,
    expectations,
  };
  const cleaned = mod.cleanDefinitionForSubmission(rawDef);
  const parsed = pipelineDefinitionBodySchema.parse(cleaned);
  assert.equal(parsed.steps.length, 7);
  assert.equal(parsed.expectations.length, 7);

  const dag = mod.buildPipelineDagModel(
    { name: 'full-etl', version: '1.0.0', targetDatasource: 'SalesOrderFeed', definition: parsed },
    {
      connections: [
        { name: 'orders-csv', kind: 'file_csv' },
        { name: 'accounts-csv', kind: 'file_csv' },
      ],
      dataSources: pipelineBuilderOntology().dataSources,
      previewResult: {
        inputRows: 6,
        emittedRows: 3,
        mergedRows: 1,
        droppedRows: 1,
        quarantinedRows: 1,
        aborted: false,
        expectationReport: [{ name: 'primary-key-1', kind: 'primary_key', passed: false, failedCount: 1, onFailure: 'quarantine_row' }],
      },
    },
  );

  // 2 inputs + 7 transform steps + 1 expectations gate + 1 target = 11 nodes
  assert.equal(dag.nodes.length, 11);
  // Must have dashed multi-input edge from secondary input 'input:accounts' into the join step
  const joinStep = parsed.steps.find((s) => s.kind === 'join')!;
  const joinEdge = dag.edges.find((e: { source: string; target: string }) => e.source === 'input:accounts' && e.target === `step:${joinStep.id}`);
  assert.ok(joinEdge, 'DAG must visually connect secondary input alias node into join step');
  assert.equal(joinEdge.dashed, true);

  // Expectations node overlays live row conservation metric
  const expNode = dag.nodes.find((n: { id: string }) => n.id === 'expectations');
  assert.ok(expNode.metric.includes('输入 6 行 → 输出 3 行 · 隔离 1 行'));

  // Static field lineage highlights target, expectations, map_fields, and primary input
  const lin = mod.computeStaticFieldLineage(
    { definition: parsed },
    pipelineBuilderOntology().dataSources[0],
    'orderId',
  );
  assert.ok(lin.highlightedNodeIds.has('target'));
  assert.ok(lin.highlightedNodeIds.has('input:orders'));
});

test('Playwright E2E: Visual Pipeline Builder renders zero-SVG HiDPI Canvas DAG, edits transform steps, runs dry-run preview & quarantine tray with 0 errors', async (t) => {
  const f = await fixture();
  const resources = workbenchBrowser(t, f.close);

  const doc = pipelineBuilderOntology();
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([
      ['ReadOrderPipeline', async () => ({})],
      ['EnrichOrderScore', async () => ({})],
    ]),
    new Map([
      ['SalesOrderFeed', { async assertCurrent() {}, async apply() { throw new Error('Unexpected direct source write'); } }],
    ]),
  );

  const meta = new Metadata(f.db, doc.id);
  const principal = { owner: 'user:pb-admin', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, principal.owner, [
    ...businessGrants(modelDef),
    { resource: resource(doc.id, 'datasource', 'SalesOrderFeed'), permission: 'ingest_source' as const },
    { resource: doc.id, permission: 'edit_definition' as const },
    { resource: doc.id, permission: 'manage_definition' as const },
  ]);
  const access = await Access.load(f.db, principal);
  const published = await meta.publish(doc, capabilities, access);

  const rootDir = await mkdtemp(join(tmpdir(), 'foundry-pb-e2e-'));
  t.after(() => rm(rootDir, { recursive: true, force: true }));
  const snapshotDir = join(rootDir, 'snapshots');
  const dataDir = join(rootDir, 'data');
  mkdirSync(dataDir, { recursive: true });

  const ordersCsvPath = join(dataDir, 'orders.csv');
  await writeFile(
    ordersCsvPath,
    [
      'raw_order_id,raw_customer,acct_code,order_status,order_amount',
      'ORD-1001, 星河精密 ,ACC-01,confirmed,18500',
      'ORD-1001,星河精密重复,ACC-01,confirmed,18500',
      'ORD-1002, 深蓝智造 ,ACC-02,confirmed,9600',
      'ORD-1003, 晨光能源 ,ACC-01,pending,4200',
      'ORD-1004, 微单测试 ,ACC-02,confirmed,250',
      'ORD-BAD, 异常状态订单 ,ACC-01,invalid_state,2800',
    ].join('\n') + '\n',
  );

  const accountsCsvPath = join(dataDir, 'accounts.csv');
  await writeFile(
    accountsCsvPath,
    [
      'acct_code,tier_label',
      'ACC-01,Enterprise',
      'ACC-02,Growth',
    ].join('\n') + '\n',
  );

  const connOpts = {
    snapshotStorageRoot: snapshotDir,
    allowedInputRoots: [dataDir],
  };

  const connections = new DataConnections(f.db, connOpts);
  const snapshots = new InputSnapshots(f.db, connOpts);
  const pipelines = new Pipelines(f.db, connOpts);
  const scheduler = new PipelineSyncScheduler(f.db, connOpts);

  await connections.register(access, published, {
    name: 'orders-source',
    kind: 'file_csv',
    datasource: 'SalesOrderFeed',
    config: { path: ordersCsvPath, delimiter: ',', hasHeader: true },
  });
  await connections.register(access, published, {
    name: 'accounts-lookup',
    kind: 'file_csv',
    datasource: 'SalesOrderFeed',
    config: { path: accountsCsvPath, delimiter: ',', hasHeader: true },
  });

  const ordersSnap = await snapshots.capture(access, published, { connectionName: 'orders-source' });
  const accountsSnap = await snapshots.capture(access, published, { connectionName: 'accounts-lookup' });

  const registeredPipe = await pipelines.register(access, published, {
    name: 'sales-orders-etl',
    version: '1.0.0',
    targetDatasource: 'SalesOrderFeed',
    definition: {
      fullSyncBehavior: 'upsert',
      primaryInput: 'orders',
      inputs: [
        { alias: 'orders', connectionName: 'orders-source' },
        { alias: 'accounts', connectionName: 'accounts-lookup' },
      ],
      steps: [
        {
          id: 'join_tier',
          kind: 'join',
          rightInput: 'accounts',
          leftKey: 'acct_code',
          rightKey: 'acct_code',
          joinType: 'left',
          selectRight: { tier_label: 'tier' },
          dropReason: 'join_unmatched',
        },
        {
          id: 'map_order_fields',
          kind: 'map_fields',
          dropUnmapped: true,
          mappings: [
            { targetField: 'orderId', sourceField: 'raw_order_id', trim: true, cast: 'string', omitEmpty: false },
            { targetField: 'customerName', sourceField: 'raw_customer', trim: true, unicodeNfc: true, cast: 'string', omitEmpty: false },
            { targetField: 'tier', sourceField: 'tier', defaultValue: 'Standard', cast: 'string', omitEmpty: false },
            { targetField: 'status', sourceField: 'order_status', trim: true, lowercase: true, cast: 'string', omitEmpty: false },
            { targetField: 'amount', sourceField: 'order_amount', trim: true, cast: 'number', omitEmpty: false },
          ],
        },
        {
          id: 'dedup_order_id',
          kind: 'deduplicate',
          keys: ['orderId'],
          onDuplicate: 'merge_into_winner',
          reason: 'order_pk_dedup',
        },
      ],
      expectations: [
        { name: 'pk-order-id', kind: 'primary_key', field: 'orderId', onFailure: 'quarantine_row' },
        { name: 'valid-status-enum', kind: 'enum_in', field: 'status', values: ['confirmed', 'pending'], onFailure: 'quarantine_row' },
        { name: 'positive-amount', kind: 'range', field: 'amount', min: 0, onFailure: 'quarantine_row' },
      ],
    },
  });

  await scheduler.configure(access, published, {
    pipelineId: registeredPipe.id,
    intervalSeconds: 300,
    mode: 'incremental',
    enabled: true,
    startImmediately: false,
  });

  // Execute one initial build so persisted lineage edges exist for trace_property_lineage
  await pipelines.run(access, published, {
    pipelineId: registeredPipe.id,
    inputSnapshots: { orders: ordersSnap.id, accounts: accountsSnap.id },
    mode: 'full',
  });

  const token = 'pb-e2e-token-'.repeat(4);
  const server = createServer().listen(0, '127.0.0.1');
  resources.server = server;
  await once(server, 'listening');
  const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    PUBLIC_URL: origin,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: token,
  });
  const host = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: (value) => value },
    doc.id,
    async (supplied) => {
      if (supplied !== token) throw new Error('Invalid token');
      return principal;
    },
    undefined,
    { dataConnections: connOpts },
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
  resources.browser = browser;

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

  // Navigate to 数据管道
  await page.locator('nav [data-page="pipelines"]').click();
  await page.getByRole('heading', { name: 'D1 数据连接、管道与隔离行' }).waitFor();
  await page.getByRole('tab', { name: '管道总览', exact: true }).waitFor();
  await page.getByRole('tab', { name: '可视化编排器 (Pipeline Builder)', exact: true }).waitFor();

  // Open Visual Pipeline Builder on existing multi-step pipeline via 「可视化编辑」
  await page.getByRole('button', { name: '可视化编辑', exact: true }).first().click();
  const canvasHost = page.locator('[data-testid="pb-dag-canvas-host"]');
  const dagCanvas = canvasHost.locator('canvas.graph-canvas');
  await dagCanvas.waitFor({ state: 'visible' });
  await page.waitForTimeout(250);

  // 1. Assert ZERO <svg> elements inside the DAG viewport & non-blank HiDPI canvas
  assert.equal(await canvasHost.locator('svg').count(), 0, 'DAG canvas viewport must have 0 <svg> elements');
  const canvasCheck = await dagCanvas.evaluate((el) => {
    const c = el as HTMLCanvasElement;
    const rect = c.getBoundingClientRect();
    const ctx2d = c.getContext('2d');
    if (!ctx2d || c.width === 0 || c.height === 0) return { width: 0, height: 0, nonBg: 0, colors: 0 };
    const data = ctx2d.getImageData(0, 0, c.width, c.height).data;
    let nonBg = 0;
    const colors = new Set<string>();
    for (let i = 0; i < data.length; i += 64) {
      const r = data[i] ?? 0;
      const g = data[i + 1] ?? 0;
      const b = data[i + 2] ?? 0;
      if (Math.abs(r - 248) > 8 || Math.abs(g - 250) > 8 || Math.abs(b - 252) > 8) {
        nonBg++;
        if (colors.size < 64) colors.add(`${r >> 3},${g >> 3},${b >> 3}`);
      }
    }
    return { width: rect.width, height: rect.height, nonBg, colors: colors.size };
  });
  assert.ok(canvasCheck.width > 400, `DAG canvas width should be > 400 (got ${canvasCheck.width})`);
  assert.ok(canvasCheck.height > 300, `DAG canvas height should be > 300 (got ${canvasCheck.height})`);
  assert.ok(canvasCheck.nonBg > 120, `DAG canvas must paint visible cards/edges (nonBg=${canvasCheck.nonBg})`);
  assert.ok(canvasCheck.colors >= 5, `DAG canvas must render multiple distinct node accent colors (got ${canvasCheck.colors})`);

  // Verify default left-to-right DAG layout & 7 initial nodes (2 inputs + 3 steps + expectations + target)
  const viewportEl = canvasHost.locator('.graph-viewport');
  assert.equal(await viewportEl.getAttribute('data-layout'), 'dag');
  assert.equal(await viewportEl.getAttribute('data-node-count'), '7');

  // 2. Click a transform node directly on the Canvas (map_order_fields) & verify its structured inspector opens
  const mapRect = await canvasHost.evaluate((el) => {
    const api = (el as unknown as { __pbGraph?: { getNodeScreenRect(id: string): { cx: number; cy: number } | null } }).__pbGraph;
    return api?.getNodeScreenRect('step:map_order_fields') ?? null;
  });
  assert.ok(mapRect, 'map_order_fields node must have screen rect on canvas');
  const hostBox = await dagCanvas.boundingBox();
  assert.ok(hostBox, 'Canvas must have bounding box');
  await page.mouse.click(hostBox.x + mapRect.cx, hostBox.y + mapRect.cy);
  await page.locator('.pb-inspector-body[data-inspector-kind="step"][data-step-kind="map_fields"]').waitFor();
  assert.equal(await page.getByLabel('步骤 ID', { exact: true }).inputValue(), 'map_order_fields');

  // 3. Add a `filter` step via 「+ 添加变换节点 ▾」 and verify DAG updates (7 -> 8 nodes)
  await page.getByRole('button', { name: '+ 添加变换节点 ▾', exact: true }).click();
  await page.locator('[data-add-step-kind="filter"]').click();
  assert.equal(await viewportEl.getAttribute('data-node-count'), '8');
  await page.locator('.pb-inspector-body[data-inspector-kind="step"][data-step-kind="filter"]').waitFor();

  // Configure filter predicate: amount >= 1000 (drops ORD-1004 which has amount 250)
  await page.getByLabel('谓词字段', { exact: true }).fill('amount');
  await page.getByLabel('谓词操作符', { exact: true }).selectOption('gte');
  await page.getByLabel('比较值', { exact: true }).fill('1000');

  // 4. Click 「干跑预览 (Preview)」 -> calls preview_pipeline & populates output rows, quarantine, expectations
  const previewReq = page.waitForResponse((res) => res.url().endsWith('/ontology/services/preview_pipeline'));
  await page.getByRole('button', { name: '干跑预览 (Preview)', exact: true }).click();
  const previewRes = await previewReq;
  assert.equal(previewRes.status(), 200, 'preview_pipeline must return 200');

  await page.locator('[data-testid="pb-row-conservation"]').waitFor();
  const conservationText = await page.locator('[data-testid="pb-row-conservation"]').textContent();
  assert.ok(conservationText?.includes('输入 6'), `Expected 输入 6 in conservation pills, got: ${conservationText}`);
  assert.ok(conservationText?.includes('输出 3'), `Expected 输出 3 in conservation pills, got: ${conservationText}`);
  assert.ok(conservationText?.includes('隔离 1'), `Expected 隔离 1 in conservation pills, got: ${conservationText}`);

  // Verify 「输出预览行」 table shows transformed + joined rows (including Enterprise tier from accounts lookup!)
  const outputPanel = page.locator('[data-testid="pb-preview-output-panel"]');
  await outputPanel.getByRole('cell', { name: '星河精密', exact: true }).waitFor();
  await outputPanel.getByRole('cell', { name: 'Enterprise', exact: true }).first().waitFor();

  // Capture crisp 1440x900 desktop screenshot showing DAG canvas with live metrics + right inspector + bottom preview table
  const screenshotDir = process.env.WORKBENCH_SCREENSHOT_DIR;
  if (screenshotDir) {
    mkdirSync(screenshotDir, { recursive: true });
    await page.screenshot({ path: join(screenshotDir, 'pipeline-builder-dag.png'), fullPage: false });
  }

  // Verify 「被隔离行 (Quarantine)」 tab shows exact failed expectation & quarantined row ORD-BAD
  await page.getByRole('tab', { name: /被隔离行 \(Quarantine\)/ }).click();
  const quarantinePanel = page.locator('[data-testid="pb-preview-quarantine-panel"]');
  await quarantinePanel.waitFor();
  const qText = await quarantinePanel.textContent();
  assert.ok(qText?.includes('ORD-BAD'), `Quarantine tab should include ORD-BAD row, got: ${qText}`);
  assert.ok(qText?.includes('expectation:enum_in'), `Quarantine tab should show failure reasonCode, got: ${qText}`);

  // Verify 「期望校验汇总」 tab shows pass/fail pills + row conservation bar
  await page.getByRole('tab', { name: /期望校验汇总/ }).click();
  const expPanel = page.locator('[data-testid="pb-preview-expectations-panel"]');
  await expPanel.waitFor();
  await expPanel.locator('.pb-conservation-bar').waitFor();
  const expText = await expPanel.textContent();
  assert.ok(expText?.includes('pk-order-id'), 'Expectation summary should list pk-order-id');
  assert.ok(expText?.includes('valid-status-enum'), 'Expectation summary should list valid-status-enum');
  assert.ok(expText?.includes('positive-amount'), 'Expectation summary should list positive-amount');

  // Verify Target node inspector & live property lineage tracing (trace_property_lineage)
  await page.locator('[data-pb-node-id="target"]').click();
  await page.locator('.pb-inspector-body[data-inspector-kind="target"]').waitFor();
  const lineageReq = page.waitForResponse((res) => res.url().endsWith('/ontology/services/trace_property_lineage'));
  await page.locator('.pb-lineage-prop-btn', { hasText: 'customerName' }).click();
  assert.equal((await lineageReq).status(), 200, 'trace_property_lineage must return 200');
  await page.locator('.pb-lineage-result').waitFor();

  // Final zero-error assertions
  assert.equal(await canvasHost.locator('svg').count(), 0, 'DAG canvas viewport must still contain 0 <svg>');
  assert.deepEqual(pageErrors, [], `Expected 0 page errors, got: ${pageErrors.join('; ')}`);
  assert.deepEqual(consoleErrors, [], `Expected 0 console errors, got: ${consoleErrors.join('; ')}`);
  assert.deepEqual(failedRequests, [], `Expected 0 failed requests, got: ${failedRequests.join('; ')}`);
});
