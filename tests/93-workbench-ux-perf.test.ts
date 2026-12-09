import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdirSync, readFileSync } from 'node:fs';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import { chromium } from 'playwright-core';
import { createHostApp } from '../apps/gateway/host.js';
import { WORKBENCH_MODULES } from '../apps/gateway/ontology-workbench.js';
import { readConfig } from '../packages/core/config.js';
import { Ontology } from '../packages/ontology/model.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { fixture } from './platform-fixture.js';

function uxPerfOntology(): OntologyDocument {
  const doc: OntologyDocument = {
    id: 'UxPerfLab',
    version: '1',
    interfaceTypes: [],
    functionTypes: [
      {
        apiName: 'ReadDealFeed',
        description: 'Synthetic deal feed',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'DealFeedSource',
      },
    ],
    typeGroups: [
      {
        apiName: 'Revenue',
        displayName: '商业与订单',
        description: '核心客户与商机对象',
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
        primaryKey: 'id',
        titleProperty: 'title',
        interfaces: {},
        properties: {
          id: { description: '商机编号', required: true, schema: { type: 'string' } },
          title: { description: '商机名称', required: true, schema: { type: 'string' } },
          stage: {
            description: '商机阶段',
            required: true,
            schema: { type: 'string', enum: ['lead', 'qualified', 'proposal', 'closed_won'] },
          },
          amount: { description: '商机金额', required: true, schema: { type: 'number' } },
          region: { description: '大区', required: false, schema: { type: 'string' } },
        },
      },
    ],
    actionTypes: [
      {
        apiName: 'ApproveDeal',
        description: '批准商机赢单',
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
            properties: { stage: { literal: 'closed_won' } },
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
        apiName: 'DealFeedSource',
        objectType: 'CustomerDeal',
        function: 'ReadDealFeed',
        properties: {
          id: 'id',
          title: 'title',
          stage: 'stage',
          amount: 'amount',
          region: 'region',
        },
      },
    ],
  };

  addProcessLogs(doc, [{ type: 'CustomerDeal', property: 'stage' }]);
  const logType = doc.objectTypes.find((type) => type.apiName === 'CustomerDealStageLog')!;
  logType.machinery = {
    states: [
      { name: 'lead', dwellSeconds: 86400 },
      { name: 'qualified', dwellSeconds: 172800 },
      { name: 'proposal', dwellSeconds: 86400 },
      { name: 'closed_won', terminal: true },
    ],
    transitions: [
      { from: null, to: 'lead' },
      { from: 'lead', to: 'qualified' },
      { from: 'qualified', to: 'proposal' },
      { from: 'proposal', to: 'closed_won', action: 'ApproveDeal', execution: { subject: 'deal' } },
    ],
  };
  return doc;
}

test('Static audit: ZERO <svg> and ZERO innerHTML/outerHTML/insertAdjacentHTML/document.write across all new & modified Workbench JS', async () => {
  assert.ok(WORKBENCH_MODULES.includes('perf-cache.js'), 'WORKBENCH_MODULES must register perf-cache.js');
  assert.ok(WORKBENCH_MODULES.includes('command-palette.js'), 'WORKBENCH_MODULES must register command-palette.js');

  const files = [
    'apps/ontology-workbench/perf-cache.js',
    'apps/ontology-workbench/command-palette.js',
    'apps/ontology-workbench/graph-canvas.js',
    'apps/ontology-workbench/core.js',
    'apps/ontology-workbench/solution-views.js',
  ];

  for (const rel of files) {
    const source = readFileSync(join(process.cwd(), rel), 'utf8');
    assert.equal(/<svg\b/i.test(source), false, `${rel} must contain zero <svg markup`);
    assert.equal(source.includes('http://www.w3.org/2000/svg'), false, `${rel} must contain zero SVG namespace`);
    assert.equal(/\binnerHTML\b/.test(source), false, `${rel} must contain zero innerHTML`);
    assert.equal(/\bouterHTML\b/.test(source), false, `${rel} must contain zero outerHTML`);
    assert.equal(/\binsertAdjacentHTML\b/.test(source), false, `${rel} must contain zero insertAdjacentHTML`);
    assert.equal(/\bdocument\.write\b/.test(source), false, `${rel} must contain zero document.write`);
    assert.equal(/https?:\/\/(?:cdn|unpkg|jsdelivr)/i.test(source), false, `${rel} must contain zero external CDN URLs`);
  }
});

test('Unit: perf-cache.js release-keyed SWR cache, in-flight dedup, AbortController guard, and mutation invalidation', async () => {
  const mod = (await import(
    pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/perf-cache.js')).href
  )) as {
    canonicalize: (v: unknown) => string;
    buildCacheKey: (spec: Record<string, unknown>) => string;
    createWorkbenchPerfCache: (opts?: Record<string, unknown>) => {
      getSync: (scope: Record<string, string>, path: string, input?: unknown) => { hit: boolean; stale: boolean; value: unknown };
      fetchWithCache: (
        scope: Record<string, string>,
        path: string,
        input: unknown,
        fetcher: (signal?: AbortSignal) => Promise<unknown>,
        opts?: Record<string, unknown>,
      ) => Promise<{ data: unknown; source: string; elapsedMs: number }>;
      invalidateAll: () => number;
      getStats: () => Record<string, number>;
    };
  };

  assert.equal(mod.canonicalize({ b: 2, a: 1, requestId: 'ignore-me' }), '{"a":1,"b":2}');
  assert.notEqual(
    mod.buildCacheKey({ ontology: 'A', organization: '', scenarioId: '', releaseDigest: 'r1', endpoint: '/ontology/query', payload: { type: 'Deal' } }),
    mod.buildCacheKey({ ontology: 'A', organization: '', scenarioId: '', releaseDigest: 'r2', endpoint: '/ontology/query', payload: { type: 'Deal' } }),
    'releaseDigest change must isolate cache keys',
  );

  let fakeNow = 1000;
  const cache = mod.createWorkbenchPerfCache({ defaultTtlMs: 15_000, defaultStaleTtlMs: 120_000, now: () => fakeNow });
  const scope = { ontology: 'UxPerfLab', organization: '', scenarioId: '', releaseDigest: 'rel-v1' };

  // 1. Concurrent identical reads coalesce into 1 network request (in-flight dedup)
  let networkCalls = 0;
  let releasePending!: () => void;
  const barrier = new Promise<void>((resolve) => {
    releasePending = resolve;
  });
  const slowFetcher = async () => {
    networkCalls++;
    await barrier;
    return { items: [{ id: 'deal-1' }] };
  };

  const p1 = cache.fetchWithCache(scope, '/ontology/services/list_pipelines', { _ontology: 'UxPerfLab' }, slowFetcher);
  const p2 = cache.fetchWithCache(scope, '/ontology/services/list_pipelines', { _ontology: 'UxPerfLab' }, slowFetcher);
  releasePending();
  const [r1, r2] = await Promise.all([p1, p2]);
  assert.equal(networkCalls, 1, 'concurrent identical requests must deduplicate into 1 network call');
  assert.equal(r1.source, 'network');
  assert.equal(r2.source, 'dedup');

  // 2. Fresh hit serves synchronously in 0ms with 0 network calls
  const syncHit = cache.getSync(scope, '/ontology/services/list_pipelines', { _ontology: 'UxPerfLab' });
  assert.equal(syncHit.hit, true);
  assert.equal(syncHit.stale, false);
  const r3 = await cache.fetchWithCache(scope, '/ontology/services/list_pipelines', { _ontology: 'UxPerfLab' }, async () => {
    networkCalls++;
    return { items: [] };
  });
  assert.equal(r3.source, 'fresh');
  assert.equal(networkCalls, 1);

  // 3. Stale-While-Revalidate after TTL elapses (serves stale immediately, revalidates silently)
  fakeNow += 20_000;
  let bgResolve!: () => void;
  const bgDone = new Promise<void>((resolve) => {
    bgResolve = resolve;
  });
  const r4 = await cache.fetchWithCache(scope, '/ontology/services/list_pipelines', { _ontology: 'UxPerfLab' }, async () => {
    networkCalls++;
    bgResolve();
    return { items: [{ id: 'deal-1' }, { id: 'deal-2' }] };
  });
  assert.equal(r4.source, 'stale');
  assert.deepEqual(r4.data, { items: [{ id: 'deal-1' }] });
  await bgDone;
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(networkCalls, 2, 'stale hit must trigger silent background revalidation');
  const r5 = await cache.fetchWithCache(scope, '/ontology/services/list_pipelines', { _ontology: 'UxPerfLab' }, async () => {
    networkCalls++;
    return { items: [] };
  });
  assert.equal(r5.source, 'fresh');
  assert.deepEqual(r5.data, { items: [{ id: 'deal-1' }, { id: 'deal-2' }] });

  // 4. Mutating action immediately invalidates relevant cache buckets
  await cache.fetchWithCache(scope, '/ontology/query', { ontology: 'UxPerfLab', query: { type: 'CustomerDeal' } }, async () => ({
    items: [{ id: 'd1' }],
  }));
  assert.equal(cache.getSync(scope, '/ontology/query', { ontology: 'UxPerfLab', query: { type: 'CustomerDeal' } }).hit, true);
  await cache.fetchWithCache(scope, '/ontology/actions', { ontology: 'UxPerfLab', action: 'ApproveDeal' }, async () => ({ ok: true }));
  assert.equal(
    cache.getSync(scope, '/ontology/query', { ontology: 'UxPerfLab', query: { type: 'CustomerDeal' } }).hit,
    false,
    'mutating /ontology/actions must immediately invalidate query cache',
  );

  // 5. AbortController race guard cancels superseded read cleanly
  const ac = new AbortController();
  ac.abort();
  await assert.rejects(
    () => cache.fetchWithCache(scope, '/ontology/query', { ontology: 'UxPerfLab', query: { type: 'Account' } }, async () => ({ items: [] }), { signal: ac.signal }),
    (err: Error) => err.name === 'AbortError',
  );
});

test('Unit: command-palette.js fuzzy matcher & multi-category catalog ranking', async () => {
  const mod = (await import(
    pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/command-palette.js')).href
  )) as {
    fuzzyMatch: (q: string, text: string) => { matched: boolean; score: number; indices: number[] };
    buildCommandCatalog: (ctx: Record<string, unknown>) => Array<{ id: string; category: string; title: string }>;
    rankCommands: (catalog: Array<{ id: string; category: string; title: string }>, q: string) => Array<{ item: { id: string; category: string }; score: number }>;
  };

  assert.equal(mod.fuzzyMatch('cd', 'CustomerDeal').matched, true);
  assert.equal(mod.fuzzyMatch('函数编写', '函数编写 · Functions Editing').matched, true);
  assert.equal(mod.fuzzyMatch('zzzzz', 'CustomerDeal').matched, false);

  const catalog = mod.buildCommandCatalog({
    membership: { role: 'admin', canAuthorWorkflows: true },
    model: {
      objectTypes: [{ apiName: 'CustomerDeal', displayName: '客户商机', properties: { id: {}, title: {} } }],
    },
    pipelines: [{ id: 'pipe-1', name: 'deal-enrichment-etl', version: '1.0.0' }],
    processes: [{ name: 'CustomerDealStageLog', states: ['lead', 'qualified'] }],
  });

  assert.ok(catalog.some((c) => c.category === 'view'));
  assert.ok(catalog.some((c) => c.category === 'objectType' && c.id === 'objectType:CustomerDeal'));
  assert.ok(catalog.some((c) => c.category === 'pipeline' && c.id === 'pipeline:pipe-1'));
  assert.ok(catalog.some((c) => c.category === 'process' && c.id === 'process:CustomerDealStageLog'));
  assert.equal(catalog.filter((c) => c.category === 'aifdeMode').length, 7);

  const rankedOa = mod.rankCommands(catalog, '本体业务助手');
  assert.equal(rankedOa[0]?.item.id, 'aifdeMode:ontology_assistant');

  const rankedFn = mod.rankCommands(catalog, '函数编写');
  assert.equal(rankedFn[0]?.item.id, 'aifdeMode:functions_editing');
  const rankedPipe = mod.rankCommands(catalog, 'deal-enrichment');
  assert.equal(rankedPipe[0]?.item.id, 'pipeline:pipe-1');
});

test('Playwright Chrome E2E & Benchmarks (1440x900): 0ms SWR tab cache, Cmd+P command palette, 1000-node spatial canvas (<1ms hit, <16ms frame), 500-row virtual table, and 2 visual proof screenshots', async (t) => {
  const f = await fixture();
  let server: ReturnType<typeof createServer> | undefined;
  let browser: Awaited<ReturnType<typeof chromium.launch>> | undefined;
  const rootDir = await mkdtemp(join(tmpdir(), 'foundry-ux-perf-'));

  t.after(async () => {
    await browser?.close();
    server?.closeAllConnections?.();
    if (server?.listening) {
      await new Promise<void>((resolve) => server!.close(() => resolve()));
    }
    await rm(rootDir, { recursive: true, force: true });
    await f.close();
  });

  const doc = uxPerfOntology();
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([['ReadDealFeed', async () => ({})]]),
    new Map([
      ['DealFeedSource', { async assertCurrent() {}, async apply() { throw new Error('Unexpected direct source write'); } }],
    ]),
  );

  const meta = new Metadata(f.db, doc.id);
  const admin = { owner: 'user:ux-perf-admin', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] };
  await setGrants(f.db, admin.owner, [
    ...businessGrants(modelDef),
    { resource: resource(doc.id, 'datasource', 'DealFeedSource'), permission: 'ingest_source' as const },
    { resource: doc.id, permission: 'edit_definition' as const },
    { resource: doc.id, permission: 'manage_definition' as const },
  ]);
  const access = await Access.load(f.db, admin);
  const published = await meta.publish(doc, capabilities, access);
  const objects = new Objects(f.db, published, access);

  // Seed real Accounts & CustomerDeals (with stage transitions so Machinery has real process history!)
  await objects.create({ type: 'Account', id: 'acct-starlight' }, { id: 'acct-starlight', name: '星河精密集团', tier: 'Enterprise' });
  await objects.create({ type: 'Account', id: 'acct-deepblue' }, { id: 'acct-deepblue', name: '深蓝智造科技', tier: 'Enterprise' });
  await objects.create({ type: 'CustomerDeal', id: 'deal-001' }, { id: 'deal-001', title: '华东工业本体云平台', stage: 'lead', amount: 420000, region: '华东' });
  await objects.edit({ type: 'CustomerDeal', id: 'deal-001' }, 1, { stage: 'qualified' });
  await objects.edit({ type: 'CustomerDeal', id: 'deal-001' }, 2, { stage: 'proposal' });
  await objects.create({ type: 'CustomerDeal', id: 'deal-002' }, { id: 'deal-002', title: '智能供应链孪生中台', stage: 'lead', amount: 280000, region: '华南' });
  await objects.edit({ type: 'CustomerDeal', id: 'deal-002' }, 1, { stage: 'qualified' });

  // Register a real Pipeline so Cmd+P can search and jump straight into Visual Pipeline Builder DAG
  const dataDir = join(rootDir, 'data');
  const snapDir = join(rootDir, 'snapshots');
  mkdirSync(dataDir, { recursive: true });
  const dealsCsv = join(dataDir, 'deals.csv');
  await writeFile(dealsCsv, 'id,title,stage,amount,region\ndeal-csv-1,北美海外仓数字化,proposal,190000,海外\n');
  const connOpts = { snapshotStorageRoot: snapDir, allowedInputRoots: [dataDir] };
  const connections = new DataConnections(f.db, connOpts);
  const snapshots = new InputSnapshots(f.db, connOpts);
  const pipelines = new Pipelines(f.db, connOpts);
  await connections.register(access, published, {
    name: 'deals-csv-feed',
    kind: 'file_csv',
    datasource: 'DealFeedSource',
    config: { path: dealsCsv, delimiter: ',', hasHeader: true },
  });
  await snapshots.capture(access, published, { connectionName: 'deals-csv-feed' });
  await pipelines.register(access, published, {
    name: 'deal-enrichment-etl',
    version: '1.0.0',
    targetDatasource: 'DealFeedSource',
    definition: {
      fullSyncBehavior: 'upsert',
      primaryInput: 'deals',
      inputs: [{ alias: 'deals', connectionName: 'deals-csv-feed' }],
      steps: [
        {
          id: 'map_deal_fields',
          kind: 'map_fields',
          dropUnmapped: true,
          mappings: [
            { targetField: 'id', sourceField: 'id', trim: true, cast: 'string', omitEmpty: false },
            { targetField: 'title', sourceField: 'title', trim: true, cast: 'string', omitEmpty: false },
            { targetField: 'stage', sourceField: 'stage', trim: true, cast: 'string', omitEmpty: false },
            { targetField: 'amount', sourceField: 'amount', trim: true, cast: 'number', omitEmpty: false },
            { targetField: 'region', sourceField: 'region', trim: true, cast: 'string', omitEmpty: false },
          ],
        },
      ],
      expectations: [{ name: 'pk-deal', kind: 'primary_key', field: 'id', onFailure: 'quarantine_row' }],
    },
  });

  const token = 'ux-perf-token-'.repeat(4);
  server = createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  const port = (server.address() as AddressInfo).port;
  const baseUrl = `http://127.0.0.1:${port}`;
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: token,
    EIGOS_DEV_OWNER: admin.owner,
    PUBLIC_URL: baseUrl,
    PORT: String(port),
  });
  const host = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: (value) => value },
    doc.id,
    async (supplied) => {
      if (supplied !== token) throw new Error('Invalid token');
      return admin;
    },
    undefined,
    { dataConnections: connOpts },
  );
  server.on('request', host.app);

  browser = await chromium.launch({
    executablePath: process.env.WORKBENCH_CHROME || undefined,
    headless: true,
    args: ['--no-sandbox', '--disable-dev-shm-usage'],
  });
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  const page = await context.newPage();
  page.setDefaultTimeout(12_000);

  const consoleErrors: string[] = [];
  const pageErrors: string[] = [];
  const failedHttp: string[] = [];
  const apiRequests: string[] = [];

  page.on('console', (msg) => {
    if (msg.type() === 'error') {
      const locUrl = msg.location()?.url ?? '';
      // Ignore browser's automatic unauthenticated /favicon.ico probe on Express auth middleware
      if (locUrl.endsWith('/favicon.ico')) return;
      consoleErrors.push(msg.text());
    }
  });
  page.on('pageerror', (err) => pageErrors.push(err.message));
  page.on('response', (res) => {
    if (res.status() >= 400 && !res.url().includes('favicon')) {
      failedHttp.push(`${res.status()} ${res.url()}`);
    }
  });
  page.on('request', (req) => {
    const pathname = new URL(req.url()).pathname;
    if (pathname.startsWith('/ontology') || pathname.startsWith('/workbench/aifde')) {
      apiRequests.push(`${req.method()} ${pathname}`);
    }
  });

  // Connect to Workbench
  await page.goto(`${baseUrl}/workbench/`);
  await page.locator('#welcome-connect').click();
  await page.locator('#login input[type=password]').fill(token);
  await page.locator('#login').getByRole('button', { name: '连接', exact: true }).click();
  await page.locator('#definition-status[data-release]').waitFor();
  await page.locator('#command-palette-trigger').waitFor({ state: 'visible' });
  await page.locator('#ai-fde-toggle').waitFor({ state: 'visible' });

  // Verify topbar single-row alignment with ZERO wrapping / overflow at 1440x900
  const topbarLayout = await page.evaluate(() => {
    const bar = document.querySelector('.topbar') as HTMLElement;
    const cmdBtn = document.querySelector('#command-palette-trigger') as HTMLElement;
    const aiBtn = document.querySelector('#ai-fde-toggle') as HTMLElement;
    return {
      barHeight: Math.round(bar.getBoundingClientRect().height),
      overflowX: bar.scrollWidth > bar.clientWidth + 1,
      cmdRect: cmdBtn.getBoundingClientRect().toJSON(),
      aiRect: aiBtn.getBoundingClientRect().toJSON(),
    };
  });
  assert.ok(topbarLayout.barHeight <= 56, `Topbar must remain single-row (got ${topbarLayout.barHeight}px)`);
  assert.equal(topbarLayout.overflowX, false, 'Topbar must have zero horizontal overflow at 1440x900');
  assert.ok(topbarLayout.cmdRect.right <= topbarLayout.aiRect.left + 2, '⌘P trigger should sit cleanly left of AI FDE ⌘K');

  // === BENCHMARK 1: SWR Cache & Zero-Wait Tab Switching ===
  // Cold warmup pass across Objects -> Model -> Pipelines -> Processes -> Objects
  await page.getByRole('button', { name: '本体建模', exact: true }).click();
  await page.locator('canvas.graph-canvas').waitFor({ state: 'visible' });
  await page.getByRole('button', { name: '数据管道', exact: true }).click();
  await page.getByText('deal-enrichment-etl').first().waitFor({ state: 'visible' });
  await page.getByRole('button', { name: '流程运行', exact: true }).click();
  await page.getByRole('heading', { name: '流程运行' }).waitFor({ state: 'visible' });
  await page.getByRole('button', { name: '对象探索', exact: true }).click();
  await page.locator('#result-count').waitFor({ state: 'visible' });
  // Wait briefly for any idle prefetches to settle before measuring warm pass
  await page.waitForTimeout(250);

  const reqCountBeforeWarm = apiRequests.length;
  const warmTimings: Record<string, number> = {};

  async function measureWarmTab(pageKey: string, readySelector: string, expectedText?: string) {
    // Measure actual in-browser click-to-rendered-DOM latency (excluding CDP mouse-movement overhead)
    const elapsedMs = await page.evaluate(async ({ pageKey: targetPage, readySelector: selector, expectedText: text }) => {
      const btn = document.querySelector(`[data-page="${targetPage}"]`) as HTMLButtonElement;
      const t0 = performance.now();
      btn.click();
      while (true) {
        const el = document.querySelector(selector);
        if (el && (!text || (el.textContent || '').includes(text))) break;
        await new Promise((r) => setTimeout(r, 1));
        if (performance.now() - t0 > 5000) throw new Error(`Timed out waiting for ${selector} (${text ?? ''})`);
      }
      return Number((performance.now() - t0).toFixed(2));
    }, { pageKey, readySelector, expectedText });
    return elapsedMs;
  }

  warmTimings['Objects->Model'] = await measureWarmTab('model', 'canvas.graph-canvas');
  warmTimings['Model->Pipelines'] = await measureWarmTab('pipelines', '.pb-mode-bar');
  warmTimings['Pipelines->Machinery'] = await measureWarmTab('processes', '#main h1', '流程运行');
  warmTimings['Machinery->Objects'] = await measureWarmTab('objects', '#objects-perf-pill[data-cache-source]');

  const warmNetworkRequests = apiRequests.slice(reqCountBeforeWarm).filter((r) => !r.includes('/workbench/aifde'));
  const perfBadgeText = (await page.locator('#objects-perf-pill').textContent()) || '';
  assert.ok(perfBadgeText.includes('缓存命中'), `Expected cache-hit badge on warm Objects switch, got: ${perfBadgeText}`);
  assert.equal(
    warmNetworkRequests.length,
    0,
    `Warm tab loop must trigger ZERO redundant ontology network requests (got: ${warmNetworkRequests.join(', ')})`,
  );
  for (const [hop, ms] of Object.entries(warmTimings)) {
    assert.ok(ms < 50, `Warm tab switch ${hop} expected < 50ms, got ${ms}ms`);
  }

  // Verify instant cache invalidation on Refresh (#reload) and on mutating action
  const reqCountBeforeReload = apiRequests.length;
  const statsBeforeReload = await page.evaluate(() => (window as unknown as { __foundryPerfCache: { getStats: () => { invalidations: number } } }).__foundryPerfCache.getStats());
  const freshQueryPromise = page.waitForResponse((r) => r.url().includes('/ontology/query') && r.status() === 200);
  await page.locator('#reload').click();
  await freshQueryPromise;
  await page.locator('#result-count').waitFor({ state: 'visible' });
  const statsAfterReload = await page.evaluate(() => (window as unknown as { __foundryPerfCache: { getStats: () => { invalidations: number } } }).__foundryPerfCache.getStats());
  assert.ok(statsAfterReload.invalidations > statsBeforeReload.invalidations, 'Refresh must invalidate SWR cache');
  assert.ok(apiRequests.length > reqCountBeforeReload, 'Refresh must issue fresh network requests after invalidation');

  // === BENCHMARK 2: Global Command Palette (⌘P) E2E + Screenshot ===
  // Open via keyboard shortcut (Meta+p on macOS / Control+p on Linux)
  const shortcutKey = process.platform === 'darwin' ? 'Meta+p' : 'Control+p';
  await page.keyboard.press(shortcutKey);
  await page.locator('#command-palette[open]').waitFor({ state: 'visible' });
  // Wait for dynamic catalog (pipelines + processes) to hydrate into palette
  await page.locator('.cmd-item[data-cmd-category="pipeline"]').first().waitFor({ state: 'visible' });

  // Capture screenshot #1: Command Palette open with fuzzy matches across ObjectTypes, Pipelines, Machinery & AI FDE Modes!
  await page.locator('#command-palette-input').fill('de');
  await page.locator('.cmd-item[data-cmd-category="pipeline"]').first().waitFor({ state: 'visible' });
  await page.locator('.cmd-item[data-cmd-category="objectType"]').first().waitFor({ state: 'visible' });
  await page.locator('.cmd-item[data-cmd-category="process"]').first().waitFor({ state: 'visible' });
  await page.locator('.cmd-item[data-cmd-category="aifdeMode"]').first().waitFor({ state: 'visible' });
  // Wait for 120ms entrance transition to settle at full opacity before capturing screenshot
  await page.waitForTimeout(200);
  const screenshotDir = join(process.cwd(), 'scratch', 'screenshots');
  mkdirSync(screenshotDir, { recursive: true });
  const cmdPaletteShot = join(screenshotDir, 'workbench-ux-command-palette.png');
  await page.screenshot({ path: cmdPaletteShot, fullPage: false });

  // 2a. Fuzzy-search an ObjectType ('CustomerDeal') + Enter -> jump straight to Objects Explorer on CustomerDeal
  await page.locator('#command-palette-input').fill('CustomerDeal');
  await page.locator('.cmd-item[data-cmd-id="objectType:CustomerDeal"]').waitFor({ state: 'visible' });
  await page.keyboard.press('Enter');
  await page.locator('#command-palette[open]').waitFor({ state: 'hidden' });
  assert.equal(await page.locator('#object-type').inputValue(), 'CustomerDeal');

  // 2b. Fuzzy-search a Pipeline ('deal-enrichment-etl') + Enter -> jump straight into Visual Pipeline Builder DAG!
  await page.locator('#command-palette-trigger').click();
  await page.locator('#command-palette[open]').waitFor({ state: 'visible' });
  await page.locator('#command-palette-input').fill('deal-enrichment');
  await page.locator('.cmd-item[data-cmd-category="pipeline"]').first().waitFor({ state: 'visible' });
  await page.keyboard.press('Enter');
  await page.locator('canvas.graph-canvas').waitFor({ state: 'visible' });

  // 2c. Fuzzy-search an AI FDE Mode ('函数编写') + ArrowDown/Enter -> opens drawer & switches mode in 1 Enter key!
  await page.keyboard.press(shortcutKey);
  await page.locator('#command-palette[open]').waitFor({ state: 'visible' });
  await page.locator('#command-palette-input').fill('函数编写');
  await page.locator('.cmd-item[data-cmd-id="aifdeMode:functions_editing"]').waitFor({ state: 'visible' });
  // Verify ArrowDown + ArrowUp keyboard navigation works cleanly
  await page.keyboard.press('ArrowDown');
  await page.keyboard.press('ArrowUp');
  await page.keyboard.press('Enter');
  await page.locator('#ai-fde-drawer').waitFor({ state: 'visible' });
  const activeModeSelected = await page.locator('.aifde-mode-tab[data-aifde-mode="functions_editing"]').getAttribute('aria-selected');
  assert.equal(activeModeSelected, 'true', 'AI FDE Drawer must switch to functions_editing mode in 1 Enter key');

  // Verify ⌘K / Ctrl+K strictly still toggles AI FDE drawer cleanly
  const drawerShortcut = process.platform === 'darwin' ? 'Meta+k' : 'Control+k';
  await page.keyboard.press(drawerShortcut);
  await page.locator('#ai-fde-drawer').waitFor({ state: 'hidden' });

  // === BENCHMARK 3: Large-Scale Canvas Stress Proof (1,000 nodes & 2,000 edges) ===
  const canvasBench = await page.evaluate(async () => {
    const coreScript = document.querySelector('script[src*="core.js"]') as HTMLScriptElement;
    const baseDir = coreScript.src.slice(0, coreScript.src.lastIndexOf('/') + 1);
    const mod = await import(baseDir + 'graph-canvas.js');

    const host = document.createElement('div');
    host.style.position = 'fixed';
    host.style.left = '0';
    host.style.top = '0';
    host.style.width = '1100px';
    host.style.height = '640px';
    host.style.zIndex = '9999';
    host.style.background = '#fff';
    document.body.append(host);

    const nodes = Array.from({ length: 1000 }, (_, i) => ({
      id: `node-${i}`,
      label: `Entity ${i}`,
      sublabel: `type_${i % 12}`,
      category: `cat-${i % 8}`,
      badge: `${(i % 9) + 1} props`,
    }));
    const edges = Array.from({ length: 2000 }, (_, i) => ({
      id: `edge-${i}`,
      source: `node-${i % 1000}`,
      target: `node-${(i * 7 + 13) % 1000}`,
      label: `rel_${i % 15}`,
    }));

    const tInit0 = performance.now();
    const graph = mod.createCanvasGraph(host, { layout: 'force', nodes, edges });
    const initMs = performance.now() - tInit0;

    // Focus camera onto node-450 at 1.0x zoom so viewport frustum culling activates
    const targetPos = graph.getNodeWorldPosition('node-450');
    graph.setCamera({ x: targetPos.x, y: targetPos.y, zoom: 1.0 });

    // Measure 10 viewport-culled render frames
    let totalFrameMs = 0;
    let lastStats: Record<string, unknown> = {};
    for (let f = 0; f < 10; f++) {
      lastStats = graph.renderNow();
      totalFrameMs += Number(lastStats.frameMs || 0);
    }
    const avgCulledFrameMs = totalFrameMs / 10;

    // Measure zoomed-out LOD (< 0.35x) frame
    graph.setCamera({ x: 0, y: 0, zoom: 0.25 });
    const lodStats = graph.renderNow();

    // Measure 100 O(1) spatial hash hit-tests across 1,000 nodes
    let exactHits = 0;
    const tHit0 = performance.now();
    for (let i = 0; i < 100; i++) {
      const idx = (i * 9) % 1000;
      const p = graph.getNodeWorldPosition(`node-${idx}`);
      const res = graph.hitTestWorld(p.x, p.y);
      if (res.node) exactHits++;
    }
    const avgHitMs = (performance.now() - tHit0) / 100;
    const svgCount = host.querySelectorAll('svg').length;

    graph.destroy();
    host.remove();
    return {
      initMs: Number(initMs.toFixed(2)),
      avgCulledFrameMs: Number(avgCulledFrameMs.toFixed(3)),
      lodFrameMs: Number(Number(lodStats.frameMs || 0).toFixed(3)),
      lodSimplified: Boolean(lodStats.lodSimplified),
      culledNodes: Number(lastStats.culledNodes || 0),
      culledEdges: Number(lastStats.culledEdges || 0),
      drawnNodes: Number(lastStats.drawnNodes || 0),
      spatialCells: Number(lastStats.spatialCells || 0),
      exactHits,
      avgHitMs: Number(avgHitMs.toFixed(4)),
      svgCount,
    };
  });

  assert.equal(canvasBench.svgCount, 0, '1000-node canvas graph must render ZERO <svg> elements');
  assert.equal(canvasBench.exactHits, 100, 'Spatial hash hit-test must accurately locate all 100 probed nodes');
  assert.ok(canvasBench.avgHitMs < 1, `O(1) spatial hit-test expected < 1ms, got ${canvasBench.avgHitMs}ms`);
  assert.ok(canvasBench.culledNodes > 500, `Expected viewport frustum culling > 500 nodes, culled ${canvasBench.culledNodes}`);
  assert.ok(canvasBench.culledEdges > 1000, `Expected viewport frustum culling > 1000 edges, culled ${canvasBench.culledEdges}`);
  assert.ok(canvasBench.avgCulledFrameMs < 16, `Viewport-culled frame expected < 16ms (60fps), got ${canvasBench.avgCulledFrameMs}ms`);
  assert.equal(canvasBench.lodSimplified, true, 'Zoom < 0.35x must engage LOD simplification');
  assert.ok(canvasBench.lodFrameMs < 16, `Zoomed-out LOD frame expected < 16ms, got ${canvasBench.lodFrameMs}ms`);

  // === BENCHMARK 4: Large Table Virtualization Proof (500 rows) + Screenshot ===
  // Intercept /ontology/query once to supply a deterministic 500-row CustomerDeal dataset
  await page.route('**/ontology/query', async (route) => {
    const body = route.request().postDataJSON() as { query?: { type?: string } };
    if (body?.query?.type === 'CustomerDeal') {
      const stages = ['lead', 'qualified', 'proposal', 'closed_won'];
      const regions = ['华东', '华南', '华北', '西南', '海外'];
      const items = Array.from({ length: 500 }, (_, i) => ({
        ref: { type: 'CustomerDeal', id: `deal-v-${String(i).padStart(4, '0')}` },
        revision: 1 + (i % 5),
        properties: {
          id: `deal-v-${String(i).padStart(4, '0')}`,
          title: `企业级本体商机 #${String(i).padStart(3, '0')} · ${regions[i % regions.length]}大区`,
          stage: stages[i % stages.length],
          amount: 120000 + i * 1500,
          region: regions[i % regions.length],
        },
      }));
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({ items }),
      });
      return;
    }
    await route.continue();
  });

  // Invalidate query cache and navigate to Objects Explorer to load the 500-row virtualized dataset
  await page.evaluate(() => (window as unknown as { __foundryPerfCache: { invalidateAll: () => void } }).__foundryPerfCache.invalidateAll());
  await page.getByRole('button', { name: '对象探索', exact: true }).click();
  await page.locator('#object-type').selectOption('CustomerDeal');
  await page.locator('.virtual-table-scroll[data-virtualized="true"][data-total-rows="500"]').waitFor({ state: 'visible' });
  const activeNavPage = await page.locator('.sidebar button[data-page].active').getAttribute('data-page');
  assert.equal(activeNavPage, 'objects', `Expected objects nav button to be active, got ${activeNavPage}`);
  // Move cursor away from sidebar and let 140ms sidebar button transition settle before screenshot
  await page.mouse.move(720, 450);
  await page.waitForTimeout(180);

  const initialDomRows = await page.locator('.virtual-table-scroll tbody tr').count();
  assert.ok(initialDomRows > 10 && initialDomRows < 80, `Virtualized 500-row table must mount < 80 <tr> nodes, got ${initialDomRows}`);

  // Capture screenshot #2: Refined topbar (⌘P + AI FDE ⌘K) + virtualized 500-row Objects workspace!
  const virtualTableShot = join(screenshotDir, 'workbench-ux-virtual-table-topbar.png');
  await page.screenshot({ path: virtualTableShot, fullPage: false });

  // Scroll smoothly to row 450 and assert row 450 renders cleanly while DOM <tr> count remains < 80
  await page.evaluate(() => {
    const scroller = document.querySelector('.virtual-table-scroll') as HTMLElement;
    scroller.scrollTop = 450 * 40;
    scroller.dispatchEvent(new Event('scroll'));
  });
  await page.locator('.virtual-table-scroll tbody tr[data-row-index="450"]').waitFor({ state: 'visible' });
  const row450Text = await page.locator('.virtual-table-scroll tbody tr[data-row-index="450"]').textContent();
  assert.ok(row450Text?.includes('deal-v-0450'), `Expected row 450 to render deal-v-0450, got: ${row450Text}`);
  const scrolledDomRows = await page.locator('.virtual-table-scroll tbody tr').count();
  assert.ok(scrolledDomRows < 80, `After scrolling to row 450, DOM <tr> count must stay < 80, got ${scrolledDomRows}`);

  // Verify 100ms debounced instant client-side local filter narrows 500 rows with ZERO network requests
  const reqsBeforeLocalFilter = apiRequests.length;
  await page.locator('#objects-local-filter').fill('deal-v-0450');
  await page.locator('#result-count', { hasText: '显示 1 / 500 个对象' }).waitFor({ state: 'visible' });
  assert.equal(apiRequests.length, reqsBeforeLocalFilter, 'Instant local table filter must trigger 0 network requests');

  // Unroute mock cleanly
  await page.unroute('**/ontology/query');

  // Assert ZERO console errors, ZERO page errors, ZERO HTTP >= 400 responses across the entire session!
  assert.deepEqual(failedHttp, [], `Expected 0 HTTP >= 400 errors, got: ${failedHttp.join(' | ')}`);
  assert.deepEqual(consoleErrors, [], `Expected 0 console errors, got: ${consoleErrors.join(' | ')}`);
  assert.deepEqual(pageErrors, [], `Expected 0 page errors, got: ${pageErrors.join(' | ')}`);

  console.log('[UX-PERF-BENCHMARK]', JSON.stringify({
    warmTimingsMs: warmTimings,
    warmNetworkRequests: warmNetworkRequests.length,
    canvas1000Nodes2000Edges: canvasBench,
    virtualTable500Rows: { initialDomRows, scrolledDomRows },
    screenshots: [cmdPaletteShot, virtualTableShot],
  }));
});
