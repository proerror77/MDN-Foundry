import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { mkdirSync, readFileSync } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import { chromium } from 'playwright-core';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { CandidateBundles } from '../packages/runtime/candidate-bundles.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { packageSolution, SolutionInstaller } from '../packages/runtime/solution-packages.js';
import { fixture } from './platform-fixture.js';

function precisionLabOntology(version = '1.2.0'): OntologyDocument {
  return {
    id: 'PrecisionLab',
    version,
    interfaceTypes: [],
    functionTypes: [],
    dataSources: [],
    objectTypes: [
      {
        apiName: 'Opportunity',
        displayName: '销售商机',
        description: '企业客户销售商机与推进记录',
        primaryKey: 'id',
        titleProperty: 'title',
        scope: 'organization',
        interfaces: {},
        properties: {
          id: { description: '商机 ID', required: true, schema: { type: 'string' } },
          title: { description: '商机名称', required: true, schema: { type: 'string' } },
          stage: {
            description: '推进阶段',
            required: true,
            schema: { type: 'string', enum: ['discovery', 'proposal', 'negotiation', 'won'] },
          },
          amount: {
            description: '预计金额',
            required: false,
            schema: { type: 'number' },
            format: { kind: 'currency', currencyProperty: 'currency', currency: 'USD' },
          },
          notes: { description: '商机说明', required: false, schema: { type: 'string' } },
          currency: { description: '币种', required: false, schema: { type: 'string', enum: ['USD', 'CNY'] } },
        },
      },
      {
        apiName: 'Person',
        displayName: '关键人物',
        description: '负责人、联系人与客户决策人档案',
        primaryKey: 'id',
        titleProperty: 'name',
        scope: 'organization',
        interfaces: {},
        properties: {
          id: { description: '人物 ID', required: true, schema: { type: 'string' } },
          name: { description: '姓名', required: true, schema: { type: 'string' } },
          role: { description: '职位角色', required: false, schema: { type: 'string' } },
          email: { description: '邮箱', required: false, schema: { type: 'string' } },
        },
      },
      {
        apiName: 'Organization',
        displayName: '客户组织',
        description: '企业客户或合作伙伴组织',
        primaryKey: 'id',
        titleProperty: 'name',
        scope: 'organization',
        interfaces: {},
        properties: {
          id: { description: '组织 ID', required: true, schema: { type: 'string' } },
          name: { description: '组织名称', required: true, schema: { type: 'string' } },
          industry: { description: '所属行业', required: false, schema: { type: 'string' } },
        },
      },
    ],
    linkTypes: [
      {
        apiName: 'OpportunityOwnerPerson',
        description: '商机负责人',
        from: { type: 'Opportunity', name: 'ownerPerson', cardinality: 'one' },
        to: { type: 'Person', name: 'ownedOpportunities', cardinality: 'many' },
      },
      {
        apiName: 'OpportunityPrimaryContact',
        description: '商机主联系人',
        from: { type: 'Opportunity', name: 'primaryContact', cardinality: 'one' },
        to: { type: 'Person', name: 'primaryContactOpportunities', cardinality: 'many' },
      },
      {
        apiName: 'OpportunityOrganization',
        description: '商机客户组织',
        from: { type: 'Opportunity', name: 'organization', cardinality: 'one' },
        to: { type: 'Organization', name: 'opportunities', cardinality: 'many' },
      },
      {
        apiName: 'OpportunityStakeholders',
        description: '商机关联合伙人/关系人',
        from: { type: 'Opportunity', name: 'stakeholders', cardinality: 'many' },
        to: { type: 'Person', name: 'stakeholderOpportunities', cardinality: 'many' },
      },
    ],
    actionTypes: [
      {
        apiName: 'AssignOpportunityOwner',
        description: '更新商机阶段、备注或绑定负责人/联系人关系',
        parameters: {
          type: 'object',
          additionalProperties: false,
          properties: {
            opportunity: { type: 'object' },
            stage: { type: 'string', enum: ['discovery', 'proposal', 'negotiation', 'won'] },
            notes: { type: 'string' },
            expectedRevision: { type: 'integer' },
          },
          required: ['opportunity', 'expectedRevision'],
        },
        objectParameters: { opportunity: 'Opportunity' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'opportunity' },
            expectedRevision: { parameter: 'expectedRevision' },
            properties: {
              stage: { parameter: 'stage' },
              notes: { parameter: 'notes' },
            },
          },
        ],
        result: { type: 'Opportunity', id: { parameter: 'opportunity', path: ['id'] } },
      },
    ],
  };
}

test('Static audit & unit tests: Precision Daylight format helpers, Chinese statuses, and zero SVG/innerHTML in modified workbench JS', { timeout: 15_000 }, async () => {
  const jsFiles = [
    'apps/ontology-workbench/format.js',
    'apps/ontology-workbench/governance-bundles.js',
    'apps/ontology-workbench/solution-views.js',
    'apps/ontology-workbench/pipelines.js',
    'apps/ontology-workbench/organizations.js',
    'apps/ontology-workbench/sync-status.js',
    'apps/ontology-workbench/machinery.js',
    'apps/ontology-workbench/core.js',
  ];
  for (const rel of jsFiles) {
    const src = readFileSync(join(process.cwd(), rel), 'utf8');
    assert.equal(/<svg\b/i.test(src), false, `${rel} must contain zero <svg markup`);
    assert.equal(src.includes('http://www.w3.org/2000/svg'), false, `${rel} must contain zero SVG namespace`);
    assert.equal(/\binnerHTML\b/.test(src), false, `${rel} must contain zero innerHTML`);
    assert.equal(/\bouterHTML\b/.test(src), false, `${rel} must contain zero outerHTML`);
    assert.equal(/\binsertAdjacentHTML\b/.test(src), false, `${rel} must contain zero insertAdjacentHTML`);
    assert.equal(/\bdocument\.write\b/.test(src), false, `${rel} must contain zero document.write`);
    assert.equal(/https?:\/\/(?:cdn|unpkg|jsdelivr|fonts\.googleapis)/i.test(src), false, `${rel} must contain zero external CDN URLs`);
  }

  const fmt = (await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/format.js')).href)) as {
    formatHumanTimestamp: (v: string, now?: Date) => string;
    toExactUtcIso: (v: string) => string;
    formatEvaluatorKind: (k?: string) => string;
    resolveStatusMeta: (v: string, opts?: { key?: string }) => { tone: string; label: string; raw: string } | null;
  };

  const now = new Date(2026, 11, 9, 14, 30, 0); // local 2026-12-09 14:30
  const todayIso = new Date(2026, 11, 9, 11, 4, 0).toISOString();
  const yesterdayIso = new Date(2026, 11, 8, 19, 4, 0).toISOString();
  const sameYearIso = new Date(2026, 11, 7, 15, 22, 0).toISOString();
  const prevYearIso = new Date(2025, 4, 3, 9, 15, 0).toISOString();

  assert.equal(fmt.formatHumanTimestamp(todayIso, now), '今天 11:04');
  assert.equal(fmt.formatHumanTimestamp(yesterdayIso, now), '昨天 19:04');
  assert.equal(fmt.formatHumanTimestamp(sameYearIso, now), '12-07 15:22');
  assert.equal(fmt.formatHumanTimestamp(prevYearIso, now), '2025-05-03 09:15');
  assert.equal(fmt.toExactUtcIso(todayIso), todayIso);

  assert.equal(fmt.formatEvaluatorKind('static_check'), '静态校验');
  assert.equal(fmt.formatEvaluatorKind('agent_eval'), '评测套件');
  assert.equal(fmt.formatEvaluatorKind('human_signoff'), '人工签核');
  assert.equal(fmt.formatEvaluatorKind('pipeline_diff'), '管道差异校验');

  assert.deepEqual(fmt.resolveStatusMeta('approved'), { tone: 'success', label: '已通过', raw: 'approved' });
  assert.deepEqual(fmt.resolveStatusMeta('draft'), { tone: 'neutral', label: '草稿', raw: 'draft' });
  assert.deepEqual(fmt.resolveStatusMeta('awaiting_human_approval'), { tone: 'warning', label: '待审批', raw: 'awaiting_human_approval' });
  assert.deepEqual(fmt.resolveStatusMeta('rejected'), { tone: 'danger', label: '已驳回', raw: 'rejected' });
  assert.deepEqual(fmt.resolveStatusMeta('superseded'), { tone: 'neutral', label: '已作废', raw: 'superseded' });
  assert.deepEqual(fmt.resolveStatusMeta('installed'), { tone: 'success', label: '已安装', raw: 'installed' });
  assert.deepEqual(fmt.resolveStatusMeta('failed'), { tone: 'danger', label: '异常', raw: 'failed' });
});

test(
  'Chrome E2E (1440x900): Precision Daylight V2 governance gate, anti-squeeze auto-rail with AI FDE, Workshop switcher, and 360° Object View hoisted owner/contact chips',
  {
    skip: !process.env.WORKBENCH_CHROME && 'Set WORKBENCH_CHROME to run the real browser',
    timeout: 60_000,
  },
  async (t) => {
    const docV1 = precisionLabOntology('1.2.0');
    const docV2 = precisionLabOntology('1.3.0');
    const modelV1 = new Ontology(docV1);

    const pkg = packageSolution({
      solutionId: 'crm-command-center',
      version: '1.2.0',
      description: '聚焦核心商机推进、负责人与客户组织全景的受控 Workshop 应用',
      ontologyPackage: {
        format: 'eigos-ontology-package-v1',
        ontology: docV1.id,
        version: docV1.version,
        document: docV1,
        digest: modelV1.digest,
      },
      views: [
        { id: 'm-total', kind: 'metric', title: '全部商机', objectType: 'Opportunity' },
        { id: 'm-proposal', kind: 'metric', title: '方案报价中', objectType: 'Opportunity', where: { stage: 'proposal' } },
        { id: 'list-opps', kind: 'list', title: '活跃商机清单', objectType: 'Opportunity', columns: ['title', 'stage', 'amount'] },
        { id: 'detail-opp', kind: 'detail', title: '商机详情', objectType: 'Opportunity', columns: ['title', 'stage', 'amount', 'notes'] },
      ],
    });

    const f = await fixture();
    const root = await mkdtemp(join(tmpdir(), 'foundry-precision-v2-'));
    let server: ReturnType<typeof createServer> | undefined;
    let browser: Awaited<ReturnType<typeof chromium.launch>> | undefined;
    let context: Awaited<ReturnType<NonNullable<typeof browser>['newContext']>> | undefined;
    let page: Awaited<ReturnType<NonNullable<typeof context>['newPage']>> | undefined;

    // Single deterministic LIFO cleanup: close browser before tearing down keep-alive HTTP sockets and Postgres schema.
    t.after(async () => {
      await page?.close().catch(() => {});
      await context?.close().catch(() => {});
      await browser?.close().catch(() => {});
      server?.closeAllConnections?.();
      if (server?.listening) {
        await new Promise<void>((resolve) => server!.close(() => resolve()));
      }
      await rm(root, { recursive: true, force: true }).catch(() => {});
      await f.close().catch(() => {});
    });

    const orgId = 'precision-org';
    const adminUser = { owner: 'user:precision-admin', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] };
    await setGrants(f.db, adminUser.owner, [
      ...businessGrants(modelV1),
      ...(['edit_definition', 'manage_definition'] as const).map((permission) => ({ resource: docV1.id, permission })),
    ]);

    const admin = await Access.load(f.db, adminUser);
    await new Organizations(f.db).create(admin, { id: orgId, displayName: 'Precision 团队', members: [] });
    await admin.refresh();
    const orgAccess = admin.forOrganization(orgId);
    const capabilities = assembleRuntime(f.db, [], new Map(), new Map());

    const installed = await new SolutionInstaller(f.db, {
      dataConnections: { snapshotStorageRoot: root, allowedInputRoots: [root] },
    }).install(orgAccess, new Metadata(f.db, docV1.id), capabilities, orgAccess, pkg, {
      format: 'mdn-solution-overlay-v1',
      customerId: orgId,
      organizationId: orgId,
    });

    // Seed live Opportunity + Person + Organization objects and links
    const objects = new Objects(f.db, installed.model, orgAccess);
    await objects.create({ type: 'Person', id: 'p-owner' }, { id: 'p-owner', name: '陈思远', role: '华东销售总监', email: 'siyuan@precision.example' });
    await objects.create({ type: 'Person', id: 'p-contact' }, { id: 'p-contact', name: '林致远', role: '客户采购副总裁', email: 'zhiyuan@starlight.example' });
    await objects.create({ type: 'Organization', id: 'org-starlight' }, { id: 'org-starlight', name: '星河智能科技', industry: '高端制造' });
    await objects.create(
      { type: 'Opportunity', id: 'opp-starlight' },
      { id: 'opp-starlight', title: '星河智能年度平台采购', stage: 'proposal', amount: 680000, notes: '预计本月完成商务终审', currency: 'CNY' },
    );
    await objects.create(
      { type: 'Opportunity', id: 'opp-unassigned' },
      { id: 'opp-unassigned', title: '新芽医疗未指派商机', stage: 'discovery', amount: 220000, notes: '待指派负责人' },
    );
    await objects.link({
      type: 'OpportunityOwnerPerson',
      from: { type: 'Opportunity', id: 'opp-starlight' },
      to: { type: 'Person', id: 'p-owner' },
    });
    await objects.link({
      type: 'OpportunityPrimaryContact',
      from: { type: 'Opportunity', id: 'opp-starlight' },
      to: { type: 'Person', id: 'p-contact' },
    });
    await objects.link({
      type: 'OpportunityOrganization',
      from: { type: 'Opportunity', id: 'opp-starlight' },
      to: { type: 'Organization', id: 'org-starlight' },
    });

    // Seed Bundle Evaluation Policies + Candidate Bundles (approved, draft, superseded)
    const bundlesSvc = new CandidateBundles(f.db, { snapshotStorageRoot: root, allowedInputRoots: [root] });
    await bundlesSvc.setPolicy(orgAccess, installed.model, {
      requiredPolicies: [
        { policy: 'precision-static-gate', evaluatorKind: 'static_check' },
        { policy: 'precision-eval-suite', evaluatorKind: 'agent_eval' },
      ],
    });
    const meta = new Metadata(f.db, docV1.id);
    const preparedV2 = await meta.prepare(docV2, capabilities, orgAccess);
    const sha = (s: string) => createHash('sha256').update(s).digest('hex');

    const bundleSuperseded = await bundlesSvc.create(orgAccess, preparedV2, {
      name: 'precision-lab-v1.2.1-rc1',
      ontologyRelease: preparedV2.release,
      agentConfigDigest: sha('rc1'),
    });
    await bundlesSvc.supersede(orgAccess, installed.model, bundleSuperseded.bundleDigest);

    const bundleApproved = await bundlesSvc.create(orgAccess, preparedV2, {
      name: 'precision-lab-v1.3.0-approved',
      ontologyRelease: preparedV2.release,
      agentConfigDigest: sha('rc2'),
    });
    await bundlesSvc.recordEvaluation(orgAccess, preparedV2, {
      bundleDigest: bundleApproved.bundleDigest,
      policy: 'precision-static-gate',
      evaluatorKind: 'static_check',
      passed: true,
      checks: [{ name: 'schema-lint', passed: true }],
    });
    await bundlesSvc.recordEvaluation(orgAccess, preparedV2, {
      bundleDigest: bundleApproved.bundleDigest,
      policy: 'precision-eval-suite',
      evaluatorKind: 'agent_eval',
      passed: true,
      checks: [{ name: 'crm-eval', passed: true }],
    });

    await bundlesSvc.create(orgAccess, preparedV2, {
      name: 'precision-lab-v1.3.1-draft',
      ontologyRelease: preparedV2.release,
      agentConfigDigest: sha('rc3'),
    });

    const token = 'precision-v2-token-'.repeat(3);
    server = createServer().listen(0, '127.0.0.1');
    await once(server, 'listening');
    const origin = 'http://127.0.0.1:' + (server.address() as AddressInfo).port;

    const config = readConfig({
      DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
      PUBLIC_URL: origin,
      EIGOS_AUTH_MODE: 'development',
      EIGOS_DEV_TOKEN: token,
    });
    const host = createHostApp(
      config,
      f.db,
      { ...capabilities, projectTaskResult: (v) => v },
      docV1.id,
      async () => adminUser,
      undefined,
      { dataConnections: { snapshotStorageRoot: root, allowedInputRoots: [root] } },
    );
    server.on('request', host.app);

    browser = await chromium.launch({
      executablePath: process.env.WORKBENCH_CHROME || undefined,
      headless: true,
      args: ['--no-sandbox', '--disable-dev-shm-usage'],
    });
    context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
    page = await context.newPage();
    page.setDefaultTimeout(15_000);
    page.setDefaultNavigationTimeout(15_000);

    const pageErrors: string[] = [];
    const failedHttp: string[] = [];
    page.on('pageerror', (err) => pageErrors.push(err.message));
    page.on('response', (res) => {
      if (res.status() >= 400 && !res.url().includes('favicon')) {
        failedHttp.push(`${res.status()} ${res.url()}`);
      }
    });

    await page.goto(`${origin}/workbench/`);
    await page.locator('#welcome-connect').click();
    await page.locator('#login input[type=password]').fill(token);
    await page.locator('#login').getByRole('button', { name: '连接', exact: true }).click();
    await page.locator('#definition-status[data-release]').waitFor();
    await page.locator('#organization-scope').selectOption(orgId);

    // 1. Object Explorer 360° Object View + Hoisted Owner / Contact / Org Chips
    // Each amount shows in the currency its own object records; an object without one falls back to the format's USD.
    await page.locator('#main table').getByText('¥680,000.00', { exact: true }).waitFor({ state: 'visible' });
    await page.locator('#main table').getByText('US$220,000.00', { exact: true }).waitFor({ state: 'visible' });
    await page.locator('#main table').getByText('星河智能年度平台采购').first().click();
    await page.locator('.inspector-card h2', { hasText: '星河智能年度平台采购' }).waitFor({ state: 'visible' });
    await page.locator('.inspector-props').getByText('¥680,000.00', { exact: true }).waitFor({ state: 'visible' });
    const keyLinksStrip = page.locator('[data-testid="obj360-key-links"]');
    await keyLinksStrip.waitFor({ state: 'visible' });

    // Must hoist owner, primary contact, and customer organization chips right above property grid
    await keyLinksStrip.locator('[data-testid="key-link-chip"][data-link-name="ownerPerson"]', { hasText: '陈思远' }).waitFor({ state: 'visible' });
    await keyLinksStrip.locator('[data-testid="key-link-chip"][data-link-name="primaryContact"]', { hasText: '林致远' }).waitFor({ state: 'visible' });
    await keyLinksStrip.locator('[data-testid="key-link-chip"][data-link-name="organization"]', { hasText: '星河智能科技' }).waitFor({ state: 'visible' });

    // Must render honest empty pill + quick assign button for unpopulated stakeholders link
    const emptyStakeholder = keyLinksStrip.locator('[data-testid="key-link-empty"][data-link-name="stakeholders"]');
    await emptyStakeholder.waitFor({ state: 'visible' });
    assert.ok((await emptyStakeholder.textContent())?.includes('未关联'));
    await emptyStakeholder.locator('[data-testid="key-link-assign-btn"]').waitFor({ state: 'visible' });

    const shotDir = process.env.CAPTURE_V2_SHOTS?.trim();
    if (shotDir) mkdirSync(shotDir, { recursive: true });
    const maybeShot = async (name: string) => {
      if (!shotDir) return;
      await page.waitForTimeout(200);
      await page.screenshot({ path: join(shotDir, name), fullPage: false });
    };

    // Verify summary strip sits ABOVE .inspector-props vertically
    const stripAboveProps = await page.evaluate(() => {
      const strip = document.querySelector('[data-testid="obj360-key-links"]')?.getBoundingClientRect();
      const props = document.querySelector('.inspector-props')?.getBoundingClientRect();
      return Boolean(strip && props && strip.bottom <= props.top + 4);
    });
    assert.equal(stripAboveProps, true, 'Hoisted key links strip must render above .inspector-props');
    await maybeShot('live-object-view-360.png');

    // Clicking a hoisted Person chip navigates directly to that Person's 360° Object View!
    await keyLinksStrip.locator('[data-testid="key-link-chip"][data-link-name="primaryContact"]').click();
    await page.locator('.inspector-card h2', { hasText: '林致远' }).waitFor({ state: 'visible' });
    await page.locator('.inspector-card').getByText('客户采购副总裁').waitFor({ state: 'visible' });
    const backBtn = page.locator('[data-testid="obj360-back-btn"]');
    await backBtn.waitFor({ state: 'visible' });
    assert.ok((await backBtn.textContent())?.includes('星河智能年度平台采购'));

    // Navigate back to Opportunity via breadcrumb & verify empty-owner quick assign opens Action dialog
    await backBtn.click();
    await page.locator('.inspector-card h2', { hasText: '星河智能年度平台采购' }).waitFor({ state: 'visible' });
    await page.locator('#main table').getByText('新芽医疗未指派商机').first().click();
    const emptyOwner = page.locator('[data-testid="obj360-key-links"] [data-testid="key-link-empty"][data-link-name="ownerPerson"]');
    await emptyOwner.waitFor({ state: 'visible' });
    assert.ok((await emptyOwner.textContent())?.includes('负责人：未指派'));
    await emptyOwner.locator('[data-testid="key-link-assign-btn"]').click();
    await page.locator('#editor[open]').waitFor({ state: 'visible' });
    await page.locator('#editor button[aria-label="关闭"]').click();
    await page.locator('#editor[open]').waitFor({ state: 'hidden' });

    // 2. Workshop App Switcher (业务应用)
    await page.getByRole('button', { name: '业务应用', exact: true }).click();
    await page.locator('.app-card').waitFor({ state: 'visible' });
    await page.getByRole('button', { name: '打开应用', exact: true }).click();
    await page.locator('[data-testid="workshop-app-switcher"]').waitFor({ state: 'visible' });
    await page.locator('[data-testid="workshop-app-switcher"] .app-pill.active').waitFor({ state: 'visible' });
    await maybeShot('live-workshop.png');

    // 3. Governance & Gate Page Overhaul (变更与门禁)
    await page.getByRole('button', { name: '变更与门禁', exact: true }).click();
    await page.getByRole('heading', { name: /变更与发布门禁/ }).waitFor({ state: 'visible' });

    const govText = (await page.locator('#main').textContent()) ?? '';
    assert.equal(govText.includes('D2 '), false, 'Governance page must NOT contain D2 prefix');
    assert.equal(govText.includes('D4a'), false, 'Governance page must NOT contain D4a prefix');

    // Cross-Layer Impact Analysis MUST be collapsed by default
    const impactBody = page.locator('[data-testid="impact-analysis-body"]');
    assert.equal(await impactBody.isVisible(), false, '跨层影响分析 must be collapsed by default');

    // Click to expand & verify dynamic active-ontology placeholders (NO FlightWatch!)
    await page.locator('[data-testid="impact-analysis-toggle"]').click();
    await impactBody.waitFor({ state: 'visible' });
    const typePlaceholder = (await page.locator('[data-testid="impact-object-type-input"]').getAttribute('placeholder')) ?? '';
    const propPlaceholder = (await page.locator('[data-testid="impact-property-name-input"]').getAttribute('placeholder')) ?? '';
    assert.equal(typePlaceholder.includes('FlightWatch'), false, `ObjectType placeholder must NOT contain FlightWatch (got: ${typePlaceholder})`);
    assert.ok(typePlaceholder.includes('Opportunity'), `ObjectType placeholder should show active ontology type Opportunity (got: ${typePlaceholder})`);
    assert.ok(propPlaceholder.includes('title') || propPlaceholder.includes('stage'), `Property placeholder should show real Opportunity property (got: ${propPlaceholder})`);
    // Collapse back cleanly
    await page.locator('[data-testid="impact-analysis-toggle"]').click();
    await impactBody.waitFor({ state: 'hidden' });

    // Active policies inline strip renders Chinese evaluator labels
    const policyStripText = (await page.locator('[data-testid="active-policy-strip"]').textContent()) ?? '';
    assert.ok(policyStripText.includes('precision-static-gate') && policyStripText.includes('静态校验'));
    assert.ok(policyStripText.includes('precision-eval-suite') && policyStripText.includes('评测套件'));

    // Candidate Bundles table renders copyable 8-char digest chips, non-wrapping Chinese pills, and UTC ISO tooltips
    const bundlesTable = page.locator('[data-testid="candidate-bundles-table"]');
    await bundlesTable.waitFor({ state: 'visible' });
    const firstDigestText = ((await bundlesTable.locator('.hash-chip-text').first().textContent()) ?? '').trim();
    assert.equal(firstDigestText.length, 8, `Digest chip must be 8 chars (got: ${firstDigestText})`);
    const firstTimeTitle = (await bundlesTable.locator('time.val-time').first().getAttribute('title')) ?? '';
    assert.match(firstTimeTitle, /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/, `Timestamp tooltip must be exact UTC ISO (got: ${firstTimeTitle})`);
    await bundlesTable.locator('.status-pill', { hasText: '草稿' }).first().waitFor({ state: 'visible' });
    await bundlesTable.locator('.status-pill', { hasText: '已作废' }).first().waitFor({ state: 'visible' });

    // Check overflow menu opens cleanly without clipping
    await bundlesTable.locator('.btn-more').first().click();
    await page.locator('.row-dropdown-menu.open').first().waitFor({ state: 'visible' });
    await page.keyboard.press('Escape');
    await page.locator('.row-dropdown-menu.open').waitFor({ state: 'hidden' });

    // Helper to check zero status-pill wrapping & zero horizontal document overflow
    const assertCleanGeometry = async (contextLabel: string) => {
      const geo = await page.evaluate(() => {
        const docOverflow = document.documentElement.scrollWidth > window.innerWidth + 1;
        const mainWidth = Math.round(document.querySelector('#main')?.getBoundingClientRect().width ?? 0);
        const sidebarWidth = Math.round(document.querySelector('.sidebar')?.getBoundingClientRect().width ?? 0);
        const pills = [...document.querySelectorAll('.status-pill')].map((el) => ({
          text: el.textContent?.trim() ?? '',
          height: Math.round(el.getBoundingClientRect().height),
        }));
        const tallPills = pills.filter((p) => p.height > 34);
        return { docOverflow, mainWidth, sidebarWidth, pillCount: pills.length, tallPills };
      });
      assert.equal(geo.docOverflow, false, `${contextLabel}: must have ZERO horizontal page overflow`);
      assert.ok(geo.pillCount > 0, `${contextLabel}: expected visible status pills`);
      assert.deepEqual(geo.tallPills, [], `${contextLabel}: status pills must stay single-line <= 34px`);
      return geo;
    };

    const beforeAiGeo = await assertCleanGeometry('Governance without AI FDE');
    assert.ok(beforeAiGeo.sidebarWidth >= 200, `Expanded sidebar should be >= 200px (got ${beforeAiGeo.sidebarWidth}px)`);

    // 4. Adaptive 3-Column Anti-Squeeze: opening AI FDE auto-collapses sidebar to <= 72px icon rail
    await page.locator('#ai-fde-toggle').click();
    await page.locator('#ai-fde-drawer').waitFor({ state: 'visible', timeout: 15_000 });
    await page.waitForFunction(
      () => Math.round(document.querySelector('.sidebar')?.getBoundingClientRect().width ?? 999) <= 72,
      undefined,
      { timeout: 15_000 },
    );

    const withAiGeo = await assertCleanGeometry('Governance with AI FDE open');
    assert.ok(withAiGeo.sidebarWidth <= 72, `Sidebar must auto-collapse to <= 72px icon rail when AI FDE opens (got ${withAiGeo.sidebarWidth}px)`);
    assert.ok(withAiGeo.mainWidth >= 960, `Main workspace must remain >= 960px wide with AI FDE open at 1440px (got ${withAiGeo.mainWidth}px)`);
    await maybeShot('live-gate-ai-open.png');

    // Manual rail toggle overrides cleanly while AI FDE is open, then collapses back
    await page.locator('[data-testid="sidebar-rail-toggle"]').click();
    await page.waitForFunction(
      () => Math.round(document.querySelector('.sidebar')?.getBoundingClientRect().width ?? 0) >= 200,
      undefined,
      { timeout: 15_000 },
    );
    const manuallyExpandedWidth = await page.evaluate(() => Math.round(document.querySelector('.sidebar')?.getBoundingClientRect().width ?? 0));
    assert.ok(manuallyExpandedWidth >= 200, `Manual expand toggle must restore full sidebar (got ${manuallyExpandedWidth}px)`);

    await page.locator('[data-testid="sidebar-rail-toggle"]').click();
    await page.waitForFunction(
      () => Math.round(document.querySelector('.sidebar')?.getBoundingClientRect().width ?? 999) <= 72,
      undefined,
      { timeout: 15_000 },
    );
    const manuallyCollapsedWidth = await page.evaluate(() => Math.round(document.querySelector('.sidebar')?.getBoundingClientRect().width ?? 0));
    assert.ok(manuallyCollapsedWidth <= 72, `Manual collapse toggle must return to rail (got ${manuallyCollapsedWidth}px)`);

    // Closing AI FDE restores expanded sidebar automatically!
    await page.locator('#ai-fde-toggle').click();
    await page.locator('#ai-fde-drawer').waitFor({ state: 'hidden', timeout: 15_000 });
    await page.waitForFunction(
      () => Math.round(document.querySelector('.sidebar')?.getBoundingClientRect().width ?? 0) >= 200,
      undefined,
      { timeout: 15_000 },
    );
    const restoredSidebarWidth = await page.evaluate(() => Math.round(document.querySelector('.sidebar')?.getBoundingClientRect().width ?? 0));
    assert.ok(restoredSidebarWidth >= 200, `Closing AI FDE must restore expanded sidebar >= 200px (got ${restoredSidebarWidth}px)`);

    // 5. All 3 Palantir navigation sections (business, analysis, governance) remain accessible with 0 page errors
    const allNavPages: Array<[string, RegExp]> = [
      ['solutionViews', /业务应用|crm-command-center/],
      ['published', /已发布流程/],
      ['objects', /对象探索/],
      ['sqlStudio', /SQL Studio/],
      ['graph', /关系与模拟/],
      ['scenarios', /方案比较/],
      ['functionInvocations', /函数调用/],
      ['pipelines', /数据连接、管道与隔离行/],
      ['model', /本体建模/],
      ['rules', /规则与监测/],
      ['processes', /流程运行/],
      ['governanceBundles', /变更与发布门禁/],
      ['organizations', /组织与共享图谱作用域/],
    ];
    for (const [pageKey, headingPattern] of allNavPages) {
      const btn = page.locator(`.sidebar nav button[data-page="${pageKey}"]`);
      if (await btn.isVisible()) {
        await btn.click();
        await page.locator('#main h1', { hasText: headingPattern }).waitFor({ state: 'visible', timeout: 15_000 });
      }
    }

    assert.deepEqual(failedHttp, [], `Expected 0 HTTP >= 400 errors, got: ${failedHttp.join(' | ')}`);
    assert.deepEqual(pageErrors, [], `Expected 0 page errors, got: ${pageErrors.join(' | ')}`);
  },
);
