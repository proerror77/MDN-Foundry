import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { createConnection, type AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { pathToFileURL } from 'node:url';
import { test, type TestContext } from 'node:test';
import { chromium } from 'playwright-core';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { InputSnapshots } from '../packages/runtime/data-connections.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { SolutionInstaller, packageSolution } from '../packages/runtime/solution-packages.js';
import { installedSolutionViews, objectSyncStatus } from '../packages/runtime/solution-views.js';
import { fixture } from './platform-fixture.js';
import { closeBrowserHost, workbenchBrowser } from './workbench-browser.js';

function crmSolution() {
  const doc: OntologyDocument = {
    id: 'SalesOps', version: '1', interfaceTypes: [], linkTypes: [],
    functionTypes: [{ apiName: 'ReadLeads', description: 'Synthetic lead feed', parameters: {type:'object'}, returns: {type:'object'}, source:'LeadFeed' }],
    dataSources: [{ apiName:'LeadFeed', objectType:'Lead', function:'ReadLeads', properties:{id:'id', name:'name', status:'status'} }],
    objectTypes: [{ apiName: 'Lead', displayName: '线索', description: 'CRM lead', primaryKey: 'id',
      titleProperty: 'name', scope: 'organization', interfaces: {}, properties: Object.fromEntries(
        ['id', 'name', 'status'].map(name => [name, { description: name, required: true, schema: { type: 'string' } }])) }],
    actionTypes: [{ apiName: 'FollowUp', description: 'Record follow-up', parameters: { type: 'object',
      additionalProperties: false,
      properties: { lead: { type: 'object' } }, required: ['lead'] }, objectParameters: { lead: 'Lead' },
      submissionCriteria: [], rules: [{ op: 'editObject', object: { parameter: 'lead' },
        expectedRevision: { literal: 1 }, properties: { status: { literal: 'contacted' } } }],
      result: { type: 'Lead', id: { parameter: 'lead', path: ['id'] } } }],
  };
  const model = new Ontology(doc);
  const pkg = packageSolution({solutionId: 'crm', version: '1.0.0', description: 'Sales team workspace',
    ontologyPackage: {format: 'eigos-ontology-package-v1', ontology: doc.id, version: doc.version, document: doc, digest: model.digest},
    pipelineTemplates: [{ alias:'leads', name:'import-leads', version:'1.0.0', targetDatasource:'LeadFeed',
      definition:{primaryInput:'raw', inputs:[{alias:'raw',connectionName:'crm'}], steps:[], expectations:[]} }],
    views: [
      { id: 'leads', kind: 'list', title: '待跟进线索', objectType: 'Lead', columns: ['name'], where: { status: 'open' } },
      { id: 'card', kind: 'detail', title: '客户详情', objectType: 'Lead', columns: ['name', 'status'] },
      { id: 'update', kind: 'action_form', title: '登记跟进', action: 'FollowUp', objectType: 'Lead' },
      { id: 'approve', kind: 'approval_queue', title: '待处理', action: 'FollowUp', objectType: 'Lead', where: {status:'open'} },
      { id: 'open-count', kind: 'metric', title: '待跟进数', objectType: 'Lead', where: { status: 'open' } },
    ],
  });
  return { doc, model, pkg };
}

async function verifyCustomer(t: TestContext, customer: string, solution: ReturnType<typeof crmSolution>) {
  const { doc, model, pkg } = solution;
  const f = await fixture();
  t.after(f.close);
  const scopes = ['ontology:read','ontology:write'];
  const operator = { owner: customer + '-publisher', scopes };
  const seller = { owner: customer + '-seller', scopes };
  const viewer = { owner: customer + '-viewer', scopes: ['ontology:read'] };
  const operatorGrants = [...businessGrants(model),
    { resource: resource(doc.id, 'datasource', 'LeadFeed'), permission: 'ingest_source' as const },
    ...(['edit_definition','manage_definition'] as const).map(permission => ({resource: doc.id, permission}))];
  await setGrants(f.db, operator.owner, operatorGrants);
  await setGrants(f.db, seller.owner, businessGrants(model));
  await setGrants(f.db, viewer.owner, businessGrants(model).filter(grant => grant.permission !== 'read_source'));
  const admin = await Access.load(f.db, operator);
  const orgs = new Organizations(f.db);
  await orgs.create(admin, {id:customer, displayName:customer, members: [
    {memberOwner:seller.owner, role:'editor'}, {memberOwner:viewer.owner, role:'viewer'},
  ]});
  await admin.refresh();
  const org = admin.forOrganization(customer);
  const capabilities = assembleRuntime(f.db, doc.functionTypes, new Map([['ReadLeads', async () => ({})]]),
    new Map([['LeadFeed', { async assertCurrent() {}, async apply() { throw new Error('Unexpected source write'); } }]]));
  const root = await mkdtemp(join(tmpdir(), 'foundry-crm-sync-'));
  t.after(() => rm(root, { recursive:true, force:true }));
  const options = { snapshotStorageRoot:root, allowedInputRoots:[root] };
  const ref = {type:'Lead', id:customer + '-L1'};
  await writeFile(join(root,'leads.csv'), 'id,name,status\n' + ref.id + ',北辰,open\n');
  const meta = new Metadata(f.db, doc.id);
  const installer = new SolutionInstaller(f.db, {dataConnections: options});
  const installed = await installer.install(org, meta, capabilities, org, pkg,
    {format:'mdn-solution-overlay-v1',customerId:customer,organizationId:customer,
     dataConnections:[{name:'crm',kind:'file_csv',datasource:'LeadFeed',config:{path:'leads.csv'}}]});
  const objects = new Objects(f.db, installed.model, org);
  const observedAt = '2026-11-15T08:00:00.000Z';
  const snap = await new InputSnapshots(f.db,options).capture(org, installed.model, {connectionName:'crm', observedAt});
  const build = await new Pipelines(f.db,options).run(org, installed.model,
    {pipelineId:installed.pipelines.leads!.id, inputSnapshots:{raw:snap.id}, observedAt});
  assert.equal(build.state,'succeeded');
  assert.equal((await objects.query({type:'Lead'})).items.length,0);
  const reader = await Access.load(f.db, viewer);
  assert.deepEqual((await installedSolutionViews(f.db, reader, installed.model)).items, []);
  const limited = await installedSolutionViews(f.db, reader.forOrganization(customer), installed.model);
  assert.equal(limited.items.length,1);
  assert.ok(limited.items[0]!.views.some(view => view.kind === 'metric'));
  assert.ok(limited.items[0]!.views.every(view => !view.action && view.kind !== 'action_form'));
  assert.equal('details' in limited.items[0]!, false);
  const waiting = await objectSyncStatus(f.db, reader.forOrganization(customer), installed.model,
    {installationId:installed.installation.id, objectType:'Lead'});
  assert.deepEqual(waiting, {state:'waiting', capturedAt:observedAt, visibleAsOf:null});
  await t.test('member opens installed queue, submits action, sees receipt and refreshed count', {
    skip: !process.env.WORKBENCH_CHROME && 'Set WORKBENCH_CHROME to run the real browser',
  }, async t => {
    const token = 'sales-member-access-token-'.repeat(2);
    const operatorToken = 'sales-operator-access-token-'.repeat(2);
    const resources = workbenchBrowser(t);
    const server = createServer().listen(0, '127.0.0.1');
    resources.server = server;
    await once(server, 'listening');
    const origin = 'http://127.0.0.1:' + (server.address() as AddressInfo).port;
    const config = readConfig({DATABASE_URL:process.env.EIGOS_TEST_DATABASE_URL, PUBLIC_URL: origin,
      EIGOS_AUTH_MODE:'development', EIGOS_DEV_TOKEN:token,
      EIGOS_PIPELINE_SNAPSHOT_DIR:root, EIGOS_PIPELINE_INPUT_ROOTS:root});
    const host = createHostApp(config, f.db, {...capabilities, projectTaskResult: value => value}, doc.id,
      async supplied => { if (supplied === operatorToken) return operator; assert.equal(supplied, token); return seller; });
    server.on('request',host.app);
    const browser = await chromium.launch({executablePath:process.env.WORKBENCH_CHROME, headless:true});
    resources.browser = browser;
    const page = await browser.newPage();
    page.setDefaultTimeout(8000);
    const errors: string[] = [];
    page.on('pageerror', error => errors.push(error.message));
    page.on('response', async response => {
      if (!response.ok() && !response.url().endsWith('/favicon.ico')) {
        t.diagnostic(response.status() + ' ' + new URL(response.url()).pathname + ' ' + await response.text().catch(() => ''));
      }
    });
    await page.clock.install();
    await page.goto(origin + '/workbench/');
    await page.locator('#welcome-connect').click();
    await page.locator('#login input[type=password]').fill(token);
    await page.locator('#login').getByRole('button',{name:'连接',exact:true}).click();
    await page.locator('#login').waitFor({state:'hidden'}).catch(async error => {
      throw new Error(String(error) + ' ' + await page.locator('#notice').textContent() + ' ' + errors.join(', '));
    });
    await page.getByRole('button',{name:'业务应用'}).click();
    await page.getByText('当前作用域没有可用的业务应用。').waitFor();
    await page.locator('#organization-scope').selectOption(customer);
    await page.getByRole('button',{name:'打开应用'}).click();
    await page.getByText('等待索引', {exact:true}).waitFor();
    await page.getByText('没有符合条件的对象。').waitFor();
    assert.equal(await page.getByRole('button',{name:'重试索引'}).count(),0);
    const indexer = new Indexing(f.db);
    if (customer === 'north-sales') {
      await setGrants(f.db, operator.owner, operatorGrants.filter(g => g.permission !== 'ingest_source'));
      assert.equal(await indexer.runOne(), true);
      await setGrants(f.db, operator.owner, operatorGrants);
      await page.getByRole('button', {name:'刷新数据'}).click();
      await page.getByText('索引失败', {exact:true}).waitFor();
      const ops = await browser.newPage();
      await ops.goto(origin + '/workbench/');
      await ops.locator('#welcome-connect').click();
      await ops.locator('#login input[type=password]').fill(operatorToken);
      await ops.locator('#login').getByRole('button',{name:'连接',exact:true}).click();
      await ops.locator('#login').waitFor({state:'hidden'});
      await ops.locator('#organization-scope').selectOption(customer);
      await ops.getByRole('button',{name:'数据管道',exact:true}).click();
      const failedRow = ops.getByRole('row').filter({hasText:build.id.slice(0,8)});
      await failedRow.getByText('索引失败', {exact:true}).waitFor();
      await failedRow.getByRole('button',{name:'重试索引'}).click();
      await failedRow.getByText('等待索引', {exact:true}).waitFor();
      assert.equal((await indexer.inspect(org, installed.model, build.indexTxIds[0]!)).state, 'pending');
      await ops.close();
      await page.getByRole('button', {name:'刷新数据'}).click();
      await page.getByText('等待索引', {exact:true}).waitFor();
    }
    assert.equal(await indexer.runOne(),true);
    await page.getByText('已可查', {exact:true}).waitFor();
    await page.getByRole('cell',{name:'北辰'}).waitFor();
    await page.locator('[role="status"] time').last().waitFor();
    assert.equal(await page.locator('[role="status"] time').last().getAttribute('datetime'), observedAt);
    await page.getByRole('button',{name:ref.id,exact:true}).click();
    await page.getByRole('heading',{name:'客户详情 · ' + ref.id}).waitFor();
    await page.getByText('Lead · 修订 1', {exact:true}).waitFor();
    await page.locator('#main .surface').getByRole('button',{name:'登记跟进',exact:true}).click();
    assert.equal(await page.getByLabel(/^expectedRevision/).count(), 0);
    await page.getByRole('button',{name:'提交操作'}).click();
    await page.getByText('操作已提交 · FollowUp').waitFor();
    await page.getByText(/^回执 [a-f0-9-]{36}$/).waitFor();
    await page.getByText('没有符合条件的对象。').waitFor();
    assert.equal((await objects.read(ref)).properties.status,'contacted');
    await page.getByRole('button',{name:'待跟进数'}).click();
    await page.locator('#main section p').getByText('0',{exact:true}).waitFor();
    if (customer === 'south-sales') {
      // The visible observation timestamp is unchanged even though another batch added a row between polls.
      await writeFile(join(root,'leads.csv'), 'id,name,status\nL-2,新客户,open\n');
      const another = await new InputSnapshots(f.db,options).capture(org, installed.model, {connectionName:'crm', observedAt});
      await new Pipelines(f.db,options).run(org, installed.model,
        {pipelineId:installed.pipelines.leads!.id, inputSnapshots:{raw:another.id}, observedAt});
      assert.equal(await indexer.runOne(),true);
      await page.clock.fastForward(31000);
      await page.locator('#main section p').getByText('1',{exact:true}).waitFor();
      assert.equal(await page.locator('[role="status"] time').last().getAttribute('datetime'), observedAt);
    }
    // The user can still read Leads, but a retired installation must not keep serving its old view.
    await f.db.query(`UPDATE ${f.db.schema}.solution_installations SET state='superseded' WHERE id=$1`, [installed.installation.id]);
    await page.getByRole('button',{name:'刷新数据'}).click();
    await page.getByText('此视图已不可用。', {exact:true}).waitFor();
    assert.deepEqual(errors, []);
  });
}

test('the same installed CRM views and Action run with independent customer overlays and identities', async t => {
  const solution = crmSolution();
  for (const customer of ['north-sales', 'south-sales']) {
    await t.test(customer, customerTest => verifyCustomer(customerTest, customer, solution));
  }
});

test('solution-views helpers pre-fill expectedRevision only for object-bound actions declaring it', async () => {
  const mod = await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/solution-views.js')).href) as {
    schemaHasProperty: (schema: unknown, name: string) => boolean;
    buildActionInitial: (action: unknown, object: unknown) => Record<string, unknown>;
  };
  const obj = { ref: { type: 'Commitment', id: 'c-1' }, revision: 4, properties: { status: 'open' } };

  // Pre-fills both objectInputs and expectedRevision when declared in parameters.properties
  assert.deepEqual(
    mod.buildActionInitial(
      {
        name: 'FulfillCommitment',
        objectInputs: ['commitment'],
        parameters: {
          type: 'object',
          additionalProperties: false,
          properties: {
            commitment: { type: 'object' },
            expectedRevision: { type: 'integer', minimum: 1 },
          },
          required: ['commitment', 'expectedRevision'],
        },
      },
      obj,
    ),
    { commitment: { type: 'Commitment', id: 'c-1' }, expectedRevision: 4 },
  );

  // Supports revision === 0 (non-nullish)
  assert.deepEqual(
    mod.buildActionInitial(
      {
        name: 'Touch',
        objectInputs: ['item'],
        parameters: { type: 'object', properties: { item: { type: 'object' }, expectedRevision: { type: 'integer' } } },
      },
      { ...obj, revision: 0 },
    ),
    { item: { type: 'Commitment', id: 'c-1' }, expectedRevision: 0 },
  );

  // Supports oneOf/anyOf top-level schemas declaring expectedRevision
  assert.equal(
    mod.schemaHasProperty(
      { oneOf: [{ type: 'object', properties: { expectedRevision: { type: 'integer' } } }] },
      'expectedRevision',
    ),
    true,
  );

  // Does NOT inject expectedRevision when absent from schema (additionalProperties: false safety)
  const withoutRev = mod.buildActionInitial(
    {
      name: 'CommentOnly',
      objectInputs: ['commitment'],
      parameters: {
        type: 'object',
        additionalProperties: false,
        properties: { commitment: { type: 'object' }, note: { type: 'string' } },
        required: ['commitment'],
      },
    },
    obj,
  );
  assert.deepEqual(withoutRev, { commitment: { type: 'Commitment', id: 'c-1' } });
  assert.equal(Object.hasOwn(withoutRev, 'expectedRevision'), false);

  // Does NOT inject expectedRevision for non-object-bound actions (empty objectInputs) or missing object
  assert.deepEqual(
    mod.buildActionInitial(
      {
        name: 'CreateCommitment',
        objectInputs: [],
        parameters: { type: 'object', properties: { expectedRevision: { type: 'integer' } } },
      },
      obj,
    ),
    {},
  );
  assert.deepEqual(
    mod.buildActionInitial(
      {
        name: 'FulfillCommitment',
        objectInputs: ['commitment'],
        parameters: { type: 'object', properties: { commitment: { type: 'object' }, expectedRevision: { type: 'integer' } } },
      },
      undefined,
    ),
    {},
  );
});

test('Solution Views displays object.revision and pre-fills expectedRevision for revision-guarded actions end-to-end', {
  skip: !process.env.WORKBENCH_CHROME && 'Set WORKBENCH_CHROME to run the real browser',
}, async t => {
  const doc: OntologyDocument = {
    id: 'RevOps', version: '1', interfaceTypes: [], linkTypes: [],
    functionTypes: [], dataSources: [],
    objectTypes: [{
      apiName: 'Task', displayName: '任务', description: 'Work task', primaryKey: 'id',
      titleProperty: 'title', scope: 'organization', interfaces: {},
      properties: {
        id: { description: 'id', required: true, schema: { type: 'string' } },
        title: { description: 'title', required: true, schema: { type: 'string' } },
        status: { description: 'status', required: true, schema: { type: 'string' } },
      },
    }],
    actionTypes: [
      {
        apiName: 'RenameTask',
        description: 'Rename task with optimistic lock',
        parameters: {
          type: 'object',
          additionalProperties: false,
          properties: {
            task: { type: 'object' },
            expectedRevision: { type: 'integer', minimum: 1 },
            title: { type: 'string' },
          },
          required: ['task', 'expectedRevision', 'title'],
        },
        objectParameters: { task: 'Task' },
        submissionCriteria: [],
        rules: [{
          op: 'editObject',
          object: { parameter: 'task' },
          expectedRevision: { parameter: 'expectedRevision' },
          properties: { title: { parameter: 'title' } },
        }],
        result: { type: 'Task', id: { parameter: 'task', path: ['id'] } },
      },
      {
        apiName: 'TouchNoRev',
        description: 'Action without expectedRevision and strict additionalProperties',
        parameters: {
          type: 'object',
          additionalProperties: false,
          properties: {
            task: { type: 'object' },
            title: { type: 'string' },
          },
          required: ['task', 'title'],
        },
        objectParameters: { task: 'Task' },
        submissionCriteria: [],
        rules: [{
          op: 'editObject',
          object: { parameter: 'task' },
          expectedRevision: { literal: 2 },
          properties: { title: { parameter: 'title' } },
        }],
        result: { type: 'Task', id: { parameter: 'task', path: ['id'] } },
      },
      {
        apiName: 'CompleteTask',
        description: 'Complete task with optimistic lock',
        parameters: {
          type: 'object',
          additionalProperties: false,
          properties: {
            task: { type: 'object' },
            expectedRevision: { type: 'integer', minimum: 1 },
          },
          required: ['task', 'expectedRevision'],
        },
        objectParameters: { task: 'Task' },
        submissionCriteria: [],
        rules: [{
          op: 'editObject',
          object: { parameter: 'task' },
          expectedRevision: { parameter: 'expectedRevision' },
          properties: { status: { literal: 'done' } },
        }],
        result: { type: 'Task', id: { parameter: 'task', path: ['id'] } },
      },
    ],
  };
  const model = new Ontology(doc);
  const pkg = packageSolution({
    solutionId: 'tasks-rev', version: '1.0.0', description: 'Revision-guarded task workspace',
    ontologyPackage: { format: 'eigos-ontology-package-v1', ontology: doc.id, version: doc.version, document: doc, digest: model.digest },
    views: [
      { id: 'open-tasks', kind: 'list', title: '进行中任务', objectType: 'Task', columns: ['title', 'status'], where: { status: 'open' } },
      { id: 'task-detail', kind: 'detail', title: '任务详情', objectType: 'Task', columns: ['title', 'status'] },
      { id: 'rename-task', kind: 'action_form', title: '重命名任务', action: 'RenameTask', objectType: 'Task' },
      { id: 'touch-no-rev', kind: 'action_form', title: '无版本重命名', action: 'TouchNoRev', objectType: 'Task' },
      { id: 'complete-queue', kind: 'approval_queue', title: '待完成队列', action: 'CompleteTask', objectType: 'Task', where: { status: 'open' } },
    ],
  });

  const f = await fixture();
  const resources = workbenchBrowser(t, f.close);
  const customer = 'rev-customer';
  const scopes = ['ontology:read', 'ontology:write'];
  const operator = { owner: customer + '-publisher', scopes };
  const member = { owner: customer + '-member', scopes };
  await setGrants(f.db, operator.owner, [
    ...businessGrants(model),
    ...(['edit_definition', 'manage_definition'] as const).map(permission => ({ resource: doc.id, permission })),
  ]);
  await setGrants(f.db, member.owner, businessGrants(model));
  const admin = await Access.load(f.db, operator);
  const orgs = new Organizations(f.db);
  await orgs.create(admin, { id: customer, displayName: customer, members: [{ memberOwner: member.owner, role: 'editor' }] });
  await admin.refresh();
  const org = admin.forOrganization(customer);
  const capabilities = assembleRuntime(f.db, doc.functionTypes, new Map(), new Map());
  const meta = new Metadata(f.db, doc.id);
  const root = await mkdtemp(join(tmpdir(), 'foundry-rev-views-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const installer = new SolutionInstaller(f.db, { dataConnections: { snapshotStorageRoot: root, allowedInputRoots: [root] } });
  const installed = await installer.install(org, meta, capabilities, org, pkg, {
    format: 'mdn-solution-overlay-v1', customerId: customer, organizationId: customer,
  });
  const objects = new Objects(f.db, installed.model, org);
  const taskRef = { type: 'Task', id: 'T-1' };
  await objects.create(taskRef, { id: 'T-1', title: '初始任务', status: 'open' });
  assert.equal((await objects.read(taskRef)).revision, 1);

  const token = 'rev-member-access-token-'.repeat(2);
  const server = createServer().listen(0, '127.0.0.1');
  resources.server = server;
  await once(server, 'listening');
  const origin = 'http://127.0.0.1:' + (server.address() as AddressInfo).port;
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL, PUBLIC_URL: origin,
    EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: token,
  });
  const host = createHostApp(config, f.db, { ...capabilities, projectTaskResult: value => value }, doc.id,
    async supplied => { assert.equal(supplied, token); return member; });
  server.on('request', host.app);

  const browser = await chromium.launch({ executablePath: process.env.WORKBENCH_CHROME, headless: true });
  resources.browser = browser;
  const page = await browser.newPage();
  page.setDefaultTimeout(8000);
  const errors: string[] = [];
  const actionPayloads: Array<{ action: string; input: Record<string, unknown> }> = [];
  page.on('pageerror', error => errors.push(error.message));
  page.on('request', req => {
    if (req.method() === 'POST' && new URL(req.url()).pathname === '/ontology/actions') {
      actionPayloads.push(req.postDataJSON() as { action: string; input: Record<string, unknown> });
    }
  });

  await page.goto(origin + '/workbench/');
  await page.locator('#welcome-connect').click();
  await page.locator('#login input[type=password]').fill(token);
  await page.locator('#login').getByRole('button', { name: '连接', exact: true }).click();
  await page.locator('#login').waitFor({ state: 'hidden' });
  await page.getByRole('button', { name: '业务应用' }).click();
  await page.locator('#organization-scope').selectOption(customer);
  await page.getByRole('button', { name: '打开应用' }).click();

  // 1. Detail view displays object.revision and revision-guarded action pre-fills both task & expectedRevision
  await page.getByRole('button', { name: 'T-1', exact: true }).click();
  await page.getByRole('heading', { name: '任务详情 · T-1' }).waitFor();
  await page.getByText('Task · 修订 1', { exact: true }).waitFor();
  await page.locator('#main .surface').getByRole('button', { name: '重命名任务', exact: true }).click();
  assert.deepEqual(JSON.parse(await page.getByLabel('task *').inputValue()), taskRef);
  assert.equal(await page.getByLabel('expectedRevision *').inputValue(), '1');
  // Submit without typing into expectedRevision
  await page.getByLabel('title *').fill('已改名任务');
  await page.getByRole('button', { name: '提交操作' }).click();
  await page.getByText('操作已提交 · RenameTask').waitFor();
  await page.getByRole('cell', { name: '已改名任务' }).waitFor();
  assert.equal((await objects.read(taskRef)).revision, 2);
  assert.deepEqual(actionPayloads.at(-1)?.input, { task: taskRef, expectedRevision: 1, title: '已改名任务' });

  // 2. Re-inspecting shows updated revision 2; strict action without expectedRevision omits it
  await page.getByRole('button', { name: 'T-1', exact: true }).click();
  await page.getByText('Task · 修订 2', { exact: true }).waitFor();
  await page.locator('#main .surface').getByRole('button', { name: '无版本重命名', exact: true }).click();
  assert.deepEqual(JSON.parse(await page.getByLabel('task *').inputValue()), taskRef);
  assert.equal(await page.getByLabel(/^expectedRevision/).count(), 0);
  await page.getByLabel('title *').fill('再次改名任务');
  await page.getByRole('button', { name: '提交操作' }).click();
  await page.getByText('操作已提交 · TouchNoRev').waitFor();
  await page.getByRole('cell', { name: '再次改名任务' }).waitFor();
  assert.equal((await objects.read(taskRef)).revision, 3);
  assert.deepEqual(actionPayloads.at(-1)?.input, { task: taskRef, title: '再次改名任务' });
  assert.equal(Object.hasOwn(actionPayloads.at(-1)!.input, 'expectedRevision'), false);

  // 3. External edit advances revision to 4; manual 刷新数据 clears stale detail so re-inspect reads revision 4
  await page.getByRole('button', { name: 'T-1', exact: true }).click();
  await page.getByText('Task · 修订 3', { exact: true }).waitFor();
  await objects.edit(taskRef, 3, { title: '外部更新任务' });
  assert.equal((await objects.read(taskRef)).revision, 4);
  await page.getByRole('button', { name: '刷新数据' }).click();
  await page.getByRole('cell', { name: '外部更新任务' }).waitFor();
  assert.equal(await page.getByText('Task · 修订 3', { exact: true }).count(), 0);

  // 4. approval_queue auto-opens revision-guarded CompleteTask with expectedRevision=4 and submits cleanly
  await page.getByRole('button', { name: '待完成队列', exact: true }).click();
  await page.getByRole('button', { name: 'T-1', exact: true }).click();
  await page.getByText('Task · 修订 4', { exact: true }).waitFor();
  assert.deepEqual(JSON.parse(await page.getByLabel('task *').inputValue()), taskRef);
  assert.equal(await page.getByLabel('expectedRevision *').inputValue(), '4');
  await page.getByRole('button', { name: '提交操作' }).click();
  await page.getByText('操作已提交 · CompleteTask').waitFor();
  await page.getByText('没有符合条件的对象。').waitFor();
  const completed = await objects.read(taskRef);
  assert.equal(completed.properties.status, 'done');
  assert.equal(completed.revision, 5);
  assert.deepEqual(actionPayloads.at(-1)?.input, { task: taskRef, expectedRevision: 4 });
  assert.deepEqual(errors, []);
});

test('Workshop redesign helpers classify views, avoid landing on lonely metrics, and format readable values', async () => {
  const sv = await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/solution-views.js')).href) as {
    classifySolutionViews: (views: unknown[]) => {
      metrics: Array<{ id: string }>;
      worklists: Array<{ id: string }>;
      primaryTabs: Array<{ id: string }>;
    };
    pickDefaultView: (views: unknown[]) => { id: string } | null;
    findTargetViewForMetric: (metric: unknown, views: unknown[]) => { id: string } | null;
  };
  const fmt = await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/format.js')).href) as {
    isIsoTimestamp: (v: unknown) => boolean;
    formatTimestamp: (v: string) => string;
    resolveStatusMeta: (v: unknown, opts?: { key?: string }) => { tone: string; label: string; raw: string } | null;
    extractObjectTitle: (obj: unknown, preferredKey?: string) => { key: string; text: string } | null;
  };

  // Even when metric views appear first, default view lands on the first worklist and primaryTabs excludes detail/object-bound action_form
  const views = [
    { id: 'm1', kind: 'metric', title: '待跟进', objectType: 'Task', where: { status: 'follow_up_due' } },
    { id: 'm2', kind: 'metric', title: '待审批', objectType: 'Commitment', where: { status: 'pending_approval' } },
    { id: 'd1', kind: 'detail', title: '任务详情', objectType: 'Task', columns: ['title', 'status'] },
    { id: 'a1', kind: 'action_form', title: '更新任务', objectType: 'Task', action: { name: 'Update', objectInputs: ['task'] } },
    { id: 'a2', kind: 'action_form', title: '新建任务', objectType: 'Task', action: { name: 'Create', objectInputs: [] } },
    { id: 'l1', kind: 'list', title: '任务列表', objectType: 'Task', columns: ['title', 'status'], where: { status: 'follow_up_due' } },
    { id: 'q1', kind: 'approval_queue', title: '审批队列', objectType: 'Commitment', columns: ['title', 'status'], where: { status: 'pending_approval' } },
  ];
  const classified = sv.classifySolutionViews(views);
  assert.deepEqual(classified.metrics.map(v => v.id), ['m1', 'm2']);
  assert.deepEqual(classified.primaryTabs.map(v => v.id), ['l1', 'q1', 'a2']);
  assert.equal(sv.pickDefaultView(views)?.id, 'l1');
  assert.equal(sv.findTargetViewForMetric(views[0], views)?.id, 'l1');
  assert.equal(sv.findTargetViewForMetric(views[1], views)?.id, 'q1');

  // Fallback when solution has only metric/detail views
  const metricOnly = [{ id: 'only-m', kind: 'metric', title: '总数', objectType: 'Task' }];
  assert.equal(sv.pickDefaultView(metricOnly)?.id, 'only-m');
  assert.deepEqual(sv.classifySolutionViews(metricOnly).primaryTabs.map(v => v.id), ['only-m']);

  // Readable formatting helpers
  assert.equal(fmt.isIsoTimestamp('2026-12-06T13:30:21.662Z'), true);
  assert.equal(fmt.isIsoTimestamp('not-a-timestamp'), false);
  assert.match(fmt.formatTimestamp('2026-12-06T13:30:21.662Z'), /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}$/);
  assert.equal(fmt.resolveStatusMeta('follow_up_due', { key: 'status' })?.tone, 'warning');
  assert.equal(fmt.resolveStatusMeta('completed', { key: 'status' })?.tone, 'success');
  assert.equal(fmt.resolveStatusMeta('failed', { key: 'status' })?.tone, 'danger');
  assert.deepEqual(
    fmt.extractObjectTitle({ ref: { type: 'Task', id: 'task-ftask-09406b1ef2d8abc504' }, properties: { title: '季度复盘' } }),
    { key: 'title', text: '季度复盘' },
  );
});

test('Workshop renders multi-metric KPI overview strip, lands on worklist instead of metric, and displays master-detail inspector with status pills & formatted timestamps', {
  skip: !process.env.WORKBENCH_CHROME && 'Set WORKBENCH_CHROME to run the real browser',
}, async t => {
  const doc: OntologyDocument = {
    id: 'WorkshopUx', version: '1', interfaceTypes: [], linkTypes: [], functionTypes: [], dataSources: [],
    objectTypes: [{
      apiName: 'FollowUp', displayName: '跟进项', description: 'Follow-up item', primaryKey: 'id',
      titleProperty: 'title', scope: 'organization', interfaces: {},
      properties: {
        id: { description: 'id', required: true, schema: { type: 'string' } },
        title: { description: 'title', required: true, schema: { type: 'string' } },
        status: { description: 'status', required: true, schema: { type: 'string' } },
        dueAt: { description: 'dueAt', required: false, schema: { type: 'string', format: 'date-time' } },
      },
    }],
    actionTypes: [],
  };
  const model = new Ontology(doc);
  const pkg = packageSolution({
    solutionId: 'workshop-ux', version: '2.0.0', description: 'Multi-metric workshop UX',
    ontologyPackage: { format: 'eigos-ontology-package-v1', ontology: doc.id, version: doc.version, document: doc, digest: model.digest },
    views: [
      { id: 'm-due', kind: 'metric', title: '待跟进数', objectType: 'FollowUp', where: { status: 'follow_up_due' } },
      { id: 'm-done', kind: 'metric', title: '已完成数', objectType: 'FollowUp', where: { status: 'completed' } },
      { id: 'list-all', kind: 'list', title: '全部跟进项', objectType: 'FollowUp', columns: ['title', 'status', 'dueAt'] },
      { id: 'list-due', kind: 'list', title: '待跟进清单', objectType: 'FollowUp', columns: ['title', 'status', 'dueAt'], where: { status: 'follow_up_due' } },
      { id: 'detail-item', kind: 'detail', title: '跟进详情', objectType: 'FollowUp', columns: ['title', 'status', 'dueAt'] },
    ],
  });

  const f = await fixture();
  const resources = workbenchBrowser(t, f.close);
  const customer = 'ux-org';
  const adminUser = { owner: 'ux-admin', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, adminUser.owner, [
    ...businessGrants(model),
    ...(['edit_definition', 'manage_definition'] as const).map(permission => ({ resource: doc.id, permission })),
  ]);
  const admin = await Access.load(f.db, adminUser);
  await new Organizations(f.db).create(admin, { id: customer, displayName: 'UX Org', members: [] });
  await admin.refresh();
  const org = admin.forOrganization(customer);
  const capabilities = assembleRuntime(f.db, [], new Map(), new Map());
  const root = await mkdtemp(join(tmpdir(), 'foundry-ux-views-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const installed = await new SolutionInstaller(f.db, { dataConnections: { snapshotStorageRoot: root, allowedInputRoots: [root] } })
    .install(org, new Metadata(f.db, doc.id), capabilities, org, pkg, {
      format: 'mdn-solution-overlay-v1', customerId: customer, organizationId: customer,
    });
  const objects = new Objects(f.db, installed.model, org);
  await objects.create({ type: 'FollowUp', id: 'task-ftask-09406b1ef2d8abc504' }, {
    id: 'task-ftask-09406b1ef2d8abc504',
    title: '跟进战略客户交付验收',
    status: 'follow_up_due',
    dueAt: '2026-12-06T13:30:21.662Z',
  });
  await objects.create({ type: 'FollowUp', id: 'task-ftask-done-0001' }, {
    id: 'task-ftask-done-0001',
    title: '完成季度安全基线审计',
    status: 'completed',
    dueAt: '2026-12-05T09:00:00.000Z',
  });

  const token = 'ux-token-'.repeat(4);
  const server = createServer().listen(0, '127.0.0.1');
  resources.server = server;
  await once(server, 'listening');
  const origin = 'http://127.0.0.1:' + (server.address() as AddressInfo).port;
  const config = readConfig({ DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL, PUBLIC_URL: origin, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: token });
  const host = createHostApp(config, f.db, { ...capabilities, projectTaskResult: v => v }, doc.id, async () => adminUser);
  server.on('request', host.app);

  const browser = await chromium.launch({ executablePath: process.env.WORKBENCH_CHROME, headless: true });
  resources.browser = browser;
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
  page.setDefaultTimeout(8000);
  const errors: string[] = [];
  page.on('pageerror', err => errors.push(err.message));

  await page.goto(origin + '/workbench/');
  await page.locator('#welcome-connect').click();
  await page.locator('#login input[type=password]').fill(token);
  await page.locator('#login').getByRole('button', { name: '连接', exact: true }).click();
  await page.locator('#login').waitFor({ state: 'hidden' });
  await page.locator('#organization-scope').selectOption(customer);
  await page.getByRole('button', { name: '业务应用', exact: true }).click();

  // App Home renders cards (not bare table) with view breakdown
  await page.locator('.app-card').waitFor();
  await page.getByText('2 指标').waitFor();
  await page.getByRole('button', { name: '打开应用', exact: true }).click();

  // KPI strip renders BOTH metrics side-by-side with live counts while landing on worklist (NOT metric!)
  const kpiCards = page.locator('.kpi-strip .kpi-card');
  assert.equal(await kpiCards.count(), 2);
  await kpiCards.nth(0).getByText('1', { exact: true }).waitFor();
  await kpiCards.nth(1).getByText('1', { exact: true }).waitFor();

  // Primary tab bar excludes detail & metric views (shows only the 2 list views)
  assert.equal(await page.locator('.workshop-tabs .workshop-tab').count(), 2);

  // Table leads with human-readable title, renders status pills and concise formatted timestamps (no raw ISO string text)
  await page.locator('.obj-title', { hasText: '跟进战略客户交付验收' }).waitFor();
  await page.locator('.status-pill.tone-warning', { hasText: '待跟进' }).first().waitFor();
  const timeEl = page.locator('tbody time.val-time').first();
  await timeEl.waitFor();
  assert.match((await timeEl.textContent()) ?? '', /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}$/);

  // Master-detail inspector auto-populates right pane with structured property cards
  await page.locator('.workshop-inspector .inspector-props').waitFor();

  // Clicking first KPI card jumps straight to the matching filtered worklist (待跟进清单)
  await kpiCards.nth(0).click();
  await page.locator('.workshop-view-title h2', { hasText: '待跟进清单' }).waitFor();
  await page.locator('.workshop-view-title .badge', { hasText: '1 条记录' }).waitFor();
  await page.locator('tbody tr').first().waitFor();
  assert.equal(await page.locator('tbody tr').count(), 1);
  assert.deepEqual(errors, []);
});

test('browser teardown drains a preconnected socket even when Chrome close fails', async () => {
  const server = createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  const signal = AbortSignal.timeout(10000);
  const accepted = once(server, 'connection', { signal });
  const socket = createConnection((server.address() as AddressInfo).port, '127.0.0.1');
  const failure = new Error('browser close failed');
  let timedOut = false;
  let timeout: NodeJS.Timeout | undefined;
  try {
    await Promise.all([accepted, once(socket, 'connect', { signal })]);
    timeout = setTimeout(() => { timedOut = true; socket.destroy(); }, 3000);
    await assert.rejects(closeBrowserHost({ server, browser: { async close() {
      assert.equal(server.listening, true);
      throw failure;
    } } }), failure);
    assert.equal(server.listening, false);
    assert.equal(timedOut, false, 'teardown waited for the client-side fallback');
  } finally {
    clearTimeout(timeout);
    socket.destroy();
    server.close();
  }
});
