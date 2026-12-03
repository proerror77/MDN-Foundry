import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { test, type TestContext } from 'node:test';
import { chromium } from 'playwright-core';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { SolutionInstaller, packageSolution } from '../packages/runtime/solution-packages.js';
import { installedSolutionViews } from '../packages/runtime/solution-views.js';
import { fixture } from './platform-fixture.js';

function crmSolution() {
  const doc: OntologyDocument = {
    id: 'SalesOps', version: '1', interfaceTypes: [], linkTypes: [], functionTypes: [], dataSources: [],
    objectTypes: [{ apiName: 'Lead', displayName: '线索', description: 'CRM lead', primaryKey: 'id',
      titleProperty: 'name', scope: 'organization', interfaces: {}, properties: Object.fromEntries(
        ['id', 'name', 'status'].map(name => [name, { description: name, required: true, schema: { type: 'string' } }])) }],
    actionTypes: [{ apiName: 'FollowUp', description: 'Record follow-up', parameters: { type: 'object',
      properties: { lead: { type: 'object' } }, required: ['lead'] }, objectParameters: { lead: 'Lead' },
      submissionCriteria: [], rules: [{ op: 'editObject', object: { parameter: 'lead' },
        expectedRevision: { literal: 1 }, properties: { status: { literal: 'contacted' } } }],
      result: { type: 'Lead', id: { parameter: 'lead', path: ['id'] } } }],
  };
  const model = new Ontology(doc);
  const pkg = packageSolution({solutionId: 'crm', version: '1.0.0', description: 'Sales team workspace',
    ontologyPackage: {format: 'eigos-ontology-package-v1', ontology: doc.id, version: doc.version, document: doc, digest: model.digest},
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
  await setGrants(f.db, operator.owner, [...businessGrants(model),
    ...(['edit_definition','manage_definition'] as const).map(permission => ({resource: doc.id, permission}))]);
  for (const person of [seller,viewer]) await setGrants(f.db, person.owner, businessGrants(model));
  const admin = await Access.load(f.db, operator);
  const orgs = new Organizations(f.db);
  await orgs.create(admin, {id:customer, displayName:customer, members: [
    {memberOwner:seller.owner, role:'editor'}, {memberOwner:viewer.owner, role:'viewer'},
  ]});
  await admin.refresh();
  const org = admin.forOrganization(customer);
  const capabilities = assembleRuntime(f.db, [], new Map(), new Map());
  const meta = new Metadata(f.db, doc.id);
  const installer = new SolutionInstaller(f.db, {dataConnections: { snapshotStorageRoot: tmpdir() }});
  const installed = await installer.install(org, meta, capabilities, org, pkg,
    {format:'mdn-solution-overlay-v1',customerId:customer,organizationId:customer});
  const objects = new Objects(f.db, installed.model, org);
  const ref = {type:'Lead', id:customer + '-L1'};
  await objects.create(ref, { id:ref.id, name:'北辰', status:'open' });
  const reader = await Access.load(f.db, viewer);
  assert.deepEqual((await installedSolutionViews(f.db, reader, installed.model)).items, []);
  const limited = await installedSolutionViews(f.db, reader.forOrganization(customer), installed.model);
  assert.equal(limited.items.length,1);
  assert.ok(limited.items[0]!.views.some(view => view.kind === 'metric'));
  assert.ok(limited.items[0]!.views.every(view => !view.action && view.kind !== 'action_form'));
  assert.equal('details' in limited.items[0]!, false);
  await t.test('member opens installed queue, submits action, sees receipt and refreshed count', {
    skip: !process.env.WORKBENCH_CHROME && 'Set WORKBENCH_CHROME to run the real browser',
  }, async t => {
    const token = 'sales-member-access-token-'.repeat(2);
    const server = createServer().listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
    const origin = 'http://127.0.0.1:' + (server.address() as AddressInfo).port;
    const config = readConfig({DATABASE_URL:process.env.EIGOS_TEST_DATABASE_URL, PUBLIC_URL: origin,
      EIGOS_AUTH_MODE:'development', EIGOS_DEV_TOKEN:token});
    const host = createHostApp(config, f.db, {...capabilities, projectTaskResult: value => value}, doc.id,
      async supplied => { assert.equal(supplied, token); return seller; });
    server.on('request',host.app);
    const browser = await chromium.launch({executablePath:process.env.WORKBENCH_CHROME, headless:true});
    t.after(() => browser.close());
    const page = await browser.newPage();
    page.setDefaultTimeout(8000);
    const errors: string[] = [];
    page.on('pageerror', error => errors.push(error.message));
    page.on('response', async response => {
      if (!response.ok() && !response.url().endsWith('/favicon.ico')) {
        t.diagnostic(response.status() + ' ' + new URL(response.url()).pathname + ' ' + await response.text().catch(() => ''));
      }
    });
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
    await page.getByRole('cell',{name:'北辰'}).waitFor();
    await page.getByRole('button',{name:ref.id,exact:true}).click();
    await page.getByRole('heading',{name:'客户详情 · ' + ref.id}).waitFor();
    await page.locator('#main .surface').getByRole('button',{name:'登记跟进',exact:true}).click();
    await page.getByRole('button',{name:'提交操作'}).click();
    await page.getByText('操作已提交 · FollowUp').waitFor();
    await page.getByText(/^回执 [a-f0-9-]{36}$/).waitFor();
    await page.getByText('没有符合条件的对象。').waitFor();
    assert.equal((await objects.read(ref)).properties.status,'contacted');
    await page.getByRole('button',{name:'待跟进数'}).click();
    await page.locator('#main section p').getByText('0',{exact:true}).waitFor();
    assert.deepEqual(errors, []);
  });
}

test('the same installed CRM views and Action run with independent customer overlays and identities', async t => {
  const solution = crmSolution();
  for (const customer of ['north-sales', 'south-sales']) {
    await t.test(customer, customerTest => verifyCustomer(customerTest, customer, solution));
  }
});
