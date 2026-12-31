import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import type { AddressInfo } from 'node:net';
import { test, type TestContext } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { foundryObjectTypeRid } from '../packages/core/rid.js';
import type { Classification } from '../packages/ontology/classification.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { flushFunctionInvocations } from '../packages/runtime/function-invocations.js';
import { Objects } from '../packages/runtime/objects.js';
import { fixture, principal } from './platform-fixture.js';

const key = 'mdn.foundry/classification';
const internal: Classification = { sensitivity: 'INTERNAL', compartments: [] };
const hr: Classification = { sensitivity: 'CONFIDENTIAL', compartments: ['HR'] };
const mixed: Classification = { sensitivity: 'CONFIDENTIAL', compartments: ['Finance', 'HR'] };

async function gateway(t: TestContext) {
  const { db, metadata, publisher, close } = await fixture();
  t.after(async () => {
    await flushFunctionInvocations(db);
    await close();
  });
  const text = { description: 'Text', schema: { type: 'string' }, required: true };
  const doc: OntologyDocument = {
    id: 'PlatformFixture', version: '2', interfaceTypes: [], linkTypes: [], dataSources: [], actionTypes: [],
    objectTypes: ['TestRecord', 'Payroll'].map(apiName => ({
      apiName, displayName: apiName, description: 'Record', primaryKey: 'id', titleProperty: 'name', interfaces: {},
      properties: { id: text, name: text }, ...(apiName === 'Payroll' && { classification: hr }),
    })),
    functionTypes: [{
      apiName: 'Summarize', description: 'Return a constant after reading several sources',
      parameters: { type: 'object', properties: { fail: { type: 'boolean' } } }, returns: { type: 'object' },
    }],
  };
  const runtime = assembleRuntime(db, doc.functionTypes, new Map([['Summarize', async (input, ctx) => {
    const other = await Access.load(db, ctx.principal);
    await other.measureEgress(async () => {
      other.useModelData({ sensitivity: 'INTERNAL', compartments: ['HR', 'Finance'] });
      (await other.fork()).useModelData(hr);
    });
    if (input.fail) throw new Error('Synthetic read failed');
    return { count: 1 };
  }]]));
  const model = await metadata.publish(doc, runtime, publisher);
  await setGrants(db, principal.owner, businessGrants(model));
  await db.query(`INSERT INTO ${db.schema}.security_memberships VALUES ($1,'marking','HR'),($1,'marking','Finance')`, [principal.owner]);
  const graph = new Objects(db, model, await Access.load(db, principal));
  for (const type of ['TestRecord', 'Payroll']) await graph.create({ type, id: 'one' }, { id: 'one', name: 'sample' });
  const token = 'classification-fixture-token-for-tests-01';
  const host = createHostApp(readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: token,
  }), db, { ...runtime, projectTaskResult: (value: unknown) => value }, model.document.id, async () => ({ ...principal, clientId: 'reader' }));
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(done => server.close(() => done())));
  const post = (path: string, body: unknown) => fetch(`http://127.0.0.1:${(server.address() as AddressInfo).port}${path}`, {
    method: 'POST', headers: { authorization: 'Bearer ' + token, 'content-type': 'application/json', accept: 'application/json, text/event-stream' },
    body: JSON.stringify(body),
  });
  const call = async (name: string, args: unknown) => {
    const response = await post('/mcp/admin', { jsonrpc: '2.0', id: randomUUID(), method: 'tools/call', params: { name, arguments: args } });
    assert.equal(response.status, 200);
    const { result } = await response.json() as { result: { _meta?: Record<string, unknown>; isError?: boolean; content: { text: string }[] } };
    assert.ok(result);
    return result;
  };
  return { post, call, db };
}

test('MCP includes labels from nested, independent Access instances on success and error', async t => {
  const { call } = await gateway(t);
  for (const fail of [false, true]) {
    const result = await call('evaluate_ontology', { function: 'Summarize', input: { fail } });
    assert.equal(Boolean(result.isError), fail, result.content[0]!.text);
    assert.deepEqual(result._meta?.[key], mixed);
    assert.doesNotMatch(result.content[0]!.text, /Finance|HR/);
  }
});

test('parallel MCP calls and repeated code mode runs isolate their observations', async t => {
  const { call } = await gateway(t);
  const query = (type: string) => call('query_ontology', { query: { type } });
  const [a, b] = await Promise.all([query('TestRecord'), query('Payroll')]);
  assert.deepEqual(a._meta?.[key], internal);
  assert.deepEqual(b._meta?.[key], hr);
  for (const type of ['TestRecord', 'Payroll', 'TestRecord']) {
    const result = await call('execute_ontology', { code: `async ({query}) => { await query({type:'${type}'}); return 1 }` });
    assert.equal(result.content[0]!.text, '1');
    assert.deepEqual(result._meta?.[key], type === 'Payroll' ? hr : internal);
  }
});

test('MCP tool errors before a read still have the empty label', async t => {
  const { call } = await gateway(t);
  const bad = await call('query_ontology', { query: {} });
  assert.equal(bad.isError, true);
  assert.deepEqual(bad._meta?.[key], internal);
});

test('HTTP and MCP report the same service read, including an HTTP error', async t => {
  const { post, call } = await gateway(t);
  const object = { type: 'Payroll', id: 'one' };
  const ok = await post('/ontology/services/read_object', { object });
  assert.equal(ok.status, 200);
  assert.deepEqual(JSON.parse(ok.headers.get('mdn-classification') ?? 'null'), hr);
  assert.deepEqual((await call('ontology_read_object', { object }))._meta?.[key], hr);
  const bad = await post('/ontology/services/read_object', { object: {} });
  assert.equal(bad.status, 400);
  assert.deepEqual(JSON.parse(bad.headers.get('mdn-classification') ?? 'null'), internal);
});

test('an unmeasured definition never gets a default label and warns once per call', async t => {
  const { post, call } = await gateway(t);
  const warn = t.mock.method(console, 'warn', () => {});
  const response = await post('/ontology/services/raw_definition', {});
  assert.equal(response.headers.get('mdn-classification'), null);
  const result = await call('ontology_raw_definition', {});
  assert.equal(result._meta?.[key], undefined);
  assert.deepEqual(warn.mock.calls.map(c => JSON.parse(c.arguments[0]).operation), ['raw_definition', 'ontology_raw_definition']);
  assert.doesNotMatch(JSON.stringify(warn.mock.calls.map(c => c.arguments)), /Payroll|Finance|reader|sample/);
});

test('shared classification vectors define both wire formats and unknown results', async () => {
  const contract = JSON.parse(await readFile('contracts/classification/mdn-classification-v1.json', 'utf8'));
  const { requestClassification, resultClassificationSchema } = await import('../packages/ontology/request-classification.js');
  assert.equal(contract.mcpMetaKey, key);
  assert.equal(contract.httpHeader, 'mdn-classification');
  for (const vector of contract.cases) {
    const label = requestClassification(vector.observations, vector.cap, vector.measurable);
    assert.deepEqual(label ?? null, vector.expected, vector.name);
    if (label) assert.deepEqual(resultClassificationSchema.parse(JSON.parse(JSON.stringify(label))), label);
  }
  for (const vector of contract.invalid) assert.equal(resultClassificationSchema.safeParse(vector.value).success, false, vector.name);
});

test('discovery observes the visible catalogue and a suppressed read still raises the label', async t => {
  const { call } = await gateway(t);
  const described = await call('describe_ontology', {});
  assert.equal(Boolean(described.isError), false, described.content[0]!.text);
  assert.deepEqual(described._meta?.[key], hr);
  const error = await call('execute_ontology', {
    code: "async ({query}) => { await query({type:'Payroll'}); throw new Error('failed') }",
  });
  assert.equal(error.isError, true);
  assert.deepEqual(error._meta?.[key], hr);
});

for (const [name, input] of [
  ['list_resources', { query: 'Payroll' }],
  ['resource_lineage', { rid: foundryObjectTypeRid('PlatformFixture', 'Payroll') }],
] as const) {
  test(`${name} omits the label for a catalogue containing a classified type`, async t => {
    const { post, call } = await gateway(t);
    const warn = t.mock.method(console, 'warn', () => {});
    const http = await post('/ontology/services/' + name, input);
    assert.equal(http.status, 200);
    assert.match(await http.text(), /Payroll/);
    const result = await call('ontology_' + name, input);
    assert.equal(Boolean(result.isError), false, result.content[0]!.text);
    assert.match(result.content[0]!.text, /Payroll/);
    assert.deepEqual([http.headers.get('mdn-classification'), result._meta?.[key]], [null, undefined]);
    assert.deepEqual(warn.mock.calls.map(c => JSON.parse(c.arguments[0]).operation), [name, 'ontology_' + name]);
  });
}
