import assert from 'node:assert/strict';
import { createHash, generateKeyPairSync, randomUUID, sign } from 'node:crypto';
import { once } from 'node:events';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { test, type TestContext } from 'node:test';
import { SignJWT } from 'jose';
import { jwtVerifier } from '../apps/gateway/auth.js';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { digest, NotFound, PermissionDenied } from '../packages/core/identity.js';
import { Ontology } from '../packages/ontology/model.js';
import { scenarioInterface, scenarioObjectType, scenarioReviewDefinitions } from '../packages/ontology/scenario-definition.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { OntologyAgent } from '../packages/runtime/agent.js';
import { flushFunctionInvocations } from '../packages/runtime/function-invocations.js';
import { checkModelClearance, setModelClearance } from '../packages/runtime/model-egress.js';
import { Governance } from '../packages/runtime/governance.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { ontologyServices } from '../packages/runtime/services.js';
import { Objects } from '../packages/runtime/objects.js';
import { PARequests } from '../packages/runtime/pa.js';
import { decodePrincipal, decodeWorkerPrincipal, encodePrincipalScopes } from '../packages/runtime/stored-principal.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import { manageInstallation } from '../scripts/manage-installation.js';
import { fixture, principal } from './platform-fixture.js';

const v = JSON.parse(readFileSync('contracts/on-behalf-of/mdn-on-behalf-of-v1.json', 'utf8'));
const issuer = 'fixture-issuer', tenant = 'team', clientId = 'agent-fixture';
const owner = (subject: string) => digest([issuer, tenant, subject]);
const serviceOwner = owner('service'), person = { ...principal, clientId, owner: owner('first') };
const now = () => Math.floor(Date.now() / 1000);
function assertion(token: string, sub = 'first', iat = now()) {
  const encode = (value: unknown) => Buffer.from(JSON.stringify(value)).toString('base64url');
  const ath = createHash('sha256').update(token).digest('base64url');
  const input = encode({ alg: 'EdDSA', typ: 'mdn-on-behalf-of+jwt', kid: v.keyId }) + '.' + encode({ sub, ath, iat, exp: iat + 60 });
  return input + '.' + sign(null, Buffer.from(input), v.privateKeyPem).toString('base64url');
}

async function setup(t: TestContext) {
  const f = await fixture(), { schema, model, db } = f;
  t.after(f.close);
  const saved = process.env;
  process.env = { ...saved, DATABASE_URL: saved.EIGOS_TEST_DATABASE_URL!, ADMIN_DATABASE_URL: saved.EIGOS_TEST_DATABASE_URL!,
    FOUNDRY_PG_SCHEMA: schema, QUERY_DATABASE_URL: saved.EIGOS_TEST_DATABASE_URL! };
  const dir = mkdtempSync(tmpdir() + '/delegated-');
  t.after(() => { process.env = saved; rmSync(dir, { recursive: true }); });
  const output = t.mock.method(console, 'log', () => {});
  const command = async (...args: string[]) => {
    await manageInstallation({ model, runtimeId: id => id, assemble() { throw new Error(); }, driver() { throw new Error(); } },
      ['on-behalf-of', ...args]);
    return JSON.parse(output.mock.calls.at(-1)!.arguments[0]);
  };
  const add = (kid = v.keyId, pem = v.publicKeyPem, service = serviceOwner) => {
    writeFileSync(dir + '/key.pem', pem);
    return command('add', clientId, service, kid, dir + '/key.pem');
  };
  for (const actor of [person.owner, owner('second'), serviceOwner]) await setGrants(db, actor, businessGrants(model));
  return { ...f, command, add };
}

async function signedGateway(t: TestContext) {
  const f = await setup(t);
  const { db, model, capabilities } = f;
  for (const [actor, name] of [[person.owner, 'person-row'], [serviceOwner, 'service-row']] as const) {
    const graph = new Objects(db, model, await Access.load(db, { ...principal, owner: actor }));
    await graph.create({ type: 'TestRecord', id: 'one' }, { id: 'one', name });
  }
  const { privateKey, publicKey } = generateKeyPairSync('ed25519');
  const tokenFor = (sub: string, aud = 'api', client = clientId) => new SignJWT({ tenant_id: tenant, client_id: client, scope: principal.scopes.join(' '), mcp_profile: 'admin' })
    .setProtectedHeader({ alg: 'EdDSA' }).setIssuer(issuer).setSubject(sub).setAudience(aud).setIssuedAt().setExpirationTime('5m').sign(privateKey);
  const token = await tokenFor('service');
  const config = readConfig({ DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: 'fixture-token-'.repeat(3) });
  const host = createHostApp(config, db, { ...capabilities, projectTaskResult: (value: unknown) => value }, model.document.id,
    jwtVerifier(issuer, 'api', async () => publicKey, 'tenant_id', 'member'));
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(done => server.close(() => done())));
  const rpc = async (method: string, params: unknown, header?: string, bearer = token, path = '/mcp/admin') => {
    const response = await fetch('http://127.0.0.1:' + (server.address() as AddressInfo).port + path, {
      method: 'POST', headers: { authorization: 'Bearer ' + bearer, 'content-type': 'application/json', accept: 'application/json, text/event-stream',
        ...(header === undefined ? {} : { 'X-Foundry-On-Behalf-Of': header }) },
      body: JSON.stringify({ jsonrpc: '2.0', id: randomUUID(), method, params }),
    });
    return { status: response.status, text: await response.text() };
  };
  const post = (header?: string, bearer = token, path = '/mcp/admin', name = 'query_ontology', args: unknown = { query: { type: 'TestRecord' } }) =>
    rpc('tools/call', { name, arguments: args }, header, bearer, path);
  return { ...f, tasks: host.tasks, post, rpc, token, tokenFor };
}

test('only the verified service can use a signed MCP request, with person-specific rows and audit', async t => {
  const { db, add, command, tokenFor, token, post } = await signedGateway(t);
  const refused = async (status: number, header: string, bearer = token, path?: string) => {
    const response = await post(header, bearer, path);
    assert.equal(response.status, status, response.text.slice(0, 160));
    if (status !== 400) assert.equal(JSON.parse(response.text).code, status === 403 ? 'on_behalf_of_not_allowed' : 'invalid_on_behalf_of');
  };
  assert.match((await post()).text, /service-row/);
  await refused(400, assertion(token), token, '/identity');
  await refused(403, assertion(token));
  await add();
  await refused(403, assertion(token), await tokenFor('other'));
  await refused(403, assertion(token), await tokenFor('service', 'member'));
  for (const invalid of ['', 'invalid', assertion('another-token'), assertion(token, 'first', now() - 70),
    assertion(token, 'x'.repeat(201)), assertion(token, 'service')]) await refused(401, invalid);
  const first = await post(assertion(token));
  assert.match(first.text, /person-row/);
  assert.doesNotMatch(first.text, /service-row/);
  const second = await post(assertion(token, 'second'));
  assert.equal(second.status, 200);
  assert.doesNotMatch(second.text, /person-row|service-row|isError":true/);
  assert.deepEqual((await db.query(`SELECT person_owner,client_id,service_owner FROM ${db.schema}.on_behalf_of_audit ORDER BY person_owner`)).rows,
    [person.owner, owner('second')].sort().map(person_owner => ({ person_owner, client_id: clientId, service_owner: serviceOwner })));
  for (const name of ['approve_scenario_review', 'reject_scenario_review', 'publish_workflow']) {
    const result = await post(assertion(token), token, '/mcp/admin', 'ontology_' + name, {
      id: randomUUID(), revision: 1, ...(name === 'publish_workflow' ? { targetType: 'TestRecord' } : { snapshot: 'a'.repeat(64) }),
    });
    assert.match(result.text, /[Dd]elegated|on behalf of/);
  }
  await command('remove', clientId, v.keyId);
  await refused(403, assertion(token));
  assert.match((await post()).text, /service-row/);
});

test('registration rotates two public keys and keeps the service limit for saved work after removal', async t => {
  const { db, model, command, add } = await setup(t);
  const grants = businessGrants(model);
  await setGrants(db, serviceOwner, grants.filter(g => g.permission !== 'view_objects'));
  const read = async () => (await Access.load(db, person)).read(model, 'TestRecord');
  await read();
  await assert.rejects(add('invalid', v.privateKeyPem));
  await add();
  await assert.rejects(read(), PermissionDenied);
  await add('rotation');
  await assert.rejects(add('third'));
  assert.deepEqual((await command('show', clientId)).keyIds, [v.keyId, 'rotation'].sort());
  await command('remove', clientId, 'rotation');
  await command('remove', clientId, v.keyId);
  assert.deepEqual(await command('show', clientId), { clientId, serviceOwner, keyIds: [] });
  await assert.rejects(add('other', v.publicKeyPem, owner('other')));
  await assert.rejects(read(), PermissionDenied);
  await setGrants(db, serviceOwner, grants);
  await setGrants(db, person.owner, grants.filter(g => g.permission !== 'view_objects'));
  await assert.rejects(read(), PermissionDenied);
  await setGrants(db, person.owner, grants);
  await read();
});

test('the service bounds grants, organization roles and markings while groups stay personal', async t => {
  const { db, model, add } = await setup(t);
  await add();
  await db.query(`INSERT INTO ${db.schema}.security_memberships VALUES ($1,'marking','both'),($2,'marking','both'),
    ($1,'marking','personal'),($2,'marking','service'),($1,'group','people'),($2,'group','agents')`, [person.owner, serviceOwner]);
  await db.query(`INSERT INTO ${db.schema}.organizations(id,display_name,created_by) VALUES ('team','Team',$1),('alone','Alone',$1)`, [person.owner]);
  await db.query(`INSERT INTO ${db.schema}.organization_members(organization_id,member_owner,role,added_by)
    VALUES ('team',$1,'admin',$1),('team',$2,'viewer',$1),('alone',$1,'viewer',$1)`, [person.owner, serviceOwner]);
  const ontology = model.document.id, resource = ontology + '/object/TestRecord';
  await setGrants(db, person.owner, [...businessGrants(model), { resource, permission: 'edit_definition' }]);
  await setGrants(db, serviceOwner, [{ resource: ontology, permission: 'view_definition' }]);
  const view = await Access.load(db, { ...person, onBehalfOf: true });
  assert.deepEqual([...view.organizations], [['team','viewer']]);
  assert.deepEqual(view.securityMarkings, ['both']);
  assert.deepEqual(view.securityGroups, ['people']);
  for (const a of [view, await view.fork(), view.forOrganization('team'), view.forSharedCatalog()]) {
    assert.equal(a.principal.onBehalfOf, true);
    assert.equal(a.allows({ ontology, resource, permission: 'view_definition' }), true);
    assert.equal(a.allows({ ontology, resource, permission: 'edit_definition' }), false);
    assert.throws(() => a.read(model, 'TestRecord'), PermissionDenied);
  }
  const modelKey = { provider: 'fixture', model: 'fixture' };
  const clearance = { sensitivity: 'RESTRICTED', compartments: [] };
  await setModelClearance(db, { ...modelKey, owner: person.owner, clearance });
  assert.equal((await checkModelClearance(db, view, model, modelKey)).cleared, false);
  await setModelClearance(db, { ...modelKey, owner: serviceOwner, clearance });
  const decision = await checkModelClearance(db, view, model, modelKey);
  assert.equal(decision.owner, serviceOwner);
  assert.equal(decision.cleared, true);
});

test('a deferred Action cannot decide a review under an application-specific name', async t => {
  const { db, model, add, command } = await setup(t);
  await add();
  const reviewModel = new Ontology({ ...model.document, interfaceTypes: [scenarioInterface], objectTypes: [scenarioObjectType, ...model.document.objectTypes],
    actionTypes: scenarioReviewDefinitions.map((a, i) => ({ ...a, apiName: 'RecordReview' + i })) });
  for (const actor of [person.owner, serviceOwner]) await setGrants(db, actor, businessGrants(reviewModel));
  await command('remove', clientId, v.keyId);
  const view = await Access.load(db, person);
  const service = await Access.load(db, { ...person, owner: serviceOwner });
  const personal = await Access.load(db, { ...person, clientId: 'direct' });
  for (const a of reviewModel.actions.values()) {
    const rule = a.rules![0]!;
    assert.ok(rule.op === 'reviewScenario');
    personal.action(reviewModel, a.apiName);
    if (rule.review.kind === 'submit' && !rule.review.authorizeMerge) view.action(reviewModel, a.apiName);
    else {
      assert.throws(() => view.action(reviewModel, a.apiName), PermissionDenied);
      assert.throws(() => service.action(reviewModel, a.apiName), PermissionDenied);
    }
  }
});

test('signed task methods, queries and Function calls only use tasks from the requesting client', async t => {
  const { db, add, tasks, token, tokenFor, rpc } = await signedGateway(t);
  await add();
  const personal = await tokenFor('first', 'api', 'personal');
  const submit = async (actor: typeof principal & { clientId?: string }) =>
    (await tasks.submit(actor, { requestId: randomUUID(), message: 'Review record' })).id;
  const own = await submit(person);
  const others = [await submit({ ...person, clientId: 'other' }), await submit({ ...person, clientId: undefined })];
  const serviceTask = await submit(service);
  const call = async (method: string, params: unknown, direct?: string) => {
    const response = await rpc(method, params, direct ? undefined : assertion(token), direct ?? token);
    assert.equal(response.status, 200);
    return JSON.parse(response.text);
  };
  const tool = async (name: string, args: unknown, direct?: string) =>
    (await call('tools/call', { name, arguments: args }, direct)).result;
  for (const [direct, ids] of [[undefined, [own]], [personal, [own, ...others]], [token, [serviceTask]]] as const) {
    const recent = await tool('ontology_tasks', {}, direct);
    assert.deepEqual(JSON.parse(recent.content[0].text).items.map((item: { id: string }) => item.id).sort(), [...ids].sort());
    const list = await call('tasks/list', {}, direct);
    assert.deepEqual(list.result.tasks.map((task: { taskId: string }) => task.taskId).sort(), [...ids].sort());
    for (const taskId of ids) {
      assert.equal(JSON.parse((await tool('get_task', { taskId }, direct)).content[0].text).id, taskId);
      assert.equal((await call('tasks/get', { taskId }, direct)).result.taskId, taskId);
      assert.equal((await call('tasks/result', { taskId }, direct)).result.structuredContent.id, taskId);
    }
  }
  for (const [name, input] of [
    ['get_task', {}], ['query_ontology', { query: { type: 'TestRecord' } }],
    ['evaluate_ontology', { function: 'ReadInventory', input: {} }],
  ] as const) {
    const read = (taskId: string) => tool(name, { ...input, taskId });
    const visible = await read(own);
    assert.ok(!visible.isError, JSON.stringify(visible));
    const missing = (await read(randomUUID())).structuredContent;
    assert.equal(missing.code, 'NOT_FOUND');
    for (const id of others) assert.deepEqual((await read(id)).structuredContent, missing);
  }
  // The owner has a full page of newer tasks for another client.
  await db.query(`INSERT INTO ${db.schema}.tasks(id,owner,request_id,input_digest,input,release,scopes)
    SELECT gen_random_uuid(),owner,gen_random_uuid()::text,input_digest,input,release,scopes
    FROM ${db.schema}.tasks CROSS JOIN generate_series(1,100) WHERE id=$1`, [others[0]]);
  assert.deepEqual(JSON.parse((await tool('ontology_tasks', {})).content[0].text).items.map((item: { id: string }) => item.id), [own]);
  for (const method of ['tasks/get', 'tasks/result', 'tasks/cancel']) {
    const missing = (await call(method, { taskId: randomUUID() })).error;
    assert.equal(missing.data.status, 404);
    for (const taskId of others) assert.deepEqual((await call(method, { taskId })).error, missing);
  }
  assert.equal((await call('tasks/cancel', { taskId: own })).result.status, 'cancelled');
});

test('saved and worker principals recover the same task binding after key retirement', async t => {
  const { db, add, command, metadata } = await setup(t);
  await add();
  const tasks = new Tasks(db, metadata);
  const own = await tasks.submit(person, { requestId: randomUUID(), message: 'Review record' });
  const unbound = await tasks.submit({ ...person, clientId: undefined }, { requestId: randomUUID(), message: 'Review record' });
  const stored = JSON.parse(encodePrincipalScopes(person));
  await command('remove', clientId, v.keyId);
  for (const restored of [decodePrincipal(person.owner, stored), decodeWorkerPrincipal(person.owner, { scopes: person.scopes, client_id: clientId })]) {
    assert.equal((await tasks.get(restored, own.id)).id, own.id);
    await assert.rejects(tasks.get(restored, unbound.id), NotFound);
    const access = await Access.load(db, restored);
    assert.equal(access.serviceOwner, serviceOwner);
    assert.equal(access.principal.onBehalfOf, true);
    await assert.rejects(tasks.get(access.principal, unbound.id), NotFound);
  }
});

test('task and Action trace roots, correlations and shared run IDs respect the delegated client', async t => {
  const { db, model, metadata, services } = await decisionFixture(t);
  const tasks = new Tasks(db, metadata);
  const personal = { ...person, clientId: 'personal' };
  const delegated = { ...person, onBehalfOf: true as const };
  const read = (actor: typeof person, anchor: object) => services.get('execution_trace')!.invoke(actor, anchor);
  const link = (actor: typeof person, anchor: object, externalRunId: string) =>
    services.get('record_trace_correlation')!.invoke(actor, { ...anchor, externalRunId });
  const run = randomUUID(), scenario = randomUUID();
  for (const actor of [person.owner, serviceOwner]) {
    await setGrants(db, actor, [...businessGrants(model), { resource: model.document.id + '/action/TraceRecord', permission: 'apply_action' }]);
  }
  const cases = [];
  for (const client of [clientId, 'other', undefined]) {
    const task = await tasks.submit({ ...person, clientId: client }, { requestId: randomUUID(), message: 'Review record' });
    const requestId = randomUUID(), externalRunId = randomUUID();
    await db.query(`INSERT INTO ${db.schema}.actions(owner,request_id,digest,action,release,result,task_id)
      VALUES ($1,$2,$3,'TraceRecord',$4,'{}',$5)`, [person.owner, requestId, digest(requestId), model.release, task.id]);
    await link(personal, { taskId: task.id }, run);
    await link(personal, { requestId }, externalRunId);
    await db.query(`INSERT INTO ${db.schema}.execution_trace(owner,release,projection,task_id,scenario_id,request_id,event,requirements)
      VALUES ($1,$2,$3,$4,$5,$6,$7,'[]')`, [person.owner, model.release, model.projection, task.id, scenario, requestId, { kind: 'proposal' }]);
    cases.push({ taskId: task.id, requestId, externalRunId });
  }
  const own = cases[0]!;
  for (const { taskId, requestId, externalRunId } of cases) {
    for (const anchor of [{ taskId }, { requestId }, { externalRunId }]) {
      await read(personal, anchor);
      await assert.rejects(read(service, anchor), NotFound);
      if (taskId === own.taskId) await read(delegated, anchor);
      else await assert.rejects(read(delegated, anchor), NotFound);
    }
    for (const anchor of [{ taskId }, { requestId }]) {
      if (taskId === own.taskId) await link(delegated, anchor, randomUUID());
      else await assert.rejects(link(delegated, anchor, randomUUID()), NotFound);
    }
  }
  const related = await read(delegated, { externalRunId: run }) as { events: { taskId?: string }[] };
  assert.ok(related.events.some(e => e.taskId === own.taskId));
  for (const hidden of cases.slice(1)) {
    for (const id of Object.values(hidden)) assert.ok(!JSON.stringify(related).includes(id));
  }
});

test('standalone Action traces stay readable and legacy edits retain the task restriction', async t => {
  const { db, model, metadata, services } = await decisionFixture(t);
  const tasks = new Tasks(db, metadata);
  const direct = { ...person, clientId: 'personal' };
  const restored = decodePrincipal(person.owner, JSON.parse(encodePrincipalScopes(person)));
  for (const actor of [person.owner, serviceOwner]) {
    await setGrants(db, actor, [...businessGrants(model), { resource: model.document.id + '/action/TraceRecord', permission: 'apply_action' }]);
  }
  for (const client of [undefined, clientId, 'other']) {
    const requestId = randomUUID(), externalRunId = randomUUID();
    await db.query(`INSERT INTO ${db.schema}.actions(owner,request_id,digest,action,release,result)
      VALUES ($1,$2,$3,'TraceRecord',$4,'{}')`, [person.owner, requestId, digest(requestId), model.release]);
    if (client) {
      const task = await tasks.submit({ ...person, clientId: client }, { requestId: randomUUID(), message: 'Review record' });
      await db.query(`INSERT INTO ${db.schema}.edit_history(projection,release,owner,type,id,operation,actor,request_id,task_id)
        VALUES ($1,$2,$3,'TestRecord','one','update',$3,$4,$5)`, [model.projection, model.release, person.owner, requestId, task.id]);
    }
    const correlate = services.get('record_trace_correlation')!, trace = services.get('execution_trace')!;
    await correlate.invoke(direct, { requestId, externalRunId });
    for (const anchor of [{ requestId }, { externalRunId }]) {
      await trace.invoke(direct, anchor);
      if (client === 'other') await assert.rejects(trace.invoke(restored, anchor), NotFound);
      else await trace.invoke(restored, anchor);
    }
    if (client === 'other') await assert.rejects(correlate.invoke(restored, { requestId, externalRunId }), NotFound);
  }
});

test('delegated access keeps the task binding on the person and derived readers', async t => {
  const { db, metadata, services } = await decisionFixture(t);
  const delegated = { ...person, onBehalfOf: true as const };
  const tasks = new Tasks(db, metadata);
  const own = await tasks.submit(delegated, { requestId: randomUUID(), message: 'Review record' });
  const unbound = await tasks.submit({ ...person, clientId: undefined }, { requestId: randomUUID(), message: 'Review record' });
  const foreign = await tasks.submit({ ...person, clientId: 'other' }, { requestId: randomUUID(), message: 'Review record' });
  const list = async (actor: typeof person) => {
    const result = await services.get('tasks')!.invoke(actor, {}) as { items: { id: string }[] };
    return result.items.map(item => item.id).sort();
  };
  assert.deepEqual(await list({ ...person, clientId: 'personal' }), [own.id, unbound.id, foreign.id].sort());
  const view = await Access.load(db, delegated);
  const catalog = view.forSharedCatalog();
  for (const access of [view, await view.fork(), await catalog.asActor()]) {
    await assert.rejects(tasks.get(access.principal, foreign.id), NotFound);
    await assert.rejects(tasks.get(access.principal, unbound.id), NotFound);
    assert.equal((await tasks.get(access.principal, own.id)).id, own.id);
  }
  assert.equal(catalog.principal.onBehalfOf, true);
  assert.deepEqual(await list(delegated), [own.id]);
});

test('a delegated task reader, responder and canceller must have started the task with this client', async t => {
  const { db, metadata, add } = await setup(t);
  await add();
  const tasks = new Tasks(db, metadata), pa = new PARequests(tasks);
  const delegated = { ...person, onBehalfOf: true as const };
  for (const client of ['other', undefined, clientId]) {
    const task = await tasks.submit({ ...person, clientId: client }, { requestId: randomUUID(), message: 'Review record' });
    const requestId = randomUUID();
    const request = { capability: 'review', input: {}, responseSchema: { type: 'object' } };
    await db.query(`INSERT INTO ${db.schema}.pa_requests(id,task_id,owner,request_key,request) VALUES($1,$2,$3,$4,$5)`,
      [requestId, task.id, person.owner, randomUUID(), request]);
    await db.query(`UPDATE ${db.schema}.tasks SET state='input-required',result=$2,result_permissions='[]' WHERE id=$1`,
      [task.id, { kind: 'pa-request', requestId }]);
    const inbox = await pa.pending(delegated);
    if (client === clientId) {
      assert.deepEqual(inbox.items.map(i => i.taskId), [task.id]);
      assert.equal((await tasks.get(delegated, task.id)).id, task.id);
      assert.equal((await pa.respond(delegated, task.id, { requestId, response: {} })).state, 'submitted');
      assert.equal((await tasks.cancel(delegated, task.id)).state, 'canceled');
      continue;
    }
    assert.deepEqual(inbox.items, []);
    await assert.rejects(pa.pending(delegated, { cursor: requestId }), NotFound);
    await assert.rejects(tasks.get(delegated, task.id), NotFound);
    await assert.rejects(pa.respond(delegated, task.id, { requestId, response: {} }), { name: 'Error', message: 'Task is unavailable' });
    await assert.rejects(tasks.cancel(delegated, task.id), NotFound);
    assert.equal((await tasks.get({ ...person, clientId: 'personal' }, task.id)).state, 'input-required');
  }
});

for (const mode of ['online', 'maintenance'] as const) {
  test('delegated identity storage upgrades idempotently in ' + mode + ' mode', async t => {
    const { db, close } = await fixture();
    t.after(close);
    await db.query(`DROP TABLE IF EXISTS ${db.schema}.on_behalf_of_clients, ${db.schema}.on_behalf_of_audit`);
    await db.query(`DELETE FROM ${db.schema}.schema_migrations WHERE id='0.20.3-on-behalf-of'`);
    await upgradePublicationStorage(db, { mode });
    await upgradePublicationStorage(db, { mode });
    await db.query(`SELECT client_id, service_owner, keys FROM ${db.schema}.on_behalf_of_clients LIMIT 0`);
    await db.query(`SELECT person_owner FROM ${db.schema}.on_behalf_of_audit LIMIT 0`);
  });
}
test('delegated shared fields accept different grant paths and recheck both on saved results', async t => {
  const { db, model, add } = await setup(t);
  await add();
  const doc = structuredClone(model.document);
  const props = doc.objectTypes.find(type => type.apiName === 'TestRecord')!.properties;
  doc.sharedProperties = [{ ...props.name!, apiName: 'DisplayName' }];
  props.name!.sharedProperty = 'DisplayName';
  const shared = new Ontology(doc);
  const ontology = doc.id;
  await db.query(`INSERT INTO ${db.schema}.property_security(ontology,type,property) VALUES($1,'sharedProperty','DisplayName')`, [ontology]);
  const grants = businessGrants(model);
  const grant = (subject: string, path: string) => setGrants(db, subject, [...grants, {
    resource: ontology + '/' + path, permission: 'view_property',
  }]);
  for (const [inherited, concrete] of [[person.owner, serviceOwner], [serviceOwner, person.owner]] as const) {
    await grant(inherited, 'sharedProperty/DisplayName');
    await grant(concrete, 'property/TestRecord/name');
    const view = await Access.load(db, person);
    assert.equal(view.property(shared, 'TestRecord', 'name'), true);
    const requirements = await view.finalDataRequirements();
    assert.equal(await view.canReturn(requirements), true);
    for (const actor of [inherited, concrete]) {
      await setGrants(db, actor, grants);
      const refreshed = await Access.load(db, person);
      assert.equal(refreshed.property(shared, 'TestRecord', 'name'), false);
      assert.equal(await refreshed.canReturn(requirements), false);
      await grant(actor, actor === inherited ? 'sharedProperty/DisplayName' : 'property/TestRecord/name');
    }
  }
});

test('organization services use the weaker role and require both memberships, even to leave', async t => {
  const { db, add } = await setup(t);
  await add();
  const orgs = new Organizations(db);
  const direct = await Access.load(db, { ...person, clientId: 'personal' });
  const team = { organizationId: 'team' };
  const other = owner('second');
  await db.query(`INSERT INTO ${db.schema}.organizations(id,display_name,created_by) VALUES ('team','Team',$1)`, [person.owner]);
  await db.query(`INSERT INTO ${db.schema}.organization_members(organization_id,member_owner,role,added_by)
    VALUES ('team',$1,'admin',$1), ('team',$2,'admin',$1), ('team',$3,'viewer',$1)`, [person.owner, other, serviceOwner]);
  const delegated = await Access.load(db, person);
  assert.equal((await orgs.get(delegated, team)).role, 'viewer');
  assert.deepEqual((await orgs.list(delegated)).map(o => o.role), ['viewer']);
  assert.equal((await orgs.listMembers(delegated, team)).length, 3);
  const change = { ...team, memberOwner: other, role: 'viewer' };
  await assert.rejects(orgs.setMember(delegated, change), PermissionDenied);
  await assert.rejects(orgs.removeMember(delegated, { ...team, memberOwner: other }), PermissionDenied);
  await assert.rejects(orgs.removeMember(delegated, { ...team, memberOwner: person.owner }), PermissionDenied);
  await assert.rejects(orgs.setStatus(delegated, { ...team, status: 'suspended' }), PermissionDenied);

  assert.equal((await orgs.get(direct, team)).role, 'admin');
  await orgs.removeMember(direct, { ...team, memberOwner: serviceOwner });
  await assert.rejects(orgs.get(delegated, team), PermissionDenied);
  await assert.rejects(orgs.listMembers(delegated, team), PermissionDenied);
  assert.deepEqual(await orgs.list(delegated), []);
  await orgs.setMember(direct, { ...team, memberOwner: serviceOwner, role: 'admin' });
  assert.equal((await orgs.setMember(delegated, change)).role, 'viewer');
  assert.equal((await orgs.removeMember(delegated, { ...team, memberOwner: other })).removed, true);
  assert.equal((await orgs.setStatus(delegated, { ...team, status: 'suspended' })).status, 'suspended');
  assert.equal((await orgs.setStatus(direct, { ...team, status: 'active' })).status, 'active');
});

const service = { ...person, owner: serviceOwner };
const independent = { ...service, clientId: 'independent' };
async function decisionFixture(t: TestContext) {
  const f = await setup(t);
  await f.add();
  const { db, model, metadata, capabilities } = f;
  for (const actor of [person.owner, serviceOwner]) {
    await setGrants(db, actor, [...businessGrants(model), { resource: model.document.id, permission: 'manage_definition' }]);
  }
  const services = ontologyServices(db, metadata, { ...capabilities, projectTaskResult: value => value },
    capabilities.functions, capabilities.effects, capabilities.actions, model.document.id);
  return { ...f, services };
}

test('a registered client cannot decide through either identity, even with no active signing key', async t => {
  const { services, command } = await decisionFixture(t);
  await command('remove', clientId, v.keyId);
  for (const op of [
    'approve_scenario_review', 'reject_scenario_review', 'review_branch', 'merge_branch', 'confirm_decision_outcome',
    'publish_workflow', 'publish_workflow_candidate', 'rollback_workflow', 'withdraw_workflow',
    'adjudicate_published_workflow_run', 'adjudicate_workflow_outcome', 'promote_workflow_graph',
    'install_solution_package', 'activate_solution_upgrade', 'apply_component', 'bind_endpoint_model', 'rollback_endpoint_model',
    'register_function_component', 'set_endpoint_traffic_split', 'set_bundle_policy',
  ]) {
    const entry = services.get(op);
    assert.ok(entry, op);
    for (const caller of [person, service]) await assert.rejects(entry.invoke(caller, {}), PermissionDenied, op);
  }
});

test('only human sign-off is refused before looking up a bundle', async t => {
  const { services } = await decisionFixture(t);
  const evaluation = services.get('record_bundle_evaluation')!;
  const input = { bundleDigest: 'a'.repeat(64), policy: 'fixture', passed: true, checks: [{ name: 'fixture', passed: true }] };
  for (const actor of [person, service]) {
    await assert.rejects(evaluation.invoke(actor, { ...input, evaluatorKind: 'human_signoff' }), PermissionDenied);
    for (const evaluatorKind of ['static_check', 'pipeline_diff', 'agent_eval']) {
      await assert.rejects(evaluation.invoke(actor, { ...input, evaluatorKind }), NotFound);
    }
  }
  await assert.rejects(evaluation.invoke(independent, { ...input, evaluatorKind: 'human_signoff' }), NotFound);
});

for (const [creator, evaluator] of [[person, service], [service, person]] as const) {
  test(`a registered client cannot provide the distinct evaluator for a bundle created as ${creator === person ? 'a person' : 'the service'}`, async t => {
    const { db, model, services } = await decisionFixture(t);
    const reviewer = { ...independent, owner: owner('second') };
    await setGrants(db, reviewer.owner, [{ resource: model.document.id, permission: 'manage_definition' }]);
    await db.query(`INSERT INTO ${db.schema}.organizations(id,display_name,created_by) VALUES ('team','Team',$1)`, [person.owner]);
    await db.query(`INSERT INTO ${db.schema}.organization_members(organization_id,member_owner,role,added_by)
      VALUES ('team',$1,'admin',$1), ('team',$2,'admin',$1), ('team',$3,'admin',$1)`, [person.owner, serviceOwner, reviewer.owner]);
    const setPolicy = (requireDistinctFromCreator: boolean) => services.get('set_bundle_policy')!.invoke(reviewer, {
      requiredPolicies: [{ policy: 'quality', evaluatorKind: 'agent_eval', requireDistinctFromCreator }],
    }, 'team');
    await setPolicy(true);
    const bundle = await services.get('create_candidate_bundle')!.invoke(creator, {
      name: 'candidate', ontologyRelease: model.release, agentConfigDigest: 'a'.repeat(64),
    }, 'team') as { bundleDigest: string; createdBy: string };
    assert.equal(bundle.createdBy, creator.owner);
    const evaluate = (caller: typeof person) => services.get('record_bundle_evaluation')!.invoke(caller, {
      bundleDigest: bundle.bundleDigest, policy: 'quality', evaluatorKind: 'agent_eval',
      passed: true, checks: [{ name: 'quality', passed: true }],
    }, 'team') as Promise<{ evaluation: { recordedBy: string }; bundleState: string }>;
    await assert.rejects(evaluate(evaluator), PermissionDenied);
    await assert.rejects(evaluate({ ...creator, clientId: 'ordinary' }), PermissionDenied);
    const approved = await evaluate(reviewer);
    assert.equal(approved.evaluation.recordedBy, reviewer.owner);
    assert.equal(approved.bundleState, 'approved');
    await setPolicy(false);
    assert.equal((await evaluate(evaluator)).evaluation.recordedBy, evaluator.owner);
  });
}

test('a registered service cannot review the branch it submitted for a person', async t => {
  const { db, model, metadata, capabilities, services } = await decisionFixture(t);
  const governance = new Governance(db, metadata, capabilities);
  const submitter = await Access.load(db, person);
  const branch = await governance.create(submitter, { ontology: model.document.id, name: 'Proposal', body: { ...model.document, version: '2' } });
  const { id, revision, release } = await governance.prepare(submitter, { id: branch.id, revision: branch.revision });
  const review = services.get('review_branch')!;
  await assert.rejects(review.invoke(service, { id, revision, release }), PermissionDenied);
  assert.equal((await review.invoke(independent, { id, revision, release }) as { state: string }).state, 'approved');
});

test('a delegated task requires both model grants and keeps the person as the actor', async t => {
  const { db, metadata, capabilities, model, add } = await setup(t);
  await add();
  const key = { provider: 'fixture', model: 'reader' };
  const clearance = { sensitivity: 'INTERNAL', compartments: [] };
  const tasks = new Tasks(db, metadata);
  const submitted = await tasks.submit(person, { requestId: randomUUID(), message: 'Read inventory' });
  const task = await tasks.claim();
  assert.equal(task?.id, submitted.id);
  assert.equal(task!.owner, person.owner);
  let calls = 0;
  const agent = new OntologyAgent(db, metadata, tasks, capabilities, {
    ...key, async run(_prompt, tools) {
      calls++;
      await tools.get('complete_with_function')!.invoke({ function: 'ReadInventory', input: {} });
    },
  });
  const run = () => agent.run(task!, AbortSignal.timeout(10000));
  const access = await Access.load(db, person);
  await setModelClearance(db, { ...key, owner: serviceOwner, clearance });
  assert.equal((await checkModelClearance(db, access, model, key)).cleared, true);
  try {
    await assert.rejects(run(), /person/i);
    assert.equal(calls, 0);
    await setModelClearance(db, { ...key, owner: serviceOwner, clearance, active: false });
    await setModelClearance(db, { ...key, owner: person.owner, clearance });
    assert.equal((await checkModelClearance(db, access, model, key)).cleared, false);
    await assert.rejects(run(), /service/i);
    assert.equal(calls, 0);
    await setModelClearance(db, { ...key, owner: serviceOwner, clearance });
    await run();
    assert.equal(calls, 1);
  } finally {
    await flushFunctionInvocations(db);
  }
});

test('a scheduled service can run an ordinary publish-named Action that a delegated call cannot', async t => {
  const { db, model, add } = await setup(t);
  await add();
  const name = 'PublishReport';
  const definition = new Ontology({ ...model.document, actionTypes: [{
    apiName: name, description: 'Store an ordinary report', parameters: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] },
    objectParameters: {}, submissionCriteria: [],
    rules: [{ op: 'createObject', object: { type: 'TestRecord', id: { parameter: 'id' } }, properties: { id: { parameter: 'id' }, name: { literal: 'report' } } }],
    result: { type: 'TestRecord', id: { parameter: 'id' } },
  }] });
  for (const actor of [person.owner, serviceOwner]) await setGrants(db, actor, businessGrants(definition));
  (await Access.load(db, service)).action(definition, name);
  const delegated = await Access.load(db, person);
  assert.throws(() => delegated.action(definition, name), PermissionDenied);
});
