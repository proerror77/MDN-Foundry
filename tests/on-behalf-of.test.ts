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
import { checkModelClearance, setModelClearance } from '../packages/runtime/model-egress.js';
import { Objects } from '../packages/runtime/objects.js';
import { PARequests } from '../packages/runtime/pa.js';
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

test('only the verified service can use a signed MCP request, with person-specific rows and audit', async t => {
  const { db, model, capabilities, add, command } = await setup(t);
  for (const [actor, name] of [[person.owner, 'person-row'], [serviceOwner, 'service-row']] as const) {
    const graph = new Objects(db, model, await Access.load(db, { ...principal, owner: actor }));
    await graph.create({ type: 'TestRecord', id: 'one' }, { id: 'one', name });
  }
  const { privateKey, publicKey } = generateKeyPairSync('ed25519');
  const tokenFor = (sub: string, aud = 'api') => new SignJWT({ tenant_id: tenant, client_id: clientId, scope: principal.scopes.join(' '), mcp_profile: 'admin' })
    .setProtectedHeader({ alg: 'EdDSA' }).setIssuer(issuer).setSubject(sub).setAudience(aud).setIssuedAt().setExpirationTime('5m').sign(privateKey);
  const token = await tokenFor('service');
  const config = readConfig({ DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: 'fixture-token-'.repeat(3) });
  const host = createHostApp(config, db, { ...capabilities, projectTaskResult: (value: unknown) => value }, model.document.id,
    jwtVerifier(issuer, 'api', async () => publicKey, 'tenant_id', 'member'));
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(done => server.close(() => done())));
  const post = async (header?: string, bearer = token, path = '/mcp/admin', name = 'query_ontology', args: unknown = { query: { type: 'TestRecord' } }) => {
    const response = await fetch('http://127.0.0.1:' + (server.address() as AddressInfo).port + path, {
      method: 'POST', headers: { authorization: 'Bearer ' + bearer, 'content-type': 'application/json', accept: 'application/json, text/event-stream',
        ...(header === undefined ? {} : { 'X-Foundry-On-Behalf-Of': header }) },
      body: JSON.stringify({ jsonrpc: '2.0', id: randomUUID(), method: 'tools/call', params: { name, arguments: args } }),
    });
    return { status: response.status, text: await response.text() };
  };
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
  const view = await Access.load(db, person);
  assert.deepEqual([...view.organizations], [['team','viewer']]);
  assert.deepEqual(view.securityMarkings, ['both']);
  assert.deepEqual(view.securityGroups, ['people']);
  for (const a of [view, await view.fork(), view.forOrganization('team'), view.forSharedCatalog()]) {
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
  const personal = await Access.load(db, { ...person, clientId: 'direct' });
  for (const a of reviewModel.actions.values()) {
    const rule = a.rules![0]!;
    assert.ok(rule.op === 'reviewScenario');
    personal.action(reviewModel, a.apiName);
    if (rule.review.kind === 'submit' && !rule.review.authorizeMerge) view.action(reviewModel, a.apiName);
    else assert.throws(() => view.action(reviewModel, a.apiName), PermissionDenied);
  }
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
    await assert.rejects(tasks.get(delegated, task.id), NotFound);
    await assert.rejects(pa.respond(delegated, task.id, { requestId, response: {} }), /original client/);
    await assert.rejects(tasks.cancel(delegated, task.id), NotFound);
    assert.equal((await tasks.get(person, task.id)).state, 'input-required');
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
