import assert from 'node:assert/strict';
import { generateKeyPairSync, randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { test, type TestContext } from 'node:test';
import { PermissionDenied } from '../packages/core/identity.js';
import { Access, businessGrants, setGrants, type Grant } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation } from '../packages/runtime/automation.js';
import { Effects } from '../packages/runtime/effects.js';
import { ExternalOperations } from '../packages/runtime/external-operations.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { OntologyDataMigrations } from '../packages/runtime/ontology-migrations.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { WorkflowTrials } from '../packages/runtime/workflow-trials.js';
import { fixture, principal } from './platform-fixture.js';

const person = { ...principal, clientId: 'record-reader' };
const service = 'record-service';
const record = { type: 'TestRecord', id: 'original' };
const other = { type: 'OtherRecord', id: 'second' };
const shared = 'PlatformFixture/sharedProperty/DisplayName';
const concrete = (type: string) => 'PlatformFixture/property/' + type + '/name';

async function savedGrants(t: TestContext, sharedActor: string | null) {
  const { db, model: base, metadata, publisher, close } = await fixture();
  t.after(close);
  const doc = structuredClone(base.document);
  doc.version = '2';
  doc.dataSources = [];
  const type = doc.objectTypes.find(t => t.apiName === record.type)!;
  doc.sharedProperties = [{ ...type.properties.name!, apiName: 'DisplayName' }];
  type.properties.name!.sharedProperty = 'DisplayName';
  doc.objectTypes.push({ ...structuredClone(type), apiName: other.type });
  const ref = { type: 'object', properties: { type: { const: record.type }, id: { type: 'string' } }, required: ['type', 'id'] };
  doc.functionTypes = [{ apiName: 'Validate', description: 'Validate a record',
    parameters: { type: 'object', properties: { object: ref }, required: ['object'] }, returns: { type: 'boolean' } }];
  const action = {
    description: 'Edit a record', objectParameters: { object: record.type }, submissionCriteria: [],
    result: { type: record.type, id: { parameter: 'object', path: ['id'] } },
  };
  doc.actionTypes = [{
    ...action, apiName: 'Rename',
    parameters: { type: 'object', properties: { object: ref, revision: { type: 'integer' } }, required: ['object', 'revision'] },
    rules: [{ op: 'editObject', object: { parameter: 'object' }, expectedRevision: { parameter: 'revision' },
      properties: { name: { literal: 'updated' } } }],
  }, {
    ...action, apiName: 'Merge',
    parameters: { type: 'object', properties: { object: ref, revision: { type: 'integer' }, scenarioId: { type: 'string' } },
      required: ['object', 'revision', 'scenarioId'] },
    rules: [{ op: 'applyScenario', scenario: { parameter: 'scenarioId' }, expectedRevision: { parameter: 'revision' },
      objectTypes: [record.type], linkTypes: [] }],
  }];
  const runtime = assembleRuntime(db, doc.functionTypes, new Map([['Validate', async () => true]]));
  const model = await metadata.publish(doc, runtime, publisher);
  await db.query(`INSERT INTO ${db.schema}.property_security(ontology,type,property) VALUES ($1,'sharedProperty','DisplayName')`, [doc.id]);
  if (sharedActor) {
    const key = generateKeyPairSync('ed25519').publicKey.export({ type: 'spki', format: 'pem' });
    await db.query(`INSERT INTO ${db.schema}.on_behalf_of_clients(client_id,service_owner,keys) VALUES ($1,$2,$3)`,
      [person.clientId, service, { first: key }]);
  }
  const concreteActor = sharedActor === service ? person.owner : service;
  const grants: Grant[] = [...businessGrants(model), { resource: doc.id, permission: 'edit_definition' }];
  const grant = (actor: string, ...resources: string[]) => setGrants(db, actor, [
    ...grants, ...resources.map(resource => ({ permission: 'view_property' as const, resource })),
  ]);
  await grant(sharedActor ?? principal.owner, shared);
  if (sharedActor) await grant(concreteActor, concrete(record.type), concrete(other.type));
  const access = () => Access.load(db, sharedActor ? person : principal);
  const graph = async () => new Objects(db, model, await access());
  for (const object of [record, other]) await (await graph()).create(object, { id: object.id, name: object.type });
  return { db, model, metadata, runtime, access, graph, grant, grants, concreteActor };
}

type Setup = Awaited<ReturnType<typeof savedGrants>>;

async function enqueue({ db, model, graph, runtime }: Setup) {
  const reader = await graph();
  assert.equal((await reader.read(record)).properties.name, record.type);
  const request = randomUUID();
  await runtime.actions.apply(reader.access, model, 'Rename', { object: record, revision: 1 }, request);
  let calls = 0;
  const effects = new Effects(db, new Map([['Changed', async () => { calls++; }]]));
  await db.transaction(tx => effects.enqueue(tx, reader.access, model, 'Rename', request,
    [{ name: 'Changed', handler: 'Changed', payload: {} }]));
  const row = async () => (await db.query(`SELECT id,requirements,state FROM ${db.schema}.action_effects WHERE request_id=$1`, [request])).rows[0]!;
  return { effects, calls: () => calls, row };
}

for (const sharedActor of [person.owner, service]) {
  for (const retry of [false, true]) {
    test(`saved grant effect ${retry ? 'retry' : 'delivery'} with shared grant for ${sharedActor}`, async t => {
      const f = await savedGrants(t, sharedActor);
      const { effects, calls, row } = await enqueue(f);
      assert.ok((await row()).requirements.some((r: Grant) => r.resource === shared));
      if (retry) {
        await f.db.query(`UPDATE ${f.db.schema}.on_behalf_of_clients SET keys='{}' WHERE client_id=$1`, [person.clientId]);
        await f.grant(f.concreteActor);
        await effects.runOne();
        const failed = await row();
        assert.equal(failed.state, 'failed');
        assert.equal(calls(), 0);
        await assert.rejects(effects.retry(await f.access(), failed.id), /permissions changed/);
        await f.grant(f.concreteActor, concrete(record.type));
        await effects.retry(await f.access(), failed.id);
      }
      assert.ok(await effects.runOne());
      assert.equal((await row()).state, 'completed');
      assert.equal(calls(), 1);
    });
  }

  test('confirmed operation retains the shared grant for ' + sharedActor, async t => {
    const f = await savedGrants(t, sharedActor);
    const ops = new ExternalOperations(f.db);
    const reader = await f.graph();
    assert.equal((await reader.read(record)).properties.name, record.type);
    const key = randomUUID(), result = { local: 'confirmed' };
    await ops.run(person.owner, key, record, async () => {}, async () => result, reader);
    assert.equal((await ops.inspect(person.owner, key))?.state, 'confirmed');
    assert.deepEqual(await ops.recover(person.owner, key, record, await f.graph()), result);
    await f.grant(sharedActor);
    await assert.rejects(ops.recover(person.owner, key, record, await f.graph()), PermissionDenied);
  });
}

for (const operation of ['continue', 'merge']) {
  test('Scenario journal preserves mixed grants on ' + operation, async t => {
    const { db, model, runtime, access, graph } = await savedGrants(t, person.owner);
    const scenarios = new Scenarios(db);
    const session = await scenarios.openSession(await access());
    const { id } = await scenarios.create(await access(), model, { name: 'Proposal', requestId: randomUUID(),
      ...(operation === 'continue' ? { kind: 'temporary', sessionId: session.id } : {}) });
    const view = await scenarios.view(await access(), model, id);
    await runtime.actions.apply(await access(), view, 'Rename', { object: record, revision: 1 }, randomUUID());
    const { revision } = await scenarios.inspect(await access(), model, id);
    if (operation === 'continue') {
      const next = await scenarios.continueScenario(await access(), model, { id, revision, requestId: randomUUID() });
      const continued = new Objects(db, await scenarios.view(await access(), model, next.id), await access());
      assert.equal((await continued.read(record)).properties.name, 'updated');
    } else {
      await runtime.actions.apply(await access(), model, 'Merge', { object: record, revision, scenarioId: id }, randomUUID());
      assert.equal((await (await graph()).read(record)).properties.name, 'updated');
    }
  });
}

test('copy to another ontology with mixed grants', async t => {
  const f = await savedGrants(t, service);
  const target = 'CopyTarget', { db, runtime, metadata, model, access, grants } = f;
  await setGrants(db, 'publisher', [{ resource: target, permission: 'manage_definition' }]);
  const copy = await new Metadata(db, target).publish({ ...model.document, id: target }, runtime,
    await Access.load(db, { owner: 'publisher', scopes: [] }));
  grants.push(...businessGrants(copy), { resource: target + '/object/' + record.type, permission: 'migrate_objects' });
  await f.grant(service, shared);
  await f.grant(person.owner, concrete(record.type));
  const receipt = await new OntologyDataMigrations(db, metadata).copy(await access(), {
    requestId: randomUUID(), sourceOntology: model.document.id, targetOntology: target, types: { TestRecord: record.type },
  });
  assert.equal(receipt.objects, 1);
  assert.equal((await new Objects(db, copy, await access()).read(record)).properties.name, record.type);
});

async function receiptForBothTypes({ db, model, metadata, runtime, access }: Setup) {
  const automation = new Automation(db, metadata, runtime.actions);
  const wf = await automation.workflow(await access(), model, { name: 'ReviewRecords', steps: [], proposal: {
    name: 'Review', goal: 'Review record', actions: ['Rename'], functions: ['Validate'],
    validation: { function: 'Validate', objectParameter: 'object' }, reviewers: ['reviewer'],
    mergeAction: 'Merge', mergeObjectParameter: 'object',
  } });
  const trials = new WorkflowTrials(db, metadata, runtime.actions, runtime.functions);
  // Evidence is read before model dispatch. A driverless trial still stores a real receipt.
  const receipt = await trials.trialWorkflowStep(await access(), model, {
    workflowId: wf.id, baseRevision: wf.revision, cases: [{ name: 'Both', object: record,
      evidence: [record, other].map(object => ({ object, revision: 1 })) }],
  });
  const read = async (reader?: Access) => trials.getReceipt(reader ?? await access(), model, { receiptId: receipt.receiptId });
  const context = (await db.query(`SELECT access_context FROM ${db.schema}.workflow_trial_receipts WHERE id=$1`,
    [receipt.receiptId])).rows[0]!.access_context;
  return { receipt, read, context };
}

test('trial receipt checks both concrete implementations of a shared property', async t => {
  const f = await savedGrants(t, service);
  const { read, receipt, context } = await receiptForBothTypes(f);
  const reader = await f.access();
  assert.deepEqual(await read(reader), receipt);
  const expected = [other.type, record.type].map(type => ({
    ontology: f.model.document.id, permission: 'view_property', resource: shared, concreteProperty: concrete(type),
  }));
  for (const saved of [context.extraGrants, reader.dataRequirements()]) {
    assert.deepEqual(saved.filter((g: Grant) => g.resource === shared), expected);
  }
  await f.grant(person.owner, concrete(record.type));
  await assert.rejects(read(), PermissionDenied);
});

test('ordinary effect and trial preserve the single shared grant stored by the previous engine', async t => {
  const f = await savedGrants(t, null);
  const { read, receipt, context } = await receiptForBothTypes(f);
  assert.deepEqual(await read(), receipt);
  const { row, effects, calls } = await enqueue(f);
  // The previous engine at 52fe940 writes a different projection UUID per installation.
  const stored = JSON.stringify([(await row()).requirements, context], (_, v) => v === f.model.projection ? '$projection' : v);
  const previous = JSON.parse(readFileSync('tests/fixtures/saved-grants.json', 'utf8'));
  assert.equal(stored, JSON.stringify(previous));
  await effects.runOne();
  assert.equal(calls(), 1);
});
