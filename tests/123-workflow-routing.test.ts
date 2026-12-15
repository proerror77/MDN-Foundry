import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Automation, configuredWorkflowSchema } from '../packages/runtime/automation.js';
import { Objects } from '../packages/runtime/objects.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { fixture, principal } from './platform-fixture.js';

const targetType = 'TestRecord';
const object = { type: targetType, id: 'routing-test' };
const step = (name: string) => ({
  name, action: 'Rename', input: { object: { object: true }, revision: { property: '$revision' }, name: { literal: name } },
});
const when = (equals: string) => ({ property: 'name', equals });

async function setup(t: TestContext) {
  const f = await fixture();
  t.after(f.close);
  const document = structuredClone(f.model.document);
  document.version = '2';
  document.dataSources = [];
  document.functionTypes = [];
  document.actionTypes = [{
    apiName: 'Rename', description: 'Edit in a Scenario or an isolated run',
    objectParameters: { object: targetType }, submissionCriteria: [],
    result: { type: targetType, id: { parameter: 'object', path: ['id'] } },
    parameters: { type: 'object', properties: {
      object: { type: 'object', properties: { type: { const: targetType }, id: { type: 'string' } }, required: ['type','id'] },
      revision: { type: 'integer' }, name: { type: 'string' },
    }, required: ['object','revision','name'], additionalProperties: false },
    rules: [{ op: 'editObject', object: { parameter: 'object' }, expectedRevision: { parameter: 'revision' },
      properties: { name: { parameter: 'name' } } }],
  }];
  const model = await f.metadata.publish(document, f.capabilities, f.publisher);
  await setGrants(f.db, principal.owner, [...businessGrants(model), { permission: 'manage_definition', resource: document.id }]);
  const access = await Access.load(f.db, principal);
  const automation = new Automation(f.db, f.metadata, f.capabilities.actions);
  const graph = new Objects(f.db, model, access);
  await graph.create(object, { id: object.id, name: 'Original' });
  const base = await automation.workflow(access, model, { name: 'Routing', steps: [step('Before')] });
  await automation.publishWorkflow(access, model, { id: base.id, revision: base.revision, targetType });
  const scenarios = new Scenarios(f.db);
  const created = await scenarios.create(access, model, { requestId: randomUUID(), name: 'Routing preview' });
  const scenario = { id: created.id, revision: created.revision, object };
  return { ...f, model, access, automation, graph, base, scenarios, scenario };
}

test('routing rejects ambiguous or unbounded plans', () => {
  const parse = (...steps: unknown[]) => configuredWorkflowSchema.parse({ name:'Routing', steps });
  for (const repeat of [0, -1, 1.5, 6]) assert.throws(() => parse({ ...step('A'), repeat }));
  assert.throws(() => parse(...['A','B','C','D','E'].map(name => ({ ...step(name), repeat:5 }))), /expanded/);
  assert.throws(() => parse({ ...step('A'), when: when('Original') },
    { ...step('B'), input: { object:{step:'A'} } }), /cannot be skipped/);
  assert.throws(() => parse({ ...step('A'), when: {property:'name', equals: {not:'value'}} }));
  assert.throws(() => parse({ ...step('A'), when: {property:'name', equals:'Original', eval:'skip'} }));
  assert.equal(parse(...['A','B','C','D'].map(name => ({ ...step(name), repeat:5 }))).steps.length, 4);
});

test('Scenario and worker agree on guarded repetitions, final bindings and durable progress', async t => {
  const { automation, access, model, graph, base, scenario, scenarios, db } = await setup(t);
  const next = step('Final');
  const steps = [
    { ...step('NotTaken'), when: when('Closed') },
    { ...step('Qualified'), when: when('Original'), repeat:2 },
    { ...step('Update'), repeat:2 },
    { ...next, input: { ...next.input, object: { step:'Update' } }, when: when('Update') },
  ];
  const edit = { workflowId:base.id, baseRevision:1, steps, scenario };
  const preview = await automation.workflowStructure(access,model,edit);
  assert.deepEqual(preview.validation.checkedSteps, ['Qualified','Update','Update','Final']);
  assert.deepEqual(preview.validation.skippedSteps, ['NotTaken','Qualified']);
  assert.deepEqual(preview.dependencies.properties, ['name']);
  assert.equal((await graph.read(object)).properties.name,'Original');
  assert.equal((await scenarios.inspect(access,model,scenario.id)).revision,scenario.revision);
  const staged = await automation.workflowStructure(access,model,{...edit,expectedStructureDigest:preview.structureDigest},true);
  const id = staged.draft!.id;
  await automation.publishWorkflow(access,model,{id,revision:1,targetType});
  const request = {workflow:id,revision:1,object,requestId:randomUUID()};
  const run = await automation.runPublishedWorkflow(access,model,request);
  assert.equal(await automation.runOne(),true);
  assert.equal((await graph.read(object)).properties.name,'Final');
  const receipts = await db.query(`SELECT position,request_id FROM ${db.schema}.workflow_steps WHERE run_id=$1 ORDER BY position`, [run.id]);
  assert.deepEqual(receipts.rows.map(r=>r.position),[1,3,4,5]);
  assert.equal(new Set(receipts.rows.map(r=>r.request_id)).size,4);
  const runs = await automation.list(access,model,'workflow_runs');
  const current = runs.items.find(r=>r.id===run.id)!;
  assert.equal(current.state,'completed');
  assert.equal(current.stepCount,6);
  assert.equal(current.step,6);
  assert.deepEqual(current.results.map((r:{step:string})=>r.step),['Qualified','Update','Update','Final']);
  assert.equal((await automation.runPublishedWorkflow(access,model,request)).id,run.id);
  assert.equal(await automation.runOne(),false);
  await assert.rejects(automation.workflowStructure(access,model,{...edit,steps:[{...step('Bad'),when:{property:'missing',equals:null}}]}), /stored target property/);

  // The row remains readable, but taking a branch would disclose its protected name.
  await db.query(`INSERT INTO ${db.schema}.object_policies(ontology,type,policy) VALUES ($1,$2,$3)`,
    [model.document.id, targetType, { properties: { name: { all: [{ op: 'equals', property: 'id', value: 'other' }] } } }]);
  const masked = await Access.load(db, principal);
  const readable = await new Objects(db, model, masked).read(object);
  assert.equal(readable.properties.id, object.id);
  assert.equal(readable.properties.name, null);
  assert.equal((await automation.list(masked, model, 'workflow_runs')).items.some(r => r.id === run.id), false);
  await setGrants(db, principal.owner, [{ resource: model.document.id, permission: 'view_definition' }]);
  const restricted = await Access.load(db, principal);
  assert.equal((await automation.list(restricted, model, 'workflow_runs')).items.some(r => r.id === run.id), false);
});
