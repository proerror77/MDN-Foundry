import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import { digest } from '../packages/core/identity.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation, assertOnlyCognitiveConfigChanged, configuredWorkflowSchema } from '../packages/runtime/automation.js';
import { Objects } from '../packages/runtime/objects.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { ontologyServices } from '../packages/runtime/services.js';
import { readWorkflowRevision } from '../packages/runtime/workflow-records.js';
import { fixture, principal } from './platform-fixture.js';

const targetType = 'TestRecord';
const object = { type: targetType, id: 'original' };
const step = (name: string) => ({
  name, action: 'Rename', input: { object: { object: true }, revision: { property: '$revision' }, name: { literal: name } },
});
const proposal = {
  name: 'Classify', goal: 'Review record', actions: ['Rename'], functions: ['Validate'],
  validation: { function: 'Validate', objectParameter: 'object' }, reviewers: ['reviewer'],
  mergeAction: 'Merge', mergeObjectParameter: 'object',
};

async function setup(t: TestContext) {
  const f = await fixture();
  t.after(f.close);
  const document = structuredClone(f.model.document);
  document.version = '2';
  document.dataSources = [];
  document.functionTypes = ['Validate', 'Inspect'].map(apiName => ({
    apiName, description: 'Check a synthetic record', parameters: { type: 'object' }, returns: { type: 'boolean' },
  }));
  const ref = { type: 'object', properties: { type: { const: targetType }, id: { type: 'string' } }, required: ['type', 'id'] };
  const action = {
    description: 'Synthetic edit', objectParameters: { object: targetType }, submissionCriteria: [],
    result: { type: targetType, id: { parameter: 'object', path: ['id'] } },
  };
  document.actionTypes = [{
    ...action, apiName: 'Rename',
    parameters: { type: 'object', properties: { object: ref, revision: { type: 'integer' }, name: { type: 'string' } },
      required: ['object', 'revision', 'name'], additionalProperties: false },
    rules: [{ op: 'editObject', object: { parameter: 'object' }, expectedRevision: { parameter: 'revision' },
      properties: { name: { parameter: 'name' } } }],
  }, {
    ...action, apiName: 'Merge',
    parameters: { type: 'object', properties: { object: ref, revision: { type: 'integer' }, scenarioId: { type: 'string' } },
      required: ['object', 'revision', 'scenarioId'], additionalProperties: false },
    rules: [{ op: 'applyScenario', scenario: { parameter: 'scenarioId' }, expectedRevision: { parameter: 'revision' },
      objectTypes: [targetType], linkTypes: [] }],
  }];
  const runtime = assembleRuntime(f.db, document.functionTypes, new Map([
    ['Validate', async () => true], ['Inspect', async () => true],
  ]));
  const model = await f.metadata.publish(document, runtime, f.publisher);
  await setGrants(f.db, principal.owner, [...businessGrants(model), { permission: 'manage_definition', resource: document.id }]);
  const access = await Access.load(f.db, principal);
  const automation = new Automation(f.db, f.metadata, runtime.actions);
  const graph = new Objects(f.db, model, access);
  await graph.create(object, { id: object.id, name: 'Original' });
  const base = await automation.workflow(access, model, { name: 'Consultation', steps: [step('A'), step('B')], proposal });
  const publication = { id: base.id, revision: base.revision, targetType };
  await automation.publishWorkflow(access, model, publication);
  const services = ontologyServices(f.db, f.metadata, { ...runtime, projectTaskResult: x => x }, runtime.functions,
    runtime.effects, runtime.actions);
  const preview = services.get('preview_workflow_structure')!, stage = services.get('stage_workflow_structure_draft')!;
  assert.equal(stage.httpOnly, true);
  const input = { workflowId: base.id, baseRevision: base.revision };
  const scenarios = new Scenarios(f.db);
  const created = await scenarios.create(access, model, { requestId: randomUUID(), name: 'Test edits' });
  const scenario = { id: created.id, revision: created.revision, object };
  return { ...f, model, access, automation, graph, base, publication, preview, stage, input, scenarios, scenario };
}

test('ordered Actions use a real Scenario, roll back all edits, and stage only an unpublished fork', async t => {
  const f = await setup(t);
  const third = { ...step('C'), input: { ...step('C').input, object: { step: 'B' } } };
  const edit = { ...f.input, steps: [step('B'), third, step('A')], functions: ['Inspect'], scenario: f.scenario };
  const result = await f.preview.invoke(principal, edit) as Awaited<ReturnType<Automation['workflowStructure']>>;
  assert.deepEqual(result.validation, { mode: 'scenario', checkedSteps: ['B', 'C', 'A'], cognitiveExecuted: false });
  assert.deepEqual(result.dependencies.edges, [{ from: 'B', to: 'C', parameter: 'object' }]);
  assert.deepEqual(result.diff.steps.added, ['C']);
  assert.equal(result.diff.steps.moved.length, 2);
  assert.deepEqual(result.diff.functions.removed, ['Validate']);
  assert.deepEqual(result.candidateBody.proposal?.reviewers, ['reviewer']);
  assert.deepEqual(result.candidateBody.proposal?.validation, proposal.validation);
  assert.throws(() => assertOnlyCognitiveConfigChanged(configuredWorkflowSchema.parse(f.base), result.candidateBody));
  const request = { ...edit, expectedStructureDigest: result.structureDigest };
  await assert.rejects(f.stage.invoke(principal, { ...request, functions: [] }), /structure preview/);
  const saved = await f.stage.invoke(principal, request) as typeof result;
  assert.ok(saved.draft && !saved.draft.published);
  assert.notEqual(saved.draft.id, f.base.id);
  const identity = { id: saved.draft.id, owner: principal.owner, ontology: f.model.document.id };
  const fork = await readWorkflowRevision(f.db, identity, saved.draft.revision);
  assert.equal(fork?.body_digest, result.candidateBodyDigest);
  assert.equal(digest(fork?.body), result.candidateBodyDigest);
  assert.deepEqual((await f.automation.listPublishedWorkflows(f.access, f.model)).items.map(row => row.id), [f.base.id]);
  assert.equal(await readWorkflowRevision(f.db, { ...identity, id: f.base.id }, 2), undefined);
  assert.equal((await f.graph.read(object)).properties.name, 'Original');
  const state = await f.scenarios.inspect(f.access, f.model, f.scenario.id);
  assert.equal(state.revision, f.scenario.revision);
  assert.equal(state.objects.length, 0);
});

test('reject stale publications, schema escapes, unresolved dependencies and insufficient privileges', async t => {
  const f = await setup(t);
  const edit = { ...f.input, steps: [step('B')] };
  const check = (input: unknown) => f.preview.invoke(principal, input);
  const result = await check(edit) as Awaited<ReturnType<Automation['workflowStructure']>>;
  assert.deepEqual(result.diff.steps.removed, ['A']);
  assert.equal(result.validation.mode, 'static');
  await assert.rejects(f.stage.invoke(principal, { ...edit, expectedStructureDigest: result.structureDigest }), /Scenario/);
  for (const invalid of [
    { baseRevision: 99 }, { reviewers: ['self'] }, { mergeAction: 'Rename' }, { validation: {} }, { functions: ['Unknown'] },
    { actions: ['Merge'] }, { actions: ['Rename', 'Rename'] }, { steps: [step('A'), step('A')] },
    { steps: [{ ...step('A'), action: 'Unknown' }] }, { steps: [{ ...step('A'), input: {} }] },
    { steps: [{ ...step('A'), input: { ...step('A').input, object: { step: 'B' } } }, step('B')] },
    { scenario: { ...f.scenario, revision: f.scenario.revision + 1 } },
  ]) await assert.rejects(check({ ...edit, ...invalid }), JSON.stringify(invalid));
  await assert.rejects(check({ ...f.input, steps: [step('A'), step('B')] }), /unchanged/);
  const tools = { ...f.input, functions: ['Inspect'] };
  const preview = await check(tools) as typeof result;
  const stage = { ...tools, expectedStructureDigest: preview.structureDigest };
  await f.automation.publishWorkflow(f.access, f.model, f.publication);
  await assert.rejects(f.stage.invoke(principal, stage), /structure preview/);
  await setGrants(f.db, principal.owner, [...businessGrants(f.model), { permission: 'edit_definition', resource: f.model.document.id }]);
  const refreshed = await check(tools) as typeof result;
  await assert.rejects(f.stage.invoke(principal, { ...tools, expectedStructureDigest: refreshed.structureDigest }));
  await setGrants(f.db, principal.owner, businessGrants(f.model));
  await assert.rejects(check(tools));
});
