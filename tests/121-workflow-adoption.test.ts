import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import { Conflict, NotFound, PermissionDenied } from '../packages/core/identity.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Automation } from '../packages/runtime/automation.js';
import { Objects } from '../packages/runtime/objects.js';
import { ontologyServices } from '../packages/runtime/services.js';
import { inspectWorkflowAdoption } from '../packages/runtime/workflow-adoption.js';
import { fixture, principal } from './platform-fixture.js';

const targetType = 'TestRecord';
const definition = (candidate: boolean) => ({
  name: 'Record copy',
  steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: candidate ? 'id' : 'name' } } }],
});

async function setup(t: TestContext) {
  const { db, metadata, capabilities, publisher, model: original, close } = await fixture();
  t.after(close);
  const document = structuredClone(original.document);
  document.version = '2';
  document.actionTypes.push({
    apiName: 'CopyRecord', description: 'Create a synthetic record',
    parameters: { type:'object', properties: { id: { type:'string' } }, required: ['id'] },
    objectParameters: {}, submissionCriteria: [],
    rules: [{
      op:'createObject', object: { type:targetType, id: { parameter:'id' } },
      properties: { id: { parameter:'id' }, name: { parameter:'id' } },
    }],
    result: { type:targetType, id: { parameter:'id' } },
  });
  const model = await metadata.publish(document, capabilities, publisher);
  const grants = [...businessGrants(model), { resource:document.id, permission:'manage_definition' as const }];
  await setGrants(db, principal.owner, grants);
  const access = await Access.load(db, principal);
  const automation = new Automation(db, metadata, capabilities.actions);
  const { id } = await automation.workflow(access, model, definition(false));
  const publish = (revision: number) => automation.publishWorkflow(access, model, { id, revision, targetType });
  await publish(1);
  const input = { workflowId:id, baseRevision:1, candidateRevision:2 };
  const inspect = (extra = {}) => inspectWorkflowAdoption(db, metadata, document.id, access, { ...input, ...extra });
  const submit = async (revision: number, draft = false) => {
    const object = { type:targetType, id:randomUUID() };
    await new Objects(db, model, access).create(object, { id:object.id, name:'copy-' + object.id });
    const request = { workflow:id, object, requestId:randomUUID() };
    return draft ? automation.run(access, model, request) : automation.runPublishedWorkflow(access, model, { ...request, revision });
  };
  const candidate = async () => {
    await automation.workflow(access, model, { ...definition(true), id, revision:1 });
    await publish(2);
  };
  const service = ontologyServices(db, metadata, { ...capabilities, projectTaskResult: result => result }, capabilities.functions, capabilities.effects,
    capabilities.actions, document.id).get('inspect_workflow_adoption')!;
  return { db, access, automation, model, id, input, inspect, submit, candidate, publish, grants, service };
}

test('published revisions require actual scoped consumption before suggesting generation-guarded rollback', async t => {
  const { access, automation, model, id, inspect, submit, candidate, publish, service, input } = await setup(t);
  assert.equal((await inspect()).status, 'stale_publication');
  for (let i=0; i<3; i++) {
    await submit(1);
    assert.equal(await automation.runOne(), true);
  }
  await candidate();
  const initial = await inspect();
  assert.equal(initial.status, 'published');
  assert.equal(initial.baseline?.completed, 3);
  assert.equal(initial.candidate?.queued, 0);
  assert.equal(initial.rollback, null);
  await submit(2, true);
  assert.equal(await automation.runOne(), true);
  assert.equal((await inspect()).candidate?.queued, 0, 'identical draft is not a published run');
  await submit(2);
  const pending = await inspect();
  assert.equal(pending.candidate?.queued, 1);
  assert.equal(pending.status, 'published');
  assert.equal(await automation.runOne(), true);
  const partial = await inspect();
  assert.equal(partial.status, 'insufficient_evidence');
  assert.equal(partial.candidate?.failed, 1);
  assert.equal(partial.rollback, null);
  for (let i=0; i<2; i++) {
    await submit(2);
    assert.equal(await automation.runOne(), true);
  }
  const report = await inspect({ expectedGeneration:initial.publicationGeneration });
  assert.equal(report.status, 'regression');
  assert.deepEqual(report.reasons, ['failure_rate']);
  assert.equal(report.baseline?.failureRate, 0);
  assert.equal(report.candidate?.failureRate, 1);
  assert.equal(report.baseline?.meanCostUsd, null);
  assert.ok(report.baseline?.meanLatencyMs != null);
  assert.deepEqual(await service.invoke(principal, input), report);
  assert.ok(report.rollback?.requiresHumanApproval);
  assert.equal((await inspect()).publishedRevision, 2, 'inspecting must not rollback');
  assert.deepEqual(report.rollback.input, { id, revision:1, targetType, expectedGeneration:'2' });
  await publish(2);
  const stale = await inspect({ expectedGeneration:'2' });
  assert.equal(stale.status, 'stale_publication');
  assert.equal(stale.rollback, null);
  const republished = await inspect();
  assert.equal(republished.status, 'published');
  assert.equal(republished.baseline, null);
  assert.equal(republished.candidate?.queued, 0);
  await assert.rejects(automation.rollbackWorkflow(access, model, { ...report.rollback.input, requestId:randomUUID() }), Conflict);
});

test('inspection is restricted to definition managers within the owning scope', async t => {
  const { db, model, grants, service, input, candidate } = await setup(t);
  await candidate();
  await assert.rejects(service.invoke(principal, { ...input, candidateRevision:1 }));
  await assert.rejects(service.invoke(principal, { ...input, expectedGeneration:'bad' }));
  await assert.rejects(service.invoke({ ...principal, scopes:['ontology:read'] }, input), PermissionDenied);
  await setGrants(db, 'other-owner', grants);
  await assert.rejects(service.invoke({ ...principal, owner:'other-owner' }, input), NotFound);
  await setGrants(db, principal.owner, businessGrants(model));
  await assert.rejects(service.invoke(principal, input), PermissionDenied);
});
