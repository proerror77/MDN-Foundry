import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { setModelClearance } from '../packages/runtime/model-egress.js';
import { ontologyServices } from '../packages/runtime/services.js';
import type { WorkflowLlmDriver } from '../packages/runtime/workflow-llm.js';
import { fixture, principal } from './platform-fixture.js';

test('Evolve verifies live trial and impact, stages one property and requires a separate reviewer', async t => {
  const prev = process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION;
  process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION = 'published-v1';
  t.after(() => {
    if (prev === undefined) delete process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION;
    else process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION = prev;
  });
  const f = await fixture();
  t.after(f.close);
  const doc = structuredClone(f.model.document);
  doc.version = '2';
  doc.dataSources = [];
  const targetType = 'TestRecord', object = { type: targetType, id: 'trial' };
  const ref = { type: 'object', properties: { type: { const: targetType }, id: { type: 'string' } }, required: ['type', 'id'] };
  doc.functionTypes = [{ apiName: 'Validate', description: 'Check trial',
    parameters: { type: 'object', properties: { object: ref }, required: ['object'] }, returns: { type: 'boolean' } }];
  const action = {
    description: 'Synthetic edit', objectParameters: { object: targetType }, submissionCriteria: [],
    result: { type: targetType, id: { parameter: 'object', path: ['id'] } },
  };
  doc.actionTypes = [{
    ...action, apiName: 'Rename',
    parameters: { type: 'object', properties: { object: ref, revision: { type: 'integer' } },
      required: ['object', 'revision'], additionalProperties: false },
    rules: [{ op: 'editObject', object: { parameter: 'object' }, expectedRevision: { parameter: 'revision' },
      properties: { name: { literal: 'updated' } } }],
  }, {
    ...action, apiName: 'Merge',
    parameters: { type: 'object', properties: { object: ref, revision: { type: 'integer' }, scenarioId: { type: 'string' } },
      required: ['object', 'revision', 'scenarioId'], additionalProperties: false },
    rules: [{ op: 'applyScenario', scenario: { parameter: 'scenarioId' }, expectedRevision: { parameter: 'revision' },
      objectTypes: [targetType], linkTypes: [] }],
  }];
  const runtime = assembleRuntime(f.db, doc.functionTypes, new Map([['Validate', async () => true]]));
  const model = await f.metadata.publish(doc, runtime, f.publisher);
  const grants = [...businessGrants(model), { permission: 'manage_definition' as const, resource: doc.id }];
  await setGrants(f.db, principal.owner, grants);
  const llm = { provider: 'synthetic', name: 'fixture' };
  await setModelClearance(f.db, { owner: principal.owner, provider: llm.provider, model: llm.name, active: true,
    clearance: { sensitivity: 'CONFIDENTIAL', compartments: [] } });
  const driver: WorkflowLlmDriver = {
    provider: llm.provider, model: llm.name, supportedModels: [llm],
    async run() { throw new Error('Unexpected legacy driver'); },
    async runConfigured(prompt, tools, _signal, _config, authorize) {
      await authorize();
      const { scenarioId, revision } = JSON.parse(prompt.split('\n').at(-1)!);
      await tools.get('apply_action')!.invoke({ action: 'Rename', scenarioId, input: { object, revision } });
      await tools.get('submit_workflow_proposal')!.invoke({});
      return { usage: { inputTokens: 10, outputTokens: 10, totalTokens: 20, turns: 1, costUsd: 0.001 } };
    },
  };
  const services = ontologyServices(f.db, f.metadata, { ...runtime, projectTaskResult: x => x }, runtime.functions,
    runtime.effects, runtime.actions, doc.id, { workflowLlmDriver: driver });
  const call = (name: string, input: unknown, actor = principal): Promise<any> => services.get(name)!.invoke(actor, input);
  const project = 'IntakeProject';
  await call('project', { ontology: doc.id, id: project, name: 'Intake' });
  await call('assign_project', { ontology: doc.id, project, resources: [resource(doc.id, 'object', targetType)] });
  const { id: workflowId, revision: baseRevision } = await call('save_workflow', {
    name: 'Intake', steps: [], proposal: {
      name: 'Classify', goal: 'Review record', actions: ['Rename'], functions: ['Validate'],
      validation: { function: 'Validate', objectParameter: 'object' }, reviewers: ['reviewer'],
      mergeAction: 'Merge', mergeObjectParameter: 'object', llm: { model: llm, systemPrompt: 'Classify' },
    },
  });
  const publication = { id: workflowId, revision: baseRevision, targetType };
  await call('publish_workflow', publication);
  const inspection = await call('inspect_workflow_revisions', { workflowId, revision: baseRevision });
  const receipt = await call('trial_workflow_step', { workflowId, baseRevision,
    variants: [{ name: 'lean', goal: 'Classify' }],
    cases: [{ name: 'intake', fixtureEdits: [{ op: 'create', object, properties: { id: object.id, name: 'initial' } }], object }],
  });
  assert.equal(receipt.status, 'completed');
  const change = { kind: 'property', object_type: targetType, name: 'intentScore', rationale: 'Record intent', value_type: 'number' };
  const { impactDigest } = await call('analyze_change_impact', {
    ontologyRelease: model.release, changedProperties: [{ objectType: targetType, property: change.name }],
  });
  const request = { workflowId, baseRevision, baseBodyDigest: inspection.snapshot.bodyDigest,
    runId: randomUUID(), requestedBy: 'fleet-reviewer', ontologyRelease: model.release, change, impactDigest,
    trialReceiptId: receipt.receiptId, trialReceiptDigest: receipt.receiptDigest };
  const submit = (override = {}) => call('prepare_evolve_ontology_branch', { ...request, ...override });
  const bad = 'a'.repeat(64);
  for (const input of [{ requestedBy: undefined }, { requestedBy: ' ' }, { ontologyRelease: bad }, { trialReceiptDigest: bad }, { baseBodyDigest: bad },
    { impactDigest: bad }, { trialReceiptId: randomUUID() }, { baseRevision: 2 }, { change: { ...change, name: 'id' } },
    { change: { ...change, required: true } }, { change: { ...change, value_type: 'object' } }])
    await assert.rejects(submit(input));
  assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.ontology_branches`)).rowCount, 0);
  const [first, again] = await Promise.all([submit(), submit()]);
  assert.deepEqual(first, again);
  assert.equal(first.status, 'submitted');
  assert.equal(first.requestedBy, request.requestedBy);
  await assert.rejects(submit({ requestedBy: 'other-owner' }), /input has changed/);
  assert.equal(first.requiresIndependentApproval, true);
  assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.ontology_branches`)).rowCount, 1);
  const branch = await call('get_branch', { id: first.branchId });
  assert.equal(branch.project, project);
  assert.ok(!('evolve_requester' in branch));
  assert.equal(branch.candidate, first.candidateDigest);
  assert.equal(branch.revision, first.branchRevision);
  const candidate = await f.metadata.get(branch.candidate);
  assert.equal(candidate.object(targetType).properties.intentScore?.schema.type, 'number');
  assert.equal(candidate.object(targetType).properties.intentScore?.required, false);
  assert.equal((await f.metadata.active()).release, model.release);
  assert.ok(!model.object(targetType).properties.intentScore);
  const review = { id: branch.id, revision: branch.revision, release: branch.candidate };
  await assert.rejects(call('review_branch', review), /separate reviewer/);
  for (const owner of [request.requestedBy, request.requestedBy.toUpperCase(), principal.owner.toUpperCase()]) {
    await setGrants(f.db, owner, grants);
    await assert.rejects(call('review_branch', review, { ...principal, owner }), /separate reviewer/);
  }
  await assert.rejects(submit({ change: { ...change, value_type: 'boolean' } }), /input has changed/);
  await setGrants(f.db, 'other-owner', grants);
  await assert.rejects(call('prepare_evolve_ontology_branch', request, { ...principal, owner: 'other-owner' }));
  await call('publish_workflow', publication);
  await assert.rejects(submit(), /input has changed/);
  await call('review_branch', { id: branch.id, revision: branch.revision, release: branch.candidate },
    { ...principal, owner: 'other-owner' });
  assert.equal((await call('get_branch', { id: branch.id })).state, 'approved');
  assert.equal((await f.metadata.active()).release, model.release);
  await setGrants(f.db, principal.owner, businessGrants(model));
  await assert.rejects(submit({ runId: randomUUID() }));
});
