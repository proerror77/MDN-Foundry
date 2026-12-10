import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { z } from 'zod';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Actions } from '../packages/runtime/actions.js';
import { Automation, workflowSchema } from '../packages/runtime/automation.js';
import { cognitiveContextSchema, cognitiveStepSchema } from '../packages/runtime/cognitive-workflow.js';
import { setModelClearance, type ModelClearance } from '../packages/runtime/model-egress.js';
import { validateWorkflowLlmModel, workflowLlmSchema } from '../packages/runtime/workflow-llm.js';
import { readWorkflowRevision } from '../packages/runtime/workflow-records.js';
import { fixture, principal } from './platform-fixture.js';

const legacy = {
  name: 'Review',
  mergeAction: 'Merge',
  mergeObjectParameter: 'object',
  goal: 'Prepare a proposal',
  actions: ['Stage'],
  validation: { function: 'Validate', objectParameter: 'object' },
  reviewers: ['reviewer'],
};
const llm = { model: { provider: 'provider', name: 'model-1' }, systemPrompt: ' Keep exact text.\n' };
const proposal = { ...legacy, llm };
const workflow = { name: 'Review workflow', steps: [], proposal };
const clearance: ModelClearance = {
  owner: principal.owner, provider: llm.model.provider, model: llm.model.name, active: true,
  clearance: { sensitivity: 'CONFIDENTIAL', compartments: ['workflow'] },
};

test('the cognitive step contract preserves the prompt and legacy defaults', () => {
  assert.deepEqual(cognitiveStepSchema.parse(proposal).llm, llm);
  assert.equal(cognitiveStepSchema.parse(proposal).goal, legacy.goal);
  assert.equal(cognitiveStepSchema.safeParse({ ...proposal, llm: { ...llm, systemPrompt: '  ' } }).success, false);
  assert.equal(cognitiveStepSchema.safeParse({ ...proposal, llm: { ...llm, provider: 'extra' } }).success, false);
  const parsed = cognitiveStepSchema.parse(legacy);
  assert.equal(Object.hasOwn(parsed, 'llm'), false);
  assert.equal(parsed.maxToolCalls, 24);
  assert.equal(parsed.timeoutSeconds, 900);
  assert.deepEqual(workflowSchema.parse({ ...workflow, proposal: legacy }).proposal, parsed);

  const context = {
    name: legacy.name, goal: legacy.goal, actions: legacy.actions, validation: legacy.validation,
    runId: randomUUID(), scenarioId: randomUUID(), object: { type: 'TestRecord', id: 'record' }, revision: 1,
  };
  assert.equal(cognitiveContextSchema.safeParse(context).success, true);
  assert.equal(cognitiveContextSchema.safeParse({ ...context, llm }).success, false);
});

test('the public LLM schema accepts exact optional no-tool reminders', () => {
  const schema = z.toJSONSchema(workflowLlmSchema);
  assert.deepEqual(Object.keys(schema.properties ?? {}).sort(), ['model', 'noToolReminder', 'systemPrompt']);
  assert.deepEqual(schema.properties?.noToolReminder, { type: 'string', pattern: '\\S' });
  assert.deepEqual(schema.required?.sort(), ['model', 'systemPrompt']);
  const noToolReminder = ' \tSynthetic reminder 🚦 e\u0301\r\n ';
  assert.deepEqual(cognitiveStepSchema.parse({ ...proposal, llm: { ...llm, noToolReminder } }).llm,
    { ...llm, noToolReminder });
  assert.equal(Object.hasOwn(workflowLlmSchema.parse(llm), 'noToolReminder'), false);
  for (const invalid of [null, false, 17, '', ' \t\r\n\u00A0'])
    assert.equal(workflowLlmSchema.safeParse({ ...llm, noToolReminder: invalid }).success, false);
  assert.equal(workflowLlmSchema.safeParse({ ...llm, rules: { noToolReminder } }).success, false);
});

test('model admission requires an applicable clearance and an explicit installed driver declaration', () => {
  const current = {
    owner: principal.owner, requiredClassification: clearance.clearance,
    clearance, driver: { supportedModels: [llm.model] },
  };
  assert.deepEqual(validateWorkflowLlmModel(llm.model, current), { allowed: true });
  for (const changed of [
    undefined, { ...clearance, active: false }, { ...clearance, owner: 'other-owner' },
    { ...clearance, provider: 'old-provider' }, { ...clearance, model: 'old-model' },
    { ...clearance, clearance: { sensitivity: 'INTERNAL' as const, compartments: ['workflow'] } },
    { ...clearance, clearance: { ...clearance.clearance, compartments: [] } },
  ]) {
    assert.deepEqual(validateWorkflowLlmModel(llm.model, { ...current, clearance: changed }),
      { allowed: false, reason: 'model_clearance_denied' });
  }
  for (const driver of [
    undefined, {}, { supportedModels: [] },
    { supportedModels: [{ ...llm.model, provider: 'different-provider' }] },
    { supportedModels: [{ ...llm.model, name: 'different-model' }] },
  ]) {
    assert.deepEqual(validateWorkflowLlmModel(llm.model, { ...current, driver }),
      { allowed: false, reason: 'model_unsupported' });
  }
});

function unsupported(error: unknown): boolean {
  assert.ok(error instanceof z.ZodError);
  assert.deepEqual(error.issues.map(({ path, message }) => ({ path, message })), [{
    path: ['proposal', 'llm'], message: 'Workflow step llm configuration is unsupported by this runtime',
  }]);
  return true;
}

test('configured workflow saves and exact-revision publication fail before committing changes', async t => {
  const { db, metadata, model, capabilities, close } = await fixture();
  t.after(close);
  const ontology = model.document.id;
  await setGrants(db, principal.owner, [...businessGrants(model), { resource: ontology, permission: 'manage_definition' }]);
  await setModelClearance(db, clearance);
  const access = await Access.load(db, principal);
  const automation = new Automation(db, metadata, new Actions(db, capabilities.functions));
  await assert.rejects(automation.workflow(access, model, workflow), unsupported);
  assert.equal((await db.query(`SELECT id FROM ${db.schema}.workflows`)).rowCount, 0);

  const id = randomUUID();
  const priorBody = workflowSchema.parse({ ...workflow, proposal: legacy });
  // Simulate a configured draft restored from storage while revision 1 is published.
  await db.query(
    `INSERT INTO ${db.schema}.workflows
       (id,owner,ontology,name,body,revision,published_body,published_revision,published_release,published_target)
     VALUES($1,$2,$3,$4,$5,2,$6,1,$7,'TestRecord')`,
    [id, principal.owner, ontology, workflow.name, workflow, priorBody, model.release],
  );
  await assert.rejects(automation.workflow(access, model, { ...workflow, id, revision: 2 }), unsupported);
  await assert.rejects(automation.publishWorkflow(access, model, { id, revision: 2, targetType: 'TestRecord' }), unsupported);
  const { rows: [stored] } = await db.query(
    `SELECT revision,body,published_revision,published_body FROM ${db.schema}.workflows WHERE id=$1`, [id],
  );
  assert.deepEqual(stored, { revision: 2, body: workflow, published_revision: 1, published_body: priorBody });
  assert.equal(await readWorkflowRevision(db, { id, owner: principal.owner, ontology }, 2), undefined);
});
