import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import { NotFound, PermissionDenied } from '../packages/core/identity.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation, configuredWorkflowSchema } from '../packages/runtime/automation.js';
import { withScenarioEvaluation } from '../packages/runtime/functions.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { ontologyServices } from '../packages/runtime/services.js';
import type { GraphReceipt } from '../packages/runtime/workflow-graph-trial.js';
import { fixture, principal } from './platform-fixture.js';

const target = 'TestRecord', org = 'review-team', reviewer = { ...principal, owner: 'independent' };
const key = { idPrefix: 'check-', maxIdLength: 80 };
const guard = { ...key, property: 'name', values: ['skip'], relatedType: target };
const step = { name: 'Triage', action: 'Resolve', input: { item: { object: true } } };
const winner = { name: 'guarded', steps: [{ ...step, skipIfUnrelated: guard }] };
const plain = { name: 'unsafe', steps: [{ ...step, when: { property: 'name', equals: 'run' } }] };
const related = (id: string) => ({ type: target, id: key.idPrefix + id });

async function setup(t: TestContext) {
  const { db, metadata, model: original, publisher, close } = await fixture();
  t.after(close);
  const document = structuredClone(original.document);
  document.version = '2';
  document.dataSources = [];
  const ref = { type: 'object', properties: { type: { const: target }, id: { type: 'string' } }, required: ['type', 'id'] };
  const parameters = { type: 'object', properties: { item: ref }, required: ['item'], additionalProperties: false };
  document.functionTypes = [{ apiName: 'ResolveCheck', description: 'Resolve existing check',
    edits: true, parameters, returns: ref }];
  document.actionTypes = [{ apiName: step.action, description: 'Resolve a check', function: 'ResolveCheck',
    objectParameters: { item: target }, submissionCriteria: [], parameters }];
  const runtime = assembleRuntime(db, document.functionTypes, new Map([['ResolveCheck',
    withScenarioEvaluation(async (input, context) => {
      const subject = input.item as { type: string; id: string };
      return context.edit!(subject, async graph => {
        const ref = related(subject.id);
        try {
          const check = await graph.read(ref);
          if (check.properties.name === 'open') await graph.edit(ref, check.revision, { name: 'closed' });
        } catch (error) {
          if (!(error instanceof NotFound)) throw error;
        }
      });
    })]]));
  const model = await metadata.publish(document, runtime, publisher);
  const contract = { ...guard, target, action: step.action, ontology: document.id, assertProperty: 'name',
    from: 'open', to: 'closed' };
  const previous = process.env.FOUNDRY_WORKFLOW_RELATED_GUARDS;
  t.after(() => {
    if (previous === undefined) delete process.env.FOUNDRY_WORKFLOW_RELATED_GUARDS;
    else process.env.FOUNDRY_WORKFLOW_RELATED_GUARDS = previous;
  });
  const enable = () => { process.env.FOUNDRY_WORKFLOW_RELATED_GUARDS = JSON.stringify([contract]); };
  enable();
  const grants = [...businessGrants(model), { resource: document.id, permission: 'manage_definition' as const }];
  for (const who of [principal, reviewer]) await setGrants(db, who.owner, grants);
  await new Organizations(db).create(await Access.load(db, principal), {
    id: org, displayName: 'Review team', members: [{ memberOwner: reviewer.owner, role: 'admin' }],
  });
  const access = (await Access.load(db, principal)).forOrganization(org);
  const automation = new Automation(db, metadata, runtime.actions);
  const graph = new Objects(db, model, access);
  const { id } = await automation.workflow(access, model, { name: 'Check', steps: [step] });
  await automation.publishWorkflow(access, model, { id, revision: 1, targetType: target });
  const pin = { workflowId: id, baseRevision: 1, expectedGeneration: '1' };
  const cases: GraphReceipt['cases'] = [];
  for (const name of ['train', 'holdout', 'retained', 'training-transition', 'core']) {
    const object = { type: target, id: name }, role = name === 'core' ? 'run' : 'skip';
    await graph.create(object, { id: name, name: role });
    const transition = name === 'retained' || name === 'training-transition';
    if (transition) await graph.create(related(name), { id: related(name).id, name: 'open' });
    cases.push({ name, object, revision: 1, split: name.startsWith('train') ? 'train' : 'holdout',
      assertions: [{ property: 'name', equals: role }],
      relatedAssertion: { ...key, type: target, property: 'name', expected: transition ? 'closed' : null } });
  }
  const services = ontologyServices(db, metadata, { ...runtime, projectTaskResult: result => result }, runtime.functions,
    runtime.effects, runtime.actions, document.id);
  const invoke = (name: string, payload: unknown, who = principal) => services.get(name)!.invoke(who, payload, org);
  const trial = (changes = {}) => invoke('trial_workflow_graph', { ...pin, variants: [winner, plain], cases, ...changes }) as Promise<GraphReceipt>;
  const promote = (receipt: GraphReceipt, changes = {}, who = reviewer) => invoke('promote_workflow_graph', {
    ...pin, requestId: randomUUID(), variant: winner.name, receiptId: receipt.receiptId, ...changes,
  }, who);
  return { db, graph, access, automation, model, id, cases, trial, promote, invoke, enable, metadata, runtime, publisher };
}

test('guarded trials preserve the transition missed by a target-only condition, consume and roll back', async t => {
  const { db, graph, access, automation, model, id, trial, promote, invoke, enable } = await setup(t);
  const receipt = await trial();
  assert.deepEqual(await invoke('get_workflow_graph_receipt', { receiptId: receipt.receiptId }), receipt);
  assert.match(receipt.relatedContractDigest!, /^[a-f0-9]{64}$/);
  const cell = (name: string, variant: string) => receipt.cells.find(c => c.caseName === name && c.variant === variant)!;
  assert.deepEqual(cell('retained', plain.name).failedAssertions, [1]);
  assert.equal(cell('retained', winner.name).relatedCounterexample, true);
  assert.equal(cell('core', winner.name).actionCount, 1);
  assert.equal(cell('holdout', winner.name).actionCount, 0);
  assert.deepEqual(cell('train', winner.name).skippedSteps, [step.name]);
  assert.equal((await graph.read(related('retained'))).properties.name, 'open');
  await assert.rejects(promote(receipt, { automatic: true }), PermissionDenied);
  await assert.rejects(promote(receipt, {}, principal), PermissionDenied);
  await assert.rejects(promote(receipt, { variant: plain.name }));
  await promote(receipt);
  async function run(name: string, revision: number) {
    const run = await automation.runPublishedWorkflow(access, model, {
      workflow: id, revision, requestId: randomUUID(), object: { type: target, id: name },
    });
    assert.equal(await automation.runOne(), true);
    const [row] = (await db.query(`SELECT state, step, (SELECT count(*)::int FROM ${db.schema}.workflow_steps
      WHERE run_id=$1) AS actions FROM ${db.schema}.workflow_runs WHERE id=$1`, [run.id])).rows;
    assert.ok(row);
    assert.equal(row.state, 'completed');
    assert.equal(row.step, 1);
    return row.actions;
  }
  assert.equal(await run('train', 2), 0);
  const list = await automation.list(access, model, 'workflow_runs');
  assert.deepEqual(Reflect.get(list.items[0]!, 'skippedSteps'), [step.name]);
  assert.equal(await run('retained', 2), 1);
  assert.equal((await graph.read(related('retained'))).properties.name, 'closed');
  const longId = 'x'.repeat(80);
  await graph.create({ type: target, id: longId }, { id: longId, name: 'skip' });
  assert.equal(await run(longId, 2), 1);
  const pending = await automation.runPublishedWorkflow(access, model, {
    workflow: id, revision: 2, requestId: randomUUID(), object: { type: target, id: 'train' },
  });
  process.env.FOUNDRY_WORKFLOW_RELATED_GUARDS = process.env.FOUNDRY_WORKFLOW_RELATED_GUARDS!.replace('"closed"', '"archived"');
  assert.equal(await automation.runOne(), true);
  const stale = (await db.query(`SELECT step,state FROM ${db.schema}.workflow_runs WHERE id=$1`, [pending.id])).rows[0]!;
  assert.equal(stale.step, 0);
  assert.notEqual(stale.state, 'completed');
  enable();
  await automation.rollbackWorkflow(access, model, {
    id, revision: 1, targetType: target, expectedGeneration: '2', requestId: randomUUID(),
  });
  assert.equal(await run('train', 1), 1);
});

test('related promotion rejects absent counterexamples, changed state, untrusted keys and legacy guards', async t => {
  const { db, graph, access, automation, model, cases, trial, promote, enable } = await setup(t);
  await assert.rejects(automation.workflow(access, model, { name: 'Bypass', steps: winner.steps }));
  assert.throws(() => configuredWorkflowSchema.parse({ name: 'Bypass', steps: [...winner.steps, { ...step, name: 'Consumer' }] }));
  await assert.rejects(trial({ cases: cases.map(({ relatedAssertion, ...sample }) => sample) }), /matching related assertion/);
  await assert.rejects(trial({ variants: [{ name: 'alternate', steps: [{ ...step,
    skipIfUnrelated: { ...guard, idPrefix: 'unrelated-' } }] }] }), /guard changed/);
  const weak = await trial({ cases: cases.slice(0, 3), variants: [winner] });
  await assert.rejects(promote(weak), /retained transition/);
  await assert.rejects(trial({ cases: cases.slice(0, 2).map(({ relatedAssertion, ...sample }) => sample),
    variants: [plain] }), /matching related assertion/);
  const bypass = await trial({ cases: cases.slice(0, 2), variants: [plain] });
  await assert.rejects(promote(bypass, { variant: plain.name }), /requires related graph evidence/);
  const receipt = await trial();
  process.env.FOUNDRY_WORKFLOW_RELATED_GUARDS = '';
  await assert.rejects(promote(receipt), /Unapproved/);
  enable();
  await graph.create(related('train'), { id: related('train').id, name: 'open' });
  await assert.rejects(promote(receipt), /input changed/);
  await db.query(`INSERT INTO ${db.schema}.object_policies(ontology,type,policy) VALUES ($1,$2,$3)`,
    [model.document.id, target, { properties: { name: { all: [{ op: 'equals', property: 'name', value: 'skip' }] } } }]);
  await assert.rejects(trial({ cases: cases.slice(0, 2) }), PermissionDenied);
});

test('an Ontology release change requires draining guarded runs and re-evaluating before admission', async t => {
  const { access, automation, model, id, trial, promote, metadata, runtime, publisher } = await setup(t);
  await promote(await trial());
  const submit = (release: typeof model, objectId: string) => automation.runPublishedWorkflow(access, release, {
    workflow: id, revision: 2, requestId: randomUUID(), object: { type: target, id: objectId },
  });
  await submit(model, 'train');
  const next = await metadata.prepare({ ...model.document, version: '3' }, runtime, publisher);
  const activate = () => metadata.activate(next.release, runtime, publisher, undefined, { online: true });
  await assert.rejects(activate(), /drain incompatible or started runs/);
  assert.equal((await metadata.active()).release, model.release);
  assert.equal(await automation.runOne(), true);
  await activate();
  const active = await metadata.active();
  assert.equal(active.release, next.release);
  await assert.rejects(submit(active, 'train'), /new trial/);
  await assert.rejects(submit(active, 'core'), /new trial/);
});
