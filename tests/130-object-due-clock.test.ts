import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { digest } from '../packages/core/identity.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { dueObservation } from '../packages/runtime/due-clock.js';
import { isObservingExternalOperations } from '../packages/runtime/external-operations.js';
import { withScenarioEvaluation } from '../packages/runtime/functions.js';
import { Automation, saveRuleSchema } from '../packages/runtime/automation.js';
import { Objects } from '../packages/runtime/objects.js';
import { workflowEvidence } from '../packages/runtime/workflow-evidence.js';
import { fixture, principal } from './platform-fixture.js';

const type = 'TestRecord';
const past = '2021-01-01T12:30:00+08:00';
const future = '2100-01-01T00:00:00-07:00';
async function setup(t: TestContext, mode: 'edit' | 'noop' | 'function' = 'edit') {
  const { db, metadata, capabilities, publisher, model: original, close } = await fixture();
  t.after(close);
  const document = structuredClone(original.document);
  document.version = '2';
  document.dataSources = [];
  document.structTypes = [{ apiName: 'Window', description: 'Event interval',
    fields: { endAt: { type: 'string', format: 'date-time' } }, required: ['endAt'] }];
  document.objectTypes[0]!.properties.window = { description: 'Interval', schema: {}, required: false, struct: { type: 'Window' } };
  const ref = { type: 'object', properties: { type: { const: type }, id: { type: 'string' } }, required: ['type', 'id'] };
  document.actionTypes.push({
    apiName: 'Close', description: 'Close event', objectParameters: { object: type }, submissionCriteria: [],
    result: { type, id: { parameter: 'object', path: ['id'] } },
    parameters: { type: 'object', properties: { object: ref, revision: { type: 'integer' } },
      required: ['object', 'revision'], additionalProperties: false },
    rules: [{ op: 'editObject', object: { parameter: 'object' }, expectedRevision: { parameter: 'revision' },
      properties: { name: { literal: mode === 'noop' ? 'confirmed' : 'completed' } } }],
  });
  let beforeCommit: (() => Promise<void>) | undefined;
  let runtime = capabilities;
  if (mode === 'function') {
    const action = document.actionTypes[0]!;
    delete action.rules;
    delete action.result;
    action.function = 'CloseImpl';
    document.functionTypes = [{ apiName: 'CloseImpl', description: 'Close in a local Function',
      edits: true, parameters: action.parameters, returns: ref }];
    runtime = assembleRuntime(db, document.functionTypes, new Map([['CloseImpl', withScenarioEvaluation(async (input, context) => {
      assert.equal(isObservingExternalOperations(), true);
      await beforeCommit?.();
      const obj = input.object as { type: string; id: string };
      return context.edit!(obj, async graph => graph.edit(obj, Number(input.revision), { name: 'completed' }));
    })]]));
  }
  const model = await metadata.publish(document, runtime, publisher);
  const grants = [...businessGrants(model), { resource: document.id, permission: 'manage_definition' as const }];
  await setGrants(db, principal.owner, grants);
  const access = await Access.load(db, principal);
  const graph = new Objects(db, model, access);
  const automation = new Automation(db, metadata, runtime.actions);
  const step = { name: 'Complete', action: 'Close', input: { object: { object: true }, revision: { property: '$revision' } } };
  const { id } = await automation.workflow(access, model, { name: 'Close after grace', steps: [step] });
  const publish = () => automation.publishWorkflow(access, model, { id, revision: 1, targetType: type });
  const input = { name: 'Complete after end', workflow: id, query: { type, where: { name: 'confirmed' } },
    enabled: true, dueAt: { property: 'window.endAt', graceSeconds: 1 } };
  const create = async (endAt?: string, name = 'confirmed') => {
    const ref = { type, id: randomUUID() };
    await graph.create(ref, { id: ref.id, name, ...(endAt && { window: { endAt } }) });
    return ref;
  };
  const runs = async () => (await db.query(`SELECT state,error,workflow_revision,publication_generation FROM ${db.schema}.workflow_runs ORDER BY created_at`)).rows;
  const states = async () => (await runs()).map(row => row.state);
  const restart = () => new Automation(db, metadata, runtime.actions);
  const interleave = (callback: () => Promise<void>) => { beforeCommit = callback; };
  return { db, graph, model, access, automation, input, publish, create, runs, states, grants, step, restart, interleave, metadata, runtime, publisher };
}

test('elapsed wall time alone triggers a published Action once, including after worker restart', async t => {
  const { db, graph, model, access, automation, input, publish, create, runs, states, restart } = await setup(t, 'function');
  await publish();
  await automation.rule(access, model, input);
  await create(future);
  await create();
  await create(past, 'cancelled');
  const due = await create(new Date().toISOString());
  await automation.scanObjectRules();
  assert.deepEqual(await states(), []);
  await delay(1100);
  // Simulate the next periodic wake without a journal change or a forced reconciliation.
  await db.query(`UPDATE ${db.schema}.object_rules SET last_scan = now() - interval '31 seconds'`);
  await automation.scanObjectRules();
  assert.deepEqual(await states(), ['pending']);
  assert.equal((await runs())[0]!.workflow_revision, 1);
  assert.equal((await runs())[0]!.publication_generation, '1');
  await restart().scanObjectRules(true);
  assert.equal(await automation.runOne(), true);
  assert.deepEqual(await states(), ['completed']);
  assert.equal((await graph.read(due)).properties.name, 'completed');
  await automation.scanObjectRules(true);
  assert.equal(await automation.runOne(), false);
  const evidence = await db.transaction(client => workflowEvidence(db, client, access, model, automation, { workflowId: input.workflow }));
  assert.ok('workflows' in evidence);
  assert.equal(evidence.workflows[0]?.runs[0]?.executionEvidence?.effect, 'verified');
});

test('overdue catch-up rechecks cancellation, rescheduling, revision and enabled rule at execution', async t => {
  const { graph, model, access, automation, input, publish, create, states } = await setup(t);
  await publish();
  const saved = await automation.rule(access, model, input);
  const shifted = await create(past), cancelled = await create(past), updated = await create(past);
  const item = await graph.read(shifted);
  const instant = Date.parse('2021-01-01T04:30:01Z');
  assert.equal(await dueObservation(graph, item, input.dueAt, instant - 1), null);
  assert.ok(await dueObservation(graph, item, input.dueAt, instant));
  await automation.scanObjectRules();
  assert.deepEqual(await states(), ['pending', 'pending', 'pending']);
  await graph.edit(shifted, 1, { window: { endAt: future } });
  await graph.edit(cancelled, 1, { name: 'cancelled' });
  await graph.edit(updated, 1, { window: { endAt: '2020-01-01T00:00:00Z' } });
  for (let i = 0; i < 3; i++) await automation.runOne();
  assert.deepEqual(await states(), ['canceled', 'canceled', 'canceled']);
  await automation.scanObjectRules(true);
  assert.equal(await automation.runOne(), true);
  assert.equal((await graph.read(updated)).properties.name, 'completed');
  assert.equal((await graph.read(shifted)).properties.name, 'confirmed');
  assert.equal((await graph.read(cancelled)).properties.name, 'cancelled');
  await graph.edit(shifted, 2, { window: { endAt: past } });
  await automation.scanObjectRules(true);
  await automation.rule(access, model, { ...saved, enabled: false });
  await automation.runOne();
  assert.equal((await states()).at(-1), 'canceled');
  assert.equal((await graph.read(shifted)).properties.name, 'confirmed');
});

test('clock rejects drafts, non-time fields, mixed conditions and revoked Action grants', async t => {
  const { db, graph, model, access, automation, input, publish, create, states, grants, step } = await setup(t);
  assert.equal(saveRuleSchema.safeParse(input).success, true);
  assert.equal(saveRuleSchema.safeParse({ ...input, onRemoved: true }).success, false);
  await assert.rejects(automation.rule(access, model, input), /published revision/);
  await publish();
  await assert.rejects(automation.rule(access, model, { ...input, dueAt: { property: 'name' } }), /stored date-time/);
  const writeOnly = await Access.load(db, { ...principal, scopes: ['ontology:write'] });
  await assert.rejects(automation.rule(writeOnly, model, input), /scope|permission/i);
  const unsafe = await automation.workflow(access, model, { name: 'Repeated', steps: [{ ...step, repeat: 2 }] });
  await automation.publishWorkflow(access, model, { id: unsafe.id, revision: 1, targetType: type });
  await assert.rejects(automation.rule(access, model, { ...input, workflow: unsafe.id }), /unconditional local/);
  await automation.rule(access, model, input);
  const obj = await create(past);
  await automation.scanObjectRules();
  await setGrants(db, principal.owner, grants.filter(g => g.permission !== 'apply_action'));
  await automation.runOne();
  assert.deepEqual(await states(), ['failed']);
  assert.equal((await graph.read(obj)).properties.name, 'confirmed');
});

test('the 101st candidate rejects the whole scan before time filtering or cursor movement', async t => {
  const { db, graph, model, access, automation, input, publish, create, states } = await setup(t);
  await publish();
  await automation.rule(access, model, input);
  await create(past);
  await graph.createBatch(Array.from({ length: 100 }, () => {
    const ref = { type, id: randomUUID() };
    return { ref, properties: { id: ref.id, name: 'confirmed', window: { endAt: future } } };
  }));
  await automation.scanObjectRules();
  assert.deepEqual(await states(), []);
  const { rows: [rule] } = await db.query(`SELECT error,match_commit,consecutive_failures FROM ${db.schema}.object_rules`);
  assert.equal(rule!.consecutive_failures, 1);
  assert.equal(rule!.match_commit, null);
  assert.equal((await db.query(`SELECT * FROM ${db.schema}.rule_matches`)).rowCount, 0);
});

test('a completed no-op remains explicitly unverified and is not dispatched again', async t => {
  const { db, model, access, automation, input, publish, create, states } = await setup(t, 'noop');
  await publish();
  await automation.rule(access, model, input);
  await create(past);
  await automation.scanObjectRules();
  await automation.runOne();
  await automation.scanObjectRules(true);
  assert.deepEqual(await states(), ['completed']);
  const evidence = await db.transaction(client => workflowEvidence(db, client, access, model, automation, { workflowId: input.workflow }));
  assert.ok('workflows' in evidence);
  assert.equal(evidence.workflows[0]?.runs[0]?.executionEvidence?.effect, 'no_op');
});

test('the commit guard catches rescheduling after function inputs were frozen', async t => {
  const { db, graph, model, access, automation, input, publish, create, states, interleave } = await setup(t, 'function');
  await publish();
  await automation.rule(access, model, input);
  const obj = await create(past);
  await automation.scanObjectRules();
  interleave(() => graph.edit(obj, 1, { window: { endAt: future } }));
  await automation.runOne();
  assert.deepEqual(await states(), ['canceled']);
  assert.equal((await db.query(`SELECT * FROM ${db.schema}.workflow_steps`)).rowCount, 1);
  assert.equal((await db.query(`SELECT * FROM ${db.schema}.actions`)).rowCount, 0);
  assert.equal((await graph.read(obj)).properties.name, 'confirmed');
});

test('queued work cannot inherit a newer workflow publication', async t => {
  const { graph, model, access, automation, input, publish, create, states, step } = await setup(t);
  await publish();
  await automation.rule(access, model, input);
  const obj = await create(past);
  await automation.scanObjectRules();
  await automation.workflow(access, model, { id: input.workflow, revision: 1, name: 'New version', steps: [step] });
  await automation.publishWorkflow(access, model, { id: input.workflow, revision: 2, targetType: type });
  await automation.runOne();
  assert.deepEqual(await states(), ['canceled']);
  assert.equal((await graph.read(obj)).properties.name, 'confirmed');
});

test('online upgrade and rollback cannot strand admitted clock work or change its fingerprint', async t => {
  const { db, model, access, automation, input, publish, metadata, runtime, publisher } = await setup(t);
  await publish();
  await automation.rule(access, model, input);
  let current = model;
  let generation = '1';
  for (const nextRuntime of [digest('due-clock successor'), model.runtimeId]) {
    const graph = new Objects(db, current, access);
    const ref = { type, id: randomUUID() };
    await graph.create(ref, { id: ref.id, name: 'confirmed', window: { endAt: past } });
    await automation.scanObjectRules(true);
    const queued = async () => (await db.query(
      `SELECT id, release, request_id, digest, attempts, state FROM ${db.schema}.workflow_runs WHERE state='pending'`)).rows;
    const original = await queued();
    assert.equal(original.length, 1);
    assert.equal(original[0]!.release, current.release);
    db.setOntologyRuntimeId(model.document.id, nextRuntime);
    const candidate = nextRuntime === model.runtimeId
      ? await metadata.prepareRollback(model.release, runtime, publisher, undefined, undefined, { online: true })
      : await metadata.prepare(model.document, runtime, publisher);
    await assert.rejects(metadata.activate(candidate.release, runtime, publisher, undefined, { online: true }),
      /drain due-time workflows on the current release/);
    db.setOntologyRuntimeId(model.document.id, current.runtimeId);
    assert.equal((await metadata.active()).release, current.release);
    assert.deepEqual(await queued(), original);
    // Leave the existing rule enabled and drain on the original runtime.
    assert.equal(await automation.runOne(), true);
    assert.equal((await graph.read(ref)).properties.name, 'completed');
    assert.deepEqual(await queued(), []);
    db.setOntologyRuntimeId(model.document.id, nextRuntime);
    current = await db.transaction(async tx => {
      const next = await metadata.activate(candidate.release, runtime, publisher, tx, { online: true });
      const rebound = await automation.rebindPublishedWorkflow(access, next, {
        id: input.workflow, revision: 1, targetType: type, expectedGeneration: generation, expectedRelease: current.release,
      }, tx);
      generation = rebound.generation;
      return next;
    });
    assert.equal(current.runtimeId, nextRuntime);
    await automation.scanObjectRules(true);
    assert.deepEqual(await queued(), []);
  }
});

test('Scenario preview catches existing deadlines and waits for new future objects through the grace period', async t => {
  const { db, model, graph, access, automation, input, publish, create, states } = await setup(t);
  await publish();
  const rule = await automation.rule(access, model, { ...input, dueAt: { ...input.dueAt, graceSeconds: 3600 } });
  const overdue = await create(past);
  const scenarios = new Scenarios(db);
  const draft = await scenarios.create(access, model, { requestId: randomUUID(), name: 'Clock preview' });
  const view = await scenarios.view(access, model, draft.id);
  const branch = new Objects(db, view, access);
  const added = { type, id: randomUUID() };
  await branch.create(added, { id: added.id, name: 'confirmed', window: { endAt: new Date(Date.now() + 3600_000).toISOString() } });
  const diff = await scenarios.inspect(access, model, draft.id);
  const preview = async (elapsedSeconds: number) => (await automation.preview(access, model, {
    rule: rule.id, revision: rule.revision, scenarios: [{ id: draft.id, revision: diff.revision }], elapsedSeconds,
  })).scenarios[0]!;
  for (const seconds of [0, 5400]) {
    const before = await preview(seconds);
    assert.deepEqual(before.waiting, [added]);
    assert.deepEqual(before.results.map(item => [item.object, item.status]), [[overdue, 'completed']]);
  }
  const after = await preview(8000);
  assert.deepEqual(after.waiting, []);
  assert.deepEqual(after.results.map(item => item.object.id).sort(), [overdue.id, added.id].sort());
  assert.ok(after.results.every(item => item.status === 'completed'));
  assert.deepEqual(await states(), []);
  assert.equal((await db.query(`SELECT * FROM ${db.schema}.rule_matches`)).rowCount, 0);
  assert.equal((await graph.read(overdue)).properties.name, 'confirmed');
  assert.equal((await branch.read(added)).properties.name, 'confirmed');
  await automation.scanObjectRules(true);
  assert.deepEqual(await states(), ['pending']);
  assert.deepEqual((await preview(0)).results, []);
  await db.query(`UPDATE ${db.schema}.object_rules SET actor_owner='other-actor' WHERE id=$1`, [rule.id]);
  await assert.rejects(preview(0), /original actor/);
});
