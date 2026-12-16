import { installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import { digest } from '../packages/core/identity.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation } from '../packages/runtime/automation.js';
import { Objects } from '../packages/runtime/objects.js';
import { ontologyServices } from '../packages/runtime/services.js';
import { fixture, principal } from './platform-fixture.js';

const targetType = 'TestRecord';
const object = { type: targetType, id: 'original' };
const step = (name: string) => ({
  name, action: 'Rename', input: { object: { object: true }, revision: { property: '$revision' }, name: { literal: name } },
});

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
  const base = await automation.workflow(access, model, { name: 'TriageIntake', steps: [step('A'), step('B')] });
  const publication = { id: base.id, revision: base.revision, targetType };
  await automation.publishWorkflow(access, model, publication);
  const services = ontologyServices(f.db, f.metadata, { ...runtime, projectTaskResult: x => x }, runtime.functions,
    runtime.effects, runtime.actions, document.id);
  const holdout = { type: targetType, id: 'held' };
  await graph.create(holdout, { id: holdout.id, name: 'New' });
  const call = (name: string, input: unknown, actor = principal): Promise<any> => services.get(name)!.invoke(actor, input);
  const input = {
    workflowId: base.id, baseRevision: base.revision, expectedGeneration: '1',
    variants: [{ name: 'lean', steps: [step('B')] }, { name: 'regression', steps: [step('A')] }],
    cases: [object, holdout].map((object, i) => ({
      name: object.id, split: i ? 'holdout' : 'train', object, revision: 1,
      assertions: [{ property: 'name', equals: 'B' }],
    })),
  };
  return { ...f, model, graph, automation, access, input, publication, call,
    trial: (changes = {}) => call('trial_workflow_graph', { ...input, ...changes }) };
}

test('complete graph trials share pinned samples and keep only the verified receipt', async t => {
  const f = await setup(t);
  const receipt = await f.trial();
  const select = { receiptId: receipt.receiptId };
  assert.deepEqual(await f.call('get_workflow_graph_receipt', select), receipt);
  assert.equal(receipt.cells.length, 6);
  assert.deepEqual(receipt.cells.map((c: any) => [c.variant, c.actionCount, c.passed, c.failedAssertions]), [
    ['baseline', 2, true, []], ['lean', 1, true, []], ['regression', 1, false, [0]],
    ['baseline', 2, true, []], ['lean', 1, true, []], ['regression', 1, false, [0]],
  ]);
  for (const sample of f.input.cases) assert.equal((await f.graph.read(sample.object)).revision, 1);
  assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.scenarios`)).rowCount, 0);
  assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.workflow_runs`)).rowCount, 0);
  assert.equal(receipt.cells[0].resultDigest, receipt.cells[1].resultDigest);
  assert.notEqual(receipt.cells[0].resultDigest, receipt.cells[2].resultDigest);
  for (const op of ['UPDATE % SET receipt_digest=\'bogus\'', 'DELETE FROM %'])
    await assert.rejects(f.db.query(op.replace('%', f.db.schema + '.workflow_graph_receipts')), /immutable/);
  await assert.rejects(f.call('get_workflow_graph_receipt', select, { ...principal, owner: 'other' }));
  await setGrants(f.db, principal.owner, []);
  await assert.rejects(f.call('get_workflow_graph_receipt', select));
});

test('invalid cases, duplicate samples, stale generations and side effects do not create evidence', async t => {
  const f = await setup(t);
  const [a, b] = f.input.cases;
  for (const bad of [
    { cases: [a, { ...b, object: a!.object }] }, { cases: [a, { ...b, split: 'train' }] },
    { cases: [a, { ...b, revision: 9 }] }, { cases: [a, { ...b, assertions: [] }] },
    { expectedGeneration: undefined }, { expectedGeneration: '0' },
    { variants: [{ name: 'baseline', steps: [step('A')] }] },
    { variants: [{ name: 'merge', steps: [{ ...step('A'), action: 'Merge' }] }] },
    { variants: [{ name: 'bad', steps: [{ ...step('A'), input: {} }] }] },
    { variants: [{ name: 'loop', steps: [{ ...step('A'), input: { object: { step: 'A' } } }] }] },
  ]) await assert.rejects(f.trial(bad), JSON.stringify(bad));
  await f.automation.publishWorkflow(f.access, f.model, f.publication);
  await assert.rejects(f.trial(), /Stale/);
  assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.workflow_graph_receipts`)).rowCount, 0);
});

test('branch experiment compares the active baseline against the submitted candidate and never activates', async t => {
  const f = await setup(t);
  const receipt = await f.trial();
  const change = { kind: 'property', object_type: targetType, name: 'intentScore', rationale: 'Record intent', value_type: 'number' };
  const { impactDigest } = await f.call('analyze_change_impact', {
    ontologyRelease: f.model.release, changedProperties: [{ objectType: targetType, property: change.name }],
  });
  const request = {
    workflowId: f.input.workflowId, baseRevision: f.input.baseRevision, baseBodyDigest: receipt.baseBodyDigest,
    runId: randomUUID(), requestedBy: 'fleet-reviewer', ontologyRelease: f.model.release, change, impactDigest,
    trialKind: 'graph', trialReceiptId: receipt.receiptId, trialReceiptDigest: receipt.receiptDigest,
  };
  const { branchId, branchRevision, candidateDigest } = await f.call('prepare_evolve_ontology_branch', request);
  const branch = { branchId, branchRevision, candidateDigest };
  const trial = await f.trial({ branch });
  assert.deepEqual(trial.branch, branch);
  assert.equal(trial.cells[1].passed, true);
  assert.equal((await f.metadata.active()).release, f.model.release);
  assert.equal((await f.graph.read(object)).revision, 1);
  await assert.rejects(f.trial({ branch: { ...branch, branchRevision: branchRevision + 1 } }));
  await assert.rejects(f.call('prepare_evolve_ontology_branch', { ...request, runId: randomUUID(),
    trialReceiptId: trial.receiptId, trialReceiptDigest: trial.receiptDigest }));
});

test('online expansion preserves receipt owner isolation and append-only runtime grants', async t => {
  const f = await fixture();
  const { db } = f, s = db.schema, role = 'trial_' + randomUUID().replaceAll('-', '');
  await db.query(`CREATE ROLE ${role} NOLOGIN NOSUPERUSER NOBYPASSRLS`);
  t.after(async () => {
    try { await db.query(`DROP OWNED BY ${role}; DROP ROLE ${role}`); }
    finally { await f.close(); }
  });
  await installOwnerIsolation(db);
  const upgrade = () => upgradePublicationStorage(db, { mode: 'online' });
  await upgrade();
  await db.query(`DROP TABLE ${s}.workflow_graph_receipts;
    DELETE FROM ${s}.schema_migrations WHERE id='workflow-graph-trials-v1';
    ALTER TABLE ${s}.workflow_trial_receipts FORCE ROW LEVEL SECURITY;
    GRANT USAGE ON SCHEMA ${s} TO ${role};
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE ${s}.workflow_trial_receipts TO ${role}`);
  assert.deepEqual((await upgrade()).applied, ['workflow-graph-trials-v1']);
  assert.deepEqual((await upgrade()).applied, []);
  await db.transaction(async client => {
    await db.query(`SET LOCAL ROLE ${role}`, [], client);
    for (const owner of ['one', 'two']) {
      await client.query("SELECT set_config('eigos.owner',$1,true)", [owner]);
      await db.query(`INSERT INTO ${s}.workflow_graph_receipts(id,owner,ontology,receipt_digest,receipt)
        VALUES ($1,$2,'PlatformFixture','sample','{}')`, [randomUUID(), owner], client);
      assert.deepEqual((await db.query(`SELECT owner FROM ${s}.workflow_graph_receipts`, [], client)).rows, [{ owner }]);
    }
    assert.deepEqual((await db.query(`SELECT has_table_privilege('${s}.workflow_graph_receipts','UPDATE,DELETE') AS can_modify`,
      [], client)).rows, [{ can_modify: false }]);
  });
});
