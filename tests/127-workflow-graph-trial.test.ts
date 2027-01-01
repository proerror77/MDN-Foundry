import { withScenarioEvaluation, type FunctionHandler } from '../packages/runtime/functions.js';
import { ComponentModels } from '../packages/runtime/component-models.js';
import type { Classification } from '../packages/ontology/classification.js';
import { setModelClearance } from '../packages/runtime/model-egress.js';
import type { WorkflowLlmDriver } from '../packages/runtime/workflow-llm.js';
import { jcsDigest } from '../packages/core/canonical-json.js';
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

async function setup(t: TestContext, mixed = false, inspect: FunctionHandler = async () => true) {
  if (mixed) {
    const prev = process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION;
    process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION = 'published-v1';
    t.after(() => {
      if (prev === undefined) delete process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION;
      else process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION = prev;
    });
  }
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
    ['Validate', withScenarioEvaluation(async () => true)], ['Inspect', withScenarioEvaluation(inspect)],
  ]));
  const model = await f.metadata.publish(document, runtime, f.publisher);
  await setGrants(f.db, principal.owner, [...businessGrants(model), { permission: 'manage_definition', resource: document.id }]);
  const access = await Access.load(f.db, principal);
  const llm = { provider: 'synthetic', name: 'fixture' };
  const seen: { id: string; revision: number }[] = [];
  const driver: WorkflowLlmDriver = {
    provider: llm.provider, model: llm.name, supportedModels: [llm],
    async run() { throw new Error('Unexpected legacy driver'); },
    async runConfigured(prompt, tools, _signal, _config, authorize) {
      const { scenarioId, revision, object, ontology } = JSON.parse(prompt.split('\n').at(-1)!);
      seen.push({ id: object.id, revision });
      await authorize();
      assert.equal(ontology.objects[0].apiName, object.type);
      assert.deepEqual(ontology.actions.map((action: { apiName: string }) => action.apiName), ['Rename']);
      await tools.get('apply_action')!.invoke({ action: 'Rename', scenarioId, input: { object, revision, name: 'done' } });
      await tools.get('submit_workflow_proposal')!.invoke({});
      return { usage: { inputTokens: 10, outputTokens: 10, totalTokens: 20, turns: 1, costUsd: 0.001 } };
    },
  };
  if (mixed) await setModelClearance(f.db, { owner: principal.owner, provider: llm.provider, model: llm.name, active: true,
    clearance: { sensitivity: 'CONFIDENTIAL', compartments: [] } });
  const automation = new Automation(f.db, f.metadata, runtime.actions, mixed ? driver : undefined);
  const graph = new Objects(f.db, model, access);
  await graph.create(object, { id: object.id, name: 'Original' });
  const base = await automation.workflow(access, model, { name: 'TriageIntake', steps: [step('A'), step('B')],
    ...(mixed ? { proposal: {
      name: 'Classify', goal: 'Review record', actions: ['Rename'], functions: ['Validate'],
      validation: { function: 'Validate', objectParameter: 'object' }, reviewers: ['reviewer'],
      mergeAction: 'Merge', mergeObjectParameter: 'object', llm: { model: llm, systemPrompt: 'Classify' },
    } } : {}) });
  const publication = { id: base.id, revision: base.revision, targetType };
  await automation.publishWorkflow(access, model, publication);
  const services = ontologyServices(f.db, f.metadata, { ...runtime, projectTaskResult: x => x }, runtime.functions,
    runtime.effects, runtime.actions, document.id, mixed ? { workflowLlmDriver: driver } : {});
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
  return { ...f, model, graph, automation, access, input, publication, call, seen,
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

function fullWorkflowRequest(f: Awaited<ReturnType<typeof setup>>) {
  const { workflowId, baseRevision, expectedGeneration } = f.input;
  const execution = { mode: 'full_workflow', expectedGeneration };
  const cases = f.input.cases.map(({ name, object, revision, split }) => ({
    name, object, split, evidence: [{ object, revision }],
    assertions: [{ kind: 'object_property', property: 'name', equals: 'done' }],
  }));
  return { workflowId, baseRevision, execution, cases, variants: [f.input.variants[0]],
    budget: { maxCalls: 4, maxCostUsd: 0.1, maxConcurrency: 1 } };
}

const confidential: Classification = { sensitivity: 'CONFIDENTIAL', compartments: [] };
const internal: Classification = { sensitivity: 'INTERNAL', compartments: [] };

for (const shape of ['cases', 'one step', 'full_workflow']) {
  test(`trial input classification for ${shape}`, async t => {
    const f = await setup(t, true);
    const { workflowId, baseRevision } = f.input;
    const request = shape === 'full_workflow' ? fullWorkflowRequest(f)
      : shape === 'one step' ? { workflowId, revision: baseRevision, object }
      : { workflowId, baseRevision, cases: [{ name: 'sample', inputs: { object, text: 'trial note' } }] };
    const run = (changes = {}, actor = principal) => f.call('trial_workflow_step', { ...request, ...changes }, actor);
    const client = { ...principal, clientId: 'internal-only' };
    await f.db.query(`INSERT INTO ${f.db.schema}.client_clearances VALUES ($1,$2)`, [client.clientId, internal]);
    const marked = { ...confidential, compartments: ['finance'] };
    await t.test('enforces the client cap', () => assert.rejects(run({ classification: confidential }, client), /Client clearance/));
    await t.test('checks caller markings', () => assert.rejects(run({ classification: marked }), /classification markings/));
    await f.db.query(`INSERT INTO ${f.db.schema}.security_memberships VALUES ($1,'marking','finance')`, [principal.owner]);

    const grant = (clearance: Classification) => setModelClearance(f.db, {
      owner: principal.owner, provider: 'synthetic', model: 'fixture', clearance,
    });
    const checkBlocked = async (classification: Classification) => {
      if (shape === 'one step') {
        await assert.rejects(run({ classification }), /clearance does not cover/i);
      } else {
        const blocked = await run({ classification });
        assert.equal(blocked.status, 'blocked');
        assert.equal(blocked.budget.callsUsed, 0);
        assert.deepEqual(blocked.classification, classification);
        assert.equal(blocked.blockedCounts.clearance, shape === 'full_workflow' ? 4 : 1);
        for (const cell of blocked.results) {
          assert.equal(cell.blockedReason, 'model_clearance_denied');
          assert.equal(cell.trialScenarioId, null);
        }
      }
    };
    await grant(internal);
    await t.test('rejects insufficient sensitivity', () => checkBlocked(confidential));
    await grant(confidential);
    await t.test('rejects a missing compartment', () => checkBlocked(marked));
    assert.equal(f.seen.length, 0);
    assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.scenarios`)).rowCount, 0);

    await grant(internal);
    const legacy = await run();
    assert.equal(legacy.status, 'completed');
    assert.equal(Object.hasOwn(legacy, 'classification'), false);
    assert.equal(f.seen.length, shape === 'full_workflow' ? 4 : 1);
    await grant(marked);
    const receipt = await run({ classification: marked });
    assert.equal(receipt.status, 'completed');
    assert.deepEqual(receipt.classification, marked);
    assert.equal(f.seen.length, shape === 'full_workflow' ? 8 : 2);
    const read = (actor = principal) => shape === 'one step'
      ? f.call('get_workflow_step_trial_receipt', { trialId: receipt.trialId }, actor)
      : f.call('get_trial_workflow_receipt', { receiptId: receipt.receiptId }, actor);
    assert.deepEqual(await read(), receipt);
    await assert.rejects(read(client), /Client clearance/);
    if (shape !== 'one step') {
      assert.notEqual(receipt.inputDigest, legacy.inputDigest);
      const { rows: [stored] } = await f.db.query(
        `SELECT classification, access_context FROM ${f.db.schema}.workflow_trial_receipts WHERE id=$1`, [receipt.receiptId]);
      assert.ok(stored);
      assert.deepEqual(stored.classification, marked);
      assert.deepEqual(stored.access_context.classification, marked);
      const list = await f.call('list_trial_workflow_receipts', { workflowId }, client);
      assert.deepEqual(list.items.map((item: { receiptId: string }) => item.receiptId), [legacy.receiptId]);
    }
    await f.db.query(`DELETE FROM ${f.db.schema}.security_memberships WHERE subject=$1 AND name='finance'`, [principal.owner]);
    await assert.rejects(read(), /classification markings/);
  });
}

test('a client cap lowered during the last evaluation prevents returning or storing a cases receipt', async t => {
  const client = { ...principal, clientId: 'trial-client' };
  const f = await setup(t, true, async () => {
    await f.db.query(`UPDATE ${f.db.schema}.client_clearances SET clearance=$2 WHERE client_id=$1`, [client.clientId, internal]);
    return true;
  });
  await f.db.query(`INSERT INTO ${f.db.schema}.client_clearances VALUES ($1,$2)`, [client.clientId, confidential]);
  const { workflowId, baseRevision } = f.input;
  await assert.rejects(f.call('trial_workflow_step', {
    workflowId, baseRevision, classification: confidential,
    cases: [{ name: 'sample', object, evalFunctions: [{ functionName: 'Inspect' }] }],
  }, client), { code: 'FORBIDDEN', message: /Client clearance/ });
  assert.equal(f.seen.length, 1);
  assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.workflow_trial_receipts`)).rowCount, 0);
});

test('a client cap lowered after the last Scenario inspection prevents returning or storing a one-step receipt', async t => {
  const f = await setup(t, true);
  const client = { ...principal, clientId: 'trial-client' };
  await f.db.query(`INSERT INTO ${f.db.schema}.client_clearances VALUES ($1,$2)`, [client.clientId, confidential]);
  // The completion trace is written after the last Scenario read and before the receipt.
  await f.db.query(`
    CREATE FUNCTION ${f.db.schema}.lower_cap() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      UPDATE ${f.db.schema}.client_clearances SET clearance='{"sensitivity":"INTERNAL"}' WHERE client_id='trial-client';
      RETURN NEW;
    END; $$;
    CREATE TRIGGER lower_cap AFTER INSERT ON ${f.db.schema}.execution_trace
      FOR EACH ROW WHEN (NEW.event->>'kind'='model' AND NEW.event->>'state'='completed')
      EXECUTE FUNCTION ${f.db.schema}.lower_cap()`);
  await assert.rejects(f.call('trial_workflow_step', {
    workflowId: f.input.workflowId, revision: f.input.baseRevision, object, classification: confidential,
  }, client), { code: 'FORBIDDEN', message: /Client clearance/ });
  assert.equal(f.seen.length, 1);
  assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.scenario_evaluation_runs`)).rowCount, 0);
});

test('trial input classification follows the cell into a model-backed evaluation Function', async t => {
  let calls = 0;
  const f = await setup(t, true, async (_input, context) => {
    const messages = [{ role: 'user', content: 'Evaluate the edit' }];
    for await (const _chunk of models.generate('Judge', messages, context, context.signal)) { /* consume stream */ }
    return true;
  });
  const models = new ComponentModels(f.db, {
    Judge: { provider: 'synthetic', model: 'judge', endpoint: 'https://example.invalid/model', secret: 'test', maxTokens: 8 },
  }, { get: async () => 'synthetic' }, async () => {
    calls++;
    return new Response('data: [DONE]\n\n', { headers: { 'content-type': 'text/event-stream' } });
  });
  const { workflowId, baseRevision } = f.input;
  const run = () => f.call('trial_workflow_step', {
    workflowId, baseRevision, classification: confidential,
    cases: [{ name: 'sample', object, evalFunctions: [{ functionName: 'Inspect' }] }],
  });
  const judge = { owner: principal.owner, provider: 'synthetic', model: 'judge' };
  await setModelClearance(f.db, { ...judge, clearance: internal });
  const denied = await run();
  assert.equal(denied.results[0].validation.passed, true);
  assert.match(denied.results[0].evalFunctions[0].error, /model egress is not authorized/i);
  assert.equal(calls, 0);
  await setModelClearance(f.db, { ...judge, clearance: confidential });
  const allowed = await run();
  assert.equal(allowed.results[0].evalFunctions[0].passed, true);
  assert.equal(calls, 1);
});

test('mixed workflow executes each Action prefix in the proposal Scenario under model and budget gates', async t => {
  const f = await setup(t, true);
  const request = fullWorkflowRequest(f);
  const { execution, cases } = request;
  const run = (changes = {}) => f.call('trial_workflow_step', { ...request, ...changes });
  await assert.rejects(f.trial(), /cognitive proposal/);
  await assert.rejects(run({ execution: undefined }), /full_workflow/);
  await assert.rejects(run({ execution: { ...execution, expectedGeneration: '0' } }), /publication/);
  await assert.rejects(run({ cases: [cases[0]] }), /holdout/);
  await assert.rejects(run({ budget: undefined }), /limits/);
  await assert.rejects(run({ cases: cases.map(c => ({ ...c, evidence: [{ object: c.object, revision: 99 }] })) }), /target changed/);
  assert.equal(f.seen.length, 0);
  const receipt = await run();
  assert.equal(receipt.status, 'completed', JSON.stringify(receipt.results));
  assert.equal(receipt.inputDigest, jcsDigest({ ...request, execution: receipt.execution, ontology: f.model.document.id,
    release: f.model.release }));
  assert.equal(receipt.budget.callsUsed, 4);
  assert.equal(receipt.budget.costUsd, 0.004);
  assert.deepEqual(receipt.execution.cases.map((c: any) => c.split), ['train', 'holdout']);
  assert.deepEqual(receipt.execution.variants.map((v: any) => v.stepsDigest),
    [jcsDigest([step('A'), step('B')]), jcsDigest([step('B')])]);
  assert.deepEqual(f.seen.map(c => c.revision).sort(), [2, 2, 3, 3]);
  for (const result of receipt.results) {
    assert.equal(result.prefix.actionCount, result.isBaseline ? 2 : 1);
    assert.equal(result.validation.passed, true);
    assert.equal(result.assertions[0].passed, true);
  }
  assert.deepEqual(await f.call('get_trial_workflow_receipt', { receiptId: receipt.receiptId }), receipt);
  assert.equal((await f.graph.read(object)).revision, 1);
  const limited = await run({ budget: { ...request.budget, maxCalls: 1 } });
  assert.equal(limited.budget.callsUsed, 1);
  assert.equal(limited.blockedCounts.budget, 3);
  assert.equal(limited.status, 'partial_blocked');
  assert.equal(f.seen.length, 5);
  await f.db.query(`UPDATE ${f.db.schema}.workflow_trial_receipts
    SET receipt=jsonb_set(receipt,'{results,0,prefix,actionCount}','999'::jsonb) WHERE id=$1`, [receipt.receiptId]);
  await assert.rejects(f.call('get_trial_workflow_receipt', { receiptId: receipt.receiptId }), /integrity/);
});
