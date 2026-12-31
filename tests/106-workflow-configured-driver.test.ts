import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test, type TestContext } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { createWorker } from '../apps/worker/start.js';
import { readConfig } from '../packages/core/config.js';
import { Ontology } from '../packages/ontology/model.js';
import { ontologySchema } from '../packages/ontology/schema.js';
import { canonical, digest } from '../packages/core/identity.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { OntologyAgent } from '../packages/runtime/agent.js';
import { describeAgentResources } from '../packages/runtime/agent-catalogue.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { Automation } from '../packages/runtime/automation.js';
import { pinWorkflowLlm } from '../packages/runtime/configured-workflow.js';
import { ModelEgress, setModelClearance } from '../packages/runtime/model-egress.js';
import { Objects } from '../packages/runtime/objects.js';
import { ProviderBudgetExceeded } from '../packages/runtime/provider-budgets.js';
import type { WorkflowLlm, WorkflowLlmDriver, WorkflowLlmDriverConfiguration } from '../packages/runtime/workflow-llm.js';
import { fixture, principal } from './platform-fixture.js';

const mode = 'FOUNDRY_RULE_WORKFLOW_RESOLUTION';
const token = 'synthetic-configured-workflow-token'.repeat(2);
const targetType = 'TestRecord';
const ref = (id: string) => ({ type: targetType, id });
const objectParameter = {
  type: 'object', properties: { type: { const: targetType }, id: { type: 'string' } },
  required: ['type', 'id'], additionalProperties: false,
} as const;
const destination = { provider: 'synthetic-provider', name: 'fixture-configured-model' };
const legacyModel = { provider: 'synthetic-legacy-provider', name: 'fixture-default-model' };
const legacyEquivalent: WorkflowLlm = { model: legacyModel, systemPrompt: '  Synthetic legacy defaults.\n' };
const baselineReminder = ' \tSynthetic baseline reminder 🚦 e\u0301\r\n ';
const revisedReminder = '\r\nSynthetic revised reminder 🧭 é\t ';
const baseline: WorkflowLlm = {
  model: destination, systemPrompt: '  Isolated baseline système.\n', noToolReminder: baselineReminder,
};
const revised: WorkflowLlm = {
  model: { ...destination, name: 'fixture-revised-model' }, systemPrompt: 'Isolated revised system.\n\n',
  noToolReminder: revisedReminder,
};
const reminderEdit: WorkflowLlm = { ...baseline, noToolReminder: revisedReminder };
const goal = 'Propose one Scenario-only edit.';
const ownerClassification = { sensitivity: 'CONFIDENTIAL', compartments: ['fixture-workflow'] } as const;
const body = (llm?: WorkflowLlm) => ({
  name: 'Isolated configured workflow',
  steps: [],
  proposal: {
    name: 'Propose record edit', goal, actions: ['StageEdit'], functions: ['ValidateEdit'],
    mergeAction: 'MergeEdit', mergeObjectParameter: 'object',
    validation: { function: 'ValidateEdit', objectParameter: 'object' }, reviewers: ['independent-fixture-reviewer'],
    ...(llm ? { llm } : {}),
  },
});

function assertReminderRedacted(value: unknown) {
  const serialized = JSON.stringify(value);
  for (const reminder of [baselineReminder, revisedReminder])
    assert.equal(serialized.includes(reminder.trim()), false);
}

type Send = { configuration?: WorkflowLlmDriverConfiguration; effective: WorkflowLlm;
  context: { goal: string; scenarioId: string; object: { id: string; type: string }; revision: number }; prompt: string };
async function modelFixture(t: TestContext) {
  const sends: Send[] = [];
  let configuredInvocations = 0;
  let beforeSend: (() => Promise<void>) | undefined;
  let deferNext = false;
  let beforeRetry: (() => Promise<void>) | undefined;
  let afterSend: (() => Promise<void>) | undefined;
  const server = createServer(async (request, response) => {
    try {
      assert.equal(request.url, '/model');
      assert.equal(request.method, 'POST');
      const chunks: Buffer[] = [];
      for await (const chunk of request) chunks.push(chunk);
      const { prompt, configuration, effective } = JSON.parse(Buffer.concat(chunks).toString('utf8'));
      const context = JSON.parse(prompt.split('\n').at(-1)!);
      assert.equal(context.goal, goal);
      const { objects, interfaces, links, actions, functions } = context.ontology;
      assert.equal(objects[0].apiName, targetType);
      assert.deepEqual(objects[0].properties.sort(), ['id', 'name']);
      assert.deepEqual(objects[0].interfaces.NamedRecord.properties, { label: 'name' });
      assert.deepEqual(interfaces[0].properties, ['label']);
      assert.equal(links[0].from.name, 'parent');
      assert.equal(links[0].to.name, 'children');
      assert.deepEqual(actions.map((a: { apiName: string }) => a.apiName), ['StageEdit']);
      assert.deepEqual(functions.map((fn: { apiName: string }) => fn.apiName), ['ValidateEdit']);
      assert.doesNotMatch(prompt, /secretField|MergeEdit/);
      sends.push({ prompt, configuration, effective, context });
      const { object, scenarioId, revision } = context;
      response.setHeader('content-type', 'application/json');
      response.end(JSON.stringify([
        { tool: 'apply_action', input: { action: 'StageEdit', scenarioId, input: { object, revision } } },
        { tool: 'evaluate_function', input: { function: 'ValidateEdit', scenarioId, input: { object } } },
        { tool: 'submit_workflow_proposal', input: {} },
      ]));
    } catch {
      response.writeHead(400).end();
    }
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const endpoint = 'http://127.0.0.1:' + (server.address() as AddressInfo).port + '/model';
  const run = async (...[prompt, tools, , configuration]: Parameters<WorkflowLlmDriver['run']>) => {
    assert.equal(configuration, undefined);
    await complete(prompt, tools);
  };
  async function complete(prompt: string, tools: Parameters<WorkflowLlmDriver['run']>[1],
    configuration?: WorkflowLlmDriverConfiguration, authorizeSend?: () => Promise<void>) {
    assert.deepEqual([...tools.keys()].sort(), ['apply_action', 'evaluate_function', 'submit_workflow_proposal']);
    const effective = configuration ? {
      model: configuration.model, systemPrompt: configuration.systemPrompt,
      ...(configuration.noToolReminder !== undefined ? { noToolReminder: configuration.noToolReminder } : {}),
    } : legacyEquivalent;
    const send = async () => {
      await authorizeSend?.();
      const response = await fetch(endpoint, { method: 'POST', headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ configuration, effective, prompt }) });
      assert.equal(response.status, 200);
      return await response.json() as { tool: string; input: unknown }[];
    };
    let calls = await send();
    if (beforeRetry) {
      await beforeRetry();
      calls = await send();
    }
    await afterSend?.();
    for (const { tool, input } of calls) {
      const output = await tools.get(tool)!.invoke(input);
      if (tool === 'evaluate_function') assert.equal(output, true);
    }
  }
  const driver: WorkflowLlmDriver = {
    model: legacyModel.name, provider: legacyModel.provider, supportedModels: [baseline.model, revised.model, legacyModel], run,
    async runConfigured(prompt, tools, _signal, configuration, authorizeSend) {
      configuredInvocations++;
      if (deferNext) {
        deferNext = false;
        throw new ProviderBudgetExceeded(destination.provider, new Date(Date.now() + 60_000).toISOString());
      }
      await beforeSend?.();
      await complete(prompt, tools, configuration, authorizeSend);
    },
  };
  return {
    driver, sends, invocations: () => configuredInvocations,
    beforeSend(hook?: () => Promise<void>) { beforeSend = hook; },
    beforeRetry(hook?: () => Promise<void>) { beforeRetry = hook; },
    afterSend(hook?: () => Promise<void>) { afterSend = hook; },
    defer() { deferNext = true; },
  };
}

function staged(t: TestContext) {
  const previous = process.env[mode];
  process.env[mode] = 'published-v1';
  t.after(() => {
    if (previous === undefined) delete process.env[mode];
    else process.env[mode] = previous;
  });
}

async function installation(t: TestContext) {
  const f = await fixture();
  t.after(f.close);
  const document = structuredClone(f.model.document);
  document.version = '2';
  document.objectTypes[0]!.properties.secretField = { description: 'Hidden attribute', required: false,
    schema: { type: 'string' }, classification: { sensitivity: 'RESTRICTED', compartments: ['unrelated'] } };
  document.interfaceTypes.push({ apiName: 'NamedRecord', description: 'Record label',
    properties: { label: { ...document.objectTypes[0]!.properties.name! } },
    optionalProperties: [], links: {}, actions: {} });
  document.objectTypes[0]!.interfaces.NamedRecord = { properties: { label: 'name' }, links: {}, actions: {} };
  document.linkTypes.push({ apiName: 'RecordParent', description: 'Parent record',
    from: { type: targetType, name: 'parent', cardinality: 'one' },
    to: { type: targetType, name: 'children', cardinality: 'many' } });
  document.objectTypes[0]!.classification = { ...ownerClassification, compartments: [...ownerClassification.compartments] };
  document.functionTypes = [{
    apiName: 'ValidateEdit', description: 'Read back the isolated Scenario edit',
    parameters: { type: 'object', properties: { object: objectParameter }, required: ['object'], additionalProperties: false },
    returns: { type: 'boolean' },
  }];
  document.dataSources = [];
  document.actionTypes = [{
    apiName: 'StageEdit', description: 'Stage a synthetic change only',
    parameters: { type: 'object', properties: { object: objectParameter, revision: { type: 'integer' } },
      required: ['object', 'revision'], additionalProperties: false },
    objectParameters: { object: targetType }, submissionCriteria: [],
    result: { type: targetType, id: { parameter: 'object', path: ['id'] } },
    rules: [{ op: 'editObject', object: { parameter: 'object' }, expectedRevision: { parameter: 'revision' },
      properties: { name: { literal: 'isolated edit' } } }],
  }, {
    apiName: 'MergeEdit', description: 'Governed Scenario merge contract for review',
    parameters: { type: 'object', properties: { object: objectParameter, revision: { type: 'integer' }, scenarioId: { type: 'string' } },
      required: ['object', 'revision', 'scenarioId'], additionalProperties: false },
    objectParameters: { object: targetType }, submissionCriteria: [],
    result: { type: targetType, id: { parameter: 'object', path: ['id'] } },
    rules: [{ op: 'applyScenario', scenario: { parameter: 'scenarioId' }, expectedRevision: { parameter: 'revision' },
      objectTypes: [targetType], linkTypes: [] }],
  }];
  const capabilities = { ...assembleRuntime(f.db, document.functionTypes, new Map([
    ['ValidateEdit', async (input, context) => {
      assert.ok(context.objects.model.scenario);
      return (await context.objects.read(input.object as ReturnType<typeof ref>)).properties.name === 'isolated edit';
    }],
  ])), projectTaskResult: (result: unknown) => result };
  const parsed = ontologySchema.safeParse(document);
  assert.ok(parsed.success, JSON.stringify(parsed.error?.issues));
  const model = await f.metadata.publish(document, capabilities, f.publisher);
  await setGrants(f.db, principal.owner, [...businessGrants(model), { resource: document.id, permission: 'manage_definition' }]);
  await setGrants(f.db, 'fixture-manager', [...businessGrants(model), { resource: document.id, permission: 'manage_definition' }]);
  await f.db.query(
    `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
     VALUES ($1, 'marking', 'fixture-workflow'), ($2, 'marking', 'fixture-workflow')
     ON CONFLICT DO NOTHING`,
    [principal.owner, 'fixture-manager'],
  );
  const access = await Access.load(f.db, principal);
  const objects = new Objects(f.db, model, access);
  return {
    ...f, document, model, capabilities, objects,
    grant: (model: WorkflowLlm['model'], active = true, owner = principal.owner, covers = true) =>
      setModelClearance(f.db, { owner, provider: model.provider, model: model.name, active,
        clearance: covers ? ownerClassification : { sensitivity: 'INTERNAL', compartments: [] } }),
  };
}

type Fixture = Awaited<ReturnType<typeof installation>>;
async function gateway(t: TestContext, f: Fixture, driver?: WorkflowLlmDriver, clientId?: string) {
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: token,
  });
  const host = createHostApp(config, f.db, f.capabilities, f.model.document.id,
    async credential => credential === token ? { ...principal, clientId } : { ...principal, owner: 'fixture-manager' },
    undefined, { licenseGate: false, warmKernel: false, workflowLlmDriver: driver });
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  return async (operation: string, input: unknown, expected = 200, credential = token) => {
    const response = await fetch('http://127.0.0.1:' + (server.address() as AddressInfo).port + '/ontology/services/' + operation, {
      method: 'POST', headers: { authorization: 'Bearer ' + credential, 'content-type': 'application/json' },
      body: JSON.stringify(input),
    });
    const result = await response.json();
    assert.equal(response.status, expected, JSON.stringify(result));
    return result;
  };
}

const publish = (id: string, revision: number) => ({ id, revision, targetType });
const rule = (workflow: string) => ({ name: 'Configured Rule', workflow,
  query: { type: targetType, where: { name: 'trigger' } }, enabled: true });
const rows = async (f: Fixture, table: 'workflow_runs' | 'tasks' | 'execution_trace', where: string, id: string) =>
  (await f.db.query(`SELECT * FROM ${f.db.schema}.${table} WHERE ${where}=$1`, [id])).rows;

async function enqueue(f: Fixture, automation: Automation, id: string) {
  await f.objects.create(ref(id), { id, name: 'trigger' });
  assert.equal(await automation.scanObjectRules(true), true);
  const [run, duplicate] = await rows(f, 'workflow_runs', "object_ref->>'id'", id);
  assert.ok(run);
  assert.equal(duplicate, undefined);
  return run;
}

async function dispatch(f: Fixture, automation: Automation, run: string) {
  assert.equal(await automation.runOne(), true);
  const [current] = await rows(f, 'workflow_runs', 'id', run);
  assert.equal(current?.state, 'waiting-proposal', current?.error);
  assert.ok(current.proposal_task);
  return current;
}

test('Gateway history requires definition privileges before returning configured prompts or reminders', async t => {
  staged(t);
  const f = await installation(t);
  const local = await modelFixture(t);
  const call = await gateway(t, f, local.driver);
  await f.grant(baseline.model);
  await f.grant(revised.model);
  const { id } = await call('save_workflow', body(baseline));
  await call('publish_workflow', publish(id, 1));
  await call('save_workflow', { ...body(revised), id, revision: 1 });
  const selection = { id, release: f.model.release };
  const exact = { ...selection, revision: 1 };
  const comparison = { ...selection, fromRevision: 1, toRevision: 2 };
  const baselineRead = await call('get_workflow_revision', exact);
  assert.equal(baselineRead.body.proposal.llm.systemPrompt, baseline.systemPrompt);
  assert.equal(baselineRead.body.proposal.llm.noToolReminder, baselineReminder);
  assert.equal(baselineRead.bodyDigest, digest(baselineRead.body));
  const changes = (await call('diff_workflow_revisions', comparison)).changes;
  assert.deepEqual(changes.find((change: {path: string}) => change.path === '/proposal/llm/systemPrompt'), {
    path: '/proposal/llm/systemPrompt', before: baseline.systemPrompt, after: revised.systemPrompt,
  });
  assert.deepEqual(changes.find((change: {path: string}) => change.path === '/proposal/llm/noToolReminder'), {
    path: '/proposal/llm/noToolReminder', before: baselineReminder, after: revisedReminder,
  });
  const page = await call('list_workflow_revisions', selection);
  assert.deepEqual([page.draftRevision, page.publishedRevision], [2, 1]);
  assert.ok(!JSON.stringify(page).includes(baseline.systemPrompt.trim()));
  assert.ok(!JSON.stringify(page).includes(revised.systemPrompt.trim()));
  assertReminderRedacted(page);

  const grants = businessGrants(f.model);
  await setGrants(f.db, principal.owner, grants);
  for (const [operation, input] of [
    ['list_workflow_revisions', selection], ['get_workflow_revision', exact],
    ['diff_workflow_revisions', comparison], ['list_workflow_publications', selection],
  ] as const) {
    for (const denial of [await call(operation, input, 403), await call(operation, input, 404, token + '-other')]) {
      assert.ok(!JSON.stringify(denial).includes(baseline.systemPrompt.trim()));
      assert.ok(!JSON.stringify(denial).includes(revised.systemPrompt.trim()));
      assertReminderRedacted(denial);
    }
  }
  await setGrants(f.db, principal.owner, [...grants, { resource: f.model.document.id, permission: 'edit_definition' }]);
  assert.deepEqual(await call('get_workflow_revision', exact), baselineRead);
  await call('list_workflow_publications', selection, 403);
  assert.equal(local.invocations(), 0);
  assert.deepEqual(local.sends, []);
});

test('configured Rules pin exact reminders through draft edits, worker deferral, publication and recovery', async t => {
  staged(t);
  const log = t.mock.method(console, 'info', () => {});
  const errors = t.mock.method(console, 'error', () => {});
  const f = await installation(t);
  const local = await modelFixture(t);
  const call = await gateway(t, f, local.driver);
  const automation = new Automation(f.db, f.metadata, f.capabilities.actions, local.driver);
  const worker = createWorker(f.db, f.metadata, f.capabilities, local.driver, {}, { configuredWorkflows: true });
  await f.grant(baseline.model);
  const validBody = body(baseline);
  for (const invalid of [null, '', ' \t\u00A0']) {
    const denial = await call('save_workflow', {
      ...validBody, proposal: { ...validBody.proposal, llm: { ...baseline, noToolReminder: invalid } },
    }, 400);
    assert.deepEqual(denial, { status: 400, error: 'Invalid request', code: 'INVALID_INPUT', retryable: false });
  }
  const original = await call('save_workflow', validBody);
  assert.deepEqual(original.proposal.llm, baseline);
  await call('publish_workflow', publish(original.id, 1));
  const binding = await call('save_rule', rule(original.id));
  const previouslyQueued = await enqueue(f, automation, 'queued-before-draft');
  const draft = await call('save_workflow', { ...body(reminderEdit), id: original.id, revision: 1 });
  assert.deepEqual(draft.proposal.llm, reminderEdit);
  assert.equal(local.invocations(), 0);
  const queued = await enqueue(f, automation, 'deferred');
  assert.equal(queued.workflow_revision, 1);
  assert.deepEqual(queued.body, previouslyQueued.body);
  assert.deepEqual(queued.body.proposal.llm, baseline);
  assert.equal(queued.workflow_llm_digest, previouslyQueued.workflow_llm_digest);
  // Move the first queued run into a task after the draft-only edit.
  const initial = await dispatch(f, automation, previouslyQueued.id);
  local.defer();
  assert.equal(await worker.runOne(), true);
  let [task] = await rows(f, 'tasks', 'id', initial.proposal_task);
  assert.equal(task?.state, 'submitted');
  assert.ok(task.available_at.getTime() > Date.now());
  assert.equal(task.cognitive_context.workflowLlmDigest, queued.workflow_llm_digest);
  assert.equal(task.input.message, goal);
  assert.equal(JSON.stringify(task.cognitive_context).includes(baseline.systemPrompt.trim()), false);
  assertReminderRedacted(task.cognitive_context);
  assertReminderRedacted(task.input);
  assert.equal(local.sends.length, 0);

  await call('publish_workflow', publish(original.id, draft.revision));
  const second = await dispatch(f, automation, queued.id);
  assert.equal(await worker.runOne(), true);
  assert.equal(await automation.runOne(), true);
  const next = await enqueue(f, automation, 'new-publication');
  assert.equal(next.workflow_revision, 2);
  assert.deepEqual(next.body.proposal.llm, reminderEdit);
  const originalBodyWithDraftMetadata = { ...next.body, proposal: { ...next.body.proposal, llm: baseline } };
  assert.notEqual(digest(next.body), digest(originalBodyWithDraftMetadata));
  assert.notEqual(digest(baseline), digest(reminderEdit));
  assert.equal(next.workflow_llm_digest, pinWorkflowLlm(original.id, 2, f.model.release, next.body));
  assert.notEqual(next.workflow_llm_digest, pinWorkflowLlm(original.id, 2, f.model.release, originalBodyWithDraftMetadata));
  const nextRun = await dispatch(f, automation, next.id);
  assert.equal(await worker.runOne(), true);
  assert.equal(await automation.runOne(), true);
  await f.db.query(`UPDATE ${f.db.schema}.tasks SET available_at=now() WHERE id=$1`, [initial.proposal_task]);
  assert.equal(await worker.runOne(), true);
  assert.equal(await automation.runOne(), true);

  const evidence = [];
  for (const [run, llm, revision] of [[nextRun, reminderEdit, 2], [initial, baseline, 1], [second, baseline, 1]] as const) {
    [task] = await rows(f, 'tasks', 'id', run.proposal_task);
    assert.equal(task?.state, 'completed', task?.error);
    const send = local.sends.find(({ context }) => context.scenarioId === run.proposal_scenario);
    assert.ok(send);
    const identity = { id: original.id, revision, step: body().proposal.name };
    assert.deepEqual(send.configuration, { ...llm, workflow: identity });
    assert.deepEqual(send.effective, llm);
    assert.equal(send.prompt.includes(llm.systemPrompt.trim()), false);
    assertReminderRedacted(send.prompt);
    assert.equal(task.result.execution.model, llm.model.name);
    assert.deepEqual(task.result.execution.effectiveModel, llm.model);
    assert.equal(task.result.execution.configurationDigest, digest(llm));
    const trace = (await rows(f, 'execution_trace', 'task_id', task.id)).map(row => row.event);
    const completed = trace.find(event => event.kind === 'model' && event.state === 'completed');
    assert.ok(completed);
    const provenance = trace.find(event => event.kind === 'workflow-model' && event.attempt === completed.attempt);
    assert.deepEqual(provenance, { kind: 'workflow-model', attempt: provenance.attempt,
      workflow: identity, configurationDigest: digest(llm), effectiveModel: llm.model });
    assert.ok(trace.some(event => event.kind === 'model' && event.state === 'completed' &&
      event.model === llm.model.name && event.attempt === provenance.attempt));
    const decision = await new ModelEgress(f.db, principal.owner, llm.model.name, llm.model.provider)
      .decide({ ...ownerClassification, compartments: [...ownerClassification.compartments] }, true);
    assert.ok(trace.some(event => event.kind === 'egress' && event.state === 'allowed' && event.policyDigest === decision.policyDigest));
    assert.equal(JSON.stringify(trace).includes(llm.systemPrompt.trim()), false);
    assertReminderRedacted(trace);
    const readback = await call('execution_trace', { taskId: task.id });
    assert.ok(readback.events.some((event: Record<string, unknown>) => event.kind === 'workflow-model'
      && event.configurationDigest === digest(llm) && event.attempt === completed.attempt));
    assert.equal(JSON.stringify(readback).includes(llm.systemPrompt.trim()), false);
    assertReminderRedacted(readback);
    assertReminderRedacted(task.result);
    const [settled] = await rows(f, 'workflow_runs', 'id', run.id);
    assert.equal(settled?.state, 'waiting-approval');
    assert.equal((await f.objects.read(run.object_ref)).properties.name, 'trigger');
    evidence.push({ run: run.id, task: task.id, scenario: run.proposal_scenario,
      bodyDigest: digest(run.body), pinDigest: run.workflow_llm_digest, ...provenance });
  }
  assert.equal(local.sends.length, 3);
  assert.equal(await worker.runOne(), false);
  assert.equal(await automation.runOne(), false);
  for (const message of [...log.mock.calls, ...errors.mock.calls].flatMap(call => call.arguments).map(String)) {
    assert.equal(message.includes(baseline.systemPrompt.trim()) || message.includes(revised.systemPrompt.trim()), false);
    assertReminderRedacted(message);
  }
  t.diagnostic(JSON.stringify({ binding: binding.id, release: f.model.release, evidence }));
});

test('rollback restores reminder absence and the exact prior reminder with legacy digests intact', async t => {
  staged(t);
  t.mock.method(console, 'info', () => {});
  const f = await installation(t);
  const local = await modelFixture(t);
  const call = await gateway(t, f, local.driver);
  const unsupported = await gateway(t, f, { ...local.driver, supportedModels: [revised.model] });
  const automation = new Automation(f.db, f.metadata, f.capabilities.actions, local.driver);
  const worker = createWorker(f.db, f.metadata, f.capabilities, local.driver, {}, { configuredWorkflows: true });
  for (const { model } of [legacyEquivalent, revised, baseline]) await f.grant(model);
  const { id } = await call('save_workflow', body());
  const save = (revision: number, llm: WorkflowLlm) => call('save_workflow', { ...body(llm), id, revision });
  const restore = (revision: number, expectedGeneration: string) => ({
    ...publish(id, revision), expectedGeneration, requestId: randomUUID(),
  });
  await call('publish_workflow', publish(id, 1));
  const binding = await call('save_rule', rule(id));
  const evidence = [];
  async function execute(selected: Awaited<ReturnType<typeof enqueue>>, revision: number, llm: WorkflowLlm) {
    assert.equal(selected.workflow_id, id);
    assert.equal(selected.workflow_revision, revision);
    const run = await dispatch(f, automation, selected.id);
    assert.equal(await worker.runOne(), true);
    assert.equal(await automation.runOne(), true);
    const [task] = await rows(f, 'tasks', 'id', run.proposal_task);
    assert.equal(task?.state, 'completed', task?.error);
    const send = local.sends.find(({ context }) => context.scenarioId === run.proposal_scenario);
    assert.ok(send);
    assert.deepEqual(send.effective, llm);
    assert.equal(task.result.execution.model, llm.model.name);
    assert.equal(send.context.goal, goal);
    if (revision === 1) {
      assert.equal(send.configuration, undefined);
    } else {
      assert.deepEqual(send.configuration, { ...llm, workflow: { id, revision, step: body().proposal.name } });
      assert.equal(task.result.execution.configurationDigest, digest(llm));
      const trace = await call('execution_trace', { taskId: task.id });
      assert.ok(trace.events.some((event: Record<string, unknown>) => event.kind === 'workflow-model' &&
        event.configurationDigest === digest(llm) && digest(event.effectiveModel) === digest(llm.model)));
      assertReminderRedacted(trace);
    }
    assert.equal((await rows(f, 'workflow_runs', 'id', run.id))[0]?.state, 'waiting-approval');
    assert.equal((await f.objects.read(run.object_ref)).properties.name, 'trigger');
    return { run: run.id, task: task.id, scenario: run.proposal_scenario, revision, bodyDigest: digest(run.body),
      model: llm.model, promptDigest: digest(llm.systemPrompt), goalDigest: digest(send.context.goal) };
  }
  evidence.push(await execute(await enqueue(f, automation, 'legacy-defaults'), 1, legacyEquivalent));
  await save(1, legacyEquivalent);
  await call('publish_workflow', publish(id, 2));
  const oldRevision = await call('get_workflow_revision', { id, revision: 2, release: f.model.release });
  // Canonical body from the pre-reminder contract, with this fixture's generated ID.
  const oldBodyBytes = `{"description":"","id":"${id}","name":"Isolated configured workflow","proposal":`
    + '{"actions":["StageEdit"],"functions":["ValidateEdit"],"goal":"Propose one Scenario-only edit.",'
    + '"llm":{"model":{"name":"fixture-default-model","provider":"synthetic-legacy-provider"},'
    + '"systemPrompt":"  Synthetic legacy defaults.\\n"},"maxToolCalls":24,"mergeAction":"MergeEdit",'
    + '"mergeObjectParameter":"object","name":"Propose record edit","reviewers":["independent-fixture-reviewer"],'
    + '"timeoutSeconds":900,"validation":{"function":"ValidateEdit","objectParameter":"object"}},"revision":1,"steps":[]}';
  assert.equal(canonical(oldRevision.body), oldBodyBytes);
  assert.equal(oldRevision.bodyDigest, createHash('sha256').update(oldBodyBytes).digest('hex'));
  assert.equal(digest(oldRevision.body.proposal.llm), '5f9008339c0950b205557e7cde231f71197246189c38eb60eabf59c16d77d802');
  evidence.push(await execute(await enqueue(f, automation, 'configured-equivalent'), 2, legacyEquivalent));
  assert.equal(evidence[1]!.bodyDigest, oldRevision.bodyDigest);
  await save(2, revised);
  await call('publish_workflow', publish(id, 3));
  await save(3, baseline);
  const pending = await enqueue(f, automation, 'queued-before-rollback');

  const head = async () => (await f.db.query(
    `SELECT revision,body,published_revision,published_body,publication_generation::text FROM ${f.db.schema}.workflows WHERE id=$1`, [id],
  )).rows[0]!;
  const before = await head();
  const rollback = restore(2, '3');
  await f.grant(legacyModel, false);
  assert.match(JSON.stringify(await call('rollback_workflow', rollback, 409)), /owner clearance/i);
  await f.grant(legacyModel);
  assert.match(JSON.stringify(await unsupported('rollback_workflow', rollback, 409)), /does not support/i);
  assert.deepEqual(await head(), before);
  const restored = await call('rollback_workflow', rollback);
  assert.equal(restored.generation, '4');
  assert.equal(restored.bodyDigest, evidence[1]!.bodyDigest);
  assert.equal(digest((await head()).published_body), restored.bodyDigest);
  evidence.push(await execute(pending, 3, revised));
  evidence.push(await execute(await enqueue(f, automation, 'after-rollback'), 2, legacyEquivalent));
  assert.equal(evidence[3]!.bodyDigest, evidence[1]!.bodyDigest);

  const forward = await call('rollback_workflow', restore(3, '4'));
  assert.equal(forward.generation, '5');
  evidence.push(await execute(await enqueue(f, automation, 'after-forward'), 3, revised));
  assert.equal(evidence[4]!.bodyDigest, evidence[2]!.bodyDigest);
  const final = await head();
  assert.deepEqual([final.revision, final.body], [before.revision, before.body]);
  assert.equal(final.published_revision, 3);
  assert.equal(local.sends.length, evidence.length);
  assert.equal(await worker.runOne(), false);
  assert.equal(await automation.runOne(), false);
  t.diagnostic(JSON.stringify({ binding: binding.id, release: f.model.release, restored, forward,
    unchangedDraftDigest: digest(final.body), evidence }));
});

test('configured admission and dispatch fail closed while unconfigured Rules keep the legacy driver', async t => {
  staged(t);
  t.mock.method(console, 'info', () => {});
  const errors = t.mock.method(console, 'error', () => {});
  const f = await installation(t);
  const local = await modelFixture(t);
  const closed = await gateway(t, f);
  const call = await gateway(t, f, local.driver);
  const automation = new Automation(f.db, f.metadata, f.capabilities.actions, local.driver);
  const worker = createWorker(f.db, f.metadata, f.capabilities, local.driver, {}, { configuredWorkflows: true });
  const closedWorker = createWorker(f.db, f.metadata, f.capabilities, local.driver, {});
  const legacyOnly = { ...local.driver, runConfigured: undefined };
  const incapable = await gateway(t, f, legacyOnly);
  const incapableWorker = createWorker(f.db, f.metadata, f.capabilities, legacyOnly, {}, { configuredWorkflows: true });
  const unsupportedDriver: WorkflowLlmDriver = { ...local.driver, supportedModels: [] };
  const unsupportedWorker = createWorker(f.db, f.metadata, f.capabilities, unsupportedDriver,
    {}, { configuredWorkflows: true });

  const noSends = () => assert.equal(local.sends.length, 0);
  await closed('save_workflow', body(baseline), 400);
  await f.grant(baseline.model, true, 'fixture-manager');
  assert.match(JSON.stringify(await call('save_workflow', body(baseline), 409)), /owner clearance/i);
  await f.grant(baseline.model, true, principal.owner, false);
  assert.match(JSON.stringify(await incapable('save_workflow', body(baseline), 409)), /driver capability/i);
  const low = await call('save_workflow', body(baseline));
  await call('publish_workflow', publish(low.id, 1), 404, token + '-manager');
  assert.match(JSON.stringify(await call('publish_workflow', publish(low.id, 1), 409)), /owner clearance/i);
  await f.grant(baseline.model);
  const unsupported = { ...baseline, model: { ...destination, name: 'unsupported-model' } };
  await f.grant(unsupported.model);
  assert.match(JSON.stringify(await call('save_workflow', body(unsupported), 409)), /does not support/i);
  const configured = await call('save_workflow', body(baseline));
  await f.grant(baseline.model, false);
  assert.match(JSON.stringify(await call('publish_workflow', publish(configured.id, 1), 409)), /owner clearance/i);
  await f.grant(baseline.model);
  await call('publish_workflow', publish(configured.id, 1));
  const binding = await call('save_rule', rule(configured.id));

  async function failedRun(id: string, patch: (run: string) => Promise<unknown>) {
    const run = await enqueue(f, automation, id);
    await patch(run.id);
    assert.equal(await automation.runOne(), true);
    const [failed] = await rows(f, 'workflow_runs', 'id', run.id);
    assert.equal(failed?.state, 'failed');
    assert.equal(failed.proposal_task, null);
    noSends();
  }

  await failedRun('revoked-before-queue-dispatch', () => f.grant(baseline.model, false));
  await f.grant(baseline.model);
  await failedRun('missing-immutable-revision', run => f.db.query(
    `UPDATE ${f.db.schema}.workflow_runs SET workflow_revision=99 WHERE id=$1`, [run]));
  await failedRun('mismatched-reminder', run => f.db.query(
    `UPDATE ${f.db.schema}.workflow_runs SET body=body #- '{proposal,llm,noToolReminder}' WHERE id=$1`, [run]));

  async function failedTask(id: string, selectedWorker: typeof worker, message: RegExp,
    patch?: (task: string) => Promise<unknown>) {
    const run = await enqueue(f, automation, id);
    const dispatched = await dispatch(f, automation, run.id);
    await patch?.(dispatched.proposal_task);
    assert.equal(await selectedWorker.runOne(), true);
    const [task] = await rows(f, 'tasks', 'id', dispatched.proposal_task);
    assert.equal(task?.state, 'failed');
    assert.match(task.error, message);
    noSends();
    assert.equal(await automation.runOne(), true);
    return task;
  }

  const priorCount = local.invocations();
  await failedTask('disabled-worker', closedWorker, /driver capability/i);
  await failedTask('incapable-worker', incapableWorker, /driver capability/i);
  await failedTask('unsupported-worker', unsupportedWorker, /does not support/i);
  await failedTask('revoked-before-model-dispatch', worker, /owner clearance/i, () => f.grant(baseline.model, false));
  await f.grant(baseline.model);
  await failedTask('missing-context', worker, /queued step does not match/i, task => f.db.query(
    `UPDATE ${f.db.schema}.tasks SET cognitive_context=NULL WHERE id=$1`, [task]));
  await failedTask('mismatched-context', worker, /queued step does not match/i, task => f.db.query(
    `UPDATE ${f.db.schema}.tasks SET cognitive_context=jsonb_set(cognitive_context,'{name}','"Different step"') WHERE id=$1`, [task]));
  assert.equal(local.invocations(), priorCount);

  local.beforeSend(() => f.grant(baseline.model, false));
  const blocked = await failedTask('revoked-at-provider-handoff', worker, /execution failed/i);
  const events = (await rows(f, 'execution_trace', 'task_id', blocked.id)).map(row => row.event);
  assert.ok(events.some(event => event.kind === 'egress' && event.state === 'blocked'));
  assert.equal(local.invocations(), priorCount + 1);
  local.beforeSend();
  await f.grant(baseline.model);

  const grants = [...businessGrants(f.model), { resource: f.model.document.id, permission: 'manage_definition' as const }];
  local.beforeSend(() => setGrants(f.db, principal.owner, grants.filter(grant => grant.permission !== 'view_objects')));
  const accessBlocked = await failedTask('read-revoked-at-provider-handoff', worker, /execution failed/i);
  local.beforeSend();
  await setGrants(f.db, principal.owner, grants);
  const accessTrace = (await rows(f, 'execution_trace', 'task_id', accessBlocked.id)).map(row => row.event);
  assert.equal(local.invocations(), priorCount + 2);
  assert.ok(accessTrace.some(event => event.kind === 'model' && event.state === 'failed'));
  assertReminderRedacted(accessTrace);

  local.beforeSend(async () => { throw new Error(baselineReminder); });
  const driverFailed = await failedTask('driver-error-with-reminder', worker, /execution failed/i);
  local.beforeSend();
  assertReminderRedacted(driverFailed);
  assertReminderRedacted(await call('execution_trace', { taskId: driverFailed.id }));
  assertReminderRedacted(errors.mock.calls.map(call => call.arguments));

  const retryRun = await enqueue(f, automation, 'revoked-between-provider-sends');
  const retryDispatch = await dispatch(f, automation, retryRun.id);
  local.beforeRetry(() => f.grant(baseline.model, false));
  assert.equal(await worker.runOne(), true);
  local.beforeRetry();
  const [retryDenied] = await rows(f, 'tasks', 'id', retryDispatch.proposal_task);
  assert.equal(retryDenied?.state, 'failed');
  assert.equal(local.sends.length, 1);
  assert.equal(local.sends[0]?.configuration?.noToolReminder, baselineReminder);
  const retryTrace = await call('execution_trace', { taskId: retryDenied.id });
  assert.ok(retryTrace.events.some((event: { kind: string; state?: string }) =>
    event.kind === 'egress' && event.state === 'blocked'));
  assertReminderRedacted(retryTrace);
  assert.equal(await automation.runOne(), true);
  await f.grant(baseline.model);

  const firstSend = await enqueue(f, automation, 'revoked-at-tool');
  const firstDispatch = await dispatch(f, automation, firstSend.id);
  local.afterSend(() => f.grant(baseline.model, false));
  assert.equal(await worker.runOne(), true);
  local.afterSend();
  const [denied] = await rows(f, 'tasks', 'id', firstDispatch.proposal_task);
  assert.equal(denied?.state, 'failed');
  assert.equal(local.sends.length, 2);
  assert.equal((await f.objects.read(ref('revoked-at-tool'))).properties.name, 'trigger');
  assert.ok((await rows(f, 'execution_trace', 'task_id', denied.id)).some(
    row => row.event.kind === 'egress' && row.event.state === 'blocked'));
  assert.equal(await automation.runOne(), true);

  await call('save_rule', { ...rule(configured.id), id: binding.id, revision: binding.revision, enabled: false });
  await f.grant(legacyModel);
  const legacy = await closed('save_workflow', body());
  await closed('publish_workflow', publish(legacy.id, 1));
  await closed('save_rule', { ...rule(legacy.id), query: { type: targetType, where: { id: 'legacy' } } });
  const old = await enqueue(f, automation, 'legacy');
  const legacyRun = await dispatch(f, automation, old.id);
  assert.equal(await closedWorker.runOne(), true);
  const [legacyTask] = await rows(f, 'tasks', 'id', legacyRun.proposal_task);
  assert.equal(legacyTask?.state, 'completed', legacyTask?.error);
  assert.equal(legacyTask.result.execution.model, legacyModel.name);
  assert.equal(legacyTask.result.execution.effectiveModel, undefined);
  assert.equal(local.sends[2]?.configuration, undefined);
  const legacyTrace = (await rows(f, 'execution_trace', 'task_id', legacyTask.id)).map(row => row.event);
  assert.equal(legacyTrace.some(event => event.kind === 'workflow-model'), false);
  assert.ok(legacyTrace.some(event => event.kind === 'model' && event.state === 'completed' && event.model === legacyModel.name));
  assert.equal(await automation.runOne(), true);

  await f.grant(baseline.model);
  const disabled = (await call('rules', {})).items.find((item: { id: string }) => item.id === binding.id);
  await call('save_rule', { ...rule(configured.id), id: binding.id, revision: disabled.revision,
    query: { type: targetType, where: { id: 'release-drift' } } });
  const drifted = await enqueue(f, automation, 'release-drift');
  const driftedTask = await dispatch(f, automation, drifted.id);
  const successor = await f.metadata.prepare({ ...f.document, version: '3' }, f.capabilities, f.publisher);
  assert.notEqual(successor.release, f.model.release);
  await assert.rejects(f.metadata.activate(successor.release, f.capabilities, f.publisher, undefined, { online: true }),
    /complete or cancel unfinished workflows/i);
  // Fault-inject release drift behind the platform's normal activation guard.
  await f.db.query(`UPDATE ${f.db.schema}.ontology SET release=$1 WHERE id=$2`, [successor.release, f.document.id]);
  assert.equal(await worker.runOne(), true);
  const [rejected] = await rows(f, 'tasks', 'id', driftedTask.proposal_task);
  assert.equal(rejected?.state, 'failed');
  assert.match(rejected.error, /original active Ontology release/i);
  assert.equal(local.sends.length, 3);
  t.diagnostic(JSON.stringify({ configuredRule: binding.id, release: f.model.release, successorRelease: successor.release,
    blockedTask: blocked.id, releaseDriftTask: rejected.id, legacyTask: legacyTask.id,
    legacyModel: legacyModel.name, failedCaseSends: 0, revokedAfterInitialSend: 1,
    accessBlockedTask: accessBlocked.id, retryDeniedTask: retryDenied.id, retryCaseSends: 1 }));
});

test('exact Agent Action discovery includes all authorized webhook dependencies without returning them', async t => {
  const f = await fixture();
  t.after(f.close);
  const formatters = ['FormatBody', 'FormatCopy'];
  const model = new Ontology({
    ...f.model.document, dataSources: [],
    functionTypes: formatters.map(apiName => ({
      apiName, description: 'Format payload', version: '1.0.0', parameters: { type: 'object' }, returns: { type: 'object' },
      implementation: { kind: 'component', sha256: 'a'.repeat(64), limits: { fuel: 1000, memoryMb: 16, deadlineMs: 500 } },
    })),
    actionTypes: [{
      apiName: 'Notify', description: 'Create record and notify', parameters: { type: 'object' },
      objectParameters: {}, submissionCriteria: [],
      result: { type: targetType, id: { literal: 'one' } },
      rules: [{ op: 'createObject', object: { type: targetType, id: { literal: 'one' } },
        properties: { id: { literal: 'one' }, name: { literal: 'One' } } }],
      effects: formatters.map(name => ({ name, payload: {},
        webhook: { source: 'TenantApi', method: 'POST', path: '/notify', function: name } })),
    }],
  });
  const grants = [...businessGrants(model),
    { resource: model.document.id + '/source/TenantApi', permission: 'dispatch_source' as const }];
  const discover = async () => describeAgentResources(model, await Access.load(f.db, principal), false, ['Notify']);
  await setGrants(f.db, principal.owner, grants);
  assert.deepEqual((await discover()).map(item => item.apiName), ['Notify']);
  await setGrants(f.db, principal.owner, grants.filter(grant => !grant.resource.endsWith('/function/FormatCopy')));
  assert.deepEqual(await discover(), []);
});

test('exact Agent source discovery only maps readable object properties', async t => {
  const f = await fixture();
  t.after(f.close);
  const document = structuredClone(f.model.document);
  document.version = '2';
  document.objectTypes[0]!.properties.secretField = {
    description: 'Restricted attribute', required: false, schema: { type: 'string' },
  };
  const properties = document.objectTypes[0]!.properties;
  properties.displayLabel = { description: 'Label', required: false, schema: { type: 'string' },
    derived: { op: 'property', property: 'secretField' } };
  properties.price = { description: 'Price', required: false, schema: { type: 'number' },
    format: { kind: 'currency', currencyProperty: 'secretField' } };
  properties.cost = { description: 'Cost', required: false, schema: { type: 'number' },
    format: { kind: 'currency', currencyProperty: 'name' } };
  document.dataSources[0]!.properties.secretField = 'private.source.path';
  const model = await f.metadata.publish(document, f.capabilities, f.publisher);
  await f.db.query(`INSERT INTO ${f.db.schema}.property_security VALUES ($1, $2, 'secretField')`, [document.id, targetType]);
  const access = await Access.load(f.db, principal);
  const exactRecord = JSON.stringify(describeAgentResources(model, access, false, [targetType]));
  assert.doesNotMatch(exactRecord, /secretField/);
  const [details] = JSON.parse(exactRecord);
  assert.deepEqual(details.properties.displayLabel, { description: 'Label', required: false, schema: { type: 'string' } });
  assert.equal(details.properties.price.format, undefined);
  assert.deepEqual(details.properties.cost.format, properties.cost.format);
  const exact = describeAgentResources(model, access, false, ['TestInventory']);
  assert.deepEqual(exact, [{ apiName: 'TestInventory', objectType: targetType, function: 'ReadInventory',
    properties: { id: 'id', name: 'name' } }]);
});

test('an ordinary Agent needs a delivered Action contract before its first mutation', async t => {
  const f = await fixture();
  t.after(f.close);
  const document = structuredClone(f.model.document);
  document.version = '2';
  document.agentProfiles = [
    { apiName: 'Lookup', terms: ['lookup'], objects: [targetType], functions: ['ReadName'] },
    { apiName: 'RecordEditor', terms: ['record'], objects: [targetType], actions: ['Rename'] },
    { apiName: 'Overview', terms: ['record overview'], objects: [targetType], interfaces: ['NamedRecord'], actions: [], functions: ['ReadName'] },
  ];
  document.dataSources = [];
  document.functionTypes = [{ apiName: 'ReadName', description: 'Read the resulting name',
    parameters: { type: 'object' }, returns: { type: 'string' } }];
  document.actionTypes = [{ apiName: 'Rename', description: 'Rename one record',
    parameters: { type: 'object', properties: { object: objectParameter, revision: { type: 'integer' } },
      required: ['object', 'revision'], additionalProperties: false },
    objectParameters: { object: targetType }, submissionCriteria: [], effects: [],
    result: { type: targetType, id: { parameter: 'object', path: ['id'] } },
    rules: [{ op: 'editObject', object: { parameter: 'object' }, expectedRevision: { parameter: 'revision' },
      properties: { name: { literal: 'renamed' } } }] }];
  const field = { description: 'Optional attribute', required: false, schema: { type: 'string' } };
  document.objectTypes[0]!.properties.secretField = field;
  for (let i = 0; i < 65; i++) document.objectTypes[0]!.properties[`extra${i}`] = field;
  document.interfaceTypes.push({ apiName: 'NamedRecord', description: 'A record with a label',
    properties: { label: { ...document.objectTypes[0]!.properties.name! }, privateLabel: field },
    optionalProperties: ['privateLabel'], links: {},
    actions: { rename: { parameters: document.actionTypes[0]!.parameters,
      objectParameters: { object: 'NamedRecord' }, required: true } } });
  document.objectTypes[0]!.interfaces.NamedRecord = { properties: { label: 'name', privateLabel: 'secretField' }, links: {},
    actions: { rename: { action: 'Rename', parameters: { object: 'object', revision: 'revision' } } } };
  const record = ref('one');
  const capabilities = assembleRuntime(f.db, document.functionTypes, new Map([
    ['ReadName', async (_, context) => (await context.objects.read(record)).properties.name],
  ]));
  const model = await f.metadata.publish(document, capabilities, f.publisher);
  await setGrants(f.db, principal.owner, businessGrants(model));
  await f.db.query(`INSERT INTO ${f.db.schema}.property_security VALUES ($1, $2, 'secretField')`, [document.id, targetType]);
  const objects = new Objects(f.db, model, await Access.load(f.db, principal));
  await objects.create(record, { id: record.id, name: 'original' });
  const tasks = new Tasks(f.db, f.metadata);
  await tasks.submit(principal, { requestId: 'lookup-test', message: 'lookup' });
  const task = await tasks.claim();
  assert.ok(task);
  const agent = new OntologyAgent(f.db, f.metadata, tasks, capabilities, {
    model: 'fixture-local',
    async run(prompt, tools) {
      const { ontology } = JSON.parse(prompt.split('\n').at(-1)!);
      assert.equal(ontology.objects[0].properties.length, 64);
      assert.equal(ontology.objects[0].moreProperties, true);
      assert.doesNotMatch(prompt, /secretField|privateLabel/);
      const exact = await tools.get('describe_ontology')!.invoke({ names: [targetType, 'NamedRecord'] });
      assert.doesNotMatch(JSON.stringify(exact), /secretField|privateLabel/);
      assert.ok(Array.isArray(exact));
      const type = exact.find(item => item.apiName === targetType);
      assert.equal(Object.keys(type.properties).length, 67);
      assert.deepEqual(type.interfaces.NamedRecord.properties, { label: 'name' });
      const iface = exact.find(item => item.apiName === 'NamedRecord');
      assert.deepEqual(Object.keys(iface.properties), ['label']);
      assert.deepEqual(iface.optionalProperties, []);
      assert.deepEqual(ontology.actions, []);
      const rename = () => tools.get('apply_action')!.invoke({
        action: 'Rename', input: { object: record, revision: 1 },
      });
      await assert.rejects(rename(), /describe_ontology/);
      await assert.rejects(tools.get('complete_with_action')!.invoke({
        action: { interface: { type: 'NamedRecord', action: 'rename', object: record },
          input: { object: record, revision: 1 } },
        read: { function: 'ReadName', resultParameter: 'record' },
      }), /describe_ontology/);
      await tools.get('describe_ontology')!.invoke({});
      await tools.get('describe_ontology')!.invoke({ names: ['ReadName'] });
      await assert.rejects(rename(), /describe_ontology/);
      assert.equal((await objects.read(record)).revision, 1);
      const actions = await tools.get('describe_ontology')!.invoke({ names: ['Rename'] });
      assert.ok(Array.isArray(actions));
      const { parameters, objectParameters, submissionCriteria, result } = document.actionTypes[0]!;
      assert.deepEqual(JSON.parse(JSON.stringify(actions)), [{ apiName: 'Rename', description: 'Rename one record',
        parameters, objectParameters, submissionCriteria, result }]);
      await rename();
      await tools.get('complete_with_function')!.invoke({ function: 'ReadName', input: {} });
    },
  });
  await agent.run(task, new AbortController().signal);
  assert.equal((await objects.read(record)).properties.name, 'renamed');

  await tasks.submit(principal, { requestId: 'overview-test', message: 'record overview' });
  const overview = await tasks.claim();
  assert.ok(overview);
  const reader = new OntologyAgent(f.db, f.metadata, tasks, capabilities, {
    model: 'fixture-local',
    async run(prompt, tools) {
      const { ontology } = JSON.parse(prompt.split('\n').at(-1)!);
      assert.deepEqual(ontology.actions, []);
      assert.deepEqual(ontology.interfaces[0].actions, {});
      assert.deepEqual(ontology.objects[0].interfaces.NamedRecord.actions, {});
      for (const name of ['apply_action', 'complete_with_action', 'refresh_sources', 'save_object_set',
        'create_scenario', 'discard_scenario']) assert.equal(tools.has(name), false);
      const describe = tools.get('describe_ontology')!;
      assert.deepEqual(await describe.invoke({ names: ['Rename'] }), []);
      assert.deepEqual((await describe.invoke({}) as { actions: unknown[] }).actions, []);
      await tools.get('complete_with_function')!.invoke({ function: 'ReadName', input: {} });
    },
  });
  await reader.run(overview, new AbortController().signal);
  assert.equal((await objects.read(record)).revision, 2);
});

for (const missing of ['person', 'service', undefined] as const) {
  test('delegated model admission for tools, direct trials and queued tasks, missing=' + (missing ?? 'none'), async t => {
    staged(t);
    t.mock.method(console, 'info', () => {});
    const f = await installation(t);
    const local = await modelFixture(t);
    const service = 'fixture-manager', client = 'delegated-workflows';
    await f.db.query(`INSERT INTO ${f.db.schema}.on_behalf_of_clients(client_id,service_owner) VALUES($1,$2)`, [client, service]);
    const personal = await gateway(t, f, local.driver);
    const delegated = await gateway(t, f, local.driver, client);
    const automation = new Automation(f.db, f.metadata, f.capabilities.actions, local.driver);
    const worker = createWorker(f.db, f.metadata, f.capabilities, local.driver, {}, { configuredWorkflows: true });
    await f.grant(baseline.model);
    await f.grant(baseline.model, true, service);
    const workflow = await personal('save_workflow', body(baseline));
    await personal('publish_workflow', publish(workflow.id, 1));
    await delegated('save_rule', rule(workflow.id));
    const run = await enqueue(f, automation, 'delegated');
    const queued = await dispatch(f, automation, run.id);
    const model = { provider: baseline.model.provider, model: baseline.model.name };
    const before = await delegated('check_model_clearance', { ...model, targetType });
    assert.equal(before.allowed, true);
    if (missing) await f.grant(baseline.model, false, missing === 'person' ? principal.owner : service);
    const allowed = !missing;
    await t.test('service discovery and joint workflow choices', async () => {
      const decision = await delegated('check_model_clearance', { ...model, targetType });
      assert.equal(decision.cleared, missing !== 'service');
      assert.deepEqual(decision.clearedModels, missing === 'service' ? [] : before.clearedModels);
      assert.equal(decision.allowed, allowed);
      assert.deepEqual(decision.allowedModels, allowed ? [model] : []);
      if (missing) {
        assert.notEqual(decision.policyDigest, before.policyDigest);
        assert.equal(decision.deniedBy, missing);
      }
      const list = await delegated('list_cleared_models', { targetType });
      assert.deepEqual(list.allowedModels, allowed ? [model] : []);
      assert.equal(list.clearedModels.length, allowed ? 1 : 0);
    });
    await t.test('direct workflow step', async () => {
      const receipt = await delegated('trial_workflow_step', {
        workflowId: workflow.id, revision: 1, object: ref('delegated'), persistReceipt: false,
      }, allowed ? 200 : 409);
      if (missing) assert.match(receipt.error, new RegExp(missing, 'i'));
      else assert.equal(receipt.status, 'completed');
      assert.equal(local.sends.length, allowed ? 1 : 0);
    });
    await t.test('queued workflow step rechecks both grants after dispatch', async () => {
      const sent = local.sends.length;
      assert.equal(await worker.runOne(), true);
      const [task] = await rows(f, 'tasks', 'id', queued.proposal_task);
      assert.ok(task);
      assert.equal(task.owner, principal.owner);
      assert.equal(task.state, allowed ? 'completed' : 'failed', task.error);
      if (missing) assert.match(task.error, new RegExp(missing, 'i'));
      assert.equal(local.sends.length - sent, allowed ? 1 : 0);
    });
  });
}
