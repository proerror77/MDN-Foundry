import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { join } from 'node:path';
import { test, type TestContext } from 'node:test';
import { pathToFileURL } from 'node:url';
import { createHostApp } from '../apps/gateway/host.js';
import { WORKBENCH_MODULES } from '../apps/gateway/ontology-workbench.js';
import { AIFDE_MODES, computeCanonicalArtifactDigest } from '../apps/gateway/workbench-aifde-proxy.js';
import { jcsDigest } from '../packages/core/canonical-json.js';
import { readConfig } from '../packages/core/config.js';
import { LimitExceededError } from '../packages/core/identity.js';
import { ontologySchema } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { InMemoryAiFdeApplyOutboxStore } from '../packages/runtime/aifde-apply-outbox.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import type { FunctionHandler } from '../packages/runtime/functions.js';
import {
  AgentsBudgetLedgerClient,
  ModelEgressGateway,
  setModelClearance,
} from '../packages/runtime/model-egress.js';
import { Objects } from '../packages/runtime/objects.js';
import { ObjectSets } from '../packages/runtime/object-sets.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import type { WorkflowLlm, WorkflowLlmDriver, WorkflowLlmDriverConfiguration } from '../packages/runtime/workflow-llm.js';
import { fixture, principal } from './platform-fixture.js';

const token = 'synthetic-aip-eval-evolve-token'.repeat(2);
const targetType = 'TestRecord';
const ref = (id: string) => ({ type: targetType, id });
const objectParameter = {
  type: 'object',
  properties: { type: { const: targetType }, id: { type: 'string' } },
  required: ['type', 'id'],
  additionalProperties: false,
} as const;

const baselineModel = { provider: 'synthetic-provider', name: 'fixture-base-model' };
const candidateModel = { provider: 'synthetic-provider', name: 'fixture-fast-model' };
const unsupportedModel = { provider: 'synthetic-provider', name: 'fixture-unsupported-model' };
const unclearedModel = { provider: 'synthetic-provider', name: 'fixture-uncleared-model' };

const ownerClassification = { sensitivity: 'CONFIDENTIAL', compartments: ['evolve-suite'] } as const;
const baselineLlm: WorkflowLlm = {
  model: baselineModel,
  systemPrompt: 'Baseline system prompt for consultation.',
  noToolReminder: 'Call StageEdit and submit_workflow_proposal.',
};
const candidateLlm: WorkflowLlm = {
  model: candidateModel,
  systemPrompt: 'Faster, more concise system prompt for consultation.',
  noToolReminder: 'Stage edit then submit.',
};
const baseGoal = 'Stage the consultation edit in the Scenario and submit.';

const workflowBody = (llm: WorkflowLlm = baselineLlm, goal = baseGoal) => ({
  name: 'AIP Consultation Workflow',
  steps: [],
  proposal: {
    name: 'ProposeConsultationEdit',
    goal,
    actions: ['StageEdit'],
    functions: ['ValidateEdit'],
    mergeAction: 'MergeEdit',
    mergeObjectParameter: 'object',
    validation: { function: 'ValidateEdit', objectParameter: 'object' },
    reviewers: ['independent-reviewer'],
    llm,
  },
});

function setPublishedMode(t: TestContext) {
  const prev = process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION;
  process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION = 'published-v1';
  t.after(() => {
    if (prev === undefined) delete process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION;
    else process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION = prev;
  });
}

async function setupEvolveInstallation(t: TestContext) {
  const f = await fixture();
  t.after(f.close);
  const document = structuredClone(f.model.document);
  document.version = '2';
  document.objectTypes[0]!.classification = {
    ...ownerClassification,
    compartments: [...ownerClassification.compartments],
  };
  document.functionTypes = [
    {
      apiName: 'ValidateEdit',
      description: 'Checks that name equals isolated edit inside trial Scenario',
      parameters: { type: 'object', properties: { object: objectParameter }, required: ['object'], additionalProperties: false },
      returns: { type: 'boolean' },
    },
    {
      apiName: 'ScoreEditNumeric',
      description: 'Returns numeric quality score against trial Scenario edits',
      parameters: { type: 'object', properties: { object: objectParameter }, required: ['object'], additionalProperties: false },
      returns: { type: 'number' },
    },
    {
      apiName: 'ScoreEditStruct',
      description: 'Returns structured Ontology Edits Eval metrics',
      parameters: { type: 'object', properties: { object: objectParameter }, required: ['object'], additionalProperties: false },
      returns: { type: 'object' },
    },
  ];
  document.dataSources = [];
  document.actionTypes = [
    {
      apiName: 'SeedRecord',
      description: 'Fixture action creating a record in Scenario',
      parameters: {
        type: 'object',
        properties: { id: { type: 'string' }, name: { type: 'string' } },
        required: ['id', 'name'],
        additionalProperties: false,
      },
      objectParameters: {},
      submissionCriteria: [],
      result: { type: targetType, id: { parameter: 'id' } },
      rules: [{ op: 'createObject', object: { type: targetType, id: { parameter: 'id' } }, properties: { id: { parameter: 'id' }, name: { parameter: 'name' } } }],
    },
    {
      apiName: 'StageEdit',
      description: 'Stage consultation edit in Scenario only',
      parameters: {
        type: 'object',
        properties: { object: objectParameter, revision: { type: 'integer' }, nextName: { type: 'string' } },
        required: ['object', 'revision'],
        additionalProperties: false,
      },
      objectParameters: { object: targetType },
      submissionCriteria: [],
      result: { type: targetType, id: { parameter: 'object', path: ['id'] } },
      rules: [
        {
          op: 'editObject',
          object: { parameter: 'object' },
          expectedRevision: { parameter: 'revision' },
          properties: { name: { literal: 'isolated edit' } },
        },
      ],
    },
    {
      apiName: 'MergeEdit',
      description: 'Merge scenario (MUST NEVER be called during trial)',
      parameters: {
        type: 'object',
        properties: { object: objectParameter, revision: { type: 'integer' }, scenarioId: { type: 'string' } },
        required: ['object', 'revision', 'scenarioId'],
        additionalProperties: false,
      },
      objectParameters: { object: targetType },
      submissionCriteria: [],
      result: { type: targetType, id: { parameter: 'object', path: ['id'] } },
      rules: [
        {
          op: 'applyScenario',
          scenario: { parameter: 'scenarioId' },
          expectedRevision: { parameter: 'revision' },
          objectTypes: [targetType],
          linkTypes: [],
        },
      ],
    },
  ];

  const capabilities = {
    ...assembleRuntime(
      f.db,
      document.functionTypes,
      new Map<string, FunctionHandler>([
        [
          'ValidateEdit',
          async (input, context) => {
            assert.ok(context.objects.model.scenario, 'ValidateEdit must run inside isolated Scenario');
            const obj = await context.objects.read(input.object as ReturnType<typeof ref>);
            return obj.properties.name === 'isolated edit';
          },
        ],
        [
          'ScoreEditNumeric',
          async (input, context) => {
            assert.ok(context.objects.model.scenario, 'ScoreEditNumeric must run inside isolated Scenario');
            const obj = await context.objects.read(input.object as ReturnType<typeof ref>);
            return obj.properties.name === 'isolated edit' ? 0.95 : 0.1;
          },
        ],
        [
          'ScoreEditStruct',
          async (input, context) => {
            assert.ok(context.objects.model.scenario, 'ScoreEditStruct must run inside isolated Scenario');
            const obj = await context.objects.read(input.object as ReturnType<typeof ref>);
            const ok = obj.properties.name === 'isolated edit';
            return { passed: ok, score: ok ? 1.0 : 0.0, observedName: obj.properties.name };
          },
        ],
      ]),
    ),
    projectTaskResult: (result: unknown) => result,
  };

  const parsed = ontologySchema.safeParse(document);
  assert.ok(parsed.success, JSON.stringify(parsed.error?.issues));
  const model = await f.metadata.publish(document, capabilities, f.publisher);

  const ownerGrants = [...businessGrants(model), { resource: document.id, permission: 'manage_definition' as const }];
  await setGrants(f.db, principal.owner, ownerGrants);
  // Editor without manage_definition (can edit/trial, CANNOT publish workflow candidates).
  await setGrants(f.db, 'editor-only', businessGrants(model));
  // Plain viewer (view_definition + read only, no edit_definition, no workflow:trial scope).
  await setGrants(f.db, 'plain-viewer', [{ resource: document.id, permission: 'view_definition' }]);
  // Dedicated trial-scoped runner without edit_definition.
  await setGrants(f.db, 'trial-runner', [
    { resource: document.id, permission: 'view_definition' },
    { resource: `${document.id}/object/${targetType}`, permission: 'view_objects' },
    { resource: `${document.id}/action/StageEdit`, permission: 'apply_action' },
    { resource: `${document.id}/action/SeedRecord`, permission: 'apply_action' },
    { resource: `${document.id}/action/MergeEdit`, permission: 'apply_action' },
    { resource: `${document.id}/function/ValidateEdit`, permission: 'execute_function' },
    { resource: `${document.id}/function/ScoreEditNumeric`, permission: 'execute_function' },
    { resource: `${document.id}/function/ScoreEditStruct`, permission: 'execute_function' },
  ]);
  // Separate tenant owner for RLS isolation check.
  await setGrants(f.db, 'other-owner', ownerGrants);
  // Grant compartment marking clearance matching TestRecord.classification to cleared owners (never to plain-viewer).
  for (const clearedSubject of [principal.owner, 'trial-runner', 'other-owner']) {
    await f.db.query(
      `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
       VALUES ($1, 'marking', $2) ON CONFLICT DO NOTHING`,
      [clearedSubject, ownerClassification.compartments[0]],
    );
  }

  const grantClearance = (
    m: WorkflowLlm['model'],
    active = true,
    owner = principal.owner,
    clearance: { sensitivity: 'INTERNAL' | 'CONFIDENTIAL'; compartments: string[] } = {
      sensitivity: ownerClassification.sensitivity,
      compartments: [...ownerClassification.compartments],
    },
  ) => setModelClearance(f.db, { owner, provider: m.provider, model: m.name, active, clearance });

  return { ...f, document, model, capabilities, grantClearance };
}

function createSyntheticTrialDriver(options?: {
  beforeSend?: (cfg: WorkflowLlmDriverConfiguration) => Promise<void>;
}) {
  const calls: Array<{ configuration: WorkflowLlmDriverConfiguration; prompt: string }> = [];
  const driver: WorkflowLlmDriver = {
    model: baselineModel.name,
    provider: baselineModel.provider,
    supportedModels: [baselineModel, candidateModel, unclearedModel],
    async run() {
      throw new Error('Legacy run() should not be invoked for configured workflow trials');
    },
    async runConfigured(prompt, tools, _signal, configuration, authorizeSend) {
      calls.push({ configuration, prompt });
      assert.deepEqual([...tools.keys()].sort(), ['apply_action', 'evaluate_function', 'submit_workflow_proposal']);
      await options?.beforeSend?.(configuration);
      await authorizeSend();
      const context = JSON.parse(prompt.split('\n').at(-1)!) as {
        ontology: { objects: { apiName: string }[]; actions: { apiName: string }[] };
        scenarioId: string;
        object: { type: string; id: string };
        revision: number;
      };
      assert.ok(context.ontology.objects.some(type => type.apiName === context.object.type));
      assert.deepEqual(context.ontology.actions.map(action => action.apiName), ['StageEdit']);
      await tools.get('apply_action')!.invoke({
        action: 'StageEdit',
        scenarioId: context.scenarioId,
        input: { object: context.object, revision: context.revision },
      });
      const valid = await tools.get('evaluate_function')!.invoke({
        function: 'ValidateEdit',
        scenarioId: context.scenarioId,
        input: { object: context.object },
      });
      assert.equal(valid, true);
      await tools.get('submit_workflow_proposal')!.invoke({});
      const isFast = configuration.model.name === candidateModel.name;
      return {
        usage: {
          inputTokens: isFast ? 120 : 200,
          outputTokens: isFast ? 40 : 80,
          totalTokens: isFast ? 160 : 280,
          costUsd: isFast ? 0.0012 : 0.003,
          turns: 1,
        },
      };
    },
  };
  return { driver, calls };
}

async function startGateway(
  t: TestContext,
  f: Awaited<ReturnType<typeof setupEvolveInstallation>>,
  options?: {
    db?: Database;
    driver?: WorkflowLlmDriver;
    modelEgress?: ModelEgressGateway;
    aiFde?: import('../apps/gateway/workbench-aifde-proxy.js').WorkbenchAiFdeProxyOptions;
    mcpProfile?: 'agent-core' | 'admin';
    extraTokens?: Record<string, { owner: string; scopes: string[] }>;
  },
) {
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: token,
  });
  const host = createHostApp(
    config,
    options?.db ?? f.db,
    f.capabilities,
    f.model.document.id,
    async credential => {
      if (credential === token) return { ...principal, subject: 'test-operator' };
      if (credential === 'editor-token') return { ...principal, owner: 'editor-only' };
      if (credential === 'viewer-token') return { ...principal, owner: 'plain-viewer' };
      if (credential === 'trial-runner-token') {
        return { owner: 'trial-runner', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write', 'workflow:trial'] };
      }
      if (credential === 'other-owner-token') return { ...principal, owner: 'other-owner' };
      if (options?.extraTokens && Object.hasOwn(options.extraTokens, credential)) {
        return options.extraTokens[credential]!;
      }
      throw new Error('Unknown token');
    },
    undefined,
    {
      licenseGate: false,
      warmKernel: false,
      workflowLlmDriver: options?.driver,
      modelEgress: options?.modelEgress,
      aiFde: options?.aiFde,
    },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const callService = async <T = any>(operation: string, input: unknown, expected = 200, cred = token): Promise<T> => {
    const res = await fetch(`${origin}/ontology/services/${operation}`, {
      method: 'POST',
      headers: { authorization: `Bearer ${cred}`, 'content-type': 'application/json' },
      body: JSON.stringify(input),
    });
    const data = await res.json();
    assert.equal(res.status, expected, `${operation} -> ${JSON.stringify(data)}`);
    return data as T;
  };

  const callMcp = async <T = any>(method: string, params: Record<string, unknown> = {}, cred = token): Promise<T> => {
    const res = await fetch(`${origin}/mcp/${options?.mcpProfile ?? 'admin'}`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${cred}`,
        'content-type': 'application/json',
        accept: 'application/json, text/event-stream',
      },
      body: JSON.stringify({ jsonrpc: '2.0', id: randomUUID(), method, params }),
    });
    assert.equal(res.status, 200);
    const body = (await res.json()) as { result?: T; error?: unknown };
    assert.equal(body.error, undefined, JSON.stringify(body.error));
    return body.result as T;
  };

  const callMcpTool = async <T = any>(name: string, args: Record<string, unknown>, cred = token): Promise<{ isError?: boolean; data: T }> => {
    const res = await callMcp<{ isError?: boolean; content: Array<{ text: string }> }>(
      'tools/call',
      { name, arguments: args },
      cred,
    );
    const rawText = res.content[0]?.text ?? '{}';
    let parsed: unknown;
    try {
      parsed = JSON.parse(rawText);
    } catch {
      parsed = { message: rawText };
    }
    return { isError: res.isError, data: parsed as T };
  };

  return { origin, callService, callMcp, callMcpTool };
}

test('agent-core returns the matching model clearance to an ontology:read client', async t => {
  setPublishedMode(t);
  const f = await setupEvolveInstallation(t);
  const clearance = { sensitivity: 'CONFIDENTIAL' as const, compartments: ['evolve-suite'] };
  await f.grantClearance(baselineModel, true, principal.owner, clearance);
  const gw = await startGateway(t, f, {
    mcpProfile: 'agent-core', extraTokens: { reader: { owner: principal.owner, scopes: ['ontology:read'] } },
  });
  const request = { provider: baselineModel.provider, model: baselineModel.name };
  const result = await gw.callMcpTool('ontology_check_model_clearance', request, 'reader');
  assert.equal(result.isError, undefined);
  assert.equal(result.data.cleared, true);
  const match = result.data.clearedModels.find((item: typeof request) =>
    item.provider === request.provider && item.model === request.model);
  assert.deepEqual(match?.clearance, clearance);
});

test('check_model_clearance & list_cleared_models fail closed across HTTP and MCP and keep publish_workflow_candidate httpOnly', async t => {
  setPublishedMode(t);
  const f = await setupEvolveInstallation(t);
  const { driver } = createSyntheticTrialDriver();

  // Grant baseline (sufficient classification), candidate (insufficient classification), unsupported (sufficient classification).
  await f.grantClearance(baselineModel, true, principal.owner, {
    sensitivity: 'CONFIDENTIAL',
    compartments: ['evolve-suite'],
  });
  await f.grantClearance(candidateModel, true, principal.owner, {
    sensitivity: 'INTERNAL',
    compartments: [],
  });
  await f.grantClearance(unsupportedModel, true, principal.owner, {
    sensitivity: 'CONFIDENTIAL',
    compartments: ['evolve-suite'],
  });

  const gw = await startGateway(t, f, { driver });

  // 1. Cleared + driverSupported -> allowed: true
  const ok = await gw.callService('check_model_clearance', {
    provider: baselineModel.provider,
    model: baselineModel.name,
    targetType,
  });
  assert.equal(ok.cleared, true);
  assert.equal(ok.driverSupported, true);
  assert.equal(ok.allowed, true);
  assert.equal(ok.reason, null);
  assert.deepEqual(ok.allowedModels, [{ provider: baselineModel.provider, model: baselineModel.name }]);

  // 2. Insufficient classification -> cleared: false, allowed: false, reason: model_clearance_denied
  const lowClass = await gw.callService('check_model_clearance', {
    provider: candidateModel.provider,
    model: candidateModel.name,
    targetType,
  });
  assert.equal(lowClass.cleared, false);
  assert.equal(lowClass.driverSupported, true);
  assert.equal(lowClass.allowed, false);
  assert.equal(lowClass.reason, 'model_clearance_denied');

  // 3. Cleared but unsupported by installed driver -> cleared: true, driverSupported: false, allowed: false
  const unsup = await gw.callService('check_model_clearance', {
    provider: unsupportedModel.provider,
    model: unsupportedModel.name,
    targetType,
  });
  assert.equal(unsup.cleared, true);
  assert.equal(unsup.driverSupported, false);
  assert.equal(unsup.allowed, false);
  assert.equal(unsup.reason, 'model_unsupported');

  // 4. Unknown / uncleared model -> fail closed
  const unk = await gw.callService('check_model_clearance', {
    provider: unclearedModel.provider,
    model: unclearedModel.name,
    targetType,
  });
  assert.equal(unk.cleared, false);
  assert.equal(unk.allowed, false);
  assert.equal(unk.reason, 'model_clearance_denied');

  // 5. MCP tools exposure & parity check
  const listed = await gw.callMcp<{ tools: Array<{ name: string }> }>('tools/list');
  const toolNames = new Set(listed.tools.map(tool => tool.name));
  assert.ok(toolNames.has('ontology_check_model_clearance'));
  assert.ok(toolNames.has('ontology_list_cleared_models'));
  assert.ok(toolNames.has('ontology_trial_workflow_step'));
  assert.ok(toolNames.has('ontology_get_trial_workflow_receipt'));
  assert.ok(toolNames.has('ontology_list_trial_workflow_receipts'));
  assert.ok(toolNames.has('ontology_inspect_workflow_revisions'));
  assert.ok(toolNames.has('ontology_create_workflow_candidate_revision'));
  // Defense-in-depth: MCP agents must NEVER be able to self-publish candidates directly!
  assert.equal(toolNames.has('ontology_publish_workflow_candidate'), false);

  const mcpCheck = await gw.callMcpTool('ontology_check_model_clearance', {
    provider: baselineModel.provider,
    model: baselineModel.name,
    targetType,
  });
  assert.equal(mcpCheck.isError, undefined);
  assert.equal(mcpCheck.data.allowed, true);

  const mcpList = await gw.callMcpTool('ontology_list_cleared_models', { targetType });
  assert.equal(mcpList.isError, undefined);
  assert.equal(mcpList.data.driverConfigured, true);
  assert.deepEqual(mcpList.data.allowedModels, [{ provider: baselineModel.provider, model: baselineModel.name }]);

  // 6. No driver configured -> fails closed with reason: driver_unavailable
  const noDriverGw = await startGateway(t, f, { driver: undefined });
  const noDriverRes = await noDriverGw.callService('check_model_clearance', {
    provider: baselineModel.provider,
    model: baselineModel.name,
    targetType,
  });
  assert.equal(noDriverRes.cleared, true);
  assert.equal(noDriverRes.driverSupported, false);
  assert.equal(noDriverRes.allowed, false);
  assert.equal(noDriverRes.reason, 'driver_unavailable');
});

test('trial_workflow_step runs real cognitive step in isolated trial Scenarios with evalFunctions, JCS receipt, RLS isolation, and explicit egress/budget blocks', async t => {
  setPublishedMode(t);
  const f = await setupEvolveInstallation(t);
  await f.grantClearance(baselineModel, true);
  await f.grantClearance(candidateModel, true);
  await f.grantClearance(baselineModel, true, 'trial-runner');
  await f.grantClearance(candidateModel, true, 'trial-runner');

  let revokeMidTrial = false;
  const { driver, calls } = createSyntheticTrialDriver({
    beforeSend: async cfg => {
      if (revokeMidTrial && cfg.model.name === candidateModel.name) {
        await f.grantClearance(candidateModel, false);
      }
    },
  });
  const gw = await startGateway(t, f, { driver });

  const saved = await gw.callService<{ id: string; revision: number }>('save_workflow', workflowBody(baselineLlm));
  await gw.callService('publish_workflow', { id: saved.id, revision: saved.revision, targetType });

  // 1. Unauthorized plain viewer -> 403
  await gw.callService(
    'trial_workflow_step',
    {
      workflowId: saved.id,
      baseRevision: 1,
      cases: [{ name: 'c1', fixtureEdits: [{ op: 'create', object: ref('r1'), properties: { id: 'r1', name: 'seed' } }] }],
    },
    403,
    'viewer-token',
  );

  // 2. Full production-faithful trial over MCP with BOTH fixtureActions AND trial-only fixtureEdits + evalFunctions + assertions
  const mcpTrial = await gw.callMcpTool('ontology_trial_workflow_step', {
    workflowId: saved.id,
    baseRevision: 1,
    variants: [
      {
        name: 'fast_candidate',
        llm: { model: candidateModel, systemPrompt: candidateLlm.systemPrompt },
      },
      {
        name: 'uncleared_candidate',
        llm: { model: unclearedModel, systemPrompt: 'Should be blocked by clearance.' },
      },
      {
        name: 'unsupported_candidate',
        llm: { model: unsupportedModel, systemPrompt: 'Should be blocked by driver.' },
      },
    ],
    cases: [
      {
        name: 'fixture_action_case',
        fixtureActions: [{ name: 'seed', action: 'SeedRecord', input: { id: 'fa-1', name: 'initial-from-action' }, as: 'rec' }],
        inputs: { object: { $ref: 'rec' } },
        evalFunctions: [{ functionName: 'ScoreEditNumeric' }, { functionName: 'ScoreEditStruct' }],
        assertions: [
          { kind: 'validation_passed', expected: true },
          { kind: 'object_property', property: 'name', equals: 'isolated edit' },
          { kind: 'tool_called', tool: 'apply_action', action: 'StageEdit', minCalls: 1 },
          { kind: 'scenario_has_edits', expected: true },
        ],
      },
      {
        name: 'fixture_edit_case',
        fixtureEdits: [{ op: 'create', object: ref('fe-1'), properties: { id: 'fe-1', name: 'initial-from-edit' } }],
        object: ref('fe-1'),
        evalFunctions: [{ functionName: 'ScoreEditNumeric' }],
        assertions: [{ kind: 'validation_passed', expected: true }],
      },
    ],
    budget: { maxCalls: 20, maxCostUsd: 5, maxConcurrency: 2 },
  });
  assert.equal(mcpTrial.isError, undefined, JSON.stringify(mcpTrial.data));
  const receipt = mcpTrial.data;

  // Baseline MUST always be included first!
  assert.equal(receipt.version, 'mdn-workflow-trial-receipt-v1');
  assert.equal(receipt.digestAlgorithm, 'mdn-jcs-v1');
  assert.equal(receipt.status, 'partial_blocked');
  assert.equal(receipt.variants.length, 4);
  assert.equal(receipt.variants[0].name, 'baseline');
  assert.equal(receipt.variants[0].isBaseline, true);
  assert.equal(receipt.variants[0].validationPassRate, 1);
  assert.equal(receipt.variants[1].name, 'fast_candidate');
  assert.equal(receipt.variants[1].validationPassRate, 1);
  assert.equal(receipt.variants[1].meanEvalScore, 0.9667); // avg(0.95, 1.0, 0.95)
  assert.ok(receipt.variants[1].totalCostUsd < receipt.variants[0].totalCostUsd);

  // Blocked cases are counted explicitly and NEVER dropped (2 cases * 4 variants = 8 total cells)!
  assert.equal(receipt.results.length, 8);
  assert.equal(receipt.blockedCounts.total, 4);
  assert.equal(receipt.blockedCounts.clearance, 4); // both uncleared & unsupported had no clearance for unsupportedModel
  assert.ok(calls.length === 4, `Expected 4 real driver invocations (2 cases * 2 allowed variants), got ${calls.length}`);

  // Verify JCS receiptDigest independently!
  const recomputedReceiptDigest = jcsDigest({
    version: 'mdn-workflow-trial-receipt-v1',
    receiptId: receipt.receiptId,
    ontology: receipt.ontology,
    release: receipt.release,
    workflowId: receipt.workflowId,
    baseRevision: receipt.baseRevision,
    inputDigest: receipt.inputDigest,
    resultDigest: receipt.resultDigest,
  });
  assert.equal(receipt.receiptDigest, recomputedReceiptDigest);

  // Verify zero live mutations & zero stray open trial Scenarios!
  const access = await Access.load(f.db, principal);
  const liveObjects = await new Objects(f.db, f.model, access).query({ type: targetType, limit: 50 });
  assert.equal(liveObjects.items.length, 0, 'Trial fixtureActions/fixtureEdits/StageEdit MUST NOT mutate live objects');
  const openScenarios = (await f.db.query(`SELECT count(*)::int AS cnt FROM ${f.db.schema}.scenarios WHERE state='open'`)).rows[0]!.cnt;
  assert.equal(openScenarios, 0, 'Temporary trial Scenarios MUST be cleaned up after trial');

  // Verify durable receipt retrieval & cross-owner RLS isolation!
  const fetched = await gw.callMcpTool('ontology_get_trial_workflow_receipt', { receiptId: receipt.receiptId });
  assert.equal(fetched.isError, undefined);
  assert.deepEqual(fetched.data, receipt);
  await gw.callService('get_trial_workflow_receipt', { receiptId: receipt.receiptId }, 404, 'other-owner-token');

  const listedReceipts = await gw.callMcpTool('ontology_list_trial_workflow_receipts', { workflowId: saved.id });
  assert.equal(listedReceipts.isError, undefined);
  assert.equal(listedReceipts.data.items.length, 1);
  assert.equal(listedReceipts.data.items[0].receiptId, receipt.receiptId);

  // 3. Test budget exhaustion explicitly counts blocked cells (never silently drops)!
  const budgetReceipt = await gw.callService('trial_workflow_step', {
    workflowId: saved.id,
    baseRevision: 1,
    variants: [{ name: 'fast_candidate', llm: { model: candidateModel, systemPrompt: candidateLlm.systemPrompt } }],
    cases: [
      { name: 'c1', fixtureEdits: [{ op: 'create', object: ref('b1'), properties: { id: 'b1', name: 'seed' } }] },
    ],
    budget: { maxCalls: 1, maxConcurrency: 1 },
  });
  assert.equal(budgetReceipt.results.length, 2);
  assert.equal(budgetReceipt.budget.exhausted, true);
  assert.equal(budgetReceipt.blockedCounts.budget, 1);
  assert.equal(budgetReceipt.results[1].status, 'blocked');
  assert.equal(budgetReceipt.results[1].blockedReason, 'budget_calls_exceeded');

  // 4. Test mid-trial egress revocation fails closed and records egress_policy_denied!
  revokeMidTrial = true;
  const revokedReceipt = await gw.callService('trial_workflow_step', {
    workflowId: saved.id,
    baseRevision: 1,
    variants: [{ name: 'fast_candidate', llm: { model: candidateModel, systemPrompt: candidateLlm.systemPrompt } }],
    cases: [
      { name: 'c1', fixtureEdits: [{ op: 'create', object: ref('e1'), properties: { id: 'e1', name: 'seed' } }] },
    ],
    budget: { maxConcurrency: 1 },
  });
  revokeMidTrial = false;
  const candCell = revokedReceipt.results.find((r: any) => r.variantName === 'fast_candidate');
  assert.equal(candCell.status, 'blocked');
  assert.equal(candCell.blockedReason, 'egress_policy_denied');
  assert.equal(revokedReceipt.blockedCounts.egress, 1);
});

test('trial input classification joins the object label over MCP and survives pre-send reauthorization', async t => {
  setPublishedMode(t);
  const f = await setupEvolveInstallation(t);
  await f.grantClearance(baselineModel);
  await f.grantClearance(candidateModel, true, principal.owner, { sensitivity: 'INTERNAL', compartments: [] });
  const { driver, calls } = createSyntheticTrialDriver({
    beforeSend: async () => { await f.grantClearance(baselineModel); },
  });
  const gw = await startGateway(t, f, { driver });
  const saved = await gw.callService('save_workflow', workflowBody());
  await gw.callService('publish_workflow', { id: saved.id, revision: saved.revision, targetType });
  const request = {
    workflowId: saved.id, baseRevision: saved.revision,
    cases: [{ name: 'sample', inputs: { text: 'trial note' },
      fixtureEdits: [{ op: 'create', object: ref('sample'), properties: { id: 'sample', name: 'seed' } }] }],
  };
  const trial = await gw.callMcpTool('ontology_trial_workflow_step', {
    ...request, classification: { sensitivity: 'PUBLIC' }, variants: [{ name: 'low', llm: candidateLlm }],
  });
  assert.equal(trial.isError, undefined, JSON.stringify(trial.data));
  assert.deepEqual(trial.data.classification, ownerClassification);
  assert.equal(trial.data.results[0].status, 'completed');
  assert.equal(trial.data.results[1].blockedReason, 'model_clearance_denied');
  assert.equal(calls.length, 1);

  // The driver now loses only the input compartment, while retaining the object's clearance.
  await f.db.query(`INSERT INTO ${f.db.schema}.security_memberships VALUES ($1,'marking','trial')`, [principal.owner]);
  const joined = { sensitivity: 'CONFIDENTIAL' as const, compartments: ['evolve-suite', 'trial'] };
  await f.grantClearance(baselineModel, true, principal.owner, joined);
  const blocked = await gw.callService('trial_workflow_step', {
    ...request, classification: { sensitivity: 'INTERNAL', compartments: ['trial'] },
  });
  assert.equal(calls.length, 2);
  assert.equal(blocked.results[0].blockedReason, 'model_clearance_denied');
  assert.deepEqual(blocked.results[0].toolTrace, []);
  assert.deepEqual(blocked.classification, joined);
});

test('trial input classification also gates a step using the default driver', async t => {
  setPublishedMode(t);
  const f = await setupEvolveInstallation(t);
  await f.grantClearance(baselineModel);
  const { driver } = createSyntheticTrialDriver();
  const run = t.mock.method(driver, 'run');
  const gw = await startGateway(t, f, { driver });
  const body = workflowBody();
  const saved = await gw.callService('save_workflow', { ...body, proposal: { ...body.proposal, llm: undefined } });
  const trial = await gw.callService('trial_workflow_step', {
    workflowId: saved.id, baseRevision: saved.revision, classification: { sensitivity: 'RESTRICTED' },
    cases: [{ name: 'sample', object: ref('sample') }],
  });
  assert.equal(trial.results[0].blockedReason, 'model_clearance_denied');
  assert.equal(trial.results[0].trialScenarioId, null);
  assert.equal(run.mock.callCount(), 0);
});

test('a PUBLIC input label preserves the default driver denial and the challenger budget', async t => {
  setPublishedMode(t);
  const f = await setupEvolveInstallation(t);
  await f.grantClearance(candidateModel);
  const { driver, calls } = createSyntheticTrialDriver();
  const gw = await startGateway(t, f, { driver });
  const body = workflowBody();
  const saved = await gw.callService('save_workflow', { ...body, proposal: { ...body.proposal, llm: undefined } });
  const request = {
    workflowId: saved.id, baseRevision: saved.revision,
    cases: [{ name: 'sample', fixtureEdits: [{ op: 'create', object: ref('sample'), properties: { id: 'sample', name: 'seed' } }] }],
    variants: [{ name: 'cleared', llm: candidateLlm }],
    budget: { maxCalls: 1, maxConcurrency: 1 },
  };
  const run = async (changes = {}) => {
    const receipt = await gw.callService('trial_workflow_step', { ...request, ...changes });
    return {
      status: receipt.status, callsUsed: receipt.budget.callsUsed, blockedCounts: receipt.blockedCounts,
      cells: receipt.results.map(({ status, blockedReason }: { status: string; blockedReason: string | null }) => [status, blockedReason]),
    };
  };
  const unlabelled = await run();
  assert.equal(unlabelled.callsUsed, 1);
  assert.deepEqual(unlabelled.cells, [['blocked', 'egress_policy_denied'], ['blocked', 'budget_calls_exceeded']]);
  assert.deepEqual(await run({ classification: { sensitivity: 'PUBLIC' } }), unlabelled);
  assert.equal(calls.length, 0);
});

test('workflow_revision candidate creation, draft isolation, four-eyes gateway apply, stale_base fail-closed, and durable outbox', async t => {
  setPublishedMode(t);
  const f = await setupEvolveInstallation(t);
  await f.grantClearance(baselineModel, true);
  await f.grantClearance(candidateModel, true);
  const { driver } = createSyntheticTrialDriver();

  // Stub upstream MDN-Agents server recording proposals, apply-receipts, and evolve fleet proxy calls.
  const proposals = new Map<string, Record<string, unknown>>();
  const recordedReceipts: Array<{ proposalId: string; body: Record<string, unknown> }> = [];
  const evolveRequests: Array<{ method: string; url: string; body: unknown; auth?: string }> = [];
  const upstreamServer = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk);
    const rawBody = Buffer.concat(chunks).toString('utf8');
    const jsonBody = rawBody ? JSON.parse(rawBody) : undefined;
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const send = (status: number, data: unknown) => {
      res.writeHead(status, { 'content-type': 'application/json' });
      res.end(JSON.stringify(data));
    };

    if (req.method === 'GET' && url.pathname === '/healthz') return send(200, { status: 'ok' });
    if (req.method === 'GET' && url.pathname === '/api/providers') return send(200, [{ id: 'p1' }]);
    if (req.method === 'GET' && url.pathname === '/api/fde/modes') return send(200, { modes: [...AIFDE_MODES] });
    if (req.method === 'POST' && url.pathname === '/api/sessions') {
      evolveRequests.push({ method: 'POST', url: url.pathname, body: jsonBody, auth: req.headers.authorization });
      return send(200, { id: 'sess-evolve-1', created_by: 'test-operator', mode: jsonBody?.mode ?? 'evolve', status: 'active' });
    }
    if (
      url.pathname.startsWith('/api/evolve/') ||
      url.pathname === '/api/eval/datasets' ||
      url.pathname === '/api/workflow-packs/installations'
    ) {
      evolveRequests.push({ method: req.method ?? 'GET', url: url.pathname + url.search, body: jsonBody, auth: req.headers.authorization });
      if (url.pathname === '/api/workflow-packs/installations') {
        return send(200, [
          { id: 'inst-archived', pack_id: 'aip-evolve', status: 'archived' },
          { id: 'inst-active', pack_id: 'aip-evolve', status: 'active' },
        ]);
      }
      if (url.pathname === '/api/eval/datasets') return send(200, { items: [{ id: 'ds-1', name: 'Consultation Eval' }] });
      if (url.pathname === '/api/evolve/runs/preview-brief') return send(200, { brief: 'Generated upstream brief' });
      return send(200, { id: 'run-1', status: 'running', nodes: [], insights: [], artifacts: [] });
    }
    const reviewMatch = /^\/api\/fde\/proposals\/([^/]+)\/(approve|reject)$/.exec(url.pathname);
    if (req.method === 'POST' && reviewMatch) {
      const [, pid, action] = reviewMatch;
      evolveRequests.push({ method: 'POST', url: url.pathname, body: jsonBody, auth: req.headers.authorization });
      const p = proposals.get(pid!);
      if (!p) return send(404, { error: 'not found' });
      if (action === 'reject' && (!jsonBody || typeof jsonBody.reason !== 'string' || !jsonBody.reason.trim())) {
        return send(400, { error: 'reason is required' });
      }
      p.status = action === 'approve' ? 'approved' : 'rejected';
      return send(200, p);
    }
    const propMatch = /^\/api\/fde\/proposals\/([^/]+)$/.exec(url.pathname);
    if (req.method === 'GET' && propMatch) {
      const p = proposals.get(propMatch[1]!);
      return p ? send(200, p) : send(404, { error: 'not found' });
    }
    const receiptMatch = /^\/api\/fde\/proposals\/([^/]+)\/apply-receipt$/.exec(url.pathname);
    if (req.method === 'POST' && receiptMatch) {
      recordedReceipts.push({ proposalId: receiptMatch[1]!, body: jsonBody });
      const p = proposals.get(receiptMatch[1]!);
      if (p) {
        const expectedDigest = String(jsonBody?.expected_artifact_digest ?? p.artifact_digest ?? '');
        const deferred = p._deferVerification === true && jsonBody?.outcome === 'applied';
        const execReceipt = {
          ...jsonBody,
          digest_verified: expectedDigest === p.artifact_digest,
          artifact_digest: p.artifact_digest,
          expected_artifact_digest: expectedDigest,
          ...(deferred ? { verification_status: 'awaiting_verification', verified_by_readback: false } : {}),
        };
        p.status = deferred
          ? 'awaiting_verification'
          : jsonBody?.outcome === 'applied'
            ? 'applied'
            : 'execution_failed';
        p.execution_receipt = execReceipt;
        return send(200, p);
      }
      return send(404, { error: 'not found' });
    }
    const verifyApplyMatch = /^\/api\/fde\/proposals\/([^/]+)\/verify-apply$/.exec(url.pathname);
    if (req.method === 'POST' && verifyApplyMatch) {
      evolveRequests.push({ method: 'POST', url: url.pathname, body: jsonBody, auth: req.headers.authorization });
      const p = proposals.get(verifyApplyMatch[1]!);
      if (!p) return send(404, { error: 'not found' });
      const expectedDigest = jsonBody?.expected_artifact_digest;
      if (typeof expectedDigest === 'string' && expectedDigest !== p.artifact_digest) {
        return send(409, { error: 'artifact_digest_mismatch' });
      }
      p.status = 'applied';
      p.execution_receipt = {
        ...((p.execution_receipt as Record<string, unknown> | undefined) ?? {}),
        verification_status: 'verified',
        verified_by_readback: true,
      };
      return send(200, p);
    }
    return send(404, { error: 'unhandled ' + url.pathname });
  });
  upstreamServer.listen(0, '127.0.0.1');
  await once(upstreamServer, 'listening');
  t.after(() => new Promise<void>(resolve => upstreamServer.close(() => resolve())));
  const upstreamUrl = `http://127.0.0.1:${(upstreamServer.address() as AddressInfo).port}`;

  const outbox = new InMemoryAiFdeApplyOutboxStore();
  const gw = await startGateway(t, f, {
    driver,
    aiFde: {
      baseUrl: upstreamUrl,
      token: 'upstream-op-token',
      reviewerToken: 'upstream-rev-token',
      defaultMcpServerId: 'mcp-foundry-1',
      defaultOntology: f.model.document.id,
      outboxStore: outbox,
      outboxReconcileIntervalMs: 0,
    },
  });

  // 1. Check modes include `evolve` (8 modes total) and Evolve Fleet proxy routes forward cleanly.
  const modesRes = await fetch(`${gw.origin}/workbench/aifde/modes`, {
    headers: { authorization: `Bearer ${token}` },
  });
  assert.equal(modesRes.status, 200);
  const modesPayload = (await modesRes.json()) as { modes: Array<{ id: string }> };
  assert.equal(modesPayload.modes.length, 8);
  assert.ok(modesPayload.modes.some(m => m.id === 'evolve'));

  const previewRes = await fetch(`${gw.origin}/workbench/aifde/evolve/runs/preview-brief`, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: JSON.stringify({ target: { workflow_id: randomUUID(), base_revision: '1' } }),
  });
  assert.equal(previewRes.status, 200);
  assert.equal((evolveRequests[0]!.body as { target: { mcp_server_id: string } }).target.mcp_server_id, 'mcp-foundry-1');

  // 1b. Regression: `mode: 'evolve'` MUST pass aifdeModeSchema validation on session creation!
  const evolveSessRes = await fetch(`${gw.origin}/workbench/aifde/sessions`, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: JSON.stringify({ mode: 'evolve', title: 'AIP Evolve Session' }),
  });
  assert.equal(evolveSessRes.status, 200, 'mode: evolve must be accepted by aifdeModeSchema');
  const evolveSessBody = (await evolveSessRes.json()) as { id: string; mode: string };
  assert.equal(evolveSessBody.mode, 'evolve');

  // 1c. Regression: GET /workbench/aifde/packs MUST forward to /api/workflow-packs/installations!
  const packsRes = await fetch(`${gw.origin}/workbench/aifde/packs`, {
    headers: { authorization: `Bearer ${token}` },
  });
  assert.equal(packsRes.status, 200);
  const packsBody = (await packsRes.json()) as Array<{ pack_id: string; status: string }>;
  assert.ok(packsBody.some(p => p.pack_id === 'aip-evolve' && p.status === 'active'));
  assert.ok(evolveRequests.some(r => r.url === '/api/workflow-packs/installations'));

  // 1d. Regression: X-Reviewer-Authorization + Reject `{ reason }` pass through cleanly under four-eyes!
  proposals.set('prop-wf-reject-test', {
    id: 'prop-wf-reject-test',
    status: 'awaiting_human_approval',
    created_by: principal.owner,
    viewer_can_approve: false,
    artifact: { kind: 'workflow_revision', target_ontology: f.model.document.id },
  });
  const rejectRes = await fetch(`${gw.origin}/workbench/aifde/proposals/prop-wf-reject-test/reject`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${token}`,
      'x-reviewer-authorization': 'Bearer distinct-reviewer-token',
      'content-type': 'application/json',
    },
    body: JSON.stringify({ reason: 'Candidate regression on edge case' }),
  });
  assert.equal(rejectRes.status, 200);
  const rejectUpstream = evolveRequests.find(r => r.url === '/api/fde/proposals/prop-wf-reject-test/reject');
  assert.ok(rejectUpstream);
  assert.equal(rejectUpstream.auth, 'Bearer distinct-reviewer-token');
  assert.deepEqual(rejectUpstream.body, { reason: 'Candidate regression on edge case' });

  // 2. Save & publish workflow rev 1, then edit human draft to rev 2 (NOT published yet).
  const wf = await gw.callService<{ id: string; revision: number }>('save_workflow', workflowBody(baselineLlm));
  await gw.callService('publish_workflow', { id: wf.id, revision: 1, targetType });
  await gw.callService('save_workflow', {
    ...workflowBody(baselineLlm, 'Human draft goal edit in progress.'),
    id: wf.id,
    revision: 1,
  });

  // 3. Create immutable evolve_candidate revision against published baseRevision=1 without clobbering human draft (rev 2)!
  const candidate = await gw.callMcpTool('ontology_create_workflow_candidate_revision', {
    workflowId: wf.id,
    baseRevision: 1,
    candidateStepConfig: {
      stepId: 'ProposeConsultationEdit',
      llm: { model: candidateModel, systemPrompt: candidateLlm.systemPrompt, noToolReminder: candidateLlm.noToolReminder },
    },
    sourceRef: 'evolve-run-1',
  });
  assert.equal(candidate.isError, undefined, JSON.stringify(candidate.data));
  assert.equal(candidate.data.candidateRevision, 3);
  assert.equal(candidate.data.source, 'evolve_candidate');

  // Verify inspect_workflow_revisions shows draftRevision=2 (untouched!), publishedRevision=1, and candidate rev 3 with diff!
  const inspected = await gw.callMcpTool('ontology_inspect_workflow_revisions', {
    workflowId: wf.id,
    fromRevision: 1,
    toRevision: 3,
  });
  assert.equal(inspected.data.draftRevision, 2);
  assert.equal(inspected.data.publishedRevision, 1);
  assert.ok(inspected.data.diff.changes.length > 0);
  assert.equal(inspected.data.revisions.find((r: any) => r.revision === 3).source, 'evolve_candidate');

  // 4. Stage approved workflow_revision FDE proposal #1 (valid JCS digest, four-eyes approved).
  const artifact1 = {
    kind: 'workflow_revision',
    workflowId: wf.id,
    baseRevision: 1,
    candidateRevision: 3,
    candidateStepConfig: {
      stepId: 'ProposeConsultationEdit',
      llm: { model: candidateModel, systemPrompt: candidateLlm.systemPrompt, noToolReminder: candidateLlm.noToolReminder },
    },
    target_ontology: f.model.document.id,
    evolveRunId: 'evolve-run-1',
  };
  const digest1 = computeCanonicalArtifactDigest(artifact1);
  proposals.set('prop-wf-1', {
    id: 'prop-wf-1',
    status: 'approved',
    created_by: principal.owner,
    approved_by: 'independent-approver',
    artifact: artifact1,
    artifact_digest: digest1,
  });

  // 4a. Non-owner/non-reviewer (editor-only) trying to apply another user's proposal MUST be rejected with 403 forbidden!
  const crossOwnerApply = await fetch(`${gw.origin}/workbench/aifde/proposals/prop-wf-1/apply`, {
    method: 'POST',
    headers: { authorization: 'Bearer editor-token', 'content-type': 'application/json' },
    body: JSON.stringify({ expectedArtifactDigest: digest1 }),
  });
  assert.equal(crossOwnerApply.status, 403);
  assert.equal(((await crossOwnerApply.json()) as { code: string }).code, 'forbidden');

  // 4a2. Non-manager creator (editor-only without manage_definition) applying their own approved proposal MUST be rejected with 403 insufficient_workflow_publish_permission!
  proposals.set('prop-wf-editor-owned', {
    id: 'prop-wf-editor-owned',
    status: 'approved',
    created_by: 'editor-only',
    approved_by: 'independent-approver',
    artifact: artifact1,
    artifact_digest: digest1,
  });
  const unauthApply = await fetch(`${gw.origin}/workbench/aifde/proposals/prop-wf-editor-owned/apply`, {
    method: 'POST',
    headers: { authorization: 'Bearer editor-token', 'content-type': 'application/json' },
    body: JSON.stringify({ expectedArtifactDigest: digest1 }),
  });
  assert.equal(unauthApply.status, 403);
  assert.equal(((await unauthApply.json()) as { code: string }).code, 'insufficient_workflow_publish_permission');

  // 4b. Digest mismatch MUST fail closed with 409 artifact_digest_mismatch!
  const badDigest = await fetch(`${gw.origin}/workbench/aifde/proposals/prop-wf-1/apply`, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: JSON.stringify({ expectedArtifactDigest: 'a'.repeat(64) }),
  });
  assert.equal(badDigest.status, 409);
  assert.equal(((await badDigest.json()) as { code: string }).code, 'artifact_digest_mismatch');

  // 4b2. Four-eyes violation (approved_by === created_by) MUST fail closed with 403 four_eyes_violation!
  proposals.set('prop-wf-self', {
    id: 'prop-wf-self',
    status: 'approved',
    created_by: principal.owner,
    approved_by: principal.owner,
    artifact: artifact1,
    artifact_digest: digest1,
  });
  const selfApprovedApply = await fetch(`${gw.origin}/workbench/aifde/proposals/prop-wf-self/apply`, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: JSON.stringify({ expectedArtifactDigest: digest1 }),
  });
  assert.equal(selfApprovedApply.status, 403);
  assert.equal(((await selfApprovedApply.json()) as { code: string }).code, 'four_eyes_violation');

  // 4c. Authorized actor with manage_definition -> publishes rev 3, preserves human draft rev 2, records outbox & upstream receipt!
  const applyRes = await fetch(`${gw.origin}/workbench/aifde/proposals/prop-wf-1/apply`, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: JSON.stringify({ expectedArtifactDigest: digest1, note: 'Publish evolved fast model' }),
  });
  assert.equal(applyRes.status, 200);
  const applyBody = (await applyRes.json()) as any;
  assert.equal(applyBody.ok, true);
  assert.equal(applyBody.artifactKind, 'workflow_revision');
  assert.equal(applyBody.result.publishedRevision, 3);
  assert.equal(applyBody.receiptRecorded, true);

  const afterApply = await gw.callService('inspect_workflow_revisions', { workflowId: wf.id });
  assert.equal(afterApply.draftRevision, 2, 'Human draft revision MUST remain untouched');
  assert.equal(afterApply.publishedRevision, 3, 'Published revision MUST now be candidate rev 3');
  assert.equal((await outbox.summary()).recorded, 1);
  assert.equal(recordedReceipts[0]!.body.outcome, 'applied');
  assert.equal(recordedReceipts[0]!.body.published_revision, 3);

  // 4d. Replay protection -> 409 proposal_already_applied!
  const replay = await fetch(`${gw.origin}/workbench/aifde/proposals/prop-wf-1/apply`, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: JSON.stringify({ expectedArtifactDigest: digest1 }),
  });
  assert.equal(replay.status, 409);
  assert.equal(((await replay.json()) as { code: string }).code, 'proposal_already_applied');

  // 5. Stale base check: a competing approved proposal still targeting baseRevision=1 MUST fail closed with stale_base!
  const artifactStale = {
    kind: 'workflow_revision',
    workflowId: wf.id,
    baseRevision: 1,
    candidateStepConfig: {
      llm: { model: candidateModel, systemPrompt: 'Competing prompt built on stale rev 1.' },
    },
    target_ontology: f.model.document.id,
  };
  const digestStale = computeCanonicalArtifactDigest(artifactStale);
  proposals.set('prop-wf-stale', {
    id: 'prop-wf-stale',
    status: 'approved',
    created_by: principal.owner,
    approved_by: 'independent-approver',
    artifact: artifactStale,
    artifact_digest: digestStale,
  });
  const staleRes = await fetch(`${gw.origin}/workbench/aifde/proposals/prop-wf-stale/apply`, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: JSON.stringify({ expectedArtifactDigest: digestStale }),
  });
  assert.equal(staleRes.status, 409);
  const staleBody = (await staleRes.json()) as any;
  assert.equal(staleBody.outcome, 'execution_failed');
  assert.equal(staleBody.code, 'stale_base');
  assert.equal(staleBody.reason, 'stale_base');
  assert.equal(staleBody.receiptRecorded, true);
  const staleUpstream = recordedReceipts.find(r => r.proposalId === 'prop-wf-stale');
  assert.ok(staleUpstream);
  assert.equal(staleUpstream.body.outcome, 'execution_failed');
  assert.equal(staleUpstream.body.failure_reason, 'stale_base');

  // 6. Subsequent human draft save after candidate rev 3 allocates rev 4 cleanly with ZERO PK conflict!
  const nextHumanSave = await gw.callService<{ id: string; revision: number }>('save_workflow', {
    ...workflowBody(baselineLlm, 'Human draft edit after candidate rev 3.'),
    id: wf.id,
    revision: 2,
  });
  assert.equal(nextHumanSave.revision, 4);

  // 7. Deferred readback verification (`awaiting_verification`) + `POST /workbench/aifde/proposals/:id/verify-apply` proxy!
  const cand2 = await gw.callMcpTool('ontology_create_workflow_candidate_revision', {
    workflowId: wf.id,
    baseRevision: 3,
    candidateStepConfig: {
      stepId: 'ProposeConsultationEdit',
      llm: { model: candidateModel, systemPrompt: 'Deferred verification candidate prompt.' },
    },
    sourceRef: 'evolve-run-2',
  });
  assert.equal(cand2.isError, undefined, JSON.stringify(cand2.data));
  const artifactDeferred = {
    kind: 'workflow_revision',
    workflowId: wf.id,
    baseRevision: 3,
    candidateRevision: cand2.data.candidateRevision,
    candidateStepConfig: {
      stepId: 'ProposeConsultationEdit',
      llm: { model: candidateModel, systemPrompt: 'Deferred verification candidate prompt.' },
    },
    target_ontology: f.model.document.id,
    evolveRunId: 'evolve-run-2',
  };
  const digestDeferred = computeCanonicalArtifactDigest(artifactDeferred);
  proposals.set('prop-wf-awaiting', {
    id: 'prop-wf-awaiting',
    status: 'approved',
    created_by: principal.owner,
    approved_by: 'independent-approver',
    artifact: artifactDeferred,
    artifact_digest: digestDeferred,
    _deferVerification: true,
  });
  const deferredApplyRes = await fetch(`${gw.origin}/workbench/aifde/proposals/prop-wf-awaiting/apply`, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: JSON.stringify({ expectedArtifactDigest: digestDeferred }),
  });
  assert.equal(deferredApplyRes.status, 200);
  const deferredApplyBody = (await deferredApplyRes.json()) as any;
  assert.equal(deferredApplyBody.ok, true);
  assert.equal(deferredApplyBody.receiptRecorded, true, 'awaiting_verification with verified digest/result MUST confirm receipt cleanly');
  assert.equal((await outbox.summary()).recorded, 2);

  // Proxy verify-apply promotes awaiting_verification -> applied!
  const verifyApplyRes = await fetch(`${gw.origin}/workbench/aifde/proposals/prop-wf-awaiting/verify-apply`, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: JSON.stringify({ expected_artifact_digest: digestDeferred }),
  });
  assert.equal(verifyApplyRes.status, 200);
  const verifiedProp = (await verifyApplyRes.json()) as any;
  assert.equal(verifiedProp.status, 'applied');
  assert.equal(verifiedProp.execution_receipt.verified_by_readback, true);
  assert.ok(evolveRequests.some(r => r.url === '/api/fde/proposals/prop-wf-awaiting/verify-apply'));

  // Reject invalid proposal ID fail-closed on verify-apply!
  const badVerifyId = await fetch(`${gw.origin}/workbench/aifde/proposals/invalid%20id/verify-apply`, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: JSON.stringify({}),
  });
  assert.equal(badVerifyId.status, 400);
});

test('Workbench aip-evolve.js module: zero-XSS static check, Palantir goals/specialists, role gating, and static asset serving', async t => {
  assert.ok((WORKBENCH_MODULES as readonly string[]).includes('aip-evolve.js'), 'WORKBENCH_MODULES must include aip-evolve.js');

  const evolveSrc = readFileSync(join(process.cwd(), 'apps/ontology-workbench/aip-evolve.js'), 'utf8');
  assert.doesNotMatch(evolveSrc, /<svg\b/i, 'aip-evolve.js must contain ZERO <svg>');
  assert.doesNotMatch(evolveSrc, /\.innerHTML\s*=/, 'aip-evolve.js must contain ZERO .innerHTML assignments');
  assert.doesNotMatch(evolveSrc, /\.outerHTML\s*=/, 'aip-evolve.js must contain ZERO .outerHTML assignments');
  assert.doesNotMatch(evolveSrc, /insertAdjacentHTML\s*\(/, 'aip-evolve.js must contain ZERO insertAdjacentHTML calls');
  assert.doesNotMatch(evolveSrc, /document\.write\s*\(/, 'aip-evolve.js must contain ZERO document.write calls');
  assert.doesNotMatch(evolveSrc, /X-Foundry-Reviewer-Token/, 'aip-evolve.js must use X-Reviewer-Authorization, not X-Foundry-Reviewer-Token');
  assert.match(evolveSrc, /X-Reviewer-Authorization/, 'aip-evolve.js must send X-Reviewer-Authorization for four-eyes review');
  assert.match(evolveSrc, /body:\s*\{\s*reason\s*\}/, 'aip-evolve.js reject action must send { reason }');
  assert.match(evolveSrc, /cell\.finalOutput\s*\?\?\s*cell\.final_output/, 'aip-evolve.js must render per-case finalOutput alongside Scenario diff');
  assert.match(evolveSrc, /state\.token\s*\?\s*\{\s*Authorization:/, 'aip-evolve.js must guard Authorization header when state.token is empty');
  assert.match(evolveSrc, /syncReviewButtons/, 'aip-evolve.js must dynamically sync approve/reject disabled state on reviewer token input');
  assert.doesNotMatch(evolveSrc, /['"]noToolReminder['"]/, 'aip-evolve.js promptFieldChoices must not include noToolReminder (rejected by evolve-fleet)');
  assert.match(evolveSrc, /fde_proposal_id/, 'aip-evolve.js must read run.fde_proposal_id');
  assert.match(evolveSrc, /session_thread_id/, 'aip-evolve.js must read EvolveFleetNode session_thread_id');
  assert.match(evolveSrc, /resolveLinkedNodeRole/, 'aip-evolve.js must resolve insight/artifact node_id to specialist role');

  const indexHtml = readFileSync(join(process.cwd(), 'apps/ontology-workbench/index.html'), 'utf8');
  assert.match(indexHtml, /data-page="aipEvolve"/, 'index.html must expose AIP Evolve navigation entry');

  const mod = (await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/aip-evolve.js')).href)) as {
    EVOLVE_GOAL_KINDS: Array<{ id: string }>;
    EVOLVE_SPECIALIST_ROLES: Array<{ id: string; isRoot: boolean }>;
    computeEvolveBriefPreview: (draft: Record<string, unknown>) => string;
    buildEvolveRunPayload: (draft: Record<string, unknown>, defaults?: Record<string, unknown>) => Record<string, unknown>;
    computeLineDiff: (a: string, b: string) => Array<{ kind: string; text: string }>;
    formatDeltaMetric: (a: number, b: number, opts?: Record<string, unknown>) => { text: string; tone: string };
    computeProposalPermissions: (args: Record<string, unknown>) => {
      canApprove: boolean;
      canReject: boolean;
      canApply: boolean;
      canResume: boolean;
      approveDisabledReason: string | null;
      applyDisabledReason: string | null;
    };
  };

  assert.deepEqual(
    mod.EVOLVE_GOAL_KINDS.map(g => g.id),
    ['migrate_model', 'reduce_cost', 'reduce_latency', 'improve_eval_score', 'custom'],
  );
  assert.deepEqual(
    mod.EVOLVE_SPECIALIST_ROLES.map(r => r.id),
    ['orchestrator', 'analysis', 'test_creation', 'model_swapping', 'prompt_engineering', 'evaluation', 'proposal_writing'],
  );

  // Strict four-eyes & role gating assertions
  const pendingProposal = { id: 'p1', status: 'awaiting_human_approval', created_by: 'alice' };
  const selfPerms = mod.computeProposalPermissions({
    proposal: pendingProposal,
    run: { status: 'proposal_ready' },
    currentOwner: 'alice',
    membership: { canPublishWorkflows: true },
  });
  assert.equal(selfPerms.canApprove, false, 'Requester MUST NOT be able to self-approve');
  assert.equal(selfPerms.canApply, false, 'Unapproved proposal MUST NOT be applyable');

  const reviewerPerms = mod.computeProposalPermissions({
    proposal: pendingProposal,
    run: { status: 'proposal_ready' },
    currentOwner: 'bob',
    membership: { canPublishWorkflows: false },
  });
  assert.equal(reviewerPerms.canApprove, true, 'Distinct reviewer MUST be able to approve');
  assert.equal(reviewerPerms.canReject, true);
  assert.equal(reviewerPerms.canApply, false);

  // Regression: when MDN-Agents sets viewer_can_approve: false for requester's operator token,
  // supplying a distinct reviewer token MUST enable pending review controls (server still enforces four-eyes).
  const blockedWithoutToken = mod.computeProposalPermissions({
    proposal: { id: 'p1', status: 'awaiting_human_approval', created_by: 'alice', viewer_can_approve: false },
    run: { status: 'proposal_ready' },
    currentOwner: 'alice',
    membership: { canPublishWorkflows: true },
    reviewerTokenProvided: false,
    reviewerTokenConfigured: false,
  });
  assert.equal(blockedWithoutToken.canApprove, false);
  assert.equal(blockedWithoutToken.canReject, false);

  const unlockedWithReviewerToken = mod.computeProposalPermissions({
    proposal: { id: 'p1', status: 'awaiting_human_approval', created_by: 'alice', viewer_can_approve: false },
    run: { status: 'proposal_ready' },
    currentOwner: 'alice',
    membership: { canPublishWorkflows: true },
    reviewerTokenProvided: true,
    reviewerTokenConfigured: false,
  });
  assert.equal(unlockedWithReviewerToken.canApprove, true, 'Explicit reviewer token MUST unlock Approve even when viewer_can_approve is false');
  assert.equal(unlockedWithReviewerToken.canReject, true, 'Explicit reviewer token MUST unlock Reject even when viewer_can_approve is false');
  assert.equal(unlockedWithReviewerToken.approveDisabledReason, null);

  const approvedEditorPerms = mod.computeProposalPermissions({
    proposal: { id: 'p1', status: 'approved', created_by: 'alice', approved_by: 'bob' },
    run: { status: 'proposal_ready' },
    currentOwner: 'alice',
    membership: { canPublishWorkflows: false },
  });
  assert.equal(approvedEditorPerms.canApply, false, 'User without manage_definition MUST NOT be able to publish');

  const approvedManagerPerms = mod.computeProposalPermissions({
    proposal: { id: 'p1', status: 'approved', created_by: 'alice', approved_by: 'bob' },
    run: { status: 'proposal_ready' },
    currentOwner: 'alice',
    membership: { canPublishWorkflows: true },
  });
  assert.equal(approvedManagerPerms.canApply, true, 'Approved proposal + manage_definition MUST enable Apply: publish');

  const delta = mod.formatDeltaMetric(200, 100, { unit: 'ms', lowerIsBetter: true, precision: 0 });
  assert.equal(delta.tone, 'success');
  assert.match(delta.text, /-100ms \(-50\.0%\)/);

  const diff = mod.computeLineDiff('line1\nold\nline3', 'line1\nnew\nline3');
  assert.ok(diff.some(d => d.kind === 'removed' && d.text === 'old'));
  assert.ok(diff.some(d => d.kind === 'added' && d.text === 'new'));

  const payload = mod.buildEvolveRunPayload(
    {
      workflowId: randomUUID(),
      workflowName: 'OutreachWorkflow',
      baseRevision: 2,
      goalKind: 'reduce_cost',
      validationKind: 'representative_cases',
      representativeCount: 10,
      allowedModels: [{ provider: 'deepseek', name: 'deepseek-flash' }],
      allowedPromptFields: ['systemPrompt', 'goal', 'noToolReminder'],
      maxIterations: 5,
      maxCases: 10,
      maxSpendUsd: 5,
    },
    { mcpServerId: 'mcp-1', ontology: 'CompanyOntology' },
  ) as any;
  assert.equal(payload.target.base_revision, '2');
  assert.equal(payload.target.mcp_server_id, 'mcp-1');
  assert.equal(payload.goal.kind, 'reduce_cost');
  assert.equal(payload.limits.max_iterations, 5);
  assert.deepEqual(payload.limits.allowed_prompt_fields, ['systemPrompt', 'goal'], 'buildEvolveRunPayload must restrict allowed_prompt_fields to [systemPrompt, goal]');

  // Verify live gateway serves /workbench/aip-evolve.js cleanly.
  const f = await setupEvolveInstallation(t);
  const gw = await startGateway(t, f);
  const jsRes = await fetch(`${gw.origin}/workbench/aip-evolve.js`);
  assert.equal(jsRes.status, 200);
  const servedJs = await jsRes.text();
  assert.match(servedJs, /export async function renderAipEvolvePage/);
});

test('6. Stage-1 closed-loop: MCP profile gating, candidateRevision trial & JCS configDigest binding, FORCE RLS receipt isolation, expectedConfigDigest publish & inspect readback', async t => {
  setPublishedMode(t);
  const f = await setupEvolveInstallation(t);
  await installOwnerIsolation(f.db);
  await f.grantClearance(baselineModel, true);
  await f.grantClearance(candidateModel, true);
  const { driver, calls } = createSyntheticTrialDriver();
  const gw = await startGateway(t, f, { driver });

  // A03: Full/admin MCP exposes all 6+1 new tools; publish_workflow_candidate remains httpOnly; restricted profiles do not leak them.
  const adminListed = await gw.callMcp<{ tools: Array<{ name: string }> }>('tools/list', {});
  const adminToolNames = new Set(adminListed.tools.map(item => item.name));
  for (const requiredTool of [
    'ontology_inspect_workflow_revisions',
    'ontology_check_model_clearance',
    'ontology_list_cleared_models',
    'ontology_trial_workflow_step',
    'ontology_get_trial_workflow_receipt',
    'ontology_list_trial_workflow_receipts',
    'ontology_create_workflow_candidate_revision',
  ]) {
    assert.ok(adminToolNames.has(requiredTool), `Admin MCP tools/list must expose ${requiredTool}`);
  }
  assert.equal(adminToolNames.has('ontology_publish_workflow_candidate'), false, 'publish_workflow_candidate must remain httpOnly');

  for (const profilePath of ['/mcp/agent-core', '/mcp/ingest']) {
    const res = await fetch(`${gw.origin}${profilePath}`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${token}`,
        'content-type': 'application/json',
        accept: 'application/json, text/event-stream',
      },
      body: JSON.stringify({ jsonrpc: '2.0', id: randomUUID(), method: 'tools/list', params: {} }),
    });
    assert.equal(res.status, 200);
    const body = (await res.json()) as { result: { tools: Array<{ name: string }> } };
    const profileTools = new Set(body.result.tools.map(item => item.name));
    assert.equal(profileTools.has('ontology_trial_workflow_step'), false, `${profilePath} must not expose ontology_trial_workflow_step`);
    assert.equal(profileTools.has('ontology_create_workflow_candidate_revision'), false, `${profilePath} must not expose ontology_create_workflow_candidate_revision`);
  }

  // Save + publish rev 1, then create an unpublished human draft at rev 2 so we verify human draft stays untouched.
  const wf1 = await gw.callService<{ id: string; revision: number }>('save_workflow', workflowBody(baselineLlm, baseGoal));
  await gw.callService('publish_workflow', { id: wf1.id, revision: wf1.revision, targetType });
  const humanDraftGoal = 'Human draft work in progress — must never be overwritten';
  const wf2Draft = await gw.callService<{ id: string; revision: number }>('save_workflow', {
    ...workflowBody(baselineLlm, humanDraftGoal),
    id: wf1.id,
    revision: wf1.revision,
  });
  assert.equal(wf2Draft.revision, 2);

  // A10: Create immutable evolve_candidate revision against published baseRevision=1.
  const staged = await gw.callMcpTool<{
    workflowId: string;
    baseRevision: number;
    candidateRevision: number;
    bodyDigest: string;
    configDigest: string;
    source: string;
  }>('ontology_create_workflow_candidate_revision', {
    workflowId: wf1.id,
    baseRevision: 1,
    candidateStepConfig: {
      llm: candidateLlm,
      goal: 'Candidate goal evaluated via exact candidateRevision.',
    },
    sourceRef: 'stage1-closed-loop-e2e',
  });
  assert.equal(staged.isError, undefined);
  assert.equal(staged.data.baseRevision, 1);
  assert.equal(staged.data.candidateRevision, 3);
  assert.match(staged.data.configDigest, /^[a-f0-9]{64}$/);
  assert.equal(staged.data.source, 'evolve_candidate');

  // Verify conflicting inline override alongside candidateRevision fails closed with candidate_mismatch!
  const mismatchCall = await gw.callMcpTool('ontology_trial_workflow_step', {
    workflowId: wf1.id,
    baseRevision: 1,
    candidateRevision: staged.data.candidateRevision,
    variants: [{ name: 'wrong_inline', llm: { systemPrompt: 'Contradicts immutable candidate revision' } }],
    cases: [{ name: 'case-mismatch', fixtureActions: [{ action: 'SeedRecord', input: { id: 'm-1', name: 'seed' } }] }],
  });
  assert.equal(mismatchCall.isError, true, 'Contradictory inline overrides alongside candidateRevision must fail closed');

  // A06 / A11: Trial exact persisted candidateRevision via MCP and read back JCS-bound receipt!
  const trialCall = await gw.callMcpTool<any>('ontology_trial_workflow_step', {
    workflowId: wf1.id,
    baseRevision: 1,
    candidateRevision: staged.data.candidateRevision,
    cases: [
      {
        name: 'case-cand-1',
        fixtureActions: [{ action: 'SeedRecord', input: { id: 'cand-rec-1', name: 'before' }, as: 'rec' }],
        inputs: { object: { $ref: 'rec' } },
        assertions: [{ kind: 'validation_passed', expected: true }],
      },
    ],
  });
  assert.equal(trialCall.isError, undefined, JSON.stringify(trialCall.data));
  const receipt = trialCall.data;
  assert.equal(receipt.digestAlgorithm, 'mdn-jcs-v1');
  assert.equal(receipt.workflowId, wf1.id);
  assert.equal(receipt.baseRevision, 1);
  assert.equal(receipt.candidateRevision, staged.data.candidateRevision);
  assert.equal(receipt.candidateConfigDigest, staged.data.configDigest);
  assert.equal(receipt.configDigest, staged.data.configDigest);
  assert.equal(receipt.variants.length, 2);
  assert.equal(receipt.variants[0].isBaseline, true);
  assert.equal(receipt.variants[0].configDigest, receipt.baseConfigDigest);
  assert.equal(receipt.variants[1].candidateRevision, staged.data.candidateRevision);
  assert.equal(receipt.variants[1].configDigest, staged.data.configDigest);
  assert.ok(Array.isArray(receipt.caseObjectVersions) && receipt.caseObjectVersions.length >= 1);
  assert.equal(receipt.datasetSnapshot.caseCount, 1);
  assert.match(receipt.datasetSnapshot.digest, /^[a-f0-9]{64}$/);
  assert.equal(calls.length, 2, 'Baseline + persisted candidateRevision must each execute once');
  assert.deepEqual(
    calls.map(c => c.configuration.workflow.revision).sort((a, b) => a - b),
    [1, staged.data.candidateRevision],
    'Driver must receive exact baseRevision and candidateRevision workflow revisions',
  );

  // Read back receipt via MCP and verify FORCE RLS tenant/owner isolation!
  const fetched = await gw.callMcpTool<any>('ontology_get_trial_workflow_receipt', { receiptId: receipt.receiptId });
  assert.equal(fetched.isError, undefined);
  assert.deepEqual(fetched.data, receipt);

  const foreignFetch = await gw.callMcpTool<any>(
    'ontology_get_trial_workflow_receipt',
    { receiptId: receipt.receiptId },
    'other-owner-token',
  );
  assert.equal(foreignFetch.isError, true, 'Cross-owner get_trial_workflow_receipt must fail closed');

  // Verify real PostgreSQL FORCE ROW LEVEL SECURITY + ownerIsolation=true on workflow_trial_receipts!
  await f.db.query(`ALTER TABLE ${f.db.schema}.workflow_trial_receipts FORCE ROW LEVEL SECURITY`);
  const roleInfo = (await f.db.query<{ rolsuper: boolean; rolcreaterole: boolean }>(
    `SELECT rolsuper, rolcreaterole FROM pg_roles WHERE rolname = current_user`,
  )).rows[0]!;
  let rlsDb: Database;
  if (roleInfo.rolsuper || roleInfo.rolcreaterole) {
    const rlsRole = `stage1_rls_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
    await f.db.query(`
      CREATE ROLE "${rlsRole}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS;
      GRANT USAGE ON SCHEMA ${f.db.schema} TO "${rlsRole}";
      GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${f.db.schema} TO "${rlsRole}";
      GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${f.db.schema} TO "${rlsRole}";
    `);
    const rlsUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
    rlsUrl.username = rlsRole;
    rlsUrl.password = 'synthetic-only';
    rlsDb = new Database(rlsUrl.href, f.schema, f.db.runtimeId, undefined, true);
    t.after(async () => {
      await rlsDb.close();
      await f.db.query(`REVOKE ALL ON ALL TABLES IN SCHEMA ${f.db.schema} FROM "${rlsRole}"; REVOKE ALL ON ALL SEQUENCES IN SCHEMA ${f.db.schema} FROM "${rlsRole}"; REVOKE USAGE ON SCHEMA ${f.db.schema} FROM "${rlsRole}"; DROP ROLE IF EXISTS "${rlsRole}";`).catch(() => {});
    });
    await assertOwnerIsolation(rlsDb);
  } else {
    rlsDb = new Database(process.env.EIGOS_TEST_DATABASE_URL!, f.schema, f.db.runtimeId, undefined, true);
    t.after(() => rlsDb.close());
  }
  const ownerVisibleRows = await rlsDb.withOwner(principal.owner, async () =>
    (await rlsDb.query(`SELECT id FROM ${f.db.schema}.workflow_trial_receipts WHERE id=$1`, [receipt.receiptId])).rows,
  );
  assert.equal(ownerVisibleRows.length, 1, 'Owner must see own workflow_trial_receipt under FORCE RLS');
  const rlsLeakRows = await rlsDb.withOwner('other-owner', async () =>
    (await rlsDb.query(`SELECT id FROM ${f.db.schema}.workflow_trial_receipts WHERE id=$1`, [receipt.receiptId])).rows,
  );
  assert.equal(rlsLeakRows.length, 0, 'FORCE RLS must prevent cross-owner reads of workflow_trial_receipts');

  // A15: publish_workflow_candidate rejects mismatched expectedConfigDigest with 409 candidate_mismatch!
  const wrongDigestRes = await gw.callService<{ reason: string; code: string }>(
    'publish_workflow_candidate',
    {
      workflowId: wf1.id,
      baseRevision: 1,
      candidateRevision: staged.data.candidateRevision,
      expectedConfigDigest: '0'.repeat(64),
    },
    409,
  );
  assert.equal(wrongDigestRes.reason, 'candidate_mismatch');

  // Succeed with exact baseRevision + candidateRevision + expectedConfigDigest!
  const published = await gw.callService<{
    publishedRevision: number;
    candidateRevision: number;
    baseRevision: number;
    configDigest: string;
  }>('publish_workflow_candidate', {
    workflowId: wf1.id,
    baseRevision: 1,
    candidateRevision: staged.data.candidateRevision,
    expectedConfigDigest: staged.data.configDigest,
  });
  assert.equal(published.publishedRevision, staged.data.candidateRevision);
  assert.equal(published.candidateRevision, staged.data.candidateRevision);
  assert.equal(published.baseRevision, 1);
  assert.equal(published.configDigest, staged.data.configDigest);

  // Stale baseRevision (still 1 after publishing 3) fails closed with 409 stale_base!
  const staleRes = await gw.callService<{ reason: string }>(
    'publish_workflow_candidate',
    {
      workflowId: wf1.id,
      baseRevision: 1,
      candidateRevision: staged.data.candidateRevision,
      expectedConfigDigest: staged.data.configDigest,
    },
    409,
  );
  assert.equal(staleRes.reason, 'stale_base');

  // A17: Independent ontology_inspect_workflow_revisions readback confirms publishedRevision, matching configDigest, and untouched human draft!
  const inspected = await gw.callMcpTool<{
    draftRevision: number;
    publishedRevision: number;
    publishedConfigDigest: string;
    revisions: Array<{ revision: number; configDigest: string | null }>;
    snapshot: { revision: number; configDigest: string; body: { proposal: { goal: string } } };
  }>('ontology_inspect_workflow_revisions', {
    workflowId: wf1.id,
    revision: published.publishedRevision,
  });
  assert.equal(inspected.isError, undefined);
  assert.equal(inspected.data.draftRevision, 2, 'Human draft revision must remain untouched after candidate publish');
  assert.equal(inspected.data.publishedRevision, published.publishedRevision);
  assert.equal(inspected.data.publishedConfigDigest, staged.data.configDigest);
  assert.equal(inspected.data.snapshot.configDigest, staged.data.configDigest);
  const revRow = inspected.data.revisions.find(r => r.revision === published.publishedRevision);
  assert.equal(revRow?.configDigest, staged.data.configDigest);

  const draftSnapshot = await gw.callMcpTool<{ snapshot: { body: { proposal: { goal: string } } } }>(
    'ontology_inspect_workflow_revisions',
    { workflowId: wf1.id, revision: 2 },
  );
  assert.equal(draftSnapshot.data.snapshot.body.proposal.goal, humanDraftGoal);
});

test('7. A07: evaluation_cases_from_set enforces FORCE RLS, emits object ID/version provenance + snapshotDigest, and binds directly into trial_workflow_step', async t => {
  setPublishedMode(t);
  const f = await setupEvolveInstallation(t);
  await installOwnerIsolation(f.db);
  await f.grantClearance(baselineModel, true);
  const { driver } = createSyntheticTrialDriver();
  const gw = await startGateway(t, f, { driver });

  const ownerAccess = await Access.load(f.db, principal);
  const objects = new Objects(f.db, f.model, ownerAccess);
  await objects.create(ref('os-rec-1'), { id: 'os-rec-1', name: 'alpha' });
  await objects.create(ref('os-rec-2'), { id: 'os-rec-2', name: 'beta' });
  const sets = new ObjectSets(f.db);
  const savedSet = await sets.save(ownerAccess, f.model, {
    requestId: randomUUID(),
    name: 'EvalCasesSet',
    mode: 'static',
    set: { op: 'refs', objects: [ref('os-rec-1'), ref('os-rec-2')] },
    readers: [principal.owner],
  });

  // Foreign owner cannot extract cases from owner's saved Object Set under FORCE RLS!
  const foreignCases = await gw.callMcpTool(
    'ontology_evaluation_cases_from_set',
    { set: savedSet.id, parameter: 'object', limit: 4 },
    'other-owner-token',
  );
  assert.equal(foreignCases.isError, true, 'Foreign owner must not read cases from another owner saved Object Set');

  // Authorized owner extracts cases with full provenance!
  const extracted = await gw.callMcpTool<{
    cases: Array<{ name: string; inputs: Record<string, unknown>; evidence: Array<{ object: { type: string; id: string }; revision: number }> }>;
    total: number;
    objectSetId: string;
    ontology: string;
    release: string;
    caseObjectVersions: Array<{ caseName: string; object: { type: string; id: string }; revision: number }>;
    snapshotDigest: string;
  }>('ontology_evaluation_cases_from_set', { set: savedSet.id, parameter: 'object', limit: 4 });
  assert.equal(extracted.isError, undefined, JSON.stringify(extracted.data));
  assert.equal(extracted.data.total, 2);
  assert.equal(extracted.data.objectSetId, savedSet.id);
  assert.equal(extracted.data.ontology, f.model.document.id);
  assert.equal(extracted.data.release, f.model.release);
  assert.equal(extracted.data.caseObjectVersions.length, 2);
  assert.deepEqual(extracted.data.caseObjectVersions.map(v => v.object.id), ['os-rec-1', 'os-rec-2']);
  assert.deepEqual(extracted.data.caseObjectVersions.map(v => v.revision), [1, 1]);
  assert.match(extracted.data.snapshotDigest, /^[a-f0-9]{64}$/);

  const wf = await gw.callService<{ id: string; revision: number }>('save_workflow', workflowBody(baselineLlm, baseGoal));
  await gw.callService('publish_workflow', { id: wf.id, revision: wf.revision, targetType });

  // Pipe extracted cases + datasetSnapshot directly into ontology_trial_workflow_step!
  const trialRes = await gw.callMcpTool<any>('ontology_trial_workflow_step', {
    workflowId: wf.id,
    baseRevision: wf.revision,
    cases: extracted.data.cases,
    datasetSnapshot: {
      objectSetId: extracted.data.objectSetId,
      snapshotDigest: extracted.data.snapshotDigest,
    },
  });
  assert.equal(trialRes.isError, undefined, JSON.stringify(trialRes.data));
  assert.equal(trialRes.data.status, 'completed');
  assert.equal(trialRes.data.datasetSnapshot.objectSetId, savedSet.id);
  assert.equal(trialRes.data.datasetSnapshot.digest, extracted.data.snapshotDigest);
  assert.deepEqual(trialRes.data.caseObjectVersions, extracted.data.caseObjectVersions);

  // Tampered snapshotDigest fails closed!
  const tamperedRes = await gw.callMcpTool<any>('ontology_trial_workflow_step', {
    workflowId: wf.id,
    baseRevision: wf.revision,
    cases: extracted.data.cases,
    datasetSnapshot: {
      objectSetId: extracted.data.objectSetId,
      snapshotDigest: 'f'.repeat(64),
    },
  });
  assert.equal(tamperedRes.isError, true, 'Mismatched dataset snapshotDigest must fail closed');
});

test('8. Wave 1 F2 (#117) zero-bypass: multi-case trial_workflow_step enforces fail-closed Agents budget ledger reserve/dispatch/reconcile & kill-switch with 0 provider calls', async t => {
  setPublishedMode(t);
  const f = await setupEvolveInstallation(t);
  await f.grantClearance(baselineModel, true);
  await f.grantClearance(candidateModel, true);

  let killSwitchActive = false;
  const reservations: Array<{ reservationId: string; reservedTokens: number; reservedCost: number; body: any }> = [];
  const dispatches: Array<{ reservationId: string }> = [];
  const reconciles: Array<{ reservationId: string; ledgerEntryId: string; body: any }> = [];
  const ledgerServer = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', chunk => chunks.push(chunk));
    req.on('end', () => {
      const body = chunks.length ? JSON.parse(Buffer.concat(chunks).toString('utf8')) : {};
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      res.setHeader('content-type', 'application/json');
      if (req.method === 'POST' && url.pathname === '/v1/budgets/reservations') {
        if (killSwitchActive) {
          res.statusCode = 403;
          res.end(JSON.stringify({
            error: {
              code: 'KILL_SWITCH_ACTIVE',
              reason: 'kill_switch_active',
              scope_level: 'global',
              retryable: false,
              message: 'Global AI kill switch active',
            },
          }));
          return;
        }
        const reservationId = `res_${randomUUID()}`;
        const reservedTokens = body.estimate.input_tokens + body.estimate.max_output_tokens;
        const reservedCost = Math.max(1, body.estimate.estimated_cost_microusd || 1);
        reservations.push({ reservationId, reservedTokens, reservedCost, body });
        res.statusCode = 201;
        res.end(JSON.stringify({
          reservation_id: reservationId,
          status: 'reserved',
          replayed: false,
          expires_at: new Date(Date.now() + 60_000).toISOString(),
          reserved: {
            tokens: reservedTokens,
            cost_microusd: reservedCost,
          },
        }));
        return;
      }
      const dispatchMatch = url.pathname.match(/^\/v1\/budgets\/reservations\/([^/]+)\/dispatch$/);
      if (req.method === 'POST' && dispatchMatch) {
        dispatches.push({ reservationId: decodeURIComponent(dispatchMatch[1]!) });
        res.statusCode = 200;
        res.end(JSON.stringify({
          reservation_id: decodeURIComponent(dispatchMatch[1]!),
          status: 'dispatched',
          replayed: false,
          dispatched_at: new Date().toISOString(),
        }));
        return;
      }
      const reconcileMatch = url.pathname.match(/^\/v1\/budgets\/reservations\/([^/]+)\/reconcile$/);
      if (req.method === 'POST' && reconcileMatch) {
        const reservationId = decodeURIComponent(reconcileMatch[1]!);
        const ledgerEntryId = `le_${randomUUID()}`;
        reconciles.push({ reservationId, ledgerEntryId, body });
        const reserved = reservations.find(r => r.reservationId === reservationId);
        const actualIn = body.actual?.input_tokens ?? 100;
        const actualOut = body.actual?.output_tokens ?? 40;
        const settledTokens = actualIn + actualOut;
        const actualCost = body.actual?.actual_cost_microusd ?? 100;
        res.statusCode = 200;
        res.end(JSON.stringify({
          reservation_id: reservationId,
          status: 'settled',
          outcome: body.outcome ?? 'succeeded',
          ledger_entry_id: ledgerEntryId,
          replayed: false,
          settled: {
            tokens: settledTokens,
            input_tokens: actualIn,
            output_tokens: actualOut,
            total_tokens: settledTokens,
            cost_microusd: actualCost,
            actual_cost_microusd: actualCost,
          },
          released: {
            tokens: Math.max(0, (reserved?.reservedTokens ?? settledTokens) - settledTokens),
            cost_microusd: Math.max(0, (reserved?.reservedCost ?? actualCost) - actualCost),
          },
          reserved_held: 0,
          actual_settled: actualCost,
        }));
        return;
      }
      res.statusCode = 404;
      res.end(JSON.stringify({ error: 'Not found' }));
    });
  });
  ledgerServer.listen(0, '127.0.0.1');
  await once(ledgerServer, 'listening');
  t.after(() => new Promise<void>(resolve => ledgerServer.close(() => resolve())));
  const ledgerUrl = `http://127.0.0.1:${(ledgerServer.address() as AddressInfo).port}`;

  const ledgerClient = new AgentsBudgetLedgerClient({
    baseUrl: ledgerUrl,
    tenantId: randomUUID(),
    timeoutMs: 3000,
    reconcileMaxRetries: 0,
  });
  const modelEgress = new ModelEgressGateway({ db: f.db, ledger: ledgerClient, defaultLeaseTtlSeconds: 60 });
  const { driver, calls } = createSyntheticTrialDriver();
  const gw = await startGateway(t, f, { driver, modelEgress });

  const wf = await gw.callService<{ id: string; revision: number }>('save_workflow', workflowBody(baselineLlm, baseGoal));
  await gw.callService('publish_workflow', { id: wf.id, revision: wf.revision, targetType });

  // Happy path: multi-case trial traverses reserve -> dispatch -> driver -> reconcile with route='trial_workflow_step'!
  const okTrial = await gw.callService<any>('trial_workflow_step', {
    workflowId: wf.id,
    baseRevision: wf.revision,
    variants: [{ name: 'fast', llm: candidateLlm }],
    cases: [{ name: 'budget-c1', fixtureActions: [{ action: 'SeedRecord', input: { id: 'b-1', name: 'before' } }] }],
  });
  assert.equal(okTrial.status, 'completed');
  assert.equal(calls.length, 2);
  assert.equal(reservations.length, 2);
  assert.equal(dispatches.length, 2);
  assert.equal(reconciles.length, 2);
  for (const r of reservations) {
    assert.equal(r.body.context.route, 'trial_workflow_step');
  }
  const reservationIds = new Set(reservations.map(r => r.reservationId));
  const reconcileByRes = new Map(reconciles.map(r => [r.reservationId, r.ledgerEntryId]));
  for (const cell of okTrial.results) {
    assert.ok(reservationIds.has(cell.budgetReservationId), 'Cell budgetReservationId must come from ledger reservation');
    assert.equal(cell.ledgerEntryId, reconcileByRes.get(cell.budgetReservationId));
  }
  assert.notEqual(okTrial.results[0].budgetReservationId, okTrial.results[1].budgetReservationId);

  const trace = await gw.callService<{ events: Array<Record<string, unknown>> }>('execution_trace', {
    externalRunId: okTrial.receiptId,
  });
  assert.ok(
    trace.events.some(ev => ev.kind === 'model-egress' && ev.route === 'trial_workflow_step' && ev.ledgerEntryId === reconciles[0]!.ledgerEntryId),
    'execution_trace must record model-egress ledgerEntryId for multi-case trial_workflow_step',
  );

  // Kill-switch active: fails closed with HTTP 429 BUDGET_EXCEEDED (kill_switch_active) and 0 additional driver invocations!
  killSwitchActive = true;
  const callsBeforeKillSwitch = calls.length;
  const blocked = await gw.callService<{ code: string; reason: string; retryable: boolean }>(
    'trial_workflow_step',
    {
      workflowId: wf.id,
      baseRevision: wf.revision,
      cases: [{ name: 'budget-c2', fixtureActions: [{ action: 'SeedRecord', input: { id: 'b-2', name: 'before' } }] }],
    },
    429,
  );
  assert.equal(blocked.code, 'BUDGET_EXCEEDED');
  assert.equal(blocked.reason, 'kill_switch_active');
  assert.equal(blocked.retryable, false);
  assert.equal(calls.length, callsBeforeKillSwitch, 'Kill-switch must block before invoking WorkflowLlmDriver (0 provider calls)');
});

async function createForceRlsDb(
  t: TestContext,
  f: Awaited<ReturnType<typeof setupEvolveInstallation>>,
): Promise<Database> {
  await installOwnerIsolation(f.db);
  await f.db.query(`
    ALTER TABLE ${f.db.schema}.objects FORCE ROW LEVEL SECURITY;
    ALTER TABLE ${f.db.schema}.workflow_trial_receipts FORCE ROW LEVEL SECURITY;
  `);
  const roleInfo = (await f.db.query<{ rolsuper: boolean; rolcreaterole: boolean }>(
    `SELECT rolsuper, rolcreaterole FROM pg_roles WHERE rolname = current_user`,
  )).rows[0]!;
  if (roleInfo.rolsuper || roleInfo.rolcreaterole) {
    const rlsRole = `stage1_r1_rls_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
    await f.db.query(`
      CREATE ROLE "${rlsRole}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS;
      GRANT USAGE ON SCHEMA ${f.db.schema} TO "${rlsRole}";
      GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${f.db.schema} TO "${rlsRole}";
      GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${f.db.schema} TO "${rlsRole}";
    `);
    const rlsUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
    rlsUrl.username = rlsRole;
    rlsUrl.password = 'synthetic-only';
    const rlsDb = new Database(rlsUrl.href, f.schema, f.db.runtimeId, undefined, true);
    t.after(async () => {
      await rlsDb.close();
      await f.db.query(
        `REVOKE ALL ON ALL TABLES IN SCHEMA ${f.db.schema} FROM "${rlsRole}";
         REVOKE ALL ON ALL SEQUENCES IN SCHEMA ${f.db.schema} FROM "${rlsRole}";
         REVOKE USAGE ON SCHEMA ${f.db.schema} FROM "${rlsRole}";
         DROP ROLE IF EXISTS "${rlsRole}";`,
      ).catch(() => {});
    });
    await assertOwnerIsolation(rlsDb);
    return rlsDb;
  }
  const rlsDb = new Database(process.env.EIGOS_TEST_DATABASE_URL!, f.schema, f.db.runtimeId, undefined, true);
  t.after(() => rlsDb.close());
  return rlsDb;
}

test('9. [P1-1 & P2-5] FORCE RLS cross-tenant publish_workflow_candidate / publish_workflow / withdraw_workflow isolation and strict evolve_candidate base_revision binding', async t => {
  setPublishedMode(t);
  const f = await setupEvolveInstallation(t);
  const fullGrants = [...businessGrants(f.model), { resource: f.document.id, permission: 'manage_definition' as const }];
  for (const tenant of ['tenant-a', 'tenant-b']) {
    await setGrants(f.db, tenant, fullGrants);
    await f.db.query(
      `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
       VALUES ($1, 'marking', $2) ON CONFLICT DO NOTHING`,
      [tenant, ownerClassification.compartments[0]],
    );
    await f.grantClearance(baselineModel, true, tenant);
    await f.grantClearance(candidateModel, true, tenant);
  }

  const rlsDb = await createForceRlsDb(t, f);
  const { driver, calls } = createSyntheticTrialDriver();
  const gw = await startGateway(t, f, {
    db: rlsDb,
    driver,
    extraTokens: {
      'tenant-a-token': { owner: 'tenant-a', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] },
      'tenant-b-token': { owner: 'tenant-b', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] },
    },
  });

  // 1. tenant-a saves & publishes workflow W (rev 1), saves manual draft rev 2 (base_revision IS NULL), and stages evolve_candidate rev 3.
  const wf = await gw.callService<{ id: string; revision: number }>(
    'save_workflow',
    workflowBody(baselineLlm, baseGoal),
    200,
    'tenant-a-token',
  );
  await gw.callService('publish_workflow', { id: wf.id, revision: 1, targetType }, 200, 'tenant-a-token');
  const manualDraft = await gw.callService<{ id: string; revision: number }>(
    'save_workflow',
    { ...workflowBody(candidateLlm, 'Manual draft rev 2 with null base_revision'), id: wf.id, revision: 1 },
    200,
    'tenant-a-token',
  );
  assert.equal(manualDraft.revision, 2);
  const cand = await gw.callService<{ candidateRevision: number; configDigest: string }>(
    'create_workflow_candidate_revision',
    {
      workflowId: wf.id,
      baseRevision: 1,
      candidateStepConfig: { llm: candidateLlm, goal: 'Legitimate tenant-a candidate.' },
      sourceRef: 'tenant-a-run',
    },
    200,
    'tenant-a-token',
  );
  assert.equal(cand.candidateRevision, 3);

  const injectedPrompt = 'PWNED-SYSTEM-PROMPT-CROSS-TENANT-EXFIL';
  const injectedGoal = 'PWNED-GOAL-CROSS-TENANT-EXFIL';

  // 2. [P1-1] tenant-b holding manage_definition + ontology:write tries inline publish_workflow_candidate -> 404!
  await gw.callService(
    'publish_workflow_candidate',
    {
      workflowId: wf.id,
      baseRevision: 1,
      candidateStepConfig: {
        llm: { model: candidateModel, systemPrompt: injectedPrompt },
        goal: injectedGoal,
      },
    },
    404,
    'tenant-b-token',
  );

  // 3. [P1-1] tenant-b tries publish_workflow_candidate with tenant-a's candidateRevision -> 404!
  await gw.callService(
    'publish_workflow_candidate',
    {
      workflowId: wf.id,
      baseRevision: 1,
      candidateRevision: cand.candidateRevision,
    },
    404,
    'tenant-b-token',
  );

  // 4. [P1-1] tenant-b tries sibling publish_workflow & withdraw_workflow against tenant-a's W -> 404!
  await gw.callService('publish_workflow', { id: wf.id, revision: 1, targetType }, 404, 'tenant-b-token');
  await gw.callService('publish_workflow', { id: wf.id, revision: 2, targetType }, 404, 'tenant-b-token');
  await gw.callService('withdraw_workflow', { id: wf.id, revision: 1 }, 404, 'tenant-b-token');

  // 5. Independently verify tenant-a's published_revision is still 1, body is untouched, and 0 revisions written by tenant-b!
  const { rows: [wfRow] } = await f.db.query<{
    owner: string;
    published_revision: number;
    published_body: { proposal: { goal: string; llm: { systemPrompt: string } } };
  }>(
    `SELECT owner, published_revision, published_body FROM ${f.db.schema}.workflows WHERE id=$1`,
    [wf.id],
  );
  assert.equal(wfRow!.owner, 'tenant-a');
  assert.equal(wfRow!.published_revision, 1);
  assert.equal(wfRow!.published_body.proposal.goal, baseGoal);
  assert.equal(wfRow!.published_body.proposal.llm.systemPrompt, baselineLlm.systemPrompt);

  const { rows: tenantBRevs } = await f.db.query(
    `SELECT revision, saved_by FROM ${f.db.schema}.workflow_revisions WHERE workflow_id=$1 AND saved_by='tenant-b'`,
    [wf.id],
  );
  assert.equal(tenantBRevs.length, 0, 'tenant-b MUST NOT be able to write any workflow_revisions rows for tenant-a');

  // 6. When tenant-a runs trial_workflow_step, driver receives ONLY tenant-a's original prompt!
  const trialAfter = await gw.callService<any>(
    'trial_workflow_step',
    {
      workflowId: wf.id,
      baseRevision: 1,
      cases: [{ name: 'verify-clean', fixtureEdits: [{ op: 'create', object: ref('clean-1'), properties: { id: 'clean-1', name: 'orig' } }] }],
    },
    200,
    'tenant-a-token',
  );
  assert.equal(trialAfter.status, 'completed');
  const driverSawInjectedPrompt = calls.some(
    c => c.prompt.includes(injectedPrompt) || c.prompt.includes(injectedGoal) || c.configuration.systemPrompt.includes(injectedPrompt),
  );
  assert.equal(driverSawInjectedPrompt, false, 'Driver must NEVER see injected cross-tenant prompt or goal');

  // 7. [P2-5] Manual revision (source='manual', base_revision IS NULL) MUST NOT bypass baseRevision binding in trial or candidate publish!
  const manualTrialReject = await gw.callService<{ reason: string }>(
    'trial_workflow_step',
    {
      workflowId: wf.id,
      baseRevision: 1,
      candidateRevision: manualDraft.revision,
      cases: [{ name: 'manual-cand', fixtureEdits: [{ op: 'create', object: ref('m-2'), properties: { id: 'm-2', name: 'orig' } }] }],
    },
    409,
    'tenant-a-token',
  );
  assert.equal(manualTrialReject.reason, 'candidate_mismatch');

  const manualPublishReject = await gw.callService<{ reason: string }>(
    'publish_workflow_candidate',
    {
      workflowId: wf.id,
      baseRevision: 1,
      candidateRevision: manualDraft.revision,
    },
    409,
    'tenant-a-token',
  );
  assert.equal(manualPublishReject.reason, 'candidate_mismatch');
});

test('10. [P1-2] FORCE RLS org trial receipt authorization: blocks view_definition viewers (403) and uncleared/no-view_objects editors (403) while allowing cleared org editors (200)', async t => {
  setPublishedMode(t);
  const f = await setupEvolveInstallation(t);
  const orgId = 'acme';
  const orgOwner = `org:${orgId}`;

  // Provision org:acme with alice (admin, cleared), dave (editor, cleared), bob (viewer, view_definition only),
  // carol (editor, edit_definition + view_objects, NO evolve-suite clearance), eve (editor, edit_definition + clearance, NO view_objects).
  await f.db.query(
    `INSERT INTO ${f.db.schema}.organizations(id, display_name, status, created_by)
     VALUES ($1, 'Acme Corp', 'active', 'alice') ON CONFLICT DO NOTHING`,
    [orgId],
  );
  for (const [member, role] of [
    ['alice', 'admin'],
    ['dave', 'editor'],
    ['bob', 'viewer'],
    ['carol', 'editor'],
    ['eve', 'editor'],
  ] as const) {
    await f.db.query(
      `INSERT INTO ${f.db.schema}.organization_members(organization_id, member_owner, role, added_by)
       VALUES ($1, $2, $3, 'alice') ON CONFLICT DO NOTHING`,
      [orgId, member, role],
    );
  }
  await setGrants(f.db, 'alice', [...businessGrants(f.model), { resource: f.document.id, permission: 'manage_definition' }]);
  await setGrants(f.db, 'dave', [...businessGrants(f.model), { resource: f.document.id, permission: 'edit_definition' }]);
  await setGrants(f.db, 'bob', [{ resource: f.document.id, permission: 'view_definition' }]);
  await setGrants(f.db, 'carol', [...businessGrants(f.model), { resource: f.document.id, permission: 'edit_definition' }]);
  await setGrants(f.db, 'eve', [{ resource: f.document.id, permission: 'edit_definition' }]);

  // Compartment clearance markings for alice, dave, and eve — intentionally NOT granted to bob or carol!
  for (const subject of ['alice', 'dave', 'eve']) {
    await f.db.query(
      `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
       VALUES ($1, 'marking', $2) ON CONFLICT DO NOTHING`,
      [subject, ownerClassification.compartments[0]],
    );
  }
  await f.grantClearance(baselineModel, true, orgOwner);
  await f.grantClearance(candidateModel, true, orgOwner);

  const rlsDb = await createForceRlsDb(t, f);
  const { driver } = createSyntheticTrialDriver();
  const gw = await startGateway(t, f, {
    db: rlsDb,
    driver,
    extraTokens: {
      'alice-token': { owner: 'alice', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] },
      'dave-token': { owner: 'dave', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] },
      'bob-token': { owner: 'bob', scopes: ['ontology:read'] },
      'carol-token': { owner: 'carol', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] },
      'eve-token': { owner: 'eve', scopes: ['ontology:read', 'ontology:write'] },
    },
  });

  // 1. Alice creates classified live org:acme object secret-2 containing TOP-SECRET-PAYLOAD-9902.
  const secretPayload = 'TOP-SECRET-PAYLOAD-9902';
  const aliceOrgAccess = (await rlsDb.withOwner('alice', () =>
    Access.load(rlsDb, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] }, undefined, [f.document.id]),
  )).forOrganization(orgId);
  await rlsDb.withOwner('alice', () =>
    new Objects(rlsDb, f.model, aliceOrgAccess).create(ref('secret-2'), { id: 'secret-2', name: secretPayload }),
  );

  // 2. Alice saves, publishes, and runs trial_workflow_step on org:acme object secret-2!
  const wf = await gw.callService<{ id: string; revision: number }>(
    'save_workflow',
    { _organization: orgId, ...workflowBody(baselineLlm, baseGoal) },
    200,
    'alice-token',
  );
  await gw.callService(
    'publish_workflow',
    { _organization: orgId, id: wf.id, revision: 1, targetType },
    200,
    'alice-token',
  );
  const receipt = await gw.callService<any>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wf.id,
      baseRevision: 1,
      cases: [
        {
          name: 'classified-case',
          object: ref('secret-2'),
          evidence: [{ object: ref('secret-2'), revision: 1 }],
          assertions: [{ kind: 'validation_passed', expected: true }],
        },
      ],
    },
    200,
    'alice-token',
  );
  assert.equal(receipt.status, 'completed');
  assert.ok(JSON.stringify(receipt).includes(secretPayload), 'Receipt embeds scenarioDiff containing original secret payload');

  // 3. bob (view_definition only) MUST receive 403 on HTTP & MCP get_trial_workflow_receipt and list_trial_workflow_receipts!
  const bobGetHttp = await gw.callService<any>(
    'get_trial_workflow_receipt',
    { _organization: orgId, receiptId: receipt.receiptId },
    403,
    'bob-token',
  );
  assert.equal(JSON.stringify(bobGetHttp).includes(secretPayload), false);

  const bobGetMcp = await gw.callMcpTool<any>(
    'ontology_get_trial_workflow_receipt',
    { _organization: orgId, receiptId: receipt.receiptId },
    'bob-token',
  );
  assert.equal(bobGetMcp.isError, true);
  assert.equal(JSON.stringify(bobGetMcp.data).includes(secretPayload), false);

  const bobListHttp = await gw.callService<any>(
    'list_trial_workflow_receipts',
    { _organization: orgId, workflowId: wf.id },
    403,
    'bob-token',
  );
  assert.equal(JSON.stringify(bobListHttp).includes(receipt.receiptId), false);

  const bobListMcp = await gw.callMcpTool<any>(
    'ontology_list_trial_workflow_receipts',
    { _organization: orgId, workflowId: wf.id },
    'bob-token',
  );
  assert.equal(bobListMcp.isError, true);
  assert.equal(JSON.stringify(bobListMcp.data).includes(receipt.receiptId), false);

  // 4. carol (edit_definition + view_objects, WITHOUT evolve-suite clearance) MUST receive 403 on get and empty list!
  const carolGetHttp = await gw.callService<any>(
    'get_trial_workflow_receipt',
    { _organization: orgId, receiptId: receipt.receiptId },
    403,
    'carol-token',
  );
  assert.equal(JSON.stringify(carolGetHttp).includes(secretPayload), false);

  const carolGetMcp = await gw.callMcpTool<any>(
    'ontology_get_trial_workflow_receipt',
    { _organization: orgId, receiptId: receipt.receiptId },
    'carol-token',
  );
  assert.equal(carolGetMcp.isError, true);
  assert.equal(JSON.stringify(carolGetMcp.data).includes(secretPayload), false);

  const carolList = await gw.callService<{ items: unknown[] }>(
    'list_trial_workflow_receipts',
    { _organization: orgId, workflowId: wf.id },
    200,
    'carol-token',
  );
  assert.equal(carolList.items.length, 0, 'Unclear org editor MUST NOT see classified receipt metadata in listReceipts');

  // 5. eve (edit_definition + evolve-suite clearance, WITHOUT view_objects) MUST receive 403 on get and empty list!
  const eveGet = await gw.callService<any>(
    'get_trial_workflow_receipt',
    { _organization: orgId, receiptId: receipt.receiptId },
    403,
    'eve-token',
  );
  assert.equal(JSON.stringify(eveGet).includes(secretPayload), false);
  const eveList = await gw.callService<{ items: unknown[] }>(
    'list_trial_workflow_receipts',
    { _organization: orgId, workflowId: wf.id },
    200,
    'eve-token',
  );
  assert.equal(eveList.items.length, 0);

  // 6. alice AND dave (cleared org members with edit_definition + view_objects + evolve-suite) read the full receipt cleanly (200)!
  const aliceGet = await gw.callService<any>(
    'get_trial_workflow_receipt',
    { _organization: orgId, receiptId: receipt.receiptId },
    200,
    'alice-token',
  );
  assert.deepEqual(aliceGet, receipt);
  const daveGetMcp = await gw.callMcpTool<any>(
    'ontology_get_trial_workflow_receipt',
    { _organization: orgId, receiptId: receipt.receiptId },
    'dave-token',
  );
  assert.equal(daveGetMcp.isError, undefined, JSON.stringify(daveGetMcp.data));
  assert.deepEqual(daveGetMcp.data, receipt);
  const daveList = await gw.callService<{ items: Array<{ receiptId: string }> }>(
    'list_trial_workflow_receipts',
    { _organization: orgId, workflowId: wf.id },
    200,
    'dave-token',
  );
  assert.equal(daveList.items.length, 1);
  assert.equal(daveList.items[0]!.receiptId, receipt.receiptId);

  // 7. [P1-2C] Legacy/NULL provenance rows (classification=NULL or access_context=NULL) MUST fail closed (403) and be excluded from listReceipts!
  await f.db.query(
    `UPDATE ${f.db.schema}.workflow_trial_receipts SET classification=NULL, access_context=NULL WHERE id=$1`,
    [receipt.receiptId],
  );
  await gw.callService('get_trial_workflow_receipt', { _organization: orgId, receiptId: receipt.receiptId }, 403, 'carol-token');
  await gw.callService('get_trial_workflow_receipt', { _organization: orgId, receiptId: receipt.receiptId }, 403, 'eve-token');
  await gw.callService('get_trial_workflow_receipt', { _organization: orgId, receiptId: receipt.receiptId }, 403, 'alice-token');
  const legacyAliceMcp = await gw.callMcpTool<any>(
    'ontology_get_trial_workflow_receipt',
    { _organization: orgId, receiptId: receipt.receiptId },
    'alice-token',
  );
  assert.equal(legacyAliceMcp.isError, true);
  assert.equal(JSON.stringify(legacyAliceMcp.data).includes(secretPayload), false);
  const legacyAliceList = await gw.callService<{ items: unknown[] }>(
    'list_trial_workflow_receipts',
    { _organization: orgId, workflowId: wf.id },
    200,
    'alice-token',
  );
  assert.equal(legacyAliceList.items.length, 0, 'NULL classification/access_context receipt MUST be excluded from listReceipts');
  const legacyCarolList = await gw.callService<{ items: unknown[] }>(
    'list_trial_workflow_receipts',
    { _organization: orgId, workflowId: wf.id },
    200,
    'carol-token',
  );
  assert.equal(legacyCarolList.items.length, 0, 'NULL classification/access_context receipt MUST be excluded from carol listReceipts');
});

test('11. [P2-1 & P2-2] AI FDE Evolve proxy strict payload validation, scoped /evolve/runs list filtering, and malformed percent-encoding 400 (0 upstream requests)', async t => {
  const f = await setupEvolveInstallation(t);
  const upstreamCalls: Array<{ method: string; url: string; body: unknown }> = [];
  const upstreamServer = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk);
    const rawBody = Buffer.concat(chunks).toString('utf8');
    const jsonBody = rawBody ? JSON.parse(rawBody) : undefined;
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    upstreamCalls.push({ method: req.method ?? 'GET', url: url.pathname + url.search, body: jsonBody });
    res.writeHead(200, { 'content-type': 'application/json' });
    if (req.method === 'GET' && url.pathname === '/api/evolve/runs') {
      res.end(JSON.stringify({
        items: [
          { id: 'run-in-scope', target: { mcp_server_id: 'mcp-foundry-1', target_ontology: f.model.document.id }, status: 'running' },
          { id: 'run-foreign-mcp', target: { mcp_server_id: 'mcp-other-tenant', target_ontology: f.model.document.id }, status: 'running' },
          { id: 'run-foreign-onto', target: { mcp_server_id: 'mcp-foundry-1', target_ontology: 'OtherOntology' }, status: 'running' },
        ],
      }));
      return;
    }
    res.end(JSON.stringify({ ok: true }));
  });
  upstreamServer.listen(0, '127.0.0.1');
  await once(upstreamServer, 'listening');
  t.after(() => new Promise<void>(resolve => upstreamServer.close(() => resolve())));
  const upstreamUrl = `http://127.0.0.1:${(upstreamServer.address() as AddressInfo).port}`;

  const gw = await startGateway(t, f, {
    aiFde: {
      baseUrl: upstreamUrl,
      token: 'upstream-op-token',
      defaultMcpServerId: 'mcp-foundry-1',
      defaultOntology: f.model.document.id,
      outboxReconcileIntervalMs: 0,
    },
  });

  // P2-1: Reject forged nested target.base_url & cross-server target.mcp_server_id with 400 and 0 upstream requests!
  for (const [path, body] of [
    ['/workbench/aifde/evolve/runs', { target: { workflow_id: randomUUID(), base_revision: '1', base_url: 'http://169.254.169.254/latest/meta-data/' } }],
    ['/workbench/aifde/evolve/runs/preview-brief', { target: { workflow_id: randomUUID(), base_revision: '1', base_url: 'http://127.0.0.1:9999' } }],
    ['/workbench/aifde/evolve/runs', { target: { workflow_id: randomUUID(), base_revision: '1', mcp_server_id: 'evil-other-server' } }],
    ['/workbench/aifde/evolve/runs/preview-brief', { target: { workflow_id: randomUUID(), base_revision: '1', mcp_server_id: 'evil-other-server' } }],
    ['/workbench/aifde/evolve/runs/run-1/execute', { base_url: 'http://169.254.169.254/' }],
    ['/workbench/aifde/proposals/prop-1/verify-apply', { base_url: 'http://169.254.169.254/' }],
    ['/workbench/aifde/proposals/prop-1/verify-apply', { unexpected_field: 'forged' }],
    [
      '/workbench/aifde/evolve/runs',
      (() => {
        let deep: Record<string, unknown> = { base_url: 'http://169.254.169.254/' };
        for (let i = 0; i < 15; i += 1) deep = { nested: deep };
        return { target: { workflow_id: randomUUID(), base_revision: '1' }, extra: deep };
      })(),
    ],
  ] as const) {
    const res = await fetch(`${gw.origin}${path}`, {
      method: 'POST',
      headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
      body: JSON.stringify(body),
    });
    assert.equal(res.status, 400, `Expected 400 for forged payload on ${path}`);
  }

  // P2-2: Malformed percent-encoding (%C0%AE, %ZZ) MUST return structured 400 (NEVER 500) with 0 upstream requests!
  for (const [method, path] of [
    ['GET', '/workbench/aifde/evolve/runs/%C0%AE'],
    ['GET', '/workbench/aifde/evolve/runs/%C0%AE/graph'],
    ['POST', '/workbench/aifde/evolve/runs/%C0%AE/execute'],
    ['POST', '/workbench/aifde/proposals/%C0%AE/verify-apply'],
    ['GET', '/workbench/aifde/proposals/%ZZ'],
  ] as const) {
    const res = await fetch(`${gw.origin}${path}`, {
      method,
      headers: { authorization: `Bearer ${token}`, ...(method === 'POST' ? { 'content-type': 'application/json' } : {}) },
      ...(method === 'POST' ? { body: JSON.stringify({}) } : {}),
    });
    assert.equal(res.status, 400, `Expected 400 (not 500) for malformed percent-encoding on ${method} ${path}`);
    const body = (await res.json()) as { error?: string };
    assert.ok(typeof body.error === 'string' && body.error.length > 0);
  }
  assert.equal(upstreamCalls.length, 0, 'All rejected P2-1 and P2-2 probes MUST trigger 0 upstream requests');

  // P2-1: GET /evolve/runs applies filterScopedAiFdeResponse to strip cross-server & cross-ontology runs!
  const listRes = await fetch(`${gw.origin}/workbench/aifde/evolve/runs`, {
    headers: { authorization: `Bearer ${token}` },
  });
  assert.equal(listRes.status, 200);
  const listBody = (await listRes.json()) as { items: Array<{ id: string }> };
  assert.deepEqual(listBody.items.map(item => item.id), ['run-in-scope']);
});

test('12. [P1-2A/2B/2C] FORCE RLS full trial provenance: blocks A1/A2 assertions, B1/B2 evalFunctions, B3 agent tools, D1/D2 deleted live objects, and partial NULL provenance while preserving JCS digests & synthetic fixtures', async t => {
  setPublishedMode(t);
  const f = await fixture();
  t.after(f.close);

  const anyRefParam = {
    type: 'object',
    properties: { type: { type: 'string' }, id: { type: 'string' } },
    required: ['type', 'id'],
    additionalProperties: false,
  } as const;
  const docObjectParam = {
    type: 'object',
    properties: { type: { const: 'ClassifiedDoc' }, id: { type: 'string' } },
    required: ['type', 'id'],
    additionalProperties: false,
  } as const;

  const document = structuredClone(f.model.document);
  document.version = '3';
  document.objectTypes = [
    {
      apiName: 'TestRecord',
      displayName: 'TestRecord',
      description: 'Policy-bound record with row-level team access',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        name: { description: 'Name', required: true, schema: { type: 'string' } },
        team: { description: 'Team policy key', required: false, schema: { type: 'string' } },
      },
      interfaces: {},
    },
    {
      apiName: 'Dossier',
      displayName: 'Dossier',
      description: 'Restricted type without view_objects grant for carol',
      primaryKey: 'id',
      titleProperty: 'title',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        title: { description: 'Title', required: true, schema: { type: 'string' } },
        secretBody: { description: 'Secret dossier content', required: true, schema: { type: 'string' } },
      },
      interfaces: {},
    },
    {
      apiName: 'Vault',
      displayName: 'Vault',
      description: 'Type with property_security on secretCode',
      primaryKey: 'id',
      titleProperty: 'label',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        label: { description: 'Label', required: true, schema: { type: 'string' } },
        secretCode: { description: 'Protected vault code', required: true, schema: { type: 'string' } },
      },
      interfaces: {},
    },
    {
      apiName: 'ClassifiedDoc',
      displayName: 'ClassifiedDoc',
      description: 'Dynamic classificationProperty type WITHOUT object_policies',
      primaryKey: 'id',
      titleProperty: 'title',
      classificationProperty: 'secClass',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        title: { description: 'Title', required: true, schema: { type: 'string' } },
        secClass: {
          description: 'Dynamic row classification',
          required: false,
          schema: {
            type: 'object',
            properties: {
              sensitivity: { type: 'string' },
              compartments: { type: 'array', items: { type: 'string' } },
            },
            required: ['sensitivity'],
          },
        },
      },
      interfaces: {},
    },
  ];
  document.linkTypes = [];
  document.dataSources = [];
  document.functionTypes = [
    {
      apiName: 'ValidateEdit',
      description: 'Validates TestRecord edit',
      parameters: { type: 'object', properties: { object: objectParameter }, required: ['object'], additionalProperties: false },
      returns: { type: 'boolean' },
    },
    {
      apiName: 'ValidateDocEdit',
      description: 'Validates ClassifiedDoc edit',
      parameters: { type: 'object', properties: { object: docObjectParam }, required: ['object'], additionalProperties: false },
      returns: { type: 'boolean' },
    },
    {
      apiName: 'ScoreEditStruct',
      description: 'Eval function reading optional cross-object probeRef',
      parameters: {
        type: 'object',
        properties: {
          object: objectParameter,
          probeRef: anyRefParam,
        },
        required: ['object'],
        additionalProperties: false,
      },
      returns: { type: 'object' },
    },
    {
      apiName: 'InspectRef',
      description: 'Agent read helper reading an arbitrary object ref via context.objects.read',
      parameters: {
        type: 'object',
        properties: { ref: anyRefParam },
        required: ['ref'],
        additionalProperties: false,
      },
      returns: { type: 'object' },
    },
  ];
  document.actionTypes = [
    {
      apiName: 'StageEdit',
      description: 'Stage edit on TestRecord in Scenario',
      parameters: {
        type: 'object',
        properties: { object: objectParameter, revision: { type: 'integer' } },
        required: ['object', 'revision'],
        additionalProperties: false,
      },
      objectParameters: { object: 'TestRecord' },
      submissionCriteria: [],
      result: { type: 'TestRecord', id: { parameter: 'object', path: ['id'] } },
      rules: [
        {
          op: 'editObject',
          object: { parameter: 'object' },
          expectedRevision: { parameter: 'revision' },
          properties: { name: { literal: 'isolated edit' } },
        },
      ],
    },
    {
      apiName: 'MergeEdit',
      description: 'Merge TestRecord Scenario',
      parameters: {
        type: 'object',
        properties: { object: objectParameter, revision: { type: 'integer' }, scenarioId: { type: 'string' } },
        required: ['object', 'revision', 'scenarioId'],
        additionalProperties: false,
      },
      objectParameters: { object: 'TestRecord' },
      submissionCriteria: [],
      result: { type: 'TestRecord', id: { parameter: 'object', path: ['id'] } },
      rules: [
        {
          op: 'applyScenario',
          scenario: { parameter: 'scenarioId' },
          expectedRevision: { parameter: 'revision' },
          objectTypes: ['TestRecord'],
          linkTypes: [],
        },
      ],
    },
    {
      apiName: 'StageDocEdit',
      description: 'Stage edit on ClassifiedDoc in Scenario',
      parameters: {
        type: 'object',
        properties: { object: docObjectParam, revision: { type: 'integer' } },
        required: ['object', 'revision'],
        additionalProperties: false,
      },
      objectParameters: { object: 'ClassifiedDoc' },
      submissionCriteria: [],
      result: { type: 'ClassifiedDoc', id: { parameter: 'object', path: ['id'] } },
      rules: [
        {
          op: 'editObject',
          object: { parameter: 'object' },
          expectedRevision: { parameter: 'revision' },
          properties: { title: { literal: 'isolated doc edit' } },
        },
      ],
    },
    {
      apiName: 'MergeDocEdit',
      description: 'Merge ClassifiedDoc Scenario',
      parameters: {
        type: 'object',
        properties: { object: docObjectParam, revision: { type: 'integer' }, scenarioId: { type: 'string' } },
        required: ['object', 'revision', 'scenarioId'],
        additionalProperties: false,
      },
      objectParameters: { object: 'ClassifiedDoc' },
      submissionCriteria: [],
      result: { type: 'ClassifiedDoc', id: { parameter: 'object', path: ['id'] } },
      rules: [
        {
          op: 'applyScenario',
          scenario: { parameter: 'scenarioId' },
          expectedRevision: { parameter: 'revision' },
          objectTypes: ['ClassifiedDoc'],
          linkTypes: [],
        },
      ],
    },
  ];

  const capabilities = {
    ...assembleRuntime(
      f.db,
      document.functionTypes,
      new Map<string, FunctionHandler>([
        [
          'ValidateEdit',
          async (input, context) => {
            const obj = await context.objects.read(input.object as { type: string; id: string });
            return obj.properties.name === 'isolated edit';
          },
        ],
        [
          'ValidateDocEdit',
          async (input, context) => {
            const obj = await context.objects.read(input.object as { type: string; id: string });
            return obj.properties.title === 'isolated doc edit';
          },
        ],
        [
          'ScoreEditStruct',
          async (input, context) => {
            const target = await context.objects.read(input.object as { type: string; id: string });
            const probed = input.probeRef
              ? await context.objects.read(input.probeRef as { type: string; id: string })
              : target;
            const observedName = probed.properties.name ?? probed.properties.secretBody ?? probed.properties.secretCode ?? null;
            return { passed: target.properties.name === 'isolated edit', score: 1.0, observedName };
          },
        ],
        [
          'InspectRef',
          async (input, context) => {
            const read = await context.objects.read(input.ref as { type: string; id: string });
            return { ref: read.ref, properties: read.properties };
          },
        ],
      ]),
    ),
    projectTaskResult: (result: unknown) => result,
  };

  const parsedDoc = ontologySchema.safeParse(document);
  assert.ok(parsedDoc.success, JSON.stringify(parsedDoc.error?.issues));
  const model = await f.metadata.publish(document, capabilities, f.publisher);

  const orgId = 'acme';
  const orgOwner = `org:${orgId}`;
  await f.db.query(
    `INSERT INTO ${f.db.schema}.organizations(id, display_name, status, created_by)
     VALUES ($1, 'Acme Corp', 'active', 'alice') ON CONFLICT DO NOTHING`,
    [orgId],
  );
  for (const [member, role] of [['alice', 'admin'], ['carol', 'editor']] as const) {
    await f.db.query(
      `INSERT INTO ${f.db.schema}.organization_members(organization_id, member_owner, role, added_by)
       VALUES ($1, $2, $3, 'alice') ON CONFLICT DO NOTHING`,
      [orgId, member, role],
    );
  }

  // Row policy on TestRecord (team='public' OR group member of row.team), property_security on Vault.secretCode,
  // and intentionally NO object_policies on ClassifiedDoc (dynamic classificationProperty only!).
  await f.db.query(
    `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy)
     VALUES ($1, 'TestRecord', $2::jsonb)`,
    [
      document.id,
      JSON.stringify({
        read: {
          all: [],
          any: [
            { op: 'equals', property: 'team', value: 'public' },
            { op: 'member', property: 'team' },
          ],
        },
        properties: {},
      }),
    ],
  );
  await f.db.query(
    `INSERT INTO ${f.db.schema}.property_security(ontology, type, property)
     VALUES ($1, 'Vault', 'secretCode')`,
    [document.id],
  );

  // alice: manage_definition + view_objects on ALL 4 types + view_property on Vault/secretCode + group exec + marking evolve-suite
  await setGrants(f.db, 'alice', [
    ...businessGrants(model),
    { resource: document.id, permission: 'manage_definition' },
    { resource: `${document.id}/property/Vault/secretCode`, permission: 'view_property' },
  ]);
  await f.db.query(
    `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
     VALUES ('alice', 'group', 'exec'), ('alice', 'marking', $1)
     ON CONFLICT DO NOTHING`,
    [ownerClassification.compartments[0]],
  );

  // carol: edit_definition + view_objects on TestRecord, Vault, ClassifiedDoc ONLY (NO Dossier, NO Vault/secretCode, NO exec group, NO evolve-suite marking!)
  await setGrants(f.db, 'carol', [
    { resource: document.id, permission: 'edit_definition' },
    { resource: `${document.id}/object/TestRecord`, permission: 'view_objects' },
    { resource: `${document.id}/object/Vault`, permission: 'view_objects' },
    { resource: `${document.id}/object/ClassifiedDoc`, permission: 'view_objects' },
    { resource: `${document.id}/function/ValidateEdit`, permission: 'execute_function' },
    { resource: `${document.id}/function/ValidateDocEdit`, permission: 'execute_function' },
    { resource: `${document.id}/function/ScoreEditStruct`, permission: 'execute_function' },
    { resource: `${document.id}/function/InspectRef`, permission: 'execute_function' },
    { resource: `${document.id}/action/StageEdit`, permission: 'apply_action' },
    { resource: `${document.id}/action/MergeEdit`, permission: 'apply_action' },
    { resource: `${document.id}/action/StageDocEdit`, permission: 'apply_action' },
    { resource: `${document.id}/action/MergeDocEdit`, permission: 'apply_action' },
  ]);

  await setModelClearance(f.db, {
    owner: orgOwner,
    provider: baselineModel.provider,
    model: baselineModel.name,
    active: true,
    clearance: { sensitivity: 'CONFIDENTIAL', compartments: [...ownerClassification.compartments] },
  });

  const fixtureObj = { ...f, document, model, capabilities, grantClearance: async () => {} };
  const rlsDb = await createForceRlsDb(t, fixtureObj as unknown as Awaited<ReturnType<typeof setupEvolveInstallation>>);

  // Driver that stages edits and, when goal mentions INSPECT_SECRET_3, invokes agent tool evaluate_function(InspectRef) on TestRecord/secret-3!
  const driver: WorkflowLlmDriver = {
    model: baselineModel.name,
    provider: baselineModel.provider,
    supportedModels: [baselineModel],
    async run() {
      throw new Error('Expected runConfigured');
    },
    async runConfigured(prompt, tools, _signal, _configuration, authorizeSend) {
      await authorizeSend();
      const lines = prompt.split('\n');
      const payload = JSON.parse(lines[lines.length - 1]!) as {
        scenarioId: string;
        object: { type: string; id: string };
        revision: number;
        goal: string;
      };
      if (payload.goal.includes('INSPECT_SECRET_3')) {
        await tools.get('evaluate_function')!.invoke({
          function: 'InspectRef',
          scenarioId: payload.scenarioId,
          input: { ref: { type: 'TestRecord', id: 'secret-3' } },
        });
      }
      const actionName = payload.object.type === 'ClassifiedDoc' ? 'StageDocEdit' : 'StageEdit';
      await tools.get('apply_action')!.invoke({
        action: actionName,
        scenarioId: payload.scenarioId,
        input: { object: payload.object, revision: payload.revision },
      });
      await tools.get('submit_workflow_proposal')!.invoke({});
      return { inputTokens: 100, outputTokens: 40, totalTokens: 140, costUsd: 0.001, turns: 1 };
    },
  };

  const gw = await startGateway(t, fixtureObj as unknown as Awaited<ReturnType<typeof setupEvolveInstallation>>, {
    db: rlsDb,
    driver,
    extraTokens: {
      'alice-token': { owner: 'alice', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] },
      'carol-token': { owner: 'carol', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] },
    },
  });

  // Seed live org:acme objects under alice's org access.
  const aliceOrgAccess = (await rlsDb.withOwner('alice', () =>
    Access.load(rlsDb, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] }, undefined, [document.id]),
  )).forOrganization(orgId);
  const seedObjects = new Objects(rlsDb, model, aliceOrgAccess);
  const secretRowPolicyPayload = 'TOP-SECRET-ROWPOLICY-9903';
  const secretDossierPayload = 'TOP-SECRET-DOSSIER-9904';
  const secretVaultPayload = 'TOP-SECRET-VAULT-9905';
  const deletedDocPayload = 'DELETED-CLASSIFIEDDOC-9909';
  const deletedRecordPayload = 'TEMP-DELETE-RECORD-9910';

  await rlsDb.withOwner('alice', async () => {
    await seedObjects.create({ type: 'TestRecord', id: 'public-1' }, { id: 'public-1', team: 'public', name: 'public-1' });
    await seedObjects.create({ type: 'TestRecord', id: 'secret-3' }, { id: 'secret-3', team: 'exec', name: secretRowPolicyPayload });
    await seedObjects.create({ type: 'TestRecord', id: 'temp-delete' }, { id: 'temp-delete', team: 'public', name: deletedRecordPayload });
    await seedObjects.create({ type: 'Dossier', id: 'd-1' }, { id: 'd-1', title: 'd-1', secretBody: secretDossierPayload });
    await seedObjects.create({ type: 'Vault', id: 'v-1' }, { id: 'v-1', label: 'v-1', secretCode: secretVaultPayload });
    await seedObjects.create(
      { type: 'ClassifiedDoc', id: 'cd-del-1' },
      { id: 'cd-del-1', title: deletedDocPayload, secClass: { sensitivity: 'INTERNAL', compartments: [] } },
    );
  });

  const saveAndPublishWf = async (name: string, opts: { target: string; action: string; merge: string; validate: string; goal: string; fns: string[] }) => {
    const wf = await gw.callService<{ id: string; revision: number }>(
      'save_workflow',
      {
        _organization: orgId,
        name,
        steps: [],
        proposal: {
          name: 'ProposeEdit',
          goal: opts.goal,
          actions: [opts.action],
          functions: opts.fns,
          mergeAction: opts.merge,
          mergeObjectParameter: 'object',
          validation: { function: opts.validate, objectParameter: 'object' },
          reviewers: ['independent-reviewer'],
          llm: baselineLlm,
        },
      },
      200,
      'alice-token',
    );
    await gw.callService('publish_workflow', { _organization: orgId, id: wf.id, revision: 1, targetType: opts.target }, 200, 'alice-token');
    return wf;
  };

  const wfRecord = await saveAndPublishWf('Record Trial WF', {
    target: 'TestRecord',
    action: 'StageEdit',
    merge: 'MergeEdit',
    validate: 'ValidateEdit',
    goal: baseGoal,
    fns: ['ValidateEdit', 'InspectRef'],
  });
  const wfAgentTool = await saveAndPublishWf('Agent Tool Trial WF', {
    target: 'TestRecord',
    action: 'StageEdit',
    merge: 'MergeEdit',
    validate: 'ValidateEdit',
    goal: 'INSPECT_SECRET_3 before staging edit.',
    fns: ['ValidateEdit', 'InspectRef'],
  });
  const wfDoc = await saveAndPublishWf('Doc Trial WF', {
    target: 'ClassifiedDoc',
    action: 'StageDocEdit',
    merge: 'MergeDocEdit',
    validate: 'ValidateDocEdit',
    goal: 'Edit the classified doc in Scenario.',
    fns: ['ValidateDocEdit'],
  });

  const assertCarolBlocked = async (label: string, workflowId: string, receiptId: string, secretNeedle: string) => {
    const httpGet = await gw.callService<any>(
      'get_trial_workflow_receipt',
      { _organization: orgId, receiptId },
      403,
      'carol-token',
    );
    assert.equal(JSON.stringify(httpGet).includes(secretNeedle), false, `${label}: HTTP 403 body must not leak secret`);

    const mcpGet = await gw.callMcpTool<any>(
      'ontology_get_trial_workflow_receipt',
      { _organization: orgId, receiptId },
      'carol-token',
    );
    assert.equal(mcpGet.isError, true, `${label}: MCP getReceipt must return isError=true`);
    assert.equal(JSON.stringify(mcpGet.data).includes(secretNeedle), false, `${label}: MCP error must not leak secret`);

    const httpList = await gw.callService<{ items: Array<{ receiptId: string }> }>(
      'list_trial_workflow_receipts',
      { _organization: orgId, workflowId },
      200,
      'carol-token',
    );
    assert.equal(
      httpList.items.some(item => item.receiptId === receiptId),
      false,
      `${label}: HTTP listReceipts must exclude unauthorized receipt ${receiptId}`,
    );

    const mcpList = await gw.callMcpTool<{ items: Array<{ receiptId: string }> }>(
      'ontology_list_trial_workflow_receipts',
      { _organization: orgId, workflowId },
      'carol-token',
    );
    assert.equal(mcpList.isError, undefined);
    assert.equal(
      mcpList.data.items.some(item => item.receiptId === receiptId),
      false,
      `${label}: MCP listReceipts must exclude unauthorized receipt ${receiptId}`,
    );
  };

  const assertAliceReadableWithIntactDigests = async (label: string, receipt: any) => {
    const got = await gw.callService<any>(
      'get_trial_workflow_receipt',
      { _organization: orgId, receiptId: receipt.receiptId },
      200,
      'alice-token',
    );
    assert.deepEqual(got, receipt, `${label}: alice must read exact persisted receipt`);
    assert.equal(got.configDigest, receipt.configDigest);
    assert.equal(got.inputDigest, receipt.inputDigest);
    assert.equal(got.resultDigest, receipt.resultDigest);
    assert.equal(got.receiptDigest, receipt.receiptDigest);
    assert.equal(
      got.receiptDigest,
      jcsDigest({
        version: 'mdn-workflow-trial-receipt-v1',
        receiptId: got.receiptId,
        ontology: got.ontology,
        release: got.release,
        workflowId: got.workflowId,
        baseRevision: got.baseRevision,
        inputDigest: got.inputDigest,
        resultDigest: got.resultDigest,
      }),
      `${label}: JCS receiptDigest must remain byte-identical`,
    );
  };

  // Exploit A1: object_property assertion reading row-policy TestRecord/secret-3 (team='exec').
  const receiptA1 = await gw.callService<any>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wfRecord.id,
      baseRevision: 1,
      cases: [{
        name: 'a1-row-policy',
        object: { type: 'TestRecord', id: 'public-1' },
        assertions: [{ kind: 'object_property', object: { type: 'TestRecord', id: 'secret-3' }, property: 'name', exists: true }],
      }],
    },
    200,
    'alice-token',
  );
  assert.ok(JSON.stringify(receiptA1).includes(secretRowPolicyPayload));
  await assertAliceReadableWithIntactDigests('A1', receiptA1);
  await assertCarolBlocked('A1', wfRecord.id, receiptA1.receiptId, secretRowPolicyPayload);

  // Exploit A2: object_property assertion reading unauthorized type Dossier/d-1.
  const receiptA2 = await gw.callService<any>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wfRecord.id,
      baseRevision: 1,
      cases: [{
        name: 'a2-unauthorized-type',
        object: { type: 'TestRecord', id: 'public-1' },
        assertions: [{ kind: 'object_property', object: { type: 'Dossier', id: 'd-1' }, property: 'secretBody', exists: true }],
      }],
    },
    200,
    'alice-token',
  );
  assert.ok(JSON.stringify(receiptA2).includes(secretDossierPayload));
  await assertAliceReadableWithIntactDigests('A2', receiptA2);
  await assertCarolBlocked('A2', wfRecord.id, receiptA2.receiptId, secretDossierPayload);

  // Property security check: object_property assertion reading protected Vault/v-1.secretCode.
  const receiptPropSec = await gw.callService<any>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wfRecord.id,
      baseRevision: 1,
      cases: [{
        name: 'prop-sec-vault',
        object: { type: 'TestRecord', id: 'public-1' },
        assertions: [{ kind: 'object_property', object: { type: 'Vault', id: 'v-1' }, property: 'secretCode', exists: true }],
      }],
    },
    200,
    'alice-token',
  );
  assert.ok(JSON.stringify(receiptPropSec).includes(secretVaultPayload));
  await assertAliceReadableWithIntactDigests('Vault property_security', receiptPropSec);
  await assertCarolBlocked('Vault property_security', wfRecord.id, receiptPropSec.receiptId, secretVaultPayload);

  // Exploit B1: evalFunctions (ScoreEditStruct) reading row-policy TestRecord/secret-3.
  const receiptB1 = await gw.callService<any>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wfRecord.id,
      baseRevision: 1,
      cases: [{
        name: 'b1-evalfn-row-policy',
        object: { type: 'TestRecord', id: 'public-1' },
        evalFunctions: [{ functionName: 'ScoreEditStruct', input: { probeRef: { type: 'TestRecord', id: 'secret-3' } } }],
      }],
    },
    200,
    'alice-token',
  );
  assert.ok(JSON.stringify(receiptB1).includes(secretRowPolicyPayload));
  await assertAliceReadableWithIntactDigests('B1', receiptB1);
  await assertCarolBlocked('B1', wfRecord.id, receiptB1.receiptId, secretRowPolicyPayload);

  // Exploit B2: evalFunctions (ScoreEditStruct) reading unauthorized type Dossier/d-1.
  const receiptB2 = await gw.callService<any>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wfRecord.id,
      baseRevision: 1,
      cases: [{
        name: 'b2-evalfn-dossier',
        object: { type: 'TestRecord', id: 'public-1' },
        evalFunctions: [{ functionName: 'ScoreEditStruct', input: { probeRef: { type: 'Dossier', id: 'd-1' } } }],
      }],
    },
    200,
    'alice-token',
  );
  assert.ok(JSON.stringify(receiptB2).includes(secretDossierPayload));
  await assertAliceReadableWithIntactDigests('B2', receiptB2);
  await assertCarolBlocked('B2', wfRecord.id, receiptB2.receiptId, secretDossierPayload);

  // Exploit B3: Agent tool evaluate_function (InspectRef) reading TestRecord/secret-3 into toolTrace.
  const receiptB3 = await gw.callService<any>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wfAgentTool.id,
      baseRevision: 1,
      cases: [{
        name: 'b3-agent-tool-read',
        object: { type: 'TestRecord', id: 'public-1' },
      }],
    },
    200,
    'alice-token',
  );
  assert.ok(JSON.stringify(receiptB3.results[0].toolTrace).includes(secretRowPolicyPayload));
  await assertAliceReadableWithIntactDigests('B3', receiptB3);
  await assertCarolBlocked('B3', wfAgentTool.id, receiptB3.receiptId, secretRowPolicyPayload);

  // Exploit D1: Dynamic-classification ClassifiedDoc (NO object_policies) -> tighten to CONFIDENTIAL/evolve-suite -> DELETE!
  const receiptD1 = await gw.callService<any>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wfDoc.id,
      baseRevision: 1,
      cases: [{
        name: 'd1-dynamic-cls-delete',
        object: { type: 'ClassifiedDoc', id: 'cd-del-1' },
      }],
    },
    200,
    'alice-token',
  );
  assert.ok(JSON.stringify(receiptD1).includes(deletedDocPayload));
  await assertAliceReadableWithIntactDigests('D1 pre-delete', receiptD1);
  // Tighten dynamic classification first, then delete live ClassifiedDoc/cd-del-1.
  await rlsDb.withOwner('alice', async () => {
    const liveDoc = await seedObjects.read({ type: 'ClassifiedDoc', id: 'cd-del-1' });
    await seedObjects.edit(
      { type: 'ClassifiedDoc', id: 'cd-del-1' },
      liveDoc.revision,
      { secClass: { sensitivity: 'CONFIDENTIAL', compartments: [...ownerClassification.compartments] } },
    );
  });
  await assertCarolBlocked('D1 tightened-before-delete', wfDoc.id, receiptD1.receiptId, deletedDocPayload);
  await rlsDb.withOwner('alice', async () => {
    const liveDoc = await seedObjects.read({ type: 'ClassifiedDoc', id: 'cd-del-1' });
    await seedObjects.remove({ type: 'ClassifiedDoc', id: 'cd-del-1' }, liveDoc.revision);
  });
  await assertCarolBlocked('D1 deleted-after-tighten', wfDoc.id, receiptD1.receiptId, deletedDocPayload);

  // Exploit D2: Policy-bound TestRecord/temp-delete -> DELETE live object -> BOTH getReceipt (403) AND listReceipts (excluded)!
  const receiptD2 = await gw.callService<any>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wfRecord.id,
      baseRevision: 1,
      cases: [{
        name: 'd2-policy-record-delete',
        object: { type: 'TestRecord', id: 'temp-delete' },
      }],
    },
    200,
    'alice-token',
  );
  assert.ok(JSON.stringify(receiptD2).includes(deletedRecordPayload));
  await assertAliceReadableWithIntactDigests('D2 pre-delete', receiptD2);
  await rlsDb.withOwner('alice', async () => {
    const liveRec = await seedObjects.read({ type: 'TestRecord', id: 'temp-delete' });
    await seedObjects.remove({ type: 'TestRecord', id: 'temp-delete' }, liveRec.revision);
  });
  await assertCarolBlocked('D2 deleted-record', wfRecord.id, receiptD2.receiptId, deletedRecordPayload);

  // Non-regression: scenario-created synthetic fixture object (never in live objects!) on policy-bound TestRecord MUST still allow authorized reads (200) & listReceipts!
  const receiptSynthetic = await gw.callService<any>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wfRecord.id,
      baseRevision: 1,
      cases: [{
        name: 'synthetic-fixture-ok',
        fixtureEdits: [{
          op: 'create',
          object: { type: 'TestRecord', id: 'synth-only-1' },
          properties: { id: 'synth-only-1', team: 'public', name: 'synthetic-initial' },
        }],
        assertions: [{ kind: 'object_property', property: 'name', equals: 'isolated edit' }],
      }],
    },
    200,
    'alice-token',
  );
  await assertAliceReadableWithIntactDigests('Synthetic fixture alice', receiptSynthetic);
  const carolSyntheticGet = await gw.callService<any>(
    'get_trial_workflow_receipt',
    { _organization: orgId, receiptId: receiptSynthetic.receiptId },
    200,
    'carol-token',
  );
  assert.deepEqual(carolSyntheticGet, receiptSynthetic, 'carol must read authorized public synthetic fixture receipt (200)');
  const carolSyntheticList = await gw.callService<{ items: Array<{ receiptId: string }> }>(
    'list_trial_workflow_receipts',
    { _organization: orgId, workflowId: wfRecord.id },
    200,
    'carol-token',
  );
  assert.deepEqual(
    carolSyntheticList.items.map(item => item.receiptId),
    [receiptSynthetic.receiptId],
    'carol listReceipts must contain ONLY the authorized synthetic fixture receipt (0 leaked unauthorized/deleted receipts)',
  );

  // [P1-2C] Partial NULL provenance: classification=NULL OR access_context=NULL MUST both fail closed (403 & excluded from list)!
  await f.db.query(
    `UPDATE ${f.db.schema}.workflow_trial_receipts SET access_context=NULL WHERE id=$1`,
    [receiptSynthetic.receiptId],
  );
  await gw.callService('get_trial_workflow_receipt', { _organization: orgId, receiptId: receiptSynthetic.receiptId }, 403, 'alice-token');
  await assertCarolBlocked('NULL access_context', wfRecord.id, receiptSynthetic.receiptId, 'synthetic-initial');
});

test('13. [P1-3A/P1-3B] FORCE RLS trial receipt authorization closes per-row property policy query/where+select bypass (5c), absent-property assertion bypass (5d), read_source matchesSource bypass (5e), and captured-read fail-closed cap', async t => {
  setPublishedMode(t);
  const f = await fixture();
  t.after(f.close);

  const anyRefParam = {
    type: 'object',
    properties: { type: { type: 'string' }, id: { type: 'string' } },
    required: ['type', 'id'],
    additionalProperties: false,
  } as const;

  const document = structuredClone(f.model.document);
  document.version = '4';
  document.objectTypes = [
    {
      apiName: 'TestRecord',
      displayName: 'TestRecord',
      description: 'Public/team record for source match & baseline trials',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        name: { description: 'Name', required: true, schema: { type: 'string' } },
        team: { description: 'Team', required: false, schema: { type: 'string' } },
      },
      interfaces: {},
    },
    {
      apiName: 'PropPolicyRecord',
      displayName: 'PropPolicyRecord',
      description: 'Record with per-row object_policies.properties.secretNote gated on team=exec',
      primaryKey: 'id',
      titleProperty: 'id',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        team: { description: 'Team policy key', required: true, schema: { type: 'string' } },
        secretNote: { description: 'Optional secret note protected by per-row property policy', required: false, schema: { type: 'string' } },
      },
      interfaces: {},
    },
    {
      apiName: 'CertifiedRecord',
      displayName: 'CertifiedRecord',
      description: 'Record backed by RestrictedSource (isolated from TestRecord writes so 5c/5d never trigger read_source)',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        name: { description: 'Name', required: true, schema: { type: 'string' } },
      },
      interfaces: {},
    },
  ];
  document.linkTypes = [];
  document.functionTypes = [
    {
      apiName: 'ValidateEdit',
      description: 'Validates TestRecord edit',
      parameters: { type: 'object', properties: { object: objectParameter }, required: ['object'], additionalProperties: false },
      returns: { type: 'boolean' },
    },
    {
      apiName: 'FetchRestrictedSource',
      description: 'Provider backing RestrictedSource datasource',
      parameters: { type: 'object', properties: {}, additionalProperties: false },
      returns: { type: 'array', items: { type: 'object' } },
      source: 'RestrictedSource',
    },
    {
      apiName: 'QuerySecretNoteOnlyId',
      description: 'Eval function querying PropPolicyRecord by where.secretNote while selecting only id (or empty select)',
      parameters: {
        type: 'object',
        properties: {
          object: objectParameter,
          probeSecret: { type: 'string' },
          emptySelect: { type: 'boolean' },
        },
        required: ['object', 'probeSecret'],
        additionalProperties: false,
      },
      returns: { type: 'object' },
    },
    {
      apiName: 'CheckRestrictedSourceMatch',
      description: 'Eval function calling context.objects.matchesSource against RestrictedSource',
      parameters: {
        type: 'object',
        properties: {
          object: objectParameter,
          sourceRef: anyRefParam,
        },
        required: ['object', 'sourceRef'],
        additionalProperties: false,
      },
      returns: { type: 'object' },
    },
  ];
  document.dataSources = [
    {
      apiName: 'RestrictedSource',
      objectType: 'CertifiedRecord',
      function: 'FetchRestrictedSource',
      properties: { id: 'id', name: 'name' },
    },
  ];
  document.actionTypes = [
    {
      apiName: 'StageEdit',
      description: 'Stage edit on TestRecord in Scenario',
      parameters: {
        type: 'object',
        properties: { object: objectParameter, revision: { type: 'integer' } },
        required: ['object', 'revision'],
        additionalProperties: false,
      },
      objectParameters: { object: 'TestRecord' },
      submissionCriteria: [],
      result: { type: 'TestRecord', id: { parameter: 'object', path: ['id'] } },
      rules: [
        {
          op: 'editObject',
          object: { parameter: 'object' },
          expectedRevision: { parameter: 'revision' },
          properties: { name: { literal: 'isolated edit' } },
        },
      ],
    },
    {
      apiName: 'MergeEdit',
      description: 'Merge TestRecord Scenario',
      parameters: {
        type: 'object',
        properties: { object: objectParameter, revision: { type: 'integer' }, scenarioId: { type: 'string' } },
        required: ['object', 'revision', 'scenarioId'],
        additionalProperties: false,
      },
      objectParameters: { object: 'TestRecord' },
      submissionCriteria: [],
      result: { type: 'TestRecord', id: { parameter: 'object', path: ['id'] } },
      rules: [
        {
          op: 'applyScenario',
          scenario: { parameter: 'scenarioId' },
          expectedRevision: { parameter: 'revision' },
          objectTypes: ['TestRecord'],
          linkTypes: [],
        },
      ],
    },
  ];

  const capabilities = {
    ...assembleRuntime(
      f.db,
      document.functionTypes,
      new Map<string, FunctionHandler>([
        [
          'ValidateEdit',
          async (input, context) => {
            const obj = await context.objects.read(input.object as { type: string; id: string });
            return obj.properties.name === 'isolated edit';
          },
        ],
        [
          'FetchRestrictedSource',
          async () => [],
        ],
        [
          'QuerySecretNoteOnlyId',
          async (input, context) => {
            const target = await context.objects.read(input.object as { type: string; id: string });
            const matched = await context.objects.query({
              type: 'PropPolicyRecord',
              where: { secretNote: String(input.probeSecret) },
              select: input.emptySelect ? [] : ['id'],
            });
            return {
              passed: target.properties.name === 'isolated edit',
              score: matched.items.length > 0 ? 1.0 : 0.0,
              matchedIds: matched.items.map(item => item.ref.id),
            };
          },
        ],
        [
          'CheckRestrictedSourceMatch',
          async (input, context) => {
            const target = await context.objects.read(input.object as { type: string; id: string });
            const sourceRef = input.sourceRef as { type: string; id: string };
            const certified = await context.objects.matchesSource(sourceRef, 'RestrictedSource');
            return {
              passed: target.properties.name === 'isolated edit' && certified,
              score: certified ? 1.0 : 0.0,
              certified,
            };
          },
        ],
      ]),
      new Map([
        [
          'RestrictedSource',
          {
            async assertCurrent() {},
            async apply() {
              throw new Error('Unexpected Source projection');
            },
          },
        ],
      ]),
    ),
    projectTaskResult: (result: unknown) => result,
  };

  const parsedDoc = ontologySchema.safeParse(document);
  assert.ok(parsedDoc.success, JSON.stringify(parsedDoc.error?.issues));
  const model = await f.metadata.publish(document, capabilities, f.publisher);

  const orgId = 'acme';
  const orgOwner = `org:${orgId}`;
  await f.db.query(
    `INSERT INTO ${f.db.schema}.organizations(id, display_name, status, created_by)
     VALUES ($1, 'Acme Corp', 'active', 'alice') ON CONFLICT DO NOTHING`,
    [orgId],
  );
  for (const [member, role] of [['alice', 'admin'], ['carol', 'editor']] as const) {
    await f.db.query(
      `INSERT INTO ${f.db.schema}.organization_members(organization_id, member_owner, role, added_by)
       VALUES ($1, $2, $3, 'alice') ON CONFLICT DO NOTHING`,
      [orgId, member, role],
    );
  }

  // Per-row property policy on PropPolicyRecord.secretNote: readable only if team='public' OR member of row.team.
  // Row-level read policy is intentionally unrestricted so carol CAN read PropPolicyRecord rows & ids!
  await f.db.query(
    `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy)
     VALUES ($1, 'PropPolicyRecord', $2::jsonb)`,
    [
      document.id,
      JSON.stringify({
        properties: {
          secretNote: {
            all: [],
            any: [
              { op: 'equals', property: 'team', value: 'public' },
              { op: 'member', property: 'team' },
            ],
          },
        },
      }),
    ],
  );

  // alice: full businessGrants (includes read_source on RestrictedSource) + manage_definition + exec group
  await setGrants(f.db, 'alice', [
    ...businessGrants(model),
    { resource: document.id, permission: 'manage_definition' },
  ]);
  await f.db.query(
    `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
     VALUES ('alice', 'group', 'exec')
     ON CONFLICT DO NOTHING`,
  );

  // carol: edit_definition + view_objects on TestRecord, PropPolicyRecord & CertifiedRecord + execute_function on all eval/validate functions + actions,
  // intentionally NO exec group AND NO read_source grant on RestrictedSource!
  await setGrants(f.db, 'carol', [
    { resource: document.id, permission: 'edit_definition' },
    { resource: `${document.id}/object/TestRecord`, permission: 'view_objects' },
    { resource: `${document.id}/object/PropPolicyRecord`, permission: 'view_objects' },
    { resource: `${document.id}/object/CertifiedRecord`, permission: 'view_objects' },
    { resource: `${document.id}/function/ValidateEdit`, permission: 'execute_function' },
    { resource: `${document.id}/function/QuerySecretNoteOnlyId`, permission: 'execute_function' },
    { resource: `${document.id}/function/CheckRestrictedSourceMatch`, permission: 'execute_function' },
    { resource: `${document.id}/action/StageEdit`, permission: 'apply_action' },
    { resource: `${document.id}/action/MergeEdit`, permission: 'apply_action' },
  ]);

  await setModelClearance(f.db, {
    owner: orgOwner,
    provider: baselineModel.provider,
    model: baselineModel.name,
    active: true,
    clearance: { sensitivity: 'CONFIDENTIAL', compartments: [...ownerClassification.compartments] },
  });

  const fixtureObj = { ...f, document, model, capabilities, grantClearance: async () => {} };
  const rlsDb = await createForceRlsDb(t, fixtureObj as unknown as Awaited<ReturnType<typeof setupEvolveInstallation>>);
  const { driver } = createSyntheticTrialDriver();
  const gw = await startGateway(t, fixtureObj as unknown as Awaited<ReturnType<typeof setupEvolveInstallation>>, {
    db: rlsDb,
    driver,
    extraTokens: {
      'alice-token': { owner: 'alice', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] },
      'carol-token': { owner: 'carol', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] },
    },
  });

  const aliceOrgAccess = (await rlsDb.withOwner('alice', () =>
    Access.load(rlsDb, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] }, undefined, [document.id]),
  )).forOrganization(orgId);
  const seedObjects = new Objects(rlsDb, model, aliceOrgAccess);
  const launchCode = 'LAUNCH-CODE-999';

  await rlsDb.withOwner('alice', async () => {
    await seedObjects.create({ type: 'TestRecord', id: 'public-1' }, { id: 'public-1', team: 'public', name: 'public-1' });
    await seedObjects.create({ type: 'CertifiedRecord', id: 'src-target' }, { id: 'src-target', name: 'certified-baseline' });
    await seedObjects.create({ type: 'PropPolicyRecord', id: 'p-exec' }, { id: 'p-exec', team: 'exec', secretNote: launchCode });
    await seedObjects.create({ type: 'PropPolicyRecord', id: 'p-empty' }, { id: 'p-empty', team: 'exec' });
    await seedObjects.create({ type: 'PropPolicyRecord', id: 'p-public' }, { id: 'p-public', team: 'public', secretNote: 'PUBLIC-NOTE-1' });
  });
  await f.db.query(
    `INSERT INTO ${f.db.schema}.source_values(projection, owner, type, id, source, properties, observed_at)
     VALUES ($1, $2, 'CertifiedRecord', 'src-target', 'RestrictedSource', $3::jsonb, now())`,
    [model.projection, orgOwner, JSON.stringify({ name: 'certified-baseline' })],
  );

  const wf = await gw.callService<{ id: string; revision: number }>(
    'save_workflow',
    {
      _organization: orgId,
      name: 'Round3 Guard WF',
      steps: [],
      proposal: {
        name: 'ProposeEdit',
        goal: baseGoal,
        actions: ['StageEdit'],
        functions: ['ValidateEdit'],
        mergeAction: 'MergeEdit',
        mergeObjectParameter: 'object',
        validation: { function: 'ValidateEdit', objectParameter: 'object' },
        reviewers: ['independent-reviewer'],
        llm: baselineLlm,
      },
    },
    200,
    'alice-token',
  );
  await gw.callService('publish_workflow', { _organization: orgId, id: wf.id, revision: 1, targetType: 'TestRecord' }, 200, 'alice-token');

  const assertCarolBlocked = async (
    label: string,
    receiptId: string,
    opts: { forbiddenNeedle?: string; expectedErrorSubstring: string },
  ) => {
    const httpGet = await gw.callService<any>(
      'get_trial_workflow_receipt',
      { _organization: orgId, receiptId },
      403,
      'carol-token',
    );
    assert.ok(
      String(httpGet.error ?? '').includes(opts.expectedErrorSubstring),
      `${label}: expected 403 error containing "${opts.expectedErrorSubstring}", got: ${JSON.stringify(httpGet)}`,
    );
    if (opts.forbiddenNeedle) {
      assert.equal(JSON.stringify(httpGet).includes(opts.forbiddenNeedle), false, `${label}: HTTP 403 must not leak secret`);
    }

    const mcpGet = await gw.callMcpTool<any>(
      'ontology_get_trial_workflow_receipt',
      { _organization: orgId, receiptId },
      'carol-token',
    );
    assert.equal(mcpGet.isError, true, `${label}: MCP getReceipt must return isError=true`);
    if (opts.forbiddenNeedle) {
      assert.equal(JSON.stringify(mcpGet.data).includes(opts.forbiddenNeedle), false, `${label}: MCP error must not leak secret`);
    }

    const httpList = await gw.callService<{ items: Array<{ receiptId: string }> }>(
      'list_trial_workflow_receipts',
      { _organization: orgId, workflowId: wf.id },
      200,
      'carol-token',
    );
    assert.equal(
      httpList.items.some(item => item.receiptId === receiptId),
      false,
      `${label}: HTTP listReceipts must exclude unauthorized receipt ${receiptId}`,
    );

    const mcpList = await gw.callMcpTool<{ items: Array<{ receiptId: string }> }>(
      'ontology_list_trial_workflow_receipts',
      { _organization: orgId, workflowId: wf.id },
      'carol-token',
    );
    assert.equal(mcpList.isError, undefined);
    assert.equal(
      mcpList.data.items.some(item => item.receiptId === receiptId),
      false,
      `${label}: MCP listReceipts must exclude unauthorized receipt ${receiptId}`,
    );
  };

  const assertAliceReadableWithIntactDigests = async (label: string, receipt: any) => {
    const got = await gw.callService<any>(
      'get_trial_workflow_receipt',
      { _organization: orgId, receiptId: receipt.receiptId },
      200,
      'alice-token',
    );
    assert.deepEqual(got, receipt, `${label}: alice must read exact persisted receipt`);
    assert.equal(
      got.receiptDigest,
      jcsDigest({
        version: 'mdn-workflow-trial-receipt-v1',
        receiptId: got.receiptId,
        ontology: got.ontology,
        release: got.release,
        workflowId: got.workflowId,
        baseRevision: got.baseRevision,
        inputDigest: got.inputDigest,
        resultDigest: got.resultDigest,
      }),
      `${label}: JCS receiptDigest must remain byte-identical`,
    );
  };

  // Exploit 5c: PropPolicyRecord per-row property policy bypass via query({ where: { secretNote: 'LAUNCH-CODE-999' }, select: ['id'] }) AND select: [].
  const receipt5c = await gw.callService<any>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wf.id,
      baseRevision: 1,
      cases: [{
        name: '5c-query-where-select-id',
        object: { type: 'TestRecord', id: 'public-1' },
        evalFunctions: [{ functionName: 'QuerySecretNoteOnlyId', input: { probeSecret: launchCode } }],
      }],
    },
    200,
    'alice-token',
  );
  assert.deepEqual(receipt5c.results[0].evalFunctions[0].output.matchedIds, ['p-exec']);
  await assertAliceReadableWithIntactDigests('5c select=[id]', receipt5c);
  await assertCarolBlocked('5c select=[id]', receipt5c.receiptId, {
    forbiddenNeedle: 'p-exec',
    expectedErrorSubstring: 'Property security denied',
  });

  const receipt5cEmptySelect = await gw.callService<any>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wf.id,
      baseRevision: 1,
      cases: [{
        name: '5c-query-where-select-empty',
        object: { type: 'TestRecord', id: 'public-1' },
        evalFunctions: [{ functionName: 'QuerySecretNoteOnlyId', input: { probeSecret: launchCode, emptySelect: true } }],
      }],
    },
    200,
    'alice-token',
  );
  assert.deepEqual(receipt5cEmptySelect.results[0].evalFunctions[0].output.matchedIds, ['p-exec']);
  await assertAliceReadableWithIntactDigests('5c select=[]', receipt5cEmptySelect);
  await assertCarolBlocked('5c select=[]', receipt5cEmptySelect.receiptId, {
    forbiddenNeedle: 'p-exec',
    expectedErrorSubstring: 'Property security denied',
  });

  // Exploit 5d: object_property assertion on absent optional secretNote on PropPolicyRecord/p-empty -> blocked BOTH before AND after secretNote is set!
  const receipt5d = await gw.callService<any>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wf.id,
      baseRevision: 1,
      cases: [{
        name: '5d-absent-optional-prop-policy',
        object: { type: 'TestRecord', id: 'public-1' },
        assertions: [{
          kind: 'object_property',
          object: { type: 'PropPolicyRecord', id: 'p-empty' },
          property: 'secretNote',
          exists: false,
        }],
      }],
    },
    200,
    'alice-token',
  );
  assert.equal(receipt5d.results[0].assertions[0].passed, true);
  await assertAliceReadableWithIntactDigests('5d before secretNote set', receipt5d);
  await assertCarolBlocked('5d before secretNote set', receipt5d.receiptId, {
    expectedErrorSubstring: 'Property security denied',
  });

  // Now set secretNote on live PropPolicyRecord/p-empty and re-verify BOTH alice (200) and carol (403 & excluded)!
  await rlsDb.withOwner('alice', async () => {
    const liveEmpty = await seedObjects.read({ type: 'PropPolicyRecord', id: 'p-empty' });
    await seedObjects.edit(
      { type: 'PropPolicyRecord', id: 'p-empty' },
      liveEmpty.revision,
      { secretNote: 'LATER-EXEC-SECRET-777' },
    );
  });
  await assertAliceReadableWithIntactDigests('5d after secretNote set', receipt5d);
  await assertCarolBlocked('5d after secretNote set', receipt5d.receiptId, {
    forbiddenNeedle: 'LATER-EXEC-SECRET-777',
    expectedErrorSubstring: 'Property security denied',
  });

  // Exploit 5e: evalFunction calling context.objects.matchesSource(..., 'RestrictedSource') -> carol lacks read_source -> 403 & excluded; alice -> 200!
  const receipt5e = await gw.callService<any>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wf.id,
      baseRevision: 1,
      cases: [{
        name: '5e-matches-source-read-source',
        object: { type: 'TestRecord', id: 'public-1' },
        evalFunctions: [{
          functionName: 'CheckRestrictedSourceMatch',
          input: { sourceRef: { type: 'CertifiedRecord', id: 'src-target' } },
        }],
      }],
    },
    200,
    'alice-token',
  );
  assert.equal(receipt5e.results[0].evalFunctions[0].output.certified, true);
  await assertAliceReadableWithIntactDigests('5e matchesSource', receipt5e);
  await assertCarolBlocked('5e matchesSource', receipt5e.receiptId, {
    expectedErrorSubstring: 'read_source',
  });

  // Non-regression: authorized public PropPolicyRecord/p-public receipt MUST remain readable (200) & listable by BOTH alice and carol!
  const receiptPublic = await gw.callService<any>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wf.id,
      baseRevision: 1,
      cases: [{
        name: 'public-prop-policy-ok',
        object: { type: 'TestRecord', id: 'public-1' },
        assertions: [{
          kind: 'object_property',
          object: { type: 'PropPolicyRecord', id: 'p-public' },
          property: 'secretNote',
          equals: 'PUBLIC-NOTE-1',
        }],
      }],
    },
    200,
    'alice-token',
  );
  await assertAliceReadableWithIntactDigests('Public PropPolicyRecord alice', receiptPublic);
  const carolPublicGet = await gw.callService<any>(
    'get_trial_workflow_receipt',
    { _organization: orgId, receiptId: receiptPublic.receiptId },
    200,
    'carol-token',
  );
  assert.deepEqual(carolPublicGet, receiptPublic, 'carol must read authorized public PropPolicyRecord receipt (200)');
  const carolPublicList = await gw.callService<{ items: Array<{ receiptId: string }> }>(
    'list_trial_workflow_receipts',
    { _organization: orgId, workflowId: wf.id },
    200,
    'carol-token',
  );
  assert.deepEqual(
    carolPublicList.items.map(item => item.receiptId),
    [receiptPublic.receiptId],
    'carol listReceipts must return ONLY the authorized public receipt (0 leaked 5c/5d/5e receipts)',
  );

  // P2 fail-closed captured-read cap: >2,000 distinct captured rows MUST throw LimitExceededError (never silently drop reads!).
  const capAccess = await aliceOrgAccess.fork();
  capAccess.enableObjectReadCapture();
  for (let i = 0; i < 2000; i += 1) {
    const props = { id: `cap-${i}`, team: 'public', name: `row-${i}` };
    capAccess.readRow(model, 'TestRecord', props);
    // Repeated cell() calls on the same row object reference reuse the cached entry without duplicating rows.
    assert.equal(capAccess.cell(model, 'TestRecord', 'id', props), true);
    assert.equal(capAccess.cell(model, 'TestRecord', 'name', props), true);
  }
  assert.equal(capAccess.capturedObjectReadsSnapshot().length, 2000);
  assert.throws(
    () => capAccess.readRow(model, 'TestRecord', { id: 'cap-2000', team: 'public', name: 'overflow' }),
    error => error instanceof LimitExceededError,
    'Capturing >2,000 distinct rows must fail closed with LimitExceededError',
  );
});

test('14. [P1-4A/P1-4B] FORCE RLS trial receipt authorization closes zero-row negative-predicate query oracles (6A-where, 6A-filter, row-policy, post-trial tightening), regex fallback via from (6B), string orderBy (6C), absent optional select (6D), preserves point-read receiptPublic (200), and re-throws provenance LimitExceededError', async t => {
  setPublishedMode(t);
  const f = await fixture();
  t.after(f.close);

  const document = structuredClone(f.model.document);
  document.version = '5';
  document.objectTypes = [
    {
      apiName: 'TestRecord',
      displayName: 'TestRecord',
      description: 'Row-policy record and link source for Round-4 regression tests',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        name: { description: 'Name', required: true, schema: { type: 'string' } },
        team: { description: 'Team policy key', required: false, schema: { type: 'string' } },
      },
      interfaces: {},
    },
    {
      apiName: 'PropPolicyRecord',
      displayName: 'PropPolicyRecord',
      description: 'Record with per-row object_policies.properties.secretNote gated on team=exec',
      primaryKey: 'id',
      titleProperty: 'id',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        team: { description: 'Team policy key', required: true, schema: { type: 'string' } },
        secretNote: { description: 'Optional secret note protected by per-row property policy', required: false, schema: { type: 'string' } },
      },
      interfaces: {},
    },
    {
      apiName: 'GlobalPropSecRecord',
      displayName: 'GlobalPropSecRecord',
      description: 'Record with global property_security on optional secretCode',
      primaryKey: 'id',
      titleProperty: 'label',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        label: { description: 'Label', required: true, schema: { type: 'string' } },
        secretCode: { description: 'Optional secret code protected by global property_security', required: false, schema: { type: 'string' } },
      },
      interfaces: {},
    },
    {
      apiName: 'TightenRecord',
      displayName: 'TightenRecord',
      description: 'Record initially unprotected, later tightened with object_policies.properties.note post-trial',
      primaryKey: 'id',
      titleProperty: 'id',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        team: { description: 'Team', required: true, schema: { type: 'string' } },
        note: { description: 'Note tightened post-trial', required: false, schema: { type: 'string' } },
      },
      interfaces: {},
    },
  ];
  document.linkTypes = [
    {
      apiName: 'HasPropPolicy',
      description: 'Links TestRecord to PropPolicyRecord',
      from: { type: 'TestRecord', name: 'propPolicies', cardinality: 'many' },
      to: { type: 'PropPolicyRecord', name: 'ownerRecord', cardinality: 'many' },
    },
    {
      apiName: 'HasGlobalPropSec',
      description: 'Links TestRecord to GlobalPropSecRecord',
      from: { type: 'TestRecord', name: 'globalPropSecs', cardinality: 'many' },
      to: { type: 'GlobalPropSecRecord', name: 'ownerRecord', cardinality: 'many' },
    },
  ];
  document.dataSources = [];
  document.functionTypes = [
    {
      apiName: 'ValidateEdit',
      description: 'Validates TestRecord edit',
      parameters: { type: 'object', properties: { object: objectParameter }, required: ['object'], additionalProperties: false },
      returns: { type: 'boolean' },
    },
    {
      apiName: 'RunProbeQuery',
      description: 'Eval function running an arbitrary Objects.query probe inside the trial Scenario',
      parameters: {
        type: 'object',
        properties: {
          object: objectParameter,
          probeQuery: { type: 'object' },
        },
        required: ['object', 'probeQuery'],
        additionalProperties: false,
      },
      returns: { type: 'object' },
    },
    {
      apiName: 'ScanAllGlobalRecords',
      description: 'Eval function paging through GlobalPropSecRecord rows to exercise fail-closed provenance cap',
      parameters: {
        type: 'object',
        properties: { object: objectParameter },
        required: ['object'],
        additionalProperties: false,
      },
      returns: { type: 'object' },
    },
  ];
  document.actionTypes = [
    {
      apiName: 'StageEdit',
      description: 'Stage edit on TestRecord in Scenario',
      parameters: {
        type: 'object',
        properties: { object: objectParameter, revision: { type: 'integer' } },
        required: ['object', 'revision'],
        additionalProperties: false,
      },
      objectParameters: { object: 'TestRecord' },
      submissionCriteria: [],
      result: { type: 'TestRecord', id: { parameter: 'object', path: ['id'] } },
      rules: [
        {
          op: 'editObject',
          object: { parameter: 'object' },
          expectedRevision: { parameter: 'revision' },
          properties: { name: { literal: 'isolated edit' } },
        },
      ],
    },
    {
      apiName: 'MergeEdit',
      description: 'Merge TestRecord Scenario',
      parameters: {
        type: 'object',
        properties: { object: objectParameter, revision: { type: 'integer' }, scenarioId: { type: 'string' } },
        required: ['object', 'revision', 'scenarioId'],
        additionalProperties: false,
      },
      objectParameters: { object: 'TestRecord' },
      submissionCriteria: [],
      result: { type: 'TestRecord', id: { parameter: 'object', path: ['id'] } },
      rules: [
        {
          op: 'applyScenario',
          scenario: { parameter: 'scenarioId' },
          expectedRevision: { parameter: 'revision' },
          objectTypes: ['TestRecord'],
          linkTypes: [],
        },
      ],
    },
  ];

  const capabilities = {
    ...assembleRuntime(
      f.db,
      document.functionTypes,
      new Map<string, FunctionHandler>([
        [
          'ValidateEdit',
          async (input, context) => {
            const obj = await context.objects.read(input.object as { type: string; id: string });
            return obj.properties.name === 'isolated edit';
          },
        ],
        [
          'RunProbeQuery',
          async (input, context) => {
            const target = await context.objects.read(input.object as { type: string; id: string });
            const res = await context.objects.query(input.probeQuery as any);
            return {
              passed: target.properties.name === 'isolated edit',
              score: 1.0,
              count: res.items.length,
              ids: res.items.map(item => item.ref.id),
              props: res.items.map(item => item.properties),
            };
          },
        ],
        [
          'ScanAllGlobalRecords',
          async (input, context) => {
            const target = await context.objects.read(input.object as { type: string; id: string });
            let cursor: string | undefined;
            let total = 0;
            do {
              const page = await context.objects.query({
                type: 'GlobalPropSecRecord',
                limit: 100,
                ...(cursor ? { cursor } : {}),
              });
              total += page.items.length;
              cursor = page.cursor;
            } while (cursor);
            return { passed: target.properties.name === 'isolated edit', score: 1.0, total };
          },
        ],
      ]),
    ),
    projectTaskResult: (result: unknown) => result,
  };

  const parsedDoc = ontologySchema.safeParse(document);
  assert.ok(parsedDoc.success, JSON.stringify(parsedDoc.error?.issues));
  const model = await f.metadata.publish(document, capabilities, f.publisher);

  const orgId = 'acme';
  const orgOwner = `org:${orgId}`;
  await f.db.query(
    `INSERT INTO ${f.db.schema}.organizations(id, display_name, status, created_by)
     VALUES ($1, 'Acme Corp', 'active', 'alice') ON CONFLICT DO NOTHING`,
    [orgId],
  );
  for (const [member, role] of [['alice', 'admin'], ['carol', 'editor']] as const) {
    await f.db.query(
      `INSERT INTO ${f.db.schema}.organization_members(organization_id, member_owner, role, added_by)
       VALUES ($1, $2, $3, 'alice') ON CONFLICT DO NOTHING`,
      [orgId, member, role],
    );
  }

  // Row policy on TestRecord (team='public' OR member(team)), per-row property policy on PropPolicyRecord.secretNote,
  // global property_security on GlobalPropSecRecord.secretCode, and intentionally NO policy on TightenRecord yet.
  await f.db.query(
    `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy)
     VALUES ($1, 'TestRecord', $2::jsonb), ($1, 'PropPolicyRecord', $3::jsonb)`,
    [
      document.id,
      JSON.stringify({
        read: {
          all: [],
          any: [
            { op: 'equals', property: 'team', value: 'public' },
            { op: 'member', property: 'team' },
          ],
        },
        properties: {},
      }),
      JSON.stringify({
        properties: {
          secretNote: {
            all: [],
            any: [
              { op: 'equals', property: 'team', value: 'public' },
              { op: 'member', property: 'team' },
            ],
          },
        },
      }),
    ],
  );
  await f.db.query(
    `INSERT INTO ${f.db.schema}.property_security(ontology, type, property)
     VALUES ($1, 'GlobalPropSecRecord', 'secretCode')`,
    [document.id],
  );

  // alice: full grants + view_property on GlobalPropSecRecord/secretCode + group exec.
  await setGrants(f.db, 'alice', [
    ...businessGrants(model),
    { resource: document.id, permission: 'manage_definition' },
    { resource: `${document.id}/property/GlobalPropSecRecord/secretCode`, permission: 'view_property' },
  ]);
  await f.db.query(
    `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
     VALUES ('alice', 'group', 'exec')
     ON CONFLICT DO NOTHING`,
  );

  // carol: edit_definition + view_objects on all 4 types + functions + actions, NO exec group, NO GlobalPropSecRecord/secretCode grant!
  await setGrants(f.db, 'carol', [
    { resource: document.id, permission: 'edit_definition' },
    { resource: `${document.id}/object/TestRecord`, permission: 'view_objects' },
    { resource: `${document.id}/object/PropPolicyRecord`, permission: 'view_objects' },
    { resource: `${document.id}/object/GlobalPropSecRecord`, permission: 'view_objects' },
    { resource: `${document.id}/object/TightenRecord`, permission: 'view_objects' },
    { resource: `${document.id}/function/ValidateEdit`, permission: 'execute_function' },
    { resource: `${document.id}/function/RunProbeQuery`, permission: 'execute_function' },
    { resource: `${document.id}/function/ScanAllGlobalRecords`, permission: 'execute_function' },
    { resource: `${document.id}/action/StageEdit`, permission: 'apply_action' },
    { resource: `${document.id}/action/MergeEdit`, permission: 'apply_action' },
  ]);

  await setModelClearance(f.db, {
    owner: orgOwner,
    provider: baselineModel.provider,
    model: baselineModel.name,
    active: true,
    clearance: { sensitivity: 'CONFIDENTIAL', compartments: [...ownerClassification.compartments] },
  });

  const fixtureObj = { ...f, document, model, capabilities, grantClearance: async () => {} };
  const rlsDb = await createForceRlsDb(t, fixtureObj as unknown as Awaited<ReturnType<typeof setupEvolveInstallation>>);
  const { driver } = createSyntheticTrialDriver();
  const gw = await startGateway(t, fixtureObj as unknown as Awaited<ReturnType<typeof setupEvolveInstallation>>, {
    db: rlsDb,
    driver,
    extraTokens: {
      'alice-token': { owner: 'alice', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] },
      'carol-token': { owner: 'carol', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] },
    },
  });

  const aliceOrgAccess = (await rlsDb.withOwner('alice', () =>
    Access.load(rlsDb, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] }, undefined, [document.id]),
  )).forOrganization(orgId);
  const seedObjects = new Objects(rlsDb, model, aliceOrgAccess);
  const launchCode = 'LAUNCH-CODE-999';

  await rlsDb.withOwner('alice', async () => {
    await seedObjects.create({ type: 'TestRecord', id: 'public-1' }, { id: 'public-1', team: 'public', name: 'public-1' });
    await seedObjects.create({ type: 'TestRecord', id: 'secret-row' }, { id: 'secret-row', team: 'exec', name: 'EXEC-ROW-SECRET' });
    await seedObjects.create({ type: 'PropPolicyRecord', id: 'p-exec' }, { id: 'p-exec', team: 'exec', secretNote: launchCode });
    await seedObjects.create({ type: 'PropPolicyRecord', id: 'p-empty' }, { id: 'p-empty', team: 'exec' });
    await seedObjects.create({ type: 'PropPolicyRecord', id: 'p-public' }, { id: 'p-public', team: 'public', secretNote: 'PUBLIC-NOTE-1' });
    await seedObjects.create({ type: 'GlobalPropSecRecord', id: 'g-empty' }, { id: 'g-empty', label: 'g-empty' });
    await seedObjects.create({ type: 'TightenRecord', id: 't-exec' }, { id: 't-exec', team: 'exec', note: 'TIGHTEN-SECRET-1' });
    await seedObjects.link({
      type: 'HasPropPolicy',
      from: { type: 'TestRecord', id: 'public-1' },
      to: { type: 'PropPolicyRecord', id: 'p-empty' },
    });
    await seedObjects.link({
      type: 'HasGlobalPropSec',
      from: { type: 'TestRecord', id: 'public-1' },
      to: { type: 'GlobalPropSecRecord', id: 'g-empty' },
    });
  });

  const wf = await gw.callService<{ id: string; revision: number }>(
    'save_workflow',
    {
      _organization: orgId,
      name: 'Round4 Guard WF',
      steps: [],
      proposal: {
        name: 'ProposeEdit',
        goal: baseGoal,
        actions: ['StageEdit'],
        functions: ['ValidateEdit'],
        mergeAction: 'MergeEdit',
        mergeObjectParameter: 'object',
        validation: { function: 'ValidateEdit', objectParameter: 'object' },
        reviewers: ['independent-reviewer'],
        llm: baselineLlm,
      },
    },
    200,
    'alice-token',
  );
  await gw.callService('publish_workflow', { _organization: orgId, id: wf.id, revision: 1, targetType: 'TestRecord' }, 200, 'alice-token');

  const assertCarolBlocked = async (label: string, receiptId: string, expectedErrorSubstring?: string) => {
    const httpGet = await gw.callService<any>(
      'get_trial_workflow_receipt',
      { _organization: orgId, receiptId },
      403,
      'carol-token',
    );
    if (expectedErrorSubstring) {
      assert.ok(
        String(httpGet.error ?? '').includes(expectedErrorSubstring),
        `${label}: expected 403 error containing "${expectedErrorSubstring}", got: ${JSON.stringify(httpGet)}`,
      );
    }

    const mcpGet = await gw.callMcpTool<any>(
      'ontology_get_trial_workflow_receipt',
      { _organization: orgId, receiptId },
      'carol-token',
    );
    assert.equal(mcpGet.isError, true, `${label}: MCP getReceipt must return isError=true`);

    const httpList = await gw.callService<{ items: Array<{ receiptId: string }> }>(
      'list_trial_workflow_receipts',
      { _organization: orgId, workflowId: wf.id, limit: 100 },
      200,
      'carol-token',
    );
    assert.equal(
      httpList.items.some(item => item.receiptId === receiptId),
      false,
      `${label}: HTTP listReceipts must exclude unauthorized receipt ${receiptId}`,
    );

    const mcpList = await gw.callMcpTool<{ items: Array<{ receiptId: string }> }>(
      'ontology_list_trial_workflow_receipts',
      { _organization: orgId, workflowId: wf.id, limit: 100 },
      'carol-token',
    );
    assert.equal(mcpList.isError, undefined);
    assert.equal(
      mcpList.data.items.some(item => item.receiptId === receiptId),
      false,
      `${label}: MCP listReceipts must exclude unauthorized receipt ${receiptId}`,
    );
  };

  const assertAliceReadableWithIntactDigests = async (label: string, receipt: any) => {
    const got = await gw.callService<any>(
      'get_trial_workflow_receipt',
      { _organization: orgId, receiptId: receipt.receiptId },
      200,
      'alice-token',
    );
    assert.deepEqual(got, receipt, `${label}: alice must read exact persisted receipt`);
    assert.equal(
      got.receiptDigest,
      jcsDigest({
        version: 'mdn-workflow-trial-receipt-v1',
        receiptId: got.receiptId,
        ontology: got.ontology,
        release: got.release,
        workflowId: got.workflowId,
        baseRevision: got.baseRevision,
        inputDigest: got.inputDigest,
        resultDigest: got.resultDigest,
      }),
      `${label}: JCS receiptDigest must remain byte-identical`,
    );
  };

  const runProbeTrial = async (name: string, probeQuery: Record<string, unknown>, token = 'alice-token') =>
    gw.callService<any>(
      'trial_workflow_step',
      {
        _organization: orgId,
        workflowId: wf.id,
        baseRevision: 1,
        cases: [{
          name,
          object: { type: 'TestRecord', id: 'public-1' },
          evalFunctions: [{ functionName: 'RunProbeQuery', input: { probeQuery } }],
        }],
      },
      200,
      token,
    );

  // 6A-where: 0-row negative-predicate where oracle on per-row PropPolicyRecord.secretNote.
  const receipt6AWhere = await runProbeTrial('6a-where-zero-row', {
    type: 'PropPolicyRecord',
    where: { id: 'p-exec', secretNote: null },
    select: ['id'],
  });
  assert.equal(receipt6AWhere.results[0].evalFunctions[0].output.count, 0);
  await assertAliceReadableWithIntactDigests('6A-where pre-delete', receipt6AWhere);
  await assertCarolBlocked('6A-where pre-delete', receipt6AWhere.receiptId, 'Property security denied');

  // 6A-filter: 0-row negative-predicate filter oracle confirming secretNote === 'LAUNCH-CODE-999'.
  const receipt6AFilter = await runProbeTrial('6a-filter-zero-row', {
    type: 'PropPolicyRecord',
    where: { id: 'p-exec' },
    filter: { op: 'ne', property: 'secretNote', value: launchCode },
    select: ['id'],
  });
  assert.equal(receipt6AFilter.results[0].evalFunctions[0].output.count, 0);
  await assertAliceReadableWithIntactDigests('6A-filter pre-delete', receipt6AFilter);
  await assertCarolBlocked('6A-filter pre-delete', receipt6AFilter.receiptId, 'Property security denied');

  // 6A-row-policy: 0-row negative-predicate oracle on object_policies.read (TestRecord).
  const receipt6ARowPolicy = await runProbeTrial('6a-row-policy-zero-row', {
    type: 'TestRecord',
    where: { id: 'secret-row', name: 'WRONG-NAME' },
    select: ['id'],
  });
  assert.equal(receipt6ARowPolicy.results[0].evalFunctions[0].output.count, 0);
  await assertAliceReadableWithIntactDigests('6A-row-policy pre-delete', receipt6ARowPolicy);
  await assertCarolBlocked('6A-row-policy pre-delete', receipt6ARowPolicy.receiptId, 'Object policy denied');

  // 6B: regex fallback via `from` on p-empty (PropPolicyRecord) AND g-empty (GlobalPropSecRecord).
  const receipt6BProp = await runProbeTrial('6b-regex-from-prop-policy', {
    type: 'PropPolicyRecord',
    from: { object: { type: 'TestRecord', id: 'public-1' }, link: 'propPolicies' },
    filter: { op: 'regex', property: 'secretNote', value: '.*' },
    select: ['id'],
  });
  assert.equal(receipt6BProp.results[0].evalFunctions[0].output.count, 0);
  await assertAliceReadableWithIntactDigests('6B PropPolicyRecord pre-update', receipt6BProp);
  await assertCarolBlocked('6B PropPolicyRecord pre-update', receipt6BProp.receiptId, 'Property security denied');

  const receipt6BGlobal = await runProbeTrial('6b-regex-from-global-prop-sec', {
    type: 'GlobalPropSecRecord',
    from: { object: { type: 'TestRecord', id: 'public-1' }, link: 'globalPropSecs' },
    filter: { op: 'regex', property: 'secretCode', value: '.*' },
    select: ['id'],
  });
  assert.equal(receipt6BGlobal.results[0].evalFunctions[0].output.count, 0);
  await assertAliceReadableWithIntactDigests('6B GlobalPropSecRecord pre-update', receipt6BGlobal);
  await assertCarolBlocked('6B GlobalPropSecRecord pre-update', receipt6BGlobal.receiptId, 'Property security denied');

  // 6C: non-pushed string orderBy on p-empty (PropPolicyRecord) AND g-empty (GlobalPropSecRecord).
  const receipt6CProp = await runProbeTrial('6c-string-orderby-prop-policy', {
    type: 'PropPolicyRecord',
    where: { id: 'p-empty' },
    orderBy: [{ property: 'secretNote', direction: 'asc' }],
    select: ['id'],
  });
  assert.deepEqual(receipt6CProp.results[0].evalFunctions[0].output.ids, ['p-empty']);
  await assertAliceReadableWithIntactDigests('6C PropPolicyRecord pre-update', receipt6CProp);
  await assertCarolBlocked('6C PropPolicyRecord pre-update', receipt6CProp.receiptId, 'Property security denied');

  const receipt6CGlobal = await runProbeTrial('6c-string-orderby-global-prop-sec', {
    type: 'GlobalPropSecRecord',
    where: { id: 'g-empty' },
    orderBy: [{ property: 'secretCode', direction: 'asc' }],
    select: ['id'],
  });
  assert.deepEqual(receipt6CGlobal.results[0].evalFunctions[0].output.ids, ['g-empty']);
  await assertAliceReadableWithIntactDigests('6C GlobalPropSecRecord pre-update', receipt6CGlobal);
  await assertCarolBlocked('6C GlobalPropSecRecord pre-update', receipt6CGlobal.receiptId, 'Property security denied');

  // 6D: explicit select including absent optional field on p-empty (PropPolicyRecord) AND g-empty (GlobalPropSecRecord).
  const receipt6DProp = await runProbeTrial('6d-select-absent-prop-policy', {
    type: 'PropPolicyRecord',
    where: { id: 'p-empty' },
    select: ['id', 'secretNote'],
  });
  assert.deepEqual(receipt6DProp.results[0].evalFunctions[0].output.ids, ['p-empty']);
  await assertAliceReadableWithIntactDigests('6D PropPolicyRecord pre-update', receipt6DProp);
  await assertCarolBlocked('6D PropPolicyRecord pre-update', receipt6DProp.receiptId, 'Property security denied');

  const receipt6DGlobal = await runProbeTrial('6d-select-absent-global-prop-sec', {
    type: 'GlobalPropSecRecord',
    where: { id: 'g-empty' },
    select: ['id', 'secretCode'],
  });
  assert.deepEqual(receipt6DGlobal.results[0].evalFunctions[0].output.ids, ['g-empty']);
  await assertAliceReadableWithIntactDigests('6D GlobalPropSecRecord pre-update', receipt6DGlobal);
  await assertCarolBlocked('6D GlobalPropSecRecord pre-update', receipt6DGlobal.receiptId, 'Property security denied');

  // Post-update check: populate secrets on p-empty & g-empty -> all 6B/6C/6D remain 200 for alice and 403/excluded for carol!
  await rlsDb.withOwner('alice', async () => {
    const livePEmpty = await seedObjects.read({ type: 'PropPolicyRecord', id: 'p-empty' });
    await seedObjects.edit({ type: 'PropPolicyRecord', id: 'p-empty' }, livePEmpty.revision, { secretNote: 'LATER-EXEC-NOTE-444' });
    const liveGEmpty = await seedObjects.read({ type: 'GlobalPropSecRecord', id: 'g-empty' });
    await seedObjects.edit({ type: 'GlobalPropSecRecord', id: 'g-empty' }, liveGEmpty.revision, { secretCode: 'LATER-GLOBAL-CODE-555' });
  });
  for (const [label, receipt] of [
    ['6B PropPolicyRecord post-update', receipt6BProp],
    ['6B GlobalPropSecRecord post-update', receipt6BGlobal],
    ['6C PropPolicyRecord post-update', receipt6CProp],
    ['6C GlobalPropSecRecord post-update', receipt6CGlobal],
    ['6D PropPolicyRecord post-update', receipt6DProp],
    ['6D GlobalPropSecRecord post-update', receipt6DGlobal],
  ] as const) {
    await assertAliceReadableWithIntactDigests(label, receipt);
    await assertCarolBlocked(label, receipt.receiptId, 'Property security denied');
  }

  // Post-delete check: delete p-exec and secret-row -> 6A-where, 6A-filter, and 6A-row-policy MUST remain 403/excluded for carol and 200 for alice!
  await rlsDb.withOwner('alice', async () => {
    const livePExec = await seedObjects.read({ type: 'PropPolicyRecord', id: 'p-exec' });
    await seedObjects.remove({ type: 'PropPolicyRecord', id: 'p-exec' }, livePExec.revision);
    const liveSecretRow = await seedObjects.read({ type: 'TestRecord', id: 'secret-row' });
    await seedObjects.remove({ type: 'TestRecord', id: 'secret-row' }, liveSecretRow.revision);
  });
  await assertAliceReadableWithIntactDigests('6A-where post-delete', receipt6AWhere);
  await assertCarolBlocked('6A-where post-delete', receipt6AWhere.receiptId, 'Property security denied');
  await assertAliceReadableWithIntactDigests('6A-filter post-delete', receipt6AFilter);
  await assertCarolBlocked('6A-filter post-delete', receipt6AFilter.receiptId, 'Property security denied');
  await assertAliceReadableWithIntactDigests('6A-row-policy post-delete', receipt6ARowPolicy);
  await assertCarolBlocked('6A-row-policy post-delete', receipt6ARowPolicy.receiptId, 'Object policy denied');

  // Post-trial policy tightening check: carol (no exec group) runs a 0-row query on TightenRecord BEFORE policy exists,
  // then TightenRecord.note gets an object_policies.properties rule -> carol MUST now get 403 & excluded while alice gets 200!
  const receiptTighten = await runProbeTrial('post-trial-tighten-zero-row', {
    type: 'TightenRecord',
    where: { id: 't-exec', note: null },
    select: ['id'],
  }, 'carol-token');
  assert.equal(receiptTighten.results[0].evalFunctions[0].output.count, 0);
  await gw.callService('get_trial_workflow_receipt', { _organization: orgId, receiptId: receiptTighten.receiptId }, 200, 'carol-token');
  await f.db.query(
    `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy)
     VALUES ($1, 'TightenRecord', $2::jsonb)`,
    [
      document.id,
      JSON.stringify({
        properties: {
          note: {
            all: [],
            any: [
              { op: 'equals', property: 'team', value: 'public' },
              { op: 'member', property: 'team' },
            ],
          },
        },
      }),
    ],
  );
  await assertAliceReadableWithIntactDigests('Post-trial tightening alice', receiptTighten);
  await assertCarolBlocked('Post-trial tightening carol', receiptTighten.receiptId, 'Property security denied');

  // Point-read non-regression: receiptPublic (point read on PropPolicyRecord/p-public) MUST still return 200 & be listed for carol!
  const receiptPublic = await gw.callService<any>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wf.id,
      baseRevision: 1,
      cases: [{
        name: 'point-read-public-ok',
        object: { type: 'TestRecord', id: 'public-1' },
        assertions: [{
          kind: 'object_property',
          object: { type: 'PropPolicyRecord', id: 'p-public' },
          property: 'secretNote',
          equals: 'PUBLIC-NOTE-1',
        }],
      }],
    },
    200,
    'alice-token',
  );
  await assertAliceReadableWithIntactDigests('Point-read receiptPublic alice', receiptPublic);
  const carolPublicHttp = await gw.callService<any>(
    'get_trial_workflow_receipt',
    { _organization: orgId, receiptId: receiptPublic.receiptId },
    200,
    'carol-token',
  );
  assert.deepEqual(carolPublicHttp, receiptPublic, 'carol must read authorized point-read receiptPublic (HTTP 200)');
  const carolPublicMcp = await gw.callMcpTool<any>(
    'ontology_get_trial_workflow_receipt',
    { _organization: orgId, receiptId: receiptPublic.receiptId },
    'carol-token',
  );
  assert.equal(carolPublicMcp.isError, undefined, 'carol must read authorized point-read receiptPublic (MCP ok)');
  assert.deepEqual(carolPublicMcp.data, receiptPublic);
  const carolPublicListHttp = await gw.callService<{ items: Array<{ receiptId: string }> }>(
    'list_trial_workflow_receipts',
    { _organization: orgId, workflowId: wf.id, limit: 100 },
    200,
    'carol-token',
  );
  assert.deepEqual(
    carolPublicListHttp.items.map(item => item.receiptId),
    [receiptPublic.receiptId],
    'carol HTTP listReceipts must contain ONLY receiptPublic (0 leaked 6A/6B/6C/6D/tightened receipts)',
  );
  const carolPublicListMcp = await gw.callMcpTool<{ items: Array<{ receiptId: string }> }>(
    'ontology_list_trial_workflow_receipts',
    { _organization: orgId, workflowId: wf.id, limit: 100 },
    'carol-token',
  );
  assert.equal(carolPublicListMcp.isError, undefined);
  assert.deepEqual(
    carolPublicListMcp.data.items.map(item => item.receiptId),
    [receiptPublic.receiptId],
    'carol MCP listReceipts must contain ONLY receiptPublic',
  );

  // P2 polish: LimitExceededError from provenance capture inside evalFunctions MUST fail closed (HTTP 409) instead of persisting a receipt with evalFunctions[0].error!
  const beforeCount = (await gw.callService<{ items: Array<{ receiptId: string }> }>(
    'list_trial_workflow_receipts',
    { _organization: orgId, workflowId: wf.id, limit: 100 },
    200,
    'alice-token',
  )).items.length;
  await rlsDb.withOwner('alice', async () => {
    const bulk = Array.from({ length: 2005 }, (_, idx) => ({
      ref: { type: 'GlobalPropSecRecord', id: `bulk-${idx}` },
      properties: { id: `bulk-${idx}`, label: `bulk-${idx}` },
    }));
    await seedObjects.createBatch(bulk);
  });
  const overflowRes = await gw.callService<{ error?: string }>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wf.id,
      baseRevision: 1,
      cases: [{
        name: 'provenance-overflow-fail-closed',
        object: { type: 'TestRecord', id: 'public-1' },
        evalFunctions: [{ functionName: 'ScanAllGlobalRecords' }],
      }],
    },
    409,
    'alice-token',
  );
  assert.ok(
    String(overflowRes.error ?? '').includes('Captured object read provenance exceeds limit'),
    `Expected provenance LimitExceededError 409, got: ${JSON.stringify(overflowRes)}`,
  );
  const afterCount = (await gw.callService<{ items: Array<{ receiptId: string }> }>(
    'list_trial_workflow_receipts',
    { _organization: orgId, workflowId: wf.id, limit: 100 },
    200,
    'alice-token',
  )).items.length;
  assert.equal(afterCount, beforeCount, 'Provenance capture LimitExceededError must NOT persist a partial receipt');
});

test('15. [P1-5A/P1-5B/P1-5C] FORCE RLS trial receipt authorization closes fork-throw provenance drops (X6 regex deadline oracle, X5 caught forked >2000-row overflow), Step 8b multi-team/per-user/equals creator self-lockout (X1a, X1c) while preserving TightenRecord tightening, ObjectSets.referenceAggregate (X2a/X2b/X2c), and derived linkedTargets (X3)', async t => {
  setPublishedMode(t);
  const f = await fixture();
  t.after(f.close);

  const document = structuredClone(f.model.document);
  document.version = '6';
  document.objectTypes = [
    {
      apiName: 'TestRecord',
      displayName: 'TestRecord',
      description: 'Multi-team op:member row-policy record',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        name: { description: 'Name', required: true, schema: { type: 'string' } },
        team: { description: 'Team policy key', required: false, schema: { type: 'string' } },
      },
      interfaces: {},
    },
    {
      apiName: 'OwnedRecord',
      displayName: 'OwnedRecord',
      description: 'Per-user op:subject row-policy record',
      primaryKey: 'id',
      titleProperty: 'id',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        owner: { description: 'Owner subject', required: true, schema: { type: 'string' } },
        note: { description: 'Owner note', required: false, schema: { type: 'string' } },
      },
      interfaces: {},
    },
    {
      apiName: 'EqualsRecord',
      displayName: 'EqualsRecord',
      description: 'Static op:equals row-policy record',
      primaryKey: 'id',
      titleProperty: 'id',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        status: { description: 'Status', required: true, schema: { type: 'string' } },
        note: { description: 'Note', required: false, schema: { type: 'string' } },
      },
      interfaces: {},
    },
    {
      apiName: 'PropPolicyRecord',
      displayName: 'PropPolicyRecord',
      description: 'Per-row object_policies.properties.secretNote gated on team=public OR member(team)',
      primaryKey: 'id',
      titleProperty: 'id',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        team: { description: 'Team policy key', required: true, schema: { type: 'string' } },
        secretNote: { description: 'Optional secret note', required: false, schema: { type: 'string' } },
      },
      interfaces: {},
    },
    {
      apiName: 'GlobalPropSecRecord',
      displayName: 'GlobalPropSecRecord',
      description: 'Global property_security on optional secretCode',
      primaryKey: 'id',
      titleProperty: 'label',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        label: { description: 'Label', required: true, schema: { type: 'string' } },
        secretCode: { description: 'Optional secret code', required: false, schema: { type: 'string' } },
      },
      interfaces: {},
    },
    {
      apiName: 'TightenRecord',
      displayName: 'TightenRecord',
      description: 'Initially unprotected record tightened post-trial',
      primaryKey: 'id',
      titleProperty: 'id',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        team: { description: 'Team', required: true, schema: { type: 'string' } },
        note: { description: 'Tightened note', required: false, schema: { type: 'string' } },
      },
      interfaces: {},
    },
    {
      apiName: 'SecretChild',
      displayName: 'SecretChild',
      description: 'Row-policy protected child for derived linkedTargets X3 probe',
      primaryKey: 'id',
      titleProperty: 'id',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        team: { description: 'Team policy key', required: true, schema: { type: 'string' } },
        secretNote: { description: 'Child secret note', required: false, schema: { type: 'string' } },
      },
      interfaces: {},
    },
    {
      apiName: 'DerivedHost',
      displayName: 'DerivedHost',
      description: 'Host object with derived count over row-policy protected SecretChild',
      primaryKey: 'id',
      titleProperty: 'label',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        label: { description: 'Label', required: true, schema: { type: 'string' } },
        secretChildCount: {
          description: 'Derived count of authorized SecretChild links',
          required: false,
          schema: { type: 'integer' },
          derived: {
            op: 'linked',
            path: [{ link: 'secretChildren' }],
            aggregate: 'count',
          },
        },
      },
      interfaces: {},
    },
    {
      apiName: 'DerivedPropHost',
      displayName: 'DerivedPropHost',
      description: 'Host object with derived linked select property over PropPolicyRecord',
      primaryKey: 'id',
      titleProperty: 'label',
      properties: {
        id: { description: 'ID', required: true, schema: { type: 'string' } },
        label: { description: 'Label', required: true, schema: { type: 'string' } },
        primarySecretNote: {
          description: 'Derived secretNote from linked PropPolicyRecord',
          required: false,
          schema: { type: 'string' },
          derived: {
            op: 'linked',
            path: [{ link: 'primaryProp' }],
            aggregate: 'select',
            property: 'secretNote',
          },
        },
      },
      interfaces: {},
    },
  ];
  document.linkTypes = [
    {
      apiName: 'HasSecretChild',
      description: 'Links DerivedHost to SecretChild',
      from: { type: 'DerivedHost', name: 'secretChildren', cardinality: 'many' },
      to: { type: 'SecretChild', name: 'host', cardinality: 'many' },
    },
    {
      apiName: 'HasPrimaryProp',
      description: 'To-one link from DerivedPropHost to PropPolicyRecord',
      from: { type: 'DerivedPropHost', name: 'primaryProp', cardinality: 'one' },
      to: { type: 'PropPolicyRecord', name: 'propHosts', cardinality: 'many' },
    },
  ];
  document.dataSources = [];
  document.functionTypes = [
    {
      apiName: 'ValidateEdit',
      description: 'Validates TestRecord edit',
      parameters: { type: 'object', properties: { object: objectParameter }, required: ['object'], additionalProperties: false },
      returns: { type: 'boolean' },
    },
    {
      apiName: 'RunProbeQuery',
      description: 'Runs an arbitrary Objects.query probe inside the trial Scenario',
      parameters: {
        type: 'object',
        properties: {
          object: objectParameter,
          probeQuery: { type: 'object' },
        },
        required: ['object', 'probeQuery'],
        additionalProperties: false,
      },
      returns: { type: 'object' },
    },
    {
      apiName: 'RunProbeAggregate',
      description: 'Runs an arbitrary ObjectSets.aggregate probe inside the trial Scenario',
      parameters: {
        type: 'object',
        properties: {
          object: objectParameter,
          probeAggregate: { type: 'object' },
        },
        required: ['object', 'probeAggregate'],
        additionalProperties: false,
      },
      returns: { type: 'object' },
    },
    {
      apiName: 'CatchingForkedOverflow',
      description: 'Runs a forked query exceeding 2,000 rows and catches or wraps the LimitExceededError',
      parameters: {
        type: 'object',
        properties: {
          object: objectParameter,
          rethrowWrapped: { type: 'boolean' },
        },
        required: ['object'],
        additionalProperties: false,
      },
      returns: { type: 'object' },
    },
  ];
  document.actionTypes = [
    {
      apiName: 'StageEdit',
      description: 'Stage edit on TestRecord in Scenario',
      parameters: {
        type: 'object',
        properties: { object: objectParameter, revision: { type: 'integer' } },
        required: ['object', 'revision'],
        additionalProperties: false,
      },
      objectParameters: { object: 'TestRecord' },
      submissionCriteria: [],
      result: { type: 'TestRecord', id: { parameter: 'object', path: ['id'] } },
      rules: [
        {
          op: 'editObject',
          object: { parameter: 'object' },
          expectedRevision: { parameter: 'revision' },
          properties: { name: { literal: 'isolated edit' } },
        },
      ],
    },
    {
      apiName: 'MergeEdit',
      description: 'Merge TestRecord Scenario',
      parameters: {
        type: 'object',
        properties: { object: objectParameter, revision: { type: 'integer' }, scenarioId: { type: 'string' } },
        required: ['object', 'revision', 'scenarioId'],
        additionalProperties: false,
      },
      objectParameters: { object: 'TestRecord' },
      submissionCriteria: [],
      result: { type: 'TestRecord', id: { parameter: 'object', path: ['id'] } },
      rules: [
        {
          op: 'applyScenario',
          scenario: { parameter: 'scenarioId' },
          expectedRevision: { parameter: 'revision' },
          objectTypes: ['TestRecord'],
          linkTypes: [],
        },
      ],
    },
  ];

  const capabilities = {
    ...assembleRuntime(
      f.db,
      document.functionTypes,
      new Map<string, FunctionHandler>([
        [
          'ValidateEdit',
          async (input, context) => {
            const obj = await context.objects.read(input.object as { type: string; id: string });
            return obj.properties.name === 'isolated edit';
          },
        ],
        [
          'RunProbeQuery',
          async (input, context) => {
            const target = await context.objects.read(input.object as { type: string; id: string });
            const res = await context.objects.query(input.probeQuery as any);
            return {
              passed: target.properties.name === 'isolated edit',
              score: 1.0,
              count: res.items.length,
              ids: res.items.map(item => item.ref.id),
              props: res.items.map(item => item.properties),
            };
          },
        ],
        [
          'RunProbeAggregate',
          async (input, context) => {
            const target = await context.objects.read(input.object as { type: string; id: string });
            const agg = await new ObjectSets((context.objects as Objects).db).aggregate(
              context.objects.access,
              context.objects.model,
              input.probeAggregate,
            );
            return {
              passed: target.properties.name === 'isolated edit',
              score: 1.0,
              count: agg.count,
              items: agg.items,
            };
          },
        ],
        [
          'CatchingForkedOverflow',
          async (input, context) => {
            const target = await context.objects.read(input.object as { type: string; id: string });
            try {
              // orderBy forces Objects.queryObjects to fork this.access before reading >2,000 rows.
              await context.objects.query({
                type: 'GlobalPropSecRecord',
                orderBy: [{ property: 'label', direction: 'asc' }],
                limit: 100,
              });
              return { passed: target.properties.name === 'isolated edit', score: 1.0, caught: false };
            } catch (error) {
              if (input.rethrowWrapped === true) {
                throw new Error(`wrapped-non-provenance: ${error instanceof Error ? error.message : String(error)}`);
              }
              return {
                passed: target.properties.name === 'isolated edit',
                score: 1.0,
                caught: true,
                caughtMessage: error instanceof Error ? error.message : String(error),
              };
            }
          },
        ],
      ]),
    ),
    projectTaskResult: (result: unknown) => result,
  };

  const parsedDoc = ontologySchema.safeParse(document);
  assert.ok(parsedDoc.success, JSON.stringify(parsedDoc.error?.issues));
  const model = await f.metadata.publish(document, capabilities, f.publisher);

  const orgId = 'acme';
  const orgOwner = `org:${orgId}`;
  await f.db.query(
    `INSERT INTO ${f.db.schema}.organizations(id, display_name, status, created_by)
     VALUES ($1, 'Acme Corp', 'active', 'alice') ON CONFLICT DO NOTHING`,
    [orgId],
  );
  for (const [member, role] of [['alice', 'admin'], ['bob', 'editor'], ['carol', 'editor']] as const) {
    await f.db.query(
      `INSERT INTO ${f.db.schema}.organization_members(organization_id, member_owner, role, added_by)
       VALUES ($1, $2, $3, 'alice') ON CONFLICT DO NOTHING`,
      [orgId, member, role],
    );
  }

  await f.db.query(
    `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy)
     VALUES
       ($1, 'TestRecord', $2::jsonb),
       ($1, 'OwnedRecord', $3::jsonb),
       ($1, 'EqualsRecord', $4::jsonb),
       ($1, 'PropPolicyRecord', $5::jsonb),
       ($1, 'SecretChild', $6::jsonb)`,
    [
      document.id,
      JSON.stringify({
        read: {
          all: [],
          any: [
            { op: 'equals', property: 'team', value: 'public' },
            { op: 'member', property: 'team' },
          ],
        },
        properties: {},
      }),
      JSON.stringify({
        read: {
          all: [{ op: 'subject', property: 'owner' }],
          any: [],
        },
        properties: {},
      }),
      JSON.stringify({
        read: {
          all: [{ op: 'equals', property: 'status', value: 'active' }],
          any: [],
        },
        properties: {},
      }),
      JSON.stringify({
        properties: {
          secretNote: {
            all: [],
            any: [
              { op: 'equals', property: 'team', value: 'public' },
              { op: 'member', property: 'team' },
            ],
          },
        },
      }),
      JSON.stringify({
        read: {
          all: [],
          any: [
            { op: 'equals', property: 'team', value: 'public' },
            { op: 'member', property: 'team' },
          ],
        },
        properties: {},
      }),
    ],
  );
  await f.db.query(
    `INSERT INTO ${f.db.schema}.property_security(ontology, type, property)
     VALUES ($1, 'GlobalPropSecRecord', 'secretCode')`,
    [document.id],
  );

  // alice: full grants + GlobalPropSecRecord/secretCode + group exec.
  await setGrants(f.db, 'alice', [
    ...businessGrants(model),
    { resource: document.id, permission: 'manage_definition' },
    { resource: `${document.id}/property/GlobalPropSecRecord/secretCode`, permission: 'view_property' },
  ]);
  await f.db.query(
    `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
     VALUES ('alice', 'group', 'exec'), ('bob', 'group', 'legal')
     ON CONFLICT DO NOTHING`,
  );

  // bob & carol: edit_definition + view_objects on all types + functions + actions, NO exec group, NO GlobalPropSecRecord/secretCode grant.
  const memberGrants = [
    { resource: document.id, permission: 'edit_definition' as const },
    { resource: `${document.id}/object/TestRecord`, permission: 'view_objects' as const },
    { resource: `${document.id}/object/OwnedRecord`, permission: 'view_objects' as const },
    { resource: `${document.id}/object/EqualsRecord`, permission: 'view_objects' as const },
    { resource: `${document.id}/object/PropPolicyRecord`, permission: 'view_objects' as const },
    { resource: `${document.id}/object/GlobalPropSecRecord`, permission: 'view_objects' as const },
    { resource: `${document.id}/object/TightenRecord`, permission: 'view_objects' as const },
    { resource: `${document.id}/object/SecretChild`, permission: 'view_objects' as const },
    { resource: `${document.id}/object/DerivedHost`, permission: 'view_objects' as const },
    { resource: `${document.id}/object/DerivedPropHost`, permission: 'view_objects' as const },
    { resource: `${document.id}/function/ValidateEdit`, permission: 'execute_function' as const },
    { resource: `${document.id}/function/RunProbeQuery`, permission: 'execute_function' as const },
    { resource: `${document.id}/function/RunProbeAggregate`, permission: 'execute_function' as const },
    { resource: `${document.id}/function/CatchingForkedOverflow`, permission: 'execute_function' as const },
    { resource: `${document.id}/action/StageEdit`, permission: 'apply_action' as const },
    { resource: `${document.id}/action/MergeEdit`, permission: 'apply_action' as const },
  ];
  await setGrants(f.db, 'bob', memberGrants);
  await setGrants(f.db, 'carol', memberGrants);

  await setModelClearance(f.db, {
    owner: orgOwner,
    provider: baselineModel.provider,
    model: baselineModel.name,
    active: true,
    clearance: { sensitivity: 'CONFIDENTIAL', compartments: [...ownerClassification.compartments] },
  });

  const fixtureObj = { ...f, document, model, capabilities, grantClearance: async () => {} };
  const rlsDb = await createForceRlsDb(t, fixtureObj as unknown as Awaited<ReturnType<typeof setupEvolveInstallation>>);
  const { driver } = createSyntheticTrialDriver();
  const gw = await startGateway(t, fixtureObj as unknown as Awaited<ReturnType<typeof setupEvolveInstallation>>, {
    db: rlsDb,
    driver,
    extraTokens: {
      'alice-token': { owner: 'alice', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] },
      'bob-token': { owner: 'bob', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] },
      'carol-token': { owner: 'carol', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] },
    },
  });

  const aliceOrgAccess = (await rlsDb.withOwner('alice', () =>
    Access.load(rlsDb, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] }, undefined, [document.id]),
  )).forOrganization(orgId);
  const bobOrgAccess = (await rlsDb.withOwner('bob', () =>
    Access.load(rlsDb, { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] }, undefined, [document.id]),
  )).forOrganization(orgId);
  const aliceSeed = new Objects(rlsDb, model, aliceOrgAccess);
  const bobSeed = new Objects(rlsDb, model, bobOrgAccess);

  await rlsDb.withOwner('alice', async () => {
    await aliceSeed.create({ type: 'TestRecord', id: 'public-1' }, { id: 'public-1', team: 'public', name: 'public-1' });
    await aliceSeed.create({ type: 'TestRecord', id: 'secret-row' }, { id: 'secret-row', team: 'exec', name: 'EXEC-ROW-SECRET' });
    await aliceSeed.create({ type: 'OwnedRecord', id: 'o-alice' }, { id: 'o-alice', owner: 'alice', note: 'ALICE-OWNED' });
    await aliceSeed.create({ type: 'EqualsRecord', id: 'e-active' }, { id: 'e-active', status: 'active', note: 'ACTIVE-1' });
    await aliceSeed.create({ type: 'PropPolicyRecord', id: 'p-exec' }, { id: 'p-exec', team: 'exec', secretNote: 'LAUNCH-CODE-999' });
    await aliceSeed.create({ type: 'PropPolicyRecord', id: 'p-empty' }, { id: 'p-empty', team: 'exec' });
    await aliceSeed.create({ type: 'PropPolicyRecord', id: 'p-public' }, { id: 'p-public', team: 'public', secretNote: 'PUBLIC-NOTE-1' });
    await aliceSeed.create({ type: 'PropPolicyRecord', id: 'p-backtrack' }, { id: 'p-backtrack', team: 'exec', secretNote: `${'a'.repeat(30)}!` });
    await aliceSeed.create({ type: 'GlobalPropSecRecord', id: 'g-empty' }, { id: 'g-empty', label: 'g-empty' });
    await aliceSeed.create({ type: 'TightenRecord', id: 't-exec' }, { id: 't-exec', team: 'exec', note: 'TIGHTEN-SECRET-1' });
    await aliceSeed.create({ type: 'DerivedHost', id: 'host-0' }, { id: 'host-0', label: 'host-zero-children' });
    await aliceSeed.create({ type: 'DerivedPropHost', id: 'prop-host-0' }, { id: 'prop-host-0', label: 'host-zero-props' });
    await aliceSeed.create({ type: 'DerivedPropHost', id: 'prop-host-empty' }, { id: 'prop-host-empty', label: 'host-p-empty' });
    await aliceSeed.link({
      type: 'HasPrimaryProp',
      from: { type: 'DerivedPropHost', id: 'prop-host-empty' },
      to: { type: 'PropPolicyRecord', id: 'p-empty' },
    });
  });
  await rlsDb.withOwner('bob', async () => {
    await bobSeed.create({ type: 'TestRecord', id: 'legal-1' }, { id: 'legal-1', team: 'legal', name: 'LEGAL-ROW-1' });
    await bobSeed.create({ type: 'OwnedRecord', id: 'o-bob' }, { id: 'o-bob', owner: 'bob', note: 'BOB-OWNED' });
    await bobSeed.create({ type: 'PropPolicyRecord', id: 'p-legal' }, { id: 'p-legal', team: 'legal', secretNote: 'LEGAL-SECRET-1' });
    await bobSeed.create({ type: 'SecretChild', id: 'sc-legal' }, { id: 'sc-legal', team: 'legal', secretNote: 'LEGAL-CHILD-1' });
  });
  // Insert an inactive EqualsRecord directly in org scope to verify op:'equals' never locks out creator.
  await f.db.query(
    `INSERT INTO ${f.db.schema}.objects(projection, owner, type, id, revision, properties)
     VALUES ($1, $2, 'EqualsRecord', 'e-inactive', 1, $3::jsonb)`,
    [model.projection, orgOwner, JSON.stringify({ id: 'e-inactive', status: 'inactive', note: 'INACTIVE-1' })],
  );

  const wf = await gw.callService<{ id: string; revision: number }>(
    'save_workflow',
    {
      _organization: orgId,
      name: 'Round5 Guard WF',
      steps: [],
      proposal: {
        name: 'ProposeEdit',
        goal: baseGoal,
        actions: ['StageEdit'],
        functions: ['ValidateEdit'],
        mergeAction: 'MergeEdit',
        mergeObjectParameter: 'object',
        validation: { function: 'ValidateEdit', objectParameter: 'object' },
        reviewers: ['independent-reviewer'],
        llm: baselineLlm,
      },
    },
    200,
    'alice-token',
  );
  await gw.callService('publish_workflow', { _organization: orgId, id: wf.id, revision: 1, targetType: 'TestRecord' }, 200, 'alice-token');

  const assertReadableAndListed = async (label: string, receipt: any, actorToken: string) => {
    const httpGet = await gw.callService<any>(
      'get_trial_workflow_receipt',
      { _organization: orgId, receiptId: receipt.receiptId },
      200,
      actorToken,
    );
    assert.deepEqual(httpGet, receipt, `${label}: HTTP getReceipt must return 200 with exact receipt`);
    const mcpGet = await gw.callMcpTool<any>(
      'ontology_get_trial_workflow_receipt',
      { _organization: orgId, receiptId: receipt.receiptId },
      actorToken,
    );
    assert.equal(mcpGet.isError, undefined, `${label}: MCP getReceipt must succeed`);
    assert.deepEqual(mcpGet.data, receipt, `${label}: MCP getReceipt must return exact receipt`);

    const httpList = await gw.callService<{ items: Array<{ receiptId: string }> }>(
      'list_trial_workflow_receipts',
      { _organization: orgId, workflowId: wf.id, limit: 100 },
      200,
      actorToken,
    );
    assert.equal(
      httpList.items.some(item => item.receiptId === receipt.receiptId),
      true,
      `${label}: HTTP listReceipts must include ${receipt.receiptId}`,
    );
    const mcpList = await gw.callMcpTool<{ items: Array<{ receiptId: string }> }>(
      'ontology_list_trial_workflow_receipts',
      { _organization: orgId, workflowId: wf.id, limit: 100 },
      actorToken,
    );
    assert.equal(mcpList.isError, undefined, `${label}: MCP listReceipts must succeed`);
    assert.equal(
      mcpList.data.items.some(item => item.receiptId === receipt.receiptId),
      true,
      `${label}: MCP listReceipts must include ${receipt.receiptId}`,
    );
  };

  const assertBlockedAndExcluded = async (label: string, receiptId: string, actorToken: string) => {
    await gw.callService<any>(
      'get_trial_workflow_receipt',
      { _organization: orgId, receiptId },
      403,
      actorToken,
    );
    const mcpGet = await gw.callMcpTool<any>(
      'ontology_get_trial_workflow_receipt',
      { _organization: orgId, receiptId },
      actorToken,
    );
    assert.equal(mcpGet.isError, true, `${label}: MCP getReceipt must return isError=true`);

    const httpList = await gw.callService<{ items: Array<{ receiptId: string }> }>(
      'list_trial_workflow_receipts',
      { _organization: orgId, workflowId: wf.id, limit: 100 },
      200,
      actorToken,
    );
    assert.equal(
      httpList.items.some(item => item.receiptId === receiptId),
      false,
      `${label}: HTTP listReceipts must exclude ${receiptId}`,
    );
    const mcpList = await gw.callMcpTool<{ items: Array<{ receiptId: string }> }>(
      'ontology_list_trial_workflow_receipts',
      { _organization: orgId, workflowId: wf.id, limit: 100 },
      actorToken,
    );
    assert.equal(mcpList.isError, undefined);
    assert.equal(
      mcpList.data.items.some(item => item.receiptId === receiptId),
      false,
      `${label}: MCP listReceipts must exclude ${receiptId}`,
    );
  };

  const runQueryTrial = async (name: string, probeQuery: Record<string, unknown>, actorToken = 'alice-token') =>
    gw.callService<any>(
      'trial_workflow_step',
      {
        _organization: orgId,
        workflowId: wf.id,
        baseRevision: 1,
        cases: [{
          name,
          object: { type: 'TestRecord', id: 'public-1' },
          evalFunctions: [{ functionName: 'RunProbeQuery', input: { probeQuery } }],
        }],
      },
      200,
      actorToken,
    );

  const runAggregateTrial = async (name: string, probeAggregate: Record<string, unknown>, actorToken = 'alice-token') =>
    gw.callService<any>(
      'trial_workflow_step',
      {
        _organization: orgId,
        workflowId: wf.id,
        baseRevision: 1,
        cases: [{
          name,
          object: { type: 'TestRecord', id: 'public-1' },
          evalFunctions: [{ functionName: 'RunProbeAggregate', input: { probeAggregate } }],
        }],
      },
      200,
      actorToken,
    );

  // [P1-5B] X1a: multi-team op:'member' org with bob's legal-1 row already present (and legal-2 added later).
  const receiptX1a = await runQueryTrial('x1a-multi-team-member', {
    type: 'TestRecord',
    where: { id: 'secret-row', name: 'WRONG-NAME' },
    select: ['id'],
  });
  assert.equal(receiptX1a.results[0].evalFunctions[0].output.count, 0);
  await assertReadableAndListed('X1a alice with legal-1', receiptX1a, 'alice-token');
  await assertBlockedAndExcluded('X1a carol blocked', receiptX1a.receiptId, 'carol-token');
  await assertBlockedAndExcluded('X1a bob blocked', receiptX1a.receiptId, 'bob-token');
  await rlsDb.withOwner('bob', async () => {
    await bobSeed.create({ type: 'TestRecord', id: 'legal-2' }, { id: 'legal-2', team: 'legal', name: 'LEGAL-ROW-2' });
  });
  await assertReadableAndListed('X1a alice after legal-2 inserted', receiptX1a, 'alice-token');
  await assertBlockedAndExcluded('X1a carol still blocked after legal-2', receiptX1a.receiptId, 'carol-token');

  // [P1-5B] X1c: per-user op:'subject' org with bob's o-bob row present.
  const receiptX1c = await runQueryTrial('x1c-subject-org', {
    type: 'OwnedRecord',
    where: { id: 'o-alice' },
    select: ['id'],
  });
  assert.deepEqual(receiptX1c.results[0].evalFunctions[0].output.ids, ['o-alice']);
  await assertReadableAndListed('X1c alice with o-bob', receiptX1c, 'alice-token');
  await assertBlockedAndExcluded('X1c bob blocked', receiptX1c.receiptId, 'bob-token');
  await assertBlockedAndExcluded('X1c carol blocked', receiptX1c.receiptId, 'carol-token');

  // [P1-5B] op:'equals' org with inactive row e-inactive present.
  const receiptEquals = await runQueryTrial('x1d-equals-org', {
    type: 'EqualsRecord',
    where: { id: 'e-active' },
    select: ['id'],
  });
  assert.deepEqual(receiptEquals.results[0].evalFunctions[0].output.ids, ['e-active']);
  await assertReadableAndListed('EqualsRecord alice with e-inactive', receiptEquals, 'alice-token');

  // [P1-5B] Post-trial policy tightening (TightenRecord): policyDigest change MUST still trigger SQL check and block carol!
  const receiptTighten = await runQueryTrial('r5-post-trial-tighten', {
    type: 'TightenRecord',
    where: { id: 't-exec', note: null },
    select: ['id'],
  }, 'carol-token');
  assert.equal(receiptTighten.results[0].evalFunctions[0].output.count, 0);
  await assertReadableAndListed('TightenRecord carol before tightening', receiptTighten, 'carol-token');
  await f.db.query(
    `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy)
     VALUES ($1, 'TightenRecord', $2::jsonb)`,
    [
      document.id,
      JSON.stringify({
        properties: {
          note: {
            all: [],
            any: [
              { op: 'equals', property: 'team', value: 'public' },
              { op: 'member', property: 'team' },
            ],
          },
        },
      }),
    ],
  );
  await assertReadableAndListed('TightenRecord alice after tightening', receiptTighten, 'alice-token');
  await assertBlockedAndExcluded('TightenRecord carol blocked after tightening', receiptTighten.receiptId, 'carol-token');

  // [P1-5A] X6: regex deadline error-oracle inside forked queryObjects on PropPolicyRecord.secretNote.
  const receiptX6 = await runQueryTrial('x6-regex-deadline-oracle', {
    type: 'PropPolicyRecord',
    filter: { op: 'regex', property: 'secretNote', value: '^(a+)+$' },
    select: ['id'],
  });
  assert.ok(
    /regular expression|timed out|deadline/i.test(String(receiptX6.results[0].evalFunctions[0].error ?? '')),
    `X6 expected regex timeout error in evalFunctions[0].error, got: ${JSON.stringify(receiptX6.results[0].evalFunctions[0])}`,
  );
  await assertReadableAndListed('X6 alice with p-legal present', receiptX6, 'alice-token');
  await assertBlockedAndExcluded('X6 carol blocked', receiptX6.receiptId, 'carol-token');

  // [P1-5C] X2a: ObjectSets.aggregate fallback on PropPolicyRecord p-empty (secretNote absent).
  const receiptX2a = await runAggregateTrial('x2a-agg-prop-policy-p-empty', {
    set: { op: 'query', query: { type: 'PropPolicyRecord', where: { id: 'p-empty' } } },
    metrics: { noteCount: { op: 'count', property: 'secretNote' } },
  });
  assert.equal(receiptX2a.results[0].evalFunctions[0].output.count, 1);
  assert.equal(receiptX2a.results[0].evalFunctions[0].output.items[0].metrics.noteCount, 0);
  await assertReadableAndListed('X2a alice pre-update', receiptX2a, 'alice-token');
  await assertBlockedAndExcluded('X2a carol pre-update', receiptX2a.receiptId, 'carol-token');

  // [P1-5C] X2b: ObjectSets.aggregate composite union on GlobalPropSecRecord g-empty (secretCode absent).
  const receiptX2b = await runAggregateTrial('x2b-agg-union-global-g-empty', {
    set: {
      op: 'union',
      sets: [
        { op: 'refs', objects: [{ type: 'GlobalPropSecRecord', id: 'g-empty' }] },
        { op: 'query', query: { type: 'GlobalPropSecRecord', where: { id: 'g-empty' } } },
      ],
    },
    metrics: { codeCount: { op: 'count', property: 'secretCode' } },
  });
  assert.equal(receiptX2b.results[0].evalFunctions[0].output.count, 1);
  assert.equal(receiptX2b.results[0].evalFunctions[0].output.items[0].metrics.codeCount, 0);
  await assertReadableAndListed('X2b alice pre-update', receiptX2b, 'alice-token');
  await assertBlockedAndExcluded('X2b carol pre-update', receiptX2b.receiptId, 'carol-token');

  // [P1-5C] X2c: 0-row ObjectSets.aggregate on PropPolicyRecord.
  const receiptX2c = await runAggregateTrial('x2c-agg-zero-row-prop-policy', {
    set: { op: 'query', query: { type: 'PropPolicyRecord', where: { id: 'p-exec', secretNote: null } } },
    metrics: { noteCount: { op: 'count', property: 'secretNote' } },
  });
  assert.equal(receiptX2c.results[0].evalFunctions[0].output.count, 0);
  await assertReadableAndListed('X2c alice pre-update', receiptX2c, 'alice-token');
  await assertBlockedAndExcluded('X2c carol pre-update', receiptX2c.receiptId, 'carol-token');

  // [P1-5C] X3: DerivedProperties.prefetch -> Objects.linkedTargets 0-count oracle on SecretChild
  // and linked expression.property oracle on PropPolicyRecord (0-row + p-empty).
  const receiptX3 = await runQueryTrial('x3-derived-linked-targets-zero-count', {
    type: 'DerivedHost',
    where: { id: 'host-0' },
  });
  assert.equal(receiptX3.results[0].evalFunctions[0].output.count, 1);
  assert.equal(receiptX3.results[0].evalFunctions[0].output.props[0].secretChildCount, 0);
  await assertReadableAndListed('X3 alice with sc-legal present', receiptX3, 'alice-token');
  await assertBlockedAndExcluded('X3 carol blocked', receiptX3.receiptId, 'carol-token');

  const receiptX3PropZero = await runQueryTrial('x3-derived-linked-prop-zero', {
    type: 'DerivedPropHost',
    where: { id: 'prop-host-0' },
  });
  assert.equal(receiptX3PropZero.results[0].evalFunctions[0].output.props[0].primarySecretNote, null);
  await assertReadableAndListed('X3 linked prop zero alice', receiptX3PropZero, 'alice-token');
  await assertBlockedAndExcluded('X3 linked prop zero carol blocked', receiptX3PropZero.receiptId, 'carol-token');

  const receiptX3PropEmpty = await runQueryTrial('x3-derived-linked-prop-empty', {
    type: 'DerivedPropHost',
    where: { id: 'prop-host-empty' },
  });
  assert.equal(receiptX3PropEmpty.results[0].evalFunctions[0].output.props[0].primarySecretNote, null);
  await assertReadableAndListed('X3 linked prop p-empty alice pre-update', receiptX3PropEmpty, 'alice-token');
  await assertBlockedAndExcluded('X3 linked prop p-empty carol pre-update', receiptX3PropEmpty.receiptId, 'carol-token');

  // Post-update check for X2a/X2b/X2c and X3 linked prop: populate p-empty & g-empty -> carol stays 403/excluded, alice stays 200.
  await rlsDb.withOwner('alice', async () => {
    const livePEmpty = await aliceSeed.read({ type: 'PropPolicyRecord', id: 'p-empty' });
    await aliceSeed.edit({ type: 'PropPolicyRecord', id: 'p-empty' }, livePEmpty.revision, { secretNote: 'LATER-EXEC-NOTE' });
    const liveGEmpty = await aliceSeed.read({ type: 'GlobalPropSecRecord', id: 'g-empty' });
    await aliceSeed.edit({ type: 'GlobalPropSecRecord', id: 'g-empty' }, liveGEmpty.revision, { secretCode: 'LATER-GLOBAL-CODE' });
  });
  for (const [label, receipt] of [
    ['X2a post-update', receiptX2a],
    ['X2b post-update', receiptX2b],
    ['X2c post-update', receiptX2c],
    ['X3 linked prop p-empty post-update', receiptX3PropEmpty],
  ] as const) {
    await assertReadableAndListed(`${label} alice`, receipt, 'alice-token');
    await assertBlockedAndExcluded(`${label} carol`, receipt.receiptId, 'carol-token');
  }

  // Non-regression: point-read receiptPublic remains 200 & listed for carol.
  const receiptPublic = await gw.callService<any>(
    'trial_workflow_step',
    {
      _organization: orgId,
      workflowId: wf.id,
      baseRevision: 1,
      cases: [{
        name: 'r5-point-read-public-ok',
        object: { type: 'TestRecord', id: 'public-1' },
        assertions: [{
          kind: 'object_property',
          object: { type: 'PropPolicyRecord', id: 'p-public' },
          property: 'secretNote',
          equals: 'PUBLIC-NOTE-1',
        }],
      }],
    },
    200,
    'alice-token',
  );
  await assertReadableAndListed('receiptPublic alice', receiptPublic, 'alice-token');
  await assertReadableAndListed('receiptPublic carol', receiptPublic, 'carol-token');

  // [P1-5A] X5: caught forked query exceeding 2,000 rows MUST fail closed (409 LimitExceededError) and persist 0 receipts
  // BOTH when caught and swallowed AND when caught and rethrown as a wrapped non-provenance Error!
  const beforeX5Count = (await gw.callService<{ items: Array<{ receiptId: string }> }>(
    'list_trial_workflow_receipts',
    { _organization: orgId, workflowId: wf.id, limit: 100 },
    200,
    'alice-token',
  )).items.length;

  await rlsDb.withOwner('alice', async () => {
    const bulk = Array.from({ length: 2005 }, (_, idx) => ({
      ref: { type: 'GlobalPropSecRecord', id: `x5-bulk-${idx}` },
      properties: { id: `x5-bulk-${idx}`, label: `x5-bulk-${idx}` },
    }));
    await aliceSeed.createBatch(bulk);
  });

  for (const [caseName, rethrowWrapped] of [
    ['x5-caught-forked-swallowed', false],
    ['x5-caught-forked-wrapped', true],
  ] as const) {
    const res = await gw.callService<{ error?: string }>(
      'trial_workflow_step',
      {
        _organization: orgId,
        workflowId: wf.id,
        baseRevision: 1,
        cases: [{
          name: caseName,
          object: { type: 'TestRecord', id: 'public-1' },
          evalFunctions: [{ functionName: 'CatchingForkedOverflow', input: { rethrowWrapped } }],
        }],
      },
      409,
      'alice-token',
    );
    assert.ok(
      String(res.error ?? '').includes('Captured object read provenance exceeds limit'),
      `${caseName}: expected 409 provenance LimitExceededError, got: ${JSON.stringify(res)}`,
    );
  }

  const afterX5Count = (await gw.callService<{ items: Array<{ receiptId: string }> }>(
    'list_trial_workflow_receipts',
    { _organization: orgId, workflowId: wf.id, limit: 100 },
    200,
    'alice-token',
  )).items.length;
  assert.equal(afterX5Count, beforeX5Count, 'X5 caught forked provenance overflow must persist 0 receipts');
});

// Opt-in sibling checkout. The normal Foundry test suite has no dependency on an Agents binary.
// With MDN_AGENTS_DIR, MDN_AGENTS_API_BIN and the isolated test database set, run
// node --import tsx --test --test-name-pattern='two-repo Evolve' tests/119-*.test.ts
if (process.env.MDN_AGENTS_DIR) test('two-repo Evolve uses the Workbench actor, MCP preview and an independently reviewable Ontology branch', async t => {
  const { withSyntheticWorkbench } = await import(pathToFileURL(
    join(process.env.MDN_AGENTS_DIR!, 'scripts/verify-evolve-fleet-live.mjs'),
  ).href);
  const { default: express } = await import('express');
  const { mountWorkbenchAiFdeProxy } = await import('../apps/gateway/workbench-aifde-proxy.js');
  setPublishedMode(t);
  const f = await setupEvolveInstallation(t);
  await f.grantClearance(baselineModel, true);
  await f.grantClearance(candidateModel, true);
  const { driver, calls } = createSyntheticTrialDriver();
  await setGrants(f.db, 'fleet-reviewer', [
    ...businessGrants(f.model), { resource: f.model.document.id, permission: 'manage_definition' },
  ]);
  const gateway = await startGateway(t, f, { driver, extraTokens: {
    'requester-token': { owner: 'fleet-reviewer', scopes: [...principal.scopes] },
  } });
  const saved = await gateway.callService('save_workflow', workflowBody());
  await gateway.callService('publish_workflow', { id: saved.id, revision: saved.revision, targetType });

  const change = { kind: 'property', name: 'intentScore', object_type: targetType, value_type: 'number', rationale: 'Record measured intent for triage.' };
  const answers = new Map<string, unknown>([
    ['analysis', { analysis: 'reduce tokens', criterion: 'retain validation' }],
    ['test_creation', { rubric: 'check final name', failure_condition: 'wrong value' }],
    ['model_swapping', { model_index: 0, reason: 'cleared model' }],
    ['prompt_engineering', { system_prompt: 'Apply StageEdit. ValidateEdit then submit.', rationale: 'concise' }],
    ['evaluation', { accept: false, reason: 'require more evidence' }],
    ['proposal_writing', { summary: 'Investigate workflow and record data',
      workflow_structure: { functions: ['ValidateEdit', 'ScoreEditNumeric'] }, ontology_change: change }],
  ]);
  const seen: string[] = [];
  const advisor = createServer(async (req, res) => {
    try {
      let body = '';
      for await (const chunk of req) body += chunk;
      const role = JSON.parse(JSON.parse(body).messages[1].content).role;
      if (!answers.has(role)) throw new Error('Unknown specialist');
      seen.push(role);
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ choices: [{ message: { content: JSON.stringify(answers.get(role)) } }],
        usage: { prompt_tokens: 72, completion_tokens: 18, total_tokens: 90 } }));
    } catch { res.writeHead(400).end(); }
  }).listen(0, '127.0.0.1');
  await once(advisor, 'listening');
  t.after(() => { advisor.close(); });

  type Request = (path: string, payload?: unknown) => Promise<any>;
  const mount = async (options: { baseUrl: string; token: string; defaultOntology: string; defaultMcpServerId: string }) => {
    const app = express();
    app.use(express.json());
    mountWorkbenchAiFdeProxy(app, () => ({ ...principal, owner: 'fleet-reviewer' }),
      { ...options, outboxReconcileIntervalMs: 0, timeoutMs: 60000 });
    const proxy = app.listen(0, '127.0.0.1');
    await once(proxy, 'listening');
    t.after(() => { proxy.close(); });
    return async (path: string, payload?: unknown) => {
      const response = await fetch(`http://127.0.0.1:${(proxy.address() as AddressInfo).port}/workbench/aifde/${path}`, {
        method: payload === undefined ? 'GET' : 'POST', redirect: 'error',
        headers: { 'content-type': 'application/json', authorization: 'Bearer fixture', 'x-mdn-agents-subject': 'ignored' },
        body: JSON.stringify(payload),
      });
      const body = await response.json();
      if (!response.ok) throw new Error(`${path} HTTP ${response.status} ${JSON.stringify(body).slice(0, 500)}`);
      return body;
    };
  };

  await withSyntheticWorkbench({
    provider: candidateModel.provider, model: candidateModel.name,
    modelURL: `http://127.0.0.1:${(advisor.address() as AddressInfo).port}/v1`,
    endpoint: gateway.origin + '/mcp/admin', bearer: token, ontology: f.model.document.id,
    workflow: saved.id, step: workflowBody().proposal.name, revision: String(saved.revision),
    cases: [{ name: 'consult', fixtureActions: [{ name: 'seed', action: 'SeedRecord', input: { id: 'fa-1', name: 'initial' }, as: 'rec' }],
      inputs: { object: { $ref: 'rec' } }, assertions: [{ kind: 'validation_passed', expected: true }] }],
  }, mount, async ({ direct, evolve, runId, teamId, mcpId }: {
    direct: Request; evolve: Request; runId: string; teamId: string; mcpId: string;
  }) => {
    const path = 'evolve/runs/' + runId;
    await evolve(path + '/execute', {});
    const { run } = await evolve(path);
    assert.equal(run.created_by, 'fleet-reviewer');
    assert.equal(run.status, 'completed_no_improvement', run.stop_reason);
    assert.deepEqual(seen, [...answers.keys()]);
    assert.equal(calls.length, 2);
    assert.ok(run.foundry_receipt_id && run.foundry_receipt_digest);
    assert.deepEqual(run.evidence_summary.specialist_recommendation.ontology_change, change);

    const { result } = await evolve(path + '/recommendations/preview-structure', {});
    assert.equal(result.workflowId, saved.id);
    assert.equal(result.baseRevision, saved.revision);
    assert.equal(result.validation.mode, 'static');
    assert.deepEqual(result.diff.functions.added, ['ScoreEditNumeric']);
    assert.ok(result.structureDigest);
    assert.equal(result.candidateBody, undefined);
    await assert.rejects(evolve(path + '/recommendations/inspect-adoption', {}), /HTTP 4/);
    const handoff = (session_id: string) => evolve(path + '/recommendations/handoff-ontology', { session_id });
    await assert.rejects(handoff(randomUUID()), /HTTP 4/);
    const agent = await direct('agents', {
      name: 'isolated-fde', team_id: teamId, provider: candidateModel.provider, model: candidateModel.name,
      system_prompt: 'Investigate ontology changes in a branch', fde_profile: 'foundry_fde', mcp_server_ids: [mcpId],
      tools: ['ontology_create_branch', 'ontology_update_branch', 'ontology_prepare_branch', 'ontology_analyze_change_impact'],
    });
    const session = await direct('sessions', { agent_id: agent.id, title: 'Branch only', mcp_server_id: mcpId,
      target_ontology: f.model.document.id, mode: 'ontology_editing' });
    const prepare = () => evolve(path + '/recommendations/prepare-ontology', { session_id: session.id });
    await assert.rejects(prepare(), /HTTP 409/);
    const { result: submitted } = await handoff(session.id);
    assert.equal(submitted.session_id, session.id);
    assert.equal(submitted.status, 'submitted');
    assert.equal(submitted.requires_independent_approval, true);
    assert.equal(submitted.impact.status, 'analyzed');
    assert.equal(submitted.impact.ontologyRelease, f.model.release);
    assert.ok(submitted.impact.affectedRidCount > 0);
    assert.equal((await handoff(session.id)).result.event_id, submitted.event_id);
    const { result: prepared } = await prepare();
    assert.equal(prepared.runId, runId);
    assert.equal(prepared.requestedBy, 'fleet-reviewer');
    assert.equal(prepared.workflowId, saved.id);
    assert.equal(prepared.baseRevision, saved.revision);
    assert.equal(prepared.status, 'submitted');
    assert.equal(prepared.requiresIndependentApproval, true);
    assert.equal(prepared.trialReceiptId, run.foundry_receipt_id);
    assert.equal(prepared.trialReceiptDigest, run.foundry_receipt_digest);
    assert.equal(prepared.impactDigest, submitted.impact.impactDigest);
    assert.deepEqual(prepared.change, change);
    assert.deepEqual((await prepare()).result, prepared);
    const branch = await gateway.callService('get_branch', { id: prepared.branchId });
    assert.equal(branch.id, prepared.branchId);
    assert.equal(branch.state, 'submitted');
    assert.equal(branch.revision, prepared.branchRevision);
    assert.equal(branch.base_release, f.model.release);
    assert.match(branch.candidate, /^[a-f0-9]{64}$/);
    assert.equal(branch.candidate, prepared.candidateDigest);
    assert.notEqual(branch.candidate, branch.base_release);
    const object = branch.body.objectTypes.find((item: { apiName: string }) => item.apiName === targetType);
    assert.deepEqual(object.properties.intentScore, {
      description: change.rationale, required: false, schema: { type: 'number' },
    });
    // Both principals can manage definitions. Neither is independent of this proposal.
    const review = { id: branch.id, revision: branch.revision, release: branch.candidate };
    for (const credential of [token, 'requester-token']) {
      const denial = await gateway.callService('review_branch', review, 403, credential);
      assert.match(JSON.stringify(denial), /separate reviewer/);
    }
    assert.equal((await gateway.callService('get_branch', { id: branch.id })).state, 'submitted');
    const events = await direct('sessions/' + session.id + '/events');
    const receipts = events.filter((e: any) => e.event_type === 'evolve_fleet.ontology_branch_prepared');
    assert.equal(receipts.length, 1);
    assert.equal(receipts[0].payload.handoff_event_id, submitted.event_id);
    assert.deepEqual(receipts[0].payload.result, prepared);
    const messages = events.filter((e: any) => e.event_type === 'user.message');
    assert.equal(messages.length, 1);
    assert.equal(messages[0].id, submitted.event_id);
    const packet = JSON.parse(messages[0].payload.message.split('\n').at(-1));
    assert.equal(packet.run_id, runId);
    assert.equal(packet.trial_receipt_digest, run.foundry_receipt_digest);
    assert.deepEqual(packet.recommendation, change);
    assert.deepEqual(packet.impact, submitted.impact);
    assert.equal((await f.metadata.active()).release, f.model.release);
    const current = await gateway.callService('inspect_workflow_revisions', { workflowId: saved.id });
    assert.equal(current.publishedRevision, saved.revision);
  });
});
