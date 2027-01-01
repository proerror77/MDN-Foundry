import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import { chromium } from 'playwright-core';
import { createHostApp } from '../apps/gateway/host.js';
import {
  AIFDE_MODES,
  computeCanonicalArtifactDigest,
  filterScopedAiFdeResponse,
  isTerminalTurnStatus,
  matchesAiFdeScope,
  TERMINAL_TURN_STATUSES,
  type WorkbenchAiFdeProxyOptions,
} from '../apps/gateway/workbench-aifde-proxy.js';
import { readConfig } from '../packages/core/config.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { fixture } from './platform-fixture.js';

function personalLifeOntology(): OntologyDocument {
  return {
    id: 'PersonalLife',
    version: '1.4.0',
    interfaceTypes: [
      {
        apiName: 'AuditableEntity',
        description: '可审计实体接口',
        properties: {
          id: { description: '标识', required: true, schema: { type: 'string' } },
          notes: { description: '备注', required: false, schema: { type: 'string' } },
        },
        optionalProperties: ['notes'],
        links: {},
        actions: {},
      },
    ],
    objectTypes: [
      {
        apiName: 'Person',
        displayName: '人物',
        description: '个人关系网中的人物',
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {
          AuditableEntity: {
            properties: { id: 'id', notes: 'notes' },
            links: {},
            actions: {},
          },
        },
        properties: {
          id: { description: '人物编号', required: true, schema: { type: 'string' } },
          name: { description: '姓名', required: true, schema: { type: 'string' } },
          relationship: { description: '关系标签', required: false, schema: { type: 'string' } },
          notes: { description: '备注', required: false, schema: { type: 'string' } },
        },
      },
      {
        apiName: 'Task',
        displayName: '待办事项',
        description: '个人待办任务',
        primaryKey: 'id',
        titleProperty: 'title',
        interfaces: {},
        properties: {
          id: { description: '任务编号', required: true, schema: { type: 'string' } },
          title: { description: '标题', required: true, schema: { type: 'string' } },
        },
      },
    ],
    actionTypes: [
      {
        apiName: 'UpdatePersonRelation',
        description: '更新人物关系标签与备注',
        parameters: {
          type: 'object',
          additionalProperties: false,
          properties: {
            person: { type: 'object' },
            relationship: { type: 'string' },
            notes: { type: 'string' },
            expectedRevision: { type: 'integer' },
          },
          required: ['person', 'relationship', 'expectedRevision'],
        },
        objectParameters: { person: 'Person' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'person' },
            expectedRevision: { parameter: 'expectedRevision' },
            properties: {
              relationship: { parameter: 'relationship' },
              notes: { parameter: 'notes' },
            },
          },
        ],
        result: { type: 'Person', id: { parameter: 'person', path: ['id'] } },
      },
      {
        apiName: 'TagAuditable',
        description: '为实现 AuditableEntity 接口的对象打标记',
        parameters: {
          type: 'object',
          additionalProperties: false,
          properties: {
            target: { type: 'object' },
            expectedRevision: { type: 'integer' },
          },
          required: ['target', 'expectedRevision'],
        },
        objectParameters: { target: 'AuditableEntity' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'target' },
            expectedRevision: { parameter: 'expectedRevision' },
            properties: { notes: { literal: 'audited' } },
          },
        ],
        result: { type: 'Person', id: { parameter: 'target', path: ['id'] } },
      },
      {
        apiName: 'CompleteTask',
        description: '标记待办完成',
        parameters: {
          type: 'object',
          additionalProperties: false,
          properties: {
            task: { type: 'object' },
            expectedRevision: { type: 'integer' },
          },
          required: ['task', 'expectedRevision'],
        },
        objectParameters: { task: 'Task' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'task' },
            expectedRevision: { parameter: 'expectedRevision' },
            properties: { title: { literal: 'done' } },
          },
        ],
        result: { type: 'Task', id: { parameter: 'task', path: ['id'] } },
      },
    ],
    linkTypes: [],
    functionTypes: [],
    dataSources: [],
  };
}

test('Unit: buildStructuredProposalDiff handles snake_case expected_output, undefined expectedOutput, and malformed payloads without throwing', async () => {
  const drawerPath = join(process.cwd(), 'apps/ontology-workbench/ai-fde-drawer.js');
  const mod = (await import(pathToFileURL(drawerPath).href)) as {
    buildStructuredProposalDiff: (p: unknown) => {
      kind: string | null;
      counts: { add: number; modify: number; remove: number };
      sections: Array<{ title: string; rows: Array<{ op: string; tag: string; name: string; detail: string }> }>;
    } | null;
    formatVerificationReceiptSummary: (p: unknown) => { verified: boolean; headline: string } | null;
    safeJsonPreview: (v: unknown, maxLen?: number, fallback?: string) => string;
  };

  // Exact reproduction of live proposal 95624022 using snake_case test_cases + expected_output
  const snakeCaseProposal = {
    id: '95624022',
    title: 'Function: classifyContact@1.0.0',
    status: 'awaiting_human_approval',
    artifact: {
      kind: 'wasm_function',
      name: 'classifyContact',
      version: '1.0.0',
      function_kind: 'row_transform',
      language: 'javascript',
      source: 'function classifyContact(row) { return { ...row, family: true }; }',
      source_digest: 'a'.repeat(64),
      test_cases: [
        {
          name: 'mother_case',
          input: { name: '蔡詩穎', relation: 'mother' },
          expected_output: { name: '蔡詩穎', relation: 'mother', family: true },
        },
        {
          name: 'missing_expected_case',
          input: { name: 'unknown' },
          // Neither expectedOutput nor expected_output!
        },
        {
          name: 'explicit_undefined_case',
          input: {},
          expectedOutput: undefined,
        },
        null,
        'corrupt-entry',
      ],
    },
  };

  const diff = mod.buildStructuredProposalDiff(snakeCaseProposal);
  assert.ok(diff, 'Structured diff must render for snake_case wasm_function proposal');
  assert.equal(diff.kind, 'wasm_function');
  const testSection = diff.sections.find((s) => s.title.startsWith('沙箱单元测试'));
  assert.ok(testSection, 'Test cases section must exist');
  assert.equal(testSection.rows.length, 3, 'Null/non-object corrupt entries must be filtered cleanly');
  assert.ok(
    testSection.rows[0]!.detail.includes('"family":true'),
    `Expected snake_case expected_output serialized cleanly, got: ${testSection.rows[0]!.detail}`,
  );
  assert.ok(
    testSection.rows[1]!.detail.includes('未指定'),
    `Expected missing expectedOutput fallback "未指定", got: ${testSection.rows[1]!.detail}`,
  );
  assert.ok(
    testSection.rows[2]!.detail.includes('未指定'),
    `Expected explicit undefined fallback "未指定", got: ${testSection.rows[2]!.detail}`,
  );

  // Malformed proposal with throwing getter must NOT throw from buildStructuredProposalDiff
  const toxicProposal = {
    id: 'toxic-1',
    get artifact() {
      throw new Error('corrupt getter');
    },
  };
  assert.equal(mod.buildStructuredProposalDiff(toxicProposal), null);
  assert.equal(mod.formatVerificationReceiptSummary(toxicProposal), null);

  // Circular reference in safeJsonPreview must never throw
  const circular: Record<string, unknown> = { a: 1 };
  circular.self = circular;
  assert.equal(typeof mod.safeJsonPreview(circular, 40, '未指定'), 'string');
  assert.equal(mod.safeJsonPreview(undefined, 80, '未指定'), '未指定');

  // Verify solution-views.js defensive helpers handle snake_case & missing objectInputs
  const svMod = (await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/solution-views.js')).href)) as {
    buildActionInitial: (a: unknown, o: unknown) => Record<string, unknown>;
    classifySolutionViews: (views: unknown) => { standaloneActions: unknown[]; objectActions: unknown[] };
    buildPreviewInstallation: (spec: unknown) => { views: Array<{ action?: { objectInputs: string[] } }> } | null;
  };
  const initial = svMod.buildActionInitial(
    { name: 'UpdatePerson', object_inputs: ['person'], parameters: { type: 'object', properties: { expectedRevision: { type: 'integer' } } } },
    { ref: { type: 'Person', id: 'p-1' }, revision: 4 },
  );
  assert.deepEqual(initial, { person: { type: 'Person', id: 'p-1' }, expectedRevision: 4 });

  const classified = svMod.classifySolutionViews([
    null,
    { id: 'act-no-inputs', title: 'Standalone', kind: 'action_form', object_type: 'Person', action: { name: 'CreateNote' } },
    { id: 'act-with-inputs', title: 'Edit', kind: 'action_form', object_type: 'Person', action: { name: 'UpdatePerson', object_inputs: ['person'] } },
  ]);
  assert.equal(classified.standaloneActions.length, 1);
  assert.equal(classified.objectActions.length, 1);

  const previewInstall = svMod.buildPreviewInstallation({
    id: 'people-hub',
    object_type: 'Person',
    views: [{ id: 'act-1', title: 'Edit', kind: 'action_form', action: 'UpdatePerson' }],
    preview_actions: { UpdatePerson: { name: 'UpdatePerson', object_inputs: ['person'] } },
  });
  assert.deepEqual(previewInstall?.views[0]?.action?.objectInputs, ['person']);
});

test('Unit: Smart default mode routing, rich ontology_assistant live context, and terminal turn polling states', async () => {
  const drawerMod = (await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/ai-fde-drawer.js')).href)) as {
    DEFAULT_AIFDE_MODES: Array<{ id: string; label: string; scopePill: string }>;
    TERMINAL_TURN_STATUSES: Set<string>;
    isTerminalTurnStatus: (status: unknown) => boolean;
    resolveDefaultModeForPage: (page: string) => string;
    buildLiveContextSnapshot: (state: unknown) => {
      ontology: string | null;
      selectedObject: { ref: { type: string; id: string }; revision: number | null; properties: Record<string, unknown> | null } | null;
      availableActionTypes: Array<{ apiName: string }>;
    };
    formatContextPromptPrefix: (
      live: unknown,
      dismissed: Set<string>,
      attachments: unknown[],
      options?: { mode?: string },
    ) => string;
    inspectSessionTurnOutcome: (
      eventsRaw: unknown,
      afterSeq?: number,
      responseMeta?: unknown,
    ) => {
      terminal: boolean;
      status: string | null;
      replyText: string | null;
      blockerText: string | null;
      seq: number;
    };
  };

  // 1. ontology_assistant mode registered alongside all 6 engineering modes
  const oaMode = drawerMod.DEFAULT_AIFDE_MODES.find((m) => m.id === 'ontology_assistant');
  assert.ok(oaMode, 'DEFAULT_AIFDE_MODES must include ontology_assistant');
  assert.equal(oaMode.label, '本体业务助手');
  assert.equal(oaMode.scopePill, '业务查改 · 受控确认');
  assert.equal(drawerMod.DEFAULT_AIFDE_MODES.length, 8);

  // 2. Smart context-aware default mode mapping
  for (const page of ['objects', 'graph', 'solutionViews', 'published']) {
    assert.equal(drawerMod.resolveDefaultModeForPage(page), 'ontology_assistant', `Page ${page} -> ontology_assistant`);
  }
  for (const page of ['pipelines', 'dataSources', 'imports']) {
    assert.equal(drawerMod.resolveDefaultModeForPage(page), 'data_integration', `Page ${page} -> data_integration`);
  }
  for (const page of ['model', 'branches']) {
    assert.equal(drawerMod.resolveDefaultModeForPage(page), 'ontology_editing', `Page ${page} -> ontology_editing`);
  }
  for (const page of ['functionInvocations', 'functions']) {
    assert.equal(drawerMod.resolveDefaultModeForPage(page), 'functions_editing', `Page ${page} -> functions_editing`);
  }
  for (const page of ['alerts', 'machinery', 'audit', 'processes', 'rules', 'governanceBundles']) {
    assert.equal(drawerMod.resolveDefaultModeForPage(page), 'governance_triage', `Page ${page} -> governance_triage`);
  }
  assert.equal(drawerMod.resolveDefaultModeForPage('sqlStudio'), 'exploration');

  // 3. Rich live context for ontology_assistant (selected object properties + matching ActionTypes incl. interface)
  const doc = personalLifeOntology();
  const snap = drawerMod.buildLiveContextSnapshot({
    ontology: 'PersonalLife',
    page: 'objects',
    activeType: 'Person',
    membership: { version: '1.4.0', release: 'rel-140' },
    model: doc,
    selected: {
      ref: { type: 'Person', id: 'person-mom' },
      revision: 3,
      properties: { id: 'person-mom', name: '蔡詩穎', relationship: '', notes: '待补充家庭关系' },
    },
  });
  assert.equal(snap.ontology, 'PersonalLife');
  assert.equal(snap.selectedObject?.ref.id, 'person-mom');
  assert.equal(snap.selectedObject?.properties?.name, '蔡詩穎');
  const actionNames = snap.availableActionTypes.map((a) => a.apiName);
  assert.ok(actionNames.includes('UpdatePersonRelation'), 'Must include direct Person ActionType');
  assert.ok(actionNames.includes('TagAuditable'), 'Must include interface-matching ActionType');
  assert.equal(actionNames.includes('CompleteTask'), false, 'Must exclude unrelated Task ActionType');

  const promptPrefix = drawerMod.formatContextPromptPrefix(snap, new Set(), [], { mode: 'ontology_assistant' });
  assert.ok(promptPrefix.includes('[选中对象完整属性]'));
  assert.ok(promptPrefix.includes('蔡詩穎'));
  assert.ok(promptPrefix.includes('UpdatePersonRelation'));
  assert.ok(promptPrefix.includes('TagAuditable'));
  assert.equal(promptPrefix.includes('CompleteTask'), false);

  // 4. Terminal turn polling states (both frontend and backend sets match)
  for (const st of ['requires_action', 'blocked', 'completed', 'failed', 'cancelled', 'idle']) {
    assert.equal(drawerMod.TERMINAL_TURN_STATUSES.has(st), true);
    assert.equal(TERMINAL_TURN_STATUSES.has(st), true);
    assert.equal(drawerMod.isTerminalTurnStatus(st), true);
    assert.equal(isTerminalTurnStatus(st), true);
  }
  for (const st of ['running', 'in_progress', 'queued', 'pending', '']) {
    assert.equal(drawerMod.isTerminalTurnStatus(st), false);
    assert.equal(isTerminalTurnStatus(st), false);
  }

  // Real Agents runs acknowledge the message, execute, then publish the goal summary.
  const events = [
    { seq: 1, event_type: 'user.message', payload: { message: 'echo' } },
    { seq: 2, event_type: 'session.status_running', payload: { status: 'running' } },
    { seq: 3, event_type: 'llm.response', payload: { final_message: 'unconfirmed' } },
  ];
  const active = drawerMod.inspectSessionTurnOutcome(events, 0, { status: 'idle' });
  assert.equal(active.terminal, false);
  assert.equal(active.status, 'running');
  assert.equal(active.replyText, null);
  const completed = drawerMod.inspectSessionTurnOutcome([
    ...events,
    { seq: 4, event_type: 'session.goal.completed', payload: { summary: 'OK', reason: 'OK' } },
    { seq: 5, event_type: 'session.status_terminated', payload: { status: 'terminated' } },
  ], active.seq);
  assert.equal(completed.terminal, true);
  assert.equal(completed.status, 'completed');
  assert.equal(completed.replyText, 'OK');
  assert.equal(completed.blockerText, null);
  assert.equal(drawerMod.inspectSessionTurnOutcome([
    { seq: 4, event_type: 'session.goal.blocked', payload: { reason: 'needs input' } },
  ], active.seq).blockerText, 'needs input');

  const delayed = [
    { seq: 6, event_type: 'session.goal.completed', payload: { summary: 'old' } },
    { seq: 7, event_type: 'user.message', payload: { message: 'next' } },
    { seq: 8, event_type: 'session.status_running' },
  ];
  const pending = drawerMod.inspectSessionTurnOutcome(delayed, 5, delayed[1]);
  assert.equal(pending.terminal, false);
  assert.equal(pending.replyText, null);
  assert.equal(drawerMod.inspectSessionTurnOutcome([
    ...delayed, { seq: 9, event_type: 'session.goal.completed', payload: { summary: 'new' } },
  ], 5, delayed[1]).replyText, 'new');

  // Polling outcome stops cleanly on requires_action (both with and without assistant.message)
  const reqActionNoMsg = drawerMod.inspectSessionTurnOutcome(
    {
      status: 'requires_action',
      events: [
        { seq: 1, event_type: 'user.message', payload: { message: '蔡詩穎 这是我妈' } },
        { seq: 2, event_type: 'session.requires_action', payload: { reason: '请确认调用 UpdatePersonRelation(relationship="母亲")' } },
      ],
    },
    0,
  );
  assert.equal(reqActionNoMsg.terminal, true);
  assert.equal(reqActionNoMsg.status, 'requires_action');
  assert.ok(reqActionNoMsg.blockerText?.includes('UpdatePersonRelation'));
  assert.equal(reqActionNoMsg.seq, 2);

  const blockedOutcome = drawerMod.inspectSessionTurnOutcome(
    [
      { seq: 3, event_type: 'assistant.message', payload: { message: '无法直接执行修改。' } },
      { seq: 4, event_type: 'session.status_changed', payload: { status: 'blocked', reason: '需要确认后才可修改关系' } },
    ],
    2,
  );
  assert.equal(blockedOutcome.terminal, true);
  assert.equal(blockedOutcome.status, 'blocked');
  assert.equal(blockedOutcome.replyText, '无法直接执行修改。');
  assert.equal(blockedOutcome.blockerText, '需要确认后才可修改关系');

  const stillRunning = drawerMod.inspectSessionTurnOutcome(
    {
      status: 'running',
      events: [{ seq: 1, event_type: 'user.message', payload: { message: '思考中' } }],
    },
    0,
  );
  assert.equal(stillRunning.terminal, false);
  assert.equal(stillRunning.status, 'running');
});

test('HTTP Integration: workbench-aifde-proxy enforces MCP-server & ontology scoping on proposals/sessions, stamps metadata, and exposes ontology_assistant', async (t) => {
  // Pure unit checks for scope filter
  assert.equal(matchesAiFdeScope({ id: '1', mcp_server_id: 'mcp-personal', target_ontology: 'PersonalLife' }, { mcpServerId: 'mcp-personal', ontology: 'PersonalLife' }), true);
  assert.equal(matchesAiFdeScope({ id: '2', mcp_server_id: 'mcp-company', target_ontology: 'MDNCompany' }, { mcpServerId: 'mcp-personal', ontology: 'PersonalLife' }), false);
  assert.equal(matchesAiFdeScope({ id: '3', artifact: { ontology: 'MDNCompany' } }, { mcpServerId: 'mcp-personal', ontology: 'PersonalLife' }), false);
  assert.equal(matchesAiFdeScope({ id: '4', metadata: { target_ontology: 'MDNCompany' } }, { ontology: 'PersonalLife' }), false);
  assert.equal(matchesAiFdeScope({ id: '5', title: 'Untagged legacy proposal' }, { mcpServerId: 'mcp-personal', ontology: 'PersonalLife' }), true);
  const filteredEnvelope = filterScopedAiFdeResponse(
    {
      sessions: [
        { id: 's-personal', mcp_server_id: 'mcp-personal', target_ontology: 'PersonalLife' },
        { id: 's-company', mcp_server_id: 'mcp-company', target_ontology: 'MDNCompany' },
      ],
    },
    { mcpServerId: 'mcp-personal', ontology: 'PersonalLife' },
  ) as { sessions: Array<{ id: string }> };
  assert.deepEqual(
    filteredEnvelope.sessions.map((s) => s.id),
    ['s-personal'],
  );

  // Spin up an intentionally unfiltered upstream mock (simulating cross-ontology leakage from shared MDN-Agents!)
  const recorded: Array<{ method: string; url: string; body?: Record<string, unknown> }> = [];
  const rawProposals: Array<Record<string, unknown>> = [
    {
      id: '95624022',
      mcp_server_id: 'mcp-personal',
      target_ontology: 'PersonalLife',
      title: 'PersonalLife snake_case function proposal',
      status: 'approved',
      created_by: 'operator@personal',
      approved_by: 'reviewer@personal',
      artifact: {
        kind: 'wasm_function',
        ontology: 'PersonalLife',
        name: 'tagFamilyMember',
        function_kind: 'row_transform',
        language: 'javascript',
        version: '1.0.0',
        source: 'function tagFamilyMember(row) { return { ...row, family: true }; }',
        source_digest: createHash('sha256')
          .update('function tagFamilyMember(row) { return { ...row, family: true }; }', 'utf8')
          .digest('hex'),
        test_cases: [
          {
            name: 'mom_tag',
            input: { name: '蔡詩穎' },
            expected_output: { name: '蔡詩穎', family: true },
          },
        ],
      },
    },
    {
      id: 'prop-mdn-company-leak',
      mcp_server_id: 'mcp-company',
      target_ontology: 'MDNCompany',
      title: 'MDNCompany CRM Pipeline (MUST NOT LEAK to PersonalLife)',
      status: 'awaiting_human_approval',
      artifact: { kind: 'pipeline_draft', ontology: 'MDNCompany' },
    },
    {
      id: 'prop-ontology-only-leak',
      title: 'MDNCompany Branch without mcp_server_id (MUST NOT LEAK)',
      status: 'awaiting_human_approval',
      artifact: { kind: 'ontology_branch', ontology: 'MDNCompany' },
    },
  ];
  rawProposals[0]!.artifact_digest = computeCanonicalArtifactDigest(rawProposals[0]!.artifact);

  const rawSessions: Array<Record<string, unknown>> = [
    {
      id: 'sess-personal-1', created_by: 'personal-owner',
      title: 'PersonalLife · 本体业务助手',
      mcp_server_id: 'mcp-personal',
      target_ontology: 'PersonalLife',
      status: 'idle',
    },
    {
      id: 'sess-company-machinery',
      title: 'MDNCompany Standing Machinery Watcher',
      mcp_server_id: 'mcp-company',
      metadata: { target_ontology: 'MDNCompany' },
      status: 'running',
    },
  ];

  const readJson = async (req: IncomingMessage): Promise<Record<string, unknown> | undefined> => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    if (!chunks.length) return undefined;
    return JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown>;
  };

  const mockServer = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    const parsedUrl = new URL(req.url ?? '/', 'http://127.0.0.1');
    const body = req.method === 'POST' ? await readJson(req) : undefined;
    recorded.push({ method: req.method ?? 'GET', url: req.url ?? '/', body });
    const send = (status: number, data: unknown) => {
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(data));
    };

    if (req.method === 'GET' && parsedUrl.pathname === '/healthz') return send(200, { status: 'ok' });
    if (req.method === 'GET' && parsedUrl.pathname === '/api/providers') return send(200, [{ id: 'p1', name: 'openai' }]);
    // Simulate older MDN-Agents returning only 6 engineering modes (without ontology_assistant)
    if (req.method === 'GET' && parsedUrl.pathname === '/api/fde/modes') {
      return send(200, { modes: AIFDE_MODES.filter((m) => m.id !== 'ontology_assistant') });
    }
    // Intentionally ignore query params on upstream to test proxy defense-in-depth filtering!
    if (req.method === 'GET' && parsedUrl.pathname === '/api/fde/proposals') {
      return send(200, rawProposals);
    }
    if (req.method === 'GET' && parsedUrl.pathname === '/api/fde/proposals/95624022') {
      return send(200, rawProposals[0]);
    }
    if (req.method === 'POST' && parsedUrl.pathname === '/api/fde/proposals/95624022/apply-receipt') {
      return send(200, { ok: true });
    }
    if (req.method === 'POST' && parsedUrl.pathname === '/api/fde/proposals') {
      return send(200, { id: 'prop-new-1', ...body });
    }
    if (req.method === 'GET' && parsedUrl.pathname === '/api/sessions') {
      return send(200, { items: rawSessions });
    }
    if (req.method === 'POST' && parsedUrl.pathname === '/api/sessions') {
      return send(200, { id: 'sess-new-1', created_by: 'personal-owner', status: 'requires_action', reason: '需要确认人物关系更新', ...body });
    }
    return send(404, { error: 'Not found' });
  });
  mockServer.listen(0, '127.0.0.1');
  await once(mockServer, 'listening');
  t.after(() => new Promise<void>((resolve) => mockServer.close(() => resolve())));
  const mockUrl = `http://127.0.0.1:${(mockServer.address() as AddressInfo).port}`;

  const f = await fixture();
  t.after(f.close);
  const doc = personalLifeOntology();
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(f.db, doc.functionTypes, new Map(), new Map());
  const admin = { owner: 'user:personal-owner', subject: 'personal-owner', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, admin.owner, [
    ...businessGrants(modelDef),
    { resource: doc.id, permission: 'edit_definition' as const },
    { resource: doc.id, permission: 'manage_definition' as const },
  ]);
  const access = await Access.load(f.db, admin);
  const meta = new Metadata(f.db, doc.id);
  const published = await meta.publish(doc, capabilities, access);

  const root = await mkdtemp(join(tmpdir(), 'mdn-aifde-scope-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const adminToken = 'tok-personal-scope-'.repeat(3);
  const server = createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));
  const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    PUBLIC_URL: origin,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: adminToken,
  });

  const aiFdeOpts: WorkbenchAiFdeProxyOptions = {
    baseUrl: mockUrl,
    token: 'upstream-personal-op-token',
    defaultMcpServerId: 'mcp-personal',
    defaultProjectId: 'proj-personal',
  };
  const host = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: (v) => v },
    doc.id,
    async (supplied) => {
      if (supplied === adminToken) return admin;
      throw new Error('Unauthorized');
    },
    undefined,
    {
      dataConnections: { snapshotStorageRoot: root, allowedInputRoots: [] },
      aiFde: aiFdeOpts,
    },
  );
  server.on('request', host.app);

  // 1. /modes merges ontology_assistant even when upstream omitted it
  const modesRes = await fetch(`${origin}/workbench/aifde/modes`, {
    headers: { Authorization: `Bearer ${adminToken}` },
  });
  assert.equal(modesRes.status, 200);
  const modesBody = (await modesRes.json()) as { modes: Array<{ id: string; scopePill: string }> };
  const oa = modesBody.modes.find((m) => m.id === 'ontology_assistant');
  assert.ok(oa, '/modes must include ontology_assistant');
  assert.equal(oa.scopePill, '业务查改 · 受控确认');

  // 2. GET /proposals forwards defaultMcpServerId + target_ontology AND filters out MDNCompany proposals
  const propRes = await fetch(`${origin}/workbench/aifde/proposals`, {
    headers: { Authorization: `Bearer ${adminToken}` },
  });
  assert.equal(propRes.status, 200);
  const scopedProposals = (await propRes.json()) as Array<{ id: string }>;
  assert.deepEqual(
    scopedProposals.map((p) => p.id),
    ['95624022'],
  );
  const propUpstreamReq = recorded.find((r) => r.method === 'GET' && r.url.startsWith('/api/fde/proposals'));
  assert.ok(propUpstreamReq?.url.includes('mcp_server_id=mcp-personal'), `Expected forwarded mcp_server_id: ${propUpstreamReq?.url}`);
  assert.ok(propUpstreamReq?.url.includes('target_ontology=PersonalLife'), `Expected forwarded target_ontology: ${propUpstreamReq?.url}`);

  // 3. GET /sessions forwards defaultMcpServerId + target_ontology AND filters out MDNCompany standing Machinery session
  const sessRes = await fetch(`${origin}/workbench/aifde/sessions`, {
    headers: { Authorization: `Bearer ${adminToken}` },
  });
  assert.equal(sessRes.status, 200);
  const scopedSessions = (await sessRes.json()) as { items: Array<{ id: string }> };
  assert.deepEqual(
    scopedSessions.items.map((s) => s.id),
    ['sess-personal-1'],
  );
  const sessUpstreamReq = recorded.find((r) => r.method === 'GET' && r.url.startsWith('/api/sessions'));
  assert.ok(sessUpstreamReq?.url.includes('mcp_server_id=mcp-personal'), `Expected forwarded mcp_server_id on /sessions: ${sessUpstreamReq?.url}`);
  assert.ok(sessUpstreamReq?.url.includes('target_ontology=PersonalLife'), `Expected forwarded target_ontology on /sessions: ${sessUpstreamReq?.url}`);

  // 4. POST /sessions sends target_ontology without its duplicate alias and keeps scope metadata
  const createSessRes = await fetch(`${origin}/workbench/aifde/sessions`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({
      mode: 'ontology_assistant',
      title: 'PersonalLife 助手',
      message: '蔡詩穎 这是我妈',
    }),
  });
  assert.equal(createSessRes.status, 200);
  const createdSess = (await createSessRes.json()) as {
    mode: string;
    mcp_server_id: string;
    target_ontology: string;
    metadata: Record<string, unknown>;
  };
  assert.equal(createdSess.mode, 'ontology_assistant');
  assert.equal(createdSess.mcp_server_id, 'mcp-personal');
  assert.equal(createdSess.target_ontology, 'PersonalLife');
  assert.equal(Object.hasOwn(createdSess, 'ontology'), false);
  assert.equal(createdSess.metadata.target_ontology, 'PersonalLife');
  assert.equal(createdSess.metadata.mcp_server_id, 'mcp-personal');

  // 5. POST /proposals stamps target_ontology + ontology + metadata alongside mcp_server_id
  const createPropRes = await fetch(`${origin}/workbench/aifde/proposals`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({
      mode: 'ontology_assistant',
      title: '补充人物关系',
      goal: '将蔡詩穎标记为母亲',
    }),
  });
  assert.equal(createPropRes.status, 200);
  const createdProp = (await createPropRes.json()) as {
    mcp_server_id: string;
    target_ontology: string;
    ontology: string;
    metadata: Record<string, unknown>;
  };
  assert.equal(createdProp.mcp_server_id, 'mcp-personal');
  assert.equal(createdProp.target_ontology, 'PersonalLife');
  assert.equal(createdProp.ontology, 'PersonalLife');
  assert.equal(createdProp.metadata.target_ontology, 'PersonalLife');

  // 6. POST /proposals/95624022/apply handles snake_case test_cases + expected_output cleanly!
  const applyRes = await fetch(`${origin}/workbench/aifde/proposals/95624022/apply`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${adminToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({
      expectedArtifactDigest: rawProposals[0]!.artifact_digest,
      expectedBaseReleaseDigest: published.release,
    }),
  });
  assert.equal(applyRes.status, 200);
  const applyBody = (await applyRes.json()) as { ok: boolean; outcome: string; result: { name: string } };
  assert.equal(applyBody.ok, true);
  assert.equal(applyBody.outcome, 'applied');
  assert.equal(applyBody.result.name, 'tagFamilyMember');
});

test('Playwright Chrome E2E: ontology_assistant smart default, rich Person context, requires_action terminal stop, and snake_case proposal isolation', async (t) => {
  let browser;
  try {
    browser = await chromium.launch({
      executablePath: process.env.WORKBENCH_CHROME || undefined,
      headless: true,
    });
  } catch (err) {
    if (!process.env.WORKBENCH_CHROME) {
      t.skip(`Chromium unavailable without WORKBENCH_CHROME: ${(err as Error).message}`);
      return;
    }
    throw err;
  }
  t.after(() => browser?.close());

  const sessionPosts: Array<Record<string, unknown>> = [];
  let eventsPollCount = 0;

  const mockProposals: Array<Record<string, unknown>> = [
    {
      id: '95624022',
      mcp_server_id: 'mcp-personal-e2e',
      target_ontology: 'PersonalLife',
      title: 'PersonalLife 函数提案 (snake_case expected_output)',
      goal: '测试 snake_case expected_output 与缺失 expectedOutput 不崩溃',
      mode: 'functions_editing',
      status: 'awaiting_human_approval',
      created_by: 'operator@personal',
      viewer_can_approve: false,
      viewer_approval_block_reason: 'four-eyes',
      artifact: {
        kind: 'wasm_function',
        ontology: 'PersonalLife',
        name: 'tagMom',
        version: '1.0.0',
        language: 'javascript',
        source: 'function tagMom(r) { return r; }',
        source_digest: 'b'.repeat(64),
        test_cases: [
          { name: 'snake_case_tc', input: { name: '蔡詩穎' }, expected_output: { name: '蔡詩穎', relation: '母亲' } },
          { name: 'undef_tc', input: { name: 'test' } },
        ],
      },
    },
    {
      id: 'mdn-company-foreign-999',
      mcp_server_id: 'mcp-company-other',
      target_ontology: 'MDNCompany',
      title: 'MDNCompany 跨本体提案（不应显示）',
      status: 'awaiting_human_approval',
      artifact: { kind: 'pipeline_draft', ontology: 'MDNCompany' },
    },
  ];

  const readJson = async (req: IncomingMessage): Promise<Record<string, unknown> | undefined> => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    if (!chunks.length) return undefined;
    return JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown>;
  };

  const mockServer = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const body = req.method === 'POST' ? await readJson(req) : undefined;
    const send = (status: number, data: unknown) => {
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(data));
    };

    if (req.method === 'GET' && url.pathname === '/healthz') return send(200, { status: 'ok' });
    if (req.method === 'GET' && url.pathname === '/api/providers') return send(200, [{ id: 'p1', name: 'claude' }]);
    if (req.method === 'GET' && url.pathname === '/api/fde/modes') return send(200, { modes: [...AIFDE_MODES] });
    if (req.method === 'GET' && url.pathname === '/api/fde/proposals') return send(200, mockProposals);
    if (req.method === 'POST' && url.pathname === '/api/sessions') {
      sessionPosts.push(body ?? {});
      return send(200, { id: 'sess-e2e-req-action', created_by: 'personal-e2e', status: 'requires_action' });
    }
    if (req.method === 'GET' && url.pathname === '/api/sessions/sess-e2e-req-action') {
      return send(200, { id: 'sess-e2e-req-action', created_by: 'personal-e2e' });
    }
    if (req.method === 'GET' && url.pathname === '/api/sessions/sess-e2e-req-action/events') {
      eventsPollCount += 1;
      return send(200, {
        status: 'requires_action',
        events: [
          { seq: 1, event_type: 'user.message', payload: { message: '蔡詩穎 这是我妈' } },
          {
            seq: 2,
            event_type: 'assistant.message',
            payload: { message: '我已识别到人物「蔡詩穎」(Person/person-mom)，准备调用 UpdatePersonRelation 将关系设为「母亲」，请确认。' },
          },
          {
            seq: 3,
            event_type: 'session.requires_action',
            payload: { reason: '等待用户确认执行 UpdatePersonRelation' },
          },
        ],
      });
    }
    return send(404, { error: `Unexpected route ${req.method} ${url.pathname}` });
  });
  mockServer.listen(0, '127.0.0.1');
  await once(mockServer, 'listening');
  t.after(() => new Promise<void>((resolve) => mockServer.close(() => resolve())));
  const mockUrl = `http://127.0.0.1:${(mockServer.address() as AddressInfo).port}`;

  const f = await fixture();
  t.after(f.close);
  const doc = personalLifeOntology();
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(f.db, doc.functionTypes, new Map(), new Map());
  const admin = { owner: 'user:personal-e2e', subject: 'personal-e2e', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, admin.owner, [
    ...businessGrants(modelDef),
    { resource: doc.id, permission: 'edit_definition' as const },
    { resource: doc.id, permission: 'manage_definition' as const },
  ]);
  const access = await Access.load(f.db, admin);
  const meta = new Metadata(f.db, doc.id);
  const published = await meta.publish(doc, capabilities, access);
  const objects = new Objects(f.db, published, access);
  await objects.create(
    { type: 'Person', id: 'person-mom' },
    { id: 'person-mom', name: '蔡詩穎', relationship: '', notes: '常住台北' },
  );

  const root = await mkdtemp(join(tmpdir(), 'mdn-aifde-e2e-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const adminToken = 'tok-personal-e2e-'.repeat(3);
  const server = createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));
  const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    PUBLIC_URL: origin,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: adminToken,
  });

  const host = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: (v) => v },
    doc.id,
    async (supplied) => {
      if (supplied === adminToken) return admin;
      throw new Error('Unauthorized');
    },
    undefined,
    {
      dataConnections: { snapshotStorageRoot: root, allowedInputRoots: [] },
      aiFde: {
        baseUrl: mockUrl,
        token: 'upstream-personal-e2e-token',
        defaultMcpServerId: 'mcp-personal-e2e',
      },
    },
  );
  server.on('request', host.app);

  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  const page = await context.newPage();
  page.setDefaultTimeout(12_000);
  const pageErrors: string[] = [];
  page.on('pageerror', (e) => pageErrors.push(e.message));

  await page.goto(`${origin}/workbench/`);
  await page.locator('#welcome-connect').click();
  await page.locator('#login input[type="password"]').fill(adminToken);
  await page.locator('#login').getByRole('button', { name: '连接', exact: true }).click();
  await page.locator('#definition-status[data-release]').waitFor();

  // Click Person "蔡詩穎" row on objects page so full properties load into state.selected
  await page.locator('#main table').getByText('蔡詩穎').first().click();
  await page.locator('.inspector-card').getByText('常住台北').waitFor({ state: 'visible' });

  // Open AI FDE drawer -> auto-selects ontology_assistant ("业务查改 · 受控确认")
  await page.locator('#ai-fde-toggle .aifde-dot.connected').waitFor({ state: 'visible' });
  await page.locator('#ai-fde-toggle').click();
  await page.locator('#ai-fde-drawer').waitFor({ state: 'visible' });
  assert.equal((await page.locator('[data-testid="aifde-mode-scope-pill"]').textContent())?.trim(), '业务查改 · 受控确认');
  const oaWorkspaceText = (await page.locator('[data-testid="aifde-oa-workspace"]').textContent()) ?? '';
  assert.ok(oaWorkspaceText.includes('蔡詩穎'), `Expected selected person in workspace: ${oaWorkspaceText}`);
  assert.ok(oaWorkspaceText.includes('UpdatePersonRelation'), `Expected Person ActionType in workspace: ${oaWorkspaceText}`);

  // Send everyday message -> stops cleanly on requires_action in 1 poll without hanging!
  await page.locator('.aifde-composer-input').fill('蔡詩穎 这是我妈');
  await page.locator('.aifde-send-btn').click();
  await page.locator('.aifde-msg-assistant').first().waitFor({ state: 'visible' });
  const replyText = (await page.locator('.aifde-msg-assistant').first().textContent()) ?? '';
  assert.ok(replyText.includes('UpdatePersonRelation'), `Expected assistant reply: ${replyText}`);
  assert.ok(replyText.includes('需确认操作'), `Expected requires_action status badge in message meta: ${replyText}`);
  assert.equal(eventsPollCount, 1, 'Polling must terminate on first poll upon requires_action without looping');
  assert.equal(sessionPosts.length, 1);
  assert.equal(sessionPosts[0]!.mode, 'ontology_assistant');
  assert.equal(sessionPosts[0]!.target_ontology, 'PersonalLife');
  assert.equal(sessionPosts[0]!.mcp_server_id, 'mcp-personal-e2e');
  const postedMsg = String(sessionPosts[0]!.message ?? '');
  assert.ok(postedMsg.includes('常住台北'), 'Full selected object properties must be included in ontology_assistant prompt');
  assert.ok(postedMsg.includes('UpdatePersonRelation'), 'Available ActionTypes must be included in ontology_assistant prompt');

  // Switch to Proposals tab -> snake_case 95624022 renders cleanly without freezing, and MDNCompany proposal is filtered out!
  await page.locator('[data-aifde-tab="proposals"]').click();
  const livePropCard = page.locator('[data-proposal-id="95624022"]');
  await livePropCard.waitFor({ state: 'visible' });
  const liveCardText = (await livePropCard.textContent()) ?? '';
  assert.ok(liveCardText.includes('snake_case_tc'), `Expected snake_case test case rendered: ${liveCardText}`);
  assert.ok(liveCardText.includes('未指定'), `Expected missing expectedOutput fallback rendered: ${liveCardText}`);
  assert.equal(await page.locator('[data-proposal-id="mdn-company-foreign-999"]').count(), 0, 'Cross-ontology MDNCompany proposal must NOT render');

  // Close drawer, navigate to model -> reopen drawer -> auto-selects ontology_editing!
  await page.keyboard.press('Escape');
  await page.locator('#ai-fde-drawer').waitFor({ state: 'hidden' });
  await page.locator('nav [data-page="model"]').click();
  await page.locator('.model-graph-canvas-host canvas.graph-canvas').waitFor({ state: 'visible' });
  await page.locator('#ai-fde-toggle').click();
  await page.locator('#ai-fde-drawer').waitFor({ state: 'visible' });
  assert.equal((await page.locator('[data-testid="aifde-mode-scope-pill"]').textContent())?.trim(), '隔离分支 · 不直写主干');

  // Manually pin exploration on chat tab -> navigating to pipelines keeps exploration pinned AND renders recommendation chip!
  await page.locator('[data-aifde-tab="chat"]').click();
  await page.locator('[data-aifde-mode="exploration"]').click();
  assert.equal((await page.locator('[data-testid="aifde-mode-scope-pill"]').textContent())?.trim(), '只读探索 · 问答/SQL');
  await page.locator('nav [data-page="pipelines"]').click();
  await page.waitForTimeout(200);
  assert.equal((await page.locator('[data-testid="aifde-mode-scope-pill"]').textContent())?.trim(), '只读探索 · 问答/SQL');
  const suggestBtn = page.locator('[data-testid="aifde-mode-suggest-bar"] button');
  await suggestBtn.waitFor({ state: 'visible' });
  assert.ok((await suggestBtn.textContent())?.includes('数据集成'));
  await suggestBtn.click();
  assert.equal((await page.locator('[data-testid="aifde-mode-scope-pill"]').textContent())?.trim(), '隔离草稿 · 仅干跑');
  // Because accepting the recommendation passes { userPinned: false }, subsequent page navigation auto-switches cleanly!
  await page.locator('nav [data-page="objects"]').click();
  await page.waitForTimeout(200);
  assert.equal((await page.locator('[data-testid="aifde-mode-scope-pill"]').textContent())?.trim(), '业务查改 · 受控确认');
  await page.locator('[data-aifde-mode="exploration"]').click();
  await page.locator('nav [data-page="pipelines"]').click();
  await page.waitForTimeout(200);

  // Close & reopen on pipelines -> resets pin and auto-selects data_integration!
  await page.keyboard.press('Escape');
  await page.locator('#ai-fde-drawer').waitFor({ state: 'hidden' });
  await page.locator('#ai-fde-toggle').click();
  await page.locator('#ai-fde-drawer').waitFor({ state: 'visible' });
  assert.equal((await page.locator('[data-testid="aifde-mode-scope-pill"]').textContent())?.trim(), '隔离草稿 · 仅干跑');

  assert.deepEqual(pageErrors, [], `Unexpected page errors: ${pageErrors.join('; ')}`);
});
