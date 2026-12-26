import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { join } from 'node:path';
import { test, type TestContext } from 'node:test';
import { pathToFileURL } from 'node:url';
import express from 'express';
import { AIFDE_MODES, mountWorkbenchAiFdeProxy } from '../apps/gateway/workbench-aifde-proxy.js';

async function listen(t: TestContext, server: Server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  return 'http://127.0.0.1:' + (server.address() as AddressInfo).port;
}

const model = { provider: 'local', name: 'fixture' };
const target = { workflow_id: randomUUID(), base_revision: '1', mcp_server_id: 'local-server', target_ontology: 'TestOrg' };

test('Workbench defaults to no specialist, scopes explicit selection and keeps staging outside the Fleet', async () => {
  const ui = await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/aip-evolve.js')).href);
  const draft = { workflowId: target.workflow_id, allowedModels: [model], baseRevision: 1 };
  assert.equal('specialist_model' in ui.buildEvolveRunPayload(draft).limits, false);
  assert.deepEqual(ui.buildEvolveRunPayload({ ...draft, specialistModel: model }).limits.specialist_model, model);
  assert.throws(() => ui.buildEvolveRunPayload({ ...draft, specialistModel: { ...model, name: 'other' } }));
  const mode = AIFDE_MODES.find(item => item.id === 'evolve')!;
  assert.ok(mode.allowedTools.includes('ontology_preview_workflow_structure'));
  assert.ok(mode.allowedTools.includes('ontology_inspect_workflow_adoption'));
  assert.ok(mode.blockedTools.includes('ontology_stage_workflow_structure_draft'));
  assert.ok(mode.blockedTools.includes('ontology_prepare_evolve_ontology_branch'));
  assert.ok(mode.blockedTools.includes('ontology_configure_workflow_monitor'));
  assert.ok(mode.blockedTools.includes('ontology_adjudicate_workflow_outcome'));
});

test('Evolve gateway binds recommendation operations to requester, installation and stored run', async t => {
  const id = randomUUID();
  const session_id = randomUUID();
  const run = { id, created_by: 'operator', target: { ...target } };
  const identities: {subject?: string | string[]; roles?: string | string[]}[] = [];
  const calls: { path: string; body: unknown; actor: unknown; auth: unknown }[] = [];
  const baseUrl = await listen(t, createServer(async (req, res) => {
    identities.push({subject: req.headers['x-mdn-agents-subject'], roles: req.headers['x-mdn-agents-roles']});
    const body = [];
    for await (const chunk of req) body.push(chunk);
    calls.push({ path: req.url!, body: body.length ? JSON.parse(Buffer.concat(body).toString('utf8')) : undefined,
      actor: req.headers['x-foundry-actor'], auth: req.headers.authorization });
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify(req.method === 'GET' ? { run } : { ok: true }));
  }));
  const app = express();
  app.use(express.json());
  mountWorkbenchAiFdeProxy(app, () => ({ owner: 'operator', scopes: ['ontology:read'] }), {
    baseUrl, token: 'fixture-upstream', defaultMcpServerId: target.mcp_server_id,
    defaultOntology: target.target_ontology, outboxReconcileIntervalMs: 0,
  });
  const origin = await listen(t, createServer(app));
  const post = async (path: string, body: unknown, status: number) => {
    const response = await fetch(origin + '/workbench/aifde/evolve/runs' + path, {
      method: 'POST', headers: { 'content-type': 'application/json', authorization: 'Bearer local',
        'x-mdn-agents-subject': 'browser-override', 'x-mdn-agents-roles': 'untrusted', 'x-foundry-actor': 'browser-actor' },
      body: JSON.stringify(body),
    });
    assert.equal(response.status, status, await response.text());
  };
  const prefix = '/' + id + '/recommendations/';
  await post(prefix + 'publish', {}, 400);
  await post(prefix + 'handoff-ontology', {}, 400);
  await post(prefix + 'handoff-ontology', { session_id: 'unknown' }, 400);
  await post(prefix + 'handoff-ontology', { session_id, approve: true }, 400);
  await post(prefix + 'prepare-ontology', { session_id: 'unknown' }, 400);
  await post(prefix + 'prepare-ontology', { session_id, change: {} }, 400);
  await post(prefix + 'prepare-ontology', { session_id, merge: true }, 400);
  await post(prefix + 'preview-structure', { steps: [] }, 400);
  await post(prefix + 'inspect-adoption', { session_id }, 400);
  await post('', { target, limits: { specialist_model: { ...model, override: true } } }, 400);
  assert.equal(calls.length, 0);
  await post('', { target, limits: { specialist_model: model, allowed_models: [model] } }, 200);
  assert.deepEqual(calls[0]!.body, { target, limits: { specialist_model: model, allowed_models: [model] } });
  for (const action of ['handoff-ontology', 'prepare-ontology', 'preview-structure', 'inspect-adoption']) {
    const body = action.endsWith('-ontology') ? { session_id } : {};
    await post(prefix + action, body, 200);
    assert.equal(calls.at(-2)?.path, '/api/evolve/runs/' + id);
    assert.deepEqual(calls.at(-1), { path: '/api/evolve/runs' + prefix + action, body, actor: 'operator', auth: 'Bearer fixture-upstream' });
  }
  await post('/' + id + '/execute', {}, 200);
  run.created_by = 'another-human';
  await post(prefix + 'handoff-ontology', { session_id }, 403);
  await post(prefix + 'prepare-ontology', { session_id }, 403);
  run.created_by = 'operator';
  run.target.target_ontology = 'Other';
  await post(prefix + 'preview-structure', {}, 403);
  run.target.target_ontology = target.target_ontology;
  run.target.mcp_server_id = 'other-server';
  await post(prefix + 'inspect-adoption', {}, 403);
  assert.ok(calls.slice(-4).every(call => call.body === undefined));
  assert.ok(identities.every(h => h.subject === 'operator' && h.roles === undefined));
  const response = await fetch(origin + '/workbench/aifde/eval/datasets');
  assert.equal(response.status, 200);
  assert.equal(calls.at(-1)?.path, '/api/eval/datasets');
  assert.deepEqual(identities.at(-1), {subject: undefined, roles: undefined});
});

test('Lost synchronous execute responses only trigger bounded readback of the original run', async () => {
  const { executeEvolveOnce } = await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/aip-evolve.js')).href);
  const id = randomUUID();
  const path = '/evolve/runs/' + id;
  const calls: string[] = [];
  const timeout = Object.assign(new Error('timeout'), { status: 504 });
  const observed = await executeEvolveOnce(async (url: string, options: RequestInit) => {
    calls.push(url);
    if (options.method === 'POST') throw timeout;
    assert.ok(options.signal);
    return { run: { id, status: 'running' } };
  }, id);
  assert.deepEqual(calls, [path + '/execute', path]);
  assert.equal(observed.detail.run.status, 'running');
  calls.length = 0;
  const unknown = await executeEvolveOnce(async (url: string, options: RequestInit) => {
    calls.push(url);
    if (options.method === 'POST') throw timeout;
    if (calls.length === 2) return { run: { id: randomUUID(), status: 'applied' } };
    if (calls.length === 3) return { run: { id, status: 'created' } };
    throw new Error('read unavailable');
  }, id);
  assert.equal(unknown.detail.run.status, 'unconfirmed');
  assert.deepEqual(calls, [path + '/execute', path, path, path]);
  await assert.rejects(executeEvolveOnce(async () => {
    throw Object.assign(new Error('denied'), { status: 403 });
  }, id), /denied/);
});

// Render the real recommendation controls with Workbench's injected UI primitives.
async function recommendations(status: string, change: Record<string, unknown> = {}) {
  const { renderEvolveRecommendations } = await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/aip-evolve.js')).href);
  const run = { id: randomUUID(), created_by: 'operator', status, target, foundry_receipt_id: randomUUID(),
    foundry_receipt_digest: 'a'.repeat(64), evidence_summary: { specialist_recommendation: { ontology_change: change } } };
  const ui = { activeRunId: run.id };
  const state = { identity: { owner: 'operator' }, ontology: target.target_ontology };
  const calls: Array<[string, unknown]> = [];
  const replies = new Map<string, unknown>();
  const element = (tag: string, attrs: unknown, ...children: any[]) => ({
    tag, attrs, children, value: '', isConnected: true,
    append(item: unknown) { this.children.push(item); },
    replaceChildren(...items: unknown[]) { this.children = items; },
  });
  const dialog = element('dialog', {});
  const ctx = {
    state, element, field: (label: string, input: unknown) => element('label', {}, label, input),
    surface: (...items: unknown[]) => element('section', {}, ...items),
    button: (label: string, action: unknown) => element('button', { action }, label),
    modal: (title: string, content: unknown) => dialog.replaceChildren(title, content),
    service: async (name: string, input: object) => {
      calls.push([name, input]);
      return replies.get(name) ?? { enabled: true, reviewer: 'operator', ...input };
    },
  };
  const root = renderEvolveRecommendations(run, ctx, ui, async (path: string, { body }: { body: unknown }) => {
    const action = path.split('/').at(-1)!;
    calls.push([action, body]);
    return { run_id: run.id, action, result: replies.get(action) };
  });
  function find(label: string, node: any = element('page', {}, root, dialog)): any {
    if (node?.tag === label || (node?.tag === 'button' && node.children[0] === label)) return node;
    for (const item of node?.children ?? []) {
      const match = find(label, item);
      if (match) return match;
    }
  }
  const click = async (label: string) => {
    const button = find(label);
    assert.ok(button, label);
    await button.attrs.action({ currentTarget: { closest: () => ({ close: () => dialog.replaceChildren() }) } });
  };
  return { run, ui, state, calls, replies, find, click };
}

test('A separate, confirmed branch submission reuses the exact handoff and rejects unrelated receipts', async () => {
  const change = { kind: 'property', object_type: 'Lead', name: 'score', value_type: 'number', rationale: 'Triage' };
  const { run, calls, replies, find, click } = await recommendations('proposal_ready', change);
  const session_id = randomUUID();
  const impact = { status: 'analyzed', impactDigest: 'b'.repeat(64), ontologyRelease: 'c'.repeat(64) };
  replies.set('handoff-ontology', { status: 'submitted', session_id, event_id: randomUUID(), impact });
  assert.equal(find('准备本体分支'), undefined);
  await click('转交本体建议');
  find('input').value = session_id;
  await click('确认转交');
  await click('准备本体分支');
  assert.deepEqual(calls, [['handoff-ontology', { session_id }]]);
  const prepared = {
    requestedBy: run.created_by,
    workflowId: target.workflow_id, baseRevision: 1, runId: run.id, ontology: target.target_ontology,
    branchId: randomUUID(), branchRevision: 2, status: 'submitted', requiresIndependentApproval: true,
    candidateDigest: 'd'.repeat(64), trialReceiptId: run.foundry_receipt_id, trialReceiptDigest: run.foundry_receipt_digest,
    ontologyRelease: impact.ontologyRelease, impactDigest: impact.impactDigest, change,
  };
  replies.set('prepare-ontology', { ...prepared, runId: randomUUID() });
  await assert.rejects(click('确认提交分支'), /回执/);
  replies.set('prepare-ontology', { ...prepared, requestedBy: 'another-user' });
  await assert.rejects(click('确认提交分支'), /回执/);
  replies.set('prepare-ontology', prepared);
  await click('确认提交分支');
  assert.deepEqual(calls.slice(1), Array(3).fill(['prepare-ontology', { session_id }]));
  assert.match(find('strong').children[0], /等待独立审批/);
  assert.equal(find('准备本体分支'), undefined);
  const untyped = await recommendations('proposal_ready', { kind: 'property' });
  untyped.replies.set('handoff-ontology', replies.get('handoff-ontology'));
  await untyped.click('转交本体建议');
  untyped.find('input').value = session_id;
  await untyped.click('确认转交');
  assert.equal(untyped.find('准备本体分支'), undefined);
});

test('A verified publication enables explicit monitoring and immutable human judgments only', async () => {
  const { calls, replies, find, click, state } = await recommendations('applied');
  const monitor = { workflowId: target.workflow_id, baseRevision: 1, candidateRevision: 3, expectedGeneration: '9007199254740993' };
  const report = { workflowId: target.workflow_id, baseRevision: 1, candidateRevision: 3, publishedRevision: 3,
    status: 'consumed', publicationGeneration: monitor.expectedGeneration, baseline: { revision: 1, generation: '9007199254740992' },
    candidate: { revision: 3, generation: monitor.expectedGeneration } };
  assert.equal(find('启用监控'), undefined);
  replies.set('inspect-adoption', { ...report, workflowId: randomUUID() });
  await assert.rejects(click('查询发布效果'), /回执/);
  for (const invalid of [{ status: 'stale_publication' }, { publishedRevision: 4 }, { publicationGeneration: '4' }, { baseline: null }]) {
    replies.set('inspect-adoption', { ...report, ...invalid });
    await click('查询发布效果');
    assert.equal(find('启用监控'), undefined);
    assert.equal(find('验收通过'), undefined);
  }
  replies.set('inspect-adoption', report);
  await click('查询发布效果');
  await click('启用监控');
  assert.ok(calls.every(([action]) => action === 'inspect-adoption'));
  calls.length = 0;
  await click('确认启用监控');
  await click('查看监控与告警');
  await click('停用监控');
  await click('确认停用监控');
  assert.deepEqual(calls, [
    ['configure_workflow_monitor', { ...monitor, enabled: true }],
    ['inspect_workflow_monitor', monitor],
    ['configure_workflow_monitor', { ...monitor, enabled: false }],
  ]);
  const runId = randomUUID();
  find('input').value = runId;
  await click('验收未通过');
  assert.equal(calls.length, 3);
  await click('确认验收未通过');
  assert.deepEqual(calls.at(-1), ['adjudicate_workflow_outcome', { ...monitor, runId, accepted: false }]);
  await click('验收通过');
  state.ontology = 'OtherOrg';
  await assert.rejects(click('确认验收通过'), /范围/);
  assert.equal(calls.length, 4);
});

async function evolveList(t: TestContext) {
  const { renderAipEvolvePage } = await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/aip-evolve.js')).href);
  const status = { configured: true, healthy: true, defaults: { mcpServerId: randomUUID() } };
  const replies = new Map<string, unknown>([
    ['/status', status],
    ['/evolve/runs', { runs: [{ id: 'previous-run' }] }],
    ['/eval/datasets', []],
    ['/packs', { installations: [{ pack_id: 'aip-evolve', status: 'released' }] }],
    ['workflows', { items: [{ id: target.workflow_id, proposal: { name: 'step' }, publication: { revision: 1 } }] }],
    ['list_cleared_models', { allowedModels: [{ provider: 'local', model: 'approved' }] }],
    ['list_sets', { items: [] }],
  ]);
  const requested: string[] = [];
  const posts: unknown[] = [];
  t.mock.method(globalThis, 'fetch', async (url: string, options?: RequestInit) => {
    requested.push(url);
    if (options?.method === 'POST') posts.push(JSON.parse(String(options.body)));
    const reply = await replies.get(url.replace('/workbench/aifde', ''));
    if (reply instanceof Error) throw reply;
    if (reply instanceof Response) return reply;
    if (typeof reply === 'number') return Response.json({ error: 'private server detail' }, { status: reply });
    return Response.json(reply);
  });
  const buttons = new Map<string, { action: () => Promise<void>; disabled?: boolean }>();
  const fields = new Map<string, { value: string }>();
  const element = (tag: string, attrs: unknown, ...children: unknown[]) => {
    if (tag === 'input' || tag === 'textarea') return { ...Object(attrs), addEventListener() {} };
    return children.flat(Infinity).join(' ');
  };
  let content = '';
  const state = { page: 'aipEvolve', organization: 'first', ontology: target.target_ontology };
  const container = { replaceChildren(value: string) { content = value; } };
  const mount = () => renderAipEvolvePage(container, {
    state, element,
    field(label: string, input: { value: string }) { fields.set(label, input); return label; },
    modal() {},
    heading: (...children: unknown[]) => children.join(' '),
    surface: (value: unknown, ...rest: unknown[]) => [value, ...rest].join(' '),
    empty: (value: string) => value, table: (_headers: unknown, rows: unknown[]) => rows.flat(Infinity).join(' '),
    button(label: string, action: () => Promise<void>) {
      const button = { action };
      buttons.set(label, button);
      return button;
    },
    service: async (name: string) => {
      const reply = replies.get(name);
      if (reply instanceof Error) throw reply;
      return reply;
    },
  });
  await mount();
  return {
    requested, replies, status, state, mount, buttons, fields, posts, text: () => content, refresh: () => buttons.get('刷新')!.action(),
    canCreate: () => !buttons.get('+ 新建演进')!.disabled,
  };
}

test('Evolve distinguishes failed and invalid status reads from a disconnected or unconfigured bridge', async t => {
  const page = await evolveList(t);
  assert.match(page.text(), /previous-run/);
  assert.equal(page.canCreate(), true);
  for (const failure of [403, new Error('network'), { error: 'proxy' }]) {
    page.replies.set('/status', failure);
    await page.refresh();
    assert.equal(page.canCreate(), false);
    assert.match(page.text(), /桥接状态读取失败/);
    if (failure === 403) assert.match(page.text(), /HTTP 403/);
    assert.doesNotMatch(page.text(), /未配置|暂无 AIP Evolve|previous-run|技能包已安装|private server detail/);
    assert.match(page.text(), /local\/approved/);
  }
  page.replies.set('/status', { configured: false, healthy: false });
  await page.refresh();
  assert.match(page.text(), /桥接未配置/);
  assert.equal(page.canCreate(), false);
  page.replies.set('/status', { configured: true, healthy: false });
  await page.refresh();
  assert.match(page.text(), /服务不可达/);
  assert.equal(page.canCreate(), false);
  page.replies.set('/status', page.status);
  await page.refresh();
  assert.equal(page.canCreate(), true);
  assert.match(page.text(), /previous-run/);
});

test('Evolve shows partial outages, drops stale results and allows representative cases without a pack or dataset', async t => {
  const page = await evolveList(t);
  assert.match(page.text(), /技能包已安装/);
  page.replies.set('/packs', [{ pack_id: 'aip-evolve', status: 'installed' }]);
  await page.refresh();
  assert.match(page.text(), /技能包已安装，尚未进入暂存或发布状态/);
  assert.equal(page.canCreate(), true);
  for (const status of [401, 403]) {
    page.replies.set('/evolve/runs', status);
    await page.refresh();
    assert.match(page.text(), /身份与访问权限/);
    assert.equal(page.canCreate(), false);
  }
  page.replies.set('/packs', 503);
  page.replies.set('/eval/datasets', 403);
  page.replies.set('/evolve/runs', { error: 'invalid' });
  await page.refresh();
  assert.match(page.text(), /技能包读取失败.*503/);
  assert.match(page.text(), /评估数据集读取失败.*403/);
  assert.match(page.text(), /运行记录读取失败/);
  assert.doesNotMatch(page.text(), /技能包已安装|暂无 AIP Evolve|previous-run|private server detail/);
  page.replies.set('/evolve/runs', []);
  page.replies.set('/packs', [{ pack_id: 'aip-evolve', status: 'archived' }]);
  await page.refresh();
  assert.match(page.text(), /暂无 AIP Evolve/);
  assert.match(page.text(), /未发现可用的 aip-evolve/);
  assert.equal(page.canCreate(), true);
});

test('Evolve requires MCP routing, published cognitive workflows and approved models without hiding history', async t => {
  const page = await evolveList(t);
  for (const [key, reply, expected] of [
    ['/status', { configured: true, healthy: true, defaults: {} }, /MCP/],
    ['workflows', { items: [{ proposal: {} }] }, /已发布/],
    ['workflows', new Error('network'), /工作流读取失败/],
    ['list_cleared_models', { allowedModels: [] }, /核准/],
    ['list_cleared_models', new Error('network'), /模型清单读取失败/],
  ] as const) {
    const original = page.replies.get(key);
    page.replies.set(key, reply);
    await page.refresh();
    assert.equal(page.canCreate(), false, key);
    assert.match(page.text(), expected);
    if (reply instanceof Error) assert.doesNotMatch(page.text(), /当前账户没有/);
    assert.match(page.text(), /previous-run/);
    page.replies.set(key, original);
  }
});

test('Evolve ignores late refreshes after navigation, organization or ontology changes', async t => {
  const page = await evolveList(t);
  for (const key of ['page', 'organization', 'ontology'] as const) {
    const original = page.state[key];
    let finish!: (reply: unknown) => void;
    page.replies.set('workflows', new Promise(resolve => { finish = resolve; }));
    const before = page.text();
    const pending = page.refresh();
    page.state[key] = 'another-scope';
    finish({ items: [] });
    await pending;
    assert.equal(page.text(), before, key);
    page.state[key] = original;
  }
});

test('Evolve ignores late lists when a newer refresh or page mount already completed', async t => {
  const page = await evolveList(t);
  for (const newer of [page.refresh, page.mount]) {
    let finish!: (reply: unknown) => void;
    page.replies.set('/evolve/runs', new Promise(resolve => { finish = resolve; }));
    const pending = page.refresh();
    await new Promise<void>(resolve => setImmediate(resolve));
    page.replies.set('/evolve/runs', [{ id: 'current-run' }]);
    await newer();
    assert.match(page.text(), /current-run/);
    finish([{ id: 'obsolete-run' }]);
    await pending;
    assert.match(page.text(), /current-run/);
    assert.doesNotMatch(page.text(), /obsolete-run/);
  }
});

test('A dedicated Evolve MCP binds requests and stored targets without changing FDE defaults', async t => {
  const chat = randomUUID(), fleet = randomUUID(), id = randomUUID();
  const env = { FOUNDRY_AIFDE_EVOLVE_MCP_SERVER_ID: fleet.toUpperCase() };
  const scoped: typeof target = { ...target, mcp_server_id: fleet };
  const run = { id, created_by: 'operator', target: scoped };
  const calls: { path: string; body: Record<string, unknown> }[] = [];
  const baseUrl = await listen(t, createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const path = req.url!;
    calls.push({ path, body: chunks.length ? JSON.parse(Buffer.concat(chunks).toString()) : {} });
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify(path.startsWith('/api/evolve/runs?') ? [
      run, { ...run, target: { ...scoped, mcp_server_id: chat } }, { ...run, target: {} },
      { ...run, target: { ...scoped, target_ontology: 'Other' } },
    ] : { run }));
  }));
  const app = express();
  app.use(express.json());
  mountWorkbenchAiFdeProxy(app, () => ({ owner: 'operator', scopes: ['ontology:read'] }), {
    baseUrl, env, token: 'fixture-upstream', defaultMcpServerId: chat, defaultOntology: target.target_ontology,
    outboxReconcileIntervalMs: 0, invokeOntologyService: async () => ({ status: 403, data: {} }),
  });
  const url = await listen(t, createServer(app)) + '/workbench/aifde';
  const request = async (path: string, status: number, payload?: unknown) => {
    const response = await fetch(url + path, payload === undefined ? {} : {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(payload),
    });
    const data = await response.json();
    assert.equal(response.status, status, path + ' ' + JSON.stringify(data));
    return data;
  };
  const defaults = (await request('/status', 200)).defaults;
  assert.equal(defaults.mcpServerId, chat);
  assert.equal(defaults.evolveMcpServerId, fleet);
  await request('/evolve/catalog', 404);
  await request('/eval/datasets', 200);
  assert.equal(calls.at(-1)?.path, '/api/eval/datasets');
  await request('/packs', 200);
  assert.equal(calls.at(-1)?.path, '/api/workflow-packs/installations');
  const { buildEvolveRunPayload } = await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/aip-evolve.js')).href);
  const draft = { workflowId: target.workflow_id, baseRevision: 1, allowedModels: [model] };
  assert.equal(buildEvolveRunPayload(draft, defaults).target.mcp_server_id, fleet);
  assert.equal(buildEvolveRunPayload(draft, { mcpServerId: chat }).target.mcp_server_id, chat);
  for (const path of ['/sessions', '/proposals']) {
    await request(path, 200, {});
    assert.equal(calls.at(-1)?.body.mcp_server_id, chat);
  }
  const runs = '/evolve/runs';
  for (const path of [runs, runs + '/preview-brief']) {
    await request(path, 200, { target: { workflow_id: target.workflow_id, base_revision: '1' } });
    assert.deepEqual(calls.at(-1)?.body.target, scoped);
    await request(path, 400, { target: { ...scoped, mcp_server_id: chat } });
    await request(path, 400, { target: { ...scoped, target_ontology: 'Other' } });
  }
  assert.deepEqual(await request(runs, 200), [run]);
  assert.equal(new URL(calls.at(-1)!.path, baseUrl).searchParams.get('mcp_server_id'), fleet);
  const before = calls.length;
  await request(runs + '?mcp_server_id=' + chat, 400);
  await request(runs + '?target_ontology=Other', 400);
  assert.equal(calls.length, before);
  const detail = runs + '/' + id;
  for (const expected of [200, 403]) {
    if (expected === 403) run.target = { ...scoped, mcp_server_id: chat };
    await request(detail, expected);
    await request(detail + '/graph', expected);
    await request(detail + '/execute', expected, {});
    await request(detail + '/recommendations/preview-structure', expected, {});
  }
  run.target = { ...scoped, mcp_server_id: '' };
  await request(detail, 403);
  for (const invalid of ['', 'not-a-uuid']) {
    env.FOUNDRY_AIFDE_EVOLVE_MCP_SERVER_ID = invalid;
    const invalidDefaults = (await request('/status', 200)).defaults;
    assert.equal(invalidDefaults.evolveMcpServerId, null);
    assert.throws(() => buildEvolveRunPayload(draft, invalidDefaults));
    const count = calls.length;
    await request(runs, 503);
    await request(runs, 503, { target: scoped });
    assert.equal(calls.length, count);
    await request('/sessions', 200, {});
    assert.equal(calls.at(-1)?.body.mcp_server_id, chat);
  }
});

test('Evolve bearer is confined to the configured client and Fleet routes, even for aliases of one owner', async t => {
  const fleet = randomUUID(), id = randomUUID();
  const binding = {
    FOUNDRY_AIFDE_EVOLVE_MCP_SERVER_ID: fleet,
    FOUNDRY_AIFDE_EVOLVE_TOKEN: 'dedicated-fleet-token',
    FOUNDRY_AIFDE_EVOLVE_CLIENT_ID: 'workbench-operator',
  };
  const env: Record<string, string | undefined> = { ...binding };
  const calls: { path: string; auth?: string; actor?: unknown; subject?: unknown }[] = [];
  const baseUrl = await listen(t, createServer(async (req, res) => {
    const path = req.url!;
    calls.push({ path, auth: req.headers.authorization, actor: req.headers['x-foundry-actor'], subject: req.headers['x-mdn-agents-subject'] });
    req.resume();
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify(path === '/api/evolve/catalog' ? {
      datasets: [{ id, name: 'Team set', private: true }],
      packs: [{ pack_id: 'aip-evolve', status: 'staged', manifest: {} }], internal: 'workbench-operator',
    } : { run: { id, created_by: 'same-owner', target: { ...target, mcp_server_id: fleet } } }));
  }));
  const app = express();
  app.use(express.json());
  let clientId: string | undefined = binding.FOUNDRY_AIFDE_EVOLVE_CLIENT_ID;
  mountWorkbenchAiFdeProxy(app, () => ({ owner: 'same-owner', clientId, scopes: ['ontology:read'] }), {
    baseUrl, env, token: 'ordinary-token', reviewerToken: 'reviewer-token',
    defaultMcpServerId: randomUUID(), defaultOntology: target.target_ontology,
    outboxReconcileIntervalMs: 0, invokeOntologyService: async () => ({ status: 403, data: {} }),
  });
  const url = await listen(t, createServer(app)) + '/workbench/aifde';
  const request = async (path: string, status: number, payload?: unknown) => {
    const response = await fetch(url + path, {
      method: payload === undefined ? 'GET' : 'POST',
      headers: { 'content-type': 'application/json', 'x-client-id': binding.FOUNDRY_AIFDE_EVOLVE_CLIENT_ID },
      body: JSON.stringify(payload),
    });
    const body = await response.text();
    assert.equal(response.status, status, path + ' ' + body);
    assert.doesNotMatch(body, /dedicated-fleet-token|ordinary-token|reviewer-token|workbench-operator/);
    return JSON.parse(body);
  };
  const input = { target: { workflow_id: target.workflow_id, base_revision: '1' } };
  const runs = '/evolve/runs';
  const paths = [
    [runs], [runs, input], [runs + '/preview-brief', input], [runs + '/' + id],
    [runs + '/' + id + '/graph'], [runs + '/' + id + '/execute', {}],
    [runs + '/' + id + '/recommendations/preview-structure', {}],
  ] as const;
  for (const [path, payload] of paths) await request(path, 200, payload);
  assert.ok(calls.length >= paths.length);
  assert.ok(calls.every(c => c.auth === 'Bearer dedicated-fleet-token' && c.path.startsWith('/api/evolve/runs')));
  assert.equal((await request('/status', 200)).defaults.evolveCatalog, true);
  assert.deepEqual(await request('/evolve/catalog', 200), {
    datasets: [{ id, name: 'Team set' }], packs: [{ pack_id: 'aip-evolve', status: 'staged' }],
  });
  assert.deepEqual(calls.at(-1), {
    path: '/api/evolve/catalog', auth: 'Bearer dedicated-fleet-token', actor: 'same-owner', subject: 'same-owner',
  });
  const assertRawCatalogDenied = async () => {
    const before = calls.length;
    await request('/eval/datasets', 403);
    await request('/packs', 403);
    assert.equal(calls.length, before);
  };
  await assertRawCatalogDenied();
  calls.length = 0;
  for (clientId of ['other-client', undefined]) {
    const status = await request('/status', 200);
    assert.equal(status.defaults.evolveAccess, 'forbidden');
    assert.equal(status.defaults.evolveMcpServerId, null);
    const before = calls.length;
    await request('/evolve/catalog', 403);
    for (const [path, payload] of paths) await request(path, 403, payload);
    assert.equal(calls.length, before);
    await assertRawCatalogDenied();
    for (const path of ['/proposals', '/sessions']) await request(path, 200);
  }
  assert.ok(calls.every(c => c.path === '/healthz' ? !c.auth : c.auth === 'Bearer ordinary-token'));
  clientId = binding.FOUNDRY_AIFDE_EVOLVE_CLIENT_ID;
  for (const bad of [
    { FOUNDRY_AIFDE_EVOLVE_MCP_SERVER_ID: undefined },
    { FOUNDRY_AIFDE_EVOLVE_TOKEN: undefined },
    { FOUNDRY_AIFDE_EVOLVE_TOKEN: ' ' },
    { FOUNDRY_AIFDE_EVOLVE_TOKEN: 'bad credential' },
    { FOUNDRY_AIFDE_EVOLVE_TOKEN: 'Bearer ordinary-token' },
    { FOUNDRY_AIFDE_EVOLVE_TOKEN: 'reviewer-token' },
    { FOUNDRY_AIFDE_EVOLVE_CLIENT_ID: undefined },
    { FOUNDRY_AIFDE_EVOLVE_CLIENT_ID: '' },
  ]) {
    Object.assign(env, binding, bad);
    const status = await request('/status', 200);
    assert.equal(status.defaults.evolveAccess, 'invalid');
    assert.equal(status.defaults.evolveMcpServerId, null);
    const before = calls.length;
    await request(runs, 503);
    await request(runs, 503, input);
    await request('/evolve/catalog', 503);
    await assertRawCatalogDenied();
    assert.equal(calls.length, before);
    await request('/sessions', 200, {});
    assert.equal(calls.at(-1)?.auth, 'Bearer ordinary-token');
  }
});

test('An unavailable dedicated Evolve binding disables launch without suggesting an unrelated chat change', async t => {
  const page = await evolveList(t);
  for (const evolveAccess of ['forbidden', 'invalid']) {
    page.replies.set('/status', { configured: true, healthy: true, defaults: {
      mcpServerId: 'chat', evolveMcpServerId: null, evolveAccess,
    } });
    await page.refresh();
    assert.equal(page.canCreate(), false);
    assert.match(page.text(), evolveAccess === 'forbidden' ? /当前客户端未获授权/ : /演进专用配置无效/);
  }
});

test('Paired UI fetches scoped catalog once and never falls back to administrative endpoints', async t => {
  const page = await evolveList(t);
  page.replies.set('/status', { ...page.status, defaults: { evolveMcpServerId: randomUUID(), evolveCatalog: true } });
  page.replies.set('/evolve/catalog', { datasets: [], packs: [{ pack_id: 'aip-evolve', status: 'installed' }] });
  page.requested.length = 0;
  await page.refresh();
  assert.match(page.text(), /尚未进入暂存或发布状态/);
  assert.equal(page.canCreate(), true);
  page.replies.set('/evolve/catalog', 403);
  await page.refresh();
  assert.match(page.text(), /评估数据集读取失败（HTTP 403）/);
  assert.match(page.text(), /技能包读取失败（HTTP 403）/);
  assert.doesNotMatch(page.text(), /技能包已安装/);
  assert.deepEqual(page.requested.filter(url => !url.endsWith('/status') && !url.endsWith('/runs')),
    ['/workbench/aifde/evolve/catalog', '/workbench/aifde/evolve/catalog']);
});

test('Paired resume cannot change the base or exceed the run budget, while legacy rebase still works', async t => {
  const page = await evolveList(t);
  const id = randomUUID();
  const path = '/evolve/runs/' + id;
  const proposal = { id: randomUUID(), status: 'approved', artifact_digest: 'digest' };
  page.replies.set('/status', { ...page.status, defaults: { evolveCatalog: true } });
  page.replies.set('/evolve/catalog', { datasets: [], packs: [] });
  page.replies.set('/evolve/runs', [{ id, status: 'proposal_ready' }]);
  page.replies.set(path + '/resume', 409); // Capture the submitted body before any DOM navigation.
  const open = async (run: object, graph = {}) => {
    page.fields.clear();
    page.buttons.clear();
    page.replies.set(path, { run: { id, status: 'proposal_ready', ...run }, proposal });
    page.replies.set(path + '/graph', graph);
    await page.mount();
    await page.buttons.get('查看提案')!.action();
    return page.buttons.get('Resume with instructions…（补充指令继续）')!;
  };
  for (const [run, graph] of [
    [{ status: 'stale_base' }, {}],
    [{}, { status: 'stale_base' }],
    [{ current_iteration: 3, limits: { max_iterations: 3 } }, {}],
    [{ current_iteration: 4, max_iterations: 3 }, {}],
    [{}, { current_iteration: 5, max_iterations: 5 }],
  ] as const) {
    const resume = await open(run, graph);
    assert.equal(resume.disabled, true);
    await resume.action();
    assert.ok(!page.fields.has('补充指令'));
  }
  assert.match(page.text(), /迭代.*上限.*最新已发布版本.*新建演进/);
  assert.equal((await open({ status: 'completed', current_iteration: 3, max_iterations: 3 })).disabled, true);
  assert.doesNotMatch(page.text(), /新建演进/);
  assert.equal((await open({ current_iteration: 7 })).disabled, false);
  Object.assign(page.state, { membership: { canPublishWorkflows: true } });
  const available = await open({ current_iteration: 1, limits: { max_iterations: 3 } });
  assert.equal(available.disabled, false);
  await available.action();
  const rebase = '重新基于已发布版本（Rebase Revision，可选）';
  assert.ok(!page.fields.has(rebase));
  page.fields.get('补充指令')!.value = 'retry';
  await assert.rejects(page.buttons.get('提交并继续演进')!.action(), { status: 409 });
  assert.deepEqual(page.posts.pop(), { instructions: 'retry', auto_execute: true });

  page.replies.set('/proposals/' + proposal.id + '/apply', Response.json({ code: 'stale_base' }, { status: 409 }));
  await assert.rejects(page.buttons.get('Apply: publish（发布候选版本）')!.action(), { code: 'stale_base' });
  assert.equal(page.buttons.get('Resume with instructions…（补充指令继续）')!.disabled, true);
  assert.match(page.text(), /基线版本已过期.*最新已发布版本.*新建演进/);
  assert.doesNotMatch(page.text(), /请点击「Resume/);

  page.replies.set('/status', page.status);
  const legacy = await open({ status: 'stale_base', current_iteration: 3, max_iterations: 3 });
  assert.equal(legacy.disabled, false);
  assert.match(page.text(), /请点击「Resume/);
  await legacy.action();
  page.fields.get('补充指令')!.value = 'retry';
  page.fields.get(rebase)!.value = '2';
  await assert.rejects(page.buttons.get('提交并继续演进')!.action(), { status: 409 });
  assert.deepEqual(page.posts.pop(), { instructions: 'retry', auto_execute: true, rebase_base_revision: '2' });
});

test('Paired graph and empty proposal explain a stale baseline or exhausted iterations before a proposal exists', async t => {
  const page = await evolveList(t);
  const id = randomUUID();
  const path = '/evolve/runs/' + id;
  page.replies.set('/status', { ...page.status, defaults: { evolveCatalog: true } });
  page.replies.set('/evolve/catalog', { datasets: [], packs: [] });
  page.replies.set('/evolve/runs', [{ id, status: 'stale_base' }]);
  const open = async (view: string, run: object, graph = {}) => {
    page.buttons.clear();
    page.replies.set(path, { run: { id, ...run } });
    page.replies.set(path + '/graph', graph);
    await page.mount();
    await page.buttons.get(view)!.action();
    if (view === '查看提案') assert.match(page.text(), /尚未生成 workflow_revision 提案/);
  };
  for (const view of ['运行图谱', '查看提案']) {
    await open(view, { status: 'stale_base' });
    assert.match(page.text(), /基线版本已过期.*最新已发布版本.*新建演进/);
    assert.doesNotMatch(page.text(), /请点击「Resume/);
    await open(view, { status: 'created', current_iteration: 3 }, { max_iterations: 3 });
    assert.match(page.text(), /迭代.*上限.*最新已发布版本.*新建演进/);
    assert.equal(page.buttons.has('执行下一轮迭代'), false);
    for (const status of ['completed', 'completed_no_improvement', 'applied', 'cancelled']) {
      await open(view, { status, current_iteration: 3, max_iterations: 3 }, { status: 'stale_base' });
      assert.doesNotMatch(page.text(), /新建演进|请点击「Resume/);
    }
  }
  await open('运行图谱', { status: 'created', current_iteration: 2, max_iterations: 3 });
  assert.equal(page.buttons.has('执行下一轮迭代'), true);
  assert.doesNotMatch(page.text(), /新建演进/);
  page.replies.set('/status', page.status);
  for (const view of ['运行图谱', '查看提案']) {
    await open(view, { status: 'stale_base' });
    assert.doesNotMatch(page.text(), /新建演进|请点击「Resume/);
  }
});
