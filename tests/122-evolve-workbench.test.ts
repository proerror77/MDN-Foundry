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
  await post(prefix + 'preview-structure', { steps: [] }, 400);
  await post(prefix + 'inspect-adoption', { session_id }, 400);
  await post('', { target, limits: { specialist_model: { ...model, override: true } } }, 400);
  assert.equal(calls.length, 0);
  await post('', { target, limits: { specialist_model: model, allowed_models: [model] } }, 200);
  assert.deepEqual(calls[0]!.body, { target, limits: { specialist_model: model, allowed_models: [model] } });
  for (const action of ['handoff-ontology', 'preview-structure', 'inspect-adoption']) {
    const body = action === 'handoff-ontology' ? { session_id } : {};
    await post(prefix + action, body, 200);
    assert.equal(calls.at(-2)?.path, '/api/evolve/runs/' + id);
    assert.deepEqual(calls.at(-1), { path: '/api/evolve/runs' + prefix + action, body, actor: 'operator', auth: 'Bearer fixture-upstream' });
  }
  await post('/' + id + '/execute', {}, 200);
  run.created_by = 'another-human';
  await post(prefix + 'handoff-ontology', { session_id }, 403);
  run.created_by = 'operator';
  run.target.target_ontology = 'Other';
  await post(prefix + 'preview-structure', {}, 403);
  run.target.target_ontology = target.target_ontology;
  run.target.mcp_server_id = 'other-server';
  await post(prefix + 'inspect-adoption', {}, 403);
  assert.ok(calls.slice(-3).every(call => call.body === undefined));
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
