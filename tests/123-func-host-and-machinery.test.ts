import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test, type TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { Conflict, LimitExceededError, NotFound, PermissionDenied, digest } from '../packages/core/identity.js';
import { FunctionHostClient } from '../packages/function-host/client.js';
import { decisionOutcomeObservationInterface, decisionRecordInterface } from '../packages/ontology/decision-definition.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { Actions } from '../packages/runtime/actions.js';
import { initializeActionUndo } from '../packages/runtime/action-journal.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation, configuredWorkflowSchema, initializeAutomation } from '../packages/runtime/automation.js';
import { ComponentFunctions, initializeFunctionArtifacts } from '../packages/runtime/component-functions.js';
import { ComponentModelSession, ComponentModels } from '../packages/runtime/component-models.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { DecisionLoopEngine } from '../packages/runtime/decision-loop.js';
import { initializeEffects } from '../packages/runtime/effects.js';
import { functionCallbacks } from '../packages/runtime/function-callbacks.js';
import { Functions, type FunctionHandler } from '../packages/runtime/functions.js';
import { analyzeMachinery, machineryAnalysisSchema } from '../packages/runtime/machinery-analysis.js';
import { MachineryExecution } from '../packages/runtime/machinery-execution.js';
import { ingestMachineryHistory, initializeMachineryHistory } from '../packages/runtime/machinery-history.js';
import { MachineryReviews } from '../packages/runtime/machinery-reviews.js';
import { MachineryWatchPlanner, processFootprint } from '../packages/runtime/machinery-watch.js';
import { Metadata } from '../packages/runtime/metadata.js';
import {
  ModelEgressGateway,
  estimateCostMicrousd,
  estimateTokensFromText,
  setModelClearance,
} from '../packages/runtime/model-egress.js';
import { ObjectSets } from '../packages/runtime/object-sets.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { Scenarios, initializeScenarioLifecycle } from '../packages/runtime/scenarios.js';
import { ontologyServices } from '../packages/runtime/services.js';
import { inspectWorkflowAdoption } from '../packages/runtime/workflow-adoption.js';
import { workflowEvidence } from '../packages/runtime/workflow-evidence.js';
import { getWorkflowGraphReceipt, trialWorkflowGraph } from '../packages/runtime/workflow-graph-trial.js';
import { WorkflowMonitors } from '../packages/runtime/workflow-monitors.js';
import { fixture, principal } from './platform-fixture.js';

async function openRlsRoleDatabase(adminDb: Database) {
  const rlsRole = 'eigos_rls_123_' + randomUUID().replaceAll('-', '').slice(0, 12);
  const schemaName = adminDb.schema.slice(1, -1);
  await adminDb.query(`
    CREATE ROLE "${rlsRole}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS;
    GRANT USAGE ON SCHEMA ${adminDb.schema} TO "${rlsRole}";
    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${adminDb.schema} TO "${rlsRole}";
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} TO "${rlsRole}";
  `);
  const rlsUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  rlsUrl.username = rlsRole;
  rlsUrl.password = 'synthetic-only';
  const rlsDb = new Database(rlsUrl.toString(), schemaName, adminDb.runtimeId, undefined, true);
  await assertOwnerIsolation(rlsDb);
  return {
    rlsDb,
    close: async () => {
      await rlsDb.close().catch(() => {});
      await adminDb.query(`REVOKE ALL ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} FROM "${rlsRole}"`).catch(() => {});
      await adminDb.query(`REVOKE ALL ON ALL TABLES IN SCHEMA ${adminDb.schema} FROM "${rlsRole}"`).catch(() => {});
      await adminDb.query(`REVOKE USAGE ON SCHEMA ${adminDb.schema} FROM "${rlsRole}"`).catch(() => {});
      await adminDb.query(`DROP ROLE IF EXISTS "${rlsRole}"`).catch(() => {});
    },
  };
}

function buildProcessDocument(base: OntologyDocument, version = '2'): OntologyDocument {
  const doc = structuredClone(base);
  doc.version = version;
  doc.dataSources = [];
  const record = doc.objectTypes.find(t => t.apiName === 'TestRecord')!;
  record.properties.status = {
    description: 'Lifecycle status',
    schema: { type: 'string', enum: ['draft', 'active', 'closed'] },
    required: false,
  };
  record.properties.region = {
    description: 'Region for row policy testing',
    schema: { type: 'string' },
    required: false,
  };
  doc.actionTypes.push({
    apiName: 'AdvanceStatus',
    description: 'Move record to active status',
    objectParameters: { object: 'TestRecord' },
    submissionCriteria: [],
    result: { type: 'TestRecord', id: { parameter: 'object', path: ['id'] } },
    parameters: {
      type: 'object',
      properties: {
        object: {
          type: 'object',
          properties: { type: { const: 'TestRecord' }, id: { type: 'string' } },
          required: ['type', 'id'],
        },
        revision: { type: 'integer' },
        status: { type: 'string' },
      },
      required: ['object', 'revision', 'status'],
      additionalProperties: false,
    },
    rules: [{
      op: 'editObject',
      object: { parameter: 'object' },
      expectedRevision: { parameter: 'revision' },
      properties: { status: { parameter: 'status' } },
    }],
  });
  addProcessLogs(doc, [{ type: 'TestRecord', property: 'status' }]);
  const logType = doc.objectTypes.find(t => t.apiName === 'TestRecordStatusLog')!;
  logType.machinery = {
    states: [{ name: 'draft' }, { name: 'active' }, { name: 'closed', terminal: true }],
    transitions: [
      { from: null, to: 'draft' },
      { from: 'draft', to: 'active', action: 'AdvanceStatus', execution: { subject: 'object' } },
      { from: 'active', to: 'closed', action: 'AdvanceStatus', execution: { subject: 'object' } },
    ],
  };
  return doc;
}

test('1. FunctionHostClient clears failed /health probe cache and recovers automatically', async t => {
  let healthCalls = 0;
  const server = createServer((req, res) => {
    if (req.url === '/health') {
      healthCalls++;
      if (healthCalls === 1) {
        res.writeHead(503, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: 'starting up' }));
        return;
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        status: 'ok',
        protocol: 5,
        world: 'eigos:function/handler@0.2.0',
        batch: true,
        batchCallbacks: true,
        components: 0,
        capacity: 64,
        slots: 2,
        persistent: false,
        maxima: { fuel: 1e9, memoryMb: 256, deadlineMs: 30000, inputBytes: 1 << 20, outputBytes: 1 << 20, componentBytes: 16 << 20 },
      }));
      return;
    }
    res.writeHead(404).end();
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(async () => {
    server.closeAllConnections();
    await new Promise<void>(resolve => server.close(() => resolve()));
  });

  const client = FunctionHostClient.connect(`http://127.0.0.1:${(server.address() as AddressInfo).port}`);
  assert.equal(await client.supports(4), false, 'transient first /health failure returns false');
  assert.equal(healthCalls, 1);

  // Recovery: failed probe was NOT permanently cached!
  assert.equal(await client.supports(4), true, 'subsequent supports() retries and recovers');
  assert.equal(await client.supportsBatch(), true, 'supportsBatch() uses recovered healthy response');
  assert.equal(healthCalls, 2, 'healthy probe is cached once it succeeds');
});

test('2. ComponentFunctions.invokeBatch isolates per-item ComponentModelSession + callback tokens and cleans up in finally', async t => {
  const f = await fixture();
  t.after(f.close);
  await initializeFunctionArtifacts(f.db);
  await setModelClearance(f.db, {
    owner: principal.owner,
    provider: 'Synthetic',
    model: 'stream-v1',
    clearance: { sensitivity: 'RESTRICTED', compartments: [] },
    active: true,
  });

  const componentBytes = Buffer.from('synthetic-batch-component-v1');
  const sha = createHash('sha256').update(componentBytes).digest('hex');
  const capturedTokens: string[] = [];
  let modelHttpCalls = 0;

  const models = new ComponentModels(
    f.db,
    {
      Writer: {
        provider: 'Synthetic',
        model: 'stream-v1',
        endpoint: 'https://model.example.test/v1/chat/completions',
        secret: 'model-key',
        maxTokens: 64,
      },
    },
    { get: async () => 'synthetic-secret' },
    async (_url, init) => {
      const idx = ++modelHttpCalls;
      const body = JSON.parse(String(init?.body ?? '{}')) as { messages?: Array<{ content: string }> };
      const prompt = body.messages?.[0]?.content ?? `item-${idx}`;
      await delay(15);
      const sse = [
        `data: ${JSON.stringify({ choices: [{ delta: { content: `reply:${prompt}` } }] })}\n\n`,
        'data: [DONE]\n\n',
      ].join('');
      return new Response(sse, { status: 200, headers: { 'content-type': 'text/event-stream' } });
    },
  );

  let callbackUrl = '';
  const hostServer = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    const raw = Buffer.concat(chunks).toString();
    if (req.url === '/health') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        status: 'ok',
        protocol: 5,
        world: 'eigos:function/handler@0.2.0',
        batch: true,
        batchCallbacks: true,
        components: 1,
        capacity: 64,
        slots: 4,
        persistent: false,
        maxima: { fuel: 1e9, memoryMb: 256, deadlineMs: 30000, inputBytes: 1 << 20, outputBytes: 1 << 20, componentBytes: 16 << 20 },
      }));
      return;
    }
    if (req.url === '/components') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ sha256: sha, cached: false }));
      return;
    }
    if (req.url === '/invoke-batch') {
      const body = JSON.parse(raw) as {
        inputs: string[];
        callbacks?: Array<{ url: string; token: string } | null>;
      };
      assert.ok(Array.isArray(body.callbacks), 'invokeBatch must send per-item callbacks array');
      assert.equal(body.callbacks.length, body.inputs.length);
      const tokens = body.callbacks.map(cb => cb!.token);
      assert.equal(new Set(tokens).size, body.inputs.length, 'each batch item must have a distinct callback token');
      capturedTokens.push(...tokens);
      callbackUrl = body.callbacks[0]!.url;

      // Drive ALL 3 batch items concurrently through generate -> modelNext -> emit on their own isolated tokens!
      const outcomes = await Promise.all(body.inputs.map(async (inputStr, idx) => {
        const cb = body.callbacks![idx]!;
        const parsed = JSON.parse(inputStr) as { tag: string };
        const callCb = async (operation: string, args: Record<string, unknown>) => {
          const resp = await fetch(cb.url, {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({ token: cb.token, operation, arguments: args }),
          });
          return (await resp.json()) as { result?: unknown; error?: { code: string; message: string } };
        };
        const gen = await callCb('generate', { alias: 'Writer', messages: [{ role: 'user', content: parsed.tag }] });
        if (gen.error) return { error: { kind: 'failure', code: gen.error.code, message: gen.error.message }, fuelUsed: 10, ms: 1 };
        const first = await callCb('modelNext', {});
        const done = await callCb('modelNext', {});
        assert.equal(done.result, null);
        const emitted = await callCb('emit', { chunk: String(first.result) });
        if (emitted.error) return { error: { kind: 'failure', code: emitted.error.code, message: emitted.error.message }, fuelUsed: 10, ms: 1 };
        return { output: JSON.stringify({ echoed: first.result }), fuelUsed: 100, ms: 5 };
      }));
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ outcomes }));
      return;
    }
    res.writeHead(404).end();
  });
  await new Promise<void>(resolve => hostServer.listen(0, '127.0.0.1', resolve));
  t.after(async () => {
    hostServer.closeAllConnections();
    await new Promise<void>(resolve => hostServer.close(() => resolve()));
  });

  const hostClient = FunctionHostClient.connect(`http://127.0.0.1:${(hostServer.address() as AddressInfo).port}`);
  const components = new ComponentFunctions(f.db, async () => hostClient, undefined, models);
  await components.upload(componentBytes, principal);

  const chunksReceived: string[] = [];
  const graph = new Objects(f.db, f.model, f.access);
  const outcomes = await components.invokeBatch(
    'BatchModelFn',
    {
      kind: 'component',
      sha256: sha,
      models: ['Writer'],
      stream: 'text',
      limits: { fuel: 10_000_000, memoryMb: 32, deadlineMs: 5_000 },
    },
    [{ tag: 'item-A' }, { tag: 'item-B' }, { tag: 'item-C' }],
    AbortSignal.timeout(30_000),
    {
      principal,
      objects: graph,
      signal: AbortSignal.timeout(30_000),
      onChunk: async text => { chunksReceived.push(text); },
    },
  );

  assert.equal(outcomes.length, 3);
  for (const [idx, tag] of ['item-A', 'item-B', 'item-C'].entries()) {
    const out = outcomes[idx]!;
    assert.equal(out.ok, true, `item ${tag} should succeed without concurrent stream/session collision`);
    if (out.ok) assert.deepEqual(out.value, { echoed: `reply:${tag}` });
  }
  assert.equal(chunksReceived.length, 3);

  // Verify every per-item callback token was cleaned up in finally!
  assert.equal(capturedTokens.length, 3);
  for (const token of capturedTokens) {
    const resp = await fetch(callbackUrl, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ token, operation: 'emit', arguments: { chunk: 'after-close' } }),
    });
    assert.equal(resp.status, 404, 'closed batch callback token must be rejected with 404');
  }
});

test('3. FunctionCallbacks checkSet blocks cross-tenant saved-set oracle, stops cycles, and preserves link properties', async t => {
  const f = await fixture();
  t.after(f.close);

  const doc = structuredClone(f.model.document);
  doc.version = '2';
  doc.dataSources = [];
  doc.objectTypes.push({
    apiName: 'SecretRecord',
    displayName: 'Secret Record',
    description: 'Restricted record type not in function dependencies',
    primaryKey: 'id',
    titleProperty: 'name',
    properties: {
      id: { description: 'ID', schema: { type: 'string' }, required: true },
      name: { description: 'Name', schema: { type: 'string' }, required: true },
    },
    interfaces: {},
  });
  doc.linkTypes.push({
    apiName: 'WeightedLink',
    description: 'Link with custom properties',
    from: { type: 'TestRecord', name: 'targets', cardinality: 'many' },
    to: { type: 'TestRecord', name: 'sources', cardinality: 'many' },
    properties: {
      weight: { description: 'Weight', schema: { type: 'number' }, required: true },
      note: { description: 'Note', schema: { type: 'string' }, required: false },
    },
  });
  const model = await f.metadata.publish(doc, f.capabilities, f.publisher);
  const tenantA = { ...principal, owner: 'tenant-a' };
  const tenantB = { ...principal, owner: 'tenant-b' };
  await setGrants(f.db, tenantA.owner, businessGrants(model));
  await setGrants(f.db, tenantB.owner, businessGrants(model));

  const accessA = await Access.load(f.db, tenantA);
  const accessB = await Access.load(f.db, tenantB);
  const sets = new ObjectSets(f.db);

  // Tenant A creates a private saved set referencing SecretRecord.
  const secretSet = await sets.save(accessA, model, {
    requestId: 'req-secret-set',
    name: 'Tenant A Private Secret Set',
    mode: 'dynamic',
    set: { op: 'query', query: { type: 'SecretRecord' } },
  });

  // Create a cyclic pair of saved sets owned by Tenant B directly in object_sets.
  const cycleA = randomUUID();
  const cycleB = randomUUID();
  await f.db.query(
    `INSERT INTO ${f.db.schema}.object_sets(id,ontology,owner,request_id,name,mode,expression,readers,input_digest)
     VALUES ($1,$3,$4,'cyc-a','CycleA','dynamic',$5::jsonb,'[]','d1'),
            ($2,$3,$4,'cyc-b','CycleB','dynamic',$6::jsonb,'[]','d2')`,
    [
      cycleA,
      cycleB,
      model.document.id,
      tenantB.owner,
      JSON.stringify({ op: 'saved', id: cycleB }),
      JSON.stringify({ op: 'saved', id: cycleA }),
    ],
  );

  // Seed two TestRecord objects for Tenant B to link with properties via callback.
  const graphB = new Objects(f.db, model, accessB);
  await graphB.create({ type: 'TestRecord', id: 'src-1' }, { id: 'src-1', name: 'Source 1' });
  await graphB.create({ type: 'TestRecord', id: 'dst-1' }, { id: 'dst-1', name: 'Dest 1' });

  const session = await functionCallbacks.open(
    f.db,
    {
      principal: tenantB,
      objects: graphB,
      signal: AbortSignal.timeout(30_000),
      declaredDependencies: { objectTypes: ['TestRecord'], linkTypes: ['WeightedLink'] },
    },
    graphB,
  );
  t.after(() => session.close());

  const call = async (operation: string, args: Record<string, unknown>) => {
    const resp = await fetch(session.callback.url, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ token: session.callback.token, operation, arguments: args }),
    });
    return (await resp.json()) as { result?: unknown; error?: { code: string; message: string } };
  };

  // Cross-tenant saved set MUST return identical `not-found` as a nonexistent UUID (no SecretRecord dependency leak!).
  const crossTenantRes = await call('evaluate', { set: { op: 'saved', id: secretSet.id } });
  const missingRes = await call('evaluate', { set: { op: 'saved', id: randomUUID() } });
  assert.equal(crossTenantRes.error?.code, 'not-found');
  assert.deepEqual(crossTenantRes.error, missingRes.error, 'unauthorized saved set must be indistinguishable from missing set');

  // Cyclic saved sets MUST fail with conflict rather than infinite recursion.
  const cyclicRes = await call('evaluate', { set: { op: 'saved', id: cycleA } });
  assert.equal(cyclicRes.error?.code, 'conflict');
  assert.match(cyclicRes.error?.message ?? '', /cycle/i);

  // Link mutation callback supports optional `properties`.
  const linkRes = await call('link', {
    type: 'WeightedLink',
    from: { type: 'TestRecord', id: 'src-1' },
    to: { type: 'TestRecord', id: 'dst-1' },
    properties: { weight: 0.85, note: 'callback-edge' },
  });
  assert.equal(linkRes.error, undefined, `link callback with properties failed: ${JSON.stringify(linkRes.error)}`);

  const storedLink = (await f.db.query<{ properties: Record<string, unknown> }>(
    `SELECT properties FROM ${f.db.schema}.links WHERE owner=$1 AND type='WeightedLink' AND from_id='src-1' AND to_id='dst-1'`,
    [tenantB.owner],
  )).rows[0];
  assert.deepEqual(storedLink?.properties, { weight: 0.85, note: 'callback-edge' });
});

test('4. ComponentModels estimates output tokens when SSE omits usage, and ComponentModelSession.emit refreshes Access', async t => {
  const f = await fixture();
  t.after(f.close);
  await setModelClearance(f.db, {
    owner: principal.owner,
    provider: 'Synthetic',
    model: 'no-usage-v1',
    clearance: { sensitivity: 'RESTRICTED', compartments: [] },
    active: true,
  });

  // Spy on ModelEgressGateway.begin -> succeed to inspect settled output_tokens & actual_cost_microusd.
  const settled: Array<{ input_tokens: number; output_tokens: number; actual_cost_microusd: number }> = [];
  const gateway = new ModelEgressGateway({ db: f.db, enforceLedger: false });
  const origBegin = gateway.begin.bind(gateway);
  gateway.begin = async (input) => {
    const session = await origBegin(input);
    const origSucceed = session.succeed.bind(session);
    session.succeed = async (actual) => {
      settled.push({
        input_tokens: actual?.input_tokens ?? 0,
        output_tokens: actual?.output_tokens ?? 0,
        actual_cost_microusd: actual?.actual_cost_microusd ?? 0,
      });
      return origSucceed(actual);
    };
    return session;
  };

  const chunkA = 'Hello from an SSE provider ';
  const chunkB = 'that omits the final usage frame!';
  const models = new ComponentModels(
    f.db,
    {
      Chat: {
        provider: 'Synthetic',
        model: 'no-usage-v1',
        endpoint: 'https://model.example.test/v1/chat/completions',
        secret: 'key',
        maxTokens: 256,
      },
    },
    { get: async () => 'secret' },
    async () => {
      const sse = [
        `data: ${JSON.stringify({ choices: [{ delta: { content: chunkA } }] })}\n\n`,
        `data: ${JSON.stringify({ choices: [{ delta: { content: chunkB } }] })}\n\n`,
        'data: [DONE]\n\n',
      ].join('');
      return new Response(sse, { status: 200, headers: { 'content-type': 'text/event-stream' } });
    },
    gateway,
  );

  const graph = new Objects(f.db, f.model, f.access);
  const emitted: string[] = [];
  for await (const piece of models.generate(
    'Chat',
    [{ role: 'user', content: 'Say hello' }],
    { principal, objects: graph, signal: AbortSignal.timeout(30_000) },
    AbortSignal.timeout(30_000),
  )) {
    emitted.push(piece);
  }
  assert.equal(emitted.join(''), chunkA + chunkB);
  assert.equal(settled.length, 1);
  const expectedOut = estimateTokensFromText(chunkA + chunkB);
  assert.ok(expectedOut > 0);
  assert.equal(settled[0]!.output_tokens, expectedOut, 'missing SSE usage must estimate output tokens from emitted text');
  assert.equal(settled[0]!.actual_cost_microusd, estimateCostMicrousd(settled[0]!.input_tokens, expectedOut));

  // Verify ComponentModelSession.emit() calls access.refresh() before canDisclose()!
  await graph.create({ type: 'TestRecord', id: 'stream-doc-1' }, { id: 'stream-doc-1', name: 'Sensitive' });
  await graph.read({ type: 'TestRecord', id: 'stream-doc-1' });
  const received: string[] = [];
  const modelSession = new ComponentModelSession(
    { kind: 'component', sha256: 'a'.repeat(64), stream: 'text', limits: { fuel: 1e6, memoryMb: 16, deadlineMs: 5000 } },
    { principal, objects: graph, signal: AbortSignal.timeout(30_000), onChunk: async c => { received.push(c); } },
    models,
    AbortSignal.timeout(30_000),
  );
  t.after(() => modelSession.close());

  await modelSession.emit('first-ok');
  assert.deepEqual(received, ['first-ok']);

  // Revoke view_objects mid-stream without calling access.refresh() externally!
  await setGrants(f.db, principal.owner, []);
  await assert.rejects(() => modelSession.emit('should-block'), PermissionDenied);
  assert.deepEqual(received, ['first-ok']);
});

test('5. MachineryWatchPlanner handles empty commit windows without "null" cursor and MachineryAnalysis enforces eventLimit before aggregation', async t => {
  const f = await fixture();
  t.after(f.close);
  await initializeActionUndo(f.db);
  await initializeAutomation(f.db);

  const doc = buildProcessDocument(f.model.document, '2');
  const model = await f.metadata.publish(doc, f.capabilities, f.publisher);
  await setGrants(f.db, principal.owner, businessGrants(model));
  const access = await Access.load(f.db, principal);
  const graph = new Objects(f.db, model, access);

  await graph.create({ type: 'TestRecord', id: 'rec-1' }, { id: 'rec-1', name: 'One', status: 'draft' });
  const watch = processFootprint(model, { type: 'TestRecord', id: 'rec-1' }).machinery!;
  const planner = new MachineryWatchPlanner(f.db, f.metadata, new MachineryExecution(f.db, f.capabilities.actions));

  // Empty commit window (after=900, through=999 with zero commits in (900, 999]): must NOT coerce null -> "null"!
  const emptyWindow = await f.db.transaction(client =>
    planner.inspect(model.document.id, principal, watch, '900', '999', client),
  );
  assert.ok(emptyWindow && 'end' in emptyWindow);
  assert.equal(emptyWindow.end, '999', 'empty commit window must advance cleanly to through, never "null"');
  assert.notEqual(emptyWindow.end, 'null');

  // Reversed window (after > through) returns undefined instead of rewinding.
  const reversed = await f.db.transaction(client =>
    planner.inspect(model.document.id, principal, watch, '999', '10', client),
  );
  assert.equal(reversed, undefined);

  // Seed 4 transitions (5 process log events total including initial draft).
  await graph.edit({ type: 'TestRecord', id: 'rec-1' }, 1, { status: 'active' });
  await graph.edit({ type: 'TestRecord', id: 'rec-1' }, 2, { status: 'closed' });
  await graph.create({ type: 'TestRecord', id: 'rec-2' }, { id: 'rec-2', name: 'Two', status: 'draft' });
  await graph.edit({ type: 'TestRecord', id: 'rec-2' }, 1, { status: 'active' });

  const from = new Date(Date.now() - 3600_000).toISOString();
  const to = new Date(Date.now() + 60_000).toISOString();

  // SQL fast path with eventLimit=2 (< 5 events) throws LimitExceededError (which extends Conflict).
  await assert.rejects(
    () => analyzeMachinery(f.db, access, model, machineryAnalysisSchema.parse({
      type: 'TestRecordStatusLog',
      from,
      to,
      eventLimit: 2,
    })),
    LimitExceededError,
  );

  // SQL fast path with eventLimit=10 succeeds and returns exact counts.
  const ok = await analyzeMachinery(f.db, access, model, machineryAnalysisSchema.parse({
    type: 'TestRecordStatusLog',
    from,
    to,
    eventLimit: 10,
  }));
  assert.equal(ok.casesTotal, 2);
  assert.equal(ok.conformance.conforming, 2);
});

test('6. MachineryReviews enforces requireWriteScope in save() and acquires per-review lock before Phase 1 analysis', async t => {
  const f = await fixture();
  t.after(f.close);
  await initializeActionUndo(f.db);
  await initializeAutomation(f.db);

  const doc = buildProcessDocument(f.model.document, '2');
  const model = await f.metadata.publish(doc, f.capabilities, f.publisher);
  const viewer = { ...principal, owner: 'org-viewer' };
  const editor = { ...principal, owner: 'org-editor' };
  for (const who of [principal, viewer, editor]) {
    await setGrants(f.db, who.owner, businessGrants(model));
  }
  const orgs = new Organizations(f.db);
  await orgs.create(await Access.load(f.db, principal), {
    id: 'mach-review-org',
    displayName: 'Machinery Review Org',
    members: [
      { memberOwner: viewer.owner, role: 'viewer' },
      { memberOwner: editor.owner, role: 'editor' },
    ],
  });

  const viewerOrg = (await Access.load(f.db, viewer)).forOrganization('mach-review-org');
  const editorOrg = (await Access.load(f.db, editor)).forOrganization('mach-review-org');
  const reviews = new MachineryReviews(f.db, f.metadata);

  // Org viewer CANNOT save a Machinery review.
  await assert.rejects(
    () => reviews.save(viewerOrg, model, {
      revision: 0,
      name: 'Viewer review',
      type: 'TestRecordStatusLog',
      periodDays: 7,
      durationClock: 'recordedAt',
      minCases: 1,
      enabled: true,
    }),
    PermissionDenied,
  );

  // Org editor CAN save a Machinery review.
  const saved = await reviews.save(editorOrg, model, {
    revision: 0,
    name: 'Editor review',
    type: 'TestRecordStatusLog',
    periodDays: 7,
    durationClock: 'recordedAt',
    minCases: 1,
    enabled: true,
  });
  assert.ok(saved.id);

  // Pause worker A inside Phase 1 analysis (.edit_history SELECT); concurrent worker B must skip via per-review advisory lock!
  let enteredPhase1!: () => void;
  let releasePhase1!: () => void;
  const phase1Entered = new Promise<void>(resolve => { enteredPhase1 = resolve; });
  const phase1Gate = new Promise<void>(resolve => { releasePhase1 = resolve; });
  const origQuery = f.db.query.bind(f.db);
  let armed = true;
  f.db.query = (async (text: string, values?: unknown[], client?: any) => {
    if (armed && typeof text === 'string' && text.includes('.edit_history') && text.includes('SELECT')) {
      armed = false;
      enteredPhase1();
      await phase1Gate;
    }
    return origQuery(text, values, client);
  }) as typeof f.db.query;

  const dbB = new Database(process.env.EIGOS_TEST_DATABASE_URL!, f.db.schema.slice(1, -1), f.db.runtimeId);
  t.after(() => dbB.close());
  const reviewsB = new MachineryReviews(dbB, new Metadata(dbB, model.document.id));

  const workerA = reviews.scanOne();
  await phase1Entered;
  try {
    // Worker B must skip the already-locked review instead of duplicating Phase 1 analysis!
    assert.equal(await reviewsB.scanOne(), false, 'concurrent worker B must skip review locked before Phase 1');
  } finally {
    releasePhase1();
    f.db.query = origQuery;
  }
  assert.equal(await workerA, true, 'worker A completes scan cleanly and releases lock');
});

test('7. DecisionLoopEngine respects nav.forward === false (reverse links) and actorOwner under real NOSUPERUSER NOBYPASSRLS', async t => {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const schema = 'eigos_dec_rls_' + randomUUID().replaceAll('-', '');
  const adminDb = new Database(url, schema, undefined, undefined, true);
  let rlsHandle: Awaited<ReturnType<typeof openRlsRoleDatabase>> | undefined;
  t.after(async () => {
    if (rlsHandle) await rlsHandle.close();
    try { await adminDb.query(`DROP SCHEMA IF EXISTS ${adminDb.schema} CASCADE`); } finally { await adminDb.close(); }
  });

  await initializeDatabase(adminDb);
  await initializeActionUndo(adminDb);
  await initializeScenarioLifecycle(adminDb);

  const doc: OntologyDocument = {
    id: 'DecisionReverseOps',
    version: '1',
    interfaceTypes: [decisionRecordInterface, decisionOutcomeObservationInterface],
    objectTypes: [
      {
        apiName: 'RouteDecision',
        displayName: 'Route Decision',
        description: 'Decision record with reverse observation and adoption links',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: structuredClone(decisionRecordInterface.properties),
        interfaces: {
          DecisionRecord: {
            properties: Object.fromEntries(Object.keys(decisionRecordInterface.properties).map(k => [k, k])),
            links: { observation: 'observation', adoptedFrom: 'adoptedFrom' },
            actions: {},
          },
        },
      },
      {
        apiName: 'RouteObservation',
        displayName: 'Route Observation',
        description: 'Independent observation pointing to RouteDecision (reverse link from Decision)',
        primaryKey: 'id',
        titleProperty: 'id',
        properties: structuredClone(decisionOutcomeObservationInterface.properties),
        interfaces: {
          DecisionOutcomeObservation: {
            properties: Object.fromEntries(Object.keys(decisionOutcomeObservationInterface.properties).map(k => [k, k])),
            links: {},
            actions: {},
          },
        },
      },
    ],
    // Both links have RouteDecision on the `to` side so navigating from RouteDecision gives `nav.forward === false`!
    linkTypes: [
      {
        apiName: 'ObservationForDecision',
        description: 'Observation -> Decision (reverse navigation from Decision is "observation")',
        from: { type: 'RouteObservation', name: 'decision', cardinality: 'one' },
        to: { type: 'RouteDecision', name: 'observation', cardinality: 'one' },
      },
      {
        apiName: 'LessonAdoptedByDecision',
        description: 'PriorDecision -> NewDecision (reverse navigation from Decision is "adoptedFrom")',
        from: { type: 'RouteDecision', name: 'adoptedBy', cardinality: 'many' },
        to: { type: 'RouteDecision', name: 'adoptedFrom', cardinality: 'one' },
      },
    ],
    actionTypes: [],
    functionTypes: [
      {
        apiName: 'MatchRouteDecision',
        description: 'Match decision review',
        parameters: { type: 'object', additionalProperties: true },
        returns: { type: 'object', additionalProperties: true },
      },
    ],
    dataSources: [],
    decisionPolicies: [
      {
        apiName: 'RoutePolicy',
        description: 'Reverse-linked decision loop policy',
        decisionType: 'RouteDecision',
        observationType: 'RouteObservation',
        observationLink: 'observation',
        adoptedFromLink: 'adoptedFrom',
        matchFunction: 'MatchRouteDecision',
        verifyWindowSeconds: 86400,
        maxPriorLessons: 3,
        sandboxOnly: false,
      },
    ],
  };

  const matchHandler: FunctionHandler = async () => ({
    matched: true,
    matchKey: 'corridor-west',
    name: 'West Corridor Decision',
    date: '2026-12-20',
    evidence: 'live_readonly',
    extraLinks: [],
    extraProperties: {},
    context: {},
  });

  const metadata = new Metadata(adminDb, doc.id);
  const runtime = assembleRuntime(adminDb, doc.functionTypes, new Map([['MatchRouteDecision', matchHandler]]), new Map());
  await setGrants(adminDb, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
  const publisher = await Access.load(adminDb, { owner: 'publisher', scopes: [] });
  const model = await metadata.publish(doc, runtime, publisher);

  const alice = { ...principal, owner: 'alice-dec' };
  await setGrants(adminDb, alice.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'manage_definition' },
    { resource: resource(doc.id, 'function', 'MatchRouteDecision'), permission: 'execute_function' },
  ]);
  const bob = { ...principal, owner: 'bob-dec' };
  await setGrants(adminDb, bob.owner, businessGrants(model));
  await new Organizations(adminDb).create(await Access.load(adminDb, alice), {
    id: 'dec-org',
    displayName: 'Decision Org',
    members: [{ memberOwner: bob.owner, role: 'editor' }],
  });

  await installOwnerIsolation(adminDb);
  rlsHandle = await openRlsRoleDatabase(adminDb);
  const rlsDb = rlsHandle.rlsDb;
  const rlsFunctions = new Functions(new Map([['MatchRouteDecision', matchHandler]]), doc.functionTypes);
  const engine = new DecisionLoopEngine(rlsDb, rlsFunctions);

  const aliceOrg = (await Access.load(rlsDb, alice)).forOrganization('dec-org');
  const approvedAt = new Date('2026-12-19T10:00:00.000Z');
  const verifyBy = new Date('2026-12-21T10:00:00.000Z');
  const decisionRef = { type: 'RouteDecision', id: 'dec-1' };
  const obsRef = { type: 'RouteObservation', id: 'obs-1' };

  await rlsDb.withOwner(aliceOrg.actorOwner, async () => {
    const graph = new Objects(rlsDb, model, aliceOrg);
    await graph.create(decisionRef, {
      id: decisionRef.id,
      name: 'Initial Route Decision',
      decisionKind: 'RoutePolicy',
      matchKey: 'corridor-west',
      date: '2026-12-19',
      release: model.release,
      scenarioId: randomUUID(),
      scenarioRevision: 1,
      snapshot: 'snap-1',
      reviewer: aliceOrg.principal.owner,
      approvedAt: approvedAt.toISOString(),
      verifyBy: verifyBy.toISOString(),
      state: 'pending_observation',
      judgment: { reason: 'Hold route A', alternative: 'Route B', rejectedBecause: 'Longer detour' },
    });
    await graph.create(obsRef, {
      id: obsRef.id,
      decisionId: decisionRef.id,
      observedAt: '2026-12-19T12:00:00.000Z',
      evidence: 'live_readonly',
      metrics: { delayMinutes: 2 },
    });
  });

  // 1. markReadyForReview + confirmOutcome under real RLS + org scope + reverse observationLink!
  const ready = await engine.markReadyForReview(aliceOrg, model, {
    decision: decisionRef,
    revision: 1,
    observation: obsRef,
  });
  assert.equal(ready.properties.state, 'ready_for_review');

  const confirmed = await engine.confirmOutcome(aliceOrg, model, {
    decision: decisionRef,
    revision: ready.revision,
    observation: obsRef,
    assessment: 'supported',
    lesson: 'Route A stayed on schedule',
    appliesWhen: 'Dry weather on corridor-west',
  });
  assert.equal(confirmed.properties.state, 'verified');

  // Verify the reverse link was stored with canonical endpoints: from=obsRef, to=decisionRef!
  const obsLinks = (await adminDb.query<{ from_type: string; from_id: string; to_type: string; to_id: string }>(
    `SELECT from_type, from_id, to_type, to_id FROM ${adminDb.schema}.links WHERE type='ObservationForDecision'`,
  )).rows;
  assert.equal(obsLinks.length, 1);
  assert.deepEqual(obsLinks[0], {
    from_type: 'RouteObservation',
    from_id: obsRef.id,
    to_type: 'RouteDecision',
    to_id: decisionRef.id,
  });

  // 2. capture with adoptedLesson under reverse adoptedFromLink!
  const outcomeVersion = digest(confirmed.properties.outcome);
  await rlsDb.withOwner(aliceOrg.actorOwner, () =>
    rlsDb.transaction(async client => {
      await engine.capture(
        {
          model,
          owner: aliceOrg.principal.owner,
          reviewer: aliceOrg,
          client,
          review: { id: randomUUID(), revision: 1, snapshot: 'snap-2', objects: [], links: [] },
        },
        {
          reason: 'Reuse route A based on verified lesson',
          alternative: 'Route B',
          rejectedBecause: 'Higher fuel burn',
          adoptedLesson: { decision: decisionRef, version: outcomeVersion },
        },
        new Date('2026-12-20T10:00:00.000Z'),
      );
    }),
  );

  const adoptedLinks = (await adminDb.query<{ from_type: string; from_id: string; to_type: string; to_id: string }>(
    `SELECT from_type, from_id, to_type, to_id FROM ${adminDb.schema}.links WHERE type='LessonAdoptedByDecision'`,
  )).rows;
  assert.equal(adoptedLinks.length, 1);
  assert.equal(adoptedLinks[0]!.from_type, 'RouteDecision');
  assert.equal(adoptedLinks[0]!.from_id, decisionRef.id, 'reverse adoptedFromLink must place prior lesson in from_id');
  assert.equal(adoptedLinks[0]!.to_type, 'RouteDecision');
  assert.notEqual(adoptedLinks[0]!.to_id, decisionRef.id);

  // A shared Scenario has a personal author, but its approval must not grant private-domain confirmation.
  const scenarios = new Scenarios(rlsDb, engine);
  const id = await rlsDb.withOwner(alice.owner, async () => {
    const scenario = await scenarios.create(aliceOrg, model, {
      name: 'Review shared route', requestId: 'shared-route', organizationId: 'dec-org',
    });
    await scenarios.inviteReviewers(aliceOrg, model, scenario.id, scenario.revision, [bob.owner]);
    return scenario.id;
  });
  await rlsDb.withOwner(bob.owner, async () => {
    const reviewer = await Access.load(rlsDb, bob);
    const { revision, snapshot } = await scenarios.inspectReview(reviewer, model, id);
    await scenarios.approveReview(reviewer, model, id, revision, snapshot, {
      reason: 'Hold route A', alternative: 'Route B', rejectedBecause: 'Longer detour',
    });
  });
  const approval = await adminDb.query(
    `SELECT a.owner, a.reviewer, a.decision, a.decision_id, d.owner AS decision_owner, d.properties->>'reviewer' AS captured_by
       FROM ${adminDb.schema}.scenario_approvals a
       JOIN ${adminDb.schema}.objects d ON d.type='RouteDecision' AND d.properties->>'scenarioId'=a.scenario_id::text
      WHERE a.scenario_id=$1`, [id],
  );
  assert.deepEqual(approval.rows, [{
    owner: 'org:dec-org', reviewer: bob.owner, decision: 'approved', decision_id: null,
    decision_owner: 'org:dec-org', captured_by: bob.owner,
  }]);
});

test('8. Workflow adoption epsilon (0.2 + 0.1), origin===null independent reviewer + visibility, policy rotation rollback, and org RLS', async (t: TestContext) => {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const schema = 'eigos_wf_rls_' + randomUUID().replaceAll('-', '');
  const adminDb = new Database(url, schema, undefined, undefined, true);
  let rlsHandle: Awaited<ReturnType<typeof openRlsRoleDatabase>> | undefined;
  const originalPolicy = process.env.FOUNDRY_WORKFLOW_GRAPH_POLICY;
  t.after(async () => {
    if (originalPolicy === undefined) delete process.env.FOUNDRY_WORKFLOW_GRAPH_POLICY;
    else process.env.FOUNDRY_WORKFLOW_GRAPH_POLICY = originalPolicy;
    if (rlsHandle) await rlsHandle.close();
    try { await adminDb.query(`DROP SCHEMA IF EXISTS ${adminDb.schema} CASCADE`); } finally { await adminDb.close(); }
  });
  process.env.FOUNDRY_WORKFLOW_GRAPH_POLICY = '';

  await initializeDatabase(adminDb);
  await initializeActionUndo(adminDb);
  await initializeScenarioLifecycle(adminDb);
  await initializeAutomation(adminDb);
  await initializeEffects(adminDb);
  await initializeMachineryHistory(adminDb);

  const baseDoc: OntologyDocument = {
    id: 'WfHardeningOps',
    version: '1',
    objectTypes: [{
      apiName: 'TestRecord',
      displayName: 'Test Record',
      description: 'Record',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: true },
      },
      interfaces: {},
    }],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [{
      apiName: 'ReadInventory',
      description: 'Source reader',
      parameters: { type: 'object' },
      returns: { type: 'object' },
      source: 'ExternalHistorySrc',
    }],
    dataSources: [{
      apiName: 'ExternalHistorySrc',
      objectType: 'TestRecord',
      function: 'ReadInventory',
      properties: { id: 'id', name: 'name' },
    }],
  };
  const doc = buildProcessDocument(baseDoc, '1');
  doc.actionTypes.push({
    apiName: 'RenameRecord',
    description: 'Rename test record',
    objectParameters: { object: 'TestRecord' },
    submissionCriteria: [],
    result: { type: 'TestRecord', id: { parameter: 'object', path: ['id'] } },
    parameters: {
      type: 'object',
      properties: {
        object: {
          type: 'object',
          properties: { type: { const: 'TestRecord' }, id: { type: 'string' } },
          required: ['type', 'id'],
        },
        revision: { type: 'integer' },
        name: { type: 'string' },
      },
      required: ['object', 'revision', 'name'],
      additionalProperties: false,
    },
    rules: [{
      op: 'editObject',
      object: { parameter: 'object' },
      expectedRevision: { parameter: 'revision' },
      properties: { name: { parameter: 'name' } },
    }],
  });
  doc.dataSources = [{
    apiName: 'ExternalHistorySrc',
    objectType: 'TestRecord',
    function: 'ReadInventory',
    properties: { id: 'id', name: 'name' },
  }];
  const metadata = new Metadata(adminDb, doc.id);
  const capabilities = assembleRuntime(
    adminDb,
    doc.functionTypes,
    new Map([['ReadInventory', async () => ({})]]),
    new Map([['ExternalHistorySrc', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }]]),
  );
  await setGrants(adminDb, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
  const publisher = await Access.load(adminDb, { owner: 'publisher', scopes: [] });
  const model = await metadata.publish(doc, capabilities, publisher);

  const operator = { ...principal, owner: 'wf-operator' };
  const reviewer = { ...principal, owner: 'wf-reviewer' };
  const restrictedReviewer = { ...principal, owner: 'wf-restricted' };
  const baseGrants = [
    ...businessGrants(model),
    { resource: doc.id, permission: 'manage_definition' as const },
    { resource: `${doc.id}/source/ExternalHistorySrc`, permission: 'ingest_source' as const },
    { resource: `${doc.id}/source/ExternalHistorySrc`, permission: 'read_source' as const },
  ];
  for (const who of [operator, reviewer]) await setGrants(adminDb, who.owner, baseGrants);
  // Restricted reviewer has manage_definition + view_definition, but NO view_objects on TestRecord!
  await setGrants(adminDb, restrictedReviewer.owner, [
    { resource: doc.id, permission: 'view_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);

  await new Organizations(adminDb).create(await Access.load(adminDb, operator), {
    id: 'wf-team',
    displayName: 'Workflow Team',
    members: [
      { memberOwner: reviewer.owner, role: 'admin' },
      { memberOwner: restrictedReviewer.owner, role: 'admin' },
    ],
  });

  await installOwnerIsolation(adminDb);
  rlsHandle = await openRlsRoleDatabase(adminDb);
  const rlsDb = rlsHandle.rlsDb;
  const rlsMeta = new Metadata(rlsDb, doc.id);
  const rlsFns = new Functions(new Map([['ReadInventory', async () => ({})]]), doc.functionTypes);
  const rlsActions = new Actions(rlsDb, rlsFns);
  const rlsAutomation = new Automation(rlsDb, rlsMeta, rlsActions);
  const rlsMonitors = new WorkflowMonitors(rlsDb, rlsMeta, doc.id, rlsAutomation);
  const rlsServices = ontologyServices(
    rlsDb,
    rlsMeta,
    { ...capabilities, projectTaskResult: r => r },
    rlsFns,
    capabilities.effects,
    rlsActions,
    doc.id,
  );

  const opOrg = (await Access.load(rlsDb, operator)).forOrganization('wf-team');
  const revOrg = (await Access.load(rlsDb, reviewer)).forOrganization('wf-team');
  const restrictedOrg = (await Access.load(rlsDb, restrictedReviewer)).forOrganization('wf-team');

  // 8a. Verify org-scope RLS (`access.actorOwner`) across ingestMachineryHistory + analyzeMachinery!
  const seedRef = { type: 'TestRecord', id: 'hist-1' };
  await rlsDb.withOwner(opOrg.actorOwner, async () => {
    await new Objects(rlsDb, model, opOrg).create(seedRef, { id: seedRef.id, name: 'Hist 1', status: 'draft', region: 'US' });
  });
  const ingested = await ingestMachineryHistory(rlsDb, opOrg, model, {
    type: 'TestRecordStatusLog',
    source: 'ExternalHistorySrc',
    events: [{
      id: 'ext-evt-1',
      object: seedRef,
      from: 'draft',
      to: 'active',
      observedAt: new Date(Date.now() - 60_000).toISOString(),
    }],
  });
  assert.equal(ingested.inserted, 1);

  const analyzed = await analyzeMachinery(rlsDb, opOrg, model, machineryAnalysisSchema.parse({
    type: 'TestRecordStatusLog',
    externalSource: 'ExternalHistorySrc',
    from: new Date(Date.now() - 3600_000).toISOString(),
    to: new Date(Date.now() + 60_000).toISOString(),
  }));
  assert.equal(analyzed.casesTotal, 1);

  // 8b. Ordinary non-graph workflow (origin === null): independent reviewer + data visibility + 0.2 + 0.1 epsilon!
  const step = {
    name: 'Final',
    action: 'RenameRecord',
    input: { object: { object: true }, revision: { property: '$revision' }, name: { literal: 'Triaged' } },
  };
  const baseBody = configuredWorkflowSchema.parse({
    name: 'LegacyStatusWf',
    steps: [{ ...step, name: 'Prep', input: { ...step.input, name: { literal: 'Draft' } } }, step],
  });
  const createRec = async (prefix: string) => {
    const ref = { type: 'TestRecord', id: `${prefix}-${randomUUID()}` };
    await rlsDb.withOwner(opOrg.actorOwner, async () => {
      await new Objects(rlsDb, model, opOrg).create(ref, { id: ref.id, name: ref.id, status: 'draft', region: 'US' });
    });
    return ref;
  };

  const wf = await rlsDb.withOwner(opOrg.actorOwner, () => rlsAutomation.workflow(opOrg, model, baseBody));
  await rlsDb.withOwner(opOrg.actorOwner, () => rlsAutomation.publishWorkflow(opOrg, model, { id: wf.id, revision: 1, targetType: 'TestRecord' }));
  const baseObj = await createRec('base-live');
  const liveBaseRun = await rlsDb.withOwner(opOrg.actorOwner, () => rlsAutomation.runPublishedWorkflow(opOrg, model, {
    workflow: wf.id, revision: 1, requestId: randomUUID(), object: baseObj,
  }));
  assert.equal(await rlsAutomation.runOne(), true);

  await rlsDb.withOwner(opOrg.actorOwner, () => rlsAutomation.workflow(opOrg, model, { id: wf.id, revision: 1, name: 'LegacyStatusWf v2', steps: [step] }));
  await rlsDb.withOwner(opOrg.actorOwner, () => rlsAutomation.publishWorkflow(opOrg, model, { id: wf.id, revision: 2, targetType: 'TestRecord' }));
  const candObj = await createRec('cand-live');
  const liveCandRun = await rlsDb.withOwner(opOrg.actorOwner, () => rlsAutomation.runPublishedWorkflow(opOrg, model, {
    workflow: wf.id, revision: 2, requestId: randomUUID(), object: candObj,
  }));
  assert.equal(await rlsAutomation.runOne(), true);

  // Seed remaining runs for exact 2/10 (0.2) vs 3/10 (0.3) failure rates (testing 0.2 + 0.1 epsilon!).
  const legacyTarget = { workflowId: wf.id, baseRevision: 1, candidateRevision: 2, expectedGeneration: '2' };
  const baseCompletedRunIds: string[] = [liveBaseRun.id];
  const candCompletedRunIds: string[] = [liveCandRun.id];

  const pubRows = (await adminDb.query<{ generation: string; revision: number; body: unknown }>(
    `SELECT p.generation::text, p.revision, r.body
       FROM ${adminDb.schema}.workflow_publications p
       JOIN ${adminDb.schema}.workflow_revisions r USING (workflow_id, owner, ontology, revision)
      WHERE p.workflow_id=$1 ORDER BY p.generation ASC`,
    [wf.id],
  )).rows;
  assert.equal(pubRows.length, 2);
  const pub1 = pubRows[0]!;
  const pub2 = pubRows[1]!;

  const insertRun = async (pub: { generation: string; revision: number; body: unknown }, state: 'completed' | 'failed', ref: { type: string; id: string }) => {
    const rid = randomUUID();
    await adminDb.query(
      `INSERT INTO ${adminDb.schema}.workflow_runs
        (id, owner, actor_owner, ontology, release, request_id, digest, workflow_id, body, object_ref, scopes,
         state, attempts, workflow_revision, publication_generation)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10::jsonb,$11::jsonb,$12,1,$13,$14)`,
      [
        rid, opOrg.principal.owner, opOrg.actorOwner, doc.id, model.release,
        'synth-' + rid, digest(rid), wf.id, JSON.stringify(pub.body), JSON.stringify(ref),
        JSON.stringify(opOrg.principal.scopes), state, pub.revision, pub.generation,
      ],
    );
    return rid;
  };

  for (let i = 0; i < 7; i++) baseCompletedRunIds.push(await insertRun(pub1, 'completed', baseObj));
  for (let i = 0; i < 2; i++) await insertRun(pub1, 'failed', baseObj);
  for (let i = 0; i < 6; i++) candCompletedRunIds.push(await insertRun(pub2, 'completed', candObj));
  for (let i = 0; i < 3; i++) await insertRun(pub2, 'failed', candObj);

  // Restricted reviewer (lacks view_objects on TestRecord) is blocked by data visibility in inspectWorkflowAdoption!
  await assert.rejects(() => inspectWorkflowAdoption(rlsDb, rlsMeta, doc.id, restrictedOrg, legacyTarget), PermissionDenied);

  // Operator (same actor who published and ran) MUST be blocked from self-adjudicating even when origin === null!
  await assert.rejects(
    () => rlsMonitors.adjudicate(opOrg, { ...legacyTarget, runId: liveCandRun.id, accepted: true }),
    PermissionDenied,
  );

  // Independent reviewer CAN adjudicate when origin === null!
  const adj = await rlsMonitors.adjudicate(revOrg, { ...legacyTarget, runId: liveCandRun.id, accepted: true });
  assert.equal(adj.reviewer, reviewer.owner);

  // Float epsilon test: base failureRate = 2/10 = 0.2, candidate failureRate = 3/10 = 0.3 -> MUST report failure_rate!
  const adoptionReport = await inspectWorkflowAdoption(rlsDb, rlsMeta, doc.id, revOrg, legacyTarget);
  assert.equal(adoptionReport.baseline?.failureRate, 0.2);
  assert.equal(adoptionReport.candidate?.failureRate, 0.3);
  assert.equal(adoptionReport.status, 'regression');
  assert.ok(adoptionReport.reasons.includes('failure_rate'), '0.3 vs 0.2 (0.2 + 0.1) must trigger failure_rate regression without float precision miss');
  assert.equal(adoptionReport.candidate?.adjudicated, 1, 'independent reviewer outcome counts when origin === null');

  // 8c. Graph trial + receipt + evidence + automatic promotion + WORKFLOW_GRAPH_POLICY rotation rollback under real RLS!
  const wf2 = await rlsDb.withOwner(opOrg.actorOwner, () => rlsAutomation.workflow(opOrg, model, baseBody));
  await rlsDb.withOwner(opOrg.actorOwner, () => rlsAutomation.publishWorkflow(opOrg, model, { id: wf2.id, revision: 1, targetType: 'TestRecord' }));
  const trainObj = await createRec('train');
  const holdoutObj = await createRec('holdout');
  const pin2 = { workflowId: wf2.id, baseRevision: 1, expectedGeneration: '1' };

  const receipt = await trialWorkflowGraph(rlsDb, rlsMeta, rlsActions, rlsFns, opOrg, model, {
    ...pin2,
    variants: [{ name: 'short', steps: [step] }],
    cases: [
      { name: 'train', split: 'train', object: trainObj, revision: 1, assertions: [{ property: 'name', equals: 'Triaged' }] },
      { name: 'holdout', split: 'holdout', object: holdoutObj, revision: 1, assertions: [{ property: 'name', equals: 'Triaged' }] },
    ],
  });
  const readBack = await getWorkflowGraphReceipt(rlsDb, rlsMeta, opOrg, model, { receiptId: receipt.receiptId });
  assert.equal(readBack.receiptId, receipt.receiptId);

  const candidateBodyDigest = digest({ ...baseBody, steps: [step] });
  const initialPolicy = {
    ...pin2,
    owner: opOrg.principal.owner,
    actor: operator.owner,
    approvedBy: 'policy-admin-1',
    ontology: doc.id,
    release: model.release,
    candidateBodyDigest,
    allowedActions: ['RenameRecord'],
    expiresAt: new Date(Date.now() + 3600_000).toISOString(),
    autoRollback: true,
  };
  process.env.FOUNDRY_WORKFLOW_GRAPH_POLICY = JSON.stringify(initialPolicy);

  // Seed 3 accepted baseline runs (gen 1) via independent reviewer.
  for (let i = 0; i < 3; i++) {
    const obj = await createRec(`g1-${i}`);
    const r = await rlsDb.withOwner(opOrg.actorOwner, () => rlsAutomation.runPublishedWorkflow(opOrg, model, {
      workflow: wf2.id, revision: 1, requestId: randomUUID(), object: obj,
    }));
    assert.equal(await rlsAutomation.runOne(), true);
    await rlsDb.transaction(client =>
      workflowEvidence(rlsDb, client, revOrg, model, rlsAutomation, {
        ...pin2, runId: r.id, accepted: true,
      }, true),
    );
  }

  // Promote automatically via promote_workflow_graph (creates monitor schedule for gen 2).
  await rlsDb.withOwner(opOrg.actorOwner, () => rlsServices.get('promote_workflow_graph')!.invoke(operator, {
    ...pin2,
    receiptId: receipt.receiptId,
    requestId: randomUUID(),
    variant: 'short',
    automatic: true,
  }, 'wf-team'));

  // Seed 3 rejected candidate runs (gen 2, rev 2) via independent reviewer.
  for (let i = 0; i < 3; i++) {
    const obj = await createRec(`g2-${i}`);
    const r = await rlsDb.withOwner(opOrg.actorOwner, () => rlsAutomation.runPublishedWorkflow(opOrg, model, {
      workflow: wf2.id, revision: 2, requestId: randomUUID(), object: obj,
    }));
    assert.equal(await rlsAutomation.runOne(), true);
    await rlsDb.transaction(client =>
      workflowEvidence(rlsDb, client, revOrg, model, rlsAutomation, {
        workflowId: wf2.id, baseRevision: 2, expectedGeneration: '2', runId: r.id, accepted: false,
      }, true),
    );
  }

  // Rotate FOUNDRY_WORKFLOW_GRAPH_POLICY to a multi-policy array with a rotated approver & later expiresAt!
  const otherPolicy = {
    ...initialPolicy,
    workflowId: randomUUID(),
    approvedBy: 'other-admin',
  };
  const rotatedPolicy = {
    ...initialPolicy,
    approvedBy: 'policy-admin-2',
    expiresAt: new Date(Date.now() + 7200_000).toISOString(),
  };
  assert.notEqual(digest(rotatedPolicy), digest(initialPolicy), 'rotated policy digest must differ from origin.policyDigest');
  process.env.FOUNDRY_WORKFLOW_GRAPH_POLICY = JSON.stringify([otherPolicy, rotatedPolicy]);

  // Worker tick under REAL RLS (org scope!) must detect regression AND roll back cleanly despite policy rotation!
  assert.equal(await rlsMonitors.tickOne(), true);
  const headAfter = (await adminDb.query<{ published_revision: number; publication_generation: string }>(
    `SELECT published_revision, publication_generation::text FROM ${adminDb.schema}.workflows WHERE id=$1`,
    [wf2.id],
  )).rows[0]!;
  assert.deepEqual(headAfter, { published_revision: 1, publication_generation: '3' });
  const monitorAfter = await rlsMonitors.inspect(revOrg, {
    workflowId: wf2.id, baseRevision: 1, candidateRevision: 2, expectedGeneration: '2',
  });
  assert.equal(monitorAfter.stopped, 'rolled_back');
});
