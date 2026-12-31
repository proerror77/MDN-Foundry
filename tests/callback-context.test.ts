import assert from 'node:assert/strict';
import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import { CodeMode } from '../apps/gateway/code-mode.js';
import { currentWorkerRun, withOperationTiming } from '../packages/core/operation-timing.js';
import { FunctionCallbackServer } from '../packages/function-host/callback-server.js';
import { internalClassification, type Classification } from '../packages/ontology/classification.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { OntologyAgent } from '../packages/runtime/agent.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import { captureProposalReads } from '../packages/runtime/decision-evidence.js';
import { activeProviderResilienceScope } from '../packages/runtime/external-operations.js';
import { FunctionCallbacks } from '../packages/runtime/function-callbacks.js';
import { flushFunctionInvocations } from '../packages/runtime/function-invocations.js';
import { runWithoutComputeBridge, type FunctionContext, type FunctionHandler } from '../packages/runtime/functions.js';
import { setModelClearance } from '../packages/runtime/model-egress.js';
import { Objects } from '../packages/runtime/objects.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { closeSandboxFunctionWorkers, computeFunctionSourceDigest, executeSandboxedFunction } from '../packages/runtime/sandbox-function-runner.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { fixture, principal } from './platform-fixture.js';

const confidential: Classification = { sensitivity: 'CONFIDENTIAL', compartments: [] };
const ref = { type: 'TestRecord', id: 'one' };
const signal = () => AbortSignal.timeout(15_000);

async function get(session: Awaited<ReturnType<FunctionCallbackServer['open']>>) {
  try {
    const { url, token } = session.callback;
    const response = await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json', connection: 'close' },
      body: JSON.stringify({ token, operation: 'get', arguments: ref }) });
    assert.equal(response.status, 200);
    const answer = await response.json();
    if (answer.error) throw new Error(answer.error.message);
    return answer.result;
  } finally { session.close(); }
}

test('one callback listener restores the session that opened each dispatcher', async t => {
  const server = new FunctionCallbackServer();
  t.after(() => server.close());
  const local = new AsyncLocalStorage<string>();
  const open = (name: string) => local.run(name, () => server.open(async () => ({ result: local.getStore() }), 1024));
  const first = await open('first');
  assert.equal(await get(first), 'first');
  const next = await open('second'), last = await open('third');
  assert.equal(first.callback.url, next.callback.url);
  assert.deepEqual(await Promise.all([get(next), get(last)]), ['second', 'third']);
});

test('a reused Code Mode worker issues queries in the current call', async t => {
  const code = new CodeMode({ maxWarmWorkers: 1 });
  t.after(() => code.close());
  const run = (workerRunId: string) => withOperationTiming({ taskId: 'test', workerRunId }, () =>
    code.execute('async ({query}) => query({type:"TestRecord"})', async () => currentWorkerRun('test'), signal()));
  assert.equal(await run('first'), 'first');
  assert.equal(await run('second'), 'second');
});

async function classified(t: TestContext) {
  const f = await fixture();
  t.after(async () => { await flushFunctionInvocations(f.db); await f.close(); });
  const callbacks = new FunctionCallbacks();
  const read = async (context: FunctionContext) => get(await callbacks.open(f.db, context));
  const handlers = new Map<string, FunctionHandler>([
    ['CallbackName', async (_, context) => {
      const item = await read(context);
      if (!item) throw new Error('Object unavailable');
      return { name: item.properties.name };
    }],
    ['DirectName', async (_, context) => ({ name: (await context.objects.read(ref)).properties.name })],
    ['BridgeState', async (_, context) => ({ connected: Boolean(context.compute) })],
    ['Finish', async () => ({ done: true })],
  ]);
  const document: OntologyDocument = {
    ...f.model.document, version: '2', dataSources: [],
    objectTypes: [{ ...f.model.document.objectTypes[0]!, classification: confidential, classificationProperty: 'label',
      properties: { ...f.model.document.objectTypes[0]!.properties, label: { description: 'Row label', required: false,
        schema: { type: 'object', properties: { sensitivity: { type: 'string' }, compartments: { type: 'array', items: { type: 'string' } } } } } } }],
    functionTypes: [...handlers.keys()].map(apiName => ({
      apiName, description: 'Fixture', parameters: { type: 'object' }, returns: { type: 'object' },
    })),
  };
  const runtime = assembleRuntime(f.db, document.functionTypes, handlers);
  const model = await f.metadata.publish(document, runtime, f.publisher);
  await setGrants(f.db, principal.owner, businessGrants(model));
  const access = await Access.load(f.db, principal);
  const objects = new Objects(f.db, model, access);
  await objects.create(ref, { id: ref.id, name: 'record', label: confidential });
  const context = { objects, principal, signal: signal() };
  // Start the listener in a separate, completed call outside the next measurement.
  assert.equal((await read(context)).properties.name, 'record');
  return { ...f, model, runtime, access, context, read: () => read(context) };
}

test('a second callback records the same egress label and row requirements as a direct read', async t => {
  const { access, context, read } = await classified(t);
  const direct = await access.measureEgress(() => context.objects.read(ref), confidential);
  const callback = await access.measureEgress(read, confidential);
  assert.equal(callback.result.properties.name, 'record');
  assert.ok(direct.requirements.some(item => item.row?.id === ref.id && item.row.type === ref.type));
  assert.deepEqual([callback.classification, callback.requirements], [confidential, direct.requirements]);
});

test('a callback read joins the current proposal evidence', async t => {
  const { db, model, read } = await classified(t);
  const owner = principal.owner, scenario = randomUUID(), id = randomUUID(), token = randomUUID();
  await db.query(`INSERT INTO ${db.schema}.scenarios(id,owner,request_id,name,release) VALUES ($1,$2,'evidence','Evidence',$3)`,
    [scenario, owner, model.release]);
  await db.query(`INSERT INTO ${db.schema}.tasks(id,owner,request_id,input_digest,input,release,scopes,state,token,lease_until,cognitive_evidence)
    VALUES ($1,$2,'evidence','fixture','{}',$3,'[]','working',$4,now()+interval '1 hour','[]')`, [id, owner, model.release, token]);
  await captureProposalReads(db, { id, owner, release: model.release, token }, scenario, confidential, read);
  const { rows } = await db.query(`SELECT cognitive_evidence FROM ${db.schema}.tasks WHERE id=$1`, [id]);
  assert.deepEqual(rows[0]!.cognitive_evidence.map((entry: { read: unknown }) => entry.read), [{ kind: 'object', ref }]);
});

for (const clearance of [internalClassification, confidential]) {
  test(`a Foundry model with ${clearance.sensitivity} clearance checks both direct and callback Function reads`, async t => {
    const { db, metadata, runtime } = await classified(t);
    const provider = 'fixture-provider', model = 'fixture-local';
    await setModelClearance(db, { owner: principal.owner, provider, model, clearance });
    const tasks = new Tasks(db, metadata);
    await tasks.submit(principal, { requestId: 'model-call', message: 'Read CallbackName and DirectName' });
    const task = await tasks.claim();
    assert.ok(task);
    const outcomes: unknown[] = [];
    const agent = new OntologyAgent(db, metadata, tasks, runtime, {
      provider, model,
      async run(_prompt, tools) {
        for (const name of ['DirectName', 'CallbackName']) {
          const [outcome] = await Promise.allSettled([tools.get('evaluate_function')!.invoke({ function: name, input: {} })]);
          outcomes.push(outcome.status === 'fulfilled' ? outcome.value : 'rejected');
        }
        await tools.get('complete_with_function')!.invoke({ function: 'Finish', input: {} });
      },
    });
    await agent.run(task, signal());
    assert.deepEqual(outcomes, clearance === confidential
      ? [{ name: 'record' }, { name: 'record' }]
      : ['rejected', 'rejected']);
  });
}

test('a reused sandbox worker keeps compute detachment, provider scope and timing with the call', async t => {
  const { runtime, context, model } = await classified(t);
  t.after(() => closeSandboxFunctionWorkers());
  const source = "async function Probe(input, ctx) { return await ctx.compute.invoke('probe', {}); }";
  const run = (name: string) => withOperationTiming({ taskId: 'test', workerRunId: name }, () =>
    activeProviderResilienceScope.run({ provider: name, permitHeld: true, resilience: runtime.resilience }, () =>
      executeSandboxedFunction({
        name: 'Probe', language: 'javascript', source, expectedSourceDigest: computeFunctionSourceDigest(source), input: {},
        computeInvoke: async () => ({
          worker: currentWorkerRun('test'), provider: activeProviderResilienceScope.getStore()?.provider,
          bridge: await runtime.functions.invoke(model, 'BridgeState', {}, context),
        }),
      })));
  assert.deepEqual(await run('first'), { worker: 'first', provider: 'first', bridge: { connected: true } });
  assert.deepEqual(await runWithoutComputeBridge(() => run('second')), {
    worker: 'second', provider: 'second', bridge: { connected: false },
  });
});

test('two isolated owners read their own object on one callback listener', async t => {
  const f = await fixture();
  const role = 'callback_' + randomUUID().replaceAll('-', '');
  const password = randomUUID();
  let isolated: Database | undefined;
  t.after(async () => {
    await isolated?.close();
    try {
      await f.db.query(`DROP OWNED BY "${role}"; DROP ROLE "${role}"`);
    } finally { await f.close(); }
  });
  const owners = ['first-owner', 'second-owner'];
  for (const owner of owners) {
    await setGrants(f.db, owner, businessGrants(f.model));
    const graph = new Objects(f.db, f.model, await Access.load(f.db, { ...principal, owner }));
    await graph.create(ref, { id: ref.id, name: owner });
  }
  await installOwnerIsolation(f.db);
  await f.db.query(`CREATE ROLE "${role}" LOGIN PASSWORD '${password}' NOSUPERUSER NOBYPASSRLS;
    GRANT USAGE ON SCHEMA ${f.db.schema} TO "${role}";
    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${f.db.schema} TO "${role}";
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${f.db.schema} TO "${role}"`);
  const url = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  url.username = role;
  url.password = password;
  const db = isolated = new Database(url.toString(), f.schema, f.db.runtimeId, undefined, true);
  await assertOwnerIsolation(db);
  const server = new FunctionCallbacks();
  for (const owner of owners) await db.withOwner(owner, async () => {
    const actor = { ...principal, owner };
    const objects = new Objects(db, f.model, await Access.load(db, actor));
    assert.equal((await objects.read(ref)).properties.name, owner);
    const result = await get(await server.open(db, { principal: actor, objects, signal: signal() }));
    assert.equal(result?.properties.name, owner);
  });
});
