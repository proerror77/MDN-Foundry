import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { readConfig } from '../packages/core/config.js';
import { Conflict, NotFound, PermissionDenied, digest } from '../packages/core/identity.js';
import type { LinkData, ObjectRef, OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { flushFunctionInvocations } from '../packages/runtime/function-invocations.js';
import type { FunctionHandler } from '../packages/runtime/functions.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { objectPolicySchema } from '../packages/runtime/security.js';
import { createHostApp } from '../apps/gateway/host.js';

const owner = 'batch-opt-owner';
const principal = { owner, scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] };

const strProp = (required = true) => ({ description: 'String property', schema: { type: 'string' }, required });
const numProp = (required = true) => ({ description: 'Number property', schema: { type: 'number' }, required });

const routeDocument: OntologyDocument = {
  id: 'BatchRouteOntology',
  version: '1',
  objectTypes: [
    {
      apiName: 'QueryPoint',
      displayName: 'Query Point',
      description: 'Point coordinate',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: { id: strProp(), name: strProp(), label: strProp(false) },
      interfaces: {},
    },
    {
      apiName: 'RouteOption',
      displayName: 'Route Option',
      description: 'Route alternative',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: { id: strProp(), name: strProp(), rank: numProp(), distanceMeters: numProp() },
      interfaces: {},
    },
    {
      apiName: 'RouteObservation',
      displayName: 'Route Observation',
      description: 'Route planning observation',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: { id: strProp(), name: strProp(), mode: strProp() },
      interfaces: {
        RoutePlanning: {
          properties: { name: 'name' },
          links: { origin: 'origin', destination: 'destination', options: 'options' },
          actions: {
            planBatched: { action: 'PlanRouteBatched', parameters: { originName: 'originName', destName: 'destName', mode: 'mode' } },
            planSequential: { action: 'PlanRouteSequential', parameters: { originName: 'originName', destName: 'destName', mode: 'mode' } },
          },
        },
      },
    },
  ],
  interfaceTypes: [
    {
      apiName: 'RoutePlanning',
      description: 'Route planning interface',
      properties: { name: strProp() },
      optionalProperties: [],
      links: {
        origin: { target: 'QueryPoint', cardinality: 'one', required: true },
        destination: { target: 'QueryPoint', cardinality: 'one', required: true },
        options: { target: 'RouteOption', cardinality: 'many', required: true },
      },
      actions: {
        planBatched: {
          parameters: {
            type: 'object',
            properties: { originName: { type: 'string' }, destName: { type: 'string' }, mode: { type: 'string' } },
            required: ['originName', 'destName', 'mode'],
            additionalProperties: false,
          },
          objectParameters: {},
          required: true,
        },
        planSequential: {
          parameters: {
            type: 'object',
            properties: { originName: { type: 'string' }, destName: { type: 'string' }, mode: { type: 'string' } },
            required: ['originName', 'destName', 'mode'],
            additionalProperties: false,
          },
          objectParameters: {},
          required: true,
        },
      },
    },
  ],
  linkTypes: [
    {
      apiName: 'RouteOrigin',
      description: 'Origin point',
      from: { type: 'RouteObservation', name: 'origin', cardinality: 'one' },
      to: { type: 'QueryPoint', name: 'routeOrigins', cardinality: 'many' },
    },
    {
      apiName: 'RouteDestination',
      description: 'Destination point',
      from: { type: 'RouteObservation', name: 'destination', cardinality: 'one' },
      to: { type: 'QueryPoint', name: 'routeDestinations', cardinality: 'many' },
    },
    {
      apiName: 'RouteOptions',
      description: 'Route options',
      from: { type: 'RouteObservation', name: 'options', cardinality: 'many' },
      to: { type: 'RouteOption', name: 'routeObservations', cardinality: 'many' },
    },
    {
      apiName: 'ExclusivePointOwner',
      description: 'Single-to exclusive link for cardinality testing',
      from: { type: 'RouteObservation', name: 'exclusivePoints', cardinality: 'many' },
      to: { type: 'QueryPoint', name: 'exclusiveOwner', cardinality: 'one' },
    },
  ],
  actionTypes: [
    {
      apiName: 'PlanRouteBatched',
      description: 'Plan a route creating 5 objects and 4 links via createBatch + linkBatch',
      function: 'planRouteBatched',
      parameters: {
        type: 'object',
        properties: { originName: { type: 'string' }, destName: { type: 'string' }, mode: { type: 'string' } },
        required: ['originName', 'destName', 'mode'],
        additionalProperties: false,
      },
      objectParameters: {},
      submissionCriteria: [],
    },
    {
      apiName: 'PlanRouteSequential',
      description: 'Plan a route creating 5 objects and 4 links sequentially',
      function: 'planRouteSequential',
      parameters: {
        type: 'object',
        properties: { originName: { type: 'string' }, destName: { type: 'string' }, mode: { type: 'string' } },
        required: ['originName', 'destName', 'mode'],
        additionalProperties: false,
      },
      objectParameters: {},
      submissionCriteria: [],
    },
    {
      apiName: 'PlanRouteScenarioBatched',
      description: 'Plan a route without external source (eligible for Scenario staging)',
      function: 'planRouteScenarioBatched',
      parameters: {
        type: 'object',
        properties: { originName: { type: 'string' }, destName: { type: 'string' }, mode: { type: 'string' } },
        required: ['originName', 'destName', 'mode'],
        additionalProperties: false,
      },
      objectParameters: {},
      submissionCriteria: [],
    },
    {
      apiName: 'MergeRouteScenario',
      description: 'Merge a staged route Scenario into live',
      parameters: {
        type: 'object',
        properties: { scenarioId: { type: 'string' }, expectedRevision: { type: 'number' } },
        required: ['scenarioId', 'expectedRevision'],
        additionalProperties: false,
      },
      objectParameters: {},
      submissionCriteria: [],
      rules: [{
        op: 'applyScenario',
        scenario: { parameter: 'scenarioId' },
        expectedRevision: { parameter: 'expectedRevision' },
        objectTypes: ['QueryPoint', 'RouteOption', 'RouteObservation'],
        linkTypes: ['RouteOrigin', 'RouteDestination', 'RouteOptions', 'ExclusivePointOwner'],
      }],
      result: { type: 'RouteObservation', id: { parameter: 'scenarioId' } },
    },
    {
      apiName: 'SetPointLabel',
      description: 'Set optional label on a QueryPoint',
      parameters: {
        type: 'object',
        properties: {
          point: {
            type: 'object',
            properties: { type: { type: 'string' }, id: { type: 'string' } },
            required: ['type', 'id'],
            additionalProperties: false,
          },
          revision: { type: 'integer' },
          label: { type: 'string' },
        },
        required: ['point', 'revision', 'label'],
        additionalProperties: false,
      },
      objectParameters: { point: 'QueryPoint' },
      submissionCriteria: [],
      rules: [{
        op: 'editObject',
        object: { parameter: 'point' },
        expectedRevision: { parameter: 'revision' },
        properties: { label: { parameter: 'label' } },
      }],
      result: { type: 'QueryPoint', id: { parameter: 'point', path: ['id'] } },
    },
  ],
  functionTypes: [
    {
      apiName: 'planRouteBatched',
      description: 'Batched route planner',
      source: 'SyntheticMap',
      edits: true,
      parameters: {
        type: 'object',
        properties: { originName: { type: 'string' }, destName: { type: 'string' }, mode: { type: 'string' } },
        required: ['originName', 'destName', 'mode'],
        additionalProperties: false,
      },
      returns: {
        type: 'object',
        properties: { type: { type: 'string' }, id: { type: 'string' } },
        required: ['type', 'id'],
        additionalProperties: false,
      },
    },
    {
      apiName: 'planRouteSequential',
      description: 'Sequential route planner',
      source: 'SyntheticMap',
      edits: true,
      parameters: {
        type: 'object',
        properties: { originName: { type: 'string' }, destName: { type: 'string' }, mode: { type: 'string' } },
        required: ['originName', 'destName', 'mode'],
        additionalProperties: false,
      },
      returns: {
        type: 'object',
        properties: { type: { type: 'string' }, id: { type: 'string' } },
        required: ['type', 'id'],
        additionalProperties: false,
      },
    },
    {
      apiName: 'planRouteScenarioBatched',
      description: 'Batched route planner without external source for Scenario mode',
      edits: true,
      parameters: {
        type: 'object',
        properties: { originName: { type: 'string' }, destName: { type: 'string' }, mode: { type: 'string' } },
        required: ['originName', 'destName', 'mode'],
        additionalProperties: false,
      },
      returns: {
        type: 'object',
        properties: { type: { type: 'string' }, id: { type: 'string' } },
        required: ['type', 'id'],
        additionalProperties: false,
      },
    },
    {
      apiName: 'readRouteObservation',
      description: 'Read a route observation with its linked points and options',
      parameters: {
        type: 'object',
        properties: {
          observation: {
            type: 'object',
            properties: { type: { type: 'string' }, id: { type: 'string' } },
            required: ['type', 'id'],
            additionalProperties: false,
          },
        },
        required: ['observation'],
        additionalProperties: false,
      },
      returns: {
        type: 'object',
        properties: {
          observation: { type: 'object' },
          data: { type: 'object' },
          origin: { type: 'object' },
          destination: { type: 'object' },
          options: { type: 'array' },
        },
        required: ['observation', 'data', 'origin', 'destination', 'options'],
        additionalProperties: false,
      },
    },
  ],
  dataSources: [],
};

interface TestHooks {
  duringSource?: () => Promise<void>;
  duringWrite?: () => Promise<void>;
  duringRead?: () => Promise<void>;
}

function buildEntities(operationId: string, input: Record<string, unknown>) {
  const obsRef: ObjectRef = { type: 'RouteObservation', id: digest([operationId, 'obs']) };
  const originRef: ObjectRef = { type: 'QueryPoint', id: digest([operationId, 'origin']) };
  const destRef: ObjectRef = { type: 'QueryPoint', id: digest([operationId, 'dest']) };
  const opt1Ref: ObjectRef = { type: 'RouteOption', id: digest([operationId, 'opt1']) };
  const opt2Ref: ObjectRef = { type: 'RouteOption', id: digest([operationId, 'opt2']) };
  const objects = [
    { ref: originRef, properties: { id: originRef.id, name: String(input.originName) } },
    { ref: destRef, properties: { id: destRef.id, name: String(input.destName) } },
    { ref: obsRef, properties: { id: obsRef.id, name: `${input.originName} -> ${input.destName}`, mode: String(input.mode) } },
    { ref: opt1Ref, properties: { id: opt1Ref.id, name: 'Route 1', rank: 1, distanceMeters: 11820 } },
    { ref: opt2Ref, properties: { id: opt2Ref.id, name: 'Route 2', rank: 2, distanceMeters: 12940 } },
  ];
  const links: LinkData[] = [
    { type: 'RouteOrigin', from: obsRef, to: originRef },
    { type: 'RouteDestination', from: obsRef, to: destRef },
    { type: 'RouteOptions', from: obsRef, to: opt1Ref },
    { type: 'RouteOptions', from: obsRef, to: opt2Ref },
  ];
  return { obsRef, originRef, destRef, opt1Ref, opt2Ref, objects, links };
}

async function setupFixture(hooks: TestHooks = {}) {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');
  const schema = 'eigos_batch_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema);
  const close = async () => {
    try { await db.query('DROP SCHEMA IF EXISTS ' + db.schema + ' CASCADE'); }
    finally { await db.close(); }
  };
  try {
    await initializeDatabase(db);
    const handlers = new Map<string, FunctionHandler>([
      ['planRouteBatched', async (input, ctx) => {
        await hooks.duringSource?.();
        const { obsRef, objects, links } = buildEntities(ctx.operationId!, input);
        return ctx.edit!(obsRef, async graph => {
          await hooks.duringWrite?.();
          await graph.createBatch(objects);
          await graph.linkBatch(links);
        });
      }],
      ['planRouteScenarioBatched', async (input, ctx) => {
        const { obsRef, objects, links } = buildEntities(ctx.operationId!, input);
        return ctx.edit!(obsRef, async graph => {
          await graph.createBatch(objects);
          await graph.linkBatch(links);
        });
      }],
      ['planRouteSequential', async (input, ctx) => {
        await hooks.duringSource?.();
        const { obsRef, objects, links } = buildEntities(ctx.operationId!, input);
        return ctx.edit!(obsRef, async graph => {
          await hooks.duringWrite?.();
          for (const item of objects) await graph.create(item.ref, item.properties);
          for (const edge of links) await graph.link(edge);
        });
      }],
      ['readRouteObservation', async (input, ctx) => {
        const observation = input.observation as ObjectRef;
        const data = (await ctx.objects.read(observation)).properties;
        const [origin] = await ctx.objects.follow(observation, 'origin');
        const [destination] = await ctx.objects.follow(observation, 'destination');
        const options = await ctx.objects.follow(observation, 'options');
        await hooks.duringRead?.();
        return {
          observation,
          data,
          origin: origin!.properties,
          destination: destination!.properties,
          options: options.map(o => o.properties).sort((a, b) => Number(a.rank) - Number(b.rank)),
        };
      }],
    ]);
    const runtime = assembleRuntime(
      db,
      routeDocument.functionTypes,
      handlers,
      new Map([['SyntheticMap', { async assertCurrent() {}, async apply() { throw new Error('Unexpected projection'); } }]]),
    );
    const metadata = new Metadata(db, routeDocument.id);
    await setGrants(db, 'publisher', [{ resource: routeDocument.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(routeDocument, runtime, publisher);
    await setGrants(db, principal.owner, [
      ...businessGrants(model),
      { resource: `${routeDocument.id}/source/SyntheticMap`, permission: 'read_source' },
    ]);
    const access = await Access.load(db, principal, undefined, [routeDocument.id]);
    return { db, schema, metadata, runtime, publisher, model, access, close };
  } catch (error) {
    await close();
    throw error;
  }
}

async function captureSql<T>(db: Database, run: () => Promise<T>): Promise<{ value: T; sql: string[] }> {
  const sql: string[] = [];
  const original = db.query.bind(db);
  db.query = (async (text: string, values?: unknown[], client?: any) => {
    sql.push(text);
    return original(text, values, client);
  }) as typeof db.query;
  try {
    const value = await run();
    return { value, sql };
  } finally {
    db.query = original;
  }
}

async function callMcpTool(baseUrl: string, token: string, name: string, args: Record<string, unknown>) {
  const res = await fetch(`${baseUrl}/mcp/admin`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${token}`,
      'Content-Type': 'application/json',
      Accept: 'application/json, text/event-stream',
    },
    body: JSON.stringify({
      jsonrpc: '2.0',
      id: 1,
      method: 'tools/call',
      params: { name, arguments: args },
    }),
  });
  assert.equal(res.status, 200);
  const body = await res.json() as { result?: { isError?: boolean; content: { text: string }[]; structuredContent?: { status?: number; error?: string } } };
  assert(body.result, `Unexpected MCP response: ${JSON.stringify(body)}`);
  return body.result;
}

test('complete_with_action with createBatch + linkBatch stays <= 30 SQL with full audit, change_commits, trace, and undo fidelity', async () => {
  const f = await setupFixture();
  const token = 'batch-opt-dev-token-'.repeat(3);
  const config = readConfig({ DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: token });
  const server = createHostApp(config, f.db, { ...f.runtime, projectTaskResult: r => r }, routeDocument.id, async () => principal).app.listen(0, '127.0.0.1');
  try {
    await once(server, 'listening');
    const port = (server.address() as AddressInfo).port;
    const baseUrl = `http://127.0.0.1:${port}`;

    // Warm Metadata & Access caches once so measurement reflects steady-state SQL count.
    const warm = await callMcpTool(baseUrl, token, 'complete_with_action', {
      requestId: 'warm-req-' + randomUUID(),
      action: { interface: { type: 'RoutePlanning', implementation: 'RouteObservation', action: 'planBatched' }, input: { originName: 'WarmA', destName: 'WarmB', mode: 'driving' } },
      read: { function: 'readRouteObservation', resultParameter: 'observation', input: {} },
    });
    assert(!warm.isError, warm.content[0]?.text);
    await flushFunctionInvocations(f.db);

    // Measure batched complete_with_action (5 created objects + 4 links + 4-query readback)
    const batchedReqId = 'batched-req-' + randomUUID();
    const batched = await captureSql(f.db, async () => {
      const res = await callMcpTool(baseUrl, token, 'complete_with_action', {
        requestId: batchedReqId,
        action: { interface: { type: 'RoutePlanning', implementation: 'RouteObservation', action: 'planBatched' }, input: { originName: 'Qiantan Taikoo Li', destName: 'Shanghai Centre', mode: 'driving' } },
        read: { function: 'readRouteObservation', resultParameter: 'observation', input: {} },
      });
      await flushFunctionInvocations(f.db);
      return res;
    });
    assert(!batched.value.isError, batched.value.content[0]?.text);
    const parsed = JSON.parse(batched.value.content[0]!.text) as {
      observation: ObjectRef; data: Record<string, unknown>; origin: Record<string, unknown>; destination: Record<string, unknown>; options: Record<string, unknown>[];
    };
    assert.equal(parsed.data.mode, 'driving');
    assert.equal(parsed.origin.name, 'Qiantan Taikoo Li');
    assert.equal(parsed.destination.name, 'Shanghai Centre');
    assert.equal(parsed.options.length, 2);

    // Measure sequential complete_with_action (5 create() + 4 link() + 4-query readback) for comparison
    const seqReqId = 'seq-req-' + randomUUID();
    const sequential = await captureSql(f.db, async () => {
      const res = await callMcpTool(baseUrl, token, 'complete_with_action', {
        requestId: seqReqId,
        action: { interface: { type: 'RoutePlanning', implementation: 'RouteObservation', action: 'planSequential' }, input: { originName: 'Qiantan Taikoo Li', destName: 'Shanghai Centre', mode: 'driving' } },
        read: { function: 'readRouteObservation', resultParameter: 'observation', input: {} },
      });
      await flushFunctionInvocations(f.db);
      return res;
    });
    assert(!sequential.value.isError, sequential.value.content[0]?.text);

    const batchedStandaloneEpochs = batched.sql.filter(s => /^SELECT epoch::text AS epoch FROM /.test(s)).length;
    const batchedTotalEpochs = batched.sql.filter(s => s.includes('security_epoch')).length;
    const batchedInsertObjects = batched.sql.filter(s => /INSERT INTO .*\.objects\b/i.test(s)).length;
    const batchedInsertLinks = batched.sql.filter(s => /INSERT INTO .*\.links\b/i.test(s)).length;

    assert(batched.sql.length <= 30, `Expected batched complete_with_action <= 30 SQL, got ${batched.sql.length}:\n${batched.sql.join('\n---\n')}`);
    assert(batched.sql.length < sequential.sql.length, `Expected batched (${batched.sql.length}) < sequential (${sequential.sql.length})`);
    assert.equal(batchedInsertObjects, 1, 'Expected 1 batched INSERT into objects');
    assert.equal(batchedInsertLinks, 1, 'Expected 1 batched INSERT into links');
    assert.equal(batchedStandaloneEpochs, 4, `Expected 4 standalone security_epoch queries (entry, post-source, pre-commit, post-read), got ${batchedStandaloneEpochs}`);
    assert.equal(batchedTotalEpochs, 5, `Expected 5 total security_epoch checks (4 standalone + 1 piggybacked in prior-receipt lookup), got ${batchedTotalEpochs}`);

    // Verify full audit & journal tables for batchedReqId
    const editHistory = (await f.db.query<{ type: string; id: string; operation: string; xact: string; action: string }>(
      `SELECT type,id,operation,xact::text,action FROM ${f.db.schema}.edit_history WHERE owner=$1 AND request_id=$2 ORDER BY sequence`,
      [owner, batchedReqId],
    )).rows;
    assert.equal(editHistory.length, 5);
    assert.deepEqual(editHistory.map(r => r.type), ['QueryPoint', 'QueryPoint', 'RouteObservation', 'RouteOption', 'RouteOption']);
    assert(editHistory.every(r => r.operation === 'create' && r.action === 'PlanRouteBatched'));

    const linkHistory = (await f.db.query<{ type: string; operation: string; xact: string }>(
      `SELECT type,operation,xact::text FROM ${f.db.schema}.link_history WHERE owner=$1 AND request_id=$2 ORDER BY sequence`,
      [owner, batchedReqId],
    )).rows;
    assert.equal(linkHistory.length, 4);
    assert(linkHistory.every(r => r.operation === 'link'));
    const xacts = new Set([...editHistory.map(r => r.xact), ...linkHistory.map(r => r.xact)]);
    assert.equal(xacts.size, 1, 'All edit_history and link_history rows must share one transaction xact');

    const commitRows = (await f.db.query(
      `SELECT commit_seq FROM ${f.db.schema}.change_commits WHERE owner=$1 AND xact=$2::xid8`,
      [owner, [...xacts][0]],
    )).rows;
    assert.equal(commitRows.length, 1, 'Exactly one change_commits row must be recorded for the batched transaction');

    const objectEdits = (await f.db.query<{ created: boolean; deleted: boolean; overrides: Record<string, { value: unknown; at: string }> }>(
      `SELECT created,deleted,overrides FROM ${f.db.schema}.object_edits WHERE projection=$1 AND owner=$2 AND id=ANY($3::text[])`,
      [f.model.projection, owner, editHistory.map(r => r.id)],
    )).rows;
    assert.equal(objectEdits.length, 5);
    assert(objectEdits.every(r => r.created && !r.deleted && typeof r.overrides.id?.at === 'string'));

    const actionChanges = (await f.db.query<{ objects: unknown[]; links: unknown[] }>(
      `SELECT objects,links FROM ${f.db.schema}.action_changes WHERE owner=$1 AND request_id=$2`,
      [owner, batchedReqId],
    )).rows[0]!;
    assert.equal(actionChanges.objects.length, 5);
    assert.equal(actionChanges.links.length, 4);

    const traces = (await f.db.query<{ event: { kind: string; function: string } }>(
      `SELECT event FROM ${f.db.schema}.execution_trace WHERE owner=$1 AND request_id=$2`,
      [owner, batchedReqId],
    )).rows;
    assert.equal(traces.length, 1);
    assert.deepEqual(traces[0]!.event, { kind: 'action-read', function: 'readRouteObservation' });

    // Undo batchedReqId and verify complete reversibility
    const undoReqId = 'undo-' + batchedReqId;
    const undoResult = await f.runtime.actions.undo(f.access, f.model, batchedReqId, undoReqId);
    assert.equal(undoResult.originalRequestId, batchedReqId);
    const remainingObjects = (await f.db.query(
      `SELECT 1 FROM ${f.db.schema}.objects WHERE projection=$1 AND owner=$2 AND id=ANY($3::text[])`,
      [f.model.projection, owner, editHistory.map(r => r.id)],
    )).rowCount;
    assert.equal(remainingObjects, 0, 'Undo must delete all 5 objects created by createBatch');
    const remainingLinks = (await f.db.query(
      `SELECT 1 FROM ${f.db.schema}.links WHERE projection=$1 AND owner=$2 AND from_id=$3`,
      [f.model.projection, owner, parsed.observation.id],
    )).rowCount;
    assert.equal(remainingLinks, 0, 'Undo must remove all 4 links created by linkBatch');
  } finally {
    await new Promise<void>(resolve => server.close(() => resolve()));
    await f.close();
  }
});

test('createBatch & linkBatch edge cases: single link SQL reduction, idempotency, cardinality, rollback, undo with pre-existing data, and deadlock-free concurrency', async () => {
  const f = await setupFixture();
  try {
    const graph = new Objects(f.db, f.model, f.access);

    // 1. Empty batches execute 0 SQL statements
    const emptyCheck = await captureSql(f.db, async () => {
      await graph.createBatch([]);
      await graph.linkBatch([]);
    });
    assert.equal(emptyCheck.sql.length, 0);

    // 2. Duplicate identical refs in createBatch succeed idempotently with 1 edit_history row
    const p1: ObjectRef = { type: 'QueryPoint', id: 'pt-dup' };
    await graph.createBatch([
      { ref: p1, properties: { id: 'pt-dup', name: 'Origin' } },
      { ref: p1, properties: { id: 'pt-dup', name: 'Origin' } },
    ]);
    assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.edit_history WHERE owner=$1 AND id='pt-dup'`, [owner])).rowCount, 1);

    // 3. Duplicate conflicting refs in createBatch throw Conflict and write nothing
    await assert.rejects(
      graph.createBatch([
        { ref: { type: 'QueryPoint', id: 'pt-conflict' }, properties: { id: 'pt-conflict', name: 'A' } },
        { ref: { type: 'QueryPoint', id: 'pt-conflict' }, properties: { id: 'pt-conflict', name: 'B' } },
      ]),
      Conflict,
    );
    assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.objects WHERE owner=$1 AND id='pt-conflict'`, [owner])).rowCount, 0);

    // 4. Conflict against pre-existing DB object rolls back ALL items in the batch
    await assert.rejects(
      graph.createBatch([
        { ref: { type: 'QueryPoint', id: 'pt-rollback-new' }, properties: { id: 'pt-rollback-new', name: 'Should Rollback' } },
        { ref: p1, properties: { id: 'pt-dup', name: 'Different Name' } },
      ]),
      Conflict,
    );
    assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.objects WHERE owner=$1 AND id='pt-rollback-new'`, [owner])).rowCount, 0);

    // 5. Single link() uses 1 SELECT objects query (not 2) for endpoint verification
    const obsA: ObjectRef = { type: 'RouteObservation', id: 'obs-a' };
    const obsB: ObjectRef = { type: 'RouteObservation', id: 'obs-b' };
    const p2: ObjectRef = { type: 'QueryPoint', id: 'pt-2' };
    await graph.createBatch([
      { ref: obsA, properties: { id: 'obs-a', name: 'Obs A', mode: 'driving' } },
      { ref: obsB, properties: { id: 'obs-b', name: 'Obs B', mode: 'driving' } },
      { ref: p2, properties: { id: 'pt-2', name: 'Point 2' } },
    ]);
    const singleLinkCapture = await captureSql(f.db, () => f.db.transaction(client =>
      new Objects(f.db, f.model, f.access, client).link({ type: 'RouteOrigin', from: obsA, to: p1 }),
    ));
    const objectSelects = singleLinkCapture.sql.filter(s => /SELECT\b[\s\S]*\bFROM\s+[^\s]*objects\b/i.test(s));
    assert.equal(objectSelects.length, 1, `Single link() should verify both endpoints in 1 SELECT objects, got ${objectSelects.length}`);

    // 6. linkBatch duplicate identical edge on single_from=true succeeds idempotently (no spurious 23505)
    await graph.linkBatch([
      { type: 'RouteDestination', from: obsA, to: p2 },
      { type: 'RouteDestination', from: obsA, to: p2 },
    ]);
    // Re-linking an ALREADY existing single_from=true edge also succeeds with 0 new link_history rows
    const histBeforeRelink = (await f.db.query(`SELECT 1 FROM ${f.db.schema}.link_history WHERE owner=$1 AND from_id='obs-a' AND type='RouteDestination'`, [owner])).rowCount!;
    await graph.linkBatch([{ type: 'RouteDestination', from: obsA, to: p2 }]);
    const histAfterRelink = (await f.db.query(`SELECT 1 FROM ${f.db.schema}.link_history WHERE owner=$1 AND from_id='obs-a' AND type='RouteDestination'`, [owner])).rowCount!;
    assert.equal(histAfterRelink, histBeforeRelink);

    // 7. linkBatch cardinality conflicts: single_from and single_to both throw Conflict and roll back
    await assert.rejects(
      graph.linkBatch([
        { type: 'RouteOrigin', from: obsB, to: p1 },
        { type: 'RouteOrigin', from: obsB, to: p2 },
      ]),
      /Link cardinality exceeded/,
    );
    assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.links WHERE owner=$1 AND from_id='obs-b'`, [owner])).rowCount, 0);

    await assert.rejects(
      graph.linkBatch([
        { type: 'ExclusivePointOwner', from: obsA, to: p1 },
        { type: 'ExclusivePointOwner', from: obsB, to: p1 },
      ]),
      /Link cardinality exceeded/,
    );
    assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.links WHERE owner=$1 AND type='ExclusivePointOwner'`, [owner])).rowCount, 0);

    // 8. Missing endpoint -> NotFound; policy-denied endpoint -> PermissionDenied
    await assert.rejects(
      graph.linkBatch([{ type: 'RouteOrigin', from: obsB, to: { type: 'QueryPoint', id: 'missing-point' } }]),
      NotFound,
    );
    await f.db.query(`INSERT INTO ${f.db.schema}.object_policies(ontology,type,policy) VALUES($1,'QueryPoint',$2)`, [
      routeDocument.id,
      objectPolicySchema.parse({ read: { all: [{ op: 'equals', property: 'name', value: 'AllowedOnly' }] } }),
    ]);
    const policyGraph = new Objects(f.db, f.model, await Access.load(f.db, principal, undefined, [routeDocument.id]));
    await assert.rejects(
      policyGraph.linkBatch([{ type: 'RouteOrigin', from: obsB, to: p1 }]),
      PermissionDenied,
    );
    await f.db.query(`DELETE FROM ${f.db.schema}.object_policies WHERE ontology=$1`, [routeDocument.id]);
    const freshAccess = await Access.load(f.db, principal, undefined, [routeDocument.id]);
    const freshGraph = new Objects(f.db, f.model, freshAccess);

    // 9. Action with pre-existing object & pre-existing link + new objects/links: undo MUST preserve pre-existing ones!
    const preexistingReqId = 'preexisting-mix-' + randomUUID();
    const { obsRef, originRef, destRef, opt1Ref, opt2Ref, objects, links } = buildEntities(preexistingReqId, { originName: 'PreA', destName: 'PreB', mode: 'walking' });
    // Pre-create originRef and obsRef and link RouteOrigin before the Action runs!
    await freshGraph.createBatch([objects[0]!, objects[2]!]);
    await freshGraph.link(links[0]!);
    await f.runtime.actions.apply(freshAccess, f.model, 'PlanRouteBatched', { originName: 'PreA', destName: 'PreB', mode: 'walking' }, preexistingReqId);
    // All 5 objects & 4 links now exist
    assert.equal((await freshGraph.read(destRef)).properties.name, 'PreB');
    assert.equal((await freshGraph.read(opt1Ref)).properties.rank, 1);
    assert.equal((await freshGraph.read(opt2Ref)).properties.rank, 2);
    // Undo the Action: ONLY newly created objects (dest, opt1, opt2) and newly added links (dest, opt1, opt2) are removed; pre-existing originRef, obsRef, and RouteOrigin remain!
    await f.runtime.actions.undo(freshAccess, f.model, preexistingReqId, 'undo-' + preexistingReqId);
    assert.equal((await freshGraph.read(originRef)).properties.name, 'PreA');
    assert.equal((await freshGraph.read(obsRef)).properties.mode, 'walking');
    assert.equal((await freshGraph.follow(obsRef, 'origin')).length, 1);
    assert.equal((await freshGraph.follow(obsRef, 'destination')).length, 0);
    assert.equal((await freshGraph.follow(obsRef, 'options')).length, 0);
    await assert.rejects(freshGraph.read(destRef), NotFound);
    await assert.rejects(freshGraph.read(opt1Ref), NotFound);

    // 10. Concurrent reversed-order createBatch + linkBatch under objectScopedTransaction have zero deadlocks
    const sharedPoints = Array.from({ length: 4 }, (_, i) => ({
      ref: { type: 'QueryPoint', id: `conc-pt-${i}` },
      properties: { id: `conc-pt-${i}`, name: `Concurrent ${i}` },
    }));
    const obs1: ObjectRef = { type: 'RouteObservation', id: 'conc-obs-1' };
    const obs2: ObjectRef = { type: 'RouteObservation', id: 'conc-obs-2' };
    await Promise.all([
      f.db.objectScopedTransaction(async client => {
        const g = new Objects(f.db, f.model, freshAccess, client);
        await g.createBatch([...sharedPoints, { ref: obs1, properties: { id: obs1.id, name: 'Conc 1', mode: 'driving' } }]);
        await g.linkBatch([{ type: 'RouteOrigin', from: obs1, to: sharedPoints[0]!.ref }, { type: 'RouteDestination', from: obs1, to: sharedPoints[3]!.ref }]);
      }, 'conc-forward'),
      f.db.objectScopedTransaction(async client => {
        const g = new Objects(f.db, f.model, freshAccess, client);
        await g.createBatch([...[...sharedPoints].reverse(), { ref: obs2, properties: { id: obs2.id, name: 'Conc 2', mode: 'walking' } }]);
        await g.linkBatch([{ type: 'RouteDestination', from: obs2, to: sharedPoints[0]!.ref }, { type: 'RouteOrigin', from: obs2, to: sharedPoints[3]!.ref }]);
      }, 'conc-reverse'),
    ]);
    assert.equal((await freshGraph.follow(obs1, 'origin'))[0]!.ref.id, 'conc-pt-0');
    assert.equal((await freshGraph.follow(obs2, 'origin'))[0]!.ref.id, 'conc-pt-3');
  } finally {
    await f.close();
  }
});

test('createBatch & linkBatch preserve full Scenario semantics (staging, conflicts, cardinality, merge, and undo)', async () => {
  const f = await setupFixture();
  try {
    const scenarios = new Scenarios(f.db);
    const created = await scenarios.create(f.access, f.model, { requestId: 'scen-create-' + randomUUID(), name: 'Batch Scenario' });
    const view = await scenarios.view(f.access, f.model, created.id);
    const scenReqId = 'scen-plan-' + randomUUID();
    const obsRef = await f.runtime.actions.apply(f.access, view, 'PlanRouteScenarioBatched', {
      originName: 'Scenario Origin', destName: 'Scenario Dest', mode: 'transit',
    }, scenReqId);

    // Live tables must still be empty
    assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.objects WHERE projection=$1 AND owner=$2`, [f.model.projection, owner])).rowCount, 0);
    assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.links WHERE projection=$1 AND owner=$2`, [f.model.projection, owner])).rowCount, 0);

    // Scenario view must see all 5 objects & 4 links
    const scenGraph = new Objects(f.db, view, f.access);
    assert.equal((await scenGraph.read(obsRef)).properties.mode, 'transit');
    assert.equal((await scenGraph.follow(obsRef, 'origin'))[0]!.properties.name, 'Scenario Origin');
    assert.equal((await scenGraph.follow(obsRef, 'destination'))[0]!.properties.name, 'Scenario Dest');
    assert.equal((await scenGraph.follow(obsRef, 'options')).length, 2);

    // Scenario createBatch conflict must reject without staging partial items
    const existingOrigin = (await scenGraph.follow(obsRef, 'origin'))[0]!.ref;
    await assert.rejects(
      scenGraph.createBatch([
        { ref: { type: 'QueryPoint', id: 'scen-uncommitted' }, properties: { id: 'scen-uncommitted', name: 'No Stage' } },
        { ref: existingOrigin, properties: { id: existingOrigin.id, name: 'Conflicting Name' } },
      ]),
      Conflict,
    );
    await assert.rejects(scenGraph.read({ type: 'QueryPoint', id: 'scen-uncommitted' }), NotFound);

    // Scenario linkBatch cardinality check must reject conflicting single_from edge
    const destPoint = (await scenGraph.follow(obsRef, 'destination'))[0]!.ref;
    await assert.rejects(
      scenGraph.linkBatch([{ type: 'RouteOrigin', from: obsRef, to: destPoint }]),
      /Link cardinality exceeded/,
    );

    // Merge Scenario into live and verify all 5 objects + 4 links + edit_history + undo
    const inspected = await scenarios.inspect(f.access, f.model, created.id);
    const mergeReqId = 'scen-merge-' + randomUUID();
    await f.runtime.actions.apply(f.access, f.model, 'MergeRouteScenario', {
      scenarioId: created.id, expectedRevision: inspected.revision,
    }, mergeReqId);

    const liveGraph = new Objects(f.db, f.model, f.access);
    assert.equal((await liveGraph.read(obsRef)).properties.mode, 'transit');
    assert.equal((await liveGraph.follow(obsRef, 'origin'))[0]!.properties.name, 'Scenario Origin');
    assert.equal((await liveGraph.follow(obsRef, 'options')).length, 2);
    assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.edit_history WHERE owner=$1 AND request_id=$2`, [owner, mergeReqId])).rowCount, 5);
    assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.link_history WHERE owner=$1 AND request_id=$2`, [owner, mergeReqId])).rowCount, 4);

    // Undo the merge Action
    await f.runtime.actions.undo(f.access, f.model, mergeReqId, 'undo-' + mergeReqId);
    assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.objects WHERE projection=$1 AND owner=$2`, [f.model.projection, owner])).rowCount, 0);
    assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.links WHERE projection=$1 AND owner=$2`, [f.model.projection, owner])).rowCount, 0);
  } finally {
    await f.close();
  }
});

test('Access refresh deduplication preserves zero-delay cross-process revocation at every boundary and only deduplicates invariant REPEATABLE READ refreshes', async () => {
  const hooks: TestHooks = {};
  const f = await setupFixture(hooks);
  const externalDb = new Database(process.env.EIGOS_TEST_DATABASE_URL!, f.schema);
  const token = 'sec-revoke-token-'.repeat(3);
  const config = readConfig({ DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: token });
  const server = createHostApp(config, f.db, { ...f.runtime, projectTaskResult: r => r }, routeDocument.id, async () => principal).app.listen(0, '127.0.0.1');
  const restoreAllGrants = () => setGrants(externalDb, principal.owner, [
    ...businessGrants(f.model),
    { resource: `${routeDocument.id}/source/SyntheticMap`, permission: 'read_source' },
  ]);
  try {
    await once(server, 'listening');
    const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

    const planBatchedAction = (originName: string, destName: string, mode = 'driving') => ({
      interface: { type: 'RoutePlanning', implementation: 'RouteObservation', action: 'planBatched' },
      input: { originName, destName, mode },
    });

    // Warm caches
    const warm = await callMcpTool(baseUrl, token, 'complete_with_action', {
      requestId: 'sec-warm-' + randomUUID(),
      action: planBatchedAction('W1', 'W2'),
      read: { function: 'readRouteObservation', resultParameter: 'observation', input: {} },
    });
    assert(!warm.isError, warm.content[0]?.text);

    // 1. Cross-process direct SQL revocation BEFORE complete_with_action -> immediate 403
    await externalDb.query(`DELETE FROM ${f.db.schema}.resource_grants WHERE subject=$1 AND permission='apply_action'`, [owner]);
    const beforeDenied = await callMcpTool(baseUrl, token, 'complete_with_action', {
      requestId: 'sec-before-' + randomUUID(),
      action: planBatchedAction('A', 'B'),
      read: { function: 'readRouteObservation', resultParameter: 'observation', input: {} },
    });
    assert.equal(beforeDenied.isError, true);
    assert.equal(beforeDenied.structuredContent?.status, 403);
    await restoreAllGrants();

    // 1b. Cross-process revocation of read_source AFTER entry check (during requireActive / before prior-receipt lookup)
    //     MUST reject BEFORE the external source handler ever runs!
    const preSourceAccess = await Access.load(f.db, principal, undefined, [routeDocument.id]);
    let sourceInvokedAfterRequireActive = false;
    hooks.duringSource = async () => { sourceInvokedAfterRequireActive = true; };
    const origQuery = f.db.query.bind(f.db);
    let revokedDuringRequireActive = false;
    f.db.query = (async (text: string, values?: unknown[], client?: any) => {
      const res = await origQuery(text, values, client);
      if (!revokedDuringRequireActive && /SELECT release FROM .*\.ontology\b/i.test(text)) {
        revokedDuringRequireActive = true;
        await externalDb.query(`DELETE FROM ${f.db.schema}.resource_grants WHERE subject=$1 AND permission='read_source'`, [owner]);
      }
      return res;
    }) as typeof f.db.query;
    try {
      await assert.rejects(
        f.runtime.actions.apply(preSourceAccess, f.model, 'PlanRouteBatched', { originName: 'Pre1', destName: 'Pre2', mode: 'driving' }, 'sec-during-require-active-' + randomUUID()),
        PermissionDenied,
      );
    } finally {
      f.db.query = origQuery;
      hooks.duringSource = undefined;
    }
    assert.equal(revokedDuringRequireActive, true, 'Expected requireActive() query to trigger revocation');
    assert.equal(sourceInvokedAfterRequireActive, false, 'External source handler must NEVER run when read_source is revoked during requireActive()');
    await restoreAllGrants();

    // Also test complete_with_action when read_source is revoked right before the prior-receipt lookup
    let sourceInvokedAfterLoad = false;
    hooks.duringSource = async () => { sourceInvokedAfterLoad = true; };
    let revokedBeforePrior = false;
    f.db.query = (async (text: string, values?: unknown[], client?: any) => {
      if (!revokedBeforePrior && /LEFT JOIN .*\.actions a\b/i.test(text)) {
        revokedBeforePrior = true;
        await externalDb.query(`DELETE FROM ${f.db.schema}.resource_grants WHERE subject=$1 AND permission='read_source'`, [owner]);
      }
      return origQuery(text, values, client);
    }) as typeof f.db.query;
    try {
      const preSourceMcp = await callMcpTool(baseUrl, token, 'complete_with_action', {
        requestId: 'sec-before-prior-' + randomUUID(),
        action: planBatchedAction('P1', 'P2'),
        read: { function: 'readRouteObservation', resultParameter: 'observation', input: {} },
      });
      assert.equal(preSourceMcp.isError, true);
      assert.equal(preSourceMcp.structuredContent?.status, 403);
    } finally {
      f.db.query = origQuery;
      hooks.duringSource = undefined;
    }
    assert.equal(revokedBeforePrior, true, 'Expected prior-receipt lookup to trigger revocation');
    assert.equal(sourceInvokedAfterLoad, false, 'External source handler must NEVER run when read_source is revoked before prior-receipt lookup');
    await restoreAllGrants();

    // 2. Cross-process revocation DURING external source Function -> rejected BEFORE commit (0 objects written)
    const duringSourceReqId = 'sec-during-src-' + randomUUID();
    hooks.duringSource = async () => {
      await externalDb.query(`DELETE FROM ${f.db.schema}.resource_grants WHERE subject=$1 AND permission='read_source'`, [owner]);
    };
    const srcDenied = await callMcpTool(baseUrl, token, 'complete_with_action', {
      requestId: duringSourceReqId,
      action: planBatchedAction('S1', 'S2'),
      read: { function: 'readRouteObservation', resultParameter: 'observation', input: {} },
    });
    hooks.duringSource = undefined;
    assert.equal(srcDenied.isError, true);
    assert.equal(srcDenied.structuredContent?.status, 403);
    assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.actions WHERE owner=$1 AND request_id=$2`, [owner, duringSourceReqId])).rowCount, 0);
    await restoreAllGrants();

    // 3. Cross-process revocation DURING commit write callback -> rolled back by pre-commit refresh (0 objects written)
    const duringWriteReqId = 'sec-during-write-' + randomUUID();
    hooks.duringWrite = async () => {
      await externalDb.query(`DELETE FROM ${f.db.schema}.resource_grants WHERE subject=$1 AND permission='apply_action'`, [owner]);
    };
    const writeDenied = await callMcpTool(baseUrl, token, 'complete_with_action', {
      requestId: duringWriteReqId,
      action: planBatchedAction('W3', 'W4'),
      read: { function: 'readRouteObservation', resultParameter: 'observation', input: {} },
    });
    hooks.duringWrite = undefined;
    assert.equal(writeDenied.isError, true);
    assert.equal(writeDenied.structuredContent?.status, 403);
    assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.actions WHERE owner=$1 AND request_id=$2`, [owner, duringWriteReqId])).rowCount, 0);
    await restoreAllGrants();

    // 4. Cross-process revocation (grant + object_policy) DURING post-commit read Function -> rejected before returning result
    hooks.duringRead = async () => {
      await externalDb.query(`DELETE FROM ${f.db.schema}.resource_grants WHERE subject=$1 AND permission='view_objects'`, [owner]);
    };
    const readGrantDenied = await callMcpTool(baseUrl, token, 'complete_with_action', {
      requestId: 'sec-during-read-' + randomUUID(),
      action: planBatchedAction('R1', 'R2'),
      read: { function: 'readRouteObservation', resultParameter: 'observation', input: {} },
    });
    hooks.duringRead = undefined;
    assert.equal(readGrantDenied.isError, true);
    assert.equal(readGrantDenied.structuredContent?.status, 403);
    await restoreAllGrants();

    hooks.duringRead = async () => {
      await externalDb.query(`INSERT INTO ${f.db.schema}.object_policies(ontology,type,policy) VALUES($1,'RouteObservation',$2)`, [
        routeDocument.id,
        objectPolicySchema.parse({ read: { all: [{ op: 'equals', property: 'mode', value: 'impossible' }] } }),
      ]);
    };
    const readPolicyDenied = await callMcpTool(baseUrl, token, 'complete_with_action', {
      requestId: 'sec-during-policy-' + randomUUID(),
      action: planBatchedAction('R3', 'R4'),
      read: { function: 'readRouteObservation', resultParameter: 'observation', input: {} },
    });
    hooks.duringRead = undefined;
    assert.equal(readPolicyDenied.isError, true);
    assert.equal(readPolicyDenied.structuredContent?.status, 403);
    await externalDb.query(`DELETE FROM ${f.db.schema}.object_policies WHERE ontology=$1`, [routeDocument.id]);

    // 4c. Cross-process revocation DURING appendTrace (after read Function) -> final verification runs AFTER trace write and rejects with 403!
    let revokedDuringTrace = false;
    f.db.query = (async (text: string, values?: unknown[], client?: any) => {
      const res = await origQuery(text, values, client);
      if (!revokedDuringTrace && /INSERT INTO .*\.execution_trace\b/i.test(text)) {
        revokedDuringTrace = true;
        await externalDb.query(`DELETE FROM ${f.db.schema}.resource_grants WHERE subject=$1 AND permission='view_objects'`, [owner]);
      }
      return res;
    }) as typeof f.db.query;
    try {
      const traceRevoked = await callMcpTool(baseUrl, token, 'complete_with_action', {
        requestId: 'sec-during-trace-' + randomUUID(),
        action: planBatchedAction('T1', 'T2'),
        read: { function: 'readRouteObservation', resultParameter: 'observation', input: {} },
      });
      assert.equal(traceRevoked.isError, true);
      assert.equal(traceRevoked.structuredContent?.status, 403);
    } finally {
      f.db.query = origQuery;
    }
    assert.equal(revokedDuringTrace, true, 'Expected execution_trace insert to trigger revocation');
    await restoreAllGrants();

    // 5. REPEATABLE READ same-tx deduplication: 3 refreshes -> 1 security_epoch query; in-tx mutation invalidates immediately; next tx re-checks
    const access = await Access.load(f.db, principal, undefined, [routeDocument.id]);
    const rrDedup = await captureSql(f.db, () => f.db.transaction(async client => {
      await f.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
      await access.refresh(client);
      await access.refresh(client);
      await access.refresh(client);
    }));
    assert.equal(rrDedup.sql.filter(s => s.includes('security_epoch')).length, 1, 'REPEATABLE READ tx without security writes should deduplicate refresh(client)');

    // Mutating resource_grants inside REPEATABLE READ invalidates same-tx dedup immediately
    await f.db.transaction(async client => {
      await f.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
      await access.refresh(client);
      assert.equal(access.canRead(f.model, 'RouteObservation'), true);
      await f.db.query(`DELETE FROM ${f.db.schema}.resource_grants WHERE subject=$1 AND permission='view_objects'`, [owner], client);
      await access.refresh(client);
      assert.equal(access.canRead(f.model, 'RouteObservation'), false, 'In-tx security write must invalidate REPEATABLE READ refresh dedup');
      await client.query('ROLLBACK');
      await client.query('BEGIN');
    });

    // Subsequent REPEATABLE READ tx (even reusing same PoolClient) MUST query security_epoch fresh
    const rrNext = await captureSql(f.db, () => f.db.transaction(async client => {
      await f.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
      await access.refresh(client);
    }));
    assert.equal(rrNext.sql.filter(s => s.includes('security_epoch')).length, 1, 'New REPEATABLE READ transaction must always re-check security_epoch');
    assert.equal(access.canRead(f.model, 'RouteObservation'), true);

    // 6. READ COMMITTED tx MUST NOT deduplicate across work: cross-process revocation committed mid-tx is observed immediately!
    await f.db.transaction(async client => {
      await access.refresh(client);
      assert.equal(access.canRead(f.model, 'RouteObservation'), true);
      await externalDb.query(`DELETE FROM ${f.db.schema}.resource_grants WHERE subject=$1 AND permission='view_objects'`, [owner]);
      await access.refresh(client);
      assert.equal(access.canRead(f.model, 'RouteObservation'), false, 'READ COMMITTED tx must immediately observe cross-process revocation');
    });
    await restoreAllGrants();
    await access.refresh();

    // 7. Explicit ROLLBACK + BEGIN inside db.transaction resets repeatableRead=false (back to READ COMMITTED),
    //    so subsequent refresh(client) immediately observes cross-process revocation instead of skipping.
    await f.db.transaction(async client => {
      await f.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
      const beforeReset = await captureSql(f.db, async () => {
        await access.refresh(client);
        await access.refresh(client);
      });
      assert.equal(beforeReset.sql.filter(s => s.includes('security_epoch')).length, 1);
      assert.equal(access.canRead(f.model, 'RouteObservation'), true);

      await f.db.query('ROLLBACK', [], client);
      await f.db.query('BEGIN', [], client);
      await externalDb.query(`DELETE FROM ${f.db.schema}.resource_grants WHERE subject=$1 AND permission='view_objects'`, [owner]);

      const firstAfterReset = await captureSql(f.db, () => access.refresh(client));
      assert(firstAfterReset.sql.filter(s => s.includes('security_epoch')).length >= 1, 'After ROLLBACK+BEGIN, refresh must query security_epoch');
      assert.equal(access.canRead(f.model, 'RouteObservation'), false, 'After ROLLBACK+BEGIN, cross-process revocation must be observed immediately');

      const secondAfterReset = await captureSql(f.db, () => access.refresh(client));
      assert.equal(secondAfterReset.sql.filter(s => s.includes('security_epoch')).length, 1, 'After ROLLBACK+BEGIN (READ COMMITTED), consecutive refreshes must not deduplicate');
    });
    await restoreAllGrants();
    await access.refresh();

    // 8. ROLLBACK TO SAVEPOINT invalidates securityVersion (observing rolled-back grant delete) while preserving REPEATABLE READ.
    await f.db.transaction(async client => {
      await f.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
      await access.refresh(client);
      assert.equal(access.canRead(f.model, 'RouteObservation'), true);
      await f.db.query('SAVEPOINT sp1', [], client);
      await f.db.query(`DELETE FROM ${f.db.schema}.resource_grants WHERE subject=$1 AND permission='view_objects'`, [owner], client);
      await access.refresh(client);
      assert.equal(access.canRead(f.model, 'RouteObservation'), false);
      await f.db.query('ROLLBACK TO SAVEPOINT sp1', [], client);
      const afterSavepoint = await captureSql(f.db, async () => {
        await access.refresh(client);
        await access.refresh(client);
      });
      assert.equal(afterSavepoint.sql.filter(s => s.includes('security_epoch')).length, 1, 'ROLLBACK TO SAVEPOINT must re-check once and keep REPEATABLE READ dedup afterwards');
      assert.equal(access.canRead(f.model, 'RouteObservation'), true);
    });

    // 9. Dynamic DO $$ block conservatively resets repeatableRead=false so refreshes after it always re-check.
    await f.db.transaction(async client => {
      await f.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
      await access.refresh(client);
      await f.db.query('DO $$ BEGIN PERFORM 1; END $$', [], client);
      const afterDo = await captureSql(f.db, async () => {
        await access.refresh(client);
        await access.refresh(client);
      });
      assert.equal(afterDo.sql.filter(s => s.includes('security_epoch')).length, 2, 'DO $$ block must reset repeatableRead=false');
    });

    // 10. Replacement publication committed DURING Access.load() in direct complete_with_action
    //     MUST reject with 409 BEFORE the external source Function ever runs!
    const externalMetadata = new Metadata(externalDb, routeDocument.id);
    const externalPublisher = await Access.load(externalDb, { owner: 'publisher', scopes: [] });
    let sourceInvokedAfterPublish = false;
    hooks.duringSource = async () => { sourceInvokedAfterPublish = true; };
    let publishedDuringAccessLoad = false;
    f.db.query = (async (text: string, values?: unknown[], client?: any) => {
      const res = await origQuery(text, values, client);
      if (!publishedDuringAccessLoad && /^SELECT epoch::text AS epoch FROM /.test(text)) {
        publishedDuringAccessLoad = true;
        await externalMetadata.publish({ ...routeDocument, version: '2' }, f.runtime, externalPublisher);
      }
      return res;
    }) as typeof f.db.query;
    try {
      const stalePubRes = await callMcpTool(baseUrl, token, 'complete_with_action', {
        requestId: 'sec-stale-pub-' + randomUUID(),
        action: planBatchedAction('Pub1', 'Pub2'),
        read: { function: 'readRouteObservation', resultParameter: 'observation', input: {} },
      });
      assert.equal(stalePubRes.isError, true);
      assert.equal(stalePubRes.structuredContent?.status, 409);
    } finally {
      f.db.query = origQuery;
      hooks.duringSource = undefined;
    }
    assert.equal(publishedDuringAccessLoad, true, 'Expected Access.load epoch check to trigger replacement publish');
    assert.equal(sourceInvokedAfterPublish, false, 'External source handler must NEVER run after a replacement publication');
  } finally {
    await new Promise<void>(resolve => server.close(() => resolve()));
    await externalDb.close();
    await f.close();
  }
});

test('recordObjectEdits preserves undefined optional-field clears on undo across subsequent user_wins ingestBatch', async () => {
  const f = await setupFixture();
  try {
    const graph = new Objects(f.db, f.model, f.access);
    const ref: ObjectRef = { type: 'QueryPoint', id: 'pt-clear-override' };

    // 1. Source ingests QueryPoint without optional label
    await graph.ingestBatch(
      [{ ref, properties: { id: ref.id, name: 'Source V1' } }],
      'source-a',
      '2026-01-01T00:00:00.000Z',
    );
    const initial = await graph.read(ref);
    assert.equal(initial.properties.label, undefined);

    // 2. User Action sets optional label -> recorded in object_edits.overrides
    const editReqId = 'set-label-' + randomUUID();
    await f.runtime.actions.apply(
      f.access,
      f.model,
      'SetPointLabel',
      { point: ref, revision: initial.revision, label: 'user-added' },
      editReqId,
    );
    assert.equal((await graph.read(ref)).properties.label, 'user-added');

    // 3. Undo Action clears optional label via { label: undefined } -> must write {"at": "..."} override without "value" key
    await f.runtime.actions.undo(f.access, f.model, editReqId, 'undo-' + editReqId);
    assert.equal((await graph.read(ref)).properties.label, undefined);
    const editRow = (await f.db.query<{ overrides: Record<string, Record<string, unknown>> }>(
      `SELECT overrides FROM ${f.db.schema}.object_edits WHERE projection=$1 AND owner=$2 AND type=$3 AND id=$4`,
      [f.model.projection, owner, ref.type, ref.id],
    )).rows[0];
    assert(editRow, 'Expected object_edits row after undo');
    assert.equal(typeof editRow.overrides.label?.at, 'string', 'Cleared optional field must keep an override timestamp');
    assert.equal(Object.hasOwn(editRow.overrides.label!, 'value'), false, 'Cleared optional field override must not retain stale value');

    // 4. Subsequent user_wins source ingest without label MUST NOT resurrect stale "user-added"
    await graph.ingestBatch(
      [{ ref, properties: { id: ref.id, name: 'Source V2' } }],
      'source-a',
      '2026-01-02T00:00:00.000Z',
    );
    const afterV2 = await graph.read(ref);
    assert.equal(afterV2.properties.name, 'Source V2');
    assert.equal(afterV2.properties.label, undefined, 'user_wins ingestBatch must not resurrect undone optional label');

    // 5. Subsequent user_wins source ingest WITH a source label MUST also respect the user clear override
    await graph.ingestBatch(
      [{ ref, properties: { id: ref.id, name: 'Source V3', label: 'source-label' } }],
      'source-a',
      '2026-01-03T00:00:00.000Z',
    );
    const afterV3 = await graph.read(ref);
    assert.equal(afterV3.properties.name, 'Source V3');
    assert.equal(afterV3.properties.label, undefined, 'user_wins clear override must override incoming source label');
  } finally {
    await f.close();
  }
});
