import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createWorker } from '../apps/worker/start.js';
import { Worker } from '../apps/worker/worker.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { OntologyAgent, type AgentDriver } from '../packages/runtime/agent.js';
import {
  configuredMdnAgentsSessionBridge,
  createMdnAgentsSessionBridgeDriver,
  deriveFoundryWakeIdempotencyKey,
  deriveMdnAgentsWakeEventId,
  FOUNDRY_CHANGE_WAKE_SCHEMA_VERSION,
  FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE,
  FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
  FOUNDRY_SOURCE_SYSTEM,
  isFoundryChangeWakeTask,
  MdnAgentsSessionBridge,
  parseFoundryChangeWakeTask,
  PermanentDeliveryError,
  resolveMdnAgentsSessionId,
  type ChangeWakeDeliveryReceipt,
  type MdnAgentsSendSessionEventsRequest,
  type MdnAgentsSessionEventResponse,
} from '../packages/runtime/agents-session-bridge.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { ChangeSubscriptions } from '../packages/runtime/change-subscriptions.js';
import { Database } from '../packages/runtime/database.js';
import { MachineryExecution } from '../packages/runtime/machinery-execution.js';
import { MachineryWatchPlanner } from '../packages/runtime/machinery-watch.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Tasks, type Task } from '../packages/runtime/tasks.js';
import { principal } from './platform-fixture.js';

interface RecordedRequest {
  method: string;
  path: string;
  headers: Record<string, string | string[] | undefined>;
  body: unknown;
}

interface MockSessionState {
  status: 'idle' | 'terminated' | 'failed';
  events: Array<MdnAgentsSessionEventResponse & { payload: unknown }>;
  eventsById: Map<string, MdnAgentsSessionEventResponse & { payload: unknown }>;
  loopAdvanceCount: number;
}

type ScriptedResponse =
  | { kind: 'http'; status: number; body: unknown; headers?: Record<string, string> }
  | { kind: 'commit_then_fail'; status: number; body: unknown; terminateAfterCommit?: boolean };

async function startMockMdnAgentsServer(options: {
  expectedToken?: string;
  expectedTenantId?: string;
} = {}) {
  const sessions = new Map<string, MockSessionState>();
  const requests: RecordedRequest[] = [];
  const scriptedResponses: ScriptedResponse[] = [];
  let sessionCreationCalls = 0;

  const addSession = (sessionId: string, status: MockSessionState['status'] = 'idle') => {
    sessions.set(sessionId.toLowerCase(), {
      status,
      events: [],
      eventsById: new Map(),
      loopAdvanceCount: 0,
    });
  };

  const readJson = (req: IncomingMessage): Promise<unknown> => new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on('data', chunk => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
    req.on('end', () => {
      const text = Buffer.concat(chunks).toString('utf8');
      if (!text.trim()) return resolve(undefined);
      try { resolve(JSON.parse(text)); } catch (error) { reject(error); }
    });
    req.on('error', reject);
  });

  const sendJson = (res: ServerResponse, status: number, body: unknown, extraHeaders?: Record<string, string>) => {
    res.writeHead(status, { 'content-type': 'application/json', ...extraHeaders });
    res.end(JSON.stringify(body));
  };

  const server = createServer(async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const body = await readJson(req).catch(() => undefined);
    requests.push({
      method: req.method ?? 'GET',
      path: url.pathname,
      headers: { ...req.headers },
      body,
    });

    if (req.method === 'POST' && (url.pathname === '/api/sessions' || url.pathname.startsWith('/api/workflows'))) {
      sessionCreationCalls++;
      return sendJson(res, 500, { error: 'unexpected session or workflow creation' });
    }

    const match = /^\/api\/sessions\/([0-9a-fA-F-]{36})\/events$/.exec(url.pathname);
    if (req.method !== 'POST' || !match) {
      return sendJson(res, 404, { error: 'route not found' });
    }

    if (options.expectedToken && req.headers.authorization !== `Bearer ${options.expectedToken}`) {
      return sendJson(res, 401, { error: 'unauthorized bearer token' });
    }
    if (options.expectedTenantId && req.headers['x-mdn-agents-tenant-id'] !== options.expectedTenantId) {
      return sendJson(res, 403, { error: 'tenant header mismatch' });
    }

    const sessionId = match[1]!.toLowerCase();
    const scripted = scriptedResponses.shift();
    if (scripted?.kind === 'http') {
      return sendJson(res, scripted.status, scripted.body, scripted.headers);
    }

    const session = sessions.get(sessionId);
    if (!session) {
      return sendJson(res, 404, { error: 'session not found' });
    }

    const reqBody = body as MdnAgentsSendSessionEventsRequest | undefined;
    if (!reqBody || !Array.isArray(reqBody.events) || reqBody.events.length === 0) {
      return sendJson(res, 400, { error: 'events array is required' });
    }
    const headerKey = typeof req.headers['idempotency-key'] === 'string' ? req.headers['idempotency-key'] : undefined;
    if (headerKey && reqBody.events.length === 1 && headerKey !== reqBody.events[0]!.idempotency_key) {
      return sendJson(res, 400, { error: 'Idempotency-Key header does not match event idempotency_key' });
    }

    const persisted: MdnAgentsSessionEventResponse[] = [];
    let addedNew = false;

    for (const incoming of reqBody.events) {
      if (
        incoming.type !== FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE
        && incoming.type !== FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE
      ) {
        return sendJson(res, 400, { error: `unsupported session event type ${incoming.type}` });
      }
      const expectedKey = deriveFoundryWakeIdempotencyKey({
        subscription: incoming.payload.subscription,
        commits: incoming.payload.commits,
        requestId: incoming.payload.request_id,
      });
      if (incoming.idempotency_key !== expectedKey) {
        return sendJson(res, 400, { error: 'idempotency_key does not match wake payload identity' });
      }
      const eventId = deriveMdnAgentsWakeEventId(sessionId, expectedKey);
      const existing = session.eventsById.get(eventId);
      if (existing) {
        // Mirror MDN-Agents validate_idempotent_event_identity strictly.
        if (
          existing.event_type !== incoming.type
          || JSON.stringify(existing.payload) !== JSON.stringify(incoming.payload)
        ) {
          return sendJson(res, 400, { error: 'idempotent session event identity collision' });
        }
        persisted.push({
          id: existing.id,
          session_id: existing.session_id,
          seq: existing.seq,
          event_type: existing.event_type,
          payload: existing.payload,
          created_at: existing.created_at,
        });
        continue;
      }
      if (session.status === 'terminated' || session.status === 'failed') {
        return sendJson(res, 409, { error: 'session is terminal and cannot accept new Foundry change wakes' });
      }
      const created: MdnAgentsSessionEventResponse & { payload: unknown } = {
        id: eventId,
        session_id: sessionId,
        seq: session.events.length + 1,
        event_type: incoming.type,
        payload: incoming.payload,
        created_at: new Date().toISOString(),
      };
      session.events.push(created);
      session.eventsById.set(eventId, created);
      persisted.push(created);
      addedNew = true;
    }

    if (addedNew) {
      session.loopAdvanceCount++;
    }
    if (scripted?.kind === 'commit_then_fail') {
      if (scripted.terminateAfterCommit) {
        session.status = 'terminated';
      }
      return sendJson(res, scripted.status, scripted.body);
    }
    return sendJson(res, 200, persisted);
  });

  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;
  const baseUrl = `http://127.0.0.1:${port}`;
  const close = () => new Promise<void>((resolve, reject) => server.close(err => err ? reject(err) : resolve()));
  return {
    baseUrl,
    sessions,
    requests,
    scriptedResponses,
    addSession,
    get sessionCreationCalls() { return sessionCreationCalls; },
    close,
  };
}

function makeBridgeOntology(): OntologyDocument {
  const doc: OntologyDocument = {
    id: 'BridgeOntology',
    version: '1',
    interfaceTypes: [],
    objectTypes: [
      {
        apiName: 'Order',
        displayName: 'Order',
        description: 'Tracked business order',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          status: { description: 'Lifecycle state', schema: { type: 'string', enum: ['open', 'approved', 'closed'] }, required: true },
          location: { description: 'Current location', schema: { type: 'object', format: 'eigos-geopoint' }, required: false },
        },
        interfaces: {},
      },
      {
        apiName: 'Shipment',
        displayName: 'Shipment',
        description: 'Tracked shipment',
        primaryKey: 'id',
        titleProperty: 'code',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          code: { description: 'Code', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
    ],
    linkTypes: [],
    actionTypes: [
      {
        apiName: 'ApproveOrder',
        description: 'Approve an open order',
        parameters: {
          type: 'object',
          properties: {
            order: {
              type: 'object',
              properties: { type: { const: 'Order' }, id: { type: 'string' } },
              required: ['type', 'id'],
              additionalProperties: false,
            },
            expectedRevision: { type: 'integer', minimum: 1 },
          },
          required: ['order', 'expectedRevision'],
          additionalProperties: false,
        },
        objectParameters: { order: 'Order' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'order' },
            expectedRevision: { parameter: 'expectedRevision' },
            properties: { status: { literal: 'approved' } },
          },
        ],
        result: { type: 'Order', id: { parameter: 'order', path: ['id'] } },
      },
    ],
    functionTypes: [],
    dataSources: [],
  };
  addProcessLogs(doc, [{ type: 'Order', property: 'status' }]);
  const logType = doc.objectTypes.find(item => item.apiName === 'OrderStatusLog')!;
  logType.machinery = {
    states: [{ name: 'open' }, { name: 'approved' }, { name: 'closed' }],
    transitions: [
      {
        from: 'open',
        to: 'approved',
        action: 'ApproveOrder',
        execution: { subject: 'order' },
      },
    ],
  };
  return doc;
}

async function createBridgeDb() {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.ok(url, 'EIGOS_TEST_DATABASE_URL must be set');
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');
  const schema = 'eigos_bridge_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema);
  await db.initialize();
  const doc = makeBridgeOntology();
  const metadata = new Metadata(db, doc.id);
  const capabilities = assembleRuntime(db, [], new Map(), new Map());
  await setGrants(db, principal.owner, [{ resource: doc.id, permission: 'manage_definition' }]);
  const model = await metadata.publish(doc, capabilities, await Access.load(db, principal));
  await setGrants(db, principal.owner, businessGrants(model, true));
  const access = await Access.load(db, principal);
  const close = async () => {
    try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); } finally { await db.close(); }
  };
  return { db, doc, metadata, capabilities, model, access, close };
}

async function makeTasksImmediatelyAvailable(db: Database) {
  await db.query(`UPDATE ${db.schema}.tasks SET available_at = now() - interval '1 second' WHERE state = 'submitted'`);
}

test('Bridge contract unit: session routing, deterministic idempotency & Rust parity, wake parsing, and env config', async () => {
  const sessionA = '11111111-2222-4333-8444-555555555555';
  const sessionB = 'aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee';

  // 1. Session routing rules.
  assert.equal(await resolveMdnAgentsSessionId(sessionA.toUpperCase()), sessionA);
  assert.equal(await resolveMdnAgentsSessionId(`mdn-agents:session:${sessionA.toUpperCase()}`), sessionA);
  assert.equal(
    await resolveMdnAgentsSessionId('conv-mapped', { sessionMap: { 'conv-mapped': sessionB.toUpperCase() } }),
    sessionB,
  );
  assert.equal(
    await resolveMdnAgentsSessionId('conv-dynamic', {
      resolveSessionId: async id => (id === 'conv-dynamic' ? sessionB : undefined),
    }),
    sessionB,
  );
  await assert.rejects(
    resolveMdnAgentsSessionId(sessionA, { allowDirectUuid: false }),
    error => error instanceof PermanentDeliveryError && error.code === 'unroutable_conversation',
  );
  await assert.rejects(
    resolveMdnAgentsSessionId('not-a-uuid'),
    error => error instanceof PermanentDeliveryError && error.code === 'unroutable_conversation',
  );
  await assert.rejects(
    resolveMdnAgentsSessionId('mdn-agents:session:bad-id'),
    error => error instanceof PermanentDeliveryError && error.code === 'unroutable_conversation',
  );
  await assert.rejects(
    resolveMdnAgentsSessionId(null),
    error => error instanceof PermanentDeliveryError && error.code === 'unroutable_conversation',
  );

  // 2. Deterministic idempotency key & exact byte-for-byte parity with mandoforge::deterministic_record_id.
  const subId = '99999999-8888-4777-8666-555555555555';
  const key1 = deriveFoundryWakeIdempotencyKey({
    subscription: subId.toUpperCase(),
    commits: { after: '10', through: '15' },
    requestId: `subscription:${subId}:10`,
  });
  const key2 = deriveFoundryWakeIdempotencyKey({
    subscription: subId,
    commits: { after: '10', through: '15' },
    requestId: `subscription:${subId}:10`,
  });
  assert.equal(key1, key2);
  assert.match(key1, /^foundry-wake:v1:[0-9a-f]{64}$/);
  assert.notEqual(
    key1,
    deriveFoundryWakeIdempotencyKey({
      subscription: subId,
      commits: { after: '10', through: '16' },
      requestId: `subscription:${subId}:10`,
    }),
  );
  assert.notEqual(
    key1,
    deriveFoundryWakeIdempotencyKey({
      subscription: subId,
      commits: { after: '10', through: '15' },
      requestId: `subscription:${subId}:11`,
    }),
  );

  // Independent reference calculation of mandoforge/crates/mdn-agents-api/src/main.rs::deterministic_record_id.
  const eventId = deriveMdnAgentsWakeEventId(sessionA, key1);
  const sessionBytes = Buffer.from(sessionA.replaceAll('-', ''), 'hex');
  const refDigest = createHash('sha256')
    .update('mdn-agents-durable-record-v1', 'utf8')
    .update(sessionBytes)
    .update('foundry-change-wake', 'utf8')
    .update(Buffer.from([0]))
    .update(key1, 'utf8')
    .digest();
  const refBytes = Uint8Array.from(refDigest.subarray(0, 16));
  refBytes[6] = (refBytes[6]! & 0x0f) | 0x40;
  refBytes[8] = (refBytes[8]! & 0x3f) | 0x80;
  const refHex = Buffer.from(refBytes).toString('hex');
  const expectedUuid = `${refHex.slice(0, 8)}-${refHex.slice(8, 12)}-${refHex.slice(12, 16)}-${refHex.slice(16, 20)}-${refHex.slice(20, 32)}`;
  assert.equal(eventId, expectedUuid);
  assert.equal(eventId[14], '4');
  assert.ok(['8', '9', 'a', 'b'].includes(eventId[19]!));

  // 3. Parsing non-wake vs malformed vs valid wakes.
  const baseTask = (overrides: Partial<Task> = {}): Task => ({
    id: randomUUID(),
    owner: principal.owner,
    request_id: 'user-req-1',
    input: { requestId: 'user-req-1', message: 'Summarize open orders' },
    release: 'rel-1',
    scopes: [...principal.scopes],
    state: 'working',
    token: randomUUID(),
    result: null,
    error: null,
    created_at: new Date(),
    updated_at: new Date(),
    conversation_id: sessionA,
    ...overrides,
  });
  assert.equal(isFoundryChangeWakeTask(baseTask()), false);
  assert.equal(parseFoundryChangeWakeTask(baseTask()), null);
  assert.equal(
    isFoundryChangeWakeTask(baseTask({
      request_id: `subscription:${subId}:10`,
      input: {
        requestId: `subscription:${subId}:10`,
        message: 'x',
        actionInvocation: { action: { action: 'ApproveOrder', input: {} } },
      },
    })),
    false,
  );
  assert.throws(
    () => parseFoundryChangeWakeTask(baseTask({
      request_id: `subscription:${subId}:10`,
      input: { requestId: `subscription:${subId}:10`, message: 'not json' },
    })),
    error => error instanceof PermanentDeliveryError && error.code === 'invalid_wake_payload',
  );

  // 4. Env configuration precedence (`FOUNDRY_*` > `MDN_FOUNDRY_*` > `EIGOS_*`).
  assert.equal(configuredMdnAgentsSessionBridge({}), undefined);
  const envBridge = configuredMdnAgentsSessionBridge({
    EIGOS_AGENTS_API_URL: 'http://127.0.0.1:9991',
    FOUNDRY_AGENTS_API_URL: 'http://127.0.0.1:9992/',
    FOUNDRY_AGENTS_TENANT_ID: sessionB,
    FOUNDRY_AGENTS_SESSION_MAP: JSON.stringify({ 'alias-1': sessionA }),
    FOUNDRY_AGENTS_ALLOW_DIRECT_UUID: 'false',
  });
  assert.ok(envBridge instanceof MdnAgentsSessionBridge);
});

test('E2E: Foundry ChangeSubscriptions (ontology_changes + geofence + machinery_replanned) -> Tasks -> MdnAgentsSessionBridge -> same MDN-Agents Session', async () => {
  const f = await createBridgeDb();
  const mock = await startMockMdnAgentsServer({
    expectedToken: 'bridge-secret-token',
    expectedTenantId: '22222222-3333-4444-8555-666666666666',
  });
  try {
    const graph = new Objects(f.db, f.model, f.access);
    const tasks = new Tasks(f.db, f.metadata);
    const planner = new MachineryWatchPlanner(f.db, f.metadata, new MachineryExecution(f.db, f.capabilities.actions));
    const subs = new ChangeSubscriptions(f.db, tasks, planner, f.metadata);

    const sessionDirect = randomUUID();
    const sessionMapped = randomUUID();
    const sessionMachinery = randomUUID();
    mock.addSession(sessionDirect);
    mock.addSession(sessionMapped);
    mock.addSession(sessionMachinery);

    const bridge = new MdnAgentsSessionBridge({
      baseUrl: mock.baseUrl,
      authToken: 'bridge-secret-token',
      tenantId: '22222222-3333-4444-8555-666666666666',
      subject: 'foundry-change-bridge',
      sessionMap: { 'conv-geofence-alias': sessionMapped },
      db: f.db,
      initialRetryDelayMs: 10,
      maxRetryDelayMs: 50,
    });
    const worker = new Worker(tasks, bridge);

    // 1. Seed order outside geofence before subscribing.
    await graph.create({ type: 'Order', id: 'ord-1' }, {
      id: 'ord-1',
      title: 'Order 1',
      status: 'open',
      location: { lat: 31.3000, lng: 121.4737, crs: 'GCJ-02' },
    });

    const subType = await subs.subscribe(f.access, f.model, {
      requestId: 'sub-order-types',
      conversationId: sessionDirect,
      types: ['Order'],
    });
    const subGeo = await subs.subscribe(f.access, f.model, {
      requestId: 'sub-order-geo',
      conversationId: 'conv-geofence-alias',
      geofence: {
        type: 'Order',
        property: 'location',
        trigger: 'enter',
        region: { op: 'withinDistanceMeters', crs: 'GCJ-02', lat: 31.2304, lng: 121.4737, meters: 1000 },
      },
    });
    const subMachinery = await subs.watchMachinery(f.access, f.model, {
      requestId: 'watch-order-1',
      conversationId: `mdn-agents:session:${sessionMachinery}`,
      object: { type: 'Order', id: 'ord-1' },
    });

    // 2. Edit order: enters geofence AND changes status open -> approved (replans machinery!).
    const current = await graph.read({ type: 'Order', id: 'ord-1' });
    await graph.edit({ type: 'Order', id: 'ord-1' }, current.revision, {
      status: 'approved',
      location: { lat: 31.2310, lng: 121.4740, crs: 'GCJ-02' },
    });

    // Scan all 3 due subscriptions.
    assert.equal(await subs.scanOne(true), true);
    assert.equal(await subs.scanOne(true), true);
    assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    // Deliver all 3 wake tasks through Worker + MdnAgentsSessionBridge.
    let deliveredCount = 0;
    while (await worker.runOne()) deliveredCount++;
    assert.equal(deliveredCount, 3);
    assert.equal(mock.sessionCreationCalls, 0, 'Bridge must never create a new session or workflow');

    // Verify direct UUID ontology_changes wake.
    const directSession = mock.sessions.get(sessionDirect)!;
    assert.equal(directSession.events.length, 1);
    assert.equal(directSession.loopAdvanceCount, 1);
    assert.equal(directSession.events[0]!.event_type, FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE);
    const directPayload = directSession.events[0]!.payload as Record<string, unknown>;
    assert.equal(directPayload.schema_version, FOUNDRY_CHANGE_WAKE_SCHEMA_VERSION);
    assert.equal(directPayload.source_system, FOUNDRY_SOURCE_SYSTEM);
    assert.equal(directPayload.event, 'ontology_changes');
    assert.equal(directPayload.subscription, subType.id);
    assert.deepEqual(directPayload.types, ['Order']);
    assert.deepEqual(directPayload.links, []);
    assert.equal(typeof directPayload.summary, 'string');
    assert.ok((directPayload.summary as string).includes('Order'));

    // Verify mapped conversationId geofence ontology_changes wake.
    const mappedSession = mock.sessions.get(sessionMapped)!;
    assert.equal(mappedSession.events.length, 1);
    assert.equal(mappedSession.loopAdvanceCount, 1);
    assert.equal(mappedSession.events[0]!.event_type, FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE);
    const mappedPayload = mappedSession.events[0]!.payload as Record<string, unknown>;
    assert.equal(mappedPayload.subscription, subGeo.id);
    assert.equal(mappedPayload.conversation_id, 'conv-geofence-alias');
    assert.deepEqual(mappedPayload.geofence_transitions, [
      { object: { type: 'Order', id: 'ord-1' }, transition: 'enter' },
    ]);

    // Verify machinery_replanned wake via `mdn-agents:session:<uuid>` prefix.
    const machinerySession = mock.sessions.get(sessionMachinery)!;
    assert.equal(machinerySession.events.length, 1);
    assert.equal(machinerySession.loopAdvanceCount, 1);
    assert.equal(machinerySession.events[0]!.event_type, FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE);
    const machineryPayload = machinerySession.events[0]!.payload as Record<string, unknown>;
    assert.equal(machineryPayload.subscription, subMachinery.id);
    assert.deepEqual(machineryPayload.object, { type: 'Order', id: 'ord-1' });
    assert.equal(machineryPayload.release, f.model.release);
    assert.ok((machineryPayload.summary as string).includes('Order/ord-1'));

    // Verify all 3 Foundry tasks are completed with structured receipts & matching deterministic event IDs.
    const taskRows = (await f.db.query<{ id: string; state: string; result: ChangeWakeDeliveryReceipt; error: string | null }>(
      `SELECT id, state, result, error FROM ${f.db.schema}.tasks WHERE owner=$1 ORDER BY created_at ASC`,
      [principal.owner],
    )).rows;
    assert.equal(taskRows.length, 3);
    for (const row of taskRows) {
      assert.equal(row.state, 'completed');
      assert.equal(row.error, null);
      assert.equal(row.result.delivered, true);
      assert.equal(row.result.deliveries.length, 1);
      assert.equal(row.result.deliveries[0]!.remoteEventId, row.result.deliveries[0]!.deterministicEventId);
    }

    // Verify request headers carried auth, tenant, subject, and Idempotency-Key.
    assert.equal(mock.requests.length, 3);
    for (const req of mock.requests) {
      assert.equal(req.headers.authorization, 'Bearer bridge-secret-token');
      assert.equal(req.headers['x-mdn-agents-tenant-id'], '22222222-3333-4444-8555-666666666666');
      assert.equal(req.headers['x-mdn-agents-subject'], 'foundry-change-bridge');
      assert.match(String(req.headers['idempotency-key']), /^foundry-wake:v1:[0-9a-f]{64}$/);
    }
  } finally {
    await mock.close();
    await f.close();
  }
});

test('E2E reliability: transient 503/429 retry, post-commit crash & worker restart duplicate delivery produce identical idempotency key and wake session ONCE', async () => {
  const f = await createBridgeDb();
  const mock = await startMockMdnAgentsServer();
  try {
    const graph = new Objects(f.db, f.model, f.access);
    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata);

    const sessionId = randomUUID();
    mock.addSession(sessionId);

    const sub = await subs.subscribe(f.access, f.model, {
      requestId: 'sub-retry-test',
      conversationId: sessionId,
      types: ['Order'],
    });

    // --- Part A: Transient 503 + 429 -> succeeds on 3rd attempt with identical idempotency key ---
    await graph.create({ type: 'Order', id: 'ord-retry-1' }, { id: 'ord-retry-1', title: 'Retry 1', status: 'open' });
    assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    mock.scriptedResponses.push(
      { kind: 'http', status: 503, body: { error: 'upstream overloaded' }, headers: { 'retry-after': '0' } },
      { kind: 'http', status: 429, body: { error: 'rate limited' }, headers: { 'retry-after': '0' } },
    );

    const bridge1 = new MdnAgentsSessionBridge({
      baseUrl: mock.baseUrl,
      db: f.db,
      initialRetryDelayMs: 10,
      maxRetryDelayMs: 25,
    });
    const worker1 = new Worker(tasks, bridge1);

    // Attempt 1 -> HTTP 503 -> postponed back to submitted (NOT failed).
    assert.equal(await worker1.runOne(), true);
    const after503 = (await f.db.query<{ id: string; state: string; attempts: number; error: string | null }>(
      `SELECT id, state, attempts, error FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2`,
      [principal.owner, sessionId],
    )).rows[0]!;
    assert.equal(after503.state, 'submitted');
    assert.equal(after503.attempts, 1);
    assert.equal(after503.error, null);
    assert.equal(mock.sessions.get(sessionId)!.events.length, 0);

    // Attempt 2 -> HTTP 429 -> postponed again.
    await delay(25);
    assert.equal(await worker1.runOne(), true);
    const after429 = (await f.db.query<{ state: string; attempts: number }>(
      `SELECT state, attempts FROM ${f.db.schema}.tasks WHERE id=$1`,
      [after503.id],
    )).rows[0]!;
    assert.equal(after429.state, 'submitted');
    assert.equal(after429.attempts, 2);

    // Attempt 3 (from a brand-new restarted Worker + Bridge instance!) -> HTTP 200 OK.
    await delay(25);
    const bridge2 = new MdnAgentsSessionBridge({
      baseUrl: mock.baseUrl,
      db: f.db,
      initialRetryDelayMs: 10,
      maxRetryDelayMs: 25,
    });
    const worker2 = new Worker(tasks, bridge2);
    assert.equal(await worker2.runOne(), true);

    const completedTask = (await f.db.query<{ state: string; attempts: number; result: ChangeWakeDeliveryReceipt }>(
      `SELECT state, attempts, result FROM ${f.db.schema}.tasks WHERE id=$1`,
      [after503.id],
    )).rows[0]!;
    assert.equal(completedTask.state, 'completed');
    assert.equal(completedTask.attempts, 3);
    assert.equal(mock.requests.length, 3);
    assert.equal(mock.sessionCreationCalls, 0);

    // All 3 HTTP attempts MUST carry the EXACT SAME idempotency key and payload to the EXACT SAME session.
    const keys = mock.requests.map(req => req.headers['idempotency-key']);
    assert.equal(keys[0], keys[1]);
    assert.equal(keys[1], keys[2]);
    assert.deepEqual(mock.requests[0]!.body, mock.requests[1]!.body);
    assert.deepEqual(mock.requests[1]!.body, mock.requests[2]!.body);
    assert.equal(mock.sessions.get(sessionId)!.events.length, 1);
    assert.equal(mock.sessions.get(sessionId)!.loopAdvanceCount, 1);

    // --- Part B: Crash AFTER MDN-Agents persisted event (and even after session terminated) -> replay deduplicates cleanly ---
    await graph.create({ type: 'Order', id: 'ord-retry-2' }, { id: 'ord-retry-2', title: 'Retry 2', status: 'open' });
    assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    // Server commits event #2, advances session once, terminates session, then drops response with 502!
    mock.scriptedResponses.push({
      kind: 'commit_then_fail',
      status: 502,
      body: { error: 'gateway dropped response after commit' },
      terminateAfterCommit: true,
    });

    assert.equal(await worker2.runOne(), true);
    const sessionState = mock.sessions.get(sessionId)!;
    assert.equal(sessionState.events.length, 2, 'Event #2 was committed before 502');
    assert.equal(sessionState.loopAdvanceCount, 2, 'Session advanced once for event #2');
    assert.equal(sessionState.status, 'terminated');

    // Simulate hard crash / lease expiry recovery by a fresh Worker 3 after restart!
    const retryTaskRow = (await f.db.query<{ id: string }>(
      `SELECT id FROM ${f.db.schema}.tasks WHERE owner=$1 AND state='submitted' ORDER BY created_at DESC LIMIT 1`,
      [principal.owner],
    )).rows[0]!;
    await f.db.query(
      `UPDATE ${f.db.schema}.tasks SET state='working', token=$2, lease_until=now() - interval '2 seconds' WHERE id=$1`,
      [retryTaskRow.id, randomUUID()],
    );

    const worker3 = new Worker(
      tasks,
      new MdnAgentsSessionBridge({ baseUrl: mock.baseUrl, db: f.db, initialRetryDelayMs: 10 }),
    );
    assert.equal(await worker3.runOne(), true);

    const recovered = (await f.db.query<{ state: string; result: ChangeWakeDeliveryReceipt }>(
      `SELECT state, result FROM ${f.db.schema}.tasks WHERE id=$1`,
      [retryTaskRow.id],
    )).rows[0]!;
    assert.equal(recovered.state, 'completed');
    assert.equal(sessionState.events.length, 2, 'Duplicate replay must NOT insert a 3rd event');
    assert.equal(sessionState.loopAdvanceCount, 2, 'Duplicate replay must NOT double-advance the session');
    assert.equal(recovered.result.deliveries[0]!.remoteEventSeq, 2);
    assert.equal(recovered.result.deliveries[0]!.remoteEventId, sessionState.events[1]!.id);
    assert.equal(mock.requests[3]!.headers['idempotency-key'], mock.requests[4]!.headers['idempotency-key']);
    assert.equal(mock.requests[4]!.path, `/api/sessions/${sessionId}/events`);
    assert.equal(mock.sessionCreationCalls, 0);
    assert.equal(sub.id, recovered.result.deliveries[0]!.subscription);
  } finally {
    await mock.close();
    await f.close();
  }
});

test('E2E: coalesced multi-wake batch within batchWindowMs delivers each wake with its own task_inbox_events request_id and idempotency_key', async () => {
  const f = await createBridgeDb();
  const mock = await startMockMdnAgentsServer();
  try {
    const graph = new Objects(f.db, f.model, f.access);
    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata);

    const sessionId = randomUUID();
    mock.addSession(sessionId);

    const subOrders = await subs.subscribe(f.access, f.model, {
      requestId: 'sub-batch-orders',
      conversationId: sessionId,
      types: ['Order'],
    });
    const subShipments = await subs.subscribe(f.access, f.model, {
      requestId: 'sub-batch-shipments',
      conversationId: sessionId,
      types: ['Shipment'],
    });

    await graph.create({ type: 'Order', id: 'ord-b1' }, { id: 'ord-b1', title: 'B1', status: 'open' });
    await graph.create({ type: 'Shipment', id: 'ship-b1' }, { id: 'ship-b1', code: 'SH-1' });

    // Both scans submit within Tasks' 2000ms conversation batch window -> coalesced into 1 task row!
    assert.equal(await subs.scanOne(true), true);
    assert.equal(await subs.scanOne(true), true);

    const queuedTasks = (await f.db.query<{ id: string; message_count: number }>(
      `SELECT id, message_count FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2`,
      [principal.owner, sessionId],
    )).rows;
    assert.equal(queuedTasks.length, 1, 'Two wakes within batchWindowMs coalesce into one conversation task');
    assert.equal(queuedTasks[0]!.message_count, 2);

    await makeTasksImmediatelyAvailable(f.db);
    const bridge = new MdnAgentsSessionBridge({ baseUrl: mock.baseUrl, db: f.db });
    const worker = new Worker(tasks, bridge);
    assert.equal(await worker.runOne(), true);

    assert.equal(mock.requests.length, 1);
    assert.equal(mock.requests[0]!.headers['idempotency-key'], undefined, 'Multi-event batch omits single-event header');
    const body = mock.requests[0]!.body as MdnAgentsSendSessionEventsRequest;
    assert.equal(body.events.length, 2);
    const subsDelivered = new Set(body.events.map(ev => ev.payload.subscription));
    assert.deepEqual(subsDelivered, new Set([subOrders.id, subShipments.id]));
    assert.notEqual(body.events[0]!.idempotency_key, body.events[1]!.idempotency_key);
    assert.ok(body.events.every(ev => ev.payload.request_id.startsWith(`subscription:${ev.payload.subscription}:`)));
    assert.equal(mock.sessions.get(sessionId)!.events.length, 2);
    assert.equal(mock.sessions.get(sessionId)!.loopAdvanceCount, 1);
  } finally {
    await mock.close();
    await f.close();
  }
});

test('E2E: permanent errors (404 unknown session, 401 auth denied, 409 terminal session, unroutable conversationId, exhausted retries) fail clearly without silent drop or secret leak', async () => {
  const f = await createBridgeDb();
  const secretToken = 'super-secret-bearer-value-never-leak';
  const mock = await startMockMdnAgentsServer({ expectedToken: secretToken });
  try {
    const graph = new Objects(f.db, f.model, f.access);
    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata);

    const unknownSession = randomUUID();
    const terminalSession = randomUUID();
    const exhaustedSession = randomUUID();
    mock.addSession(terminalSession, 'terminated');
    mock.addSession(exhaustedSession, 'idle');

    // Subscribe 4 scenarios.
    await subs.subscribe(f.access, f.model, { requestId: 'perm-unroutable', conversationId: 'unmapped-conv', types: ['Order'] });
    await subs.subscribe(f.access, f.model, { requestId: 'perm-404', conversationId: unknownSession, types: ['Order'] });
    await subs.subscribe(f.access, f.model, { requestId: 'perm-409', conversationId: terminalSession, types: ['Order'] });
    await subs.subscribe(f.access, f.model, { requestId: 'perm-exhausted', conversationId: exhaustedSession, types: ['Order'] });

    await graph.create({ type: 'Order', id: 'ord-perm-1' }, { id: 'ord-perm-1', title: 'Perm 1', status: 'open' });
    for (let i = 0; i < 4; i++) assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    const worker = new Worker(
      tasks,
      new MdnAgentsSessionBridge({
        baseUrl: mock.baseUrl,
        authToken: secretToken,
        db: f.db,
        maxAttempts: 2,
        initialRetryDelayMs: 10,
      }),
    );

    // Exhausted session will fail with 503 twice (maxAttempts=2).
    // Deliver unroutable, 404, 409, and attempt 1+2 of exhaustedSession.
    const findTask = async (conversationId: string) => (await f.db.query<{ id: string; state: string; attempts: number; error: string | null }>(
      `SELECT id, state, attempts, error FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2`,
      [principal.owner, conversationId],
    )).rows[0]!;

    // Script 503s ONLY when exhaustedSession is hit: handle deterministically by running one at a time.
    const allTasks = (await f.db.query<{ id: string; conversation_id: string }>(
      `SELECT id, conversation_id FROM ${f.db.schema}.tasks WHERE owner=$1`,
      [principal.owner],
    )).rows;
    // Pause exhaustedSession task briefly so we control exact ordering of scripted 503s.
    await f.db.query(
      `UPDATE ${f.db.schema}.tasks SET available_at = now() + interval '10 minutes' WHERE conversation_id = $1`,
      [exhaustedSession],
    );
    assert.equal(await worker.runOne(), true);
    assert.equal(await worker.runOne(), true);
    assert.equal(await worker.runOne(), true);
    assert.equal(await worker.runOne(), false);

    const unroutableTask = await findTask('unmapped-conv');
    assert.equal(unroutableTask.state, 'failed');
    assert.equal(unroutableTask.attempts, 1);
    assert.match(unroutableTask.error ?? '', /Cannot route Foundry conversationId "unmapped-conv"/);

    const notFoundTask = await findTask(unknownSession);
    assert.equal(notFoundTask.state, 'failed');
    assert.equal(notFoundTask.attempts, 1);
    assert.match(notFoundTask.error ?? '', /not found \(HTTP 404\)/);

    const conflictTask = await findTask(terminalSession);
    assert.equal(conflictTask.state, 'failed');
    assert.equal(conflictTask.attempts, 1);
    assert.match(conflictTask.error ?? '', /HTTP 409/);

    // Now test 503 retry exhaustion (maxAttempts = 2).
    mock.scriptedResponses.push(
      { kind: 'http', status: 503, body: { error: 'still down 1' }, headers: { 'retry-after': '0' } },
      { kind: 'http', status: 503, body: { error: 'still down 2' }, headers: { 'retry-after': '0' } },
    );
    await makeTasksImmediatelyAvailable(f.db);
    assert.equal(await worker.runOne(), true);
    assert.equal((await findTask(exhaustedSession)).state, 'submitted');
    await delay(25);
    assert.equal(await worker.runOne(), true);
    const exhaustedTask = await findTask(exhaustedSession);
    assert.equal(exhaustedTask.state, 'failed');
    assert.equal(exhaustedTask.attempts, 2);
    assert.match(exhaustedTask.error ?? '', /exhausted 2\/2 attempts/);

    // Now test 401 auth denial with wrong bearer token -> fails permanently without leaking secret.
    const authSession = randomUUID();
    mock.addSession(authSession);
    await subs.subscribe(f.access, f.model, { requestId: 'perm-401', conversationId: authSession, types: ['Order'] });
    await graph.create({ type: 'Order', id: 'ord-perm-2' }, { id: 'ord-perm-2', title: 'Perm 2', status: 'open' });
    assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    const badToken = 'wrong-secret-token-xyz';
    const badWorker = new Worker(
      tasks,
      new MdnAgentsSessionBridge({ baseUrl: mock.baseUrl, authToken: badToken, db: f.db }),
    );
    assert.equal(await badWorker.runOne(), true);
    const authTask = await findTask(authSession);
    assert.equal(authTask.state, 'failed');
    assert.equal(authTask.attempts, 1);
    assert.match(authTask.error ?? '', /denied wake.*HTTP 401/);
    assert.ok(!(authTask.error ?? '').includes(badToken), 'Task error must never leak bearer token');
    assert.equal(mock.sessionCreationCalls, 0);
  } finally {
    await mock.close();
    await f.close();
  }
});

test('E2E integration: createWorker() env wiring and OntologyAgent AgentDriver adapter deliver wakes to MDN-Agents while preserving non-wake tasks', async () => {
  const f = await createBridgeDb();
  const mock = await startMockMdnAgentsServer({ expectedToken: 'worker-env-token' });
  try {
    const graph = new Objects(f.db, f.model, f.access);
    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata);

    const sessionForCreateWorker = randomUUID();
    const sessionForDriver = randomUUID();
    mock.addSession(sessionForCreateWorker);
    mock.addSession(sessionForDriver);

    // 1. Test createWorker() automatic env wiring (`FOUNDRY_AGENTS_API_URL` + `FOUNDRY_AGENTS_API_TOKEN`).
    const fallbackPrompts: string[] = [];
    const fallbackDriver: AgentDriver = {
      model: 'test-fallback-llm',
      async run(prompt, tools) {
        fallbackPrompts.push(prompt);
        await tools.get('complete_with_object_set')!.invoke({
          set: { op: 'query', query: { type: 'Order', where: {} } },
        });
      },
    };
    const installedCapabilities = {
      ...f.capabilities,
      projectTaskResult: (value: unknown) => value,
    };
    const wiredWorker = createWorker(f.db, f.metadata, installedCapabilities, fallbackDriver, {
      FOUNDRY_AGENTS_API_URL: mock.baseUrl,
      FOUNDRY_AGENTS_API_TOKEN: 'worker-env-token',
    });

    await subs.subscribe(f.access, f.model, {
      requestId: 'sub-create-worker',
      conversationId: sessionForCreateWorker,
      types: ['Order'],
    });
    await graph.create({ type: 'Order', id: 'ord-cw-1' }, { id: 'ord-cw-1', title: 'CW 1', status: 'open' });
    assert.equal(await subs.scanOne(true), true);

    // Also submit a normal non-wake user task.
    const normalTask = await tasks.submit(principal, {
      requestId: 'normal-inquiry-1',
      message: 'List all open orders',
    });
    await makeTasksImmediatelyAvailable(f.db);

    assert.equal(await wiredWorker.runOne('interactive'), true);
    assert.equal(await wiredWorker.runOne('interactive'), true);
    assert.equal(await wiredWorker.runOne('interactive'), false);

    // Wake went to MDN-Agents; normal inquiry went to fallbackDriver!
    assert.equal(mock.sessions.get(sessionForCreateWorker)!.events.length, 1);
    assert.equal(fallbackPrompts.length, 1, 'Fallback LLM driver must ONLY run for the non-wake inquiry task');
    assert.ok(fallbackPrompts[0]!.includes('List all open orders'));
    const completedNormal = await tasks.get(principal, normalTask.id);
    assert.equal(completedNormal.state, 'completed');

    // 2. Test createMdnAgentsSessionBridgeDriver() wired directly into OntologyAgent.
    const bridge = new MdnAgentsSessionBridge({
      baseUrl: mock.baseUrl,
      authToken: 'worker-env-token',
      db: f.db,
    });
    const driverPrompts: string[] = [];
    const driverAdapter = createMdnAgentsSessionBridgeDriver(bridge, {
      model: 'test-inner-driver',
      async run(prompt, tools) {
        driverPrompts.push(prompt);
        await tools.get('complete_with_object_set')!.invoke({
          set: { op: 'query', query: { type: 'Order', where: {} } },
        });
      },
    });
    const agentWorker = new Worker(
      tasks,
      new OntologyAgent(f.db, f.metadata, tasks, installedCapabilities, driverAdapter),
    );

    await subs.subscribe(f.access, f.model, {
      requestId: 'sub-driver-adapter',
      conversationId: sessionForDriver,
      types: ['Shipment'],
    });
    await graph.create({ type: 'Shipment', id: 'ship-drv-1' }, { id: 'ship-drv-1', code: 'SH-DRV' });
    assert.equal(await subs.scanOne(true), true);
    const normalTask2 = await tasks.submit(principal, {
      requestId: 'normal-inquiry-2',
      message: 'Check orders via adapter fallback',
    });
    await makeTasksImmediatelyAvailable(f.db);

    assert.equal(await agentWorker.runOne(), true);
    assert.equal(await agentWorker.runOne(), true);
    assert.equal(await agentWorker.runOne(), false);

    assert.equal(mock.sessions.get(sessionForDriver)!.events.length, 1);
    assert.equal(driverPrompts.length, 1, 'Inner driver must ONLY run for the non-wake task');
    assert.ok(driverPrompts[0]!.includes('Check orders via adapter fallback'));
    assert.equal((await tasks.get(principal, normalTask2.id)).state, 'completed');
    assert.equal(mock.sessionCreationCalls, 0);
  } finally {
    await mock.close();
    await f.close();
  }
});

test('E2E transport resilience: network error retries cleanly and graceful worker abort postpones instead of failing', async () => {
  const f = await createBridgeDb();
  const mock = await startMockMdnAgentsServer();
  try {
    const graph = new Objects(f.db, f.model, f.access);
    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata);

    const sessionId = randomUUID();
    mock.addSession(sessionId);
    await subs.subscribe(f.access, f.model, {
      requestId: 'sub-net-resilience',
      conversationId: sessionId,
      types: ['Order'],
    });
    await graph.create({ type: 'Order', id: 'ord-net-1' }, { id: 'ord-net-1', title: 'Net 1', status: 'open' });
    assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    // 1. First attempt suffers transient network error -> postponed (NOT failed).
    let fetchAttempt = 0;
    const flakyBridge = new MdnAgentsSessionBridge({
      baseUrl: mock.baseUrl,
      db: f.db,
      initialRetryDelayMs: 10,
      maxRetryDelayMs: 25,
      fetchImpl: async (input, init) => {
        fetchAttempt++;
        if (fetchAttempt === 1) {
          throw new TypeError('fetch failed: ECONNRESET');
        }
        return fetch(input, init);
      },
    });
    const worker1 = new Worker(tasks, flakyBridge);
    assert.equal(await worker1.runOne(), true);
    const afterNetErr = (await f.db.query<{ id: string; state: string; attempts: number }>(
      `SELECT id, state, attempts FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2`,
      [principal.owner, sessionId],
    )).rows[0]!;
    assert.equal(afterNetErr.state, 'submitted');
    assert.equal(afterNetErr.attempts, 1);

    // 2. Second attempt hits graceful worker.stop() mid-flight -> postponed cleanly (NOT failed).
    await delay(25);
    let resolveInFlight!: () => void;
    const inFlight = new Promise<void>(resolve => { resolveInFlight = resolve; });
    const abortingBridge = new MdnAgentsSessionBridge({
      baseUrl: mock.baseUrl,
      db: f.db,
      initialRetryDelayMs: 10,
      fetchImpl: async (_input, init) => {
        resolveInFlight();
        await new Promise<void>((_resolve, reject) => {
          init?.signal?.addEventListener('abort', () => reject(new DOMException('Aborted', 'AbortError')), { once: true });
        });
        throw new Error('unreachable');
      },
    });
    const worker2 = new Worker(tasks, abortingBridge);
    const runPromise = worker2.runOne();
    await inFlight;
    worker2.stop();
    assert.equal(await runPromise, true);
    const afterAbort = (await f.db.query<{ state: string; attempts: number }>(
      `SELECT state, attempts FROM ${f.db.schema}.tasks WHERE id=$1`,
      [afterNetErr.id],
    )).rows[0]!;
    assert.equal(afterAbort.state, 'submitted', 'Graceful worker abort must postpone instead of marking failed');
    assert.equal(afterAbort.attempts, 2);

    // 3. Third attempt from fresh Worker 3 succeeds and delivers wake once.
    await delay(70);
    const worker3 = new Worker(tasks, new MdnAgentsSessionBridge({ baseUrl: mock.baseUrl, db: f.db }));
    assert.equal(await worker3.runOne(), true);
    const finalRow = (await f.db.query<{ state: string }>(
      `SELECT state FROM ${f.db.schema}.tasks WHERE id=$1`,
      [afterNetErr.id],
    )).rows[0]!;
    assert.equal(finalRow.state, 'completed');
    assert.equal(mock.sessions.get(sessionId)!.events.length, 1);
    assert.equal(mock.sessions.get(sessionId)!.loopAdvanceCount, 1);
    assert.equal(mock.sessionCreationCalls, 0);
  } finally {
    await mock.close();
    await f.close();
  }
});
