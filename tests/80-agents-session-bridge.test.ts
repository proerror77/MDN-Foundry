import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createHostApp } from '../apps/gateway/host.js';
import { createWorker } from '../apps/worker/start.js';
import { Worker } from '../apps/worker/worker.js';
import { readConfig } from '../packages/core/config.js';
import { InvalidInput, type Principal } from '../packages/core/identity.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { OntologyAgent, type AgentDriver } from '../packages/runtime/agent.js';
import {
  configuredMdnAgentsMaxAttempts,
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
import { initializeDatabase } from '../packages/runtime/schema.js';
import { MachineryExecution } from '../packages/runtime/machinery-execution.js';
import { MachineryWatchPlanner } from '../packages/runtime/machinery-watch.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { publicTask, Tasks, type Task } from '../packages/runtime/tasks.js';
import { principal } from './platform-fixture.js';
import { ontologyServices } from '../packages/runtime/services.js';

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
  const close = () => new Promise<void>((resolve, reject) => {
    server.closeAllConnections?.();
    server.close(err => err ? reject(err) : resolve());
  });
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

async function createBridgeDb(ontology = 'BridgeOntology') {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.ok(url, 'EIGOS_TEST_DATABASE_URL must be set');
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');
  const schema = 'eigos_bridge_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema);
  await initializeDatabase(db);
  const doc = { ...makeBridgeOntology(), id: ontology };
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

  // 1. Session routing rules (fail closed by default; owner-scoped sessionMap; explicit allowDirectUuid opt-in).
  await assert.rejects(
    resolveMdnAgentsSessionId(sessionA.toUpperCase(), { owner: 'owner-a' }),
    error => error instanceof PermanentDeliveryError && error.code === 'unroutable_conversation',
  );
  await assert.rejects(
    resolveMdnAgentsSessionId(`mdn-agents:session:${sessionA.toUpperCase()}`, { owner: 'owner-a' }),
    error => error instanceof PermanentDeliveryError && error.code === 'unroutable_conversation',
  );
  assert.equal(await resolveMdnAgentsSessionId(sessionA.toUpperCase(), { allowDirectUuid: true, owner: 'owner-a' }), sessionA);
  assert.equal(
    await resolveMdnAgentsSessionId(`mdn-agents:session:${sessionA.toUpperCase()}`, { allowDirectUuid: true, owner: 'owner-a' }),
    sessionA,
  );
  // Direct UUID with allowedDirectUuidOwners restricts direct routing to allowlisted owners only.
  assert.equal(
    await resolveMdnAgentsSessionId(sessionA, {
      allowDirectUuid: true,
      allowedDirectUuidOwners: ['owner-a'],
      owner: 'owner-a',
    }),
    sessionA,
  );
  await assert.rejects(
    resolveMdnAgentsSessionId(sessionA, {
      allowDirectUuid: true,
      allowedDirectUuidOwners: ['owner-a'],
      owner: 'owner-attacker',
    }),
    error => error instanceof PermanentDeliveryError && error.code === 'unroutable_conversation',
  );
  // Owner-scoped sessionMap: nested `{ [owner]: { [conversationId]: sessionId } }`.
  assert.equal(
    await resolveMdnAgentsSessionId('conv-nested', {
      owner: 'owner-a',
      sessionMap: { 'owner-a': { 'conv-nested': sessionB.toUpperCase() } },
    }),
    sessionB,
  );
  await assert.rejects(
    resolveMdnAgentsSessionId('conv-nested', {
      owner: 'owner-attacker',
      sessionMap: { 'owner-a': { 'conv-nested': sessionB } },
    }),
    error => error instanceof PermanentDeliveryError && error.code === 'unroutable_conversation',
  );
  // Owner-scoped sessionMap: composite `"<owner>::<conversationId>"`.
  assert.equal(
    await resolveMdnAgentsSessionId('conv-composite', {
      owner: 'owner-a',
      sessionMap: { 'owner-a::conv-composite': sessionB.toUpperCase() },
    }),
    sessionB,
  );
  await assert.rejects(
    resolveMdnAgentsSessionId('conv-composite', {
      owner: 'owner-attacker',
      sessionMap: { 'owner-a::conv-composite': sessionB },
    }),
    error => error instanceof PermanentDeliveryError && error.code === 'unroutable_conversation',
  );
  // Bare sessionMap keys fail closed unless sessionMapOwner explicitly matches owner.
  await assert.rejects(
    resolveMdnAgentsSessionId('conv-bare', {
      owner: 'owner-a',
      sessionMap: { 'conv-bare': sessionB },
    }),
    error => error instanceof PermanentDeliveryError && error.code === 'unroutable_conversation',
  );
  assert.equal(
    await resolveMdnAgentsSessionId('conv-bare', {
      owner: 'owner-a',
      sessionMap: { 'conv-bare': sessionB.toUpperCase() },
      sessionMapOwner: 'owner-a',
    }),
    sessionB,
  );
  await assert.rejects(
    resolveMdnAgentsSessionId('conv-bare', {
      owner: 'owner-attacker',
      sessionMap: { 'conv-bare': sessionB },
      sessionMapOwner: 'owner-a',
    }),
    error => error instanceof PermanentDeliveryError && error.code === 'unroutable_conversation',
  );
  assert.equal(
    await resolveMdnAgentsSessionId('conv-dynamic', {
      owner: 'owner-a',
      resolveSessionId: async (id, ctx) => (id === 'conv-dynamic' && ctx.owner === 'owner-a' ? sessionB : undefined),
    }),
    sessionB,
  );
  await assert.rejects(
    resolveMdnAgentsSessionId(sessionA, { allowDirectUuid: false, owner: 'owner-a' }),
    error => error instanceof PermanentDeliveryError && error.code === 'unroutable_conversation',
  );
  await assert.rejects(
    resolveMdnAgentsSessionId('not-a-uuid', { allowDirectUuid: true, owner: 'owner-a' }),
    error => error instanceof PermanentDeliveryError && error.code === 'unroutable_conversation',
  );
  await assert.rejects(
    resolveMdnAgentsSessionId('mdn-agents:session:bad-id', { allowDirectUuid: true, owner: 'owner-a' }),
    error => error instanceof PermanentDeliveryError && error.code === 'unroutable_conversation',
  );
  await assert.rejects(
    resolveMdnAgentsSessionId(null, { allowDirectUuid: true, owner: 'owner-a' }),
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
  // Forged user tasks with subscription request_id or wake JSON text MUST never be treated as wakes.
  assert.equal(
    isFoundryChangeWakeTask(baseTask({
      task_kind: 'user',
      request_id: `subscription:${subId}:10`,
      input: {
        requestId: `subscription:${subId}:10`,
        message: JSON.stringify({
          event: 'ontology_changes',
          subscription: subId,
          commits: { after: '0', through: '10' },
          types: ['Order'],
          links: [],
        }),
      },
    })),
    false,
  );
  assert.equal(
    parseFoundryChangeWakeTask(baseTask({
      task_kind: 'user',
      request_id: `subscription:${subId}:10`,
      input: { requestId: `subscription:${subId}:10`, message: 'not json' },
    })),
    null,
  );
  assert.equal(
    isFoundryChangeWakeTask(baseTask({
      task_kind: 'foundry_change_wake',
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
      task_kind: 'foundry_change_wake',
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
    FOUNDRY_AGENTS_SESSION_MAP: JSON.stringify({ 'owner-a': { 'alias-1': sessionA }, 'owner-b::alias-2': sessionB }),
    FOUNDRY_AGENTS_SESSION_MAP_OWNER: 'owner-a',
    FOUNDRY_AGENTS_ALLOW_DIRECT_UUID: 'false',
    FOUNDRY_AGENTS_DIRECT_UUID_OWNERS: 'owner-a, owner-b',
    FOUNDRY_AGENTS_MAX_COOPERATIVE_REFUNDS: '4',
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
      sessionMap: { [`${principal.owner}::conv-geofence-alias`]: sessionMapped },
      allowDirectUuid: true,
      allowedDirectUuidOwners: [principal.owner],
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

    // Pulling the same committed wake must agree with the event already sent to the session.
    for (const [sub, pushed] of [[subType, directPayload], [subGeo, mappedPayload], [subMachinery, machineryPayload]] as const) {
      const streamKind = sub.id === subMachinery.id ? 'watch_machinery_process' : 'subscribe_changes';
      const page = await subs.eventPage(f.access, f.model, { version: 1, streamKind, subscriptionId: sub.id, limit: 10 });
      assert.equal(page.events.length, 1);
      assert.deepEqual(page.events[0]!.payload, pushed);
      assert.equal(page.events[0]!.eventType, pushed.event);
      assert.equal(page.events[0]!.cursor, page.nextCursor);
    }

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

test('Subscription event pages use numeric commit windows, real inbox entries, exact push keys and current authority', async t => {
  const f = await createBridgeDb();
  t.after(f.close);
  const { db, metadata, model, capabilities: runtime } = f;
  const services = ontologyServices(db, metadata, { ...runtime, projectTaskResult: x => x },
    runtime.functions, runtime.effects, runtime.actions);
  const service = services.get('list_change_subscriptions')!;
  const graph = new Objects(db, model, f.access);
  const subs = new ChangeSubscriptions(db, new Tasks(db, metadata), undefined, metadata);
  const conversationId = randomUUID();
  const orders = await subs.subscribe(f.access, model, { requestId: 'order-changes', conversationId, types: ['Order'] });
  const shipments = await subs.subscribe(f.access, model, { requestId: 'shipment-changes', conversationId, types: ['Shipment'] });
  const list = () => service.invoke(principal, {});
  const page = { version: 1, streamKind: 'subscribe_changes', subscriptionId: orders.id, limit: 1 };
  const read = async (params = {}, reader: Principal = principal) => {
    const input = { eventPage: { ...page, ...params } };
    service.mcpInputSchema.parse({ ...input, _ontology: model.document.id });
    return await service.invoke(reader, input) as Awaited<ReturnType<ChangeSubscriptions['eventPage']>>;
  };
  assert.deepEqual(await read(), {
    schemaVersion: 'foundry_event_page.v1', streamKind: 'subscribe_changes', streamKey: orders.id,
    events: [], nextCursor: '', hasMore: false,
  });
  assert.equal((await list() as unknown[]).length, 2);
  for (const limit of [0, 101]) await assert.rejects(read({ limit }));
  await assert.rejects(read({ version: 2 }));
  await assert.rejects(read({ streamKind: 'watch_machinery_process' }), /unavailable/);
  await assert.rejects(read({}, { ...principal, clientId: 'wrong' }), /unavailable/);
  await assert.rejects(read({}, { ...principal, owner: 'other' }), /unavailable/);
  await assert.rejects(read({}, { ...principal, scopes: ['ontology:read'] }), /tasks:read/);
  const order = { type: 'Order', id: 'page-order' };
  await graph.create(order, { id: order.id, title: 'Order', status: 'open' });
  await graph.create({ type: 'Shipment', id: 'page-ship' }, { id: 'page-ship', code: 'S' });
  await subs.scanOne(true);
  await subs.scanOne(true);
  const first = await read();
  assert.equal(first.events.length, 1);
  assert.equal(first.events[0]!.eventType, 'ontology_changes');
  const payload = first.events[0]!.payload;
  assert.equal(payload.subscription, orders.id);
  assert.equal(first.events[0]!.eventId, deriveFoundryWakeIdempotencyKey({
    subscription: orders.id, commits: payload.commits, requestId: payload.request_id,
  }));
  assert.equal(first.nextCursor, `v1:subscribe_changes:${orders.id}:${payload.commits.after}`);
  assert.equal(first.hasMore, false);
  const foreignCursor = (await read({ subscriptionId: shipments.id })).nextCursor;
  for (const cursor of [foreignCursor, '', '0', `v1:subscribe_changes:${orders.id}:00`, `v1:subscribe_changes:${orders.id}:9223372036854775808`]) {
    await assert.rejects(read({ cursor }));
  }
  await assert.rejects(read({ cursor: `v1:subscribe_changes:${orders.id}:9999999` }), /anchor/);
  // Commit enough changes to distinguish numeric ordering from lexical ordering.
  for (let i = 0; i < 11; i++) {
    await graph.edit(order, (await graph.read(order)).revision, { title: 'order-' + i });
    await subs.scanOne(true);
    await subs.scanOne(true);
  }
  const before = await list();
  assert.deepEqual(await read(), { ...first, hasMore: true });
  const rest = await read({ cursor: first.nextCursor, limit: 100 });
  assert.equal(rest.events.length, 11);
  assert.equal(rest.hasMore, false);
  assert.deepEqual(await read({ cursor: first.nextCursor, limit: 100 }), rest);
  const positions = rest.events.map(item => BigInt(item.payload.commits.after));
  assert.ok(positions.every((n, i) => i === 0 || n > positions[i - 1]!));
  const drained = await read({ cursor: rest.nextCursor });
  assert.equal(drained.nextCursor, rest.nextCursor);
  assert.deepEqual(drained.events, []);
  assert.deepEqual(await list(), before);
  await setGrants(db, principal.owner, []);
  await assert.rejects(read());
  await setGrants(db, principal.owner, businessGrants(model, true));
  await db.query(`UPDATE ${db.schema}.tasks SET task_kind='user' WHERE conversation_id=$1`, [conversationId]);
  await assert.rejects(read(), /Inconsistent subscription wake/);
  await assert.rejects(read({ cursor: rest.nextCursor }), /Inconsistent subscription wake/);
  await subs.cancel(f.access, orders.id);
  await assert.rejects(read(), /unavailable/);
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
      allowDirectUuid: true,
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
      allowDirectUuid: true,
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
      new MdnAgentsSessionBridge({ baseUrl: mock.baseUrl, allowDirectUuid: true, db: f.db, initialRetryDelayMs: 10 }),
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
    const bridge = new MdnAgentsSessionBridge({ baseUrl: mock.baseUrl, allowDirectUuid: true, db: f.db });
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
    for (const pushed of body.events) {
      const page = await subs.eventPage(f.access, f.model, {
        version: 1, streamKind: 'subscribe_changes', subscriptionId: pushed.payload.subscription, limit: 10,
      });
      assert.equal(page.events.length, 1);
      assert.equal(page.events[0]!.eventId, pushed.idempotency_key);
      assert.deepEqual(page.events[0]!.payload, pushed.payload);
    }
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
        allowDirectUuid: true,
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
      new MdnAgentsSessionBridge({ baseUrl: mock.baseUrl, authToken: badToken, allowDirectUuid: true, db: f.db }),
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
      FOUNDRY_AGENTS_ALLOW_DIRECT_UUID: 'true',
      FOUNDRY_AGENTS_DIRECT_UUID_OWNERS: principal.owner,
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
      allowDirectUuid: true,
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
      allowDirectUuid: true,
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
      allowDirectUuid: true,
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
    assert.equal(afterAbort.attempts, 1, 'Graceful worker abort must refund attempt budget');

    // 3. Next attempt from fresh Worker 3 succeeds and delivers wake once.
    await delay(70);
    const worker3 = new Worker(tasks, new MdnAgentsSessionBridge({ baseUrl: mock.baseUrl, allowDirectUuid: true, db: f.db }));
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

test('Regression [P0-1]: untrusted user task cannot forge change wake or probe MDN-Agents sessions, and unverified/cancelled internal wakes fail closed', async () => {
  const f = await createBridgeDb();
  const mock = await startMockMdnAgentsServer({ expectedToken: 'worker-priv-secret' });
  try {
    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata);
    const graph = new Objects(f.db, f.model, f.access);

    const victimSessionId = randomUUID();
    const nonexistentSessionId = randomUUID();
    mock.addSession(victimSessionId);

    const attackerPrincipal = {
      owner: 'untrusted-attacker',
      scopes: ['tasks:write', 'tasks:read'],
      memberAccess: true as const,
    };
    const fakeSubId = randomUUID();
    const forgedPayload = JSON.stringify({
      event: 'ontology_changes',
      subscription: fakeSubId,
      commits: { after: '0', through: '999' },
      types: ['Order'],
      links: [],
    });

    // Attacker submits a forged task via public Tasks.submit (same path as POST /tasks, MCP submit_task, A2A).
    const forged1 = await tasks.submit(attackerPrincipal, {
      requestId: 'ordinary-user-req-1',
      conversationId: victimSessionId,
      message: forgedPayload,
    });
    // Reserved `subscription:` requestId prefix is rejected outright with InvalidInput (HTTP 400).
    await assert.rejects(
      tasks.submit(attackerPrincipal, {
        requestId: `subscription:${fakeSubId}:0`,
        conversationId: nonexistentSessionId,
        message: forgedPayload,
      }),
      error => error instanceof InvalidInput && /subscription:/i.test(error.message),
    );
    assert.equal(forged1.task_kind, 'user');
    assert.equal(isFoundryChangeWakeTask(forged1), false);

    await makeTasksImmediatelyAvailable(f.db);
    const fallbackPrompts: string[] = [];
    const fallbackDriver: AgentDriver = {
      model: 'test-fallback-llm',
      async run(prompt, tools) {
        fallbackPrompts.push(prompt);
        await tools.get('describe_ontology')!.invoke({});
      },
    };
    const installedCapabilities = {
      ...f.capabilities,
      projectTaskResult: (value: unknown) => value,
    };
    const wiredWorker = createWorker(f.db, f.metadata, installedCapabilities, fallbackDriver, {
      FOUNDRY_AGENTS_API_URL: mock.baseUrl,
      FOUNDRY_AGENTS_API_TOKEN: 'worker-priv-secret',
      FOUNDRY_AGENTS_SUBJECT: 'foundry-privileged-bridge',
    });

    assert.equal(await wiredWorker.runOne('interactive'), true);
    assert.equal(await wiredWorker.runOne('interactive'), false);

    // Bridge MUST NOT make any HTTP call to MDN-Agents for forged user tasks.
    assert.equal(mock.requests.length, 0, 'Forged user tasks must never trigger MDN-Agents egress');
    assert.equal(mock.sessions.get(victimSessionId)!.events.length, 0);
    assert.equal(fallbackPrompts.length, 1, 'User tasks must route to normal OntologyAgent, never bridge');

    // No 404/session-existence oracle in attacker-visible task state.
    const seen1 = await tasks.get(attackerPrincipal, forged1.id);
    assert.ok(!(seen1.error ?? '').includes('404'));

    // Direct deliverTask() on a user task fails closed without HTTP egress.
    const bridge = new MdnAgentsSessionBridge({
      baseUrl: mock.baseUrl,
      authToken: 'worker-priv-secret',
      allowDirectUuid: true,
      db: f.db,
    });
    await assert.rejects(
      bridge.deliverTask(forged1, new AbortController().signal),
      error => error instanceof PermanentDeliveryError && error.code === 'unauthorized_wake',
    );
    assert.equal(mock.requests.length, 0);

    // Even if an internal row has task_kind='foundry_change_wake', missing/cancelled subscription fails closed before egress!
    const validSessionId = randomUUID();
    mock.addSession(validSessionId);
    const sub = await subs.subscribe(f.access, f.model, {
      requestId: 'sub-cancel-before-deliver',
      conversationId: validSessionId,
      types: ['Order'],
    });
    await graph.create({ type: 'Order', id: 'ord-p0-1' }, { id: 'ord-p0-1', title: 'P0', status: 'open' });
    assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    // Cancel subscription before worker delivers the wake -> bridge must fail closed with unauthorized_wake and 0 HTTP calls!
    await subs.cancel(f.access, sub.id);
    const bridgeWorker = new Worker(tasks, bridge);
    assert.equal(await bridgeWorker.runOne(), true);
    assert.equal(mock.requests.length, 0, 'Cancelled subscription wake must fail closed before egress');
    const cancelledWakeTask = (await f.db.query<{ state: string; error: string | null }>(
      `SELECT state, error FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2`,
      [principal.owner, validSessionId],
    )).rows[0]!;
    assert.equal(cancelledWakeTask.state, 'failed');
    assert.match(cancelledWakeTask.error ?? '', /not authorized for an active subscription/);

    // Verify raw upstream 404 error body is never echoed into tasks.error, and publicTask hides wake errors from memberAccess callers.
    const missingSessionId = randomUUID();
    await subs.subscribe(f.access, f.model, {
      requestId: 'sub-raw-404-body-check',
      conversationId: missingSessionId,
      types: ['Order'],
    });
    await graph.create({ type: 'Order', id: 'ord-p0-2' }, { id: 'ord-p0-2', title: 'P0-2', status: 'open' });
    assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);
    mock.scriptedResponses.push({
      kind: 'http',
      status: 404,
      body: { error: 'INTERNAL-UPSTREAM-ORACLE-BODY-SHOULD-NOT-LEAK' },
    });
    assert.equal(await bridgeWorker.runOne(), true);
    const failedWakeRow = (await f.db.query<Task>(
      `SELECT * FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2`,
      [principal.owner, missingSessionId],
    )).rows[0]!;
    assert.equal(failedWakeRow.state, 'failed');
    assert.match(failedWakeRow.error ?? '', /not found \(HTTP 404\)/);
    assert.ok(!(failedWakeRow.error ?? '').includes('INTERNAL-UPSTREAM-ORACLE-BODY-SHOULD-NOT-LEAK'));
    const projectedMemberWake = publicTask(
      { ...failedWakeRow, input: { ...failedWakeRow.input, memberAccess: true } },
      value => value,
    );
    assert.equal(projectedMemberWake.error, 'Change-subscription wake delivery failed');
  } finally {
    await mock.close();
    await f.close();
  }
});

test('Regression [P1-1]: user inquiry and change-subscription wake in same conversationId never coalesce and both succeed', async () => {
  const f = await createBridgeDb();
  const mock = await startMockMdnAgentsServer();
  try {
    const graph = new Objects(f.db, f.model, f.access);
    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata);

    const sessionA = randomUUID();
    const sessionB = randomUUID();
    mock.addSession(sessionA);
    mock.addSession(sessionB);

    await subs.subscribe(f.access, f.model, { requestId: 'sub-p1-1a', conversationId: sessionA, types: ['Order'] });
    await subs.subscribe(f.access, f.model, { requestId: 'sub-p1-1b', conversationId: sessionB, types: ['Order'] });

    // Order A: user message first, then change wake within 2000ms batchWindowMs.
    const userTaskA = await tasks.submit(principal, {
      requestId: 'user-mixed-a',
      conversationId: sessionA,
      message: 'Summarize my open orders in session A',
    });
    await graph.create({ type: 'Order', id: 'ord-mix-1' }, { id: 'ord-mix-1', title: 'Mix 1', status: 'open' });
    assert.equal(await subs.scanOne(true), true);
    assert.equal(await subs.scanOne(true), true);

    // Order B: change wake already submitted for sessionB, then user message arrives within batchWindowMs.
    const userTaskB = await tasks.submit(principal, {
      requestId: 'user-mixed-b',
      conversationId: sessionB,
      message: 'Summarize my open orders in session B',
    });

    const rowsA = (await f.db.query<{ id: string; task_kind: string; message_count: number }>(
      `SELECT id, task_kind, message_count FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2 ORDER BY conversation_batch ASC`,
      [principal.owner, sessionA],
    )).rows;
    assert.equal(rowsA.length, 2, 'User task and wake task in sessionA must never coalesce');
    assert.deepEqual(rowsA.map(r => r.task_kind), ['user', 'foundry_change_wake']);
    assert.deepEqual(rowsA.map(r => r.message_count), [1, 1]);

    const rowsB = (await f.db.query<{ id: string; task_kind: string; message_count: number }>(
      `SELECT id, task_kind, message_count FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2 ORDER BY conversation_batch ASC`,
      [principal.owner, sessionB],
    )).rows;
    assert.equal(rowsB.length, 2, 'Wake task and user task in sessionB must never coalesce');
    assert.deepEqual(rowsB.map(r => r.task_kind), ['foundry_change_wake', 'user']);
    assert.deepEqual(rowsB.map(r => r.message_count), [1, 1]);

    await makeTasksImmediatelyAvailable(f.db);
    const fallbackPrompts: string[] = [];
    const fallbackDriver: AgentDriver = {
      model: 'test-mixed-llm',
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
    const worker = createWorker(f.db, f.metadata, installedCapabilities, fallbackDriver, {
      FOUNDRY_AGENTS_API_URL: mock.baseUrl,
      FOUNDRY_AGENTS_ALLOW_DIRECT_UUID: 'true',
    });

    let ran = 0;
    while (await worker.runOne('interactive')) ran++;
    assert.equal(ran, 4);

    assert.equal((await tasks.get(principal, userTaskA.id)).state, 'completed');
    assert.equal((await tasks.get(principal, userTaskB.id)).state, 'completed');
    assert.equal(fallbackPrompts.length, 2);
    assert.equal(mock.sessions.get(sessionA)!.events.length, 1);
    assert.equal(mock.sessions.get(sessionB)!.events.length, 1);
    const allStates = (await f.db.query<{ state: string }>(
      `SELECT state FROM ${f.db.schema}.tasks WHERE owner=$1`,
      [principal.owner],
    )).rows;
    assert.ok(allStates.every(row => row.state === 'completed'), 'All 4 tasks (2 user + 2 wake) must complete cleanly');
  } finally {
    await mock.close();
    await f.close();
  }
});

test('Regression [P1-2]: fresh wake never coalesces into postponed/attempted wake task', async () => {
  const f = await createBridgeDb();
  const mock = await startMockMdnAgentsServer();
  try {
    const graph = new Objects(f.db, f.model, f.access);
    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata);

    const sessionId = randomUUID();
    mock.addSession(sessionId);
    await subs.subscribe(f.access, f.model, { requestId: 'sub-p1-2', conversationId: sessionId, types: ['Order'] });

    // Trigger Wake #1 and fail it twice with 503 -> postponed with attempts=2 and future available_at.
    await graph.create({ type: 'Order', id: 'ord-p12-1' }, { id: 'ord-p12-1', title: 'W1', status: 'open' });
    assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    mock.scriptedResponses.push(
      { kind: 'http', status: 503, body: { error: 'down 1' }, headers: { 'retry-after': '10' } },
      { kind: 'http', status: 503, body: { error: 'down 2' }, headers: { 'retry-after': '10' } },
      { kind: 'http', status: 503, body: { error: 'down 3' }, headers: { 'retry-after': '10' } },
    );

    const bridge = new MdnAgentsSessionBridge({
      baseUrl: mock.baseUrl,
      allowDirectUuid: true,
      db: f.db,
      maxAttempts: 3,
      initialRetryDelayMs: 5000,
      maxRetryDelayMs: 10000,
    });
    const worker = new Worker(tasks, bridge);

    assert.equal(await worker.runOne(), true);
    await makeTasksImmediatelyAvailable(f.db);
    assert.equal(await worker.runOne(), true);

    const wake1After2 = (await f.db.query<{ id: string; state: string; attempts: number; message_count: number }>(
      `SELECT id, state, attempts, message_count FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2`,
      [principal.owner, sessionId],
    )).rows[0]!;
    assert.equal(wake1After2.state, 'submitted');
    assert.equal(wake1After2.attempts, 2);
    assert.equal(wake1After2.message_count, 1);

    // While Wake #1 is postponed with available_at > now(), fresh Wake #2 arrives!
    await graph.create({ type: 'Order', id: 'ord-p12-2' }, { id: 'ord-p12-2', title: 'W2', status: 'open' });
    assert.equal(await subs.scanOne(true), true);

    const rows = (await f.db.query<{ id: string; state: string; attempts: number; message_count: number }>(
      `SELECT id, state, attempts, message_count FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2 ORDER BY conversation_batch ASC`,
      [principal.owner, sessionId],
    )).rows;
    assert.equal(rows.length, 2, 'Fresh Wake #2 must NOT merge into postponed Wake #1');
    assert.equal(rows[0]!.id, wake1After2.id);
    assert.equal(rows[0]!.message_count, 1);
    assert.equal(rows[0]!.attempts, 2);
    assert.equal(rows[1]!.message_count, 1);
    assert.equal(rows[1]!.attempts, 0, 'Fresh Wake #2 must start with full 0 attempts');

    // Attempt 3 exhausts Wake #1 (3rd scripted 503), then upstream recovers and Wake #2 succeeds on its 1st try!
    await makeTasksImmediatelyAvailable(f.db);
    assert.equal(await worker.runOne(), true);
    assert.equal(await worker.runOne(), true);

    const finalRows = (await f.db.query<{ id: string; state: string; attempts: number }>(
      `SELECT id, state, attempts FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2 ORDER BY conversation_batch ASC`,
      [principal.owner, sessionId],
    )).rows;
    assert.equal(finalRows[0]!.state, 'failed');
    assert.equal(finalRows[0]!.attempts, 3);
    assert.equal(finalRows[1]!.state, 'completed', 'Wake #2 must NOT die on Wake #1 exhaustion');
    assert.equal(finalRows[1]!.attempts, 1);
    assert.equal(mock.sessions.get(sessionId)!.events.length, 1);

    // Also verify that even after graceful worker.stop() refunds attempts back to 0, a new wake does NOT coalesce into it.
    await graph.create({ type: 'Order', id: 'ord-p12-3' }, { id: 'ord-p12-3', title: 'W3', status: 'open' });
    assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    let resolveInFlight!: () => void;
    const inFlight = new Promise<void>(resolve => { resolveInFlight = resolve; });
    const abortWorker = new Worker(
      tasks,
      new MdnAgentsSessionBridge({
        baseUrl: mock.baseUrl,
        allowDirectUuid: true,
        db: f.db,
        fetchImpl: async (_input, init) => {
          resolveInFlight();
          await new Promise<void>((_res, rej) => {
            init?.signal?.addEventListener('abort', () => rej(new DOMException('Aborted', 'AbortError')), { once: true });
          });
          throw new Error('unreachable');
        },
      }),
    );
    const runPromise = abortWorker.runOne();
    await inFlight;
    abortWorker.stop();
    assert.equal(await runPromise, true);

    // Set available_at into future (still postponed with attempts=0 after refund, but first_claimed_at IS NOT NULL).
    await f.db.query(
      `UPDATE ${f.db.schema}.tasks SET available_at = now() + interval '10 seconds' WHERE owner=$1 AND state='submitted'`,
      [principal.owner],
    );
    await graph.create({ type: 'Order', id: 'ord-p12-4' }, { id: 'ord-p12-4', title: 'W4', status: 'open' });
    assert.equal(await subs.scanOne(true), true);
    const submittedCount = (await f.db.query<{ id: string; attempts: number }>(
      `SELECT id, attempts FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2 AND state='submitted' ORDER BY conversation_batch ASC`,
      [principal.owner, sessionId],
    )).rows;
    assert.equal(submittedCount.length, 2, 'New wake must not coalesce into a previously claimed/refunded wake');
    assert.equal(submittedCount[0]!.attempts, 0);
  } finally {
    await mock.close();
    await f.close();
  }
});

test('Regression [P1-3]: 302 redirect downgrade and mismatched remoteEventId fail closed instead of silently dropping wakes', async () => {
  const f = await createBridgeDb();
  const seenRequests: Array<{ method: string; path: string }> = [];
  let mode: 'redirect' | 'mismatched_id' = 'redirect';

  const adversarialServer = createServer((req, res) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    seenRequests.push({ method: req.method ?? 'GET', path: url.pathname });
    const match = /^\/(?:redirect\/)?api\/sessions\/([0-9a-fA-F-]{36})\/events$/.exec(url.pathname);
    const sessionId = match?.[1]?.toLowerCase() ?? randomUUID();

    if (mode === 'redirect' && url.pathname.startsWith('/redirect/')) {
      res.writeHead(302, { location: `/api/sessions/${sessionId}/events` });
      res.end();
      return;
    }
    // Either GET after redirect (must never happen!) or mismatched_id on POST:
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify([{
      id: randomUUID(), // Does NOT match deterministicEventId!
      session_id: sessionId,
      seq: 1,
      event_type: FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
    }]));
  });
  await new Promise<void>(resolve => adversarialServer.listen(0, '127.0.0.1', resolve));
  const { port } = adversarialServer.address() as AddressInfo;

  try {
    const graph = new Objects(f.db, f.model, f.access);
    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata);

    const sessionRedirect = randomUUID();
    const sessionMismatch = randomUUID();
    await subs.subscribe(f.access, f.model, { requestId: 'sub-p1-3-redir', conversationId: sessionRedirect, types: ['Order'] });
    await subs.subscribe(f.access, f.model, { requestId: 'sub-p1-3-mismatch', conversationId: sessionMismatch, types: ['Order'] });
    await graph.create({ type: 'Order', id: 'ord-p13-1' }, { id: 'ord-p13-1', title: 'P13', status: 'open' });
    assert.equal(await subs.scanOne(true), true);
    assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    // 1. 302 redirect on /redirect baseUrl -> rejected via redirect:'error', NEVER issues GET, task fails permanently!
    mode = 'redirect';
    await f.db.query(
      `UPDATE ${f.db.schema}.tasks SET available_at = now() + interval '10 minutes' WHERE conversation_id=$1`,
      [sessionMismatch],
    );
    const redirectWorker = new Worker(
      tasks,
      new MdnAgentsSessionBridge({ baseUrl: `http://127.0.0.1:${port}/redirect`, allowDirectUuid: true, db: f.db }),
    );
    assert.equal(await redirectWorker.runOne(), true);
    const redirTask = (await f.db.query<{ state: string; error: string | null }>(
      `SELECT state, error FROM ${f.db.schema}.tasks WHERE conversation_id=$1`,
      [sessionRedirect],
    )).rows[0]!;
    assert.equal(redirTask.state, 'failed', '302 redirect must fail task permanently, never mark completed');
    assert.match(redirTask.error ?? '', /redirect/i);
    assert.equal(seenRequests.filter(r => r.method === 'GET').length, 0, 'Bridge must never follow POST->GET redirect');

    // 2. HTTP 200 with wrong remoteEventId -> rejected permanently!
    mode = 'mismatched_id';
    await makeTasksImmediatelyAvailable(f.db);
    const mismatchWorker = new Worker(
      tasks,
      new MdnAgentsSessionBridge({ baseUrl: `http://127.0.0.1:${port}`, allowDirectUuid: true, db: f.db }),
    );
    assert.equal(await mismatchWorker.runOne(), true);
    const mismatchTask = (await f.db.query<{ state: string; error: string | null }>(
      `SELECT state, error FROM ${f.db.schema}.tasks WHERE conversation_id=$1`,
      [sessionMismatch],
    )).rows[0]!;
    assert.equal(mismatchTask.state, 'failed', 'Mismatched remoteEventId must fail permanently');
    assert.match(mismatchTask.error ?? '', /event id mismatch/i);
  } finally {
    await new Promise<void>((resolve, reject) => adversarialServer.close(err => err ? reject(err) : resolve()));
    await f.close();
  }
});

test('Regression [P1-4]: timeout spans body read, mid-body TCP reset/abort retries cleanly, and oversized responses are bounded', async () => {
  const f = await createBridgeDb();
  const openSockets = new Set<ServerResponse>();
  let behavior: 'stall_body' | 'reset_body' | 'oversized_200' | 'oversized_500' | 'ok' = 'stall_body';
  let onStallHeadersSent: (() => void) | undefined;

  const faultyServer = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', chunk => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
    req.on('end', () => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      const match = /^\/api\/sessions\/([0-9a-fA-F-]{36})\/events$/.exec(url.pathname);
      const sessionId = match![1]!.toLowerCase();
      if (behavior === 'stall_body') {
        openSockets.add(res);
        res.on('close', () => openSockets.delete(res));
        res.writeHead(200, { 'content-type': 'application/json' });
        res.flushHeaders();
        onStallHeadersSent?.();
        return;
      }
      if (behavior === 'reset_body') {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.write('[{"id":');
        setTimeout(() => res.destroy(), 15);
        return;
      }
      if (behavior === 'oversized_200') {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end('[' + ' '.repeat(1_200_000) + ']');
        return;
      }
      if (behavior === 'oversized_500') {
        res.writeHead(500, { 'content-type': 'text/plain', 'retry-after': '0' });
        res.end('E'.repeat(128_000));
        return;
      }
      const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as MdnAgentsSendSessionEventsRequest;
      const persisted = body.events.map((ev, idx) => ({
        id: deriveMdnAgentsWakeEventId(sessionId, ev.idempotency_key),
        session_id: sessionId,
        seq: idx + 1,
        event_type: ev.type,
      }));
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify(persisted));
    });
  });
  await new Promise<void>(resolve => faultyServer.listen(0, '127.0.0.1', resolve));
  const { port } = faultyServer.address() as AddressInfo;
  const baseUrl = `http://127.0.0.1:${port}`;

  try {
    const graph = new Objects(f.db, f.model, f.access);
    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata);

    const sessionId = randomUUID();
    await subs.subscribe(f.access, f.model, { requestId: 'sub-p1-4', conversationId: sessionId, types: ['Order'] });
    await graph.create({ type: 'Order', id: 'ord-p14-1' }, { id: 'ord-p14-1', title: 'P14-1', status: 'open' });
    assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    // 1. Stalled 200 body MUST time out at requestTimeoutMs (150ms) and postpone (RetryableDeliveryError timeout).
    behavior = 'stall_body';
    const bridge = new MdnAgentsSessionBridge({
      baseUrl,
      allowDirectUuid: true,
      db: f.db,
      requestTimeoutMs: 150,
      maxAttempts: 5,
      initialRetryDelayMs: 10,
      maxRetryDelayMs: 25,
    });
    const worker = new Worker(tasks, bridge);
    const started = performance.now();
    assert.equal(await worker.runOne(), true);
    const elapsedMs = performance.now() - started;
    assert.ok(elapsedMs < 1500, `Stalled body must time out promptly near 150ms (took ${Math.round(elapsedMs)}ms)`);
    const afterStallTimeout = (await f.db.query<{ id: string; state: string; attempts: number }>(
      `SELECT id, state, attempts FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2`,
      [principal.owner, sessionId],
    )).rows[0]!;
    assert.equal(afterStallTimeout.state, 'submitted', 'Mid-body timeout must postpone as retryable, not fail permanently');
    assert.equal(afterStallTimeout.attempts, 1);

    // 2. Mid-body TCP reset (res.destroy()) MUST retry cleanly (NOT PermanentDeliveryError).
    await delay(30);
    behavior = 'reset_body';
    assert.equal(await worker.runOne(), true);
    const afterReset = (await f.db.query<{ state: string; attempts: number }>(
      `SELECT state, attempts FROM ${f.db.schema}.tasks WHERE id=$1`,
      [afterStallTimeout.id],
    )).rows[0]!;
    assert.equal(afterReset.state, 'submitted', 'Mid-body TCP reset must postpone as retryable, not fail permanently');
    assert.equal(afterReset.attempts, 2);

    // 3. Mid-body worker.stop() MUST postpone AND refund attempt budget!
    await delay(30);
    behavior = 'stall_body';
    let stallReady!: () => void;
    const stallPromise = new Promise<void>(resolve => { stallReady = resolve; });
    onStallHeadersSent = stallReady;
    const abortingWorker = new Worker(
      tasks,
      new MdnAgentsSessionBridge({ baseUrl, allowDirectUuid: true, db: f.db, requestTimeoutMs: 5_000, maxAttempts: 5 }),
    );
    const runPromise = abortingWorker.runOne();
    await stallPromise;
    abortingWorker.stop();
    assert.equal(await runPromise, true);
    onStallHeadersSent = undefined;
    const afterMidBodyAbort = (await f.db.query<{ state: string; attempts: number }>(
      `SELECT state, attempts FROM ${f.db.schema}.tasks WHERE id=$1`,
      [afterStallTimeout.id],
    )).rows[0]!;
    assert.equal(afterMidBodyAbort.state, 'submitted');
    assert.equal(afterMidBodyAbort.attempts, 2, 'Mid-body graceful worker abort must refund attempt');

    // 4. Oversized 500 error body is safely truncated and retried cleanly, then succeeds on OK!
    await delay(60);
    behavior = 'oversized_500';
    assert.equal(await worker.runOne(), true);
    const afterBig500 = (await f.db.query<{ state: string; attempts: number }>(
      `SELECT state, attempts FROM ${f.db.schema}.tasks WHERE id=$1`,
      [afterStallTimeout.id],
    )).rows[0]!;
    assert.equal(afterBig500.state, 'submitted');
    assert.equal(afterBig500.attempts, 3);

    await delay(30);
    behavior = 'ok';
    assert.equal(await worker.runOne(), true);
    const completed = (await f.db.query<{ state: string }>(
      `SELECT state FROM ${f.db.schema}.tasks WHERE id=$1`,
      [afterStallTimeout.id],
    )).rows[0]!;
    assert.equal(completed.state, 'completed');

    // 5. Oversized >1 MiB 200 OK body fails permanently without buffering unbounded bytes.
    await graph.create({ type: 'Order', id: 'ord-p14-2' }, { id: 'ord-p14-2', title: 'P14-2', status: 'open' });
    assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);
    behavior = 'oversized_200';
    assert.equal(await worker.runOne(), true);
    const oversizedTask = (await f.db.query<{ state: string; error: string | null }>(
      `SELECT state, error FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2 ORDER BY conversation_batch DESC LIMIT 1`,
      [principal.owner, sessionId],
    )).rows[0]!;
    assert.equal(oversizedTask.state, 'failed');
    assert.match(oversizedTask.error ?? '', /oversized response body/i);
  } finally {
    for (const res of openSockets) res.destroy();
    await new Promise<void>((resolve, reject) => faultyServer.close(err => err ? reject(err) : resolve()));
    await f.close();
  }
});

test('Regression [P2-1]: maxAttempts=5 persisted & honored by Tasks.reapDeadLetters(), and repeated graceful worker.stop() preserves retry budget', async () => {
  const f = await createBridgeDb();
  const mock = await startMockMdnAgentsServer();
  try {
    const graph = new Objects(f.db, f.model, f.access);
    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata, { wakeMaxAttempts: 5 });

    const sessionId = randomUUID();
    mock.addSession(sessionId);
    await subs.subscribe(f.access, f.model, { requestId: 'sub-p2-1', conversationId: sessionId, types: ['Order'] });
    await graph.create({ type: 'Order', id: 'ord-p21-1' }, { id: 'ord-p21-1', title: 'P21', status: 'open' });
    assert.equal(await subs.scanOne(true), true);

    const created = (await f.db.query<{ id: string; max_attempts: number }>(
      `SELECT id, max_attempts FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2`,
      [principal.owner, sessionId],
    )).rows[0]!;
    assert.equal(created.max_attempts, 5, 'Configured wakeMaxAttempts must persist onto tasks.max_attempts');
    assert.equal(configuredMdnAgentsMaxAttempts({ FOUNDRY_AGENTS_MAX_ATTEMPTS: '5' }), 5);

    // Simulate worker crash / lease expiry at attempts = 3 (< max_attempts 5) -> reapDeadLetters() MUST NOT dead-letter!
    await f.db.query(
      `UPDATE ${f.db.schema}.tasks SET state='working', attempts=3, token=$2, lease_until=now() - interval '5 seconds' WHERE id=$1`,
      [created.id, randomUUID()],
    );
    assert.equal(await tasks.reapDeadLetters(), 0, 'reapDeadLetters must honor persisted max_attempts=5');
    const stillLive = (await f.db.query<{ state: string; attempts: number; max_attempts: number }>(
      `SELECT state, attempts, max_attempts FROM ${f.db.schema}.tasks WHERE id=$1`,
      [created.id],
    )).rows[0]!;
    assert.equal(stillLive.state, 'working');
    assert.equal(stillLive.attempts, 3);
    assert.equal(stillLive.max_attempts, 5);

    // Next claim recovers it on attempt 4 and delivers cleanly!
    const worker = new Worker(tasks, new MdnAgentsSessionBridge({ baseUrl: mock.baseUrl, allowDirectUuid: true, db: f.db, maxAttempts: 5 }));
    assert.equal(await worker.runOne(), true);
    const recovered = (await f.db.query<{ state: string; attempts: number }>(
      `SELECT state, attempts FROM ${f.db.schema}.tasks WHERE id=$1`,
      [created.id],
    )).rows[0]!;
    assert.equal(recovered.state, 'completed');
    assert.equal(recovered.attempts, 4);

    // Repeated graceful worker.stop() aborts (3 times!) with maxAttempts=2 must NOT exhaust retry budget.
    const subsTight = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata, { wakeMaxAttempts: 2 });
    const sessionRestart = randomUUID();
    mock.addSession(sessionRestart);
    await subsTight.subscribe(f.access, f.model, { requestId: 'sub-p2-1-restart', conversationId: sessionRestart, types: ['Shipment'] });
    await graph.create({ type: 'Shipment', id: 'ship-p21-1' }, { id: 'ship-p21-1', code: 'SH-P21' });
    assert.equal(await subsTight.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    for (let i = 0; i < 3; i++) {
      let resolveInFlight!: () => void;
      const inFlight = new Promise<void>(resolve => { resolveInFlight = resolve; });
      const restartWorker = new Worker(
        tasks,
        new MdnAgentsSessionBridge({
          baseUrl: mock.baseUrl,
          allowDirectUuid: true,
          db: f.db,
          maxAttempts: 2,
          fetchImpl: async (_input, init) => {
            resolveInFlight();
            await new Promise<void>((_res, rej) => {
              init?.signal?.addEventListener('abort', () => rej(new DOMException('Aborted', 'AbortError')), { once: true });
            });
            throw new Error('unreachable');
          },
        }),
      );
      const runP = restartWorker.runOne();
      await inFlight;
      restartWorker.stop();
      assert.equal(await runP, true);
      await makeTasksImmediatelyAvailable(f.db);
    }

    const afterRestarts = (await f.db.query<{ id: string; state: string; attempts: number; max_attempts: number }>(
      `SELECT id, state, attempts, max_attempts FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2`,
      [principal.owner, sessionRestart],
    )).rows[0]!;
    assert.equal(afterRestarts.state, 'submitted');
    assert.equal(afterRestarts.attempts, 0, '3 graceful rolling restarts must refund all 3 attempts');
    assert.equal(afterRestarts.max_attempts, 2);

    const finalWorker = new Worker(tasks, new MdnAgentsSessionBridge({ baseUrl: mock.baseUrl, allowDirectUuid: true, db: f.db, maxAttempts: 2 }));
    assert.equal(await finalWorker.runOne(), true);
    const doneRow = (await f.db.query<{ state: string; attempts: number }>(
      `SELECT state, attempts FROM ${f.db.schema}.tasks WHERE id=$1`,
      [afterRestarts.id],
    )).rows[0]!;
    assert.equal(doneRow.state, 'completed');
    assert.equal(doneRow.attempts, 1);
  } finally {
    await mock.close();
    await f.close();
  }
});

test('Regression [P2-2]: baseUrl rejects query/fragment/credentials/SSRF targets without echoing secrets and blocks DNS metadata SSRF', async () => {
  // Query, fragment, and embedded credentials rejected without echoing secret values.
  assert.throws(
    () => new MdnAgentsSessionBridge({ baseUrl: 'http://127.0.0.1:8080/?env=prod' }),
    /query parameters or fragments/i,
  );
  assert.throws(
    () => new MdnAgentsSessionBridge({ baseUrl: 'http://127.0.0.1:8080/#section' }),
    /query parameters or fragments/i,
  );
  assert.throws(
    () => new MdnAgentsSessionBridge({ baseUrl: 'https://admin:top-secret-password@agents.example.com' }),
    error => error instanceof Error && /embed credentials/i.test(error.message) && !error.message.includes('top-secret-password'),
  );
  assert.throws(
    () => new MdnAgentsSessionBridge({ baseUrl: 'not-a-valid-url-with-raw-secret-token' }),
    error => error instanceof Error && /Invalid MDN-Agents baseUrl/.test(error.message) && !error.message.includes('raw-secret-token'),
  );

  // Non-loopback plain HTTP and cloud metadata / private literal IPs rejected.
  assert.throws(
    () => new MdnAgentsSessionBridge({ baseUrl: 'http://agents.example.com' }),
    /must use https: for non-loopback/i,
  );
  assert.throws(
    () => new MdnAgentsSessionBridge({ baseUrl: 'https://169.254.169.254' }),
    /restricted, private, or metadata/i,
  );
  assert.throws(
    () => new MdnAgentsSessionBridge({ baseUrl: 'http://169.254.169.254' }),
    /must use https: for non-loopback/i,
  );
  assert.throws(
    () => new MdnAgentsSessionBridge({ baseUrl: 'https://10.0.0.5' }),
    /restricted, private, or metadata/i,
  );
  assert.throws(
    () => new MdnAgentsSessionBridge({ baseUrl: 'https://metadata.google.internal' }),
    /local or metadata hostnames/i,
  );

  // Loopback HTTP/HTTPS and valid public HTTPS accepted.
  assert.ok(new MdnAgentsSessionBridge({ baseUrl: 'http://127.0.0.1:8080' }) instanceof MdnAgentsSessionBridge);
  assert.ok(new MdnAgentsSessionBridge({ baseUrl: 'http://localhost:8080/' }) instanceof MdnAgentsSessionBridge);
  assert.ok(new MdnAgentsSessionBridge({ baseUrl: 'http://[::1]:8080' }) instanceof MdnAgentsSessionBridge);
  assert.ok(new MdnAgentsSessionBridge({ baseUrl: 'https://agents.example.com/bridge/' }) instanceof MdnAgentsSessionBridge);

  // DNS-resolved metadata IP SSRF blocked before fetchImpl is invoked.
  const f = await createBridgeDb();
  try {
    const graph = new Objects(f.db, f.model, f.access);
    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata);
    const sessionId = randomUUID();
    await subs.subscribe(f.access, f.model, { requestId: 'sub-p2-2-ssrf', conversationId: sessionId, types: ['Order'] });
    await graph.create({ type: 'Order', id: 'ord-p22-1' }, { id: 'ord-p22-1', title: 'P22', status: 'open' });
    assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    let fetchCalls = 0;
    const ssrfBridge = new MdnAgentsSessionBridge({
      baseUrl: 'https://agents.example.com',
      allowDirectUuid: true,
      db: f.db,
      dnsLookup: async () => [{ address: '169.254.169.254', family: 4 }],
      fetchImpl: async () => {
        fetchCalls++;
        return new Response('[]', { status: 200 });
      },
    });
    const worker = new Worker(tasks, ssrfBridge);
    assert.equal(await worker.runOne(), true);
    assert.equal(fetchCalls, 0, 'DNS-resolved metadata IP must be blocked before fetch');
    const row = (await f.db.query<{ state: string; error: string | null }>(
      `SELECT state, error FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2`,
      [principal.owner, sessionId],
    )).rows[0]!;
    assert.equal(row.state, 'failed');
    assert.match(row.error ?? '', /restricted, private, loopback, or metadata/i);
  } finally {
    await f.close();
  }
});

test('Regression [P0-1-R1]: live HTTP cross-owner subscribe_changes fails closed (default & sessionMap) with 0 upstream requests and GET /tasks/:id redacts wake result/error', async () => {
  const f = await createBridgeDb();
  const mock = await startMockMdnAgentsServer({ expectedToken: 'worker-priv-token' });
  let server: ReturnType<ReturnType<typeof createHostApp>['app']['listen']> | undefined;

  try {
    const victimOwner = 'owner-victim-r2';
    const attackerOwner = 'owner-attacker-r2';
    const victimPrincipal: Principal = {
      owner: victimOwner,
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    };
    const victimMemberPrincipal: Principal = {
      owner: victimOwner,
      scopes: ['tasks:read', 'tasks:write'],
      memberAccess: true,
    };
    const attackerPrincipal: Principal = {
      owner: attackerOwner,
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    };

    await setGrants(f.db, victimOwner, businessGrants(f.model, true));
    await setGrants(f.db, attackerOwner, businessGrants(f.model, true));

    const config = readConfig({
      DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
      EIGOS_AUTH_MODE: 'development',
      EIGOS_DEV_TOKEN: 'dev-unused-synthetic-token-0123456789abcdef',
    });
    const installedCapabilities = {
      ...f.capabilities,
      projectTaskResult: (value: unknown) => value,
    };
    const host = createHostApp(config, f.db, installedCapabilities, f.doc.id, async token => {
      if (token === 'victim-token') return victimPrincipal;
      if (token === 'victim-member-token') return victimMemberPrincipal;
      if (token === 'attacker-token') return attackerPrincipal;
      throw new Error('Unauthorized');
    });
    server = host.app.listen(0, '127.0.0.1');
    await new Promise<void>(resolve => server!.once('listening', resolve));
    const { port } = server.address() as AddressInfo;
    const gatewayUrl = `http://127.0.0.1:${port}`;

    const gwPost = async (token: string, path: string, body: unknown) => {
      const res = await fetch(`${gatewayUrl}${path}`, {
        method: 'POST',
        headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
        body: JSON.stringify(body),
      });
      return { status: res.status, body: await res.json() as Record<string, unknown> };
    };
    const gwGet = async (token: string, path: string) => {
      const res = await fetch(`${gatewayUrl}${path}`, {
        headers: { authorization: `Bearer ${token}` },
      });
      return { status: res.status, body: await res.json() as Record<string, unknown> };
    };

    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata);
    const victimAccess = await Access.load(f.db, victimPrincipal);
    const attackerAccess = await Access.load(f.db, attackerPrincipal);
    const victimGraph = new Objects(f.db, f.model, victimAccess);
    const attackerGraph = new Objects(f.db, f.model, attackerAccess);

    const victimActiveSession = randomUUID();
    const victimMissingSession = randomUUID();
    const victimTerminalSession = randomUUID();
    mock.addSession(victimActiveSession, 'idle');
    mock.addSession(victimTerminalSession, 'terminated');

    // 1. Default config (`FOUNDRY_AGENTS_ALLOW_DIRECT_UUID` unset -> defaults to false):
    //    attacker subscribes via live HTTP using victim's active session UUID and missing UUID.
    const subAttackDirect = await gwPost('attacker-token', '/ontology/services/subscribe_changes', {
      requestId: 'attack-direct-uuid',
      conversationId: victimActiveSession,
      types: ['Order'],
    });
    assert.equal(subAttackDirect.status, 200);
    const subAttackPrefix = await gwPost('attacker-token', '/ontology/services/subscribe_changes', {
      requestId: 'attack-prefix-uuid',
      conversationId: `mdn-agents:session:${victimActiveSession}`,
      types: ['Order'],
    });
    assert.equal(subAttackPrefix.status, 200);
    //    attacker also subscribes to conversationIds that belong to victim in sessionMap (nested, composite, bare).
    const subAttackNested = await gwPost('attacker-token', '/ontology/services/subscribe_changes', {
      requestId: 'attack-nested-map',
      conversationId: 'victim-nested-conv',
      types: ['Order'],
    });
    assert.equal(subAttackNested.status, 200);
    const subAttackComposite = await gwPost('attacker-token', '/ontology/services/subscribe_changes', {
      requestId: 'attack-composite-map',
      conversationId: 'victim-composite-conv',
      types: ['Order'],
    });
    assert.equal(subAttackComposite.status, 200);
    const subAttackBare = await gwPost('attacker-token', '/ontology/services/subscribe_changes', {
      requestId: 'attack-bare-map',
      conversationId: 'victim-bare-conv',
      types: ['Order'],
    });
    assert.equal(subAttackBare.status, 200);

    await attackerGraph.create({ type: 'Order', id: 'ord-atk-1' }, { id: 'ord-atk-1', title: 'Atk 1', status: 'open' });
    for (let i = 0; i < 5; i++) assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    const noopDriver: AgentDriver = { model: 'unused', async run() { throw new Error('must not run LLM'); } };
    const defaultWorker = createWorker(f.db, f.metadata, installedCapabilities, noopDriver, {
      FOUNDRY_AGENTS_API_URL: mock.baseUrl,
      FOUNDRY_AGENTS_API_TOKEN: 'worker-priv-token',
      FOUNDRY_AGENTS_SUBJECT: 'foundry-bridge-sa',
      FOUNDRY_AGENTS_SESSION_MAP: JSON.stringify({
        [victimOwner]: { 'victim-nested-conv': victimActiveSession },
        [`${victimOwner}::victim-composite-conv`]: victimActiveSession,
        'victim-bare-conv': victimActiveSession,
      }),
      FOUNDRY_AGENTS_SESSION_MAP_OWNER: victimOwner,
    });

    for (let i = 0; i < 5; i++) assert.equal(await defaultWorker.runOne('interactive'), true);
    assert.equal(await defaultWorker.runOne('interactive'), false);

    // CRITICAL: 0 HTTP requests reached MDN-Agents for ANY of attacker's 5 subscriptions!
    assert.equal(mock.requests.length, 0, 'Cross-owner attacker wakes MUST send 0 HTTP requests to MDN-Agents');
    assert.equal(mock.sessions.get(victimActiveSession)!.events.length, 0);

    // Verify attacker's GET /tasks/:id returns generic redacted error only.
    const atkRows = (await f.db.query<{ id: string; state: string }>(
      `SELECT id, state FROM ${f.db.schema}.tasks WHERE owner=$1`,
      [attackerOwner],
    )).rows;
    assert.equal(atkRows.length, 5);
    for (const row of atkRows) {
      assert.equal(row.state, 'failed');
      const seen = await gwGet('attacker-token', `/tasks/${row.id}`);
      assert.equal(seen.status, 200);
      assert.equal(seen.body.error, 'Change-subscription wake delivery failed');
      assert.equal(seen.body.result, null);
    }

    // 2. Also verify unscoped bare sessionMap WITHOUT sessionMapOwner rejects even victimOwner!
    const subUnscoped = await gwPost('victim-token', '/ontology/services/subscribe_changes', {
      requestId: 'victim-unscoped-bare',
      conversationId: 'unscoped-bare-key',
      types: ['Order'],
    });
    assert.equal(subUnscoped.status, 200);
    await victimGraph.create({ type: 'Order', id: 'ord-vic-0' }, { id: 'ord-vic-0', title: 'Vic 0', status: 'open' });
    assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);
    const unscopedMapWorker = createWorker(f.db, f.metadata, installedCapabilities, noopDriver, {
      FOUNDRY_AGENTS_API_URL: mock.baseUrl,
      FOUNDRY_AGENTS_API_TOKEN: 'worker-priv-token',
      FOUNDRY_AGENTS_SESSION_MAP: JSON.stringify({ 'unscoped-bare-key': victimActiveSession }),
    });
    assert.equal(await unscopedMapWorker.runOne('interactive'), true);
    assert.equal(mock.requests.length, 0, 'Bare sessionMap without sessionMapOwner must fail closed');

    // 3. Victim's own owner-scoped subscriptions deliver cleanly (nested active, composite 404, bare 409)
    //    AND live HTTP GET /tasks/:id redacts sessionId / remoteEventSeq / HTTP 404 / HTTP 409 for BOTH owner and memberAccess!
    const missingConversation = 'victim-conversation-404';
    const terminalConversation = 'victim-conversation-409';
    await gwPost('victim-token', '/ontology/services/subscribe_changes', {
      requestId: 'victim-active-sub',
      conversationId: 'victim-nested-conv',
      types: ['Shipment'],
    });
    await gwPost('victim-token', '/ontology/services/subscribe_changes', {
      requestId: 'victim-404-sub',
      conversationId: missingConversation,
      types: ['Shipment'],
    });
    await gwPost('victim-token', '/ontology/services/subscribe_changes', {
      requestId: 'victim-409-sub',
      conversationId: terminalConversation,
      types: ['Shipment'],
    });
    await victimGraph.create({ type: 'Shipment', id: 'ship-vic-1' }, { id: 'ship-vic-1', code: 'SH-VIC-1' });
    // Scan across all active subscriptions (5 attacker + 4 victim) so round-robin reaches all 3 new victim subscriptions.
    for (let i = 0; i < 9; i++) assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    const victimWorker = createWorker(f.db, f.metadata, installedCapabilities, noopDriver, {
      FOUNDRY_AGENTS_API_URL: mock.baseUrl,
      FOUNDRY_AGENTS_API_TOKEN: 'worker-priv-token',
      FOUNDRY_AGENTS_SESSION_MAP: JSON.stringify({
        [victimOwner]: { 'victim-nested-conv': victimActiveSession },
        [`${victimOwner}::${missingConversation}`]: victimMissingSession,
        [terminalConversation]: victimTerminalSession,
      }),
      FOUNDRY_AGENTS_SESSION_MAP_OWNER: victimOwner,
    });
    assert.equal(await victimWorker.runOne('interactive'), true);
    assert.equal(await victimWorker.runOne('interactive'), true);
    assert.equal(await victimWorker.runOne('interactive'), true);

    assert.equal(mock.sessions.get(victimActiveSession)!.events.length, 1);

    const victimTasks = (await f.db.query<Task>(
      `SELECT * FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id = ANY($2::text[])`,
      [victimOwner, ['victim-nested-conv', missingConversation, terminalConversation]],
    )).rows;
    const byConv = new Map(victimTasks.map(row => [row.conversation_id!, row]));

    // Completed wake: DB keeps full diagnostic receipt; GET /tasks/:id returns only safe summary { delivered: true, deliveryCount: 1 }!
    const okDb = byConv.get('victim-nested-conv')!;
    assert.equal(okDb.state, 'completed');
    const dbReceipt = okDb.result as ChangeWakeDeliveryReceipt;
    assert.equal(dbReceipt.sessionId, victimActiveSession);
    assert.equal(dbReceipt.deliveries[0]!.remoteEventSeq, 1);
    const publicMetadata = (task: Task) => ({
      id: task.id,
      conversationId: task.conversation_id,
      createdAt: task.created_at.toISOString(),
      updatedAt: task.updated_at.toISOString(),
    });

    for (const tok of ['victim-token', 'victim-member-token']) {
      const okHttp = await gwGet(tok, `/tasks/${okDb.id}`);
      assert.equal(okHttp.status, 200);
      assert.deepEqual(okHttp.body, {
        ...publicMetadata(okDb), state: 'completed', error: null,
        result: { delivered: true, deliveryCount: 1 },
      });
    }

    // Failed 404 & 409 wakes: DB retains operator diagnostics; GET /tasks/:id redacts HTTP 404 / 409 / sessionId for BOTH owner and memberAccess!
    for (const [conv, expectedDbPattern] of [
      [missingConversation, /HTTP 404/],
      [terminalConversation, /HTTP 409/],
    ] as const) {
      const failDb = byConv.get(conv)!;
      assert.equal(failDb.state, 'failed');
      assert.match(failDb.error ?? '', expectedDbPattern);

      for (const tok of ['victim-token', 'victim-member-token']) {
        const failHttp = await gwGet(tok, `/tasks/${failDb.id}`);
        assert.equal(failHttp.status, 200);
        assert.deepEqual(failHttp.body, {
          ...publicMetadata(failDb), state: 'failed', result: null,
          error: 'Change-subscription wake delivery failed',
        });
      }
    }
  } finally {
    if (server) {
      server.closeAllConnections?.();
      await new Promise<void>((resolve, reject) => server!.close(err => err ? reject(err) : resolve()));
    }
    await mock.close();
    await f.close();
  }
});

test('Regression [P1-R1]: non-loopback HTTPS hostname resolving to 127.0.0.1/::1 is blocked as SSRF and default transport pins verified DNS IP (no TOCTOU)', async () => {
  const f = await createBridgeDb();
  const mock = await startMockMdnAgentsServer();
  try {
    const graph = new Objects(f.db, f.model, f.access);
    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata);

    const sessionV4 = randomUUID();
    const sessionV6 = randomUUID();
    const sessionMixed = randomUUID();
    const sessionPinned = randomUUID();
    mock.addSession(sessionPinned);

    await subs.subscribe(f.access, f.model, { requestId: 'sub-p1r1-v4', conversationId: sessionV4, types: ['Order'] });
    await subs.subscribe(f.access, f.model, { requestId: 'sub-p1r1-v6', conversationId: sessionV6, types: ['Order'] });
    await subs.subscribe(f.access, f.model, { requestId: 'sub-p1r1-mixed', conversationId: sessionMixed, types: ['Order'] });
    await graph.create({ type: 'Order', id: 'ord-p1r1-1' }, { id: 'ord-p1r1-1', title: 'P1R1', status: 'open' });
    assert.equal(await subs.scanOne(true), true);
    assert.equal(await subs.scanOne(true), true);
    assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    const lookupCases: Array<{ conv: string; addresses: Array<{ address: string; family: number }> }> = [
      { conv: sessionV4, addresses: [{ address: '127.0.0.1', family: 4 }] },
      { conv: sessionV6, addresses: [{ address: '::1', family: 6 }] },
      { conv: sessionMixed, addresses: [{ address: '93.184.216.34', family: 4 }, { address: '127.0.0.1', family: 4 }] },
    ];

    for (const testCase of lookupCases) {
      // Pause the other two tasks so we run exactly this case deterministically.
      await f.db.query(
        `UPDATE ${f.db.schema}.tasks SET available_at = CASE WHEN conversation_id = $1 THEN now() - interval '1 second' ELSE now() + interval '10 minutes' END WHERE state = 'submitted'`,
        [testCase.conv],
      );
      let fetchCalls = 0;
      const ssrfWorker = new Worker(
        tasks,
        new MdnAgentsSessionBridge({
          baseUrl: 'https://evil.example.com',
          allowDirectUuid: true,
          db: f.db,
          dnsLookup: async () => testCase.addresses,
          fetchImpl: async () => {
            fetchCalls++;
            return new Response('[]', { status: 200 });
          },
        }),
      );
      assert.equal(await ssrfWorker.runOne(), true);
      assert.equal(fetchCalls, 0, `Non-loopback HTTPS resolving to ${JSON.stringify(testCase.addresses)} must be blocked before fetch`);
      const row = (await f.db.query<{ state: string; error: string | null }>(
        `SELECT state, error FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2`,
        [principal.owner, testCase.conv],
      )).rows[0]!;
      assert.equal(row.state, 'failed');
      assert.match(row.error ?? '', /restricted, private, loopback, or metadata/i);
    }

    // DNS pinning proof on default transport (NO custom fetchImpl):
    // Stateful dnsLookup returns 127.0.0.1 on call #1, then switches to 169.254.169.254 on call #2.
    // Default transport resolves ONCE, validates, and connects directly to pinned 127.0.0.1!
    const mockPort = new URL(mock.baseUrl).port;
    await subs.subscribe(f.access, f.model, { requestId: 'sub-p1r1-pinned', conversationId: sessionPinned, types: ['Shipment'] });
    await graph.create({ type: 'Shipment', id: 'ship-p1r1-1' }, { id: 'ship-p1r1-1', code: 'SH-PIN' });
    assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    let dnsCalls = 0;
    const pinnedWorker = new Worker(
      tasks,
      new MdnAgentsSessionBridge({
        baseUrl: `http://localhost:${mockPort}`,
        allowDirectUuid: true,
        db: f.db,
        dnsLookup: async () => {
          dnsCalls++;
          return dnsCalls === 1
            ? [{ address: '127.0.0.1', family: 4 }]
            : [{ address: '169.254.169.254', family: 4 }];
        },
      }),
    );
    assert.equal(await pinnedWorker.runOne(), true);
    assert.equal(dnsCalls, 1, 'Pinned default transport must resolve DNS exactly once per delivery');
    assert.equal(mock.sessions.get(sessionPinned)!.events.length, 1);
  } finally {
    await mock.close();
    await f.close();
  }
});

test('Regression [P2-R1]: repeated worker.stop() aborts hit cooperative refund cap with escalating backoff and terminate cleanly', async () => {
  const f = await createBridgeDb();
  const mock = await startMockMdnAgentsServer();
  try {
    const graph = new Objects(f.db, f.model, f.access);
    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata, { wakeMaxAttempts: 2 });

    const sessionId = randomUUID();
    mock.addSession(sessionId);
    await subs.subscribe(f.access, f.model, { requestId: 'sub-p2r1-cap', conversationId: sessionId, types: ['Order'] });
    await graph.create({ type: 'Order', id: 'ord-p2r1-1' }, { id: 'ord-p2r1-1', title: 'Cap Test', status: 'open' });
    assert.equal(await subs.scanOne(true), true);
    await makeTasksImmediatelyAvailable(f.db);

    const maxCooperativeRefunds = 3;
    const observedBackoffsMs: number[] = [];

    const runOneAbortedStop = async () => {
      let resolveInFlight!: () => void;
      const inFlight = new Promise<void>(resolve => { resolveInFlight = resolve; });
      const startedAt = Date.now();
      const abortWorker = new Worker(
        tasks,
        new MdnAgentsSessionBridge({
          baseUrl: mock.baseUrl,
          allowDirectUuid: true,
          db: f.db,
          maxAttempts: 2,
          maxCooperativeRefunds,
          initialRetryDelayMs: 50,
          maxRetryDelayMs: 5000,
          fetchImpl: async (_input, init) => {
            resolveInFlight();
            await new Promise<void>((_res, rej) => {
              init?.signal?.addEventListener('abort', () => rej(new DOMException('Aborted', 'AbortError')), { once: true });
            });
            throw new Error('unreachable');
          },
        }),
      );
      const runPromise = abortWorker.runOne();
      await inFlight;
      abortWorker.stop();
      assert.equal(await runPromise, true);
      const row = (await f.db.query<{ state: string; attempts: number; cooperative_refunds: number; available_at: Date; error: string | null }>(
        `SELECT state, attempts, cooperative_refunds, available_at, error FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2`,
        [principal.owner, sessionId],
      )).rows[0]!;
      observedBackoffsMs.push(row.available_at.getTime() - startedAt);
      return row;
    };

    // Stops 1..3 refund attempts (0) and increment cooperative_refunds 1..3 with escalating backoff.
    for (let i = 1; i <= maxCooperativeRefunds; i++) {
      const row = await runOneAbortedStop();
      assert.equal(row.state, 'submitted');
      assert.equal(row.attempts, 0, `Stop #${i} within cap must refund attempt`);
      assert.equal(row.cooperative_refunds, i);
      await makeTasksImmediatelyAvailable(f.db);
    }
    // Verify escalating backoff across refunds (50ms -> 100ms -> 200ms).
    assert.ok(observedBackoffsMs[2]! > observedBackoffsMs[0]!, `Expected escalating backoff, got ${JSON.stringify(observedBackoffsMs)}`);

    // Stop 4 exceeds refund cap (3) -> no longer refunded; attempt 1/2 is consumed.
    const afterCap1 = await runOneAbortedStop();
    assert.equal(afterCap1.state, 'submitted');
    assert.equal(afterCap1.attempts, 1, 'Stop after refund cap must consume normal attempt 1/2');
    assert.equal(afterCap1.cooperative_refunds, maxCooperativeRefunds);
    await makeTasksImmediatelyAvailable(f.db);

    // Stop 5 consumes attempt 2/2 -> task terminates cleanly as failed (dead-lettered, never loops forever!).
    const afterCap2 = await runOneAbortedStop();
    assert.equal(afterCap2.state, 'failed', 'Task must terminate cleanly after exhausting refunds + maxAttempts');
    assert.equal(afterCap2.attempts, 2);
    assert.equal(afterCap2.cooperative_refunds, maxCooperativeRefunds);
    assert.match(afterCap2.error ?? '', /exhausted 2\/2 attempts/);
    assert.match(afterCap2.error ?? '', /cooperative refund limit 3 reached/);
  } finally {
    await mock.close();
    await f.close();
  }
});

test('Regression [P2-R2]: public POST /tasks rejects reserved subscription: requestId (HTTP 400) so same-owner squatting can never wedge ChangeSubscriptions.scanOne()', async () => {
  const f = await createBridgeDb();
  const mock = await startMockMdnAgentsServer();
  let server: ReturnType<ReturnType<typeof createHostApp>['app']['listen']> | undefined;

  try {
    const ownerPrincipal: Principal = {
      owner: principal.owner,
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    };
    const memberPrincipal: Principal = {
      owner: principal.owner,
      scopes: ['tasks:read', 'tasks:write'],
      memberAccess: true,
    };
    const config = readConfig({
      DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
      EIGOS_AUTH_MODE: 'development',
      EIGOS_DEV_TOKEN: 'dev-unused-synthetic-token-0123456789abcdef',
    });
    const host = createHostApp(
      config,
      f.db,
      { ...f.capabilities, projectTaskResult: value => value },
      f.doc.id,
      async token => (token === 'member-token' ? memberPrincipal : ownerPrincipal),
    );
    server = host.app.listen(0, '127.0.0.1');
    await new Promise<void>(resolve => server!.once('listening', resolve));
    const { port } = server.address() as AddressInfo;
    const gatewayUrl = `http://127.0.0.1:${port}`;

    const graph = new Objects(f.db, f.model, f.access);
    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata);

    const sessionId = randomUUID();
    mock.addSession(sessionId);
    const sub = await subs.subscribe(f.access, f.model, {
      requestId: 'sub-p2r2-target',
      conversationId: 'owner-conv-p2r2',
      types: ['Order'],
    });

    // Restricted same-owner memberAccess principal attempts to squat on `subscription:<sub.id>:<position>` via live HTTP POST /tasks!
    for (const squatRequestId of [`subscription:${sub.id}:${sub.position}`, `SUBSCRIPTION:${sub.id}:${sub.position}`]) {
      const squatRes = await fetch(`${gatewayUrl}/tasks`, {
        method: 'POST',
        headers: { authorization: 'Bearer member-token', 'content-type': 'application/json' },
        body: JSON.stringify({
          requestId: squatRequestId,
          conversationId: 'owner-conv-p2r2',
          message: 'squat attempt',
        }),
      });
      assert.equal(squatRes.status, 400, `Squatting on ${squatRequestId} must be rejected with HTTP 400`);
    }

    // Now owner commits a real Order change -> ChangeSubscriptions.scanOne(true) advances position and submits the wake cleanly!
    await graph.create({ type: 'Order', id: 'ord-p2r2-1' }, { id: 'ord-p2r2-1', title: 'Not Wedged', status: 'open' });
    assert.equal(await subs.scanOne(true), true);

    const subRow = (await f.db.query<{ position: string }>(
      `SELECT position::text FROM ${f.db.schema}.change_subscriptions WHERE id=$1`,
      [sub.id],
    )).rows[0]!;
    assert.notEqual(subRow.position, sub.position, 'Subscription position must advance cleanly without wedging');

    await makeTasksImmediatelyAvailable(f.db);
    const worker = new Worker(
      tasks,
      new MdnAgentsSessionBridge({
        baseUrl: mock.baseUrl,
        sessionMap: { [principal.owner]: { 'owner-conv-p2r2': sessionId } },
        db: f.db,
      }),
    );
    assert.equal(await worker.runOne(), true);
    assert.equal(mock.sessions.get(sessionId)!.events.length, 1);
  } finally {
    if (server) {
      server.closeAllConnections?.();
      await new Promise<void>((resolve, reject) => server!.close(err => err ? reject(err) : resolve()));
    }
    await mock.close();
    await f.close();
  }
});

test('Private-network allowlist: fail-closed default, CIDR/host allowlists (IPv4/IPv6/K8s/internal), metadata hard-denial, and DNS rebinding rejection', async () => {
  const tenantId = '33333333-4444-4555-8666-777777777777';

  // 1. Default (unset allowlist) remains 100% fail-closed.
  for (const url of [
    'https://10.42.1.20:8443',
    'https://172.16.5.4:8443',
    'https://192.168.1.10:8443',
    'https://[fd12:3456::10]:8443',
    'https://agents.default.svc.cluster.local:8443',
    'https://agents.prod.internal:8443',
    'http://agents.example.com:8080',
    'http://10.42.1.20:8080',
  ]) {
    assert.throws(() => new MdnAgentsSessionBridge({ baseUrl: url }), `Default config must reject ${url}`);
  }
  // allowPrivateHttp alone without any private CIDR/host allowlist still fails closed.
  assert.throws(
    () => new MdnAgentsSessionBridge({ baseUrl: 'http://agents.example.com', allowPrivateHttp: true }),
    /must use https: for non-loopback/i,
  );
  assert.throws(
    () => new MdnAgentsSessionBridge({ baseUrl: 'http://10.42.1.20:8080', allowPrivateHttp: true }),
    /restricted, private, or metadata/i,
  );

  // Invalid CIDR and host rule syntax fail loudly at construction.
  for (const badCidr of ['10.0.0.1', '10.0.0.0/33', '10.0.0.0/-1', 'not-an-ip/24', 'fd00::/129']) {
    assert.throws(
      () => new MdnAgentsSessionBridge({ baseUrl: 'https://agents.example.com', allowedPrivateCidrs: [badCidr] }),
      /Invalid allowedPrivateCidrs/i,
      `Malformed CIDR ${badCidr} must throw`,
    );
  }
  for (const badHost of ['', '*', '*.', 'https://agents.internal', 'agents.internal/path', 'agents.*.internal', '10.0.0.5']) {
    assert.throws(
      () => new MdnAgentsSessionBridge({ baseUrl: 'https://agents.example.com', allowedPrivateHosts: [badHost] }),
      /Invalid allowedPrivateHosts/i,
      `Malformed host rule ${badHost} must throw`,
    );
  }

  // 2. Explicit CIDR/host allowlists accept valid private endpoints and reject non-allowlisted ones.
  assert.ok(
    new MdnAgentsSessionBridge({
      baseUrl: 'https://10.42.1.20:8443',
      allowedPrivateCidrs: ['10.42.0.0/16'],
    }) instanceof MdnAgentsSessionBridge,
  );
  assert.ok(
    new MdnAgentsSessionBridge({
      baseUrl: 'https://[fd12:3456::10]:8443',
      allowedPrivateCidrs: ['fd12:3456::/48'],
    }) instanceof MdnAgentsSessionBridge,
  );
  // Plain HTTP to allowlisted private IP requires explicit allowPrivateHttp: true.
  assert.throws(
    () => new MdnAgentsSessionBridge({
      baseUrl: 'http://10.42.1.20:8080',
      allowedPrivateCidrs: ['10.42.0.0/16'],
    }),
    /must use https: for non-loopback/i,
  );
  assert.ok(
    new MdnAgentsSessionBridge({
      baseUrl: 'http://10.42.1.20:8080',
      allowedPrivateCidrs: ['10.42.0.0/16'],
      allowPrivateHttp: true,
    }) instanceof MdnAgentsSessionBridge,
  );
  // Non-allowlisted private IPs are still rejected.
  for (const deniedUrl of ['https://10.99.1.20:8443', 'https://172.16.0.5:8443', 'https://192.168.1.5:8443', 'https://[fd99::1]:8443']) {
    assert.throws(
      () => new MdnAgentsSessionBridge({
        baseUrl: deniedUrl,
        allowedPrivateCidrs: ['10.42.0.0/16', 'fd12:3456::/48'],
      }),
      /restricted, private, or metadata/i,
      `Non-allowlisted private IP ${deniedUrl} must be rejected`,
    );
  }
  // K8s .svc.cluster.local and .internal allowlisting via exact or wildcard suffix.
  assert.ok(
    new MdnAgentsSessionBridge({
      baseUrl: 'https://agents.default.svc.cluster.local:8443',
      allowedPrivateHosts: ['*.svc.cluster.local'],
    }) instanceof MdnAgentsSessionBridge,
  );
  assert.ok(
    new MdnAgentsSessionBridge({
      baseUrl: 'https://agents.prod.internal:8443',
      allowedPrivateHosts: ['agents.prod.internal'],
    }) instanceof MdnAgentsSessionBridge,
  );
  assert.throws(
    () => new MdnAgentsSessionBridge({
      baseUrl: 'https://other.prod.internal:8443',
      allowedPrivateHosts: ['agents.prod.internal'],
    }),
    /local or metadata hostnames/i,
  );
  assert.throws(
    () => new MdnAgentsSessionBridge({
      baseUrl: 'http://agents.default.svc.cluster.local:8080',
      allowedPrivateHosts: ['*.svc.cluster.local'],
    }),
    /must use https: for non-loopback/i,
  );
  assert.ok(
    new MdnAgentsSessionBridge({
      baseUrl: 'http://agents.default.svc.cluster.local:8080',
      allowedPrivateHosts: ['*.svc.cluster.local'],
      allowPrivateHttp: true,
    }) instanceof MdnAgentsSessionBridge,
  );

  // 3. HARD UNCONDITIONAL metadata & link-local denial override even with overly broad allowlists!
  const overlyBroadOptions = {
    allowedPrivateCidrs: ['0.0.0.0/0', '169.254.0.0/16', '::/0', 'fe80::/10', 'fd00::/8'],
    allowedPrivateHosts: ['*.internal', '*.google.internal', 'metadata.google.internal', 'metadata', 'instance-data.ec2.internal'],
    allowPrivateHttp: true,
  };
  for (const blockedUrl of [
    'https://169.254.169.254',
    'http://169.254.169.254',
    'https://169.254.170.2',
    'https://100.100.100.200',
    'https://[fe80::1]',
    'https://[fd00:ec2::254]',
    'https://[::ffff:169.254.169.254]',
    'https://metadata.google.internal',
    'http://metadata.google.internal',
    'https://metadata',
    'https://instance-data.ec2.internal',
    // Public IP (including IPv4-mapped IPv6) over plain HTTP must still be rejected even with 0.0.0.0/0, ::/0 + allowPrivateHttp: true!
    'http://93.184.216.34',
    'http://[::ffff:93.184.216.34]',
  ]) {
    assert.throws(
      () => new MdnAgentsSessionBridge({ baseUrl: blockedUrl, ...overlyBroadOptions }),
      `Overly broad allowlist must STILL unconditionally block ${blockedUrl}`,
    );
  }

  // 4. Environment configuration wiring (MDN_FOUNDRY_AGENTS_BRIDGE_* and FOUNDRY_AGENTS_*).
  const envConfigured = configuredMdnAgentsSessionBridge({
    MDN_FOUNDRY_AGENTS_API_URL: 'https://agents.default.svc.cluster.local:8443',
    MDN_FOUNDRY_AGENTS_BRIDGE_ALLOWED_CIDRS: '10.96.0.0/12, fd12:3456::/48',
    MDN_FOUNDRY_AGENTS_BRIDGE_ALLOWED_HOSTS: '*.svc.cluster.local, agents.prod.internal',
  });
  assert.ok(envConfigured instanceof MdnAgentsSessionBridge);
  assert.throws(
    () => configuredMdnAgentsSessionBridge({
      MDN_FOUNDRY_AGENTS_API_URL: 'https://metadata.google.internal',
      MDN_FOUNDRY_AGENTS_BRIDGE_ALLOWED_CIDRS: '0.0.0.0/0',
      MDN_FOUNDRY_AGENTS_BRIDGE_ALLOWED_HOSTS: '*.internal, metadata.google.internal',
    }),
    /local or metadata hostnames/i,
  );
  // Canonical FOUNDRY_AGENTS_* takes precedence over MDN_FOUNDRY_AGENTS_BRIDGE_*.
  assert.throws(
    () => configuredMdnAgentsSessionBridge({
      FOUNDRY_AGENTS_API_URL: 'https://10.42.1.20:8443',
      FOUNDRY_AGENTS_ALLOWED_CIDRS: '10.99.0.0/16',
      MDN_FOUNDRY_AGENTS_BRIDGE_ALLOWED_CIDRS: '10.42.0.0/16',
    }),
    /restricted, private, or metadata/i,
  );

  // 5. Runtime DNS resolution, header preservation, non-allowlisted private IP rejection,
  //    metadata hard-denial override, and DNS rebinding rejection across retries.
  const f = await createBridgeDb();
  try {
    const graph = new Objects(f.db, f.model, f.access);
    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks, undefined, f.metadata);

    const makeWakeTask = async (convId: string, orderId: string) => {
      // Cancel earlier test subscriptions so scanOne(true) runs in O(1) for each case.
      await f.db.query(
        `UPDATE ${f.db.schema}.change_subscriptions SET cancelled_at = now() WHERE owner=$1 AND cancelled_at IS NULL`,
        [principal.owner],
      );
      await subs.subscribe(f.access, f.model, { requestId: `sub-${orderId}`, conversationId: convId, types: ['Order'] });
      await graph.create({ type: 'Order', id: orderId }, { id: orderId, title: orderId, status: 'open' });
      assert.equal(await subs.scanOne(true), true);
      await f.db.query(
        `UPDATE ${f.db.schema}.tasks SET available_at = CASE WHEN conversation_id = $1 THEN now() - interval '1 second' ELSE now() + interval '10 minutes' END WHERE state = 'submitted'`,
        [convId],
      );
    };

    const okFetch = (expectedSession: string, capturedHeaders: Headers[]) => async (_input: string | URL | Request, init?: RequestInit) => {
      const headers = new Headers(init?.headers);
      capturedHeaders.push(headers);
      const parsedBody = JSON.parse(String(init?.body)) as MdnAgentsSendSessionEventsRequest;
      const events: MdnAgentsSessionEventResponse[] = parsedBody.events.map((ev, i) => ({
        id: deriveMdnAgentsWakeEventId(expectedSession, ev.idempotency_key),
        session_id: expectedSession,
        seq: i + 1,
        event_type: ev.type,
      }));
      return new Response(JSON.stringify(events), { status: 200, headers: { 'content-type': 'application/json' } });
    };

    // 5a. K8s .svc.cluster.local + IPv4 CIDR acceptance & auth header preservation.
    const k8sSession = randomUUID();
    await makeWakeTask(k8sSession, 'ord-priv-k8s-v4');
    const k8sHeaders: Headers[] = [];
    const k8sWorker = new Worker(
      tasks,
      new MdnAgentsSessionBridge({
        baseUrl: 'https://agents.default.svc.cluster.local:8443',
        authToken: 'vpc-secret-token',
        tenantId,
        subject: 'foundry-k8s-bridge',
        allowDirectUuid: true,
        allowedPrivateHosts: ['*.svc.cluster.local'],
        allowedPrivateCidrs: ['10.96.0.0/12'],
        db: f.db,
        dnsLookup: async () => [{ address: '10.96.12.34', family: 4 }],
        fetchImpl: okFetch(k8sSession, k8sHeaders),
      }),
    );
    assert.equal(await k8sWorker.runOne(), true);
    assert.equal(k8sHeaders.length, 1);
    assert.equal(k8sHeaders[0]!.get('authorization'), 'Bearer vpc-secret-token');
    assert.equal(k8sHeaders[0]!.get('x-mdn-agents-tenant-id'), tenantId);
    assert.equal(k8sHeaders[0]!.get('x-mdn-agents-subject'), 'foundry-k8s-bridge');
    assert.match(k8sHeaders[0]!.get('idempotency-key') ?? '', /^foundry-wake:v1:[0-9a-f]{64}$/);

    // 5b. Internal .internal host + IPv6 ULA CIDR acceptance.
    const v6Session = randomUUID();
    await makeWakeTask(v6Session, 'ord-priv-v6');
    const v6Headers: Headers[] = [];
    const v6Worker = new Worker(
      tasks,
      new MdnAgentsSessionBridge({
        baseUrl: 'https://agents.prod.internal:8443',
        authToken: 'v6-secret-token',
        allowDirectUuid: true,
        allowedPrivateHosts: ['agents.prod.internal'],
        allowedPrivateCidrs: ['fd12:3456::/48'],
        db: f.db,
        dnsLookup: async () => [{ address: 'fd12:3456::42', family: 6 }],
        fetchImpl: okFetch(v6Session, v6Headers),
      }),
    );
    assert.equal(await v6Worker.runOne(), true);
    assert.equal(v6Headers.length, 1);
    assert.equal(v6Headers[0]!.get('authorization'), 'Bearer v6-secret-token');

    // 5c. Host allowlisted WITHOUT CIDR filter permits standard RFC1918/ULA private IPs, still blocks metadata/loopback.
    const hostOnlySession = randomUUID();
    await makeWakeTask(hostOnlySession, 'ord-priv-host-only');
    const hostOnlyHeaders: Headers[] = [];
    const hostOnlyWorker = new Worker(
      tasks,
      new MdnAgentsSessionBridge({
        baseUrl: 'https://agents.default.svc.cluster.local:8443',
        allowDirectUuid: true,
        allowedPrivateHosts: ['*.svc.cluster.local'],
        db: f.db,
        dnsLookup: async () => [{ address: '172.20.14.9', family: 4 }],
        fetchImpl: okFetch(hostOnlySession, hostOnlyHeaders),
      }),
    );
    assert.equal(await hostOnlyWorker.runOne(), true);
    assert.equal(hostOnlyHeaders.length, 1);

    // 5d. Non-allowlisted private IP (when CIDR allowlist is configured) is rejected before fetch.
    const outsideCidrSession = randomUUID();
    await makeWakeTask(outsideCidrSession, 'ord-priv-outside');
    let outsideFetchCalls = 0;
    const outsideWorker = new Worker(
      tasks,
      new MdnAgentsSessionBridge({
        baseUrl: 'https://agents.default.svc.cluster.local:8443',
        allowDirectUuid: true,
        allowedPrivateHosts: ['*.svc.cluster.local'],
        allowedPrivateCidrs: ['10.96.0.0/12'],
        db: f.db,
        dnsLookup: async () => [{ address: '192.168.99.5', family: 4 }],
        fetchImpl: async () => {
          outsideFetchCalls++;
          return new Response('[]', { status: 200 });
        },
      }),
    );
    assert.equal(await outsideWorker.runOne(), true);
    assert.equal(outsideFetchCalls, 0);
    const outsideRow = (await f.db.query<{ state: string; error: string | null }>(
      `SELECT state, error FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2`,
      [principal.owner, outsideCidrSession],
    )).rows[0]!;
    assert.equal(outsideRow.state, 'failed');
    assert.match(outsideRow.error ?? '', /restricted, private, loopback, or metadata/i);

    // 5e. Metadata & link-local IPs resolved via DNS are ALWAYS hard-denied even under overly broad CIDRs.
    const hardDeniedAddresses: Array<{ label: string; addresses: Array<{ address: string; family: number }> }> = [
      { label: 'imds-v4', addresses: [{ address: '169.254.169.254', family: 4 }] },
      { label: 'link-local-v4', addresses: [{ address: '169.254.10.20', family: 4 }] },
      { label: 'link-local-v6', addresses: [{ address: 'fe80::1', family: 6 }] },
      { label: 'imds-v6', addresses: [{ address: 'fd00:ec2::254', family: 6 }] },
      { label: 'mapped-imds', addresses: [{ address: '::ffff:169.254.169.254', family: 6 }] },
      { label: 'loopback-v4', addresses: [{ address: '127.0.0.1', family: 4 }] },
      { label: 'loopback-v6', addresses: [{ address: '::1', family: 6 }] },
      { label: 'mixed-good-and-imds', addresses: [{ address: '10.96.12.34', family: 4 }, { address: '169.254.169.254', family: 4 }] },
    ];
    for (const tc of hardDeniedAddresses) {
      const denySession = randomUUID();
      await makeWakeTask(denySession, `ord-deny-${tc.label}`);
      let fetchCalls = 0;
      const denyWorker = new Worker(
        tasks,
        new MdnAgentsSessionBridge({
          baseUrl: 'https://agents.prod.internal:8443',
          allowDirectUuid: true,
          ...overlyBroadOptions,
          db: f.db,
          dnsLookup: async () => tc.addresses,
          fetchImpl: async () => {
            fetchCalls++;
            return new Response('[]', { status: 200 });
          },
        }),
      );
      assert.equal(await denyWorker.runOne(), true);
      assert.equal(fetchCalls, 0, `Hard-denied DNS result ${tc.label} must never reach fetch`);
      const row = (await f.db.query<{ state: string }>(
        `SELECT state FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2`,
        [principal.owner, denySession],
      )).rows[0]!;
      assert.equal(row.state, 'failed');
    }

    // 5f. Plain HTTP with allowPrivateHttp: true still blocks public internet DNS resolutions (including IPv4-mapped IPv6).
    for (const [label, addr] of [
      ['v4', { address: '93.184.216.34', family: 4 }],
      ['mapped-v6', { address: '::ffff:93.184.216.34', family: 6 }],
    ] as const) {
      const pubHttpSession = randomUUID();
      await makeWakeTask(pubHttpSession, `ord-priv-pub-http-${label}`);
      let pubHttpFetchCalls = 0;
      const pubHttpWorker = new Worker(
        tasks,
        new MdnAgentsSessionBridge({
          baseUrl: 'http://agents.vpc.example.com:8080',
          allowDirectUuid: true,
          allowedPrivateCidrs: ['0.0.0.0/0', '::/0'],
          allowPrivateHttp: true,
          db: f.db,
          dnsLookup: async () => [addr],
          fetchImpl: async () => {
            pubHttpFetchCalls++;
            return new Response('[]', { status: 200 });
          },
        }),
      );
      assert.equal(await pubHttpWorker.runOne(), true);
      assert.equal(pubHttpFetchCalls, 0, `Plain HTTP must never reach public internet IP (${label}) even with allowPrivateHttp: true`);
    }

    // 5g. DNS rebinding between retry attempt 1 (allowlisted private IP -> 503) and attempt 2 (rebound to 169.254.169.254 -> denied!).
    const rebindSession = randomUUID();
    await makeWakeTask(rebindSession, 'ord-priv-rebind');
    let rebindLookupCount = 0;
    let rebindFetchCount = 0;
    const rebindWorker = new Worker(
      tasks,
      new MdnAgentsSessionBridge({
        baseUrl: 'https://agents.default.svc.cluster.local:8443',
        allowDirectUuid: true,
        allowedPrivateHosts: ['*.svc.cluster.local'],
        allowedPrivateCidrs: ['10.96.0.0/12'],
        db: f.db,
        initialRetryDelayMs: 10,
        maxRetryDelayMs: 20,
        dnsLookup: async () => {
          rebindLookupCount++;
          return rebindLookupCount === 1
            ? [{ address: '10.96.12.34', family: 4 }]
            : [{ address: '169.254.169.254', family: 4 }];
        },
        fetchImpl: async () => {
          rebindFetchCount++;
          return new Response('{"error":"busy"}', { status: 503, headers: { 'retry-after': '0' } });
        },
      }),
    );
    assert.equal(await rebindWorker.runOne(), true);
    assert.equal(rebindLookupCount, 1);
    assert.equal(rebindFetchCount, 1);
    await delay(25);
    await f.db.query(
      `UPDATE ${f.db.schema}.tasks SET available_at = now() - interval '1 second' WHERE owner=$1 AND conversation_id=$2`,
      [principal.owner, rebindSession],
    );
    assert.equal(await rebindWorker.runOne(), true);
    assert.equal(rebindLookupCount, 2);
    assert.equal(rebindFetchCount, 1, 'Rebound metadata IP on retry attempt 2 must be blocked before fetch');
    const rebindRow = (await f.db.query<{ state: string; error: string | null }>(
      `SELECT state, error FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2`,
      [principal.owner, rebindSession],
    )).rows[0]!;
    assert.equal(rebindRow.state, 'failed');
    assert.match(rebindRow.error ?? '', /restricted, private, loopback, or metadata/i);

    // 5h. Default transport (NO custom fetchImpl) pins the verified private IP with strictly one DNS lookup.
    const pinnedPrivSession = randomUUID();
    await makeWakeTask(pinnedPrivSession, 'ord-priv-pinned-default');
    let pinnedPrivDnsCalls = 0;
    const pinnedPrivWorker = new Worker(
      tasks,
      new MdnAgentsSessionBridge({
        baseUrl: 'https://agents.default.svc.cluster.local:1',
        allowDirectUuid: true,
        allowedPrivateHosts: ['*.svc.cluster.local'],
        allowedPrivateCidrs: ['10.96.0.0/12'],
        db: f.db,
        maxAttempts: 1,
        requestTimeoutMs: 250,
        dnsLookup: async () => {
          pinnedPrivDnsCalls++;
          return pinnedPrivDnsCalls === 1
            ? [{ address: '10.96.12.34', family: 4 }]
            : [{ address: '169.254.169.254', family: 4 }];
        },
      }),
    );
    assert.equal(await pinnedPrivWorker.runOne(), true);
    assert.equal(pinnedPrivDnsCalls, 1, 'Default transport must resolve allowlisted private host strictly once per attempt');
    const pinnedPrivRow = (await f.db.query<{ state: string; error: string | null }>(
      `SELECT state, error FROM ${f.db.schema}.tasks WHERE owner=$1 AND conversation_id=$2`,
      [principal.owner, pinnedPrivSession],
    )).rows[0]!;
    assert.equal(pinnedPrivRow.state, 'failed');
    assert.match(pinnedPrivRow.error ?? '', /exhausted 1\/1 attempts/);
  } finally {
    await f.close();
  }
});

function wakeConfig(baseUrl: string) {
  const tenant = randomUUID();
  const company = {
    ontology: 'MDNCompany', source_subject: 'mdn-company-readonly-wake', tenant_id: tenant,
    owner: principal.owner, session_id: randomUUID(),
    subscriptions: [{ id: String(randomUUID()), conversation_id: 'orders', after: '0' }],
  };
  const personal = {
    ontology: 'PersonalLife', source_subject: 'mdn-personal-readonly-wake', tenant_id: tenant,
    owner: principal.owner, session_id: randomUUID(),
    subscriptions: [{ id: randomUUID(), conversation_id: 'private', after: '0' }],
  };
  const sessions = { orders: company.session_id, private: personal.session_id, machinery: randomUUID() };
  const env = {
    FOUNDRY_AGENTS_API_URL: baseUrl,
    FOUNDRY_AGENTS_TENANT_ID: tenant,
    FOUNDRY_AGENTS_API_TOKEN: 'legacy-synthetic',
    FOUNDRY_AGENTS_SUBJECT: 'legacy-machinery',
    FOUNDRY_AGENTS_COMPANY_READONLY_WAKE_TOKEN: Buffer.alloc(32, 1).toString('base64url'),
    FOUNDRY_AGENTS_PERSONAL_READONLY_WAKE_TOKEN: Buffer.alloc(32, 2).toString('base64url'),
    FOUNDRY_AGENTS_SESSION_MAP: JSON.stringify({ [principal.owner]: sessions }),
    FOUNDRY_AGENTS_READONLY_WAKE_BINDINGS: JSON.stringify([company, personal]),
  };
  return { env, sessions, company, personal };
}

test('Read-only routing requires distinct credentials and unambiguous scoped bindings before startup', () => {
  const { env, sessions, company, personal } = wakeConfig('http://127.0.0.1:12345');
  const secret = env.FOUNDRY_AGENTS_COMPANY_READONLY_WAKE_TOKEN;
  const invalid = (changes: Record<string, string | undefined>) => assert.throws(
    () => configuredMdnAgentsSessionBridge({ ...env, ...changes }),
    error => error instanceof Error && !error.message.includes(secret),
  );
  assert.ok(configuredMdnAgentsSessionBridge(env));
  assert.ok(configuredMdnAgentsSessionBridge({
    ...env, FOUNDRY_AGENTS_READONLY_WAKE_BINDINGS: JSON.stringify([company]),
    FOUNDRY_AGENTS_PERSONAL_READONLY_WAKE_TOKEN: undefined,
  }));
  invalid({ FOUNDRY_AGENTS_API_URL: undefined });
  invalid({ FOUNDRY_AGENTS_READONLY_WAKE_BINDINGS: undefined });
  invalid({ FOUNDRY_AGENTS_READONLY_WAKE_BINDINGS: secret });
  invalid({ FOUNDRY_AGENTS_COMPANY_READONLY_WAKE_TOKEN: undefined });
  invalid({ FOUNDRY_AGENTS_COMPANY_READONLY_WAKE_TOKEN: 'short' });
  invalid({ FOUNDRY_AGENTS_COMPANY_READONLY_WAKE_TOKEN: secret + '==' });
  invalid({ FOUNDRY_AGENTS_PERSONAL_READONLY_WAKE_TOKEN: secret });
  invalid({ FOUNDRY_AGENTS_API_TOKEN: secret });
  invalid({ FOUNDRY_AGENTS_SUBJECT: personal.source_subject });
  invalid({ FOUNDRY_AGENTS_TENANT_ID: randomUUID() });
  invalid({ FOUNDRY_AGENTS_SESSION_MAP: undefined, FOUNDRY_AGENTS_ALLOW_DIRECT_UUID: 'true' });
  invalid({ FOUNDRY_AGENTS_SESSION_MAP: JSON.stringify({ [principal.owner]: sessions, [principal.owner + '::orders']: sessions.orders }) });
  invalid({ FOUNDRY_AGENTS_SESSION_MAP: JSON.stringify({ [principal.owner]: { ...sessions, orders: sessions.machinery } }) });
  for (const bindings of [
    [], [company], [company, company], [company, { ...personal, source_subject: company.source_subject }],
    [company, { ...personal, session_id: company.session_id }],
    [company, { ...personal, subscriptions: [{ ...personal.subscriptions[0], id: company.subscriptions[0]!.id }] }],
    [{ ...company, subscriptions: [...company.subscriptions, ...company.subscriptions] }, personal],
    [{ ...company, owner: 'somebody-else' }, personal], [{ ...company, token: secret }, personal],
  ]) invalid({ FOUNDRY_AGENTS_READONLY_WAKE_BINDINGS: JSON.stringify(bindings) });
});

test('Read-only startup checks the gateway owner and UTF-8 conversation limits with matching session maps', () => {
  const { env, company } = wakeConfig('http://127.0.0.1:12345');
  const configure = (owner: string, conversation_id: string) => configuredMdnAgentsSessionBridge({
    ...env,
    FOUNDRY_AGENTS_PERSONAL_READONLY_WAKE_TOKEN: undefined,
    FOUNDRY_AGENTS_READONLY_WAKE_BINDINGS: JSON.stringify([{
      ...company, owner, subscriptions: [{ ...company.subscriptions[0], conversation_id }],
    }]),
    FOUNDRY_AGENTS_SESSION_MAP: JSON.stringify({ [owner]: { [conversation_id]: company.session_id } }),
  });
  const atLimit = '单'.repeat(85) + 'a';
  assert.ok(configure('owner 1', atLimit));
  assert.throws(() => configure('所有者', 'orders'), /Invalid read-only wake/);
  assert.throws(() => configure('owner 1', atLimit + 'b'), /Invalid read-only wake/);
  assert.throws(() => configure('owner 1', 'order\u200bs'), /Invalid read-only wake/);
});

test('Read-only delivery isolates domains and legacy machinery, rejects mixed batches and retries only on the bound route', async t => {
  const mock = await startMockMdnAgentsServer();
  t.after(() => mock.close());
  const { env, sessions, company, personal } = wakeConfig(mock.baseUrl);
  for (const session of Object.values(sessions)) mock.addSession(session);
  const c = await createBridgeDb(company.ontology);
  t.after(() => c.close());
  const p = await createBridgeDb(personal.ontology);
  t.after(() => p.close());
  const prepare = async (f: typeof c, binding: typeof company) => {
    const tasks = new Tasks(f.db, f.metadata);
    const planner = new MachineryWatchPlanner(f.db, f.metadata, new MachineryExecution(f.db, f.capabilities.actions));
    const subs = new ChangeSubscriptions(f.db, tasks, planner, f.metadata);
    const graph = new Objects(f.db, f.model, f.access);
    const order = { type: 'Order', id: 'fixture' };
    await graph.create(order, { id: order.id, title: 'Synthetic', status: 'open' });
    const sub = binding.subscriptions[0]!;
    const current = await subs.subscribe(f.access, f.model, {
      requestId: 'watch-types', conversationId: sub.conversation_id, types: ['Order'],
    });
    binding.subscriptions = [{ ...sub, id: current.id, after: current.position }];
    if (f === c) await subs.watchMachinery(f.access, f.model, {
      requestId: 'watch-machinery', conversationId: 'machinery', object: order,
    });
    await graph.edit(order, (await graph.read(order)).revision, { status: 'approved' });
    assert.ok(await subs.scanOne(true));
    if (f === c) assert.ok(await subs.scanOne(true));
    await makeTasksImmediatelyAvailable(f.db);
    return { tasks, subs };
  };
  const { tasks, subs } = await prepare(c, company);
  const { tasks: personalTasks } = await prepare(p, personal);
  env.FOUNDRY_AGENTS_READONLY_WAKE_BINDINGS = JSON.stringify([company, personal]);
  const bridge = configuredMdnAgentsSessionBridge(env, c.db)!;
  const worker = new Worker(tasks, bridge);
  assert.ok(await worker.runOne());
  assert.ok(await worker.runOne());
  const checkRequest = (request: RecordedRequest, session: string, subject: string, token: string) => {
    assert.equal(request.path, '/api/sessions/' + session + '/events');
    assert.equal(request.headers['x-foundry-owner'], principal.owner);
    assert.equal(request.headers['x-mdn-agents-tenant-id'], company.tenant_id);
    assert.equal(request.headers['x-mdn-agents-subject'], subject);
    assert.ok(request.headers.authorization === 'Bearer ' + token);
  };
  assert.equal(mock.requests.length, 2);
  checkRequest(mock.requests.find(r => r.path.includes(sessions.machinery))!, sessions.machinery,
    env.FOUNDRY_AGENTS_SUBJECT, env.FOUNDRY_AGENTS_API_TOKEN);
  checkRequest(mock.requests.find(r => r.path.includes(sessions.orders))!, sessions.orders,
    company.source_subject, env.FOUNDRY_AGENTS_COMPANY_READONLY_WAKE_TOKEN);
  assert.equal(mock.sessions.get(sessions.machinery)!.events[0]!.event_type, FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE);

  mock.scriptedResponses.push({ kind: 'commit_then_fail', status: 503, body: {} });
  const personalWorker = () => new Worker(personalTasks, configuredMdnAgentsSessionBridge(env, p.db)!);
  assert.ok(await personalWorker().runOne());
  await makeTasksImmediatelyAvailable(p.db);
  assert.ok(await personalWorker().runOne());
  const [retry] = (await p.db.query<Task>(`SELECT * FROM ${p.db.schema}.tasks`)).rows;
  assert.equal(retry!.state, 'completed');
  assert.equal(retry!.attempts, 2);
  assert.equal(mock.requests.length, 4);
  for (const request of mock.requests.slice(2)) {
    checkRequest(request, sessions.private, personal.source_subject, env.FOUNDRY_AGENTS_PERSONAL_READONLY_WAKE_TOKEN);
  }
  assert.deepEqual(mock.requests[2], mock.requests[3]);
  assert.equal(mock.sessions.get(sessions.private)!.loopAdvanceCount, 1);

  const active = (await c.db.query<Task>(`SELECT * FROM ${c.db.schema}.tasks WHERE conversation_id='orders'`)).rows[0]!;
  const machine = (await c.db.query<Task>(`SELECT * FROM ${c.db.schema}.tasks WHERE conversation_id='machinery'`)).rows[0]!;
  const signal = new AbortController().signal;
  const deny = async (task: Task, target = bridge) => assert.rejects(target.deliverTask(task, signal),
    error => error instanceof PermanentDeliveryError && error.code === 'unauthorized_wake');
  await deny({ ...active, ontology: personal.ontology });
  await deny({ ...active, ontology: undefined });
  await deny({ ...active, owner: 'other' });
  const other = await subs.subscribe(c.access, c.model, { requestId: 'unbound', conversationId: 'orders', types: ['Order'] });
  const wake = JSON.parse(active.input.message);
  const simulate = (...messages: unknown[]) => ({
    ...active, id: randomUUID(), input: { ...active.input, message: messages.map(x => JSON.stringify(x)).join('\n') },
  });
  const unbound = { ...wake, subscription: other.id };
  await deny(simulate(unbound));
  await deny(simulate(wake, unbound));
  await deny(simulate(wake, { ...JSON.parse(machine.input.message), subscription: wake.subscription }));
  // Even a valid legacy route cannot accept a relabelled ontology subscription.
  await deny(simulate({ ...JSON.parse(machine.input.message), subscription: other.id }), configuredMdnAgentsSessionBridge({
    ...env, FOUNDRY_AGENTS_READONLY_WAKE_BINDINGS: JSON.stringify([personal]),
    FOUNDRY_AGENTS_COMPANY_READONLY_WAKE_TOKEN: undefined,
  }, c.db)!);
  await deny(simulate({ ...wake, commits: { after: '0', through: wake.commits.through } }));
  await deny(simulate({ ...wake, commits: { after: wake.commits.after, through: wake.commits.after } }));
  await deny(simulate({ ...wake, types: [] }));
  await deny(machine, configuredMdnAgentsSessionBridge({
    ...env, FOUNDRY_AGENTS_SESSION_MAP: JSON.stringify({ [principal.owner]: { ...sessions, machinery: sessions.orders } }),
  }, c.db)!);
  assert.equal(mock.requests.length, 4, 'No unauthorized batch left the bridge');
  mock.scriptedResponses.push({ kind: 'http', status: 403, body: { echo: env.FOUNDRY_AGENTS_COMPANY_READONLY_WAKE_TOKEN } });
  await assert.rejects(bridge.deliverTask(active, signal),
    error => error instanceof PermanentDeliveryError && error.status === 403 && !error.message.includes(env.FOUNDRY_AGENTS_COMPANY_READONLY_WAKE_TOKEN));
  assert.equal(mock.requests.length, 5, 'Rejected credential must not fall back to legacy');
  assert.equal(mock.sessionCreationCalls, 0);
});
