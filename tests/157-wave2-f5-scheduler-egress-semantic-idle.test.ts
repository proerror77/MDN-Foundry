import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import { MCP_AGENT_CORE_TOOLS } from '../apps/gateway/mcp-profiles.js';
import { createWorker } from '../apps/worker/start.js';
import { InvalidInput, type Principal } from '../packages/core/identity.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation } from '../packages/runtime/automation.js';
import { ChangeSubscriptions } from '../packages/runtime/change-subscriptions.js';
import {
  DataHealthEngine,
  DataHealthScheduler,
  UnresolvedDataHealthDeliveriesError,
  type DataHealthScheduledAlertEvent,
} from '../packages/runtime/data-health.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import type { VersionedFunction } from '../packages/runtime/functions.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { ModelEgress } from '../packages/runtime/model-egress.js';
import { NotificationEgressDispatcher } from '../packages/runtime/notification-egress.js';
import { Objects } from '../packages/runtime/objects.js';
import { ObservationInterests } from '../packages/runtime/observation-interests.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { ProviderBudgetExceeded } from '../packages/runtime/provider-budgets.js';
import { QuarantineService } from '../packages/runtime/quarantine.js';
import { SemanticIndexer } from '../packages/runtime/semantic-indexer.js';
import {
  applyPgvectorHnswEfSearch,
  enablePgvectorHnswIndex,
  probePgvectorHnswCapability,
} from '../packages/runtime/semantic-pgvector.js';
import { SemanticSearch } from '../packages/runtime/semantic.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import type { WorkflowLlmDriver } from '../packages/runtime/workflow-llm.js';

const ownerA: Principal = {
  owner: 'f5-owner-alpha',
  scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write', 'tasks:read', 'tasks:write'],
};

const ownerB: Principal = {
  owner: 'f5-owner-beta',
  scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write', 'tasks:read', 'tasks:write'],
};

function buildTestOntology(
  extraFunctions: OntologyDocument['functionTypes'] = [],
  options?: { withMachinery?: boolean },
): OntologyDocument {
  const doc: OntologyDocument = {
    id: 'Wave2F5Closeout',
    version: '1',
    objectTypes: [
      {
        apiName: 'OperationalNote',
        displayName: 'Operational Note',
        description: 'Operational note for F5 scheduler, semantic batching, and idle churn testing',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'Note ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          body: { description: 'Body text', schema: { type: 'string' }, required: true },
          status: {
            description: 'Lifecycle status',
            schema: { type: 'string', enum: ['open', 'triaged', 'closed'] },
            required: true,
          },
          dueAt: { description: 'Optional future deadline ISO timestamp', schema: { type: 'string', format: 'date-time' }, required: false },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [
      {
        apiName: 'MarkTriaged',
        description: 'Mark note triaged',
        objectParameters: { note: 'OperationalNote' },
        submissionCriteria: [],
        parameters: {
          type: 'object',
          properties: {
            note: { type: 'object' },
            expectedRevision: { type: 'integer' },
          },
          required: ['note', 'expectedRevision'],
          additionalProperties: false,
        },
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'note' },
            expectedRevision: { parameter: 'expectedRevision' },
            properties: { status: { literal: 'triaged' } },
          },
        ],
        result: { type: 'OperationalNote', id: { parameter: 'note', path: ['id'] } },
      },
    ],
    functionTypes: [
      {
        apiName: 'ReadOpsNotes',
        description: 'Synthetic ops notes feed',
        parameters: { type: 'object' },
        returns: { type: 'object' },
      },
      ...extraFunctions,
    ],
    dataSources: [
      {
        apiName: 'OpsNotesFeed',
        objectType: 'OperationalNote',
        function: 'ReadOpsNotes',
        properties: { id: 'id', title: 'title', body: 'body', status: 'status' },
      },
    ],
  };
  addProcessLogs(doc, [{ type: 'OperationalNote', property: 'status' }]);
  if (options?.withMachinery) {
    const logType = doc.objectTypes.find(item => item.apiName === 'OperationalNoteStatusLog')!;
    logType.machinery = {
      states: [{ name: 'open' }, { name: 'triaged' }, { name: 'closed' }],
      transitions: [
        {
          from: 'open',
          to: 'triaged',
          action: 'MarkTriaged',
          execution: { subject: 'note' },
        },
      ],
    };
  }
  return doc;
}

function createFailOnCallLlmSpy() {
  let calls = 0;
  const driver: WorkflowLlmDriver = {
    model: 'f5-zero-llm-spy',
    supportedModels: [{ provider: 'spy', name: 'f5-zero-llm-spy' }],
    async run() {
      calls++;
      throw new Error('ZERO-LLM VIOLATION: WorkflowLlmDriver.run() must never be called by Data Health');
    },
    async runConfigured() {
      calls++;
      throw new Error('ZERO-LLM VIOLATION: WorkflowLlmDriver.runConfigured() must never be called by Data Health');
    },
  };
  return {
    driver,
    get calls() {
      return calls;
    },
  };
}

function spyModelEgressDecide() {
  let calls = 0;
  const original = ModelEgress.prototype.decide;
  ModelEgress.prototype.decide = async function (..._args: Parameters<typeof original>) {
    calls++;
    throw new Error('ZERO-LLM VIOLATION: ModelEgress.decide() must never be called by Data Health');
  };
  return {
    get calls() {
      return calls;
    },
    restore() {
      ModelEgress.prototype.decide = original;
    },
  };
}

async function createRlsFixture(options?: { functions?: VersionedFunction[]; withMachinery?: boolean }) {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.ok(url, 'EIGOS_TEST_DATABASE_URL must be set');
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');

  const schema = 'eigos_f5_' + randomUUID().replaceAll('-', '').slice(0, 20);
  const roleName = 'f5_rls_' + randomUUID().replaceAll('-', '').slice(0, 12);
  const adminDb = new Database(url, schema);
  let rlsDb: Database | undefined;

  const close = async () => {
    try {
      await rlsDb?.close();
    } finally {
      try {
        await adminDb.query(`REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} FROM "${roleName}"`).catch(() => {});
        await adminDb.query(`REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA ${adminDb.schema} FROM "${roleName}"`).catch(() => {});
        await adminDb.query(`REVOKE USAGE ON SCHEMA ${adminDb.schema} FROM "${roleName}"`).catch(() => {});
        await adminDb.query(`DROP SCHEMA IF EXISTS ${adminDb.schema} CASCADE`).catch(() => {});
        await adminDb.query(`DROP ROLE IF EXISTS "${roleName}"`).catch(() => {});
      } finally {
        await adminDb.close();
      }
    }
  };

  try {
    await initializeDatabase(adminDb);
    await installOwnerIsolation(adminDb);
    await adminDb.query(`CREATE ROLE "${roleName}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS`);
    await adminDb.query(`GRANT USAGE ON SCHEMA ${adminDb.schema} TO "${roleName}"`);
    await adminDb.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${adminDb.schema} TO "${roleName}"`);
    await adminDb.query(`GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} TO "${roleName}"`);

    const doc = buildTestOntology(
      (options?.functions ?? []).map(f => f.definition),
      { withMachinery: options?.withMachinery },
    );
    const adminMeta = new Metadata(adminDb, doc.id);
    const fnMap = new Map([['ReadOpsNotes', async () => ({})]]);
    const srcMap = new Map([['OpsNotesFeed', { async assertCurrent() {}, async apply(): Promise<never> { throw new Error('Unexpected Source projection'); } }]]);
    const adminCap = assembleRuntime(adminDb, doc.functionTypes, fnMap, srcMap, { functions: options?.functions });
    await setGrants(adminDb, 'f5-publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(adminDb, { owner: 'f5-publisher', scopes: ['ontology:write'] });
    const model = await adminMeta.publish(doc, adminCap, publisher);

    const extraFnGrants = (options?.functions ?? []).map(fn => ({
      resource: `${doc.id}/function/${fn.definition.apiName}`,
      permission: 'execute_function' as const,
    }));
    const fullGrants = [
      ...businessGrants(model, true),
      { resource: doc.id, permission: 'manage_definition' as const },
      { resource: resource(doc.id, 'datasource', 'OpsNotesFeed'), permission: 'ingest_source' as const },
      ...extraFnGrants,
    ];
    await setGrants(adminDb, ownerA.owner, fullGrants);
    await setGrants(adminDb, ownerB.owner, fullGrants);

    const roleUrl = new URL(url);
    roleUrl.username = roleName;
    roleUrl.password = 'synthetic-only';
    rlsDb = new Database(roleUrl.toString(), schema, undefined, undefined, true);
    await assertOwnerIsolation(rlsDb);

    const metadata = new Metadata(rlsDb, doc.id);
    const capabilities = assembleRuntime(rlsDb, doc.functionTypes, fnMap, srcMap, { functions: options?.functions });
    const accessA = await Access.load(rlsDb, ownerA);
    const accessB = await Access.load(rlsDb, ownerB);

    return {
      url,
      schema,
      roleName,
      adminDb,
      rlsDb,
      metadata,
      capabilities,
      model,
      accessA,
      accessB,
      close,
    };
  } catch (error) {
    await close();
    throw error;
  }
}

test('1. PG-Leased DataHealthScheduler: concurrent workers never double-evaluate, survive lease expiry/crash recovery, isolate multi-tenant RLS, and emit 0 idle UPDATEs', async () => {
  const f = await createRlsFixture();
  try {
    const engine = new DataHealthEngine(f.rlsDb);
    const sched1 = new DataHealthScheduler(f.rlsDb, { engine, defaultIntervalSeconds: 60, leaseMs: 5_000 });
    const sched2 = new DataHealthScheduler(f.rlsDb, { engine, defaultIntervalSeconds: 60, leaseMs: 5_000 });

    const checkA = await engine.registerCheck(f.accessA, f.model, {
      name: 'tenant-a-freshness',
      kind: 'freshness',
      target: { kind: 'object_type', objectType: 'OperationalNote' },
      config: { maxStalenessSeconds: 60 },
      evalIntervalSeconds: 60,
    });
    assert.equal(checkA.evalIntervalSeconds, 60);
    assert.ok(checkA.nextEvalAt, 'registerCheck must populate nextEvalAt');

    // 1a. Concurrent race between two worker replicas on a single due check -> evaluated at most once!
    const [r1, r2] = await Promise.all([
      sched1.tickOne(f.metadata),
      sched2.tickOne(f.metadata),
    ]);
    const winners = [r1, r2].filter(Boolean);
    assert.equal(winners.length, 1, 'Exactly one concurrent DataHealthScheduler worker must claim and evaluate a due check');
    assert.equal(winners[0]!.checkId, checkA.id);
    assert.equal(winners[0]!.status, 'critical'); // NEVER_SYNCED

    const evalsAfterRace = await engine.listEvaluations(f.accessA, f.model, { checkId: checkA.id });
    assert.equal(evalsAfterRace.length, 1, 'Check must have exactly 1 evaluation after concurrent worker race');
    const updatedA = await engine.getCheck(f.accessA, f.model, { checkId: checkA.id });
    assert.ok(updatedA.lastScheduledAt, 'Scheduled evaluation must populate lastScheduledAt');
    assert.ok(
      updatedA.nextEvalAt && Date.parse(updatedA.nextEvalAt) > Date.parse(updatedA.lastScheduledAt),
      'nextEvalAt must advance past lastScheduledAt',
    );

    // 1b. Idle ticks when no checks are due must produce ZERO UPDATE mutations on data_health_checks & dispatch!
    let dhUpdates = 0;
    const origQuery = f.rlsDb.query.bind(f.rlsDb);
    f.rlsDb.query = ((text: string, values?: unknown[], client?: Parameters<typeof origQuery>[2]) => {
      if (/\bUPDATE\b/i.test(text) && /\bdata_health_checks\b/i.test(text)) {
        dhUpdates++;
      }
      return origQuery(text, values, client);
    }) as typeof f.rlsDb.query;
    try {
      for (let i = 0; i < 5; i++) {
        assert.equal(await sched1.tickOne(f.metadata), undefined, `Idle tick ${i + 1} must return undefined`);
      }
      assert.equal(dhUpdates, 0, 'Idle DataHealthScheduler ticks must execute 0 UPDATEs on data_health_checks');
    } finally {
      f.rlsDb.query = origQuery;
    }

    // 1c. Simulated crash / lease expiry recovery + fenced eval_lease_token rejection!
    // Force checkA due again (both dispatch and authoritative check schedule past its 60s interval),
    // then have Worker 1 stall past its 500ms lease while Worker 2 reclaims and completes.
    await f.adminDb.query(
      `UPDATE ${f.adminDb.schema}.data_health_check_dispatch SET next_run_at = clock_timestamp() - interval '1 second' WHERE check_id = $1`,
      [checkA.id],
    );
    await f.rlsDb.withOwner(ownerA.owner, () =>
      f.rlsDb.query(
        `UPDATE ${f.rlsDb.schema}.data_health_checks
            SET last_evaluated_at = clock_timestamp() - interval '61 seconds',
                next_eval_at = clock_timestamp() - interval '1 second'
          WHERE id = $1`,
        [checkA.id],
      ),
    );
    let worker1EnteredHook!: () => void;
    const worker1HookEntered = new Promise<void>(resolveHook => { worker1EnteredHook = resolveHook; });
    let releaseWorker1!: () => void;
    const worker1CanResume = new Promise<void>(resolveResume => { releaseWorker1 = resolveResume; });

    const slowWorkerPromise = sched1.tickOne(f.metadata, {
      leaseMs: 500,
      onBeforeEvaluate: async () => {
        worker1EnteredHook();
        await worker1CanResume;
      },
    });
    await worker1HookEntered;

    // Immediately while Worker 1's 500ms lease is alive, Worker 2 MUST NOT steal it!
    assert.equal(await sched2.tickOne(f.metadata, { leaseMs: 5_000 }), undefined, 'Active lease must block sibling replica');

    // Wait for Worker 1's 500ms lease to expire under PG clock_timestamp() -> Worker 2 reclaims cleanly!
    await delay(650);
    const recovered = await sched2.tickOne(f.metadata, { leaseMs: 5_000 });
    assert.ok(recovered, 'Worker 2 must reclaim and evaluate check after Worker 1 lease expires');
    assert.equal(recovered.checkId, checkA.id);

    // Release stalled Worker 1 -> eval_lease_token fence MUST reject stale completion cleanly without double evaluation!
    releaseWorker1();
    const staleResult = await slowWorkerPromise;
    assert.equal(staleResult, undefined, 'Stalled Worker 1 must be fenced out cleanly after lease expiry');

    const evalsAfterCrashRecovery = await engine.listEvaluations(f.accessA, f.model, { checkId: checkA.id });
    assert.equal(
      evalsAfterCrashRecovery.length,
      2,
      'Must have exactly 2 evaluations (1 initial + 1 post-crash recovery; fenced stale worker must NOT write a 3rd)',
    );

    // 1d. Multi-tenant NOSUPERUSER NOBYPASSRLS isolation: Tenant B check evaluated independently with 0 cross-tenant leak!
    const checkB = await engine.registerCheck(f.accessB, f.model, {
      name: 'tenant-b-quarantine',
      kind: 'quarantine_spike',
      target: { kind: 'ontology' },
      config: { criticalThreshold: 0 },
      evalIntervalSeconds: 60,
    });
    const tickB = await sched1.tickOne(f.metadata);
    assert.ok(tickB);
    assert.equal(tickB.checkId, checkB.id);
    assert.equal(tickB.owner, ownerB.owner);
    assert.equal(tickB.status, 'healthy');

    const aChecks = await engine.listChecks(f.accessA, f.model);
    const bChecks = await engine.listChecks(f.accessB, f.model);
    assert.deepEqual(aChecks.map(c => c.id), [checkA.id], 'Tenant A must see only Tenant A checks');
    assert.deepEqual(bChecks.map(c => c.id), [checkB.id], 'Tenant B must see only Tenant B checks');
    const aEvals = await engine.listEvaluations(f.accessA, f.model);
    const bEvals = await engine.listEvaluations(f.accessB, f.model);
    assert.ok(aEvals.every(e => e.owner === ownerA.owner), 'Zero cross-tenant evaluation leakage for A');
    assert.ok(bEvals.every(e => e.owner === ownerB.owner), 'Zero cross-tenant evaluation leakage for B');
  } finally {
    await f.close();
  }
});

test('2. End-to-End Zero-LLM Data Health -> F3 Native External Delivery (Webhook delivered, Feishu code 19024 rejected, socket drop delivery_unknown, offline missed-NOTIFY restart RLS sweep, SSRF guard & createWorker wiring)', async () => {
  const f = await createRlsFixture();
  const llmSpy = createFailOnCallLlmSpy();
  const egressSpy = spyModelEgressDecide();

  const received: Array<{
    path: string;
    deliveryId: string | undefined;
    idempotencyKey: string | undefined;
    body: Record<string, unknown>;
  }> = [];

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const chunks: Buffer[] = [];
    req.on('data', chunk => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
    req.on('end', () => {
      const urlPath = req.url ?? '/';
      const parsed = JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown>;
      received.push({
        path: urlPath,
        deliveryId: typeof req.headers['x-mdn-delivery-id'] === 'string' ? req.headers['x-mdn-delivery-id'] : undefined,
        idempotencyKey: typeof req.headers['idempotency-key'] === 'string' ? req.headers['idempotency-key'] : undefined,
        body: parsed,
      });

      if (urlPath === '/webhook-ok' || urlPath === '/offline-sweep') {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: true, receiptId: `rcpt-${urlPath.slice(1)}-${received.length}` }));
        return;
      }
      if (urlPath === '/feishu-reject') {
        // Feishu HTTP 200 with non-zero business code MUST become `rejected`, NEVER `delivered`!
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ code: 19024, msg: 'Key Words Not Match' }));
        return;
      }
      if (urlPath === '/socket-drop') {
        // Post-receive socket destroy MUST become `delivery_unknown`, NEVER `delivered`!
        req.socket.destroy();
        return;
      }
      res.writeHead(404);
      res.end();
    });
  });
  await new Promise<void>(resolveListen => server.listen(0, '127.0.0.1', resolveListen));
  const port = (server.address() as AddressInfo).port;

  try {
    // 2a. SSRF guard: loopback denied by default when allowLocalHttp: false
    const strictDispatcher = new NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: false });
    await assert.rejects(
      strictDispatcher.registerTarget(f.accessA, f.model, {
        name: 'blocked-loopback',
        egressType: 'webhook',
        url: `http://127.0.0.1:${port}/webhook-ok`,
      }),
      InvalidInput,
      'Loopback egress URL must be rejected when allowLocalHttp is false',
    );

    const dispatcher = new NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: true });
    await dispatcher.registerTarget(f.accessA, f.model, {
      name: 'webhook:ops-ok',
      egressType: 'webhook',
      url: `http://127.0.0.1:${port}/webhook-ok`,
    });
    await dispatcher.registerTarget(f.accessA, f.model, {
      name: 'feishu:ops-reject',
      egressType: 'feishu_webhook',
      url: `http://127.0.0.1:${port}/feishu-reject`,
    });
    await dispatcher.registerTarget(f.accessA, f.model, {
      name: 'webhook:ops-drop',
      egressType: 'webhook',
      url: `http://127.0.0.1:${port}/socket-drop`,
    });
    await dispatcher.registerTarget(f.accessA, f.model, {
      name: 'webhook:ops-offline',
      egressType: 'webhook',
      url: `http://127.0.0.1:${port}/offline-sweep`,
    });

    const engine = new DataHealthEngine(f.rlsDb);
    const quarantine = new QuarantineService(f.rlsDb);

    // Seed quarantined rows to trigger QUARANTINE_THRESHOLD_EXCEEDED
    await quarantine.record(f.accessA, f.model, {
      sourceKind: 'ingest',
      datasource: 'OpsNotesFeed',
      objectType: 'OperationalNote',
      rawPayload: { bad: true },
      errorMessage: 'missing required title',
      errorCode: 'SCHEMA_VALIDATION',
    });

    // Seed a paused pipeline schedule to trigger SCHEDULE_PAUSED
    const workDir = mkdtempSync(join(tmpdir(), 'f5-pipe-'));
    const inputDir = join(workDir, 'inputs');
    const snapDir = join(workDir, 'snapshots');
    mkdirSync(inputDir, { recursive: true });
    mkdirSync(snapDir, { recursive: true });
    const pipelines = new Pipelines(f.rlsDb, {
      allowedInputRoots: [inputDir],
      snapshotStorageRoot: snapDir,
      functions: f.capabilities.functions,
    });
    const pipe = await pipelines.register(f.accessA, f.model, {
      name: 'ops-notes-sync',
      version: '1.0.0',
      targetDatasource: 'OpsNotesFeed',
      definition: {
        primaryInput: 'src',
        inputs: [{ alias: 'src', connectionName: 'dummy-conn' }],
        steps: [],
      },
    });
    rmSync(workDir, { recursive: true, force: true });
    await f.adminDb.query(
      `INSERT INTO ${f.adminDb.schema}.pipeline_sync_schedules
         (id, owner, ontology, pipeline_id, interval_seconds, mode, enabled, next_run_at, last_error, created_by)
       VALUES ($1,$2,$3,$4,60,'incremental',false,now(),'FAIL_CLOSED(403)',$5)`,
      [randomUUID(), ownerA.owner, f.model.document.id, pipe.id, ownerA.owner],
    );

    const hookEvents: DataHealthScheduledAlertEvent[] = [];
    const worker = createWorker(
      f.rlsDb,
      f.metadata,
      {
        ...f.capabilities,
        projectTaskResult: (v: unknown) => v,
      },
      llmSpy.driver,
      {},
      {
        dataHealthIntervalSeconds: 60,
        dataHealthOnAlert: event => {
          hookEvents.push(event);
        },
        notificationEgressDispatcher: dispatcher,
      },
    );

    // Scenario A: Clean Webhook delivery (`delivered`) via createWorker -> DataHealthScheduler -> F3 NotificationEgressDispatcher
    const okCheck = await engine.registerCheck(f.accessA, f.model, {
      name: 'quarantine-spike-ok',
      kind: 'quarantine_spike',
      target: { kind: 'ontology' },
      config: { criticalThreshold: 0 },
      egressTarget: 'webhook:ops-ok',
      evalIntervalSeconds: 60,
    });
    assert.equal(await worker.runOne('data-health'), true);
    assert.equal(hookEvents.length, 1, 'Zero-LLM Automate alert hook must fire on emitted red alert');
    assert.equal(hookEvents[0]!.checkId, okCheck.id);
    assert.equal(hookEvents[0]!.evaluation.reasonCode, 'QUARANTINE_THRESHOLD_EXCEEDED');

    const alertsBeforeDeliver = await engine.listAlerts(f.accessA, f.model, { checkId: okCheck.id });
    assert.equal(alertsBeforeDeliver.length, 1);
    assert.equal(alertsBeforeDeliver[0]!.deliveryState, 'pending');

    assert.equal(await worker.runOne('data-health-alerts'), true);
    const alertsAfterOk = await engine.listAlerts(f.accessA, f.model, { checkId: okCheck.id });
    assert.equal(alertsAfterOk[0]!.deliveryState, 'delivered');
    assert.equal(alertsAfterOk[0]!.deliveryHttpStatus, 200);
    assert.ok(alertsAfterOk[0]!.deliveryReceiptId?.startsWith('rcpt-webhook-ok-'));
    assert.equal(received[0]!.deliveryId, alertsAfterOk[0]!.deliveryId, 'F3 must forward immutable alert delivery_id');
    assert.equal(received[0]!.idempotencyKey, alertsAfterOk[0]!.deliveryId);

    // Scenario B: Feishu HTTP 200 { code: 19024 } -> MUST transition to `rejected`, NEVER `delivered`!
    const feishuCheck = await engine.registerCheck(f.accessA, f.model, {
      name: 'paused-pipeline-feishu',
      kind: 'freshness',
      target: { kind: 'pipeline', pipelineId: pipe.id },
      config: { maxStalenessSeconds: 60, alertOnSchedulePaused: true },
      egressTarget: 'feishu:ops-reject',
      evalIntervalSeconds: 60,
    });
    assert.equal(await worker.runOne('data-health'), true);
    assert.equal(await worker.runOne('notification-egress'), true);
    const feishuAlerts = await engine.listAlerts(f.accessA, f.model, { checkId: feishuCheck.id });
    assert.equal(feishuAlerts.length, 1);
    assert.equal(feishuAlerts[0]!.reasonCode, 'SCHEDULE_PAUSED');
    assert.equal(feishuAlerts[0]!.deliveryState, 'rejected', 'Feishu HTTP 200 { code: 19024 } MUST be rejected, never delivered');
    assert.equal(feishuAlerts[0]!.deliveryHttpStatus, 200);
    assert.equal(feishuAlerts[0]!.deliveryBusinessCode, '19024');
    assert.equal(feishuAlerts[0]!.deliveredAt, null);

    // Scenario C: Post-receive socket destroy -> `delivery_unknown` (never delivered, blocks deleteCheck)
    const dropCheck = await engine.registerCheck(f.accessA, f.model, {
      name: 'stale-notes-drop',
      kind: 'freshness',
      target: { kind: 'object_type', objectType: 'OperationalNote' },
      config: { maxStalenessSeconds: 60 },
      egressTarget: 'webhook:ops-drop',
      evalIntervalSeconds: 60,
    });
    assert.equal(await worker.runOne('data-health'), true);
    assert.equal(await worker.runOne('notification-egress'), true);
    const dropAlerts = await engine.listAlerts(f.accessA, f.model, { checkId: dropCheck.id });
    assert.equal(dropAlerts.length, 1);
    assert.equal(dropAlerts[0]!.deliveryState, 'delivery_unknown', 'Post-receive socket drop MUST transition to delivery_unknown');
    assert.equal(dropAlerts[0]!.deliveredAt, null);
    await assert.rejects(
      engine.deleteCheck(f.accessA, f.model, { checkId: dropCheck.id }),
      UnresolvedDataHealthDeliveriesError,
      'deleteCheck must fail closed with 409 while alert is delivery_unknown',
    );

    // Scenario D: Offline missed-NOTIFY restart RLS sweep (NO listener connected during alert emission)
    const offlineCheck = await engine.registerCheck(f.accessA, f.model, {
      name: 'offline-restart-sweep-check',
      kind: 'freshness',
      target: { kind: 'object_type', objectType: 'OperationalNote' },
      config: { maxStalenessSeconds: 60 },
      egressTarget: 'webhook:ops-offline',
      evalIntervalSeconds: 60,
    });
    const standaloneSched = new DataHealthScheduler(f.rlsDb, { engine });
    const offlineTick = await standaloneSched.tickOne(f.metadata);
    assert.ok(offlineTick);
    assert.equal(offlineTick.checkId, offlineCheck.id);
    assert.equal(offlineTick.alertAction, 'emitted');

    // Fresh dispatcher created AFTER restart (never received NOTIFY):
    const restartedDispatcher = new NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: true });
    // Tenant B RLS sweep MUST see 0 of Tenant A's pending alerts!
    const sweepB = await restartedDispatcher.sweepPendingDeliveries(f.accessB, f.model);
    assert.equal(sweepB.swept, 0, 'Tenant B RLS sweep must NEVER see Tenant A pending alerts');
    // Tenant A RLS sweep discovers & delivers the persisted pending alert with ZERO NOTIFY!
    const sweepA = await restartedDispatcher.sweepPendingDeliveries(f.accessA, f.model, {
      egressTarget: 'webhook:ops-offline',
    });
    assert.equal(sweepA.swept, 1);
    assert.equal(sweepA.delivered, 1);
    const offlineAlerts = await engine.listAlerts(f.accessA, f.model, { checkId: offlineCheck.id });
    assert.equal(offlineAlerts[0]!.deliveryState, 'delivered');

    // Verify ZERO LLM calls across the entire Data Health -> F3 delivery flow!
    assert.equal(llmSpy.calls, 0, 'WorkflowLlmDriver must have 0 calls');
    assert.equal(egressSpy.calls, 0, 'ModelEgress.decide must have 0 calls');
  } finally {
    egressSpy.restore();
    await new Promise<void>(resolveClose => server.close(() => resolveClose()));
    await f.close();
  }
});

test('3. SemanticIndexer 32-64 concurrent batch embedding (bounded concurrency, exact completeness, per-item failure isolation) & graceful HNSW capability probe on standard PG17', async () => {
  let inFlight = 0;
  let peakInFlight = 0;
  let totalEmbedCalls = 0;
  const poisonIds = new Set(['note-17', 'note-53']);

  const embedFn: VersionedFunction = {
    definition: {
      apiName: 'EmbedOpsNote',
      description: 'Controlled mock embedder for 32-64 concurrent batch verification',
      version: 'v1',
      parameters: {
        type: 'object',
        properties: { text: { type: 'string' } },
        required: ['text'],
        additionalProperties: false,
      },
      returns: { type: 'array', items: { type: 'number' }, minItems: 4, maxItems: 4 },
    },
    implementationId: 'embed-ops-note-v1',
    handler: async input => {
      const text = String(input.text);
      totalEmbedCalls++;
      inFlight++;
      if (inFlight > peakInFlight) peakInFlight = inFlight;
      try {
        await delay(25);
        for (const poison of poisonIds) {
          if (text.includes(poison)) {
            throw new Error(`Synthetic poison embedding failure for ${poison}`);
          }
        }
        const isPriority = text.includes('priority-signal');
        return isPriority ? [1, 0, 0, 0] : [0, 1, 0, 0];
      } finally {
        inFlight--;
      }
    },
  };

  const f = await createRlsFixture({ functions: [embedFn] });
  try {
    // Seed 72 notes BEFORE enabling auto-index backfill (including 2 poison items and 2 priority-signal items)
    const totalNotes = 72;
    await f.rlsDb.withOwner(ownerA.owner, () =>
      f.rlsDb.transaction(async client => {
        const graph = new Objects(f.rlsDb, f.model, f.accessA, client);
        for (let i = 0; i < totalNotes; i++) {
          const id = `note-${String(i).padStart(2, '0')}`;
          const body = i === 5 || i === 66
            ? `priority-signal incident report ${id}`
            : `routine operational entry ${id}`;
          await graph.create(
            { type: 'OperationalNote', id },
            { id, title: `Title ${id}`, body, status: 'open' },
          );
        }
      }),
    );

    const semantic = new SemanticSearch(f.rlsDb, f.capabilities.functions, { embedConcurrency: 48, hnswEfSearch: 80 });
    await semantic.configure(f.accessA, f.model, {
      name: 'OpsNoteBody',
      type: 'OperationalNote',
      property: 'body',
      embeddingFunction: 'EmbedOpsNote',
      dimensions: 4,
    });
    await semantic.enableAutoIndex(f.accessA, f.model, { name: 'OpsNoteBody', backfill: true });

    const configuredCap = 48;
    const indexer = new SemanticIndexer(f.rlsDb, f.metadata, f.capabilities.functions, {
      batchSize: 64,
      embeddingConcurrency: configuredCap,
      hnswEfSearch: 80,
    });
    assert.equal(indexer.batchSize, 64);
    assert.equal(indexer.embeddingConcurrency, configuredCap);

    // Run backfill pages until drained
    let scans = 0;
    while (scans < 10 && await indexer.scanOne(true)) {
      scans++;
    }
    assert.equal(scans, 2, '72 objects with batchSize=64 must drain in 2 backfill pages (64 + 8)');
    assert.equal(totalEmbedCalls, totalNotes, 'Every object must be attempted once');
    assert.ok(
      peakInFlight > 1 && peakInFlight <= configuredCap,
      `Expected measured concurrency in (1..${configuredCap}], got ${peakInFlight}`,
    );
    assert.ok(
      peakInFlight >= 16,
      `Expected substantial concurrent batching (>=16 in-flight for 64-item page), got ${peakInFlight}`,
    );

    // Verify per-item failure isolation: all 70 healthy notes embedded despite 2 poison failures!
    const status = await semantic.status(f.accessA, f.model, 'OpsNoteBody');
    assert.equal(status.currentAuthorizedObjects, totalNotes - poisonIds.size);
    assert.equal(status.vectorIndexBackend, 'fallback');

    const search = await semantic.search(f.accessA, f.model, {
      name: 'OpsNoteBody',
      text: 'priority-signal',
      limit: 5,
    });
    assert.equal(search.vectorIndexBackend, 'fallback');
    assert.deepEqual(
      search.items.slice(0, 2).map(item => item.object.ref.id),
      ['note-05', 'note-66'],
      'Fallback cosine search must remain 100% functional and exact',
    );

    // Verify graceful HNSW capability probing & helper degradation on standard PG17 (zero errors!)
    const cap = await indexer.vectorIndexDiagnostics({ dimensions: 4, ontology: f.model.document.id, indexName: 'OpsNoteBody' });
    assert.equal(cap.vectorIndexBackend, 'fallback');
    assert.equal(cap.pgvectorInstalled, false);
    assert.equal(cap.hnswAccessMethod, false);
    assert.equal(cap.hnswIndexActive, false);

    const ensureRes = await indexer.ensureHnswIndexes();
    assert.equal(ensureRes.vectorIndexBackend, 'fallback');
    assert.equal(ensureRes.skipped, true);

    const adminHnsw = await enablePgvectorHnswIndex(f.adminDb, {
      ontology: f.model.document.id,
      indexName: 'OpsNoteBody',
      dimensions: 4,
    });
    assert.equal(adminHnsw.created, false);
    assert.equal(adminHnsw.reason, 'pgvector_unavailable');

    const efApplied = await f.rlsDb.transaction(client => applyPgvectorHnswEfSearch(f.rlsDb, client, 80));
    assert.equal(efApplied, false, 'applyPgvectorHnswEfSearch must degrade cleanly without aborting tx on standard PG17');

    // Direct probe helper parity
    const directCap = await probePgvectorHnswCapability(f.adminDb);
    assert.equal(directCap.vectorIndexBackend, 'fallback');
  } finally {
    await f.close();
  }
});

test('4. Zero residual idle polling UPDATE churn across object_rules (including dueAt clock rules), semantic_index_cursors, change_subscriptions, observation_interests, and data_health_checks', async (t) => {
  const embedFn: VersionedFunction = {
    definition: {
      apiName: 'IdleEmbed',
      description: 'Simple embedder for idle churn test',
      version: 'v1',
      parameters: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'], additionalProperties: false },
      returns: { type: 'array', items: { type: 'number' }, minItems: 3, maxItems: 3 },
    },
    implementationId: 'idle-embed-v1',
    handler: async () => [1, 0, 0],
  };

  const f = await createRlsFixture({ functions: [embedFn] });
  try {
    const automation = new Automation(f.rlsDb, f.metadata, f.capabilities.actions);
    const semantic = new SemanticSearch(f.rlsDb, f.capabilities.functions);
    const semanticIndexer = new SemanticIndexer(f.rlsDb, f.metadata, f.capabilities.functions);
    const tasks = new Tasks(f.rlsDb, f.metadata);
    const subscriptions = new ChangeSubscriptions(f.rlsDb, tasks, undefined, f.metadata);
    const observations = new ObservationInterests(f.rlsDb, f.metadata);
    const dataHealth = new DataHealthEngine(f.rlsDb);
    const dataHealthScheduler = new DataHealthScheduler(f.rlsDb, { engine: dataHealth, defaultIntervalSeconds: 300 });

    // Seed an object with a future dueAt timestamp
    const futureDue = new Date(Date.now() + 3_600_000).toISOString();
    await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).create(
        { type: 'OperationalNote', id: 'idle-note-1' },
        { id: 'idle-note-1', title: 'Idle Seed', body: 'steady state text', status: 'open', dueAt: futureDue },
      ),
    );

    const wf = await automation.workflow(f.accessA, f.model, {
      name: 'Idle Triage WF',
      steps: [
        {
          name: 'triage',
          action: 'MarkTriaged',
          input: { note: { object: true }, expectedRevision: { property: '$revision' } },
        },
      ],
    });
    await automation.publishWorkflow(f.accessA, f.model, { id: wf.id, revision: 1, targetType: 'OperationalNote' });

    // Populate ALL rule & cursor types:
    await automation.rule(f.accessA, f.model, {
      name: 'Idle object-set rule',
      workflow: wf.id,
      query: { type: 'OperationalNote', where: { status: 'closed' } },
      enabled: true,
    });
    await automation.rule(f.accessA, f.model, {
      name: 'Idle onModified rule',
      workflow: wf.id,
      query: { type: 'OperationalNote', where: { status: 'open' } },
      onModified: { watch: [{ path: [], properties: ['title'] }], includeAdded: false },
      enabled: true,
    });
    const clockRule = await automation.rule(f.accessA, f.model, {
      name: 'Idle dueAt clock rule',
      workflow: wf.id,
      query: { type: 'OperationalNote', where: { status: 'open' } },
      dueAt: { property: 'dueAt', graceSeconds: 10 },
      enabled: true,
    });
    await automation.rule(f.accessA, f.model, {
      name: 'Idle process rule',
      process: { type: 'OperationalNoteStatusLog', to: 'closed' },
      notify: { message: 'Note closed' },
      enabled: true,
    });
    await semantic.configure(f.accessA, f.model, {
      name: 'IdleNoteIndex',
      type: 'OperationalNote',
      property: 'body',
      embeddingFunction: 'IdleEmbed',
      dimensions: 3,
    });
    await semantic.enableAutoIndex(f.accessA, f.model, { name: 'IdleNoteIndex', backfill: true });
    await subscriptions.subscribe(f.accessA, f.model, {
      requestId: 'idle-sub-1',
      conversationId: 'idle-conv-1',
      types: ['OperationalNote'],
    });
    await observations.start(f.accessA, f.model, {
      requestId: 'idle-obs-1',
      object: { type: 'OperationalNote', id: 'idle-note-1' },
      deadline: futureDue,
      phases: [{ name: 'wait-close', process: 'OperationalNoteStatusLog', wait: { maxSilenceSeconds: 600 }, complete: ['closed'] }],
    });
    await dataHealth.registerCheck(f.accessA, f.model, {
      name: 'idle-health-check',
      kind: 'quarantine_spike',
      target: { kind: 'ontology' },
      config: { criticalThreshold: 10 },
      evalIntervalSeconds: 300,
    });

    // Run initial warm-up pass so all rules, cursors, subscriptions, observations, and checks reach steady state.
    for (let i = 0; i < 10 && await automation.scanObjectRules(); i++);
    for (let i = 0; i < 10 && await automation.scanProcessRules(); i++);
    for (let i = 0; i < 10 && await semanticIndexer.scanOne(true); i++);
    await subscriptions.scanOne(true);
    await observations.scanCommittedChanges(true);
    await dataHealthScheduler.tickOne(f.metadata);

    // Even after a dueAt clock rule's 30s retry window elapses with NOTHING due, it must issue 0 UPDATEs!
    await f.adminDb.query(
      `UPDATE ${f.adminDb.schema}.object_rules SET last_scan = now() - interval '35 seconds' WHERE id = $1`,
      [clockRule.id],
    );

    const auditedTables = [
      'object_rules',
      'semantic_index_cursors',
      'change_subscriptions',
      'observation_interests',
      'data_health_checks',
      'data_health_check_dispatch',
    ];
    const readIdleSnapshot = async () => {
      // A flush only covers its own backend. Hold each pool's existing clients together
      // so LIFO reuse cannot leave a warm-up writer's counters pending until an idle tick.
      for (const pool of [f.rlsDb.pool, f.adminDb.pool]) {
        const count = pool.totalCount;
        assert.equal(pool.idleCount, count, 'All fixture writes must finish before sampling');
        const clients: import('pg').PoolClient[] = [];
        let disconnect: Error | undefined;
        const onError = (error: Error) => { disconnect ??= error; };
        try {
          for (let i = 0; i < count; i++) {
            t.signal.throwIfAborted();
            const client = await pool.connect();
            clients.push(client);
            client.on('error', onError);
          }
          for (const client of clients) {
            t.signal.throwIfAborted();
            if (disconnect) throw disconnect;
            await client.query('SELECT pg_catalog.pg_stat_force_next_flush()');
          }
          if (disconnect) throw disconnect;
        } finally {
          for (const client of clients) {
            client.removeListener('error', onError);
            client.release(disconnect);
          }
        }
      }
      // Read only after releasing both pools, even when every slot was occupied.
      t.signal.throwIfAborted();
      const { rows } = await f.adminDb.query<{ relname: string; n_tup_upd: string }>(
        `SELECT relname, n_tup_upd::text
         FROM pg_stat_user_tables
         WHERE schemaname = $1 AND relname = ANY($2::text[]) AND current_setting('track_counts') = 'on'`,
        [f.schema, auditedTables],
      );
      assert.equal(rows.length, auditedTables.length, 'All audited tables require PostgreSQL update statistics');
      const versions = await f.adminDb.query(
        auditedTables.map(tbl =>
          `SELECT '${tbl}' AS relname, ctid::text AS tid, xmin::text AS xmin FROM ${f.adminDb.schema}."${tbl}"`,
        ).join(' UNION ALL ') + ' ORDER BY relname, tid',
      );
      return { updates: new Map(rows.map(r => [r.relname, Number(r.n_tup_upd)])), versions: versions.rows };
    };

    const before = await readIdleSnapshot();
    const sqlUpdatesByTable = new Map<string, number>();
    const origQuery = f.rlsDb.query.bind(f.rlsDb);
    f.rlsDb.query = ((text: string, values?: unknown[], client?: Parameters<typeof origQuery>[2]) => {
      if (/\bUPDATE\b/i.test(text)) {
        for (const tbl of auditedTables) {
          if (new RegExp(`\\b${tbl}\\b`, 'i').test(text)) {
            sqlUpdatesByTable.set(tbl, (sqlUpdatesByTable.get(tbl) ?? 0) + 1);
          }
        }
      }
      return origQuery(text, values, client);
    }) as typeof f.rlsDb.query;

    try {
      // Simulate 10 consecutive idle worker/indexer ticks (including fresh Automation instance after restart!)
      const restartedAutomation = new Automation(f.rlsDb, f.metadata, f.capabilities.actions);
      for (let tick = 0; tick < 10; tick++) {
        t.signal.throwIfAborted();
        assert.equal(await restartedAutomation.scanObjectRules(), false, `Idle object-rule tick ${tick + 1}`);
        assert.equal(await restartedAutomation.scanProcessRules(), false, `Idle process-rule tick ${tick + 1}`);
        assert.equal(await semanticIndexer.scanOne(), false, `Idle semantic-indexer tick ${tick + 1}`);
        assert.equal(await subscriptions.scanOne(), false, `Idle change-subscription tick ${tick + 1}`);
        assert.equal(await observations.scanCommittedChanges(), false, `Idle observation-interest tick ${tick + 1}`);
        assert.equal(await dataHealthScheduler.tickOne(f.metadata), undefined, `Idle data-health tick ${tick + 1}`);
      }
    } finally {
      f.rlsDb.query = origQuery;
    }

    // Verify 0 SQL UPDATE statements across all 6 tables (except CTE-with-0-rows on data_health_check_dispatch, verified via PG n_tup_upd = 0!)
    assert.equal(sqlUpdatesByTable.get('object_rules') ?? 0, 0, '10 idle ticks must issue 0 UPDATE object_rules');
    assert.equal(sqlUpdatesByTable.get('semantic_index_cursors') ?? 0, 0, '10 idle ticks must issue 0 UPDATE semantic_index_cursors');
    assert.equal(sqlUpdatesByTable.get('change_subscriptions') ?? 0, 0, '10 idle ticks must issue 0 UPDATE change_subscriptions');
    assert.equal(sqlUpdatesByTable.get('observation_interests') ?? 0, 0, '10 idle ticks must issue 0 UPDATE observation_interests');
    assert.equal(sqlUpdatesByTable.get('data_health_checks') ?? 0, 0, '10 idle ticks must issue 0 UPDATE data_health_checks');

    const after = await readIdleSnapshot();
    assert.deepEqual(after.versions, before.versions, '10 idle ticks must preserve every audited row version');
    for (const tbl of auditedTables) {
      const delta = after.updates.get(tbl)! - before.updates.get(tbl)!;
      assert.equal(delta, 0, `pg_stat_user_tables.n_tup_upd delta for ${tbl} over 10 idle ticks must be 0 (got ${delta})`);
    }
  } finally {
    await f.close();
  }
});

test('5. Compiled dist/engine online upgrade from pre-F5-closeout schema with FORCE RLS/assertOwnerIsolation & bare /mcp agent-core budget parity', async () => {
  const compiledUpgradePath = resolve('dist/engine/packages/runtime/upgrade.js');
  const compiledDataHealthPath = resolve('dist/engine/packages/runtime/data-health.js');
  const compiledSemanticIdxPath = resolve('dist/engine/packages/runtime/semantic-indexer.js');
  assert.ok(existsSync(compiledUpgradePath), 'dist/engine must be built before running compiled upgrade test');
  assert.ok(existsSync(compiledDataHealthPath), 'dist/engine data-health.js must exist');
  assert.ok(existsSync(compiledSemanticIdxPath), 'dist/engine semantic-indexer.js must exist');

  const compiledUpgrade = await import(pathToFileURL(compiledUpgradePath).href) as {
    upgradePublicationStorage: typeof upgradePublicationStorage;
  };
  const compiledDh = await import(pathToFileURL(compiledDataHealthPath).href) as {
    DataHealthEngine: typeof DataHealthEngine;
    DataHealthScheduler: typeof DataHealthScheduler;
  };
  const compiledSemIdx = await import(pathToFileURL(compiledSemanticIdxPath).href) as {
    SemanticIndexer: typeof SemanticIndexer;
  };

  // 17 base tools, 4 OSv2 tools, a scoped Function read and the model clearance check.
  assert.equal(MCP_AGENT_CORE_TOOLS.size, 23);
  assert.ok(MCP_AGENT_CORE_TOOLS.has('evaluate_ontology'));

  const f = await createRlsFixture();
  try {
    // Seed a check BEFORE simulating pre-F5-closeout schema state
    const preEngine = new DataHealthEngine(f.rlsDb);
    const preCheck = await preEngine.registerCheck(f.accessA, f.model, {
      name: 'pre-upgrade-health-check',
      kind: 'quarantine_spike',
      target: { kind: 'ontology' },
      config: { criticalThreshold: 0 },
    });

    // Simulate pre-F5-closeout DB: drop new scheduler columns, drop dispatch tables, remove migration record
    await f.adminDb.query(`
      ALTER TABLE ${f.adminDb.schema}.data_health_checks
        DROP COLUMN IF EXISTS eval_interval_seconds,
        DROP COLUMN IF EXISTS next_eval_at,
        DROP COLUMN IF EXISTS eval_lease_token,
        DROP COLUMN IF EXISTS eval_lease_expires_at,
        DROP COLUMN IF EXISTS last_scheduled_at;
      DROP TABLE IF EXISTS ${f.adminDb.schema}.data_health_check_dispatch;
      DROP TABLE IF EXISTS ${f.adminDb.schema}.data_health_alert_dispatch;
      DELETE FROM ${f.adminDb.schema}.schema_migrations WHERE id = '0.20.2-wave2-f5-scheduler-egress-semantic-hnsw';
    `);

    // Execute compiled dist/engine online upgrade!
    const upgraded = await compiledUpgrade.upgradePublicationStorage(f.adminDb, { mode: 'online' });
    assert.ok(
      upgraded.applied.includes('0.20.2-wave2-f5-scheduler-egress-semantic-hnsw'),
      `Online upgrade must apply F5 closeout step; applied=${JSON.stringify(upgraded.applied)}`,
    );

    // Owner isolation + non-owner NOSUPERUSER NOBYPASSRLS grants must pass cleanly!
    await assertOwnerIsolation(f.rlsDb);

    // Compiled DataHealthScheduler must immediately discover & evaluate the backfilled pre-upgrade check under RLS!
    const compiledScheduler = new compiledDh.DataHealthScheduler(f.rlsDb);
    const ticked = await compiledScheduler.tickOne(f.metadata);
    assert.ok(ticked, 'Compiled DataHealthScheduler must evaluate backfilled pre-upgrade check under NOSUPERUSER NOBYPASSRLS');
    assert.equal(ticked.checkId, preCheck.id);
    assert.equal(ticked.status, 'healthy');

    // Compiled SemanticIndexer HNSW capability probe degrades gracefully on standard PG17!
    const compiledIndexer = new compiledSemIdx.SemanticIndexer(f.rlsDb, f.metadata, f.capabilities.functions);
    const cap = await compiledIndexer.vectorIndexDiagnostics();
    assert.equal(cap.vectorIndexBackend, 'fallback');
  } finally {
    await f.close();
  }
});

test('6. [PR #157 P1 Fix] Exclusive adapter ownership & shared delivery_claim_token prevent legacy vs F3 double-delivery and spurious F3 rejection', async () => {
  const compiledWorkerMod = await import(pathToFileURL(resolve('dist/engine/apps/worker/start.js')).href) as {
    createWorker: typeof createWorker;
  };
  const compiledDhMod = await import(pathToFileURL(resolve('dist/engine/packages/runtime/data-health.js')).href) as {
    DataHealthEngine: typeof DataHealthEngine;
    UnresolvedDataHealthDeliveriesError: typeof UnresolvedDataHealthDeliveriesError;
  };
  const compiledEgressMod = await import(pathToFileURL(resolve('dist/engine/packages/runtime/notification-egress.js')).href) as {
    NotificationEgressDispatcher: typeof NotificationEgressDispatcher;
  };

  const f = await createRlsFixture();
  const llmSpy = createFailOnCallLlmSpy();

  let f3HttpPosts = 0;
  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const chunks: Buffer[] = [];
    req.on('data', chunk => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
    req.on('end', async () => {
      f3HttpPosts++;
      await delay(80);
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, receiptId: `f3-race-rcpt-${f3HttpPosts}` }));
    });
  });
  await new Promise<void>(resolveListen => server.listen(0, '127.0.0.1', resolveListen));
  const port = (server.address() as AddressInfo).port;

  try {
    // Part A: createWorker configured with legacy dataHealthAlertDeliverer AND F3 dispatcher running together
    // where 'webhook:legacy-only' is NOT registered in F3!
    const legacyDelivered: string[] = [];
    const worker = compiledWorkerMod.createWorker(
      f.rlsDb,
      f.metadata,
      { ...f.capabilities, projectTaskResult: (v: unknown) => v },
      llmSpy.driver,
      {},
      {
        dataHealthIntervalSeconds: 60,
        dataHealthAlertDeliverer: {
          async deliver(alert) {
            legacyDelivered.push(alert.id);
            return {
              attemptId: `legacy-att-${alert.id}`,
              outcome: 'delivered',
              httpStatus: 200,
              receiptId: `legacy-rcpt-${alert.id}`,
            };
          },
        },
        notificationEgressDispatcher: new compiledEgressMod.NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: true }),
      },
    );

    // Emit via external Gateway DataHealthEngine (which enqueues into BOTH data_health_alert_dispatch and process_notification_dispatch)
    const gatewayEngine = new compiledDhMod.DataHealthEngine(f.rlsDb);
    const legacyCheck = await gatewayEngine.registerCheck(f.accessA, f.model, {
      name: 'legacy-only-egress-check',
      kind: 'freshness',
      target: { kind: 'object_type', objectType: 'OperationalNote' },
      config: { maxStalenessSeconds: 60 },
      egressTarget: 'webhook:legacy-only',
    });
    const evalRes = await gatewayEngine.evaluateCheck(f.accessA, f.model, { checkId: legacyCheck.id });
    assert.equal(evalRes.alert.action, 'emitted');

    // Run F3 notification-egress lane FIRST -> MUST skip Data Health alert (return false, 0 rejections, 0 HTTP posts)!
    assert.equal(
      await worker.runOne('notification-egress'),
      false,
      'F3 notification-egress lane must NOT touch or reject Data Health alerts when legacy deliverer is configured',
    );
    const stillPending = await gatewayEngine.listAlerts(f.accessA, f.model, { checkId: legacyCheck.id });
    assert.equal(stillPending[0]!.deliveryState, 'pending', 'Alert must stay pending for legacy deliverer (never rejected by F3)');

    // Now legacy data-health-alerts lane delivers it cleanly ONCE!
    assert.equal(await worker.runOne('data-health-alerts'), true);
    assert.equal(legacyDelivered.length, 1);
    const afterLegacy = await gatewayEngine.listAlerts(f.accessA, f.model, { checkId: legacyCheck.id });
    assert.equal(afterLegacy[0]!.deliveryState, 'delivered');
    assert.equal(afterLegacy[0]!.deliveryReceiptId, `legacy-rcpt-${stillPending[0]!.id}`);
    assert.equal(await worker.runOne('notification-egress'), false);

    // Part B: Concurrent race between independent legacy deliverer and independent F3 dispatcher
    // BOTH resolving the exact same target 'webhook:shared-race' -> shared delivery_claim_token guarantees EXACTLY 1 send!
    const f3Dispatcher = new compiledEgressMod.NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: true });
    await f3Dispatcher.registerTarget(f.accessA, f.model, {
      name: 'webhook:shared-race',
      egressType: 'webhook',
      url: `http://127.0.0.1:${port}/shared-race`,
    });
    const raceCheck = await gatewayEngine.registerCheck(f.accessA, f.model, {
      name: 'shared-claim-race-check',
      kind: 'freshness',
      target: { kind: 'object_type', objectType: 'OperationalNote' },
      config: { maxStalenessSeconds: 60 },
      egressTarget: 'webhook:shared-race',
    });
    await gatewayEngine.evaluateCheck(f.accessA, f.model, { checkId: raceCheck.id });

    let legacyRaceSends = 0;
    const legacyRaceDeliverer = {
      async deliver(alert: { id: string }) {
        legacyRaceSends++;
        await delay(80);
        return {
          attemptId: `legacy-race-att-${alert.id}`,
          outcome: 'delivered' as const,
          httpStatus: 200,
          receiptId: `legacy-race-rcpt-${alert.id}`,
        };
      },
    };

    await Promise.all([
      gatewayEngine.sweepPendingAlertsForWorker(f.metadata, legacyRaceDeliverer),
      f3Dispatcher.sweepPendingDeliveriesForWorker(f.metadata),
    ]);

    assert.equal(
      legacyRaceSends + f3HttpPosts,
      1,
      `Shared delivery_claim_token must guarantee exactly 1 send across concurrent legacy (${legacyRaceSends}) + F3 (${f3HttpPosts}) sweeps`,
    );
    const raceAlerts = await gatewayEngine.listAlerts(f.accessA, f.model, { checkId: raceCheck.id });
    assert.equal(raceAlerts[0]!.deliveryState, 'delivered');
    assert.equal(llmSpy.calls, 0);
  } finally {
    await new Promise<void>(resolveClose => server.close(() => resolveClose()));
    await f.close();
  }
});

test('7. [PR #157 P1 Fix] SemanticIndexer treats ProviderBudgetExceeded & rate-limit errors as transient, never advancing backfill or incremental cursor past rejected items', async () => {
  const compiledIndexerMod = await import(pathToFileURL(resolve('dist/engine/packages/runtime/semantic-indexer.js')).href) as {
    SemanticIndexer: typeof SemanticIndexer;
  };
  const compiledSemanticMod = await import(pathToFileURL(resolve('dist/engine/packages/runtime/semantic.js')).href) as {
    SemanticSearch: typeof SemanticSearch;
  };

  let rejectSubset = true;
  const rejectedBackfillIds = new Set(['bnote-25', 'bnote-26', 'bnote-27', 'bnote-28', 'bnote-29', 'bnote-30', 'bnote-31']);
  const rejectedIncIds = new Set(['bnote-02', 'bnote-07', 'bnote-11']);
  let embedCalls = 0;

  const throttledEmbed: VersionedFunction = {
    definition: {
      apiName: 'ThrottledEmbed',
      description: 'Embedder simulating ProviderBudgetExceeded bulkhead rejections',
      version: 'v1',
      parameters: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'], additionalProperties: false },
      returns: { type: 'array', items: { type: 'number' }, minItems: 4, maxItems: 4 },
    },
    implementationId: 'throttled-embed-v1',
    handler: async input => {
      const text = String(input.text);
      embedCalls++;
      await delay(10);
      if (rejectSubset) {
        for (const id of rejectedBackfillIds) {
          if (text.includes(`initial:${id}`)) {
            throw new ProviderBudgetExceeded('EmbedProvider', new Date(Date.now() + 2000).toISOString(), 'concurrency');
          }
        }
        for (const id of rejectedIncIds) {
          if (text.includes(`updated:${id}`)) {
            throw new ProviderBudgetExceeded('EmbedProvider', new Date(Date.now() + 2000).toISOString(), 'rate');
          }
        }
      }
      return text.includes('updated:') ? [0, 0, 1, 0] : [1, 0, 0, 0];
    },
  };

  const f = await createRlsFixture({ functions: [throttledEmbed] });
  try {
    // Seed 32 notes BEFORE enabling backfill
    await f.rlsDb.withOwner(ownerA.owner, () =>
      f.rlsDb.transaction(async client => {
        const graph = new Objects(f.rlsDb, f.model, f.accessA, client);
        for (let i = 0; i < 32; i++) {
          const id = `bnote-${String(i).padStart(2, '0')}`;
          await graph.create(
            { type: 'OperationalNote', id },
            { id, title: `Bulkhead ${id}`, body: `initial:${id}`, status: 'open' },
          );
        }
      }),
    );

    const semantic = new compiledSemanticMod.SemanticSearch(f.rlsDb, f.capabilities.functions);
    await semantic.configure(f.accessA, f.model, {
      name: 'BulkheadNotes',
      type: 'OperationalNote',
      property: 'body',
      embeddingFunction: 'ThrottledEmbed',
      dimensions: 4,
    });
    await semantic.enableAutoIndex(f.accessA, f.model, { name: 'BulkheadNotes', backfill: true });

    const indexer = new compiledIndexerMod.SemanticIndexer(f.rlsDb, f.metadata, f.capabilities.functions, {
      batchSize: 32,
      embeddingConcurrency: 32,
    });

    // Pass 1 (backfill): 25 succeed, 7 hit ProviderBudgetExceeded('concurrency') -> MUST NOT advance backfill_pending!
    assert.equal(await indexer.scanOne(true), false, 'Backfill with ProviderBudgetExceeded must back off without advancing');
    let cursor = (
      await f.adminDb.query<{ state: string; backfill_pending: boolean; error: string | null; backed_off: boolean; position: string }>(
        `SELECT state, backfill_pending, error, (last_scan > now()) AS backed_off, position::text
         FROM ${f.adminDb.schema}.semantic_index_cursors
         WHERE ontology = $1 AND name = 'BulkheadNotes' AND owner = $2`,
        [f.model.document.id, ownerA.owner],
      )
    ).rows[0]!;
    assert.equal(cursor.state, 'active', 'Cursor must remain active after ProviderBudgetExceeded');
    assert.equal(cursor.backfill_pending, true, 'Backfill cursor MUST remain pending when subset hits ProviderBudgetExceeded');
    assert.equal(cursor.backed_off, true, 'Cursor must set future backoff timestamp on last_scan');
    assert.match(cursor.error ?? '', /ProviderBudgetExceeded|concurrency/i);
    assert.equal((await semantic.status(f.accessA, f.model, 'BulkheadNotes')).currentAuthorizedObjects, 25);

    // Pass 2 (backfill retry after provider recovers): ONLY the 7 missing items are embedded, all 32 indexed!
    rejectSubset = false;
    const callsBeforeRetry = embedCalls;
    assert.equal(await indexer.scanOne(true), true);
    assert.equal(embedCalls - callsBeforeRetry, 7, 'Already-persisted 25 siblings must be skipped as unchanged on retry');
    assert.equal((await semantic.status(f.accessA, f.model, 'BulkheadNotes')).currentAuthorizedObjects, 32);
    cursor = (
      await f.adminDb.query<{ state: string; backfill_pending: boolean; error: string | null; backed_off: boolean; position: string }>(
        `SELECT state, backfill_pending, error, (last_scan > now()) AS backed_off, position::text
         FROM ${f.adminDb.schema}.semantic_index_cursors
         WHERE ontology = $1 AND name = 'BulkheadNotes' AND owner = $2`,
        [f.model.document.id, ownerA.owner],
      )
    ).rows[0]!;
    assert.equal(cursor.backfill_pending, false);
    assert.equal(cursor.error, null);
    const positionBeforeEdit = cursor.position;

    // Pass 3 (incremental): edit 12 notes, reject 3 with ProviderBudgetExceeded('rate') -> position MUST NOT advance!
    rejectSubset = true;
    await f.rlsDb.withOwner(ownerA.owner, () =>
      f.rlsDb.transaction(async client => {
        const graph = new Objects(f.rlsDb, f.model, f.accessA, client);
        for (let i = 0; i < 12; i++) {
          const id = `bnote-${String(i).padStart(2, '0')}`;
          await graph.edit({ type: 'OperationalNote', id }, 1, { body: `updated:${id}` });
        }
      }),
    );

    assert.equal(await indexer.scanOne(true), false, 'Incremental scan with ProviderBudgetExceeded must NOT advance cursor');
    cursor = (
      await f.adminDb.query<{ state: string; backfill_pending: boolean; error: string | null; backed_off: boolean; position: string }>(
        `SELECT state, backfill_pending, error, (last_scan > now()) AS backed_off, position::text
         FROM ${f.adminDb.schema}.semantic_index_cursors
         WHERE ontology = $1 AND name = 'BulkheadNotes' AND owner = $2`,
        [f.model.document.id, ownerA.owner],
      )
    ).rows[0]!;
    assert.equal(cursor.state, 'active');
    assert.equal(cursor.position, positionBeforeEdit, 'Incremental commit position MUST NOT advance past ProviderBudgetExceeded items');
    assert.equal(cursor.backed_off, true);

    // Pass 4 (incremental retry after provider recovers): ONLY the 3 rejected items embed, cursor advances!
    rejectSubset = false;
    const callsBeforeIncRetry = embedCalls;
    assert.equal(await indexer.scanOne(true), true);
    assert.equal(embedCalls - callsBeforeIncRetry, 3, 'Only the 3 previously rate-limited items must be embedded on retry');
    cursor = (
      await f.adminDb.query<{ state: string; backfill_pending: boolean; error: string | null; backed_off: boolean; position: string }>(
        `SELECT state, backfill_pending, error, (last_scan > now()) AS backed_off, position::text
         FROM ${f.adminDb.schema}.semantic_index_cursors
         WHERE ontology = $1 AND name = 'BulkheadNotes' AND owner = $2`,
        [f.model.document.id, ownerA.owner],
      )
    ).rows[0]!;
    assert.ok(BigInt(cursor.position) > BigInt(positionBeforeEdit), 'Position must advance once all items succeed');
    assert.equal(cursor.error, null);
    assert.equal((await semantic.status(f.accessA, f.model, 'BulkheadNotes')).currentAuthorizedObjects, 32);
  } finally {
    await f.close();
  }
});

test('8. [PR #157 P2 Fix] SemanticSearch.configure auto-provisions HNSW with concurrent: true (CREATE INDEX CONCURRENTLY outside any open transaction)', async () => {
  const compiledSemanticMod = await import(pathToFileURL(resolve('dist/engine/packages/runtime/semantic.js')).href) as {
    SemanticSearch: typeof SemanticSearch;
  };
  const embedFn: VersionedFunction = {
    definition: {
      apiName: 'HnswConcEmbed',
      description: 'Embedder for HNSW concurrent DDL verification',
      version: 'v1',
      parameters: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'], additionalProperties: false },
      returns: { type: 'array', items: { type: 'number' }, minItems: 4, maxItems: 4 },
    },
    implementationId: 'hnsw-conc-embed-v1',
    handler: async () => [1, 0, 0, 0],
  };

  const f = await createRlsFixture({ functions: [embedFn] });
  try {
    // Intercept adminDb.query to simulate a pgvector+hnsw-capable PG catalog and capture the exact CREATE INDEX DDL
    // and whether a transaction is open when it executes!
    const capturedDdl: Array<{ sql: string; inTx: boolean }> = [];
    let txDepth = 0;
    const origQuery = f.adminDb.query.bind(f.adminDb);
    f.adminDb.query = (async (text: string, values?: unknown[], client?: Parameters<typeof origQuery>[2]) => {
      if (text === 'BEGIN') txDepth++;
      if (text === 'COMMIT' || text === 'ROLLBACK') txDepth = Math.max(0, txDepth - 1);
      if (text.includes('pg_extension') && text.includes("extname='vector'")) {
        return { rows: [{ namespace: 'public' }], rowCount: 1 } as unknown as Awaited<ReturnType<typeof origQuery>>;
      }
      if (text.includes("pg_am WHERE amname='hnsw'")) {
        return { rows: [{ ok: true }], rowCount: 1 } as unknown as Awaited<ReturnType<typeof origQuery>>;
      }
      if (/CREATE\s+INDEX\b/i.test(text) && /USING\s+hnsw\b/i.test(text)) {
        capturedDdl.push({ sql: text, inTx: txDepth > 0 || client !== undefined });
        return { rows: [], rowCount: 0 } as unknown as Awaited<ReturnType<typeof origQuery>>;
      }
      return origQuery(text, values, client);
    }) as typeof f.adminDb.query;

    try {
      const adminCap = assembleRuntime(
        f.adminDb,
        f.model.document.functionTypes,
        new Map([['ReadOpsNotes', async () => ({})]]),
        new Map([['OpsNotesFeed', { async assertCurrent() {}, async apply(): Promise<never> { throw new Error('unused'); } }]]),
        { functions: [embedFn] },
      );
      const adminAccess = await Access.load(f.adminDb, ownerA);
      const semantic = new compiledSemanticMod.SemanticSearch(f.adminDb, adminCap.functions);
      await semantic.configure(adminAccess, f.model, {
        name: 'ConcurrentHnswIndex',
        type: 'OperationalNote',
        property: 'body',
        embeddingFunction: 'HnswConcEmbed',
        dimensions: 4,
      });
    } finally {
      f.adminDb.query = origQuery;
    }

    assert.equal(capturedDdl.length, 1, 'SemanticSearch.configure must issue exactly 1 HNSW index DDL when pgvector+hnsw are available');
    assert.match(
      capturedDdl[0]!.sql,
      /CREATE\s+INDEX\s+CONCURRENTLY\s+IF\s+NOT\s+EXISTS/i,
      `Auto-provisioned HNSW index MUST use CREATE INDEX CONCURRENTLY; got: ${capturedDdl[0]!.sql}`,
    );
    assert.equal(
      capturedDdl[0]!.inTx,
      false,
      'CREATE INDEX CONCURRENTLY must execute outside any open transaction so shared semantic_vectors writes are never blocked',
    );
  } finally {
    await f.close();
  }
});

test('9. [PR #157 P1 Fix] Rejected ordinary F3 retry of delivery_unknown Data Health alert preserves monotonic delivery_unknown and keeps deleteCheck fenced with 409', async () => {
  const compiledDhMod = await import(pathToFileURL(resolve('dist/engine/packages/runtime/data-health.js')).href) as {
    DataHealthEngine: typeof DataHealthEngine;
    UnresolvedDataHealthDeliveriesError: typeof UnresolvedDataHealthDeliveriesError;
  };
  const compiledEgressMod = await import(pathToFileURL(resolve('dist/engine/packages/runtime/notification-egress.js')).href) as {
    NotificationEgressDispatcher: typeof NotificationEgressDispatcher;
  };

  const f = await createRlsFixture();
  let mode: 'drop' | 'feishu_reject' = 'drop';
  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const chunks: Buffer[] = [];
    req.on('data', chunk => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
    req.on('end', () => {
      if (mode === 'drop') {
        req.socket.destroy();
        return;
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ code: 19024, msg: 'Key Words Not Match' }));
    });
  });
  await new Promise<void>(resolveListen => server.listen(0, '127.0.0.1', resolveListen));
  const port = (server.address() as AddressInfo).port;

  try {
    const dispatcher = new compiledEgressMod.NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: true });
    await dispatcher.registerTarget(f.accessA, f.model, {
      name: 'feishu:monotonic-unknown',
      egressType: 'feishu_webhook',
      url: `http://127.0.0.1:${port}/feishu`,
    });

    const engine = new compiledDhMod.DataHealthEngine(f.rlsDb);
    const check = await engine.registerCheck(f.accessA, f.model, {
      name: 'monotonic-unknown-check',
      kind: 'freshness',
      target: { kind: 'object_type', objectType: 'OperationalNote' },
      config: { maxStalenessSeconds: 60 },
      egressTarget: 'feishu:monotonic-unknown',
    });
    const ev = await engine.evaluateCheck(f.accessA, f.model, { checkId: check.id });
    assert.equal(ev.alert.action, 'emitted');
    const notificationId = ev.alert.notificationId!;

    // Attempt #1: post-receive socket drop -> delivery_unknown
    const att1 = await dispatcher.deliverNotification(f.accessA, f.model, { notificationId });
    assert.equal(att1.outcome, 'delivery_unknown');
    assert.equal(att1.deliveryState, 'delivery_unknown');

    // Attempt #2: ordinary retry returns Feishu HTTP 200 { code: 19024 } (rejected) -> MUST preserve delivery_unknown!
    mode = 'feishu_reject';
    const att2 = await dispatcher.deliverNotification(f.accessA, f.model, { notificationId });
    assert.equal(att2.outcome, 'business_rejected');
    assert.equal(
      att2.deliveryState,
      'delivery_unknown',
      'Rejected ordinary retry of delivery_unknown MUST retain delivery_unknown (never downgrade to rejected)',
    );
    assert.equal(att2.reconciledAt, null, 'Rejected ordinary retry MUST NOT set reconciledAt');

    // Verify persisted data_health_alerts remains delivery_unknown with 2 recorded audit attempts
    const alertsAfterRetry = await engine.listAlerts(f.accessA, f.model, { checkId: check.id });
    assert.equal(alertsAfterRetry.length, 1);
    assert.equal(alertsAfterRetry[0]!.deliveryState, 'delivery_unknown');
    assert.equal(alertsAfterRetry[0]!.deliveryAttemptCount, 2);

    const dhAttempts = await engine.listAlertDeliveryAttempts(f.accessA, f.model, { alertId: alertsAfterRetry[0]!.id });
    assert.equal(dhAttempts.length, 2);
    assert.equal(dhAttempts[0]!.outcome, 'disconnect_after_send');
    assert.equal(dhAttempts[1]!.outcome, 'business_rejected');
    assert.equal(dhAttempts[1]!.resultingDeliveryState, 'rejected');

    // deleteCheck MUST STILL fail closed with 409 UnresolvedDataHealthDeliveriesError!
    await assert.rejects(
      engine.deleteCheck(f.accessA, f.model, { checkId: check.id }),
      compiledDhMod.UnresolvedDataHealthDeliveriesError,
      'deleteCheck MUST remain fenced with 409 after rejected ordinary retry of delivery_unknown',
    );

    // Explicit out-of-band operator reconciliation cleanly resolves delivery_unknown -> rejected and unblocks deleteCheck!
    const reconciled = await dispatcher.reconcileDelivery(f.accessA, f.model, {
      notificationId,
      outcome: 'rejected',
      businessCode: 19024,
      error: 'Operator confirmed first attempt was not received',
    });
    assert.equal(reconciled.deliveryState, 'rejected');
    assert.ok(reconciled.reconciledAt);

    const alertsAfterReconcile = await engine.listAlerts(f.accessA, f.model, { checkId: check.id });
    assert.equal(alertsAfterReconcile[0]!.deliveryState, 'rejected');

    const deleted = await engine.deleteCheck(f.accessA, f.model, { checkId: check.id });
    assert.equal(deleted.deleted, true);
  } finally {
    await new Promise<void>(resolveClose => server.close(() => resolveClose()));
    await f.close();
  }
});

test('10. [PR #157 Round 2 P1 Fix] DataHealthScheduler prevents duplicate evaluation within eval_interval_seconds when dispatch completion pauses past lease TTL', async () => {
  const compiledDhMod = await import(pathToFileURL(resolve('dist/engine/packages/runtime/data-health.js')).href) as {
    DataHealthEngine: typeof DataHealthEngine;
    DataHealthScheduler: typeof DataHealthScheduler;
  };

  const f = await createRlsFixture();
  try {
    const engine = new compiledDhMod.DataHealthEngine(f.rlsDb);
    const check = await engine.registerCheck(f.accessA, f.model, {
      name: 'pause-after-commit-no-dup',
      kind: 'freshness',
      target: { kind: 'object_type', objectType: 'OperationalNote' },
      config: { maxStalenessSeconds: 60 },
      evalIntervalSeconds: 60,
    });

    const schedA = new compiledDhMod.DataHealthScheduler(f.rlsDb, { engine, leaseMs: 500 });
    const schedB = new compiledDhMod.DataHealthScheduler(f.rlsDb, { engine, leaseMs: 500 });

    let evalCommittedResolve!: () => void;
    const evalCommitted = new Promise<void>(r => {
      evalCommittedResolve = r;
    });

    // Worker A evaluates and commits, then pauses 1550ms BEFORE updating `data_health_check_dispatch`
    // (exceeding the 500ms lease TTL by >3x!).
    const workerAPromise = schedA.tickOne(f.metadata, {
      leaseMs: 500,
      onAfterEvaluate: async () => {
        evalCommittedResolve();
        await delay(1550);
      },
    });

    await evalCommitted;
    // Wait 700ms so Worker A's 500ms dispatch lease expires while Worker A is still paused.
    await delay(700);

    // Worker B polls TWICE while Worker A is paused: MUST see 0 due evaluations and repair dispatch!
    const workerBFirst = await schedB.tickOne(f.metadata, { leaseMs: 500 });
    assert.equal(
      workerBFirst,
      undefined,
      'Worker B must NOT duplicate-evaluate within 60s interval after Worker A committed evaluation',
    );
    const workerBSecond = await schedB.tickOne(f.metadata, { leaseMs: 500 });
    assert.equal(
      workerBSecond,
      undefined,
      'Subsequent Worker B poll must also see 0 due evaluations once dispatch next_run_at is repaired',
    );

    const workerAResult = await workerAPromise;
    assert.ok(workerAResult);
    assert.equal(workerAResult.checkId, check.id);

    // Confirm exactly 1 evaluation was recorded across the entire window.
    const evalRows = await f.rlsDb.withOwner(ownerA.owner, () =>
      f.rlsDb.query<{ cnt: number }>(
        `SELECT count(*)::int AS cnt FROM ${f.schema}.data_health_evaluations WHERE check_id = $1`,
        [check.id],
      ),
    );
    assert.equal(evalRows.rows[0]?.cnt, 1, 'Exactly 1 evaluation must exist despite post-commit dispatch pause');

    // Confirm dispatch row was cleanly advanced past now + 50s and lease cleared.
    const dispatchRow = (
      await f.rlsDb.query<{ next_run_at: Date; claim_token: string | null }>(
        `SELECT next_run_at, claim_token FROM ${f.schema}.data_health_check_dispatch WHERE check_id = $1`,
        [check.id],
      )
    ).rows[0]!;
    assert.equal(dispatchRow.claim_token, null);
    assert.ok(
      new Date(dispatchRow.next_run_at).getTime() > Date.now() + 50_000,
      'Dispatch next_run_at must be advanced by the full 60s interval',
    );
  } finally {
    await f.close();
  }
});

test('11. [PR #157 Round 2 P1 Fix] Slow legacy dataHealthAlertDeliverer renews shared delivery claim lease via heartbeat so concurrent F3 never double-sends, and fences completion', async () => {
  const compiledDhMod = await import(pathToFileURL(resolve('dist/engine/packages/runtime/data-health.js')).href) as {
    DataHealthEngine: typeof DataHealthEngine;
  };
  const compiledEgressMod = await import(pathToFileURL(resolve('dist/engine/packages/runtime/notification-egress.js')).href) as {
    NotificationEgressDispatcher: typeof NotificationEgressDispatcher;
  };
  const compiledIdentityMod = await import(pathToFileURL(resolve('dist/engine/packages/core/identity.js')).href) as {
    Conflict: new (...args: unknown[]) => Error;
  };

  const f = await createRlsFixture();
  let f3HttpPosts = 0;
  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const chunks: Buffer[] = [];
    req.on('data', chunk => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
    req.on('end', () => {
      f3HttpPosts++;
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, id: `f3-rcpt-${f3HttpPosts}` }));
    });
  });
  await new Promise<void>(resolveListen => server.listen(0, '127.0.0.1', resolveListen));
  const port = (server.address() as AddressInfo).port;

  try {
    const dispatcher = new compiledEgressMod.NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: true });
    await dispatcher.registerTarget(f.accessA, f.model, {
      name: 'webhook:slow-legacy-heartbeat',
      egressType: 'webhook',
      url: `http://127.0.0.1:${port}/webhook`,
    });

    const engine = new compiledDhMod.DataHealthEngine(f.rlsDb);
    const check = await engine.registerCheck(f.accessA, f.model, {
      name: 'slow-legacy-heartbeat-check',
      kind: 'freshness',
      target: { kind: 'object_type', objectType: 'OperationalNote' },
      config: { maxStalenessSeconds: 60 },
      egressTarget: 'webhook:slow-legacy-heartbeat',
    });
    const ev = await engine.evaluateCheck(f.accessA, f.model, { checkId: check.id });
    assert.equal(ev.alert.action, 'emitted');
    const alertId = ev.alert.alertId!;
    const notificationId = ev.alert.notificationId!;

    let legacySends = 0;
    let legacyStartedResolve!: () => void;
    const legacyStarted = new Promise<void>(r => {
      legacyStartedResolve = r;
    });

    // Legacy deliverer holds its response for 1200ms on a 500ms claim lease (2.4x initial TTL).
    const slowLegacyDeliverer = {
      async deliver(alert: { deliveryId: string }) {
        legacySends++;
        legacyStartedResolve();
        await delay(1200);
        return {
          attemptId: `slow-legacy-attempt-${alert.deliveryId}`,
          outcome: 'delivered' as const,
          httpStatus: 200,
          receiptId: 'slow-legacy-rcpt-1',
        };
      },
    };

    const legacySweepPromise = engine.sweepPendingAlertsForWorker(f.metadata, slowLegacyDeliverer, {
      claimLeaseMs: 500,
    });

    await legacyStarted;

    // While legacy deliverer is in flight past the initial 500ms lease, poll F3 concurrently 5 times!
    const f3Results: Array<{ swept: number; delivered: number }> = [];
    for (let i = 0; i < 5; i++) {
      await delay(200);
      f3Results.push(await dispatcher.sweepPendingDeliveriesForWorker(f.metadata));
    }

    const legacyResult = await legacySweepPromise;
    const f3After = await dispatcher.sweepPendingDeliveriesForWorker(f.metadata);

    assert.equal(legacyResult.delivered, 1);
    assert.equal(legacyResult.errors, 0);
    assert.equal(legacySends, 1, 'Legacy deliverer must send exactly once');
    assert.equal(f3HttpPosts, 0, 'Heartbeat must keep shared claim alive so F3 sends 0 duplicate POSTs');
    assert.equal(legacySends + f3HttpPosts, 1, 'Total external deliveries across legacy + F3 must be strictly 1');
    assert.equal(f3Results.reduce((acc, r) => acc + r.delivered, 0), 0);
    assert.equal(f3After.delivered, 0);

    // Verify linked process_notifications row is cleanly delivered with claim token cleared.
    const pnRow = await f.rlsDb.withOwner(ownerA.owner, async () =>
      (
        await f.rlsDb.query<{ delivery_state: string; delivery_claim_token: string | null; attempt_count: number }>(
          `SELECT delivery_state, delivery_claim_token, attempt_count
             FROM ${f.schema}.process_notifications
            WHERE id = $1`,
          [notificationId],
        )
      ).rows[0]!,
    );
    assert.equal(pnRow.delivery_state, 'delivered');
    assert.equal(pnRow.delivery_claim_token, null);
    assert.equal(pnRow.attempt_count, 1);

    // Also verify fenced completion rejects stale `expectedDeliveryClaimToken` without mutating state.
    const check2 = await engine.registerCheck(f.accessA, f.model, {
      name: 'fenced-completion-check',
      kind: 'freshness',
      target: { kind: 'object_type', objectType: 'OperationalNote' },
      config: { maxStalenessSeconds: 60 },
      egressTarget: 'webhook:slow-legacy-heartbeat',
    });
    const ev2 = await engine.evaluateCheck(f.accessA, f.model, { checkId: check2.id });
    assert.equal(ev2.alert.action, 'emitted');
    const liveToken = randomUUID();
    await f.rlsDb.withOwner(ownerA.owner, () =>
      f.rlsDb.query(
        `UPDATE ${f.schema}.process_notifications
            SET delivery_claim_token = $2,
                delivery_claim_expires_at = clock_timestamp() + interval '30 seconds'
          WHERE id = $1`,
        [ev2.alert.notificationId!, liveToken],
      ),
    );
    const deliveryAccessA = await Access.load(f.rlsDb, {
      owner: ownerA.owner,
      scopes: [...ownerA.scopes, 'data_health:delivery:write'],
    });
    await assert.rejects(
      engine.recordAlertDeliveryOutcome(
        deliveryAccessA,
        f.model,
        {
          alertId: ev2.alert.alertId!,
          deliveryId: ev2.alert.deliveryId!,
          attemptId: 'stale-fenced-attempt',
          outcome: 'delivered',
          httpStatus: 200,
          receiptId: 'stale-rcpt',
        },
        { expectedDeliveryClaimToken: randomUUID() },
      ),
      compiledIdentityMod.Conflict,
      'recordAlertDeliveryOutcome must fail closed when expectedDeliveryClaimToken does not match live claim',
    );
    assert.equal((await engine.listAlerts(f.accessA, f.model, { checkId: check2.id }))[0]!.deliveryState, 'pending');
    assert.equal((await engine.listAlerts(f.accessA, f.model, { checkId: check.id }))[0]!.id, alertId);
  } finally {
    await new Promise<void>(resolveClose => server.close(() => resolveClose()));
    await f.close();
  }
});

test('12. [PR #157 Round 2 P2 Fix] Idle watchMachinery ticks skip change_subscriptions row rewrites (xmin unchanged) while preserving release-change & commit wakes', async () => {
  const compiledSubsMod = await import(pathToFileURL(resolve('dist/engine/packages/runtime/change-subscriptions.js')).href) as {
    ChangeSubscriptions: typeof ChangeSubscriptions;
  };
  const compiledMachWatchMod = await import(pathToFileURL(resolve('dist/engine/packages/runtime/machinery-watch.js')).href) as {
    MachineryWatchPlanner: new (...args: unknown[]) => unknown;
  };
  const compiledMachExecMod = await import(pathToFileURL(resolve('dist/engine/packages/runtime/machinery-execution.js')).href) as {
    MachineryExecution: new (...args: unknown[]) => unknown;
  };
  const compiledTasksMod = await import(pathToFileURL(resolve('dist/engine/packages/runtime/tasks.js')).href) as {
    Tasks: typeof Tasks;
  };
  const compiledObjectsMod = await import(pathToFileURL(resolve('dist/engine/packages/runtime/objects.js')).href) as {
    Objects: typeof Objects;
  };

  const f = await createRlsFixture({ withMachinery: true });
  try {
    const graph = new compiledObjectsMod.Objects(f.rlsDb, f.model, f.accessA);
    const tasks = new compiledTasksMod.Tasks(f.rlsDb, f.metadata);
    const machExec = new compiledMachExecMod.MachineryExecution(f.rlsDb, f.capabilities.actions);
    const planner = new compiledMachWatchMod.MachineryWatchPlanner(f.rlsDb, f.metadata, machExec);
    const subs = new compiledSubsMod.ChangeSubscriptions(
      f.rlsDb,
      tasks,
      planner as never,
      f.metadata,
    );

    const noteRef = { type: 'OperationalNote', id: 'mach-idle-note-1' };
    await f.rlsDb.withOwner(ownerA.owner, () =>
      graph.create(noteRef, {
        id: noteRef.id,
        title: 'Machinery Idle Check',
        body: 'Body text',
        status: 'open',
      }),
    );

    const sub = await f.rlsDb.withOwner(ownerA.owner, () =>
      subs.watchMachinery(f.accessA, f.model, {
        requestId: 'watch-machinery-idle-1',
        conversationId: 'conv-machinery-idle',
        object: noteRef,
      }),
    );

    const readSubState = () =>
      f.rlsDb.withOwner(ownerA.owner, async () =>
        (
          await f.rlsDb.query<{ xmin: string; position: string; cancelled_at: Date | null }>(
            `SELECT xmin::text AS xmin, position::text AS position, cancelled_at
               FROM ${f.schema}.change_subscriptions
              WHERE id = $1`,
            [sub.id],
          )
        ).rows[0]!,
      );

    const initial = await readSubState();

    // Idle tick #1: position & release unchanged -> returns false AND xmin must NOT change!
    assert.equal(await subs.scanOne(), false, 'Idle watchMachinery tick #1 must return false');
    const afterTick1 = await readSubState();
    assert.equal(afterTick1.xmin, initial.xmin, 'Idle watchMachinery tick #1 must NOT rewrite subscription row (xmin stable)');
    assert.equal(afterTick1.position, initial.position);

    // Wait 1100ms past the 1-second scan interval and run idle tick #2 -> xmin STILL identical!
    await delay(1100);
    assert.equal(await subs.scanOne(), false, 'Idle watchMachinery tick #2 after 1100ms must return false');
    const afterTick2 = await readSubState();
    assert.equal(afterTick2.xmin, initial.xmin, 'Idle watchMachinery tick #2 after 1100ms must NOT rewrite subscription row (xmin stable)');
    assert.equal(afterTick2.position, initial.position);
    assert.equal(afterTick2.cancelled_at, null);

    // Positive check 1: committing a relevant state transition MUST wake & advance position!
    await f.rlsDb.withOwner(ownerA.owner, async () => {
      const currentNote = await graph.read(noteRef);
      await graph.edit(noteRef, currentNote.revision, { status: 'triaged' });
    });
    assert.equal(await subs.scanOne(), true, 'watchMachinery must scan and wake when watched object changes');
    const afterChange = await readSubState();
    assert.ok(BigInt(afterChange.position) > BigInt(initial.position), 'watchMachinery position must advance after commit');
    const wakeCount = await f.rlsDb.withOwner(ownerA.owner, async () =>
      (
        await f.rlsDb.query<{ cnt: number }>(
          `SELECT count(*)::int AS cnt FROM ${f.schema}.tasks WHERE conversation_id = $1`,
          ['conv-machinery-idle'],
        )
      ).rows[0]!.cnt,
    );
    assert.equal(wakeCount, 1, 'watchMachinery must submit 1 machinery_replanned wake task');

    // Positive check 2: publishing a new Ontology release with 0 new object commits MUST still detect
    // release change and cancel the stale-release machinery subscription!
    // Mark the wake task from Positive check 1 completed so publication activation is allowed.
    await f.adminDb.query(
      `UPDATE ${f.adminDb.schema}.tasks SET state = 'completed' WHERE conversation_id = $1`,
      ['conv-machinery-idle'],
    );
    const v2Doc = buildTestOntology([], { withMachinery: true });
    v2Doc.version = '2';
    const adminMeta = new Metadata(f.adminDb, v2Doc.id);
    const publisher = await Access.load(f.adminDb, { owner: 'f5-publisher', scopes: ['ontology:write'] });
    const fnMap = new Map([['ReadOpsNotes', async () => ({})]]);
    const srcMap = new Map([['OpsNotesFeed', { async assertCurrent() {}, async apply(): Promise<never> { throw new Error('Unexpected'); } }]]);
    const v2Cap = assembleRuntime(f.adminDb, v2Doc.functionTypes, fnMap, srcMap);
    await adminMeta.publish(v2Doc, v2Cap, publisher);

    await delay(1100);
    assert.equal(await subs.scanOne(), true, 'watchMachinery must still detect release change even with 0 new object commits');
    const afterReleaseChange = await readSubState();
    assert.ok(afterReleaseChange.cancelled_at !== null, 'Stale-release machinery subscription must be cancelled');
  } finally {
    await f.close();
  }
});
