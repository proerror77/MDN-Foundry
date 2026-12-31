import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { channel as diagnosticsChannel } from 'node:diagnostics_channel';
import { once } from 'node:events';
import { existsSync } from 'node:fs';
import { createServer, type ClientRequest, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { resolve } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import pg from 'pg';
import { MCP_AGENT_CORE_TOOLS } from '../apps/gateway/mcp-profiles.js';
import { createWorker } from '../apps/worker/start.js';
import { Conflict, InvalidInput, PermissionDenied, type Principal } from '../packages/core/identity.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { agentRunRoute, resolveAgentRunAddresses } from '../packages/runtime/agent-run-egress.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import {
  AUTOMATE_PLATFORM_DEFAULTS,
  AUTOMATE_PLATFORM_LIMITS,
  STORM_BREAKER_PAUSE_REASON,
  resolveRuleGuardrails,
} from '../packages/runtime/automate-guardrails.js';
import { Automation } from '../packages/runtime/automation.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { ModelEgress } from '../packages/runtime/model-egress.js';
import {
  evaluateEgressReceipt,
  NotificationEgressDispatcher,
  notificationEgressSecretResource,
} from '../packages/runtime/notification-egress.js';
import { Objects } from '../packages/runtime/objects.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import {
  NOTIFICATION_DELIVERY_SEMANTICS,
  PROCESS_NOTIFICATIONS_NOTIFY_CHANNEL,
  PROCESS_NOTIFICATIONS_WAKE_PAYLOAD,
  ProcessNotifications,
} from '../packages/runtime/process-notifications.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import type { WorkflowLlmDriver } from '../packages/runtime/workflow-llm.js';

const testOntology: OntologyDocument = {
  id: 'Wave1F3AutomateEgress',
  version: '1',
  objectTypes: [
    {
      apiName: 'AlertTicket',
      displayName: 'Alert Ticket',
      description: 'Operational alert ticket for Wave 1 F3 testing',
      primaryKey: 'id',
      titleProperty: 'title',
      properties: {
        id: { description: 'Ticket ID', schema: { type: 'string' }, required: true },
        title: { description: 'Title', schema: { type: 'string' }, required: true },
        status: { description: 'Status', schema: { type: 'string', enum: ['open', 'acked', 'closed'] }, required: true },
      },
      interfaces: {},
    },
  ],
  interfaceTypes: [],
  linkTypes: [],
  actionTypes: [
    {
      apiName: 'AckTicket',
      description: 'Acknowledge a ticket',
      objectParameters: { ticket: 'AlertTicket' },
      submissionCriteria: [],
      parameters: {
        type: 'object',
        properties: {
          ticket: { type: 'object' },
          expectedRevision: { type: 'integer' },
        },
        required: ['ticket', 'expectedRevision'],
        additionalProperties: false,
      },
      rules: [
        {
          op: 'editObject',
          object: { parameter: 'ticket' },
          expectedRevision: { parameter: 'expectedRevision' },
          properties: { status: { literal: 'acked' } },
        },
      ],
      result: { type: 'AlertTicket', id: { parameter: 'ticket', path: ['id'] } },
    },
  ],
  functionTypes: [],
  dataSources: [],
};

const ownerA: Principal = {
  owner: 'f3-owner-alpha',
  scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
};

const ownerB: Principal = {
  owner: 'f3-owner-beta',
  scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
};

function createFailOnCallLlmSpy() {
  let calls = 0;
  const driver: WorkflowLlmDriver = {
    model: 'f3-zero-llm-spy',
    supportedModels: [{ provider: 'spy', name: 'f3-zero-llm-spy' }],
    async run() {
      calls++;
      throw new Error('ZERO-LLM VIOLATION: WorkflowLlmDriver.run() must never be called by storm breaker');
    },
    async runConfigured() {
      calls++;
      throw new Error('ZERO-LLM VIOLATION: WorkflowLlmDriver.runConfigured() must never be called by storm breaker');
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
    throw new Error('ZERO-LLM VIOLATION: ModelEgress.decide() must never be called by storm breaker');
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

async function createRlsFixture(doc: OntologyDocument = testOntology) {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.ok(url, 'EIGOS_TEST_DATABASE_URL must be set');
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');

  const schema = 'eigos_f3_' + randomUUID().replaceAll('-', '').slice(0, 20);
  const roleName = 'f3_rls_' + randomUUID().replaceAll('-', '').slice(0, 12);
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
    const { tables } = await installOwnerIsolation(adminDb);
    for (const table of tables) {
      await adminDb.query(`ALTER TABLE ${adminDb.schema}.${table} FORCE ROW LEVEL SECURITY`);
    }
    await adminDb.query(`CREATE ROLE "${roleName}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS`);
    await adminDb.query(`GRANT USAGE ON SCHEMA ${adminDb.schema} TO "${roleName}"`);
    await adminDb.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${adminDb.schema} TO "${roleName}"`);
    await adminDb.query(`GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} TO "${roleName}"`);

    const roleUrl = new URL(url);
    roleUrl.username = roleName;
    roleUrl.password = 'synthetic-only';
    const roleConnectionString = roleUrl.toString();

    rlsDb = new Database(roleConnectionString, schema, undefined, undefined, true);
    await assertOwnerIsolation(rlsDb);

    const adminMetadata = new Metadata(adminDb, doc.id);
    const adminRuntime = assembleRuntime(adminDb, [], new Map(), new Map());
    const publisherPrincipal: Principal = { owner: 'f3-publisher', scopes: ['ontology:read', 'ontology:write'] };
    await setGrants(adminDb, publisherPrincipal.owner, [
      { resource: doc.id, permission: 'view_definition' },
      { resource: doc.id, permission: 'manage_definition' },
    ]);
    const publisherAccess = await Access.load(adminDb, publisherPrincipal);
    const model = await adminMetadata.publish(doc, adminRuntime, publisherAccess);
    await setGrants(adminDb, ownerA.owner, businessGrants(model));
    await setGrants(adminDb, ownerB.owner, businessGrants(model));

    const metadata = new Metadata(rlsDb, doc.id);
    const runtime = assembleRuntime(rlsDb, [], new Map(), new Map());
    const accessA = await Access.load(rlsDb, ownerA);
    const accessB = await Access.load(rlsDb, ownerB);

    const openFreshRlsDb = () => new Database(roleConnectionString, schema, undefined, undefined, true);

    return {
      schema,
      roleName,
      roleConnectionString,
      adminDb,
      rlsDb,
      metadata,
      model,
      runtime,
      accessA,
      accessB,
      openFreshRlsDb,
      close,
    };
  } catch (err) {
    await close();
    throw err;
  }
}

async function startMockServer(handler: (req: IncomingMessage, body: string, res: ServerResponse) => void) {
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', chunk => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
    req.on('end', () => {
      handler(req, Buffer.concat(chunks).toString('utf8'), res);
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const port = (server.address() as AddressInfo).port;
  return {
    url: `http://127.0.0.1:${port}/hook`,
    close: () =>
      new Promise<void>(resolveClose => {
        server.close(() => resolveClose());
        server.closeAllConnections?.();
      }),
  };
}

test('1. Compiled dist/engine parity, Automate platform safe defaults, extreme clamping, and MCP agent-core tool budget', async t => {
  const distGuardrailsPath = resolve('dist/engine/packages/runtime/automate-guardrails.js');
  const distEgressPath = resolve('dist/engine/packages/runtime/notification-egress.js');
  const distNotificationsPath = resolve('dist/engine/packages/runtime/process-notifications.js');
  assert.equal(existsSync(distGuardrailsPath), true, 'dist/engine automate-guardrails.js must be compiled');
  assert.equal(existsSync(distEgressPath), true, 'dist/engine notification-egress.js must be compiled');
  assert.equal(existsSync(distNotificationsPath), true, 'dist/engine process-notifications.js must be compiled');

  const compiledGuardrails = (await import(pathToFileURL(distGuardrailsPath).href)) as {
    resolveRuleGuardrails: typeof resolveRuleGuardrails;
    AUTOMATE_PLATFORM_DEFAULTS: typeof AUTOMATE_PLATFORM_DEFAULTS;
    AUTOMATE_PLATFORM_LIMITS: typeof AUTOMATE_PLATFORM_LIMITS;
  };

  // Omitted fields resolve to platform safe defaults (stormBreaker enabled by default).
  const defaults = compiledGuardrails.resolveRuleGuardrails({});
  assert.deepEqual(defaults.rateLimit, AUTOMATE_PLATFORM_DEFAULTS.rateLimit);
  assert.equal(defaults.cooldownSeconds, AUTOMATE_PLATFORM_DEFAULTS.cooldownSeconds);
  assert.equal(defaults.maxInFlightRuns, AUTOMATE_PLATFORM_DEFAULTS.maxInFlightRuns);
  assert.equal(defaults.dailyRunLimit, AUTOMATE_PLATFORM_DEFAULTS.dailyRunLimit);
  assert.equal(defaults.stormBreaker.enabled, true);
  assert.equal(defaults.stormBreaker.windowSeconds, AUTOMATE_PLATFORM_DEFAULTS.stormBreaker.windowSeconds);
  assert.equal(defaults.stormBreaker.maxTriggersInWindow, AUTOMATE_PLATFORM_DEFAULTS.stormBreaker.maxTriggersInWindow);
  assert.deepEqual(defaults.clampedFields, []);

  // Unsafe extremes are clamped into platform bounds.
  const clamped = compiledGuardrails.resolveRuleGuardrails({
    rateLimit: { maxTriggers: 999_999, windowSeconds: 999_999 },
    cooldownSeconds: 999_999,
    maxInFlightRuns: 5_000,
    dailyRunLimit: 500_000,
    stormBreaker: { enabled: true, windowSeconds: 99_999, maxTriggersInWindow: 99_999 },
  });
  assert.equal(clamped.rateLimit.maxTriggers, AUTOMATE_PLATFORM_LIMITS.rateLimit.maxTriggers);
  assert.equal(clamped.rateLimit.windowSeconds, AUTOMATE_PLATFORM_LIMITS.rateLimit.maxWindowSeconds);
  assert.equal(clamped.cooldownSeconds, AUTOMATE_PLATFORM_LIMITS.cooldownSeconds.max);
  assert.equal(clamped.maxInFlightRuns, AUTOMATE_PLATFORM_LIMITS.maxInFlightRuns.max);
  assert.equal(clamped.dailyRunLimit, AUTOMATE_PLATFORM_LIMITS.dailyRunLimit.max);
  assert.equal(clamped.stormBreaker.windowSeconds, AUTOMATE_PLATFORM_LIMITS.stormBreaker.maxWindowSeconds);
  assert.equal(clamped.stormBreaker.maxTriggersInWindow, AUTOMATE_PLATFORM_LIMITS.stormBreaker.maxTriggers);
  assert.ok(clamped.clampedFields.length >= 6);

  // Save a rule with extreme overrides via live PG17 RLS and confirm stored values are clamped.
  const f = await createRlsFixture();
  t.after(f.close);
  const automation = new Automation(f.rlsDb, f.metadata, f.runtime.actions);
  const wf = await automation.workflow(f.accessA, f.model, {
    name: 'Ack WF',
    steps: [{ name: 'Ack', action: 'AckTicket', input: { ticket: { object: true }, expectedRevision: { property: '$revision' } } }],
  });
  const saved = await automation.rule(f.accessA, f.model, {
    name: 'Clamped Rule',
    workflow: wf.id,
    query: { type: 'AlertTicket', where: { status: 'open' } },
    enabled: false,
    rateLimit: { maxTriggers: 999_999, windowSeconds: 60 },
    dailyRunLimit: 999_999,
    maxInFlightRuns: 999,
  });
  assert.equal(saved.rateLimit?.maxTriggers, AUTOMATE_PLATFORM_LIMITS.rateLimit.maxTriggers);
  assert.equal(saved.dailyRunLimit, AUTOMATE_PLATFORM_LIMITS.dailyRunLimit.max);
  assert.equal(saved.maxInFlightRuns, AUTOMATE_PLATFORM_LIMITS.maxInFlightRuns.max);

  // 17 base tools, 4 OSv2 tools, a scoped Function read and the model clearance check.
  assert.equal(MCP_AGENT_CORE_TOOLS.size, 23);
  assert.ok(MCP_AGENT_CORE_TOOLS.has('evaluate_ontology'));
  assert.equal(MCP_AGENT_CORE_TOOLS.has('ontology_resume_rule'), false);
  assert.equal(MCP_AGENT_CORE_TOOLS.has('ontology_sweep_process_notifications'), false);
});

test('2. Storm Breaker: sliding-window surge auto-pauses rule in PG, persists across restart, emits 0-LLM alert, and refuses execution until explicit resume', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  const llmSpy = createFailOnCallLlmSpy();
  const modelEgressSpy = spyModelEgressDecide();
  t.after(() => modelEgressSpy.restore());

  const automation = new Automation(f.rlsDb, f.metadata, f.runtime.actions, llmSpy.driver);
  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const objectsA = new Objects(f.rlsDb, f.model, f.accessA);

  const wf = await automation.workflow(f.accessA, f.model, {
    name: 'Storm Ack Workflow',
    steps: [{ name: 'Ack', action: 'AckTicket', input: { ticket: { object: true }, expectedRevision: { property: '$revision' } } }],
  });
  const rule = await automation.rule(f.accessA, f.model, {
    name: 'Storm Protected Rule',
    workflow: wf.id,
    query: { type: 'AlertTicket', where: { status: 'open' } },
    enabled: true,
    cooldownSeconds: 0,
    stormBreaker: { enabled: true, windowSeconds: 60, maxTriggersInWindow: 3 },
  });

  // Create 5 open tickets -> exceeds sliding-window threshold (5 > 3) in a single burst!
  await f.rlsDb.withOwner(ownerA.owner, async () => {
    for (let i = 1; i <= 5; i++) {
      await objectsA.create({ type: 'AlertTicket', id: `storm-t-${i}` }, { id: `storm-t-${i}`, title: `Burst ${i}`, status: 'open' });
    }
  });

  const scanned = await automation.scanObjectRules(true);
  assert.equal(scanned, true);

  // ZERO LLM calls during storm detection, pause, and alert emission!
  assert.equal(llmSpy.calls, 0);
  assert.equal(modelEgressSpy.calls, 0);

  // Zero surging workflow runs enqueued.
  const runsBeforeResume = (await f.rlsDb.query(`SELECT id FROM ${f.schema}.workflow_runs WHERE rule_id = $1`, [rule.id])).rows;
  assert.equal(runsBeforeResume.length, 0);

  // Deterministic storm alert emitted into process_notifications.
  const inbox = await notifications.list(f.accessA, {});
  assert.equal(inbox.items.length, 1);
  assert.equal(inbox.items[0]!.dedupKey, `automate:storm_breaker:${testOntology.id}:${rule.id}`);
  assert.equal(inbox.items[0]!.occurrenceCount, 1);
  assert.match(inbox.items[0]!.message ?? '', /STORM_BREAKER_TRIPPED/);

  // Simulate process restart with fresh Database + Automation instance.
  const restartedDb = f.openFreshRlsDb();
  t.after(() => restartedDb.close());
  const restartedMeta = new Metadata(restartedDb, testOntology.id);
  const restartedRuntime = assembleRuntime(restartedDb, [], new Map(), new Map());
  const restartedAutomation = new Automation(restartedDb, restartedMeta, restartedRuntime.actions, llmSpy.driver);
  const restartedAccessA = await Access.load(restartedDb, ownerA);

  // Verify rule persisted as paused across restart.
  const listed = await restartedAutomation.list(restartedAccessA, f.model, 'object_rules');
  const pausedRule = listed.items.find((item: Record<string, unknown>) => item.id === rule.id) as Record<string, unknown>;
  assert.ok(pausedRule);
  assert.equal(pausedRule.enabled, false);
  assert.equal(pausedRule.status, 'paused');
  assert.equal(pausedRule.pauseReason, STORM_BREAKER_PAUSE_REASON);
  assert.ok(pausedRule.pausedAt);
  assert.equal((pausedRule.stormMetrics as { observedTriggers: number }).observedTriggers, 5);

  // Refuses execution while paused (even with force scan).
  assert.equal(await restartedAutomation.scanObjectRules(true), false);

  // Silent re-enable via save_rule is rejected until explicit resumeRule.
  await assert.rejects(
    () => restartedAutomation.rule(restartedAccessA, f.model, { ...rule, enabled: true }),
    (err: unknown) => err instanceof Conflict && /storm breaker/i.test(err.message),
  );

  // Explicitly resume rule -> status returns to active and can execute normal non-surging volume.
  const resumed = await restartedAutomation.resumeRule(restartedAccessA, f.model, { id: rule.id });
  assert.equal(resumed.enabled, true);
  assert.equal(resumed.status, 'active');
  assert.equal(resumed.previousPauseReason, STORM_BREAKER_PAUSE_REASON);

  // Raise threshold or reduce open tickets to 2 so resumed scan runs cleanly without re-tripping.
  await restartedDb.withOwner(ownerA.owner, async () => {
    for (let i = 3; i <= 5; i++) {
      await new Objects(restartedDb, f.model, restartedAccessA).edit({ type: 'AlertTicket', id: `storm-t-${i}` }, 1, { status: 'closed' });
    }
  });
  assert.equal(await restartedAutomation.scanObjectRules(true), true);
  const runsAfterResume = (await restartedDb.query(`SELECT id FROM ${f.schema}.workflow_runs WHERE rule_id = $1`, [rule.id])).rows;
  assert.equal(runsAfterResume.length, 2);
  assert.equal(llmSpy.calls, 0);
  assert.equal(modelEgressSpy.calls, 0);
});

test('3. Per-rule dailyRunLimit persists across restarts + cooldownSeconds & maxInFlightRuns enforcement', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  const automation = new Automation(f.rlsDb, f.metadata, f.runtime.actions);
  const objectsA = new Objects(f.rlsDb, f.model, f.accessA);
  const wf = await automation.workflow(f.accessA, f.model, {
    name: 'Cap Ack Workflow',
    steps: [{ name: 'Ack', action: 'AckTicket', input: { ticket: { object: true }, expectedRevision: { property: '$revision' } } }],
  });

  // Rule with dailyRunLimit = 2, maxInFlightRuns = 1, cooldownSeconds = 0
  const capRule = await automation.rule(f.accessA, f.model, {
    name: 'Daily Cap Rule',
    workflow: wf.id,
    query: { type: 'AlertTicket', where: { status: 'open' } },
    enabled: true,
    dailyRunLimit: 2,
    maxInFlightRuns: 1,
    cooldownSeconds: 0,
    stormBreaker: { enabled: true, windowSeconds: 60, maxTriggersInWindow: 50 },
  });

  await f.rlsDb.withOwner(ownerA.owner, async () => {
    await objectsA.create({ type: 'AlertTicket', id: 'cap-1' }, { id: 'cap-1', title: 'C1', status: 'open' });
    await objectsA.create({ type: 'AlertTicket', id: 'cap-2' }, { id: 'cap-2', title: 'C2', status: 'open' });
  });
  assert.equal(await automation.scanObjectRules(true), true);

  const runsAfterFirstBatch = (await f.rlsDb.query(`SELECT id, state FROM ${f.schema}.workflow_runs WHERE rule_id = $1`, [capRule.id])).rows;
  assert.equal(runsAfterFirstBatch.length, 2);

  // Verify maxInFlightRuns = 1: hold an active working lease on run #1 -> runOne() must NOT claim run #2!
  await f.rlsDb.query(
    `UPDATE ${f.schema}.workflow_runs SET state = 'working', lease_until = now() + interval '120 seconds', token = $2 WHERE id = $1`,
    [runsAfterFirstBatch[0]!.id, randomUUID()],
  );
  assert.equal(await automation.runOne(), false, 'maxInFlightRuns=1 must block claiming a 2nd concurrent run for the same rule');

  // Complete run #1 -> now run #2 can be claimed and executed.
  await f.rlsDb.query(`UPDATE ${f.schema}.workflow_runs SET state = 'completed', lease_until = NULL WHERE id = $1`, [runsAfterFirstBatch[0]!.id]);
  assert.equal(await automation.runOne(), true);

  // Simulate process restart with fresh Database + Automation instance -> dailyRunLimit = 2 must STILL hold!
  const restartedDb = f.openFreshRlsDb();
  t.after(() => restartedDb.close());
  const restartedMeta = new Metadata(restartedDb, testOntology.id);
  const restartedRuntime = assembleRuntime(restartedDb, [], new Map(), new Map());
  const restartedAutomation = new Automation(restartedDb, restartedMeta, restartedRuntime.actions);
  const restartedAccessA = await Access.load(restartedDb, ownerA);
  const restartedObjectsA = new Objects(restartedDb, f.model, restartedAccessA);

  await restartedDb.withOwner(ownerA.owner, async () => {
    await restartedObjectsA.create({ type: 'AlertTicket', id: 'cap-3' }, { id: 'cap-3', title: 'C3', status: 'open' });
    await restartedObjectsA.create({ type: 'AlertTicket', id: 'cap-4' }, { id: 'cap-4', title: 'C4', status: 'open' });
  });
  await restartedAutomation.scanObjectRules(true);

  const runsAfterRestart = (await restartedDb.query(`SELECT id FROM ${f.schema}.workflow_runs WHERE rule_id = $1`, [capRule.id])).rows;
  assert.equal(runsAfterRestart.length, 2, 'dailyRunLimit=2 must persist across restarts and block cap-3/cap-4');

  // Verify per-target cooldownSeconds blocks rapid re-triggers on the same target.
  const cdRule = await restartedAutomation.rule(restartedAccessA, f.model, {
    name: 'Cooldown Rule',
    workflow: wf.id,
    query: { type: 'AlertTicket', where: { id: 'cd-target' } },
    onModified: { watch: [{ path: [], properties: ['title'] }], includeAdded: true },
    enabled: true,
    cooldownSeconds: 60,
  });
  await restartedDb.withOwner(ownerA.owner, async () => {
    await restartedObjectsA.create({ type: 'AlertTicket', id: 'cd-target' }, { id: 'cd-target', title: 'V1', status: 'open' });
  });
  assert.equal(await restartedAutomation.scanObjectRules(true), true);
  await restartedDb.withOwner(ownerA.owner, async () => {
    await restartedObjectsA.edit({ type: 'AlertTicket', id: 'cd-target' }, 1, { title: 'V2' });
  });
  await restartedAutomation.scanObjectRules(true);
  const cdRuns = (await restartedDb.query(`SELECT id FROM ${f.schema}.workflow_runs WHERE rule_id = $1`, [cdRule.id])).rows;
  assert.equal(cdRuns.length, 1, '2nd rapid edit on same target within cooldownSeconds=60 must be suppressed');
});

test('4. Concurrent Notification Collapsing: 16 concurrent identical alerts collapse atomically to 1 row (occurrence_count=16) and 1 external delivery, then new row after window expiry', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  let webhookHits = 0;
  const receivedDeliveryIds: string[] = [];
  const server = await startMockServer((req, _body, res) => {
    webhookHits++;
    receivedDeliveryIds.push(String(req.headers['x-mdn-delivery-id'] ?? ''));
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, receiptId: `rcpt-${webhookHits}` }));
  });
  t.after(server.close);

  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const dispatcher = new NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: true });
  await dispatcher.registerTarget(f.accessA, f.model, {
    name: 'ops-webhook',
    egressType: 'webhook',
    url: server.url,
    dailyDeliveryLimit: 100,
    idempotentReceiver: true,
  });

  const t0 = new Date('2026-12-25T10:00:00.000Z');
  const dedupKey = 'ops:cpu_high:node-42';
  const N = 16;

  // Fire N concurrent identical alerts simultaneously under NOSUPERUSER NOBYPASSRLS + FORCE RLS!
  const emitResults = await Promise.all(
    Array.from({ length: N }, (_, idx) =>
      notifications.emit(
        f.accessA,
        f.model,
        {
          dedupKey,
          collapseWindowSeconds: 60,
          message: `CPU spike on node-42 (#${idx + 1})`,
          egressTarget: 'ops-webhook',
          egressType: 'webhook',
        },
        { now: new Date(t0.getTime() + idx * 5) },
      ),
    ),
  );

  const createdCount = emitResults.filter(r => !r.collapsed).length;
  const collapsedCount = emitResults.filter(r => r.collapsed).length;
  assert.equal(createdCount, 1, 'Exactly 1 notification row must be created under concurrency');
  assert.equal(collapsedCount, N - 1, 'Remaining N-1 concurrent alerts must collapse atomically');

  const uniqueIds = new Set(emitResults.map(r => r.notification.id));
  assert.equal(uniqueIds.size, 1);
  const firstDeliveryId = emitResults[0]!.notification.deliveryId!;
  assert.ok(firstDeliveryId.startsWith('pn_del_'));

  const listed = await notifications.list(f.accessA, { dedupKey });
  assert.equal(listed.items.length, 1);
  assert.equal(listed.items[0]!.occurrenceCount, N);
  assert.equal(listed.items[0]!.deliveryId, firstDeliveryId);
  assert.ok(Date.parse(listed.items[0]!.lastSeenAt) >= Date.parse(listed.items[0]!.firstSeenAt));

  // Sweep delivers ONCE (zero duplicate external deliveries).
  const sweep1 = await dispatcher.sweepPendingDeliveries(f.accessA, f.model, {}, { now: new Date(t0.getTime() + 500) });
  assert.equal(sweep1.swept, 1);
  assert.equal(sweep1.delivered, 1);
  assert.equal(webhookHits, 1);
  assert.deepEqual(receivedDeliveryIds, [firstDeliveryId]);

  // After collapseWindowSeconds (60s) expires, a new alert creates a brand-new row with a new deterministic delivery_id.
  const tAfterWindow = new Date(t0.getTime() + 61_000);
  const nextEmit = await notifications.emit(
    f.accessA,
    f.model,
    {
      dedupKey,
      collapseWindowSeconds: 60,
      message: 'CPU spike after window expiry',
      egressTarget: 'ops-webhook',
      egressType: 'webhook',
    },
    { now: tAfterWindow },
  );
  assert.equal(nextEmit.collapsed, false);
  assert.equal(nextEmit.notification.occurrenceCount, 1);
  assert.notEqual(nextEmit.notification.id, listed.items[0]!.id);
  assert.notEqual(nextEmit.notification.deliveryId, firstDeliveryId);
});

test('5. Isolated Mock Receiver — Post-Receive Disconnect records delivery_unknown (NEVER delivered) and preserves reconcilable state', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  let serverReceivedCount = 0;
  let capturedDeliveryId = '';
  const server = await startMockServer((req, _body, _res) => {
    serverReceivedCount++;
    capturedDeliveryId = String(req.headers['x-mdn-delivery-id'] ?? '');
    // Accept full body, increment counter, then abruptly destroy socket before sending HTTP status!
    req.socket.destroy();
  });
  t.after(server.close);

  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const dispatcher = new NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: true });
  await dispatcher.registerTarget(f.accessA, f.model, {
    name: 'flaky-webhook',
    egressType: 'webhook',
    url: server.url,
    idempotentReceiver: false,
  });

  const emitted = await notifications.emit(f.accessA, f.model, {
    message: 'Post-receive disconnect test',
    egressTarget: 'flaky-webhook',
    egressType: 'webhook',
  });

  const result = await dispatcher.deliverNotification(f.accessA, f.model, {
    notificationId: emitted.notification.id,
  });

  assert.equal(serverReceivedCount, 1, 'Mock receiver must have received the payload before disconnect');
  assert.equal(capturedDeliveryId, emitted.notification.deliveryId);
  assert.equal(result.outcome, 'delivery_unknown');
  assert.equal(result.deliveryState, 'delivery_unknown', 'Post-receive disconnect must NEVER mark delivered');
  assert.equal(result.attemptCount, 1);
  assert.equal(result.deliverySemantics, NOTIFICATION_DELIVERY_SEMANTICS);
  assert.equal(result.duplicateRiskOnRetry, true);
  assert.ok(result.error);

  // Verify persisted PG state is delivery_unknown, unread, and audit trail is intact.
  const listed = await notifications.list(f.accessA, { deliveryState: 'delivery_unknown' });
  assert.equal(listed.items.length, 1);
  assert.equal(listed.items[0]!.id, emitted.notification.id);
  assert.equal(listed.items[0]!.deliveryId, emitted.notification.deliveryId);
  assert.equal(listed.items[0]!.readAt, null);

  const attempts = await notifications.listDeliveryAttempts(f.accessA, { notificationId: emitted.notification.id });
  assert.equal(attempts.length, 1);
  assert.equal(attempts[0]!.outcome, 'delivery_unknown');
  assert.equal(attempts[0]!.resultingDeliveryState, 'delivery_unknown');

  // Reconciling as delivered without receiptId proof fails closed.
  await assert.rejects(
    () => dispatcher.reconcileDelivery(f.accessA, f.model, { notificationId: emitted.notification.id, outcome: 'delivered' }),
    (err: unknown) => err instanceof InvalidInput && /receiptId/i.test(err.message),
  );

  // Explicit reconciliation with receiptId proof succeeds and records reconciledAt.
  const reconciled = await dispatcher.reconcileDelivery(f.accessA, f.model, {
    notificationId: emitted.notification.id,
    outcome: 'delivered',
    receiptId: 'verified-oob-receipt-1',
    httpStatus: 200,
  });
  assert.equal(reconciled.deliveryState, 'delivered');
  assert.equal(reconciled.deliveryReceiptId, 'verified-oob-receipt-1');
  assert.ok(reconciled.reconciledAt);
});

test('6. Isolated Mock Receiver — Feishu HTTP 200 business rejection (code: 19024), generic webhook business rejection, and SSRF default deny', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  // 6a. Default allowLocalHttp = false MUST block loopback URLs (zero SSRF bypass!).
  const ssrfBlockedDispatcher = new NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: false });
  await assert.rejects(
    () =>
      ssrfBlockedDispatcher.registerTarget(f.accessA, f.model, {
        name: 'blocked-loopback',
        egressType: 'feishu_webhook',
        url: 'http://127.0.0.1:9999/hook',
      }),
    (err: unknown) => err instanceof InvalidInput,
  );

  // 6b. Feishu mock returns HTTP 200 with business rejection { code: 19024, msg: "sign match fail" },
  //     then StatusCode: 19024, then non-JSON "OK", then explicit { code: 0, msg: "success" }.
  let feishuMode: 'code_19024' | 'status_code_19024' | 'non_json' | 'ok_zero' = 'code_19024';
  const feishuServer = await startMockServer((_req, _body, res) => {
    if (feishuMode === 'code_19024') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ code: 19024, msg: 'sign match fail' }));
    } else if (feishuMode === 'status_code_19024') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ StatusCode: 19024, StatusMessage: 'invalid sign' }));
    } else if (feishuMode === 'non_json') {
      res.writeHead(200, { 'content-type': 'text/plain' });
      res.end('OK');
    } else {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ code: 0, msg: 'success', data: { message_id: 'om_feishu_ok_1' } }));
    }
  });
  t.after(feishuServer.close);

  const webhookRejectServer = await startMockServer((_req, _body, res) => {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: false, error: 'downstream quota exceeded' }));
  });
  t.after(webhookRejectServer.close);

  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const dispatcher = new NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: true });

  await dispatcher.registerTarget(f.accessA, f.model, {
    name: 'feishu-ops',
    egressType: 'feishu_webhook',
    url: feishuServer.url,
    dailyDeliveryLimit: 10,
  });
  await dispatcher.registerTarget(f.accessA, f.model, {
    name: 'webhook-reject',
    egressType: 'webhook',
    url: webhookRejectServer.url,
    dailyDeliveryLimit: 10,
  });

  // Case 1: Feishu HTTP 200 { code: 19024, msg: "sign match fail" } -> rejected (NEVER delivered!)
  const n1 = await notifications.emit(f.accessA, f.model, {
    message: 'Feishu sign fail check',
    egressTarget: 'feishu-ops',
    egressType: 'feishu_webhook',
  });
  const r1 = await dispatcher.deliverNotification(f.accessA, f.model, { notificationId: n1.notification.id });
  assert.equal(r1.outcome, 'business_rejected');
  assert.equal(r1.deliveryState, 'rejected');
  assert.equal(r1.httpStatus, 200);
  assert.equal(r1.businessCode, '19024');
  assert.match(r1.error ?? '', /sign match fail/);

  // Case 2: Feishu HTTP 200 { StatusCode: 19024 } -> rejected
  feishuMode = 'status_code_19024';
  const r2 = await dispatcher.deliverNotification(f.accessA, f.model, {
    notificationId: n1.notification.id,
    allowRetryRejected: true,
  });
  assert.equal(r2.deliveryState, 'rejected');
  assert.equal(r2.businessCode, '19024');

  // Case 3: Feishu HTTP 200 plain text "OK" -> rejected
  feishuMode = 'non_json';
  const r3 = await dispatcher.deliverNotification(f.accessA, f.model, {
    notificationId: n1.notification.id,
    allowRetryRejected: true,
  });
  assert.equal(r3.deliveryState, 'rejected');
  assert.equal(r3.businessCode, 'NON_JSON_BODY');

  // Case 4: Feishu HTTP 200 { code: 0, msg: "success" } -> delivered!
  feishuMode = 'ok_zero';
  const r4 = await dispatcher.deliverNotification(f.accessA, f.model, {
    notificationId: n1.notification.id,
    allowRetryRejected: true,
  });
  assert.equal(r4.deliveryState, 'delivered');
  assert.equal(r4.businessCode, '0');
  assert.equal(r4.receiptId, 'om_feishu_ok_1');
  assert.equal(r4.attemptCount, 4);

  const attempts = await notifications.listDeliveryAttempts(f.accessA, { notificationId: n1.notification.id });
  assert.equal(attempts.length, 4);
  assert.deepEqual(
    attempts.map(a => a.resultingDeliveryState),
    ['rejected', 'rejected', 'rejected', 'delivered'],
  );

  // Case 5: Generic webhook HTTP 200 { ok: false } -> rejected (NEVER delivered!)
  const n2 = await notifications.emit(f.accessA, f.model, {
    message: 'Webhook explicit ok=false check',
    egressTarget: 'webhook-reject',
    egressType: 'webhook',
  });
  const r5 = await dispatcher.deliverNotification(f.accessA, f.model, { notificationId: n2.notification.id });
  assert.equal(r5.outcome, 'business_rejected');
  assert.equal(r5.deliveryState, 'rejected');
  assert.equal(r5.httpStatus, 200);
});

test('7. Stable delivery_id & honest at_least_once contract (idempotent receiver dedup vs non-idempotent duplicateRiskOnRetry + target daily cap across restart)', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  let totalHttpAttempts = 0;
  const dedupStore = new Set<string>();
  const seenDeliveryIds: string[] = [];

  const server = await startMockServer((req, body, res) => {
    totalHttpAttempts++;
    const headerId = String(req.headers['x-mdn-delivery-id'] ?? '');
    const parsed = JSON.parse(body) as { deliveryId?: string; deliverySemantics?: string };
    assert.equal(headerId, parsed.deliveryId);
    assert.equal(parsed.deliverySemantics, 'at_least_once');
    seenDeliveryIds.push(headerId);
    dedupStore.add(headerId);

    if (totalHttpAttempts === 1) {
      // Simulate lost receipt after receiver already persisted delivery_id!
      req.socket.destroy();
      return;
    }
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, deduplicated: true, receiptId: `idem-${headerId}` }));
  });
  t.after(server.close);

  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const dispatcher = new NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: true });

  const idempotentTarget = await dispatcher.registerTarget(f.accessA, f.model, {
    name: 'idempotent-sink',
    egressType: 'webhook',
    url: server.url,
    dailyDeliveryLimit: 2,
    idempotentReceiver: true,
  });
  assert.equal(idempotentTarget.deliverySemantics, 'at_least_once');
  assert.equal(idempotentTarget.duplicateRiskOnRetry, false);

  const nonIdempotentTarget = await dispatcher.registerTarget(f.accessA, f.model, {
    name: 'non-idempotent-feishu',
    egressType: 'feishu_webhook',
    url: server.url,
    dailyDeliveryLimit: 2,
    idempotentReceiver: false,
  });
  assert.equal(nonIdempotentTarget.deliverySemantics, 'at_least_once');
  assert.equal(nonIdempotentTarget.duplicateRiskOnRetry, true);

  const emitted = await notifications.emit(f.accessA, f.model, {
    message: 'Retry stability check',
    egressTarget: 'idempotent-sink',
    egressType: 'webhook',
  });

  // Attempt #1: receiver accepted & stored delivery_id, then dropped socket -> delivery_unknown
  const att1 = await dispatcher.deliverNotification(f.accessA, f.model, { notificationId: emitted.notification.id });
  assert.equal(att1.deliveryState, 'delivery_unknown');
  assert.equal(att1.attemptCount, 1);

  // Attempt #2: retry reuses IDENTICAL delivery_id -> receiver deduplicates to effective count = 1 while attemptCount = 2
  const att2 = await dispatcher.deliverNotification(f.accessA, f.model, { notificationId: emitted.notification.id });
  assert.equal(att2.deliveryState, 'delivered');
  assert.equal(att2.attemptCount, 2);
  assert.equal(att2.deliveryId, att1.deliveryId);
  assert.ok(att2.reconciledAt);
  assert.equal(totalHttpAttempts, 2);
  assert.equal(dedupStore.size, 1, 'Idempotent receiver must deduplicate both attempts to effective delivery count 1');
  assert.deepEqual(seenDeliveryIds, [emitted.notification.deliveryId!, emitted.notification.deliveryId!]);

  // Verify per-target dailyDeliveryLimit (2) persists across fresh dispatcher/DB restart!
  const restartedDb = f.openFreshRlsDb();
  t.after(() => restartedDb.close());
  const restartedDispatcher = new NotificationEgressDispatcher(restartedDb, { allowLocalHttp: true });
  const restartedNotifications = new ProcessNotifications(restartedDb, new Metadata(restartedDb, testOntology.id));
  const restartedAccessA = await Access.load(restartedDb, ownerA);

  const nOverCap = await restartedNotifications.emit(restartedAccessA, f.model, {
    message: 'Third delivery attempt exceeding daily cap 2',
    egressTarget: 'idempotent-sink',
    egressType: 'webhook',
  });
  const capRes = await restartedDispatcher.deliverNotification(restartedAccessA, f.model, {
    notificationId: nOverCap.notification.id,
  });
  assert.equal(capRes.outcome, 'cap_exceeded');
  assert.equal(capRes.deliveryState, 'rejected');
  assert.match(capRes.error ?? '', /DAILY_TARGET_DELIVERY_LIMIT_EXCEEDED/);
  assert.equal(totalHttpAttempts, 2, 'Daily cap must block BEFORE making outbound HTTP request');
});

test('8. Offline Missed-NOTIFY Restart RLS-Scoped Backlog Sweep + Sensitive-Free PG NOTIFY + Zero Cross-Tenant Leakage', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  // 8a. Verify PG NOTIFY payload is strictly opaque & sensitive-free (zero tenant/owner/dedupKey/message metadata).
  const listenerClient = new pg.Client({ connectionString: f.roleConnectionString });
  await listenerClient.connect();
  t.after(() => listenerClient.end());
  const wakePayloads: string[] = [];
  listenerClient.on('notification', msg => {
    if (msg.channel === PROCESS_NOTIFICATIONS_NOTIFY_CHANNEL && msg.payload) {
      wakePayloads.push(msg.payload);
    }
  });
  await listenerClient.query(`LISTEN ${PROCESS_NOTIFICATIONS_NOTIFY_CHANNEL}`);

  const deliveredOwners: string[] = [];
  const deliveredMessages: string[] = [];
  const server = await startMockServer((_req, body, res) => {
    const parsed = JSON.parse(body) as { owner?: string; message?: string };
    deliveredOwners.push(String(parsed.owner ?? ''));
    deliveredMessages.push(String(parsed.message ?? ''));
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true }));
  });
  t.after(server.close);

  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const setupDispatcher = new NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: true });
  await setupDispatcher.registerTarget(f.accessA, f.model, {
    name: 'tenant-a-hook',
    egressType: 'webhook',
    url: server.url,
  });
  await setupDispatcher.registerTarget(f.accessB, f.model, {
    name: 'tenant-b-hook',
    egressType: 'webhook',
    url: server.url,
  });

  // Insert notifications for Tenant A (2 rows) and Tenant B (2 rows) while delivery consumer is OFFLINE.
  const sensitiveSecretMsg = 'TOP_SECRET_TENANT_A_PAYLOAD_99123';
  const a1 = await notifications.emit(f.accessA, f.model, {
    dedupKey: 'secret-dedup-a-1',
    message: sensitiveSecretMsg,
    egressTarget: 'tenant-a-hook',
    egressType: 'webhook',
  });
  await notifications.emit(f.accessA, f.model, {
    dedupKey: 'secret-dedup-a-2',
    message: 'Tenant A second alert',
    egressTarget: 'tenant-a-hook',
    egressType: 'webhook',
  });
  await notifications.emit(f.accessB, f.model, {
    dedupKey: 'secret-dedup-b-1',
    message: 'Tenant B confidential alert 1',
    egressTarget: 'tenant-b-hook',
    egressType: 'webhook',
  });
  await notifications.emit(f.accessB, f.model, {
    dedupKey: 'secret-dedup-b-2',
    message: 'Tenant B confidential alert 2',
    egressTarget: 'tenant-b-hook',
    egressType: 'webhook',
  });

  // Wait briefly for LISTEN delivery and assert ZERO sensitive leakage in NOTIFY payload.
  await new Promise(resolveWait => setTimeout(resolveWait, 100));
  assert.ok(wakePayloads.length >= 1, 'Expected at least 1 wake NOTIFY');
  for (const payload of wakePayloads) {
    assert.equal(payload, PROCESS_NOTIFICATIONS_WAKE_PAYLOAD);
    for (const forbidden of [ownerA.owner, ownerB.owner, sensitiveSecretMsg, 'secret-dedup-a-1', a1.notification.deliveryId!, testOntology.id]) {
      assert.equal(payload.includes(forbidden), false, `PG NOTIFY payload must not leak "${forbidden}"`);
    }
  }

  // 8b. Start a brand-new consumer (fresh DB pool + fresh NotificationEgressDispatcher) with ZERO new NOTIFY broadcasts!
  const restartedDb = f.openFreshRlsDb();
  t.after(() => restartedDb.close());
  const restartedAccessA = await Access.load(restartedDb, ownerA);
  const restartedAccessB = await Access.load(restartedDb, ownerB);
  const restartedDispatcher = new NotificationEgressDispatcher(restartedDb, { allowLocalHttp: true });
  const restartedNotifications = new ProcessNotifications(restartedDb, new Metadata(restartedDb, testOntology.id));

  // Tenant A sweeps its own backlog under NOSUPERUSER NOBYPASSRLS -> delivers ONLY Tenant A's 2 rows!
  const sweepA = await restartedDispatcher.sweepPendingDeliveries(restartedAccessA, f.model, {});
  assert.equal(sweepA.swept, 2);
  assert.equal(sweepA.delivered, 2);
  assert.deepEqual(deliveredOwners, [ownerA.owner, ownerA.owner]);
  assert.equal(deliveredMessages.some(m => m.includes('Tenant B')), false, 'Zero cross-tenant leakage during RLS sweep');

  // Verify Tenant B's 2 notifications remain strictly pending until Tenant B or Worker sweeps them.
  const pendingB = await restartedNotifications.list(restartedAccessB, { deliveryState: 'pending' });
  assert.equal(pendingB.items.length, 2);

  // Also verify Tenant A cannot read Tenant B's notifications even with raw SQL under NOSUPERUSER NOBYPASSRLS!
  const crossTenantRows = await restartedDb.withOwner(ownerA.owner, async () =>
    (await restartedDb.query(`SELECT id FROM ${f.schema}.process_notifications WHERE owner = $1`, [ownerB.owner])).rows,
  );
  assert.equal(crossTenantRows.length, 0, 'FORCE RLS must prevent Tenant A from seeing Tenant B notifications');

  // 8c. Verify Worker's background `notification-egress` lane sweeps remaining Tenant B missed-NOTIFY backlog cleanly!
  const workerCapabilities = {
    ...assembleRuntime(restartedDb, [], new Map(), new Map()),
    projectTaskResult: (value: unknown) => value,
  };
  const worker = createWorker(
    restartedDb,
    new Metadata(restartedDb, testOntology.id),
    workerCapabilities,
    { model: 'f3-noop-worker', async run() { return {}; } },
    process.env,
    {
      dataHealth: false,
      notificationEgress: true,
      notificationEgressDispatcher: restartedDispatcher,
    },
  );
  t.after(() => worker.stop());

  const workerSwept = await worker.runOne('notification-egress');
  assert.equal(workerSwept, true);
  assert.equal(deliveredOwners.filter(o => o === ownerB.owner).length, 2);
});

test('9. Online Upgrade Parity: upgrading pre-F3 RLS schema via upgradePublicationStorage(online) preserves assertOwnerIsolation and enables F3', async t => {
  const f = await createRlsFixture();
  t.after(f.close);
  const s = f.adminDb.schema;

  // Simulate a pre-F3 production schema (prior to Wave 1 F3 columns, tables, and process_notifications RLS).
  await f.adminDb.query(`
    ALTER TABLE ${s}.object_rules
      DROP COLUMN IF EXISTS status,
      DROP COLUMN IF EXISTS pause_reason,
      DROP COLUMN IF EXISTS paused_at,
      DROP COLUMN IF EXISTS storm_metrics;
    ALTER TABLE ${s}.workflow_runs DROP COLUMN IF EXISTS rule_id;
    DROP TABLE IF EXISTS ${s}.automation_rule_trigger_events CASCADE;
    DROP TABLE IF EXISTS ${s}.automation_rule_daily_counters CASCADE;
    DROP TABLE IF EXISTS ${s}.automation_rule_cooldowns CASCADE;
    DROP TABLE IF EXISTS ${s}.process_notification_delivery_attempts CASCADE;
    DROP TABLE IF EXISTS ${s}.process_notification_dispatch CASCADE;
    DROP TABLE IF EXISTS ${s}.notification_egress_targets CASCADE;
    DROP TABLE IF EXISTS ${s}.notification_egress_daily_counters CASCADE;
    ALTER TABLE ${s}.process_notifications DISABLE ROW LEVEL SECURITY;
    DROP POLICY IF EXISTS eigos_owner_isolation ON ${s}.process_notifications;
    DROP POLICY IF EXISTS eigos_owner_isolation_write ON ${s}.process_notifications;
    DROP POLICY IF EXISTS eigos_owner_isolation_delete ON ${s}.process_notifications;
    DROP POLICY IF EXISTS eigos_owner_isolation_access ON ${s}.process_notifications;
    ALTER TABLE ${s}.process_notifications
      DROP CONSTRAINT IF EXISTS process_notifications_delivery_state_check,
      DROP COLUMN IF EXISTS tenant_id,
      DROP COLUMN IF EXISTS dedup_key,
      DROP COLUMN IF EXISTS collapse_window_seconds,
      DROP COLUMN IF EXISTS collapse_window_until,
      DROP COLUMN IF EXISTS occurrence_count,
      DROP COLUMN IF EXISTS first_seen_at,
      DROP COLUMN IF EXISTS last_seen_at,
      DROP COLUMN IF EXISTS delivery_id,
      DROP COLUMN IF EXISTS delivery_state,
      DROP COLUMN IF EXISTS attempt_count,
      DROP COLUMN IF EXISTS egress_target,
      DROP COLUMN IF EXISTS egress_type,
      DROP COLUMN IF EXISTS last_http_status,
      DROP COLUMN IF EXISTS last_business_code,
      DROP COLUMN IF EXISTS last_error,
      DROP COLUMN IF EXISTS delivery_semantics,
      DROP COLUMN IF EXISTS delivery_receipt_id,
      DROP COLUMN IF EXISTS external_delivered_at,
      DROP COLUMN IF EXISTS reconciled_at,
      DROP COLUMN IF EXISTS actor_owner,
      DROP COLUMN IF EXISTS delivery_claim_token,
      DROP COLUMN IF EXISTS delivery_claim_expires_at;
    DELETE FROM ${s}.schema_migrations WHERE id = '0.20.2-wave1-f3-automate-storm-egress';
  `);

  // Pre-upgrade: assertOwnerIsolation fails because process_notifications / new F3 tables lack RLS!
  await assert.rejects(() => assertOwnerIsolation(f.rlsDb), /Owner isolation requires installed policies/);

  // Apply online upgrade without maintenance downtime.
  const upgraded = await upgradePublicationStorage(f.adminDb, { mode: 'online' });
  assert.equal(upgraded.mode, 'online');
  assert.ok(upgraded.applied.includes('0.20.2-wave1-f3-automate-storm-egress'));

  // Immediately passes assertOwnerIsolation on the NOSUPERUSER NOBYPASSRLS runtime role!
  await assertOwnerIsolation(f.rlsDb);

  // Runtime role can immediately use F3 collapsing notifications & egress targets without permission errors.
  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const res1 = await notifications.emit(f.accessA, f.model, {
    dedupKey: 'upgrade-parity-key',
    collapseWindowSeconds: 120,
    message: 'Post-online-upgrade collapsed alert #1',
  });
  const res2 = await notifications.emit(f.accessA, f.model, {
    dedupKey: 'upgrade-parity-key',
    collapseWindowSeconds: 120,
    message: 'Post-online-upgrade collapsed alert #2',
  });
  assert.equal(res1.collapsed, false);
  assert.equal(res2.collapsed, true);
  assert.equal(res2.notification.occurrenceCount, 2);
});

function buildProcessAlertOntology(): OntologyDocument {
  const doc: OntologyDocument = structuredClone(testOntology);
  addProcessLogs(doc, [{ type: 'AlertTicket', property: 'status' }]);
  return doc;
}

test('10. [P1 PRRT_kwDOV-qiR87I3uzb] Process-rule notifications require inbox authorization & dwell validation before external delivery', async t => {
  const procOntology = buildProcessAlertOntology();
  const f = await createRlsFixture(procOntology);
  t.after(f.close);

  let webhookHits = 0;
  const deliveredMessages: string[] = [];
  const server = await startMockServer((_req, body, res) => {
    webhookHits++;
    const parsed = JSON.parse(body) as { message?: string };
    deliveredMessages.push(String(parsed.message ?? ''));
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true }));
  });
  t.after(server.close);

  const automation = new Automation(f.rlsDb, f.metadata, f.runtime.actions);
  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const dispatcher = new NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: true });
  await dispatcher.registerTarget(f.accessA, f.model, {
    name: 'proc-alert-hook',
    egressType: 'webhook',
    url: server.url,
  });

  // Process notification rule with dwellSeconds=1 targeting external egress.
  await automation.rule(f.accessA, f.model, {
    name: 'Dwell Alert Rule',
    enabled: true,
    cooldownSeconds: 0,
    process: { type: 'AlertTicketStatusLog', to: 'acked', dwellSeconds: 1 },
    notify: {
      message: 'Ticket stayed acked past dwell',
      egressTarget: 'proc-alert-hook',
      egressType: 'webhook',
    },
  });

  const objectsA = new Objects(f.rlsDb, f.model, f.accessA);
  // Create two tickets and transition both to `acked` -> queues 2 pending process notifications.
  await f.rlsDb.withOwner(ownerA.owner, async () => {
    await objectsA.create({ type: 'AlertTicket', id: 'dwell-left' }, { id: 'dwell-left', title: 'Left Early', status: 'open' });
    await objectsA.edit({ type: 'AlertTicket', id: 'dwell-left' }, 1, { status: 'acked' });
    await objectsA.create({ type: 'AlertTicket', id: 'dwell-valid' }, { id: 'dwell-valid', title: 'Stayed Acked', status: 'open' });
    await objectsA.edit({ type: 'AlertTicket', id: 'dwell-valid' }, 1, { status: 'acked' });
  });
  assert.equal(await automation.scanProcessRules(true), true);

  // Move `available_at` to the past so both rows are due, and transition `dwell-left` to `closed` (invalidating dwell!).
  await f.adminDb.query(`UPDATE ${f.schema}.process_notifications SET available_at = now() - interval '5 seconds'`);
  await f.adminDb.query(`UPDATE ${f.schema}.process_notification_dispatch SET available_at = now() - interval '5 seconds'`);
  await f.rlsDb.withOwner(ownerA.owner, async () => {
    await objectsA.edit({ type: 'AlertTicket', id: 'dwell-left' }, 2, { status: 'closed' });
  });

  // BEFORE ProcessNotifications.deliverOne() validates them, NEITHER scoped sweep, worker sweep, NOR direct deliver may send externally!
  const preSweep = await dispatcher.sweepPendingDeliveries(f.accessA, f.model, {});
  assert.equal(preSweep.swept, 0);
  const preWorkerSweep = await dispatcher.sweepPendingDeliveriesForWorker(f.metadata);
  assert.equal(preWorkerSweep.swept, 0);
  assert.equal(webhookHits, 0, 'External egress must never deliver unvalidated pending process-rule notifications');

  const pendingIds = (await f.adminDb.query<{ id: string }>(`SELECT id FROM ${f.schema}.process_notifications`)).rows.map(r => r.id);
  assert.equal(pendingIds.length, 2);
  await assert.rejects(
    () => dispatcher.deliverNotification(f.accessA, f.model, { notificationId: pendingIds[0]! }),
    (err: unknown) => err instanceof Conflict && /validation/i.test(err.message),
  );
  assert.equal(webhookHits, 0);

  // Run ProcessNotifications.deliverOne() twice:
  // - `dwell-left` fails dwell-state check -> dropped (`state='dropped'`, `delivery_state='rejected'`)
  // - `dwell-valid` passes authorization + dwell-state check -> `state='delivered'`, `delivery_state='pending'`
  assert.equal(await notifications.deliverOne(), true);
  assert.equal(await notifications.deliverOne(), true);
  assert.equal(await notifications.deliverOne(), false);

  // Now worker sweep delivers ONLY the validated `dwell-valid` notification (1 HTTP request, 0 leak for `dwell-left`)!
  const postWorkerSweep = await dispatcher.sweepPendingDeliveriesForWorker(f.metadata);
  assert.equal(postWorkerSweep.swept, 1);
  assert.equal(postWorkerSweep.delivered, 1);
  assert.equal(webhookHits, 1);
  assert.equal(deliveredMessages.length, 1);
});

test('11. [P1 PRRT_kwDOV-qiR87I3uze] Pre-F3 online upgrade backfills process_notification_dispatch under owner isolation so pre-existing pending notifications are never stranded', async t => {
  const procOntology = buildProcessAlertOntology();
  const f = await createRlsFixture(procOntology);
  t.after(f.close);
  const s = f.adminDb.schema;

  // Create a valid process transition and rule so ProcessNotifications.deliverOne() can validate it after upgrade.
  const automation = new Automation(f.rlsDb, f.metadata, f.runtime.actions);
  const objectsA = new Objects(f.rlsDb, f.model, f.accessA);
  const procRule = await automation.rule(f.accessA, f.model, {
    name: 'Pre-Upgrade Process Notify Rule',
    enabled: true,
    cooldownSeconds: 0,
    process: { type: 'AlertTicketStatusLog', to: 'acked' },
    notify: { message: 'Pre-upgrade pending alert' },
  });
  await f.rlsDb.withOwner(ownerA.owner, async () => {
    await objectsA.create({ type: 'AlertTicket', id: 'pre-upg-1' }, { id: 'pre-upg-1', title: 'Pre Upgrade', status: 'open' });
    await objectsA.edit({ type: 'AlertTicket', id: 'pre-upg-1' }, 1, { status: 'acked' });
  });
  assert.equal(await automation.scanProcessRules(true), true);

  // Simulate pre-F3 schema state WITH that pending notification already in `process_notifications`
  // (no `process_notification_dispatch`, no `process_notifications` RLS, no F3 columns).
  await f.adminDb.query(`
    DROP TABLE IF EXISTS ${s}.process_notification_dispatch CASCADE;
    DROP TABLE IF EXISTS ${s}.process_notification_delivery_attempts CASCADE;
    DROP TABLE IF EXISTS ${s}.notification_egress_targets CASCADE;
    DROP TABLE IF EXISTS ${s}.notification_egress_daily_counters CASCADE;
    ALTER TABLE ${s}.process_notifications DISABLE ROW LEVEL SECURITY;
    DROP POLICY IF EXISTS eigos_owner_isolation ON ${s}.process_notifications;
    DROP POLICY IF EXISTS eigos_owner_isolation_write ON ${s}.process_notifications;
    DROP POLICY IF EXISTS eigos_owner_isolation_delete ON ${s}.process_notifications;
    DROP POLICY IF EXISTS eigos_owner_isolation_access ON ${s}.process_notifications;
    ALTER TABLE ${s}.process_notifications
      DROP CONSTRAINT IF EXISTS process_notifications_delivery_state_check,
      DROP COLUMN IF EXISTS tenant_id,
      DROP COLUMN IF EXISTS dedup_key,
      DROP COLUMN IF EXISTS collapse_window_seconds,
      DROP COLUMN IF EXISTS collapse_window_until,
      DROP COLUMN IF EXISTS occurrence_count,
      DROP COLUMN IF EXISTS first_seen_at,
      DROP COLUMN IF EXISTS last_seen_at,
      DROP COLUMN IF EXISTS delivery_id,
      DROP COLUMN IF EXISTS delivery_state,
      DROP COLUMN IF EXISTS attempt_count,
      DROP COLUMN IF EXISTS egress_target,
      DROP COLUMN IF EXISTS egress_type,
      DROP COLUMN IF EXISTS last_http_status,
      DROP COLUMN IF EXISTS last_business_code,
      DROP COLUMN IF EXISTS last_error,
      DROP COLUMN IF EXISTS delivery_semantics,
      DROP COLUMN IF EXISTS delivery_receipt_id,
      DROP COLUMN IF EXISTS external_delivered_at,
      DROP COLUMN IF EXISTS reconciled_at,
      DROP COLUMN IF EXISTS actor_owner,
      DROP COLUMN IF EXISTS delivery_claim_token,
      DROP COLUMN IF EXISTS delivery_claim_expires_at;
    DELETE FROM ${s}.schema_migrations WHERE id = '0.20.2-wave1-f3-automate-storm-egress';
  `);

  // Confirm 1 pre-existing pending notification exists before online upgrade.
  const preCount = (await f.adminDb.query<{ c: string }>(`SELECT count(*)::text AS c FROM ${s}.process_notifications WHERE state = 'pending' AND rule_id = $1`, [procRule.id])).rows[0]!;
  assert.equal(Number(preCount.c), 1);

  // Run online upgrade -> must create & backfill process_notification_dispatch BEFORE enabling RLS!
  const upgraded = await upgradePublicationStorage(f.adminDb, { mode: 'online' });
  assert.equal(upgraded.mode, 'online');
  assert.ok(upgraded.applied.includes('0.20.2-wave1-f3-automate-storm-egress'));
  await assertOwnerIsolation(f.rlsDb);

  const backfilled = (await f.adminDb.query<{ actor_owner: string; inbox_state: string }>(`SELECT actor_owner, inbox_state FROM ${s}.process_notification_dispatch`)).rows;
  assert.equal(backfilled.length, 1);
  assert.equal(backfilled[0]!.actor_owner, ownerA.owner);
  assert.equal(backfilled[0]!.inbox_state, 'pending');

  // Under owner-isolated NOSUPERUSER NOBYPASSRLS role, ProcessNotifications.deliverOne() discovers and delivers the backfilled notification!
  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  assert.equal(await notifications.deliverOne(), true);
  const inbox = await notifications.list(f.accessA, {});
  assert.equal(inbox.items.length, 1);
  assert.equal(inbox.items[0]!.message, 'Pre-upgrade pending alert');
});

test('12. [P1 PRRT_kwDOV-qiR87I3uzh] Exclusive in-flight delivery claim blocks concurrent duplicate sends and fences stale slow failures from overwriting delivered state', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  // Part A: Concurrent callers cannot double-send while an attempt is in flight.
  let partAHits = 0;
  let releaseFirst!: () => void;
  const firstArrived = new Promise<void>(resolveArrived => {
    releaseFirst = resolveArrived;
  });
  let unblockFirst!: () => void;
  const firstGate = new Promise<void>(resolveGate => {
    unblockFirst = resolveGate;
  });

  const serverA = await startMockServer(async (_req, _body, res) => {
    partAHits++;
    releaseFirst();
    await firstGate;
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, receiptId: 'rcpt-exclusive-1' }));
  });
  t.after(serverA.close);

  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const dispatcher = new NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: true });
  await dispatcher.registerTarget(f.accessA, f.model, {
    name: 'exclusive-hook',
    egressType: 'webhook',
    url: serverA.url,
  });

  const nA = await notifications.emit(f.accessA, f.model, {
    message: 'Concurrent send guard',
    egressTarget: 'exclusive-hook',
    egressType: 'webhook',
  });

  const p1 = dispatcher.deliverNotification(f.accessA, f.model, { notificationId: nA.notification.id });
  await firstArrived;

  // While p1 is actively in flight over the network:
  // 1) A concurrent direct deliverNotification MUST be rejected with Conflict (already in flight).
  await assert.rejects(
    () => dispatcher.deliverNotification(f.accessA, f.model, { notificationId: nA.notification.id }),
    (err: unknown) => err instanceof Conflict && /in flight/i.test(err.message),
  );
  // 2) A concurrent scoped sweep MUST skip the in-flight notification cleanly.
  const concurrentSweep = await dispatcher.sweepPendingDeliveries(f.accessA, f.model, {});
  assert.equal(concurrentSweep.swept, 0);

  unblockFirst();
  const r1 = await p1;
  assert.equal(r1.deliveryState, 'delivered');
  assert.equal(partAHits, 1, 'Exactly 1 outbound HTTP send must occur despite concurrent callers');

  // Part B: Stale slow failing attempt whose claim lease expired is fenced out and CANNOT overwrite terminal delivered!
  let attemptCall = 0;
  let slowArrived!: () => void;
  const slowArrivedP = new Promise<void>(r => { slowArrived = r; });
  let releaseSlowFail!: () => void;
  const slowGateP = new Promise<void>(r => { releaseSlowFail = r; });

  const serverB = await startMockServer(async (_req, _body, res) => {
    attemptCall++;
    if (attemptCall === 1) {
      slowArrived();
      await slowGateP;
      res.writeHead(500, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: false, error: 'slow stale 500' }));
      return;
    }
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, receiptId: 'rcpt-fast-winner' }));
  });
  t.after(serverB.close);

  await dispatcher.registerTarget(f.accessA, f.model, {
    name: 'fenced-hook',
    egressType: 'webhook',
    url: serverB.url,
  });
  const nB = await notifications.emit(f.accessA, f.model, {
    message: 'Stale completion fencing test',
    egressTarget: 'fenced-hook',
    egressType: 'webhook',
  });

  const slowAttemptP = dispatcher.deliverNotification(f.accessA, f.model, { notificationId: nB.notification.id });
  await slowArrivedP;

  // Simulate claim lease expiration while attempt #1 is still stalled in network I/O.
  await f.adminDb.query(
    `UPDATE ${f.schema}.process_notifications SET delivery_claim_expires_at = now() - interval '5 seconds' WHERE id = $1`,
    [nB.notification.id],
  );

  // Attempt #2 takes over the expired claim and succeeds (`delivered`, receipt `'rcpt-fast-winner'`).
  const fastResult = await dispatcher.deliverNotification(f.accessA, f.model, { notificationId: nB.notification.id });
  assert.equal(fastResult.deliveryState, 'delivered');
  assert.equal(fastResult.receiptId, 'rcpt-fast-winner');

  // Now release slow attempt #1 with HTTP 500 -> MUST be fenced out and NEVER overwrite `delivered`!
  releaseSlowFail();
  await assert.rejects(
    () => slowAttemptP,
    (err: unknown) => err instanceof Conflict && /fenced/i.test(err.message),
  );

  const finalState = (await notifications.list(f.accessA, { deliveryState: 'delivered' })).items.find(i => i.id === nB.notification.id);
  assert.ok(finalState, 'Delivered notification must remain terminal delivered after stale slow failure');
  assert.equal(finalState!.deliveryState, 'delivered');
  assert.equal(finalState!.deliveryReceiptId, 'rcpt-fast-winner');
});

test('13. [P2 PRRT_kwDOV-qiR87I3uzl] Concurrent multi-worker Automation.runOne() strictly serializes maxInFlightRuns=1 per rule', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  const objectsA = new Objects(f.rlsDb, f.model, f.accessA);
  const setupAuto = new Automation(f.rlsDb, f.metadata, f.runtime.actions);
  const wf = await setupAuto.workflow(f.accessA, f.model, {
    name: 'Concurrent Cap WF',
    steps: [{ name: 'Ack', action: 'AckTicket', input: { ticket: { object: true }, expectedRevision: { property: '$revision' } } }],
  });
  const rule = await setupAuto.rule(f.accessA, f.model, {
    name: 'Strict Single In-Flight Rule',
    workflow: wf.id,
    query: { type: 'AlertTicket', where: { status: 'open' } },
    enabled: true,
    maxInFlightRuns: 1,
    cooldownSeconds: 0,
  });

  await f.rlsDb.withOwner(ownerA.owner, async () => {
    for (let i = 1; i <= 3; i++) {
      await objectsA.create({ type: 'AlertTicket', id: `conc-${i}` }, { id: `conc-${i}`, title: `Conc ${i}`, status: 'open' });
    }
  });
  assert.equal(await setupAuto.scanObjectRules(true), true);

  // Instrument actions.apply on 3 independent Automation workers with a 150ms sleep so any race
  // past maxInFlightRuns=1 would overlap simultaneously.
  let activeExecutions = 0;
  let maxSimultaneous = 0;
  const db2 = f.openFreshRlsDb();
  const db3 = f.openFreshRlsDb();
  t.after(() => Promise.all([db2.close(), db3.close()]));

  const makeWorkerAuto = (db: Database) => {
    const rt = assembleRuntime(db, [], new Map(), new Map());
    const origApply = rt.actions.apply.bind(rt.actions);
    rt.actions.apply = async (...args: Parameters<typeof origApply>) => {
      activeExecutions++;
      maxSimultaneous = Math.max(maxSimultaneous, activeExecutions);
      await new Promise(resolveWait => setTimeout(resolveWait, 150));
      try {
        return await origApply(...args);
      } finally {
        activeExecutions--;
      }
    };
    return new Automation(db, new Metadata(db, testOntology.id), rt.actions);
  };

  const w1 = makeWorkerAuto(f.rlsDb);
  const w2 = makeWorkerAuto(db2);
  const w3 = makeWorkerAuto(db3);

  const results = await Promise.all([w1.runOne(), w2.runOne(), w3.runOne()]);
  assert.equal(results.filter(Boolean).length, 1, 'Exactly 1 of 3 concurrent workers may admit a run when maxInFlightRuns=1');
  assert.equal(maxSimultaneous, 1, 'Concurrent execution overlap must never exceed maxInFlightRuns=1');

  // Remaining 2 runs complete cleanly when claimed sequentially afterward.
  assert.equal(await w1.runOne(), true);
  assert.equal(await w1.runOne(), true);
  assert.equal(await w1.runOne(), false);
  const completedCount = (await f.rlsDb.query<{ c: string }>(
    `SELECT count(*)::text AS c FROM ${f.schema}.workflow_runs WHERE rule_id = $1 AND state = 'completed'`,
    [rule.id],
  )).rows[0]!;
  assert.equal(Number(completedCount.c), 3);
});

test('14. [P2 PRRT_kwDOV-qiR87I3uzq] Multi-batch triggers suppressed by rateLimit still count toward stormBreaker and trip STORM_BREAKER_TRIPPED', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  const automation = new Automation(f.rlsDb, f.metadata, f.runtime.actions);
  const objectsA = new Objects(f.rlsDb, f.model, f.accessA);
  const wf = await automation.workflow(f.accessA, f.model, {
    name: 'Multi-Batch Surge WF',
    steps: [{ name: 'Ack', action: 'AckTicket', input: { ticket: { object: true }, expectedRevision: { property: '$revision' } } }],
  });
  // rateLimit = 2/60s, stormBreaker = 5/60s: 3 batches of 2 triggers = 6 attempted triggers (> 5) MUST trip storm breaker!
  const rule = await automation.rule(f.accessA, f.model, {
    name: 'Suppressed Surge Rule',
    workflow: wf.id,
    query: { type: 'AlertTicket', where: { status: 'open' } },
    enabled: true,
    cooldownSeconds: 0,
    rateLimit: { maxTriggers: 2, windowSeconds: 60 },
    stormBreaker: { enabled: true, windowSeconds: 60, maxTriggersInWindow: 5 },
  });

  // Batch 1: 2 tickets -> admitted (window total = 2)
  await f.rlsDb.withOwner(ownerA.owner, async () => {
    await objectsA.create({ type: 'AlertTicket', id: 'mb-1' }, { id: 'mb-1', title: 'B1-1', status: 'open' });
    await objectsA.create({ type: 'AlertTicket', id: 'mb-2' }, { id: 'mb-2', title: 'B1-2', status: 'open' });
  });
  assert.equal(await automation.scanObjectRules(true), true);

  // Batch 2: 2 more tickets -> rate-limited (0 admitted, but 2 recorded as admitted=false -> window total = 4)
  await f.rlsDb.withOwner(ownerA.owner, async () => {
    await objectsA.create({ type: 'AlertTicket', id: 'mb-3' }, { id: 'mb-3', title: 'B2-1', status: 'open' });
    await objectsA.create({ type: 'AlertTicket', id: 'mb-4' }, { id: 'mb-4', title: 'B2-2', status: 'open' });
  });
  assert.equal(await automation.scanObjectRules(true), true);

  const runsAfterBatch2 = (await f.rlsDb.query(`SELECT id FROM ${f.schema}.workflow_runs WHERE rule_id = $1`, [rule.id])).rows;
  assert.equal(runsAfterBatch2.length, 2, 'Rate limit must cap admitted runs at 2');

  // Batch 3: 2 more tickets -> 4 existing (2 admitted + 2 suppressed) + 2 incoming = 6 > 5 -> TRIPS STORM BREAKER!
  await f.rlsDb.withOwner(ownerA.owner, async () => {
    await objectsA.create({ type: 'AlertTicket', id: 'mb-5' }, { id: 'mb-5', title: 'B3-1', status: 'open' });
    await objectsA.create({ type: 'AlertTicket', id: 'mb-6' }, { id: 'mb-6', title: 'B3-2', status: 'open' });
  });
  assert.equal(await automation.scanObjectRules(true), true);

  const listed = await automation.list(f.accessA, f.model, 'object_rules');
  const tripped = listed.items.find((r: Record<string, unknown>) => r.id === rule.id) as Record<string, unknown>;
  assert.equal(tripped.enabled, false);
  assert.equal(tripped.status, 'paused');
  assert.equal(tripped.pauseReason, STORM_BREAKER_PAUSE_REASON);
  assert.equal((tripped.stormMetrics as { observedTriggers: number }).observedTriggers, 6);
});

test('15. [P2 PRRT_kwDOV-qiR87I3uzv] Transient secret-store failure does NOT consume daily delivery quota or attempt_count before send', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  let seenAuthHeader = '';
  const server = await startMockServer((req, _body, res) => {
    seenAuthHeader = String(req.headers.authorization ?? '');
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, receiptId: 'rcpt-secret-ok' }));
  });
  t.after(server.close);

  let secretCalls = 0;
  const flakySecrets = {
    async get(name: string): Promise<string> {
      secretCalls++;
      if (secretCalls === 1) {
        throw new Error(`Transient secret-store outage for ${name}`);
      }
      return 'recovered-bearer-token';
    },
  };

  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const dispatcher = new NotificationEgressDispatcher(f.rlsDb, {
    allowLocalHttp: true,
    secrets: flakySecrets,
  });

  // Grant ownerA explicit secret-dispatch permission for `ops_bearer_token` on `secret-cap-hook`.
  await setGrants(f.adminDb, ownerA.owner, [
    ...businessGrants(f.model),
    {
      resource: notificationEgressSecretResource(f.model.document.id, ownerA.owner, 'secret-cap-hook', 'ops_bearer_token'),
      permission: 'dispatch_source',
    },
  ]);

  // Strict dailyDeliveryLimit = 1: a single burned slot would permanently block recovery!
  await dispatcher.registerTarget(f.accessA, f.model, {
    name: 'secret-cap-hook',
    egressType: 'webhook',
    url: server.url,
    bearerTokenSecretRef: 'ops_bearer_token',
    dailyDeliveryLimit: 1,
  });

  const emitted = await notifications.emit(f.accessA, f.model, {
    message: 'Secret recovery check',
    egressTarget: 'secret-cap-hook',
    egressType: 'webhook',
  });

  // Attempt #1 fails during secret lookup -> MUST release claim and NOT consume daily cap or attempt_count!
  await assert.rejects(
    () => dispatcher.deliverNotification(f.accessA, f.model, { notificationId: emitted.notification.id }),
    /Transient secret-store outage/,
  );

  const afterFail = (await notifications.list(f.accessA, { deliveryState: 'pending' })).items.find(i => i.id === emitted.notification.id);
  assert.ok(afterFail);
  assert.equal(afterFail!.attemptCount, 0, 'Pre-send secret failure must not increment attempt_count');

  // Attempt #2 succeeds once secret store recovers (dailyDeliveryLimit=1 still intact)!
  const recovered = await dispatcher.deliverNotification(f.accessA, f.model, { notificationId: emitted.notification.id });
  assert.equal(recovered.deliveryState, 'delivered');
  assert.equal(recovered.attemptCount, 1);
  assert.equal(recovered.receiptId, 'rcpt-secret-ok');
  assert.equal(seenAuthHeader, 'Bearer recovered-bearer-token');
});

test('16. [P2 PRRT_kwDOV-qiR87I3uzz] Explicitly disabled registered target fails closed and NEVER falls through to static same-name, *, or default targets', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  let staticFallbackHits = 0;
  const fallbackServer = await startMockServer((_req, _body, res) => {
    staticFallbackHits++;
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true }));
  });
  t.after(fallbackServer.close);

  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const dispatcher = new NotificationEgressDispatcher(f.rlsDb, {
    allowLocalHttp: true,
    staticTargets: {
      'ops-disabled': { url: fallbackServer.url, egressType: 'webhook', enabled: true },
      '*': { url: fallbackServer.url, egressType: 'webhook', enabled: true },
      default: { url: fallbackServer.url, egressType: 'webhook', enabled: true },
    },
  });

  // Explicitly register 'ops-disabled' with enabled: false.
  await dispatcher.registerTarget(f.accessA, f.model, {
    name: 'ops-disabled',
    egressType: 'webhook',
    url: fallbackServer.url,
    enabled: false,
  });

  const emitted = await notifications.emit(f.accessA, f.model, {
    message: 'Must fail closed on disabled registered target',
    egressTarget: 'ops-disabled',
    egressType: 'webhook',
  });

  const res = await dispatcher.deliverNotification(f.accessA, f.model, { notificationId: emitted.notification.id });
  assert.equal(res.outcome, 'transport_rejected');
  assert.equal(res.deliveryState, 'rejected');
  assert.match(res.error ?? '', /disabled/i);
  assert.equal(staticFallbackHits, 0, 'Disabled registered target must NEVER fall through to static same-name, *, or default targets');
});

test('17. [Round 2 P1 #1] External egress re-validates live object-read grants & current dwell state right before HTTP send (post-deliverOne revocation & state exit -> 0 POSTs)', async t => {
  const procOntology = buildProcessAlertOntology();
  const f = await createRlsFixture(procOntology);
  t.after(f.close);

  let webhookHits = 0;
  const server = await startMockServer((_req, _body, res) => {
    webhookHits++;
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true }));
  });
  t.after(server.close);

  const automation = new Automation(f.rlsDb, f.metadata, f.runtime.actions);
  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const dispatcher = new NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: true });
  await dispatcher.registerTarget(f.accessA, f.model, {
    name: 'reval-hook',
    egressType: 'webhook',
    url: server.url,
  });

  await automation.rule(f.accessA, f.model, {
    name: 'Post-DeliverOne Revalidation Rule',
    enabled: true,
    cooldownSeconds: 0,
    process: { type: 'AlertTicketStatusLog', to: 'acked', dwellSeconds: 1 },
    notify: {
      message: 'Confidential dwell alert',
      egressTarget: 'reval-hook',
      egressType: 'webhook',
    },
  });

  const objectsA = new Objects(f.rlsDb, f.model, f.accessA);
  await f.rlsDb.withOwner(ownerA.owner, async () => {
    await objectsA.create({ type: 'AlertTicket', id: 'rv-exit' }, { id: 'rv-exit', title: 'Exit After Inbox', status: 'open' });
    await objectsA.edit({ type: 'AlertTicket', id: 'rv-exit' }, 1, { status: 'acked' });
    await objectsA.create({ type: 'AlertTicket', id: 'rv-revoke' }, { id: 'rv-revoke', title: 'Revoke After Inbox', status: 'open' });
    await objectsA.edit({ type: 'AlertTicket', id: 'rv-revoke' }, 1, { status: 'acked' });
  });
  assert.equal(await automation.scanProcessRules(true), true);
  await f.adminDb.query(`UPDATE ${f.schema}.process_notifications SET available_at = now() - interval '5 seconds'`);
  await f.adminDb.query(`UPDATE ${f.schema}.process_notification_dispatch SET available_at = now() - interval '5 seconds'`);

  // Step 1: Both notifications PASS inbox deliverOne() while grants are active and dwell state holds!
  assert.equal(await notifications.deliverOne(), true);
  assert.equal(await notifications.deliverOne(), true);
  assert.equal(await notifications.deliverOne(), false);

  // Step 2: AFTER inbox validation succeeded (and BEFORE external egress runs):
  //   a) `rv-exit` leaves the required `acked` dwell state -> `closed`
  //   b) Owner A's `view_objects` grant on AlertTicket is revoked!
  await f.rlsDb.withOwner(ownerA.owner, async () => {
    await objectsA.edit({ type: 'AlertTicket', id: 'rv-exit' }, 2, { status: 'closed' });
  });

  // Deliver rv-exit first while grants still exist -> MUST fail dwell re-check right before HTTP send (0 POSTs!).
  const rvRows = (
    await f.adminDb.query<{ id: string; object_ref: { id: string } }>(
      `SELECT id, object_ref FROM ${f.schema}.process_notifications`,
    )
  ).rows;
  const rvExitId = rvRows.find(r => r.object_ref.id === 'rv-exit')!.id;
  const rvRevokeId = rvRows.find(r => r.object_ref.id === 'rv-revoke')!.id;

  const exitRes = await dispatcher.deliverNotification(f.accessA, f.model, { notificationId: rvExitId });
  assert.equal(exitRes.deliveryState, 'rejected');
  assert.match(exitRes.error ?? '', /left the state/i);
  assert.equal(webhookHits, 0, 'Dwell state exit after deliverOne must produce 0 outbound POSTs');

  // Now revoke ownerA object-read grants on AlertTicket (keep only view_definition) -> worker sweep MUST produce 0 POSTs!
  await setGrants(f.adminDb, ownerA.owner, [
    { resource: procOntology.id, permission: 'view_definition' },
  ]);
  const workerRes = await dispatcher.sweepPendingDeliveriesForWorker(f.metadata);
  assert.equal(workerRes.swept, 1);
  assert.equal(workerRes.rejected, 1);
  assert.equal(workerRes.delivered, 0);
  assert.equal(webhookHits, 0, 'Revoked object-read grant after deliverOne must produce 0 outbound POSTs');

  const finalRevoked = (await f.adminDb.query<{ state: string; delivery_state: string }>(
    `SELECT state, delivery_state FROM ${f.schema}.process_notifications WHERE id = $1`,
    [rvRevokeId],
  )).rows[0]!;
  assert.equal(finalRevoked.state, 'dropped');
  assert.equal(finalRevoked.delivery_state, 'rejected');
});

test('18. [Round 2 P1 #2] Ungranted ontology:write + view_definition caller is denied secretRef binding AND worker secret lookup (0 secret reads)', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  // Narrow principal with ONLY ontology:write + view_definition (no manage_definition, no dispatch_source secret grant).
  const ungrantedPrincipal: Principal = { owner: 'f3-ungranted-user', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.adminDb, ungrantedPrincipal.owner, [
    { resource: testOntology.id, permission: 'view_definition' },
  ]);
  const ungrantedAccess = await Access.load(f.rlsDb, ungrantedPrincipal);

  let secretReadCount = 0;
  const spySecrets = {
    async get(_name: string): Promise<string> {
      secretReadCount++;
      return 'SHARED_PRODUCTION_BEARER_SECRET';
    },
  };
  let webhookHits = 0;
  const server = await startMockServer((_req, _body, res) => {
    webhookHits++;
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true }));
  });
  t.after(server.close);

  const dispatcher = new NotificationEgressDispatcher(f.rlsDb, {
    allowLocalHttp: true,
    secrets: spySecrets,
  });

  // 1) Registration MUST fail closed with PermissionDenied (0 secret reads).
  await assert.rejects(
    () =>
      dispatcher.registerTarget(ungrantedAccess, f.model, {
        name: 'shared-secret-probe',
        egressType: 'webhook',
        url: server.url,
        bearerTokenSecretRef: 'shared_prod_token',
      }),
    (err: unknown) => err instanceof PermissionDenied,
  );
  assert.equal(secretReadCount, 0);

  // 2) Even if a target referencing a shared secret already existed in PG (e.g. grant later revoked),
  //    BOTH direct deliverNotification AND createWorker's background egress lane MUST deny BEFORE reading secrets!
  await f.adminDb.query(
    `INSERT INTO ${f.schema}.notification_egress_targets (
       id, owner, ontology, name, egress_type, url, headers, bearer_token_secret_ref, enabled
     ) VALUES ($1,$2,$3,'revoked-secret-target','webhook',$4,'{}'::jsonb,'shared_prod_token',true)`,
    [randomUUID(), ungrantedPrincipal.owner, testOntology.id, server.url],
  );
  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const emitted = await notifications.emit(ungrantedAccess, f.model, {
    message: 'Attempt secret probe via worker',
    egressTarget: 'revoked-secret-target',
    egressType: 'webhook',
  });

  await assert.rejects(
    () => dispatcher.deliverNotification(ungrantedAccess, f.model, { notificationId: emitted.notification.id }),
    (err: unknown) => err instanceof PermissionDenied,
  );
  assert.equal(secretReadCount, 0, 'Direct delivery must deny before touching secret store');
  assert.equal(webhookHits, 0);

  // Worker lane (via createWorker wiring) must ALSO produce 0 secret reads and 0 HTTP POSTs!
  const workerCapabilities = {
    ...assembleRuntime(f.rlsDb, [], new Map(), new Map()),
    projectTaskResult: (value: unknown) => value,
  };
  const worker = createWorker(
    f.rlsDb,
    f.metadata,
    workerCapabilities,
    { model: 'f3-noop-worker', async run() { return {}; } },
    process.env,
    {
      dataHealth: false,
      notificationEgress: true,
      notificationEgressDispatcher: dispatcher,
    },
  );
  t.after(() => worker.stop());

  await worker.runOne('notification-egress');
  assert.equal(secretReadCount, 0, 'Worker background egress must deny ungranted secretRef before reading secret store');
  assert.equal(webhookHits, 0);
});

test('19. [Round 2 P1 #3] Pre-HTTP lease CAS aborts expired slow pre-send prep (35s simulated delay + concurrent retry -> max 1 POST) and heartbeat protects slow active HTTP I/O', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  // Part A: Simulated 35s pre-HTTP delay during secret resolution + concurrent retry -> strictly 1 POST total!
  let fakeNowMs = Date.parse('2026-12-25T12:00:00.000Z');
  let secretCall = 0;
  let releaseSlowSecret!: () => void;
  const slowSecretEntered = new Promise<void>(r => { releaseSlowSecret = r; });
  let unblockSlowSecret!: () => void;
  const slowSecretGate = new Promise<void>(r => { unblockSlowSecret = r; });

  const slowSecrets = {
    async get(_name: string): Promise<string> {
      secretCall++;
      if (secretCall === 1) {
        // Simulate 35-second delay exceeding the 30s claim lease!
        fakeNowMs += 35_000;
        releaseSlowSecret();
        await slowSecretGate;
      }
      return 'valid-token';
    },
  };

  let partAPosts = 0;
  const serverA = await startMockServer((_req, _body, res) => {
    partAPosts++;
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, receiptId: `rcpt-a-${partAPosts}` }));
  });
  t.after(serverA.close);

  await setGrants(f.adminDb, ownerA.owner, [
    ...businessGrants(f.model),
    {
      resource: notificationEgressSecretResource(f.model.document.id, ownerA.owner, 'slow-secret-hook', 'slow_tok'),
      permission: 'dispatch_source',
    },
  ]);

  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const dispatcherA = new NotificationEgressDispatcher(f.rlsDb, {
    allowLocalHttp: true,
    secrets: slowSecrets,
    now: () => new Date(fakeNowMs),
  });
  await dispatcherA.registerTarget(f.accessA, f.model, {
    name: 'slow-secret-hook',
    egressType: 'webhook',
    url: serverA.url,
    bearerTokenSecretRef: 'slow_tok',
  });
  const nA = await notifications.emit(f.accessA, f.model, {
    message: '35s pre-HTTP delay test',
    egressTarget: 'slow-secret-hook',
    egressType: 'webhook',
  });

  // Caller #1 starts and stalls in secret resolution while clock advances +35s (beyond 30s lease).
  const caller1 = dispatcherA.deliverNotification(f.accessA, f.model, { notificationId: nA.notification.id });
  await slowSecretEntered;

  // Caller #2 retries after lease expired -> takes over claim and sends the ONLY HTTP POST!
  const caller2Res = await dispatcherA.deliverNotification(f.accessA, f.model, { notificationId: nA.notification.id });
  assert.equal(caller2Res.deliveryState, 'delivered');
  assert.equal(partAPosts, 1);

  // Caller #1 now finishes secret resolution -> Phase 1c lease CAS MUST abort with 0 additional POSTs!
  unblockSlowSecret();
  await assert.rejects(
    () => caller1,
    (err: unknown) => err instanceof Conflict && /expired|superseded/i.test(err.message),
  );
  assert.equal(partAPosts, 1, 'Slow pre-HTTP delay + concurrent retry must emit at most 1 POST total');

  // Part B: Active HTTP I/O lasting longer than initial claimLeaseMs (2000ms lease, 2600ms receiver)
  //         is protected by lease heartbeat so concurrent retry is blocked (1 POST total)!
  let partBPosts = 0;
  let httpEntered!: () => void;
  const httpEnteredP = new Promise<void>(r => { httpEntered = r; });
  const serverB = await startMockServer(async (_req, _body, res) => {
    partBPosts++;
    httpEntered();
    await new Promise(resolveWait => setTimeout(resolveWait, 2600));
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, receiptId: 'rcpt-heartbeat-1' }));
  });
  t.after(serverB.close);

  const dispatcherB = new NotificationEgressDispatcher(f.rlsDb, {
    allowLocalHttp: true,
    claimLeaseMs: 2000,
  });
  await dispatcherB.registerTarget(f.accessA, f.model, {
    name: 'slow-receiver-hook',
    egressType: 'webhook',
    url: serverB.url,
    timeoutMs: 10000,
  });
  const nB = await notifications.emit(f.accessA, f.model, {
    message: 'Heartbeat renewal during slow HTTP I/O',
    egressTarget: 'slow-receiver-hook',
    egressType: 'webhook',
  });

  const activeCall = dispatcherB.deliverNotification(f.accessA, f.model, { notificationId: nB.notification.id });
  await httpEnteredP;
  // Wait 2200ms (> 2000ms initial claimLeaseMs!) -> heartbeat must have renewed the lease!
  await new Promise(resolveWait => setTimeout(resolveWait, 2200));
  await assert.rejects(
    () => dispatcherB.deliverNotification(f.accessA, f.model, { notificationId: nB.notification.id }),
    (err: unknown) => err instanceof Conflict && /in flight/i.test(err.message),
  );
  const activeRes = await activeCall;
  assert.equal(activeRes.deliveryState, 'delivered');
  assert.equal(partBPosts, 1, 'Lease heartbeat during slow HTTP I/O must prevent concurrent duplicate POST');
});

test('20. [Round 2 P2 #4] Case-insensitive reservation blocks mixed-case Idempotency-Key, X-MDN-Delivery-Id, and Content-Type overrides', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  let receivedIdempotencyKey = '';
  let receivedDeliveryId = '';
  let receivedContentType = '';
  let receivedCustomHeader = '';
  const server = await startMockServer((req, _body, res) => {
    receivedIdempotencyKey = String(req.headers['idempotency-key'] ?? '');
    receivedDeliveryId = String(req.headers['x-mdn-delivery-id'] ?? '');
    receivedContentType = String(req.headers['content-type'] ?? '');
    receivedCustomHeader = String(req.headers['x-ops-channel'] ?? '');
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true }));
  });
  t.after(server.close);

  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const dispatcher = new NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: true });

  // 1) registerTarget MUST reject mixed-case reserved headers with InvalidInput.
  for (const badHeaders of [
    { 'Idempotency-Key': 'constant-override' },
    { 'X-MDN-Delivery-Id': 'spoofed-id' },
    { 'Content-Type': 'text/plain' },
  ]) {
    await assert.rejects(
      () =>
        dispatcher.registerTarget(f.accessA, f.model, {
          name: 'bad-header-hook',
          egressType: 'webhook',
          url: server.url,
          headers: badHeaders,
        }),
      (err: unknown) => err instanceof InvalidInput && /forbidden/i.test(err.message),
    );
  }

  // 2) Defense in depth: even if a legacy DB row contains mixed-case reserved headers in JSONB,
  //    outbound HTTP dispatch strips them case-insensitively and sends exact `pn_del_*`!
  await f.adminDb.query(
    `INSERT INTO ${f.schema}.notification_egress_targets (
       id, owner, ontology, name, egress_type, url, headers, enabled
     ) VALUES ($1,$2,$3,'legacy-mixed-headers','webhook',$4,$5::jsonb,true)`,
    [
      randomUUID(),
      ownerA.owner,
      testOntology.id,
      server.url,
      JSON.stringify({
        'Idempotency-Key': 'EVIL-CONSTANT',
        'X-MDN-Delivery-Id': 'EVIL-DELIVERY-ID',
        'Content-Type': 'text/plain',
        'X-Ops-Channel': 'sre-alerts',
      }),
    ],
  );

  const emitted = await notifications.emit(f.accessA, f.model, {
    message: 'Header integrity check',
    egressTarget: 'legacy-mixed-headers',
    egressType: 'webhook',
  });
  const res = await dispatcher.deliverNotification(f.accessA, f.model, { notificationId: emitted.notification.id });
  assert.equal(res.deliveryState, 'delivered');
  assert.equal(receivedDeliveryId, emitted.notification.deliveryId);
  assert.equal(receivedIdempotencyKey, emitted.notification.deliveryId);
  assert.equal(receivedContentType, 'application/json');
  assert.equal(receivedCustomHeader, 'sre-alerts');
});

test('21. [Round 2 P1 #5] Sticky storm-breaker pause cannot be downgraded by pauseRule, bypassed by save_rule, or executed by runOne', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  const automation = new Automation(f.rlsDb, f.metadata, f.runtime.actions);
  const objectsA = new Objects(f.rlsDb, f.model, f.accessA);
  const wf = await automation.workflow(f.accessA, f.model, {
    name: 'Sticky Storm Ack WF',
    steps: [{ name: 'Ack', action: 'AckTicket', input: { ticket: { object: true }, expectedRevision: { property: '$revision' } } }],
  });
  const rule = await automation.rule(f.accessA, f.model, {
    name: 'Sticky Storm Rule',
    workflow: wf.id,
    query: { type: 'AlertTicket', where: { status: 'open' } },
    enabled: true,
    cooldownSeconds: 0,
    stormBreaker: { enabled: true, windowSeconds: 60, maxTriggersInWindow: 3 },
  });

  // Enqueue 2 legitimate pending runs first (2 <= 3).
  await f.rlsDb.withOwner(ownerA.owner, async () => {
    await objectsA.create({ type: 'AlertTicket', id: 'sb-1' }, { id: 'sb-1', title: 'S1', status: 'open' });
    await objectsA.create({ type: 'AlertTicket', id: 'sb-2' }, { id: 'sb-2', title: 'S2', status: 'open' });
  });
  assert.equal(await automation.scanObjectRules(true), true);
  assert.equal((await f.rlsDb.query(`SELECT id FROM ${f.schema}.workflow_runs WHERE rule_id = $1 AND state = 'pending'`, [rule.id])).rows.length, 2);

  // Trigger a surge of 2 more tickets (2 + 2 = 4 > 3) -> trips STORM_BREAKER_TRIPPED!
  await f.rlsDb.withOwner(ownerA.owner, async () => {
    await objectsA.create({ type: 'AlertTicket', id: 'sb-3' }, { id: 'sb-3', title: 'S3', status: 'open' });
    await objectsA.create({ type: 'AlertTicket', id: 'sb-4' }, { id: 'sb-4', title: 'S4', status: 'open' });
  });
  assert.equal(await automation.scanObjectRules(true), true);

  // 1) Calling pauseRule on a storm-paused rule MUST keep STORM_BREAKER_TRIPPED sticky!
  const paused = await automation.pauseRule(f.accessA, f.model, { id: rule.id, reason: 'MANUAL_OVERRIDE_ATTEMPT' });
  assert.equal(paused.status, 'paused');
  assert.equal(paused.pauseReason, STORM_BREAKER_PAUSE_REASON, 'pauseRule must never downgrade STORM_BREAKER_TRIPPED');

  // 2) runOne() MUST refuse to claim/execute ANY queued runs for the paused rule (0 executed)!
  assert.equal(await automation.runOne(), false, 'runOne must not execute queued runs for a storm-paused rule');

  // 3) save_rule(enabled: true) MUST still be rejected with Conflict (409) even after pauseRule!
  await assert.rejects(
    () => automation.rule(f.accessA, f.model, { ...rule, revision: paused.revision, enabled: true }),
    (err: unknown) => err instanceof Conflict && /storm breaker/i.test(err.message),
  );

  // 4) Even save_rule(enabled: false) followed by save_rule(enabled: true) MUST NOT clear STORM_BREAKER_TRIPPED!
  const editedDisabled = await automation.rule(f.accessA, f.model, { ...rule, revision: paused.revision, enabled: false });
  await assert.rejects(
    () => automation.rule(f.accessA, f.model, { ...editedDisabled, enabled: true }),
    (err: unknown) => err instanceof Conflict && /storm breaker/i.test(err.message),
  );
  assert.equal(await automation.runOne(), false);

  // 5) Also verify a manually paused rule (never storm-tripped) halts queued runs in runOne() too!
  const manualRule = await automation.rule(f.accessA, f.model, {
    name: 'Manually Paused Rule',
    workflow: wf.id,
    query: { type: 'AlertTicket', where: { id: 'sb-1' } },
    enabled: true,
    cooldownSeconds: 0,
  });
  assert.equal(await automation.scanObjectRules(true), true);
  await automation.pauseRule(f.accessA, f.model, { id: manualRule.id, reason: 'OPERATOR_MAINTENANCE' });
  assert.equal(await automation.runOne(), false, 'runOne must not execute queued runs for any manually paused rule either');

  // 6) Explicit resumeRule clears storm pause and allows queued runs to drain cleanly!
  await automation.resumeRule(f.accessA, f.model, { id: rule.id });
  assert.equal(await automation.runOne(), true);
});

test('22. [Round 3 P1 #1] Concurrent view_objects revocation or dwell exit during daily-counter query aborts with 0 POSTs and refunds daily cap', async t => {
  const procOntology = buildProcessAlertOntology();
  const f = await createRlsFixture(procOntology);
  t.after(f.close);

  let webhookPosts = 0;
  const server = await startMockServer((_req, _body, res) => {
    webhookPosts++;
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true }));
  });
  t.after(server.close);

  const automation = new Automation(f.rlsDb, f.metadata, f.runtime.actions);
  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const dispatcher = new NotificationEgressDispatcher(f.rlsDb, { allowLocalHttp: true });
  await dispatcher.registerTarget(f.accessA, f.model, {
    name: 'toctou-hook',
    egressType: 'webhook',
    url: server.url,
    dailyDeliveryLimit: 10,
  });

  const objectsA = new Objects(f.rlsDb, f.model, f.accessA);
  await automation.rule(f.accessA, f.model, {
    name: 'TOCTOU Dwell Rule',
    enabled: true,
    cooldownSeconds: 0,
    process: { type: 'AlertTicketStatusLog', to: 'acked', dwellSeconds: 1 },
    notify: { message: 'TOCTOU secret alert', egressTarget: 'toctou-hook', egressType: 'webhook' },
  });

  // Case A: Revoke view_objects concurrently DURING the daily-counter reservation query!
  await f.rlsDb.withOwner(ownerA.owner, async () => {
    await objectsA.create({ type: 'AlertTicket', id: 'toctou-revoked' }, { id: 'toctou-revoked', title: 'Revoked', status: 'open' });
    await objectsA.edit({ type: 'AlertTicket', id: 'toctou-revoked' }, 1, { status: 'acked' });
  });
  assert.equal(await automation.scanProcessRules(true), true);
  await f.adminDb.query(`UPDATE ${f.schema}.process_notifications SET available_at = now() - interval '5 seconds'`);
  await f.adminDb.query(`UPDATE ${f.schema}.process_notification_dispatch SET available_at = now() - interval '5 seconds'`);
  assert.equal(await notifications.deliverOne(), true);

  const nRevoked = (
    await f.adminDb.query<{ id: string }>(
      `SELECT id FROM ${f.schema}.process_notifications WHERE object_ref->>'id' = 'toctou-revoked'`,
    )
  ).rows[0]!;

  let revokedDuringCap = false;
  const origQuery = f.rlsDb.query.bind(f.rlsDb);
  (f.rlsDb as unknown as { query: typeof f.rlsDb.query }).query = (async (sql: string, params?: unknown[], client?: unknown) => {
    const res = await origQuery(sql, params as never, client as never);
    if (!revokedDuringCap && sql.includes('notification_egress_daily_counters') && sql.includes('delivery_count + 1')) {
      revokedDuringCap = true;
      // Commit view_objects revocation on admin connection while Phase 1c daily-counter runs!
      await setGrants(f.adminDb, ownerA.owner, [{ resource: procOntology.id, permission: 'view_definition' }]);
    }
    return res;
  }) as typeof f.rlsDb.query;

  try {
    const resRevoked = await dispatcher.deliverNotification(f.accessA, f.model, { notificationId: nRevoked.id });
    assert.equal(revokedDuringCap, true);
    assert.equal(webhookPosts, 0, 'Concurrent view_objects revocation during daily-counter query MUST produce 0 POSTs');
    assert.equal(resRevoked.deliveryState, 'rejected');
  } finally {
    (f.rlsDb as unknown as { query: typeof f.rlsDb.query }).query = origQuery;
  }

  const revokedRow = (
    await f.adminDb.query<{ state: string; delivery_state: string; delivery_claim_token: string | null }>(
      `SELECT state, delivery_state, delivery_claim_token FROM ${f.schema}.process_notifications WHERE id = $1`,
      [nRevoked.id],
    )
  ).rows[0]!;
  assert.equal(revokedRow.state, 'dropped');
  assert.equal(revokedRow.delivery_state, 'rejected');
  assert.equal(revokedRow.delivery_claim_token, null);

  const counterAfterRevoke = (
    await f.adminDb.query<{ delivery_count: number }>(
      `SELECT delivery_count FROM ${f.schema}.notification_egress_daily_counters WHERE scope_kind = 'target'`,
    )
  ).rows[0]!;
  assert.equal(Number(counterAfterRevoke.delivery_count), 0, 'Unused daily cap slot must be refunded on pre-HTTP abort');

  // Restore grants and verify Case B: concurrent dwell-state exit during daily-counter query -> 0 POSTs!
  await setGrants(f.adminDb, ownerA.owner, businessGrants(f.model));
  await f.accessA.refresh();
  await f.rlsDb.withOwner(ownerA.owner, async () => {
    await objectsA.create({ type: 'AlertTicket', id: 'toctou-exited' }, { id: 'toctou-exited', title: 'Exited', status: 'open' });
    await objectsA.edit({ type: 'AlertTicket', id: 'toctou-exited' }, 1, { status: 'acked' });
  });
  assert.equal(await automation.scanProcessRules(true), true);
  await f.adminDb.query(`UPDATE ${f.schema}.process_notifications SET available_at = now() - interval '5 seconds'`);
  await f.adminDb.query(`UPDATE ${f.schema}.process_notification_dispatch SET available_at = now() - interval '5 seconds'`);
  assert.equal(await notifications.deliverOne(), true);

  const nExited = (
    await f.adminDb.query<{ id: string }>(
      `SELECT id FROM ${f.schema}.process_notifications WHERE object_ref->>'id' = 'toctou-exited'`,
    )
  ).rows[0]!;

  let exitedDuringCap = false;
  (f.rlsDb as unknown as { query: typeof f.rlsDb.query }).query = (async (sql: string, params?: unknown[], client?: unknown) => {
    const res = await origQuery(sql, params as never, client as never);
    if (!exitedDuringCap && sql.includes('notification_egress_daily_counters') && sql.includes('delivery_count + 1')) {
      exitedDuringCap = true;
      const adminAccess = await Access.load(f.adminDb, ownerA);
      const adminObjects = new Objects(f.adminDb, f.model, adminAccess);
      await f.adminDb.withOwner(ownerA.owner, async () => {
        const cur = await adminObjects.read({ type: 'AlertTicket', id: 'toctou-exited' });
        await adminObjects.edit({ type: 'AlertTicket', id: 'toctou-exited' }, cur.revision, { status: 'closed' });
      });
    }
    return res;
  }) as typeof f.rlsDb.query;

  try {
    const resExited = await dispatcher.deliverNotification(f.accessA, f.model, { notificationId: nExited.id });
    assert.equal(exitedDuringCap, true);
    assert.equal(webhookPosts, 0, 'Concurrent dwell exit during daily-counter query MUST produce 0 POSTs');
    assert.equal(resExited.deliveryState, 'rejected');
  } finally {
    (f.rlsDb as unknown as { query: typeof f.rlsDb.query }).query = origQuery;
  }
});

test('23. [Round 3 P1 #2] Advancing clock 35s during daily-counter query never renews an already-expired lease (max 1 POST)', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  let fakeNowMs = Date.parse('2026-12-25T12:00:00.000Z');
  let posts = 0;
  const server = await startMockServer((_req, _body, res) => {
    posts++;
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, receiptId: `rcpt-clock-${posts}` }));
  });
  t.after(server.close);

  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const dispatcher = new NotificationEgressDispatcher(f.rlsDb, {
    allowLocalHttp: true,
    now: () => new Date(fakeNowMs),
    claimLeaseMs: 30_000,
  });
  await dispatcher.registerTarget(f.accessA, f.model, {
    name: 'clock-advance-hook',
    egressType: 'webhook',
    url: server.url,
  });

  const emitted = await notifications.emit(f.accessA, f.model, {
    message: 'Clock advance during daily counter test',
    egressTarget: 'clock-advance-hook',
    egressType: 'webhook',
  });

  let clockAdvanced = false;
  const origQuery = f.rlsDb.query.bind(f.rlsDb);
  (f.rlsDb as unknown as { query: typeof f.rlsDb.query }).query = (async (sql: string, params?: unknown[], client?: unknown) => {
    const res = await origQuery(sql, params as never, client as never);
    if (!clockAdvanced && sql.includes('notification_egress_daily_counters') && sql.includes('delivery_count + 1')) {
      clockAdvanced = true;
      // Advance clock by 35s (> 30s claim lease) right during daily-counter reservation!
      fakeNowMs += 35_000;
    }
    return res;
  }) as typeof f.rlsDb.query;

  try {
    await assert.rejects(
      () => dispatcher.deliverNotification(f.accessA, f.model, { notificationId: emitted.notification.id }),
      (err: unknown) => err instanceof Conflict && /expired|superseded/i.test(err.message),
    );
    assert.equal(clockAdvanced, true);
    assert.equal(posts, 0, 'Expired lease MUST NOT be renewed with stale timestamp or emit HTTP POST');
  } finally {
    (f.rlsDb as unknown as { query: typeof f.rlsDb.query }).query = origQuery;
  }

  // Daily counter must have rolled back to 0 when Phase 1c aborted!
  const counterAfterRollback = (
    await f.adminDb.query<{ delivery_count: number }>(
      `SELECT delivery_count FROM ${f.schema}.notification_egress_daily_counters WHERE scope_kind = 'target'`,
    )
  ).rows[0];
  assert.equal(Number(counterAfterRollback?.delivery_count ?? 0), 0);

  // Fresh retry at t=+35s succeeds cleanly with exactly 1 POST total!
  const retryRes = await dispatcher.deliverNotification(f.accessA, f.model, { notificationId: emitted.notification.id });
  assert.equal(retryRes.deliveryState, 'delivered');
  assert.equal(posts, 1);
});

test('24. [Round 3 P1 #3] pauseRule is atomically fenced against runOne working transition and executeRun (0 side effects)', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  const automation = new Automation(f.rlsDb, f.metadata, f.runtime.actions);
  const objectsA = new Objects(f.rlsDb, f.model, f.accessA);
  const wf = await automation.workflow(f.accessA, f.model, {
    name: 'Pause Fence Ack WF',
    steps: [{ name: 'Ack', action: 'AckTicket', input: { ticket: { object: true }, expectedRevision: { property: '$revision' } } }],
  });
  const rule = await automation.rule(f.accessA, f.model, {
    name: 'Pause Fence Rule',
    workflow: wf.id,
    query: { type: 'AlertTicket', where: { status: 'open' } },
    enabled: true,
    cooldownSeconds: 0,
  });

  // Part A: Concurrent pauseRule started while runOne holds per-rule advisory lock blocks until
  // claim tx releases, commits pause, and executeRun guard aborts with 0 AckTicket executions!
  await f.rlsDb.withOwner(ownerA.owner, async () => {
    await objectsA.create({ type: 'AlertTicket', id: 'fence-a' }, { id: 'fence-a', title: 'Fence A', status: 'open' });
  });
  assert.equal(await automation.scanObjectRules(true), true);

  let pausePromise: Promise<unknown> | undefined;
  let pauseSettledEarly = false;
  let pauseCompleted = false;
  const origQuery = f.rlsDb.query.bind(f.rlsDb);
  (f.rlsDb as unknown as { query: typeof f.rlsDb.query }).query = (async (sql: string, params?: unknown[], client?: unknown) => {
    // Once runOne's claim tx commits and releases wf_rule_admit, ensure pauseRule finishes
    // committing before executeRun's guard checks object_rules so the test is 100% deterministic.
    if (pausePromise && !pauseCompleted && sql.includes("state='working' AND lease_until>now() FOR UPDATE")) {
      await pausePromise;
    }
    const res = await origQuery(sql, params as never, client as never);
    if (!pausePromise && sql.includes('AS allowed')) {
      // Launch concurrent pauseRule on adminDb while runOne holds wf_rule_admit advisory lock.
      const adminAuto = new Automation(f.adminDb, f.metadata, f.runtime.actions);
      const adminAccess = await Access.load(f.adminDb, ownerA);
      pausePromise = adminAuto.pauseRule(adminAccess, f.model, { id: rule.id, reason: 'CONCURRENT_PAUSE' }).then(r => {
        pauseCompleted = true;
        return r;
      });
      await new Promise(resolveWait => setTimeout(resolveWait, 120));
      pauseSettledEarly = pauseCompleted;
    }
    return res;
  }) as typeof f.rlsDb.query;

  try {
    const ranA = await automation.runOne();
    assert.ok(pausePromise);
    await pausePromise;
    assert.equal(pauseSettledEarly, false, 'pauseRule must serialize on the shared per-rule advisory lock while runOne claim tx is open');
    assert.equal(ranA, false, 'runOne must abort without side effects when rule is paused');
  } finally {
    (f.rlsDb as unknown as { query: typeof f.rlsDb.query }).query = origQuery;
  }

  const ticketA = await f.rlsDb.withOwner(ownerA.owner, () => objectsA.read({ type: 'AlertTicket', id: 'fence-a' }));
  assert.equal(ticketA.properties.status, 'open', 'AckTicket must NOT execute after concurrent pauseRule');

  // Part B: Even if a pause is committed directly on object_rules between capCheck and UPDATE workflow_runs,
  // the atomic SQL guard on UPDATE workflow_runs rejects with 0 rows updated and 0 side effects!
  await automation.resumeRule(f.accessA, f.model, { id: rule.id });

  let directPaused = false;
  (f.rlsDb as unknown as { query: typeof f.rlsDb.query }).query = (async (sql: string, params?: unknown[], client?: unknown) => {
    const res = await origQuery(sql, params as never, client as never);
    if (!directPaused && sql.includes('AS allowed')) {
      directPaused = true;
      await f.adminDb.query(
        `UPDATE ${f.schema}.object_rules
            SET enabled = false, status = 'paused', pause_reason = $2, paused_at = now()
          WHERE id = $1`,
        [rule.id, STORM_BREAKER_PAUSE_REASON],
      );
    }
    return res;
  }) as typeof f.rlsDb.query;

  try {
    const ranB = await automation.runOne();
    assert.equal(directPaused, true);
    assert.equal(ranB, false, 'Atomic SQL guard on UPDATE workflow_runs must abort with 0 rows updated when rule pauses between capCheck and UPDATE');
  } finally {
    (f.rlsDb as unknown as { query: typeof f.rlsDb.query }).query = origQuery;
  }

  const ticketAfterB = await f.rlsDb.withOwner(ownerA.owner, () => objectsA.read({ type: 'AlertTicket', id: 'fence-a' }));
  assert.equal(ticketAfterB.properties.status, 'open', 'Ticket must remain open (0 side effects)');
  const runRowAfterB = (
    await f.adminDb.query<{ state: string }>(`SELECT state FROM ${f.schema}.workflow_runs WHERE rule_id = $1`, [rule.id])
  ).rows[0]!;
  assert.equal(runRowAfterB.state, 'pending', 'Pending run must remain pending rather than transitioning to working');
});

test('25. [Round 3 P2 #4] Sub-second Date millisecond precision preserved on 500ms lease at frozen clock 12:00:00.100Z (1 POST)', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  let posts = 0;
  const server = await startMockServer((_req, _body, res) => {
    posts++;
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, receiptId: `rcpt-ms-${posts}` }));
  });
  t.after(server.close);

  const frozenNow = new Date('2026-12-25T12:00:00.100Z');
  const notifications = new ProcessNotifications(f.rlsDb, f.metadata);
  const dispatcher = new NotificationEgressDispatcher(f.rlsDb, {
    allowLocalHttp: true,
    now: () => frozenNow,
    claimLeaseMs: 500, // expires at 12:00:00.600Z — Date.parse(String(date)) would truncate to .000Z and fail!
  });
  await dispatcher.registerTarget(f.accessA, f.model, {
    name: 'subsecond-lease-hook',
    egressType: 'webhook',
    url: server.url,
  });

  const emitted = await notifications.emit(f.accessA, f.model, {
    message: 'Sub-second lease millisecond precision check',
    egressTarget: 'subsecond-lease-hook',
    egressType: 'webhook',
  });

  const delivered = await dispatcher.deliverNotification(f.accessA, f.model, { notificationId: emitted.notification.id });
  assert.equal(delivered.deliveryState, 'delivered');
  assert.equal(posts, 1, '500ms lease at 12:00:00.100Z (expiring 12:00:00.600Z) must succeed cleanly with 1 POST');

  // Also verify Phase 1a sub-second in-flight claim detection (12:00:00.550Z < 12:00:00.600Z -> still in flight!)
  const emitted2 = await notifications.emit(f.accessA, f.model, {
    message: 'Sub-second in-flight conflict check',
    egressTarget: 'subsecond-lease-hook',
    egressType: 'webhook',
  });
  await f.adminDb.query(
    `UPDATE ${f.schema}.process_notifications
        SET delivery_claim_token = $2,
            delivery_claim_expires_at = '2026-12-25T12:00:00.600Z'::timestamptz
      WHERE id = $1`,
    [emitted2.notification.id, randomUUID()],
  );
  await assert.rejects(
    () =>
      dispatcher.deliverNotification(
        f.accessA,
        f.model,
        { notificationId: emitted2.notification.id },
        { now: new Date('2026-12-25T12:00:00.550Z') },
      ),
    (err: unknown) => err instanceof Conflict && /in flight/i.test(err.message),
  );
});

test('26. [Round 4 P1] Side-effect commit guard holds shared per-rule lock through COMMIT so pauseRule strictly serializes and run progress stays consistent', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  // Use a second independent RLS Database connection for pauseRule (same NOSUPERUSER NOBYPASSRLS role).
  const rlsDb2 = f.openFreshRlsDb();
  t.after(() => rlsDb2.close());
  const metadata2 = new Metadata(rlsDb2, testOntology.id);
  const runtime2 = assembleRuntime(rlsDb2, [], new Map(), new Map());
  const accessA2 = await Access.load(rlsDb2, ownerA);
  const automation2 = new Automation(rlsDb2, metadata2, runtime2.actions);

  const automation = new Automation(f.rlsDb, f.metadata, f.runtime.actions);
  const objectsA = new Objects(f.rlsDb, f.model, f.accessA);
  const wf = await automation.workflow(f.accessA, f.model, {
    name: 'Commit Lock Ack WF',
    steps: [{ name: 'Ack', action: 'AckTicket', input: { ticket: { object: true }, expectedRevision: { property: '$revision' } } }],
  });
  const rule = await automation.rule(f.accessA, f.model, {
    name: 'Commit Lock Rule',
    workflow: wf.id,
    query: { type: 'AlertTicket', where: { status: 'open' } },
    enabled: true,
    cooldownSeconds: 0,
    maxInFlightRuns: 2,
  });

  // Create two tickets so we can observe:
  //   1) In-flight Action commit holding shared lock blocks pauseRule until COMMIT, then finishes
  //      with consistent state='completed', step=1, attempts=1 (NEVER pending/attempts=0!);
  //   2) Once pauseRule commits, the second pending run is strictly blocked with 0 side effects.
  await f.rlsDb.withOwner(ownerA.owner, async () => {
    await objectsA.create({ type: 'AlertTicket', id: 'cl-1' }, { id: 'cl-1', title: 'Commit Lock 1', status: 'open' });
    await objectsA.create({ type: 'AlertTicket', id: 'cl-2' }, { id: 'cl-2', title: 'Commit Lock 2', status: 'open' });
  });
  assert.equal(await automation.scanObjectRules(true), true);

  let stepFrozen = false;
  let pausePromise: Promise<unknown> | undefined;
  let pauseCompleted = false;
  let pauseCompletedWhileActionOpen = false;
  let actionCountObservedRightAfterPause = -1;

  const origQuery = f.rlsDb.query.bind(f.rlsDb);
  (f.rlsDb as unknown as { query: typeof f.rlsDb.query }).query = (async (sql: string, params?: unknown[], client?: unknown) => {
    const res = await origQuery(sql, params as never, client as never);
    if (sql.includes('INSERT INTO') && sql.includes('.workflow_steps')) {
      stepFrozen = true;
    }
    // Suspend inside the Action side-effect commit guard right after `AS paused` SELECT returns false!
    if (stepFrozen && !pausePromise && sql.includes('AS paused') && sql.includes('.object_rules')) {
      pausePromise = automation2.pauseRule(accessA2, f.model, { id: rule.id, reason: 'MID_COMMIT_PAUSE' }).then(async r => {
        pauseCompleted = true;
        const cnt = (
          await rlsDb2.withOwner(ownerA.owner, () =>
            rlsDb2.query<{ n: string }>(`SELECT count(*)::text AS n FROM ${f.schema}.actions WHERE action = 'AckTicket'`),
          )
        ).rows[0]!;
        actionCountObservedRightAfterPause = Number(cnt.n);
        return r;
      });
      // Hold the Action transaction open for 150ms — pauseRule MUST remain blocked on wf_rule_admit!
      await new Promise(resolveWait => setTimeout(resolveWait, 150));
      pauseCompletedWhileActionOpen = pauseCompleted;
    }
    return res;
  }) as typeof f.rlsDb.query;

  try {
    const ran1 = await automation.runOne();
    assert.ok(pausePromise, 'Test must have intercepted AS paused inside Action side-effect commit guard');
    await pausePromise;
    assert.equal(
      pauseCompletedWhileActionOpen,
      false,
      'pauseRule on second RLS connection MUST block until in-flight Action transaction commits',
    );
    assert.equal(
      actionCountObservedRightAfterPause,
      1,
      'Once pauseRule unblocks after COMMIT, the committed Action MUST already be visible (never 0 committed followed by post-pause mutation)',
    );
    assert.equal(ran1, true, 'Committed 1-step run must finish cleanly rather than aborting after side-effect commit');
  } finally {
    (f.rlsDb as unknown as { query: typeof f.rlsDb.query }).query = origQuery;
  }

  // Verify run state consistency: 1 completed run with step=1, attempts=1; 1 untouched pending run with attempts=0!
  const runRows = (
    await f.adminDb.query<{ state: string; step: number; attempts: number; object_ref: { id: string } }>(
      `SELECT state, step, attempts, object_ref FROM ${f.schema}.workflow_runs WHERE rule_id = $1 ORDER BY state`,
      [rule.id],
    )
  ).rows;
  const completedRuns = runRows.filter(r => r.state === 'completed');
  const pendingRuns = runRows.filter(r => r.state === 'pending');
  assert.equal(completedRuns.length, 1, 'Committed action run must be marked completed (never reverted to pending attempts=0)');
  assert.equal(Number(completedRuns[0]!.step), 1);
  assert.equal(Number(completedRuns[0]!.attempts), 1);
  assert.equal(pendingRuns.length, 1);
  assert.equal(Number(pendingRuns[0]!.attempts), 0);

  // Confirm the second pending run is strictly blocked while paused (0 additional side effects).
  assert.equal(await automation.runOne(), false);
  const completedTicketId = completedRuns[0]!.object_ref.id;
  const pendingTicketId = pendingRuns[0]!.object_ref.id;
  const completedTicket = await f.rlsDb.withOwner(ownerA.owner, () => objectsA.read({ type: 'AlertTicket', id: completedTicketId }));
  const pendingTicket = await f.rlsDb.withOwner(ownerA.owner, () => objectsA.read({ type: 'AlertTicket', id: pendingTicketId }));
  assert.equal(completedTicket.properties.status, 'acked');
  assert.equal(pendingTicket.properties.status, 'open');

  // Part B: If pauseRule commits right BEFORE the Action commit guard acquires its shared lock,
  // the Action transaction sees paused=true, rolls back with 0 committed actions, and leaves the run pending with attempts=0!
  await automation.resumeRule(f.accessA, f.model, { id: rule.id });
  let stepFrozenB = false;
  let pausedBeforeCommitGuard = false;
  (f.rlsDb as unknown as { query: typeof f.rlsDb.query }).query = (async (sql: string, params?: unknown[], client?: unknown) => {
    if (stepFrozenB && !pausedBeforeCommitGuard && sql.includes('pg_advisory_xact_lock_shared')) {
      pausedBeforeCommitGuard = true;
      await automation2.pauseRule(accessA2, f.model, { id: rule.id, reason: 'BEFORE_COMMIT_LOCK_PAUSE' });
    }
    const res = await origQuery(sql, params as never, client as never);
    if (sql.includes('INSERT INTO') && sql.includes('.workflow_steps')) {
      stepFrozenB = true;
    }
    return res;
  }) as typeof f.rlsDb.query;

  try {
    const ran2 = await automation.runOne();
    assert.equal(pausedBeforeCommitGuard, true);
    assert.equal(ran2, false, 'Action commit guard must roll back with 0 side effects when pauseRule committed before shared lock');
  } finally {
    (f.rlsDb as unknown as { query: typeof f.rlsDb.query }).query = origQuery;
  }

  const pendingTicketAfterB = await f.rlsDb.withOwner(ownerA.owner, () => objectsA.read({ type: 'AlertTicket', id: pendingTicketId }));
  assert.equal(pendingTicketAfterB.properties.status, 'open', 'Rolled-back action must leave second ticket open (0 side effects)');
  const secondRunAfterB = (
    await f.adminDb.query<{ state: string; step: number; attempts: number }>(
      `SELECT state, step, attempts FROM ${f.schema}.workflow_runs WHERE rule_id = $1 AND object_ref->>'id' = $2`,
      [rule.id, pendingTicketId],
    )
  ).rows[0]!;
  assert.equal(secondRunAfterB.state, 'pending');
  assert.equal(Number(secondRunAfterB.step), 0);
  assert.equal(Number(secondRunAfterB.attempts), 0);
});

test('27. [Round 5 P1] Uppercase rule.id.toUpperCase() in pauseRule canonicalizes to identical advisory lock key after INSERT INTO actions', async t => {
  const f = await createRlsFixture();
  t.after(f.close);

  const rlsDb2 = f.openFreshRlsDb();
  t.after(() => rlsDb2.close());
  const metadata2 = new Metadata(rlsDb2, testOntology.id);
  const runtime2 = assembleRuntime(rlsDb2, [], new Map(), new Map());
  const accessA2 = await Access.load(rlsDb2, ownerA);
  const automation2 = new Automation(rlsDb2, metadata2, runtime2.actions);

  const automation = new Automation(f.rlsDb, f.metadata, f.runtime.actions);
  const objectsA = new Objects(f.rlsDb, f.model, f.accessA);
  const wf = await automation.workflow(f.accessA, f.model, {
    name: 'Upper UUID Lock WF',
    steps: [{ name: 'Ack', action: 'AckTicket', input: { ticket: { object: true }, expectedRevision: { property: '$revision' } } }],
  });
  const rule = await automation.rule(f.accessA, f.model, {
    name: 'Upper UUID Lock Rule',
    workflow: wf.id,
    query: { type: 'AlertTicket', where: { status: 'open' } },
    enabled: true,
    cooldownSeconds: 0,
  });
  const upperRuleId = rule.id.toUpperCase();
  assert.notEqual(upperRuleId, rule.id, 'Rule UUID must contain hex letters to exercise uppercase canonicalization');

  await f.rlsDb.withOwner(ownerA.owner, async () => {
    await objectsA.create({ type: 'AlertTicket', id: 'upper-1' }, { id: 'upper-1', title: 'Upper Lock 1', status: 'open' });
  });
  assert.equal(await automation.scanObjectRules(true), true);

  let actionInserted = false;
  let pausePromise: Promise<unknown> | undefined;
  let pauseCompleted = false;
  let pauseSettledBeforeCommit = false;
  let actionsVisibleAfterPause = -1;

  const origQuery = f.rlsDb.query.bind(f.rlsDb);
  (f.rlsDb as unknown as { query: typeof f.rlsDb.query }).query = (async (sql: string, params?: unknown[], client?: unknown) => {
    const res = await origQuery(sql, params as never, client as never);
    if (sql.includes('INSERT INTO') && sql.includes('.actions(')) {
      actionInserted = true;
    }
    // Intercept the FINAL `AS paused` SELECT AFTER `INSERT INTO actions` inside the commit tx!
    if (actionInserted && !pausePromise && sql.includes('AS paused') && sql.includes('.object_rules')) {
      pausePromise = automation2.pauseRule(accessA2, f.model, { id: upperRuleId, reason: 'UPPERCASE_UUID_PAUSE' }).then(async r => {
        pauseCompleted = true;
        const cnt = (
          await rlsDb2.withOwner(ownerA.owner, () =>
            rlsDb2.query<{ n: string }>(`SELECT count(*)::text AS n FROM ${f.schema}.actions WHERE action = 'AckTicket'`),
          )
        ).rows[0]!;
        actionsVisibleAfterPause = Number(cnt.n);
        return r;
      });
      await new Promise(resolveWait => setTimeout(resolveWait, 150));
      pauseSettledBeforeCommit = pauseCompleted;
    }
    return res;
  }) as typeof f.rlsDb.query;

  try {
    const ran = await automation.runOne();
    assert.equal(actionInserted, true, 'Must observe INSERT INTO actions before final AS paused check');
    assert.ok(pausePromise, 'Must intercept final AS paused SELECT after INSERT INTO actions');
    await pausePromise;
    assert.equal(
      pauseSettledBeforeCommit,
      false,
      'pauseRule(rule.id.toUpperCase()) MUST hash to the exact same canonical advisory lock key and block until COMMIT',
    );
    assert.equal(actionsVisibleAfterPause, 1);
    assert.equal(ran, true);
  } finally {
    (f.rlsDb as unknown as { query: typeof f.rlsDb.query }).query = origQuery;
  }

  const runRow = (
    await f.adminDb.query<{ state: string; step: number; attempts: number }>(
      `SELECT state, step, attempts FROM ${f.schema}.workflow_runs WHERE rule_id = $1`,
      [rule.id],
    )
  ).rows[0]!;
  assert.equal(runRow.state, 'completed');
  assert.equal(Number(runRow.step), 1);
  assert.equal(Number(runRow.attempts), 1);
});

type AgentReply = { status: number; body: unknown } | 'timeout' | 'disconnect' | (() => void);
async function agentRuleFixture(t: import('node:test').TestContext, dailyDeliveryLimit = 100) {
  const doc = buildProcessAlertOntology();
  const type = doc.objectTypes.find(type => type.apiName === 'AlertTicket')!;
  type.classification = { sensitivity: 'CONFIDENTIAL', compartments: [] };
  type.properties.title!.classification = { sensitivity: 'RESTRICTED', compartments: ['restricted'] };
  const f = await createRlsFixture(doc);
  t.after(f.close);
  const replies: AgentReply[] = [], requests: { key: string; body: string; url: string; auth: boolean }[] = [];
  const runId = randomUUID(), workflow = randomUUID(), token = randomUUID(), bridgeToken = randomUUID();
  const server = await startMockServer((req, body, res) => {
    assert.equal(JSON.stringify([req.headers, body]).includes(bridgeToken), false);
    requests.push({ key: String(req.headers['idempotency-key']), body, url: req.method + ' ' + req.url,
      auth: req.headers.authorization === 'Bearer ' + token });
    const reply = replies.shift() ?? { status: 200, body: { id: runId, status: 'running' } };
    if (typeof reply === 'function') return reply();
    if (reply === 'timeout') return;
    if (reply === 'disconnect') { res.destroy(); return; }
    res.writeHead(reply.status, { 'content-type': 'application/json' });
    res.end(JSON.stringify(reply.body));
  });
  t.after(server.close);
  const dispatcher = (db = f.rlsDb) => new NotificationEgressDispatcher(db, {
    allowLocalHttp: true, allowedSecretRefs: ['run-starter'],
    secrets: { get: async name => { assert.equal(name, 'run-starter'); return token; } },
  });
  const target = { name: 'agent', egressType: 'agent_run', workflow, dailyDeliveryLimit,
    bearerTokenSecretRef: 'run-starter', url: new URL('/api/workflow-runs', server.url).href, timeoutMs: 300 };
  const automation = new Automation(f.rlsDb, f.metadata, f.runtime.actions);
  const inbox = new ProcessNotifications(f.rlsDb, f.metadata);
  const notify = { message: 'Inbox message only', egressType: 'agent_run', egressTarget: target.name };
  const spec = { name: 'Start on acknowledgement', process: { type: 'AlertTicketStatusLog', to: 'acked', dwellSeconds: 1 },
    notify, enabled: true, cooldownSeconds: 0 };
  const clientId = 'rule-author';
  const author = await Access.load(f.rlsDb, { ...ownerA, clientId });
  const register = (changes = {}) => dispatcher().registerTarget(f.accessA, f.model, { ...target, ...changes });
  const save = (changes = {}) => automation.rule(author, f.model, { ...spec, ...changes });
  const objects = new Objects(f.rlsDb, f.model, f.accessA);
  const change = (id: string) => f.rlsDb.withOwner(ownerA.owner, () =>
    objects.edit({ type: 'AlertTicket', id }, 2, { status: 'closed' }));
  const row = async (id: string) => (await f.adminDb.query(`SELECT * FROM ${f.schema}.process_notifications WHERE id=$1`, [id])).rows[0]!;
  const trigger = async () => {
    const id = randomUUID();
    const ref = { type: 'AlertTicket', id };
    await f.rlsDb.withOwner(ownerA.owner, async () => {
      await objects.create(ref, { id, title: 'Restricted ticket detail', status: 'open' });
      await objects.edit(ref, 1, { status: 'acked' });
    });
    await automation.scanProcessRules(true);
    const queued = (await f.adminDb.query(`UPDATE ${f.schema}.process_notifications SET available_at=now()-interval '2 seconds'
      WHERE object_ref->>'id'=$1 RETURNING id,delivery_id,trigger`, [id])).rows;
    assert.equal(queued.length, 1);
    await f.adminDb.query(`UPDATE ${f.schema}.process_notification_dispatch SET available_at=now()-interval '2 seconds'
      WHERE notification_id=$1`, [queued[0]!.id]);
    assert.equal(await inbox.deliverOne(), true);
    const notificationId = String(queued[0]!.id);
    return { ref, notificationId, deliveryId: queued[0]!.delivery_id, trigger: queued[0]!.trigger,
      state: () => row(notificationId), send: (allowRetryRejected = false, minute?: number) =>
        dispatcher().deliverNotification(f.accessA, f.model, { notificationId, allowRetryRejected },
          { now: minute === undefined ? undefined : new Date(Date.now() + minute * 60_000) }) };
  };
  // Each sweep starts with a fresh worker connection. Use the worker clock to advance backoff.
  const sweep = async (minutes = 0) => {
    const db = f.openFreshRlsDb();
    try {
      return await dispatcher(db).sweepPendingDeliveriesForWorker(new Metadata(db, f.model.document.id),
        { now: new Date(Date.now() + minutes * 60_000) });
    } finally { await db.close(); }
  };
  const network = (
    env: NodeJS.ProcessEnv, dnsLookup: (hostname: string) => Promise<typeof privateAddress[]> = async () => [privateAddress],
  ) =>
    new NotificationEgressDispatcher(f.rlsDb, {
      env, allowLocalHttp: false, dnsLookup, allowedSecretRefs: ['run-starter'],
      secrets: { get: async name => { assert.equal(name, 'run-starter'); return token; } },
    });
  return { ...f, dispatcher, network, bridgeToken, target, automation, inbox, register, save, change, trigger,
    requests, replies, runId, sweep, notify, clientId };
}

test('agent_run history keeps a failed run closed when a previous dispatcher recorded a webhook refusal', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  const rule = await f.save();
  const item = await f.trigger();
  f.replies.push({ status: 200, body: { id: f.runId, status: 'failed' } });
  assert.equal((await item.send()).businessCode, 'run_failed');
  await f.automation.pauseRule(f.accessA, f.model, { id: rule.id });
  await f.dispatcher().registerTarget(f.accessA, f.model, {
    name: f.target.name, egressType: 'webhook', url: 'https://disabled.invalid/', enabled: false,
  });
  // The previous dispatcher refuses the disabled target but rewrites the type on the inbox row.
  await f.adminDb.query(`UPDATE ${f.schema}.process_notifications
    SET egress_type='webhook', attempt_count=attempt_count+1, last_http_status=NULL,
        last_business_code=NULL, last_error='Target is disabled' WHERE id=$1`, [item.notificationId]);
  assert.ok((await item.state()).agent_binding);
  await f.dispatcher().deleteTarget(f.accessA, f.model, { name: f.target.name });
  const current = new NotificationEgressDispatcher(f.rlsDb, {
    allowLocalHttp: true, staticTargets: { default: { url: f.target.url, egressType: 'webhook', enabled: true } },
  });
  await assert.rejects(current.deliverNotification(f.accessA, f.model,
    { notificationId: item.notificationId, allowRetryRejected: true }), /agent run failed/i);
  assert.equal(f.requests.length, 1);
  assert.equal((await item.state()).delivery_state, 'rejected');
});

test('agent_run history keeps the recovery window open through early manual checks', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  const item = await f.trigger();
  for (let i = 0; i < 4; i++) f.replies.push({ status: 429, body: { code: 'run_failed' } });
  for (let i = 0; i < 7; i++) f.replies.push({ status: 200, body: { id: f.runId, status: 'initializing' } });
  f.replies.push({ status: 200, body: { id: f.runId, status: 'failed' } });
  for (const minute of [0, 1, 3, 7, 15]) assert.equal((await f.sweep(minute)).swept, 1);
  for (const minute of [15.1, 15.2]) assert.equal((await item.send(false, minute)).businessCode, 'initializing');
  assert.equal((await f.sweep(16)).swept, 0);
  for (const minute of [16.21, 17.22, 18.23, 19.24, 20.25]) {
    assert.equal((await f.sweep(minute)).swept, 1, 'minute ' + minute);
  }
  assert.equal((await item.state()).last_business_code, 'run_failed');
  assert.equal((await f.sweep(21.26)).swept, 0);
  for (const request of f.requests) assert.deepEqual(request, f.requests[0]);
});

test('agent_run history closes on an initializing receipt six minutes after the first even after a long pause', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  const item = await f.trigger();
  const initializing = { status: 200, body: { id: f.runId, status: 'initializing' } };
  f.replies.push(initializing, initializing, initializing, { status: 429, body: {} });
  for (const minute of [0, 4, 6]) assert.equal((await f.sweep(minute)).swept, 1);
  assert.equal((await f.sweep(7)).swept, 0);
  assert.equal((await item.send(false, 8)).httpStatus, 429);
  assert.equal((await f.sweep(20)).swept, 0);
  assert.equal(f.requests.length, 4);
});

test('agent_run history distinguishes operator references from a failed receipt', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  for (const receiptId of ['ticket-42', randomUUID(), f.runId]) {
    const item = await f.trigger();
    f.replies.push({ status: 200, body: { id: f.runId, status: 'initializing' } },
      { status: 200, body: { id: f.runId, status: 'failed' } });
    assert.equal((await item.send()).receiptId, f.runId);
    await f.dispatcher().reconcileDelivery(f.accessA, f.model, {
      notificationId: item.notificationId, outcome: 'rejected', httpStatus: 200, businessCode: 'run_failed', receiptId,
    });
    const retry = await item.send(true);
    assert.equal(retry.receiptId, f.runId);
    assert.equal(retry.businessCode, 'run_failed');
    await assert.rejects(item.send(true), /agent run failed/i);
    assert.deepEqual(f.requests.at(-1), f.requests.at(-2));
  }
  assert.equal(f.requests.length, 6);
});

test('agent_run history gives an operator decision no transport slot', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  const item = await f.trigger();
  for (let i = 0; i < 3; i++) f.replies.push({ status: 429, body: {} });
  f.replies.push({ status: 503, body: {} }, { status: 200, body: { id: f.runId, status: 'initializing' } });
  for (const minute of [0, 1, 3, 7]) assert.equal((await f.sweep(minute)).swept, 1);
  await f.dispatcher().reconcileDelivery(f.accessA, f.model, { notificationId: item.notificationId, outcome: 'rejected' },
    { now: new Date(Date.now() + 8 * 60_000) });
  assert.equal((await item.send(true, 9)).businessCode, 'initializing');
  assert.equal((await f.sweep(10.01)).delivered, 1);
  assert.equal(f.requests.length, 6);
  const history = await f.inbox.listDeliveryAttempts(f.accessA, { notificationId: item.notificationId });
  assert.equal(history.length, 7);
  for (const request of f.requests) assert.deepEqual(request, f.requests[0]);
});

for (const code of ['EHOSTUNREACH', 'ENETUNREACH']) {
  test('agent_run review keeps an uncertain POST after a late ' + code, async t => {
    const f = await agentRuleFixture(t);
    await f.register();
    await f.save();
    const item = await f.trigger();
    // Inject the read failure only after the loopback receiver has the full POST.
    const channel = diagnosticsChannel('http.client.request.start');
    let client: ClientRequest | undefined;
    const capture = (event: unknown) => {
      const { request } = event as { request: ClientRequest };
      if (request.getHeader('idempotency-key') === item.deliveryId) client = request;
    };
    channel.subscribe(capture);
    t.after(() => { channel.unsubscribe(capture); });
    f.replies.push(() => {
      assert.ok(client?.writableFinished);
      client.destroy(Object.assign(new Error('late read failure'), { code }));
    });
    const first = await item.send();
    assert.equal(first.error, 'run_transport_error: ' + code);
    assert.equal(f.requests[0]!.key, item.deliveryId);
    if (code === 'EHOSTUNREACH') await f.change(item.ref.id);
    else f.replies.push({ status: 403, body: { code: 'forbidden' } });
    await f.sweep(1);
    assert.equal(first.deliveryState, 'delivery_unknown');
    assert.equal(f.requests.length, 2);
    assert.deepEqual(f.requests[1], f.requests[0]);
    assert.equal((await item.state()).delivery_state, code === 'EHOSTUNREACH' ? 'delivered' : 'delivery_unknown');
    assert.equal((await f.sweep(30)).swept, 0);
  });
}

test('agent_run review gives initialization its full recovery window after four transport retries', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  const item = await f.trigger();
  for (let i = 0; i < 4; i++) f.replies.push({ status: 429, body: {} });
  for (let i = 0; i < 6; i++) f.replies.push({ status: 200, body: { id: f.runId, status: 'initializing' } });
  f.replies.push({ status: 200, body: { id: f.runId, status: 'failed' } });
  for (const minute of [0, 1, 3, 7, 15, 16, 17, 18, 19, 20, 21]) {
    assert.equal((await f.sweep(minute)).swept, 1, 'minute ' + minute);
  }
  const row = await item.state();
  assert.equal(row.last_business_code, 'run_failed');
  assert.equal(row.attempt_count, 11);
  assert.equal((await f.sweep(60)).swept, 0);
  for (const request of f.requests) assert.deepEqual(request, f.requests[0]);
});

test('agent_run review counts transport backoff separately and keeps an exhausted series closed', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  const item = await f.trigger();
  const initializing = { status: 200, body: { id: f.runId, status: 'initializing' } };
  f.replies.push(initializing, initializing);
  for (let i = 0; i < 5; i++) f.replies.push({ status: 503, body: {} });
  for (const minute of [0, 1, 2, 3, 5, 9, 17]) assert.equal((await f.sweep(minute)).swept, 1, 'minute ' + minute);
  assert.equal((await f.sweep(40)).swept, 0);
  f.replies.push(initializing, initializing);
  assert.equal((await item.send()).businessCode, 'initializing');
  assert.equal((await item.send()).businessCode, 'initializing');
  assert.equal((await f.sweep(60)).swept, 0);
});

test('agent_run review treats a failed TLS handshake as a failure before the POST', async t => {
  const f = await agentRuleFixture(t);
  // A plain HTTP receiver cannot complete the TLS handshake.
  await f.register({ url: f.target.url.replace('http:', 'https:') });
  await f.save();
  const item = await f.trigger();
  const result = await item.send();
  assert.equal(result.deliveryState, 'pending');
  assert.equal(f.requests.length, 0);
  await f.change(item.ref.id);
  assert.equal((await f.sweep(1)).rejected, 1);
  assert.equal((await item.state()).delivery_state, 'rejected');
});

test('agent_run review discards free-form refusal text from results, inbox and history', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  const item = await f.trigger();
  const error = 'private.' + randomUUID();
  f.replies.push({ status: 403, body: { error } });
  const result = await item.send();
  const row = await item.state();
  assert.equal(result.businessCode, 'HTTP_403');
  assert.equal(row.last_error, 'HTTP_403');
  assert.equal(row.last_business_code, 'HTTP_403');
  assert.equal(result.attempt.businessCode, 'HTTP_403');
  assert.equal(result.attempt.error, 'HTTP_403');
  assert.equal(JSON.stringify([result, row]).includes(error), false);
});

test('agent_run review requires a failed run ID and status on the same 200 response', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  const item = await f.trigger();
  f.replies.push({ status: 200, body: { id: f.runId, status: 'initializing' } },
    { status: 429, body: { code: 'run_failed' } });
  await item.send();
  assert.equal((await f.sweep(1)).swept, 1);
  assert.equal((await item.state()).delivery_state, 'delivery_unknown');
  assert.equal((await f.sweep(4)).swept, 1);
  assert.equal((await item.state()).delivery_state, 'delivered');
  assert.equal(f.requests.length, 3);
});

for (const egressType of ['webhook', 'feishu_webhook']) {
  for (const when of ['before reservation', 'at the final check']) {
    test('agent_run review preserves ' + egressType + ' retry results ' + when, async t => {
      const f = await agentRuleFixture(t);
      await f.dispatcher().registerTarget(f.accessA, f.model, { name: f.target.name, url: f.target.url, egressType });
      await f.save({ notify: { ...f.notify, egressType } });
      const item = await f.trigger();
      f.replies.push('disconnect');
      assert.equal((await item.send()).deliveryState, 'delivery_unknown');
      if (when === 'before reservation') {
        await f.change(item.ref.id);
      } else {
        const query = f.rlsDb.query.bind(f.rlsDb);
        let changed = false;
        f.rlsDb.query = (async (sql: string, params?: unknown[], client?: unknown) => {
          const result = await query(sql, params as never, client as never);
          if (!changed && sql.includes('notification_egress_daily_counters') && sql.includes('delivery_count + 1')) {
            changed = true;
            await setGrants(f.adminDb, ownerA.owner, [{ resource: f.model.document.id, permission: 'view_definition' }]);
          }
          return result;
        }) as typeof f.rlsDb.query;
      }
      const retried = await item.send();
      assert.equal(retried.deliveryState, 'rejected');
      const row = await item.state();
      assert.equal(row.delivery_state, 'delivery_unknown');
      assert.equal(row.state, 'dropped');
      assert.equal(f.requests.length, 1);
    });
  }
}

test('agent_run validates a scoped registered target and refuses collapsed or manual notifications', async t => {
  const f = await agentRuleFixture(t);
  const { target, notify, save, register, dispatcher, accessA, model } = f;
  for (const changes of [{ dailyDeliveryLimit: undefined }, { workflow: undefined }, { bearerTokenSecretRef: undefined },
    { workflow: 'draft' }, { url: target.url.replace('workflow-runs', 'sessions') }]) {
    await assert.rejects(register(changes));
  }
  await assert.rejects(save(), /target/i);
  await dispatcher().registerTarget(f.accessB, model, target);
  await assert.rejects(save(), /target/i);
  await dispatcher().registerTarget(accessA, model, { name: target.name, egressType: 'webhook', url: target.url });
  await assert.rejects(save(), /target/i);
  await register({ enabled: false });
  await assert.rejects(save(), /disabled|target/i);
  const registered = await register();
  assert.equal(registered.egressType, 'agent_run');
  assert.equal(registered.idempotentReceiver, true);
  assert.equal((await dispatcher().listTargets(accessA, model))[0]!.workflow, target.workflow);
  for (const extra of [{ dedupKey: 'ticket' }, { collapseWindowSeconds: 10 }, { egressTarget: undefined }]) {
    await assert.rejects(save({ notify: { ...notify, ...extra } }));
  }
  await assert.rejects(f.inbox.emit(accessA, model, notify));
  await save();
  assert.equal(f.requests.length, 0);
});

test('agent_run sends only immutable references and records the remote run in the normal inbox', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  const rule = await f.save();
  const item = await f.trigger();
  await f.automation.scanProcessRules(true);
  assert.equal((await f.sweep()).delivered, 1);
  assert.equal((await f.sweep(5)).swept, 0);
  assert.equal(f.requests.length, 1);
  const request = f.requests[0]!;
  assert.equal(request.auth, true);
  assert.equal(request.url, 'POST /api/workflow-runs');
  assert.equal(request.key, item.deliveryId);
  assert.match(request.key, /^[!-~]{1,200}$/);
  assert.deepEqual(JSON.parse(request.body), {
    workflow_definition_id: f.target.workflow, title: 'Foundry rule ' + rule.id,
    input_payload: { source: 'mdn-foundry', ontology: f.model.document.id, object: item.ref,
      rule: { id: rule.id, revision: rule.revision }, process: { type: 'AlertTicketStatusLog' }, sequence: item.trigger.sequence },
  });
  assert.doesNotMatch(request.body, /Restricted ticket detail|acked|Inbox message only|attempt|release/);
  const inbox = await f.inbox.list(f.accessA, {});
  assert.equal(inbox.items.length, 1);
  assert.equal(inbox.items[0]!.message, f.notify.message);
  assert.equal(inbox.items[0]!.deliveryReceiptId, f.runId);
  assert.equal(inbox.items[0]!.deliveryState, 'delivered');
  assert.equal((await f.inbox.list(f.accessB, {})).items.length, 0);
});

test('agent_run reuses the persisted key and bytes after a timeout, dwell exit and worker restart', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  const item = await f.trigger();
  f.replies.push('timeout', { status: 200, body: { id: f.runId, status: 'initializing' } });
  assert.equal((await item.send()).deliveryState, 'delivery_unknown');
  await f.change(item.ref.id);
  assert.equal((await f.sweep()).swept, 0);
  assert.equal((await f.sweep(2)).swept, 1);
  assert.equal((await item.state()).delivery_receipt_id, f.runId);
  assert.equal((await f.sweep(2)).swept, 0);
  assert.equal((await f.sweep(4)).delivered, 1);
  assert.equal((await f.sweep(20)).swept, 0);
  assert.equal(f.requests.length, 3);
  for (const req of f.requests) assert.deepEqual(req, f.requests[0]);
  assert.equal(f.requests[0]!.key, item.deliveryId);
  const history = await f.inbox.listDeliveryAttempts(f.accessA, { notificationId: item.notificationId });
  assert.equal(history.length, 3);
  assert.deepEqual(history.map(attempt => attempt.receiptId), [null, f.runId, f.runId]);
});

test('agent_run treats a lost attempt as uncertain across restart even before a receipt was persisted', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  const item = await f.trigger();
  // Simulate the worker exiting between the network call and the final transaction.
  const query = f.rlsDb.query.bind(f.rlsDb);
  const mock = t.mock.method(f.rlsDb, 'query', async (text: string, ...args: unknown[]) => {
    if (text.includes('INSERT INTO') && text.includes('.process_notification_delivery_attempts')) throw new Error('fixture interrupted');
    return Reflect.apply(query, f.rlsDb, [text, ...args]);
  });
  await assert.rejects(item.send(), /fixture interrupted/);
  mock.mock.restore();
  assert.equal(f.requests.length, 1);
  await f.change(item.ref.id);
  assert.equal((await f.sweep(5)).delivered, 1);
  assert.equal(f.requests.length, 2);
  assert.deepEqual(f.requests[1], f.requests[0]);
});

test('agent_run closes permanent refusals and never retries a confirmed failed run', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  for (const status of [400, 401, 403, 404, 409]) {
    const item = await f.trigger();
    const code = status === 409 ? 'idempotency_key_reused' : 'run_refused';
    f.replies.push({ status, body: { code, message: 'Do not store this diagnostic' } });
    const result = await item.send();
    assert.equal(result.deliveryState, 'rejected');
    assert.equal(result.businessCode, code);
    assert.doesNotMatch(JSON.stringify(result), /Do not store/);
    assert.equal((await f.sweep(5)).swept, 0);
  }
  const item = await f.trigger();
  f.replies.push({ status: 200, body: { id: f.runId, status: 'initializing' } },
    { status: 200, body: { id: f.runId, status: 'failed', detail: 'Do not store this diagnostic' } });
  await item.send();
  await f.sweep(2);
  const row = await item.state();
  assert.equal(row.delivery_state, 'rejected');
  assert.equal(row.delivery_receipt_id, f.runId);
  assert.equal(row.last_business_code, 'run_failed');
  assert.doesNotMatch(row.last_error, /Do not store/);
  await assert.rejects(item.send(true), /failed|retry/i);
  assert.equal((await f.sweep(15)).swept, 0);
  assert.equal(f.requests.length, 7);
});

test('agent_run retries 429 and server errors with backoff and stops after five attempts', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  const item = await f.trigger();
  f.replies.push(...[429, 502, 503, 500, 504].map(status => ({ status, body: { code: 'busy' } })));
  await item.send();
  for (const minute of [0, 20, 40, 60, 80, 100]) {
    await f.sweep(minute);
    assert.equal(f.requests.length, Math.min(5, minute / 20 + 1));
  }
  assert.equal((await item.state()).attempt_count, 5);
  for (const req of f.requests) assert.deepEqual(req, f.requests[0]);
});

test('agent_run preserves an unknown delivery after a refusal, paused rule or changed destination', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  const rule = await f.save();
  for (const reason of ['refusal', 'destination', 'pause']) {
    const item = await f.trigger();
    f.replies.push('disconnect');
    await item.send();
    const hits = f.requests.length;
    if (reason === 'refusal') f.replies.push({ status: 409, body: { code: 'idempotency_key_reused' } });
    if (reason === 'destination') await f.register({ workflow: randomUUID() });
    if (reason === 'pause') await f.automation.pauseRule(f.accessA, f.model, { id: rule.id });
    await f.sweep(2);
    assert.equal(f.requests.length, hits + Number(reason === 'refusal'));
    assert.equal((await item.state()).delivery_state, 'delivery_unknown');
    assert.equal((await f.sweep(20)).swept, 0);
    if (reason === 'destination') await f.register();
  }
});

test('agent_run checks rule revision, target, dwell and the saved client cap before the first POST', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  const rule = await f.save();
  const exited = await f.trigger();
  await f.change(exited.ref.id);
  assert.equal((await exited.send()).deliveryState, 'rejected');
  const disabled = await f.trigger();
  await f.register({ enabled: false });
  assert.match((await disabled.send()).error ?? '', /disabled/);
  await f.register();
  const capped = await f.trigger();
  await f.adminDb.query(`INSERT INTO ${f.schema}.client_clearances VALUES ($1,$2)`, [f.clientId, { sensitivity: 'INTERNAL', compartments: [] }]);
  assert.equal((await capped.send()).deliveryState, 'rejected');
  await f.adminDb.query(`DELETE FROM ${f.schema}.client_clearances WHERE client_id=$1`, [f.clientId]);
  const previous = await f.trigger();
  await f.save({ id: rule.id, revision: rule.revision });
  assert.equal((await previous.send()).deliveryState, 'rejected');
  assert.equal(f.requests.length, 0);
});

test('agent_run charges the target daily limit across worker restarts', async t => {
  const f = await agentRuleFixture(t, 1);
  await f.register();
  await f.save();
  await f.trigger();
  assert.equal((await f.sweep()).delivered, 1);
  const limited = await f.trigger();
  assert.equal((await f.sweep()).capExceeded, 1);
  assert.equal((await limited.state()).delivery_state, 'rejected');
  assert.equal(f.requests.length, 1);
});

test('agent_run receipt parsing requires a run ID and status and never copies response bodies', () => {
  const id = randomUUID();
  const parse = (statusCode: number, data: unknown) => evaluateEgressReceipt('agent_run',
    { statusCode, body: Buffer.from(JSON.stringify(data)), headers: {} }, { attemptId: randomUUID() });
  for (const status of ['queued', 'running', 'completed']) {
    const receipt = parse(200, { id, status });
    assert.equal(receipt.resultingState, 'delivered');
    assert.equal(receipt.receiptId, id);
  }
  assert.equal(parse(200, { id, status: 'initializing' }).resultingState, 'delivery_unknown');
  assert.equal(parse(200, { id, status: 'failed' }).businessCode, 'run_failed');
  for (const data of [{ id }, { status: 'running' }, { ok: true }, { id: 'untrusted value', status: 'running' }]) {
    assert.equal(parse(200, data).resultingState, 'delivery_unknown');
  }
  const refused = parse(403, { error: { code: 'run_refused' }, detail: 'Private request context' });
  assert.equal(refused.businessCode, 'HTTP_403');
  assert.doesNotMatch(JSON.stringify(refused), /Private request context/);
});

for (const mode of ['online', 'maintenance'] as const) {
  test('agent_run upgrades the previous webhook-only target constraint in ' + mode + ' mode', async t => {
    const f = await agentRuleFixture(t);
    const s = f.adminDb.schema;
    await f.adminDb.query(`ALTER TABLE ${s}.notification_egress_targets
      DROP CONSTRAINT notification_egress_targets_egress_type_check,
      DROP COLUMN IF EXISTS workflow,
      ADD CHECK (egress_type IN ('webhook','feishu_webhook'));
      ALTER TABLE ${s}.process_notifications DROP COLUMN IF EXISTS agent_binding;
      ALTER TABLE ${s}.process_notification_delivery_attempts DROP COLUMN IF EXISTS operator_reconciliation;
      DELETE FROM ${s}.schema_migrations WHERE id='0.20.3-agent-run-egress'`);
    await upgradePublicationStorage(f.adminDb, { mode });
    await upgradePublicationStorage(f.adminDb, { mode });
    await assertOwnerIsolation(f.rlsDb);
    await f.adminDb.query(`SELECT agent_binding FROM ${s}.process_notifications LIMIT 0`);
    await f.adminDb.query(`SELECT operator_reconciliation FROM ${s}.process_notification_delivery_attempts LIMIT 0`);
    await f.register();
    assert.equal((await f.dispatcher().listTargets(f.accessA, f.model))[0]!.workflow, f.target.workflow);
  });
}

test('agent_run contract maps the workflow-runs answer table without exposing a response body', () => {
  const id = randomUUID();
  for (const [statusCode, value, state, code, receipt, retry] of [
    [200, { id, status: 'running' }, 'delivered', null, id, false],
    [200, { id, status: 'initializing' }, 'delivery_unknown', 'initializing', id, true],
    [200, { id, status: 'failed' }, 'rejected', 'run_failed', id, false],
    [400, { code: 'invalid_input' }, 'rejected', 'invalid_input', null, false],
    [401, { code: 'unauthorized' }, 'rejected', 'unauthorized', null, false],
    [403, { code: 'forbidden' }, 'rejected', 'forbidden', null, false],
    [404, { code: 'not_found' }, 'rejected', 'not_found', null, false],
    [409, { code: 'idempotency_key_reused' }, 'rejected', 'idempotency_key_reused', null, false],
    [429, {}, 'pending', 'HTTP_429', null, true],
    [503, {}, 'delivery_unknown', 'HTTP_503', null, true],
  ] as const) {
    const parsed = evaluateEgressReceipt('agent_run', { statusCode, headers: {},
      body: Buffer.from(JSON.stringify({ ...value, detail: 'Untrusted diagnostic' })) }, { attemptId: randomUUID() });
    assert.deepEqual([parsed.resultingState, parsed.businessCode, parsed.receiptId, parsed.retry], [state, code, receipt, retry]);
    assert.doesNotMatch(JSON.stringify(parsed), /Untrusted diagnostic/);
  }
});

test('agent_run polls long enough for the receiver to settle a five-minute initialization', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  const item = await f.trigger();
  for (let i = 0; i < 6; i++) f.replies.push({ status: 200, body: { id: f.runId, status: 'initializing' } });
  f.replies.push({ status: 200, body: { id: f.runId, status: 'failed' } });
  await item.send();
  for (let minute = 1; minute <= 6; minute++) assert.equal((await f.sweep(minute)).swept, 1);
  assert.equal((await item.state()).last_business_code, 'run_failed');
  assert.equal((await f.sweep(30)).swept, 0);
  for (const req of f.requests) assert.deepEqual(req, f.requests[0]);
});

test('agent_run observes a lower target limit even if it changes during credential lookup', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  await (await f.trigger()).send();
  const item = await f.trigger();
  const updating = new NotificationEgressDispatcher(f.rlsDb, {
    allowLocalHttp: true, allowedSecretRefs: ['run-starter'],
    secrets: { get: async () => { await f.register({ dailyDeliveryLimit: 1 }); return randomUUID(); } },
  });
  const result = await updating.deliverNotification(f.accessA, f.model, { notificationId: item.notificationId });
  assert.equal(result.deliveryState, 'rejected');
  assert.match(result.error ?? '', /limit/i);
  assert.equal(f.requests.length, 1);
});

test('agent_run stops when the registered target is removed and refuses an ordinary manual emission', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  const rule = await f.save();
  await f.inbox.emit(f.accessA, f.model, { message: 'Local only', egressTarget: f.target.name });
  assert.equal((await f.sweep()).rejected, 1);
  await f.dispatcher().deleteTarget(f.accessA, f.model, { name: f.target.name });
  await f.automation.scanProcessRules(true);
  const result = (await f.adminDb.query(`SELECT enabled,error FROM ${f.schema}.object_rules WHERE id=$1`, [rule.id])).rows[0]!;
  assert.equal(result.enabled, false);
  assert.match(result.error, /target/i);
  assert.equal(f.requests.length, 0);
});

test('agent_run operator retries refused connections with the original key after the worker limit', async t => {
  const f = await agentRuleFixture(t);
  const server = createServer((req, res) => {
    assert.equal(req.headers['idempotency-key'], item.deliveryId);
    res.end(JSON.stringify({ id: f.runId, status: 'running' }));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const { port } = server.address() as AddressInfo;
  server.close();
  await once(server, 'close');
  await f.register({ url: 'http://127.0.0.1:' + port + '/api/workflow-runs' });
  await f.save();
  const item = await f.trigger();
  const refused = await item.send();
  assert.equal(refused.deliveryState, 'pending');
  assert.equal((await f.sweep()).swept, 0);
  for (const minute of [2, 5, 10, 20]) assert.equal((await f.sweep(minute)).swept, 1);
  const exhausted = await item.state();
  assert.equal(exhausted.attempt_count, 5);
  assert.equal(exhausted.delivery_state, 'rejected');
  await assert.rejects(item.send(), /allowRetryRejected/);
  assert.equal((await item.send(true)).deliveryState, 'rejected');
  assert.equal((await f.sweep(50)).swept, 0);
  server.listen(port, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => { server.close(); });
  assert.equal((await item.send(true)).deliveryState, 'delivered');
  assert.equal((await item.state()).delivery_receipt_id, f.runId);
  assert.equal(refused.error, 'run_transport_error: ECONNREFUSED');
});

test('agent_run preserves uncertainty and stops retries after the author client loses access', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  const item = await f.trigger();
  f.replies.push('disconnect');
  await item.send();
  await f.adminDb.query(`INSERT INTO ${f.schema}.client_clearances VALUES ($1,$2)`, [f.clientId, { sensitivity: 'INTERNAL', compartments: [] }]);
  await f.sweep(2);
  assert.equal((await item.state()).delivery_state, 'delivery_unknown');
  assert.equal((await f.sweep(60)).swept, 0);
  assert.equal(f.requests.length, 1);
});

test('agent_run keeps a terminal unknown refusal closed for explicit sweeps too', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  const item = await f.trigger();
  f.replies.push('disconnect', { status: 409, body: { code: 'idempotency_key_reused' } });
  await item.send();
  await f.sweep(2);
  const now = new Date(Date.now() + 20 * 60_000);
  assert.equal((await f.dispatcher().sweepPendingDeliveriesForWorker(f.metadata, { now, includeUnknown: true })).swept, 0);
  assert.equal((await f.dispatcher().sweepPendingDeliveries(f.accessA, f.model, { includeUnknown: true }, { now })).swept, 0);
  assert.equal((await item.state()).delivery_state, 'delivery_unknown');
  assert.equal(f.requests.length, 2);
});

test('agent_run records a missing starter credential without sending or retrying forever', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  const item = await f.trigger();
  const worker = new NotificationEgressDispatcher(f.rlsDb, {
    allowLocalHttp: true, allowedSecretRefs: ['run-starter'],
    secrets: { get: async () => { throw new Error('Private credential diagnostic'); } },
  });
  assert.equal((await worker.sweepPendingDeliveriesForWorker(f.metadata)).rejected, 1);
  assert.equal((await f.sweep(5)).swept, 0);
  const row = await item.state();
  assert.match(row.last_error, /credential/i);
  assert.doesNotMatch(row.last_error, /Private/);
  assert.equal(f.requests.length, 0);
});

test('agent_run operator recovers a run after the automatic 503 limit without restarting the schedule', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  const item = await f.trigger();
  for (let i = 0; i < 5; i++) f.replies.push({ status: 503, body: {} });
  await item.send();
  for (const minute of [2, 5, 10, 20]) assert.equal((await f.sweep(minute)).swept, 1);
  assert.equal((await item.state()).delivery_state, 'delivery_unknown');
  assert.equal((await f.sweep(90)).swept, 0);
  const now = new Date(Date.now() + 90 * 60_000);
  assert.equal((await f.dispatcher().sweepPendingDeliveries(f.accessA, f.model, { includeUnknown: true }, { now })).swept, 0);
  const recovered = await item.send();
  assert.equal(recovered.deliveryState, 'delivered');
  assert.equal(recovered.receiptId, f.runId);
  assert.equal(f.requests.length, 6);
  for (const request of f.requests) assert.deepEqual(request, f.requests[0]);
});

test('agent_run operator may retry during backoff or after reconciliation without bypassing authorization', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  await f.save();
  const item = await f.trigger();
  f.replies.push('timeout', 'disconnect');
  const first = await item.send();
  assert.equal(first.error, 'run_transport_error: TIMEOUT');
  assert.equal((await f.sweep()).swept, 0);
  assert.equal((await item.send()).deliveryState, 'delivery_unknown');
  await f.dispatcher().reconcileDelivery(f.accessA, f.model, { notificationId: item.notificationId, outcome: 'rejected' });
  await assert.rejects(item.send(), /allowRetryRejected/);
  await f.register({ enabled: false });
  assert.equal((await item.send(true)).deliveryState, 'rejected');
  assert.equal(f.requests.length, 2);
  await f.register();
  assert.equal((await item.send(true)).deliveryState, 'delivered');
  assert.equal(f.requests.length, 3);
  for (const request of f.requests) assert.deepEqual(request, f.requests[0]);
});

test('agent_run operator can disable a rule after target removal without re-enabling it', async t => {
  const f = await agentRuleFixture(t);
  await f.register();
  const rule = await f.save();
  await f.dispatcher().deleteTarget(f.accessA, f.model, { name: f.target.name });
  const disabled = await f.save({ id: rule.id, revision: rule.revision, enabled: false });
  assert.equal(disabled.enabled, false);
  await assert.rejects(f.save({ id: rule.id, revision: disabled.revision }), /target/i);
});

test('agent_run operator gets fixed transport codes and a terminal explanation for a denied address', async t => {
  const f = await agentRuleFixture(t);
  const url = new URL(f.target.url);
  url.hostname = 'localhost';
  await f.register({ url: url.href });
  await f.save();
  let mode = 'blocked';
  const dispatcher = new NotificationEgressDispatcher(f.rlsDb, {
    allowLocalHttp: true, allowedSecretRefs: ['run-starter'],
    secrets: { get: async () => randomUUID() },
    dnsLookup: async () => {
      if (mode === 'allowed') return [{ address: '127.0.0.1', family: 4 }];
      if (mode === 'blocked') return [{ address: '10.0.0.2', family: 4 }];
      throw Object.assign(new Error('Private diagnostic'), { code: mode });
    },
  });
  const send = (notificationId: string) => dispatcher.deliverNotification(f.accessA, f.model, { notificationId });
  const blocked = await f.trigger();
  const stopped = await send(blocked.notificationId);
  assert.equal(stopped.deliveryState, 'rejected');
  assert.match(stopped.error ?? '', /address.*(denied|not allowed|refused)/i);
  assert.equal((await f.sweep(20)).swept, 0);
  const lost = await f.trigger();
  mode = 'allowed';
  f.replies.push('disconnect');
  assert.equal((await send(lost.notificationId)).deliveryState, 'delivery_unknown');
  mode = 'blocked';
  assert.equal((await send(lost.notificationId)).deliveryState, 'delivery_unknown');
  assert.equal((await f.sweep(20)).swept, 0);
  assert.equal(f.requests.length, 1);
  for (const [code, expected] of [['ENOTFOUND', 'ENOTFOUND'], ['CERT_HAS_EXPIRED', 'CERT_HAS_EXPIRED'],
    ['unsafe-detail', 'UNKNOWN']] as const) {
    mode = code;
    const result = await send((await f.trigger()).notificationId);
    assert.equal(result.error, 'run_transport_error: ' + expected);
    assert.doesNotMatch(JSON.stringify(result), /Private diagnostic|unsafe-detail/);
  }
});

const privateRunAddress = '10.23.4.5';
const privateAddress = { address: privateRunAddress, family: 4 };
const runPath = '/api/workflow-runs';

test('agent_run network can disable an unchanged registration while DNS is unavailable', async t => {
  const f = await agentRuleFixture(t);
  const url = new URL(f.target.url);
  url.hostname = 'localhost';
  const env = { FOUNDRY_AGENTS_API_URL: url.origin };
  let offline = false;
  const dispatcher = f.network(env, async () => {
    if (offline) throw new Error('Resolver unavailable');
    return [{ address: '127.0.0.1', family: 4 }];
  });
  const target = { ...f.target, url: url.href };
  const register = (change = {}) => dispatcher.registerTarget(f.accessA, f.model, { ...target, ...change });
  await register();
  await f.save();
  const item = await f.trigger();
  offline = true;
  await assert.rejects(register({ enabled: false, name: 'another' }), /address lookup failed/);
  await assert.rejects(register({ enabled: false, workflow: randomUUID() }), /address lookup failed/);
  assert.equal((await register({ enabled: false })).enabled, false);
  await assert.rejects(register(), /address lookup failed/);
  await assert.rejects(f.network({}).registerTarget(f.accessA, f.model, target), /FOUNDRY_AGENTS_API_URL/);
  offline = false;
  assert.equal((await dispatcher.sweepPendingDeliveriesForWorker(f.metadata)).rejected, 1);
  assert.match((await item.state()).last_error, /disabled/);
  assert.equal(f.requests.length, 0);
  assert.equal((await register()).enabled, true);
  const disabled = await f.network({}).registerTarget(f.accessA, f.model, { ...target, enabled: false });
  assert.equal(disabled.enabled, false);
});

test('agent_run network keeps public DNS64 answers outside the bridge origin', async t => {
  const f = await agentRuleFixture(t);
  const url = 'https://' + randomUUID() + '.invalid' + runPath;
  const publicDns64 = { family: 6, address: '64:ff9b::5db8:d822' };
  for (const env of [{}, { FOUNDRY_AGENTS_API_URL: 'https://' + privateRunAddress }]) {
    const lookup = async () => [publicDns64];
    const target = await f.network(env, lookup).registerTarget(f.accessA, f.model, { ...f.target, url });
    assert.equal(target.url, url);
    const route = agentRunRoute(url, env, false);
    assert.deepEqual(await resolveAgentRunAddresses(route, lookup), [publicDns64]);
    for (const address of ['64:ff9b::a00:1', '64:ff9b::a9fe:a9fe', '64:ff9b::c000:c0', '192.0.0.192']) {
      const denied = { family: address.includes(':') ? 6 : 4, address };
      await assert.rejects(resolveAgentRunAddresses(route, async () => [publicDns64, denied]), /FOUNDRY_AGENTS_API_URL/);
      assert.throws(() => agentRunRoute('https://' + (denied.family === 6 ? '[' + address + ']' : address) + runPath,
        env, false), /FOUNDRY_AGENTS_API_URL/);
    }
  }
  assert.equal(f.requests.length, 0);
});

test('agent_run network preserves the absolute DNS name for registration and send', async t => {
  const f = await agentRuleFixture(t);
  const host = randomUUID() + '.invalid.';
  const queries: string[] = [];
  const dispatcher = f.network({}, async hostname => {
    queries.push(hostname);
    if (queries.length > 1) throw Object.assign(new Error('Unavailable'), { code: 'ENOTFOUND' });
    return [{ address: '93.184.216.34', family: 4 }];
  });
  await dispatcher.registerTarget(f.accessA, f.model, { ...f.target, url: 'https://' + host + runPath });
  await f.save();
  const item = await f.trigger();
  const result = await dispatcher.deliverNotification(f.accessA, f.model, { notificationId: item.notificationId });
  assert.equal(result.error, 'run_transport_error: ENOTFOUND');
  assert.deepEqual(queries, [host, host]);
  assert.equal(f.requests.length, 0);
});

test('agent_run network grants private IP access only to the configured origin and route', async t => {
  const f = await agentRuleFixture(t);
  const origin = 'https://' + privateRunAddress;
  const config = { FOUNDRY_AGENTS_API_URL: origin + ':443/bridge', FOUNDRY_AGENTS_ALLOWED_CIDRS: '10.23.0.0/16' };
  const register = (env: NodeJS.ProcessEnv, url = origin + runPath) =>
    f.network(env).registerTarget(f.accessA, f.model, { ...f.target, url });

  assert.equal((await register(config)).egressType, 'agent_run');
  await assert.rejects(register({}), /FOUNDRY_AGENTS_API_URL/);
  await assert.rejects(register({ FOUNDRY_AGENTS_API_URL: origin }), /FOUNDRY_AGENTS_ALLOWED_CIDRS/);
  await assert.rejects(register(config, origin + ':8443' + runPath), /FOUNDRY_AGENTS_API_URL/);
  await assert.rejects(register({ ...config, FOUNDRY_AGENTS_ALLOW_PRIVATE_HTTP: 'true' },
    'http://' + privateRunAddress + ':443' + runPath), /FOUNDRY_AGENTS_API_URL/);
  for (const path of ['/api/sessions', runPath + '?x=1', runPath + '#section']) {
    await assert.rejects(register(config, origin + path), /workflow-runs/);
  }
  const httpOrigin = 'http://' + privateRunAddress + ':7000';
  const httpConfig = { ...config, FOUNDRY_AGENTS_API_URL: httpOrigin };
  await assert.rejects(register(httpConfig, httpOrigin + runPath), /FOUNDRY_AGENTS_ALLOW_PRIVATE_HTTP/);
  assert.equal((await register({ ...httpConfig, FOUNDRY_AGENTS_ALLOW_PRIVATE_HTTP: 'true' }, httpOrigin + runPath)).url,
    httpOrigin + runPath);
  for (const egressType of ['webhook', 'feishu_webhook']) {
    await assert.rejects(f.network(config).registerTarget(f.accessA, f.model,
      { name: 'ordinary', egressType, url: origin + runPath }), /private|loopback/i);
  }
});

test('agent_run network checks every address at registration and never extends the grant to aliases', async t => {
  const f = await agentRuleFixture(t);
  const host = randomUUID() + '.invalid';
  const origin = 'https://' + host;
  const env = { FOUNDRY_AGENTS_API_URL: 'https://' + host.toUpperCase() + ':443', FOUNDRY_AGENTS_ALLOWED_HOSTS: host };
  const register = (addresses: typeof privateAddress[], url = origin + runPath, config: NodeJS.ProcessEnv = env) =>
    f.network(config, async () => addresses).registerTarget(f.accessA, f.model, { ...f.target, url });

  assert.equal((await register([privateAddress])).url, origin + runPath);
  await assert.rejects(register([privateAddress], origin + ':8443' + runPath), /FOUNDRY_AGENTS_API_URL/);
  await assert.rejects(register([privateAddress], 'https://' + randomUUID() + '.invalid' + runPath), /FOUNDRY_AGENTS_API_URL/);
  await assert.rejects(register([privateAddress], origin + runPath, {}), /FOUNDRY_AGENTS_API_URL/);
  await assert.rejects(register([privateAddress], origin + runPath, { FOUNDRY_AGENTS_API_URL: origin }), /FOUNDRY_AGENTS_ALLOWED_HOSTS/);
  const cidr = { ...env, FOUNDRY_AGENTS_ALLOWED_CIDRS: '10.23.0.0/16' };
  await assert.rejects(register([privateAddress, { family: 4, address: '10.24.4.5' }], origin + runPath, cidr), /address/i);
  for (const address of ['169.254.169.254', '100.100.100.200', '127.0.0.1', 'fe80::1', 'fd00:ec2::254']) {
    await assert.rejects(register([privateAddress, { address, family: address.includes(':') ? 6 : 4 }], origin + runPath,
      { ...env, FOUNDRY_AGENTS_ALLOWED_CIDRS: '0.0.0.0/0,::/0' }), /address/i);
  }
  const publicUrl = 'https://' + randomUUID() + '.invalid' + runPath;
  assert.equal((await register([{ family: 4, address: '93.184.216.34' }], publicUrl)).url, publicUrl);
});

test('agent_run network rechecks the worker policy and DNS after registration', async t => {
  const f = await agentRuleFixture(t);
  const host = randomUUID() + '.invalid';
  const origin = 'https://' + host;
  const env = { FOUNDRY_AGENTS_API_URL: origin, FOUNDRY_AGENTS_ALLOWED_HOSTS: host };
  await f.network(env).registerTarget(f.accessA, f.model, { ...f.target, url: origin + runPath });
  await f.save();
  const first = await f.trigger();
  const stopped = await f.network({ FOUNDRY_AGENTS_API_URL: origin }).deliverNotification(f.accessA, f.model,
    { notificationId: first.notificationId });
  assert.equal(stopped.deliveryState, 'rejected');
  assert.match(stopped.error ?? '', /address denied.*FOUNDRY_AGENTS_ALLOWED_HOSTS/i);
  const second = await f.trigger();
  const changed = f.network(env, async () => [privateAddress, { address: '169.254.169.254', family: 4 }]);
  assert.equal((await changed.sweepPendingDeliveriesForWorker(f.metadata)).rejected, 1);
  assert.match((await second.state()).last_error, /address denied/i);
  assert.equal((await f.sweep(60)).swept, 0);
  assert.equal(f.requests.length, 0);
});

test('agent_run network pins the checked loopback address, isolates credentials and stops a revoked retry', async t => {
  const f = await agentRuleFixture(t);
  const url = new URL(f.target.url);
  url.hostname = 'localhost';
  const env = { FOUNDRY_AGENTS_API_URL: url.origin + '/', FOUNDRY_AGENTS_API_TOKEN: f.bridgeToken };
  let lookups = 0;
  // Registration and delivery may see different permitted addresses. Only the send's
  // checked answer can reach this IPv4 receiver. A second socket lookup would fail.
  const dns = async () => {
    if (++lookups === 1) return [{ address: '::1', family: 6 }];
    return [{ address: lookups === 2 ? '127.0.0.1' : '169.254.169.254', family: 4 }];
  };
  await f.network(env, dns).registerTarget(f.accessA, f.model, { ...f.target, url: url.href });
  assert.equal(lookups, 1);
  await f.save();
  const item = await f.trigger();
  f.replies.push('disconnect');
  assert.equal((await f.network(env, dns).sweepPendingDeliveriesForWorker(f.metadata)).deliveryUnknown, 1);
  assert.equal(lookups, 2);
  assert.equal(f.requests.length, 1);
  assert.equal(f.requests[0]!.auth, true);
  assert.equal(f.requests[0]!.key, item.deliveryId);
  const later = new Date(Date.now() + 120_000);
  assert.equal((await f.network({}).sweepPendingDeliveriesForWorker(f.metadata, { now: later })).swept, 1);
  const row = await item.state();
  assert.equal(row.delivery_state, 'delivery_unknown');
  assert.match(row.last_error, /address denied.*FOUNDRY_AGENTS_API_URL/i);
  assert.equal((await f.sweep(60)).swept, 0);
  assert.equal(f.requests.length, 1);
});
