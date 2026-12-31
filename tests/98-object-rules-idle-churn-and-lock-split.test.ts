import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { z } from 'zod';
import { setTimeout as delay } from 'node:timers/promises';
import { dispatchAutomation } from '../apps/indexer/dispatch.js';
import { Conflict } from '../packages/core/identity.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Actions } from '../packages/runtime/actions.js';
import { initializeActionUndo } from '../packages/runtime/action-journal.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation, initializeAutomation } from '../packages/runtime/automation.js';
import { latestCommit } from '../packages/runtime/change-feed.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { initializeEffects } from '../packages/runtime/effects.js';
import { Functions, withScenarioEvaluation, type FunctionHandler } from '../packages/runtime/functions.js';
import { InboundListeners } from '../packages/runtime/inbound-listeners.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { ObservationInterests } from '../packages/runtime/observation-interests.js';
import { ProcessNotifications, queueNotification } from '../packages/runtime/process-notifications.js';
import { decodeWorkerPrincipal } from '../packages/runtime/stored-principal.js';
import { MachineryReviews } from '../packages/runtime/machinery-reviews.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { ScenarioEvaluations, initializeScenarioEvaluations, trialScenariosSchema } from '../packages/runtime/scenario-evaluation.js';
import { initializeScenarioLifecycle } from '../packages/runtime/scenarios.js';
import { objectPolicySchema } from '../packages/runtime/security.js';
import { fixture, principal } from './platform-fixture.js';

function buildProcessDocument(base: OntologyDocument, version = '1'): OntologyDocument {
  const doc = structuredClone(base);
  doc.version = version;
  const record = doc.objectTypes.find(t => t.apiName === 'TestRecord')!;
  record.properties.status = {
    description: 'Lifecycle status',
    schema: { type: 'string', enum: ['draft', 'active', 'closed'] },
    required: false,
  };
  doc.actionTypes.push({
    apiName: 'CopyRecord',
    description: 'Copy a record into a new TestRecord',
    parameters: {
      type: 'object',
      properties: { id: { type: 'string' }, name: { type: 'string' } },
      required: ['id', 'name'],
      additionalProperties: false,
    },
    objectParameters: {},
    submissionCriteria: [],
    rules: [{
      op: 'createObject',
      object: { type: 'TestRecord', id: { parameter: 'id' } },
      properties: { id: { parameter: 'id' }, name: { parameter: 'name' }, status: { literal: 'draft' } },
    }],
    result: { type: 'TestRecord', id: { parameter: 'id' } },
  });
  addProcessLogs(doc, [{ type: 'TestRecord', property: 'status' }]);
  return doc;
}

function buildRelatedProcessDocument(base: OntologyDocument, version = '1'): OntologyDocument {
  const doc = buildProcessDocument(base, version);
  doc.objectTypes.push({
    apiName: 'RelatedItem',
    displayName: 'Related Item',
    description: 'Related target object for process rules and policy isolation tests',
    primaryKey: 'id',
    titleProperty: 'label',
    properties: {
      id: { description: 'ID', schema: { type: 'string' }, required: true },
      label: { description: 'Label', schema: { type: 'string' }, required: true },
    },
    interfaces: {},
  });
  doc.linkTypes.push({
    apiName: 'RecordRelated',
    description: 'Links TestRecord to RelatedItem',
    from: { type: 'TestRecord', name: 'relatedItems', cardinality: 'many' },
    to: { type: 'RelatedItem', name: 'records', cardinality: 'many' },
  });
  doc.actionTypes.push({
    apiName: 'TagRelated',
    description: 'Internal related-object action for direct-effect process rules',
    parameters: {
      type: 'object',
      properties: {
        source: { type: 'object', properties: { type: { const: 'TestRecord' }, id: { type: 'string' } }, required: ['type', 'id'] },
        transition: { type: 'object', properties: { type: { const: 'TestRecordStatusLog' }, id: { type: 'string' } }, required: ['type', 'id'] },
        target: { type: 'object', properties: { type: { const: 'RelatedItem' }, id: { type: 'string' } }, required: ['type', 'id'] },
      },
      required: ['source', 'transition', 'target'],
      additionalProperties: false,
    },
    objectParameters: { source: 'TestRecord', transition: 'TestRecordStatusLog', target: 'RelatedItem' },
    submissionCriteria: [],
    rules: [{
      op: 'editObject',
      object: { parameter: 'target' },
      expectedRevision: { literal: 1 },
      properties: { label: { literal: 'tagged' } },
    }],
    result: { type: 'RelatedItem', id: { parameter: 'target', path: ['id'] } },
  });
  return doc;
}

async function openRlsRoleDatabase(adminDb: Database) {
  const rlsRole = 'eigos_rls_98_' + randomUUID().replaceAll('-', '').slice(0, 12);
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

async function setupProcessFixture(build = buildProcessDocument) {
  const f = await fixture();
  await initializeActionUndo(f.db);
  await initializeScenarioLifecycle(f.db);
  await initializeAutomation(f.db);
  await initializeEffects(f.db);
  const doc = build(f.model.document, '1');
  const model = await f.metadata.publish(doc, f.capabilities, f.publisher);
  await setGrants(f.db, principal.owner, businessGrants(model));
  const access = await Access.load(f.db, principal);
  const objects = new Objects(f.db, model, access);
  const actions = new Actions(f.db, f.capabilities.functions);
  const automation = new Automation(f.db, f.metadata, actions);
  const machinery = new MachineryReviews(f.db, f.metadata);
  const workflow = await automation.workflow(access, model, {
    name: 'Copy record',
    steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'Copied' } } }],
  });
  return { ...f, doc, model, access, objects, actions, automation, machinery, workflow };
}

test('bulk indexing coalesces only offsets from the same client', async t => {
  const { db, metadata, model, close } = await fixture();
  t.after(close);
  await setGrants(db, principal.owner, [
    ...businessGrants(model),
    { resource: 'PlatformFixture/datasource/TestInventory', permission: 'ingest_source' },
  ]);
  const indexing = new Indexing(db, metadata);
  const observedAt = new Date().toISOString();
  for (const [i, clientId] of ['first', 'second', 'second'].entries()) {
    const access = await Access.load(db, { ...principal, clientId });
    await indexing.submitNext(access, model, {
      source: 'TestInventory', stream: 'same', observedAt, mode: 'batch', rows: [{ id: String(i), name: 'sample' }],
    }, { bulkBatch: true, provenance: 'same' });
  }
  const states = async () => (await db.query(`SELECT state FROM ${db.schema}.index_transactions ORDER BY offset_value`))
    .rows.map(row => row.state);
  await indexing.runOne();
  assert.deepEqual(await states(), ['applied', 'pending', 'pending']);
  await indexing.runOne();
  assert.deepEqual(await states(), ['applied', 'applied', 'applied']);
});

test('previous workers can parse stored scopes for client-bound work', async t => {
  const f = await setupProcessFixture();
  t.after(f.close);
  const { db, model, metadata } = f;
  const actor = { ...principal, clientId: 'catalogue-reader' };
  await setGrants(db, actor.owner, [
    ...businessGrants(model),
    { resource: 'PlatformFixture/datasource/TestInventory', permission: 'ingest_source' },
    { resource: 'PlatformFixture/listener/TestInventory', permission: 'ingest_listener' },
  ]);
  const access = await Access.load(db, actor);
  const indexing = new Indexing(db, metadata);
  const batch = {
    source: 'TestInventory', stream: 'incoming', observedAt: new Date().toISOString(),
    mode: 'stream', rows: [{ id: 'one', name: 'sample' }],
  };
  await indexing.submit(access, model, { ...batch, offset: 1 });
  await indexing.submitNext(access, model, batch);
  const deadline = new Date(Date.now() + 3_600_000).toISOString();
  await new InboundListeners(db, metadata, f.capabilities.functions).create(access, model, {
    datasource: batch.source, stream: 'listener', authKind: 'bearer_token',
    rateLimit: { perMinute: 60, burst: 10 }, expiresAt: deadline,
  });
  const object = { type: 'TestRecord', id: 'watched' };
  await f.objects.create(object, { id: object.id, name: 'sample', status: 'active' });
  await new ObservationInterests(db, metadata).start(access, model, {
    requestId: 'watch', object, deadline,
    phases: [{ name: 'wait-close', process: 'TestRecordStatusLog', wait: { maxSilenceSeconds: 600 }, complete: ['closed'] }],
  });
  await new ProcessNotifications(db, metadata).emit(access, model, { message: 'sample', object });
  const review = await f.machinery.save(access, model, {
    revision: 0, name: 'Status review', type: 'TestRecordStatusLog', periodDays: 7,
    durationClock: 'recordedAt', minCases: 1, enabled: true,
  });

  for (const table of ['index_transactions', 'inbound_listeners', 'observation_interests', 'process_notifications', 'object_rules']) {
    await t.test(table, async () => {
      const { rows } = await db.query(`SELECT * FROM ${db.schema}.${table}`);
      assert.equal(rows.length, table === 'index_transactions' ? 2 : 1);
      for (const row of rows) {
        // Previous workers parse an array of strings or spread it into a fresh Access.
        assert.deepEqual(z.array(z.string()).parse(row.scopes), actor.scopes);
        assert.equal(row.client_id, actor.clientId);
        assert.equal(row.member_access, null);
        assert.deepEqual(decodeWorkerPrincipal(row.owner, row), actor);
      }
    });
  }
  const ruleId = randomUUID();
  const member = { ...actor, memberAccess: true as const };
  await db.transaction(client => queueNotification(db, client, {
    ...member, ontology: model.document.id, ruleId, requestId: 'member', object,
    trigger: { ruleId, revision: 1, sequence: '1', process: { type: 'TestRecordStatusLog', to: 'closed' } },
    message: 'sample', availableAt: new Date(),
  }));
  const queued = (await db.query(`SELECT * FROM ${db.schema}.process_notifications WHERE rule_id=$1`, [ruleId])).rows[0]!;
  assert.deepEqual(z.array(z.string()).parse(queued.scopes), member.scopes);
  assert.deepEqual(decodeWorkerPrincipal(queued.owner, queued), member);

  await f.machinery.save(f.access, model, { ...review, enabled: false });
  const updated = (await db.query(`SELECT * FROM ${db.schema}.object_rules WHERE id=$1`, [review.id])).rows[0]!;
  assert.deepEqual(updated.scopes, principal.scopes);
  assert.equal(updated.client_id, null);
});

function instrumentObjectRuleUpdates(db: Database) {
  const originalQuery = db.query.bind(db);
  let updates = 0;
  let rowLocks = 0;
  db.query = (async (text: string, values?: unknown[], client?: any) => {
    if (typeof text === 'string' && /\bobject_rules\b/i.test(text)) {
      if (/^\s*UPDATE\b/i.test(text)) updates++;
      if (/\bFOR\s+UPDATE\b/i.test(text)) rowLocks++;
    }
    return originalQuery(text, values, client);
  }) as typeof db.query;
  return {
    count: () => updates,
    rowLocks: () => rowLocks,
    reset: () => { updates = 0; rowLocks = 0; },
    restore: () => { db.query = originalQuery; },
  };
}

test('1. Zero idle UPDATE object_rules over 20 idle polls + coalesced single UPDATE on active scans', async () => {
  const f = await setupProcessFixture();
  const prevHeartbeat = process.env.FOUNDRY_RULE_IDLE_HEARTBEAT_SECONDS;
  try {
    await f.objects.create({ type: 'TestRecord', id: 'rec-1' }, { id: 'rec-1', name: 'seed', status: 'draft' });

    const objRule = await f.automation.rule(f.access, f.model, {
      name: 'Active object rule',
      workflow: f.workflow.id,
      query: { type: 'TestRecord', where: { status: 'active' } },
      enabled: true,
    });
    const modRule = await f.automation.rule(f.access, f.model, {
      name: 'Modified name rule',
      workflow: f.workflow.id,
      query: { type: 'TestRecord', where: { status: 'active' } },
      onModified: { watch: [{ path: [], properties: ['name'] }], includeAdded: false },
      enabled: true,
    });
    const procRule = await f.automation.rule(f.access, f.model, {
      name: 'Process entered active',
      workflow: f.workflow.id,
      process: { type: 'TestRecordStatusLog', to: 'active' },
      enabled: true,
    });

    // Initial scans initialize last_scan and match_commit for all 3 rules.
    assert.equal(await f.automation.scanObjectRules(), true);
    assert.equal(await f.automation.scanObjectRules(), true);
    assert.equal(await f.automation.scanProcessRules(), true);
    assert.equal(await f.automation.scanOne(), false);

    const initialized = (await f.db.query<{ id: string; last_scan: Date | null }>(
      `SELECT id, last_scan FROM ${f.db.schema}.object_rules WHERE id = ANY($1::uuid[])`,
      [[objRule.id, modRule.id, procRule.id]],
    )).rows;
    assert.equal(initialized.length, 3);
    assert.ok(initialized.every(r => r.last_scan !== null), 'All rules must record initial last_scan');

    const tracker = instrumentObjectRuleUpdates(f.db);
    try {
      // 20 consecutive idle polls must perform ZERO UPDATE object_rules and ZERO FOR UPDATE locks, returning false.
      for (let i = 0; i < 20; i++) {
        assert.equal(await f.automation.scanOne(), false, `Idle poll ${i + 1} must return false`);
      }
      assert.equal(tracker.count(), 0, '20 idle polls must issue 0 UPDATE object_rules statements');
      assert.equal(tracker.rowLocks(), 0, '20 idle polls must acquire 0 FOR UPDATE row locks on object_rules');

      // Active commit: transition rec-1 to active -> process rule and object-set rules execute at most 1 UPDATE each.
      await f.objects.edit({ type: 'TestRecord', id: 'rec-1' }, 1, { status: 'active', name: 'activated' });

      tracker.reset();
      assert.equal(await f.automation.scanProcessRules(), true);
      assert.equal(tracker.count(), 1, 'Active process rule scan must coalesce into exactly 1 UPDATE object_rules');
      assert.equal(await f.automation.scanProcessRules(), false);
      assert.equal(tracker.count(), 1);

      tracker.reset();
      assert.equal(await f.automation.scanObjectRules(), true);
      assert.equal(tracker.count(), 1, 'First active object-set rule scan must coalesce into exactly 1 UPDATE object_rules');
      assert.equal(await f.automation.scanObjectRules(), true);
      assert.equal(tracker.count(), 2, 'Second active object-set rule scan must coalesce into exactly 1 UPDATE object_rules');
      assert.equal(await f.automation.scanObjectRules(), false);
      assert.equal(tracker.count(), 2);

      // Verify coarse idle heartbeat refreshes last_scan once when expired, then stops updating again.
      process.env.FOUNDRY_RULE_IDLE_HEARTBEAT_SECONDS = '10';
      await f.db.query(
        `UPDATE ${f.db.schema}.object_rules SET last_scan = now() - interval '30 seconds' WHERE id = $1`,
        [procRule.id],
      );
      tracker.reset();
      assert.equal(await f.automation.scanProcessRules(), true, 'Expired idle heartbeat must run once');
      assert.equal(tracker.count(), 1, 'Idle heartbeat must issue exactly 1 UPDATE object_rules');
      for (let i = 0; i < 5; i++) {
        assert.equal(await f.automation.scanProcessRules(), false);
      }
      assert.equal(tracker.count(), 1, 'Post-heartbeat idle polls must issue 0 UPDATE object_rules');
    } finally {
      tracker.restore();
    }
  } finally {
    if (prevHeartbeat === undefined) delete process.env.FOUNDRY_RULE_IDLE_HEARTBEAT_SECONDS;
    else process.env.FOUNDRY_RULE_IDLE_HEARTBEAT_SECONDS = prevHeartbeat;
    await f.close();
  }
});

test('2. eigos_changes LISTEN wakeup + multi-page partial commit (process_cursor < wholeCommit) complete drain', async () => {
  const f = await setupProcessFixture();
  try {
    const procRule = await f.automation.rule(f.access, f.model, {
      name: 'On active transition',
      workflow: f.workflow.id,
      process: { type: 'TestRecordStatusLog', to: 'active' },
      enabled: true,
    });
    const objRule = await f.automation.rule(f.access, f.model, {
      name: 'On closed object',
      workflow: f.workflow.id,
      query: { type: 'TestRecord', where: { status: 'closed' } },
      enabled: true,
    });
    // Drain initial scans.
    assert.equal(await f.automation.scanProcessRules(), true);
    assert.equal(await f.automation.scanObjectRules(), true);

    // 2a: Live LISTEN eigos_changes wakes dispatchAutomation immediately despite 60s idleMs.
    const ac = new AbortController();
    const loop = dispatchAutomation({
      cleanup: async () => ({ more: false }),
      scans: [
        (since) => f.automation.scanObjectRules(since),
        (since) => f.automation.scanProcessRules(since),
      ],
      run: async () => false,
      pool: f.db.pool,
    }, ac.signal, 60_000);

    await delay(150); // Allow LISTEN connection and initial idle wait to settle.
    await f.objects.create({ type: 'TestRecord', id: 'wake-1' }, { id: 'wake-1', name: 'wake-proc', status: 'active' });
    await f.objects.create({ type: 'TestRecord', id: 'wake-2' }, { id: 'wake-2', name: 'wake-obj', status: 'closed' });

    const deadline = Date.now() + 5000;
    const targetCommit = BigInt(await latestCommit(f.db, principal.owner, f.db.pool));
    let runs = 0;
    let drained = false;
    while (Date.now() < deadline) {
      runs = Number((await f.db.query(`SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs`)).rows[0]!.n);
      const cursors = (await f.db.query<{ id: string; match_commit: string | null; process_commit: string }>(
        `SELECT id, match_commit::text AS match_commit, process_commit::text AS process_commit
         FROM ${f.db.schema}.object_rules WHERE id = ANY($1::uuid[])`,
        [[objRule.id, procRule.id]],
      )).rows;
      const objCursor = BigInt(cursors.find(r => r.id === objRule.id)?.match_commit ?? '0');
      const procCursor = BigInt(cursors.find(r => r.id === procRule.id)?.process_commit ?? '0');
      if (runs >= 2 && objCursor >= targetCommit && procCursor >= targetCommit) {
        drained = true;
        break;
      }
      await delay(50);
    }
    assert.equal(runs, 2, 'eigos_changes must wake both process and object-set rules immediately');
    assert.equal(drained, true, 'Both object-set and process rule cursors must catch up to targetCommit');

    // Confirm zero idle churn while dispatchAutomation stays running with no further commits.
    const tracker = instrumentObjectRuleUpdates(f.db);
    await delay(300);
    ac.abort();
    await loop;
    tracker.restore();
    assert.equal(tracker.count(), 0, 'dispatchAutomation must produce 0 idle UPDATE object_rules after draining');

    // 2b: Multi-page partial commit (>100 transitions in ONE commit) drains completely without stalling.
    // Disable objRule so we measure procRule exclusively.
    await f.db.query(`UPDATE ${f.db.schema}.object_rules SET enabled=false WHERE id=$1`, [objRule.id]);
    await f.db.transaction(async (client) => {
      const txObjects = new Objects(f.db, f.model, f.access, client);
      for (let i = 0; i < 125; i++) {
        await txObjects.create(
          { type: 'TestRecord', id: `batch-${i}` },
          { id: `batch-${i}`, name: `batch-${i}`, status: 'active' },
        );
      }
    });

    // Scan 1 consumes the first page (100 transitions) and leaves process_cursor < 9223372036854775807.
    assert.equal(await f.automation.scanProcessRules(), true);
    const midState = (await f.db.query<{ process_cursor: string }>(
      `SELECT process_cursor::text AS process_cursor FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [procRule.id],
    )).rows[0]!;
    assert.notEqual(midState.process_cursor, '9223372036854775807', 'Partial commit page must leave process_cursor < wholeCommit');
    const midRuns = Number((await f.db.query(
      `SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs WHERE process_trigger IS NOT NULL`,
    )).rows[0]!.n);
    assert.equal(midRuns, 101, '1 wake transition + 100 first-page batch transitions must be enqueued');

    // Scan 2 immediately drains the remaining 25 transitions with no new commits and no last_scan reset.
    assert.equal(await f.automation.scanProcessRules(), true);
    const endState = (await f.db.query<{ process_cursor: string }>(
      `SELECT process_cursor::text AS process_cursor FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [procRule.id],
    )).rows[0]!;
    assert.equal(endState.process_cursor, '9223372036854775807', 'Drained commit must restore process_cursor to wholeCommit');
    const finalRuns = Number((await f.db.query(
      `SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs WHERE process_trigger IS NOT NULL`,
    )).rows[0]!.n);
    assert.equal(finalRuns, 126, 'All 125 batch transitions + 1 wake transition must be enqueued');

    // Scan 3 is now idle.
    const t2 = instrumentObjectRuleUpdates(f.db);
    assert.equal(await f.automation.scanProcessRules(), false);
    assert.equal(t2.count(), 0);
    t2.restore();
  } finally {
    await f.close();
  }
});

test('3. Concurrent Metadata.activate({online:true, lockTimeoutMs:500}) succeeds during slow Phase 1 Automation and MachineryReviews scans', async () => {
  const f = await setupProcessFixture();
  try {
    await f.objects.create({ type: 'TestRecord', id: 'slow-1' }, { id: 'slow-1', name: 'slow-one', status: 'active' });
    await f.objects.create({ type: 'TestRecord', id: 'slow-2' }, { id: 'slow-2', name: 'slow-two', status: 'draft' });
    await f.objects.edit({ type: 'TestRecord', id: 'slow-2' }, 1, { status: 'active' });

    const objRule = await f.automation.rule(f.access, f.model, {
      name: 'Slow object rule',
      workflow: f.workflow.id,
      query: { type: 'TestRecord', where: { status: 'active' } },
      enabled: true,
    });
    const review = await f.machinery.save(f.access, f.model, {
      revision: 0,
      name: 'Slow machinery review',
      type: 'TestRecordStatusLog',
      periodDays: 7,
      durationClock: 'recordedAt',
      minCases: 1,
      enabled: true,
    });

    // 3a: Slow (>1100ms) Automation.scanObjectRules Phase 1 must NOT block Metadata.activate({online:true, lockTimeoutMs:500}).
    const docV2 = structuredClone(f.model.document);
    docV2.version = '2';
    docV2.objectTypes.find(t => t.apiName === 'TestRecord')!.description = 'Updated description for online v2';
    const preparedV2 = await f.metadata.prepare(docV2, f.capabilities, f.publisher, undefined, undefined, { stageCandidate: false });

    const originalQuery = f.db.query.bind(f.db);
    let enteredPhase1!: () => void;
    const phase1Entered = new Promise<void>(resolve => { enteredPhase1 = resolve; });
    let delayArmed = true;
    f.db.query = (async (text: string, values?: unknown[], client?: any) => {
      if (delayArmed && typeof text === 'string' && text.includes('.objects') && text.includes('SELECT')) {
        delayArmed = false;
        enteredPhase1();
        await delay(1100);
      }
      return originalQuery(text, values, client);
    }) as typeof f.db.query;

    const slowScanPromise = f.automation.scanObjectRules();
    await phase1Entered;
    const activateStart = performance.now();
    const modelV2 = await f.metadata.activate(preparedV2.release, f.capabilities, f.publisher, undefined, {
      online: true,
      lockTimeoutMs: 500,
    });
    const activateElapsed = performance.now() - activateStart;
    assert.equal(modelV2.release, preparedV2.release);
    assert.ok(activateElapsed < 500, `Online activation must not wait on Phase 1 (took ${Math.round(activateElapsed)}ms)`);

    assert.equal(await slowScanPromise, true);
    f.db.query = originalQuery;

    // Phase 2 must have detected the release mismatch cleanly: 0 error strikes, 0 orphan workflow_runs on v1!
    const ruleAfterMismatch = (await f.db.query(
      `SELECT enabled, consecutive_failures, error, match_release FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [objRule.id],
    )).rows[0]!;
    assert.equal(ruleAfterMismatch.enabled, true);
    assert.equal(Number(ruleAfterMismatch.consecutive_failures), 0);
    assert.equal(ruleAfterMismatch.error, null);
    assert.equal(ruleAfterMismatch.match_release, null);

    const v1Runs = Number((await f.db.query(
      `SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs WHERE release=$1`,
      [f.model.release],
    )).rows[0]!.n);
    assert.equal(v1Runs, 0, 'No orphan workflow_runs may be committed for the retired v1 release');

    // Follow-up scan succeeds cleanly on v2.
    assert.equal(await f.automation.scanObjectRules(), true);
    const ruleOnV2 = (await f.db.query(
      `SELECT match_release, consecutive_failures, error FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [objRule.id],
    )).rows[0]!;
    assert.equal(ruleOnV2.match_release, modelV2.release);
    assert.equal(Number(ruleOnV2.consecutive_failures), 0);
    assert.equal(ruleOnV2.error, null);
    const v2Runs = Number((await f.db.query(
      `SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs WHERE release=$1`,
      [modelV2.release],
    )).rows[0]!.n);
    assert.equal(v2Runs, 2);

    // 3b: Slow (>1100ms) MachineryReviews.scanOne() Phase 1 must NOT block Metadata.activate({online:true, lockTimeoutMs:500}).
    const docV3 = structuredClone(f.model.document);
    docV3.version = '3';
    docV3.objectTypes.find(t => t.apiName === 'TestRecord')!.description = 'Updated description for online v3';
    const preparedV3 = await f.metadata.prepare(docV3, f.capabilities, f.publisher, undefined, undefined, { stageCandidate: false });

    let enteredMachinery!: () => void;
    const machineryEntered = new Promise<void>(resolve => { enteredMachinery = resolve; });
    let machineryDelayArmed = true;
    f.db.query = (async (text: string, values?: unknown[], client?: any) => {
      if (machineryDelayArmed && typeof text === 'string' && text.includes('.edit_history') && text.includes('SELECT')) {
        machineryDelayArmed = false;
        enteredMachinery();
        await delay(1100);
      }
      return originalQuery(text, values, client);
    }) as typeof f.db.query;

    const slowReviewPromise = f.machinery.scanOne();
    await machineryEntered;
    const activateV3Start = performance.now();
    const modelV3 = await f.metadata.activate(preparedV3.release, f.capabilities, f.publisher, undefined, {
      online: true,
      lockTimeoutMs: 500,
    });
    const activateV3Elapsed = performance.now() - activateV3Start;
    assert.equal(modelV3.release, preparedV3.release);
    assert.ok(activateV3Elapsed < 500, `Online activation must not wait on MachineryReviews Phase 1 (took ${Math.round(activateV3Elapsed)}ms)`);

    assert.equal(await slowReviewPromise, true);
    f.db.query = originalQuery;

    // Review row must have 0 false errors after release-mismatch abort.
    const reviewAfterMismatch = (await f.db.query<{ error: string | null; body: { checkpoint?: { release: string } } }>(
      `SELECT error, body FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [review.id],
    )).rows[0]!;
    assert.equal(reviewAfterMismatch.error, null, 'Machinery review release mismatch must not record an error');
    assert.equal(reviewAfterMismatch.body.checkpoint, undefined, 'Stale v2 checkpoint must not be persisted after v3 activation');

    // Follow-up review scan commits checkpoint for v3 cleanly.
    assert.equal(await f.machinery.scanOne(), true);
    const reviewOnV3 = (await f.db.query<{ error: string | null; body: { checkpoint?: { release: string } } }>(
      `SELECT error, body FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [review.id],
    )).rows[0]!;
    assert.equal(reviewOnV3.error, null);
    assert.equal(reviewOnV3.body.checkpoint?.release, modelV3.release);
  } finally {
    await f.close();
  }
});

test('4. Multi-indexer concurrent CAS + real NOSUPERUSER NOBYPASSRLS (private + org scopes): 0 duplicate triggers, 0 RLS regressions, 0 idle churn', async () => {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const schema = 'eigos_rls_cas_' + randomUUID().replaceAll('-', '');
  const adminDb = new Database(url, schema, undefined, undefined, true);
  let rlsHandle: Awaited<ReturnType<typeof openRlsRoleDatabase>> | undefined;
  try {
    await initializeDatabase(adminDb);
    await initializeActionUndo(adminDb);
    await initializeScenarioLifecycle(adminDb);
    await initializeScenarioEvaluations(adminDb);
    await initializeAutomation(adminDb);
    await initializeEffects(adminDb);

    const baseDoc: OntologyDocument = {
      id: 'RlsCasOntology',
      version: '1',
      objectTypes: [{
        apiName: 'TestRecord',
        displayName: 'Record',
        description: 'Test record',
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
        description: 'Synthetic inventory',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'TestInventory',
      }],
      dataSources: [{
        apiName: 'TestInventory',
        objectType: 'TestRecord',
        function: 'ReadInventory',
        properties: { id: 'id', name: 'name' },
      }],
    };
    const doc = buildProcessDocument(baseDoc, '1');
    const adminCaps = assembleRuntime(
      adminDb,
      doc.functionTypes,
      new Map([['ReadInventory', async () => ({})]]),
      new Map([['TestInventory', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }]]),
    );
    const adminMeta = new Metadata(adminDb, doc.id);
    const alice = { owner: 'user:rls-alice', scopes: ['ontology:read', 'ontology:write'] };
    await setGrants(adminDb, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(adminDb, { owner: 'publisher', scopes: [] });
    const model = await adminMeta.publish(doc, adminCaps, publisher);
    await setGrants(adminDb, alice.owner, businessGrants(model));
    const adminAliceAccess = await Access.load(adminDb, alice);

    const orgs = new Organizations(adminDb);
    await orgs.create(adminAliceAccess, { id: 'rls-cas-org', displayName: 'RLS CAS Org', members: [] });

    // Install PostgreSQL restrictive owner RLS and switch to a real NOSUPERUSER NOBYPASSRLS role!
    await installOwnerIsolation(adminDb);
    rlsHandle = await openRlsRoleDatabase(adminDb);
    const db = rlsHandle.rlsDb;

    const capabilities = assembleRuntime(
      db,
      doc.functionTypes,
      new Map([['ReadInventory', async () => ({})]]),
      new Map([['TestInventory', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }]]),
    );
    const metadata = new Metadata(db, doc.id);
    const aliceAccess = await Access.load(db, alice);
    const aliceOrg = aliceAccess.forOrganization('rls-cas-org');

    const indexerA = new Automation(db, metadata, capabilities.actions);
    const indexerB = new Automation(db, metadata, capabilities.actions);

    const privWf = await db.withOwner(alice.owner, () =>
      indexerA.workflow(aliceAccess, model, {
        name: 'Private Copy',
        steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'PrivCopied' } } }],
      }),
    );
    const orgWf = await db.withOwner(alice.owner, () =>
      indexerA.workflow(aliceOrg, model, {
        name: 'Org Copy',
        steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'OrgCopied' } } }],
      }),
    );

    const privObjRule = await db.withOwner(alice.owner, () =>
      indexerA.rule(aliceAccess, model, {
        name: 'Private active obj rule',
        workflow: privWf.id,
        query: { type: 'TestRecord', where: { status: 'active' } },
        enabled: true,
      }),
    );
    const orgObjRule = await db.withOwner(alice.owner, () =>
      indexerA.rule(aliceOrg, model, {
        name: 'Org active obj rule',
        workflow: orgWf.id,
        query: { type: 'TestRecord', where: { status: 'active' } },
        enabled: true,
      }),
    );
    const privProcRule = await db.withOwner(alice.owner, () =>
      indexerA.rule(aliceAccess, model, {
        name: 'Private active proc rule',
        workflow: privWf.id,
        process: { type: 'TestRecordStatusLog', to: 'active' },
        enabled: true,
      }),
    );
    const orgProcRule = await db.withOwner(alice.owner, () =>
      indexerA.rule(aliceOrg, model, {
        name: 'Org active proc rule',
        workflow: orgWf.id,
        process: { type: 'TestRecordStatusLog', to: 'active' },
        enabled: true,
      }),
    );

    // Initial scans under active NOSUPERUSER NOBYPASSRLS enforcement.
    while (await indexerA.scanOne()) { /* drain */ }

    // Commit objects in BOTH private and org scopes under RLS.
    await db.withOwner(alice.owner, async () => {
      await new Objects(db, model, aliceAccess).create(
        { type: 'TestRecord', id: 'priv-1' },
        { id: 'priv-1', name: 'priv-one', status: 'active' },
      );
      await new Objects(db, model, aliceOrg).create(
        { type: 'TestRecord', id: 'org-1' },
        { id: 'org-1', name: 'org-one', status: 'active' },
      );
    });

    // Two concurrent indexers race on the exact same rules under real NOSUPERUSER NOBYPASSRLS!
    for (let round = 0; round < 6; round++) {
      const [aObj, bObj, aProc, bProc] = await Promise.all([
        indexerA.scanObjectRules(),
        indexerB.scanObjectRules(),
        indexerA.scanProcessRules(),
        indexerB.scanProcessRules(),
      ]);
      if (!aObj && !bObj && !aProc && !bProc) break;
    }

    const runs = (await adminDb.query<{ owner: string; actor_owner: string | null; request_id: string; workflow_id: string; object_ref: unknown; process_trigger: unknown }>(
      `SELECT owner, actor_owner, request_id, workflow_id, object_ref, process_trigger FROM ${adminDb.schema}.workflow_runs ORDER BY owner, (process_trigger IS NOT NULL)`,
    )).rows;
    // With multi-scope change_commits scanning in Automation, privObjRule (aliceAccess readableScopes includes org:rls-cas-org)
    // matches BOTH priv-1 and org-1 (2 priv obj runs + 1 priv proc run + 1 org obj run + 1 org proc run = 5 unique runs, 0 duplicates).
    assert.equal(runs.length, 5, 'Exactly 5 unique runs (privObj x2 for priv-1 & org-1, privProc x1, orgObj x1, orgProc x1) with 0 duplicates');
    const uniqueTriggerKeys = new Set(runs.map(r => `${r.owner}:${r.workflow_id}:${JSON.stringify(r.object_ref)}:${JSON.stringify(r.process_trigger ?? null)}`));
    assert.equal(uniqueTriggerKeys.size, 5, 'Every triggered workflow_run must be unique (0 duplicates under concurrent CAS)');
    assert.equal(runs.filter(r => r.owner === alice.owner).length, 3);
    assert.equal(runs.filter(r => r.owner === 'org:rls-cas-org' && r.actor_owner === alice.owner).length, 2);

    const rules = (await adminDb.query<{ id: string; enabled: boolean; consecutive_failures: number; error: string | null }>(
      `SELECT id, enabled, consecutive_failures, error FROM ${adminDb.schema}.object_rules WHERE id = ANY($1::uuid[])`,
      [[privObjRule.id, orgObjRule.id, privProcRule.id, orgProcRule.id]],
    )).rows;
    assert.equal(rules.length, 4);
    for (const r of rules) {
      assert.equal(r.enabled, true);
      assert.equal(Number(r.consecutive_failures), 0);
      assert.equal(r.error, null);
    }

    // Subsequent 10 idle polls from BOTH indexers under real RLS must produce 0 UPDATE object_rules.
    const tracker = instrumentObjectRuleUpdates(db);
    try {
      for (let i = 0; i < 10; i++) {
        assert.equal(await indexerA.scanOne(), false);
        assert.equal(await indexerB.scanOne(), false);
      }
      assert.equal(tracker.count(), 0, 'Idle polls under NOSUPERUSER NOBYPASSRLS must emit 0 UPDATE object_rules');
    } finally {
      tracker.restore();
    }
  } finally {
    if (rlsHandle) await rlsHandle.close();
    try { await adminDb.query(`DROP SCHEMA IF EXISTS ${adminDb.schema} CASCADE`); } finally { await adminDb.close(); }
  }
});

test('5. [P0 #1] Compatible online upgrade v1->v2 with direct-effect process rule does not hot-spin or starve other tenants', async () => {
  const f = await setupProcessFixture();
  try {
    const tenantB = { owner: 'tenant-b', scopes: ['ontology:read', 'ontology:write'] };
    await setGrants(f.db, tenantB.owner, businessGrants(f.model));
    const accessB = await Access.load(f.db, tenantB);
    const wfB = await f.automation.workflow(accessB, f.model, {
      name: 'Tenant B Copy',
      steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'TenantBCopied' } } }],
    });

    // Tenant A saves a direct-effect process rule on v1.
    const directRule = await f.automation.rule(f.access, f.model, {
      name: 'Tenant A direct effect',
      process: { type: 'TestRecordStatusLog', to: 'active' },
      effect: { action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'DirectCopied' } } },
      enabled: true,
    });
    // Tenant B saves a standard workflow process rule on v1.
    await f.automation.rule(accessB, f.model, {
      name: 'Tenant B closed rule',
      workflow: wfB.id,
      process: { type: 'TestRecordStatusLog', to: 'closed' },
      enabled: true,
    });

    // Initial drain on v1.
    while (await f.automation.scanProcessRules()) { /* drain */ }

    // Compatible online upgrade v1 -> v2.
    const docV2 = structuredClone(f.model.document);
    docV2.version = '2';
    docV2.objectTypes.find(t => t.apiName === 'TestRecord')!.description = 'Compatible v2 description';
    const preparedV2 = await f.metadata.prepare(docV2, f.capabilities, f.publisher, undefined, undefined, { stageCandidate: false });
    const modelV2 = await f.metadata.activate(preparedV2.release, f.capabilities, f.publisher, undefined, { online: true, lockTimeoutMs: 500 });

    // Tenant B commits a matching 'closed' transition after upgrade.
    await new Objects(f.db, modelV2, accessB).create(
      { type: 'TestRecord', id: 'tb-1' },
      { id: 'tb-1', name: 'tb-closed', status: 'closed' },
    );

    // Process scans must converge quickly (no 0ms hot-spin) and execute Tenant B (no starvation!).
    let trueCount = 0;
    for (let i = 0; i < 15; i++) {
      if (await f.automation.scanProcessRules()) trueCount++;
      else break;
    }
    assert.ok(trueCount <= 3, `Direct-effect rule must not hot-spin after v1->v2 upgrade (trueCount=${trueCount})`);

    const tenantBRuns = Number((await f.db.query(
      `SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs WHERE owner=$1`,
      [tenantB.owner],
    )).rows[0]!.n);
    assert.equal(tenantBRuns, 1, 'Tenant B process rule must not be starved after compatible upgrade');

    const directRow = (await f.db.query<{ effect_release: string | null; match_release: string | null; enabled: boolean; error: string | null }>(
      `SELECT effect_release, match_release, enabled, error FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [directRule.id],
    )).rows[0]!;
    assert.equal(directRow.enabled, true);
    assert.equal(directRow.error, null);
    assert.equal(directRow.effect_release, f.model.release, 'effect_release must preserve original v1 contract baseline');
    assert.equal(directRow.match_release, modelV2.release, 'match_release must persist verified active v2 release');

    // Subsequent 10 idle polls must return false with 0 UPDATE object_rules.
    const tracker = instrumentObjectRuleUpdates(f.db);
    try {
      for (let i = 0; i < 10; i++) {
        assert.equal(await f.automation.scanProcessRules(), false);
      }
      assert.equal(tracker.count(), 0, 'Post-upgrade idle polls must emit 0 UPDATE object_rules');
    } finally {
      tracker.restore();
    }
  } finally {
    await f.close();
  }
});

test('6. [P0 #2] MachineryReviews WITH scheduled evaluation suite does NOT hold publication lock during Phase 1 trial', async () => {
  const f = await fixture();
  try {
    await initializeActionUndo(f.db);
    await initializeScenarioLifecycle(f.db);
    await initializeScenarioEvaluations(f.db);
    await initializeAutomation(f.db);
    await initializeEffects(f.db);

    const doc = buildProcessDocument(f.model.document, '1');
    doc.functionTypes.push({
      apiName: 'ScoreRecord',
      description: 'Slow read-only metric function for scheduled evaluation',
      parameters: {
        type: 'object',
        properties: { item: { type: 'object', properties: { type: { const: 'TestRecord' }, id: { type: 'string' } }, required: ['type', 'id'] } },
        required: ['item'],
        additionalProperties: false,
      },
      returns: { type: 'object', properties: { score: { type: 'number' } }, required: ['score'], additionalProperties: false },
    });

    let evalEnteredResolve!: () => void;
    const evalEntered = new Promise<void>(resolve => { evalEnteredResolve = resolve; });
    let slowArmed = true;

    const handlers = new Map<string, FunctionHandler>([
      ['ReadInventory', async () => ({})],
      ['ScoreRecord', withScenarioEvaluation(async (input, ctx) => {
        await ctx.objects.read(input.item as { type: string; id: string });
        if (slowArmed) {
          slowArmed = false;
          evalEnteredResolve();
          await delay(1100);
        }
        return { score: 42 };
      })],
    ]);
    const fns = new Functions(handlers, doc.functionTypes);
    const capabilities = {
      functions: fns,
      describe: (m: Parameters<Functions['bindings']>[0]) => ({ functions: fns.bindings(m), sources: { TestInventory: 'stub' } }),
    };
    const model = await f.metadata.publish(doc, capabilities, f.publisher);
    await setGrants(f.db, principal.owner, businessGrants(model));
    const access = await Access.load(f.db, principal);
    const graph = new Objects(f.db, model, access);
    const ref = { type: 'TestRecord', id: 'eval-rec-1' };
    await graph.create(ref, { id: ref.id, name: 'eval-one', status: 'draft' });
    await graph.edit(ref, 1, { status: 'active' });

    const actions = new Actions(f.db, fns);
    const evaluations = new ScenarioEvaluations(f.db, actions, fns);
    const machinery = new MachineryReviews(f.db, f.metadata, evaluations);

    const trial = trialScenariosSchema.parse({
      cases: [{ name: 'Case1', inputs: { item: ref }, evidence: [{ object: ref, revision: 2 }] }],
      variants: [
        { name: 'V1', steps: [{ kind: 'check', name: 'c1', function: 'ScoreRecord', input: { item: { input: 'item' } }, path: ['score'], equals: 42 }] },
        { name: 'V2', steps: [] },
      ],
      metrics: [{ name: 'm1', function: 'ScoreRecord', input: { item: { input: 'item' } }, path: ['score'] }],
    });
    const suite = await evaluations.saveSuite(access, model, {
      requestId: 'eval-suite-1',
      name: 'Scheduled eval suite',
      trial,
    });
    const review = await machinery.save(access, model, {
      revision: 0,
      name: 'Review with eval suite',
      type: 'TestRecordStatusLog',
      periodDays: 7,
      durationClock: 'recordedAt',
      minCases: 1,
      enabled: true,
      evaluation: { id: suite.id, revision: suite.revision },
    });

    const docV2 = structuredClone(model.document);
    docV2.version = '2';
    docV2.objectTypes.find(t => t.apiName === 'TestRecord')!.description = 'V2 online activation during eval suite';
    const preparedV2 = await f.metadata.prepare(docV2, capabilities, f.publisher, undefined, undefined, { stageCandidate: false });

    const scanPromise = machinery.scanOne();
    await evalEntered;

    const activateStart = performance.now();
    const modelV2 = await f.metadata.activate(preparedV2.release, capabilities, f.publisher, undefined, {
      online: true,
      lockTimeoutMs: 500,
    });
    const activateElapsed = performance.now() - activateStart;
    assert.equal(modelV2.release, preparedV2.release);
    assert.ok(activateElapsed < 500, `Metadata.activate must not block on MachineryReviews eval Phase 1 (took ${Math.round(activateElapsed)}ms)`);

    assert.equal(await scanPromise, true);

    // Phase 2 must have aborted cleanly on release mismatch: 0 error, 0 stale checkpoint, 0 stale evaluation_runs!
    const afterMismatch = (await f.db.query<{ error: string | null; body: { checkpoint?: { release: string } } }>(
      `SELECT error, body FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [review.id],
    )).rows[0]!;
    assert.equal(afterMismatch.error, null);
    assert.equal(afterMismatch.body.checkpoint, undefined);
    const staleEvalRuns = Number((await f.db.query(
      `SELECT count(*)::int AS n FROM ${f.db.schema}.scenario_evaluation_runs`,
    )).rows[0]!.n);
    assert.equal(staleEvalRuns, 0, 'Stale v1 evaluation receipt must not be committed after v2 activation');

    // Follow-up scan commits v2 checkpoint and v2 evaluation run cleanly.
    assert.equal(await machinery.scanOne(), true);
    const afterV2 = (await f.db.query<{ error: string | null; body: { checkpoint?: { release: string; evaluation?: { run: string } } } }>(
      `SELECT error, body FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [review.id],
    )).rows[0]!;
    assert.equal(afterV2.error, null);
    assert.equal(afterV2.body.checkpoint?.release, modelV2.release);
    assert.ok(afterV2.body.checkpoint?.evaluation?.run);
    const v2EvalRuns = (await f.db.query<{ id: string; release: string }>(
      `SELECT id, release FROM ${f.db.schema}.scenario_evaluation_runs`,
    )).rows;
    assert.equal(v2EvalRuns.length, 1);
    assert.equal(v2EvalRuns[0]!.release, modelV2.release);
  } finally {
    await f.close();
  }
});

test('7. [P1 #3] Retryable PG conflicts (55P03/40001) clear idleMap so immediate retry with same notifiedAt executes', async () => {
  const f = await setupProcessFixture();
  try {
    const objRule = await f.automation.rule(f.access, f.model, {
      name: 'Retryable conflict rule',
      workflow: f.workflow.id,
      query: { type: 'TestRecord', where: { status: 'active' } },
      enabled: true,
    });
    assert.equal(await f.automation.scanObjectRules(), true);
    assert.equal(await f.automation.scanObjectRules(), false);

    // Commit a matching record and pass notifiedAt, injecting 55P03 on Phase 2 advisory lock.
    await f.objects.create({ type: 'TestRecord', id: 'retry-1' }, { id: 'retry-1', name: 'retry-one', status: 'active' });
    const notifiedAt1 = new Date().toISOString();

    const originalQuery = f.db.query.bind(f.db);
    let failOnceCode: string | null = '55P03';
    f.db.query = (async (text: string, values?: unknown[], client?: any) => {
      if (failOnceCode && typeof text === 'string' && text.includes('pg_advisory_xact_lock_shared')) {
        const code = failOnceCode;
        failOnceCode = null;
        const err = Object.assign(new Error(`injected ${code}`), { code });
        throw err;
      }
      return originalQuery(text, values, client);
    }) as typeof f.db.query;

    try {
      assert.equal(await f.automation.scanObjectRules(notifiedAt1), true);
      const runsAfter55P03 = Number((await f.db.query(`SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs`)).rows[0]!.n);
      assert.equal(runsAfter55P03, 0);

      // Immediate retry with the EXACT SAME notifiedAt must NOT be suppressed by idleMap!
      assert.equal(await f.automation.scanObjectRules(notifiedAt1), true);
      const runsAfterRetry1 = Number((await f.db.query(`SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs`)).rows[0]!.n);
      assert.equal(runsAfterRetry1, 1);

      // Also verify 40001 serialization conflict clears idleMap.
      await f.objects.create({ type: 'TestRecord', id: 'retry-2' }, { id: 'retry-2', name: 'retry-two', status: 'active' });
      const notifiedAt2 = new Date(Date.now() + 1000).toISOString();
      failOnceCode = '40001';
      assert.equal(await f.automation.scanObjectRules(notifiedAt2), true);
      assert.equal(await f.automation.scanObjectRules(notifiedAt2), true);
      const runsAfterRetry2 = Number((await f.db.query(`SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs`)).rows[0]!.n);
      assert.equal(runsAfterRetry2, 2);

      const ruleRow = (await f.db.query<{ enabled: boolean; consecutive_failures: number; error: string | null }>(
        `SELECT enabled, consecutive_failures, error FROM ${f.db.schema}.object_rules WHERE id=$1`,
        [objRule.id],
      )).rows[0]!;
      assert.equal(ruleRow.enabled, true);
      assert.equal(Number(ruleRow.consecutive_failures), 0);
      assert.equal(ruleRow.error, null);
    } finally {
      f.db.query = originalQuery;
    }
  } finally {
    await f.close();
  }
});

test('8. [P1 #4] Related-object process rule with replayFrom on empty change_commits converges cleanly without starving other rules', async () => {
  const f = await fixture();
  try {
    await initializeActionUndo(f.db);
    await initializeScenarioLifecycle(f.db);
    await initializeAutomation(f.db);
    await initializeEffects(f.db);

    const doc = buildRelatedProcessDocument(f.model.document, '1');
    const model = await f.metadata.publish(doc, f.capabilities, f.publisher);

    const ownerEmpty = { owner: 'empty-commits-owner', scopes: ['ontology:read', 'ontology:write'] };
    const ownerActive = { owner: 'active-commits-owner', scopes: ['ontology:read', 'ontology:write'] };
    await setGrants(f.db, ownerEmpty.owner, businessGrants(model));
    await setGrants(f.db, ownerActive.owner, businessGrants(model));
    const accessEmpty = await Access.load(f.db, ownerEmpty);
    const accessActive = await Access.load(f.db, ownerActive);

    const actions = new Actions(f.db, f.capabilities.functions);
    const automation = new Automation(f.db, f.metadata, actions);

    const wfActive = await automation.workflow(accessActive, model, {
      name: 'Active owner copy',
      steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'CopiedActive' } } }],
    });

    // Owner with ZERO rows in change_commits creates a related-object process rule with replayFrom: '0'.
    const replayRule = await automation.rule(accessEmpty, model, {
      name: 'Empty owner replayFrom rule',
      process: { type: 'TestRecordStatusLog', to: 'active' },
      effect: {
        action: 'TagRelated',
        input: {},
        related: {
          path: ['relatedItems'],
          sourceParameter: 'source',
          transitionParameter: 'transition',
          targetParameter: 'target',
        },
      },
      replayFrom: '0',
      enabled: true,
    });

    // Second owner creates a normal process rule and commits a matching transition.
    await automation.rule(accessActive, model, {
      name: 'Other owner process rule',
      workflow: wfActive.id,
      process: { type: 'TestRecordStatusLog', to: 'active' },
      enabled: true,
    });
    await new Objects(f.db, model, accessActive).create(
      { type: 'TestRecord', id: 'act-1' },
      { id: 'act-1', name: 'act-one', status: 'active' },
    );

    // Must converge in <= 3 scans without hot-spinning or starving ownerActive!
    let trueCount = 0;
    for (let i = 0; i < 10; i++) {
      if (await automation.scanProcessRules()) trueCount++;
      else break;
    }
    assert.ok(trueCount <= 3, `replayFrom on empty change_commits must converge without hot-spin (trueCount=${trueCount})`);

    const replayRow = (await f.db.query<{ process_commit: string; process_cursor: string }>(
      `SELECT process_commit::text AS process_commit, process_cursor::text AS process_cursor
       FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [replayRule.id],
    )).rows[0]!;
    assert.equal(replayRow.process_commit, '0');
    assert.equal(replayRow.process_cursor, '9223372036854775807');

    const activeRuns = Number((await f.db.query(
      `SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs WHERE owner=$1`,
      [ownerActive.owner],
    )).rows[0]!.n);
    assert.equal(activeRuns, 1, 'Other owner process rule must not be starved');

    // Subsequent idle polls must emit 0 UPDATE object_rules.
    const tracker = instrumentObjectRuleUpdates(f.db);
    try {
      for (let i = 0; i < 10; i++) {
        assert.equal(await automation.scanProcessRules(), false);
      }
      assert.equal(tracker.count(), 0);
    } finally {
      tracker.restore();
    }
  } finally {
    await f.close();
  }
});

test('9. [P1 #5] Stale multi-indexer losers fail CAS on error UPDATE and do NOT clobber succeeded Automation rules or MachineryReviews', async () => {
  const f = await setupProcessFixture();
  try {
    // 9a: Automation stale loser error CAS.
    const objRule = await f.automation.rule(f.access, f.model, {
      name: 'CAS error guard rule',
      workflow: f.workflow.id,
      query: { type: 'TestRecord', where: { status: 'active' } },
      enabled: true,
    });
    assert.equal(await f.automation.scanObjectRules(), true);

    await f.objects.create({ type: 'TestRecord', id: 'cas-1' }, { id: 'cas-1', name: 'cas-one', status: 'active' });

    const loserDb = new Database(process.env.EIGOS_TEST_DATABASE_URL!, f.db.schema.slice(1, -1), f.db.runtimeId);
    const loserMeta = new Metadata(loserDb, f.model.document.id);
    const loserAutomation = new Automation(loserDb, loserMeta, new Actions(loserDb, f.capabilities.functions));
    const loserMachinery = new MachineryReviews(loserDb, loserMeta);
    try {
      let loserEnteredPhase1!: () => void;
      let releaseLoser!: () => void;
      const loserPhase1Entered = new Promise<void>(resolve => { loserEnteredPhase1 = resolve; });
      const loserGate = new Promise<void>(resolve => { releaseLoser = resolve; });
      const origLoserQuery = loserDb.query.bind(loserDb);
      let injectAutoError = true;
      loserDb.query = (async (text: string, values?: unknown[], client?: any) => {
        if (injectAutoError && typeof text === 'string' && text.includes('.objects') && text.includes('SELECT')) {
          injectAutoError = false;
          loserEnteredPhase1();
          await loserGate;
          throw new Conflict('stale loser permanent failure');
        }
        return origLoserQuery(text, values, client);
      }) as typeof loserDb.query;

      const loserPromise = loserAutomation.scanObjectRules();
      await loserPhase1Entered;

      // Indexer A succeeds cleanly and advances match_commit + last_scan.
      assert.equal(await f.automation.scanObjectRules(), true);
      const afterWinner = (await f.db.query<{ enabled: boolean; consecutive_failures: number; error: string | null; match_commit: string }>(
        `SELECT enabled, consecutive_failures, error, match_commit::text AS match_commit FROM ${f.db.schema}.object_rules WHERE id=$1`,
        [objRule.id],
      )).rows[0]!;
      assert.equal(afterWinner.enabled, true);
      assert.equal(Number(afterWinner.consecutive_failures), 0);
      assert.equal(afterWinner.error, null);

      // Release stale loser B; its permanent Conflict error UPDATE must match 0 rows and leave A's success intact!
      releaseLoser();
      assert.equal(await loserPromise, false, 'Stale loser whose error CAS updated 0 rows must not report work');
      loserDb.query = origLoserQuery;

      const afterLoser = (await f.db.query<{ enabled: boolean; consecutive_failures: number; error: string | null; match_commit: string }>(
        `SELECT enabled, consecutive_failures, error, match_commit::text AS match_commit FROM ${f.db.schema}.object_rules WHERE id=$1`,
        [objRule.id],
      )).rows[0]!;
      assert.equal(afterLoser.enabled, true, 'Stale loser must not disable succeeded rule');
      assert.equal(Number(afterLoser.consecutive_failures), 0, 'Stale loser must not increment consecutive_failures');
      assert.equal(afterLoser.error, null, 'Stale loser must not clobber error column');
      assert.equal(afterLoser.match_commit, afterWinner.match_commit);

      // 9b: MachineryReviews stale loser error CAS.
      const review = await f.machinery.save(f.access, f.model, {
        revision: 0,
        name: 'CAS error guard review',
        type: 'TestRecordStatusLog',
        periodDays: 7,
        durationClock: 'recordedAt',
        minCases: 1,
        enabled: true,
      });

      let machLoserEntered!: () => void;
      let releaseMachLoser!: () => void;
      const machPhase1Entered = new Promise<void>(resolve => { machLoserEntered = resolve; });
      const machGate = new Promise<void>(resolve => { releaseMachLoser = resolve; });
      let injectMachError = true;
      loserDb.query = (async (text: string, values?: unknown[], client?: any) => {
        if (injectMachError && typeof text === 'string' && text.includes('.edit_history') && text.includes('SELECT')) {
          injectMachError = false;
          machLoserEntered();
          await machGate;
          throw new Conflict('stale machinery loser error');
        }
        return origLoserQuery(text, values, client);
      }) as typeof loserDb.query;

      const machLoserPromise = loserMachinery.scanOne();
      try {
        await machPhase1Entered;

        // Per-review advisory lock prevents a second background scanOne() from running duplicate analysis!
        assert.equal(await f.machinery.scanOne(), false, 'Locked review must be skipped by concurrent scanOne()');

        // Interactive run A succeeds cleanly and commits checkpoint + last_scan + attemptedRelease.
        await f.machinery.read(f.access, f.model, review.id, true);
        const reviewAfterA = (await f.db.query<{ error: string | null; body: { checkpoint?: { release: string } } }>(
          `SELECT error, body FROM ${f.db.schema}.object_rules WHERE id=$1`,
          [review.id],
        )).rows[0]!;
        assert.equal(reviewAfterA.error, null);
        assert.equal(reviewAfterA.body.checkpoint?.release, f.model.release);
      } finally {
        releaseMachLoser();
      }
      // Stale machinery loser B's failure UPDATE must match 0 rows and preserve A's clean state!
      assert.equal(await machLoserPromise, false, 'Stale machinery loser whose error CAS updated 0 rows must return false');
      loserDb.query = origLoserQuery;

      const reviewAfterB = (await f.db.query<{ error: string | null; body: { checkpoint?: { release: string } } }>(
        `SELECT error, body FROM ${f.db.schema}.object_rules WHERE id=$1`,
        [review.id],
      )).rows[0]!;
      assert.equal(reviewAfterB.error, null, 'Stale machinery loser must not overwrite succeeded review error');
      assert.equal(reviewAfterB.body.checkpoint?.release, f.model.release);
    } finally {
      await loserDb.close();
    }
  } finally {
    await f.close();
  }
});

test('10. [P1 #6] Unrelated object_policies change during process rule Phase 1 does NOT disable or strike healthy rule', async () => {
  const f = await fixture();
  try {
    await initializeActionUndo(f.db);
    await initializeScenarioLifecycle(f.db);
    await initializeAutomation(f.db);
    await initializeEffects(f.db);

    const doc = buildRelatedProcessDocument(f.model.document, '1');
    const model = await f.metadata.publish(doc, f.capabilities, f.publisher);
    await setGrants(f.db, principal.owner, businessGrants(model));
    const access = await Access.load(f.db, principal);
    const objects = new Objects(f.db, model, access);
    const actions = new Actions(f.db, f.capabilities.functions);
    const automation = new Automation(f.db, f.metadata, actions);

    const wf = await automation.workflow(access, model, {
      name: 'Healthy process copy',
      steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'HealthyCopied' } } }],
    });
    const procRule = await automation.rule(access, model, {
      name: 'Healthy process rule',
      workflow: wf.id,
      process: { type: 'TestRecordStatusLog', to: 'active' },
      enabled: true,
    });
    assert.equal(await automation.scanProcessRules(), true);

    await objects.create({ type: 'TestRecord', id: 'pol-1' }, { id: 'pol-1', name: 'pol-one', status: 'active' });

    // Inject an unrelated permissive object_policies write on RelatedItem mid-Phase-1 (after edit_history read, before access.refresh).
    const originalQuery = f.db.query.bind(f.db);
    let injectedPolicy = false;
    f.db.query = (async (text: string, values?: unknown[], client?: any) => {
      const res = await originalQuery(text, values, client);
      if (!injectedPolicy && typeof text === 'string' && text.includes('.edit_history') && text.includes('SELECT')) {
        injectedPolicy = true;
        await originalQuery(
          `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy) VALUES ($1, 'RelatedItem', $2)
           ON CONFLICT (ontology, type) DO UPDATE SET policy = EXCLUDED.policy`,
          [model.document.id, objectPolicySchema.parse({ read: { all: [{ op: 'equals', property: 'label', value: 'public' }] } })],
        );
      }
      return res;
    }) as typeof f.db.query;

    try {
      assert.equal(await automation.scanProcessRules(), true);
      assert.equal(injectedPolicy, true);
    } finally {
      f.db.query = originalQuery;
    }

    // Rule must remain enabled with 0 strikes!
    const midRow = (await f.db.query<{ enabled: boolean; consecutive_failures: number; error: string | null }>(
      `SELECT enabled, consecutive_failures, error FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [procRule.id],
    )).rows[0]!;
    assert.equal(midRow.enabled, true, 'Unrelated policy change during Phase 1 must not disable healthy process rule');
    assert.equal(Number(midRow.consecutive_failures), 0, 'Unrelated policy change must not record a failure strike');
    assert.equal(midRow.error, null);

    // Drain any retry_next so the transition is committed cleanly.
    while (await automation.scanProcessRules()) { /* drain */ }
    const runs = Number((await f.db.query(`SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs`)).rows[0]!.n);
    assert.equal(runs, 1, 'Healthy process rule must still enqueue its workflow run cleanly');
    const finalRow = (await f.db.query<{ enabled: boolean; consecutive_failures: number; error: string | null }>(
      `SELECT enabled, consecutive_failures, error FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [procRule.id],
    )).rows[0]!;
    assert.equal(finalRow.enabled, true);
    assert.equal(Number(finalRow.consecutive_failures), 0);
    assert.equal(finalRow.error, null);
  } finally {
    await f.close();
  }
});

test('11. [P1 #7] Mid-scan org editor->viewer demotion under real NOSUPERUSER NOBYPASSRLS fails closed in Phase 2 for Automation and MachineryReviews', async () => {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const schema = 'eigos_demote_' + randomUUID().replaceAll('-', '');
  const adminDb = new Database(url, schema, undefined, undefined, true);
  let rlsHandle: Awaited<ReturnType<typeof openRlsRoleDatabase>> | undefined;
  try {
    await initializeDatabase(adminDb);
    await initializeActionUndo(adminDb);
    await initializeScenarioLifecycle(adminDb);
    await initializeScenarioEvaluations(adminDb);
    await initializeAutomation(adminDb);
    await initializeEffects(adminDb);

    const baseDoc: OntologyDocument = {
      id: 'OrgDemoteOntology',
      version: '1',
      objectTypes: [{
        apiName: 'TestRecord',
        displayName: 'Record',
        description: 'Test record',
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
      functionTypes: [
        {
          apiName: 'ReadInventory',
          description: 'Synthetic inventory',
          parameters: { type: 'object' },
          returns: { type: 'object' },
          source: 'TestInventory',
        },
        {
          apiName: 'ScoreRecord',
          description: 'Read-only evaluation metric',
          parameters: {
            type: 'object',
            properties: { item: { type: 'object', properties: { type: { const: 'TestRecord' }, id: { type: 'string' } }, required: ['type', 'id'] } },
            required: ['item'],
            additionalProperties: false,
          },
          returns: { type: 'object', properties: { score: { type: 'number' } }, required: ['score'], additionalProperties: false },
        },
      ],
      dataSources: [{
        apiName: 'TestInventory',
        objectType: 'TestRecord',
        function: 'ReadInventory',
        properties: { id: 'id', name: 'name' },
      }],
    };
    const doc = buildProcessDocument(baseDoc, '1');
    const scoreHandler = withScenarioEvaluation(async (input, ctx) => {
      await ctx.objects.read(input.item as { type: string; id: string });
      return { score: 10 };
    });
    const adminFns = new Functions(new Map<string, FunctionHandler>([['ReadInventory', async () => ({})], ['ScoreRecord', scoreHandler]]), doc.functionTypes);
    const adminCaps = {
      functions: adminFns,
      describe: (m: Parameters<Functions['bindings']>[0]) => ({ functions: adminFns.bindings(m), sources: { TestInventory: 'stub' } }),
    };
    const adminMeta = new Metadata(adminDb, doc.id);
    await setGrants(adminDb, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(adminDb, { owner: 'publisher', scopes: [] });
    const model = await adminMeta.publish(doc, adminCaps, publisher);

    const adminUser = { owner: 'user:demote-admin', scopes: ['ontology:read', 'ontology:write'] };
    const bob = { owner: 'user:demote-bob', scopes: ['ontology:read', 'ontology:write'] };
    await setGrants(adminDb, adminUser.owner, businessGrants(model));
    await setGrants(adminDb, bob.owner, businessGrants(model));
    const adminAccess = await Access.load(adminDb, adminUser);

    const orgs = new Organizations(adminDb);
    await orgs.create(adminAccess, {
      id: 'demote-org',
      displayName: 'Demote Org',
      members: [{ memberOwner: bob.owner, role: 'editor' }],
    });

    await installOwnerIsolation(adminDb);
    rlsHandle = await openRlsRoleDatabase(adminDb);
    const rlsDb = rlsHandle.rlsDb;

    const rlsFns = new Functions(new Map<string, FunctionHandler>([['ReadInventory', async () => ({})], ['ScoreRecord', scoreHandler]]), doc.functionTypes);
    const rlsActions = new Actions(rlsDb, rlsFns);
    const rlsMeta = new Metadata(rlsDb, doc.id);
    const rlsAutomation = new Automation(rlsDb, rlsMeta, rlsActions);
    const rlsEvaluations = new ScenarioEvaluations(rlsDb, rlsActions, rlsFns);
    const rlsMachinery = new MachineryReviews(rlsDb, rlsMeta, rlsEvaluations);

    const bobAccess = await Access.load(rlsDb, bob);
    const bobOrg = bobAccess.forOrganization('demote-org');

    const orgWf = await rlsDb.withOwner(bob.owner, () =>
      rlsAutomation.workflow(bobOrg, model, {
        name: 'Org demote copy',
        steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'DemoteCopied' } } }],
      }),
    );
    const orgObjRule = await rlsDb.withOwner(bob.owner, () =>
      rlsAutomation.rule(bobOrg, model, {
        name: 'Org demote object rule',
        workflow: orgWf.id,
        query: { type: 'TestRecord', where: { status: 'active' } },
        enabled: true,
      }),
    );

    // Seed baseline object & drain initial scan while bob is editor.
    await rlsDb.withOwner(bob.owner, async () => {
      const objs = new Objects(rlsDb, model, bobOrg);
      await objs.create({ type: 'TestRecord', id: 'org-seed' }, { id: 'org-seed', name: 'seed', status: 'draft' });
    });
    assert.equal(await rlsAutomation.scanObjectRules(), true);
    const commitBefore = (await adminDb.query<{ match_commit: string }>(
      `SELECT match_commit::text AS match_commit FROM ${adminDb.schema}.object_rules WHERE id=$1`,
      [orgObjRule.id],
    )).rows[0]!.match_commit;

    // Triggering edit in org scope while bob is still editor.
    await rlsDb.withOwner(bob.owner, async () => {
      await new Objects(rlsDb, model, bobOrg).edit({ type: 'TestRecord', id: 'org-seed' }, 1, { status: 'active' });
    });

    // 11a: Demote bob editor -> viewer right before Phase 2 locks object_rules!
    const origRlsQuery = rlsDb.query.bind(rlsDb);
    let demoteOnPhase2 = true;
    rlsDb.query = (async (text: string, values?: unknown[], client?: any) => {
      if (demoteOnPhase2 && typeof text === 'string' && text.includes('FOR UPDATE SKIP LOCKED') && text.includes('.object_rules')) {
        demoteOnPhase2 = false;
        await orgs.setMember(adminAccess, { organizationId: 'demote-org', memberOwner: bob.owner, role: 'viewer' });
      }
      return origRlsQuery(text, values, client);
    }) as typeof rlsDb.query;

    try {
      assert.equal(await rlsAutomation.scanObjectRules(), true);
    } finally {
      rlsDb.query = origRlsQuery;
    }

    // Phase 2 must have failed closed (retry_next): 0 workflow_runs, cursor unadvanced!
    const runsAfterDemote = Number((await adminDb.query(`SELECT count(*)::int AS n FROM ${adminDb.schema}.workflow_runs`)).rows[0]!.n);
    assert.equal(runsAfterDemote, 0, 'Demoted viewer must commit 0 workflow_runs in Phase 2');
    const ruleAfterPhase2Abort = (await adminDb.query<{ match_commit: string; enabled: boolean }>(
      `SELECT match_commit::text AS match_commit, enabled FROM ${adminDb.schema}.object_rules WHERE id=$1`,
      [orgObjRule.id],
    )).rows[0]!;
    assert.equal(ruleAfterPhase2Abort.match_commit, commitBefore, 'Cursor must not advance when Phase 2 rejects demoted viewer');

    // Follow-up scan sees viewer role in Phase 1 and permanently disables the rule with 0 workflow_runs.
    assert.equal(await rlsAutomation.scanObjectRules(), true);
    const ruleAfterDisable = (await adminDb.query<{ enabled: boolean; error: string | null }>(
      `SELECT enabled, error FROM ${adminDb.schema}.object_rules WHERE id=$1`,
      [orgObjRule.id],
    )).rows[0]!;
    assert.equal(ruleAfterDisable.enabled, false, 'Demoted org rule must be disabled on follow-up scan');
    assert.ok(ruleAfterDisable.error !== null);
    assert.equal(
      Number((await adminDb.query(`SELECT count(*)::int AS n FROM ${adminDb.schema}.workflow_runs`)).rows[0]!.n),
      0,
    );

    // 11b: MachineryReviews with evaluation suite — mid-scan editor -> viewer demotion under real RLS!
    await orgs.setMember(adminAccess, { organizationId: 'demote-org', memberOwner: bob.owner, role: 'editor' });
    await bobOrg.refresh();
    const ref = { type: 'TestRecord', id: 'org-seed' };
    const suite = await rlsEvaluations.saveSuite(bobOrg, model, {
      requestId: 'org-demote-suite-1',
      name: 'Org demote eval suite',
      trial: trialScenariosSchema.parse({
        cases: [{ name: 'Case1', inputs: { item: ref }, evidence: [{ object: ref, revision: 2 }] }],
        variants: [
          { name: 'V1', steps: [{ kind: 'check', name: 'c1', function: 'ScoreRecord', input: { item: { input: 'item' } }, path: ['score'], equals: 10 }] },
          { name: 'V2', steps: [] },
        ],
        metrics: [{ name: 'm1', function: 'ScoreRecord', input: { item: { input: 'item' } }, path: ['score'] }],
      }),
    });
    const review = await rlsMachinery.save(bobOrg, model, {
      revision: 0,
      name: 'Org demote review',
      type: 'TestRecordStatusLog',
      periodDays: 7,
      durationClock: 'recordedAt',
      minCases: 1,
      enabled: true,
      evaluation: { id: suite.id, revision: suite.revision },
    });

    let demoteBeforeMachPhase2 = true;
    rlsDb.query = (async (text: string, values?: unknown[], client?: any) => {
      if (demoteBeforeMachPhase2 && typeof text === 'string' && text.includes('FOR UPDATE SKIP LOCKED') && text.includes('.object_rules')) {
        demoteBeforeMachPhase2 = false;
        await orgs.setMember(adminAccess, { organizationId: 'demote-org', memberOwner: bob.owner, role: 'viewer' });
      }
      return origRlsQuery(text, values, client);
    }) as typeof rlsDb.query;

    try {
      assert.equal(await rlsMachinery.scanOne(), true);
    } finally {
      rlsDb.query = origRlsQuery;
    }

    const evalRunsAfterDemote = Number((await adminDb.query(
      `SELECT count(*)::int AS n FROM ${adminDb.schema}.scenario_evaluation_runs`,
    )).rows[0]!.n);
    assert.equal(evalRunsAfterDemote, 0, 'Demoted viewer must persist 0 scenario_evaluation_runs in Phase 2');
    const reviewAfterDemote = (await adminDb.query<{ error: string | null; body: { checkpoint?: unknown } }>(
      `SELECT error, body FROM ${adminDb.schema}.object_rules WHERE id=$1`,
      [review.id],
    )).rows[0]!;
    assert.equal(reviewAfterDemote.body.checkpoint, undefined, 'Demoted viewer must not persist review checkpoint');
    assert.ok(reviewAfterDemote.error !== null, 'Demoted viewer review must record permission failure');

    // Re-promoting bob back to editor proves the exact same org review + evaluation suite succeeds under real NOSUPERUSER NOBYPASSRLS.
    await orgs.setMember(adminAccess, { organizationId: 'demote-org', memberOwner: bob.owner, role: 'editor' });
    await adminDb.query(`UPDATE ${adminDb.schema}.object_rules SET last_scan=NULL, error=NULL WHERE id=$1`, [review.id]);
    assert.equal(await rlsMachinery.scanOne(), true);
    const evalRunsAfterRestore = Number((await adminDb.query(
      `SELECT count(*)::int AS n FROM ${adminDb.schema}.scenario_evaluation_runs`,
    )).rows[0]!.n);
    assert.equal(evalRunsAfterRestore, 1, 'Restored org editor must persist 1 scenario_evaluation_runs row under real RLS');
    const reviewAfterRestore = (await adminDb.query<{ error: string | null; body: { checkpoint?: { release: string } } }>(
      `SELECT error, body FROM ${adminDb.schema}.object_rules WHERE id=$1`,
      [review.id],
    )).rows[0]!;
    assert.equal(reviewAfterRestore.error, null);
    assert.equal(reviewAfterRestore.body.checkpoint?.release, model.release);
  } finally {
    if (rlsHandle) await rlsHandle.close();
    try { await adminDb.query(`DROP SCHEMA IF EXISTS ${adminDb.schema} CASCADE`); } finally { await adminDb.close(); }
  }
});

test('12. [P2 #8] security_epoch change and force=true bypass Phase 0 idle skip promptly with 0 writes on unrelated policy bumps', async () => {
  const f = await fixture();
  try {
    await initializeActionUndo(f.db);
    await initializeScenarioLifecycle(f.db);
    await initializeAutomation(f.db);
    await initializeEffects(f.db);

    const doc = buildRelatedProcessDocument(f.model.document, '1');
    const model = await f.metadata.publish(doc, f.capabilities, f.publisher);
    await setGrants(f.db, principal.owner, businessGrants(model));
    const access = await Access.load(f.db, principal);
    const objects = new Objects(f.db, model, access);
    const actions = new Actions(f.db, f.capabilities.functions);
    const automation = new Automation(f.db, f.metadata, actions);

    // Seed two active TestRecords before applying a restrictive read policy.
    await objects.create({ type: 'TestRecord', id: 'vis-1' }, { id: 'vis-1', name: 'visible-only', status: 'active' });
    await objects.create({ type: 'TestRecord', id: 'vis-2' }, { id: 'vis-2', name: 'hidden-initially', status: 'active' });

    await f.db.query(
      `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy) VALUES ($1, 'TestRecord', $2)`,
      [model.document.id, objectPolicySchema.parse({ read: { all: [{ op: 'equals', property: 'name', value: 'visible-only' }] } })],
    );

    const accessWithPolicy = await Access.load(f.db, principal);
    const wf = await automation.workflow(accessWithPolicy, model, {
      name: 'Visibility copy',
      steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'VisCopied' } } }],
    });
    const objRule = await automation.rule(accessWithPolicy, model, {
      name: 'Visibility object rule',
      workflow: wf.id,
      query: { type: 'TestRecord', where: { status: 'active' } },
      enabled: true,
    });

    // Initial scan sees only vis-1.
    assert.equal(await automation.scanObjectRules(), true);
    assert.equal(await automation.scanObjectRules(), false);
    assert.equal(
      Number((await f.db.query(`SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs`)).rows[0]!.n),
      1,
    );

    // Unrelated security_epoch bump (grant for another user; principal's visibilityDigest unchanged)
    // must bypass Phase 0 read-only, skip Phase 2, and emit 0 UPDATE object_rules.
    const tracker = instrumentObjectRuleUpdates(f.db);
    try {
      await setGrants(f.db, 'unrelated-user-epoch-bump', [{ resource: model.document.id, permission: 'view_definition' }]);
      assert.equal(await automation.scanObjectRules(), false, 'Unrelated security_epoch bump must return false when visibility digest is unchanged');
      assert.equal(tracker.count(), 0, 'Unrelated security_epoch bump must emit 0 UPDATE object_rules');
    } finally {
      tracker.restore();
    }

    // Loosen TestRecord policy WITHOUT any new change_commits row: default scanObjectRules() must react immediately!
    await f.db.query(
      `DELETE FROM ${f.db.schema}.object_policies WHERE ontology=$1 AND type='TestRecord'`,
      [model.document.id],
    );
    assert.equal(await automation.scanObjectRules(), true, 'Policy loosening must bypass Phase 0 idle skip immediately via security_epoch');
    assert.equal(
      Number((await f.db.query(`SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs`)).rows[0]!.n),
      2,
      'Newly visible vis-2 must trigger immediately without waiting for reconcile_due',
    );
    assert.equal(await automation.scanObjectRules(), false);

    // force=true must bypass Phase 0 latest<=cursor even when security_epoch and change_commits did not change.
    await f.db.query(
      `UPDATE ${f.db.schema}.object_rules SET match_visibility='stale-forced-digest' WHERE id=$1`,
      [objRule.id],
    );
    assert.equal(await automation.scanObjectRules(true), true, 'force=true must bypass Phase 0 and reconcile stale match_visibility');
    const reconciledVis = (await f.db.query<{ match_visibility: string | null }>(
      `SELECT match_visibility FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [objRule.id],
    )).rows[0]!.match_visibility;
    assert.notEqual(reconciledVis, 'stale-forced-digest');
  } finally {
    await f.close();
  }
});

test('13. [R2-P0-A] Policy-bound process target (process-automation.ts:35) advances last_scan on 0-transition Scan #1 without hot-spin or starving Tenant B', async () => {
  const f = await setupProcessFixture();
  try {
    // Attach an object_policies row to TestRecord so Phase 2 canReturn enforces evidencedResources on TestRecord.
    await f.db.query(
      `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy) VALUES ($1, 'TestRecord', $2)`,
      [f.model.document.id, objectPolicySchema.parse({ read: { all: [{ op: 'equals', property: 'name', value: 'allowed' }] } })],
    );

    const tenantB = { owner: 'policy-proc-tenant-b', scopes: ['ontology:read', 'ontology:write'] };
    await setGrants(f.db, tenantB.owner, businessGrants(f.model));
    const accessA = await Access.load(f.db, principal);
    const accessB = await Access.load(f.db, tenantB);

    const wfB = await f.automation.workflow(accessB, f.model, {
      name: 'Tenant B policy proc copy',
      steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'BPolicyCopied' } } }],
    });

    // Tenant A saves a process rule on policy-bound TestRecord with 0 pending transitions.
    const ruleA = await f.automation.rule(accessA, f.model, {
      name: 'Tenant A policy-bound proc rule',
      workflow: f.workflow.id,
      process: { type: 'TestRecordStatusLog', to: 'active' },
      enabled: true,
    });
    // Tenant B saves a process rule and commits a matching allowed transition.
    const ruleB = await f.automation.rule(accessB, f.model, {
      name: 'Tenant B policy-bound proc rule',
      workflow: wfB.id,
      process: { type: 'TestRecordStatusLog', to: 'active' },
      enabled: true,
    });
    await new Objects(f.db, f.model, accessB).create(
      { type: 'TestRecord', id: 'tb-pol-1' },
      { id: 'tb-pol-1', name: 'allowed', status: 'active' },
    );

    // Must converge in <= 3 scans without hot-spin or starving Tenant B!
    let trueCount = 0;
    for (let i = 0; i < 15; i++) {
      if (await f.automation.scanProcessRules()) trueCount++;
      else break;
    }
    assert.ok(trueCount <= 3, `Policy-bound process rule must converge without hot-spin (trueCount=${trueCount})`);

    const rowA = (await f.db.query<{ last_scan: Date | null; enabled: boolean; error: string | null }>(
      `SELECT last_scan, enabled, error FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [ruleA.id],
    )).rows[0]!;
    assert.ok(rowA.last_scan !== null, 'Rule A must advance last_scan on Scan #1 despite 0 transitions');
    assert.equal(rowA.enabled, true);
    assert.equal(rowA.error, null);

    const rowB = (await f.db.query<{ last_scan: Date | null }>(
      `SELECT last_scan FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [ruleB.id],
    )).rows[0]!;
    assert.ok(rowB.last_scan !== null, 'Tenant B rule must not be starved');

    const bRuns = Number((await f.db.query(
      `SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs WHERE owner=$1`,
      [tenantB.owner],
    )).rows[0]!.n);
    assert.equal(bRuns, 1, 'Tenant B matching transition must enqueue 1 workflow run');

    // Idle polls must return false with 0 UPDATE object_rules.
    const tracker = instrumentObjectRuleUpdates(f.db);
    try {
      for (let i = 0; i < 10; i++) {
        assert.equal(await f.automation.scanProcessRules(), false);
      }
      assert.equal(tracker.count(), 0, 'Idle polls on policy-bound process rule must emit 0 UPDATE object_rules');
    } finally {
      tracker.restore();
    }
  } finally {
    await f.close();
  }
});

test('14. [R2-P0-B] Policy-bound object-set rule (automation.ts:1513) advances match_commit on unrelated commits & heartbeats without starving Tenant B', async () => {
  const f = await fixture();
  const prevHeartbeat = process.env.FOUNDRY_RULE_IDLE_HEARTBEAT_SECONDS;
  try {
    await initializeActionUndo(f.db);
    await initializeScenarioLifecycle(f.db);
    await initializeAutomation(f.db);
    await initializeEffects(f.db);

    const doc = buildRelatedProcessDocument(f.model.document, '1');
    const model = await f.metadata.publish(doc, f.capabilities, f.publisher);

    const tenantB = { owner: 'policy-obj-tenant-b', scopes: ['ontology:read', 'ontology:write'] };
    await setGrants(f.db, principal.owner, businessGrants(model));
    await setGrants(f.db, tenantB.owner, businessGrants(model));

    // Attach object_policies row to TestRecord.
    await f.db.query(
      `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy) VALUES ($1, 'TestRecord', $2)`,
      [model.document.id, objectPolicySchema.parse({ read: { all: [{ op: 'equals', property: 'name', value: 'allowed' }] } })],
    );

    const accessA = await Access.load(f.db, principal);
    const accessB = await Access.load(f.db, tenantB);
    const actions = new Actions(f.db, f.capabilities.functions);
    const automation = new Automation(f.db, f.metadata, actions);

    const wfA = await automation.workflow(accessA, model, {
      name: 'Tenant A policy obj copy',
      steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'APolicyObj' } } }],
    });
    const wfB = await automation.workflow(accessB, model, {
      name: 'Tenant B policy obj copy',
      steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'BPolicyObj' } } }],
    });

    const ruleA = await automation.rule(accessA, model, {
      name: 'Tenant A policy-bound obj rule',
      workflow: wfA.id,
      query: { type: 'TestRecord', where: { status: 'active' } },
      enabled: true,
    });
    const ruleB = await automation.rule(accessB, model, {
      name: 'Tenant B policy-bound obj rule',
      workflow: wfB.id,
      query: { type: 'TestRecord', where: { status: 'active' } },
      enabled: true,
    });

    // Initial drain (0 objects).
    while (await automation.scanObjectRules()) { /* drain */ }
    const commitBeforeA = (await f.db.query<{ match_commit: string }>(
      `SELECT match_commit::text AS match_commit FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [ruleA.id],
    )).rows[0]!.match_commit;

    // Tenant A commits an UNRELATED RelatedItem (advances change_commits without touching TestRecord -> changed.refs.length === 0).
    await new Objects(f.db, model, accessA).create(
      { type: 'RelatedItem', id: 'unrel-1' },
      { id: 'unrel-1', label: 'unrelated-commit' },
    );
    // Tenant B commits a matching allowed TestRecord.
    await new Objects(f.db, model, accessB).create(
      { type: 'TestRecord', id: 'tb-obj-1' },
      { id: 'tb-obj-1', name: 'allowed', status: 'active' },
    );

    let trueCount = 0;
    for (let i = 0; i < 15; i++) {
      if (await automation.scanObjectRules()) trueCount++;
      else break;
    }
    assert.ok(trueCount <= 3, `Policy-bound object-set rule must advance match_commit on unrelated commit without hot-spin (trueCount=${trueCount})`);

    const commitAfterA = (await f.db.query<{ match_commit: string }>(
      `SELECT match_commit::text AS match_commit FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [ruleA.id],
    )).rows[0]!.match_commit;
    assert.ok(BigInt(commitAfterA) > BigInt(commitBeforeA), 'Rule A match_commit must advance past unrelated commit');

    const bRuns = Number((await f.db.query(
      `SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs WHERE owner=$1`,
      [tenantB.owner],
    )).rows[0]!.n);
    assert.equal(bRuns, 1, 'Tenant B object-set rule must not be starved');

    // Also verify heartbeat_due on policy-bound object-set rule with latest <= match_commit completes cleanly without spinning.
    process.env.FOUNDRY_RULE_IDLE_HEARTBEAT_SECONDS = '10';
    await f.db.query(
      `UPDATE ${f.db.schema}.object_rules SET last_scan = now() - interval '30 seconds' WHERE id = $1`,
      [ruleA.id],
    );
    assert.equal(await automation.scanObjectRules(), true, 'Expired heartbeat on policy-bound object rule must succeed in 1 scan');
    assert.equal(await automation.scanObjectRules(), false, 'Post-heartbeat scan must be idle without spinning');
    void ruleB;
  } finally {
    if (prevHeartbeat === undefined) delete process.env.FOUNDRY_RULE_IDLE_HEARTBEAT_SECONDS;
    else process.env.FOUNDRY_RULE_IDLE_HEARTBEAT_SECONDS = prevHeartbeat;
    await f.close();
  }
});

test('15. [R2-P0-C] onModified.watch (automation.ts:185) and related-object process rule (automation.ts:413) on policy-bound RelatedItem converge cleanly on Scan #1', async () => {
  const f = await fixture();
  try {
    await initializeActionUndo(f.db);
    await initializeScenarioLifecycle(f.db);
    await initializeAutomation(f.db);
    await initializeEffects(f.db);

    const doc = buildRelatedProcessDocument(f.model.document, '1');
    const model = await f.metadata.publish(doc, f.capabilities, f.publisher);
    await setGrants(f.db, principal.owner, businessGrants(model));

    // Attach object_policies row to RelatedItem (target of both validateFieldWatch and relatedContract).
    await f.db.query(
      `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy) VALUES ($1, 'RelatedItem', $2)`,
      [model.document.id, objectPolicySchema.parse({ read: { all: [{ op: 'equals', property: 'label', value: 'allowed' }] } })],
    );

    const access = await Access.load(f.db, principal);
    const actions = new Actions(f.db, f.capabilities.functions);
    const automation = new Automation(f.db, f.metadata, actions);

    const wf = await automation.workflow(access, model, {
      name: 'Watch copy',
      steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'WatchCopied' } } }],
    });

    // Site C: onModified.watch traversing into policy-bound RelatedItem with 0 matched TestRecords.
    const watchRule = await automation.rule(access, model, {
      name: 'Watch policy-bound RelatedItem',
      workflow: wf.id,
      query: { type: 'TestRecord', where: { status: 'active' } },
      onModified: { watch: [{ path: ['relatedItems'], properties: ['label'] }], includeAdded: false },
      enabled: true,
    });

    // Site D: related-object direct-effect process rule traversing into policy-bound RelatedItem with 0 transitions.
    const relProcRule = await automation.rule(access, model, {
      name: 'Related proc policy-bound RelatedItem',
      process: { type: 'TestRecordStatusLog', to: 'active' },
      effect: {
        action: 'TagRelated',
        input: {},
        related: {
          path: ['relatedItems'],
          sourceParameter: 'source',
          transitionParameter: 'transition',
          targetParameter: 'target',
        },
      },
      enabled: true,
    });

    // Both must converge on Scan #1 (<= 2 calls each, zero hot-spin).
    let objTrue = 0;
    for (let i = 0; i < 10; i++) {
      if (await automation.scanObjectRules()) objTrue++;
      else break;
    }
    let procTrue = 0;
    for (let i = 0; i < 10; i++) {
      if (await automation.scanProcessRules()) procTrue++;
      else break;
    }
    assert.equal(objTrue, 1, `onModified.watch on policy-bound RelatedItem must converge in 1 scan (got ${objTrue})`);
    assert.equal(procTrue, 1, `Related-object process rule on policy-bound RelatedItem must converge in 1 scan (got ${procTrue})`);

    const rows = (await f.db.query<{ id: string; last_scan: Date | null; enabled: boolean; error: string | null }>(
      `SELECT id, last_scan, enabled, error FROM ${f.db.schema}.object_rules WHERE id = ANY($1::uuid[])`,
      [[watchRule.id, relProcRule.id]],
    )).rows;
    assert.equal(rows.length, 2);
    for (const r of rows) {
      assert.ok(r.last_scan !== null, `Rule ${r.id} must advance last_scan on Scan #1`);
      assert.equal(r.enabled, true);
      assert.equal(r.error, null);
    }

    // Subsequent idle polls must return false with 0 UPDATE object_rules.
    const tracker = instrumentObjectRuleUpdates(f.db);
    try {
      for (let i = 0; i < 10; i++) {
        assert.equal(await automation.scanOne(), false);
      }
      assert.equal(tracker.count(), 0, 'Idle polls on policy-bound watch & related process rules must emit 0 UPDATE object_rules');
    } finally {
      tracker.restore();
    }
  } finally {
    await f.close();
  }
});

test('16. [R3-P0] Objects.storedSelection (objects.ts:1029) tracks security on navigation.target before early returns (mismatched query.from & derived org-scoped target)', async () => {
  const f = await fixture();
  try {
    await initializeActionUndo(f.db);
    await initializeScenarioLifecycle(f.db);
    await initializeAutomation(f.db);
    await initializeEffects(f.db);

    const doc = buildRelatedProcessDocument(f.model.document, '1');
    // Vector B schema: org-scoped policy-bound target with a derived property + TestRecord derived linked count.
    doc.objectTypes.push({
      apiName: 'OrgSecret',
      displayName: 'Org Secret',
      description: 'Organization-scoped policy-bound target with a derived property',
      scope: 'organization',
      primaryKey: 'id',
      titleProperty: 'title',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        title: { description: 'Title', schema: { type: 'string' }, required: true },
        derivedMarker: {
          description: 'Derived field forcing DerivedProperties.calculate fallback to storedSelection',
          schema: { type: 'integer' },
          required: false,
          derived: { op: 'literal', value: 1 },
        },
      },
      interfaces: {},
    });
    doc.linkTypes.push({
      apiName: 'RecordOrgSecret',
      description: 'Links TestRecord to OrgSecret',
      from: { type: 'TestRecord', name: 'orgSecrets', cardinality: 'many' },
      to: { type: 'OrgSecret', name: 'records', cardinality: 'many' },
    });
    doc.objectTypes.find(t => t.apiName === 'TestRecord')!.properties.orgSecretCount = {
      description: 'Count of linked OrgSecrets',
      schema: { type: 'integer' },
      required: false,
      derived: { op: 'linked', path: [{ link: 'orgSecrets' }], aggregate: 'count' },
    };

    const model = await f.metadata.publish(doc, f.capabilities, f.publisher);

    // Attach object_policies to BOTH RelatedItem (Vector A) and OrgSecret (Vector B).
    await f.db.query(
      `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy) VALUES ($1, 'RelatedItem', $2), ($1, 'OrgSecret', $3)`,
      [
        model.document.id,
        objectPolicySchema.parse({ read: { all: [{ op: 'equals', property: 'label', value: 'allowed' }] } }),
        objectPolicySchema.parse({ read: { all: [{ op: 'equals', property: 'title', value: 'allowed' }] } }),
      ],
    );

    const tenantA1 = { owner: 'r3-vector-a-owner', scopes: ['ontology:read', 'ontology:write'] };
    const tenantB1 = { owner: 'r3-vector-a-tenant-b', scopes: ['ontology:read', 'ontology:write'] };
    const tenantA2 = { owner: 'r3-vector-b-owner', scopes: ['ontology:read', 'ontology:write'] };
    const tenantB2 = { owner: 'r3-vector-b-tenant-b', scopes: ['ontology:read', 'ontology:write'] };
    for (const p of [tenantA1, tenantB1, tenantA2, tenantB2]) {
      await setGrants(f.db, p.owner, businessGrants(model));
    }

    const actions = new Actions(f.db, f.capabilities.functions);
    const automation = new Automation(f.db, f.metadata, actions);

    // --- Vector A (PROBE 3A): mismatched query.from to policy-bound RelatedItem (early return at objects.ts:1036) ---
    const accessA1 = await Access.load(f.db, tenantA1);
    const accessB1 = await Access.load(f.db, tenantB1);
    await new Objects(f.db, model, accessA1).create(
      { type: 'TestRecord', id: 'src-1' },
      { id: 'src-1', name: 'source-one', status: 'draft' },
    );
    await new Objects(f.db, model, accessB1).create(
      { type: 'TestRecord', id: 'tb-a-1' },
      { id: 'tb-a-1', name: 'tb-a-one', status: 'active' },
    );
    const wfA1 = await automation.workflow(accessA1, model, {
      name: 'Vector A wf',
      steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'VA' } } }],
    });
    const wfB1 = await automation.workflow(accessB1, model, {
      name: 'Vector A Tenant B wf',
      steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'VB1' } } }],
    });
    const ruleA1 = await automation.rule(accessA1, model, {
      name: 'Mismatched query.from policy-bound target',
      workflow: wfA1.id,
      query: { type: 'TestRecord', from: { object: { type: 'TestRecord', id: 'src-1' }, link: 'relatedItems' } },
      enabled: true,
    });
    await automation.rule(accessB1, model, {
      name: 'Vector A Tenant B rule',
      workflow: wfB1.id,
      query: { type: 'TestRecord', where: { status: 'active' } },
      enabled: true,
    });

    let trueCountA = 0;
    for (let i = 0; i < 15; i++) {
      if (await automation.scanObjectRules()) trueCountA++;
      else break;
    }
    assert.ok(trueCountA <= 3, `Vector A mismatched query.from must converge without hot-spin (trueCount=${trueCountA})`);
    const rowA1 = (await f.db.query<{ last_scan: Date | null; enabled: boolean; error: string | null }>(
      `SELECT last_scan, enabled, error FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [ruleA1.id],
    )).rows[0]!;
    assert.ok(rowA1.last_scan !== null, 'Vector A rule must advance last_scan on Scan #1');
    assert.equal(rowA1.enabled, true);
    assert.equal(rowA1.error, null);
    const tenantB1Runs = Number((await f.db.query(
      `SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs WHERE owner=$1`,
      [tenantB1.owner],
    )).rows[0]!.n);
    assert.equal(tenantB1Runs, 1, 'Vector A must not starve Tenant B');

    // --- Vector B (PROBE 3B): valid derived-property rule traversing to org-scoped policy-bound OrgSecret (0 readable scopes -> early return at objects.ts:1039) ---
    const accessA2 = await Access.load(f.db, tenantA2);
    const accessB2 = await Access.load(f.db, tenantB2);
    await new Objects(f.db, model, accessA2).create(
      { type: 'TestRecord', id: 'drv-1' },
      { id: 'drv-1', name: 'drv-one', status: 'active' },
    );
    await new Objects(f.db, model, accessB2).create(
      { type: 'TestRecord', id: 'tb-b-1' },
      { id: 'tb-b-1', name: 'tb-b-one', status: 'active' },
    );
    const wfA2 = await automation.workflow(accessA2, model, {
      name: 'Vector B wf',
      steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'VB' } } }],
    });
    const wfB2 = await automation.workflow(accessB2, model, {
      name: 'Vector B Tenant B wf',
      steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'VB2' } } }],
    });
    const ruleA2 = await automation.rule(accessA2, model, {
      name: 'Derived org-scoped policy-bound rule',
      workflow: wfA2.id,
      query: { type: 'TestRecord', where: { status: 'active', orgSecretCount: 0 } },
      enabled: true,
    });
    await automation.rule(accessB2, model, {
      name: 'Vector B Tenant B rule',
      workflow: wfB2.id,
      query: { type: 'TestRecord', where: { status: 'active' } },
      enabled: true,
    });

    let trueCountB = 0;
    for (let i = 0; i < 15; i++) {
      if (await automation.scanObjectRules()) trueCountB++;
      else break;
    }
    assert.ok(trueCountB <= 3, `Vector B derived org-scoped policy rule must converge without hot-spin (trueCount=${trueCountB})`);
    const rowA2 = (await f.db.query<{ last_scan: Date | null; enabled: boolean; error: string | null }>(
      `SELECT last_scan, enabled, error FROM ${f.db.schema}.object_rules WHERE id=$1`,
      [ruleA2.id],
    )).rows[0]!;
    assert.ok(rowA2.last_scan !== null, 'Vector B rule must advance last_scan on Scan #1');
    assert.equal(rowA2.enabled, true);
    assert.equal(rowA2.error, null);
    const tenantA2Runs = Number((await f.db.query(
      `SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs WHERE owner=$1`,
      [tenantA2.owner],
    )).rows[0]!.n);
    assert.equal(tenantA2Runs, 1, 'Vector B valid derived rule must match and enqueue its own workflow run');
    const tenantB2Runs = Number((await f.db.query(
      `SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs WHERE owner=$1`,
      [tenantB2.owner],
    )).rows[0]!.n);
    assert.equal(tenantB2Runs, 1, 'Vector B must not starve Tenant B');

    // Subsequent idle polls across all 4 rules must emit 0 UPDATE object_rules.
    const tracker = instrumentObjectRuleUpdates(f.db);
    try {
      for (let i = 0; i < 10; i++) {
        assert.equal(await automation.scanObjectRules(), false);
      }
      assert.equal(tracker.count(), 0, 'Post-convergence idle polls must emit 0 UPDATE object_rules');
    } finally {
      tracker.restore();
    }
  } finally {
    await f.close();
  }
});

function watchRecords(count: number, offset = 0) {
  return Array.from({ length: count }, (_, i) => {
    const id = 'watch-' + String(offset + i).padStart(4, '0');
    return { ref: { type: 'TestRecord', id }, properties: { id, name: 'Name-' + id, status: 'active' } };
  });
}

async function watchState(db: Database, id: string) {
  return (await db.query(
    `SELECT enabled,status,error,match_commit,
       (SELECT count(*)::int FROM ${db.schema}.rule_matches WHERE rule_id=r.id AND matched) AS matches,
       (SELECT count(*)::int FROM ${db.schema}.workflow_runs WHERE rule_id=r.id) AS runs
     FROM ${db.schema}.object_rules r WHERE id=$1`, [id])).rows[0]!;
}

test('live field watch crosses 100 members and keeps triggering on earlier objects', async t => {
  const f = await setupProcessFixture();
  t.after(f.close);
  const records = watchRecords(101);
  const rule = await f.automation.rule(f.access, f.model, {
    name: 'All organizations', workflow: f.workflow.id, enabled: true, cooldownSeconds: 0,
    query: { type: 'TestRecord' }, onModified: { watch: [{ path: [], properties: ['name'] }], includeAdded: true },
  });
  for (const [start, end] of [[0, 88], [88, 100], [100, 101]] as const) {
    await f.objects.createBatch(records.slice(start, end));
    assert.equal(await f.automation.scanObjectRules(), true);
    const state = await watchState(f.db, rule.id);
    assert.deepEqual(state, { enabled: true, status: 'active', error: null, matches: end, runs: end,
      match_commit: await latestCommit(f.db, principal.owner, f.db.pool) });
  }
  await f.objects.edit(records[0]!.ref, 1, { name: 'Updated' });
  assert.equal(await f.automation.scanObjectRules(), true);
  assert.equal(await f.automation.scanObjectRules(true), false);
  assert.equal((await watchState(f.db, rule.id)).runs, 102);
});

test('live field watch drains initial and incremental bursts in bounded batches across worker restarts', async t => {
  const f = await setupProcessFixture();
  t.after(f.close);
  const records = watchRecords(202);
  await f.objects.createBatch(records.slice(0, 101));
  const rule = await f.automation.rule(f.access, f.model, {
    name: 'Burst', workflow: f.workflow.id, enabled: true, cooldownSeconds: 0,
    rateLimit: { maxTriggers: 250, windowSeconds: 60 },
    query: { type: 'TestRecord' }, onModified: { watch: [{ path: [], properties: ['name'] }], includeAdded: true },
  });
  let worker = f.automation;
  for (const start of [0, 101]) {
    const before = await watchState(f.db, rule.id);
    if (start) await f.objects.createBatch(records.slice(start));
    assert.equal(await worker.scanObjectRules(), true);
    assert.deepEqual(await watchState(f.db, rule.id), { ...before, matches: start + 100, runs: start + 100 });
    worker = new Automation(f.db, f.metadata, f.actions);
    assert.equal(await worker.scanObjectRules(), true);
    assert.deepEqual(await watchState(f.db, rule.id), { ...before, matches: start + 101, runs: start + 101,
      match_commit: await latestCommit(f.db, principal.owner, f.db.pool) });
    assert.equal(await worker.scanObjectRules(true), false);
  }
  const ids = (await f.db.query(`SELECT object_ref->>'id' AS id FROM ${f.db.schema}.workflow_runs WHERE rule_id=$1`,
    [rule.id])).rows.map(row => row.id).sort();
  assert.deepEqual(ids, records.map(item => item.ref.id));
});

test('a resumed watch drains removals before replacements without replaying prior matches', async t => {
  const f = await setupProcessFixture();
  t.after(f.close);
  const records = watchRecords(101);
  await f.objects.createBatch(records);
  const rule = await f.automation.rule(f.access, f.model, {
    name: 'Departures', workflow: f.workflow.id, enabled: false, cooldownSeconds: 0,
    query: { type: 'TestRecord', where: { status: 'active' } },
    onModified: { watch: [{ path: [], properties: ['name'] }] }, onRemoved: true,
  });
  assert.equal(await f.automation.scanObjectRules(), false);
  await f.automation.resumeRule(f.access, f.model, { id: rule.id });
  assert.equal(await f.automation.scanObjectRules(), true);
  const initial = await watchState(f.db, rule.id);
  assert.equal(initial.matches, 101);
  assert.equal(initial.runs, 0);
  await f.db.transaction(async client => {
    const objects = new Objects(f.db, f.model, f.access, client);
    for (const record of records) await objects.edit(record.ref, 1, { status: 'closed' });
    await objects.createBatch(watchRecords(3, 101));
  });
  assert.equal(await f.automation.scanObjectRules(), true);
  assert.deepEqual(await watchState(f.db, rule.id), { ...initial, matches: 1, runs: 100 });
  assert.equal(await f.automation.scanObjectRules(), true);
  assert.deepEqual(await watchState(f.db, rule.id), { ...initial, matches: 3, runs: 101,
    match_commit: await latestCommit(f.db, principal.owner, f.db.pool) });
  assert.equal(await f.automation.scanObjectRules(), false);
});

test('batched field visibility denies a masked member before committing even the first batch', async t => {
  const f = await setupProcessFixture();
  t.after(f.close);
  const records = watchRecords(101);
  records[100]!.properties.status = 'closed';
  await f.objects.createBatch(records);
  const rule = await f.automation.rule(f.access, f.model, {
    name: 'Visibility', workflow: f.workflow.id, enabled: true, query: { type: 'TestRecord' },
    onModified: { watch: [{ path: [], properties: ['name'] }], includeAdded: true },
  });
  await f.db.query(`INSERT INTO ${f.db.schema}.object_policies(ontology,type,policy) VALUES ($1,'TestRecord',$2)`,
    [f.model.document.id, objectPolicySchema.parse({ properties: { name: { all: [{ op: 'equals', property: 'status', value: 'active' }] } } })]);
  assert.equal(await f.automation.scanObjectRules(), true);
  const state = await watchState(f.db, rule.id);
  assert.match(state.error, /FORBIDDEN/);
  assert.deepEqual(state, { enabled: false, status: 'disabled', error: state.error, matches: 0, runs: 0, match_commit: null });
});

test('full sorted rule scan reads the 600 candidates once and preserves order and identity', async t => {
  const f = await setupProcessFixture();
  t.after(f.close);
  const records = watchRecords(600);
  await f.objects.createBatch(records);
  const rule = await f.automation.rule(f.access, f.model, {
    name: 'All sorted', workflow: f.workflow.id, enabled: true,
    query: { type: 'TestRecord', orderBy: [{ property: 'name', direction: 'desc' }] },
  });
  if (!('query' in rule)) assert.fail('Expected an object rule');
  await f.db.transaction(async client => {
    await f.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY', [], client);
    const graph = new Objects(f.db, f.model, f.access, client);
    const { definition } = await f.automation['ruleDefinition'](rule, graph);
    const read = f.db.readQuery.bind(f.db);
    let reads = 0, rows = 0;
    f.db.readQuery = (async (...args: Parameters<typeof read>) => {
      const result = await read(...args);
      if (args[0].includes('.objects o') && args[0].includes('LIMIT 10001')) {
        reads++;
        rows += result.rows.length;
      }
      return result;
    }) as typeof read;
    try {
      const plan = await f.automation['planEvaluateMatches'](graph, rule.id, rule.revision, rule, definition);
      assert.deepEqual(plan.matchesToUpsert.map(item => item.id), records.map(item => item.ref.id).reverse());
      t.diagnostic(JSON.stringify({ candidates: records.length, reads, rows }));
      assert.deepEqual({ reads, rows }, { reads: 1, rows: 600 });
    } finally { f.db.readQuery = read; }
  });
});

test('frozen root watch counts 936 matches without dispatch or raising full and incremental scan limits', async t => {
  const f = await setupProcessFixture(buildRelatedProcessDocument);
  t.after(f.close);
  const records = Array.from({ length: 936 }, (_, i) => {
    const id = 'item-' + i;
    return { ref: { type: 'TestRecord', id }, properties: { id, name: 'Name-' + i, status: 'active' } };
  });
  await f.objects.createBatch(records);
  const input = {
    name: 'Stored fields', workflow: f.workflow.id, enabled: false, query: { type: 'TestRecord' },
    onModified: { watch: [{ path: [], properties: ['name', 'status'] }], includeAdded: true },
  };
  const rule = await f.automation.rule(f.access, f.model, input);
  if (!('query' in rule)) assert.fail('Expected an object rule');
  const snapshot = async () => (await f.db.query(
    `SELECT r.*, (SELECT count(*) FROM ${f.db.schema}.workflow_runs) AS runs,
      (SELECT count(*) FROM ${f.db.schema}.rule_matches) AS matches
     FROM ${f.db.schema}.object_rules r WHERE r.id=$1`, [rule.id])).rows[0];
  const initial = await snapshot();
  const writeOnly = await Access.load(f.db, { ...principal, scopes: ['ontology:write'] });
  await assert.rejects(f.automation.previewFrozenRule(writeOnly, f.model, rule), /Permission required: ontology:read/);
  const preview = await f.automation.previewFrozenRule(f.access, f.model, rule);
  assert.deepEqual(preview, {
    id: rule.id, revision: rule.revision, release: f.model.release, commit: await latestCommit(f.db, principal.owner, f.db.pool),
    matched: 936, plannedRuns: 936, upserts: 936, removals: 0, dispatchLimit: 100, overLimit: true, canDispatch: false,
  });
  await assert.rejects(f.automation.previewFrozenRule(f.access, f.model, { id: rule.id, revision: rule.revision + 1 }),
    /Frozen rule unavailable/);
  const query = f.db.query.bind(f.db);
  let calls = 0, historyQueries = 0;
  f.db.query = (async (sql: string, values?: unknown[], client?: any) => {
    calls++;
    if (sql.includes('WITH ORDINALITY AS w(ref,ordinal)')) historyQueries++;
    return query(sql, values, client);
  }) as typeof f.db.query;
  try {
    const started = performance.now();
    const pages = [await f.automation.previewFrozenRuleBatch(f.access, f.model, rule)];
    while (!pages.at(-1)!.last) pages.push(await f.automation.previewFrozenRuleBatch(f.access, f.model, rule, pages.at(-1)!));
    const plannedAt = performance.now(), pageQueries = calls;
    const receipt = await f.automation.verifyFrozenRuleBatches(f.access, f.model, rule, pages);
    t.diagnostic(JSON.stringify({ candidates: receipt.total, pages: pages.length, pageQueries, verifyQueries: calls - pageQueries,
      historyQueries, pagesMs: Math.round(plannedAt - started), verifyMs: Math.round(performance.now() - plannedAt) }));
    assert.equal(pages.length, 10);
    assert.equal(historyQueries, pages.length + 1);
    assert.equal(new Set(pages.flatMap(page => page.items.map(item => item.objectDigest))).size, 936);
    assert.ok(pages.every(page => page.items.length <= 100));
    assert.equal(receipt.planned, 936);
    assert.equal(receipt.canDispatch, false);
  } finally { f.db.query = query; }
  // Use the real production planner directly without enabling or dispatching the frozen rule.
  await f.db.transaction(async client => {
    await f.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY', [], client);
    const graph = new Objects(f.db, f.model, f.access, client);
    const { definition } = await f.automation['ruleDefinition'](rule, graph);
    const plan = (size?: number) => f.automation['planEvaluateMatches'](graph, rule.id, rule.revision, rule, definition,
      size === undefined ? undefined : records.slice(0, size).map(r => r.ref));
    await assert.rejects(plan(), /Rule matches more than 100 objects/);
    assert.equal((await plan(100)).runsToInsert.length, 100);
    await assert.rejects(plan(101), /Rule matches more than 100 objects/);
  });
  assert.deepEqual(await snapshot(), initial);
  const related = await f.automation.rule(f.access, f.model, {
    ...input, name: 'Related fields', onModified: { watch: [{ path: ['relatedItems'], properties: ['label'] }] },
  });
  await assert.rejects(f.automation.previewFrozenRule(f.access, f.model, related), /root field watch/);
});

test('frozen initialization binds ordered read-only pages to objects, workflow, scope and canceled history', async t => {
  const f = await setupProcessFixture();
  t.after(f.close);
  const records = Array.from({ length: 101 }, (_, i) => {
    const id = 'review-' + String(i).padStart(3, '0');
    return { ref: { type: 'TestRecord', id }, properties: { id, name: 'Sensitive-' + i, status: 'active' } };
  });
  await f.objects.createBatch(records);
  const rule = await f.automation.rule(f.access, f.model, {
    name: 'Frozen watch', workflow: f.workflow.id, enabled: false, query: { type: 'TestRecord' },
    onModified: { watch: [{ path: [], properties: ['name'] }], includeAdded: true },
  });
  const run = (i: number) => f.automation.run(f.access, f.model,
    { workflow: f.workflow.id, object: records[i]!.ref, requestId: 'prior-' + i });
  const canceled = await run(0);
  await f.automation.cancel(f.access, f.model, canceled.id);
  const pending = await run(100);
  const snapshot = async () => (await f.db.query(
    `SELECT r.*, (SELECT jsonb_agg(w ORDER BY w.id) FROM ${f.db.schema}.workflow_runs w) AS runs,
      (SELECT count(*) FROM ${f.db.schema}.rule_matches) AS matches
      FROM ${f.db.schema}.object_rules r WHERE r.id=$1`, [rule.id])).rows[0];
  await f.db.query(`UPDATE ${f.db.schema}.object_rules SET match_commit=7,process_commit=4,process_cursor=9 WHERE id=$1`, [rule.id]);
  const initial = await snapshot();
  const first = () => f.automation.previewFrozenRuleBatch(f.access, f.model, rule);
  type Page = Awaited<ReturnType<typeof first>>;
  const next = (page: Page) => f.automation.previewFrozenRuleBatch(f.access, f.model, rule, page);
  const verify = (...pages: Page[]) => f.automation.verifyFrozenRuleBatches(f.access, f.model, rule, pages);
  const a = await first();
  assert.equal(a.total, 101);
  assert.equal(a.items.length, 100);
  assert.equal(a.canDispatch, false);
  assert.doesNotMatch(JSON.stringify(a), /Sensitive-|review-000|prior-0/);
  await assert.rejects(next({ ...a, page: 1 }), Conflict);
  const b = await next(a);
  assert.equal(b.items.length, 1);
  assert.equal(b.last, true);
  await assert.rejects(next(a), Conflict);
  await assert.rejects(next(b), Conflict);
  await assert.rejects(verify(a), Conflict);
  await assert.rejects(verify(a, a), Conflict);
  await assert.rejects(verify(b, a), Conflict);
  await assert.rejects(verify({ ...a, items: a.items.slice(1) }, b), Conflict);
  const receipt = await verify(a, b);
  assert.equal(receipt.canDispatch, false);
  assert.equal(receipt.canceled, 1);
  assert.equal(receipt.prior, 1);
  assert.equal(receipt.planned, 101);
  await assert.rejects(verify(a, b), Conflict);
  assert.deepEqual(await snapshot(), initial);

  const concurrent = await first();
  const results = await Promise.allSettled([next(concurrent), next(concurrent)]);
  assert.deepEqual(results.map(r => r.status).sort(), ['fulfilled', 'rejected']);
  const timeout = await first();
  const clock = t.mock.method(Date, 'now', () => timeout.expiresAt);
  try { await assert.rejects(next(timeout), Conflict); } finally { clock.mock.restore(); }
  const c = await first(), d = await next(c);
  const beforeCancel = await first();
  await f.automation.cancel(f.access, f.model, pending.id);
  await assert.rejects(verify(c, d), Conflict);
  await assert.rejects(next(beforeCancel), Conflict);
  const drift = await first();
  await f.objects.edit(records[100]!.ref, 1, { name: 'Updated before continuation' });
  await assert.rejects(next(drift), Conflict);
  const changed = await first();
  await f.automation.workflow(f.access, f.model, { ...f.workflow, name: 'Changed definition' });
  await assert.rejects(next(changed), Conflict);
  const revoked = await first();
  await setGrants(f.db, principal.owner, []);
  await assert.rejects(next(revoked), /Permission|permission|denied|access/);
});

test('frozen reviews reject a revocation committed after the scan snapshot opened', async t => {
  const f = await setupProcessFixture();
  t.after(f.close);
  await f.objects.create({ type: 'TestRecord', id: 'scope-change' }, { id: 'scope-change', name: 'Private', status: 'active' });
  const rule = await f.automation.rule(f.access, f.model, {
    name: 'Review disclosure', workflow: f.workflow.id, enabled: false, query: { type: 'TestRecord' },
    onModified: { watch: [{ path: [], properties: ['name'] }], includeAdded: true },
  });
  const first = () => f.automation.previewFrozenRuleBatch(f.access, f.model, rule);
  const page = await first();
  for (const inspect of [
    () => f.automation.previewFrozenRule(f.access, f.model, rule),
    first,
    () => f.automation.verifyFrozenRuleBatches(f.access, f.model, rule, [page]),
  ]) {
    let revoked = false;
    const query = f.db.query.bind(f.db);
    f.db.query = (async (sql: string, values?: unknown[], client?: any) => {
      const result = await query(sql, values, client);
      if (!revoked && sql.includes('.rule_matches')) {
        revoked = true;
        await setGrants(f.db, principal.owner, []);
      }
      return result;
    }) as typeof f.db.query;
    try {
      await assert.rejects(inspect(), /Permission|permission|denied|access|visibility/);
      assert.equal(revoked, true);
    } finally {
      f.db.query = query;
      await setGrants(f.db, principal.owner, businessGrants(f.model));
    }
  }
});
