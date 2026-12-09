import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { dispatchAutomation } from '../apps/indexer/dispatch.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Actions } from '../packages/runtime/actions.js';
import { initializeActionUndo } from '../packages/runtime/action-journal.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation, initializeAutomation } from '../packages/runtime/automation.js';
import { Database } from '../packages/runtime/database.js';
import { initializeEffects } from '../packages/runtime/effects.js';
import { MachineryReviews } from '../packages/runtime/machinery-reviews.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { initializeScenarioLifecycle } from '../packages/runtime/scenarios.js';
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

async function setupProcessFixture() {
  const f = await fixture();
  await initializeActionUndo(f.db);
  await initializeScenarioLifecycle(f.db);
  await initializeAutomation(f.db);
  await initializeEffects(f.db);
  const doc = buildProcessDocument(f.model.document, '1');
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
    let runs = 0;
    while (Date.now() < deadline) {
      runs = Number((await f.db.query(`SELECT count(*)::int AS n FROM ${f.db.schema}.workflow_runs`)).rows[0]!.n);
      if (runs >= 2) break;
      await delay(50);
    }
    assert.equal(runs, 2, 'eigos_changes must wake both process and object-set rules immediately');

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

test('4. Multi-indexer concurrent CAS + ENFORCE_OWNER_RLS=true (private + org scopes): 0 duplicate triggers, 0 RLS regressions, 0 idle churn', async () => {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const schema = 'eigos_rls_cas_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema, undefined, undefined, true);
  try {
    await db.initialize();
    await initializeActionUndo(db);
    await initializeScenarioLifecycle(db);
    await initializeAutomation(db);
    await initializeEffects(db);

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
    const capabilities = assembleRuntime(
      db,
      doc.functionTypes,
      new Map([['ReadInventory', async () => ({})]]),
      new Map([['TestInventory', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }]]),
    );
    const metadata = new Metadata(db, doc.id);
    const alice = { owner: 'user:rls-alice', scopes: ['ontology:read', 'ontology:write'] };
    await setGrants(db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(doc, capabilities, publisher);
    await setGrants(db, alice.owner, businessGrants(model));
    const aliceAccess = await Access.load(db, alice);

    const orgs = new Organizations(db);
    await orgs.create(aliceAccess, { id: 'rls-cas-org', displayName: 'RLS CAS Org', members: [] });
    await aliceAccess.refresh();
    const aliceOrg = aliceAccess.forOrganization('rls-cas-org');

    // Enforce PostgreSQL restrictive owner RLS!
    await installOwnerIsolation(db);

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

    // Initial scans under active RLS.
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

    // Two concurrent indexers race on the exact same rules under ENFORCE_OWNER_RLS=true!
    for (let round = 0; round < 6; round++) {
      const [aObj, bObj, aProc, bProc] = await Promise.all([
        indexerA.scanObjectRules(),
        indexerB.scanObjectRules(),
        indexerA.scanProcessRules(),
        indexerB.scanProcessRules(),
      ]);
      if (!aObj && !bObj && !aProc && !bProc) break;
    }

    const runs = (await db.query<{ owner: string; actor_owner: string | null; process_trigger: unknown }>(
      `SELECT owner, actor_owner, process_trigger FROM ${db.schema}.workflow_runs ORDER BY owner, (process_trigger IS NOT NULL)`,
    )).rows;
    assert.equal(runs.length, 4, 'Exactly 4 runs (private obj+proc and org obj+proc) with 0 duplicates');
    assert.equal(runs.filter(r => r.owner === alice.owner).length, 2);
    assert.equal(runs.filter(r => r.owner === 'org:rls-cas-org' && r.actor_owner === alice.owner).length, 2);

    const rules = (await db.query<{ id: string; enabled: boolean; consecutive_failures: number; error: string | null }>(
      `SELECT id, enabled, consecutive_failures, error FROM ${db.schema}.object_rules WHERE id = ANY($1::uuid[])`,
      [[privObjRule.id, orgObjRule.id, privProcRule.id, orgProcRule.id]],
    )).rows;
    assert.equal(rules.length, 4);
    for (const r of rules) {
      assert.equal(r.enabled, true);
      assert.equal(Number(r.consecutive_failures), 0);
      assert.equal(r.error, null);
    }

    // Subsequent 10 idle polls from BOTH indexers under RLS must produce 0 UPDATE object_rules.
    const tracker = instrumentObjectRuleUpdates(db);
    try {
      for (let i = 0; i < 10; i++) {
        assert.equal(await indexerA.scanOne(), false);
        assert.equal(await indexerB.scanOne(), false);
      }
      assert.equal(tracker.count(), 0, 'Idle polls under ENFORCE_OWNER_RLS=true must emit 0 UPDATE object_rules');
    } finally {
      tracker.restore();
    }
  } finally {
    try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); } finally { await db.close(); }
  }
});
