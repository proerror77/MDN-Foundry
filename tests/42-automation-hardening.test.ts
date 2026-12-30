import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { dispatchAutomation } from '../apps/indexer/dispatch.js';
import { Access, businessGrants, setGrants, syncAccountGrants } from '../packages/runtime/access.js';
import { Actions } from '../packages/runtime/actions.js';
import { initializeActionUndo } from '../packages/runtime/action-journal.js';
import { Automation, initializeAutomation } from '../packages/runtime/automation.js';
import { Effects, initializeEffects } from '../packages/runtime/effects.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { ScheduledActions } from '../packages/runtime/scheduled-actions.js';
import { initializeScenarioLifecycle } from '../packages/runtime/scenarios.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { fixture, platformRuntime, principal } from './platform-fixture.js';

async function setup() {
  const f = await fixture();
  await initializeActionUndo(f.db);
  await initializeScenarioLifecycle(f.db);
  await initializeAutomation(f.db);
  await initializeEffects(f.db);
  const document = structuredClone(f.model.document);
  document.actionTypes.push({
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
      properties: { id: { parameter: 'id' }, name: { parameter: 'name' } },
    }],
    result: { type: 'TestRecord', id: { parameter: 'id' } },
  });
  document.actionTypes.push({
    apiName: 'RenameRecord',
    description: 'Rename an existing TestRecord',
    parameters: {
      type: 'object',
      properties: {
        record: {
          type: 'object',
          properties: { type: { type: 'string' }, id: { type: 'string' } },
          required: ['type', 'id'],
          additionalProperties: false,
        },
        revision: { type: 'integer' },
        name: { type: 'string' },
      },
      required: ['record', 'revision', 'name'],
      additionalProperties: false,
    },
    objectParameters: { record: 'TestRecord' },
    submissionCriteria: [],
    rules: [{
      op: 'editObject',
      object: { parameter: 'record' },
      expectedRevision: { parameter: 'revision' },
      properties: { name: { parameter: 'name' } },
    }],
    result: { type: 'TestRecord', id: { parameter: 'record', path: ['id'] } },
  });
  const model = await f.metadata.publish(document, f.capabilities, f.publisher);
  await setGrants(f.db, principal.owner, businessGrants(model));
  const access = await Access.load(f.db, principal);
  const objects = new Objects(f.db, model, access);
  const actions = new Actions(f.db, f.capabilities.functions);
  const automation = new Automation(f.db, f.metadata, actions);
  const tasks = new Tasks(f.db, f.metadata);
  const source = { type: 'TestRecord', id: 'source' };
  await objects.create(source, { id: source.id, name: 'active' });
  const workflow = await automation.workflow(access, model, {
    name: 'Copy record',
    steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'Copied' } } }],
  });
  return { ...f, model, access, objects, actions, automation, tasks, source, workflow };
}

test('A2: object-set rule survives retryable PG conflicts and disables only after 5 consecutive non-transient failures', async () => {
  const f = await setup();
  try {
    const rule = await f.automation.rule(f.access, f.model, {
      name: 'Active records',
      workflow: f.workflow.id,
      query: { type: 'TestRecord', where: { name: 'active' } },
      enabled: true,
    });
    const originalQuery = f.db.query.bind(f.db);
    let injectedError: Error | undefined;
    f.db.query = (async (text: string, values?: unknown[], client?: any) => {
      if (injectedError && text.includes('.objects') && text.includes('SELECT')) {
        const err = injectedError;
        injectedError = undefined;
        throw err;
      }
      return originalQuery(text, values, client);
    }) as typeof f.db.query;

    const readRule = async () =>
      (await originalQuery(`SELECT enabled, status, consecutive_failures, error FROM ${f.db.schema}.object_rules WHERE id=$1`, [rule.id])).rows[0]!;
    const resetScan = async () => {
      await originalQuery(`UPDATE ${f.db.schema}.object_rules SET last_scan=NULL, match_commit=NULL WHERE id=$1`, [rule.id]);
    };

    // 1. Retryable PG serialization failure (40001) on an object-set rule MUST NOT disable or increment failures.
    injectedError = Object.assign(new Error('could not serialize access'), { code: '40001' });
    assert.equal(await f.automation.scanOne(), true);
    let state = await readRule();
    assert.equal(state.enabled, true);
    assert.equal(Number(state.consecutive_failures), 0);

    // 2. 4 consecutive non-permanent errors increment consecutive_failures without disabling.
    for (let i = 1; i <= 4; i++) {
      await resetScan();
      injectedError = new Error(`unexpected transient scan error ${i}`);
      assert.equal(await f.automation.scanOne(), true);
      state = await readRule();
      assert.equal(state.enabled, true);
      assert.equal(Number(state.consecutive_failures), i);
      assert.match(String(state.error), /scan failed/i);
    }

    // 3. A successful scan resets consecutive_failures to 0 and clears error.
    await resetScan();
    assert.equal(await f.automation.scanOne(), true);
    state = await readRule();
    assert.equal(state.enabled, true);
    assert.equal(Number(state.consecutive_failures), 0);
    assert.equal(state.error, null);

    // 4. 5 consecutive non-permanent errors disable the rule on the 5th strike.
    for (let i = 1; i <= 5; i++) {
      await resetScan();
      injectedError = new Error(`persistent non-permanent failure ${i}`);
      assert.equal(await f.automation.scanOne(), true);
      state = await readRule();
      assert.equal(Number(state.consecutive_failures), i);
      assert.equal(state.enabled, i < 5);
      assert.equal(state.status, i < 5 ? 'active' : 'disabled');
    }
  } finally {
    await f.close();
  }
});

test('A2: workflow_runs and action_effects retry transient errors with exponential backoff and support manual retry after exhaustion', async () => {
  const f = await setup();
  try {
    let applyCalls = 0;
    class TransientActions extends Actions {
      failCount = 2;
      override async apply(...args: Parameters<Actions['apply']>) {
        applyCalls++;
        if (this.failCount > 0) {
          this.failCount--;
          throw Object.assign(new Error('socket hang up'), { code: 'ECONNRESET' });
        }
        return super.apply(...args);
      }
    }
    const transientActions = new TransientActions(f.db, f.capabilities.functions);
    const automation = new Automation(f.db, f.metadata, transientActions);
    const run = await automation.run(f.access, f.model, { workflow: f.workflow.id, object: f.source, requestId: 'transient-wf' });

    const readRun = async () =>
      (await f.db.query(`SELECT state, attempts, max_attempts, available_at, error FROM ${f.db.schema}.workflow_runs WHERE id=$1`, [run.id])).rows[0]!;

    // Attempt 1 fails transiently -> back to pending with future available_at
    assert.equal(await automation.runOne(), true);
    let r = await readRun();
    assert.equal(r.state, 'pending');
    assert.equal(Number(r.attempts), 1);
    assert.ok(new Date(r.available_at).getTime() > Date.now());
    assert.match(String(r.error), /Error:ECONNRESET/);
    assert.equal(await automation.runOne(), false);

    // Attempt 2 fails transiently -> back to pending with longer backoff
    await f.db.query(`UPDATE ${f.db.schema}.workflow_runs SET available_at=now()-interval '1 second' WHERE id=$1`, [run.id]);
    assert.equal(await automation.runOne(), true);
    r = await readRun();
    assert.equal(r.state, 'pending');
    assert.equal(Number(r.attempts), 2);
    assert.ok(new Date(r.available_at).getTime() > Date.now());

    // Attempt 3 succeeds
    await f.db.query(`UPDATE ${f.db.schema}.workflow_runs SET available_at=now()-interval '1 second' WHERE id=$1`, [run.id]);
    assert.equal(await automation.runOne(), true);
    r = await readRun();
    assert.equal(r.state, 'completed');
    assert.equal(Number(r.attempts), 3);
    assert.equal(applyCalls, 3);

    // Exhausting max_attempts on action_effects transitions to failed, and manual retry recovers
    let effectFails = 3;
    const effects = new Effects(f.db, new Map([['FlakyTransient', async () => {
      if (effectFails > 0) {
        effectFails--;
        throw Object.assign(new Error('upstream timeout'), { code: 'ETIMEDOUT' });
      }
    }]]));
    await f.actions.apply(f.access, f.model, 'CopyRecord', { id: 'ef-target-1', name: 'Target' }, 'effect-transient');
    await f.db.transaction(client => effects.enqueue(client, f.access, f.model, 'CopyRecord', 'effect-transient',
      [{ name: 'Notice', handler: 'FlakyTransient', payload: {} }]));

    const readEffect = async () =>
      (await f.db.query(`SELECT id, state, attempts, max_attempts, available_at, error FROM ${f.db.schema}.action_effects WHERE request_id='effect-transient'`)).rows[0]!;

    assert.equal(await effects.runOne(), true);
    let e = await readEffect();
    assert.equal(e.state, 'pending');
    assert.equal(Number(e.attempts), 1);
    assert.ok(new Date(e.available_at).getTime() > Date.now());
    assert.match(String(e.error), /Error:ETIMEDOUT/);

    await f.db.query(`UPDATE ${f.db.schema}.action_effects SET available_at=now()-interval '1 second' WHERE id=$1`, [e.id]);
    assert.equal(await effects.runOne(), true);
    e = await readEffect();
    assert.equal(e.state, 'pending');
    assert.equal(Number(e.attempts), 2);

    await f.db.query(`UPDATE ${f.db.schema}.action_effects SET available_at=now()-interval '1 second' WHERE id=$1`, [e.id]);
    assert.equal(await effects.runOne(), true);
    e = await readEffect();
    assert.equal(e.state, 'failed');
    assert.equal(Number(e.attempts), 3);

    // Manual retry resets attempts and completes
    await effects.retry(f.access, e.id);
    assert.equal(await effects.runOne(), true);
    e = await readEffect();
    assert.equal(e.state, 'completed');
    assert.equal(Number(e.attempts), 1);
  } finally {
    await f.close();
  }
});

test('A3: poison-pill expired leases dead-letter at max_attempts across workflow_runs, action_effects, and tasks', async () => {
  const f = await setup();
  try {
    // 1. workflow_runs poison pill
    const run = await f.automation.run(f.access, f.model, { workflow: f.workflow.id, object: f.source, requestId: 'poison-wf' });
    await f.db.query(
      `UPDATE ${f.db.schema}.workflow_runs SET state='working', token=$2, lease_until=now()-interval '5 minutes', attempts=max_attempts WHERE id=$1`,
      [run.id, randomUUID()],
    );
    assert.equal(await f.automation.runOne(), false);
    const deadRun = (await f.db.query(`SELECT state, error FROM ${f.db.schema}.workflow_runs WHERE id=$1`, [run.id])).rows[0]!;
    assert.equal(deadRun.state, 'failed');
    assert.match(String(deadRun.error), /dead-lettered|max attempts/i);

    // 2. action_effects poison pill
    const effects = new Effects(f.db, new Map([['Noop', async () => {}]]));
    await f.actions.apply(f.access, f.model, 'CopyRecord', { id: 'ef-poison-1', name: 'Poison' }, 'poison-effect');
    await f.db.transaction(client => effects.enqueue(client, f.access, f.model, 'CopyRecord', 'poison-effect',
      [{ name: 'Notice', handler: 'Noop', payload: {} }]));
    await f.db.query(
      `UPDATE ${f.db.schema}.action_effects SET state='working', token=$1, lease_until=now()-interval '5 minutes', attempts=max_attempts WHERE request_id='poison-effect'`,
      [randomUUID()],
    );
    assert.equal(await effects.runOne(), false);
    const deadEffect = (await f.db.query(`SELECT state, error FROM ${f.db.schema}.action_effects WHERE request_id='poison-effect'`)).rows[0]!;
    assert.equal(deadEffect.state, 'failed');
    assert.match(String(deadEffect.error), /dead-lettered|max attempts/i);

    // 3. tasks poison pill
    const task = await f.tasks.submit(principal, { requestId: 'poison-task', message: 'Check status' });
    await f.db.query(
      `UPDATE ${f.db.schema}.tasks SET state='working', token=$2, lease_until=now()-interval '5 minutes', attempts=max_attempts WHERE id=$1`,
      [task.id, randomUUID()],
    );
    assert.equal(await f.tasks.claim(), undefined);
    const deadTask = (await f.db.query(`SELECT state, error FROM ${f.db.schema}.tasks WHERE id=$1`, [task.id])).rows[0]!;
    assert.equal(deadTask.state, 'failed');
    assert.match(String(deadTask.error), /dead-lettered|max attempts/i);
  } finally {
    await f.close();
  }
});

test('A3: trigger_depth recursion guard halts self-triggering rule/workflow cycles at depth 8', async () => {
  const f = await setup();
  try {
    const wfPing = await f.automation.workflow(f.access, f.model, {
      name: 'Set pong',
      steps: [{ name: 'Rename', action: 'RenameRecord', input: { record: { object: true }, revision: { property: '$revision' }, name: { literal: 'pong' } } }],
    });
    const wfPong = await f.automation.workflow(f.access, f.model, {
      name: 'Set ping',
      steps: [{ name: 'Rename', action: 'RenameRecord', input: { record: { object: true }, revision: { property: '$revision' }, name: { literal: 'ping' } } }],
    });
    const rulePing = await f.automation.rule(f.access, f.model, {
      name: 'On ping',
      workflow: wfPing.id,
      query: { type: 'TestRecord', where: { name: 'ping' } },
      enabled: true,
      cooldownSeconds: 0, // Exercise MAX_TRIGGER_DEPTH=8 rapid ping-pong without per-target cooldown.
    });
    const rulePong = await f.automation.rule(f.access, f.model, {
      name: 'On pong',
      workflow: wfPong.id,
      query: { type: 'TestRecord', where: { name: 'pong' } },
      enabled: true,
      cooldownSeconds: 0, // Exercise MAX_TRIGGER_DEPTH=8 rapid ping-pong without per-target cooldown.
    });
    const loopObj = { type: 'TestRecord', id: 'loop-record' };
    await f.objects.create(loopObj, { id: loopObj.id, name: 'ping' });

    for (let i = 0; i < 20; i++) {
      await f.db.query(`UPDATE ${f.db.schema}.object_rules SET last_scan=NULL WHERE id IN ($1,$2)`, [rulePing.id, rulePong.id]);
      await f.automation.scanOne();
      await f.automation.scanOne();
      while (await f.automation.runOne()) { /* drain */ }
    }
    const runs = (await f.db.query(`SELECT trigger_depth, state FROM ${f.db.schema}.workflow_runs ORDER BY trigger_depth`)).rows;
    assert.equal(runs.length, 9); // depths 0..8 inclusive
    assert.equal(Math.max(...runs.map(r => Number(r.trigger_depth))), 8);
    assert.ok(runs.every(r => r.state === 'completed'));
  } finally {
    await f.close();
  }
});

test('A3: per-owner fairness prevents a single owner from starving other owners in workflow_runs and action_effects', async () => {
  const f = await setup();
  try {
    const ownerB = { ...principal, owner: 'owner-b' };
    await setGrants(f.db, ownerB.owner, businessGrants(f.model));
    const accessB = await Access.load(f.db, ownerB);
    const objectsB = new Objects(f.db, f.model, accessB);
    const sourceB = { type: 'TestRecord', id: 'source-b' };
    await objectsB.create(sourceB, { id: sourceB.id, name: 'owner-b-record' });
    const wfB = await f.automation.workflow(accessB, f.model, {
      name: 'Copy B',
      steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { literal: 'b-copy' }, name: { literal: 'B' } } }],
    });

    const wfA1 = await f.automation.workflow(f.access, f.model, {
      name: 'Copy A1',
      steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { literal: 'a-copy-1' }, name: { literal: 'A1' } } }],
    });
    const wfA2 = await f.automation.workflow(f.access, f.model, {
      name: 'Copy A2',
      steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { literal: 'a-copy-2' }, name: { literal: 'A2' } } }],
    });
    const wfA3 = await f.automation.workflow(f.access, f.model, {
      name: 'Copy A3',
      steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { literal: 'a-copy-3' }, name: { literal: 'A3' } } }],
    });
    await f.automation.run(f.access, f.model, { workflow: wfA1.id, object: f.source, requestId: 'fair-a1' });
    await f.automation.run(f.access, f.model, { workflow: wfA2.id, object: f.source, requestId: 'fair-a2' });
    await f.automation.run(f.access, f.model, { workflow: wfA3.id, object: f.source, requestId: 'fair-a3' });
    await f.automation.run(accessB, f.model, { workflow: wfB.id, object: sourceB, requestId: 'fair-b1' });

    const runOrder: string[] = [];
    for (let i = 0; i < 4; i++) {
      assert.equal(await f.automation.runOne(), true);
      const latest = (await f.db.query(
        `SELECT owner FROM ${f.db.schema}.workflow_runs WHERE state='completed' ORDER BY updated_at DESC LIMIT 1`,
      )).rows[0]!;
      runOrder.push(String(latest.owner));
    }
    assert.deepEqual(runOrder, [principal.owner, ownerB.owner, principal.owner, principal.owner]);

    const effectOrder: string[] = [];
    const effects = new Effects(f.db, new Map([['RecordOwner', async (_payload, ctx) => {
      effectOrder.push(ctx.principal.owner);
    }]]));
    for (const [idx, reqId] of ['ef-a1', 'ef-a2', 'ef-a3'].entries()) {
      await f.actions.apply(f.access, f.model, 'CopyRecord', { id: `ef-rec-a-${idx}`, name: `A-${idx}` }, reqId);
      await f.db.transaction(client => effects.enqueue(client, f.access, f.model, 'CopyRecord', reqId,
        [{ name: 'Notice', handler: 'RecordOwner', payload: {} }]));
    }
    await f.actions.apply(accessB, f.model, 'CopyRecord', { id: 'ef-rec-b-1', name: 'B-1' }, 'ef-b1');
    await f.db.transaction(client => effects.enqueue(client, accessB, f.model, 'CopyRecord', 'ef-b1',
      [{ name: 'Notice', handler: 'RecordOwner', payload: {} }]));

    while (await effects.runOne()) { /* drain */ }
    assert.deepEqual(effectOrder, [principal.owner, ownerB.owner, principal.owner, principal.owner]);
  } finally {
    await f.close();
  }
});

test('A3 & A4: dispatchAutomation supports configurable concurrency and PostgreSQL LISTEN wakeup', async () => {
  const f = await setup();
  try {
    const controller = new AbortController();
    let inFlight = 0, peak = 0, remaining = 3;
    let allStarted!: () => void, release!: () => void;
    const started = new Promise<void>(resolve => { allStarted = resolve; });
    const gate = new Promise<void>(resolve => { release = resolve; });
    const dispatch = dispatchAutomation({
      cleanup: async () => ({ more: false }),
      scans: [async () => false],
      run: async () => {
        if (remaining <= 0) return false;
        remaining--;
        inFlight++;
        peak = Math.max(peak, inFlight);
        if (peak === 3) allStarted();
        await gate;
        inFlight--;
        return true;
      },
    }, controller.signal, 50, { concurrency: 3 });
    try {
      await Promise.race([started, delay(2000).then(() => { throw new Error('Expected 3 concurrent runners'); })]);
      assert.equal(peak, 3);
    } finally {
      release();
      controller.abort();
      await dispatch;
    }

    const listenController = new AbortController();
    let woke!: () => void;
    const woken = new Promise<void>(resolve => { woke = resolve; });
    const listenDispatch = dispatchAutomation({
      cleanup: async () => ({ more: false }),
      scans: [async () => false],
      run: async (sig) => {
        const ran = await f.automation.runOne(sig);
        if (ran) woke();
        return ran;
      },
      pool: f.db.pool,
    }, listenController.signal, 60000);
    try {
      await delay(50);
      const startedAt = performance.now();
      await f.automation.run(f.access, f.model, { workflow: f.workflow.id, object: f.source, requestId: 'notify-wake' });
      await Promise.race([woken, delay(15000).then(() => { throw new Error('LISTEN did not wake idle runner'); })]);
      assert.ok(performance.now() - startedAt < 15000);
    } finally {
      listenController.abort();
      await listenDispatch;
    }
  } finally {
    await f.close();
  }
});

test('A4: scanRule, executeRun, and Effects.runOne emit sanitized structured JSON error logs without leaking secrets', async () => {
  const f = await setup();
  const captured: string[] = [];
  const origError = console.error;
  console.error = (...args: unknown[]) => { captured.push(args.map(String).join(' ')); };
  try {
    class LeakyActions extends Actions {
      override async apply(): Promise<never> {
        throw new Error('Upstream failed with Bearer super-secret-token-xyz and password=hunter2');
      }
    }
    const automation = new Automation(f.db, f.metadata, new LeakyActions(f.db, f.capabilities.functions));
    const run = await automation.run(f.access, f.model, { workflow: f.workflow.id, object: f.source, requestId: 'leaky-wf' });
    await automation.runOne();
    const runRow = (await f.db.query(`SELECT state, error FROM ${f.db.schema}.workflow_runs WHERE id=$1`, [run.id])).rows[0]!;
    assert.equal(runRow.state, 'failed');
    assert.doesNotMatch(String(runRow.error), /super-secret-token-xyz|hunter2/);
    assert.match(String(runRow.error), /\[Error\]/);

    const effects = new Effects(f.db, new Map([['LeakyEffect', async () => {
      throw new Error('Webhook rejected token=topsecret999');
    }]]));
    await f.actions.apply(f.access, f.model, 'CopyRecord', { id: 'leaky-target', name: 'Leaky' }, 'leaky-ef');
    await f.db.transaction(client => effects.enqueue(client, f.access, f.model, 'CopyRecord', 'leaky-ef',
      [{ name: 'Notice', handler: 'LeakyEffect', payload: {} }]));
    await effects.runOne();
    const efRow = (await f.db.query(`SELECT state, error FROM ${f.db.schema}.action_effects WHERE request_id='leaky-ef'`)).rows[0]!;
    assert.equal(efRow.state, 'failed');
    assert.doesNotMatch(String(efRow.error), /topsecret999/);
    assert.match(String(efRow.error), /\[Error\]/);

    const parsed = captured.map(line => JSON.parse(line));
    const wfLog = parsed.find(entry => entry.event === 'workflow_run_error');
    const efLog = parsed.find(entry => entry.event === 'effect_delivery_error');
    assert.ok(wfLog);
    assert.equal(wfLog.workflowRunId, run.id);
    assert.doesNotMatch(wfLog.message, /super-secret-token-xyz|hunter2/);
    assert.match(wfLog.message, /\[REDACTED\]/);
    assert.ok(efLog);
    assert.doesNotMatch(efLog.message, /topsecret999/);
    assert.match(efLog.message, /\[REDACTED\]/);
  } finally {
    console.error = origError;
    await f.close();
  }
});

test('A5: object_rules and workflow_runs persist and restore memberAccess; ScheduledActions.promoteOne transitions all failed/expired schedules', async () => {
  const f = await setup();
  try {
    // 1. memberAccess persistence across rule -> scan -> workflow_run -> executeRun (uses Eigos businessOntology)
    const eigosDoc = structuredClone(f.model.document);
    eigosDoc.id = 'Eigos';
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'Eigos', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const eigosMetadata = new Metadata(f.db, 'Eigos');
    const eigosRuntime = platformRuntime(f.db);
    const eigosModel = await eigosMetadata.publish(eigosDoc, eigosRuntime, f.publisher);
    await setGrants(f.db, principal.owner, [...businessGrants(f.model), ...businessGrants(eigosModel)]);
    const eigosAccess = await Access.load(f.db, principal);
    await new Objects(f.db, eigosModel, eigosAccess).create({ type: 'TestRecord', id: 'eigos-src' }, { id: 'eigos-src', name: 'active' });

    await f.db.query(
      `INSERT INTO ${f.db.schema}.accounts(owner,status,approved_at) VALUES($1,'active',now()) ON CONFLICT(owner) DO UPDATE SET status='active',approved_at=now(),revoked_at=NULL`,
      [principal.owner],
    );
    await syncAccountGrants(f.db, eigosModel);
    await setGrants(f.db, 'account-actions:' + principal.owner, [
      { resource: 'Eigos/action/CopyRecord', permission: 'apply_action' },
      { resource: 'Eigos/action/CopyRecord', permission: 'view_definition' },
      { resource: 'Eigos/object/TestRecord', permission: 'view_objects' },
      { resource: 'Eigos/object/TestRecord', permission: 'view_definition' },
    ]);
    const memberPrincipal = { ...principal, memberAccess: true as const };
    const memberAccess = await Access.load(f.db, memberPrincipal);
    let observedMemberAccess: boolean | undefined;
    class SpyActions extends Actions {
      override async apply(access: Access, ...rest: [any, any, any, any, any, any, any, any, any]) {
        observedMemberAccess = access.principal.memberAccess;
        return super.apply(access, ...rest);
      }
    }
    const automation = new Automation(f.db, eigosMetadata, new SpyActions(f.db, eigosRuntime.functions));
    const eigosWf = await automation.workflow(eigosAccess, eigosModel, {
      name: 'Member copy',
      steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' }, name: { literal: 'Copied' } } }],
    });
    const rule = await automation.rule(memberAccess, eigosModel, {
      name: 'Member rule',
      workflow: eigosWf.id,
      query: { type: 'TestRecord', where: { name: 'active' } },
      enabled: true,
    });
    const storedRule = (await f.db.query(`SELECT scopes FROM ${f.db.schema}.object_rules WHERE id=$1`, [rule.id])).rows[0]!;
    assert.equal(storedRule.scopes.memberAccess, true);

    assert.equal(await automation.scanOne(), true);
    const storedRun = (await f.db.query(`SELECT scopes FROM ${f.db.schema}.workflow_runs`)).rows[0]!;
    assert.equal(storedRun.scopes.memberAccess, true);

    assert.equal(await automation.runOne(), true);
    assert.equal(observedMemberAccess, true);

    // 2. ScheduledActions.promoteOne transitions failed & expired schedules even without a registered terminal handler
    const schedules = new ScheduledActions(f.db, f.metadata);
    const now = Date.now();
    await f.db.transaction(async client => {
      const graph = new Objects(f.db, f.model, f.access, client);
      await schedules.enqueue(graph, {
        id: 'sched-failed-no-handler',
        action: 'CopyRecord',
        arguments: { id: 'sched-copy-1', name: 'One' },
        runAt: new Date(now - 1000).toISOString(),
        deadline: new Date(now + 60000).toISOString(),
      });
      await schedules.enqueue(graph, {
        id: 'sched-expired-no-handler',
        action: 'CopyRecord',
        arguments: { id: 'sched-copy-2', name: 'Two' },
        runAt: new Date(now - 1000).toISOString(),
        deadline: new Date(now + 60000).toISOString(),
      });
    });
    assert.equal(await schedules.promoteOne(), true);
    assert.equal(await schedules.promoteOne(), true);

    const rows = (await f.db.query(`SELECT id, task_id FROM ${f.db.schema}.scheduled_actions ORDER BY id`)).rows;
    const failedSched = rows.find(r => r.id === 'sched-failed-no-handler')!;
    const expiredSched = rows.find(r => r.id === 'sched-expired-no-handler')!;
    await f.db.query(`UPDATE ${f.db.schema}.tasks SET state='failed', error='boom' WHERE id=$1`, [failedSched.task_id]);
    await f.db.query(`UPDATE ${f.db.schema}.tasks SET state='canceled' WHERE id=$1`, [expiredSched.task_id]);
    await f.db.query(`UPDATE ${f.db.schema}.scheduled_actions SET deadline=now()-interval '1 second' WHERE id=$1`, [expiredSched.id]);

    await schedules.promoteOne();
    const after = (await f.db.query(`SELECT id, state FROM ${f.db.schema}.scheduled_actions ORDER BY id`)).rows;
    assert.equal(after.find(r => r.id === 'sched-failed-no-handler')!.state, 'blocked');
    assert.equal(after.find(r => r.id === 'sched-expired-no-handler')!.state, 'expired');
  } finally {
    await f.close();
  }
});

test('A1: object-set rule with onRemoved triggers once when a matched object leaves the set and again on re-entry/re-removal', async () => {
  const f = await setup();
  try {
    const rule = await f.automation.rule(f.access, f.model, {
      name: 'Track active records',
      workflow: f.workflow.id,
      query: { type: 'TestRecord', where: { name: 'active' } },
      onRemoved: true,
      enabled: true,
      cooldownSeconds: 0, // Exercise sub-second re-entry/removal transitions without per-target cooldown.
    });
    const resetScan = () => f.db.query(`UPDATE ${f.db.schema}.object_rules SET last_scan=NULL WHERE id=$1`, [rule.id]);
    const runCount = async () => Number((await f.db.query(`SELECT count(*)::int AS c FROM ${f.db.schema}.workflow_runs`)).rows[0]!.c);

    // Scan 1: object enters set -> 1 run
    assert.equal(await f.automation.scanOne(), true);
    assert.equal(await runCount(), 1);

    // Scan 2: still in set -> no new run
    await resetScan();
    assert.equal(await f.automation.scanOne(), true);
    assert.equal(await runCount(), 1);

    // Object leaves set -> Scan 3 triggers onRemoved -> 2 runs
    await f.objects.edit(f.source, 1, { name: 'archived' });
    await resetScan();
    assert.equal(await f.automation.scanOne(), true);
    assert.equal(await runCount(), 2);

    // Scan 4: still outside set -> MUST NOT re-trigger onRemoved
    await resetScan();
    assert.equal(await f.automation.scanOne(), true);
    assert.equal(await runCount(), 2);

    // Re-enter set -> Scan 5 triggers entry (3 runs); leave again -> Scan 6 triggers removal (4 runs)
    await f.objects.edit(f.source, 2, { name: 'active' });
    await resetScan();
    assert.equal(await f.automation.scanOne(), true);
    assert.equal(await runCount(), 3);

    await f.objects.edit(f.source, 3, { name: 'archived' });
    await resetScan();
    assert.equal(await f.automation.scanOne(), true);
    assert.equal(await runCount(), 4);
  } finally {
    await f.close();
  }
});
