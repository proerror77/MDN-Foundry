import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { boundedReads, createBoundedReadsScope, FUNCTION_READ_CONCURRENCY, withScenarioEvaluation } from '../packages/runtime/functions.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { ScenarioEvaluations } from '../packages/runtime/scenario-evaluation.js';

function testDatabase(prefix: string) {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');
  return new Database(url, `${prefix}_${randomUUID().replaceAll('-', '')}`);
}

/** Counts how many statements a connection has been asked to run and not yet finished. */
function watchConnection(client: { query: (...args: never[]) => unknown }) {
  const original = client.query;
  let active = 0;
  let peak = 0;
  client.query = function (this: unknown, ...args: never[]) {
    active += 1;
    peak = Math.max(peak, active);
    return Promise.resolve(original.apply(this, args)).finally(() => { active -= 1; });
  } as typeof client.query;
  return { peak: () => peak, restore: () => { client.query = original; } };
}

test('statements issued together on one transaction run one at a time, in call order', async () => {
  const db = testDatabase('eigos_turns');
  try {
    const finished: number[] = [];
    const values = await db.transaction(async client => {
      const watched = watchConnection(client);
      try {
        const results = await Promise.all(Array.from({ length: 12 }, (_, i) =>
          db.query<{ i: number }>('SELECT $1::int AS i, pg_sleep(0.005)', [i], client).then(result => {
            finished.push(i);
            return result.rows[0]!.i;
          })));
        // pg used to receive all twelve at once and queue them itself, which it deprecates.
        assert.equal(watched.peak(), 1);
        return results;
      } finally {
        watched.restore();
      }
    });
    assert.deepEqual(values, [...Array(12).keys()]);
    assert.deepEqual(finished, [...Array(12).keys()]);
  } finally {
    await db.close();
  }
});

test('a failing transaction rolls back the statements still queued on its connection', async () => {
  const db = testDatabase('eigos_turns');
  await db.query(`CREATE SCHEMA ${db.schema}; CREATE TABLE ${db.schema}.marks(id int)`);
  try {
    await assert.rejects(db.transaction(async client => {
      void db.query('SELECT pg_sleep(0.05)', [], client);
      void db.query(`INSERT INTO ${db.schema}.marks VALUES (1)`, [], client);
      throw new Error('handler failed');
    }), /handler failed/);
    // The rollback waits for the queued insert, so the insert never commits on its own.
    const { rows } = await db.query<{ n: number }>(`SELECT count(*)::int AS n FROM ${db.schema}.marks`);
    assert.equal(rows[0]!.n, 0);
  } finally {
    await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`).catch(() => {});
    await db.close();
  }
});

test('a bounded graph runs at most four asynchronous calls at once and passes everything else through', async () => {
  class Graph {
    active = 0;
    peak = 0;
    get owner() { return 'owner-1'; }
    label(id: string) { return `object ${id}`; }
    async read(id: string) {
      this.active += 1;
      this.peak = Math.max(this.peak, this.active);
      await delay(2);
      this.active -= 1;
      return this.label(id);
    }
    // The graph's own calls are not counted against the bound, so a call never waits on a turn it holds.
    async follow(id: string) { return [await this.read(id), await this.read(`${id}/next`)]; }
    async fail(): Promise<never> { await delay(1); throw new Error('read failed'); }
  }
  const graph = new Graph();
  const bounded = boundedReads(graph);
  assert.ok(bounded instanceof Graph);
  assert.equal(bounded.owner, 'owner-1');
  assert.equal(bounded.label('x'), 'object x');
  assert.equal(bounded.label, bounded.label);
  assert.equal(bounded.read, bounded.read);
  assert.equal(boundedReads(bounded), bounded);

  const reads = await Promise.all(Array.from({ length: 40 }, (_, i) => bounded.read(String(i))));
  assert.deepEqual(reads, Array.from({ length: 40 }, (_, i) => `object ${i}`));
  assert.equal(graph.peak, FUNCTION_READ_CONCURRENCY);

  // Failed calls give their turn back.
  await Promise.all(Array.from({ length: 8 }, () => assert.rejects(bounded.fail(), /read failed/)));
  graph.peak = 0;
  const followed = await Promise.all(Array.from({ length: 10 }, (_, i) => bounded.follow(String(i))));
  assert.equal(followed.length, 10);
  assert.equal(graph.peak, FUNCTION_READ_CONCURRENCY);

  // A frozen own method comes back as it is, as a proxy must return it.
  const frozen = new Graph();
  const fixed = async () => 'fixed';
  Object.defineProperty(frozen, 'read', { value: fixed });
  assert.equal(boundedReads(frozen).read, fixed);
});

test('a JavaScript Function that fans out over every object reads at most four at once', async () => {
  const definition: OntologyDocument = {
    id: 'FanOutLab',
    version: '1',
    objectTypes: [{
      apiName: 'Item', displayName: 'Item', description: 'Item', primaryKey: 'id', titleProperty: 'id',
      properties: { id: { description: 'ID', schema: { type: 'string' }, required: true } }, interfaces: {},
    }],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [{ apiName: 'ReadEveryItem', description: 'Reads every item at once', parameters: { type: 'object' }, returns: { type: 'object' } }],
    dataSources: [],
  };
  const db = testDatabase('eigos_fanout');
  try {
    await initializeDatabase(db);
    const capabilities = assembleRuntime(db, definition.functionTypes, new Map([['ReadEveryItem', async (_input, context) => {
      const items = await Promise.all(Array.from({ length: 30 }, (_, i) => context.objects.read({ type: 'Item', id: String(i) })));
      return { count: items.length };
    }]]), new Map(), {});
    await setGrants(db, 'publisher', [{ resource: definition.id, permission: 'manage_definition' }]);
    const model = await new Metadata(db, definition.id).publish(definition, capabilities, await Access.load(db, { owner: 'publisher', scopes: [] }));
    const owner = { owner: 'fan-out-owner', scopes: ['ontology:read', 'ontology:write'] };
    await setGrants(db, owner.owner, businessGrants(model));
    const access = await Access.load(db, owner);
    const graph = new Objects(db, model, access);
    let active = 0;
    let peak = 0;
    // As the engine wraps the methods of an object-scoped graph: an own, writable property.
    Object.defineProperty(graph, 'read', {
      configurable: true,
      writable: true,
      value: async (ref: { type: string; id: string }) => {
        active += 1;
        peak = Math.max(peak, active);
        await delay(3);
        active -= 1;
        return { ref, revision: 1, properties: { id: ref.id } };
      },
    });
    const result = await capabilities.functions.invoke(model, 'ReadEveryItem', {}, {
      principal: access.principal, objects: graph, signal: new AbortController().signal,
    });
    assert.deepEqual(result, { count: 30 });
    assert.equal(peak, FUNCTION_READ_CONCURRENCY);
  } finally {
    await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`).catch(() => {});
    await db.close();
  }
});

function deferred() {
  let resolve!: () => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<void>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

test('createBoundedReadsScope cancels unstarted queued reads, drains active reads, and isolates nested scopes', async () => {
  const started: string[] = [];
  const finished: string[] = [];
  const gates = new Map<string, ReturnType<typeof deferred>>();
  class Graph {
    async read(id: string) {
      started.push(id);
      if (id === '1') throw new Error('boom-1');
      const gate = gates.get(id);
      if (gate) await gate.promise;
      finished.push(id);
      return `item:${id}`;
    }
  }
  const graph = new Graph();
  for (const id of ['0', '2', '3']) gates.set(id, deferred());

  const scope = createBoundedReadsScope(graph, FUNCTION_READ_CONCURRENCY);
  const fanOut = Promise.all(Array.from({ length: 24 }, (_, i) => scope.objects.read(String(i))));
  await assert.rejects(fanOut, /boom-1/);

  // Close the scope while 0, 2, 3 are still active and 4..23 were queued.
  let closed = false;
  const closing = scope.close().then(() => { closed = true; });
  await delay(5);
  assert.equal(closed, false, 'close() must wait for active in-flight reads to settle');
  assert.deepEqual(started, ['0', '1', '2', '3'], 'zero unstarted queued reads may start after early rejection');

  // Releasing the active in-flight reads allows close() to settle.
  gates.get('0')!.resolve();
  gates.get('2')!.resolve();
  gates.get('3')!.resolve();
  await closing;
  assert.equal(closed, true);
  assert.deepEqual(finished.sort(), ['0', '2', '3']);
  assert.deepEqual(started, ['0', '1', '2', '3']);

  // Any read attempted after close() rejects immediately without touching the underlying graph.
  await assert.rejects(scope.objects.read('after-close'), /invocation ended/);
  assert.deepEqual(started, ['0', '1', '2', '3']);

  // Nested invocation scopes share concurrency limits, but closing an inner scope keeps the outer scope open.
  const outer = createBoundedReadsScope(graph, FUNCTION_READ_CONCURRENCY);
  const inner = createBoundedReadsScope(outer.objects, FUNCTION_READ_CONCURRENCY);
  gates.set('inner-0', deferred());
  gates.set('inner-2', deferred());
  gates.set('inner-3', deferred());
  const innerReads = Promise.all([
    inner.objects.read('inner-0'),
    inner.objects.read('1'),
    inner.objects.read('inner-2'),
    inner.objects.read('inner-3'),
    inner.objects.read('inner-queued'),
  ]);
  await assert.rejects(innerReads, /boom-1/);
  const innerClose = inner.close();
  gates.get('inner-0')!.resolve();
  gates.get('inner-2')!.resolve();
  gates.get('inner-3')!.resolve();
  await innerClose;
  assert.equal(started.includes('inner-queued'), false);
  assert.equal(await outer.objects.read('outer-still-open'), 'item:outer-still-open');
  await outer.close();
});

test('Functions.invoke cancels unstarted queued reads and drains active reads strictly before outer finally rollback runs', async () => {
  const definition: OntologyDocument = {
    id: 'DrainOrderLab',
    version: '1',
    objectTypes: [{
      apiName: 'Item', displayName: 'Item', description: 'Item', primaryKey: 'id', titleProperty: 'id',
      properties: { id: { description: 'ID', schema: { type: 'string' }, required: true } }, interfaces: {},
    }],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [{ apiName: 'FailingFanOut', description: 'Fails mid-fan-out', parameters: { type: 'object' }, returns: { type: 'object' } }],
    dataSources: [],
  };
  const db = testDatabase('eigos_drain_order');
  try {
    await initializeDatabase(db);
    const capabilities = assembleRuntime(db, definition.functionTypes, new Map([['FailingFanOut', async (_input, context) => {
      const items = await Promise.all(Array.from({ length: 24 }, (_, i) => context.objects.read({ type: 'Item', id: String(i) })));
      return { count: items.length };
    }]]), new Map(), {});
    await setGrants(db, 'publisher', [{ resource: definition.id, permission: 'manage_definition' }]);
    const model = await new Metadata(db, definition.id).publish(definition, capabilities, await Access.load(db, { owner: 'publisher', scopes: [] }));
    const owner = { owner: 'drain-owner', scopes: ['ontology:read', 'ontology:write'] };
    await setGrants(db, owner.owner, businessGrants(model));
    const access = await Access.load(db, owner);
    const graph = new Objects(db, model, access);

    const startedIds: string[] = [];
    const events: string[] = [];
    const releaseActive = deferred();
    let activeStartedCount = 0;
    const allInitialStarted = deferred();

    Object.defineProperty(graph, 'read', {
      configurable: true,
      writable: true,
      value: async (ref: { type: string; id: string }) => {
        startedIds.push(ref.id);
        activeStartedCount += 1;
        if (activeStartedCount === FUNCTION_READ_CONCURRENCY) allInitialStarted.resolve();
        if (ref.id === '1') {
          await allInitialStarted.promise;
          events.push('reject:1');
          throw new Error('read-1 failed');
        }
        await releaseActive.promise;
        events.push(`finish:${ref.id}`);
        return { ref, revision: 1, properties: { id: ref.id } };
      },
    });

    let rollbackRan = false;
    const invocation = (async () => {
      try {
        await capabilities.functions.invoke(model, 'FailingFanOut', {}, {
          principal: access.principal, objects: graph, signal: new AbortController().signal,
        });
      } finally {
        rollbackRan = true;
        events.push('outer:rollback');
      }
    })();

    await allInitialStarted.promise;
    // Give the rejection microtasks and event loop a chance to settle while active reads are still blocked.
    await delay(15);
    assert.equal(rollbackRan, false, 'outer rollback/finally must not run while active reads are still in-flight');
    assert.deepEqual(startedIds, ['0', '1', '2', '3'], 'zero unstarted queued reads may start after Promise.all rejects');

    releaseActive.resolve();
    await assert.rejects(invocation, /read-1 failed/);
    assert.equal(rollbackRan, true);
    assert.deepEqual(startedIds, ['0', '1', '2', '3']);
    const rollbackIdx = events.indexOf('outer:rollback');
    assert.ok(rollbackIdx > 0);
    for (const id of ['0', '2', '3']) {
      const finishIdx = events.indexOf(`finish:${id}`);
      assert.ok(finishIdx >= 0 && finishIdx < rollbackIdx, `active read ${id} must finish strictly before outer rollback`);
    }
  } finally {
    await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`).catch(() => {});
    await db.close();
  }
});

test('Postgres transaction/savepoint rollback and connection reuse see zero queries after a failing fan-out Function exits', async () => {
  const definition: OntologyDocument = {
    id: 'SavepointDrainLab',
    version: '1',
    objectTypes: [{
      apiName: 'Item', displayName: 'Item', description: 'Item', primaryKey: 'id', titleProperty: 'id',
      properties: { id: { description: 'ID', schema: { type: 'string' }, required: true } }, interfaces: {},
    }],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [
      { apiName: 'FailingTrialFanOut', description: 'Fans out over objects and rejects early', parameters: { type: 'object' }, returns: { type: 'object' } },
      { apiName: 'HealthyCheck', description: 'Reads one existing item', parameters: { type: 'object' }, returns: { type: 'object' } },
    ],
    dataSources: [],
  };
  const db = testDatabase('eigos_savepoint_drain');
  try {
    await initializeDatabase(db);
    const startedReads: string[] = [];
    const queriesAfterSavepointRollback: string[] = [];
    const queriesAfterConnectionRelease: string[] = [];

    const capabilities = assembleRuntime(db, definition.functionTypes, new Map([
      ['FailingTrialFanOut', withScenarioEvaluation(async (_input, context) => {
        const rows = await Promise.all(Array.from({ length: 20 }, (_, i) =>
          context.objects.read({ type: 'Item', id: i === 1 ? 'missing-item' : `item-${i}` })));
        return { total: rows.length };
      })],
      ['HealthyCheck', withScenarioEvaluation(async (_input, context) => {
        const item = await context.objects.read({ type: 'Item', id: 'item-0' });
        return { id: item.properties.id };
      })],
    ]), new Map(), {});

    await setGrants(db, 'publisher', [{ resource: definition.id, permission: 'manage_definition' }]);
    const model = await new Metadata(db, definition.id).publish(definition, capabilities, await Access.load(db, { owner: 'publisher', scopes: [] }));
    const owner = { owner: 'sp-drain-owner', scopes: ['ontology:read', 'ontology:write'] };
    await setGrants(db, owner.owner, businessGrants(model));
    const access = await Access.load(db, owner);
    const liveObjects = new Objects(db, model, access);
    for (let i = 0; i < 20; i++) {
      if (i === 1) continue; // missing-item triggers deterministic NotFound rejection
      await liveObjects.create({ type: 'Item', id: `item-${i}` }, { id: `item-${i}` });
    }

    // Part 1: Explicit PG SAVEPOINT + connection reuse verification.
    let capturedClient: unknown;
    let savepointRolledBack = false;
    let txReleased = false;
    const txResult = await db.withOwner(owner.owner, () => db.transaction(async rawClient => {
      capturedClient = rawClient;
      const origQuery = rawClient.query.bind(rawClient);
      let recordingFunctionQueries = true;
      const wrappedClient = {
        query: ((text: string, values?: unknown[]) => {
          if (recordingFunctionQueries && savepointRolledBack && typeof text === 'string' && !text.includes('SAVEPOINT') && text !== 'COMMIT' && text !== 'ROLLBACK') {
            queriesAfterSavepointRollback.push(text);
          }
          if (txReleased && typeof text === 'string') {
            queriesAfterConnectionRelease.push(text);
          }
          return origQuery(text, values);
        }) as typeof rawClient.query,
      };
      db.aliasConnection(wrappedClient, rawClient);

      await db.query('SAVEPOINT scenario_variant', [], wrappedClient);
      const graph = new Objects(db, model, access, wrappedClient);
      const realRead = graph.read.bind(graph);
      Object.defineProperty(graph, 'read', {
        configurable: true,
        writable: true,
        value: async (ref: { type: string; id: string }) => {
          startedReads.push(ref.id);
          if (ref.id !== 'missing-item') {
            // Simulate a multi-statement read that stays active across the early rejection.
            await db.query('SELECT pg_sleep(0.02)', [], wrappedClient);
          }
          return realRead(ref);
        },
      });

      try {
        await assert.rejects(
          capabilities.functions.invoke(model, 'FailingTrialFanOut', {}, {
            principal: access.principal,
            objects: graph,
            signal: new AbortController().signal,
            scenarioEvaluation: { client: wrappedClient, evaluatedAt: Date.now() },
          }),
          /Object is unavailable/,
        );
      } finally {
        savepointRolledBack = true;
        await db.query('ROLLBACK TO SAVEPOINT scenario_variant', [], wrappedClient);
        await db.query('RELEASE SAVEPOINT scenario_variant', [], wrappedClient);
      }
      recordingFunctionQueries = false;
      // The transaction connection remains completely healthy after savepoint rollback.
      const check = await db.query<{ ok: number }>('SELECT 1 AS ok', [], wrappedClient);
      return check.rows[0]!.ok;
    }));
    txReleased = true;
    assert.equal(txResult, 1);

    // Wait briefly and reuse a connection from the pool to confirm no delayed/stray queries run after release.
    await delay(40);
    const reusedOk = await db.transaction(async client => {
      assert.ok(capturedClient);
      const { rows } = await db.query<{ ok: number }>('SELECT 2 AS ok', [], client);
      return rows[0]!.ok;
    });
    assert.equal(reusedOk, 2);
    assert.deepEqual(startedReads, ['item-0', 'missing-item', 'item-2', 'item-3']);
    assert.deepEqual(queriesAfterSavepointRollback, []);
    assert.deepEqual(queriesAfterConnectionRelease, []);

    // Part 2: End-to-end ScenarioEvaluations.trial where variant 1 fails mid-fan-out and rolls back its SAVEPOINT,
    // followed immediately by variant 2 on the same transaction connection.
    const evaluations = new ScenarioEvaluations(db, capabilities.actions, capabilities.functions);
    const report = await evaluations.trial(access, model, {
      cases: [{ name: 'case-1', evidence: [], inputs: {} }],
      variants: [
        { name: 'failing-fanout', steps: [{ kind: 'check', name: 'fanout', function: 'FailingTrialFanOut', input: {}, equals: 20, path: ['total'] }] },
        { name: 'healthy-after', steps: [{ kind: 'check', name: 'check', function: 'HealthyCheck', input: {}, equals: 'item-0', path: ['id'] }] },
      ],
      metrics: [],
    });
    assert.equal(report.cases[0]!.variants[0]!.status, 'rejected');
    assert.equal(report.cases[0]!.variants[1]!.status, 'completed');
  } finally {
    await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`).catch(() => {});
    await db.close();
  }
});
