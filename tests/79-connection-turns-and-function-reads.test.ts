import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import { boundedReads, FUNCTION_READ_CONCURRENCY } from '../packages/runtime/functions.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';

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
    await db.initialize();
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
