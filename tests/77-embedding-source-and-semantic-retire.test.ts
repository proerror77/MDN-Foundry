import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { Conflict, InvalidInput, NotFound, PermissionDenied, digest } from '../packages/core/identity.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { ComponentSourceEgress } from '../packages/runtime/component-source-egress.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { SemanticIndexer } from '../packages/runtime/semantic-indexer.js';
import { SemanticSearch } from '../packages/runtime/semantic.js';

const models = 'https://models.example.test/v1/';
type Sent = { url: string; method: string; body?: string; authorization?: string };

function egress(configuration: unknown, sent: Sent[] = []) {
  return new ComponentSourceEgress(configuration, async (url, options) => {
    sent.push({ url: url.href, method: options.method, body: options.body, authorization: options.headers.authorization });
    return { status: 200, contentType: 'application/json', body: '{"data":[{"embedding":[0.6,0.8]}]}' };
  }, () => {});
}

const readContext = () => ({
  mode: 'read' as const,
  owner: 'tenant-1',
  signal: AbortSignal.timeout(5000),
  authorize: async () => {},
  secret: async () => 'synthetic-credential',
});

test('a read-only Function may POST only to the read POST paths of its Source', async () => {
  const sent: Sent[] = [];
  const sources = egress({
    EmbeddingProvider: { baseUrl: models, methods: ['POST'], bearerSecret: 'embeddings', readPostPaths: ['/v1/embeddings'] },
    Plain: { baseUrl: models, methods: ['GET', 'POST'] },
    Writer: { baseUrl: models, methods: ['POST', 'PUT'], readPostPaths: ['/v1/search'] },
  }, sent);
  const embedding = sources.binding('EmbeddingProvider');
  const body = JSON.stringify({ model: 'synthetic-embedding', input: ['text'] });

  const answer = await sources.send('EmbeddingProvider', embedding,
    { path: '/v1/embeddings', method: 'POST', body, contentType: 'application/json' }, readContext());
  assert.equal(answer.status, 200);
  assert.deepEqual(sent, [{ url: models + 'embeddings', method: 'POST', body, authorization: 'Bearer synthetic-credential' }]);

  for (const path of ['/v1/embeddings?trace=1', '/v1/embeddings/', '/v1/other', '/v1/../v1/embeddings2'])
    await assert.rejects(sources.send('EmbeddingProvider', embedding, { path, method: 'POST', body }, readContext()), PermissionDenied, path);
  await assert.rejects(sources.send('Plain', sources.binding('Plain'), { path: '/v1/embeddings', method: 'POST', body }, readContext()),
    PermissionDenied, 'A Source without read POST paths keeps POST for Action effects');
  await assert.rejects(sources.send('Writer', sources.binding('Writer'), { path: '/v1/search', method: 'PUT', body }, readContext()),
    PermissionDenied, 'Only POST is allowed on a read POST path');
  assert.equal(sent.length, 1, 'Refused requests never reach the provider');

  const search = await sources.send('Writer', sources.binding('Writer'), { path: '/v1/search', method: 'POST', body }, readContext());
  assert.equal(search.status, 200);
});

test('read POST paths are validated with their Source and are part of its binding', () => {
  assert.throws(() => egress({ A: { baseUrl: models, methods: ['GET'], readPostPaths: ['/v1/embeddings'] } }), InvalidInput);
  assert.throws(() => egress({ A: { baseUrl: models, methods: ['POST'], readPostPaths: ['/v1/embeddings', '/v1/embeddings'] } }), InvalidInput);
  assert.throws(() => egress({ A: { baseUrl: models, methods: ['POST'], readPostPaths: ['/v2/embeddings'] } }), PermissionDenied);
  assert.throws(() => egress({ A: { baseUrl: models, methods: ['POST'], readPostPaths: ['embeddings'] } }));
  assert.throws(() => egress({ A: { baseUrl: models, methods: ['POST'], readPostPaths: [] } }));

  const plain = egress({ A: { baseUrl: models, methods: ['POST'] } });
  const reading = egress({ A: { baseUrl: models, methods: ['POST'], readPostPaths: ['/v1/embeddings'] } });
  const searching = egress({ A: { baseUrl: models, methods: ['POST'], readPostPaths: ['/v1/search'] } });
  assert.equal(plain.binding('A'), digest({ baseUrl: models, methods: ['POST'] }), 'Sources without read POST paths keep their binding');
  assert.notEqual(reading.binding('A'), plain.binding('A'));
  assert.notEqual(reading.binding('A'), searching.binding('A'));
});

const embedContract = {
  parameters: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'], additionalProperties: false },
  returns: { type: 'array', items: { type: 'number' } },
} as const;

function notes(version: string, embedders: { apiName: string; version: string }[]): OntologyDocument {
  return {
    id: 'RetireNotes', version,
    objectTypes: [{
      apiName: 'Note', displayName: 'Note', description: 'A note', primaryKey: 'id', titleProperty: 'title',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        title: { description: 'Title', schema: { type: 'string' }, required: true },
        body: { description: 'Body', schema: { type: 'string' }, required: true },
      },
      interfaces: {},
    }],
    interfaceTypes: [], linkTypes: [], actionTypes: [], dataSources: [],
    functionTypes: embedders.map(embedder => ({ ...embedder, description: 'Embeds note text', ...embedContract })),
  };
}

function embed(text: string) {
  const lower = text.toLowerCase();
  const vector = [lower.includes('airport') ? 4 : 0.1, lower.includes('invoice') ? 4 : 0.1, 0.2];
  const norm = Math.hypot(...vector);
  return vector.map(value => value / norm);
}

function runtime(db: Database, document: OntologyDocument, implementations: Record<string, string>) {
  return assembleRuntime(db, [], new Map(), new Map(), {
    functions: document.functionTypes.map(definition => ({
      definition: definition as typeof definition & { version: string },
      implementationId: implementations[definition.apiName]!,
      handler: async (input: Record<string, unknown>) => embed(String(input.text)),
    })),
  });
}

const count = async (db: Database, table: string, name: string) => (await db.query<{ count: number }>(
  `SELECT count(*)::int AS count FROM ${db.schema}.${table} WHERE ontology='RetireNotes' AND name=$1`, [name])).rows[0]!.count;

test('retiring a semantic index removes it from every publication and unblocks changing its embedding Function', async () => {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).password, 'synthetic-only');
  const db = new Database(url, 'eigos_retire_' + randomUUID().replaceAll('-', ''));
  try {
    await initializeDatabase(db);
    const metadata = new Metadata(db, 'RetireNotes');
    await setGrants(db, 'publisher', [{ resource: 'RetireNotes', permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const v1Document = notes('1.0.0', [{ apiName: 'embedA', version: '1.0.0' }, { apiName: 'embedB', version: '1.0.0' }]);
    const v1Runtime = runtime(db, v1Document, { embedA: 'embed-a-v1', embedB: 'embed-b-v1' });
    const v1 = await metadata.publish(v1Document, v1Runtime, publisher);

    const user = { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] };
    await setGrants(db, user.owner, [
      ...businessGrants(v1),
      { resource: 'RetireNotes', permission: 'manage_definition' },
      { resource: 'RetireNotes/function/embedA', permission: 'execute_function' },
      { resource: 'RetireNotes/function/embedB', permission: 'execute_function' },
    ]);
    await setGrants(db, 'viewer', businessGrants(v1));
    const alice = await Access.load(db, user);
    const objects = new Objects(db, v1, alice);
    await objects.create({ type: 'Note', id: 'n-1' }, { id: 'n-1', title: 'Ride', body: 'Airport transfer at noon' });
    await objects.create({ type: 'Note', id: 'n-2' }, { id: 'n-2', title: 'Bill', body: 'Invoice for March' });

    const semantic = new SemanticSearch(db, v1Runtime.functions);
    for (const [name, embeddingFunction] of [['NoteA', 'embedA'], ['NoteB', 'embedB']] as const) {
      await semantic.configure(alice, v1, { name, type: 'Note', property: 'body', embeddingFunction, dimensions: 3 });
      await semantic.enableAutoIndex(alice, v1, { name, backfill: true });
    }
    const indexer = new SemanticIndexer(db, metadata, v1Runtime.functions);
    for (let scans = 0; scans < 20 && await indexer.scanOne(true); scans++);
    assert.equal(await count(db, 'semantic_vectors', 'NoteA'), 2);
    assert.equal(await count(db, 'semantic_vectors', 'NoteB'), 2);
    assert.equal((await semantic.search(alice, v1, { name: 'NoteA', text: 'airport', limit: 1 })).items[0]?.object.ref.id, 'n-1');

    // A candidate prepared before retirement holds its own copy of the indexes.
    const candidate = await metadata.prepare(notes('1.0.1', [{ apiName: 'embedA', version: '1.0.0' }, { apiName: 'embedB', version: '1.0.0' }]),
      v1Runtime, publisher);
    assert.notEqual(candidate.release, v1.release);

    // A new embedA version cannot be published while NoteA depends on embedA@1.0.0.
    const v2Document = notes('2.0.0', [{ apiName: 'embedA', version: '2.0.0' }, { apiName: 'embedB', version: '1.0.0' }]);
    const v2Runtime = runtime(db, v2Document, { embedA: 'embed-a-v2', embedB: 'embed-b-v1' });
    await assert.rejects(metadata.publish(v2Document, v2Runtime, publisher), (error: unknown) =>
      error instanceof Conflict && /Semantic index NoteA/.test(error.message));

    await assert.rejects(metadata.retireSemanticIndex(await Access.load(db, { owner: 'viewer', scopes: [] }), 'NoteA'), PermissionDenied);
    await assert.rejects(metadata.retireSemanticIndex(publisher, 'NoSuchIndex'), NotFound);
    await assert.rejects(metadata.retireSemanticIndex(publisher, 'not-a-name'));

    const retired = await metadata.retireSemanticIndex(publisher, 'NoteA');
    assert.equal(retired.name, 'NoteA');
    assert.equal(retired.live, true);
    assert.ok(retired.releases >= 1 && retired.vectors >= 2 && retired.cursors >= 1, JSON.stringify(retired));
    for (const table of ['semantic_indexes', 'semantic_vectors', 'semantic_index_cursors'])
      assert.equal(await count(db, table, 'NoteA'), 0, `${table} keeps no NoteA rows in any publication`);
    assert.equal(await count(db, 'semantic_vectors', 'NoteB') >= 2, true, 'Other indexes keep their vectors');
    await assert.rejects(semantic.search(alice, v1, { name: 'NoteA', text: 'airport', limit: 1 }), NotFound);
    await assert.rejects(metadata.retireSemanticIndex(publisher, 'NoteA'), NotFound, 'Retiring twice finds nothing');

    // The candidate prepared earlier no longer carries NoteA either, and the new embedA version publishes.
    const v2 = await metadata.publish(v2Document, v2Runtime, publisher);
    const carried = (await db.query<{ name: string }>(
      `SELECT name FROM ${db.schema}.semantic_indexes WHERE release=$1 ORDER BY name`, [v2.release])).rows.map(row => row.name);
    assert.deepEqual(carried, ['NoteB']);
    const v2Semantic = new SemanticSearch(db, v2Runtime.functions);
    const aliceV2 = await Access.load(db, user);
    assert.equal((await v2Semantic.search(aliceV2, v2, { name: 'NoteB', text: 'invoice', limit: 1 })).items[0]?.object.ref.id, 'n-2');

    // The retired name can be configured again for the new Function version.
    await v2Semantic.configure(aliceV2, v2, { name: 'NoteA', type: 'Note', property: 'body', embeddingFunction: 'embedA', dimensions: 3 });
    await v2Semantic.enableAutoIndex(aliceV2, v2, { name: 'NoteA', backfill: true });
    const v2Indexer = new SemanticIndexer(db, metadata, v2Runtime.functions);
    for (let scans = 0; scans < 20 && await v2Indexer.scanOne(true); scans++);
    assert.equal((await v2Semantic.search(aliceV2, v2, { name: 'NoteA', text: 'airport', limit: 1 })).items[0]?.object.ref.id, 'n-1');
  } finally {
    try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); } finally { await db.close(); }
  }
});
