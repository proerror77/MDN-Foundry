import assert from 'node:assert/strict';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { Client } from '@modelcontextprotocol/client';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/client';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { documentChunkType, documentType } from '../packages/ontology/documents.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import type { VersionedFunction } from '../packages/runtime/functions.js';
import { Objects } from '../packages/runtime/objects.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { objectPolicySchema } from '../packages/runtime/security.js';
import { initializeSemantic, SemanticSearch } from '../packages/runtime/semantic.js';
import { enablePgvector } from '../packages/runtime/semantic-pgvector.js';
import { ontologyServices, OntologyServiceCache } from '../packages/runtime/services.js';
import { fixture, principal } from './platform-fixture.js';

function semanticDoc(
  id: string,
  extraFunctions: OntologyDocument['functionTypes'] = [],
): OntologyDocument {
  return {
    id,
    version: '1',
    objectTypes: [
      {
        apiName: 'Route',
        displayName: 'Route',
        description: 'Transit route',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          notes: { description: 'Notes', schema: { type: 'string' }, required: false },
        },
        interfaces: {},
      },
      {
        apiName: 'ClassifiedNote',
        displayName: 'Classified Note',
        description: 'Note with row-level classification',
        primaryKey: 'id',
        titleProperty: 'title',
        classificationProperty: 'classification',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          body: { description: 'Body', schema: { type: 'string' }, required: true },
          classification: {
            description: 'Row classification',
            schema: {
              type: 'object',
              properties: {
                sensitivity: { type: 'string' },
                compartments: { type: 'array', items: { type: 'string' } },
              },
              required: ['sensitivity'],
            },
            required: false,
          },
        },
        interfaces: {},
      },
      {
        apiName: documentType,
        displayName: 'Document',
        description: 'Document version',
        primaryKey: 'id',
        titleProperty: 'title',
        classificationProperty: 'classification',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          extractedText: { description: 'Extracted text', schema: { type: 'string' }, required: true },
          classification: {
            description: 'Row classification',
            schema: {
              type: 'object',
              properties: {
                sensitivity: { type: 'string' },
                compartments: { type: 'array', items: { type: 'string' } },
              },
              required: ['sensitivity'],
            },
            required: false,
          },
        },
        interfaces: {},
      },
      {
        apiName: documentChunkType,
        displayName: 'Document Chunk',
        description: 'Chunk of a document version',
        primaryKey: 'id',
        titleProperty: 'text',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          documentId: { description: 'Parent doc ID', schema: { type: 'string' }, required: true },
          index: { description: 'Chunk index', schema: { type: 'number' }, required: true },
          startOffset: { description: 'Start offset', schema: { type: 'number' }, required: true },
          endOffset: { description: 'End offset', schema: { type: 'number' }, required: true },
          text: { description: 'Chunk text', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [
      {
        apiName: 'RouteDocument',
        description: 'Route to document',
        from: { type: 'Route', name: 'documents', cardinality: 'many' },
        to: { type: documentType, name: 'routes', cardinality: 'many' },
      },
      {
        apiName: 'DocumentChunks',
        description: 'Document to chunks',
        from: { type: documentType, name: 'chunks', cardinality: 'many' },
        to: { type: documentChunkType, name: 'document', cardinality: 'one' },
      },
    ],
    actionTypes: [],
    functionTypes: extraFunctions,
    dataSources: [],
  };
}

function makeEmbedFunction(
  apiName: string,
  implementationId: string,
  handler: (text: string, signal: AbortSignal) => Promise<number[]> | number[],
  dimensions = 4,
): VersionedFunction {
  return {
    definition: {
      apiName,
      description: `Synthetic embedding function ${apiName}`,
      version: 'v1',
      parameters: {
        type: 'object',
        properties: { text: { type: 'string' } },
        required: ['text'],
        additionalProperties: false,
      },
      returns: { type: 'array', items: { type: 'number' }, minItems: dimensions, maxItems: dimensions },
    },
    implementationId,
    handler: async (input, ctx) => handler(String(input.text), ctx.signal),
  };
}

function deterministicVector(text: string): number[] {
  const lower = text.toLowerCase();
  if (lower.includes('alpha')) return [1, 0, 0, 0];
  if (lower.includes('beta')) return [0.8, 0.6, 0, 0];
  if (lower.includes('gamma')) return [0, 1, 0, 0];
  return [0, 0, 1, 0];
}

test('SemanticSearch.index() batches DB reads/writes, runs bounded concurrent embeddings, and keeps search parity', async () => {
  const f = await fixture();
  try {
    await initializeSemantic(f.db);
    let inFlight = 0;
    let maxInFlight = 0;
    let embedCalls = 0;
    let totalEmbedMs = 0;
    const delayedEmbed = makeEmbedFunction('EmbedBatch', 'embed-batch-v1', async text => {
      const callStarted = performance.now();
      embedCalls++;
      inFlight++;
      maxInFlight = Math.max(maxInFlight, inFlight);
      try {
        await delay(50);
        return deterministicVector(text);
      } finally {
        totalEmbedMs += performance.now() - callStarted;
        inFlight--;
      }
    });
    const doc = semanticDoc('PlatformFixture', [delayedEmbed.definition]);
    const capabilities = assembleRuntime(f.db, [], new Map(), new Map(), { functions: [delayedEmbed] });
    const model = await f.metadata.publish(doc, capabilities, f.publisher);
    await setGrants(f.db, principal.owner, businessGrants(model));
    const access = await Access.load(f.db, principal);
    const graph = new Objects(f.db, model, access);
    const semantic = new SemanticSearch(f.db, capabilities.functions, { embedConcurrency: 6 });

    await semantic.configure(f.publisher, model, {
      name: 'RouteIndex',
      type: 'Route',
      property: 'name',
      embeddingFunction: 'EmbedBatch',
      dimensions: 4,
    });
    if (process.env.EIGOS_TEST_PGVECTOR === 'true') await enablePgvector(f.db);

    const totalObjects = 36;
    await f.db.transaction(async client => {
      const txGraph = new Objects(f.db, model, access, client);
      for (let i = 0; i < totalObjects; i++) {
        const id = `rt-${String(i).padStart(2, '0')}`;
        const label = i === 3 || i === 17 ? `alpha route ${id}` : i === 9 ? `beta route ${id}` : `gamma route ${id}`;
        await txGraph.create({ type: 'Route', id }, { id, name: label });
      }
    });

    const refs = Array.from({ length: totalObjects }, (_, i) => ({
      type: 'Route',
      id: `rt-${String(i).padStart(2, '0')}`,
    }));
    // Include duplicates to verify deduplication before embedding and bulk upsert.
    const refsWithDupes = [...refs, refs[0]!, refs[5]!];

    let indexQueries = 0;
    let beginCount = 0;
    let vectorInsertCount = 0;
    const origQuery = f.db.query.bind(f.db);
    f.db.query = ((text: string, values?: unknown[], client?: Parameters<typeof origQuery>[2]) => {
      if (text === 'BEGIN') beginCount++;
      if (text.includes('INSERT INTO') && text.includes('semantic_vectors')) vectorInsertCount++;
      return origQuery(text, values, client);
    }) as typeof f.db.query;
    let indexResult;
    let elapsedMs = 0;
    try {
      const started = performance.now();
      indexResult = await f.db.measureQueries(async queries => {
        const res = await semantic.index(access, model, { name: 'RouteIndex', objects: refsWithDupes });
        indexQueries = queries();
        return res;
      });
      elapsedMs = performance.now() - started;
    } finally {
      f.db.query = origQuery;
    }

    assert.equal(indexResult.indexed, totalObjects);
    assert.equal(embedCalls, totalObjects, 'Duplicate refs must be deduplicated before embedding');
    assert(maxInFlight >= 4 && maxInFlight <= 6, `Expected bounded concurrency in [4..6], got ${maxInFlight}`);
    // Relative speedup check: serial execution would take >= totalEmbedMs; bounded concurrency (~6) finishes well under 65%.
    assert(
      elapsedMs < totalEmbedMs * 0.65,
      `Expected concurrent embedding speedup (<65% of ${Math.round(totalEmbedMs)}ms cumulative embed time), took ${Math.round(elapsedMs)}ms`,
    );
    // Single object-scoped write transaction + single bulk upsert for all 36 objects (vs 36 tx + 36 inserts before).
    assert.equal(beginCount, 1, `Expected 1 write transaction for 36 objects, got ${beginCount}`);
    assert.equal(vectorInsertCount, 1, `Expected 1 bulk semantic_vectors upsert for 36 objects, got ${vectorInsertCount}`);
    // Old serial path issued ~12 statements/object (~434 total for 36 objects);
    // batched path issues 2 (config) + 1 (Stage 1) + 72 (Functions.invoke refresh + invocation audit) + 10 (Stage 3) = 85.
    assert(indexQueries <= 95, `Expected batched DB queries (<=95, O(1) Stage 1+3 overhead), got ${indexQueries}`);
    assert(indexQueries - embedCalls * 2 <= 15, `Expected O(1) non-embed SQL statements (<=15), got ${indexQueries - embedCalls * 2}`);

    const status = await semantic.status(access, model, 'RouteIndex');
    assert.equal(status.currentAuthorizedObjects, totalObjects);

    const searchRes = await semantic.search(access, model, { name: 'RouteIndex', text: 'alpha', limit: 3 });
    assert.equal(searchRes.backend, process.env.EIGOS_TEST_PGVECTOR === 'true' ? 'pgvector' : 'jsonb');
    assert.deepEqual(
      searchRes.items.map(item => item.object.ref.id),
      ['rt-03', 'rt-17', 'rt-09'],
    );
    assert.equal(searchRes.items[0]!.score, 1);
    assert.equal(searchRes.items[1]!.score, 1);
    assert(Math.abs(searchRes.items[2]!.score - 0.8) < 1e-6);

    // Re-indexing updated objects exercises the bulk ON CONFLICT DO UPDATE path.
    await graph.edit({ type: 'Route', id: 'rt-09' }, 1, { name: 'alpha upgraded route' });
    const reindexResult = await semantic.index(access, model, {
      name: 'RouteIndex',
      objects: [{ type: 'Route', id: 'rt-09' }, { type: 'Route', id: 'rt-03' }],
    });
    assert.equal(reindexResult.indexed, 2);
    const afterReindex = await semantic.search(access, model, { name: 'RouteIndex', text: 'alpha', limit: 3 });
    assert.deepEqual(
      afterReindex.items.map(item => item.object.ref.id),
      ['rt-03', 'rt-09', 'rt-17'],
    );
    assert.equal(afterReindex.items[1]!.score, 1);
  } finally {
    await f.close();
  }
});

test('SemanticSearch.index() atomically rejects concurrent revision conflict, protected egress, permission revocation, and abort', async () => {
  const f = await fixture();
  try {
    await initializeSemantic(f.db);
    let externalCalls = 0;
    let onEmbedHook: ((text: string) => Promise<void>) | undefined;
    const externalEmbed = makeEmbedFunction('ExternalEmbed', 'ext-embed-v1', async (text, signal) => {
      externalCalls++;
      signal.throwIfAborted();
      if (onEmbedHook) await onEmbedHook(text);
      signal.throwIfAborted();
      return deterministicVector(text);
    });
    const localEmbed = makeEmbedFunction('embedTextLocal', 'local-embed-v1', async text => deterministicVector(text));

    const doc = semanticDoc('PlatformFixture', [externalEmbed.definition, localEmbed.definition]);
    const capabilities = assembleRuntime(f.db, [], new Map(), new Map(), { functions: [externalEmbed, localEmbed] });
    const model = await f.metadata.publish(doc, capabilities, f.publisher);
    await setGrants(f.db, principal.owner, businessGrants(model));
    const access = await Access.load(f.db, principal);
    const graph = new Objects(f.db, model, access);
    const semantic = new SemanticSearch(f.db, capabilities.functions, { embedConcurrency: 4 });

    await semantic.configure(f.publisher, model, {
      name: 'RouteExt',
      type: 'Route',
      property: 'name',
      embeddingFunction: 'ExternalEmbed',
      dimensions: 4,
    });
    await semantic.configure(f.publisher, model, {
      name: 'NoteExt',
      type: 'ClassifiedNote',
      property: 'body',
      embeddingFunction: 'ExternalEmbed',
      dimensions: 4,
    });
    await semantic.configure(f.publisher, model, {
      name: 'NoteLocal',
      type: 'ClassifiedNote',
      property: 'body',
      embeddingFunction: 'embedTextLocal',
      dimensions: 4,
    });

    const routeRefs = Array.from({ length: 10 }, (_, i) => ({ type: 'Route', id: `r-${i}` }));
    for (const ref of routeRefs) {
      await graph.create(ref, { id: ref.id, name: `alpha item ${ref.id}` });
    }

    // 1. Concurrent revision edit during Stage 2 must atomically reject the ENTIRE batch (zero vectors committed).
    let edited = false;
    onEmbedHook = async text => {
      if (!edited && text.includes('r-5')) {
        edited = true;
        const writer = new Objects(f.db, model, await Access.load(f.db, principal));
        await writer.edit({ type: 'Route', id: 'r-5' }, 1, { name: 'mutated concurrently' });
      }
    };
    await assert.rejects(
      semantic.index(await Access.load(f.db, principal), model, { name: 'RouteExt', objects: routeRefs }),
      /Object changed while its embedding was generated/,
    );
    const countAfterConflict = Number((await f.db.query(
      `SELECT count(*) AS count FROM ${f.db.schema}.semantic_vectors WHERE name='RouteExt'`,
    )).rows[0]!.count);
    assert.equal(countAfterConflict, 0, 'Revision conflict must roll back the entire batch atomically');
    onEmbedHook = undefined;

    // 2. Per-object egress classification: 1 protected object among internal objects must block ExternalEmbed before any embed call.
    const noteRefs = Array.from({ length: 8 }, (_, i) => ({ type: 'ClassifiedNote', id: `n-${i}` }));
    for (let i = 0; i < noteRefs.length; i++) {
      const ref = noteRefs[i]!;
      await graph.create(ref, {
        id: ref.id,
        title: `Note ${i}`,
        body: `alpha secret body ${i}`,
        classification: i === 6
          ? { sensitivity: 'CONFIDENTIAL', compartments: [] }
          : { sensitivity: 'INTERNAL', compartments: [] },
      });
    }
    externalCalls = 0;
    await assert.rejects(
      semantic.index(await Access.load(f.db, principal), model, { name: 'NoteExt', objects: noteRefs }),
      /Protected embedding input requires the local embedding Function/,
    );
    assert.equal(externalCalls, 0, 'Protected object must be rejected in Stage 1 before any external embed call');

    // Grant LEGAL marking to principal so compartmented rows are readable under unified CBAC while still blocked from external embedding.
    await f.db.query(
      `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES($1, 'marking', 'LEGAL') ON CONFLICT DO NOTHING`,
      [principal.owner],
    );
    // Reload Access after granting LEGAL marking so write/read checks see the new compartment marking.
    const legalGraph = new Objects(f.db, model, await Access.load(f.db, principal));
    // Compartment-only protected object must also be rejected for external embedding.
    const compartmentRef = { type: 'ClassifiedNote', id: 'n-compartment' };
    await legalGraph.create(compartmentRef, {
      id: compartmentRef.id,
      title: 'Compartment',
      body: 'alpha compartmented body',
      classification: { sensitivity: 'INTERNAL', compartments: ['LEGAL'] },
    });
    await assert.rejects(
      semantic.index(await Access.load(f.db, principal), model, { name: 'NoteExt', objects: [noteRefs[0]!, compartmentRef] }),
      /Protected embedding input requires the local embedding Function/,
    );
    assert.equal(externalCalls, 0);

    // Pure INTERNAL subset succeeds on ExternalEmbed (per-object check must not falsely reject internal objects).
    const internalOnly = noteRefs.filter((_, i) => i !== 6);
    assert.equal(
      (await semantic.index(await Access.load(f.db, principal), model, { name: 'NoteExt', objects: internalOnly })).indexed,
      internalOnly.length,
    );
    // Mixed batch including CONFIDENTIAL + compartmented objects succeeds on embedTextLocal.
    assert.equal(
      (await semantic.index(await Access.load(f.db, principal), model, {
        name: 'NoteLocal',
        objects: [...noteRefs, compartmentRef],
      })).indexed,
      noteRefs.length + 1,
    );

    // 3. Permission revocation mid-batch (new restrictive object policy added during embedding) rejects atomically in Stage 3.
    let revoked = false;
    onEmbedHook = async text => {
      if (!revoked && text.includes('r-2')) {
        revoked = true;
        await f.db.query(
          `INSERT INTO ${f.db.schema}.object_policies VALUES('PlatformFixture','Route',$1)`,
          [objectPolicySchema.parse({ read: { all: [{ op: 'equals', property: 'name', value: 'impossible' }] } })],
        );
      }
    };
    await assert.rejects(
      semantic.index(await Access.load(f.db, principal), model, { name: 'RouteExt', objects: routeRefs }),
      /Embedding input permissions changed|Permission changed/,
    );
    assert.equal(
      Number((await f.db.query(`SELECT count(*) AS count FROM ${f.db.schema}.semantic_vectors WHERE name='RouteExt'`)).rows[0]!.count),
      0,
      'Revoked permissions must prevent any vector from being written',
    );
    await f.db.query(`DELETE FROM ${f.db.schema}.object_policies WHERE ontology='PlatformFixture' AND type='Route'`);
    onEmbedHook = undefined;

    // 4. External AbortSignal stops Stage 2 and leaves 0 committed vectors.
    const abortController = new AbortController();
    let abortedCalls = 0;
    onEmbedHook = async () => {
      const callNum = ++abortedCalls;
      await delay(25);
      if (callNum === 1) abortController.abort(new Error('caller cancelled batch'));
    };
    await assert.rejects(
      semantic.index(await Access.load(f.db, principal), model, { name: 'RouteExt', objects: routeRefs }, {
        concurrency: 2,
        signal: abortController.signal,
      }),
      /caller cancelled batch|aborted/i,
    );
    assert(abortedCalls < routeRefs.length, `Expected abort to cancel remaining embeds (<${routeRefs.length}), ran ${abortedCalls}`);
    assert.equal(
      Number((await f.db.query(`SELECT count(*) AS count FROM ${f.db.schema}.semantic_vectors WHERE name='RouteExt'`)).rows[0]!.count),
      0,
    );
    onEmbedHook = undefined;

    // 5. Text validation rejects invalid text in Stage 1 before calling embed.
    await graph.create({ type: 'Route', id: 'r-empty' }, { id: 'r-empty', name: '' });
    externalCalls = 0;
    await assert.rejects(
      semantic.index(await Access.load(f.db, principal), model, {
        name: 'RouteExt',
        objects: [routeRefs[0]!, { type: 'Route', id: 'r-empty' }],
      }),
      /authorized string of 1 to 32000 characters/,
    );
    assert.equal(externalCalls, 0);
  } finally {
    await f.close();
  }
});

test('SemanticSearch preserves DocumentChunk parent egress security and Scenario search parity', async () => {
  const f = await fixture();
  try {
    await initializeSemantic(f.db);
    let externalCalls = 0;
    const externalEmbed = makeEmbedFunction('ExternalEmbed', 'ext-doc-v1', async text => {
      externalCalls++;
      return deterministicVector(text);
    });
    const doc = semanticDoc('PlatformFixture', [externalEmbed.definition]);
    const capabilities = assembleRuntime(f.db, [], new Map(), new Map(), { functions: [externalEmbed] });
    const model = await f.metadata.publish(doc, capabilities, f.publisher);
    await setGrants(f.db, principal.owner, businessGrants(model));
    const access = await Access.load(f.db, principal);
    const graph = new Objects(f.db, model, access);
    const semantic = new SemanticSearch(f.db, capabilities.functions, { embedConcurrency: 4 });

    await semantic.configure(f.publisher, model, {
      name: 'ChunkVec',
      type: documentChunkType,
      property: 'text',
      embeddingFunction: 'ExternalEmbed',
      dimensions: 4,
    });
    await semantic.configure(f.publisher, model, {
      name: 'RouteVec',
      type: 'Route',
      property: 'name',
      embeddingFunction: 'ExternalEmbed',
      dimensions: 4,
    });
    if (process.env.EIGOS_TEST_PGVECTOR === 'true') await enablePgvector(f.db);

    const routeRef = { type: 'Route', id: 'route-docs' };
    const publicDoc = { type: documentType, id: 'doc-internal' };
    const secretDoc = { type: documentType, id: 'doc-secret' };
    await graph.create(routeRef, { id: routeRef.id, name: 'alpha route' });
    await graph.create(publicDoc, {
      id: publicDoc.id,
      title: 'Public Guide',
      extractedText: 'alpha transit guide',
      classification: { sensitivity: 'INTERNAL', compartments: [] },
    });
    await graph.create(secretDoc, {
      id: secretDoc.id,
      title: 'Confidential Memo',
      extractedText: 'alpha confidential memo',
      classification: { sensitivity: 'CONFIDENTIAL', compartments: [] },
    });
    await graph.link({ type: 'RouteDocument', from: routeRef, to: publicDoc });

    const publicChunks = Array.from({ length: 10 }, (_, i) => ({ type: documentChunkType, id: `chunk-${i}` }));
    for (let i = 0; i < publicChunks.length; i++) {
      const ref = publicChunks[i]!;
      await graph.create(ref, {
        id: ref.id,
        documentId: publicDoc.id,
        index: i,
        startOffset: i * 10,
        endOffset: i * 10 + 9,
        text: i === 4 ? 'alpha matching chunk' : `gamma chunk ${i}`,
      });
      await graph.link({ type: 'DocumentChunks', from: publicDoc, to: ref });
    }
    const secretChunk = { type: documentChunkType, id: 'chunk-secret' };
    await graph.create(secretChunk, {
      id: secretChunk.id,
      documentId: secretDoc.id,
      index: 0,
      startOffset: 0,
      endOffset: 10,
      text: 'alpha secret chunk',
    });
    await graph.link({ type: 'DocumentChunks', from: secretDoc, to: secretChunk });

    // Mixing a chunk of a CONFIDENTIAL parent Document into a batch must fail before any external embed call.
    externalCalls = 0;
    await assert.rejects(
      semantic.index(await Access.load(f.db, principal), model, {
        name: 'ChunkVec',
        objects: [...publicChunks, secretChunk],
      }),
      /Protected embedding input requires the local embedding Function/,
    );
    assert.equal(externalCalls, 0);

    // Indexing all 10 chunks of the INTERNAL Document succeeds in a batched read + single write tx.
    const indexed = await semantic.index(await Access.load(f.db, principal), model, {
      name: 'ChunkVec',
      objects: publicChunks,
    });
    assert.equal(indexed.indexed, 10);

    const chunkSearch = await semantic.search(await Access.load(f.db, principal), model, {
      name: 'ChunkVec',
      text: 'alpha',
      from: { object: routeRef, link: 'documents' },
      limit: 2,
    });
    assert.equal(chunkSearch.items[0]!.object.ref.id, 'chunk-4');
    assert.equal(chunkSearch.items[0]!.citation?.version.id, publicDoc.id);
    assert.equal(chunkSearch.items[0]!.score, 1);

    // Scenario view search parity: editing an indexed object in a Scenario invalidates its stale live vector in that view.
    await semantic.index(await Access.load(f.db, principal), model, { name: 'RouteVec', objects: [routeRef] });
    const scenarios = new Scenarios(f.db);
    const created = await scenarios.create(access, model, { requestId: 'sem-scen-1', name: 'Sem Scenario' });
    const scenModel = await scenarios.view(access, model, created.id);
    assert.equal((await semantic.search(access, scenModel, { name: 'RouteVec', text: 'alpha', limit: 2 })).items.length, 1);
    await new Objects(f.db, scenModel, access).edit(routeRef, 1, { name: 'changed in scenario' });
    assert.equal((await semantic.search(access, scenModel, { name: 'RouteVec', text: 'alpha', limit: 2 })).items.length, 0);
  } finally {
    await f.close();
  }
});

test('OntologyServiceCache enforces bounded LRU, precomputes mcpInputSchema, and Gateway routes multi-ontology HTTP/MCP + /metrics', async () => {
  const f = await fixture();
  const servers: import('node:http').Server[] = [];
  try {
    const docDefault = semanticDoc('PlatformFixture');
    const docAlpha = semanticDoc('AlphaOntology');
    const docBeta = semanticDoc('BetaOntology');
    const runtime = {
      ...assembleRuntime(f.db, [], new Map(), new Map()),
      projectTaskResult: (result: unknown) => result,
    };
    const modelDefault = await f.metadata.publish(docDefault, runtime, f.publisher);
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'AlphaOntology', permission: 'manage_definition' },
      { resource: 'BetaOntology', permission: 'manage_definition' },
    ]);
    const multiPublisher = await Access.load(f.db, { owner: 'publisher', scopes: [] });
    const modelAlpha = await f.metadata.publish(docAlpha, runtime, multiPublisher);
    const modelBeta = await f.metadata.publish(docBeta, runtime, multiPublisher);
    await setGrants(f.db, principal.owner, [
      ...businessGrants(modelDefault),
      ...businessGrants(modelAlpha),
      ...businessGrants(modelBeta),
    ]);

    const access = await Access.load(f.db, principal);
    await new Objects(f.db, modelDefault, access).create({ type: 'Route', id: 'shared-id' }, { id: 'shared-id', name: 'Default Route' });
    await new Objects(f.db, modelAlpha, access).create({ type: 'Route', id: 'shared-id' }, { id: 'shared-id', name: 'Alpha Route' });
    await new Objects(f.db, modelBeta, access).create({ type: 'Route', id: 'shared-id' }, { id: 'shared-id', name: 'Beta Route' });

    // 1. Unit verification of OntologyServiceCache LRU + precomputed mcpInputSchema.
    let buildCount = 0;
    const cache = new OntologyServiceCache(
      'PlatformFixture',
      name => {
        buildCount++;
        return ontologyServices(f.db, f.metadata, runtime, runtime.functions, runtime.effects, runtime.actions, name);
      },
      2,
    );
    assert.equal(buildCount, 1);
    assert.strictEqual(cache.get(), cache.defaultServices);
    assert.strictEqual(cache.get('PlatformFixture'), cache.defaultServices);
    assert.equal(buildCount, 1);

    const alphaMap = cache.get('AlphaOntology');
    const betaMap = cache.get('BetaOntology');
    assert.equal(buildCount, 3);
    assert.equal(cache.size, 2);
    // Repeated access hits cache and returns identical Map reference (and promotes AlphaOntology to MRU).
    assert.strictEqual(cache.get('AlphaOntology'), alphaMap);
    assert.equal(buildCount, 3);
    assert.equal(cache.stats().hits, 1);
    assert.equal(cache.stats().misses, 2);
    // Inserting GammaOntology must evict LRU (BetaOntology), keeping AlphaOntology cached and default pinned.
    cache.get('GammaOntology');
    assert.equal(cache.size, 2);
    assert.strictEqual(cache.get('AlphaOntology'), alphaMap);
    assert.strictEqual(cache.get('PlatformFixture'), cache.defaultServices);
    assert.notStrictEqual(cache.get('BetaOntology'), betaMap);

    // Non-finite maxEntries values safely fall back to the bounded default (32) rather than disabling eviction.
    const nanCache = new OntologyServiceCache('PlatformFixture', () => cache.defaultServices, Number.NaN);
    const infCache = new OntologyServiceCache('PlatformFixture', () => cache.defaultServices, Number.POSITIVE_INFINITY);
    assert.equal(nanCache.maxEntries, 32);
    assert.equal(infCache.maxEntries, 32);

    // Precomputed mcpInputSchema shares static schema instances across ontologies and isolates list_branches defaults.
    assert.strictEqual(alphaMap.get('read_object')!.mcpInputSchema, cache.defaultServices.get('read_object')!.mcpInputSchema);
    assert.notStrictEqual(alphaMap.get('list_branches')!.mcpInputSchema, cache.defaultServices.get('list_branches')!.mcpInputSchema);
    assert.deepEqual(alphaMap.get('list_branches')!.mcpInputSchema.parse({}), { ontology: 'AlphaOntology' });
    assert.deepEqual(cache.defaultServices.get('list_branches')!.mcpInputSchema.parse({ _ontology: 'BetaOntology' }), {
      ontology: 'PlatformFixture',
      _ontology: 'BetaOntology',
    });

    // 2. End-to-end Gateway tests: default /metrics untouched, optional metricsHandler (public + authed), HTTP + MCP multi-ontology.
    const token = 'gateway-semantic-perf-token-'.repeat(2);
    const config = readConfig({
      DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
      EIGOS_AUTH_MODE: 'development',
      EIGOS_DEV_TOKEN: token,
    });

    const plainGateway = createHostApp(config, f.db, runtime, 'PlatformFixture', async t => {
      if (t !== token) throw new Error('bad token');
      return principal;
    });
    const plainServer = plainGateway.app.listen(0, '127.0.0.1');
    servers.push(plainServer);
    await once(plainServer, 'listening');
    const plainPort = (plainServer.address() as AddressInfo).port;
    const plainBase = `http://127.0.0.1:${plainPort}`;
    // Without metricsHandler, /metrics behaves identically to any unknown route (401 unauthenticated, 404 authenticated).
    assert.equal((await fetch(`${plainBase}/metrics`)).status, 401);
    assert.equal((await fetch(`${plainBase}/metrics`, { headers: { Authorization: `Bearer ${token}` } })).status, 404);

    // With metricsHandler mounted (default unauthenticated alongside /health, still protected by Host/Origin checks).
    const obsGateway = createHostApp(
      config,
      f.db,
      runtime,
      'PlatformFixture',
      async t => {
        if (t !== token) throw new Error('bad token');
        return principal;
      },
      undefined,
      {
        maxCachedOntologies: 2,
        metricsHandler: (_req, res) => {
          res.type('text/plain; version=0.0.4').send('eigos_up 1\n');
        },
      },
    );
    const obsServer = obsGateway.app.listen(0, '127.0.0.1');
    servers.push(obsServer);
    await once(obsServer, 'listening');
    const obsPort = (obsServer.address() as AddressInfo).port;
    const obsBase = `http://127.0.0.1:${obsPort}`;
    const metricsRes = await fetch(`${obsBase}/metrics`);
    assert.equal(metricsRes.status, 200);
    assert.equal(await metricsRes.text(), 'eigos_up 1\n');
    const badOriginRes = await fetch(`${obsBase}/metrics`, { headers: { Origin: 'https://evil.example' } });
    assert.equal(badOriginRes.status, 403);

    // With metricsRequireAuth: true, /metrics enforces Bearer authentication.
    const authedObsGateway = createHostApp(
      config,
      f.db,
      runtime,
      'PlatformFixture',
      async t => {
        if (t !== token) throw new Error('bad token');
        return principal;
      },
      undefined,
      {
        metricsRequireAuth: true,
        metricsHandler: (_req, res) => {
          res.type('text/plain').send('eigos_authed_metrics 1\n');
        },
      },
    );
    const authedServer = authedObsGateway.app.listen(0, '127.0.0.1');
    servers.push(authedServer);
    await once(authedServer, 'listening');
    const authedBase = `http://127.0.0.1:${(authedServer.address() as AddressInfo).port}`;
    assert.equal((await fetch(`${authedBase}/metrics`)).status, 401);
    const authedMetrics = await fetch(`${authedBase}/metrics`, { headers: { Authorization: `Bearer ${token}` } });
    assert.equal(authedMetrics.status, 200);
    assert.equal(await authedMetrics.text(), 'eigos_authed_metrics 1\n');

    // HTTP /ontology/services/read_object across default, AlphaOntology, BetaOntology with repeated cache-hit calls.
    const callService = async (operation: string, body: Record<string, unknown>) => {
      const response = await fetch(`${obsBase}/ontology/services/${operation}`, {
        method: 'POST',
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      });
      assert.equal(response.status, 200, await response.clone().text());
      return (await response.json()) as { properties?: { name?: string }; id?: string };
    };
    const objArg = { object: { type: 'Route', id: 'shared-id' } };
    assert.equal((await callService('read_object', objArg)).properties?.name, 'Default Route');
    assert.equal((await callService('read_object', { ...objArg, _ontology: 'AlphaOntology' })).properties?.name, 'Alpha Route');
    assert.equal((await callService('read_object', { ...objArg, _ontology: 'BetaOntology' })).properties?.name, 'Beta Route');
    // Repeated hits return exact per-ontology data with no cross-ontology contamination.
    assert.equal((await callService('read_object', { ...objArg, _ontology: 'AlphaOntology' })).properties?.name, 'Alpha Route');
    assert.equal((await callService('read_object', { ...objArg, _ontology: 'PlatformFixture' })).properties?.name, 'Default Route');

    // MCP client calling ontology_* tools across default and secondary ontologies plus static MCP tools.
    const mcp = new Client({ name: 'gateway-semantic-perf-test', version: '1' });
    try {
      await mcp.connect(new StreamableHTTPClientTransport(new URL(`${obsBase}/mcp/admin`), {
        requestInit: { headers: { Authorization: `Bearer ${token}` } },
      }));
      const tools = await mcp.listTools();
      const toolNames = new Set(tools.tools.map(t => t.name));
      assert(toolNames.has('ontology_read_object'));
      assert(toolNames.has('ontology_semantic_index'));
      assert(toolNames.has('list_scenarios'));
      assert(toolNames.has('get_task'));

      const parseText = (res: Awaited<ReturnType<Client['callTool']>>) => {
        assert(!res.isError, JSON.stringify(res.content));
        const content = res.content as Array<{ type: string; text?: string }>;
        return JSON.parse(content[0]!.text!);
      };

      const mcpDefault = parseText(await mcp.callTool({ name: 'ontology_read_object', arguments: objArg }));
      const mcpAlpha1 = parseText(await mcp.callTool({ name: 'ontology_read_object', arguments: { ...objArg, _ontology: 'AlphaOntology' } }));
      const mcpBeta1 = parseText(await mcp.callTool({ name: 'ontology_read_object', arguments: { ...objArg, _ontology: 'BetaOntology' } }));
      const mcpAlpha2 = parseText(await mcp.callTool({ name: 'ontology_read_object', arguments: { ...objArg, _ontology: 'AlphaOntology' } }));
      assert.equal(mcpDefault.properties.name, 'Default Route');
      assert.equal(mcpAlpha1.properties.name, 'Alpha Route');
      assert.equal(mcpBeta1.properties.name, 'Beta Route');
      assert.equal(mcpAlpha2.properties.name, 'Alpha Route');

      // Malformed _ontology over MCP returns a clean tool error without polluting cache.
      const invalidOnt = await mcp.callTool({ name: 'ontology_read_object', arguments: { ...objArg, _ontology: 'bad ontology!' } });
      assert.equal(invalidOnt.isError, true);

      // Static MCP tool (hoisted schema) still works.
      const scenList = parseText(await mcp.callTool({ name: 'list_scenarios', arguments: {} }));
      assert.deepEqual(scenList.items, []);
    } finally {
      await mcp.close();
    }
  } finally {
    await Promise.all(servers.map(s => {
      s.closeAllConnections();
      return new Promise<void>(resolve => s.close(() => resolve()));
    }));
    await f.close();
  }
});
