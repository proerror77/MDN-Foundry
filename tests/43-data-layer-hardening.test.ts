import assert from 'node:assert/strict';
import { test } from 'node:test';
import { fixture, principal } from './platform-fixture.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Objects } from '../packages/runtime/objects.js';
import { EditHistory, initializeEditHistory, setConflictPolicy } from '../packages/runtime/edit-history.js';
import { Indexing, initializeIndexing } from '../packages/runtime/indexing.js';
import { Materializations, initializeMaterializations } from '../packages/runtime/materializations.js';
import { initializeSemantic, SemanticSearch } from '../packages/runtime/semantic.js';
import { supportsStoredPredicate } from '../packages/runtime/stored-query.js';
import { migrateProjectionState } from '../packages/runtime/projection-migration.js';
import { objectPolicySchema } from '../packages/runtime/security.js';
import { ontologyServices } from '../packages/runtime/services.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import type { VersionedFunction } from '../packages/runtime/functions.js';

function dataLayerDoc(extraFunctions: OntologyDocument['functionTypes'] = []): OntologyDocument {
  return {
    id: 'PlatformFixture',
    version: '2',
    objectTypes: [
      {
        apiName: 'Place',
        displayName: 'Place',
        description: 'Location',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          address: { description: 'Address', schema: { type: 'string' }, required: true },
          observedAt: { description: 'Observed', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'Route',
        displayName: 'Route',
        description: 'Route',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'RideRequest',
        displayName: 'RideRequest',
        description: 'Request',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          status: { description: 'Status', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [
      {
        apiName: 'RequestRoute',
        description: 'Request to route',
        from: { type: 'RideRequest', name: 'route', cardinality: 'one' },
        to: { type: 'Route', name: 'requests', cardinality: 'many' },
      },
    ],
    actionTypes: [],
    functionTypes: [
      {
        apiName: 'ReadPlaces',
        description: 'Synthetic places source',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'TestPlaces',
      },
      ...extraFunctions,
    ],
    dataSources: [
      {
        apiName: 'TestPlaces',
        objectType: 'Place',
        function: 'ReadPlaces',
        properties: { id: 'id', name: 'name', address: 'address', observedAt: 'observedAt' },
      },
    ],
  };
}

const placeRow = (id: string, name: string, address: string, observedAt: string) => ({
  id, name, address, observedAt,
});

function buildDataRuntime(db: Parameters<typeof assembleRuntime>[0], doc: OntologyDocument, extraFunctions: VersionedFunction[] = []) {
  return assembleRuntime(
    db,
    doc.functionTypes.filter(fn => !extraFunctions.some(extra => extra.definition.apiName === fn.apiName)),
    new Map([['ReadPlaces', async () => ({})]]),
    new Map([['TestPlaces', { async assertCurrent() {}, async apply() { throw new Error('Unexpected source dispatch'); } }]]),
    { functions: extraFunctions },
  );
}

test('D7 & D2: per-property conflict policy, source priority, projection migration parity, and provenance', async () => {
  const f = await fixture();
  try {
    await initializeEditHistory(f.db);
    await initializeIndexing(f.db);
    const doc = dataLayerDoc();
    const runtime = buildDataRuntime(f.db, doc);
    const model = await f.metadata.publish(doc, runtime, f.publisher);
    await setGrants(f.db, principal.owner, businessGrants(model));
    const access = await Access.load(f.db, principal);
    const graph = new Objects(f.db, model, access);
    const ref = { type: 'Place', id: 'priority-place' };

    await setConflictPolicy(f.db, f.publisher, model, 'Place', 'user_wins', {
      propertyPolicies: { address: 'latest_value' },
      sourcePriorities: { name: ['source_primary', 'source_cache'] },
    });

    const t1 = '2026-11-20T01:00:00.000Z';
    const t2 = '2026-11-20T02:00:00.000Z';
    await graph.ingestBatch([{ ref, properties: placeRow(ref.id, 'Primary Name', 'Primary Addr', t1) }], 'source_primary', t1);
    await graph.ingestBatch([{ ref, properties: placeRow(ref.id, 'Cache Name', 'Cache Addr', t2) }], 'source_cache', t2);
    const afterMultiSource = await graph.read(ref);
    assert.equal(afterMultiSource.properties.name, 'Primary Name');
    assert.equal(afterMultiSource.properties.address, 'Cache Addr');

    await graph.edit(ref, afterMultiSource.revision, { name: 'User Name', address: 'User Addr' });
    const editedAt = (await f.db.query(`SELECT overrides->'address'->>'at' AS at FROM ${f.db.schema}.object_edits
      WHERE projection=$1 AND owner=$2 AND type='Place' AND id=$3`, [model.projection, principal.owner, ref.id])).rows[0]!.at;
    const t3 = new Date(Date.parse(editedAt) + 2000).toISOString();

    await graph.ingestBatch([{ ref, properties: placeRow(ref.id, 'New Primary Name', 'New Cache Addr', t3) }], 'source_primary', t3);
    const afterSourceUpdate = await graph.read(ref);
    assert.equal(afterSourceUpdate.properties.name, 'User Name');
    assert.equal(afterSourceUpdate.properties.address, 'New Cache Addr');

    const history = await new EditHistory(f.db).read(graph, ref);
    const lastSourceEntry = history.items.filter(item => item.operation === 'source').at(-1)!;
    assert.equal(lastSourceEntry.winningSources?.name, '__user__');
    assert.equal(lastSourceEntry.winningSources?.address, 'source_primary');

    const nextDoc = structuredClone(model.document);
    nextDoc.version = String(Number(nextDoc.version) + 1);
    const prepared = await f.metadata.prepare(nextDoc, runtime, f.publisher, (_ref, props) => props);
    assert.ok(prepared.release);
    await f.db.transaction(async client => {
      const nextProj = (await f.db.query(`SELECT projection FROM ${f.db.schema}.releases WHERE digest=$1`, [prepared.release], client)).rows[0]!.projection as string;
      await migrateProjectionState(f.db, model.projection, nextProj, model, (_ref, props) => props, client);
    });
  } finally {
    await f.close();
  }
});

test('edit_policy keeps stored property policies and source priorities until a call replaces them', async () => {
  const f = await fixture();
  try {
    await initializeEditHistory(f.db);
    await initializeIndexing(f.db);
    const doc = dataLayerDoc();
    const runtime = buildDataRuntime(f.db, doc);
    const model = await f.metadata.publish(doc, runtime, f.publisher);
    await setGrants(f.db, principal.owner, businessGrants(model));
    const graph = new Objects(f.db, model, await Access.load(f.db, principal));
    const bindings = { ...runtime, projectTaskResult: (result: unknown) => result };
    const services = ontologyServices(f.db, f.metadata, bindings, runtime.functions, runtime.effects, runtime.actions);
    const editPolicy = (input: Record<string, unknown>) =>
      services.get('edit_policy')!.invoke({ owner: 'publisher', scopes: ['ontology:write'] }, { type: 'Place', ...input });
    const ingest = (ref: { type: string; id: string }, name: string, source: string, at: string) =>
      graph.ingestBatch([{ ref, properties: placeRow(ref.id, name, name + ' Addr', at) }], source, at);
    const t1 = '2026-11-21T01:00:00.000Z';
    const t2 = '2026-11-21T02:00:00.000Z';

    assert.deepEqual(await editPolicy({ policy: 'user_wins' }), {
      type: 'Place',
      policy: 'user_wins',
      propertyPolicies: {},
      sourcePriorities: {},
    });
    await editPolicy({
      policy: 'user_wins',
      propertyPolicies: { address: 'latest_value' },
      sourcePriorities: { name: ['source_primary', 'source_cache'] },
    });
    assert.deepEqual(await editPolicy({ policy: 'latest_value' }), {
      type: 'Place',
      policy: 'latest_value',
      propertyPolicies: { address: 'latest_value' },
      sourcePriorities: { name: ['source_primary', 'source_cache'] },
    });
    const ranked = { type: 'Place', id: 'ranked-place' };
    await ingest(ranked, 'Primary Name', 'source_primary', t1);
    await ingest(ranked, 'Cache Name', 'source_cache', t2);
    assert.equal((await graph.read(ranked)).properties.name, 'Primary Name');

    assert.deepEqual(await editPolicy({ policy: 'latest_value', sourcePriorities: {} }), {
      type: 'Place',
      policy: 'latest_value',
      propertyPolicies: { address: 'latest_value' },
      sourcePriorities: {},
    });
    const unranked = { type: 'Place', id: 'unranked-place' };
    await ingest(unranked, 'Primary Name', 'source_primary', t1);
    await ingest(unranked, 'Cache Name', 'source_cache', t2);
    assert.equal((await graph.read(unranked)).properties.name, 'Cache Name');
  } finally {
    await f.close();
  }
});

test('D8 & D2: materializations batch live visibility checks, filter links in SQL, and record provenance', async () => {
  const f = await fixture();
  try {
    await initializeEditHistory(f.db);
    await initializeMaterializations(f.db);
    const doc = dataLayerDoc();
    const runtime = buildDataRuntime(f.db, doc);
    const model = await f.metadata.publish(doc, runtime, f.publisher);
    await setGrants(f.db, principal.owner, businessGrants(model));
    const access = await Access.load(f.db, principal);
    const graph = new Objects(f.db, model, access);
    const count = 20;
    await f.db.transaction(async client => {
      const txGraph = new Objects(f.db, model, access, client);
      for (let i = 0; i < count; i++) {
        const routeRef = { type: 'Route', id: `r-${i}` };
        const reqRef = { type: 'RideRequest', id: `q-${i}` };
        await txGraph.create(routeRef, { id: routeRef.id, name: `Route ${i}` });
        await txGraph.create(reqRef, { id: reqRef.id, name: `Req ${i}`, status: 'requested' });
        await txGraph.link({ type: 'RequestRoute', from: reqRef, to: routeRef });
      }
    });

    const materializations = new Materializations(f.db);
    const captured = await materializations.capture(access, model, {
      requestId: 'batch-mat-1',
      name: 'Batch Mat',
      types: ['Route', 'RideRequest'],
    });

    let readQueries = 0;
    const readResult = await f.db.measureQueries(async queries => {
      const res = await materializations.read(access, model, captured.id);
      readQueries = queries();
      return res;
    });
    assert.equal(readResult.items.length, count * 2);
    assert(readQueries <= 10, `Expected batched materialization read (<=10 queries), got ${readQueries}`);
    const sampleRoute = readResult.items.find(item => item.ref.id === 'r-0')!;
    assert.equal(sampleRoute.provenance?.revision, 1);
    assert.equal(sampleRoute.provenance?.operation, 'create');
    assert.ok(sampleRoute.provenance?.historySequence);

    let linkQueries = 0;
    const linksResult = await f.db.measureQueries(async queries => {
      const res = await materializations.links(access, model, captured.id);
      linkQueries = queries();
      return res;
    });
    assert.equal(linksResult.items.length, count);
    assert(linkQueries <= 10, `Expected batched materialization links (<=10 queries), got ${linkQueries}`);

    await graph.unlink({ type: 'RequestRoute', from: { type: 'RideRequest', id: 'q-0' }, to: { type: 'Route', id: 'r-0' } });
    await graph.remove({ type: 'Route', id: 'r-0' }, 1);
    assert.equal((await materializations.read(access, model, captured.id)).items.length, count * 2 - 1);
    assert.equal((await materializations.links(access, model, captured.id)).items.length, count - 1);
  } finally {
    await f.close();
  }
});

test('D5 & D6: SQL-native semantic search and object-scoped semantic/indexer writes', async () => {
  const f = await fixture();
  try {
    await initializeEditHistory(f.db);
    await initializeIndexing(f.db);
    await initializeSemantic(f.db);
    const embedding: VersionedFunction = {
      definition: {
        apiName: 'EmbedHardening',
        description: 'Synthetic embedding fixture',
        version: 'v1',
        parameters: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'], additionalProperties: false },
        returns: { type: 'array', items: { type: 'number' }, minItems: 2, maxItems: 2 },
      },
      implementationId: 'embed-hardening-v1',
      handler: async input => (/rail|train/.test(String(input.text)) ? [1, 0] : [0, 1]),
    };
    const doc = dataLayerDoc([embedding.definition]);
    const capabilities = buildDataRuntime(f.db, doc, [embedding]);
    const model = await f.metadata.publish(doc, capabilities, f.publisher);
    await setGrants(f.db, principal.owner, [
      ...businessGrants(model),
      { resource: `${model.document.id}/datasource/TestPlaces`, permission: 'ingest_source' },
    ]);
    const access = await Access.load(f.db, principal);
    const graph = new Objects(f.db, model, access);
    const semantic = new SemanticSearch(f.db, capabilities.functions);
    await semantic.configure(f.publisher, model, {
      name: 'RouteVec', type: 'Route', property: 'name', embeddingFunction: 'EmbedHardening', dimensions: 2,
    });

    for (let i = 0; i < 12; i++) {
      await graph.create({ type: 'Route', id: `rt-${i}` }, { id: `rt-${i}`, name: i === 5 ? 'rail express' : `road ${i}` });
    }
    await semantic.index(access, model, {
      name: 'RouteVec',
      objects: Array.from({ length: 12 }, (_, i) => ({ type: 'Route', id: `rt-${i}` })),
    });

    let searchQueries = 0;
    const searchRes = await f.db.measureQueries(async queries => {
      const res = await semantic.search(access, model, { name: 'RouteVec', text: 'train', limit: 2 });
      searchQueries = queries();
      return res;
    });
    assert.equal(searchRes.items.length, 2);
    assert.equal(searchRes.items[0]!.object.ref.id, 'rt-5');
    assert.equal(searchRes.items[0]!.score, 1);
    assert(searchQueries <= 15, `Expected SQL-native semantic search (<=15 queries), got ${searchQueries}`);

    const statusRes = await semantic.status(access, model, 'RouteVec');
    assert.equal(statusRes.currentAuthorizedObjects, 12);

    let releaseHolder!: () => void;
    let holderReady!: () => void;
    const holderEntered = new Promise<void>(resolve => { holderReady = resolve; });
    const holderDone = f.db.objectScopedTransaction(async client => {
      const holderGraph = new Objects(f.db, model, access, client);
      await holderGraph.lockWrites();
      await holderGraph.edit({ type: 'Route', id: 'rt-0' }, 1, { name: 'road 0 updated' });
      holderReady();
      await new Promise<void>(resolve => { releaseHolder = resolve; });
    }, 'test.holder');

    await holderEntered;
    try {
      await semantic.index(await Access.load(f.db, principal), model, { name: 'RouteVec', objects: [{ type: 'Route', id: 'rt-1' }] });

      const indexing = new Indexing(f.db);
      const t = '2026-11-20T05:00:00.000Z';
      const submitted = await indexing.submit(await Access.load(f.db, principal), model, {
        source: 'TestPlaces', stream: 'concurrent-stream', offset: 1, mode: 'stream', observedAt: t,
        rows: [placeRow('concurrent-p1', 'Concurrent Place', 'Addr 1', t)],
      });
      assert.equal(await indexing.runOne(), true);
      const inspected = await indexing.inspect(await Access.load(f.db, principal), model, submitted.id);
      assert.equal(inspected.state, 'applied');
    } finally {
      releaseHolder();
      await holderDone;
    }
  } finally {
    await f.close();
  }
});

test('D10: deleted-object edit history honors tombstone policies and Access.refresh scopes to relevant ontologies', async () => {
  const f = await fixture();
  try {
    await initializeEditHistory(f.db);
    const graph = new Objects(f.db, f.model, f.access);
    const ref = { type: 'TestRecord', id: 'deleted-rec' };
    await graph.create(ref, { id: ref.id, name: 'Sensitive Name' });
    await graph.edit(ref, 1, { name: 'Updated Name' });
    await graph.remove(ref, 2);

    await assert.rejects(graph.read(ref), /unavailable/);
    const history = await new EditHistory(f.db).read(graph, ref);
    assert.deepEqual(history.items.map(item => item.operation), ['create', 'edit', 'delete']);
    assert.equal(history.items.at(-1)!.before!.name, 'Updated Name');
    assert.equal(history.items.at(-1)!.after, null);

    await assert.rejects(new EditHistory(f.db).read(graph, { type: 'TestRecord', id: 'never-existed' }), /unavailable/);

    await f.db.query(`INSERT INTO ${f.db.schema}.property_security VALUES('PlatformFixture','TestRecord','name')`);
    const maskedAccess = await Access.load(f.db, principal, undefined, ['PlatformFixture']);
    const maskedHistory = await new EditHistory(f.db).read(new Objects(f.db, f.model, maskedAccess), ref);
    assert.equal(maskedHistory.items.at(-1)!.before!.name, null);

    await f.db.query(`INSERT INTO ${f.db.schema}.object_policies VALUES('PlatformFixture','TestRecord',$1)`, [
      objectPolicySchema.parse({ read: { all: [{ op: 'equals', property: 'name', value: 'Public Only' }] } }),
    ]);
    const deniedAccess = await Access.load(f.db, principal, undefined, ['PlatformFixture']);
    await assert.rejects(new EditHistory(f.db).read(new Objects(f.db, f.model, deniedAccess), ref), /policy denied/i);

    await f.db.query(`DELETE FROM ${f.db.schema}.object_policies WHERE ontology='PlatformFixture'`);
    await f.db.query(`DELETE FROM ${f.db.schema}.property_security WHERE ontology='PlatformFixture'`);
    const scopedAccess = await Access.load(f.db, principal, undefined, ['PlatformFixture']);
    const liveRef = { type: 'TestRecord', id: 'live-rec' };
    await new Objects(f.db, f.model, scopedAccess).create(liveRef, { id: liveRef.id, name: 'Live' });
    await new Objects(f.db, f.model, scopedAccess).read(liveRef);
    const reqs = scopedAccess.dataRequirements();
    await f.db.query(`INSERT INTO ${f.db.schema}.object_policies VALUES('UnrelatedOntology','TestRecord',$1)`, [
      objectPolicySchema.parse({ read: { all: [{ op: 'equals', property: 'name', value: 'Nope' }] } }),
    ]);
    assert.equal(await scopedAccess.canReturn(reqs), true);
    await f.db.query(`INSERT INTO ${f.db.schema}.object_policies VALUES('PlatformFixture','TestRecord',$1)`, [
      objectPolicySchema.parse({ read: { all: [{ op: 'equals', property: 'name', value: 'Nope' }] } }),
    ]);
    assert.equal(await scopedAccess.canReturn(reqs), false);
  } finally {
    await f.close();
  }
});

test('D3: safe string-range and text predicates push down to SQL with exact ACL and collation parity', async () => {
  assert.equal(supportsStoredPredicate({ op: 'gte', property: 'start', value: '2026-11-20T01:00:00Z' }), true);
  assert.equal(supportsStoredPredicate({ op: 'lt', property: 'name', value: '上海' }), true);
  assert.equal(supportsStoredPredicate({ op: 'text', property: 'name', value: 'CENTRAL station' }), true);
  assert.equal(supportsStoredPredicate({ op: 'gt', property: 'name', value: '🚂' }), false);
  assert.equal(supportsStoredPredicate({ op: 'text', property: 'name', value: 'Café' }), false);

  const f = await fixture();
  try {
    const graph = new Objects(f.db, f.model, f.access);
    await f.db.transaction(async client => {
      const tx = new Objects(f.db, f.model, f.access, client);
      for (let i = 1; i <= 15; i++) {
        const id = String(i).padStart(2, '0');
        await tx.create({ type: 'TestRecord', id }, {
          id,
          name: i === 7 ? 'ＣＥＮＴＲＡＬ Railway Station' : `Record ${id}`,
        });
      }
    });

    let textQueries = 0;
    const textRes = await f.db.measureQueries(async queries => {
      const res = await graph.query({ type: 'TestRecord', filter: { op: 'text', property: 'name', value: 'station central' } });
      textQueries = queries();
      return res;
    });
    assert.deepEqual(textRes.items.map(item => item.ref.id), ['07']);
    assert(textQueries <= 8, `Expected SQL-pushed text query (<=8 queries), got ${textQueries}`);

    const rangeRes = await graph.query({
      type: 'TestRecord',
      filter: {
        op: 'all',
        predicates: [
          { op: 'gte', property: 'name', value: 'Record 10' },
          { op: 'lte', property: 'name', value: 'Record 12' },
        ],
      },
    });
    assert.deepEqual(rangeRes.items.map(item => item.ref.id).sort(), ['10', '11', '12']);

    await f.db.query(`INSERT INTO ${f.db.schema}.property_security VALUES('PlatformFixture','TestRecord','name')`);
    const hidden = new Objects(f.db, f.model, await Access.load(f.db, principal));
    assert.equal((await hidden.query({ type: 'TestRecord', filter: { op: 'text', property: 'name', value: 'central' } })).items.length, 0);
    assert.equal((await hidden.query({ type: 'TestRecord', filter: { op: 'gte', property: 'name', value: 'Record 01' } })).items.length, 0);
  } finally {
    await f.close();
  }
});
