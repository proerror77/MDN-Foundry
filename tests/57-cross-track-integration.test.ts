import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { after, before, test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { Ontology } from '../packages/ontology/model.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { timeSeriesRefFormat } from '../packages/ontology/time-series.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { followLinksAsOf, readObjectAsOf } from '../packages/runtime/bitemporal.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { KernelClient } from '../packages/runtime/kernel/client.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { ObjectSets } from '../packages/runtime/object-sets.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { SemanticIndexer } from '../packages/runtime/semantic-indexer.js';
import { SemanticSearch } from '../packages/runtime/semantic.js';
import { TimeSeriesSync } from '../packages/runtime/time-series-sync.js';

function resolveKernelBinary(): string | undefined {
  if (process.env.EIGOS_KERNEL_BIN && existsSync(process.env.EIGOS_KERNEL_BIN)) return process.env.EIGOS_KERNEL_BIN;
  const debug = resolve('kernel/target/debug/eigos-kernel');
  if (existsSync(debug)) return debug;
  const release = resolve('kernel/target/release/eigos-kernel');
  if (existsSync(release)) return release;
  return undefined;
}

const kernelBin = resolveKernelBinary();
let managedContainer: string | undefined;
let pgUrl = process.env.EIGOS_TEST_DATABASE_URL ?? '';

before(async () => {
  if (!pgUrl) {
    managedContainer = 'eigos-test-' + randomUUID();
    execFileSync(
      'docker',
      [
        'run',
        '--detach',
        '--rm',
        '--name',
        managedContainer,
        '--publish',
        '127.0.0.1::5432',
        '--env',
        'POSTGRES_PASSWORD=synthetic-only',
        'postgres:17',
      ],
      { stdio: 'ignore' },
    );
    const address = execFileSync('docker', ['port', managedContainer, '5432/tcp'], { encoding: 'utf8' }).trim();
    pgUrl = `postgres://postgres:synthetic-only@${address}/postgres`;
    process.env.EIGOS_TEST_DATABASE_URL = pgUrl;
  }
  const deadline = Date.now() + 60_000;
  for (;;) {
    const client = new pg.Client({ connectionString: pgUrl, connectionTimeoutMillis: 1000 });
    client.on('error', () => {});
    try {
      await client.connect();
      await client.end();
      break;
    } catch (error) {
      await client.end().catch(() => {});
      if (Date.now() >= deadline) throw error;
      await delay(100);
    }
  }
});

after(() => {
  if (managedContainer) {
    try {
      execFileSync('docker', ['stop', managedContainer], { stdio: 'ignore' });
    } catch {}
  }
});

function embedStub(text: string): number[] {
  const s = text.toLowerCase();
  const raw = [s.includes('tokyo') ? 3 : 0.2, s.includes('shibuya') ? 3 : 0.2, 0.5, 0.25];
  const norm = Math.hypot(...raw) || 1;
  return raw.map(v => v / norm);
}

function buildCrossTrackDocument(version = '1.0.0', includeExtraTier = false): OntologyDocument {
  const doc: OntologyDocument = {
    id: 'CrossTrackOntology',
    version,
    interfaceTypes: [],
    dataSources: [],
    functionTypes: [
      {
        apiName: 'embedText',
        version: '1.0.0',
        description: 'Deterministic embedding function',
        parameters: { type: 'object', required: ['text'], properties: { text: { type: 'string' } }, additionalProperties: false },
        returns: { type: 'array', items: { type: 'number' } },
      },
    ],
    objectTypes: [
      {
        apiName: 'EventTrip',
        displayName: 'Event Trip',
        description: 'Strictly private personal itinerary object',
        scope: 'owner',
        bitemporal: true,
        primaryKey: 'id',
        titleProperty: 'title',
        interfaces: {},
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          status: {
            description: 'Dispatch state',
            schema: { type: 'string', enum: ['requested', 'dispatched', 'completed'] },
            required: true,
          },
          ...(includeExtraTier
            ? { tierLabel: { description: 'Migrated tier label', schema: { type: 'string' }, required: true } }
            : {}),
        },
      },
      {
        apiName: 'OrgHub',
        displayName: 'Organization Hub',
        description: 'Shared Organization hub with bitemporal history and telemetry',
        scope: 'organization',
        bitemporal: true,
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {},
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          notes: { description: 'Searchable notes', schema: { type: 'string' }, required: false },
          loadSeries: {
            description: 'Hub occupancy time series',
            schema: {
              type: 'object',
              format: timeSeriesRefFormat,
              properties: {
                sync: { type: 'string' },
                seriesId: { type: 'string' },
                valueKind: { type: 'string', enum: ['numeric', 'string'] },
              },
              required: ['sync', 'seriesId'],
              additionalProperties: false,
            },
            required: false,
          },
        },
      },
    ],
    actionTypes: [
      {
        apiName: 'DispatchFast',
        description: 'Fast dispatch transition',
        parameters: {
          type: 'object',
          required: ['trip', 'revision'],
          properties: {
            trip: { type: 'object', required: ['type', 'id'], properties: { type: { type: 'string' }, id: { type: 'string' } }, additionalProperties: false },
            revision: { type: 'integer', minimum: 1 },
          },
          additionalProperties: false,
        },
        objectParameters: { trip: 'EventTrip' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'trip' },
            expectedRevision: { parameter: 'revision' },
            properties: { status: { literal: 'dispatched' } },
          },
        ],
        result: { type: 'EventTrip', id: { parameter: 'trip', path: ['id'] } },
      },
      {
        apiName: 'DispatchStandard',
        description: 'Standard dispatch transition between the same states',
        parameters: {
          type: 'object',
          required: ['trip', 'revision'],
          properties: {
            trip: { type: 'object', required: ['type', 'id'], properties: { type: { type: 'string' }, id: { type: 'string' } }, additionalProperties: false },
            revision: { type: 'integer', minimum: 1 },
          },
          additionalProperties: false,
        },
        objectParameters: { trip: 'EventTrip' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'trip' },
            expectedRevision: { parameter: 'revision' },
            properties: { status: { literal: 'dispatched' } },
          },
        ],
        result: { type: 'EventTrip', id: { parameter: 'trip', path: ['id'] } },
      },
      {
        apiName: 'RefreshEta',
        description: 'Self-loop action on dispatched state',
        parameters: {
          type: 'object',
          required: ['trip', 'revision'],
          properties: {
            trip: { type: 'object', required: ['type', 'id'], properties: { type: { type: 'string' }, id: { type: 'string' } }, additionalProperties: false },
            revision: { type: 'integer', minimum: 1 },
          },
          additionalProperties: false,
        },
        objectParameters: { trip: 'EventTrip' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'trip' },
            expectedRevision: { parameter: 'revision' },
            properties: { status: { literal: 'dispatched' } },
          },
        ],
        result: { type: 'EventTrip', id: { parameter: 'trip', path: ['id'] } },
      },
    ],
    linkTypes: [
      {
        apiName: 'TripHubs',
        description: 'Cross-scope link from private EventTrip to shared OrgHub with edge properties',
        from: { type: 'EventTrip', name: 'hubs', cardinality: 'many' },
        to: { type: 'OrgHub', name: 'trips', cardinality: 'many' },
        properties: {
          seatTier: { description: 'Seat tier', schema: { type: 'string' }, required: false },
        },
      },
    ],
  };

  addProcessLogs(doc, [{ type: 'EventTrip', property: 'status' }]);
  const statusLog = doc.objectTypes.find(t => t.apiName === 'EventTripStatusLog')!;
  statusLog.machinery = {
    states: [{ name: 'requested' }, { name: 'dispatched' }, { name: 'completed', terminal: true }],
    transitions: [
      { from: 'requested', to: 'dispatched', action: 'DispatchFast', execution: { subject: 'trip' } },
      { from: 'requested', to: 'dispatched', action: 'DispatchStandard', execution: { subject: 'trip' } },
      { from: 'dispatched', to: 'dispatched', action: 'RefreshEta', execution: { subject: 'trip' } },
      { from: 'dispatched', to: 'completed' },
    ],
  };

  return new Ontology(doc).document;
}

function makeRuntime(targetDb: Database, doc: OntologyDocument) {
  const embedDef = new Ontology(doc).resolvedDocument.functionTypes.find(f => f.apiName === 'embedText')! as OntologyDocument['functionTypes'][number] & {
    version: string;
  };
  return assembleRuntime(targetDb, [], new Map(), new Map(), {
    functions: [
      {
        definition: embedDef,
        implementationId: 'embed-hub-v1',
        handler: async (raw: Record<string, unknown>) => embedStub(String((raw as { text: string }).text)),
      },
    ],
  });
}

test('Cross-track integration: cross-scope links + edge properties survive transform prepare/catchUp/activate, shared asOf + TimeSeriesSync lineage, and Machinery Access.describe', async () => {
  const schema = 'eigos_xt_' + randomUUID().replaceAll('-', '').slice(0, 14);
  const db = new Database(pgUrl, schema);
  let kernel: KernelClient | undefined;
  try {
    await initializeDatabase(db);
    const docV1 = buildCrossTrackDocument('1.0.0', false);
    const metadata = new Metadata(db, docV1.id);
    const runtimeV1 = makeRuntime(db, docV1);
    await setGrants(db, 'xt-pub', [
      { resource: docV1.id, permission: 'edit_definition' },
      { resource: docV1.id, permission: 'manage_definition' },
    ]);
    const pubAccess = await Access.load(db, { owner: 'xt-pub', scopes: [] });
    const modelV1 = await metadata.publish(docV1, runtimeV1, pubAccess);

    // 1. Verify Access.describe with restricted principal (no Action grants) produces a valid Ontology
    //    (deduplicating [requested, dispatched, null] and dropping actionless self-loop [dispatched, dispatched]).
    await setGrants(db, 'restricted-viewer', [
      { resource: docV1.id, permission: 'view_definition' },
      { resource: resource(docV1.id, 'object', 'EventTrip'), permission: 'view_objects' },
      { resource: resource(docV1.id, 'object', 'EventTripStatusLog'), permission: 'view_objects' },
    ]);
    const restrictedAccess = await Access.load(db, { owner: 'restricted-viewer', scopes: ['ontology:read'] });
    const described = restrictedAccess.describe(modelV1, true);
    const compiledDescribed = new Ontology(described);
    const describedTransitions = compiledDescribed.object('EventTripStatusLog').machinery!.transitions;
    assert.equal(describedTransitions.length, 2);
    assert.deepEqual(
      describedTransitions.map(t => [t.from, t.to, t.action ?? null]),
      [
        ['requested', 'dispatched', null],
        ['dispatched', 'completed', null],
      ],
    );

    // 2. Set up Organization `acme` with `alice` (admin) and `bob` (viewer).
    for (const user of ['alice', 'bob']) {
      await setGrants(db, user, [
        ...businessGrants(modelV1),
        { resource: `${docV1.id}/timeseries/hub-load`, permission: 'ingest_source' },
      ]);
    }
    const organizations = new Organizations(db);
    const aliceAccess = () => Access.load(db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
    const bobAccess = () => Access.load(db, { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] });
    await organizations.create(await aliceAccess(), { id: 'acme', displayName: 'Acme Hubs' });
    await organizations.setMember(await aliceAccess(), { organizationId: 'acme', memberOwner: 'bob', role: 'viewer' });

    // 3. Create shared `OrgHub` in `org:acme`, ingest telemetry into `org:acme`, and create cross-scope link from `alice` private `EventTrip`!
    const aliceOrgGraphV1 = new Objects(db, modelV1, (await aliceAccess()).forOrganization('acme'));
    await aliceOrgGraphV1.create(
      { type: 'OrgHub', id: 'hub-shibuya' },
      {
        id: 'hub-shibuya',
        name: 'Shibuya Hub v1',
        notes: 'Tokyo Shibuya transit hub',
        loadSeries: { sync: 'hub-load', seriesId: 'shibuya-occ', valueKind: 'numeric' },
      },
    );
    const hubCreated = await aliceOrgGraphV1.read({ type: 'OrgHub', id: 'hub-shibuya' });

    const tsSync = new TimeSeriesSync(db);
    await tsSync.ingest((await aliceAccess()).forOrganization('acme'), modelV1, {
      sync: 'hub-load',
      seriesId: 'shibuya-occ',
      points: [
        { ts: '2026-06-01T10:00:00Z', value: 42 },
        { ts: '2026-06-01T10:05:00Z', value: 64 },
      ],
    });

    const aliceGraphV1 = new Objects(db, modelV1, await aliceAccess());
    await aliceGraphV1.create(
      { type: 'EventTrip', id: 'trip-1' },
      { id: 'trip-1', title: 'Alice Morning Commute', status: 'requested' },
    );
    await aliceGraphV1.link(
      {
        type: 'TripHubs',
        from: { type: 'EventTrip', id: 'trip-1' },
        to: { type: 'OrgHub', id: 'hub-shibuya' },
        properties: { seatTier: 'vip' },
      },
    );

    await delay(30);
    const snapshotT1 = new Date().toISOString();
    await delay(30);

    await aliceOrgGraphV1.edit({ type: 'OrgHub', id: 'hub-shibuya' }, hubCreated.revision, {
      name: 'Shibuya Hub v2',
    });

    // Save a dynamic ObjectSet owned by `alice` referencing an Organization-scoped ObjectSet owned by `org:acme`.
    const objectSets = new ObjectSets(db);
    const orgSavedSet = await objectSets.save(
      (await aliceAccess()).forOrganization('acme'),
      modelV1,
      {
        requestId: 'save-org-hubs-set',
        name: 'All Org Hubs',
        mode: 'dynamic',
        set: { op: 'query', query: { type: 'OrgHub' } },
        readers: [],
      },
    );
    await objectSets.save(await aliceAccess(), modelV1, {
      requestId: 'save-alice-ref-org-set',
      name: 'Alice Reference To Org Hubs',
      mode: 'dynamic',
      set: { op: 'saved', id: orgSavedSet.id },
      readers: [],
    });

    // 4. Stage breaking/transform release v2 (`tierLabel` required on `EventTrip`), add concurrent delta link `trip-2 -> hub-shibuya`, catchUp, and activate!
    const docV2 = buildCrossTrackDocument('2.0.0', true);
    const runtimeV2 = makeRuntime(db, docV2);
    const transform = (ref: { type: string; id: string }, props: Record<string, unknown>) =>
      ref.type === 'EventTrip' ? { ...props, tierLabel: String(props.tierLabel ?? 'gold') } : props;

    const candidateV2 = await metadata.prepare(docV2, runtimeV2, await Access.load(db, { owner: 'xt-pub', scopes: [] }), transform, undefined, {
      affectedTypes: ['EventTrip'],
    });
    assert.notEqual(candidateV2.projection, modelV1.projection, 'transform release stages into a candidate projection');

    // Concurrent write in live v1 before catchUp: create `trip-2` and cross-scope link with `{ seatTier: 'standard' }`.
    await aliceGraphV1.create(
      { type: 'EventTrip', id: 'trip-2' },
      { id: 'trip-2', title: 'Alice Evening Return', status: 'requested' },
    );
    await aliceGraphV1.link({
      type: 'TripHubs',
      from: { type: 'EventTrip', id: 'trip-2' },
      to: { type: 'OrgHub', id: 'hub-shibuya' },
      properties: { seatTier: 'standard' },
    });

    const caughtUp = await metadata.catchUp(candidateV2.release, runtimeV2, await Access.load(db, { owner: 'xt-pub', scopes: [] }));
    assert.equal(caughtUp.objectsUpdated, 1);
    assert.equal(caughtUp.linksAdded, 1);

    const modelV2 = await metadata.activate(candidateV2.release, runtimeV2, await Access.load(db, { owner: 'xt-pub', scopes: [] }));
    await setGrants(db, 'alice', [
      ...businessGrants(modelV2),
      { resource: `${docV2.id}/timeseries/hub-load`, permission: 'ingest_source' },
    ]);
    await setGrants(db, 'bob', [
      ...businessGrants(modelV2),
      { resource: `${docV2.id}/timeseries/hub-load`, permission: 'ingest_source' },
    ]);

    // 5. Verify cross-scope links & link properties survived transform projection + catchUp, with strict isolation!
    const aliceGraphV2 = new Objects(db, modelV2, await aliceAccess());
    const bobGraphV2 = new Objects(db, modelV2, await bobAccess());
    const aliceTrip1 = await aliceGraphV2.read({ type: 'EventTrip', id: 'trip-1' });
    assert.equal(aliceTrip1.properties.tierLabel, 'gold');

    const aliceReverseTrips = await aliceGraphV2.follow({ type: 'OrgHub', id: 'hub-shibuya' }, 'trips');
    assert.deepEqual(aliceReverseTrips.map(o => o.ref.id).sort(), ['trip-1', 'trip-2']);
    const bobReverseTrips = await bobGraphV2.follow({ type: 'OrgHub', id: 'hub-shibuya' }, 'trips');
    assert.deepEqual(bobReverseTrips, [], 'viewer bob must never see alice private cross-scope trips');

    const trip1Links = await aliceGraphV2.readLinks({ type: 'EventTrip', id: 'trip-1' }, 'hubs');
    assert.equal(trip1Links.length, 1);
    assert.deepEqual(trip1Links[0]?.properties, { seatTier: 'vip' });
    const trip2Links = await aliceGraphV2.readLinks({ type: 'EventTrip', id: 'trip-2' }, 'hubs');
    assert.equal(trip2Links.length, 1);
    assert.deepEqual(trip2Links[0]?.properties, { seatTier: 'standard' });

    // 6. Verify bi-temporal `asOf` across transform release lineage for BOTH shared OrgHub and cross-scope links!
    const bobHubAtT1 = await readObjectAsOf(bobGraphV2, { type: 'OrgHub', id: 'hub-shibuya' }, { knowledgeAt: snapshotT1 });
    assert.equal(bobHubAtT1.properties.name, 'Shibuya Hub v1');
    const aliceTripsAtT1 = await followLinksAsOf(
      aliceGraphV2,
      { type: 'OrgHub', id: 'hub-shibuya' },
      'trips',
      'OrgHub',
      { knowledgeAt: snapshotT1 },
    );
    assert.deepEqual(aliceTripsAtT1.map(o => o.ref.id), ['trip-1']);
    assert.equal(aliceTripsAtT1[0]?.properties.tierLabel, 'gold', 'historical snapshot forward-projects through registered transform');
    const bobTripsAtT1 = await followLinksAsOf(
      bobGraphV2,
      { type: 'OrgHub', id: 'hub-shibuya' },
      'trips',
      'OrgHub',
      { knowledgeAt: snapshotT1 },
    );
    assert.deepEqual(bobTripsAtT1, [], 'bi-temporal reverse link traversal never leaks alice private trips to bob');

    // 7. Verify TimeSeriesSync read on shared `OrgHub` by `bob` across multi-projection lineage (Postgres + live Rust DataFusion kernel)!
    const tsFallback = await tsSync.read(await bobAccess(), modelV2, {
      object: { type: 'OrgHub', id: 'hub-shibuya' },
      property: 'loadSeries',
    });
    assert.equal(tsFallback.engine, 'postgres');
    assert.deepEqual(tsFallback.points?.map(p => p.value), [42, 64]);

    if (kernelBin) {
      kernel = await KernelClient.start(kernelBin, { EIGOS_KERNEL_POLL_MS: '0', EIGOS_KERNEL_DATABASE_URL: pgUrl });
      await kernel.load(db, modelV2, pgUrl);
      const tsKernel = await tsSync.read(
        await bobAccess(),
        modelV2,
        { object: { type: 'OrgHub', id: 'hub-shibuya' }, property: 'loadSeries' },
        kernel,
      );
      assert.equal(tsKernel.engine, 'datafusion');
      assert.deepEqual(tsKernel.points?.map(p => p.value), [42, 64]);
    }
  } finally {
    await kernel?.stop();
    await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`).catch(() => {});
    await db.close();
  }
});

test('In-place publish under active NOSUPERUSER NOBYPASSRLS Owner RLS (with ownerIsolation=false CLI Database) repoints multi-owner & org semantic indexes', async () => {
  const schema = 'eigos_xtrls_' + randomUUID().replaceAll('-', '').slice(0, 12);
  const roleName = 'eigos_xtrls_role_' + randomUUID().replaceAll('-', '').slice(0, 10);
  const adminDb = new Database(pgUrl, schema);
  let cliRlsDb: Database | undefined;
  try {
    await initializeDatabase(adminDb);
    const docV1 = buildCrossTrackDocument('1.0.0', false);
    const runtime = makeRuntime(adminDb, docV1);
    await setGrants(adminDb, 'deployment', [
      { resource: docV1.id, permission: 'edit_definition' },
      { resource: docV1.id, permission: 'manage_definition' },
    ]);
    const adminMeta = new Metadata(adminDb, docV1.id);
    const pubAccess = await Access.load(adminDb, { owner: 'deployment', scopes: [] });
    const modelV1 = await adminMeta.publish(docV1, runtime, pubAccess);

    for (const u of ['alice', 'bob']) {
      await setGrants(adminDb, u, businessGrants(modelV1));
    }
    const orgs = new Organizations(adminDb);
    await orgs.create(await Access.load(adminDb, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] }), {
      id: 'acme',
      displayName: 'Acme Org',
    });

    const semantic = new SemanticSearch(adminDb, runtime.functions);
    await semantic.configure(pubAccess, modelV1, {
      name: 'hubNotesIdx',
      type: 'OrgHub',
      property: 'notes',
      embeddingFunction: 'embedText',
      dimensions: 4,
    });

    // Seed semantic vectors & cursors across TWO private owners ('alice', 'bob') AND shared org ('org:acme')!
    for (const owner of ['alice', 'bob', 'org:acme']) {
      await adminDb.query(
        `INSERT INTO ${adminDb.schema}.semantic_vectors(ontology,release,name,owner,type,id,revision,text_digest,binding,dimensions,vector)
         VALUES($1,$2,'hubNotesIdx',$3,'OrgHub',$4,1,'d1',$5,4,$6::jsonb)`,
        [docV1.id, modelV1.release, owner, `hub-${owner}`, modelV1.bindings.functions.embedText, JSON.stringify([0.5, 0.5, 0.5, 0.5])],
      );
      await adminDb.query(
        `INSERT INTO ${adminDb.schema}.semantic_index_cursors(ontology,release,name,owner,principal,position,backfill_pending,state)
         VALUES($1,$2,'hubNotesIdx',$3,$4,0,false,'active')`,
        [docV1.id, modelV1.release, owner, JSON.stringify({ owner, scopes: ['ontology:read'] })],
      );
    }

    await installOwnerIsolation(adminDb);

    await adminDb.query(`CREATE ROLE ${roleName} LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS`);
    await adminDb.query(`GRANT USAGE ON SCHEMA ${adminDb.schema} TO ${roleName}`);
    await adminDb.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${adminDb.schema} TO ${roleName}`);
    await adminDb.query(`GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} TO ${roleName}`);

    const parsed = new URL(pgUrl);
    const rlsUrl = `postgres://${roleName}:synthetic-only@${parsed.host}${parsed.pathname}`;
    // Deliberately pass `ownerIsolation = false` (default when `EIGOS_ENFORCE_OWNER_RLS` env is unset in CLI)!
    cliRlsDb = new Database(rlsUrl, schema, adminDb.runtimeId, undefined, false);
    const cliMeta = new Metadata(cliRlsDb, docV1.id);
    const cliRuntime = makeRuntime(cliRlsDb, docV1);

    // Additive compatible v1.1 release adding optional property `region` on `OrgHub`.
    const docV11 = structuredClone(docV1);
    docV11.version = '1.1.0';
    docV11.objectTypes.find(t => t.apiName === 'OrgHub')!.properties.region = {
      description: 'Optional region tag',
      schema: { type: 'string' },
      required: false,
    };

    const cliPubAccess = await Access.load(cliRlsDb, { owner: 'deployment', scopes: [] });
    const modelV11 = await cliMeta.publish(docV11, cliRuntime, cliPubAccess);
    assert.equal(modelV11.projection, modelV1.projection, 'additive release under Owner RLS reuses projection in-place');

    // Verify ALL THREE scopes ('alice', 'bob', 'org:acme') had BOTH semantic_vectors AND semantic_index_cursors repointed to modelV11.release!
    const vecReleases = (
      await adminDb.query<{ owner: string; release: string }>(
        `SELECT owner, release FROM ${adminDb.schema}.semantic_vectors ORDER BY owner`,
      )
    ).rows;
    assert.deepEqual(vecReleases, [
      { owner: 'alice', release: modelV11.release },
      { owner: 'bob', release: modelV11.release },
      { owner: 'org:acme', release: modelV11.release },
    ]);

    const curReleases = (
      await adminDb.query<{ owner: string; release: string }>(
        `SELECT owner, release FROM ${adminDb.schema}.semantic_index_cursors ORDER BY owner`,
      )
    ).rows;
    assert.deepEqual(curReleases, [
      { owner: 'alice', release: modelV11.release },
      { owner: 'bob', release: modelV11.release },
      { owner: 'org:acme', release: modelV11.release },
    ]);
  } finally {
    await cliRlsDb?.close();
    await adminDb.query(`DROP SCHEMA IF EXISTS ${adminDb.schema} CASCADE`).catch(() => {});
    if (/^[a-z0-9_]+$/.test(roleName)) {
      await adminDb.query(`DROP ROLE IF EXISTS ${roleName}`).catch(() => {});
    }
    await adminDb.close();
  }
});

test('Regression (PR #17 Finding 4): SemanticSearch.enableAutoIndex + SemanticIndexer.scanOne preserve actorOwner for Organization and Shared Catalog scopes under active Owner RLS', async () => {
  const schema = 'eigos_semactor_' + randomUUID().replaceAll('-', '').slice(0, 12);
  const roleName = 'eigos_semactor_role_' + randomUUID().replaceAll('-', '').slice(0, 10);
  const adminDb = new Database(pgUrl, schema);
  let rlsDb: Database | undefined;
  try {
    await initializeDatabase(adminDb);
    const doc = buildCrossTrackDocument('1.0.0', false);
    doc.objectTypes.push({
      apiName: 'SharedGuide',
      displayName: 'Shared Guide',
      description: 'Shared catalog guide',
      scope: 'shared',
      primaryKey: 'id',
      titleProperty: 'title',
      interfaces: {},
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        title: { description: 'Title', schema: { type: 'string' }, required: true },
        body: { description: 'Body', schema: { type: 'string' }, required: true },
      },
    });
    const runtime = makeRuntime(adminDb, doc);
    await setGrants(adminDb, 'pub-actor', [
      { resource: doc.id, permission: 'edit_definition' },
      { resource: doc.id, permission: 'manage_definition' },
    ]);
    const adminMeta = new Metadata(adminDb, doc.id);
    const model = await adminMeta.publish(doc, runtime, await Access.load(adminDb, { owner: 'pub-actor', scopes: [] }));

    await setGrants(adminDb, 'pub-actor', [
      ...businessGrants(model),
      { resource: doc.id, permission: 'edit_definition' },
      { resource: doc.id, permission: 'manage_definition' },
    ]);
    await setGrants(adminDb, 'org-editor', businessGrants(model));
    await setGrants(adminDb, 'org-admin', businessGrants(model));

    const orgs = new Organizations(adminDb);
    await orgs.create(await Access.load(adminDb, { owner: 'org-admin', scopes: ['ontology:read', 'ontology:write'] }), {
      id: 'acme',
      displayName: 'Acme Semantic Org',
    });
    await orgs.setMember(await Access.load(adminDb, { owner: 'org-admin', scopes: ['ontology:read', 'ontology:write'] }), {
      organizationId: 'acme',
      memberOwner: 'org-editor',
      role: 'editor',
    });

    const adminSemantic = new SemanticSearch(adminDb, runtime.functions);
    const pubAccess = await Access.load(adminDb, { owner: 'pub-actor', scopes: ['ontology:read', 'ontology:write'] });
    await adminSemantic.configure(pubAccess, model, {
      name: 'orgHubNotes',
      type: 'OrgHub',
      property: 'notes',
      embeddingFunction: 'embedText',
      dimensions: 4,
    });
    await adminSemantic.configure(pubAccess, model, {
      name: 'sharedGuideBody',
      type: 'SharedGuide',
      property: 'body',
      embeddingFunction: 'embedText',
      dimensions: 4,
    });

    await installOwnerIsolation(adminDb);
    await adminDb.query(`CREATE ROLE ${roleName} LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS`);
    await adminDb.query(`GRANT USAGE ON SCHEMA ${adminDb.schema} TO ${roleName}`);
    await adminDb.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${adminDb.schema} TO ${roleName}`);
    await adminDb.query(`GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} TO ${roleName}`);

    const parsed = new URL(pgUrl);
    const rlsUrl = `postgres://${roleName}:synthetic-only@${parsed.host}${parsed.pathname}`;
    rlsDb = new Database(rlsUrl, schema, adminDb.runtimeId, undefined, true);
    const rlsRuntime = makeRuntime(rlsDb, doc);
    const rlsMeta = new Metadata(rlsDb, doc.id);
    const rlsSemantic = new SemanticSearch(rlsDb, rlsRuntime.functions);
    const indexer = new SemanticIndexer(rlsDb, rlsMeta, rlsRuntime.functions);

    // 1. Seed initial OrgHub + SharedGuide objects, then enable auto-index via forOrganization() and forSharedCatalog() with backfill=true!
    await rlsDb.withOwner('org-editor', async () => {
      const editorAccess = (await Access.load(rlsDb!, { owner: 'org-editor', scopes: ['ontology:read', 'ontology:write'] })).forOrganization('acme');
      await new Objects(rlsDb!, model, editorAccess).create(
        { type: 'OrgHub', id: 'hub-1' },
        { id: 'hub-1', name: 'Shibuya Hub', notes: 'Tokyo Shibuya hub notes' },
      );
      await rlsSemantic.enableAutoIndex(editorAccess, model, { name: 'orgHubNotes', backfill: true });
    });

    await rlsDb.withOwner('pub-actor', async () => {
      const catAccess = (await Access.load(rlsDb!, { owner: 'pub-actor', scopes: ['ontology:read', 'ontology:write'] })).forSharedCatalog();
      await new Objects(rlsDb!, model, catAccess).create(
        { type: 'SharedGuide', id: 'guide-1' },
        { id: 'guide-1', title: 'Tokyo Transit', body: 'Shibuya Tokyo transit guide' },
      );
      await rlsSemantic.enableAutoIndex(catAccess, model, { name: 'sharedGuideBody', backfill: true });
    });

    // Verify stored principals persisted `actorOwner`!
    const storedCursors = (
      await adminDb.query<{ owner: string; principal: { owner: string; actorOwner?: string }; state: string }>(
        `SELECT owner, principal, state FROM ${adminDb.schema}.semantic_index_cursors ORDER BY owner`,
      )
    ).rows;
    assert.equal(storedCursors.length, 2);
    assert.equal(storedCursors[0]!.owner, 'org:acme');
    assert.equal(storedCursors[0]!.principal.actorOwner, 'org-editor');
    assert.equal(storedCursors[1]!.owner, 'shared:public');
    assert.equal(storedCursors[1]!.principal.actorOwner, 'pub-actor');

    // 2. Run SemanticIndexer.scanOne(true) for backfill on BOTH cursors under active Owner RLS!
    assert.equal(await indexer.scanOne(true), true);
    assert.equal(await indexer.scanOne(true), true);

    // 3. Create incremental updates after backfill and advance both cursors via change_commits!
    await rlsDb.withOwner('org-editor', async () => {
      const editorAccess = (await Access.load(rlsDb!, { owner: 'org-editor', scopes: ['ontology:read', 'ontology:write'] })).forOrganization('acme');
      await new Objects(rlsDb!, model, editorAccess).create(
        { type: 'OrgHub', id: 'hub-2' },
        { id: 'hub-2', name: 'Shinjuku Hub', notes: 'Tokyo station hub' },
      );
    });
    await rlsDb.withOwner('pub-actor', async () => {
      const catAccess = (await Access.load(rlsDb!, { owner: 'pub-actor', scopes: ['ontology:read', 'ontology:write'] })).forSharedCatalog();
      await new Objects(rlsDb!, model, catAccess).create(
        { type: 'SharedGuide', id: 'guide-2' },
        { id: 'guide-2', title: 'Shibuya Dining', body: 'Shibuya ramen guide' },
      );
    });

    assert.equal(await indexer.scanOne(true), true);
    assert.equal(await indexer.scanOne(true), true);

    // Both cursors must remain active with error=NULL and both searches must return both objects!
    const afterCursors = (
      await adminDb.query<{ owner: string; state: string; error: string | null }>(
        `SELECT owner, state, error FROM ${adminDb.schema}.semantic_index_cursors ORDER BY owner`,
      )
    ).rows;
    assert.deepEqual(afterCursors, [
      { owner: 'org:acme', state: 'active', error: null },
      { owner: 'shared:public', state: 'active', error: null },
    ]);

    await rlsDb.withOwner('org-editor', async () => {
      const editorAccess = (await Access.load(rlsDb!, { owner: 'org-editor', scopes: ['ontology:read', 'ontology:write'] })).forOrganization('acme');
      const orgHits = await rlsSemantic.search(editorAccess, model, { name: 'orgHubNotes', text: 'tokyo shibuya', limit: 10 });
      assert.deepEqual(orgHits.items.map(i => i.object.ref.id).sort(), ['hub-1', 'hub-2']);
    });
    await rlsDb.withOwner('pub-actor', async () => {
      const catAccess = (await Access.load(rlsDb!, { owner: 'pub-actor', scopes: ['ontology:read', 'ontology:write'] })).forSharedCatalog();
      const catHits = await rlsSemantic.search(catAccess, model, { name: 'sharedGuideBody', text: 'tokyo shibuya', limit: 10 });
      assert.deepEqual(catHits.items.map(i => i.object.ref.id).sort(), ['guide-1', 'guide-2']);
    });

    // 4. Revoking org-editor's membership must cause the org:acme cursor to transition cleanly to 'error' on next scan!
    await orgs.removeMember(
      await Access.load(adminDb, { owner: 'org-admin', scopes: ['ontology:read', 'ontology:write'] }),
      { organizationId: 'acme', memberOwner: 'org-editor' },
    );
    await adminDb.query(`UPDATE ${adminDb.schema}.semantic_index_cursors SET last_scan=NULL WHERE owner='org:acme'`);
    await indexer.scanOne(true);
    const revokedRow = (
      await adminDb.query<{ state: string; error: string | null }>(
        `SELECT state, error FROM ${adminDb.schema}.semantic_index_cursors WHERE owner='org:acme'`,
      )
    ).rows[0]!;
    assert.equal(revokedRow.state, 'error');
    assert.ok(revokedRow.error && /no longer an active member|access to the indexed scope|permission/i.test(revokedRow.error));
  } finally {
    await rlsDb?.close();
    await adminDb.query(`DROP SCHEMA IF EXISTS ${adminDb.schema} CASCADE`).catch(() => {});
    if (/^[a-z0-9_]+$/.test(roleName)) {
      await adminDb.query(`DROP ROLE IF EXISTS ${roleName}`).catch(() => {});
    }
    await adminDb.close();
  }
});
