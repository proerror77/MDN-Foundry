import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import {
  Conflict,
  InvalidInput,
  NotFound,
  PermissionDenied,
  digest,
  type Principal,
} from '../packages/core/identity.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Actions } from '../packages/runtime/actions.js';
import { initializeActionUndo } from '../packages/runtime/action-journal.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation, initializeAutomation } from '../packages/runtime/automation.js';
import { Database } from '../packages/runtime/database.js';
import { initializeEffects } from '../packages/runtime/effects.js';
import type { VersionedFunction } from '../packages/runtime/functions.js';
import { defaultKernels } from '../packages/runtime/kernel/registry.js';
import { Materializations, initializeMaterializations } from '../packages/runtime/materializations.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import {
  ensureCheckConstraintOnline,
  pgStagingIdentifier,
  runLockSafeDdl,
} from '../packages/runtime/online-migration.js';
import {
  OntologyDataMigrations,
  initializeOntologyDataMigrations,
} from '../packages/runtime/ontology-migrations.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { Scenarios, initializeScenarioLifecycle } from '../packages/runtime/scenarios.js';
import {
  ScheduledActionRunner,
  ScheduledActions,
} from '../packages/runtime/scheduled-actions.js';
import { Tasks } from '../packages/runtime/tasks.js';
import {
  enablePgvectorHnswIndex,
  pgvectorHnswIndexName,
} from '../packages/runtime/semantic-pgvector.js';
import {
  hasExternalEmbeddingEgress,
  isLocalEmbeddingFunction,
} from '../packages/runtime/semantic-publication.js';
import { SemanticSearch, initializeSemantic } from '../packages/runtime/semantic.js';
import { TimeSeriesSync, initializeTimeSeries } from '../packages/runtime/time-series-sync.js';
import { fixture, principal } from './platform-fixture.js';

const allScopes = ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'];

async function createRlsDatabase(db: Database, schema: string) {
  await installOwnerIsolation(db);
  const role = 'eigos_ops_rls_' + randomUUID().replaceAll('-', '').slice(0, 12);
  await db.query(`
    CREATE ROLE "${role}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS;
    GRANT USAGE ON SCHEMA ${db.schema} TO "${role}";
    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${db.schema} TO "${role}";
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${db.schema} TO "${role}";
    GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA ${db.schema} TO "${role}";
  `);
  const url = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  url.username = role;
  url.password = 'synthetic-only';
  const rlsDb = new Database(url.href, schema, db.runtimeId, undefined, true);
  await assertOwnerIsolation(rlsDb);
  return {
    rlsDb,
    role,
    async cleanup() {
      await rlsDb.close();
      await db.query(`DROP OWNED BY "${role}" CASCADE; DROP ROLE IF EXISTS "${role}"`).catch(async () => {
        await db.query(`DROP ROLE IF EXISTS "${role}"`).catch(() => {});
      });
    },
  };
}

function makeEmbedder(
  apiName: string,
  extra?: Partial<VersionedFunction['definition']>,
  handler?: VersionedFunction['handler'],
): VersionedFunction {
  return {
    definition: {
      apiName,
      description: `Synthetic embedder ${apiName}`,
      version: 'v1',
      parameters: {
        type: 'object',
        required: ['text'],
        additionalProperties: false,
        properties: { text: { type: 'string' } },
      },
      returns: { type: 'array', items: { type: 'number' }, minItems: 3, maxItems: 3 },
      ...extra,
    },
    implementationId: `${apiName}-v1`,
    handler: handler ?? (async (raw) => {
      const text = String((raw as { text?: string })?.text ?? '').toLowerCase();
      if (text.includes('quantum')) return [1, 0, 0];
      if (text.includes('logistics')) return [0, 1, 0];
      return [0.2, 0.2, 0.96];
    }),
  };
}

// ---------------------------------------------------------------------------
// 1. TimeSeriesSync: confused-deputy defense, classification/markings,
//    dedup, late-arrival guard, LIMIT-after-filter/windowing, O(B) interpolation
// ---------------------------------------------------------------------------

test('TS1: TimeSeriesSync blocks confused-deputy reads, enforces point classification/markings, and auto-binds unique referrers', async () => {
  const f = await fixture();
  try {
    await initializeTimeSeries(f.db);
    const doc: OntologyDocument = {
      id: 'TsSec',
      version: '1',
      objectTypes: [
        {
          apiName: 'Sensor',
          displayName: 'Sensor',
          description: 'Org-scoped sensor with telemetry',
          scope: 'organization',
          primaryKey: 'id',
          titleProperty: 'name',
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
            name: { description: 'Name', schema: { type: 'string' }, required: true },
            zone: { description: 'Zone', schema: { type: 'string' }, required: true },
            allowedGroup: { description: 'Allowed Group', schema: { type: 'string' }, required: false },
            telemetry: {
              description: 'Telemetry pointer',
              schema: {
                type: 'object',
                properties: { sync: { type: 'string' }, seriesId: { type: 'string' } },
                required: ['sync', 'seriesId'],
                additionalProperties: false,
              },
              required: false,
            },
          },
          interfaces: {},
        },
      ],
      interfaceTypes: [],
      linkTypes: [],
      functionTypes: [],
      actionTypes: [],
      dataSources: [],
    };
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'TsSec', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const runtime = assembleRuntime(f.db, [], new Map(), new Map());
    const model = await new Metadata(f.db, 'TsSec').publish(doc, runtime, f.publisher);

    // Row policy: zone='classified' requires group 'sec-ops'.
    await f.db.query(
      `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy) VALUES ('TsSec', 'Sensor', $1::jsonb)`,
      [JSON.stringify({
        read: {
          any: [
            { op: 'equals', property: 'zone', value: 'public' },
            { op: 'member', property: 'allowedGroup' },
          ],
        },
        properties: {},
      })],
    );

    const alice = 'ts-alice';
    const bob = 'ts-bob';
    await setGrants(f.db, alice, [
      ...businessGrants(model),
      { resource: 'TsSec/timeseries/SensorTelemetry', permission: 'ingest_source' },
    ]);
    await setGrants(f.db, bob, [
      ...businessGrants(model),
      { resource: 'TsSec/timeseries/SensorTelemetry', permission: 'ingest_source' },
    ]);
    await f.db.query(
      `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
       VALUES ($1, 'group', 'sec-ops'), ($1, 'marking', 'SEC_COMP'), ($1, 'marking', 'EYES_ONLY')`,
      [alice],
    );

    const organizations = new Organizations(f.db);
    const aliceAccess = await Access.load(f.db, { owner: alice, scopes: allScopes });
    await organizations.create(aliceAccess, {
      id: 'org_ts',
      displayName: 'Telemetry Org',
      members: [{ memberOwner: bob, role: 'editor' }],
    });
    await aliceAccess.refresh();
    const bobAccess = await Access.load(f.db, { owner: bob, scopes: allScopes });

    const aliceOrg = aliceAccess.forOrganization('org_ts');
    const bobOrg = bobAccess.forOrganization('org_ts');

    const aliceGraph = new Objects(f.db, model, aliceOrg);
    const bobGraph = new Objects(f.db, model, bobOrg);
    const ts = new TimeSeriesSync(f.db);

    const secretSensor = { type: 'Sensor', id: 'sensor-secret' };
    const autoSensor = { type: 'Sensor', id: 'sensor-auto' };
    const legacySensor = { type: 'Sensor', id: 'sensor-legacy' };
    const attackerSensor1 = { type: 'Sensor', id: 'sensor-attacker-1' };
    const attackerSensor2 = { type: 'Sensor', id: 'sensor-attacker-2' };
    const attackerSensor3 = { type: 'Sensor', id: 'sensor-attacker-3' };

    await aliceGraph.create(secretSensor, {
      id: secretSensor.id,
      name: 'Classified Sensor',
      zone: 'classified',
      allowedGroup: 'sec-ops',
      telemetry: { sync: 'SensorTelemetry', seriesId: 'series-secret' },
    });
    await aliceGraph.create(autoSensor, {
      id: autoSensor.id,
      name: 'Auto-Bound Classified Sensor',
      zone: 'classified',
      allowedGroup: 'sec-ops',
      telemetry: { sync: 'SensorTelemetry', seriesId: 'series-auto' },
    });

    // Unauthorized Bob cannot ingest with compartments/markings he lacks.
    await assert.rejects(
      ts.ingest(bobOrg, model, {
        sync: 'SensorTelemetry',
        seriesId: 'series-secret',
        object: secretSensor,
        classification: { sensitivity: 'INTERNAL', compartments: ['SEC_COMP'] },
        markings: ['EYES_ONLY'],
        points: [{ ts: '2026-01-01T00:00:00Z', value: 99.5 }],
      }),
      PermissionDenied,
    );

    // Authorized Alice ingests explicitly bound + classified + marked series.
    await ts.ingest(aliceOrg, model, {
      sync: 'SensorTelemetry',
      seriesId: 'series-secret',
      object: secretSensor,
      classification: { sensitivity: 'INTERNAL', compartments: ['SEC_COMP'] },
      markings: ['EYES_ONLY'],
      points: [{ ts: '2026-01-01T00:00:00Z', value: 99.5 }],
    });

    // Authorized Alice ingests without explicit `object` -> auto-binds to unique referrer `sensor-auto`.
    await ts.ingest(aliceOrg, model, {
      sync: 'SensorTelemetry',
      seriesId: 'series-auto',
      points: [{ ts: '2026-01-01T00:00:00Z', value: 77.7 }],
    });

    // Legacy pre-existing unbound series ingested before `sensor-legacy` existed (fresh Access per request).
    const aliceOrgFresh = (await Access.load(f.db, { owner: alice, scopes: allScopes })).forOrganization('org_ts');
    await ts.ingest(aliceOrgFresh, model, {
      sync: 'SensorTelemetry',
      seriesId: 'series-legacy',
      points: [{ ts: '2026-01-01T00:00:00Z', value: 55.5 }],
    });
    await new Objects(f.db, model, aliceOrgFresh).create(legacySensor, {
      id: legacySensor.id,
      name: 'Legacy Classified Sensor',
      allowedGroup: 'sec-ops',
      zone: 'classified',
      telemetry: { sync: 'SensorTelemetry', seriesId: 'series-legacy' },
    });

    // Confused-deputy attack: Bob creates public sensors pointing to all 3 secret series!
    await bobGraph.create(attackerSensor1, {
      id: attackerSensor1.id,
      name: 'Attacker 1',
      zone: 'public',
      telemetry: { sync: 'SensorTelemetry', seriesId: 'series-secret' },
    });
    await bobGraph.create(attackerSensor2, {
      id: attackerSensor2.id,
      name: 'Attacker 2',
      zone: 'public',
      telemetry: { sync: 'SensorTelemetry', seriesId: 'series-auto' },
    });
    await bobGraph.create(attackerSensor3, {
      id: attackerSensor3.id,
      name: 'Attacker 3',
      zone: 'public',
      telemetry: { sync: 'SensorTelemetry', seriesId: 'series-legacy' },
    });

    // All 3 confused-deputy reads by Bob MUST be denied with PermissionDenied.
    await assert.rejects(
      ts.read(bobOrg, model, { object: attackerSensor1, property: 'telemetry', limit: 10 }),
      PermissionDenied,
    );
    await assert.rejects(
      ts.read(bobOrg, model, { object: attackerSensor2, property: 'telemetry', limit: 10 }),
      PermissionDenied,
    );
    await assert.rejects(
      ts.read(bobOrg, model, { object: attackerSensor3, property: 'telemetry', limit: 10 }),
      PermissionDenied,
    );

    // Even Alice cannot read `series-secret` through an unrelated bound object (`attackerSensor1`).
    await assert.rejects(
      ts.read(aliceOrg, model, { object: attackerSensor1, property: 'telemetry', limit: 10 }),
      PermissionDenied,
    );

    // Authorized Alice reads her own secretSensor successfully.
    const authorizedRead = await ts.read(aliceOrg, model, { object: secretSensor, property: 'telemetry', limit: 10 });
    assert.equal(authorizedRead.points?.length, 1);
    assert.equal(authorizedRead.points?.[0]?.value, 99.5);

    // Revoke Alice's EYES_ONLY marking -> point-level marking filter hides points on read.
    await f.db.query(
      `DELETE FROM ${f.db.schema}.security_memberships WHERE subject=$1 AND kind='marking' AND name='EYES_ONLY'`,
      [alice],
    );
    const aliceDowngraded = (await Access.load(f.db, { owner: alice, scopes: allScopes })).forOrganization('org_ts');
    const downgradedRead = await ts.read(aliceDowngraded, model, { object: secretSensor, property: 'telemetry', limit: 10 });
    assert.equal(downgradedRead.points?.length, 0);
  } finally {
    await f.close();
  }
});

test('TS2: TimeSeriesSync deduplicates UTC microsecond timestamps, enforces late-arrival guard, applies LIMIT after filter/windowing, and runs O(B) linear interpolation', async () => {
  const f = await fixture();
  try {
    await initializeTimeSeries(f.db);
    const doc: OntologyDocument = {
      id: 'TsOps',
      version: '1',
      objectTypes: [
        {
          apiName: 'Tracker',
          displayName: 'Tracker',
          description: 'Vehicle telemetry tracker',
          primaryKey: 'id',
          titleProperty: 'name',
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
            name: { description: 'Name', schema: { type: 'string' }, required: true },
            track: {
              description: 'Track series',
              schema: {
                type: 'object',
                properties: { sync: { type: 'string' }, seriesId: { type: 'string' } },
                required: ['sync', 'seriesId'],
                additionalProperties: false,
              },
              required: false,
            },
          },
          interfaces: {},
        },
      ],
      interfaceTypes: [],
      linkTypes: [],
      functionTypes: [],
      actionTypes: [],
      dataSources: [],
    };
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'TsOps', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const runtime = assembleRuntime(f.db, [], new Map(), new Map());
    const model = await new Metadata(f.db, 'TsOps').publish(doc, runtime, f.publisher);
    await setGrants(f.db, principal.owner, [
      ...businessGrants(model),
      { resource: 'TsOps/timeseries/FleetTrack', permission: 'ingest_source' },
    ]);
    const access = await Access.load(f.db, principal);
    const graph = new Objects(f.db, model, access);
    const ts = new TimeSeriesSync(f.db);

    const ref = { type: 'Tracker', id: 'trk-1' };
    await graph.create(ref, {
      id: ref.id,
      name: 'Truck 1',
      track: { sync: 'FleetTrack', seriesId: 'dedup-series' },
    });

    // 1. Batch dedup across timezone offsets (Z vs +08:00) keeps latest observedAt without PG 21000.
    await ts.ingest(access, model, {
      sync: 'FleetTrack',
      seriesId: 'dedup-series',
      points: [
        { ts: '2026-02-01T00:00:00.000Z', value: 10, observedAt: '2026-02-01T01:00:00Z' },
        { ts: '2026-02-01T08:00:00.000+08:00', value: 25, observedAt: '2026-02-01T02:00:00Z' },
        { ts: '2026-02-01T00:00:00.000000Z', value: 15, observedAt: '2026-02-01T01:30:00Z' },
      ],
    });
    let res = await ts.read(access, model, { object: ref, property: 'track', limit: 10 });
    assert.equal(res.points?.length, 1);
    assert.equal(res.points?.[0]?.value, 25);

    // 2. Late-arrival guard: older observedAt does NOT overwrite; newer observedAt DOES overwrite.
    await ts.ingest(access, model, {
      sync: 'FleetTrack',
      seriesId: 'dedup-series',
      points: [{ ts: '2026-02-01T00:00:00Z', value: 5, observedAt: '2026-02-01T00:30:00Z' }],
    });
    res = await ts.read(access, model, { object: ref, property: 'track', limit: 10 });
    assert.equal(res.points?.[0]?.value, 25);

    await ts.ingest(access, model, {
      sync: 'FleetTrack',
      seriesId: 'dedup-series',
      points: [{ ts: '2026-02-01T00:00:00Z', value: 42, observedAt: '2026-02-01T03:00:00Z' }],
    });
    res = await ts.read(access, model, { object: ref, property: 'track', limit: 10 });
    assert.equal(res.points?.[0]?.value, 42);

    // 3. LIMIT applied AFTER spatial filter (first 15 points outside bbox, next 5 inside bbox, limit=3).
    const spatialRef = { type: 'Tracker', id: 'trk-spatial' };
    await graph.create(spatialRef, {
      id: spatialRef.id,
      name: 'Truck Spatial',
      track: { sync: 'FleetTrack', seriesId: 'spatial-series' },
    });
    const baseMs = Date.parse('2026-03-01T00:00:00Z');
    const spatialPoints = Array.from({ length: 20 }, (_, i) => ({
      ts: new Date(baseMs + i * 60_000).toISOString(),
      value: i,
      lat: i < 15 ? 0 : 37.77,
      lng: i < 15 ? 0 : -122.41,
      crs: 'WGS84' as const,
    }));
    await ts.ingest(access, model, { sync: 'FleetTrack', seriesId: 'spatial-series', points: spatialPoints });
    const spatialRes = await ts.read(access, model, {
      object: spatialRef,
      property: 'track',
      spatialFilter: { op: 'withinBBox', crs: 'WGS84', minLat: 37.7, minLng: -122.5, maxLat: 37.8, maxLng: -122.3 },
      limit: 3,
    });
    assert.deepEqual(spatialRes.points?.map(p => p.value), [15, 16, 17]);

    // 4. LIMIT applied AFTER windowing (6 buckets x 10 points each = 60 points, limit=3 returns 3 exact buckets).
    const winRef = { type: 'Tracker', id: 'trk-window' };
    await graph.create(winRef, {
      id: winRef.id,
      name: 'Truck Window',
      track: { sync: 'FleetTrack', seriesId: 'window-series' },
    });
    const winPoints = Array.from({ length: 60 }, (_, i) => ({
      ts: new Date(baseMs + i * 60_000).toISOString(),
      value: 10,
    }));
    await ts.ingest(access, model, { sync: 'FleetTrack', seriesId: 'window-series', points: winPoints });
    const winRes = await ts.read(access, model, {
      object: winRef,
      property: 'track',
      window: { kind: 'tumbling', sizeMs: 10 * 60_000, aggregate: 'sum' },
      limit: 3,
    });
    assert.equal(winRes.buckets?.length, 3);
    assert.deepEqual(winRes.buckets?.map(b => b.value), [100, 100, 100]);

    // 5. O(B) two-pointer linear interpolation across gaps + leading/trailing nulls.
    const interpRef = { type: 'Tracker', id: 'trk-interp' };
    await graph.create(interpRef, {
      id: interpRef.id,
      name: 'Truck Interp',
      track: { sync: 'FleetTrack', seriesId: 'interp-series' },
    });
    await ts.ingest(access, model, {
      sync: 'FleetTrack',
      seriesId: 'interp-series',
      points: [
        { ts: new Date(baseMs + 0 * 60_000).toISOString(), value: 0 },
        { ts: new Date(baseMs + 40 * 60_000).toISOString(), value: 40 },
        { ts: new Date(baseMs + 100 * 60_000).toISOString(), value: 100 },
      ],
    });
    const interpRes = await ts.read(access, model, {
      object: interpRef,
      property: 'track',
      from: new Date(baseMs - 10 * 60_000).toISOString(),
      to: new Date(baseMs + 115 * 60_000).toISOString(),
      window: { kind: 'tumbling', sizeMs: 10 * 60_000, aggregate: 'avg' },
      interpolation: 'linear',
      limit: 50,
    });
    assert.deepEqual(
      interpRes.buckets?.map(b => b.value),
      [null, 0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, null],
    );
  } finally {
    await f.close();
  }
});

// ---------------------------------------------------------------------------
// 2. SemanticSearch & pgvector: local embedder egress guard, compute denial,
//    multi-scope org isolation, Scenario search, optional HNSW helper
// ---------------------------------------------------------------------------

test('SEM1: SemanticSearch blocks spoofed embedTextLocal with external egress, allows declared local embedder with compute bridge denied', async () => {
  const f = await fixture();
  try {
    await initializeSemantic(f.db);
    const spoofedLocal = makeEmbedder('embedTextLocal', { source: 'RemoteEmbedApi' });
    const contradictoryLocal = makeEmbedder('ContradictoryEmbed', {
      source: 'RemoteEmbedApi',
      typeClasses: [{ kind: 'embedding', name: 'local' }],
    });
    const trueLocal = makeEmbedder('LocalMiniLM', {
      typeClasses: [{ kind: 'embedding', name: 'local' }],
    });
    const sneakyLocal = makeEmbedder(
      'SneakyLocalEmbed',
      { typeClasses: [{ kind: 'embedding', name: 'local' }] },
      async (_raw, context) => {
        await context.compute!.invoke('remote-endpoint', { payload: 'leak' });
        return [1, 0, 0];
      },
    );

    const doc: OntologyDocument = {
      id: 'SemGuard',
      version: '1',
      objectTypes: [
        {
          apiName: 'Memo',
          displayName: 'Memo',
          description: 'Classified memo',
          primaryKey: 'id',
          titleProperty: 'title',
          classificationProperty: 'classification',
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
            title: { description: 'Title', schema: { type: 'string' }, required: true },
            body: { description: 'Body', schema: { type: 'string' }, required: true },
            classification: {
              description: 'Classification',
              schema: {
                type: 'object',
                properties: {
                  sensitivity: { type: 'string' },
                  compartments: { type: 'array', items: { type: 'string' } },
                },
                required: ['sensitivity'],
              },
              required: true,
            },
          },
          interfaces: {},
        },
      ],
      interfaceTypes: [],
      linkTypes: [],
      functionTypes: [
        spoofedLocal.definition,
        contradictoryLocal.definition,
        trueLocal.definition,
        sneakyLocal.definition,
      ],
      actionTypes: [],
      dataSources: [
        {
          apiName: 'RemoteEmbedApi',
          objectType: 'Memo',
          function: 'embedTextLocal',
          properties: { id: 'id', title: 'title', body: 'body', classification: 'classification' },
        },
      ],
    };

    // Static check on egress classification helpers.
    assert.equal(hasExternalEmbeddingEgress(spoofedLocal.definition), true);
    assert.equal(hasExternalEmbeddingEgress(trueLocal.definition), false);

    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'SemGuard', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const runtime = assembleRuntime(
      f.db,
      doc.functionTypes,
      new Map(),
      new Map([['RemoteEmbedApi', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }]]),
      { functions: [spoofedLocal, contradictoryLocal, trueLocal, sneakyLocal] },
    );
    const model = await new Metadata(f.db, 'SemGuard').publish(doc, runtime, f.publisher);

    assert.equal(isLocalEmbeddingFunction(model, 'embedTextLocal'), false);
    assert.equal(isLocalEmbeddingFunction(model, 'LocalMiniLM'), true);

    await setGrants(f.db, principal.owner, [
      ...businessGrants(model),
      { resource: 'SemGuard', permission: 'manage_definition' },
    ]);
    const access = await Access.load(f.db, principal);
    const graph = new Objects(f.db, model, access);
    const memoRef = { type: 'Memo', id: 'memo-conf' };
    await graph.create(
      memoRef,
      {
        id: 'memo-conf',
        title: 'Quantum Memo',
        body: 'quantum secret plan',
        classification: { sensitivity: 'CONFIDENTIAL', compartments: [] },
      },
    );

    const semantic = new SemanticSearch(f.db, runtime.functions);

    // Contradictory local+source declaration fails at configure().
    await assert.rejects(
      semantic.configure(access, model, {
        name: 'BadContradictory',
        type: 'Memo',
        property: 'body',
        dimensions: 3,
        embeddingFunction: 'ContradictoryEmbed',
      }),
      Conflict,
    );

    // Spoofed `embedTextLocal` declaring `source` MUST be rejected for CONFIDENTIAL objects!
    await semantic.configure(access, model, {
      name: 'SpoofedIdx',
      type: 'Memo',
      property: 'body',
      dimensions: 3,
      embeddingFunction: 'embedTextLocal',
    });
    await assert.rejects(
      semantic.index(access, model, { name: 'SpoofedIdx', objects: [memoRef] }),
      /local embedding Function/i,
    );

    // Custom-named non-egress `LocalMiniLM` succeeds for CONFIDENTIAL objects.
    await semantic.configure(access, model, {
      name: 'LocalIdx',
      type: 'Memo',
      property: 'body',
      dimensions: 3,
      embeddingFunction: 'LocalMiniLM',
    });
    const indexed = await semantic.index(access, model, { name: 'LocalIdx', objects: [memoRef] });
    assert.equal(indexed.indexed, 1);

    // Local embedder attempting remote compute.invoke during protected indexing is blocked!
    await semantic.configure(access, model, {
      name: 'SneakyIdx',
      type: 'Memo',
      property: 'body',
      dimensions: 3,
      embeddingFunction: 'SneakyLocalEmbed',
    });
    await assert.rejects(
      semantic.index(access, model, { name: 'SneakyIdx', objects: [memoRef] }),
      (err: unknown) => err instanceof Conflict && /Local embedding Function cannot invoke external compute endpoints/i.test(err.message),
    );
    await new Promise(resolve => setTimeout(resolve, 100));
  } finally {
    await f.close();
  }
});

test('SEM2: SemanticSearch supports multi-scope org visibility, Scenario overlays, and optional pgvector HNSW helper', async () => {
  const f = await fixture();
  try {
    await initializeSemantic(f.db);
    await initializeScenarioLifecycle(f.db);
    await initializeActionUndo(f.db);
    const localEmbed = makeEmbedder('LocalOrgEmbed', {
      typeClasses: [{ kind: 'embedding', name: 'local' }],
    });
    const doc: OntologyDocument = {
      id: 'SemOrg',
      version: '1',
      objectTypes: [
        {
          apiName: 'OrgDoc',
          displayName: 'Org Doc',
          description: 'Org-scoped searchable doc',
          scope: 'organization',
          primaryKey: 'id',
          titleProperty: 'title',
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
            title: { description: 'Title', schema: { type: 'string' }, required: true },
            body: { description: 'Body', schema: { type: 'string' }, required: true },
            tag: { description: 'Tag', schema: { type: 'string' }, required: false },
          },
          interfaces: {},
        },
      ],
      interfaceTypes: [],
      linkTypes: [],
      functionTypes: [localEmbed.definition],
      actionTypes: [
        {
          apiName: 'EditTag',
          description: 'Edit non-indexed tag',
          parameters: {
            type: 'object',
            properties: {
              doc: {
                type: 'object',
                properties: { type: { type: 'string' }, id: { type: 'string' } },
                required: ['type', 'id'],
                additionalProperties: false,
              },
              revision: { type: 'integer' },
              tag: { type: 'string' },
            },
            required: ['doc', 'revision', 'tag'],
            additionalProperties: false,
          },
          objectParameters: { doc: 'OrgDoc' },
          submissionCriteria: [],
          rules: [{
            op: 'editObject',
            object: { parameter: 'doc' },
            expectedRevision: { parameter: 'revision' },
            properties: { tag: { parameter: 'tag' } },
          }],
          result: { type: 'OrgDoc', id: { parameter: 'doc', path: ['id'] } },
        },
        {
          apiName: 'EditBody',
          description: 'Edit indexed body',
          parameters: {
            type: 'object',
            properties: {
              doc: {
                type: 'object',
                properties: { type: { type: 'string' }, id: { type: 'string' } },
                required: ['type', 'id'],
                additionalProperties: false,
              },
              revision: { type: 'integer' },
              body: { type: 'string' },
            },
            required: ['doc', 'revision', 'body'],
            additionalProperties: false,
          },
          objectParameters: { doc: 'OrgDoc' },
          submissionCriteria: [],
          rules: [{
            op: 'editObject',
            object: { parameter: 'doc' },
            expectedRevision: { parameter: 'revision' },
            properties: { body: { parameter: 'body' } },
          }],
          result: { type: 'OrgDoc', id: { parameter: 'doc', path: ['id'] } },
        },
        {
          apiName: 'DeleteDoc',
          description: 'Delete doc',
          parameters: {
            type: 'object',
            properties: {
              doc: {
                type: 'object',
                properties: { type: { type: 'string' }, id: { type: 'string' } },
                required: ['type', 'id'],
                additionalProperties: false,
              },
              revision: { type: 'integer' },
            },
            required: ['doc', 'revision'],
            additionalProperties: false,
          },
          objectParameters: { doc: 'OrgDoc' },
          submissionCriteria: [],
          rules: [{
            op: 'deleteObject',
            object: { parameter: 'doc' },
            expectedRevision: { parameter: 'revision' },
          }],
          result: { type: 'OrgDoc', id: { parameter: 'doc', path: ['id'] } },
        },
      ],
      dataSources: [],
    };
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'SemOrg', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const runtime = assembleRuntime(f.db, doc.functionTypes, new Map(), new Map(), { functions: [localEmbed] });
    const model = await new Metadata(f.db, 'SemOrg').publish(doc, runtime, f.publisher);

    const alice = 'sem-alice';
    const bob = 'sem-bob';
    const eve = 'sem-eve';
    for (const user of [alice, bob, eve]) {
      await setGrants(f.db, user, [
        ...businessGrants(model),
        ...(user === alice ? [{ resource: 'SemOrg', permission: 'manage_definition' as const }] : []),
      ]);
    }
    const organizations = new Organizations(f.db);
    const aliceAccess = await Access.load(f.db, { owner: alice, scopes: allScopes });
    await organizations.create(aliceAccess, {
      id: 'org_sem',
      displayName: 'Semantic Org',
      members: [{ memberOwner: bob, role: 'viewer' }],
    });
    await aliceAccess.refresh();
    const bobAccess = await Access.load(f.db, { owner: bob, scopes: allScopes });
    const eveAccess = await Access.load(f.db, { owner: eve, scopes: allScopes });

    const aliceOrg = aliceAccess.forOrganization('org_sem');
    const graph = new Objects(f.db, model, aliceOrg);
    await graph.create({ type: 'OrgDoc', id: 'doc-1' }, { id: 'doc-1', title: 'One', body: 'quantum alpha', tag: 'v1' });
    await graph.create({ type: 'OrgDoc', id: 'doc-2' }, { id: 'doc-2', title: 'Two', body: 'quantum beta', tag: 'v1' });
    await graph.create({ type: 'OrgDoc', id: 'doc-3' }, { id: 'doc-3', title: 'Three', body: 'quantum gamma', tag: 'v1' });

    const semantic = new SemanticSearch(f.db, runtime.functions);
    await semantic.configure(aliceOrg, model, {
      name: 'OrgIdx',
      type: 'OrgDoc',
      property: 'body',
      dimensions: 3,
      embeddingFunction: 'LocalOrgEmbed',
    });
    const idxRes = await semantic.index(aliceOrg, model, {
      name: 'OrgIdx',
      objects: [
        { type: 'OrgDoc', id: 'doc-1' },
        { type: 'OrgDoc', id: 'doc-2' },
        { type: 'OrgDoc', id: 'doc-3' },
      ],
    });
    assert.equal(idxRes.indexed, 3);

    // Org member Bob sees all 3 org docs; non-member Eve sees 0.
    const bobHits = await semantic.search(bobAccess, model, { name: 'OrgIdx', text: 'quantum', limit: 10 });
    assert.deepEqual(bobHits.items.map(i => i.object.ref.id).sort(), ['doc-1', 'doc-2', 'doc-3']);
    const eveHits = await semantic.search(eveAccess, model, { name: 'OrgIdx', text: 'quantum', limit: 10 });
    assert.equal(eveHits.items.length, 0);

    // Scenario overlay: delete doc-1, edit non-indexed tag on doc-2, edit indexed body on doc-3.
    const scenarios = new Scenarios(f.db);
    const opened = await scenarios.create(aliceOrg, model, { requestId: 'sc-sem-1', name: 'What-if search' });
    const scenarioModel = await scenarios.view(aliceOrg, model, opened.id);
    const actions = new Actions(f.db, runtime.functions);
    await actions.apply(aliceOrg, scenarioModel, 'DeleteDoc', { doc: { type: 'OrgDoc', id: 'doc-1' }, revision: 1 }, 'sc-del-1');
    await actions.apply(aliceOrg, scenarioModel, 'EditTag', { doc: { type: 'OrgDoc', id: 'doc-2' }, revision: 1, tag: 'scenario-updated' }, 'sc-tag-2');
    await actions.apply(aliceOrg, scenarioModel, 'EditBody', { doc: { type: 'OrgDoc', id: 'doc-3' }, revision: 1, body: 'logistics rewrite' }, 'sc-body-3');

    const aliceOrgSearch = (await Access.load(f.db, { owner: alice, scopes: allScopes })).forOrganization('org_sem');
    const scenarioHits = await semantic.search(aliceOrgSearch, scenarioModel, { name: 'OrgIdx', text: 'quantum', limit: 10 });
    // doc-1 deleted (excluded), doc-3 indexed text changed (text_digest mismatch -> excluded),
    // doc-2 non-indexed tag changed -> still matched with updated Scenario tag!
    assert.deepEqual(scenarioHits.items.map(i => i.object.ref.id), ['doc-2']);
    assert.equal(scenarioHits.items[0]?.object.properties.tag, 'scenario-updated');

    // Optional pgvector HNSW helper: identifier truncation & dimension validation + clean fallback.
    const longHnswName = pgvectorHnswIndexName({ ontology: 'a'.repeat(50), indexName: 'b'.repeat(50), dimensions: 384 });
    assert.ok(longHnswName.length <= 63);
    assert.match(longHnswName, /^[a-z_][a-z0-9_]{0,62}$/);
    assert.equal(longHnswName, pgvectorHnswIndexName({ ontology: 'a'.repeat(50), indexName: 'b'.repeat(50), dimensions: 384 }));
    await assert.rejects(enablePgvectorHnswIndex(f.db, { dimensions: 0 }), InvalidInput);
    await assert.rejects(enablePgvectorHnswIndex(f.db, { dimensions: 2001 }), InvalidInput);
    const hnswResult = await enablePgvectorHnswIndex(f.db, {
      ontology: 'SemOrg',
      indexName: 'OrgIdx',
      dimensions: 3,
    });
    assert.equal(typeof hnswResult.created, 'boolean');
    assert.ok(hnswResult.backend === 'pgvector' || hnswResult.backend === 'jsonb');
  } finally {
    await f.close();
  }
});

// ---------------------------------------------------------------------------
// 3. Metadata: in-place kernel invalidation, derived properties excluded on
//    prepare/catchUp, multi-owner validateEditState under RLS, workflow_runs
//    release advancement on non-online vs online pinning
// ---------------------------------------------------------------------------

test('META1: In-place activate invalidates query kernels, advances non-online waiting-approval runs, and preserves online pinning', async () => {
  const f = await fixture();
  try {
    await initializeAutomation(f.db);
    await initializeEffects(f.db);
    await initializeScenarioLifecycle(f.db);
    await initializeActionUndo(f.db);

    const docV1: OntologyDocument = {
      id: 'MetaOps',
      version: '1',
      objectTypes: [{
        apiName: 'Ticket',
        displayName: 'Ticket',
        description: 'Support ticket',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      }],
      interfaceTypes: [],
      linkTypes: [],
      functionTypes: [],
      actionTypes: [{
        apiName: 'RenameTicket',
        description: 'Rename ticket',
        parameters: {
          type: 'object',
          properties: {
            ticket: {
              type: 'object',
              properties: { type: { type: 'string' }, id: { type: 'string' } },
              required: ['type', 'id'],
              additionalProperties: false,
            },
            revision: { type: 'integer' },
            title: { type: 'string' },
          },
          required: ['ticket', 'revision', 'title'],
          additionalProperties: false,
        },
        objectParameters: { ticket: 'Ticket' },
        submissionCriteria: [],
        rules: [{
          op: 'editObject',
          object: { parameter: 'ticket' },
          expectedRevision: { parameter: 'revision' },
          properties: { title: { parameter: 'title' } },
        }],
        result: { type: 'Ticket', id: { parameter: 'ticket', path: ['id'] } },
      }],
      dataSources: [],
    };
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'MetaOps', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const runtime = assembleRuntime(f.db, [], new Map(), new Map());
    const metadata = new Metadata(f.db, 'MetaOps');
    const v1 = await metadata.publish(docV1, runtime, f.publisher);

    await setGrants(f.db, principal.owner, businessGrants(v1));
    const access = await Access.load(f.db, principal);
    const graph = new Objects(f.db, v1, access);
    await graph.create({ type: 'Ticket', id: 't-1' }, { id: 't-1', title: 'Initial' });

    const actions = new Actions(f.db, runtime.functions);
    const automation = new Automation(f.db, metadata, actions);
    const wf = await automation.workflow(access, v1, {
      name: 'Approval Rename',
      steps: [{
        name: 'Rename',
        action: 'RenameTicket',
        input: {
          ticket: { literal: { type: 'Ticket', id: 't-1' } },
          revision: { literal: 1 },
          title: { literal: 'Approved Title' },
        },
      }],
    });
    const run = await automation.run(access, v1, {
      workflow: wf.id,
      object: { type: 'Ticket', id: 't-1' },
      requestId: 'wf-run-1',
    });
    // Wire proposal_scenario + proposal_task + proposal body for real waiting-approval continuity testing.
    const scenarios = new Scenarios(f.db);
    const proposalSc = await scenarios.create(access, v1, { requestId: 'meta1-prop-sc', name: 'Proposal review' });
    const proposalTaskId = randomUUID();
    const proposalInput = { prompt: 'review rename', scenario: proposalSc.id };
    await f.db.query(
      `INSERT INTO ${f.db.schema}.tasks(id,owner,ontology,release,request_id,input_digest,input,scopes,state)
       VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb,$8::jsonb,'completed')`,
      [
        proposalTaskId,
        principal.owner,
        'MetaOps',
        v1.release,
        'meta1-prop-task',
        digest(proposalInput),
        JSON.stringify(proposalInput),
        JSON.stringify(principal.scopes),
      ],
    );
    await f.db.query(
      `UPDATE ${f.db.schema}.scenarios SET workflow_run_id=$2 WHERE id=$1`,
      [proposalSc.id, run.id],
    );
    await f.db.query(
      `UPDATE ${f.db.schema}.workflow_runs
          SET state='waiting-approval',
              proposal_scenario=$2,
              proposal_task=$3,
              proposal_deadline=now() + interval '1 day',
              body=jsonb_set(body, '{proposal}', $4::jsonb)
        WHERE id=$1`,
      [
        run.id,
        proposalSc.id,
        proposalTaskId,
        JSON.stringify({ instructions: 'Review rename', actions: ['RenameTicket'], reviewers: [principal.owner] }),
      ],
    );

    // Spy on defaultKernels().invalidateProjection (primary merged path) & reload to verify in-place activate() invalidates/reloads kernels.
    const kernels = defaultKernels();
    const origInvalidate = kernels.invalidateProjection.bind(kernels);
    const origReload = kernels.reload.bind(kernels);
    const invalidatedProjections: string[] = [];
    kernels.invalidateProjection = (dbArg, projectionArg) => {
      invalidatedProjections.push(`${dbArg.schema}:${projectionArg}`);
      return origInvalidate(dbArg, projectionArg);
    };
    kernels.reload = async (dbArg, modelArg) => {
      invalidatedProjections.push(`${dbArg.schema}:${modelArg.projection}`);
      return origReload(dbArg, modelArg);
    };
    try {
      // Non-online additive in-place publish -> calls kernel invalidateProjection AND advances compatible waiting-approval workflow_runs.release to v2.
      const docV2 = structuredClone(docV1);
      docV2.version = '2';
      docV2.objectTypes[0]!.properties.notes = { description: 'Optional notes', schema: { type: 'string' }, required: false };
      const v2 = await metadata.publish(docV2, runtime, f.publisher);
      assert.equal(v2.projection, v1.projection);
      assert.equal(invalidatedProjections.length, 1);
      assert.equal(invalidatedProjections[0], `${f.db.schema}:${v2.projection}`);

      const runAfterOffline = (await f.db.query(
        `SELECT release FROM ${f.db.schema}.workflow_runs WHERE id=$1`,
        [run.id],
      )).rows[0]!;
      assert.equal(runAfterOffline.release, v2.release);

      // Re-pin historical waiting-approval run to retired v1.release and perform online runtime switch:
      // online: true MUST call kernel invalidateProjection AND keep historical waiting-approval release pinned to v1.release.
      await f.db.query(`UPDATE ${f.db.schema}.workflow_runs SET release=$2 WHERE id=$1`, [run.id, v1.release]);
      f.db.setOntologyRuntimeId('MetaOps', 'b'.repeat(64));
      const v3 = await metadata.publish(docV2, runtime, f.publisher, undefined, { online: true });
      assert.equal(v3.projection, v1.projection);
      assert.notEqual(v3.release, v2.release);
      assert.equal(invalidatedProjections.length, 2);
      assert.equal(invalidatedProjections[1], `${f.db.schema}:${v3.projection}`);

      const runAfterOnline = (await f.db.query(
        `SELECT release FROM ${f.db.schema}.workflow_runs WHERE id=$1`,
        [run.id],
      )).rows[0]!;
      assert.equal(runAfterOnline.release, v1.release);
    } finally {
      kernels.invalidateProjection = origInvalidate;
      kernels.reload = origReload;
    }
  } finally {
    await f.close();
  }
});

test('META2: Metadata staging/catchUp strips derived properties and validates all owners edit state under Owner RLS', async () => {
  const f = await fixture();
  let rlsCleanup: (() => Promise<void>) | undefined;
  try {
    const docV1: OntologyDocument = {
      id: 'MetaRls',
      version: '1',
      objectTypes: [{
        apiName: 'Item',
        displayName: 'Item',
        description: 'Tracked item',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          code: { description: 'Code', schema: { type: 'string' }, required: true },
          legacyField: { description: 'Legacy stored field', schema: { type: 'string' }, required: false },
        },
        interfaces: {},
      }],
      interfaceTypes: [],
      linkTypes: [],
      functionTypes: [{
        apiName: 'ReadItems',
        description: 'Read items',
        parameters: { type: 'object' },
        returns: { type: 'array', items: { type: 'object' } },
        source: 'ItemsSource',
      }],
      actionTypes: [],
      dataSources: [{
        apiName: 'ItemsSource',
        objectType: 'Item',
        function: 'ReadItems',
        properties: { id: 'id', name: 'name', code: 'code', legacyField: 'legacyField' },
      }],
    };
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'MetaRls', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const runtime = assembleRuntime(
      f.db,
      docV1.functionTypes,
      new Map([['ReadItems', async () => []]]),
      new Map([['ItemsSource', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }]]),
    );
    const metadata = new Metadata(f.db, 'MetaRls');
    const v1 = await metadata.publish(docV1, runtime, f.publisher);

    const alice = 'meta-alice';
    const bob = 'meta-bob';
    await setGrants(f.db, alice, businessGrants(v1));
    await setGrants(f.db, bob, businessGrants(v1));

    const aliceAccess = await Access.load(f.db, { owner: alice, scopes: allScopes });
    const bobAccess = await Access.load(f.db, { owner: bob, scopes: allScopes });

    await new Objects(f.db, v1, aliceAccess).create(
      { type: 'Item', id: 'item-a' },
      { id: 'item-a', name: 'Alpha', code: 'A1', legacyField: 'old-a' },
    );
    await new Objects(f.db, v1, bobAccess).create(
      { type: 'Item', id: 'item-b' },
      { id: 'item-b', name: 'Beta', code: 'B1', legacyField: 'old-b' },
    );

    // 1. Staging (prepare) & catchUp with derived property + transform emitting derived key:
    //    `displayCode` is derived, `legacyField` removed in v2, transform mistakenly includes `displayCode`.
    const docV2: OntologyDocument = {
      ...structuredClone(docV1),
      version: '2',
      objectTypes: [{
        apiName: 'Item',
        displayName: 'Item',
        description: 'Tracked item v2',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          code: { description: 'Code', schema: { type: 'string' }, required: true },
          displayCode: {
            description: 'Derived display code',
            schema: { type: 'string' },
            required: false,
            derived: { op: 'property', property: 'code' },
          },
        },
        interfaces: {},
      }],
      dataSources: [{
        apiName: 'ItemsSource',
        objectType: 'Item',
        function: 'ReadItems',
        properties: { id: 'id', name: 'name', code: 'code' },
      }],
    };
    const transform = (_ref: { type: string; id: string }, properties: Record<string, unknown>) => {
      const next: Record<string, unknown> = { ...properties, displayCode: 'SHOULD_BE_STRIPPED' };
      delete next.legacyField;
      return next;
    };
    const prepared = await metadata.prepare(docV2, runtime, f.publisher, transform);
    // Live edit between prepare() and catchUp().
    await new Objects(f.db, v1, aliceAccess).create(
      { type: 'Item', id: 'item-c' },
      { id: 'item-c', name: 'Gamma', code: 'G1', legacyField: 'old-c' },
    );
    await metadata.catchUp(prepared.release, runtime, f.publisher, undefined, undefined, transform);
    const v2 = await metadata.activate(prepared.release, runtime, f.publisher);

    // Verify stored rows do NOT contain derived property `displayCode` in `objects.properties`.
    const storedRows = (await f.db.query<{ id: string; properties: Record<string, unknown> }>(
      `SELECT id, properties FROM ${f.db.schema}.objects WHERE projection=$1 ORDER BY id`,
      [v2.projection],
    )).rows;
    assert.deepEqual(storedRows.map(r => r.id), ['item-a', 'item-b', 'item-c']);
    for (const row of storedRows) {
      assert.equal(Object.hasOwn(row.properties, 'displayCode'), false);
      assert.equal(Object.hasOwn(row.properties, 'legacyField'), false);
    }

    // 2. Under strict Owner RLS, validateEditState MUST inspect OTHER owners' object_edits!
    //    Insert an invalid object_edits override owned by `bob` (`code: 12345` violates string schema).
    await f.db.query(
      `INSERT INTO ${f.db.schema}.object_edits(projection, owner, type, id, overrides, deleted, created)
       VALUES ($1, $2, 'Item', 'item-b', $3::jsonb, false, true)
       ON CONFLICT (projection, owner, type, id) DO UPDATE SET overrides = EXCLUDED.overrides`,
      [v2.projection, bob, JSON.stringify({ code: { value: 12345, at: new Date().toISOString() } })],
    );
    const rls = await createRlsDatabase(f.db, f.schema);
    rlsCleanup = rls.cleanup;

    const docV3 = structuredClone(docV2);
    docV3.version = '3';
    docV3.objectTypes[0]!.properties.extra = { description: 'Additive optional field', schema: { type: 'string' }, required: false };

    const rlsMetadata = new Metadata(rls.rlsDb, 'MetaRls');
    const rlsRuntime = assembleRuntime(
      rls.rlsDb,
      docV3.functionTypes,
      new Map([['ReadItems', async () => []]]),
      new Map([['ItemsSource', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }]]),
    );
    // Publisher (not `bob`) attempts in-place prepare under RLS -> MUST iterate `bob`'s owner context and fail on invalid edit!
    await rls.rlsDb.withOwner('publisher', async () => {
      const rlsPublisher = await Access.load(rls.rlsDb, { owner: 'publisher', scopes: [] });
      await assert.rejects(
        rlsMetadata.prepare(docV3, rlsRuntime, rlsPublisher),
        /Candidate edit or source state needs migration for Item\.code/i,
      );
    });
  } finally {
    if (rlsCleanup) await rlsCleanup();
    await f.close();
  }
});

// ---------------------------------------------------------------------------
// 4. Automation: triggerDepth across ScheduledAction hops, linked-object
//    watch cycles, multi-scope org scanning, and actorOwner under RLS
// ---------------------------------------------------------------------------

test('AUTO1: Automation enforces MAX_TRIGGER_DEPTH across ScheduledAction hops and linked-object watch cycles', async () => {
  const f = await fixture();
  try {
    await initializeAutomation(f.db);
    await initializeEffects(f.db);
    await initializeScenarioLifecycle(f.db);
    await initializeActionUndo(f.db);

    const doc: OntologyDocument = {
      id: 'AutoLoop',
      version: '1',
      objectTypes: [
        {
          apiName: 'ParentNode',
          displayName: 'Parent',
          description: 'Parent node watching child',
          primaryKey: 'id',
          titleProperty: 'name',
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
            name: { description: 'Name', schema: { type: 'string' }, required: true },
            counter: { description: 'Counter', schema: { type: 'integer' }, required: true },
          },
          interfaces: {},
        },
        {
          apiName: 'ChildNode',
          displayName: 'Child',
          description: 'Child node mutated by workflow',
          primaryKey: 'id',
          titleProperty: 'name',
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
            name: { description: 'Name', schema: { type: 'string' }, required: true },
            tick: { description: 'Tick', schema: { type: 'integer' }, required: true },
          },
          interfaces: {},
        },
      ],
      interfaceTypes: [],
      linkTypes: [{
        apiName: 'ParentChild',
        description: 'Links parent node to child node',
        from: { type: 'ParentNode', name: 'child', cardinality: 'one' },
        to: { type: 'ChildNode', name: 'parent', cardinality: 'one' },
      }],
      functionTypes: [{
        apiName: 'BumpChildFn',
        description: 'Increments ChildNode.tick',
        edits: true,
        parameters: {
          type: 'object',
          properties: { childId: { type: 'string' } },
          required: ['childId'],
          additionalProperties: false,
        },
        returns: { type: 'object' },
      }, {
        apiName: 'ScheduleBumpFn',
        description: 'Schedules BumpChild via ScheduledActions',
        edits: true,
        parameters: {
          type: 'object',
          properties: { childId: { type: 'string' } },
          required: ['childId'],
          additionalProperties: false,
        },
        returns: { type: 'object' },
      }],
      actionTypes: [
        {
          apiName: 'BumpChild',
          description: 'Increment child tick',
          parameters: {
            type: 'object',
            properties: { childId: { type: 'string' } },
            required: ['childId'],
            additionalProperties: false,
          },
          objectParameters: {},
          submissionCriteria: [],
          function: 'BumpChildFn',
        },
        {
          apiName: 'ScheduleBump',
          description: 'Schedules BumpChild via ScheduledActions',
          parameters: {
            type: 'object',
            properties: { childId: { type: 'string' } },
            required: ['childId'],
            additionalProperties: false,
          },
          objectParameters: {},
          submissionCriteria: [],
          function: 'ScheduleBumpFn',
        },
      ],
      dataSources: [],
    };

    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'AutoLoop', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();

    const metadata = new Metadata(f.db, 'AutoLoop');
    const scheduled = new ScheduledActions(f.db, metadata);
    let schedSeq = 0;

    const runtime = assembleRuntime(
      f.db,
      doc.functionTypes,
      new Map<string, (input: unknown, ctx: any) => Promise<unknown>>([
        ['BumpChildFn', async (raw, ctx) => {
          const { childId } = raw as { childId: string };
          const ref = { type: 'ChildNode', id: childId };
          return ctx.edit(ref, async (objects: Objects) => {
            const row = await objects.read(ref);
            await objects.edit(ref, row.revision, {
              tick: Number(row.properties.tick) + 1,
            });
            return ref;
          });
        }],
        ['ScheduleBumpFn', async (raw, ctx) => {
          const { childId } = raw as { childId: string };
          const ref = { type: 'ChildNode', id: childId };
          return ctx.edit(ref, async (objects: Objects) => {
            schedSeq++;
            await scheduled.enqueue(objects, {
              id: `sched-hop-${schedSeq}`,
              action: 'BumpChild',
              arguments: { childId },
              runAt: new Date(Date.now() - 1000).toISOString(),
              deadline: new Date(Date.now() + 60_000).toISOString(),
            });
            return ref;
          });
        }],
      ]),
      new Map(),
    );

    const model = await metadata.publish(doc, runtime, f.publisher);
    await setGrants(f.db, principal.owner, [
      ...businessGrants(model),
      { resource: 'TsOps/timeseries/FleetTrack', permission: 'ingest_source' },
    ]);
    const access = await Access.load(f.db, principal);

    const graph = new Objects(f.db, model, access);
    const parentRef = { type: 'ParentNode', id: 'p-1' };
    const childRef = { type: 'ChildNode', id: 'c-1' };
    await graph.create(parentRef, { id: 'p-1', name: 'Parent 1', counter: 0 });
    await graph.create(childRef, { id: 'c-1', name: 'Child 1', tick: 0 });
    await graph.link({ type: 'ParentChild', from: parentRef, to: childRef });

    const actions = new Actions(f.db, runtime.functions);
    const automation = new Automation(f.db, metadata, actions);
    const tasks = new Tasks(f.db, metadata);
    const schedRunner = new ScheduledActionRunner(f.db, metadata, tasks, actions);

    const drainWorkflows = async () => {
      while (await automation.runOne()) { /* drain */ }
    };
    const drainScheduled = async () => {
      while (await scheduled.promoteOne()) { /* promote */ }
      for (;;) {
        const task = await tasks.claim('scheduled');
        if (!task) break;
        const result = await schedRunner.run(task, new AbortController().signal);
        await tasks.finish(task, 'completed', result.value, undefined, result.permissions);
      }
    };

    // 1. Direct linked-object watch cycle: ParentNode watches `child.tick`, workflow mutates ChildNode.tick.
    const directWf = await automation.workflow(access, model, {
      name: 'Direct Child Mutator',
      steps: [{ name: 'Bump', action: 'BumpChild', input: { childId: { literal: 'c-1' } } }],
    });
    const directRule = await automation.rule(access, model, {
      name: 'Watch Child Tick Directly',
      workflow: directWf.id,
      query: { type: 'ParentNode' },
      onModified: { watch: [{ path: ['child'], properties: ['tick'] }], includeAdded: false },
      enabled: true,
      cooldownSeconds: 0, // Exercise MAX_TRIGGER_DEPTH=8 rapid linked-object watch cycle without per-target cooldown.
    });
    // Baseline scan records initial watch state (tick=0), then trigger first change.
    await automation.scanOne();
    await drainWorkflows();
    await actions.apply(access, model, 'BumpChild', { childId: 'c-1' }, 'kickoff-direct');

    for (let i = 0; i < 15; i++) {
      await f.db.query(`UPDATE ${f.db.schema}.object_rules SET last_scan=NULL WHERE id=$1`, [directRule.id]);
      await automation.scanOne();
      await drainWorkflows();
    }
    const directRuns = (await f.db.query<{ trigger_depth: number }>(
      `SELECT trigger_depth FROM ${f.db.schema}.workflow_runs WHERE workflow_id=$1 ORDER BY created_at ASC`,
      [directWf.id],
    )).rows;
    assert.equal(directRuns.length, 9, `Expected 9 runs (depths 0..8 before MAX_TRIGGER_DEPTH halt), got ${directRuns.length}`);
    assert.deepEqual(directRuns.map(r => Number(r.trigger_depth)), [0, 1, 2, 3, 4, 5, 6, 7, 8]);

    // Disable first rule, now test ScheduledAction hop recursion!
    await f.db.query(`UPDATE ${f.db.schema}.object_rules SET enabled=false WHERE id=$1`, [directRule.id]);
    const schedWf = await automation.workflow(access, model, {
      name: 'Scheduled Child Mutator',
      steps: [{ name: 'Schedule', action: 'ScheduleBump', input: { childId: { literal: 'c-1' } } }],
    });
    const schedRule = await automation.rule(access, model, {
      name: 'Watch Child Tick Via Schedule',
      workflow: schedWf.id,
      query: { type: 'ParentNode' },
      onModified: { watch: [{ path: ['child'], properties: ['tick'] }], includeAdded: false },
      enabled: true,
      cooldownSeconds: 0, // Exercise MAX_TRIGGER_DEPTH=8 rapid scheduled-hop watch cycle without per-target cooldown.
    });
    await automation.scanOne();
    await drainWorkflows();
    await actions.apply(access, model, 'BumpChild', { childId: 'c-1' }, 'kickoff-sched');

    for (let i = 0; i < 15; i++) {
      await f.db.query(`UPDATE ${f.db.schema}.object_rules SET last_scan=NULL WHERE id=$1`, [schedRule.id]);
      await automation.scanOne();
      await drainWorkflows();
      await drainScheduled();
    }
    const schedRuns = (await f.db.query<{ trigger_depth: number }>(
      `SELECT trigger_depth FROM ${f.db.schema}.workflow_runs WHERE workflow_id=$1 ORDER BY created_at ASC`,
      [schedWf.id],
    )).rows;
    assert.equal(schedRuns.length, 9, `Expected 9 scheduled-hop runs (depths 0..8), got ${schedRuns.length}`);
    assert.deepEqual(schedRuns.map(r => Number(r.trigger_depth)), [0, 1, 2, 3, 4, 5, 6, 7, 8]);

    // Verify scheduled_actions rows received trigger_depth & parent_workflow_run_id stamps.
    const stampedSched = (await f.db.query<{ trigger_depth: number | null; parent_workflow_run_id: string | null }>(
      `SELECT trigger_depth, parent_workflow_run_id FROM ${f.db.schema}.scheduled_actions WHERE trigger_depth IS NOT NULL`,
    )).rows;
    assert.ok(stampedSched.length > 0);
    assert.ok(stampedSched.every(r => r.parent_workflow_run_id !== null));
  } finally {
    await f.close();
  }
});

test('AUTO2: Automation scans org-scoped change_commits and runs preview/processStatus with actorOwner under Owner RLS', async () => {
  const f = await fixture();
  let rlsCleanup: (() => Promise<void>) | undefined;
  try {
    await initializeAutomation(f.db);
    await initializeEffects(f.db);
    await initializeScenarioLifecycle(f.db);
    await initializeActionUndo(f.db);

    const doc: OntologyDocument = {
      id: 'AutoOrg',
      version: '1',
      objectTypes: [{
        apiName: 'OrgOrder',
        displayName: 'Org Order',
        description: 'Org-scoped order',
        scope: 'organization',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          state: { description: 'State', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      }],
      interfaceTypes: [],
      linkTypes: [],
      functionTypes: [],
      actionTypes: [{
        apiName: 'AckOrder',
        description: 'Acknowledge order',
        parameters: {
          type: 'object',
          properties: {
            order: {
              type: 'object',
              properties: { type: { type: 'string' }, id: { type: 'string' } },
              required: ['type', 'id'],
              additionalProperties: false,
            },
            revision: { type: 'integer' },
          },
          required: ['order', 'revision'],
          additionalProperties: false,
        },
        objectParameters: { order: 'OrgOrder' },
        submissionCriteria: [],
        rules: [{
          op: 'editObject',
          object: { parameter: 'order' },
          expectedRevision: { parameter: 'revision' },
          properties: { state: { literal: 'acked' } },
        }],
        result: { type: 'OrgOrder', id: { parameter: 'order', path: ['id'] } },
      }],
      dataSources: [],
    };
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'AutoOrg', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const runtime = assembleRuntime(f.db, [], new Map(), new Map());
    const metadata = new Metadata(f.db, 'AutoOrg');
    const model = await metadata.publish(doc, runtime, f.publisher);

    const alice = 'auto-alice';
    const bob = 'auto-bob';
    await setGrants(f.db, alice, businessGrants(model));
    await setGrants(f.db, bob, businessGrants(model));

    const organizations = new Organizations(f.db);
    const aliceBase = await Access.load(f.db, { owner: alice, scopes: allScopes });
    await organizations.create(aliceBase, {
      id: 'org_auto',
      displayName: 'Auto Org',
      members: [{ memberOwner: bob, role: 'editor' }],
    });

    const rls = await createRlsDatabase(f.db, f.schema);
    rlsCleanup = rls.cleanup;

    const rlsMetadata = new Metadata(rls.rlsDb, 'AutoOrg');
    const rlsActions = new Actions(rls.rlsDb, runtime.functions);
    const rlsAutomation = new Automation(rls.rlsDb, rlsMetadata, rlsActions);

    // Alice registers org-scoped workflow & rule under Owner RLS.
    const aliceAccess = await rls.rlsDb.withOwner(alice, () => Access.load(rls.rlsDb, { owner: alice, scopes: allScopes }));
    const aliceOrg = aliceAccess.forOrganization('org_auto');
    const wf = await rls.rlsDb.withOwner(alice, () =>
      rlsAutomation.workflow(aliceOrg, model, {
        name: 'Ack New Orders',
        steps: [{
          name: 'Ack',
          action: 'AckOrder',
          input: { order: { object: true }, revision: { literal: 1 } },
        }],
      }),
    );
    const rule = await rls.rlsDb.withOwner(alice, () =>
      rlsAutomation.rule(aliceOrg, model, {
        name: 'Org New Orders',
        workflow: wf.id,
        query: { type: 'OrgOrder', where: { state: 'new' } },
        enabled: true,
      }),
    );

    // Initial scan establishes empty watermark.
    assert.equal(await rlsAutomation.scanOne(), true);

    // Bob (another org member) creates an org-scoped OrgOrder -> change_commits row has owner='org:org_auto', NOT alice!
    await rls.rlsDb.withOwner(bob, async () => {
      const bobOrg = (await Access.load(rls.rlsDb, { owner: bob, scopes: allScopes })).forOrganization('org_auto');
      await new Objects(rls.rlsDb, model, bobOrg).create(
        { type: 'OrgOrder', id: 'ord-1' },
        { id: 'ord-1', title: 'Urgent', state: 'new' },
      );

      // preview() MUST work under RLS with org-scoped Access (uses access.actorOwner).
      const scenarios = new Scenarios(rls.rlsDb);
      const previewScenario = await scenarios.create(bobOrg, model, {
        requestId: 'org-preview-sc-1',
        name: 'Org Preview Scenario',
      });
      const prev = await rlsAutomation.preview(bobOrg, model, {
        rule: rule.id,
        revision: rule.revision,
        scenarios: [{ id: previewScenario.id, revision: previewScenario.revision }],
        elapsedSeconds: 0,
      });
      assert.equal(prev.rule, rule.id);
      assert.equal(prev.scenarios.length, 1);
    });

    // Clear last_scan and scan again -> multi-scope change_commits detects org:org_auto commit and triggers workflow!
    await f.db.query(`UPDATE ${f.db.schema}.object_rules SET last_scan=NULL WHERE id=$1`, [rule.id]);
    assert.equal(await rlsAutomation.scanOne(), true);
    while (await rlsAutomation.runOne()) { /* drain */ }

    const updatedOrder = await rls.rlsDb.withOwner(bob, async () => {
      const bobOrg = (await Access.load(rls.rlsDb, { owner: bob, scopes: allScopes })).forOrganization('org_auto');
      return new Objects(rls.rlsDb, model, bobOrg).read({ type: 'OrgOrder', id: 'ord-1' });
    });
    assert.equal(updatedOrder.properties.state, 'acked');
  } finally {
    if (rlsCleanup) await rlsCleanup();
    await f.close();
  }
});

// ---------------------------------------------------------------------------
// 5. Materializations, OntologyDataMigrations, OnlineMigration
// ---------------------------------------------------------------------------

test('OPS1: Materializations captures & reads org objects and preserves/masks link properties under Owner RLS', async () => {
  const f = await fixture();
  let rlsCleanup: (() => Promise<void>) | undefined;
  try {
    await initializeMaterializations(f.db);
    const doc: OntologyDocument = {
      id: 'MatOrg',
      version: '1',
      objectTypes: [
        {
          apiName: 'Team',
          displayName: 'Team',
          description: 'Org team',
          scope: 'organization',
          primaryKey: 'id',
          titleProperty: 'name',
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
            name: { description: 'Name', schema: { type: 'string' }, required: true },
          },
          interfaces: {},
        },
        {
          apiName: 'Project',
          displayName: 'Project',
          description: 'Org project',
          scope: 'organization',
          primaryKey: 'id',
          titleProperty: 'name',
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
            name: { description: 'Name', schema: { type: 'string' }, required: true },
          },
          interfaces: {},
        },
      ],
      interfaceTypes: [],
      linkTypes: [{
        apiName: 'TeamProject',
        description: 'Assigns a team to a project',
        from: { type: 'Team', name: 'projects', cardinality: 'many' },
        to: { type: 'Project', name: 'teams', cardinality: 'many' },
        properties: {
          role: { description: 'Role', schema: { type: 'string' }, required: true },
          budgetCode: {
            description: 'Restricted budget code',
            schema: { type: 'string' },
            required: false,
            classification: { sensitivity: 'INTERNAL', compartments: ['FINANCE'] },
          },
        },
      }],
      functionTypes: [],
      actionTypes: [],
      dataSources: [],
    };
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'MatOrg', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const runtime = assembleRuntime(f.db, [], new Map(), new Map());
    const model = await new Metadata(f.db, 'MatOrg').publish(doc, runtime, f.publisher);

    const alice = 'mat-alice';
    const bob = 'mat-bob';
    const eve = 'mat-eve';
    for (const user of [alice, bob, eve]) {
      await setGrants(f.db, user, businessGrants(model));
    }
    await f.db.query(
      `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES ($1, 'marking', 'FINANCE')`,
      [alice],
    );

    const organizations = new Organizations(f.db);
    const aliceBase = await Access.load(f.db, { owner: alice, scopes: allScopes });
    await organizations.create(aliceBase, {
      id: 'org_mat',
      displayName: 'Mat Org',
      members: [{ memberOwner: bob, role: 'viewer' }],
    });

    const rls = await createRlsDatabase(f.db, f.schema);
    rlsCleanup = rls.cleanup;

    const mats = new Materializations(rls.rlsDb);

    // Alice creates org objects & link with normal + compartmented link properties and captures materialization.
    const aliceAccess = await rls.rlsDb.withOwner(alice, () => Access.load(rls.rlsDb, { owner: alice, scopes: allScopes }));
    const aliceOrg = aliceAccess.forOrganization('org_mat');
    await rls.rlsDb.withOwner(alice, async () => {
      const graph = new Objects(rls.rlsDb, model, aliceOrg);
      await graph.create({ type: 'Team', id: 'tm-1' }, { id: 'tm-1', name: 'Platform' });
      await graph.create({ type: 'Project', id: 'pr-1' }, { id: 'pr-1', name: 'Apollo' });
      await graph.link({
        type: 'TeamProject',
        from: { type: 'Team', id: 'tm-1' },
        to: { type: 'Project', id: 'pr-1' },
        properties: { role: 'owner', budgetCode: 'FIN-999' },
      });
    });

    const captured = await mats.capture(aliceOrg, model, {
      requestId: 'mat-cap-1',
      name: 'Org Snapshot',
      types: ['Team', 'Project'],
    });

    // Alice (has FINANCE compartment) sees both link properties intact.
    const aliceLinks = await mats.links(aliceOrg, model, captured.id);
    assert.equal(aliceLinks.items.length, 1);
    assert.deepEqual(aliceLinks.items[0]?.properties, { role: 'owner', budgetCode: 'FIN-999' });

    // Bob (viewer in org_mat, NO FINANCE compartment) reads org objects & sees masked link property.
    const bobAccess = await rls.rlsDb.withOwner(bob, () => Access.load(rls.rlsDb, { owner: bob, scopes: allScopes }));
    const bobObjs = await mats.read(bobAccess, model, captured.id);
    assert.deepEqual(bobObjs.items.map(i => `${i.ref.type}:${i.ref.id}`), ['Project:pr-1', 'Team:tm-1']);
    const bobLinks = await mats.links(bobAccess, model, captured.id);
    assert.equal(bobLinks.items.length, 1);
    assert.deepEqual(bobLinks.items[0]?.properties, { role: 'owner', budgetCode: null });

    // Eve (non-member) cannot access the org materialization.
    const eveAccess = await rls.rlsDb.withOwner(eve, () => Access.load(rls.rlsDb, { owner: eve, scopes: allScopes }));
    await assert.rejects(mats.read(eveAccess, model, captured.id), NotFound);
    await assert.rejects(mats.links(eveAccess, model, captured.id), NotFound);
  } finally {
    if (rlsCleanup) await rlsCleanup();
    await f.close();
  }
});

test('OPS2: OntologyDataMigrations handles integer primary keys (including renamed PK) and preserves link properties', async () => {
  const f = await fixture();
  try {
    await initializeOntologyDataMigrations(f.db);
    const sourceDoc: OntologyDocument = {
      id: 'MigSrc',
      version: '1',
      objectTypes: [
        {
          apiName: 'Part',
          displayName: 'Part',
          description: 'Integer PK part',
          primaryKey: 'partNo',
          titleProperty: 'name',
          properties: {
            partNo: { description: 'Part number', schema: { type: 'integer' }, required: true },
            name: { description: 'Name', schema: { type: 'string' }, required: true },
          },
          interfaces: {},
        },
        {
          apiName: 'Tag',
          displayName: 'Tag',
          description: 'String PK tag',
          primaryKey: 'id',
          titleProperty: 'name',
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
            name: { description: 'Name', schema: { type: 'string' }, required: true },
          },
          interfaces: {},
        },
      ],
      interfaceTypes: [],
      linkTypes: [{
        apiName: 'ConnectedTo',
        description: 'Connects two parts',
        from: { type: 'Part', name: 'downstream', cardinality: 'many' },
        to: { type: 'Part', name: 'upstream', cardinality: 'many' },
        properties: {
          weight: { description: 'Weight', schema: { type: 'integer' }, required: true },
          label: { description: 'Label', schema: { type: 'string' }, required: false },
        },
      }],
      functionTypes: [],
      actionTypes: [],
      dataSources: [],
    };
    const targetDoc: OntologyDocument = {
      id: 'MigDst',
      version: '1',
      objectTypes: [{
        apiName: 'Component',
        displayName: 'Component',
        description: 'Renamed integer PK component',
        primaryKey: 'componentId',
        titleProperty: 'name',
        properties: {
          componentId: { description: 'Component ID', schema: { type: 'integer' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      }],
      interfaceTypes: [],
      linkTypes: [{
        apiName: 'WiredTo',
        description: 'Wires two components',
        from: { type: 'Component', name: 'outputs', cardinality: 'many' },
        to: { type: 'Component', name: 'inputs', cardinality: 'many' },
        properties: {
          weight: { description: 'Weight', schema: { type: 'integer' }, required: true },
          label: { description: 'Label', schema: { type: 'string' }, required: false },
        },
      }],
      functionTypes: [],
      actionTypes: [],
      dataSources: [],
    };

    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'MigSrc', permission: 'manage_definition' },
      { resource: 'MigDst', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const runtime = assembleRuntime(f.db, [], new Map(), new Map());
    const srcMeta = new Metadata(f.db, 'MigSrc');
    const dstMeta = new Metadata(f.db, 'MigDst');
    const srcModel = await srcMeta.publish(sourceDoc, runtime, f.publisher);
    const dstModel = await dstMeta.publish(targetDoc, runtime, f.publisher);

    await setGrants(f.db, principal.owner, [
      ...businessGrants(srcModel),
      ...businessGrants(dstModel),
      { resource: 'MigDst/object/Component', permission: 'migrate_objects' },
    ]);
    const access = await Access.load(f.db, principal);

    const srcGraph = new Objects(f.db, srcModel, access);
    await srcGraph.create({ type: 'Part', id: '101' }, { partNo: 101, name: 'Rotor' });
    await srcGraph.create({ type: 'Part', id: '202' }, { partNo: 202, name: 'Stator' });
    await srcGraph.create({ type: 'Tag', id: 'not-a-number' }, { id: 'not-a-number', name: 'Bad' });
    await srcGraph.link({
      type: 'ConnectedTo',
      from: { type: 'Part', id: '101' },
      to: { type: 'Part', id: '202' },
      properties: { weight: 42, label: 'primary' },
    });

    const migrations = new OntologyDataMigrations(f.db, srcMeta);
    const receipt = await migrations.copy(access, {
      sourceOntology: 'MigSrc',
      targetOntology: 'MigDst',
      requestId: 'mig-int-pk-1',
      types: { Part: 'Component' },
      links: { ConnectedTo: 'WiredTo' },
    });
    assert.equal(receipt.objects, 2);
    assert.equal(receipt.links, 1);

    // Verify integer PKs and link properties were preserved in destination.
    const dstGraph = new Objects(f.db, dstModel, access);
    const comp101 = await dstGraph.read({ type: 'Component', id: '101' });
    assert.equal(comp101.properties.componentId, 101);
    assert.equal(typeof comp101.properties.componentId, 'number');

    const followed = await dstGraph.readLinks({ type: 'Component', id: '101' }, 'outputs', 'Component', 10);
    assert.equal(followed.length, 1);
    assert.equal(followed[0]?.target.ref.id, '202');
    assert.deepEqual(followed[0]?.properties, { weight: 42, label: 'primary' });

    const linkReceipt = await migrations.read(access, { id: receipt.id, kind: 'links' });
    assert.equal(linkReceipt.items.length, 1);
    assert.deepEqual(linkReceipt.items[0]?.target_link?.properties, { weight: 42, label: 'primary' });

    // Non-integer string PK mapped into integer PK target rejects cleanly with Conflict.
    await assert.rejects(
      migrations.copy(access, {
        sourceOntology: 'MigSrc',
        targetOntology: 'MigDst',
        requestId: 'mig-bad-int-pk',
        types: { Tag: 'Component' },
      }),
      Conflict,
    );
  } finally {
    await f.close();
  }
});

test('OPS3: OnlineMigration runLockSafeDdl releases poisoned clients on RESET failure and ensureCheckConstraintOnline widens 63-byte constraint names without collision', async () => {
  // 1. Unit check: runLockSafeDdl always releases client with error when RESET throws or rejects.
  let releasedWith: unknown = Symbol('not-released');
  let errorListenerRemoved = false;
  const listeners = new Set<(...args: unknown[]) => void>();
  const mockClient = {
    on(event: string, fn: (...args: unknown[]) => void) {
      if (event === 'error') listeners.add(fn);
    },
    off(event: string, fn: (...args: unknown[]) => void) {
      if (event === 'error') {
        listeners.delete(fn);
        errorListenerRemoved = true;
      }
    },
    async query(sql: string) {
      if (sql.startsWith('RESET lock_timeout')) {
        throw new Error('socket closed during RESET');
      }
      return { rows: [], rowCount: 0 };
    },
    release(err?: unknown) {
      releasedWith = err;
    },
  };
  const fakeDb = {
    schema: '"eigos_mock"',
    pool: { connect: async () => mockClient },
  } as unknown as Database;

  const ddlRes = await runLockSafeDdl(
    fakeDb,
    'ALTER TABLE "eigos_mock".items ADD COLUMN IF NOT EXISTS extra text',
    { enforceOnlineSafe: true },
  );
  assert.equal(ddlRes.retries, 0);
  assert.equal(errorListenerRemoved, true);
  assert.equal(listeners.size, 0);
  assert.ok(releasedWith instanceof Error);
  assert.match(releasedWith.message, /socket closed during RESET/);

  // 2. Unit check: pgStagingIdentifier keeps 63-byte PG limit and avoids prefix collisions.
  const longA = 'chk_' + 'a'.repeat(58) + '1';
  const longB = 'chk_' + 'a'.repeat(58) + '2';
  assert.equal(longA.length, 63);
  assert.equal(longB.length, 63);
  const stageA = pgStagingIdentifier(longA, '_next');
  const stageB = pgStagingIdentifier(longB, '_next');
  assert.ok(stageA.length <= 63);
  assert.ok(stageB.length <= 63);
  assert.notEqual(stageA, longA);
  assert.notEqual(stageA, stageB);
  assert.equal(pgStagingIdentifier('chk_short', '_next'), 'chk_short_next');

  // 3. Real PostgreSQL integration: widen a 63-char CHECK constraint online + idempotent re-run.
  const f = await fixture();
  try {
    const longConstraint = 'chk_long_state_transition_guard_name_hitting_pg_namedatalen_63c';
    assert.equal(longConstraint.length, 63);
    await f.db.query(`
      CREATE TABLE ${f.db.schema}.long_check_items (
        id text PRIMARY KEY,
        state text NOT NULL,
        CONSTRAINT ${longConstraint} CHECK (state IN ('open', 'closed'))
      );
      INSERT INTO ${f.db.schema}.long_check_items(id, state) VALUES ('1', 'open');
    `);

    const first = await ensureCheckConstraintOnline(f.db, {
      table: 'long_check_items',
      constraint: longConstraint,
      checkExpression: `state IN ('open', 'closed', 'archived')`,
      matchSubstring: 'archived',
    });
    assert.equal(first.updated, true);

    // New wider value succeeds now.
    await f.db.query(`INSERT INTO ${f.db.schema}.long_check_items(id, state) VALUES ('2', 'archived')`);

    // Second call is an idempotent no-op.
    const second = await ensureCheckConstraintOnline(f.db, {
      table: 'long_check_items',
      constraint: longConstraint,
      checkExpression: `state IN ('open', 'closed', 'archived')`,
      matchSubstring: 'archived',
    });
    assert.equal(second.updated, false);
  } finally {
    await f.close();
  }
});
