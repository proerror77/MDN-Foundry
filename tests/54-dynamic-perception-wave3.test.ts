import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  geopointJsonSchema,
  geoshapeJsonSchema,
  geotemporalSeriesRefJsonSchema,
} from '../packages/ontology/geospatial.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { timeSeriesRefJsonSchema } from '../packages/ontology/time-series.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { initializeActionUndo } from '../packages/runtime/action-journal.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation, initializeAutomation } from '../packages/runtime/automation.js';
import { Database } from '../packages/runtime/database.js';
import { initializeEffects } from '../packages/runtime/effects.js';
import { KernelClient, queryWithKernel } from '../packages/runtime/kernel/client.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { objectPolicySchema } from '../packages/runtime/security.js';
import { ontologyServices } from '../packages/runtime/services.js';
import { TimeSeriesSync } from '../packages/runtime/time-series-sync.js';
import { principal } from './platform-fixture.js';

const binary = process.env.EIGOS_KERNEL_BIN;
const text = { type: 'string' };

function wave3Document(): OntologyDocument {
  return {
    id: 'WaveThree',
    version: '1',
    interfaceTypes: [],
    objectTypes: [
      {
        apiName: 'GeoPlace',
        displayName: 'Geo Place',
        description: 'Place with explicit-CRS geopoint and optional geofence geoshape.',
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {},
        properties: {
          id: { description: 'id', schema: text, required: true },
          name: { description: 'name', schema: text, required: true },
          category: { description: 'category', schema: text, required: true },
          location: { description: 'location', schema: geopointJsonSchema, required: true },
          zone: { description: 'zone', schema: geoshapeJsonSchema, required: false },
          alerted: { description: 'alerted', schema: { type: 'boolean' }, required: false },
        },
      },
      {
        apiName: 'FlightTelemetry',
        displayName: 'Flight Telemetry',
        description: 'Flight object referencing synced numeric altitude series and GTSR track.',
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {},
        properties: {
          id: { description: 'id', schema: text, required: true },
          name: { description: 'name', schema: text, required: true },
          altitudeSeries: { description: 'altitudeSeries', schema: timeSeriesRefJsonSchema, required: true },
          trackSeries: { description: 'trackSeries', schema: geotemporalSeriesRefJsonSchema, required: true },
        },
      },
      {
        apiName: 'HotelBooking',
        displayName: 'Hotel Booking',
        description: 'Bi-temporal hotel booking tracking late-arriving receipts without overwriting newer cancellations.',
        primaryKey: 'id',
        titleProperty: 'name',
        bitemporal: true,
        interfaces: {},
        properties: {
          id: { description: 'id', schema: text, required: true },
          name: { description: 'name', schema: text, required: true },
          status: { description: 'status', schema: text, required: true },
          confirmationCode: { description: 'confirmationCode', schema: text, required: false },
          sensitivityTier: { description: 'sensitivityTier', schema: text, required: false },
        },
      },
      {
        apiName: 'BookingGuestNote',
        displayName: 'Booking Guest Note',
        description: 'Linked note used to verify bi-temporal link traversal.',
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {},
        properties: {
          id: { description: 'id', schema: text, required: true },
          name: { description: 'name', schema: text, required: true },
          note: { description: 'note', schema: text, required: true },
        },
      },
    ],
    linkTypes: [
      {
        apiName: 'HotelBookingNote',
        description: 'Links a HotelBooking to a BookingGuestNote.',
        from: { type: 'HotelBooking', name: 'notes', cardinality: 'many' },
        to: { type: 'BookingGuestNote', name: 'booking', cardinality: 'one' },
      },
    ],
    functionTypes: [
      {
        apiName: 'readHotelBookingSource',
        description: 'Read hotel booking from synthetic provider feed.',
        parameters: { type: 'object' },
        returns: { type: 'object' },
      },
    ],
    actionTypes: [
      {
        apiName: 'MarkGeoAlert',
        description: 'Record a geofence entry alert note for a GeoPlace.',
        parameters: {
          type: 'object',
          properties: {
            id: text,
            name: text,
          },
          required: ['id', 'name'],
          additionalProperties: false,
        },
        objectParameters: {},
        submissionCriteria: [],
        rules: [
          {
            op: 'createObject',
            object: { type: 'BookingGuestNote', id: { parameter: 'id' } },
            properties: {
              id: { parameter: 'id' },
              name: { parameter: 'name' },
              note: { literal: 'Entered 800m geofence' },
            },
          },
        ],
        result: { type: 'BookingGuestNote', id: { parameter: 'id' } },
      },
    ],
    dataSources: [
      {
        apiName: 'FliggyHotelFeed',
        objectType: 'HotelBooking',
        function: 'readHotelBookingSource',
        properties: {
          id: 'id',
          name: 'name',
          status: 'status',
          confirmationCode: 'confirmationCode',
          sensitivityTier: 'sensitivityTier',
        },
      },
    ],
  };
}

async function wave3Fixture() {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  const schema = 'eigos_wave3_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema);
  const close = async () => {
    try { await db.query('DROP SCHEMA IF EXISTS ' + db.schema + ' CASCADE'); } finally { await db.close(); }
  };
  try {
    await db.initialize();
    await initializeActionUndo(db);
    await initializeEffects(db);
    await initializeAutomation(db);
    const doc = wave3Document();
    const metadata = new Metadata(db, doc.id);
    const producerOnly = {
      async assertCurrent() { throw new Error('Producer-fed datasource'); },
      async apply() { throw new Error('Producer-fed datasource'); },
    };
    const capabilities = {
      ...assembleRuntime(
        db,
        doc.functionTypes,
        new Map([['readHotelBookingSource', async input => input]]),
        new Map([['FliggyHotelFeed', producerOnly]]),
      ),
      projectTaskResult: (x: unknown) => x,
    };
    await setGrants(db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(doc, capabilities, publisher);
    await setGrants(db, principal.owner, businessGrants(model, true));
    const access = await Access.load(db, principal);
    return { db, schema, metadata, capabilities, publisher, model, access, close };
  } catch (error) {
    await close();
    throw error;
  }
}

test('P4A: Time-Series Sync & GTSR achieve DataFusion/PostgreSQL window+interpolation+spatial parity with Object ACL and RLS', async () => {
  const f = await wave3Fixture();
  const kernel = binary ? await KernelClient.start(binary) : undefined;
  try {
    if (kernel) {
      await kernel.load(f.db, f.model, process.env.EIGOS_TEST_DATABASE_URL!);
      assert.equal((await kernel.health()).protocol, 4);
    }
    const graph = new Objects(f.db, f.model, f.access);
    const flightRef = { type: 'FlightTelemetry', id: 'MU5101' };
    await graph.create(flightRef, {
      id: 'MU5101',
      name: 'MU5101 SHA-PEK',
      altitudeSeries: { sync: 'fr24-alt', seriesId: 'mu5101-alt', valueKind: 'numeric', unit: 'meters' },
      trackSeries: { sync: 'fr24-track', seriesId: 'mu5101-track', crs: 'WGS84' },
    });

    const ts = new TimeSeriesSync(f.db);
    // Without an explicit ingest_source grant, time series ingestion is strictly denied!
    await assert.rejects(
      ts.ingest(f.access, f.model, {
        sync: 'fr24-alt',
        seriesId: 'mu5101-alt',
        points: [{ ts: '2026-12-01T10:00:00.000Z', value: 1000 }],
      }),
      /Permission required: ingest_source/i,
    );
    await setGrants(f.db, principal.owner, [
      ...businessGrants(f.model, true),
      { resource: 'WaveThree/timeseries/fr24-alt', permission: 'ingest_source' },
      { resource: 'WaveThree/timeseries/fr24-track', permission: 'ingest_source' },
    ]);
    await f.access.refresh();

    // Ingest numeric altitude series with a gap at 10:02 for interpolation testing.
    await ts.ingest(f.access, f.model, {
      sync: 'fr24-alt',
      seriesId: 'mu5101-alt',
      points: [
        { ts: '2026-12-01T10:00:00.000Z', value: 1000 },
        { ts: '2026-12-01T10:00:30.000Z', value: 2000 },
        { ts: '2026-12-01T10:01:15.000Z', value: 3000 },
        // 10:02 bucket intentionally empty -> tests previous & linear interpolation!
        { ts: '2026-12-01T10:03:00.000Z', value: 5000 },
      ],
    });

    // Ingest GTSR track points in WGS84.
    await ts.ingest(f.access, f.model, {
      sync: 'fr24-track',
      seriesId: 'mu5101-track',
      points: [
        { ts: '2026-12-01T10:00:00.000Z', lat: 31.1979, lng: 121.3363, altitude: 100, speed: 220, crs: 'WGS84', value: 100 },
        { ts: '2026-12-01T10:05:00.000Z', lat: 31.2304, lng: 121.4737, altitude: 3000, speed: 500, crs: 'WGS84', value: 3000 },
        { ts: '2026-12-01T10:15:00.000Z', lat: 39.9042, lng: 116.4074, altitude: 9000, speed: 820, crs: 'WGS84', value: 9000 },
      ],
    });

    // Cross-CRS append to existing WGS84 geotemporal series is strictly rejected!
    await assert.rejects(
      ts.ingest(f.access, f.model, {
        sync: 'fr24-track',
        seriesId: 'mu5101-track',
        points: [{ ts: '2026-12-01T10:20:00.000Z', lat: 31.2, lng: 121.4, crs: 'GCJ-02' }],
      }),
      /Cross-CRS/i,
    );

    const reqLinear = {
      object: flightRef,
      property: 'altitudeSeries',
      from: '2026-12-01T10:00:00.000Z',
      to: '2026-12-01T10:04:00.000Z',
      window: { kind: 'tumbling' as const, sizeMs: 60_000, aggregate: 'avg' as const },
      interpolation: 'linear' as const,
    };
    const pgLinear = await ts.read(f.access, f.model, reqLinear);
    assert.equal(pgLinear.engine, 'postgres');
    assert.equal(pgLinear.buckets?.length, 4);
    assert.equal(pgLinear.buckets![0]!.value, 1500);
    assert.equal(pgLinear.buckets![1]!.value, 3000);
    assert.equal(pgLinear.buckets![2]!.value, 4000); // linearly interpolated between 3000 and 5000!
    assert.equal(pgLinear.buckets![2]!.interpolated, true);
    assert.equal(pgLinear.buckets![3]!.value, 5000);

    const reqPrev = { ...reqLinear, interpolation: 'previous' as const };
    const pgPrev = await ts.read(f.access, f.model, reqPrev);
    assert.equal(pgPrev.buckets![2]!.value, 3000);

    const reqGtsr = {
      object: flightRef,
      property: 'trackSeries',
      spatialFilter: { op: 'withinDistanceMeters' as const, crs: 'WGS84' as const, lat: 31.2304, lng: 121.4737, meters: 20_000 },
    };
    const pgTrack = await ts.read(f.access, f.model, reqGtsr);
    assert.equal(pgTrack.points?.length, 2); // Shanghai Hongqiao & People's Square; Beijing excluded!

    if (kernel) {
      const dfLinear = await ts.read(f.access, f.model, reqLinear, kernel);
      assert.equal(dfLinear.engine, 'datafusion');
      assert.deepEqual(dfLinear.buckets, pgLinear.buckets);

      const dfPrev = await ts.read(f.access, f.model, reqPrev, kernel);
      assert.equal(dfPrev.engine, 'datafusion');
      assert.deepEqual(dfPrev.buckets, pgPrev.buckets);

      const dfTrack = await ts.read(f.access, f.model, reqGtsr, kernel);
      assert.equal(dfTrack.engine, 'datafusion');
      assert.deepEqual(dfTrack.points, pgTrack.points);
    }

    // Cross-CRS GTSR spatial filter is rejected!
    await assert.rejects(
      ts.read(f.access, f.model, {
        object: flightRef,
        property: 'trackSeries',
        spatialFilter: { op: 'withinDistanceMeters', crs: 'GCJ-02', lat: 31.2304, lng: 121.4737, meters: 20_000 },
      }, kernel),
      /Cross-CRS/i,
    );

    // Revoking object read permission blocks reading its time series immediately!
    const deniedUser = { ...principal, owner: 'ts-denied-user' };
    await setGrants(f.db, deniedUser.owner, businessGrants(f.model, true).filter(g => g.resource !== 'WaveThree/object/FlightTelemetry'));
    await assert.rejects(
      ts.read(await Access.load(f.db, deniedUser), f.model, reqLinear, kernel),
      /Permission required|unavailable/i,
    );

    // RLS isolation on time_series_points!
    await installOwnerIsolation(f.db);
    const role = 'rls_ts_' + f.schema.replace(/[^a-z0-9]/g, '').slice(-12);
    await f.db.query(`CREATE ROLE "${role}" LOGIN PASSWORD 'secret' NOSUPERUSER NOBYPASSRLS;
      GRANT USAGE ON SCHEMA ${f.db.schema} TO "${role}";
      GRANT SELECT,INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA ${f.db.schema} TO "${role}";`);
    const url = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
    url.username = role;
    url.password = 'secret';
    const isolatedDb = new Database(url.toString(), f.schema, f.db.runtimeId, undefined, true);
    try {
      const otherRows = await isolatedDb.withOwner('other-owner', async () =>
        (await isolatedDb.query(`SELECT count(*)::int AS c FROM ${isolatedDb.schema}.time_series_points`)).rows[0]!.c,
      );
      assert.equal(otherRows, 0);
      const ownRows = await isolatedDb.withOwner(principal.owner, async () =>
        (await isolatedDb.query(`SELECT count(*)::int AS c FROM ${isolatedDb.schema}.time_series_points`)).rows[0]!.c,
      );
      assert.equal(ownRows, 7);
    } finally {
      await isolatedDb.close();
      await f.db.query(`DROP OWNED BY "${role}"; DROP ROLE "${role}"`);
    }
  } finally {
    await kernel?.stop();
    await f.close();
  }
});

test('P4B: Pure-Rust spatial engine in DataFusion Kernel v4 (STR R-tree + Haversine + Polygon with holes) matches reference with 0 mismatches, rejects cross-CRS, and triggers geofence rules', async () => {
  const f = await wave3Fixture();
  const dataDir = await mkdtemp(join(tmpdir(), 'eigos-kernel-v4-'));
  let kernel = binary ? await KernelClient.start(binary, { EIGOS_KERNEL_DATA: dataDir }) : undefined;
  try {
    const graph = new Objects(f.db, f.model, f.access);
    // Schema rejects unclosed polygon or missing CRS.
    await assert.rejects(
      graph.create({ type: 'GeoPlace', id: 'bad-crs' }, {
        id: 'bad-crs', name: 'Bad', category: 'cafe', location: { lat: 31.23, lng: 121.47 },
      }),
    );

    // Seed Shanghai WGS84 places:
    // - p1: People's Square (31.2304, 121.4737)
    // - p2: ~450m east (31.2304, 121.4784)
    // - p3: ~3.5km away Lujiazui (31.2397, 121.4998)
    // - p4: inside exterior square but inside an excluded hole! (31.2350, 121.4850)
    await graph.create({ type: 'GeoPlace', id: 'p1' }, {
      id: 'p1', name: 'Peoples Square', category: 'hub', location: { lat: 31.2304, lng: 121.4737, crs: 'WGS84' },
    });
    await graph.create({ type: 'GeoPlace', id: 'p2' }, {
      id: 'p2', name: 'Nearby Cafe', category: 'cafe', location: { lat: 31.2304, lng: 121.4784, crs: 'WGS84' },
    });
    await graph.create({ type: 'GeoPlace', id: 'p3' }, {
      id: 'p3', name: 'Lujiazui Tower', category: 'landmark', location: { lat: 31.2397, lng: 121.4998, crs: 'WGS84' },
    });
    await graph.create({ type: 'GeoPlace', id: 'p4' }, {
      id: 'p4', name: 'Restricted Courtyard', category: 'hole', location: { lat: 31.2350, lng: 121.4850, crs: 'WGS84' },
    });

    // Polygon covering [121.47..121.495, 31.225..31.242] with an interior hole around p4 [121.482..121.488, 31.233..31.237]
    const polygonWithHole = {
      type: 'Polygon' as const,
      coordinates: [
        [[121.470, 31.225], [121.495, 31.225], [121.495, 31.242], [121.470, 31.242], [121.470, 31.225]],
        [[121.482, 31.233], [121.488, 31.233], [121.488, 31.237], [121.482, 31.237], [121.482, 31.233]],
      ] as [number, number][][],
    };

    const queries = [
      {
        label: 'withinDistanceMeters 800m',
        query: {
          type: 'GeoPlace',
          filter: { op: 'withinDistanceMeters' as const, property: 'location', crs: 'WGS84' as const, lat: 31.2304, lng: 121.4737, meters: 800 },
          orderBy: [{ property: 'id', direction: 'asc' as const }],
        },
        expectedIds: ['p1', 'p2'],
      },
      {
        label: 'withinBBox',
        query: {
          type: 'GeoPlace',
          filter: { op: 'withinBBox' as const, property: 'location', crs: 'WGS84' as const, minLat: 31.234, minLng: 121.480, maxLat: 31.245, maxLng: 121.505 },
          orderBy: [{ property: 'id', direction: 'asc' as const }],
        },
        expectedIds: ['p3', 'p4'],
      },
      {
        label: 'withinPolygon with hole exclusion',
        query: {
          type: 'GeoPlace',
          filter: { op: 'withinPolygon' as const, property: 'location', crs: 'WGS84' as const, polygon: polygonWithHole },
          orderBy: [{ property: 'id', direction: 'asc' as const }],
        },
        expectedIds: ['p1', 'p2'], // p4 is inside the hole, p3 is outside!
      },
    ];

    if (kernel) {
      await kernel.load(f.db, f.model, process.env.EIGOS_TEST_DATABASE_URL!);
      // Verify v3 Parquet checkpoint save & restore keeps spatial R-tree index intact!
      await kernel.checkpoint();
      await kernel.stop();
      kernel = await KernelClient.start(binary!, { EIGOS_KERNEL_DATA: dataDir });
      const restored = await kernel.load(f.db, f.model, process.env.EIGOS_TEST_DATABASE_URL!);
      assert.equal(restored.restored, true);
    }

    for (const { label, query, expectedIds } of queries) {
      const refRes = await graph.query(query);
      assert.deepEqual(refRes.items.map(i => i.ref.id), expectedIds, `reference ${label}`);
      if (kernel) {
        const kAccess = await Access.load(f.db, principal);
        const kGraph = new Objects(f.db, f.model, kAccess);
        const kRes = await queryWithKernel(kernel, f.model, kAccess, kGraph, {
          query: { where: {}, limit: 50, ...query },
          offset: 0,
        });
        assert.ok(kRes, `kernel answered ${label} directly (no fallback)`);
        assert.deepEqual(kRes.items.map(i => i.ref.id), expectedIds, `kernel ${label}`);
      }
    }

    // Cross-CRS query (GCJ-02 against stored WGS84 points) is explicitly rejected in BOTH reference and routed kernel!
    const crossCrsQuery = {
      type: 'GeoPlace',
      filter: { op: 'withinDistanceMeters' as const, property: 'location', crs: 'GCJ-02' as const, lat: 31.2304, lng: 121.4737, meters: 1000 },
    };
    await assert.rejects(graph.query(crossCrsQuery), /Cross-CRS/i);
    if (kernel) {
      const kAccess = await Access.load(f.db, principal);
      const kGraph = new Objects(f.db, f.model, kAccess);
      const prevKernels = Objects.kernels;
      Objects.kernels = () => ({ mode: 'route', registry: { kernelFor: async () => kernel } });
      try {
        await assert.rejects(kGraph.query(crossCrsQuery), /Cross-CRS/i);
      } finally {
        Objects.kernels = prevKernels;
      }
    }

    // Geofence trigger via existing Automation object_rules + spatial query predicate!
    await setGrants(f.db, principal.owner, [
      ...businessGrants(f.model, true),
      { resource: 'WaveThree', permission: 'edit_definition' },
    ]);
    const adminAccess = await Access.load(f.db, principal);
    const automation = new Automation(f.db, f.metadata, f.capabilities.actions);
    const alertWorkflow = await automation.workflow(adminAccess, f.model, {
      name: 'Geofence Entry Alert Workflow',
      steps: [
        {
          name: 'RecordAlert',
          action: 'MarkGeoAlert',
          input: { id: { property: 'id' }, name: { property: 'name' } },
        },
      ],
    });
    const rule = await automation.rule(adminAccess, f.model, {
      name: 'Geofence Entry Alert',
      workflow: alertWorkflow.id,
      query: {
        type: 'GeoPlace',
        filter: { op: 'withinDistanceMeters', property: 'location', crs: 'WGS84', lat: 31.2304, lng: 121.4737, meters: 800 },
      },
      enabled: true,
    });
    // Baseline scan sees p1, p2 already inside (queues runs for p1 & p2); then move p3 INTO the 800m geofence -> triggers MarkGeoAlert for p3!
    await automation.scanObjectRules();
    while (await automation.runOne()) { /* drain baseline runs */ }
    const p3Before = await graph.read({ type: 'GeoPlace', id: 'p3' });
    await graph.edit(p3Before.ref, p3Before.revision, { location: { lat: 31.2308, lng: 121.4740, crs: 'WGS84' } });
    await f.db.query(`UPDATE ${f.db.schema}.object_rules SET last_scan=NULL WHERE id=$1`, [rule.id]);
    await automation.scanObjectRules();
    while (await automation.runOne()) { /* drain entry runs */ }
    const p3Alert = await graph.read({ type: 'BookingGuestNote', id: 'p3' });
    assert.equal(p3Alert.properties.note, 'Entered 800m geofence');
  } finally {
    await kernel?.stop();
    await rm(dataDir, { recursive: true, force: true });
    await f.close();
  }
});

test('P4C: Opt-in bitemporal: true isolates late-arriving Fliggy hotel confirmation from live cancellation and answers asOf(validAt, knowledgeAt) under current ACL', async () => {
  const f = await wave3Fixture();
  const kernel = binary ? await KernelClient.start(binary) : undefined;
  try {
    if (kernel) await kernel.load(f.db, f.model, process.env.EIGOS_TEST_DATABASE_URL!);
    const graph = new Objects(f.db, f.model, f.access);
    const services = ontologyServices(f.db, f.metadata, f.capabilities, f.capabilities.functions, f.capabilities.effects, f.capabilities.actions, 'WaveThree');

    const bookingRef = { type: 'HotelBooking', id: 'fliggy-order-1' };
    const noteRef = { type: 'BookingGuestNote', id: 'note-1' };

    const t1 = '2026-12-01T08:00:00.000Z';
    const t1Delayed = '2026-12-01T08:05:00.000Z';
    const t2Cancel = '2026-12-01T09:00:00.000Z';

    // Step 1 (recorded at K1): Initial pending booking observed at T1 + linked note.
    await graph.ingestBatch(
      [{ ref: bookingRef, properties: { id: 'fliggy-order-1', name: 'Shanghai Hotel', status: 'pending', sensitivityTier: 'standard' } }],
      'FliggyHotelFeed',
      t1,
    );
    await graph.create(noteRef, { id: 'note-1', name: 'Check-in note', note: 'Late arrival' });
    await graph.link({ type: 'HotelBookingNote', from: bookingRef, to: noteRef });

    // Step 2 (recorded at K2): Supplier cancellation observed at T2.
    await graph.ingestBatch(
      [{ ref: bookingRef, properties: { id: 'fliggy-order-1', name: 'Shanghai Hotel', status: 'cancelled', sensitivityTier: 'standard' } }],
      'FliggyHotelFeed',
      t2Cancel,
    );
    const k2 = (await f.db.query<{ at: Date }>('SELECT clock_timestamp() AS at')).rows[0]!.at.toISOString();
    // Unlink note after K2 so we can verify historical link traversal asOf K2!
    await graph.unlink({ type: 'HotelBookingNote', from: bookingRef, to: noteRef });

    // Step 3 (recorded at K3 > K2): Delayed old confirmation receipt from T1+5m arrives LATE!
    await graph.ingestBatch(
      [{
        ref: bookingRef,
        properties: { id: 'fliggy-order-1', name: 'Shanghai Hotel', status: 'confirmed', confirmationCode: 'FLG-999', sensitivityTier: 'standard' },
      }],
      'FliggyHotelFeed',
      t1Delayed,
    );

    // Live state MUST remain cancelled (delayed receipt did NOT overwrite live state!)
    const live = await graph.read(bookingRef);
    assert.equal(live.properties.status, 'cancelled');
    assert.equal(live.properties.confirmationCode, undefined);

    // Kernel live catch-up MUST also ignore bitemporal_backfill and still see 'cancelled'!
    if (kernel) {
      const kAccess = await Access.load(f.db, principal);
      const kGraph = new Objects(f.db, f.model, kAccess);
      const kRes = await queryWithKernel(kernel, f.model, kAccess, kGraph, {
        query: { type: 'HotelBooking', where: { status: 'cancelled' }, limit: 10 },
        offset: 0,
      });
      assert.ok(kRes);
      assert.equal(kRes.items.length, 1);
      assert.equal(kRes.items[0]!.properties.status, 'cancelled');
    }

    // Bi-temporal Question 1: What did EIGOS KNOW at K2 about business time T1+5m (before the delayed receipt arrived)?
    const knownAtK2 = (await services.get('read_as_of')!.invoke(principal, {
      object: bookingRef,
      asOf: { knowledgeAt: k2, validAt: t1Delayed },
    })) as { properties: { status: string; confirmationCode?: string } };
    assert.equal(knownAtK2.properties.status, 'pending');
    assert.equal(knownAtK2.properties.confirmationCode, undefined);

    // Bi-temporal Question 2: Given ALL CURRENT EVIDENCE (K3), what was ACTUALLY true at business time T1+5m?
    const trueAtT1Delayed = (await services.get('read_as_of')!.invoke(principal, {
      object: bookingRef,
      asOf: { validAt: t1Delayed },
    })) as { properties: { status: string; confirmationCode?: string } };
    assert.equal(trueAtT1Delayed.properties.status, 'confirmed');
    assert.equal(trueAtT1Delayed.properties.confirmationCode, 'FLG-999');

    // Bi-temporal Question 3: Given ALL CURRENT EVIDENCE, what is true at T2+1m?
    const trueAtT2 = await graph.query({
      type: 'HotelBooking',
      where: { status: 'cancelled' },
      asOf: { validAt: '2026-12-01T09:01:00.000Z' },
    });
    assert.equal(trueAtT2.items.length, 1);
    assert.equal(trueAtT2.items[0]!.properties.status, 'cancelled');

    // Historical link traversal asOf K2 still finds the linked BookingGuestNote (unlinked after K2)!
    assert.equal((await graph.follow(bookingRef, 'notes')).length, 0);
    const notesAtK2 = (await services.get('follow_as_of')!.invoke(principal, {
      object: bookingRef,
      link: 'notes',
      asOf: { knowledgeAt: k2 },
    })) as { items: { ref: { id: string } }[]; truncated: boolean; limit: number };
    assert.equal(notesAtK2.items.length, 1);
    assert.equal(notesAtK2.items[0]!.ref.id, 'note-1');
    assert.equal(notesAtK2.truncated, false);

    // Security check: applying a restrictive row policy TODAY immediately blocks reading historical state via asOf!
    await f.db.query(`INSERT INTO ${f.db.schema}.object_policies VALUES('WaveThree','HotelBooking',$1)`, [
      objectPolicySchema.parse({ read: { all: [{ op: 'equals', property: 'sensitivityTier', value: 'public-only' }] } }),
    ]);
    const restrictedAccess = await Access.load(f.db, principal);
    const restrictedGraph = new Objects(f.db, f.model, restrictedAccess);
    await assert.rejects(
      restrictedGraph.read(bookingRef, { validAt: t1Delayed }),
      /denied|unavailable/i,
    );
    const restrictedQuery = await restrictedGraph.query({
      type: 'HotelBooking',
      asOf: { validAt: t1Delayed },
    });
    assert.equal(restrictedQuery.items.length, 0);
  } finally {
    await kernel?.stop();
    await f.close();
  }
});
