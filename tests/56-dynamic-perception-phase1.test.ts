import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { test } from 'node:test';
import {
  geopointJsonSchema,
  geoshapeJsonSchema,
  geotemporalSeriesRefJsonSchema,
} from '../packages/ontology/geospatial.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { timeSeriesRefJsonSchema } from '../packages/ontology/time-series.js';
import { runFunction } from '../packages/function-test/index.js';
import { FunctionHostClient } from '../packages/function-host/client.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { initializeActionUndo } from '../packages/runtime/action-journal.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { initializeAutomation } from '../packages/runtime/automation.js';
import { consumerLag } from '../packages/runtime/change-feed.js';
import { ChangeSubscriptions, type ChangeWake } from '../packages/runtime/change-subscriptions.js';
import { ComponentFunctions } from '../packages/runtime/component-functions.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { initializeEffects } from '../packages/runtime/effects.js';
import { KernelClient, queryWithKernel } from '../packages/runtime/kernel/client.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { objectPolicySchema } from '../packages/runtime/security.js';
import { ontologyServices } from '../packages/runtime/services.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { TimeSeriesSync } from '../packages/runtime/time-series-sync.js';
import { principal } from './platform-fixture.js';

const kernelBin = process.env.EIGOS_KERNEL_BIN;
const hostBin = process.env.EIGOS_FUNCTION_HOST_BIN
  ?? [
    resolve('function-host/target/release/eigos-function-host'),
    resolve('function-host/target/debug/eigos-function-host'),
  ].find(existsSync);
const fixturesDir = process.env.EIGOS_FUNCTION_HOST_FIXTURES
  ?? [resolve('function-host/target/fixtures')].find(dir => existsSync(join(dir, 'echo_rust.wasm')));

const text = { type: 'string' };

function phase1Document(): OntologyDocument {
  return {
    id: 'PhaseOne',
    version: '1',
    interfaceTypes: [],
    objectTypes: [
      {
        apiName: 'GeoVehicle',
        displayName: 'Geo Vehicle',
        description: 'Tracked vehicle with explicit-CRS geopoint and telemetry references.',
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {},
        properties: {
          id: { description: 'id', schema: text, required: true },
          name: { description: 'name', schema: text, required: true },
          tier: { description: 'tier', schema: text, required: true },
          location: { description: 'location', schema: geopointJsonSchema, required: true },
          zone: { description: 'zone', schema: geoshapeJsonSchema, required: false },
          altitudeSeries: { description: 'altitudeSeries', schema: timeSeriesRefJsonSchema, required: false },
          trackSeries: { description: 'trackSeries', schema: geotemporalSeriesRefJsonSchema, required: false },
        },
      },
    ],
    linkTypes: [],
    functionTypes: [],
    actionTypes: [],
    dataSources: [],
  };
}

async function createPhase1Db() {
  const schema = 'eigos_p1_' + randomUUID().replaceAll('-', '').slice(0, 12);
  const db = new Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
  await initializeDatabase(db);
  await initializeActionUndo(db);
  await initializeEffects(db);
  await initializeAutomation(db);
  await installOwnerIsolation(db);
  const origClose = db.close.bind(db);
  db.close = async () => {
    try { await db.query('DROP SCHEMA IF EXISTS ' + db.schema + ' CASCADE'); } finally { await origClose(); }
  };
  return db;
}

test('Phase 1 F2: offline runFunction supports readTimeSeries stub and reports missing stub cleanly', { skip: !hostBin || !fixturesDir }, async () => {
  const component = new Uint8Array(await readFile(join(fixturesDir!, 'echo_rust.wasm')));
  const request = {
    object: { type: 'GeoVehicle', id: 'v1' },
    property: 'altitudeSeries',
    window: { kind: 'tumbling', sizeMs: 60_000, aggregate: 'avg' },
  };
  const missing = await runFunction({
    binary: hostBin!,
    component,
    input: { ontology: { op: 'readTimeSeries', args: [request] } },
  });
  assert.equal(missing.error?.kind, 'failure');
  assert.equal(missing.error?.code, 'test-stub-missing');

  const stubbed = await runFunction({
    binary: hostBin!,
    component,
    input: { ontology: { op: 'readTimeSeries', args: [request] } },
    stubs: {
      readTimeSeries(args) {
        assert.deepEqual(args, request);
        return {
          sync: 'flight-alt',
          seriesId: 'CA123',
          engine: 'postgres',
          buckets: [{ bucketStart: '2026-11-29T00:00:00.000Z', bucketEnd: '2026-11-29T00:01:00.000Z', value: 10200, count: 2 }],
        };
      },
    },
  });
  assert.equal(stubbed.error, undefined);
  assert.deepEqual(stubbed.value, {
    result: {
      sync: 'flight-alt',
      seriesId: 'CA123',
      engine: 'postgres',
      buckets: [{ bucketStart: '2026-11-29T00:00:00.000Z', bucketEnd: '2026-11-29T00:01:00.000Z', value: 10200, count: 2 }],
    },
  });
});

test('Phase 1 F2: Wasm component reads synced time series & GTSR through Protocol 5 host with strict permission enforcement', { skip: !hostBin || !fixturesDir }, async () => {
  const db = await createPhase1Db();
  const dataDir = await mkdtemp(join(tmpdir(), 'eigos-p1-fhost-'));
  const host = await FunctionHostClient.start(hostBin!, { EIGOS_FUNCTION_HOST_DATA: dataDir, EIGOS_FUNCTION_HOST_SLOTS: '2' });
  try {
    const health = await host.health();
    assert.equal(health.protocol, 5);
    assert.equal(health.world, 'eigos:function/handler@0.2.0');

    const wasmBytes = await readFile(join(fixturesDir!, 'echo_rust.wasm'));
    const components = new ComponentFunctions(db, async () => host);
    const uploaded = await components.upload(wasmBytes, principal);

    const doc = phase1Document();
    doc.functionTypes.push({
      apiName: 'inspectVehicleSeries',
      version: '1.0.0',
      description: 'Read synced numeric and geotemporal series from inside a Wasm component.',
      parameters: { type: 'object', additionalProperties: true },
      returns: { type: 'object', additionalProperties: true },
      implementation: {
        kind: 'component',
        sha256: uploaded.sha256,
        limits: { fuel: 500_000_000, memoryMb: 64, deadlineMs: 5_000 },
      },
      dependencies: { objectTypes: ['GeoVehicle'] },
    });

    const metadata = new Metadata(db, doc.id);

    // Publish with default host URL pointed at our live Protocol 5 host.
    const previousUrl = process.env.EIGOS_FUNCTION_HOST_URL;
    process.env.EIGOS_FUNCTION_HOST_URL = host.url;
    try {
      const capabilities = assembleRuntime(db, [], new Map(), new Map());
      await setGrants(db, principal.owner, [
        { resource: doc.id, permission: 'manage_definition' },
      ]);
      const publisher = await Access.load(db, principal);
      const model = await metadata.publish(doc, capabilities, publisher);

      const grants = [
        ...businessGrants(model, true),
        { resource: `${doc.id}/timeseries/flight-alt`, permission: 'ingest_source' as const },
        { resource: `${doc.id}/timeseries/flight-track`, permission: 'ingest_source' as const },
      ];
      await setGrants(db, principal.owner, grants);
      const access = await Access.load(db, principal);

      const graph = new Objects(db, model, access);
      await graph.create({ type: 'GeoVehicle', id: 'v-pub' }, {
        id: 'v-pub',
        name: 'CA123',
        tier: 'public',
        location: { lat: 39.9042, lng: 116.4074, crs: 'WGS84' },
        altitudeSeries: { sync: 'flight-alt', seriesId: 'CA123', valueKind: 'numeric', unit: 'm' },
        trackSeries: { sync: 'flight-track', seriesId: 'CA123-track', crs: 'WGS84' },
      });
      await graph.create({ type: 'GeoVehicle', id: 'v-secret' }, {
        id: 'v-secret',
        name: 'VIP999',
        tier: 'restricted',
        location: { lat: 39.9042, lng: 116.4074, crs: 'WGS84' },
        altitudeSeries: { sync: 'flight-alt', seriesId: 'VIP999', valueKind: 'numeric', unit: 'm' },
      });

      const ts = new TimeSeriesSync(db);
      await ts.ingest(access, model, {
        sync: 'flight-alt',
        seriesId: 'CA123',
        points: [
          { ts: '2026-11-29T00:00:00.000Z', value: 1000 },
          { ts: '2026-11-29T00:00:30.000Z', value: 1200 },
          { ts: '2026-11-29T00:02:00.000Z', value: 1800 },
        ],
      });
      await ts.ingest(access, model, {
        sync: 'flight-alt',
        seriesId: 'VIP999',
        points: [{ ts: '2026-11-29T00:00:00.000Z', value: 9999 }],
      });
      await ts.ingest(access, model, {
        sync: 'flight-track',
        seriesId: 'CA123-track',
        points: [
          { ts: '2026-11-29T00:00:00.000Z', lat: 39.9042, lng: 116.4074, altitude: 1000, speed: 220, crs: 'WGS84' },
          { ts: '2026-11-29T00:01:00.000Z', lat: 31.2304, lng: 121.4737, altitude: 10500, speed: 840, crs: 'WGS84' },
        ],
      });

      // 1. Tumbling window + linear interpolation called directly from Wasm!
      const windowed = await capabilities.functions.invoke(
        model,
        'inspectVehicleSeries',
        {
          ontology: {
            op: 'readTimeSeries',
            args: [{
              object: { type: 'GeoVehicle', id: 'v-pub' },
              property: 'altitudeSeries',
              from: '2026-11-29T00:00:00.000Z',
              to: '2026-11-29T00:03:00.000Z',
              window: { kind: 'tumbling', sizeMs: 60_000, aggregate: 'avg' },
              interpolation: 'linear',
            }],
          },
        },
        { objects: graph, principal, signal: AbortSignal.timeout(10_000) },
      ) as { result: { buckets: Array<{ value: number | null; count: number; interpolated?: boolean }> } };
      assert.equal(windowed.result.buckets.length, 3);
      assert.equal(windowed.result.buckets[0]!.value, 1100);
      assert.equal(windowed.result.buckets[1]!.value, 1450);
      assert.equal(windowed.result.buckets[1]!.interpolated, true);
      assert.equal(windowed.result.buckets[2]!.value, 1800);

      // 2. Geotemporal spatial filter inside Wasm (and strict cross-CRS rejection!).
      const track = await capabilities.functions.invoke(
        model,
        'inspectVehicleSeries',
        {
          ontology: {
            op: 'readTimeSeries',
            args: [{
              object: { type: 'GeoVehicle', id: 'v-pub' },
              property: 'trackSeries',
              spatialFilter: { op: 'withinDistanceMeters', crs: 'WGS84', lat: 39.9042, lng: 116.4074, meters: 5_000 },
            }],
          },
        },
        { objects: graph, principal, signal: AbortSignal.timeout(10_000) },
      ) as { result: { points: Array<{ lat: number; lng: number }> } };
      assert.equal(track.result.points.length, 1);
      assert.equal(track.result.points[0]!.lat, 39.9042);

      await assert.rejects(
        capabilities.functions.invoke(
          model,
          'inspectVehicleSeries',
          {
            ontology: {
              op: 'readTimeSeries',
              args: [{
                object: { type: 'GeoVehicle', id: 'v-pub' },
                property: 'trackSeries',
                spatialFilter: { op: 'withinDistanceMeters', crs: 'GCJ-02', lat: 39.9042, lng: 116.4074, meters: 5_000 },
              }],
            },
          },
          { objects: graph, principal, signal: AbortSignal.timeout(10_000) },
        ),
        /Cross-CRS/i,
      );

      // 3. Row policy denial AND cell-policy masking block Wasm from reading restricted time series!
      const policy = objectPolicySchema.parse({
        read: { all: [{ op: 'equals', property: 'tier', value: 'public' }] },
        properties: { altitudeSeries: { all: [{ op: 'equals', property: 'name', value: 'ALLOWED_ONLY' }] } },
      });
      await db.query(
        `INSERT INTO ${db.schema}.object_policies(ontology,type,policy) VALUES($1,$2,$3)
         ON CONFLICT (ontology,type) DO UPDATE SET policy=excluded.policy`,
        [doc.id, 'GeoVehicle', policy],
      );
      const restrictedAccess = await Access.load(db, principal);
      const restrictedGraph = new Objects(db, model, restrictedAccess);
      await assert.rejects(
        capabilities.functions.invoke(
          model,
          'inspectVehicleSeries',
          {
            ontology: {
              op: 'readTimeSeries',
              args: [{
                object: { type: 'GeoVehicle', id: 'v-secret' },
                property: 'altitudeSeries',
              }],
            },
          },
          { objects: restrictedGraph, principal, signal: AbortSignal.timeout(10_000) },
        ),
        /denied/i,
      );
      // Cell policy hides altitudeSeries on v-pub even though the row itself is readable!
      await assert.rejects(
        capabilities.functions.invoke(
          model,
          'inspectVehicleSeries',
          {
            ontology: {
              op: 'readTimeSeries',
              args: [{
                object: { type: 'GeoVehicle', id: 'v-pub' },
                property: 'altitudeSeries',
              }],
            },
          },
          { objects: restrictedGraph, principal, signal: AbortSignal.timeout(10_000) },
        ),
        /no time series reference/i,
      );
    } finally {
      if (previousUrl === undefined) delete process.env.EIGOS_FUNCTION_HOST_URL;
      else process.env.EIGOS_FUNCTION_HOST_URL = previousUrl;
    }
  } finally {
    await host.stop();
    await rm(dataDir, { recursive: true, force: true });
    await db.close();
  }
});

test('Phase 1 Geofence: ChangeSubscriptions wakes only on enter/exit transitions, enforces CRS isolation and permission revocation', async () => {
  const db = await createPhase1Db();
  try {
    const doc = phase1Document();
    const metadata = new Metadata(db, doc.id);
    const capabilities = assembleRuntime(db, [], new Map(), new Map());
    await setGrants(db, principal.owner, [
      { resource: doc.id, permission: 'manage_definition' },
    ]);
    const model = await metadata.publish(doc, capabilities, await Access.load(db, principal));
    await setGrants(db, principal.owner, businessGrants(model, true));
    const access = await Access.load(db, principal);
    const graph = new Objects(db, model, access);
    const tasks = new Tasks(db, metadata);
    const subs = new ChangeSubscriptions(db, tasks, undefined, metadata);

    // Reject geofence on non-geopoint property.
    await assert.rejects(
      subs.subscribe(access, model, {
        requestId: 'geo-bad-prop',
        conversationId: 'conv-geo',
        geofence: {
          type: 'GeoVehicle',
          property: 'name',
          region: { op: 'withinDistanceMeters', crs: 'GCJ-02', lat: 31.2304, lng: 121.4737, meters: 1000 },
        },
      }),
      /eigos-geopoint/i,
    );

    // Create two subscriptions via Ontology Services + direct API: enter_or_exit and enter-only (GCJ-02 Shanghai center).
    const services = ontologyServices(
      db,
      metadata,
      { ...capabilities, projectTaskResult: (x: unknown) => x },
      capabilities.functions,
      capabilities.effects,
      capabilities.actions,
      doc.id,
    );
    const subBoth = await services.get('subscribe_changes')!.invoke(principal, {
      requestId: 'geo-shanghai-both',
      conversationId: 'conv-geo-both',
      geofence: {
        type: 'GeoVehicle',
        property: 'location',
        trigger: 'enter_or_exit',
        region: { op: 'withinDistanceMeters', crs: 'GCJ-02', lat: 31.2304, lng: 121.4737, meters: 1000 },
      },
    }) as { id: string };
    const listed = await services.get('list_change_subscriptions')!.invoke(principal, {}) as Array<{ id: string }>;
    assert.ok(listed.some(item => item.id === subBoth.id));

    const wakeTasks = async (conversationId: string) => {
      const { rows } = await db.query<{ input: { message: string } }>(
        `SELECT input FROM ${db.schema}.tasks WHERE owner=$1 AND conversation_id=$2 ORDER BY created_at ASC`,
        [principal.owner, conversationId],
      );
      return rows.flatMap(r => r.input.message.trim().split('\n').map(line => JSON.parse(line) as ChangeWake));
    };

    // 1. Create outside Shanghai -> NO wake!
    const vRef = { type: 'GeoVehicle', id: 'car-1' };
    await graph.create(vRef, {
      id: 'car-1',
      name: 'Car 1',
      tier: 'public',
      location: { lat: 31.3000, lng: 121.4737, crs: 'GCJ-02' }, // ~7.7 km away
    });
    assert.equal(await subs.scanOne(true), true);
    assert.equal((await wakeTasks('conv-geo-both')).length, 0);

    // 2. Move outside -> outside -> NO wake!
    const r1 = await graph.read(vRef);
    await graph.edit(vRef, r1.revision, { location: { lat: 31.2800, lng: 121.4737, crs: 'GCJ-02' } });
    assert.equal(await subs.scanOne(true), true);
    assert.equal((await wakeTasks('conv-geo-both')).length, 0);

    // 3. Cross-CRS safety: vehicle with WGS84 coords inside numeric box of GCJ-02 geofence must NOT trigger!
    await graph.create({ type: 'GeoVehicle', id: 'car-wgs' }, {
      id: 'car-wgs',
      name: 'WGS Car',
      tier: 'public',
      location: { lat: 31.2304, lng: 121.4737, crs: 'WGS84' },
    });
    assert.equal(await subs.scanOne(true), true);
    assert.equal((await wakeTasks('conv-geo-both')).length, 0);

    // 4. Enter geofence (outside -> inside) -> Wakes ONCE with 'enter' and zero coordinate leakage!
    const r2 = await graph.read(vRef);
    await graph.edit(vRef, r2.revision, { location: { lat: 31.2310, lng: 121.4740, crs: 'GCJ-02' } });
    assert.equal(await subs.scanOne(true), true);
    const wakesAfterEnter = await wakeTasks('conv-geo-both');
    assert.equal(wakesAfterEnter.length, 1);
    assert.deepEqual(wakesAfterEnter[0]!.geofenceTransitions, [{ object: vRef, transition: 'enter' }]);
    assert.ok(!JSON.stringify(wakesAfterEnter[0]).includes('31.231'), 'Wake message must not leak raw coordinates');

    // 5. Move inside -> inside -> NO spurious wake!
    const r3 = await graph.read(vRef);
    await graph.edit(vRef, r3.revision, { location: { lat: 31.2305, lng: 121.4735, crs: 'GCJ-02' } });
    assert.equal(await subs.scanOne(true), true);
    assert.equal((await wakeTasks('conv-geo-both')).length, 1);

    // 6. Exit geofence (inside -> outside) -> Wakes with 'exit'!
    const r4 = await graph.read(vRef);
    await graph.edit(vRef, r4.revision, { location: { lat: 31.3500, lng: 121.4737, crs: 'GCJ-02' } });
    assert.equal(await subs.scanOne(true), true);
    const wakesAfterExit = await wakeTasks('conv-geo-both');
    assert.equal(wakesAfterExit.length, 2);
    assert.deepEqual(wakesAfterExit[1]!.geofenceTransitions, [{ object: vRef, transition: 'exit' }]);

    // 7. Re-enter and then DELETE while inside -> 'enter', then 'exit'!
    const r5 = await graph.read(vRef);
    await graph.edit(vRef, r5.revision, { location: { lat: 31.2304, lng: 121.4737, crs: 'GCJ-02' } });
    assert.equal(await subs.scanOne(true), true);
    assert.equal((await wakeTasks('conv-geo-both')).length, 3);
    const r6 = await graph.read(vRef);
    await graph.remove(vRef, r6.revision);
    assert.equal(await subs.scanOne(true), true);
    const wakesAfterDelete = await wakeTasks('conv-geo-both');
    assert.equal(wakesAfterDelete.length, 4);
    assert.deepEqual(wakesAfterDelete[3]!.geofenceTransitions, [{ object: vRef, transition: 'exit' }]);

    // 8. Permission revocation suppresses geofence wakes completely!
    await setGrants(db, principal.owner, [
      { resource: doc.id, permission: 'view_definition' },
    ]);
    await graph.create({ type: 'GeoVehicle', id: 'car-hidden' }, {
      id: 'car-hidden',
      name: 'Hidden Car',
      tier: 'public',
      location: { lat: 31.2304, lng: 121.4737, crs: 'GCJ-02' },
    });
    assert.equal(await subs.scanOne(true), true);
    assert.equal((await wakeTasks('conv-geo-both')).length, 4);

    // 9. Cancel via Ontology Service.
    await services.get('cancel_change_subscription')!.invoke(principal, { id: subBoth.id });
    const afterCancel = await services.get('list_change_subscriptions')!.invoke(principal, {}) as Array<{ id: string }>;
    assert.equal(afterCancel.length, 0);
  } finally {
    await db.close();
  }
});

test('Phase 1 Scaling 09.x: time series aggregation, R-Tree spatial parity, and 09.3 multi-owner storm fairness', async t => {
  const db = await createPhase1Db();
  let kernel: KernelClient | undefined;
  const kernelData = kernelBin ? await mkdtemp(join(tmpdir(), 'eigos-p1-bench-kernel-')) : undefined;
  try {
    const doc = phase1Document();
    const metadata = new Metadata(db, doc.id);
    const capabilities = assembleRuntime(db, [], new Map(), new Map());
    await setGrants(db, principal.owner, [
      { resource: doc.id, permission: 'manage_definition' },
    ]);
    const model = await metadata.publish(doc, capabilities, await Access.load(db, principal));

    const ownerA = principal;
    const ownerB = { ...principal, owner: 'owner-steady-b' };
    const grants = [
      ...businessGrants(model, true),
      { resource: `${doc.id}/timeseries/bench-ts`, permission: 'ingest_source' as const },
    ];
    await setGrants(db, ownerA.owner, grants);
    await setGrants(db, ownerB.owner, grants);
    const accessA = await Access.load(db, ownerA);
    const accessB = await Access.load(db, ownerB);
    const graphA = new Objects(db, model, accessA);
    const graphB = new Objects(db, model, accessB);

    // --- 1. Time-series benchmark (default 10,000 pts in CI; override with EIGOS_BENCH_POINTS=100000 for full scale run) ---
    const pointCount = Math.max(1_000, Number(process.env.EIGOS_BENCH_POINTS ?? 10_000));
    await graphA.create({ type: 'GeoVehicle', id: 'bench-flight' }, {
      id: 'bench-flight',
      name: 'Bench Flight',
      tier: 'telemetry',
      location: { lat: 39.9042, lng: 116.4074, crs: 'GCJ-02' },
      altitudeSeries: { sync: 'bench-ts', seriesId: 'bench-alt', valueKind: 'numeric', unit: 'm' },
    });
    const ts = new TimeSeriesSync(db);
    const baseMs = Date.parse('2026-11-29T00:00:00.000Z');
    for (let offset = 0; offset < pointCount; offset += 5_000) {
      const batch = Math.min(5_000, pointCount - offset);
      const points = Array.from({ length: batch }, (_, i) => ({
        ts: new Date(baseMs + (offset + i) * 1_000).toISOString(),
        value: 1000 + ((offset + i) % 500),
      }));
      await ts.ingest(accessA, model, { sync: 'bench-ts', seriesId: 'bench-alt', points });
    }
    const queryReq = {
      object: { type: 'GeoVehicle', id: 'bench-flight' },
      property: 'altitudeSeries',
      limit: Math.max(50_000, pointCount),
      window: { kind: 'tumbling' as const, sizeMs: 60_000, aggregate: 'avg' as const },
    };
    const pgStart = performance.now();
    const pgRes = await ts.read(accessA, model, { ...queryReq, limit: Math.min(50_000, pointCount) });
    const pgMs = Math.round((performance.now() - pgStart) * 10) / 10;

    let dfMs: number | null = null;
    if (kernelBin) {
      kernel = await KernelClient.start(kernelBin, { EIGOS_KERNEL_DATA: kernelData! });
      await kernel.load(db, model, process.env.EIGOS_TEST_DATABASE_URL!);
      const dfStart = performance.now();
      const dfRes = await db.withOwner(ownerA.owner, () =>
        ts.read(accessA, model, { ...queryReq, limit: Math.min(50_000, pointCount) }, kernel),
      );
      dfMs = Math.round((performance.now() - dfStart) * 10) / 10;
      assert.equal(dfRes.engine, 'datafusion');
      assert.equal(dfRes.buckets!.length, pgRes.buckets!.length);
      for (let i = 0; i < dfRes.buckets!.length; i++) {
        assert.equal(dfRes.buckets![i]!.count, pgRes.buckets![i]!.count);
        assert.ok(Math.abs((dfRes.buckets![i]!.value ?? 0) - (pgRes.buckets![i]!.value ?? 0)) < 1e-6);
      }
    }

    // --- 2. R-Tree spatial parity & latency benchmark (500 vehicles in CI; configurable via EIGOS_BENCH_PLACES) ---
    const placeCount = Math.max(200, Number(process.env.EIGOS_BENCH_PLACES ?? 500));
    const cols = Math.ceil(Math.sqrt(placeCount));
    const half = cols / 2;
    const bulkRows = Array.from({ length: placeCount }, (_, i) => {
      const id = `p-${String(i).padStart(5, '0')}`;
      return {
        ref: { type: 'GeoVehicle', id },
        properties: {
          id,
          name: `Place ${i}`,
          tier: 'public',
          // Grid centered directly on Shanghai (31.2304, 121.4737), ~110m spacing.
          location: {
            lat: 31.2304 + ((i % cols) - half) * 0.001,
            lng: 121.4737 + (Math.floor(i / cols) - half) * 0.001,
            crs: 'GCJ-02',
          },
        },
      };
    });
    await graphA.ingestBatch(bulkRows, 'bench-spatial', new Date().toISOString());
    const spatialQuery = {
      type: 'GeoVehicle',
      where: {},
      filter: {
        property: 'location',
        op: 'withinDistanceMeters' as const,
        crs: 'GCJ-02' as const,
        lat: 31.2304,
        lng: 121.4737,
        meters: 1_500,
      },
      limit: 100,
    };
    const spPgStart = performance.now();
    const spPg = await graphA.query(spatialQuery);
    const spPgMs = Math.round((performance.now() - spPgStart) * 10) / 10;
    assert.ok(spPg.items.length > 0);

    let spKernelMs: number | null = null;
    if (kernel) {
      await kernel.load(db, model, process.env.EIGOS_TEST_DATABASE_URL!);
      const spKStart = performance.now();
      const spK = await queryWithKernel(kernel, model, accessA, graphA, { query: spatialQuery, offset: 0 });
      spKernelMs = Math.round((performance.now() - spKStart) * 10) / 10;
      assert.ok(spK, 'Expected spatial query to execute in Rust DataFusion R-Tree kernel');
      assert.deepEqual(
        spK.items.map(i => i.ref.id).sort(),
        spPg.items.map(i => i.ref.id).sort(),
      );
    }

    // --- 3. 09.3 Event-storm burst coalescing & cross-owner Round-Robin fairness ---
    const tasks = new Tasks(db, metadata);
    const subs = new ChangeSubscriptions(db, tasks, undefined, metadata);
    const subA = await subs.subscribe(accessA, model, {
      requestId: 'storm-a',
      conversationId: 'conv-storm-a',
      types: ['GeoVehicle'],
    });
    const subB = await subs.subscribe(accessB, model, {
      requestId: 'storm-b',
      conversationId: 'conv-storm-b',
      types: ['GeoVehicle'],
    });

    // Burst 150 commits on Owner A, 1 commit on Owner B.
    const burstCount = Math.max(50, Number(process.env.EIGOS_BENCH_BURST ?? 150));
    const targetRef = { type: 'GeoVehicle', id: 'storm-target' };
    await graphA.create(targetRef, {
      id: 'storm-target',
      name: 'Storm 0',
      tier: 'public',
      location: { lat: 31.23, lng: 121.47, crs: 'GCJ-02' },
    });
    let rev = 1;
    for (let i = 1; i < burstCount; i++) {
      await graphA.edit(targetRef, rev++, { name: `Storm ${i}` });
    }
    await graphB.create({ type: 'GeoVehicle', id: 'steady-1' }, {
      id: 'steady-1',
      name: 'Steady B',
      tier: 'public',
      location: { lat: 31.23, lng: 121.47, crs: 'GCJ-02' },
    });

    const lagBeforeA = await consumerLag(db, ownerA.owner);
    const lagEntryA = lagBeforeA.consumers.find(c => c.id === subA.id)!;
    assert.equal(lagEntryA.lagCommits, burstCount);

    // Two scanOne(true) ticks MUST service BOTH Owner A (coalesced!) and Owner B (Round-Robin fairness, zero starvation!).
    assert.equal(await subs.scanOne(true), true);
    assert.equal(await subs.scanOne(true), true);

    const tasksA = (await db.query(`SELECT id FROM ${db.schema}.tasks WHERE owner=$1 AND conversation_id='conv-storm-a'`, [ownerA.owner])).rows;
    const tasksB = (await db.query(`SELECT id FROM ${db.schema}.tasks WHERE owner=$1 AND conversation_id='conv-storm-b'`, [ownerB.owner])).rows;
    assert.equal(tasksA.length, 1, 'Owner A burst must coalesce into 1 wake task');
    assert.equal(tasksB.length, 1, 'Owner B must be serviced immediately via Round-Robin without starvation');

    const lagAfterA = await consumerLag(db, ownerA.owner);
    const lagAfterB = await consumerLag(db, ownerB.owner);
    assert.equal(lagAfterA.consumers.find(c => c.id === subA.id)!.lagCommits, 0);
    assert.equal(lagAfterB.consumers.find(c => c.id === subB.id)!.lagCommits, 0);

    t.diagnostic(JSON.stringify({
      benchmark: '09.x-dynamic-perception-phase1',
      timeSeries: { points: pointCount, postgresMs: pgMs, datafusionMs: dfMs, buckets: pgRes.buckets!.length },
      spatial: { places: placeCount, matched: spPg.items.length, postgresMs: spPgMs, rtreeKernelMs: spKernelMs },
      eventStorm: { burstCommitsOwnerA: burstCount, coalescedWakesA: tasksA.length, ownerBServicedIn2Scans: tasksB.length === 1 },
    }));
  } finally {
    await kernel?.stop();
    if (kernelData) await rm(kernelData, { recursive: true, force: true });
    await db.close();
  }
});
