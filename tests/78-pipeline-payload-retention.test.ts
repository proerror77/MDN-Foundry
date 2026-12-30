import assert from 'node:assert/strict';
import { createHash, generateKeyPairSync, randomUUID, sign } from 'node:crypto';
import { linkSync, readFileSync, readdirSync, copyFileSync, existsSync, mkdirSync, mkdtempSync, rmSync, statSync, utimesSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { test, type TestContext } from 'node:test';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { PermissionDenied } from '../packages/core/identity.js';
import { jcsCanonicalJson } from '../packages/core/canonical-json.js';
import { DataHealthEngine, DataHealthScheduler } from '../packages/runtime/data-health.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { Database } from '../packages/runtime/database.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { DeliveryArtifactRetention } from '../packages/runtime/log-retention.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { PipelineSyncScheduler } from '../packages/runtime/pipeline-sync.js';
import { Lineage, Pipelines } from '../packages/runtime/pipelines.js';
import { pruneDeliveryArtifacts, SnapshotPayloadRetention } from '../packages/runtime/snapshot-retention.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import { fixture } from './platform-fixture.js';

const DAY = 86_400_000;

const ontology: OntologyDocument = {
  id: 'PayloadRetentionLab',
  version: '1',
  objectTypes: [
    {
      apiName: 'Shipment',
      displayName: 'Shipment',
      description: 'Payload retention test shipment',
      primaryKey: 'id',
      titleProperty: 'code',
      properties: {
        id: { description: 'Shipment ID', schema: { type: 'string', minLength: 1 }, required: true },
        code: { description: 'Shipment code', schema: { type: 'string', minLength: 1 }, required: true },
        etaHours: { description: 'ETA hours', schema: { type: 'number' }, required: true },
      },
      interfaces: {},
    },
  ],
  interfaceTypes: [],
  linkTypes: [],
  functionTypes: [
    {
      apiName: 'ReadShipmentFeed',
      description: 'Source reader for shipments',
      parameters: { type: 'object' },
      returns: { type: 'object' },
      source: 'FreightFeed',
    },
  ],
  dataSources: [
    {
      apiName: 'ShipmentFeed',
      objectType: 'Shipment',
      function: 'ReadShipmentFeed',
      properties: { id: 'id', code: 'code', etaHours: 'etaHours' },
    },
  ],
  actionTypes: [],
};

const bindings = {
  describe: () => ({
    functions: { ReadShipmentFeed: 'ReadShipmentFeed:v1' },
    sources: { FreightFeed: 'FreightFeed:v1' },
  }),
};

async function lab(t: TestContext) {
  const f = await fixture();
  t.after(f.close);
  const workDir = mkdtempSync(join(tmpdir(), 'foundry-payload-retention-'));
  const inputDir = join(workDir, 'inputs');
  const snapshotDir = join(workDir, 'snapshots');
  mkdirSync(inputDir, { recursive: true });
  mkdirSync(snapshotDir, { recursive: true });
  t.after(() => rmSync(workDir, { recursive: true, force: true }));

  await setGrants(f.db, 'publisher', [
    { resource: 'PlatformFixture', permission: 'manage_definition' },
    { resource: ontology.id, permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, ontology.id);
  const model = await metadata.publish(ontology, bindings, f.publisher);
  const owner = 'payload-owner';
  await setGrants(f.db, owner, [
    ...businessGrants(model),
    { resource: ontology.id, permission: 'view_definition' },
    { resource: ontology.id, permission: 'edit_definition' },
    { resource: ontology.id, permission: 'manage_definition' },
    { resource: resource(ontology.id, 'datasource', 'ShipmentFeed'), permission: 'ingest_source' },
  ]);
  const access = await Access.load(f.db, { owner, scopes: ['ontology:read', 'ontology:write'] });
  const options = { allowedInputRoots: [inputDir], snapshotStorageRoot: snapshotDir };
  const connections = new DataConnections(f.db, options);
  const snapshots = new InputSnapshots(f.db, options);
  const pipelines = new Pipelines(f.db, options);
  const write = (name: string, body: string) => writeFileSync(join(inputDir, name), body, 'utf8');
  // A connection's file must exist when it is registered.
  const connect = async (name: string, body: string) => {
    write(`${name}.csv`, body);
    await connections.register(access, model, { name, kind: 'file_csv', datasource: 'ShipmentFeed', config: { path: `${name}.csv` } });
    return pipelines.register(access, model, {
      name: `pipe-${name}`,
      version: '1.0.0',
      targetDatasource: 'ShipmentFeed',
      definition: {
        primaryInput: 'raw',
        inputs: [{ alias: 'raw', connectionName: name }],
        steps: [{ id: 'parse', kind: 'normalize', rules: [{ field: 'etaHours', parseNumber: true }] }],
        expectations: [{ name: 'eta-not-null', kind: 'not_null', field: 'etaHours', onFailure: 'quarantine_row' }],
      },
    });
  };
  const capture = (connectionName: string, observedAt: string) => snapshots.capture(access, model, { connectionName, observedAt });
  return { f, metadata, model, owner, access, options, snapshots, pipelines, snapshotDir, inputDir, write, connect, capture };
}

test('expired observations cannot republish or read bytes shared by fresh observations or another owner', async t => {
  const { f, model, access, options, snapshots, snapshotDir, connect, write, capture } = await lab(t);
  const body = 'id,code,etaHours\na1,A-1,1\n';
  const observedAt = '2026-01-01T00:00:00Z';
  await connect('replay', body);
  const original = await capture('replay', observedAt);
  write('replay.csv', 'id,code,etaHours\na1,A-1,2\n');
  await capture('replay', '2026-01-02T00:00:00Z');
  const retention = new SnapshotPayloadRetention(f.db, snapshotDir);
  const prune = (days: number) => retention.prune({ days: 1, now: new Date(Date.now() + days * DAY) });
  assert.equal((await prune(7)).expired.snapshots, 1);
  assert.ok(!existsSync(original.storageUri));
  write('replay.csv', body);

  const other = 'second-owner';
  await setGrants(f.db, other, [
    ...businessGrants(model),
    { resource: ontology.id, permission: 'manage_definition' },
    { resource: resource(ontology.id, 'datasource', 'ShipmentFeed'), permission: 'ingest_source' },
  ]);
  const peer = await Access.load(f.db, { owner: other, scopes: ['ontology:read', 'ontology:write'] });
  await new DataConnections(f.db, options).register(peer, model, {
    name: 'replay', kind: 'file_csv', datasource: 'ShipmentFeed', config: { path: 'replay.csv' },
  });
  const rejectReplay = () => assert.rejects(capture('replay', observedAt), /payload expired.*new observedAt/);
  const [foreign] = await Promise.all([
    snapshots.capture(peer, model, { connectionName: 'replay', observedAt }),
    rejectReplay(), rejectReplay(),
  ]);
  assert.equal(foreign.snapshotDigest, original.snapshotDigest);
  assert.notEqual(foreign.storageUri, original.storageUri);
  await prune(14);
  assert.ok(!existsSync(original.storageUri));
  assert.equal((await snapshots.get(access, model, original.id)).id, original.id);
  const active = await f.db.query(
    `SELECT id FROM ${f.db.schema}.input_snapshots WHERE storage_uri=$1 AND payload_expired_at IS NULL`,
    [original.storageUri],
  );
  assert.equal(active.rowCount, 0);
  assert.equal((await snapshots.readAllRows(peer, model, foreign.id)).rows.length, 1);
  await assert.rejects(snapshots.readAllRows(access, model, foreign.id), /not found/);
  const preview = () => snapshots.previewRows(access, model, { snapshotId: original.id, limit: 1 });
  await assert.rejects(preview(), /payload expired under snapshot retention/);

  const freshAt = '2026-01-03T00:00:00Z';
  const [fresh, duplicate] = await Promise.all([
    capture('replay', freshAt), capture('replay', freshAt), rejectReplay(), prune(14),
  ]);
  assert.notEqual(fresh.id, original.id);
  assert.equal(fresh.storageUri, original.storageUri);
  assert.equal(fresh.id, duplicate.id);
  assert.notEqual(fresh.duplicate, duplicate.duplicate);
  const old = new Date('2020-01-01T00:00:00Z');
  utimesSync(fresh.storageUri, old, old);
  await rejectReplay();
  assert.equal(statSync(fresh.storageUri).mtimeMs, old.getTime(), 'rejected replay must not extend retention');
  await prune(14);
  assert.equal((await snapshots.readAllRows(access, model, fresh.id)).rows.length, 1);
  await assert.rejects(preview(), /payload expired under snapshot retention/);
  await assert.rejects(snapshots.readAllRows(access, model, original.id), /payload expired under snapshot retention/);
});

test('snapshot payload retention removes expired payload files and keeps the snapshot records', async t => {
  const { f, model, owner, access, snapshots, pipelines, snapshotDir, inputDir, write, connect, capture } = await lab(t);
  const s = f.db.schema;

  // conn-a: a payload only an old snapshot uses (v1), and one the latest snapshot shares (v2).
  await connect('conn-a', 'id,code,etaHours\na1,A-1,1\n');
  const a1 = await capture('conn-a', '2026-01-01T00:00:00Z');
  write('conn-a.csv', 'id,code,etaHours\na1,A-1,2\n');
  const a2 = await capture('conn-a', '2026-01-02T00:00:00Z');
  // A capture that reuses a payload refreshes its mtime, so retention sees it in use.
  utimesSync(a2.storageUri, new Date('2020-01-01T00:00:00Z'), new Date('2020-01-01T00:00:00Z'));
  const a3 = await capture('conn-a', '2026-01-03T00:00:00Z');
  assert.equal(a3.storageUri, a2.storageUri);
  assert.ok(statSync(a3.storageUri).mtimeMs > Date.now() - 60_000, 'reusing a payload refreshes its mtime');

  // conn-b: an old snapshot read by a build with an open quarantined row stays.
  const pipeB = await connect('conn-b', 'id,code,etaHours\nb1,B-1,\n');
  const b1 = await capture('conn-b', '2026-01-01T00:00:00Z');
  const quarantinedBuild = await pipelines.run(access, model, { pipelineId: pipeB.id, inputSnapshots: { raw: b1.id }, mode: 'full' });
  assert.equal((await pipelines.listQuarantined(access, model, quarantinedBuild.id)).length, 1);
  write('conn-b.csv', 'id,code,etaHours\nb1,B-1,5\n');
  await capture('conn-b', '2026-01-02T00:00:00Z');

  // conn-c: an old payload a capture touched within the window stays.
  await connect('conn-c', 'id,code,etaHours\nc1,C-1,1\n');
  const c1 = await capture('conn-c', '2026-01-01T00:00:00Z');
  write('conn-c.csv', 'id,code,etaHours\nc1,C-1,2\n');
  await capture('conn-c', '2026-01-02T00:00:00Z');

  // conn-d: a record whose payload lies outside the snapshot root is never touched.
  await connect('conn-d', 'id,code,etaHours\nd1,D-1,1\n');
  const d1 = await capture('conn-d', '2026-01-01T00:00:00Z');
  write('conn-d.csv', 'id,code,etaHours\nd1,D-1,2\n');
  await capture('conn-d', '2026-01-02T00:00:00Z');
  const outside = join(inputDir, 'outside-copy.csv');
  copyFileSync(d1.storageUri, outside);
  await f.db.query(`UPDATE ${s}.input_snapshots SET storage_uri=$2 WHERE id=$1`, [d1.id, outside]);

  const now = new Date(Date.now() + 30 * DAY);
  utimesSync(c1.storageUri, new Date(now.getTime() - DAY), new Date(now.getTime() - DAY));

  // Leftovers of interrupted writes: only matching names older than a day go.
  const ownerDir = dirname(a1.storageUri);
  assert.equal(ownerDir, join(snapshotDir, createHash('sha256').update(owner).digest('hex').slice(0, 24)));
  const staleTemp = join(ownerDir, `.${'0'.repeat(64)}.csv.${randomUUID()}.tmp`);
  const freshTemp = join(ownerDir, `.${'1'.repeat(64)}.csv.${randomUUID()}.expiring`);
  const foreign = join(ownerDir, '.notes.tmp');
  for (const path of [staleTemp, freshTemp, foreign]) writeFileSync(path, 'x');
  utimesSync(staleTemp, new Date(now.getTime() - 2 * DAY), new Date(now.getTime() - 2 * DAY));
  utimesSync(freshTemp, new Date(now.getTime() - 3_600_000), new Date(now.getTime() - 3_600_000));
  utimesSync(foreign, new Date(now.getTime() - 9 * DAY), new Date(now.getTime() - 9 * DAY));

  const retention = new SnapshotPayloadRetention(f.db, snapshotDir);
  const preview = await retention.prune({ days: 7, now, dryRun: true });
  assert.deepEqual(
    { expired: { ...preview.expired, bytes: preview.expired.bytes > 0 }, reused: preview.reused, outsideRoot: preview.outsideRoot, temporaryFiles: preview.temporaryFiles },
    { expired: { payloads: 1, bytes: true, snapshots: 1 }, reused: 1, outsideRoot: 1, temporaryFiles: 1 },
  );
  assert.ok(existsSync(a1.storageUri) && existsSync(staleTemp), 'a dry run changes nothing');

  const pruned = await retention.prune({ days: 7, now });
  assert.deepEqual(pruned.expired, preview.expired);
  assert.equal(pruned.reused, 1);
  assert.equal(pruned.outsideRoot, 1);
  assert.equal(pruned.temporaryFiles, 1);

  assert.equal(existsSync(a1.storageUri), false, 'the payload only an old snapshot used is gone');
  assert.ok(existsSync(a2.storageUri), 'the payload the latest snapshot shares stays');
  assert.ok(existsSync(b1.storageUri), 'a payload a quarantine replay may need stays');
  assert.ok(existsSync(c1.storageUri), 'a payload reused within the window stays');
  assert.ok(existsSync(outside), 'a payload outside the snapshot root is never touched');
  assert.deepEqual([existsSync(staleTemp), existsSync(freshTemp), existsSync(foreign)], [false, true, true]);

  const marked = await f.db.query<{ id: string; payload_expired_at: Date | null }>(
    `SELECT id, payload_expired_at FROM ${s}.input_snapshots WHERE id = ANY($1::uuid[]) ORDER BY observed_at, id`,
    [[a1.id, a2.id, a3.id, b1.id, c1.id, d1.id]],
  );
  assert.equal(marked.rowCount, 6, 'snapshot records are kept');
  assert.deepEqual(marked.rows.filter(row => row.payload_expired_at).map(row => row.id), [a1.id]);
  await assert.rejects(snapshots.readAllRows(access, model, a1.id), /payload expired under snapshot retention/);
  assert.equal((await snapshots.readAllRows(access, model, a3.id)).rows.length, 1);
  assert.equal((await snapshots.readAllRows(access, model, b1.id)).rows.length, 1);

  const again = await retention.prune({ days: 7, now });
  assert.deepEqual(again.expired, { payloads: 0, bytes: 0, snapshots: 0 });

  // Capturing the same content again writes the payload back.
  write('conn-a.csv', 'id,code,etaHours\na1,A-1,1\n');
  const a4 = await capture('conn-a', '2026-01-04T00:00:00Z');
  assert.equal(a4.storageUri, a1.storageUri);
  assert.equal((await snapshots.readAllRows(access, model, a4.id)).rows.length, 1);
});

test('delivery retention keeps each object\'s latest lineage and sheds the rest of its build', async t => {
  const { f, model, access, pipelines, write, connect, capture } = await lab(t);
  const s = f.db.schema;
  const pipe = await connect('conn-l', 'id,code,etaHours\n');
  const run = async (body: string, observedAt: string) => {
    write('conn-l.csv', body);
    const snap = await capture('conn-l', observedAt);
    return pipelines.run(access, model, { pipelineId: pipe.id, inputSnapshots: { raw: snap.id }, mode: 'full' });
  };
  // l3 leaves the source after the first build, so that build holds its latest lineage.
  const first = await run('id,code,etaHours\nl1,L-1,1\nl2,L-2,2\nl3,L-3,3\n', '2026-01-01T00:00:00Z');
  const second = await run('id,code,etaHours\nl1,L-1,1\nl2,L-2,2\n', '2026-01-02T00:00:00Z');
  const third = await run('id,code,etaHours\nl1,L-1,1\nl2,L-2,4\n', '2026-01-03T00:00:00Z');
  const count = async (table: string, buildId: string) =>
    Number((await f.db.query(`SELECT count(*) AS n FROM ${s}.${table} WHERE build_id=$1`, [buildId])).rows[0]!.n);
  assert.deepEqual([await count('pipeline_row_outcomes', first.id), await count('pipeline_row_outcomes', second.id)], [3, 2]);
  const secondEdges = await count('lineage_edges', second.id);
  const firstEdges = await count('lineage_edges', first.id);
  assert.ok(secondEdges > 0 && firstEdges > 0);

  const retention = new DeliveryArtifactRetention(f.db);
  const now = new Date(Date.now() + 60 * DAY);
  const withoutObjects = await retention.prune({ days: 30, now, dryRun: true });
  assert.equal(withoutObjects.deleted.pipelineBuilds, 2, 'without the option both older builds go');
  assert.equal(withoutObjects.objectLineage, undefined);

  const preview = await retention.prune({ days: 30, now, dryRun: true, preserveLatestObjectOutcomes: true });
  assert.deepEqual(preview.objectLineage, { retainedBuilds: 1, supersededOutcomes: 2 });
  assert.deepEqual(preview.deleted, {
    pipelineRowOutcomes: 4,
    quarantinedRows: 0,
    lineageEdges: secondEdges,
    pipelineBuilds: 1,
    candidateBundleEvaluations: 0,
  });
  assert.equal(await count('pipeline_row_outcomes', first.id), 3, 'a dry run changes nothing');

  const pruned = await retention.prune({ days: 30, now, preserveLatestObjectOutcomes: true });
  assert.deepEqual(pruned.deleted, preview.deleted);
  assert.deepEqual(pruned.objectLineage, preview.objectLineage);
  const builds = (await f.db.query(`SELECT id FROM ${s}.pipeline_builds WHERE id = ANY($1::uuid[])`, [[first.id, second.id, third.id]]))
    .rows.map(row => row.id).sort();
  assert.deepEqual(builds, [first.id, third.id].sort());
  const firstOutcomes = await f.db.query(`SELECT object_id FROM ${s}.pipeline_row_outcomes WHERE build_id=$1`, [first.id]);
  assert.deepEqual(firstOutcomes.rows.map(row => row.object_id), ['l3']);
  assert.equal(await count('lineage_edges', first.id), firstEdges);
  assert.equal(await count('pipeline_row_outcomes', third.id), 2);

  const lineage = new Lineage(f.db);
  const l3 = await lineage.traceObject(access, model, { type: 'Shipment', id: 'l3' });
  assert.deepEqual(l3.records.map(record => record.buildId), [first.id]);
  assert.ok(l3.edges.length > 0, 'the field lineage of the kept build stays');
  const l1 = await lineage.traceObject(access, model, { type: 'Shipment', id: 'l1' });
  assert.deepEqual(l1.records.map(record => record.buildId), [third.id]);

  const again = await retention.prune({ days: 30, now, preserveLatestObjectOutcomes: true });
  assert.deepEqual(again.objectLineage, { retainedBuilds: 1, supersededOutcomes: 0 });
  assert.equal(again.deleted.pipelineBuilds, 0);

  // The maintenance command runs both retentions with the agreed defaults.
  const both = await pruneDeliveryArtifacts(f.db, undefined, { days: 30, payloadDays: 7, now, dryRun: true });
  assert.equal(both.payloads, null, 'without a snapshot root payloads are left alone');
  assert.deepEqual(both.artifacts.objectLineage, { retainedBuilds: 1, supersededOutcomes: 0 });
});

test('a sync schedule that skips unchanged inputs runs no build until the inputs change', async t => {
  const { f, metadata, model, access, options, write, connect } = await lab(t);
  const s = f.db.schema;
  const pipe = await connect('conn-s', 'id,code,etaHours\ns1,S-1,1\n');
  const scheduler = new PipelineSyncScheduler(f.db, options);
  const configured = await scheduler.configure(access, model, {
    pipelineId: pipe.id, intervalSeconds: 60, mode: 'full', startImmediately: true, skipUnchanged: true,
  });
  assert.equal(configured.skipUnchanged, true);

  // Whole seconds: schedule times round-trip through the database without milliseconds.
  let now = new Date(Math.ceil((Date.now() + 1000) / 1000) * 1000);
  const tick = async () => {
    now = new Date(now.getTime() + 61_000);
    return scheduler.tickOne(metadata, now);
  };
  const builds = async () => Number((await f.db.query(
    `SELECT count(*) AS n FROM ${s}.pipeline_builds WHERE pipeline_id=$1`, [pipe.id])).rows[0]!.n);

  const first = await tick();
  assert.equal(first?.ok, true);
  assert.equal(first?.skipped, undefined);
  assert.equal(await builds(), 1);

  const skipped = await tick();
  assert.deepEqual({ ok: skipped?.ok, skipped: skipped?.skipped, build: skipped?.build }, { ok: true, skipped: true, build: undefined });
  assert.equal(await builds(), 1);
  const [schedule] = await scheduler.list(access, model);
  assert.equal(schedule!.lastBuildId, first!.build!.id, 'the last build stays the one that consumed these inputs');
  assert.equal(schedule!.consecutiveFailures, 0);
  assert.equal(schedule!.lastRunAt, now.toISOString());
  assert.equal(schedule!.nextRunAt, new Date(now.getTime() + 60_000).toISOString());

  write('conn-s.csv', 'id,code,etaHours\ns1,S-1,2\n');
  const changed = await tick();
  assert.equal(changed?.skipped, undefined);
  assert.equal(await builds(), 2);

  // Reconfiguring without the option keeps it; turning it off builds every time again.
  const kept = await scheduler.configure(access, model, { pipelineId: pipe.id, intervalSeconds: 60, mode: 'full', startImmediately: true });
  assert.equal(kept.skipUnchanged, true);
  assert.equal((await tick())?.skipped, true);
  await scheduler.configure(access, model, { pipelineId: pipe.id, intervalSeconds: 60, mode: 'full', startImmediately: true, skipUnchanged: false });
  assert.equal((await tick())?.skipped, undefined);
  assert.equal(await builds(), 3);

  // A failed last build is never treated as having consumed the inputs.
  await scheduler.configure(access, model, { pipelineId: pipe.id, intervalSeconds: 60, mode: 'full', startImmediately: true, skipUnchanged: true });
  const [latest] = await scheduler.list(access, model);
  await f.db.query(`UPDATE ${s}.pipeline_builds SET state='failed' WHERE id=$1`, [latest!.lastBuildId]);
  assert.equal((await tick())?.skipped, undefined);
  assert.equal(await builds(), 4);
});

test('an online upgrade adds the payload retention and unchanged-sync columns to an older database', async t => {
  const f = await fixture();
  t.after(f.close);
  const s = f.db.schema;
  // Match a 0.16 database from before payload retention.
  await f.db.query(`ALTER TABLE ${s}.input_snapshots DROP COLUMN payload_expired_at`);
  await f.db.query(`ALTER TABLE ${s}.pipeline_sync_schedules DROP COLUMN skip_unchanged`);
  await f.db.query(`ALTER TABLE ${s}.pipeline_sync_schedules DROP COLUMN input_verification`);
  const upgraded = await upgradePublicationStorage(f.db, { mode: 'online', lockTimeoutMs: 250, maxLockAttempts: 2 });
  assert.equal(upgraded.mode, 'online');
  await f.db.query(`SELECT input_verification FROM ${s}.pipeline_sync_schedules LIMIT 0`);
  await f.db.query(`SELECT payload_expired_at FROM ${s}.input_snapshots LIMIT 0`);
  const { rows: [column] } = await f.db.query<{ is_nullable: string; column_default: string }>(
    `SELECT is_nullable, column_default FROM information_schema.columns
     WHERE table_schema = trim(both '"' from $1) AND table_name = 'pipeline_sync_schedules'
       AND column_name = 'skip_unchanged'`,
    [s],
  );
  assert.deepEqual(column, { is_nullable: 'NO', column_default: 'false' });
});

test('rollback and restarted retention reconcile pending payloads without deleting shared snapshots', async t => {
  const { f, model, access, snapshots, connect, snapshotDir, write, capture } = await lab(t);
  const body = 'id,code,etaHours\ns1,S-1,1\n';
  await connect('shared', body);
  const input = { connectionName: 'shared', observedAt: '2026-01-01T00:00:00Z' };
  const files = () => readdirSync(snapshotDir, { recursive: true, withFileTypes: true }).filter(e => e.isFile());
  // Fail at COMMIT, after publication, so the real rollback cleanup runs.
  await f.db.query(`CREATE FUNCTION ${f.db.schema}.abort_capture() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN RAISE EXCEPTION 'rollback capture'; END $$;
    CREATE CONSTRAINT TRIGGER abort_capture AFTER INSERT ON ${f.db.schema}.input_snapshots
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ${f.db.schema}.abort_capture()`);
  await assert.rejects(snapshots.capture(access, model, input), /rollback capture/);
  assert.equal(files().length, 0);
  await f.db.query(`DROP TRIGGER abort_capture ON ${f.db.schema}.input_snapshots`);

  // A second capture of the same digest must survive rollback of the first.
  let concurrent!: ReturnType<typeof capture>;
  let firstPath = '';
  await assert.rejects(f.db.transaction(async tx => {
    firstPath = (await snapshots.capture(access, model, input, tx)).storageUri;
    concurrent = capture('shared', '2026-01-02T00:00:00Z');
    const deadline = Date.now() + 1500;
    while (true) {
      const waiting = await f.db.query(
        `SELECT 1 FROM pg_locks WHERE locktype='advisory' AND NOT granted
         AND pg_backend_pid() = ANY(pg_blocking_pids(pid))`, [], tx,
      );
      if (waiting.rowCount) break;
      assert.ok(Date.now() < deadline, 'second capture must wait for the first path lock');
      await new Promise(resolve => setTimeout(resolve, 10));
    }
    throw new Error('simulate interrupted caller');
  }), /interrupted caller/);
  const valid = await concurrent;
  assert.equal(valid.storageUri, firstPath);
  assert.equal(readFileSync(firstPath, 'utf8'), body);
  // A duplicate reference hitting an existing payload must not claim its inode.
  await assert.rejects(f.db.transaction(async tx => {
    await snapshots.capture(access, model, input, tx);
    throw new Error('rollback duplicate');
  }), /rollback duplicate/);

  write('shared.csv', 'id,code,etaHours\ns2,ORPHAN,3\n');
  let orphan = '';
  await assert.rejects(f.db.transaction(async tx => {
    orphan = (await snapshots.capture(access, model, input, tx)).storageUri;
    throw new Error('interrupted before commit');
  }), /interrupted before commit/);
  assert.ok(existsSync(orphan));
  // Simulate a crash after commit but before unlinking the recovery name.
  const dir = dirname(firstPath);
  const committedLink = join(dir, `.${valid.snapshotDigest}.csv.${randomUUID()}.pending`);
  linkSync(firstPath, committedLink);
  const restarted = new Database(process.env.EIGOS_TEST_DATABASE_URL!, f.schema);
  try {
    const retention = new SnapshotPayloadRetention(restarted, snapshotDir);
    const preview = await retention.prune({ days: 1, dryRun: true });
    assert.equal(preview.temporaryFiles, 3);
    assert.ok(existsSync(orphan) && existsSync(committedLink));
    assert.equal((await retention.prune({ days: 1 })).temporaryFiles, 3);
    assert.equal(existsSync(orphan), false);
    assert.equal(files().length, 1);
    assert.equal(readFileSync(valid.storageUri, 'utf8'), body);
    assert.equal((await retention.prune({ days: 1 })).temporaryFiles, 0);
  } finally {
    await restarted.close();
  }
});

test('signed complete acquisitions can prove unchanged CSV freshness without rewriting builds', async t => {
  const { f, metadata, model, access, options, owner, connect, inputDir } = await lab(t);
  const s = f.db.schema;
  const csv = 'id,code,etaHours\ns1,S-1,1\n';
  const pipe = await connect('verified', csv);
  const scheduler = new PipelineSyncScheduler(f.db, options);
  const schedule = await scheduler.configure(access, model, {
    pipelineId: pipe.id, intervalSeconds: 60, mode: 'incremental', startImmediately: true, skipUnchanged: true,
  });
  const health = new DataHealthEngine(f.db);
  const check = await health.registerCheck(access, model, {
    name: 'verified-freshness', kind: 'freshness', target: { kind: 'pipeline', pipelineId: pipe.id },
    config: { maxStalenessSeconds: 60, warningStalenessSeconds: 30 },
  });
  let now = new Date(Date.now() + 1000);
  const evaluate = () => health.evaluateCheck(access, model, { checkId: check.id }, { now });
  const first = await scheduler.tickOne(metadata, now);
  assert.equal(first?.build?.state, 'succeeded');
  const indexing = new Indexing(f.db, metadata);
  await indexing.runOne();
  const { publicKey, privateKey } = generateKeyPairSync('ed25519');
  const env = { FOUNDRY_PIPELINE_RECEIPT_DIR: inputDir,
    FOUNDRY_PIPELINE_RECEIPT_PUBLIC_KEY: publicKey.export({ type: 'spki', format: 'pem' }).toString() };
  for (const [key, value] of Object.entries(env)) {
    const previous = process.env[key];
    process.env[key] = value;
    t.after(() => { if (previous === undefined) delete process.env[key]; else process.env[key] = previous; });
  }
  const connection = await new DataConnections(f.db, options).get(access, model, 'verified');
  const receiptFile = join(inputDir, schedule.id + '.json');
  const acquisition = {
    connectionId: connection.id, contentSha256: createHash('sha256').update(csv).digest('hex'),
    rows: 1, collectedAt: new Date(now.getTime() + 60_000).toISOString(), complete: true,
  };
  const payload = {
    version: 1, owner, ontology: model.document.id, release: model.release, pipelineId: pipe.id,
    definitionDigest: pipe.definitionDigest, scheduleId: schedule.id, actor: owner, inputs: [acquisition],
  };
  function attest(data: unknown, key = privateKey) {
    const signature = sign(null, Buffer.from(jcsCanonicalJson(data)), key).toString('base64');
    writeFileSync(receiptFile, JSON.stringify({ payload: data, signature }));
  }
  const tick = async () => {
    now = new Date(now.getTime() + 61_000);
    const result = await scheduler.tickOne(metadata, now);
    assert.equal(result?.skipped, true);
    return evaluate();
  };
  attest(payload);
  const fresh = await tick();
  assert.equal(fresh.status, 'healthy', JSON.stringify(fresh));
  assert.equal(fresh.details.upstreamCollectedAt, acquisition.collectedAt);
  assert.equal(fresh.details.inputVerifiedAt, now.toISOString());
  assert.equal(fresh.details.latestSucceededBuildId, first!.build!.id);
  assert.ok(Date.parse(String(fresh.details.lastSuccessAt)) < Date.parse(acquisition.collectedAt));
  assert.equal(fresh.measuredValue, 1);
  // The previous signed skip is recent; a successor can briefly make only the old build time visible.
  const scheduled = new DataHealthScheduler(f.db, { engine: health });
  const race = await health.registerCheck(access, model, {
    name: 'scheduled-freshness-race', kind: 'freshness', target: { kind: 'pipeline', pipelineId: pipe.id },
    evalIntervalSeconds: 10, config: { maxStalenessSeconds: 300, warningStalenessSeconds: 45 },
  });
  const at = (seconds: number) => new Date(now.getTime() + seconds * 1000);
  await f.db.query(`UPDATE ${s}.data_health_check_dispatch SET next_run_at=$2 WHERE check_id=$1`, [check.id, at(60)]);
  const sibling = await health.registerCheck(access, model, {
    name: 'other-due-check', kind: 'freshness', target: { kind: 'pipeline', pipelineId: pipe.id },
    config: { maxStalenessSeconds: 300 },
  });
  await f.db.query(`UPDATE ${s}.data_health_check_dispatch SET next_run_at=$2 WHERE check_id=$1`, [sibling.id, at(10)]);
  for (const [offset, finishes] of [[0, true], [16, false]] as const) {
    const baseline = await health.evaluateCheck(access, model, { checkId: race.id }, { now: at(offset) });
    assert.equal(baseline.status, 'healthy');
    const running = randomUUID();
    await f.db.query(
      `INSERT INTO ${s}.pipeline_builds
        (id,owner,ontology,release,pipeline_id,input_snapshot_ids,mode,state,expectation_report,index_tx_ids,
         output_classification,started_by,started_at,execution_lease_until)
       SELECT $1,owner,ontology,release,pipeline_id,input_snapshot_ids,mode,'running','[]','{}',
              output_classification,started_by,$2,clock_timestamp()+interval '1 minute'
       FROM ${s}.pipeline_builds WHERE id=$3`, [running, at(offset + 10), first!.build!.id],
    );
    assert.equal((await evaluate()).reasonCode, 'STALE_DATA', 'manual checks never trust the old receipt during a build');
    const next = await scheduled.tickOne(metadata, { now: at(offset + 10) });
    assert.equal(next?.checkId, finishes ? sibling.id : undefined, 'a deferred check must not make a busy worker sleep');
    const pending = (await f.db.query(
      `SELECT last_evaluated_at, eval_lease_token, claim_token, next_run_at
       FROM ${s}.data_health_checks c JOIN ${s}.data_health_check_dispatch d ON d.check_id=c.id WHERE c.id=$1`,
      [race.id])).rows[0]!;
    assert.equal(pending.last_evaluated_at.toISOString(), at(offset).toISOString());
    assert.equal(pending.eval_lease_token, null);
    assert.equal(pending.claim_token, null);
    assert.equal(pending.next_run_at.toISOString(), at(offset + 15).toISOString());
    if (finishes) await f.db.query(
      `UPDATE ${s}.pipeline_builds SET state='succeeded',finished_at=$2,execution_lease_until=NULL WHERE id=$1`,
      [running, at(offset + 11)],
    );
    const retry = await scheduled.tickOne(metadata, { now: at(offset + 15) });
    assert.equal(retry?.status, finishes ? 'healthy' : 'warning');
    await f.db.query(`DELETE FROM ${s}.pipeline_builds WHERE id=$1`, [running]);
  }
  const stale = async () => assert.equal((await evaluate()).reasonCode, 'STALE_DATA');
  for (const [column, value] of [['enabled', false], ['last_error', 'failed'], ['consecutive_failures', 1], ['skip_unchanged', false]] as const) {
    const previous = (await f.db.query(`SELECT ${column} AS v FROM ${s}.pipeline_sync_schedules`)).rows[0]!.v;
    await f.db.query(`UPDATE ${s}.pipeline_sync_schedules SET ${column}=$1`, [value]);
    await stale();
    await f.db.query(`UPDATE ${s}.pipeline_sync_schedules SET ${column}=$1`, [previous]);
  }
  const original = (await f.db.query(`SELECT input_verification FROM ${s}.pipeline_sync_schedules`)).rows[0]!.input_verification;
  await f.db.query(`UPDATE ${s}.pipeline_sync_schedules SET input_verification=jsonb_set(input_verification,'{receipt,payload,inputs,0,rows}','2')`);
  await stale();
  await f.db.query(`UPDATE ${s}.pipeline_sync_schedules SET input_verification=$1`, [original]);
  assert.equal((await evaluate()).status, 'healthy');
  const captured = original.snapshotIds[0];
  await f.db.query(`UPDATE ${s}.input_snapshots SET complete_input=false WHERE id=$1`, [captured]);
  await stale();
  await f.db.query(`UPDATE ${s}.input_snapshots SET complete_input=true WHERE id=$1`, [captured]);
  await f.db.query(`UPDATE ${s}.data_connections SET sync_mode='incremental' WHERE id=$1`, [connection.id]);
  await stale();
  await f.db.query(`UPDATE ${s}.data_connections SET sync_mode='snapshot' WHERE id=$1`, [connection.id]);
  const schema = (await f.db.query(`SELECT schema_json FROM ${s}.input_snapshots WHERE id=$1`, [captured])).rows[0]!.schema_json;
  await f.db.query(`UPDATE ${s}.input_snapshots SET schema_json='{}' WHERE id=$1`, [captured]);
  await stale();
  await f.db.query(`UPDATE ${s}.input_snapshots SET schema_json=$2 WHERE id=$1`, [captured, schema]);
  process.env.FOUNDRY_PIPELINE_RECEIPT_PUBLIC_KEY = generateKeyPairSync('ed25519').publicKey.export({ format: 'pem', type: 'spki' }).toString();
  await stale();
  delete process.env.FOUNDRY_PIPELINE_RECEIPT_PUBLIC_KEY;
  await stale();
  process.env.FOUNDRY_PIPELINE_RECEIPT_PUBLIC_KEY = env.FOUNDRY_PIPELINE_RECEIPT_PUBLIC_KEY;
  assert.equal((await evaluate()).status, 'healthy');
  await setGrants(f.db, owner, [{ resource: ontology.id, permission: 'view_definition' }]);
  const noSourceAccess = await Access.load(f.db, { owner, scopes: ['ontology:read', 'ontology:write'] });
  await assert.rejects(() => health.evaluateCheck(noSourceAccess, model, { checkId: check.id }, { now }), PermissionDenied);
  await setGrants(f.db, owner, [...businessGrants(model), { resource: ontology.id, permission: 'view_definition' }]);
  const revoked = await Access.load(f.db, { owner, scopes: ['ontology:read', 'ontology:write'] });
  assert.equal((await health.evaluateCheck(revoked, model, { checkId: check.id }, { now })).reasonCode, 'STALE_DATA');
  await setGrants(f.db, owner, [
    ...businessGrants(model),
    { resource: ontology.id, permission: 'view_definition' },
    { resource: ontology.id, permission: 'edit_definition' },
    { resource: ontology.id, permission: 'manage_definition' },
    { resource: resource(ontology.id, 'datasource', 'ShipmentFeed'), permission: 'ingest_source' },
  ]);
  await access.refresh();
  assert.equal((await evaluate()).status, 'healthy');
  // An active in-flight schedule claim preserves the prior verified receipt while capturing an
  // unchanged snapshot (preventing STALE_DATA flaps), but a changed snapshot invalidates it.
  const activeClaimToken = randomUUID();
  await f.db.query(
    `UPDATE ${s}.pipeline_sync_schedules
     SET claim_token=$1, lease_until=clock_timestamp() + interval '60 seconds',
         input_verification=coalesce(input_verification, '{}'::jsonb) || jsonb_build_object('claim', $1::uuid)
     WHERE id=$2`,
    [activeClaimToken, schedule.id],
  );
  const duringClaim = await evaluate();
  assert.equal(duringClaim.status, 'healthy', JSON.stringify(duringClaim));
  assert.equal(duringClaim.details.receiptDigest, fresh.details.receiptDigest);
  const inFlightSame = await new InputSnapshots(f.db, options).capture(access, model, {
    connectionName: 'verified', observedAt: new Date(now.getTime() + 500).toISOString(),
  });
  const duringSameSnap = await evaluate();
  assert.equal(duringSameSnap.status, 'healthy', JSON.stringify(duringSameSnap));
  await f.db.query(`UPDATE ${s}.input_snapshots SET snapshot_digest=$2 WHERE id=$1`, [inFlightSame.id, '0'.repeat(64)]);
  await stale();
  await f.db.query(`DELETE FROM ${s}.input_snapshots WHERE id=$1`, [inFlightSame.id]);
  // A mismatched or orphaned claim marker must be rejected.
  await f.db.query(`UPDATE ${s}.pipeline_sync_schedules SET claim_token=$1 WHERE id=$2`, [randomUUID(), schedule.id]);
  await stale();
  await f.db.query(`UPDATE ${s}.pipeline_sync_schedules SET claim_token=NULL, lease_until=NULL, input_verification=$1 WHERE id=$2`, [original, schedule.id]);
  assert.equal((await evaluate()).status, 'healthy');
  // Single-line \n-escaped PEM values from .env files also verify cleanly.
  process.env.FOUNDRY_PIPELINE_RECEIPT_PUBLIC_KEY = env.FOUNDRY_PIPELINE_RECEIPT_PUBLIC_KEY.replace(/\n/g, '\\n');
  assert.equal((await evaluate()).status, 'healthy');
  process.env.FOUNDRY_PIPELINE_RECEIPT_PUBLIC_KEY = env.FOUNDRY_PIPELINE_RECEIPT_PUBLIC_KEY;
  // Reusing a receipt may advance the verification time but cannot renew the collection time.
  assert.equal((await tick()).reasonCode, 'STALE_DATA');
  for (const bad of [
    { owner: 'other' }, { ontology: 'Other' }, { release: '0'.repeat(64) }, { definitionDigest: 'f'.repeat(64) },
    { scheduleId: randomUUID() }, { actor: 'other' }, { inputs: [] }, { inputs: [acquisition, acquisition] },
    ...[{ complete: false }, { contentSha256: '0'.repeat(64) }, { rows: 0 }, { collectedAt: '2100-01-01T00:00:00.000Z' }]
      .map(change => ({ inputs: [{ ...acquisition, ...change }] })),
  ]) {
    acquisition.collectedAt = new Date(now.getTime() + 60_000).toISOString();
    attest({ ...payload, ...bad });
    const rejected = await tick();
    assert.equal(rejected.reasonCode, 'STALE_DATA');
    assert.equal(rejected.details.inputVerifiedAt, undefined);
  }
  acquisition.collectedAt = new Date(now.getTime() + 60_000).toISOString();
  attest(payload, generateKeyPairSync('ed25519').privateKey);
  assert.equal((await tick()).reasonCode, 'STALE_DATA');
  rmSync(receiptFile);
  assert.equal((await tick()).reasonCode, 'STALE_DATA');
  assert.equal((await f.db.query(`SELECT count(*) FROM ${s}.pipeline_builds`)).rows[0]!.count, '1');
});
