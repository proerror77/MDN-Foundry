import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { CandidateBundles } from '../packages/runtime/candidate-bundles.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { DeliveryArtifactRetention } from '../packages/runtime/log-retention.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { fixture } from './platform-fixture.js';

const sha256Hex = (value: string) => createHash('sha256').update(value).digest('hex');

const retentionOntology: OntologyDocument = {
  id: 'RetentionLab',
  version: '1',
  objectTypes: [
    {
      apiName: 'Shipment',
      displayName: 'Shipment',
      description: 'Retention test shipment',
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

test('DeliveryArtifactRetention prunes expired D1/D2 rows while preserving latest builds, open quarantine, ancestor chains, recent traces, and active bundle evaluations', async t => {
  const f = await fixture();
  t.after(f.close);

  const workDir = mkdtempSync(join(tmpdir(), 'foundry-retention-'));
  const allowedDir = join(workDir, 'allowed');
  const snapshotDir = join(workDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  mkdirSync(snapshotDir, { recursive: true });
  t.after(() => rmSync(workDir, { recursive: true, force: true }));

  await setGrants(f.db, 'publisher', [
    { resource: 'PlatformFixture', permission: 'manage_definition' },
    { resource: 'RetentionLab', permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, 'RetentionLab');
  const model = await metadata.publish(retentionOntology, bindings, f.publisher);

  const ownerA = 'retention-owner-a';
  const ownerB = 'retention-owner-b';
  for (const owner of [ownerA, ownerB]) {
    await setGrants(f.db, owner, [
      ...businessGrants(model),
      { resource: 'RetentionLab', permission: 'view_definition' },
      { resource: 'RetentionLab', permission: 'edit_definition' },
      { resource: 'RetentionLab', permission: 'manage_definition' },
      { resource: resource('RetentionLab', 'datasource', 'ShipmentFeed'), permission: 'ingest_source' },
    ]);
  }
  const accessA = await Access.load(f.db, { owner: ownerA, scopes: ['ontology:read', 'ontology:write'] });
  const accessB = await Access.load(f.db, { owner: ownerB, scopes: ['ontology:read', 'ontology:write'] });

  writeFileSync(
    join(allowedDir, 'shipments.csv'),
    'id,code,etaHours\ns1,SHP-1,12\ns2,SHP-2,\n',
    'utf8',
  );

  const opts = { allowedInputRoots: [allowedDir], snapshotStorageRoot: snapshotDir };
  const connections = new DataConnections(f.db, opts);
  const snapshots = new InputSnapshots(f.db, opts);
  const pipelines = new Pipelines(f.db, opts);
  const bundles = new CandidateBundles(f.db, opts);

  const registerAndRun = async (access: Access, connName: string, observedAt: string) => {
    await connections.register(access, model, {
      name: connName,
      kind: 'file_csv',
      datasource: 'ShipmentFeed',
      config: { path: 'shipments.csv' },
    });
    const snap = await snapshots.capture(access, model, { connectionName: connName, observedAt });
    const pipe = await pipelines.register(access, model, {
      name: `pipe-${connName}`,
      version: '1.0.0',
      targetDatasource: 'ShipmentFeed',
      definition: {
        primaryInput: 'raw',
        inputs: [{ alias: 'raw', connectionName: connName }],
        steps: [{ id: 'parse', kind: 'normalize', rules: [{ field: 'etaHours', parseNumber: true }] }],
        expectations: [{ name: 'eta-not-null', kind: 'not_null', field: 'etaHours', onFailure: 'quarantine_row' }],
      },
    });
    return { snap, pipe };
  };

  // Owner A: builds on one pipeline:
  // b1 + b1Replay (old, resolved quarantine -> fully prunable)
  // b2 (old, has OPEN quarantine -> must be preserved!)
  // b3 + b3Replay (old, b3 referenced by recent execution_trace -> must be preserved!)
  // b4 (latest build -> must be preserved even if old!)
  const { snap: snapA, pipe: pipeA } = await registerAndRun(accessA, 'conn-a', '2026-01-01T00:00:00Z');
  const b1 = await pipelines.run(accessA, model, { pipelineId: pipeA.id, inputSnapshots: { raw: snapA.id }, mode: 'full' });
  const q1 = (await pipelines.listQuarantined(accessA, model, b1.id))[0]!;
  const b1Replay = await pipelines.replayQuarantined(accessA, model, {
    quarantinedRowIds: [q1.id],
    patches: { [q1.id]: { etaHours: '20' } },
    resolutionNote: 'resolved old row',
  });

  const b2 = await pipelines.run(accessA, model, { pipelineId: pipeA.id, inputSnapshots: { raw: snapA.id }, mode: 'full' });
  const b3 = await pipelines.run(accessA, model, { pipelineId: pipeA.id, inputSnapshots: { raw: snapA.id }, mode: 'full' });
  const q3 = (await pipelines.listQuarantined(accessA, model, b3.id))[0]!;
  await pipelines.replayQuarantined(accessA, model, {
    quarantinedRowIds: [q3.id],
    patches: { [q3.id]: { etaHours: '25' } },
    resolutionNote: 'resolved for trace test',
  });
  // bSched: old build referenced by a paused pipeline_sync_schedules.last_build_id -> must NOT be pruned (FK safety)
  const bSched = await pipelines.run(accessA, model, { pipelineId: pipeA.id, inputSnapshots: { raw: snapA.id }, mode: 'full' });
  const qSched = (await pipelines.listQuarantined(accessA, model, bSched.id))[0]!;
  await pipelines.replayQuarantined(accessA, model, {
    quarantinedRowIds: [qSched.id],
    patches: { [qSched.id]: { etaHours: '26' } },
    resolutionNote: 'resolved for schedule last_build_id test',
  });
  const b4 = await pipelines.run(accessA, model, { pipelineId: pipeA.id, inputSnapshots: { raw: snapA.id }, mode: 'full' });

  // Owner B: old build (must stay untouched when pruning with owner: ownerA)
  const { snap: snapB, pipe: pipeB } = await registerAndRun(accessB, 'conn-b', '2026-01-01T00:00:00Z');
  const bOtherOld = await pipelines.run(accessB, model, { pipelineId: pipeB.id, inputSnapshots: { raw: snapB.id }, mode: 'full' });
  const qOther = (await pipelines.listQuarantined(accessB, model, bOtherOld.id))[0]!;
  await pipelines.replayQuarantined(accessB, model, {
    quarantinedRowIds: [qOther.id],
    patches: { [qOther.id]: { etaHours: '30' } },
  });

  // Candidate bundles & evaluations for ownerA:
  // activeBundle: 2 evaluations for same policy -> old non-latest pruned, latest preserved!
  // supersededBundle: 1 old evaluation -> pruned because bundle is superseded & unactivated!
  const activeBundle = await bundles.create(accessA, model, {
    name: 'active-bundle',
    ontologyRelease: model.release,
    agentConfigDigest: sha256Hex('agent-active'),
  });
  const evalOldStale = await bundles.recordEvaluation(accessA, model, {
    bundleDigest: activeBundle.bundleDigest,
    policy: 'semantic_signoff',
    evaluatorKind: 'human_signoff',
    passed: false,
    checks: [{ name: 'first', passed: false }],
  });
  const evalLatest = await bundles.recordEvaluation(accessA, model, {
    bundleDigest: activeBundle.bundleDigest,
    policy: 'semantic_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'second', passed: true }],
  });

  const oldCandidate = {
    name: 'superseded-bundle',
    ontologyRelease: model.release,
    agentConfigDigest: sha256Hex('agent-old'),
    pipelines: { feed: { pipelineId: pipeA.id, version: pipeA.version, definitionDigest: pipeA.definitionDigest, buildId: b1.id } },
  };
  await f.db.transaction(async tx => {
    await f.db.query(`LOCK TABLE ${f.db.schema}.candidate_bundles IN SHARE MODE`, [], tx);
    await assert.rejects(bundles.create(accessA, model, oldCandidate), { code: '55P03' });
  });
  // A publisher may inspect builds but must not need the right to change them. Roll back
  // this role and its test bundle together so neither leaks into the retention assertions.
  const publishAsBuildReader = (isolation: 'READ COMMITTED' | 'REPEATABLE READ' | 'SERIALIZABLE') =>
    f.db.transaction(async tx => {
      const role = 'bundle_reader_' + randomUUID().replaceAll('-', '');
      const schema = f.db.schema;
      await f.db.query(`SET TRANSACTION ISOLATION LEVEL ${isolation};
        SAVEPOINT before_role;
        CREATE ROLE ${role} NOLOGIN;
        GRANT USAGE ON SCHEMA ${schema} TO ${role};
        GRANT SELECT ON ${schema}.releases, ${schema}.pipeline_definitions, ${schema}.pipeline_builds TO ${role};
        GRANT SELECT, INSERT ON ${schema}.candidate_bundles TO ${role};
        SET LOCAL ROLE ${role}`, [], tx);
      const created = await bundles.create(accessA, model, oldCandidate, tx);
      assert.equal(created.duplicate, false);
      await f.db.query('ROLLBACK TO SAVEPOINT before_role', [], tx);
    });
  await publishAsBuildReader('READ COMMITTED');
  await assert.rejects(publishAsBuildReader('REPEATABLE READ'), { code: '42501' });
  await assert.rejects(publishAsBuildReader('SERIALIZABLE'), { code: '42501' });
  const supersededBundle = await f.db.transaction(async tx => {
    const created = await bundles.create(accessA, model, oldCandidate, tx);
    await assert.rejects(new DeliveryArtifactRetention(f.db).prune({ days: 90 }), { code: '55P03' });
    return created;
  });
  const evalSuperseded = await bundles.recordEvaluation(accessA, model, {
    bundleDigest: supersededBundle.bundleDigest,
    policy: 'semantic_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'old', passed: true }],
  });
  await bundles.supersede(accessA, model, supersededBundle.bundleDigest);

  // Backdate all pipeline builds, quarantined rows, and evaluations to 120 days ago,
  // keeping b4 as the latest build (still 110 days ago, older than 90d cutoff).
  const oldTs = '2026-01-10T00:00:00Z';
  const latestOldTs = '2026-01-20T00:00:00Z';
  const s = f.db.schema;
  await f.db.query(`UPDATE ${s}.pipeline_builds SET started_at=$1, finished_at=$1 WHERE id <> $2`, [oldTs, b4.id]);
  await f.db.query(`UPDATE ${s}.pipeline_builds SET started_at=$1, finished_at=$1 WHERE id = $2`, [latestOldTs, b4.id]);
  await f.db.query(`UPDATE ${s}.quarantined_rows SET created_at=$1::timestamptz, resolved_at=CASE WHEN resolved_at IS NOT NULL THEN $1::timestamptz ELSE NULL END`, [oldTs]);
  await f.db.query(`UPDATE ${s}.candidate_bundle_evaluations SET recorded_at=$1`, [oldTs]);

  // Attach a recent execution_trace row referencing b3 -> b3 must NOT be pruned!
  await f.db.query(
    `INSERT INTO ${s}.execution_trace (owner, release, projection, request_id, pipeline_build_id, event, requirements, occurred_at)
     VALUES ($1,$2,$3,$4,$5,'{"kind":"pipeline_correlated"}'::jsonb,'[]'::jsonb,$6)`,
    [ownerA, model.release, model.projection, `req-${randomUUID()}`, b3.id, '2026-05-15T00:00:00Z'],
  );

  // Attach a paused pipeline_sync_schedules row whose last_build_id references bSched -> bSched must NOT be pruned!
  await f.db.query(
    `INSERT INTO ${s}.pipeline_sync_schedules
       (id, owner, ontology, pipeline_id, interval_seconds, mode, enabled, next_run_at, last_run_at, last_build_id, created_by)
     VALUES ($1,$2,$3,$4,300,'incremental',false,$5,$5,$6,$2)`,
    [randomUUID(), ownerA, model.document.id, pipeA.id, oldTs, bSched.id],
  );

  const retention = new DeliveryArtifactRetention(f.db);
  const now = new Date('2026-06-01T00:00:00Z'); // cutoff = 2026-03-03 (90 days)

  // 1. Dry-run returns exact counts without mutating any rows
  const preview = await retention.prune({ days: 90, now, owner: ownerA, dryRun: true });
  assert.equal(preview.dryRun, true);
  assert.ok(preview.deleted.pipelineBuilds >= 2, 'b1 and b1Replay should be prunable');
  assert.ok(preview.deleted.quarantinedRows >= 1, 'resolved q1 should be prunable');
  assert.ok(preview.deleted.pipelineRowOutcomes >= 2);
  assert.ok(preview.deleted.lineageEdges >= 1);
  assert.equal(preview.deleted.candidateBundleEvaluations, 2, 'evalOldStale + evalSuperseded');

  // Verify dry-run deleted nothing
  assert.equal((await f.db.query(`SELECT 1 FROM ${s}.pipeline_builds WHERE id=$1`, [b1.id])).rowCount, 1);
  assert.equal((await f.db.query(`SELECT 1 FROM ${s}.candidate_bundle_evaluations WHERE id=$1`, [evalOldStale.evaluation.id])).rowCount, 1);

  // 2. Live prune scoped to ownerA
  const actual = await retention.prune({ days: 90, now, owner: ownerA });
  assert.equal(actual.dryRun, false);
  assert.deepEqual(actual.deleted, preview.deleted);

  // Pruned rows are gone
  assert.equal((await f.db.query(`SELECT 1 FROM ${s}.pipeline_builds WHERE id=$1`, [b1.id])).rowCount, 0);
  assert.equal((await f.db.query(`SELECT 1 FROM ${s}.pipeline_builds WHERE id=$1`, [b1Replay.id])).rowCount, 0);
  assert.equal((await f.db.query(`SELECT 1 FROM ${s}.quarantined_rows WHERE id=$1`, [q1.id])).rowCount, 0);
  assert.equal((await f.db.query(`SELECT 1 FROM ${s}.candidate_bundle_evaluations WHERE id=$1`, [evalOldStale.evaluation.id])).rowCount, 0);
  assert.equal((await f.db.query(`SELECT 1 FROM ${s}.candidate_bundle_evaluations WHERE id=$1`, [evalSuperseded.evaluation.id])).rowCount, 0);

  // Protected invariants preserved!
  assert.equal((await f.db.query(`SELECT 1 FROM ${s}.pipeline_builds WHERE id=$1`, [b2.id])).rowCount, 1, 'build with open quarantine preserved');
  assert.equal((await f.db.query(`SELECT 1 FROM ${s}.quarantined_rows WHERE build_id=$1 AND state='open'`, [b2.id])).rowCount, 1, 'open quarantined row preserved');
  assert.equal((await f.db.query(`SELECT 1 FROM ${s}.pipeline_builds WHERE id=$1`, [b3.id])).rowCount, 1, 'build referenced by recent trace preserved');
  assert.equal((await f.db.query(`SELECT 1 FROM ${s}.pipeline_builds WHERE id=$1`, [bSched.id])).rowCount, 1, 'build referenced by pipeline_sync_schedules.last_build_id preserved');
  assert.equal((await f.db.query(`SELECT 1 FROM ${s}.pipeline_builds WHERE id=$1`, [b4.id])).rowCount, 1, 'latest pipeline build preserved');
  assert.equal((await f.db.query(`SELECT 1 FROM ${s}.candidate_bundle_evaluations WHERE id=$1`, [evalLatest.evaluation.id])).rowCount, 1, 'latest evaluation on active bundle preserved');

  // Owner B completely untouched
  assert.equal((await f.db.query(`SELECT 1 FROM ${s}.pipeline_builds WHERE id=$1`, [bOtherOld.id])).rowCount, 1, 'other owner untouched');
});

test('retention protects scoped release evidence beyond the last three builds and follows replay parents', async t => {
  const f = await fixture();
  t.after(f.close);
  const { db, model } = f;
  const s = db.schema, owner = 'bundle-owner', ontology = model.document.id;
  const pipelineId = randomUUID();
  const ids = Array.from({length: 11}, () => randomUUID());
  const [one, two, three, pinned, parent, rollback, old, foreign, otherOntology, wrongPipe, orphan] = ids;
  await db.query(
    `INSERT INTO ${s}.pipeline_definitions
      (id,owner,ontology,name,version,definition_digest,definition,target_datasource,created_by)
     VALUES ($1,$2,$3,'feed','1','test','{}','TestInventory',$2)`, [pipelineId, owner, ontology],
  );
  await db.query(
    `INSERT INTO ${s}.pipeline_builds
      (id,owner,ontology,release,pipeline_id,input_snapshot_ids,parent_build_id,mode,state,
       expectation_report,output_classification,started_by,started_at,finished_at)
     SELECT id,$2,$3,$4,$5,'{}',CASE WHEN i=4 THEN $6::uuid END,
       CASE WHEN i=4 THEN 'replay_quarantined' ELSE 'full' END,'succeeded','[]','{}',$2,
       date '2026-01-20' - i::int,date '2026-01-20' - i::int
     FROM unnest($1::uuid[]) WITH ORDINALITY x(id,i)`,
    [ids, owner, ontology, model.release, pipelineId, parent],
  );
  await db.query(
    `INSERT INTO ${s}.pipeline_row_outcomes
      (id,build_id,owner,ontology,input_snapshot_id,row_locator,outcome,created_at)
     SELECT gen_random_uuid(),id,$2,$3,gen_random_uuid(),'1','emitted',started_at
     FROM ${s}.pipeline_builds WHERE id=ANY($1::uuid[])`, [ids, owner, ontology],
  );
  const bundle = async (state: string, pipelines: unknown, actor = owner, domain = ontology) => {
    const key = sha256Hex(randomUUID());
    await db.query(
      `INSERT INTO ${s}.candidate_bundles
        (bundle_digest,owner,ontology,name,ontology_release,projection_fingerprint,manifest,state,created_by)
       VALUES ($1,$2,$3,'fixture',$4,'fingerprint',$5,$6,$2)`,
      [key, actor, domain, model.release, JSON.stringify({ pipelines }), state],
    );
    return key;
  };
  const ref = (buildId: string) => ({ feed: { pipelineId, buildId } });
  await bundle('approved', {
    ...ref(pinned!.toUpperCase()), wrong: { pipelineId: randomUUID(), buildId: wrongPipe },
    legacy: { pipelineId }, invalid: { pipelineId, buildId: 'malformed' },
  });
  await bundle('draft', null);
  await bundle('draft', []);
  await bundle('draft', ref(foreign!), 'other-owner');
  await bundle('draft', ref(otherOntology!), owner, 'OtherOntology');
  await bundle('superseded', ref(old!));
  const activated = await bundle('superseded', ref(rollback!));
  await db.query(
    `INSERT INTO ${s}.bundle_activation_receipts
      (release,bundle_digest,projection_fingerprint,verified_policies) VALUES ($1,$2,'fingerprint','[]')`,
    [model.release, activated],
  );
  const options = { days: 7, now: new Date('2026-02-01'), preserveLatestBuildsPerPipeline: 3, preserveLatestObjectOutcomes: true };
  const retention = new DeliveryArtifactRetention(db);
  const preview = await retention.prune({ ...options, dryRun: true });
  assert.equal(preview.deleted.pipelineBuilds, 5);
  assert.equal(preview.deleted.pipelineRowOutcomes, 5);
  assert.equal((await db.query(`SELECT 1 FROM ${s}.pipeline_builds WHERE id=$1`, [orphan])).rowCount, 1);
  assert.deepEqual(await retention.prune(options), { ...preview, dryRun: false });
  const { rows } = await db.query<{id: string}>(
    `SELECT b.id FROM ${s}.pipeline_builds b JOIN ${s}.pipeline_row_outcomes o ON o.build_id=b.id ORDER BY b.id`,
  );
  assert.deepEqual(rows.map(r => r.id), [one, two, three, pinned, parent, rollback].sort());
});
