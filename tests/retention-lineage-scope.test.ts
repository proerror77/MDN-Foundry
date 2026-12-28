import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { DeliveryArtifactRetention } from '../packages/runtime/log-retention.js';
import { fixture } from './platform-fixture.js';

test('candidate lineage matches full-history winners and keeps their replay dependencies', async t => {
  const f = await fixture();
  t.after(f.close);
  const { db, model } = f;
  const s = db.schema;
  const owner = 'lineage-owner';
  const old = '2026-01-01T00:00:00Z';
  const fresh = '2026-01-31T00:00:00Z';
  const pipeline = async (actor: string, ontology: string) => {
    const pipelineId = randomUUID();
    await db.query(
      `INSERT INTO ${s}.pipeline_definitions
         (id,owner,ontology,name,version,definition_digest,definition,target_datasource,created_by)
       VALUES ($1,$2,$3,'lineage','1','test','{}','TestInventory',$2)`,
      [pipelineId, actor, ontology],
    );
    return async (at: string, parent?: string) => {
      const id = randomUUID();
      await db.query(
        `INSERT INTO ${s}.pipeline_builds
           (id,owner,ontology,release,pipeline_id,input_snapshot_ids,parent_build_id,mode,state,
            expectation_report,output_classification,started_by,started_at,finished_at)
         VALUES ($1,$2,$3,$4,$5,'{}',$6,$7,'succeeded','[]','{}',$2,$8,$8)`,
        [id, actor, ontology, model.release, pipelineId, parent ?? null, parent ? 'replay_quarantined' : 'full', at],
      );
      return id;
    };
  };
  const build = await pipeline(owner, model.document.id);
  const peerBuild = await pipeline('lineage-peer', model.document.id);
  const otherBuild = await pipeline(owner, 'OtherOntology');
  const parent = await build(old);
  const replay = await build(old, parent);
  const sibling = await build(old, parent);
  await db.query(
    `INSERT INTO ${s}.quarantined_rows
       (id,build_id,owner,ontology,datasource,input_snapshot_id,row_locator,raw_row,reason_code,reason_detail,
        classification,state,replayed_build_id,created_at,resolved_at)
     VALUES ($1,$2,$3,$4,'TestInventory',$5,'1','{}','old','test','{}','replayed',$6,$7,$7)`,
    [randomUUID(), parent, owner, model.document.id, randomUUID(), sibling, old],
  );
  const byOntology = await build(old);
  const byType = await build(old);
  const tieLoser = await build(old);
  const tieWinner = await build(old);
  const superseded = await build(old);
  const incomplete = await build(old);
  const peer = await peerBuild(old);
  const current = await build(fresh);
  const currentPeer = await peerBuild(fresh);
  const currentOther = await otherBuild(fresh);

  // Fixed UUIDs make ties deterministic, independently of insertion and build order.
  const outcome = async (key: number, buildId: string, type: string | null, id: string | null, at = old) => {
    await db.query(
      `INSERT INTO ${s}.pipeline_row_outcomes
         (id,build_id,owner,ontology,input_snapshot_id,row_locator,outcome,object_type,object_id,created_at)
       SELECT $1,b.id,b.owner,b.ontology,$3,$4,'emitted',$5,$6,$7 FROM ${s}.pipeline_builds b WHERE b.id=$2`,
      ['00000000-0000-4000-8000-' + String(key).padStart(12, '0'), buildId, randomUUID(), String(key), type, id, at],
    );
  };
  await outcome(1, replay, 'TestRecord', 'owner');
  await outcome(2, replay, 'TestRecord', 'owner');
  await outcome(3, currentPeer, 'TestRecord', 'owner', fresh);
  await outcome(4, byOntology, 'TestRecord', 'ontology');
  await outcome(5, currentOther, 'TestRecord', 'ontology', fresh);
  await outcome(6, byType, 'TestRecord', 'type');
  await outcome(7, current, 'OtherType', 'type', fresh);
  await outcome(9, tieWinner, 'TestRecord', 'tie');
  await outcome(8, tieLoser, 'TestRecord', 'tie');
  await outcome(12, superseded, 'TestRecord', 'updated');
  await outcome(11, replay, 'TestRecord', 'updated');
  await outcome(10, current, 'TestRecord', 'updated', fresh);
  await outcome(13, incomplete, null, 'untyped');
  await outcome(14, incomplete, 'TestRecord', null);
  await outcome(15, peer, 'TestRecord', 'peer-only');

  // Independent oracle: the old full-table DISTINCT ON, then intersect with expired builds.
  const { rows } = await db.query<{ id: string }>(
    `WITH latest AS (
       SELECT DISTINCT ON (owner, ontology, object_type, object_id) build_id
       FROM ${s}.pipeline_row_outcomes
       WHERE object_type IS NOT NULL AND object_id IS NOT NULL
       ORDER BY owner, ontology, object_type, object_id, created_at DESC, id DESC
     )
     SELECT DISTINCT b.id FROM latest l JOIN ${s}.pipeline_builds b ON b.id = l.build_id
     WHERE b.finished_at = $1`,
    [old],
  );
  const winners = rows.map(r => r.id);
  assert.deepEqual(winners.slice().sort(), [replay, byOntology, byType, tieWinner, peer].sort());
  const held = [...winners, parent, sibling];
  const builds = async () => (await db.query<{ id: string }>(`SELECT id FROM ${s}.pipeline_builds ORDER BY id`)).rows.map(r => r.id);
  const before = await builds();
  const retention = new DeliveryArtifactRetention(db);
  const options = { days: 7, now: new Date('2026-02-01T00:00:00Z'), preserveLatestObjectOutcomes: true };
  const scoped = await retention.prune({ ...options, owner, dryRun: true });
  assert.equal(scoped.objectLineage?.retainedBuilds, held.length - 1, 'the other owner is out of scope');
  const preview = await retention.prune({ ...options, dryRun: true });
  assert.deepEqual(preview.objectLineage, { retainedBuilds: held.length, supersededOutcomes: 1 });
  assert.equal(preview.deleted.pipelineBuilds, 3);
  assert.equal(preview.deleted.pipelineRowOutcomes, 5);
  assert.deepEqual(await builds(), before);
  const applied = await retention.prune(options);
  assert.deepEqual(applied, { ...preview, dryRun: false });
  assert.deepEqual(await builds(), [...held, current, currentPeer, currentOther].sort());
  const kept = await db.query(
    `SELECT row_locator FROM ${s}.pipeline_row_outcomes WHERE build_id=$1 ORDER BY row_locator`, [replay],
  );
  assert.deepEqual(kept.rows, [{ row_locator: '1' }, { row_locator: '2' }]);
});
