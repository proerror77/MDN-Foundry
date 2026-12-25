// These statements are only for the disposable PG17 job database. Each invocation
// owns a newly created schema; never change instance, session or database defaults.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';

export const schema = 'foundry_f01_bench';

export async function createFixtureSchema(db) {
  assert.equal(db.schema, '"' + schema + '"');
  const { rows: [server] } = await db.pool.query("SELECT current_database() AS db, current_setting('server_version_num')::int / 10000 AS major");
  assert.deepEqual(server, { db: 'f01', major: 17 });
  // No IF NOT EXISTS. The caller must only drop this namespace if CREATE succeeds.
  await db.pool.query(`CREATE SCHEMA ${db.schema}`);
}

export async function prepareTables(db) {
  // Suppress background work *before* the bulk load, for these two tables only.
  // The benchmark's normal write path and all global settings stay untouched.
  for (const name of ['objects', 'links']) {
    await db.pool.query(`ALTER TABLE ${db.schema}.${name} SET (autovacuum_enabled=false, toast.autovacuum_enabled=false)`);
  }
}

async function cleanPending(db) {
  const { rows: [row] } = await db.pool.query('SELECT gin_clean_pending_list($1::regclass)::int AS pages',
    [db.schema + '.objects_properties']);
  return row.pages;
}

// A checkpoint affects the cluster. Never issue it against a developer's PG.
// The CI job tags the fresh database in its own service container at creation.
export async function checkpointFixture(db, env = process.env) {
  if (env.GITHUB_ACTIONS !== 'true') return false;
  assert.equal(env.EIGOS_TEST_DATABASE_URL, 'postgres://postgres:synthetic-only@127.0.0.1:5432/f01');
  assert.match(env.PG_CONTAINER, /^[a-f0-9]{64}$/);
  assert.match(env.GITHUB_RUN_ID, /^\d+$/);
  assert.match(env.GITHUB_RUN_ATTEMPT, /^\d+$/);
  const {rows:[row]} = await db.pool.query(`
    SELECT shobj_description(oid, 'pg_database') AS tag FROM pg_database
    WHERE datname=current_database() AND datname='f01'`);
  assert.equal(row?.tag, `foundry-f01-${env.GITHUB_RUN_ID}-${env.GITHUB_RUN_ATTEMPT}`);
  await db.pool.query('CHECKPOINT');
  return true;
}

export async function freezeData(db, projection, objects) {
  const cleanedPages = await cleanPending(db);
  await db.pool.query(`VACUUM (ANALYZE) ${db.schema}.objects, ${db.schema}.links`);
  assert.equal(await cleanPending(db), 0, 'GIN pending list changed after vacuum');
  // Hash actual materialized rows, not the INSERT statement. The installation's
  // version-specific projection id is the selector, never part of the logical data.
  const fingerprint = async (name, columns, key, count) => {
    const { rows: [result] } = await db.pool.query(`
      SELECT count(*)::int AS n,
             encode(sha256(convert_to(string_agg(jsonb_build_array(${columns})::text,
               chr(10) ORDER BY ${key} COLLATE "C"), 'UTF8')), 'hex') AS digest
      FROM ${db.schema}.${name} WHERE projection=$1`, [projection]);
    assert.equal(result.n, count);
    assert.match(result.digest, /^[a-f0-9]{64}$/);
    return result;
  };
  const snapshot = {
    objects: await fingerprint('objects', 'owner,type,id,revision,properties', 'id', objects),
    links: await fingerprint('links', 'owner,type,from_type,from_id,to_type,to_id,single_from,single_to,properties', 'from_id', objects - 1),
  };
  const snapshotSha256 = createHash('sha256').update(JSON.stringify(snapshot)).digest('hex');
  const checkpoint = await checkpointFixture(db);
  return { cleanedPages, snapshot, snapshotSha256, checkpoint };
}

// Representative index probes, outside the measured interval. These plans do
// not purport to trace every SQL statement made by the runtime.
export async function databaseEvidence(db, projection, phase) {
  const { rows: tables } = await db.pool.query(`
    SELECT s.relname, s.last_vacuum, s.last_analyze, s.vacuum_count::int, s.analyze_count::int,
      s.autovacuum_count::int, s.autoanalyze_count::int, s.n_live_tup, s.n_dead_tup,
      s.seq_scan, s.idx_scan, s.n_tup_ins, s.n_tup_upd, s.n_tup_del,
      io.heap_blks_read, io.heap_blks_hit, io.idx_blks_read, io.idx_blks_hit, c.reloptions
    FROM pg_stat_user_tables s JOIN pg_statio_user_tables io USING (relid)
    JOIN pg_class c ON c.oid=s.relid
    WHERE s.schemaname=$1 AND s.relname IN ('objects','links') ORDER BY s.relname`, [schema]);
  const explain = async sql => {
    const { rows: [row] } = await db.pool.query('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + sql, [projection]);
    const [plan] = row['QUERY PLAN'];
    assert.equal(plan.Plan['Actual Rows'], 1);
    return plan;
  };
  const plans = {
    query: await explain(`SELECT id, properties FROM ${db.schema}.objects
      WHERE projection=$1 AND owner='bench' AND type='TestRecord' AND properties @> '{"id":"1"}'::jsonb LIMIT 2`),
    follow: await explain(`SELECT to_id FROM ${db.schema}.links
      WHERE projection=$1 AND owner='bench' AND type='TestRecordChildren' AND from_type='TestRecord' AND from_id='1'`),
  };
  const pendingPages = await cleanPending(db);
  const {rows:[checkpointer]} = await db.pool.query('SELECT * FROM pg_stat_checkpointer');
  console.log(JSON.stringify({ event:'database', phase, tables, plans, pendingPages, checkpointer }));
  assert.deepEqual(tables.map(t => t.relname), ['links', 'objects']);
  for (const t of tables) {
    assert(t.reloptions.includes('autovacuum_enabled=false'));
    assert.equal(t.autovacuum_count, 0);
    assert.equal(t.autoanalyze_count, 0);
  }
  assert.equal(pendingPages, 0, 'unexpected GIN writes during read-only probe');
}
