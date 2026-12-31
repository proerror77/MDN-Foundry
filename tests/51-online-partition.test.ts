import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  backfillChunk,
  createShadowHashPartitions,
  cutoverShadow,
  installChangeCapture,
  reconcileShadow,
  replayChanges,
  rollbackCutover,
  syncReverseChanges,
  withConsistentSnapshot,
} from '../packages/runtime/online-partition.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Database } from '../packages/runtime/database.js';
import { Objects } from '../packages/runtime/objects.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { fixture } from './platform-fixture.js';

test('online-partition rejects tables whose unique constraints or unique indexes omit the partition key', async () => {
  const f = await fixture();
  try {
    await f.db.query(`
      CREATE TABLE ${f.db.schema}.bad_unique_table (
        id text PRIMARY KEY,
        owner text NOT NULL,
        payload jsonb NOT NULL
      )
    `);
    await assert.rejects(
      createShadowHashPartitions(f.db, { table: 'bad_unique_table', partitionKey: 'owner', partitions: 4 }),
      /does not include partition key "owner"/,
    );

    await f.db.query(`
      CREATE TABLE ${f.db.schema}.bad_unique_idx_table (
        owner text NOT NULL,
        id text NOT NULL,
        external_code text NOT NULL,
        PRIMARY KEY (owner, id)
      );
      CREATE UNIQUE INDEX bad_unique_idx_external_code ON ${f.db.schema}.bad_unique_idx_table (external_code);
    `);
    await assert.rejects(
      createShadowHashPartitions(f.db, { table: 'bad_unique_idx_table', partitionKey: 'owner', partitions: 4 }),
      /Unique index "bad_unique_idx_external_code".*does not include partition key "owner"/,
    );
  } finally {
    await f.close();
  }
});

test('online-partition executes full 6-step hash partitioning on objects under concurrent writes, lock-timeout safety, cutover, and rollback', async () => {
  const f = await fixture();
  try {
    const s = f.db.schema;
    const projection = f.model.projection;
    const owners = ['owner-alpha', 'owner-beta', 'owner-gamma', 'owner-delta'];

    // Enable RLS policies on objects to verify policy replication & cutover preservation.
    await installOwnerIsolation(f.db);

    // Seed initial multi-owner, multi-projection dataset + links referencing objects.
    for (const owner of owners) {
      for (let i = 0; i < 12; i++) {
        const id = `rec-${String(i).padStart(3, '0')}`;
        await f.db.query(
          `INSERT INTO ${s}.objects(projection, owner, type, id, revision, properties)
           VALUES ($1, $2, 'TestRecord', $3, 1, $4::jsonb)`,
          [projection, owner, id, JSON.stringify({ id, name: `Initial ${owner} #${i}`, tag: i % 2 === 0 ? 'even' : 'odd' })],
        );
      }
      // Insert a link referencing two seeded objects to verify incoming FK rebinding at cutover.
      await f.db.query(
        `INSERT INTO ${s}.links(projection, owner, type, from_type, from_id, to_type, to_id, single_from, single_to)
         VALUES ($1, $2, 'Related', 'TestRecord', 'rec-000', 'TestRecord', 'rec-001', false, false)`,
        [projection, owner],
      );
    }

    const plan = { table: 'objects', partitionKey: 'owner', partitions: 8 };

    // Step 1: Create HASH-partitioned shadow table with 8 child partitions, copying constraints, indexes, and RLS policies.
    const created = await createShadowHashPartitions(f.db, plan);
    assert.equal(created.table, 'objects');
    assert.equal(created.shadowTable, 'objects_shadow');
    assert.equal(created.partitions.length, 8);
    assert.deepEqual(created.primaryKeyColumns, ['projection', 'owner', 'type', 'id']);
    assert(created.copiedIndexes.some(name => name.includes('objects_properties')), 'GIN index should be copied');
    assert(created.copiedPolicies.includes('eigos_owner_isolation'), 'RLS policy should be copied');
    assert.equal(created.incomingForeignKeys.length, 2, 'Both links FKs referencing objects should be inventoried');
    assert(created.userTriggers.some(t => t.name === 'bind_machinery_states'), 'User trigger should be inventoried');

    // Step 2: Install same-transaction change capture (INSERT, UPDATE, DELETE, and PK move).
    const capture = await installChangeCapture(f.db, plan);
    assert.equal(capture.table, 'objects');
    assert.equal(capture.changeLogTable, 'objects_part_changes');

    // Replay must refuse before backfill finishes to avoid stale backfill overwriting replayed values.
    await assert.rejects(
      replayChanges(f.db, plan),
      /Complete historical backfill before replaying changes/,
    );

    // Step 3: Run chunked backfill (chunkSize=7) WHILE concurrent mutations happen across owners!
    let chunks = 0;
    let totalBackfilled = 0;
    let concurrentMutated = false;

    for (;;) {
      const chunk = await backfillChunk(f.db, { ...plan, chunkSize: 7 });
      chunks++;
      totalBackfilled += chunk.copied;

      // Midway through backfill, execute concurrent INSERTs (behind & ahead of cursor), UPDATEs, DELETEs, and PK move.
      if (chunks === 2 && !concurrentMutated) {
        concurrentMutated = true;
        // Update an already-copied row (behind cursor) multiple times to test deduplication.
        await f.db.query(
          `UPDATE ${s}.objects SET revision = 2, properties = jsonb_set(properties, '{name}', '"Updated v2"')
           WHERE projection = $1 AND owner = 'owner-alpha' AND type = 'TestRecord' AND id = 'rec-000'`,
          [projection],
        );
        await f.db.query(
          `UPDATE ${s}.objects SET revision = 3, properties = jsonb_set(properties, '{name}', '"Updated v3"')
           WHERE projection = $1 AND owner = 'owner-alpha' AND type = 'TestRecord' AND id = 'rec-000'`,
          [projection],
        );
        // Delete an already-copied row (behind cursor).
        await f.db.query(
          `DELETE FROM ${s}.objects WHERE projection = $1 AND owner = 'owner-alpha' AND type = 'TestRecord' AND id = 'rec-002'`,
          [projection],
        );
        // Insert a brand-new row behind the cursor (alphabetically early owner).
        await f.db.query(
          `INSERT INTO ${s}.objects(projection, owner, type, id, revision, properties)
           VALUES ($1, 'owner-000-early', 'TestRecord', 'early-1', 1, '{"id":"early-1","name":"Inserted behind cursor"}'::jsonb)`,
          [projection],
        );
        // Insert a brand-new row ahead of the cursor (late owner).
        await f.db.query(
          `INSERT INTO ${s}.objects(projection, owner, type, id, revision, properties)
           VALUES ($1, 'owner-zzz-late', 'TestRecord', 'late-1', 1, '{"id":"late-1","name":"Inserted ahead of cursor"}'::jsonb)`,
          [projection],
        );
        // Primary key move (UPDATE changing PK column `id`) on a row without links.
        await f.db.query(
          `UPDATE ${s}.objects SET id = 'rec-003-moved', revision = 2, properties = jsonb_set(properties, '{id}', '"rec-003-moved"')
           WHERE projection = $1 AND owner = 'owner-alpha' AND type = 'TestRecord' AND id = 'rec-003'`,
          [projection],
        );
        // Delete a row that was still ahead of the cursor, then re-insert with new payload.
        await f.db.query(
          `DELETE FROM ${s}.objects WHERE projection = $1 AND owner = 'owner-delta' AND type = 'TestRecord' AND id = 'rec-010'`,
          [projection],
        );
      }

      if (chunk.done) break;
    }

    assert(chunks >= 4, `Expected multi-chunk backfill, got ${chunks} chunks`);
    assert(totalBackfilled > 0);

    // Before replay, reconciliation MUST detect the exact drift (missing, extra/deleted, and content mismatches).
    const preReconcile = await reconcileShadow(f.db, { ...plan, sliceChunkSize: 2 });
    assert.equal(preReconcile.matched, false);
    assert(preReconcile.missingInShadowTotal > 0, 'Should detect missing rows inserted behind cursor');
    assert(preReconcile.extraInShadowTotal > 0, 'Should detect deleted/moved rows still in shadow (reverse diff)');
    assert(preReconcile.contentMismatchTotal > 0, 'Should detect updated row content mismatch');

    // Step 4: Replay deduplicated changes in small batches (verifying atomic cursor advancement & deletes).
    let totalProcessed = 0;
    let totalDeleted = 0;
    let lastCursor = 0;
    for (;;) {
      const rep = await replayChanges(f.db, { ...plan, batchSize: 3 });
      totalProcessed += rep.processedEvents;
      totalDeleted += rep.deleted;
      assert(rep.replayCursor >= lastCursor);
      lastCursor = rep.replayCursor;
      if (rep.remaining === 0) break;
    }
    assert(totalProcessed >= 7, `Expected >= 7 captured events replayed, got ${totalProcessed}`);
    assert(totalDeleted >= 2, `Expected >= 2 deleted/old-PK rows removed from shadow, got ${totalDeleted}`);

    // Step 5: Chunked reconciliation across (owner, projection) slices must report ZERO differences!
    const reconciled = await reconcileShadow(f.db, { ...plan, sliceChunkSize: 2 });
    assert.equal(reconciled.matched, true, JSON.stringify(reconciled));
    assert.equal(reconciled.mismatchedSlices, 0);
    assert.equal(reconciled.missingInShadowTotal, 0);
    assert.equal(reconciled.extraInShadowTotal, 0);
    assert.equal(reconciled.contentMismatchTotal, 0);
    assert.equal(reconciled.sourceRows, reconciled.shadowRows);
    assert.equal(reconciled.totalSlices, 6); // 4 original owners + early + late
    for (const slice of reconciled.slices) {
      assert.equal(slice.matched, true);
      assert.equal(slice.sourceFingerprint, slice.shadowFingerprint);
      assert(slice.sourceFingerprint.length === 64, 'Expected SHA-256 hex fingerprint');
    }

    // Step 6a: Lock-timeout safety — hold a conflicting lock on `objects` and verify cutover aborts cleanly!
    const blocker = await f.db.pool.connect();
    try {
      await blocker.query('BEGIN');
      await blocker.query(`SELECT count(*) FROM ${s}.objects`); // acquires ACCESS SHARE, blocks ACCESS EXCLUSIVE

      const blockedCutover = await cutoverShadow(f.db, { ...plan, lockTimeoutMs: 80 });
      assert.equal(blockedCutover.status, 'lock_timeout');
      assert.equal(blockedCutover.errorCode, '55P03');

      // Live objects table must still be non-partitioned ('r') and completely unaffected!
      const relkindBefore = (await blocker.query<{ relkind: string }>(
        `SELECT c.relkind FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = $1 AND c.relname = 'objects'`,
        [f.schema],
      )).rows[0]!.relkind;
      assert.equal(relkindBefore, 'r');
      await blocker.query('ROLLBACK');
    } finally {
      blocker.release();
    }

    // Insert a last-second row right before cutover to verify cutover drains incremental delta under lock.
    await f.db.query(
      `INSERT INTO ${s}.objects(projection, owner, type, id, revision, properties)
       VALUES ($1, 'owner-beta', 'TestRecord', 'last-second-row', 1, '{"id":"last-second-row","name":"Drained at cutover"}'::jsonb)`,
      [projection],
    );

    // Step 6b: Perform cutover — drains last-second row, swaps tables, rebinds FKs & triggers, installs reverse capture!
    const cutover = await cutoverShadow(f.db, { ...plan, lockTimeoutMs: 2000 });
    assert.equal(cutover.status, 'cutover');
    assert.equal(cutover.drainedEvents, 1);
    assert.equal(cutover.reboundForeignKeys.length, 2);
    assert(cutover.migratedTriggers.includes('bind_machinery_states'));
    assert.equal(cutover.reverseCaptureInstalled, true);

    // Verify `objects` is now HASH-partitioned ('p') with 8 child partitions and `objects_legacy` is preserved ('r').
    const catalogAfter = await f.db.query<{ relname: string; relkind: string; relrowsecurity: boolean }>(
      `SELECT c.relname, c.relkind, c.relrowsecurity
       FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname = $1 AND c.relname IN ('objects', 'objects_legacy')
       ORDER BY c.relname`,
      [f.schema],
    );
    assert.deepEqual(catalogAfter.rows, [
      { relname: 'objects', relkind: 'p', relrowsecurity: true },
      { relname: 'objects_legacy', relkind: 'r', relrowsecurity: true },
    ]);

    const partCount = (await f.db.query<{ cnt: number }>(
      `SELECT count(*)::int AS cnt FROM pg_catalog.pg_inherits i
       JOIN pg_catalog.pg_class parent ON parent.oid = i.inhparent
       JOIN pg_catalog.pg_namespace n ON n.oid = parent.relnamespace
       WHERE n.nspname = $1 AND parent.relname = 'objects'`,
      [f.schema],
    )).rows[0]!.cnt;
    assert.equal(partCount, 8);

    // Verify the last-second row is present in the partitioned `objects` table.
    const lastSec = await f.db.query(
      `SELECT properties->>'name' AS name FROM ${s}.objects WHERE projection = $1 AND owner = 'owner-beta' AND id = 'last-second-row'`,
      [projection],
    );
    assert.equal(lastSec.rows[0]?.name, 'Drained at cutover');

    // Verify incoming FK on `links` is bound to the NEW partitioned `objects` table (not `objects_legacy`!).
    await assert.rejects(
      f.db.query(
        `INSERT INTO ${s}.links(projection, owner, type, from_type, from_id, to_type, to_id, single_from, single_to)
         VALUES ($1, 'owner-beta', 'Related', 'TestRecord', 'nonexistent-id', 'TestRecord', 'rec-000', false, false)`,
        [projection],
      ),
      (err: { code?: string }) => err.code === '23503',
    );
    await f.db.query(
      `INSERT INTO ${s}.links(projection, owner, type, from_type, from_id, to_type, to_id, single_from, single_to)
       VALUES ($1, 'owner-beta', 'Related', 'TestRecord', 'last-second-row', 'TestRecord', 'rec-000', false, false)`,
      [projection],
    );

    // Verify EIGOS runtime `Objects` reads & writes work seamlessly against the partitioned `objects` table!
    await setGrants(f.db, 'owner-beta', businessGrants(f.model));
    const betaAccess = await Access.load(f.db, { owner: 'owner-beta', scopes: ['ontology:read', 'ontology:write'] });
    const betaObjects = new Objects(f.db, f.model, betaAccess);
    await betaObjects.create({ type: 'TestRecord', id: 'post-cutover-obj' }, { id: 'post-cutover-obj', name: 'Created via Objects API' });
    const readBack = await betaObjects.read({ type: 'TestRecord', id: 'post-cutover-obj' });
    assert.equal(readBack.properties.name, 'Created via Objects API');

    // Step 6c: Post-cutover mutations (INSERT, UPDATE, DELETE) + reverse sync + safe rollback to legacy!
    await f.db.query(
      `UPDATE ${s}.objects SET revision = 4, properties = jsonb_set(properties, '{name}', '"Post-cutover edit"')
       WHERE projection = $1 AND owner = 'owner-alpha' AND type = 'TestRecord' AND id = 'rec-000'`,
      [projection],
    );
    await f.db.query(
      `DELETE FROM ${s}.objects WHERE projection = $1 AND owner = 'owner-gamma' AND type = 'TestRecord' AND id = 'rec-005'`,
      [projection],
    );

    const revSync = await syncReverseChanges(f.db, plan);
    assert(revSync.processedEvents >= 3);
    assert.equal(revSync.deleted, 1);

    // Reconcile active partitioned `objects` against `objects_legacy`: zero drift!
    const revReconcile = await reconcileShadow(f.db, {
      ...plan,
      sourceTable: 'objects',
      targetTable: 'objects_legacy',
    });
    assert.equal(revReconcile.matched, true, JSON.stringify(revReconcile));

    // Roll back cutover and verify every post-cutover insert/update/delete is preserved on restored `objects`.
    const rolled = await rollbackCutover(f.db, { ...plan, lockTimeoutMs: 2000 });
    assert.equal(rolled.status, 'rolled_back');
    assert.equal(rolled.reboundForeignKeys.length, 2);

    const relkindRestored = (await f.db.query<{ relkind: string }>(
      `SELECT c.relkind FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname = $1 AND c.relname = 'objects'`,
      [f.schema],
    )).rows[0]!.relkind;
    assert.equal(relkindRestored, 'r');

    assert.equal(
      (await f.db.query(`SELECT properties->>'name' AS name FROM ${s}.objects WHERE owner = 'owner-beta' AND id = 'post-cutover-obj'`)).rows[0]?.name,
      'Created via Objects API',
    );
    assert.equal(
      (await f.db.query(`SELECT properties->>'name' AS name FROM ${s}.objects WHERE owner = 'owner-alpha' AND id = 'rec-000'`)).rows[0]?.name,
      'Post-cutover edit',
    );
    assert.equal(
      (await f.db.query(`SELECT count(*)::int AS cnt FROM ${s}.objects WHERE owner = 'owner-gamma' AND id = 'rec-005'`)).rows[0]!.cnt,
      0,
    );
  } finally {
    await f.close();
  }
});

test('online-partition supports exported consistent snapshot backfill via withConsistentSnapshot', async () => {
  const f = await fixture();
  try {
    const s = f.db.schema;
    await f.db.query(`
      CREATE TABLE ${s}.snap_items (
        owner text NOT NULL,
        id text NOT NULL,
        version integer NOT NULL,
        PRIMARY KEY (owner, id)
      )
    `);
    for (let i = 0; i < 20; i++) {
      await f.db.query(`INSERT INTO ${s}.snap_items(owner, id, version) VALUES ($1, $2, 1)`, [`owner-${i % 4}`, `item-${String(i).padStart(3, '0')}`]);
    }

    const plan = { table: 'snap_items', partitionKey: 'owner', partitions: 4 };
    await createShadowHashPartitions(f.db, plan);
    await installChangeCapture(f.db, plan);

    await withConsistentSnapshot(f.db, async snapshotId => {
      // Mutate live rows AFTER snapshot export: snapshot backfill must read v1, then replay converges to v2/delete.
      await f.db.query(`UPDATE ${s}.snap_items SET version = 2 WHERE owner = 'owner-0' AND id = 'item-000'`);
      await f.db.query(`DELETE FROM ${s}.snap_items WHERE owner = 'owner-1' AND id = 'item-001'`);
      await f.db.query(`INSERT INTO ${s}.snap_items(owner, id, version) VALUES ('owner-2', 'item-999', 1)`);

      for (;;) {
        const res = await backfillChunk(f.db, { ...plan, chunkSize: 6, snapshotId });
        if (res.done) break;
      }
    });

    // Right after snapshot backfill (before replay), shadow still reflects exact snapshot state (20 rows, v1).
    assert.equal((await f.db.query<{ cnt: number }>(`SELECT count(*)::int AS cnt FROM ${s}.snap_items_shadow`)).rows[0]!.cnt, 20);
    assert.equal((await f.db.query<{ version: number }>(`SELECT version FROM ${s}.snap_items_shadow WHERE owner='owner-0' AND id='item-000'`)).rows[0]!.version, 1);

    // Replay post-snapshot deltas and verify exact reconciliation and cutover.
    const rep = await replayChanges(f.db, plan);
    assert.equal(rep.processedEvents, 3);
    assert.equal(rep.deleted, 1);

    const rec = await reconcileShadow(f.db, plan);
    assert.equal(rec.matched, true);
    assert.equal(rec.sourceRows, 20);

    const cut = await cutoverShadow(f.db, plan);
    assert.equal(cut.status, 'cutover');
  } finally {
    await f.close();
  }
});

test('online-partition enforces RLS on child partitions and never grants direct child-partition access to runtime roles', async () => {
  const f = await fixture();
  const role = 'eigos_part_rls_' + f.schema.slice(-24);
  let rlsDb: Database | undefined;
  try {
    const s = f.db.schema;
    const projection = f.model.projection;

    await f.db.query(`
      CREATE ROLE "${role}" LOGIN PASSWORD 'synthetic-only';
      GRANT USAGE ON SCHEMA ${s} TO "${role}";
      GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${s} TO "${role}";
      GRANT USAGE ON ALL SEQUENCES IN SCHEMA ${s} TO "${role}";
    `);
    await installOwnerIsolation(f.db);

    for (const owner of ['owner-alpha', 'owner-beta', 'owner-gamma']) {
      for (let i = 0; i < 4; i++) {
        const id = `rls-${owner}-${i}`;
        await f.db.query(
          `INSERT INTO ${s}.objects(projection, owner, type, id, revision, properties)
           VALUES ($1, $2, 'TestRecord', $3, 1, $4::jsonb)`,
          [projection, owner, id, JSON.stringify({ id, name: `Secret ${owner} #${i}` })],
        );
      }
    }

    const plan = { table: 'objects', partitionKey: 'owner', partitions: 4 };
    const created = await createShadowHashPartitions(f.db, plan);
    await installChangeCapture(f.db, plan);
    for (;;) {
      const chunk = await backfillChunk(f.db, { ...plan, chunkSize: 10 });
      if (chunk.done) break;
    }
    await replayChanges(f.db, plan);

    const roleUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
    roleUrl.username = role;
    const rls = new Database(roleUrl.href, f.schema, f.db.runtimeId, undefined, true);
    rlsDb = rls;

    // 1. Before cutover: runtime role MUST be denied direct access to every shadow child partition!
    for (const part of created.partitions) {
      await assert.rejects(
        rls.query(`SELECT owner, id FROM ${s}."${part}"`),
        (err: { code?: string }) => err.code === '42501',
        `Restricted role must not have direct SELECT on child partition ${part}`,
      );
    }

    // 2. Cutover and verify parent RLS + assertOwnerIsolation pass seamlessly.
    const cut = await cutoverShadow(f.db, plan);
    assert.equal(cut.status, 'cutover');
    await assertOwnerIsolation(rls);

    // Querying parent `objects` as owner-alpha returns ONLY owner-alpha's 4 rows.
    const parentAlpha = await rls.withOwner('owner-alpha', () =>
      rls.query<{ owner: string; id: string }>(`SELECT owner, id FROM ${s}.objects WHERE projection = $1 ORDER BY id`, [projection]),
    );
    assert.equal(parentAlpha.rows.length, 4);
    assert(parentAlpha.rows.every(r => r.owner === 'owner-alpha'));

    // Querying parent `objects` without an owner context returns 0 rows.
    const parentNone = await rls.query<{ owner: string }>(`SELECT owner FROM ${s}.objects WHERE projection = $1`, [projection]);
    assert.equal(parentNone.rows.length, 0);

    // Direct child queries are still permission-denied after cutover.
    for (const part of created.partitions) {
      await assert.rejects(
        rls.withOwner('owner-alpha', () => rls.query(`SELECT owner, id FROM ${s}."${part}"`)),
        (err: { code?: string }) => err.code === '42501',
        `Restricted role must not have direct access to child partition ${part} after cutover`,
      );
    }

    // 3. Defense-in-depth: even if an admin later runs broad GRANT ALL TABLES IN SCHEMA to the runtime role,
    // child partitions STILL have RLS + restrictive policies installed and NEVER leak other owners' rows!
    await f.db.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${s} TO "${role}"`);

    const childRowsWithoutOwner: string[] = [];
    const childAlphaRows: Array<{ owner: string; id: string }> = [];
    for (const part of created.partitions) {
      const noOwnerRes = await rls.query<{ owner: string }>(`SELECT owner FROM ${s}."${part}"`);
      for (const r of noOwnerRes.rows) childRowsWithoutOwner.push(r.owner);

      const alphaRes = await rls.withOwner('owner-alpha', () =>
        rls.query<{ owner: string; id: string }>(`SELECT owner, id FROM ${s}."${part}"`),
      );
      for (const r of alphaRes.rows) childAlphaRows.push(r);

      // Cross-owner UPDATE / DELETE through child partition must affect 0 rows.
      const crossDel = await rls.withOwner('owner-alpha', () =>
        rls.query(`DELETE FROM ${s}."${part}" WHERE owner = 'owner-beta'`),
      );
      assert.equal(crossDel.rowCount, 0);
    }
    assert.equal(childRowsWithoutOwner.length, 0, 'Direct child query without eigos.owner must return 0 rows');
    assert.equal(childAlphaRows.length, 4, 'Direct child queries with owner-alpha must see only owner-alpha rows');
    assert(childAlphaRows.every(r => r.owner === 'owner-alpha'), 'Child RLS must never leak another owner');

    // Cross-owner INSERT directly into the child partition matching owner-beta must fail RLS WITH CHECK (42501).
    const betaPart = (await f.db.query<{ part: string }>(
      `SELECT tableoid::regclass::text AS part FROM ${s}.objects WHERE owner = 'owner-beta' LIMIT 1`,
    )).rows[0]!.part;
    await assert.rejects(
      rls.withOwner('owner-alpha', () =>
        rls.query(
          `INSERT INTO ${betaPart}(projection, owner, type, id, revision, properties)
           VALUES ($1, 'owner-beta', 'TestRecord', 'forged', 1, '{"id":"forged","name":"Forged"}'::jsonb)`,
          [projection],
        ),
      ),
      (err: { code?: string }) => err.code === '42501',
    );
  } finally {
    await rlsDb?.close();
    await f.db.query(`DROP OWNED BY "${role}"; DROP ROLE IF EXISTS "${role}"`).catch(() => {});
    await f.close();
  }
});

test('online-partition preserves GENERATED ALWAYS AS IDENTITY values and sequence monotonicity on change_commits across backfill, snapshot, replay, cutover, and rollback', async () => {
  const f = await fixture();
  try {
    const s = f.db.schema;

    // Seed real `change_commits` rows (commit_seq bigint GENERATED ALWAYS AS IDENTITY, PK (owner, xact)).
    const initialOwners = ['owner-a', 'owner-b', 'owner-c'];
    for (let round = 0; round < 3; round++) {
      for (const owner of initialOwners) {
        await f.db.transaction(async client => {
          await client.query(`INSERT INTO ${s}.change_commits(owner, xact) VALUES ($1, pg_current_xact_id())`, [owner]);
        });
      }
    }

    const beforeRows = (await f.db.query<{ owner: string; xact: string; commit_seq: string }>(
      `SELECT owner, xact::text, commit_seq::text FROM ${s}.change_commits ORDER BY commit_seq ASC`,
    )).rows;
    assert.equal(beforeRows.length, 9);

    const plan = { table: 'change_commits', partitionKey: 'owner', partitions: 4 };
    await createShadowHashPartitions(f.db, plan);
    await installChangeCapture(f.db, plan);

    // Single-transaction chunked backfill with concurrent insert/update/delete on GENERATED ALWAYS AS IDENTITY table.
    let chunks = 0;
    let mutated = false;
    for (;;) {
      const res = await backfillChunk(f.db, { ...plan, chunkSize: 4 });
      chunks++;
      if (chunks === 1 && !mutated) {
        mutated = true;
        // Insert new row during backfill.
        await f.db.transaction(async client => {
          await client.query(`INSERT INTO ${s}.change_commits(owner, xact) VALUES ('owner-0-early', pg_current_xact_id())`);
        });
        // Update timestamp on an already-copied row (exercises ON CONFLICT DO UPDATE with GENERATED ALWAYS AS IDENTITY).
        await f.db.query(
          `UPDATE ${s}.change_commits SET committed_at = committed_at + interval '1 second'
           WHERE owner = $1 AND xact = $2::xid8`,
          [beforeRows[0]!.owner, beforeRows[0]!.xact],
        );
        // Delete one row to exercise replay DELETE.
        await f.db.query(
          `DELETE FROM ${s}.change_commits WHERE owner = $1 AND xact = $2::xid8`,
          [beforeRows[1]!.owner, beforeRows[1]!.xact],
        );
      }
      if (res.done) break;
    }

    const rep = await replayChanges(f.db, plan);
    assert(rep.processedEvents >= 3);
    assert.equal(rep.deleted, 1);

    const rec = await reconcileShadow(f.db, plan);
    assert.equal(rec.matched, true, JSON.stringify(rec));

    // Verify exact commit_seq numbers were preserved (not renumbered!).
    const srcSeqs = (await f.db.query<{ owner: string; xact: string; commit_seq: string }>(
      `SELECT owner, xact::text, commit_seq::text FROM ${s}.change_commits ORDER BY owner, xact`,
    )).rows;
    const shdSeqs = (await f.db.query<{ owner: string; xact: string; commit_seq: string }>(
      `SELECT owner, xact::text, commit_seq::text FROM ${s}.change_commits_shadow ORDER BY owner, xact`,
    )).rows;
    assert.deepEqual(shdSeqs, srcSeqs);
    const maxSeqBeforeCutover = Math.max(...srcSeqs.map(r => Number(r.commit_seq)));

    // Cutover to partitioned `change_commits` and verify post-cutover inserts advance commit_seq monotonically!
    const cut = await cutoverShadow(f.db, plan);
    assert.equal(cut.status, 'cutover');

    const postCutoverSeq = await f.db.transaction(async client => {
      const r = await client.query<{ commit_seq: string }>(
        `INSERT INTO ${s}.change_commits(owner, xact) VALUES ('owner-a', pg_current_xact_id()) RETURNING commit_seq::text`,
      );
      return Number(r.rows[0]!.commit_seq);
    });
    assert(
      postCutoverSeq > maxSeqBeforeCutover,
      `Expected post-cutover commit_seq (${postCutoverSeq}) > max pre-cutover (${maxSeqBeforeCutover})`,
    );

    // Reverse sync + rollback preserves post-cutover identity value and keeps legacy sequence monotonic!
    const rev = await syncReverseChanges(f.db, plan);
    assert(rev.processedEvents >= 1);
    const rolled = await rollbackCutover(f.db, plan);
    assert.equal(rolled.status, 'rolled_back');

    const postRollbackSeq = await f.db.transaction(async client => {
      const r = await client.query<{ commit_seq: string }>(
        `INSERT INTO ${s}.change_commits(owner, xact) VALUES ('owner-a', pg_current_xact_id()) RETURNING commit_seq::text`,
      );
      return Number(r.rows[0]!.commit_seq);
    });
    assert(
      postRollbackSeq > postCutoverSeq,
      `Expected post-rollback commit_seq (${postRollbackSeq}) > post-cutover (${postCutoverSeq})`,
    );

    // Also verify exported consistent snapshot backfill path on a table with GENERATED ALWAYS AS IDENTITY!
    await f.db.query(`
      CREATE TABLE ${s}.identity_snap (
        owner text NOT NULL,
        id bigint GENERATED ALWAYS AS IDENTITY,
        label text NOT NULL,
        PRIMARY KEY (owner, id)
      )
    `);
    for (let i = 0; i < 10; i++) {
      await f.db.query(`INSERT INTO ${s}.identity_snap(owner, label) VALUES ($1, $2)`, [`owner-${i % 3}`, `row-${i}`]);
    }
    const snapPlan = { table: 'identity_snap', partitionKey: 'owner', partitions: 4 };
    await createShadowHashPartitions(f.db, snapPlan);
    await installChangeCapture(f.db, snapPlan);
    await withConsistentSnapshot(f.db, async snapshotId => {
      await f.db.query(`INSERT INTO ${s}.identity_snap(owner, label) VALUES ('owner-0', 'after-snap')`);
      for (;;) {
        const res = await backfillChunk(f.db, { ...snapPlan, chunkSize: 3, snapshotId });
        if (res.done) break;
      }
    });
    await replayChanges(f.db, snapPlan);
    const snapRec = await reconcileShadow(f.db, snapPlan);
    assert.equal(snapRec.matched, true, JSON.stringify(snapRec));
    assert.equal(snapRec.sourceRows, 11);
  } finally {
    await f.close();
  }
});

test('online-partition ignores a concurrent schema drop and leaves an unused identity uncalled', async () => {
  const f = await fixture();
  const other = await f.db.pool.connect();
  const unrelated = f.schema + '_concurrent';
  try {
    const plan = { table: 'empty_items', partitionKey: 'owner', partitions: 2, lockTimeoutMs: 500 };
    await f.db.query(`CREATE TABLE ${f.db.schema}.empty_items (
      owner text NOT NULL, id bigint GENERATED ALWAYS AS IDENTITY, PRIMARY KEY (owner, id)
    )`);
    await createShadowHashPartitions(f.db, plan);
    await installChangeCapture(f.db, plan);
    assert.equal((await backfillChunk(f.db, plan)).done, true);
    await other.query(`CREATE SCHEMA ${unrelated};
      CREATE TABLE ${unrelated}.scratch (id bigint GENERATED ALWAYS AS IDENTITY)`);
    // Hold the unrelated sequence's drop lock through cutover. A database-wide
    // sequence scan will wait on this lock even though the two tables share nothing.
    await other.query(`BEGIN; DROP SCHEMA ${unrelated} CASCADE`);
    const cut = await cutoverShadow(f.db, plan);
    await other.query('COMMIT');
    assert.equal(cut.status, 'cutover');
    const first = await f.db.query(`INSERT INTO ${f.db.schema}.empty_items (owner) VALUES ('first') RETURNING id`);
    assert.equal(first.rows[0]!.id, '1');
  } finally {
    await other.query('ROLLBACK');
    await other.query(`DROP SCHEMA IF EXISTS ${unrelated} CASCADE`);
    other.release();
    await f.close();
  }
});
