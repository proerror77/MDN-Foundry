import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { profileDatabase, type DatabaseProfile } from '../packages/core/database-profile.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants, syncAccountGrants } from '../packages/runtime/access.js';
import { Accounts } from '../packages/runtime/accounts.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import { Governance } from '../packages/runtime/governance.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { objectPolicySchema } from '../packages/runtime/security.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { Worker } from '../apps/worker/worker.js';
import { fixture, platformRuntime, principal } from './platform-fixture.js';

const property = (required = true) => ({ description: 'Property', schema: { type: 'string' }, required });

test('Database.transaction compresses handshake RTT, preserves lock_timeout and REPEATABLE READ, and honors role options', async () => {
  const f = await fixture();
  const role = 'eigos_tx_role_' + f.schema.slice(-24);
  let limited: Database | undefined;
  let rlsDb: Database | undefined;
  try {
    // 1. Standard transaction: BEGIN + body + COMMIT = 3 statements (no extra SET LOCAL lock_timeout RTT)
    const captured: string[] = [];
    const origQuery = f.db.query.bind(f.db);
    f.db.query = (async (text: string, values?: unknown[], client?: any) => {
      captured.push(text);
      return origQuery(text, values, client);
    }) as typeof f.db.query;
    let lockTimeout = '';
    try {
      const count = await f.db.measureQueries(async queries => {
        await f.db.transaction(async client => {
          await f.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
          lockTimeout = String((await f.db.query<{ lt: string }>("SELECT current_setting('lock_timeout') AS lt", [], client)).rows[0]!.lt);
        });
        return queries();
      });
      // BEGIN, SET TRANSACTION ISOLATION LEVEL, SELECT lock_timeout, COMMIT = 4 (previously 5 with SET LOCAL lock_timeout)
      assert.equal(count, 4);
      assert.equal(lockTimeout, '2s');
      assert(!captured.some(sql => /SET LOCAL lock_timeout/i.test(sql)), 'transaction() should rely on session lock_timeout');
    } finally {
      f.db.query = origQuery;
    }

    // 2. Owner-isolated transaction: BEGIN + SET LOCAL eigos.owner merged into 1 RTT, REPEATABLE READ still valid
    await f.db.query(`CREATE ROLE "${role}" LOGIN PASSWORD 'synthetic-only';
      GRANT USAGE ON SCHEMA ${f.db.schema} TO "${role}";
      GRANT SELECT,INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA ${f.db.schema} TO "${role}";
      GRANT USAGE ON ALL SEQUENCES IN SCHEMA ${f.db.schema} TO "${role}"`);
    await installOwnerIsolation(f.db);

    const roleUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
    roleUrl.username = role;
    rlsDb = new Database(roleUrl.href, f.schema, f.db.runtimeId, undefined, true);
    await assertOwnerIsolation(rlsDb);

    const rlsStmts: string[] = [];
    const origRlsQuery = rlsDb.query.bind(rlsDb);
    rlsDb.query = (async (text: string, values?: unknown[], client?: any) => {
      rlsStmts.push(text);
      return origRlsQuery(text, values, client);
    }) as typeof rlsDb.query;
    try {
      const rlsResult = await rlsDb.withOwner(principal.owner, () =>
        rlsDb!.measureQueries(async queries => {
          const row = await rlsDb!.transaction(async client => {
            await rlsDb!.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
            return (await rlsDb!.query<{ owner: string; lt: string }>(
              "SELECT current_setting('eigos.owner', true) AS owner, current_setting('lock_timeout') AS lt",
              [],
              client,
            )).rows[0]!;
          });
          return { row, statements: queries() };
        }),
      );
      assert.equal(rlsResult.row.owner, principal.owner);
      assert.equal(rlsResult.row.lt, '2s');
      assert.equal(rlsResult.statements, 4); // BEGIN+SET LOCAL, SET TX ISOLATION, SELECT, COMMIT
      assert.match(rlsStmts[0]!, /^BEGIN; SET LOCAL eigos\.owner TO /);
    } finally {
      rlsDb.query = origRlsQuery;
    }

    // 3. Connection string with ?options=-c role=... keeps BOTH role and session lock_timeout=2s
    const optUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
    optUrl.searchParams.set('options', '-c role=' + role);
    limited = new Database(optUrl.href, f.schema);
    const roleCheck = (await limited.query<{ u: string; lt: string }>(
      "SELECT current_user AS u, current_setting('lock_timeout') AS lt",
    )).rows[0]!;
    assert.equal(roleCheck.u, role);
    assert.equal(roleCheck.lt, '2s');

    // 4. Session lock_timeout actually enforces 55P03 and charges profile.lockTimeouts
    let acquired!: () => void;
    let release!: () => void;
    const locked = new Promise<void>(resolve => { acquired = resolve; });
    const released = new Promise<void>(resolve => { release = resolve; });
    const lockKey = f.db.lockKey('perf-test-lock-timeout', 'key');
    const holder = f.db.transaction(async client => {
      await f.db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))', [lockKey], client);
      acquired();
      await released;
    });
    await locked;
    let waiterProfile!: DatabaseProfile;
    try {
      await assert.rejects(
        profileDatabase(async profile => {
          waiterProfile = profile;
          await f.db.transaction(client =>
            f.db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))', [lockKey], client),
          );
        }),
        (err: { code?: string }) => err.code === '55P03',
      );
    } finally {
      release();
      await holder;
    }
    assert.equal(waiterProfile.lockTimeouts, 1);
  } finally {
    await limited?.close();
    await rlsDb?.close();
    await f.db.query(`DROP OWNED BY "${role}"; DROP ROLE IF EXISTS "${role}"`).catch(() => {});
    await f.close();
  }
});

test('Database.readQuery defaults to strong cross-process freshness and supports explicit causal opt-in with safe replica fallback', async () => {
  const f = await fixture();
  const role = 'eigos_rq_role_' + f.schema.slice(-24);
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const strongDb = new Database(url, f.schema, f.db.runtimeId, url, false);
  const prevConsistency = process.env.EIGOS_READ_REPLICA_CONSISTENCY;
  let causalEnvDb: Database | undefined;
  let rlsDb: Database | undefined;
  try {
    await new Objects(f.db, f.model, f.access).create({ type: 'TestRecord', id: 'seed-1' }, { id: 'seed-1', name: 'Seed' });

    // --- Part A: Default strong cross-process freshness (Worker writes -> Gateway reads on replica) ---
    assert.equal(strongDb.readReplicaConsistency, 'strong');
    let strongPrimaryQueries = 0;
    let strongPrimaryIdentityReads = 0;
    let strongPrimaryLsnReads = 0;
    const origStrongPoolQuery = strongDb.pool.query.bind(strongDb.pool);
    (strongDb.pool as any).query = (...args: any[]) => {
      const text = typeof args[0] === 'string' ? args[0] : args[0]?.text ?? '';
      strongPrimaryQueries++;
      if (text.includes('storage_identity')) strongPrimaryIdentityReads++;
      if (text.includes('pg_current_wal_lsn')) strongPrimaryLsnReads++;
      return (origStrongPoolQuery as any)(...args);
    };

    // 1. First default readQuery fetches (id, pg_current_wal_lsn) once and caches storage_identity.id
    const sFirst = await strongDb.readQuery<{ id: string }>(`SELECT id FROM ${strongDb.schema}.objects WHERE projection=$1 AND type='TestRecord'`, [f.model.projection]);
    assert.deepEqual(sFirst.rows.map(r => r.id), ['seed-1']);
    assert.equal(strongPrimaryIdentityReads, 1);
    assert.equal(strongPrimaryLsnReads, 1);

    // 2. Subsequent default readQuery calls query ONLY pg_current_wal_lsn() on primary (no storage_identity table scan!)
    strongPrimaryQueries = 0;
    strongPrimaryIdentityReads = 0;
    strongPrimaryLsnReads = 0;
    for (let i = 0; i < 3; i++) {
      const res = await strongDb.readQuery<{ id: string }>(`SELECT id FROM ${strongDb.schema}.objects WHERE projection=$1 AND type='TestRecord'`, [f.model.projection]);
      assert.equal(res.rows.length, 1);
    }
    assert.equal(strongPrimaryIdentityReads, 0, 'Cached storage_identity.id must avoid repeated primary storage_identity table reads');
    assert.equal(strongPrimaryLsnReads, 3, 'Default strong mode must read primary WAL LSN for cross-process freshness');

    // 3. Separate process (f.db = Worker) commits a write; strongDb (= Gateway, empty local watermarks) sees lagging replica and falls back to primary!
    await new Objects(f.db, f.model, f.access).create({ type: 'TestRecord', id: 'worker-written-1' }, { id: 'worker-written-1', name: 'Worker Write' });
    let strongLagFallbacks = 0;
    const origStrongPrimaryConnect = strongDb.pool.connect.bind(strongDb.pool);
    (strongDb.pool as any).connect = (...args: any[]) => {
      if (args.length === 0) strongLagFallbacks++;
      return (origStrongPrimaryConnect as any)(...args);
    };
    const origStrongReplicaConnect = strongDb.queryPool!.connect.bind(strongDb.queryPool!);
    (strongDb.queryPool as any).connect = async () => {
      const client = await origStrongReplicaConnect();
      const origQ = client.query.bind(client);
      (client as any).query = (...args: any[]) => {
        const text = typeof args[0] === 'string' ? args[0] : args[0]?.text ?? '';
        if (text.includes('pg_last_wal_replay_lsn')) {
          return Promise.resolve({ rows: [{ id: 'ignored', current: false }], rowCount: 1 });
        }
        return (origQ as any)(...args);
      };
      const origR = client.release.bind(client);
      client.release = (...args: any[]) => { client.query = origQ; client.release = origR; return origR(...args); };
      return client;
    };
    try {
      const crossProcRes = await strongDb.readQuery<{ id: string; ro: string }>(
        `SELECT id, current_setting('transaction_read_only') AS ro FROM ${strongDb.schema}.objects WHERE projection=$1 AND id='worker-written-1'`,
        [f.model.projection],
      );
      assert.equal(crossProcRes.rows.length, 1);
      assert.equal(crossProcRes.rows[0]!.ro, 'on');
      assert.equal(strongLagFallbacks, 1, 'Default strong mode must detect lagging replica after cross-process write and fall back to primary');
    } finally {
      (strongDb.pool as any).connect = origStrongPrimaryConnect;
      (strongDb.queryPool as any).connect = origStrongReplicaConnect;
    }

    // 4. Per-call explicit opt-in { consistency: 'causal' } on a default strong Database hits ZERO primary queries!
    strongPrimaryQueries = 0;
    const optInCausalRes = await strongDb.readQuery<{ id: string }>(
      `SELECT id FROM ${strongDb.schema}.objects WHERE projection=$1 AND id='worker-written-1'`,
      [f.model.projection],
      strongDb.pool,
      { consistency: 'causal' },
    );
    assert.equal(optInCausalRes.rows[0]!.id, 'worker-written-1');
    assert.equal(strongPrimaryQueries, 0, 'Explicit { consistency: "causal" } must skip primary LSN probe');

    // --- Part B: Explicit EIGOS_READ_REPLICA_CONSISTENCY=causal mode ---
    process.env.EIGOS_READ_REPLICA_CONSISTENCY = 'causal';
    causalEnvDb = new Database(url, f.schema, f.db.runtimeId, url, false);
    assert.equal(causalEnvDb.readReplicaConsistency, 'causal');
    const db = causalEnvDb;

    let primaryPoolQueries = 0;
    let primaryStorageIdentityChecks = 0;
    const origPoolQuery = db.pool.query.bind(db.pool);
    (db.pool as any).query = (...args: any[]) => {
      const text = typeof args[0] === 'string' ? args[0] : args[0]?.text ?? '';
      primaryPoolQueries++;
      if (text.includes('storage_identity')) primaryStorageIdentityChecks++;
      return (origPoolQuery as any)(...args);
    };

    // 1. First causal readQuery caches storage_identity.id from primary once
    const firstRead = await db.readQuery<{ id: string }>(`SELECT id FROM ${db.schema}.objects WHERE projection=$1 AND type='TestRecord' ORDER BY id`, [f.model.projection]);
    assert.deepEqual(firstRead.rows.map(r => r.id), ['seed-1', 'worker-written-1']);
    assert.equal(primaryStorageIdentityChecks, 1);

    // 2. Subsequent causal readQuery calls hit ZERO primary queries (100% offloaded to replica!)
    primaryPoolQueries = 0;
    for (let i = 0; i < 5; i++) {
      const res = await db.readQuery<{ id: string }>(`SELECT id FROM ${db.schema}.objects WHERE projection=$1 AND type='TestRecord'`, [f.model.projection]);
      assert.equal(res.rows.length, 2);
    }
    assert.equal(primaryPoolQueries, 0, 'Steady-state causal reads must not query the primary pool');

    // 3. Write transaction captures post-commit LSN in the same COMMIT RTT; causal readQuery verifies on replica with 0 primary queries
    const graph = new Objects(db, f.model, await Access.load(db, principal));
    await graph.create({ type: 'TestRecord', id: 'written-1' }, { id: 'written-1', name: 'Written' });
    primaryPoolQueries = 0;
    let replicaLsnChecks = 0;
    const origQueryConnect = db.queryPool!.connect.bind(db.queryPool!);
    const wrapReplicaConnect = (overrideReplica?: (sql: string) => { id?: string; current?: boolean } | undefined) => {
      (db.queryPool as any).connect = async () => {
        const client = await origQueryConnect();
        const origClientQuery = client.query.bind(client);
        (client as any).query = (...args: any[]) => {
          const text = typeof args[0] === 'string' ? args[0] : args[0]?.text ?? '';
          if (text.includes('pg_last_wal_replay_lsn')) replicaLsnChecks++;
          if (overrideReplica && (text.includes('storage_identity') || text.includes('pg_last_wal_replay_lsn'))) {
            const fake = overrideReplica(text);
            if (fake) return Promise.resolve({ rows: [fake], rowCount: 1 });
          }
          return (origClientQuery as any)(...args);
        };
        const origRelease = client.release.bind(client);
        client.release = (...args: any[]) => {
          client.query = origClientQuery;
          client.release = origRelease;
          return origRelease(...args);
        };
        return client;
      };
    };
    wrapReplicaConnect();
    try {
      const afterWrite = await db.readQuery<{ id: string }>(
        `SELECT id FROM ${db.schema}.objects WHERE projection=$1 AND type='TestRecord' ORDER BY id`,
        [f.model.projection],
      );
      assert.deepEqual(afterWrite.rows.map(r => r.id), ['seed-1', 'worker-written-1', 'written-1']);
      assert.equal(primaryPoolQueries, 0, 'Causal watermark check must run on replica without hitting primary');
      assert.equal(replicaLsnChecks, 1, 'First read after write verifies replica WAL replay LSN');

      // Satisfied watermark was cleared -> next read skips even the replica LSN check!
      const secondAfterWrite = await db.readQuery<{ id: string }>(
        `SELECT id FROM ${db.schema}.objects WHERE projection=$1 AND type='TestRecord' ORDER BY id`,
        [f.model.projection],
      );
      assert.deepEqual(secondAfterWrite.rows.map(r => r.id), ['seed-1', 'worker-written-1', 'written-1']);
      assert.equal(replicaLsnChecks, 1, 'Cleared watermark should not trigger redundant LSN checks');

      // 4. Simulated lagging replica (current: false) transparently falls back to primary read-only tx
      db.recordWriteWatermark('FFFFFFFF/FFFFFFFF');
      let primaryConnects = 0;
      const origPrimaryConnect = db.pool.connect.bind(db.pool);
      (db.pool as any).connect = async () => {
        primaryConnects++;
        return origPrimaryConnect();
      };
      wrapReplicaConnect(() => ({ id: 'ignored', current: false }));
      try {
        const fallbackRes = await db.readQuery<{ id: string; ro: string }>(
          `SELECT id, current_setting('transaction_read_only') AS ro FROM ${db.schema}.objects WHERE projection=$1 AND id='written-1'`,
          [f.model.projection],
        );
        assert.equal(fallbackRes.rows.length, 1);
        assert.equal(fallbackRes.rows[0]!.ro, 'on');
        assert.equal(primaryConnects, 1, 'Lagging replica must fall back to primary read-only transaction');
      } finally {
        (db.pool as any).connect = origPrimaryConnect;
      }

      // 5. Simulated storage_identity mismatch on a fresh Database falls back to primary
      const mismatchDb = new Database(url, f.schema, f.db.runtimeId, url, false, undefined, 'causal');
      let mismatchFallbacks = 0;
      const origMismatchPrimaryConnect = mismatchDb.pool.connect.bind(mismatchDb.pool);
      const origMismatchReplicaConnect = mismatchDb.queryPool!.connect.bind(mismatchDb.queryPool!);
      (mismatchDb.pool as any).connect = (...args: any[]) => {
        if (args.length === 0) mismatchFallbacks++;
        return (origMismatchPrimaryConnect as any)(...args);
      };
      (mismatchDb.queryPool as any).connect = async () => {
        const client = await origMismatchReplicaConnect();
        const origQ = client.query.bind(client);
        (client as any).query = (...args: any[]) => {
          const text = typeof args[0] === 'string' ? args[0] : args[0]?.text ?? '';
          if (text.includes('storage_identity')) {
            return Promise.resolve({ rows: [{ id: '00000000-0000-0000-0000-000000000000', current: true }], rowCount: 1 });
          }
          return (origQ as any)(...args);
        };
        const origR = client.release.bind(client);
        client.release = (...args: any[]) => { client.query = origQ; client.release = origR; return origR(...args); };
        return client;
      };
      try {
        const res = await mismatchDb.readQuery<{ id: string }>(`SELECT id FROM ${db.schema}.objects WHERE projection=$1 AND id='seed-1'`, [f.model.projection]);
        assert.equal(res.rows[0]!.id, 'seed-1');
        assert.equal(mismatchFallbacks, 1, 'Storage identity mismatch must fall back to primary');
      } finally {
        await mismatchDb.close();
      }
    } finally {
      (db.queryPool as any).connect = origQueryConnect;
    }

    // 6. Read-only enforcement (SQLSTATE 25006) even if pooler resets default_transaction_read_only, and after queryPool.end()
    await db.queryPool!.query('SET default_transaction_read_only=off');
    assert.equal((await db.readQuery<{ v: string }>("SELECT current_setting('transaction_read_only') AS v")).rows[0]!.v, 'on');
    await assert.rejects(db.readQuery(`DELETE FROM ${db.schema}.objects`), /read-only/);

    // Direct non-tx write sets pending watermark, resolved cleanly on next causal readQuery
    await db.query(
      `INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties) VALUES($1,$2,'TestRecord','direct-1',$3)`,
      [f.model.projection, principal.owner, { id: 'direct-1', name: 'Direct' }],
    );
    const afterDirect = await db.readQuery<{ id: string }>(`SELECT id FROM ${db.schema}.objects WHERE projection=$1 AND id='direct-1'`, [f.model.projection]);
    assert.equal(afterDirect.rows[0]!.id, 'direct-1');

    // Explicit { consistency: 'strong' } overrides causal env default and checks primary WAL LSN
    primaryPoolQueries = 0;
    const strongRes = await db.readQuery<{ ro: string }>("SELECT current_setting('transaction_read_only') AS ro", [], db.pool, { consistency: 'strong' });
    assert.equal(strongRes.rows[0]!.ro, 'on');
    assert.equal(primaryPoolQueries, 1, 'Explicit strong override on causal Database must check primary WAL LSN');

    // 7. Per-owner causal isolation under ownerIsolation: Owner A write does not force Owner B replica LSN check
    await f.db.query(`CREATE ROLE "${role}" LOGIN PASSWORD 'synthetic-only';
      GRANT USAGE ON SCHEMA ${f.db.schema} TO "${role}";
      GRANT SELECT,INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA ${f.db.schema} TO "${role}";
      GRANT USAGE ON ALL SEQUENCES IN SCHEMA ${f.db.schema} TO "${role}"`);
    await installOwnerIsolation(f.db);
    const roleUrl = new URL(url);
    roleUrl.username = role;
    rlsDb = new Database(roleUrl.href, f.schema, f.db.runtimeId, roleUrl.href, true, undefined, 'causal');
    await assertOwnerIsolation(rlsDb);

    const ownerB = { ...principal, owner: 'owner-b-causal' };
    await setGrants(f.db, ownerB.owner, businessGrants(f.model));
    await rlsDb.withOwner(ownerB.owner, async () => {
      await new Objects(rlsDb!, f.model, await Access.load(rlsDb!, ownerB)).create({ type: 'TestRecord', id: 'b-1' }, { id: 'b-1', name: 'B1' });
      // Warm replica identity + clear owner B's watermark
      await rlsDb!.readQuery(`SELECT id FROM ${rlsDb!.schema}.objects WHERE projection=$1`, [f.model.projection]);
    });
    // Now Owner A writes; Owner B's causal readQuery should NOT trigger pg_last_wal_replay_lsn check!
    await rlsDb.withOwner(principal.owner, async () => {
      await new Objects(rlsDb!, f.model, await Access.load(rlsDb!, principal)).create({ type: 'TestRecord', id: 'a-1' }, { id: 'a-1', name: 'A1' });
    });
    let ownerBLsnChecks = 0;
    let ownerALsnChecks = 0;
    const origRlsConnect = rlsDb.queryPool!.connect.bind(rlsDb.queryPool!);
    let currentOwnerTrack = '';
    (rlsDb.queryPool as any).connect = async () => {
      const client = await origRlsConnect();
      const origQ = client.query.bind(client);
      (client as any).query = (...args: any[]) => {
        const text = typeof args[0] === 'string' ? args[0] : args[0]?.text ?? '';
        if (text.includes('pg_last_wal_replay_lsn')) {
          if (currentOwnerTrack === ownerB.owner) ownerBLsnChecks++;
          if (currentOwnerTrack === principal.owner) ownerALsnChecks++;
        }
        return (origQ as any)(...args);
      };
      const origR = client.release.bind(client);
      client.release = (...args: any[]) => { client.query = origQ; client.release = origR; return origR(...args); };
      return client;
    };
    currentOwnerTrack = ownerB.owner;
    const bRows = await rlsDb.withOwner(ownerB.owner, () =>
      rlsDb!.readQuery<{ id: string }>(`SELECT id FROM ${rlsDb!.schema}.objects WHERE projection=$1`, [f.model.projection]),
    );
    assert.deepEqual(bRows.rows.map(r => r.id), ['b-1']);
    assert.equal(ownerBLsnChecks, 0, 'Owner A write must not trigger LSN check for Owner B');

    currentOwnerTrack = principal.owner;
    const aRows = await rlsDb.withOwner(principal.owner, () =>
      rlsDb!.readQuery<{ id: string }>(`SELECT id FROM ${rlsDb!.schema}.objects WHERE projection=$1 AND id='a-1'`, [f.model.projection]),
    );
    assert.deepEqual(aRows.rows.map(r => r.id), ['a-1']);
    assert.equal(ownerALsnChecks, 1, 'Owner A read after Owner A write must verify Owner A watermark');

    // Pool closed fallback still enforces read-only
    await db.queryPool!.end();
    assert.equal((await db.readQuery<{ id: string }>(`SELECT id FROM ${db.schema}.objects WHERE projection=$1 AND id='seed-1'`, [f.model.projection])).rows[0]!.id, 'seed-1');
    await assert.rejects(db.readQuery(`DELETE FROM ${db.schema}.objects`), /read-only/);
  } finally {
    if (prevConsistency === undefined) delete process.env.EIGOS_READ_REPLICA_CONSISTENCY;
    else process.env.EIGOS_READ_REPLICA_CONSISTENCY = prevConsistency;
    await rlsDb?.close();
    await causalEnvDb?.pool.end().catch(() => {});
    await strongDb.close().catch(() => {});
    await f.db.query(`DROP OWNED BY "${role}"; DROP ROLE IF EXISTS "${role}"`).catch(() => {});
    await f.close();
  }
});

test('Access security_epoch versioned cache reduces DB load and immediately invalidates on direct SQL mutations across all security tables, cross-process, rollback, and restricted roles', async () => {
  const f = await fixture();
  const secondDb = new Database(process.env.EIGOS_TEST_DATABASE_URL!, f.schema);
  const role = 'eigos_min_sec_' + f.schema.slice(-24);
  let limitedDb: Database | undefined;
  const notifyClient = new pg.Client({ connectionString: process.env.EIGOS_TEST_DATABASE_URL! });
  try {
    // 1. Verify eigos_bump_security_epoch trigger is attached to all security tables
    const triggers = (await f.db.query<{ table_name: string }>(`
      SELECT c.relname AS table_name
      FROM pg_trigger t
      JOIN pg_class c ON c.oid = t.tgrelid
      JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1 AND t.tgname = 'eigos_bump_security_epoch' AND NOT t.tgisinternal
      ORDER BY c.relname`, [f.schema])).rows.map(r => r.table_name);
    assert.deepEqual(triggers, [
      'accounts',
      'client_clearances',
      'object_policies',
      'on_behalf_of_clients',
      'ontology_resource_projects',
      'property_security',
      'resource_grants',
      'security_memberships',
    ]);

    // 2. Verify cache hit skips heavy 5-subquery jsonb_agg SQL and only runs single-row PK epoch check
    const executedSql: string[] = [];
    const origQuery = f.db.query.bind(f.db);
    f.db.query = (async (text: string, values?: unknown[], client?: any) => {
      executedSql.push(text);
      return origQuery(text, values, client);
    }) as typeof f.db.query;
    try {
      const beforeStats = Access.cacheStats(f.db);
      await Access.load(f.db, principal); // warm cache hit (already loaded in fixture)
      await Access.load(f.db, principal);
      const afterStats = Access.cacheStats(f.db);
      assert(afterStats.hits >= beforeStats.hits + 2, `Expected cache hits, got ${JSON.stringify(afterStats)}`);
      assert.equal(executedSql.filter(s => s.includes('jsonb_agg')).length, 0, 'Warm cache hits must not run 5-subquery jsonb_agg SQL');
      assert.equal(executedSql.filter(s => s.includes('security_epoch')).length, 2);
    } finally {
      f.db.query = origQuery;
    }

    // 3. Verify pg_notify('eigos_security_epoch') is delivered on direct SQL mutation
    await notifyClient.connect();
    const notifications: string[] = [];
    notifyClient.on('notification', msg => { if (msg.channel === 'eigos_security_epoch' && msg.payload) notifications.push(msg.payload); });
    await notifyClient.query('LISTEN eigos_security_epoch');

    // Warm cache on secondDb (simulating a separate process!)
    const crossProc1 = await Access.load(secondDb, principal);
    assert.equal(crossProc1.canRead(f.model, 'TestRecord'), true);
    const crossStatsBefore = Access.cacheStats(secondDb);
    await Access.load(secondDb, principal);
    assert.equal(Access.cacheStats(secondDb).hits, crossStatsBefore.hits + 1);

    // 4a. Direct SQL mutation on resource_grants (from f.db -> immediately visible to secondDb!)
    await f.db.query(`DELETE FROM ${f.db.schema}.resource_grants WHERE subject=$1 AND permission='view_objects'`, [principal.owner]);
    const crossProcRevoked = await Access.load(secondDb, principal);
    assert.equal(crossProcRevoked.canRead(f.model, 'TestRecord'), false, 'Cross-process direct SQL DELETE on resource_grants must invalidate immediately');
    await setGrants(f.db, principal.owner, businessGrants(f.model));
    assert.equal((await Access.load(secondDb, principal)).canRead(f.model, 'TestRecord'), true);

    // 4b. Direct SQL mutation on property_security
    const propAccessBefore = await Access.load(f.db, principal);
    assert.equal(propAccessBefore.hasPropertySecurity(f.model, 'TestRecord', 'name'), false);
    await f.db.query(`INSERT INTO ${f.db.schema}.property_security(ontology,type,property) VALUES('PlatformFixture','TestRecord','name')`);
    const propAccessAfter = await Access.load(f.db, principal);
    assert.equal(propAccessAfter.hasPropertySecurity(f.model, 'TestRecord', 'name'), true);
    await f.db.query(`DELETE FROM ${f.db.schema}.property_security WHERE ontology='PlatformFixture'`);
    assert.equal((await Access.load(f.db, principal)).hasPropertySecurity(f.model, 'TestRecord', 'name'), false);

    // 4c. Direct SQL mutation on object_policies
    const graph = new Objects(f.db, f.model, await Access.load(f.db, principal));
    await graph.create({ type: 'TestRecord', id: 'sec-row' }, { id: 'sec-row', name: 'Secret' });
    await f.db.query(`INSERT INTO ${f.db.schema}.object_policies(ontology,type,policy) VALUES('PlatformFixture','TestRecord',$1)`, [
      objectPolicySchema.parse({ read: { all: [{ op: 'equals', property: 'name', value: 'Public' }] } }),
    ]);
    await assert.rejects(
      new Objects(f.db, f.model, await Access.load(f.db, principal)).read({ type: 'TestRecord', id: 'sec-row' }),
      /policy denied/i,
    );
    await f.db.query(`DELETE FROM ${f.db.schema}.object_policies WHERE ontology='PlatformFixture'`);
    assert.equal((await new Objects(f.db, f.model, await Access.load(f.db, principal)).read({ type: 'TestRecord', id: 'sec-row' })).properties.name, 'Secret');

    // 4d. Direct SQL mutation on security_memberships
    await f.db.query(`INSERT INTO ${f.db.schema}.object_policies(ontology,type,policy) VALUES('PlatformFixture','TestRecord',$1)`, [
      objectPolicySchema.parse({ read: { all: [{ op: 'member', property: 'name' }] } }),
    ]);
    await f.db.query(`INSERT INTO ${f.db.schema}.security_memberships(subject,kind,name) VALUES($1,'group','Secret')`, [principal.owner]);
    assert.equal((await new Objects(f.db, f.model, await Access.load(f.db, principal)).read({ type: 'TestRecord', id: 'sec-row' })).properties.name, 'Secret');
    await f.db.query(`DELETE FROM ${f.db.schema}.security_memberships WHERE subject=$1`, [principal.owner]);
    await assert.rejects(
      new Objects(f.db, f.model, await Access.load(f.db, principal)).read({ type: 'TestRecord', id: 'sec-row' }),
      /policy denied/i,
    );
    await f.db.query(`DELETE FROM ${f.db.schema}.object_policies WHERE ontology='PlatformFixture'`);

    // 4e. Direct SQL mutation on ontology_resource_projects
    const projectOwner = { owner: 'project-editor', scopes: [] };
    await setGrants(f.db, projectOwner.owner, [{ resource: 'PlatformFixture/project/Core', permission: 'edit_definition' }]);
    const gov = new Governance(f.db, f.metadata, f.capabilities);
    await gov.project(f.publisher, { ontology: 'PlatformFixture', id: 'Core', name: 'Core Project' });
    assert.equal((await Access.load(f.db, projectOwner)).allows({ ontology: 'PlatformFixture', permission: 'edit_definition', resource: 'PlatformFixture/object/TestRecord' }), false);
    await f.db.query(`INSERT INTO ${f.db.schema}.ontology_resource_projects(ontology,resource,project) VALUES('PlatformFixture','PlatformFixture/object/TestRecord','Core')`);
    assert.equal((await Access.load(f.db, projectOwner)).allows({ ontology: 'PlatformFixture', permission: 'edit_definition', resource: 'PlatformFixture/object/TestRecord' }), true);
    await f.db.query(`DELETE FROM ${f.db.schema}.ontology_resource_projects WHERE ontology='PlatformFixture'`);
    assert.equal((await Access.load(f.db, projectOwner)).allows({ ontology: 'PlatformFixture', permission: 'edit_definition', resource: 'PlatformFixture/object/TestRecord' }), false);

    // 4f. Direct SQL mutation on accounts (memberAccess = true on Eigos businessOntology)
    const eigosDoc = structuredClone(f.model.document);
    eigosDoc.id = 'Eigos';
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'Eigos', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const eigosMeta = new Metadata(f.db, 'Eigos');
    const eigosModel = await eigosMeta.publish(eigosDoc, platformRuntime(f.db), f.publisher);
    await syncAccountGrants(f.db, eigosModel);
    const memberOwner = 'member-epoch-user';
    const memberPrincipal = { owner: memberOwner, scopes: ['tasks:read', 'tasks:write'], memberAccess: true as const };
    const accounts = new Accounts(f.db, 'open');
    await accounts.provision(memberOwner);
    await accounts.approve(memberOwner);
    await setGrants(f.db, 'account-actions:' + memberOwner, [{ resource: 'Eigos/object/TestRecord', permission: 'view_objects' }]);
    assert.equal((await Access.load(f.db, memberPrincipal)).allows({ ontology: 'Eigos', permission: 'view_objects', resource: 'Eigos/object/TestRecord' }), true);
    // Raw SQL suspend must immediately revoke memberAccess grants!
    await f.db.query(`UPDATE ${f.db.schema}.accounts SET status='suspended' WHERE owner=$1`, [memberOwner]);
    assert.equal((await Access.load(f.db, memberPrincipal)).allows({ ontology: 'Eigos', permission: 'view_objects', resource: 'Eigos/object/TestRecord' }), false);
    await accounts.restore(memberOwner);
    assert.equal((await Access.load(f.db, memberPrincipal)).allows({ ontology: 'Eigos', permission: 'view_objects', resource: 'Eigos/object/TestRecord' }), true);

    // Verify pg_notify fired for this schema
    await delay(30);
    assert(notifications.some(p => p.startsWith(f.schema + ':')), `Expected eigos_security_epoch NOTIFY for ${f.schema}, got ${JSON.stringify(notifications)}`);

    // 5. Uncommitted security revocation + ROLLBACK must NOT pollute shared process cache
    await Access.load(f.db, principal); // ensure warm
    await f.db.transaction(async client => {
      await f.db.query(`DELETE FROM ${f.db.schema}.resource_grants WHERE subject=$1`, [principal.owner], client);
      const insideTx = await Access.load(f.db, principal, client);
      assert.equal(insideTx.canRead(f.model, 'TestRecord'), false, 'Uncommitted DELETE must be visible inside same tx');
      await client.query('ROLLBACK');
      // Re-open empty tx so transaction()'s COMMIT succeeds cleanly
      await client.query('BEGIN');
    });
    assert.equal((await Access.load(f.db, principal)).canRead(f.model, 'TestRecord'), true, 'Rolled-back revocation must not leak into shared cache');

    // 6. Minimal-privilege role (no explicit GRANT on security_epoch) can read Access and update accounts safely
    await f.db.query(`CREATE ROLE "${role}";
      GRANT USAGE ON SCHEMA ${f.db.schema} TO "${role}";
      GRANT SELECT ON ${f.db.schema}.on_behalf_of_clients,${f.db.schema}.client_clearances,${f.db.schema}.resource_grants,${f.db.schema}.property_security,${f.db.schema}.object_policies,${f.db.schema}.security_memberships,${f.db.schema}.ontology_resource_projects,${f.db.schema}.accounts TO "${role}";
      GRANT UPDATE (revoked_at) ON ${f.db.schema}.accounts TO "${role}"`);
    const minUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
    minUrl.searchParams.set('options', '-c role=' + role);
    limitedDb = new Database(minUrl.href, f.schema);
    // Restricted role reads Access (hits security_epoch via PUBLIC SELECT + schema USAGE)
    const remote = { ...memberPrincipal, clientId: 'remote' };
    const label = { sensitivity: 'CONFIDENTIAL' as const, compartments: [] };
    assert.ok((await Access.load(limitedDb, remote)).canSeeModelData(label));
    await f.db.query(`INSERT INTO ${f.db.schema}.client_clearances VALUES ($1,$2)`,
      [remote.clientId, { sensitivity: 'INTERNAL', compartments: [] }]);
    assert.equal((await Access.load(limitedDb, remote)).canSeeModelData(label), false);
    await assert.rejects(limitedDb.query(`DELETE FROM ${f.db.schema}.client_clearances`), { code: '42501' });
    const delegated = { ...principal, clientId: 'delegated' };
    assert.equal((await Access.load(limitedDb, delegated)).canRead(f.model, 'TestRecord'), true);
    await f.db.query(`INSERT INTO ${f.db.schema}.on_behalf_of_clients (client_id, service_owner) VALUES ($1,$2)`,
      [delegated.clientId, 'service-without-grants']);
    assert.equal((await Access.load(limitedDb, delegated)).canRead(f.model, 'TestRecord'), false);
    await assert.rejects(limitedDb.query(`DELETE FROM ${f.db.schema}.on_behalf_of_clients`), { code: '42501' });
    const minAccess = await Access.load(limitedDb, memberPrincipal);
    assert.equal(minAccess.allows({ ontology: 'Eigos', permission: 'view_objects', resource: 'Eigos/object/TestRecord' }), true);
    // Restricted role updates accounts -> SECURITY DEFINER trigger bumps security_epoch without GRANT UPDATE on security_epoch!
    await limitedDb.query(`UPDATE ${f.db.schema}.accounts SET revoked_at=now() WHERE owner=$1`, [memberOwner]);
    const minAfterRevoke = await Access.load(limitedDb, memberPrincipal);
    assert.equal(minAfterRevoke.allows({ ontology: 'Eigos', permission: 'view_objects', resource: 'Eigos/object/TestRecord' }), false);
    // Restricted role CANNOT directly tamper with security_epoch
    await assert.rejects(limitedDb.query(`UPDATE ${f.db.schema}.security_epoch SET epoch=1`), /permission denied/);

    // 7. Access.refreshGroup executes only 1 security_epoch check across multiple cached principals
    const groupUsers = ['grp-u1', 'grp-u2', 'grp-u3'].map(owner => ({ ...principal, owner }));
    for (const u of groupUsers) {
      await setGrants(f.db, u.owner, businessGrants(f.model));
    }
    const instances = await Promise.all(groupUsers.map(u => Access.load(f.db, u)));
    const groupSql: string[] = [];
    const origQ2 = f.db.query.bind(f.db);
    f.db.query = (async (text: string, values?: unknown[], client?: any) => {
      groupSql.push(text);
      return origQ2(text, values, client);
    }) as typeof f.db.query;
    try {
      await f.db.transaction(client => Access.refreshGroup(instances, client));
    } finally {
      f.db.query = origQ2;
    }
    assert.equal(groupSql.filter(s => s.includes('security_epoch')).length, 1, 'refreshGroup should share one epoch check across cached principals');
    assert.equal(groupSql.filter(s => s.includes('jsonb_agg')).length, 0);

    // 8. Cache size is bounded (<= 256 LRU entries)
    for (let i = 0; i < 270; i++) {
      await Access.load(f.db, { owner: `lru-user-${i}`, scopes: [] });
    }
    assert(Access.cacheStats(f.db).size <= 256, `Cache size must stay <= 256, got ${Access.cacheStats(f.db).size}`);
  } finally {
    await notifyClient.end().catch(() => {});
    await limitedDb?.close();
    await secondDb.close();
    await f.db.query(`DROP OWNED BY "${role}"; DROP ROLE IF EXISTS "${role}"`).catch(() => {});
    await f.close();
  }
});

test('Metadata.prepare, validateEditState, and catchUp stream >1200 objects and links across multiple keyset pages with exact fidelity', async () => {
  const f = await fixture();
  try {
    const v1Doc: OntologyDocument = {
      id: 'StreamCopyTest',
      version: '1.0.0',
      objectTypes: [
        {
          apiName: 'Item', displayName: 'Item', description: 'Item', primaryKey: 'id', titleProperty: 'name',
          properties: {
            id: property(),
            name: property(),
            tier: { description: 'Tier', schema: { type: 'string' }, required: false },
          },
          interfaces: {},
        },
        {
          apiName: 'Group', displayName: 'Group', description: 'Group', primaryKey: 'id', titleProperty: 'name',
          properties: { id: property(), name: property() },
          interfaces: {},
        },
      ],
      interfaceTypes: [],
      linkTypes: [
        {
          apiName: 'ItemGroup', description: 'Item to group',
          from: { type: 'Item', name: 'group', cardinality: 'one' },
          to: { type: 'Group', name: 'items', cardinality: 'many' },
        },
      ],
      functionTypes: [],
      actionTypes: [],
      dataSources: [],
    };
    const bindings = assembleRuntime(f.db, [], new Map(), new Map());
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'StreamCopyTest', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const meta = new Metadata(f.db, 'StreamCopyTest');
    const v1 = await meta.publish(v1Doc, bindings, f.publisher);

    // Bulk-insert 1,350 objects across 2 owners + 2 types (1,300 Items + 50 Groups) and 1,300 links (crossing 3 pages of 500!)
    const itemCount = 1300;
    const groupCount = 50;
    await f.db.query(`
      INSERT INTO ${f.db.schema}.objects(projection,owner,type,id,revision,properties)
      SELECT $1, CASE WHEN g % 2 = 0 THEN 'owner-a' ELSE 'owner-b' END, 'Group', 'g-' || lpad(g::text, 4, '0'), 1,
             jsonb_build_object('id', 'g-' || lpad(g::text, 4, '0'), 'name', 'Group ' || g)
      FROM generate_series(1, $2::int) g`, [v1.projection, groupCount]);
    await f.db.query(`
      INSERT INTO ${f.db.schema}.objects(projection,owner,type,id,revision,properties)
      SELECT $1, CASE WHEN i % 2 = 0 THEN 'owner-a' ELSE 'owner-b' END, 'Item', 'item-' || lpad(i::text, 5, '0'), 1,
             jsonb_build_object('id', 'item-' || lpad(i::text, 5, '0'), 'name', 'Item ' || i, 'tier', 'std')
      FROM generate_series(1, $2::int) i`, [v1.projection, itemCount]);
    await f.db.query(`
      INSERT INTO ${f.db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to)
      SELECT $1,
             CASE WHEN i % 2 = 0 THEN 'owner-a' ELSE 'owner-b' END,
             'ItemGroup', 'Item', 'item-' || lpad(i::text, 5, '0'),
             'Group', 'g-' || lpad((((i - 1) % 25) * 2 + CASE WHEN i % 2 = 0 THEN 2 ELSE 1 END)::text, 4, '0'),
             true, false
      FROM generate_series(1, $2::int) i`, [v1.projection, itemCount]);

    // Also insert >600 source_values and >600 object_edits so validateEditState crosses multiple 500-row pages
    await f.db.query(`
      INSERT INTO ${f.db.schema}.source_values(projection,owner,type,id,source,properties,observed_at)
      SELECT $1, CASE WHEN i % 2 = 0 THEN 'owner-a' ELSE 'owner-b' END, 'Item', 'item-' || lpad(i::text, 5, '0'),
             'feed-1', jsonb_build_object('id', 'item-' || lpad(i::text, 5, '0'), 'name', 'Item ' || i, 'tier', 'std'), now()
      FROM generate_series(1, 650) i`, [v1.projection]);
    await f.db.query(`
      INSERT INTO ${f.db.schema}.object_edits(projection,owner,type,id,overrides,deleted,created)
      SELECT $1, CASE WHEN i % 2 = 0 THEN 'owner-a' ELSE 'owner-b' END, 'Item', 'item-' || lpad(i::text, 5, '0'),
             jsonb_build_object('name', jsonb_build_object('value', 'Item ' || i, 'at', now()::text)), false, true
      FROM generate_series(1, 650) i`, [v1.projection]);

    // Capture SQL during prepare() to verify keyset LIMIT pagination is used
    const prepareSql: string[] = [];
    const origQuery = f.db.query.bind(f.db);
    f.db.query = (async (text: string, values?: unknown[], client?: any) => {
      prepareSql.push(text);
      return origQuery(text, values, client);
    }) as typeof f.db.query;
    const v2Doc = structuredClone(v1Doc);
    v2Doc.version = '2.0.0';
    v2Doc.objectTypes[0]!.properties.note = { description: 'Optional v2 field', schema: { type: 'string' }, required: false };
    let v2: Awaited<ReturnType<Metadata['prepare']>>;
    try {
      v2 = await meta.prepare(v2Doc, bindings, f.publisher);
    } finally {
      f.db.query = origQuery;
    }

    // Verify keyset paginated selects (LIMIT) were issued for objects, links, source_values, and object_edits
    const objSelects = prepareSql.filter(s => s.includes(`FROM ${f.db.schema}.objects`) && s.includes('ORDER BY owner,type,id LIMIT'));
    const linkSelects = prepareSql.filter(s => s.includes(`FROM ${f.db.schema}.links`) && s.includes('ORDER BY owner,type,from_type,from_id,to_type,to_id LIMIT'));
    const srcSelects = prepareSql.filter(s => s.includes(`FROM ${f.db.schema}.source_values`) && s.includes('ORDER BY owner,type,id,source LIMIT'));
    const editSelects = prepareSql.filter(s => s.includes(`FROM ${f.db.schema}.object_edits`) && s.includes('ORDER BY owner,type,id LIMIT'));
    assert(objSelects.length >= 3, `Expected >=3 keyset pages for 1350 objects, got ${objSelects.length}`);
    assert(linkSelects.length >= 3, `Expected >=3 keyset pages for 1300 links, got ${linkSelects.length}`);
    assert(srcSelects.length >= 2, `Expected >=2 keyset pages for 650 source_values, got ${srcSelects.length}`);
    assert(editSelects.length >= 2, `Expected >=2 keyset pages for 650 object_edits, got ${editSelects.length}`);

    // Verify exact row counts, zero missing/duplicates, and exact cardinality flags
    const counts = (await f.db.query<{ objects: number; stdItems: number; links: number }>(
      `SELECT
        (SELECT count(*)::int FROM ${f.db.schema}.objects WHERE projection=$1) AS objects,
        (SELECT count(*)::int FROM ${f.db.schema}.objects WHERE projection=$1 AND type='Item' AND properties->>'tier'='std') AS "stdItems",
        (SELECT count(*)::int FROM ${f.db.schema}.links WHERE projection=$1 AND single_from=true AND single_to=false) AS links`,
      [v2.projection],
    )).rows[0]!;
    assert.deepEqual(counts, { objects: itemCount + groupCount, stdItems: itemCount, links: itemCount });

    // Verify catchUp() also streams >600 newly added objects + links via paginated keyset cursor
    await f.db.query(`
      INSERT INTO ${f.db.schema}.objects(projection,owner,type,id,revision,properties)
      SELECT $1, 'owner-a', 'Item', 'extra-' || lpad(i::text, 5, '0'), 1,
             jsonb_build_object('id', 'extra-' || lpad(i::text, 5, '0'), 'name', 'Extra ' || i, 'tier', 'std')
      FROM generate_series(1, 620) i`, [v1.projection]);
    await f.db.query(`
      INSERT INTO ${f.db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to)
      SELECT $1, 'owner-a', 'ItemGroup', 'Item', 'extra-' || lpad(i::text, 5, '0'), 'Group', 'g-0002', true, false
      FROM generate_series(1, 620) i`, [v1.projection]);
    const caughtUp = await meta.catchUp(v2.release, bindings, f.publisher);
    assert.equal(caughtUp.objectsUpdated, 620);
    assert.equal(caughtUp.linksAdded, 620);
    const afterCatchUp = (await f.db.query<{ objects: number; links: number }>(
      `SELECT
        (SELECT count(*)::int FROM ${f.db.schema}.objects WHERE projection=$1) AS objects,
        (SELECT count(*)::int FROM ${f.db.schema}.links WHERE projection=$1) AS links`,
      [v2.projection],
    )).rows[0]!;
    assert.deepEqual(afterCatchUp, { objects: itemCount + groupCount + 620, links: itemCount + 620 });

    // Verify paginated validateEditState catches an invalid row located past page 1 (row #650)
    await f.db.query(`UPDATE ${f.db.schema}.object_edits SET overrides=jsonb_build_object('name', jsonb_build_object('value', 12345, 'at', now()::text))
      WHERE projection=$1 AND id='item-00650'`, [v1.projection]);
    const v3Doc = structuredClone(v1Doc);
    v3Doc.version = '3.0.0';
    await assert.rejects(meta.prepare(v3Doc, bindings, f.publisher), /needs migration for Item\.name/);

    // Verify projection transform still works accurately through paginated prepare()
    await f.db.query(`DELETE FROM ${f.db.schema}.object_edits WHERE projection=$1`, [v1.projection]);
    await f.db.query(`DELETE FROM ${f.db.schema}.source_values WHERE projection=$1`, [v1.projection]);
    await f.db.query(`DELETE FROM ${f.db.schema}.links WHERE projection=$1 AND (from_id NOT LIKE 'item-%' OR from_id > 'item-00025')`, [v1.projection]);
    await f.db.query(`DELETE FROM ${f.db.schema}.objects WHERE projection=$1 AND type='Item' AND (id NOT LIKE 'item-%' OR id > 'item-00025')`, [v1.projection]);
    const v4Doc = structuredClone(v1Doc);
    v4Doc.version = '4.0.0';
    const v4 = await meta.prepare(v4Doc, bindings, f.publisher, (ref, props) =>
      ref.type === 'Item' ? { ...props, tier: 'migrated' } : props,
    );
    const migratedCount = (await f.db.query<{ n: number }>(
      `SELECT count(*)::int AS n FROM ${f.db.schema}.objects WHERE projection=$1 AND type='Item' AND properties->>'tier'='migrated'`,
      [v4.projection],
    )).rows[0]!.n;
    assert.equal(migratedCount, 25);
  } finally {
    await f.close();
  }
});

test('Tasks splits dead-letter reaping from hot claimOnce, creates partial queue indexes, and Worker.run reaps in background', async () => {
  const f = await fixture();
  try {
    // 1. Verify high-selectivity partial indexes exist on tasks
    const indexes = (await f.db.query<{ indexname: string }>(
      `SELECT indexname FROM pg_indexes WHERE schemaname=$1 AND tablename='tasks'`,
      [f.schema],
    )).rows.map(r => r.indexname);
    assert(indexes.includes('tasks_submitted_available'), `Missing tasks_submitted_available in ${JSON.stringify(indexes)}`);
    assert(indexes.includes('tasks_working_lease'), `Missing tasks_working_lease in ${JSON.stringify(indexes)}`);

    const tasks = new Tasks(f.db, f.metadata, 4, 5000);

    // 2. Hot claim path does NOT execute dead-letter UPDATE inside claimOnce
    await tasks.submit(principal, { requestId: 'hot-claim-1', message: 'Task 1' });
    await tasks.submit(principal, { requestId: 'hot-claim-2', message: 'Task 2' });
    const claimSql: string[] = [];
    const origQuery = f.db.query.bind(f.db);
    f.db.query = (async (text: string, values?: unknown[], client?: any) => {
      claimSql.push(text);
      return origQuery(text, values, client);
    }) as typeof f.db.query;
    try {
      const c1 = await tasks.claim();
      const c2 = await tasks.claim();
      assert(c1 && c2);
      assert.equal(claimSql.filter(s => s.includes('dead-lettered')).length, 0, 'Busy claimOnce() must not run dead-letter UPDATE');
    } finally {
      f.db.query = origQuery;
    }

    // 3. Standalone claim() fallback still dead-letters expired poison-pill and unblocks queued conversation task
    const convId = 'conv-dead-letter-' + randomUUID();
    const poison = await tasks.submit(principal, { requestId: 'conv-poison', conversationId: convId, message: 'First' });
    // Force past batch window so second message becomes a separate queued batch in the same conversation
    await f.db.query(`UPDATE ${f.db.schema}.tasks SET state='working', token=$2, lease_until=now()-interval '5 minutes', attempts=max_attempts, available_at=now()-interval '10 seconds' WHERE id=$1`, [poison.id, randomUUID()]);
    const queued = await tasks.submit(principal, { requestId: 'conv-next', conversationId: convId, message: 'Second' });
    await f.db.query(`UPDATE ${f.db.schema}.tasks SET available_at=now()-interval '1 second' WHERE id=$1`, [queued.id]);

    const claimedAfterReap = await tasks.claim();
    assert.equal(claimedAfterReap?.id, queued.id, 'Fallback reap should dead-letter poison pill and immediately unblock queued conversation task');
    const poisonState = (await f.db.query<{ state: string; error: string }>(`SELECT state, error FROM ${f.db.schema}.tasks WHERE id=$1`, [poison.id])).rows[0]!;
    assert.equal(poisonState.state, 'failed');
    assert.match(poisonState.error, /dead-lettered/i);

    // 4. Direct reapDeadLetters() works independently and returns count
    const directPoison = await tasks.submit(principal, { requestId: 'direct-poison', message: 'Direct' });
    await f.db.query(`UPDATE ${f.db.schema}.tasks SET state='working', token=$2, lease_until=now()-interval '2 minutes', attempts=max_attempts WHERE id=$1`, [directPoison.id, randomUUID()]);
    assert.equal(await tasks.reapDeadLetters(), 1);
    assert.equal((await f.db.query<{ state: string }>(`SELECT state FROM ${f.db.schema}.tasks WHERE id=$1`, [directPoison.id])).rows[0]!.state, 'failed');

    // 5. Worker.run() reaps poison pills in its dedicated background loop and shuts down cleanly
    const workerTasks = new Tasks(f.db, f.metadata, 2, 5000);
    const bgPoison = await workerTasks.submit(principal, { requestId: 'worker-bg-poison', message: 'Background reap' });
    await f.db.query(`UPDATE ${f.db.schema}.tasks SET state='working', token=$2, lease_until=now()-interval '2 minutes', attempts=max_attempts WHERE id=$1`, [bgPoison.id, randomUUID()]);
    const worker = new Worker(workerTasks, { async run() { return { ok: true }; } }, undefined, undefined, 150);
    const running = worker.run();
    try {
      const deadline = Date.now() + 5000;
      let state = 'working';
      while (state !== 'failed' && Date.now() < deadline) {
        state = String((await f.db.query<{ state: string }>(`SELECT state FROM ${f.db.schema}.tasks WHERE id=$1`, [bgPoison.id])).rows[0]!.state);
        if (state !== 'failed') await delay(30);
      }
      assert.equal(state, 'failed', 'Worker.run() background reaper must dead-letter expired poison-pill tasks');
    } finally {
      worker.stop();
      await running;
    }
  } finally {
    await f.close();
  }
});
