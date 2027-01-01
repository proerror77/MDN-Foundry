import { WORKBENCH_SESSION_INDEXES, workbenchSessionTableDdl } from './workbench-sessions.js';
import { initializeClientClearances, initializeOnBehalfOf } from './security.js';
import { workflowRevisionSourceCheck } from './workflow-records.js';
import { workflowGraphTrialDdl } from './workflow-graph-trial-storage.js';
import { workflowMonitorIndex, workflowMonitorTables } from './workflow-monitors.js';
import { PIPELINE_SYNC_TIMING_CHECK_EXPRESSION, scheduleDeletionDdl } from './pipeline-sync.js';
import { catalogHistoryIndexes } from './resource-catalog.js';
import { Conflict } from '../core/identity.js';
import { residentAlignmentDdl, residentAlignmentValidateDdl, solutionAlignmentDdl, solutionAlignmentSuccessorDdl, solutionInstallJobsDdl } from './solution-packages.js';
import {
  DATA_HEALTH_DISPATCH_TABLES,
  DATA_HEALTH_INDEXES,
  DATA_HEALTH_PAGE_INDEX,
  DATA_HEALTH_SCHEDULER_INDEXES,
  DATA_HEALTH_TABLES,
  PIPELINE_FRESHNESS_INDEXES,
  dataHealthDispatchTableStatements,
  dataHealthSchedulerExpandColumns,
  dataHealthTableStatements,
} from './data-health.js';
import { ensurePgvectorHnswIndexesOnline } from './semantic-pgvector.js';
import { AUTOMATE_GUARDRAILS_INDEXES, AUTOMATE_GUARDRAILS_TABLES, automateGuardrailsTableStatements } from './automate-guardrails.js';
import {
  PROCESS_NOTIFICATION_DELIVERY_STATE_CHECK,
  PROCESS_NOTIFICATION_INDEXES,
  PROCESS_NOTIFICATION_RLS_TABLES,
  processNotificationAuxiliaryTableStatements,
  processNotificationExpandColumns,
} from './process-notifications.js';
import {
  NOTIFICATION_EGRESS_CONTROL_TABLES,
  NOTIFICATION_EGRESS_INDEXES,
  NOTIFICATION_EGRESS_RLS_TABLES,
  notificationEgressTableStatements,
  notificationEgressTypeCheck,
} from './notification-egress.js';
import {
  FULL_TEXT_SEARCH_INDEXES,
  FULL_TEXT_SEARCH_TABLES,
  fullTextSearchFunctionDdl,
  fullTextSearchTableDdl,
  fullTextSearchTriggerDdl,
  fullTextSearchTriggerFunctionDdl,
} from './full-text-search.js';
import { MEDIA_SET_INDEXES, MEDIA_SET_TABLES, mediaSetTableDdl } from './media-sets.js';
import { DATASET_INDEXES, DATASET_TABLES, datasetTableDdl } from './datasets.js';
import {
  OBJECT_UNIQUE_KEYS_INDEXES,
  OBJECT_UNIQUE_KEYS_TABLE,
  objectUniqueKeysDeleteTriggerDdl,
  objectUniqueKeysDeleteTriggerFunctionDdl,
  objectUniqueKeysTableDdl,
} from './unique-keys.js';
import { INDEX_PARTITION_INDEXES, INDEX_PARTITION_LEASES_TABLE, indexPartitionLeasesTableDdl } from './indexing.js';
import {
  QUARANTINED_ROWS_EXPAND_COLUMNS,
  QUARANTINED_ROWS_EXPAND_INDEXES,
  QUARANTINED_ROWS_SOURCE_KIND_CHECK,
} from './quarantine.js';
import { Ontology } from '../ontology/model.js';
import { Database } from './database.js';
import { ownerIsolationPolicyForTable } from './owner-isolation.js';
import { queryUsageDdl } from './query-usage.js';
import { resource, type Requirement } from './access.js';
import {
  ASYNC_ACTOR_OWNER_MIGRATION,
  applySchemaMigrations,
  createIndexConcurrently,
  ensureCheckConstraintOnline,
  ensureColumnOnline,
  initializeSchemaMigrations,
  recordSchemaMigration,
  resolveOnlineMigrationOptions,
  runLockSafeDdl,
  type OnlineMigrationOptions,
  type ResolvedOnlineMigrationOptions,
  type SchemaMigrationStep,
} from './online-migration.js';

export type StorageUpgradeMode = 'maintenance' | 'online';

export interface StorageUpgradeClassification {
  mode: StorageUpgradeMode;
  freshDatabase: boolean;
  legacyProjectionRewrite: boolean;
  legacyTaskOntologyRewrite: boolean;
  legacyLinksScopeRewrite: boolean;
  legacyReleaseBackfill: boolean;
  missingCoreColumns: string[];
  reasons: string[];
}

export interface StorageUpgradeOptions extends OnlineMigrationOptions {
  /**
   * - `maintenance` (default): permits offline legacy table rewrites (`ACCESS EXCLUSIVE` locks and backfill)
   *   and runs `db.initialize()` to apply any pending DDL.
   * - `online`: zero-locking verification & expand-only migration path for modern schemas serving live traffic.
   *   Verifies via read-only `pg_attribute` catalog queries that all required core tables/columns exist and
   *   zero legacy rewrites or backfills are pending, runs only lock-bounded additive expand migrations
   *   (never touching active core tables), and fails closed with `Conflict` if maintenance DDL is needed.
   */
  mode?: StorageUpgradeMode;
}

export type UpgradeStorageOptions = StorageUpgradeOptions;

export interface StorageUpgradeResult extends StorageUpgradeClassification {
  applied: string[];
  skipped: string[];
  lockRetries: number;
}

const REQUIRED_CORE_COLUMNS: Readonly<Record<string, readonly string[]>> = {
  objects: ['projection', 'owner', 'type', 'id', 'revision', 'properties'],
  releases: [
    'digest', 'body', 'definition_digest', 'transform_id', 'projection', 'runtime_id',
    'bindings', 'state', 'prepared_from', 'source_fingerprint', 'projection_fingerprint', 'affected_types',
  ],
  links: ['projection', 'owner', 'type', 'from_type', 'from_id', 'to_type', 'to_id', 'properties', 'from_scope', 'to_scope', 'from_owner', 'to_owner'],
  actions: ['owner', 'request_id', 'digest', 'action', 'release', 'executor_kind', 'executor_id', 'task_id'],
  tasks: ['id', 'owner', 'request_id', 'release', 'state', 'ontology', 'result_permissions', 'available_at', 'execution_step', 'conversation_id', 'conversation_batch', 'message_count', 'workflow_trace'],
  task_inbox_events: ['ontology', 'owner', 'request_id', 'task_id'],
  source_calls: ['task_id', 'name', 'lease_token'],
  workflow_revisions: ['workflow_id'],
  scenarios: ['id', 'owner', 'created_by'],
  scenario_links: ['scenario_id', 'properties', 'base_properties', 'from_scope', 'to_scope'],
  scheduled_actions: ['id', 'owner', 'machinery_retry_at', 'continue_at'],
  external_operations: ['owner', 'operation_key', 'requirements'],
  function_artifacts: ['sha256', 'bytes', 'size', 'world'],
};

const PG_SIMPLE_IDENT = /^[a-z_][a-z0-9_]{0,62}$/i;
const ALLOWED_TABLE_GRANT_PRIVS = new Set(['SELECT', 'INSERT', 'UPDATE', 'DELETE']);
const ML_LIFECYCLE_RLS_TABLES = [
  'ml_training_runs',
  'ml_model_artifacts',
  'ml_endpoint_model_bindings',
  'ml_prediction_outcomes',
] as const;

function quotePgIdent(ident: string): string {
  return `"${ident.replaceAll('"', '""')}"`;
}

function assertSimpleIdent(name: string, label: string): string {
  if (!PG_SIMPLE_IDENT.test(name)) {
    throw new Error(`Invalid PostgreSQL ${label}: ${name}`);
  }
  return name;
}

function formatGranteeSql(granteeName: string | null): string {
  return granteeName === null ? 'PUBLIC' : quotePgIdent(granteeName);
}

/**
 * Online-safe, zero-lock-when-present privilege propagation computed as a `DISTINCT` union across
 * all existing peer tables in `sourceTables` (so a partial/secondary grant on an earlier peer table
 * never shadows primary runtime CRUD grants on `releases`).
 */
async function propagateTableGrantsOnline(
  db: Database,
  targetTable: string,
  sourceTables: readonly string[],
  privileges: readonly ('SELECT' | 'INSERT' | 'UPDATE' | 'DELETE')[],
  opts: ResolvedOnlineMigrationOptions,
): Promise<void> {
  const s = db.schema;
  const safeTarget = assertSimpleIdent(targetTable, 'target table');
  if (sourceTables.length === 0) return;
  for (const priv of privileges) {
    if (!ALLOWED_TABLE_GRANT_PRIVS.has(priv)) {
      throw new Error(`Unsupported table grant privilege: ${priv}`);
    }
  }
  const targetReg = (await db.query<{ reg: string | null }>(`SELECT to_regclass($1) AS reg`, [`${s}.${safeTarget}`])).rows[0]?.reg;
  if (!targetReg) return;

  const qualifiedSources = sourceTables.map(candidate => `${s}.${assertSimpleIdent(candidate, 'source table')}`);

  const missing = (await db.query<{ grantee_oid: string; grantee_name: string | null; privilege_type: string }>(
    `WITH src_tables AS (
       SELECT DISTINCT to_regclass(t) AS oid
         FROM unnest($1::text[]) AS t
        WHERE to_regclass(t) IS NOT NULL
     ),
     src AS (
       SELECT DISTINCT a.grantee, a.privilege_type
         FROM pg_class c
         JOIN src_tables st ON st.oid = c.oid,
              aclexplode(c.relacl) a
        WHERE a.grantee <> c.relowner
          AND a.privilege_type = ANY($3::text[])
     ),
     tgt_meta AS (
       SELECT c.oid, c.relowner
         FROM pg_class c
        WHERE c.oid = to_regclass($2)
     ),
     tgt AS (
       SELECT a.grantee, a.privilege_type
         FROM pg_class c, aclexplode(c.relacl) a
        WHERE c.oid = to_regclass($2)
          AND a.grantee <> c.relowner
          AND a.privilege_type = ANY($3::text[])
     )
     SELECT src.grantee::oid::text AS grantee_oid,
            CASE WHEN src.grantee = 0 THEN NULL ELSE pg_get_userbyid(src.grantee) END AS grantee_name,
            src.privilege_type
       FROM src
       LEFT JOIN tgt ON tgt.grantee = src.grantee AND tgt.privilege_type = src.privilege_type
      WHERE tgt.grantee IS NULL
        AND src.grantee <> (SELECT relowner FROM tgt_meta)
      ORDER BY src.grantee, src.privilege_type`,
    [qualifiedSources, `${s}.${safeTarget}`, [...privileges]],
  )).rows;
  if (missing.length === 0) return;

  const byGrantee = new Map<string, { granteeName: string | null; privs: string[] }>();
  for (const row of missing) {
    if (!ALLOWED_TABLE_GRANT_PRIVS.has(row.privilege_type)) continue;
    let entry = byGrantee.get(row.grantee_oid);
    if (!entry) {
      entry = { granteeName: row.grantee_name, privs: [] };
      byGrantee.set(row.grantee_oid, entry);
    }
    entry.privs.push(row.privilege_type);
  }
  for (const { granteeName, privs } of byGrantee.values()) {
    if (privs.length === 0) continue;
    await runLockSafeDdl(
      db,
      `GRANT ${privs.join(', ')} ON TABLE ${s}.${safeTarget} TO ${formatGranteeSql(granteeName)}`,
      opts,
    );
  }
}

/**
 * Propagates `USAGE, SELECT` on a table's identity/serial sequence to the `DISTINCT` union of
 * non-owner grantees holding write (`INSERT`/`UPDATE`) privileges across all existing `sourceTables`.
 */
async function propagateSequenceGrantsOnline(
  db: Database,
  targetTable: string,
  columnName: string,
  sourceTables: readonly string[],
  opts: ResolvedOnlineMigrationOptions,
): Promise<void> {
  const s = db.schema;
  const safeTarget = assertSimpleIdent(targetTable, 'target table');
  const safeCol = assertSimpleIdent(columnName, 'sequence column');
  if (sourceTables.length === 0) return;
  const seq = (await db.query<{ schema_name: string; seq_name: string; seq_oid: string }>(
    `SELECT n.nspname AS schema_name, c.relname AS seq_name, c.oid::text AS seq_oid
       FROM pg_class c
       JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE c.oid = to_regclass(pg_get_serial_sequence($1, $2))`,
    [`${s}.${safeTarget}`, safeCol],
  )).rows[0];
  if (!seq) return;

  const qualifiedSources = sourceTables.map(candidate => `${s}.${assertSimpleIdent(candidate, 'source table')}`);

  const missing = (await db.query<{ grantee_oid: string; grantee_name: string | null; privilege_type: string }>(
    `WITH src_tables AS (
       SELECT DISTINCT to_regclass(t) AS oid
         FROM unnest($1::text[]) AS t
        WHERE to_regclass(t) IS NOT NULL
     ),
     writers AS (
       SELECT DISTINCT a.grantee
         FROM pg_class c
         JOIN src_tables st ON st.oid = c.oid,
              aclexplode(c.relacl) a
        WHERE a.grantee <> c.relowner
          AND a.privilege_type IN ('INSERT', 'UPDATE')
     ),
     needed AS (
       SELECT w.grantee, p.priv AS privilege_type
         FROM writers w
         CROSS JOIN unnest(ARRAY['USAGE', 'SELECT']::text[]) AS p(priv)
     ),
     tgt_meta AS (
       SELECT c.relowner
         FROM pg_class c
        WHERE c.oid = $2::oid
     ),
     tgt AS (
       SELECT a.grantee, a.privilege_type
         FROM pg_class c, aclexplode(c.relacl) a
        WHERE c.oid = $2::oid
          AND a.grantee <> c.relowner
          AND a.privilege_type IN ('USAGE', 'SELECT')
     )
     SELECT n.grantee::oid::text AS grantee_oid,
            CASE WHEN n.grantee = 0 THEN NULL ELSE pg_get_userbyid(n.grantee) END AS grantee_name,
            n.privilege_type
       FROM needed n
       LEFT JOIN tgt ON tgt.grantee = n.grantee AND tgt.privilege_type = n.privilege_type
      WHERE tgt.grantee IS NULL
        AND n.grantee <> (SELECT relowner FROM tgt_meta)
      ORDER BY n.grantee, n.privilege_type`,
    [qualifiedSources, seq.seq_oid],
  )).rows;
  if (missing.length === 0) return;

  const qualifiedSeq = `${quotePgIdent(seq.schema_name)}.${quotePgIdent(seq.seq_name)}`;
  const byGrantee = new Map<string, { granteeName: string | null; privs: string[] }>();
  for (const row of missing) {
    if (row.privilege_type !== 'USAGE' && row.privilege_type !== 'SELECT') continue;
    let entry = byGrantee.get(row.grantee_oid);
    if (!entry) {
      entry = { granteeName: row.grantee_name, privs: [] };
      byGrantee.set(row.grantee_oid, entry);
    }
    entry.privs.push(row.privilege_type);
  }
  for (const { granteeName, privs } of byGrantee.values()) {
    if (privs.length === 0) continue;
    await runLockSafeDdl(
      db,
      `GRANT ${privs.join(', ')} ON SEQUENCE ${qualifiedSeq} TO ${formatGranteeSql(granteeName)}`,
      opts,
    );
  }
}

/**
 * Ensures the `DISTINCT` union of non-owner grantees across all existing `sourceTables` holds
 * `EXECUTE` privilege on a trigger/helper function (no-op under PostgreSQL default PUBLIC execute
 * grants; repairs hardened DBs that revoked PUBLIC).
 */
async function propagateFunctionExecuteOnline(
  db: Database,
  functionSignature: string,
  sourceTables: readonly string[],
  opts: ResolvedOnlineMigrationOptions,
): Promise<void> {
  if (sourceTables.length === 0) return;
  const fnRow = (await db.query<{ fn_oid: string | null }>(
    `SELECT to_regprocedure($1)::oid::text AS fn_oid`,
    [functionSignature],
  )).rows[0];
  if (!fnRow?.fn_oid) return;

  const s = db.schema;
  const qualifiedSources = sourceTables.map(candidate => `${s}.${assertSimpleIdent(candidate, 'source table')}`);

  const grantees = (await db.query<{ grantee_oid: string; grantee_name: string | null }>(
    `WITH src_tables AS (
       SELECT DISTINCT to_regclass(t) AS oid
         FROM unnest($1::text[]) AS t
        WHERE to_regclass(t) IS NOT NULL
     )
     SELECT DISTINCT
            a.grantee::oid::text AS grantee_oid,
            CASE WHEN a.grantee = 0 THEN NULL ELSE pg_get_userbyid(a.grantee) END AS grantee_name
       FROM pg_class c
       JOIN src_tables st ON st.oid = c.oid,
            aclexplode(c.relacl) a
      WHERE a.grantee <> c.relowner
        AND a.privilege_type IN ('SELECT', 'INSERT', 'UPDATE', 'DELETE')
      ORDER BY grantee_oid`,
    [qualifiedSources],
  )).rows;

  for (const { grantee_oid, grantee_name } of grantees) {
    const allowed = (await db.query<{ ok: boolean }>(
      `SELECT CASE
                WHEN $1::oid = 0 THEN has_function_privilege('public', $2::oid, 'EXECUTE')
                ELSE has_function_privilege($1::oid, $2::oid, 'EXECUTE')
              END AS ok`,
      [grantee_oid, fnRow.fn_oid],
    )).rows[0]?.ok;
    if (!allowed) {
      await runLockSafeDdl(
        db,
        `GRANT EXECUTE ON FUNCTION ${functionSignature} TO ${formatGranteeSql(grantee_name)}`,
        opts,
      );
    }
  }
}

/**
 * Online-safe, zero-lock-when-present owner RLS propagation for new tenant-scoped tables,
 * mirroring `installOwnerIsolation(..., { mode: 'online' })` and `solutionInstallJobsDdl`.
 */
async function propagateOwnerRlsOnline(
  db: Database,
  targetTable: string,
  peerTables: readonly string[],
  opts: ResolvedOnlineMigrationOptions,
  requireOwnerPredicates = false,
): Promise<void> {
  const s = db.schema;
  const schemaName = s.slice(1, -1);
  const safeTarget = assertSimpleIdent(targetTable, 'target table');
  if (peerTables.length === 0) return;
  const qualifiedPeers = peerTables.map(peer => `${s}.${assertSimpleIdent(peer, 'peer table')}`);

  const meta = (await db.query<{
    peer_rls: boolean;
    peer_force: boolean;
    target_exists: boolean;
    target_rls: boolean | null;
    target_force: boolean | null;
    has_rls_fns: boolean;
    has_proj_fn: boolean;
    has_ont_fn: boolean;
    has_rel_fn: boolean;
    has_scn_fn: boolean;
    has_readable_scopes_fn: boolean;
  }>(
    `WITH peers AS (
       SELECT c.relrowsecurity, c.relforcerowsecurity
         FROM pg_class c
        WHERE c.oid IN (
          SELECT to_regclass(t) FROM unnest($1::text[]) AS t WHERE to_regclass(t) IS NOT NULL
        )
     )
     SELECT coalesce((SELECT bool_or(relrowsecurity) FROM peers), false) AS peer_rls,
            coalesce((SELECT bool_or(relforcerowsecurity) FROM peers), false) AS peer_force,
            (tgt.oid IS NOT NULL) AS target_exists,
            tgt.relrowsecurity AS target_rls,
            tgt.relforcerowsecurity AS target_force,
            (to_regprocedure($3) IS NOT NULL AND to_regprocedure($4) IS NOT NULL) AS has_rls_fns,
            (to_regprocedure($5) IS NOT NULL) AS has_proj_fn,
            (to_regprocedure($6) IS NOT NULL) AS has_ont_fn,
            (to_regprocedure($7) IS NOT NULL) AS has_rel_fn,
            (to_regprocedure($8) IS NOT NULL AND to_regprocedure($9) IS NOT NULL) AS has_scn_fn,
            (to_regprocedure($10) IS NOT NULL) AS has_readable_scopes_fn
       FROM (SELECT to_regclass($2) AS tgt_oid) refs
       LEFT JOIN pg_class tgt ON tgt.oid = refs.tgt_oid`,
    [
      qualifiedPeers,
      `${s}.${safeTarget}`,
      `${s}.rls_can_read_scope(text)`,
      `${s}.rls_can_write_scope(text)`,
      `${s}.rls_can_write_projection_scope(text, text)`,
      `${s}.rls_can_write_ontology_scope(text, text)`,
      `${s}.rls_can_write_release_scope(text, text)`,
      `${s}.rls_can_read_scenario(uuid, text)`,
      `${s}.rls_can_write_scenario_scope(uuid, text)`,
      `${s}.rls_readable_scopes()`,
    ],
  )).rows[0];
  if (requireOwnerPredicates && (!meta?.target_exists || (meta.peer_rls && !meta.has_rls_fns))) {
    throw new Conflict(`Cannot establish owner isolation on ${safeTarget} before granting runtime access`);
  }
  if (!meta?.target_exists || !meta.peer_rls || !meta.has_rls_fns) return;

  const desired = ownerIsolationPolicyForTable(s, safeTarget);
  const canRead = (desired.readExpr.includes('rls_can_read_scenario') && !meta.has_scn_fn)
    || (desired.readExpr.includes('rls_readable_scopes()') && !meta.has_readable_scopes_fn)
    ? `${s}.rls_can_read_scope(owner)`
    : desired.readExpr;
  const resolveWriteExpr = (expr: string) => {
    if (expr.includes('rls_can_write_projection_scope') && !meta.has_proj_fn) return `${s}.rls_can_write_scope(owner)`;
    if (expr.includes('rls_can_write_ontology_scope') && !meta.has_ont_fn) return `${s}.rls_can_write_scope(owner)`;
    if (expr.includes('rls_can_write_release_scope') && !meta.has_rel_fn) return `${s}.rls_can_write_scope(owner)`;
    if (expr.includes('rls_can_write_scenario_scope') && !meta.has_scn_fn) return `${s}.rls_can_write_scope(owner)`;
    return expr;
  };
  const canWrite = resolveWriteExpr(desired.writeExpr);
  const canDelete = resolveWriteExpr(desired.deleteExpr);
  const requiredWriteHelper = [
    'rls_can_write_projection_scope',
    'rls_can_write_ontology_scope',
    'rls_can_write_release_scope',
    'rls_can_write_scenario_scope',
  ].find(helper => canWrite.includes(helper));

  const polRows = (await db.query<{ policyname: string; permissive: string; qual: string | null; with_check: string | null }>(
    `SELECT policyname, permissive, qual, with_check
       FROM pg_policies
      WHERE schemaname = $1 AND tablename = $2`,
    [schemaName, safeTarget],
  )).rows;
  const present = new Set(polRows.map(p => `${p.policyname}:${p.permissive}`));
  const expected = ['eigos_owner_isolation:RESTRICTIVE', 'eigos_owner_isolation_access:PERMISSIVE'];
  if (canWrite !== canRead) expected.push('eigos_owner_isolation_write:RESTRICTIVE');
  if (canDelete !== canRead) expected.push('eigos_owner_isolation_delete:RESTRICTIVE');
  const forceSatisfied = !meta.peer_force || Boolean(meta.target_force);
  const writePolicy = polRows.find(p => p.policyname === 'eigos_owner_isolation_write' && p.permissive === 'RESTRICTIVE');
  const mainPolicy = polRows.find(p => p.policyname === 'eigos_owner_isolation' && p.permissive === 'RESTRICTIVE');
  const requiresInitPlanRead = canRead.includes('rls_readable_scopes()');
  const readHelperSatisfied = !requiresInitPlanRead
    || Boolean(mainPolicy?.qual?.includes('rls_readable_scopes'));
  const writeHelperSatisfied = !requiredWriteHelper
    || (Boolean(writePolicy?.with_check?.includes(requiredWriteHelper))
      && Boolean(mainPolicy?.with_check?.includes(requiredWriteHelper)));
  if (meta.target_rls && forceSatisfied && expected.every(key => present.has(key)) && readHelperSatisfied && writeHelperSatisfied) {
    return;
  }

  const relation = `${s}.${safeTarget}`;
  let applied = false;
  for (let attempt = 1; attempt <= opts.maxLockAttempts; attempt++) {
    try {
      await db.transaction(async client => {
        await db.query(`SET LOCAL lock_timeout = '${opts.lockTimeoutMs}ms'`, [], client);
        await db.query(`SET LOCAL statement_timeout = '${opts.statementTimeoutMs}ms'`, [], client);
        await db.query(`DROP POLICY IF EXISTS eigos_owner_isolation ON ${relation}`, [], client);
        await db.query(`DROP POLICY IF EXISTS eigos_owner_isolation_write ON ${relation}`, [], client);
        await db.query(`DROP POLICY IF EXISTS eigos_owner_isolation_delete ON ${relation}`, [], client);
        await db.query(
          `CREATE POLICY eigos_owner_isolation ON ${relation} AS RESTRICTIVE
             USING (${canRead}) WITH CHECK (${canWrite})`,
          [],
          client,
        );
        if (canWrite !== canRead) {
          await db.query(
            `CREATE POLICY eigos_owner_isolation_write ON ${relation} AS RESTRICTIVE FOR UPDATE
               USING (${canWrite}) WITH CHECK (${canWrite})`,
            [],
            client,
          );
        }
        if (canDelete !== canRead) {
          await db.query(
            `CREATE POLICY eigos_owner_isolation_delete ON ${relation} AS RESTRICTIVE FOR DELETE
               USING (${canDelete})`,
            [],
            client,
          );
        }
        await db.query(`DROP POLICY IF EXISTS eigos_owner_isolation_access ON ${relation}`, [], client);
        await db.query(
          `CREATE POLICY eigos_owner_isolation_access ON ${relation} USING (true) WITH CHECK (true)`,
          [],
          client,
        );
        await db.query(`ALTER TABLE ${relation} ENABLE ROW LEVEL SECURITY`, [], client);
        if (meta.peer_force) {
          await db.query(`ALTER TABLE ${relation} FORCE ROW LEVEL SECURITY`, [], client);
        }
      });
      applied = true;
      break;
    } catch (error) {
      if ((error as { code?: string })?.code === '55P03' && attempt < opts.maxLockAttempts) {
        await new Promise(resolve => setTimeout(resolve, opts.retryDelayMs * attempt));
        continue;
      }
      if ((error as { code?: string })?.code === '55P03') {
        throw new Conflict(`Online RLS propagation could not acquire lock on ${safeTarget} within ${opts.lockTimeoutMs}ms`);
      }
      throw error;
    }
  }
  if (!applied) {
    throw new Conflict(`Failed to propagate online RLS on ${safeTarget}`);
  }
}

/**
 * Ensures `ml_model_artifacts_immutable` covers `BEFORE UPDATE OR DELETE OR TRUNCATE`,
 * upgrading any legacy trigger that omitted `OR TRUNCATE` with zero locks when already compliant.
 */
async function ensureMlModelArtifactsImmutableTriggerOnline(
  db: Database,
  opts: ResolvedOnlineMigrationOptions,
): Promise<void> {
  const s = db.schema;
  const reg = (await db.query<{ reg: string | null }>(
    `SELECT to_regclass($1) AS reg`,
    [`${s}.ml_model_artifacts`],
  )).rows[0]?.reg;
  if (!reg) return;

  const existing = (await db.query<{ def: string }>(
    `SELECT pg_get_triggerdef(t.oid) AS def
       FROM pg_trigger t
      WHERE t.tgrelid = to_regclass($1)
        AND t.tgname = 'ml_model_artifacts_immutable'
        AND NOT t.tgisinternal
      LIMIT 1`,
    [`${s}.ml_model_artifacts`],
  )).rows[0];
  if (existing && /\bTRUNCATE\b/i.test(existing.def)) {
    return;
  }

  await runLockSafeDdl(
    db,
    `CREATE OR REPLACE FUNCTION ${s}.reject_ml_model_artifact_mutation() RETURNS trigger LANGUAGE plpgsql AS $ml_immut$
     BEGIN
       RAISE EXCEPTION 'ml_model_artifacts records are immutable and cannot be updated or deleted';
     END $ml_immut$`,
    opts,
  );
  await runLockSafeDdl(
    db,
    `CREATE OR REPLACE TRIGGER ml_model_artifacts_immutable
       BEFORE UPDATE OR DELETE OR TRUNCATE ON ${s}.ml_model_artifacts
       FOR EACH STATEMENT EXECUTE FUNCTION ${s}.reject_ml_model_artifact_mutation()`,
    opts,
  );
}

/**
 * Idempotently propagates non-owner CRUD grants to `aifde_apply_outbox` from peer control-plane
 * tables (shared by both `online` step `0.20.0-aifde-outbox-and-bundle-provenance` and
 * `maintenance`-mode `upgradePublicationStorage`).
 */
async function propagateAifdeOutboxGrantsOnline(
  db: Database,
  opts: ResolvedOnlineMigrationOptions,
): Promise<void> {
  await propagateTableGrantsOnline(
    db,
    'aifde_apply_outbox',
    ['applied_component_packages', 'releases'],
    ['SELECT', 'INSERT', 'UPDATE', 'DELETE'],
    opts,
  );
}

/**
 * Idempotently propagates owner RLS (including `FORCE ROW LEVEL SECURITY` when set on peers)
 * and non-owner table/sequence/function grants to the 4 ML lifecycle tables (shared by both
 * `online` step `0.20.1-ml-lifecycle-truncate-trigger-rls-grants` and `maintenance`-mode
 * `upgradePublicationStorage`).
 */
async function propagateMlLifecycleRlsAndGrantsOnline(
  db: Database,
  opts: ResolvedOnlineMigrationOptions,
): Promise<void> {
  const s = db.schema;
  for (const table of ML_LIFECYCLE_RLS_TABLES) {
    await propagateOwnerRlsOnline(db, table, ['compute_endpoints', 'objects'], opts);
    await propagateTableGrantsOnline(
      db,
      table,
      ['compute_endpoints', 'releases'],
      ['SELECT', 'INSERT', 'UPDATE', 'DELETE'],
      opts,
    );
  }
  await propagateSequenceGrantsOnline(
    db,
    'ml_endpoint_model_bindings',
    'sequence',
    ['compute_endpoints', 'releases'],
    opts,
  );
  await propagateFunctionExecuteOnline(
    db,
    `${s}.reject_ml_model_artifact_mutation()`,
    ['compute_endpoints', 'releases'],
    opts,
  );
}

async function ensureFullTextSearchTriggerAndGrantsOnline(
  db: Database,
  opts: ResolvedOnlineMigrationOptions,
): Promise<void> {
  const s = db.schema;
  await runLockSafeDdl(db, fullTextSearchFunctionDdl(s), opts);
  await runLockSafeDdl(db, fullTextSearchTriggerFunctionDdl(s), opts);
  const triggerPresent = (await db.query<{ exists: boolean }>(
    `SELECT EXISTS (
       SELECT 1 FROM pg_catalog.pg_trigger
        WHERE tgrelid = to_regclass($1)
          AND tgname = 'eigos_sync_object_search_index'
          AND NOT tgisinternal
     ) AS exists`,
    [`${s}.objects`],
  )).rows[0]?.exists;
  if (!triggerPresent) {
    await runLockSafeDdl(db, fullTextSearchTriggerDdl(s), opts);
  }
  for (const fnSig of [
    `${s}.jsonb_extract_search_info(jsonb, integer)`,
    `${s}.jsonb_extract_search_text(jsonb, integer)`,
    `${s}.sync_object_search_index()`,
  ]) {
    await propagateFunctionExecuteOnline(db, fnSig, ['objects', 'releases'], opts);
  }
}

async function propagateDataHealthRlsAndGrantsOnline(
  db: Database,
  opts: ResolvedOnlineMigrationOptions,
): Promise<void> {
  for (const table of DATA_HEALTH_TABLES) {
    await propagateOwnerRlsOnline(db, table, ['pipeline_definitions', 'objects'], opts);
    await propagateTableGrantsOnline(
      db,
      table,
      ['pipeline_definitions', 'releases'],
      ['SELECT', 'INSERT', 'UPDATE', 'DELETE'],
      opts,
    );
  }
  for (const table of DATA_HEALTH_DISPATCH_TABLES) {
    await propagateTableGrantsOnline(
      db,
      table,
      ['pipeline_definitions', 'object_rules', 'releases'],
      ['SELECT', 'INSERT', 'UPDATE', 'DELETE'],
      opts,
    );
  }
}

async function configureQueryUsageAccess(db: Database, opts: ResolvedOnlineMigrationOptions) {
  await propagateOwnerRlsOnline(db, 'query_usage_v1', ['objects'], opts);
  await propagateTableGrantsOnline(db, 'query_usage_v1', ['tasks'], ['SELECT', 'INSERT', 'UPDATE'], opts);
}

const residentAlignmentStep: SchemaMigrationStep = {
  id: 'solution-resident-alignment-v1',
  phase: 'expand',
  description: 'Support signed resident successors without a prepared upgrade',
  onlineSafe: true,
  async apply(db, opts) {
    await runLockSafeDdl(db, residentAlignmentDdl(db.schema), opts);
    await runLockSafeDdl(db, residentAlignmentValidateDdl(db.schema), opts);
  },
};

/** Limited maintenance window for an existing installation with successor storage. */
export function upgradeResidentAlignmentStorage(db: Database, opts: OnlineMigrationOptions = {}) {
  return applySchemaMigrations(db, [residentAlignmentStep], { ...opts, mode: 'online' });
}

const CURRENT_ONLINE_SCHEMA_STEPS: readonly SchemaMigrationStep[] = [
  {
    id: '0.11.0-pipeline-sync-schedules',
    phase: 'expand',
    description: 'Create pipeline_sync_schedules table and concurrent due index',
    onlineSafe: true,
    async apply(db, opts) {
      const s = db.schema;
      await runLockSafeDdl(
        db,
        `CREATE TABLE IF NOT EXISTS ${s}.pipeline_sync_schedules (
           id uuid PRIMARY KEY,
           owner text NOT NULL,
           ontology text NOT NULL,
           pipeline_id uuid NOT NULL REFERENCES ${s}.pipeline_definitions(id) ON DELETE CASCADE,
           interval_seconds integer NOT NULL CHECK (interval_seconds >= 10),
           mode text NOT NULL CHECK (mode IN ('full', 'incremental')) DEFAULT 'incremental',
           enabled boolean NOT NULL DEFAULT true,
           next_run_at timestamptz NOT NULL,
           last_run_at timestamptz,
           last_build_id uuid REFERENCES ${s}.pipeline_builds(id),
           last_error text,
           consecutive_failures integer NOT NULL DEFAULT 0,
           checkpoints jsonb NOT NULL DEFAULT '{}'::jsonb,
           claim_token uuid,
           lease_until timestamptz,
           created_by text NOT NULL,
           created_at timestamptz NOT NULL DEFAULT now(),
           updated_at timestamptz NOT NULL DEFAULT now(),
           UNIQUE (owner, ontology, pipeline_id)
         )`,
        opts,
      );
      await ensureColumnOnline(db, { table: 'pipeline_sync_schedules', column: 'checkpoints', definition: `jsonb NOT NULL DEFAULT '{}'::jsonb` }, opts);
      await ensureColumnOnline(db, { table: 'pipeline_sync_schedules', column: 'claim_token', definition: 'uuid' }, opts);
      await ensureColumnOnline(db, { table: 'pipeline_sync_schedules', column: 'lease_until', definition: 'timestamptz' }, opts);
      await createIndexConcurrently(
        db,
        { name: 'pipeline_sync_schedules_due', table: 'pipeline_sync_schedules', definition: '(enabled, next_run_at ASC)' },
        opts,
      );
    },
  },
  {
    id: 'resource-catalog-history-indexes',
    phase: 'expand',
    description: 'Index historical resource lookups, dependency references and catalog pages',
    onlineSafe: true,
    async apply(db, options) {
      for (const index of catalogHistoryIndexes) await createIndexConcurrently(db, index, options);
    },
  },
  {
    id: '0.11.0-data-connections-http-json-check',
    phase: 'expand',
    description: 'Ensure data_connections_kind_check allows http_json via NOT VALID + VALIDATE',
    onlineSafe: true,
    async apply(db, opts) {
      const reg = (await db.query<{ reg: string | null }>(`SELECT to_regclass($1) AS reg`, [`${db.schema}.data_connections`])).rows[0]?.reg;
      if (!reg) return;
      await ensureCheckConstraintOnline(
        db,
        {
          table: 'data_connections',
          constraint: 'data_connections_kind_check',
          checkExpression: `kind IN ('file_csv', 'file_parquet', 'postgres_readonly', 'http_json')`,
          matchSubstring: 'http_json',
        },
        opts,
      );
    },
  },
  {
    id: '0.13.0-applied-component-packages',
    phase: 'expand',
    description: 'Create applied_component_packages and applied_component_history tables for independent WASM/Overlay hot-apply',
    onlineSafe: true,
    async apply(db, opts) {
      const s = db.schema;
      await runLockSafeDdl(
        db,
        `CREATE TABLE IF NOT EXISTS ${s}.applied_component_packages (
           ontology text NOT NULL,
           kind text NOT NULL CHECK (kind IN ('function', 'overlay')),
           product text NOT NULL,
           version text NOT NULL,
           package_digest text NOT NULL,
           archive_digest text,
           active_release text NOT NULL REFERENCES ${s}.releases(digest),
           previous_release text REFERENCES ${s}.releases(digest),
           manifest jsonb NOT NULL,
           applied_by text NOT NULL,
           applied_at timestamptz NOT NULL DEFAULT now(),
           PRIMARY KEY (ontology, kind, product)
         )`,
        opts,
      );
      await runLockSafeDdl(
        db,
        `CREATE TABLE IF NOT EXISTS ${s}.applied_component_history (
           sequence bigserial PRIMARY KEY,
           ontology text NOT NULL,
           kind text NOT NULL CHECK (kind IN ('function', 'overlay')),
           product text NOT NULL,
           action text NOT NULL CHECK (action IN ('apply', 'rollback')),
           version text NOT NULL,
           package_digest text NOT NULL,
           archive_digest text,
           active_release text NOT NULL REFERENCES ${s}.releases(digest),
           previous_release text REFERENCES ${s}.releases(digest),
           applied_by text NOT NULL,
           applied_at timestamptz NOT NULL DEFAULT now()
         )`,
        opts,
      );
      await createIndexConcurrently(
        db,
        {
          name: 'applied_component_history_lookup',
          table: 'applied_component_history',
          definition: '(ontology, kind, product, sequence DESC)',
        },
        opts,
      );
    },
  },
  {
    id: '0.14.0-compute-and-provider-resilience',
    phase: 'expand',
    description: 'Expand compute_invocations intent/idempotency/unknown state, compute_callback_receipts, and PostgreSQL ProviderResilience tables',
    onlineSafe: true,
    async apply(db, opts) {
      const s = db.schema;
      const computeReg = (await db.query<{ reg: string | null }>(`SELECT to_regclass($1) AS reg`, [`${s}.compute_invocations`])).rows[0]?.reg;
      if (computeReg) {
        await ensureColumnOnline(db, { table: 'compute_invocations', column: 'idempotency_key', definition: 'text' }, opts);
        await ensureColumnOnline(db, { table: 'compute_invocations', column: 'output_schema', definition: 'jsonb' }, opts);
        await ensureColumnOnline(db, { table: 'compute_invocations', column: 'endpoint_config_digest', definition: 'text' }, opts);
        await ensureColumnOnline(db, { table: 'compute_invocations', column: 'request_payload', definition: 'jsonb' }, opts);
        await ensureColumnOnline(db, { table: 'compute_invocations', column: 'reconciled_at', definition: 'timestamptz' }, opts);
        await ensureCheckConstraintOnline(
          db,
          {
            table: 'compute_invocations',
            constraint: 'compute_invocations_status_check',
            checkExpression: `status IN ('pending', 'queued', 'running', 'succeeded', 'failed', 'unknown')`,
            matchSubstring: 'unknown',
          },
          opts,
        );
        await createIndexConcurrently(
          db,
          {
            name: 'compute_invocations_idempotency_key_idx',
            table: 'compute_invocations',
            definition: '(owner, ontology, endpoint_id, idempotency_key) WHERE idempotency_key IS NOT NULL',
            unique: true,
          },
          opts,
        );
      }
      await runLockSafeDdl(
        db,
        `CREATE TABLE IF NOT EXISTS ${s}.compute_callback_receipts (
           id uuid PRIMARY KEY,
           owner text NOT NULL,
           ontology text NOT NULL,
           invocation_id uuid NOT NULL REFERENCES ${s}.compute_invocations(id) ON DELETE CASCADE,
           callback_key text NOT NULL,
           payload_digest text NOT NULL,
           status text NOT NULL CHECK (status IN ('succeeded', 'failed')),
           received_at timestamptz NOT NULL DEFAULT now(),
           UNIQUE (owner, ontology, invocation_id, callback_key)
         )`,
        opts,
      );
      await runLockSafeDdl(
        db,
        `CREATE TABLE IF NOT EXISTS ${s}.provider_concurrency_leases (
           provider text NOT NULL,
           lease_id uuid NOT NULL,
           owner text,
           mode text NOT NULL CHECK (mode IN ('normal', 'probe', 'reconcile')),
           generation integer NOT NULL DEFAULT 0,
           owner_generation integer NOT NULL DEFAULT 0,
           instance_id text NOT NULL,
           acquired_at_ms bigint NOT NULL,
           expires_at_ms bigint NOT NULL,
           PRIMARY KEY (provider, lease_id)
         )`,
        opts,
      );
      await createIndexConcurrently(
        db,
        {
          name: 'provider_concurrency_leases_expiry_idx',
          table: 'provider_concurrency_leases',
          definition: '(provider, expires_at_ms)',
        },
        opts,
      );
      await runLockSafeDdl(
        db,
        `CREATE TABLE IF NOT EXISTS ${s}.provider_circuit_states (
           provider text NOT NULL,
           scope text NOT NULL CHECK (scope IN ('provider', 'owner')),
           owner_key text NOT NULL,
           state text NOT NULL CHECK (state IN ('closed', 'open', 'half_open')),
           generation integer NOT NULL DEFAULT 0,
           consecutive_failures integer NOT NULL DEFAULT 0,
           samples jsonb NOT NULL DEFAULT '[]'::jsonb,
           opened_until_ms bigint NOT NULL DEFAULT 0,
           half_open_successes integer NOT NULL DEFAULT 0,
           half_open_allowed_concurrency integer NOT NULL DEFAULT 1,
           updated_at_ms bigint NOT NULL,
           PRIMARY KEY (provider, scope, owner_key)
         )`,
        opts,
      );
    },
  },
  {
    id: 'pipeline-full-snapshot-reconciliation',
    phase: 'expand',
    description: 'Store complete-input receipts, staged pipeline output, and datasource replacement watermarks',
    onlineSafe: true,
    async apply(db, opts) {
      await ensureColumnOnline(db, { table: 'input_snapshots', column: 'complete_input', definition: 'boolean' }, opts);
      await ensureColumnOnline(db, { table: 'pipeline_row_outcomes', column: 'index_payload', definition: 'jsonb' }, opts);
      await ensureColumnOnline(db, { table: 'index_streams', column: 'replacement_at', definition: 'timestamptz' }, opts);
      await ensureColumnOnline(db, { table: 'index_streams', column: 'replacement_digest', definition: 'text' }, opts);
      await createIndexConcurrently(db, {
        name: 'pipeline_replacement_page', table: 'pipeline_row_outcomes', definition: '(build_id,id) WHERE index_payload IS NOT NULL',
      }, opts);
    },
  },
  {
    id: 'index-transaction-projection-disposition',
    phase: 'expand',
    description: 'Record whether a completed index transaction passed the source replacement fence',
    onlineSafe: true,
    async apply(db, opts) {
      await ensureColumnOnline(db, { table: 'index_transactions', column: 'applied_to_projection', definition: 'boolean' }, opts);
    },
  },
  {
    id: 'solution-install-jobs',
    phase: 'expand',
    description: 'Track retryable customer Solution installs and their committed receipts',
    onlineSafe: true,
    async apply(db, opts) {
      await ensureColumnOnline(db, { table: 'releases', column: 'solution_installation_id', definition: 'uuid' }, opts);
      await runLockSafeDdl(db, solutionInstallJobsDdl(db.schema), opts);
    },
  },
  {
    id: 'solution-installation-alignment-receipts',
    phase: 'expand',
    description: 'Store guarded live alignment evidence alongside immutable Solution installation receipts',
    onlineSafe: true,
    async apply(db, opts) {
      await runLockSafeDdl(db, solutionAlignmentDdl(db.schema), opts);
    },
  },
  {
    id: 'pipeline-payload-retention-and-unchanged-sync',
    phase: 'expand',
    description: 'Mark snapshots whose payload retention removed, and let sync schedules skip builds of unchanged inputs',
    onlineSafe: true,
    async apply(db, opts) {
      await ensureColumnOnline(db, { table: 'input_snapshots', column: 'payload_expired_at', definition: 'timestamptz' }, opts);
      await ensureColumnOnline(db, {
        table: 'pipeline_sync_schedules', column: 'skip_unchanged', definition: 'boolean NOT NULL DEFAULT false',
      }, opts);
    },
  },
  {
    id: '0.20.0-aifde-outbox-and-bundle-provenance',
    phase: 'expand',
    description: 'Create durable aifde_apply_outbox table/indexes with non-owner grants and expand CandidateBundle evaluator_provenance/policy_config columns',
    onlineSafe: true,
    async apply(db, opts) {
      const s = db.schema;
      await runLockSafeDdl(
        db,
        `CREATE TABLE IF NOT EXISTS ${s}.aifde_apply_outbox (
           proposal_id text NOT NULL,
           artifact_digest text NOT NULL,
           artifact_kind text NOT NULL,
           applied_by text NOT NULL,
           apply_result_json jsonb NOT NULL,
           receipt_payload_json jsonb NOT NULL,
           receipt_status text NOT NULL CHECK (receipt_status IN ('pending', 'recorded', 'failed_retryable')) DEFAULT 'pending',
           receipt_endpoint text,
           idempotency_key text NOT NULL,
           attempt_count integer NOT NULL DEFAULT 0,
           next_retry_at timestamptz,
           last_error text,
           applied_at timestamptz NOT NULL DEFAULT now(),
           recorded_at timestamptz,
           PRIMARY KEY (proposal_id, artifact_digest)
         )`,
        opts,
      );
      await createIndexConcurrently(
        db,
        {
          name: 'aifde_apply_outbox_status_retry_idx',
          table: 'aifde_apply_outbox',
          definition: '(receipt_status, next_retry_at)',
        },
        opts,
      );
      await createIndexConcurrently(
        db,
        {
          name: 'aifde_apply_outbox_proposal_idx',
          table: 'aifde_apply_outbox',
          definition: '(proposal_id)',
        },
        opts,
      );
      await propagateAifdeOutboxGrantsOnline(db, opts);
      const evalsReg = (await db.query<{ reg: string | null }>(
        `SELECT to_regclass($1) AS reg`,
        [`${s}.candidate_bundle_evaluations`],
      )).rows[0]?.reg;
      if (evalsReg) {
        await ensureColumnOnline(
          db,
          {
            table: 'candidate_bundle_evaluations',
            column: 'evaluator_provenance',
            definition: `jsonb NOT NULL DEFAULT '{}'::jsonb`,
          },
          opts,
        );
      }
      const policyReg = (await db.query<{ reg: string | null }>(
        `SELECT to_regclass($1) AS reg`,
        [`${s}.bundle_evaluation_policy`],
      )).rows[0]?.reg;
      if (policyReg) {
        await ensureColumnOnline(
          db,
          {
            table: 'bundle_evaluation_policy',
            column: 'policy_config',
            definition: `jsonb NOT NULL DEFAULT '{}'::jsonb`,
          },
          opts,
        );
      }
    },
  },
  {
    id: '0.20.0-ml-model-lifecycle-registry',
    phase: 'expand',
    description: 'Expand compute_invocations with immutable model artifact provenance columns and create ML model lifecycle tables (training runs, immutable model artifacts, endpoint bindings, prediction outcomes)',
    onlineSafe: true,
    async apply(db, opts) {
      const s = db.schema;
      const computeReg = (await db.query<{ reg: string | null }>(`SELECT to_regclass($1) AS reg`, [`${s}.compute_invocations`])).rows[0]?.reg;
      if (computeReg) {
        await ensureColumnOnline(db, { table: 'compute_invocations', column: 'model_artifact_digest', definition: 'text' }, opts);
        await ensureColumnOnline(db, { table: 'compute_invocations', column: 'model_name', definition: 'text' }, opts);
        await ensureColumnOnline(db, { table: 'compute_invocations', column: 'model_version', definition: 'text' }, opts);
        await ensureColumnOnline(db, { table: 'compute_invocations', column: 'model_binding_id', definition: 'uuid' }, opts);
        await createIndexConcurrently(
          db,
          {
            name: 'compute_invocations_model_artifact_idx',
            table: 'compute_invocations',
            definition: '(owner, ontology, model_artifact_digest, created_at DESC) WHERE model_artifact_digest IS NOT NULL',
          },
          opts,
        );
      }
      await runLockSafeDdl(
        db,
        `CREATE TABLE IF NOT EXISTS ${s}.ml_training_runs (
           id uuid PRIMARY KEY,
           owner text NOT NULL,
           ontology text NOT NULL,
           model_name text NOT NULL,
           target_version text NOT NULL,
           dataset_snapshot_digest text,
           pipeline_build_id uuid,
           input_snapshot_id uuid,
           feature_spec_digest text,
           hyperparameters jsonb NOT NULL DEFAULT '{}'::jsonb,
           metrics jsonb NOT NULL DEFAULT '{}'::jsonb,
           compute_endpoint_name text,
           compute_invocation_id uuid,
           classification jsonb NOT NULL DEFAULT '{"sensitivity":"INTERNAL","compartments":[]}'::jsonb,
           status text NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')) DEFAULT 'queued',
           error text,
           metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
           created_by text NOT NULL,
           created_at timestamptz NOT NULL DEFAULT now(),
           started_at timestamptz,
           completed_at timestamptz
         )`,
        opts,
      );
      await createIndexConcurrently(
        db,
        { name: 'ml_training_runs_lookup', table: 'ml_training_runs', definition: '(owner, ontology, model_name, created_at DESC)' },
        opts,
      );
      await createIndexConcurrently(
        db,
        { name: 'ml_training_runs_status_idx', table: 'ml_training_runs', definition: '(owner, ontology, status, created_at DESC)' },
        opts,
      );
      await runLockSafeDdl(
        db,
        `CREATE TABLE IF NOT EXISTS ${s}.ml_model_artifacts (
           id uuid PRIMARY KEY,
           owner text NOT NULL,
           ontology text NOT NULL,
           artifact_digest text NOT NULL CHECK (artifact_digest ~ '^[a-f0-9]{64}$'),
           model_name text NOT NULL,
           model_version text NOT NULL,
           artifact_kind text NOT NULL CHECK (artifact_kind IN (
             'weights_bundle',
             'container_image',
             'onnx_model',
             'wasm_model',
             'optimizer_package',
             'prompt_model_bundle'
           )),
           artifact_uri text NOT NULL,
           training_run_id uuid REFERENCES ${s}.ml_training_runs(id),
           eval_summary jsonb NOT NULL DEFAULT '{}'::jsonb,
           metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
           classification jsonb NOT NULL DEFAULT '{"sensitivity":"INTERNAL","compartments":[]}'::jsonb,
           payload_digest text NOT NULL,
           created_by text NOT NULL,
           created_at timestamptz NOT NULL DEFAULT now(),
           UNIQUE (owner, ontology, model_name, model_version)
         )`,
        opts,
      );
      await createIndexConcurrently(
        db,
        { name: 'ml_model_artifacts_digest_idx', table: 'ml_model_artifacts', definition: '(owner, ontology, artifact_digest)' },
        opts,
      );
      await createIndexConcurrently(
        db,
        { name: 'ml_model_artifacts_training_run_idx', table: 'ml_model_artifacts', definition: '(owner, ontology, training_run_id) WHERE training_run_id IS NOT NULL' },
        opts,
      );
      await ensureMlModelArtifactsImmutableTriggerOnline(db, opts);
      await runLockSafeDdl(
        db,
        `CREATE TABLE IF NOT EXISTS ${s}.ml_endpoint_model_bindings (
           id uuid PRIMARY KEY,
           sequence bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
           owner text NOT NULL,
           ontology text NOT NULL,
           endpoint_id uuid NOT NULL REFERENCES ${s}.compute_endpoints(id) ON DELETE CASCADE,
           endpoint_name text NOT NULL,
           endpoint_version text NOT NULL,
           model_artifact_id uuid NOT NULL REFERENCES ${s}.ml_model_artifacts(id),
           artifact_digest text NOT NULL CHECK (artifact_digest ~ '^[a-f0-9]{64}$'),
           model_name text NOT NULL,
           model_version text NOT NULL,
           binding_status text NOT NULL CHECK (binding_status IN ('active', 'superseded', 'rolled_back')) DEFAULT 'active',
           previous_binding_id uuid REFERENCES ${s}.ml_endpoint_model_bindings(id),
           bundle_digest text REFERENCES ${s}.candidate_bundles(bundle_digest),
           reason text,
           bound_by text NOT NULL,
           bound_at timestamptz NOT NULL DEFAULT now(),
           deactivated_by text,
           deactivated_at timestamptz
         )`,
        opts,
      );
      await createIndexConcurrently(
        db,
        {
          name: 'ml_endpoint_model_bindings_active_idx',
          table: 'ml_endpoint_model_bindings',
          definition: "(owner, ontology, endpoint_id) WHERE binding_status = 'active'",
          unique: true,
        },
        opts,
      );
      await createIndexConcurrently(
        db,
        { name: 'ml_endpoint_model_bindings_history_idx', table: 'ml_endpoint_model_bindings', definition: '(owner, ontology, endpoint_id, sequence DESC)' },
        opts,
      );
      await createIndexConcurrently(
        db,
        { name: 'ml_endpoint_model_bindings_artifact_idx', table: 'ml_endpoint_model_bindings', definition: '(owner, ontology, artifact_digest, sequence DESC)' },
        opts,
      );
      await runLockSafeDdl(
        db,
        `CREATE TABLE IF NOT EXISTS ${s}.ml_prediction_outcomes (
           id uuid PRIMARY KEY,
           owner text NOT NULL,
           ontology text NOT NULL,
           invocation_id uuid NOT NULL REFERENCES ${s}.compute_invocations(id) ON DELETE CASCADE,
           endpoint_id uuid NOT NULL REFERENCES ${s}.compute_endpoints(id) ON DELETE CASCADE,
           endpoint_name text NOT NULL,
           endpoint_version text NOT NULL,
           model_artifact_digest text,
           model_name text,
           model_version text,
           input_digest text NOT NULL,
           output_digest text,
           predicted_result jsonb,
           actual_value jsonb,
           outcome_label text,
           error_metrics jsonb NOT NULL DEFAULT '{}'::jsonb,
           observed_at timestamptz NOT NULL DEFAULT now(),
           linked_object_type text,
           linked_object_id text,
           decision_id text,
           metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
           classification jsonb NOT NULL DEFAULT '{"sensitivity":"INTERNAL","compartments":[]}'::jsonb,
           recorded_by text NOT NULL,
           recorded_at timestamptz NOT NULL DEFAULT now()
         )`,
        opts,
      );
      await createIndexConcurrently(
        db,
        { name: 'ml_prediction_outcomes_invocation_idx', table: 'ml_prediction_outcomes', definition: '(owner, ontology, invocation_id, observed_at DESC)' },
        opts,
      );
      await createIndexConcurrently(
        db,
        { name: 'ml_prediction_outcomes_model_idx', table: 'ml_prediction_outcomes', definition: '(owner, ontology, model_artifact_digest, observed_at DESC) WHERE model_artifact_digest IS NOT NULL' },
        opts,
      );
      await createIndexConcurrently(
        db,
        { name: 'ml_prediction_outcomes_object_idx', table: 'ml_prediction_outcomes', definition: '(owner, ontology, linked_object_type, linked_object_id) WHERE linked_object_type IS NOT NULL AND linked_object_id IS NOT NULL' },
        opts,
      );
    },
  },
  {
    id: '0.20.1-ml-lifecycle-truncate-trigger-rls-grants',
    phase: 'expand',
    description: 'Repair ml_model_artifacts immutability trigger (OR TRUNCATE), propagate RLS and non-owner grants to ML lifecycle tables/sequence/function, and add concurrent ml_prediction_outcomes_endpoint_idx',
    onlineSafe: true,
    async apply(db, opts) {
      const s = db.schema;
      await ensureMlModelArtifactsImmutableTriggerOnline(db, opts);
      await propagateMlLifecycleRlsAndGrantsOnline(db, opts);
      const outcomesReg = (await db.query<{ reg: string | null }>(
        `SELECT to_regclass($1) AS reg`,
        [`${s}.ml_prediction_outcomes`],
      )).rows[0]?.reg;
      if (outcomesReg) {
        await createIndexConcurrently(
          db,
          {
            name: 'ml_prediction_outcomes_endpoint_idx',
            table: 'ml_prediction_outcomes',
            definition: '(owner, ontology, endpoint_id, observed_at DESC)',
          },
          opts,
        );
      }
    },
  },
  ASYNC_ACTOR_OWNER_MIGRATION,
  {
    id: '0.20.2-ml-evolve-reload-and-outcome-idempotency',
    phase: 'expand',
    description: 'Expand compute_endpoints with reload/health verification columns, ml_endpoint_model_bindings with apollo_delivery_id/reload_receipt, and ml_prediction_outcomes with idempotency_key and partial unique index',
    onlineSafe: true,
    async apply(db, opts) {
      const s = db.schema;
      const endpointsReg = (await db.query<{ reg: string | null }>(`SELECT to_regclass($1) AS reg`, [`${s}.compute_endpoints`])).rows[0]?.reg;
      if (endpointsReg) {
        await ensureColumnOnline(db, { table: 'compute_endpoints', column: 'reload_url', definition: 'text' }, opts);
        await ensureColumnOnline(db, { table: 'compute_endpoints', column: 'health_url', definition: 'text' }, opts);
        await ensureColumnOnline(db, { table: 'compute_endpoints', column: 'reload_timeout_ms', definition: 'integer' }, opts);
        await ensureColumnOnline(db, { table: 'compute_endpoints', column: 'require_verified_reload', definition: 'boolean NOT NULL DEFAULT false' }, opts);
        await ensureColumnOnline(db, { table: 'compute_endpoints', column: 'active_reload_lease_id', definition: 'uuid' }, opts);
        await ensureColumnOnline(db, { table: 'compute_endpoints', column: 'active_reload_lease_expires_at', definition: 'timestamptz' }, opts);
      }
      const bindingsReg = (await db.query<{ reg: string | null }>(`SELECT to_regclass($1) AS reg`, [`${s}.ml_endpoint_model_bindings`])).rows[0]?.reg;
      if (bindingsReg) {
        await ensureColumnOnline(db, { table: 'ml_endpoint_model_bindings', column: 'apollo_delivery_id', definition: 'text' }, opts);
        await ensureColumnOnline(db, { table: 'ml_endpoint_model_bindings', column: 'reload_receipt', definition: 'jsonb' }, opts);
      }
      const outcomesReg = (await db.query<{ reg: string | null }>(`SELECT to_regclass($1) AS reg`, [`${s}.ml_prediction_outcomes`])).rows[0]?.reg;
      if (outcomesReg) {
        await ensureColumnOnline(db, { table: 'ml_prediction_outcomes', column: 'idempotency_key', definition: 'text' }, opts);
        await createIndexConcurrently(
          db,
          {
            name: 'ml_prediction_outcomes_idempotency_idx',
            table: 'ml_prediction_outcomes',
            definition: '(owner, ontology, invocation_id, idempotency_key) WHERE idempotency_key IS NOT NULL',
            unique: true,
          },
          opts,
        );
      }
    },
  },
  {
    id: '0.20.2-native-data-health',
    phase: 'expand',
    description: 'Create owner-RLS-protected native Data Health tables (data_health_checks, data_health_evaluations, data_health_alerts, data_health_delivery_attempts) and propagate RLS and non-owner grants',
    onlineSafe: true,
    async apply(db, opts) {
      for (const ddl of dataHealthTableStatements(db.schema)) {
        await runLockSafeDdl(db, ddl, opts);
      }
      for (const idx of DATA_HEALTH_INDEXES) {
        await createIndexConcurrently(db, idx, opts);
      }
      await propagateDataHealthRlsAndGrantsOnline(db, opts);
    },
  },
  {
    id: '0.20.2-compute-invocation-budget-ledger-entry',
    phase: 'expand',
    description: 'Expand compute_invocations with budget_reservation_id and ledger_entry_id provenance columns for MDN-Agents unified budget ledger reconciliation',
    onlineSafe: true,
    async apply(db, opts) {
      const s = db.schema;
      const invocationsReg = (await db.query<{ reg: string | null }>(`SELECT to_regclass($1) AS reg`, [`${s}.compute_invocations`])).rows[0]?.reg;
      if (invocationsReg) {
        await ensureColumnOnline(db, { table: 'compute_invocations', column: 'budget_reservation_id', definition: 'text' }, opts);
        await ensureColumnOnline(db, { table: 'compute_invocations', column: 'ledger_entry_id', definition: 'text' }, opts);
      }
    },
  },
  {
    id: '0.20.2-model-egress-reconciliations-outbox',
    phase: 'expand',
    description: 'Create model_egress_reconciliations recoverable handle outbox for conservative post-send outcome_unknown holds and late final settlement',
    onlineSafe: true,
    async apply(db, opts) {
      const s = db.schema;
      await runLockSafeDdl(
        db,
        `CREATE TABLE IF NOT EXISTS ${s}.model_egress_reconciliations (
          reservation_id text PRIMARY KEY,
          idempotency_key text NOT NULL,
          owner text NOT NULL,
          tenant_id text NOT NULL,
          route text NOT NULL,
          provider text NOT NULL,
          model text NOT NULL,
          status text NOT NULL,
          outcome text,
          reconcile_pending boolean NOT NULL DEFAULT false,
          actual_input_tokens bigint,
          actual_output_tokens bigint,
          actual_cost_microusd bigint,
          reserved_tokens bigint,
          reserved_cost_microusd bigint,
          ledger_entry_id text,
          provider_request_id text,
          provider_request_id_bound boolean NOT NULL DEFAULT false,
          provider_request_id_claim_token text,
          error_code text,
          expires_at timestamptz,
          created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
          updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
        )`,
        opts,
      );
      await ensureColumnOnline(db, { table: 'model_egress_reconciliations', column: 'actual_input_tokens', definition: 'bigint' }, opts);
      await ensureColumnOnline(db, { table: 'model_egress_reconciliations', column: 'actual_output_tokens', definition: 'bigint' }, opts);
      await ensureColumnOnline(db, { table: 'model_egress_reconciliations', column: 'actual_cost_microusd', definition: 'bigint' }, opts);
      await createIndexConcurrently(
        db,
        {
          name: 'model_egress_reconciliations_owner_status_idx',
          table: 'model_egress_reconciliations',
          definition: '(owner, tenant_id, status, updated_at DESC)',
        },
        opts,
      );
      await createIndexConcurrently(
        db,
        {
          name: 'model_egress_reconciliations_owner_tenant_idem_idx',
          table: 'model_egress_reconciliations',
          unique: true,
          definition: '(owner, tenant_id, idempotency_key)',
        },
        opts,
      );
    },
  },
  {
    id: '0.20.2-model-egress-reconciliations-request-id-bound',
    phase: 'expand',
    description: 'Add 3-state provider_request_id_bound and tentative provider_request_id_claim_token columns to model_egress_reconciliations and backfill existing rows',
    onlineSafe: true,
    async apply(db, opts) {
      const s = db.schema;
      const reg = (await db.query<{ reg: string | null }>(`SELECT to_regclass($1) AS reg`, [`${s}.model_egress_reconciliations`])).rows[0]?.reg;
      if (!reg) return;
      await ensureColumnOnline(db, { table: 'model_egress_reconciliations', column: 'provider_request_id_bound', definition: 'boolean NOT NULL DEFAULT false' }, opts);
      await ensureColumnOnline(db, { table: 'model_egress_reconciliations', column: 'provider_request_id_claim_token', definition: 'text' }, opts);
      await db.query(
        `UPDATE ${s}.model_egress_reconciliations
            SET provider_request_id_bound = true
          WHERE provider_request_id_bound = false
            AND (
              provider_request_id IS NOT NULL
              OR status IN ('settled', 'released')
              OR outcome IN ('succeeded', 'failed', 'canceled', 'failed_unbilled', 'unsent')
            )`,
      );
    },
  },
  {
    id: 'query-usage-v1',
    phase: 'expand',
    description: 'Create task-bound query usage receipts and propagate actor isolation and runtime privileges',
    onlineSafe: true,
    async apply(db, opts) {
      await runLockSafeDdl(db, queryUsageDdl(db.schema), opts);
      await configureQueryUsageAccess(db, opts);
    },
  },
  {
    id: '0.20.2-model-egress-reconciliations-reserved-amounts',
    phase: 'expand',
    description: 'Add reserved_tokens and reserved_cost_microusd columns to model_egress_reconciliations for exact released breakdown reconstruction',
    onlineSafe: true,
    async apply(db, opts) {
      const s = db.schema;
      const reg = (await db.query<{ reg: string | null }>(`SELECT to_regclass($1) AS reg`, [`${s}.model_egress_reconciliations`])).rows[0]?.reg;
      if (!reg) return;
      await ensureColumnOnline(db, { table: 'model_egress_reconciliations', column: 'reserved_tokens', definition: 'bigint' }, opts);
      await ensureColumnOnline(db, { table: 'model_egress_reconciliations', column: 'reserved_cost_microusd', definition: 'bigint' }, opts);
    },
  },
  {
    id: 'pipeline-sync-schedule-deletions',
    phase: 'expand',
    description: 'Persist scoped pipeline sync schedule deletion receipts',
    onlineSafe: true,
    async apply(db, opts) {
      await runLockSafeDdl(db, scheduleDeletionDdl(db.schema), opts);
      await configureScheduleDeletionAccess(db, opts);
    },
  },
  {
    id: 'evolve-publication-monitoring-v1',
    phase: 'expand',
    description: 'Add Evolve branch evidence, exact publication pins and opt-in Workflow monitoring',
    onlineSafe: true,
    async apply(db, opts) {
      // Existing admissions and proposals have no verified pin. Never infer one from a revision or timestamp.
      await ensureColumnOnline(db, { table: 'workflow_runs', column: 'publication_generation', definition: 'bigint' }, opts);
      await createIndexConcurrently(db, {
        table: 'workflow_runs', name: 'workflow_runs_publication',
        definition: '(owner, ontology, workflow_id, publication_generation) WHERE publication_generation IS NOT NULL',
      }, opts);
      for (const column of ['evolve_run_id', 'evolve_binding', 'evolve_actor', 'evolve_requester']) {
        await ensureColumnOnline(db, {
          table: 'ontology_branches', column, definition: column === 'evolve_run_id' ? 'uuid' : 'text',
        }, opts);
      }
      await createIndexConcurrently(db, {
        table: 'ontology_branches', name: 'ontology_branch_evolve_run', unique: true,
        definition: '(author,ontology,evolve_run_id) WHERE evolve_run_id IS NOT NULL',
      }, opts);
      await runLockSafeDdl(db, workflowMonitorTables(db.schema), opts);
      await createIndexConcurrently(db, workflowMonitorIndex, opts);
      await configureWorkflowMonitorAccess(db, opts);
    },
  },
  {
    id: 'solution-alignment-runtime-successors',
    phase: 'expand',
    description: 'Retain append-only evidence for approved Solution runtime alignment successors',
    onlineSafe: true,
    async apply(db, opts) {
      await runLockSafeDdl(db, solutionAlignmentSuccessorDdl(db.schema), opts);
    },
  },
  {
    id: 'workflow-graph-trials-v1',
    phase: 'expand',
    description: 'Add isolated graph trial receipts with owner-scoped append-only access',
    onlineSafe: true,
    async apply(db, opts) {
      await runLockSafeDdl(db, workflowGraphTrialDdl(db.schema), opts);
      await configureGraphTrialAccess(db, opts);
    },
  },
  {
    id: 'workflow-reviewed-effect-v1',
    phase: 'expand',
    description: 'Bind visible result mutations to independent Workflow adjudications',
    onlineSafe: true,
    async apply(db, opts) {
      // Never infer the historical reviewer's visibility from a current reader.
      await ensureColumnOnline(db, { table: 'workflow_outcomes', column: 'review_evidence_digest', definition: 'text' }, opts);
    },
  },
  {
    // Separate id: upgraded sites may already have graph receipts but no revision metadata.
    id: 'workflow-revision-provenance-v1',
    phase: 'expand',
    description: 'Add revision provenance for Workflow publication evidence',
    onlineSafe: true,
    apply: expandWorkflowRevisionProvenance,
  },
  {
    id: 'index-transaction-lock-backoff',
    phase: 'expand',
    description: 'Defer contended index stream heads without blocking independent work',
    onlineSafe: true,
    async apply(db, opts) {
      await ensureColumnOnline(db, { table: 'index_transactions', column: 'retry_at', definition: 'timestamptz' }, opts);
    },
  },
  {
    id: 'pipeline-input-verification-v1',
    phase: 'expand',
    description: 'Pin upstream acquisition receipts on completed unchanged syncs',
    onlineSafe: true,
    async apply(db, opts) {
      await ensureColumnOnline(db, { table: 'pipeline_sync_schedules', column: 'input_verification', definition: 'jsonb' }, opts);
    },
  },
  {
    id: 'link-history-scopes-and-valid-time-v1',
    phase: 'expand',
    description: 'Add from_scope, to_scope, valid_from, and valid_to columns to link_history and cross-scope link cardinality indexes',
    onlineSafe: true,
    async apply(db, opts) {
      await ensureColumnOnline(db, { table: 'link_history', column: 'valid_from', definition: 'timestamptz' }, opts);
      await ensureColumnOnline(db, { table: 'link_history', column: 'valid_to', definition: 'timestamptz' }, opts);
      await ensureColumnOnline(db, { table: 'link_history', column: 'from_scope', definition: 'text' }, opts);
      await ensureColumnOnline(db, { table: 'link_history', column: 'to_scope', definition: 'text' }, opts);
      await ensureColumnOnline(db, { table: 'scenario_approvals', column: 'reviewer_member_access', definition: 'boolean NOT NULL DEFAULT false' }, opts);
      const hasTable = async (name: string) => Boolean((await db.query<{ r: string | null }>('SELECT to_regclass($1) AS r', [`${db.schema}.${name}`])).rows[0]?.r);
      if (await hasTable('time_series_points')) {
        await ensureColumnOnline(db, { table: 'time_series_points', column: 'object_type', definition: 'text' }, opts);
        await ensureColumnOnline(db, { table: 'time_series_points', column: 'object_id', definition: 'text' }, opts);
        await ensureColumnOnline(db, { table: 'time_series_points', column: 'classification', definition: 'jsonb' }, opts);
        await ensureColumnOnline(db, { table: 'time_series_points', column: 'markings', definition: 'jsonb' }, opts);
      }
      if (await hasTable('scheduled_actions')) {
        await ensureColumnOnline(db, { table: 'scheduled_actions', column: 'trigger_depth', definition: 'integer' }, opts);
        await ensureColumnOnline(db, { table: 'scheduled_actions', column: 'parent_workflow_run_id', definition: 'uuid' }, opts);
      }
      if (await hasTable('materialized_links')) {
        await ensureColumnOnline(db, { table: 'materialized_links', column: 'properties', definition: 'jsonb' }, opts);
      }
      await createIndexConcurrently(db, {
        name: 'links_single_from_shared',
        table: 'links',
        unique: true,
        definition: `(projection,type,from_owner,from_type,from_id) WHERE single_from AND (from_owner = 'shared:public' OR from_owner LIKE 'org:%')`,
      }, opts);
      await createIndexConcurrently(db, {
        name: 'links_single_to_shared',
        table: 'links',
        unique: true,
        definition: `(projection,type,to_owner,to_type,to_id) WHERE single_to AND (to_owner = 'shared:public' OR to_owner LIKE 'org:%')`,
      }, opts);
    },
  },
  {
    id: 'osv2-full-text-search-v1',
    phase: 'expand',
    description: 'Create owner-RLS-protected object_search_index table, GIN tsvector index, search helpers, and atomic objects sync trigger',
    onlineSafe: true,
    async apply(db, opts) {
      await runLockSafeDdl(db, fullTextSearchTableDdl(db.schema), opts);
      await ensureColumnOnline(db, { table: 'object_search_index', column: 'truncated', definition: 'boolean NOT NULL DEFAULT false' }, opts);
      for (const index of FULL_TEXT_SEARCH_INDEXES) {
        await createIndexConcurrently(db, index, opts);
      }
      await ensureFullTextSearchTriggerAndGrantsOnline(db, opts);
      for (const table of FULL_TEXT_SEARCH_TABLES) {
        await propagateOwnerRlsOnline(db, table, ['objects'], opts);
        await propagateTableGrantsOnline(db, table, ['objects', 'releases'], ['SELECT', 'INSERT', 'UPDATE', 'DELETE'], opts);
      }
    },
  },
  {
    id: 'osv2-media-sets-v1',
    phase: 'expand',
    description: 'Create owner-RLS-protected MediaSet tables (media_sets, media_blobs, media_items) and propagate RLS and runtime privileges',
    onlineSafe: true,
    async apply(db, opts) {
      await runLockSafeDdl(db, mediaSetTableDdl(db.schema), opts);
      for (const index of MEDIA_SET_INDEXES) {
        await createIndexConcurrently(db, index, opts);
      }
      for (const table of MEDIA_SET_TABLES) {
        await propagateOwnerRlsOnline(db, table, ['objects'], opts);
        await propagateTableGrantsOnline(db, table, ['objects', 'releases'], ['SELECT', 'INSERT', 'UPDATE', 'DELETE'], opts);
      }
    },
  },
  {
    id: 'osv2-datasets-v1',
    phase: 'expand',
    description: 'Create owner-RLS-protected Versioned Dataset tables (datasets, dataset_branches, dataset_transactions, dataset_files, dataset_rows) and propagate RLS and runtime privileges',
    onlineSafe: true,
    async apply(db, opts) {
      await runLockSafeDdl(db, datasetTableDdl(db.schema), opts);
      for (const index of DATASET_INDEXES) {
        await createIndexConcurrently(db, index, opts);
      }
      for (const table of DATASET_TABLES) {
        await propagateOwnerRlsOnline(db, table, ['objects'], opts);
        await propagateTableGrantsOnline(db, table, ['objects', 'releases'], ['SELECT', 'INSERT', 'UPDATE', 'DELETE'], opts);
      }
    },
  },
  {
    id: 'osv2-datasets-parquet-v1',
    phase: 'expand',
    description: 'Add columnar Zstd Parquet blob pointer columns (parquet_blob_key, parquet_sha256, parquet_byte_size) to dataset_transactions',
    onlineSafe: true,
    async apply(db, opts) {
      const s = db.schema;
      await runLockSafeDdl(
        db,
        `ALTER TABLE ${s}.dataset_transactions
           ADD COLUMN IF NOT EXISTS parquet_blob_key text,
           ADD COLUMN IF NOT EXISTS parquet_sha256 text,
           ADD COLUMN IF NOT EXISTS parquet_byte_size bigint`,
        opts,
      );
    },
  },
  residentAlignmentStep,
  {
    id: '0.20.2-pipeline-sync-wallclock-failclosed',
    phase: 'expand',
    description: 'Expand pipeline_sync_schedules with wall-clock daily_at/timezone scheduling and fail-closed auto-pause columns',
    onlineSafe: true,
    async apply(db, opts) {
      const s = db.schema;
      const reg = (await db.query<{ reg: string | null }>(`SELECT to_regclass($1) AS reg`, [`${s}.pipeline_sync_schedules`])).rows[0]?.reg;
      if (!reg) return;
      const notNull = (await db.query<{ attnotnull: boolean }>(
        `SELECT a.attnotnull
           FROM pg_attribute a
          WHERE a.attrelid = to_regclass($1) AND a.attname = 'interval_seconds' AND NOT a.attisdropped`,
        [`${s}.pipeline_sync_schedules`],
      )).rows[0]?.attnotnull;
      if (notNull) {
        await runLockSafeDdl(
          db,
          `ALTER TABLE ${s}.pipeline_sync_schedules ALTER COLUMN interval_seconds DROP NOT NULL`,
          opts,
        );
      }
      await ensureColumnOnline(db, { table: 'pipeline_sync_schedules', column: 'daily_at', definition: 'text' }, opts);
      await ensureColumnOnline(db, { table: 'pipeline_sync_schedules', column: 'timezone', definition: 'text' }, opts);
      await ensureColumnOnline(db, {
        table: 'pipeline_sync_schedules',
        column: 'pause_on_fatal_http_statuses',
        definition: `integer[] NOT NULL DEFAULT '{}'::integer[]`,
      }, opts);
      await ensureColumnOnline(db, {
        table: 'pipeline_sync_schedules',
        column: 'pause_on_fail_closed_header',
        definition: 'boolean NOT NULL DEFAULT true',
      }, opts);
      await ensureCheckConstraintOnline(
        db,
        {
          table: 'pipeline_sync_schedules',
          constraint: 'pipeline_sync_schedules_timing_check',
          checkExpression: PIPELINE_SYNC_TIMING_CHECK_EXPRESSION,
          matchSubstring: 'daily_at',
        },
        opts,
      );
    },
  },
  {
    id: '0.20.2-wave1-f3-automate-storm-egress',
    phase: 'expand',
    description: 'Expand Automate guardrails/storm breaker, process_notifications atomic collapsing & RLS, and native external notification egress',
    onlineSafe: true,
    async apply(db, opts) {
      const s = db.schema;
      const hasTable = async (name: string) => Boolean((await db.query<{ r: string | null }>('SELECT to_regclass($1) AS r', [`${s}.${name}`])).rows[0]?.r);

      // 1. Automate rule pause/storm breaker metadata & workflow_runs.rule_id
      if (await hasTable('object_rules')) {
        await ensureColumnOnline(db, { table: 'object_rules', column: 'status', definition: `text NOT NULL DEFAULT 'active'` }, opts);
        await ensureColumnOnline(db, { table: 'object_rules', column: 'pause_reason', definition: 'text' }, opts);
        await ensureColumnOnline(db, { table: 'object_rules', column: 'paused_at', definition: 'timestamptz' }, opts);
        await ensureColumnOnline(db, { table: 'object_rules', column: 'storm_metrics', definition: 'jsonb' }, opts);
      }
      if (await hasTable('workflow_runs')) {
        await ensureColumnOnline(db, { table: 'workflow_runs', column: 'rule_id', definition: 'uuid' }, opts);
        await createIndexConcurrently(db, {
          name: 'workflow_runs_rule_inflight_idx',
          table: 'workflow_runs',
          definition: `(rule_id) WHERE state = 'working' AND rule_id IS NOT NULL`,
        }, opts);
      }
      for (const ddl of automateGuardrailsTableStatements(s)) {
        await runLockSafeDdl(db, ddl, opts);
      }
      await ensureColumnOnline(db, {
        table: 'automation_rule_trigger_events',
        column: 'admitted',
        definition: 'boolean NOT NULL DEFAULT true',
      }, opts);
      for (const idx of AUTOMATE_GUARDRAILS_INDEXES) {
        await createIndexConcurrently(db, idx, opts);
      }
      for (const table of AUTOMATE_GUARDRAILS_TABLES) {
        await propagateTableGrantsOnline(db, table, ['object_rules', 'workflow_runs', 'releases'], ['SELECT', 'INSERT', 'UPDATE', 'DELETE'], opts);
      }

      // 2. process_notifications additive collapsing & external delivery columns + auxiliary tables
      const hasNotifications = await hasTable('process_notifications');
      if (hasNotifications) {
        for (const col of processNotificationExpandColumns()) {
          await ensureColumnOnline(db, { table: 'process_notifications', column: col.column, definition: col.definition }, opts);
        }
        await ensureCheckConstraintOnline(
          db,
          {
            table: 'process_notifications',
            constraint: 'process_notifications_delivery_state_check',
            checkExpression: PROCESS_NOTIFICATION_DELIVERY_STATE_CHECK,
            matchSubstring: 'delivery_unknown',
          },
          opts,
        );
      }
      for (const ddl of processNotificationAuxiliaryTableStatements(s)) {
        await runLockSafeDdl(db, ddl, opts);
      }
      for (const idx of PROCESS_NOTIFICATION_INDEXES) {
        await createIndexConcurrently(db, idx, opts);
      }

      // Backfill process_notification_dispatch (and actor_owner) for ALL pre-existing pending
      // notifications BEFORE enabling/propagating owner RLS so owner-isolated upgrades never
      // strand pre-upgrade backlog.
      if (hasNotifications) {
        const hasRules = await hasTable('object_rules');
        if (hasRules) {
          await runLockSafeDdl(
            db,
            `UPDATE ${s}.process_notifications pn
                SET actor_owner = COALESCE(r.actor_owner, pn.owner)
               FROM ${s}.object_rules r
              WHERE pn.actor_owner IS NULL AND r.id = pn.rule_id`,
            opts,
          );
          await runLockSafeDdl(
            db,
            `INSERT INTO ${s}.process_notification_dispatch (
               notification_id, owner, actor_owner, tenant_id, ontology, available_at, inbox_state, delivery_state, updated_at
             )
             SELECT
               pn.id,
               pn.owner,
               COALESCE(pn.actor_owner, r.actor_owner, pn.owner),
               COALESCE(NULLIF(pn.tenant_id, ''), pn.ontology),
               pn.ontology,
               pn.available_at,
               pn.state,
               COALESCE(pn.delivery_state, 'local_only'),
               now()
             FROM ${s}.process_notifications pn
             LEFT JOIN ${s}.object_rules r ON r.id = pn.rule_id
             WHERE pn.state = 'pending'
                OR COALESCE(pn.delivery_state, 'local_only') IN ('pending', 'delivery_unknown')
             ON CONFLICT (notification_id) DO NOTHING`,
            opts,
          );
        } else {
          await runLockSafeDdl(
            db,
            `INSERT INTO ${s}.process_notification_dispatch (
               notification_id, owner, actor_owner, tenant_id, ontology, available_at, inbox_state, delivery_state, updated_at
             )
             SELECT
               pn.id,
               pn.owner,
               COALESCE(pn.actor_owner, pn.owner),
               COALESCE(NULLIF(pn.tenant_id, ''), pn.ontology),
               pn.ontology,
               pn.available_at,
               pn.state,
               COALESCE(pn.delivery_state, 'local_only'),
               now()
             FROM ${s}.process_notifications pn
             WHERE pn.state = 'pending'
                OR COALESCE(pn.delivery_state, 'local_only') IN ('pending', 'delivery_unknown')
             ON CONFLICT (notification_id) DO NOTHING`,
            opts,
          );
        }
      }

      // 3. Native notification egress targets & daily counters
      for (const ddl of notificationEgressTableStatements(s)) {
        await runLockSafeDdl(db, ddl, opts);
      }
      for (const idx of NOTIFICATION_EGRESS_INDEXES) {
        await createIndexConcurrently(db, idx, opts);
      }

      // 4. Propagate owner RLS + non-owner runtime grants
      for (const table of [...PROCESS_NOTIFICATION_RLS_TABLES, ...NOTIFICATION_EGRESS_RLS_TABLES]) {
        await propagateOwnerRlsOnline(db, table, ['objects', 'data_health_alerts'], opts);
        await propagateTableGrantsOnline(db, table, ['objects', 'releases'], ['SELECT', 'INSERT', 'UPDATE', 'DELETE'], opts);
      }
      for (const table of ['process_notification_dispatch', ...NOTIFICATION_EGRESS_CONTROL_TABLES]) {
        await propagateTableGrantsOnline(db, table, ['object_rules', 'workflow_runs', 'releases'], ['SELECT', 'INSERT', 'UPDATE', 'DELETE'], opts);
      }
    },
  },
  {
    id: '0.20.2-wave2-f4-unique-keys-partitioned-indexing-quarantine',
    phase: 'expand',
    description: 'Add object_unique_keys with FORCE RLS, partitioned indexing columns and leases, and per-row quarantined_rows expansion',
    onlineSafe: true,
    async apply(db, opts) {
      const s = db.schema;
      const hasTable = async (name: string) =>
        Boolean((await db.query<{ r: string | null }>('SELECT to_regclass($1) AS r', [`${s}.${name}`])).rows[0]?.r);

      // 1. Natural-key uniqueness enforcement table (projection + owner RLS + atomic DELETE cleanup trigger)
      await runLockSafeDdl(db, objectUniqueKeysTableDdl(s), opts);
      for (const idx of OBJECT_UNIQUE_KEYS_INDEXES) {
        await createIndexConcurrently(db, idx, opts);
      }
      await runLockSafeDdl(db, objectUniqueKeysDeleteTriggerFunctionDdl(s), opts);
      await propagateFunctionExecuteOnline(db, `${s}.cleanup_object_unique_keys()`, ['objects', 'releases'], opts);
      const hasUkTrigger = (
        await db.query<{ exists: boolean }>(
          `SELECT EXISTS(
             SELECT 1 FROM pg_trigger
              WHERE tgrelid = to_regclass($1) AND tgname = 'eigos_cleanup_object_unique_keys' AND NOT tgisinternal
           ) AS exists`,
          [`${s}.objects`],
        )
      ).rows[0]?.exists;
      if (!hasUkTrigger) {
        await runLockSafeDdl(db, objectUniqueKeysDeleteTriggerDdl(s), opts);
      }
      await propagateOwnerRlsOnline(db, OBJECT_UNIQUE_KEYS_TABLE, ['objects'], opts);
      await propagateTableGrantsOnline(db, OBJECT_UNIQUE_KEYS_TABLE, ['objects', 'releases'], ['SELECT', 'INSERT', 'UPDATE', 'DELETE'], opts);

      // 2. Partitioned concurrent indexing metadata + lease fencing
      if (await hasTable('index_transactions')) {
        await ensureColumnOnline(db, { table: 'index_transactions', column: 'partition_key', definition: 'text' }, opts);
        await ensureColumnOnline(db, { table: 'index_transactions', column: 'partition_hash', definition: 'integer' }, opts);
        await ensureColumnOnline(
          db,
          { table: 'index_transactions', column: 'enqueue_seq', definition: 'bigint GENERATED BY DEFAULT AS IDENTITY' },
          opts,
        );
        await ensureColumnOnline(
          db,
          { table: 'index_transactions', column: 'entity_keys', definition: `text[] NOT NULL DEFAULT '{}'::text[]` },
          opts,
        );
        await propagateSequenceGrantsOnline(
          db,
          'index_transactions',
          'enqueue_seq',
          ['index_transactions', 'index_streams', 'releases'],
          opts,
        );
        for (const idx of INDEX_PARTITION_INDEXES) {
          await createIndexConcurrently(db, idx, opts);
        }
      }
      await runLockSafeDdl(db, indexPartitionLeasesTableDdl(s), opts);
      await propagateTableGrantsOnline(
        db,
        INDEX_PARTITION_LEASES_TABLE,
        ['index_streams', 'index_transactions', 'releases'],
        ['SELECT', 'INSERT', 'UPDATE', 'DELETE'],
        opts,
      );

      // 3. Per-row quarantined_rows expansion (nullable build_id/input_snapshot_id + unified operator columns)
      if (await hasTable('quarantined_rows')) {
        for (const nullableCol of ['build_id', 'input_snapshot_id'] as const) {
          const notNull = (
            await db.query<{ attnotnull: boolean }>(
              `SELECT a.attnotnull
                 FROM pg_attribute a
                WHERE a.attrelid = to_regclass($1) AND a.attname = $2 AND NOT a.attisdropped`,
              [`${s}.quarantined_rows`, nullableCol],
            )
          ).rows[0]?.attnotnull;
          if (notNull) {
            await runLockSafeDdl(
              db,
              `ALTER TABLE ${s}.quarantined_rows ALTER COLUMN ${nullableCol} DROP NOT NULL`,
              opts,
            );
          }
        }
        for (const col of QUARANTINED_ROWS_EXPAND_COLUMNS) {
          await ensureColumnOnline(db, { table: 'quarantined_rows', column: col.column, definition: col.definition }, opts);
        }
        await ensureCheckConstraintOnline(
          db,
          {
            table: 'quarantined_rows',
            constraint: 'quarantined_rows_source_kind_check',
            checkExpression: QUARANTINED_ROWS_SOURCE_KIND_CHECK,
            matchSubstring: 'upsert',
          },
          opts,
        );
        for (const idx of QUARANTINED_ROWS_EXPAND_INDEXES) {
          await createIndexConcurrently(db, idx, opts);
        }
        await propagateOwnerRlsOnline(db, 'quarantined_rows', ['objects', 'pipeline_builds'], opts);
        await propagateTableGrantsOnline(db, 'quarantined_rows', ['objects', 'releases'], ['SELECT', 'INSERT', 'UPDATE', 'DELETE'], opts);
      }
    },
  },
  {
    id: '0.20.2-wave2-f5-scheduler-egress-semantic-hnsw',
    phase: 'expand',
    description: 'Add PG-leased DataHealthScheduler columns/dispatch indexes with FORCE RLS & grants parity and graceful pgvector HNSW setup',
    onlineSafe: true,
    async apply(db, opts) {
      const s = db.schema;
      const hasTable = async (name: string) =>
        Boolean((await db.query<{ r: string | null }>('SELECT to_regclass($1) AS r', [`${s}.${name}`])).rows[0]?.r);

      // 1. Additive PG-leased DataHealthScheduler columns on data_health_checks
      if (await hasTable('data_health_checks')) {
        for (const col of dataHealthSchedulerExpandColumns()) {
          await ensureColumnOnline(db, { table: 'data_health_checks', column: col.column, definition: col.definition }, opts);
        }
      }

      // 2. Non-RLS worker dispatch index tables (mirroring process_notification_dispatch / pipeline_sync_schedules)
      for (const ddl of dataHealthDispatchTableStatements(s)) {
        // Dispatch DDL includes CREATE TABLE + CREATE INDEX; apply table DDL with lock-safe wrapper
        if (/^\s*CREATE\s+TABLE\b/i.test(ddl)) {
          await runLockSafeDdl(db, ddl, opts);
        }
      }
      for (const idx of DATA_HEALTH_SCHEDULER_INDEXES) {
        if (await hasTable(idx.table)) {
          await createIndexConcurrently(db, idx, opts);
        }
      }

      // 3. Backfill dispatch rows for pre-existing checks & unresolved external alerts BEFORE RLS/worker startup
      if ((await hasTable('data_health_checks')) && (await hasTable('data_health_check_dispatch'))) {
        await runLockSafeDdl(
          db,
          `INSERT INTO ${s}.data_health_check_dispatch (
             check_id, owner, actor_owner, ontology, enabled, interval_seconds, next_run_at, updated_at
           )
           SELECT
             id,
             owner,
             created_by,
             ontology,
             enabled,
             COALESCE(eval_interval_seconds, 60),
             COALESCE(next_eval_at, clock_timestamp()),
             clock_timestamp()
           FROM ${s}.data_health_checks
           ON CONFLICT (check_id) DO NOTHING`,
          opts,
        );
      }
      if ((await hasTable('data_health_alerts')) && (await hasTable('data_health_alert_dispatch'))) {
        await runLockSafeDdl(
          db,
          `INSERT INTO ${s}.data_health_alert_dispatch (
             alert_id, check_id, owner, actor_owner, ontology, delivery_state, emitted_at, updated_at
           )
           SELECT
             a.id,
             a.check_id,
             a.owner,
             COALESCE(c.created_by, a.owner),
             a.ontology,
             a.delivery_state,
             a.emitted_at,
             clock_timestamp()
           FROM ${s}.data_health_alerts a
           LEFT JOIN ${s}.data_health_checks c ON c.id = a.check_id
           WHERE a.egress_target IS NOT NULL
             AND a.check_id IS NOT NULL
             AND a.delivery_state IN ('pending', 'delivery_unknown')
           ON CONFLICT (alert_id) DO NOTHING`,
          opts,
        );
      }

      // 4. Propagate owner RLS + non-owner CRUD grants across Data Health tables and dispatch indexes
      await propagateDataHealthRlsAndGrantsOnline(db, opts);

      // 5. Opportunistically ensure pgvector HNSW indexes when available (degrades gracefully on standard PG17)
      await ensurePgvectorHnswIndexesOnline(db, { m: 16, efConstruction: 64, concurrent: true });
    },
  },
  {
    id: 'pipeline-build-execution-lease-v1',
    phase: 'expand',
    description: 'Track execution leases for newly started pipeline builds',
    onlineSafe: true,
    async apply(db, opts) {
      await ensureColumnOnline(db, { table: 'pipeline_builds', column: 'execution_lease_until', definition: 'timestamptz' }, opts);
    },
  },
  {
    id: 'pipeline-build-sync-schedule-v1',
    phase: 'expand',
    description: 'Identify builds shared with an unchanged-input pipeline schedule',
    onlineSafe: true,
    async apply(db, opts) {
      await ensureColumnOnline(db, { table: 'pipeline_builds', column: 'sync_schedule_id', definition: 'uuid' }, opts);
      await ensureColumnOnline(db, { table: 'input_snapshots', column: 'capture_started_at', definition: 'timestamptz' }, opts);
      await ensureColumnOnline(db, { table: 'pipeline_sync_schedules', column: 'confirmed_capture_at', definition: 'timestamptz' }, opts);
    },
  },
  {
    id: 'index-transactions-replacement-scope-v1',
    phase: 'expand',
    description: 'Index replacement evidence for expired pipeline build recovery',
    onlineSafe: true,
    async apply(db, opts) {
      const table = 'index_transactions';
      const present = await db.query('SELECT to_regclass($1) AS reg', [`${db.schema}.${table}`]);
      if (!present.rows[0]?.reg) return;
      // Keep ordinary historical payloads out of the evidence scan, across all transaction states.
      await createIndexConcurrently(db, {
        name: 'index_transactions_replacement_scope',
        table,
        definition: `(owner, ontology) WHERE input ? 'replacement'`,
      }, opts);
    },
  },
  {
    id: 'time-series-points-metadata-indexes-v1',
    phase: 'expand',
    description: 'Partial indexes on time_series_points for O(1) CRS, object binding, classification, and markings checks during ingestion',
    onlineSafe: true,
    async apply(db, opts) {
      const table = 'time_series_points';
      const present = await db.query('SELECT to_regclass($1) AS reg', [`${db.schema}.${table}`]);
      if (!present.rows[0]?.reg) return;
      await createIndexConcurrently(db, {
        name: 'time_series_points_crs_meta',
        table,
        definition: `(owner, projection, sync, series_id) WHERE crs IS NOT NULL`,
      }, opts);
      await createIndexConcurrently(db, {
        name: 'time_series_points_bound_object',
        table,
        definition: `(owner, projection, sync, series_id, recorded_at DESC) WHERE object_type IS NOT NULL AND object_id IS NOT NULL`,
      }, opts);
      await createIndexConcurrently(db, {
        name: 'time_series_points_classification',
        table,
        definition: `(owner, projection, sync, series_id, recorded_at DESC) WHERE classification IS NOT NULL`,
      }, opts);
      await createIndexConcurrently(db, {
        name: 'time_series_points_markings',
        table,
        definition: `(owner, projection, sync, series_id, recorded_at DESC) WHERE markings IS NOT NULL`,
      }, opts);
    },
  },
  {
    id: 'data-health-check-pages-v1',
    phase: 'expand',
    description: 'Index owner-scoped health checks for timestamp and ID pagination',
    onlineSafe: true,
    async apply(db, opts) {
      await createIndexConcurrently(db, DATA_HEALTH_PAGE_INDEX, opts);
    },
  },
  {
    id: 'pipeline-builds-health-indexes-v1',
    phase: 'expand',
    description: 'Index completed and running pipeline builds for freshness checks',
    onlineSafe: true,
    async apply(db, opts) {
      const present = await db.query('SELECT to_regclass($1) AS reg', [`${db.schema}.pipeline_builds`]);
      if (!present.rows[0]?.reg) return;
      for (const idx of PIPELINE_FRESHNESS_INDEXES) await createIndexConcurrently(db, idx, opts);
    },
  },
  {
    id: 'scenario-approval-decision-id-v1',
    phase: 'expand',
    description: 'Bind newly captured decisions to their original Scenario approvals',
    onlineSafe: true,
    async apply(db, opts) {
      const table = 'scenario_approvals';
      if (!(await db.query('SELECT to_regclass($1) AS reg', [`${db.schema}.${table}`])).rows[0]?.reg) return;
      await ensureColumnOnline(db, { table, column: 'decision_id', definition: 'text' }, opts);
      await ensureColumnOnline(db, { table, column: 'decision_verify_by', definition: 'timestamptz' }, opts);
      await createIndexConcurrently(db, {
        name: 'scenario_approvals_decision_id', table, unique: true, definition: '(decision_id) WHERE decision_id IS NOT NULL',
      }, opts);
    },
  },
  {
    id: '0.20.3-client-clearances',
    phase: 'expand',
    description: 'Store per-client read clearances and invalidate permission snapshots on changes',
    onlineSafe: true,
    async apply(db, opts) {
      await initializeClientClearances(db);
      const workerTables = ['index_transactions', 'inbound_listeners', 'observation_interests', 'process_notifications', 'object_rules'];
      for (const table of ['pipeline_sync_schedules', 'data_health_checks', 'data_health_alerts', ...workerTables]) {
        if (!(await db.query('SELECT to_regclass($1) AS reg', [`${db.schema}.${table}`])).rows[0]?.reg) continue;
        await ensureColumnOnline(db, { table, column: 'client_id', definition: 'text' }, opts);
        if (workerTables.includes(table)) {
          await ensureColumnOnline(db, { table, column: 'member_access', definition: 'boolean' }, opts);
        }
      }
      await propagateTableGrantsOnline(db, 'client_clearances', ['resource_grants'], ['SELECT'], opts);
    },
  },
  {
    id: '0.20.3-on-behalf-of',
    phase: 'expand',
    description: 'Register delegated MCP clients and audit the verified person and service',
    onlineSafe: true,
    async apply(db, opts) {
      await initializeOnBehalfOf(db);
      await propagateDelegationGrants(db, opts);
    },
  },
  {
    id: '0.20.3-agent-run-egress',
    phase: 'expand',
    description: 'Bind process rule notifications to registered agent workflow definitions',
    onlineSafe: true,
    apply: expandAgentRunEgress,
  },
  {
    id: 'workbench-sessions-v1',
    phase: 'expand',
    description: 'Create Workbench login storage in installations upgraded before cookie sessions',
    onlineSafe: true,
    async apply(db, opts) {
      await runLockSafeDdl(db, workbenchSessionTableDdl(db.schema), opts);
      for (const index of WORKBENCH_SESSION_INDEXES) await createIndexConcurrently(db, index, opts);
    },
  },
];

async function expandAgentRunEgress(db: Database, opts: ResolvedOnlineMigrationOptions) {
  await ensureColumnOnline(db, { table: 'process_notifications', column: 'agent_binding', definition: 'jsonb' }, opts);
  await ensureColumnOnline(db, {
    table: 'process_notification_delivery_attempts', column: 'operator_reconciliation', definition: 'boolean',
  }, opts);
  await ensureColumnOnline(db, { table: 'notification_egress_targets', column: 'workflow', definition: 'uuid' }, opts);
  await ensureCheckConstraintOnline(db, {
    table: 'notification_egress_targets',
    constraint: 'notification_egress_targets_egress_type_check',
    checkExpression: notificationEgressTypeCheck,
    matchSubstring: 'agent_run',
  }, opts);
}

async function propagateDelegationGrants(db: Database, opts: ResolvedOnlineMigrationOptions) {
  await propagateTableGrantsOnline(db, 'on_behalf_of_clients', ['resource_grants'], ['SELECT'], opts);
  await propagateTableGrantsOnline(db, 'on_behalf_of_audit', ['tasks'], ['INSERT'], opts);
}

async function revisionProvenancePlan(db: Database) {
  const table = `${db.schema}.workflow_revisions`;
  const constraint = 'workflow_revisions_source_check';
  const columns = await db.query<{
    name: string; type: string; required: boolean; expression: string | null; ordinary: boolean;
  }>(`SELECT a.attname AS name, a.atttypid::regtype::text AS type, a.attnotnull AS required,
             pg_get_expr(d.adbin,d.adrelid) AS expression, a.attgenerated='' AND a.attidentity='' AS ordinary
        FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
       WHERE a.attrelid=to_regclass($1) AND NOT a.attisdropped
         AND a.attname IN ('workflow_id','source','source_ref','base_revision')`, [table]);
  const present = new Map(columns.rows.map(c => [c.name, c]));
  if (!present.has('workflow_id')) throw new Conflict('Missing workflow_revisions table or identity. Run maintenance upgrade');
  const additions: string[] = [];
  for (const name of ['source', 'source_ref', 'base_revision']) {
    const col = present.get(name);
    const type = name === 'base_revision' ? 'integer' : 'text';
    const source = name === 'source';
    if (!col) {
      additions.push(`ADD COLUMN IF NOT EXISTS ${name} ${type}${source ? " NOT NULL DEFAULT 'manual'" : ''}`);
    } else if (!col.ordinary || col.type !== type || col.required !== source ||
        col.expression !== (source ? "'manual'::text" : null)) {
      throw new Conflict(`Incompatible workflow_revisions.${name}`);
    }
  }
  const checks = await db.query<{ name: string; expression: string; validated: boolean }>(
    `SELECT c.conname AS name, pg_get_expr(c.conbin,c.conrelid) AS expression, c.convalidated AS validated
       FROM pg_constraint c
      WHERE c.conrelid=to_regclass($1) AND (c.conname=$2 OR (c.contype='c' AND EXISTS (
        SELECT 1 FROM pg_attribute a WHERE a.attrelid=c.conrelid AND a.attname='source' AND a.attnum=ANY(c.conkey))))`,
    [table, constraint]);
  const check = checks.rows[0];
  if (checks.rows.length > 1 || (check && (check.name !== constraint || check.expression !== workflowRevisionSourceCheck)))
    throw new Conflict('Incompatible workflow_revisions.source constraint');
  // Install the source check in the same metadata change. Validation can resume after an interrupted scan.
  if (!check) additions.push(`ADD CONSTRAINT ${constraint} CHECK ${workflowRevisionSourceCheck} NOT VALID`);
  return { table, constraint, additions, validated: check?.validated };
}

async function expandWorkflowRevisionProvenance(db: Database, opts: ResolvedOnlineMigrationOptions) {
  let plan = await revisionProvenancePlan(db);
  if (plan.additions.length) {
    try {
      await runLockSafeDdl(db, `ALTER TABLE ${plan.table} ${plan.additions.join(', ')}`, opts);
    } catch (error) {
      // A peer may have installed the constraint while we waited for the same table lock.
      if ((error as { code?: string }).code !== '42710') throw error;
    }
    plan = await revisionProvenancePlan(db);
    if (plan.additions.length) throw new Conflict('Incomplete workflow revision expansion');
  }
  if (!plan.validated) await runLockSafeDdl(db, `ALTER TABLE ${plan.table} VALIDATE CONSTRAINT ${plan.constraint}`, opts);
}

async function configureGraphTrialAccess(db: Database, opts: ResolvedOnlineMigrationOptions) {
  await propagateOwnerRlsOnline(db, 'workflow_graph_receipts', ['objects', 'workflow_trial_receipts'], opts, true);
  await propagateTableGrantsOnline(db, 'workflow_graph_receipts', ['workflow_trial_receipts'], ['SELECT', 'INSERT'], opts);
}

async function configureWorkflowMonitorAccess(db: Database, opts: ResolvedOnlineMigrationOptions) {
  // Only the Worker dispatch queue is cross-owner. Secure reports before granting runtime access.
  const protectedTables = ['workflow_outcomes', 'workflow_monitor_reports', 'workflow_monitor_alerts'];
  for (const table of protectedTables)
    await propagateOwnerRlsOnline(db, table, ['objects', 'workflow_trial_receipts'], opts, true);
  for (const table of protectedTables) {
    const privileges = table === 'workflow_monitor_reports'
      ? ['SELECT', 'INSERT', 'UPDATE', 'DELETE'] as const : ['SELECT', 'INSERT'] as const;
    await propagateTableGrantsOnline(db, table, ['workflow_runs'], privileges, opts);
  }
  await propagateTableGrantsOnline(db, 'workflow_monitor_schedule', ['workflow_runs'], ['SELECT', 'INSERT', 'UPDATE'], opts);
}

async function configureScheduleDeletionAccess(db: Database, opts: ResolvedOnlineMigrationOptions) {
  const table = 'pipeline_sync_schedule_deletions';
  await propagateOwnerRlsOnline(db, table, ['pipeline_definitions'], opts);
  await propagateTableGrantsOnline(db, table, ['pipeline_sync_schedules'], ['INSERT'], opts);
}

async function schemaColumnsMap(db: Database): Promise<Map<string, Set<string>>> {
  const schemaName = db.schema.slice(1, -1);
  const res = await db.query<{ relname: string; attname: string }>(
    `SELECT c.relname, a.attname
       FROM pg_attribute a
       JOIN pg_class c ON c.oid = a.attrelid
       JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1 AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped`,
    [schemaName],
  );
  const map = new Map<string, Set<string>>();
  for (const row of res.rows) {
    let set = map.get(row.relname);
    if (!set) {
      set = new Set();
      map.set(row.relname, set);
    }
    set.add(row.attname);
  }
  return map;
}

async function assertUnrestrictedUpgradeRole(db: Database): Promise<void> {
  const rls = (await db.query<{ restricted: boolean }>(
    `SELECT coalesce(row_security_active(to_regclass($1)), false)
       AND EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid=to_regclass($1) AND NOT p.polpermissive) AS restricted`,
    [`${db.schema}.objects`],
  )).rows[0];
  if (rls?.restricted) {
    throw new Conflict('Storage upgrade requires the schema owner or catalog admin role without restrictive owner RLS');
  }
}

/**
 * Classifies whether upgrading this installation's publication storage can execute safely in
 * zero-downtime `online` mode (read-only catalog check, zero `ACCESS EXCLUSIVE` locks on core tables)
 * or requires a `maintenance` window (pending core DDL, legacy table rewrites, or release projection backfill).
 */
export async function classifyPublicationStorageUpgrade(db: Database): Promise<StorageUpgradeClassification> {
  const colsByTable = await schemaColumnsMap(db);
  const objectCols = colsByTable.get('objects');
  if (!objectCols || objectCols.size === 0) {
    return {
      mode: 'maintenance',
      freshDatabase: true,
      legacyProjectionRewrite: false,
      legacyTaskOntologyRewrite: false,
      legacyLinksScopeRewrite: false,
      legacyReleaseBackfill: false,
      missingCoreColumns: [],
      reasons: ['fresh_database_requires_install'],
    };
  }
  await assertUnrestrictedUpgradeRole(db);

  const legacyProjectionRewrite = !objectCols.has('projection');
  const taskCols = colsByTable.get('tasks');
  const legacyTaskOntologyRewrite = Boolean(taskCols?.size) && !taskCols!.has('ontology');
  const linkCols = colsByTable.get('links');
  const legacyLinksScopeRewrite = Boolean(linkCols?.size) && (!linkCols!.has('from_owner') || !linkCols!.has('to_owner'));

  const releaseCols = colsByTable.get('releases');
  let legacyReleaseBackfill = false;
  if (releaseCols && releaseCols.size > 0) {
    if (!releaseCols.has('projection')) {
      legacyReleaseBackfill = true;
    } else {
      const pending = await db.query(`SELECT 1 FROM ${db.schema}.releases WHERE projection IS NULL LIMIT 1`);
      legacyReleaseBackfill = Boolean(pending.rowCount);
    }
  }

  const missingCoreColumns: string[] = [];
  for (const [table, required] of Object.entries(REQUIRED_CORE_COLUMNS)) {
    const present = colsByTable.get(table);
    for (const col of required) {
      if (!present || !present.has(col)) {
        missingCoreColumns.push(`${table}.${col}`);
      }
    }
  }

  const reasons: string[] = [];
  if (legacyProjectionRewrite) reasons.push('legacy_projection_table_rewrite');
  if (legacyTaskOntologyRewrite) reasons.push('legacy_task_ontology_pk_rewrite');
  if (legacyLinksScopeRewrite) reasons.push('legacy_links_scope_generated_columns_rewrite');
  if (legacyReleaseBackfill) reasons.push('legacy_release_projection_backfill');
  if (missingCoreColumns.length > 0) reasons.push(`pending_core_schema_ddl:${missingCoreColumns.slice(0, 5).join(',')}`);

  return {
    mode: reasons.length === 0 ? 'online' : 'maintenance',
    freshDatabase: false,
    legacyProjectionRewrite,
    legacyTaskOntologyRewrite,
    legacyLinksScopeRewrite,
    legacyReleaseBackfill,
    missingCoreColumns,
    reasons,
  };
}

/**
 * Upgrades publication storage in place.
 *
 * - Default (`mode: 'maintenance'`): preserves offline legacy table rewrites, full `db.initialize()`, and release backfill.
 * - Zero-downtime (`mode: 'online'`): verifies via read-only `pg_attribute` catalog inspection that all required core
 *   tables/columns exist and no legacy rewrite/backfill is pending, applies only lock-bounded additive expand migrations
 *   without touching active core tables, and fails closed with `Conflict` if maintenance DDL is needed.
 */
export async function upgradePublicationStorage(
  db: Database,
  options: StorageUpgradeOptions = {},
): Promise<StorageUpgradeResult> {
  const requestedMode: StorageUpgradeMode = options.mode ?? 'maintenance';
  const classification = await classifyPublicationStorageUpgrade(db);

  if (requestedMode === 'online') {
    if (classification.mode !== 'online') {
      throw new Conflict(
        `Online storage upgrade refused: schema requires maintenance mode (${classification.reasons.join(', ')})`,
      );
    }
    const migration = await applySchemaMigrations(db, CURRENT_ONLINE_SCHEMA_STEPS, { ...options, mode: 'online' });
    return {
      ...classification,
      applied: migration.applied,
      skipped: migration.skipped,
      lockRetries: migration.lockRetries,
    };
  }

  const maintenanceOpts = resolveOnlineMigrationOptions(options);
  if (classification.freshDatabase) {
    await db.initialize();
    await expandWorkflowRevisionProvenance(db, maintenanceOpts);
    for (const step of CURRENT_ONLINE_SCHEMA_STEPS) await recordSchemaMigration(db, step);
    return {
      ...classification,
      applied: CURRENT_ONLINE_SCHEMA_STEPS.map(s => s.id),
      skipped: [],
      lockRetries: 0,
    };
  }

  if (classification.legacyProjectionRewrite) await db.transaction(async client => {
    await db.query(`LOCK TABLE ${db.schema}.objects,${db.schema}.links,${db.schema}.tasks IN ACCESS EXCLUSIVE MODE`, [], client);
    if ((await db.query(`SELECT 1 FROM ${db.schema}.tasks WHERE state IN('submitted','working','input-required') LIMIT 1`, [], client)).rowCount) throw new Error('Drain unfinished tasks before upgrading storage');
    const active = (await db.query(`SELECT release FROM ${db.schema}.ontology`, [], client)).rows;
    if (active.length !== 1) throw new Error('Legacy rows require one existing ontology authority');
    for (const table of ['links', 'objects']) {
      const constraints = (await db.query(`SELECT conname FROM pg_constraint WHERE conrelid=$1::regclass AND contype IN('p','f')`, [`${db.schema}.${table}`], client)).rows;
      for (const row of constraints) await db.query(`ALTER TABLE ${db.schema}.${table} DROP CONSTRAINT "${String(row.conname).replaceAll('"', '""')}"`, [], client);
      await db.query(`ALTER TABLE ${db.schema}.${table} ADD COLUMN projection text`, [], client);
      await db.query(`UPDATE ${db.schema}.${table} SET projection=$1`, [active[0]!.release], client);
      await db.query(`ALTER TABLE ${db.schema}.${table} ALTER COLUMN projection SET NOT NULL`, [], client);
    }
    await db.query(`ALTER TABLE ${db.schema}.objects ADD PRIMARY KEY(projection,owner,type,id);
      ALTER TABLE ${db.schema}.links ADD PRIMARY KEY(projection,owner,type,from_type,from_id,to_type,to_id);
      ALTER TABLE ${db.schema}.links ADD FOREIGN KEY(projection,owner,from_type,from_id) REFERENCES ${db.schema}.objects(projection,owner,type,id);
      ALTER TABLE ${db.schema}.links ADD FOREIGN KEY(projection,owner,to_type,to_id) REFERENCES ${db.schema}.objects(projection,owner,type,id);
      DROP INDEX IF EXISTS ${db.schema}.links_reverse;
      DROP INDEX IF EXISTS ${db.schema}.links_single_from;
      DROP INDEX IF EXISTS ${db.schema}.links_single_to;`, [], client);
  });
  await db.initialize();
  // IF NOT EXISTS cannot verify columns or resume a pending check before the ledger is sealed.
  await expandWorkflowRevisionProvenance(db, maintenanceOpts);
  await expandAgentRunEgress(db, maintenanceOpts);
  await propagateTableGrantsOnline(db, 'client_clearances', ['resource_grants'], ['SELECT'], maintenanceOpts);
  await propagateDelegationGrants(db, maintenanceOpts);
  await configureScheduleDeletionAccess(db, maintenanceOpts);
  await propagateAifdeOutboxGrantsOnline(db, maintenanceOpts);
  await propagateMlLifecycleRlsAndGrantsOnline(db, maintenanceOpts);
  await propagateDataHealthRlsAndGrantsOnline(db, maintenanceOpts);
  await configureQueryUsageAccess(db, maintenanceOpts);
  await configureWorkflowMonitorAccess(db, maintenanceOpts);
  await configureGraphTrialAccess(db, maintenanceOpts);
  await ensureFullTextSearchTriggerAndGrantsOnline(db, maintenanceOpts);
  for (const table of [...FULL_TEXT_SEARCH_TABLES, ...MEDIA_SET_TABLES, ...DATASET_TABLES, OBJECT_UNIQUE_KEYS_TABLE, 'quarantined_rows']) {
    await propagateOwnerRlsOnline(db, table, ['objects'], maintenanceOpts);
    await propagateTableGrantsOnline(db, table, ['objects', 'releases'], ['SELECT', 'INSERT', 'UPDATE', 'DELETE'], maintenanceOpts);
  }
  await propagateTableGrantsOnline(
    db,
    INDEX_PARTITION_LEASES_TABLE,
    ['index_streams', 'index_transactions', 'releases'],
    ['SELECT', 'INSERT', 'UPDATE', 'DELETE'],
    maintenanceOpts,
  );
  await initializeSchemaMigrations(db);
  for (const step of CURRENT_ONLINE_SCHEMA_STEPS) await recordSchemaMigration(db, step);
  const releases = (await db.query(`SELECT digest,body FROM ${db.schema}.releases WHERE projection IS NULL ORDER BY created_at`)).rows;
  if (!releases.length) {
    return {
      ...classification,
      applied: [],
      skipped: CURRENT_ONLINE_SCHEMA_STEPS.map(s => s.id),
      lockRetries: 0,
    };
  }
  const current = (await db.query(`SELECT release FROM ${db.schema}.ontology`)).rows[0]!.release;
  await db.transaction(async client => {
    const objects = (await db.query(`SELECT owner,type,id,revision,properties FROM ${db.schema}.objects WHERE projection=$1`, [current], client)).rows;
    const links = (await db.query(`SELECT owner,type,from_type,from_id,to_type,to_id FROM ${db.schema}.links WHERE projection=$1`, [current], client)).rows;
    for (const release of releases) {
      const model = new Ontology(release.body);
      if (model.digest !== release.digest) throw new Error('Stored definition differs from its original fingerprint');
      const rows = objects.filter(row => model.objects.has(row.type)).map(row => ({ ...row, properties: model.parseObject({ type: row.type, id: row.id },
        Object.fromEntries(Object.entries(row.properties).filter(([name]) => model.object(row.type).properties[name]))) }));
      for (let i = 0; i < rows.length; i += 500) await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,revision,properties)
        SELECT $1,owner,type,id,revision,properties FROM jsonb_to_recordset($2::jsonb) AS r(owner text,type text,id text,revision bigint,properties jsonb)
        ON CONFLICT(projection,owner,type,id) DO UPDATE SET properties=excluded.properties`, [release.digest, JSON.stringify(rows.slice(i, i + 500))], client);
      const edges = links.filter(row => model.links.has(row.type)).map(row => ({ ...row, single_from: model.links.get(row.type)!.from.cardinality === 'one', single_to: model.links.get(row.type)!.to.cardinality === 'one' }));
      for (let i = 0; i < edges.length; i += 500) await db.query(`INSERT INTO ${db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to)
        SELECT $1,owner,type,from_type,from_id,to_type,to_id,single_from,single_to FROM jsonb_to_recordset($2::jsonb) AS r(owner text,type text,from_type text,from_id text,to_type text,to_id text,single_from boolean,single_to boolean) ON CONFLICT DO NOTHING`, [release.digest, JSON.stringify(edges.slice(i, i + 500))], client);
      await db.query(`UPDATE ${db.schema}.releases SET definition_digest=$2,projection=$1,runtime_id='legacy-readonly',bindings='{"functions":{},"sources":{}}',state=$3 WHERE digest=$1`, [release.digest, model.digest, release.digest === current ? 'active' : 'retired'], client);
      const requirements: Requirement[] = model.document.objectTypes.flatMap(type => [
        { ontology: model.document.id, permission: 'view_objects' as const, resource: resource(model.document.id, 'object', type.apiName) },
        ...Object.keys(type.properties).map(name => ({ ontology: model.document.id, permission: 'view_property' as const, resource: resource(model.document.id, 'property', `${type.apiName}/${name}`) })),
      ]);
      await db.query(`UPDATE ${db.schema}.tasks SET result_permissions=$2 WHERE release=$1 AND result_permissions IS NULL`, [release.digest, JSON.stringify(requirements)], client);
    }
  });
  return {
    ...classification,
    applied: [],
    skipped: CURRENT_ONLINE_SCHEMA_STEPS.map(s => s.id),
    lockRetries: 0,
  };
}
