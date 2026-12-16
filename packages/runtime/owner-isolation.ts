import { Conflict, InvalidInput } from '../core/identity.js';
import type { Database } from './database.js';

// Receipts are private to the initiating actor, even when the query reads shared data.
export const queryUsageOwnerPredicate = "actor_owner=nullif(current_setting('eigos.owner',true),'')";

export interface OwnerIsolationOptions {
  /** `online` skips already-configured tables so no `ACCESS EXCLUSIVE` lock is acquired on active tables. */
  mode?: 'maintenance' | 'online';
  lockTimeoutMs?: number;
  maxLockAttempts?: number;
  /** Additional solution-defined tables to protect with strict `owner = current_owner` RLS policies. */
  extraStrictPrivateTables?: readonly string[];
}

export interface AssertOwnerIsolationOptions {
  /** Additional solution-defined tables expected to have strict owner-isolation RLS enabled. */
  extraStrictPrivateTables?: readonly string[];
}

// Dispatch and administration use separate tables and permissions. The business
// graph, proposed edits and their committed journals use a scoped tenant predicate:
// strictly isolated private rows (`owner = current_owner`) plus verified shared
// Organization (`org:<id>`) and Shared Catalog (`shared:public`) partitions.
const protectedTables = [
  'objects', 'links', 'source_values', 'object_edits', 'edit_history', 'link_history', 'change_commits',
  'scenario_objects', 'scenario_links', 'scenario_actions', 'scenario_approvals',
  'actions', 'action_changes', 'action_undo_requests', 'execution_trace',
  'materializations', 'semantic_vectors', 'geometry_blobs', 'object_views', 'object_sets', 'entity_bindings', 'entity_binding_history',
  'machinery_history', 'scenario_evaluation_suites', 'scenario_evaluation_runs', 'workflow_trial_receipts', 'workflow_graph_receipts', 'workflow_outcomes', 'workflow_monitor_alerts', 'workflow_monitor_reports',
  'inbound_deliveries', 'inbound_stream_batches', 'time_series_points', 'query_usage_v1',
  'data_connections', 'input_snapshots',
  'pipeline_sync_schedule_deletions', 'pipeline_definitions', 'pipeline_builds', 'quarantined_rows', 'pipeline_row_outcomes', 'lineage_edges',
  'candidate_bundles', 'candidate_bundle_evaluations', 'solution_installations', 'solution_install_jobs', 'solution_installation_alignments',
  'solution_alignment_successors',
  'compute_endpoints', 'compute_invocations', 'compute_callback_receipts',
  'ml_training_runs', 'ml_model_artifacts', 'ml_endpoint_model_bindings', 'ml_prediction_outcomes',
  'data_health_checks', 'data_health_evaluations', 'data_health_alerts', 'data_health_delivery_attempts',
] as const;
const capturedTables = ['materialized_objects', 'materialized_links'] as const;
const strictPrivateTables = new Set<string>(['inbound_deliveries', 'inbound_stream_batches']);
const registeredStrictPrivateTables = new Set<string>();
const tables = [...protectedTables, ...capturedTables];
const policy = 'eigos_owner_isolation';
const tableIdentifierPattern = /^[a-z_][a-z0-9_]{0,62}$/;

function validateStrictPrivateTableName(table: string): string {
  if (!tableIdentifierPattern.test(table)) {
    throw new InvalidInput(`Invalid table name for strict private owner isolation: ${table}`);
  }
  return table;
}

/** Registers a solution-defined table to receive strict `owner = current_owner` RLS during install & startup verification. */
export function registerStrictPrivateTable(table: string): void {
  registeredStrictPrivateTables.add(validateStrictPrivateTableName(table));
}

/** Removes a previously registered solution-defined strict private table (primarily for tests). */
export function unregisterStrictPrivateTable(table: string): void {
  registeredStrictPrivateTables.delete(table);
}

function resolveIsolationTables(extra?: readonly string[]) {
  const strict = new Set<string>(strictPrivateTables);
  const all = new Set<string>(tables);
  for (const name of registeredStrictPrivateTables) {
    strict.add(name);
    all.add(name);
  }
  for (const raw of extra ?? []) {
    const name = validateStrictPrivateTableName(raw);
    strict.add(name);
    all.add(name);
  }
  return { allTables: [...all], strictTables: strict };
}

export async function installOwnerIsolation(db: Database, options: OwnerIsolationOptions = {}) {
  const s = db.schema;
  const mode = options.mode ?? 'maintenance';
  const lockTimeoutMs = options.lockTimeoutMs ?? 2000;
  const maxLockAttempts = options.maxLockAttempts ?? 5;
  const schemaName = s.replace(/^"|"$/g, '').replaceAll('""', '"');
  const { allTables, strictTables } = resolveIsolationTables(options.extraStrictPrivateTables);
  const updatedTables: string[] = [];

  const installFunctionsSql = `
      CREATE OR REPLACE FUNCTION ${s}.rls_readable_scopes() RETURNS text[]
      LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $rls_scopes$
        SELECT CASE
          WHEN a.actor IS NULL THEN '{}'::text[]
          ELSE pg_catalog.array_append(
            pg_catalog.array_append(
              COALESCE(
                ARRAY(
                  SELECT 'org:' || o.id
                  FROM ${s}.organizations o
                  JOIN ${s}.organization_members m ON m.organization_id = o.id
                  WHERE m.member_owner = a.actor
                    AND o.status = 'active'
                ),
                '{}'::text[]
              ),
              a.actor
            ),
            'shared:public'
          )
        END
        FROM (SELECT nullif(pg_catalog.current_setting('eigos.owner', true), '') AS actor) a;
      $rls_scopes$;

      CREATE OR REPLACE FUNCTION ${s}.rls_can_read_scope(target_owner text) RETURNS boolean
      LANGUAGE sql STABLE AS $rls$
        SELECT target_owner IS NOT NULL AND target_owner = ANY(${s}.rls_readable_scopes());
      $rls$;

      CREATE OR REPLACE FUNCTION ${s}.rls_can_write_scope(target_owner text) RETURNS boolean
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $rls$
      DECLARE
        actor text := nullif(pg_catalog.current_setting('eigos.owner', true), '');
      BEGIN
        IF actor IS NULL THEN
          RETURN false;
        END IF;
        IF target_owner = actor THEN
          RETURN true;
        END IF;
        IF target_owner LIKE 'org:%' THEN
          RETURN EXISTS (
            SELECT 1
            FROM ${s}.organizations o
            JOIN ${s}.organization_members m ON m.organization_id = o.id
            WHERE o.id = pg_catalog.substr(target_owner, 5)
              AND o.status = 'active'
              AND m.member_owner = actor
              AND m.role IN ('editor', 'admin')
          );
        END IF;
        IF target_owner = 'shared:public' THEN
          RETURN EXISTS (
            SELECT 1
            FROM ${s}.resource_grants g
            WHERE (
              g.subject = actor
              OR g.subject IN (
                SELECT 'group:' || sm.name
                FROM ${s}.security_memberships sm
                WHERE sm.subject = actor AND sm.kind = 'group'
              )
            )
            AND g.permission IN ('edit_definition', 'manage_definition', 'ingest_source')
          );
        END IF;
        RETURN false;
      END $rls$;

      CREATE OR REPLACE FUNCTION ${s}.rls_can_read_scenario(target_scenario uuid, target_owner text) RETURNS boolean
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $rls$
      DECLARE
        actor text := nullif(pg_catalog.current_setting('eigos.owner', true), '');
      BEGIN
        IF actor IS NULL THEN
          RETURN false;
        END IF;
        IF ${s}.rls_can_read_scope(target_owner) THEN
          RETURN true;
        END IF;
        IF target_owner LIKE 'org:%' THEN
          RETURN false;
        END IF;
        RETURN EXISTS (
          SELECT 1
          FROM ${s}.scenarios sc
          WHERE sc.id = target_scenario
            AND sc.owner = target_owner
            AND (sc.readers ? actor OR sc.reviewers ? actor)
        );
      END $rls$;

      CREATE OR REPLACE FUNCTION ${s}.rls_can_write_scenario_approval(
        target_scenario uuid,
        target_owner text,
        target_reviewer text
      ) RETURNS boolean
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $rls$
      DECLARE
        actor text := nullif(pg_catalog.current_setting('eigos.owner', true), '');
      BEGIN
        IF actor IS NULL THEN
          RETURN false;
        END IF;
        IF ${s}.rls_can_write_scope(target_owner) THEN
          RETURN true;
        END IF;
        IF target_reviewer <> actor THEN
          RETURN false;
        END IF;
        IF target_owner LIKE 'org:%' AND NOT ${s}.rls_can_read_scope(target_owner) THEN
          RETURN false;
        END IF;
        RETURN EXISTS (
          SELECT 1
          FROM ${s}.scenarios sc
          WHERE sc.id = target_scenario
            AND sc.owner = target_owner
            AND sc.state = 'open'
            AND sc.reviewers ? actor
        );
      END $rls$;

      GRANT EXECUTE ON FUNCTION ${s}.rls_readable_scopes() TO PUBLIC;
      GRANT EXECUTE ON FUNCTION ${s}.rls_can_read_scope(text) TO PUBLIC;
      GRANT EXECUTE ON FUNCTION ${s}.rls_can_write_scope(text) TO PUBLIC;
      GRANT EXECUTE ON FUNCTION ${s}.rls_can_read_scenario(uuid, text) TO PUBLIC;
      GRANT EXECUTE ON FUNCTION ${s}.rls_can_write_scenario_approval(uuid, text, text) TO PUBLIC;
    `;

  const policyForTable = (table: string) => {
    const currentOwner = "nullif(current_setting('eigos.owner',true),'')";
    let readExpr: string;
    let writeExpr: string;
    let deleteExpr: string;
    if (table === 'materialized_objects' || table === 'materialized_links') {
      readExpr = `EXISTS(SELECT 1 FROM ${s}.materializations snapshot WHERE snapshot.id=materialization_id AND ${s}.rls_can_read_scope(snapshot.owner))`;
      writeExpr = `EXISTS(SELECT 1 FROM ${s}.materializations snapshot WHERE snapshot.id=materialization_id AND ${s}.rls_can_write_scope(snapshot.owner))`;
      deleteExpr = writeExpr;
    } else if (table === 'query_usage_v1') {
      readExpr = writeExpr = deleteExpr = queryUsageOwnerPredicate;
    } else if (strictTables.has(table)) {
      readExpr = `owner=${currentOwner}`;
      writeExpr = readExpr;
      deleteExpr = readExpr;
    } else if (table === 'scenario_approvals') {
      readExpr = `${s}.rls_can_read_scope(owner) OR (reviewer=${currentOwner} AND owner NOT LIKE 'org:%')`;
      writeExpr = `${s}.rls_can_write_scenario_approval(scenario_id,owner,reviewer)`;
      deleteExpr = `${s}.rls_can_write_scope(owner)`;
    } else if (table === 'object_sets') {
      readExpr = `${s}.rls_can_read_scope(owner) OR (readers ? ${currentOwner} AND owner NOT LIKE 'org:%')`;
      writeExpr = `${s}.rls_can_write_scope(owner)`;
      deleteExpr = writeExpr;
    } else {
      readExpr = `${s}.rls_can_read_scope(owner)`;
      writeExpr = `${s}.rls_can_write_scope(owner)`;
      deleteExpr = writeExpr;
    }
    return { readExpr, writeExpr, deleteExpr };
  };

  if (mode === 'online') {
    await db.query(installFunctionsSql);
    const existingState = new Map<string, { rls: boolean; policies: Set<string> }>();
    const relRows = (await db.query<{ relname: string; relrowsecurity: boolean }>(
      `SELECT c.relname, c.relrowsecurity
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relname = ANY($2::text[])`,
      [schemaName, allTables],
    )).rows;
    for (const r of relRows) existingState.set(r.relname, { rls: r.relrowsecurity, policies: new Set() });
    const polRows = (await db.query<{ tablename: string; policyname: string; permissive: string }>(
      `SELECT tablename, policyname, permissive
         FROM pg_policies
        WHERE schemaname = $1 AND tablename = ANY($2::text[])`,
      [schemaName, allTables],
    )).rows;
    for (const p of polRows) {
      existingState.get(p.tablename)?.policies.add(`${p.policyname}:${p.permissive}`);
    }

    for (const table of allTables) {
      const { readExpr, writeExpr, deleteExpr } = policyForTable(table);
      const expected = new Set<string>([`${policy}:RESTRICTIVE`, `${policy}_access:PERMISSIVE`]);
      if (writeExpr !== readExpr) expected.add(`${policy}_write:RESTRICTIVE`);
      if (deleteExpr !== readExpr) expected.add(`${policy}_delete:RESTRICTIVE`);
      const st = existingState.get(table);
      if (st?.rls && [...expected].every(name => st.policies.has(name))) {
        continue;
      }
      const relation = `${s}.${table}`;
      let applied = false;
      for (let attempt = 1; attempt <= maxLockAttempts; attempt++) {
        try {
          await db.transaction(async client => {
            await db.query(`SET LOCAL lock_timeout = '${lockTimeoutMs}ms'`, [], client);
            await db.query(`DROP POLICY IF EXISTS ${policy} ON ${relation}`, [], client);
            await db.query(`DROP POLICY IF EXISTS ${policy}_write ON ${relation}`, [], client);
            await db.query(`DROP POLICY IF EXISTS ${policy}_delete ON ${relation}`, [], client);
            await db.query(`CREATE POLICY ${policy} ON ${relation} AS RESTRICTIVE
              USING (${readExpr}) WITH CHECK (${writeExpr})`, [], client);
            if (writeExpr !== readExpr) {
              await db.query(`CREATE POLICY ${policy}_write ON ${relation} AS RESTRICTIVE FOR UPDATE
                USING (${writeExpr}) WITH CHECK (${writeExpr})`, [], client);
            }
            if (deleteExpr !== readExpr) {
              await db.query(`CREATE POLICY ${policy}_delete ON ${relation} AS RESTRICTIVE FOR DELETE
                USING (${deleteExpr})`, [], client);
            }
            await db.query(`DROP POLICY IF EXISTS ${policy}_access ON ${relation}`, [], client);
            await db.query(`CREATE POLICY ${policy}_access ON ${relation} USING (true) WITH CHECK (true)`, [], client);
            await db.query(`ALTER TABLE ${relation} ENABLE ROW LEVEL SECURITY`, [], client);
          });
          applied = true;
          updatedTables.push(table);
          break;
        } catch (error) {
          if ((error as { code?: string })?.code === '55P03' && attempt < maxLockAttempts) {
            await new Promise(resolve => setTimeout(resolve, 150 * attempt));
            continue;
          }
          if ((error as { code?: string })?.code === '55P03') {
            throw new Conflict(`Online RLS install could not acquire lock on ${table} within ${lockTimeoutMs}ms`);
          }
          throw error;
        }
      }
      if (!applied) throw new Conflict(`Failed to install online RLS on ${table}`);
    }
    return { tables: allTables, updatedTables };
  }

  await db.transaction(async client => {
    await db.query(installFunctionsSql, [], client);
    for (const table of allTables) {
      const relation = `${s}.${table}`;
      const { readExpr, writeExpr, deleteExpr } = policyForTable(table);
      await db.query(`DROP POLICY IF EXISTS ${policy} ON ${relation}`, [], client);
      await db.query(`DROP POLICY IF EXISTS ${policy}_write ON ${relation}`, [], client);
      await db.query(`DROP POLICY IF EXISTS ${policy}_delete ON ${relation}`, [], client);
      await db.query(`CREATE POLICY ${policy} ON ${relation} AS RESTRICTIVE
        USING (${readExpr}) WITH CHECK (${writeExpr})`, [], client);
      if (writeExpr !== readExpr) {
        await db.query(`CREATE POLICY ${policy}_write ON ${relation} AS RESTRICTIVE FOR UPDATE
          USING (${writeExpr}) WITH CHECK (${writeExpr})`, [], client);
      }
      if (deleteExpr !== readExpr) {
        await db.query(`CREATE POLICY ${policy}_delete ON ${relation} AS RESTRICTIVE FOR DELETE
          USING (${deleteExpr})`, [], client);
      }
      // A restrictive policy needs a permissive policy to make authorized rows
      // visible. Additional permissive policies cannot bypass the owner/scope gates.
      await db.query(`DROP POLICY IF EXISTS ${policy}_access ON ${relation}`, [], client);
      await db.query(`CREATE POLICY ${policy}_access ON ${relation} USING (true) WITH CHECK (true)`, [], client);
      await db.query(`ALTER TABLE ${relation} ENABLE ROW LEVEL SECURITY`, [], client);
      updatedTables.push(table);
    }
  });
  return { tables: allTables, updatedTables };
}

export async function assertOwnerIsolation(db: Database, options: AssertOwnerIsolationOptions = {}) {
  if (!db.ownerIsolation) return;
  const { allTables } = resolveIsolationTables(options.extraStrictPrivateTables);
  const schema = db.schema.slice(1, -1);
  for (const pool of [db.pool, db.queryPool]) {
    if (!pool) continue;
    const result = await pool.query<{ safe: boolean }>(`SELECT NOT EXISTS (
      SELECT 1 FROM pg_roles WHERE rolname=current_user AND (rolsuper OR rolbypassrls)
    ) AND (
      SELECT count(*) FROM pg_class relation JOIN pg_namespace ns ON ns.oid=relation.relnamespace
      WHERE ns.nspname=$1 AND relation.relname=ANY($2::text[]) AND relation.relrowsecurity
        AND NOT pg_has_role(current_user,relation.relowner,'MEMBER')
        AND EXISTS(SELECT 1 FROM pg_policy p WHERE p.polrelid=relation.oid AND p.polname=$3 AND NOT p.polpermissive)
    )=$4::int AS safe`, [schema, allTables, policy, allTables.length]);
    if (!result.rows[0]?.safe) throw new Error('Owner isolation requires installed policies and a non-owner database role without BYPASSRLS');
  }
}
