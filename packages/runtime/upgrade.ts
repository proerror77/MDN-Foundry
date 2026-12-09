import { catalogHistoryIndexes } from './resource-catalog.js';
import { Conflict } from '../core/identity.js';
import { solutionInstallJobsDdl } from './solution-packages.js';
import { Ontology } from '../ontology/model.js';
import { Database } from './database.js';
import { resource, type Requirement } from './access.js';
import {
  ASYNC_ACTOR_OWNER_MIGRATION,
  applySchemaMigrations,
  createIndexConcurrently,
  ensureCheckConstraintOnline,
  ensureColumnOnline,
  initializeSchemaMigrations,
  recordSchemaMigration,
  runLockSafeDdl,
  type OnlineMigrationOptions,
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
  scenarios: ['id', 'owner', 'created_by'],
  scenario_links: ['scenario_id', 'properties', 'base_properties', 'from_scope', 'to_scope'],
  scheduled_actions: ['id', 'owner', 'machinery_retry_at', 'continue_at'],
  external_operations: ['owner', 'operation_key', 'requirements'],
  function_artifacts: ['sha256', 'bytes', 'size', 'world'],
};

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
      const hasTrigger = (await db.query<{ exists: boolean }>(
        `SELECT EXISTS (
           SELECT 1 FROM pg_trigger t
           WHERE t.tgrelid = to_regclass($1) AND t.tgname = 'ml_model_artifacts_immutable' AND NOT t.tgisinternal
         ) AS exists`,
        [`${s}.ml_model_artifacts`],
      )).rows[0]?.exists;
      if (!hasTrigger) {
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
             BEFORE UPDATE OR DELETE ON ${s}.ml_model_artifacts
             FOR EACH STATEMENT EXECUTE FUNCTION ${s}.reject_ml_model_artifact_mutation()`,
          opts,
        );
      }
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
];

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

  if (classification.freshDatabase) {
    await db.initialize();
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
