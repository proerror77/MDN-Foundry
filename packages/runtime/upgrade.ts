import { Conflict } from '../core/identity.js';
import { Ontology } from '../ontology/model.js';
import { Database } from './database.js';
import { resource, type Requirement } from './access.js';
import {
  applySchemaMigrations,
  createIndexConcurrently,
  ensureCheckConstraintOnline,
  ensureColumnOnline,
  initializeSchemaMigrations,
  recordSchemaMigration,
  runLockSafeDdl,
  type MigrationMode,
  type OnlineMigrationOptions,
  type OnlineMigrationResult,
  type SchemaMigrationStep,
} from './online-migration.js';

export interface UpgradeStorageOptions extends OnlineMigrationOptions {
  /** `maintenance` (default) allows offline/legacy upgrades; `online` enforces non-blocking expand-only DDL. */
  mode?: MigrationMode;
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
];

/**
 * In-place upgrade of the existing schema.
 * - `mode: 'maintenance'` (default): supports full legacy storage migration and `db.initialize()`.
 * - `mode: 'online'`: fail-closed zero-downtime Expand-only path using bounded `lock_timeout`,
 *   `CREATE INDEX CONCURRENTLY`, and `NOT VALID` + `VALIDATE CONSTRAINT` with zero blocking of live writers.
 */
export async function upgradePublicationStorage(
  db: Database,
  options: UpgradeStorageOptions = {},
): Promise<OnlineMigrationResult> {
  const mode = options.mode ?? 'maintenance';
  const columns = await db.query(`SELECT attname FROM pg_attribute WHERE attrelid=to_regclass($1) AND attnum>0 AND NOT attisdropped`, [`${db.schema}.objects`]);
  if (!columns.rowCount) {
    if (mode === 'online') {
      throw new Conflict('Initial schema creation requires install or maintenance mode');
    }
    await db.initialize();
    for (const step of CURRENT_ONLINE_SCHEMA_STEPS) await recordSchemaMigration(db, step);
    return { mode, applied: CURRENT_ONLINE_SCHEMA_STEPS.map(s => s.id), skipped: [], lockRetries: 0 };
  }
  const rls = (await db.query<{ restricted: boolean }>(
    `SELECT coalesce(row_security_active(to_regclass($1)), false)
       AND EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid=to_regclass($1) AND NOT p.polpermissive) AS restricted`,
    [`${db.schema}.objects`],
  )).rows[0];
  if (rls?.restricted) {
    throw new Conflict('Storage upgrade requires the schema owner or catalog admin role without restrictive owner RLS');
  }
  const legacy = !columns.rows.some(row => row.attname === 'projection');
  if (legacy && mode === 'online') {
    throw new Conflict('Legacy pre-projection storage upgrade requires maintenance mode');
  }
  if (mode === 'online') {
    const unmigratedReleases = await db.query(`SELECT 1 FROM ${db.schema}.releases WHERE projection IS NULL LIMIT 1`);
    if (unmigratedReleases.rowCount) {
      throw new Conflict('Backfilling legacy releases with NULL projection requires maintenance mode');
    }
    // Verify core Foundry 0.10+ tables already exist (fresh pre-0.10 upgrades require maintenance mode).
    const coreDeliveryTables = (await db.query<{ cnt: number }>(
      `SELECT count(*)::int AS cnt FROM information_schema.tables
        WHERE table_schema = $1
          AND table_name IN ('data_connections','pipeline_definitions','pipeline_builds','candidate_bundles','solution_installations','function_artifacts')`,
      [db.schema.replace(/^"|"$/g, '').replaceAll('""', '"')],
    )).rows[0]?.cnt ?? 0;
    if (coreDeliveryTables < 6) {
      throw new Conflict('Online upgrade requires an initialized Foundry >= 0.10.0 schema; run maintenance upgrade first');
    }
    return applySchemaMigrations(db, CURRENT_ONLINE_SCHEMA_STEPS, { ...options, mode: 'online' });
  }
  if (legacy) await db.transaction(async client => {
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
  if (!releases.length) return { mode, applied: [], skipped: CURRENT_ONLINE_SCHEMA_STEPS.map(s => s.id), lockRetries: 0 };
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
  return { mode, applied: [], skipped: CURRENT_ONLINE_SCHEMA_STEPS.map(s => s.id), lockRetries: 0 };
}
