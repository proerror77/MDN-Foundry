import { Conflict } from '../core/identity.js';
import { Ontology } from '../ontology/model.js';
import { Database } from './database.js';
import { resource, type Requirement } from './access.js';

export type StorageUpgradeMode = 'maintenance' | 'online';

export interface StorageUpgradeClassification {
  mode: StorageUpgradeMode;
  freshDatabase: boolean;
  legacyProjectionRewrite: boolean;
  legacyTaskOntologyRewrite: boolean;
  legacyLinksScopeRewrite: boolean;
  legacyReleaseBackfill: boolean;
  reasons: string[];
}

export interface StorageUpgradeOptions {
  /**
   * - `maintenance` (default): permits offline legacy table rewrites (`ACCESS EXCLUSIVE` locks and backfill).
   * - `online`: permits only non-locking, backward-compatible expand-only DDL on an initialized modern schema.
   *   Fails closed with `Conflict` if any legacy table rewrite or release backfill is pending.
   */
  mode?: StorageUpgradeMode;
}

async function tableColumns(db: Database, table: string): Promise<Set<string>> {
  const res = await db.query<{ attname: string }>(
    `SELECT attname FROM pg_attribute WHERE attrelid=to_regclass($1) AND attnum>0 AND NOT attisdropped`,
    [`${db.schema}.${table}`],
  );
  return new Set(res.rows.map(r => r.attname));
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
 * zero-downtime `online` mode (expand-only idempotent DDL with N-1 / N coexistence) or requires
 * a `maintenance` window (legacy table rewrites or release projection backfill).
 */
export async function classifyPublicationStorageUpgrade(db: Database): Promise<StorageUpgradeClassification> {
  const objectCols = await tableColumns(db, 'objects');
  if (objectCols.size === 0) {
    return {
      mode: 'maintenance',
      freshDatabase: true,
      legacyProjectionRewrite: false,
      legacyTaskOntologyRewrite: false,
      legacyLinksScopeRewrite: false,
      legacyReleaseBackfill: false,
      reasons: ['fresh_database_requires_install'],
    };
  }
  await assertUnrestrictedUpgradeRole(db);

  const legacyProjectionRewrite = !objectCols.has('projection');
  const taskCols = await tableColumns(db, 'tasks');
  const legacyTaskOntologyRewrite = taskCols.size > 0 && !taskCols.has('ontology');
  const linkCols = await tableColumns(db, 'links');
  const legacyLinksScopeRewrite = linkCols.size > 0 && (!linkCols.has('from_owner') || !linkCols.has('to_owner'));

  const releaseCols = await tableColumns(db, 'releases');
  let legacyReleaseBackfill = false;
  if (releaseCols.size > 0) {
    if (!releaseCols.has('projection')) {
      legacyReleaseBackfill = true;
    } else {
      const pending = await db.query(`SELECT 1 FROM ${db.schema}.releases WHERE projection IS NULL LIMIT 1`);
      legacyReleaseBackfill = Boolean(pending.rowCount);
    }
  }

  const reasons: string[] = [];
  if (legacyProjectionRewrite) reasons.push('legacy_projection_table_rewrite');
  if (legacyTaskOntologyRewrite) reasons.push('legacy_task_ontology_pk_rewrite');
  if (legacyLinksScopeRewrite) reasons.push('legacy_links_scope_generated_columns_rewrite');
  if (legacyReleaseBackfill) reasons.push('legacy_release_projection_backfill');

  return {
    mode: reasons.length === 0 ? 'online' : 'maintenance',
    freshDatabase: false,
    legacyProjectionRewrite,
    legacyTaskOntologyRewrite,
    legacyLinksScopeRewrite,
    legacyReleaseBackfill,
    reasons,
  };
}

/**
 * Upgrades publication storage in place.
 *
 * - Default (`mode: 'maintenance'`): preserves offline legacy table rewrites and release backfill.
 * - Zero-downtime (`mode: 'online'`): verifies via `classifyPublicationStorageUpgrade` that zero
 *   locking rewrites or backfills are pending before applying expand-only DDL; otherwise fails
 *   closed with `Conflict` without mutating state.
 */
export async function upgradePublicationStorage(
  db: Database,
  options: StorageUpgradeOptions = {},
): Promise<StorageUpgradeClassification> {
  const requestedMode: StorageUpgradeMode = options.mode ?? 'maintenance';
  const classification = await classifyPublicationStorageUpgrade(db);

  if (requestedMode === 'online') {
    if (classification.mode !== 'online') {
      throw new Conflict(
        `Online storage upgrade refused: schema requires maintenance mode (${classification.reasons.join(', ')})`,
      );
    }
    await db.initialize();
    return classification;
  }

  if (classification.freshDatabase) {
    await db.initialize();
    return classification;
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
  const releases = (await db.query(`SELECT digest,body FROM ${db.schema}.releases WHERE projection IS NULL ORDER BY created_at`)).rows;
  if (!releases.length) return classification;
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
  return classification;
}
