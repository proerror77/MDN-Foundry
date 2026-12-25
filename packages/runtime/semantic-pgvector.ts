import { createHash } from 'node:crypto';
import { foundryEnv } from '../core/env-compat.js';
import { Conflict, InvalidInput } from '../core/identity.js';
import type { Database, Sql } from './database.js';

const column = 'pg_embedding';
const MAX_HNSW_DIMENSIONS = 2000;
const PG_MAX_IDENT_LEN = 63;
export const DEFAULT_HNSW_EF_SEARCH = 64;
export const MIN_HNSW_EF_SEARCH = 1;
export const MAX_HNSW_EF_SEARCH = 1000;

export type VectorIndexBackend = 'pgvector_hnsw' | 'fallback';

export interface PgvectorHnswCapability {
  vectorIndexBackend: VectorIndexBackend;
  pgvectorInstalled: boolean;
  pgEmbeddingColumn: boolean;
  hnswAccessMethod: boolean;
  hnswIndexActive: boolean;
  namespace: string | null;
  efSearch: number;
}

export function normalizeHnswEfSearch(raw?: number | string | null): number {
  const value = typeof raw === 'string' && raw.trim() !== '' ? Number(raw) : raw;
  if (typeof value !== 'number' || !Number.isFinite(value)) return DEFAULT_HNSW_EF_SEARCH;
  const rounded = Math.trunc(value);
  if (rounded < MIN_HNSW_EF_SEARCH) return MIN_HNSW_EF_SEARCH;
  return Math.min(MAX_HNSW_EF_SEARCH, rounded);
}

export function configuredHnswEfSearch(env: NodeJS.ProcessEnv = process.env): number {
  return normalizeHnswEfSearch(foundryEnv('SEMANTIC_HNSW_EF_SEARCH', env));
}

export interface PgvectorHnswOptions {
  /** Fixed embedding vector dimension for the partial HNSW expression index (1..2000). */
  dimensions: number;
  /** HNSW max connections per layer `m` (2..100, default 16). */
  m?: number;
  /** HNSW build-time candidate list `ef_construction` (4..1000, default 64). */
  efConstruction?: number;
  /** Optional Ontology ID to narrow the partial HNSW index predicate. */
  ontology?: string;
  /** Optional semantic index name (requires `ontology`) to narrow the partial HNSW index predicate. */
  indexName?: string;
  /** Use `CREATE INDEX CONCURRENTLY` outside a transaction when true (default false for transactional opt-in). */
  concurrent?: boolean;
}

export interface EnablePgvectorOptions {
  /** Optional fixed-dimension HNSW ANN index to create after enabling pgvector. */
  hnsw?: PgvectorHnswOptions;
}

export interface PgvectorHnswResult {
  created: boolean;
  backend: 'pgvector' | 'jsonb';
  indexName?: string;
  dimensions?: number;
  reason?: 'pgvector_unavailable' | 'hnsw_unavailable' | 'unconfigured_dimension';
}

function validateScopeIdent(value: string, label: string): string {
  if (!/^[A-Za-z][A-Za-z0-9]{0,79}$/.test(value)) {
    throw new InvalidInput(`Invalid ${label}: ${value}`);
  }
  return value;
}

/** Deterministic <=63-char PostgreSQL identifier for an optional dimension-scoped HNSW index. */
export function pgvectorHnswIndexName(options: Pick<PgvectorHnswOptions, 'dimensions' | 'ontology' | 'indexName'>): string {
  const dims = options.dimensions;
  if (!Number.isInteger(dims) || dims < 1 || dims > MAX_HNSW_DIMENSIONS) {
    throw new InvalidInput(`pgvector HNSW dimensions must be an integer between 1 and ${MAX_HNSW_DIMENSIONS}`);
  }
  if (options.indexName && !options.ontology) {
    throw new InvalidInput('pgvector HNSW indexName requires ontology');
  }
  const base = options.ontology
    ? `semantic_vectors_hnsw_${options.ontology.toLowerCase()}_${options.indexName ? options.indexName.toLowerCase() + '_' : ''}d${dims}`
    : `semantic_vectors_hnsw_d${dims}`;
  if (base.length <= PG_MAX_IDENT_LEN) return base;
  const hash = createHash('sha256')
    .update(`${options.ontology ?? ''}\0${options.indexName ?? ''}\0${dims}`)
    .digest('hex')
    .slice(0, 12);
  const suffix = `_${hash}_d${dims}`;
  return `${base.slice(0, Math.max(1, PG_MAX_IDENT_LEN - suffix.length))}${suffix}`;
}

/** Discover the enabled column and the actual extension schema, including managed installations. */
export async function pgvectorNamespace(db: Database, client: Sql): Promise<string | undefined> {
  const result = await db.query<{ namespace: string }>(`SELECT quote_ident(ns.nspname) AS namespace
    FROM pg_attribute a
    JOIN pg_type t ON t.oid=a.atttypid
    JOIN pg_namespace ns ON ns.oid=t.typnamespace
    JOIN pg_extension e ON e.extnamespace=ns.oid AND e.extname='vector'
    WHERE a.attrelid=to_regclass($1) AND a.attname=$2 AND NOT a.attisdropped
      AND a.attgenerated='s' AND t.typname='vector'`, [`${db.schema}.semantic_vectors`, column], client);
  return result.rows[0]?.namespace;
}

/** Check whether a valid partial HNSW index exists on `semantic_vectors` for the requested fixed dimension. */
export async function hasPgvectorHnswIndex(
  db: Database,
  client: Sql,
  options: Pick<PgvectorHnswOptions, 'dimensions' | 'ontology' | 'indexName'>,
): Promise<boolean> {
  const idxName = pgvectorHnswIndexName(options);
  const schemaName = db.schema.replace(/^"|"$/g, '').replaceAll('""', '"');
  const { rows } = await db.query<{ valid: boolean }>(
    `SELECT i.indisvalid AS valid
     FROM pg_class c
     JOIN pg_namespace ns ON ns.oid = c.relnamespace
     JOIN pg_index i ON i.indexrelid = c.oid
     JOIN pg_am am ON am.oid = c.relam
     WHERE ns.nspname = $1 AND c.relname = $2 AND am.amname = 'hnsw'`,
    [schemaName, idxName],
    client,
  );
  return Boolean(rows[0]?.valid);
}

/**
 * Optional fixed-dimension HNSW ANN index creation on `semantic_vectors.pg_embedding`
 * (`USING hnsw ((pg_embedding::vector(D)) vector_cosine_ops) WHERE dimensions = D ...`).
 * Falls back cleanly without throwing when pgvector or the `hnsw` access method is not installed.
 */
export async function enablePgvectorHnswIndex(
  db: Database,
  options?: Partial<PgvectorHnswOptions>,
): Promise<PgvectorHnswResult> {
  if (options?.dimensions === undefined || options?.dimensions === null) {
    return { created: false, backend: 'jsonb', reason: 'unconfigured_dimension' };
  }
  const dims = options.dimensions;
  if (!Number.isInteger(dims) || dims < 1 || dims > MAX_HNSW_DIMENSIONS) {
    throw new InvalidInput(`pgvector HNSW dimensions must be an integer between 1 and ${MAX_HNSW_DIMENSIONS}`);
  }
  const m = options.m ?? 16;
  const efConstruction = options.efConstruction ?? 64;
  if (!Number.isInteger(m) || m < 2 || m > 100) {
    throw new InvalidInput('pgvector HNSW m must be an integer between 2 and 100');
  }
  if (!Number.isInteger(efConstruction) || efConstruction < 4 || efConstruction > 1000) {
    throw new InvalidInput('pgvector HNSW efConstruction must be an integer between 4 and 1000');
  }
  const ontology = options.ontology ? validateScopeIdent(options.ontology, 'ontology') : undefined;
  const indexName = options.indexName ? validateScopeIdent(options.indexName, 'indexName') : undefined;
  if (indexName && !ontology) {
    throw new InvalidInput('pgvector HNSW indexName requires ontology');
  }
  const pgIndexName = pgvectorHnswIndexName({ dimensions: dims, ontology, indexName });

  const rls = (await db.query<{ restricted: boolean }>(
    `SELECT coalesce(row_security_active(to_regclass($1)), false) AS restricted`,
    [`${db.schema}.semantic_vectors`],
  )).rows[0];
  if (rls?.restricted) {
    throw new Conflict('Creating a pgvector HNSW index requires the schema owner or catalog admin role without restrictive RLS');
  }

  const namespace = await pgvectorNamespace(db, db.pool);
  if (!namespace) {
    return { created: false, backend: 'jsonb', reason: 'pgvector_unavailable' };
  }
  const hasHnswAm = Boolean(
    (await db.query<{ ok: boolean }>(`SELECT EXISTS(SELECT 1 FROM pg_am WHERE amname='hnsw') AS ok`)).rows[0]?.ok,
  );
  if (!hasHnswAm) {
    return { created: false, backend: 'pgvector', reason: 'hnsw_unavailable' };
  }

  const predicates = [`dimensions = ${dims}`];
  if (ontology) predicates.push(`ontology = '${ontology}'`);
  if (indexName) predicates.push(`name = '${indexName}'`);
  const concurrentSql = options.concurrent ? 'CONCURRENTLY ' : '';
  const createSql = `CREATE INDEX ${concurrentSql}IF NOT EXISTS ${pgIndexName}
    ON ${db.schema}.semantic_vectors
    USING hnsw ((${column}::${namespace}.vector(${dims})) ${namespace}.vector_cosine_ops)
    WITH (m = ${m}, ef_construction = ${efConstruction})
    WHERE ${predicates.join(' AND ')}`;

  if (options.concurrent) {
    await db.query(createSql);
  } else {
    await db.transaction(async client => {
      await db.query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", [`eigos:pgvector-hnsw:${pgIndexName}`], client);
      await db.query(createSql, [], client);
    });
  }
  return { created: true, backend: 'pgvector', indexName: pgIndexName, dimensions: dims };
}

/**
 * Probes whether PostgreSQL `pgvector` + `pg_embedding` + `hnsw` access method (and a valid
 * HNSW index) are available in the connected database. Never throws on standard PG instances
 * without `pgvector`; gracefully reports `vectorIndexBackend: 'fallback'`.
 */
export async function probePgvectorHnswCapability(
  db: Database,
  client: Sql = db.pool,
  options?: {
    dimensions?: number;
    ontology?: string;
    indexName?: string;
    efSearch?: number;
  },
): Promise<PgvectorHnswCapability> {
  const efSearch = normalizeHnswEfSearch(options?.efSearch ?? configuredHnswEfSearch());
  const namespace = await pgvectorNamespace(db, client).catch(() => undefined);
  const { rows: [meta] } = await db.query<{
    pgvector_installed: boolean;
    hnsw_am: boolean;
    any_hnsw_index: boolean;
  }>(
    `SELECT
       EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'vector') AS pgvector_installed,
       EXISTS(SELECT 1 FROM pg_am WHERE amname = 'hnsw') AS hnsw_am,
       EXISTS(
         SELECT 1
         FROM pg_index i
         JOIN pg_class idx ON idx.oid = i.indexrelid
         JOIN pg_am am ON am.oid = idx.relam
         WHERE i.indrelid = to_regclass($1)
           AND i.indisvalid
           AND am.amname = 'hnsw'
       ) AS any_hnsw_index`,
    [`${db.schema}.semantic_vectors`],
    client,
  );
  const pgvectorInstalled = Boolean(meta?.pgvector_installed);
  const pgEmbeddingColumn = Boolean(namespace);
  const hnswAccessMethod = Boolean(meta?.hnsw_am);

  let hnswIndexActive = false;
  if (pgvectorInstalled && pgEmbeddingColumn && hnswAccessMethod) {
    if (options?.dimensions !== undefined && Number.isInteger(options.dimensions) && options.dimensions >= 1 && options.dimensions <= MAX_HNSW_DIMENSIONS) {
      hnswIndexActive = await hasPgvectorHnswIndex(db, client, {
        dimensions: options.dimensions,
        ontology: options.ontology,
        indexName: options.indexName,
      });
      if (!hnswIndexActive && (options.ontology || options.indexName)) {
        // Also check global dimension-scoped HNSW index if a narrow index isn't present.
        hnswIndexActive = await hasPgvectorHnswIndex(db, client, { dimensions: options.dimensions });
      }
    } else {
      hnswIndexActive = Boolean(meta?.any_hnsw_index);
    }
  }

  return {
    vectorIndexBackend: pgvectorInstalled && pgEmbeddingColumn && hnswAccessMethod && hnswIndexActive
      ? 'pgvector_hnsw'
      : 'fallback',
    pgvectorInstalled,
    pgEmbeddingColumn,
    hnswAccessMethod,
    hnswIndexActive,
    namespace: namespace ?? null,
    efSearch,
  };
}

/**
 * Applies `SET LOCAL hnsw.ef_search = <N>` inside an active transaction when `pgvector` HNSW
 * is available. Never throws or aborts the surrounding transaction when `hnsw` is absent.
 */
export async function applyPgvectorHnswEfSearch(
  db: Database,
  client: Sql,
  efSearch?: number,
): Promise<boolean> {
  const clamped = normalizeHnswEfSearch(efSearch ?? configuredHnswEfSearch());
  const { rows: [row] } = await db.query<{ ok: boolean }>(
    `SELECT EXISTS(SELECT 1 FROM pg_am WHERE amname = 'hnsw') AS ok`,
    [],
    client,
  );
  if (!row?.ok) return false;
  await db.query('SAVEPOINT eigos_hnsw_ef_search', [], client);
  try {
    await db.query(`SET LOCAL hnsw.ef_search = ${clamped}`, [], client);
    await db.query('RELEASE SAVEPOINT eigos_hnsw_ef_search', [], client);
    return true;
  } catch {
    await db.query('ROLLBACK TO SAVEPOINT eigos_hnsw_ef_search', [], client);
    await db.query('RELEASE SAVEPOINT eigos_hnsw_ef_search', [], client);
    return false;
  }
}

/**
 * Online-safe HNSW index provisioning helper for storage setup / online upgrades.
 * Probes whether `pgvector` + `pg_embedding` + `hnsw` AM are available in the connected PG
 * instance; degrades gracefully with ZERO errors (`vectorIndexBackend: 'fallback'`) on standard
 * PostgreSQL instances without `pgvector` installed.
 */
export async function ensurePgvectorHnswIndexesOnline(
  db: Database,
  options?: {
    m?: number;
    efConstruction?: number;
    concurrent?: boolean;
  },
): Promise<{
  vectorIndexBackend: VectorIndexBackend;
  created: string[];
  skipped: boolean;
  reason?: string;
}> {
  const tablePresent = Boolean(
    (
      await db.query<{ reg: string | null }>(
        `SELECT to_regclass($1)::text AS reg`,
        [`${db.schema}.semantic_vectors`],
      )
    ).rows[0]?.reg,
  );
  if (!tablePresent) {
    return { vectorIndexBackend: 'fallback', created: [], skipped: true, reason: 'semantic_vectors_missing' };
  }

  const rls = (await db.query<{ restricted: boolean }>(
    `SELECT coalesce(row_security_active(to_regclass($1)), false) AS restricted`,
    [`${db.schema}.semantic_vectors`],
  )).rows[0];
  if (rls?.restricted) {
    const cap = await probePgvectorHnswCapability(db);
    return {
      vectorIndexBackend: cap.vectorIndexBackend,
      created: [],
      skipped: true,
      reason: 'rls_restricted_role',
    };
  }

  const namespace = await pgvectorNamespace(db, db.pool);
  if (!namespace) {
    return { vectorIndexBackend: 'fallback', created: [], skipped: true, reason: 'pgvector_unavailable' };
  }
  const hasHnswAm = Boolean(
    (await db.query<{ ok: boolean }>(`SELECT EXISTS(SELECT 1 FROM pg_am WHERE amname = 'hnsw') AS ok`)).rows[0]?.ok,
  );
  if (!hasHnswAm) {
    return { vectorIndexBackend: 'fallback', created: [], skipped: true, reason: 'hnsw_unavailable' };
  }

  const { rows: indexes } = await db.query<{ ontology: string; name: string; dimensions: number }>(
    `SELECT DISTINCT ontology, name, dimensions
     FROM ${db.schema}.semantic_indexes
     WHERE dimensions >= 1 AND dimensions <= $1
     ORDER BY ontology, name, dimensions`,
    [MAX_HNSW_DIMENSIONS],
  );
  const created: string[] = [];
  for (const idx of indexes) {
    try {
      const res = await enablePgvectorHnswIndex(db, {
        ontology: idx.ontology,
        indexName: idx.name,
        dimensions: Number(idx.dimensions),
        m: options?.m ?? 16,
        efConstruction: options?.efConstruction ?? 64,
        concurrent: options?.concurrent ?? true,
      });
      if (res.created && res.indexName) created.push(res.indexName);
    } catch {
      // Non-fatal: keep fallback / existing indexes intact if a specific index name fails validation.
    }
  }
  const cap = await probePgvectorHnswCapability(db);
  return {
    vectorIndexBackend: cap.vectorIndexBackend,
    created,
    skipped: false,
  };
}

/** An administrative opt-in. PostgreSQL generates the new column for old and future JSONB rows. */
export async function enablePgvector(db: Database, options?: EnablePgvectorOptions) {
  const result = await db.transaction(async client => {
    const rls = (await db.query<{ restricted: boolean }>(
      `SELECT coalesce(row_security_active(to_regclass($1)), false) AS restricted`,
      [`${db.schema}.semantic_vectors`],
      client,
    )).rows[0];
    if (rls?.restricted) {
      throw new Conflict('Enabling pgvector requires the schema owner or catalog admin role without restrictive RLS');
    }
    await db.query("SELECT pg_advisory_xact_lock(hashtextextended('eigos:enable-pgvector',0))", [], client);
    await db.query('CREATE EXTENSION IF NOT EXISTS vector', [], client);
    const ext = await db.query<{ namespace: string; extversion: string }>(`SELECT quote_ident(ns.nspname) AS namespace,e.extversion
      FROM pg_extension e JOIN pg_namespace ns ON ns.oid=e.extnamespace WHERE e.extname='vector'`, [], client);
    const extension = ext.rows[0];
    if (!extension) throw new Conflict('The pgvector extension is unavailable');
    const { namespace } = extension;
    await db.query(`ALTER TABLE ${db.schema}.semantic_vectors ADD COLUMN IF NOT EXISTS ${column} ${namespace}.vector
      GENERATED ALWAYS AS ((vector::text)::${namespace}.vector) STORED NOT NULL
      CHECK (${namespace}.vector_dims(${column})=dimensions AND ${namespace}.vector_norm(${column})>0)`, [], client);
    if (await pgvectorNamespace(db, client) !== namespace) throw new Conflict('Existing semantic vector storage is incompatible');
    return { backend: 'pgvector' as const, extensionVersion: extension.extversion };
  });
  if (options?.hnsw) {
    const hnsw = await enablePgvectorHnswIndex(db, options.hnsw);
    return { ...result, hnsw };
  }
  return result;
}
