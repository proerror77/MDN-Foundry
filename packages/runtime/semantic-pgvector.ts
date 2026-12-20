import { createHash } from 'node:crypto';
import { Conflict, InvalidInput } from '../core/identity.js';
import type { Database, Sql } from './database.js';

const column = 'pg_embedding';
const MAX_HNSW_DIMENSIONS = 2000;
const PG_MAX_IDENT_LEN = 63;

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
