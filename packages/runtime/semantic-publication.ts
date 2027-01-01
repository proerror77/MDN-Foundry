import { createHash } from 'node:crypto';
import { z } from 'zod';
import { Conflict, NotFound } from '../core/identity.js';
import type { Ontology } from '../ontology/model.js';
import type { OntologyDocument } from '../ontology/schema.js';
import type { Database, Sql } from './database.js';
import type { BindingManifest } from './published-ontology.js';

export const semanticIndexName = z
  .string()
  .regex(/^[A-Za-z][A-Za-z0-9]*$/)
  .max(80);

export type SemanticIndexInput = {
  name: string; type: string; property: string; embeddingFunction: string; dimensions: number;
};

type StoredSemanticIndex = {
  ontology: string;
  release: string;
  name: string;
  type: string;
  property: string;
  embedding_function: string;
  embedding_version: string;
  binding: string;
  dimensions: number | string;
};

const DEFAULT_SEMANTIC_PAGE_SIZE = 500;

export type RetiredSemanticIndex = {
  name: string;
  /** Whether the live publication had the index. */
  live: boolean;
  /** Publications that had the index, live, prepared and retired ones. */
  releases: number;
  vectors: number;
  cursors: number;
};

/**
 * Deletes a semantic index from every publication of `ontology`: its configuration, vectors and cursors. No later
 * publication carries or validates it, so its embedding Function can change or be removed, and its name can be
 * configured again. A prepared candidate loses it too, because activation copies indexes onto the candidate's own rows.
 *
 * The caller holds the publication lock on a connection that row security does not restrict. Locking the configuration
 * rows first makes an indexer write that already holds them finish before its vectors are deleted; a later write fails
 * on the missing configuration.
 */
export async function retireSemanticIndex(
  db: Database,
  ontology: string,
  name: string,
  liveRelease: string | undefined,
  client: Sql,
): Promise<RetiredSemanticIndex> {
  semanticIndexName.parse(name);
  const configured = (await db.query<{ release: string }>(
    `SELECT release FROM ${db.schema}.semantic_indexes WHERE ontology=$1 AND name=$2 ORDER BY release FOR UPDATE`,
    [ontology, name],
    client,
  )).rows;
  if (!configured.length) throw new NotFound(`Semantic index ${name} is not configured`);
  const cursors = await db.query(
    `DELETE FROM ${db.schema}.semantic_index_cursors WHERE ontology=$1 AND name=$2`, [ontology, name], client);
  const vectors = await db.query(
    `DELETE FROM ${db.schema}.semantic_vectors WHERE ontology=$1 AND name=$2`, [ontology, name], client);
  await db.query(`DELETE FROM ${db.schema}.semantic_indexes WHERE ontology=$1 AND name=$2`, [ontology, name], client);
  return {
    name,
    live: configured.some(row => row.release === liveRelease),
    releases: configured.length,
    vectors: vectors.rowCount ?? 0,
    cursors: cursors.rowCount ?? 0,
  };
}

type FunctionDefinition = OntologyDocument['functionTypes'][number];

/** Returns true when a Function definition declares any external source, remote model, or external egress route. */
export function hasExternalEmbeddingEgress(definition: FunctionDefinition): boolean {
  if (definition.source) return true;
  if (definition.kind === 'model') return true;
  if (definition.implementation?.kind === 'component' && Boolean(definition.implementation.models?.length)) return true;
  if (
    definition.typeClasses?.some(
      tag =>
        (tag.kind === 'egress' && (tag.name === 'external' || tag.name === 'remote' || tag.name === 'http')) ||
        (tag.kind === 'embedding' && (tag.name === 'external' || tag.name === 'remote')),
    )
  ) {
    return true;
  }
  if (
    definition.renderHints?.egress === 'external' ||
    definition.renderHints?.egress === 'remote' ||
    definition.renderHints?.localEmbedding === false
  ) {
    return true;
  }
  return false;
}

function declaresLocalEmbedding(definition: FunctionDefinition): boolean {
  if (
    definition.typeClasses?.some(
      tag =>
        (tag.kind === 'embedding' && tag.name === 'local') ||
        (tag.kind === 'egress' && tag.name === 'none') ||
        (tag.kind === 'capability' && tag.name === 'local_embedding'),
    )
  ) {
    return true;
  }
  return definition.renderHints?.localEmbedding === true || definition.renderHints?.egress === 'none';
}

/**
 * Verifies whether an embedding Function has real local non-egress capability:
 * - ALWAYS rejects any Function declaring an external `source`, `kind: 'model'`, component `models`, or external egress
 *   even if named `'embedTextLocal'`.
 * - Allows sandboxed local implementations (`component` without source/models, `ontology_sql`), explicitly declared
 *   local non-egress functions, runtime-allowlisted local embedders, and the legacy `'embedTextLocal'` name only when
 *   verified free of any external egress capability.
 */
export function isLocalEmbeddingFunction(
  model: Ontology,
  embeddingFunction: string,
  extraLocalFunctions?: ReadonlySet<string>,
): boolean {
  const definition = model.functions.get(embeddingFunction);
  if (!definition) return false;
  if (hasExternalEmbeddingEgress(definition)) return false;
  if (definition.implementation?.kind === 'ontology_sql') return true;
  if (definition.implementation?.kind === 'component') return true;
  if (declaresLocalEmbedding(definition)) return true;
  if (extraLocalFunctions?.has(embeddingFunction)) return true;
  return embeddingFunction === 'embedTextLocal';
}

/** Configuration and publication use the same stored-text and versioned-model contract. */
export function semanticIndexBinding(model: Ontology, bindings: BindingManifest, input: SemanticIndexInput) {
  const property = model.object(input.type).properties[input.property.split('.')[0]!];
  if (!property || property.derived) throw new Conflict('Semantic indexes require a stored text property');
  let schema = property.schema;
  for (const field of input.property.split('.').slice(1)) {
    const next = schema.type === 'array' && /^\d+$/.test(field)
      ? schema.items : (schema.properties as Record<string, unknown> | undefined)?.[field];
    if (!next || typeof next !== 'object') throw new Conflict('Unknown nested embedding property');
    schema = next as Record<string, unknown>;
  }
  if (schema.type !== 'string' && !(Array.isArray(schema.type) && schema.type.includes('string')))
    throw new Conflict('Embedding property schema must contain text');
  const definition = model.functions.get(input.embeddingFunction);
  const binding = bindings.functions[input.embeddingFunction];
  if (!definition?.version || definition.edits || !binding)
    throw new Conflict('Register and publish a versioned read-only embedding Function first');
  if (declaresLocalEmbedding(definition) && hasExternalEmbeddingEgress(definition))
    throw new Conflict('Local embedding Function cannot declare external Source or remote Model egress');
  const parameters = definition.parameters.properties as Record<string, { type?: string }> | undefined;
  if (parameters?.text?.type !== 'string' || definition.returns.type !== 'array'
    || (definition.returns.items as { type?: string } | undefined)?.type !== 'number')
    throw new Conflict('Embedding Function must accept text:string and return number[]');
  return {
    binding,
    modelVersion: definition.version,
    local: isLocalEmbeddingFunction(model, input.embeddingFunction),
  };
}

/** Validate that every configured semantic index on `from` remains contract-compatible on `model`. */
export async function validateSemanticIndexes(
  db: Database,
  from: string,
  model: Ontology,
  bindings: BindingManifest,
  client: Sql,
): Promise<StoredSemanticIndex[]> {
  const indexes = (await db.query<StoredSemanticIndex>(
    `SELECT * FROM ${db.schema}.semantic_indexes WHERE release=$1 ORDER BY name`,
    [from],
    client,
  )).rows;
  for (const index of indexes) {
    try {
      const contract = semanticIndexBinding(model, bindings, {
        name: index.name,
        type: index.type,
        property: index.property,
        embeddingFunction: index.embedding_function,
        dimensions: Number(index.dimensions),
      });
      if (contract.binding !== index.binding || contract.modelVersion !== index.embedding_version)
        throw new Conflict('Embedding model binding changed');
    } catch {
      throw new Conflict(`Semantic index ${index.name} requires a compatible stored property and embedding Function before publication`);
    }
  }
  return indexes;
}

/** Copy publication-owned storage in bounded keyset pages; query-time permissions and freshness still govern every vector. */
export async function copySemanticIndexes(db: Database, from: string, model: Ontology,
  target: { release: string; bindings: BindingManifest }, client: Sql, pageSize = DEFAULT_SEMANTIC_PAGE_SIZE) {
  if (from === target.release) throw new Conflict('A replacement publication must differ from its source');
  const indexes = await validateSemanticIndexes(db, from, model, target.bindings, client);
  if (!indexes.length) return;
  const limit = Math.max(1, Math.trunc(pageSize));
  await db.query(`DELETE FROM ${db.schema}.semantic_index_cursors WHERE release=$1`, [target.release], client);
  await db.query(`DELETE FROM ${db.schema}.semantic_vectors WHERE release=$1`, [target.release], client);
  await db.query(`DELETE FROM ${db.schema}.semantic_indexes WHERE release=$1`, [target.release], client);
  await db.query(`INSERT INTO ${db.schema}.semantic_indexes(ontology,release,name,type,property,embedding_function,embedding_version,binding,dimensions)
    SELECT ontology,$2,name,type,property,embedding_function,embedding_version,binding,dimensions
    FROM ${db.schema}.semantic_indexes WHERE release=$1`, [from, target.release], client);
  // Stream vectors in keyset pages; explicit columns also work with the optional generated pgvector column.
  let cursor: [string, string, string, string, string] | null = null;
  for (;;) {
    const batch: {
      ontology: string; name: string; owner: string; type: string; id: string;
      revision: string | number; text_digest: string; binding: string; dimensions: number; vector: unknown; indexed_at: Date | string;
    }[] = (await db.query<{
      ontology: string; name: string; owner: string; type: string; id: string;
      revision: string | number; text_digest: string; binding: string; dimensions: number; vector: unknown; indexed_at: Date | string;
    }>(
      cursor
        ? `SELECT ontology,name,owner,type,id,revision,text_digest,binding,dimensions,vector,indexed_at
           FROM ${db.schema}.semantic_vectors
           WHERE release=$1 AND (ontology,name,owner,type,id)>($3,$4,$5,$6,$7)
           ORDER BY ontology,name,owner,type,id LIMIT $2`
        : `SELECT ontology,name,owner,type,id,revision,text_digest,binding,dimensions,vector,indexed_at
           FROM ${db.schema}.semantic_vectors
           WHERE release=$1
           ORDER BY ontology,name,owner,type,id LIMIT $2`,
      cursor ? [from, limit, ...cursor] : [from, limit],
      client,
    )).rows;
    if (!batch.length) break;
    await db.query(
      `INSERT INTO ${db.schema}.semantic_vectors(ontology,release,name,owner,type,id,revision,text_digest,binding,dimensions,vector,indexed_at)
       SELECT ontology,$1,name,owner,type,id,revision,text_digest,binding,dimensions,vector,indexed_at
       FROM jsonb_to_recordset($2::jsonb)
         AS r(ontology text,name text,owner text,type text,id text,revision bigint,text_digest text,binding text,dimensions integer,vector jsonb,indexed_at timestamptz)`,
      [target.release, JSON.stringify(batch)],
      client,
    );
    if (batch.length < limit) break;
    const last = batch.at(-1)!;
    cursor = [last.ontology, last.name, last.owner, last.type, last.id];
  }
  await db.query(`INSERT INTO ${db.schema}.semantic_index_cursors(ontology,release,name,owner,principal,position,backfill_pending,backfill_cursor,state,error,last_scan,updated_at)
    SELECT ontology,$2,name,owner,principal,position,backfill_pending,backfill_cursor,state,error,last_scan,updated_at
    FROM ${db.schema}.semantic_index_cursors WHERE release=$1`, [from, target.release], client);
}

/** Incrementally synchronize only delta `(owner, type, id)` vectors and cursors during candidate `catchUp()`. */
export async function syncSemanticIndexesIncremental(
  db: Database,
  from: string,
  model: Ontology,
  target: { release: string; bindings: BindingManifest },
  client: Sql,
  changedObjects: readonly { owner: string; type: string; id: string }[],
) {
  if (from === target.release) return;
  const indexes = await validateSemanticIndexes(db, from, model, target.bindings, client);
  if (!indexes.length) return;
  await db.query(
    `INSERT INTO ${db.schema}.semantic_indexes(ontology,release,name,type,property,embedding_function,embedding_version,binding,dimensions)
     SELECT ontology,$2,name,type,property,embedding_function,embedding_version,binding,dimensions
     FROM ${db.schema}.semantic_indexes WHERE release=$1
     ON CONFLICT(ontology,release,name) DO NOTHING`,
    [from, target.release],
    client,
  );
  if (changedObjects.length) {
    const keysJson = JSON.stringify(changedObjects);
    await db.query(
      `DELETE FROM ${db.schema}.semantic_vectors v
       USING jsonb_to_recordset($2::jsonb) AS k(owner text, type text, id text)
       WHERE v.release=$1 AND v.owner=k.owner AND v.type=k.type AND v.id=k.id`,
      [target.release, keysJson],
      client,
    );
    await db.query(
      `INSERT INTO ${db.schema}.semantic_vectors(ontology,release,name,owner,type,id,revision,text_digest,binding,dimensions,vector,indexed_at)
       SELECT v.ontology,$2,v.name,v.owner,v.type,v.id,v.revision,v.text_digest,v.binding,v.dimensions,v.vector,v.indexed_at
       FROM ${db.schema}.semantic_vectors v
       JOIN jsonb_to_recordset($3::jsonb) AS k(owner text, type text, id text)
         ON v.owner=k.owner AND v.type=k.type AND v.id=k.id
       WHERE v.release=$1
       ON CONFLICT(ontology,release,name,owner,type,id) DO UPDATE SET
         revision=excluded.revision,text_digest=excluded.text_digest,binding=excluded.binding,
         dimensions=excluded.dimensions,vector=excluded.vector,indexed_at=excluded.indexed_at`,
      [from, target.release, keysJson],
      client,
    );
  }
  await db.query(
    `INSERT INTO ${db.schema}.semantic_index_cursors(ontology,release,name,owner,principal,position,backfill_pending,backfill_cursor,state,error,last_scan,updated_at)
     SELECT ontology,$2,name,owner,principal,position,backfill_pending,backfill_cursor,state,error,last_scan,updated_at
     FROM ${db.schema}.semantic_index_cursors WHERE release=$1
     ON CONFLICT(ontology,release,name,owner) DO UPDATE SET
       principal=excluded.principal,position=excluded.position,backfill_pending=excluded.backfill_pending,
       backfill_cursor=excluded.backfill_cursor,state=excluded.state,error=excluded.error,
       last_scan=excluded.last_scan,updated_at=excluded.updated_at`,
    [from, target.release],
    client,
  );
}

async function withPgOwnerContext<T>(
  db: Database,
  client: Sql,
  owner: string,
  operation: () => Promise<T>,
): Promise<T> {
  if (db.ownerIsolation) {
    return db.withTransactionOwner(client, owner, operation);
  }
  const prior = (
    await db.query<{ owner: string }>(
      `SELECT coalesce(current_setting('eigos.owner', true), '') AS owner`,
      [],
      client,
    )
  ).rows[0]?.owner ?? '';
  if (owner === prior) return operation();
  await db.query(`SELECT set_config('eigos.owner', $1, true)`, [owner], client);
  try {
    return await operation();
  } finally {
    await db.query(`SELECT set_config('eigos.owner', $1, true)`, [prior], client).catch(() => {});
  }
}

/** Repoint semantic index vectors and active cursors in-place without vector row cloning on compatible activation. */
export async function moveSemanticIndexesInPlace(
  db: Database,
  ontologyId: string,
  from: string,
  to: string,
  client: Sql,
  options?: { rlsActive?: boolean; owners?: readonly string[] },
) {
  if (from === to) return;
  const hasIndexes = (await db.query(
    `SELECT 1 FROM ${db.schema}.semantic_indexes WHERE ontology=$1 AND release=$2 LIMIT 1`,
    [ontologyId, from],
    client,
  )).rowCount;
  if (!hasIndexes) return;
  await db.query(
    `INSERT INTO ${db.schema}.semantic_indexes(ontology,release,name,type,property,embedding_function,embedding_version,binding,dimensions)
     SELECT ontology,$3,name,type,property,embedding_function,embedding_version,binding,dimensions
     FROM ${db.schema}.semantic_indexes WHERE ontology=$1 AND release=$2
     ON CONFLICT(ontology,release,name) DO NOTHING`,
    [ontologyId, from, to],
    client,
  );
  if (options?.rlsActive) {
    const cursorOwners = (await db.query<{ owner: string }>(
      `SELECT DISTINCT owner FROM ${db.schema}.semantic_index_cursors WHERE ontology=$1 AND release=$2`,
      [ontologyId, from],
      client,
    )).rows.map(r => r.owner);
    const owners = [...new Set([...cursorOwners, ...(options.owners ?? [])].filter(Boolean))].sort();
    for (const owner of owners) {
      await withPgOwnerContext(db, client, owner, async () => {
        await db.query(`DELETE FROM ${db.schema}.semantic_vectors WHERE ontology=$1 AND release=$2 AND owner=$3`, [ontologyId, to, owner], client);
        await db.query(`UPDATE ${db.schema}.semantic_vectors SET release=$3 WHERE ontology=$1 AND release=$2 AND owner=$4`, [ontologyId, from, to, owner], client);
        await db.query(`DELETE FROM ${db.schema}.semantic_index_cursors WHERE ontology=$1 AND release=$2 AND owner=$3`, [ontologyId, to, owner], client);
        await db.query(
          `UPDATE ${db.schema}.semantic_index_cursors SET release=$3, updated_at=now() WHERE ontology=$1 AND release=$2 AND owner=$4`,
          [ontologyId, from, to, owner],
          client,
        );
      });
    }
  } else {
    await db.query(`DELETE FROM ${db.schema}.semantic_vectors WHERE ontology=$1 AND release=$2`, [ontologyId, to], client);
    await db.query(`UPDATE ${db.schema}.semantic_vectors SET release=$3 WHERE ontology=$1 AND release=$2`, [ontologyId, from, to], client);
    await db.query(`DELETE FROM ${db.schema}.semantic_index_cursors WHERE ontology=$1 AND release=$2`, [ontologyId, to], client);
    await db.query(
      `UPDATE ${db.schema}.semantic_index_cursors SET release=$3, updated_at=now() WHERE ontology=$1 AND release=$2`,
      [ontologyId, from, to],
      client,
    );
  }
}

/**
 * Keyset-paged SHA-256 fingerprint of semantic indexes and vectors for a projection,
 * avoiding PostgreSQL `string_agg` (`MaxAllocSize` 1GB crash risk) at arbitrary vector scale.
 */
export async function semanticFingerprint(
  db: Database,
  projection: string,
  client: Sql,
  pageSize = DEFAULT_SEMANTIC_PAGE_SIZE,
) {
  const limit = Math.max(1, Math.trunc(pageSize));
  const releaseRows = (await db.query<{ digest: string; state: string | null }>(
    `SELECT digest, state FROM ${db.schema}.releases WHERE projection=$1 ORDER BY digest`,
    [projection],
    client,
  )).rows;
  const nonRetired = releaseRows.filter(r => r.state !== 'retired').map(r => r.digest);
  const releases = nonRetired.length ? nonRetired : releaseRows.map(r => r.digest);

  const indexHash = createHash('sha256');
  const vectorHash = createHash('sha256');
  if (!releases.length) {
    return { indexes: indexHash.digest('hex'), vectors: vectorHash.digest('hex') };
  }

  let indexCursor: [string, string] | null = null;
  for (;;) {
    const rows: { ontology: string; name: string; row_hash: string }[] = (await db.query<{
      ontology: string; name: string; row_hash: string;
    }>(
      indexCursor
        ? `SELECT DISTINCT ON (ontology, name)
             ontology, name,
             encode(sha256(convert_to(row(ontology,name,type,property,embedding_function,embedding_version,binding,dimensions)::text, 'UTF8')), 'hex') AS row_hash
           FROM ${db.schema}.semantic_indexes
           WHERE release=ANY($1::text[]) AND (ontology, name) > ($3, $4)
           ORDER BY ontology, name, release DESC
           LIMIT $2`
        : `SELECT DISTINCT ON (ontology, name)
             ontology, name,
             encode(sha256(convert_to(row(ontology,name,type,property,embedding_function,embedding_version,binding,dimensions)::text, 'UTF8')), 'hex') AS row_hash
           FROM ${db.schema}.semantic_indexes
           WHERE release=ANY($1::text[])
           ORDER BY ontology, name, release DESC
           LIMIT $2`,
      indexCursor ? [releases, limit, ...indexCursor] : [releases, limit],
      client,
    )).rows;
    if (!rows.length) break;
    for (const row of rows) {
      indexHash.update(row.row_hash);
      indexHash.update('\n');
    }
    if (rows.length < limit) break;
    const last = rows.at(-1)!;
    indexCursor = [last.ontology, last.name];
  }

  let vectorCursor: [string, string, string, string, string, string] | null = null;
  for (;;) {
    const rows: {
      ontology: string; release: string; name: string; owner: string; type: string; id: string; row_hash: string;
    }[] = (await db.query<{
      ontology: string; release: string; name: string; owner: string; type: string; id: string; row_hash: string;
    }>(
      vectorCursor
        ? `SELECT ontology, release, name, owner, type, id,
             encode(sha256(convert_to(row(ontology,name,owner,type,id,revision,text_digest,binding,dimensions,vector)::text, 'UTF8')), 'hex') AS row_hash
           FROM ${db.schema}.semantic_vectors
           WHERE release=ANY($1::text[]) AND (ontology, release, name, owner, type, id) > ($3, $4, $5, $6, $7, $8)
           ORDER BY ontology, release, name, owner, type, id
           LIMIT $2`
        : `SELECT ontology, release, name, owner, type, id,
             encode(sha256(convert_to(row(ontology,name,owner,type,id,revision,text_digest,binding,dimensions,vector)::text, 'UTF8')), 'hex') AS row_hash
           FROM ${db.schema}.semantic_vectors
           WHERE release=ANY($1::text[])
           ORDER BY ontology, release, name, owner, type, id
           LIMIT $2`,
      vectorCursor ? [releases, limit, ...vectorCursor] : [releases, limit],
      client,
    )).rows;
    if (!rows.length) break;
    for (const row of rows) {
      vectorHash.update(row.row_hash);
      vectorHash.update('\n');
    }
    if (rows.length < limit) break;
    const last = rows.at(-1)!;
    vectorCursor = [last.ontology, last.release, last.name, last.owner, last.type, last.id];
  }

  return { indexes: indexHash.digest('hex'), vectors: vectorHash.digest('hex') };
}
