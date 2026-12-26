import { documentChunkType, documentType } from '../ontology/documents.js';
import { isProtected } from '../ontology/classification.js';
import { processLogTarget } from '../ontology/process-definition.js';
import { z } from 'zod';
import { Conflict, digest, LimitExceededError, NotFound, PermissionDenied } from '../core/identity.js';
import { foundryEnv } from '../core/env-compat.js';
import { objectRefSchema, type ObjectData, type ObjectRef } from '../ontology/schema.js';
import { Access } from './access.js';
import { latestCommit } from './change-feed.js';
import type { Database, Sql } from './database.js';
import { DerivedProperties } from './derived.js';
import type { PublishedOntology } from './metadata.js';
import { Functions, type FunctionComputeBridge } from './functions.js';
import { Objects, querySchema, scopedViewTables } from './objects.js';
import { scenarioMetadataType } from './scenario-metadata.js';
import {
  applyPgvectorHnswEfSearch,
  configuredHnswEfSearch,
  enablePgvectorHnswIndex,
  normalizeHnswEfSearch,
  pgvectorNamespace,
  probePgvectorHnswCapability,
  type PgvectorHnswCapability,
  type VectorIndexBackend,
} from './semantic-pgvector.js';
import {
  isLocalEmbeddingFunction,
  semanticIndexBinding,
  semanticIndexName as indexName,
} from './semantic-publication.js';
import { regexMatches, matchesPredicate, nestedValue, predicateFields, propertyPathSchema, type Predicate } from './query-filter.js';
export const semanticConfigureSchema = z.strictObject({
  name: indexName,
  type: z.string().min(1),
  property: propertyPathSchema,
  embeddingFunction: z.string().min(1),
  dimensions: z.number().int().min(1).max(4096),
});
export const semanticIndexSchema = z.strictObject({
  name: indexName,
  objects: z.array(objectRefSchema).min(1).max(100),
});
export const semanticSearchSchema = z.strictObject({
  name: indexName,
  text: z.string().min(1).max(32000),
  from: querySchema.shape.from,
  filter: querySchema.shape.filter,
  limit: z.number().int().min(1).max(100).default(10),
});
export const semanticSearchViewSchema = semanticSearchSchema.extend({ scenarioId: z.uuid().optional() });
export const semanticStatusSchema = z.strictObject({ name: indexName });
export const semanticAutoIndexSchema = z.strictObject({
  name: indexName,
  backfill: z.boolean().default(false),
});
export const semanticDisableAutoIndexSchema = z.strictObject({ name: indexName });
export type SemanticConfiguration = z.output<typeof semanticConfigureSchema> & {
  release: string;
  binding: string;
  modelVersion: string;
};
type Configuration = SemanticConfiguration;
export async function initializeSemantic(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.semantic_indexes (
    ontology text NOT NULL,release text NOT NULL REFERENCES ${db.schema}.releases(digest),name text NOT NULL,
    type text NOT NULL,property text NOT NULL,embedding_function text NOT NULL,embedding_version text NOT NULL,binding text NOT NULL,dimensions integer NOT NULL,
    PRIMARY KEY(ontology,release,name));
    ALTER TABLE ${db.schema}.semantic_indexes ADD COLUMN IF NOT EXISTS embedding_version text;
    CREATE TABLE IF NOT EXISTS ${db.schema}.semantic_vectors (
      ontology text NOT NULL,release text NOT NULL,name text NOT NULL,owner text NOT NULL,type text NOT NULL,id text NOT NULL,
      revision bigint NOT NULL,text_digest text NOT NULL,binding text NOT NULL,dimensions integer NOT NULL,vector jsonb NOT NULL,
      indexed_at timestamptz NOT NULL DEFAULT now(),PRIMARY KEY(ontology,release,name,owner,type,id),
      FOREIGN KEY(ontology,release,name) REFERENCES ${db.schema}.semantic_indexes(ontology,release,name));
    CREATE TABLE IF NOT EXISTS ${db.schema}.semantic_index_cursors (
      ontology text NOT NULL,release text NOT NULL REFERENCES ${db.schema}.releases(digest),name text NOT NULL,
      owner text NOT NULL,principal jsonb NOT NULL,position bigint NOT NULL DEFAULT 0,
      backfill_pending boolean NOT NULL DEFAULT false,backfill_cursor text,
      state text NOT NULL DEFAULT 'active' CHECK (state IN ('active','paused','error')),
      error text,last_scan timestamptz,updated_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY(ontology,release,name,owner),
      FOREIGN KEY(ontology,release,name) REFERENCES ${db.schema}.semantic_indexes(ontology,release,name));
    ALTER TABLE ${db.schema}.semantic_index_cursors ADD COLUMN IF NOT EXISTS backfill_pending boolean NOT NULL DEFAULT false;
    ALTER TABLE ${db.schema}.semantic_index_cursors ADD COLUMN IF NOT EXISTS backfill_cursor text;
    CREATE INDEX IF NOT EXISTS semantic_index_cursors_due ON ${db.schema}.semantic_index_cursors(last_scan NULLS FIRST, owner) WHERE state='active';`);
}
function chunkCitation(object: ObjectData) {
  const { documentId, index, startOffset, endOffset, page, paragraph } = object.properties;
  if (typeof documentId !== 'string' || typeof index !== 'number' || typeof startOffset !== 'number' || typeof endOffset !== 'number') return undefined;
  return {
    version: { type: documentType, id: documentId }, chunk: object.ref, index, startOffset, endOffset,
    ...(typeof page === 'number' ? { page } : {}), ...(typeof paragraph === 'number' ? { paragraph } : {}),
  };
}
type Candidate = { object: ObjectData; citation?: ReturnType<typeof chunkCitation>; textDigest: string; tie: string };
type DocumentScope = NonNullable<z.output<typeof semanticSearchSchema>['from']>;
type Backend = 'jsonb' | 'pgvector';
type CandidateSnapshot = { candidates: Candidate[]; client: Sql; namespace?: string; match: string; values: unknown[] };
type ScoredCandidate = { ordinal: number; score: number };
export interface SemanticSearchOptions {
  /** Default bounded concurrency for embedding calls during batch indexing (clamped to 1..64, default: 6). */
  embedConcurrency?: number;
  /** Optional HNSW `hnsw.ef_search` query tuning when pgvector HNSW is active (clamped to 1..1000, default: 64). */
  hnswEfSearch?: number;
  /** Optional explicit runtime allowlist of local non-egress embedding Function names (still validated free of external egress). */
  localEmbeddingFunctions?: readonly string[];
}
export interface SemanticIndexOptions {
  /** Override bounded embedding concurrency for this indexing batch (clamped to 1..64). */
  concurrency?: number;
  /** Optional external abort signal for cancelling in-flight embeddings and writes. */
  signal?: AbortSignal;
}
const DEFAULT_EMBED_CONCURRENCY = 6;
const MAX_EMBED_CONCURRENCY = 64;
const normalizeConcurrency = (value: number | undefined): number => {
  if (typeof value !== 'number' || !Number.isFinite(value)) return DEFAULT_EMBED_CONCURRENCY;
  const rounded = Math.trunc(value);
  if (rounded < 1) return 1;
  return Math.min(MAX_EMBED_CONCURRENCY, rounded);
};
const normalized = (raw: unknown, dimensions: number): number[] => {
  if (!Array.isArray(raw) || raw.length !== dimensions) {
    z.array(z.number().finite()).length(dimensions).parse(raw);
  }
  const arr = raw as unknown[];
  let normSq = 0;
  for (let i = 0; i < dimensions; i++) {
    const value = arr[i];
    if (typeof value !== 'number' || !Number.isFinite(value)) {
      z.array(z.number().finite()).length(dimensions).parse(raw);
    }
    const num = value as number;
    normSq += num * num;
  }
  let norm = Math.sqrt(normSq);
  if (!Number.isFinite(norm) || norm === 0) norm = Math.hypot(...(arr as number[]));
  if (!Number.isFinite(norm) || norm === 0) throw new Conflict('Embedding must have a finite nonzero norm');
  const unit = new Array<number>(dimensions);
  for (let i = 0; i < dimensions; i++) unit[i] = (arr[i] as number) / norm;
  return unit;
};
function cosineScore(raw: unknown, query: readonly number[]): number {
  const dimensions = query.length;
  if (!Array.isArray(raw) || raw.length !== dimensions) {
    z.array(z.number().finite()).length(dimensions).parse(raw);
  }
  const arr = raw as unknown[];
  let dot = 0;
  let normSq = 0;
  for (let i = 0; i < dimensions; i++) {
    const value = arr[i];
    if (typeof value !== 'number' || !Number.isFinite(value)) {
      z.array(z.number().finite()).length(dimensions).parse(raw);
    }
    const num = value as number;
    dot += num * query[i]!;
    normSq += num * num;
  }
  let norm = Math.sqrt(normSq);
  if (!Number.isFinite(norm) || norm === 0) {
    norm = Math.hypot(...(arr as number[]));
    if (!Number.isFinite(norm) || norm === 0) throw new Conflict('Embedding must have a finite nonzero norm');
    let scaledDot = 0;
    for (let i = 0; i < dimensions; i++) scaledDot += ((arr[i] as number) / norm) * query[i]!;
    return scaledDot;
  }
  return dot / norm;
}
/** Keep only the top-K items under `compare` (where compare(a, b) < 0 means `a` ranks ahead of `b`). */
function pushTopK<T>(heap: T[], limit: number, item: T, compare: (a: T, b: T) => number) {
  if (heap.length < limit) {
    heap.push(item);
    let i = heap.length - 1;
    while (i > 0) {
      const parent = (i - 1) >> 1;
      if (compare(heap[i]!, heap[parent]!) <= 0) break;
      const tmp = heap[i]!;
      heap[i] = heap[parent]!;
      heap[parent] = tmp;
      i = parent;
    }
    return;
  }
  if (compare(item, heap[0]!) >= 0) return;
  heap[0] = item;
  let i = 0;
  const n = heap.length;
  for (;;) {
    const left = (i << 1) + 1;
    const right = left + 1;
    let worst = i;
    if (left < n && compare(heap[left]!, heap[worst]!) > 0) worst = left;
    if (right < n && compare(heap[right]!, heap[worst]!) > 0) worst = right;
    if (worst === i) break;
    const tmp = heap[i]!;
    heap[i] = heap[worst]!;
    heap[worst] = tmp;
    i = worst;
  }
}
const compareScoredCandidate = (a: ScoredCandidate, b: ScoredCandidate) =>
  b.score - a.score || a.ordinal - b.ordinal;
type KeyedScore = { owner: string; type: string; id: string; score: number };
const compareKeyedScore = (a: KeyedScore, b: KeyedScore) =>
  b.score - a.score || (a.type < b.type ? -1 : a.type > b.type ? 1 : a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
const denyLocalEmbedCompute: FunctionComputeBridge = {
  async invoke(): Promise<never> {
    throw new Conflict('Local embedding Function cannot invoke external compute endpoints');
  },
};
async function checkSemanticScenario(
  db: Database,
  model: PublishedOntology,
  access: Access,
  client: Sql = db.pool,
): Promise<string | undefined> {
  if (!model.scenario) return undefined;
  const actor = access.actorOwner;
  const scopes = [...access.readableScopes];
  const row = (
    await db.query<{ owner: string; release: string; state: string; current: boolean }>(
      `SELECT s.owner, s.release, s.state,
              s.expires_at > now() AND (s.session_id IS NULL OR (session.closed_at IS NULL AND session.expires_at > now())) AS current
       FROM ${db.schema}.scenarios s
       LEFT JOIN ${db.schema}.scenario_sessions session ON session.id = s.session_id
       WHERE s.id = $1
         AND (s.owner = $2 OR s.owner = ANY($3::text[])
              OR ((s.readers ? $2 OR s.reviewers ? $2) AND (s.owner NOT LIKE 'org:%' OR s.owner = ANY($3::text[]))))`,
      [model.scenario, actor, scopes],
      client,
    )
  ).rows[0];
  if (!row) throw new NotFound('Scenario is unavailable');
  if (row.release !== model.release || row.state !== 'open' || !row.current) {
    throw new Conflict('Scenario is closed, expired or belongs to another publication');
  }
  return row.owner;
}
export class SemanticSearch {
  private readonly defaultEmbedConcurrency: number;
  private readonly hnswEfSearch: number;
  private readonly localEmbeddingFunctions: ReadonlySet<string>;
  constructor(
    private readonly db: Database,
    private readonly functions: Functions,
    options?: SemanticSearchOptions,
  ) {
    const rawConcurrency = foundryEnv('SEMANTIC_INDEX_CONCURRENCY');
    const envConcurrency = rawConcurrency
      ? Number(rawConcurrency)
      : undefined;
    this.defaultEmbedConcurrency = normalizeConcurrency(options?.embedConcurrency ?? envConcurrency);
    this.hnswEfSearch = normalizeHnswEfSearch(options?.hnswEfSearch ?? configuredHnswEfSearch());
    this.localEmbeddingFunctions = new Set(options?.localEmbeddingFunctions ?? []);
  }
  /** Reports whether `pgvector` HNSW or fallback vector indexing is active on the connected database. */
  async vectorIndexDiagnostics(options?: {
    dimensions?: number;
    ontology?: string;
    indexName?: string;
  }): Promise<PgvectorHnswCapability> {
    return probePgvectorHnswCapability(this.db, this.db.pool, {
      ...options,
      efSearch: this.hnswEfSearch,
    });
  }
  private isLocalEmbedder(model: PublishedOntology, name: string): boolean {
    return isLocalEmbeddingFunction(model, name, this.localEmbeddingFunctions);
  }
  async configure(access: Access, model: PublishedOntology, raw: unknown) {
    const input = semanticConfigureSchema.parse(raw);
    if (model.scenario) throw new Conflict('Configure semantic indexes on a published live Ontology');
    await access.refresh();
    access.require(model.document.id, 'manage_definition', model.document.id);
    const { binding, modelVersion } = semanticIndexBinding(model, model.bindings, input);
    return this.db.transaction(async (client) => {
      await new Objects(this.db, model, access, client).lockWrites();
      const existing = (
        await this.db.query(
          `SELECT * FROM ${this.db.schema}.semantic_indexes WHERE ontology=$1 AND release=$2 AND name=$3`,
          [model.document.id, model.release, input.name],
          client,
        )
      ).rows[0];
      if (
        existing &&
        (existing.type !== input.type ||
          existing.property !== input.property ||
          existing.embedding_function !== input.embeddingFunction ||
          existing.dimensions !== input.dimensions ||
          existing.binding !== binding ||
          existing.embedding_version !== modelVersion)
      )
        throw new Conflict('A semantic index configuration is immutable; use another name or publication');
      await this.db.query(
        `INSERT INTO ${this.db.schema}.semantic_indexes(ontology,release,name,type,property,embedding_function,binding,dimensions,embedding_version)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING`,
        [
          model.document.id,
          model.release,
          input.name,
          input.type,
          input.property,
          input.embeddingFunction,
          binding,
          input.dimensions,
          modelVersion,
        ],
        client,
      );
      const configured = (
        await this.db.query(
          `SELECT type,property,embedding_function,embedding_version,dimensions,binding FROM ${this.db.schema}.semantic_indexes WHERE ontology=$1 AND release=$2 AND name=$3`,
          [model.document.id, model.release, input.name],
          client,
        )
      ).rows[0]!;
      if (
        configured.type !== input.type ||
        configured.property !== input.property ||
        configured.embedding_function !== input.embeddingFunction ||
        Number(configured.dimensions) !== input.dimensions ||
        configured.binding !== binding ||
        configured.embedding_version !== modelVersion
      )
        throw new Conflict('Concurrent semantic configuration differs');
      await access.refresh(client);
      return { ...input, release: model.release, binding, modelVersion };
    }).then(async configured => {
      // Opportunistically provision partial HNSW index CONCURRENTLY outside any transaction
      // when pgvector + HNSW are available and role permits DDL (never taking a table-wide write lock).
      if (input.dimensions >= 1 && input.dimensions <= 2000) {
        try {
          await enablePgvectorHnswIndex(this.db, {
            ontology: model.document.id,
            indexName: input.name,
            dimensions: input.dimensions,
            m: 16,
            efConstruction: 64,
            concurrent: true,
          });
        } catch {
          // Non-fatal under RLS runtime roles or standard PG without pgvector.
        }
      }
      return configured;
    });
  }
  private async configuration(
    access: Access,
    model: PublishedOntology,
    name: string,
  ): Promise<Configuration> {
    indexName.parse(name);
    await access.refresh();
    const row = (
      await this.db.query(
        `SELECT * FROM ${this.db.schema}.semantic_indexes WHERE ontology=$1 AND release=$2 AND name=$3`,
        [model.document.id, model.release, name],
      )
    ).rows[0];
    if (!row) throw new NotFound('Semantic index is unavailable for this publication');
    access.read(model, row.type);
    access.function(model, row.embedding_function);
    if (
      row.binding !== model.bindings.functions[row.embedding_function] ||
      row.embedding_version !== model.functions.get(row.embedding_function)?.version
    )
      throw new Conflict('Semantic index model binding changed');
    return {
      name,
      type: row.type,
      property: row.property,
      embeddingFunction: row.embedding_function,
      dimensions: Number(row.dimensions),
      release: row.release,
      binding: row.binding,
      modelVersion: row.embedding_version,
    };
  }
  private async embed(
    access: Access,
    model: PublishedOntology,
    configuration: Configuration,
    text: string,
    signal?: AbortSignal,
    denyRemoteCompute = false,
  ) {
    const timeout = AbortSignal.timeout(30000);
    const effectiveSignal = signal ? AbortSignal.any([signal, timeout]) : timeout;
    const result = await this.functions.invoke(
      model,
      configuration.embeddingFunction,
      { text },
      {
        principal: access.principal,
        objects: new Objects(this.db, model, access),
        signal: effectiveSignal,
        ...(denyRemoteCompute ? { compute: denyLocalEmbedCompute } : {}),
      },
    );
    return normalized(result, configuration.dimensions);
  }
  private async readIndexObjects(
    graph: Objects,
    access: Access,
    model: PublishedOntology,
    configuration: Configuration,
    refs: readonly ObjectRef[],
    checkEgress: boolean,
  ): Promise<{ objects: { object: ObjectData; owner: string }[]; hasProtected: boolean }> {
    let hasProtected = false;
    const enforceEgress = (classification: Parameters<typeof isProtected>[0]) => {
      if (isProtected(classification)) {
        hasProtected = true;
        if (checkEgress && !this.isLocalEmbedder(model, configuration.embeddingFunction)) {
          throw new Conflict('Protected embedding input requires the local embedding Function');
        }
      }
    };
    const scopes = [...graph.readScopesForTypes([configuration.type])];
    if (!scopes.length) throw new NotFound('Object is unavailable');
    if (configuration.type === scenarioMetadataType || processLogTarget(model, configuration.type)) {
      const objects: { object: ObjectData; owner: string }[] = [];
      for (const ref of refs) {
        if (checkEgress) {
          const scoped = await access.measureEgress(() => graph.readStored(ref));
          enforceEgress(scoped.classification);
          objects.push({ object: scoped.result, owner: graph.lastReadOwnerFor(ref) ?? access.principal.owner });
        } else {
          const loaded = await graph.readStored(ref);
          objects.push({ object: loaded, owner: graph.lastReadOwnerFor(ref) ?? access.principal.owner });
        }
      }
      return { objects, hasProtected };
    }
    const ids = refs.map(ref => ref.id);
    if (this.db.objectScoped(graph.client)) {
      const lockKeys: string[] = [];
      for (const scopeOwner of scopes) {
        for (const ref of refs) {
          lockKeys.push(this.db.lockKey('object', model.projection, scopeOwner, ref.type, ref.id));
        }
      }
      await this.db.lockObjects(graph.client, lockKeys, 'shared');
    }
    if (configuration.type === documentChunkType) {
      const loadChunks = async () => {
        access.read(model, documentChunkType);
        const values: unknown[] = [scopes, documentChunkType, ids, model.projection];
        const policy = access.rowSql(model, documentChunkType, values, 'o.properties');
        const runQuery = () => this.db.readQuery<Record<string, unknown>>(
          `SELECT DISTINCT ON (o.type, o.id) o.owner, o.type, o.id, o.revision, o.properties
           FROM ${this.db.schema}.objects o
           WHERE o.owner=ANY($1::text[]) AND o.type=$2 AND o.id=ANY($3::text[]) AND o.projection=$4 AND ${policy}
           ORDER BY o.type, o.id, array_position($1::text[], o.owner)`,
          values,
          graph.client,
        );
        const { rows } = this.db.objectScoped(graph.client)
          ? await this.db.withObjectAccess(runQuery)
          : await runQuery();
        const rowById = new Map(rows.map(row => [String(row.id), row]));
        const orderedRows = refs.map(ref => {
          const row = rowById.get(ref.id);
          if (!row) throw new NotFound('Object is unavailable');
          return row;
        });
        const hydrated = await graph.hydrateStoredRows(orderedRows);
        return hydrated.map((object, index) => ({ object, owner: String(orderedRows[index]!.owner) }));
      };
      if (!checkEgress) return { objects: await loadChunks(), hasProtected };
      const scoped = await access.measureEgress(loadChunks);
      enforceEgress(scoped.classification);
      return { objects: scoped.result, hasProtected };
    }
    access.read(model, configuration.type);
    const values: unknown[] = [scopes, configuration.type, ids, model.projection];
    const policy = access.rowSql(model, configuration.type, values, 'o.properties');
    const runQuery = () => this.db.readQuery<Record<string, unknown>>(
      `SELECT DISTINCT ON (o.type, o.id) o.owner, o.type, o.id, o.revision, o.properties
       FROM ${this.db.schema}.objects o
       WHERE o.owner=ANY($1::text[]) AND o.type=$2 AND o.id=ANY($3::text[]) AND o.projection=$4 AND ${policy}
       ORDER BY o.type, o.id, array_position($1::text[], o.owner)`,
      values,
      graph.client,
    );
    const { rows } = this.db.objectScoped(graph.client)
      ? await this.db.withObjectAccess(runQuery)
      : await runQuery();
    const rowById = new Map(rows.map(row => [String(row.id), row]));
    const orderedRows = refs.map(ref => {
      const row = rowById.get(ref.id);
      if (!row) throw new NotFound('Object is unavailable');
      return row;
    });
    if (!checkEgress) {
      const hydrated = await graph.hydrateStoredRows(orderedRows);
      return { objects: hydrated.map((object, index) => ({ object, owner: String(orderedRows[index]!.owner) })), hasProtected };
    }
    const objects: { object: ObjectData; owner: string }[] = [];
    for (const row of orderedRows) {
      const scoped = await access.measureEgress(async () => (await graph.hydrateStoredRows([row]))[0]!);
      enforceEgress(scoped.classification);
      objects.push({ object: scoped.result, owner: String(row.owner) });
    }
    return { objects, hasProtected };
  }
  async index(access: Access, model: PublishedOntology, raw: unknown, options?: SemanticIndexOptions) {
    const input = semanticIndexSchema.parse(raw),
      configuration = await this.configuration(access, model, input.name);
    if (model.scenario) throw new Conflict('Index live objects before opening a Scenario');
    const refs = [...new Map(input.objects.map((ref) => [digest(ref), ref])).values()];
    for (const ref of refs) {
      if (ref.type !== configuration.type) throw new Conflict('Object type differs from the semantic index');
    }
    options?.signal?.throwIfAborted();
    return this.db.withOwner(access.actorOwner, async () => {
      // Stage 1: batch read + per-object egress classification and text validation.
      const graph = new Objects(this.db, model, access);
      const { objects, hasProtected } = await this.readIndexObjects(graph, access, model, configuration, refs, true);
      const prepared = objects.map(({ object, owner }, index) => {
        const text = nestedValue(object.properties, configuration.property);
        if (typeof text !== 'string' || !text.length || text.length > 32000)
          throw new Conflict('Embedding input must be an authorized string of 1 to 32000 characters');
        const vectorOwner = access.canWriteScope(owner) ? owner : access.principal.owner;
        access.requireWriteScope(vectorOwner);
        return { ref: refs[index]!, owner, vectorOwner, revision: object.revision, text, textDigest: digest(text) };
      });
      // Stage 2: bounded-concurrency embedding generation with cooperative abort propagation.
      const concurrency = Math.min(prepared.length, normalizeConcurrency(options?.concurrency ?? this.defaultEmbedConcurrency));
      const vectors = new Array<number[]>(prepared.length);
      const batchAbort = new AbortController();
      const sharedSignal = options?.signal ? AbortSignal.any([options.signal, batchAbort.signal]) : batchAbort.signal;
      let nextIndex = 0;
      let failed = false;
      let firstError: unknown;
      const worker = async () => {
        while (!failed) {
          if (sharedSignal.aborted) {
            if (!failed) {
              failed = true;
              firstError = sharedSignal.reason ?? new Conflict('Semantic indexing aborted');
            }
            return;
          }
          const index = nextIndex++;
          if (index >= prepared.length) return;
          try {
            vectors[index] = await this.embed(access, model, configuration, prepared[index]!.text, sharedSignal, hasProtected);
          } catch (error) {
            if (!failed) {
              failed = true;
              firstError = error;
              batchAbort.abort(error);
            }
            return;
          }
        }
      };
      await Promise.all(Array.from({ length: concurrency }, worker));
      if (failed) throw firstError;
      options?.signal?.throwIfAborted();
      // Stage 3: single object-scoped transaction for lock, freshness/permission verification, and bulk upsert.
      await this.db.objectScopedTransaction(async (client) => {
        const currentGraph = new Objects(this.db, model, access, client);
        const lockOwners = [...new Set([access.principal.owner, ...prepared.map(item => item.vectorOwner)])].sort();
        for (const lockOwner of lockOwners) {
          await currentGraph.lockWrites(lockOwner);
        }
        const { objects: currentObjects } = await this.readIndexObjects(currentGraph, access, model, configuration, refs, true);
        for (let i = 0; i < prepared.length; i++) {
          const item = prepared[i]!;
          const current = currentObjects[i]!.object;
          const currentText = nestedValue(current.properties, configuration.property);
          if (
            current.revision !== item.revision ||
            currentObjects[i]!.owner !== item.owner ||
            typeof currentText !== 'string' ||
            digest(currentText) !== item.textDigest
          )
            throw new Conflict('Object changed while its embedding was generated; retry indexing');
        }
        if (!(await this.db.withObjectAccess(() => access.canReturn(access.dataRequirements(), client))))
          throw new Conflict('Embedding input permissions changed');
        const payload = prepared.map((item, i) => ({
          owner: item.vectorOwner,
          type: item.ref.type,
          id: item.ref.id,
          revision: currentObjects[i]!.object.revision,
          text_digest: item.textDigest,
          vector: vectors[i]!,
        }));
        await this.db.query(
          `INSERT INTO ${this.db.schema}.semantic_vectors(ontology,release,name,owner,type,id,revision,text_digest,binding,dimensions,vector)
          SELECT $1,$2,$3,r.owner,r.type,r.id,r.revision,r.text_digest,$4,$5,r.vector
          FROM jsonb_to_recordset($6::jsonb) AS r(owner text,type text,id text,revision bigint,text_digest text,vector jsonb)
          ON CONFLICT(ontology,release,name,owner,type,id)
          DO UPDATE SET revision=excluded.revision,text_digest=excluded.text_digest,binding=excluded.binding,dimensions=excluded.dimensions,vector=excluded.vector,indexed_at=now()`,
          [
            model.document.id,
            model.release,
            input.name,
            configuration.binding,
            configuration.dimensions,
            JSON.stringify(payload),
          ],
          client,
        );
      }, 'semantic.index');
      return {
        name: input.name,
        indexed: prepared.length,
        release: model.release,
        dimensions: configuration.dimensions,
        binding: configuration.binding,
        modelVersion: configuration.modelVersion,
      };
    });
  }
  /** Load a validated live semantic index configuration for incremental indexing. */
  configurationFor(access: Access, model: PublishedOntology, name: string): Promise<SemanticConfiguration> {
    return this.configuration(access, model, name);
  }
  /** Enable Funnel 05.4 incremental vector maintenance for the caller's authorized objects in this live release. */
  async enableAutoIndex(access: Access, model: PublishedOntology, raw: unknown) {
    const input = semanticAutoIndexSchema.parse(raw);
    if (model.scenario) throw new Conflict('Auto-indexing requires a published live Ontology');
    const configuration = await this.configuration(access, model, input.name);
    const owner = access.principal.owner;
    const actorOwner = access.actorOwner;
    const storedPrincipal = {
      owner,
      scopes: [...access.principal.scopes],
      ...(actorOwner !== owner ? { actorOwner } : {}),
      ...(access.principal.memberAccess ? { memberAccess: true as const } : {}),
      ...(access.principal.clientId ? { clientId: access.principal.clientId } : {}),
    };
    return this.db.withOwner(actorOwner, () =>
      this.db.transaction(async (client) => {
        const startPosition = await latestCommit(this.db, owner, client);
        const row = (
          await this.db.query<{ position: string; state: string; backfill_pending: boolean; updated_at: Date }>(
            `INSERT INTO ${this.db.schema}.semantic_index_cursors(ontology,release,name,owner,principal,position,backfill_pending,backfill_cursor,state,error,last_scan,updated_at)
             VALUES($1,$2,$3,$4,$5,$6::bigint,$7,NULL,'active',NULL,NULL,now())
             ON CONFLICT(ontology,release,name,owner) DO UPDATE SET
               principal=excluded.principal,
               position=LEAST(semantic_index_cursors.position, excluded.position),
               backfill_pending=semantic_index_cursors.backfill_pending OR excluded.backfill_pending,
               backfill_cursor=CASE WHEN excluded.backfill_pending THEN NULL ELSE semantic_index_cursors.backfill_cursor END,
               state='active',
               error=NULL,
               last_scan=NULL,
               updated_at=now()
             RETURNING position::text, state, backfill_pending, updated_at`,
            [model.document.id, model.release, configuration.name, owner, storedPrincipal, startPosition, input.backfill],
            client,
          )
        ).rows[0]!;
        return {
          name: configuration.name,
          release: model.release,
          owner,
          position: row.position,
          backfillPending: row.backfill_pending,
          state: row.state,
          updatedAt: row.updated_at,
        };
      }),
    );
  }
  /** Pause incremental semantic indexing for this owner without deleting existing vectors. */
  async disableAutoIndex(access: Access, model: PublishedOntology, raw: unknown) {
    const input = semanticDisableAutoIndexSchema.parse(raw);
    if (model.scenario) throw new Conflict('Auto-indexing requires a published live Ontology');
    await this.configuration(access, model, input.name);
    const { rowCount } = await this.db.query(
      `UPDATE ${this.db.schema}.semantic_index_cursors SET state='paused', updated_at=now()
       WHERE ontology=$1 AND release=$2 AND name=$3 AND owner=$4`,
      [model.document.id, model.release, input.name, access.principal.owner],
    );
    if (!rowCount) throw new NotFound('Auto-index subscription is unavailable');
    return { name: input.name, release: model.release, state: 'paused' as const };
  }
  /**
   * Incrementally synchronize one object's vector under the caller's current permissions:
   * skips unchanged text digests, upserts newly embedded vectors, and deletes stale vectors for deleted, hidden,
   * protected-egress-blocked, or non-string objects.
   */
  async syncObject(access: Access, model: PublishedOntology, configuration: SemanticConfiguration, ref: ObjectRef): Promise<'updated' | 'unchanged' | 'deleted' | 'skipped'> {
    if (ref.type !== configuration.type) return 'skipped';
    return this.db.withOwner(access.actorOwner, async () => {
      let targetOwner = access.principal.owner;
      const removeVector = async (client?: Sql) => {
        const result = await this.db.query(
          `DELETE FROM ${this.db.schema}.semantic_vectors
           WHERE ontology=$1 AND release=$2 AND name=$3 AND owner=$4 AND type=$5 AND id=$6`,
          [model.document.id, model.release, configuration.name, targetOwner, ref.type, ref.id],
          client,
        );
        return (result.rowCount ?? 0) > 0 ? ('deleted' as const) : ('unchanged' as const);
      };
      let object: ObjectData;
      let protectedInput = false;
      try {
        const graph = new Objects(this.db, model, access);
        const scoped = await access.measureEgress(() => graph.readStored(ref));
        object = scoped.result;
        protectedInput = isProtected(scoped.classification);
        const readOwner = graph.lastReadOwnerFor(ref);
        if (readOwner && access.canWriteScope(readOwner)) targetOwner = readOwner;
      } catch (error) {
        if (error instanceof NotFound || error instanceof PermissionDenied) return removeVector();
        throw error;
      }
      if (protectedInput && !this.isLocalEmbedder(model, configuration.embeddingFunction)) return removeVector();
      const text = nestedValue(object.properties, configuration.property);
      if (typeof text !== 'string' || !text.length || text.length > 32000) return removeVector();
      const textDigest = digest(text);
      const existing = (
        await this.db.query<{ revision: string; text_digest: string }>(
          `SELECT revision::text, text_digest FROM ${this.db.schema}.semantic_vectors
           WHERE ontology=$1 AND release=$2 AND name=$3 AND owner=$4 AND type=$5 AND id=$6 AND binding=$7 AND dimensions=$8`,
          [model.document.id, model.release, configuration.name, targetOwner, ref.type, ref.id, configuration.binding, configuration.dimensions],
        )
      ).rows[0];
      if (existing && Number(existing.revision) === object.revision && existing.text_digest === textDigest) return 'unchanged';
      if (existing && existing.text_digest === textDigest) {
        return this.db.objectScopedTransaction(async (client) => {
          const currentGraph = new Objects(this.db, model, access, client);
          await currentGraph.lockWrites(targetOwner);
          let current: ObjectData;
          try {
            current = await currentGraph.readStored(ref);
          } catch (error) {
            if (error instanceof NotFound || error instanceof PermissionDenied) return removeVector(client);
            throw error;
          }
          if (current.revision !== object.revision || digest(nestedValue(current.properties, configuration.property)) !== textDigest) {
            return 'skipped' as const;
          }
          if (!(await this.db.withObjectAccess(() => access.canReturn(access.dataRequirements(), client)))) {
            return removeVector(client);
          }
          await this.db.query(
            `UPDATE ${this.db.schema}.semantic_vectors SET revision=$7, indexed_at=now()
             WHERE ontology=$1 AND release=$2 AND name=$3 AND owner=$4 AND type=$5 AND id=$6 AND text_digest=$8`,
            [model.document.id, model.release, configuration.name, targetOwner, ref.type, ref.id, current.revision, textDigest],
            client,
          );
          return 'unchanged' as const;
        }, 'semantic.index');
      }
      const vector = await this.embed(access, model, configuration, text, undefined, protectedInput);
      return this.db.objectScopedTransaction(async (client) => {
        const currentGraph = new Objects(this.db, model, access, client);
        await currentGraph.lockWrites(targetOwner);
        let current: ObjectData;
        try {
          current = await currentGraph.readStored(ref);
        } catch (error) {
          if (error instanceof NotFound || error instanceof PermissionDenied) return removeVector(client);
          throw error;
        }
        if (current.revision !== object.revision || digest(nestedValue(current.properties, configuration.property)) !== textDigest) {
          return 'skipped' as const;
        }
        if (!(await this.db.withObjectAccess(() => access.canReturn(access.dataRequirements(), client)))) {
          return removeVector(client);
        }
        await this.db.query(
          `INSERT INTO ${this.db.schema}.semantic_vectors(ontology,release,name,owner,type,id,revision,text_digest,binding,dimensions,vector)
           VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT(ontology,release,name,owner,type,id)
           DO UPDATE SET revision=excluded.revision,text_digest=excluded.text_digest,binding=excluded.binding,dimensions=excluded.dimensions,vector=excluded.vector,indexed_at=now()`,
          [
            model.document.id,
            model.release,
            configuration.name,
            targetOwner,
            ref.type,
            ref.id,
            current.revision,
            textDigest,
            configuration.binding,
            configuration.dimensions,
            JSON.stringify(vector),
          ],
          client,
        );
        return 'updated' as const;
      }, 'semantic.sync');
    });
  }
  private async documentChunks(graph: Objects, from: DocumentScope) {
    if (graph.model.navigation(from.object.type, from.link, from.as).target !== documentType) {
      throw new Conflict('Document search scope must link to a document version');
    }
    const ids: string[] = [];
    let cursor: string | undefined;
    do {
      const page = await graph.queryStored({ type: documentType, from, select: ['id'], limit: 100, cursor });
      ids.push(...page.items.map(item => item.ref.id));
      if (ids.length > 10000) throw new LimitExceededError('Document search scope exceeds 10000 authorized document versions', { details: { limit: 10000 } });
      cursor = page.cursor;
    } while (cursor);
    if (!ids.length) return [];
    const chunks = await graph.followSet(documentType, ids, 'chunks', undefined, 10000);
    if (!chunks) throw new Conflict('Document search scope needs a stored document chunk relationship');
    const approved = new Set(ids);
    return chunks.filter(chunk => typeof chunk.properties.documentId === 'string' && approved.has(chunk.properties.documentId));
  }
  private async withCandidates<T>(access: Access, model: PublishedOntology, configuration: Configuration,
    read: (snapshot: CandidateSnapshot) => Promise<T>, from?: DocumentScope, filter?: Predicate) {
    return this.db.withOwner(access.actorOwner, () => this.db.transaction(async (client) => {
      await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
      await access.refresh(client);
      await checkSemanticScenario(this.db, model, access, client);
      const graph = new Objects(this.db, model, access, client), candidates: Candidate[] = [];
      const readScopes = [...graph.readScopesForTypes([configuration.type])];
      if (
        !readScopes.length ||
        !access.canSeeModelData(model.document.classification) ||
        !access.canSeeModelData(model.object(configuration.type).classification)
      ) {
        const cap = await probePgvectorHnswCapability(this.db, client, {
          dimensions: configuration.dimensions,
          ontology: model.document.id,
          indexName: configuration.name,
          efSearch: this.hnswEfSearch,
        });
        const namespace = cap.namespace ?? undefined;
        const backend: Backend = namespace ? 'pgvector' : 'jsonb';
        return {
          backend,
          vectorIndexBackend: cap.vectorIndexBackend,
          value: await read({ candidates: [], client, namespace, match: '', values: [] }),
        };
      }
      let seen = 0;
      const accept = (objects: ObjectData[]) => {
        seen += objects.length;
        if (seen > 10000) throw new LimitExceededError('Exact semantic search exceeds 10000 authorized objects', { details: { limit: 10000 } });
        for (const object of objects) {
          const text = nestedValue(object.properties, configuration.property);
          if (typeof text !== 'string') continue;
          const citation = object.ref.type === documentChunkType ? chunkCitation(object) : undefined;
          if (object.ref.type === documentChunkType && !citation) continue;
          candidates.push({ object, citation, textDigest: digest(text), tie: digest(object.ref) });
        }
      };
      if (from) {
        if (filter) {
          for (const field of predicateFields(filter)) {
            model.propertyPath(configuration.type, field);
            access.property(model, configuration.type, field.split('.')[0]!);
          }
        }
        let chunks = await this.documentChunks(graph, from);
        if (filter && chunks.length) {
          if (Object.values(model.object(configuration.type).properties).some(prop => prop.derived)) {
            const derived = new DerivedProperties(graph);
            await derived.prefetch(chunks);
            const enriched: ObjectData[] = [];
            for (const chunk of chunks) enriched.push(await derived.enrich(chunk));
            chunks = enriched;
          }
          const regex = await regexMatches(filter, chunks);
          chunks = chunks.filter(chunk => matchesPredicate(filter, chunk.properties, regex));
        }
        accept(chunks);
      } else if (filter) {
        let cursor: string | undefined;
        do {
          const page = await graph.query({ type: configuration.type, filter, limit: 100, cursor });
          accept(page.items);
          cursor = page.cursor;
        } while (cursor);
      } else {
        let cursor: string | undefined;
        do {
          const page = await graph.queryStored({ type: configuration.type, limit: 100, cursor });
          accept(page.items);
          cursor = page.cursor;
        } while (cursor);
      }
      // Stable identity order breaks equal scores the same way in each backend.
      candidates.sort((a, b) => a.tie < b.tie ? -1 : a.tie > b.tie ? 1 : 0);
      const vectorScopes = [...new Set([...readScopes, ...graph.effectiveReadScopes])];
      const values = [
        model.document.id, model.release, configuration.name, vectorScopes, configuration.binding, configuration.dimensions,
        JSON.stringify(candidates.map(({ object, textDigest }, ordinal) =>
          ({ ...object.ref, revision: object.revision, text_digest: textDigest, ordinal }))),
      ];
      const revisionJoin = model.scenario
        ? '(v.type,v.id,v.text_digest)=(accepted.type,accepted.id,accepted.text_digest)'
        : '(v.type,v.id,v.revision,v.text_digest)=(accepted.type,accepted.id,accepted.revision,accepted.text_digest)';
      const cap = await probePgvectorHnswCapability(this.db, client, {
        dimensions: configuration.dimensions,
        ontology: model.document.id,
        indexName: configuration.name,
        efSearch: this.hnswEfSearch,
      });
      const namespace = cap.namespace ?? undefined;
      if (cap.vectorIndexBackend === 'pgvector_hnsw') {
        await applyPgvectorHnswEfSearch(this.db, client, this.hnswEfSearch);
      }
      const match = `FROM (
          SELECT DISTINCT ON (accepted.ordinal) accepted.ordinal, v.vector${namespace ? ', v.pg_embedding' : ''}
          FROM ${this.db.schema}.semantic_vectors v
          JOIN jsonb_to_recordset($7::jsonb) AS accepted(type text,id text,revision bigint,text_digest text,ordinal integer)
            ON ${revisionJoin}
          WHERE v.ontology=$1 AND v.release=$2 AND v.name=$3 AND v.owner=ANY($4::text[]) AND v.binding=$5 AND v.dimensions=$6
          ORDER BY accepted.ordinal, array_position($4::text[], v.owner)
        ) matched`;
      const backend: Backend = namespace ? 'pgvector' : 'jsonb';
      return {
        backend,
        vectorIndexBackend: cap.vectorIndexBackend,
        value: await read({ candidates, client, namespace, match, values }),
      };
    }));
  }
  private async rank(snapshot: CandidateSnapshot, query: number[], limit: number): Promise<ScoredCandidate[]> {
    if (!snapshot.candidates.length) return [];
    const { namespace, values, match, client } = snapshot;
    if (namespace) {
      // Materialize the ACL- and freshness-matched vectors before scoring. The planner cannot use an
      // approximate vector index in place of the exact authorized ranking, even if one was added separately.
      const result = await this.db.query<ScoredCandidate>(`WITH eligible AS MATERIALIZED (
        SELECT matched.ordinal, matched.pg_embedding ${match}
      ), scored AS (
        SELECT ordinal, pg_embedding OPERATOR(${namespace}.<=>) $8::${namespace}.vector AS distance FROM eligible
      )
      SELECT ordinal,1-distance AS score FROM scored ORDER BY distance,ordinal LIMIT $9`,
      [...values, JSON.stringify(query), limit], client);
      return result.rows;
    }
    const result = await this.db.query<{ ordinal: number; vector: unknown }>(
      `SELECT matched.ordinal, matched.vector ${match}`, values, client);
    const top: ScoredCandidate[] = [];
    for (const { ordinal, vector } of result.rows) {
      const score = cosineScore(vector, query);
      if (top.length < limit || score >= top[0]!.score) {
        pushTopK(top, limit, { ordinal, score }, compareScoredCandidate);
      }
    }
    return top.sort(compareScoredCandidate);
  }
  private canPushSql(model: PublishedOntology, configuration: Configuration, from?: DocumentScope): boolean {
    if (from) return false;
    if (
      configuration.type === scenarioMetadataType ||
      configuration.type === documentChunkType ||
      processLogTarget(model, configuration.type)
    )
      return false;
    const [rootProp, ...nestedProps] = configuration.property.split('.');
    if (!rootProp || model.object(configuration.type).properties[rootProp]?.derived) return false;
    if (nestedProps.some(part => /^0[0-9]+$|^[0-9]{10,}$/.test(part))) return false;
    return true;
  }
  private buildSqlScope(
    access: Access,
    model: PublishedOntology,
    configuration: Configuration,
    graph: Objects,
    scenarioOwner?: string,
  ) {
    access.read(model, configuration.type);
    const [rootProp, ...nestedProps] = configuration.property.split('.');
    if (
      !access.canRead(model, configuration.type) ||
      !access.canSeeModelData(model.document.classification) ||
      !access.canSeeModelData(model.object(configuration.type).classification)
    ) {
      return null;
    }
    const readScopes = [...graph.readScopesForTypes([configuration.type])];
    if (!readScopes.length) return null;
    const vectorScopes = [...new Set([...readScopes, ...graph.effectiveReadScopes])];
    const values: unknown[] = [model.projection, readScopes, configuration.type];
    const bind = (value: unknown) => { values.push(value); return '$' + values.length; };
    const tables = scopedViewTables(this.db, model, scenarioOwner ?? graph.scenarioOwner, readScopes, values, [configuration.type]);
    const rowSql = access.rowSql(model, configuration.type, values, 'o.properties');
    const cellSql = access.cellSql(model, configuration.type, rootProp!, values, 'o.properties');
    const propPath = bind([rootProp!, ...nestedProps]);
    const propExpr = `(o.properties#>${propPath}::text[])`;
    const extraClauses: string[] = [];
    if (configuration.type === documentChunkType) {
      for (const field of ['documentId', 'index', 'startOffset', 'endOffset'] as const) {
        extraClauses.push(access.cellSql(model, documentChunkType, field, values, 'o.properties'));
      }
      extraClauses.push(
        `jsonb_typeof(o.properties->'documentId')='string'`,
        `jsonb_typeof(o.properties->'index')='number'`,
        `jsonb_typeof(o.properties->'startOffset')='number'`,
        `jsonb_typeof(o.properties->'endOffset')='number'`,
      );
    }
    const basePrefix = tables.prefix ? `${tables.prefix.trimEnd()}, ` : 'WITH ';
    const visibleCte = `${basePrefix}visible_objects AS (
      SELECT DISTINCT ON (o.type COLLATE "C", o.id COLLATE "C")
        o.projection, o.owner, o.type, o.id, o.revision, o.properties
      FROM ${tables.objects} o
      WHERE o.projection=$1 AND o.owner=ANY($2::text[]) AND o.type=$3
        AND ${rowSql} AND ${cellSql}
        AND jsonb_typeof(${propExpr})='string'
        ${extraClauses.length ? 'AND ' + extraClauses.join(' AND ') : ''}
      ORDER BY o.type COLLATE "C", o.id COLLATE "C", array_position($2::text[], o.owner)
    ) `;
    const visibleValues = [...values];
    const textDigestExpr = `encode(sha256(convert_to(to_json((${propExpr}#>>'{}'))::text,'UTF8')),'hex')`;
    const ontologyParam = bind(model.document.id);
    const releaseParam = bind(model.release);
    const nameParam = bind(configuration.name);
    const bindingParam = bind(configuration.binding);
    const dimsParam = bind(configuration.dimensions);
    const vectorScopesParam = bind(vectorScopes);
    const revisionMatch = model.scenario ? '' : 'AND v.revision=o.revision';
    const fromWhere = `FROM visible_objects o
      JOIN LATERAL (
        SELECT v.vector, v.owner AS vector_owner
        FROM ${this.db.schema}.semantic_vectors v
        WHERE v.ontology=${ontologyParam} AND v.release=${releaseParam} AND v.name=${nameParam}
          AND v.owner=ANY(${vectorScopesParam}::text[]) AND v.type=o.type AND v.id=o.id
          ${revisionMatch}
          AND v.binding=${bindingParam} AND v.dimensions=${dimsParam}
          AND v.text_digest=${textDigestExpr}
        ORDER BY CASE WHEN v.owner=o.owner THEN 0 ELSE 1 END, array_position(${vectorScopesParam}::text[], v.owner)
        LIMIT 1
      ) v ON true`;
    const fromWherePgvector = `FROM visible_objects o
      JOIN LATERAL (
        SELECT v.pg_embedding, v.owner AS vector_owner
        FROM ${this.db.schema}.semantic_vectors v
        WHERE v.ontology=${ontologyParam} AND v.release=${releaseParam} AND v.name=${nameParam}
          AND v.owner=ANY(${vectorScopesParam}::text[]) AND v.type=o.type AND v.id=o.id
          ${revisionMatch}
          AND v.binding=${bindingParam} AND v.dimensions=${dimsParam}
          AND v.text_digest=${textDigestExpr}
        ORDER BY CASE WHEN v.owner=o.owner THEN 0 ELSE 1 END, array_position(${vectorScopesParam}::text[], v.owner)
        LIMIT 1
      ) v ON true`;
    return { prefix: visibleCte, objectsTable: tables.objects, fromWhere, fromWherePgvector, textDigestExpr, values, visibleValues, bind, readScopes, vectorScopes };
  }
  private canPushFilterToKernel(model: PublishedOntology, type: string, filter?: Predicate): boolean {
    if (!filter) return true;
    const hasRegex = (p: Predicate): boolean => {
      if (p.op === 'all' || p.op === 'any') return p.predicates.some(hasRegex);
      if (p.op === 'not') return hasRegex(p.predicate);
      return p.op === 'regex';
    };
    if (hasRegex(filter)) return false;
    const defs = model.object(type).properties;
    for (const field of predicateFields(filter)) {
      const root = field.split('.')[0]!;
      if (!defs[root] || defs[root]!.derived) return false;
    }
    return true;
  }
  async search(access: Access, model: PublishedOntology, raw: unknown) {
    const input = semanticSearchSchema.parse(raw),
      configuration = await this.configuration(access, model, input.name);
    if (input.from && configuration.type !== documentChunkType) throw new Conflict('Search from an object requires a document chunk index');
    const query = await this.embed(access, model, configuration, input.text);
    let backend: Backend;
    let accelerator: 'kernel_simd' | undefined;
    let vectorCacheHit: boolean | undefined;
    let vectorIndexBackend: VectorIndexBackend;
    let items: { object: ObjectData; citation?: ReturnType<typeof chunkCitation>; score: number }[];
    const canPushWithFilter = this.canPushSql(model, configuration, input.from)
      && (!input.filter || this.canPushFilterToKernel(model, configuration.type, input.filter));
    if (canPushWithFilter) {
      const outcome = await this.db.withOwner(access.actorOwner, () => this.db.transaction(async (client) => {
        await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
        await access.refresh(client, [model.document.id]);
        const scenarioOwner = await checkSemanticScenario(this.db, model, access, client);
        const cap = await probePgvectorHnswCapability(this.db, client, {
          dimensions: configuration.dimensions,
          ontology: model.document.id,
          indexName: configuration.name,
          efSearch: this.hnswEfSearch,
        });
        const namespace = cap.namespace ?? undefined;
        const resolvedBackend: Backend = namespace ? 'pgvector' : 'jsonb';
        const graph = new Objects(this.db, model, access, client);
        const scope = this.buildSqlScope(access, model, configuration, graph, scenarioOwner);
        if (!scope) {
          return {
            backend: resolvedBackend,
            vectorIndexBackend: cap.vectorIndexBackend,
            items: [] as { object: ObjectData; citation?: ReturnType<typeof chunkCitation>; score: number }[],
            accelerator: undefined as 'kernel_simd' | undefined,
            vectorCacheHit: undefined as boolean | undefined,
          };
        }
        if (namespace && !input.filter) {
          if (cap.vectorIndexBackend === 'pgvector_hnsw') {
            await applyPgvectorHnswEfSearch(this.db, client, this.hnswEfSearch);
          }
          const queryParam = scope.bind(JSON.stringify(query));
          const limitParam = scope.bind(input.limit);
          const result = await this.db.readQuery<Record<string, unknown> & { score: number }>(
            `${scope.prefix}SELECT o.owner,o.type,o.id,o.revision,o.properties,
              1-(v.pg_embedding OPERATOR(${namespace}.<=>) ${queryParam}::${namespace}.vector) AS score
            ${scope.fromWherePgvector}
            ORDER BY v.pg_embedding OPERATOR(${namespace}.<=>) ${queryParam}::${namespace}.vector, o.type COLLATE "C", o.id COLLATE "C"
            LIMIT ${limitParam}`,
            scope.values, client,
          );
          const allowedRows = result.rows.filter(row =>
            access.rowAllowed(model, String(row.type), row.properties as Record<string, unknown>),
          );
          const hydrated = await graph.hydrateStoredRows(allowedRows);
          const mapped = hydrated.map((object, index) => {
            const citation = object.ref.type === documentChunkType ? chunkCitation(object) : undefined;
            return { object, ...(citation ? { citation } : {}), score: Number(allowedRows[index]!.score) };
          });
          return {
            backend: resolvedBackend,
            vectorIndexBackend: cap.vectorIndexBackend,
            items: mapped,
            accelerator: undefined as 'kernel_simd' | undefined,
            vectorCacheHit: undefined as boolean | undefined,
          };
        }
        let top: KeyedScore[] | undefined;
        let usedAccelerator: 'kernel_simd' | undefined;
        let usedCacheHit: boolean | undefined;
        const activeKernels = Objects.kernels();
        if (!namespace && activeKernels.mode !== 'off') {
          let kernel = undefined as Awaited<ReturnType<typeof activeKernels.registry.kernelFor>>;
          let kernelReady = false;
          try {
            kernel = await activeKernels.registry.kernelFor(this.db, model, true);
            kernelReady = Boolean(kernel && await kernel.supportsVector());
          } catch {
            kernelReady = false;
          }
          if (kernel && kernelReady) {
            let candidates: { owner: string; type: string; id: string; revision: number; textDigest: string }[];
            if (input.filter) {
              for (const field of predicateFields(input.filter)) {
                model.propertyPath(configuration.type, field);
                access.property(model, configuration.type, field.split('.')[0]!);
              }
              const candRows = await this.db.readQuery<{ owner: string; type: string; id: string; revision: string; properties: Record<string, unknown>; text_digest: string }>(
                `${scope.prefix}SELECT o.owner,o.type,o.id,o.revision::text AS revision,o.properties,${scope.textDigestExpr} AS text_digest FROM visible_objects o`,
                scope.visibleValues, client,
              );
              const emptyRegex = new Map<string, boolean>();
              candidates = [];
              for (const r of candRows.rows) {
                const ref = { type: r.type, id: r.id };
                const parsed = model.parseObject(ref, r.properties);
                const masked = graph.maskSnapshot(ref, parsed);
                if (!masked) continue;
                if (!matchesPredicate(input.filter, masked, emptyRegex)) continue;
                candidates.push({
                  owner: r.owner,
                  type: r.type,
                  id: r.id,
                  revision: Number(r.revision),
                  textDigest: r.text_digest,
                });
              }
            } else {
              // Lightweight metadata-only pre-filter query: ZERO JSONB vectors cross the PostgreSQL wire!
              const candRows = await this.db.readQuery<{ owner: string; type: string; id: string; revision: string; text_digest: string }>(
                `${scope.prefix}SELECT o.owner,o.type,o.id,o.revision::text AS revision,${scope.textDigestExpr} AS text_digest FROM visible_objects o`,
                scope.visibleValues, client,
              );
              candidates = candRows.rows.map(r => ({
                owner: r.owner,
                type: r.type,
                id: r.id,
                revision: Number(r.revision),
                textDigest: r.text_digest,
              }));
            }
            try {
              const kRes = await kernel.vectorSearch({
                ontology: model.document.id,
                release: model.release,
                name: configuration.name,
                binding: configuration.binding,
                dimensions: configuration.dimensions,
                scopes: scope.vectorScopes,
                query,
                limit: input.limit,
                scenario: Boolean(model.scenario),
                candidates,
              });
              if (kRes) {
                top = kRes.items.map(hit => ({
                  owner: hit.owner,
                  type: hit.type,
                  id: hit.id,
                  score: hit.score,
                }));
                usedAccelerator = 'kernel_simd';
                usedCacheHit = kRes.vectorCacheHit;
              }
            } catch {
              // Gracefully fall back to PostgreSQL JSONB scan if kernel RPC fails
            }
          }
        }
        if (!top) {
          if (input.filter) {
            return null;
          }
          const vectorRows = await this.db.readQuery<{ owner: string; type: string; id: string; vector: unknown }>(
            `${scope.prefix}SELECT o.owner,o.type,o.id,v.vector ${scope.fromWhere}`,
            scope.values, client,
          );
          const topHeap: KeyedScore[] = [];
          for (const { owner, type, id, vector } of vectorRows.rows) {
            const score = cosineScore(vector, query);
            if (topHeap.length < input.limit || score >= topHeap[0]!.score) {
              pushTopK(topHeap, input.limit, { owner, type, id, score }, compareKeyedScore);
            }
          }
          top = topHeap.sort(compareKeyedScore);
        }
        if (!top.length) {
          return {
            backend: resolvedBackend,
            vectorIndexBackend: cap.vectorIndexBackend,
            items: [],
            accelerator: usedAccelerator,
            vectorCacheHit: usedCacheHit,
          };
        }
        const hydrateValues: unknown[] = [
          model.projection, scope.readScopes,
          JSON.stringify(top.map((item, ordinal) => ({ owner: item.owner, type: item.type, id: item.id, ordinal }))),
        ];
        const hydrateTables = scopedViewTables(this.db, model, scenarioOwner ?? graph.scenarioOwner, scope.readScopes, hydrateValues, [configuration.type]);
        const hydrateRowSql = access.rowSql(model, configuration.type, hydrateValues, 'o.properties');
        const hydratedResult = await this.db.readQuery<Record<string, unknown> & { ordinal: number }>(
          `${hydrateTables.prefix}SELECT k.ordinal,o.owner,o.type,o.id,o.revision,o.properties
          FROM jsonb_to_recordset($3::jsonb) AS k(owner text,type text,id text,ordinal integer)
          JOIN ${hydrateTables.objects} o ON o.projection=$1 AND o.owner=k.owner AND o.owner=ANY($2::text[]) AND o.type=k.type AND o.id=k.id
          WHERE ${hydrateRowSql}
          ORDER BY k.ordinal`,
          hydrateValues, client,
        );
        const allowedRows = hydratedResult.rows.filter(row =>
          access.rowAllowed(model, String(row.type), row.properties as Record<string, unknown>),
        );
        const hydrated = await graph.hydrateStoredRows(allowedRows);
        const mapped = hydrated.map((object, index) => {
          const citation = object.ref.type === documentChunkType ? chunkCitation(object) : undefined;
          const ordinal = Number(allowedRows[index]!.ordinal);
          return { object, ...(citation ? { citation } : {}), score: top[ordinal]!.score };
        });
        return {
          backend: resolvedBackend,
          vectorIndexBackend: cap.vectorIndexBackend,
          items: mapped,
          accelerator: usedAccelerator,
          vectorCacheHit: usedCacheHit,
        };
      }));
      if (outcome) {
        backend = outcome.backend;
        vectorIndexBackend = outcome.vectorIndexBackend;
        items = outcome.items;
        accelerator = outcome.accelerator;
        vectorCacheHit = outcome.vectorCacheHit;
      } else {
        const fallback = await this.withCandidates(access, model, configuration, async snapshot =>
          (await this.rank(snapshot, query, input.limit)).map(({ ordinal, score }) => {
            const { object, citation } = snapshot.candidates[ordinal]!;
            return { object, ...(citation ? { citation } : {}), score };
          }), input.from, input.filter);
        backend = fallback.backend;
        vectorIndexBackend = fallback.vectorIndexBackend;
        items = fallback.value;
      }
    } else {
      const outcome = await this.withCandidates(access, model, configuration, async snapshot =>
        (await this.rank(snapshot, query, input.limit)).map(({ ordinal, score }) => {
          const { object, citation } = snapshot.candidates[ordinal]!;
          return { object, ...(citation ? { citation } : {}), score };
        }), input.from, input.filter);
      backend = outcome.backend;
      vectorIndexBackend = outcome.vectorIndexBackend;
      items = outcome.value;
    }
    if (!(await access.canReturn(access.dataRequirements())))
      throw new Conflict('Semantic result permissions changed');
    return {
      name: input.name,
      items,
      dimensions: configuration.dimensions,
      binding: configuration.binding,
      modelVersion: configuration.modelVersion,
      search: 'exact_cosine',
      backend,
      vectorIndexBackend,
      ...(accelerator ? { accelerator } : {}),
      ...(vectorCacheHit !== undefined ? { vectorCacheHit } : {}),
    };
  }
  async status(access: Access, model: PublishedOntology, name: string) {
    const configuration = await this.configuration(access, model, name);
    let backend: Backend;
    let vectorIndexBackend: VectorIndexBackend;
    let currentAuthorizedObjects: number;
    if (this.canPushSql(model, configuration)) {
      const outcome = await this.db.withOwner(access.actorOwner, () => this.db.transaction(async (client) => {
        await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
        await access.refresh(client, [model.document.id]);
        const scenarioOwner = await checkSemanticScenario(this.db, model, access, client);
        const cap = await probePgvectorHnswCapability(this.db, client, {
          dimensions: configuration.dimensions,
          ontology: model.document.id,
          indexName: configuration.name,
          efSearch: this.hnswEfSearch,
        });
        const namespace = cap.namespace ?? undefined;
        const resolvedBackend: Backend = namespace ? 'pgvector' : 'jsonb';
        const graph = new Objects(this.db, model, access, client);
        const scope = this.buildSqlScope(access, model, configuration, graph, scenarioOwner);
        if (!scope) return { backend: resolvedBackend, vectorIndexBackend: cap.vectorIndexBackend, count: 0 };
        const result = await this.db.readQuery(
          `${scope.prefix}SELECT count(*) AS count ${scope.fromWhere}`,
          scope.values, client,
        );
        return { backend: resolvedBackend, vectorIndexBackend: cap.vectorIndexBackend, count: Number(result.rows[0]?.count ?? 0) };
      }));
      backend = outcome.backend;
      vectorIndexBackend = outcome.vectorIndexBackend;
      currentAuthorizedObjects = outcome.count;
    } else {
      const outcome = await this.withCandidates(access, model, configuration,
        async ({ candidates, client, match, values }) => candidates.length
          ? Number((await this.db.query(`SELECT count(*) AS count ${match}`, values, client)).rows[0]?.count ?? 0)
          : 0);
      backend = outcome.backend;
      vectorIndexBackend = outcome.vectorIndexBackend;
      currentAuthorizedObjects = outcome.value;
    }
    if (!(await access.canReturn(access.dataRequirements())))
      throw new Conflict('Semantic status permissions changed');
    return { ...configuration, currentAuthorizedObjects, search: 'exact_cosine', backend, vectorIndexBackend };
  }
}
