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
import type { PublishedOntology } from './metadata.js';
import { Functions } from './functions.js';
import { Objects, querySchema } from './objects.js';
import { checkScenario, viewTables } from './scenario-store.js';
import { scenarioMetadataType } from './scenario-metadata.js';
import { pgvectorNamespace } from './semantic-pgvector.js';
import { semanticIndexBinding, semanticIndexName as indexName } from './semantic-publication.js';
import { nestedValue, propertyPathSchema } from './query-filter.js';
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
  /** Default bounded concurrency for embedding calls during batch indexing (clamped to 1..16, default: 6). */
  embedConcurrency?: number;
}
export interface SemanticIndexOptions {
  /** Override bounded embedding concurrency for this indexing batch (clamped to 1..16). */
  concurrency?: number;
  /** Optional external abort signal for cancelling in-flight embeddings and writes. */
  signal?: AbortSignal;
}
const DEFAULT_EMBED_CONCURRENCY = 6;
const MAX_EMBED_CONCURRENCY = 16;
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
type KeyedScore = { type: string; id: string; score: number };
const compareKeyedScore = (a: KeyedScore, b: KeyedScore) =>
  b.score - a.score || (a.type < b.type ? -1 : a.type > b.type ? 1 : a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
export class SemanticSearch {
  private readonly defaultEmbedConcurrency: number;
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
  ): Promise<ObjectData[]> {
    const enforceEgress = (classification: Parameters<typeof isProtected>[0]) => {
      if (checkEgress && isProtected(classification) && configuration.embeddingFunction !== 'embedTextLocal')
        throw new Conflict('Protected embedding input requires the local embedding Function');
    };
    if (configuration.type === scenarioMetadataType || processLogTarget(model, configuration.type)) {
      const objects: ObjectData[] = [];
      for (const ref of refs) {
        if (checkEgress) {
          const scoped = await access.measureEgress(() => graph.readStored(ref));
          enforceEgress(scoped.classification);
          objects.push(scoped.result);
        } else {
          objects.push(await graph.readStored(ref));
        }
      }
      return objects;
    }
    const ids = refs.map(ref => ref.id);
    if (this.db.objectScoped(graph.client)) {
      await this.db.lockObjects(
        graph.client,
        refs.map(ref => this.db.lockKey('object', model.projection, access.principal.owner, ref.type, ref.id)),
        'shared',
      );
    }
    if (configuration.type === documentChunkType) {
      const loadChunks = async () => {
        access.read(model, documentChunkType);
        const values: unknown[] = [access.principal.owner, documentChunkType, ids, model.projection];
        const policy = access.rowSql(model, documentChunkType, values, 'o.properties');
        const runQuery = () => this.db.readQuery<Record<string, unknown>>(
          `SELECT type,id,revision,properties FROM ${this.db.schema}.objects o
           WHERE owner=$1 AND type=$2 AND id=ANY($3::text[]) AND projection=$4 AND ${policy}`,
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
        return graph.hydrateStoredRows(orderedRows);
      };
      if (!checkEgress) return loadChunks();
      const scoped = await access.measureEgress(loadChunks);
      enforceEgress(scoped.classification);
      return scoped.result;
    }
    access.read(model, configuration.type);
    const runQuery = () => this.db.readQuery<Record<string, unknown>>(
      `SELECT type,id,revision,properties FROM ${this.db.schema}.objects
       WHERE owner=$1 AND type=$2 AND id=ANY($3::text[]) AND projection=$4`,
      [access.principal.owner, configuration.type, ids, model.projection],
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
    if (!checkEgress) return graph.hydrateStoredRows(orderedRows);
    const objects: ObjectData[] = [];
    for (const row of orderedRows) {
      const scoped = await access.measureEgress(async () => (await graph.hydrateStoredRows([row]))[0]!);
      enforceEgress(scoped.classification);
      objects.push(scoped.result);
    }
    return objects;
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
    // Stage 1: batch read + per-object egress classification and text validation.
    const graph = new Objects(this.db, model, access);
    const objects = await this.readIndexObjects(graph, access, model, configuration, refs, true);
    const prepared = objects.map((object, index) => {
      const text = nestedValue(object.properties, configuration.property);
      if (typeof text !== 'string' || !text.length || text.length > 32000)
        throw new Conflict('Embedding input must be an authorized string of 1 to 32000 characters');
      return { ref: refs[index]!, revision: object.revision, text, textDigest: digest(text) };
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
          vectors[index] = await this.embed(access, model, configuration, prepared[index]!.text, sharedSignal);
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
      await currentGraph.lockWrites();
      const currentObjects = await this.readIndexObjects(currentGraph, access, model, configuration, refs, true);
      for (let i = 0; i < prepared.length; i++) {
        const item = prepared[i]!;
        const current = currentObjects[i]!;
        const currentText = nestedValue(current.properties, configuration.property);
        if (
          current.revision !== item.revision ||
          typeof currentText !== 'string' ||
          digest(currentText) !== item.textDigest
        )
          throw new Conflict('Object changed while its embedding was generated; retry indexing');
      }
      if (!(await this.db.withObjectAccess(() => access.canReturn(access.dataRequirements(), client))))
        throw new Conflict('Embedding input permissions changed');
      const payload = prepared.map((item, i) => ({
        type: item.ref.type,
        id: item.ref.id,
        revision: currentObjects[i]!.revision,
        text_digest: item.textDigest,
        vector: vectors[i]!,
      }));
      await this.db.query(
        `INSERT INTO ${this.db.schema}.semantic_vectors(ontology,release,name,owner,type,id,revision,text_digest,binding,dimensions,vector)
        SELECT $1,$2,$3,$4,r.type,r.id,r.revision,r.text_digest,$5,$6,r.vector
        FROM jsonb_to_recordset($7::jsonb) AS r(type text,id text,revision bigint,text_digest text,vector jsonb)
        ON CONFLICT(ontology,release,name,owner,type,id)
        DO UPDATE SET revision=excluded.revision,text_digest=excluded.text_digest,binding=excluded.binding,dimensions=excluded.dimensions,vector=excluded.vector,indexed_at=now()`,
        [
          model.document.id,
          model.release,
          input.name,
          access.principal.owner,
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
    const removeVector = async (client?: Sql) => {
      const result = await this.db.query(
        `DELETE FROM ${this.db.schema}.semantic_vectors
         WHERE ontology=$1 AND release=$2 AND name=$3 AND owner=$4 AND type=$5 AND id=$6`,
        [model.document.id, model.release, configuration.name, access.principal.owner, ref.type, ref.id],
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
    } catch (error) {
      if (error instanceof NotFound || error instanceof PermissionDenied) return removeVector();
      throw error;
    }
    if (protectedInput && configuration.embeddingFunction !== 'embedTextLocal') return removeVector();
    const text = nestedValue(object.properties, configuration.property);
    if (typeof text !== 'string' || !text.length || text.length > 32000) return removeVector();
    const textDigest = digest(text);
    const existing = (
      await this.db.query<{ revision: string; text_digest: string }>(
        `SELECT revision::text, text_digest FROM ${this.db.schema}.semantic_vectors
         WHERE ontology=$1 AND release=$2 AND name=$3 AND owner=$4 AND type=$5 AND id=$6 AND binding=$7 AND dimensions=$8`,
        [model.document.id, model.release, configuration.name, access.principal.owner, ref.type, ref.id, configuration.binding, configuration.dimensions],
      )
    ).rows[0];
    if (existing && Number(existing.revision) === object.revision && existing.text_digest === textDigest) return 'unchanged';
    if (existing && existing.text_digest === textDigest) {
      return this.db.objectScopedTransaction(async (client) => {
        const currentGraph = new Objects(this.db, model, access, client);
        await currentGraph.lockWrites();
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
          [model.document.id, model.release, configuration.name, access.principal.owner, ref.type, ref.id, current.revision, textDigest],
          client,
        );
        return 'unchanged' as const;
      }, 'semantic.index');
    }
    const vector = await this.embed(access, model, configuration, text);
    return this.db.objectScopedTransaction(async (client) => {
      const currentGraph = new Objects(this.db, model, access, client);
      await currentGraph.lockWrites();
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
          access.principal.owner,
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
    read: (snapshot: CandidateSnapshot) => Promise<T>, from?: DocumentScope) {
    return this.db.transaction(async (client) => {
      await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
      await access.refresh(client);
      const graph = new Objects(this.db, model, access, client), candidates: Candidate[] = [];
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
      if (from) accept(await this.documentChunks(graph, from));
      else {
        let cursor: string | undefined;
        do {
          const page = await graph.queryStored({ type: configuration.type, limit: 100, cursor });
          accept(page.items);
          cursor = page.cursor;
        } while (cursor);
      }
      // Stable identity order breaks equal scores the same way in each backend.
      candidates.sort((a, b) => a.tie < b.tie ? -1 : a.tie > b.tie ? 1 : 0);
      const values = [
        model.document.id, model.release, configuration.name, access.principal.owner, configuration.binding, configuration.dimensions,
        JSON.stringify(candidates.map(({ object, textDigest }, ordinal) =>
          ({ ...object.ref, revision: object.revision, text_digest: textDigest, ordinal }))),
      ];
      const match = `FROM ${this.db.schema}.semantic_vectors v
        JOIN jsonb_to_recordset($7::jsonb) AS accepted(type text,id text,revision bigint,text_digest text,ordinal integer)
          ON (v.type,v.id,v.revision,v.text_digest)=(accepted.type,accepted.id,accepted.revision,accepted.text_digest)
        WHERE v.ontology=$1 AND v.release=$2 AND v.name=$3 AND v.owner=$4 AND v.binding=$5 AND v.dimensions=$6`;
      const namespace = await pgvectorNamespace(this.db, client);
      const backend: Backend = namespace ? 'pgvector' : 'jsonb';
      return { backend, value: await read({ candidates, client, namespace, match, values }) };
    });
  }
  private async rank(snapshot: CandidateSnapshot, query: number[], limit: number): Promise<ScoredCandidate[]> {
    if (!snapshot.candidates.length) return [];
    const { namespace, values, match, client } = snapshot;
    if (namespace) {
      // Materialize the ACL- and freshness-matched vectors before scoring. The planner cannot use an
      // approximate vector index in place of the exact authorized ranking, even if one was added separately.
      const result = await this.db.query<ScoredCandidate>(`WITH eligible AS MATERIALIZED (
        SELECT accepted.ordinal,v.pg_embedding ${match}
      ), scored AS (
        SELECT ordinal, pg_embedding OPERATOR(${namespace}.<=>) $8::${namespace}.vector AS distance FROM eligible
      )
      SELECT ordinal,1-distance AS score FROM scored ORDER BY distance,ordinal LIMIT $9`,
      [...values, JSON.stringify(query), limit], client);
      return result.rows;
    }
    const result = await this.db.query<{ ordinal: number; vector: unknown }>(
      `SELECT accepted.ordinal,v.vector ${match}`, values, client);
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
  private buildSqlScope(access: Access, model: PublishedOntology, configuration: Configuration) {
    access.read(model, configuration.type);
    const [rootProp, ...nestedProps] = configuration.property.split('.');
    if (!access.canRead(model, configuration.type)) return null;
    const values: unknown[] = [
      model.projection, access.principal.owner, model.document.id, model.release,
      configuration.name, configuration.type, configuration.binding, configuration.dimensions,
    ];
    const bind = (value: unknown) => { values.push(value); return '$' + values.length; };
    const tables = viewTables(this.db, model, access.principal.owner, values, [configuration.type]);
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
    const fromWhere = `FROM ${this.db.schema}.semantic_vectors v
      JOIN ${tables.objects} o
        ON o.projection=$1 AND o.owner=$2 AND o.type=v.type AND o.id=v.id AND o.revision=v.revision
      WHERE v.ontology=$3 AND v.release=$4 AND v.name=$5 AND v.owner=$2
        AND v.type=$6 AND v.binding=$7 AND v.dimensions=$8
        AND ${rowSql} AND ${cellSql}
        AND jsonb_typeof(${propExpr})='string'
        AND v.text_digest=encode(sha256(convert_to(to_json((${propExpr}#>>'{}'))::text,'UTF8')),'hex')
        ${extraClauses.length ? 'AND ' + extraClauses.join(' AND ') : ''}`;
    return { prefix: tables.prefix, objectsTable: tables.objects, fromWhere, values, bind };
  }
  async search(access: Access, model: PublishedOntology, raw: unknown) {
    const input = semanticSearchSchema.parse(raw),
      configuration = await this.configuration(access, model, input.name);
    if (input.from && configuration.type !== documentChunkType) throw new Conflict('Search from an object requires a document chunk index');
    const query = await this.embed(access, model, configuration, input.text);
    let backend: Backend;
    let items: { object: ObjectData; citation?: ReturnType<typeof chunkCitation>; score: number }[];
    if (this.canPushSql(model, configuration, input.from)) {
      const outcome = await this.db.transaction(async (client) => {
        await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
        await access.refresh(client, [model.document.id]);
        await checkScenario(this.db, model, access.principal.owner, client);
        const namespace = await pgvectorNamespace(this.db, client);
        const resolvedBackend: Backend = namespace ? 'pgvector' : 'jsonb';
        const scope = this.buildSqlScope(access, model, configuration);
        if (!scope) return { backend: resolvedBackend, items: [] };
        const graph = new Objects(this.db, model, access, client);
        if (namespace) {
          const queryParam = scope.bind(JSON.stringify(query));
          const limitParam = scope.bind(input.limit);
          const result = await this.db.readQuery<Record<string, unknown> & { score: number }>(
            `${scope.prefix}SELECT o.type,o.id,o.revision,o.properties,
              1-(v.pg_embedding OPERATOR(${namespace}.<=>) ${queryParam}::${namespace}.vector) AS score
            ${scope.fromWhere}
            ORDER BY v.pg_embedding OPERATOR(${namespace}.<=>) ${queryParam}::${namespace}.vector, o.type COLLATE "C", o.id COLLATE "C"
            LIMIT ${limitParam}`,
            scope.values, client,
          );
          const hydrated = await graph.hydrateStoredRows(result.rows);
          const mapped = hydrated.map((object, index) => {
            const citation = object.ref.type === documentChunkType ? chunkCitation(object) : undefined;
            return { object, ...(citation ? { citation } : {}), score: Number(result.rows[index]!.score) };
          });
          return { backend: resolvedBackend, items: mapped };
        }
        const vectorRows = await this.db.readQuery<{ type: string; id: string; vector: unknown }>(
          `${scope.prefix}SELECT v.type,v.id,v.vector ${scope.fromWhere}`,
          scope.values, client,
        );
        const topHeap: KeyedScore[] = [];
        for (const { type, id, vector } of vectorRows.rows) {
          const score = cosineScore(vector, query);
          if (topHeap.length < input.limit || score >= topHeap[0]!.score) {
            pushTopK(topHeap, input.limit, { type, id, score }, compareKeyedScore);
          }
        }
        const top = topHeap.sort(compareKeyedScore);
        if (!top.length) return { backend: resolvedBackend, items: [] };
        const hydrateValues: unknown[] = [
          model.projection, access.principal.owner,
          JSON.stringify(top.map((item, ordinal) => ({ type: item.type, id: item.id, ordinal }))),
        ];
        const hydrateTables = viewTables(this.db, model, access.principal.owner, hydrateValues, [configuration.type]);
        const hydratedResult = await this.db.readQuery<Record<string, unknown> & { ordinal: number }>(
          `${hydrateTables.prefix}SELECT k.ordinal,o.type,o.id,o.revision,o.properties
          FROM jsonb_to_recordset($3::jsonb) AS k(type text,id text,ordinal integer)
          JOIN ${hydrateTables.objects} o ON o.projection=$1 AND o.owner=$2 AND o.type=k.type AND o.id=k.id
          ORDER BY k.ordinal`,
          hydrateValues, client,
        );
        const hydrated = await graph.hydrateStoredRows(hydratedResult.rows);
        const mapped = hydrated.map((object, index) => {
          const citation = object.ref.type === documentChunkType ? chunkCitation(object) : undefined;
          const ordinal = Number(hydratedResult.rows[index]!.ordinal);
          return { object, ...(citation ? { citation } : {}), score: top[ordinal]!.score };
        });
        return { backend: resolvedBackend, items: mapped };
      });
      backend = outcome.backend;
      items = outcome.items;
    } else {
      const outcome = await this.withCandidates(access, model, configuration, async snapshot =>
        (await this.rank(snapshot, query, input.limit)).map(({ ordinal, score }) => {
          const { object, citation } = snapshot.candidates[ordinal]!;
          return { object, ...(citation ? { citation } : {}), score };
        }), input.from);
      backend = outcome.backend;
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
    };
  }
  async status(access: Access, model: PublishedOntology, name: string) {
    const configuration = await this.configuration(access, model, name);
    let backend: Backend;
    let currentAuthorizedObjects: number;
    if (this.canPushSql(model, configuration)) {
      const outcome = await this.db.transaction(async (client) => {
        await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
        await access.refresh(client, [model.document.id]);
        await checkScenario(this.db, model, access.principal.owner, client);
        const namespace = await pgvectorNamespace(this.db, client);
        const resolvedBackend: Backend = namespace ? 'pgvector' : 'jsonb';
        const scope = this.buildSqlScope(access, model, configuration);
        if (!scope) return { backend: resolvedBackend, count: 0 };
        const result = await this.db.readQuery(
          `${scope.prefix}SELECT count(*) AS count ${scope.fromWhere}`,
          scope.values, client,
        );
        return { backend: resolvedBackend, count: Number(result.rows[0]?.count ?? 0) };
      });
      backend = outcome.backend;
      currentAuthorizedObjects = outcome.count;
    } else {
      const outcome = await this.withCandidates(access, model, configuration,
        async ({ candidates, client, match, values }) => candidates.length
          ? Number((await this.db.query(`SELECT count(*) AS count ${match}`, values, client)).rows[0]?.count ?? 0)
          : 0);
      backend = outcome.backend;
      currentAuthorizedObjects = outcome.value;
    }
    if (!(await access.canReturn(access.dataRequirements())))
      throw new Conflict('Semantic status permissions changed');
    return { ...configuration, currentAuthorizedObjects, search: 'exact_cosine', backend };
  }
}
