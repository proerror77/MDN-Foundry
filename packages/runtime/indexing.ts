import { createHash, randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { z } from 'zod';
import { Conflict, InvalidInput, NotFound, digest } from '../core/identity.js';
import { foundryEnv } from '../core/env-compat.js';
import { profileDatabase, profileSummary, type DatabaseProfile } from '../core/database-profile.js';
import { Access, type Permission } from './access.js';
import type { Database, Sql } from './database.js';
import { Metadata, type PublishedOntology } from './metadata.js';
import { Objects, upsertOnUnchangedSchema, type UpsertObjectInput } from './objects.js';
import type { ConcurrentIndexSpec } from './online-migration.js';
import { QuarantineService, classifyQuarantineError } from './quarantine.js';
import { computeUniqueKeyEntry, resolveSelectedUniqueKeys } from './unique-keys.js';

export const INDEX_PARTITION_LEASES_TABLE = 'index_partition_leases' as const;

export const INDEX_PARTITION_INDEXES: readonly ConcurrentIndexSpec[] = [
  {
    name: 'index_transactions_partition_queue',
    table: 'index_transactions',
    definition: `(state, partition_hash, submitted_at) WHERE state IN ('pending', 'canceled')`,
  },
];

export function indexPartitionLeasesTableDdl(schema: string): string {
  return `
    CREATE TABLE IF NOT EXISTS ${schema}.index_partition_leases (
      partition_count integer NOT NULL CHECK (partition_count >= 1 AND partition_count <= 256),
      partition_id integer NOT NULL CHECK (partition_id >= 0 AND partition_id < partition_count),
      holder_id text NOT NULL,
      fence_token bigint NOT NULL DEFAULT 1,
      lease_until timestamptz NOT NULL,
      updated_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (partition_count, partition_id)
    );
  `;
}

export const indexingStreamInputSchema = z.strictObject({
  source: z.string().min(1).max(80), stream: z.string().min(1).max(128),
  mode: z.enum(['batch','stream']).default('stream'), observedAt: z.iso.datetime({offset:true}),
  rows: z.array(z.record(z.string(),z.unknown())).max(1000),
  deleted: z.array(z.string().min(1).max(200)).max(1000).default([]),
  onRowError: z.enum(['fail', 'quarantine']).optional(),
  upsertByUniqueKey: z.boolean().optional(),
  uniqueKeyName: z.string().min(1).max(80).optional(),
  uniqueKeyFields: z.array(z.string().min(1).max(80)).min(1).max(16).optional(),
  onUnchanged: upsertOnUnchangedSchema.optional(),
});
export const indexingInputSchema = indexingStreamInputSchema.extend({
  offset: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
  mode: z.enum(['batch','stream']),
});
// Only Pipelines may enqueue a reference to the transformed rows staged in its build transaction.
const replacementSchema = z.strictObject({ buildId: z.uuid(), fingerprint: z.string().regex(/^[a-f0-9]{64}$/) });
const storedInputSchema = indexingInputSchema.extend({ replacement: replacementSchema.optional() });
type StoredInput = z.output<typeof storedInputSchema>;

export type IndexingInput = z.input<typeof indexingInputSchema>;
export type IndexingStreamInput = z.input<typeof indexingStreamInputSchema>;

export interface PartitionWorkerOptions {
  partitionCount?: number;
  partitionId?: number;
  holderId?: string;
  leaseMs?: number;
  quarantineInvalidRows?: boolean;
}

export interface IndexingRunOptions {
  partitionCount?: number;
  partitionId?: number;
  workerConcurrency?: number;
  holderIdPrefix?: string;
  leaseMs?: number;
  quarantineInvalidRows?: boolean;
}

export interface PartitionLeaseRecord {
  partitionCount: number;
  partitionId: number;
  holderId: string;
  fenceToken: number;
  leaseUntil: Date;
  updatedAt: Date;
}

/**
 * Deterministic 31-bit non-negative partition hash for `(owner, objectType, objectId)`.
 * Identical across processes, Node versions, and rebalances so the same object ALWAYS maps to the same hash.
 */
export function computePartitionHash(owner: string, objectType: string, objectId: string): number {
  const hash = createHash('sha256')
    .update(`${owner}\0${objectType}\0${objectId}`)
    .digest();
  return hash.readUInt32BE(0) & 0x7fffffff;
}

/**
 * Deterministic partition assignment `hash(owner, objectType, objectId) % partitionCount`.
 */
export function computeIndexPartition(
  owner: string,
  objectType: string,
  objectId: string,
  partitionCount: number,
): number {
  if (!Number.isInteger(partitionCount) || partitionCount < 1 || partitionCount > 256) {
    throw new InvalidInput('partitionCount must be an integer between 1 and 256');
  }
  return computePartitionHash(owner, objectType, objectId) % partitionCount;
}

function configuredIndexerPartitionCount(explicit?: number): number {
  const envVal = foundryEnv('INDEXER_PARTITIONS');
  const raw = explicit ?? (envVal ? Number.parseInt(envVal, 10) : 1);
  if (!Number.isFinite(raw) || raw < 1) return 1;
  return Math.min(256, Math.floor(raw));
}

function configuredIndexerPartitionId(explicit?: number): number | undefined {
  if (explicit !== undefined) return explicit;
  const envVal = foundryEnv('INDEXER_PARTITION_ID');
  if (!envVal) return undefined;
  const parsed = Number.parseInt(envVal, 10);
  return Number.isInteger(parsed) && parsed >= 0 ? parsed : undefined;
}

function configuredIndexerConcurrency(explicit: number | undefined, partitionCount: number): number {
  const envVal = foundryEnv('INDEXER_CONCURRENCY');
  const raw = explicit ?? (envVal ? Number.parseInt(envVal, 10) : partitionCount);
  if (!Number.isFinite(raw) || raw < 1) return 1;
  return Math.min(32, Math.max(1, Math.floor(raw)));
}

export async function initializeIndexing(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.index_streams (
    owner text NOT NULL, ontology text NOT NULL, source text NOT NULL, stream text NOT NULL,
    applied_offset bigint NOT NULL DEFAULT 0, updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(owner,ontology,source,stream));
    ALTER TABLE ${db.schema}.index_streams ADD COLUMN IF NOT EXISTS replacement_at timestamptz;
    ALTER TABLE ${db.schema}.index_streams ADD COLUMN IF NOT EXISTS replacement_digest text;
    CREATE TABLE IF NOT EXISTS ${db.schema}.index_transactions (
      id uuid PRIMARY KEY, owner text NOT NULL, ontology text NOT NULL, release text NOT NULL REFERENCES ${db.schema}.releases(digest),
      source text NOT NULL, stream text NOT NULL, offset_value bigint NOT NULL, mode text NOT NULL,
      digest text NOT NULL, input jsonb NOT NULL, scopes jsonb NOT NULL,
      state text NOT NULL DEFAULT 'pending' CHECK(state IN('pending','applied','failed','canceled')),
      attempts integer NOT NULL DEFAULT 0, error text, submitted_at timestamptz NOT NULL DEFAULT now(), applied_at timestamptz,
      UNIQUE(owner,ontology,source,stream,offset_value));
    ALTER TABLE ${db.schema}.index_transactions DROP CONSTRAINT IF EXISTS index_transactions_state_check;
    ALTER TABLE ${db.schema}.index_transactions ADD CONSTRAINT index_transactions_state_check CHECK(state IN('pending','applied','failed','canceled'));
    ALTER TABLE ${db.schema}.index_transactions ADD COLUMN IF NOT EXISTS actor_owner text;
    ALTER TABLE ${db.schema}.index_transactions ADD COLUMN IF NOT EXISTS applied_to_projection boolean;
    ALTER TABLE ${db.schema}.index_transactions ADD COLUMN IF NOT EXISTS retry_at timestamptz;
    ALTER TABLE ${db.schema}.index_transactions ADD COLUMN IF NOT EXISTS partition_key text;
    ALTER TABLE ${db.schema}.index_transactions ADD COLUMN IF NOT EXISTS partition_hash integer;
    CREATE INDEX IF NOT EXISTS index_transactions_queue ON ${db.schema}.index_transactions(state,submitted_at);
    CREATE INDEX IF NOT EXISTS index_transactions_partition_queue
      ON ${db.schema}.index_transactions(state, partition_hash, submitted_at)
      WHERE state IN ('pending', 'canceled');
    ${indexPartitionLeasesTableDdl(db.schema)}`);
}

function authorize(access: Access, model: PublishedOntology, name: string) {
  access.definition(model,'datasource',name);
  access.require(model.document.id,'ingest_source' as Permission,`${model.document.id}/datasource/${name}`);
  const source = model.sources.get(name);
  if (!source) throw new NotFound('Datasource mapping is unavailable');
  const provider = model.functions.get(source.function)?.source;
  if (provider) access.source(model,provider);
  return source;
}
export function resolveSourcePath(row: Record<string, unknown>, path: string): unknown {
  return path.split('.').reduce<unknown>((value, key) => {
    if (!value || typeof value !== 'object') return undefined;
    if (key === '__proto__' || key === 'constructor' || key === 'prototype') return undefined;
    return Object.hasOwn(value, key) ? Reflect.get(value, key) : undefined;
  }, row);
}

function extractMappedProperties(
  source: NonNullable<ReturnType<PublishedOntology['sources']['get']>>,
  row: Record<string, unknown>,
): Record<string, unknown> {
  return Object.fromEntries(
    Object.entries(source.properties).map(([field, path]) => [field, resolveSourcePath(row, path)]),
  );
}

function mapRows(model: PublishedOntology, input: z.output<typeof indexingInputSchema>) {
  const source = model.sources.get(input.source);
  if (!source) throw new NotFound('Datasource mapping is unavailable');
  const type = model.object(source.objectType);
  const rows = input.rows.map(row => {
    const properties = extractMappedProperties(source, row);
    const rawId = properties[type.primaryKey];
    const id = typeof rawId === 'number' && Number.isSafeInteger(rawId) ? String(rawId) : rawId;
    if (typeof id !== 'string' || !id) throw new Conflict('Datasource row requires its declared primary key');
    const ref = {type:type.apiName,id};
    return {ref,properties:model.parseObject(ref,properties)};
  });
  const identifiers = [...rows.map(row=>row.ref.id),...input.deleted];
  if (new Set(identifiers).size !== identifiers.length) throw new Conflict('A source transaction must contain each object once');
  return [...rows,...input.deleted.map(id=>({ref:{type:type.apiName,id},properties:null}))];
}

function deriveRoutingKeyForRow(
  model: PublishedOntology,
  sourceName: string,
  row: Record<string, unknown>,
  options: { upsertByUniqueKey?: boolean; uniqueKeyName?: string; uniqueKeyFields?: readonly string[] } = {},
): { objectType: string; routingId: string } {
  const source = model.sources.get(sourceName);
  if (!source) throw new NotFound('Datasource mapping is unavailable');
  const type = model.object(source.objectType);
  const mapped = extractMappedProperties(source, row);
  const rawId = mapped[type.primaryKey];
  const id = typeof rawId === 'number' && Number.isSafeInteger(rawId) ? String(rawId) : rawId;
  if (typeof id === 'string' && id) {
    return { objectType: type.apiName, routingId: id };
  }
  if (options.upsertByUniqueKey || options.uniqueKeyName || options.uniqueKeyFields) {
    const keys = resolveSelectedUniqueKeys(model, type.apiName, {
      ...(options.uniqueKeyName ? { uniqueKeyName: options.uniqueKeyName } : {}),
      ...(options.uniqueKeyFields ? { uniqueKeyFields: options.uniqueKeyFields } : {}),
    });
    for (const key of keys) {
      const entry = computeUniqueKeyEntry(key, mapped);
      if (entry) {
        return { objectType: type.apiName, routingId: `uk:${entry.keyName}:${entry.keyDigest}` };
      }
    }
  }
  return { objectType: type.apiName, routingId: `raw:${digest(row)}` };
}

function deriveTransactionPartition(
  owner: string,
  model: PublishedOntology,
  input: Pick<z.output<typeof indexingInputSchema>, 'source' | 'stream' | 'rows' | 'deleted' | 'upsertByUniqueKey' | 'uniqueKeyName' | 'uniqueKeyFields'>,
): { partitionKey: string; partitionHash: number } {
  const source = model.sources.get(input.source);
  if (source && input.rows.length + input.deleted.length === 1) {
    if (input.rows.length === 1) {
      const { objectType, routingId } = deriveRoutingKeyForRow(model, input.source, input.rows[0]!, input);
      return {
        partitionKey: JSON.stringify([owner, objectType, routingId]),
        partitionHash: computePartitionHash(owner, objectType, routingId),
      };
    }
    const deletedId = input.deleted[0]!;
    return {
      partitionKey: JSON.stringify([owner, source.objectType, deletedId]),
      partitionHash: computePartitionHash(owner, source.objectType, deletedId),
    };
  }
  return {
    partitionKey: JSON.stringify([owner, model.document.id, input.source, input.stream]),
    partitionHash: computePartitionHash(owner, `${model.document.id}:${input.source}`, input.stream),
  };
}

export class Indexing {
  constructor(private readonly db: Database, private readonly metadata = new Metadata(db)) {}

  async acquirePartitionLease(
    partitionCount: number,
    partitionId: number,
    holderId: string,
    leaseMs = 15_000,
    client?: Sql,
  ): Promise<{ acquired: true; fenceToken: number; leaseUntil: Date } | { acquired: false }> {
    if (!Number.isInteger(partitionCount) || partitionCount < 1 || partitionCount > 256) {
      throw new InvalidInput('partitionCount must be an integer between 1 and 256');
    }
    if (!Number.isInteger(partitionId) || partitionId < 0 || partitionId >= partitionCount) {
      throw new InvalidInput(`partitionId must be in [0, ${partitionCount - 1}]`);
    }
    const clampedLeaseMs = Math.max(500, Math.min(300_000, Math.floor(leaseMs)));
    const { rows } = await this.db.query<{ fence_token: string; lease_until: Date }>(
      `INSERT INTO ${this.db.schema}.index_partition_leases(partition_count, partition_id, holder_id, fence_token, lease_until, updated_at)
       VALUES ($1, $2, $3, 1, now() + ($4::int * interval '1 millisecond'), now())
       ON CONFLICT (partition_count, partition_id) DO UPDATE
         SET holder_id = excluded.holder_id,
             fence_token = CASE
               WHEN ${this.db.schema}.index_partition_leases.holder_id = excluded.holder_id
                 THEN ${this.db.schema}.index_partition_leases.fence_token
               ELSE ${this.db.schema}.index_partition_leases.fence_token + 1
             END,
             lease_until = excluded.lease_until,
             updated_at = now()
         WHERE ${this.db.schema}.index_partition_leases.holder_id = excluded.holder_id
            OR ${this.db.schema}.index_partition_leases.lease_until <= now()
       RETURNING fence_token::text AS fence_token, lease_until`,
      [partitionCount, partitionId, holderId, clampedLeaseMs],
      client ?? this.db.pool,
    );
    if (!rows.length) return { acquired: false };
    return {
      acquired: true,
      fenceToken: Number(rows[0]!.fence_token),
      leaseUntil: rows[0]!.lease_until,
    };
  }

  async releasePartitionLease(
    partitionCount: number,
    partitionId: number,
    holderId: string,
    client?: Sql,
  ): Promise<boolean> {
    const res = await this.db.query(
      `DELETE FROM ${this.db.schema}.index_partition_leases
       WHERE partition_count = $1 AND partition_id = $2 AND holder_id = $3`,
      [partitionCount, partitionId, holderId],
      client ?? this.db.pool,
    );
    return (res.rowCount ?? 0) > 0;
  }

  async listPartitionLeases(client?: Sql): Promise<PartitionLeaseRecord[]> {
    const { rows } = await this.db.query<{
      partition_count: number;
      partition_id: number;
      holder_id: string;
      fence_token: string;
      lease_until: Date;
      updated_at: Date;
    }>(
      `SELECT partition_count, partition_id, holder_id, fence_token::text AS fence_token, lease_until, updated_at
       FROM ${this.db.schema}.index_partition_leases
       ORDER BY partition_count, partition_id`,
      [],
      client ?? this.db.pool,
    );
    return rows.map(r => ({
      partitionCount: Number(r.partition_count),
      partitionId: Number(r.partition_id),
      holderId: String(r.holder_id),
      fenceToken: Number(r.fence_token),
      leaseUntil: r.lease_until,
      updatedAt: r.updated_at,
    }));
  }

  async submit(access: Access, model: PublishedOntology, raw: unknown) {
    const input = indexingInputSchema.parse(raw);
    if (JSON.stringify(input).length > 2_000_000) throw new Conflict('Source transaction exceeds the payload limit');
    if (model.scenario) throw new Conflict('Indexing requires a live publication');
    await access.refresh(); authorize(access,model,input.source);
    const fingerprint = digest({input,release:model.release});
    const usesUpsertOrQuarantine = Boolean(input.upsertByUniqueKey || input.uniqueKeyName || input.uniqueKeyFields || input.onRowError === 'quarantine');
    const partition = deriveTransactionPartition(access.principal.owner, model, input);
    return this.db.transaction(async client => {
      await this.db.query('SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))',[this.db.lockKey('publication', model.document.id)],client);
      if ((await this.metadata.active(model.document.id,client)).release !== model.release) throw new Conflict('Indexing publication changed');
      const findPrevious = () => this.db.query(`SELECT id,digest,state,input,release FROM ${this.db.schema}.index_transactions WHERE owner=$1 AND ontology=$2 AND source=$3 AND stream=$4 AND offset_value=$5`,[access.principal.owner,model.document.id,input.source,input.stream,input.offset],client);
      let row = (await findPrevious()).rows[0];
      if (!row) {
        if (!usesUpsertOrQuarantine) mapRows(model,input);
        await this.db.query(`INSERT INTO ${this.db.schema}.index_streams(owner,ontology,source,stream) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`,[access.principal.owner,model.document.id,input.source,input.stream],client);
        await this.db.query(`SELECT applied_offset FROM ${this.db.schema}.index_streams WHERE owner=$1 AND ontology=$2 AND source=$3 AND stream=$4 FOR UPDATE`,[access.principal.owner,model.document.id,input.source,input.stream],client);
        await this.db.query(`INSERT INTO ${this.db.schema}.index_transactions(id,owner,actor_owner,ontology,release,source,stream,offset_value,mode,digest,input,scopes,partition_key,partition_hash)
          VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) ON CONFLICT(owner,ontology,source,stream,offset_value) DO NOTHING`,[randomUUID(),access.principal.owner,access.actorOwner,model.document.id,model.release,input.source,input.stream,input.offset,input.mode,fingerprint,input,JSON.stringify(access.principal.scopes),partition.partitionKey,partition.partitionHash],client);
        row = (await findPrevious()).rows[0]!;
      }
      // Producer identity is the immutable payload at this offset. Its original publication stays pinned across retries.
      if (digest(row.input) !== digest(input)) throw new Conflict('Source offset already contains another transaction');
      if (row.digest !== digest({input:row.input,release:row.release})) throw new Conflict('Stored source transaction differs from its fingerprint');
      await access.refresh(client);
      await this.db.query("SELECT pg_notify('eigos_indexing','ready')",[],client);
      return {id:String(row.id),state:String(row.state),offset:input.offset,provenance:'authenticated_producer'};
    });
  }
  /**
   * Allocates the next monotonic stream offset under an exclusive stream row lock and enqueues a standard
   * index_transactions record. Used by Inbound Listeners and Stream Proxy so pushed events flow through
   * the exact same Indexing -> Objects.ingestBatch -> change_commits pipeline with zero parallel write path.
   */
  async submitNext(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    options: { client?: Sql; provenance?: string; replacement?: z.output<typeof replacementSchema>; partitionHash?: number; partitionKey?: string } = {},
  ) {
    const base = indexingStreamInputSchema.parse(raw);
    if (JSON.stringify(base).length > 2_000_000) throw new Conflict('Source transaction exceeds the payload limit');
    if (model.scenario) throw new Conflict('Indexing requires a live publication');
    await access.refresh(options.client);
    authorize(access, model, base.source);
    const usesUpsertOrQuarantine = Boolean(base.upsertByUniqueKey || base.uniqueKeyName || base.uniqueKeyFields || base.onRowError === 'quarantine');
    const derived = options.partitionHash !== undefined
      ? { partitionKey: options.partitionKey ?? JSON.stringify([access.principal.owner, model.document.id, base.source, base.stream]), partitionHash: options.partitionHash }
      : deriveTransactionPartition(access.principal.owner, model, base);
    const run = async (client: Sql) => {
      await this.db.query('SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))', [this.db.lockKey('publication', model.document.id)], client);
      if ((await this.metadata.active(model.document.id, client)).release !== model.release) throw new Conflict('Indexing publication changed');
      await this.db.query(
        `INSERT INTO ${this.db.schema}.index_streams(owner,ontology,source,stream) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`,
        [access.principal.owner, model.document.id, base.source, base.stream],
        client,
      );
      const streamRow = (await this.db.query<{ applied_offset: string }>(
        `SELECT applied_offset::text FROM ${this.db.schema}.index_streams WHERE owner=$1 AND ontology=$2 AND source=$3 AND stream=$4 FOR UPDATE`,
        [access.principal.owner, model.document.id, base.source, base.stream],
        client,
      )).rows[0]!;
      const maxRow = (await this.db.query<{ max_offset: string | null }>(
        `SELECT max(offset_value)::text AS max_offset FROM ${this.db.schema}.index_transactions WHERE owner=$1 AND ontology=$2 AND source=$3 AND stream=$4`,
        [access.principal.owner, model.document.id, base.source, base.stream],
        client,
      )).rows[0];
      const highest = Math.max(Number(streamRow.applied_offset), Number(maxRow?.max_offset ?? 0));
      const offset = highest + 1;
      if (!Number.isSafeInteger(offset)) throw new Conflict('Stream offset exceeds safe integer range');
      const input: StoredInput = options.replacement
        ? { ...base, offset, replacement: replacementSchema.parse(options.replacement) } : { ...base, offset };
      if (!usesUpsertOrQuarantine) mapRows(model, input);
      const id = randomUUID();
      const fingerprint = digest({ input, release: model.release });
      await this.db.query(
        `INSERT INTO ${this.db.schema}.index_transactions(id,owner,actor_owner,ontology,release,source,stream,offset_value,mode,digest,input,scopes,partition_key,partition_hash)
          VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)`,
        [id, access.principal.owner, access.actorOwner, model.document.id, model.release, input.source, input.stream, offset, input.mode, fingerprint, input, JSON.stringify(access.principal.scopes), derived.partitionKey, derived.partitionHash],
        client,
      );
      await access.refresh(client);
      await this.db.query("SELECT pg_notify('eigos_indexing','ready')", [], client);
      return { id, state: 'pending', offset, provenance: options.provenance ?? 'stream_proxy' };
    };
    return options.client ? run(options.client) : this.db.transaction(run);
  }

  /**
   * Deterministically partitions a stream batch by `hash(owner, object_type, object_id) % partitionCount`
   * into per-partition ordered sub-streams (`${stream}#p${partitionId}`) inside a single atomic transaction.
   * Events for the SAME `(owner, object_type, object_id)` ALWAYS route to the exact same partition and execute
   * strictly in order, while distinct partitions are indexed concurrently with zero lock contention.
   */
  async submitPartitioned(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    options: { partitionCount: number; client?: Sql; provenance?: string },
  ) {
    const { partitionCount } = options;
    if (!Number.isInteger(partitionCount) || partitionCount < 1 || partitionCount > 256) {
      throw new InvalidInput('partitionCount must be an integer between 1 and 256');
    }
    const base = indexingStreamInputSchema.parse(raw);
    if (partitionCount === 1) {
      const submitted = await this.submitNext(access, model, base, {
        client: options.client,
        provenance: options.provenance,
      });
      return {
        partitionCount: 1,
        transactions: [{ ...submitted, partitionId: 0, stream: base.stream, rows: base.rows.length + base.deleted.length }],
      };
    }

    await access.refresh(options.client);
    const source = authorize(access, model, base.source);
    const owner = access.principal.owner;

    const buckets = new Map<number, {
      rows: Record<string, unknown>[];
      deleted: string[];
      representativeHash: number;
      representativeKey: string;
    }>();

    for (const row of base.rows) {
      const { objectType, routingId } = deriveRoutingKeyForRow(model, base.source, row, base);
      const hash = computePartitionHash(owner, objectType, routingId);
      const pid = hash % partitionCount;
      let bucket = buckets.get(pid);
      if (!bucket) {
        bucket = {
          rows: [],
          deleted: [],
          representativeHash: hash,
          representativeKey: JSON.stringify([owner, objectType, routingId]),
        };
        buckets.set(pid, bucket);
      }
      bucket.rows.push(row);
    }
    for (const delId of base.deleted) {
      const hash = computePartitionHash(owner, source.objectType, delId);
      const pid = hash % partitionCount;
      let bucket = buckets.get(pid);
      if (!bucket) {
        bucket = {
          rows: [],
          deleted: [],
          representativeHash: hash,
          representativeKey: JSON.stringify([owner, source.objectType, delId]),
        };
        buckets.set(pid, bucket);
      }
      bucket.deleted.push(delId);
    }

    const run = async (client: Sql) => {
      const transactions: Array<{
        id: string;
        state: string;
        offset: number;
        provenance: string;
        partitionId: number;
        stream: string;
        rows: number;
      }> = [];
      for (const pid of [...buckets.keys()].sort((a, b) => a - b)) {
        const bucket = buckets.get(pid)!;
        const partitionStream = `${base.stream}#p${pid}`;
        const submitted = await this.submitNext(
          access,
          model,
          {
            ...base,
            stream: partitionStream,
            rows: bucket.rows,
            deleted: bucket.deleted,
          },
          {
            client,
            provenance: options.provenance ?? 'partitioned_stream',
            partitionHash: bucket.representativeHash,
            partitionKey: bucket.representativeKey,
          },
        );
        transactions.push({
          ...submitted,
          partitionId: pid,
          stream: partitionStream,
          rows: bucket.rows.length + bucket.deleted.length,
        });
      }
      return { partitionCount, transactions };
    };
    return options.client ? run(options.client) : this.db.transaction(run);
  }

  async inspect(access: Access, model: PublishedOntology, id: string, includeStream = false) {
    z.uuid().parse(id); await access.refresh();
    // Keep ordinary receipt polling point-only. A diagnostic read uses one snapshot, even while
    // workers advance the cursor. Only the unacknowledged suffix contributes to age and depth.
    const fields = includeStream ? `,
      (s.applied_offset+1)::text AS next_offset, backlog.*,
      h.id AS head_id,h.state AS head_state,h.attempts AS head_attempts,h.retry_at,
      h.retry_at > statement_timestamp() AS waiting,
      h.release=$4 AND h.release=live.release AS current_release,
      CASE WHEN c.state='applied' AND c.applied_to_projection AND c.release=$4 AND c.release=live.release
        THEN c.input->>'observedAt' END AS projected_observation` : '';
    const joins = includeStream ? `
      LEFT JOIN ${this.db.schema}.ontology live ON live.id=t.ontology
      LEFT JOIN ${this.db.schema}.index_transactions h ON
        (h.owner,h.ontology,h.source,h.stream,h.offset_value)=(t.owner,t.ontology,t.source,t.stream,s.applied_offset+1)
      LEFT JOIN ${this.db.schema}.index_transactions c ON
        (c.owner,c.ontology,c.source,c.stream,c.offset_value)=(t.owner,t.ontology,t.source,t.stream,s.applied_offset)
      CROSS JOIN LATERAL (
        SELECT count(*) AS outstanding, max(q.offset_value)::text AS highest,
          floor(extract(epoch FROM statement_timestamp()-min(q.submitted_at))*1000) AS oldest_ms
        FROM ${this.db.schema}.index_transactions q
        WHERE (q.owner,q.ontology,q.source,q.stream)=(t.owner,t.ontology,t.source,t.stream)
          AND q.offset_value>s.applied_offset
      ) backlog` : '';
    const params = [access.principal.owner, model.document.id, id];
    if (includeStream) params.push(model.release);
    const row = (await this.db.query(`SELECT t.id,t.source,t.stream,t.offset_value::text AS offset,t.mode,t.state,t.attempts,t.error,t.submitted_at,t.applied_at,t.release,t.digest,s.applied_offset::text${fields}
      FROM ${this.db.schema}.index_transactions t JOIN ${this.db.schema}.index_streams s USING(owner,ontology,source,stream)
      ${joins}
      WHERE t.owner=$1 AND t.ontology=$2 AND t.id=$3`,params)).rows[0];
    if (!row) throw new NotFound('Index transaction is unavailable');
    authorize(access,model,row.source); await access.refresh();
    const streamStatus = includeStream ? {
      status: !row.head_id ? (row.highest == null ? 'idle' : 'gap')
        : row.head_state !== 'pending' ? row.head_state : row.waiting ? 'backoff' : 'ready',
      nextOffset: String(row.next_offset),
      highestSubmittedOffset: String(row.highest ?? row.applied_offset),
      outstanding: Number(row.outstanding),
      oldestOutstandingAgeMs: row.oldest_ms == null ? null : Math.max(0, Number(row.oldest_ms)),
      head: row.head_id ? {
        id: String(row.head_id), attempts: Number(row.head_attempts), retryAt: row.retry_at as Date | null,
        // Eligibility is advisory. retry() rechecks the pinned release, permissions and original input.
        retryEligible: row.head_state === 'failed' && row.current_release === true &&
          access.principal.scopes.includes('ontology:write') && access.canWriteScope(access.principal.owner),
      } : null,
      // Canceled offsets, superseded data and pre-proof receipts do not certify a projection.
      projectedAtCursor: row.projected_observation == null ? null : {
        offset: String(row.applied_offset), observedAt: String(row.projected_observation),
      },
    } : undefined;
    return { ...(streamStatus && { streamStatus }), id:String(row.id),source:String(row.source),stream:String(row.stream),offset:String(row.offset),mode:String(row.mode),state:String(row.state),attempts:Number(row.attempts),error:row.error as string|null,submittedAt:row.submitted_at as Date,appliedAt:row.applied_at as Date|null,release:String(row.release),digest:String(row.digest),applied_offset:String(row.applied_offset),provenance:'authenticated_producer'};
  }
  async retry(access: Access, model: PublishedOntology, id: string) {
    await this.inspect(access,model,id);
    await this.db.transaction(async client => {
      await access.refresh(client);
      const row=(await this.db.query(`SELECT * FROM ${this.db.schema}.index_transactions WHERE id=$1 AND owner=$2 FOR UPDATE`,[id,access.principal.owner],client)).rows[0];
      if (!row || row.state !== 'failed') throw new Conflict('Only failed index transactions can retry');
      const input=storedInputSchema.parse(row.input);
      authorize(access,model,input.source);
      if (!input.upsertByUniqueKey && !input.uniqueKeyName && !input.uniqueKeyFields && input.onRowError !== 'quarantine') {
        mapRows(model,input);
      }
      if ((await this.metadata.active(model.document.id,client,true)).release !== model.release) throw new Conflict('Indexing publication changed');
      // Original input/digest remain immutable; a retry is only allowed for its pinned publication.
      if (row.release !== model.release) throw new Conflict('Retry the original publication or submit a new stream for the new publication');
      await this.db.query(`UPDATE ${this.db.schema}.index_transactions SET state='pending',error=NULL,retry_at=NULL WHERE id=$1`,[id],client);
      await this.db.query("SELECT pg_notify('eigos_indexing','ready')",[],client);
    });
    return this.inspect(access,model,id);
  }
  async cancel(access: Access, model: PublishedOntology, id: string) {
    z.uuid().parse(id);
    await this.db.transaction(async client => {
      await access.refresh(client);
      const row = (await this.db.query(`SELECT source,state FROM ${this.db.schema}.index_transactions WHERE id=$1 AND owner=$2 AND ontology=$3 FOR UPDATE`,[id,access.principal.owner,model.document.id],client)).rows[0];
      if (!row) throw new NotFound('Index transaction is unavailable');
      authorize(access,model,row.source);
      if (row.state === 'applied') throw new Conflict('Applied index transactions cannot be canceled');
      if (row.state === 'canceled') return;
      await this.db.query(`UPDATE ${this.db.schema}.index_transactions SET state='canceled',error=NULL,retry_at=NULL WHERE id=$1`,[id],client);
      await access.refresh(client);
      await this.db.query("SELECT pg_notify('eigos_indexing','ready')",[],client);
    });
    return this.inspect(access,model,id);
  }
  private async applyReplacement(
    graph: Objects, input: StoredInput, replacement: z.output<typeof replacementSchema>, indexTx: string,
  ): Promise<void> {
    const { db, model, owner, client } = graph;
    const scope = [owner, model.document.id, input.source];
    const build = (await db.query<{ emitted_rows: string }>(
      `SELECT b.emitted_rows FROM ${db.schema}.pipeline_builds b
       JOIN ${db.schema}.pipeline_definitions p ON p.id=b.pipeline_id
       WHERE b.owner=$1 AND b.ontology=$2 AND p.target_datasource=$3 AND b.id=$4 AND b.release=$5
         AND b.state='succeeded' AND b.mode='full' AND b.quarantined_rows=0 AND $6::uuid=ANY(b.index_tx_ids)`,
      [...scope, replacement.buildId, model.release, indexTx], client,
    )).rows[0];
    if (!build) throw new Conflict('Authoritative pipeline output is unavailable');

    const objectType = model.sources.get(input.source)!.objectType;
    const batchSize = 1000;
    let emitted = 0;
    let cursor: string | null = null;
    for (;;) {
      const { rows }: { rows: { id: string; index_payload: Record<string, unknown> }[] } = await db.query(
        `SELECT id,index_payload FROM ${db.schema}.pipeline_row_outcomes
         WHERE build_id=$1 AND owner=$2 AND index_payload IS NOT NULL AND ($3::uuid IS NULL OR id>$3)
         ORDER BY id LIMIT $4`, [replacement.buildId, owner, cursor, batchSize], client,
      );
      if (!rows.length) break;
      const payloads = rows.map(row => row.index_payload);
      await graph.ingestBatch(mapRows(model, { ...input, rows: payloads }), input.source, input.observedAt);
      emitted += rows.length;
      cursor = rows[rows.length - 1]!.id;
    }
    if (emitted !== Number(build.emitted_rows)) throw new Conflict('Staged row count differs from the build receipt');

    let lastId: string | null = null;
    for (;;) {
      const { rows }: { rows: { id: string }[] } = await db.query(
        `SELECT s.id FROM ${db.schema}.source_values s
         WHERE s.projection=$1 AND s.owner=$2 AND s.type=$3 AND s.source=$4 AND s.properties IS NOT NULL
           AND ($5::text IS NULL OR s.id>$5) AND s.observed_at <= $6
           AND NOT EXISTS (SELECT 1 FROM ${db.schema}.pipeline_row_outcomes r
             WHERE r.build_id=$7 AND r.owner=s.owner AND r.object_type=s.type AND r.object_id=s.id AND r.outcome IN ('emitted','merged'))
         ORDER BY s.id LIMIT $8`,
        [model.projection, owner, objectType, input.source, lastId, input.observedAt, replacement.buildId, batchSize], client,
      );
      if (!rows.length) break;
      await graph.ingestBatch(rows.map(({ id }) => ({ ref: { type: objectType, id }, properties: null })), input.source, input.observedAt);
      lastId = rows[rows.length - 1]!.id;
    }
    await db.query(
      `UPDATE ${db.schema}.index_streams SET replacement_at=$5,replacement_digest=$6
       WHERE owner=$1 AND ontology=$2 AND source=$3 AND stream=$4`,
      [...scope, input.stream, input.observedAt, replacement.fingerprint], client,
    );
  }

  private async applyWithRowQuarantine(
    graph: Objects,
    input: StoredInput,
    indexTxId: string,
  ): Promise<number> {
    const source = graph.model.sources.get(input.source);
    if (!source) throw new NotFound('Datasource mapping is unavailable');
    const type = graph.model.object(source.objectType);
    const quarantine = new QuarantineService(this.db);
    await graph.lockWrites();
    const seenIds = new Set<string>();
    let applied = 0;

    for (let i = 0; i < input.rows.length; i++) {
      const rawRow = input.rows[i]!;
      const sp = `index_row_${i}`;
      await this.db.query(`SAVEPOINT ${sp}`, [], graph.client);
      try {
        const properties = extractMappedProperties(source, rawRow);
        const rawId = properties[type.primaryKey];
        const id = typeof rawId === 'number' && Number.isSafeInteger(rawId) ? String(rawId) : rawId;
        if (typeof id !== 'string' || !id) {
          throw new Conflict('Datasource row requires its declared primary key');
        }
        if (seenIds.has(id)) {
          throw new Conflict(`Duplicate primary key "${id}" in source transaction`);
        }
        const ref = { type: type.apiName, id };
        const parsed = graph.model.parseObject(ref, properties);
        await graph.ingestBatch([{ ref, properties: parsed }], input.source, input.observedAt);
        await this.db.query(`RELEASE SAVEPOINT ${sp}`, [], graph.client);
        seenIds.add(id);
        applied++;
      } catch (error) {
        if (error instanceof pg.DatabaseError && (error.code === '40P01' || error.code === '55P03' || error.code === '40001')) {
          throw error;
        }
        await this.db.query(`ROLLBACK TO SAVEPOINT ${sp}`, [], graph.client);
        await this.db.query(`RELEASE SAVEPOINT ${sp}`, [], graph.client);
        const classified = classifyQuarantineError(error);
        const mapped = extractMappedProperties(source, rawRow);
        const rawId = mapped[type.primaryKey];
        const rowKey = typeof rawId === 'string' || typeof rawId === 'number' ? String(rawId) : null;
        await quarantine.record(
          graph.access,
          graph.model,
          {
            owner: graph.owner,
            tenantId: graph.owner,
            sourceKind: 'indexer',
            sourceId: indexTxId,
            datasource: input.source,
            objectType: type.apiName,
            rowKey,
            rowLocator: `${input.stream}:${input.offset}:row[${i}]`,
            rawPayload: rawRow,
            errorCode: classified.code,
            errorMessage: classified.message,
          },
          graph.client,
        );
      }
    }

    const deletions: { ref: { type: string; id: string }; properties: null }[] = [];
    for (const deletedId of input.deleted) {
      if (seenIds.has(deletedId)) continue;
      seenIds.add(deletedId);
      deletions.push({ ref: { type: type.apiName, id: deletedId }, properties: null });
    }
    if (deletions.length > 0) {
      await graph.ingestBatch(deletions, input.source, input.observedAt);
      applied += deletions.length;
    }
    return applied;
  }

  private async applyNaturalKeySourceIngest(
    graph: Objects,
    input: StoredInput,
    indexTxId: string,
    quarantineInvalid: boolean,
  ): Promise<number> {
    const sourceDef = graph.model.sources.get(input.source);
    if (!sourceDef) throw new NotFound('Datasource mapping is unavailable');
    const type = graph.model.object(sourceDef.objectType);
    const quarantine = quarantineInvalid ? new QuarantineService(this.db) : undefined;
    await graph.lockWrites();
    let applied = 0;

    for (let i = 0; i < input.rows.length; i++) {
      const rawRow = input.rows[i]!;
      const mapped = extractMappedProperties(sourceDef, rawRow);
      const upsertItem: UpsertObjectInput = {
        type: sourceDef.objectType,
        properties: mapped,
        ...(input.uniqueKeyName ? { uniqueKeyName: input.uniqueKeyName } : {}),
        ...(input.uniqueKeyFields ? { uniqueKeyFields: input.uniqueKeyFields } : {}),
        onUnchanged: input.onUnchanged ?? 'noop',
        scope: graph.owner,
      };
      if (!quarantine) {
        await graph.ingestByUniqueKey(upsertItem, input.source, input.observedAt);
        applied++;
        continue;
      }

      const sp = `index_uk_row_${i}`;
      await this.db.query(`SAVEPOINT ${sp}`, [], graph.client);
      try {
        await graph.ingestByUniqueKey(upsertItem, input.source, input.observedAt);
        await this.db.query(`RELEASE SAVEPOINT ${sp}`, [], graph.client);
        applied++;
      } catch (error) {
        if (error instanceof pg.DatabaseError && (error.code === '40P01' || error.code === '55P03' || error.code === '40001')) {
          throw error;
        }
        await this.db.query(`ROLLBACK TO SAVEPOINT ${sp}`, [], graph.client);
        await this.db.query(`RELEASE SAVEPOINT ${sp}`, [], graph.client);
        const classified = classifyQuarantineError(error);
        const rawId = mapped[type.primaryKey];
        const rowKey = typeof rawId === 'string' || typeof rawId === 'number' ? String(rawId) : null;
        await quarantine.record(
          graph.access,
          graph.model,
          {
            owner: graph.owner,
            tenantId: graph.owner,
            sourceKind: 'indexer',
            sourceId: indexTxId,
            datasource: input.source,
            objectType: type.apiName,
            rowKey,
            rowLocator: `${input.stream}:${input.offset}:row[${i}]`,
            rawPayload: rawRow,
            errorCode: classified.code,
            errorMessage: classified.message,
          },
          graph.client,
        );
      }
    }

    if (input.deleted.length > 0) {
      await graph.ingestBatch(
        input.deleted.map(id => ({ ref: { type: sourceDef.objectType, id }, properties: null })),
        input.source,
        input.observedAt,
      );
      applied += input.deleted.length;
    }
    return applied;
  }

  async runOne(options?: PartitionWorkerOptions): Promise<boolean> {
    return profileDatabase(profile => this.applyOne(profile, options));
  }

  private async applyOne(profile: DatabaseProfile, options?: PartitionWorkerOptions): Promise<boolean> {
    let selected: string | undefined, source: string | undefined, objects: number | undefined, state = 'applied';
    let sqlState: string | undefined, retryMs: number | undefined, attempt = 0;
    const started = performance.now();

    const partitionCount = options?.partitionCount ?? 1;
    const partitionId = options?.partitionId;
    const partitioned = partitionCount > 1;
    if (partitioned && (partitionId === undefined || !Number.isInteger(partitionId) || partitionId < 0 || partitionId >= partitionCount)) {
      throw new InvalidInput(`Partitioned indexing requires partitionId in [0, ${partitionCount - 1}]`);
    }
    const holderId = options?.holderId ?? `indexer-p${partitionId ?? 0}`;
    let leaseFenceToken: number | undefined;
    if (partitioned) {
      const lease = await this.acquirePartitionLease(partitionCount, partitionId!, holderId, options?.leaseMs ?? 15_000);
      if (!lease.acquired) return false;
      leaseFenceToken = lease.fenceToken;
    }

    try {
      return await this.db.objectScopedTransaction(async client => {
        if (partitioned) {
          await this.db.query(
            `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
            [this.db.lockKey('index-partition', String(partitionCount), String(partitionId!))],
            client,
          );
          const leaseValid = (
            await this.db.query<{ ok: boolean }>(
              `SELECT EXISTS(
                 SELECT 1 FROM ${this.db.schema}.index_partition_leases
                 WHERE partition_count = $1 AND partition_id = $2
                   AND holder_id = $3 AND fence_token = $4 AND lease_until > now()
               ) AS ok`,
              [partitionCount, partitionId!, holderId, leaseFenceToken!],
              client,
            )
          ).rows[0]?.ok;
          if (!leaseValid) {
            selected = undefined;
            return false;
          }
        }

        const partitionPredicate = partitioned
          ? `AND MOD(COALESCE(t.partition_hash, abs(hashtext(jsonb_build_array(t.owner, t.ontology, t.source, t.stream)::text))), $2::int) = $3::int`
          : '';
        const queryParams = partitioned ? [selected ?? null, partitionCount, partitionId!] : [selected ?? null];

        const row = (await this.db.query(`SELECT t.* FROM ${this.db.schema}.index_transactions t
          JOIN ${this.db.schema}.index_streams s USING(owner,ontology,source,stream)
          WHERE t.state IN('pending','canceled') AND t.offset_value=s.applied_offset+1
            AND (t.retry_at IS NULL OR t.retry_at <= now())
            AND ($1::uuid IS NULL OR t.id=$1)
            ${partitionPredicate}
          ORDER BY t.submitted_at FOR UPDATE OF t,s SKIP LOCKED LIMIT 1`, queryParams, client)).rows[0];
        // The existing exclusive fallback reruns this callback. It must not switch to another stream.
        if (!row) { selected = undefined; return false; }
        selected=String(row.id); source=String(row.source);
        attempt = Number(row.attempts) + 1;
        if (row.state === 'canceled') {
          state='canceled';
          await this.db.query(`UPDATE ${this.db.schema}.index_streams SET applied_offset=$5,updated_at=now() WHERE owner=$1 AND ontology=$2 AND source=$3 AND stream=$4`,[row.owner,row.ontology,row.source,row.stream,row.offset_value],client);
          await this.db.query(`UPDATE ${this.db.schema}.index_transactions SET applied_at=now() WHERE id=$1`,[row.id],client);
          return true;
        }
        const actorOwner = row.actor_owner ? String(row.actor_owner) : String(row.owner);
        await this.db.setOwner(client, actorOwner);
        const model=await this.metadata.get(row.release,client);
        const principalInput = row.actor_owner
          ? { owner: String(row.owner), actorOwner, scopes: row.scopes }
          : { owner: String(row.owner), scopes: row.scopes };
        const access=await Access.load(this.db,principalInput,client,[String(row.ontology)]);
        access.requireWriteScope(String(row.owner));
        const input=storedInputSchema.parse(row.input); authorize(access,model,input.source);
        const graph=new Objects(this.db,model,access,client,{requestId:String(row.id),executor:{kind:'indexer',id:'eigos-indexer'}});
        // Replacement enumerates all current source-owned keys while ordinary object writes take the shared lock.
        if (input.replacement) this.db.requireExclusive(client, 'authoritative datasource replacement');
        // Keep the queue claim across rollback, but undo every projection and cursor write.
        // The writer pool has a 10s statement budget. Never extend a shorter session lock timeout.
        await this.db.query(`SAVEPOINT index_apply;
          SELECT set_config('lock_timeout','2s',true)
          WHERE current_setting('lock_timeout')::interval NOT BETWEEN interval '1ms' AND interval '2s'`,[],client);
        try {
          await graph.lockWrites();
          const latest = (await this.db.query<{ replacement_at: Date; replacement_digest: string }>(
            `SELECT replacement_at,replacement_digest FROM ${this.db.schema}.index_streams
             WHERE owner=$1 AND ontology=$2 AND source=$3 AND replacement_at IS NOT NULL
             ORDER BY replacement_at DESC LIMIT 1`, [graph.owner, model.document.id, input.source], client,
          )).rows[0];
          const observed = Date.parse(input.observedAt), watermark = latest?.replacement_at.getTime() ?? -Infinity;
          if (latest && observed === watermark && input.replacement && latest.replacement_digest !== input.replacement.fingerprint)
            throw new Conflict('One snapshot observation time contains different datasource outputs');
          // Objects resolves source values with user edits and journals changes in this transaction.
          const applyToProjection = observed > watermark;
          const quarantineInvalid = input.onRowError === 'quarantine' || options?.quarantineInvalidRows === true;
          const useNaturalKeyUpsert = Boolean(input.upsertByUniqueKey || input.uniqueKeyName || input.uniqueKeyFields);
          if (applyToProjection) {
            if (input.replacement) await this.applyReplacement(graph, input, input.replacement, String(row.id));
            else if (useNaturalKeyUpsert) {
              objects = await this.applyNaturalKeySourceIngest(graph, input, String(row.id), quarantineInvalid);
            } else if (quarantineInvalid) {
              objects = await this.applyWithRowQuarantine(graph, input, String(row.id));
            } else {
              const batch=mapRows(model,input); objects=batch.length;
              await graph.ingestBatch(batch,input.source,input.observedAt);
            }
          }
          await access.refresh(client,[String(row.ontology)]);
          await this.db.query(`UPDATE ${this.db.schema}.index_streams SET applied_offset=$5,updated_at=now() WHERE owner=$1 AND ontology=$2 AND source=$3 AND stream=$4`,[row.owner,row.ontology,row.source,row.stream,input.offset],client);
          await this.db.query(`UPDATE ${this.db.schema}.index_transactions SET state='applied',attempts=attempts+1,error=NULL,retry_at=NULL,applied_at=now(),applied_to_projection=$2 WHERE id=$1`,[row.id,applyToProjection],client);
          return true;
        } catch (error) {
          // Never infer lock contention from cancellation (57014) or an ambiguous commit.
          // Database.objectScopedTransaction already handles deadlocks and scope escalation.
          if (!(error instanceof pg.DatabaseError) || error.code !== '55P03') throw error;
          await this.db.query('ROLLBACK TO SAVEPOINT index_apply', [], client);
          sqlState = error.code;
          retryMs = attempt < 3 ? 1000 * 2 ** (attempt - 1) : undefined;
          state = retryMs ? 'pending' : 'failed';
          await this.db.query(`UPDATE ${this.db.schema}.index_transactions
            SET state=$2,attempts=attempts+1,error='LockUnavailable',
              retry_at=clock_timestamp()+$3::int * interval '1 millisecond'
            WHERE id=$1`, [selected, state, retryMs ?? null], client);
          return true;
        }
      }, 'indexing.apply');
    } catch (error) {
      if (!selected) throw error;
      state='failed';
      retryMs = undefined;
      if (error instanceof pg.DatabaseError) sqlState = error.code;
      await this.db.query(`UPDATE ${this.db.schema}.index_transactions SET state='failed',attempts=attempts+1,error=$2,retry_at=NULL
        WHERE id=$1 AND state='pending' AND attempts=$3`,[selected,error instanceof Error ? error.name : 'IndexingError',attempt - 1]);
      return true;
    } finally {
      if (selected) console.info(JSON.stringify({
        event: 'index_apply', transactionId: selected, source, objects, state, attempt, sqlState, retryMs,
        ...(partitioned ? { partitionCount, partitionId } : {}),
        durationMs: Math.round(performance.now() - started), db: profileSummary(profile),
      }));
    }
  }

  async run(signal: AbortSignal, options: IndexingRunOptions = {}) {
    const partitionCount = configuredIndexerPartitionCount(options.partitionCount);
    const pinnedPartition = configuredIndexerPartitionId(options.partitionId);
    if (pinnedPartition !== undefined && (pinnedPartition < 0 || pinnedPartition >= partitionCount)) {
      throw new InvalidInput(`Indexer partitionId ${pinnedPartition} out of range for partitionCount ${partitionCount}`);
    }
    const holderPrefix = options.holderIdPrefix ?? `indexer-${randomUUID().slice(0, 8)}`;
    const leaseMs = options.leaseMs ?? 15_000;

    let listener: pg.PoolClient | undefined;
    const waiters = new Set<() => void>();
    const wakeAll = () => {
      for (const wake of [...waiters]) wake();
    };
    let listenerBroken = true;
    let reconnecting: Promise<void> | undefined;
    const connectListener = async () => {
      if (signal.aborted) return;
      const prev = listener;
      listener = undefined;
      if (prev) {
        try { prev.release(true); } catch { /* Pool may have already released a broken client on 'error'. */ }
      }
      const client = await this.db.pool.connect();
      if (signal.aborted) {
        client.release();
        return;
      }
      listener = client;
      listenerBroken = false;
      client.on('notification', () => wakeAll());
      client.on('error', () => {
        if (listener === client) listenerBroken = true;
        wakeAll();
      });
      try {
        await client.query('LISTEN eigos_indexing');
      } catch (error) {
        if (listener === client) {
          listener = undefined;
          listenerBroken = true;
        }
        try { client.release(true); } catch { /* Already released. */ }
        throw error;
      }
    };
    const ensureListener = async () => {
      if (!listenerBroken || signal.aborted) return;
      if (!reconnecting) {
        reconnecting = connectListener()
          .catch(() => { listenerBroken = true; })
          .finally(() => { reconnecting = undefined; });
      }
      await reconnecting;
    };
    const waitIdle = (ms = 1000) =>
      new Promise<void>(resolve => {
        if (signal.aborted) return resolve();
        const done = () => {
          clearTimeout(timer);
          signal.removeEventListener('abort', done);
          waiters.delete(done);
          resolve();
        };
        const timer = setTimeout(done, ms);
        signal.addEventListener('abort', done, { once: true });
        waiters.add(done);
      });

    const abort = () => wakeAll();
    signal.addEventListener('abort', abort);

    const assignedPartitions: number[] =
      partitionCount === 1
        ? [0]
        : pinnedPartition !== undefined
          ? [pinnedPartition]
          : Array.from({ length: partitionCount }, (_, i) => i);
    const workerConcurrency =
      partitionCount === 1 || pinnedPartition !== undefined
        ? 1
        : Math.min(assignedPartitions.length, configuredIndexerConcurrency(options.workerConcurrency, assignedPartitions.length));

    const workerSlices: number[][] = Array.from({ length: workerConcurrency }, () => []);
    assignedPartitions.forEach((pid, idx) => {
      workerSlices[idx % workerConcurrency]!.push(pid);
    });

    const runWorkerLoop = async (workerIndex: number, slice: number[]) => {
      const holderId = `${holderPrefix}-w${workerIndex}`;
      let consecutiveErrors = 0;
      try {
        while (!signal.aborted) {
          try {
            await ensureListener();
            let ranAny = false;
            for (const pid of slice) {
              if (signal.aborted) break;
              const ran = await this.runOne(
                partitionCount > 1
                  ? {
                      partitionCount,
                      partitionId: pid,
                      holderId: `${holderId}-p${pid}`,
                      leaseMs,
                      quarantineInvalidRows: options.quarantineInvalidRows,
                    }
                  : { quarantineInvalidRows: options.quarantineInvalidRows },
              );
              if (ran) ranAny = true;
            }
            consecutiveErrors = 0;
            if (ranAny) continue;
            await waitIdle(1000);
          } catch (error) {
            if (signal.aborted) break;
            consecutiveErrors++;
            const backoffMs = Math.min(30_000, 250 * (2 ** Math.min(consecutiveErrors - 1, 7)));
            console.error(JSON.stringify({
              event: 'indexing_loop_error',
              workerIndex,
              consecutiveErrors,
              backoffMs,
              message: error instanceof Error ? error.message.slice(0, 240) : 'Unknown indexing loop error',
            }));
            await delay(backoffMs, undefined, { signal }).catch(() => {});
          }
        }
      } finally {
        if (partitionCount > 1) {
          for (const pid of slice) {
            await this.releasePartitionLease(partitionCount, pid, `${holderId}-p${pid}`).catch(() => {});
          }
        }
      }
    };

    try {
      await ensureListener();
      await Promise.all(workerSlices.map((slice, idx) => runWorkerLoop(idx, slice)));
    } finally {
      signal.removeEventListener('abort', abort);
      await reconnecting;
      if (listener) {
        if (!listenerBroken) await listener.query('UNLISTEN eigos_indexing').catch(() => {});
        try { listener.release(listenerBroken); } catch { /* Already released. */ }
      }
    }
  }
}
