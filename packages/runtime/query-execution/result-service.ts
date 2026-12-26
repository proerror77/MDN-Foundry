import { createHmac, timingSafeEqual } from 'node:crypto';
import { z } from 'zod';
import { Conflict, InvalidInput, canonical, digest } from '../../core/identity.js';
import type { Access } from '../access.js';
import type { Database } from '../database.js';
import type { PublishedOntology } from '../metadata.js';
import {
  queryAttemptFenceSchema, queryInstant, queryScopeSchema, queryUuid, resultManifestSchema,
  type QueryAttemptFence, type QueryUsage, type ResultManifest,
} from './contracts.js';
import { parquetQueryResultCodec, type QueryResultCodec, type ResultRow } from './result-codec.js';
import { LocalQueryResultFiles, resultHash, resultLimits, untilResultDeadline, type PartitionSource } from './result-files.js';
import { QueryExecutionStore } from './store.js';

type Context = { access: Access; model: PublishedOntology };
type Installation = z.output<typeof installationSchema>;
const installationSchema = queryScopeSchema.pick({ installationId: true, tenantId: true });
const pageRequest = z.strictObject({
  limit: z.int().min(1).max(resultLimits.pageRows).default(100),
  byteLimit: z.int().min(3).max(resultLimits.pageBytes).default(resultLimits.pageBytes),
  cursor: z.string().max(1024).optional(),
});
const cursorPayload = z.tuple([z.string(), z.int().nonnegative()]);

export interface QueryResultOutput {
  schema: unknown;
  expiresAt: string;
  partitionCount: number;
  /** The executor supplies every ordinal in frozen output order, including empty partitions. */
  partitions: AsyncIterable<{ ordinal: number; source: PartitionSource }>;
}

export interface QueryResultPage {
  rows: ResultRow[];
  /** UTF-8 bytes of JSON.stringify(rows). The manifest independently measures stored partition bytes. */
  rowsJsonBytes: number;
  nextCursor: string | null;
}

export class QueryResultService {
  private readonly store: QueryExecutionStore;
  private readonly installation: Installation;
  private readonly key: Buffer;
  private filesPending?: Promise<LocalQueryResultFiles>;

  constructor(private readonly db: Database, installation: Installation, private readonly root: string,
    cursorKey: Uint8Array, private readonly codec: QueryResultCodec = parquetQueryResultCodec) {
    if (cursorKey.byteLength < 32) throw new InvalidInput('Query result cursor key must have at least 32 bytes');
    this.key = Buffer.from(cursorKey);
    this.installation = installationSchema.parse(installation);
    this.store = new QueryExecutionStore(db, this.installation);
  }

  private files() {
    // Isolate independent PostgreSQL storage identities even if they use the same local root and schema name.
    return this.filesPending ??= this.db.query<{ id: string }>(
      `SELECT id::text FROM ${this.db.schema}.storage_identity WHERE singleton=true`,
    ).then(({ rows: [identity] }) => {
      if (!identity) throw new Conflict('Query result database storage identity is unavailable');
      return new LocalQueryResultFiles(this.root, digest([identity.id, this.installation]));
    }).catch(error => {
      this.filesPending = undefined;
      throw error;
    });
  }

  private async databaseTime() {
    const { rows: [clock] } = await this.db.query<{ now: Date }>('SELECT clock_timestamp() AS now');
    return clock!.now.getTime();
  }

  private async decode(bytes: Buffer<ArrayBuffer>, schemaHash: string) {
    const decoded = await this.codec.decode(bytes);
    if (decoded.rows.length > resultLimits.partitionRows || resultHash(this.schemaBytes(decoded.schema)) !== schemaHash) {
      throw new InvalidInput('Query result partition exceeds row limits or differs from the declared schema');
    }
    return decoded.rows;
  }

  private schemaBytes(schema: unknown) {
    const json = canonical(schema);
    if (!json || Buffer.byteLength(json) > resultLimits.schemaBytes) throw new InvalidInput('Invalid query result schema size');
    return Buffer.from(json);
  }

  private rowBytes(row: ResultRow) {
    if (!row || typeof row !== 'object' || Array.isArray(row)) throw new InvalidInput('Invalid query result row');
    return Buffer.byteLength(JSON.stringify(row));
  }

  private checksum(jobId: string, manifest: Omit<ResultManifest, 'checksum'>) {
    return digest(['local-query-result-v1', this.codec.id, jobId, manifest]);
  }

  async publish(context: Context, id: string, rawFence: QueryAttemptFence, output: QueryResultOutput,
    usage?: Omit<QueryUsage, 'resultRows' | 'resultBytes'>): Promise<string> {
    const jobId = queryUuid.parse(id);
    const fence = queryAttemptFenceSchema.parse(rawFence);
    const partitionCount = z.int().min(0).max(resultLimits.partitions).parse(output.partitionCount);
    const expires = Date.parse(queryInstant.parse(output.expiresAt));
    const schemaBytes = this.schemaBytes(output.schema);
    const job = await this.store.getJob(context, jobId);
    if (job.state !== 'running' || job.generation !== fence.generation) throw new Conflict('Query attempt no longer holds the job');
    const attempt = await this.store.getAttempt(context, jobId, fence.generation);
    if (attempt.id !== fence.id || attempt.state !== 'running') throw new Conflict('Query attempt no longer holds the job');
    const now = await this.databaseTime();
    const stageDeadline = Math.min(expires, Date.parse(attempt.leaseExpiresAt));
    if (stageDeadline <= now || expires - now > resultLimits.ttlMilliseconds) {
      throw new InvalidInput('Query result expiry or attempt lease is outside its allowed window');
    }
    const stageTime = performance.now();
    const signal = AbortSignal.timeout(stageDeadline - now);
    const checkDeadline = () => {
      if (performance.now() - stageTime >= stageDeadline - now) throw new Conflict('Query result staging deadline elapsed');
    };

    const files = await this.files();
    checkDeadline();
    const batch = await files.create(expires);
    const { ref, sha256 } = await files.write(batch, 'schema', schemaBytes, resultLimits.schemaBytes, signal);
    const staged = [];
    let bytes = 0;
    for await (const { ordinal, source } of untilResultDeadline(output.partitions, signal)) {
      checkDeadline();
      if (ordinal !== staged.length || ordinal >= partitionCount) throw new InvalidInput('Unexpected query result partition ordinal');
      const partition = await files.write(batch, `p${ordinal}`, source,
        Math.min(resultLimits.partitionBytes, resultLimits.totalBytes - bytes), signal);
      bytes += partition.bytes;
      staged.push(partition);
    }
    if (staged.length !== partitionCount) throw new InvalidInput('Missing query result partitions');

    await files.read(batch, 'schema', sha256, resultLimits.schemaBytes);
    const partitions = [];
    let rows = 0;
    for (const [ordinal, partition] of staged.entries()) {
      checkDeadline();
      const payload = await files.read(batch, `p${ordinal}`, partition.sha256, resultLimits.partitionBytes, partition.bytes);
      const decoded = await this.decode(payload, sha256);
      let decodedBytes = 2;
      for (const [index, row] of decoded.entries()) {
        const rowBytes = this.rowBytes(row);
        if (rowBytes + 2 > resultLimits.pageBytes) throw new InvalidInput('Query result row exceeds the maximum page size');
        decodedBytes += rowBytes + Number(index > 0);
        if (decodedBytes > resultLimits.partitionBytes) throw new InvalidInput('Decoded query result partition exceeds the byte limit');
      }
      rows += decoded.length;
      if (rows > resultLimits.totalRows) throw new InvalidInput('Query result exceeds the total row limit');
      partitions.push({ ...partition, rows: decoded.length });
    }
    const manifest = {
      version: 1, kind: job.resultKind, rows, bytes, schema: { ref, sha256 }, partitions,
      expiresAt: new Date(expires).toISOString(), complete: true,
    } as const;
    const measurements = {
      scannedBytes: null, shuffleBytes: null, spillBytes: null, cpuMilliseconds: null, wallMilliseconds: null,
      ...usage, resultRows: rows, resultBytes: bytes,
    };
    await files.sync(batch);
    checkDeadline();
    // The store alone publishes. It serializes against cancellation and checks the original attempt fence and lease.
    // Retain abandoned files until expiry, including after an ambiguous database commit.
    return this.store.publish(context, jobId, fence, { ...manifest, checksum: this.checksum(jobId, manifest) }, measurements);
  }

  private encodeCursor(binding: string, position: number) {
    const payload = Buffer.from(JSON.stringify([binding, position])).toString('base64url');
    return `${payload}.${createHmac('sha256', this.key).update(payload).digest('base64url')}`;
  }

  private position(cursor: string, binding: string) {
    const match = /^([a-zA-Z0-9_-]+)\.([a-zA-Z0-9_-]{43})$/.exec(cursor);
    if (match) {
      const payload = match[1]!;
      const expected = createHmac('sha256', this.key).update(payload).digest('base64url');
      if (timingSafeEqual(Buffer.from(match[2]!), Buffer.from(expected))) {
        const parsed = cursorPayload.safeParse(JSON.parse(Buffer.from(payload, 'base64url').toString('utf8')));
        if (parsed.success && parsed.data[0] === binding) return parsed.data[1];
      }
    }
    throw new InvalidInput('Invalid query result cursor');
  }

  async readSchema(context: Context, rawJobId: string, rawResultId: string): Promise<unknown> {
    const jobId = queryUuid.parse(rawJobId);
    const resultId = queryUuid.parse(rawResultId);
    const { checksum, ...manifest } = resultManifestSchema.parse(await this.store.getResult(context, jobId, resultId));
    if (
      !manifest.complete ||
      manifest.partitions.length > resultLimits.partitions ||
      manifest.rows > resultLimits.totalRows ||
      manifest.bytes > resultLimits.totalBytes ||
      this.checksum(jobId, manifest) !== checksum
    ) {
      throw new Conflict('Invalid query result binding');
    }
    const [batch, filename, extra] = manifest.schema.ref.split('/');
    if (!batch || filename !== 'schema' || extra !== undefined || !batch.startsWith(`${Date.parse(manifest.expiresAt)}-`)) {
      throw new Conflict('Invalid query result schema reference');
    }
    const files = await this.files();
    const rawBytes = await files.read(batch, 'schema', manifest.schema.sha256, resultLimits.schemaBytes);
    const current = await this.store.getResult(context, jobId, resultId);
    if (current.checksum !== checksum) throw new Conflict('Query result binding changed during the read');
    return JSON.parse(rawBytes.toString('utf8'));
  }

  async readPage(context: Context, rawJobId: string, rawResultId: string,
    options: z.input<typeof pageRequest> = {}): Promise<QueryResultPage> {
    const jobId = queryUuid.parse(rawJobId);
    const resultId = queryUuid.parse(rawResultId);
    const { limit, byteLimit, cursor } = pageRequest.parse(options);
    const { checksum, ...manifest } = resultManifestSchema.parse(await this.store.getResult(context, jobId, resultId));
    if (!manifest.complete || manifest.partitions.length > resultLimits.partitions ||
      manifest.rows > resultLimits.totalRows || manifest.bytes > resultLimits.totalBytes ||
      this.checksum(jobId, manifest) !== checksum) throw new Conflict('Invalid query result binding');
    const { access } = context;
    const binding = digest([this.installation, context.model.document.id, access.actorOwner, access.principal.owner,
      access.principal.clientId ?? null, jobId, resultId, checksum]);
    const position = cursor === undefined ? 0 : this.position(cursor, binding);
    if (cursor !== undefined && position >= manifest.rows) throw new InvalidInput('Query result cursor exceeds the result');

    const [batch, filename, extra] = manifest.schema.ref.split('/');
    if (!batch || filename !== 'schema' || extra !== undefined || !batch.startsWith(`${Date.parse(manifest.expiresAt)}-`)) {
      throw new Conflict('Invalid query result schema reference');
    }
    const files = await this.files();
    await files.read(batch, 'schema', manifest.schema.sha256, resultLimits.schemaBytes);
    const rows: ResultRow[] = [];
    let rowsJsonBytes = 2;
    let start = 0;
    // A page decodes at most one partition. A short page can still carry a continuation.
    for (const [ordinal, partition] of manifest.partitions.entries()) {
      const end = start + partition.rows;
      if (position < end) {
        const name = `p${ordinal}`;
        if (partition.ref !== `${batch}/${name}`) throw new Conflict('Invalid query result partition reference');
        const payload = await files.read(batch, name, partition.sha256, resultLimits.partitionBytes, partition.bytes);
        const decoded = await this.decode(payload, manifest.schema.sha256);
        if (decoded.length !== partition.rows) throw new Conflict('Query result partition row count has changed');
        for (let i = position - start; i < decoded.length && rows.length < limit; i++) {
          const row = decoded[i]!;
          const bytes = this.rowBytes(row) + Number(rows.length > 0);
          if (rowsJsonBytes + bytes > byteLimit) {
            if (!rows.length) throw new InvalidInput('Query result row exceeds the requested page byte limit');
            break;
          }
          rows.push(row);
          rowsJsonBytes += bytes;
        }
        break;
      }
      start = end;
    }
    // Check again after local I/O so an expiry or policy change during decoding cannot release the page.
    const current = await this.store.getResult(context, jobId, resultId);
    if (current.checksum !== checksum) throw new Conflict('Query result binding changed during the read');
    const next = position + rows.length;
    return { rows, rowsJsonBytes, nextCursor: next < manifest.rows ? this.encodeCursor(binding, next) : null };
  }

  async *readPages(context: Context, jobId: string, resultId: string, options: z.input<typeof pageRequest> = {}) {
    let cursor = options.cursor;
    do {
      const page = await this.readPage(context, jobId, resultId, { ...options, cursor });
      yield page;
      cursor = page.nextCursor ?? undefined;
    } while (cursor !== undefined);
  }

  /** Run from server maintenance for this installation and tenant. */
  async *reapExpired(): AsyncGenerator<number> {
    const files = await this.files();
    yield* files.reapExpired(await this.databaseTime());
  }
}
