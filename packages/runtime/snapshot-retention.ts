import { createHash, randomUUID } from 'node:crypto';
import { lstat, readdir, rename, stat, unlink } from 'node:fs/promises';
import { basename, dirname, isAbsolute, join, relative, resolve } from 'node:path';
import type { Database, Sql } from './database.js';
import { lockPayload, pendingPayload, reconcilePayload } from './snapshot-payload.js';
import {
  DeliveryArtifactRetention,
  compactIndexTransactionPayloads,
  compactSupersededPipelineOutcomes,
  type IndexPayloadCompactionResult,
  type SupersededOutcomeCompactionResult,
} from './log-retention.js';
import { FunctionInvocations } from './function-invocations.js';
import { StagedOntologySqlService, type StagedSqlRetentionResult } from './query-execution/staged-sql.js';

export interface SnapshotPayloadRetentionOptions {
  /** Days a snapshot payload stays on disk after its last capture. */
  days: number;
  now?: Date;
  owner?: string;
  dryRun?: boolean;
  /** Milliseconds an unreferenced staged upload under `_uploads/` is kept before pruning (default: 24h). */
  uploadTtlMs?: number;
}

export interface SnapshotPayloadRetentionResult {
  dryRun: boolean;
  cutoff: string;
  expired: {
    /** Payload files removed, or that a dry run would remove. */
    payloads: number;
    bytes: number;
    /** Snapshot records marked with `payload_expired_at`. The records themselves are kept. */
    snapshots: number;
  };
  /** Payloads kept because a capture reused them while retention ran. */
  reused: number;
  /** Snapshot records whose payload lies outside the configured snapshot root; retention leaves them alone. */
  outsideRoot: number;
  /** Leftovers of interrupted captures or retention runs, older than a day, that were removed. */
  temporaryFiles: number;
  /** Orphaned staged upload files under `_uploads/` past `uploadTtlMs` not referenced by any `data_connections` row. */
  orphanedUploads: number;
}

const TEMPORARY_FILE = /^\.[0-9a-f]{64}.*\.[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.(tmp|expiring)$/;
const TEMPORARY_FILE_AGE_MS = 86_400_000;
const DEFAULT_UPLOAD_TTL_MS = 86_400_000;
const STAGED_UPLOAD_FILENAME = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.csv$/i;

/**
 * Removes input snapshot payload files once no snapshot that still needs them was captured within the retention
 * window. Snapshot records stay, marked with `payload_expired_at`, so builds and lineage keep their references.
 *
 * A payload is kept while any snapshot that shares it:
 * - was captured within the window, or reused the payload within the window (a capture refreshes its mtime);
 * - is the latest snapshot of its data connection;
 * - is an input of a running build, or of a build with open quarantined rows that a replay would read;
 * - is the input of an open quarantined row.
 *
 * Run it with the schema owner's connection; it reads every owner's snapshots. The snapshot root must belong to this
 * installation alone.
 */
export class SnapshotPayloadRetention {
  private readonly root: string;

  constructor(private readonly db: Database, snapshotStorageRoot: string) {
    if (!snapshotStorageRoot || !isAbsolute(snapshotStorageRoot)) {
      throw new Error('Snapshot payload retention needs the absolute snapshot storage root');
    }
    this.root = resolve(snapshotStorageRoot);
  }

  async prune(options: SnapshotPayloadRetentionOptions): Promise<SnapshotPayloadRetentionResult> {
    if (!Number.isInteger(options.days) || options.days < 1) {
      throw new Error('Snapshot payload retention needs a positive integer number of days');
    }
    const now = options.now ?? new Date();
    const cutoff = new Date(now.getTime() - options.days * 86_400_000);
    const owner = options.owner ?? null;
    const dryRun = options.dryRun ?? false;
    const uploadTtlMs = options.uploadTtlMs ?? DEFAULT_UPLOAD_TTL_MS;
    if (!Number.isFinite(uploadTtlMs) || uploadTtlMs < 0) {
      throw new Error('Snapshot payload retention uploadTtlMs must be a non-negative finite number');
    }
    const result: SnapshotPayloadRetentionResult = {
      dryRun,
      cutoff: cutoff.toISOString(),
      expired: { payloads: 0, bytes: 0, snapshots: 0 },
      reused: 0,
      outsideRoot: 0,
      temporaryFiles: 0,
      orphanedUploads: 0,
    };

    for (const candidate of await this.expirable(owner, cutoff)) {
      const path = resolve(candidate.storageUri);
      const inside = relative(this.root, path);
      if (!inside || inside.startsWith('..') || isAbsolute(inside)) {
        result.outsideRoot += candidate.ids.length;
        continue;
      }
      if (dryRun) {
        const info = await stat(path).catch(() => null);
        if (info && info.mtimeMs >= cutoff.getTime()) {
          result.reused += 1;
          continue;
        }
        if (info) {
          result.expired.payloads += 1;
          result.expired.bytes += info.size;
        }
        result.expired.snapshots += candidate.ids.length;
        continue;
      }
      const outcome = await this.expire(candidate.storageUri, path, owner, cutoff, now);
      if (outcome === 'reused') result.reused += 1;
      else if (outcome) {
        if (outcome.bytes !== null) {
          result.expired.payloads += 1;
          result.expired.bytes += outcome.bytes;
        }
        result.expired.snapshots += outcome.snapshots;
      }
    }
    result.temporaryFiles = await this.sweepTemporaryFiles(owner, now, dryRun);
    result.orphanedUploads = await this.sweepOrphanedUploads(owner, now, uploadTtlMs, dryRun);
    return result;
  }

  /** Payloads whose every unexpired snapshot was captured before the cutoff and is no longer needed. */
  private async expirable(owner: string | null, cutoff: Date, storageUri?: string, client?: Sql) {
    const s = this.db.schema;
    const { rows } = await this.db.query<{ storage_uri: string; ids: string[] }>(
      `WITH latest AS (
         SELECT DISTINCT ON (connection_id) id
         FROM ${s}.input_snapshots
         ORDER BY connection_id, observed_at DESC, created_at DESC, id DESC
       ),
       needed AS (
         SELECT id FROM latest
         UNION
         SELECT unnest(b.input_snapshot_ids)
         FROM ${s}.pipeline_builds b
         WHERE b.state = 'running'
           OR EXISTS (SELECT 1 FROM ${s}.quarantined_rows q WHERE q.build_id = b.id AND q.state = 'open')
         UNION
         SELECT input_snapshot_id FROM ${s}.quarantined_rows WHERE state = 'open' AND input_snapshot_id IS NOT NULL
       )
       SELECT s.storage_uri, array_agg(s.id::text ORDER BY s.id) AS ids
       FROM ${s}.input_snapshots s
       LEFT JOIN needed n ON n.id = s.id
       WHERE s.payload_expired_at IS NULL
         AND ($3::text IS NULL OR s.storage_uri = $3)
       GROUP BY s.storage_uri
       HAVING bool_and(s.created_at < $2 AND n.id IS NULL)
         AND ($1::text IS NULL OR bool_or(s.owner = $1))
       ORDER BY s.storage_uri`,
      [owner, cutoff, storageUri ?? null],
      client,
    );
    return rows.map(row => ({ storageUri: row.storage_uri, ids: row.ids }));
  }

  /**
   * Moves the payload aside, then deletes it only if no capture touched it within the window and its snapshots still
   * qualify. A capture that finds the payload moved writes it again, so a new snapshot never loses its payload.
   */
  private async expire(storageUri: string, path: string, owner: string | null, cutoff: Date, now: Date): Promise<
    { snapshots: number; bytes: number | null } | 'reused' | null
  > {
    const staged = join(dirname(path), `.${basename(path)}.${randomUUID()}.expiring`);
    let moved = false;
    const restore = async () => {
      if (moved) await rename(staged, path);
      moved = false;
    };
    try {
      const outcome = await this.db.transaction(async client => {
        await lockPayload(this.db, client, storageUri);
        const [still] = await this.expirable(owner, cutoff, storageUri, client);
        if (!still) return null;
        let bytes: number | null = null;
        try {
          await rename(path, staged);
          moved = true;
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
        }
        if (moved) {
          const info = await stat(staged);
          if (info.mtimeMs >= cutoff.getTime()) {
            await restore();
            return 'reused' as const;
          }
          bytes = info.size;
        }
        const marked = await this.db.query(
          `UPDATE ${this.db.schema}.input_snapshots SET payload_expired_at=$2
           WHERE id = ANY($1::uuid[]) AND payload_expired_at IS NULL`,
          [still.ids, now],
          client,
        );
        return { snapshots: marked.rowCount ?? 0, bytes };
      });
      if (moved) await unlink(staged).catch(() => {});
      return outcome;
    } catch (error) {
      await restore().catch(() => {});
      throw error;
    }
  }

  private async sweepTemporaryFiles(owner: string | null, now: Date, dryRun: boolean): Promise<number> {
    const ownerDirs = owner
      ? [createHash('sha256').update(owner).digest('hex').slice(0, 24)]
      : (await readdir(this.root, { withFileTypes: true }).catch(() => []))
        .filter(entry => entry.isDirectory() && /^[0-9a-f]{24}$/.test(entry.name))
        .map(entry => entry.name);
    let removed = 0;
    for (const ownerDir of ownerDirs) {
      const dir = join(this.root, ownerDir);
      if (!(await lstat(dir).catch(() => null))?.isDirectory()) continue;
      for (const name of await readdir(dir).catch(() => [] as string[])) {
        if (pendingPayload.test(name)) {
          if (await reconcilePayload(this.db, join(dir, name), dryRun, owner ?? undefined)) removed += 1;
          continue;
        }
        if (!TEMPORARY_FILE.test(name)) continue;
        const path = join(dir, name);
        const info = await stat(path).catch(() => null);
        if (!info?.isFile() || now.getTime() - info.mtimeMs < TEMPORARY_FILE_AGE_MS) continue;
        if (!dryRun) {
          const gone = await unlink(path).then(() => true, () => false);
          if (!gone) continue;
        }
        removed += 1;
      }
    }
    return removed;
  }

  private async sweepOrphanedUploads(
    owner: string | null,
    now: Date,
    uploadTtlMs: number,
    dryRun: boolean,
  ): Promise<number> {
    const uploadsRoot = join(this.root, '_uploads');
    const ownerDirs = owner
      ? [createHash('sha256').update(owner).digest('hex').slice(0, 24)]
      : (await readdir(uploadsRoot, { withFileTypes: true }).catch(() => []))
        .filter(entry => entry.isDirectory() && /^[0-9a-f]{24}$/.test(entry.name))
        .map(entry => entry.name);
    if (!ownerDirs.length) return 0;

    const { rows } = await this.db.query<{ owner: string; ontology: string; path: string }>(
      `SELECT owner, ontology, config->>'path' AS path
       FROM ${this.db.schema}.data_connections
       WHERE config->>'path' LIKE 'upload:%'
         AND ($1::text IS NULL OR owner = $1)`,
      [owner],
    );
    const referenced = new Set<string>();
    for (const row of rows) {
      if (!row.path?.startsWith('upload:')) continue;
      const filename = row.path.slice('upload:'.length);
      if (!STAGED_UPLOAD_FILENAME.test(filename)) continue;
      const ownerHash = createHash('sha256').update(row.owner).digest('hex').slice(0, 24);
      const ontologyHash = createHash('sha256').update(row.ontology).digest('hex').slice(0, 24);
      referenced.add(join(uploadsRoot, ownerHash, ontologyHash, filename));
    }

    let removed = 0;
    for (const ownerDir of ownerDirs) {
      const ownerPath = join(uploadsRoot, ownerDir);
      const ontologyDirs = (await readdir(ownerPath, { withFileTypes: true }).catch(() => []))
        .filter(entry => entry.isDirectory() && /^[0-9a-f]{24}$/.test(entry.name))
        .map(entry => entry.name);
      for (const ontologyDir of ontologyDirs) {
        const dir = join(ownerPath, ontologyDir);
        for (const name of await readdir(dir).catch(() => [] as string[])) {
          if (!STAGED_UPLOAD_FILENAME.test(name) && !TEMPORARY_FILE.test(name)) continue;
          const filePath = join(dir, name);
          if (referenced.has(filePath)) continue;
          const info = await stat(filePath).catch(() => null);
          if (!info?.isFile() || now.getTime() - info.mtimeMs < uploadTtlMs) continue;
          if (!dryRun) {
            const gone = await unlink(filePath).then(() => true, () => false);
            if (!gone) continue;
          }
          removed += 1;
        }
      }
    }
    return removed;
  }
}

export interface DeliveryRetentionRun {
  /** Days builds, row outcomes and lineage edges are kept. Each object's latest lineage is kept regardless. */
  days: number;
  /** Days snapshot payload files are kept. */
  payloadDays: number;
  /** Milliseconds an unreferenced staged upload under `_uploads/` is kept before pruning (default: 24h). */
  uploadTtlMs?: number;
  owner?: string;
  dryRun?: boolean;
  now?: Date;
}

/**
 * The scheduled delivery maintenance: expires old pipeline builds while keeping each object's latest lineage, then
 * removes snapshot payloads past their window. Without a snapshot root, payloads are left alone.
 */
export async function pruneDeliveryArtifacts(db: Database, snapshotStorageRoot: string | undefined, run: DeliveryRetentionRun) {
  const { rows: [rls] } = await db.query<{ restricted: boolean }>(
    `SELECT coalesce(row_security_active(to_regclass($1)), false) OR coalesce(row_security_active(to_regclass($2)), false)
       AS restricted`,
    [`${db.schema}.pipeline_builds`, `${db.schema}.input_snapshots`],
  );
  if (rls?.restricted) {
    throw new Error('Delivery retention reads every owner\'s rows: run it with the schema owner\'s connection (ADMIN_DATABASE_URL)');
  }
  const artifacts = await new DeliveryArtifactRetention(db).prune({
    days: run.days, now: run.now, owner: run.owner, dryRun: run.dryRun, preserveLatestObjectOutcomes: true,
  });
  const payloads = snapshotStorageRoot
    ? await new SnapshotPayloadRetention(db, snapshotStorageRoot).prune({
      days: run.payloadDays, now: run.now, owner: run.owner, dryRun: run.dryRun, uploadTtlMs: run.uploadTtlMs,
    })
    : null;
  let stagedSql: StagedSqlRetentionResult | null = null;
  try {
    stagedSql = await new StagedOntologySqlService(db).reapExpired({
      now: run.now,
      owner: run.owner,
      dryRun: run.dryRun,
      snapshotTtlMs: run.payloadDays * 86_400_000,
    });
  } catch {
    // Optional if Ballista binaries are unconfigured in minimal CLI environments
  }
  return { artifacts, payloads, stagedSql };
}

export interface OperationalStorageCompactionOptions extends DeliveryRetentionRun {
  /** Days `index_transactions.input` JSONB payloads are retained after apply/cancel (default: 7). */
  indexPayloadDays?: number;
  /** Days `function_invocations` telemetry rows are retained (default: 14). */
  functionInvocationDays?: number;
  /** Minimum age in days before superseded `emitted` pipeline row outcomes are compacted (default: 3). */
  supersededOutcomeDays?: number;
  /** Latest succeeded builds per pipeline whose emitted outcomes are always retained (default: 5). */
  keepBuildsPerPipeline?: number;
}

export interface OperationalStorageCompactionResult {
  delivery: Awaited<ReturnType<typeof pruneDeliveryArtifacts>>;
  supersededOutcomes: SupersededOutcomeCompactionResult;
  indexPayloads: IndexPayloadCompactionResult;
  prunedFunctionInvocations: number;
}

/**
 * Full online operational storage lifecycle & compaction sweep:
 * 1. Prunes expired pipeline builds, snapshot payloads, and expired staged SQL snapshots (`pruneDeliveryArtifacts`).
 * 2. Compacts superseded `emitted` `pipeline_row_outcomes` in lock-safe batches while preserving latest object lineage & quarantined rows.
 * 3. Strips bulky JSONB `input` payloads from applied/canceled `index_transactions` past `indexPayloadDays` while keeping digests & watermarks.
 * 4. Prunes expired `function_invocations` rows in bounded batches past `functionInvocationDays`.
 */
export async function compactOperationalStorage(
  db: Database,
  snapshotStorageRoot: string | undefined,
  options: OperationalStorageCompactionOptions,
): Promise<OperationalStorageCompactionResult> {
  const delivery = await pruneDeliveryArtifacts(db, snapshotStorageRoot, options);
  const supersededOutcomes = await compactSupersededPipelineOutcomes(db, {
    days: options.supersededOutcomeDays ?? 3,
    keepBuildsPerPipeline: options.keepBuildsPerPipeline ?? 5,
    owner: options.owner,
    dryRun: options.dryRun,
    now: options.now,
  });
  const indexPayloads = await compactIndexTransactionPayloads(db, {
    days: options.indexPayloadDays ?? 7,
    owner: options.owner,
    dryRun: options.dryRun,
    now: options.now,
  });
  const prunedFunctionInvocations = await new FunctionInvocations(db).prune({
    days: options.functionInvocationDays ?? 14,
    owner: options.owner,
    dryRun: options.dryRun,
    now: options.now,
  });
  return {
    delivery,
    supersededOutcomes,
    indexPayloads,
    prunedFunctionInvocations,
  };
}
