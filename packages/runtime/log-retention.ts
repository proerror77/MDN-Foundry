import { captureTimeSql, fullyIndexedSql } from './pipeline-visibility.js';
import { spawn } from 'node:child_process';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { createHash, randomUUID } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { mkdir, rename, rm } from 'node:fs/promises';
import { foundryEnv } from '../core/env-compat.js';
import { dirname, join } from 'node:path';
import { Ontology } from '../ontology/model.js';
import { processLogTarget } from '../ontology/process-definition.js';
import type { Database, Sql } from './database.js';

/**
 * Commit log retention (platform plan, "提交日志保留"; the user chose 90 days on 2026-11-27). Rows of `edit_history`,
 * `link_history` and `change_commits` older than the retention are archived to Parquet, one file per owner, table and
 * month, and deleted once the archive reads back identical. The archive stays queryable through `eigos-archive read`.
 *
 * Kept in the tables whatever their age:
 * - history rows of object types a ProcessLog tracks in any active or retired release: those rows are the ProcessLog
 *   objects, which Machinery analyzes up to 366 days back;
 * - commits after the cutoff, or not yet consumed by a change subscription, an open Scenario's sync, or an object rule;
 * - a commit that still has a kept history row.
 *
 * It runs as a maintenance command with a role that owns the tables; the runtime roles cannot delete history.
 */

export const archiveTables = ['edit_history', 'link_history', 'change_commits'] as const;
export type ArchiveTable = typeof archiveTables[number];
export type ArchivedRow = Record<string, string | null>;
export type ArchiveFilter = Partial<Record<'owner' | 'type' | 'id' | 'fromType' | 'fromId' | 'toType' | 'toId' | 'requestId' | 'taskId'
  | 'after' | 'from' | 'to' | 'limit', string>>;

const maxCommit = '9223372036854775807';
const utc = (column: string) => `to_char(${column} AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`;
/** The archive's columns as text, in its column order, selected from a table aliased `h` with its commit `c`. */
const selections: Record<ArchiveTable, string> = {
  edit_history: `h.sequence::text AS sequence,h.projection,h.release,h.owner,h.type,h.id,h.operation,h.source,
    h.before_values::text AS before_values,h.after_values::text AS after_values,h.actor,${utc('h.happened_at')} AS happened_at,
    h.action,h.request_id,h.task_id,${utc('h.observed_at')} AS observed_at,h.executor_kind,h.executor_id,h.xact::text AS xact,
    c.commit_seq::text AS commit_seq,${utc('h.valid_from')} AS valid_from,${utc('h.valid_to')} AS valid_to,
    h.supersedes_sequence::text AS supersedes_sequence`,
  link_history: `h.sequence::text AS sequence,h.projection,h.release,h.owner,h.type,h.from_type,h.from_id,h.to_type,h.to_id,h.operation,
    h.source,h.actor,h.action,h.request_id,h.task_id,h.executor_kind,h.executor_id,${utc('h.happened_at')} AS happened_at,
    h.xact::text AS xact,c.commit_seq::text AS commit_seq,${utc('h.valid_from')} AS valid_from,${utc('h.valid_to')} AS valid_to,
    h.supersedes_sequence::text AS supersedes_sequence`,
  change_commits: `h.owner,h.xact::text AS xact,h.commit_seq::text AS commit_seq,${utc('h.committed_at')} AS committed_at`,
};
const keyOf: Record<ArchiveTable, string> = { edit_history: 'sequence', link_history: 'sequence', change_commits: 'commit_seq' };
/** A digest of rows in archive order that depends on neither how they were stored nor the order of their keys. */
export const contentDigest = (rows: ArchivedRow[]) => {
  const hash = createHash('sha256');
  for (const row of rows) hash.update(JSON.stringify(Object.keys(row).sort().map(key => [key, row[key]])) + '\n');
  return hash.digest('hex');
};
const ownerKey = (owner: string) => createHash('sha256').update(owner).digest('hex').slice(0, 32);
const monthStart = (month: string) => `${month}-01T00:00:00Z`;
const nextMonth = (month: string) => {
  const [year, value] = month.split('-').map(Number) as [number, number];
  return value === 12 ? `${year + 1}-01` : `${year}-${String(value + 1).padStart(2, '0')}`;
};

/** Spawns the `eigos-archive` codec of the kernel crate. */
export class ArchiveCodec {
  constructor(readonly binary: string) {}

  /** Writes rows in archive order to a new Parquet file and returns how many it wrote. */
  async write(table: ArchiveTable, file: string, rows: ArchivedRow[]) {
    const output = await this.run(['write', table, file], rows.map(row => JSON.stringify(row) + '\n'));
    return (JSON.parse(output.trim()) as { rows: number }).rows;
  }

  /** The rows of the files that match the filter, in history or commit order. */
  async read(table: ArchiveTable, filter: ArchiveFilter, files: string[]): Promise<ArchivedRow[]> {
    if (!files.length) return [];
    const output = await this.run(['read', table, JSON.stringify(filter), ...files], []);
    return output.split('\n').filter(Boolean).map(line => JSON.parse(line) as ArchivedRow);
  }

  private run(args: string[], input: string[]) {
    return new Promise<string>((resolve, reject) => {
      const child = spawn(this.binary, args, { stdio: ['pipe', 'pipe', 'pipe'] });
      const out: Buffer[] = [], err: Buffer[] = [];
      child.stdout.on('data', chunk => out.push(chunk));
      child.stderr.on('data', chunk => err.push(chunk));
      child.once('error', reject);
      const pipe = pipeline(Readable.from(input), child.stdin).catch((error: unknown) => ({ error }));
      child.once('close', async code => {
        // A codec that exits early can also close its input pipe. Keep the codec's error and let the caller roll back.
        if (code !== 0) return reject(new Error(`eigos-archive ${args[0]} failed: ${Buffer.concat(err).toString().trim()}`));
        const failure = await pipe;
        if (failure) return reject(failure.error);
        resolve(Buffer.concat(out).toString());
      });
    });
  }
}

/** The archive this process reads, from EIGOS_LOG_ARCHIVE_DIR and EIGOS_ARCHIVE_BIN, if both are set. */
export function configuredArchive(): { dir: string; codec: ArchiveCodec } | undefined {
  const dir = foundryEnv('LOG_ARCHIVE_DIR'), binary = foundryEnv('ARCHIVE_BIN');
  return dir && binary ? { dir, codec: new ArchiveCodec(binary) } : undefined;
}

export async function initializeLogArchives(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.log_archives (
    owner text NOT NULL, month text NOT NULL CHECK (month ~ '^[0-9]{4}-[0-9]{2}$'),
    table_name text NOT NULL CHECK (table_name IN ('edit_history','link_history','change_commits')),
    path text NOT NULL, rows bigint NOT NULL, sha256 text NOT NULL, content text NOT NULL,
    first_key bigint NOT NULL, last_key bigint NOT NULL, archived_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (owner, month, table_name))`);
}

export type RetentionOptions = { days: number; archive: string; codec: ArchiveCodec; now?: Date };
export type ArchivedMonth = { owner: string; month: string; boundary: string; rows: Record<ArchiveTable, number> };

export class LogRetention {
  constructor(private readonly db: Database, private readonly options: RetentionOptions) {
    if (!Number.isInteger(options.days) || options.days < 1) throw new Error('Retention needs a positive number of days');
  }

  private retained?: Promise<string[]>;
  private get cutoff() { return new Date((this.options.now ?? new Date()).getTime() - this.options.days * 86400000); }
  /** The start of the cutoff's month: only months before it are complete before the cutoff. */
  private get cutoffMonth() { return monthStart(this.cutoff.toISOString().slice(0, 7)); }

  /** Object types a ProcessLog tracks in any active or retired release: their history is ProcessLog data. */
  async retainedTypes(client?: Sql) {
    return this.retained ??= (async () => {
      const rows = (await this.db.query<{ body: unknown }>(`SELECT DISTINCT body FROM ${this.db.schema}.releases
        WHERE state IN ('active','retired')`, [], client)).rows;
      const types = new Set<string>();
      for (const { body } of rows) {
        const model = new Ontology(body, { published: true });
        for (const type of model.resolvedDocument.objectTypes) {
          const target = processLogTarget(model, type.apiName);
          if (target) types.add(target.objectType);
        }
      }
      return [...types].sort();
    })();
  }

  /**
   * The first commit of the owner that must stay: the first after the cutoff, or the earliest position a change
   * subscription, an open Scenario's sync or an enabled object rule still reads after. Commits before it may go.
   */
  async boundary(owner: string, client?: Sql) {
    const s = this.db.schema;
    const { rows: [row] } = await this.db.query<{ boundary: string }>(`SELECT least(
        coalesce((SELECT min(commit_seq) FROM ${s}.change_commits WHERE owner=$1 AND committed_at>=$2),
          (SELECT coalesce(max(commit_seq),0)+1 FROM ${s}.change_commits WHERE owner=$1)),
        coalesce((SELECT min(position) FROM ${s}.change_subscriptions WHERE owner=$1 AND cancelled_at IS NULL),$3::bigint),
        coalesce((SELECT min(watch_commit) FROM ${s}.observation_interests WHERE owner=$1 AND state='watching' AND watch_commit IS NOT NULL),$3::bigint),
        coalesce((SELECT min(c.position) FROM ${s}.semantic_index_cursors c JOIN ${s}.ontology active ON active.id=c.ontology AND active.release=c.release WHERE c.owner=$1 AND c.state='active'),$3::bigint),
        coalesce((SELECT min(sync_position) FROM ${s}.scenarios WHERE owner=$1 AND kind='persisted' AND state='open'
          AND sync_position IS NOT NULL),$3::bigint),
        coalesce((SELECT min(CASE WHEN process_cursor IS NOT NULL THEN process_commit ELSE match_commit END) FROM ${s}.object_rules
          WHERE owner=$1 AND enabled AND NOT (body ? 'machineryReview')
            AND (process_cursor IS NOT NULL OR match_commit IS NOT NULL)),$3::bigint))::text AS boundary`,
      [owner, this.cutoff, maxCommit], client);
    return row!.boundary;
  }

  /**
   * Months of each owner that can be archived, oldest first: they end before the cutoff, all their commits lie before
   * the owner's boundary, and they are not archived yet. History from before the commit journal counts by its time.
   */
  async plan(owner?: string) {
    const s = this.db.schema, before = this.cutoffMonth;
    const owners = owner ? [owner] : (await this.db.query<{ owner: string }>(`SELECT owner FROM ${s}.change_commits WHERE committed_at<$1
      UNION SELECT owner FROM ${s}.edit_history WHERE xact IS NULL AND happened_at<$1 ORDER BY owner`, [before])).rows.map(row => row.owner);
    const months: { owner: string; month: string; boundary: string }[] = [];
    for (const candidate of owners) {
      const boundary = await this.boundary(candidate);
      const rows = (await this.db.query<{ month: string; blocked: boolean }>(`WITH activity AS (
          SELECT to_char(committed_at AT TIME ZONE 'UTC','YYYY-MM') AS month, commit_seq>=$3::bigint AS blocked
            FROM ${s}.change_commits WHERE owner=$1 AND committed_at<$2
          UNION ALL SELECT to_char(happened_at AT TIME ZONE 'UTC','YYYY-MM'), $3::bigint=0
            FROM ${s}.edit_history WHERE owner=$1 AND xact IS NULL AND happened_at<$2)
        SELECT month, bool_or(blocked) AS blocked FROM activity a
        WHERE NOT EXISTS (SELECT 1 FROM ${s}.log_archives l WHERE l.owner=$1 AND l.month=a.month)
        GROUP BY month ORDER BY month`, [candidate, before, boundary])).rows;
      // A month after a blocked one waits too, so that the archive never has a gap before kept history.
      for (const row of rows) { if (row.blocked) break; months.push({ owner: candidate, month: row.month, boundary }); }
    }
    return months;
  }

  /** Archives one owner's month, deletes what it archived, and returns how many rows of each table moved. */
  async archiveMonth(owner: string, month: string): Promise<ArchivedMonth | undefined> {
    const s = this.db.schema, { codec, archive } = this.options;
    const written: string[] = [];
    try {
      return await this.db.transaction(async client => {
        await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
        // The history tables isolate owners; a maintenance role that owns them still reads one owner at a time here.
        await this.db.setOwner(client, owner);
        const boundary = await this.boundary(owner, client);
        const [start, end] = [monthStart(month), monthStart(nextMonth(month))];
        if (new Date(end) > new Date(this.cutoffMonth)) return undefined;
        const { rows: [window] } = await this.db.query<{ blocked: boolean; legacy: string }>(`SELECT
            EXISTS (SELECT 1 FROM ${s}.change_commits WHERE owner=$1 AND committed_at>=$2 AND committed_at<$3 AND commit_seq>=$4::bigint) AS blocked,
            (SELECT legacy_end::text FROM ${s}.change_journal) AS legacy`, [owner, start, end, boundary], client);
        if (window!.blocked) return undefined;
        const retained = await this.retainedTypes(client);
        const values = [owner, start, end, boundary, retained];
        // The month's commits, and its history rows except those a ProcessLog tracks.
        const commitsOfMonth = `SELECT xact FROM ${s}.change_commits WHERE owner=$1 AND committed_at>=$2 AND committed_at<$3 AND commit_seq<$4::bigint`;
        const queries: Record<ArchiveTable, string> = {
          edit_history: `SELECT ${selections.edit_history} FROM ${s}.edit_history h
            LEFT JOIN ${s}.change_commits c ON c.owner=h.owner AND c.xact=h.xact
            WHERE h.owner=$1 AND h.type<>ALL($5::text[]) AND (h.xact IN (${commitsOfMonth})
              OR (h.xact IS NULL AND $4::bigint>0 AND h.happened_at>=$2 AND h.happened_at<$3))
            ORDER BY h.sequence`,
          link_history: `SELECT ${selections.link_history} FROM ${s}.link_history h
            JOIN ${s}.change_commits c ON c.owner=h.owner AND c.xact=h.xact
            WHERE h.owner=$1 AND h.xact IN (${commitsOfMonth}) ORDER BY h.sequence`,
          // A commit goes only when no kept history row refers to it.
          change_commits: `SELECT ${selections.change_commits} FROM ${s}.change_commits h
            WHERE h.owner=$1 AND h.committed_at>=$2 AND h.committed_at<$3 AND h.commit_seq<$4::bigint
              AND NOT EXISTS (SELECT 1 FROM ${s}.edit_history e WHERE e.owner=h.owner AND e.xact=h.xact AND e.type=ANY($5::text[]))
            ORDER BY h.commit_seq`,
        };
        const rows = {} as Record<ArchiveTable, ArchivedRow[]>;
        // Each statement takes only the parameters it refers to.
        for (const table of archiveTables)
          rows[table] = (await this.db.query<ArchivedRow>(queries[table], table === 'link_history' ? values.slice(0, 4) : values, client)).rows;
        if (archiveTables.every(table => !rows[table].length)) return undefined;
        const counts = {} as Record<ArchiveTable, number>;
        for (const table of archiveTables) {
          counts[table] = rows[table].length;
          if (!rows[table].length) continue;
          const relative = join(ownerKey(owner), table, `${month}.parquet`), file = join(archive, relative);
          const partial = join(dirname(file), `${month}.${randomUUID()}.partial.parquet`);
          await mkdir(dirname(file), { recursive: true, mode: 0o700 });
          written.push(partial);
          if (await codec.write(table, partial, rows[table]) !== rows[table].length) throw new Error(`The ${table} archive lost rows`);
          // The archive must read back as exactly the rows it replaces.
          const back = await codec.read(table, {}, [partial]), content = contentDigest(rows[table]);
          if (back.length !== rows[table].length || contentDigest(back) !== content) throw new Error(`The ${table} archive does not read back`);
          const sha256 = await fileDigest(partial);
          await rename(partial, file);
          written.splice(written.indexOf(partial), 1, file);
          const keys = rows[table].map(row => row[keyOf[table]]!);
          await this.db.query(`INSERT INTO ${s}.log_archives(owner,month,table_name,path,rows,sha256,content,first_key,last_key)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8::bigint,$9::bigint)`, [owner, month, table, relative, rows[table].length, sha256, content, keys[0], keys.at(-1)], client);
          const deleted = await this.db.query(`DELETE FROM ${s}.${table} WHERE owner=$1 AND ${keyOf[table]}=ANY($2::bigint[])`, [owner, keys], client);
          if (deleted.rowCount !== keys.length) throw new Error(`The ${table} rows changed while archiving`);
        }
        written.length = 0;
        return { owner, month, boundary, rows: counts };
      });
    } catch (error) {
      // A file of a month the manifest does not record is never read; removing it keeps the archive tidy.
      for (const file of written) await rm(file, { force: true });
      throw error;
    }
  }

  /** Archives every month that can be archived, at most `limit`. */
  async run(options: { owner?: string; limit?: number } = {}) {
    const done: ArchivedMonth[] = [];
    for (const { owner, month } of await this.plan(options.owner)) {
      if (options.limit !== undefined && done.length >= options.limit) break;
      const result = await this.archiveMonth(owner, month);
      if (result) done.push(result);
    }
    return done;
  }
}

async function fileDigest(file: string) {
  const hash = createHash('sha256');
  for await (const chunk of createReadStream(file)) hash.update(chunk as Buffer);
  return hash.digest('hex');
}

/**
 * History of one owner across the tables and the archive, in order: what an audit reads. The archive holds rows the
 * tables no longer do, so the two never overlap.
 */
export async function auditHistory(db: Database, archive: string | undefined, codec: ArchiveCodec | undefined, table: 'edit_history' | 'link_history',
  filter: ArchiveFilter & { owner: string }) {
  const s = db.schema, values: unknown[] = [filter.owner];
  const where = ['h.owner=$1'];
  const add = (column: string, value: string | undefined, operator = '=') => {
    if (value === undefined) return;
    values.push(value);
    where.push(`${column}${operator}$${values.length}`);
  };
  add('h.type', filter.type);
  if (table === 'edit_history') add('h.id', filter.id);
  else { add('h.from_type', filter.fromType); add('h.from_id', filter.fromId); add('h.to_type', filter.toType); add('h.to_id', filter.toId); }
  add('h.request_id', filter.requestId);
  add('h.task_id', filter.taskId);
  add('h.happened_at', filter.from, '>=');
  add('h.happened_at', filter.to, '<');
  const live = (await db.query<ArchivedRow>(`SELECT ${selections[table]} FROM ${s}.${table} h
    LEFT JOIN ${s}.change_commits c ON c.owner=h.owner AND c.xact=h.xact WHERE ${where.join(' AND ')} ORDER BY h.sequence`, values)).rows;
  let archived: ArchivedRow[] = [];
  if (archive && codec) {
    const files = (await db.query<{ path: string }>(`SELECT path FROM ${s}.log_archives WHERE owner=$1 AND table_name=$2 ORDER BY month`,
      [filter.owner, table])).rows.map(row => join(archive, row.path));
    archived = await codec.read(table, filter, files);
  }
  return [...archived, ...live].sort((a, b) => Number(BigInt(a.sequence!) - BigInt(b.sequence!)));
}

export interface DeliveryArtifactRetentionOptions {
  days: number;
  now?: Date;
  owner?: string;
  dryRun?: boolean;
  /** Minimum latest builds retained per (owner, ontology, pipeline_id) regardless of age. Defaults to 1. */
  preserveLatestBuildsPerPipeline?: number;
  /**
   * Keep every object's latest lineage regardless of age: an expired build that produced an object's latest row
   * outcome keeps its build record, its lineage edges and the outcomes of the objects it last produced. Its other
   * outcomes are deleted.
   */
  preserveLatestObjectOutcomes?: boolean;
}

export interface DeliveryArtifactRetentionResult {
  dryRun: boolean;
  cutoff: string;
  deleted: {
    pipelineRowOutcomes: number;
    quarantinedRows: number;
    lineageEdges: number;
    pipelineBuilds: number;
    candidateBundleEvaluations: number;
  };
  /** Present with `preserveLatestObjectOutcomes`: expired builds kept for object lineage, and outcomes they shed. */
  objectLineage?: { retainedBuilds: number; supersededOutcomes: number };
}

/**
 * Maintenance retention for Foundry 0.10.0 D1/D2 high-volume tables (`pipeline_row_outcomes`, resolved
 * `quarantined_rows`, `lineage_edges`, `pipeline_builds`, and superseded/stale `candidate_bundle_evaluations`).
 *
 * Safety invariants (never deleted regardless of age):
 * - Open `quarantined_rows` (`state = 'open'`);
 * - The latest `preserveLatestBuildsPerPipeline` (default 1) builds of every pipeline and all ancestors referenced
 *   via `parent_build_id` by any kept build;
 * - Any build referenced by an open or non-expired quarantined row, by a recent `execution_trace` row, or by
 *   `pipeline_sync_schedules.last_build_id`;
 * - The most recent captured and fully indexed ordinary batches for each active pipeline publication;
 * - The latest evaluation per `(bundle_digest, policy)` for any non-superseded bundle or any bundle referenced by
 *   `bundle_activation_receipts`;
 * - `bundle_activation_receipts`, `pipeline_definitions`, `data_connections`, and `solution_installations`.
 */
export class DeliveryArtifactRetention {
  constructor(private readonly db: Database) {}

  async prune(options: DeliveryArtifactRetentionOptions): Promise<DeliveryArtifactRetentionResult> {
    if (!Number.isInteger(options.days) || options.days < 1) {
      throw new Error('Delivery artifact retention needs a positive integer number of days');
    }
    const preserveLatest = options.preserveLatestBuildsPerPipeline ?? 1;
    if (!Number.isInteger(preserveLatest) || preserveLatest < 1) {
      throw new Error('preserveLatestBuildsPerPipeline must be a positive integer');
    }
    const now = options.now ?? new Date();
    const cutoff = new Date(now.getTime() - options.days * 86_400_000);
    const owner = options.owner ?? null;
    const dryRun = options.dryRun ?? false;
    const s = this.db.schema;

    return this.db.transaction(async client => {
      await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);

      // Acquire before the first REPEATABLE READ snapshot. Bundle build IDs live in JSON, so
      // there is no FK to protect an in-flight publication. A busy publisher wins immediately.
      if (!dryRun) await this.db.query(`LOCK TABLE ${s}.candidate_bundles IN SHARE MODE NOWAIT`, [], client);

      // 1. Identify builds eligible for pruning: older than cutoff, not in latest N per pipeline,
      //    not referenced by open/recent quarantined rows, recent execution_trace, or any kept descendant build.
      const { rows: buildRows } = await this.db.query<{ id: string }>(
        `WITH RECURSIVE ranked AS (
           SELECT id, parent_build_id, owner, ontology, pipeline_id, index_tx_ids,
             ROW_NUMBER() OVER (PARTITION BY owner, ontology, pipeline_id ORDER BY started_at DESC, id DESC) AS rn,
             coalesce(finished_at, started_at) AS completed_at
           FROM ${s}.pipeline_builds
           WHERE ($1::text IS NULL OR owner = $1)
         ),
         observations AS MATERIALIZED (
           SELECT b.id,b.pipeline_id,b.started_at,${captureTimeSql(s)} AS observed_at,
             ${fullyIndexedSql(s)} AS indexed
           FROM ${s}.pipeline_builds b
           JOIN ${s}.ontology active ON active.id=b.ontology AND active.release=b.release
           WHERE ($1::text IS NULL OR b.owner=$1) AND b.mode<>'replay_quarantined'
         ),
         freshness_evidence AS (
           (SELECT DISTINCT ON (pipeline_id) id FROM observations
            ORDER BY pipeline_id,observed_at DESC NULLS LAST,started_at DESC,id DESC)
           UNION
           (SELECT DISTINCT ON (pipeline_id) id FROM observations WHERE indexed AND observed_at IS NOT NULL
            ORDER BY pipeline_id,observed_at DESC,started_at DESC,id DESC)
         ),
         bundle_builds AS (${bundleBuildsSql(s, true)}),
         directly_kept AS (
           SELECT r.id
           FROM ranked r
           WHERE r.rn <= $2 OR r.id IN (SELECT id FROM freshness_evidence)
             OR (r.owner, r.ontology, r.pipeline_id::text, r.id::text) IN (SELECT * FROM bundle_builds)
             OR r.completed_at >= $3
             OR EXISTS (
               SELECT 1 FROM ${s}.index_transactions i
               WHERE i.id = ANY(r.index_tx_ids) AND i.input ? 'replacement' AND i.state IN ('pending','failed')
             )
             OR EXISTS (
               SELECT 1 FROM ${s}.quarantined_rows q
               WHERE (q.build_id = r.id OR q.replayed_build_id = r.id)
                 AND (q.state = 'open' OR coalesce(q.resolved_at, q.created_at) >= $3)
             )
             OR EXISTS (
               SELECT 1 FROM ${s}.execution_trace t
               WHERE t.pipeline_build_id = r.id AND t.occurred_at >= $3
             )
             OR EXISTS (
               SELECT 1 FROM ${s}.pipeline_sync_schedules ps
               WHERE ps.last_build_id = r.id
             )
         ),
         build_links AS (
           SELECT id AS from_id, parent_build_id AS to_id
           FROM ${s}.pipeline_builds WHERE parent_build_id IS NOT NULL
           UNION
           SELECT build_id AS from_id, replayed_build_id AS to_id
           FROM ${s}.quarantined_rows WHERE replayed_build_id IS NOT NULL
         ),
         kept_chain AS (
           SELECT id FROM directly_kept
           UNION
           SELECT bl.to_id
           FROM build_links bl
           JOIN kept_chain kc ON kc.id = bl.from_id
         )
         SELECT r.id
         FROM ranked r
         WHERE NOT EXISTS (SELECT 1 FROM kept_chain kc WHERE kc.id = r.id)`,
        [owner, preserveLatest, cutoff],
        client,
      );
      const objectLineageBuildIds = options.preserveLatestObjectOutcomes
        ? await this.objectLineageBuilds(buildRows.map(r => r.id), owner, client)
        : [];
      const retainedForObjects = new Set(objectLineageBuildIds);
      const prunableBuildIds = buildRows.map(r => r.id).filter(id => !retainedForObjects.has(id));

      // 2. Count / delete dependent row outcomes for prunable builds first (frees FK to quarantined_rows).
      const { rows: [outcomeRow] } = await this.db.query<{ n: number }>(
        `SELECT count(*)::int AS n FROM ${s}.pipeline_row_outcomes WHERE build_id = ANY($1::uuid[])`,
        [prunableBuildIds],
        client,
      );
      const { rows: [supersededRow] } = objectLineageBuildIds.length
        ? await this.db.query<{ n: number }>(
          `SELECT count(*)::int AS n FROM ${s}.pipeline_row_outcomes o
           WHERE o.build_id = ANY($1::uuid[]) AND ${supersededOutcome(s)}`,
          [objectLineageBuildIds],
          client,
        )
        : { rows: [{ n: 0 }] };
      const supersededOutcomes = supersededRow?.n ?? 0;
      const pipelineRowOutcomes = (outcomeRow?.n ?? 0) + supersededOutcomes;

      // 3. Identify resolved & expired quarantined_rows whose referencing outcomes are all being pruned.
      const { rows: quarantinedRowsToDelete } = await this.db.query<{ id: string }>(
        `SELECT q.id
         FROM ${s}.quarantined_rows q
         WHERE ($1::text IS NULL OR q.owner = $1)
           AND q.state IN ('replayed', 'dismissed')
           AND coalesce(q.resolved_at, q.created_at) < $2
           AND NOT EXISTS (
             SELECT 1 FROM ${s}.pipeline_row_outcomes o
             WHERE o.quarantined_row_id = q.id
               AND NOT (o.build_id = ANY($3::uuid[]))
           )`,
        [owner, cutoff, prunableBuildIds],
        client,
      );
      const prunableQuarantinedIds = quarantinedRowsToDelete.map(r => r.id);

      // 4. Count lineage_edges attached to prunable builds.
      const { rows: [lineageRow] } = await this.db.query<{ n: number }>(
        `SELECT count(*)::int AS n FROM ${s}.lineage_edges WHERE build_id = ANY($1::uuid[])`,
        [prunableBuildIds],
        client,
      );
      const lineageEdges = lineageRow?.n ?? 0;

      // 5. Identify prunable candidate_bundle_evaluations: older than cutoff, never removing the latest
      //    evaluation per (bundle_digest, policy) of any non-superseded or activated bundle.
      const { rows: evalRowsToDelete } = await this.db.query<{ id: string }>(
        `WITH ranked_evals AS (
           SELECT e.id, e.bundle_digest, e.owner, e.recorded_at, e.expires_at,
             ROW_NUMBER() OVER (PARTITION BY e.bundle_digest, e.policy ORDER BY e.sequence DESC) AS rn
           FROM ${s}.candidate_bundle_evaluations e
           WHERE ($1::text IS NULL OR e.owner = $1)
         )
         SELECT re.id
         FROM ranked_evals re
         JOIN ${s}.candidate_bundles cb ON cb.bundle_digest = re.bundle_digest
         WHERE re.recorded_at < $2
           AND (
             re.rn > 1
             OR (
               cb.state = 'superseded'
               AND NOT EXISTS (
                 SELECT 1 FROM ${s}.bundle_activation_receipts r WHERE r.bundle_digest = cb.bundle_digest
               )
             )
           )`,
        [owner, cutoff],
        client,
      );
      const prunableEvalIds = evalRowsToDelete.map(r => r.id);

      if (!dryRun) {
        if (prunableBuildIds.length) {
          await this.db.query(
            `DELETE FROM ${s}.pipeline_row_outcomes WHERE build_id = ANY($1::uuid[])`,
            [prunableBuildIds],
            client,
          );
          await this.db.query(
            `DELETE FROM ${s}.lineage_edges WHERE build_id = ANY($1::uuid[])`,
            [prunableBuildIds],
            client,
          );
        }
        if (objectLineageBuildIds.length) {
          await this.db.query(
            `DELETE FROM ${s}.pipeline_row_outcomes o WHERE o.build_id = ANY($1::uuid[]) AND ${supersededOutcome(s)}`,
            [objectLineageBuildIds],
            client,
          );
        }
        if (prunableQuarantinedIds.length) {
          await this.db.query(
            `DELETE FROM ${s}.quarantined_rows WHERE id = ANY($1::uuid[])`,
            [prunableQuarantinedIds],
            client,
          );
        }
        if (prunableBuildIds.length) {
          // Clear internal parent pointers among doomed builds before deleting to avoid self-FK ordering failures.
          await this.db.query(
            `UPDATE ${s}.pipeline_builds SET parent_build_id = NULL WHERE id = ANY($1::uuid[])`,
            [prunableBuildIds],
            client,
          );
          await this.db.query(
            `DELETE FROM ${s}.pipeline_builds WHERE id = ANY($1::uuid[])`,
            [prunableBuildIds],
            client,
          );
        }
        if (prunableEvalIds.length) {
          await this.db.query(
            `DELETE FROM ${s}.candidate_bundle_evaluations WHERE id = ANY($1::uuid[])`,
            [prunableEvalIds],
            client,
          );
        }
      }

      return {
        dryRun,
        cutoff: cutoff.toISOString(),
        deleted: {
          pipelineRowOutcomes,
          quarantinedRows: prunableQuarantinedIds.length,
          lineageEdges,
          pipelineBuilds: prunableBuildIds.length,
          candidateBundleEvaluations: prunableEvalIds.length,
        },
        ...(options.preserveLatestObjectOutcomes
          ? { objectLineage: { retainedBuilds: objectLineageBuildIds.length, supersededOutcomes } }
          : {}),
      };
    });
  }

  /**
   * Expired builds that produced some object's latest row outcome, plus the builds they must keep with them: their
   * replay parents and the replays of their quarantined rows, as for kept builds.
   */
  private async objectLineageBuilds(candidates: string[], owner: string | null, client: Sql): Promise<string[]> {
    if (!candidates.length) return [];
    const s = this.db.schema;
    const { rows } = await this.db.query<{ id: string }>(
      `WITH RECURSIVE candidates AS (
         SELECT unnest($1::uuid[]) AS id
       ),
       -- Scope the keys to expired candidates, but look up each winner across all builds.
       candidate_objects AS MATERIALIZED (
         SELECT DISTINCT o.owner, o.ontology, o.object_type, o.object_id
         FROM ${s}.pipeline_row_outcomes o
         WHERE o.build_id = ANY($1::uuid[])
           AND o.object_type IS NOT NULL AND o.object_id IS NOT NULL
           AND ($2::text IS NULL OR o.owner = $2)
       ),
       latest AS (
         SELECT winner.build_id
         FROM candidate_objects obj
         CROSS JOIN LATERAL (
           SELECT n.build_id
           FROM ${s}.pipeline_row_outcomes n
           WHERE n.owner = obj.owner AND n.ontology = obj.ontology
             AND n.object_type = obj.object_type AND n.object_id = obj.object_id
           ORDER BY n.created_at DESC, n.id DESC
           LIMIT 1
         ) winner
       ),
       build_links AS (
         SELECT id AS from_id, parent_build_id AS to_id
         FROM ${s}.pipeline_builds WHERE parent_build_id IS NOT NULL
         UNION
         SELECT build_id AS from_id, replayed_build_id AS to_id
         FROM ${s}.quarantined_rows WHERE replayed_build_id IS NOT NULL
       ),
       held AS (
         SELECT DISTINCT l.build_id AS id FROM latest l JOIN candidates c ON c.id = l.build_id
         UNION
         SELECT bl.to_id FROM build_links bl JOIN held h ON h.id = bl.from_id
       )
       SELECT h.id::text AS id FROM held h JOIN candidates c ON c.id = h.id`,
      [candidates, owner],
      client,
    );
    return rows.map(row => row.id);
  }
}

/** Build references may come from legacy JSON. Compare normalized text rather than casting untrusted IDs. */
function bundleBuildsSql(s: string, scoped = false) {
  return `SELECT cb.owner, cb.ontology, lower(p.value->>'pipelineId'), lower(p.value->>'buildId')
    FROM ${s}.candidate_bundles cb
    CROSS JOIN LATERAL jsonb_each(CASE WHEN jsonb_typeof(cb.manifest->'pipelines') = 'object'
      THEN cb.manifest->'pipelines' ELSE '{}'::jsonb END) p
    WHERE ${scoped ? '($1::text IS NULL OR cb.owner = $1) AND ' : ''}p.value->>'buildId' IS NOT NULL
      AND (cb.state <> 'superseded' OR EXISTS (
        SELECT 1 FROM ${s}.bundle_activation_receipts ar WHERE ar.bundle_digest = cb.bundle_digest
      ))`;
}

/** A row outcome `o` that no object's lineage needs: it names no object, or a later build produced that object. */
function supersededOutcome(schema: string) {
  return `(o.object_type IS NULL OR o.object_id IS NULL OR EXISTS (
    SELECT 1 FROM ${schema}.pipeline_row_outcomes n
    WHERE n.owner = o.owner AND n.ontology = o.ontology AND n.object_type = o.object_type AND n.object_id = o.object_id
      AND n.build_id <> o.build_id AND (n.created_at, n.id) > (o.created_at, o.id)))`;
}

export interface IndexPayloadCompactionOptions {
  /** Days applied/canceled `index_transactions.input` JSONB payloads are kept intact before compaction (default: 7). */
  days?: number;
  batchSize?: number;
  maxBatches?: number;
  dryRun?: boolean;
  now?: Date;
}

export interface IndexPayloadCompactionResult {
  dryRun: boolean;
  cutoff: string;
  compactedTransactions: number;
  reclaimedPayloadBytes: number;
}

/**
 * Strips bulky raw JSONB `input` payloads from already-applied or canceled `index_transactions`
 * past the retention window while preserving `id`, `digest`, `source`, `stream`, `offset_value`,
 * `applied_at`, and `applied_to_projection` for idempotency and audit continuity.
 */
export async function compactIndexTransactionPayloads(
  db: Database,
  options: IndexPayloadCompactionOptions = {},
): Promise<IndexPayloadCompactionResult> {
  const days = options.days ?? 7;
  if (!Number.isInteger(days) || days < 0) throw new Error('indexPayloadDays must be a non-negative integer');
  const batchSize = Math.max(50, Math.min(options.batchSize ?? 500, 5_000));
  const maxBatches = Math.max(1, options.maxBatches ?? 500);
  const dryRun = options.dryRun ?? false;
  const now = options.now ?? new Date();
  const cutoff = new Date(now.getTime() - days * 86_400_000);
  const s = db.schema;

  if (dryRun) {
    const { rows: [row] } = await db.query<{ n: number; bytes: string }>(
      `SELECT count(*)::int AS n, coalesce(sum(pg_column_size(input)), 0)::text AS bytes
         FROM ${s}.index_transactions
        WHERE state IN ('applied', 'canceled')
          AND coalesce(applied_at, submitted_at) < $1
          AND NOT (input ? '_compacted')`,
      [cutoff],
    );
    return {
      dryRun: true,
      cutoff: cutoff.toISOString(),
      compactedTransactions: row?.n ?? 0,
      reclaimedPayloadBytes: Number(row?.bytes ?? 0),
    };
  }

  let compactedTransactions = 0;
  let reclaimedPayloadBytes = 0;
  const compactedAt = now.toISOString();
  for (let i = 0; i < maxBatches; i++) {
    const { rows } = await db.query<{ prev_bytes: number }>(
      `WITH target AS (
         SELECT id, pg_column_size(input) AS prev_bytes
           FROM ${s}.index_transactions
          WHERE state IN ('applied', 'canceled')
            AND coalesce(applied_at, submitted_at) < $1
            AND NOT (input ? '_compacted')
          ORDER BY submitted_at ASC, id ASC
          LIMIT $2
          FOR UPDATE SKIP LOCKED
       ),
       updated AS (
         UPDATE ${s}.index_transactions t
            SET input = jsonb_build_object('_compacted', true, 'compactedAt', $3::text, 'originalBytes', target.prev_bytes)
           FROM target
          WHERE t.id = target.id
         RETURNING target.prev_bytes
       )
       SELECT prev_bytes FROM updated`,
      [cutoff, batchSize, compactedAt],
    );
    if (!rows.length) break;
    compactedTransactions += rows.length;
    for (const r of rows) reclaimedPayloadBytes += Number(r.prev_bytes ?? 0);
    if (rows.length < batchSize) break;
  }

  return {
    dryRun: false,
    cutoff: cutoff.toISOString(),
    compactedTransactions,
    reclaimedPayloadBytes,
  };
}

export interface SupersededOutcomeCompactionOptions {
  /** Number of most recent succeeded builds per pipeline whose emitted outcomes are always retained (default: 5). */
  keepBuildsPerPipeline?: number;
  /** Minimum age in days before superseded emitted outcomes may be compacted (default: 3). */
  days?: number;
  batchSize?: number;
  maxBatches?: number;
  dryRun?: boolean;
  now?: Date;
}

export interface SupersededOutcomeCompactionResult {
  dryRun: boolean;
  cutoff: string;
  keepBuildsPerPipeline: number;
  deletedOutcomes: number;
}

/**
 * Lock-safe batched compaction of superseded `emitted` `pipeline_row_outcomes` rows.
 * Always preserves:
 * - all `quarantined`, `dropped`, and `merged` outcomes;
 * - all rows pinned by a current or previously activated bundle;
 * - all rows of the latest `keepBuildsPerPipeline` succeeded builds of each pipeline;
 * - the single latest outcome for every `(owner, ontology, object_type, object_id)` so object lineage stays intact;
 * - any row with non-null `index_payload` or belonging to a non-succeeded build.
 */
export async function compactSupersededPipelineOutcomes(
  db: Database,
  options: SupersededOutcomeCompactionOptions = {},
): Promise<SupersededOutcomeCompactionResult> {
  const keepBuildsPerPipeline = Math.max(1, options.keepBuildsPerPipeline ?? 5);
  const days = options.days ?? 3;
  if (!Number.isInteger(days) || days < 0) throw new Error('days must be a non-negative integer');
  const batchSize = Math.max(500, Math.min(options.batchSize ?? 25_000, 100_000));
  const maxBatches = Math.max(1, options.maxBatches ?? 400);
  const dryRun = options.dryRun ?? false;
  const now = options.now ?? new Date();
  const cutoff = new Date(now.getTime() - days * 86_400_000);
  const s = db.schema;

  // Identify eligible old succeeded builds beyond the latest keepBuildsPerPipeline per pipeline
  const { rows: eligibleBuildRows } = await db.query<{ id: string }>(
    `WITH ranked_builds AS (
       SELECT id, pipeline_id, finished_at,
         ROW_NUMBER() OVER (PARTITION BY owner, ontology, pipeline_id ORDER BY finished_at DESC NULLS LAST, started_at DESC, id DESC) AS rn
       FROM ${s}.pipeline_builds
       WHERE state = 'succeeded'
     )
     SELECT id::text AS id
       FROM ranked_builds
      WHERE rn > $1
        AND coalesce(finished_at, now()) < $2`,
    [keepBuildsPerPipeline, cutoff],
  );
  const eligibleBuildIds = eligibleBuildRows.map(r => r.id);
  if (!eligibleBuildIds.length) {
    return { dryRun, cutoff: cutoff.toISOString(), keepBuildsPerPipeline, deletedOutcomes: 0 };
  }

  // Publication can pin an old build after eligibility was computed, including between batches.
  // Recheck the current references inside each short transaction before deleting any outcomes.
  const eligible = `SELECT o.id
    FROM ${s}.pipeline_row_outcomes o
    WHERE o.build_id = ANY($1::uuid[])
      AND o.build_id NOT IN (
        SELECT b.id FROM ${s}.pipeline_builds b
        WHERE (b.owner, b.ontology, b.pipeline_id::text, b.id::text) IN (${bundleBuildsSql(s)})
      )
      AND o.outcome = 'emitted'
      AND o.quarantined_row_id IS NULL
      AND o.index_payload IS NULL
      AND ${supersededOutcome(s)}`;
  if (dryRun) {
    const { rows: [row] } = await db.query<{ n: number }>(
      `SELECT count(*)::int AS n FROM (${eligible}) doomed`, [eligibleBuildIds],
    );
    return {
      dryRun: true,
      cutoff: cutoff.toISOString(),
      keepBuildsPerPipeline,
      deletedOutcomes: row?.n ?? 0,
    };
  }

  let deletedOutcomes = 0;
  for (let i = 0; i < maxBatches; i++) {
    const res = await db.transaction(async tx => {
      await db.query(`LOCK TABLE ${s}.candidate_bundles IN SHARE MODE NOWAIT`, [], tx);
      return db.query(
        `WITH doomed AS (${eligible} LIMIT $2)
         DELETE FROM ${s}.pipeline_row_outcomes target
         USING doomed
         WHERE target.id = doomed.id`,
        [eligibleBuildIds, batchSize], tx,
      );
    });
    const count = res.rowCount ?? 0;
    deletedOutcomes += count;
    if (count < batchSize) break;
  }

  return {
    dryRun: false,
    cutoff: cutoff.toISOString(),
    keepBuildsPerPipeline,
    deletedOutcomes,
  };
}
