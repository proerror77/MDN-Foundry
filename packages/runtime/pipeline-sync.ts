import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { Conflict, InvalidInput, NotFound } from '../core/identity.js';
import { Access, resource } from './access.js';
import { SHARED_PUBLIC_SCOPE } from './organizations.js';
import {
  authorizeDatasourceAccess,
  DataConnections,
  HttpJsonUpstreamError,
  InputSnapshots,
  type DataConnectionOptions,
  type InputSnapshotRecord,
} from './data-connections.js';
import { DataHealthEngine } from './data-health.js';
import type { Database, Sql } from './database.js';
import { Datasets } from './datasets.js';
import type { Metadata } from './metadata.js';
import type { PublishedOntology } from './published-ontology.js';
import { Pipelines, failExpiredPipelineBuilds, pipelineDefinitionBodySchema, type PipelineBuildRecord, type PipelineDefinitionBody, type PipelineDefinitionRecord, type PipelinesOptions } from './pipelines.js';
import { canShareFullBuild, confirmSharedCapture, sharedBuildDecision } from './pipeline-build-reuse.js';
import { readInputVerification } from './pipeline-input-verification.js';
import { pipelineVisibility, unknownVisibility, type SyncVisibility } from './pipeline-visibility.js';

const DAILY_AT_RE = /^(?:[01]\d|2[0-3]):[0-5]\d$/;

export function isValidIanaTimeZone(timeZone: string): boolean {
  const trimmed = timeZone.trim();
  if (!trimmed || trimmed !== timeZone || trimmed.length > 64) return false;
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: trimmed });
    return true;
  } catch {
    return false;
  }
}

interface ZonedDateTimeParts {
  year: number;
  month: number;
  day: number;
  hour: number;
  minute: number;
  second: number;
}

const zonedFormatters = new Map<string, Intl.DateTimeFormat>();

function getZonedFormatter(timeZone: string): Intl.DateTimeFormat {
  let fmt = zonedFormatters.get(timeZone);
  if (!fmt) {
    fmt = new Intl.DateTimeFormat('en-US', {
      timeZone,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hourCycle: 'h23',
    });
    if (zonedFormatters.size > 128) zonedFormatters.clear();
    zonedFormatters.set(timeZone, fmt);
  }
  return fmt;
}

function getZonedParts(date: Date, timeZone: string): ZonedDateTimeParts {
  const parts = getZonedFormatter(timeZone).formatToParts(date);
  let year = 0;
  let month = 0;
  let day = 0;
  let hour = 0;
  let minute = 0;
  let second = 0;
  for (const p of parts) {
    if (p.type === 'year') year = Number(p.value);
    else if (p.type === 'month') month = Number(p.value);
    else if (p.type === 'day') day = Number(p.value);
    else if (p.type === 'hour') hour = Number(p.value);
    else if (p.type === 'minute') minute = Number(p.value);
    else if (p.type === 'second') second = Number(p.value);
  }
  if (hour === 24) hour = 0;
  return { year, month, day, hour, minute, second };
}

function zonedAsUtcMs(parts: ZonedDateTimeParts): number {
  return Date.UTC(parts.year, parts.month - 1, parts.day, parts.hour, parts.minute, parts.second);
}

function zoneOffsetMs(utcMs: number, timeZone: string): number {
  const wholeSecMs = Math.floor(utcMs / 1000) * 1000;
  return zonedAsUtcMs(getZonedParts(new Date(wholeSecMs), timeZone)) - wholeSecMs;
}

function matchesLocalWallClock(
  utcMs: number,
  year: number,
  month: number,
  day: number,
  hour: number,
  minute: number,
  timeZone: string,
): boolean {
  const p = getZonedParts(new Date(utcMs), timeZone);
  return p.year === year && p.month === month && p.day === day && p.hour === hour && p.minute === minute && p.second === 0;
}

function resolveLocalWallClockOnDate(
  year: number,
  month: number,
  day: number,
  hour: number,
  minute: number,
  timeZone: string,
): number {
  const nominalUtcMs = Date.UTC(year, month - 1, day, hour, minute, 0);
  const baseApprox = nominalUtcMs - zoneOffsetMs(nominalUtcMs, timeZone);
  const candidateOffsets = new Set<number>();
  for (const h of [-24, -6, -3, 0, 3, 6, 24]) {
    candidateOffsets.add(zoneOffsetMs(baseApprox + h * 3_600_000, timeZone));
  }
  const exactMatches: number[] = [];
  for (const off of candidateOffsets) {
    const cand = nominalUtcMs - off;
    if (matchesLocalWallClock(cand, year, month, day, hour, minute, timeZone)) {
      exactMatches.push(cand);
    }
  }
  if (exactMatches.length > 0) {
    // Normal time has 1 exact match; DST fall-back overlap has 2 matches -> pick deterministic first occurrence.
    return Math.min(...exactMatches);
  }
  // DST spring-forward gap: wall time does not exist -> binary search to the exact first valid instant after the gap.
  let lo = Math.floor((baseApprox - 6 * 3_600_000) / 1000) * 1000;
  let hi = Math.floor((baseApprox + 6 * 3_600_000) / 1000) * 1000;
  for (let expand = 0; expand < 4 && zonedAsUtcMs(getZonedParts(new Date(lo), timeZone)) >= nominalUtcMs; expand++) {
    lo -= 24 * 3_600_000;
  }
  for (let expand = 0; expand < 4 && zonedAsUtcMs(getZonedParts(new Date(hi), timeZone)) < nominalUtcMs; expand++) {
    hi += 24 * 3_600_000;
  }
  while (hi - lo > 1000) {
    const mid = Math.floor((lo + hi) / 2000) * 1000;
    if (zonedAsUtcMs(getZonedParts(new Date(mid), timeZone)) < nominalUtcMs) {
      lo = mid;
    } else {
      hi = mid;
    }
  }
  return hi;
}

/**
 * Computes the earliest UTC instant strictly after `now` matching wall-clock `dailyAt` ("HH:MM") in IANA `timezone`.
 * DST-safe and restart-safe: spring-forward gaps advance cleanly to the first valid instant after the gap;
 * fall-back overlaps pick the deterministic first occurrence and advance to the next calendar day after firing.
 */
export function computeNextWallClockRunAt(now: Date, dailyAt: string, timezone = 'UTC'): Date {
  if (!DAILY_AT_RE.test(dailyAt)) {
    throw new InvalidInput(`Invalid dailyAt "${dailyAt}": expected 24-hour HH:MM (00:00..23:59)`);
  }
  if (!isValidIanaTimeZone(timezone)) {
    throw new InvalidInput(`Invalid IANA timezone "${timezone}"`);
  }
  const [hourStr, minuteStr] = dailyAt.split(':') as [string, string];
  const targetHour = Number(hourStr);
  const targetMinute = Number(minuteStr);
  const nowParts = getZonedParts(now, timezone);
  const nowMs = now.getTime();
  for (let dayDelta = 0; dayDelta <= 7; dayDelta++) {
    const cal = new Date(Date.UTC(nowParts.year, nowParts.month - 1, nowParts.day + dayDelta));
    const resolvedMs = resolveLocalWallClockOnDate(
      cal.getUTCFullYear(),
      cal.getUTCMonth() + 1,
      cal.getUTCDate(),
      targetHour,
      targetMinute,
      timezone,
    );
    if (resolvedMs > nowMs) {
      return new Date(resolvedMs);
    }
  }
  throw new Conflict(`Unable to resolve next wall-clock run time for ${dailyAt} in ${timezone}`);
}

function computeNextScheduledRunAt(
  now: Date,
  schedule: Pick<PipelineSyncScheduleRecord, 'intervalSeconds' | 'dailyAt' | 'timezone'>,
): Date {
  if (schedule.dailyAt) {
    return computeNextWallClockRunAt(now, schedule.dailyAt, schedule.timezone ?? 'UTC');
  }
  const interval = schedule.intervalSeconds ?? 60;
  return new Date(now.getTime() + interval * 1000);
}

function sanitizeFailClosedText(raw: string, maxLen: number): string {
  const cleaned = raw.replace(/[\x00-\x1f\x7f-\x9f]+/g, ' ').replace(/\s+/g, ' ').trim();
  if (cleaned.length <= maxLen) return cleaned;
  return `${cleaned.slice(0, Math.max(0, maxLen - 3))}...`;
}

export function formatFailClosedError(err: HttpJsonUpstreamError): string {
  const code = err.upstreamCode ? sanitizeFailClosedText(err.upstreamCode, 64) : '';
  const prefix = code
    ? `FAIL_CLOSED(${err.httpStatus}:${code}): `
    : `FAIL_CLOSED(${err.httpStatus}): `;
  const fallbackMessage = `http_json upstream returned HTTP ${err.httpStatus}`;
  const rawMessage = err.upstreamMessage?.trim() || fallbackMessage;
  const maxMessageLen = Math.max(32, 500 - prefix.length);
  const message = sanitizeFailClosedText(rawMessage, maxMessageLen) || fallbackMessage;
  return `${prefix}${message}`;
}

function isFailClosedPauseTrigger(
  error: unknown,
  schedule: Pick<PipelineSyncScheduleRecord, 'pauseOnFatalHttpStatuses' | 'pauseOnFailClosedHeader'>,
): error is HttpJsonUpstreamError {
  if (!(error instanceof HttpJsonUpstreamError)) return false;
  if (schedule.pauseOnFatalHttpStatuses.includes(error.httpStatus)) return true;
  if (schedule.pauseOnFailClosedHeader !== false && (error.failClosedHeader || error.failClosedBody)) return true;
  return false;
}

/** Flat strict object schema safe for MCP `.safeExtend()` registration; full cross-field rules run in `configurePipelineSyncScheduleSchema`. */
export const configurePipelineSyncScheduleBaseSchema = z.strictObject({
  pipelineId: z.uuid(),
  intervalSeconds: z.number().int().min(10).max(86_400 * 30).optional(),
  dailyAt: z.string().regex(DAILY_AT_RE, 'dailyAt must be in 24-hour HH:MM format (00:00..23:59)').optional(),
  timezone: z.string().min(1).max(64).optional(),
  mode: z.enum(['full', 'incremental']).default('incremental'),
  enabled: z.boolean().default(true),
  startImmediately: z.boolean().default(false),
  /** Skip the build when the inputs match the last successful build's. Left out, an existing schedule keeps its choice. */
  skipUnchanged: z.boolean().optional(),
  /** Upstream HTTP status codes (400..599) that trigger fail-closed zero-retry auto-pause. */
  pauseOnFatalHttpStatuses: z.array(z.number().int().min(400).max(599)).max(20).optional(),
  /** Whether X-Foundry-Fail-Closed: true or JSON body { failClosed: true } triggers zero-retry auto-pause (default true). */
  pauseOnFailClosedHeader: z.boolean().default(true),
});

export const configurePipelineSyncScheduleSchema = configurePipelineSyncScheduleBaseSchema.superRefine((val, ctx) => {
  const hasInterval = val.intervalSeconds !== undefined;
  const hasDailyAt = val.dailyAt !== undefined;
  if (hasInterval === hasDailyAt) {
    ctx.addIssue({
      code: 'custom',
      path: hasInterval ? ['dailyAt'] : ['intervalSeconds'],
      message: hasInterval
        ? 'Specify either intervalSeconds or dailyAt, not both'
        : 'Specify either intervalSeconds or dailyAt',
    });
  }
  if (val.timezone !== undefined) {
    if (!hasDailyAt) {
      ctx.addIssue({
        code: 'custom',
        path: ['timezone'],
        message: 'timezone can only be specified with dailyAt',
      });
    } else if (!isValidIanaTimeZone(val.timezone)) {
      ctx.addIssue({
        code: 'custom',
        path: ['timezone'],
        message: `Invalid IANA timezone "${val.timezone}"`,
      });
    }
  }
});

export const setPipelineSyncScheduleEnabledSchema = z.strictObject({
  pipelineId: z.uuid(),
  enabled: z.boolean(),
});

export interface PipelineSyncScheduleRecord {
  id: string;
  owner: string;
  ontology: string;
  pipelineId: string;
  intervalSeconds: number | null;
  dailyAt: string | null;
  timezone: string | null;
  mode: 'full' | 'incremental';
  enabled: boolean;
  nextRunAt: string;
  lastRunAt: string | null;
  lastBuildId: string | null;
  lastError: string | null;
  consecutiveFailures: number;
  checkpoints: Record<string, string>;
  skipUnchanged: boolean;
  pauseOnFatalHttpStatuses: number[];
  pauseOnFailClosedHeader: boolean;
  createdBy: string;
  createdAt: string;
  updatedAt: string;
}

const fencedMessage = 'Schedule lease expired or was superseded before completion';
class ScheduleFenced extends Error {
  constructor() {
    super(fencedMessage);
    this.name = 'ScheduleFenced';
  }
}

const LEASE_DURATION_MS = 60_000;
const LEASE_RENEW_INTERVAL_MS = 20_000;

export const PIPELINE_SYNC_TIMING_CHECK_EXPRESSION =
  `(interval_seconds IS NOT NULL AND daily_at IS NULL AND timezone IS NULL) ` +
  `OR (interval_seconds IS NULL AND daily_at IS NOT NULL AND daily_at ~ '^([01][0-9]|2[0-3]):[0-5][0-9]$' AND timezone IS NOT NULL AND length(timezone) BETWEEN 1 AND 64)`;

export function scheduleDeletionDdl(schema: string) {
  return `CREATE TABLE IF NOT EXISTS ${schema}.pipeline_sync_schedule_deletions (
    schedule_id uuid PRIMARY KEY, owner text NOT NULL, ontology text NOT NULL,
    pipeline_id uuid NOT NULL, deleted_by text NOT NULL, deleted_at timestamptz NOT NULL DEFAULT now()
  )`;
}

/**
 * Dispatch/scheduling table for periodic D1 pipeline sync (like `scheduled_actions`, `tasks`, and `object_rules`,
 * discovery runs across due schedules while all data reads/writes re-authenticate the configuring actor and
 * execute inside `db.withOwner(actor)` under PostgreSQL restrictive RLS).
 */
export async function initializePipelineSyncSchedules(db: Database): Promise<void> {
  const s = db.schema;
  await db.query(`
    ${scheduleDeletionDdl(s)};
    CREATE TABLE IF NOT EXISTS ${s}.pipeline_sync_schedules (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      pipeline_id uuid NOT NULL REFERENCES ${s}.pipeline_definitions(id) ON DELETE CASCADE,
      interval_seconds integer CHECK (interval_seconds >= 10),
      daily_at text,
      timezone text,
      mode text NOT NULL CHECK (mode IN ('full', 'incremental')) DEFAULT 'incremental',
      enabled boolean NOT NULL DEFAULT true,
      next_run_at timestamptz NOT NULL,
      last_run_at timestamptz,
      last_build_id uuid REFERENCES ${s}.pipeline_builds(id),
      last_error text,
      consecutive_failures integer NOT NULL DEFAULT 0,
      checkpoints jsonb NOT NULL DEFAULT '{}'::jsonb,
      claim_token uuid,
      lease_until timestamptz,
      skip_unchanged boolean NOT NULL DEFAULT false,
      input_verification jsonb,
      pause_on_fatal_http_statuses integer[] NOT NULL DEFAULT '{}'::integer[],
      pause_on_fail_closed_header boolean NOT NULL DEFAULT true,
      created_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      updated_at timestamptz NOT NULL DEFAULT now(),
      UNIQUE (owner, ontology, pipeline_id)
    );
    ALTER TABLE ${s}.pipeline_sync_schedules ALTER COLUMN interval_seconds DROP NOT NULL;
    ALTER TABLE ${s}.pipeline_sync_schedules ADD COLUMN IF NOT EXISTS client_id text;
    ALTER TABLE ${s}.pipeline_sync_schedules ADD COLUMN IF NOT EXISTS daily_at text;
    ALTER TABLE ${s}.pipeline_sync_schedules ADD COLUMN IF NOT EXISTS timezone text;
    ALTER TABLE ${s}.pipeline_sync_schedules ADD COLUMN IF NOT EXISTS checkpoints jsonb NOT NULL DEFAULT '{}'::jsonb;
    ALTER TABLE ${s}.pipeline_sync_schedules ADD COLUMN IF NOT EXISTS claim_token uuid;
    ALTER TABLE ${s}.pipeline_sync_schedules ADD COLUMN IF NOT EXISTS lease_until timestamptz;
    ALTER TABLE ${s}.pipeline_sync_schedules ADD COLUMN IF NOT EXISTS skip_unchanged boolean NOT NULL DEFAULT false;
    ALTER TABLE ${s}.pipeline_sync_schedules ADD COLUMN IF NOT EXISTS input_verification jsonb;
    ALTER TABLE ${s}.pipeline_sync_schedules ADD COLUMN IF NOT EXISTS confirmed_capture_at timestamptz;
    ALTER TABLE ${s}.pipeline_sync_schedules ADD COLUMN IF NOT EXISTS pause_on_fatal_http_statuses integer[] NOT NULL DEFAULT '{}'::integer[];
    ALTER TABLE ${s}.pipeline_sync_schedules ADD COLUMN IF NOT EXISTS pause_on_fail_closed_header boolean NOT NULL DEFAULT true;
    DO $pss_timing$
    DECLARE
      v_oid oid;
    BEGIN
      SELECT c.oid INTO v_oid
      FROM pg_constraint c
      WHERE c.conrelid = to_regclass('${s}.pipeline_sync_schedules')
        AND c.conname = 'pipeline_sync_schedules_timing_check';
      IF v_oid IS NULL THEN
        ALTER TABLE ${s}.pipeline_sync_schedules ADD CONSTRAINT pipeline_sync_schedules_timing_check
          CHECK (${PIPELINE_SYNC_TIMING_CHECK_EXPRESSION}) NOT VALID;
        ALTER TABLE ${s}.pipeline_sync_schedules VALIDATE CONSTRAINT pipeline_sync_schedules_timing_check;
      END IF;
    END $pss_timing$;
    CREATE INDEX IF NOT EXISTS pipeline_sync_schedules_due
      ON ${s}.pipeline_sync_schedules (enabled, next_run_at ASC);
  `);
}

function parseCheckpoints(raw: unknown): Record<string, string> {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return {};
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(raw as Record<string, unknown>)) {
    if (typeof v === 'string' && v.length > 0) out[k] = v;
  }
  return out;
}

function parseFatalHttpStatuses(raw: unknown): number[] {
  if (!Array.isArray(raw)) return [];
  const seen = new Set<number>();
  const out: number[] = [];
  for (const item of raw) {
    const n = Number(item);
    if (Number.isInteger(n) && n >= 400 && n <= 599 && !seen.has(n)) {
      seen.add(n);
      out.push(n);
    }
  }
  return out;
}

function mapScheduleRow(row: Record<string, unknown>): PipelineSyncScheduleRecord {
  return {
    id: String(row.id),
    owner: String(row.owner),
    ontology: String(row.ontology),
    pipelineId: String(row.pipeline_id),
    intervalSeconds: row.interval_seconds === null || row.interval_seconds === undefined ? null : Number(row.interval_seconds),
    dailyAt: row.daily_at === null || row.daily_at === undefined ? null : String(row.daily_at),
    timezone: row.timezone === null || row.timezone === undefined ? null : String(row.timezone),
    mode: row.mode as 'full' | 'incremental',
    enabled: Boolean(row.enabled),
    nextRunAt: new Date(String(row.next_run_at)).toISOString(),
    lastRunAt: row.last_run_at ? new Date(String(row.last_run_at)).toISOString() : null,
    lastBuildId: row.last_build_id ? String(row.last_build_id) : null,
    lastError: row.last_error ? String(row.last_error) : null,
    consecutiveFailures: Number(row.consecutive_failures ?? 0),
    checkpoints: parseCheckpoints(row.checkpoints),
    skipUnchanged: row.skip_unchanged === true,
    pauseOnFatalHttpStatuses: parseFatalHttpStatuses(row.pause_on_fatal_http_statuses),
    pauseOnFailClosedHeader: row.pause_on_fail_closed_header !== false,
    createdBy: String(row.created_by),
    createdAt: new Date(String(row.created_at)).toISOString(),
    updatedAt: new Date(String(row.updated_at)).toISOString(),
  };
}

export interface PipelineSyncTickResult {
  scheduleId: string;
  pipelineId: string;
  owner: string;
  ontology: string;
  ok: boolean;
  fenced?: boolean;
  /** The inputs matched the last successful build's, so no build ran. */
  skipped?: boolean;
  /** Schedule was automatically paused fail-closed with zero automatic retries. */
  paused?: boolean;
  failClosed?: boolean;
  build?: PipelineBuildRecord;
  error?: string;
}

export class PipelineSyncScheduler {
  private readonly connections: DataConnections;
  private readonly snapshots: InputSnapshots;
  private readonly datasets: Datasets;
  private readonly pipelines: Pipelines;

  constructor(
    private readonly db: Database,
    options: DataConnectionOptions & Partial<PipelinesOptions>,
  ) {
    this.connections = new DataConnections(db, options);
    this.snapshots = new InputSnapshots(db, options);
    this.datasets = options.datasets ?? new Datasets(db);
    this.pipelines = new Pipelines(db, options);
  }

  private targetDatasources(targetDatasource: string, definition?: PipelineDefinitionBody): string[] {
    const out = new Set<string>();
    if (targetDatasource && targetDatasource.length > 0) out.add(targetDatasource);
    if (definition?.dag) {
      for (const node of definition.dag.nodes) {
        if (node.kind === 'ontology_output' && node.targetDatasource) out.add(node.targetDatasource);
      }
    }
    return [...out];
  }

  private authorizeScheduleWrite(access: Access, model: PublishedOntology, pipeline: PipelineDefinitionRecord): void {
    const targets = this.targetDatasources(pipeline.targetDatasource, pipeline.definition);
    if (targets.length > 0) {
      for (const ds of targets) {
        access.require(model.document.id, 'ingest_source', resource(model.document.id, 'datasource', ds));
      }
    } else {
      access.require(model.document.id, 'edit_definition', model.document.id);
    }
  }

  async configure(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<PipelineSyncScheduleRecord> {
    const parsed = configurePipelineSyncScheduleSchema.safeParse(raw);
    if (!parsed.success) {
      const detail = parsed.error.issues.map(i => `${i.path.join('.') || 'input'}: ${i.message}`).join('; ');
      throw new InvalidInput(`Invalid pipeline sync schedule: ${detail}`);
    }
    const input = parsed.data;
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    const pipeline = await this.pipelines.get(access, model, input.pipelineId, client);
    this.authorizeScheduleWrite(access, model, pipeline);

    const now = new Date();
    const intervalSeconds = input.intervalSeconds ?? null;
    const dailyAt = input.dailyAt ?? null;
    const timezone = dailyAt !== null ? (input.timezone ?? 'UTC') : null;
    const fatalStatuses = parseFatalHttpStatuses(input.pauseOnFatalHttpStatuses ?? []);
    const pauseOnFailClosedHeader = input.pauseOnFailClosedHeader;

    const nextRunAt = input.startImmediately
      ? now
      : computeNextScheduledRunAt(now, { intervalSeconds, dailyAt, timezone });
    const id = randomUUID();
    const res = await this.db.query(
      `INSERT INTO ${this.db.schema}.pipeline_sync_schedules AS existing
        (id, owner, ontology, pipeline_id, interval_seconds, daily_at, timezone, mode, enabled, next_run_at, created_by, skip_unchanged, pause_on_fatal_http_statuses, pause_on_fail_closed_header, client_id)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,coalesce($12::boolean, false),$13::integer[],$14,$15)
       ON CONFLICT (owner, ontology, pipeline_id) DO UPDATE SET
         interval_seconds = excluded.interval_seconds,
         daily_at = excluded.daily_at,
         timezone = excluded.timezone,
         input_verification = NULL,
         claim_token = NULL,
         lease_until = NULL,
         mode = excluded.mode,
         enabled = excluded.enabled,
         next_run_at = excluded.next_run_at,
         created_by = excluded.created_by,
         client_id = excluded.client_id,
         skip_unchanged = coalesce($12::boolean, existing.skip_unchanged),
         pause_on_fatal_http_statuses = excluded.pause_on_fatal_http_statuses,
         pause_on_fail_closed_header = excluded.pause_on_fail_closed_header,
         updated_at = now()
       RETURNING *`,
      [
        id,
        scopeOwner,
        model.document.id,
        pipeline.id,
        intervalSeconds,
        dailyAt,
        timezone,
        input.mode,
        input.enabled,
        nextRunAt,
        access.actorOwner,
        input.skipUnchanged ?? null,
        fatalStatuses,
        pauseOnFailClosedHeader,
        access.principal.clientId ?? null,
      ],
      client,
    );
    return mapScheduleRow(res.rows[0]!);
  }

  async list(access: Access, model: PublishedOntology, client?: Sql): Promise<(PipelineSyncScheduleRecord & { visibility: SyncVisibility })[]> {
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    const rows = await this.db.withOwner(access.actorOwner, async () => {
      const res = await this.db.query<Record<string, unknown>>(
        `SELECT s.*, p.target_datasource, p.definition AS pipeline_definition
         FROM ${this.db.schema}.pipeline_sync_schedules s
         JOIN ${this.db.schema}.pipeline_definitions p
           ON p.id = s.pipeline_id AND p.owner = s.owner AND p.ontology = s.ontology
         WHERE s.owner=$1 AND s.ontology=$2
         ORDER BY s.created_at DESC`,
        [scopeOwner, model.document.id],
        client,
      );
      return res.rows;
    });
    const schedules: PipelineSyncScheduleRecord[] = [];
    for (const row of rows) {
      try {
        const defParsed = pipelineDefinitionBodySchema.safeParse(row.pipeline_definition);
        const targets = this.targetDatasources(String(row.target_datasource ?? ''), defParsed.success ? defParsed.data : undefined);
        if (targets.length > 0) {
          for (const ds of targets) authorizeDatasourceAccess(access, model, ds, false);
        } else {
          access.require(model.document.id, 'view_definition', model.document.id);
        }
        schedules.push(mapScheduleRow(row));
      } catch {
        // Omit schedules whose target datasource the caller lacks permission to inspect
      }
    }
    const summaries = await pipelineVisibility(this.db, access, model, schedules.map(schedule => schedule.pipelineId), client);
    return schedules.map(schedule => ({ ...schedule, visibility: summaries.get(schedule.pipelineId) ?? unknownVisibility }));
  }

  async setEnabled(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<PipelineSyncScheduleRecord> {
    const input = setPipelineSyncScheduleEnabledSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    const pipeline = await this.pipelines.get(access, model, input.pipelineId, client);
    this.authorizeScheduleWrite(access, model, pipeline);
    const run = async (tx: Sql) => {
      const existing = await this.db.query<Record<string, unknown>>(
        `SELECT * FROM ${this.db.schema}.pipeline_sync_schedules
         WHERE owner=$1 AND ontology=$2 AND pipeline_id=$3
         FOR UPDATE`,
        [scopeOwner, model.document.id, pipeline.id],
        tx,
      );
      if (!existing.rows[0]) throw new NotFound('Pipeline sync schedule not found');
      const current = mapScheduleRow(existing.rows[0]);
      if (input.enabled) {
        const freshNextRunAt = computeNextScheduledRunAt(new Date(), current);
        const res = await this.db.query<Record<string, unknown>>(
          `UPDATE ${this.db.schema}.pipeline_sync_schedules
           SET enabled=true, next_run_at=$4, input_verification=NULL, updated_at=now()
           WHERE owner=$1 AND ontology=$2 AND pipeline_id=$3
           RETURNING *`,
          [scopeOwner, model.document.id, pipeline.id, freshNextRunAt],
          tx,
        );
        return mapScheduleRow(res.rows[0]!);
      }
      const res = await this.db.query<Record<string, unknown>>(
        `UPDATE ${this.db.schema}.pipeline_sync_schedules
         SET enabled=false, input_verification=NULL, claim_token=NULL, lease_until=NULL, updated_at=now()
         WHERE owner=$1 AND ontology=$2 AND pipeline_id=$3
         RETURNING *`,
        [scopeOwner, model.document.id, pipeline.id],
        tx,
      );
      return mapScheduleRow(res.rows[0]!);
    };
    return client ? run(client) : this.db.transaction(run);
  }

  async remove(access: Access, model: PublishedOntology, pipelineId: string) {
    const owner = access.principal.owner;
    const ontology = model.document.id;
    const s = this.db.schema;
    return this.db.withOwner(access.actorOwner, () => this.db.transaction(async client => {
      access.requireWriteScope(owner);
      const pipeline = await this.pipelines.get(access, model, pipelineId, client);
      this.authorizeScheduleWrite(access, model, pipeline);
      // Serialize with tickOne's claim and renewal. A live claim may already be building.
      const { rows } = await this.db.query<{ id: string; busy: boolean }>(
        `SELECT id, lease_until > clock_timestamp() AS busy FROM ${s}.pipeline_sync_schedules
         WHERE owner=$1 AND ontology=$2 AND pipeline_id=$3 FOR UPDATE`,
        [owner, ontology, pipeline.id], client,
      );
      const schedule = rows[0];
      if (!schedule) throw new NotFound('Pipeline sync schedule not found');
      await access.refresh(client);
      access.requireWriteScope(owner);
      this.authorizeScheduleWrite(access, model, pipeline);
      if (schedule.busy) throw new Conflict('Pipeline sync schedule is running');
      await this.db.query(
        `WITH removed AS (
           DELETE FROM ${s}.pipeline_sync_schedules WHERE id=$1 RETURNING id, owner, ontology, pipeline_id
         ) INSERT INTO ${s}.pipeline_sync_schedule_deletions(schedule_id, owner, ontology, pipeline_id, deleted_by)
           SELECT id, owner, ontology, pipeline_id, $2 FROM removed`,
        [schedule.id, access.actorOwner], client,
      );
      return { id: schedule.id, deleted: true };
    }));
  }

  /**
   * Claims one due enabled schedule with a fenced `claim_token` and renewable `lease_until`, captures fresh
   * snapshots using ONLY this schedule's own last-successful-build checkpoints (never skipping rows on prior
   * failed builds or unrelated snapshots), runs the pipeline under the configuring actor's live permissions,
   * and atomically updates checkpoints & schedule state fenced by `claim_token`.
   */
  async nextDelayMs(maxMs = 5000): Promise<number> {
    const cap = Math.max(100, Math.floor(maxMs));
    const { rows: [row] } = await this.db.query<{ delay_ms: number }>(
      `SELECT GREATEST(100, LEAST($1::int, COALESCE(
         CEIL(EXTRACT(EPOCH FROM (
           MIN(GREATEST(next_run_at, COALESCE(lease_until, next_run_at))) - clock_timestamp()
         )) * 1000), $1::int)))::int AS delay_ms
       FROM ${this.db.schema}.pipeline_sync_schedules
       WHERE enabled = true`,
      [cap],
    );
    const raw = Number(row?.delay_ms);
    return Math.max(100, Math.min(cap, Number.isFinite(raw) ? raw : cap));
  }

  async tickOne(
    metadata: Metadata,
    now?: Date,
    options: { leaseDurationMs?: number; renewIntervalMs?: number } = {},
  ): Promise<PipelineSyncTickResult | null> {
    const explicitNow = now;
    const effectiveNow = now ?? new Date();
    const s = this.db.schema;
    const leaseDurationMs = Math.max(1000, options.leaseDurationMs ?? LEASE_DURATION_MS);
    const renewIntervalMs = Math.max(250, options.renewIntervalMs ?? LEASE_RENEW_INTERVAL_MS);
    // Read-only probe avoids opening a BEGIN/COMMIT transaction on every idle tick when no schedule is due.
    const hasDue = (await this.db.query(
      `SELECT 1 FROM ${s}.pipeline_sync_schedules
        WHERE enabled = true
          AND next_run_at <= $1
          AND (lease_until IS NULL OR lease_until <= clock_timestamp())
        LIMIT 1`,
      [effectiveNow],
    )).rows.length > 0;
    if (!hasDue) return null;
    const claimToken = randomUUID();

    const claimed = await this.db.transaction(async client => {
      const { rows } = await this.db.query<Record<string, unknown>>(
        `SELECT * FROM ${s}.pipeline_sync_schedules
         WHERE enabled = true
           AND next_run_at <= $1
           AND (lease_until IS NULL OR lease_until <= clock_timestamp())
         ORDER BY next_run_at ASC
         FOR UPDATE SKIP LOCKED
         LIMIT 1`,
        [effectiveNow],
        client,
      );
      if (!rows[0]) return null;
      const schedule = mapScheduleRow(rows[0]);
      await this.db.query(
        `UPDATE ${s}.pipeline_sync_schedules
         SET claim_token=$2, lease_until=clock_timestamp() + $3 * interval '1 millisecond', updated_at=now(),
             input_verification=CASE WHEN skip_unchanged
               THEN (CASE WHEN jsonb_typeof(input_verification) = 'object' THEN input_verification ELSE '{}'::jsonb END)
                    || jsonb_build_object('claim', $2::uuid)
             END
         WHERE id=$1`,
        [schedule.id, claimToken, leaseDurationMs],
        client,
      );
      return { ...schedule, clientId: rows[0].client_id == null ? undefined : String(rows[0].client_id) };
    });
    if (!claimed) return null;

    const lock = async (client: Sql) => {
      const result = await this.db.query(
        `WITH locked AS MATERIALIZED (
           SELECT id, lease_until FROM ${s}.pipeline_sync_schedules
           WHERE id=$1 AND claim_token=$2 AND owner=$3 AND ontology=$4 AND pipeline_id=$5 AND enabled=true FOR UPDATE
         ) SELECT id FROM locked WHERE lease_until > clock_timestamp()`,
        [claimed.id, claimToken, claimed.owner, claimed.ontology, claimed.pipelineId], client,
      );
      if (!result.rowCount) throw new ScheduleFenced();
    };

    let leaseLost = false;
    let renewing: Promise<void> | undefined;
    const renewTimer = setInterval(() => {
      if (renewing || leaseLost) return;
      renewing = this.db.transaction(async client => {
        // Recheck the clock *after* any wait for an in-flight write. Never revive a lost lease.
        await lock(client);
        const res = await this.db.query(
          `UPDATE ${s}.pipeline_sync_schedules
           SET lease_until=clock_timestamp() + $3 * interval '1 millisecond', updated_at=now()
           WHERE id=$1 AND claim_token=$2 AND enabled=true AND lease_until > clock_timestamp()`,
          [claimed.id, claimToken, leaseDurationMs], client,
        );
        if (!res.rowCount) leaseLost = true;
      })
        .catch(error => { if (error instanceof ScheduleFenced) leaseLost = true; })
        .finally(() => {
          renewing = undefined;
        });
    }, renewIntervalMs);
    renewTimer.unref();

    const observedAt = effectiveNow.toISOString();
    try {
      return await this.db.withOwner(claimed.createdBy, async () => {
        const model = await metadata.active(claimed.ontology);
        const baseAccess = await Access.load(this.db, {
          owner: claimed.createdBy, clientId: claimed.clientId,
          scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write'],
        });
        const access = claimed.owner.startsWith('org:')
          ? baseAccess.forOrganization(claimed.owner.slice(4))
          : claimed.owner === SHARED_PUBLIC_SCOPE
            ? baseAccess.forSharedCatalog()
            : baseAccess;
        if (access.principal.owner !== claimed.owner) {
          throw new Conflict('Schedule actor scope does not match target owner');
        }

        const pipeline = await this.pipelines.get(access, model, claimed.pipelineId);
        const inputSnapshots: Record<string, string> = {};
        const datasetTransactions: Record<string, string> = {};
        const nextCheckpoints: Record<string, string> = { ...claimed.checkpoints };
        let datasetInputsUnchanged = true;
        let sharedSnapshot: InputSnapshotRecord | undefined;
        for (const inputDef of pipeline.definition.inputs) {
          if (inputDef.kind === 'dataset') {
            const view = await this.datasets.readBranchView(access, model, {
              datasetId: inputDef.datasetId!,
              ...(inputDef.branch !== undefined ? { branch: inputDef.branch } : {}),
              limit: 1,
              offset: 0,
            });
            const cpKey = `dataset:${inputDef.datasetId!}:${view.branch}`;
            const currentMarker = view.headTransactionId ?? 'empty';
            if (claimed.checkpoints[cpKey] !== currentMarker) {
              datasetInputsUnchanged = false;
            }
            nextCheckpoints[cpKey] = currentMarker;
            if (view.headTransactionId) {
              datasetTransactions[inputDef.alias] = view.headTransactionId;
            }
            continue;
          }
          const conn = await this.connections.get(access, model, inputDef.connectionName);
          const watermarkFrom =
            claimed.mode === 'incremental' && conn.syncMode === 'incremental'
              ? claimed.checkpoints[conn.name]
              : undefined;
          const snap = await this.snapshots.capture(access, model, {
            connectionName: conn.name,
            observedAt,
            ...(watermarkFrom
              ? {
                  watermarkFrom,
                  ...(conn.kind === 'postgres_readonly'
                    ? { watermarkInclusive: true, includeNullWatermarks: true }
                    : {}),
                }
              : {}),
          }, undefined, lock);
          inputSnapshots[inputDef.alias] = snap.id;
          if (claimed.skipUnchanged && canShareFullBuild(pipeline, claimed.mode) && conn.kind === 'file_csv' && snap.completeInput) {
            sharedSnapshot = snap;
          }
          if (snap.watermarkTo) {
            nextCheckpoints[conn.name] = snap.watermarkTo;
          }
        }

        const connectionSnapshotValues = Object.values(inputSnapshots);
        const unchanged = claimed.skipUnchanged && claimed.lastBuildId && datasetInputsUnchanged &&
          await this.inputsUnchanged(access, model, pipeline.id, claimed.lastBuildId, connectionSnapshotValues);
        if (unchanged && claimed.lastBuildId) {
          const verification = connectionSnapshotValues.length > 0
            ? await readInputVerification(claimed.id, claimed.lastBuildId, connectionSnapshotValues)
            : null;
          // Lock before checking expiry: an UPDATE alone may accept the claim
          // before a lock wait and then execute after the lease has expired.
          const fenced = await this.db.withOwner(access.actorOwner, () =>
            this.db.transaction(async client => {
              try {
                await lock(client);
              } catch (error) {
                if (error instanceof ScheduleFenced) return true;
                throw error;
              }
              // A direct caller may have committed a newer, different input since
              // last_build_id, even while we were capturing the original bytes.
              if (sharedSnapshot) {
                const decision = await sharedBuildDecision(this.db, client, access, model, pipeline, sharedSnapshot, 'unchanged');
                if (decision.candidate?.id !== claimed.lastBuildId || decision.candidate.state !== 'succeeded') return 'changed';
              }
              const result = await this.db.query(
                `UPDATE ${s}.pipeline_sync_schedules
                 SET last_run_at=$3,
                     last_error=NULL,
                     consecutive_failures=0,
                     checkpoints=$4,
                     next_run_at=$5,
                     -- Reconfiguration clears the marker even if the original lease is still active.
                     input_verification=CASE WHEN input_verification->>'claim'=$2::uuid::text THEN $6::jsonb END,
                     claim_token=NULL,
                     lease_until=NULL,
                     updated_at=now()
                 WHERE id=$1 AND claim_token=$2 AND enabled=true AND lease_until > clock_timestamp()`,
                [claimed.id, claimToken, effectiveNow, JSON.stringify(nextCheckpoints), computeNextScheduledRunAt(effectiveNow, claimed), verification], client,
              );
              if (result.rowCount !== 1) return true;
              if (sharedSnapshot) {
                await confirmSharedCapture(this.db, client, access, model, pipeline, claimed.id, sharedSnapshot.id);
              }
              await failExpiredPipelineBuilds(this.db, client, access, model, pipeline);
              return false;
            }), { memberAccess: Boolean(access.principal.memberAccess), ontology: model.document.id });
          if (fenced !== 'changed') return {
            scheduleId: claimed.id,
            pipelineId: claimed.pipelineId,
            owner: claimed.owner,
            ontology: claimed.ontology,
            ok: !fenced,
            skipped: true,
            ...(fenced ? { fenced, error: fencedMessage } : {}),
          };
        }

        let skipped = false;
        const build = await this.pipelines.run(access, model, {
          pipelineId: pipeline.id,
          reuseScheduledBuild: Boolean(sharedSnapshot),
          inputSnapshots,
          ...(Object.keys(datasetTransactions).length > 0 ? { datasetTransactions } : {}),
          mode: claimed.mode,
          observedAt,
        }, {
          lock,
          finish: async (client, build, reused) => {
            skipped = Boolean(reused);
            const verification = reused ? await readInputVerification(claimed.id, build.id, connectionSnapshotValues) : null;
            const succeeded = build.state === 'succeeded';
            const updatedCheckpoints = succeeded ? nextCheckpoints : claimed.checkpoints;
            const nextRunAt = computeNextScheduledRunAt(effectiveNow, claimed);
            const updateRes = await this.db.query(
              `UPDATE ${s}.pipeline_sync_schedules
               SET last_run_at=$3,
                   last_build_id=$4,
                   input_verification=CASE WHEN input_verification->>'claim'=$2::uuid::text THEN $9::jsonb END,
                   last_error=$5,
                   consecutive_failures=$6,
                   checkpoints=$7,
                   next_run_at=$8,
                   claim_token=NULL,
                   lease_until=NULL,
                   updated_at=now()
               WHERE id=$1 AND claim_token=$2 AND enabled=true AND lease_until > clock_timestamp()`,
              [
                claimed.id,
                claimToken,
                effectiveNow,
                build.id,
                succeeded ? null : `Pipeline build ended in state "${build.state}"`,
                succeeded ? 0 : claimed.consecutiveFailures + 1,
                JSON.stringify(updatedCheckpoints),
                nextRunAt,
                verification,
              ], client,
            );
            if (updateRes.rowCount !== 1) throw new ScheduleFenced();
          },
        });
        const succeeded = build.state === 'succeeded';
        return {
          scheduleId: claimed.id,
          pipelineId: claimed.pipelineId,
          owner: claimed.owner,
          ontology: claimed.ontology,
          ok: succeeded,
          ...(skipped ? { skipped: true } : { build }),
          ...(succeeded ? {} : { error: `Pipeline build ended in state "${build.state}"` }),
        };
      });
    } catch (error) {
      if (isFailClosedPauseTrigger(error, claimed)) {
        const failClosedMessage = formatFailClosedError(error);
        const failures = claimed.consecutiveFailures + 1;
        // Single atomic fail-closed auto-pause: disable schedule, zero automatic retries, release lease, keep checkpoints untouched.
        const paused = await this.db.query(
          `UPDATE ${s}.pipeline_sync_schedules
           SET enabled=false,
               last_run_at=$3,
               last_error=$4,
               input_verification=NULL,
               consecutive_failures=$5,
               claim_token=NULL,
               lease_until=NULL,
               updated_at=now()
           WHERE id=$1
             AND claim_token=$2
             AND owner=$6
             AND ontology=$7
             AND pipeline_id=$8
             AND enabled=true
             AND lease_until > clock_timestamp()`,
          [claimed.id, claimToken, effectiveNow, failClosedMessage, failures, claimed.owner, claimed.ontology, claimed.pipelineId],
        );
        if (paused.rowCount === 1) {
          try {
            await this.triggerSchedulePausedHealthChecks(metadata, claimed, explicitNow);
          } catch {
            // Non-fatal: health check evaluation errors must never roll back the fail-closed pause.
          }
          return {
            scheduleId: claimed.id,
            pipelineId: claimed.pipelineId,
            owner: claimed.owner,
            ontology: claimed.ontology,
            ok: false,
            paused: true,
            failClosed: true,
            error: failClosedMessage,
          };
        }
        return {
          scheduleId: claimed.id,
          pipelineId: claimed.pipelineId,
          owner: claimed.owner,
          ontology: claimed.ontology,
          ok: false,
          fenced: true,
          error: fencedMessage,
        };
      }

      const message = error instanceof Error ? error.message.slice(0, 500) : 'Pipeline sync failed';
      const failures = claimed.consecutiveFailures + 1;
      let nextRunAt: Date;
      if (claimed.intervalSeconds !== null) {
        const backoffSeconds = Math.min(
          Math.max(3600, claimed.intervalSeconds),
          claimed.intervalSeconds * Math.pow(2, Math.min(failures - 1, 4)),
        );
        nextRunAt = new Date(effectiveNow.getTime() + backoffSeconds * 1000);
      } else {
        const wallNext = computeNextScheduledRunAt(effectiveNow, claimed);
        const backoffMs = Math.min(3600, 60 * Math.pow(2, Math.min(failures - 1, 4))) * 1000;
        nextRunAt = new Date(Math.min(effectiveNow.getTime() + backoffMs, wallNext.getTime()));
      }
      // Preserve prior checkpoints untouched on failure so rows are never skipped on retry!
      const failed = error instanceof ScheduleFenced ? undefined : await this.db.query(
        `UPDATE ${s}.pipeline_sync_schedules
         SET last_run_at=$3,
             last_error=$4,
             input_verification=NULL,
             consecutive_failures=$5,
             next_run_at=$6,
             claim_token=NULL,
             lease_until=NULL,
             updated_at=now()
         WHERE id=$1 AND claim_token=$2 AND enabled=true AND lease_until > clock_timestamp()`,
        [claimed.id, claimToken, effectiveNow, message, failures, nextRunAt],
      );
      return {
        scheduleId: claimed.id,
        pipelineId: claimed.pipelineId,
        owner: claimed.owner,
        ontology: claimed.ontology,
        ok: false,
        ...(failed?.rowCount === 1 ? { error: message } : { fenced: true, error: fencedMessage }),
      };
    } finally {
      clearInterval(renewTimer);
      await renewing;
    }
  }

  private async triggerSchedulePausedHealthChecks(
    metadata: Metadata,
    claimed: PipelineSyncScheduleRecord & { clientId?: string },
    now?: Date,
  ): Promise<void> {
    await this.db.withOwner(claimed.createdBy, async () => {
      const model = await metadata.active(claimed.ontology);
      if (model.scenario) return;
      const baseAccess = await Access.load(this.db, {
        owner: claimed.createdBy, clientId: claimed.clientId,
        scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write'],
      });
      const access = claimed.owner.startsWith('org:')
        ? baseAccess.forOrganization(claimed.owner.slice(4))
        : claimed.owner === SHARED_PUBLIC_SCOPE
          ? baseAccess.forSharedCatalog()
          : baseAccess;
      if (access.principal.owner !== claimed.owner) return;
      const { rows } = await this.db.query<{ id: string }>(
        `SELECT id
         FROM ${this.db.schema}.data_health_checks
         WHERE owner = $1
           AND ontology = $2
           AND enabled = true
           AND kind = 'freshness'
           AND target->>'kind' = 'pipeline'
           AND target->>'pipelineId' = $3
           AND config->'alertOnSchedulePaused' = 'true'::jsonb
         ORDER BY created_at ASC, id ASC`,
        [claimed.owner, claimed.ontology, claimed.pipelineId],
      );
      if (!rows.length) return;
      const dataHealth = new DataHealthEngine(this.db);
      for (const row of rows) {
        try {
          await dataHealth.evaluateCheck(access, model, { checkId: row.id }, now ? { now } : undefined);
        } catch {
          // Isolate per-check evaluation errors.
        }
      }
    });
  }

  /**
   * Whether `buildId` already consumed these inputs: it succeeded on the live release for this pipeline, none of its
   * index transactions failed, and its snapshots match these in content, capture options, completeness and
   * classification.
   */
  private async inputsUnchanged(
    access: Access,
    model: PublishedOntology,
    pipelineId: string,
    buildId: string,
    snapshotIds: string[],
  ): Promise<boolean> {
    const s = this.db.schema;
    return this.db.withOwner(access.actorOwner, async () => {
      const { rows: [row] } = await this.db.query<{ unchanged: boolean }>(
        `WITH previous_build AS (
           SELECT b.input_snapshot_ids, b.index_tx_ids, b.started_at,
                  d.target_datasource,
                  (d.definition ? 'entityResolution') AS uses_entity_resolution
           FROM ${s}.pipeline_builds b
           JOIN ${s}.pipeline_definitions d ON d.id = b.pipeline_id
           WHERE b.id = $1 AND b.owner = $2 AND b.ontology = $3 AND b.pipeline_id = $4 AND b.release = $5
             AND b.state = 'succeeded'
         ),
         previous_inputs AS (
           SELECT i.connection_id, i.snapshot_digest, i.capture_options, i.complete_input, i.classification
           FROM previous_build p JOIN ${s}.input_snapshots i ON i.id = ANY(p.input_snapshot_ids)
         ),
         current_inputs AS (
           SELECT connection_id, snapshot_digest, capture_options, complete_input, classification
           FROM ${s}.input_snapshots WHERE id = ANY($6::uuid[])
         )
         SELECT EXISTS (SELECT 1 FROM previous_build)
           AND NOT EXISTS (
             SELECT 1 FROM previous_build p JOIN ${s}.index_transactions t ON t.id = ANY(p.index_tx_ids)
             WHERE t.state IN ('failed', 'canceled')
           )
           AND NOT EXISTS (
             SELECT 1 FROM previous_build p
             JOIN ${s}.entity_bindings eb
               ON eb.ontology = $3 AND eb.owner = $2 AND eb.source = p.target_datasource
             WHERE p.uses_entity_resolution AND eb.updated_at >= p.started_at
           )
           AND NOT EXISTS (
             SELECT 1 FROM previous_build p
             JOIN ${s}.entity_binding_history ebh
               ON ebh.ontology = $3 AND ebh.owner = $2 AND ebh.source = p.target_datasource
             WHERE p.uses_entity_resolution AND ebh.happened_at >= p.started_at
           )
           AND NOT EXISTS (SELECT * FROM previous_inputs EXCEPT SELECT * FROM current_inputs)
           AND NOT EXISTS (SELECT * FROM current_inputs EXCEPT SELECT * FROM previous_inputs) AS unchanged`,
        [buildId, access.principal.owner, model.document.id, pipelineId, model.release, snapshotIds],
      );
      return row?.unchanged === true;
    });
  }
}
