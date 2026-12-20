import type { Database, Sql } from './database.js';

export type AiFdeApplyReceiptStatus = 'pending' | 'recorded' | 'failed_retryable';

export const SUPPORTED_AIFDE_APPLY_ARTIFACT_KINDS = [
  'pipeline_draft',
  'ontology_branch',
  'wasm_function',
  'workshop_view',
  'workflow_revision',
] as const;
export type AiFdeApplyArtifactKind = (typeof SUPPORTED_AIFDE_APPLY_ARTIFACT_KINDS)[number];

export interface AiFdeApplyOutboxRecord {
  proposalId: string;
  artifactDigest: string;
  artifactKind: string;
  appliedBy: string;
  applyResult: Record<string, unknown>;
  receiptPayload: Record<string, unknown>;
  receiptStatus: AiFdeApplyReceiptStatus;
  receiptEndpoint: 'apply-receipt' | 'continue' | null;
  idempotencyKey: string;
  attemptCount: number;
  nextRetryAt: string | null;
  lastError: string | null;
  appliedAt: string;
  recordedAt: string | null;
}

export interface AiFdeApplyOutboxSummary {
  total: number;
  pending: number;
  failedRetryable: number;
  unrecorded: number;
  recorded: number;
}

export interface RecordApplyOutboxInput {
  proposalId: string;
  artifactDigest: string;
  artifactKind: string;
  appliedBy: string;
  applyResult: Record<string, unknown>;
  receiptPayload: Record<string, unknown>;
  idempotencyKey?: string;
  appliedAt?: string;
}

export interface MarkOutboxAttemptFailedOptions {
  baseBackoffMs?: number;
  maxBackoffMs?: number;
  maxAttemptsBeforeFailedRetryable?: number;
  now?: Date;
}

export interface AiFdeApplyOutboxStore {
  readonly backend: 'postgres' | 'sqlite' | 'memory';
  readonly durable: boolean;
  initialize(): Promise<void>;
  findExisting(proposalId: string, artifactDigest?: string): Promise<AiFdeApplyOutboxRecord | null>;
  recordApplied(input: RecordApplyOutboxInput): Promise<{ created: boolean; record: AiFdeApplyOutboxRecord }>;
  markRecorded(
    proposalId: string,
    artifactDigest: string,
    endpoint: 'apply-receipt' | 'continue' | null,
    now?: Date,
  ): Promise<AiFdeApplyOutboxRecord | null>;
  markAttemptFailed(
    proposalId: string,
    artifactDigest: string,
    errorMessage: string,
    options?: MarkOutboxAttemptFailedOptions,
  ): Promise<AiFdeApplyOutboxRecord | null>;
  list(filter?: {
    status?: AiFdeApplyReceiptStatus;
    proposalId?: string;
    appliedBy?: string;
    limit?: number;
  }): Promise<AiFdeApplyOutboxRecord[]>;
  listRetryable(options?: {
    dueOnly?: boolean;
    proposalId?: string;
    appliedBy?: string;
    limit?: number;
    now?: Date;
  }): Promise<AiFdeApplyOutboxRecord[]>;
  summary(filter?: { appliedBy?: string }): Promise<AiFdeApplyOutboxSummary>;
  close?(): Promise<void> | void;
}

const DEFAULT_BASE_BACKOFF_MS = 2_000;
const DEFAULT_MAX_BACKOFF_MS = 300_000;
const DEFAULT_MAX_ATTEMPTS_BEFORE_FAILED_RETRYABLE = 5;

export function buildApplyReceiptIdempotencyKey(proposalId: string, artifactDigest: string): string {
  return `aifde-receipt:${proposalId}:${artifactDigest.toLowerCase()}`;
}

export function computeOutboxBackoffMs(
  attemptCount: number,
  baseMs = DEFAULT_BASE_BACKOFF_MS,
  maxMs = DEFAULT_MAX_BACKOFF_MS,
): number {
  const safeAttempt = Math.max(1, Math.min(20, Math.trunc(attemptCount)));
  const safeBase = Math.max(50, Math.trunc(baseMs));
  const safeMax = Math.max(safeBase, Math.trunc(maxMs));
  return Math.min(safeMax, safeBase * (2 ** (safeAttempt - 1)));
}

function parseJsonObject(value: unknown): Record<string, unknown> {
  if (value && typeof value === 'object' && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  if (typeof value === 'string' && value.trim()) {
    try {
      const parsed = JSON.parse(value) as unknown;
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        return parsed as Record<string, unknown>;
      }
    } catch {
      // Fall through to empty object
    }
  }
  return {};
}

function toIsoOrNull(value: unknown): string | null {
  if (value === null || value === undefined || value === '') return null;
  if (value instanceof Date) return value.toISOString();
  const parsed = Date.parse(String(value));
  return Number.isFinite(parsed) ? new Date(parsed).toISOString() : String(value);
}

function mapOutboxRow(row: Record<string, unknown>): AiFdeApplyOutboxRecord {
  const endpointRaw = row.receipt_endpoint;
  const receiptEndpoint =
    endpointRaw === 'apply-receipt' || endpointRaw === 'continue' ? endpointRaw : null;
  const statusRaw = String(row.receipt_status ?? 'pending');
  const receiptStatus: AiFdeApplyReceiptStatus =
    statusRaw === 'recorded' || statusRaw === 'failed_retryable' ? statusRaw : 'pending';
  const proposalId = String(row.proposal_id);
  const artifactDigest = String(row.artifact_digest).toLowerCase();
  return {
    proposalId,
    artifactDigest,
    artifactKind: String(row.artifact_kind),
    appliedBy: String(row.applied_by),
    applyResult: parseJsonObject(row.apply_result_json),
    receiptPayload: parseJsonObject(row.receipt_payload_json),
    receiptStatus,
    receiptEndpoint,
    idempotencyKey:
      typeof row.idempotency_key === 'string' && row.idempotency_key
        ? row.idempotency_key
        : buildApplyReceiptIdempotencyKey(proposalId, artifactDigest),
    attemptCount: Math.max(0, Number(row.attempt_count ?? 0) || 0),
    nextRetryAt: toIsoOrNull(row.next_retry_at),
    lastError: row.last_error !== null && row.last_error !== undefined ? String(row.last_error) : null,
    appliedAt: toIsoOrNull(row.applied_at) ?? new Date().toISOString(),
    recordedAt: toIsoOrNull(row.recorded_at),
  };
}

/**
 * Initializes the durable `aifde_apply_outbox` table in Foundry's PostgreSQL schema.
 * Short-circuits via read-only `to_regclass` when the table already exists so non-owner
 * runtime database roles (without `CREATE` on schema) never fail with `42501`.
 */
export async function initializeAiFdeApplyOutbox(db: Database, client?: Sql): Promise<void> {
  const s = db.schema;
  const exists = (await db.query<{ reg: string | null }>(
    `SELECT to_regclass($1) AS reg`,
    [`${s}.aifde_apply_outbox`],
    client,
  )).rows[0]?.reg;
  if (exists) return;
  await db.query(
    `CREATE TABLE IF NOT EXISTS ${s}.aifde_apply_outbox (
       proposal_id text NOT NULL,
       artifact_digest text NOT NULL,
       artifact_kind text NOT NULL,
       applied_by text NOT NULL,
       apply_result_json jsonb NOT NULL,
       receipt_payload_json jsonb NOT NULL,
       receipt_status text NOT NULL CHECK (receipt_status IN ('pending', 'recorded', 'failed_retryable')) DEFAULT 'pending',
       receipt_endpoint text,
       idempotency_key text NOT NULL,
       attempt_count integer NOT NULL DEFAULT 0,
       next_retry_at timestamptz,
       last_error text,
       applied_at timestamptz NOT NULL DEFAULT now(),
       recorded_at timestamptz,
       PRIMARY KEY (proposal_id, artifact_digest)
     );
     CREATE INDEX IF NOT EXISTS aifde_apply_outbox_status_retry_idx
       ON ${s}.aifde_apply_outbox (receipt_status, next_retry_at);
     CREATE INDEX IF NOT EXISTS aifde_apply_outbox_proposal_idx
       ON ${s}.aifde_apply_outbox (proposal_id);`,
    [],
    client,
  );
}

/**
 * Durable PostgreSQL-backed apply receipt outbox for cross-repo Foundry -> MDN-Agents reconciliation.
 */
export class PgAiFdeApplyOutboxStore implements AiFdeApplyOutboxStore {
  readonly backend = 'postgres' as const;
  readonly durable = true;
  private initialized = false;
  private initializing?: Promise<void>;

  constructor(private readonly db: Database) {}

  async initialize(): Promise<void> {
    if (this.initialized) return;
    if (!this.initializing) {
      this.initializing = initializeAiFdeApplyOutbox(this.db)
        .then(() => {
          this.initialized = true;
        })
        .finally(() => {
          this.initializing = undefined;
        });
    }
    await this.initializing;
  }

  async findExisting(proposalId: string, artifactDigest?: string): Promise<AiFdeApplyOutboxRecord | null> {
    await this.initialize();
    const digestLower = artifactDigest?.toLowerCase();
    if (digestLower) {
      const exact = (
        await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${this.db.schema}.aifde_apply_outbox
           WHERE proposal_id = $1 AND artifact_digest = $2
           LIMIT 1`,
          [proposalId, digestLower],
        )
      ).rows[0];
      if (exact) return mapOutboxRow(exact);
    }
    const byProposal = (
      await this.db.query<Record<string, unknown>>(
        `SELECT * FROM ${this.db.schema}.aifde_apply_outbox
         WHERE proposal_id = $1
         ORDER BY applied_at DESC
         LIMIT 1`,
        [proposalId],
      )
    ).rows[0];
    return byProposal ? mapOutboxRow(byProposal) : null;
  }

  async recordApplied(input: RecordApplyOutboxInput): Promise<{ created: boolean; record: AiFdeApplyOutboxRecord }> {
    await this.initialize();
    const artifactDigest = input.artifactDigest.toLowerCase();
    const idempotencyKey = input.idempotencyKey ?? buildApplyReceiptIdempotencyKey(input.proposalId, artifactDigest);
    const appliedAt = input.appliedAt ?? new Date().toISOString();

    const inserted = (
      await this.db.query<Record<string, unknown>>(
        `INSERT INTO ${this.db.schema}.aifde_apply_outbox (
           proposal_id, artifact_digest, artifact_kind, applied_by,
           apply_result_json, receipt_payload_json, receipt_status,
           idempotency_key, attempt_count, next_retry_at, applied_at
         )
         VALUES ($1, $2, $3, $4, $5::jsonb, $6::jsonb, 'pending', $7, 0, $8::timestamptz, $8::timestamptz)
         ON CONFLICT (proposal_id, artifact_digest) DO NOTHING
         RETURNING *`,
        [
          input.proposalId,
          artifactDigest,
          input.artifactKind,
          input.appliedBy,
          JSON.stringify(input.applyResult),
          JSON.stringify(input.receiptPayload),
          idempotencyKey,
          appliedAt,
        ],
      )
    ).rows[0];

    if (inserted) {
      return { created: true, record: mapOutboxRow(inserted) };
    }
    const existing = await this.findExisting(input.proposalId, artifactDigest);
    if (!existing) {
      throw new Error(`Failed to persist or retrieve outbox row for proposal ${input.proposalId}`);
    }
    return { created: false, record: existing };
  }

  async markRecorded(
    proposalId: string,
    artifactDigest: string,
    endpoint: 'apply-receipt' | 'continue' | null,
    now = new Date(),
  ): Promise<AiFdeApplyOutboxRecord | null> {
    await this.initialize();
    const { rows } = await this.db.query<Record<string, unknown>>(
      `UPDATE ${this.db.schema}.aifde_apply_outbox
       SET receipt_status = 'recorded',
           receipt_endpoint = $3,
           attempt_count = attempt_count + 1,
           next_retry_at = NULL,
           last_error = NULL,
           recorded_at = $4::timestamptz
       WHERE proposal_id = $1 AND artifact_digest = $2
       RETURNING *`,
      [proposalId, artifactDigest.toLowerCase(), endpoint, now.toISOString()],
    );
    return rows[0] ? mapOutboxRow(rows[0]) : null;
  }

  async markAttemptFailed(
    proposalId: string,
    artifactDigest: string,
    errorMessage: string,
    options: MarkOutboxAttemptFailedOptions = {},
  ): Promise<AiFdeApplyOutboxRecord | null> {
    await this.initialize();
    const now = options.now ?? new Date();
    const baseMs = options.baseBackoffMs ?? DEFAULT_BASE_BACKOFF_MS;
    const maxMs = options.maxBackoffMs ?? DEFAULT_MAX_BACKOFF_MS;
    const threshold = options.maxAttemptsBeforeFailedRetryable ?? DEFAULT_MAX_ATTEMPTS_BEFORE_FAILED_RETRYABLE;
    const truncatedError = errorMessage.slice(0, 1000);

    return this.db.transaction(async client => {
      const existingRow = (
        await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${this.db.schema}.aifde_apply_outbox
           WHERE proposal_id = $1 AND artifact_digest = $2
           FOR UPDATE`,
          [proposalId, artifactDigest.toLowerCase()],
          client,
        )
      ).rows[0];
      if (!existingRow) return null;
      const existing = mapOutboxRow(existingRow);
      if (existing.receiptStatus === 'recorded') {
        return existing;
      }
      const nextAttempt = existing.attemptCount + 1;
      const backoffMs = computeOutboxBackoffMs(nextAttempt, baseMs, maxMs);
      const nextRetryAt = new Date(now.getTime() + backoffMs).toISOString();
      const nextStatus: AiFdeApplyReceiptStatus =
        nextAttempt >= threshold ? 'failed_retryable' : 'pending';
      const { rows } = await this.db.query<Record<string, unknown>>(
        `UPDATE ${this.db.schema}.aifde_apply_outbox
         SET receipt_status = $3,
             attempt_count = $4,
             next_retry_at = $5::timestamptz,
             last_error = $6
         WHERE proposal_id = $1 AND artifact_digest = $2 AND receipt_status <> 'recorded'
         RETURNING *`,
        [proposalId, artifactDigest.toLowerCase(), nextStatus, nextAttempt, nextRetryAt, truncatedError],
        client,
      );
      return rows[0] ? mapOutboxRow(rows[0]) : existing;
    });
  }

  async list(filter?: {
    status?: AiFdeApplyReceiptStatus;
    proposalId?: string;
    appliedBy?: string;
    limit?: number;
  }): Promise<AiFdeApplyOutboxRecord[]> {
    await this.initialize();
    const limit = Math.max(1, Math.min(200, filter?.limit ?? 100));
    const params: unknown[] = [];
    const clauses: string[] = [];
    if (filter?.status) {
      params.push(filter.status);
      clauses.push(`receipt_status = $${params.length}`);
    }
    if (filter?.proposalId) {
      params.push(filter.proposalId);
      clauses.push(`proposal_id = $${params.length}`);
    }
    if (filter?.appliedBy !== undefined) {
      params.push(filter.appliedBy);
      clauses.push(`applied_by = $${params.length}`);
    }
    params.push(limit);
    const where = clauses.length > 0 ? `WHERE ${clauses.join(' AND ')}` : '';
    const { rows } = await this.db.query<Record<string, unknown>>(
      `SELECT * FROM ${this.db.schema}.aifde_apply_outbox
       ${where}
       ORDER BY applied_at DESC
       LIMIT $${params.length}`,
      params,
    );
    return rows.map(mapOutboxRow);
  }

  async listRetryable(options?: {
    dueOnly?: boolean;
    proposalId?: string;
    appliedBy?: string;
    limit?: number;
    now?: Date;
  }): Promise<AiFdeApplyOutboxRecord[]> {
    await this.initialize();
    const limit = Math.max(1, Math.min(200, options?.limit ?? 50));
    const params: unknown[] = [];
    const clauses: string[] = [`receipt_status IN ('pending', 'failed_retryable')`];
    if (options?.proposalId) {
      params.push(options.proposalId);
      clauses.push(`proposal_id = $${params.length}`);
    }
    if (options?.appliedBy !== undefined) {
      params.push(options.appliedBy);
      clauses.push(`applied_by = $${params.length}`);
    }
    if (options?.dueOnly) {
      params.push((options.now ?? new Date()).toISOString());
      clauses.push(`(next_retry_at IS NULL OR next_retry_at <= $${params.length}::timestamptz)`);
    }
    params.push(limit);
    const { rows } = await this.db.query<Record<string, unknown>>(
      `SELECT * FROM ${this.db.schema}.aifde_apply_outbox
       WHERE ${clauses.join(' AND ')}
       ORDER BY applied_at ASC
       LIMIT $${params.length}`,
      params,
    );
    return rows.map(mapOutboxRow);
  }

  async summary(filter?: { appliedBy?: string }): Promise<AiFdeApplyOutboxSummary> {
    await this.initialize();
    const params: unknown[] = [];
    const where = filter?.appliedBy !== undefined ? (params.push(filter.appliedBy), `WHERE applied_by = $1`) : '';
    const { rows } = await this.db.query<{ receipt_status: string; cnt: string }>(
      `SELECT receipt_status, count(*)::text AS cnt
       FROM ${this.db.schema}.aifde_apply_outbox
       ${where}
       GROUP BY receipt_status`,
      params,
    );
    let pending = 0;
    let failedRetryable = 0;
    let recorded = 0;
    for (const row of rows) {
      const count = Number(row.cnt) || 0;
      if (row.receipt_status === 'pending') pending += count;
      else if (row.receipt_status === 'failed_retryable') failedRetryable += count;
      else if (row.receipt_status === 'recorded') recorded += count;
    }
    const unrecorded = pending + failedRetryable;
    return {
      total: unrecorded + recorded,
      pending,
      failedRetryable,
      unrecorded,
      recorded,
    };
  }
}

interface SqliteStatementLike {
  run(...params: unknown[]): { changes?: number | bigint };
  get(...params: unknown[]): Record<string, unknown> | undefined;
  all(...params: unknown[]): Record<string, unknown>[];
}

interface SqliteDatabaseLike {
  exec(sql: string): void;
  prepare(sql: string): SqliteStatementLike;
  close(): void;
}

const SQLITE_SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS aifde_apply_outbox (
  proposal_id TEXT NOT NULL,
  artifact_digest TEXT NOT NULL,
  artifact_kind TEXT NOT NULL,
  applied_by TEXT NOT NULL,
  apply_result_json TEXT NOT NULL,
  receipt_payload_json TEXT NOT NULL,
  receipt_status TEXT NOT NULL CHECK (receipt_status IN ('pending', 'recorded', 'failed_retryable')) DEFAULT 'pending',
  receipt_endpoint TEXT,
  idempotency_key TEXT NOT NULL,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  next_retry_at TEXT,
  last_error TEXT,
  applied_at TEXT NOT NULL,
  recorded_at TEXT,
  PRIMARY KEY (proposal_id, artifact_digest)
);
CREATE INDEX IF NOT EXISTS aifde_apply_outbox_status_retry_idx
  ON aifde_apply_outbox (receipt_status, next_retry_at);
CREATE INDEX IF NOT EXISTS aifde_apply_outbox_proposal_idx
  ON aifde_apply_outbox (proposal_id);
`;

/**
 * Durable SQLite-backed apply receipt outbox (powered by Node 22 built-in `node:sqlite`)
 * for lightweight / standalone SQLite deployments or restart-persistence tests.
 */
export class SqliteAiFdeApplyOutboxStore implements AiFdeApplyOutboxStore {
  readonly backend = 'sqlite' as const;
  readonly durable = true;
  private db?: SqliteDatabaseLike;
  private initialized = false;

  constructor(private readonly filePath: string) {}

  private async ensureOpen(): Promise<SqliteDatabaseLike> {
    if (!this.db) {
      const sqliteMod = (await import('node:sqlite')) as unknown as {
        DatabaseSync: new (path: string) => SqliteDatabaseLike;
      };
      this.db = new sqliteMod.DatabaseSync(this.filePath);
    }
    if (!this.initialized) {
      this.db.exec('PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;');
      this.db.exec(SQLITE_SCHEMA_SQL);
      this.initialized = true;
    }
    return this.db;
  }

  async initialize(): Promise<void> {
    await this.ensureOpen();
  }

  async findExisting(proposalId: string, artifactDigest?: string): Promise<AiFdeApplyOutboxRecord | null> {
    const db = await this.ensureOpen();
    const digestLower = artifactDigest?.toLowerCase();
    if (digestLower) {
      const exact = db
        .prepare(`SELECT * FROM aifde_apply_outbox WHERE proposal_id = ? AND artifact_digest = ? LIMIT 1`)
        .get(proposalId, digestLower);
      if (exact) return mapOutboxRow(exact);
    }
    const byProposal = db
      .prepare(`SELECT * FROM aifde_apply_outbox WHERE proposal_id = ? ORDER BY applied_at DESC LIMIT 1`)
      .get(proposalId);
    return byProposal ? mapOutboxRow(byProposal) : null;
  }

  async recordApplied(input: RecordApplyOutboxInput): Promise<{ created: boolean; record: AiFdeApplyOutboxRecord }> {
    const db = await this.ensureOpen();
    const artifactDigest = input.artifactDigest.toLowerCase();
    const idempotencyKey = input.idempotencyKey ?? buildApplyReceiptIdempotencyKey(input.proposalId, artifactDigest);
    const appliedAt = input.appliedAt ?? new Date().toISOString();

    const res = db
      .prepare(
        `INSERT OR IGNORE INTO aifde_apply_outbox (
           proposal_id, artifact_digest, artifact_kind, applied_by,
           apply_result_json, receipt_payload_json, receipt_status,
           idempotency_key, attempt_count, next_retry_at, applied_at
         ) VALUES (?, ?, ?, ?, ?, ?, 'pending', ?, 0, ?, ?)`,
      )
      .run(
        input.proposalId,
        artifactDigest,
        input.artifactKind,
        input.appliedBy,
        JSON.stringify(input.applyResult),
        JSON.stringify(input.receiptPayload),
        idempotencyKey,
        appliedAt,
        appliedAt,
      );

    const row = await this.findExisting(input.proposalId, artifactDigest);
    if (!row) {
      throw new Error(`Failed to persist or retrieve SQLite outbox row for proposal ${input.proposalId}`);
    }
    return { created: Number(res.changes ?? 0) > 0, record: row };
  }

  async markRecorded(
    proposalId: string,
    artifactDigest: string,
    endpoint: 'apply-receipt' | 'continue' | null,
    now = new Date(),
  ): Promise<AiFdeApplyOutboxRecord | null> {
    const db = await this.ensureOpen();
    db.prepare(
      `UPDATE aifde_apply_outbox
       SET receipt_status = 'recorded',
           receipt_endpoint = ?,
           attempt_count = attempt_count + 1,
           next_retry_at = NULL,
           last_error = NULL,
           recorded_at = ?
       WHERE proposal_id = ? AND artifact_digest = ?`,
    ).run(endpoint, now.toISOString(), proposalId, artifactDigest.toLowerCase());
    return this.findExisting(proposalId, artifactDigest);
  }

  async markAttemptFailed(
    proposalId: string,
    artifactDigest: string,
    errorMessage: string,
    options: MarkOutboxAttemptFailedOptions = {},
  ): Promise<AiFdeApplyOutboxRecord | null> {
    const db = await this.ensureOpen();
    const existing = await this.findExisting(proposalId, artifactDigest);
    if (!existing) return null;
    if (existing.receiptStatus === 'recorded') return existing;

    const now = options.now ?? new Date();
    const baseMs = options.baseBackoffMs ?? DEFAULT_BASE_BACKOFF_MS;
    const maxMs = options.maxBackoffMs ?? DEFAULT_MAX_BACKOFF_MS;
    const threshold = options.maxAttemptsBeforeFailedRetryable ?? DEFAULT_MAX_ATTEMPTS_BEFORE_FAILED_RETRYABLE;
    const nextAttempt = existing.attemptCount + 1;
    const nextRetryAt = new Date(now.getTime() + computeOutboxBackoffMs(nextAttempt, baseMs, maxMs)).toISOString();
    const nextStatus: AiFdeApplyReceiptStatus = nextAttempt >= threshold ? 'failed_retryable' : 'pending';

    db.prepare(
      `UPDATE aifde_apply_outbox
       SET receipt_status = ?,
           attempt_count = ?,
           next_retry_at = ?,
           last_error = ?
       WHERE proposal_id = ? AND artifact_digest = ? AND receipt_status <> 'recorded'`,
    ).run(nextStatus, nextAttempt, nextRetryAt, errorMessage.slice(0, 1000), proposalId, artifactDigest.toLowerCase());
    return this.findExisting(proposalId, artifactDigest);
  }

  async list(filter?: {
    status?: AiFdeApplyReceiptStatus;
    proposalId?: string;
    appliedBy?: string;
    limit?: number;
  }): Promise<AiFdeApplyOutboxRecord[]> {
    const db = await this.ensureOpen();
    const limit = Math.max(1, Math.min(200, filter?.limit ?? 100));
    const params: unknown[] = [];
    const clauses: string[] = [];
    if (filter?.status) {
      clauses.push('receipt_status = ?');
      params.push(filter.status);
    }
    if (filter?.proposalId) {
      clauses.push('proposal_id = ?');
      params.push(filter.proposalId);
    }
    if (filter?.appliedBy !== undefined) {
      clauses.push('applied_by = ?');
      params.push(filter.appliedBy);
    }
    params.push(limit);
    const where = clauses.length > 0 ? `WHERE ${clauses.join(' AND ')}` : '';
    const rows = db
      .prepare(`SELECT * FROM aifde_apply_outbox ${where} ORDER BY applied_at DESC LIMIT ?`)
      .all(...params);
    return rows.map(mapOutboxRow);
  }

  async listRetryable(options?: {
    dueOnly?: boolean;
    proposalId?: string;
    appliedBy?: string;
    limit?: number;
    now?: Date;
  }): Promise<AiFdeApplyOutboxRecord[]> {
    const db = await this.ensureOpen();
    const limit = Math.max(1, Math.min(200, options?.limit ?? 50));
    const params: unknown[] = [];
    const clauses: string[] = [`receipt_status IN ('pending', 'failed_retryable')`];
    if (options?.proposalId) {
      clauses.push('proposal_id = ?');
      params.push(options.proposalId);
    }
    if (options?.appliedBy !== undefined) {
      clauses.push('applied_by = ?');
      params.push(options.appliedBy);
    }
    if (options?.dueOnly) {
      clauses.push('(next_retry_at IS NULL OR next_retry_at <= ?)');
      params.push((options.now ?? new Date()).toISOString());
    }
    params.push(limit);
    const rows = db
      .prepare(`SELECT * FROM aifde_apply_outbox WHERE ${clauses.join(' AND ')} ORDER BY applied_at ASC LIMIT ?`)
      .all(...params);
    return rows.map(mapOutboxRow);
  }

  async summary(filter?: { appliedBy?: string }): Promise<AiFdeApplyOutboxSummary> {
    const db = await this.ensureOpen();
    const rows = filter?.appliedBy !== undefined
      ? db
          .prepare(`SELECT receipt_status, COUNT(*) AS cnt FROM aifde_apply_outbox WHERE applied_by = ? GROUP BY receipt_status`)
          .all(filter.appliedBy)
      : db
          .prepare(`SELECT receipt_status, COUNT(*) AS cnt FROM aifde_apply_outbox GROUP BY receipt_status`)
          .all();
    let pending = 0;
    let failedRetryable = 0;
    let recorded = 0;
    for (const row of rows) {
      const count = Number(row.cnt) || 0;
      if (row.receipt_status === 'pending') pending += count;
      else if (row.receipt_status === 'failed_retryable') failedRetryable += count;
      else if (row.receipt_status === 'recorded') recorded += count;
    }
    const unrecorded = pending + failedRetryable;
    return {
      total: unrecorded + recorded,
      pending,
      failedRetryable,
      unrecorded,
      recorded,
    };
  }

  close(): void {
    if (this.db) {
      this.db.close();
      this.db = undefined;
      this.initialized = false;
    }
  }
}

/**
 * Fallback in-memory outbox used ONLY when `mountWorkbenchAiFdeProxy` is mounted in isolated
 * unit tests without a Foundry `Database` or `outboxSqlitePath`.
 */
export class InMemoryAiFdeApplyOutboxStore implements AiFdeApplyOutboxStore {
  readonly backend = 'memory' as const;
  readonly durable = false;
  private readonly records = new Map<string, AiFdeApplyOutboxRecord>();

  private key(proposalId: string, artifactDigest: string): string {
    return `${proposalId}:${artifactDigest.toLowerCase()}`;
  }

  async initialize(): Promise<void> {}

  async findExisting(proposalId: string, artifactDigest?: string): Promise<AiFdeApplyOutboxRecord | null> {
    if (artifactDigest) {
      const exact = this.records.get(this.key(proposalId, artifactDigest));
      if (exact) return structuredClone(exact);
    }
    for (const record of this.records.values()) {
      if (record.proposalId === proposalId) return structuredClone(record);
    }
    return null;
  }

  async recordApplied(input: RecordApplyOutboxInput): Promise<{ created: boolean; record: AiFdeApplyOutboxRecord }> {
    const artifactDigest = input.artifactDigest.toLowerCase();
    const k = this.key(input.proposalId, artifactDigest);
    const existing = this.records.get(k);
    if (existing) {
      return { created: false, record: structuredClone(existing) };
    }
    const appliedAt = input.appliedAt ?? new Date().toISOString();
    const record: AiFdeApplyOutboxRecord = {
      proposalId: input.proposalId,
      artifactDigest,
      artifactKind: input.artifactKind,
      appliedBy: input.appliedBy,
      applyResult: structuredClone(input.applyResult),
      receiptPayload: structuredClone(input.receiptPayload),
      receiptStatus: 'pending',
      receiptEndpoint: null,
      idempotencyKey: input.idempotencyKey ?? buildApplyReceiptIdempotencyKey(input.proposalId, artifactDigest),
      attemptCount: 0,
      nextRetryAt: appliedAt,
      lastError: null,
      appliedAt,
      recordedAt: null,
    };
    this.records.set(k, record);
    return { created: true, record: structuredClone(record) };
  }

  async markRecorded(
    proposalId: string,
    artifactDigest: string,
    endpoint: 'apply-receipt' | 'continue' | null,
    now = new Date(),
  ): Promise<AiFdeApplyOutboxRecord | null> {
    const k = this.key(proposalId, artifactDigest);
    const existing = this.records.get(k);
    if (!existing) return null;
    existing.receiptStatus = 'recorded';
    existing.receiptEndpoint = endpoint;
    existing.attemptCount += 1;
    existing.nextRetryAt = null;
    existing.lastError = null;
    existing.recordedAt = now.toISOString();
    return structuredClone(existing);
  }

  async markAttemptFailed(
    proposalId: string,
    artifactDigest: string,
    errorMessage: string,
    options: MarkOutboxAttemptFailedOptions = {},
  ): Promise<AiFdeApplyOutboxRecord | null> {
    const k = this.key(proposalId, artifactDigest);
    const existing = this.records.get(k);
    if (!existing) return null;
    if (existing.receiptStatus === 'recorded') return structuredClone(existing);
    const now = options.now ?? new Date();
    const baseMs = options.baseBackoffMs ?? DEFAULT_BASE_BACKOFF_MS;
    const maxMs = options.maxBackoffMs ?? DEFAULT_MAX_BACKOFF_MS;
    const threshold = options.maxAttemptsBeforeFailedRetryable ?? DEFAULT_MAX_ATTEMPTS_BEFORE_FAILED_RETRYABLE;
    existing.attemptCount += 1;
    existing.nextRetryAt = new Date(now.getTime() + computeOutboxBackoffMs(existing.attemptCount, baseMs, maxMs)).toISOString();
    existing.lastError = errorMessage.slice(0, 1000);
    existing.receiptStatus = existing.attemptCount >= threshold ? 'failed_retryable' : 'pending';
    return structuredClone(existing);
  }

  async list(filter?: {
    status?: AiFdeApplyReceiptStatus;
    proposalId?: string;
    appliedBy?: string;
    limit?: number;
  }): Promise<AiFdeApplyOutboxRecord[]> {
    const limit = Math.max(1, Math.min(200, filter?.limit ?? 100));
    return [...this.records.values()]
      .filter(
        r =>
          (!filter?.status || r.receiptStatus === filter.status)
          && (!filter?.proposalId || r.proposalId === filter.proposalId)
          && (filter?.appliedBy === undefined || r.appliedBy === filter.appliedBy),
      )
      .sort((a, b) => Date.parse(b.appliedAt) - Date.parse(a.appliedAt))
      .slice(0, limit)
      .map(r => structuredClone(r));
  }

  async listRetryable(options?: {
    dueOnly?: boolean;
    proposalId?: string;
    appliedBy?: string;
    limit?: number;
    now?: Date;
  }): Promise<AiFdeApplyOutboxRecord[]> {
    const limit = Math.max(1, Math.min(200, options?.limit ?? 50));
    const nowMs = (options?.now ?? new Date()).getTime();
    return [...this.records.values()]
      .filter(r => {
        if (r.receiptStatus !== 'pending' && r.receiptStatus !== 'failed_retryable') return false;
        if (options?.proposalId && r.proposalId !== options.proposalId) return false;
        if (options?.appliedBy !== undefined && r.appliedBy !== options.appliedBy) return false;
        if (options?.dueOnly && r.nextRetryAt && Date.parse(r.nextRetryAt) > nowMs) return false;
        return true;
      })
      .sort((a, b) => Date.parse(a.appliedAt) - Date.parse(b.appliedAt))
      .slice(0, limit)
      .map(r => structuredClone(r));
  }

  async summary(filter?: { appliedBy?: string }): Promise<AiFdeApplyOutboxSummary> {
    let pending = 0;
    let failedRetryable = 0;
    let recorded = 0;
    for (const r of this.records.values()) {
      if (filter?.appliedBy !== undefined && r.appliedBy !== filter.appliedBy) continue;
      if (r.receiptStatus === 'pending') pending += 1;
      else if (r.receiptStatus === 'failed_retryable') failedRetryable += 1;
      else if (r.receiptStatus === 'recorded') recorded += 1;
    }
    const unrecorded = pending + failedRetryable;
    return {
      total: unrecorded + recorded,
      pending,
      failedRetryable,
      unrecorded,
      recorded,
    };
  }
}
