import { Conflict, InvalidInput } from '../core/identity.js';
import type { Ontology } from '../ontology/model.js';
import type { Database, Sql } from './database.js';
import { canReuseProjectionInPlace, type ProjectionTransform, type PublishedOntology } from './metadata.js';

/**
 * Zero-downtime Expand-and-Contract online schema migration runtime for MDN Foundry.
 *
 * Design principles:
 * - Never hold unbounded `ACCESS EXCLUSIVE` locks on active production tables: all DDL executes under
 *   explicit `lock_timeout` + `statement_timeout` with bounded retries on PostgreSQL `55P03` (`lock_not_available`).
 * - Indexes are created outside transactions via `CREATE [UNIQUE] INDEX CONCURRENTLY`, repairing any
 *   invalid leftover indexes from interrupted runs.
 * - CHECK / FOREIGN KEY constraints are added as `NOT VALID` (brief metadata lock) followed by
 *   `VALIDATE CONSTRAINT` (`SHARE UPDATE EXCLUSIVE`, allowing concurrent reads and writes).
 * - Static & runtime guardrails fail closed: any destructive/contract DDL or projection-cloning Ontology
 *   evolution automatically requires `maintenance` mode rather than risking online write stalls.
 */

export type MigrationMode = 'maintenance' | 'online';
export type MigrationPhase = 'expand' | 'contract';

export interface OnlineMigrationOptions {
  /** Maximum milliseconds to wait for a PostgreSQL relation lock before retrying (default: 2000). */
  lockTimeoutMs?: number;
  /** Maximum milliseconds for a single DDL statement (default: 30000). */
  statementTimeoutMs?: number;
  /** Maximum attempts on PostgreSQL lock_not_available (`55P03`) before failing closed (default: 5). */
  maxLockAttempts?: number;
  /** Base retry backoff in milliseconds (default: 150). */
  retryDelayMs?: number;
}

export interface ResolvedOnlineMigrationOptions {
  lockTimeoutMs: number;
  statementTimeoutMs: number;
  maxLockAttempts: number;
  retryDelayMs: number;
}

export function resolveOnlineMigrationOptions(opts: OnlineMigrationOptions = {}): ResolvedOnlineMigrationOptions {
  const lockTimeoutMs = opts.lockTimeoutMs ?? 2000;
  const statementTimeoutMs = opts.statementTimeoutMs ?? 30_000;
  const maxLockAttempts = opts.maxLockAttempts ?? 5;
  const retryDelayMs = opts.retryDelayMs ?? 150;
  if (!Number.isInteger(lockTimeoutMs) || lockTimeoutMs < 50 || lockTimeoutMs > 60_000) {
    throw new InvalidInput('lockTimeoutMs must be an integer between 50 and 60000');
  }
  if (!Number.isInteger(statementTimeoutMs) || statementTimeoutMs < 500 || statementTimeoutMs > 600_000) {
    throw new InvalidInput('statementTimeoutMs must be an integer between 500 and 600000');
  }
  if (!Number.isInteger(maxLockAttempts) || maxLockAttempts < 1 || maxLockAttempts > 50) {
    throw new InvalidInput('maxLockAttempts must be an integer between 1 and 50');
  }
  if (!Number.isInteger(retryDelayMs) || retryDelayMs < 10 || retryDelayMs > 10_000) {
    throw new InvalidInput('retryDelayMs must be an integer between 10 and 10000');
  }
  return { lockTimeoutMs, statementTimeoutMs, maxLockAttempts, retryDelayMs };
}

const PG_IDENT = /^[a-z_][a-z0-9_]{0,62}$/i;
function assertPgIdent(name: string, label: string): string {
  if (!PG_IDENT.test(name)) throw new InvalidInput(`Invalid PostgreSQL ${label}: ${name}`);
  return name;
}

function rawSchemaName(db: Database): string {
  return db.schema.replace(/^"|"$/g, '').replaceAll('""', '"');
}

/**
 * Single-pass PostgreSQL-aware comment and single-quoted string stripper.
 * Handles string-embedded comment delimiters and nested PostgreSQL block comments
 * without allowing string/comment smuggling to hide unsafe DDL, while deliberately
 * preserving dollar-quoted bodies (`DO $$ ... $$`) so unsafe DDL inside `DO` blocks
 * or functions is still rejected.
 */
function stripSqlCommentsAndStrings(sql: string): string {
  let out = '';
  let i = 0;
  const n = sql.length;
  while (i < n) {
    const ch = sql[i]!;
    if (ch === "'") {
      out += "''";
      i++;
      while (i < n) {
        if (sql[i] === "'") {
          if (sql[i + 1] === "'") {
            i += 2;
            continue;
          }
          i++;
          break;
        }
        i++;
      }
      continue;
    }
    if (ch === '-' && sql[i + 1] === '-') {
      out += ' ';
      i += 2;
      while (i < n && sql[i] !== '\n') i++;
      continue;
    }
    if (ch === '/' && sql[i + 1] === '*') {
      let depth = 1;
      let j = i + 2;
      while (j < n && depth > 0) {
        if (sql[j] === '/' && sql[j + 1] === '*') {
          depth++;
          j += 2;
        } else if (sql[j] === '*' && sql[j + 1] === '/') {
          depth--;
          j += 2;
        } else {
          j++;
        }
      }
      if (depth === 0) {
        out += ' ';
        i = j;
      } else {
        // Unclosed block comment: fail closed by leaving remainder visible to DDL rules.
        out += '/*';
        i += 2;
      }
      continue;
    }
    out += ch;
    i++;
  }
  return out;
}

const TRIGGER_IDENT = `(?:"[^"\\n;]+"|[a-z_][a-z0-9_$]*)`;
const TRIGGER_EVENT = `(?:INSERT|DELETE|TRUNCATE|UPDATE(?:\\s+OF\\s+${TRIGGER_IDENT}(?:\\s*,\\s*${TRIGGER_IDENT})*)?)`;
const TRIGGER_EVENT_HEADER_RE = new RegExp(
  `(\\bCREATE\\s+(?:OR\\s+REPLACE\\s+)?TRIGGER\\s+${TRIGGER_IDENT}\\s+(?:BEFORE|AFTER)\\s+)(${TRIGGER_EVENT}(?:\\s+OR\\s+${TRIGGER_EVENT}){0,6})(\\s+ON\\b)`,
  'gi',
);

/**
 * Masks the `TRUNCATE` event keyword strictly inside a syntactically matched
 * `CREATE [OR REPLACE] TRIGGER <name> BEFORE|AFTER <events> ON` clause so immutability
 * triggers (`BEFORE UPDATE OR DELETE OR TRUNCATE`) pass online DDL validation while
 * every statement-level `TRUNCATE` (including multi-statement or `DO` blocks) remains blocked.
 */
function maskTriggerEventTruncate(cleanedSql: string): string {
  return cleanedSql.replace(
    TRIGGER_EVENT_HEADER_RE,
    (_full, prefix: string, events: string, suffix: string) =>
      `${prefix}${events.replace(/\bTRUNCATE\b/gi, '__TRIGGER_EVENT_TRUNCATE__')}${suffix}`,
  );
}

const UNSAFE_ONLINE_DDL_RULES: readonly { pattern: RegExp; reason: string }[] = [
  { pattern: /\bLOCK\s+TABLE\b/i, reason: 'LOCK TABLE is forbidden in online migration mode' },
  { pattern: /\bTRUNCATE\b/i, reason: 'TRUNCATE is forbidden in online migration mode' },
  { pattern: /\bDROP\s+TABLE\b/i, reason: 'DROP TABLE is a contract-phase operation forbidden in online mode' },
  { pattern: /\bDROP\s+COLUMN\b/i, reason: 'DROP COLUMN is a contract-phase operation forbidden in online mode' },
  { pattern: /\bALTER\s+COLUMN\b[^;]*\bTYPE\b/i, reason: 'ALTER COLUMN ... TYPE rewrites the table and requires maintenance mode' },
  { pattern: /\bSET\s+NOT\s+NULL\b/i, reason: 'SET NOT NULL requires a validated CHECK constraint or maintenance mode' },
  { pattern: /\bCREATE\s+(?:UNIQUE\s+)?INDEX\b(?!\s+CONCURRENTLY\b)/i, reason: 'CREATE INDEX must use CONCURRENTLY in online migration mode' },
  { pattern: /\bDROP\s+INDEX\b(?!\s+CONCURRENTLY\b)/i, reason: 'DROP INDEX must use CONCURRENTLY in online migration mode' },
  {
    pattern: /\bADD\s+CONSTRAINT\b[^;]*\b(?:CHECK|FOREIGN\s+KEY)\b(?![^;]*\bNOT\s+VALID\b)/i,
    reason: 'Adding CHECK or FOREIGN KEY constraints online requires NOT VALID followed by VALIDATE CONSTRAINT',
  },
];

/** Statically validates that a DDL statement is safe to execute while live traffic is running. */
export function assertOnlineSafeDdl(sql: string): void {
  const cleaned = maskTriggerEventTruncate(stripSqlCommentsAndStrings(sql));
  for (const rule of UNSAFE_ONLINE_DDL_RULES) {
    if (rule.pattern.test(cleaned)) {
      throw new InvalidInput(rule.reason);
    }
  }
}

export interface LockSafeDdlResult {
  retries: number;
}

/**
 * Executes a single DDL statement under bounded `lock_timeout` and `statement_timeout`, retrying
 * on PostgreSQL `55P03` (`lock_not_available`) so online migrations never stall live traffic behind
 * an `ACCESS EXCLUSIVE` lock queue.
 */
export async function runLockSafeDdl(
  db: Database,
  sql: string,
  options: OnlineMigrationOptions & { enforceOnlineSafe?: boolean } = {},
): Promise<LockSafeDdlResult> {
  if (options.enforceOnlineSafe !== false) {
    assertOnlineSafeDdl(sql);
  }
  const opts = resolveOnlineMigrationOptions(options);
  let retries = 0;
  for (let attempt = 1; attempt <= opts.maxLockAttempts; attempt++) {
    const client = await db.pool.connect();
    try {
      await client.query(`SET lock_timeout = '${opts.lockTimeoutMs}ms'`);
      await client.query(`SET statement_timeout = '${opts.statementTimeoutMs}ms'`);
      await client.query(sql);
      return { retries };
    } catch (error) {
      const code = (error as { code?: string })?.code;
      if (code === '55P03' && attempt < opts.maxLockAttempts) {
        retries++;
        await new Promise(resolve => setTimeout(resolve, opts.retryDelayMs * attempt));
        continue;
      }
      if (code === '55P03') {
        throw new Conflict(
          `Online DDL could not acquire lock within ${opts.lockTimeoutMs}ms after ${opts.maxLockAttempts} attempts; retry during lower write load or use maintenance mode`,
        );
      }
      throw error;
    } finally {
      await client.query('RESET lock_timeout').catch(() => {});
      await client.query('RESET statement_timeout').catch(() => {});
      client.release();
    }
  }
  return { retries };
}

export interface ConcurrentIndexSpec {
  name: string;
  table: string;
  /** Everything after `ON schema.table`, e.g. `(owner, created_at DESC) WHERE state = 'open'`. */
  definition: string;
  unique?: boolean;
}

/**
 * Ensures an index exists without blocking concurrent reads or writes (`CREATE INDEX CONCURRENTLY`),
 * repairing any invalid index left behind by an interrupted prior build.
 */
export async function createIndexConcurrently(
  db: Database,
  spec: ConcurrentIndexSpec,
  options: OnlineMigrationOptions = {},
): Promise<{ created: boolean; repaired: boolean }> {
  const name = assertPgIdent(spec.name, 'index name');
  const table = assertPgIdent(spec.table, 'table name');
  const schemaName = rawSchemaName(db);
  const existing = (await db.query<{ indisvalid: boolean }>(
    `SELECT i.indisvalid
       FROM pg_class c
       JOIN pg_namespace n ON n.oid = c.relnamespace
       JOIN pg_index i ON i.indexrelid = c.oid
      WHERE n.nspname = $1 AND c.relname = $2`,
    [schemaName, name],
  )).rows[0];

  if (existing?.indisvalid) {
    return { created: false, repaired: false };
  }

  let repaired = false;
  if (existing && !existing.indisvalid) {
    await runLockSafeDdl(db, `DROP INDEX CONCURRENTLY IF EXISTS ${db.schema}.${name}`, {
      ...options,
      enforceOnlineSafe: true,
    });
    repaired = true;
  }

  const uniqueSql = spec.unique ? 'UNIQUE ' : '';
  await runLockSafeDdl(
    db,
    `CREATE ${uniqueSql}INDEX CONCURRENTLY IF NOT EXISTS ${name} ON ${db.schema}.${table} ${spec.definition}`,
    { ...options, enforceOnlineSafe: true },
  );
  return { created: true, repaired };
}

/**
 * Adds a column online only if missing (zero locks when already present).
 */
export async function ensureColumnOnline(
  db: Database,
  spec: { table: string; column: string; definition: string },
  options: OnlineMigrationOptions = {},
): Promise<{ added: boolean; retries: number }> {
  const table = assertPgIdent(spec.table, 'table name');
  const column = assertPgIdent(spec.column, 'column name');
  const schemaName = rawSchemaName(db);
  const exists = await db.query(
    `SELECT 1 FROM information_schema.columns WHERE table_schema=$1 AND table_name=$2 AND column_name=$3`,
    [schemaName, table, column],
  );
  if (exists.rowCount) return { added: false, retries: 0 };
  const { retries } = await runLockSafeDdl(
    db,
    `ALTER TABLE ${db.schema}.${table} ADD COLUMN IF NOT EXISTS ${column} ${spec.definition}`,
    { ...options, enforceOnlineSafe: true },
  );
  return { added: true, retries };
}

/**
 * Adds and validates a CHECK constraint online via `NOT VALID` + `VALIDATE CONSTRAINT`
 * (zero locks when an equivalent constraint is already present).
 */
export async function ensureCheckConstraintOnline(
  db: Database,
  spec: { table: string; constraint: string; checkExpression: string; matchSubstring?: string },
  options: OnlineMigrationOptions = {},
): Promise<{ updated: boolean; retries: number }> {
  const table = assertPgIdent(spec.table, 'table name');
  const constraint = assertPgIdent(spec.constraint, 'constraint name');
  const schemaName = rawSchemaName(db);
  const existing = (await db.query<{ def: string; validated: boolean }>(
    `WITH target AS MATERIALIZED (
       SELECT c.oid, c.convalidated AS validated
         FROM pg_constraint c
         JOIN pg_class rel ON rel.oid = c.conrelid
         JOIN pg_namespace ns ON ns.oid = rel.relnamespace
        WHERE ns.nspname = $1 AND rel.relname = $2 AND c.conname = $3
     )
     SELECT pg_get_constraintdef(oid) AS def, validated FROM target`,
    [schemaName, table, constraint],
  )).rows[0];

  const expectedNeedle = spec.matchSubstring ?? spec.checkExpression;
  if (existing && existing.validated && existing.def.includes(expectedNeedle)) {
    return { updated: false, retries: 0 };
  }

  let retries = 0;
  if (existing && !existing.def.includes(expectedNeedle)) {
    // Expand-safe, resumable constraint widening: add/resume staging NOT VALID constraint, validate it,
    // then atomically drop the narrower old constraint and rename inside one lock-bounded transaction.
    const tmpName = `${constraint}_next`;
    const staging = (await db.query<{ def: string; validated: boolean }>(
      `WITH target AS MATERIALIZED (
         SELECT c.oid, c.convalidated AS validated
           FROM pg_constraint c
           JOIN pg_class rel ON rel.oid = c.conrelid
           JOIN pg_namespace ns ON ns.oid = rel.relnamespace
          WHERE ns.nspname = $1 AND rel.relname = $2 AND c.conname = $3
       )
       SELECT pg_get_constraintdef(oid) AS def, validated FROM target`,
      [schemaName, table, tmpName],
    )).rows[0];

    if (staging && !staging.def.includes(expectedNeedle)) {
      const rDropStale = await runLockSafeDdl(
        db,
        `ALTER TABLE ${db.schema}.${table} DROP CONSTRAINT IF EXISTS ${tmpName}`,
        { ...options, enforceOnlineSafe: false },
      );
      retries += rDropStale.retries;
    }
    if (!staging || !staging.def.includes(expectedNeedle)) {
      const r1 = await runLockSafeDdl(
        db,
        `ALTER TABLE ${db.schema}.${table} ADD CONSTRAINT ${tmpName} CHECK (${spec.checkExpression}) NOT VALID`,
        { ...options, enforceOnlineSafe: true },
      );
      retries += r1.retries;
    }
    if (!staging || !staging.validated || !staging.def.includes(expectedNeedle)) {
      const r2 = await runLockSafeDdl(
        db,
        `ALTER TABLE ${db.schema}.${table} VALIDATE CONSTRAINT ${tmpName}`,
        { ...options, enforceOnlineSafe: true },
      );
      retries += r2.retries;
    }
    const opts = resolveOnlineMigrationOptions(options);
    let swapped = false;
    for (let attempt = 1; attempt <= opts.maxLockAttempts; attempt++) {
      try {
        await db.transaction(async client => {
          await db.query(`SET LOCAL lock_timeout = '${opts.lockTimeoutMs}ms'`, [], client);
          await db.query(`SET LOCAL statement_timeout = '${opts.statementTimeoutMs}ms'`, [], client);
          await db.query(`ALTER TABLE ${db.schema}.${table} DROP CONSTRAINT IF EXISTS ${constraint}`, [], client);
          await db.query(`ALTER TABLE ${db.schema}.${table} RENAME CONSTRAINT ${tmpName} TO ${constraint}`, [], client);
        });
        swapped = true;
        break;
      } catch (error) {
        if ((error as { code?: string })?.code === '55P03' && attempt < opts.maxLockAttempts) {
          retries++;
          await new Promise(resolve => setTimeout(resolve, opts.retryDelayMs * attempt));
          continue;
        }
        if ((error as { code?: string })?.code === '55P03') {
          throw new Conflict(
            `Online constraint swap could not acquire lock on ${table} within ${opts.lockTimeoutMs}ms after ${opts.maxLockAttempts} attempts`,
          );
        }
        throw error;
      }
    }
    if (!swapped) throw new Conflict(`Failed to swap constraint ${constraint} on ${table}`);
    return { updated: true, retries };
  }

  if (!existing) {
    const r1 = await runLockSafeDdl(
      db,
      `ALTER TABLE ${db.schema}.${table} ADD CONSTRAINT ${constraint} CHECK (${spec.checkExpression}) NOT VALID`,
      { ...options, enforceOnlineSafe: true },
    );
    retries += r1.retries;
  }
  const r2 = await runLockSafeDdl(
    db,
    `ALTER TABLE ${db.schema}.${table} VALIDATE CONSTRAINT ${constraint}`,
    { ...options, enforceOnlineSafe: true },
  );
  retries += r2.retries;
  return { updated: true, retries };
}

export interface SchemaMigrationStep {
  id: string;
  phase: MigrationPhase;
  description: string;
  onlineSafe: boolean;
  apply: (db: Database, options: ResolvedOnlineMigrationOptions) => Promise<void>;
}

export interface AppliedSchemaMigration {
  id: string;
  phase: MigrationPhase;
  description: string;
  appliedAt: string;
}

/**
 * Additive expand-only migration persisting `actor_owner` on async execution tables so
 * organization-scoped action effects, object rules, and workflow runs reconstruct their
 * verified member actor identity cleanly.
 */
export const ASYNC_ACTOR_OWNER_MIGRATION: SchemaMigrationStep = {
  id: 'async-runtime-actor-owner',
  phase: 'expand',
  description: 'Add nullable actor_owner column to action_effects, object_rules, and workflow_runs',
  onlineSafe: true,
  async apply(db, options) {
    await ensureColumnOnline(db, { table: 'action_effects', column: 'actor_owner', definition: 'text' }, options);
    await ensureColumnOnline(db, { table: 'object_rules', column: 'actor_owner', definition: 'text' }, options);
    await ensureColumnOnline(db, { table: 'workflow_runs', column: 'actor_owner', definition: 'text' }, options);
  },
};

export async function initializeSchemaMigrations(db: Database, client?: Sql): Promise<void> {
  const s = db.schema;
  const exists = (await db.query<{ reg: string | null }>(`SELECT to_regclass($1) AS reg`, [`${s}.schema_migrations`], client)).rows[0]?.reg;
  if (exists) return;
  await db.query(
    `CREATE TABLE IF NOT EXISTS ${s}.schema_migrations (
       id text PRIMARY KEY,
       phase text NOT NULL CHECK (phase IN ('expand', 'contract')),
       description text NOT NULL,
       applied_at timestamptz NOT NULL DEFAULT now()
     )`,
    [],
    client,
  );
}

export async function listAppliedSchemaMigrations(db: Database, client?: Sql): Promise<AppliedSchemaMigration[]> {
  const exists = (await db.query<{ reg: string | null }>(`SELECT to_regclass($1) AS reg`, [`${db.schema}.schema_migrations`], client)).rows[0]?.reg;
  if (!exists) return [];
  const res = await db.query<{ id: string; phase: MigrationPhase; description: string; applied_at: Date }>(
    `SELECT id, phase, description, applied_at FROM ${db.schema}.schema_migrations ORDER BY applied_at ASC, id ASC`,
    [],
    client,
  );
  return res.rows.map(r => ({
    id: r.id,
    phase: r.phase,
    description: r.description,
    appliedAt: new Date(r.applied_at).toISOString(),
  }));
}

export async function recordSchemaMigration(
  db: Database,
  step: Pick<SchemaMigrationStep, 'id' | 'phase' | 'description'>,
  client?: Sql,
): Promise<void> {
  await initializeSchemaMigrations(db, client);
  await db.query(
    `INSERT INTO ${db.schema}.schema_migrations (id, phase, description)
     VALUES ($1, $2, $3)
     ON CONFLICT (id) DO NOTHING`,
    [step.id, step.phase, step.description],
    client,
  );
}

export interface OnlineMigrationResult {
  mode: MigrationMode;
  applied: string[];
  skipped: string[];
  lockRetries: number;
}

/**
 * Runs a declarative ordered list of schema migrations, enforcing fail-closed expand-only safety
 * whenever `mode === 'online'`.
 */
export async function applySchemaMigrations(
  db: Database,
  steps: readonly SchemaMigrationStep[],
  options: OnlineMigrationOptions & { mode?: MigrationMode } = {},
): Promise<OnlineMigrationResult> {
  const mode = options.mode ?? 'maintenance';
  const resolved = resolveOnlineMigrationOptions(options);
  await initializeSchemaMigrations(db);
  const alreadyApplied = new Set((await listAppliedSchemaMigrations(db)).map(m => m.id));

  // Pre-validate ALL pending steps before mutating anything so online mode fails closed atomically.
  const pending = steps.filter(step => !alreadyApplied.has(step.id));
  if (mode === 'online') {
    const blocking = pending.filter(step => step.phase !== 'expand' || !step.onlineSafe);
    if (blocking.length > 0) {
      throw new Conflict(
        `Pending schema migrations require maintenance mode: ${blocking.map(s => `${s.id} (${s.phase})`).join(', ')}`,
      );
    }
  }

  const applied: string[] = [];
  const skipped = steps.filter(step => alreadyApplied.has(step.id)).map(s => s.id);
  for (const step of pending) {
    await step.apply(db, resolved);
    await recordSchemaMigration(db, step);
    applied.push(step.id);
  }
  return { mode, applied, skipped, lockRetries: 0 };
}

export interface MigrationAssessment {
  mode: MigrationMode;
  reversible: boolean;
  inPlaceProjection: boolean;
  reasons: string[];
}

/**
 * Automatically determines whether a release upgrade can safely roll out in Apollo `online` mode
 * or must be gated behind a `maintenance` window. Fails closed to `maintenance` whenever any
 * breaking Ontology change, projection transform, or non-expand DDL migration is present.
 */
export function assessReleaseMigrationMode(input: {
  baseline?: PublishedOntology | Ontology;
  candidate: Ontology;
  pendingMigrations?: readonly Pick<SchemaMigrationStep, 'id' | 'phase' | 'onlineSafe'>[];
  transform?: ProjectionTransform;
  forceStage?: boolean;
}): MigrationAssessment {
  const reasons: string[] = [];
  let inPlaceProjection = true;
  if (!input.baseline) {
    inPlaceProjection = false;
    reasons.push('No baseline ontology provided for compatibility verification');
  } else {
    const baselineLike = input.baseline as PublishedOntology;
    inPlaceProjection = canReuseProjectionInPlace(baselineLike, input.candidate, input.transform, input.forceStage);
    if (!inPlaceProjection) {
      reasons.push('Ontology evolution requires staging a new projection (non-additive schema or machinery contract change)');
    }
  }
  for (const step of input.pendingMigrations ?? []) {
    if (step.phase !== 'expand' || !step.onlineSafe) {
      reasons.push(`Schema migration "${step.id}" (${step.phase}) is not online-safe`);
    }
  }
  const online = reasons.length === 0;
  return {
    mode: online ? 'online' : 'maintenance',
    reversible: online,
    inPlaceProjection,
    reasons,
  };
}
