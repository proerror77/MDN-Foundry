import { createHash, createHmac, randomBytes, randomUUID, timingSafeEqual } from 'node:crypto';
import type { Database } from './database.js';

export const WORKBENCH_CSRF_HEADER = 'x-foundry-csrf';
export const DEFAULT_WORKBENCH_SESSION_IDLE_TTL_SECONDS = 8 * 3600; // 8 hours
export const DEFAULT_WORKBENCH_SESSION_MAX_TTL_SECONDS = 7 * 24 * 3600; // 7 days
const DEFAULT_TOUCH_INTERVAL_MS = 60_000;
const CSRF_HMAC_DOMAIN = 'foundry-workbench-csrf-v1';

export type WorkbenchAuthMethod = 'tailscale' | 'passkey' | 'oidc_pkce' | 'device_oauth' | 'token';

export interface WorkbenchSessionRecord {
  id: string;
  owner: string;
  subject?: string;
  displayName?: string;
  email?: string;
  authMethod: WorkbenchAuthMethod;
  providerId: string;
  clientId?: string;
  scopes: readonly string[];
  createdAt: Date;
  lastSeenAt: Date;
  idleExpiresAt: Date;
  absoluteExpiresAt: Date;
  revokedAt: Date | null;
  revokeReason: string | null;
  userAgent?: string;
  ipAddress?: string;
}

export interface WorkbenchSessionPublicInfo {
  id: string;
  owner: string;
  subject?: string;
  displayName?: string;
  email?: string;
  authMethod: WorkbenchAuthMethod;
  providerId: string;
  clientId?: string;
  scopes: readonly string[];
  createdAt: string;
  lastSeenAt: string;
  idleExpiresAt: string;
  absoluteExpiresAt: string;
  userAgent?: string;
  ipAddress?: string;
  current?: boolean;
}

export interface CreateWorkbenchSessionInput {
  owner: string;
  subject?: string;
  displayName?: string;
  email?: string;
  authMethod: WorkbenchAuthMethod;
  providerId: string;
  clientId?: string;
  scopes: readonly string[];
  userAgent?: string;
  ipAddress?: string;
  /** Optional upper bound (e.g. JWT `exp`) so token-exchanged sessions never outlive the source credential. */
  maxExpiresAt?: Date;
}

export interface CreatedWorkbenchSession {
  sessionToken: string;
  csrfToken: string;
  session: WorkbenchSessionRecord;
}

export interface VerifiedWorkbenchSession {
  session: WorkbenchSessionRecord;
  csrfToken: string;
  touched: boolean;
}

export interface WorkbenchSessionOptions {
  idleTtlSeconds?: number;
  maxTtlSeconds?: number;
  touchIntervalMs?: number;
  now?: () => Date;
}

export interface WorkbenchSessionStore {
  readonly idleTtlSeconds: number;
  readonly maxTtlSeconds: number;
  create(input: CreateWorkbenchSessionInput): Promise<CreatedWorkbenchSession>;
  verify(sessionToken: string, options?: { touch?: boolean }): Promise<VerifiedWorkbenchSession | undefined>;
  revokeByToken(sessionToken: string, reason?: string): Promise<boolean>;
  revokeById(sessionId: string, owner: string, reason?: string): Promise<boolean>;
  revokeOthersForOwner(currentSessionId: string, owner: string, reason?: string): Promise<number>;
  revokeAllForOwner(owner: string, reason?: string): Promise<number>;
  listActiveForOwner(owner: string, currentSessionId?: string): Promise<WorkbenchSessionPublicInfo[]>;
  pruneExpired(retentionDays?: number): Promise<number>;
}

export function workbenchSessionCookieName(isHttps: boolean): string {
  return isHttps ? '__Host-foundry_wb' : 'foundry_wb';
}

export function hashWorkbenchSessionToken(sessionToken: string): string {
  return createHash('sha256').update(sessionToken, 'utf8').digest('hex');
}

export function deriveWorkbenchCsrfToken(sessionToken: string): string {
  return createHmac('sha256', sessionToken).update(CSRF_HMAC_DOMAIN).digest('base64url');
}

export function verifyWorkbenchCsrfToken(sessionToken: string, candidate: string | undefined): boolean {
  if (!sessionToken || !candidate || candidate.length > 256) return false;
  const expected = Buffer.from(deriveWorkbenchCsrfToken(sessionToken), 'utf8');
  const actual = Buffer.from(candidate.trim(), 'utf8');
  if (actual.length !== expected.length) return false;
  return timingSafeEqual(expected, actual);
}

export function parseCookieHeader(cookieHeader: string | undefined, name: string): string | undefined {
  if (!cookieHeader) return undefined;
  const prefix = name + '=';
  for (const part of cookieHeader.split(';')) {
    const trimmed = part.trim();
    if (trimmed.startsWith(prefix)) {
      const value = trimmed.slice(prefix.length).trim();
      if (value) return value;
    }
  }
  return undefined;
}

export function toPublicWorkbenchSession(
  record: WorkbenchSessionRecord,
  currentSessionId?: string,
): WorkbenchSessionPublicInfo {
  return {
    id: record.id,
    owner: record.owner,
    ...(record.subject ? { subject: record.subject } : {}),
    ...(record.displayName ? { displayName: record.displayName } : {}),
    ...(record.email ? { email: record.email } : {}),
    authMethod: record.authMethod,
    providerId: record.providerId,
    ...(record.clientId ? { clientId: record.clientId } : {}),
    scopes: [...record.scopes],
    createdAt: record.createdAt.toISOString(),
    lastSeenAt: record.lastSeenAt.toISOString(),
    idleExpiresAt: record.idleExpiresAt.toISOString(),
    absoluteExpiresAt: record.absoluteExpiresAt.toISOString(),
    ...(record.userAgent ? { userAgent: record.userAgent } : {}),
    ...(record.ipAddress ? { ipAddress: record.ipAddress } : {}),
    ...(currentSessionId !== undefined ? { current: record.id === currentSessionId } : {}),
  };
}

function sanitizeOptionalText(value: string | undefined, maxLen: number): string | null {
  if (!value) return null;
  const cleaned = value.replace(/[\r\n\0]+/g, ' ').trim();
  if (!cleaned) return null;
  return cleaned.length > maxLen ? cleaned.slice(0, maxLen) : cleaned;
}

function normalizeScopes(scopes: readonly string[]): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const raw of scopes) {
    const item = raw.trim();
    if (item && !seen.has(item)) {
      seen.add(item);
      out.push(item);
    }
  }
  return out;
}

function computeSessionExpiries(
  now: Date,
  idleTtlSeconds: number,
  maxTtlSeconds: number,
  maxExpiresAt?: Date,
): { idleExpiresAt: Date; absoluteExpiresAt: Date } {
  const maxAbsMs = now.getTime() + maxTtlSeconds * 1000;
  const cappedAbsMs = maxExpiresAt ? Math.min(maxAbsMs, maxExpiresAt.getTime()) : maxAbsMs;
  if (cappedAbsMs <= now.getTime()) {
    throw new Error('Session credential has already expired');
  }
  const idleMs = Math.min(now.getTime() + idleTtlSeconds * 1000, cappedAbsMs);
  return {
    idleExpiresAt: new Date(idleMs),
    absoluteExpiresAt: new Date(cappedAbsMs),
  };
}

export const WORKBENCH_SESSION_INDEXES = [
  { name: 'workbench_sessions_owner_active', table: 'workbench_sessions', definition: '(owner, last_seen_at DESC) WHERE revoked_at IS NULL' },
  { name: 'workbench_sessions_expiry', table: 'workbench_sessions', definition: '(absolute_expires_at)' },
];

export function workbenchSessionTableDdl(s: string): string {
  return `
    CREATE TABLE IF NOT EXISTS ${s}.workbench_sessions (
      session_id uuid PRIMARY KEY,
      token_hash text NOT NULL UNIQUE,
      owner text NOT NULL,
      subject text,
      display_name text,
      email text,
      auth_method text NOT NULL,
      provider_id text NOT NULL,
      client_id text,
      scopes jsonb NOT NULL DEFAULT '[]'::jsonb,
      created_at timestamptz NOT NULL DEFAULT now(),
      last_seen_at timestamptz NOT NULL DEFAULT now(),
      idle_expires_at timestamptz NOT NULL,
      absolute_expires_at timestamptz NOT NULL,
      revoked_at timestamptz,
      revoke_reason text,
      user_agent text,
      ip_address text
    );
  `;
}

export async function initializeWorkbenchSessions(db: Database): Promise<void> {
  const indexes = WORKBENCH_SESSION_INDEXES.map(index =>
    `CREATE INDEX IF NOT EXISTS ${index.name} ON ${db.schema}.${index.table} ${index.definition};`);
  await db.query([workbenchSessionTableDdl(db.schema), ...indexes].join('\n'));
}

interface WorkbenchSessionRow {
  session_id: string;
  owner: string;
  subject: string | null;
  display_name: string | null;
  email: string | null;
  auth_method: WorkbenchAuthMethod;
  provider_id: string;
  client_id: string | null;
  scopes: string[] | string;
  created_at: Date;
  last_seen_at: Date;
  idle_expires_at: Date;
  absolute_expires_at: Date;
  revoked_at: Date | null;
  revoke_reason: string | null;
  user_agent: string | null;
  ip_address: string | null;
}

function rowToRecord(row: WorkbenchSessionRow): WorkbenchSessionRecord {
  const parsedScopes = Array.isArray(row.scopes)
    ? row.scopes.filter((item): item is string => typeof item === 'string')
    : [];
  return {
    id: row.session_id,
    owner: row.owner,
    ...(row.subject ? { subject: row.subject } : {}),
    ...(row.display_name ? { displayName: row.display_name } : {}),
    ...(row.email ? { email: row.email } : {}),
    authMethod: row.auth_method,
    providerId: row.provider_id,
    ...(row.client_id ? { clientId: row.client_id } : {}),
    scopes: parsedScopes,
    createdAt: new Date(row.created_at),
    lastSeenAt: new Date(row.last_seen_at),
    idleExpiresAt: new Date(row.idle_expires_at),
    absoluteExpiresAt: new Date(row.absolute_expires_at),
    revokedAt: row.revoked_at ? new Date(row.revoked_at) : null,
    revokeReason: row.revoke_reason,
    ...(row.user_agent ? { userAgent: row.user_agent } : {}),
    ...(row.ip_address ? { ipAddress: row.ip_address } : {}),
  };
}

const SESSION_COLUMNS = `session_id, owner, subject, display_name, email, auth_method, provider_id,
  client_id, scopes, created_at, last_seen_at, idle_expires_at, absolute_expires_at,
  revoked_at, revoke_reason, user_agent, ip_address`;

function resolveSessionTtls(options: WorkbenchSessionOptions): { idleTtlSeconds: number; maxTtlSeconds: number } {
  const maxTtlSeconds = Math.max(60, Math.min(2_592_000, options.maxTtlSeconds ?? DEFAULT_WORKBENCH_SESSION_MAX_TTL_SECONDS));
  const requestedIdle = Math.max(60, Math.min(604_800, options.idleTtlSeconds ?? DEFAULT_WORKBENCH_SESSION_IDLE_TTL_SECONDS));
  return {
    idleTtlSeconds: Math.min(requestedIdle, maxTtlSeconds),
    maxTtlSeconds,
  };
}

export class PgWorkbenchSessions implements WorkbenchSessionStore {
  readonly idleTtlSeconds: number;
  readonly maxTtlSeconds: number;
  private readonly touchIntervalMs: number;
  private readonly nowFn: () => Date;

  constructor(private readonly db: Database, options: WorkbenchSessionOptions = {}) {
    const ttls = resolveSessionTtls(options);
    this.idleTtlSeconds = ttls.idleTtlSeconds;
    this.maxTtlSeconds = ttls.maxTtlSeconds;
    this.touchIntervalMs = Math.max(1_000, options.touchIntervalMs ?? DEFAULT_TOUCH_INTERVAL_MS);
    this.nowFn = options.now ?? (() => new Date());
  }

  async create(input: CreateWorkbenchSessionInput): Promise<CreatedWorkbenchSession> {
    const now = this.nowFn();
    const { idleExpiresAt, absoluteExpiresAt } = computeSessionExpiries(
      now,
      this.idleTtlSeconds,
      this.maxTtlSeconds,
      input.maxExpiresAt,
    );
    const id = randomUUID();
    const sessionToken = randomBytes(32).toString('base64url');
    const tokenHash = hashWorkbenchSessionToken(sessionToken);
    const scopes = normalizeScopes(input.scopes);
    const row = (
      await this.db.query<WorkbenchSessionRow>(
        `INSERT INTO ${this.db.schema}.workbench_sessions(
           session_id, token_hash, owner, subject, display_name, email,
           auth_method, provider_id, client_id, scopes,
           created_at, last_seen_at, idle_expires_at, absolute_expires_at,
           user_agent, ip_address
         )
         VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb,$11,$11,$12,$13,$14,$15)
         RETURNING ${SESSION_COLUMNS}`,
        [
          id,
          tokenHash,
          input.owner,
          sanitizeOptionalText(input.subject, 200),
          sanitizeOptionalText(input.displayName, 200),
          sanitizeOptionalText(input.email, 320),
          input.authMethod,
          sanitizeOptionalText(input.providerId, 64) ?? input.authMethod,
          sanitizeOptionalText(input.clientId, 200),
          JSON.stringify(scopes),
          now,
          idleExpiresAt,
          absoluteExpiresAt,
          sanitizeOptionalText(input.userAgent, 300),
          sanitizeOptionalText(input.ipAddress, 128),
        ],
      )
    ).rows[0]!;
    return {
      sessionToken,
      csrfToken: deriveWorkbenchCsrfToken(sessionToken),
      session: rowToRecord(row),
    };
  }

  async verify(sessionToken: string, options: { touch?: boolean } = {}): Promise<VerifiedWorkbenchSession | undefined> {
    if (!sessionToken || sessionToken.length < 32 || sessionToken.length > 256) return undefined;
    const tokenHash = hashWorkbenchSessionToken(sessionToken);
    const now = this.nowFn();
    const row = (
      await this.db.query<WorkbenchSessionRow>(
        `SELECT ${SESSION_COLUMNS}
           FROM ${this.db.schema}.workbench_sessions
          WHERE token_hash = $1
            AND revoked_at IS NULL
            AND idle_expires_at > $2
            AND absolute_expires_at > $2`,
        [tokenHash, now],
      )
    ).rows[0];
    if (!row) return undefined;
    let session = rowToRecord(row);
    let touched = false;
    if (options.touch !== false && now.getTime() - session.lastSeenAt.getTime() >= this.touchIntervalMs) {
      const nextIdle = new Date(Math.min(now.getTime() + this.idleTtlSeconds * 1000, session.absoluteExpiresAt.getTime()));
      const updated = (
        await this.db.query<WorkbenchSessionRow>(
          `UPDATE ${this.db.schema}.workbench_sessions
              SET last_seen_at = $2,
                  idle_expires_at = LEAST(absolute_expires_at, $3)
            WHERE token_hash = $1
              AND revoked_at IS NULL
              AND idle_expires_at > $2
              AND absolute_expires_at > $2
          RETURNING ${SESSION_COLUMNS}`,
          [tokenHash, now, nextIdle],
        )
      ).rows[0];
      if (!updated) return undefined;
      session = rowToRecord(updated);
      touched = true;
    }
    return {
      session,
      csrfToken: deriveWorkbenchCsrfToken(sessionToken),
      touched,
    };
  }

  async revokeByToken(sessionToken: string, reason = 'user_logout'): Promise<boolean> {
    if (!sessionToken) return false;
    const tokenHash = hashWorkbenchSessionToken(sessionToken);
    const result = await this.db.query(
      `UPDATE ${this.db.schema}.workbench_sessions
          SET revoked_at = COALESCE(revoked_at, $2),
              revoke_reason = COALESCE(revoke_reason, $3)
        WHERE token_hash = $1 AND revoked_at IS NULL`,
      [tokenHash, this.nowFn(), sanitizeOptionalText(reason, 120) ?? 'revoked'],
    );
    return Boolean(result.rowCount);
  }

  async revokeById(sessionId: string, owner: string, reason = 'user_revoked'): Promise<boolean> {
    const result = await this.db.query(
      `UPDATE ${this.db.schema}.workbench_sessions
          SET revoked_at = COALESCE(revoked_at, $3),
              revoke_reason = COALESCE(revoke_reason, $4)
        WHERE session_id = $1 AND owner = $2 AND revoked_at IS NULL`,
      [sessionId, owner, this.nowFn(), sanitizeOptionalText(reason, 120) ?? 'revoked'],
    );
    return Boolean(result.rowCount);
  }

  async revokeOthersForOwner(currentSessionId: string, owner: string, reason = 'revoke_others'): Promise<number> {
    const result = await this.db.query(
      `UPDATE ${this.db.schema}.workbench_sessions
          SET revoked_at = $3,
              revoke_reason = $4
        WHERE owner = $1 AND session_id <> $2 AND revoked_at IS NULL`,
      [owner, currentSessionId, this.nowFn(), sanitizeOptionalText(reason, 120) ?? 'revoke_others'],
    );
    return result.rowCount ?? 0;
  }

  async revokeAllForOwner(owner: string, reason = 'revoke_all'): Promise<number> {
    const result = await this.db.query(
      `UPDATE ${this.db.schema}.workbench_sessions
          SET revoked_at = $2,
              revoke_reason = $3
        WHERE owner = $1 AND revoked_at IS NULL`,
      [owner, this.nowFn(), sanitizeOptionalText(reason, 120) ?? 'revoke_all'],
    );
    return result.rowCount ?? 0;
  }

  async listActiveForOwner(owner: string, currentSessionId?: string): Promise<WorkbenchSessionPublicInfo[]> {
    const now = this.nowFn();
    const rows = (
      await this.db.query<WorkbenchSessionRow>(
        `SELECT ${SESSION_COLUMNS}
           FROM ${this.db.schema}.workbench_sessions
          WHERE owner = $1
            AND revoked_at IS NULL
            AND idle_expires_at > $2
            AND absolute_expires_at > $2
          ORDER BY last_seen_at DESC, created_at DESC
          LIMIT 50`,
        [owner, now],
      )
    ).rows;
    return rows.map((row) => toPublicWorkbenchSession(rowToRecord(row), currentSessionId));
  }

  async pruneExpired(retentionDays = 30): Promise<number> {
    const cutoff = new Date(this.nowFn().getTime() - Math.max(1, retentionDays) * 86_400_000);
    const result = await this.db.query(
      `DELETE FROM ${this.db.schema}.workbench_sessions
        WHERE absolute_expires_at < $1
           OR (revoked_at IS NOT NULL AND revoked_at < $1)`,
      [cutoff],
    );
    return result.rowCount ?? 0;
  }
}

export class InMemoryWorkbenchSessions implements WorkbenchSessionStore {
  readonly idleTtlSeconds: number;
  readonly maxTtlSeconds: number;
  private readonly touchIntervalMs: number;
  private readonly nowFn: () => Date;
  private readonly byHash = new Map<string, WorkbenchSessionRecord>();

  constructor(options: WorkbenchSessionOptions = {}) {
    const ttls = resolveSessionTtls(options);
    this.idleTtlSeconds = ttls.idleTtlSeconds;
    this.maxTtlSeconds = ttls.maxTtlSeconds;
    this.touchIntervalMs = Math.max(1_000, options.touchIntervalMs ?? DEFAULT_TOUCH_INTERVAL_MS);
    this.nowFn = options.now ?? (() => new Date());
  }

  async create(input: CreateWorkbenchSessionInput): Promise<CreatedWorkbenchSession> {
    const now = this.nowFn();
    const { idleExpiresAt, absoluteExpiresAt } = computeSessionExpiries(
      now,
      this.idleTtlSeconds,
      this.maxTtlSeconds,
      input.maxExpiresAt,
    );
    const sessionToken = randomBytes(32).toString('base64url');
    const tokenHash = hashWorkbenchSessionToken(sessionToken);
    const record: WorkbenchSessionRecord = {
      id: randomUUID(),
      owner: input.owner,
      ...(input.subject ? { subject: sanitizeOptionalText(input.subject, 200) ?? undefined } : {}),
      ...(input.displayName ? { displayName: sanitizeOptionalText(input.displayName, 200) ?? undefined } : {}),
      ...(input.email ? { email: sanitizeOptionalText(input.email, 320) ?? undefined } : {}),
      authMethod: input.authMethod,
      providerId: sanitizeOptionalText(input.providerId, 64) ?? input.authMethod,
      ...(input.clientId ? { clientId: sanitizeOptionalText(input.clientId, 200) ?? undefined } : {}),
      scopes: normalizeScopes(input.scopes),
      createdAt: now,
      lastSeenAt: now,
      idleExpiresAt,
      absoluteExpiresAt,
      revokedAt: null,
      revokeReason: null,
      ...(input.userAgent ? { userAgent: sanitizeOptionalText(input.userAgent, 300) ?? undefined } : {}),
      ...(input.ipAddress ? { ipAddress: sanitizeOptionalText(input.ipAddress, 128) ?? undefined } : {}),
    };
    this.byHash.set(tokenHash, record);
    return {
      sessionToken,
      csrfToken: deriveWorkbenchCsrfToken(sessionToken),
      session: { ...record, scopes: [...record.scopes] },
    };
  }

  async verify(sessionToken: string, options: { touch?: boolean } = {}): Promise<VerifiedWorkbenchSession | undefined> {
    if (!sessionToken || sessionToken.length < 32 || sessionToken.length > 256) return undefined;
    const tokenHash = hashWorkbenchSessionToken(sessionToken);
    const record = this.byHash.get(tokenHash);
    const now = this.nowFn();
    if (!record || record.revokedAt || record.idleExpiresAt <= now || record.absoluteExpiresAt <= now) {
      return undefined;
    }
    let touched = false;
    if (options.touch !== false && now.getTime() - record.lastSeenAt.getTime() >= this.touchIntervalMs) {
      record.lastSeenAt = now;
      record.idleExpiresAt = new Date(Math.min(now.getTime() + this.idleTtlSeconds * 1000, record.absoluteExpiresAt.getTime()));
      touched = true;
    }
    return {
      session: { ...record, scopes: [...record.scopes] },
      csrfToken: deriveWorkbenchCsrfToken(sessionToken),
      touched,
    };
  }

  async revokeByToken(sessionToken: string, reason = 'user_logout'): Promise<boolean> {
    const record = this.byHash.get(hashWorkbenchSessionToken(sessionToken));
    if (!record || record.revokedAt) return false;
    record.revokedAt = this.nowFn();
    record.revokeReason = reason;
    return true;
  }

  async revokeById(sessionId: string, owner: string, reason = 'user_revoked'): Promise<boolean> {
    for (const record of this.byHash.values()) {
      if (record.id === sessionId && record.owner === owner && !record.revokedAt) {
        record.revokedAt = this.nowFn();
        record.revokeReason = reason;
        return true;
      }
    }
    return false;
  }

  async revokeOthersForOwner(currentSessionId: string, owner: string, reason = 'revoke_others'): Promise<number> {
    let count = 0;
    const now = this.nowFn();
    for (const record of this.byHash.values()) {
      if (record.owner === owner && record.id !== currentSessionId && !record.revokedAt) {
        record.revokedAt = now;
        record.revokeReason = reason;
        count++;
      }
    }
    return count;
  }

  async revokeAllForOwner(owner: string, reason = 'revoke_all'): Promise<number> {
    let count = 0;
    const now = this.nowFn();
    for (const record of this.byHash.values()) {
      if (record.owner === owner && !record.revokedAt) {
        record.revokedAt = now;
        record.revokeReason = reason;
        count++;
      }
    }
    return count;
  }

  async listActiveForOwner(owner: string, currentSessionId?: string): Promise<WorkbenchSessionPublicInfo[]> {
    const now = this.nowFn();
    return [...this.byHash.values()]
      .filter((record) => record.owner === owner && !record.revokedAt && record.idleExpiresAt > now && record.absoluteExpiresAt > now)
      .sort((a, b) => b.lastSeenAt.getTime() - a.lastSeenAt.getTime() || b.createdAt.getTime() - a.createdAt.getTime())
      .slice(0, 50)
      .map((record) => toPublicWorkbenchSession(record, currentSessionId));
  }

  async pruneExpired(retentionDays = 30): Promise<number> {
    const cutoff = new Date(this.nowFn().getTime() - Math.max(1, retentionDays) * 86_400_000);
    let removed = 0;
    for (const [hash, record] of this.byHash) {
      if (record.absoluteExpiresAt < cutoff || (record.revokedAt && record.revokedAt < cutoff)) {
        this.byHash.delete(hash);
        removed++;
      }
    }
    return removed;
  }
}
