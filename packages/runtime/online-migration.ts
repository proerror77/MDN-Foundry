import { createHash } from 'node:crypto';
import { Conflict, InvalidInput } from '../core/identity.js';
import type { Ontology } from '../ontology/model.js';
import type { Database, Sql } from './database.js';
import { canReuseProjectionInPlace, type ProjectionTransform } from './metadata.js';
import type { PublishedOntology } from './published-ontology.js';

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
const MAX_PG_IDENT_LENGTH = 63;
function assertPgIdent(name: string, label: string): string {
  if (!PG_IDENT.test(name)) throw new InvalidInput(`Invalid PostgreSQL ${label}: ${name}`);
  return name;
}

/**
 * Derives a deterministic, collision-resistant PostgreSQL staging identifier guaranteed to fit
 * within PostgreSQL's 63-byte NAMEDATALEN limit without silent truncation.
 */
export function pgStagingIdentifier(base: string, suffix = '_next'): string {
  const normalizedBase = assertPgIdent(base, 'identifier').toLowerCase();
  if (!/^[a-z0-9_]+$/i.test(suffix) || suffix.length >= MAX_PG_IDENT_LENGTH - 14) {
    throw new InvalidInput(`Invalid PostgreSQL staging suffix: ${suffix}`);
  }
  const normalizedSuffix = suffix.toLowerCase();
  const direct = `${normalizedBase}${normalizedSuffix}`;
  if (direct.length <= MAX_PG_IDENT_LENGTH) {
    return direct;
  }
  let salt = 0;
  for (;;) {
    const payload = salt === 0 ? `${normalizedBase}\0${normalizedSuffix}` : `${normalizedBase}\0${normalizedSuffix}\0${salt}`;
    const hash = createHash('sha256').update(payload).digest('hex').slice(0, 12);
    const maxPrefixLen = MAX_PG_IDENT_LENGTH - normalizedSuffix.length - hash.length - 1;
    const candidate = `${normalizedBase.slice(0, maxPrefixLen)}_${hash}${normalizedSuffix}`;
    if (candidate !== normalizedBase) {
      return candidate;
    }
    salt++;
  }
}

function rawSchemaName(db: Database): string {
  return db.schema.replace(/^"|"$/g, '').replaceAll('""', '"');
}

const MAX_LEX_DEPTH = 8;
const INLINE_CODE_STRING_PREFIX_RE = /\bAS\s*$/i;

function isPgIdentStart(ch: string): boolean {
  const code = ch.charCodeAt(0);
  return (code >= 65 && code <= 90)
    || (code >= 97 && code <= 122)
    || code === 95
    || code >= 0x80;
}

function isPgIdentCont(ch: string): boolean {
  const code = ch.charCodeAt(0);
  return isPgIdentStart(ch)
    || (code >= 48 && code <= 57)
    || code === 36;
}

function isSqlSpace(ch: string): boolean {
  return ch === ' ' || ch === '\t' || ch === '\n' || ch === '\r' || ch === '\f' || ch === '\v';
}

function emitUnicodeCodePoint(cp: number): string {
  if (cp >= 0xd800 && cp <= 0xdfff) return String.fromCharCode(cp);
  if (cp >= 0 && cp <= 0x10ffff) return String.fromCodePoint(cp);
  return ' ';
}

function matchDollarTag(sql: string, start: number): string | null {
  if (sql[start] !== '$') return null;
  const n = sql.length;
  let j = start + 1;
  if (j < n && sql[j] === '$') return '$$';
  if (j >= n || !isPgIdentStart(sql[j]!)) return null;
  j++;
  while (j < n && isPgIdentCont(sql[j]!) && sql[j] !== '$') j++;
  return j < n && sql[j] === '$' ? sql.slice(start, j + 1) : null;
}

function scanDoubleQuotedIdent(
  sql: string,
  openQuoteIdx: number,
): { closed: true; end: number } | { closed: false } {
  const n = sql.length;
  let i = openQuoteIdx + 1;
  while (i < n) {
    if (sql[i] === '"') {
      if (sql[i + 1] === '"') {
        i += 2;
        continue;
      }
      return { closed: true, end: i + 1 };
    }
    i++;
  }
  return { closed: false };
}

function scanSingleQuotedString(
  sql: string,
  openQuoteIdx: number,
  isEscape: boolean,
): { closed: true; end: number; content: string } | { closed: false } {
  const n = sql.length;
  let i = openQuoteIdx + 1;
  let content = '';
  while (i < n) {
    const ch = sql[i]!;
    if (isEscape && ch === '\\') {
      if (i + 1 >= n) return { closed: false };
      const next = sql[i + 1]!;
      if (next === 'n') { content += '\n'; i += 2; continue; }
      if (next === 'r') { content += '\r'; i += 2; continue; }
      if (next === 't') { content += '\t'; i += 2; continue; }
      if (next === 'f') { content += '\f'; i += 2; continue; }
      if (next === 'b') { content += '\b'; i += 2; continue; }
      if (next === 'x') {
        const hex = /^[0-9a-fA-F]{1,2}/.exec(sql.slice(i + 2))?.[0];
        if (hex) {
          content += String.fromCharCode(parseInt(hex, 16));
          i += 2 + hex.length;
          continue;
        }
      }
      if (next === 'u' && /^[0-9a-fA-F]{4}/.test(sql.slice(i + 2))) {
        content += emitUnicodeCodePoint(parseInt(sql.slice(i + 2, i + 6), 16));
        i += 6;
        continue;
      }
      if (next === 'U' && /^[0-9a-fA-F]{8}/.test(sql.slice(i + 2))) {
        content += emitUnicodeCodePoint(parseInt(sql.slice(i + 2, i + 10), 16));
        i += 10;
        continue;
      }
      if (next >= '0' && next <= '7') {
        const oct = /^[0-7]{1,3}/.exec(sql.slice(i + 1))?.[0]!;
        content += String.fromCharCode(parseInt(oct, 8) & 0xff);
        i += 1 + oct.length;
        continue;
      }
      content += next;
      i += 2;
      continue;
    }
    if (ch === "'") {
      if (sql[i + 1] === "'") {
        content += "'";
        i += 2;
        continue;
      }
      return { closed: true, end: i + 1, content };
    }
    content += ch;
    i++;
  }
  return { closed: false };
}

/**
 * Scans a PostgreSQL single-quoted literal including SQL-standard newline continuations
 * (`'part1' \n 'part2'` or `E'part1' \n 'part2'`).
 */
function scanContinuedSingleQuotedString(
  sql: string,
  openQuoteIdx: number,
  isEscape: boolean,
): { closed: true; end: number; content: string } | { closed: false } {
  const first = scanSingleQuotedString(sql, openQuoteIdx, isEscape);
  if (!first.closed) return first;
  let end = first.end;
  let content = first.content;
  const n = sql.length;
  while (end < n) {
    let j = end;
    let sawNewline = false;
    while (j < n) {
      const ch = sql[j]!;
      if (ch === '\n' || ch === '\r') {
        sawNewline = true;
        j++;
      } else if (ch === ' ' || ch === '\t' || ch === '\f' || ch === '\v') {
        j++;
      } else if (ch === '-' && sql[j + 1] === '-') {
        j += 2;
        while (j < n && sql[j] !== '\n' && sql[j] !== '\r') j++;
      } else {
        break;
      }
    }
    if (!sawNewline || sql[j] !== "'") break;
    const next = scanSingleQuotedString(sql, j, isEscape);
    if (!next.closed) break;
    content += next.content;
    end = next.end;
  }
  return { closed: true, end, content };
}

/**
 * Skips SQL whitespace and comments (`--` and nested `/* ... *\/`), returning the next index
 * (or the position of an unclosed block comment so callers fail closed).
 */
function skipSqlWhitespaceAndComments(sql: string, start: number): number {
  const n = sql.length;
  let i = start;
  while (i < n) {
    const ch = sql[i]!;
    if (isSqlSpace(ch)) {
      i++;
      continue;
    }
    if (ch === '-' && sql[i + 1] === '-') {
      i += 2;
      while (i < n && sql[i] !== '\n' && sql[i] !== '\r') i++;
      continue;
    }
    if (ch === '/' && sql[i + 1] === '*') {
      let depthCount = 1;
      let j = i + 2;
      while (j < n && depthCount > 0) {
        if (sql[j] === '/' && sql[j + 1] === '*') {
          depthCount++;
          j += 2;
        } else if (sql[j] === '*' && sql[j + 1] === '/') {
          depthCount--;
          j += 2;
        } else {
          j++;
        }
      }
      if (depthCount !== 0) break;
      i = j;
      continue;
    }
    break;
  }
  return i;
}

/**
 * Parses an optional PostgreSQL `UESCAPE <Sconst>` clause following `U&'...'` or `U&"..."`.
 * Only consumes the clause when a valid closed 1-character string literal follows `UESCAPE`.
 */
function scanOptionalUescape(sql: string, start: number): { escChar: string; end: number } {
  const n = sql.length;
  const kwStart = skipSqlWhitespaceAndComments(sql, start);
  if (kwStart + 7 > n || sql.slice(kwStart, kwStart + 7).toUpperCase() !== 'UESCAPE') {
    return { escChar: '\\', end: start };
  }
  if (kwStart + 7 < n && isPgIdentCont(sql[kwStart + 7]!)) {
    return { escChar: '\\', end: start };
  }
  const litStart = skipSqlWhitespaceAndComments(sql, kwStart + 7);
  if (litStart >= n) return { escChar: '\\', end: start };

  let scanned: { closed: true; end: number; content: string } | { closed: false } = { closed: false };
  const ch = sql[litStart]!;
  if (ch === "'") {
    scanned = scanContinuedSingleQuotedString(sql, litStart, false);
  } else if ((ch === 'E' || ch === 'e') && sql[litStart + 1] === "'") {
    scanned = scanContinuedSingleQuotedString(sql, litStart + 1, true);
  } else if ((ch === 'U' || ch === 'u') && sql[litStart + 1] === '&' && sql[litStart + 2] === "'") {
    const rawU = scanContinuedSingleQuotedString(sql, litStart + 2, false);
    if (rawU.closed) {
      scanned = { closed: true, end: rawU.end, content: decodeUnicodeEscapes(rawU.content, '\\') };
    }
  } else if (ch === '$') {
    const tag = matchDollarTag(sql, litStart);
    if (tag) {
      const closeIdx = sql.indexOf(tag, litStart + tag.length);
      if (closeIdx !== -1) {
        scanned = { closed: true, end: closeIdx + tag.length, content: sql.slice(litStart + tag.length, closeIdx) };
      }
    }
  }
  if (!scanned.closed || scanned.content.length !== 1) {
    return { escChar: '\\', end: start };
  }
  return { escChar: scanned.content, end: scanned.end };
}

/**
 * Decodes PostgreSQL SQL-standard Unicode escapes (`<esc><esc>`, `<esc>XXXX`, `<esc>+XXXXXX`)
 * inside a `U&'...'` / `u&'...'` literal using `escChar` (default `\`).
 */
function decodeUnicodeEscapes(raw: string, escChar: string): string {
  let out = '';
  let i = 0;
  const n = raw.length;
  while (i < n) {
    if (raw[i] !== escChar) {
      out += raw[i]!;
      i++;
      continue;
    }
    if (raw[i + 1] === escChar) {
      out += escChar;
      i += 2;
      continue;
    }
    if (raw[i + 1] === '+' && i + 8 <= n && /^[0-9a-fA-F]{6}$/.test(raw.slice(i + 2, i + 8))) {
      out += emitUnicodeCodePoint(parseInt(raw.slice(i + 2, i + 8), 16));
      i += 8;
      continue;
    }
    if (i + 5 <= n && /^[0-9a-fA-F]{4}$/.test(raw.slice(i + 1, i + 5))) {
      out += emitUnicodeCodePoint(parseInt(raw.slice(i + 1, i + 5), 16));
      i += 5;
      continue;
    }
    out += raw[i]!;
    i++;
  }
  return out;
}

/**
 * Single-pass PostgreSQL lexer for online DDL safety verification:
 * - Strips `--` line comments (terminated by `\n` or `\r`) and nested `/* ... *\/` block comments
 *   (failing closed on unclosed block comments).
 * - Handles standard `'...'`, C-style escape `E'...'` / `e'...'`, and SQL-standard Unicode escape
 *   `U&'...'` / `u&'...'` (with optional `UESCAPE` and newline continuations), failing closed on
 *   unclosed quotes or excessive lexical nesting (`depth >= MAX_LEX_DEPTH`).
 * - Replaces double-quoted identifiers (`"..."` and `U&"..."` / `u&"..."` with optional `UESCAPE`,
 *   supporting escaped `""`) with `"__ident__"` so identifiers containing `'`, `--`, `/*`, Unicode
 *   escapes, or forbidden keywords (e.g. role `"svc-truncate-*"`) neither desynchronize the lexer
 *   nor trigger false positives.
 * - Matches dollar-quoted boundaries (`$$...$$` and `$tag$...$tag$`) explicitly so contents inside
 *   dollar quotes can never desync outer SQL, while recursively stripping only comments and normalizing
 *   quoted identifiers inside dollar-quoted bodies, `DO ...;` statements (including all `DO LANGUAGE
 *   <Sconst>` forms), and `AS '...'` inline code bodies so unsafe DDL remains visible to safety checks.
 */
function stripSqlCommentsAndStrings(sql: string, mode: 'outer' | 'body' = 'outer', depth = 0): string {
  if (depth >= MAX_LEX_DEPTH) {
    throw new InvalidInput(`Online DDL exceeds maximum lexical nesting depth (${MAX_LEX_DEPTH})`);
  }
  let out = '';
  let i = 0;
  const n = sql.length;
  let atStatementStart = true;
  let inDoStatement = false;
  while (i < n) {
    const ch = sql[i]!;
    if (isSqlSpace(ch)) {
      out += ch;
      i++;
      continue;
    }
    if (ch === ';') {
      out += ch;
      atStatementStart = true;
      inDoStatement = false;
      i++;
      continue;
    }
    if (ch === '-' && sql[i + 1] === '-') {
      out += ' ';
      i += 2;
      while (i < n && sql[i] !== '\n' && sql[i] !== '\r') i++;
      continue;
    }
    if (ch === '/' && sql[i + 1] === '*') {
      let depthCount = 1;
      let j = i + 2;
      while (j < n && depthCount > 0) {
        if (sql[j] === '/' && sql[j + 1] === '*') {
          depthCount++;
          j += 2;
        } else if (sql[j] === '*' && sql[j + 1] === '/') {
          depthCount--;
          j += 2;
        } else {
          j++;
        }
      }
      if (depthCount === 0) {
        out += ' ';
        i = j;
      } else {
        // Unclosed block comment: fail closed by leaving remainder visible to DDL rules.
        out += '/*';
        atStatementStart = false;
        i += 2;
      }
      continue;
    }
    if (ch === '"') {
      atStatementStart = false;
      const scanned = scanDoubleQuotedIdent(sql, i);
      if (scanned.closed) {
        out += '"__ident__"';
        i = scanned.end;
      } else {
        // Unclosed quoted identifier: fail closed.
        out += '"';
        i++;
      }
      continue;
    }
    if ((ch === 'U' || ch === 'u') && sql[i + 1] === '&' && sql[i + 2] === '"') {
      atStatementStart = false;
      const scanned = scanDoubleQuotedIdent(sql, i + 2);
      if (scanned.closed) {
        const uesc = scanOptionalUescape(sql, scanned.end);
        out += '"__ident__"';
        i = uesc.end;
      } else {
        // Unclosed Unicode quoted identifier: fail closed.
        out += sql.slice(i, i + 3);
        i += 3;
      }
      continue;
    }
    if ((ch === 'U' || ch === 'u') && sql[i + 1] === '&' && sql[i + 2] === "'") {
      atStatementStart = false;
      const scanned = scanContinuedSingleQuotedString(sql, i + 2, false);
      if (!scanned.closed) {
        out += sql.slice(i, i + 3);
        i += 3;
        continue;
      }
      const uesc = scanOptionalUescape(sql, scanned.end);
      if (mode === 'body' || inDoStatement || INLINE_CODE_STRING_PREFIX_RE.test(out)) {
        const decoded = decodeUnicodeEscapes(scanned.content, uesc.escChar);
        const inner = stripSqlCommentsAndStrings(decoded, 'body', depth + 1);
        out += `'${inner}'`;
      } else {
        out += "''";
      }
      i = uesc.end;
      continue;
    }
    if ((ch === 'E' || ch === 'e') && sql[i + 1] === "'") {
      atStatementStart = false;
      const scanned = scanContinuedSingleQuotedString(sql, i + 1, true);
      if (!scanned.closed) {
        out += `${ch}'`;
        i += 2;
        continue;
      }
      if (mode === 'body' || inDoStatement || INLINE_CODE_STRING_PREFIX_RE.test(out)) {
        const inner = stripSqlCommentsAndStrings(scanned.content, 'body', depth + 1);
        out += `'${inner}'`;
      } else {
        out += "''";
      }
      i = scanned.end;
      continue;
    }
    if (ch === "'") {
      atStatementStart = false;
      const scanned = scanContinuedSingleQuotedString(sql, i, false);
      if (!scanned.closed) {
        out += "'";
        i++;
        continue;
      }
      if (mode === 'body' || inDoStatement || INLINE_CODE_STRING_PREFIX_RE.test(out)) {
        const inner = stripSqlCommentsAndStrings(scanned.content, 'body', depth + 1);
        out += `'${inner}'`;
      } else {
        out += "''";
      }
      i = scanned.end;
      continue;
    }
    if (ch === '$') {
      atStatementStart = false;
      const tag = matchDollarTag(sql, i);
      if (tag) {
        const bodyStart = i + tag.length;
        const closeIdx = sql.indexOf(tag, bodyStart);
        if (closeIdx === -1) {
          // Unclosed dollar-quoted string: fail closed.
          out += tag;
          i = bodyStart;
        } else {
          const body = sql.slice(bodyStart, closeIdx);
          const cleanedBody = stripSqlCommentsAndStrings(body, 'body', depth + 1);
          out += ` ${tag} ${cleanedBody} ${tag} `;
          i = closeIdx + tag.length;
        }
        continue;
      }
      out += ch;
      i++;
      continue;
    }
    if (isPgIdentStart(ch)) {
      let j = i + 1;
      while (j < n && isPgIdentCont(sql[j]!)) j++;
      const ident = sql.slice(i, j);
      if (mode === 'outer' && atStatementStart && ident.toUpperCase() === 'DO') {
        inDoStatement = true;
      }
      atStatementStart = false;
      out += ident;
      i = j;
      continue;
    }
    atStatementStart = false;
    out += ch;
    i++;
  }
  return out;
}

const TRIGGER_IDENT = `(?:"(?:""|[^"])*"|[a-z_][a-z0-9_$]*)`;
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
    let connectionPoisoned = false;
    let clientError: Error | undefined;
    const onClientError = (err: Error) => {
      connectionPoisoned = true;
      clientError ??= err;
    };
    client.on?.('error', onClientError);
    let shouldRetry = false;
    try {
      await client.query(`SET lock_timeout = '${opts.lockTimeoutMs}ms'`);
      await client.query(`SET statement_timeout = '${opts.statementTimeoutMs}ms'`);
      await client.query(sql);
      return { retries };
    } catch (error) {
      const code = (error as { code?: string })?.code;
      if (!connectionPoisoned && code === '55P03' && attempt < opts.maxLockAttempts) {
        retries++;
        shouldRetry = true;
      } else if (code === '55P03') {
        throw new Conflict(
          `Online DDL could not acquire lock within ${opts.lockTimeoutMs}ms after ${opts.maxLockAttempts} attempts; retry during lower write load or use maintenance mode`,
        );
      } else {
        throw error;
      }
    } finally {
      let releaseError: Error | undefined = connectionPoisoned
        ? (clientError ?? new Error('Pooled connection became unhealthy during runLockSafeDdl'))
        : undefined;
      if (!releaseError) {
        try {
          await client.query('RESET lock_timeout');
          await client.query('RESET statement_timeout');
        } catch (resetErr) {
          releaseError = resetErr instanceof Error ? resetErr : new Error(String(resetErr));
        }
      }
      try {
        client.off?.('error', onClientError);
      } finally {
        if (releaseError) {
          client.release(releaseError);
        } else {
          client.release();
        }
      }
    }
    if (shouldRetry) {
      await new Promise(resolve => setTimeout(resolve, opts.retryDelayMs * attempt));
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
 * serialized per `(schema, indexName)` via a session-level PostgreSQL advisory lock, refusing to
 * drop an active build (progress and relation locks), rejecting cross-table name collisions,
 * and repairing any abandoned invalid index left behind by an interrupted build or `55P03` retry.
 * Never returns success unless `pg_index.indisvalid` is verified `true` on `spec.table`.
 */
export async function createIndexConcurrently(
  db: Database,
  spec: ConcurrentIndexSpec,
  options: OnlineMigrationOptions = {},
): Promise<{ created: boolean; repaired: boolean }> {
  const name = assertPgIdent(spec.name, 'index name');
  const table = assertPgIdent(spec.table, 'table name');
  const opts = resolveOnlineMigrationOptions(options);
  const schemaName = rawSchemaName(db);
  const expectedIndex = name.toLowerCase();
  const expectedTable = table.toLowerCase();
  const uniqueSql = spec.unique ? 'UNIQUE ' : '';
  const dropSql = `DROP INDEX CONCURRENTLY IF EXISTS ${db.schema}.${name}`;
  const createSql = `CREATE ${uniqueSql}INDEX CONCURRENTLY IF NOT EXISTS ${name} ON ${db.schema}.${table} ${spec.definition}`;
  assertOnlineSafeDdl(dropSql);
  assertOnlineSafeDdl(createSql);

  interface IndexStateRow {
    index_oid: string;
    indisvalid: boolean;
    in_progress: boolean;
    table_name: string;
  }

  // During the build, ShareUpdateExclusiveLock protects the table across phases
  // even if progress is masked. Other conflicting maintenance locks also defer repair.
  const indexStateSql = `SELECT i.indisvalid, c.oid::text AS index_oid,
                                t.relname AS table_name,
                                CASE WHEN i.indisvalid THEN false ELSE EXISTS (
                                  SELECT 1
                                    FROM pg_stat_progress_create_index p
                                   WHERE p.datname = current_database()
                                     AND p.index_relid = c.oid
                                ) OR EXISTS (
                                  SELECT 1
                                    FROM pg_locks l
                                   WHERE l.locktype = 'relation' AND l.granted
                                     AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
                                     AND l.relation IN (t.oid, c.oid)
                                     AND l.mode IN ('ShareUpdateExclusiveLock', 'ShareLock',
                                                    'ShareRowExclusiveLock', 'ExclusiveLock', 'AccessExclusiveLock')
                                ) END AS in_progress
                           FROM pg_class c
                           JOIN pg_namespace n ON n.oid = c.relnamespace
                           JOIN pg_index i ON i.indexrelid = c.oid
                           JOIN pg_class t ON t.oid = i.indrelid
                          WHERE n.nspname = $1 AND c.relname = $2`;

  const readIndexState = async (queryClient?: Sql): Promise<IndexStateRow | undefined> => {
    const res = queryClient
      ? await queryClient.query<IndexStateRow>(indexStateSql, [schemaName, expectedIndex])
      : await db.query<IndexStateRow>(indexStateSql, [schemaName, expectedIndex]);
    const row = res.rows[0];
    if (!queryClient || !row || row.indisvalid || row.in_progress) return row;

    // At ddl_command_end the builder can release its relation locks before its
    // pg_index update commits. Read xmax *after* observing no relation locks:
    // the preceding snapshot may predate the update. An aborted update can
    // leave a nonzero xmax behind, so only a live transaction lock defers repair.
    const writer = await queryClient.query<{ active: boolean }>(
      `SELECT EXISTS (
         SELECT 1 FROM pg_index i JOIN pg_locks l ON l.transactionid = i.xmax
          WHERE i.indexrelid = $1::oid AND l.locktype = 'transactionid'
            AND l.mode = 'ExclusiveLock' AND l.granted
       ) AS active`,
      [row.index_oid],
    );
    return { ...row, in_progress: writer.rows[0]?.active !== false };
  };

  const assertIndexTableMatch = (row: IndexStateRow | undefined): void => {
    if (row && row.table_name !== expectedTable) {
      throw new Conflict(
        `Index "${name}" in schema "${schemaName}" already exists on table "${row.table_name}" (expected "${table}")`,
      );
    }
  };

  // Fast path: index already exists and is valid on the expected table (zero locks).
  const initial = await readIndexState();
  assertIndexTableMatch(initial);
  if (initial?.indisvalid) {
    return { created: false, repaired: false };
  }

  const lockKey = db.lockKey('concurrent_index', schemaName, expectedIndex);
  const client = await db.pool.connect();
  let lockAcquired = false;
  let connectionPoisoned = false;
  let clientError: Error | undefined;
  const onClientError = (err: Error) => {
    connectionPoisoned = true;
    clientError ??= err;
  };
  client.on('error', onClientError);

  const runBoundedOnClient = async (sql: string, params?: unknown[]): Promise<void> => {
    await client.query(`SET lock_timeout = '${opts.lockTimeoutMs}ms'`);
    await client.query(`SET statement_timeout = '${opts.statementTimeoutMs}ms'`);
    let mainErr: unknown;
    try {
      await client.query(sql, params);
    } catch (err) {
      mainErr = err;
      throw err;
    } finally {
      try {
        await client.query('RESET lock_timeout');
        await client.query('RESET statement_timeout');
      } catch (resetErr) {
        connectionPoisoned = true;
        if (mainErr === undefined) {
          throw resetErr;
        }
      }
    }
  };

  let repaired = false;
  let lastLockError: unknown;

  try {
    for (let attempt = 1; attempt <= opts.maxLockAttempts; attempt++) {
      try {
        if (!lockAcquired) {
          // A blocking SELECT pg_advisory_lock holds the snapshot that CREATE INDEX
          // CONCURRENTLY may need to drain. Sleep outside PostgreSQL between probes.
          const budget = Math.min(opts.lockTimeoutMs, opts.statementTimeoutMs);
          const deadline = performance.now() + budget;
          const pollMs = Math.min(opts.retryDelayMs, budget / 4, 100);
          await client.query(`SET statement_timeout = '${opts.statementTimeoutMs}ms'`);
          do {
            try {
              const probe = await client.query<{ acquired: boolean }>(
                'SELECT pg_try_advisory_lock(hashtextextended($1, 0)) AS acquired',
                [lockKey],
              );
              const acquired = probe.rows[0]?.acquired;
              if (typeof acquired !== 'boolean') throw new Error('Unconfirmed concurrent index lock');
              lockAcquired = acquired;
            } catch (error) {
              // The server might have granted the session lock before we lost the reply.
              connectionPoisoned = true;
              throw error;
            }
            if (lockAcquired) break;
            const remaining = deadline - performance.now();
            if (remaining <= 0) break;
            await new Promise(resolve => setTimeout(resolve, Math.min(remaining, pollMs)));
          } while (performance.now() < deadline);
          await client.query('RESET statement_timeout');
          if (!lockAcquired) {
            if (attempt < opts.maxLockAttempts) {
              await new Promise(resolve => setTimeout(resolve, opts.retryDelayMs * attempt));
            }
            continue;
          }
        }

        let existing = await readIndexState(client);
        assertIndexTableMatch(existing);
        // A commit during the transaction lock probe can leave the catalog
        // observation stale. Require a fresh invalid observation of the same OID.
        if (existing && !existing.indisvalid && !existing.in_progress) {
          const candidate = existing;
          existing = await readIndexState(client);
          assertIndexTableMatch(existing);
          if (existing && existing.index_oid !== candidate.index_oid && !existing.indisvalid) continue;
        }
        if (existing?.indisvalid) {
          return { created: false, repaired };
        }

        if (existing && !existing.indisvalid && existing.in_progress) {
          // A builder or conflicting maintenance operation may still own the relation.
          if (attempt < opts.maxLockAttempts) {
            await new Promise(resolve => setTimeout(resolve, opts.retryDelayMs * attempt));
          }
          continue;
        }

        if (existing && !existing.indisvalid) {
          await runBoundedOnClient(dropSql);
          repaired = true;
        }

        await runBoundedOnClient(createSql);

        // PostgreSQL's `CREATE INDEX CONCURRENTLY IF NOT EXISTS` silently skips an existing
        // invalid (`indisvalid = false`) index with a NOTICE. Verify `indisvalid = true`
        // after every attempt before reporting success.
        const after = await readIndexState(client);
        assertIndexTableMatch(after);
        if (after?.indisvalid) {
          return { created: true, repaired };
        }
      } catch (error) {
        if (connectionPoisoned) {
          throw error;
        }
        const pgErr = error as { code?: string; constraint?: string };
        const code = pgErr?.code;
        const isRetryablePgError =
          code === '55P03'
          || code === '40P01'
          || code === '42P07'
          || (code === '23505' && pgErr?.constraint === 'pg_class_relname_nsp_index');
        if (!isRetryablePgError) {
          throw error;
        }
        lastLockError = error;

        const afterErr = await readIndexState(client);
        assertIndexTableMatch(afterErr);
        if (afterErr?.indisvalid) {
          return { created: false, repaired };
        }
      }

      if (attempt < opts.maxLockAttempts) {
        await new Promise(resolve => setTimeout(resolve, opts.retryDelayMs * attempt));
      }
    }

    const finalState = await readIndexState(client);
    assertIndexTableMatch(finalState);
    if (finalState?.indisvalid) {
      return { created: false, repaired };
    }

    const stateLabel = !finalState
      ? 'missing'
      : finalState.in_progress
        ? 'still building (in_progress=true, indisvalid=false)'
        : 'invalid (indisvalid=false)';
    throw new Conflict(
      `Concurrent index "${name}" on "${table}" is ${stateLabel} after ${opts.maxLockAttempts} attempts (lockTimeoutMs=${opts.lockTimeoutMs}); retry during lower write load or use maintenance mode`,
      lastLockError instanceof Error ? { cause: lastLockError } : undefined,
    );
  } finally {
    let releaseError: Error | undefined = connectionPoisoned
      ? (clientError ?? new Error(`Pooled connection reset failed during createIndexConcurrently(${schemaName}.${name})`))
      : undefined;
    if (!releaseError) {
      try {
        await client.query('RESET lock_timeout');
        await client.query('RESET statement_timeout');
        if (lockAcquired) {
          const unlockRes = await client.query<{ unlocked: boolean }>(
            'SELECT pg_advisory_unlock(hashtextextended($1, 0)) AS unlocked',
            [lockKey],
          );
          if (unlockRes.rows[0]?.unlocked !== true) {
            releaseError = new Error(
              `pg_advisory_unlock failed to release session lock for ${schemaName}.${name}`,
            );
          }
        }
      } catch (cleanupErr) {
        releaseError = cleanupErr instanceof Error ? cleanupErr : new Error(String(cleanupErr));
      }
    }
    client.off('error', onClientError);
    if (releaseError) {
      client.release(releaseError);
    } else {
      client.release();
    }
  }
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
    [schemaName, table.toLowerCase(), column.toLowerCase()],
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
  const tableLower = table.toLowerCase();
  const constraintLower = constraint.toLowerCase();
  const existing = (await db.query<{ def: string; validated: boolean }>(
    `WITH target AS MATERIALIZED (
       SELECT c.oid, c.convalidated AS validated
         FROM pg_constraint c
         JOIN pg_class rel ON rel.oid = c.conrelid
         JOIN pg_namespace ns ON ns.oid = rel.relnamespace
        WHERE ns.nspname = $1 AND rel.relname = $2 AND c.conname = $3
     )
     SELECT pg_get_constraintdef(oid) AS def, validated FROM target`,
    [schemaName, tableLower, constraintLower],
  )).rows[0];

  const expectedNeedle = spec.matchSubstring ?? spec.checkExpression;
  if (existing && existing.validated && existing.def.includes(expectedNeedle)) {
    return { updated: false, retries: 0 };
  }

  let retries = 0;
  if (existing && !existing.def.includes(expectedNeedle)) {
    // Expand-safe, resumable constraint widening: add/resume staging NOT VALID constraint, validate it,
    // then atomically drop the narrower old constraint and rename inside one lock-bounded transaction.
    const tmpName = pgStagingIdentifier(constraint, '_next');
    const staging = (await db.query<{ def: string; validated: boolean }>(
      `WITH target AS MATERIALIZED (
         SELECT c.oid, c.convalidated AS validated
           FROM pg_constraint c
           JOIN pg_class rel ON rel.oid = c.conrelid
           JOIN pg_namespace ns ON ns.oid = rel.relnamespace
          WHERE ns.nspname = $1 AND rel.relname = $2 AND c.conname = $3
       )
       SELECT pg_get_constraintdef(oid) AS def, validated FROM target`,
      [schemaName, tableLower, tmpName],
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
