import { createHash, randomUUID } from 'node:crypto';
import type { LookupAddress } from 'node:dns';
import { lookup } from 'node:dns/promises';
import { createReadStream } from 'node:fs';
import { mkdir, readFile, realpath, rename, stat, unlink, writeFile } from 'node:fs/promises';
import http from 'node:http';
import https from 'node:https';
import { isIP, type LookupFunction } from 'node:net';
import { extname, isAbsolute, join, resolve, sep } from 'node:path';
import type { Readable } from 'node:stream';
import { StringDecoder } from 'node:string_decoder';
import {
  brotliDecompressSync,
  createBrotliDecompress,
  createGunzip,
  createInflate,
  gunzipSync,
  inflateSync,
} from 'node:zlib';
import pg from 'pg';
import { z } from 'zod';
import { Conflict, digest, InvalidInput, NotFound, PermissionDenied } from '../core/identity.js';
import { foundryEnv, foundryEnvNonEmpty } from '../core/env-compat.js';
import {
  classificationSchema,
  combineClassification,
  internalClassification,
  type Classification,
} from '../ontology/classification.js';
import type { PublishedOntology } from './published-ontology.js';
import { Access, resource } from './access.js';
import { ComponentSourceSecrets, configuredComponentSourceSecrets } from './component-source-secrets.js';
import type { Database, Sql } from './database.js';
import {
  hashFileStreaming,
  lockPayload,
  publishPayload,
  publishStagedPayload,
  reconcilePayload,
  stageAndHashFileStreaming,
} from './snapshot-payload.js';
import {
  parquetMaxFileBytes,
  probeParquetBuffer,
  probeParquetFile,
  readNdjsonRowsFromFile,
  scanParquetFile,
} from './parquet-input.js';
export { probeParquetBuffer, probeParquetFile, scanParquetFile } from './parquet-input.js';

/**
 * Palantir Data Connection aligned source registry, schema probing, and immutable input snapshots (D1 PR-1).
 *
 * References:
 * - Data Connection Overview: https://www.palantir.com/docs/foundry/data-connection/overview
 * - Organizations and Spaces: https://www.palantir.com/docs/foundry/security/orgs-and-spaces
 * - Markings: https://www.palantir.com/docs/foundry/security/markings
 */

const identifierRegex = /^[A-Za-z_][A-Za-z0-9_]{0,62}$/;
const connectionNameSchema = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}$/);
const secretRefSchema = z.string().regex(/^[A-Za-z0-9_-]{1,100}$/);
const sqlIdentifierSchema = z.string().regex(identifierRegex, 'Invalid SQL identifier');

const fileCsvConfigSchema = z.strictObject({
  path: z.string().min(1).max(1024),
  delimiter: z.string().length(1).default(','),
  hasHeader: z.boolean().default(true),
  encoding: z.enum(['utf8']).default('utf8'),
});

const fileParquetConfigSchema = z.strictObject({
  path: z.string().min(1).max(1024),
});

const postgresReadOnlyConfigSchema = z.strictObject({
  host: z.string().min(1).max(255),
  port: z.number().int().min(1).max(65535).default(5432),
  database: z.string().min(1).max(128),
  schema: sqlIdentifierSchema.default('public'),
  table: sqlIdentifierSchema.optional(),
  query: z.string().min(1).max(4096).optional(),
  ssl: z.boolean().optional(),
  statementTimeoutMs: z.number().int().min(100).max(60_000).default(10_000),
}).refine(
  config => Boolean(config.table) !== Boolean(config.query),
  { message: 'Specify exactly one of table or query for postgres_readonly connections' },
);

const responsePathSchema = z.string().regex(/^[A-Za-z0-9_.-]{1,128}$/);
const httpJsonConfigSchema = z.strictObject({
  url: z.url().max(2048),
  itemsPath: responsePathSchema.optional(),
  completeExport: z.strictObject({ completePath: responsePathSchema, totalRowsPath: responsePathSchema }).optional(),
  watermarkParam: z.string().regex(/^[A-Za-z0-9_.-]{1,64}$/).optional(),
  watermarkToParam: z.string().regex(/^[A-Za-z0-9_.-]{1,64}$/).optional(),
  headers: z.record(z.string().min(1).max(64), z.string().max(512)).optional(),
  authHeader: z.string().regex(/^[A-Za-z0-9-]{1,64}$/).default('Authorization'),
  authPrefix: z.string().max(32).default('Bearer '),
  timeoutMs: z.number().int().min(500).max(600_000).default(10_000),
  maxBytes: z.number().int().min(1024).max(25 * 1024 * 1024).default(10 * 1024 * 1024),
});

export const dataConnectionKindSchema = z.enum(['file_csv', 'file_parquet', 'postgres_readonly', 'http_json']);
export type DataConnectionKind = z.infer<typeof dataConnectionKindSchema>;

export const syncModeSchema = z.enum(['snapshot', 'incremental']);
export type SyncMode = z.infer<typeof syncModeSchema>;

export const registerDataConnectionSchema = z.discriminatedUnion('kind', [
  z.strictObject({
    name: connectionNameSchema,
    kind: z.literal('file_csv'),
    datasource: z.string().min(1).max(80).optional(),
    config: fileCsvConfigSchema,
    secretRef: secretRefSchema.optional(),
    classification: classificationSchema.default(internalClassification),
    syncMode: syncModeSchema.default('snapshot'),
    watermarkColumn: sqlIdentifierSchema.optional(),
  }),
  z.strictObject({
    name: connectionNameSchema,
    kind: z.literal('file_parquet'),
    datasource: z.string().min(1).max(80).optional(),
    config: fileParquetConfigSchema,
    secretRef: secretRefSchema.optional(),
    classification: classificationSchema.default(internalClassification),
    syncMode: syncModeSchema.default('snapshot'),
    watermarkColumn: sqlIdentifierSchema.optional(),
  }),
  z.strictObject({
    name: connectionNameSchema,
    kind: z.literal('postgres_readonly'),
    datasource: z.string().min(1).max(80).optional(),
    config: postgresReadOnlyConfigSchema,
    secretRef: secretRefSchema,
    classification: classificationSchema.default(internalClassification),
    syncMode: syncModeSchema.default('snapshot'),
    watermarkColumn: sqlIdentifierSchema.optional(),
  }),
  z.strictObject({
    name: connectionNameSchema,
    kind: z.literal('http_json'),
    datasource: z.string().min(1).max(80).optional(),
    config: httpJsonConfigSchema,
    secretRef: secretRefSchema.optional(),
    classification: classificationSchema.default(internalClassification),
    syncMode: syncModeSchema.default('snapshot'),
    watermarkColumn: sqlIdentifierSchema.optional(),
  }),
]);

export const captureInputSnapshotSchema = z.strictObject({
  connectionName: connectionNameSchema,
  observedAt: z.iso.datetime({ offset: true }).optional(),
  watermarkFrom: z.string().max(256).optional(),
  watermarkTo: z.string().max(256).optional(),
  watermarkInclusive: z.boolean().optional(),
  includeNullWatermarks: z.boolean().optional(),
  classification: classificationSchema.optional(),
  maxRows: z.number().int().min(1).max(5_000_000).default(500_000),
});

export const previewInputSnapshotSchema = z.strictObject({
  snapshotId: z.uuid(),
  limit: z.number().int().min(1).max(200).default(20),
});

export const probedColumnTypeSchema = z.enum(['integer', 'number', 'boolean', 'timestamp', 'string', 'binary', 'json', 'unknown']);
export type ProbedColumnType = z.infer<typeof probedColumnTypeSchema>;

export const probedColumnSchema = z.strictObject({
  name: z.string().min(1).max(256),
  type: probedColumnTypeSchema,
  nullable: z.boolean(),
});
export type ProbedColumn = z.infer<typeof probedColumnSchema>;

export const probedSchemaSchema = z.strictObject({
  format: z.enum(['csv', 'parquet', 'postgres', 'json']),
  columns: z.array(probedColumnSchema),
});
export type ProbedSchema = z.infer<typeof probedSchemaSchema>;

export interface DataConnectionRecord {
  id: string;
  owner: string;
  ontology: string;
  name: string;
  datasource: string | null;
  kind: DataConnectionKind;
  config: Record<string, unknown>;
  secretRef: string | null;
  classification: Classification;
  syncMode: SyncMode;
  watermarkColumn: string | null;
  createdBy: string;
  createdAt: string;
  updatedAt: string;
}

export interface InputSnapshotRecord {
  id: string;
  connectionId: string;
  connectionName: string;
  owner: string;
  ontology: string;
  snapshotDigest: string;
  completeInput: boolean;
  schema: ProbedSchema;
  rowCount: number;
  watermarkFrom: string | null;
  watermarkTo: string | null;
  observedAt: string;
  storageUri: string;
  classification: Classification;
  createdBy: string;
  createdAt: string;
  duplicate: boolean;
}

export interface DataConnectionSecretResolver {
  get(name: string): Promise<string>;
}

export type DataConnectionDnsLookup = (hostname: string) => Promise<LookupAddress[]>;

export const defaultDnsLookup: DataConnectionDnsLookup = hostname => lookup(hostname, { all: true, verbatim: true });

export const DEFAULT_MAX_UPLOAD_BYTES = 10 * 1024 * 1024;
export const DEFAULT_MAX_UPLOAD_ROWS = 50_000;
const STAGED_UPLOAD_PREFIX = 'upload:';
const STAGED_UPLOAD_PATH_RE = /^upload:([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\.csv$/;
const FORBIDDEN_TEXT_CONTROL_RE = /[\x00-\x08\x0b\x0c\x0e-\x1f]/;

export type UploadFormat = 'auto' | 'csv' | 'json' | 'ndjson';

export interface StagedUploadResult {
  uploadId: string;
  path: string;
  filename: string | null;
  detectedFormat: 'csv' | 'json' | 'ndjson';
  delimiter: string;
  hasHeader: boolean;
  byteLength: number;
  sha256: string;
  rowCount: number;
  schema: ProbedSchema;
  sampleRows: Record<string, unknown>[];
}

export interface DataConnectionOptions {
  /** Operator-configured root directories permitted for file_csv / file_parquet inputs. */
  allowedInputRoots?: readonly string[];
  /** Operator-configured root directory where immutable snapshot artifacts are stored. */
  snapshotStorageRoot: string;
  /** Maximum byte size for browser/API staged uploads (default 10 MiB). */
  maxUploadBytes?: number;
  /** Encrypted secret resolver (e.g., ComponentSourceSecrets) for postgres_readonly and http_json credentials. */
  secrets?: DataConnectionSecretResolver;
  /**
   * Explicit per-ontology / per-connection secretRef allowlist entries (`secretRef`,
   * `${ontology}:${secretRef}`, `${ontology}:${connectionName}:${secretRef}`,
   * `${owner}:${ontology}:${secretRef}`, or `${owner}:${ontology}:${kind}:${secretRef}`).
   * When a connection uses `secretRef`, access requires EITHER a matching allowlist entry
   * OR an explicit `ingest_source` grant on `connectionSecretResource(ontology, owner, kind, secretRef)`.
   */
  allowedSecretRefs?: readonly string[];
  /** Allow loopback hosts (127.0.0.1, ::1, localhost) and plain HTTP/non-TLS PG to loopback for connections. Non-loopback private/link-local/metadata IPs remain strictly blocked unless explicitly allowlisted for postgres_readonly via allowedPrivateHosts. */
  allowLocalHttp?: boolean;
  /** Explicit operator-configured private hostnames permitted for postgres_readonly connections (e.g. Docker/VPC internal DB hostnames). Link-local and cloud metadata IPs remain strictly blocked. */
  allowedPrivateHosts?: readonly string[];
  /** Optional custom fetch implementation for http_json connections (bypasses built-in pinned HTTP client). */
  httpFetch?: typeof fetch;
  /** Optional custom DNS resolver for connect-time SSRF validation (defaults to `dns/promises.lookup`). */
  dnsLookup?: DataConnectionDnsLookup;
}

function parseBooleanEnvValue(raw: string | undefined): boolean | undefined {
  if (raw === undefined) return undefined;
  const normalized = raw.trim().toLowerCase();
  if (!normalized) return undefined;
  if (normalized === '1' || normalized === 'true' || normalized === 'yes') return true;
  if (normalized === '0' || normalized === 'false' || normalized === 'no') return false;
  return undefined;
}

function firstNonEmptyEnv(...values: (string | undefined)[]): string | undefined {
  for (const value of values) {
    if (value !== undefined && value.trim().length > 0) return value;
  }
  return undefined;
}

/**
 * Resolves loopback HTTP allowance for DataConnections and ComputeRegistry.
 * Precedence:
 *   1. `FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP` (or `MDN_FOUNDRY_*` / `EIGOS_*` alias) if non-empty
 *   2. `MDN_COMPUTE_ALLOW_LOCAL_HTTP` fallback if non-empty
 *   3. Default `false` (strict HTTPS-only, loopback denied)
 * An explicit falsy primary (`0`, `false`, `no`, or invalid non-empty value) overrides `MDN_COMPUTE_ALLOW_LOCAL_HTTP=1`.
 */
export function configuredAllowLocalHttp(env: NodeJS.ProcessEnv = process.env): boolean {
  const primary = foundryEnvNonEmpty('DATA_CONNECTION_ALLOW_LOCAL_HTTP', env);
  if (primary !== undefined) {
    return parseBooleanEnvValue(primary) ?? false;
  }
  const fallback = firstNonEmptyEnv(env.MDN_COMPUTE_ALLOW_LOCAL_HTTP);
  if (fallback !== undefined) {
    return parseBooleanEnvValue(fallback) ?? false;
  }
  return false;
}

export function connectionSecretResource(
  ontology: string,
  owner: string,
  kind: DataConnectionKind,
  secretRef: string,
): string {
  const binding = digest([owner, kind, secretRef]);
  return `${ontology}/connection-secret/${binding}`;
}

function authorizeConnectionSecretRef(
  access: Access,
  model: PublishedOntology,
  connectionName: string,
  kind: DataConnectionKind,
  secretRef: string | null | undefined,
  allowedSecretRefs?: readonly string[],
): void {
  if (!secretRef) return;
  const ontology = model.document.id;
  const owner = access.principal.owner;
  if (allowedSecretRefs?.length) {
    const allowed = new Set(allowedSecretRefs.map(entry => entry.trim()).filter(Boolean));
    if (
      allowed.has(secretRef) ||
      allowed.has(`${ontology}:${secretRef}`) ||
      allowed.has(`${ontology}:${connectionName}:${secretRef}`) ||
      allowed.has(`${owner}:${ontology}:${secretRef}`) ||
      allowed.has(`${owner}:${ontology}:${kind}:${secretRef}`)
    ) {
      return;
    }
  }
  const target = connectionSecretResource(ontology, owner, kind, secretRef);
  access.require(ontology, 'ingest_source', target);
}

export function configuredDataConnectionSecretAllowlist(
  env: NodeJS.ProcessEnv = process.env,
): readonly string[] | undefined {
  const rawSecretAllowlist = foundryEnv('DATA_CONNECTION_SECRET_ALLOWLIST', env);
  const allowedSecretRefs = rawSecretAllowlist
    ? rawSecretAllowlist.split(',').map(s => s.trim()).filter(Boolean)
    : undefined;
  return allowedSecretRefs?.length ? allowedSecretRefs : undefined;
}

export function configuredDataConnectionAllowedPrivateHosts(
  env: NodeJS.ProcessEnv = process.env,
): readonly string[] | undefined {
  const raw = foundryEnvNonEmpty('DATA_CONNECTION_ALLOWED_PRIVATE_HOSTS', env);
  const hosts = raw
    ? raw.split(',').map(s => normalizeHostForCompare(s)).filter(Boolean)
    : undefined;
  return hosts?.length ? hosts : undefined;
}

export function configuredDataConnectionOptions(
  env: NodeJS.ProcessEnv = process.env,
): DataConnectionOptions | undefined {
  const snapshotStorageRoot = foundryEnv('PIPELINE_SNAPSHOT_DIR', env)?.trim();
  if (!snapshotStorageRoot) return undefined;
  const rawInputRoots = foundryEnv('PIPELINE_INPUT_ROOTS', env);
  const allowedInputRoots = rawInputRoots
    ? rawInputRoots.split(',').map(s => s.trim()).filter(Boolean)
    : [];
  const allowedSecretRefs = configuredDataConnectionSecretAllowlist(env);
  const allowedPrivateHosts = configuredDataConnectionAllowedPrivateHosts(env);
  const secrets = configuredComponentSourceSecrets(env);
  const hasAllowLocalHttpEnv =
    foundryEnvNonEmpty('DATA_CONNECTION_ALLOW_LOCAL_HTTP', env) !== undefined
    || firstNonEmptyEnv(env.MDN_COMPUTE_ALLOW_LOCAL_HTTP) !== undefined;
  const allowLocalHttp = configuredAllowLocalHttp(env);
  return {
    snapshotStorageRoot,
    allowedInputRoots,
    ...(allowedSecretRefs?.length ? { allowedSecretRefs } : {}),
    ...(allowedPrivateHosts?.length ? { allowedPrivateHosts } : {}),
    ...(hasAllowLocalHttpEnv ? { allowLocalHttp } : {}),
    ...(secrets ? { secrets } : {}),
  };
}

const READONLY_FORBIDDEN_KEYWORDS = new Set([
  'insert', 'update', 'delete', 'merge', 'truncate', 'create', 'alter', 'drop',
  'grant', 'revoke', 'copy', 'call', 'do', 'set', 'reset', 'lock', 'vacuum',
  'analyze', 'execute', 'prepare', 'deallocate', 'listen', 'notify', 'discard',
  'begin', 'commit', 'rollback', 'savepoint', 'explain', 'cluster', 'reindex',
  'refresh', 'checkpoint', 'load', 'declare', 'fetch', 'move', 'close', 'into',
  'security', 'comment', 'show', 'unlisten', 'reassign',
]);

const READONLY_FORBIDDEN_SYSTEM_RELATIONS = new Set([
  'pg_catalog', 'pg_shadow', 'pg_authid', 'pg_auth_members', 'pg_roles', 'pg_user',
  'pg_settings', 'pg_file_settings', 'pg_hba_file_rules', 'pg_config',
  'pg_stat_activity', 'pg_stat_replication', 'pg_stat_ssl', 'pg_stat_gssapi',
  'pg_largeobject', 'pg_largeobject_metadata', 'pg_proc', 'pg_class',
  'pg_namespace', 'pg_tables', 'pg_views', 'pg_matviews', 'pg_indexes',
  'pg_locks', 'pg_prepared_statements', 'pg_prepared_xacts', 'pg_cursors',
  'pg_temp', 'pg_toast', 'pg_shmem_allocations', 'pg_backend_memory_contexts',
]);

const READONLY_FORBIDDEN_FUNCTIONS = new Set([
  'set_config', 'current_setting', 'nextval', 'setval', 'currval', 'lastval',
  'txid_current', 'txid_current_if_assigned', 'inet_server_addr', 'inet_server_port',
  'inet_client_addr', 'inet_client_port', 'brin_summarize_new_values',
  'brin_desummarize_range', 'gin_clean_pending_list', 'xmlparse',
]);

function isForbiddenPgFunctionName(name: string): boolean {
  if (READONLY_FORBIDDEN_FUNCTIONS.has(name)) return true;
  if (name.startsWith('pg_')) return true;
  if (name.startsWith('lo_')) return true;
  if (name.startsWith('dblink')) return true;
  if (name.includes('_to_xml')) return true;
  return false;
}

interface SqlToken {
  kind: 'word' | 'ident' | 'string' | 'paren_open' | 'paren_close' | 'punct';
  value: string;
}

/**
 * Lexer-based single-statement read-only SELECT validator for `postgres_readonly` queries.
 * Rejects comments, semicolons, dollar-quoting, escape/unicode literals, unbalanced or
 * subquery-breaking parentheses, row-locking clauses, DML/DDL/utility keywords, and
 * dangerous PostgreSQL system functions/catalogs on both unquoted and double-quoted identifiers.
 */
export function validateReadOnlySelectQuery(query: string): string {
  const trimmed = query.trim();
  if (!trimmed) {
    throw new InvalidInput('postgres_readonly query must be a non-empty SELECT statement');
  }
  const tokens: SqlToken[] = [];
  let parenDepth = 0;
  let i = 0;
  while (i < trimmed.length) {
    const ch = trimmed[i]!;
    if (/\s/.test(ch)) {
      i += 1;
      continue;
    }
    if (ch === ';') {
      throw new InvalidInput('postgres_readonly query must be a single SELECT statement without semicolons');
    }
    if (ch === '-' && trimmed[i + 1] === '-') {
      throw new InvalidInput('postgres_readonly query must not contain SQL comments');
    }
    if ((ch === '/' && trimmed[i + 1] === '*') || (ch === '*' && trimmed[i + 1] === '/')) {
      throw new InvalidInput('postgres_readonly query must not contain SQL block comments');
    }
    if (ch === '$') {
      throw new InvalidInput('postgres_readonly query must not contain dollar-quoted strings or positional parameters');
    }
    if (ch === '\'') {
      let j = i + 1;
      let closed = false;
      while (j < trimmed.length) {
        if (trimmed[j] === '\'') {
          if (trimmed[j + 1] === '\'') {
            j += 2;
            continue;
          }
          closed = true;
          j += 1;
          break;
        }
        j += 1;
      }
      if (!closed) {
        throw new InvalidInput('postgres_readonly query contains an unterminated string literal');
      }
      tokens.push({ kind: 'string', value: trimmed.slice(i, j) });
      i = j;
      continue;
    }
    if (ch === '"') {
      let j = i + 1;
      let ident = '';
      let closed = false;
      while (j < trimmed.length) {
        if (trimmed[j] === '"') {
          if (trimmed[j + 1] === '"') {
            ident += '"';
            j += 2;
            continue;
          }
          closed = true;
          j += 1;
          break;
        }
        ident += trimmed[j]!;
        j += 1;
      }
      if (!closed) {
        throw new InvalidInput('postgres_readonly query contains an unterminated quoted identifier');
      }
      tokens.push({ kind: 'ident', value: ident.toLowerCase() });
      i = j;
      continue;
    }
    if (ch === '(') {
      parenDepth += 1;
      if (parenDepth > 32) {
        throw new InvalidInput('postgres_readonly query exceeds maximum parenthesis nesting depth');
      }
      tokens.push({ kind: 'paren_open', value: '(' });
      i += 1;
      continue;
    }
    if (ch === ')') {
      parenDepth -= 1;
      if (parenDepth < 0) {
        throw new InvalidInput('postgres_readonly query has unbalanced parentheses');
      }
      tokens.push({ kind: 'paren_close', value: ')' });
      i += 1;
      continue;
    }
    if (/[A-Za-z_]/.test(ch)) {
      let j = i + 1;
      while (j < trimmed.length && /[A-Za-z0-9_$]/.test(trimmed[j]!)) j += 1;
      const rawWord = trimmed.slice(i, j);
      if (rawWord.includes('$')) {
        throw new InvalidInput('postgres_readonly query identifiers must not contain "$"');
      }
      const lower = rawWord.toLowerCase();
      if (lower === 'e' && trimmed[j] === '\'') {
        throw new InvalidInput('postgres_readonly query must not use backslash-escaped E\'...\' string literals');
      }
      if (lower === 'u' && trimmed[j] === '&') {
        throw new InvalidInput('postgres_readonly query must not use unicode-escaped U& literals or identifiers');
      }
      tokens.push({ kind: 'word', value: lower });
      i = j;
      continue;
    }
    if (/[0-9]/.test(ch)) {
      let j = i + 1;
      while (j < trimmed.length && /[0-9._eE+-]/.test(trimmed[j]!)) {
        if ((trimmed[j] === '+' || trimmed[j] === '-') && trimmed[j - 1] !== 'e' && trimmed[j - 1] !== 'E') break;
        j += 1;
      }
      tokens.push({ kind: 'punct', value: trimmed.slice(i, j) });
      i = j;
      continue;
    }
    tokens.push({ kind: 'punct', value: ch });
    i += 1;
  }

  if (parenDepth !== 0) {
    throw new InvalidInput('postgres_readonly query has unbalanced parentheses');
  }
  if (!tokens.length || tokens[0]!.kind !== 'word' || (tokens[0]!.value !== 'select' && tokens[0]!.value !== 'with')) {
    throw new InvalidInput('postgres_readonly query must start with SELECT or WITH');
  }

  for (let idx = 0; idx < tokens.length; idx++) {
    const tok = tokens[idx]!;
    const next = tokens[idx + 1];
    if (tok.kind === 'word') {
      if (READONLY_FORBIDDEN_KEYWORDS.has(tok.value)) {
        throw new InvalidInput(`postgres_readonly query contains a forbidden non-read-only keyword: ${tok.value.toUpperCase()}`);
      }
      if (
        tok.value === 'for' &&
        next?.kind === 'word' &&
        (next.value === 'update' || next.value === 'share' || next.value === 'no' || next.value === 'key')
      ) {
        throw new InvalidInput('postgres_readonly query must not contain row-locking FOR UPDATE/SHARE clauses');
      }
    }
    if (tok.kind === 'word' || tok.kind === 'ident') {
      if (
        READONLY_FORBIDDEN_SYSTEM_RELATIONS.has(tok.value) ||
        tok.value.startsWith('pg_temp') ||
        tok.value.startsWith('pg_toast')
      ) {
        throw new InvalidInput(`postgres_readonly query references forbidden PostgreSQL system catalog "${tok.value}"`);
      }
      if (next?.kind === 'paren_open' && isForbiddenPgFunctionName(tok.value)) {
        throw new InvalidInput(`postgres_readonly query calls forbidden PostgreSQL function "${tok.value}"`);
      }
    }
  }
  return trimmed;
}

function quoteIdent(name: string): string {
  sqlIdentifierSchema.parse(name);
  return `"${name.replaceAll('"', '""')}"`;
}

interface FileContainmentScope {
  snapshotStorageRoot?: string;
  owner: string;
  ontology: string;
}

function scopedUploadDir(snapshotStorageRoot: string, owner: string, ontology: string): string {
  const ownerHash = createHash('sha256').update(owner).digest('hex').slice(0, 24);
  const ontologyHash = createHash('sha256').update(ontology).digest('hex').slice(0, 24);
  return join(resolve(snapshotStorageRoot), '_uploads', ownerHash, ontologyHash);
}

async function resolveContainedFile(
  rawPath: string,
  allowedRoots: readonly string[],
  scope?: FileContainmentScope,
): Promise<string> {
  if (rawPath.startsWith(STAGED_UPLOAD_PREFIX)) {
    const match = STAGED_UPLOAD_PATH_RE.exec(rawPath);
    if (!match) {
      throw new PermissionDenied('Invalid staged upload path');
    }
    if (!scope?.snapshotStorageRoot) {
      throw new Conflict('Pipeline snapshot storage is not configured (set EIGOS_PIPELINE_SNAPSHOT_DIR or HostAppOptions.dataConnections)');
    }
    const uploadDir = scopedUploadDir(scope.snapshotStorageRoot, scope.owner, scope.ontology);
    let canonicalUploadDir: string;
    try {
      canonicalUploadDir = await realpath(uploadDir);
    } catch {
      throw new NotFound('Staged upload file is unavailable');
    }
    const candidate = join(canonicalUploadDir, `${match[1]!}.csv`);
    let resolvedFile: string;
    try {
      resolvedFile = await realpath(candidate);
    } catch {
      throw new NotFound('Staged upload file is unavailable');
    }
    const prefix = canonicalUploadDir.endsWith(sep) ? canonicalUploadDir : canonicalUploadDir + sep;
    if (!resolvedFile.startsWith(prefix)) {
      throw new PermissionDenied('Staged upload file escapes caller upload scope');
    }
    const info = await stat(resolvedFile);
    if (!info.isFile()) {
      throw new InvalidInput('Staged upload path must refer to a regular file');
    }
    return resolvedFile;
  }

  if (!allowedRoots.length) {
    throw new PermissionDenied('File data connections require operator-configured allowedInputRoots');
  }
  const candidate = isAbsolute(rawPath) ? rawPath : resolve(allowedRoots[0]!, rawPath);
  let resolvedFile: string;
  try {
    resolvedFile = await realpath(candidate);
  } catch {
    throw new NotFound('Source input file is unavailable');
  }
  // Never allow bypassing per-owner upload isolation by pointing an allowedInputRoots path into _uploads.
  if (scope?.snapshotStorageRoot) {
    try {
      const canonicalUploadsRoot = await realpath(join(resolve(scope.snapshotStorageRoot), '_uploads'));
      const uploadsPrefix = canonicalUploadsRoot.endsWith(sep) ? canonicalUploadsRoot : canonicalUploadsRoot + sep;
      if (resolvedFile === canonicalUploadsRoot || resolvedFile.startsWith(uploadsPrefix)) {
        throw new PermissionDenied('Direct path access into managed upload staging directory is forbidden; use upload: reference');
      }
    } catch (error) {
      if (error instanceof PermissionDenied) throw error;
      // _uploads directory does not exist yet
    }
  }
  const canonicalRoots: string[] = [];
  for (const root of allowedRoots) {
    try {
      canonicalRoots.push(await realpath(root));
    } catch {
      // Ignore nonexistent optional roots
    }
  }
  const permitted = canonicalRoots.some(root =>
    resolvedFile === root || resolvedFile.startsWith(root.endsWith(sep) ? root : root + sep),
  );
  if (!permitted) {
    throw new PermissionDenied('Source input file escapes allowedInputRoots');
  }
  const info = await stat(resolvedFile);
  if (!info.isFile()) {
    throw new InvalidInput('Source input path must refer to a regular file');
  }
  return resolvedFile;
}

function validateUploadFilename(raw?: string): string | null {
  if (raw === undefined || raw === null) return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  if (trimmed.length > 255) {
    throw new InvalidInput('Upload filename exceeds maximum length of 255 characters');
  }
  if (trimmed.includes('\0') || trimmed.includes('/') || trimmed.includes('\\') || trimmed.includes('..')) {
    throw new InvalidInput('Upload filename must not contain path separators or traversal sequences');
  }
  if (FORBIDDEN_TEXT_CONTROL_RE.test(trimmed)) {
    throw new InvalidInput('Upload filename contains invalid control characters');
  }
  return trimmed;
}

function detectUploadFormat(filename: string | null, decoded: string, requested?: UploadFormat): {
  format: 'csv' | 'json' | 'ndjson';
  defaultDelimiter: string;
} {
  if (requested === 'csv' || requested === 'json' || requested === 'ndjson') {
    return { format: requested, defaultDelimiter: ',' };
  }
  const lower = filename?.toLowerCase() ?? '';
  if (lower.endsWith('.ndjson') || lower.endsWith('.jsonl')) {
    return { format: 'ndjson', defaultDelimiter: ',' };
  }
  if (lower.endsWith('.json')) {
    return { format: 'json', defaultDelimiter: ',' };
  }
  if (lower.endsWith('.tsv')) {
    return { format: 'csv', defaultDelimiter: '\t' };
  }
  if (lower.endsWith('.csv')) {
    return { format: 'csv', defaultDelimiter: ',' };
  }
  const trimmed = decoded.trimStart();
  if (trimmed.startsWith('[')) return { format: 'json', defaultDelimiter: ',' };
  if (trimmed.startsWith('{')) return { format: 'ndjson', defaultDelimiter: ',' };
  return { format: 'csv', defaultDelimiter: ',' };
}

function parseJsonOrNdjsonUpload(decoded: string, format: 'json' | 'ndjson'): Record<string, unknown>[] {
  const trimmed = decoded.trim();
  if (!trimmed) {
    throw new InvalidInput(`Uploaded ${format.toUpperCase()} file is empty`);
  }
  if (format === 'json') {
    let parsed: unknown;
    try {
      parsed = JSON.parse(trimmed);
    } catch (error) {
      throw new InvalidInput(`Malformed JSON: ${error instanceof Error ? error.message : 'parse error'}`);
    }
    if (!Array.isArray(parsed)) {
      throw new InvalidInput('JSON upload must be a JSON array of objects (or use .ndjson for newline-delimited JSON)');
    }
    if (parsed.length === 0) {
      throw new InvalidInput('Uploaded JSON array contains no rows');
    }
    const rows: Record<string, unknown>[] = [];
    for (let idx = 0; idx < parsed.length; idx++) {
      const item = parsed[idx];
      if (!item || typeof item !== 'object' || Array.isArray(item)) {
        throw new InvalidInput(`JSON item at index ${idx} must be a JSON object`);
      }
      rows.push(item as Record<string, unknown>);
    }
    return rows;
  }
  const lines = trimmed.split(/\r?\n/).filter(line => line.trim().length > 0);
  if (!lines.length) {
    throw new InvalidInput('Uploaded NDJSON file contains no rows');
  }
  const rows: Record<string, unknown>[] = [];
  for (let idx = 0; idx < lines.length; idx++) {
    let item: unknown;
    try {
      item = JSON.parse(lines[idx]!);
    } catch (error) {
      throw new InvalidInput(`Malformed NDJSON on line ${idx + 1}: ${error instanceof Error ? error.message : 'parse error'}`);
    }
    if (!item || typeof item !== 'object' || Array.isArray(item)) {
      throw new InvalidInput(`NDJSON line ${idx + 1} must be a JSON object`);
    }
    rows.push(item as Record<string, unknown>);
  }
  return rows;
}

function normalizeJsonRowsToCsv(rows: Record<string, unknown>[]): { csvBuffer: Buffer; headers: string[] } {
  const headers: string[] = [];
  const seen = new Set<string>();
  for (const row of rows) {
    for (const key of Object.keys(row)) {
      if (key.trim() === '') {
        throw new InvalidInput('JSON objects contain an empty field name');
      }
      if (!seen.has(key)) {
        seen.add(key);
        headers.push(key);
      }
    }
  }
  if (!headers.length) {
    throw new InvalidInput('Uploaded JSON objects contain no fields');
  }
  const flatRows = rows.map(row => {
    const out: Record<string, unknown> = {};
    for (const h of headers) {
      const val = row[h];
      if (val === null || val === undefined) out[h] = '';
      else if (typeof val === 'object') out[h] = JSON.stringify(val);
      else out[h] = val;
    }
    return out;
  });
  return { csvBuffer: encodeCsvSnapshot(headers, flatRows, ',', true), headers };
}

export function compareWatermark(a: string, b: string, colType: ProbedColumnType | undefined): number {
  if (colType === 'timestamp') {
    const ta = Date.parse(a);
    const tb = Date.parse(b);
    if (!Number.isNaN(ta) && !Number.isNaN(tb)) {
      if (ta !== tb) return ta - tb;
      // Date.parse resolves milliseconds; retain the remainder for micro/nanosecond checkpoints.
      const submillis = (s: string) => (s.match(/:\d{2}\.(\d+)/)?.[1] ?? '').padEnd(9, '0').slice(3, 9);
      return submillis(a).localeCompare(submillis(b));
    }
  } else if (colType === 'integer' || colType === 'number') {
    if (colType === 'integer' && /^-?\d+$/.test(a) && /^-?\d+$/.test(b)) {
      const left = BigInt(a), right = BigInt(b);
      return left < right ? -1 : left > right ? 1 : 0;
    }
    const na = Number(a);
    const nb = Number(b);
    if (Number.isFinite(na) && Number.isFinite(nb)) return na - nb;
  }
  return a < b ? -1 : a > b ? 1 : 0;
}

function encodeCsvField(value: unknown, delimiter: string): string {
  if (value === null || value === undefined) return '';
  const text = String(value);
  if (text.includes(delimiter) || text.includes('"') || text.includes('\n') || text.includes('\r')) {
    return `"${text.replaceAll('"', '""')}"`;
  }
  return text;
}

function encodeCsvSnapshot(headers: string[], rows: Record<string, unknown>[], delimiter: string, hasHeader: boolean): Buffer {
  const lines: string[] = [];
  if (hasHeader) lines.push(headers.map(h => encodeCsvField(h, delimiter)).join(delimiter));
  for (const row of rows) {
    lines.push(headers.map(h => encodeCsvField(row[h], delimiter)).join(delimiter));
  }
  return Buffer.from(lines.join('\n') + (lines.length ? '\n' : ''), 'utf8');
}

const snapshotCaptureOptionsSchema = z.discriminatedUnion('storageFormat', [
  z.strictObject({
    storageFormat: z.literal('csv'),
    delimiter: z.string().length(1),
    hasHeader: z.boolean(),
    encoding: z.enum(['utf8']),
  }),
  z.strictObject({
    storageFormat: z.literal('parquet'),
  }),
  z.strictObject({
    storageFormat: z.literal('ndjson'),
    parquetLocators: z.literal(true).optional(),
    verifiedHttpRows: z.number().int().nonnegative().optional(),
  }),
]);
type SnapshotCaptureOptions = z.infer<typeof snapshotCaptureOptionsSchema>;

/** RFC 4180 CSV parser preserving exact 1-based physical starting line numbers across multiline quoted fields and blank lines. */
export function parseCsvRecordsWithLines(content: string, delimiter = ','): { fields: string[]; startLine: number }[] {
  const rows: { fields: string[]; startLine: number }[] = [];
  let row: string[] = [];
  let field = '';
  let inQuotes = false;
  let sawQuoted = false;
  let line = 1;
  let recordStartLine = 1;
  let recordStarted = false;
  let i = 0;
  // Strip UTF-8 BOM if present
  if (content.charCodeAt(0) === 0xfeff) i = 1;
  while (i < content.length) {
    const ch = content[i]!;
    if (!recordStarted && ch !== '\r' && ch !== '\n') {
      recordStartLine = line;
      recordStarted = true;
    }
    if (inQuotes) {
      if (ch === '"') {
        if (content[i + 1] === '"') {
          field += '"';
          i += 2;
        } else {
          inQuotes = false;
          i += 1;
        }
      } else {
        if (ch === '\r') {
          field += ch;
          if (content[i + 1] === '\n') {
            field += '\n';
            i += 2;
          } else {
            i += 1;
          }
          line += 1;
        } else if (ch === '\n') {
          field += ch;
          i += 1;
          line += 1;
        } else {
          field += ch;
          i += 1;
        }
      }
      continue;
    }
    if (ch === '"' && field.length === 0) {
      inQuotes = true;
      sawQuoted = true;
      i += 1;
    } else if (ch === delimiter) {
      row.push(field);
      field = '';
      i += 1;
    } else if (ch === '\r' || ch === '\n') {
      row.push(field);
      field = '';
      if (row.length > 1 || row[0] !== '' || sawQuoted) {
        rows.push({ fields: row, startLine: recordStartLine });
      }
      row = [];
      sawQuoted = false;
      recordStarted = false;
      if (ch === '\r' && content[i + 1] === '\n') i += 2;
      else i += 1;
      line += 1;
    } else {
      field += ch;
      i += 1;
    }
  }
  if (inQuotes) throw new InvalidInput('Malformed CSV: unterminated quoted field');
  if (field.length > 0 || row.length > 0 || sawQuoted) {
    row.push(field);
    if (row.length > 1 || row[0] !== '' || sawQuoted) {
      rows.push({ fields: row, startLine: recordStartLine });
    }
  }
  return rows;
}

/** RFC 4180 CSV parser supporting quoted fields, escaped quotes (""), and CRLF/LF newlines. */
export function parseCsvRecords(content: string, delimiter = ','): string[][] {
  return parseCsvRecordsWithLines(content, delimiter).map(r => r.fields);
}

const ISO_TIMESTAMP_RE = /^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)?$/;

function classifyCsvValue(value: string): ProbedColumnType {
  const trimmed = value.trim();
  if (/^[+-]?\d+$/.test(trimmed)) {
    const num = Number(trimmed);
    if (Number.isSafeInteger(num)) return 'integer';
  }
  if (/^[+-]?(?:\d+\.\d+|\d+(?:\.\d+)?[eE][+-]?\d+)$/.test(trimmed)) {
    if (Number.isFinite(Number(trimmed))) return 'number';
  }
  if (/^(?:true|false)$/i.test(trimmed)) return 'boolean';
  if (ISO_TIMESTAMP_RE.test(trimmed) && !Number.isNaN(Date.parse(trimmed))) return 'timestamp';
  return 'string';
}

function widenType(current: ProbedColumnType | undefined, next: ProbedColumnType): ProbedColumnType {
  if (!current) return next;
  if (current === next) return current;
  if ((current === 'integer' && next === 'number') || (current === 'number' && next === 'integer')) return 'number';
  return 'string';
}

function probeCsvContent(content: string, delimiter: string, hasHeader: boolean): {
  schema: ProbedSchema;
  rowCount: number;
  rows: Record<string, unknown>[];
  lineNumbers: number[];
} {
  const parsed = parseCsvRecordsWithLines(content, delimiter);
  if (!parsed.length) {
    return { schema: { format: 'csv', columns: [] }, rowCount: 0, rows: [], lineNumbers: [] };
  }
  const headers = hasHeader
    ? parsed[0]!.fields.map((name, idx) => name.trim() || `column_${idx + 1}`)
    : parsed[0]!.fields.map((_, idx) => `column_${idx + 1}`);
  if (new Set(headers).size !== headers.length) {
    throw new InvalidInput('CSV header contains duplicate column names');
  }
  const dataRows = hasHeader ? parsed.slice(1) : parsed;
  const inferred: (ProbedColumnType | undefined)[] = headers.map(() => undefined);
  const nullable: boolean[] = headers.map(() => false);
  const objects: Record<string, unknown>[] = [];
  const lineNumbers: number[] = [];
  for (const entry of dataRows) {
    const rawRow = entry.fields;
    const record: Record<string, unknown> = {};
    for (let c = 0; c < headers.length; c++) {
      const cell = rawRow[c];
      if (cell === undefined || cell === '') {
        nullable[c] = true;
        record[headers[c]!] = null;
      } else {
        inferred[c] = widenType(inferred[c], classifyCsvValue(cell));
        record[headers[c]!] = cell;
      }
    }
    objects.push(record);
    lineNumbers.push(entry.startLine);
  }
  const columns: ProbedColumn[] = headers.map((name, idx) => ({
    name,
    type: inferred[idx] ?? 'string',
    nullable: nullable[idx]!,
  }));
  return { schema: { format: 'csv', columns }, rowCount: objects.length, rows: objects, lineNumbers };
}

interface StreamCsvOptions {
  delimiter: string;
  hasHeader: boolean;
  encoding?: BufferEncoding;
  maxRows?: number;
  maxRowsErrorPrefix?: string;
  collectRows?: boolean;
  sampleLimit?: number;
  captureRawBytes?: boolean;
  rowFilter?: (record: Record<string, unknown>, schemaColumns: ProbedColumn[]) => boolean;
}

interface StreamCsvResult {
  schema: ProbedSchema;
  rowCount: number;
  totalScannedRows: number;
  rows: Record<string, unknown>[];
  lineNumbers: number[];
  sampleRows: Record<string, unknown>[];
  rawBytes?: Buffer;
}

/**
 * Chunk-boundary-safe streaming RFC 4180 CSV parser bounded by `maxRows`.
 * Stops reading and destroys the file stream immediately once `maxRows` is exceeded,
 * preventing OOM when inspecting or capturing oversized CSV files.
 */
async function streamCsvFile(filePath: string, options: StreamCsvOptions): Promise<StreamCsvResult> {
  const delimiter = options.delimiter;
  const hasHeader = options.hasHeader;
  const collectRows = options.collectRows ?? false;
  const sampleLimit = options.sampleLimit ?? 0;
  const captureRawBytes = options.captureRawBytes ?? false;
  const maxRows = options.maxRows;
  const maxRowsErrorPrefix = options.maxRowsErrorPrefix ?? 'Snapshot';

  let headers: string[] | null = null;
  let inferred: (ProbedColumnType | undefined)[] = [];
  let nullable: boolean[] = [];
  const objects: Record<string, unknown>[] = [];
  const lineNumbers: number[] = [];
  const sampleRows: Record<string, unknown>[] = [];
  const rawChunks: Buffer[] = [];
  let rowCount = 0;
  let totalScannedRows = 0;

  let row: string[] = [];
  let field = '';
  let inQuotes = false;
  let pendingQuote = false;
  let pendingCR = false;
  let inQuotedCR = false;
  let sawQuoted = false;
  let line = 1;
  let recordStartLine = 1;
  let recordStarted = false;
  let isFirstChar = true;

  const emitRecord = (fields: string[], startLine: number) => {
    if (headers === null) {
      if (hasHeader) {
        headers = fields.map((name, idx) => name.trim() || `column_${idx + 1}`);
        if (new Set(headers).size !== headers.length) {
          throw new InvalidInput('CSV header contains duplicate column names');
        }
        inferred = headers.map(() => undefined);
        nullable = headers.map(() => false);
        return;
      }
      headers = fields.map((_, idx) => `column_${idx + 1}`);
      inferred = headers.map(() => undefined);
      nullable = headers.map(() => false);
    }

    totalScannedRows += 1;
    const record: Record<string, unknown> = {};
    for (let c = 0; c < headers.length; c++) {
      const cell = fields[c];
      if (cell === undefined || cell === '') {
        nullable[c] = true;
        record[headers[c]!] = null;
      } else {
        inferred[c] = widenType(inferred[c], classifyCsvValue(cell));
        record[headers[c]!] = cell;
      }
    }

    if (options.rowFilter) {
      const currentCols: ProbedColumn[] = headers.map((name, idx) => ({
        name,
        type: inferred[idx] ?? 'string',
        nullable: nullable[idx]!,
      }));
      if (!options.rowFilter(record, currentCols)) {
        return;
      }
    }

    rowCount += 1;
    if (maxRows !== undefined && rowCount > maxRows) {
      throw new Conflict(`${maxRowsErrorPrefix} exceeds maxRows limit (${maxRows})`);
    }
    if (collectRows) {
      objects.push(record);
      lineNumbers.push(startLine);
    }
    if (sampleLimit > 0 && sampleRows.length < sampleLimit) {
      sampleRows.push(record);
    }
  };

  const finishRecord = () => {
    row.push(field);
    field = '';
    if (row.length > 1 || row[0] !== '' || sawQuoted) {
      emitRecord(row, recordStartLine);
    }
    row = [];
    sawQuoted = false;
    recordStarted = false;
  };

  const feedText = (text: string) => {
    let i = 0;
    if (isFirstChar && text.length > 0) {
      isFirstChar = false;
      if (text.charCodeAt(0) === 0xfeff) i = 1;
    }
    while (i < text.length) {
      const ch = text[i]!;

      if (pendingCR) {
        pendingCR = false;
        if (ch === '\n') {
          i += 1;
          continue;
        }
      }

      if (inQuotedCR) {
        inQuotedCR = false;
        if (ch === '\n') {
          field += '\n';
          i += 1;
          continue;
        }
      }

      if (pendingQuote) {
        pendingQuote = false;
        if (ch === '"') {
          field += '"';
          i += 1;
          continue;
        }
        inQuotes = false;
        // Fall through to process `ch` in unquoted mode
      }

      if (!recordStarted && !inQuotes && ch !== '\r' && ch !== '\n') {
        recordStartLine = line;
        recordStarted = true;
      }

      if (inQuotes) {
        if (ch === '"') {
          pendingQuote = true;
          i += 1;
        } else if (ch === '\r') {
          field += '\r';
          line += 1;
          inQuotedCR = true;
          i += 1;
        } else if (ch === '\n') {
          field += '\n';
          line += 1;
          i += 1;
        } else {
          field += ch;
          i += 1;
        }
        continue;
      }

      if (ch === '"' && field.length === 0) {
        inQuotes = true;
        sawQuoted = true;
        i += 1;
      } else if (ch === delimiter) {
        row.push(field);
        field = '';
        i += 1;
      } else if (ch === '\r') {
        finishRecord();
        line += 1;
        pendingCR = true;
        i += 1;
      } else if (ch === '\n') {
        finishRecord();
        line += 1;
        i += 1;
      } else {
        field += ch;
        i += 1;
      }
    }
  };

  const stream = createReadStream(filePath, { highWaterMark: 64 * 1024 });
  const decoder = new StringDecoder(options.encoding ?? 'utf8');
  try {
    for await (const rawChunk of stream) {
      const buf = Buffer.isBuffer(rawChunk) ? rawChunk : Buffer.from(rawChunk);
      if (captureRawBytes) rawChunks.push(buf);
      feedText(decoder.write(buf));
    }
    const tail = decoder.end();
    if (tail) feedText(tail);
  } catch (error) {
    stream.destroy();
    throw error;
  }

  if (pendingQuote) {
    pendingQuote = false;
    inQuotes = false;
  }
  if (inQuotes) {
    throw new InvalidInput('Malformed CSV: unterminated quoted field');
  }
  if (field.length > 0 || row.length > 0 || sawQuoted) {
    finishRecord();
  }

  const columns: ProbedColumn[] = (headers ?? []).map((name, idx) => ({
    name,
    type: inferred[idx] ?? 'string',
    nullable: nullable[idx]!,
  }));
  return {
    schema: { format: 'csv', columns },
    rowCount,
    totalScannedRows,
    rows: objects,
    lineNumbers,
    sampleRows,
    ...(captureRawBytes ? { rawBytes: Buffer.concat(rawChunks) } : {}),
  };
}

function mapPgOidToColumnType(oid: number): ProbedColumnType {
  switch (oid) {
    case 16: return 'boolean'; // bool
    case 20: // int8
    case 21: // int2
    case 23: // int4
      return 'integer';
    case 700: // float4
    case 701: // float8
    case 1700: // numeric
      return 'number';
    case 1082: // date
    case 1114: // timestamp
    case 1184: // timestamptz
      return 'timestamp';
    case 114: // json
    case 3802: // jsonb
      return 'json';
    case 17: // bytea
      return 'binary';
    default:
      return 'string';
  }
}

const postgresSecretPayloadSchema = z.union([
  z.string().min(1),
  z.strictObject({
    user: z.string().min(1).max(128),
    password: z.string().max(4096),
  }),
]);

function normalizeHostForCompare(host: string): string {
  return host.trim().replace(/^\[|\]$/g, '').toLowerCase().replace(/\.+$/, '');
}

async function validatePostgresHost(
  host: string,
  allowLocalHttp: boolean,
  dnsLookup: DataConnectionDnsLookup,
  allowedPrivateHosts?: readonly string[],
): Promise<LookupAddress[]> {
  return resolveValidatedAddresses(host, allowLocalHttp, dnsLookup, 'postgres_readonly connection', allowedPrivateHosts);
}

async function withReadOnlyPostgres<T>(
  config: z.infer<typeof postgresReadOnlyConfigSchema>,
  secretRef: string,
  secrets: DataConnectionSecretResolver | undefined,
  options: {
    allowLocalHttp: boolean;
    allowedPrivateHosts?: readonly string[];
    dnsLookup?: DataConnectionDnsLookup;
  },
  fn: (client: pg.Client) => Promise<T>,
): Promise<T> {
  if (!secrets) {
    throw new PermissionDenied('postgres_readonly connection requires a configured secret resolver');
  }
  const dnsLookup = options.dnsLookup ?? defaultDnsLookup;
  const cleanHost = config.host.trim().replace(/^\[|\]$/g, '');
  const addresses = await validatePostgresHost(cleanHost, options.allowLocalHttp, dnsLookup, options.allowedPrivateHosts);
  const pinnedHost = addresses[0]!.address;
  const isLoopbackTarget = addresses.every(a => isLoopbackIp(a.address));
  const isAllowlistedPrivateTarget = isHostExplicitlyAllowedPrivate(cleanHost, options.allowedPrivateHosts);
  const allowPlaintextLoopback = options.allowLocalHttp && (isLoopbackTarget || isAllowlistedPrivateTarget);

  const rawSecret = await secrets.get(secretRef);
  let parsedJson: unknown;
  try {
    parsedJson = JSON.parse(rawSecret);
  } catch {
    parsedJson = rawSecret;
  }
  const secret = postgresSecretPayloadSchema.parse(parsedJson);
  let user: string;
  let password: string;
  let secretSslMode: string | null = null;
  if (typeof secret === 'string') {
    if (secret.startsWith('postgres://') || secret.startsWith('postgresql://')) {
      const parsedUrl = new URL(secret);
      const secretHost = normalizeHostForCompare(parsedUrl.hostname);
      const configHost = normalizeHostForCompare(cleanHost);
      const secretPort = parsedUrl.port ? Number(parsedUrl.port) : 5432;
      const secretDb = decodeURIComponent(parsedUrl.pathname.replace(/^\/+/, ''));
      if (!secretHost || secretHost !== configHost) {
        throw new InvalidInput('postgres_readonly config host must match secret URL host');
      }
      if (secretPort !== config.port) {
        throw new InvalidInput('postgres_readonly config port must match secret URL port');
      }
      if (secretDb && secretDb !== config.database) {
        throw new InvalidInput('postgres_readonly config database must match secret URL database');
      }
      secretSslMode = parsedUrl.searchParams.get('sslmode')?.trim().toLowerCase() ?? null;
      user = decodeURIComponent(parsedUrl.username);
      password = decodeURIComponent(parsedUrl.password);
    } else {
      throw new InvalidInput('postgres_readonly secret must be a JSON {user,password} object or postgres URL');
    }
  } else {
    user = secret.user;
    password = secret.password;
  }

  const secretRequiresSsl = Boolean(
    secretSslMode && (secretSslMode === 'require' || secretSslMode === 'verify-ca' || secretSslMode === 'verify-full'),
  );
  if (secretRequiresSsl && config.ssl === false) {
    throw new InvalidInput('postgres_readonly secret URL requires SSL; ssl: false is forbidden');
  }
  if (config.ssl === false && !allowPlaintextLoopback) {
    throw new InvalidInput(
      'postgres_readonly connections require SSL (ssl: false is only permitted for loopback targets when allowLocalHttp is enabled)',
    );
  }
  if (secretSslMode === 'disable' && !allowPlaintextLoopback) {
    throw new InvalidInput(
      'postgres_readonly connections require SSL (secret URL sslmode=disable is only permitted for loopback targets when allowLocalHttp is enabled)',
    );
  }
  const useSsl = config.ssl === true
    ? true
    : config.ssl === false
      ? false
      : secretRequiresSsl
        ? true
        : !allowPlaintextLoopback;

  const clientConfig: pg.ClientConfig = {
    host: pinnedHost,
    port: config.port,
    database: config.database,
    user,
    password,
    ssl: useSsl
      ? { rejectUnauthorized: true, ...(isIP(cleanHost) ? {} : { servername: cleanHost }) }
      : false,
    connectionTimeoutMillis: 5000,
  };
  const client = new pg.Client(clientConfig);
  await client.connect();
  try {
    await client.query('BEGIN TRANSACTION READ ONLY');
    await client.query(`SET LOCAL default_transaction_read_only = on`);
    await client.query(`SET LOCAL statement_timeout = ${config.statementTimeoutMs}`);
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    await client.end().catch(() => {});
  }
}

function buildPostgresSourceSql(config: z.infer<typeof postgresReadOnlyConfigSchema>): string {
  if (config.table) {
    return `SELECT * FROM ${quoteIdent(config.schema)}.${quoteIdent(config.table)}`;
  }
  return validateReadOnlySelectQuery(config.query!);
}

function expandIpv6(address: string): number[] | null {
  const lower = address.toLowerCase();
  // Handle IPv4-embedded suffix (e.g. ::ffff:127.0.0.1)
  const v4Match = lower.match(/^(.*):(\d+\.\d+\.\d+\.\d+)$/);
  let head = lower;
  let extraGroups: number[] = [];
  if (v4Match?.[1] !== undefined && v4Match[2]) {
    const octets = v4Match[2].split('.').map(Number);
    if (octets.length !== 4 || octets.some(n => !Number.isInteger(n) || n < 0 || n > 255)) return null;
    head = v4Match[1] || '::';
    extraGroups = [(octets[0]! << 8) | octets[1]!, (octets[2]! << 8) | octets[3]!];
  }
  const halves = head.split('::');
  if (halves.length > 2) return null;
  const parsePart = (part: string) => (part ? part.split(':').map(h => parseInt(h, 16)) : []);
  const left = parsePart(halves[0] ?? '');
  const right = halves.length === 2 ? parsePart(halves[1] ?? '') : [];
  if ([...left, ...right].some(n => Number.isNaN(n) || n < 0 || n > 0xffff)) return null;
  const target = 8 - extraGroups.length;
  if (halves.length === 1) {
    if (left.length !== target) return null;
    return [...left, ...extraGroups];
  }
  const zeros = target - left.length - right.length;
  if (zeros < 0) return null;
  return [...left, ...Array<number>(zeros).fill(0), ...right, ...extraGroups];
}

function isPrivateOrLoopbackIp(address: string): boolean {
  const family = isIP(address);
  if (family === 4) {
    const parts = address.split('.').map(Number);
    const [a, b] = parts as [number, number];
    if (a === 0 || a === 10 || a === 127 || a >= 224) return true;
    if (a === 169 && b === 254) return true;
    if (a === 172 && b >= 16 && b <= 31) return true;
    if (a === 192 && b === 168) return true;
    if (a === 100 && b >= 64 && b <= 127) return true;
    return false;
  }
  if (family === 6) {
    const groups = expandIpv6(address);
    if (!groups) return true;
    const isZeroPrefix = (count: number) => groups.slice(0, count).every(g => g === 0);
    // Unspecified (::) and loopback (::1)
    if (isZeroPrefix(7) && (groups[7] === 0 || groups[7] === 1)) return true;
    // IPv4-mapped (::ffff:0:0/96) and IPv4-compatible (::/96)
    if ((isZeroPrefix(5) && groups[5] === 0xffff) || isZeroPrefix(6)) {
      const a = (groups[6]! >> 8) & 0xff;
      const b = groups[6]! & 0xff;
      const c = (groups[7]! >> 8) & 0xff;
      const d = groups[7]! & 0xff;
      return isPrivateOrLoopbackIp(`${a}.${b}.${c}.${d}`);
    }
    // NAT64 well-known prefix (64:ff9b::/96)
    if (groups[0] === 0x0064 && groups[1] === 0xff9b && groups.slice(2, 6).every(g => g === 0)) {
      const a = (groups[6]! >> 8) & 0xff;
      const b = groups[6]! & 0xff;
      const c = (groups[7]! >> 8) & 0xff;
      const d = groups[7]! & 0xff;
      return isPrivateOrLoopbackIp(`${a}.${b}.${c}.${d}`);
    }
    // Unique local (fc00::/7), link-local (fe80::/10), site-local (fec0::/10), multicast (ff00::/8)
    if (
      (groups[0]! & 0xfe00) === 0xfc00 ||
      (groups[0]! & 0xffc0) === 0xfe80 ||
      (groups[0]! & 0xffc0) === 0xfec0 ||
      (groups[0]! & 0xff00) === 0xff00
    ) {
      return true;
    }
    return false;
  }
  return true;
}

function isLoopbackIp(address: string): boolean {
  const family = isIP(address);
  if (family === 4) {
    const firstOctet = Number(address.split('.')[0]);
    return firstOctet === 127;
  }
  if (family === 6) {
    const groups = expandIpv6(address);
    if (!groups) return false;
    const isZeroPrefix = (count: number) => groups.slice(0, count).every(g => g === 0);
    // Strict IPv6 loopback (::1)
    if (isZeroPrefix(7) && groups[7] === 1) return true;
    // IPv4-mapped IPv6 loopback (::ffff:127.0.0.0/104)
    if (isZeroPrefix(5) && groups[5] === 0xffff) {
      const a = (groups[6]! >> 8) & 0xff;
      return a === 127;
    }
    return false;
  }
  return false;
}

function isLoopbackHostname(cleanHost: string): boolean {
  const normalized = cleanHost.toLowerCase().replace(/\.+$/, '');
  return normalized === 'localhost' || normalized.endsWith('.localhost');
}

function isDisallowedIp(address: string, allowLoopback: boolean): boolean {
  if (!isPrivateOrLoopbackIp(address)) return false;
  return !(allowLoopback && isLoopbackIp(address));
}

const FORBIDDEN_HTTP_HEADERS = new Set(['host', 'content-length', 'transfer-encoding', 'connection', 'proxy-authorization']);

export function validateHttpJsonUrlBase(rawUrl: string, allowLocalHttp: boolean): URL {
  const parsed = new URL(rawUrl);
  const cleanHost = parsed.hostname.replace(/^\[|\]$/g, '');
  const normalizedHost = cleanHost.toLowerCase().replace(/\.+$/, '');
  const ipFamily = isIP(cleanHost);
  const hostIsLoopback = isLoopbackHostname(cleanHost) || (ipFamily !== 0 && isLoopbackIp(cleanHost));

  if (parsed.protocol !== 'https:' && !(allowLocalHttp && parsed.protocol === 'http:' && hostIsLoopback)) {
    throw new InvalidInput('http_json connection URL must use https://');
  }
  if (parsed.username || parsed.password) {
    throw new InvalidInput('http_json connection URL must not embed credentials; use secretRef');
  }
  if (normalizedHost.endsWith('.local')) {
    throw new InvalidInput('http_json connection cannot target localhost or local domains');
  }
  if (!allowLocalHttp && isLoopbackHostname(cleanHost)) {
    throw new InvalidInput('http_json connection cannot target localhost or local domains');
  }
  if (ipFamily && isDisallowedIp(cleanHost, allowLocalHttp)) {
    throw new InvalidInput(
      allowLocalHttp
        ? 'http_json connection cannot target non-loopback private or link-local IP addresses'
        : 'http_json connection cannot target private or loopback IP addresses',
    );
  }
  return parsed;
}

function isAlwaysBlockedIp(address: string): boolean {
  if (isLoopbackIp(address)) return false;
  const family = isIP(address);
  if (family === 4) {
    const [a, b] = address.split('.').map(Number) as [number, number];
    if (a === 0 || a >= 224) return true;
    if (a === 169 && b === 254) return true; // link-local & cloud metadata (169.254.169.254)
    return false;
  }
  if (family === 6) {
    const groups = expandIpv6(address);
    if (!groups) return true;
    const isZeroPrefix = (count: number) => groups.slice(0, count).every(g => g === 0);
    if (isZeroPrefix(8)) return true; // ::
    if ((isZeroPrefix(5) && groups[5] === 0xffff) || isZeroPrefix(6)) {
      const a = (groups[6]! >> 8) & 0xff;
      const b = groups[6]! & 0xff;
      const c = (groups[7]! >> 8) & 0xff;
      const d = groups[7]! & 0xff;
      return isAlwaysBlockedIp(`${a}.${b}.${c}.${d}`);
    }
    if (groups[0] === 0x0064 && groups[1] === 0xff9b && groups.slice(2, 6).every(g => g === 0)) {
      const a = (groups[6]! >> 8) & 0xff;
      const b = groups[6]! & 0xff;
      const c = (groups[7]! >> 8) & 0xff;
      const d = groups[7]! & 0xff;
      return isAlwaysBlockedIp(`${a}.${b}.${c}.${d}`);
    }
    if ((groups[0]! & 0xffc0) === 0xfe80 || (groups[0]! & 0xffc0) === 0xfec0 || (groups[0]! & 0xff00) === 0xff00) {
      return true;
    }
    return false;
  }
  return true;
}

function isHostExplicitlyAllowedPrivate(cleanHost: string, allowedPrivateHosts?: readonly string[]): boolean {
  if (!allowedPrivateHosts?.length) return false;
  const normalized = normalizeHostForCompare(cleanHost);
  if (!normalized || normalized.endsWith('.local')) return false;
  return allowedPrivateHosts.some(entry => normalizeHostForCompare(entry) === normalized);
}

export async function resolveValidatedAddresses(
  hostname: string,
  allowLocalHttp: boolean,
  dnsLookup: DataConnectionDnsLookup,
  label = 'http_json connection',
  allowedPrivateHosts?: readonly string[],
): Promise<LookupAddress[]> {
  const cleanHost = hostname.replace(/^\[|\]$/g, '');
  const normalizedHost = cleanHost.toLowerCase().replace(/\.+$/, '');
  if (normalizedHost.endsWith('.local')) {
    throw new InvalidInput(`${label} cannot target localhost or local domains`);
  }
  const explicitlyAllowedPrivate = isHostExplicitlyAllowedPrivate(cleanHost, allowedPrivateHosts);
  const loopbackHost = isLoopbackHostname(cleanHost);
  if (!allowLocalHttp && loopbackHost) {
    throw new InvalidInput(`${label} cannot target localhost or local domains`);
  }
  const ipFamily = isIP(cleanHost);
  if (ipFamily) {
    if (explicitlyAllowedPrivate && !isAlwaysBlockedIp(cleanHost)) {
      return [{ address: cleanHost, family: ipFamily }];
    }
    if (isDisallowedIp(cleanHost, allowLocalHttp)) {
      throw new InvalidInput(
        allowLocalHttp
          ? `${label} cannot target non-loopback private or link-local IP addresses`
          : `${label} cannot target private or loopback IP addresses`,
      );
    }
    return [{ address: cleanHost, family: ipFamily }];
  }
  const records = await dnsLookup(cleanHost);
  if (!records.length) {
    throw new InvalidInput(`${label} host did not resolve to any IP address`);
  }
  if (loopbackHost) {
    // Even when allowLocalHttp is enabled, localhost must only resolve to loopback addresses (never metadata/RFC1918/external hijack).
    if (records.some(r => !isLoopbackIp(r.address))) {
      throw new InvalidInput(`${label} localhost resolved to a non-loopback IP address`);
    }
    return records;
  }
  if (explicitlyAllowedPrivate) {
    // Operator-allowlisted private hosts may resolve to RFC1918/ULA/loopback, but link-local & cloud metadata IPs remain strictly blocked.
    if (records.some(r => isAlwaysBlockedIp(r.address))) {
      throw new InvalidInput(`${label} host resolved to a link-local or metadata IP address`);
    }
    return records;
  }
  // Non-loopback hostnames must NEVER resolve to loopback, RFC1918, link-local, or cloud metadata IPs — even when allowLocalHttp is true!
  if (records.some(r => isPrivateOrLoopbackIp(r.address))) {
    throw new InvalidInput(`${label} host resolved to a private or loopback IP address`);
  }
  return records;
}

async function validateHttpJsonUrl(
  rawUrl: string,
  allowLocalHttp: boolean,
  dnsLookup: DataConnectionDnsLookup = defaultDnsLookup,
): Promise<URL> {
  const parsed = validateHttpJsonUrlBase(rawUrl, allowLocalHttp);
  await resolveValidatedAddresses(parsed.hostname, allowLocalHttp, dnsLookup);
  return parsed;
}

function inferJsonValueType(value: unknown): ProbedColumnType {
  if (value === null || value === undefined) return 'unknown';
  if (typeof value === 'boolean') return 'boolean';
  if (typeof value === 'number') return Number.isInteger(value) ? 'integer' : 'number';
  if (typeof value === 'string') {
    if (/^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)?$/.test(value)) {
      return 'timestamp';
    }
    return 'string';
  }
  return 'json';
}

function mergeProbedTypes(a: ProbedColumnType, b: ProbedColumnType): ProbedColumnType {
  if (a === 'unknown') return b;
  if (b === 'unknown' || a === b) return a;
  if ((a === 'integer' && b === 'number') || (a === 'number' && b === 'integer')) return 'number';
  return 'string';
}

function probeJsonRows(rows: Record<string, unknown>[]): ProbedSchema {
  const order: string[] = [];
  const types = new Map<string, ProbedColumnType>();
  const nullable = new Map<string, boolean>();
  for (const row of rows) {
    for (const key of Object.keys(row)) {
      if (!types.has(key)) {
        order.push(key);
        types.set(key, 'unknown');
        nullable.set(key, false);
      }
    }
  }
  for (const row of rows) {
    for (const key of order) {
      const value = row[key];
      if (value === null || value === undefined) {
        nullable.set(key, true);
      } else {
        types.set(key, mergeProbedTypes(types.get(key)!, inferJsonValueType(value)));
      }
    }
  }
  return {
    format: 'json',
    columns: order.map(name => ({
      name,
      type: types.get(name) ?? 'unknown',
      nullable: nullable.get(name) ?? true,
    })),
  };
}

function valueAtHttpPath(payload: unknown, path: string): unknown {
  let item = payload;
  for (const key of path.split('.')) {
    if (!item || typeof item !== 'object' || Array.isArray(item) || !Object.hasOwn(item, key)) return undefined;
    item = Reflect.get(item, key);
  }
  return item;
}

function extractItemsAtPath(payload: unknown, itemsPath?: string): Record<string, unknown>[] {
  const target = itemsPath ? valueAtHttpPath(payload, itemsPath) : payload;
  if (!Array.isArray(target)) {
    throw new Conflict('http_json response must be a JSON array (or specify itemsPath pointing to an array)');
  }
  const rows: Record<string, unknown>[] = [];
  for (const item of target) {
    if (!item || typeof item !== 'object' || Array.isArray(item)) {
      throw new Conflict('http_json items must be JSON objects');
    }
    rows.push(item as Record<string, unknown>);
  }
  return rows;
}

const MAX_ERROR_BODY_BYTES = 64 * 1024;

export class HttpJsonUpstreamError extends Conflict {
  readonly httpStatus: number;
  readonly failClosedHeader: boolean;
  readonly failClosedBody: boolean;
  readonly upstreamCode: string | null;
  readonly upstreamMessage: string | null;

  constructor(
    message: string,
    info: {
      httpStatus: number;
      failClosedHeader: boolean;
      failClosedBody: boolean;
      upstreamCode?: string | null;
      upstreamMessage?: string | null;
    },
  ) {
    super(message);
    this.httpStatus = info.httpStatus;
    this.failClosedHeader = info.failClosedHeader;
    this.failClosedBody = info.failClosedBody;
    this.upstreamCode = info.upstreamCode ?? null;
    this.upstreamMessage = info.upstreamMessage ?? null;
  }
}

function isFailClosedHeaderValue(raw: string | string[] | undefined | null): boolean {
  if (raw === undefined || raw === null) return false;
  const entries = Array.isArray(raw) ? raw : [raw];
  return entries.some(entry =>
    entry.split(',').some(part => {
      const normalized = part.trim().toLowerCase();
      return normalized === 'true' || normalized === '1';
    }),
  );
}

function extractFailClosedFromJson(parsed: unknown): {
  failClosedBody: boolean;
  upstreamCode: string | null;
  upstreamMessage: string | null;
} {
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    return { failClosedBody: false, upstreamCode: null, upstreamMessage: null };
  }
  const obj = parsed as Record<string, unknown>;
  const failClosedBody = obj.failClosed === true;
  const upstreamCode = typeof obj.code === 'string' && obj.code.trim().length > 0 ? obj.code.trim() : null;
  const upstreamMessage = typeof obj.message === 'string' && obj.message.trim().length > 0 ? obj.message.trim() : null;
  return { failClosedBody, upstreamCode, upstreamMessage };
}

function parseFailClosedBodyText(rawText: string): {
  failClosedBody: boolean;
  upstreamCode: string | null;
  upstreamMessage: string | null;
} {
  const trimmed = rawText.trim();
  if (!trimmed || !trimmed.startsWith('{')) {
    return { failClosedBody: false, upstreamCode: null, upstreamMessage: null };
  }
  try {
    return extractFailClosedFromJson(JSON.parse(trimmed));
  } catch {
    return { failClosedBody: false, upstreamCode: null, upstreamMessage: null };
  }
}

/**
 * Unified non-2xx signal classification shared by native `pinnedHttpGet` and custom `fetchWithCustomClient`.
 * Redirects (3xx) are never followed; when neither `X-Foundry-Fail-Closed` nor a strict JSON
 * `{"failClosed": true}` body is present, 3xx rejects as a plain `Conflict` without mis-pausing schedules.
 */
function buildNon2xxUpstreamError(
  statusCode: number,
  failClosedHeader: boolean,
  bodyText: string,
): Conflict {
  const parsed = parseFailClosedBodyText(bodyText);
  if (statusCode >= 300 && statusCode < 400 && !failClosedHeader && !parsed.failClosedBody) {
    return new Conflict('http_json upstream redirects are forbidden');
  }
  return new HttpJsonUpstreamError(`http_json upstream returned HTTP ${statusCode}`, {
    httpStatus: statusCode,
    failClosedHeader,
    failClosedBody: parsed.failClosedBody,
    upstreamCode: parsed.upstreamCode,
    upstreamMessage: parsed.upstreamMessage,
  });
}

type HttpJsonRawResponse = {
  statusCode: number;
  body: Buffer;
  contentType: string;
  wholeResponse: boolean;
  failClosedHeader: boolean;
};

function isWholeHttpResponse(status: number, contentRange: string | string[] | undefined | null, link: string | string[] | undefined | null) {
  // Only successful non-range exports can attest completeness. Reject pagination links conservatively.
  return status === 200 && !contentRange && !/;\s*rel\s*=\s*(?:"[^"]*\bnext\b[^"]*"|next\b)/i.test(Array.isArray(link) ? link.join(',') : link ?? '');
}

async function pinnedHttpGet(
  url: URL,
  headers: Record<string, string>,
  options: {
    timeoutMs: number;
    maxBytes: number;
    allowLocalHttp: boolean;
    dnsLookup: DataConnectionDnsLookup;
  },
): Promise<HttpJsonRawResponse> {
  const cleanHost = url.hostname.replace(/^\[|\]$/g, '');
  const transport = url.protocol === 'https:' ? https : http;
  const customLookup: LookupFunction = (hostname, lookupOpts, cb) => {
    const opts = typeof lookupOpts === 'number' ? { family: lookupOpts } : lookupOpts;
    resolveValidatedAddresses(hostname, options.allowLocalHttp, options.dnsLookup).then(records => {
      const filtered = opts.family && opts.family !== 0
        ? records.filter(r => r.family === opts.family)
        : records;
      if (!filtered.length) {
        cb(new InvalidInput('http_json connection host did not resolve to a compatible IP address') as NodeJS.ErrnoException, '', 4);
        return;
      }
      if (opts.all) {
        (cb as (err: NodeJS.ErrnoException | null, addresses: LookupAddress[]) => void)(null, filtered);
      } else {
        cb(null, filtered[0]!.address, filtered[0]!.family);
      }
    }, err => {
      cb(err as NodeJS.ErrnoException, '', 4);
    });
  };

  return new Promise<HttpJsonRawResponse>((resolvePromise, rejectPromise) => {
    let settled = false;
    const finish = (err?: unknown, result?: HttpJsonRawResponse) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (err !== undefined) rejectPromise(err);
      else resolvePromise(result!);
    };

    const reqOptions: https.RequestOptions = {
      protocol: url.protocol,
      hostname: cleanHost,
      port: url.port ? Number(url.port) : undefined,
      path: `${url.pathname}${url.search}`,
      method: 'GET',
      headers,
      agent: false,
      lookup: customLookup,
      ...(url.protocol === 'https:'
        ? {
            rejectUnauthorized: true,
            ...(isIP(cleanHost) ? {} : { servername: cleanHost }),
          }
        : {}),
    };

    let activeUpstreamError: (() => Conflict) | undefined;

    const req = transport.request(reqOptions, res => {
      const statusCode = res.statusCode ?? 0;
      const failClosedHeader = isFailClosedHeaderValue(res.headers['x-foundry-fail-closed']);
      if (statusCode < 200 || statusCode >= 300) {
        const errByteLimit = Math.min(options.maxBytes, MAX_ERROR_BODY_BYTES);
        const errChunks: Buffer[] = [];
        let errTotal = 0;
        const errEncRaw = res.headers['content-encoding'];
        const errEnc = (Array.isArray(errEncRaw) ? errEncRaw.join(',') : (errEncRaw ?? '')).trim().toLowerCase();
        const buildUpstreamError = () => {
          let rawBuf = Buffer.concat(errChunks);
          if (rawBuf.byteLength > 0 && errEnc && errEnc !== 'identity') {
            try {
              if (errEnc === 'gzip' || errEnc === 'x-gzip') {
                rawBuf = gunzipSync(rawBuf, { maxOutputLength: errByteLimit });
              } else if (errEnc === 'deflate') {
                rawBuf = inflateSync(rawBuf, { maxOutputLength: errByteLimit });
              } else if (errEnc === 'br') {
                rawBuf = brotliDecompressSync(rawBuf, { maxOutputLength: errByteLimit });
              }
            } catch {
              rawBuf = Buffer.alloc(0);
            }
          }
          return buildNon2xxUpstreamError(statusCode, failClosedHeader, rawBuf.toString('utf8'));
        };
        activeUpstreamError = buildUpstreamError;
        const rejectUpstream = () => {
          finish(buildUpstreamError());
          if (!res.destroyed) res.destroy();
          if (!req.destroyed) req.destroy();
        };
        res.on('data', (chunk: Buffer | string) => {
          if (settled) return;
          const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
          if (errTotal < errByteLimit) {
            const remaining = errByteLimit - errTotal;
            errChunks.push(buf.byteLength <= remaining ? buf : buf.subarray(0, remaining));
            errTotal += Math.min(buf.byteLength, remaining);
          }
          if (errTotal >= errByteLimit) {
            rejectUpstream();
          }
        });
        res.on('end', () => {
          rejectUpstream();
        });
        res.on('aborted', () => {
          rejectUpstream();
        });
        res.on('error', () => {
          rejectUpstream();
        });
        return;
      }
      const chunks: Buffer[] = [];
      if (failClosedHeader) {
        activeUpstreamError = () => {
          const parsed = parseFailClosedBodyText(Buffer.concat(chunks).toString('utf8'));
          return new HttpJsonUpstreamError(
            parsed.upstreamMessage
              ? `http_json upstream signaled fail-closed (HTTP ${statusCode}): ${parsed.upstreamMessage}`
              : `http_json upstream signaled fail-closed (HTTP ${statusCode})`,
            {
              httpStatus: statusCode,
              failClosedHeader: true,
              failClosedBody: parsed.failClosedBody,
              upstreamCode: parsed.upstreamCode,
              upstreamMessage: parsed.upstreamMessage,
            },
          );
        };
      }
      const rawEncoding = res.headers['content-encoding'];
      const encodings = (Array.isArray(rawEncoding) ? rawEncoding.join(',') : (rawEncoding ?? ''))
        .split(',')
        .map(v => v.trim().toLowerCase())
        .filter(v => v.length > 0 && v !== 'identity');
      if (encodings.length > 3) {
        finish(activeUpstreamError ? activeUpstreamError() : new Conflict('http_json response has too many Content-Encoding layers'));
        res.destroy();
        req.destroy();
        return;
      }

      const activeStreams: Readable[] = [res];
      const destroyAll = () => {
        for (const stream of activeStreams) {
          if (!stream.destroyed) stream.destroy();
        }
        if (!req.destroyed) req.destroy();
      };

      let outputStream: Readable = res;
      for (const enc of [...encodings].reverse()) {
        let decoder: Readable & NodeJS.WritableStream;
        if (enc === 'gzip' || enc === 'x-gzip') {
          decoder = createGunzip();
        } else if (enc === 'deflate') {
          decoder = createInflate();
        } else if (enc === 'br') {
          decoder = createBrotliDecompress();
        } else {
          finish(activeUpstreamError ? activeUpstreamError() : new Conflict(`Unsupported http_json Content-Encoding "${enc}"`));
          destroyAll();
          return;
        }
        activeStreams.push(decoder);
        decoder.on('error', err => {
          finish(activeUpstreamError ? activeUpstreamError() : new Conflict(`Failed to decompress http_json response: ${err.message}`));
          destroyAll();
        });
        outputStream = outputStream.pipe(decoder);
      }

      let wireTotal = 0;
      if (encodings.length > 0) {
        res.on('data', (chunk: Buffer | string) => {
          if (settled) return;
          wireTotal += Buffer.isBuffer(chunk) ? chunk.byteLength : Buffer.byteLength(chunk);
          if (wireTotal > options.maxBytes) {
            finish(activeUpstreamError ? activeUpstreamError() : new Conflict(`http_json response exceeded maxBytes limit (${options.maxBytes})`));
            destroyAll();
          }
        });
      }

      let total = 0;
      outputStream.on('data', (chunk: Buffer | string) => {
        if (settled) return;
        const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
        total += buf.byteLength;
        if (total > options.maxBytes) {
          finish(activeUpstreamError ? activeUpstreamError() : new Conflict(`http_json response exceeded maxBytes limit (${options.maxBytes})`));
          destroyAll();
          return;
        }
        chunks.push(buf);
      });
      outputStream.on('end', () => {
        if (!res.complete) {
          finish(activeUpstreamError ? activeUpstreamError() : new Conflict('http_json upstream terminated response prematurely'));
          return;
        }
        const rawCt = res.headers['content-type'];
        const contentType = Array.isArray(rawCt) ? rawCt.join(', ') : (rawCt ?? '');
        finish(undefined, {
          statusCode,
          body: Buffer.concat(chunks),
          contentType,
          wholeResponse: isWholeHttpResponse(statusCode, res.headers['content-range'], res.headers.link),
          failClosedHeader,
        });
      });
      res.on('aborted', () => {
        finish(activeUpstreamError ? activeUpstreamError() : new Conflict('http_json upstream aborted response'));
        destroyAll();
      });
      res.on('error', err => {
        finish(
          activeUpstreamError
            ? activeUpstreamError()
            : err instanceof InvalidInput || err instanceof Conflict
              ? err
              : new Conflict(`http_json upstream error: ${err.message}`),
        );
        destroyAll();
      });
    });

    const timer = setTimeout(() => {
      const err = activeUpstreamError
        ? activeUpstreamError()
        : new Conflict(`http_json upstream timed out after ${options.timeoutMs}ms`);
      finish(err);
      req.destroy(err);
    }, options.timeoutMs);
    timer.unref();

    req.on('error', err => {
      finish(
        activeUpstreamError
          ? activeUpstreamError()
          : err instanceof InvalidInput || err instanceof Conflict
            ? err
            : new Conflict(`http_json upstream request failed: ${err.message}`),
      );
    });
    req.end();
  });
}

async function fetchWithCustomClient(
  url: URL,
  headers: Record<string, string>,
  config: z.output<typeof httpJsonConfigSchema>,
  httpFetch: typeof fetch,
): Promise<HttpJsonRawResponse> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), config.timeoutMs);
  timer.unref();
  let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
  let completed = false;
  try {
    const response = await httpFetch(url.toString(), {
      method: 'GET',
      headers,
      redirect: 'manual',
      signal: controller.signal,
    });
    if (response.redirected || response.type === 'opaqueredirect') {
      await response.body?.cancel().catch(() => {});
      throw new Conflict('http_json upstream redirects are forbidden');
    }
    const failClosedHeader = isFailClosedHeaderValue(response.headers.get('x-foundry-fail-closed'));
    if (!response.ok) {
      const errByteLimit = Math.min(config.maxBytes, MAX_ERROR_BODY_BYTES);
      const errChunks: Buffer[] = [];
      let errTotal = 0;
      try {
        reader = response.body?.getReader();
        if (reader) {
          while (errTotal < errByteLimit) {
            const { done, value } = await reader.read();
            if (done) break;
            const remaining = errByteLimit - errTotal;
            const slice = value.byteLength <= remaining ? value : value.subarray(0, remaining);
            errChunks.push(Buffer.from(slice));
            errTotal += slice.byteLength;
          }
          await reader.cancel().catch(() => {});
        } else {
          const buf = Buffer.from(await response.arrayBuffer());
          errChunks.push(buf.byteLength <= errByteLimit ? buf : buf.subarray(0, errByteLimit));
        }
      } catch {
        // Ignore error-body read failures; buildNon2xxUpstreamError still honors status & headers.
      }
      throw buildNon2xxUpstreamError(response.status, failClosedHeader, Buffer.concat(errChunks).toString('utf8'));
    }
    reader = response.body?.getReader();
    const chunks: Buffer[] = [];
    let total = 0;
    try {
      if (reader) {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          total += value.byteLength;
          if (total > config.maxBytes) {
            controller.abort();
            await reader.cancel().catch(() => {});
            throw new Conflict(`http_json response exceeded maxBytes limit (${config.maxBytes})`);
          }
          chunks.push(Buffer.from(value));
        }
      } else {
        const buf = Buffer.from(await response.arrayBuffer());
        if (buf.byteLength > config.maxBytes) {
          controller.abort();
          throw new Conflict(`http_json response exceeded maxBytes limit (${config.maxBytes})`);
        }
        chunks.push(buf);
      }
    } catch (err) {
      if (failClosedHeader) {
        const parsed = parseFailClosedBodyText(Buffer.concat(chunks).toString('utf8'));
        throw new HttpJsonUpstreamError(
          parsed.upstreamMessage
            ? `http_json upstream signaled fail-closed (HTTP ${response.status}): ${parsed.upstreamMessage}`
            : `http_json upstream signaled fail-closed (HTTP ${response.status})`,
          {
            httpStatus: response.status,
            failClosedHeader: true,
            failClosedBody: parsed.failClosedBody,
            upstreamCode: parsed.upstreamCode,
            upstreamMessage: parsed.upstreamMessage,
          },
        );
      }
      throw err;
    }
    completed = true;
    return {
      statusCode: response.status,
      body: Buffer.concat(chunks),
      contentType: response.headers.get('content-type') ?? '',
      wholeResponse: isWholeHttpResponse(response.status, response.headers.get('content-range'), response.headers.get('link')),
      failClosedHeader,
    };
  } finally {
    clearTimeout(timer);
    if (!completed) {
      controller.abort();
      await reader?.cancel().catch(() => {});
    }
  }
}

async function fetchHttpJsonRows(
  config: z.output<typeof httpJsonConfigSchema>,
  secretRef: string | null,
  secrets: DataConnectionSecretResolver | undefined,
  options: {
    allowLocalHttp: boolean;
    httpFetch?: typeof fetch;
    dnsLookup?: DataConnectionDnsLookup;
    watermarkFrom?: string | null;
    watermarkTo?: string | null;
    maxRows?: number;
  },
): Promise<{ rows: Record<string, unknown>[]; schema: ProbedSchema; verifiedHttpRows?: number }> {
  const dnsLookup = options.dnsLookup ?? defaultDnsLookup;
  // When using the default pinned client, DNS validation executes directly inside the connect-time socket lookup
  // so there is no second resolution vulnerable to DNS rebinding. Custom fetch implementations still run preflight.
  const url = options.httpFetch
    ? await validateHttpJsonUrl(config.url, options.allowLocalHttp, dnsLookup)
    : validateHttpJsonUrlBase(config.url, options.allowLocalHttp);
  if (config.watermarkParam && options.watermarkFrom) {
    url.searchParams.set(config.watermarkParam, options.watermarkFrom);
  }
  if (config.watermarkToParam && options.watermarkTo) {
    url.searchParams.set(config.watermarkToParam, options.watermarkTo);
  }
  const headers: Record<string, string> = { Accept: 'application/json, application/x-ndjson' };
  for (const [key, value] of Object.entries(config.headers ?? {})) {
    if (FORBIDDEN_HTTP_HEADERS.has(key.toLowerCase())) {
      throw new InvalidInput(`Header "${key}" is forbidden on http_json connections`);
    }
    headers[key] = value;
  }
  if (secretRef) {
    if (!secrets) {
      throw new Conflict('Data connection secret resolver is not configured for http_json secretRef');
    }
    const secret = await secrets.get(secretRef);
    headers[config.authHeader] = `${config.authPrefix}${secret}`;
  }
  const { statusCode, body, contentType, wholeResponse, failClosedHeader } = options.httpFetch
    ? await fetchWithCustomClient(url, headers, config, options.httpFetch)
    : await pinnedHttpGet(url, headers, {
        timeoutMs: config.timeoutMs,
        maxBytes: config.maxBytes,
        allowLocalHttp: options.allowLocalHttp,
        dnsLookup,
      });
  const rawText = body.toString('utf8').trim();
  // Treat X-Foundry-Fail-Closed as an independent fail-closed signal BEFORE requiring valid JSON,
  // parsing any optional diagnostic JSON body best-effort so HTML / malformed bodies still pause cleanly.
  if (failClosedHeader) {
    const signal = parseFailClosedBodyText(rawText);
    throw new HttpJsonUpstreamError(
      signal.upstreamMessage
        ? `http_json upstream signaled fail-closed (HTTP ${statusCode}): ${signal.upstreamMessage}`
        : `http_json upstream signaled fail-closed (HTTP ${statusCode})`,
      {
        httpStatus: statusCode,
        failClosedHeader: true,
        failClosedBody: signal.failClosedBody,
        upstreamCode: signal.upstreamCode,
        upstreamMessage: signal.upstreamMessage,
      },
    );
  }
  if (!rawText) {
    return { rows: [], schema: { format: 'json', columns: [] } };
  }
  let rows: Record<string, unknown>[];
  let envelope: unknown;
  const checkEnvelopeFailClosed = (parsed: unknown) => {
    const signal = extractFailClosedFromJson(parsed);
    if (signal.failClosedBody) {
      throw new HttpJsonUpstreamError(
        signal.upstreamMessage
          ? `http_json upstream signaled fail-closed (HTTP ${statusCode}): ${signal.upstreamMessage}`
          : `http_json upstream signaled fail-closed (HTTP ${statusCode})`,
        {
          httpStatus: statusCode,
          failClosedHeader: false,
          failClosedBody: true,
          upstreamCode: signal.upstreamCode,
          upstreamMessage: signal.upstreamMessage,
        },
      );
    }
  };
  if (!config.itemsPath && (contentType.includes('ndjson') || (!rawText.startsWith('[') && !rawText.startsWith('{')) || (rawText.startsWith('{') && rawText.includes('\n')))) {
    let parsedAsSingleJson = false;
    let parsedSingle: unknown;
    try {
      parsedSingle = JSON.parse(rawText);
      parsedAsSingleJson = true;
    } catch {
      parsedAsSingleJson = false;
    }
    if (parsedAsSingleJson) {
      checkEnvelopeFailClosed(parsedSingle);
      if (contentType.includes('ndjson') && parsedSingle && typeof parsedSingle === 'object' && !Array.isArray(parsedSingle)) {
        rows = [parsedSingle as Record<string, unknown>];
      } else {
        rows = extractItemsAtPath(parsedSingle, config.itemsPath);
      }
    } else {
      rows = rawText.split(/\r?\n/).filter(line => line.trim().length > 0).map(line => {
        const item = JSON.parse(line);
        if (!item || typeof item !== 'object' || Array.isArray(item)) {
          throw new Conflict('http_json NDJSON lines must be JSON objects');
        }
        return item as Record<string, unknown>;
      });
    }
  } else {
    envelope = JSON.parse(rawText);
    checkEnvelopeFailClosed(envelope);
    rows = extractItemsAtPath(envelope, config.itemsPath);
  }
  if (options.maxRows !== undefined && rows.length > options.maxRows) {
    throw new Conflict(`Snapshot exceeds maxRows limit (${options.maxRows})`);
  }
  const proof = config.completeExport;
  const verified = proof && wholeResponse && valueAtHttpPath(envelope, proof.completePath) === true
    && valueAtHttpPath(envelope, proof.totalRowsPath) === rows.length;
  return { rows, schema: probeJsonRows(rows), ...(verified ? { verifiedHttpRows: rows.length } : {}) };
}

export async function initializeDataConnections(db: Database): Promise<void> {
  const s = db.schema;
  await db.query(`
    CREATE TABLE IF NOT EXISTS ${s}.data_connections (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      name text NOT NULL,
      datasource text,
      kind text NOT NULL CHECK (kind IN ('file_csv', 'file_parquet', 'postgres_readonly', 'http_json')),
      config jsonb NOT NULL,
      secret_ref text,
      classification jsonb NOT NULL,
      sync_mode text NOT NULL CHECK (sync_mode IN ('snapshot', 'incremental')),
      watermark_column text,
      created_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      updated_at timestamptz NOT NULL DEFAULT now(),
      UNIQUE (owner, ontology, name)
    );
    DO $dc_kind$
    DECLARE
      v_oid oid;
    BEGIN
      SELECT c.oid INTO v_oid
      FROM pg_constraint c
      WHERE c.conrelid = to_regclass('${s}.data_connections')
        AND c.conname = 'data_connections_kind_check';
      IF v_oid IS NULL OR pg_get_constraintdef(v_oid) NOT LIKE '%http_json%' THEN
        ALTER TABLE ${s}.data_connections DROP CONSTRAINT IF EXISTS data_connections_kind_check;
        ALTER TABLE ${s}.data_connections ADD CONSTRAINT data_connections_kind_check
          CHECK (kind IN ('file_csv', 'file_parquet', 'postgres_readonly', 'http_json')) NOT VALID;
        ALTER TABLE ${s}.data_connections VALIDATE CONSTRAINT data_connections_kind_check;
      END IF;
    END $dc_kind$;
    CREATE TABLE IF NOT EXISTS ${s}.input_snapshots (
      id uuid PRIMARY KEY,
      connection_id uuid NOT NULL REFERENCES ${s}.data_connections(id) ON DELETE CASCADE,
      owner text NOT NULL,
      ontology text NOT NULL,
      snapshot_digest text NOT NULL,
      schema_json jsonb NOT NULL,
      row_count bigint NOT NULL,
      watermark_from text,
      watermark_to text,
      observed_at timestamptz NOT NULL,
      storage_uri text NOT NULL,
      capture_options jsonb NOT NULL DEFAULT '{}'::jsonb,
      classification jsonb NOT NULL,
      created_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      UNIQUE (connection_id, snapshot_digest, observed_at)
    );
    ALTER TABLE ${s}.input_snapshots ADD COLUMN IF NOT EXISTS capture_options jsonb NOT NULL DEFAULT '{}'::jsonb;
    ALTER TABLE ${s}.input_snapshots ADD COLUMN IF NOT EXISTS complete_input boolean;
    ALTER TABLE ${s}.input_snapshots ADD COLUMN IF NOT EXISTS capture_started_at timestamptz;
    ALTER TABLE ${s}.input_snapshots ADD COLUMN IF NOT EXISTS payload_expired_at timestamptz;
    CREATE INDEX IF NOT EXISTS input_snapshots_owner_lookup
      ON ${s}.input_snapshots (owner, ontology, connection_id, observed_at DESC);
  `);
}

export function authorizeDatasourceAccess(access: Access, model: PublishedOntology, datasource: string | null, write: boolean): void {
  if (!datasource) return;
  access.definition(model, 'datasource', datasource);
  if (write) {
    access.require(model.document.id, 'ingest_source', resource(model.document.id, 'datasource', datasource));
  }
  const sourceDef = model.sources.get(datasource);
  if (!sourceDef) {
    throw new NotFound('Datasource mapping is unavailable');
  }
  const provider = model.functions.get(sourceDef.function)?.source;
  if (provider) {
    access.source(model, provider);
  }
}

function mapConnectionRow(row: Record<string, unknown>): DataConnectionRecord {
  return {
    id: String(row.id),
    owner: String(row.owner),
    ontology: String(row.ontology),
    name: String(row.name),
    datasource: row.datasource ? String(row.datasource) : null,
    kind: dataConnectionKindSchema.parse(row.kind),
    config: row.config as Record<string, unknown>,
    secretRef: row.secret_ref ? String(row.secret_ref) : null,
    classification: classificationSchema.parse(row.classification),
    syncMode: syncModeSchema.parse(row.sync_mode),
    watermarkColumn: row.watermark_column ? String(row.watermark_column) : null,
    createdBy: String(row.created_by),
    createdAt: new Date(String(row.created_at)).toISOString(),
    updatedAt: new Date(String(row.updated_at)).toISOString(),
  };
}

function mapSnapshotRow(row: Record<string, unknown>, connectionName: string, duplicate = false): InputSnapshotRecord {
  const schema = probedSchemaSchema.parse(row.schema_json);
  const options = row.capture_options as Partial<{ verifiedHttpRows: number }> | null;
  return {
    id: String(row.id),
    connectionId: String(row.connection_id),
    connectionName,
    owner: String(row.owner),
    ontology: String(row.ontology),
    snapshotDigest: String(row.snapshot_digest),
    completeInput: row.complete_input === true && (schema.format !== 'json' || options?.verifiedHttpRows === Number(row.row_count)),
    schema,
    rowCount: Number(row.row_count),
    watermarkFrom: row.watermark_from !== null && row.watermark_from !== undefined ? String(row.watermark_from) : null,
    watermarkTo: row.watermark_to !== null && row.watermark_to !== undefined ? String(row.watermark_to) : null,
    observedAt: (row.observed_at instanceof Date ? row.observed_at : new Date(String(row.observed_at))).toISOString(),
    storageUri: String(row.storage_uri),
    classification: classificationSchema.parse(row.classification),
    createdBy: String(row.created_by),
    createdAt: new Date(String(row.created_at)).toISOString(),
    duplicate,
  };
}

export class DataConnections {
  private readonly allowedInputRoots: readonly string[];
  private readonly snapshotStorageRoot?: string;
  private readonly maxUploadBytes: number;
  private readonly secrets?: DataConnectionSecretResolver;
  private readonly allowedSecretRefs?: readonly string[];
  private readonly allowLocalHttp: boolean;
  private readonly allowedPrivateHosts?: readonly string[];
  private readonly httpFetch?: typeof fetch;
  private readonly dnsLookup?: DataConnectionDnsLookup;

  constructor(
    private readonly db: Database,
    options: Partial<Pick<DataConnectionOptions, 'snapshotStorageRoot' | 'maxUploadBytes'>> & Pick<DataConnectionOptions, 'allowedInputRoots' | 'secrets' | 'allowedSecretRefs' | 'allowLocalHttp' | 'allowedPrivateHosts' | 'httpFetch' | 'dnsLookup'> = {},
  ) {
    this.allowedInputRoots = options.allowedInputRoots ?? [];
    this.snapshotStorageRoot = options.snapshotStorageRoot ? resolve(options.snapshotStorageRoot) : undefined;
    this.maxUploadBytes = options.maxUploadBytes ?? DEFAULT_MAX_UPLOAD_BYTES;
    this.secrets = options.secrets;
    this.allowedSecretRefs = options.allowedSecretRefs ?? configuredDataConnectionSecretAllowlist();
    this.allowLocalHttp = options.allowLocalHttp ?? false;
    this.allowedPrivateHosts = options.allowedPrivateHosts ?? configuredDataConnectionAllowedPrivateHosts();
    this.httpFetch = options.httpFetch;
    this.dnsLookup = options.dnsLookup;
  }

  private fileScope(access: Access, model: PublishedOntology): FileContainmentScope {
    return {
      snapshotStorageRoot: this.snapshotStorageRoot,
      owner: access.principal.owner,
      ontology: model.document.id,
    };
  }

  async stageUpload(
    access: Access,
    model: PublishedOntology,
    rawBytes: Buffer,
    options: {
      filename?: string;
      format?: UploadFormat;
      delimiter?: string;
      hasHeader?: boolean;
      datasource?: string;
      sampleLimit?: number;
    } = {},
  ): Promise<StagedUploadResult> {
    if (!this.snapshotStorageRoot) {
      throw new Conflict('Pipeline snapshot storage is not configured (set EIGOS_PIPELINE_SNAPSHOT_DIR or HostAppOptions.dataConnections)');
    }
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);
    if (options.datasource) {
      authorizeDatasourceAccess(access, model, options.datasource, true);
    }
    const effectiveClassification = combineClassification(model.document.classification, internalClassification);
    access.requireDataClassification(effectiveClassification);

    const filename = validateUploadFilename(options.filename);
    if (!Buffer.isBuffer(rawBytes) || rawBytes.byteLength === 0) {
      throw new InvalidInput('Uploaded file is empty');
    }
    if (rawBytes.byteLength > this.maxUploadBytes) {
      throw new InvalidInput(`Uploaded file exceeds maximum allowed size (${this.maxUploadBytes} bytes)`);
    }
    if (rawBytes.includes(0)) {
      throw new InvalidInput('Uploaded file appears to be binary (NUL byte detected); only UTF-8 CSV, JSON, or NDJSON text files are supported');
    }
    let decoded: string;
    try {
      decoded = new TextDecoder('utf-8', { fatal: true }).decode(rawBytes);
    } catch {
      throw new InvalidInput('Uploaded file is not valid UTF-8 text');
    }
    if (decoded.charCodeAt(0) === 0xfeff) {
      decoded = decoded.slice(1);
    }
    if (FORBIDDEN_TEXT_CONTROL_RE.test(decoded)) {
      throw new InvalidInput('Uploaded file contains invalid binary control characters');
    }

    const { format: detectedFormat, defaultDelimiter } = detectUploadFormat(filename, decoded, options.format);
    const sampleLimit = Math.min(50, Math.max(1, options.sampleLimit ?? 10));
    let delimiter = options.delimiter ?? defaultDelimiter;
    let hasHeader = options.hasHeader ?? true;
    let canonicalCsvBuffer: Buffer;
    let probed: { schema: ProbedSchema; rowCount: number; rows: Record<string, unknown>[] };

    if (detectedFormat === 'csv') {
      if (delimiter.length !== 1 || delimiter === '"' || delimiter === '\r' || delimiter === '\n') {
        throw new InvalidInput('CSV delimiter must be a single character (not quote or newline)');
      }
      const parsed = parseCsvRecordsWithLines(decoded, delimiter);
      if (!parsed.length) {
        throw new InvalidInput('Uploaded CSV file is empty');
      }
      if (hasHeader) {
        const headerFields = parsed[0]!.fields;
        if (!headerFields.length || headerFields.some(h => h.trim() === '')) {
          throw new InvalidInput('CSV header contains an empty column name');
        }
        const trimmedHeaders = headerFields.map(h => h.trim());
        if (new Set(trimmedHeaders).size !== trimmedHeaders.length) {
          throw new InvalidInput('CSV header contains duplicate column names');
        }
      }
      const csvProbed = probeCsvContent(decoded, delimiter, hasHeader);
      if (csvProbed.rowCount === 0) {
        throw new InvalidInput('Uploaded CSV file contains no data rows');
      }
      if (csvProbed.rowCount > DEFAULT_MAX_UPLOAD_ROWS) {
        throw new InvalidInput(`Uploaded file exceeds maximum row limit (${DEFAULT_MAX_UPLOAD_ROWS})`);
      }
      // Persist BOM-stripped UTF-8 CSV directly so row locators match the uploaded CSV line numbers.
      canonicalCsvBuffer = Buffer.from(decoded, 'utf8');
      probed = csvProbed;
    } else {
      const jsonRows = parseJsonOrNdjsonUpload(decoded, detectedFormat);
      if (jsonRows.length > DEFAULT_MAX_UPLOAD_ROWS) {
        throw new InvalidInput(`Uploaded file exceeds maximum row limit (${DEFAULT_MAX_UPLOAD_ROWS})`);
      }
      const { csvBuffer } = normalizeJsonRowsToCsv(jsonRows);
      delimiter = ',';
      hasHeader = true;
      canonicalCsvBuffer = csvBuffer;
      probed = probeCsvContent(csvBuffer.toString('utf8'), ',', true);
    }

    const uploadId = randomUUID();
    const targetDir = scopedUploadDir(this.snapshotStorageRoot, scopeOwner, model.document.id);
    await mkdir(targetDir, { recursive: true, mode: 0o700 });
    const targetPath = join(targetDir, `${uploadId}.csv`);
    const tmpPath = join(targetDir, `.${uploadId}.${randomUUID()}.tmp`);
    await writeFile(tmpPath, canonicalCsvBuffer, { mode: 0o600 });
    try {
      await rename(tmpPath, targetPath);
    } catch (error) {
      await unlink(tmpPath).catch(() => {});
      throw error;
    }

    return {
      uploadId,
      path: `${STAGED_UPLOAD_PREFIX}${uploadId}.csv`,
      filename,
      detectedFormat,
      delimiter,
      hasHeader,
      byteLength: canonicalCsvBuffer.byteLength,
      sha256: createHash('sha256').update(canonicalCsvBuffer).digest('hex'),
      rowCount: probed.rowCount,
      schema: probed.schema,
      sampleRows: probed.rows.slice(0, sampleLimit),
    };
  }

  async readStagedUploadRows(
    access: Access,
    model: PublishedOntology,
    config: { path: string; delimiter?: string; hasHeader?: boolean },
    maxRows = DEFAULT_MAX_UPLOAD_ROWS,
  ): Promise<{
    schema: ProbedSchema;
    rows: { rowLocator: string; data: Record<string, unknown> }[];
    classification: Classification;
  }> {
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    if (!config.path.startsWith(STAGED_UPLOAD_PREFIX)) {
      throw new PermissionDenied('Draft staged upload preview requires an upload: reference');
    }
    const resolvedPath = await resolveContainedFile(config.path, this.allowedInputRoots, this.fileScope(access, model));
    const delimiter = config.delimiter ?? ',';
    const hasHeader = config.hasHeader ?? true;
    const probed = await streamCsvFile(resolvedPath, {
      delimiter,
      hasHeader,
      encoding: 'utf8',
      maxRows,
      maxRowsErrorPrefix: 'Draft preview',
      collectRows: true,
    });
    const classification = combineClassification(model.document.classification, internalClassification);
    access.requireDataClassification(classification);
    return {
      schema: probed.schema,
      rows: probed.rows.map((data, idx) => ({ rowLocator: `csv:line=${probed.lineNumbers[idx]!}`, data })),
      classification,
    };
  }

  async readConnectionRows(
    access: Access,
    model: PublishedOntology,
    name: string,
    maxRows = DEFAULT_MAX_UPLOAD_ROWS,
    client?: Sql,
  ): Promise<{
    connection: DataConnectionRecord;
    schema: ProbedSchema;
    rows: { rowLocator: string; data: Record<string, unknown> }[];
    classification: Classification;
  }> {
    const connection = await this.get(access, model, name, client);
    authorizeConnectionSecretRef(
      access,
      model,
      connection.name,
      connection.kind,
      connection.secretRef,
      this.allowedSecretRefs,
    );
    const scope = this.fileScope(access, model);
    if (connection.kind === 'file_csv') {
      const config = fileCsvConfigSchema.parse(connection.config);
      const resolvedPath = await resolveContainedFile(config.path, this.allowedInputRoots, scope);
      const probed = await streamCsvFile(resolvedPath, {
        delimiter: config.delimiter,
        hasHeader: config.hasHeader,
        encoding: config.encoding,
        maxRows,
        maxRowsErrorPrefix: 'Preview',
        collectRows: true,
      });
      return {
        connection,
        schema: probed.schema,
        rows: probed.rows.map((data, idx) => ({ rowLocator: `csv:line=${probed.lineNumbers[idx]!}`, data })),
        classification: connection.classification,
      };
    }
    if (connection.kind === 'file_parquet') {
      const config = fileParquetConfigSchema.parse(connection.config);
      const resolvedPath = await resolveContainedFile(config.path, this.allowedInputRoots, scope);
      const probed = await probeParquetFile(resolvedPath, 0);
      if (probed.rowCount > maxRows) {
        throw new Conflict(`Preview exceeds maxRows limit (${maxRows})`);
      }
      const scanned = await scanParquetFile(resolvedPath, { limit: maxRows, maxRows });
      return { connection, schema: probed.schema, rows: scanned.rows, classification: connection.classification };
    }
    if (connection.kind === 'http_json') {
      const config = httpJsonConfigSchema.parse(connection.config);
      const fetched = await fetchHttpJsonRows(config, connection.secretRef, this.secrets, {
        allowLocalHttp: this.allowLocalHttp,
        httpFetch: this.httpFetch,
        dnsLookup: this.dnsLookup,
        maxRows,
      });
      return {
        connection,
        schema: fetched.schema,
        rows: fetched.rows.map((data, idx) => ({ rowLocator: `ndjson:line=${idx + 1}`, data })),
        classification: connection.classification,
      };
    }
    const config = postgresReadOnlyConfigSchema.parse(connection.config);
    const baseSql = buildPostgresSourceSql(config);
    return withReadOnlyPostgres(
      config,
      connection.secretRef!,
      this.secrets,
      { allowLocalHttp: this.allowLocalHttp, allowedPrivateHosts: this.allowedPrivateHosts, dnsLookup: this.dnsLookup },
      async pgClient => {
        const res = await pgClient.query(`SELECT * FROM (${baseSql}) AS _src LIMIT $1`, [maxRows + 1]);
        if (res.rows.length > maxRows) {
          throw new Conflict(`Preview exceeds maxRows limit (${maxRows})`);
        }
        let nullableMap = new Map<string, boolean>();
        if (config.table) {
          const meta = await pgClient.query<{ column_name: string; is_nullable: string }>(
            `SELECT column_name, is_nullable FROM information_schema.columns WHERE table_schema=$1 AND table_name=$2`,
            [config.schema, config.table],
          );
          nullableMap = new Map(meta.rows.map(r => [r.column_name, r.is_nullable === 'YES']));
        }
        const columns: ProbedColumn[] = res.fields.map(field => ({
          name: field.name,
          type: mapPgOidToColumnType(field.dataTypeID),
          nullable: nullableMap.get(field.name) ?? true,
        }));
        return {
          connection,
          schema: { format: 'postgres' as const, columns },
          rows: res.rows.map((row, idx) => ({ rowLocator: `ndjson:line=${idx + 1}`, data: row as Record<string, unknown> })),
          classification: connection.classification,
        };
      },
    );
  }

  async register(access: Access, model: PublishedOntology, raw: unknown, client?: Sql): Promise<DataConnectionRecord> {
    const input = registerDataConnectionSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);
    if (input.datasource) {
      authorizeDatasourceAccess(access, model, input.datasource, true);
    }
    authorizeConnectionSecretRef(
      access,
      model,
      input.name,
      input.kind,
      input.secretRef,
      this.allowedSecretRefs,
    );
    if (input.syncMode === 'incremental' && !input.watermarkColumn) {
      throw new InvalidInput('Incremental syncMode requires watermarkColumn');
    }
    if (input.kind === 'postgres_readonly') {
      if (input.config.query) {
        validateReadOnlySelectQuery(input.config.query);
      }
      if (!this.allowLocalHttp && input.config.ssl === false) {
        throw new InvalidInput(
          'postgres_readonly connections require SSL (ssl: false is only permitted for loopback targets when allowLocalHttp is enabled)',
        );
      }
      const addresses = await validatePostgresHost(input.config.host, this.allowLocalHttp, this.dnsLookup ?? defaultDnsLookup, this.allowedPrivateHosts);
      const isLoopbackTarget = addresses.every(a => isLoopbackIp(a.address));
      const isAllowlistedPrivateTarget = isHostExplicitlyAllowedPrivate(input.config.host, this.allowedPrivateHosts);
      if (input.config.ssl === false && !(isLoopbackTarget || isAllowlistedPrivateTarget)) {
        throw new InvalidInput(
          'postgres_readonly connections require SSL (ssl: false is only permitted for loopback targets when allowLocalHttp is enabled)',
        );
      }
    }
    if (input.kind === 'file_csv' || input.kind === 'file_parquet') {
      await resolveContainedFile(input.config.path, this.allowedInputRoots, this.fileScope(access, model));
    }
    if (input.kind === 'http_json') {
      await validateHttpJsonUrl(input.config.url, this.allowLocalHttp, this.dnsLookup);
      for (const key of Object.keys(input.config.headers ?? {})) {
        if (FORBIDDEN_HTTP_HEADERS.has(key.toLowerCase())) {
          throw new InvalidInput(`Header "${key}" is forbidden on http_json connections`);
        }
      }
    }
    const effectiveClassification = combineClassification(model.document.classification, input.classification);
    access.requireDataClassification(effectiveClassification);

    const id = randomUUID();
    const upsert = async (tx: Sql): Promise<Record<string, unknown>> => {
      const existing = (
        await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${this.db.schema}.data_connections
           WHERE owner=$1 AND ontology=$2 AND name=$3
           FOR UPDATE`,
          [scopeOwner, model.document.id, input.name],
          tx,
        )
      ).rows[0];
      if (existing) {
        const prev = mapConnectionRow(existing);
        authorizeDatasourceAccess(access, model, prev.datasource, true);
        access.requireDataClassification(prev.classification);
        authorizeConnectionSecretRef(
          access,
          model,
          prev.name,
          prev.kind,
          prev.secretRef,
          this.allowedSecretRefs,
        );
      }
      const result = await this.db.query(
        `INSERT INTO ${this.db.schema}.data_connections
          (id, owner, ontology, name, datasource, kind, config, secret_ref, classification, sync_mode, watermark_column, created_by)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
         ON CONFLICT (owner, ontology, name) DO UPDATE SET
           datasource = excluded.datasource,
           kind = excluded.kind,
           config = excluded.config,
           secret_ref = excluded.secret_ref,
           classification = excluded.classification,
           sync_mode = excluded.sync_mode,
           watermark_column = excluded.watermark_column,
           updated_at = now()
         RETURNING *`,
        [
          id,
          scopeOwner,
          model.document.id,
          input.name,
          input.datasource ?? null,
          input.kind,
          JSON.stringify(input.config),
          input.secretRef ?? null,
          JSON.stringify(effectiveClassification),
          input.syncMode,
          input.watermarkColumn ?? null,
          access.actorOwner,
        ],
        tx,
      );
      return result.rows[0]!;
    };
    const row = await this.db.withOwner(access.actorOwner, () =>
      client ? upsert(client) : this.db.transaction(upsert),
    );
    return mapConnectionRow(row);
  }

  async get(access: Access, model: PublishedOntology, name: string, client?: Sql): Promise<DataConnectionRecord> {
    const parsedName = connectionNameSchema.parse(name);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    const row = await this.db.withOwner(access.actorOwner, async () => {
      const result = await this.db.query(
        `SELECT * FROM ${this.db.schema}.data_connections WHERE owner=$1 AND ontology=$2 AND name=$3`,
        [scopeOwner, model.document.id, parsedName],
        client,
      );
      return result.rows[0];
    });
    if (!row) throw new NotFound('Data connection not found');
    const record = mapConnectionRow(row);
    authorizeDatasourceAccess(access, model, record.datasource, false);
    access.requireDataClassification(record.classification);
    return record;
  }

  async list(access: Access, model: PublishedOntology, client?: Sql): Promise<DataConnectionRecord[]> {
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    const rows = await this.db.withOwner(access.actorOwner, async () => {
      const result = await this.db.query(
        `SELECT * FROM ${this.db.schema}.data_connections WHERE owner=$1 AND ontology=$2 ORDER BY name`,
        [scopeOwner, model.document.id],
        client,
      );
      return result.rows;
    });
    const visible: DataConnectionRecord[] = [];
    for (const row of rows) {
      const record = mapConnectionRow(row);
      try {
        authorizeDatasourceAccess(access, model, record.datasource, false);
        access.requireDataClassification(record.classification);
        visible.push(record);
      } catch {
        // Omit connections the caller lacks source or classification clearance to inspect
      }
    }
    return visible;
  }

  async probeSchema(access: Access, model: PublishedOntology, name: string, client?: Sql): Promise<{
    connection: DataConnectionRecord;
    schema: ProbedSchema;
    rowCount: number;
    sampleRows: Record<string, unknown>[];
  }> {
    const connection = await this.get(access, model, name, client);
    authorizeConnectionSecretRef(
      access,
      model,
      connection.name,
      connection.kind,
      connection.secretRef,
      this.allowedSecretRefs,
    );
    const scope = this.fileScope(access, model);
    if (connection.kind === 'file_csv') {
      const config = fileCsvConfigSchema.parse(connection.config);
      const resolvedPath = await resolveContainedFile(config.path, this.allowedInputRoots, scope);
      const { schema, rowCount, sampleRows } = await streamCsvFile(resolvedPath, {
        delimiter: config.delimiter,
        hasHeader: config.hasHeader,
        encoding: config.encoding,
        collectRows: false,
        sampleLimit: 10,
      });
      return { connection, schema, rowCount, sampleRows };
    }
    if (connection.kind === 'file_parquet') {
      const config = fileParquetConfigSchema.parse(connection.config);
      const resolvedPath = await resolveContainedFile(config.path, this.allowedInputRoots, scope);
      const { schema, rowCount, sampleRows } = await probeParquetFile(resolvedPath, 10);
      return { connection, schema, rowCount, sampleRows: sampleRows ?? [] };
    }
    if (connection.kind === 'http_json') {
      const config = httpJsonConfigSchema.parse(connection.config);
      const { rows, schema } = await fetchHttpJsonRows(config, connection.secretRef, this.secrets, {
        allowLocalHttp: this.allowLocalHttp,
        httpFetch: this.httpFetch,
        dnsLookup: this.dnsLookup,
      });
      return { connection, schema, rowCount: rows.length, sampleRows: rows.slice(0, 10) };
    }
    const config = postgresReadOnlyConfigSchema.parse(connection.config);
    const baseSql = buildPostgresSourceSql(config);
    return withReadOnlyPostgres(
      config,
      connection.secretRef!,
      this.secrets,
      { allowLocalHttp: this.allowLocalHttp, allowedPrivateHosts: this.allowedPrivateHosts, dnsLookup: this.dnsLookup },
      async pgClient => {
        const probeRes = await pgClient.query(`SELECT * FROM (${baseSql}) AS _probe LIMIT 10`);
        const countRes = await pgClient.query<{ cnt: string }>(`SELECT count(*)::text AS cnt FROM (${baseSql}) AS _cnt`);
        let nullableMap = new Map<string, boolean>();
        if (config.table) {
          const meta = await pgClient.query<{ column_name: string; is_nullable: string }>(
            `SELECT column_name, is_nullable FROM information_schema.columns WHERE table_schema=$1 AND table_name=$2`,
            [config.schema, config.table],
          );
          nullableMap = new Map(meta.rows.map(r => [r.column_name, r.is_nullable === 'YES']));
        }
        const columns: ProbedColumn[] = probeRes.fields.map(field => ({
          name: field.name,
          type: mapPgOidToColumnType(field.dataTypeID),
          nullable: nullableMap.get(field.name) ?? true,
        }));
        return {
          connection,
          schema: { format: 'postgres', columns },
          rowCount: Number(countRes.rows[0]?.cnt ?? 0),
          sampleRows: probeRes.rows as Record<string, unknown>[],
        };
      },
    );
  }
}

export class InputSnapshots {
  private readonly connections: DataConnections;
  private readonly allowedInputRoots: readonly string[];
  private readonly snapshotStorageRoot: string;
  private readonly secrets?: DataConnectionSecretResolver;
  private readonly allowedSecretRefs?: readonly string[];
  private readonly allowLocalHttp: boolean;
  private readonly allowedPrivateHosts?: readonly string[];
  private readonly httpFetch?: typeof fetch;
  private readonly dnsLookup?: DataConnectionDnsLookup;

  constructor(private readonly db: Database, options: DataConnectionOptions) {
    if (!options.snapshotStorageRoot || !isAbsolute(options.snapshotStorageRoot)) {
      throw new InvalidInput('snapshotStorageRoot must be an absolute path');
    }
    this.allowedInputRoots = options.allowedInputRoots ?? [];
    this.snapshotStorageRoot = resolve(options.snapshotStorageRoot);
    this.secrets = options.secrets;
    this.allowedSecretRefs = options.allowedSecretRefs ?? configuredDataConnectionSecretAllowlist();
    this.allowLocalHttp = options.allowLocalHttp ?? false;
    this.allowedPrivateHosts = options.allowedPrivateHosts ?? configuredDataConnectionAllowedPrivateHosts();
    this.httpFetch = options.httpFetch;
    this.dnsLookup = options.dnsLookup;
    this.connections = new DataConnections(db, options);
  }

  async capture(
    access: Access, model: PublishedOntology, raw: unknown, client?: Sql,
    lockSchedule?: (tx: Sql) => Promise<void>,
  ): Promise<InputSnapshotRecord> {
    const input = captureInputSnapshotSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    const connection = await this.connections.get(access, model, input.connectionName, client);
    authorizeDatasourceAccess(access, model, connection.datasource, true);
    authorizeConnectionSecretRef(
      access,
      model,
      connection.name,
      connection.kind,
      connection.secretRef,
      this.allowedSecretRefs,
    );

    const effectiveClassification = combineClassification(
      model.document.classification,
      connection.classification,
      input.classification,
    );
    access.requireDataClassification(effectiveClassification);

    const observedAt = input.observedAt ?? new Date().toISOString();
    let snapshotDigest: string;
    let schema: ProbedSchema;
    let rowCount: number;
    let artifact: { extension: string; bytes?: Buffer; stagedPath?: string };
    let captureOptions: SnapshotCaptureOptions;
    let captureStartedAt: string | null = null;
    let watermarkFrom: string | null = input.watermarkFrom ?? null;
    let watermarkTo: string | null = input.watermarkTo ?? null;
    const ownerDir = createHash('sha256').update(scopeOwner).digest('hex').slice(0, 24);
    const dir = join(this.snapshotStorageRoot, ownerDir);
    const fileScope: FileContainmentScope = {
      snapshotStorageRoot: this.snapshotStorageRoot,
      owner: scopeOwner,
      ontology: model.document.id,
    };

    if (connection.kind === 'file_csv') {
      // observedAt is producer-supplied. Keep the database clock's full precision
      // across the file read without holding a transaction open for the I/O.
      const started = await this.db.query<{ at: string }>('SELECT clock_timestamp()::text AS at', [], client);
      captureStartedAt = started.rows[0]!.at;
      const config = fileCsvConfigSchema.parse(connection.config);
      const resolvedPath = await resolveContainedFile(config.path, this.allowedInputRoots, fileScope);
      const isIncrementalFiltered = Boolean(
        connection.watermarkColumn &&
        connection.syncMode === 'incremental' &&
        (watermarkFrom !== null || watermarkTo !== null),
      );
      const wmCol = connection.watermarkColumn;
      const streamed = await streamCsvFile(resolvedPath, {
        delimiter: config.delimiter,
        hasHeader: config.hasHeader,
        encoding: config.encoding,
        maxRows: input.maxRows,
        maxRowsErrorPrefix: 'Snapshot',
        collectRows: isIncrementalFiltered || Boolean(wmCol),
        captureRawBytes: !isIncrementalFiltered,
        ...(isIncrementalFiltered && wmCol
          ? {
              rowFilter: (record, cols) => {
                const rawVal = record[wmCol];
                if (rawVal === null || rawVal === undefined) return false;
                const wmColType = cols.find(c => c.name === wmCol)?.type;
                const s = String(rawVal);
                if (watermarkFrom !== null) {
                  const cmp = compareWatermark(s, watermarkFrom, wmColType);
                  if (input.watermarkInclusive ? cmp < 0 : cmp <= 0) return false;
                }
                if (watermarkTo !== null && compareWatermark(s, watermarkTo, wmColType) > 0) return false;
                return true;
              },
            }
          : {}),
      });
      let bytesToStore: Buffer;
      if (isIncrementalFiltered) {
        bytesToStore = encodeCsvSnapshot(
          streamed.schema.columns.map(c => c.name),
          streamed.rows,
          config.delimiter,
          config.hasHeader,
        );
      } else {
        bytesToStore = streamed.rawBytes ?? Buffer.alloc(0);
      }
      if (wmCol) {
        const wmColType = streamed.schema.columns.find(c => c.name === wmCol)?.type;
        const vals = streamed.rows
          .map(r => r[wmCol])
          .filter(v => v !== null && v !== undefined)
          .map(String)
          .sort((a, b) => compareWatermark(a, b, wmColType));
        if (vals.length) {
          watermarkFrom ??= vals[0]!;
          watermarkTo ??= vals[vals.length - 1]!;
        }
      }
      schema = streamed.schema;
      rowCount = streamed.rowCount;
      snapshotDigest = createHash('sha256').update(bytesToStore).digest('hex');
      captureOptions = {
        storageFormat: 'csv',
        delimiter: config.delimiter,
        hasHeader: config.hasHeader,
        encoding: config.encoding,
      };
      artifact = { extension: extname(resolvedPath) || '.csv', bytes: bytesToStore };
    } else if (connection.kind === 'file_parquet') {
      const config = fileParquetConfigSchema.parse(connection.config);
      const resolvedPath = await resolveContainedFile(config.path, this.allowedInputRoots, fileScope);
      const stageToken = randomUUID();
      const rawStagePath = join(dir, `.stage-parquet-${stageToken}.tmp`);
      let filteredStagePath: string | undefined;
      try {
        const rawStaged = await stageAndHashFileStreaming(resolvedPath, rawStagePath, parquetMaxFileBytes());
        const probed = await probeParquetFile(rawStagePath, 0);
        schema = probed.schema;
        rowCount = probed.rowCount;
        captureOptions = { storageFormat: 'parquet' };
        let extension = '.parquet';
        let finalStagedPath = rawStagePath;
        snapshotDigest = rawStaged.sha256;

        if (connection.watermarkColumn) {
          const key = connection.watermarkColumn;
          const column = schema.columns.find(col => col.name === key);
          if (!column) throw new InvalidInput('Missing Parquet watermark column: ' + key);
          const bounded = connection.syncMode === 'incremental' && (watermarkFrom !== null || watermarkTo !== null);
          if (bounded) {
            filteredStagePath = join(dir, `.stage-ndjson-${stageToken}.tmp`);
          }
          const scanned = await scanParquetFile(rawStagePath, {
            maxRows: input.maxRows,
            emitRows: bounded,
            outputNdjsonPath: filteredStagePath,
            watermark: {
              column: key,
              columnType: column.type,
              from: watermarkFrom,
              to: watermarkTo,
              inclusive: Boolean(input.watermarkInclusive),
              bounded,
            },
          });
          rowCount = scanned.selectedRows;
          if (scanned.watermarkFrom !== null) {
            watermarkFrom ??= scanned.watermarkFrom;
          }
          if (scanned.watermarkTo !== null) {
            watermarkTo ??= scanned.watermarkTo;
          }
          if (bounded && filteredStagePath) {
            await unlink(rawStagePath).catch(() => {});
            const filteredHash = await hashFileStreaming(filteredStagePath);
            snapshotDigest = filteredHash.sha256;
            extension = '.ndjson';
            captureOptions = { storageFormat: 'ndjson', parquetLocators: true };
            finalStagedPath = filteredStagePath;
            filteredStagePath = undefined;
          }
        } else if (rowCount > input.maxRows) {
          throw new Conflict(`Snapshot exceeds maxRows limit (${input.maxRows})`);
        }
        artifact = { extension, stagedPath: finalStagedPath };
      } catch (error) {
        await unlink(rawStagePath).catch(() => {});
        if (filteredStagePath) await unlink(filteredStagePath).catch(() => {});
        throw error;
      }
    } else if (connection.kind === 'http_json') {
      const config = httpJsonConfigSchema.parse(connection.config);
      const fetched = await fetchHttpJsonRows(config, connection.secretRef, this.secrets, {
        allowLocalHttp: this.allowLocalHttp,
        httpFetch: this.httpFetch,
        dnsLookup: this.dnsLookup,
        watermarkFrom,
        watermarkTo,
        maxRows: input.maxRows,
      });
      let finalRows = fetched.rows;
      if (connection.watermarkColumn) {
        const wmCol = connection.watermarkColumn;
        const wmColType = fetched.schema.columns.find(c => c.name === wmCol)?.type;
        if (connection.syncMode === 'incremental' && (watermarkFrom !== null || watermarkTo !== null)) {
          finalRows = fetched.rows.filter(r => {
            const rawVal = r[wmCol];
            if (rawVal === null || rawVal === undefined) return false;
            const s = String(rawVal);
            if (watermarkFrom !== null && compareWatermark(s, watermarkFrom, wmColType) <= 0) return false;
            if (watermarkTo !== null && compareWatermark(s, watermarkTo, wmColType) > 0) return false;
            return true;
          });
        }
        const vals = finalRows
          .map(r => r[wmCol])
          .filter(v => v !== null && v !== undefined)
          .map(String)
          .sort((a, b) => compareWatermark(a, b, wmColType));
        if (vals.length) {
          watermarkFrom ??= vals[0]!;
          watermarkTo ??= vals[vals.length - 1]!;
        }
      }
      const ndjson = finalRows.map(row => JSON.stringify(row)).join('\n') + (finalRows.length ? '\n' : '');
      const bytes = Buffer.from(ndjson, 'utf8');
      snapshotDigest = createHash('sha256').update(bytes).digest('hex');
      schema = fetched.schema;
      rowCount = finalRows.length;
      captureOptions = { storageFormat: 'ndjson', verifiedHttpRows: fetched.verifiedHttpRows };
      artifact = { extension: '.ndjson', bytes };
    } else {
      const config = postgresReadOnlyConfigSchema.parse(connection.config);
      const baseSql = buildPostgresSourceSql(config);
      const wmTextAlias = '__eigos_wm_text';
      const captured = await withReadOnlyPostgres(
        config,
        connection.secretRef!,
        this.secrets,
        { allowLocalHttp: this.allowLocalHttp, allowedPrivateHosts: this.allowedPrivateHosts, dnsLookup: this.dnsLookup },
        async pgClient => {
          const probeRes = await pgClient.query(`SELECT * FROM (${baseSql}) AS _probe LIMIT 0`);
          const fieldTypes = new Map(probeRes.fields.map(field => [field.name, mapPgOidToColumnType(field.dataTypeID)]));
          const fieldOids = new Map(probeRes.fields.map(field => [field.name, field.dataTypeID]));
          const wmName = connection.watermarkColumn;
          if (wmName && !fieldTypes.has(wmName)) {
            throw new InvalidInput(`Missing PostgreSQL watermark column: ${wmName}`);
          }
          const wmType = wmName ? fieldTypes.get(wmName) : undefined;
          const wmOid = wmName ? fieldOids.get(wmName) : undefined;
          const params: unknown[] = [];
          let wmTextSelect = '';
          if (wmName) {
            const wmCol = quoteIdent(wmName);
            const wmExpr = wmOid === 1184
              ? `to_char((_src.${wmCol}) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`
              : wmOid === 1114
                ? `to_char(_src.${wmCol}, 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`
                : wmOid === 1082
                  ? `to_char(_src.${wmCol}, 'YYYY-MM-DD')`
                  : `(_src.${wmCol})::text`;
            wmTextSelect = `, CASE WHEN _src.${wmCol} IS NULL THEN NULL ELSE ${wmExpr} END AS ${quoteIdent(wmTextAlias)}`;
          }
          let querySql = `SELECT _src.*${wmTextSelect} FROM (${baseSql}) AS _src`;
          if (connection.syncMode === 'incremental' && wmName) {
            const wmCol = quoteIdent(wmName);
            const cast = wmType === 'timestamp' ? '::timestamptz'
              : wmType === 'integer' ? '::bigint'
                : wmType === 'number' ? '::numeric'
                  : '::text';
            const lhs = wmType === 'timestamp' || wmType === 'integer' || wmType === 'number' ? `_src.${wmCol}` : `(_src.${wmCol})::text`;
            const rangeClauses: string[] = [];
            if (watermarkFrom !== null) {
              params.push(watermarkFrom);
              const op = input.watermarkInclusive ? '>=' : '>';
              rangeClauses.push(`${lhs} ${op} $${params.length}${cast}`);
            }
            if (watermarkTo !== null) {
              params.push(watermarkTo);
              rangeClauses.push(`${lhs} <= $${params.length}${cast}`);
            }
            if (rangeClauses.length) {
              const rangeExpr = rangeClauses.join(' AND ');
              querySql += input.includeNullWatermarks
                ? ` WHERE (${rangeExpr}) OR _src.${wmCol} IS NULL`
                : ` WHERE ${rangeExpr}`;
            }
            querySql += ` ORDER BY _src.${wmCol} ASC NULLS LAST, md5(row_to_json(_src)::text) ASC`;
          }
          params.push(input.maxRows + 1);
          querySql += ` LIMIT $${params.length}`;
          const res = await pgClient.query(querySql, params);
          if (res.rows.length > input.maxRows) {
            throw new Conflict(`Snapshot exceeds maxRows limit (${input.maxRows})`);
          }
          let nullableMap = new Map<string, boolean>();
          if (config.table) {
            const meta = await pgClient.query<{ column_name: string; is_nullable: string }>(
              `SELECT column_name, is_nullable FROM information_schema.columns WHERE table_schema=$1 AND table_name=$2`,
              [config.schema, config.table],
            );
            nullableMap = new Map(meta.rows.map(r => [r.column_name, r.is_nullable === 'YES']));
          }
          const columns: ProbedColumn[] = res.fields
            .filter(field => field.name !== wmTextAlias)
            .map(field => ({
              name: field.name,
              type: mapPgOidToColumnType(field.dataTypeID),
              nullable: nullableMap.get(field.name) ?? true,
            }));

          const watermarkValues: string[] = [];
          const cleanRows: Record<string, unknown>[] = [];
          for (const rawRow of res.rows as Record<string, unknown>[]) {
            if (wmName) {
              const wmText = rawRow[wmTextAlias];
              if (wmText !== null && wmText !== undefined && String(wmText) !== '') {
                watermarkValues.push(String(wmText));
              }
            }
            if (wmName && Object.hasOwn(rawRow, wmTextAlias)) {
              const copy = { ...rawRow };
              delete copy[wmTextAlias];
              cleanRows.push(copy);
            } else {
              cleanRows.push(rawRow);
            }
          }

          const ndjson = cleanRows.map(row => JSON.stringify(row)).join('\n') + (cleanRows.length ? '\n' : '');
          const bytes = Buffer.from(ndjson, 'utf8');
          let observedMinWm = watermarkFrom;
          let observedMaxWm = watermarkTo;
          if (wmName && watermarkValues.length > 0) {
            watermarkValues.sort((a, b) => compareWatermark(a, b, wmType));
            if (observedMinWm === null) {
              observedMinWm = watermarkValues[0]!;
            }
            observedMaxWm = watermarkValues[watermarkValues.length - 1]!;
          }
          return {
            bytes,
            schema: { format: 'postgres' as const, columns },
            rowCount: cleanRows.length,
            watermarkFrom: observedMinWm,
            watermarkTo: observedMaxWm,
          };
        },
      );
      snapshotDigest = createHash('sha256').update(captured.bytes).digest('hex');
      schema = captured.schema;
      rowCount = captured.rowCount;
      watermarkFrom = captured.watermarkFrom;
      watermarkTo = captured.watermarkTo;
      captureOptions = { storageFormat: 'ndjson' };
      artifact = { extension: '.ndjson', bytes: captured.bytes };
    }

    const completeInput = connection.syncMode === 'snapshot' && input.watermarkFrom === undefined && input.watermarkTo === undefined
      && (connection.kind !== 'http_json' || (captureOptions.storageFormat === 'ndjson' && captureOptions.verifiedHttpRows === rowCount));
    const id = randomUUID();
    const name = snapshotDigest + artifact.extension;
    const storageUri = join(dir, name);
    const pending = join(dir, `.${name}.${id}.pending`);
    const save = async (client: Sql) => {
      const inserted = await this.db.query(
        `INSERT INTO ${this.db.schema}.input_snapshots
          (id, connection_id, owner, ontology, snapshot_digest, schema_json, row_count, watermark_from, watermark_to, observed_at, storage_uri, capture_options, classification, created_by, complete_input, capture_started_at, created_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,
                 CASE WHEN $16::timestamptz IS NULL THEN now() ELSE clock_timestamp() END)
         ON CONFLICT (connection_id, snapshot_digest, observed_at) DO NOTHING
         RETURNING *`,
        [
          id,
          connection.id,
          scopeOwner,
          model.document.id,
          snapshotDigest,
          JSON.stringify(schema),
          rowCount,
          watermarkFrom,
          watermarkTo,
          observedAt,
          storageUri,
          JSON.stringify(captureOptions),
          JSON.stringify(effectiveClassification),
          access.actorOwner,
          completeInput,
          captureStartedAt,
        ],
        client,
      );
      if (inserted.rows[0]) {
        return mapSnapshotRow(inserted.rows[0], connection.name, false);
      }
      const existing = await this.db.query(
        `SELECT * FROM ${this.db.schema}.input_snapshots
         WHERE connection_id=$1 AND snapshot_digest=$2 AND observed_at=$3`,
        [connection.id, snapshotDigest, observedAt],
        client,
      );
      if (!existing.rows[0]) throw new Conflict('Failed to load existing input snapshot');
      const existingRecord = mapSnapshotRow(existing.rows[0], connection.name, true);
      access.requireDataClassification(existingRecord.classification);
      this.requireActivePayload(existingRecord.id, existing.rows[0].payload_expired_at);
      if (existingRecord.completeInput && !completeInput)
        throw new Conflict('Capture completeness differs from the existing observation; capture at a new observedAt');
      return existingRecord;
    };
    return this.db.withOwner(access.actorOwner, async () => {
      let published = false;
      const capture = async (tx: Sql) => {
        // Never hold locks across upstream I/O. Retention uses the same path lock.
        await lockPayload(this.db, tx, storageUri);
        await lockSchedule?.(tx);
        const snapshot = await save(tx);
        await lockSchedule?.(tx);
        published = artifact.stagedPath
          ? await publishStagedPayload(storageUri, pending, artifact.stagedPath)
          : await publishPayload(storageUri, pending, artifact.bytes!);
        await lockSchedule?.(tx);
        return snapshot;
      };
      // A caller-owned transaction may still roll back. Leave its pending
      // link for reconciliation after the transaction releases its lock.
      if (client) {
        try {
          return await capture(client);
        } finally {
          if (artifact.stagedPath) await unlink(artifact.stagedPath).catch(() => {});
        }
      }
      try {
        const snapshot = await this.db.transaction(capture);
        if (published) await unlink(pending).catch(() => {});
        return snapshot;
      } catch (error) {
        // If cleanup itself fails, the pending name survives for the next sweep.
        await reconcilePayload(this.db, pending, false, scopeOwner).catch(() => {});
        throw error;
      } finally {
        if (artifact.stagedPath) await unlink(artifact.stagedPath).catch(() => {});
      }
    });
  }

  async get(access: Access, model: PublishedOntology, snapshotId: string, client?: Sql): Promise<InputSnapshotRecord> {
    return (await this.loadSnapshot(access, model, snapshotId, client)).snapshot;
  }

  private async loadSnapshot(access: Access, model: PublishedOntology, snapshotId: string, client?: Sql) {
    const id = z.uuid().parse(snapshotId);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    const row = await this.db.withOwner(access.actorOwner, async () => {
      const result = await this.db.query(
        `SELECT s.*, c.name AS connection_name, c.datasource AS connection_datasource
         FROM ${this.db.schema}.input_snapshots s
         JOIN ${this.db.schema}.data_connections c ON c.id = s.connection_id
         WHERE s.id=$1 AND s.owner=$2 AND s.ontology=$3`,
        [id, scopeOwner, model.document.id],
        client,
      );
      return result.rows[0];
    });
    if (!row) throw new NotFound('Input snapshot not found');
    const datasource = row.connection_datasource ? String(row.connection_datasource) : null;
    authorizeDatasourceAccess(access, model, datasource, false);
    const record = mapSnapshotRow(row, String(row.connection_name), false);
    access.requireDataClassification(record.classification);
    return { snapshot: record, row };
  }

  async list(access: Access, model: PublishedOntology, connectionName?: string, client?: Sql): Promise<InputSnapshotRecord[]> {
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    const parsedName = connectionName !== undefined ? connectionNameSchema.parse(connectionName) : undefined;
    const rows = await this.db.withOwner(access.actorOwner, async () => {
      const params: unknown[] = [scopeOwner, model.document.id];
      let sql = `SELECT s.*, c.name AS connection_name, c.datasource AS connection_datasource
        FROM ${this.db.schema}.input_snapshots s
        JOIN ${this.db.schema}.data_connections c ON c.id = s.connection_id
        WHERE s.owner=$1 AND s.ontology=$2`;
      if (parsedName) {
        params.push(parsedName);
        sql += ` AND c.name=$${params.length}`;
      }
      sql += ` ORDER BY s.observed_at DESC, s.created_at DESC`;
      return (await this.db.query(sql, params, client)).rows;
    });
    const visible: InputSnapshotRecord[] = [];
    for (const row of rows) {
      const record = mapSnapshotRow(row, String(row.connection_name), false);
      try {
        authorizeDatasourceAccess(access, model, row.connection_datasource ? String(row.connection_datasource) : null, false);
        access.requireDataClassification(record.classification);
        visible.push(record);
      } catch {
        // Omit snapshots the caller lacks clearance to view
      }
    }
    return visible;
  }

  async resolveVerifiedPushdownInput(
    access: Access,
    model: PublishedOntology,
    snapshotId: string,
    client?: Sql,
  ): Promise<{
    snapshot: InputSnapshotRecord;
    storageUri: string;
    storageFormat: 'parquet' | 'ndjson';
    hasRowLocator: boolean;
  } | null> {
    const { snapshot, row: metaRow } = await this.loadSnapshot(access, model, snapshotId, client);
    this.requireActivePayload(snapshot.id, metaRow.payload_expired_at);
    const opts = snapshotCaptureOptionsSchema.parse(metaRow.capture_options);
    if (opts.storageFormat !== 'parquet' && opts.storageFormat !== 'ndjson') {
      return null;
    }
    let hashed: { sha256: string; byteLength: number };
    try {
      hashed = await hashFileStreaming(
        snapshot.storageUri,
        opts.storageFormat === 'parquet' ? parquetMaxFileBytes() : undefined,
      );
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
      throw await this.missingPayload(access, snapshot.id, client);
    }
    if (hashed.sha256 !== snapshot.snapshotDigest) {
      throw new Conflict('Input snapshot digest mismatch');
    }
    return {
      snapshot,
      storageUri: snapshot.storageUri,
      storageFormat: opts.storageFormat,
      hasRowLocator: opts.storageFormat === 'ndjson' && Boolean(opts.parquetLocators),
    };
  }

  async readAllRows(access: Access, model: PublishedOntology, snapshotId: string, client?: Sql) {
    return this.readRows(access, model, snapshotId, client);
  }

  private async readRows(access: Access, model: PublishedOntology, snapshotId: string, client?: Sql, limit?: number): Promise<{
    snapshot: InputSnapshotRecord;
    rows: { rowLocator: string; data: Record<string, unknown> }[];
  }> {
    const { snapshot, row: metaRow } = await this.loadSnapshot(access, model, snapshotId, client);
    // A newer observation can legitimately put the same bytes back at this path.
    this.requireActivePayload(snapshot.id, metaRow.payload_expired_at);
    const opts = snapshotCaptureOptionsSchema.parse(metaRow.capture_options);
    if (opts.storageFormat === 'parquet') {
      let hashed: { sha256: string; byteLength: number };
      try {
        hashed = await hashFileStreaming(snapshot.storageUri, parquetMaxFileBytes());
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
        throw await this.missingPayload(access, snapshot.id, client);
      }
      if (hashed.sha256 !== snapshot.snapshotDigest) throw new Conflict('Input snapshot digest mismatch');
      const scanned = await scanParquetFile(snapshot.storageUri, { limit });
      return { snapshot, rows: scanned.rows };
    }
    if (opts.storageFormat === 'ndjson' && opts.parquetLocators) {
      let hashed: { sha256: string; byteLength: number };
      try {
        hashed = await hashFileStreaming(snapshot.storageUri);
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
        throw await this.missingPayload(access, snapshot.id, client);
      }
      if (hashed.sha256 !== snapshot.snapshotDigest) throw new Conflict('Input snapshot digest mismatch');
      return { snapshot, rows: await readNdjsonRowsFromFile(snapshot.storageUri, limit) };
    }
    let bytes: Buffer<ArrayBuffer>;
    try {
      bytes = await readFile(snapshot.storageUri);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
      throw await this.missingPayload(access, snapshot.id, client);
    }
    if (createHash('sha256').update(bytes).digest('hex') !== snapshot.snapshotDigest) throw new Conflict('Input snapshot digest mismatch');
    const content = bytes.toString(opts.storageFormat === 'csv' ? opts.encoding : 'utf8');
    if (opts.storageFormat === 'csv') {
      const { rows, lineNumbers } = probeCsvContent(content, opts.delimiter, opts.hasHeader);
      return {
        snapshot,
        rows: rows.slice(0, limit).map((data, idx) => ({ rowLocator: `csv:line=${lineNumbers[idx]!}`, data })),
      };
    }
    const lines = content.split('\n').filter(Boolean).slice(0, limit);
    return {
      snapshot,
      rows: lines.map((line, idx) => ({
        rowLocator: `ndjson:line=${idx + 1}`,
        data: JSON.parse(line) as Record<string, unknown>,
      })),
    };
  }

  /** Explains a snapshot whose payload file is gone: snapshot retention removed it, or the storage lost it. */
  private async missingPayload(access: Access, snapshotId: string, client?: Sql): Promise<Conflict> {
    // SELECT * keeps this working on a database that the payload retention upgrade has not reached yet.
    const row = await this.db.withOwner(access.actorOwner, async () => (await this.db.query(
      `SELECT * FROM ${this.db.schema}.input_snapshots WHERE id=$1`, [snapshotId], client)).rows[0]);
    this.requireActivePayload(snapshotId, row?.payload_expired_at);
    return new Conflict(`Input snapshot ${snapshotId} payload is missing from snapshot storage; capture a new snapshot`);
  }

  private requireActivePayload(snapshotId: string, expiredAt: unknown) {
    if (expiredAt) {
      const when = expiredAt instanceof Date ? expiredAt.toISOString() : new Date(String(expiredAt)).toISOString();
      throw new Conflict(`Input snapshot ${snapshotId} payload expired under snapshot retention at ${when}; capture a new snapshot with a new observedAt`);
    }
  }

  async previewRows(access: Access, model: PublishedOntology, raw: unknown, client?: Sql): Promise<{
    snapshot: InputSnapshotRecord;
    rows: Record<string, unknown>[];
  }> {
    const input = previewInputSnapshotSchema.parse(raw);
    const { snapshot, rows } = await this.readRows(access, model, input.snapshotId, client, input.limit);
    return { snapshot, rows: rows.map(item => item.data) };
  }
}
