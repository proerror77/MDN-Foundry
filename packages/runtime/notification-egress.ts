import { createHash, createHmac, randomUUID } from 'node:crypto';
import type { LookupAddress } from 'node:dns';
import http from 'node:http';
import https from 'node:https';
import { isIP, type LookupFunction } from 'node:net';
import { z } from 'zod';
import { foundryEnv } from '../core/env-compat.js';
import { Conflict, InvalidInput, NotFound, PermissionDenied, digest, requireScope } from '../core/identity.js';
import { processLogTarget } from '../ontology/process-definition.js';
import { Access } from './access.js';
import {
  agentBinding, agentBindingSchema, agentDestination, agentRunAttempts, agentRunPayload, agentRunReceipt,
  agentRunRetryAt, agentRunRoute, agentRunTransportFailure, resolveAgentRunAddresses, type AgentRunRoute,
} from './agent-run-egress.js';
import { DataHealthEngine } from './data-health.js';
import { decodeWorkerPrincipal } from './stored-principal.js';
import { configuredComponentSourceSecrets } from './component-source-secrets.js';
import {
  configuredAllowLocalHttp,
  defaultDnsLookup,
  resolveValidatedAddresses,
  validateHttpJsonUrlBase,
} from './data-connections.js';
import type { Database, Sql } from './database.js';
import type { Metadata } from './metadata.js';
import type { PublishedOntology } from './published-ontology.js';
import { Objects } from './objects.js';
import { matchingTransition } from './process-automation.js';
import { processTriggerSchema } from './process-trigger.js';
import { readProcessTransitions } from './process-logs.js';
import {
  NOTIFICATION_DELIVERY_SEMANTICS,
  mapDeliveryAttemptRow,
  mapProcessNotificationRow,
  normalizeNotificationEgressType,
  notificationDeliveryId,
  notificationEgressTargetNameSchema,
  notificationEgressTypeSchema,
  syncProcessNotificationDispatchTx,
  type NotificationDeliveryAttemptOutcome,
  type NotificationDeliveryState,
  type NotificationEgressType,
  type ProcessNotificationDeliveryAttemptRecord,
  type ProcessNotificationRecord,
} from './process-notifications.js';

/**
 * Native External Delivery Egress Dispatcher for `process_notifications` (Wave 1 F3 / P0-2b).
 *
 * Hard Contracts:
 * 1. SSRF PROTECTION: Webhooks use the data connection URL and address checks.
 *    Only agent_run can use the bridge network policy for its exact origin.
 *    Requests use the checked addresses and never follow HTTP redirects.
 * 2. STRICT PER-EGRESS RECEIPT CONTRACT:
 *    - Feishu (`feishu_webhook` / `feishu`): HTTP 200 is NOT sufficient; response MUST be valid
 *      JSON with explicit numeric `code === 0` OR `StatusCode === 0` (and no conflicting non-zero
 *      code). Business rejection or non-JSON/missing code -> `rejected` (NEVER `delivered`).
 *    - Generic Webhook (`webhook`): requires 2xx HTTP AND rejects explicit business rejection
 *      (`ok === false`, `success === false`, `accepted === false`, or non-zero numeric `code` /
 *      `StatusCode` / `errcode`, or missing numeric `0` when `requireBusinessCodeZero: true`).
 * 3. POST-RECEIVE DISCONNECT (`delivery_unknown`): Once bytes are sent to the receiver, any
 *    socket reset/drop/abort/timeout before a complete HTTP response transitions to reconcilable
 *    `delivery_unknown` (NEVER `delivered`, NEVER silently dropped or marked read).
 * 4. STABLE `delivery_id` & HONEST `at_least_once` SEMANTICS: Every outbound request sends the
 *    notification's immutable `delivery_id` in `X-MDN-Delivery-Id` + `Idempotency-Key` headers
 *    and JSON payload metadata, increments `attempt_count`, appends an immutable audit row, and
 *    explicitly surfaces `deliverySemantics: 'at_least_once'` and `duplicateRiskOnRetry`.
 * 5. RESTART-SAFE DAILY CAP & RLS-SCOPED BACKLOG SWEEP: Per-rule and per-target daily delivery
 *    caps persist in PostgreSQL; startup/periodic sweeps query persisted `pending` notifications
 *    strictly under `(owner, tenant_id)` RLS without requiring a second `NOTIFY` broadcast.
 */

export const NOTIFICATION_EGRESS_RLS_TABLES = ['notification_egress_targets'] as const;
export const NOTIFICATION_EGRESS_CONTROL_TABLES = ['notification_egress_daily_counters'] as const;

export const DEFAULT_TARGET_DAILY_DELIVERY_LIMIT = 1000;
export const MAX_TARGET_DAILY_DELIVERY_LIMIT = 10_000;
export const DEFAULT_EGRESS_TIMEOUT_MS = 10_000;
export const MIN_EGRESS_TIMEOUT_MS = 250;
export const MAX_EGRESS_TIMEOUT_MS = 60_000;

const FORBIDDEN_EGRESS_HEADERS = new Set([
  'host',
  'content-length',
  'content-type',
  'transfer-encoding',
  'connection',
  'proxy-authorization',
  'idempotency-key',
  'x-mdn-delivery-id',
  'x-mdn-attempt-number',
  'x-mdn-delivery-semantics',
]);

/**
 * Deterministic resource identifier for authorizing notification egress secretRef bindings
 * (mirrors `connectionSecretResource` in `data-connections.ts`).
 */
export function notificationEgressSecretResource(
  ontology: string,
  owner: string,
  targetName: string,
  secretRef: string,
): string {
  const binding = digest([owner, 'notification_egress', targetName, secretRef]);
  return `${ontology}/notification-egress-secret/${binding}`;
}

/**
 * Reads the optional operator allowlist of notification egress `secretRef` entries from
 * `FOUNDRY_NOTIFICATION_EGRESS_SECRET_ALLOWLIST` (and `MDN_FOUNDRY_*` / `EIGOS_*` aliases).
 */
export function configuredNotificationEgressSecretAllowlist(
  env: NodeJS.ProcessEnv = process.env,
): readonly string[] | undefined {
  const raw = foundryEnv('NOTIFICATION_EGRESS_SECRET_ALLOWLIST', env);
  const parsed = raw ? raw.split(',').map(s => s.trim()).filter(Boolean) : undefined;
  return parsed?.length ? parsed : undefined;
}

function authorizeNotificationEgressSecretRef(
  access: Access,
  ontology: string,
  targetName: string,
  secretRef: string | null | undefined,
  allowedSecretRefs?: readonly string[],
): void {
  if (!secretRef) return;
  const owner = access.principal.owner;
  if (allowedSecretRefs?.length) {
    const allowed = new Set(allowedSecretRefs.map(entry => entry.trim()).filter(Boolean));
    if (
      allowed.has(secretRef) ||
      allowed.has(`${ontology}:${secretRef}`) ||
      allowed.has(`${ontology}:${targetName}:${secretRef}`) ||
      allowed.has(`${owner}:${ontology}:${secretRef}`) ||
      allowed.has(`${owner}:${ontology}:${targetName}:${secretRef}`)
    ) {
      return;
    }
  }
  const secretTarget = notificationEgressSecretResource(ontology, owner, targetName, secretRef);
  if (
    access.allows({ ontology, permission: 'manage_definition', resource: ontology }) ||
    access.allows({ ontology, permission: 'dispatch_source', resource: secretTarget })
  ) {
    return;
  }
  throw new PermissionDenied(
    `Permission required to access notification egress secretRef "${secretRef}" on target "${targetName}"`,
  );
}

export const registerNotificationEgressTargetSchema = z.strictObject({
  name: notificationEgressTargetNameSchema,
  egressType: notificationEgressTypeSchema,
  workflow: z.uuid().optional(),
  url: z.string().trim().min(1).max(2048),
  headers: z.record(z.string().min(1).max(120), z.string().max(1024)).optional(),
  bearerTokenSecretRef: z.string().trim().min(1).max(160).optional(),
  signingSecretRef: z.string().trim().min(1).max(160).optional(),
  dailyDeliveryLimit: z.number().int().min(1).max(MAX_TARGET_DAILY_DELIVERY_LIMIT).optional(),
  timeoutMs: z.number().int().min(MIN_EGRESS_TIMEOUT_MS).max(MAX_EGRESS_TIMEOUT_MS).default(DEFAULT_EGRESS_TIMEOUT_MS),
  requireBusinessCodeZero: z.boolean().default(false),
  idempotentReceiver: z.boolean().default(false),
  enabled: z.boolean().default(true),
}).refine(input => input.egressType === 'agent_run'
  ? Boolean(input.workflow && input.dailyDeliveryLimit && input.bearerTokenSecretRef && !input.headers && !input.signingSecretRef)
  : input.workflow === undefined,
'Only agent_run targets accept workflow. They require workflow, dailyDeliveryLimit and bearerTokenSecretRef without custom headers or signingSecretRef');

export const deleteNotificationEgressTargetSchema = z.strictObject({
  name: notificationEgressTargetNameSchema,
});

export const deliverNotificationSchema = z.strictObject({
  notificationId: z.uuid(),
  allowRetryRejected: z.boolean().default(false),
});

export const sweepNotificationsSchema = z.strictObject({
  tenantId: z.string().trim().min(1).max(160).optional(),
  egressTarget: notificationEgressTargetNameSchema.optional(),
  includeUnknown: z.boolean().default(false),
  limit: z.number().int().min(1).max(200).default(50),
});

export const reconcileNotificationSchema = z.strictObject({
  notificationId: z.uuid(),
  outcome: z.enum(['delivered', 'rejected']),
  receiptId: z.string().trim().min(1).max(256).optional(),
  httpStatus: z.number().int().min(100).max(599).optional(),
  businessCode: z.union([z.number().int(), z.string().trim().min(1).max(120)]).optional(),
  error: z.string().trim().min(1).max(500).optional(),
});

export interface NotificationEgressTargetConfig {
  name: string;
  egressType: 'webhook' | 'feishu_webhook' | 'agent_run';
  workflow?: string;
  url: string;
  headers?: Record<string, string>;
  bearerToken?: string;
  bearerTokenSecretRef?: string;
  signingSecret?: string;
  signingSecretRef?: string;
  dailyDeliveryLimit: number;
  timeoutMs: number;
  requireBusinessCodeZero: boolean;
  idempotentReceiver: boolean;
  enabled: boolean;
}

export interface NotificationEgressTargetRecord {
  id: string;
  owner: string;
  ontology: string;
  name: string;
  egressType: 'webhook' | 'feishu_webhook' | 'agent_run';
  workflow?: string;
  url: string;
  headers: Record<string, string>;
  bearerTokenSecretRef: string | null;
  signingSecretRef: string | null;
  dailyDeliveryLimit: number;
  timeoutMs: number;
  requireBusinessCodeZero: boolean;
  idempotentReceiver: boolean;
  enabled: boolean;
  deliverySemantics: typeof NOTIFICATION_DELIVERY_SEMANTICS;
  duplicateRiskOnRetry: boolean;
  createdAt: string;
  updatedAt: string;
}

export interface NotificationDeliveryResult {
  notificationId: string;
  owner: string;
  tenantId: string;
  ontology: string;
  deliveryId: string;
  egressTarget: string;
  egressType: 'webhook' | 'feishu_webhook' | 'agent_run';
  outcome: NotificationDeliveryAttemptOutcome;
  deliveryState: Exclude<NotificationDeliveryState, 'local_only'>;
  attemptCount: number;
  httpStatus: number | null;
  businessCode: string | null;
  receiptId: string | null;
  error: string | null;
  deliverySemantics: typeof NOTIFICATION_DELIVERY_SEMANTICS;
  duplicateRiskOnRetry: boolean;
  deliveredAt: string | null;
  reconciledAt: string | null;
  attempt: ProcessNotificationDeliveryAttemptRecord;
}

export interface NotificationSweepResult {
  swept: number;
  delivered: number;
  deliveryUnknown: number;
  rejected: number;
  capExceeded: number;
  results: NotificationDeliveryResult[];
}

export interface NotificationEgressSecretResolver {
  get(name: string): Promise<string>;
}

export interface NotificationEgressDispatcherOptions {
  allowLocalHttp?: boolean;
  secrets?: NotificationEgressSecretResolver;
  allowedSecretRefs?: readonly string[];
  /** Optional delivery claim lease duration override in milliseconds (clamped 500..300000). */
  claimLeaseMs?: number;
  dnsLookup?: typeof defaultDnsLookup;
  staticTargets?: Readonly<Record<string, Partial<NotificationEgressTargetConfig> & { url: string; egressType?: NotificationEgressType }>>;
  /**
   * When true, background worker sweeps skip Data Health alerts (`delivery_id LIKE 'dh_del_%'`)
   * so an independently configured legacy `DataHealthAlertDeliverer` remains the sole delivery owner.
   */
  excludeDataHealthAlerts?: boolean;
  now?: () => Date;
  env?: NodeJS.ProcessEnv;
}

export const notificationEgressTypeCheck = "egress_type IN ('webhook', 'feishu_webhook', 'agent_run')";

export function notificationEgressTableStatements(schema: string): string[] {
  return [
    `CREATE TABLE IF NOT EXISTS ${schema}.notification_egress_targets (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      name text NOT NULL,
      egress_type text NOT NULL CHECK (${notificationEgressTypeCheck}),
      workflow uuid,
      url text NOT NULL,
      headers jsonb NOT NULL DEFAULT '{}'::jsonb,
      bearer_token_secret_ref text,
      signing_secret_ref text,
      daily_delivery_limit integer NOT NULL DEFAULT ${DEFAULT_TARGET_DAILY_DELIVERY_LIMIT} CHECK (daily_delivery_limit >= 1 AND daily_delivery_limit <= ${MAX_TARGET_DAILY_DELIVERY_LIMIT}),
      timeout_ms integer NOT NULL DEFAULT ${DEFAULT_EGRESS_TIMEOUT_MS} CHECK (timeout_ms >= ${MIN_EGRESS_TIMEOUT_MS} AND timeout_ms <= ${MAX_EGRESS_TIMEOUT_MS}),
      require_business_code_zero boolean NOT NULL DEFAULT false,
      idempotent_receiver boolean NOT NULL DEFAULT false,
      enabled boolean NOT NULL DEFAULT true,
      created_at timestamptz NOT NULL DEFAULT now(),
      updated_at timestamptz NOT NULL DEFAULT now(),
      UNIQUE (owner, ontology, name)
    )`,
    `CREATE TABLE IF NOT EXISTS ${schema}.notification_egress_daily_counters (
      scope_kind text NOT NULL CHECK (scope_kind IN ('rule', 'target')),
      scope_id text NOT NULL,
      utc_day date NOT NULL,
      owner text NOT NULL,
      ontology text NOT NULL,
      delivery_count integer NOT NULL DEFAULT 0,
      updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
      PRIMARY KEY (scope_kind, scope_id, utc_day)
    )`,
  ];
}

export const NOTIFICATION_EGRESS_INDEXES = [
  {
    name: 'notification_egress_targets_owner_ontology_idx',
    table: 'notification_egress_targets',
    definition: '(owner, ontology, name)',
  },
] as const;

export async function initializeNotificationEgress(db: Database): Promise<void> {
  for (const stmt of notificationEgressTableStatements(db.schema)) {
    await db.query(stmt);
  }
  for (const idx of NOTIFICATION_EGRESS_INDEXES) {
    await db.query(`CREATE INDEX IF NOT EXISTS ${idx.name} ON ${db.schema}.${idx.table} ${idx.definition}`);
  }
}

function assertCleanHeaders(headers?: Record<string, string>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(headers ?? {})) {
    if (FORBIDDEN_EGRESS_HEADERS.has(k.toLowerCase())) {
      throw new InvalidInput(`Header "${k}" is forbidden on notification egress target`);
    }
    out[k] = v;
  }
  return out;
}

/** Case-insensitively strips any reserved delivery headers before applying authoritative wire headers. */
function sanitizeOutboundCustomHeaders(headers?: Record<string, string>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(headers ?? {})) {
    if (FORBIDDEN_EGRESS_HEADERS.has(k.toLowerCase())) continue;
    out[k] = v;
  }
  return out;
}

function truncateError(msg: string, maxLen = 400): string {
  return msg.length <= maxLen ? msg : msg.slice(0, maxLen);
}

function parseTimestampMs(value: unknown): number {
  if (value instanceof Date) return value.getTime();
  if (typeof value === 'number') return value;
  if (typeof value === 'string') return Date.parse(value);
  return Number.NaN;
}

type DailyDeliveryCapReservation = {
  utcDay: string;
  targetScopeId: string;
  ruleId: string | null;
};

function mapTargetRow(row: Record<string, unknown>): NotificationEgressTargetRecord {
  const idempotentReceiver = Boolean(row.idempotent_receiver);
  const rawHeaders = row.headers && typeof row.headers === 'object' && !Array.isArray(row.headers)
    ? (row.headers as Record<string, string>)
    : {};
  return {
    id: String(row.id),
    owner: String(row.owner),
    ontology: String(row.ontology),
    name: String(row.name),
    egressType: normalizeNotificationEgressType(String(row.egress_type)) ?? 'webhook',
    ...(row.egress_type === 'agent_run' && row.workflow ? { workflow: String(row.workflow) } : {}),
    url: String(row.url),
    headers: rawHeaders,
    bearerTokenSecretRef: row.bearer_token_secret_ref == null ? null : String(row.bearer_token_secret_ref),
    signingSecretRef: row.signing_secret_ref == null ? null : String(row.signing_secret_ref),
    dailyDeliveryLimit: Number(row.daily_delivery_limit),
    timeoutMs: Number(row.timeout_ms),
    requireBusinessCodeZero: Boolean(row.require_business_code_zero),
    idempotentReceiver,
    enabled: Boolean(row.enabled),
    deliverySemantics: NOTIFICATION_DELIVERY_SEMANTICS,
    duplicateRiskOnRetry: !idempotentReceiver,
    createdAt: row.created_at instanceof Date ? row.created_at.toISOString() : String(row.created_at),
    updatedAt: row.updated_at instanceof Date ? row.updated_at.toISOString() : String(row.updated_at),
  };
}

function parseStaticTargetsFromEnv(
  env: NodeJS.ProcessEnv,
  allowLocalHttp: boolean,
): Map<string, NotificationEgressTargetConfig> {
  const map = new Map<string, NotificationEgressTargetConfig>();
  const rawJson = foundryEnv('NOTIFICATION_EGRESS_TARGETS_JSON', env)?.trim();
  if (!rawJson) return map;
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawJson);
  } catch (error) {
    throw new InvalidInput(
      `Invalid FOUNDRY_NOTIFICATION_EGRESS_TARGETS_JSON: ${error instanceof Error ? error.message : 'parse error'}`,
    );
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new InvalidInput('FOUNDRY_NOTIFICATION_EGRESS_TARGETS_JSON must be a JSON object');
  }
  for (const [name, entry] of Object.entries(parsed as Record<string, unknown>)) {
    if (typeof entry === 'string') {
      validateHttpJsonUrlBase(entry, allowLocalHttp);
      const egressType = name.toLowerCase().startsWith('feishu') ? 'feishu_webhook' : 'webhook';
      map.set(name, {
        name,
        egressType,
        url: entry,
        dailyDeliveryLimit: DEFAULT_TARGET_DAILY_DELIVERY_LIMIT,
        timeoutMs: DEFAULT_EGRESS_TIMEOUT_MS,
        requireBusinessCodeZero: egressType === 'feishu_webhook',
        idempotentReceiver: false,
        enabled: true,
      });
    } else if (entry && typeof entry === 'object' && !Array.isArray(entry)) {
      const obj = entry as Record<string, unknown>;
      const url = typeof obj.url === 'string' ? obj.url.trim() : '';
      if (!url) throw new InvalidInput(`Static egress target "${name}" requires url`);
      validateHttpJsonUrlBase(url, allowLocalHttp);
      const egressType = normalizeNotificationEgressType(typeof obj.egressType === 'string' ? obj.egressType : undefined)
        ?? (name.toLowerCase().startsWith('feishu') ? 'feishu_webhook' : 'webhook');
      if (egressType === 'agent_run') throw new InvalidInput('Agent run targets require registration in the owner registry');
      map.set(name, {
        name,
        egressType,
        url,
        headers: assertCleanHeaders(obj.headers as Record<string, string> | undefined),
        bearerToken: typeof obj.bearerToken === 'string' ? obj.bearerToken : undefined,
        bearerTokenSecretRef: typeof obj.bearerTokenSecretRef === 'string' ? obj.bearerTokenSecretRef : undefined,
        signingSecret: typeof obj.signingSecret === 'string' ? obj.signingSecret : undefined,
        signingSecretRef: typeof obj.signingSecretRef === 'string' ? obj.signingSecretRef : undefined,
        dailyDeliveryLimit: typeof obj.dailyDeliveryLimit === 'number'
          ? Math.min(MAX_TARGET_DAILY_DELIVERY_LIMIT, Math.max(1, Math.floor(obj.dailyDeliveryLimit)))
          : DEFAULT_TARGET_DAILY_DELIVERY_LIMIT,
        timeoutMs: typeof obj.timeoutMs === 'number'
          ? Math.min(MAX_EGRESS_TIMEOUT_MS, Math.max(MIN_EGRESS_TIMEOUT_MS, Math.floor(obj.timeoutMs)))
          : DEFAULT_EGRESS_TIMEOUT_MS,
        requireBusinessCodeZero: Boolean(obj.requireBusinessCodeZero ?? (egressType === 'feishu_webhook')),
        idempotentReceiver: Boolean(obj.idempotentReceiver ?? false),
        enabled: obj.enabled !== false,
      });
    }
  }
  return map;
}

interface HttpPostResult {
  statusCode: number;
  oversized?: boolean;
  body: Buffer;
  headers: http.IncomingHttpHeaders;
}

/**
 * SSRF-pinned HTTP(S) POST that strictly distinguishes pre-send transport failures from
 * post-send / post-receive disconnects (`afterSend = true`).
 */
async function pinnedEgressPost(
  url: URL,
  bodyBytes: Buffer,
  headers: Record<string, string>,
  options: {
    timeoutMs: number;
    resolveAddresses: typeof defaultDnsLookup;
    signal?: AbortSignal;
  },
): Promise<HttpPostResult> {
  const cleanHost = url.hostname.replace(/^\[|\]$/g, '');
  const transport = url.protocol === 'https:' ? https : http;
  const customLookup: LookupFunction = (hostname, lookupOpts, cb) => {
    const opts = typeof lookupOpts === 'number' ? { family: lookupOpts } : lookupOpts;
    options.resolveAddresses(hostname).then(
      records => {
        const filtered = opts.family && opts.family !== 0
          ? records.filter(r => r.family === opts.family)
          : records;
        if (!filtered.length) {
          cb(new InvalidInput('Notification egress host did not resolve to a compatible IP address') as NodeJS.ErrnoException, '', 4);
          return;
        }
        if (opts.all) {
          (cb as (err: NodeJS.ErrnoException | null, addresses: LookupAddress[]) => void)(null, filtered);
        } else {
          cb(null, filtered[0]!.address, filtered[0]!.family);
        }
      },
      err => cb(err as NodeJS.ErrnoException, '', 4),
    );
  };

  return new Promise<HttpPostResult>((resolvePromise, rejectPromise) => {
    let settled = false;
    let requestSent = false;
    let connectionReady = false;
    let activeSocket: { bytesWritten?: number } | undefined;

    const didSend = () => requestSent || Boolean(activeSocket && (activeSocket.bytesWritten ?? 0) > 0);

    const finish = (err?: unknown, result?: HttpPostResult) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (options.signal) options.signal.removeEventListener('abort', onAbort);
      if (err instanceof Error) Object.assign(err, { connectionReady });
      if (err !== undefined) rejectPromise(err);
      else resolvePromise(result!);
    };

    const req = transport.request(
      {
        protocol: url.protocol,
        hostname: cleanHost,
        port: url.port ? Number(url.port) : undefined,
        path: `${url.pathname}${url.search}`,
        method: 'POST',
        headers: {
          ...headers,
          'content-length': String(bodyBytes.byteLength),
        },
        agent: false,
        lookup: customLookup,
        ...(url.protocol === 'https:'
          ? {
              rejectUnauthorized: true,
              ...(isIP(cleanHost) ? {} : { servername: cleanHost }),
            }
          : {}),
      },
      res => {
        requestSent = true;
        const chunks: Buffer[] = [];
        let total = 0;
        const maxResponseBytes = 256 * 1024;
        res.on('data', (chunk: Buffer | string) => {
          if (settled) return;
          const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
          total += buf.byteLength;
          if (total <= maxResponseBytes) chunks.push(buf);
        });
        res.on('end', () => {
          if (!res.complete) {
            const err = new Error('Egress receiver terminated HTTP response prematurely');
            (err as Error & { afterSend?: boolean }).afterSend = true;
            finish(err);
            return;
          }
          finish(undefined, {
            statusCode: res.statusCode ?? 0,
            body: Buffer.concat(chunks),
            oversized: total > maxResponseBytes,
            headers: res.headers,
          });
        });
        res.on('aborted', () => {
          const err = new Error('Egress receiver aborted HTTP response before completion');
          (err as Error & { afterSend?: boolean }).afterSend = true;
          finish(err);
        });
        res.on('error', err => {
          (err as Error & { afterSend?: boolean }).afterSend = true;
          finish(err);
        });
      },
    );

    req.on('socket', socket => {
      activeSocket = socket;
      // A fresh socket can buffer bytes before TCP or TLS is ready. After
      // readiness even a routing error can occur while reading the receipt.
      socket.once(url.protocol === 'https:' ? 'secureConnect' : 'connect', () => { connectionReady = true; });
    });

    const onAbort = () => {
      const err = new Error('Notification egress delivery aborted');
      (err as Error & { afterSend?: boolean }).afterSend = didSend();
      finish(err);
      req.destroy(err);
    };
    if (options.signal) {
      if (options.signal.aborted) {
        onAbort();
        return;
      }
      options.signal.addEventListener('abort', onAbort, { once: true });
    }

    const timer = setTimeout(() => {
      const err = Object.assign(new Error(`Notification egress timed out after ${options.timeoutMs}ms`), { code: 'TIMEOUT' });
      (err as Error & { afterSend?: boolean }).afterSend = didSend();
      finish(err);
      req.destroy(err);
    }, options.timeoutMs);
    timer.unref();

    req.on('error', err => {
      const code = (err as NodeJS.ErrnoException)?.code;
      // ECONNRESET / EPIPE / socket hang up after socket connection/write means receiver may have received payload.
      const postSendErr = didSend()
        || code === 'ECONNRESET'
        || code === 'EPIPE'
        || /socket hang up/i.test(err.message);
      (err as Error & { afterSend?: boolean }).afterSend = postSendErr;
      finish(err);
    });
    req.on('finish', () => {
      requestSent = true;
    });
    req.end(bodyBytes);
  });
}

interface ParsedReceiptOutcome {
  outcome: NotificationDeliveryAttemptOutcome;
  resultingState: Exclude<NotificationDeliveryState, 'local_only'>;
  retry?: boolean;
  httpStatus: number;
  businessCode: string | null;
  receiptId: string | null;
  error: string | null;
}

/**
 * Evaluates the strict per-egress receipt contract (`msg_69b396971e2c`).
 * - Feishu (`feishu_webhook`): HTTP 2xx is NOT sufficient; MUST parse JSON object and prove
 *   explicit numeric `code === 0` OR `StatusCode === 0` (with no conflicting non-zero field).
 * - Generic Webhook (`webhook`): requires HTTP 2xx AND rejects explicit business rejection
 *   (`ok === false`, `success === false`, `accepted === false`, non-zero numeric `code`/`StatusCode`/`errcode`,
 *   or missing explicit business success when `requireBusinessCodeZero: true`).
 */
export function evaluateEgressReceipt(
  egressType: 'webhook' | 'feishu_webhook' | 'agent_run',
  res: HttpPostResult,
  options: { requireBusinessCodeZero?: boolean; attemptId: string },
): ParsedReceiptOutcome {
  if (egressType === 'agent_run') return agentRunReceipt(res.statusCode, res.oversized ? Buffer.alloc(0) : res.body);
  const status = res.statusCode;
  if (status < 200 || status >= 300) {
    return {
      outcome: 'transport_rejected',
      resultingState: 'rejected',
      httpStatus: status,
      businessCode: null,
      receiptId: null,
      error: status >= 300 && status < 400 ? `REDIRECT_FORBIDDEN_${status}` : `HTTP_${status}`,
    };
  }

  let jsonBody: Record<string, unknown> | null = null;
  const text = res.body.toString('utf8').trim();
  if (text.length > 0) {
    try {
      const parsed: unknown = JSON.parse(text);
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        jsonBody = parsed as Record<string, unknown>;
      }
    } catch {
      jsonBody = null;
    }
  }

  const dataObj = jsonBody?.data && typeof jsonBody.data === 'object' && !Array.isArray(jsonBody.data)
    ? (jsonBody.data as Record<string, unknown>)
    : undefined;
  const headerReceipt =
    (typeof res.headers['x-mdn-receipt-id'] === 'string' && res.headers['x-mdn-receipt-id'].trim())
    || (typeof res.headers['x-foundry-receipt-id'] === 'string' && res.headers['x-foundry-receipt-id'].trim())
    || (typeof res.headers['x-request-id'] === 'string' && res.headers['x-request-id'].trim())
    || null;
  const bodyReceipt =
    (typeof jsonBody?.receiptId === 'string' && jsonBody.receiptId.trim())
    || (typeof jsonBody?.receipt_id === 'string' && jsonBody.receipt_id.trim())
    || (typeof jsonBody?.providerMessageId === 'string' && jsonBody.providerMessageId.trim())
    || (typeof jsonBody?.message_id === 'string' && jsonBody.message_id.trim())
    || (typeof dataObj?.message_id === 'string' && dataObj.message_id.trim())
    || null;
  const receiptId = bodyReceipt ?? headerReceipt ?? `http:${status}:${options.attemptId}`;

  const rawMsg =
    (typeof jsonBody?.msg === 'string' && jsonBody.msg.trim())
    || (typeof jsonBody?.StatusMessage === 'string' && jsonBody.StatusMessage.trim())
    || (typeof jsonBody?.message === 'string' && jsonBody.message.trim())
    || (typeof jsonBody?.error === 'string' && jsonBody.error.trim())
    || null;

  if (egressType === 'feishu_webhook') {
    if (!jsonBody) {
      return {
        outcome: 'business_rejected',
        resultingState: 'rejected',
        httpStatus: status,
        businessCode: 'NON_JSON_BODY',
        receiptId: null,
        error: 'Feishu egress returned HTTP 2xx with non-JSON or empty response body',
      };
    }
    const hasCode = Object.hasOwn(jsonBody, 'code') && jsonBody.code !== undefined;
    const hasStatusCode = Object.hasOwn(jsonBody, 'StatusCode') && jsonBody.StatusCode !== undefined;
    const codeIsZero = hasCode && typeof jsonBody.code === 'number' && jsonBody.code === 0;
    const statusCodeIsZero = hasStatusCode && typeof jsonBody.StatusCode === 'number' && jsonBody.StatusCode === 0;
    const codeIsNonZero = hasCode && !(typeof jsonBody.code === 'number' && jsonBody.code === 0);
    const statusCodeIsNonZero = hasStatusCode && !(typeof jsonBody.StatusCode === 'number' && jsonBody.StatusCode === 0);

    if ((codeIsZero || statusCodeIsZero) && !codeIsNonZero && !statusCodeIsNonZero) {
      return {
        outcome: 'delivered',
        resultingState: 'delivered',
        httpStatus: status,
        businessCode: '0',
        receiptId,
        error: null,
      };
    }

    const rejectedCode = codeIsNonZero
      ? String(jsonBody.code)
      : statusCodeIsNonZero
        ? String(jsonBody.StatusCode)
        : 'MISSING_BUSINESS_CODE';
    return {
      outcome: 'business_rejected',
      resultingState: 'rejected',
      httpStatus: status,
      businessCode: rejectedCode,
      receiptId: null,
      error: truncateError(rawMsg ? `Feishu rejected (${rejectedCode}): ${rawMsg}` : `Feishu business rejection (${rejectedCode})`),
    };
  }

  // Generic HTTP Webhook receipt evaluation
  if (jsonBody) {
    if (jsonBody.ok === false || jsonBody.success === false || jsonBody.accepted === false) {
      const code = jsonBody.code ?? jsonBody.StatusCode ?? jsonBody.errcode ?? 'FALSE';
      return {
        outcome: 'business_rejected',
        resultingState: 'rejected',
        httpStatus: status,
        businessCode: String(code),
        receiptId: null,
        error: truncateError(rawMsg ? `Webhook rejected: ${rawMsg}` : 'Webhook returned explicit business rejection flag'),
      };
    }
    for (const key of ['code', 'StatusCode', 'errcode'] as const) {
      const val = jsonBody[key];
      if (typeof val === 'number' && Number.isFinite(val) && val !== 0) {
        return {
          outcome: 'business_rejected',
          resultingState: 'rejected',
          httpStatus: status,
          businessCode: String(val),
          receiptId: null,
          error: truncateError(rawMsg ? `Webhook business rejection (${val}): ${rawMsg}` : `Webhook business rejection (${key}=${val})`),
        };
      }
    }
  }

  if (options.requireBusinessCodeZero) {
    const explicitSuccess = Boolean(
      jsonBody
      && (
        (typeof jsonBody.code === 'number' && jsonBody.code === 0)
        || (typeof jsonBody.StatusCode === 'number' && jsonBody.StatusCode === 0)
        || jsonBody.ok === true
        || jsonBody.success === true
        || jsonBody.accepted === true
      ),
    );
    if (!explicitSuccess) {
      return {
        outcome: 'business_rejected',
        resultingState: 'rejected',
        httpStatus: status,
        businessCode: 'MISSING_BUSINESS_SUCCESS',
        receiptId: null,
        error: 'Webhook target requires explicit JSON business success receipt',
      };
    }
  }

  const rawCode = jsonBody?.code ?? jsonBody?.StatusCode ?? jsonBody?.errcode;
  const businessCode = typeof rawCode === 'number' || typeof rawCode === 'string' ? String(rawCode) : null;
  return {
    outcome: 'delivered',
    resultingState: 'delivered',
    httpStatus: status,
    businessCode,
    receiptId,
    error: null,
  };
}

function buildEgressPayload(
  notification: ProcessNotificationRecord,
  target: NotificationEgressTargetConfig,
  attemptNumber: number,
  signingSecret?: string,
): Buffer {
  const deliveryId = notification.deliveryId
    ?? notificationDeliveryId(notification.owner, notification.tenantId, notification.id, notification.dedupKey);
  const metadata = {
    notification_id: notification.id,
    delivery_id: deliveryId,
    attempt_number: attemptNumber,
    delivery_semantics: NOTIFICATION_DELIVERY_SEMANTICS,
    duplicate_risk_on_retry: !target.idempotentReceiver,
    owner: notification.owner,
    tenant_id: notification.tenantId,
    ontology: notification.ontology,
    rule_id: notification.rule,
    dedup_key: notification.dedupKey,
    occurrence_count: notification.occurrenceCount,
    first_seen_at: notification.firstSeenAt,
    last_seen_at: notification.lastSeenAt,
  };

  if (target.egressType === 'feishu_webhook') {
    const text = notification.message
      ? `${notification.message}${notification.occurrenceCount > 1 ? ` (x${notification.occurrenceCount})` : ''}`
      : `[MDN Foundry] Notification ${notification.id}`;
    const body: Record<string, unknown> = {
      msg_type: 'text',
      content: { text },
      mdn_delivery: metadata,
    };
    if (signingSecret) {
      const timestamp = String(Math.floor(Date.now() / 1000));
      const sign = createHmac('sha256', `${timestamp}\n${signingSecret}`).update('').digest('base64');
      body.timestamp = timestamp;
      body.sign = sign;
    }
    return Buffer.from(JSON.stringify(body), 'utf8');
  }

  return Buffer.from(
    JSON.stringify({
      notificationId: notification.id,
      deliveryId,
      attemptNumber,
      deliverySemantics: NOTIFICATION_DELIVERY_SEMANTICS,
      duplicateRiskOnRetry: !target.idempotentReceiver,
      owner: notification.owner,
      tenantId: notification.tenantId,
      ontology: notification.ontology,
      ruleId: notification.rule,
      object: notification.object,
      process: notification.process,
      sequence: notification.sequence,
      dedupKey: notification.dedupKey,
      occurrenceCount: notification.occurrenceCount,
      firstSeenAt: notification.firstSeenAt,
      lastSeenAt: notification.lastSeenAt,
      message: notification.message,
    }),
    'utf8',
  );
}

export class NotificationEgressDispatcher {
  private readonly allowLocalHttp: boolean;
  private readonly secrets?: NotificationEgressSecretResolver;
  private readonly allowedSecretRefs?: readonly string[];
  private readonly configuredClaimLeaseMs?: number;
  private readonly dnsLookup: typeof defaultDnsLookup;
  private readonly agentRoute: (url: string) => AgentRunRoute;
  private readonly staticTargets: Map<string, NotificationEgressTargetConfig>;
  private readonly excludeDataHealthAlerts: boolean;
  private readonly clock: () => Date;

  constructor(private readonly db: Database, options: NotificationEgressDispatcherOptions = {}) {
    const env = options.env ?? process.env;
    this.allowLocalHttp = options.allowLocalHttp ?? configuredAllowLocalHttp(env);
    this.secrets = options.secrets ?? configuredComponentSourceSecrets(env);
    this.allowedSecretRefs = options.allowedSecretRefs ?? configuredNotificationEgressSecretAllowlist(env);
    this.configuredClaimLeaseMs = options.claimLeaseMs !== undefined
      ? Math.min(300_000, Math.max(500, Math.floor(options.claimLeaseMs)))
      : undefined;
    this.dnsLookup = options.dnsLookup ?? defaultDnsLookup;
    this.agentRoute = url => agentRunRoute(url, env, this.allowLocalHttp);
    this.excludeDataHealthAlerts = Boolean(options.excludeDataHealthAlerts);
    this.clock = options.now ?? (() => new Date());
    this.staticTargets = parseStaticTargetsFromEnv(env, this.allowLocalHttp);
    for (const [name, raw] of Object.entries(options.staticTargets ?? {})) {
      validateHttpJsonUrlBase(raw.url, this.allowLocalHttp);
      const egressType = normalizeNotificationEgressType(raw.egressType)
        ?? (name.toLowerCase().startsWith('feishu') ? 'feishu_webhook' : 'webhook');
      if (egressType === 'agent_run') throw new InvalidInput('Agent run targets require registration in the owner registry');
      this.staticTargets.set(name, {
        name,
        egressType,
        url: raw.url,
        headers: assertCleanHeaders(raw.headers),
        bearerToken: raw.bearerToken,
        bearerTokenSecretRef: raw.bearerTokenSecretRef,
        signingSecret: raw.signingSecret,
        signingSecretRef: raw.signingSecretRef,
        dailyDeliveryLimit: raw.dailyDeliveryLimit !== undefined
          ? Math.min(MAX_TARGET_DAILY_DELIVERY_LIMIT, Math.max(1, Math.floor(raw.dailyDeliveryLimit)))
          : DEFAULT_TARGET_DAILY_DELIVERY_LIMIT,
        timeoutMs: raw.timeoutMs !== undefined
          ? Math.min(MAX_EGRESS_TIMEOUT_MS, Math.max(MIN_EGRESS_TIMEOUT_MS, Math.floor(raw.timeoutMs)))
          : DEFAULT_EGRESS_TIMEOUT_MS,
        requireBusinessCodeZero: raw.requireBusinessCodeZero ?? (egressType === 'feishu_webhook'),
        idempotentReceiver: raw.idempotentReceiver ?? false,
        enabled: raw.enabled ?? true,
      });
    }
  }

  /** Registers or updates a native external delivery egress target under the caller's RLS scope. */
  async registerTarget(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
  ): Promise<NotificationEgressTargetRecord> {
    requireScope(access.principal, 'ontology:write');
    await access.refresh();
    access.require(model.document.id, 'view_definition', model.document.id);
    access.requireWriteScope(access.principal.owner);
    const input = registerNotificationEgressTargetSchema.parse(raw);
    const egressType = normalizeNotificationEgressType(input.egressType) ?? 'webhook';
    if (egressType !== 'agent_run') validateHttpJsonUrlBase(input.url, this.allowLocalHttp);
    const cleanHeaders = assertCleanHeaders(input.headers);
    authorizeNotificationEgressSecretRef(
      access,
      model.document.id,
      input.name,
      input.bearerTokenSecretRef,
      this.allowedSecretRefs,
    );
    authorizeNotificationEgressSecretRef(
      access,
      model.document.id,
      input.name,
      input.signingSecretRef,
      this.allowedSecretRefs,
    );
    if (egressType === 'agent_run') {
      if (!input.enabled) {
        // Disabling an existing target must work during DNS outages and after policy revocation.
        // Match the whole registration in the update so this can only turn delivery off.
        const disabled = await this.db.withOwner(access.actorOwner, () => this.db.query(
          `UPDATE ${this.db.schema}.notification_egress_targets SET enabled = false, updated_at = now()
            WHERE owner = $1 AND ontology = $2 AND name = $3 AND egress_type = 'agent_run'
              AND url = $4 AND workflow = $5 AND bearer_token_secret_ref = $6
              AND daily_delivery_limit = $7 AND timeout_ms = $8 AND require_business_code_zero = $9
              AND headers = '{}'::jsonb AND signing_secret_ref IS NULL AND idempotent_receiver
            RETURNING *`,
          [access.principal.owner, model.document.id, input.name, input.url, input.workflow,
            input.bearerTokenSecretRef, input.dailyDeliveryLimit, input.timeoutMs, input.requireBusinessCodeZero],
        ));
        if (disabled.rows[0]) return mapTargetRow(disabled.rows[0]);
      }
      const agentRoute = this.agentRoute(input.url);
      try {
        await resolveAgentRunAddresses(agentRoute, this.dnsLookup);
      } catch (error) {
        if (error instanceof InvalidInput) throw error;
        throw new InvalidInput('Agent run address lookup failed');
      }
    }

    return this.db.withOwner(access.actorOwner, async () => {
      const { rows: [row] } = await this.db.query<Record<string, unknown>>(
        `INSERT INTO ${this.db.schema}.notification_egress_targets (
           id, owner, ontology, name, egress_type, url, headers,
           bearer_token_secret_ref, signing_secret_ref,
           daily_delivery_limit, timeout_ms, require_business_code_zero,
           idempotent_receiver, enabled, workflow, created_at, updated_at
         )
         VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb,$8,$9,$10,$11,$12,$13,$14,$15,now(),now())
         ON CONFLICT (owner, ontology, name) DO UPDATE SET
           egress_type = excluded.egress_type,
           workflow = excluded.workflow,
           url = excluded.url,
           headers = excluded.headers,
           bearer_token_secret_ref = excluded.bearer_token_secret_ref,
           signing_secret_ref = excluded.signing_secret_ref,
           daily_delivery_limit = excluded.daily_delivery_limit,
           timeout_ms = excluded.timeout_ms,
           require_business_code_zero = excluded.require_business_code_zero,
           idempotent_receiver = excluded.idempotent_receiver,
           enabled = excluded.enabled,
           updated_at = now()
         RETURNING *`,
        [
          randomUUID(),
          access.principal.owner,
          model.document.id,
          input.name,
          egressType,
          input.url,
          JSON.stringify(cleanHeaders),
          input.bearerTokenSecretRef ?? null,
          input.signingSecretRef ?? null,
          input.dailyDeliveryLimit ?? DEFAULT_TARGET_DAILY_DELIVERY_LIMIT,
          input.timeoutMs,
          egressType === 'feishu_webhook' ? true : input.requireBusinessCodeZero,
          egressType === 'agent_run' || input.idempotentReceiver,
          input.enabled,
          input.workflow ?? null,
        ],
      );
      return mapTargetRow(row!);
    });
  }

  /** Lists registered egress targets in the caller's authorized scope. */
  async listTargets(access: Access, model: PublishedOntology): Promise<NotificationEgressTargetRecord[]> {
    requireScope(access.principal, 'ontology:read');
    access.require(model.document.id, 'view_definition', model.document.id);
    access.requireReadScope(access.principal.owner);
    return this.db.withOwner(access.actorOwner, async () => {
      const { rows } = await this.db.query<Record<string, unknown>>(
        `SELECT * FROM ${this.db.schema}.notification_egress_targets
          WHERE owner = $1 AND ontology = $2
          ORDER BY name ASC`,
        [access.principal.owner, model.document.id],
      );
      return rows.map(mapTargetRow);
    });
  }

  /** Deletes a registered egress target by name in the caller's authorized scope. */
  async deleteTarget(access: Access, model: PublishedOntology, raw: unknown): Promise<{ name: string; deleted: boolean }> {
    requireScope(access.principal, 'ontology:write');
    access.require(model.document.id, 'view_definition', model.document.id);
    access.requireWriteScope(access.principal.owner);
    const { name } = deleteNotificationEgressTargetSchema.parse(raw);
    return this.db.withOwner(access.actorOwner, async () => {
      const { rowCount } = await this.db.query(
        `DELETE FROM ${this.db.schema}.notification_egress_targets
          WHERE owner = $1 AND ontology = $2 AND name = $3`,
        [access.principal.owner, model.document.id, name],
      );
      if (!rowCount) throw new NotFound(`Notification egress target "${name}" not found`);
      return { name, deleted: true };
    });
  }

  private async resolveTargetConfig(
    owner: string,
    ontology: string,
    targetName: string,
    client?: Sql,
  ): Promise<
    | { status: 'found'; config: NotificationEgressTargetConfig }
    | { status: 'disabled'; name: string }
    | { status: 'missing' }
  > {
    const reg = (
      await this.db.query<{ present: string | null }>(
        `SELECT to_regclass($1)::text AS present`,
        [`${this.db.schema}.notification_egress_targets`],
        client,
      )
    ).rows[0]?.present;
    if (reg) {
      // Query WITHOUT filtering `enabled = true` so an explicitly disabled registered target
      // ALWAYS fails closed and NEVER falls through to a same-name, `*`, or `default` static target.
      const row = (
        await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${this.db.schema}.notification_egress_targets
            WHERE owner = $1 AND ontology = $2 AND name = $3
            LIMIT 1`,
          [owner, ontology, targetName],
          client,
        )
      ).rows[0];
      if (row) {
        const mapped = mapTargetRow(row);
        if (!mapped.enabled) {
          return { status: 'disabled', name: mapped.name };
        }
        return {
          status: 'found',
          config: {
            name: mapped.name,
            egressType: mapped.egressType,
            workflow: mapped.workflow,
            url: mapped.url,
            headers: mapped.headers,
            bearerTokenSecretRef: mapped.bearerTokenSecretRef ?? undefined,
            signingSecretRef: mapped.signingSecretRef ?? undefined,
            dailyDeliveryLimit: mapped.dailyDeliveryLimit,
            timeoutMs: mapped.timeoutMs,
            requireBusinessCodeZero: mapped.requireBusinessCodeZero,
            idempotentReceiver: mapped.idempotentReceiver,
            enabled: mapped.enabled,
          },
        };
      }
    }
    const staticCfg = this.staticTargets.get(targetName) ?? this.staticTargets.get('*') ?? this.staticTargets.get('default');
    if (!staticCfg) return { status: 'missing' };
    return staticCfg.enabled ? { status: 'found', config: staticCfg } : { status: 'disabled', name: staticCfg.name };
  }

  /**
   * Atomically checks and reserves a daily delivery slot for BOTH the target cap and (when
   * configured on `object_rules`) the rule's daily delivery/run cap in PostgreSQL.
   * Persisted in PG so worker/gateway restarts can NEVER bypass daily caps.
   */
  private async checkAndReserveDailyDeliveryCapTx(
    tx: Sql,
    params: {
      owner: string;
      ontology: string;
      ruleId: string;
      targetName: string;
      targetDailyLimit: number;
      now: Date;
    },
  ): Promise<{ allowed: boolean; reason?: string; reservation?: DailyDeliveryCapReservation }> {
    const s = this.db.schema;
    const utcDay = params.now.toISOString().slice(0, 10);
    const nowIso = params.now.toISOString();

    // 1. Target-level daily delivery cap
    const targetScopeId = `${params.owner}:${params.ontology}:${params.targetName}`;
    const targetCounter = (
      await this.db.query<{ delivery_count: number }>(
        `INSERT INTO ${s}.notification_egress_daily_counters (scope_kind, scope_id, utc_day, owner, ontology, delivery_count, updated_at)
         VALUES ('target', $1, $2::date, $3, $4, 0, $5::timestamptz)
         ON CONFLICT (scope_kind, scope_id, utc_day) DO UPDATE SET updated_at = excluded.updated_at
         RETURNING delivery_count`,
        [targetScopeId, utcDay, params.owner, params.ontology, nowIso],
        tx,
      )
    ).rows[0]!;
    if (Number(targetCounter.delivery_count) >= params.targetDailyLimit) {
      return {
        allowed: false,
        reason: `DAILY_TARGET_DELIVERY_LIMIT_EXCEEDED (${targetCounter.delivery_count}/${params.targetDailyLimit})`,
      };
    }

    // 2. Rule-level daily delivery cap (if the originating rule exists in object_rules)
    const ruleRow = (
      await this.db.query<{ daily_limit: number | null }>(
        `SELECT LEAST(10000, GREATEST(1, COALESCE((body->>'dailyRunLimit')::int, 1000))) AS daily_limit
           FROM ${s}.object_rules
          WHERE id = $1`,
        [params.ruleId],
        tx,
      )
    ).rows[0];
    const ruleDailyLimit = ruleRow?.daily_limit != null ? Number(ruleRow.daily_limit) : null;
    if (ruleDailyLimit !== null) {
      const ruleCounter = (
        await this.db.query<{ delivery_count: number }>(
          `INSERT INTO ${s}.notification_egress_daily_counters (scope_kind, scope_id, utc_day, owner, ontology, delivery_count, updated_at)
           VALUES ('rule', $1, $2::date, $3, $4, 0, $5::timestamptz)
           ON CONFLICT (scope_kind, scope_id, utc_day) DO UPDATE SET updated_at = excluded.updated_at
           RETURNING delivery_count`,
          [params.ruleId, utcDay, params.owner, params.ontology, nowIso],
          tx,
        )
      ).rows[0]!;
      if (Number(ruleCounter.delivery_count) >= ruleDailyLimit) {
        return {
          allowed: false,
          reason: `DAILY_RULE_DELIVERY_LIMIT_EXCEEDED (${ruleCounter.delivery_count}/${ruleDailyLimit})`,
        };
      }
      await this.db.query(
        `UPDATE ${s}.notification_egress_daily_counters
            SET delivery_count = delivery_count + 1, updated_at = $3::timestamptz
          WHERE scope_kind = 'rule' AND scope_id = $1 AND utc_day = $2::date`,
        [params.ruleId, utcDay, nowIso],
        tx,
      );
    }

    await this.db.query(
      `UPDATE ${s}.notification_egress_daily_counters
          SET delivery_count = delivery_count + 1, updated_at = $3::timestamptz
        WHERE scope_kind = 'target' AND scope_id = $1 AND utc_day = $2::date`,
      [targetScopeId, utcDay, nowIso],
      tx,
    );
    return {
      allowed: true,
      reservation: {
        utcDay,
        targetScopeId,
        ruleId: ruleDailyLimit !== null ? params.ruleId : null,
      },
    };
  }

  private async refundDailyDeliveryCapTx(
    tx: Sql,
    reservation: DailyDeliveryCapReservation,
    now: Date,
  ): Promise<void> {
    const s = this.db.schema;
    const nowIso = now.toISOString();
    await this.db.query(
      `UPDATE ${s}.notification_egress_daily_counters
          SET delivery_count = GREATEST(0, delivery_count - 1), updated_at = $3::timestamptz
        WHERE scope_kind = 'target' AND scope_id = $1 AND utc_day = $2::date`,
      [reservation.targetScopeId, reservation.utcDay, nowIso],
      tx,
    );
    if (reservation.ruleId) {
      await this.db.query(
        `UPDATE ${s}.notification_egress_daily_counters
            SET delivery_count = GREATEST(0, delivery_count - 1), updated_at = $3::timestamptz
          WHERE scope_kind = 'rule' AND scope_id = $1 AND utc_day = $2::date`,
        [reservation.ruleId, reservation.utcDay, nowIso],
        tx,
      );
    }
  }

  /**
   * Delivers (or retries) a single persisted notification under the caller's authorized RLS scope.
   * Reuses the notification's immutable `delivery_id`, increments `attempt_count`, enforces daily
   * caps & SSRF checks, evaluates the strict per-egress receipt contract, and appends an immutable
   * attempt audit row.
   */
  async deliverNotification(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    options?: { signal?: AbortSignal; now?: Date },
  ): Promise<NotificationDeliveryResult> {
    requireScope(access.principal, 'ontology:write');
    access.require(model.document.id, 'view_definition', model.document.id);
    access.requireWriteScope(access.principal.owner);
    const input = deliverNotificationSchema.parse(raw);
    return this.deliverNotificationScoped(
      access.principal.owner,
      access.actorOwner,
      model,
      input.notificationId,
      {
        callerAccess: access,
        allowRetryRejected: input.allowRetryRejected,
        manual: true,
        signal: options?.signal,
        now: options?.now,
      },
    );
  }

  private async releaseDeliveryClaim(actorOwner: string, notificationId: string, claimToken: string): Promise<void> {
    await this.db
      .withOwner(actorOwner, () =>
        this.db.query(
          `UPDATE ${this.db.schema}.process_notifications
              SET delivery_claim_token = NULL,
                  delivery_claim_expires_at = NULL
            WHERE id = $1 AND delivery_claim_token = $2`,
          [notificationId, claimToken],
        ),
      )
      .catch(() => {});
  }

  /**
   * Re-validates live object-read authorization and current dwell state for process-rule
   * notifications immediately prior to external HTTP dispatch so grants revoked or dwell states
   * exited AFTER inbox delivery NEVER trigger an outbound POST or leak notification data.
   */
  private async validateProcessNotificationForEgressTx(
    tx: Sql,
    model: PublishedOntology,
    owner: string,
    actorOwner: string,
    row: Record<string, unknown>,
    notification: ProcessNotificationRecord,
    registration: NotificationEgressTargetConfig,
  ): Promise<{ ok: true } | { ok: false; reason: string }> {
    const trigger = processTriggerSchema.parse(row.trigger);
    const agent = notification.egressType === 'agent_run';
    if (agent && (!String(row.request_id).startsWith('process-rule:') || notification.dedupKey
        || trigger.ruleId !== notification.rule || !notification.egressTarget)) {
      return { ok: false, reason: 'Agent runs require an uncollapsed process rule notification' };
    }
    const isProcessRule =
      String(row.request_id ?? '').startsWith('process-rule:')
      || Boolean(processLogTarget(model, trigger.process.type));
    const isHealthAlert = String(row.delivery_id ?? '').startsWith('dh_del_');
    if (!isHealthAlert && !isProcessRule) return { ok: true };

    await this.db.query('SAVEPOINT egress_process_validate', [], tx);
    try {
      const principal = decodeWorkerPrincipal(owner, row, actorOwner);
      const liveAccess = await Access.load(
        this.db,
        principal,
        tx,
      );
      if (isHealthAlert) {
        await new DataHealthEngine(this.db).authorizeAlertDelivery(liveAccess, model, notification.id, tx);
        await this.db.query('RELEASE SAVEPOINT egress_process_validate', [], tx);
        return { ok: true };
      }
      const target = processLogTarget(model, trigger.process.type);
      if (!target) throw new NotFound('The process of this rule is unavailable');
      const graph = new Objects(this.db, model, liveAccess, tx);
      if (agent) {
        requireScope(principal, 'ontology:write');
        liveAccess.requireWriteScope(owner);
        liveAccess.require(model.document.id, 'view_definition', model.document.id);
        const rule = await this.db.query(
          `SELECT 1 FROM ${this.db.schema}.object_rules
            WHERE owner=$1 AND ontology=$2 AND id=$3 AND revision=$4 AND enabled AND status='active'
              AND body->'notify'->>'egressType'='agent_run' AND body->'notify'->>'egressTarget'=$5`,
          [owner, model.document.id, trigger.ruleId, trigger.revision, notification.egressTarget], tx,
        );
        if (!rule.rowCount) throw new Conflict('Agent run rule is disabled, paused or has changed revision');
        const live = await agentBinding(this.db, owner, model.document.id, registration.name, tx, registration.dailyDeliveryLimit);
        const bound = agentBindingSchema.safeParse(row.agent_binding);
        if (!bound.success || live.workflow !== bound.data.workflow || live.destination !== bound.data.destination
          || registration.workflow !== live.workflow || !registration.bearerTokenSecretRef
          || agentDestination(registration.url, registration.bearerTokenSecretRef) !== live.destination) {
          throw new Conflict('Agent run target changed after the notification was queued');
        }
        authorizeNotificationEgressSecretRef(liveAccess, model.document.id, registration.name,
          registration.bearerTokenSecretRef, this.allowedSecretRefs);
        const log = await matchingTransition(graph, trigger.process, trigger.sequence);
        if (target.objectType !== notification.object.type || log?.properties.processId !== notification.object.id) {
          throw new PermissionDenied('The agent run transition is unavailable');
        }
      }
      const current = await graph.read(notification.object);
      // Once a POST might have arrived, a later state transition cannot settle the receipt.
      if (trigger.process.dwellSeconds && !(agent && notification.deliveryState === 'delivery_unknown')) {
        const [latest] = await readProcessTransitions(this.db, model, owner, target, tx, { latestFor: notification.object.id });
        if (latest?.sequence !== trigger.sequence || current.properties[target.property] !== trigger.process.to) {
          throw new Conflict('The instance left the state before external delivery');
        }
      }
      await this.db.query('RELEASE SAVEPOINT egress_process_validate', [], tx);
      return { ok: true };
    } catch (error) {
      if (!(error instanceof NotFound || error instanceof PermissionDenied || error instanceof Conflict)) {
        throw error;
      }
      await this.db.query('ROLLBACK TO SAVEPOINT egress_process_validate', [], tx);
      return { ok: false, reason: agent && error instanceof PermissionDenied ? 'Agent run access denied' : error.message };
    }
  }

  private async deliverNotificationScoped(
    owner: string,
    actorOwner: string,
    model: PublishedOntology,
    notificationId: string,
    options: { callerAccess?: Access; manual?: boolean; allowRetryRejected?: boolean; signal?: AbortSignal; now?: Date },
  ): Promise<NotificationDeliveryResult> {
    const s = this.db.schema;
    const ontology = model.document.id;
    const freshNow = (): Date => options.now ?? this.clock();
    const claimStartNow = freshNow();
    const claimToken = randomUUID();

    // Phase 1a: Lock row under RLS, enforce inbox validation (`state === 'delivered'`), reject
    // concurrent in-flight claims, resolve target & SSRF URL, and persist an exclusive
    // `delivery_claim_token` BEFORE releasing the row lock (and BEFORE consuming any daily cap
    // or incrementing `attempt_count`).
    const claimed = await this.db.withOwner(actorOwner, () =>
      this.db.transaction(async tx => {
        const row = (
          await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${s}.process_notifications
              WHERE id = $1 AND owner = $2 AND ontology = $3
              FOR UPDATE`,
            [notificationId, owner, ontology],
            tx,
          )
        ).rows[0];
        if (!row) throw new NotFound('Notification is unavailable');
        const notification = mapProcessNotificationRow(row as Parameters<typeof mapProcessNotificationRow>[0]);
        if (notification.state === 'dropped') {
          throw new Conflict('Notification was dropped during inbox validation and cannot be delivered externally');
        }
        if (notification.state !== 'delivered') {
          throw new Conflict('Notification must pass inbox authorization and dwell validation before external delivery');
        }
        if (!notification.egressTarget) {
          throw new Conflict('Notification has no external egressTarget configured');
        }
        if (notification.deliveryState === 'delivered') {
          throw new Conflict('Notification has already been delivered');
        }
        if (notification.deliveryState === 'rejected' && !options.allowRetryRejected) {
          throw new Conflict('Notification delivery is in rejected state; pass allowRetryRejected=true to retry');
        }
        const agent = notification.egressType === 'agent_run';
        const agentAttempts = agent ? await agentRunAttempts(this.db, notification, tx) : undefined;
        const existingClaim = row.delivery_claim_token == null ? null : String(row.delivery_claim_token);
        const existingClaimExpiresMs = row.delivery_claim_expires_at == null
          ? 0
          : parseTimestampMs(row.delivery_claim_expires_at);
        if (existingClaim && Number.isFinite(existingClaimExpiresMs) && existingClaimExpiresMs > claimStartNow.getTime()) {
          throw new Conflict('Notification delivery is already in flight');
        }

        // Only a direct delivery request can override backoff. Both sweeps follow the queue.
        const automatic = agent && !options.manual;
        if (automatic && notification.attemptCount && notification.deliveryState !== 'rejected') {
          const scheduled = await this.db.query(
            `SELECT 1 FROM ${s}.process_notification_dispatch
              WHERE notification_id=$1 AND delivery_state='pending' AND available_at <= $2::timestamptz`,
            [notification.id, claimStartNow.toISOString()], tx,
          );
          if (!scheduled.rowCount) throw new Conflict('Agent run delivery is waiting for backoff or requires reconciliation');
        }
        const deliveryId = notification.deliveryId
          ?? notificationDeliveryId(notification.owner, notification.tenantId, notification.id, notification.dedupKey);
        const resolved = await this.resolveTargetConfig(owner, ontology, notification.egressTarget, tx);
        // Never reinterpret an ordinary notification as a run, or fall back to a webhook
        // if the registered target is changed or removed. Validate before resolving a secret.
        let denied: string | undefined;
        const exhausted = automatic && agentAttempts?.exhausted;
        if (exhausted) {
          if (!existingClaim) throw new Conflict('Agent run delivery attempt limit reached');
          // A worker exited during its last allowed attempt. Settle the expired claim without another POST.
          denied = 'Agent run delivery attempt limit reached';
        } else if (resolved.status === 'found') {
          if (agent !== (resolved.config.egressType === 'agent_run')) {
            denied = 'Agent run target type does not match the notification';
          } else if (agent) {
            const validation = await this.validateProcessNotificationForEgressTx(
              tx, model, owner, actorOwner, row, notification, resolved.config,
            );
            if (!validation.ok) denied = validation.reason;
          }
        }
        const egressType = (resolved.status === 'found' && !denied ? resolved.config.egressType : null)
          ?? notification.egressType
          ?? (notification.egressTarget.toLowerCase().startsWith('feishu') ? 'feishu_webhook' : 'webhook');

        if (resolved.status !== 'found' || denied) {
          const nextAttempt = notification.attemptCount + (exhausted ? 0 : 1);
          const reason = denied ?? (resolved.status === 'disabled'
            ? `Egress target "${resolved.name}" is disabled`
            : `Egress target "${notification.egressTarget}" is not registered`);
          const attemptRow = await this.recordAttemptTx(tx, {
            notification,
            actorOwner,
            deliveryId,
            attemptNumber: nextAttempt,
            egressTarget: notification.egressTarget,
            egressType,
            outcome: 'transport_rejected',
            resultingState: 'rejected',
            httpStatus: null,
            businessCode: null,
            receiptId: null,
            error: reason,
            now: claimStartNow,
          });
          const effectiveShortCircuitState =
            notification.deliveryState === 'delivery_unknown' ? 'delivery_unknown' as const : 'rejected' as const;
          return {
            shortCircuit: {
              notificationId: notification.id,
              owner: notification.owner,
              tenantId: notification.tenantId,
              ontology: notification.ontology,
              deliveryId,
              egressTarget: notification.egressTarget,
              egressType,
              outcome: 'transport_rejected' as const,
              deliveryState: effectiveShortCircuitState,
              attemptCount: nextAttempt,
              httpStatus: null,
              businessCode: null,
              receiptId: null,
              error: attemptRow.error,
              deliverySemantics: NOTIFICATION_DELIVERY_SEMANTICS,
              duplicateRiskOnRetry: true,
              deliveredAt: null,
              reconciledAt: null,
              attempt: attemptRow,
            },
          };
        }

        const target = resolved.config;

        // Check SSRF URL validity before reserving cap or sending.
        let parsedUrl: URL;
        let agentRoute: AgentRunRoute | undefined;
        try {
          if (agent) agentRoute = this.agentRoute(target.url);
          parsedUrl = agentRoute?.url ?? validateHttpJsonUrlBase(target.url, this.allowLocalHttp);
        } catch (err) {
          const nextAttempt = notification.attemptCount + 1;
          const errMsg = truncateError(err instanceof Error ? err.message : 'SSRF_BLOCKED');
          const attemptRow = await this.recordAttemptTx(tx, {
            notification,
            actorOwner,
            deliveryId,
            attemptNumber: nextAttempt,
            egressTarget: target.name,
            egressType,
            outcome: 'transport_rejected',
            resultingState: 'rejected',
            httpStatus: null,
            businessCode: null,
            receiptId: null,
            error: errMsg,
            now: claimStartNow,
          });
          const effectiveSsrfState =
            notification.deliveryState === 'delivery_unknown' ? 'delivery_unknown' as const : 'rejected' as const;
          return {
            shortCircuit: {
              notificationId: notification.id,
              owner: notification.owner,
              tenantId: notification.tenantId,
              ontology: notification.ontology,
              deliveryId,
              egressTarget: target.name,
              egressType,
              outcome: 'transport_rejected' as const,
              deliveryState: effectiveSsrfState,
              attemptCount: nextAttempt,
              httpStatus: null,
              businessCode: null,
              receiptId: null,
              error: errMsg,
              deliverySemantics: NOTIFICATION_DELIVERY_SEMANTICS,
              duplicateRiskOnRetry: !target.idempotentReceiver,
              deliveredAt: null,
              reconciledAt: null,
              attempt: attemptRow,
            },
          };
        }

        // Enforce secret authorization BEFORE claiming/resolving secrets (deny-before-lookup -> 0 secret reads).
        const usesSecretRef = Boolean(
          (!target.bearerToken && target.bearerTokenSecretRef)
          || (!target.signingSecret && target.signingSecretRef),
        );
        if (usesSecretRef && !agent) {
          const principal = decodeWorkerPrincipal(owner, row, actorOwner);
          const secretAccess = options.callerAccess
            ? (await options.callerAccess.refresh(tx), options.callerAccess)
            : await Access.load(
                this.db,
                principal,
                tx,
              );
          if (!target.bearerToken && target.bearerTokenSecretRef) {
            authorizeNotificationEgressSecretRef(
              secretAccess,
              ontology,
              target.name,
              target.bearerTokenSecretRef,
              this.allowedSecretRefs,
            );
          }
          if (!target.signingSecret && target.signingSecretRef) {
            authorizeNotificationEgressSecretRef(
              secretAccess,
              ontology,
              target.name,
              target.signingSecretRef,
              this.allowedSecretRefs,
            );
          }
        }

        const claimLeaseMs = this.configuredClaimLeaseMs ?? Math.max(target.timeoutMs + 15_000, 30_000);
        const claimWriteNow = freshNow();
        const claimExpiresIso = new Date(claimWriteNow.getTime() + claimLeaseMs).toISOString();
        await this.db.query(
          `UPDATE ${s}.process_notifications
              SET delivery_id = COALESCE(delivery_id, $2),
                  egress_type = $3,
                  delivery_claim_token = $4,
                  delivery_claim_expires_at = $5::timestamptz
            WHERE id = $1`,
          [notification.id, deliveryId, egressType, claimToken, claimExpiresIso],
          tx,
        );

        return {
          notification,
          deliveryId,
          target,
          egressType,
          parsedUrl,
          agentRoute,
          agentAttempts,
          agentBody: agent ? agentRunPayload(notification, target.workflow!, processTriggerSchema.parse(row.trigger).revision) : undefined,
          claimLeaseMs,
          wasUnknown: notification.deliveryState === 'delivery_unknown',
        };
      }),
    );

    if ('shortCircuit' in claimed && claimed.shortCircuit) {
      return claimed.shortCircuit;
    }

    const { notification, deliveryId, target, egressType, parsedUrl, claimLeaseMs, wasUnknown } = claimed;

    // Phase 1b: Resolve optional credentials/secrets BEFORE reserving any daily delivery slot
    // or incrementing `attempt_count`. On failure, release the exclusive claim so transient
    // secret-store errors NEVER burn daily delivery quota or leave stale locks.
    let bearerToken = target.bearerToken;
    let signingSecret = target.signingSecret;
    let missingStarterCredential = false;
    try {
      if (!bearerToken && target.bearerTokenSecretRef) {
        if (!this.secrets) throw new PermissionDenied('Notification egress secret store is unavailable');
        bearerToken = await this.secrets.get(target.bearerTokenSecretRef);
      }
      if (!signingSecret && target.signingSecretRef) {
        if (!this.secrets) throw new PermissionDenied('Notification egress signing secret store is unavailable');
        signingSecret = await this.secrets.get(target.signingSecretRef);
      }
    } catch (err) {
      if (egressType !== 'agent_run') {
        await this.releaseDeliveryClaim(actorOwner, notification.id, claimToken);
        throw err;
      }
      missingStarterCredential = true;
    }

    // Phase 1c: Verify our exclusive claim lease is STILL live using fresh millisecond-accurate
    // timestamps, re-validate live process-rule object-read grants & current dwell state, reserve
    // daily cap, re-check the live clock AFTER daily-counter queries so an expired lease can NEVER
    // be renewed with a stale timestamp, renew via CAS, and allocate monotonic `attempt_count`.
    const reserved = await this.db.withOwner(actorOwner, () =>
      this.db.transaction(async tx => {
        const row = (
          await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${s}.process_notifications
              WHERE id = $1 AND owner = $2 AND ontology = $3
              FOR UPDATE`,
            [notification.id, owner, ontology],
            tx,
          )
        ).rows[0];
        if (!row) throw new NotFound('Notification is unavailable');
        const current = mapProcessNotificationRow(row as Parameters<typeof mapProcessNotificationRow>[0]);
        const preSendCheckNow = freshNow();
        const liveClaimToken = String(row.delivery_claim_token ?? '');
        const liveClaimExpiresMs = row.delivery_claim_expires_at == null
          ? 0
          : parseTimestampMs(row.delivery_claim_expires_at);
        if (
          current.deliveryState === 'delivered'
          || liveClaimToken !== claimToken
          || !Number.isFinite(liveClaimExpiresMs)
          || liveClaimExpiresMs <= preSendCheckNow.getTime()
        ) {
          throw new Conflict('Notification delivery claim expired or was superseded before outbound send');
        }

        // Re-validate object-read authorization & current dwell state before touching daily cap.
        const validation = egressType === 'agent_run' && (missingStarterCredential || !bearerToken)
          ? { ok: false as const, reason: 'Agent run starter credential is unavailable' }
          : await this.validateProcessNotificationForEgressTx(tx, model, owner, actorOwner, row, current, target);
        if (!validation.ok) {
          const nextAttempt = current.attemptCount + 1;
          if (egressType !== 'agent_run') await this.db.query(
            `UPDATE ${s}.process_notifications
                SET state = 'dropped',
                    reason = $2
              WHERE id = $1 AND delivery_claim_token = $3`,
            [current.id, validation.reason, claimToken],
            tx,
          );
          const inbox: ProcessNotificationRecord = egressType === 'agent_run' ? current : { ...current, state: 'dropped' };
          const attemptRow = await this.recordAttemptTx(tx, {
            notification: inbox,
            actorOwner,
            deliveryId,
            attemptNumber: nextAttempt,
            egressTarget: target.name,
            egressType,
            outcome: 'transport_rejected',
            resultingState: 'rejected',
            httpStatus: null,
            businessCode: null,
            receiptId: null,
            error: validation.reason,
            claimToken,
            now: freshNow(),
          });
          return {
            shortCircuit: {
              notificationId: current.id,
              owner: current.owner,
              tenantId: current.tenantId,
              ontology: current.ontology,
              deliveryId,
              egressTarget: target.name,
              egressType,
              outcome: 'transport_rejected' as const,
              deliveryState: egressType === 'agent_run' && current.deliveryState === 'delivery_unknown'
                ? 'delivery_unknown' as const : 'rejected' as const,
              attemptCount: nextAttempt,
              httpStatus: null,
              businessCode: null,
              receiptId: null,
              error: attemptRow.error,
              deliverySemantics: NOTIFICATION_DELIVERY_SEMANTICS,
              duplicateRiskOnRetry: !target.idempotentReceiver,
              deliveredAt: null,
              reconciledAt: null,
              attempt: attemptRow,
            },
          };
        }

        const nextAttempt = current.attemptCount + 1;
        const capNow = freshNow();
        const cap = await this.checkAndReserveDailyDeliveryCapTx(tx, {
          owner,
          ontology,
          ruleId: current.rule,
          targetName: target.name,
          targetDailyLimit: target.dailyDeliveryLimit,
          now: capNow,
        });
        if (!cap.allowed) {
          const attemptRow = await this.recordAttemptTx(tx, {
            notification: current,
            actorOwner,
            deliveryId,
            attemptNumber: nextAttempt,
            egressTarget: target.name,
            egressType,
            outcome: 'cap_exceeded',
            resultingState: 'rejected',
            httpStatus: null,
            businessCode: null,
            receiptId: null,
            error: cap.reason ?? 'DAILY_DELIVERY_LIMIT_EXCEEDED',
            claimToken,
            now: freshNow(),
          });
          const effectiveCapState =
            current.deliveryState === 'delivery_unknown' ? 'delivery_unknown' as const : 'rejected' as const;
          return {
            shortCircuit: {
              notificationId: current.id,
              owner: current.owner,
              tenantId: current.tenantId,
              ontology: current.ontology,
              deliveryId,
              egressTarget: target.name,
              egressType,
              outcome: 'cap_exceeded' as const,
              deliveryState: effectiveCapState,
              attemptCount: nextAttempt,
              httpStatus: null,
              businessCode: null,
              receiptId: null,
              error: attemptRow.error,
              deliverySemantics: NOTIFICATION_DELIVERY_SEMANTICS,
              duplicateRiskOnRetry: !target.idempotentReceiver,
              deliveredAt: null,
              reconciledAt: null,
              attempt: attemptRow,
            },
          };
        }

        // Read a FRESH timestamp right at lease renewal so any clock advance or lock wait during
        // validation/daily-counter queries can NEVER extend an already-expired lease.
        const renewNow = freshNow();
        const renewNowIso = renewNow.toISOString();
        if (liveClaimExpiresMs <= renewNow.getTime()) {
          throw new Conflict('Notification delivery claim expired or was superseded before outbound send');
        }
        const renewedClaimExpiresIso = new Date(renewNow.getTime() + claimLeaseMs).toISOString();
        const casRenew = await this.db.query(
          `UPDATE ${s}.process_notifications
              SET attempt_count = $2,
                  delivery_claim_expires_at = $4::timestamptz
            WHERE id = $1
              AND delivery_claim_token = $3
              AND delivery_claim_expires_at > $5::timestamptz
              AND delivery_state <> 'delivered'`,
          [current.id, nextAttempt, claimToken, renewedClaimExpiresIso, renewNowIso],
          tx,
        );
        if (!casRenew.rowCount) {
          throw new Conflict('Notification delivery claim expired or was superseded before outbound send');
        }
        return { attemptNumber: nextAttempt, capReservation: cap.reservation! };
      }),
    );

    if ('shortCircuit' in reserved && reserved.shortCircuit) {
      return reserved.shortCircuit;
    }

    const attemptNumber = reserved.attemptNumber;
    const capReservation = reserved.capReservation;

    // Phase 1d: Post-commit final live authorization, dwell-state, and fresh-clock lease gate
    // immediately before initiating HTTP I/O. Closes the TOCTOU window where `view_objects` is
    // revoked, dwell state exits, or the claim lease expires concurrently during daily-counter
    // reservation or commit; refunds the unused daily-cap slot and aborts with 0 POSTs.
    const finalGate = await this.db.withOwner(actorOwner, () =>
      this.db.transaction(async tx => {
        const row = (
          await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${s}.process_notifications
              WHERE id = $1 AND owner = $2 AND ontology = $3
              FOR UPDATE`,
            [notification.id, owner, ontology],
            tx,
          )
        ).rows[0];
        if (!row) {
          await this.refundDailyDeliveryCapTx(tx, capReservation, freshNow());
          return { notFound: true as const };
        }
        const current = mapProcessNotificationRow(row as Parameters<typeof mapProcessNotificationRow>[0]);
        const finalNow = freshNow();
        const liveClaimToken = String(row.delivery_claim_token ?? '');
        const liveClaimExpiresMs = row.delivery_claim_expires_at == null
          ? 0
          : parseTimestampMs(row.delivery_claim_expires_at);
        if (
          current.deliveryState === 'delivered'
          || liveClaimToken !== claimToken
          || !Number.isFinite(liveClaimExpiresMs)
          || liveClaimExpiresMs <= finalNow.getTime()
        ) {
          await this.refundDailyDeliveryCapTx(tx, capReservation, finalNow);
          return { claimLost: true as const };
        }

        const finalValidation = await this.validateProcessNotificationForEgressTx(
          tx,
          model,
          owner,
          actorOwner,
          row,
          current,
          target,
        );
        if (!finalValidation.ok) {
          const dropNow = freshNow();
          await this.refundDailyDeliveryCapTx(tx, capReservation, dropNow);
          if (egressType !== 'agent_run') await this.db.query(
            `UPDATE ${s}.process_notifications
                SET state = 'dropped',
                    reason = $2
              WHERE id = $1 AND delivery_claim_token = $3`,
            [current.id, finalValidation.reason, claimToken],
            tx,
          );
          const inbox: ProcessNotificationRecord = egressType === 'agent_run' ? current : { ...current, state: 'dropped' };
          const attemptRow = await this.recordAttemptTx(tx, {
            notification: inbox,
            actorOwner,
            deliveryId,
            attemptNumber,
            egressTarget: target.name,
            egressType,
            outcome: 'transport_rejected',
            resultingState: 'rejected',
            httpStatus: null,
            businessCode: null,
            receiptId: null,
            error: finalValidation.reason,
            claimToken,
            now: dropNow,
          });
          return {
            shortCircuit: {
              notificationId: current.id,
              owner: current.owner,
              tenantId: current.tenantId,
              ontology: current.ontology,
              deliveryId,
              egressTarget: target.name,
              egressType,
              outcome: 'transport_rejected' as const,
              deliveryState: egressType === 'agent_run' && current.deliveryState === 'delivery_unknown'
                ? 'delivery_unknown' as const : 'rejected' as const,
              attemptCount: attemptNumber,
              httpStatus: null,
              businessCode: null,
              receiptId: null,
              error: attemptRow.error,
              deliverySemantics: NOTIFICATION_DELIVERY_SEMANTICS,
              duplicateRiskOnRetry: !target.idempotentReceiver,
              deliveredAt: null,
              reconciledAt: null,
              attempt: attemptRow,
            },
          };
        }

        const renewNow = freshNow();
        const renewNowIso = renewNow.toISOString();
        if (liveClaimExpiresMs <= renewNow.getTime()) {
          await this.refundDailyDeliveryCapTx(tx, capReservation, renewNow);
          return { claimLost: true as const };
        }
        const finalLeaseExpiresIso = new Date(renewNow.getTime() + claimLeaseMs).toISOString();
        // Commit uncertainty before POST. A worker can die after the receiver has
        // accepted the key but before our receipt transaction. The dispatch stays pending.
        const finalRenew = await this.db.query(
          `UPDATE ${s}.process_notifications
              SET delivery_claim_expires_at = $3::timestamptz,
                  delivery_state = CASE WHEN agent_binding IS NOT NULL OR egress_type = 'agent_run'
                                        THEN 'delivery_unknown' ELSE delivery_state END
            WHERE id = $1
              AND delivery_claim_token = $2
              AND delivery_claim_expires_at > $4::timestamptz
              AND delivery_state <> 'delivered'`,
          [current.id, claimToken, finalLeaseExpiresIso, renewNowIso],
          tx,
        );
        if (!finalRenew.rowCount) {
          await this.refundDailyDeliveryCapTx(tx, capReservation, renewNow);
          return { claimLost: true as const };
        }
        return { ok: true as const };
      }),
    );

    if ('notFound' in finalGate && finalGate.notFound) {
      throw new NotFound('Notification is unavailable');
    }
    if ('claimLost' in finalGate && finalGate.claimLost) {
      throw new Conflict('Notification delivery claim expired or was superseded before outbound send');
    }
    if ('shortCircuit' in finalGate && finalGate.shortCircuit) {
      return finalGate.shortCircuit;
    }

    const attemptId = `pn_att_${randomUUID().replaceAll('-', '')}`;

    const bodyBytes = claimed.agentBody ?? buildEgressPayload(notification, target, attemptNumber, signingSecret);
    // Strip any reserved delivery headers case-insensitively BEFORE applying authoritative wire headers.
    const headers: Record<string, string> = {
      ...sanitizeOutboundCustomHeaders(target.headers),
      accept: 'application/json',
      'content-type': 'application/json',
      'x-mdn-delivery-id': deliveryId,
      'x-mdn-attempt-number': String(attemptNumber),
      'x-mdn-delivery-semantics': NOTIFICATION_DELIVERY_SEMANTICS,
      'idempotency-key': deliveryId,
      ...(bearerToken ? { authorization: `Bearer ${bearerToken}` } : {}),
    };

    // Phase 2: Perform SSRF-pinned network delivery outside any PG transaction while maintaining
    // a periodic lease heartbeat so slow active HTTP I/O cannot expire and allow duplicate sends.
    let outcome: NotificationDeliveryAttemptOutcome;
    let resultingState: Exclude<NotificationDeliveryState, 'local_only'>;
    let httpStatus: number | null = null;
    let businessCode: string | null = null;
    let receiptId: string | null = null;
    let errorMsg: string | null = null;
    let retry = false;

    const heartbeatIntervalMs = Math.max(150, Math.floor(claimLeaseMs / 3));
    let renewingLease: Promise<void> | undefined;
    const leaseHeartbeat = setInterval(() => {
      if (renewingLease) return;
      const renewNow = freshNow();
      const renewNowIso = renewNow.toISOString();
      const nextExpiresIso = new Date(renewNow.getTime() + claimLeaseMs).toISOString();
      renewingLease = this.db
        .withOwner(actorOwner, () =>
          this.db.query(
            `UPDATE ${s}.process_notifications
                SET delivery_claim_expires_at = $3::timestamptz
              WHERE id = $1
                AND delivery_claim_token = $2
                AND delivery_claim_expires_at > $4::timestamptz
                AND delivery_state <> 'delivered'`,
            [notification.id, claimToken, nextExpiresIso, renewNowIso],
          ),
        )
        .then(() => {})
        .catch(() => {})
        .finally(() => {
          renewingLease = undefined;
        });
    }, heartbeatIntervalMs);
    leaseHeartbeat.unref();

    try {
      const response = await pinnedEgressPost(parsedUrl, bodyBytes, headers, {
        timeoutMs: target.timeoutMs,
        resolveAddresses: hostname => claimed.agentRoute
          ? resolveAgentRunAddresses(claimed.agentRoute, this.dnsLookup)
          : resolveValidatedAddresses(hostname, this.allowLocalHttp, this.dnsLookup),
        signal: options.signal,
      });
      const evaluated = evaluateEgressReceipt(egressType, response, {
        requireBusinessCodeZero: target.requireBusinessCodeZero,
        attemptId,
      });
      outcome = evaluated.outcome;
      resultingState = evaluated.resultingState;
      httpStatus = evaluated.httpStatus;
      businessCode = evaluated.businessCode;
      receiptId = evaluated.receiptId;
      errorMsg = evaluated.error;
      retry = Boolean(evaluated.retry);
    } catch (err) {
      const failure = egressType === 'agent_run' ? agentRunTransportFailure(err) : undefined;
      const afterSend = failure?.afterSend ?? Boolean((err as { afterSend?: boolean })?.afterSend);
      outcome = afterSend ? 'delivery_unknown' : 'transport_rejected';
      retry = Boolean(failure?.retry);
      resultingState = afterSend ? 'delivery_unknown' : retry ? 'pending' : 'rejected';
      errorMsg = failure?.error ?? truncateError(err instanceof Error ? err.message : 'EGRESS_DELIVERY_ERROR');
    } finally {
      clearInterval(leaseHeartbeat);
      await renewingLease;
    }

    const finishedAt = options.now ?? this.clock();

    // Phase 3: Fenced completion — update `process_notifications` ONLY if our exact
    // `delivery_claim_token` still holds the claim AND state is not already terminal `delivered`.
    // Ordinary retry of a `delivery_unknown` notification ONLY resolves it when the retry
    // succeeds (`delivered`); a rejected retry does NOT prove whether the earlier lost-receipt
    // attempt succeeded and MUST retain monotonic `delivery_unknown` until confirmed delivered
    // or explicitly reconciled out-of-band via `reconcileDelivery`.
    // A keyed 200 with a failed run is authoritative even after a lost response.
    const confirmedFailure = egressType === 'agent_run' && httpStatus === 200 && businessCode === 'run_failed' && !!receiptId;
    const resolvedByRetry = wasUnknown && (resultingState === 'delivered' || confirmedFailure);
    const initializing = httpStatus === 200 && businessCode === 'initializing' && !!receiptId;
    const retryAt = retry && claimed.agentAttempts
      ? agentRunRetryAt(claimed.agentAttempts, initializing, finishedAt)
      : undefined;
    if (resultingState === 'pending' && !retryAt) resultingState = 'rejected';
    const effectiveState = wasUnknown && !resolvedByRetry ? 'delivery_unknown' : resultingState;
    const attempt = await this.db.withOwner(actorOwner, () =>
      this.db.transaction(tx =>
        this.recordAttemptTx(tx, {
          notification,
          actorOwner,
          deliveryId,
          attemptId,
          attemptNumber,
          egressTarget: target.name,
          egressType,
          outcome,
          resultingState,
          httpStatus,
          businessCode,
          receiptId,
          error: errorMsg,
          reconciled: resolvedByRetry,
          explicitReconcile: confirmedFailure,
          retryAt,
          claimToken,
          now: finishedAt,
        }),
      ),
    );

    return {
      notificationId: notification.id,
      owner: notification.owner,
      tenantId: notification.tenantId,
      ontology: notification.ontology,
      deliveryId,
      egressTarget: target.name,
      egressType,
      outcome,
      deliveryState: effectiveState,
      attemptCount: attemptNumber,
      httpStatus,
      businessCode,
      receiptId,
      error: errorMsg,
      deliverySemantics: NOTIFICATION_DELIVERY_SEMANTICS,
      duplicateRiskOnRetry: !target.idempotentReceiver,
      deliveredAt: effectiveState === 'delivered' ? finishedAt.toISOString() : null,
      reconciledAt: resolvedByRetry ? finishedAt.toISOString() : null,
      attempt,
    };
  }

  private async recordAttemptTx(
    tx: Sql,
    params: {
      notification: ProcessNotificationRecord;
      actorOwner: string;
      deliveryId: string;
      attemptId?: string;
      attemptNumber: number;
      egressTarget: string;
      egressType: 'webhook' | 'feishu_webhook' | 'agent_run';
      outcome: NotificationDeliveryAttemptOutcome;
      resultingState: Exclude<NotificationDeliveryState, 'local_only'>;
      httpStatus: number | null;
      businessCode: string | null;
      receiptId: string | null;
      error: string | null;
      reconciled?: boolean;
      explicitReconcile?: boolean;
      operatorReconciliation?: boolean;
      retryAt?: Date;
      claimToken?: string;
      now: Date;
    },
  ): Promise<ProcessNotificationDeliveryAttemptRecord> {
    const s = this.db.schema;
    const nowIso = params.now.toISOString();
    // Monotonic unresolved protection: an ordinary retry that finishes `rejected` MUST NOT
    // downgrade a prior `delivery_unknown` notification; only confirmed `delivered` or an
    // explicit out-of-band operator reconciliation (`explicitReconcile: true`) resolves it.
    const preserveUnknown =
      params.notification.deliveryState === 'delivery_unknown'
      && (params.resultingState === 'rejected' || params.resultingState === 'pending')
      && !params.explicitReconcile;
    const effectiveState: Exclude<NotificationDeliveryState, 'local_only'> =
      preserveUnknown ? 'delivery_unknown' : params.resultingState;

    // Fence state transition against stale/superseded claims and terminal `delivered` rows.
    const updateRes = params.claimToken
      ? await this.db.query(
          `UPDATE ${s}.process_notifications
              SET delivery_id = $2,
                  delivery_state = $3,
                  attempt_count = GREATEST(attempt_count, $4),
                  egress_type = $5,
                  last_http_status = $6,
                  last_business_code = $7,
                  last_error = $8,
                  delivery_receipt_id = COALESCE($9, delivery_receipt_id),
                  external_delivered_at = CASE WHEN $3 = 'delivered' THEN $10::timestamptz ELSE external_delivered_at END,
                  reconciled_at = CASE WHEN $11::boolean THEN $10::timestamptz ELSE reconciled_at END,
                  delivery_claim_token = NULL,
                  delivery_claim_expires_at = NULL
            WHERE id = $1
              AND delivery_claim_token = $12
              AND delivery_state <> 'delivered'`,
          [
            params.notification.id,
            params.deliveryId,
            effectiveState,
            params.attemptNumber,
            params.egressType,
            params.httpStatus,
            params.businessCode,
            params.error,
            params.receiptId,
            nowIso,
            Boolean(params.reconciled && !preserveUnknown),
            params.claimToken,
          ],
          tx,
        )
      : await this.db.query(
          `UPDATE ${s}.process_notifications
              SET delivery_id = $2,
                  delivery_state = $3,
                  attempt_count = GREATEST(attempt_count, $4),
                  egress_type = $5,
                  last_http_status = $6,
                  last_business_code = $7,
                  last_error = $8,
                  delivery_receipt_id = COALESCE($9, delivery_receipt_id),
                  external_delivered_at = CASE WHEN $3 = 'delivered' THEN $10::timestamptz ELSE external_delivered_at END,
                  reconciled_at = CASE WHEN $11::boolean THEN $10::timestamptz ELSE reconciled_at END,
                  delivery_claim_token = NULL,
                  delivery_claim_expires_at = NULL
            WHERE id = $1
              AND delivery_state <> 'delivered'`,
          [
            params.notification.id,
            params.deliveryId,
            effectiveState,
            params.attemptNumber,
            params.egressType,
            params.httpStatus,
            params.businessCode,
            params.error,
            params.receiptId,
            nowIso,
            Boolean(params.reconciled && !preserveUnknown),
          ],
          tx,
        );

    if (!updateRes.rowCount) {
      throw new Conflict('Stale delivery attempt fenced out by a newer claim or terminal delivered state');
    }

    const { rows: [attemptRow] } = await this.db.query<Record<string, unknown>>(
      `INSERT INTO ${s}.process_notification_delivery_attempts (
         id, notification_id, owner, tenant_id, ontology, delivery_id,
         attempt_number, egress_target, egress_type,
         outcome, resulting_delivery_state, http_status, business_code,
         receipt_id, error, delivery_semantics, recorded_at, operator_reconciliation
       )
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17::timestamptz,$18)
       RETURNING *`,
      [
        randomUUID(),
        params.notification.id,
        params.notification.owner,
        params.notification.tenantId,
        params.notification.ontology,
        params.deliveryId,
        params.attemptNumber,
        params.egressTarget,
        params.egressType,
        params.outcome,
        params.egressType === 'agent_run' ? effectiveState : params.resultingState,
        params.httpStatus,
        params.businessCode,
        params.receiptId,
        params.error,
        NOTIFICATION_DELIVERY_SEMANTICS,
        nowIso,
        params.operatorReconciliation ?? null,
      ],
      tx,
    );

    await syncProcessNotificationDispatchTx(this.db, tx, {
      notificationId: params.notification.id,
      owner: params.notification.owner,
      actorOwner: params.actorOwner,
      tenantId: params.notification.tenantId,
      ontology: params.notification.ontology,
      // Only the worker queue is pending during backoff. The inbox must preserve
      // any uncertainty until the receiver returns an authoritative run.
      availableAt: params.retryAt ?? params.notification.dueAt,
      inboxState: params.notification.state,
      deliveryState: params.retryAt ? 'pending' : effectiveState,
      stopRetries: params.egressType === 'agent_run' && !params.retryAt,
    });

    await this.syncLinkedDataHealthAlertTx(tx, {
      notification: params.notification,
      actorOwner: params.actorOwner,
      attemptId: params.attemptId ?? `pn_att_${String(attemptRow!.id).replaceAll('-', '')}`,
      outcome: params.outcome,
      resultingState: params.resultingState,
      httpStatus: params.httpStatus,
      businessCode: params.businessCode,
      receiptId: params.receiptId,
      error: params.error,
      explicitReconcile: Boolean(params.explicitReconcile),
      nowIso,
    });

    return mapDeliveryAttemptRow(attemptRow!);
  }

  /**
   * Synchronizes any linked `data_health_alerts` row (and its immutable
   * `data_health_delivery_attempts` audit ledger + `data_health_alert_dispatch` index)
   * atomically inside the same RLS transaction when F3 delivers or reconciles a Data Health alert.
   */
  private async syncLinkedDataHealthAlertTx(
    tx: Sql,
    params: {
      notification: ProcessNotificationRecord;
      actorOwner: string;
      attemptId: string;
      outcome: NotificationDeliveryAttemptOutcome;
      resultingState: Exclude<NotificationDeliveryState, 'local_only'>;
      httpStatus: number | null;
      businessCode: string | null;
      receiptId: string | null;
      error: string | null;
      explicitReconcile: boolean;
      nowIso: string;
    },
  ): Promise<void> {
    if (params.resultingState === 'pending') return;
    const s = this.db.schema;
    const hasDhTable = Boolean(
      (
        await this.db.query<{ present: string | null }>(
          `SELECT to_regclass($1)::text AS present`,
          [`${s}.data_health_alerts`],
          tx,
        )
      ).rows[0]?.present,
    );
    if (!hasDhTable) return;

    const alertRow = (
      await this.db.query<{
        id: string;
        check_id: string | null;
        delivery_id: string;
        delivery_state: string;
        egress_target: string | null;
        emitted_at: Date | string;
      }>(
        `SELECT id, check_id, delivery_id, delivery_state, egress_target, emitted_at
           FROM ${s}.data_health_alerts
          WHERE owner = $1 AND ontology = $2 AND notification_id = $3
          FOR UPDATE`,
        [params.notification.owner, params.notification.ontology, params.notification.id],
        tx,
      )
    ).rows[0];
    if (!alertRow || alertRow.egress_target == null || alertRow.check_id == null) return;
    if (alertRow.delivery_state === 'delivered') return;

    const dhOutcome: 'delivered' | 'business_rejected' | 'transport_rejected' | 'disconnect_after_send' =
      params.outcome === 'delivered'
        ? 'delivered'
        : params.outcome === 'business_rejected'
          ? 'business_rejected'
          : params.outcome === 'delivery_unknown'
            ? 'disconnect_after_send'
            : 'transport_rejected';
    const dhResultingState: 'delivered' | 'delivery_unknown' | 'rejected' = params.resultingState;
    const nextAlertState: 'delivered' | 'delivery_unknown' | 'rejected' =
      alertRow.delivery_state === 'delivery_unknown' && dhResultingState === 'rejected' && !params.explicitReconcile
        ? 'delivery_unknown'
        : dhResultingState;
    const errorCode =
      params.outcome === 'cap_exceeded'
        ? 'DAILY_CAP_EXCEEDED'
        : params.outcome === 'delivery_unknown'
          ? 'DISCONNECT_AFTER_SEND'
          : params.outcome === 'business_rejected'
            ? (params.businessCode ? `BUSINESS_REJECTED:${params.businessCode}` : 'BUSINESS_REJECTED')
            : params.outcome === 'transport_rejected'
              ? (params.httpStatus ? `HTTP_${params.httpStatus}` : 'TRANSPORT_REJECTED')
              : null;
    const payloadFingerprint = createHash('sha256')
      .update(
        JSON.stringify({
          outcome: dhOutcome,
          httpStatus: params.httpStatus,
          businessCode: params.businessCode,
          receiptId: params.receiptId,
          error: params.error,
        }),
      )
      .digest('hex');

    const seqStats = (
      await this.db.query<{ cnt: number; max_seq: number }>(
        `SELECT count(*)::int AS cnt, coalesce(max(attempt_sequence), 0)::int AS max_seq
           FROM ${s}.data_health_delivery_attempts
          WHERE owner = $1 AND alert_id = $2`,
        [params.notification.owner, alertRow.id],
        tx,
      )
    ).rows[0] ?? { cnt: 0, max_seq: 0 };
    const nextSeq = Number(seqStats.max_seq) + 1;
    const nextAttemptCount = Number(seqStats.cnt) + 1;

    await this.db.query(
      `INSERT INTO ${s}.data_health_delivery_attempts (
         id, owner, ontology, alert_id, delivery_id, attempt_id, attempt_sequence,
         outcome, resulting_delivery_state, http_status, business_code, receipt_id,
         error_code, payload_fingerprint, recorded_at
       )
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15::timestamptz)
       ON CONFLICT (owner, alert_id, delivery_id, attempt_id) DO NOTHING`,
      [
        randomUUID(),
        params.notification.owner,
        params.notification.ontology,
        alertRow.id,
        alertRow.delivery_id,
        params.attemptId,
        nextSeq,
        dhOutcome,
        dhResultingState,
        params.httpStatus,
        params.businessCode,
        params.receiptId,
        errorCode,
        payloadFingerprint,
        params.nowIso,
      ],
      tx,
    );

    await this.db.query(
      `UPDATE ${s}.data_health_alerts
          SET delivery_state = $4,
              delivery_attempt_count = $5,
              last_delivery_attempt_id = $6,
              delivery_receipt_id = $7,
              delivery_http_status = $8,
              delivery_business_code = $9,
              delivery_error = $10,
              last_delivery_attempt_at = $11::timestamptz,
              delivered_at = CASE WHEN $4 = 'delivered' THEN $11::timestamptz ELSE NULL END
        WHERE owner = $1 AND ontology = $2 AND id = $3`,
      [
        params.notification.owner,
        params.notification.ontology,
        alertRow.id,
        nextAlertState,
        nextAttemptCount,
        params.attemptId,
        params.receiptId,
        params.httpStatus,
        params.businessCode,
        params.error,
        params.nowIso,
      ],
      tx,
    );

    const hasDhDispatch = Boolean(
      (
        await this.db.query<{ present: string | null }>(
          `SELECT to_regclass($1)::text AS present`,
          [`${s}.data_health_alert_dispatch`],
          tx,
        )
      ).rows[0]?.present,
    );
    if (!hasDhDispatch) return;

    if (nextAlertState === 'delivery_unknown') {
      const emittedIso = alertRow.emitted_at instanceof Date
        ? alertRow.emitted_at.toISOString()
        : String(alertRow.emitted_at);
      await this.db.query(
        `INSERT INTO ${s}.data_health_alert_dispatch (
           alert_id, check_id, owner, actor_owner, ontology, delivery_state, emitted_at, updated_at
         )
         VALUES ($1,$2,$3,$4,$5,$6,$7::timestamptz,now())
         ON CONFLICT (alert_id) DO UPDATE SET
           delivery_state = excluded.delivery_state,
           claim_token = NULL,
           lease_until = NULL,
           updated_at = now()`,
        [
          alertRow.id,
          alertRow.check_id,
          params.notification.owner,
          params.actorOwner,
          params.notification.ontology,
          nextAlertState,
          emittedIso,
        ],
        tx,
      );
    } else {
      await this.db.query(
        `DELETE FROM ${s}.data_health_alert_dispatch WHERE alert_id = $1`,
        [alertRow.id],
        tx,
      );
    }
  }

  /**
   * Explicitly reconciles a `delivery_unknown` notification after out-of-band verification
   * (never permits overwriting an already-delivered notification).
   */
  async reconcileDelivery(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    options?: { now?: Date },
  ): Promise<ProcessNotificationRecord> {
    requireScope(access.principal, 'ontology:write');
    access.require(model.document.id, 'view_definition', model.document.id);
    access.requireWriteScope(access.principal.owner);
    const input = reconcileNotificationSchema.parse(raw);
    if (input.outcome === 'delivered' && !input.receiptId) {
      throw new InvalidInput('Reconciling a delivery_unknown notification as delivered requires receiptId proof');
    }
    const now = options?.now ?? this.clock();
    const s = this.db.schema;

    return this.db.withOwner(access.actorOwner, () =>
      this.db.transaction(async tx => {
        const row = (
          await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${s}.process_notifications
              WHERE id = $1 AND owner = $2 AND ontology = $3
              FOR UPDATE`,
            [input.notificationId, access.principal.owner, model.document.id],
            tx,
          )
        ).rows[0];
        if (!row) throw new NotFound('Notification is unavailable');
        const notification = mapProcessNotificationRow(row as Parameters<typeof mapProcessNotificationRow>[0]);
        if (notification.deliveryState !== 'delivery_unknown') {
          throw new Conflict(`Only delivery_unknown notifications can be reconciled (current state: ${notification.deliveryState})`);
        }
        const existingClaim = row.delivery_claim_token == null ? null : String(row.delivery_claim_token);
        const existingClaimExpiresMs = row.delivery_claim_expires_at == null
          ? 0
          : parseTimestampMs(row.delivery_claim_expires_at);
        if (existingClaim && Number.isFinite(existingClaimExpiresMs) && existingClaimExpiresMs > now.getTime()) {
          throw new Conflict('Notification delivery is currently in flight');
        }
        const deliveryId = notification.deliveryId
          ?? notificationDeliveryId(notification.owner, notification.tenantId, notification.id, notification.dedupKey);
        const nextAttempt = notification.attemptCount + 1;
        await this.recordAttemptTx(tx, {
          notification,
          actorOwner: access.actorOwner,
          deliveryId,
          attemptNumber: nextAttempt,
          egressTarget: notification.egressTarget ?? 'unknown',
          egressType: notification.egressType ?? 'webhook',
          outcome: input.outcome === 'delivered' ? 'delivered' : 'business_rejected',
          resultingState: input.outcome,
          httpStatus: input.httpStatus ?? null,
          businessCode: input.businessCode !== undefined ? String(input.businessCode) : null,
          receiptId: input.receiptId ?? null,
          error: input.outcome === 'rejected' ? (input.error ?? 'Reconciled as rejected') : null,
          reconciled: true,
          explicitReconcile: true,
          operatorReconciliation: true,
          now,
        });
        const updated = (
          await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${s}.process_notifications WHERE id = $1`,
            [notification.id],
            tx,
          )
        ).rows[0]!;
        return mapProcessNotificationRow(updated as Parameters<typeof mapProcessNotificationRow>[0]);
      }),
    );
  }

  /**
   * Offline Missed-`NOTIFY` Restart RLS-Scoped Backlog Sweep for a specific tenant/owner.
   * Reads persisted `pending` (and optionally `delivery_unknown`) notifications directly from
   * `process_notifications` strictly inside `db.withOwner(access.actorOwner, ...)` under
   * `FORCE ROW LEVEL SECURITY` — zero cross-tenant leakage, zero dependency on `NOTIFY`.
   */
  async sweepPendingDeliveries(
    access: Access,
    model: PublishedOntology,
    raw: unknown = {},
    options?: { signal?: AbortSignal; now?: Date },
  ): Promise<NotificationSweepResult> {
    requireScope(access.principal, 'ontology:write');
    access.require(model.document.id, 'view_definition', model.document.id);
    access.requireWriteScope(access.principal.owner);
    const input = sweepNotificationsSchema.parse(raw);
    const states: ('pending' | 'delivery_unknown')[] = input.includeUnknown
      ? ['pending', 'delivery_unknown']
      : ['pending'];
    const now = options?.now ?? this.clock();
    const nowIso = now.toISOString();

    const candidateIds = await this.db.withOwner(access.actorOwner, async () => {
      const clauses = [
        'owner = $1',
        'ontology = $2',
        'egress_target IS NOT NULL',
        'delivery_state = ANY($3::text[])',
        'available_at <= $4::timestamptz',
        `state = 'delivered'`,
        `(delivery_claim_token IS NULL OR delivery_claim_expires_at <= $4::timestamptz)`,
        `((agent_binding IS NULL AND egress_type IS DISTINCT FROM 'agent_run') OR EXISTS (
            SELECT 1 FROM ${this.db.schema}.process_notification_dispatch d
             WHERE d.notification_id = process_notifications.id AND d.delivery_state = 'pending'
               AND d.available_at <= $4::timestamptz
          ))`,
      ];
      const values: unknown[] = [access.principal.owner, model.document.id, states, nowIso];
      if (input.tenantId) {
        values.push(input.tenantId);
        clauses.push(`tenant_id = $${values.length}`);
      }
      if (input.egressTarget) {
        values.push(input.egressTarget);
        clauses.push(`egress_target = $${values.length}`);
      }
      values.push(input.limit);
      const { rows } = await this.db.query<{ id: string }>(
        `SELECT id
           FROM ${this.db.schema}.process_notifications
          WHERE ${clauses.join(' AND ')}
          ORDER BY available_at ASC, created_at ASC, id ASC
          LIMIT $${values.length}`,
        values,
      );
      return rows.map(r => String(r.id));
    });

    const summary: NotificationSweepResult = {
      swept: 0,
      delivered: 0,
      deliveryUnknown: 0,
      rejected: 0,
      capExceeded: 0,
      results: [],
    };

    for (const id of candidateIds) {
      if (options?.signal?.aborted) break;
      try {
        const res = await this.deliverNotificationScoped(
          access.principal.owner,
          access.actorOwner,
          model,
          id,
          { callerAccess: access, signal: options?.signal, now: options?.now },
        );
        summary.swept++;
        summary.results.push(res);
        if (res.outcome === 'delivered') summary.delivered++;
        else if (res.outcome === 'delivery_unknown') summary.deliveryUnknown++;
        else if (res.outcome === 'cap_exceeded') {
          summary.rejected++;
          summary.capExceeded++;
        } else summary.rejected++;
      } catch (err) {
        if (err instanceof Conflict || err instanceof NotFound) continue;
        throw err;
      }
    }

    return summary;
  }

  /**
   * Background Worker backlog sweep using `process_notification_dispatch` + per-item `db.withOwner`
   * RLS execution, delivering missed-NOTIFY pending external notifications after restart.
   */
  async sweepPendingDeliveriesForWorker(
    metadata: Metadata,
    options?: {
      limit?: number;
      includeUnknown?: boolean;
      excludeDataHealthAlerts?: boolean;
      signal?: AbortSignal;
      now?: Date;
    },
  ): Promise<Omit<NotificationSweepResult, 'results'>> {
    const s = this.db.schema;
    const limit = Math.min(200, Math.max(1, Math.floor(options?.limit ?? 20)));
    const excludeDataHealthAlerts = options?.excludeDataHealthAlerts ?? this.excludeDataHealthAlerts;
    const states: ('pending' | 'delivery_unknown')[] = options?.includeUnknown
      ? ['pending', 'delivery_unknown']
      : ['pending'];
    const now = options?.now ?? this.clock();
    const nowIso = now.toISOString();
    const leaseUntilIso = new Date(now.getTime() + 30_000).toISOString();
    const claimToken = randomUUID();

    const hasDispatch = Boolean(
      (
        await this.db.query<{ present: string | null }>(
          `SELECT to_regclass($1)::text AS present`,
          [`${s}.process_notification_dispatch`],
        )
      ).rows[0]?.present,
    );

    interface Claimed {
      notificationId: string;
      owner: string;
      actorOwner: string;
      ontology: string;
      fromDispatch: boolean;
    }

    const summary = {
      swept: 0,
      delivered: 0,
      deliveryUnknown: 0,
      rejected: 0,
      capExceeded: 0,
    };

    const skippedIds: string[] = [];
    const maxPages = excludeDataHealthAlerts ? 5 : 1;
    let remaining = limit;

    for (let page = 0; page < maxPages && remaining > 0; page++) {
      if (options?.signal?.aborted) break;
      let claimed: Claimed[] = [];
      if (hasDispatch) {
        claimed = await this.db.transaction(async client => {
          const { rows } = await this.db.query<{
            notification_id: string;
            owner: string;
            actor_owner: string;
            ontology: string;
          }>(
            `WITH candidates AS (
               SELECT notification_id
                 FROM ${s}.process_notification_dispatch
                WHERE inbox_state = 'delivered'
                  AND delivery_state = ANY($1::text[])
                  AND available_at <= $2::timestamptz
                  AND (lease_until IS NULL OR lease_until <= $2::timestamptz)
                  AND NOT (notification_id = ANY($6::uuid[]))
                ORDER BY available_at ASC, notification_id ASC
                LIMIT $3
                FOR UPDATE SKIP LOCKED
             )
             UPDATE ${s}.process_notification_dispatch d
                SET claim_token = $4,
                    lease_until = $5::timestamptz,
                    updated_at = now()
               FROM candidates
              WHERE d.notification_id = candidates.notification_id
              RETURNING d.notification_id, d.owner, d.actor_owner, d.ontology`,
            [states, nowIso, remaining, claimToken, leaseUntilIso, skippedIds],
            client,
          );
          return rows.map(r => ({
            notificationId: String(r.notification_id),
            owner: String(r.owner),
            actorOwner: String(r.actor_owner),
            ontology: String(r.ontology),
            fromDispatch: true,
          }));
        });
      } else if (!this.db.ownerIsolation) {
        const { rows } = await this.db.query<{
          id: string;
          owner: string;
          actor_owner: string | null;
          ontology: string;
        }>(
          `SELECT id, owner, actor_owner, ontology
             FROM ${s}.process_notifications
            WHERE delivery_state = ANY($1::text[])
              AND egress_target IS NOT NULL
              AND available_at <= $2::timestamptz
              AND state = 'delivered'
              AND (delivery_claim_token IS NULL OR delivery_claim_expires_at <= $2::timestamptz)
              AND ($4::boolean = false OR COALESCE(delivery_id, '') NOT LIKE 'dh_del_%')
            ORDER BY available_at ASC, created_at ASC, id ASC
            LIMIT $3`,
          [states, nowIso, remaining, excludeDataHealthAlerts],
        );
        claimed = rows.map(r => ({
          notificationId: String(r.id),
          owner: String(r.owner),
          actorOwner: String(r.actor_owner ?? r.owner),
          ontology: String(r.ontology),
          fromDispatch: false,
        }));
      }

      if (!claimed.length) break;

      let skippedInPage = 0;
      for (const item of claimed) {
        if (options?.signal?.aborted) {
          if (item.fromDispatch) {
            await this.db.query(
              `UPDATE ${s}.process_notification_dispatch SET claim_token = NULL, lease_until = NULL WHERE notification_id = $1 AND claim_token = $2`,
              [item.notificationId, claimToken],
            ).catch(() => {});
          }
          continue;
        }
        if (excludeDataHealthAlerts) {
          const isDataHealth = await this.db.withOwner(item.actorOwner, async () => {
            const { rows } = await this.db.query<{ is_dh: boolean }>(
              `SELECT (COALESCE(delivery_id, '') LIKE 'dh_del_%' OR trigger->'process'->>'type' = 'DataHealthCheck') AS is_dh
                 FROM ${s}.process_notifications
                WHERE id = $1 AND owner = $2 AND ontology = $3`,
              [item.notificationId, item.owner, item.ontology],
            );
            return Boolean(rows[0]?.is_dh);
          });
          if (isDataHealth) {
            skippedIds.push(item.notificationId);
            skippedInPage++;
            if (item.fromDispatch) {
              await this.db.query(
                `UPDATE ${s}.process_notification_dispatch SET claim_token = NULL, lease_until = NULL WHERE notification_id = $1 AND claim_token = $2`,
                [item.notificationId, claimToken],
              ).catch(() => {});
            }
            continue;
          }
        }
        try {
          const model = await metadata.active(item.ontology);
          const res = await this.deliverNotificationScoped(
            item.owner,
            item.actorOwner,
            model,
            item.notificationId,
            { signal: options?.signal, now: options?.now },
          );
          summary.swept++;
          remaining--;
          if (res.outcome === 'delivered') summary.delivered++;
          else if (res.outcome === 'delivery_unknown') summary.deliveryUnknown++;
          else if (res.outcome === 'cap_exceeded') {
            summary.rejected++;
            summary.capExceeded++;
          } else summary.rejected++;
        } catch (err) {
          if (item.fromDispatch) {
            if (err instanceof NotFound) {
              await this.db.query(
                `DELETE FROM ${s}.process_notification_dispatch WHERE notification_id = $1 AND claim_token = $2`,
                [item.notificationId, claimToken],
              ).catch(() => {});
            } else {
              await this.db.query(
                `UPDATE ${s}.process_notification_dispatch SET claim_token = NULL, lease_until = NULL WHERE notification_id = $1 AND claim_token = $2`,
                [item.notificationId, claimToken],
              ).catch(() => {});
            }
          }
        }
      }
      if (skippedInPage === 0) break;
    }

    return summary;
  }
}
