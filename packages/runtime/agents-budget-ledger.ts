import { lookup } from 'node:dns/promises';
import { request as httpRequest } from 'node:http';
import { request as httpsRequest } from 'node:https';
import { BlockList, isIP } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import { z } from 'zod';
import { foundryEnv } from '../core/env-compat.js';
import {
  BudgetExceededError,
  Conflict,
  RateLimitedError,
  ServiceUnavailable,
  TimeoutError,
  normalizeRetryAfterSeconds,
} from '../core/identity.js';
import { OutcomeUnknownError } from '../core/errors.js';
export { OutcomeUnknownError };
import { modelEgressRouteSchema, type ModelEgressRoute } from './ai-budget-gate.js';
import { isAllowedPublicIpAddress, isLoopbackIpAddress } from './component-source-egress.js';

export const MDN_BUDGET_LEDGER_CONTRACT_VERSION = 'mdn-budget-ledger-v1';
const DEFAULT_TIMEOUT_MS = 8_000;
const DEFAULT_LEASE_TTL_SECONDS = 300;
const DEFAULT_MAX_RESPONSE_BYTES = 1024 * 1024;
const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

const cloudMetadataIps = (() => {
  const list = new BlockList();
  list.addSubnet('169.254.0.0', 16, 'ipv4');
  list.addSubnet('100.100.100.200', 32, 'ipv4');
  list.addSubnet('fd00:ec2::254', 128, 'ipv6');
  return list;
})();

const cloudMetadataHosts = new Set([
  'metadata',
  'metadata.google.internal',
  'metadata.goog',
  'instance-data',
  'instance-data.ec2.internal',
]);

export const budgetReservationScopeSchema = z.strictObject({
  agent_id: z.string().min(1).max(200).nullable(),
  session_id: z.string().min(1).max(200).nullable(),
  run_id: z.string().min(1).max(200).nullable(),
});
export type BudgetReservationScope = z.output<typeof budgetReservationScopeSchema>;

export const budgetReservationContextSchema = z.strictObject({
  source_service: z.literal('mdn-foundry'),
  ontology_id: z.string().min(1).max(160).nullable(),
  workflow_id: z.string().min(1).max(160).nullable(),
  step_id: z.string().min(1).max(160).nullable(),
  actor_id: z.string().min(1).max(200).nullable(),
  provider: z.string().min(1).max(160),
  model: z.string().min(1).max(160),
  route: modelEgressRouteSchema,
});
export type BudgetReservationContext = z.output<typeof budgetReservationContextSchema>;

export const budgetReservationEstimateSchema = z.strictObject({
  input_tokens: z.number().int().nonnegative(),
  max_output_tokens: z.number().int().nonnegative(),
  estimated_cost_microusd: z.number().int().nonnegative(),
});
export type BudgetReservationEstimate = z.output<typeof budgetReservationEstimateSchema>;

export const budgetReservationRequestSchema = z.strictObject({
  idempotency_key: z.string().min(1).max(256),
  tenant_id: z.uuid().optional(),
  scope: budgetReservationScopeSchema,
  context: budgetReservationContextSchema,
  estimate: budgetReservationEstimateSchema,
  lease_ttl_seconds: z.number().int().min(1).max(86_400),
});
export type BudgetReservationRequest = z.output<typeof budgetReservationRequestSchema>;

export const budgetReservationStatusSchema = z.enum([
  'reserved',
  'dispatching',
  'dispatched',
  'held_unknown',
  'expired_held_unknown',
  'settled',
  'released',
]);
export type BudgetReservationStatus = z.output<typeof budgetReservationStatusSchema>;

export const budgetReservationResponseSchema = z.object({
  reservation_id: z.string().min(1).max(200),
  status: budgetReservationStatusSchema,
  replayed: z.boolean(),
  expires_at: z.string().min(1).optional(),
  reserved: z.object({
    tokens: z.number().nonnegative(),
    cost_microusd: z.number().nonnegative(),
  }).passthrough().optional(),
}).passthrough();
export type BudgetReservationResponse = z.output<typeof budgetReservationResponseSchema>;

export const budgetDispatchResponseSchema = z.object({
  reservation_id: z.string().min(1).max(200),
  status: budgetReservationStatusSchema,
  replayed: z.boolean().optional(),
  dispatched_at: z.string().optional(),
}).passthrough();
export type BudgetDispatchResponse = z.output<typeof budgetDispatchResponseSchema>;

export const budgetReconcileOutcomeSchema = z.enum([
  'succeeded',
  'unsent',
  'failed_unbilled',
  'outcome_unknown',
  'failed',
  'canceled',
]);
export type BudgetReconcileOutcome = z.output<typeof budgetReconcileOutcomeSchema>;

export const budgetReconcileActualSchema = z.strictObject({
  input_tokens: z.number().int().nonnegative(),
  output_tokens: z.number().int().nonnegative(),
  actual_cost_microusd: z.number().int().nonnegative(),
});
export type BudgetReconcileActual = z.output<typeof budgetReconcileActualSchema>;

export const budgetReconcileRequestSchema = z.strictObject({
  outcome: budgetReconcileOutcomeSchema,
  actual: budgetReconcileActualSchema,
  provider_request_id: z.string().min(1).max(256).nullable(),
  error_code: z.string().min(1).max(160).nullable(),
});
export type BudgetReconcileRequest = z.output<typeof budgetReconcileRequestSchema>;

export const budgetReconcileResponseSchema = z.object({
  ledger_entry_id: z.string().min(1).max(200).nullable().optional(),
  reservation_id: z.string().min(1).max(200),
  status: z.enum(['settled', 'released', 'held_unknown', 'expired_held_unknown']),
  outcome: budgetReconcileOutcomeSchema,
  replayed: z.boolean().optional().default(false),
  settled: z.record(z.string(), z.unknown()).optional(),
  released: z.record(z.string(), z.unknown()).optional(),
  held: z.record(z.string(), z.unknown()).optional(),
  reserved_held: z.number().nonnegative().optional(),
  actual_settled: z.number().nonnegative().optional(),
}).passthrough().superRefine((val, ctx) => {
  if (val.status === 'settled' && !val.ledger_entry_id) {
    ctx.addIssue({
      code: 'custom',
      path: ['ledger_entry_id'],
      message: 'Settled budget reconciliation must return a non-empty ledger_entry_id',
    });
  }
});
export type BudgetReconcileResponse = z.output<typeof budgetReconcileResponseSchema>;

export const budgetLedgerEntryReadbackSchema = z.object({
  ledger_entry_id: z.string().min(1).max(200),
  reservation_id: z.string().min(1).max(200).nullable().optional(),
  tenant_id: z.string().min(1).max(200).optional(),
  outcome: budgetReconcileOutcomeSchema,
  settled: z.object({
    input_tokens: z.number().int().nonnegative(),
    output_tokens: z.number().int().nonnegative(),
    actual_cost_microusd: z.number().int().nonnegative(),
  }).passthrough().optional(),
  provider_request_id: z.string().min(1).max(256).nullable().optional(),
  error_code: z.string().min(1).max(160).nullable().optional(),
}).passthrough();
export type BudgetLedgerEntryReadback = z.output<typeof budgetLedgerEntryReadbackSchema>;

export type BudgetLedgerEntryLookupResult =
  | { status: 'found'; entry: BudgetLedgerEntryReadback }
  | { status: 'not_found' }
  | { status: 'lookup_failed'; errorCode: string; statusCode?: number; message: string };

export const budgetReservationReadbackSchema = z.object({
  reservation_id: z.string().min(1).max(200),
  idempotency_key: z.string().min(1).max(256).optional(),
  status: budgetReservationStatusSchema,
  expires_at: z.string().optional(),
  reserved_held: z.number().nonnegative().optional(),
  actual_settled: z.number().nonnegative().optional(),
  ledger_entry_id: z.string().min(1).max(200).nullable().optional(),
}).passthrough();
export type BudgetReservationReadback = z.output<typeof budgetReservationReadbackSchema>;

export interface AgentsBudgetLedgerClientOptions {
  baseUrl: string;
  authToken?: string;
  tenantId?: string;
  subject?: string;
  headers?: Readonly<Record<string, string>>;
  timeoutMs?: number;
  leaseTtlSeconds?: number;
  maxResponseBytes?: number;
  reconcileMaxRetries?: number;
  allowedPrivateCidrs?: readonly string[];
  allowedPrivateHosts?: readonly string[];
  allowPrivateHttp?: boolean;
  dnsLookup?: (hostname: string) => Promise<Array<{ address: string; family: number }>>;
}

interface ParsedLedgerErrorBody {
  code?: string;
  message?: string;
  reason?: string;
  scopeLevel?: string;
  retryable?: boolean;
  retryAfterSeconds?: number;
}

function buildBlockList(cidrs?: readonly string[]): BlockList | undefined {
  if (!cidrs || cidrs.length === 0) return undefined;
  const list = new BlockList();
  for (const raw of cidrs) {
    const trimmed = raw.trim();
    if (!trimmed) continue;
    const [address, prefixStr, extra] = trimmed.split('/');
    const family = isIP(address ?? '');
    const prefix = Number(prefixStr);
    if (!family || extra !== undefined || !prefixStr || !/^\d+$/.test(prefixStr) || prefix > (family === 4 ? 32 : 128)) {
      throw new Error(`Invalid CIDR in Agents budget ledger allowlist: ${trimmed}`);
    }
    list.addSubnet(address!, prefix, family === 4 ? 'ipv4' : 'ipv6');
  }
  return list;
}

function matchesAllowedPrivateHost(hostname: string, allowlist?: readonly string[]): boolean {
  if (!allowlist || allowlist.length === 0) return false;
  const lower = hostname.toLowerCase();
  if (cloudMetadataHosts.has(lower)) return false;
  for (const raw of allowlist) {
    const pattern = raw.trim().toLowerCase();
    if (!pattern) continue;
    if (pattern.startsWith('*.')) {
      const suffix = pattern.slice(1);
      if (lower.endsWith(suffix) && lower.length > suffix.length) return true;
    } else if (lower === pattern) {
      return true;
    }
  }
  return false;
}

function parseLedgerErrorBody(raw: unknown): ParsedLedgerErrorBody | null {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null;
  const top = raw as Record<string, unknown>;
  const nested = top.error && typeof top.error === 'object' && !Array.isArray(top.error)
    ? (top.error as Record<string, unknown>)
    : undefined;
  const src = nested ?? top;
  const code = typeof src.code === 'string' && src.code.trim() ? src.code.trim() : undefined;
  const message = typeof src.message === 'string' && src.message.trim()
    ? src.message.trim()
    : (typeof top.message === 'string' && top.message.trim()
      ? top.message.trim()
      : (typeof top.error === 'string' && top.error.trim() ? top.error.trim() : undefined));
  const reason = typeof src.reason === 'string' && src.reason.trim() ? src.reason.trim() : undefined;
  const scopeLevel = typeof src.scope_level === 'string' && src.scope_level.trim()
    ? src.scope_level.trim()
    : (typeof src.scopeLevel === 'string' && src.scopeLevel.trim() ? src.scopeLevel.trim() : undefined);
  const retryable = typeof src.retryable === 'boolean' ? src.retryable : undefined;
  const rawRetryAfter = src.retry_after_seconds ?? src.retryAfterSeconds ?? src.retryAfter;
  const retryAfterSeconds = typeof rawRetryAfter === 'number' && Number.isFinite(rawRetryAfter)
    ? rawRetryAfter
    : (typeof rawRetryAfter === 'string' ? normalizeRetryAfterSeconds(rawRetryAfter) : undefined);
  return { code, message, reason, scopeLevel, retryable, retryAfterSeconds };
}

class LedgerHttpTimeoutError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'LedgerHttpTimeoutError';
  }
}

class LedgerHttpRedirectError extends Error {
  constructor(readonly status: number) {
    super(`Budget ledger returned forbidden redirect (HTTP ${status})`);
    this.name = 'LedgerHttpRedirectError';
  }
}

const LEDGER_PRE_CONNECT_CODES = new Set([
  'ECONNREFUSED',
  'ENOTFOUND',
  'EAI_AGAIN',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'EADDRNOTAVAIL',
]);

function isLedgerPreConnectErr(error: unknown): boolean {
  let cur: unknown = error;
  for (let depth = 0; depth < 4 && cur && typeof cur === 'object'; depth++) {
    const rec = cur as { code?: unknown; cause?: unknown };
    if (typeof rec.code === 'string' && LEDGER_PRE_CONNECT_CODES.has(rec.code.toUpperCase())) {
      return true;
    }
    cur = rec.cause;
  }
  return false;
}

class LedgerHttpTransportError extends Error {
  readonly preConnect: boolean;
  constructor(message: string, options?: ErrorOptions & { preConnect?: boolean }) {
    super(message, options);
    this.name = 'LedgerHttpTransportError';
    this.preConnect = options?.preConnect === true;
  }
}

interface LedgerHttpResponse {
  status: number;
  body: string;
  retryAfterHeader: string | null;
}

export function normalizeOptionalUuid(value?: string | null): string | undefined {
  if (!value) return undefined;
  const trimmed = value.trim();
  return UUID_REGEX.test(trimmed) ? trimmed.toLowerCase() : undefined;
}

/**
 * Strict fail-closed HTTP client for the MDN-Agents unified budget ledger (`mdn-budget-ledger-v1`).
 *
 * - `POST /v1/budgets/reservations`
 * - `POST /v1/budgets/reservations/{reservation_id}/reconcile`
 */
export class AgentsBudgetLedgerClient {
  private readonly rawBaseUrl: string;
  private readonly authToken?: string;
  private readonly defaultTenantId?: string;
  private readonly subject?: string;
  private readonly extraHeaders: Record<string, string>;
  private readonly timeoutMs: number;
  readonly leaseTtlSeconds: number;
  private readonly maxResponseBytes: number;
  private readonly reconcileMaxRetries: number;
  private readonly allowedPrivateCidrs?: BlockList;
  private readonly allowedPrivateHosts?: readonly string[];
  private readonly allowPrivateHttp: boolean;
  private readonly dnsLookup: (hostname: string) => Promise<Array<{ address: string; family: number }>>;

  constructor(options: AgentsBudgetLedgerClientOptions) {
    this.rawBaseUrl = options.baseUrl.trim();
    this.authToken = options.authToken?.trim() || undefined;
    this.defaultTenantId = normalizeOptionalUuid(options.tenantId);
    this.subject = options.subject?.trim() || undefined;
    this.extraHeaders = { ...(options.headers ?? {}) };
    this.timeoutMs = Math.max(50, Math.trunc(options.timeoutMs ?? DEFAULT_TIMEOUT_MS));
    this.leaseTtlSeconds = Math.max(1, Math.trunc(options.leaseTtlSeconds ?? DEFAULT_LEASE_TTL_SECONDS));
    this.maxResponseBytes = Math.max(4096, Math.trunc(options.maxResponseBytes ?? DEFAULT_MAX_RESPONSE_BYTES));
    this.reconcileMaxRetries = Math.max(0, Math.min(3, Math.trunc(options.reconcileMaxRetries ?? 1)));
    this.allowedPrivateCidrs = buildBlockList(options.allowedPrivateCidrs);
    this.allowedPrivateHosts = options.allowedPrivateHosts;
    this.allowPrivateHttp = options.allowPrivateHttp === true;
    this.dnsLookup = options.dnsLookup ?? (hostname => lookup(hostname, { all: true }));
  }

  get tenantId(): string | undefined {
    return this.defaultTenantId;
  }

  private resolveTargetUrl(pathSuffix: string, meta: { provider: string; model: string; route: ModelEgressRoute }): URL {
    let base: URL;
    try {
      base = new URL(this.rawBaseUrl);
    } catch {
      throw new ServiceUnavailable('Model call blocked: Agents budget ledger URL is invalid', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_invalid_url', ...meta },
      });
    }
    if (base.username || base.password || base.hash || base.search) {
      throw new ServiceUnavailable('Model call blocked: Agents budget ledger URL must not contain credentials, query, or fragment', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_invalid_url', ...meta },
      });
    }
    if (base.protocol !== 'https:' && base.protocol !== 'http:') {
      throw new ServiceUnavailable('Model call blocked: Agents budget ledger URL requires http or https', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_invalid_url', ...meta },
      });
    }
    const cleanPath = base.pathname.replace(/\/+$/, '');
    const target = new URL(`${cleanPath}${pathSuffix}`, base.origin);
    return target;
  }

  private async resolvePinnedAddress(
    url: URL,
    meta: { provider: string; model: string; route: ModelEgressRoute },
  ): Promise<{ address: string; family: number }> {
    const cleanHost = url.hostname.replace(/^\[|\]$/g, '');
    const lowerHost = cleanHost.toLowerCase();
    if (cloudMetadataHosts.has(lowerHost)) {
      throw new ServiceUnavailable('Model call blocked: Agents budget ledger host is forbidden', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_egress_blocked', ...meta },
      });
    }
    const literalFamily = isIP(cleanHost);
    let addresses: Array<{ address: string; family: number }>;
    try {
      addresses = literalFamily
        ? [{ address: cleanHost, family: literalFamily }]
        : await this.dnsLookup(cleanHost);
    } catch (error) {
      throw new LedgerHttpTransportError('Could not resolve Agents budget ledger host', { cause: error, preConnect: true });
    }
    if (!addresses.length) {
      throw new LedgerHttpTransportError('Agents budget ledger host returned no addresses', { preConnect: true });
    }
    const hostAllowlisted = matchesAllowedPrivateHost(cleanHost, this.allowedPrivateHosts);
    for (const { address, family } of addresses) {
      const ipType = family === 4 ? 'ipv4' : 'ipv6';
      if (cloudMetadataIps.check(address, ipType)) {
        throw new ServiceUnavailable('Model call blocked: Agents budget ledger resolved to metadata IP', {
          retryable: false,
          details: { failClosed: true, reason: 'ledger_egress_blocked', ...meta },
        });
      }
      const isLoopback = isLoopbackIpAddress(address, family);
      const isPublic = isAllowedPublicIpAddress(address, family);
      const isAllowedPrivate = Boolean(this.allowedPrivateCidrs?.check(address, ipType)) || hostAllowlisted;
      if (url.protocol === 'http:') {
        if (!isLoopback && !(this.allowPrivateHttp && isAllowedPrivate)) {
          throw new ServiceUnavailable('Model call blocked: plain HTTP budget ledger is restricted to loopback or allowlisted private endpoints', {
            retryable: false,
            details: { failClosed: true, reason: 'ledger_egress_blocked', ...meta },
          });
        }
      } else if (!isPublic && !isLoopback && !isAllowedPrivate) {
        throw new ServiceUnavailable('Model call blocked: Agents budget ledger resolved outside allowed networks', {
          retryable: false,
          details: { failClosed: true, reason: 'ledger_egress_blocked', ...meta },
        });
      }
    }
    return addresses[0]!;
  }

  private async postJson(
    url: URL,
    payload: unknown,
    extraHeaders: Record<string, string>,
    meta: { provider: string; model: string; route: ModelEgressRoute },
    callerSignal?: AbortSignal,
  ): Promise<LedgerHttpResponse> {
    return this.sendHttpJson('POST', url, payload, extraHeaders, meta, callerSignal);
  }

  private async sendHttpJson(
    method: 'GET' | 'POST',
    url: URL,
    payload: unknown,
    extraHeaders: Record<string, string>,
    meta: { provider: string; model: string; route: ModelEgressRoute },
    callerSignal?: AbortSignal,
  ): Promise<LedgerHttpResponse> {
    if (callerSignal?.aborted) {
      throw callerSignal.reason instanceof Error ? callerSignal.reason : new Error('Model egress aborted by caller');
    }
    const pinned = await this.resolvePinnedAddress(url, meta);
    const bodyBytes = method === 'POST' ? Buffer.from(JSON.stringify(payload ?? {}), 'utf8') : undefined;
    const cleanHost = url.hostname.replace(/^\[|\]$/g, '');
    const headers: Record<string, string> = {
      ...this.extraHeaders,
      ...extraHeaders,
      accept: 'application/json',
      ...(bodyBytes !== undefined
        ? {
            'content-type': 'application/json',
            'content-length': String(bodyBytes.byteLength),
          }
        : {}),
      'x-foundry-budget-contract': MDN_BUDGET_LEDGER_CONTRACT_VERSION,
    };
    if (this.authToken) {
      headers.authorization = `Bearer ${this.authToken}`;
    }
    if (this.subject) {
      headers['x-mdn-agents-subject'] = this.subject;
    }

    const doRequest = url.protocol === 'https:' ? httpsRequest : httpRequest;
    return await new Promise<LedgerHttpResponse>((resolvePromise, rejectPromise) => {
      let settled = false;
      let timedOut = false;
      let connected = false;
      const finish = (err?: unknown, response?: LedgerHttpResponse) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (callerSignal) callerSignal.removeEventListener('abort', onCallerAbort);
        if (err !== undefined) rejectPromise(err);
        else resolvePromise(response!);
      };

      const req = doRequest(
        {
          protocol: url.protocol,
          hostname: cleanHost,
          port: url.port ? Number(url.port) : undefined,
          path: `${url.pathname}${url.search}`,
          method,
          headers,
          agent: false,
          family: pinned.family,
          lookup: (_hostname, _opts, cb) => cb(null, pinned.address, pinned.family),
          ...(url.protocol === 'https:'
            ? { rejectUnauthorized: true, ...(isIP(cleanHost) ? {} : { servername: cleanHost }) }
            : {}),
        },
        res => {
          connected = true;
          const status = res.statusCode ?? 0;
          if (status >= 300 && status < 400) {
            res.resume();
            req.destroy();
            finish(new LedgerHttpRedirectError(status));
            return;
          }
          const rawRetryAfter = res.headers['retry-after'];
          const retryAfterHeader = Array.isArray(rawRetryAfter) ? (rawRetryAfter[0] ?? null) : (rawRetryAfter ?? null);
          const chunks: Buffer[] = [];
          let totalBytes = 0;
          res.on('data', (chunk: Buffer) => {
            if (settled) return;
            totalBytes += chunk.byteLength;
            if (totalBytes > this.maxResponseBytes) {
              res.destroy();
              req.destroy();
              finish(new LedgerHttpTransportError(`Budget ledger response exceeded ${this.maxResponseBytes} bytes`, { preConnect: false }));
              return;
            }
            chunks.push(chunk);
          });
          res.on('aborted', () => {
            finish(new LedgerHttpTransportError('Budget ledger response stream aborted', { preConnect: false }));
          });
          res.on('error', err => {
            finish(new LedgerHttpTransportError(err.message, { cause: err, preConnect: false }));
          });
          res.on('end', () => {
            if (!res.complete) {
              finish(new LedgerHttpTransportError('Budget ledger closed connection before completing response', { preConnect: false }));
              return;
            }
            finish(undefined, {
              status,
              body: Buffer.concat(chunks).toString('utf8'),
              retryAfterHeader,
            });
          });
        },
      );

      req.on('socket', socket => {
        if (url.protocol === 'https:') {
          const tlsSocket = socket as { authorized?: boolean; readyState?: string };
          if (tlsSocket.authorized && tlsSocket.readyState === 'open') {
            connected = true;
          } else {
            socket.once('secureConnect', () => { connected = true; });
          }
        } else if (socket.readyState === 'open') {
          connected = true;
        } else {
          socket.once('connect', () => { connected = true; });
        }
      });

      const onCallerAbort = () => {
        const reason = callerSignal?.reason instanceof Error
          ? callerSignal.reason
          : new Error('Model egress aborted by caller');
        req.destroy(reason);
        finish(reason);
      };
      if (callerSignal) {
        callerSignal.addEventListener('abort', onCallerAbort, { once: true });
      }

      const timer = setTimeout(() => {
        timedOut = true;
        const err = new LedgerHttpTimeoutError(`Agents budget ledger timed out after ${this.timeoutMs}ms`);
        req.destroy(err);
        finish(err);
      }, this.timeoutMs);
      timer.unref?.();

      req.on('error', err => {
        if (timedOut || err instanceof LedgerHttpTimeoutError) {
          finish(err instanceof LedgerHttpTimeoutError ? err : new LedgerHttpTimeoutError(err.message));
          return;
        }
        if (callerSignal?.aborted) {
          finish(callerSignal.reason instanceof Error ? callerSignal.reason : err);
          return;
        }
        const preConnect = isLedgerPreConnectErr(err) || !connected;
        finish(new LedgerHttpTransportError(err.message, { cause: err, preConnect }));
      });
      if (bodyBytes !== undefined) {
        req.end(bodyBytes);
      } else {
        req.end();
      }
    });
  }

  /**
   * Synchronously reserves budget in MDN-Agents (`POST /v1/budgets/reservations`).
   * Strictly fail-closed: throws a structured Foundry error on ANY denial, auth failure,
   * conflict, 5xx, timeout, network error, redirect, or malformed JSON response.
   */
  async reserve(rawRequest: BudgetReservationRequest, signal?: AbortSignal): Promise<BudgetReservationResponse> {
    const validated = budgetReservationRequestSchema.parse({
      ...rawRequest,
      ...(rawRequest.tenant_id ? {} : (this.defaultTenantId ? { tenant_id: this.defaultTenantId } : {})),
    });
    const meta = {
      provider: validated.context.provider,
      model: validated.context.model,
      route: validated.context.route,
    };
    const url = this.resolveTargetUrl('/v1/budgets/reservations', meta);
    const headers: Record<string, string> = {
      'idempotency-key': validated.idempotency_key,
    };
    if (validated.tenant_id) {
      headers['x-mdn-agents-tenant-id'] = validated.tenant_id;
    }

    let response: LedgerHttpResponse;
    try {
      response = await this.postJson(url, validated, headers, meta, signal);
    } catch (error) {
      if (signal?.aborted) throw error;
      if (error instanceof ServiceUnavailable) throw error;
      if (error instanceof LedgerHttpTimeoutError) {
        throw new TimeoutError('Model call blocked: Agents budget ledger timed out', {
          retryable: true,
          details: { failClosed: true, reason: 'ledger_timeout', ...meta },
          cause: error,
        });
      }
      if (error instanceof LedgerHttpRedirectError) {
        throw new ServiceUnavailable('Model call blocked: Agents budget ledger returned a redirect', {
          retryable: false,
          details: { failClosed: true, reason: 'ledger_redirect_blocked', ledgerStatus: error.status, ...meta },
          cause: error,
        });
      }
      throw new ServiceUnavailable('Model call blocked: Agents budget ledger is unreachable', {
        retryable: true,
        details: { failClosed: true, reason: 'ledger_unreachable', ...meta },
        cause: error,
      });
    }

    let parsedJson: unknown;
    try {
      parsedJson = response.body.trim().length > 0 ? JSON.parse(response.body) : null;
    } catch {
      if (response.status === 401 || response.status === 403) {
        throw new ServiceUnavailable(`Model call blocked: Agents budget ledger rejected credentials (HTTP ${response.status})`, {
          retryable: false,
          details: { failClosed: true, reason: 'ledger_auth_failed', ledgerStatus: response.status, ...meta },
        });
      }
      if (response.status >= 500) {
        throw new ServiceUnavailable(`Model call blocked: Agents budget ledger returned HTTP ${response.status}`, {
          retryable: true,
          details: { failClosed: true, reason: 'ledger_unavailable', ledgerStatus: response.status, ...meta },
        });
      }
      throw new ServiceUnavailable('Model call blocked: Agents budget ledger returned malformed JSON', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_malformed_response', ledgerStatus: response.status, ...meta },
      });
    }

    if (response.status === 200 || response.status === 201) {
      const checked = budgetReservationResponseSchema.safeParse(parsedJson);
      if (!checked.success) {
        throw new ServiceUnavailable('Model call blocked: Agents budget ledger returned invalid reservation payload', {
          retryable: false,
          details: { failClosed: true, reason: 'ledger_malformed_response', ledgerStatus: response.status, ...meta },
        });
      }
      return checked.data;
    }

    const errBody = parseLedgerErrorBody(parsedJson);
    const ledgerCode = errBody?.code;

    if (ledgerCode === 'KILL_SWITCH_ACTIVE') {
      const scopeLevel = errBody?.scopeLevel ?? 'global';
      throw new BudgetExceededError(
        errBody?.message ?? 'Model call blocked: kill switch active',
        {
          reason: 'kill_switch_active',
          scopeLevel,
          details: {
            failClosed: true,
            reason: 'kill_switch_active',
            scopeLevel,
            ledgerCode: 'KILL_SWITCH_ACTIVE',
            ...meta,
          },
        },
      );
    }

    if (ledgerCode === 'BUDGET_EXCEEDED') {
      const scopeLevel = errBody?.scopeLevel ?? 'unknown';
      throw new BudgetExceededError(
        errBody?.message ?? 'Model call blocked: budget exhausted',
        {
          reason: 'budget_exhausted',
          scopeLevel,
          details: {
            failClosed: true,
            reason: 'budget_exhausted',
            scopeLevel,
            ledgerCode: 'BUDGET_EXCEEDED',
            ...meta,
          },
        },
      );
    }

    if (ledgerCode === 'RATE_LIMITED') {
      const retryAfter = normalizeRetryAfterSeconds(errBody?.retryAfterSeconds ?? response.retryAfterHeader ?? undefined) ?? 1;
      throw new RateLimitedError(
        errBody?.message ?? 'Model call rate limited by budget ledger',
        {
          retryAfter: Math.max(1, retryAfter),
          details: {
            failClosed: true,
            reason: 'rate_limited',
            ...(errBody?.scopeLevel ? { scopeLevel: errBody.scopeLevel } : {}),
            ledgerCode: 'RATE_LIMITED',
            ...meta,
          },
        },
      );
    }

    if (response.status === 409 || ledgerCode === 'IDEMPOTENCY_CONFLICT') {
      throw new Conflict(
        errBody?.message ?? 'Model call blocked: budget reservation idempotency conflict',
        {
          code: 'CONFLICT',
          retryable: false,
          details: {
            failClosed: true,
            reason: 'idempotency_conflict',
            ledgerCode: ledgerCode ?? 'IDEMPOTENCY_CONFLICT',
            ledgerStatus: response.status,
            ...meta,
          },
        },
      );
    }

    if (response.status === 401 || response.status === 403) {
      throw new ServiceUnavailable(
        `Model call blocked: Agents budget ledger rejected credentials (HTTP ${response.status})`,
        {
          retryable: false,
          details: {
            failClosed: true,
            reason: 'ledger_auth_failed',
            ...(ledgerCode ? { ledgerCode } : {}),
            ledgerStatus: response.status,
            ...meta,
          },
        },
      );
    }

    if (response.status >= 500) {
      throw new ServiceUnavailable(
        errBody?.message ?? `Model call blocked: Agents budget ledger returned HTTP ${response.status}`,
        {
          retryable: true,
          details: {
            failClosed: true,
            reason: 'ledger_unavailable',
            ...(ledgerCode ? { ledgerCode } : {}),
            ledgerStatus: response.status,
            ...meta,
          },
        },
      );
    }

    throw new ServiceUnavailable(
      errBody?.message ?? `Model call blocked: Agents budget ledger rejected reservation (HTTP ${response.status})`,
      {
        retryable: false,
        details: {
          failClosed: true,
          reason: 'ledger_rejected',
          ...(ledgerCode ? { ledgerCode } : {}),
          ledgerStatus: response.status,
          ...meta,
        },
      },
    );
  }

  /**
   * Pre-send dispatch fence (`POST /v1/budgets/reservations/{reservation_id}/dispatch`).
   * MUST succeed immediately before initiating any outbound provider HTTP request so Agents
   * marks the reservation `dispatched` (conservative hold on expiry / crash / disconnect).
   * Strictly fail-closed: any transport, timeout, auth, policy, conflict, or schema failure
   * aborts before provider egress.
   */
  async dispatch(
    reservationId: string,
    meta: { provider: string; model: string; route: ModelEgressRoute; tenantId?: string; idempotencyKey?: string },
    signal?: AbortSignal,
  ): Promise<BudgetDispatchResponse> {
    const cleanId = reservationId.trim();
    if (!cleanId || cleanId.includes('/') || cleanId.includes('..') || /[\u0000-\u001f\u007f]/u.test(cleanId)) {
      throw new ServiceUnavailable('Model call blocked: invalid budget reservation ID for dispatch fence', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_invalid_reservation_id', ...meta },
      });
    }
    const url = this.resolveTargetUrl(`/v1/budgets/reservations/${encodeURIComponent(cleanId)}/dispatch`, meta);
    const tenantId = normalizeOptionalUuid(meta.tenantId) ?? this.defaultTenantId;
    const headers: Record<string, string> = {};
    if (tenantId) headers['x-mdn-agents-tenant-id'] = tenantId;
    if (meta.idempotencyKey) headers['idempotency-key'] = meta.idempotencyKey;

    let response: LedgerHttpResponse;
    try {
      response = await this.postJson(url, {}, headers, meta, signal);
    } catch (error) {
      if (signal?.aborted) throw error;
      if (error instanceof ServiceUnavailable) throw error;
      if (error instanceof LedgerHttpTimeoutError) {
        throw new TimeoutError('Model call blocked: Agents budget dispatch fence timed out', {
          retryable: false,
          details: { failClosed: true, reason: 'dispatch_fence_timeout', preConnect: false, reservationId: cleanId, ...meta },
          cause: error,
        });
      }
      if (error instanceof LedgerHttpRedirectError) {
        throw new ServiceUnavailable('Model call blocked: Agents budget dispatch fence returned a redirect', {
          retryable: false,
          details: { failClosed: true, reason: 'ledger_redirect_blocked', preConnect: false, ledgerStatus: error.status, reservationId: cleanId, ...meta },
          cause: error,
        });
      }
      const preConnect = error instanceof LedgerHttpTransportError ? error.preConnect : false;
      throw new ServiceUnavailable('Model call blocked: Agents budget dispatch fence is unreachable', {
        retryable: preConnect,
        details: { failClosed: true, reason: 'dispatch_fence_unreachable', preConnect, reservationId: cleanId, ...meta },
        cause: error,
      });
    }

    let parsedJson: unknown;
    try {
      parsedJson = response.body.trim().length > 0 ? JSON.parse(response.body) : null;
    } catch {
      if (response.status === 401 || response.status === 403) {
        throw new ServiceUnavailable(`Model call blocked: Agents budget dispatch fence rejected credentials (HTTP ${response.status})`, {
          retryable: false,
          details: { failClosed: true, reason: 'ledger_auth_failed', preDispatchRejected: true, ledgerStatus: response.status, reservationId: cleanId, ...meta },
        });
      }
      if (response.status >= 500) {
        throw new ServiceUnavailable(`Model call blocked: Agents budget dispatch fence returned HTTP ${response.status}`, {
          retryable: false,
          details: { failClosed: true, reason: 'dispatch_fence_unavailable', ledgerStatus: response.status, reservationId: cleanId, ...meta },
        });
      }
      throw new ServiceUnavailable('Model call blocked: Agents budget dispatch fence returned malformed JSON', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_malformed_response', ledgerStatus: response.status, reservationId: cleanId, ...meta },
      });
    }

    if (response.status === 200 || response.status === 201) {
      const checked = budgetDispatchResponseSchema.safeParse(parsedJson);
      if (!checked.success || checked.data.reservation_id !== cleanId) {
        throw new ServiceUnavailable('Model call blocked: Agents budget dispatch fence returned invalid payload', {
          retryable: false,
          details: { failClosed: true, reason: 'ledger_malformed_response', ledgerStatus: response.status, reservationId: cleanId, ...meta },
        });
      }
      return checked.data;
    }

    const errBody = parseLedgerErrorBody(parsedJson);
    const ledgerCode = errBody?.code;

    if (ledgerCode === 'KILL_SWITCH_ACTIVE') {
      const scopeLevel = errBody?.scopeLevel ?? 'global';
      throw new BudgetExceededError(errBody?.message ?? 'Model call blocked: kill switch active', {
        reason: 'kill_switch_active',
        scopeLevel,
        details: {
          failClosed: true,
          preDispatchRejected: true,
          reason: 'kill_switch_active',
          scopeLevel,
          ledgerCode: 'KILL_SWITCH_ACTIVE',
          reservationId: cleanId,
          ...meta,
        },
      });
    }

    if (ledgerCode === 'BUDGET_EXCEEDED') {
      const scopeLevel = errBody?.scopeLevel ?? 'unknown';
      throw new BudgetExceededError(errBody?.message ?? 'Model call blocked: budget exhausted', {
        reason: 'budget_exhausted',
        scopeLevel,
        details: {
          failClosed: true,
          preDispatchRejected: true,
          reason: 'budget_exhausted',
          scopeLevel,
          ledgerCode: 'BUDGET_EXCEEDED',
          reservationId: cleanId,
          ...meta,
        },
      });
    }

    if (ledgerCode === 'RATE_LIMITED') {
      const retryAfter = normalizeRetryAfterSeconds(errBody?.retryAfterSeconds ?? response.retryAfterHeader ?? undefined) ?? 1;
      throw new RateLimitedError(errBody?.message ?? 'Model call rate limited by budget ledger', {
        retryAfter: Math.max(1, retryAfter),
        details: {
          failClosed: true,
          preDispatchRejected: true,
          reason: 'rate_limited',
          ...(errBody?.scopeLevel ? { scopeLevel: errBody.scopeLevel } : {}),
          ledgerCode: 'RATE_LIMITED',
          reservationId: cleanId,
          ...meta,
        },
      });
    }

    if (response.status === 409) {
      throw new Conflict(errBody?.message ?? 'Model call blocked: budget reservation dispatch conflict', {
        code: 'CONFLICT',
        retryable: false,
        details: {
          failClosed: true,
          reason: 'dispatch_fence_conflict',
          ...(ledgerCode ? { ledgerCode } : {}),
          ledgerStatus: response.status,
          reservationId: cleanId,
          ...meta,
        },
      });
    }

    if (response.status === 401 || response.status === 403) {
      throw new ServiceUnavailable(`Model call blocked: Agents budget dispatch fence rejected credentials (HTTP ${response.status})`, {
        retryable: false,
        details: {
          failClosed: true,
          preDispatchRejected: true,
          reason: 'ledger_auth_failed',
          ...(ledgerCode ? { ledgerCode } : {}),
          ledgerStatus: response.status,
          reservationId: cleanId,
          ...meta,
        },
      });
    }

    if (response.status >= 500) {
      throw new ServiceUnavailable(errBody?.message ?? `Model call blocked: Agents budget dispatch fence returned HTTP ${response.status}`, {
        retryable: false,
        details: {
          failClosed: true,
          reason: 'dispatch_fence_unavailable',
          ...(ledgerCode ? { ledgerCode } : {}),
          ledgerStatus: response.status,
          reservationId: cleanId,
          ...meta,
        },
      });
    }

    throw new ServiceUnavailable(errBody?.message ?? `Model call blocked: Agents budget dispatch fence failed (HTTP ${response.status})`, {
      retryable: false,
      details: {
        failClosed: true,
        preDispatchRejected: response.status >= 400 && response.status < 500 && response.status !== 409,
        reason: 'dispatch_fence_rejected',
        ...(ledgerCode ? { ledgerCode } : {}),
        ledgerStatus: response.status,
        reservationId: cleanId,
        ...meta,
      },
    });
  }

  /**
   * Reconciles a previously reserved budget lease (`POST /v1/budgets/reservations/{reservation_id}/reconcile`).
   * Supports final settlement (`succeeded`, `unsent`, `failed_unbilled`), conservative hold
   * (`outcome_unknown` -> `held_unknown`), idempotent replay (identical `ledger_entry_id`),
   * and 409 `RECONCILE_CONFLICT` on conflicting late settlement.
   */
  async reconcile(
    reservationId: string,
    rawRequest: BudgetReconcileRequest,
    meta: { provider: string; model: string; route: ModelEgressRoute; tenantId?: string },
    signal?: AbortSignal,
  ): Promise<BudgetReconcileResponse> {
    const cleanId = reservationId.trim();
    if (!cleanId || cleanId.includes('/') || cleanId.includes('..') || /[\u0000-\u001f\u007f]/u.test(cleanId)) {
      throw new ServiceUnavailable('Invalid budget reservation ID for reconciliation', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_invalid_reservation_id', ...meta },
      });
    }
    const validated = budgetReconcileRequestSchema.parse(rawRequest);
    const url = this.resolveTargetUrl(`/v1/budgets/reservations/${encodeURIComponent(cleanId)}/reconcile`, meta);
    const tenantId = normalizeOptionalUuid(meta.tenantId) ?? this.defaultTenantId;
    const headers: Record<string, string> = {};
    if (tenantId) headers['x-mdn-agents-tenant-id'] = tenantId;

    let lastError: unknown;
    for (let attempt = 0; attempt <= this.reconcileMaxRetries; attempt++) {
      if (attempt > 0) {
        await delay(50 * attempt);
      }
      try {
        const response = await this.postJson(url, validated, headers, meta, signal);
        let parsedJson: unknown;
        try {
          parsedJson = response.body.trim().length > 0 ? JSON.parse(response.body) : null;
        } catch {
          if (response.status >= 500 && attempt < this.reconcileMaxRetries) {
            lastError = new ServiceUnavailable(`Agents budget reconcile returned HTTP ${response.status}`, {
              retryable: true,
              details: { failClosed: true, reason: 'ledger_reconcile_failed', ledgerStatus: response.status, ...meta },
            });
            continue;
          }
          throw new ServiceUnavailable('Agents budget reconcile returned malformed JSON', {
            retryable: false,
            details: { failClosed: true, reason: 'ledger_malformed_response', ledgerStatus: response.status, ...meta },
          });
        }
        if (response.status === 200 || response.status === 201) {
          const checked = budgetReconcileResponseSchema.safeParse(parsedJson);
          if (!checked.success) {
            throw new ServiceUnavailable('Agents budget reconcile returned invalid settlement payload', {
              retryable: false,
              details: { failClosed: true, reason: 'ledger_malformed_response', ledgerStatus: response.status, ...meta },
            });
          }
          return checked.data;
        }
        const errBody = parseLedgerErrorBody(parsedJson);
        if (response.status === 409 || errBody?.code === 'RECONCILE_CONFLICT' || errBody?.code === 'IDEMPOTENCY_CONFLICT') {
          throw new Conflict(
            errBody?.message ?? 'Budget reconciliation conflict: reservation already settled with different parameters',
            {
              code: 'CONFLICT',
              retryable: false,
              details: {
                failClosed: true,
                reason: 'reconcile_conflict',
                ledgerCode: errBody?.code ?? 'RECONCILE_CONFLICT',
                ledgerStatus: response.status,
                reservationId: cleanId,
                ...meta,
              },
            },
          );
        }
        if (response.status >= 500 && attempt < this.reconcileMaxRetries) {
          lastError = new ServiceUnavailable(
            errBody?.message ?? `Agents budget reconcile returned HTTP ${response.status}`,
            {
              retryable: true,
              details: { failClosed: true, reason: 'ledger_reconcile_failed', ledgerStatus: response.status, ...meta },
            },
          );
          continue;
        }
        throw new ServiceUnavailable(
          errBody?.message ?? `Agents budget reconcile failed (HTTP ${response.status})`,
          {
            retryable: response.status >= 500,
            details: {
              failClosed: true,
              reason: 'ledger_reconcile_failed',
              ...(errBody?.code ? { ledgerCode: errBody.code } : {}),
              ledgerStatus: response.status,
              ...meta,
            },
          },
        );
      } catch (error) {
        if (signal?.aborted) throw error;
        if (error instanceof Conflict) throw error;
        if (error instanceof ServiceUnavailable) {
          lastError = error;
          if (!error.retryable || attempt >= this.reconcileMaxRetries) throw error;
          continue;
        }
        const retryableErr = error instanceof LedgerHttpTimeoutError
          ? new TimeoutError('Agents budget reconcile timed out', {
              retryable: true,
              details: { failClosed: true, reason: 'ledger_reconcile_timeout', ...meta },
              cause: error,
            })
          : new ServiceUnavailable('Agents budget reconcile failed: ledger unreachable', {
              retryable: true,
              details: { failClosed: true, reason: 'ledger_reconcile_failed', ...meta },
              cause: error,
            });
        lastError = retryableErr;
        if (attempt >= this.reconcileMaxRetries) throw retryableErr;
      }
    }
    throw lastError;
  }

  /**
   * Reads back reservation state (`GET /v1/budgets/reservations/{reservation_id}`) for inspection
   * and two-service reconciliation verification.
   */
  async getReservation(
    reservationId: string,
    meta: { provider: string; model: string; route: ModelEgressRoute; tenantId?: string },
    signal?: AbortSignal,
  ): Promise<BudgetReservationReadback> {
    const cleanId = reservationId.trim();
    if (!cleanId || cleanId.includes('/') || cleanId.includes('..') || /[\u0000-\u001f\u007f]/u.test(cleanId)) {
      throw new ServiceUnavailable('Invalid budget reservation ID for readback', {
        retryable: false,
        details: { failClosed: true, reason: 'ledger_invalid_reservation_id', ...meta },
      });
    }
    const url = this.resolveTargetUrl(`/v1/budgets/reservations/${encodeURIComponent(cleanId)}`, meta);
    const tenantId = normalizeOptionalUuid(meta.tenantId) ?? this.defaultTenantId;
    const headers: Record<string, string> = {};
    if (tenantId) headers['x-mdn-agents-tenant-id'] = tenantId;
    const response = await this.sendHttpJson('GET', url, undefined, headers, meta, signal);
    const parsedJson = response.body.trim().length > 0 ? JSON.parse(response.body) : null;
    if (response.status !== 200) {
      const errBody = parseLedgerErrorBody(parsedJson);
      throw new ServiceUnavailable(errBody?.message ?? `Failed to read budget reservation (HTTP ${response.status})`, {
        retryable: response.status >= 500,
        details: {
          failClosed: true,
          reason: 'ledger_readback_failed',
          ledgerStatus: response.status,
          reservationId: cleanId,
          ...meta,
        },
      });
    }
    return budgetReservationReadbackSchema.parse(parsedJson);
  }

  /**
   * Authoritative readback of a settled entry from `GET /v1/budgets/ledger` (supported by live
   * MDN-Agents). Queries `?reservation_id=...&limit=200` first, and if talking to an older
   * server/mock that ignores `reservation_id` and returns a full page, paginates cleanly via
   * `next_cursor`/`cursor` or `offset` (capped at 25 pages = 5,000 entries).
   *
   * Returns a strict 3-state discriminated result so callers NEVER mistake transient lookup errors
   * (`503`, `429`, timeouts, transport/parse errors, `401`/`403`, or truncated pagination) for a
   * confirmed `not_found`:
   *   - `{ status: 'found', entry }`
   *   - `{ status: 'not_found' }` (explicit `200` exhausted with 0 matches, or explicit `404`/`405`/`501` unsupported)
   *   - `{ status: 'lookup_failed', errorCode, statusCode?, message }`
   */
  async findLedgerEntryByReservation(
    reservationId: string,
    meta: { provider: string; model: string; route: ModelEgressRoute; tenantId?: string },
    signal?: AbortSignal,
  ): Promise<BudgetLedgerEntryLookupResult> {
    const cleanId = reservationId.trim();
    if (!cleanId || cleanId.includes('/') || cleanId.includes('..') || /[\u0000-\u001f\u007f]/u.test(cleanId)) {
      return {
        status: 'lookup_failed',
        errorCode: 'ledger_invalid_reservation_id',
        message: 'Invalid reservation ID for authoritative ledger lookup',
      };
    }
    const pageSize = 200;
    const maxPages = 25;
    const tenantId = normalizeOptionalUuid(meta.tenantId) ?? this.defaultTenantId;
    const headers: Record<string, string> = {};
    if (tenantId) headers['x-mdn-agents-tenant-id'] = tenantId;

    const seenEntryKeys = new Set<string>();
    const seenCursors = new Set<string>();
    let offset = 0;
    let cursor: string | null = null;

    try {
      for (let page = 0; page < maxPages; page += 1) {
        if (signal?.aborted) {
          return {
            status: 'lookup_failed',
            errorCode: 'ledger_lookup_aborted',
            message: 'Authoritative ledger lookup aborted or timed out',
          };
        }
        const query = new URLSearchParams({
          reservation_id: cleanId,
          limit: String(pageSize),
        });
        if (cursor) {
          query.set('cursor', cursor);
        } else if (page > 0) {
          query.set('offset', String(offset));
        }
        const url = this.resolveTargetUrl(`/v1/budgets/ledger?${query.toString()}`, meta);
        const response = await this.sendHttpJson('GET', url, undefined, headers, meta, signal);
        if (response.status === 404 || response.status === 405 || response.status === 501) {
          return { status: 'not_found' };
        }
        if (response.status !== 200) {
          return {
            status: 'lookup_failed',
            errorCode: `ledger_lookup_http_${response.status}`,
            statusCode: response.status,
            message: `Authoritative ledger lookup returned HTTP ${response.status}`,
          };
        }
        let parsedJson: unknown;
        try {
          parsedJson = response.body.trim().length > 0 ? JSON.parse(response.body) : null;
        } catch {
          return {
            status: 'lookup_failed',
            errorCode: 'ledger_lookup_malformed_response',
            statusCode: response.status,
            message: 'Authoritative ledger lookup returned malformed JSON',
          };
        }
        if (!parsedJson || typeof parsedJson !== 'object' || Array.isArray(parsedJson)) {
          return {
            status: 'lookup_failed',
            errorCode: 'ledger_lookup_malformed_response',
            statusCode: response.status,
            message: 'Authoritative ledger lookup returned non-object payload',
          };
        }
        const payload = parsedJson as {
          entries?: unknown;
          next_cursor?: unknown;
          cursor?: unknown;
        };
        if (!Array.isArray(payload.entries)) {
          return {
            status: 'lookup_failed',
            errorCode: 'ledger_lookup_malformed_response',
            statusCode: response.status,
            message: 'Authoritative ledger lookup response missing entries array',
          };
        }
        const entries = payload.entries;
        if (entries.length === 0) {
          return { status: 'not_found' };
        }

        let newlySeen = 0;
        for (const raw of entries) {
          const checked = budgetLedgerEntryReadbackSchema.safeParse(raw);
          const dedupKey = checked.success
            ? checked.data.ledger_entry_id
            : (() => {
                try {
                  return JSON.stringify(raw);
                } catch {
                  return '';
                }
              })();
          if (dedupKey && !seenEntryKeys.has(dedupKey)) {
            seenEntryKeys.add(dedupKey);
            newlySeen += 1;
          }
          if (!checked.success) continue;
          if (checked.data.reservation_id !== cleanId) continue;
          if (tenantId && checked.data.tenant_id && checked.data.tenant_id !== tenantId) continue;
          return { status: 'found', entry: checked.data };
        }

        // Server ignored offset/cursor and repeated already-seen entries without exhausting pages.
        if (newlySeen === 0) {
          return {
            status: 'lookup_failed',
            errorCode: 'ledger_lookup_truncated',
            statusCode: response.status,
            message: 'Authoritative ledger pagination repeated seen entries without exhausting results',
          };
        }

        const rawNextCursor = typeof payload.next_cursor === 'string' && payload.next_cursor.trim().length > 0
          ? payload.next_cursor.trim()
          : (typeof payload.cursor === 'string' && payload.cursor.trim().length > 0 ? payload.cursor.trim() : null);

        if (rawNextCursor) {
          if (seenCursors.has(rawNextCursor)) {
            return {
              status: 'lookup_failed',
              errorCode: 'ledger_lookup_truncated',
              statusCode: response.status,
              message: 'Authoritative ledger pagination repeated cursor without exhausting results',
            };
          }
          seenCursors.add(rawNextCursor);
          cursor = rawNextCursor;
          continue;
        }

        // No cursor and short page => confirmed full exhaustion with 0 matches.
        if (entries.length < pageSize) {
          return { status: 'not_found' };
        }
        offset += entries.length;
        cursor = null;
      }
      return {
        status: 'lookup_failed',
        errorCode: 'ledger_lookup_truncated',
        statusCode: 200,
        message: `Authoritative ledger lookup reached page cap (${maxPages} pages) without exhausting results`,
      };
    } catch (error) {
      const errorCode = error instanceof LedgerHttpTimeoutError
        ? 'ledger_lookup_timeout'
        : (error instanceof LedgerHttpRedirectError ? 'ledger_lookup_redirect_blocked' : 'ledger_lookup_transport_error');
      return {
        status: 'lookup_failed',
        errorCode,
        message: error instanceof Error ? error.message : String(error),
      };
    }
  }

  async findSettledLedgerEntry(
    reservationId: string,
    meta: { provider: string; model: string; route: ModelEgressRoute; tenantId?: string },
    signal?: AbortSignal,
  ): Promise<BudgetLedgerEntryReadback | null> {
    const result = await this.findLedgerEntryByReservation(reservationId, meta, signal);
    return result.status === 'found' ? result.entry : null;
  }
}

function parseCsvEnv(raw?: string): string[] | undefined {
  if (!raw) return undefined;
  const parts = raw.split(',').map(s => s.trim()).filter(Boolean);
  return parts.length > 0 ? parts : undefined;
}

/** Constructs an `AgentsBudgetLedgerClient` from `FOUNDRY_AGENTS_BUDGET_*` (or legacy `EIGOS_*`) env vars. */
export function configuredAgentsBudgetLedger(
  env: Record<string, string | undefined> = process.env,
): AgentsBudgetLedgerClient | undefined {
  const baseUrl = foundryEnv('AGENTS_BUDGET_URL', env)?.trim();
  if (!baseUrl) return undefined;
  const timeoutRaw = foundryEnv('AGENTS_BUDGET_TIMEOUT_MS', env);
  const leaseRaw = foundryEnv('AGENTS_BUDGET_LEASE_TTL_SECONDS', env);
  return new AgentsBudgetLedgerClient({
    baseUrl,
    authToken: foundryEnv('AGENTS_BUDGET_TOKEN', env),
    tenantId: foundryEnv('AGENTS_BUDGET_TENANT_ID', env) ?? foundryEnv('AGENTS_TENANT_ID', env),
    subject: foundryEnv('AGENTS_BUDGET_SUBJECT', env),
    timeoutMs: timeoutRaw ? Number(timeoutRaw) : undefined,
    leaseTtlSeconds: leaseRaw ? Number(leaseRaw) : undefined,
    allowPrivateHttp: foundryEnv('AGENTS_BUDGET_ALLOW_PRIVATE_HTTP', env) === 'true',
    allowedPrivateCidrs: parseCsvEnv(foundryEnv('AGENTS_BUDGET_ALLOWED_PRIVATE_CIDRS', env)),
    allowedPrivateHosts: parseCsvEnv(foundryEnv('AGENTS_BUDGET_ALLOWED_PRIVATE_HOSTS', env)),
  });
}
