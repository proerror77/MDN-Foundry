import { createHash } from 'node:crypto';
import type { LookupAddress } from 'node:dns';
import { lookup } from 'node:dns/promises';
import { request as httpRequest, type IncomingMessage } from 'node:http';
import { request as httpsRequest } from 'node:https';
import { BlockList, isIP } from 'node:net';
import { z } from 'zod';
import { objectRefSchema, type ObjectRef } from '../ontology/schema.js';
import type { AgentDriver } from './agent.js';
import type { ChangeWake, GeofenceTransition } from './change-subscriptions.js';
import { isAllowedPublicIpAddress, isLoopbackIpAddress } from './component-source-egress.js';
import type { Database } from './database.js';
import { DEFAULT_MAX_COOPERATIVE_REFUNDS, type Task } from './tasks.js';

/**
 * Cross-repo delivery contract: MDN Foundry change subscriptions -> SAME MDN-Agents Session.
 *
 * 1. Session routing:
 *    - Foundry `conversationId` resolves to an existing MDN-Agents `session_id` UUID via:
 *      (a) explicit `resolveSessionId` callback (receives `{ owner, taskId }`), or
 *      (b) owner-scoped `sessionMap` (`{ [owner]: { [conversationId]: sessionId } }`,
 *          `"<owner>::<conversationId>": "<sessionId>"`, or bare keys ONLY when `sessionMapOwner` matches `task.owner`), or
 *      (c) `mdn-agents:session:<uuid>` prefix / direct RFC-4122 UUID ONLY when `allowDirectUuid` is explicitly `true`
 *          (default `false`, and optionally restricted to `allowedDirectUuidOwners`).
 *    - Unroutable `conversationId` or remote 404/409 fails permanently with `PermanentDeliveryError`.
 *    - This bridge NEVER calls `POST /api/sessions` or creates a stray session/workflow.
 *
 * 2. Deterministic idempotency:
 *    - `idempotency_key = "foundry-wake:v1:" + sha256_hex("foundry-change-wake:v1\0" + subscription + "\0" + after + "\0" + through + "\0" + requestId)`
 *    - `event_id` matches MDN-Agents `deterministic_record_id(session_id, "foundry-change-wake", &[idempotency_key])`
 *      byte-for-byte (SHA-256 over `"mdn-agents-durable-record-v1" || session_uuid_16bytes || "foundry-change-wake" || 0x00 || idempotency_key`,
 *      first 16 bytes with RFC-4122 version/variant bits set).
 *    - Event payloads contain strictly deterministic fields (no wall-clock timestamps, worker IDs, or attempt counts)
 *      so MDN-Agents `append_event_once` + `validate_idempotent_event_identity` deduplicates retries/restarts safely.
 *
 * 3. HTTP ingress:
 *    - `POST {baseUrl}/api/sessions/{session_id}/events`
 *    - Body: `{ events: [{ type: "foundry.ontology_changes" | "foundry.machinery_replanned", idempotency_key, payload }] }`
 *    - Single-event requests also send `Idempotency-Key: <idempotency_key>`.
 *
 * 4. Retry / ack / recovery:
 *    - 2xx with matching `session_id` events -> ack & complete task cleanly (including idempotent replay).
 *    - Network error / timeout / 408 / 425 / 429 / 5xx -> throw `RetryableDeliveryError` while `attempt < maxAttempts`
 *      so Foundry `Worker` postpones via `Tasks.postpone()` without losing the wake; once attempts are exhausted,
 *      surface `PermanentDeliveryError`.
 *    - 400 / 401 / 403 / 404 / 409 / 422 / routing error -> throw `PermanentDeliveryError` immediately without retry.
 */

export const FOUNDRY_CHANGE_WAKE_SCHEMA_VERSION = 'foundry_change_wake.v1';
export const FOUNDRY_SOURCE_SYSTEM = 'mdn-foundry';
export const FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE = 'foundry.ontology_changes';
export const FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE = 'foundry.machinery_replanned';
export const FOUNDRY_WAKE_IDEMPOTENCY_DOMAIN = 'foundry-change-wake:v1';
export const FOUNDRY_WAKE_IDEMPOTENCY_PREFIX = 'foundry-wake:v1:';
export const MDN_AGENTS_DURABLE_RECORD_DOMAIN = 'mdn-agents-durable-record-v1';
export const MDN_AGENTS_FOUNDRY_WAKE_RECORD_KIND = 'foundry-change-wake';
export const MDN_AGENTS_SESSION_CONVERSATION_PREFIX = 'mdn-agents:session:';
export const SESSION_MAP_OWNER_DELIMITER = '::';

const UUID_REGEX = /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/;
const NON_NEGATIVE_INT_STRING = /^\d+$/;
const CONTROL_CHAR_REGEX = /[\u0000-\u001f\u007f]/u;
const MAX_SUCCESS_RESPONSE_BYTES = 1024 * 1024;
const MAX_ERROR_RESPONSE_BYTES = 16 * 1024;

const commitsWindowSchema = z.strictObject({
  after: z.string().regex(NON_NEGATIVE_INT_STRING),
  through: z.string().regex(NON_NEGATIVE_INT_STRING),
}).refine(window => BigInt(window.through) >= BigInt(window.after), {
  message: 'commits.through must be greater than or equal to commits.after',
});

const geofenceTransitionSchema = z.strictObject({
  object: objectRefSchema,
  transition: z.enum(['enter', 'exit']),
});

export const changeWakeSchema = z.strictObject({
  event: z.literal('ontology_changes'),
  subscription: z.uuid(),
  commits: commitsWindowSchema,
  types: z.array(z.string().min(1).max(128)),
  links: z.array(z.string().min(1).max(128)),
  geofenceTransitions: z.array(geofenceTransitionSchema).optional(),
});

export const machineryReplannedWakeSchema = z.strictObject({
  event: z.literal('machinery_replanned'),
  subscription: z.uuid(),
  object: objectRefSchema,
  release: z.string().min(1).max(256),
  commits: commitsWindowSchema,
});

export const foundryChangeWakeSchema = z.discriminatedUnion('event', [
  changeWakeSchema,
  machineryReplannedWakeSchema,
]);

export type MachineryReplannedWake = z.output<typeof machineryReplannedWakeSchema>;
export type FoundryChangeWake = ChangeWake | MachineryReplannedWake;

export type MdnAgentsChangeWakeEventType =
  | typeof FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE
  | typeof FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE;

export interface MdnAgentsOntologyChangesPayload {
  schema_version: typeof FOUNDRY_CHANGE_WAKE_SCHEMA_VERSION;
  source_system: typeof FOUNDRY_SOURCE_SYSTEM;
  event: 'ontology_changes';
  subscription: string;
  request_id: string;
  conversation_id: string;
  commits: { after: string; through: string };
  types: string[];
  links: string[];
  geofence_transitions?: GeofenceTransition[];
  summary: string;
}

export interface MdnAgentsMachineryReplannedPayload {
  schema_version: typeof FOUNDRY_CHANGE_WAKE_SCHEMA_VERSION;
  source_system: typeof FOUNDRY_SOURCE_SYSTEM;
  event: 'machinery_replanned';
  subscription: string;
  request_id: string;
  conversation_id: string;
  commits: { after: string; through: string };
  object: ObjectRef;
  release: string;
  summary: string;
}

export type MdnAgentsSessionEventPayload =
  | MdnAgentsOntologyChangesPayload
  | MdnAgentsMachineryReplannedPayload;

export interface MdnAgentsIncomingEvent {
  type: MdnAgentsChangeWakeEventType;
  idempotency_key: string;
  payload: MdnAgentsSessionEventPayload;
}

export interface MdnAgentsSendSessionEventsRequest {
  events: MdnAgentsIncomingEvent[];
}

export interface MdnAgentsSessionEventResponse {
  id: string;
  session_id: string;
  seq: number;
  event_type: string;
  payload?: unknown;
  created_at?: string;
}

export interface ParsedChangeWakeEntry {
  wake: FoundryChangeWake;
  requestId: string;
}

export interface ChangeWakeDeliveryItem {
  event: FoundryChangeWake['event'];
  eventType: MdnAgentsChangeWakeEventType;
  subscription: string;
  requestId: string;
  commits: { after: string; through: string };
  idempotencyKey: string;
  deterministicEventId: string;
  remoteEventId: string;
  remoteEventSeq: number;
}

export interface ChangeWakeDeliveryReceipt {
  delivered: true;
  sessionId: string;
  conversationId: string;
  deliveries: ChangeWakeDeliveryItem[];
}

export type PermanentDeliveryErrorCode =
  | 'invalid_wake_payload'
  | 'unauthorized_wake'
  | 'egress_denied'
  | 'unroutable_conversation'
  | 'session_not_found'
  | 'auth_denied'
  | 'session_conflict'
  | 'client_error'
  | 'invalid_response'
  | 'session_mismatch'
  | 'retry_exhausted';

export type RetryableDeliveryErrorCode =
  | 'network_error'
  | 'timeout'
  | 'rate_limited'
  | 'upstream_unavailable';

export class RetryableDeliveryError extends Error {
  readonly until: string;
  readonly code: RetryableDeliveryErrorCode;
  readonly status?: number;
  readonly attempt: number;
  readonly maxAttempts: number;
  readonly refundAttempt: boolean;
  readonly maxCooperativeRefunds?: number;

  constructor(
    message: string,
    until: string,
    details: {
      code: RetryableDeliveryErrorCode;
      status?: number;
      attempt: number;
      maxAttempts: number;
      refundAttempt?: boolean;
      maxCooperativeRefunds?: number;
      cause?: unknown;
    },
  ) {
    super(message, details.cause !== undefined ? { cause: details.cause } : undefined);
    this.name = 'RetryableDeliveryError';
    this.until = until;
    this.code = details.code;
    this.status = details.status;
    this.attempt = details.attempt;
    this.maxAttempts = details.maxAttempts;
    this.refundAttempt = details.refundAttempt ?? false;
    this.maxCooperativeRefunds = details.maxCooperativeRefunds;
  }
}

export class PermanentDeliveryError extends Error {
  readonly code: PermanentDeliveryErrorCode;
  readonly status?: number;
  readonly sessionId?: string;
  readonly conversationId?: string;

  constructor(
    message: string,
    details: {
      code: PermanentDeliveryErrorCode;
      status?: number;
      sessionId?: string;
      conversationId?: string;
      cause?: unknown;
    },
  ) {
    super(message, details.cause !== undefined ? { cause: details.cause } : undefined);
    this.name = 'PermanentDeliveryError';
    this.code = details.code;
    this.status = details.status;
    this.sessionId = details.sessionId;
    this.conversationId = details.conversationId;
  }
}

export type SessionIdResolver = (
  conversationId: string,
  context: { owner: string; taskId: string },
) => string | undefined | Promise<string | undefined>;

export type OwnerScopedSessionMap =
  | ReadonlyMap<string, string>
  | Readonly<Record<string, string | Readonly<Record<string, string>>>>;

export interface MdnAgentsSessionBridgeOptions {
  /** Base URL of MDN-Agents API (e.g. `http://127.0.0.1:8080`). */
  baseUrl: string;
  /** Optional bearer token for `Authorization: Bearer <token>`. */
  authToken?: string;
  /** Optional tenant UUID for `x-mdn-agents-tenant-id`. */
  tenantId?: string;
  /** Optional subject for trusted identity ingress `x-mdn-agents-subject`. */
  subject?: string;
  /** Opt-in, subscription-bound credentials. When set, only machinery uses the default identity. */
  readonlyWake?: {
    bindings: readonly ReadonlyWakeBinding[];
    tokens: Partial<Record<ReadonlyWakeBinding['ontology'], string>>;
  };
  /** Optional extra static headers (never overrides `Content-Type` or `Idempotency-Key`). */
  headers?: Readonly<Record<string, string>>;
  /**
   * Optional explicit owner-scoped mapping from Foundry `(owner, conversationId)` -> MDN-Agents `session_id` UUID.
   * Supports nested `{ [owner]: { [conversationId]: sessionId } }`, composite `"<owner>::<conversationId>": sessionId`,
   * or bare `"<conversationId>": sessionId` ONLY when `sessionMapOwner` is explicitly configured and matches `task.owner`.
   */
  sessionMap?: OwnerScopedSessionMap;
  /** Explicit single owner allowed to match bare (unscoped) keys in `sessionMap`. */
  sessionMapOwner?: string;
  /** Optional dynamic resolver from Foundry `conversationId` -> MDN-Agents `session_id` UUID. */
  resolveSessionId?: SessionIdResolver;
  /** Allow direct UUID and `mdn-agents:session:<uuid>` routing when not found in `sessionMap` (default: false, fail closed). */
  allowDirectUuid?: boolean;
  /** Optional allowlist of Foundry owners permitted to use direct UUID routing when `allowDirectUuid: true`. */
  allowedDirectUuidOwners?: ReadonlySet<string> | readonly string[];
  /** Optional Foundry `Database` handle used to look up per-event `request_id` rows in `task_inbox_events` for coalesced batches. */
  db?: Database;
  /** Per-request HTTP timeout in milliseconds (default: 15000). */
  requestTimeoutMs?: number;
  /** Maximum delivery attempts before dead-lettering a transient failure (defaults to `task.max_attempts ?? 3`). */
  maxAttempts?: number;
  /** Maximum cooperative `worker.stop()` attempt refunds before consuming normal retry attempts (default: 5). */
  maxCooperativeRefunds?: number;
  /** Initial exponential backoff delay in milliseconds after a transient failure (default: 1000). */
  initialRetryDelayMs?: number;
  /** Maximum backoff / Retry-After delay in milliseconds (default: 30000). */
  maxRetryDelayMs?: number;
  /** Optional custom `fetch` implementation for testing or custom transports. */
  fetchImpl?: typeof fetch;
  /** Optional DNS lookup override for testing SSRF/egress validation. */
  dnsLookup?: (hostname: string) => Promise<Array<{ address: string; family: number }>>;
  /**
   * Optional installation-level allowlist of private-network IPv4/IPv6 CIDRs (e.g. `10.96.0.0/12`, `fd12:3456::/48`)
   * permitted for MDN-Agents bridge egress. Default unset (fail-closed: all private IPs blocked).
   * Cloud metadata, link-local, loopback (for non-loopback hosts), unspecified, and multicast ranges
   * remain unconditionally blocked even if an overly broad CIDR is configured.
   */
  allowedPrivateCidrs?: readonly string[];
  /**
   * Optional installation-level allowlist of private/internal hostnames or subdomain suffixes
   * (e.g. `agents.default.svc.cluster.local`, `*.svc.cluster.local`, `agents.prod.internal`)
   * permitted for MDN-Agents bridge egress. Default unset (fail-closed: `.local`/`.internal` blocked).
   * Cloud metadata hostnames (`metadata.google.internal`, `metadata`, `instance-data.ec2.internal`, etc.)
   * remain unconditionally blocked even if explicitly listed or matched by a wildcard.
   */
  allowedPrivateHosts?: readonly string[];
  /**
   * Explicitly opt in to plain `http:` for non-loopback endpoints authorized by `allowedPrivateCidrs`
   * and/or `allowedPrivateHosts` (default: `false`, requiring `https:` for all non-loopback endpoints).
   * Plain HTTP to public internet or non-allowlisted endpoints is never permitted.
   */
  allowPrivateHttp?: boolean;
  /** Optional clock override for deterministic tests. */
  now?: () => number;
}

export interface TaskInboxEventRow {
  position: number;
  request_id: string;
  message: string;
}

const sessionEventResponseSchema = z.object({
  id: z.uuid(),
  session_id: z.uuid(),
  seq: z.number().int().nonnegative(),
  event_type: z.string().min(1),
}).passthrough();

const sessionEventsResponseSchema = z.array(sessionEventResponseSchema);

function normalizeUuid(raw: string): string | undefined {
  const trimmed = raw.trim();
  if (!UUID_REGEX.test(trimmed)) return undefined;
  return trimmed.toLowerCase();
}

function uuidToBytes(uuid: string): Uint8Array {
  const hex = uuid.replaceAll('-', '');
  if (hex.length !== 32) {
    throw new Error(`Invalid UUID: ${uuid}`);
  }
  const bytes = new Uint8Array(16);
  for (let i = 0; i < 16; i++) {
    bytes[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return bytes;
}

function bytesToUuid(bytes: Uint8Array): string {
  let hex = '';
  for (const byte of bytes) {
    hex += byte.toString(16).padStart(2, '0');
  }
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
}

function sanitizeDetail(raw: string, maxLen = 240): string {
  const cleaned = raw.replace(/[\u0000-\u001f\u007f]+/gu, ' ').replace(/\s+/g, ' ').trim();
  if (cleaned.length <= maxLen) return cleaned;
  return `${cleaned.slice(0, maxLen - 3)}...`;
}

function assertCleanIdPart(value: string, label: string): string {
  if (!value || value.length > 128 || CONTROL_CHAR_REGEX.test(value)) {
    throw new PermanentDeliveryError(`Invalid Foundry wake ${label}`, {
      code: 'invalid_wake_payload',
    });
  }
  return value;
}

function lookupOwnerScopedSessionMap(
  sessionMap: OwnerScopedSessionMap,
  owner: string,
  conversationId: string,
  sessionMapOwner?: string,
  rejectAmbiguous = false,
): string | undefined {
  if (!owner) return undefined;
  let match: string | undefined;
  const record = (value: string) => {
    if (match !== undefined) throw new Error('Ambiguous read-only wake session mapping');
    match = value;
  };
  const recordMap = sessionMap instanceof Map
    ? undefined
    : (sessionMap as Readonly<Record<string, string | Readonly<Record<string, string>>>>);
  if (recordMap && Object.hasOwn(recordMap, owner)) {
    const ownerBucket = recordMap[owner];
    if (ownerBucket && typeof ownerBucket === 'object' && Object.hasOwn(ownerBucket, conversationId)) {
      const candidate = ownerBucket[conversationId];
      if (typeof candidate === 'string') record(candidate);
    }
  }
  if (match !== undefined && !rejectAmbiguous) return match;
  if (!owner.includes(SESSION_MAP_OWNER_DELIMITER)) {
    const compositeKey = `${owner}${SESSION_MAP_OWNER_DELIMITER}${conversationId}`;
    if (sessionMap instanceof Map) {
      const candidate = sessionMap.get(compositeKey);
      if (candidate !== undefined) record(candidate);
    } else if (recordMap && Object.hasOwn(recordMap, compositeKey)) {
      const candidate = recordMap[compositeKey];
      if (typeof candidate === 'string') record(candidate);
    }
  }
  if (match !== undefined && !rejectAmbiguous) return match;
  const scopedOwner = sessionMapOwner?.trim();
  if (scopedOwner && owner === scopedOwner && !conversationId.includes(SESSION_MAP_OWNER_DELIMITER)) {
    if (sessionMap instanceof Map) {
      const candidate = sessionMap.get(conversationId);
      if (candidate !== undefined) record(candidate);
    }
    if (recordMap && Object.hasOwn(recordMap, conversationId)) {
      const candidate = recordMap[conversationId];
      if (typeof candidate === 'string') record(candidate);
    }
  }
  return match;
}

/**
 * Resolves a Foundry `(owner, conversationId)` pair to an existing MDN-Agents `session_id` UUID.
 * Fails closed unless matched by an owner-aware resolver/sessionMap binding or an explicit `allowDirectUuid: true` opt-in.
 * Fails permanently rather than ever creating a stray session or workflow.
 */
export async function resolveMdnAgentsSessionId(
  conversationId: string | null | undefined,
  options: {
    sessionMap?: OwnerScopedSessionMap;
    sessionMapOwner?: string;
    resolveSessionId?: SessionIdResolver;
    allowDirectUuid?: boolean;
    allowedDirectUuidOwners?: ReadonlySet<string> | readonly string[];
    owner?: string;
    taskId?: string;
  } = {},
): Promise<string> {
  if (typeof conversationId !== 'string' || conversationId.trim().length === 0) {
    throw new PermanentDeliveryError(
      'Cannot route Foundry change wake: task has no conversationId for an existing MDN-Agents session',
      { code: 'unroutable_conversation' },
    );
  }
  const rawConversationId = conversationId;
  const owner = options.owner?.trim() ?? '';
  if (options.resolveSessionId) {
    const resolved = await options.resolveSessionId(rawConversationId, {
      owner,
      taskId: options.taskId ?? '',
    });
    if (resolved !== undefined) {
      const normalized = normalizeUuid(resolved);
      if (!normalized) {
        throw new PermanentDeliveryError(
          `Session resolver mapped Foundry conversationId "${sanitizeDetail(rawConversationId, 80)}" to an invalid MDN-Agents session UUID`,
          { code: 'unroutable_conversation', conversationId: rawConversationId },
        );
      }
      return normalized;
    }
  }
  if (options.sessionMap) {
    const mapped = lookupOwnerScopedSessionMap(
      options.sessionMap,
      owner,
      rawConversationId,
      options.sessionMapOwner,
    );
    if (mapped !== undefined) {
      const normalized = normalizeUuid(mapped);
      if (!normalized) {
        throw new PermanentDeliveryError(
          `Session map entry for Foundry conversationId "${sanitizeDetail(rawConversationId, 80)}" is not a valid MDN-Agents session UUID`,
          { code: 'unroutable_conversation', conversationId: rawConversationId },
        );
      }
      return normalized;
    }
  }
  if (options.allowDirectUuid === true) {
    const directUuidOwnerAllowed = options.allowedDirectUuidOwners === undefined
      ? true
      : owner.length > 0 && (
          Array.isArray(options.allowedDirectUuidOwners)
            ? options.allowedDirectUuidOwners.includes(owner)
            : (options.allowedDirectUuidOwners as ReadonlySet<string>).has(owner)
        );
    if (directUuidOwnerAllowed) {
      if (rawConversationId.startsWith(MDN_AGENTS_SESSION_CONVERSATION_PREFIX)) {
        const suffix = rawConversationId.slice(MDN_AGENTS_SESSION_CONVERSATION_PREFIX.length);
        const normalized = normalizeUuid(suffix);
        if (!normalized) {
          throw new PermanentDeliveryError(
            `Foundry conversationId "${sanitizeDetail(rawConversationId, 80)}" has invalid MDN-Agents session UUID after prefix "${MDN_AGENTS_SESSION_CONVERSATION_PREFIX}"`,
            { code: 'unroutable_conversation', conversationId: rawConversationId },
          );
        }
        return normalized;
      }
      const direct = normalizeUuid(rawConversationId);
      if (direct) return direct;
    }
  }
  throw new PermanentDeliveryError(
    `Cannot route Foundry conversationId "${sanitizeDetail(rawConversationId, 80)}" to an MDN-Agents session UUID: configure an owner-scoped sessionMap binding, resolveSessionId callback, or explicit allowDirectUuid opt-in`,
    { code: 'unroutable_conversation', conversationId: rawConversationId },
  );
}

/**
 * Computes the deterministic idempotency key for a single Foundry change wake from
 * `(subscription, commits.after, commits.through, requestId)`.
 */
export function deriveFoundryWakeIdempotencyKey(input: {
  subscription: string;
  commits: { after: string; through: string };
  requestId: string;
}): string {
  const subscription = normalizeUuid(input.subscription);
  if (!subscription) {
    throw new PermanentDeliveryError('Invalid Foundry wake subscription UUID', {
      code: 'invalid_wake_payload',
    });
  }
  const commits = commitsWindowSchema.parse(input.commits);
  const requestId = assertCleanIdPart(input.requestId, 'requestId');
  const hash = createHash('sha256')
    .update(FOUNDRY_WAKE_IDEMPOTENCY_DOMAIN, 'utf8')
    .update('\0', 'utf8')
    .update(subscription, 'utf8')
    .update('\0', 'utf8')
    .update(commits.after, 'utf8')
    .update('\0', 'utf8')
    .update(commits.through, 'utf8')
    .update('\0', 'utf8')
    .update(requestId, 'utf8')
    .digest('hex');
  return `${FOUNDRY_WAKE_IDEMPOTENCY_PREFIX}${hash}`;
}

/**
 * Computes the exact deterministic `session_events.id` UUID matching MDN-Agents'
 * `deterministic_record_id(session_id, "foundry-change-wake", &[idempotency_key])`.
 */
export function deriveMdnAgentsWakeEventId(sessionId: string, idempotencyKey: string): string {
  const normalizedSessionId = normalizeUuid(sessionId);
  if (!normalizedSessionId) {
    throw new PermanentDeliveryError('Invalid MDN-Agents session UUID for deterministic event ID', {
      code: 'unroutable_conversation',
    });
  }
  assertCleanIdPart(idempotencyKey, 'idempotencyKey');
  const digestBytes = createHash('sha256')
    .update(MDN_AGENTS_DURABLE_RECORD_DOMAIN, 'utf8')
    .update(uuidToBytes(normalizedSessionId))
    .update(MDN_AGENTS_FOUNDRY_WAKE_RECORD_KIND, 'utf8')
    .update(Uint8Array.of(0))
    .update(idempotencyKey, 'utf8')
    .digest();
  const uuidBytes = new Uint8Array(digestBytes.subarray(0, 16));
  uuidBytes[6] = (uuidBytes[6]! & 0x0f) | 0x40;
  uuidBytes[8] = (uuidBytes[8]! & 0x3f) | 0x80;
  return bytesToUuid(uuidBytes);
}

function tryParseJsonObject(line: string): Record<string, unknown> | undefined {
  const trimmed = line.trim();
  if (!trimmed.startsWith('{') || !trimmed.endsWith('}')) return undefined;
  try {
    const parsed: unknown = JSON.parse(trimmed);
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
      return parsed as Record<string, unknown>;
    }
  } catch {
    return undefined;
  }
  return undefined;
}

function isNonWakeTask(task: Task): boolean {
  return Boolean(
    task.input.scheduledAction
    || task.input.actionInvocation
    || task.input.placeContinuation
    || task.cognitive_context,
  );
}

/**
 * Returns true ONLY if the task is an authenticated server-originated Foundry change-subscription
 * wake (`task.task_kind === 'foundry_change_wake'`). Ordinary `'user'` tasks are never intercepted
 * regardless of message text or `request_id`.
 */
export function isFoundryChangeWakeTask(task: Task): boolean {
  if (task.task_kind !== 'foundry_change_wake') return false;
  if (isNonWakeTask(task)) return false;
  return true;
}

/**
 * Parses an authenticated Foundry change-subscription wake `Task` (including coalesced multi-wake
 * conversation batches) into normalized change wake entries. Returns `null` for ordinary non-wake
 * tasks (`task_kind !== 'foundry_change_wake'`). Throws `PermanentDeliveryError` if a wake task
 * payload is malformed.
 */
export function parseFoundryChangeWakeTask(
  task: Task,
  inboxEvents?: readonly TaskInboxEventRow[],
): ParsedChangeWakeEntry[] | null {
  if (task.task_kind !== 'foundry_change_wake' || isNonWakeTask(task)) return null;
  const rawEntries: Array<{ message: string; requestId?: string }> = inboxEvents && inboxEvents.length > 0
    ? [...inboxEvents]
        .sort((left, right) => left.position - right.position)
        .map(row => ({ message: row.message.trim(), requestId: row.request_id }))
    : task.input.message
        .split('\n')
        .map(line => line.trim())
        .filter(Boolean)
        .map((message, index, all) => ({
          message,
          requestId: all.length === 1 ? task.request_id : undefined,
        }));

  if (rawEntries.length === 0) {
    throw new PermanentDeliveryError('Foundry change-subscription wake task has an empty message', {
      code: 'invalid_wake_payload',
      conversationId: task.conversation_id ?? undefined,
    });
  }

  const parsed: ParsedChangeWakeEntry[] = [];
  for (let index = 0; index < rawEntries.length; index++) {
    const entry = rawEntries[index]!;
    const jsonObject = tryParseJsonObject(entry.message);
    if (!jsonObject) {
      throw new PermanentDeliveryError(
        `Foundry change-subscription wake line ${index + 1} is not valid wake JSON`,
        { code: 'invalid_wake_payload', conversationId: task.conversation_id ?? undefined },
      );
    }
    const result = foundryChangeWakeSchema.safeParse(jsonObject);
    if (!result.success) {
      throw new PermanentDeliveryError(
        `Foundry change-subscription wake line ${index + 1} failed validation: ${sanitizeDetail(result.error.message, 160)}`,
        { code: 'invalid_wake_payload', conversationId: task.conversation_id ?? undefined },
      );
    }
    const wake = result.data;
    const normalizedSub = wake.subscription.toLowerCase();
    const canonicalSubscriptionRequestId = `subscription:${normalizedSub}:${wake.commits.after}`;
    const requestId = entry.requestId
      ?? (index === 0 && task.request_id === canonicalSubscriptionRequestId
        ? task.request_id
        : canonicalSubscriptionRequestId);
    assertCleanIdPart(requestId, 'requestId');
    parsed.push({
      wake: wake.event === 'ontology_changes'
        ? {
            event: 'ontology_changes',
            subscription: normalizedSub,
            commits: { after: wake.commits.after, through: wake.commits.through },
            types: [...new Set(wake.types)].sort(),
            links: [...new Set(wake.links)].sort(),
            ...(wake.geofenceTransitions && wake.geofenceTransitions.length > 0
              ? {
                  geofenceTransitions: [...wake.geofenceTransitions].sort((a, b) =>
                    `${a.object.type}\0${a.object.id}\0${a.transition}`.localeCompare(
                      `${b.object.type}\0${b.object.id}\0${b.transition}`,
                      'en',
                    )),
                }
              : {}),
          }
        : {
            event: 'machinery_replanned',
            subscription: normalizedSub,
            object: { type: wake.object.type, id: wake.object.id },
            release: wake.release,
            commits: { after: wake.commits.after, through: wake.commits.through },
          },
      requestId,
    });
  }
  return parsed;
}

function summarizeWake(wake: FoundryChangeWake): string {
  if (wake.event === 'machinery_replanned') {
    return `Foundry machinery replanned for ${wake.object.type}/${wake.object.id} (release ${wake.release}, commits ${wake.commits.after}..${wake.commits.through})`;
  }
  const parts: string[] = [];
  if (wake.types.length > 0) parts.push(`types=[${wake.types.join(', ')}]`);
  if (wake.links.length > 0) parts.push(`links=[${wake.links.join(', ')}]`);
  if (wake.geofenceTransitions && wake.geofenceTransitions.length > 0) {
    const transitions = wake.geofenceTransitions
      .map(item => `${item.transition}:${item.object.type}/${item.object.id}`)
      .join(', ');
    parts.push(`geofence=[${transitions}]`);
  }
  const detail = parts.length > 0 ? `: ${parts.join(', ')}` : '';
  return `Foundry ontology changes (commits ${wake.commits.after}..${wake.commits.through})${detail}`;
}

/**
 * Builds deterministic MDN-Agents `POST /api/sessions/{session_id}/events` items for parsed Foundry wakes.
 */
export function buildMdnAgentsWakeEvents(
  sessionId: string,
  conversationId: string,
  entries: readonly ParsedChangeWakeEntry[],
): Array<{
  incomingEvent: MdnAgentsIncomingEvent;
  deterministicEventId: string;
  entry: ParsedChangeWakeEntry;
}> {
  return entries.map(entry => {
    const { wake, requestId } = entry;
    const idempotencyKey = deriveFoundryWakeIdempotencyKey({
      subscription: wake.subscription,
      commits: wake.commits,
      requestId,
    });
    const deterministicEventId = deriveMdnAgentsWakeEventId(sessionId, idempotencyKey);
    if (wake.event === 'ontology_changes') {
      const payload: MdnAgentsOntologyChangesPayload = {
        schema_version: FOUNDRY_CHANGE_WAKE_SCHEMA_VERSION,
        source_system: FOUNDRY_SOURCE_SYSTEM,
        event: 'ontology_changes',
        subscription: wake.subscription,
        request_id: requestId,
        conversation_id: conversationId,
        commits: { after: wake.commits.after, through: wake.commits.through },
        types: wake.types,
        links: wake.links,
        ...(wake.geofenceTransitions && wake.geofenceTransitions.length > 0
          ? { geofence_transitions: wake.geofenceTransitions }
          : {}),
        summary: summarizeWake(wake),
      };
      return {
        entry,
        deterministicEventId,
        incomingEvent: {
          type: FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
          idempotency_key: idempotencyKey,
          payload,
        },
      };
    }
    const payload: MdnAgentsMachineryReplannedPayload = {
      schema_version: FOUNDRY_CHANGE_WAKE_SCHEMA_VERSION,
      source_system: FOUNDRY_SOURCE_SYSTEM,
      event: 'machinery_replanned',
      subscription: wake.subscription,
      request_id: requestId,
      conversation_id: conversationId,
      commits: { after: wake.commits.after, through: wake.commits.through },
      object: wake.object,
      release: wake.release,
      summary: summarizeWake(wake),
    };
    return {
      entry,
      deterministicEventId,
      incomingEvent: {
        type: FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE,
        idempotency_key: idempotencyKey,
        payload,
      },
    };
  });
}

function parseRetryAfterMs(headerValue: string | null, nowMs: number): number | undefined {
  if (!headerValue) return undefined;
  const trimmed = headerValue.trim();
  if (!trimmed) return undefined;
  if (/^\d+$/.test(trimmed)) {
    const seconds = Number(trimmed);
    return Number.isFinite(seconds) ? Math.max(0, seconds * 1000) : undefined;
  }
  const parsedDate = Date.parse(trimmed);
  if (Number.isFinite(parsedDate)) {
    return Math.max(0, parsedDate - nowMs);
  }
  return undefined;
}

function isRetryableStatus(status: number): boolean {
  return status === 408 || status === 425 || status === 429 || (status >= 500 && status <= 599);
}

class ResponseBodyTooLargeError extends Error {
  constructor(readonly maxBytes: number) {
    super(`MDN-Agents response exceeded maximum allowed size (${maxBytes} bytes)`);
    this.name = 'ResponseBodyTooLargeError';
  }
}

async function readBoundedResponseText(
  response: Response,
  maxBytes: number,
  mode: 'strict' | 'truncate',
  signal: AbortSignal,
): Promise<string> {
  if (signal.aborted) {
    throw signal.reason ?? new DOMException('Aborted', 'AbortError');
  }
  if (mode === 'strict') {
    const contentLengthHeader = response.headers.get('content-length');
    if (contentLengthHeader && /^\d+$/.test(contentLengthHeader.trim())) {
      const declaredBytes = Number(contentLengthHeader.trim());
      if (Number.isFinite(declaredBytes) && declaredBytes > maxBytes) {
        void response.body?.cancel().catch(() => {});
        throw new ResponseBodyTooLargeError(maxBytes);
      }
    }
  }
  if (!response.body) {
    const text = await response.text();
    const byteLength = Buffer.byteLength(text, 'utf8');
    if (byteLength > maxBytes) {
      if (mode === 'strict') throw new ResponseBodyTooLargeError(maxBytes);
      return Buffer.from(text, 'utf8').subarray(0, maxBytes).toString('utf8');
    }
    return text;
  }
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let totalBytes = 0;
  let aborted = false;
  let rejectAbort!: (reason: unknown) => void;
  const abortPromise = new Promise<never>((_resolve, reject) => {
    rejectAbort = reject;
  });
  abortPromise.catch(() => {});
  const onAbort = () => {
    aborted = true;
    void reader.cancel(signal.reason).catch(() => {});
    rejectAbort(signal.reason ?? new DOMException('Aborted', 'AbortError'));
  };
  signal.addEventListener('abort', onAbort, { once: true });
  try {
    for (;;) {
      const readResult = await Promise.race([reader.read(), abortPromise]);
      if (readResult.done) break;
      const chunk = readResult.value;
      if (!chunk || chunk.byteLength === 0) continue;
      if (totalBytes + chunk.byteLength > maxBytes) {
        if (mode === 'strict') {
          void reader.cancel(new ResponseBodyTooLargeError(maxBytes)).catch(() => {});
          throw new ResponseBodyTooLargeError(maxBytes);
        }
        const remaining = maxBytes - totalBytes;
        if (remaining > 0) {
          chunks.push(chunk.subarray(0, remaining));
          totalBytes += remaining;
        }
        void reader.cancel().catch(() => {});
        break;
      }
      chunks.push(chunk);
      totalBytes += chunk.byteLength;
    }
    if (aborted || signal.aborted) {
      throw signal.reason ?? new DOMException('Aborted', 'AbortError');
    }
    return Buffer.concat(chunks, totalBytes).toString('utf8');
  } finally {
    signal.removeEventListener('abort', onAbort);
    try { reader.releaseLock(); } catch { /* Already released or cancelled. */ }
  }
}

interface BridgeHttpResponse {
  status: number;
  ok: boolean;
  headers: Headers;
  readBoundedText(maxBytes: number, mode: 'strict' | 'truncate', signal: AbortSignal): Promise<string>;
  discard(): void;
}

function readBoundedIncomingMessage(
  response: IncomingMessage,
  maxBytes: number,
  mode: 'strict' | 'truncate',
  signal: AbortSignal,
): Promise<string> {
  if (signal.aborted) {
    response.destroy();
    return Promise.reject(signal.reason ?? new DOMException('Aborted', 'AbortError'));
  }
  if (mode === 'strict') {
    const rawContentLength = response.headers['content-length'];
    const headerValue = Array.isArray(rawContentLength) ? rawContentLength[0] : rawContentLength;
    if (headerValue && /^\d+$/.test(headerValue.trim())) {
      const declaredBytes = Number(headerValue.trim());
      if (Number.isFinite(declaredBytes) && declaredBytes > maxBytes) {
        response.destroy();
        return Promise.reject(new ResponseBodyTooLargeError(maxBytes));
      }
    }
  }
  return new Promise<string>((resolve, reject) => {
    const chunks: Buffer[] = [];
    let totalBytes = 0;
    let settled = false;
    let ended = false;

    const cleanup = () => {
      signal.removeEventListener('abort', onAbort);
      response.removeListener('data', onData);
      response.removeListener('end', onEnd);
      response.removeListener('aborted', onAborted);
      response.removeListener('close', onClose);
      response.removeListener('error', onError);
    };
    const finishResolve = (text: string) => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve(text);
    };
    const finishReject = (err: unknown) => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(err);
    };
    const destroyQuietly = () => {
      response.on('error', () => {});
      response.destroy();
    };
    const onAbort = () => {
      finishReject(signal.reason ?? new DOMException('Aborted', 'AbortError'));
      destroyQuietly();
    };
    const onData = (chunk: Buffer | string) => {
      if (settled) return;
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      if (buf.length === 0) return;
      if (totalBytes + buf.length > maxBytes) {
        if (mode === 'strict') {
          finishReject(new ResponseBodyTooLargeError(maxBytes));
          destroyQuietly();
          return;
        }
        const remaining = maxBytes - totalBytes;
        if (remaining > 0) {
          chunks.push(buf.subarray(0, remaining));
          totalBytes += remaining;
        }
        const truncated = Buffer.concat(chunks, totalBytes).toString('utf8');
        finishResolve(truncated);
        destroyQuietly();
        return;
      }
      chunks.push(buf);
      totalBytes += buf.length;
    };
    const onEnd = () => {
      ended = true;
      if (signal.aborted) {
        finishReject(signal.reason ?? new DOMException('Aborted', 'AbortError'));
        return;
      }
      if (!response.complete) {
        finishReject(new Error('MDN-Agents response stream terminated before completion'));
        return;
      }
      finishResolve(Buffer.concat(chunks, totalBytes).toString('utf8'));
    };
    const onAborted = () => {
      if (signal.aborted) {
        finishReject(signal.reason ?? new DOMException('Aborted', 'AbortError'));
        return;
      }
      finishReject(new Error('MDN-Agents response stream aborted'));
    };
    const onClose = () => {
      if (!ended) {
        if (signal.aborted) {
          finishReject(signal.reason ?? new DOMException('Aborted', 'AbortError'));
        } else {
          finishReject(new Error('MDN-Agents response connection closed prematurely'));
        }
      }
    };
    const onError = (err: Error) => {
      if (signal.aborted) {
        finishReject(signal.reason ?? new DOMException('Aborted', 'AbortError'));
        return;
      }
      finishReject(err);
    };

    signal.addEventListener('abort', onAbort, { once: true });
    response.on('data', onData);
    response.once('end', onEnd);
    response.once('aborted', onAborted);
    response.once('close', onClose);
    response.once('error', onError);
    response.resume();
  });
}

function sendPinnedHttpRequest(
  endpoint: string,
  options: {
    headers: Headers;
    body: string;
    addresses: readonly { address: string; family: number }[];
    signal: AbortSignal;
  },
): Promise<BridgeHttpResponse> {
  if (options.signal.aborted) {
    return Promise.reject(options.signal.reason ?? new DOMException('Aborted', 'AbortError'));
  }
  const url = new URL(endpoint);
  const pinnedList: LookupAddress[] = options.addresses.map(item => ({ address: item.address, family: item.family }));
  const headerRecord: Record<string, string> = {};
  options.headers.forEach((value, key) => {
    headerRecord[key] = value;
  });
  const bodyBuffer = Buffer.from(options.body, 'utf8');
  headerRecord['content-length'] = String(bodyBuffer.byteLength);

  const lookupPinned = ((
    _hostname: string,
    lookupOptions: { all?: boolean; family?: number | string },
    callback: (err: NodeJS.ErrnoException | null, address: string | LookupAddress[], family?: number) => void,
  ) => {
    if (lookupOptions?.all) {
      callback(null, pinnedList);
      return;
    }
    const requestedFamily = lookupOptions?.family === 4 || lookupOptions?.family === 6 ? lookupOptions.family : undefined;
    const chosen = (requestedFamily ? pinnedList.find(item => item.family === requestedFamily) : undefined) ?? pinnedList[0]!;
    callback(null, chosen.address, chosen.family);
  }) as NonNullable<Parameters<typeof httpRequest>[1]>['lookup'];

  const doRequest = url.protocol === 'http:' ? httpRequest : httpsRequest;
  const singleFamily = pinnedList.every(item => item.family === pinnedList[0]!.family)
    ? pinnedList[0]!.family
    : undefined;

  return new Promise<BridgeHttpResponse>((resolve, reject) => {
    let headersReceived = false;
    const outgoing = doRequest(
      url,
      {
        method: 'POST',
        headers: headerRecord,
        signal: options.signal,
        agent: false,
        ...(singleFamily !== undefined ? { family: singleFamily } : {}),
        lookup: lookupPinned,
      },
      response => {
        headersReceived = true;
        // Pause immediately so no data/end events fire before the caller chooses strict vs truncate body read.
        response.pause();
        const resHeaders = new Headers();
        for (const [key, rawValue] of Object.entries(response.headers)) {
          if (rawValue === undefined) continue;
          if (Array.isArray(rawValue)) {
            for (const item of rawValue) resHeaders.append(key, item);
          } else {
            resHeaders.set(key, rawValue);
          }
        }
        const status = response.statusCode ?? 502;
        resolve({
          status,
          ok: status >= 200 && status < 300,
          headers: resHeaders,
          readBoundedText: (maxBytes, mode, signal) => readBoundedIncomingMessage(response, maxBytes, mode, signal),
          discard: () => {
            response.destroy();
          },
        });
      },
    );
    outgoing.on('error', error => {
      if (!headersReceived) {
        reject(options.signal.aborted ? (options.signal.reason ?? error) : error);
      }
      // After response headers arrive, body/abort errors are handled via the response stream listeners.
    });
    outgoing.end(bodyBuffer);
  });
}

function isRedirectFetchError(error: unknown): boolean {
  let current: unknown = error;
  for (let depth = 0; depth < 4 && current && typeof current === 'object'; depth++) {
    const message = 'message' in current && typeof (current as { message?: unknown }).message === 'string'
      ? (current as { message: string }).message.toLowerCase()
      : '';
    if (message.includes('redirect')) return true;
    current = 'cause' in current ? (current as { cause?: unknown }).cause : undefined;
  }
  return false;
}

function buildCidrBlockList(cidrs: readonly string[], label: string): BlockList {
  const list = new BlockList();
  for (const rawEntry of cidrs) {
    const entry = rawEntry.trim();
    const parts = entry.split('/');
    if (parts.length !== 2) {
      throw new Error(`Invalid ${label} CIDR entry: expected "<ip>/<prefix>"`);
    }
    const [rawAddress, rawPrefix] = parts;
    const address = rawAddress!.trim().replace(/^\[|\]$/g, '');
    const family = isIP(address);
    if (family === 0 || address.includes('%')) {
      throw new Error(`Invalid ${label} CIDR address`);
    }
    if (!/^\d+$/.test(rawPrefix!.trim())) {
      throw new Error(`Invalid ${label} CIDR prefix length`);
    }
    const prefix = Number(rawPrefix!.trim());
    const maxPrefix = family === 4 ? 32 : 128;
    if (!Number.isInteger(prefix) || prefix < 0 || prefix > maxPrefix) {
      throw new Error(`Invalid ${label} CIDR prefix length (expected 0..${maxPrefix})`);
    }
    list.addSubnet(address, prefix, family === 4 ? 'ipv4' : 'ipv6');
  }
  return list;
}

/**
 * Unconditionally blocked metadata, link-local, unspecified, and multicast ranges.
 * Never overridable by any installation-level `allowedPrivateCidrs` entry (including `0.0.0.0/0` or `::/0`).
 */
const HARD_BLOCKED_EGRESS_NETWORKS = buildCidrBlockList([
  '0.0.0.0/8',
  '169.254.0.0/16',
  '100.100.100.200/32',
  '192.0.0.192/32',
  '224.0.0.0/3',
  '::/128',
  'fe80::/10',
  'fd00:ec2::254/128',
  'ff00::/8',
  '64:ff9b::0.0.0.0/104',
  '64:ff9b::127.0.0.0/104',
  '64:ff9b::169.254.0.0/112',
  '64:ff9b::100.100.100.200/128',
  '64:ff9b::192.0.0.192/128',
], 'hard-blocked');

/** Standard private address space permitted for explicitly allowlisted private hosts when no explicit CIDR filter is set. */
const STANDARD_PRIVATE_NETWORKS = buildCidrBlockList([
  '10.0.0.0/8',
  '172.16.0.0/12',
  '192.168.0.0/16',
  '100.64.0.0/10',
  'fc00::/7',
], 'private');

interface ParsedHostRule {
  kind: 'exact' | 'suffix';
  value: string;
}

interface CompiledPrivateNetworkPolicy {
  readonly cidrList?: BlockList;
  readonly hasCidrs: boolean;
  readonly hostRules: readonly ParsedHostRule[];
  readonly hasHosts: boolean;
  readonly allowPrivateHttp: boolean;
}

const VALID_HOSTNAME_PATTERN = /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)*$/;

function compileHostRules(rawHosts: readonly string[] | undefined): ParsedHostRule[] {
  if (!rawHosts || rawHosts.length === 0) return [];
  const rules: ParsedHostRule[] = [];
  for (const rawEntry of rawHosts) {
    const trimmed = rawEntry.trim().toLowerCase().replace(/\.+$/, '');
    if (!trimmed) {
      throw new Error('Invalid allowedPrivateHosts entry: empty hostname');
    }
    if (trimmed.includes('://') || trimmed.includes('/') || trimmed.includes(':') || /\s/.test(trimmed)) {
      throw new Error('Invalid allowedPrivateHosts entry: must be a hostname or wildcard suffix');
    }
    if (trimmed.startsWith('*.') || trimmed.startsWith('.')) {
      const domain = trimmed.startsWith('*.') ? trimmed.slice(2) : trimmed.slice(1);
      if (!domain || domain.includes('*') || !VALID_HOSTNAME_PATTERN.test(domain)) {
        throw new Error('Invalid allowedPrivateHosts wildcard suffix');
      }
      rules.push({ kind: 'suffix', value: `.${domain}` });
      continue;
    }
    if (trimmed.includes('*') || isIP(trimmed) !== 0 || !VALID_HOSTNAME_PATTERN.test(trimmed)) {
      throw new Error('Invalid allowedPrivateHosts entry: expected exact hostname or "*.<domain>" suffix');
    }
    rules.push({ kind: 'exact', value: trimmed });
  }
  return rules;
}

function compilePrivateNetworkPolicy(options: {
  allowedPrivateCidrs?: readonly string[];
  allowedPrivateHosts?: readonly string[];
  allowPrivateHttp?: boolean;
}): CompiledPrivateNetworkPolicy {
  const cidrs = options.allowedPrivateCidrs?.map(item => item.trim()).filter(Boolean) ?? [];
  const hostRules = compileHostRules(options.allowedPrivateHosts);
  return {
    cidrList: cidrs.length > 0 ? buildCidrBlockList(cidrs, 'allowedPrivateCidrs') : undefined,
    hasCidrs: cidrs.length > 0,
    hostRules,
    hasHosts: hostRules.length > 0,
    allowPrivateHttp: options.allowPrivateHttp === true,
  };
}

function isHardBlockedMetadataHostname(hostname: string): boolean {
  return (
    hostname === 'metadata.google.internal'
    || hostname.endsWith('.metadata.google.internal')
    || hostname === 'metadata'
    || hostname === 'metadata.goog'
    || hostname.endsWith('.metadata.goog')
    || hostname === 'instance-data'
    || hostname === 'instance-data.ec2.internal'
  );
}

function isPrivateSpecialHostname(hostname: string): boolean {
  return hostname.endsWith('.local') || hostname.endsWith('.internal');
}

function matchesAllowedPrivateHost(hostname: string, policy: CompiledPrivateNetworkPolicy): boolean {
  if (isHardBlockedMetadataHostname(hostname)) return false;
  for (const rule of policy.hostRules) {
    if (rule.kind === 'exact' && hostname === rule.value) return true;
    if (rule.kind === 'suffix' && hostname.endsWith(rule.value) && hostname.length > rule.value.length) return true;
  }
  return false;
}

function isHardBlockedEgressIp(address: string, family: number): boolean {
  const actualFamily = isIP(address);
  if (actualFamily === 0 || actualFamily !== family || address.includes('%')) return true;
  const type = actualFamily === 4 ? 'ipv4' : 'ipv6';
  return HARD_BLOCKED_EGRESS_NETWORKS.check(address, type);
}

function isAuthorizedPrivateIp(
  address: string,
  family: number,
  policy: CompiledPrivateNetworkPolicy,
  hostAllowlisted: boolean,
): boolean {
  if (isHardBlockedEgressIp(address, family)) return false;
  // Non-loopback hostnames and private-network allowlists must never reach loopback or public internet interfaces.
  if (isLoopbackIpAddress(address, family)) return false;
  if (isAllowedPublicIpAddress(address, family)) return false;
  const type = family === 4 ? 'ipv4' : 'ipv6';
  // Positively restrict private authorization (including IPv4-mapped IPv6 like ::ffff:93.184.216.34)
  // to recognized private address space so broad CIDRs (0.0.0.0/0, ::/0) cannot authorize public endpoints.
  if (!STANDARD_PRIVATE_NETWORKS.check(address, type)) return false;
  if (policy.cidrList) {
    return policy.cidrList.check(address, type);
  }
  return hostAllowlisted;
}

function isLoopbackHostname(hostname: string): boolean {
  if (hostname === 'localhost' || hostname.endsWith('.localhost')) return true;
  const family = isIP(hostname);
  return family !== 0 && isLoopbackIpAddress(hostname, family);
}

function validateAndNormalizeBaseUrl(
  rawBaseUrl: string,
  policy: CompiledPrivateNetworkPolicy,
): {
  baseUrl: string;
  protocol: 'http:' | 'https:';
  hostname: string;
  isLoopback: boolean;
  hostAllowlisted: boolean;
} {
  let parsedUrl: URL;
  try {
    parsedUrl = new URL(rawBaseUrl);
  } catch {
    throw new Error('Invalid MDN-Agents baseUrl');
  }
  if (parsedUrl.protocol !== 'http:' && parsedUrl.protocol !== 'https:') {
    throw new Error(`MDN-Agents baseUrl must use http: or https: protocol (got ${parsedUrl.protocol})`);
  }
  if (parsedUrl.username || parsedUrl.password) {
    throw new Error('MDN-Agents baseUrl must not embed credentials');
  }
  if (parsedUrl.search || parsedUrl.hash) {
    throw new Error('MDN-Agents baseUrl must not contain query parameters or fragments');
  }
  const hostname = parsedUrl.hostname.replace(/^\[|\]$/g, '').toLowerCase().replace(/\.+$/, '');
  if (!hostname) {
    throw new Error('MDN-Agents baseUrl must include a hostname');
  }
  const isLoopback = isLoopbackHostname(hostname);
  const literalFamily = isIP(hostname);
  const hostAllowlisted = !isLoopback && literalFamily === 0 && matchesAllowedPrivateHost(hostname, policy);

  if (!isLoopback) {
    if (parsedUrl.protocol === 'http:' && !policy.allowPrivateHttp) {
      throw new Error('MDN-Agents baseUrl must use https: for non-loopback hosts');
    }
    if (isHardBlockedMetadataHostname(hostname)) {
      throw new Error('MDN-Agents baseUrl cannot target local or metadata hostnames');
    }
    if (literalFamily !== 0) {
      if (isHardBlockedEgressIp(hostname, literalFamily)) {
        throw new Error('MDN-Agents baseUrl cannot target restricted, private, or metadata IP addresses');
      }
      const allowedPublic = isAllowedPublicIpAddress(hostname, literalFamily);
      const allowedPrivate = !allowedPublic && isAuthorizedPrivateIp(hostname, literalFamily, policy, false);
      if (!allowedPublic && !allowedPrivate) {
        throw new Error('MDN-Agents baseUrl cannot target restricted, private, or metadata IP addresses');
      }
      if (parsedUrl.protocol === 'http:' && !(allowedPrivate && policy.allowPrivateHttp)) {
        throw new Error('MDN-Agents baseUrl must use https: for non-loopback hosts');
      }
    } else {
      if (isPrivateSpecialHostname(hostname) && !hostAllowlisted) {
        throw new Error('MDN-Agents baseUrl cannot target local or metadata hostnames');
      }
      const canUsePrivateHttp = policy.allowPrivateHttp && (hostAllowlisted || policy.hasCidrs);
      if (parsedUrl.protocol === 'http:' && !canUsePrivateHttp) {
        throw new Error('MDN-Agents baseUrl must use https: for non-loopback hosts');
      }
    }
  }
  const cleanPath = parsedUrl.pathname.replace(/\/+$/, '');
  return {
    baseUrl: `${parsedUrl.origin}${cleanPath}`,
    protocol: parsedUrl.protocol,
    hostname,
    isLoopback,
    hostAllowlisted,
  };
}

export interface TaskRunner {
  run(task: Task, signal: AbortSignal): Promise<unknown>;
}

const wakeSubjects = {
  MDNCompany: 'mdn-company-readonly-wake',
  PersonalLife: 'mdn-personal-readonly-wake',
} as const;
const bindingId = z.uuid().refine(id => id === id.toLowerCase());
// The gateway compares the owner as an HTTP header and measures printable conversation IDs in UTF-8.
const bindingName = z.string().min(1).max(128).refine(id => id.trim() === id);
const wakeBindingSchema = z.strictObject({
  ontology: z.enum(['MDNCompany', 'PersonalLife']),
  source_subject: z.string(),
  tenant_id: bindingId,
  owner: bindingName.regex(/^[\x20-\x7e]+$/),
  session_id: bindingId,
  subscriptions: z.array(z.strictObject({
    id: bindingId,
    conversation_id: bindingName.regex(/^[\p{L}\p{M}\p{N}\p{P}\p{S} ]+$/u)
      .refine(id => Buffer.byteLength(id, 'utf8') <= 256),
    after: z.string().regex(/^\d{1,64}$/),
  })).min(1),
});
type ReadonlyWakeBinding = z.output<typeof wakeBindingSchema>;
type WakeRoute = ReadonlyWakeBinding & { authToken: string };

function compileWakeRoutes(options: MdnAgentsSessionBridgeOptions): WakeRoute[] | undefined {
  if (!options.readonlyWake) return undefined;
  const { bindings, tokens } = options.readonlyWake;
  const parsed = z.array(wakeBindingSchema).min(1).max(2).safeParse(bindings);
  // Neither malformed JSON nor Zod errors may echo secrets from configuration.
  const invalid = new Error('Invalid read-only wake bindings, credentials or session map');
  const identityHeaders = ['authorization', 'x-mdn-agents-tenant-id', 'x-mdn-agents-subject'];
  if (!parsed.success || !options.sessionMap
      || Object.values(wakeSubjects).some(s => s === options.subject?.trim())
      || Object.keys(options.headers ?? {}).some(name => identityHeaders.includes(name.toLowerCase()))) throw invalid;
  const seenTokens = new Set([options.authToken?.trim()]);
  const sessions = new Set<string>();
  const subscriptions = new Set<string>();
  // Distinct conversations prevent the task inbox coalescing different subscriptions.
  const conversations = new Set<string>();
  const routes: WakeRoute[] = [];
  for (const binding of parsed.data) {
    const token = tokens[binding.ontology];
    if (binding.tenant_id !== options.tenantId?.trim().toLowerCase()
        || binding.source_subject !== wakeSubjects[binding.ontology]
        || !token || !/^[A-Za-z0-9_-]{43,256}$/.test(token) || seenTokens.has(token)
        || Buffer.from(token, 'base64url').toString('base64url') !== token
        || sessions.has(binding.session_id)) throw invalid;
    seenTokens.add(token);
    sessions.add(binding.session_id);
    for (const sub of binding.subscriptions) {
      const mapped = lookupOwnerScopedSessionMap(options.sessionMap, binding.owner, sub.conversation_id,
        options.sessionMapOwner, true);
      const conversation = JSON.stringify([binding.owner, sub.conversation_id]);
      if (mapped?.toLowerCase() !== binding.session_id || subscriptions.has(sub.id) || conversations.has(conversation)) {
        throw invalid;
      }
      subscriptions.add(sub.id);
      conversations.add(conversation);
    }
    routes.push({ ...binding, authToken: token });
  }
  if (Object.values(tokens).filter(t => t !== undefined).length !== routes.length) throw invalid;
  return routes;
}

/**
 * Default Foundry-side bridge delivering `ontology_changes` and `machinery_replanned` wake tasks
 * into the SAME MDN-Agents Session via `POST /api/sessions/{session_id}/events`.
 */
export class MdnAgentsSessionBridge implements TaskRunner {
  private readonly baseUrl: string;
  private readonly baseProtocol: 'http:' | 'https:';
  private readonly baseHostname: string;
  private readonly baseIsLoopback: boolean;
  private readonly baseHostAllowlisted: boolean;
  private readonly privateNetworkPolicy: CompiledPrivateNetworkPolicy;
  private readonly authToken?: string;
  private readonly tenantId?: string;
  private readonly subject?: string;
  private readonly wakeRoutes?: WakeRoute[];
  private readonly extraHeaders: Readonly<Record<string, string>>;
  private readonly sessionMap?: OwnerScopedSessionMap;
  private readonly sessionMapOwner?: string;
  private readonly resolveSessionIdCallback?: SessionIdResolver;
  private readonly allowDirectUuid: boolean;
  private readonly allowedDirectUuidOwners?: ReadonlySet<string>;
  private readonly db?: Database;
  private readonly requestTimeoutMs: number;
  private readonly maxAttemptsOverride?: number;
  private readonly maxCooperativeRefunds: number;
  private readonly initialRetryDelayMs: number;
  private readonly maxRetryDelayMs: number;
  private readonly fetchImpl: typeof fetch;
  private readonly hasCustomFetch: boolean;
  private readonly dnsLookup?: (hostname: string) => Promise<Array<{ address: string; family: number }>>;
  private readonly now: () => number;

  constructor(options: MdnAgentsSessionBridgeOptions) {
    const privateNetworkPolicy = compilePrivateNetworkPolicy({
      allowedPrivateCidrs: options.allowedPrivateCidrs,
      allowedPrivateHosts: options.allowedPrivateHosts,
      allowPrivateHttp: options.allowPrivateHttp,
    });
    const validated = validateAndNormalizeBaseUrl(options.baseUrl, privateNetworkPolicy);
    if (options.tenantId !== undefined && !normalizeUuid(options.tenantId)) {
      throw new Error('MDN-Agents tenantId must be a valid UUID');
    }
    this.privateNetworkPolicy = privateNetworkPolicy;
    this.baseUrl = validated.baseUrl;
    this.baseProtocol = validated.protocol;
    this.baseHostname = validated.hostname;
    this.baseIsLoopback = validated.isLoopback;
    this.baseHostAllowlisted = validated.hostAllowlisted;
    this.authToken = options.authToken?.trim() || undefined;
    this.tenantId = options.tenantId ? normalizeUuid(options.tenantId) : undefined;
    this.subject = options.subject?.trim() || undefined;
    this.wakeRoutes = compileWakeRoutes(options);
    this.extraHeaders = options.headers ? { ...options.headers } : {};
    this.sessionMap = options.sessionMap;
    this.sessionMapOwner = options.sessionMapOwner?.trim() || undefined;
    this.resolveSessionIdCallback = options.resolveSessionId;
    this.allowDirectUuid = options.allowDirectUuid ?? false;
    this.allowedDirectUuidOwners = options.allowedDirectUuidOwners !== undefined
      ? new Set(options.allowedDirectUuidOwners)
      : undefined;
    this.db = options.db;
    this.requestTimeoutMs = Math.max(100, options.requestTimeoutMs ?? 15_000);
    this.maxAttemptsOverride = options.maxAttempts !== undefined
      ? Math.max(1, Math.floor(options.maxAttempts))
      : undefined;
    this.maxCooperativeRefunds = options.maxCooperativeRefunds !== undefined
      ? Math.max(0, Math.floor(options.maxCooperativeRefunds))
      : DEFAULT_MAX_COOPERATIVE_REFUNDS;
    this.initialRetryDelayMs = Math.max(10, options.initialRetryDelayMs ?? 1_000);
    this.maxRetryDelayMs = Math.max(this.initialRetryDelayMs, options.maxRetryDelayMs ?? 30_000);
    this.hasCustomFetch = options.fetchImpl !== undefined;
    this.fetchImpl = options.fetchImpl ?? fetch;
    this.dnsLookup = options.dnsLookup;
    this.now = options.now ?? Date.now;
  }

  canHandle(task: Task): boolean {
    return isFoundryChangeWakeTask(task);
  }

  private async loadInboxEvents(task: Task, db?: Database): Promise<TaskInboxEventRow[] | undefined> {
    const activeDb = db ?? this.db;
    if (!activeDb || !task.conversation_id) return undefined;
    const { rows } = await activeDb.query<TaskInboxEventRow>(
      `SELECT position, request_id, message FROM ${activeDb.schema}.task_inbox_events
       WHERE task_id=$1 AND owner=$2 ORDER BY position ASC`,
      [task.id, task.owner],
    );
    return rows.length > 0 ? rows : undefined;
  }

  private async verifyAuthorizedSubscriptions(
    task: Task,
    entries: readonly ParsedChangeWakeEntry[],
    db?: Database,
  ): Promise<void> {
    const activeDb = db ?? this.db;
    if (!activeDb) {
      throw new PermanentDeliveryError(
        'Cannot verify Foundry change-subscription ownership without database access',
        { code: 'unauthorized_wake', conversationId: task.conversation_id ?? undefined },
      );
    }
    if (!task.conversation_id) {
      throw new PermanentDeliveryError(
        'Cannot verify Foundry change-subscription wake: missing conversationId',
        { code: 'unroutable_conversation' },
      );
    }
    const subscriptionIds = [...new Set(entries.map(entry => entry.wake.subscription))];
    const params: unknown[] = [subscriptionIds, task.owner, task.conversation_id];
    const ontologyClause = task.ontology ? ' AND ontology = $4' : '';
    if (task.ontology) params.push(task.ontology);
    // A payload cannot relabel a machinery watch as a change subscription or vice versa.
    const kindClause = this.wakeRoutes ? ` AND (footprint ? 'machinery') = $${params.length + 1}` : '';
    if (this.wakeRoutes) params.push(entries[0]!.wake.event === 'machinery_replanned');
    const { rows } = await activeDb.query<{ id: string }>(
      `SELECT id::text AS id FROM ${activeDb.schema}.change_subscriptions
       WHERE id = ANY($1::uuid[]) AND owner = $2 AND conversation_id = $3 AND cancelled_at IS NULL${ontologyClause}${kindClause}`,
      params,
    );
    const validIds = new Set(rows.map(row => row.id.toLowerCase()));
    for (const subId of subscriptionIds) {
      if (!validIds.has(subId.toLowerCase())) {
        throw new PermanentDeliveryError(
          'Foundry change-subscription wake is not authorized for an active subscription',
          { code: 'unauthorized_wake', conversationId: task.conversation_id },
        );
      }
    }
  }

  private selectWakeRoute(task: Task, entries: readonly ParsedChangeWakeEntry[], sessionId: string): WakeRoute | undefined {
    if (!this.wakeRoutes) return undefined;
    const unauthorized = new PermanentDeliveryError('Wake does not match a single authorized delivery route', {
      code: 'unauthorized_wake', conversationId: task.conversation_id ?? undefined,
    });
    const first = entries[0]!.wake;
    if (first.event === 'machinery_replanned') {
      if (entries.some(({ wake }) => wake.event !== 'machinery_replanned')) throw unauthorized;
      const subscriptionIds = new Set(entries.map(({ wake }) => wake.subscription));
      for (const route of this.wakeRoutes) {
        if (route.session_id === sessionId || route.subscriptions.some(sub =>
          subscriptionIds.has(sub.id) || (route.owner === task.owner && sub.conversation_id === task.conversation_id),
        )) throw unauthorized;
      }
      return undefined;
    }
    const route = this.wakeRoutes.find(r => r.ontology === task.ontology && r.owner === task.owner && r.session_id === sessionId);
    const sub = route?.subscriptions.find(s => s.id === first.subscription && s.conversation_id === task.conversation_id);
    if (!route || !sub) throw unauthorized;
    for (const { wake } of entries) {
      const { after, through } = wake.commits;
      if (wake.event !== 'ontology_changes' || wake.subscription !== sub.id
          || after.length > 64 || through.length > 64 || BigInt(after) < BigInt(sub.after) || BigInt(through) <= BigInt(after)
          || !(wake.types.length || wake.links.length || wake.geofenceTransitions?.length)) throw unauthorized;
    }
    return route;
  }

  private async syncTaskMaxAttempts(task: Task, db?: Database): Promise<void> {
    if (this.maxAttemptsOverride === undefined || !task.token) return;
    const activeDb = db ?? this.db;
    if (!activeDb) return;
    if (task.max_attempts === this.maxAttemptsOverride) return;
    await activeDb.query(
      `UPDATE ${activeDb.schema}.tasks SET max_attempts = $2 WHERE id = $1 AND token = $3 AND state = 'working'`,
      [task.id, this.maxAttemptsOverride, task.token],
    );
  }

  private async resolveAndVerifyEgressHost(
    task: Task,
    sessionId: string,
    conversationId: string,
  ): Promise<Array<{ address: string; family: number }> | undefined> {
    const literalFamily = isIP(this.baseHostname);
    if (literalFamily !== 0) {
      return [{ address: this.baseHostname, family: literalFamily }];
    }
    if (this.hasCustomFetch && !this.dnsLookup) return undefined;
    const lookupFn = this.dnsLookup ?? ((host: string) => lookup(host, { all: true }));
    let addresses: Array<{ address: string; family: number }>;
    try {
      addresses = await lookupFn(this.baseHostname);
    } catch (error) {
      const detail = error instanceof Error ? sanitizeDetail(error.message, 120) : 'DNS lookup failed';
      this.throwTransientOrExhausted(
        task,
        sessionId,
        `MDN-Agents egress host lookup failed: ${detail}`,
        { code: 'network_error', cause: error },
      );
    }
    if (!addresses.length) {
      throw new PermanentDeliveryError(
        'MDN-Agents egress host could not be resolved to an allowed address',
        { code: 'egress_denied', sessionId, conversationId },
      );
    }
    for (const { address, family } of addresses) {
      const actualFamily = isIP(address);
      if (actualFamily === 0 || actualFamily !== family || address.includes('%')) {
        throw new PermanentDeliveryError(
          'MDN-Agents egress host resolved to an invalid IP address',
          { code: 'egress_denied', sessionId, conversationId },
        );
      }
      if (this.baseIsLoopback) {
        if (!isLoopbackIpAddress(address, family)) {
          throw new PermanentDeliveryError(
            this.baseProtocol === 'http:'
              ? 'Plain HTTP MDN-Agents egress is restricted to loopback addresses'
              : 'Loopback MDN-Agents hostname must resolve only to loopback addresses',
            { code: 'egress_denied', sessionId, conversationId },
          );
        }
        continue;
      }
      if (isHardBlockedEgressIp(address, family)) {
        throw new PermanentDeliveryError(
          'MDN-Agents egress host resolved to a restricted, private, loopback, or metadata IP address',
          { code: 'egress_denied', sessionId, conversationId },
        );
      }
      const allowedPrivate = isAuthorizedPrivateIp(address, family, this.privateNetworkPolicy, this.baseHostAllowlisted);
      if (this.baseProtocol === 'http:') {
        if (!(this.privateNetworkPolicy.allowPrivateHttp && allowedPrivate)) {
          throw new PermanentDeliveryError(
            'Plain HTTP MDN-Agents egress is restricted to loopback or explicitly allowlisted private addresses',
            { code: 'egress_denied', sessionId, conversationId },
          );
        }
        continue;
      }
      if (!isAllowedPublicIpAddress(address, family) && !allowedPrivate) {
        throw new PermanentDeliveryError(
          'MDN-Agents egress host resolved to a restricted, private, loopback, or metadata IP address',
          { code: 'egress_denied', sessionId, conversationId },
        );
      }
    }
    return addresses;
  }

  private retryDelayMs(attempt: number, retryAfterHeader: string | null): number {
    const parsedRetryAfter = parseRetryAfterMs(retryAfterHeader, this.now());
    if (parsedRetryAfter !== undefined) {
      return Math.min(this.maxRetryDelayMs, Math.max(10, parsedRetryAfter));
    }
    const exponential = this.initialRetryDelayMs * (2 ** Math.max(0, attempt - 1));
    return Math.min(this.maxRetryDelayMs, exponential);
  }

  private throwTransientOrExhausted(
    task: Task,
    sessionId: string,
    message: string,
    details: { code: RetryableDeliveryErrorCode; status?: number; retryAfterHeader?: string | null; cause?: unknown },
  ): never {
    const attempt = Math.max(1, Number(task.attempts ?? 1) || 1);
    const maxAttempts = this.maxAttemptsOverride ?? Math.max(1, Number(task.max_attempts ?? 3) || 3);
    if (attempt < maxAttempts) {
      const delayMs = this.retryDelayMs(attempt, details.retryAfterHeader ?? null);
      const until = new Date(this.now() + delayMs).toISOString();
      throw new RetryableDeliveryError(message, until, {
        code: details.code,
        status: details.status,
        attempt,
        maxAttempts,
        cause: details.cause,
      });
    }
    throw new PermanentDeliveryError(
      `MDN-Agents session ${sessionId} wake delivery exhausted ${attempt}/${maxAttempts} attempts: ${message}`,
      {
        code: 'retry_exhausted',
        status: details.status,
        sessionId,
        conversationId: task.conversation_id ?? undefined,
        cause: details.cause,
      },
    );
  }

  private throwWorkerAbort(task: Task, sessionId: string | undefined, message: string, cause?: unknown): never {
    const cooperativeRefunds = Math.max(0, Number(task.cooperative_refunds ?? 0) || 0);
    if (cooperativeRefunds >= this.maxCooperativeRefunds) {
      this.throwTransientOrExhausted(
        task,
        sessionId ?? task.conversation_id ?? 'unknown',
        `${message} (cooperative refund limit ${this.maxCooperativeRefunds} reached)`,
        { code: 'network_error', cause },
      );
    }
    const delayMs = Math.min(this.maxRetryDelayMs, 50 * (2 ** cooperativeRefunds));
    throw new RetryableDeliveryError(
      message,
      new Date(this.now() + delayMs).toISOString(),
      {
        code: 'network_error',
        attempt: Math.max(1, Number(task.attempts ?? 1) || 1),
        maxAttempts: this.maxAttemptsOverride ?? Math.max(1, Number(task.max_attempts ?? 3) || 3),
        refundAttempt: true,
        maxCooperativeRefunds: this.maxCooperativeRefunds,
        cause,
      },
    );
  }

  async deliverTask(
    task: Task,
    signal: AbortSignal,
    options?: { db?: Database },
  ): Promise<ChangeWakeDeliveryReceipt> {
    if (signal.aborted) {
      this.throwWorkerAbort(
        task,
        undefined,
        'Foundry change-subscription wake interrupted by worker abort before delivery',
        signal.reason,
      );
    }
    if (task.task_kind !== 'foundry_change_wake' || isNonWakeTask(task)) {
      throw new PermanentDeliveryError('Task is not an authenticated Foundry change-subscription wake', {
        code: 'unauthorized_wake',
        conversationId: task.conversation_id ?? undefined,
      });
    }
    const inboxEvents = await this.loadInboxEvents(task, options?.db);
    const parsed = parseFoundryChangeWakeTask(task, inboxEvents);
    if (!parsed) {
      throw new PermanentDeliveryError('Task is not an authenticated Foundry change-subscription wake', {
        code: 'unauthorized_wake',
        conversationId: task.conversation_id ?? undefined,
      });
    }
    await this.verifyAuthorizedSubscriptions(task, parsed, options?.db);
    await this.syncTaskMaxAttempts(task, options?.db);
    const conversationId = task.conversation_id!;
    const sessionId = await resolveMdnAgentsSessionId(conversationId, {
      sessionMap: this.sessionMap,
      sessionMapOwner: this.sessionMapOwner,
      resolveSessionId: this.resolveSessionIdCallback,
      allowDirectUuid: this.allowDirectUuid,
      allowedDirectUuidOwners: this.allowedDirectUuidOwners,
      owner: task.owner,
      taskId: task.id,
    });
    const route = this.selectWakeRoute(task, parsed, sessionId);
    const verifiedAddresses = await this.resolveAndVerifyEgressHost(task, sessionId, conversationId);
    const built = buildMdnAgentsWakeEvents(sessionId, conversationId, parsed);
    const body: MdnAgentsSendSessionEventsRequest = {
      events: built.map(item => item.incomingEvent),
    };
    // Static headers belong to the legacy route only.
    const headers = new Headers();
    if (!route) {
      for (const [key, value] of Object.entries(this.extraHeaders)) headers.set(key, value);
    }
    headers.set('content-type', 'application/json');
    headers.set('accept', 'application/json');
    headers.set('x-foundry-task-id', task.id);
    headers.set('x-foundry-owner', task.owner);
    const token = route?.authToken ?? this.authToken;
    const subject = route?.source_subject ?? this.subject;
    if (token) {
      headers.set('authorization', `Bearer ${token}`);
    }
    if (this.tenantId) {
      headers.set('x-mdn-agents-tenant-id', this.tenantId);
    }
    if (subject) {
      headers.set('x-mdn-agents-subject', subject);
    }
    if (built.length === 1) {
      headers.set('idempotency-key', built[0]!.incomingEvent.idempotency_key);
    } else {
      headers.delete('idempotency-key');
    }

    const endpoint = `${this.baseUrl}/api/sessions/${sessionId}/events`;
    const serializedBody = JSON.stringify(body);
    const timeoutController = new AbortController();
    const timeoutTimer = setTimeout(() => timeoutController.abort(), this.requestTimeoutMs);
    timeoutTimer.unref?.();
    const requestSignal = AbortSignal.any([signal, timeoutController.signal]);

    try {
      let response: BridgeHttpResponse;
      try {
        if (this.hasCustomFetch) {
          const fetchResponse = await this.fetchImpl(endpoint, {
            method: 'POST',
            headers,
            body: serializedBody,
            redirect: 'error',
            signal: requestSignal,
          });
          response = {
            status: fetchResponse.status,
            ok: fetchResponse.ok,
            headers: fetchResponse.headers,
            readBoundedText: (maxBytes, mode, readSignal) =>
              readBoundedResponseText(fetchResponse, maxBytes, mode, readSignal),
            discard: () => {
              void fetchResponse.body?.cancel().catch(() => {});
            },
          };
        } else {
          response = await sendPinnedHttpRequest(endpoint, {
            headers,
            body: serializedBody,
            addresses: verifiedAddresses!,
            signal: requestSignal,
          });
        }
      } catch (error) {
        if (signal.aborted) {
          this.throwWorkerAbort(
            task,
            sessionId,
            `MDN-Agents session ${sessionId} wake interrupted by worker abort`,
            error,
          );
        }
        if (timeoutController.signal.aborted) {
          this.throwTransientOrExhausted(
            task,
            sessionId,
            `MDN-Agents session ${sessionId} wake timed out after ${this.requestTimeoutMs}ms`,
            { code: 'timeout', cause: error },
          );
        }
        if (isRedirectFetchError(error)) {
          throw new PermanentDeliveryError(
            `MDN-Agents session ${sessionId} wake rejected unexpected HTTP redirect`,
            {
              code: 'invalid_response',
              sessionId,
              conversationId,
              cause: error,
            },
          );
        }
        const detail = error instanceof Error ? sanitizeDetail(error.message, 160) : 'network failure';
        this.throwTransientOrExhausted(
          task,
          sessionId,
          `MDN-Agents session ${sessionId} wake transport error: ${detail}`,
          { code: 'network_error', cause: error },
        );
      }

      if (response.status >= 300 && response.status < 400) {
        response.discard();
        throw new PermanentDeliveryError(
          `MDN-Agents session ${sessionId} returned unexpected HTTP redirect (HTTP ${response.status})`,
          {
            code: 'invalid_response',
            status: response.status,
            sessionId,
            conversationId,
          },
        );
      }

      if (response.ok) {
        let rawText: string;
        try {
          rawText = await response.readBoundedText(MAX_SUCCESS_RESPONSE_BYTES, 'strict', requestSignal);
        } catch (error) {
          if (signal.aborted) {
            this.throwWorkerAbort(
              task,
              sessionId,
              `MDN-Agents session ${sessionId} wake interrupted by worker abort while reading response body`,
              error,
            );
          }
          if (timeoutController.signal.aborted) {
            this.throwTransientOrExhausted(
              task,
              sessionId,
              `MDN-Agents session ${sessionId} wake timed out after ${this.requestTimeoutMs}ms while reading response body`,
              { code: 'timeout', cause: error },
            );
          }
          if (error instanceof ResponseBodyTooLargeError) {
            throw new PermanentDeliveryError(
              `MDN-Agents session ${sessionId} returned oversized response body on HTTP ${response.status}`,
              {
                code: 'invalid_response',
                status: response.status,
                sessionId,
                conversationId,
                cause: error,
              },
            );
          }
          const detail = error instanceof Error ? sanitizeDetail(error.message, 160) : 'stream read failure';
          this.throwTransientOrExhausted(
            task,
            sessionId,
            `MDN-Agents session ${sessionId} wake response stream interrupted: ${detail}`,
            { code: 'network_error', cause: error },
          );
        }

        let rawJson: unknown;
        try {
          rawJson = JSON.parse(rawText);
        } catch (error) {
          throw new PermanentDeliveryError(
            `MDN-Agents session ${sessionId} returned invalid JSON on HTTP ${response.status}`,
            {
              code: 'invalid_response',
              status: response.status,
              sessionId,
              conversationId,
              cause: error,
            },
          );
        }
        const parsedResponse = sessionEventsResponseSchema.safeParse(rawJson);
        if (!parsedResponse.success || parsedResponse.data.length !== built.length) {
          throw new PermanentDeliveryError(
            `MDN-Agents session ${sessionId} returned unexpected session events response (expected ${built.length} event(s))`,
            {
              code: 'invalid_response',
              status: response.status,
              sessionId,
              conversationId,
            },
          );
        }
        const deliveries: ChangeWakeDeliveryItem[] = built.map((item, idx) => {
          const remote = parsedResponse.data[idx]!;
          const remoteSessionId = remote.session_id.toLowerCase();
          if (remoteSessionId !== sessionId) {
            throw new PermanentDeliveryError(
              `MDN-Agents response session_id mismatch: expected ${sessionId}, got ${remoteSessionId}`,
              {
                code: 'session_mismatch',
                status: response.status,
                sessionId,
                conversationId,
              },
            );
          }
          if (remote.event_type !== item.incomingEvent.type) {
            throw new PermanentDeliveryError(
              `MDN-Agents response event_type mismatch: expected ${item.incomingEvent.type}, got ${remote.event_type}`,
              {
                code: 'invalid_response',
                status: response.status,
                sessionId,
                conversationId,
              },
            );
          }
          const remoteEventId = remote.id.toLowerCase();
          if (remoteEventId !== item.deterministicEventId) {
            throw new PermanentDeliveryError(
              `MDN-Agents response event id mismatch: expected ${item.deterministicEventId}, got ${remoteEventId}`,
              {
                code: 'invalid_response',
                status: response.status,
                sessionId,
                conversationId,
              },
            );
          }
          return {
            event: item.entry.wake.event,
            eventType: item.incomingEvent.type,
            subscription: item.entry.wake.subscription,
            requestId: item.entry.requestId,
            commits: item.entry.wake.commits,
            idempotencyKey: item.incomingEvent.idempotency_key,
            deterministicEventId: item.deterministicEventId,
            remoteEventId,
            remoteEventSeq: remote.seq,
          };
        });
        return {
          delivered: true,
          sessionId,
          conversationId,
          deliveries,
        };
      }

      // Drain bounded error body under the same timeout/abort lifecycle without echoing raw upstream bodies.
      try {
        await response.readBoundedText(MAX_ERROR_RESPONSE_BYTES, 'truncate', requestSignal);
      } catch (error) {
        if (signal.aborted) {
          this.throwWorkerAbort(
            task,
            sessionId,
            `MDN-Agents session ${sessionId} wake interrupted by worker abort while reading error response`,
            error,
          );
        }
        // For non-ok responses where error body timed out or reset, proceed with HTTP status classification.
      }

      if (isRetryableStatus(response.status)) {
        this.throwTransientOrExhausted(
          task,
          sessionId,
          `MDN-Agents session ${sessionId} wake failed with HTTP ${response.status}`,
          {
            code: response.status === 429 ? 'rate_limited' : 'upstream_unavailable',
            status: response.status,
            retryAfterHeader: response.headers.get('retry-after'),
          },
        );
      }

      if (response.status === 404) {
        throw new PermanentDeliveryError(
          `MDN-Agents session ${sessionId} not found (HTTP 404)`,
          { code: 'session_not_found', status: 404, sessionId, conversationId },
        );
      }
      if (response.status === 401 || response.status === 403) {
        throw new PermanentDeliveryError(
          `MDN-Agents denied wake for session ${sessionId} (HTTP ${response.status})`,
          { code: 'auth_denied', status: response.status, sessionId, conversationId },
        );
      }
      if (response.status === 409) {
        throw new PermanentDeliveryError(
          `MDN-Agents session ${sessionId} rejected wake due to session state conflict (HTTP 409)`,
          { code: 'session_conflict', status: 409, sessionId, conversationId },
        );
      }
      throw new PermanentDeliveryError(
        `MDN-Agents session ${sessionId} rejected wake with HTTP ${response.status}`,
        { code: 'client_error', status: response.status, sessionId, conversationId },
      );
    } finally {
      clearTimeout(timeoutTimer);
    }
  }

  /** Implements Foundry `Worker`'s `agent.run(task, signal)` contract for change-subscription wake tasks. */
  run(task: Task, signal: AbortSignal): Promise<ChangeWakeDeliveryReceipt> {
    return this.deliverTask(task, signal);
  }

  /**
   * Wraps an existing Foundry task runner (such as `OntologyAgent`) so change-subscription wake tasks
   * are delivered directly to MDN-Agents without invoking LLM egress, while all other tasks delegate
   * unchanged to `fallback`.
   */
  wrapAgent(fallback: TaskRunner): TaskRunner {
    return {
      run: async (task, signal) => {
        if (this.canHandle(task)) {
          return this.deliverTask(task, signal);
        }
        return fallback.run(task, signal);
      },
    };
  }

  /**
   * Adapts this bridge into a Foundry `AgentDriver` so installations can wire it via `Installation.driver()`
   * or `new OntologyAgent(..., driver)` while optionally delegating non-wake model tasks to `fallback`.
   */
  asAgentDriver(fallback?: AgentDriver): AgentDriver {
    return createMdnAgentsSessionBridgeDriver(this, fallback);
  }
}

export function createMdnAgentsSessionBridgeDriver(
  bridge: MdnAgentsSessionBridge,
  fallback?: AgentDriver,
): AgentDriver {
  return {
    model: fallback?.model ?? 'mdn-agents-session-bridge',
    provider: fallback?.provider,
    async handleTask(task, signal, context) {
      if (!bridge.canHandle(task)) {
        return { handled: false };
      }
      const result = await bridge.deliverTask(task, signal, { db: context.db });
      return { handled: true, result };
    },
    async run(prompt, tools, signal) {
      if (fallback) {
        return fallback.run(prompt, tools, signal);
      }
      throw new Error('This MdnAgentsSessionBridge driver handles change-subscription wakes only; configure a fallback AgentDriver for model tasks');
    },
  };
}

const sessionMapSchema = z.record(
  z.string().min(1).max(256),
  z.union([z.uuid(), z.record(z.string().min(1).max(128), z.uuid())]),
);

function parseBooleanEnv(value: string | undefined, defaultValue: boolean): boolean {
  if (value === undefined) return defaultValue;
  const normalized = value.trim().toLowerCase();
  if (['1', 'true', 'yes'].includes(normalized)) return true;
  if (['0', 'false', 'no'].includes(normalized)) return false;
  throw new Error(`Invalid boolean environment value: ${value}`);
}

function parseOptionalPositiveIntEnv(value: string | undefined, name: string): number | undefined {
  if (value === undefined || value.trim() === '') return undefined;
  const parsed = Number(value);
  if (!Number.isInteger(parsed) || parsed <= 0) {
    throw new Error(`${name} must be a positive integer`);
  }
  return parsed;
}

function parseOptionalNonNegativeIntEnv(value: string | undefined, name: string): number | undefined {
  if (value === undefined || value.trim() === '') return undefined;
  const parsed = Number(value);
  if (!Number.isInteger(parsed) || parsed < 0) {
    throw new Error(`${name} must be a non-negative integer`);
  }
  return parsed;
}

function parseOptionalCommaListEnv(value: string | undefined): string[] | undefined {
  if (value === undefined || value.trim() === '') return undefined;
  const items = value.split(',').map(item => item.trim()).filter(Boolean);
  return items.length > 0 ? items : undefined;
}

function readBridgeEnv(
  suffix: string,
  env: Record<string, string | undefined>,
  fallbackSuffix?: string,
): string | undefined {
  const prefixes = ['FOUNDRY_', 'MDN_FOUNDRY_', 'EIGOS_'] as const;
  for (const prefix of prefixes) {
    const primary = env[`${prefix}${suffix}`];
    if (primary !== undefined) return primary;
    if (fallbackSuffix) {
      const secondary = env[`${prefix}${fallbackSuffix}`];
      if (secondary !== undefined) return secondary;
    }
  }
  return undefined;
}

/**
 * Returns the configured maximum wake delivery attempts from `FOUNDRY_AGENTS_MAX_ATTEMPTS`
 * (or vendor fallback env vars), if set.
 */
export function configuredMdnAgentsMaxAttempts(
  env: Record<string, string | undefined> = process.env,
): number | undefined {
  return parseOptionalPositiveIntEnv(readBridgeEnv('AGENTS_MAX_ATTEMPTS', env), 'FOUNDRY_AGENTS_MAX_ATTEMPTS');
}

/**
 * Constructs an `MdnAgentsSessionBridge` from environment variables when `FOUNDRY_AGENTS_API_URL`
 * (or `MDN_FOUNDRY_AGENTS_API_URL` / `EIGOS_AGENTS_API_URL`) is configured; returns `undefined` otherwise.
 */
export function configuredMdnAgentsSessionBridge(
  env: Record<string, string | undefined> = process.env,
  db?: Database,
): MdnAgentsSessionBridge | undefined {
  const baseUrl = readBridgeEnv('AGENTS_API_URL', env)?.trim();
  // Supply only the local worker's bindings as JSON. Tokens are injected separately,
  // never embedded in session maps or subscription records.
  const rawBindings = readBridgeEnv('AGENTS_READONLY_WAKE_BINDINGS', env);
  const tokens = {
    MDNCompany: readBridgeEnv('AGENTS_COMPANY_READONLY_WAKE_TOKEN', env),
    PersonalLife: readBridgeEnv('AGENTS_PERSONAL_READONLY_WAKE_TOKEN', env),
  };
  let readonlyWake: MdnAgentsSessionBridgeOptions['readonlyWake'];
  if (rawBindings !== undefined || Object.values(tokens).some(t => t !== undefined)) {
    if (!baseUrl || !rawBindings) throw new Error('Missing read-only wake URL or bindings');
    try {
      readonlyWake = { bindings: JSON.parse(rawBindings), tokens };
    } catch {
      throw new Error('Invalid read-only wake bindings JSON');
    }
  }
  if (!baseUrl) return undefined;
  const rawMap = readBridgeEnv('AGENTS_SESSION_MAP', env)?.trim();
  const sessionMap = rawMap ? sessionMapSchema.parse(JSON.parse(rawMap)) : undefined;
  return new MdnAgentsSessionBridge({
    baseUrl,
    readonlyWake,
    authToken: readBridgeEnv('AGENTS_API_TOKEN', env),
    tenantId: readBridgeEnv('AGENTS_TENANT_ID', env),
    subject: readBridgeEnv('AGENTS_SUBJECT', env),
    sessionMap,
    sessionMapOwner: readBridgeEnv('AGENTS_SESSION_MAP_OWNER', env),
    allowDirectUuid: parseBooleanEnv(readBridgeEnv('AGENTS_ALLOW_DIRECT_UUID', env), false),
    allowedDirectUuidOwners: parseOptionalCommaListEnv(readBridgeEnv('AGENTS_DIRECT_UUID_OWNERS', env)),
    allowedPrivateCidrs: parseOptionalCommaListEnv(
      readBridgeEnv('AGENTS_ALLOWED_CIDRS', env, 'AGENTS_BRIDGE_ALLOWED_CIDRS'),
    ),
    allowedPrivateHosts: parseOptionalCommaListEnv(
      readBridgeEnv('AGENTS_ALLOWED_HOSTS', env, 'AGENTS_BRIDGE_ALLOWED_HOSTS'),
    ),
    allowPrivateHttp: parseBooleanEnv(
      readBridgeEnv('AGENTS_ALLOW_PRIVATE_HTTP', env, 'AGENTS_BRIDGE_ALLOW_PRIVATE_HTTP'),
      false,
    ),
    requestTimeoutMs: parseOptionalPositiveIntEnv(readBridgeEnv('AGENTS_TIMEOUT_MS', env), 'FOUNDRY_AGENTS_TIMEOUT_MS'),
    maxAttempts: configuredMdnAgentsMaxAttempts(env),
    maxCooperativeRefunds: parseOptionalNonNegativeIntEnv(
      readBridgeEnv('AGENTS_MAX_COOPERATIVE_REFUNDS', env),
      'FOUNDRY_AGENTS_MAX_COOPERATIVE_REFUNDS',
    ),
    initialRetryDelayMs: parseOptionalPositiveIntEnv(readBridgeEnv('AGENTS_RETRY_DELAY_MS', env), 'FOUNDRY_AGENTS_RETRY_DELAY_MS'),
    maxRetryDelayMs: parseOptionalPositiveIntEnv(readBridgeEnv('AGENTS_MAX_RETRY_DELAY_MS', env), 'FOUNDRY_AGENTS_MAX_RETRY_DELAY_MS'),
    db,
  });
}
