import { createHash } from 'node:crypto';
import { z } from 'zod';
import { objectRefSchema, type ObjectRef } from '../ontology/schema.js';
import type { AgentDriver } from './agent.js';
import type { ChangeWake, GeofenceTransition } from './change-subscriptions.js';
import type { Database } from './database.js';
import type { Task } from './tasks.js';

/**
 * Cross-repo delivery contract: MDN Foundry change subscriptions -> SAME MDN-Agents Session.
 *
 * 1. Session routing:
 *    - Foundry `conversationId` resolves to an existing MDN-Agents `session_id` UUID via:
 *      (a) explicit `resolveSessionId` callback or `sessionMap` (`FOUNDRY_AGENTS_SESSION_MAP`), or
 *      (b) `mdn-agents:session:<uuid>` prefix, or
 *      (c) direct RFC-4122 UUID when `allowDirectUuid` is true (default).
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

const UUID_REGEX = /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/;
const NON_NEGATIVE_INT_STRING = /^\d+$/;
const CONTROL_CHAR_REGEX = /[\u0000-\u001f\u007f]/u;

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

  constructor(
    message: string,
    until: string,
    details: {
      code: RetryableDeliveryErrorCode;
      status?: number;
      attempt: number;
      maxAttempts: number;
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

export interface MdnAgentsSessionBridgeOptions {
  /** Base URL of MDN-Agents API (e.g. `http://127.0.0.1:8080`). */
  baseUrl: string;
  /** Optional bearer token for `Authorization: Bearer <token>`. */
  authToken?: string;
  /** Optional tenant UUID for `x-mdn-agents-tenant-id`. */
  tenantId?: string;
  /** Optional subject for trusted identity ingress `x-mdn-agents-subject`. */
  subject?: string;
  /** Optional extra static headers (never overrides `Content-Type` or `Idempotency-Key`). */
  headers?: Readonly<Record<string, string>>;
  /** Optional explicit mapping from Foundry `conversationId` -> MDN-Agents `session_id` UUID. */
  sessionMap?: ReadonlyMap<string, string> | Readonly<Record<string, string>>;
  /** Optional dynamic resolver from Foundry `conversationId` -> MDN-Agents `session_id` UUID. */
  resolveSessionId?: SessionIdResolver;
  /** Allow direct UUID and `mdn-agents:session:<uuid>` routing when not found in `sessionMap` (default: true). */
  allowDirectUuid?: boolean;
  /** Optional Foundry `Database` handle used to look up per-event `request_id` rows in `task_inbox_events` for coalesced batches. */
  db?: Database;
  /** Per-request HTTP timeout in milliseconds (default: 15000). */
  requestTimeoutMs?: number;
  /** Maximum delivery attempts before dead-lettering a transient failure (defaults to `task.max_attempts ?? 3`). */
  maxAttempts?: number;
  /** Initial exponential backoff delay in milliseconds after a transient failure (default: 1000). */
  initialRetryDelayMs?: number;
  /** Maximum backoff / Retry-After delay in milliseconds (default: 30000). */
  maxRetryDelayMs?: number;
  /** Optional custom `fetch` implementation for testing or custom transports. */
  fetchImpl?: typeof fetch;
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

/**
 * Resolves a Foundry `conversationId` to an existing MDN-Agents `session_id` UUID.
 * Fails permanently rather than ever creating a stray session or workflow.
 */
export async function resolveMdnAgentsSessionId(
  conversationId: string | null | undefined,
  options: {
    sessionMap?: ReadonlyMap<string, string> | Readonly<Record<string, string>>;
    resolveSessionId?: SessionIdResolver;
    allowDirectUuid?: boolean;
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
  if (options.resolveSessionId) {
    const resolved = await options.resolveSessionId(rawConversationId, {
      owner: options.owner ?? '',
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
    const mapped = options.sessionMap instanceof Map
      ? options.sessionMap.get(rawConversationId)
      : Object.hasOwn(options.sessionMap, rawConversationId)
        ? (options.sessionMap as Readonly<Record<string, string>>)[rawConversationId]
        : undefined;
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
  if (options.allowDirectUuid !== false) {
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
  throw new PermanentDeliveryError(
    `Cannot route Foundry conversationId "${sanitizeDetail(rawConversationId, 80)}" to an MDN-Agents session UUID: pass a session UUID, "${MDN_AGENTS_SESSION_CONVERSATION_PREFIX}<uuid>", or configure an explicit sessionMap entry`,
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

function looksLikeChangeWakeLine(line: string): boolean {
  const obj = tryParseJsonObject(line);
  return obj?.event === 'ontology_changes' || obj?.event === 'machinery_replanned';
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
 * Returns true if the task represents (or appears to represent) a Foundry change-subscription wake.
 * Ordinary user inquiry tasks, action invocations, continuations, scheduled actions, and cognitive
 * workflows always return `false`.
 */
export function isFoundryChangeWakeTask(task: Task): boolean {
  if (isNonWakeTask(task)) return false;
  if (task.request_id.startsWith('subscription:')) return true;
  const lines = task.input.message.split('\n').map(line => line.trim()).filter(Boolean);
  return lines.length > 0 && lines.some(looksLikeChangeWakeLine);
}

/**
 * Parses a Foundry `Task` (including coalesced multi-wake conversation batches) into normalized
 * change wake entries. Returns `null` for ordinary non-wake tasks. Throws `PermanentDeliveryError`
 * if a subscription wake task is malformed or mixed with non-wake messages.
 */
export function parseFoundryChangeWakeTask(
  task: Task,
  inboxEvents?: readonly TaskInboxEventRow[],
): ParsedChangeWakeEntry[] | null {
  if (isNonWakeTask(task)) return null;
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

  const isSubscriptionTask = task.request_id.startsWith('subscription:');
  const hasAnyWakeLine = rawEntries.some(entry => looksLikeChangeWakeLine(entry.message));
  if (!isSubscriptionTask && !hasAnyWakeLine) {
    return null;
  }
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

async function readSanitizedErrorDetail(response: Response): Promise<string> {
  try {
    const text = await response.text();
    if (!text.trim()) return response.statusText || `HTTP ${response.status}`;
    try {
      const parsed: unknown = JSON.parse(text);
      if (parsed && typeof parsed === 'object' && 'error' in parsed && typeof (parsed as { error: unknown }).error === 'string') {
        return sanitizeDetail((parsed as { error: string }).error);
      }
      if (parsed && typeof parsed === 'object' && 'message' in parsed && typeof (parsed as { message: unknown }).message === 'string') {
        return sanitizeDetail((parsed as { message: string }).message);
      }
    } catch {
      // Non-JSON response body; fall back to bounded plain text.
    }
    return sanitizeDetail(text);
  } catch {
    return response.statusText || `HTTP ${response.status}`;
  }
}

export interface TaskRunner {
  run(task: Task, signal: AbortSignal): Promise<unknown>;
}

/**
 * Default Foundry-side bridge delivering `ontology_changes` and `machinery_replanned` wake tasks
 * into the SAME MDN-Agents Session via `POST /api/sessions/{session_id}/events`.
 */
export class MdnAgentsSessionBridge implements TaskRunner {
  private readonly baseUrl: string;
  private readonly authToken?: string;
  private readonly tenantId?: string;
  private readonly subject?: string;
  private readonly extraHeaders: Readonly<Record<string, string>>;
  private readonly sessionMap?: ReadonlyMap<string, string> | Readonly<Record<string, string>>;
  private readonly resolveSessionIdCallback?: SessionIdResolver;
  private readonly allowDirectUuid: boolean;
  private readonly db?: Database;
  private readonly requestTimeoutMs: number;
  private readonly maxAttemptsOverride?: number;
  private readonly initialRetryDelayMs: number;
  private readonly maxRetryDelayMs: number;
  private readonly fetchImpl: typeof fetch;
  private readonly now: () => number;

  constructor(options: MdnAgentsSessionBridgeOptions) {
    let parsedUrl: URL;
    try {
      parsedUrl = new URL(options.baseUrl);
    } catch {
      throw new Error(`Invalid MDN-Agents baseUrl: ${options.baseUrl}`);
    }
    if (parsedUrl.protocol !== 'http:' && parsedUrl.protocol !== 'https:') {
      throw new Error(`MDN-Agents baseUrl must use http: or https: protocol (got ${parsedUrl.protocol})`);
    }
    if (options.tenantId !== undefined && !normalizeUuid(options.tenantId)) {
      throw new Error('MDN-Agents tenantId must be a valid UUID');
    }
    this.baseUrl = options.baseUrl.replace(/\/+$/, '');
    this.authToken = options.authToken?.trim() || undefined;
    this.tenantId = options.tenantId ? normalizeUuid(options.tenantId) : undefined;
    this.subject = options.subject?.trim() || undefined;
    this.extraHeaders = options.headers ? { ...options.headers } : {};
    this.sessionMap = options.sessionMap;
    this.resolveSessionIdCallback = options.resolveSessionId;
    this.allowDirectUuid = options.allowDirectUuid ?? true;
    this.db = options.db;
    this.requestTimeoutMs = Math.max(100, options.requestTimeoutMs ?? 15_000);
    this.maxAttemptsOverride = options.maxAttempts !== undefined
      ? Math.max(1, Math.floor(options.maxAttempts))
      : undefined;
    this.initialRetryDelayMs = Math.max(10, options.initialRetryDelayMs ?? 1_000);
    this.maxRetryDelayMs = Math.max(this.initialRetryDelayMs, options.maxRetryDelayMs ?? 30_000);
    this.fetchImpl = options.fetchImpl ?? fetch;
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

  async deliverTask(
    task: Task,
    signal: AbortSignal,
    options?: { db?: Database },
  ): Promise<ChangeWakeDeliveryReceipt> {
    if (signal.aborted) {
      throw new RetryableDeliveryError(
        'Foundry change-subscription wake interrupted by worker abort before delivery',
        new Date(this.now() + 50).toISOString(),
        {
          code: 'network_error',
          attempt: Math.max(1, Number(task.attempts ?? 1) || 1),
          maxAttempts: this.maxAttemptsOverride ?? Math.max(1, Number(task.max_attempts ?? 3) || 3),
          cause: signal.reason,
        },
      );
    }
    const inboxEvents = await this.loadInboxEvents(task, options?.db);
    const parsed = parseFoundryChangeWakeTask(task, inboxEvents);
    if (!parsed) {
      throw new PermanentDeliveryError('Task is not a Foundry change-subscription wake', {
        code: 'invalid_wake_payload',
        conversationId: task.conversation_id ?? undefined,
      });
    }
    const conversationId = task.conversation_id;
    const sessionId = await resolveMdnAgentsSessionId(conversationId, {
      sessionMap: this.sessionMap,
      resolveSessionId: this.resolveSessionIdCallback,
      allowDirectUuid: this.allowDirectUuid,
      owner: task.owner,
      taskId: task.id,
    });
    const built = buildMdnAgentsWakeEvents(sessionId, conversationId!, parsed);
    const body: MdnAgentsSendSessionEventsRequest = {
      events: built.map(item => item.incomingEvent),
    };
    const headers = new Headers();
    for (const [key, value] of Object.entries(this.extraHeaders)) {
      headers.set(key, value);
    }
    headers.set('content-type', 'application/json');
    headers.set('accept', 'application/json');
    headers.set('x-foundry-task-id', task.id);
    headers.set('x-foundry-owner', task.owner);
    if (this.authToken) {
      headers.set('authorization', `Bearer ${this.authToken}`);
    }
    if (this.tenantId) {
      headers.set('x-mdn-agents-tenant-id', this.tenantId);
    }
    if (this.subject) {
      headers.set('x-mdn-agents-subject', this.subject);
    }
    if (built.length === 1) {
      headers.set('idempotency-key', built[0]!.incomingEvent.idempotency_key);
    } else {
      headers.delete('idempotency-key');
    }

    const endpoint = `${this.baseUrl}/api/sessions/${sessionId}/events`;
    const timeoutController = new AbortController();
    const timeoutTimer = setTimeout(() => timeoutController.abort(), this.requestTimeoutMs);
    timeoutTimer.unref?.();
    const requestSignal = AbortSignal.any([signal, timeoutController.signal]);

    let response: Response;
    try {
      response = await this.fetchImpl(endpoint, {
        method: 'POST',
        headers,
        body: JSON.stringify(body),
        signal: requestSignal,
      });
    } catch (error) {
      if (signal.aborted) {
        throw new RetryableDeliveryError(
          `MDN-Agents session ${sessionId} wake interrupted by worker abort`,
          new Date(this.now() + 50).toISOString(),
          {
            code: 'network_error',
            attempt: Math.max(1, Number(task.attempts ?? 1) || 1),
            maxAttempts: this.maxAttemptsOverride ?? Math.max(1, Number(task.max_attempts ?? 3) || 3),
            cause: error,
          },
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
      const detail = error instanceof Error ? sanitizeDetail(error.message, 160) : 'network failure';
      this.throwTransientOrExhausted(
        task,
        sessionId,
        `MDN-Agents session ${sessionId} wake transport error: ${detail}`,
        { code: 'network_error', cause: error },
      );
    } finally {
      clearTimeout(timeoutTimer);
    }

    if (response.ok) {
      let rawJson: unknown;
      try {
        rawJson = await response.json();
      } catch (error) {
        throw new PermanentDeliveryError(
          `MDN-Agents session ${sessionId} returned invalid JSON on HTTP ${response.status}`,
          {
            code: 'invalid_response',
            status: response.status,
            sessionId,
            conversationId: conversationId!,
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
            conversationId: conversationId!,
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
              conversationId: conversationId!,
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
              conversationId: conversationId!,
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
          remoteEventId: remote.id.toLowerCase(),
          remoteEventSeq: remote.seq,
        };
      });
      return {
        delivered: true,
        sessionId,
        conversationId: conversationId!,
        deliveries,
      };
    }

    const detail = await readSanitizedErrorDetail(response);
    if (isRetryableStatus(response.status)) {
      this.throwTransientOrExhausted(
        task,
        sessionId,
        `MDN-Agents session ${sessionId} wake failed with HTTP ${response.status}: ${detail}`,
        {
          code: response.status === 429 ? 'rate_limited' : 'upstream_unavailable',
          status: response.status,
          retryAfterHeader: response.headers.get('retry-after'),
        },
      );
    }

    if (response.status === 404) {
      throw new PermanentDeliveryError(
        `MDN-Agents session ${sessionId} not found (HTTP 404): ${detail}`,
        { code: 'session_not_found', status: 404, sessionId, conversationId: conversationId! },
      );
    }
    if (response.status === 401 || response.status === 403) {
      throw new PermanentDeliveryError(
        `MDN-Agents denied wake for session ${sessionId} (HTTP ${response.status}): ${detail}`,
        { code: 'auth_denied', status: response.status, sessionId, conversationId: conversationId! },
      );
    }
    if (response.status === 409) {
      throw new PermanentDeliveryError(
        `MDN-Agents session ${sessionId} rejected wake due to session state conflict (HTTP 409): ${detail}`,
        { code: 'session_conflict', status: 409, sessionId, conversationId: conversationId! },
      );
    }
    throw new PermanentDeliveryError(
      `MDN-Agents session ${sessionId} rejected wake with HTTP ${response.status}: ${detail}`,
      { code: 'client_error', status: response.status, sessionId, conversationId: conversationId! },
    );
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

const sessionMapSchema = z.record(z.string().min(1).max(128), z.uuid());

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

function readBridgeEnv(
  suffix: string,
  env: Record<string, string | undefined>,
): string | undefined {
  const canonical = env[`FOUNDRY_${suffix}`];
  if (canonical !== undefined) return canonical;
  const vendor = env[`MDN_FOUNDRY_${suffix}`];
  if (vendor !== undefined) return vendor;
  return env[`EIGOS_${suffix}`];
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
  if (!baseUrl) return undefined;
  const rawMap = readBridgeEnv('AGENTS_SESSION_MAP', env)?.trim();
  const sessionMap = rawMap ? sessionMapSchema.parse(JSON.parse(rawMap)) : undefined;
  return new MdnAgentsSessionBridge({
    baseUrl,
    authToken: readBridgeEnv('AGENTS_API_TOKEN', env),
    tenantId: readBridgeEnv('AGENTS_TENANT_ID', env),
    subject: readBridgeEnv('AGENTS_SUBJECT', env),
    sessionMap,
    allowDirectUuid: parseBooleanEnv(readBridgeEnv('AGENTS_ALLOW_DIRECT_UUID', env), true),
    requestTimeoutMs: parseOptionalPositiveIntEnv(readBridgeEnv('AGENTS_TIMEOUT_MS', env), 'FOUNDRY_AGENTS_TIMEOUT_MS'),
    maxAttempts: parseOptionalPositiveIntEnv(readBridgeEnv('AGENTS_MAX_ATTEMPTS', env), 'FOUNDRY_AGENTS_MAX_ATTEMPTS'),
    initialRetryDelayMs: parseOptionalPositiveIntEnv(readBridgeEnv('AGENTS_RETRY_DELAY_MS', env), 'FOUNDRY_AGENTS_RETRY_DELAY_MS'),
    maxRetryDelayMs: parseOptionalPositiveIntEnv(readBridgeEnv('AGENTS_MAX_RETRY_DELAY_MS', env), 'FOUNDRY_AGENTS_MAX_RETRY_DELAY_MS'),
    db,
  });
}
