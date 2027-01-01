import { createHash, randomUUID } from 'node:crypto';
import { z } from 'zod';
import type { AgentBinding } from './agent-run-egress.js';
import { Conflict, InvalidInput, NotFound, PermissionDenied, requireScope } from '../core/identity.js';
import { processLogTarget } from '../ontology/process-definition.js';
import { objectRefSchema, type ObjectRef } from '../ontology/schema.js';
import { Access } from './access.js';
import { decodeWorkerPrincipal } from './stored-principal.js';
import type { Database, Sql } from './database.js';
import type { Metadata } from './metadata.js';
import type { PublishedOntology } from './published-ontology.js';
import { Objects } from './objects.js';
import { processTriggerSchema } from './process-trigger.js';
import { readProcessTransitions } from './process-logs.js';

/**
 * Notifications of process rules, Automate storm alerts, and Data Health alerts (Wave 1 F3 / P0-2b).
 *
 * Key Invariants:
 * 1. ATOMIC COLLAPSING: Concurrent identical alerts with the same `(owner, tenant_id, dedup_key)`
 *    within `collapse_window_seconds` serialize on a key-scoped transaction advisory lock and
 *    atomically increment `occurrence_count` & `last_seen_at` on the single active notification row,
 *    preventing duplicate notification rows and duplicate external deliveries.
 * 2. LOCAL INBOX VS EXTERNAL DELIVERY SEPARATION: `state` tracks local in-app inbox availability
 *    (`pending` -> `delivered` | `dropped`). `delivery_state` tracks external egress delivery
 *    (`local_only` | `pending` | `delivered` | `delivery_unknown` | `rejected`) with an immutable
 *    deterministic `delivery_id`, monotonic `attempt_count`, append-only attempt audit log, and
 *    explicit `at_least_once` semantics.
 * 3. SENSITIVE-FREE WAKE SIGNAL: PostgreSQL `NOTIFY eigos_process_notifications` emits ONLY the
 *    opaque payload `{"type":"process_notification_wake"}` with zero tenant PII or alert metadata.
 * 4. OWNER/TENANT RLS PARITY: `process_notifications` and `process_notification_delivery_attempts`
 *    are protected by `owner-isolation.ts` (`FORCE ROW LEVEL SECURITY`); background Indexer/Worker
 *    dispatch claims opaque pointers from `process_notification_dispatch` and enters `db.withOwner`
 *    before reading or mutating any notification row.
 */

export const DEFAULT_COLLAPSE_WINDOW_SECONDS = 300;
export const MIN_COLLAPSE_WINDOW_SECONDS = 1;
export const MAX_COLLAPSE_WINDOW_SECONDS = 86_400;

export const PROCESS_NOTIFICATIONS_NOTIFY_CHANNEL = 'eigos_process_notifications' as const;
export const PROCESS_NOTIFICATION_INBOX_NOTIFY_CHANNEL = 'eigos_process_notification_inbox' as const;
export const PROCESS_NOTIFICATIONS_WAKE_PAYLOAD = JSON.stringify({ type: 'process_notification_wake' });
export const NOTIFICATION_DELIVERY_SEMANTICS = 'at_least_once' as const;

export const PROCESS_NOTIFICATION_RLS_TABLES = [
  'process_notifications',
  'process_notification_delivery_attempts',
] as const;

const webhookType = z.enum(['webhook', 'feishu_webhook', 'feishu']);
export const notificationEgressTypeSchema = webhookType.or(z.literal('agent_run'));
export type NotificationEgressType = z.infer<typeof notificationEgressTypeSchema>;

export const notificationDeliveryStateSchema = z.enum([
  'local_only',
  'pending',
  'delivered',
  'delivery_unknown',
  'rejected',
]);
export type NotificationDeliveryState = z.infer<typeof notificationDeliveryStateSchema>;

export const notificationDeliveryAttemptOutcomeSchema = z.enum([
  'delivered',
  'business_rejected',
  'transport_rejected',
  'delivery_unknown',
  'cap_exceeded',
]);
export type NotificationDeliveryAttemptOutcome = z.infer<typeof notificationDeliveryAttemptOutcomeSchema>;

export const notificationEgressTargetNameSchema = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,119}$/);

export const notifySchema = z.strictObject({
  message: z.string().min(1).max(500).optional(),
  dedupKey: z.string().trim().min(1).max(256).optional(),
  collapseWindowSeconds: z.number().int().min(MIN_COLLAPSE_WINDOW_SECONDS).max(MAX_COLLAPSE_WINDOW_SECONDS).optional(),
  egressTarget: notificationEgressTargetNameSchema.optional(),
  egressType: notificationEgressTypeSchema.optional(),
}).refine(input => input.egressType !== 'agent_run' || Boolean(input.egressTarget && !input.dedupKey && !input.collapseWindowSeconds),
  'Agent runs require a registered egress target and cannot collapse notifications');

export const notificationsSchema = z.strictObject({
  unread: z.boolean().default(false),
  cursor: z.string().regex(/^[0-9]+\|[0-9a-f-]{36}$/).optional(),
  limit: z.number().int().min(1).max(50).default(20),
  deliveryState: notificationDeliveryStateSchema.optional(),
  egressTarget: notificationEgressTargetNameSchema.optional(),
  dedupKey: z.string().trim().min(1).max(256).optional(),
});

export const readNotificationSchema = z.strictObject({ id: z.uuid() });

export const emitProcessNotificationSchema = z.strictObject({
  ruleId: z.uuid().optional(),
  tenantId: z.string().trim().min(1).max(160).optional(),
  dedupKey: z.string().trim().min(1).max(256).optional(),
  collapseWindowSeconds: z.number().int().min(MIN_COLLAPSE_WINDOW_SECONDS).max(MAX_COLLAPSE_WINDOW_SECONDS).optional(),
  message: z.string().min(1).max(1000),
  object: objectRefSchema.optional(),
  egressTarget: notificationEgressTargetNameSchema.optional(),
  egressType: webhookType.optional(),
});

export const listNotificationDeliveryAttemptsSchema = z.strictObject({
  notificationId: z.uuid(),
  limit: z.number().int().min(1).max(200).default(100),
});

export function normalizeNotificationEgressType(
  raw?: NotificationEgressType | string | null,
): 'webhook' | 'feishu_webhook' | 'agent_run' | null {
  if (!raw) return null;
  if (raw === 'feishu' || raw === 'feishu_webhook') return 'feishu_webhook';
  if (raw === 'webhook' || raw === 'agent_run') return raw;
  return null;
}

export function clampCollapseWindowSeconds(raw?: number | null): number {
  if (raw === undefined || raw === null || !Number.isFinite(raw)) {
    return DEFAULT_COLLAPSE_WINDOW_SECONDS;
  }
  return Math.min(MAX_COLLAPSE_WINDOW_SECONDS, Math.max(MIN_COLLAPSE_WINDOW_SECONDS, Math.floor(raw)));
}

/**
 * Deterministic immutable delivery identifier bound to one notification lifecycle.
 * Reused identically across every delivery attempt / retry; a fresh notification after
 * collapse window expiry gets a fresh notification ID and therefore a fresh `delivery_id`.
 */
export function notificationDeliveryId(
  owner: string,
  tenantId: string,
  notificationId: string,
  dedupKey?: string | null,
): string {
  const digestHex = createHash('sha256')
    .update(`pn_del_v1\0${owner}\0${tenantId}\0${notificationId}\0${dedupKey ?? ''}`)
    .digest('hex')
    .slice(0, 32);
  return `pn_del_${digestHex}`;
}

export function processNotificationExpandColumns(): Array<{ column: string; definition: string }> {
  return [
    { column: 'tenant_id', definition: `text NOT NULL DEFAULT 'default'` },
    { column: 'dedup_key', definition: 'text' },
    { column: 'collapse_window_seconds', definition: 'integer' },
    { column: 'collapse_window_until', definition: 'timestamptz' },
    { column: 'occurrence_count', definition: 'integer NOT NULL DEFAULT 1' },
    { column: 'first_seen_at', definition: 'timestamptz NOT NULL DEFAULT now()' },
    { column: 'last_seen_at', definition: 'timestamptz NOT NULL DEFAULT now()' },
    { column: 'delivery_id', definition: 'text' },
    { column: 'delivery_state', definition: `text NOT NULL DEFAULT 'local_only'` },
    { column: 'attempt_count', definition: 'integer NOT NULL DEFAULT 0' },
    { column: 'egress_target', definition: 'text' },
    { column: 'egress_type', definition: 'text' },
    { column: 'agent_binding', definition: 'jsonb' },
    { column: 'last_http_status', definition: 'integer' },
    { column: 'last_business_code', definition: 'text' },
    { column: 'last_error', definition: 'text' },
    { column: 'delivery_semantics', definition: `text NOT NULL DEFAULT 'at_least_once'` },
    { column: 'delivery_receipt_id', definition: 'text' },
    { column: 'external_delivered_at', definition: 'timestamptz' },
    { column: 'reconciled_at', definition: 'timestamptz' },
    { column: 'actor_owner', definition: 'text' },
    { column: 'delivery_claim_token', definition: 'uuid' },
    { column: 'delivery_claim_expires_at', definition: 'timestamptz' },
  ];
}

export const PROCESS_NOTIFICATION_DELIVERY_STATE_CHECK =
  "delivery_state IN ('local_only','pending','delivered','delivery_unknown','rejected')";

export const PROCESS_NOTIFICATION_INDEXES = [
  {
    name: 'process_notifications_collapse_active_idx',
    table: 'process_notifications',
    definition: '(owner, tenant_id, dedup_key, collapse_window_until DESC) WHERE dedup_key IS NOT NULL',
  },
  {
    name: 'process_notifications_delivery_pending_idx',
    table: 'process_notifications',
    definition: `(owner, tenant_id, delivery_state, available_at ASC, id ASC) WHERE egress_target IS NOT NULL`,
  },
  {
    name: 'process_notification_delivery_attempts_notif_idx',
    table: 'process_notification_delivery_attempts',
    definition: '(owner, notification_id, attempt_number ASC)',
  },
  {
    name: 'process_notification_dispatch_inbox_idx',
    table: 'process_notification_dispatch',
    definition: `(available_at ASC, notification_id ASC) WHERE inbox_state = 'pending'`,
  },
  {
    name: 'process_notification_dispatch_egress_idx',
    table: 'process_notification_dispatch',
    definition: `(available_at ASC, notification_id ASC) WHERE delivery_state IN ('pending', 'delivery_unknown')`,
  },
] as const;

export function processNotificationAuxiliaryTableStatements(schema: string): string[] {
  return [
    `CREATE TABLE IF NOT EXISTS ${schema}.process_notification_delivery_attempts (
      id uuid PRIMARY KEY,
      notification_id uuid NOT NULL REFERENCES ${schema}.process_notifications(id) ON DELETE CASCADE,
      owner text NOT NULL,
      tenant_id text NOT NULL,
      ontology text NOT NULL,
      delivery_id text NOT NULL,
      attempt_number integer NOT NULL,
      egress_target text NOT NULL,
      egress_type text NOT NULL,
      outcome text NOT NULL CHECK (outcome IN ('delivered','business_rejected','transport_rejected','delivery_unknown','cap_exceeded')),
      resulting_delivery_state text NOT NULL CHECK (resulting_delivery_state IN ('pending','delivered','delivery_unknown','rejected')),
      http_status integer,
      business_code text,
      receipt_id text,
      operator_reconciliation boolean,
      error text,
      delivery_semantics text NOT NULL DEFAULT 'at_least_once',
      recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
      UNIQUE (notification_id, attempt_number)
    )`,
    `CREATE TABLE IF NOT EXISTS ${schema}.process_notification_dispatch (
      notification_id uuid PRIMARY KEY,
      owner text NOT NULL,
      actor_owner text NOT NULL,
      tenant_id text NOT NULL,
      ontology text NOT NULL,
      available_at timestamptz NOT NULL,
      inbox_state text NOT NULL DEFAULT 'pending',
      delivery_state text NOT NULL DEFAULT 'local_only',
      claim_token uuid,
      lease_until timestamptz,
      updated_at timestamptz NOT NULL DEFAULT now()
    )`,
  ];
}

export async function initializeProcessNotifications(db: Database) {
  const s = db.schema;
  await db.query(`CREATE TABLE IF NOT EXISTS ${s}.process_notifications (
      id uuid PRIMARY KEY, owner text NOT NULL, ontology text NOT NULL, rule_id uuid NOT NULL, request_id text NOT NULL,
      object_ref jsonb NOT NULL, trigger jsonb NOT NULL, scopes jsonb NOT NULL, message text,
      state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','delivered','dropped')), reason text,
      available_at timestamptz NOT NULL, delivered_at timestamptz, read_at timestamptz,
      created_at timestamptz NOT NULL DEFAULT now(), UNIQUE (owner, request_id));
    ALTER TABLE ${s}.process_notifications ADD COLUMN IF NOT EXISTS client_id text, ADD COLUMN IF NOT EXISTS member_access boolean;
    CREATE INDEX IF NOT EXISTS process_notifications_due ON ${s}.process_notifications(available_at) WHERE state='pending';
    CREATE INDEX IF NOT EXISTS process_notifications_inbox ON ${s}.process_notifications(owner, delivered_at DESC, id)
      WHERE state='delivered';`);

  for (const col of processNotificationExpandColumns()) {
    await db.query(`ALTER TABLE ${s}.process_notifications ADD COLUMN IF NOT EXISTS ${col.column} ${col.definition}`);
  }
  await db.query(`DO $$ BEGIN
    IF NOT EXISTS (
      SELECT 1 FROM pg_constraint
      WHERE conrelid = to_regclass('${s.replaceAll("'", "''")}.process_notifications')
        AND conname = 'process_notifications_delivery_state_check'
    ) THEN
      ALTER TABLE ${s}.process_notifications
        ADD CONSTRAINT process_notifications_delivery_state_check
        CHECK (${PROCESS_NOTIFICATION_DELIVERY_STATE_CHECK});
    END IF;
  END $$;`);

  for (const stmt of processNotificationAuxiliaryTableStatements(s)) {
    await db.query(stmt);
  }
  for (const idx of PROCESS_NOTIFICATION_INDEXES) {
    await db.query(`CREATE INDEX IF NOT EXISTS ${idx.name} ON ${s}.${idx.table} ${idx.definition}`);
  }
}

export type QueuedNotification = {
  owner: string;
  actorOwner?: string;
  tenantId?: string;
  ontology: string;
  ruleId: string;
  requestId: string;
  object: ObjectRef;
  trigger: z.output<typeof processTriggerSchema>;
  scopes: readonly string[];
  clientId?: string;
  memberAccess?: true;
  message: string | undefined;
  availableAt: Date;
  dedupKey?: string | null;
  collapseWindowSeconds?: number | null;
  egressTarget?: string | null;
  egressType?: NotificationEgressType | null;
  agentBinding?: AgentBinding;
  inboxImmediate?: boolean;
  now?: Date;
  emitWake?: boolean;
};

export interface ProcessNotificationRecord {
  id: string;
  owner: string;
  tenantId: string;
  ontology: string;
  rule: string;
  object: ObjectRef;
  process: z.output<typeof processTriggerSchema>['process'];
  sequence: string;
  message: string | null;
  state: 'pending' | 'delivered' | 'dropped';
  dueAt: Date;
  deliveredAt: Date | null;
  readAt: Date | null;
  dedupKey: string | null;
  collapseWindowSeconds: number | null;
  collapseWindowUntil: string | null;
  occurrenceCount: number;
  firstSeenAt: string;
  lastSeenAt: string;
  deliveryId: string | null;
  deliveryState: NotificationDeliveryState;
  attemptCount: number;
  egressTarget: string | null;
  egressType: 'webhook' | 'feishu_webhook' | 'agent_run' | null;
  lastHttpStatus: number | null;
  lastBusinessCode: string | null;
  lastError: string | null;
  deliverySemantics: typeof NOTIFICATION_DELIVERY_SEMANTICS;
  deliveryReceiptId: string | null;
  externalDeliveredAt: string | null;
  reconciledAt: string | null;
}

export interface ProcessNotificationDeliveryAttemptRecord {
  id: string;
  notificationId: string;
  owner: string;
  tenantId: string;
  ontology: string;
  deliveryId: string;
  attemptNumber: number;
  egressTarget: string;
  egressType: string;
  outcome: NotificationDeliveryAttemptOutcome;
  resultingDeliveryState: Exclude<NotificationDeliveryState, 'local_only'>;
  httpStatus: number | null;
  businessCode: string | null;
  receiptId: string | null;
  error: string | null;
  deliverySemantics: typeof NOTIFICATION_DELIVERY_SEMANTICS;
  recordedAt: string;
}

type Row = {
  id: string;
  owner: string;
  actor_owner?: string | null;
  tenant_id?: string | null;
  ontology: string;
  rule_id: string;
  object_ref: unknown;
  trigger: unknown;
  scopes: unknown;
  message: string | null;
  state?: string;
  available_at: Date;
  delivered_at: Date | null;
  read_at: Date | null;
  created_at?: Date;
  delivered_us?: string;
  dedup_key?: string | null;
  collapse_window_seconds?: number | null;
  collapse_window_until?: Date | string | null;
  occurrence_count?: number;
  first_seen_at?: Date | string | null;
  last_seen_at?: Date | string | null;
  delivery_id?: string | null;
  delivery_state?: string | null;
  attempt_count?: number;
  egress_target?: string | null;
  egress_type?: string | null;
  agent_binding?: unknown;
  last_http_status?: number | null;
  last_business_code?: string | null;
  last_error?: string | null;
  delivery_semantics?: string | null;
  delivery_receipt_id?: string | null;
  external_delivered_at?: Date | string | null;
  reconciled_at?: Date | string | null;
};

function toIsoOrNull(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (value instanceof Date) return value.toISOString();
  const parsed = Date.parse(String(value));
  return Number.isNaN(parsed) ? String(value) : new Date(parsed).toISOString();
}

export function mapProcessNotificationRow(row: Row): ProcessNotificationRecord {
  const trigger = processTriggerSchema.parse(row.trigger);
  const firstSeenIso = toIsoOrNull(row.first_seen_at) ?? toIsoOrNull(row.created_at) ?? row.available_at.toISOString();
  const lastSeenIso = toIsoOrNull(row.last_seen_at) ?? firstSeenIso;
  return {
    id: String(row.id),
    owner: String(row.owner),
    tenantId: String(row.tenant_id ?? row.ontology),
    ontology: String(row.ontology),
    rule: String(row.rule_id),
    object: objectRefSchema.parse(row.object_ref),
    process: trigger.process,
    sequence: trigger.sequence,
    message: row.message,
    state: (row.state as 'pending' | 'delivered' | 'dropped') ?? 'delivered',
    dueAt: row.available_at,
    deliveredAt: row.delivered_at,
    readAt: row.read_at,
    dedupKey: row.dedup_key ?? null,
    collapseWindowSeconds: row.collapse_window_seconds == null ? null : Number(row.collapse_window_seconds),
    collapseWindowUntil: toIsoOrNull(row.collapse_window_until),
    occurrenceCount: Number(row.occurrence_count ?? 1),
    firstSeenAt: firstSeenIso,
    lastSeenAt: lastSeenIso,
    deliveryId: row.delivery_id ?? null,
    deliveryState: (row.delivery_state as NotificationDeliveryState) ?? 'local_only',
    attemptCount: Number(row.attempt_count ?? 0),
    egressTarget: row.egress_target ?? null,
    // An older dispatcher may rewrite the type on a refused retry. The saved binding survives.
    egressType: row.agent_binding != null ? 'agent_run' : normalizeNotificationEgressType(row.egress_type),
    lastHttpStatus: row.last_http_status == null ? null : Number(row.last_http_status),
    lastBusinessCode: row.last_business_code ?? null,
    lastError: row.last_error ?? null,
    deliverySemantics: NOTIFICATION_DELIVERY_SEMANTICS,
    deliveryReceiptId: row.delivery_receipt_id ?? null,
    externalDeliveredAt: toIsoOrNull(row.external_delivered_at),
    reconciledAt: toIsoOrNull(row.reconciled_at),
  };
}

export function mapDeliveryAttemptRow(row: Record<string, unknown>): ProcessNotificationDeliveryAttemptRecord {
  return {
    id: String(row.id),
    notificationId: String(row.notification_id),
    owner: String(row.owner),
    tenantId: String(row.tenant_id),
    ontology: String(row.ontology),
    deliveryId: String(row.delivery_id),
    attemptNumber: Number(row.attempt_number),
    egressTarget: String(row.egress_target),
    egressType: String(row.egress_type),
    outcome: row.outcome as NotificationDeliveryAttemptOutcome,
    resultingDeliveryState: row.resulting_delivery_state as Exclude<NotificationDeliveryState, 'local_only'>,
    httpStatus: row.http_status == null ? null : Number(row.http_status),
    businessCode: row.business_code == null ? null : String(row.business_code),
    receiptId: row.receipt_id == null ? null : String(row.receipt_id),
    error: row.error == null ? null : String(row.error),
    deliverySemantics: NOTIFICATION_DELIVERY_SEMANTICS,
    recordedAt: toIsoOrNull(row.recorded_at)!,
  };
}

const dispatchTableConfirmed = new WeakSet<Database>();

async function hasDispatchTable(db: Database, client: Sql): Promise<boolean> {
  if (dispatchTableConfirmed.has(db)) return true;
  const { rows: [row] } = await db.query<{ present: string | null }>(
    `SELECT to_regclass($1)::text AS present`,
    [`${db.schema}.process_notification_dispatch`],
    client,
  );
  if (row?.present) {
    dispatchTableConfirmed.add(db);
    return true;
  }
  return false;
}

export async function syncProcessNotificationDispatchTx(
  db: Database,
  client: Sql,
  params: {
    notificationId: string;
    owner: string;
    actorOwner: string;
    tenantId: string;
    ontology: string;
    availableAt: Date | string;
    inboxState: string;
    deliveryState: NotificationDeliveryState;
    stopRetries?: boolean;
  },
): Promise<void> {
  if (!(await hasDispatchTable(db, client))) return;
  const needsDispatch =
    params.inboxState === 'pending'
    || params.deliveryState === 'pending'
    || (params.deliveryState === 'delivery_unknown' && !params.stopRetries);
  if (!needsDispatch) {
    await db.query(
      `DELETE FROM ${db.schema}.process_notification_dispatch WHERE notification_id = $1`,
      [params.notificationId],
      client,
    );
    return;
  }
  const availableIso = params.availableAt instanceof Date ? params.availableAt.toISOString() : params.availableAt;
  await db.query(
    `INSERT INTO ${db.schema}.process_notification_dispatch (
       notification_id, owner, actor_owner, tenant_id, ontology, available_at, inbox_state, delivery_state, updated_at
     )
     VALUES ($1,$2,$3,$4,$5,$6::timestamptz,$7,$8,now())
     ON CONFLICT (notification_id) DO UPDATE SET
       owner = excluded.owner,
       actor_owner = excluded.actor_owner,
       tenant_id = excluded.tenant_id,
       ontology = excluded.ontology,
       available_at = excluded.available_at,
       inbox_state = excluded.inbox_state,
       delivery_state = excluded.delivery_state,
       claim_token = NULL,
       lease_until = NULL,
       updated_at = now()`,
    [
      params.notificationId,
      params.owner,
      params.actorOwner,
      params.tenantId,
      params.ontology,
      availableIso,
      params.inboxState,
      params.deliveryState,
    ],
    client,
  );
}

export interface EmitCollapsedNotificationResult {
  collapsed: boolean;
  notification: ProcessNotificationRecord;
}

/**
 * Atomically emits or collapses a notification inside an existing transaction (`client`) whose
 * session owner (`eigos.owner`) is already set.
 *
 * When `dedupKey` is set:
 * - Acquires a transaction-scoped advisory lock strictly scoped to `(owner, tenant_id, dedup_key)`
 *   so N concurrent identical alerts collapse deterministically into 1 active row with
 *   `occurrence_count = N` and ZERO duplicate external deliveries.
 * - Once `collapse_window_until <= now` (or the prior notification was read/dropped), inserts a
 *   fresh notification row with a new deterministic `delivery_id` and `occurrence_count = 1`.
 */
export async function emitCollapsedNotificationTx(
  db: Database,
  client: Sql,
  item: QueuedNotification,
): Promise<EmitCollapsedNotificationResult> {
  const s = db.schema;
  const now = item.now ?? new Date();
  const nowIso = now.toISOString();
  const tenantId = (item.tenantId?.trim() || item.ontology).slice(0, 160);
  const actorOwner = item.actorOwner ?? item.owner;
  const dedupKey = item.dedupKey?.trim() || null;
  const collapseWindowSeconds = dedupKey ? clampCollapseWindowSeconds(item.collapseWindowSeconds) : null;
  const egressTarget = item.egressTarget?.trim() || null;
  const egressType = egressTarget
    ? (normalizeNotificationEgressType(item.egressType) ?? (egressTarget.toLowerCase().startsWith('feishu') ? 'feishu_webhook' : 'webhook'))
    : null;
  const deliveryState: NotificationDeliveryState = egressTarget ? 'pending' : 'local_only';
  const inboxState: 'pending' | 'delivered' = item.inboxImmediate ? 'delivered' : 'pending';

  if (dedupKey) {
    const lockKey = `pn_collapse:${createHash('sha256').update(`${item.owner}\0${tenantId}\0${dedupKey}`).digest('hex')}`;
    await db.query(`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, [lockKey], client);

    const active = (
      await db.query<Row>(
        `SELECT *
           FROM ${s}.process_notifications
          WHERE owner = $1
            AND tenant_id = $2
            AND dedup_key = $3
            AND collapse_window_until IS NOT NULL
            AND collapse_window_until > $4::timestamptz
            AND read_at IS NULL
            AND state <> 'dropped'
          ORDER BY first_seen_at DESC, id DESC
          LIMIT 1
          FOR UPDATE`,
        [item.owner, tenantId, dedupKey, nowIso],
        client,
      )
    ).rows[0];

    if (active) {
      const updated = (
        await db.query<Row>(
          `UPDATE ${s}.process_notifications
              SET occurrence_count = occurrence_count + 1,
                  last_seen_at = GREATEST(last_seen_at, $2::timestamptz),
                  message = COALESCE($3, message)
            WHERE id = $1
            RETURNING *`,
          [active.id, nowIso, item.message ?? null],
          client,
        )
      ).rows[0]!;
      return {
        collapsed: true,
        notification: mapProcessNotificationRow(updated),
      };
    }
  }

  const id = randomUUID();
  const deliveryId = notificationDeliveryId(item.owner, tenantId, id, dedupKey);
  const collapseWindowUntilIso = collapseWindowSeconds !== null
    ? new Date(now.getTime() + collapseWindowSeconds * 1000).toISOString()
    : null;

  const inserted = (
    await db.query<Row>(
      `INSERT INTO ${s}.process_notifications (
         id, owner, actor_owner, tenant_id, ontology, rule_id, request_id,
         object_ref, trigger, scopes, message,
         state, available_at, delivered_at,
         dedup_key, collapse_window_seconds, collapse_window_until,
         occurrence_count, first_seen_at, last_seen_at,
         delivery_id, delivery_state, attempt_count,
         egress_target, egress_type, delivery_semantics, client_id, member_access, agent_binding
       )
       VALUES (
         $1,$2,$3,$4,$5,$6,$7,
         $8::jsonb,$9::jsonb,$10::jsonb,$11,
         $12,$13::timestamptz,$14::timestamptz,
         $15,$16,$17::timestamptz,
         1,$18::timestamptz,$18::timestamptz,
         $19,$20,0,
         $21,$22,$23,$24,$25,$26
       )
       ON CONFLICT (owner, request_id) DO NOTHING
       RETURNING *`,
      [
        id,
        item.owner,
        actorOwner,
        tenantId,
        item.ontology,
        item.ruleId,
        item.requestId,
        JSON.stringify(item.object),
        JSON.stringify(item.trigger),
        JSON.stringify(item.scopes),
        item.message ?? null,
        inboxState,
        item.availableAt.toISOString(),
        inboxState === 'delivered' ? nowIso : null,
        dedupKey,
        collapseWindowSeconds,
        collapseWindowUntilIso,
        nowIso,
        deliveryId,
        deliveryState,
        egressTarget,
        egressType,
        NOTIFICATION_DELIVERY_SEMANTICS,
        item.clientId ?? null,
        item.memberAccess ?? null,
        item.agentBinding ?? null,
      ],
      client,
    )
  ).rows[0];

  if (!inserted) {
    const existing = (
      await db.query<Row>(
        `SELECT * FROM ${s}.process_notifications WHERE owner = $1 AND request_id = $2 LIMIT 1`,
        [item.owner, item.requestId],
        client,
      )
    ).rows[0]!;
    return {
      collapsed: true,
      notification: mapProcessNotificationRow(existing),
    };
  }

  await syncProcessNotificationDispatchTx(db, client, {
    notificationId: id,
    owner: item.owner,
    actorOwner,
    tenantId,
    ontology: item.ontology,
    availableAt: item.availableAt,
    inboxState,
    deliveryState,
  });

  // Sensitive-free opaque PG NOTIFY wake signal (zero tenant PII / metadata).
  // Pending process-rule notifications wake ONLY the local inbox validator (`eigos_process_notification_inbox`)
  // so `ProcessNotifications.deliverOne()` runs immediately without waking external egress prematurely;
  // external egress (`eigos_process_notifications`) wakes only once inbox validation is already satisfied.
  if (item.emitWake !== false) {
    if (inboxState === 'pending') {
      await db.query(
        `SELECT pg_notify($1, $2)`,
        [PROCESS_NOTIFICATION_INBOX_NOTIFY_CHANNEL, PROCESS_NOTIFICATIONS_WAKE_PAYLOAD],
        client,
      );
    } else if (egressTarget !== null && inboxState === 'delivered') {
      await db.query(
        `SELECT pg_notify($1, $2)`,
        [PROCESS_NOTIFICATIONS_NOTIFY_CHANNEL, PROCESS_NOTIFICATIONS_WAKE_PAYLOAD],
        client,
      );
    }
  }

  return {
    collapsed: false,
    notification: mapProcessNotificationRow(inserted),
  };
}

/** Queues a notification in the transaction of the rule scan that found its transition. */
export async function queueNotification(db: Database, client: Sql, item: QueuedNotification) {
  await emitCollapsedNotificationTx(db, client, item);
}

/** Queues a batch of notifications inside a short Phase 2 rule-scan commit transaction. */
export async function queueNotifications(db: Database, client: Sql, items: readonly QueuedNotification[]) {
  if (!items.length) return;
  for (const item of items) {
    await emitCollapsedNotificationTx(db, client, item);
  }
}

/** Delivery time in microseconds, exact, which orders the inbox with the id. */
const deliveredUs = '(extract(epoch FROM coalesce(delivered_at, created_at))*1000000)::bigint';

export class ProcessNotifications {
  constructor(private readonly db: Database, private readonly metadata: Metadata) {}

  /**
   * Emits (or atomically collapses) a notification directly under the caller's authorized RLS scope.
   */
  async emit(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    options?: { now?: Date; emitWake?: boolean },
  ): Promise<EmitCollapsedNotificationResult> {
    requireScope(access.principal, 'ontology:write');
    access.require(model.document.id, 'view_definition', model.document.id);
    access.requireWriteScope(access.principal.owner);
    const input = emitProcessNotificationSchema.parse(raw);
    const now = options?.now ?? new Date();
    const ruleId = input.ruleId ?? randomUUID();
    const objectRef: ObjectRef = input.object ?? { type: 'Notification', id: ruleId };
    const sequence = String(Math.max(1, Math.floor(now.getTime())));
    const trigger: z.output<typeof processTriggerSchema> = {
      ruleId,
      revision: 1,
      sequence,
      process: {
        type: 'AlertNotification',
        to: 'emitted',
      },
    };
    const requestId = `emit:${randomUUID()}`;
    return this.db.withOwner(access.actorOwner, () =>
      this.db.transaction(client =>
        emitCollapsedNotificationTx(this.db, client, {
          owner: access.principal.owner,
          actorOwner: access.actorOwner,
          tenantId: input.tenantId ?? model.document.id,
          ontology: model.document.id,
          ruleId,
          requestId,
          object: objectRef,
          trigger,
          scopes: access.principal.scopes, clientId: access.principal.clientId, memberAccess: access.principal.memberAccess,
          message: input.message,
          availableAt: now,
          dedupKey: input.dedupKey ?? null,
          collapseWindowSeconds: input.collapseWindowSeconds ?? null,
          egressTarget: input.egressTarget ?? null,
          egressType: input.egressType ?? null,
          inboxImmediate: true,
          now,
          emitWake: options?.emitWake,
        }),
      ),
    );
  }

  /**
   * Delivers one due process-rule in-app notification, or drops it when the rule's owner can no
   * longer read the instance or a dwell rule's instance left the state before the dwell passed.
   * Uses `process_notification_dispatch` + `db.setOwner` so `process_notifications` remains fully
   * protected under `FORCE ROW LEVEL SECURITY`.
   */
  async deliverOne(): Promise<boolean> {
    const s = this.db.schema;
    // Read-only probe skips BEGIN + locking UPDATE + COMMIT when no pending notification is due.
    const useDispatch = await hasDispatchTable(this.db, this.db.pool);
    const hasDispatchDue = useDispatch
      ? (await this.db.query(
          `SELECT 1 FROM ${s}.process_notification_dispatch
            WHERE inbox_state = 'pending'
              AND available_at <= now()
              AND (lease_until IS NULL OR lease_until <= now())
            LIMIT 1`,
        )).rows.length > 0
      : false;
    if (!hasDispatchDue) {
      if (this.db.ownerIsolation) return false;
      const hasDirectDue = (await this.db.query(
        `SELECT 1 FROM ${s}.process_notifications
          WHERE state = 'pending' AND available_at <= now()
          LIMIT 1`,
      )).rows.length > 0;
      if (!hasDirectDue) return false;
    }
    const claimToken = randomUUID();
    const claimed = await this.db.transaction(async client => {
      if (await hasDispatchTable(this.db, client)) {
        const { rows: [picked] } = await this.db.query<{
          notification_id: string;
          owner: string;
          actor_owner: string;
          tenant_id: string;
          ontology: string;
          delivery_state: NotificationDeliveryState;
        }>(
          `WITH candidate AS (
             SELECT notification_id
               FROM ${s}.process_notification_dispatch
              WHERE inbox_state = 'pending'
                AND available_at <= now()
                AND (lease_until IS NULL OR lease_until <= now())
              ORDER BY available_at ASC, notification_id ASC
              LIMIT 1
              FOR UPDATE SKIP LOCKED
           )
           UPDATE ${s}.process_notification_dispatch d
              SET claim_token = $1,
                  lease_until = now() + interval '30 seconds',
                  updated_at = now()
             FROM candidate
            WHERE d.notification_id = candidate.notification_id
            RETURNING d.notification_id, d.owner, d.actor_owner, d.tenant_id, d.ontology, d.delivery_state`,
          [claimToken],
          client,
        );
        if (picked) {
          return {
            notificationId: String(picked.notification_id),
            owner: String(picked.owner),
            actorOwner: String(picked.actor_owner),
            tenantId: String(picked.tenant_id),
            ontology: String(picked.ontology),
            deliveryState: picked.delivery_state,
            fromDispatch: true,
          };
        }
      }
      if (!this.db.ownerIsolation) {
        const { rows: [direct] } = await this.db.query<Row>(
          `SELECT id, owner, actor_owner, tenant_id, ontology, delivery_state
             FROM ${s}.process_notifications
            WHERE state = 'pending' AND available_at <= now()
            ORDER BY available_at ASC, id ASC
            LIMIT 1
            FOR UPDATE SKIP LOCKED`,
          [],
          client,
        );
        if (direct) {
          return {
            notificationId: String(direct.id),
            owner: String(direct.owner),
            actorOwner: String(direct.actor_owner ?? direct.owner),
            tenantId: String(direct.tenant_id ?? direct.ontology),
            ontology: String(direct.ontology),
            deliveryState: (direct.delivery_state as NotificationDeliveryState) ?? 'local_only',
            fromDispatch: false,
          };
        }
      }
      return undefined;
    });

    if (!claimed) return false;

    return this.db.transaction(async client => {
      await this.db.setOwner(client, claimed.actorOwner);
      const row = (
        await this.db.query<Row>(
          `SELECT * FROM ${s}.process_notifications WHERE id = $1 AND state = 'pending' FOR UPDATE SKIP LOCKED`,
          [claimed.notificationId],
          client,
        )
      ).rows[0];
      if (!row) {
        if (claimed.fromDispatch) {
          await this.db.query(
            `UPDATE ${s}.process_notification_dispatch SET inbox_state = 'delivered', claim_token = NULL, lease_until = NULL WHERE notification_id = $1`,
            [claimed.notificationId],
            client,
          );
          await this.db.query(
            `DELETE FROM ${s}.process_notification_dispatch WHERE notification_id = $1 AND delivery_state NOT IN ('pending', 'delivery_unknown')`,
            [claimed.notificationId],
            client,
          );
        }
        return false;
      }

      const settle = async (state: 'delivered' | 'dropped', reason?: string) => {
        await this.db.query(
          `UPDATE ${s}.process_notifications
              SET state = $2,
                  reason = $3,
                  delivered_at = CASE WHEN $2 = 'delivered' THEN now() END
            WHERE id = $1`,
          [row.id, state, reason ?? null],
          client,
        );
        const nextDeliveryState: NotificationDeliveryState =
          state === 'dropped' && row.delivery_state === 'pending'
            ? 'rejected'
            : ((row.delivery_state as NotificationDeliveryState) ?? 'local_only');
        if (state === 'dropped' && row.delivery_state === 'pending') {
          await this.db.query(
            `UPDATE ${s}.process_notifications SET delivery_state = 'rejected', last_error = $2 WHERE id = $1`,
            [row.id, reason ?? 'Notification dropped before external delivery'],
            client,
          );
        }
        await syncProcessNotificationDispatchTx(this.db, client, {
          notificationId: String(row.id),
          owner: String(row.owner),
          actorOwner: claimed.actorOwner,
          tenantId: String(row.tenant_id ?? row.ontology),
          ontology: String(row.ontology),
          availableAt: row.available_at,
          inboxState: state,
          deliveryState: nextDeliveryState,
        });
        if (state === 'delivered' && nextDeliveryState === 'pending') {
          await this.db.query(
            `SELECT pg_notify($1, $2)`,
            [PROCESS_NOTIFICATIONS_NOTIFY_CHANNEL, PROCESS_NOTIFICATIONS_WAKE_PAYLOAD],
            client,
          );
        }
      };

      await this.db.query('SAVEPOINT notification', [], client);
      try {
        const model = await this.metadata.active(row.ontology, client, true);
        const access = await Access.load(
          this.db,
          decodeWorkerPrincipal(row.owner, row, claimed.actorOwner),
          client,
        );
        const trigger = processTriggerSchema.parse(row.trigger);
        const object = objectRefSchema.parse(row.object_ref);
        const target = processLogTarget(model, trigger.process.type);
        if (!target) throw new NotFound('The process of this rule is unavailable');
        const current = await new Objects(this.db, model, access, client).read(object);
        if (trigger.process.dwellSeconds) {
          const [latest] = await readProcessTransitions(this.db, model, row.owner, target, client, { latestFor: object.id });
          if (latest?.sequence !== trigger.sequence || current.properties[target.property] !== trigger.process.to) {
            throw new Conflict('The instance left the state before the dwell passed');
          }
        }
        await this.db.query('RELEASE SAVEPOINT notification', [], client);
        await settle('delivered');
      } catch (error) {
        if (!(error instanceof NotFound || error instanceof PermissionDenied || error instanceof Conflict)) throw error;
        await this.db.query('ROLLBACK TO SAVEPOINT notification', [], client);
        await settle('dropped', error.message);
      }
      return true;
    });
  }

  /** The caller's delivered (or delivery-state filtered) notifications, newest first. */
  async list(access: Access, raw: unknown) {
    const input = notificationsSchema.parse(raw);
    const [at, id] = input.cursor ? (input.cursor.split('|') as [string, string]) : [];
    return this.db.withOwner(access.actorOwner, async () => {
      const clauses = ['owner = $1'];
      const values: unknown[] = [access.principal.owner];
      if (input.deliveryState !== undefined) {
        values.push(input.deliveryState);
        clauses.push(`delivery_state = $${values.length}`);
      } else {
        clauses.push(`state = 'delivered'`);
      }
      if (input.unread) {
        clauses.push('read_at IS NULL');
      }
      if (input.egressTarget !== undefined) {
        values.push(input.egressTarget);
        clauses.push(`egress_target = $${values.length}`);
      }
      if (input.dedupKey !== undefined) {
        values.push(input.dedupKey);
        clauses.push(`dedup_key = $${values.length}`);
      }
      if (at !== undefined && id !== undefined) {
        values.push(at, id);
        clauses.push(`(${deliveredUs}, id) < ($${values.length - 1}::bigint, $${values.length}::uuid)`);
      }
      values.push(input.limit + 1);
      const rows = (
        await this.db.query<Row>(
          `SELECT *, ${deliveredUs}::text AS delivered_us
             FROM ${this.db.schema}.process_notifications
            WHERE ${clauses.join(' AND ')}
            ORDER BY ${deliveredUs} DESC, id DESC
            LIMIT $${values.length}`,
          values,
        )
      ).rows;
      const items = rows.slice(0, input.limit).map(mapProcessNotificationRow);
      const last = rows.length > input.limit ? rows[input.limit - 1]! : undefined;
      return { items, cursor: last ? `${last.delivered_us}|${last.id}` : null };
    });
  }

  /** Marks one of the caller's notifications as read (never mutates external delivery_state). */
  async read(access: Access, raw: unknown) {
    const { id } = readNotificationSchema.parse(raw);
    return this.db.withOwner(access.actorOwner, async () => {
      const { rowCount } = await this.db.query(
        `UPDATE ${this.db.schema}.process_notifications
            SET read_at = coalesce(read_at, now())
          WHERE id = $1 AND owner = $2 AND state = 'delivered'`,
        [id, access.principal.owner],
      );
      if (!rowCount) throw new NotFound('Notification is unavailable');
      return { id, read: true };
    });
  }

  /** Lists append-only external delivery attempts for an authorized notification. */
  async listDeliveryAttempts(access: Access, raw: unknown): Promise<ProcessNotificationDeliveryAttemptRecord[]> {
    const input = listNotificationDeliveryAttemptsSchema.parse(raw);
    return this.db.withOwner(access.actorOwner, async () => {
      const exists = (
        await this.db.query<{ id: string }>(
          `SELECT id FROM ${this.db.schema}.process_notifications WHERE id = $1 AND owner = $2`,
          [input.notificationId, access.principal.owner],
        )
      ).rows[0];
      if (!exists) throw new NotFound('Notification is unavailable');
      const { rows } = await this.db.query<Record<string, unknown>>(
        `SELECT *
           FROM ${this.db.schema}.process_notification_delivery_attempts
          WHERE notification_id = $1 AND owner = $2
          ORDER BY attempt_number ASC, recorded_at ASC
          LIMIT $3`,
        [input.notificationId, access.principal.owner, input.limit],
      );
      return rows.map(mapDeliveryAttemptRow);
    });
  }
}
