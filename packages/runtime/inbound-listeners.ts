import { createCipheriv, createDecipheriv, createHash, createHmac, randomBytes, randomUUID, timingSafeEqual } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { z } from 'zod';
import { Conflict, InvalidInput, NotFound, PermissionDenied, Unauthorized, digest } from '../core/identity.js';
import { foundryEnv, foundryHeader } from '../core/env-compat.js';
import { ontologyName } from '../ontology/schema.js';
import { Access, type Permission } from './access.js';
import { isSharedScopeOwner } from './organizations.js';
import type { Database, Sql } from './database.js';
import type { Functions } from './functions.js';
import { eventPageSchema, readEventPage } from './foundry-event-page.js';
import { Indexing, indexingStreamInputSchema } from './indexing.js';
import { Metadata, type PublishedOntology } from './metadata.js';
import { Objects } from './objects.js';
import { ProviderBudgetExceeded } from './provider-budgets.js';

/**
 * P1: Inbound Webhook Listeners & Stream Proxy (Palantir Data Connection Listeners + Stream Proxy).
 *
 * Security invariants:
 * - Auth kinds: `hmac_sha256` (mandatory ±300s timestamp replay window + constant-time signature over `${timestamp}.${deliveryId}.${rawBody}`)
 *   and `bearer_token` (constant-time SHA-256 comparison).
 * - Mandatory `expiresAt` (future, <= 365 days) and mandatory per-listener token bucket rate limit.
 * - Independent `ingest_listener` permission on `<ontology>/listener/<datasource>` plus `ingest_source` on `<ontology>/datasource/<datasource>`,
 *   re-verified live on every delivery so revocation takes effect immediately.
 * - Zero parallel write path: accepted payloads allocate the next monotonic offset via `Indexing.submitNext` into `index_transactions`.
 * - Normalizer failures (including Wasm fuel/memory/deadline exhaustion) are recorded in `inbound_deliveries` as `dead_letter` without
 *   consuming an `index_streams` offset or blocking subsequent valid events on the same stream.
 */

const replayWindowMs = 5 * 60_000;
const maxPayloadBytes = 2_000_000;
const maxExpiryMs = 365 * 86_400_000;
const secretRefPattern = /^[A-Za-z0-9_-]{1,100}$/;
const listenerRateLimitSchema = z.strictObject({
  perMinute: z.number().positive().max(100_000),
  burst: z.number().int().min(1).max(100_000),
});

export const createInboundListenerSchema = z.strictObject({
  datasource: ontologyName,
  stream: z.string().min(1).max(128),
  authKind: z.enum(['hmac_sha256', 'bearer_token']),
  secretRef: z.string().regex(secretRefPattern).optional(),
  normalizerFunction: ontologyName.optional(),
  rateLimit: listenerRateLimitSchema,
  expiresAt: z.iso.datetime({ offset: true }),
});

export const listInboundListenersSchema = z.strictObject({
  datasource: ontologyName.optional(),
  includeRevoked: z.boolean().default(false),
});

export const revokeInboundListenerSchema = z.strictObject({
  id: z.uuid(),
});

const deliveryDiagnosticsSchema = z.strictObject({
  listenerId: z.uuid(),
  state: z.enum(['accepted', 'enqueued', 'rejected', 'dead_letter']).optional(),
  limit: z.number().int().min(1).max(100).default(50),
});

export const inboundDeliveriesQuerySchema = deliveryDiagnosticsSchema.extend({
  eventPage: eventPageSchema.optional(),
}).refine(input => !(input.eventPage && input.state), 'State filtering cannot be combined with event pages');

export const streamBatchSchema = indexingStreamInputSchema.extend({
  batchId: z.string().trim().min(1).max(200),
});

const normalizedPayloadSchema = z.strictObject({
  rows: z.array(z.record(z.string(), z.unknown())).max(1000),
  deleted: z.array(z.string().min(1).max(200)).max(1000).default([]),
  observedAt: z.iso.datetime({ offset: true }).optional(),
});

export interface ListenerSecretResolver {
  get(name: string): Promise<string>;
}

interface ListenerRow {
  id: string;
  owner: string;
  created_by: string | null;
  ontology: string;
  datasource: string;
  stream: string;
  scopes: string[];
  auth_kind: 'hmac_sha256' | 'bearer_token';
  secret_ref: string | null;
  secret_hash: string | null;
  secret_material: string | null;
  normalizer_function: string | null;
  rate_limit: { perMinute: number; burst: number };
  enabled: boolean;
  expires_at: Date;
  created_at: Date;
  revoked_at: Date | null;
}

interface DeliveryRow {
  listener_id: string;
  owner: string;
  delivery_id: string;
  payload_digest: string;
  index_transaction_id: string | null;
  offset_value: string | null;
  state: 'accepted' | 'enqueued' | 'rejected' | 'dead_letter';
  error: string | null;
  received_at: Date;
}

export async function initializeInboundListeners(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.inbound_listeners (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      created_by text,
      ontology text NOT NULL,
      datasource text NOT NULL,
      stream text NOT NULL,
      scopes jsonb NOT NULL,
      auth_kind text NOT NULL CHECK (auth_kind IN ('hmac_sha256','bearer_token')),
      secret_ref text,
      secret_hash text,
      secret_material text,
      normalizer_function text,
      rate_limit jsonb NOT NULL,
      enabled boolean NOT NULL DEFAULT true,
      expires_at timestamptz NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      revoked_at timestamptz);
    ALTER TABLE ${db.schema}.inbound_listeners ADD COLUMN IF NOT EXISTS created_by text;
    CREATE INDEX IF NOT EXISTS inbound_listeners_owner ON ${db.schema}.inbound_listeners(owner,ontology,datasource);
    CREATE TABLE IF NOT EXISTS ${db.schema}.inbound_listener_buckets (
      listener_id uuid PRIMARY KEY REFERENCES ${db.schema}.inbound_listeners(id) ON DELETE CASCADE,
      tokens double precision NOT NULL,
      refilled_at timestamptz NOT NULL);
    CREATE TABLE IF NOT EXISTS ${db.schema}.inbound_deliveries (
      listener_id uuid NOT NULL REFERENCES ${db.schema}.inbound_listeners(id) ON DELETE CASCADE,
      owner text NOT NULL,
      delivery_id text NOT NULL,
      payload_digest text NOT NULL,
      index_transaction_id uuid,
      offset_value bigint,
      state text NOT NULL CHECK (state IN ('accepted','enqueued','rejected','dead_letter')),
      error text,
      received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
      PRIMARY KEY(listener_id, delivery_id));
    -- Maintenance only: identity assigns a stable position even to old dead letters without offsets.
    -- Check the catalog first to avoid ACCESS EXCLUSIVE on an already migrated receipt table.
    DO $migration$ BEGIN
      IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='${db.schema}.inbound_deliveries'::regclass
          AND attname='delivery_seq' AND NOT attisdropped) THEN
        ALTER TABLE ${db.schema}.inbound_deliveries ADD COLUMN IF NOT EXISTS delivery_seq bigint GENERATED ALWAYS AS IDENTITY;
      END IF;
    END $migration$;
    CREATE UNIQUE INDEX IF NOT EXISTS inbound_deliveries_cursor ON ${db.schema}.inbound_deliveries(listener_id,delivery_seq);
    CREATE INDEX IF NOT EXISTS inbound_deliveries_recent ON ${db.schema}.inbound_deliveries(owner,listener_id,received_at DESC);
    CREATE TABLE IF NOT EXISTS ${db.schema}.inbound_stream_batches (
      owner text NOT NULL,
      ontology text NOT NULL,
      source text NOT NULL,
      stream text NOT NULL,
      batch_id text NOT NULL,
      payload_digest text NOT NULL,
      index_transaction_id uuid NOT NULL,
      offset_value bigint NOT NULL,
      received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
      PRIMARY KEY(owner,ontology,source,stream,batch_id));`);
}

function listenerSealKey(): Buffer | undefined {
  const configured = foundryEnv('LISTENER_SECRET_KEY');
  if (!configured) return undefined;
  const decoded = /^[0-9a-f]{64}$/i.test(configured) ? Buffer.from(configured, 'hex') : Buffer.from(configured, 'base64');
  if (decoded.length !== 32) throw new Error('FOUNDRY_LISTENER_SECRET_KEY must decode to 32 bytes');
  return decoded;
}

function sealSecret(plaintext: string): string {
  const key = listenerSealKey();
  if (!key) {
    if (process.env.NODE_ENV === 'production') {
      throw new Conflict('EIGOS_LISTENER_SECRET_KEY is required in production for managed HMAC listeners');
    }
    return 'plain:' + plaintext;
  }
  const nonce = randomBytes(12);
  const cipher = createCipheriv('aes-256-gcm', key, nonce);
  const ciphertext = Buffer.concat([cipher.update(plaintext, 'utf8'), cipher.final()]);
  return 'enc:' + Buffer.concat([nonce, cipher.getAuthTag(), ciphertext]).toString('base64');
}

function openSecret(stored: string): string {
  if (stored.startsWith('plain:')) return stored.slice('plain:'.length);
  if (!stored.startsWith('enc:')) throw new Error('Unsupported listener secret encoding');
  const key = listenerSealKey();
  if (!key) throw new Unauthorized('Listener decryption key is unavailable');
  const raw = Buffer.from(stored.slice('enc:'.length), 'base64');
  const decipher = createDecipheriv('aes-256-gcm', key, raw.subarray(0, 12), { authTagLength: 16 });
  decipher.setAuthTag(raw.subarray(12, 28));
  return Buffer.concat([decipher.update(raw.subarray(28)), decipher.final()]).toString('utf8');
}

function sha256Hex(value: string | Buffer): string {
  return createHash('sha256').update(value).digest('hex');
}

function constantTimeHexEqual(left: string, right: string): boolean {
  if (left.length !== right.length || !/^[0-9a-f]+$/i.test(left) || !/^[0-9a-f]+$/i.test(right)) return false;
  return timingSafeEqual(Buffer.from(left.toLowerCase(), 'hex'), Buffer.from(right.toLowerCase(), 'hex'));
}

function headerString(headers: Record<string, string | string[] | undefined>, name: string): string | undefined {
  const direct = headers[name] ?? headers[name.toLowerCase()];
  if (Array.isArray(direct)) return direct[0];
  return typeof direct === 'string' ? direct : undefined;
}

function parseWebhookTimestamp(raw: string): number {
  const trimmed = raw.trim();
  if (/^\d{10,13}$/.test(trimmed)) {
    const numeric = Number(trimmed);
    return trimmed.length <= 10 ? numeric * 1000 : numeric;
  }
  const parsed = Date.parse(trimmed);
  if (!Number.isFinite(parsed)) throw new Unauthorized('Invalid webhook timestamp header');
  return parsed;
}

function authorizeListener(access: Access, model: PublishedOntology, datasource: string) {
  access.definition(model, 'datasource', datasource);
  access.require(model.document.id, 'ingest_listener' as Permission, `${model.document.id}/listener/${datasource}`);
  access.require(model.document.id, 'ingest_source' as Permission, `${model.document.id}/datasource/${datasource}`);
  const source = model.sources.get(datasource);
  if (!source) throw new NotFound('Datasource mapping is unavailable');
  const provider = model.functions.get(source.function)?.source;
  if (provider) access.source(model, provider);
  return source;
}

function requireListenerSecret(access: Access, ontology: string, datasource: string, authKind: ListenerRow['auth_kind'], ref: string) {
  // General ingestion rights never imply access to the shared component credential bundle.
  const binding = digest([access.principal.owner, datasource, authKind, ref]);
  access.require(ontology, 'ingest_listener', `${ontology}/listener-secret/${binding}`);
}

function validateNormalizer(access: Access, model: PublishedOntology, name: string) {
  access.function(model, name);
  const fn = model.functions.get(name);
  if (!fn) throw new NotFound('Normalizer function is unavailable');
  if (fn.edits || fn.source) throw new Conflict('Inbound listener normalizer must be a read-only Function without external Source access');
  return fn;
}

function listenerActorOwner(listener: ListenerRow): string {
  return isSharedScopeOwner(listener.owner) && listener.created_by ? listener.created_by : listener.owner;
}

function listenerPrincipal(listener: ListenerRow) {
  return {
    owner: listener.owner,
    ...(isSharedScopeOwner(listener.owner) && listener.created_by ? { actorOwner: listener.created_by } : {}),
    scopes: listener.scopes,
  };
}

function publicListener(row: ListenerRow) {
  return {
    id: String(row.id),
    ontology: String(row.ontology),
    datasource: String(row.datasource),
    stream: String(row.stream),
    authKind: row.auth_kind,
    secretRef: row.secret_ref,
    normalizerFunction: row.normalizer_function,
    rateLimit: row.rate_limit,
    enabled: Boolean(row.enabled),
    expiresAt: row.expires_at instanceof Date ? row.expires_at.toISOString() : String(row.expires_at),
    createdAt: row.created_at instanceof Date ? row.created_at.toISOString() : String(row.created_at),
    revokedAt: row.revoked_at ? (row.revoked_at instanceof Date ? row.revoked_at.toISOString() : String(row.revoked_at)) : null,
  };
}

async function takeListenerToken(db: Database, listenerId: string, rate: { perMinute: number; burst: number }, client?: Sql) {
  const perSecond = rate.perMinute / 60;
  const refilled = `least($2::double precision, b.tokens + extract(epoch FROM clock_timestamp()-b.refilled_at)::double precision*$3::double precision)`;
  const args = [listenerId, rate.burst, perSecond];
  const taken = await db.query(
    `INSERT INTO ${db.schema}.inbound_listener_buckets AS b(listener_id,tokens,refilled_at)
      VALUES($1,$2::double precision-1,clock_timestamp())
      ON CONFLICT (listener_id) DO UPDATE SET tokens=${refilled}-1, refilled_at=clock_timestamp() WHERE ${refilled}>=1
      RETURNING tokens`,
    args,
    client,
  );
  if (taken.rowCount) return;
  const { rows: [left] } = await db.query<{ tokens: number }>(
    `SELECT ${refilled} AS tokens FROM ${db.schema}.inbound_listener_buckets b WHERE listener_id=$1`,
    args,
    client,
  );
  const seconds = Math.max(1, Math.ceil((1 - Number(left?.tokens ?? 0)) / perSecond));
  throw new ProviderBudgetExceeded(`listener:${listenerId}`, new Date(Date.now() + seconds * 1000).toISOString());
}

export class InboundListeners {
  private readonly indexing: Indexing;
  constructor(
    private readonly db: Database,
    private readonly metadata = new Metadata(db),
    private readonly functions?: Functions,
    private readonly secrets?: ListenerSecretResolver,
  ) {
    this.indexing = new Indexing(db, metadata);
  }

  async create(access: Access, model: PublishedOntology, raw: unknown) {
    if (model.scenario) throw new Conflict('Inbound listeners require a live publication');
    const input = createInboundListenerSchema.parse(raw);
    const expiresMs = Date.parse(input.expiresAt);
    const now = Date.now();
    if (!Number.isFinite(expiresMs) || expiresMs <= now + 1000) throw new InvalidInput('Listener expiresAt must be in the future');
    if (expiresMs - now > maxExpiryMs) throw new InvalidInput('Listener expiresAt cannot exceed 365 days');
    await access.refresh();
    access.requireWriteScope(access.principal.owner);
    authorizeListener(access, model, input.datasource);
    if (input.normalizerFunction) validateNormalizer(access, model, input.normalizerFunction);

    let issuedSecret: string | undefined;
    let secretHash: string | null = null;
    let secretMaterial: string | null = null;
    if (input.secretRef) {
      await this.externalCredential(access, model.document.id, input.datasource, input.authKind, input.secretRef, 'create');
      await access.refresh();
    } else {
      issuedSecret = randomBytes(32).toString('hex');
      secretHash = sha256Hex(issuedSecret);
      if (input.authKind === 'hmac_sha256') secretMaterial = sealSecret(issuedSecret);
    }
    const id = randomUUID();
    const row = (await this.db.query<ListenerRow>(
      `INSERT INTO ${this.db.schema}.inbound_listeners(
          id,owner,created_by,ontology,datasource,stream,scopes,auth_kind,secret_ref,secret_hash,secret_material,normalizer_function,rate_limit,expires_at)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) RETURNING *`,
      [
        id,
        access.principal.owner,
        access.actorOwner,
        model.document.id,
        input.datasource,
        input.stream,
        JSON.stringify(access.principal.scopes),
        input.authKind,
        input.secretRef ?? null,
        secretHash,
        secretMaterial,
        input.normalizerFunction ?? null,
        JSON.stringify(input.rateLimit),
        input.expiresAt,
      ],
    )).rows[0]!;
    return {
      ...publicListener(row),
      endpoint: `/ingest/listeners/${id}`,
      ...(issuedSecret ? { secret: issuedSecret } : {}),
    };
  }

  async list(access: Access, model: PublishedOntology, raw: unknown = {}) {
    const input = listInboundListenersSchema.parse(raw);
    await access.refresh();
    access.requireReadScope(access.principal.owner);
    if (input.datasource) {
      access.require(model.document.id, 'ingest_listener' as Permission, `${model.document.id}/listener/${input.datasource}`);
    }
    const clauses = ['owner=$1', 'ontology=$2'];
    const values: unknown[] = [access.principal.owner, model.document.id];
    if (input.datasource) {
      values.push(input.datasource);
      clauses.push(`datasource=$${values.length}`);
    }
    if (!input.includeRevoked) clauses.push('enabled=true AND revoked_at IS NULL');
    const rows = (await this.db.query<ListenerRow>(
      `SELECT * FROM ${this.db.schema}.inbound_listeners WHERE ${clauses.join(' AND ')} ORDER BY created_at DESC, id`,
      values,
    )).rows;
    return {
      items: rows
        .filter(row => access.allows({ ontology: model.document.id, permission: 'ingest_listener' as Permission, resource: `${model.document.id}/listener/${row.datasource}` }))
        .map(publicListener),
    };
  }

  async revoke(access: Access, model: PublishedOntology, raw: unknown) {
    const { id } = revokeInboundListenerSchema.parse(raw);
    await access.refresh();
    access.requireWriteScope(access.principal.owner);
    const existing = (await this.db.query<ListenerRow>(
      `SELECT * FROM ${this.db.schema}.inbound_listeners WHERE id=$1 AND owner=$2 AND ontology=$3`,
      [id, access.principal.owner, model.document.id],
    )).rows[0];
    if (!existing) throw new NotFound('Inbound listener is unavailable');
    access.require(model.document.id, 'ingest_listener' as Permission, `${model.document.id}/listener/${existing.datasource}`);
    const row = (await this.db.query<ListenerRow>(
      `UPDATE ${this.db.schema}.inbound_listeners SET enabled=false, revoked_at=coalesce(revoked_at,now()) WHERE id=$1 AND owner=$2 RETURNING *`,
      [id, access.principal.owner],
    )).rows[0]!;
    return publicListener(row);
  }

  private async ownedListener(access: Access, model: PublishedOntology, id: string, client?: Sql) {
    await access.refresh(client);
    access.requireReadScope(access.principal.owner);
    const listener = (await this.db.query<ListenerRow>(
      `SELECT * FROM ${this.db.schema}.inbound_listeners WHERE id=$1 AND owner=$2 AND ontology=$3`,
      [id, access.principal.owner, model.document.id], client,
    )).rows[0];
    if (!listener) throw new NotFound('Inbound listener is unavailable');
    access.require(model.document.id, 'ingest_listener' as Permission, `${model.document.id}/listener/${listener.datasource}`);
    return listener;
  }

  async eventPage(access: Access, model: PublishedOntology, raw: unknown) {
    const { listenerId, limit, eventPage } = inboundDeliveriesQuerySchema.parse(raw);
    if (!eventPage) throw new InvalidInput('Missing delivery event page');
    return this.db.withOwner(access.actorOwner, () => this.db.transaction(async client => {
      await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY', [], client);
      const listener = await this.ownedListener(access, model, listenerId, client);
      this.assertActive(listener);
      const s = this.db.schema;
      const ready = await this.db.query(`SELECT 1 FROM pg_attribute
        WHERE attrelid='${s}.inbound_deliveries'::regclass AND attname='delivery_seq'
          AND attidentity='a' AND NOT attisdropped`, [], client);
      if (!ready.rowCount) throw new Conflict('Delivery event pages require a maintenance storage upgrade');
      return readEventPage('inbound_listeners', listener.id, limit, eventPage.cursor, async (from, count) =>
        (await this.db.query<Omit<DeliveryRow, 'error'> & { event_position: string }>(
          `SELECT delivery_seq::text AS event_position, listener_id, owner, delivery_id, payload_digest,
                  index_transaction_id, offset_value::text, state, received_at
             FROM ${s}.inbound_deliveries
            WHERE owner=$1 AND listener_id=$2 AND delivery_seq >= $3::bigint
            ORDER BY delivery_seq LIMIT $4`,
          [listener.owner, listener.id, from, count], client)).rows,
        row => ({
          eventId: row.delivery_id, eventType: 'inbound_delivery',
          payload: {
            listenerId: row.listener_id, deliveryId: row.delivery_id, state: row.state,
            payloadDigest: row.payload_digest, indexTransactionId: row.index_transaction_id,
            offset: row.offset_value, receivedAt: row.received_at.toISOString(),
          },
        }));
    }), { memberAccess: Boolean(access.principal.memberAccess), ontology: model.document.id });
  }

  async deliveries(access: Access, model: PublishedOntology, raw: unknown) {
    const input = deliveryDiagnosticsSchema.parse(raw);
    await this.ownedListener(access, model, input.listenerId);
    return this.db.withOwner(access.actorOwner, async () => {
      const values: unknown[] = [access.principal.owner, input.listenerId];
      let filter = '';
      if (input.state) {
        values.push(input.state);
        filter = ` AND state=$${values.length}`;
      }
      values.push(input.limit);
      const rows = (await this.db.query<DeliveryRow>(
        `SELECT * FROM ${this.db.schema}.inbound_deliveries
          WHERE owner=$1 AND listener_id=$2${filter}
          ORDER BY received_at DESC, delivery_id DESC LIMIT $${values.length}`,
        values,
      )).rows;
      return {
        items: rows.map(row => ({
          listenerId: row.listener_id,
          deliveryId: row.delivery_id,
          payloadDigest: row.payload_digest,
          indexTransactionId: row.index_transaction_id,
          offset: row.offset_value !== null ? Number(row.offset_value) : null,
          state: row.state,
          error: row.error,
          receivedAt: row.received_at instanceof Date ? row.received_at.toISOString() : String(row.received_at),
        })),
      };
    });
  }

  private async externalCredential(
    access: Access, ontology: string, datasource: string, authKind: ListenerRow['auth_kind'],
    ref: string, operation: 'create' | 'deliver',
  ): Promise<string> {
    requireListenerSecret(access, ontology, datasource, authKind, ref);
    try {
      const value = await this.secrets?.get(ref);
      if (typeof value === 'string' && value.trim()) return value;
    } catch {
      // Resolver errors (including synchronous throws) can contain key material.
    }
    if (operation === 'create') throw new Conflict('Listener credential is unavailable');
    throw new Unauthorized('Listener credential is unavailable');
  }

  private async resolveSecret(listener: ListenerRow): Promise<{ secret?: string; hash?: string }> {
    if (listener.secret_ref) {
      const access = await Access.load(this.db, listenerPrincipal(listener), undefined, [listener.ontology]);
      access.requireWriteScope(listener.owner);
      authorizeListener(access, await this.metadata.active(listener.ontology), listener.datasource);
      const resolved = await this.externalCredential(
        access, listener.ontology, listener.datasource, listener.auth_kind, listener.secret_ref, 'deliver',
      );
      return { secret: resolved, hash: sha256Hex(resolved) };
    }
    if (listener.auth_kind === 'hmac_sha256') {
      if (!listener.secret_material) throw new Unauthorized('Listener HMAC credential is unavailable');
      return { secret: openSecret(listener.secret_material) };
    }
    if (!listener.secret_hash) throw new Unauthorized('Listener bearer credential is unavailable');
    return { hash: listener.secret_hash };
  }

  private assertActive(listener: ListenerRow) {
    if (!listener.enabled || listener.revoked_at) throw new Unauthorized('Inbound listener has been revoked');
    const expiresMs = listener.expires_at instanceof Date ? listener.expires_at.getTime() : Date.parse(String(listener.expires_at));
    if (!Number.isFinite(expiresMs) || expiresMs <= Date.now()) throw new Unauthorized('Inbound listener has expired');
  }

  private async verifyAuth(listener: ListenerRow, headers: Record<string, string | string[] | undefined>, rawBody: Buffer) {
    this.assertActive(listener);
    const creds = await this.resolveSecret(listener);
    if (listener.auth_kind === 'hmac_sha256') {
      const rawTs = foundryHeader(headers, 'timestamp');
      const sigHeader = foundryHeader(headers, 'signature');
      const deliveryId = foundryHeader(headers, 'delivery-id')?.trim();
      if (!rawTs || !sigHeader || !deliveryId || deliveryId.length > 200) {
        throw new Unauthorized('Webhook signature, timestamp, and delivery-id headers are required');
      }
      const tsMs = parseWebhookTimestamp(rawTs);
      if (Math.abs(Date.now() - tsMs) > replayWindowMs) {
        throw new Unauthorized('Webhook timestamp is outside the 5-minute replay window');
      }
      const match = /^sha256=([0-9a-f]{64})$/i.exec(sigHeader.trim());
      if (!match) throw new Unauthorized('Webhook signature must use sha256=<hex>');
      const expected = createHmac('sha256', creds.secret!)
        .update(rawTs, 'utf8')
        .update('.')
        .update(deliveryId, 'utf8')
        .update('.')
        .update(rawBody)
        .digest('hex');
      if (!constantTimeHexEqual(match[1]!, expected)) throw new Unauthorized('Invalid webhook signature');
      return;
    }
    const authHeader = headerString(headers, 'authorization');
    const token = /^Bearer (\S+)$/.exec(authHeader ?? '')?.[1];
    if (!token) throw new Unauthorized('Listener bearer token is required');
    if (!constantTimeHexEqual(sha256Hex(token), creds.hash!)) throw new Unauthorized('Invalid listener bearer token');
  }

  async deliver(
    listenerId: string,
    headers: Record<string, string | string[] | undefined>,
    rawBody: Buffer,
    signal: AbortSignal = AbortSignal.timeout(30_000),
  ): Promise<{
    status: 202 | 422;
    body: {
      deliveryId: string;
      state: 'enqueued' | 'dead_letter';
      duplicate: boolean;
      indexTransactionId?: string | null;
      offset?: number | null;
      error?: string | null;
    };
  }> {
    if (!z.uuid().safeParse(listenerId).success) throw new NotFound('Inbound listener is unavailable');
    if (rawBody.byteLength > maxPayloadBytes) throw new InvalidInput('Webhook payload exceeds the 2MB limit');
    const listener = (await this.db.query<ListenerRow>(
      `SELECT * FROM ${this.db.schema}.inbound_listeners WHERE id=$1`,
      [listenerId],
    )).rows[0];
    if (!listener) throw new NotFound('Inbound listener is unavailable');

    await this.verifyAuth(listener, headers, rawBody);
    await takeListenerToken(this.db, listener.id, listener.rate_limit);

    const deliveryId = foundryHeader(headers, 'delivery-id')?.trim();
    if (!deliveryId || deliveryId.length > 200) throw new InvalidInput('x-foundry-delivery-id (or x-eigos-delivery-id) header is required');
    const payloadDigest = sha256Hex(rawBody);

    const actorOwner = listenerActorOwner(listener);
    return this.db.withOwner(actorOwner, async () => {
      const model = await this.metadata.active(listener.ontology);
      const access = await Access.load(this.db, listenerPrincipal(listener), undefined, [listener.ontology]);
      access.requireWriteScope(listener.owner);
      authorizeListener(access, model, listener.datasource);
      // Retain the binding on the Access refreshed by Indexing before enqueueing.
      if (listener.secret_ref) requireListenerSecret(access, listener.ontology, listener.datasource, listener.auth_kind, listener.secret_ref);
      if (listener.normalizer_function) validateNormalizer(access, model, listener.normalizer_function);

      // Fast-path idempotency check before invoking normalizer.
      const existing = (await this.db.query<DeliveryRow>(
        `SELECT * FROM ${this.db.schema}.inbound_deliveries WHERE owner=$1 AND listener_id=$2 AND delivery_id=$3`,
        [listener.owner, listener.id, deliveryId],
      )).rows[0];
      if (existing) {
        if (existing.payload_digest !== payloadDigest) throw new Conflict('Delivery ID already exists with a different payload');
        return {
          status: existing.state === 'dead_letter' ? 422 : 202,
          body: {
            deliveryId,
            state: existing.state === 'dead_letter' ? 'dead_letter' : 'enqueued',
            duplicate: true,
            indexTransactionId: existing.index_transaction_id,
            offset: existing.offset_value !== null ? Number(existing.offset_value) : null,
            ...(existing.error ? { error: existing.error } : {}),
          },
        };
      }

      let parsedRaw: unknown;
      try {
        parsedRaw = JSON.parse(rawBody.toString('utf8'));
      } catch {
        throw new InvalidInput('Webhook body must be valid JSON');
      }

      // Both paths take this row lock BEFORE assigning the delivery identity. A later
      // sequence for the same listener can never commit ahead of an earlier one.
      const lockListener = async (client: Sql) => {
        const current = (await this.db.query<ListenerRow>(
          `SELECT * FROM ${this.db.schema}.inbound_listeners WHERE id=$1 FOR UPDATE`,
          [listener.id], client,
        )).rows[0];
        if (!current) throw new Unauthorized('Inbound listener is unavailable');
        this.assertActive(current);
        if (!isDeepStrictEqual(current, listener)) throw new Unauthorized('Inbound listener configuration changed');
        await access.refresh(client);
        access.requireWriteScope(listener.owner);
        return current;
      };
      const deadLetter = async (reason: string) => {
        const safeError = reason.slice(0, 500);
        await this.db.transaction(async client => {
          await lockListener(client);
          await this.db.query(
            `INSERT INTO ${this.db.schema}.inbound_deliveries(listener_id,owner,delivery_id,payload_digest,state,error)
              VALUES($1,$2,$3,$4,'dead_letter',$5)
              ON CONFLICT (listener_id,delivery_id) DO NOTHING`,
            [listener.id, listener.owner, deliveryId, payloadDigest, safeError], client,
          );
        });
        return {
          status: 422 as const,
          body: { deliveryId, state: 'dead_letter' as const, duplicate: false, error: safeError },
        };
      };

      let normalized: z.output<typeof normalizedPayloadSchema>;
      try {
        let candidate: unknown = parsedRaw;
        if (listener.normalizer_function) {
          if (!this.functions) throw new Error('Function runtime is unavailable for inbound normalizer');
          const fn = model.functions.get(listener.normalizer_function)!;
          const payloadArg = parsedRaw && typeof parsedRaw === 'object' && !Array.isArray(parsedRaw)
            ? (parsedRaw as Record<string, unknown>)
            : { payload: parsedRaw };
          if (fn.implementation) {
            candidate = await this.functions.formatWebhook(model, listener.normalizer_function, payloadArg, access, signal);
          } else {
            // Pure JS inbound normalizers must not read live Ontology objects (prevents leaking marked/classified rows into indexed output).
            const deniedObjects = new Proxy({} as Objects, {
              get: (_target, prop) => {
                if (prop === 'access') return access;
                if (prop === 'model') return model;
                if (prop === 'owner') return listener.owner;
                return () => {
                  throw new PermissionDenied('Inbound listener normalizers cannot read live Ontology objects');
                };
              },
            });
            candidate = await this.functions.invoke(model, listener.normalizer_function, payloadArg, {
              principal: access.principal,
              objects: deniedObjects,
              signal,
            });
          }
        }
        normalized = normalizedPayloadSchema.parse(candidate);
      } catch (error) {
        if (error instanceof PermissionDenied) throw error;
        return deadLetter(error instanceof Error ? error.message : 'Inbound normalization failed');
      }

      const observedAt = normalized.observedAt ?? new Date().toISOString();
      try {
        return await this.db.transaction(async client => {
          await this.db.setOwner(client, actorOwner);
          await this.db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))', [
            this.db.lockKey('inbound-delivery', listener.id, deliveryId),
          ], client);
          // The revoke UPDATE conflicts with this lock until enqueue commits.
          // Never hold it during external secret resolution or normalization.
          const current = await lockListener(client);
          // Re-check inside transaction for concurrent duplicate delivery safety.
          const raced = (await this.db.query<DeliveryRow>(
            `SELECT * FROM ${this.db.schema}.inbound_deliveries WHERE owner=$1 AND listener_id=$2 AND delivery_id=$3 FOR UPDATE`,
            [listener.owner, listener.id, deliveryId],
            client,
          )).rows[0];
          if (raced) {
            if (raced.payload_digest !== payloadDigest) throw new Conflict('Delivery ID already exists with a different payload');
            return {
              status: raced.state === 'dead_letter' ? (422 as const) : (202 as const),
              body: {
                deliveryId,
                state: raced.state === 'dead_letter' ? ('dead_letter' as const) : ('enqueued' as const),
                duplicate: true,
                indexTransactionId: raced.index_transaction_id,
                offset: raced.offset_value !== null ? Number(raced.offset_value) : null,
                ...(raced.error ? { error: raced.error } : {}),
              },
            };
          }
          this.assertActive(current);
          const receipt = await this.indexing.submitNext(
            access,
            model,
            {
              source: listener.datasource,
              stream: listener.stream,
              mode: 'stream',
              observedAt,
              rows: normalized.rows,
              deleted: normalized.deleted,
            },
            { client, provenance: 'inbound_listener' },
          );
          await this.db.query(
            `INSERT INTO ${this.db.schema}.inbound_deliveries(listener_id,owner,delivery_id,payload_digest,index_transaction_id,offset_value,state)
              VALUES($1,$2,$3,$4,$5,$6,'enqueued')`,
            [listener.id, listener.owner, deliveryId, payloadDigest, receipt.id, receipt.offset],
            client,
          );
          this.assertActive(current);
          return {
            status: 202 as const,
            body: {
              deliveryId,
              state: 'enqueued' as const,
              duplicate: false,
              indexTransactionId: receipt.id,
              offset: receipt.offset,
            },
          };
        });
      } catch (error) {
        const isDeterministicPayloadError =
          error instanceof InvalidInput
          || error instanceof z.ZodError
          || (error instanceof Conflict
            && !error.message.includes('Delivery ID')
            && !error.message.includes('publication changed'));
        if (!isDeterministicPayloadError) throw error;
        // Row validation / mapping errors dead-letter cleanly without blocking subsequent valid stream events.
        return deadLetter(error instanceof Error ? error.message : 'Inbound mapping failed');
      }
    });
  }

  /**
   * Palantir Stream Proxy equivalent: authenticated OAuth/Bearer producers push batches without
   * managing monotonic offsets externally, with idempotency keyed by `(owner, ontology, source, stream, batchId)`.
   */
  async submitStreamBatch(access: Access, model: PublishedOntology, raw: unknown) {
    if (model.scenario) throw new Conflict('Stream proxy requires a live publication');
    const parsed = streamBatchSchema.parse(raw);
    const { batchId, ...streamInput } = parsed;
    const payloadDigest = digest(streamInput);
    access.requireWriteScope(access.principal.owner);
    return this.db.withOwner(access.actorOwner, () =>
      this.db.transaction(async client => {
        await this.db.setOwner(client, access.actorOwner);
        await this.db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))', [
          this.db.lockKey('stream-batch', access.principal.owner, model.document.id, streamInput.source, streamInput.stream, batchId),
        ], client);
        await access.refresh(client);
        access.requireWriteScope(access.principal.owner);
        const existing = (await this.db.query<{ payload_digest: string; index_transaction_id: string; offset_value: string }>(
          `SELECT payload_digest, index_transaction_id, offset_value::text FROM ${this.db.schema}.inbound_stream_batches
            WHERE owner=$1 AND ontology=$2 AND source=$3 AND stream=$4 AND batch_id=$5 FOR UPDATE`,
          [access.principal.owner, model.document.id, streamInput.source, streamInput.stream, batchId],
          client,
        )).rows[0];
        if (existing) {
          if (existing.payload_digest !== payloadDigest) throw new Conflict('Stream batchId already exists with a different payload');
          return {
            id: existing.index_transaction_id,
            batchId,
            offset: Number(existing.offset_value),
            duplicate: true,
            provenance: 'stream_proxy',
          };
        }
        const receipt = await this.indexing.submitNext(access, model, streamInput, { client, provenance: 'stream_proxy' });
        await this.db.query(
          `INSERT INTO ${this.db.schema}.inbound_stream_batches(owner,ontology,source,stream,batch_id,payload_digest,index_transaction_id,offset_value)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8)`,
          [access.principal.owner, model.document.id, streamInput.source, streamInput.stream, batchId, payloadDigest, receipt.id, receipt.offset],
          client,
        );
        return {
          id: receipt.id,
          batchId,
          offset: receipt.offset,
          duplicate: false,
          provenance: 'stream_proxy',
        };
      }),
    );
  }
}
