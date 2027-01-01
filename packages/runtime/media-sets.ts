import { createHash, randomUUID } from 'node:crypto';
import { z } from 'zod';
import { Conflict, InvalidInput, LimitExceededError, NotFound } from '../core/identity.js';
import {
  classificationSchema,
  combineClassification,
  type Classification,
} from '../ontology/classification.js';
import { extractMediaRefs, type MediaRef } from '../ontology/media.js';
import type { Access } from './access.js';
import type { Database, OwnerSessionOptions, Sql } from './database.js';
import type { PublishedOntology } from './published-ontology.js';
import {
  SHARED_PUBLIC_SCOPE,
  orgScopeOwner,
  organizationIdSchema,
  parseOrgScopeOwner,
} from './organizations.js';

/**
 * Palantir Foundry Media Sets: tenant-isolated, owner-scoped content-addressed binary storage
 * with transactional item commit lifecycle, MIME allowlist & byte limit enforcement, CBAC
 * classification inheritance, live object reference protection, and orphan blob garbage collection.
 */

export const MEDIA_SET_TABLES = ['media_sets', 'media_blobs', 'media_items'] as const;
export const DEFAULT_MAX_MEDIA_ITEM_BYTES = 10_485_760;
export const MAX_MEDIA_ITEM_BYTES = 104_857_600;
export const MEDIA_SET_RID_PREFIX = 'ri.foundry.main.media-set.';
export const MEDIA_ITEM_RID_PREFIX = 'ri.foundry.main.media-item.';

const MAX_METADATA_JSON_BYTES = 65_536;
const MIME_TYPE_PATTERN = /^[a-z0-9][a-z0-9!#$&^_.+-]*\/[a-z0-9][a-z0-9!#$&^_.+-]*$/i;
const MIME_ALLOWLIST_PATTERN = /^(?:\*\/\*|[a-z0-9][a-z0-9!#$&^_.+-]*\/(?:\*|[a-z0-9][a-z0-9!#$&^_.+-]*))$/i;
const SHA256_PATTERN = /^[0-9a-f]{64}$/;

export function isSafeFilename(name: string): boolean {
  if (name.length === 0 || name.length > 255) return false;
  if (name.trim().length === 0) return false;
  if (name === '.' || name === '..') return false;
  if (name.includes('/') || name.includes('\\') || /[\u0000-\u001f\u007f]/.test(name)) return false;
  return true;
}

const mediaSetApiNameSchema = z
  .string()
  .regex(
    /^[A-Za-z][A-Za-z0-9_-]{0,79}$/,
    'Media set API name must start with a letter and contain 1..80 alphanumeric, underscore, or hyphen characters',
  );

const mediaSetRidSchema = z.string().trim().min(1).max(200);
const mediaItemRidSchema = z.string().trim().min(1).max(200);

const mimeAllowlistEntrySchema = z
  .string()
  .trim()
  .min(1)
  .max(200)
  .refine(value => MIME_ALLOWLIST_PATTERN.test(value), 'Invalid MIME type allowlist pattern');

const concreteMimeTypeSchema = z
  .string()
  .trim()
  .min(1)
  .max(200)
  .refine(value => MIME_TYPE_PATTERN.test(value), 'Invalid concrete MIME type');

const safeFilenameSchema = z
  .string()
  .min(1)
  .max(255)
  .refine(isSafeFilename, 'Filename must not contain path separators, control characters, or traversal segments');

const binaryContentSchema = z
  .unknown()
  .refine(
    (value): value is Uint8Array | undefined => value === undefined || value instanceof Uint8Array,
    'Content must be a Buffer or Uint8Array',
  );

export const createMediaSetSchema = z
  .strictObject({
    apiName: mediaSetApiNameSchema,
    displayName: z.string().trim().min(1).max(200).optional(),
    description: z.string().trim().max(2000).optional(),
    allowedMimeTypes: z.array(mimeAllowlistEntrySchema).max(100).default([]),
    maxItemBytes: z.number().int().min(1).max(MAX_MEDIA_ITEM_BYTES).default(DEFAULT_MAX_MEDIA_ITEM_BYTES),
    classification: classificationSchema.optional(),
    organizationId: organizationIdSchema.optional(),
    shared: z.boolean().optional(),
  })
  .refine(
    input => !(input.organizationId && input.shared),
    'Cannot specify both organizationId and shared for a media set',
  );

export const getMediaSetSchema = z
  .strictObject({
    mediaSetRid: mediaSetRidSchema.optional(),
    apiName: mediaSetApiNameSchema.optional(),
  })
  .refine(input => Boolean(input.mediaSetRid || input.apiName), 'Either mediaSetRid or apiName is required');

export const uploadMediaItemSchema = z
  .strictObject({
    mediaSetRid: mediaSetRidSchema,
    filename: safeFilenameSchema.optional(),
    mimeType: concreteMimeTypeSchema,
    contentBase64: z.string().optional(),
    content: binaryContentSchema.optional(),
    sha256: z.string().regex(SHA256_PATTERN, 'SHA-256 digest must be 64 lowercase hexadecimal characters').optional(),
    classification: classificationSchema.optional(),
    metadata: z.record(z.string(), z.unknown()).default({}),
    commit: z.boolean().default(true),
  })
  .refine(
    input => (input.contentBase64 !== undefined) !== (input.content !== undefined),
    'Exactly one of contentBase64 or content is required',
  );

export const commitMediaItemSchema = z.strictObject({
  mediaSetRid: mediaSetRidSchema,
  mediaItemRid: mediaItemRidSchema,
});

export const getMediaItemSchema = z.strictObject({
  mediaSetRid: mediaSetRidSchema,
  mediaItemRid: mediaItemRidSchema,
  includeContent: z.boolean().default(true),
});

export const listMediaItemsSchema = z.strictObject({
  mediaSetRid: mediaSetRidSchema,
  includeUncommitted: z.boolean().default(false),
  limit: z.number().int().min(1).max(100).default(50),
  cursor: z.string().min(1).max(512).optional(),
});

export const deleteMediaItemSchema = z.strictObject({
  mediaSetRid: mediaSetRidSchema,
  mediaItemRid: mediaItemRidSchema,
  force: z.boolean().default(false),
});

export type MediaItemState = 'open' | 'committed' | 'aborted';

export interface MediaSet {
  rid: string;
  ontology: string;
  apiName: string;
  owner: string;
  displayName: string | null;
  description: string | null;
  allowedMimeTypes: string[];
  maxItemBytes: number;
  classification?: Classification;
  organizationId?: string;
  shared?: boolean;
  createdBy: string;
  createdAt: string;
}

export interface MediaItem {
  rid: string;
  mediaSetRid: string;
  ontology: string;
  owner: string;
  filename: string | null;
  mimeType: string;
  sha256: string;
  byteSize: number;
  state: MediaItemState;
  classification?: Classification;
  metadata: Record<string, unknown>;
  createdBy: string;
  createdAt: string;
  committedAt: string | null;
}

export interface UploadMediaItemResult {
  item: MediaItem;
  mediaRef: MediaRef;
}

export interface CommitMediaItemResult {
  item: MediaItem;
  mediaRef: MediaRef;
}

export interface GetMediaItemResult {
  item: MediaItem;
  mediaRef: MediaRef;
  contentBase64?: string;
  content?: Buffer;
}

export interface ListMediaSetsResult {
  items: MediaSet[];
}

export interface ListMediaItemsResult {
  items: MediaItem[];
  cursor?: string;
}

export interface DeleteMediaItemResult {
  deleted: true;
  mediaSetRid: string;
  mediaItemRid: string;
  blobGarbageCollected: boolean;
}

export const MEDIA_SET_INDEXES: readonly { name: string; table: string; definition: string }[] = [
  {
    name: 'media_sets_ontology_owner',
    table: 'media_sets',
    definition: '(ontology, owner)',
  },
  {
    name: 'media_items_ontology_owner',
    table: 'media_items',
    definition: '(ontology, owner)',
  },
  {
    name: 'media_items_set_state_created',
    table: 'media_items',
    definition: '(media_set_rid, state, created_at DESC, rid DESC)',
  },
  {
    name: 'media_items_owner_sha256',
    table: 'media_items',
    definition: '(owner, sha256)',
  },
];

/** Online-safe table-only DDL (pair with `MEDIA_SET_INDEXES` + `createIndexConcurrently` in online upgrades). */
export function mediaSetTableDdl(schema: string): string {
  const s = schema;
  return `
    CREATE TABLE IF NOT EXISTS ${s}.media_sets (
      rid text PRIMARY KEY,
      ontology text NOT NULL,
      api_name text NOT NULL,
      owner text NOT NULL,
      display_name text,
      description text,
      allowed_mime_types jsonb NOT NULL DEFAULT '[]'::jsonb,
      max_item_bytes bigint NOT NULL DEFAULT 10485760,
      classification jsonb,
      created_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      UNIQUE(ontology, owner, api_name)
    );

    CREATE TABLE IF NOT EXISTS ${s}.media_blobs (
      owner text NOT NULL,
      sha256 text NOT NULL,
      byte_size bigint NOT NULL,
      content bytea NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY(owner, sha256)
    );

    CREATE TABLE IF NOT EXISTS ${s}.media_items (
      rid text PRIMARY KEY,
      media_set_rid text NOT NULL REFERENCES ${s}.media_sets(rid) ON DELETE CASCADE,
      ontology text NOT NULL,
      owner text NOT NULL,
      filename text,
      mime_type text NOT NULL,
      sha256 text NOT NULL,
      byte_size bigint NOT NULL,
      state text NOT NULL CHECK(state IN ('open','committed','aborted')),
      classification jsonb,
      metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
      created_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      committed_at timestamptz,
      FOREIGN KEY(owner, sha256) REFERENCES ${s}.media_blobs(owner, sha256)
    );
  `;
}

export function mediaSetDdl(schema: string): string {
  const s = schema;
  const indexes = MEDIA_SET_INDEXES
    .map(index => `CREATE INDEX IF NOT EXISTS ${index.name} ON ${s}.${index.table} ${index.definition};`)
    .join('\n    ');
  return `${mediaSetTableDdl(s)}
    ${indexes}
  `;
}

export async function initializeMediaSets(db: Database): Promise<void> {
  await db.query(mediaSetDdl(db.schema));
}

type MediaSetRow = {
  rid: string;
  ontology: string;
  api_name: string;
  owner: string;
  display_name: string | null;
  description: string | null;
  allowed_mime_types: unknown;
  max_item_bytes: string | number;
  classification: unknown;
  created_by: string;
  created_at: Date | string;
};

type MediaItemRow = {
  rid: string;
  media_set_rid: string;
  ontology: string;
  owner: string;
  filename: string | null;
  mime_type: string;
  sha256: string;
  byte_size: string | number;
  state: MediaItemState;
  classification: unknown;
  metadata: unknown;
  created_by: string;
  created_at: Date | string;
  committed_at: Date | string | null;
};

type MediaItemListRow = MediaItemRow & {
  cursor_ts: string;
};

type MediaItemWithSetRow = MediaItemRow & {
  set_classification: unknown;
  content?: Buffer | Uint8Array;
};

const listCursorSchema = z.strictObject({
  ts: z.iso.datetime({ offset: true }),
  rid: mediaItemRidSchema,
});

const toIso = (value: Date | string): string =>
  value instanceof Date ? value.toISOString() : new Date(value).toISOString();

function parseStoredClassification(value: unknown): Classification | undefined {
  if (value === null || value === undefined) return undefined;
  return classificationSchema.parse(value);
}

function parseAllowedMimeTypes(value: unknown): string[] {
  if (!Array.isArray(value)) return [];
  return value.filter((item): item is string => typeof item === 'string');
}

function parseMetadata(value: unknown): Record<string, unknown> {
  if (value !== null && typeof value === 'object' && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  return {};
}

function formatMediaSet(row: MediaSetRow): MediaSet {
  const classification = parseStoredClassification(row.classification);
  const organizationId = parseOrgScopeOwner(row.owner);
  return {
    rid: row.rid,
    ontology: row.ontology,
    apiName: row.api_name,
    owner: row.owner,
    displayName: row.display_name,
    description: row.description,
    allowedMimeTypes: parseAllowedMimeTypes(row.allowed_mime_types),
    maxItemBytes: Number(row.max_item_bytes),
    ...(classification ? { classification } : {}),
    ...(organizationId ? { organizationId } : {}),
    ...(row.owner === SHARED_PUBLIC_SCOPE ? { shared: true } : {}),
    createdBy: row.created_by,
    createdAt: toIso(row.created_at),
  };
}

function formatMediaItem(row: MediaItemRow): MediaItem {
  const classification = parseStoredClassification(row.classification);
  return {
    rid: row.rid,
    mediaSetRid: row.media_set_rid,
    ontology: row.ontology,
    owner: row.owner,
    filename: row.filename,
    mimeType: row.mime_type,
    sha256: row.sha256,
    byteSize: Number(row.byte_size),
    state: row.state,
    ...(classification ? { classification } : {}),
    metadata: parseMetadata(row.metadata),
    createdBy: row.created_by,
    createdAt: toIso(row.created_at),
    committedAt: row.committed_at === null ? null : toIso(row.committed_at),
  };
}

function toMediaRef(item: MediaItem): MediaRef {
  return {
    mediaSetRid: item.mediaSetRid,
    mediaItemRid: item.rid,
    mimeType: item.mimeType,
    sha256: item.sha256,
    byteSize: item.byteSize,
    ...(item.filename !== null ? { filename: item.filename } : {}),
  };
}

function mimeMatchesAllowlist(mimeType: string, allowed: readonly string[]): boolean {
  if (!allowed.length) return true;
  const normalized = mimeType.toLowerCase();
  for (const rawPattern of allowed) {
    const pattern = rawPattern.toLowerCase();
    if (pattern === '*/*') return true;
    if (pattern.endsWith('/*')) {
      const prefix = pattern.slice(0, -1); // retains trailing '/'
      if (normalized.startsWith(prefix)) return true;
    } else if (pattern === normalized) {
      return true;
    }
  }
  return false;
}

function decodeStrictBase64(encoded: string, maxBytes: number): Buffer {
  const cleaned = encoded.replace(/[\r\n\s]+/g, '');
  if (cleaned.length === 0) return Buffer.alloc(0);
  if (cleaned.length % 4 !== 0 || !/^[A-Za-z0-9+/]+={0,2}$/.test(cleaned)) {
    throw new InvalidInput('Invalid base64 media content');
  }
  const padding = cleaned.endsWith('==') ? 2 : cleaned.endsWith('=') ? 1 : 0;
  const estimatedBytes = (cleaned.length / 4) * 3 - padding;
  if (estimatedBytes > maxBytes) {
    throw new LimitExceededError(`Media item size (${estimatedBytes} bytes) exceeds maximum limit (${maxBytes} bytes)`, {
      details: { byteSize: estimatedBytes, maxItemBytes: maxBytes },
    });
  }
  const buf = Buffer.from(cleaned, 'base64');
  if (buf.toString('base64') !== cleaned) {
    throw new InvalidInput('Invalid base64 media content');
  }
  return buf;
}

function encodeCursor(ts: string, rid: string): string {
  return Buffer.from(JSON.stringify({ ts, rid }), 'utf8').toString('base64url');
}

function decodeCursor(token: string): { ts: string; rid: string } {
  try {
    const raw = JSON.parse(Buffer.from(token, 'base64url').toString('utf8'));
    return listCursorSchema.parse(raw);
  } catch {
    throw new InvalidInput('Invalid media items cursor');
  }
}

export class MediaSets {
  constructor(private readonly db: Database) {}

  private sessionOptions(access: Access, model: PublishedOntology): OwnerSessionOptions {
    return {
      memberAccess: Boolean(access.principal.memberAccess),
      ontology: model.document.id,
    };
  }

  private withAccessOwner<T>(access: Access, model: PublishedOntology, operation: () => Promise<T>): Promise<T> {
    return this.db.withOwner(access.actorOwner, operation, this.sessionOptions(access, model));
  }

  private async setAccessOwner(client: Sql, access: Access, model: PublishedOntology): Promise<void> {
    await this.db.setOwner(client, access.actorOwner, this.sessionOptions(access, model));
  }

  async createMediaSet(access: Access, model: PublishedOntology, raw: unknown): Promise<MediaSet> {
    if (model.scenario) throw new Conflict('Media set creation requires a live publication');
    const input = createMediaSetSchema.parse(raw);
    await access.refresh();
    access.require(model.document.id, 'view_definition', model.document.id);

    const targetOwner = input.shared
      ? SHARED_PUBLIC_SCOPE
      : input.organizationId
        ? orgScopeOwner(input.organizationId)
        : access.principal.owner;
    access.requireWriteScope(targetOwner, model.document.id);

    const effectiveCls = combineClassification(model.document.classification, input.classification);
    access.requireDataClassification(effectiveCls);

    const allowedMimeTypes = [...new Set(input.allowedMimeTypes.map(entry => entry.trim().toLowerCase()))];
    const rid = `${MEDIA_SET_RID_PREFIX}${randomUUID()}`;
    const s = this.db.schema;

    return this.withAccessOwner(access, model, () =>
      this.db.transaction(async client => {
        await this.setAccessOwner(client, access, model);
        await access.refresh(client);
        access.require(model.document.id, 'view_definition', model.document.id);
        access.requireWriteScope(targetOwner, model.document.id);
        access.requireDataClassification(effectiveCls);

        const { rows } = await this.db.query<MediaSetRow>(
          `INSERT INTO ${s}.media_sets (
             rid, ontology, api_name, owner, display_name, description,
             allowed_mime_types, max_item_bytes, classification, created_by
           )
           VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8::bigint, $9::jsonb, $10)
           ON CONFLICT (ontology, owner, api_name) DO NOTHING
           RETURNING rid, ontology, api_name, owner, display_name, description,
                     allowed_mime_types, max_item_bytes, classification, created_by, created_at`,
          [
            rid,
            model.document.id,
            input.apiName,
            targetOwner,
            input.displayName ?? null,
            input.description ?? null,
            JSON.stringify(allowedMimeTypes),
            input.maxItemBytes,
            input.classification ? JSON.stringify(input.classification) : null,
            access.actorOwner,
          ],
          client,
        );
        const created = rows[0];
        if (!created) {
          throw new Conflict(`Media set ${input.apiName} already exists in scope ${targetOwner}`);
        }
        this.db.recordTouchedScope(client, targetOwner);
        return formatMediaSet(created);
      }),
    );
  }

  async listMediaSets(access: Access, model: PublishedOntology, _raw?: unknown): Promise<ListMediaSetsResult> {
    await access.refresh();
    access.require(model.document.id, 'view_definition', model.document.id);
    if (model.document.classification && !access.canSeeModelData(model.document.classification)) {
      return { items: [] };
    }
    const scopes = [...access.readableScopes];
    if (!scopes.length) return { items: [] };

    const s = this.db.schema;
    return this.withAccessOwner(access, model, async () => {
      const values: unknown[] = [model.document.id, scopes];
      const clsPred = access.dataClassificationSql(values, 'classification');
      const { rows } = await this.db.query<MediaSetRow>(
        `SELECT rid, ontology, api_name, owner, display_name, description,
                allowed_mime_types, max_item_bytes, classification, created_by, created_at
         FROM ${s}.media_sets
         WHERE ontology = $1
           AND owner = ANY($2::text[])
           AND (classification IS NULL OR ${clsPred})
         ORDER BY created_at DESC, rid DESC`,
        values,
      );
      const items: MediaSet[] = [];
      for (const row of rows) {
        const setCls = parseStoredClassification(row.classification);
        const combined = combineClassification(model.document.classification, setCls);
        if (!access.canSeeModelData(combined)) continue;
        access.observeClassification(combined);
        items.push(formatMediaSet(row));
      }
      return { items };
    });
  }

  async getMediaSet(access: Access, model: PublishedOntology, raw: unknown): Promise<MediaSet> {
    const input = getMediaSetSchema.parse(raw);
    await access.refresh();
    access.require(model.document.id, 'view_definition', model.document.id);
    const scopes = [...access.readableScopes];
    if (!scopes.length) throw new NotFound('Media set is unavailable');

    const s = this.db.schema;
    return this.withAccessOwner(access, model, async () => {
      const values: unknown[] = [model.document.id, scopes, access.principal.owner, access.actorOwner];
      const clauses = ['ontology = $1', 'owner = ANY($2::text[])'];
      if (input.mediaSetRid) {
        values.push(input.mediaSetRid);
        clauses.push(`rid = $${values.length}`);
      }
      if (input.apiName) {
        values.push(input.apiName);
        clauses.push(`api_name = $${values.length}`);
      }
      const { rows } = await this.db.query<MediaSetRow>(
        `SELECT rid, ontology, api_name, owner, display_name, description,
                allowed_mime_types, max_item_bytes, classification, created_by, created_at
         FROM ${s}.media_sets
         WHERE ${clauses.join(' AND ')}
         ORDER BY
           CASE
             WHEN owner = $3 THEN 0
             WHEN owner = $4 THEN 1
             WHEN owner LIKE 'org:%' THEN 2
             ELSE 3
           END,
           owner ASC,
           created_at DESC,
           rid DESC
         LIMIT 1`,
        values,
      );
      const row = rows[0];
      if (!row) throw new NotFound('Media set is unavailable');
      const combined = combineClassification(model.document.classification, parseStoredClassification(row.classification));
      access.requireDataClassification(combined);
      return formatMediaSet(row);
    });
  }

  async uploadMediaItem(access: Access, model: PublishedOntology, raw: unknown): Promise<UploadMediaItemResult> {
    if (model.scenario) throw new Conflict('Media item upload requires a live publication');
    const input = uploadMediaItemSchema.parse(raw);

    const normalizedMimeType = input.mimeType.trim().toLowerCase();
    const bytes = input.content !== undefined
      ? (Buffer.isBuffer(input.content)
        ? input.content
        : Buffer.from(input.content.buffer, input.content.byteOffset, input.content.byteLength))
      : decodeStrictBase64(input.contentBase64!, MAX_MEDIA_ITEM_BYTES);

    if (bytes.byteLength > MAX_MEDIA_ITEM_BYTES) {
      throw new LimitExceededError(
        `Media item size (${bytes.byteLength} bytes) exceeds maximum limit (${MAX_MEDIA_ITEM_BYTES} bytes)`,
        { details: { byteSize: bytes.byteLength, maxItemBytes: MAX_MEDIA_ITEM_BYTES } },
      );
    }

    const metadataJson = JSON.stringify(input.metadata);
    if (Buffer.byteLength(metadataJson, 'utf8') > MAX_METADATA_JSON_BYTES) {
      throw new InvalidInput(`Media item metadata exceeds maximum size of ${MAX_METADATA_JSON_BYTES} bytes`);
    }

    const actualSha256 = createHash('sha256').update(bytes).digest('hex');
    if (input.sha256 !== undefined && input.sha256 !== actualSha256) {
      throw new InvalidInput('Uploaded media content SHA-256 does not match declared sha256');
    }

    await access.refresh();
    access.require(model.document.id, 'view_definition', model.document.id);

    const s = this.db.schema;
    return this.withAccessOwner(access, model, () =>
      this.db.transaction(async client => {
        await this.setAccessOwner(client, access, model);
        await access.refresh(client);
        access.require(model.document.id, 'view_definition', model.document.id);

        const scopes = [...access.readableScopes];
        const setRow = (
          await this.db.query<MediaSetRow>(
            `SELECT rid, ontology, api_name, owner, display_name, description,
                    allowed_mime_types, max_item_bytes, classification, created_by, created_at
             FROM ${s}.media_sets
             WHERE rid = $1 AND ontology = $2 AND owner = ANY($3::text[])`,
            [input.mediaSetRid, model.document.id, scopes],
            client,
          )
        ).rows[0];
        if (!setRow) throw new NotFound('Media set is unavailable');

        access.requireWriteScope(setRow.owner, model.document.id);

        const setCls = parseStoredClassification(setRow.classification);
        const combinedCls = combineClassification(model.document.classification, setCls, input.classification);
        access.requireDataClassification(combinedCls);

        const allowedMimeTypes = parseAllowedMimeTypes(setRow.allowed_mime_types);
        if (!mimeMatchesAllowlist(normalizedMimeType, allowedMimeTypes)) {
          throw new InvalidInput(`MIME type "${normalizedMimeType}" is not allowed in media set ${setRow.api_name}`);
        }

        const maxItemBytes = Number(setRow.max_item_bytes);
        if (bytes.byteLength > maxItemBytes) {
          throw new LimitExceededError(
            `Media item size (${bytes.byteLength} bytes) exceeds media set limit (${maxItemBytes} bytes)`,
            { details: { byteSize: bytes.byteLength, maxItemBytes } },
          );
        }

        // Serialize blob writes against concurrent orphan GC on the same (owner, sha256).
        await this.db.query(
          'SELECT pg_advisory_xact_lock(hashtextextended($1, 0))',
          [this.db.lockKey('media-blob', setRow.owner, actualSha256)],
          client,
        );

        await this.db.query(
          `INSERT INTO ${s}.media_blobs (owner, sha256, byte_size, content)
           VALUES ($1, $2, $3::bigint, $4)
           ON CONFLICT (owner, sha256) DO NOTHING`,
          [setRow.owner, actualSha256, bytes.byteLength, bytes],
          client,
        );

        const itemRid = `${MEDIA_ITEM_RID_PREFIX}${randomUUID()}`;
        const state: MediaItemState = input.commit ? 'committed' : 'open';

        const inserted = (
          await this.db.query<MediaItemRow>(
            `INSERT INTO ${s}.media_items (
               rid, media_set_rid, ontology, owner, filename, mime_type,
               sha256, byte_size, state, classification, metadata,
               created_by, committed_at
             )
             VALUES (
               $1, $2, $3, $4, $5, $6,
               $7, $8::bigint, $9, $10::jsonb, $11::jsonb,
               $12, CASE WHEN $9 = 'committed' THEN now() ELSE NULL END
             )
             RETURNING rid, media_set_rid, ontology, owner, filename, mime_type,
                       sha256, byte_size, state, classification, metadata,
                       created_by, created_at, committed_at`,
            [
              itemRid,
              setRow.rid,
              model.document.id,
              setRow.owner,
              input.filename ?? null,
              normalizedMimeType,
              actualSha256,
              bytes.byteLength,
              state,
              input.classification ? JSON.stringify(input.classification) : null,
              metadataJson,
              access.actorOwner,
            ],
            client,
          )
        ).rows[0]!;

        this.db.recordTouchedScope(client, setRow.owner);
        const item = formatMediaItem(inserted);
        return { item, mediaRef: toMediaRef(item) };
      }),
    );
  }

  async commitMediaItem(access: Access, model: PublishedOntology, raw: unknown): Promise<CommitMediaItemResult> {
    if (model.scenario) throw new Conflict('Media item commit requires a live publication');
    const input = commitMediaItemSchema.parse(raw);
    await access.refresh();
    access.require(model.document.id, 'view_definition', model.document.id);

    const s = this.db.schema;
    return this.withAccessOwner(access, model, () =>
      this.db.transaction(async client => {
        await this.setAccessOwner(client, access, model);
        await access.refresh(client);
        access.require(model.document.id, 'view_definition', model.document.id);

        const scopes = [...access.readableScopes];
        const existing = (
          await this.db.query<MediaItemWithSetRow>(
            `SELECT i.rid, i.media_set_rid, i.ontology, i.owner, i.filename, i.mime_type,
                    i.sha256, i.byte_size, i.state, i.classification, i.metadata,
                    i.created_by, i.created_at, i.committed_at,
                    s.classification AS set_classification
             FROM ${s}.media_items i
             JOIN ${s}.media_sets s
               ON s.rid = i.media_set_rid AND s.ontology = i.ontology AND s.owner = i.owner
             WHERE i.rid = $1 AND i.media_set_rid = $2 AND i.ontology = $3 AND i.owner = ANY($4::text[])
             FOR UPDATE OF i`,
            [input.mediaItemRid, input.mediaSetRid, model.document.id, scopes],
            client,
          )
        ).rows[0];
        if (!existing) throw new NotFound('Media item is unavailable');

        access.requireWriteScope(existing.owner, model.document.id);
        const combinedCls = combineClassification(
          model.document.classification,
          parseStoredClassification(existing.set_classification),
          parseStoredClassification(existing.classification),
        );
        access.requireDataClassification(combinedCls);

        if (existing.state === 'committed') {
          throw new Conflict('Media item is already committed');
        }
        if (existing.state !== 'open') {
          throw new Conflict(`Media item in state "${existing.state}" cannot be committed`);
        }

        const updated = (
          await this.db.query<MediaItemRow>(
            `UPDATE ${s}.media_items
             SET state = 'committed', committed_at = now()
             WHERE rid = $1 AND media_set_rid = $2 AND ontology = $3 AND owner = $4 AND state = 'open'
             RETURNING rid, media_set_rid, ontology, owner, filename, mime_type,
                       sha256, byte_size, state, classification, metadata,
                       created_by, created_at, committed_at`,
            [existing.rid, existing.media_set_rid, existing.ontology, existing.owner],
            client,
          )
        ).rows[0];
        if (!updated) throw new Conflict('Media item state changed concurrently');

        this.db.recordTouchedScope(client, existing.owner);
        const item = formatMediaItem(updated);
        return { item, mediaRef: toMediaRef(item) };
      }),
    );
  }

  async getMediaItem(access: Access, model: PublishedOntology, raw: unknown): Promise<GetMediaItemResult> {
    const input = getMediaItemSchema.parse(raw);
    await access.refresh();
    access.require(model.document.id, 'view_definition', model.document.id);
    const scopes = [...access.readableScopes];
    if (!scopes.length) throw new NotFound('Media item is unavailable');

    const s = this.db.schema;
    return this.withAccessOwner(access, model, async () => {
      const row = (
        await this.db.query<MediaItemWithSetRow>(
          `SELECT i.rid, i.media_set_rid, i.ontology, i.owner, i.filename, i.mime_type,
                  i.sha256, i.byte_size, i.state, i.classification, i.metadata,
                  i.created_by, i.created_at, i.committed_at,
                  s.classification AS set_classification
                  ${input.includeContent ? ', b.content' : ''}
           FROM ${s}.media_items i
           JOIN ${s}.media_sets s
             ON s.rid = i.media_set_rid AND s.ontology = i.ontology AND s.owner = i.owner
           ${input.includeContent ? `JOIN ${s}.media_blobs b ON b.owner = i.owner AND b.sha256 = i.sha256` : ''}
           WHERE i.rid = $1 AND i.media_set_rid = $2 AND i.ontology = $3 AND i.owner = ANY($4::text[])`,
          [input.mediaItemRid, input.mediaSetRid, model.document.id, scopes],
        )
      ).rows[0];
      if (!row) throw new NotFound('Media item is unavailable');

      const combinedCls = combineClassification(
        model.document.classification,
        parseStoredClassification(row.set_classification),
        parseStoredClassification(row.classification),
      );
      access.requireDataClassification(combinedCls);

      const item = formatMediaItem(row);
      const mediaRef = toMediaRef(item);
      if (!input.includeContent) {
        return { item, mediaRef };
      }
      const rawContent = row.content;
      if (rawContent === undefined) {
        throw new NotFound('Media item blob content is unavailable');
      }
      const content = Buffer.isBuffer(rawContent) ? rawContent : Buffer.from(rawContent);
      return {
        item,
        mediaRef,
        contentBase64: content.toString('base64'),
        content,
      };
    });
  }

  async listMediaItems(access: Access, model: PublishedOntology, raw: unknown): Promise<ListMediaItemsResult> {
    const input = listMediaItemsSchema.parse(raw);
    const decodedCursor = input.cursor ? decodeCursor(input.cursor) : undefined;
    await access.refresh();
    access.require(model.document.id, 'view_definition', model.document.id);
    const scopes = [...access.readableScopes];
    if (!scopes.length) throw new NotFound('Media set is unavailable');

    const s = this.db.schema;
    return this.withAccessOwner(access, model, async () => {
      const setRow = (
        await this.db.query<Pick<MediaSetRow, 'rid' | 'ontology' | 'owner' | 'classification'>>(
          `SELECT rid, ontology, owner, classification
           FROM ${s}.media_sets
           WHERE rid = $1 AND ontology = $2 AND owner = ANY($3::text[])`,
          [input.mediaSetRid, model.document.id, scopes],
        )
      ).rows[0];
      if (!setRow) throw new NotFound('Media set is unavailable');

      const setBaseCls = combineClassification(
        model.document.classification,
        parseStoredClassification(setRow.classification),
      );
      access.requireDataClassification(setBaseCls);

      const values: unknown[] = [setRow.rid, model.document.id, setRow.owner];
      const clauses = [
        'i.media_set_rid = $1',
        'i.ontology = $2',
        'i.owner = $3',
        input.includeUncommitted ? `i.state IN ('committed', 'open')` : `i.state = 'committed'`,
      ];
      const clsPred = access.dataClassificationSql(values, 'i.classification');
      clauses.push(`(i.classification IS NULL OR ${clsPred})`);

      if (decodedCursor) {
        values.push(decodedCursor.ts, decodedCursor.rid);
        clauses.push(`(i.created_at, i.rid) < ($${values.length - 1}::timestamptz, $${values.length})`);
      }

      values.push(input.limit + 1);
      const { rows } = await this.db.query<MediaItemListRow>(
        `SELECT i.rid, i.media_set_rid, i.ontology, i.owner, i.filename, i.mime_type,
                i.sha256, i.byte_size, i.state, i.classification, i.metadata,
                i.created_by, i.created_at, i.committed_at,
                to_char(i.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS cursor_ts
         FROM ${s}.media_items i
         WHERE ${clauses.join(' AND ')}
         ORDER BY i.created_at DESC, i.rid DESC
         LIMIT $${values.length}`,
        values,
      );

      const hasMore = rows.length > input.limit;
      const pageRows = hasMore ? rows.slice(0, input.limit) : rows;
      const items: MediaItem[] = [];
      for (const row of pageRows) {
        const combined = combineClassification(setBaseCls, parseStoredClassification(row.classification));
        access.observeClassification(combined);
        items.push(formatMediaItem(row));
      }
      const last = hasMore ? pageRows[pageRows.length - 1] : undefined;
      return {
        items,
        ...(last ? { cursor: encodeCursor(last.cursor_ts, last.rid) } : {}),
      };
    });
  }

  async deleteMediaItem(access: Access, model: PublishedOntology, raw: unknown): Promise<DeleteMediaItemResult> {
    if (model.scenario) throw new Conflict('Media item deletion requires a live publication');
    const input = deleteMediaItemSchema.parse(raw);
    await access.refresh();
    access.require(model.document.id, 'view_definition', model.document.id);

    const s = this.db.schema;
    return this.withAccessOwner(access, model, () =>
      this.db.transaction(async client => {
        await this.setAccessOwner(client, access, model);
        await access.refresh(client);
        access.require(model.document.id, 'view_definition', model.document.id);

        const scopes = [...access.readableScopes];
        const existing = (
          await this.db.query<MediaItemWithSetRow>(
            `SELECT i.rid, i.media_set_rid, i.ontology, i.owner, i.filename, i.mime_type,
                    i.sha256, i.byte_size, i.state, i.classification, i.metadata,
                    i.created_by, i.created_at, i.committed_at,
                    s.classification AS set_classification
             FROM ${s}.media_items i
             JOIN ${s}.media_sets s
               ON s.rid = i.media_set_rid AND s.ontology = i.ontology AND s.owner = i.owner
             WHERE i.rid = $1 AND i.media_set_rid = $2 AND i.ontology = $3 AND i.owner = ANY($4::text[])
             FOR UPDATE OF i`,
            [input.mediaItemRid, input.mediaSetRid, model.document.id, scopes],
            client,
          )
        ).rows[0];
        if (!existing) throw new NotFound('Media item is unavailable');

        access.requireWriteScope(existing.owner, model.document.id);
        const combinedCls = combineClassification(
          model.document.classification,
          parseStoredClassification(existing.set_classification),
          parseStoredClassification(existing.classification),
        );
        access.requireDataClassification(combinedCls);

        // Serialize orphan blob GC against concurrent uploads of the same (owner, sha256).
        await this.db.query(
          'SELECT pg_advisory_xact_lock(hashtextextended($1, 0))',
          [this.db.lockKey('media-blob', existing.owner, existing.sha256)],
          client,
        );

        if (!input.force) {
          const { rows: refRows } = await this.db.query<{ properties: unknown }>(
            `SELECT o.properties
             FROM ${s}.objects o
             WHERE o.projection = $1
               AND jsonb_path_exists(
                 o.properties,
                 '$.** ? (@.mediaItemRid == $itemRid && @.mediaSetRid == $setRid)',
                 jsonb_build_object('itemRid', to_jsonb($2::text), 'setRid', to_jsonb($3::text))
               )
             LIMIT 200`,
            [model.projection, existing.rid, existing.media_set_rid],
            client,
          );
          const referenced = refRows.some(objRow =>
            extractMediaRefs(objRow.properties).some(
              ref => ref.mediaItemRid === existing.rid && ref.mediaSetRid === existing.media_set_rid,
            ),
          );
          if (referenced) {
            throw new Conflict('Media item is still referenced by one or more objects');
          }
        }

        await this.db.query(
          `DELETE FROM ${s}.media_items
           WHERE rid = $1 AND media_set_rid = $2 AND ontology = $3 AND owner = $4`,
          [existing.rid, existing.media_set_rid, existing.ontology, existing.owner],
          client,
        );

        const gc = await this.db.query(
          `DELETE FROM ${s}.media_blobs b
           WHERE b.owner = $1 AND b.sha256 = $2
             AND NOT EXISTS (
               SELECT 1 FROM ${s}.media_items i
               WHERE i.owner = b.owner AND i.sha256 = b.sha256
             )`,
          [existing.owner, existing.sha256],
          client,
        );

        this.db.recordTouchedScope(client, existing.owner);
        return {
          deleted: true as const,
          mediaSetRid: existing.media_set_rid,
          mediaItemRid: existing.rid,
          blobGarbageCollected: (gc.rowCount ?? 0) > 0,
        };
      }),
    );
  }
}
