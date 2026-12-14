import { z } from 'zod';
import { InvalidInput } from '../core/identity.js';
import { valueKinds } from '../ontology/property-path.js';
import type { ObjectData } from '../ontology/schema.js';
import type { PublishedOntology } from './metadata.js';
import { nestedValue, orderSchema } from './query-filter.js';
import { scenarioMetadataType } from './scenario-metadata.js';

export const DEFAULT_FOLLOW_LINKS_LIMIT = 50;
export const DEFAULT_FOLLOW_LINKS_COMPLETE_LIMIT = 100;
export const MAX_FOLLOW_LINKS_LIMIT = 500;
export const MAX_FOLLOW_CURSOR_BYTES = 2048;

export type FollowOrderSpec = z.output<typeof orderSchema>;
export type FollowOrderKind = 'ref_id' | 'string' | 'number' | 'boolean';
export type FollowCursorScalar = string | number | boolean | null;

export interface ResolvedFollowOrderKey {
  property: string;
  direction: 'asc' | 'desc';
  kind: FollowOrderKind;
  derived: boolean;
}

export interface FollowLinksPageOptions {
  limit?: number;
  cursor?: string;
  orderBy?: FollowOrderSpec;
  truncate?: boolean;
  complete?: boolean;
}

export interface FollowLinksPage {
  items: ObjectData[];
  cursor?: string;
  truncated: boolean;
  limit: number;
  totalHint?: number;
}

export interface DecodedFollowCursor {
  id: string;
  vals: FollowCursorScalar[];
}

const cursorDecoder = new TextDecoder('utf-8', { fatal: true });
// Unicode mode treats a valid surrogate pair as a single non-surrogate code point.
const cursorStringSchema = z.string().refine(v => !/[\u0000\ud800-\udfff]/u.test(v), 'Invalid cursor string');
const cursorScalarSchema = z.union([cursorStringSchema, z.number().finite(), z.boolean(), z.null()]);
const followCursorPayloadSchema = z.strictObject({
  v: z.literal(1),
  b: z.string().regex(/^[0-9a-f]{64}$/),
  id: cursorStringSchema,
  vals: z.array(cursorScalarSchema).max(5).optional(),
});

export function resolveFollowPageControls(options: FollowLinksPageOptions = {}) {
  if (options.complete === true && options.truncate === true) {
    throw new InvalidInput('Cannot specify both complete: true and truncate: true');
  }
  const isComplete = options.complete === true || options.truncate === false;
  const limit = options.limit ?? (isComplete ? DEFAULT_FOLLOW_LINKS_COMPLETE_LIMIT : DEFAULT_FOLLOW_LINKS_LIMIT);
  if (!Number.isInteger(limit) || limit < 1 || limit > MAX_FOLLOW_LINKS_LIMIT) {
    throw new InvalidInput(`Relationship read limit must be an integer between 1 and ${MAX_FOLLOW_LINKS_LIMIT}`);
  }
  if (isComplete && options.cursor !== undefined) {
    throw new InvalidInput('Cursor cannot be used with complete: true or truncate: false');
  }
  const orderBy = options.orderBy !== undefined ? orderSchema.parse(options.orderBy) : undefined;
  return { isComplete, limit, orderBy, cursor: options.cursor };
}

export function resolveFollowOrderKeys(
  model: PublishedOntology,
  targetType: string,
  orderBy?: FollowOrderSpec,
): ResolvedFollowOrderKey[] {
  if (!orderBy?.length) return [];
  const objDef = targetType === scenarioMetadataType ? undefined : model.object(targetType);
  return orderBy.map(item => {
    if (item.property === 'id' && (!objDef || !Object.hasOwn(objDef.properties, 'id'))) {
      return { property: 'id', direction: item.direction, kind: 'ref_id', derived: false };
    }
    const schema = model.propertyPath(targetType, item.property);
    const kinds = valueKinds(schema).filter(kind => kind !== 'null');
    let kind: FollowOrderKind;
    if (kinds.length > 0 && kinds.every(k => k === 'string')) kind = 'string';
    else if (kinds.length > 0 && kinds.every(k => k === 'number' || k === 'integer')) kind = 'number';
    else if (kinds.length > 0 && kinds.every(k => k === 'boolean')) kind = 'boolean';
    else throw new InvalidInput(`OrderBy requires a comparable scalar property: ${item.property}`);
    const root = item.property.split('.')[0]!;
    const derived = Boolean(objDef?.properties[root]?.derived);
    return { property: item.property, direction: item.direction, kind, derived };
  });
}

export function encodeFollowCursor(
  binding: string,
  id: string,
  vals?: readonly FollowCursorScalar[],
): string {
  const payload = vals && vals.length
    ? { v: 1 as const, b: binding, id, vals }
    : { v: 1 as const, b: binding, id };
  const token = Buffer.from(JSON.stringify(payload), 'utf8').toString('base64url');
  if (token.length > MAX_FOLLOW_CURSOR_BYTES) {
    throw new InvalidInput(`Follow cursor exceeds ${MAX_FOLLOW_CURSOR_BYTES} bytes. Use a different sort order or page size.`);
  }
  return token;
}

export function decodeFollowCursor(
  token: string,
  expectedBinding: string,
  keys: readonly ResolvedFollowOrderKey[],
): DecodedFollowCursor {
  if (!token || token.length > MAX_FOLLOW_CURSOR_BYTES || !/^[A-Za-z0-9_-]+$/.test(token)) {
    throw new InvalidInput('Invalid follow_links cursor');
  }
  let raw: unknown;
  try {
    raw = JSON.parse(cursorDecoder.decode(Buffer.from(token, 'base64url')));
  } catch {
    throw new InvalidInput('Invalid follow_links cursor');
  }
  const parsed = followCursorPayloadSchema.safeParse(raw);
  if (!parsed.success) {
    throw new InvalidInput('Invalid follow_links cursor');
  }
  if (parsed.data.b !== expectedBinding) {
    throw new InvalidInput('Follow cursor does not match this query');
  }
  const vals = parsed.data.vals ?? [];
  if (vals.length !== keys.length) {
    throw new InvalidInput('Invalid follow_links cursor');
  }
  for (let i = 0; i < keys.length; i++) {
    const expected = keys[i]!.kind;
    const value = vals[i]!;
    if (expected === 'ref_id') {
      if (typeof value !== 'string') throw new InvalidInput('Invalid follow_links cursor');
    } else if (value !== null) {
      if (expected === 'string' && typeof value !== 'string') throw new InvalidInput('Invalid follow_links cursor');
      if (expected === 'number' && (typeof value !== 'number' || !Number.isFinite(value))) {
        throw new InvalidInput('Invalid follow_links cursor');
      }
      if (expected === 'boolean' && typeof value !== 'boolean') throw new InvalidInput('Invalid follow_links cursor');
    }
  }
  return { id: parsed.data.id, vals };
}

export function compareUtf8(left: string, right: string): number {
  return Buffer.compare(Buffer.from(left, 'utf8'), Buffer.from(right, 'utf8'));
}

export function extractFollowOrderValues(
  item: ObjectData,
  keys: readonly ResolvedFollowOrderKey[],
): FollowCursorScalar[] {
  return keys.map(key => {
    if (key.kind === 'ref_id') return item.ref.id;
    const raw = nestedValue(item.properties, key.property);
    if (raw === null || raw === undefined) return null;
    if (key.kind === 'string') return typeof raw === 'string' ? raw : null;
    if (key.kind === 'number') return typeof raw === 'number' && Number.isFinite(raw) ? raw : null;
    return typeof raw === 'boolean' ? raw : null;
  });
}

function compareOrderScalar(
  left: FollowCursorScalar,
  right: FollowCursorScalar,
  direction: 'asc' | 'desc',
): number {
  if (left === null && right === null) return 0;
  // NULLS LAST regardless of asc/desc, matching SQL `NULLS LAST` and `compareValues`.
  if (left === null) return 1;
  if (right === null) return -1;
  let cmp = 0;
  if (typeof left === 'string' && typeof right === 'string') cmp = compareUtf8(left, right);
  else if (typeof left === 'number' && typeof right === 'number') cmp = left < right ? -1 : left > right ? 1 : 0;
  else if (typeof left === 'boolean' && typeof right === 'boolean') cmp = left === right ? 0 : left ? 1 : -1;
  return direction === 'desc' ? -cmp : cmp;
}

export function compareFollowObjects(
  left: ObjectData,
  right: ObjectData,
  keys: readonly ResolvedFollowOrderKey[],
): number {
  if (keys.length) {
    const leftVals = extractFollowOrderValues(left, keys);
    const rightVals = extractFollowOrderValues(right, keys);
    for (let i = 0; i < keys.length; i++) {
      const cmp = compareOrderScalar(leftVals[i]!, rightVals[i]!, keys[i]!.direction);
      if (cmp !== 0) return cmp;
    }
  }
  return compareUtf8(left.ref.id, right.ref.id);
}

export function isAfterFollowCursor(
  item: ObjectData,
  cursor: DecodedFollowCursor,
  keys: readonly ResolvedFollowOrderKey[],
): boolean {
  if (keys.length) {
    const vals = extractFollowOrderValues(item, keys);
    for (let i = 0; i < keys.length; i++) {
      const cmp = compareOrderScalar(vals[i]!, cursor.vals[i]!, keys[i]!.direction);
      if (cmp !== 0) return cmp > 0;
    }
  }
  return compareUtf8(item.ref.id, cursor.id) > 0;
}
