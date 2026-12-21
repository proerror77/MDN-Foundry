import { z } from 'zod';

/**
 * Native Foundry Media References (`foundry-media-ref`) for Ontology object properties,
 * function arguments/returns, and action parameters.
 */

export const mediaRefFormat = 'foundry-media-ref';

export const mediaRefSchema = z.strictObject({
  mediaSetRid: z.string().min(1).max(200),
  mediaItemRid: z.string().min(1).max(200),
  mimeType: z.string().min(1).max(200),
  sha256: z.string().regex(/^[0-9a-f]{64}$/),
  byteSize: z.number().int().nonnegative(),
  filename: z.string().min(1).max(255).optional(),
});
export type MediaRef = z.infer<typeof mediaRefSchema>;

export const mediaRefJsonSchema = {
  type: 'object',
  format: mediaRefFormat,
  properties: {
    mediaSetRid: { type: 'string', minLength: 1, maxLength: 200 },
    mediaItemRid: { type: 'string', minLength: 1, maxLength: 200 },
    mimeType: { type: 'string', minLength: 1, maxLength: 200 },
    sha256: { type: 'string', pattern: '^[0-9a-f]{64}$' },
    byteSize: { type: 'integer', minimum: 0 },
    filename: { type: 'string', minLength: 1, maxLength: 255 },
  },
  required: ['mediaSetRid', 'mediaItemRid', 'mimeType', 'sha256', 'byteSize'],
  additionalProperties: false,
};

export type MediaField = { path: (string | '*')[]; kind: 'ref' };
type MediaIssue = { path: (string | number)[]; message: string };

const isPlainSchema = (value: unknown): value is Record<string, unknown> =>
  value !== null && typeof value === 'object' && !Array.isArray(value);

const isCompatibleMediaType = (type: unknown): boolean =>
  type === 'object'
  || (Array.isArray(type) && type.includes('object') && type.every(item => item === 'object' || item === 'null'));

const allowsArrayType = (type: unknown): boolean =>
  type === undefined || type === 'array' || (Array.isArray(type) && type.includes('array'));

const mediaFieldSchemas = new WeakMap<MediaField[], { schema: Record<string, unknown>; basePath: MediaField['path'] }>();
const mediaBranchValidators = new WeakMap<Record<string, unknown>, z.ZodType>();

function branchValidator(schema: Record<string, unknown>): z.ZodType {
  let cached = mediaBranchValidators.get(schema);
  if (!cached) {
    cached = z.fromJSONSchema(schema);
    mediaBranchValidators.set(schema, cached);
  }
  return cached;
}

/** Resolve all `foundry-media-ref` field markers in a JSON Schema for stored properties and structured payloads. */
export function mediaFields(schema: unknown, path: (string | '*')[] = []): MediaField[] {
  if (!isPlainSchema(schema)) return [];
  const collected: MediaField[] = [];
  const seen = new Set<string>();
  const add = (field: MediaField) => {
    const key = JSON.stringify([field.path, field.kind]);
    if (!seen.has(key)) {
      seen.add(key);
      collected.push(field);
    }
  };
  const walk = (node: unknown, currentPath: MediaField['path']) => {
    if (!isPlainSchema(node)) return;
    const {
      type,
      format,
      properties,
      patternProperties,
      additionalProperties,
      items,
      prefixItems,
      allOf,
      anyOf,
      oneOf,
    } = node;
    if (format === mediaRefFormat) {
      if (!isCompatibleMediaType(type)) throw new Error('Media ref format requires object type');
      add({ path: currentPath, kind: 'ref' });
    }
    if (isPlainSchema(properties)) {
      for (const [key, child] of Object.entries(properties)) walk(child, [...currentPath, key]);
    }
    if (isPlainSchema(patternProperties)) {
      for (const child of Object.values(patternProperties)) walk(child, [...currentPath, '*']);
    }
    if (isPlainSchema(additionalProperties)) {
      walk(additionalProperties, [...currentPath, '*']);
    }
    if (allowsArrayType(type)) {
      if (Array.isArray(prefixItems)) {
        prefixItems.forEach((child, index) => walk(child, [...currentPath, String(index)]));
      }
      if (isPlainSchema(items)) walk(items, [...currentPath, '*']);
    }
    for (const branches of [allOf, anyOf, oneOf]) {
      if (Array.isArray(branches)) {
        for (const branch of branches) walk(branch, currentPath);
      }
    }
  };
  walk(schema, path);
  if (collected.length) mediaFieldSchemas.set(collected, { schema, basePath: [...path] });
  return collected;
}

function validateMediaNode(node: unknown, value: unknown, path: (string | number)[]): MediaIssue[] {
  if (value === undefined || value === null || !isPlainSchema(node)) return [];
  const issues: MediaIssue[] = [];
  const {
    format,
    properties,
    patternProperties,
    additionalProperties,
    items,
    prefixItems,
    allOf,
    anyOf,
    oneOf,
  } = node;
  if (format === mediaRefFormat) {
    const parsed = mediaRefSchema.safeParse(value);
    if (!parsed.success) {
      for (const issue of parsed.error.issues) {
        issues.push({
          path: [...path, ...issue.path.map(segment => typeof segment === 'symbol' ? String(segment) : segment)],
          message: issue.message,
        });
      }
    }
  }
  if (typeof value === 'object' && !Array.isArray(value)) {
    const record = value as Record<string, unknown>;
    const declared = isPlainSchema(properties) ? properties : undefined;
    const patterns: [RegExp, unknown][] = [];
    if (isPlainSchema(patternProperties)) {
      for (const [pattern, child] of Object.entries(patternProperties)) {
        try { patterns.push([new RegExp(pattern), child]); } catch { /* ignore invalid regex */ }
      }
    }
    if (declared) {
      for (const [key, child] of Object.entries(declared)) {
        if (Object.hasOwn(record, key)) issues.push(...validateMediaNode(child, record[key], [...path, key]));
      }
    }
    if (patterns.length) {
      for (const [key, childVal] of Object.entries(record)) {
        for (const [re, childSchema] of patterns) {
          if (re.test(key)) issues.push(...validateMediaNode(childSchema, childVal, [...path, key]));
        }
      }
    }
    if (isPlainSchema(additionalProperties)) {
      for (const [key, childVal] of Object.entries(record)) {
        if (declared && Object.hasOwn(declared, key)) continue;
        if (patterns.some(([re]) => re.test(key))) continue;
        issues.push(...validateMediaNode(additionalProperties, childVal, [...path, key]));
      }
    }
  }
  if (Array.isArray(value)) {
    const prefix = Array.isArray(prefixItems) ? prefixItems : [];
    for (let index = 0; index < value.length; index++) {
      if (index < prefix.length) {
        issues.push(...validateMediaNode(prefix[index], value[index], [...path, index]));
      } else if (isPlainSchema(items)) {
        issues.push(...validateMediaNode(items, value[index], [...path, index]));
      }
    }
  }
  if (Array.isArray(allOf)) {
    for (const branch of allOf) issues.push(...validateMediaNode(branch, value, path));
  }
  const evaluateBranch = (branch: unknown): { ok: boolean; structural: boolean; issues: MediaIssue[] } => {
    if (branch === false) return { ok: false, structural: false, issues: [] };
    if (branch === true || !isPlainSchema(branch)) return { ok: true, structural: true, issues: [] };
    if (!branchValidator(branch).safeParse(value).success) return { ok: false, structural: false, issues: [] };
    const branchIssues = validateMediaNode(branch, value, path);
    return { ok: branchIssues.length === 0, structural: true, issues: branchIssues };
  };
  if (Array.isArray(anyOf)) {
    const results = anyOf.map(evaluateBranch);
    if (!results.some(result => result.ok)) {
      const semantic = results.filter(result => result.structural).flatMap(result => result.issues);
      if (semantic.length) issues.push(...semantic);
      else issues.push({ path, message: 'Value does not satisfy any media ref schema branch' });
    }
  }
  if (Array.isArray(oneOf)) {
    const results = oneOf.map(evaluateBranch);
    const passed = results.filter(result => result.ok).length;
    if (passed === 0) {
      const semantic = results.filter(result => result.structural).flatMap(result => result.issues);
      if (semantic.length) issues.push(...semantic);
      else issues.push({ path, message: 'Value does not satisfy any media ref oneOf schema branch' });
    } else if (passed > 1) {
      issues.push({ path, message: 'Value matches more than one media ref oneOf schema branch' });
    }
  }
  return issues;
}

function collectAtBasePath(
  rootSchema: Record<string, unknown>,
  value: unknown,
  selectors: MediaField['path'],
  path: (string | number)[],
): MediaIssue[] {
  if (value === undefined || value === null) return [];
  const [key, ...rest] = selectors;
  if (key === undefined) return validateMediaNode(rootSchema, value, path);
  if (key === '*') {
    const issues: MediaIssue[] = [];
    if (Array.isArray(value)) {
      value.forEach((item, index) => {
        issues.push(...collectAtBasePath(rootSchema, item, rest, [...path, index]));
      });
    } else if (typeof value === 'object') {
      for (const [childKey, childVal] of Object.entries(value as Record<string, unknown>)) {
        issues.push(...collectAtBasePath(rootSchema, childVal, rest, [...path, childKey]));
      }
    }
    return issues;
  }
  if (Array.isArray(value)) {
    const index = Number(key);
    if (Number.isInteger(index) && index >= 0 && index < value.length) {
      return collectAtBasePath(rootSchema, value[index], rest, [...path, index]);
    }
    return [];
  }
  if (typeof value === 'object') {
    return collectAtBasePath(rootSchema, (value as Record<string, unknown>)[key], rest, [...path, key]);
  }
  return [];
}

/** Validate every matched `foundry-media-ref` node in `data` against `mediaRefSchema`. */
export function validateMediaFields(fields: MediaField[], data: unknown, context: z.RefinementCtx): void {
  const entry = mediaFieldSchemas.get(fields);
  if (entry) {
    const seen = new Set<string>();
    const rawIssues = entry.basePath.length
      ? collectAtBasePath(entry.schema, data, entry.basePath, [])
      : validateMediaNode(entry.schema, data, []);
    for (const issue of rawIssues) {
      const key = JSON.stringify([issue.path, issue.message]);
      if (seen.has(key)) continue;
      seen.add(key);
      context.addIssue({ code: 'custom', message: issue.message, path: issue.path });
    }
    return;
  }
  function validate(value: unknown, selectors: MediaField['path'], path: (string | number)[]) {
    if (value === undefined || value === null) return;
    const [key, ...rest] = selectors;
    if (key === undefined) {
      const parsed = mediaRefSchema.safeParse(value);
      if (!parsed.success) {
        for (const issue of parsed.error.issues) {
          context.addIssue({ code: 'custom', message: issue.message, path: [...path, ...issue.path] });
        }
      }
    } else if (key === '*') {
      if (Array.isArray(value)) value.forEach((item, index) => validate(item, rest, [...path, index]));
      else if (typeof value === 'object') {
        for (const [childKey, childVal] of Object.entries(value as Record<string, unknown>)) {
          validate(childVal, rest, [...path, childKey]);
        }
      }
    } else if (Array.isArray(value)) {
      const index = Number(key);
      if (Number.isInteger(index) && index >= 0 && index < value.length) {
        validate(value[index], rest, [...path, index]);
      }
    } else if (typeof value === 'object') {
      validate((value as Record<string, unknown>)[key], rest, [...path, key]);
    }
  }
  for (const field of fields) validate(data, field.path, []);
}

const MAX_EXTRACT_DEPTH = 64;
const MAX_EXTRACT_NODES = 100_000;

/**
 * Safely traverse nested JSON objects/arrays and return all valid `MediaRef` objects found.
 * Guards against cyclic graphs, binary buffers, and unbounded traversal depth.
 */
export function extractMediaRefs(value: unknown): MediaRef[] {
  const refs: MediaRef[] = [];
  const visiting = new Set<object>();
  let visitedNodes = 0;

  const walk = (node: unknown, depth: number) => {
    if (node === null || node === undefined || typeof node !== 'object') return;
    if (node instanceof Uint8Array || node instanceof Date || node instanceof RegExp) return;
    if (depth > MAX_EXTRACT_DEPTH || ++visitedNodes > MAX_EXTRACT_NODES) return;
    if (visiting.has(node)) return;

    if (Array.isArray(node)) {
      visiting.add(node);
      for (const item of node) walk(item, depth + 1);
      visiting.delete(node);
      return;
    }

    const record = node as Record<string, unknown>;
    if (
      typeof record.mediaSetRid === 'string'
      && typeof record.mediaItemRid === 'string'
      && typeof record.mimeType === 'string'
      && typeof record.sha256 === 'string'
      && typeof record.byteSize === 'number'
    ) {
      const parsed = mediaRefSchema.safeParse(record);
      if (parsed.success) {
        refs.push(parsed.data);
        return;
      }
    }

    visiting.add(node);
    for (const child of Object.values(record)) walk(child, depth + 1);
    visiting.delete(node);
  };

  walk(value, 0);
  return refs;
}
