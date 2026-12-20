import { z } from 'zod';
import { Conflict } from '../core/identity.js';

/**
 * P4B: Native Geospatial & Geotemporal types (Palantir Geospatial Properties + GTSR).
 *
 * Every coordinate value MUST declare an explicit CRS (`WGS84` or `GCJ-02`) so China-region
 * GCJ-02 coordinates and global WGS84 coordinates are never silently mixed.
 */

export const EARTH_RADIUS_METERS = 6_371_008.8;
export const crsSchema = z.enum(['WGS84', 'GCJ-02']);
export type Crs = z.infer<typeof crsSchema>;

export const geopointFormat = 'eigos-geopoint';
export const geoshapeFormat = 'eigos-geoshape';
export const geotemporalSeriesRefFormat = 'eigos-geotemporal-series-ref';

export const geopointSchema = z.strictObject({
  lat: z.number().finite().min(-90).max(90),
  lng: z.number().finite().min(-180).max(180),
  crs: crsSchema,
});
export type Geopoint = z.infer<typeof geopointSchema>;

export const geopointJsonSchema = {
  type: 'object',
  format: geopointFormat,
  properties: {
    lat: { type: 'number', minimum: -90, maximum: 90 },
    lng: { type: 'number', minimum: -180, maximum: 180 },
    crs: { type: 'string', enum: ['WGS84', 'GCJ-02'] },
  },
  required: ['lat', 'lng', 'crs'],
  additionalProperties: false,
};

const positionSchema = z.tuple([
  z.number().finite().min(-180).max(180), // lng (RFC 7946 order: [lng, lat])
  z.number().finite().min(-90).max(90),   // lat
]);
const linearRingSchema = z
  .array(positionSchema)
  .min(4)
  .max(4096)
  .refine(
    ring => ring[0]![0] === ring[ring.length - 1]![0] && ring[0]![1] === ring[ring.length - 1]![1],
    'Polygon linear ring must be closed (first position equals last position)',
  );

export const geoPolygonSchema = z.strictObject({
  type: z.literal('Polygon'),
  coordinates: z.array(linearRingSchema).min(1).max(64),
});
export const geoMultiPolygonSchema = z.strictObject({
  type: z.literal('MultiPolygon'),
  coordinates: z.array(z.array(linearRingSchema).min(1).max(64)).min(1).max(64),
});
export const geoLineStringSchema = z.strictObject({
  type: z.literal('LineString'),
  coordinates: z.array(positionSchema).min(2).max(10_000),
});

export const geoshapeGeometrySchema = z.discriminatedUnion('type', [
  geoPolygonSchema,
  geoMultiPolygonSchema,
  geoLineStringSchema,
]);
export const geoshapePolygonInputSchema = z.discriminatedUnion('type', [
  geoPolygonSchema,
  geoMultiPolygonSchema,
]);
export type GeoPolygonInput = z.infer<typeof geoshapePolygonInputSchema>;

export const geoshapeSchema = z.discriminatedUnion('type', [
  geoPolygonSchema.extend({ crs: crsSchema }),
  geoMultiPolygonSchema.extend({ crs: crsSchema }),
  geoLineStringSchema.extend({ crs: crsSchema }),
]);
export type Geoshape = z.infer<typeof geoshapeSchema>;

export const geoshapeJsonSchema = {
  type: 'object',
  format: geoshapeFormat,
  properties: {
    type: { type: 'string', enum: ['Polygon', 'MultiPolygon', 'LineString'] },
    coordinates: { type: 'array' },
    crs: { type: 'string', enum: ['WGS84', 'GCJ-02'] },
  },
  required: ['type', 'coordinates', 'crs'],
  additionalProperties: false,
};

export const geotemporalSeriesRefSchema = z.strictObject({
  sync: z.string().min(1).max(80),
  seriesId: z.string().min(1).max(200),
  crs: crsSchema,
});
export type GeotemporalSeriesRef = z.infer<typeof geotemporalSeriesRefSchema>;

export const geotemporalSeriesRefJsonSchema = {
  type: 'object',
  format: geotemporalSeriesRefFormat,
  properties: {
    sync: { type: 'string', minLength: 1, maxLength: 80 },
    seriesId: { type: 'string', minLength: 1, maxLength: 200 },
    crs: { type: 'string', enum: ['WGS84', 'GCJ-02'] },
  },
  required: ['sync', 'seriesId', 'crs'],
  additionalProperties: false,
};

type GeoField = { path: (string | '*')[]; kind: 'point' | 'shape' | 'gtsr' };
type GeoIssue = { path: (string | number)[]; message: string };

const isPlainSchema = (value: unknown): value is Record<string, unknown> =>
  value !== null && typeof value === 'object' && !Array.isArray(value);

const isCompatibleGeoType = (type: unknown): boolean =>
  type === 'object'
  || (Array.isArray(type) && type.includes('object') && type.every(item => item === 'object' || item === 'null'));

const allowsArrayType = (type: unknown): boolean =>
  type === undefined || type === 'array' || (Array.isArray(type) && type.includes('array'));

const geoFieldSchemas = new WeakMap<GeoField[], Record<string, unknown>>();
const geoBranchValidators = new WeakMap<Record<string, unknown>, z.ZodType>();

function branchValidator(schema: Record<string, unknown>): z.ZodType {
  let cached = geoBranchValidators.get(schema);
  if (!cached) {
    cached = z.fromJSONSchema(schema);
    geoBranchValidators.set(schema, cached);
  }
  return cached;
}

export function geospatialFields(schema: unknown, path: GeoField['path'] = []): GeoField[] {
  if (!isPlainSchema(schema)) return [];
  const collected: GeoField[] = [];
  const seen = new Set<string>();
  const add = (field: GeoField) => {
    const key = JSON.stringify([field.path, field.kind]);
    if (!seen.has(key)) {
      seen.add(key);
      collected.push(field);
    }
  };
  const walk = (node: unknown, currentPath: GeoField['path']) => {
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
    if (format === geopointFormat) {
      if (!isCompatibleGeoType(type)) throw new Error('Geopoint format requires object type');
      add({ path: currentPath, kind: 'point' });
    } else if (format === geoshapeFormat) {
      if (!isCompatibleGeoType(type)) throw new Error('Geoshape format requires object type');
      add({ path: currentPath, kind: 'shape' });
    } else if (format === geotemporalSeriesRefFormat) {
      if (!isCompatibleGeoType(type)) throw new Error('Geotemporal series ref format requires object type');
      add({ path: currentPath, kind: 'gtsr' });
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
  if (collected.length) geoFieldSchemas.set(collected, schema);
  return collected;
}

function validateGeoNode(node: unknown, value: unknown, path: (string | number)[]): GeoIssue[] {
  if (value === undefined || value === null || !isPlainSchema(node)) return [];
  const issues: GeoIssue[] = [];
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
  if (format === geopointFormat || format === geoshapeFormat || format === geotemporalSeriesRefFormat) {
    const parsed =
      format === geopointFormat
        ? geopointSchema.safeParse(value)
        : format === geoshapeFormat
          ? geoshapeSchema.safeParse(value)
          : geotemporalSeriesRefSchema.safeParse(value);
    if (!parsed.success) {
      for (const issue of parsed.error.issues) {
        issues.push({ path: [...path, ...issue.path.map(segment => typeof segment === 'symbol' ? String(segment) : segment)], message: issue.message });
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
        if (Object.hasOwn(record, key)) issues.push(...validateGeoNode(child, record[key], [...path, key]));
      }
    }
    if (patterns.length) {
      for (const [key, childVal] of Object.entries(record)) {
        for (const [re, childSchema] of patterns) {
          if (re.test(key)) issues.push(...validateGeoNode(childSchema, childVal, [...path, key]));
        }
      }
    }
    if (isPlainSchema(additionalProperties)) {
      for (const [key, childVal] of Object.entries(record)) {
        if (declared && Object.hasOwn(declared, key)) continue;
        if (patterns.some(([re]) => re.test(key))) continue;
        issues.push(...validateGeoNode(additionalProperties, childVal, [...path, key]));
      }
    }
  }
  if (Array.isArray(value)) {
    const prefix = Array.isArray(prefixItems) ? prefixItems : [];
    for (let index = 0; index < value.length; index++) {
      if (index < prefix.length) {
        issues.push(...validateGeoNode(prefix[index], value[index], [...path, index]));
      } else if (isPlainSchema(items)) {
        issues.push(...validateGeoNode(items, value[index], [...path, index]));
      }
    }
  }
  if (Array.isArray(allOf)) {
    for (const branch of allOf) issues.push(...validateGeoNode(branch, value, path));
  }
  const evaluateBranch = (branch: unknown): { ok: boolean; structural: boolean; issues: GeoIssue[] } => {
    if (branch === false) return { ok: false, structural: false, issues: [] };
    if (branch === true || !isPlainSchema(branch)) return { ok: true, structural: true, issues: [] };
    if (!branchValidator(branch).safeParse(value).success) return { ok: false, structural: false, issues: [] };
    const branchIssues = validateGeoNode(branch, value, path);
    return { ok: branchIssues.length === 0, structural: true, issues: branchIssues };
  };
  if (Array.isArray(anyOf)) {
    const results = anyOf.map(evaluateBranch);
    if (!results.some(result => result.ok)) {
      const semantic = results.filter(result => result.structural).flatMap(result => result.issues);
      if (semantic.length) issues.push(...semantic);
      else issues.push({ path, message: 'Value does not satisfy any geospatial schema branch' });
    }
  }
  if (Array.isArray(oneOf)) {
    const results = oneOf.map(evaluateBranch);
    const passed = results.filter(result => result.ok).length;
    if (passed === 0) {
      const semantic = results.filter(result => result.structural).flatMap(result => result.issues);
      if (semantic.length) issues.push(...semantic);
      else issues.push({ path, message: 'Value does not satisfy any geospatial oneOf schema branch' });
    } else if (passed > 1) {
      issues.push({ path, message: 'Value matches more than one geospatial oneOf schema branch' });
    }
  }
  return issues;
}

export function validateGeospatialFields(fields: GeoField[], data: unknown, context: z.RefinementCtx) {
  const rootSchema = geoFieldSchemas.get(fields);
  if (rootSchema) {
    const seen = new Set<string>();
    for (const issue of validateGeoNode(rootSchema, data, [])) {
      const key = JSON.stringify([issue.path, issue.message]);
      if (seen.has(key)) continue;
      seen.add(key);
      context.addIssue({ code: 'custom', message: issue.message, path: issue.path });
    }
    return;
  }
  function validate(value: unknown, selectors: GeoField['path'], kind: GeoField['kind'], path: (string | number)[]) {
    if (value === undefined || value === null) return;
    const [key, ...rest] = selectors;
    if (key === undefined) {
      const parsed =
        kind === 'point'
          ? geopointSchema.safeParse(value)
          : kind === 'shape'
            ? geoshapeSchema.safeParse(value)
            : geotemporalSeriesRefSchema.safeParse(value);
      if (!parsed.success) {
        for (const issue of parsed.error.issues) {
          context.addIssue({ code: 'custom', message: issue.message, path: [...path, ...issue.path] });
        }
      }
    } else if (key === '*') {
      if (Array.isArray(value)) value.forEach((item, index) => validate(item, rest, kind, [...path, index]));
      else if (typeof value === 'object') {
        for (const [childKey, childVal] of Object.entries(value as Record<string, unknown>)) {
          validate(childVal, rest, kind, [...path, childKey]);
        }
      }
    } else if (typeof value === 'object') {
      validate((value as Record<string, unknown>)[key], rest, kind, [...path, key]);
    }
  }
  for (const field of fields) validate(data, field.path, field.kind, []);
}

export function assertSameCrs(actual: string, expected: Crs, property?: string) {
  if (actual !== expected) {
    throw new Conflict(
      `Cross-CRS spatial comparison is forbidden${property ? ` on ${property}` : ''}: stored ${actual} vs query ${expected}`,
    );
  }
}

export function haversineMeters(lat1: number, lng1: number, lat2: number, lng2: number): number {
  const toRad = Math.PI / 180;
  const dLat = (lat2 - lat1) * toRad;
  const dLng = (lng2 - lng1) * toRad;
  const rLat1 = lat1 * toRad;
  const rLat2 = lat2 * toRad;
  const sinLat = Math.sin(dLat / 2);
  const sinLng = Math.sin(dLng / 2);
  const a = sinLat * sinLat + Math.cos(rLat1) * Math.cos(rLat2) * sinLng * sinLng;
  return 2 * EARTH_RADIUS_METERS * Math.asin(Math.min(1, Math.sqrt(Math.max(0, a))));
}

function pointOnSegment(px: number, py: number, ax: number, ay: number, bx: number, by: number): boolean {
  const eps = 1e-12;
  const cross = (py - ay) * (bx - ax) - (px - ax) * (by - ay);
  if (Math.abs(cross) > eps) return false;
  return (
    px >= Math.min(ax, bx) - eps &&
    px <= Math.max(ax, bx) + eps &&
    py >= Math.min(ay, by) - eps &&
    py <= Math.max(ay, by) + eps
  );
}

/** Ray-casting point-in-ring test (RFC 7946 [lng, lat] order), inclusive of boundary edges. */
function pointInRing(lng: number, lat: number, ring: readonly (readonly [number, number])[]): boolean {
  let inside = false;
  for (let i = 0, j = ring.length - 1; i < ring.length; j = i++) {
    const [xi, yi] = ring[i]!;
    const [xj, yj] = ring[j]!;
    if (pointOnSegment(lng, lat, xi, yi, xj, yj)) return true;
    const intersects = (yi > lat) !== (yj > lat) && lng < ((xj - xi) * (lat - yi)) / (yj - yi) + xi;
    if (intersects) inside = !inside;
  }
  return inside;
}

function pointInSinglePolygon(lng: number, lat: number, rings: readonly (readonly (readonly [number, number])[])[]): boolean {
  if (!rings.length || !pointInRing(lng, lat, rings[0]!)) return false;
  for (let i = 1; i < rings.length; i++) {
    if (pointInRing(lng, lat, rings[i]!)) return false;
  }
  return true;
}

export function extractGeopoint(value: unknown): Geopoint | undefined {
  if (!value || typeof value !== 'object') return undefined;
  const parsed = geopointSchema.safeParse(value);
  return parsed.success ? parsed.data : undefined;
}

export function pointMatchesBBox(
  value: unknown,
  bbox: { crs: Crs; minLat: number; minLng: number; maxLat: number; maxLng: number },
  property?: string,
): boolean {
  const pt = extractGeopoint(value);
  if (!pt) return false;
  assertSameCrs(pt.crs, bbox.crs, property);
  if (pt.lat < bbox.minLat || pt.lat > bbox.maxLat) return false;
  if (bbox.minLng <= bbox.maxLng) return pt.lng >= bbox.minLng && pt.lng <= bbox.maxLng;
  // Antimeridian crossing bbox
  return pt.lng >= bbox.minLng || pt.lng <= bbox.maxLng;
}

export function pointMatchesDistance(
  value: unknown,
  query: { crs: Crs; lat: number; lng: number; meters: number },
  property?: string,
): boolean {
  const pt = extractGeopoint(value);
  if (!pt) return false;
  assertSameCrs(pt.crs, query.crs, property);
  return haversineMeters(pt.lat, pt.lng, query.lat, query.lng) <= query.meters;
}

export function pointMatchesPolygon(
  value: unknown,
  query: { crs: Crs; polygon: GeoPolygonInput },
  property?: string,
): boolean {
  const pt = extractGeopoint(value);
  if (!pt) return false;
  assertSameCrs(pt.crs, query.crs, property);
  if (query.polygon.type === 'Polygon') {
    return pointInSinglePolygon(pt.lng, pt.lat, query.polygon.coordinates);
  }
  return query.polygon.coordinates.some(poly => pointInSinglePolygon(pt.lng, pt.lat, poly));
}
