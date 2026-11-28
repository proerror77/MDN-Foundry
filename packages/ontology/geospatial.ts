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

export function geospatialFields(schema: unknown, path: GeoField['path'] = []): GeoField[] {
  if (schema === null || typeof schema !== 'object' || Array.isArray(schema)) return [];
  const { type, format, properties, items } = schema as Record<string, unknown>;
  if (format === geopointFormat) {
    if (type !== 'object') throw new Error('Geopoint format requires object type');
    return [{ path, kind: 'point' }];
  }
  if (format === geoshapeFormat) {
    if (type !== 'object') throw new Error('Geoshape format requires object type');
    return [{ path, kind: 'shape' }];
  }
  if (format === geotemporalSeriesRefFormat) {
    if (type !== 'object') throw new Error('Geotemporal series ref format requires object type');
    return [{ path, kind: 'gtsr' }];
  }
  if (properties && typeof properties === 'object' && !Array.isArray(properties)) {
    return Object.entries(properties).flatMap(([key, child]) => geospatialFields(child, [...path, key]));
  }
  if (type === 'array' && items) return geospatialFields(items, [...path, '*']);
  return [];
}

export function validateGeospatialFields(fields: GeoField[], data: unknown, context: z.RefinementCtx) {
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
