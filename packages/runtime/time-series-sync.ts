import { z } from 'zod';
import { Conflict, InvalidInput, LimitExceededError, NotFound, PermissionDenied } from '../core/identity.js';
import {
  classificationSchema,
  combineClassification,
  isProtected,
  marksClassification,
  type Classification,
} from '../ontology/classification.js';
import {
  assertSameCrs,
  crsSchema,
  geoshapePolygonInputSchema,
  geotemporalSeriesRefFormat,
  geotemporalSeriesRefSchema,
  pointMatchesBBox,
  pointMatchesDistance,
  pointMatchesPolygon,
  type Crs,
  type GeoPolygonInput,
} from '../ontology/geospatial.js';
import { objectRefSchema } from '../ontology/schema.js';
import { timeSeriesRefFormat, timeSeriesRefSchema } from '../ontology/time-series.js';
import type { Access, Permission } from './access.js';
import { latestCommit } from './commit-watermarks.js';
import type { Database, Sql } from './database.js';
import type { KernelClient } from './kernel/client.js';
import type { PublishedOntology } from './published-ontology.js';
import { Objects } from './objects.js';

/**
 * P4A: Time Series Sync & Geotemporal Series (Palantir Time Series Sync + GTSR).
 *
 * Points live in an independent, owner-RLS-protected `time_series_points` table while objects
 * carry compact `eigos-timeseries-ref` / `eigos-geotemporal-series-ref` references.
 * Every read authorizes against the owning Object and property first, then dispatches windowing,
 * interpolation and spatial trajectory filtering to Rust DataFusion (`POST /timeseries/query`)
 * when a Protocol >= 4 kernel is active, with an exact TypeScript/PostgreSQL fallback.
 */

export const timeSeriesPointInputSchema = z
  .strictObject({
    ts: z.iso.datetime({ offset: true }),
    value: z.number().finite().optional(),
    valueStr: z.string().max(4000).optional(),
    lat: z.number().finite().min(-90).max(90).optional(),
    lng: z.number().finite().min(-180).max(180).optional(),
    altitude: z.number().finite().optional(),
    speed: z.number().finite().optional(),
    crs: crsSchema.optional(),
    observedAt: z.iso.datetime({ offset: true }).optional(),
  })
  .refine(
    p => p.value !== undefined || p.valueStr !== undefined || (p.lat !== undefined && p.lng !== undefined),
    'A time series point requires value, valueStr, or (lat, lng)',
  )
  .refine(
    p => (p.lat === undefined && p.lng === undefined) || (p.lat !== undefined && p.lng !== undefined && p.crs !== undefined),
    'Geotemporal points require lat, lng, and an explicit crs (WGS84 or GCJ-02)',
  );

export const ingestTimeSeriesSchema = z.strictObject({
  sync: z.string().min(1).max(80),
  seriesId: z.string().min(1).max(200),
  datasource: z.string().min(1).max(80).optional(),
  object: objectRefSchema.optional(),
  classification: classificationSchema.optional(),
  markings: z.array(z.string().min(1).max(120)).max(50).optional(),
  points: z.array(timeSeriesPointInputSchema).min(1).max(10_000),
});

export const ingestTimeSeriesBatchSchema = z
  .strictObject({
    items: z.array(ingestTimeSeriesSchema).min(1).max(200),
  })
  .refine(
    batch => batch.items.reduce((sum, item) => sum + item.points.length, 0) <= 10_000,
    'Total points across a time series batch cannot exceed 10,000',
  );

export const timeSeriesWindowSchema = z.strictObject({
  kind: z.enum(['tumbling', 'sliding']).default('tumbling'),
  sizeMs: z.number().int().min(1_000).max(365 * 86_400_000),
  stepMs: z.number().int().min(1_000).max(365 * 86_400_000).optional(),
  aggregate: z.enum(['avg', 'min', 'max', 'sum', 'first', 'last', 'count']),
});

export const timeSeriesSpatialFilterSchema = z.discriminatedUnion('op', [
  z.strictObject({
    op: z.literal('withinBBox'),
    crs: crsSchema,
    minLat: z.number().finite().min(-90).max(90),
    minLng: z.number().finite().min(-180).max(180),
    maxLat: z.number().finite().min(-90).max(90),
    maxLng: z.number().finite().min(-180).max(180),
  }),
  z.strictObject({
    op: z.literal('withinDistanceMeters'),
    crs: crsSchema,
    lat: z.number().finite().min(-90).max(90),
    lng: z.number().finite().min(-180).max(180),
    meters: z.number().finite().min(0).max(25_000_000),
  }),
  z.strictObject({
    op: z.literal('withinPolygon'),
    crs: crsSchema,
    polygon: geoshapePolygonInputSchema,
  }),
]);

export const readTimeSeriesSchema = z.strictObject({
  object: objectRefSchema,
  property: z.string().min(1).max(80),
  from: z.iso.datetime({ offset: true }).optional(),
  to: z.iso.datetime({ offset: true }).optional(),
  limit: z.number().int().min(1).max(50_000).default(10_000),
  window: timeSeriesWindowSchema.optional(),
  interpolation: z.enum(['none', 'previous', 'linear']).default('none'),
  spatialFilter: timeSeriesSpatialFilterSchema.optional(),
});

export type TimeSeriesQueryOptions = Omit<z.input<typeof readTimeSeriesSchema>, 'object' | 'property'>;

export interface TimeSeriesPoint {
  ts: string;
  value?: number | null;
  valueStr?: string | null;
  lat?: number | null;
  lng?: number | null;
  altitude?: number | null;
  speed?: number | null;
  crs?: Crs | null;
  observedAt?: string;
}

export interface TimeSeriesBucket {
  bucketStart: string;
  bucketEnd: string;
  value: number | null;
  count: number;
  interpolated?: boolean;
}

export interface TimeSeriesReadResult {
  sync: string;
  seriesId: string;
  crs?: Crs;
  engine: 'datafusion' | 'postgres';
  points?: TimeSeriesPoint[];
  buckets?: TimeSeriesBucket[];
}

export async function initializeTimeSeries(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.time_series_points (
      owner text NOT NULL,
      projection text NOT NULL,
      sync text NOT NULL,
      series_id text NOT NULL,
      ts timestamptz NOT NULL,
      value_num double precision,
      value_str text,
      lat double precision,
      lng double precision,
      altitude double precision,
      speed double precision,
      crs text CHECK (crs IS NULL OR crs IN ('WGS84','GCJ-02')),
      observed_at timestamptz NOT NULL,
      recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
      commit_seq bigint NOT NULL DEFAULT 0,
      PRIMARY KEY (owner, projection, sync, series_id, ts));
    ALTER TABLE ${db.schema}.time_series_points ADD COLUMN IF NOT EXISTS object_type text;
    ALTER TABLE ${db.schema}.time_series_points ADD COLUMN IF NOT EXISTS object_id text;
    ALTER TABLE ${db.schema}.time_series_points ADD COLUMN IF NOT EXISTS classification jsonb;
    ALTER TABLE ${db.schema}.time_series_points ADD COLUMN IF NOT EXISTS markings jsonb;
    CREATE INDEX IF NOT EXISTS time_series_points_range
      ON ${db.schema}.time_series_points(owner, projection, sync, series_id, ts DESC);
    CREATE INDEX IF NOT EXISTS time_series_points_crs_meta
      ON ${db.schema}.time_series_points(owner, projection, sync, series_id)
      WHERE crs IS NOT NULL;
    CREATE INDEX IF NOT EXISTS time_series_points_bound_object
      ON ${db.schema}.time_series_points(owner, projection, sync, series_id, recorded_at DESC)
      WHERE object_type IS NOT NULL AND object_id IS NOT NULL;
    CREATE INDEX IF NOT EXISTS time_series_points_classification
      ON ${db.schema}.time_series_points(owner, projection, sync, series_id, recorded_at DESC)
      WHERE classification IS NOT NULL;
    CREATE INDEX IF NOT EXISTS time_series_points_markings
      ON ${db.schema}.time_series_points(owner, projection, sync, series_id, recorded_at DESC)
      WHERE markings IS NOT NULL;`);
}

const MAX_TIME_SERIES_SCAN_ROWS = 250_000;

function canonicalTimestamptzMicros(iso: string): bigint {
  const match = /^(\d{4})-(\d{2})-(\d{2})[Tt ](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(Z|z|([+-])(\d{2}):(\d{2}))$/.exec(iso.trim());
  if (!match) {
    const ms = Date.parse(iso);
    return Number.isFinite(ms) ? BigInt(Math.trunc(ms)) * 1000n : 0n;
  }
  const [, y, mo, d, h, mi, s, fracRaw, tz, sign, tzh, tzm] = match;
  const baseMs = Date.UTC(Number(y), Number(mo) - 1, Number(d), Number(h), Number(mi), Number(s));
  let micros = 0n;
  if (fracRaw) {
    const padded = fracRaw.padEnd(7, '0');
    micros = BigInt(padded.slice(0, 6));
    if (Number(padded[6]) >= 5) micros += 1n;
  }
  let offsetMicros = 0n;
  if (tz && tz !== 'Z' && tz !== 'z') {
    const offsetMins = BigInt(Number(tzh) * 60 + Number(tzm));
    offsetMicros = offsetMins * 60_000_000n * (sign === '+' ? 1n : -1n);
  }
  return BigInt(baseMs) * 1000n + micros - offsetMicros;
}

function normalizeMarkings(markings: readonly string[] | null | undefined): string[] | undefined {
  if (!markings || !markings.length) return undefined;
  return [...new Set(markings)].sort();
}

function timeSeriesRefColumns(model: PublishedOntology): { type: string; prop: string }[] {
  const pairs: { type: string; prop: string }[] = [];
  for (const [typeName, def] of model.objects) {
    if (typeName === 'OntologyScenario') continue;
    for (const [propName, prop] of Object.entries(def.properties)) {
      if (prop.derived) continue;
      const schema = prop.schema as Record<string, unknown> | undefined;
      if (!schema) continue;
      const fmt = schema.format;
      const props = schema.properties as Record<string, unknown> | undefined;
      const allowsObject = schema.type === 'object' || (Array.isArray(schema.type) && schema.type.includes('object'));
      if (
        fmt === timeSeriesRefFormat ||
        fmt === geotemporalSeriesRefFormat ||
        (allowsObject && (!props || (Object.hasOwn(props, 'sync') && Object.hasOwn(props, 'seriesId')))) ||
        schema.type === undefined
      ) {
        pairs.push({ type: typeName, prop: propName });
      }
    }
  }
  return pairs;
}

function extractObjectClassification(model: PublishedOntology, type: string, properties: Record<string, unknown>): Classification | undefined {
  const def = model.objects.get(type);
  const clsProp = def?.classificationProperty;
  const dynamic = clsProp && properties[clsProp] != null ? classificationSchema.safeParse(properties[clsProp]) : undefined;
  return combineClassification(
    model.document.classification,
    def?.classification,
    dynamic?.success ? dynamic.data : undefined,
  );
}

function aggregateValues(values: number[], op: z.output<typeof timeSeriesWindowSchema>['aggregate']): number | null {
  if (op === 'count') return values.length;
  if (!values.length) return null;
  if (op === 'first') return values[0]!;
  if (op === 'last') return values[values.length - 1]!;
  if (op === 'min') return Math.min(...values);
  if (op === 'max') return Math.max(...values);
  const total = values.reduce((a, b) => a + b, 0);
  return op === 'avg' ? total / values.length : total;
}

function applySpatialFilter(
  points: TimeSeriesPoint[],
  filter: z.output<typeof timeSeriesSpatialFilterSchema>,
  seriesCrs?: Crs,
): TimeSeriesPoint[] {
  if (seriesCrs) assertSameCrs(seriesCrs, filter.crs, 'geotemporalSeries');
  return points.filter(point => {
    if (point.lat == null || point.lng == null || !point.crs) return false;
    const geo = { lat: point.lat, lng: point.lng, crs: point.crs };
    if (filter.op === 'withinBBox') return pointMatchesBBox(geo, filter, 'geotemporalSeries');
    if (filter.op === 'withinDistanceMeters') return pointMatchesDistance(geo, filter, 'geotemporalSeries');
    return pointMatchesPolygon(geo, filter as { crs: Crs; polygon: GeoPolygonInput }, 'geotemporalSeries');
  });
}

const MAX_TIME_SERIES_BUCKETS = 50_000;

function computeWindows(
  points: TimeSeriesPoint[],
  window: z.output<typeof timeSeriesWindowSchema>,
  interpolation: 'none' | 'previous' | 'linear',
  fromMs?: number,
  toMs?: number,
): TimeSeriesBucket[] {
  const numericPoints = points
    .filter(p => typeof p.value === 'number' && Number.isFinite(p.value))
    .map(p => ({ t: Date.parse(p.ts), v: p.value as number }))
    .sort((a, b) => a.t - b.t);
  if (!numericPoints.length) return [];
  const stepMs = window.kind === 'tumbling' ? window.sizeMs : (window.stepMs ?? window.sizeMs);
  const start = fromMs ?? Math.floor(numericPoints[0]!.t / stepMs) * stepMs;
  const end = toMs ?? numericPoints[numericPoints.length - 1]!.t + 1;
  if (end <= start) return [];
  if (interpolation !== 'none') {
    const estimatedBuckets = Math.ceil((end - start) / stepMs);
    if (estimatedBuckets > MAX_TIME_SERIES_BUCKETS) {
      throw new InvalidInput(`Interpolated time series window exceeds maximum of ${MAX_TIME_SERIES_BUCKETS} buckets; widen stepMs or narrow time range`);
    }
  }
  const rawBuckets: { start: number; end: number; value: number | null; count: number; interpolated: boolean }[] = [];
  let leftIdx = 0;
  let bStart = start;
  while (bStart < end && rawBuckets.length < MAX_TIME_SERIES_BUCKETS) {
    const bEnd = bStart + window.sizeMs;
    while (leftIdx < numericPoints.length && numericPoints[leftIdx]!.t < bStart) leftIdx++;
    if (interpolation === 'none' && leftIdx < numericPoints.length && numericPoints[leftIdx]!.t >= bEnd) {
      // Jump straight to the first bucket whose window [k*stepMs+start, +sizeMs) can cover numericPoints[leftIdx].t.
      const minStartForPoint = numericPoints[leftIdx]!.t - window.sizeMs + 1;
      const nextK = Math.max(1, Math.ceil((minStartForPoint - start) / stepMs));
      const jumped = start + nextK * stepMs;
      bStart = jumped > bStart ? jumped : bStart + stepMs;
      continue;
    }
    if (interpolation === 'none' && leftIdx >= numericPoints.length) break;
    const vals: number[] = [];
    for (let j = leftIdx; j < numericPoints.length && numericPoints[j]!.t < bEnd; j++) {
      vals.push(numericPoints[j]!.v);
    }
    if (vals.length || interpolation !== 'none') {
      rawBuckets.push({
        start: bStart,
        end: bEnd,
        value: aggregateValues(vals, window.aggregate),
        count: vals.length,
        interpolated: false,
      });
    }
    bStart += stepMs;
  }

  if (interpolation === 'previous') {
    let prev: number | null = null;
    for (const b of rawBuckets) {
      if (b.value !== null) prev = b.value;
      else if (prev !== null) {
        b.value = prev;
        b.interpolated = true;
      }
    }
  } else if (interpolation === 'linear') {
    let left = -1;
    let i = 0;
    const n = rawBuckets.length;
    while (i < n) {
      if (rawBuckets[i]!.value !== null) {
        left = i;
        i++;
        continue;
      }
      let right = i + 1;
      while (right < n && rawBuckets[right]!.value === null) right++;
      if (left >= 0 && right < n) {
        const leftVal = rawBuckets[left]!.value!;
        const span = right - left;
        const delta = rawBuckets[right]!.value! - leftVal;
        for (let k = i; k < right; k++) {
          rawBuckets[k]!.value = leftVal + ((k - left) / span) * delta;
          rawBuckets[k]!.interpolated = true;
        }
      }
      left = right;
      i = right + 1;
    }
  }

  return rawBuckets.map(b => ({
    bucketStart: new Date(b.start).toISOString(),
    bucketEnd: new Date(b.end).toISOString(),
    value: b.value,
    count: b.count,
    ...(b.interpolated ? { interpolated: true } : {}),
  }));
}

export class TimeSeriesSync {
  constructor(private readonly db: Database) {}

  private async projectionLineage(model: PublishedOntology, client?: import('./database.js').Sql): Promise<string[]> {
    const { rows } = await this.db.query<{ projection: string }>(
      `WITH RECURSIVE lineage(digest, projection, prepared_from, depth) AS (
         SELECT digest, projection, prepared_from, 0
         FROM ${this.db.schema}.releases WHERE digest=$1
         UNION ALL
         SELECT r.digest, r.projection, r.prepared_from, l.depth + 1
         FROM ${this.db.schema}.releases r JOIN lineage l ON r.digest=l.prepared_from
         WHERE l.depth < 1024
       )
       SELECT projection FROM (
         SELECT projection, min(depth) AS first_depth
         FROM lineage
         WHERE projection IS NOT NULL
         GROUP BY projection
       ) ordered
       ORDER BY first_depth ASC`,
      [model.release],
      client,
    );
    const list = rows.map(r => r.projection);
    return list.includes(model.projection) ? list : [model.projection, ...list];
  }

  private async findSeriesReferrers(
    model: PublishedOntology,
    owner: string,
    sync: string,
    seriesId: string,
    client?: Sql,
    exclude?: { type: string; id: string },
  ): Promise<{ type: string; id: string; prop: string; properties: Record<string, unknown> }[]> {
    const columns = timeSeriesRefColumns(model);
    if (!columns.length) return [];
    const values: unknown[] = [model.projection, owner, JSON.stringify(columns), sync, seriesId];
    const excludeClause = exclude
      ? (() => {
          values.push(exclude.type, exclude.id);
          return ` AND NOT (o.type=$${values.length - 1} AND o.id=$${values.length})`;
        })()
      : '';
    const { rows } = await this.db.query<{ type: string; id: string; prop: string; properties: Record<string, unknown> }>(
      `SELECT o.type, o.id, r.prop, o.properties
       FROM ${this.db.schema}.objects o
       JOIN jsonb_to_recordset($3::jsonb) AS r(type text, prop text) ON r.type=o.type
       WHERE o.projection=$1 AND o.owner=$2
         AND jsonb_typeof(o.properties->r.prop)='object'
         AND o.properties->r.prop->>'sync'=$4
         AND o.properties->r.prop->>'seriesId'=$5${excludeClause}`,
      values,
      client,
    );
    return rows;
  }

  private async findSeriesReferrersBatch(
    model: PublishedOntology,
    owner: string,
    pairs: readonly { sync: string; seriesId: string }[],
    client?: Sql,
  ): Promise<Map<string, { type: string; id: string; prop: string; properties: Record<string, unknown> }[]>> {
    const bySeries = new Map<string, { type: string; id: string; prop: string; properties: Record<string, unknown> }[]>();
    if (!pairs.length) return bySeries;
    const columns = timeSeriesRefColumns(model);
    if (!columns.length) return bySeries;
    const { rows } = await this.db.query<{
      sync: string;
      series_id: string;
      type: string;
      id: string;
      prop: string;
      properties: Record<string, unknown>;
    }>(
      `SELECT p.sync, p.series_id, o.type, o.id, r.prop, o.properties
       FROM ${this.db.schema}.objects o
       JOIN jsonb_to_recordset($3::jsonb) AS r(type text, prop text) ON r.type=o.type
       JOIN jsonb_to_recordset($4::jsonb) AS p(sync text, series_id text)
         ON jsonb_typeof(o.properties->r.prop)='object'
        AND o.properties->r.prop->>'sync'=p.sync
        AND o.properties->r.prop->>'seriesId'=p.series_id
       WHERE o.projection=$1 AND o.owner=$2`,
      [
        model.projection,
        owner,
        JSON.stringify(columns),
        JSON.stringify(pairs.map(p => ({ sync: p.sync, series_id: p.seriesId }))),
      ],
      client,
    );
    for (const row of rows) {
      const key = `${row.sync}\0${row.series_id}`;
      const list = bySeries.get(key) ?? [];
      list.push({ type: row.type, id: row.id, prop: row.prop, properties: row.properties });
      bySeries.set(key, list);
    }
    return bySeries;
  }

  private assertMarkingsAuthorized(access: Access, markings: readonly string[]) {
    for (const marking of markings) {
      if (!access.securityMarkings.includes(marking)) {
        throw new PermissionDenied('Required time series markings are unavailable');
      }
    }
    if (markings.length) {
      access.useModelData(marksClassification([...markings]));
      access.observeReadMarkings(markings);
    }
  }

  async ingest(access: Access, model: PublishedOntology, raw: unknown) {
    if (model.scenario) throw new Conflict('Time series ingestion requires a live publication');
    const input = ingestTimeSeriesSchema.parse(raw);
    await access.refresh();
    access.require(model.document.id, 'view_definition', model.document.id);
    if (input.datasource) {
      access.definition(model, 'datasource', input.datasource);
      access.require(model.document.id, 'ingest_source' as Permission, `${model.document.id}/datasource/${input.datasource}`);
      const source = model.sources.get(input.datasource);
      if (!source) throw new NotFound('Datasource mapping is unavailable');
      const provider = model.functions.get(source.function)?.source;
      if (provider) access.source(model, provider);
    } else {
      access.require(model.document.id, 'ingest_source' as Permission, `${model.document.id}/timeseries/${input.sync}`);
    }
    const inputMarkings = normalizeMarkings(input.markings);
    if (input.classification) {
      access.requireDataClassification(input.classification);
    }
    if (inputMarkings) {
      this.assertMarkingsAuthorized(access, inputMarkings);
    }
    const crsSet = new Set(input.points.flatMap(p => (p.crs ? [p.crs] : [])));
    if (crsSet.size > 1) throw new Conflict('Cross-CRS geotemporal series points are forbidden within one batch');
    const incomingCrs = [...crsSet][0];
    const targetOwner = access.principal.owner;
    const actorOwner = access.actorOwner;
    access.requireWriteScope(targetOwner);

    return this.db.withOwner(actorOwner, () =>
      this.db.transaction(async client => {
        await this.db.setOwner(client, actorOwner);
        // Scope under shared publication lock so concurrent Ontology activation never orphans an in-flight batch.
        await this.db.query('SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))', [
          this.db.lockKey('publication', model.document.id),
        ], client);
        const activeRelease = (
          await this.db.query<{ release: string }>(
            `SELECT release FROM ${this.db.schema}.ontology WHERE id=$1`,
            [model.document.id],
            client,
          )
        ).rows[0]?.release;
        if (activeRelease !== model.release) {
          throw new Conflict('Time series ingestion requires the current active publication');
        }
        await this.db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))', [
          this.db.lockKey('time-series-crs', targetOwner, model.document.id, input.sync, input.seriesId),
        ], client);
        const projections = await this.projectionLineage(model, client);
        if (incomingCrs) {
          const priorCrs = (
            await this.db.query<{ crs: string }>(
              `SELECT crs FROM ${this.db.schema}.time_series_points
                WHERE owner=$1 AND projection=ANY($2::text[]) AND sync=$3 AND series_id=$4 AND crs IS NOT NULL LIMIT 1`,
              [targetOwner, projections, input.sync, input.seriesId],
              client,
            )
          ).rows[0]?.crs;
          if (priorCrs && priorCrs !== incomingCrs) {
            throw new Conflict(`Cross-CRS geotemporal series points are forbidden: stored ${priorCrs} vs incoming ${incomingCrs}`);
          }
        }

        // Resolve & enforce series ownership, classification, and markings across lineage.
        const priorBinding = (
          await this.db.query<{
            bound_object: { type: string; id: string } | null;
            prior_classification: unknown;
            prior_markings: unknown;
          }>(
            `SELECT
              (SELECT jsonb_build_object('type', object_type, 'id', object_id)
               FROM ${this.db.schema}.time_series_points
               WHERE owner=$1 AND projection=ANY($2::text[]) AND sync=$3 AND series_id=$4
                 AND object_type IS NOT NULL AND object_id IS NOT NULL
               ORDER BY recorded_at DESC LIMIT 1) AS bound_object,
              (SELECT classification
               FROM ${this.db.schema}.time_series_points
               WHERE owner=$1 AND projection=ANY($2::text[]) AND sync=$3 AND series_id=$4
                 AND classification IS NOT NULL
               ORDER BY recorded_at DESC LIMIT 1) AS prior_classification,
              (SELECT markings
               FROM ${this.db.schema}.time_series_points
               WHERE owner=$1 AND projection=ANY($2::text[]) AND sync=$3 AND series_id=$4
                 AND markings IS NOT NULL
               ORDER BY recorded_at DESC LIMIT 1) AS prior_markings`,
            [targetOwner, projections, input.sync, input.seriesId],
            client,
          )
        ).rows[0];

        const priorClassificationParsed = priorBinding?.prior_classification != null
          ? classificationSchema.safeParse(priorBinding.prior_classification)
          : undefined;
        const priorClassification = priorClassificationParsed?.success ? priorClassificationParsed.data : undefined;
        if (priorClassification) {
          access.requireDataClassification(priorClassification);
        }
        const priorMarkingsParsed = priorBinding?.prior_markings != null
          ? z.array(z.string()).safeParse(priorBinding.prior_markings)
          : undefined;
        const priorMarkings = normalizeMarkings(priorMarkingsParsed?.success ? priorMarkingsParsed.data : undefined);
        if (priorMarkings) {
          this.assertMarkingsAuthorized(access, priorMarkings);
        }

        const boundObject = priorBinding?.bound_object ?? null;
        let boundObjectType: string | null = boundObject?.type ?? null;
        let boundObjectId: string | null = boundObject?.id ?? null;
        let autoClassification: Classification | undefined;

        if (input.object) {
          if (boundObject && (boundObject.type !== input.object.type || boundObject.id !== input.object.id)) {
            throw new Conflict('Time series is already bound to another object');
          }
          const graph = new Objects(this.db, model, access, client);
          await graph.read(input.object);
          const objOwner = await graph.readScopeOwner(input.object);
          if (objOwner !== targetOwner) {
            throw new Conflict('Time series target scope differs from bound object scope');
          }
          boundObjectType = input.object.type;
          boundObjectId = input.object.id;
        } else if (boundObject) {
          if (model.objects.has(boundObject.type) && access.canRead(model, boundObject.type)) {
            const graph = new Objects(this.db, model, access, client);
            await graph.read(boundObject).catch(err => {
              if (err instanceof NotFound) return;
              throw err;
            });
          }
        } else {
          const referrers = await this.findSeriesReferrers(model, targetOwner, input.sync, input.seriesId, client);
          const uniqueObjects = [...new Map(referrers.map(r => [`${r.type}\0${r.id}`, r])).values()];
          if (uniqueObjects.length === 1) {
            const ownerObj = uniqueObjects[0]!;
            boundObjectType = ownerObj.type;
            boundObjectId = ownerObj.id;
            const objCls = extractObjectClassification(model, ownerObj.type, ownerObj.properties);
            if (objCls && isProtected(objCls)) {
              autoClassification = objCls;
            }
          }
        }

        const effectiveClassification =
          priorClassification || input.classification || autoClassification
            ? combineClassification(priorClassification, input.classification, autoClassification)
            : null;
        const effectiveMarkings = normalizeMarkings([...(priorMarkings ?? []), ...(inputMarkings ?? [])]) ?? null;

        const commitSeq = await latestCommit(this.db, targetOwner, client);
        const now = new Date().toISOString();
        // Deduplicate equal timestamps within a single batch (keeping the latest observedAt / last occurrence)
        // so PostgreSQL ON CONFLICT DO UPDATE never raises SQLSTATE 21000.
        const deduped = new Map<
          bigint,
          {
            obsMicros: bigint;
            row: {
              ts: string;
              value_num: number | null;
              value_str: string | null;
              lat: number | null;
              lng: number | null;
              altitude: number | null;
              speed: number | null;
              crs: Crs | null;
              observed_at: string;
            };
          }
        >();
        for (const p of input.points) {
          const observedAt = p.observedAt ?? now;
          const tsKey = canonicalTimestamptzMicros(p.ts);
          const obsMicros = canonicalTimestamptzMicros(observedAt);
          const existing = deduped.get(tsKey);
          if (!existing || obsMicros >= existing.obsMicros) {
            deduped.set(tsKey, {
              obsMicros,
              row: {
                ts: p.ts,
                value_num: p.value ?? null,
                value_str: p.valueStr ?? null,
                lat: p.lat ?? null,
                lng: p.lng ?? null,
                altitude: p.altitude ?? null,
                speed: p.speed ?? null,
                crs: p.crs ?? null,
                observed_at: observedAt,
              },
            });
          }
        }
        const rows = [...deduped.values()].map(entry => entry.row);
        await this.db.query(
          `INSERT INTO ${this.db.schema}.time_series_points(
              owner,projection,sync,series_id,ts,value_num,value_str,lat,lng,altitude,speed,crs,observed_at,commit_seq,
              object_type,object_id,classification,markings)
            SELECT $1,$2,$3,$4,r.ts,r.value_num,r.value_str,r.lat,r.lng,r.altitude,r.speed,r.crs,r.observed_at,$5::bigint,
              $7::text,$8::text,$9::jsonb,$10::jsonb
            FROM jsonb_to_recordset($6::jsonb) AS r(
              ts timestamptz,value_num double precision,value_str text,lat double precision,lng double precision,
              altitude double precision,speed double precision,crs text,observed_at timestamptz)
            ON CONFLICT (owner,projection,sync,series_id,ts) DO UPDATE SET
              value_num=excluded.value_num,value_str=excluded.value_str,lat=excluded.lat,lng=excluded.lng,
              altitude=excluded.altitude,speed=excluded.speed,crs=excluded.crs,
              observed_at=excluded.observed_at,recorded_at=clock_timestamp(),commit_seq=excluded.commit_seq,
              object_type=COALESCE(excluded.object_type, ${this.db.schema}.time_series_points.object_type),
              object_id=COALESCE(excluded.object_id, ${this.db.schema}.time_series_points.object_id),
              classification=COALESCE(excluded.classification, ${this.db.schema}.time_series_points.classification),
              markings=COALESCE(excluded.markings, ${this.db.schema}.time_series_points.markings)
            WHERE excluded.observed_at >= ${this.db.schema}.time_series_points.observed_at`,
          [
            targetOwner,
            model.projection,
            input.sync,
            input.seriesId,
            commitSeq,
            JSON.stringify(rows),
            boundObjectType,
            boundObjectId,
            effectiveClassification ? JSON.stringify(effectiveClassification) : null,
            effectiveMarkings ? JSON.stringify(effectiveMarkings) : null,
          ],
          client,
        );
        this.db.recordTouchedScope(client, targetOwner);
        await access.refresh(client);
        return { sync: input.sync, seriesId: input.seriesId, written: rows.length };
      }),
    );
  }

  async ingestBatch(access: Access, model: PublishedOntology, raw: unknown) {
    if (model.scenario) throw new Conflict('Time series ingestion requires a live publication');
    const batch = ingestTimeSeriesBatchSchema.parse(raw);
    await access.refresh();
    access.require(model.document.id, 'view_definition', model.document.id);

    const authorizedDatasources = new Set<string>();
    const authorizedSyncs = new Set<string>();
    const incomingCrsBySeries = new Map<string, Crs>();
    const incomingObjectBySeries = new Map<string, { type: string; id: string }>();
    const incomingClsBySeries = new Map<string, Classification>();
    const incomingMarkingsBySeries = new Map<string, Set<string>>();
    const distinctSeries = new Map<string, { sync: string; seriesId: string }>();

    for (const item of batch.items) {
      if (item.datasource) {
        if (!authorizedDatasources.has(item.datasource)) {
          access.definition(model, 'datasource', item.datasource);
          access.require(model.document.id, 'ingest_source' as Permission, `${model.document.id}/datasource/${item.datasource}`);
          const source = model.sources.get(item.datasource);
          if (!source) throw new NotFound('Datasource mapping is unavailable');
          const provider = model.functions.get(source.function)?.source;
          if (provider) access.source(model, provider);
          authorizedDatasources.add(item.datasource);
        }
      } else if (!authorizedSyncs.has(item.sync)) {
        access.require(model.document.id, 'ingest_source' as Permission, `${model.document.id}/timeseries/${item.sync}`);
        authorizedSyncs.add(item.sync);
      }

      const itemMarkings = normalizeMarkings(item.markings);
      if (item.classification) {
        access.requireDataClassification(item.classification);
      }
      if (itemMarkings) {
        this.assertMarkingsAuthorized(access, itemMarkings);
      }

      const crsSet = new Set(item.points.flatMap(p => (p.crs ? [p.crs] : [])));
      if (crsSet.size > 1) throw new Conflict('Cross-CRS geotemporal series points are forbidden within one batch');
      const incomingCrs = [...crsSet][0];
      const seriesKey = `${item.sync}\0${item.seriesId}`;
      distinctSeries.set(seriesKey, { sync: item.sync, seriesId: item.seriesId });

      if (incomingCrs) {
        const prevCrs = incomingCrsBySeries.get(seriesKey);
        if (prevCrs && prevCrs !== incomingCrs) {
          throw new Conflict('Cross-CRS geotemporal series points are forbidden within one batch');
        }
        incomingCrsBySeries.set(seriesKey, incomingCrs);
      }
      if (item.object) {
        const prevObj = incomingObjectBySeries.get(seriesKey);
        if (prevObj && (prevObj.type !== item.object.type || prevObj.id !== item.object.id)) {
          throw new Conflict('Time series is already bound to another object');
        }
        incomingObjectBySeries.set(seriesKey, item.object);
      }
      if (item.classification) {
        const prevCls = incomingClsBySeries.get(seriesKey);
        incomingClsBySeries.set(
          seriesKey,
          prevCls ? combineClassification(prevCls, item.classification)! : item.classification,
        );
      }
      if (itemMarkings) {
        const set = incomingMarkingsBySeries.get(seriesKey) ?? new Set<string>();
        for (const m of itemMarkings) set.add(m);
        incomingMarkingsBySeries.set(seriesKey, set);
      }
    }

    const targetOwner = access.principal.owner;
    const actorOwner = access.actorOwner;
    access.requireWriteScope(targetOwner);

    const orderedSeries = [...distinctSeries.values()].sort((a, b) =>
      (a.sync < b.sync ? -1 : a.sync > b.sync ? 1 : a.seriesId < b.seriesId ? -1 : a.seriesId > b.seriesId ? 1 : 0),
    );
    const lockKeys = orderedSeries
      .map(s => this.db.lockKey('time-series-crs', targetOwner, model.document.id, s.sync, s.seriesId))
      .sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));

    return this.db.withOwner(actorOwner, () =>
      this.db.transaction(async client => {
        await this.db.setOwner(client, actorOwner);
        await this.db.query('SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))', [
          this.db.lockKey('publication', model.document.id),
        ], client);
        const activeRelease = (
          await this.db.query<{ release: string }>(
            `SELECT release FROM ${this.db.schema}.ontology WHERE id=$1`,
            [model.document.id],
            client,
          )
        ).rows[0]?.release;
        if (activeRelease !== model.release) {
          throw new Conflict('Time series ingestion requires the current active publication');
        }
        await this.db.query(
          `SELECT pg_advisory_xact_lock(hashtextextended(k, 0)) FROM unnest($1::text[]) AS k`,
          [lockKeys],
          client,
        );
        const projections = await this.projectionLineage(model, client);

        if (incomingCrsBySeries.size > 0) {
          const crsPairs = [...incomingCrsBySeries.keys()].map(key => distinctSeries.get(key)!);
          const { rows: crsRows } = await this.db.query<{ sync: string; series_id: string; crs: string }>(
            `SELECT p.sync, p.series_id, hit.crs
             FROM jsonb_to_recordset($3::jsonb) AS p(sync text, series_id text)
             CROSS JOIN LATERAL (
               SELECT t.crs
               FROM ${this.db.schema}.time_series_points t
               WHERE t.owner=$1 AND t.projection=ANY($2::text[])
                 AND t.sync=p.sync AND t.series_id=p.series_id
                 AND t.crs IS NOT NULL
               LIMIT 1
             ) hit`,
            [
              targetOwner,
              projections,
              JSON.stringify(crsPairs.map(p => ({ sync: p.sync, series_id: p.seriesId }))),
            ],
            client,
          );
          for (const row of crsRows) {
            const incomingCrs = incomingCrsBySeries.get(`${row.sync}\0${row.series_id}`);
            if (incomingCrs && row.crs !== incomingCrs) {
              throw new Conflict(`Cross-CRS geotemporal series points are forbidden: stored ${row.crs} vs incoming ${incomingCrs}`);
            }
          }
        }

        const { rows: priorRows } = await this.db.query<{
          sync: string;
          series_id: string;
          bound_object: { type: string; id: string } | null;
          prior_classification: unknown;
          prior_markings: unknown;
        }>(
          `SELECT p.sync, p.series_id,
            (SELECT jsonb_build_object('type', t.object_type, 'id', t.object_id)
             FROM ${this.db.schema}.time_series_points t
             WHERE t.owner=$1 AND t.projection=ANY($2::text[]) AND t.sync=p.sync AND t.series_id=p.series_id
               AND t.object_type IS NOT NULL AND t.object_id IS NOT NULL
             ORDER BY t.recorded_at DESC LIMIT 1) AS bound_object,
            (SELECT t.classification
             FROM ${this.db.schema}.time_series_points t
             WHERE t.owner=$1 AND t.projection=ANY($2::text[]) AND t.sync=p.sync AND t.series_id=p.series_id
               AND t.classification IS NOT NULL
             ORDER BY t.recorded_at DESC LIMIT 1) AS prior_classification,
            (SELECT t.markings
             FROM ${this.db.schema}.time_series_points t
             WHERE t.owner=$1 AND t.projection=ANY($2::text[]) AND t.sync=p.sync AND t.series_id=p.series_id
               AND t.markings IS NOT NULL
             ORDER BY t.recorded_at DESC LIMIT 1) AS prior_markings
           FROM jsonb_to_recordset($3::jsonb) AS p(sync text, series_id text)`,
          [
            targetOwner,
            projections,
            JSON.stringify(orderedSeries.map(s => ({ sync: s.sync, series_id: s.seriesId }))),
          ],
          client,
        );
        const priorBySeries = new Map(priorRows.map(r => [`${r.sync}\0${r.series_id}`, r]));

        const unboundPairs: { sync: string; seriesId: string }[] = [];
        for (const s of orderedSeries) {
          const key = `${s.sync}\0${s.seriesId}`;
          const prior = priorBySeries.get(key);
          if (!incomingObjectBySeries.has(key) && !prior?.bound_object) {
            unboundPairs.push(s);
          }
        }
        const referrersBySeries = unboundPairs.length
          ? await this.findSeriesReferrersBatch(model, targetOwner, unboundPairs, client)
          : new Map();

        const resolvedMetaBySeries = new Map<
          string,
          {
            boundObjectType: string | null;
            boundObjectId: string | null;
            effectiveClassification: Classification | null;
            effectiveMarkings: string[] | null;
          }
        >();
        const graph = new Objects(this.db, model, access, client);
        const verifiedExplicitObjects = new Set<string>();
        const checkedExistingObjects = new Set<string>();

        for (const s of orderedSeries) {
          const key = `${s.sync}\0${s.seriesId}`;
          const prior = priorBySeries.get(key);
          const priorClsParsed = prior?.prior_classification != null
            ? classificationSchema.safeParse(prior.prior_classification)
            : undefined;
          const priorClassification = priorClsParsed?.success ? priorClsParsed.data : undefined;
          if (priorClassification) {
            access.requireDataClassification(priorClassification);
          }
          const priorMarkingsParsed = prior?.prior_markings != null
            ? z.array(z.string()).safeParse(prior.prior_markings)
            : undefined;
          const priorMarkings = normalizeMarkings(priorMarkingsParsed?.success ? priorMarkingsParsed.data : undefined);
          if (priorMarkings) {
            this.assertMarkingsAuthorized(access, priorMarkings);
          }

          const boundObject = prior?.bound_object ?? null;
          const incomingObject = incomingObjectBySeries.get(key);
          let boundObjectType: string | null = boundObject?.type ?? null;
          let boundObjectId: string | null = boundObject?.id ?? null;
          let autoClassification: Classification | undefined;

          if (incomingObject) {
            if (boundObject && (boundObject.type !== incomingObject.type || boundObject.id !== incomingObject.id)) {
              throw new Conflict('Time series is already bound to another object');
            }
            const objKey = `${incomingObject.type}\0${incomingObject.id}`;
            if (!verifiedExplicitObjects.has(objKey)) {
              await graph.read(incomingObject);
              const objOwner = await graph.readScopeOwner(incomingObject);
              if (objOwner !== targetOwner) {
                throw new Conflict('Time series target scope differs from bound object scope');
              }
              verifiedExplicitObjects.add(objKey);
            }
            boundObjectType = incomingObject.type;
            boundObjectId = incomingObject.id;
          } else if (boundObject) {
            const objKey = `${boundObject.type}\0${boundObject.id}`;
            if (
              !verifiedExplicitObjects.has(objKey) &&
              !checkedExistingObjects.has(objKey) &&
              model.objects.has(boundObject.type) &&
              access.canRead(model, boundObject.type)
            ) {
              await graph.read(boundObject).catch(err => {
                if (err instanceof NotFound) return;
                throw err;
              });
              checkedExistingObjects.add(objKey);
            }
          } else {
            const referrers = referrersBySeries.get(key) ?? [];
            const uniqueObjects = [...new Map(referrers.map((r: { type: string; id: string; prop: string; properties: Record<string, unknown> }) => [`${r.type}\0${r.id}`, r])).values()] as { type: string; id: string; prop: string; properties: Record<string, unknown> }[];
            if (uniqueObjects.length === 1) {
              const ownerObj = uniqueObjects[0]!;
              boundObjectType = ownerObj.type;
              boundObjectId = ownerObj.id;
              const objCls = extractObjectClassification(model, ownerObj.type, ownerObj.properties);
              if (objCls && isProtected(objCls)) {
                autoClassification = objCls;
              }
            }
          }

          const itemCls = incomingClsBySeries.get(key);
          const effectiveClassification =
            priorClassification || itemCls || autoClassification
              ? combineClassification(priorClassification, itemCls, autoClassification) ?? null
              : null;
          const itemMks = incomingMarkingsBySeries.get(key);
          const effectiveMarkings =
            normalizeMarkings([...(priorMarkings ?? []), ...(itemMks ? [...itemMks] : [])]) ?? null;

          resolvedMetaBySeries.set(key, {
            boundObjectType,
            boundObjectId,
            effectiveClassification,
            effectiveMarkings,
          });
        }

        const commitSeq = await latestCommit(this.db, targetOwner, client);
        const now = new Date().toISOString();
        const dedupedAll = new Map<
          string,
          {
            obsMicros: bigint;
            row: {
              sync: string;
              series_id: string;
              ts: string;
              value_num: number | null;
              value_str: string | null;
              lat: number | null;
              lng: number | null;
              altitude: number | null;
              speed: number | null;
              crs: Crs | null;
              observed_at: string;
              object_type: string | null;
              object_id: string | null;
              classification: Classification | null;
              markings: string[] | null;
            };
          }
        >();
        const receipts: { sync: string; seriesId: string; written: number }[] = [];

        for (const item of batch.items) {
          const seriesKey = `${item.sync}\0${item.seriesId}`;
          const meta = resolvedMetaBySeries.get(seriesKey)!;
          const itemTsKeys = new Set<bigint>();
          for (const p of item.points) {
            const observedAt = p.observedAt ?? now;
            const tsKey = canonicalTimestamptzMicros(p.ts);
            itemTsKeys.add(tsKey);
            const obsMicros = canonicalTimestamptzMicros(observedAt);
            const dedupKey = `${seriesKey}\0${tsKey.toString()}`;
            const existing = dedupedAll.get(dedupKey);
            if (!existing || obsMicros >= existing.obsMicros) {
              dedupedAll.set(dedupKey, {
                obsMicros,
                row: {
                  sync: item.sync,
                  series_id: item.seriesId,
                  ts: p.ts,
                  value_num: p.value ?? null,
                  value_str: p.valueStr ?? null,
                  lat: p.lat ?? null,
                  lng: p.lng ?? null,
                  altitude: p.altitude ?? null,
                  speed: p.speed ?? null,
                  crs: p.crs ?? null,
                  observed_at: observedAt,
                  object_type: meta.boundObjectType,
                  object_id: meta.boundObjectId,
                  classification: meta.effectiveClassification,
                  markings: meta.effectiveMarkings,
                },
              });
            }
          }
          receipts.push({ sync: item.sync, seriesId: item.seriesId, written: itemTsKeys.size });
        }

        const rows = [...dedupedAll.values()].map(entry => entry.row);
        await this.db.query(
          `INSERT INTO ${this.db.schema}.time_series_points(
              owner,projection,sync,series_id,ts,value_num,value_str,lat,lng,altitude,speed,crs,observed_at,commit_seq,
              object_type,object_id,classification,markings)
            SELECT $1,$2,r.sync,r.series_id,r.ts,r.value_num,r.value_str,r.lat,r.lng,r.altitude,r.speed,r.crs,r.observed_at,$3::bigint,
              r.object_type,r.object_id,r.classification,r.markings
            FROM jsonb_to_recordset($4::jsonb) AS r(
              sync text,series_id text,ts timestamptz,value_num double precision,value_str text,lat double precision,lng double precision,
              altitude double precision,speed double precision,crs text,observed_at timestamptz,
              object_type text,object_id text,classification jsonb,markings jsonb)
            ON CONFLICT (owner,projection,sync,series_id,ts) DO UPDATE SET
              value_num=excluded.value_num,value_str=excluded.value_str,lat=excluded.lat,lng=excluded.lng,
              altitude=excluded.altitude,speed=excluded.speed,crs=excluded.crs,
              observed_at=excluded.observed_at,recorded_at=clock_timestamp(),commit_seq=excluded.commit_seq,
              object_type=COALESCE(excluded.object_type, ${this.db.schema}.time_series_points.object_type),
              object_id=COALESCE(excluded.object_id, ${this.db.schema}.time_series_points.object_id),
              classification=COALESCE(excluded.classification, ${this.db.schema}.time_series_points.classification),
              markings=COALESCE(excluded.markings, ${this.db.schema}.time_series_points.markings)
            WHERE excluded.observed_at >= ${this.db.schema}.time_series_points.observed_at`,
          [targetOwner, model.projection, commitSeq, JSON.stringify(rows)],
          client,
        );
        this.db.recordTouchedScope(client, targetOwner);
        await access.refresh(client);
        return { items: receipts, totalWritten: rows.length };
      }),
    );
  }

  async read(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    kernel?: KernelClient,
    objects?: Pick<Objects, 'read'>,
  ): Promise<TimeSeriesReadResult> {
    const input = readTimeSeriesSchema.parse(raw);
    const graph = objects ?? new Objects(this.db, model, access);
    // Authorizes caller against row policy, cell policy, markings, and model clearance of the owning Object!
    const object = await graph.read(input.object);
    const rawRef = object.properties[input.property];
    if (rawRef == null) throw new InvalidInput(`Property ${input.property} on ${input.object.type} has no time series reference`);
    const tsRef = timeSeriesRefSchema.safeParse(rawRef);
    const gtsrRef = geotemporalSeriesRefSchema.safeParse(rawRef);
    if (!tsRef.success && !gtsrRef.success) {
      throw new InvalidInput(`Property ${input.property} is not a valid TimeSeriesRef or GeotemporalSeriesRef`);
    }
    const sync = tsRef.success ? tsRef.data.sync : gtsrRef.data!.sync;
    const seriesId = tsRef.success ? tsRef.data.seriesId : gtsrRef.data!.seriesId;
    const seriesCrs = gtsrRef.success ? gtsrRef.data!.crs : undefined;

    if (input.spatialFilter && seriesCrs) {
      assertSameCrs(seriesCrs, input.spatialFilter.crs, input.property);
    }

    const txClient = objects instanceof Objects && objects.client !== this.db.pool ? objects.client : undefined;
    const actorOwner = access.actorOwner;
    const seriesOwner =
      graph instanceof Objects
        ? await graph.readScopeOwner(input.object).catch(() => access.principal.owner)
        : access.principal.owner;
    const projections = await this.projectionLineage(model, txClient);
    const allowKernel = Boolean(kernel && this.db.readsAsOwner(actorOwner) && (await kernel.supports(4)));

    const runWithOwner = <T>(fn: () => Promise<T>) =>
      txClient ? fn() : this.db.withOwner(actorOwner, fn);

    // Confused-deputy verification: verify ownership binding and ensure no restricted sibling object
    // owns this (sync, seriesId) in the same scope before touching DataFusion or PostgreSQL points.
    const { hasPointSecurity } = await runWithOwner(async () => {
      const bindingMeta = (
        await this.db.query<{ foreign_bound: boolean | null; has_point_security: boolean | null }>(
          `SELECT
             bool_or(object_type IS NOT NULL AND (object_type <> $5 OR object_id <> $6)) AS foreign_bound,
             bool_or(classification IS NOT NULL OR markings IS NOT NULL) AS has_point_security
           FROM ${this.db.schema}.time_series_points
           WHERE owner=$1 AND projection=ANY($2::text[]) AND sync=$3 AND series_id=$4`,
          [seriesOwner, projections, sync, seriesId, input.object.type, input.object.id],
          txClient,
        )
      ).rows[0];
      if (bindingMeta?.foreign_bound) {
        throw new PermissionDenied('Time series is bound to another object');
      }
      const otherReferrers = await this.findSeriesReferrers(
        model,
        seriesOwner,
        sync,
        seriesId,
        txClient,
        input.object,
      );
      for (const other of otherReferrers) {
        if (!access.canRead(model, other.type)) {
          throw new PermissionDenied('Time series is bound to an unauthorized object');
        }
        if (!access.rowAllowed(model, other.type, other.properties)) {
          throw new PermissionDenied('Time series is bound to a restricted object');
        }
        const otherCls = extractObjectClassification(model, other.type, other.properties);
        if (otherCls && isProtected(otherCls)) {
          access.requireDataClassification(otherCls);
        }
        if (!access.cell(model, other.type, other.prop, other.properties)) {
          throw new PermissionDenied('Time series property on owning object is restricted');
        }
        access.observeRowClassification(model, other.type, other.properties);
      }
      return { hasPointSecurity: Boolean(bindingMeta?.has_point_security) };
    });

    // Prefer Rust DataFusion kernel (Protocol >= 4, which supports multi-projection lineage + actorOwner) when available
    // and no per-point classification/markings filtering is needed!
    if (allowKernel && !hasPointSecurity) {
      const kernelRes = await kernel!.queryTimeSeries({
        owner: seriesOwner,
        ...(actorOwner !== seriesOwner ? { actorOwner } : {}),
        projection: model.projection,
        ...(projections.length > 1 ? { projections } : {}),
        sync,
        seriesId,
        from: input.from,
        to: input.to,
        limit: input.limit,
        window: input.window,
        interpolation: input.interpolation,
        spatialFilter: input.spatialFilter,
      });
      if (kernelRes) {
        return {
          sync,
          seriesId,
          ...(seriesCrs ? { crs: seriesCrs } : {}),
          engine: 'datafusion',
          ...(kernelRes.points ? { points: kernelRes.points } : {}),
          ...(kernelRes.buckets ? { buckets: kernelRes.buckets } : {}),
        };
      }
    }

    // Exact PostgreSQL + TypeScript reference fallback across release/projection lineage.
    // Reuse active transaction client when inside an edit/Scenario tx; otherwise enter `withOwner` for RLS!
    const runFallback = async () => {
      const needsPostLimit = Boolean(input.spatialFilter || input.window);
      const sqlLimit = needsPostLimit ? MAX_TIME_SERIES_SCAN_ROWS + 1 : input.limit;
      let sql: string;
      let values: unknown[];
      if (projections.length === 1) {
        values = [seriesOwner, projections[0]!, sync, seriesId, input.object.type, input.object.id];
        const clauses = [
          'owner=$1',
          'projection=$2',
          'sync=$3',
          'series_id=$4',
          '(object_type IS NULL OR (object_type=$5 AND object_id=$6))',
        ];
        const clsPred = access.dataClassificationSql(values, 'classification');
        clauses.push(`(classification IS NULL OR ${clsPred})`);
        values.push(JSON.stringify(access.securityMarkings));
        clauses.push(`(markings IS NULL OR COALESCE(NULLIF(markings,'null'::jsonb),'[]'::jsonb) <@ $${values.length}::jsonb)`);
        if (input.from) {
          values.push(input.from);
          clauses.push(`ts>=$${values.length}::timestamptz`);
        }
        if (input.to) {
          values.push(input.to);
          clauses.push(`ts<$${values.length}::timestamptz`);
        }
        values.push(sqlLimit);
        sql = `SELECT ts,value_num,value_str,lat,lng,altitude,speed,crs,observed_at,object_type,object_id,classification,markings
          FROM ${this.db.schema}.time_series_points
          WHERE ${clauses.join(' AND ')}
          ORDER BY ts ASC LIMIT $${values.length}`;
      } else {
        values = [seriesOwner, projections, sync, seriesId];
        const innerClauses: string[] = [];
        if (input.from) {
          values.push(input.from);
          innerClauses.push(`t.ts>=$${values.length}::timestamptz`);
        }
        if (input.to) {
          values.push(input.to);
          innerClauses.push(`t.ts<$${values.length}::timestamptz`);
        }
        const innerWhere = innerClauses.length ? `WHERE ${innerClauses.join(' AND ')}` : '';
        values.push(input.object.type, input.object.id);
        const typeParam = `$${values.length - 1}`;
        const idParam = `$${values.length}`;
        const clsPred = access.dataClassificationSql(values, 'merged.classification');
        values.push(JSON.stringify(access.securityMarkings));
        const markingsParam = `$${values.length}`;
        values.push(sqlLimit);
        sql = `SELECT ts,value_num,value_str,lat,lng,altitude,speed,crs,observed_at,object_type,object_id,classification,markings FROM (
            SELECT DISTINCT ON (t.ts)
              t.ts,t.value_num,t.value_str,t.lat,t.lng,t.altitude,t.speed,t.crs,t.observed_at,
              t.object_type,t.object_id,t.classification,t.markings
            FROM unnest($2::text[]) WITH ORDINALITY AS p(proj, ord)
            JOIN ${this.db.schema}.time_series_points t
              ON t.owner=$1 AND t.projection=p.proj AND t.sync=$3 AND t.series_id=$4
            ${innerWhere}
            ORDER BY t.ts ASC, p.ord ASC
          ) merged
          WHERE (merged.object_type IS NULL OR (merged.object_type=${typeParam} AND merged.object_id=${idParam}))
            AND (merged.classification IS NULL OR ${clsPred})
            AND (merged.markings IS NULL OR COALESCE(NULLIF(merged.markings,'null'::jsonb),'[]'::jsonb) <@ ${markingsParam}::jsonb)
          ORDER BY ts ASC LIMIT $${values.length}`;
      }
      const { rows } = await this.db.query<{
        ts: Date;
        value_num: number | null;
        value_str: string | null;
        lat: number | null;
        lng: number | null;
        altitude: number | null;
        speed: number | null;
        crs: Crs | null;
        observed_at: Date;
        object_type: string | null;
        object_id: string | null;
        classification: unknown;
        markings: unknown;
      }>(sql, values, txClient);
      if (needsPostLimit && rows.length > MAX_TIME_SERIES_SCAN_ROWS) {
        throw new LimitExceededError(
          `Time series query exceeds maximum scanned points (${MAX_TIME_SERIES_SCAN_ROWS}); narrow from/to time range`,
          { details: { limit: MAX_TIME_SERIES_SCAN_ROWS } },
        );
      }
      const authorizedPoints: TimeSeriesPoint[] = [];
      for (const r of rows) {
        if (r.object_type != null && (r.object_type !== input.object.type || r.object_id !== input.object.id)) {
          continue;
        }
        if (r.classification != null) {
          const parsedCls = classificationSchema.safeParse(r.classification);
          if (!parsedCls.success) continue;
          if (!access.canSeeModelData(parsedCls.data)) continue;
          try {
            access.requireDataClassification(parsedCls.data);
          } catch (err) {
            if (err instanceof PermissionDenied) continue;
            throw err;
          }
        }
        if (r.markings != null) {
          const parsedMarks = z.array(z.string()).safeParse(r.markings);
          if (!parsedMarks.success) continue;
          if (!parsedMarks.data.every(m => access.securityMarkings.includes(m))) continue;
          if (parsedMarks.data.length) {
            if (!access.canSeeModelData(marksClassification(parsedMarks.data))) continue;
            access.observeClassification(marksClassification(parsedMarks.data));
            access.observeReadMarkings(parsedMarks.data);
          }
        }
        authorizedPoints.push({
          ts: r.ts instanceof Date ? r.ts.toISOString() : String(r.ts),
          ...(r.value_num !== null ? { value: Number(r.value_num) } : {}),
          ...(r.value_str !== null ? { valueStr: r.value_str } : {}),
          ...(r.lat !== null ? { lat: Number(r.lat) } : {}),
          ...(r.lng !== null ? { lng: Number(r.lng) } : {}),
          ...(r.altitude !== null ? { altitude: Number(r.altitude) } : {}),
          ...(r.speed !== null ? { speed: Number(r.speed) } : {}),
          ...(r.crs !== null ? { crs: r.crs } : {}),
          observedAt: r.observed_at instanceof Date ? r.observed_at.toISOString() : String(r.observed_at),
        });
      }
      let points = authorizedPoints;
      if (input.spatialFilter) {
        points = applySpatialFilter(points, input.spatialFilter, seriesCrs);
      }
      if (input.window) {
        const buckets = computeWindows(
          points,
          input.window,
          input.interpolation,
          input.from ? Date.parse(input.from) : undefined,
          input.to ? Date.parse(input.to) : undefined,
        ).slice(0, input.limit);
        return { sync, seriesId, ...(seriesCrs ? { crs: seriesCrs } : {}), engine: 'postgres' as const, buckets };
      }
      return { sync, seriesId, ...(seriesCrs ? { crs: seriesCrs } : {}), engine: 'postgres' as const, points: points.slice(0, input.limit) };
    };
    return runWithOwner(runFallback);
  }
}
