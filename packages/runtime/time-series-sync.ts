import { z } from 'zod';
import { Conflict, InvalidInput, NotFound } from '../core/identity.js';
import {
  assertSameCrs,
  crsSchema,
  geoshapePolygonInputSchema,
  geotemporalSeriesRefSchema,
  pointMatchesBBox,
  pointMatchesDistance,
  pointMatchesPolygon,
  type Crs,
  type GeoPolygonInput,
} from '../ontology/geospatial.js';
import { objectRefSchema } from '../ontology/schema.js';
import { timeSeriesRefSchema } from '../ontology/time-series.js';
import type { Access, Permission } from './access.js';
import { latestCommit } from './change-feed.js';
import type { Database } from './database.js';
import type { KernelClient } from './kernel/client.js';
import type { PublishedOntology } from './metadata.js';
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
  points: z.array(timeSeriesPointInputSchema).min(1).max(10_000),
});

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
    CREATE INDEX IF NOT EXISTS time_series_points_range
      ON ${db.schema}.time_series_points(owner, projection, sync, series_id, ts DESC);`);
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
    for (let i = 0; i < rawBuckets.length; i++) {
      if (rawBuckets[i]!.value !== null) continue;
      let left = i - 1;
      while (left >= 0 && rawBuckets[left]!.value === null) left--;
      let right = i + 1;
      while (right < rawBuckets.length && rawBuckets[right]!.value === null) right++;
      if (left >= 0 && right < rawBuckets.length) {
        const ratio = (i - left) / (right - left);
        rawBuckets[i]!.value = rawBuckets[left]!.value! + ratio * (rawBuckets[right]!.value! - rawBuckets[left]!.value!);
        rawBuckets[i]!.interpolated = true;
      }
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
    const crsSet = new Set(input.points.flatMap(p => (p.crs ? [p.crs] : [])));
    if (crsSet.size > 1) throw new Conflict('Cross-CRS geotemporal series points are forbidden within one batch');
    const incomingCrs = [...crsSet][0];

    return this.db.withOwner(access.principal.owner, () =>
      this.db.transaction(async client => {
        await this.db.setOwner(client, access.principal.owner);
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
          this.db.lockKey('time-series-crs', access.principal.owner, model.document.id, input.sync, input.seriesId),
        ], client);
        if (incomingCrs) {
          const projections = await this.projectionLineage(model, client);
          const priorCrs = (
            await this.db.query<{ crs: string }>(
              `SELECT crs FROM ${this.db.schema}.time_series_points
                WHERE owner=$1 AND projection=ANY($2::text[]) AND sync=$3 AND series_id=$4 AND crs IS NOT NULL LIMIT 1`,
              [access.principal.owner, projections, input.sync, input.seriesId],
              client,
            )
          ).rows[0]?.crs;
          if (priorCrs && priorCrs !== incomingCrs) {
            throw new Conflict(`Cross-CRS geotemporal series points are forbidden: stored ${priorCrs} vs incoming ${incomingCrs}`);
          }
        }
        const commitSeq = await latestCommit(this.db, access.principal.owner, client);
        const now = new Date().toISOString();
        const rows = input.points.map(p => ({
          ts: p.ts,
          value_num: p.value ?? null,
          value_str: p.valueStr ?? null,
          lat: p.lat ?? null,
          lng: p.lng ?? null,
          altitude: p.altitude ?? null,
          speed: p.speed ?? null,
          crs: p.crs ?? null,
          observed_at: p.observedAt ?? now,
        }));
        await this.db.query(
          `INSERT INTO ${this.db.schema}.time_series_points(
              owner,projection,sync,series_id,ts,value_num,value_str,lat,lng,altitude,speed,crs,observed_at,commit_seq)
            SELECT $1,$2,$3,$4,r.ts,r.value_num,r.value_str,r.lat,r.lng,r.altitude,r.speed,r.crs,r.observed_at,$5::bigint
            FROM jsonb_to_recordset($6::jsonb) AS r(
              ts timestamptz,value_num double precision,value_str text,lat double precision,lng double precision,
              altitude double precision,speed double precision,crs text,observed_at timestamptz)
            ON CONFLICT (owner,projection,sync,series_id,ts) DO UPDATE SET
              value_num=excluded.value_num,value_str=excluded.value_str,lat=excluded.lat,lng=excluded.lng,
              altitude=excluded.altitude,speed=excluded.speed,crs=excluded.crs,
              observed_at=excluded.observed_at,recorded_at=clock_timestamp(),commit_seq=excluded.commit_seq`,
          [access.principal.owner, model.projection, input.sync, input.seriesId, commitSeq, JSON.stringify(rows)],
          client,
        );
        await access.refresh(client);
        return { sync: input.sync, seriesId: input.seriesId, written: rows.length };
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
    const projections = await this.projectionLineage(model, txClient);

    // Prefer Rust DataFusion kernel (Protocol >= 4) when available and owner isolation allows kernel reads!
    if (kernel && this.db.readsAsOwner(access.principal.owner) && (await kernel.supports(4))) {
      let canUseKernel = projections.length === 1 || (await kernel.supports(5));
      if (!canUseKernel) {
        const hasAncestorPoints = await (txClient
          ? this.db.query(
              `SELECT 1 FROM ${this.db.schema}.time_series_points WHERE owner=$1 AND projection=ANY($2::text[]) AND sync=$3 AND series_id=$4 LIMIT 1`,
              [access.principal.owner, projections.slice(1), sync, seriesId],
              txClient,
            )
          : this.db.withOwner(access.principal.owner, () =>
              this.db.query(
                `SELECT 1 FROM ${this.db.schema}.time_series_points WHERE owner=$1 AND projection=ANY($2::text[]) AND sync=$3 AND series_id=$4 LIMIT 1`,
                [access.principal.owner, projections.slice(1), sync, seriesId],
              ),
            ));
        canUseKernel = !hasAncestorPoints.rowCount;
      }
      if (canUseKernel) {
        const kernelRes = await kernel.queryTimeSeries({
          owner: access.principal.owner,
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
    }

    // Exact PostgreSQL + TypeScript reference fallback across release/projection lineage.
    // Reuse active transaction client when inside an edit/Scenario tx; otherwise enter `withOwner` for RLS!
    const runFallback = async () => {
      let sql: string;
      let values: unknown[];
      if (projections.length === 1) {
        const clauses = ['owner=$1', 'projection=$2', 'sync=$3', 'series_id=$4'];
        values = [access.principal.owner, projections[0]!, sync, seriesId];
        if (input.from) {
          values.push(input.from);
          clauses.push(`ts>=$${values.length}::timestamptz`);
        }
        if (input.to) {
          values.push(input.to);
          clauses.push(`ts<$${values.length}::timestamptz`);
        }
        values.push(input.limit);
        sql = `SELECT ts,value_num,value_str,lat,lng,altitude,speed,crs,observed_at
          FROM ${this.db.schema}.time_series_points
          WHERE ${clauses.join(' AND ')}
          ORDER BY ts ASC LIMIT $${values.length}`;
      } else {
        const rangeClauses: string[] = [];
        values = [access.principal.owner, projections, sync, seriesId];
        if (input.from) {
          values.push(input.from);
          rangeClauses.push(`t.ts>=$${values.length}::timestamptz`);
        }
        if (input.to) {
          values.push(input.to);
          rangeClauses.push(`t.ts<$${values.length}::timestamptz`);
        }
        values.push(input.limit);
        const extraWhere = rangeClauses.length ? `WHERE ${rangeClauses.join(' AND ')}` : '';
        sql = `SELECT ts,value_num,value_str,lat,lng,altitude,speed,crs,observed_at FROM (
            SELECT DISTINCT ON (t.ts)
              t.ts,t.value_num,t.value_str,t.lat,t.lng,t.altitude,t.speed,t.crs,t.observed_at
            FROM unnest($2::text[]) WITH ORDINALITY AS p(proj, ord)
            JOIN ${this.db.schema}.time_series_points t
              ON t.owner=$1 AND t.projection=p.proj AND t.sync=$3 AND t.series_id=$4
            ${extraWhere}
            ORDER BY t.ts ASC, p.ord ASC
          ) merged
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
      }>(sql, values, txClient);
      let points: TimeSeriesPoint[] = rows.map(r => ({
        ts: r.ts instanceof Date ? r.ts.toISOString() : String(r.ts),
        ...(r.value_num !== null ? { value: Number(r.value_num) } : {}),
        ...(r.value_str !== null ? { valueStr: r.value_str } : {}),
        ...(r.lat !== null ? { lat: Number(r.lat) } : {}),
        ...(r.lng !== null ? { lng: Number(r.lng) } : {}),
        ...(r.altitude !== null ? { altitude: Number(r.altitude) } : {}),
        ...(r.speed !== null ? { speed: Number(r.speed) } : {}),
        ...(r.crs !== null ? { crs: r.crs } : {}),
        observedAt: r.observed_at instanceof Date ? r.observed_at.toISOString() : String(r.observed_at),
      }));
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
        );
        return { sync, seriesId, ...(seriesCrs ? { crs: seriesCrs } : {}), engine: 'postgres' as const, buckets };
      }
      return { sync, seriesId, ...(seriesCrs ? { crs: seriesCrs } : {}), engine: 'postgres' as const, points };
    };
    return txClient ? runFallback() : this.db.withOwner(access.principal.owner, runFallback);
  }
}
