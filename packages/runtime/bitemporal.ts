import { join } from 'node:path';
import { z } from 'zod';
import { Conflict, InvalidInput, LimitExceededError, NotFound, PermissionDenied, canonical, digest } from '../core/identity.js';
import { documentChunkType } from '../ontology/documents.js';
import { processLogTarget } from '../ontology/process-definition.js';
import { objectRefSchema, type ObjectData, type ObjectRef } from '../ontology/schema.js';
import {
  compareFollowObjects,
  compareUtf8,
  decodeFollowCursor,
  encodeFollowCursor,
  extractFollowOrderValues,
  isAfterFollowCursor,
  resolveFollowOrderKeys,
  resolveFollowPageControls,
  type FollowLinksPage,
  type FollowLinksPageOptions,
} from './follow-cursor.js';
import { configuredArchive } from './log-retention.js';
import type { ProjectionTransform } from './metadata.js';
import type { Objects } from './objects.js';
import { compareValues, matchesPredicate, nestedValue, regexMatches, type Predicate } from './query-filter.js';

const TRANSFORM_REGISTRY_KEY = Symbol.for('mdn.foundry.projectionTransforms');
function getRegisteredTransform(transformId: string | null | undefined): ProjectionTransform | undefined {
  if (!transformId) return undefined;
  const registry = (globalThis as Record<symbol, unknown>)[TRANSFORM_REGISTRY_KEY] as
    | Map<string, ProjectionTransform>
    | undefined;
  return registry?.get(transformId);
}

const MAX_BITEMPORAL_HISTORY_SCAN = 50_000;
const BITEMPORAL_LINK_CHUNK_SIZE = 10_000;
const MAX_BITEMPORAL_LINK_STREAM = 250_000;
const MAX_BITEMPORAL_ORDERED_CANDIDATES = 10_000;

export const asOfSchema = z
  .strictObject({
    knowledgeAt: z.iso.datetime({ offset: true }).optional(),
    commitSeq: z.number().int().positive().optional(),
    validAt: z.iso.datetime({ offset: true }).optional(),
  })
  .refine(v => Boolean(v.knowledgeAt || v.commitSeq || v.validAt), 'asOf requires knowledgeAt, commitSeq, or validAt');

export type AsOf = z.output<typeof asOfSchema>;

function assertBitemporalTypeAllowed(graph: Objects, type: string, asOf: AsOf) {
  if (type === documentChunkType || processLogTarget(graph.model, type)) {
    throw new PermissionDenied('Bi-temporal history is not available on derived system types');
  }
  if (asOf.validAt !== undefined) {
    if (graph.model.interfaces.has(type)) {
      const concrete = graph.model
        .concreteTypes(type)
        .filter(t => t !== documentChunkType && !processLogTarget(graph.model, t));
      if (!concrete.some(t => Boolean(graph.model.object(t).bitemporal))) {
        throw new Conflict(`Bi-temporal validAt queries require bitemporal: true on ${type}`);
      }
      return;
    }
    if (!graph.model.object(type).bitemporal) {
      throw new Conflict(`Bi-temporal validAt queries require bitemporal: true on ObjectType ${type}`);
    }
  }
}

function parseBitemporalCursor(cursor?: string): number {
  if (!cursor) return 0;
  const match = /^bitemporal:(\d+)$/.exec(cursor);
  if (!match) throw new InvalidInput('Invalid bi-temporal cursor');
  const offset = Number(match[1]);
  if (!Number.isSafeInteger(offset) || offset < 0) throw new InvalidInput('Invalid bi-temporal cursor');
  return offset;
}

/**
 * P4C: Full-graph Bi-temporal Time-Travel (`asOf(validAt, knowledgeAt)`).
 *
 * Aligns with Palantir Object Edit History & EIGOS lifecycle principle #4:
 * - `knowledgeAt` (or `commitSeq`): reconstructs what EIGOS knew at that system/recording instant
 *   (`happened_at <= knowledgeAt` or `commit_seq <= commitSeq`).
 * - `validAt`: within the `knowledgeAt` knowledge state, selects the latest-recorded evidence
 *   whose business validity window `[valid_from, valid_to)` covers `validAt`. Requires `bitemporal: true`.
 * - Resolves across the recursive `prepared_from` release/projection lineage so history survives
 *   both in-place compatible releases and transform/rollback projections.
 * - Every reconstructed object and link is strictly evaluated against the caller's CURRENT
 *   row policies, cell policies, markings, and model clearance — revoking permission today
 *   immediately blocks historical time-travel inspection.
 * - Seamlessly stitches live PostgreSQL history with archived Parquet files (`eigos-archive`)
 *   when `EIGOS_LOG_ARCHIVE_DIR` + `EIGOS_ARCHIVE_BIN` are configured.
 */

interface LineageEntry {
  digest: string;
  projection: string | null;
  transform_id: string | null;
  depth: number;
}

interface RawHistoryRow {
  sequence: bigint;
  release: string;
  type: string;
  id: string;
  operation: string;
  after_values: Record<string, unknown> | null;
  happened_at: number;
  observed_at: number | null;
  valid_from: number | null;
  valid_to: number | null;
}

interface RawLinkHistoryRow {
  sequence: bigint;
  owner: string;
  type: string;
  from_type: string;
  from_id: string;
  to_type: string;
  to_id: string;
  operation: 'link' | 'unlink';
  happened_at: number;
  valid_from: number | null;
  valid_to: number | null;
}

async function fetchReleaseLineage(graph: Objects): Promise<{
  entries: LineageEntry[];
  releases: string[];
  projections: string[];
}> {
  const { db, model, client } = graph;
  const { rows } = await db.readQuery<{
    digest: string;
    projection: string | null;
    transform_id: string | null;
    depth: number;
  }>(
    `WITH RECURSIVE lineage(digest, projection, prepared_from, transform_id, depth) AS (
       SELECT digest, projection, prepared_from, transform_id::text, 0
       FROM ${db.schema}.releases WHERE digest=$1
       UNION ALL
       SELECT r.digest, r.projection, r.prepared_from, r.transform_id::text, l.depth + 1
       FROM ${db.schema}.releases r JOIN lineage l ON r.digest=l.prepared_from
       WHERE l.depth < 1024
     )
     SELECT digest, projection, transform_id, depth FROM lineage ORDER BY depth DESC`,
    [model.release],
    client,
  );
  const releases = [...new Set([model.release, ...rows.map(r => r.digest)])];
  const projections = [...new Set([model.projection, ...rows.map(r => r.projection).filter((p): p is string => Boolean(p))])];
  return { entries: rows, releases, projections };
}

function normalizeHistoricalProperties(
  graph: Objects,
  ref: ObjectRef,
  properties: Record<string, unknown>,
  rowRelease: string,
  lineage: readonly LineageEntry[],
): Record<string, unknown> {
  let current = properties;
  if (rowRelease !== graph.model.release && lineage.length > 1) {
    const startIdx = lineage.findIndex(e => e.digest === rowRelease);
    if (startIdx >= 0) {
      for (let i = startIdx + 1; i < lineage.length; i++) {
        const fn = getRegisteredTransform(lineage[i]!.transform_id);
        if (fn) {
          const next = fn(ref, structuredClone(current));
          if (next && typeof next === 'object' && !Array.isArray(next)) current = next;
        }
      }
    }
  }
  const objectDef = graph.model.object(ref.type);
  const filtered = Object.fromEntries(
    Object.entries(current).filter(([name]) => Object.hasOwn(objectDef.properties, name) && !objectDef.properties[name]?.derived),
  );
  try {
    return graph.model.parseObject(ref, filtered);
  } catch {
    // Historical snapshot from an ancestor release may predate a newly-added required property when its migration
    // function is no longer in memory; retain primary-key identity and let current policies mask/filter it.
    const pkName = objectDef.primaryKey;
    const pkType = objectDef.properties[pkName]?.schema.type;
    if (filtered[pkName] === undefined) {
      filtered[pkName] = pkType === 'integer' && /^-?\d+$/.test(ref.id) ? Number(ref.id) : ref.id;
    }
    return filtered;
  }
}

function rowEffectiveStart(row: RawHistoryRow): number {
  return row.valid_from ?? row.observed_at ?? row.happened_at;
}

/**
 * Given all history rows of ONE object known by `knowledgeAt` (sorted by sequence ascending),
 * resolves the snapshot valid at `validAt` (or latest known when `validAt` is omitted).
 */
function resolveObjectHistory(
  rows: RawHistoryRow[],
  validAtMs: number | undefined,
): { properties: Record<string, unknown>; release: string; revision: number } | null {
  if (!rows.length) return null;
  if (validAtMs === undefined) {
    // Pure knowledge-time snapshot: ignore bitemporal_backfill rows that only clarify past slices,
    // take the latest live-affecting mutation known at knowledgeAt!
    const liveRows = rows.filter(r => r.operation !== 'bitemporal_backfill');
    const last = liveRows.at(-1);
    if (!last || last.after_values === null) return null;
    return { properties: last.after_values, release: last.release, revision: liveRows.length };
  }
  // Bi-temporal valid-time resolution within the knowledgeAt universe:
  // Among all facts whose effective start <= validAt and (valid_to is null or validAt < valid_to),
  // pick the one with the latest effective start (breaking ties by highest sequence, i.e., latest knowledge!).
  let best: RawHistoryRow | undefined;
  let bestStart = Number.NEGATIVE_INFINITY;
  for (const row of rows) {
    const start = rowEffectiveStart(row);
    if (start > validAtMs) continue;
    if (row.valid_to !== null && validAtMs >= row.valid_to) continue;
    if (!best || start > bestStart || (start === bestStart && row.sequence > best.sequence)) {
      best = row;
      bestStart = start;
    }
  }
  if (!best || best.after_values === null) return null;
  const revision = rows.filter(r => r.sequence <= best!.sequence && r.operation !== 'bitemporal_backfill').length || 1;
  return { properties: best.after_values, release: best.release, revision };
}

async function fetchObjectHistory(
  graph: Objects,
  types: readonly string[],
  asOf: AsOf,
  lineage: { releases: string[]; projections: string[] },
  objectIds?: string | readonly string[],
): Promise<Map<string, RawHistoryRow[]>> {
  const { db, model, client } = graph;
  const scopes = graph.readScopesForTypes(types);
  if (!scopes.length) return new Map();
  const idList = typeof objectIds === 'string' ? [objectIds] : objectIds ? [...new Set(objectIds)] : undefined;
  if (idList && idList.length === 0) return new Map();
  const idSet = idList ? new Set(idList) : undefined;
  const s = db.schema;
  const clauses = [
    'h.owner=ANY($1::text[])',
    '(h.release=ANY($2::text[]) OR h.projection=ANY($3::text[]))',
    'h.type=ANY($4::text[])',
  ];
  const values: unknown[] = [scopes, lineage.releases, lineage.projections, types];
  if (typeof objectIds === 'string') {
    values.push(objectIds);
    clauses.push(`h.id=$${values.length}`);
  } else if (idList) {
    values.push(idList);
    clauses.push(`h.id=ANY($${values.length}::text[])`);
  }
  if (asOf.knowledgeAt) {
    values.push(asOf.knowledgeAt);
    clauses.push(`h.happened_at<=$${values.length}::timestamptz`);
  }
  let commitJoin = '';
  if (asOf.commitSeq !== undefined) {
    commitJoin = `LEFT JOIN ${s}.change_commits c ON c.owner=h.owner AND c.xact=h.xact`;
    values.push(asOf.commitSeq);
    clauses.push(`(h.xact IS NULL OR c.commit_seq<=$${values.length}::bigint)`);
  }
  values.push(MAX_BITEMPORAL_HISTORY_SCAN + 1);
  const { rows } = await db.readQuery<{
    sequence: string;
    owner: string;
    release: string;
    type: string;
    id: string;
    operation: string;
    after_values: Record<string, unknown> | null;
    happened_at: Date;
    observed_at: Date | null;
    valid_from: Date | null;
    valid_to: Date | null;
  }>(
    `SELECT h.sequence::text,h.owner,h.release,h.type,h.id,h.operation,h.after_values,h.happened_at,h.observed_at,h.valid_from,h.valid_to
      FROM ${s}.edit_history h ${commitJoin}
      WHERE ${clauses.join(' AND ')}
      ORDER BY h.sequence ASC
      LIMIT $${values.length}`,
    values,
    client,
  );
  if (rows.length > MAX_BITEMPORAL_HISTORY_SCAN) {
    throw new InvalidInput(`Bi-temporal history scan exceeds ${MAX_BITEMPORAL_HISTORY_SCAN} rows; narrow type, object, or knowledgeAt`, {
      code: 'LIMIT_EXCEEDED',
      retryable: false,
      details: { limit: MAX_BITEMPORAL_HISTORY_SCAN },
    });
  }

  const releaseSet = new Set(lineage.releases);
  const projectionSet = new Set(lineage.projections);
  const byOwnerObject = new Map<string, Map<string, RawHistoryRow[]>>();
  const seen = new Set<string>();
  const push = (rowOwner: string, row: RawHistoryRow) => {
    const seqKey = row.sequence.toString();
    if (seen.has(seqKey)) return;
    seen.add(seqKey);
    const key = JSON.stringify([row.type, row.id]);
    let ownerMap = byOwnerObject.get(key);
    if (!ownerMap) {
      ownerMap = new Map();
      byOwnerObject.set(key, ownerMap);
    }
    const list = ownerMap.get(rowOwner) ?? [];
    list.push(row);
    ownerMap.set(rowOwner, list);
  };

  // Stitch archived Parquet history when configured and archive files exist for any readable scope.
  const archive = configuredArchive();
  if (archive) {
    for (const scopeOwner of scopes) {
      const files = (
        await db.readQuery<{ path: string }>(
          `SELECT path FROM ${s}.log_archives WHERE owner=$1 AND table_name='edit_history' ORDER BY month`,
          [scopeOwner],
          client,
        )
      ).rows;
      if (files.length) {
        const knowledgeMs = asOf.knowledgeAt ? Date.parse(asOf.knowledgeAt) : undefined;
        for (const type of types) {
          const archived = await archive.codec.read(
            'edit_history',
            { owner: scopeOwner, type, ...(typeof objectIds === 'string' ? { id: objectIds } : {}) },
            files.map(f => join(archive.dir, f.path)),
          );
          for (const r of archived) {
            if (idSet && (!r.id || !idSet.has(r.id))) continue;
            const inLineage = (r.release && releaseSet.has(r.release)) || (r.projection && projectionSet.has(r.projection));
            if (!inLineage) continue;
            const happened = Date.parse(r.happened_at ?? '');
            if (knowledgeMs !== undefined && happened > knowledgeMs) continue;
            if (asOf.commitSeq !== undefined && r.commit_seq != null && Number(r.commit_seq) > asOf.commitSeq) continue;
            push(scopeOwner, {
              sequence: BigInt(r.sequence!),
              release: r.release ?? model.release,
              type: r.type!,
              id: r.id!,
              operation: r.operation!,
              after_values: r.after_values ? (JSON.parse(r.after_values) as Record<string, unknown>) : null,
              happened_at: happened,
              observed_at: r.observed_at ? Date.parse(r.observed_at) : null,
              valid_from: r.valid_from ? Date.parse(r.valid_from) : null,
              valid_to: r.valid_to ? Date.parse(r.valid_to) : null,
            });
          }
        }
      }
    }
  }

  for (const r of rows) {
    push(r.owner, {
      sequence: BigInt(r.sequence),
      release: r.release,
      type: r.type,
      id: r.id,
      operation: r.operation,
      after_values: r.after_values,
      happened_at: r.happened_at instanceof Date ? r.happened_at.getTime() : Date.parse(String(r.happened_at)),
      observed_at: r.observed_at ? (r.observed_at instanceof Date ? r.observed_at.getTime() : Date.parse(String(r.observed_at))) : null,
      valid_from: r.valid_from ? (r.valid_from instanceof Date ? r.valid_from.getTime() : Date.parse(String(r.valid_from))) : null,
      valid_to: r.valid_to ? (r.valid_to instanceof Date ? r.valid_to.getTime() : Date.parse(String(r.valid_to))) : null,
    });
  }
  const grouped = new Map<string, RawHistoryRow[]>();
  const validAtMs = asOf.validAt ? Date.parse(asOf.validAt) : undefined;
  for (const [key, ownerMap] of byOwnerObject) {
    for (const list of ownerMap.values()) {
      list.sort((a, b) => (a.sequence < b.sequence ? -1 : a.sequence > b.sequence ? 1 : 0));
    }
    let chosen: RawHistoryRow[] | undefined;
    for (const scopeOwner of scopes) {
      const candidate = ownerMap.get(scopeOwner);
      if (candidate && resolveObjectHistory(candidate, validAtMs)) {
        chosen = candidate;
        break;
      }
    }
    if (chosen) grouped.set(key, chosen);
  }
  return grouped;
}

export async function readObjectAsOf(graph: Objects, input: ObjectRef, rawAsOf: AsOf): Promise<ObjectData> {
  if (graph.model.scenario) throw new Conflict('Bi-temporal asOf queries require the live Ontology');
  const ref = objectRefSchema.parse(input);
  const asOf = asOfSchema.parse(rawAsOf);
  assertBitemporalTypeAllowed(graph, ref.type, asOf);
  graph.access.read(graph.model, ref.type);
  const lineage = await fetchReleaseLineage(graph);
  const grouped = await fetchObjectHistory(graph, [ref.type], asOf, lineage, ref.id);
  const rows = grouped.get(JSON.stringify([ref.type, ref.id])) ?? [];
  const validAtMs = asOf.validAt ? Date.parse(asOf.validAt) : undefined;
  const resolved = resolveObjectHistory(rows, validAtMs);
  if (!resolved) throw new NotFound('Object is unavailable at the requested asOf point');
  const parsed = normalizeHistoricalProperties(graph, ref, resolved.properties, resolved.release, lineage.entries);
  // Enforce CURRENT permissions without recording a live-row dependency (so deleted objects stay readable).
  const masked = graph.access.maskHistoricalSnapshot(graph.model, ref.type, parsed);
  if (!masked) throw new PermissionDenied('Object policy denied historical access');
  return { ref, revision: resolved.revision, properties: masked };
}

/**
 * Batched historical object reconstruction for one target ObjectType, enforcing CURRENT permissions
 * while eliminating N+1 SQL queries when traversing historical relationships.
 */
async function readObjectsAsOfBatch(
  graph: Objects,
  type: string,
  ids: readonly string[],
  asOf: AsOf,
  lineage: { entries: LineageEntry[]; releases: string[]; projections: string[] },
): Promise<ObjectData[]> {
  if (!ids.length) return [];
  const grouped = await fetchObjectHistory(graph, [type], asOf, lineage, ids);
  const validAtMs = asOf.validAt ? Date.parse(asOf.validAt) : undefined;
  const visible: ObjectData[] = [];
  for (const id of ids) {
    const rows = grouped.get(JSON.stringify([type, id]));
    if (!rows?.length) continue;
    const resolved = resolveObjectHistory(rows, validAtMs);
    if (!resolved) continue;
    const ref: ObjectRef = { type, id };
    const parsed = normalizeHistoricalProperties(graph, ref, resolved.properties, resolved.release, lineage.entries);
    const masked = graph.access.maskHistoricalSnapshot(graph.model, type, parsed);
    if (!masked) continue;
    visible.push({ ref, revision: resolved.revision, properties: masked });
  }
  return visible;
}

async function resolveActiveHistoricalTargets(
  graph: Objects,
  ref: ObjectRef,
  nav: { link: string; target: string; forward: boolean },
  asOf: AsOf,
  lineage: { entries: LineageEntry[]; releases: string[]; projections: string[] },
  failOnScanCap: boolean,
): Promise<{ targets: ObjectRef[]; historyTruncated: boolean }> {
  const { db, client } = graph;
  const linkScopes = graph.effectiveReadScopes;
  if (!linkScopes.length) return { targets: [], historyTruncated: false };
  const releaseSet = new Set(lineage.releases);
  const projectionSet = new Set(lineage.projections);
  const s = db.schema;
  const from = nav.forward ? 'from' : 'to';
  const to = nav.forward ? 'to' : 'from';
  const baseClauses = [
    'l.owner=ANY($1::text[])',
    '(l.release=ANY($2::text[]) OR l.projection=ANY($3::text[]))',
    'l.type=$4',
    `l.${from}_type=$5`,
    `l.${from}_id=$6`,
  ];
  const baseValues: unknown[] = [linkScopes, lineage.releases, lineage.projections, nav.link, ref.type, ref.id];
  if (asOf.knowledgeAt) {
    baseValues.push(asOf.knowledgeAt);
    baseClauses.push(`l.happened_at<=$${baseValues.length}::timestamptz`);
  }
  let commitJoin = '';
  if (asOf.commitSeq !== undefined) {
    commitJoin = `LEFT JOIN ${s}.change_commits c ON c.owner=l.owner AND c.xact=l.xact`;
    baseValues.push(asOf.commitSeq);
    baseClauses.push(`(l.xact IS NULL OR c.commit_seq<=$${baseValues.length}::bigint)`);
  }

  const scanCap = failOnScanCap ? MAX_BITEMPORAL_HISTORY_SCAN : MAX_BITEMPORAL_LINK_STREAM;
  const combined: RawLinkHistoryRow[] = [];
  const seenLinkSeq = new Set<string>();
  const pushLink = (row: RawLinkHistoryRow) => {
    const key = row.sequence.toString();
    if (seenLinkSeq.has(key)) return;
    seenLinkSeq.add(key);
    combined.push(row);
  };

  let afterSeq: string | null = null;
  let scannedDbRows = 0;
  let historyTruncated = false;
  for (;;) {
    const remaining = scanCap - scannedDbRows;
    const chunkSize = Math.min(BITEMPORAL_LINK_CHUNK_SIZE, remaining);
    const values = [...baseValues];
    const clauses = [...baseClauses];
    if (afterSeq !== null) {
      values.push(afterSeq);
      clauses.push(`l.sequence>$${values.length}::bigint`);
    }
    values.push(chunkSize + 1);
    const { rows } = await db.readQuery<{
      sequence: string;
      owner: string;
      type: string;
      from_type: string;
      from_id: string;
      to_type: string;
      to_id: string;
      operation: 'link' | 'unlink';
      happened_at: Date;
      valid_from: Date | null;
      valid_to: Date | null;
    }>(
      `SELECT l.sequence::text,l.owner,l.type,l.from_type,l.from_id,l.to_type,l.to_id,l.operation,l.happened_at,l.valid_from,l.valid_to
        FROM ${s}.link_history l ${commitJoin}
        WHERE ${clauses.join(' AND ')}
        ORDER BY l.sequence ASC
        LIMIT $${values.length}`,
      values,
      client,
    );
    const hitChunkMore = rows.length > chunkSize;
    const pageRows = hitChunkMore ? rows.slice(0, chunkSize) : rows;
    for (const r of pageRows) {
      pushLink({
        sequence: BigInt(r.sequence),
        owner: r.owner,
        type: r.type,
        from_type: r.from_type,
        from_id: r.from_id,
        to_type: r.to_type,
        to_id: r.to_id,
        operation: r.operation,
        happened_at: r.happened_at instanceof Date ? r.happened_at.getTime() : Date.parse(String(r.happened_at)),
        valid_from: r.valid_from ? (r.valid_from instanceof Date ? r.valid_from.getTime() : Date.parse(String(r.valid_from))) : null,
        valid_to: r.valid_to ? (r.valid_to instanceof Date ? r.valid_to.getTime() : Date.parse(String(r.valid_to))) : null,
      });
    }
    scannedDbRows += pageRows.length;
    if (!hitChunkMore) break;
    if (scannedDbRows >= scanCap) {
      if (failOnScanCap) {
        throw new LimitExceededError(`Bi-temporal link history scan exceeds ${scanCap} rows`, {
          details: { limit: scanCap, truncated: true },
        });
      }
      historyTruncated = true;
      break;
    }
    afterSeq = pageRows.at(-1)!.sequence;
  }

  const archive = configuredArchive();
  if (archive) {
    for (const scopeOwner of linkScopes) {
      const files = (
        await db.readQuery<{ path: string }>(
          `SELECT path FROM ${s}.log_archives WHERE owner=$1 AND table_name='link_history' ORDER BY month`,
          [scopeOwner],
          client,
        )
      ).rows;
      if (files.length) {
        const knowledgeMs = asOf.knowledgeAt ? Date.parse(asOf.knowledgeAt) : undefined;
        const archived = await archive.codec.read(
          'link_history',
          {
            owner: scopeOwner,
            type: nav.link,
            ...(nav.forward ? { fromType: ref.type, fromId: ref.id } : { toType: ref.type, toId: ref.id }),
          },
          files.map(f => join(archive.dir, f.path)),
        );
        for (const r of archived) {
          const inLineage = (r.release && releaseSet.has(r.release)) || (r.projection && projectionSet.has(r.projection));
          if (!inLineage) continue;
          const happened = Date.parse(r.happened_at ?? '');
          if (knowledgeMs !== undefined && happened > knowledgeMs) continue;
          if (asOf.commitSeq !== undefined && r.commit_seq != null && Number(r.commit_seq) > asOf.commitSeq) continue;
          if (r.operation !== 'link' && r.operation !== 'unlink') continue;
          pushLink({
            sequence: BigInt(r.sequence!),
            owner: scopeOwner,
            type: r.type!,
            from_type: r.from_type!,
            from_id: r.from_id!,
            to_type: r.to_type!,
            to_id: r.to_id!,
            operation: r.operation,
            happened_at: happened,
            valid_from: r.valid_from ? Date.parse(r.valid_from) : null,
            valid_to: r.valid_to ? Date.parse(r.valid_to) : null,
          });
        }
      }
    }
  }
  combined.sort((a, b) => (a.sequence < b.sequence ? -1 : a.sequence > b.sequence ? 1 : 0));

  const validAtMs = asOf.validAt ? Date.parse(asOf.validAt) : undefined;
  const activeScopedTargets = new Map<string, ObjectRef>();
  for (const row of combined) {
    const eff = row.valid_from ?? row.happened_at;
    if (validAtMs !== undefined && eff > validAtMs) continue;
    if (validAtMs !== undefined && row.valid_to !== null && validAtMs >= row.valid_to) continue;
    const targetRef: ObjectRef = {
      type: to === 'to' ? row.to_type : row.from_type,
      id: to === 'to' ? row.to_id : row.from_id,
    };
    const scopedKey = JSON.stringify([row.owner, targetRef.type, targetRef.id]);
    if (row.operation === 'link') activeScopedTargets.set(scopedKey, targetRef);
    else activeScopedTargets.delete(scopedKey);
  }
  const activeTargets = new Map<string, ObjectRef>();
  for (const targetRef of activeScopedTargets.values()) {
    activeTargets.set(JSON.stringify([targetRef.type, targetRef.id]), targetRef);
  }
  const targets = [...activeTargets.values()].sort((a, b) => compareUtf8(a.id, b.id));
  return { targets, historyTruncated };
}

export async function followLinksAsOfPage(
  graph: Objects,
  input: ObjectRef,
  link: string,
  view: string,
  rawAsOf: AsOf,
  options: FollowLinksPageOptions = {},
): Promise<FollowLinksPage> {
  if (graph.model.scenario) throw new Conflict('Bi-temporal asOf traversal requires the live Ontology');
  const ref = objectRefSchema.parse(input);
  const asOf = asOfSchema.parse(rawAsOf);
  const { isComplete, limit, orderBy, cursor } = resolveFollowPageControls(options);
  if (view !== ref.type) graph.access.definition(graph.model, 'interface', view);
  const nav = graph.model.navigation(ref.type, link, view);
  const orderKeys = resolveFollowOrderKeys(graph.model, nav.target, orderBy);
  const normalizedOrderBy = orderKeys.map(k => ({ property: k.property, direction: k.direction }));
  const binding = digest({
    v: 1,
    kind: 'follow_as_of',
    actorOwner: graph.access.actorOwner,
    owner: graph.owner,
    scopes: graph.effectiveReadScopes,
    visibilityDigest: graph.access.visibilityDigest,
    release: graph.model.release,
    object: { type: ref.type, id: ref.id },
    link: nav.link,
    navName: link,
    view,
    asOf,
    orderBy: normalizedOrderBy,
  });
  const decodedCursor = cursor !== undefined ? decodeFollowCursor(cursor, binding, orderKeys) : undefined;

  await readObjectAsOf(graph, ref, asOf);
  assertBitemporalTypeAllowed(graph, nav.target, asOf);
  graph.access.read(graph.model, nav.target);
  graph.access.rowRule(graph.model, nav.target);
  graph.access.definition(graph.model, 'link', nav.link);
  const label = graph.model.links.get(nav.link)?.classification;
  if (!graph.access.canSeeModelData(label)) {
    return { items: [], truncated: false, limit, ...(!cursor ? { totalHint: 0 } : {}) };
  }
  graph.access.observeClassification(label);
  if (!graph.effectiveReadScopes.length) {
    return { items: [], truncated: false, limit, ...(!cursor ? { totalHint: 0 } : {}) };
  }

  const lineage = await fetchReleaseLineage(graph);
  const { targets: sortedTargets, historyTruncated } = await resolveActiveHistoricalTargets(
    graph,
    ref,
    nav,
    asOf,
    lineage,
    isComplete,
  );
  if (!sortedTargets.length) {
    return { items: [], truncated: historyTruncated, limit, ...(!historyTruncated && !cursor ? { totalHint: 0 } : {}) };
  }

  // Fast batched path when ordering by default id ASC: skip target IDs <= cursor.id BEFORE fetching edit_history!
  if (!orderKeys.length) {
    const eligibleTargets = decodedCursor
      ? sortedTargets.filter(target => compareUtf8(target.id, decodedCursor.id) > 0)
      : sortedTargets;
    const collected: ObjectData[] = [];
    const batchSize = Math.min(200, Math.max(limit + 1, 64));
    for (let offset = 0; offset < eligibleTargets.length && collected.length <= limit; offset += batchSize) {
      const slice = eligibleTargets.slice(offset, offset + batchSize);
      const batch = await readObjectsAsOfBatch(
        graph,
        nav.target,
        slice.map(target => target.id),
        asOf,
        lineage,
      );
      for (const item of batch) {
        collected.push(item);
        if (collected.length > limit) break;
      }
    }
    const hasMore = collected.length > limit;
    if (isComplete && (hasMore || historyTruncated)) {
      throw new LimitExceededError('Historical relationship exceeds the complete read limit. Use paginated follow_as_of with limit and cursor.', {
        details: { limit, returned: Math.min(collected.length, limit), truncated: true },
      });
    }
    const items = collected.slice(0, limit);
    const nextCursor = hasMore && items.length ? encodeFollowCursor(binding, items.at(-1)!.ref.id) : undefined;
    const truncated = hasMore || historyTruncated;
    return {
      items,
      ...(nextCursor ? { cursor: nextCursor } : {}),
      truncated,
      limit,
      ...(!truncated && !cursor ? { totalHint: items.length } : {}),
    };
  }

  // Ordered path: batch-load target snapshots, sort deterministically with NULLS LAST + id ASC tie-breaker, then keyset slice.
  const visible: ObjectData[] = [];
  let poolTruncated = false;
  const batchSize = 500;
  for (let offset = 0; offset < sortedTargets.length; offset += batchSize) {
    const slice = sortedTargets.slice(offset, offset + batchSize);
    const batch = await readObjectsAsOfBatch(
      graph,
      nav.target,
      slice.map(target => target.id),
      asOf,
      lineage,
    );
    for (const item of batch) {
      visible.push(item);
      if (visible.length > MAX_BITEMPORAL_ORDERED_CANDIDATES) {
        if (isComplete) {
          throw new LimitExceededError(`Ordered historical traversal exceeds ${MAX_BITEMPORAL_ORDERED_CANDIDATES} objects`, {
            details: { limit: MAX_BITEMPORAL_ORDERED_CANDIDATES, truncated: true },
          });
        }
        visible.pop();
        poolTruncated = true;
        break;
      }
    }
    if (poolTruncated) break;
  }
  visible.sort((left, right) => compareFollowObjects(left, right, orderKeys));
  if (isComplete && (visible.length > limit || historyTruncated)) {
    throw new LimitExceededError('Historical relationship exceeds the complete read limit. Use paginated follow_as_of with limit and cursor.', {
      details: { limit, returned: Math.min(visible.length, limit), truncated: true },
    });
  }
  const afterCursor = decodedCursor
    ? visible.filter(item => isAfterFollowCursor(item, decodedCursor, orderKeys))
    : visible;
  const hasMore = afterCursor.length > limit;
  const items = afterCursor.slice(0, limit);
  const last = items.at(-1);
  const nextCursor = hasMore && last
    ? encodeFollowCursor(binding, last.ref.id, extractFollowOrderValues(last, orderKeys))
    : undefined;
  const truncated = hasMore || historyTruncated || poolTruncated;
  return {
    items,
    ...(nextCursor ? { cursor: nextCursor } : {}),
    truncated,
    limit,
    ...(!historyTruncated && !poolTruncated ? { totalHint: visible.length } : {}),
  };
}

export async function followLinksAsOf(
  graph: Objects,
  input: ObjectRef,
  link: string,
  view: string,
  rawAsOf: AsOf,
): Promise<ObjectData[]> {
  if (graph.model.scenario) throw new Conflict('Bi-temporal asOf traversal requires the live Ontology');
  const ref = objectRefSchema.parse(input);
  const asOf = asOfSchema.parse(rawAsOf);
  if (view !== ref.type) graph.access.definition(graph.model, 'interface', view);
  const nav = graph.model.navigation(ref.type, link, view);
  await readObjectAsOf(graph, ref, asOf);
  assertBitemporalTypeAllowed(graph, nav.target, asOf);
  graph.access.read(graph.model, nav.target);
  graph.access.rowRule(graph.model, nav.target);
  graph.access.definition(graph.model, 'link', nav.link);
  const label = graph.model.links.get(nav.link)?.classification;
  if (!graph.access.canSeeModelData(label)) return [];
  graph.access.observeClassification(label);
  if (!graph.effectiveReadScopes.length) return [];

  const lineage = await fetchReleaseLineage(graph);
  const { targets: sortedTargets } = await resolveActiveHistoricalTargets(graph, ref, nav, asOf, lineage, true);
  const results: ObjectData[] = [];
  for (let offset = 0; offset < sortedTargets.length; offset += 500) {
    const slice = sortedTargets.slice(offset, offset + 500);
    results.push(...await readObjectsAsOfBatch(graph, nav.target, slice.map(target => target.id), asOf, lineage));
  }
  return results;
}

export async function queryObjectsAsOf(
  graph: Objects,
  query: {
    type: string;
    where: Record<string, string | number | boolean | null>;
    filter?: Predicate;
    orderBy?: { property: string; direction: 'asc' | 'desc' }[];
    select?: string[];
    limit: number;
    cursor?: string;
    from?: { object: ObjectRef; link: string; as?: string };
  },
  rawAsOf: AsOf,
): Promise<{ items: ObjectData[]; cursor?: string }> {
  if (graph.model.scenario) throw new Conflict('Bi-temporal asOf queries require the live Ontology');
  const asOf = asOfSchema.parse(rawAsOf);
  const offset = parseBitemporalCursor(query.cursor);
  const { model, access } = graph;
  assertBitemporalTypeAllowed(graph, query.type, asOf);
  const contract = model.interfaces.get(query.type);
  access.definition(model, contract ? 'interface' : 'object', query.type);
  if (contract) {
    if (!access.canSeeModelData(contract.classification)) return { items: [] };
    access.observeClassification(contract.classification);
  }
  const types = model
    .concreteTypes(query.type)
    .filter(t => t !== documentChunkType && !processLogTarget(model, t) && (asOf.validAt === undefined || Boolean(model.object(t).bitemporal)));
  if (!types.length) return { items: [] };
  for (const type of types) {
    access.read(model, type);
    access.rowRule(model, type);
  }

  let candidates: ObjectData[];
  if (query.from) {
    const followed = await followLinksAsOf(graph, query.from.object, query.from.link, query.from.as ?? query.from.object.type, asOf);
    candidates = followed.filter(item => types.includes(item.ref.type));
  } else {
    const lineage = await fetchReleaseLineage(graph);
    const grouped = await fetchObjectHistory(graph, types, asOf, lineage);
    const validAtMs = asOf.validAt ? Date.parse(asOf.validAt) : undefined;
    candidates = [];
    for (const [key, rows] of grouped) {
      const [type, id] = JSON.parse(key) as [string, string];
      const ref: ObjectRef = { type, id };
      const resolved = resolveObjectHistory(rows, validAtMs);
      if (!resolved) continue;
      const parsed = normalizeHistoricalProperties(graph, ref, resolved.properties, resolved.release, lineage.entries);
      const masked = access.maskHistoricalSnapshot(model, ref.type, parsed);
      if (!masked) continue;
      candidates.push({ ref, revision: resolved.revision, properties: masked });
    }
  }

  // Project into query view (Object or Interface) before filtering/sorting, matching Objects.query semantics.
  const definitions = contract?.properties ?? model.object(query.type).properties;
  const projected: ObjectData[] = candidates.map(object => ({
    ...object,
    properties: Object.fromEntries(
      Object.keys(definitions).map(field => {
        const local = model.propertyName(object.ref.type, query.type, field);
        const label = contract?.properties[field]?.classification;
        const visible = Boolean(local) && access.canSeeModelData(label);
        if (visible) access.observeClassification(label);
        return [field, visible ? (object.properties[local!] ?? null) : null];
      }),
    ),
  }));

  const regex = await regexMatches(query.filter, projected);
  const matched = projected.filter(item => {
    for (const [field, expected] of Object.entries(query.where)) {
      if (canonical(item.properties[field] ?? null) !== canonical(expected)) return false;
    }
    if (query.filter && !matchesPredicate(query.filter, item.properties, regex)) return false;
    return true;
  });

  matched.sort((left, right) => {
    for (const key of query.orderBy ?? []) {
      const diff = compareValues(nestedValue(left.properties, key.property), nestedValue(right.properties, key.property));
      if (diff !== 0) return key.direction === 'desc' ? -diff : diff;
    }
    const typeCmp = JSON.stringify(left.ref.type).localeCompare(JSON.stringify(right.ref.type));
    if (typeCmp !== 0) return typeCmp;
    return JSON.stringify(left.ref.id).localeCompare(JSON.stringify(right.ref.id));
  });

  const page = matched.slice(offset, offset + query.limit).map(item =>
    query.select
      ? { ...item, properties: Object.fromEntries(query.select.map(field => [field, nestedValue(item.properties, field)])) }
      : item,
  );
  const nextOffset = offset + page.length;
  return { items: page, ...(nextOffset < matched.length ? { cursor: `bitemporal:${nextOffset}` } : {}) };
}
