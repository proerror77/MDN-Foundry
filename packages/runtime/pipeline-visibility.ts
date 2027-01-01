import { classificationSchema } from '../ontology/classification.js';
import type { Access } from './access.js';
import type { Database, Sql } from './database.js';
import type { PublishedOntology } from './published-ontology.js';

export interface BuildVisibility {
  state: 'waiting' | 'applied' | 'failed' | 'canceled' | 'partial' | 'no_change' | 'unavailable' | 'aborted' | 'build_failed' | 'superseded';
  capturedAt: string | null;
  appliedAt: string | null;
  failedTransactionIds: string[];
  retryableTransactionIds: string[];
}
export interface SyncVisibility {
  state: BuildVisibility['state'] | 'unknown';
  capturedAt: string | null;
  visibleAsOf: string | null;
}
export const unknownVisibility: SyncVisibility = { state: 'unknown', capturedAt: null, visibleAsOf: null };

const iso = (value: unknown) => value == null ? null : (value instanceof Date ? value : new Date(String(value))).toISOString();

// Use the oldest observation amongst a batch's inputs; a fresh primary alone cannot certify a join.
// If historical receipts are incomplete, there is no defensible observation time for this batch.
export const captureTimeSql = (s: string) => `(SELECT CASE WHEN count(snap.id) = count(*)
  THEN min(snap.observed_at) END FROM unnest(b.input_snapshot_ids) original(id)
  LEFT JOIN ${s}.input_snapshots snap ON snap.id=original.id AND snap.owner=b.owner AND snap.ontology=b.ontology)`;

// An offset can be acknowledged without applying its data. For an older receipt, the observation
// can certify a write only if it was newer than every known source replacement (or none existed).
// If replacements make the old disposition ambiguous, retain NULL instead of asserting success.
const projectionProofSql = (s: string) => `coalesce(t.applied_to_projection, CASE
  WHEN t.input ? 'observedAt' AND NOT EXISTS (SELECT 1 FROM ${s}.index_streams w
    WHERE w.owner=t.owner AND w.ontology=t.ontology AND w.source=t.source
      AND date_trunc('milliseconds', w.replacement_at) >= date_trunc('milliseconds', (t.input->>'observedAt')::timestamptz)) THEN true END)`;

// No-op and quarantine replays cannot certify a new data snapshot. All original index receipts must
// still exist, match the build scope and have actually applied; canceled offsets also get applied_at.
export const fullyIndexedSql = (s: string) => `b.state='succeeded' AND cardinality(b.index_tx_ids)>0
  AND NOT EXISTS (SELECT 1 FROM unnest(b.index_tx_ids) original(id)
    LEFT JOIN ${s}.index_transactions t ON t.id=original.id AND t.owner=b.owner AND t.ontology=b.ontology AND t.release=b.release
    WHERE t.state IS DISTINCT FROM 'applied' OR ${projectionProofSql(s)} IS DISTINCT FROM true)`;

export const indexCountsSql = (s: string) => `CROSS JOIN LATERAL (
  SELECT count(*)::int AS known, count(*) FILTER (WHERE state='applied' AND proof)::int AS applied,
    count(*) FILTER (WHERE state='applied' AND NOT proof)::int AS superseded,
    count(*) FILTER (WHERE state='applied' AND proof IS NULL)::int AS unconfirmed,
    count(*) FILTER (WHERE state='canceled')::int AS canceled,
    array_agg(id ORDER BY offset_value) FILTER (WHERE state='failed') AS failed_ids,
    max(applied_at) FILTER (WHERE state='applied') AS applied_at
  FROM (SELECT t.id,t.offset_value,t.state,t.applied_at,
          CASE WHEN t.state='applied' THEN ${projectionProofSql(s)} END AS proof
        FROM ${s}.index_transactions t WHERE t.id=ANY(b.index_tx_ids) AND t.owner=b.owner
          AND t.ontology=b.ontology AND t.release=b.release) original
) ix`;

export function buildVisibility(row: Record<string, unknown>, canRetry = false): BuildVisibility {
  const txIds = row.index_tx_ids as string[] ?? [];
  const failed = row.failed_ids as string[] ?? [];
  let state: BuildVisibility['state'];
  if (row.state === 'running') state = 'waiting';
  else if (row.state === 'aborted') state = 'aborted';
  else if (row.state !== 'succeeded') state = 'build_failed';
  else if (Number(row.known) !== txIds.length) state = 'unavailable';
  else if (!txIds.length) state = Number(row.emitted_rows) > 0 ? 'unavailable' : 'no_change';
  else if (Number(row.applied) === txIds.length) state = 'applied';
  else if (Number(row.applied) > 0) state = 'partial';
  else if (failed.length) state = 'failed';
  else if (Number(row.canceled) > 0) state = 'canceled';
  else if (Number(row.unconfirmed) > 0) state = 'unavailable';
  else if (Number(row.superseded) === txIds.length) state = 'superseded';
  else state = 'waiting';
  return { state, capturedAt: iso(row.captured_at), appliedAt: state === 'applied' ? iso(row.applied_at) : null,
    failedTransactionIds: failed, retryableTransactionIds: canRetry ? failed : [] };
}

/** A single database snapshot covers all sources. A pipeline with no current-publication receipt
 * contributes unknown, rather than allowing a faster source to stand in for it. */
export async function pipelineVisibility(db: Database, access: Access, model: PublishedOntology,
  pipelineIds: string[], client?: Sql): Promise<Map<string, SyncVisibility>> {
  const result = new Map<string, SyncVisibility>();
  if (!pipelineIds.length) return result;
  const s = db.schema;
  const { rows } = await db.withOwner(access.actorOwner, () => db.query(`
    SELECT p.id AS pipeline_id, b.index_tx_ids,b.state,b.emitted_rows,b.output_classification,b.captured_at,
      ix.*, visible.visible_as_of, visible.output_classification AS visible_classification
    FROM ${s}.pipeline_definitions p
    LEFT JOIN LATERAL (
      SELECT b.*, ${captureTimeSql(s)} AS captured_at FROM ${s}.pipeline_builds b
      WHERE b.pipeline_id=p.id AND b.owner=p.owner AND b.ontology=p.ontology AND b.release=$3 AND b.mode<>'replay_quarantined'
      ORDER BY captured_at DESC NULLS LAST, b.started_at DESC, b.id DESC LIMIT 1
    ) b ON true
    ${indexCountsSql(s)}
    LEFT JOIN LATERAL (
      SELECT ${captureTimeSql(s)} AS visible_as_of,b.output_classification FROM ${s}.pipeline_builds b
      WHERE b.pipeline_id=p.id AND b.owner=p.owner AND b.ontology=p.ontology AND b.release=$3 AND b.mode<>'replay_quarantined'
        AND ${fullyIndexedSql(s)}
      ORDER BY visible_as_of DESC NULLS LAST,b.started_at DESC,b.id DESC LIMIT 1
    ) visible ON true
    WHERE p.owner=$1 AND p.ontology=$2 AND p.id=ANY($4::uuid[])
  `, [access.principal.owner, model.document.id, model.release, pipelineIds], client));
  for (const row of rows) {
    const id = String(row.pipeline_id);
    if (!row.state) { result.set(id, unknownVisibility); continue; }
    // A read-only business account may lack the input's classification markings. No job counts,
    // connection names, operation IDs or timing side channels for a restricted input are exposed.
    try {
      access.requireDataClassification(classificationSchema.parse(row.output_classification));
      if (row.visible_classification) access.requireDataClassification(classificationSchema.parse(row.visible_classification));
    } catch {
      result.set(id, unknownVisibility);
      continue;
    }
    const { state, capturedAt } = buildVisibility(row);
    result.set(id, {state, capturedAt, visibleAsOf: iso(row.visible_as_of)});
  }
  return result;
}

export function combineVisibility(items: SyncVisibility[]): SyncVisibility {
  if (!items.length || items.some(item => item.state === 'unknown')) return unknownVisibility;
  const states = new Set(items.map(item => item.state));
  const incomplete = (['failed', 'canceled', 'build_failed', 'aborted', 'unavailable', 'waiting', 'superseded'] as const)
    .find(state => states.has(state));
  const state = states.has('partial') || (states.has('applied') && incomplete) ? 'partial'
    : incomplete ?? (states.has('applied') ? 'applied' : 'no_change');
  const oldest = (key: 'capturedAt' | 'visibleAsOf') => items.reduce<string | null>((minimum, item) => {
    const time = item[key];
    return minimum == null || time == null ? null : time < minimum ? time : minimum;
  }, items[0]![key]);
  return { state, capturedAt: oldest('capturedAt'), visibleAsOf: oldest('visibleAsOf') };
}
