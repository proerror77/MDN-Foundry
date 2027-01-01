import { Conflict } from '../core/identity.js';
import { combineClassification } from '../ontology/classification.js';
import type { Access } from './access.js';
import { authorizeDatasourceAccess, type InputSnapshotRecord } from './data-connections.js';
import type { Database, Sql } from './database.js';
import type { PublishedOntology } from './published-ontology.js';
import { captureTimeSql, indexCountsSql } from './pipeline-visibility.js';
import type { PipelineDefinitionRecord } from './pipelines.js';

// Sharing requires one persisted outcome per captured row, including dropped,
// merged and quarantined rows. Aggregate, join and union cannot guarantee that.
const rowOutcomeSteps = new Set([
  'normalize', 'map_fields', 'filter', 'split', 'deduplicate', 'window', 'wasm_row_transform',
]);

export function canShareFullBuild(pipeline: PipelineDefinitionRecord, mode: string) {
  const def = pipeline.definition;
  return mode === 'full' && !def.dag && !def.entityResolution && def.fullSyncBehavior !== 'replace_datasource'
    && def.inputs.length === 1 && def.inputs[0]!.kind !== 'dataset'
    && def.steps.every(step => rowOutcomeSteps.has(step.kind));
}

export interface SharedBuildDecision {
  scheduleId: string;
  candidate?: Record<string, unknown>;
}

// Failed heads do not advance the cursor. Appending a new offset cannot repair
// them. Recheck after submitNext takes the stream lock, before committing it.
export async function requireOpenSyncStream(
  db: Database, client: Sql, pipeline: PipelineDefinitionRecord, beforeCommit = false,
) {
  const { rows: [head] } = await db.query(
    `SELECT t.state FROM ${db.schema}.index_streams s
       JOIN ${db.schema}.index_transactions t USING (owner, ontology, source, stream)
      WHERE s.owner=$1 AND s.ontology=$2 AND s.source=$3 AND s.stream=$4 AND t.offset_value=s.applied_offset+1
      ${beforeCommit ? 'FOR SHARE OF t' : ''}`,
    [pipeline.owner, pipeline.ontology, pipeline.targetDatasource, `pipeline:${pipeline.name}`], client,
  );
  if (head?.state === 'failed') throw new Conflict('Retry the failed index transaction at the stream head before synchronizing');
}

// Advance only a successfully confirmed observation, in the same transaction
// as the build, adoption or fenced skip. A late equivalent read can never
// regress the boundary. Keep both timestamps at PostgreSQL precision.
export async function confirmSharedCapture(
  db: Database, client: Sql, access: Access, model: PublishedOntology, pipeline: PipelineDefinitionRecord,
  scheduleId: string, snapshotId: string, newBuild = false,
) {
  const { rowCount } = await db.query(
    `UPDATE ${db.schema}.pipeline_sync_schedules sc
        SET confirmed_capture_at=greatest(sc.confirmed_capture_at,i.created_at)
       FROM ${db.schema}.input_snapshots i JOIN ${db.schema}.ontology o ON o.id=i.ontology
      WHERE sc.id=$1 AND sc.owner=$2 AND sc.ontology=$3 AND sc.pipeline_id=$4 AND sc.created_by=$5
        AND sc.enabled AND sc.skip_unchanged AND sc.mode='full' AND o.release=$6
        AND i.id=$7 AND i.owner=sc.owner AND i.ontology=sc.ontology AND i.created_by=sc.created_by AND i.complete_input
        AND (NOT $8::boolean OR sc.confirmed_capture_at IS NULL
             OR coalesce(i.capture_started_at,i.created_at)>sc.confirmed_capture_at)`,
    [scheduleId, access.principal.owner, model.document.id, pipeline.id, access.actorOwner, model.release,
      snapshotId, newBuild], client,
  );
  if (rowCount !== 1) throw new Conflict('The scheduled capture is stale or no longer authorized');
}

async function requireBuildReceipts(
  db: Database, client: Sql, row: Record<string, unknown>, inputRows: number, manual = false,
) {
  const ids = row.index_tx_ids as string[];
  // Stored bulk transactions can be larger than the current writer's chunks.
  const maxChunkRows = 10_000;
  // A manual recompute can use an independent stream. Its actual projection
  // must be proven; only the original scheduled stream is eligible for reuse.
  const alternate = manual && row.single_stream && row.applied === ids.length && row.applied_at;
  if (row.state !== 'succeeded' || !row.finished_at || Number(row.input_rows) !== inputRows ||
      Number(row.emitted_rows) + Number(row.dropped_rows) + Number(row.merged_rows) + Number(row.quarantined_rows) !== inputRows ||
      (ids.length === 0) !== (Number(row.emitted_rows) === 0) || row.known !== ids.length ||
      (ids.length > 0 && (!row.same_producer || (!row.same_stream && !alternate))) ||
      row.superseded || row.unconfirmed)
    throw new Conflict('Scheduled build has incomplete or invalid index receipts');
  if (Array.isArray(row.failed_ids) && row.failed_ids.length) throw new Conflict('Retry the failed index transaction before synchronizing');
  if (row.canceled) throw new Conflict('Scheduled index transaction was canceled. Change the input or explicitly recompute it');

  // An applied transaction on the same stream may belong to a different build.
  // Probe only the selected build's emitted outcomes. Count every outcome before
  // checking scope, so a missing, extra or misattributed row cannot disappear.
  const { rows: [proof] } = await db.query<{ valid: boolean }>(
    `WITH chunks AS (
       SELECT index_tx_id, count(*) AS n,
              bool_and(owner=$2 AND ontology=$3 AND input_snapshot_id=$4) AS bound
         FROM ${db.schema}.pipeline_row_outcomes
        WHERE build_id=$1 AND outcome='emitted'
        GROUP BY index_tx_id
     )
     SELECT count(*)=cardinality($5::uuid[]) AND coalesce(sum(n),0)=$6::bigint
        -- Only the final offset can be shorter than the writer's full
        -- chunk width (1000 for standard writes, 10000 for bulk writes).
        AND coalesce(max(n),0)<=$7::int
        AND (count(*)<=1 OR (max(n) IN (1000, $7::int)
             AND min(n) FILTER (WHERE index_tx_id<>($5::uuid[])[cardinality($5)])=max(n)))
        AND coalesce(bool_and(bound AND index_tx_id IS NOT NULL AND index_tx_id=ANY($5)),true) AS valid
       FROM chunks`,
    [row.id, row.owner, row.ontology, row.original_id, ids, row.emitted_rows, maxChunkRows], client,
  );
  if (!proof?.valid) throw new Conflict('Scheduled index receipts do not match emitted build outcomes');
}

/**
 * Inspect ONLY the most recent execution. Searching history by digest would skip the
 * second A in A → B → A. A manual success is a barrier, never a reusable execution.
 * Start callers hold the per-pipeline election lock until INSERT commits. The
 * unchanged fast path already holds the schedule row exclusively. Client starts
 * lock the same row before reading its latest confirmation time.
 */
export async function sharedBuildDecision(
  db: Database, client: Sql, access: Access, model: PublishedOntology, pipeline: PipelineDefinitionRecord,
  snapshot: InputSnapshotRecord, origin: 'client' | 'schedule' | 'unchanged',
): Promise<SharedBuildDecision> {
  const scheduled = origin !== 'client';
  const s = db.schema;
  const owner = access.principal.owner;
  const ontology = model.document.id;
  const actor = access.actorOwner;
  const classification = combineClassification(model.document.classification, snapshot.classification);
  access.requireDataClassification(classification);
  // The scheduler fences its claim after INSERT, keeping renewal independent during
  // slow INSERT triggers. Only a direct caller needs to pin the schedule here.
  const { rows: [schedule] } = await db.query<{
    id: string; last_build_id: string | null; datasource: string | null; stale: boolean | null;
  }>(
    `SELECT sc.id, sc.last_build_id, c.datasource,
            sc.confirmed_capture_at >= coalesce(i.capture_started_at,i.created_at) AS stale
       FROM ${s}.pipeline_sync_schedules sc
       JOIN ${s}.ontology o ON o.id=sc.ontology AND o.release=$5
       JOIN ${s}.input_snapshots i ON i.owner=sc.owner AND i.ontology=sc.ontology AND i.id=$6
       JOIN ${s}.data_connections c ON c.id=i.connection_id AND c.owner=i.owner AND c.ontology=i.ontology
      WHERE sc.owner=$1 AND sc.ontology=$2 AND sc.pipeline_id=$3 AND sc.created_by=$4
        AND sc.enabled AND sc.skip_unchanged AND sc.mode='full' AND c.kind='file_csv'
        AND i.complete_input AND i.capture_options->>'storageFormat'='csv'
        AND i.connection_id=$7 AND i.snapshot_digest=$8 AND i.row_count=$9 AND i.classification=$10::jsonb
        AND i.created_by=$4 ${scheduled ? '' : 'FOR NO KEY UPDATE OF sc'}`,
    [owner, ontology, pipeline.id, actor, model.release, snapshot.id, snapshot.connectionId, snapshot.snapshotDigest,
      snapshot.rowCount, JSON.stringify(snapshot.classification)], client,
  );
  if (!schedule) throw new Conflict('Scheduled reuse requires a complete CSV and a matching active full skip-unchanged schedule');

  access.requireReadScope(owner);
  authorizeDatasourceAccess(access, model, schedule.datasource, false);
  await requireOpenSyncStream(db, client, pipeline);
  const readCandidate = (originalOnly = false) => db.query(
    `SELECT b.*, ${captureTimeSql(s)} AS captured_at, ix.*,
            b.execution_lease_until > clock_timestamp() AS live,
            src.id AS original_id,
            (src.id<>req.id AND src.created_at >= coalesce(req.capture_started_at,req.created_at)) AS newer,
            (src.connection_id=req.connection_id AND src.snapshot_digest=req.snapshot_digest
             AND src.row_count=req.row_count AND src.capture_options=req.capture_options
             AND src.complete_input AND src.classification=req.classification
             AND src.created_by=req.created_by AND b.output_classification=$5::jsonb) AS same_input,
            provenance.*,
            EXISTS (
              SELECT 1 FROM ${s}.pipeline_builds other
               WHERE other.owner=b.owner AND other.ontology=b.ontology AND other.pipeline_id=b.pipeline_id
                 AND other.id<>b.id AND other.sync_schedule_id IS NULL
                 -- An older unfinished manual run has not changed the confirmed
                 -- scheduled result. A later commit still invalidates it below.
                 AND ((other.state='running' AND other.execution_lease_until > clock_timestamp()
                       AND (NOT $9::boolean OR b.id IS DISTINCT FROM $8::uuid OR other.mode='replay_quarantined'))
                   OR (other.state='succeeded' AND other.finished_at>b.finished_at
                       AND (other.mode<>'replay_quarantined' OR other.parent_build_id IS DISTINCT FROM b.id)))
            ) AS intervened
       FROM (
         SELECT * FROM ${s}.pipeline_builds
          WHERE owner=$1 AND ontology=$2 AND pipeline_id=$3 AND mode<>'replay_quarantined'
            AND (NOT $10::boolean OR id=$8::uuid)
            -- A failed last execution from before opt-in is still a barrier.
            AND (id=$8::uuid OR sync_schedule_id IS NOT NULL OR state='succeeded'
                 OR (state='running' AND execution_lease_until > clock_timestamp()))
          ORDER BY started_at DESC,id DESC LIMIT 1
       ) b
       JOIN ${s}.input_snapshots req ON req.id=$4 AND req.owner=b.owner AND req.ontology=b.ontology
       LEFT JOIN ${s}.input_snapshots src ON src.id=b.input_snapshot_ids[1] AND src.owner=b.owner AND src.ontology=b.ontology
       CROSS JOIN LATERAL (
         SELECT bool_and(t.source=$6 AND t.actor_owner IS NOT DISTINCT FROM b.started_by) AS same_producer,
                bool_and(t.stream=$7) AS same_stream, min(t.stream)=max(t.stream) AS single_stream
           FROM ${s}.index_transactions t WHERE t.id=ANY(b.index_tx_ids)
       ) provenance
       ${indexCountsSql(s)}`,
    [owner, ontology, pipeline.id, snapshot.id, JSON.stringify(classification), pipeline.targetDatasource, `pipeline:${pipeline.name}`,
      schedule.last_build_id, scheduled, originalOnly],
    client,
  );
  const { rows: [row] } = await readCandidate();
  const start = () => {
    if (schedule.stale) throw new Conflict('A newer scheduled input was already confirmed; this capture is stale');
    return { scheduleId: schedule.id };
  };
  if (!row) return start();
  // Reject a delayed or overlapping capture before considering any retry. In
  // particular, a failed intermediate build must not erase the order boundary.
  if (row.newer && (!row.same_input || row.state === 'failed'))
    throw new Conflict('A newer pipeline input prevents submitting this stale capture');
  // Existing last_build_id is also a durable attestation for a native run made
  // before this expansion. Unmarked client builds never acquire that privilege.
  const marked = row.sync_schedule_id === schedule.id || (row.sync_schedule_id == null && row.id === schedule.last_build_id);
  // Only the existing fenced unchanged path can keep a previously verified
  // native receipt across a same-input manual recompute. Do not adopt or
  // return the manual receipt, even when its input and output scope match.
  const preserveLastBuild = !marked && origin === 'unchanged' && row.sync_schedule_id == null
    && row.state === 'succeeded' && row.same_input === true && schedule.last_build_id != null;
  if ((!marked && !preserveLastBuild) || row.release !== model.release || row.mode !== 'full' || row.started_by !== actor) {
    if (row.state === 'running')
      throw new Conflict('A different or newer pipeline build prevents scheduled reuse');
    return start();
  }
  if (!row.original_id || (row.input_snapshot_ids as string[]).length !== 1)
    throw new Conflict('Scheduled build is missing its original input receipt');
  if (!row.same_input || row.state === 'failed') {
    if (row.state === 'running') throw new Conflict('A different sync input is already in progress');
    const decision = start(); // Reject stale captures before considering a retry.
    // Only a scheduled tick observes the schedule's backoff. A new capture of
    // the same bytes must not give the other automatic entry its own retry loop.
    if (!scheduled && row.state === 'failed' && row.same_input)
      throw new Conflict('Scheduled build failed on this input. Wait for the scheduler to retry or explicitly recompute');
    return decision;
  }
  if (row.state === 'aborted')
    throw new Conflict(`Scheduled build ${row.id} aborted on this input. Change the input or explicitly recompute it`);
  if (row.state === 'running') {
    if (!row.live) throw new Conflict('Scheduled build no longer owns its execution lease');
  } else {
    // A manual writer can start before this build but commit after it. A
    // replay of this build itself is handled by the quarantine check below.
    if (row.intervened) throw new Conflict('A manual build or replay prevents scheduled reuse');
    await requireBuildReceipts(db, client, row, snapshot.rowCount, preserveLastBuild);
    if (preserveLastBuild) {
      // The manual receipt establishes that the latest write had the same
      // input. Only the original scheduled receipt may justify a skip.
      const { rows: [original] } = await readCandidate(true);
      if (!original || original.id !== schedule.last_build_id || original.started_by !== actor ||
          original.release !== model.release || original.mode !== 'full' || !original.same_input ||
          (original.sync_schedule_id != null && original.sync_schedule_id !== schedule.id) ||
          (original.input_snapshot_ids as string[]).length !== 1)
        throw new Conflict('The original scheduled input receipt is missing or inconsistent');
      await requireBuildReceipts(db, client, original, snapshot.rowCount);
      return { scheduleId: schedule.id, candidate: original };
    }
    if (!scheduled && Number(row.quarantined_rows) > 0) {
      const { rows: [details] } = await db.query(
        `SELECT count(*)::int AS open FROM ${s}.quarantined_rows
         WHERE owner=$1 AND ontology=$2 AND build_id=$3 AND state='open' AND input_snapshot_id=$4 AND datasource=$5`,
        [owner, ontology, row.id, row.original_id, pipeline.targetDatasource], client,
      );
      if (details?.open !== Number(row.quarantined_rows))
        throw new Conflict('Scheduled build quarantine receipts are incomplete or already resolved');
    }
  }
  return { scheduleId: schedule.id, candidate: row };
}
