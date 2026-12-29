import { readProvenance } from './workflow-graph-policy.js';
import { z } from 'zod';
import { digest, NotFound, PermissionDenied, requireScope } from '../core/identity.js';
import type { Access } from './access.js';
import type { Database, Sql } from './database.js';
import type { Metadata, PublishedOntology } from './metadata.js';

const revision = z.number().int().positive().max(2_147_483_647);
export const inspectWorkflowAdoptionSchema = z.strictObject({
  workflowId: z.uuid().transform(id => id.toLowerCase()),
  baseRevision: revision,
  candidateRevision: revision,
  expectedGeneration: z.string().regex(/^[1-9][0-9]{0,18}$/).optional(),
}).refine(i => i.baseRevision !== i.candidateRevision, 'Select distinct workflow revisions');

type Publication = {
  actor:string; source_ref:string|null; request_digest:string|null; request_id:string|null;
  generation: string;
  kind: 'publish' | 'rollback';
  revision: number;
  previous: number | null;
  target: string;
  body: unknown;
  bodyDigest: string;
};

type Counts = {
  queued: number;
  started: number;
  completed: number;
  failed: number;
  canceled: number;
  meanLatencyMs: number | null;
  adjudicated: number;
  accepted: number;
  priced: number;
  meanCostUsd: number | null;
};

type Selection = { workflowId: string; owner: string; ontology: string; release: string };

// Only post-upgrade runs have an admission pin. A draft or prior publication may have
// identical JSON, the same revision number and even an overlapping execution window.
async function measure(
  db: Database,
  client: Sql,
  scope: Selection,
  model: PublishedOntology,
  access: Access,
  publication: Publication,
  exclude: string[] | null,
) {
  const values: unknown[] = [
    scope.owner, scope.ontology, scope.workflowId, scope.release,
    publication.generation, publication.revision, publication.body, publication.target,
    exclude, publication.actor, model.projection, access.readableScopes,
  ];
  const rowPolicy = access.rowSql(model, publication.target, values, 'obj.properties');
  const { rows } = await db.query<Counts>(`
    SELECT count(*)::int AS queued,
           count(*) FILTER (WHERE r.attempts > 0)::int AS started,
           count(*) FILTER (WHERE r.state='completed' AND r.attempts > 0)::int AS completed,
           count(*) FILTER (WHERE r.state='failed' AND r.attempts > 0)::int AS failed,
           count(*) FILTER (WHERE r.state='canceled')::int AS canceled,
           avg(extract(epoch from r.updated_at-r.created_at)*1000)
             FILTER (WHERE r.state='completed' AND r.attempts > 0)::float8 AS "meanLatencyMs",
           count(o.run_id) FILTER (WHERE r.state='completed' AND r.attempts > 0)::int AS adjudicated,
           count(o.run_id) FILTER (WHERE r.state='completed' AND r.attempts > 0 AND o.accepted)::int AS accepted,
           count(cost.usd)::int AS priced, avg(cost.usd)::float8 AS "meanCostUsd"
    FROM ${db.schema}.workflow_runs r
    LEFT JOIN ${db.schema}.workflow_outcomes o ON o.run_id=r.id AND o.owner=r.owner AND o.ontology=r.ontology
      AND o.reviewer<>coalesce(r.actor_owner,r.owner)
      AND o.reviewer<>$10
      AND o.adjudicated_at>=r.updated_at
      AND ($9::text[] IS NULL OR NOT (o.reviewer=ANY($9)))
    LEFT JOIN LATERAL (
      SELECT sum((e.event->>'actualCostMicrousd')::numeric)/1000000 AS usd
      FROM ${db.schema}.execution_trace e
      WHERE e.owner=r.owner AND e.task_id=r.proposal_task AND e.release=r.release
        AND e.event->>'kind'='model-egress' AND e.event->>'route'='workflow_step'
      HAVING count(*)=count(DISTINCT e.event->>'ledgerEntryId')
        AND count(*)=count(e.event->>'actualCostMicrousd')
        AND count(*) FILTER (WHERE e.event->>'ledgerStatus'='settled'
            AND e.requirements='[]'::jsonb AND NOT coalesce((e.event->>'reconcilePending')::boolean,false))=count(*)
    ) cost ON r.state='completed' AND r.attempts > 0
    WHERE r.owner=$1 AND r.ontology=$2 AND r.workflow_id=$3 AND r.release=$4
      AND r.publication_generation=$5 AND r.workflow_revision=$6 AND r.body=$7::jsonb
      AND r.object_ref->>'type'=$8
      AND EXISTS (
        SELECT 1 FROM ${db.schema}.objects obj
        WHERE obj.projection=$11 AND obj.owner=ANY($12::text[])
          AND obj.type=r.object_ref->>'type' AND obj.id=r.object_ref->>'id'
          AND (${rowPolicy})
      )`,
  values, client);
  const counts = rows[0]!;
  const outcomes = counts.completed + counts.failed;
  return {
    generation: publication.generation, revision: publication.revision, bodyDigest: publication.bodyDigest,
    ...counts, acceptanceRate: counts.adjudicated ? counts.accepted / counts.adjudicated : null,
    outcomes, failureRate: outcomes ? counts.failed / outcomes : null,
    meanCostUsd: counts.priced === counts.completed ? counts.meanCostUsd : null,
  };
}

type Metrics = Awaited<ReturnType<typeof measure>>;
const minOutcomes = 3;

// A completed run contributes to business acceptance only after explicit human adjudication.
function regressions(base: Metrics, candidate: Metrics) {
  const reasons: string[] = [];
  if (Math.min(base.adjudicated, candidate.adjudicated) >= minOutcomes
      && (BigInt(base.accepted) * BigInt(candidate.adjudicated) - BigInt(candidate.accepted) * BigInt(base.adjudicated)) * 10n
        >= BigInt(base.adjudicated) * BigInt(candidate.adjudicated))
    reasons.push('business_acceptance');
  if (base.outcomes > 0 && candidate.outcomes > 0
      && (BigInt(candidate.failed) * BigInt(base.outcomes) - BigInt(base.failed) * BigInt(candidate.outcomes)) * 10n
        >= BigInt(base.outcomes) * BigInt(candidate.outcomes))
    reasons.push('failure_rate');
  if (Math.min(base.completed, candidate.completed) >= minOutcomes) {
    if (base.meanLatencyMs !== null && candidate.meanLatencyMs !== null
        && candidate.meanLatencyMs >= Math.max(base.meanLatencyMs * 2, base.meanLatencyMs + 1000))
      reasons.push('completion_latency');
    if (base.meanCostUsd !== null && candidate.meanCostUsd !== null && candidate.meanCostUsd > base.meanCostUsd * 1.2)
      reasons.push('settled_model_cost');
  }
  return reasons;
}

// Validate before acquiring a connection. The caller holds the publication lock
// until its inspection or individual adjudication has finished.
function selectPublications(db: Database, metadata: Metadata, ontology: string, access: Access, raw: unknown) {
  const input = inspectWorkflowAdoptionSchema.parse(raw);
  const { workflowId, baseRevision, candidateRevision } = input;
  requireScope(access.principal, 'ontology:read');
  requireScope(access.principal, 'tasks:read');
  const { owner } = access.principal;
  access.require(ontology, 'manage_definition', ontology, true);
  access.requireWriteScope(owner);
  return async (client: Sql) => {
    await db.setOwner(client, access.actorOwner);
    const model = await metadata.active(ontology, client, true);
    const { release } = model;
    const scope = { workflowId, owner, ontology, release };
    const { rows: [head] } = await db.query<{
      generation: string; revision: number | null; target: string | null; release: string | null; body: unknown;
    }>(`SELECT publication_generation::text AS generation, published_revision AS revision,
               published_target AS target, published_release AS release, published_body AS body
        FROM ${db.schema}.workflows
        WHERE owner=$1 AND ontology=$2 AND id=$3 AND body->>'kind' IS NULL FOR SHARE`,
    [owner, ontology, workflowId], client);
    await access.refresh(client);
    access.require(ontology, 'manage_definition', ontology, true);
    access.requireWriteScope(owner);
    if (!head) throw new NotFound('Workflow is unavailable');
    const report = {
      workflowId, baseRevision, candidateRevision, release,
      publicationGeneration: head.generation, publishedRevision: head.revision,
      businessStatus: 'insufficient_evidence', baseline: null, candidate: null, rollback: null, reasons: [] as string[], minOutcomes,
    };
    if (head.revision !== candidateRevision || head.release !== release || !head.target
        || (input.expectedGeneration && head.generation !== input.expectedGeneration))
      return { report, status: 'stale_publication' as const };
    access.readMetadata(model, head.target);
    const { rows } = await db.query<Publication>(`
      SELECT p.generation::text, p.kind, p.revision, p.actor, r.source_ref,p.request_id,p.request_digest, p.previous_revision AS previous,
             p.target_type AS target, r.body, r.body_digest AS "bodyDigest"
      FROM ${db.schema}.workflow_publications p
      JOIN ${db.schema}.workflow_revisions r USING (workflow_id, owner, ontology, revision)
      WHERE p.owner=$1 AND p.ontology=$2 AND p.workflow_id=$3 AND p.release=$4
        AND p.target_type=$5 AND p.generation IN ($6::bigint, $6::bigint-1)
        AND p.kind IN ('publish','rollback') AND p.body_digest=r.body_digest
        AND EXISTS (SELECT 1 FROM ${db.schema}.workflow_publications src
          WHERE src.workflow_id=p.workflow_id AND src.owner=p.owner AND src.ontology=p.ontology
            AND src.revision=p.revision AND src.target_type=p.target_type AND src.body_digest=p.body_digest
            AND src.kind='publish' AND src.generation <= p.generation)
      ORDER BY p.generation DESC`,
    [owner, ontology, workflowId, release, head.target, head.generation], client);
    const [current, previous] = rows;
    if (!current || current.generation !== head.generation || current.revision !== candidateRevision
        || current.bodyDigest !== digest(current.body) || current.bodyDigest !== digest(head.body))
      return { report, status: 'insufficient_evidence' as const };
    const source = current.kind === 'publish' ? readProvenance(current) : null;
    const baseline = current.kind === 'publish' && current.previous === baseRevision
      && previous?.revision === baseRevision && previous.bodyDigest === digest(previous.body) ? previous : null;
    return { report, model, scope, current, baseline, source };
  };
}

async function recheckAccess(access: Access, client: Sql, owner: string) {
  await access.refresh(client);
  access.requireWriteScope(owner);
  if (!await access.canReturn(access.dataRequirements(), client))
    throw new PermissionDenied('Workflow adoption permissions changed');
}

// Adjudication reads and authorizes the selected object and steps separately.
// The decision only requires verified publication pins, never cohort statistics.
export async function adjudicationPair(db: Database, metadata: Metadata, ontology: string, access: Access, raw: unknown, client: Sql) {
  const pair = await selectPublications(db, metadata, ontology, access, raw)(client);
  if (pair.status) return null;
  // Building the row predicate records policy and classification dependencies,
  // including related types. Both revisions are pinned to this same target.
  access.rowSql(pair.model, pair.current.target, []);
  await recheckAccess(access, client, pair.scope.owner);
  if (!pair.baseline) return null;
  return { release: pair.scope.release, baseGeneration: pair.baseline.generation, candidateGeneration: pair.current.generation };
}

export async function inspectWorkflowAdoption(db: Database, metadata: Metadata, ontology: string, access: Access, raw: unknown, tx?: Sql) {
  const select = selectPublications(db, metadata, ontology, access, raw);
  const inspect = async (client: Sql) => {
    const pair = await select(client);
    if (pair.status) return { ...pair.report, status: pair.status };
    const { report, scope, model, current, source } = pair;
    const excluded = source ? [source.proposer,source.publisher,source.approvedBy] : null;
    const candidate = await measure(db, client, scope, model, access, current, excluded);
    const baseline = pair.baseline ? await measure(db, client, scope, model, access, pair.baseline, excluded) : null;
    await recheckAccess(access, client, scope.owner);
    if (!candidate.started) return { ...report, candidate, baseline, status: 'published' };
    if (!baseline || Math.min(baseline.outcomes, candidate.outcomes) < minOutcomes)
      return { ...report, candidate, baseline, status: 'insufficient_evidence' };
    const reasons = regressions(baseline, candidate);
    return {
      ...report, baseline, candidate, reasons,
      businessStatus: Math.min(baseline.adjudicated, candidate.adjudicated) < minOutcomes
        ? 'insufficient_evidence' : reasons.includes('business_acceptance') ? 'regression' : 'measured',
      status: reasons.length ? 'regression' : 'consumed',
      rollback: reasons.length ? {
        service: 'rollback_workflow', requiresHumanApproval: true,
        // An authorized operator must add a fresh requestId and execute the separately guarded service.
        input: { id: report.workflowId, revision: report.baseRevision, targetType: current.target, expectedGeneration: current.generation },
      } : null,
    };
  };
  return tx ? inspect(tx) : db.transaction(inspect);
}
