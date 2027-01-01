import { readProvenance } from './workflow-graph-policy.js';
import { z } from 'zod';
import { digest, NotFound, PermissionDenied, requireScope } from '../core/identity.js';
import type { Access } from './access.js';
import type { Database, Sql } from './database.js';
import type { Metadata } from './metadata.js';
import type { PublishedOntology } from './published-ontology.js';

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
  current: Publication,
  baseline: Publication | null,
  exclude: string[] | null,
) {
  const values: unknown[] = [
    scope.owner, scope.ontology, scope.workflowId, scope.release, current.target,
    model.projection, access.readableScopes, exclude,
    current.generation, current.revision, current.body, current.actor,
    baseline?.generation, baseline?.revision, baseline?.body, baseline?.actor,
  ];
  // Both publications have the same release and target. Apply one fresh row
  // policy and measure both cohorts in one statement snapshot.
  const rowPolicy = access.rowSql(model, current.target, values, 'obj.properties');
  const { rows } = await db.query<Counts & { generation: string }>(`
    WITH pins(generation,revision,body,actor) AS (
      VALUES ($9::bigint,$10::int,$11::jsonb,$12::text), ($13::bigint,$14::int,$15::jsonb,$16::text)
    ), pinned AS MATERIALIZED (
      -- Resolve the JSON object ID before probing the RLS-protected objects index.
      SELECT r.id,p.generation,p.actor AS publisher,coalesce(r.actor_owner,r.owner) AS executor,
             r.object_ref->>'id' AS object_id,r.state,r.attempts,r.updated_at,r.updated_at-r.created_at AS latency,
             CASE WHEN r.state='completed' AND r.attempts>0 THEN r.proposal_task END AS task
      FROM ${db.schema}.workflow_runs r
      JOIN pins p ON r.publication_generation=p.generation AND r.workflow_revision=p.revision AND r.body=p.body
      WHERE r.owner=$1 AND r.ontology=$2 AND r.workflow_id=$3 AND r.release=$4
        AND r.publication_generation IN ($9,$13) AND r.object_ref->>'type'=$5
    ), runs AS MATERIALIZED (
      SELECT r.id,r.generation,r.state,r.attempts,r.latency,r.task,o.accepted
      FROM pinned r
      LEFT JOIN ${db.schema}.workflow_outcomes o ON o.run_id=r.id AND o.owner=$1 AND o.ontology=$2
        AND r.state='completed' AND r.attempts>0
        AND o.reviewer<>r.executor AND o.reviewer<>r.publisher
        AND o.adjudicated_at>=r.updated_at
        AND ($8::text[] IS NULL OR NOT (o.reviewer=ANY($8)))
      -- Check each referenced ID once. A matching ID in two readable scopes still counts once.
      WHERE (r.object_id IN (
        SELECT obj.id FROM (SELECT DISTINCT object_id FROM pinned) refs
        JOIN ${db.schema}.objects obj ON obj.projection=$6 AND obj.owner=ANY($7::text[])
          AND obj.type=$5 AND obj.id=refs.object_id
        WHERE (${rowPolicy})
      )) IS TRUE
    ), costs AS (
      -- Aggregate each ledger once per publication and task. Weight by runs only after settlement checks.
      SELECT tasks.generation, tasks.run_count, sum((e.event->>'actualCostMicrousd')::numeric)/1000000 AS usd
      FROM (
        SELECT generation, task, count(*) AS run_count
        FROM runs WHERE task IS NOT NULL GROUP BY generation, task
      ) tasks
      JOIN ${db.schema}.execution_trace e ON e.owner=$1 AND e.task_id=tasks.task AND e.release=$4
      WHERE e.event->>'kind'='model-egress' AND e.event->>'route'='workflow_step'
      GROUP BY tasks.generation, tasks.task, tasks.run_count
      HAVING count(*)=count(DISTINCT e.event->>'ledgerEntryId')
        AND count(*)=count(e.event->>'actualCostMicrousd')
        AND count(*) FILTER (WHERE e.event->>'ledgerStatus'='settled'
            AND e.requirements='[]'::jsonb AND NOT coalesce((e.event->>'reconcilePending')::boolean,false))=count(*)
    ), totals AS (
      SELECT p.generation::text, count(r.id)::int AS queued,
           count(*) FILTER (WHERE r.attempts > 0)::int AS started,
           count(*) FILTER (WHERE r.state='completed' AND r.attempts > 0)::int AS completed,
           count(*) FILTER (WHERE r.state='failed' AND r.attempts > 0)::int AS failed,
           count(*) FILTER (WHERE r.state='canceled')::int AS canceled,
           avg(extract(epoch from r.latency)*1000)
             FILTER (WHERE r.state='completed' AND r.attempts > 0)::float8 AS "meanLatencyMs",
           count(r.accepted)::int AS adjudicated, count(*) FILTER (WHERE r.accepted)::int AS accepted
      FROM pins p
      LEFT JOIN runs r ON r.generation=p.generation
      WHERE p.generation IS NOT NULL
      GROUP BY p.generation
    )
    SELECT totals.*, coalesce(priced,0)::int AS priced, "meanCostUsd"
    FROM totals
    LEFT JOIN (
      SELECT generation::text, sum(run_count) AS priced, (sum(usd*run_count)/sum(run_count))::float8 AS "meanCostUsd"
      FROM costs GROUP BY generation
    ) prices USING (generation)`,
  values, client);
  const metrics = (publication: Publication) => {
    const counts = rows.find(row => row.generation === publication.generation)!;
    const outcomes = counts.completed + counts.failed;
    return {
      revision: publication.revision, bodyDigest: publication.bodyDigest,
      ...counts, acceptanceRate: counts.adjudicated ? counts.accepted / counts.adjudicated : null,
      outcomes, failureRate: outcomes ? counts.failed / outcomes : null,
      meanCostUsd: counts.priced === counts.completed ? counts.meanCostUsd : null,
    };
  };
  return { candidate: metrics(current), baseline: baseline && metrics(baseline) };
}

type Metrics = Awaited<ReturnType<typeof measure>>['candidate'];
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

// Monitor configuration and individual adjudication only need authorized pins.
// Adjudication also reads and authorizes the selected object and steps separately.
export async function verifiedPublicationPair(db: Database, metadata: Metadata, ontology: string, access: Access, raw: unknown, client: Sql) {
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
    const { candidate, baseline } = await measure(db, client, scope, model, access, current, pair.baseline, excluded);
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
