import { z } from 'zod';
import { Conflict, NotFound, PermissionDenied, digest, requireScope } from '../core/identity.js';
import { objectRefSchema, type ObjectRef } from '../ontology/schema.js';
import type { Access } from './access.js';
import { executionSteps, type Automation } from './automation.js';
import type { Database, Sql } from './database.js';
import type { PublishedOntology } from './published-ontology.js';
import { Objects } from './objects.js';
import { isSharedScopeOwner } from './organizations.js';
import { canInspectRelated } from './workflow-related.js';
import { publicationPin, readProvenance, type GraphProvenance } from './workflow-graph-policy.js';

const uuid = z.uuid().transform(v => v.toLowerCase());
export const inspectWorkflowEvidenceSchema = z.strictObject({
  workflowId:uuid.optional(), cursor:uuid.optional(), limit:z.number().int().min(1).max(50).default(10),
  runLimit:z.number().int().min(1).max(50).default(10),
});
export const adjudicatePublishedRunSchema = publicationPin.extend({ runId:uuid, accepted:z.boolean() });
type Head = { workflowId:string; name:string; baseRevision:number; expectedGeneration:string; targetType:string; body:unknown };
type Publication = {
  generation:string; revision:number; body:unknown; target:string; actor:string;
  bodyDigest:string; kind:string; previous:number|null; recordedAt:Date;
  source_ref:string|null; request_digest:string|null; request_id:string|null;
};

export async function publicationHistory(db:Database, client:Sql,
  owner:string, model:PublishedOntology, workflowId:string, generation:string) {
  const rows = await db.query<Publication>(`
    SELECT p.generation::text, p.kind, p.actor, p.revision, p.target_type AS target,
      p.previous_revision AS previous, p.body_digest AS "bodyDigest", p.recorded_at AS "recordedAt",
      p.request_id,p.request_digest,r.source_ref,r.body
    FROM ${db.schema}.workflow_publications p
    JOIN ${db.schema}.workflow_revisions r USING(workflow_id,owner,ontology,revision)
    WHERE p.owner=$1 AND p.ontology=$2 AND p.workflow_id=$3 AND p.release=$4
      AND p.generation IN ($5::bigint,$5::bigint-1) AND p.kind IN ('publish','rollback')
      AND r.body_digest=p.body_digest ORDER BY p.generation DESC`,
  [owner,model.document.id,workflowId,model.release,generation],client);
  const [current, previous] = rows.rows;
  if (!current || current.generation !== generation || digest(current.body) !== current.bodyDigest) return {};
  const adjacent = current.kind === 'publish' && previous && previous.target === current.target
    && previous.revision === current.previous && digest(previous.body) === previous.bodyDigest;
  const origin = current.kind === 'publish' ? readProvenance(current) : null;
  if (origin && (!adjacent || origin.workflowId !== workflowId || origin.baseRevision !== previous.revision
    || origin.expectedGeneration !== previous.generation)) throw new Conflict('Graph publication chain mismatch');
  return { current, previous:adjacent ? previous : undefined, origin };
}

export function requireIndependentReviewer(reviewer:string, executor:string, publisher:string, origin?:GraphProvenance|null) {
  if ([executor,publisher,origin?.publisher,origin?.proposer,origin?.approvedBy].includes(reviewer))
    throw new PermissionDenied('Independent outcome reviewer required');
}

type StepReceipt = {
  requirements:Parameters<Access['canReturn']>[0]; read_markings:unknown; completed_at:Date|null;
  position:number; action:string; input:unknown; result:unknown; committed:boolean|null; fingerprint:string|null;
  empty_journal:boolean|null; before_values:Record<string,unknown>|null; after_values:Record<string,unknown>|null;
};

// A completed run is not a write. Only attest a visible business-property change to a returned
// object. An unrelated edit, an external effect, or a later run touching the same object is not proof.
async function resultEffect(graph:Objects, steps:ReturnType<typeof executionSteps>, receipts:StepReceipt[], results:unknown) {
  if (!Array.isArray(results) || results.length !== receipts.length) return 'unproven';
  let changed=false;
  for (const [index,receipt] of receipts.entries()) {
    const step=steps[receipt.position], result=objectRefSchema.safeParse(receipt.result);
    if (!step || step.action!==receipt.action || !receipt.committed || !result.success
      || receipt.fingerprint!==digest({release:graph.model.release,action:step.action,input:receipt.input})
      || results[index]?.step!==step.name || !results[index]?.object || digest(results[index].object)!==digest(result.data))
      return 'unproven';
    const {before_values:before,after_values:after}=receipt;
    await graph.read(result.data);
    if (receipt.empty_journal) continue;
    if (!after) return 'unproven';
    const visibleAfter=graph.access.maskHistoricalSnapshot(graph.model,result.data.type,after);
    const visibleBefore=before && graph.access.maskHistoricalSnapshot(graph.model,result.data.type,before);
    // A masked field can appear as a newly added null. Never count that shape change as an edit.
    if (!visibleAfter || digest(visibleAfter)!==digest(after)
      || (before && (!visibleBefore || digest(visibleBefore)!==digest(before)))) return 'unproven';
    if (!before || digest(before)!==digest(after)) changed=true;
  }
  if (steps.some((step,i)=>!step.when && !step.skipIfUnrelated && !receipts.some(r=>r.position===i))) return 'unproven';
  return changed ? 'verified' : 'no_op';
}

async function observed(db: Database, client: Sql, graph: Objects, automation: Automation,
  workflowId:string, publication:Publication, limit:number, runId?:string, active=false) {
  const model = graph.model, access = graph.access;
  const { rows } = await db.query(`
    SELECT r.id, r.object_ref, r.actor_owner, r.process_trigger, r.state, r.attempts,
      r.created_at,r.updated_at,r.results,o.accepted,o.reviewer,o.review_evidence_digest,o.adjudicated_at,o.adjudicated_at>=r.updated_at AS reviewed_after_run
    FROM ${db.schema}.workflow_runs r
    LEFT JOIN ${db.schema}.workflow_outcomes o ON o.run_id=r.id AND o.owner=r.owner AND o.ontology=r.ontology
    WHERE r.owner=$1 AND r.ontology=$2 AND r.workflow_id=$3 AND r.release=$4
      AND r.publication_generation=$5 AND r.workflow_revision=$6 AND r.body=$7::jsonb
      AND r.object_ref->>'type'=$8 AND ($9::uuid IS NULL OR r.id=$9)
    ORDER BY r.created_at DESC,r.id DESC LIMIT $10 FOR SHARE OF r`,
  [access.principal.owner,model.document.id,workflowId,model.release,publication.generation,publication.revision,
    publication.body,publication.target,runId,limit],client);
  const body = automation.workflowInputSchema.parse(publication.body);
  const expanded=executionSteps(body.steps);
  const runs = [];
  for (const r of rows) {
    try {
      const object:ObjectRef = objectRefSchema.parse(r.object_ref);
      const actual = await graph.read(object);
      if (!await automation.canInspectTrigger(graph, object, r.process_trigger)) continue;
      const guarded = body.steps.find(s => s.skipIfUnrelated);
      if (guarded && !await canInspectRelated(graph, object, guarded)) continue;
      const conditions = body.steps.flatMap(s => s.skipIfUnrelated ? [s.skipIfUnrelated.property] : s.when ? [s.when.property] : []);
      let visible = true;
      for (const key of conditions)
        if (!Object.hasOwn(actual.properties,key) || !await graph.propertyVisible(object,key)) visible=false;
      if (!visible) continue;
      const steps = await db.query<StepReceipt>(`SELECT s.position,s.requirements,s.read_markings,s.completed_at,
          s.action,s.input,s.result,a.digest AS fingerprint,
          (a.result=s.result AND c.result=s.result AND c.undone_by IS NULL
            AND a.applied_at<=s.completed_at AND s.completed_at<=run.updated_at) AS committed,
          (c.objects='[]'::jsonb AND c.links='[]'::jsonb) AS empty_journal,
          edit->'before'->'properties' AS before_values,edit->'after'->'properties' AS after_values
        FROM ${db.schema}.workflow_steps s
        JOIN ${db.schema}.workflow_runs run ON run.id=s.run_id AND run.owner=$2 AND run.release=$3
        LEFT JOIN ${db.schema}.actions a ON a.owner=$2 AND a.release=$3 AND a.action=s.action
          AND a.request_id=s.request_id AND a.executor_kind='workflow' AND a.executor_id=s.run_id::text
          AND s.request_id='workflow:'||s.run_id::text||':'||s.position::text
        LEFT JOIN ${db.schema}.action_changes c ON c.owner=a.owner AND c.request_id=a.request_id
          AND c.release=a.release AND c.action=a.action
        LEFT JOIN LATERAL jsonb_array_elements(c.objects) edit ON edit->'ref'=s.result
        WHERE s.run_id=$1 ORDER BY s.position`,[r.id,access.principal.owner,model.release],client);
      for (const s of steps.rows) {
        // Only the internal adjudication projection may re-evaluate org inputs under the
        // reviewer's own policies. Never expose the executor's frozen step details this way.
        const requirements=runId && isSharedScopeOwner(access.principal.owner)
          ? access.rebindCollaborativeRequirements(s.requirements) : s.requirements;
        if (!Array.isArray(s.read_markings) || !s.read_markings.every((k: string) => access.securityMarkings.includes(k))
          || !await access.canReturn(requirements,client)) visible=false;
      }
      let executionEvidence,reviewDigest:string|undefined;
      if (active && visible) {
        let effect='unproven',consumption='unproven';
        try {
          if (r.state==='completed' && r.attempts>0 && !body.proposal)
            effect=await resultEffect(graph,expanded,steps.rows,r.results);
          // Compute only from evidence visible in this transaction. A later, more privileged
          // reader must not upgrade a legacy verdict or a review of a different mutation.
          if (effect==='verified' && r.actor_owner && (runId || r.reviewer)) {
            reviewDigest=digest({
              version:1,owner:access.principal.owner,ontology:model.document.id,release:model.release,
              workflowId,generation:publication.generation,revision:publication.revision,body:publication.bodyDigest,
              runId:r.id,object,executor:r.actor_owner,reviewer:runId ? access.actorOwner : r.reviewer,
              receipts:steps.rows.map(s=>({...s,completed_at:s.completed_at?.toISOString()})),
            });
          }
          if (!runId && reviewDigest && r.review_evidence_digest===reviewDigest
            && r.accepted===true && r.reviewed_after_run) {
            requireIndependentReviewer(r.reviewer,r.actor_owner,publication.actor,
              publication.kind==='publish' ? readProvenance(publication) : null);
            consumption='independent_review';
          }
        } catch (e) {
          if (!(e instanceof PermissionDenied || e instanceof NotFound)) throw e;
        }
        executionEvidence={effect,consumption};
      }
      // Different reviewers cannot inherit the executor's frozen security context. Keep the visible run and suppress all step details.
      runs.push({ ...(runId && {reviewDigest}), ...(executionEvidence && {executionEvidence}), runId:r.id as string, object, revision:actual.revision, workflowRevision:publication.revision,
        publicationGeneration:publication.generation, state:r.state as string, attempts:r.attempts as number,
        actor:(r.actor_owner ?? access.principal.owner) as string,
        ...(guarded && visible && { skippedSteps:r.state === 'completed' && !steps.rows.length ? [guarded.name] : [] }),
        stepsRedacted:!visible, steps:visible ? steps.rows.map(s => ({ position:s.position, state:s.completed_at ? 'completed' : 'started' })) : [],
        accepted:r.accepted as boolean|null, reviewer:r.reviewer as string|null,
        adjudicatedAt:r.adjudicated_at?.toISOString() ?? null, latencyMs:r.updated_at.getTime()-r.created_at.getTime(),
        admittedAt:r.created_at.toISOString(), observedAt:r.updated_at.toISOString() });
    } catch (e) {
      if (!(e instanceof PermissionDenied || e instanceof NotFound)) throw e;
    }
  }
  return runs;
}

export async function workflowEvidence(db:Database, client:Sql, access:Access, model:PublishedOntology,
  automation:Automation, raw:unknown, adjudicate=false) {
  const target = adjudicate ? adjudicatePublishedRunSchema.parse(raw) : undefined;
  const input = inspectWorkflowEvidenceSchema.parse(target ? { workflowId:target.workflowId } : raw);
  const owner=access.principal.owner, ontology=model.document.id;
  requireScope(access.principal,'ontology:read');
  requireScope(access.principal,'tasks:read');
  if (target) requireScope(access.principal,'ontology:write');
  await db.setOwner(client,access.actorOwner);
  const authorize = async () => {
    await access.refresh(client);
    access.require(ontology,'manage_definition',ontology,true);
    access.requireWriteScope(owner);
  };
  await authorize();
  const graph = new Objects(db,model,access,client);
  const { rows } = await db.query<Head>(`
    SELECT id AS "workflowId",published_body->>'name' AS name,published_revision AS "baseRevision",
      publication_generation::text AS "expectedGeneration",published_target AS "targetType",published_body AS body
    FROM ${db.schema}.workflows
    WHERE owner=$1 AND ontology=$2 AND published_release=$3 AND published_revision IS NOT NULL
      AND published_target IS NOT NULL AND published_body->>'kind' IS NULL
      AND ($4::uuid IS NULL OR id=$4) AND ($5::uuid IS NULL OR id>$5) ORDER BY id LIMIT $6 FOR SHARE`,
  [owner,ontology,model.release,input.workflowId,input.cursor,input.limit+1],client);
  if (input.workflowId && !rows.length) throw new NotFound('Published workflow unavailable');
  const workflows = [];
  for (const head of rows.slice(0,input.limit)) {
    const { workflowId,expectedGeneration:generation,baseRevision }=head;
    access.readMetadata(model,head.targetType);
    const bodyDigest=digest(head.body);
    const { current,previous,origin } = await publicationHistory(db,client,owner,model,workflowId,generation);
    const verified = generation!=='0' && current && current.revision === baseRevision && current.target === head.targetType
      && current.bodyDigest === bodyDigest;
    const runs = verified ? await observed(db,client,graph,automation,workflowId,current,input.runLimit,target?.runId,true) : [];
    if (target) {
      if (!verified || target.expectedGeneration !== generation || target.baseRevision !== baseRevision)
        throw new Conflict('Stale or unverified workflow publication');
      const run=runs[0];
      if (!run || run.state!=='completed' || !run.attempts) throw new NotFound('Completed run unavailable');
      requireIndependentReviewer(access.actorOwner,run.actor,current.actor,origin);
      if (target.accepted && run.stepsRedacted) throw new PermissionDenied('Review requires visible workflow steps');
      await authorize();
      const result=await db.query(`INSERT INTO ${db.schema}.workflow_outcomes(owner,ontology,run_id,accepted,reviewer,review_evidence_digest)
        VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING`,
      [owner,ontology,target.runId,target.accepted,access.actorOwner,target.accepted ? run.reviewDigest ?? null : null],client);
      if (!result.rowCount) throw new Conflict('Run already adjudicated');
      return { ...target, reviewer:access.actorOwner };
    }
    const previousRuns = verified && previous ? await observed(db,client,graph,automation,workflowId,previous,input.runLimit) : [];
    const { rows:[counts] } = await db.query(`
      SELECT count(*)::int AS missing FROM ${db.schema}.workflow_runs r
      WHERE r.owner=$1 AND r.ontology=$2 AND r.workflow_id=$3 AND NOT EXISTS (
        SELECT 1 FROM ${db.schema}.workflow_publications p JOIN ${db.schema}.workflow_revisions v
          USING(workflow_id,owner,ontology,revision)
        WHERE p.owner=r.owner AND p.ontology=r.ontology AND p.workflow_id=r.workflow_id
          AND p.generation=r.publication_generation AND p.revision=r.workflow_revision AND p.release=r.release
          AND p.target_type=r.object_ref->>'type' AND p.kind IN ('publish','rollback')
          AND v.body_digest=p.body_digest AND v.body=r.body)`,[owner,ontology,workflowId],client);
    const unattributed=counts!.missing;
    workflows.push({ ...head,bodyDigest,runs,previousRuns,
      attribution:{ status:verified?'verified':'unverified', unattributed,
        reason:!verified?'missing_or_mismatched_publication':unattributed?'unmatched_run_pins':null },
      promotion:verified && origin ? { ...origin,candidateRevision:baseRevision,generation,adoptedAt:current.recordedAt.toISOString() } : null,
      baselineGeneration:verified && previous ? previous.generation : null });
  }
  await authorize();
  return { owner,ontology,release:model.release,workflows,
    ...(rows.length>input.limit ? { nextCursor:rows[input.limit-1]!.workflowId } : {}) };
}
