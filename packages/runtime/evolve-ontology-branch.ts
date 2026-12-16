import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { jcsDigest } from '../core/canonical-json.js';
import { Conflict, digest, requireScope } from '../core/identity.js';
import { Ontology } from '../ontology/model.js';
import { ontologyName } from '../ontology/schema.js';
import { resource, type Access } from './access.js';
import type { CandidateBundles } from './candidate-bundles.js';
import type { Database } from './database.js';
import type { Governance } from './governance.js';
import type { Bindings, Metadata } from './metadata.js';
import { lockWorkflowHead, readWorkflowRevision } from './workflow-records.js';
import { getWorkflowGraphReceipt } from './workflow-graph-trial.js';
import type { WorkflowTrials } from './workflow-trials.js';

const sha = z.string().regex(/^[a-f0-9]{64}$/);
export const evolveBranchSchema = z.strictObject({
  workflowId: z.uuid(),
  baseRevision: z.number().int().positive().max(2_147_483_647),
  baseBodyDigest: sha,
  ontologyRelease: sha,
  runId: z.uuid(),
  // This subject only excludes a reviewer. All grants come from the authenticated principal.
  requestedBy: z.string().min(1).max(200).refine(s => s === s.trim()),
  trialKind: z.enum(['step', 'graph']).optional(),
  trialReceiptId: z.uuid(),
  trialReceiptDigest: sha,
  impactDigest: sha,
  change: z.strictObject({
    kind: z.literal('property'),
    object_type: ontologyName,
    name: ontologyName,
    rationale: z.string().min(1).max(2000).refine(s => Boolean(s.trim())),
    value_type: z.enum(['number', 'string', 'boolean']),
  }),
});

/** A bounded definition edit. Never accepts an arbitrary branch body or a release to activate. */
export async function prepareEvolveBranch(
  db: Database, metadata: Metadata, bindings: Bindings, governance: Governance, trials: WorkflowTrials, bundles: CandidateBundles,
  ontology: string, access: Access, input: z.output<typeof evolveBranchSchema>,
) {
  const { workflowId, runId, baseRevision, ontologyRelease, change, trialReceiptId, trialReceiptDigest } = input;
  const owner = access.principal.owner;
  requireScope(access.principal, 'ontology:read');
  requireScope(access.principal, 'ontology:write');
  const authorize = () => {
    access.requireReadScope(owner);
    access.requireWriteScope(owner);
    access.require(ontology, 'view_definition', ontology);
    access.require(ontology, 'edit_definition', ontology);
  };
  authorize();
  const model = await metadata.active(ontology);
  if (model.release !== ontologyRelease) throw new Conflict('Ontology release changed before staging');
  const graph = input.trialKind === 'graph';
  const trial = graph ? await getWorkflowGraphReceipt(db, metadata, access, model, { receiptId: trialReceiptId })
    : await trials.getReceipt(access, model, { receiptId: trialReceiptId });
  if (trial.receiptId !== trialReceiptId || trial.workflowId !== workflowId || trial.baseRevision !== baseRevision
    || trial.release !== ontologyRelease || trial.ontology !== ontology || trial.receiptDigest !== trialReceiptDigest)
    throw new Conflict('Expected a matching trial receipt');
  if ('publicationGeneration' in trial) {
    if (trial.branch || trial.baseBodyDigest !== input.baseBodyDigest || trial.cells.some(cell => cell.status !== 'ok'))
      throw new Conflict('Expected an unblocked active graph trial');
  } else if (trial.status !== 'completed' || trial.blockedCounts.total !== 0
    || jcsDigest({ version: trial.version, receiptId: trialReceiptId, ontology, release: ontologyRelease,
      workflowId, baseRevision, inputDigest: trial.inputDigest, resultDigest: trial.resultDigest }) !== trialReceiptDigest)
    throw new Conflict('Expected a completed trial receipt for this workflow publication');
  const body = structuredClone(model.document);
  const object = body.objectTypes.find(t => t.apiName === change.object_type);
  if (!object || change.name in model.object(change.object_type).properties || change.name in object.properties)
    throw new Conflict('Only new properties on a local object type can be proposed');
  access.readMetadata(model, object.apiName);
  object.properties[change.name] = {
    description: change.rationale, required: false, schema: { type: change.value_type },
  };
  const expected = new Ontology(body);
  const identity = { owner, ontology, id: workflowId };
  return db.withOwner(access.actorOwner, () => db.transaction(async client => {
    const current = await metadata.active(ontology, client, true);
    const head = await lockWorkflowHead(db, client, identity, owner);
    const snapshot = await readWorkflowRevision(db, identity, baseRevision, client);
    if (current.release !== ontologyRelease || !head || head.published_release !== ontologyRelease
        || ('publicationGeneration' in trial && head.publication_generation !== trial.publicationGeneration)
        || ('execution' in trial && trial.execution && head.publication_generation !== trial.execution.expectedGeneration)
        || head.published_revision !== baseRevision || head.published_target !== trial.targetType
        || digest(head.published_body) !== input.baseBodyDigest || snapshot?.body_digest !== input.baseBodyDigest
        || digest(snapshot.body) !== input.baseBodyDigest)
      throw new Conflict('Workflow publication changed before staging');
    const assignment = await db.query<{ project: string }>(
      `SELECT project FROM ${db.schema}.ontology_resource_projects WHERE ontology=$1 AND resource=$2 FOR SHARE`,
      [ontology, resource(ontology, 'object', change.object_type)], client);
    const project = assignment.rows[0]?.project ?? null;
    await governance.validateChanges(access, { ontology, project }, current.document, body, client);
    const impact = await bundles.analyzeImpact(access, current, {
      changedProperties: [{ objectType: change.object_type, property: change.name }],
    }, client);
    if (impact.impactDigest !== input.impactDigest) throw new Conflict('Ontology impact changed before staging');
    await access.refresh(client);
    authorize();
    const binding = digest({ input, ontology, project, owner, actor: access.actorOwner, generation: head.publication_generation });
    const lookup = async () => (await db.query<{
      id: string; revision: number; state: string; candidate: string; evolve_binding: string;
      body: unknown; base_release: string; project: string | null; evolve_actor: string; evolve_requester: string;
    }>(`SELECT id, revision, state, candidate, evolve_binding, body, base_release, project, evolve_actor, evolve_requester
      FROM ${db.schema}.ontology_branches WHERE author=$1 AND ontology=$2 AND evolve_run_id=$3 FOR UPDATE`,
    [owner, ontology, runId], client)).rows[0];
    // The publication lock serializes retries for this workflow. The unique key also
    // prevents the same run being reused across different workflows.
    let branch = await lookup();
    if (!branch) {
      const target = project ? resource(ontology, 'project', project) : undefined;
      const candidate = await metadata.prepare(body, bindings, access, undefined, target, { client });
      await db.query(`INSERT INTO ${db.schema}.ontology_branches
        (id,ontology,name,author,base_release,body,revision,state,candidate,evolve_run_id,evolve_binding,project,evolve_actor,evolve_requester)
        VALUES ($1,$2,$3,$4,$5,$6,2,'submitted',$7,$8,$9,$10,$11,$12)`,
      [randomUUID(), ontology, 'Evolve ' + runId, owner, ontologyRelease, body, candidate.release, runId, binding, project,
        access.actorOwner, input.requestedBy], client);
      branch = await lookup();
    }
    if (!branch || branch.evolve_binding !== binding || branch.base_release !== ontologyRelease
        || branch.project !== project || branch.evolve_actor !== access.actorOwner || branch.evolve_requester !== input.requestedBy
        || branch.revision !== 2 || branch.state !== 'submitted' || !branch.candidate
        || digest(branch.body) !== digest(body) || (await metadata.get(branch.candidate, client)).digest !== expected.digest)
      throw new Conflict('The Evolve branch or its input has changed');
    await access.refresh(client);
    authorize();
    return { ...input, ontology, branchId: branch.id, branchRevision: branch.revision,
      candidateDigest: branch.candidate, status: 'submitted', requiresIndependentApproval: true };
  }));
}
