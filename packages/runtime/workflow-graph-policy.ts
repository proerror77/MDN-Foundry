import { z } from 'zod';
import { Conflict, PermissionDenied, digest } from '../core/identity.js';
import { foundryEnv } from '../core/env-compat.js';
import type { PublishedOntology } from './published-ontology.js';
import type { GraphReceipt } from './workflow-graph-trial.js';
import type { configuredWorkflowSchema } from './automation.js';

const id = z.uuid().transform(v => v.toLowerCase());
const sha = z.string().regex(/^[a-f0-9]{64}$/);
export const publicationPin = z.strictObject({
  workflowId: id, baseRevision: z.number().int().positive().max(2147483647),
  expectedGeneration: z.string().regex(/^[1-9][0-9]{0,18}$/).refine(v => BigInt(v) <= 9223372036854775807n),
});
export const promoteWorkflowGraphSchema = publicationPin.extend({
  receiptId: id, variant: z.string().min(1).max(100), requestId: id, automatic: z.boolean().default(false),
});
export type PromotionInput = z.output<typeof promoteWorkflowGraphSchema>;
type Workflow = z.output<typeof configuredWorkflowSchema>;
export function verifyImprovement(receipt:GraphReceipt, name:string) {
  // Match the controller's UTF-8 byte ordering, independently of the locale of either host.
  const names = receipt.variants.map(v=>v.name).sort((a,b)=>Buffer.compare(Buffer.from(a),Buffer.from(b)));
  const cases = receipt.cases;
  if (!cases.some(c=>c.split==='train') || !cases.some(c=>c.split==='holdout')
    || new Set(cases.map(c=>c.name)).size!==cases.length || new Set(cases.map(c=>digest(c.object))).size!==cases.length
    || new Set(['baseline',...names]).size!==names.length+1 || receipt.cells.length!==cases.length*(names.length+1))
    throw new Conflict('Independent cases and a complete graph trial are required');
  function score(variant:string, split:'train'|'holdout') {
    let fixed=0, saved=0, safe=true;
    for (const sample of cases.filter(c=>c.split===split)) {
      function cell(arm:string) {
        const matches=receipt.cells.filter(r=>r.variant===arm && r.caseName===sample.name);
        const row=matches[0];
        if (!row || matches.length!==1 || row.split!==split || !Number.isSafeInteger(row.actionCount)
          || row.actionCount<0 || row.actionCount>1000 || !Number.isFinite(row.latencyMs) || row.latencyMs<0
          || row.passed!==(row.status==='ok' && row.failedAssertions.length===0)
          || (row.passed && !sha.safeParse(row.resultDigest).success))
          throw new Conflict('Invalid paired graph evidence');
        return row;
      }
      const before=cell('baseline'), after=cell(variant);
      if (before.status!=='ok') throw new Conflict('Baseline failed to execute');
      if (!after.passed || (before.passed && after.actionCount>before.actionCount)) safe=false;
      if (!before.passed && after.passed) fixed++;
      saved+=before.actionCount-after.actionCount;
    }
    return { variant,fixed,saved,eligible:safe && (fixed>0 || saved>0) };
  }
  // The holdout may veto the winner, never pick a different one.
  const best=names.map(v=>score(v,'train')).filter(s=>s.eligible)
    .sort((a,b)=>b.fixed-a.fixed || b.saved-a.saved)[0];
  if (!best || best.variant!==name || !score(name,'holdout').eligible)
    throw new Conflict('No independently verified improvement for the selected graph');
}

const policySchema = publicationPin.extend({
  owner:z.string().min(1), ontology:z.string().min(1), release:sha, candidateBodyDigest:sha,
  actor:z.string().min(1), approvedBy:z.string().min(1), expiresAt:z.iso.datetime(),
  allowedActions:z.array(z.string().min(1)).min(1).max(20), autoRollback:z.boolean(),
});
const policyListSchema = z.union([policySchema, z.array(policySchema).min(1).max(100)]);
type Scope = Pick<PromotionInput,'workflowId'|'baseRevision'|'expectedGeneration'> & {
  owner:string; actor:string; candidateBodyDigest:string;
};

// Host-only policy. A client cannot mark a request approved or choose its approver.
export function checkPolicy(model:PublishedOntology, scope:Scope, base:Workflow, candidate:Workflow) {
  const raw = foundryEnv('WORKFLOW_GRAPH_POLICY');
  if (!raw) throw new PermissionDenied('No automatic workflow policy');
  let parsed: z.output<typeof policyListSchema>;
  try {
    parsed = policyListSchema.parse(JSON.parse(raw));
  } catch {
    // Reject recovery within its savepoint so the observation and alerts still commit.
    throw new PermissionDenied('Invalid automatic workflow policy');
  }
  const policies = Array.isArray(parsed) ? parsed : [parsed];
  const now = Date.now();
  const matching = policies.filter(policy =>
    policy.approvedBy !== scope.actor
    && policy.release === model.release
    && policy.ontology === model.document.id
    && Date.parse(policy.expiresAt) > now
    && policy.actor === scope.actor
    && policy.owner === scope.owner
    && policy.workflowId === scope.workflowId
    && policy.baseRevision === scope.baseRevision
    && policy.expectedGeneration === scope.expectedGeneration
    && policy.candidateBodyDigest === scope.candidateBodyDigest,
  );
  if (!matching.length) throw new PermissionDenied('Workflow policy is stale or out of scope');
  // Automatic policy can only prune or guard already permitted local steps.
  if (base.proposal || candidate.proposal) throw new PermissionDenied('Cognitive graph needs independent review');
  const allSteps = [...base.steps, ...candidate.steps];
  for (const step of allSteps) {
    if (step.skipIfUnrelated) throw new PermissionDenied('Related graph needs independent review');
    const action = model.action(step.action);
    if (action.function || action.effects?.length || action.reservation
      || action.submissionCriteria.length || !action.rules?.every(rule => rule.op === 'createObject' || rule.op === 'editObject'))
      throw new PermissionDenied('Action outside automatic workflow policy');
  }
  let index = -1;
  for (const item of candidate.steps) {
    index = base.steps.findIndex((old, i) => i > index && old.name === item.name && item.action === old.action
      && digest(old.input) === digest(item.input) && (!old.when || digest(old.when) === digest(item.when ?? null))
      && (item.repeat ?? 1) <= (old.repeat ?? 1));
    if (index === -1) throw new PermissionDenied('Automatic graph expands authority');
  }
  const allowed = matching.filter(policy => allSteps.every(step => policy.allowedActions.includes(step.action)));
  if (!allowed.length) throw new PermissionDenied('Action outside automatic workflow policy');
  return allowed.find(policy => policy.autoRollback) ?? allowed[0]!;
}

const provenanceSchema = promoteWorkflowGraphSchema.extend({
  format:z.literal('graph-promotion-v1'), receiptDigest:sha, proposer:z.string(), publisher:z.string(),
  approvedBy:z.string(), policyDigest:sha.nullable(), autoRollback:z.boolean(),
});
export type GraphProvenance = z.output<typeof provenanceSchema>;
export function readProvenance(row: { source_ref:string|null; request_digest:string|null; request_id:string|null; actor:string }) {
  if (!row.source_ref || !row.request_id || !row.request_digest) return null;
  const source = provenanceSchema.parse(JSON.parse(row.source_ref));
  if (source.requestId !== row.request_id || source.publisher !== row.actor || digest(source) !== row.request_digest)
    throw new Conflict('Publication receipt mismatch');
  return source;
}
