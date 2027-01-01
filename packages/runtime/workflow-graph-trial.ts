import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { foundryEnv } from '../core/env-compat.js';
import { jcsDigest } from '../core/canonical-json.js';
import { Conflict, digest, InvalidInput, NotFound, requireScope } from '../core/identity.js';
import { ontologyName, objectRefSchema, type ObjectRef } from '../ontology/schema.js';
import { PermissionDenied, type Access } from './access.js';
import type { Actions } from './actions.js';
import { authorizeCondition, bindWorkflowInput, configuredWorkflowSchema, executionSteps,
  matchesCondition, workflowActionStepSchema } from './automation.js';
import type { Database, Sql } from './database.js';
import { withoutExternalDispatch } from './external-operations.js';
import type { Functions } from './functions.js';
import type { Metadata } from './metadata.js';
import type { PublishedOntology } from './published-ontology.js';
import { Objects } from './objects.js';
import { lockEdits } from './scenario-store.js';
import { Scenarios } from './scenarios.js';
import { counterexample, matchesRole, relatedAssertionSchema, relatedState, relatedTrialContract } from './workflow-related.js';
import { lockWorkflowHead, readWorkflowRevision } from './workflow-records.js';
import { describeStructure, structuralDraft } from './workflow-structure.js';

const id = z.uuid().transform(value => value.toLowerCase());
const label = z.string().trim().min(1).max(80);
const revision = z.number().int().positive().max(2147483647);
const branch = z.strictObject({
  branchId: id, branchRevision: revision, candidateDigest: z.string().regex(/^[0-9a-f]{64}$/),
});
export const graphReceiptSchema = z.strictObject({ receiptId: id });
export const trialWorkflowGraphSchema = z.strictObject({
  workflowId: id, baseRevision: revision,
  expectedGeneration: z.string().regex(/^(0|[1-9][0-9]{0,18})$/),
  branch: branch.optional(),
  variants: z.array(z.strictObject({
    name: label, steps: z.array(workflowActionStepSchema).min(1).max(20),
  })).min(1).max(5),
  cases: z.array(z.strictObject({
    name: label, object: objectRefSchema, revision, split: z.enum(['train', 'holdout']),
    relatedAssertion: relatedAssertionSchema.optional(),
    assertions: z.array(z.strictObject({
      property: ontologyName, equals: z.union([z.string().max(2000), z.number().finite(), z.boolean(), z.null()]),
    })).min(1).max(12),
  })).min(2).max(20),
}).refine(({ variants, cases }) =>
  new Set(['baseline', ...variants.map(v => v.name)]).size === variants.length + 1
  && new Set(variants.map(v => digest(v.steps))).size === variants.length
  && new Set(cases.map(c => c.name)).size === cases.length
  && new Set(cases.map(c => digest(c.object))).size === cases.length
  && new Set(cases.map(c => c.split)).size === 2
  && cases.every(c => new Set(c.assertions.map(a => a.property)).size === c.assertions.length),
'Require distinct variants, case names and objects, unique checks and a separate holdout');

type Input = z.output<typeof trialWorkflowGraphSchema>;
type Sample = Input['cases'][number];
type Workflow = z.output<typeof configuredWorkflowSchema>;
type Cell = {
  caseName: string; split: Sample['split']; variant: string;
  passed: boolean; actionCount: number; latencyMs: number;
  failedAssertions: number[]; skippedSteps: string[];
  status: 'ok' | 'failed'; resultDigest: string | null;
  relatedBeforeDigest?: string; relatedAfterDigest?: string; relatedCounterexample?: boolean;
};
export type GraphReceipt = {
  receiptId: string; receiptDigest: string; createdAt: string; actorOwner: string; owner: string;
  workflowId: string; baseRevision: number; publicationGeneration: string;
  ontology: string; release: string; baseBodyDigest: string; targetType: string;
  variants: (Input['variants'][number] & { candidateBodyDigest: string })[];
  branch?: Input['branch']; cases: Sample[]; cells: Cell[]; relatedContractDigest?: string;
};

function authorize(access: Access, ontology: string) {
  requireScope(access.principal, 'ontology:read');
  access.requireReadScope(access.principal.owner);
  access.require(ontology, 'view_definition', ontology);
  access.require(ontology, 'edit_definition', ontology);
}

/** Internal authority for scoped promotion. The caller must additionally check approval and the locked publication. */
export async function readGraphReceipt(db: Database, client: Sql, owner: string, ontology: string, receiptId: string) {
  const [row] = (await db.query<{receipt: GraphReceipt; receipt_digest: string}>(
    `SELECT receipt,receipt_digest FROM ${db.schema}.workflow_graph_receipts WHERE owner=$1 AND ontology=$2 AND id=$3`,
    [owner, ontology, receiptId], client)).rows;
  if (!row) throw new NotFound('Graph trial receipt is unavailable');
  const { receiptDigest, ...signed } = row.receipt;
  if (signed.owner !== owner || signed.ontology !== ontology || signed.receiptId !== receiptId ||
      receiptDigest !== row.receipt_digest || receiptDigest !== jcsDigest(signed))
    throw new Conflict('Graph receipt integrity mismatch');
  return row.receipt;
}

async function experimentModel(db: Database, metadata: Metadata, client: Sql, access: Access,
  live: PublishedOntology, pin?: Input['branch']) {
  if (!pin) return live;
  const [row] = (await db.query<{body: unknown}>(`SELECT body FROM ${db.schema}.ontology_branches
    WHERE id=$1 AND revision=$2 AND candidate=$3 AND author=$4 AND ontology=$5 AND base_release=$6
    AND state='submitted' AND evolve_binding IS NOT NULL AND evolve_actor=$7 FOR SHARE`,
  [pin.branchId, pin.branchRevision, pin.candidateDigest, access.principal.owner,
    live.document.id, live.release, access.actorOwner], client)).rows;
  if (!row) throw new Conflict('Evolve branch changed or unavailable');
  const candidate = await metadata.get(pin.candidateDigest, client);
  if (candidate.document.id !== live.document.id || digest(candidate.document) !== digest(row.body))
    throw new Conflict('Prepared Ontology does not match the branch');
  return candidate.scoped(undefined, { base: live.release, client });
}

function checkGraph(access: Access, model: PublishedOntology, target: string, base: Workflow, body: Workflow) {
  if (body.proposal) throw new Conflict('A cognitive proposal cannot be silently omitted from a graph trial');
  access.readMetadata(model, target);
  for (const item of body.steps) {
    access.action(model, item.action);
    authorizeCondition(access, model, target, item);
  }
  describeStructure(model, target, base, body);
}

async function sampleState(graph: Objects, sample: Sample, contract?: ReturnType<typeof relatedTrialContract>) {
  const input = await graph.read(sample.object);
  if (contract) await matchesRole(graph, input, contract);
  if (input.revision !== sample.revision) throw new Conflict('Trial object revision changed');
  for (const { property } of sample.assertions) {
    const field = graph.model.object(sample.object.type).properties[property];
    if (!field || field.derived) throw new InvalidInput('Assertions require stored properties');
    if (!await graph.propertyVisible(sample.object, property))
      throw new PermissionDenied('Assertion property unavailable');
  }
  return digest(input.properties);
}

/** The publishing actor may differ from the trial author. Recheck the receiving actor's own grants. */
export async function assertGraphReceiptAccess(db: Database, client: Sql, live: PublishedOntology,
  access: Access, trial: GraphReceipt) {
  if (trial.branch) throw new Conflict('Branch experiments do not authorize live Workflow publication');
  await validateReceiptAccess(db, client, live, access, trial, live);
}

async function validateReceiptAccess(db: Database, client: Sql, live: PublishedOntology, access: Access,
  trial: GraphReceipt, model: PublishedOntology) {
  const owner = access.principal.owner, ontology = live.document.id;
  if (trial.owner !== owner || trial.ontology !== ontology || trial.release !== live.release)
    throw new NotFound('Graph trial receipt is unavailable');
  authorize(access, ontology);
  const identity = { owner, ontology, id: trial.workflowId };
  const revision = await readWorkflowRevision(db, identity, trial.baseRevision, client);
  if (revision?.body_digest !== trial.baseBodyDigest || digest(revision.body) !== trial.baseBodyDigest)
    throw new Conflict('Graph baseline no longer matches history');
  const base = configuredWorkflowSchema.parse(revision.body);
  checkGraph(access, live, trial.targetType, base, base);
  for (const variant of trial.variants)
    checkGraph(access, model, trial.targetType, base, configuredWorkflowSchema.parse(structuralDraft(base, variant)));
  const contract = relatedTrialContract(ontology, trial.targetType, base, trial.variants, trial.cases, !!trial.branch);
  if ((contract && digest(contract)) !== trial.relatedContractDigest)
    throw new Conflict('Related workflow contract changed');
  if (contract) await lockEdits(db, live, owner, client);
  for (const projection of new Set([live, model])) {
    const graph = new Objects(db, projection, access, client);
    for (const sample of trial.cases) {
      const target = await sampleState(graph, sample, contract);
      if (contract) {
        const { before } = await relatedState(graph, sample.object, contract);
        if (trial.cells.some(cell => cell.caseName === sample.name && cell.relatedBeforeDigest !== digest([target, before])))
          throw new Conflict('Related workflow input changed');
      }
    }
  }
  await access.refresh(client);
  authorize(access, ontology);
}

export async function getWorkflowGraphReceipt(db: Database, metadata: Metadata, access: Access,
  live: PublishedOntology, raw: unknown): Promise<GraphReceipt> {
  const { receiptId } = graphReceiptSchema.parse(raw);
  const owner = access.principal.owner, ontology = live.document.id;
  authorize(access, ontology);
  return db.withOwner(access.actorOwner, () => db.transaction(async client => {
    const trial = await readGraphReceipt(db, client, owner, ontology, receiptId);
    if (trial.actorOwner !== access.actorOwner || trial.release !== live.release)
      throw new NotFound('Graph trial receipt is unavailable');
    const model = await experimentModel(db, metadata, client, access, live, trial.branch);
    await validateReceiptAccess(db, client, live, access, trial, model);
    return trial;
  }));
}

/** Shared by the all-Action and mixed Action/cognitive trial paths. */
export async function runTrialActions(graph: Objects, actions: Actions, steps: Workflow['steps'],
  ref: ObjectRef, evaluatedAt: number, signal: AbortSignal) {
  if (!graph.model.scenario) throw new Conflict('Trial Actions require a Scenario');
  const results = new Map<string, ObjectRef>();
  const skippedSteps: string[] = [];
  let actionCount = 0;
  for (const step of executionSteps(steps)) {
    signal.throwIfAborted();
    const object = await graph.read(ref);
    if (!await matchesCondition(graph, step, object)) {
      skippedSteps.push(step.name);
      continue;
    }
    const bound = bindWorkflowInput(step, object, results);
    actionCount++;
    try {
      const result = await actions.apply(graph.access, graph.model, step.action, bound, randomUUID(), undefined, undefined,
        signal, undefined, { client: graph.client, evaluatedAt, publicationEvidence: true });
      results.set(step.name, result);
    } catch (error) {
      if (!(error instanceof Conflict || error instanceof InvalidInput || error instanceof NotFound)) throw error;
      return { failed: true, actionCount, skippedSteps };
    }
  }
  return { failed: false, actionCount, skippedSteps };
}

export function checkTrialAction(model: PublishedOntology, functions: Functions, name: string) {
  const action = model.action(name);
  if (action.effects?.length || action.rules?.some(rule => rule.op === 'applyScenario' || rule.op === 'reviewScenario'))
    throw new Conflict('Trial Actions cannot dispatch, review or merge');
  if (action.function) functions.requireScenarioEvaluation(model, action.function);
  for (const check of action.submissionCriteria) {
    if (check.executionContext) throw new Conflict('Submission criteria must match live execution');
    functions.requireScenarioEvaluation(model, check.function);
  }
}

async function runCell(db: Database, client: Sql, access: Access, actions: Actions, model: PublishedOntology,
  sample: Sample, variant: string, body: Workflow, evaluatedAt: number, signal: AbortSignal,
  contract: ReturnType<typeof relatedTrialContract>): Promise<Cell> {
  const start = performance.now(), skippedSteps: string[] = [], failedAssertions: number[] = [];
  const summary = { caseName: sample.name, split: sample.split, variant, failedAssertions, skippedSteps };
  let actionCount = 0;
  await db.query('SAVEPOINT graph_cell', [], client);
  try {
    const scenarios = new Scenarios(db);
    const trial = await scenarios.create(access, model, {
      requestId: randomUUID(), name: variant, kind: 'temporary',
      sessionId: (await scenarios.openSession(access, 60, client)).id,
    }, undefined, { client });
    const view = await scenarios.view(access, model, trial.id, client);
    const graph = new Objects(db, view, access, client);
    const related = contract && await relatedState(graph, sample.object, contract);
    const initial = contract && await graph.read(sample.object);
    const relatedBeforeDigest = initial && related && digest([digest(initial.properties), related.before]);
    const execution = await runTrialActions(graph, actions, body.steps, sample.object, evaluatedAt, signal);
    actionCount = execution.actionCount;
    skippedSteps.push(...execution.skippedSteps);
    if (execution.failed)
      return { ...summary, status: 'failed', passed: false, actionCount,
        ...(relatedBeforeDigest && { relatedBeforeDigest }),
        latencyMs: Math.ceil(performance.now() - start), resultDigest: null };
    const output = await graph.read(sample.object);
    for (const [index, assertion] of sample.assertions.entries()) {
      if (!await graph.propertyVisible(sample.object, assertion.property))
        throw new PermissionDenied('Assertion property unavailable');
      if (!Object.hasOwn(output.properties, assertion.property) || output.properties[assertion.property] !== assertion.equals)
        failedAssertions.push(index);
    }
    const evidence: Partial<Cell> = {};
    if (contract && related && initial) {
      const result = await relatedState(graph, sample.object, contract);
      if (result.value !== sample.relatedAssertion!.expected) failedAssertions.push(sample.assertions.length);
      evidence.relatedBeforeDigest = relatedBeforeDigest;
      evidence.relatedAfterDigest = result.after;
      evidence.relatedCounterexample = await counterexample(graph, initial, contract, related.value, result.value);
    }
    return { ...summary, ...evidence, status: 'ok', actionCount, passed: !failedAssertions.length,
      latencyMs: Math.ceil(performance.now() - start), resultDigest: digest(output.properties) };
  } finally {
    await db.query('ROLLBACK TO SAVEPOINT graph_cell', [], client);
    await db.query('RELEASE SAVEPOINT graph_cell', [], client);
  }
}

export async function trialWorkflowGraph(db: Database, metadata: Metadata, actions: Actions, functions: Functions,
  access: Access, live: PublishedOntology, raw: unknown): Promise<GraphReceipt> {
  const input = trialWorkflowGraphSchema.parse(raw);
  const { workflowId, baseRevision, expectedGeneration, cases, branch } = input;
  const owner = access.principal.owner, ontology = live.document.id;
  const permit = () => {
    authorize(access, ontology);
    requireScope(access.principal, 'ontology:write');
    if (foundryEnv('REQUIRE_WORKFLOW_TRIAL_SCOPE') === 'true') requireScope(access.principal, 'workflow:trial');
    access.requireWriteScope(owner);
  };
  permit();
  const signal = AbortSignal.timeout(15_000);
  return db.withOwner(access.actorOwner, () => db.transaction(async client => {
    const active = await metadata.active(ontology, client, true);
    const identity = { id: workflowId, ontology, owner };
    const head = await lockWorkflowHead(db, client, identity, owner);
    if (active.release !== live.release || !head?.published_target || head.published_release !== live.release ||
        head.published_revision !== baseRevision || head.publication_generation !== expectedGeneration)
      throw new Conflict('Stale workflow publication');
    const snapshot = await readWorkflowRevision(db, identity, baseRevision, client);
    if (!snapshot || snapshot.body_digest !== digest(snapshot.body) || snapshot.body_digest !== digest(head.published_body))
      throw new Conflict('Publication does not match history');
    const base = configuredWorkflowSchema.parse(snapshot.body), targetType = head.published_target;
    const model = await experimentModel(db, metadata, client, access, live, branch);
    await lockEdits(db, live, owner, client);
    if (branch) await lockEdits(db, model, owner, client);
    await access.refresh(client);
    permit();
    const variants = input.variants.map(v => {
      const candidate = configuredWorkflowSchema.parse(structuralDraft(base, v));
      return { name: v.name, body: candidate, model };
    });
    const contract = relatedTrialContract(ontology, targetType, base, input.variants, cases, !!branch);
    const arms = [{ name: 'baseline', body: base, model: live }, ...variants];
    if (arms.reduce((count, arm) => count + executionSteps(arm.body.steps).length, 0) * cases.length > 240)
      throw new InvalidInput('Graph trial exceeds 240 Action attempts');
    for (const arm of arms) {
      checkGraph(access, arm.model, targetType, base, arm.body);
      for (const item of arm.body.steps) checkTrialAction(arm.model, functions, item.action);
    }
    const source = new Objects(db, live, access, client), candidate = new Objects(db, model, access, client);
    for (const sample of cases) {
      if (sample.object.type !== targetType) throw new Conflict('Unexpected Workflow target');
      const state = await sampleState(source, sample, contract);
      if (branch && state !== await sampleState(candidate, sample))
        throw new Conflict('Candidate and active trial inputs differ');
    }
    const cells: Cell[] = [], evaluatedAt = Date.now();
    for (const sample of cases) for (const arm of arms) {
      signal.throwIfAborted();
      cells.push(await withoutExternalDispatch(() =>
        runCell(db, client, access, actions, arm.model, sample, arm.name, arm.body, evaluatedAt, signal, contract)));
    }
    await access.refresh(client);
    permit();
    signal.throwIfAborted();
    const evidence = {
      receiptId: randomUUID(), createdAt: new Date().toISOString(), actorOwner: access.actorOwner, owner,
      workflowId, baseRevision, publicationGeneration: expectedGeneration, ontology, release: live.release,
      ...(contract && { relatedContractDigest: digest(contract) }),
      baseBodyDigest: snapshot.body_digest, targetType, ...(branch ? { branch } : {}), cases, cells,
      variants: variants.map(({ name, body }) => ({ name, steps: body.steps, candidateBodyDigest: digest(body) })),
    };
    const receipt = { ...evidence, receiptDigest: jcsDigest(evidence) };
    await db.query(`INSERT INTO ${db.schema}.workflow_graph_receipts(id,owner,ontology,receipt_digest,receipt)
      VALUES ($1,$2,$3,$4,$5)`, [receipt.receiptId, owner, ontology, receipt.receiptDigest, receipt], client);
    return receipt;
  }));
}
