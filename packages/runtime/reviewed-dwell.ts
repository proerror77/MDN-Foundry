import { Conflict, digest } from '../core/identity.js';
import { processLogTarget } from '../ontology/process-definition.js';
import type { Database, Sql } from './database.js';
import type { PublishedOntology } from './published-ontology.js';
import { processTriggerSchema } from './process-trigger.js';
import { checkWorkflowDependencies } from './workflow-compatibility.js';

interface Dependency {
  baseRelease: string;
  targetRelease: string;
  action: string;
  functionName: string;
  binding: string;
  objectType: string;
}

/** Trusted maintenance only. Never construct a verifier from a service request.
 * A Function binding alone does not prove that captured helpers are unchanged.
 * The verifier authenticates the reviewed implementation closure and release pair.
 */
export interface ReviewedDwellContinuity {
  installationId: string;
  baseRelease: string;
  targetRelease: string;
  /** Exact pending set. SHA-256 over PostgreSQL to_jsonb(workflow_runs)::text in UTC, UTF-8. */
  runs: readonly { id: string; sha256: string }[];
  verifyDependency(dependency: Dependency, client: Sql): Promise<boolean>;
}

const blocked = () => new Conflict('Reviewed dwell Workflow queue or dependencies changed; prepare a fresh review');

/** Called inside the guarded Solution publication transaction, after the normal
 * task and index drains. Waiting approvals still follow the in-place checks. */
export async function advanceReviewedDwellQueue(db: Database, client: Sql, live: PublishedOntology,
  next: PublishedOntology, review: ReviewedDwellContinuity) {
  if (review.baseRelease !== live.release || review.targetRelease !== next.release
    || live.projection !== next.projection || !review.runs.length || typeof review.verifyDependency !== 'function') throw blocked();
  const pins = new Map(review.runs.map(run => [run.id, run.sha256]));
  if (pins.size !== review.runs.length) throw blocked();
  const s = db.schema;
  const tables = ['workflow_runs', 'workflow_steps', 'object_rules'].map(name => s + '.' + name);
  // No claims, phantom admissions, new receipts or rule revisions during verification.
  await db.query(`LOCK TABLE ${tables.join(',')} IN SHARE ROW EXCLUSIVE MODE NOWAIT`, [], client).catch(error => {
    if (error?.code === '55P03') throw blocked();
    throw error;
  });
  if ((await db.query('SELECT 1 FROM unnest($1::text[]) t WHERE row_security_active(t::regclass)', [tables], client)).rowCount)
    throw blocked();
  await db.query("SET LOCAL TIME ZONE 'UTC'", [], client);
  const { rows } = await db.query<{
    id: string; sha256: string; untouched: boolean; target: string; trigger: unknown; body: unknown;
    request_id: string; digest: string;
  }>(`SELECT w.id, w.request_id, w.digest, w.body, w.object_ref->>'type' AS target, w.process_trigger AS trigger,
      encode(sha256(convert_to(to_jsonb(w)::text,'UTF8')),'hex') AS sha256,
      (w.state='pending' AND w.release=$2 AND w.attempts=0 AND w.step=0 AND w.results='[]'::jsonb
       -- Native retry clears attempts and error, but advances updated_at.
       AND w.updated_at=w.created_at
       AND w.token IS NULL AND w.lease_until IS NULL AND w.error IS NULL AND w.workflow_llm_digest IS NULL
       AND w.proposal_task IS NULL AND w.proposal_scenario IS NULL AND w.proposal_deadline IS NULL
       AND w.workflow_id IS NULL AND w.workflow_revision IS NULL AND w.publication_generation IS NULL
       AND NOT EXISTS (SELECT 1 FROM ${s}.workflow_steps WHERE run_id=w.id)
       AND EXISTS (SELECT 1 FROM ${s}.object_rules r WHERE r.owner=w.owner AND r.ontology=w.ontology
         AND r.id::text=w.process_trigger->>'ruleId' AND r.revision::text=w.process_trigger->>'revision'
         AND r.enabled AND r.body->'process'=w.process_trigger->'process'
         AND r.body->'effect'=(w.body->'steps'->0)-'name')) AS untouched
    FROM ${s}.workflow_runs w WHERE w.ontology=$1 AND w.state IN ('pending','working','waiting-proposal','failed')
    ORDER BY w.id FOR UPDATE NOWAIT`, [live.document.id, live.release], client);
  if (rows.length !== pins.size) throw blocked();
  const { workflowSchema } = await import('./automation.js');
  const dependencies = new Map<string, Dependency>();
  for (const row of rows) {
    if (!row.untouched || pins.get(row.id) !== row.sha256) throw blocked();
    const trigger = processTriggerSchema.safeParse(row.trigger);
    const workflow = workflowSchema.safeParse(row.body);
    if (!trigger.success || !trigger.data.process.dwellSeconds || trigger.data.relatedPath || trigger.data.maxFanOut
      || digest(trigger.data) !== row.digest || row.request_id !== 'process-rule:' + row.digest
      || !workflow.success || workflow.data.proposal || workflow.data.id || workflow.data.revision !== 0
      || workflow.data.steps.length !== 1) throw blocked();
    const step = workflow.data.steps[0]!;
    const source = processLogTarget(live, trigger.data.process.type);
    if (!source || source.objectType !== row.target || digest(source) !== digest(processLogTarget(next, source.type) ?? null)
      || digest(live.object(row.target)) !== digest(next.object(row.target))
      || digest(live.object(source.type)) !== digest(next.object(source.type))
      || digest(live.links.get(source.link)) !== digest(next.links.get(source.link))) throw blocked();
    const action = live.action(step.action);
    const parameters = Object.entries(action.objectParameters);
    if (step.when || step.skipIfUnrelated || step.repeat || !action.function || action.reservation || action.effects?.length || action.submissionCriteria.length
      || parameters.length !== 1 || parameters[0]![1] !== row.target
      || digest(step.input) !== digest({ [parameters[0]![0]]: { object: true } })
      || digest(action) !== digest(next.action(step.action))) throw blocked();
    // Restrict this proof to one local edit Function, without nested declared calls or Sources.
    const fn = live.functions.get(action.function);
    const binding = live.bindings.functions[action.function];
    if (!fn?.edits || fn.source || fn.dependencies || fn.implementation || fn.kind
      || digest(fn) !== digest(next.functions.get(action.function) ?? null)
      || !binding || binding !== next.bindings.functions[action.function]) throw blocked();
    checkWorkflowDependencies(live, next, {
      objectTypes: [source.type, row.target], linkTypes: [source.link], actions: [step.action],
    }, new Set());
    const dep = { baseRelease: live.release, targetRelease: next.release, action: step.action,
      functionName: action.function, binding, objectType: row.target };
    dependencies.set(digest(dep), dep);
  }
  for (const dep of dependencies.values()) {
    if (await review.verifyDependency(dep, client) !== true) throw blocked();
  }
  const ids = rows.map(row => row.id);
  const update = await db.query(`UPDATE ${s}.workflow_runs SET release=$3
    WHERE ontology=$1 AND id=ANY($2::uuid[]) AND state='pending' AND release=$4`,
    [live.document.id, ids, next.release, live.release], client);
  if (update.rowCount !== ids.length) throw blocked();
  return ids;
}
