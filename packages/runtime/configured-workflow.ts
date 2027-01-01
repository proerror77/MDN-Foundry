import { Conflict, digest } from '../core/identity.js';
import { combineClassification, internalClassification, type Classification } from '../ontology/classification.js';
import { cognitiveContextSchema, cognitiveManifest, cognitiveStepSchema, type CognitiveStep } from './cognitive-workflow.js';
import type { Database, Sql } from './database.js';
import type { Metadata } from './metadata.js';
import type { PublishedOntology } from './published-ontology.js';
import type { Access } from './access.js';
import { executionModelPolicy, modelClearanceDenial } from './model-egress.js';
import type { Task } from './tasks.js';
import { configuredDriver, validateWorkflowLlmModel, type WorkflowLlmDriver } from './workflow-llm.js';
import { readWorkflowRevision } from './workflow-records.js';

interface QueuedWorkflow {
  id: string;
  owner: string;
  ontology: string;
  release: string;
  workflow_id: string | null;
  workflow_revision: number | null;
  workflow_llm_digest: string | null;
  body: { proposal?: CognitiveStep };
  object_ref: unknown;
  proposal_scenario?: string;
  proposal_available?: boolean;
}

export class ConfiguredWorkflowRejected extends Conflict {}

export function pinWorkflowLlm(id: string, revision: number, release: string, body: unknown) {
  return digest({ id, revision, release, bodyDigest: digest(body) });
}

export function workflowLlmClassification(model: PublishedOntology, targetType?: string, inputClassification?: Classification) {
  return combineClassification(internalClassification, model.document.classification,
    targetType ? model.object(targetType).classification : undefined, inputClassification);
}

export async function admitWorkflowLlm(db: Database, model: PublishedOntology, access: Access,
  llm: NonNullable<CognitiveStep['llm']>, driver?: WorkflowLlmDriver, client?: Sql, targetType?: string, scopeOwner?: string,
  inputClassification?: Classification) {
  const installed = configuredDriver(driver);
  if (!installed) throw new ConfiguredWorkflowRejected('Configured Workflow driver capability is unavailable');
  const requiredClassification = workflowLlmClassification(model, targetType, inputClassification);
  const { owner, grant: clearance, deniedBy } = await executionModelPolicy(db, access, llm.model.provider, llm.model.name, requiredClassification, client, scopeOwner);
  const admission = validateWorkflowLlmModel(llm.model, {
    owner, requiredClassification, clearance, driver: installed,
  });
  if (!admission.allowed) throw new ConfiguredWorkflowRejected(admission.reason === 'model_unsupported'
    ? 'Installed Workflow driver does not support the configured model'
    : modelClearanceDenial(deniedBy));
  return installed;
}

function unavailable() { return new ConfiguredWorkflowRejected('Configured Workflow revision or queued step does not match'); }

export async function resolveQueuedWorkflowLlm(db: Database, row: QueuedWorkflow, client?: Sql) {
  const configured = Boolean(row.workflow_llm_digest || row.body?.proposal?.llm !== undefined);
  const id = row.workflow_id, revision = row.workflow_revision;
  if (!id || !revision) {
    if (configured) throw unavailable();
    return;
  }
  const snapshot = await readWorkflowRevision(db, { id, owner: row.owner, ontology: row.ontology }, revision, client);
  const body = snapshot?.body as QueuedWorkflow['body'] | undefined;
  if (!configured && body?.proposal?.llm === undefined) return;
  if (!snapshot || !body || !row.workflow_llm_digest || snapshot.body_digest !== digest(body) || snapshot.body_digest !== digest(row.body)
    || pinWorkflowLlm(id, revision, row.release, body) !== row.workflow_llm_digest) throw unavailable();
  const parsed = cognitiveStepSchema.safeParse(body.proposal);
  if (!parsed.success || !parsed.data.llm) throw unavailable();
  const step = parsed.data;
  const { llm } = parsed.data;
  const configuration = Object.freeze({
    ...llm, model: Object.freeze(llm.model), workflow: Object.freeze({ id, revision, step: step.name }),
  });
  return {
    step, configuration,
    configurationDigest: digest(llm),
  };
}

export async function resolveConfiguredTask(db: Database, metadata: Metadata, model: PublishedOntology,
  task: Task, access: Access, driver?: WorkflowLlmDriver) {
  if (!task.cognitive_context && !task.request_id.startsWith('workflow-proposal:')) return;
  const { rows: [run] } = await db.query<QueuedWorkflow>(`SELECT run.id,run.owner,run.ontology,run.release,
      run.workflow_id,run.workflow_revision,run.workflow_llm_digest,run.body,run.object_ref,run.proposal_scenario,
      coalesce(run.state='waiting-proposal' AND run.proposal_deadline>clock_timestamp() AND EXISTS (
        SELECT 1 FROM ${db.schema}.scenarios scenario WHERE scenario.id=run.proposal_scenario
          AND scenario.owner=run.owner AND scenario.release=run.release AND scenario.state='open'
      ), false) AS proposal_available
    FROM ${db.schema}.workflow_runs run WHERE run.proposal_task=$1 AND run.owner=$2`, [task.id, task.owner]);
  const effective = run && await resolveQueuedWorkflowLlm(db, run);
  const context = cognitiveContextSchema.safeParse(task.cognitive_context);
  if (!effective && !task.cognitive_context?.workflowLlmDigest) return;
  if (!run || !effective || !context.success || !run.proposal_available
    || run.release !== task.release || run.ontology !== model.document.id)
    throw unavailable();
  const { runId, scenarioId, revision: _revision, object, workflowLlmDigest, evidenceVersion, ...manifest } = context.data;
  if (runId !== run.id || scenarioId !== run.proposal_scenario || workflowLlmDigest !== run.workflow_llm_digest
    || digest(object) !== digest(run.object_ref) || digest(manifest) !== digest(cognitiveManifest(effective.step))
    || evidenceVersion !== undefined || task.input.message !== effective.step.goal
    || task.input.placeContinuation || task.input.actionInvocation) throw unavailable();
  const assertActive = async () => {
    if ((await metadata.active(run.ontology)).release !== task.release)
      throw new ConfiguredWorkflowRejected('Configured Workflow requires its original active Ontology release');
  };
  await assertActive();
  const installed = await admitWorkflowLlm(db, model, access, effective.configuration, driver, undefined, object.type);
  return { ...effective, driver: installed, assertActive };
}
