import type { z } from 'zod';
import { jcsDigest } from '../core/canonical-json.js';
import { Conflict, InvalidInput, digest } from '../core/identity.js';
import type { ObjectRef } from '../ontology/schema.js';
import type { Access } from './access.js';
import type { Actions } from './actions.js';
import { authorizeCondition, configuredWorkflowSchema, executionSteps } from './automation.js';
import type { Database, Sql } from './database.js';
import type { Functions } from './functions.js';
import type { PublishedOntology } from './published-ontology.js';
import { Objects } from './objects.js';
import { lockEdits } from './scenario-store.js';
import { Scenarios } from './scenarios.js';
import { checkTrialAction, runTrialActions } from './workflow-graph-trial.js';
import { lockWorkflowHead } from './workflow-records.js';
import { describeStructure } from './workflow-structure.js';
import type { trialWorkflowStepSchema } from './workflow-trials.js';

type Input = z.output<typeof trialWorkflowStepSchema>;
type Workflow = z.output<typeof configuredWorkflowSchema>;
type Sample = Input['cases'][number];
export interface MixedPrefix {
  actionCount: number;
  skippedSteps: string[];
  stepsDigest: string;
}

/** Pin the publication between cells without keeping a database transaction open across model I/O. */
export async function mixedTrial(db: Database, access: Access, actions: Actions, functions: Functions,
  model: PublishedOntology, input: Input, base: Workflow, targetType: string | null) {
  if (!input.execution) {
    if (input.variants.some(v => v.steps) || input.cases.some(c => c.split))
      throw new InvalidInput('Workflow graph fields require full_workflow execution');
    return;
  }
  const { expectedGeneration } = input.execution;
  const { owner } = access.principal, ontology = model.document.id;
  access.require(ontology, 'edit_definition', ontology);
  if (!base.proposal?.llm || !targetType || !input.budget?.maxCostUsd || !input.budget.maxCalls ||
      input.budget.maxConcurrency !== 1 || input.candidateRevision !== undefined ||
      !input.variants.length || input.variants.some(v => v.candidateRevision !== undefined || v.name === 'baseline'))
    throw new InvalidInput('Full workflow trials require a configured model, inline variants and explicit serial call and cost limits');
  if (new Set(input.cases.map(c => c.object?.id)).size !== input.cases.length ||
      new Set(input.cases.map(c => c.split)).size !== 2)
    throw new InvalidInput('Select distinct targets including a holdout');
  const cases = input.cases.map(item => {
    if (!item.split || !item.object || item.object.type !== targetType || item.evidence?.length !== 1 ||
        digest(item.evidence[0]!.object) !== digest(item.object) || item.fixtureActions.length || item.fixtureEdits.length ||
        Object.keys(item.inputs).length || item.evalFunctions.length ||
        !item.assertions.some(a => a.kind === 'object_property' && a.equals !== undefined && !a.object))
      throw new InvalidInput('Pin one target version and a target property assertion per case without fixtures');
    return { name: item.name, split: item.split, object: item.object, revision: item.evidence[0]!.revision,
      assertionsDigest: jcsDigest(item.assertions) };
  });
  const steps = new Map([['baseline', base.steps], ...input.variants.map(v => [v.name, v.steps ?? base.steps] as const)]);
  if (steps.size !== input.variants.length + 1 ||
      [...steps.values()].reduce((n, arm) => n + executionSteps(arm).length, 0) * cases.length > 240)
    throw new InvalidInput('Duplicate variants or excessive Action attempts');
  for (const arm of steps.values()) {
    const candidate = configuredWorkflowSchema.parse({ ...base, steps: arm });
    describeStructure(model, targetType, base, candidate);
    for (const step of arm) {
      authorizeCondition(access, model, targetType, step);
      access.action(model, step.action);
      checkTrialAction(model, functions, step.action);
    }
  }
  for (const action of base.proposal.actions) checkTrialAction(model, functions, action);
  for (const fn of [...base.proposal.functions, base.proposal.validation.function])
    functions.requireScenarioEvaluation(model, fn);
  const baseBodyDigest = digest(base);
  const evidence = { ...input.execution, owner, actorOwner: access.actorOwner, baseBodyDigest, cases,
    variants: [...steps].map(([name, sequence]) => ({ name, stepsDigest: jcsDigest(sequence) })) };
  const pin = async (client: Sql) => {
    const head = await lockWorkflowHead(db, client, { id: input.workflowId, ontology }, owner);
    if (head?.published_revision !== input.baseRevision || head.published_release !== model.release ||
        head.publication_generation !== expectedGeneration || head.published_target !== targetType ||
        digest(head.published_body) !== baseBodyDigest)
      throw new Conflict('The mixed trial publication changed');
    await lockEdits(db, model, owner, client);
  };
  const verify = () => db.withOwner(access.actorOwner, () => db.transaction(async client => {
    await pin(client);
    const graph = new Objects(db, model, access, client);
    for (const item of cases) {
      if ((await graph.read(item.object)).revision !== item.revision)
        throw new Conflict('A mixed trial target changed');
    }
    await access.refresh(client);
  }));
  await verify();
  const evaluatedAt = Date.now();
  return { evidence, verify,
    run: (actor: Access, scenario: string, sample: Sample, name: string, signal: AbortSignal): Promise<MixedPrefix> =>
      db.withOwner(actor.actorOwner, () => db.transaction(async client => {
        await pin(client);
        const view = await new Scenarios(db).view(actor, model, scenario, client);
        const graph = new Objects(db, view, actor, client);
        const object: ObjectRef = sample.object!;
        if ((await graph.read(object)).revision !== sample.evidence![0]!.revision)
          throw new Conflict('A mixed trial target changed');
        const sequence = steps.get(name)!;
        const result = await runTrialActions(graph, actions, sequence, object, evaluatedAt, signal);
        if (result.failed) throw new Conflict('Workflow Action failed before proposal');
        await actor.refresh(client);
        return { actionCount: result.actionCount, skippedSteps: result.skippedSteps, stepsDigest: jcsDigest(sequence) };
      })),
  };
}

export type MixedExecution = NonNullable<Awaited<ReturnType<typeof mixedTrial>>>['evidence'];
