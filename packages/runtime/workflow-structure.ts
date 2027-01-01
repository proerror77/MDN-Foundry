import type { z } from 'zod';
import { Conflict, digest } from '../core/identity.js';
import { validator } from '../ontology/model.js';
import type { configuredWorkflowSchema } from './automation.js';
import type { PublishedOntology } from './published-ontology.js';

type Workflow = z.output<typeof configuredWorkflowSchema>;

function changes(before: string[], after: string[]) {
  return {
    added: after.filter(name => !before.includes(name)),
    removed: before.filter(name => !after.includes(name)),
    moved: after.flatMap((name, to) => {
      const from = before.indexOf(name);
      return from < 0 || from === to ? [] : [{ name, from, to }];
    }),
  };
}

/** Only explicit replacements are editable. The draft has a fresh identity and no publication. */
export function structuralDraft(base: Workflow, edit: {
  steps?: Workflow['steps']; actions?: string[]; functions?: string[];
}) {
  if (!base.proposal && (edit.actions || edit.functions))
    throw new Conflict('A workflow without a proposal cannot change cognitive tools');
  const { id: _id, revision: _revision, proposal, ...fields } = base;
  const steps = edit.steps ?? base.steps;
  const actions = edit.actions ?? proposal?.actions ?? [];
  const functions = edit.functions ?? proposal?.functions ?? [];
  if (digest([steps, actions, functions]) === digest([base.steps, proposal?.actions ?? [], proposal?.functions ?? []]))
    throw new Conflict('Workflow structure is unchanged');
  return {
    ...fields, revision: 0, steps,
    ...(proposal ? { proposal: { ...proposal, actions, functions } } : {}),
  };
}

/** Static checks complement, but never substitute for, the actual Action bindings in a Scenario. */
export function describeStructure(model: PublishedOntology, targetType: string, base: Workflow, candidate: Workflow) {
  const properties = new Set<string>();
  const edges: { from: string; to: string; parameter: string }[] = [];
  for (const step of candidate.steps) {
    if (step.when) properties.add(step.when.property);
    if (step.skipIfUnrelated) properties.add(step.skipIfUnrelated.property);
    const action = model.action(step.action);
    if (action.effects?.length || action.rules?.some(rule => rule.op === 'applyScenario' || rule.op === 'reviewScenario'))
      throw new Conflict('Workflow structure previews cannot dispatch effects, review or merge Scenarios');
    const required = action.parameters.required;
    if (Array.isArray(required) && required.some(key => !Object.hasOwn(step.input, key)))
      throw new Conflict('Missing required Action input for ' + step.name);
    for (const [parameter, binding] of Object.entries(step.input)) {
      if ('step' in binding) edges.push({ from: binding.step, to: step.name, parameter });
      if ('property' in binding && binding.property !== '$revision') {
        const key = binding.property.split('.')[0]!;
        if (!Object.hasOwn(model.object(targetType).properties, key))
          throw new Conflict('Unknown workflow target property ' + key);
        properties.add(binding.property);
      }
    }
    if (Object.values(step.input).every(binding => 'literal' in binding)) {
      validator(action.parameters).parse(Object.fromEntries(
        Object.entries(step.input).map(([key, binding]) => [key, 'literal' in binding ? binding.literal : undefined]),
      ));
    }
  }
  const before = new Map(base.steps.map(step => [step.name, step]));
  const proposal = candidate.proposal;
  const diff = {
    steps: {
      ...changes([...before.keys()], candidate.steps.map(step => step.name)),
      modified: candidate.steps.filter(step => before.has(step.name) && digest(step) !== digest(before.get(step.name)))
        .map(step => step.name),
    },
    actions: changes(base.proposal?.actions ?? [], proposal?.actions ?? []),
    functions: changes(base.proposal?.functions ?? [], proposal?.functions ?? []),
  };
  const dependencies = {
    targetType, properties: [...properties], edges,
    actions: [...new Set([...candidate.steps.map(s => s.action), ...(proposal ? [...proposal.actions, proposal.mergeAction] : [])])],
    functions: [...new Set(proposal ? [...proposal.functions, proposal.validation.function] : [])],
  };
  return { diff, dependencies };
}
