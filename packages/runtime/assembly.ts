import type { Ontology } from '../ontology/model.js';
import type { OntologyDocument } from '../ontology/schema.js';
import { Actions, type CommittedEffects } from './actions.js';
import { ComponentFunctions } from './component-functions.js';
import { ComputeRegistry } from './compute-registry.js';
import { ActionSourceWebhooks, effectHandlerName } from './action-webhooks.js';
import { configuredComponentSources } from './component-source-egress.js';
import { configuredComponentSourceSecrets } from './component-source-secrets.js';
import type { Database } from './database.js';
import { DecisionLoopEngine, composeDecisionSupport } from './decision-loop.js';
import { Effects } from './effects.js';
import type { RuntimeExtensions } from './extensions.js';
import { FunctionInvocations } from './function-invocations.js';
import { Functions, type FunctionHandler } from './functions.js';
import { ProviderBudgets } from './provider-budgets.js';
import { Sources, type SourceProjection } from './sources.js';

export function assembleRuntime(
  db: Database, definitions: OntologyDocument['functionTypes'], handlers: ReadonlyMap<string, FunctionHandler>,
  projections: ReadonlyMap<string, SourceProjection> = new Map(), extensions: RuntimeExtensions = {},
  committedEffects?: CommittedEffects,
) {
  const registered = new Map(projections);
  for (const [name, projection] of extensions.sources ?? []) {
    if (registered.has(name)) throw new Error('Source projection is already registered: ' + name);
    registered.set(name, projection);
  }
  const componentSources = extensions.componentSources ?? configuredComponentSources(db);
  const components = new ComponentFunctions(db, undefined, componentSources, extensions.componentModels?.(db));
  const computeRegistry = extensions.computeRegistry ?? new ComputeRegistry(db, {
    secrets: componentSources?.secrets ?? configuredComponentSourceSecrets(),
  });
  const functions = new Functions(
    handlers,
    definitions,
    extensions.functions,
    components,
    new ProviderBudgets(db),
    new FunctionInvocations(db),
    undefined,
    { db, computeRegistry },
  );
  const sources = new Sources(db, functions, registered);
  const webhooks = componentSources && new ActionSourceWebhooks(componentSources, functions);
  const effects = new Effects(db, extensions.effects ?? new Map(), webhooks);
  const scenarioDecisions = composeDecisionSupport(new DecisionLoopEngine(db, functions), extensions.scenarioDecisions);
  const actions = new Actions(db, functions, effects, committedEffects, scenarioDecisions);
  return {
    functions, sources, effects, actions, scenarioDecisions,
    describe(model: Ontology) {
      effects.check(model.resolvedDocument.actionTypes.flatMap(action => action.effects?.map(effectHandlerName) ?? []));
      const publishedWebhooks = webhooks?.bindings(model);
      return { functions: functions.bindings(model), sources: sources.bindings(model),
        ...(publishedWebhooks && Object.keys(publishedWebhooks).length ? { webhooks: publishedWebhooks } : {}) };
    },
    checkRelease: (model: Ontology) => functions.checkRelease(model),
  };
}
