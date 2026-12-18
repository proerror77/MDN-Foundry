import type { Ontology } from '../ontology/model.js';
import type { OntologyDocument } from '../ontology/schema.js';
import { Actions, type CommittedEffects } from './actions.js';
import { ComponentFunctions } from './component-functions.js';
import { configuredComponentModels } from './component-models.js';
import { ComputeRegistry } from './compute-registry.js';
import { configuredAllowLocalHttp } from './data-connections.js';
import { ActionSourceWebhooks, effectHandlerName } from './action-webhooks.js';
import { configuredComponentSources } from './component-source-egress.js';
import { configuredComponentSourceSecrets } from './component-source-secrets.js';
import type { Database } from './database.js';
import { DecisionLoopEngine, composeDecisionSupport } from './decision-loop.js';
import { Effects } from './effects.js';
import type { RuntimeExtensions } from './extensions.js';
import { FunctionInvocations } from './function-invocations.js';
import { Functions, type FunctionHandler } from './functions.js';
import { configuredModelEgress } from './model-egress.js';
import { ProviderBudgets, ProviderResilience } from './provider-budgets.js';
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
  const resilience = extensions.resilience ?? new ProviderResilience(undefined, { db });
  const modelEgress = extensions.modelEgress ?? configuredModelEgress(db, { resilience });
  const componentSources = extensions.componentSources ?? configuredComponentSources(db, process.env, resilience);
  const componentModels = extensions.componentModels
    ? extensions.componentModels(db)
    : configuredComponentModels(db, process.env, modelEgress);
  const components = new ComponentFunctions(db, undefined, componentSources, componentModels);
  const computeRegistry = extensions.computeRegistry ?? new ComputeRegistry(db, {
    secrets: componentSources?.secrets ?? configuredComponentSourceSecrets(),
    allowLocalHttp: configuredAllowLocalHttp(),
    resilience,
    modelEgress,
  });
  const functions = new Functions(
    handlers,
    definitions,
    extensions.functions,
    components,
    new ProviderBudgets(db),
    new FunctionInvocations(db),
    resilience,
    { db, computeRegistry },
  );
  const sources = new Sources(db, functions, registered, resilience);
  const webhooks = componentSources && new ActionSourceWebhooks(componentSources, functions);
  const effects = new Effects(db, extensions.effects ?? new Map(), webhooks);
  const scenarioDecisions = composeDecisionSupport(new DecisionLoopEngine(db, functions), extensions.scenarioDecisions);
  const actions = new Actions(db, functions, effects, committedEffects, scenarioDecisions);
  return {
    functions, sources, effects, actions, scenarioDecisions, resilience, modelEgress,
    describe(model: Ontology) {
      effects.check(model.resolvedDocument.actionTypes.flatMap(action => action.effects?.map(effectHandlerName) ?? []));
      const publishedWebhooks = webhooks?.bindings(model);
      return { functions: functions.bindings(model), sources: sources.bindings(model),
        ...(publishedWebhooks && Object.keys(publishedWebhooks).length ? { webhooks: publishedWebhooks } : {}) };
    },
    checkRelease: (model: Ontology) => functions.checkRelease(model),
  };
}
