import { AsyncLocalStorage } from 'node:async_hooks';
import { Conflict, FunctionFailed, InvalidInput, NotFound, ServiceUnavailable, SourceReadFailure, digest, type Principal, type ExecutionActor } from '../core/identity.js';
import type { ComponentFunctions } from './component-functions.js';
import {
  loadVerifiedAppliedFunctionComponent,
  type AppliedFunctionRuntimeKind,
  type VerifiedAppliedFunctionComponent,
} from './component-packages.js';
import type {
  ComputeRegistry,
  FunctionComputeBridge,
  FunctionComputeInvokeRequest,
} from './compute-registry.js';
import { ProviderResilience, type ProviderBudgets } from './provider-budgets.js';
import { activeProviderResilienceScope, isObservingExternalOperations } from './external-operations.js';
import { timeOperation } from '../core/operation-timing.js';
import type { FunctionInvocationMetrics, FunctionInvocations } from './function-invocations.js';
import { validator, type Ontology, type SqlParamValue } from '../ontology/model.js';
import { executeOntologySql } from './ontology-sql.js';
import { Objects } from './objects.js';
import { executeSandboxedFunction } from './sandbox-function-runner.js';
import type { Tasks, Task } from './tasks.js';
import { objectRefSchema, type FunctionDependencies, type ObjectRef, type OntologyDocument } from '../ontology/schema.js';
import { legacySourceEvidence } from '../ontology/source-evidence.js';
import type { PublishedOntology } from './metadata.js';
import type { Database, Sql } from './database.js';
import type { Access } from './access.js';
import type { ActionEffect } from './effects.js';

export type { FunctionComputeBridge, FunctionComputeInvokeRequest };

export interface AppliedFunctionInvocationResult {
  output: unknown;
  function: string;
  version: string;
  runtimeKind: AppliedFunctionRuntimeKind;
  functionDigest: string;
  sourceDigest: string | null;
  wasmSha256: string | null;
  packageDigest: string;
  provenance: {
    ontology: string;
    product: string;
    function: string;
    version: string;
    runtimeKind: AppliedFunctionRuntimeKind;
    functionDigest: string;
    sourceDigest?: string;
    wasmSha256?: string;
    packageDigest: string;
    proposalId?: string;
  };
}

export type ScenarioEvaluation = { client: Sql; evaluatedAt: number; publicationEvidence?: boolean };

export interface InvokeOptions {
  /** Caller just refreshed `access` with no intervening I/O; skip the redundant pre-source refresh. */
  accessFresh?: boolean;
  /** Caller will immediately refresh `access` (and verify return requirements) before returning the result. */
  deferPostRefresh?: boolean;
  /** Exempts a read-only reconciliation call from an open provider circuit when allowed by resilience policy. */
  allowReadReconcile?: boolean;
  /** Optional request-scoped ComputeRegistry override for `context.compute` (inherits attached runtime registry when omitted). */
  computeRegistry?: ComputeRegistry;
  /** Skip per-call `function_invocations` DB insert when caller emits a single batch telemetry summary (e.g. pipeline rowTransform). */
  skipInvocationLog?: boolean;
}

export interface FunctionContext {
  onChunk?: (text: string) => Promise<void>;
  scenarioEvaluation?: ScenarioEvaluation;
  declaredDependencies?: FunctionDependencies;
  principal: Principal; objects: Pick<Objects, 'model' | 'access' | 'read' | 'readBatch' | 'query' | 'follow' | 'matchesSource'>; signal: AbortSignal; taskId?: string;
  execution?: { task: Task; tasks: Tasks; executor?: ExecutionActor };
  operationId?: string;
  /** Reclaim-stable logical Function invocation slot (e.g. `step:0:fn:1:FnA`); never embeds `attempt`. */
  invocationKey?: string;
  directAction?: boolean;
  validateScenarioAction?: (live: Objects, action: string, input: Record<string, unknown>) => Promise<void>;
  assertCurrent?: (client?: Sql) => Promise<void>;
  /** An existing provider operation must persist its dispatch claim in this transaction. */
  assertDispatch?: (client: Sql) => Promise<void>;
  /** Queue a declared effect with the Action's eventual atomic commit. */
  deferEffect?: (effect: ActionEffect) => void;
  /** Governed ML / optimizer / GPU / vector compute endpoint bridge attached when ComputeRegistry is configured. */
  compute?: FunctionComputeBridge;
  /** When true (offline trial / Scenario evaluation), live external compute endpoints are detached. */
  offlineTrial?: boolean;
  /**
   * Stages the edits of an Action's edit Function, which `write` applies in the Action's commit. A `write` that returns
   * a reference decides the Action's result there, as a component Function does once it has run.
   */
  edit?: (result: ObjectRef, write: (objects: Objects) => Promise<void | ObjectRef>) => ObjectRef;
}
export type FunctionHandler = ((input: Record<string, unknown>, context: FunctionContext) => unknown | Promise<unknown>)
  & { scenarioPARead?: true; scenarioEvaluation?: true };
export const withScenarioPARead = (handler: FunctionHandler): FunctionHandler =>
  Object.assign(handler, { scenarioPARead: true as const });
export const withScenarioEvaluation = (handler: FunctionHandler): FunctionHandler =>
  Object.assign(handler, { scenarioEvaluation: true as const });

/**
 * How many object reads one Function call runs at once. Each read on the pool takes a connection, and a follow of a type
 * with derived properties opens its own transaction, so a handler that fans out over every linked object (one listing
 * dozens of matters issued 156 reads at once) would otherwise take the whole pool and fail other requests.
 */
export const FUNCTION_READ_CONCURRENCY = 4;
const AsyncFunction = (async () => {}).constructor;
const computeBridgeDetachedScope = new AsyncLocalStorage<boolean>();

/** Executes `run` with live external ComputeRegistry bridges detached (used by offline trials). */
export function runWithoutComputeBridge<T>(run: () => Promise<T>): Promise<T> {
  return computeBridgeDetachedScope.run(true, run);
}

function isComputeBridgeDetached(context: FunctionContext): boolean {
  return Boolean(
    computeBridgeDetachedScope.getStore()
    || context.offlineTrial
    || context.scenarioEvaluation
    || context.execution?.task.cognitive_context?.workflowLlmDigest,
  );
}

interface QueuedRead {
  scope?: ReadScope;
  start: () => void;
  cancel: (reason: Error) => void;
}

class ReadLimiter {
  private active = 0;
  private deferPump = false;
  private readonly waiting: QueuedRead[] = [];

  constructor(readonly limit: number) {}

  acquire(scope: ReadScope | undefined, onStart: () => void): Promise<void> {
    if (scope?.isClosed()) return Promise.reject(scope.closeError());
    if (!this.deferPump && this.active < this.limit) {
      this.active += 1;
      onStart();
      return Promise.resolve();
    }
    return new Promise<void>((resolve, reject) => {
      const entry: QueuedRead = {
        scope,
        start: () => {
          scope?.waiting.delete(entry);
          onStart();
          resolve();
        },
        cancel: reason => {
          scope?.waiting.delete(entry);
          reject(reason);
        },
      };
      this.waiting.push(entry);
      scope?.waiting.add(entry);
    });
  }

  cancelWaiter(entry: QueuedRead, reason: Error): void {
    const index = this.waiting.indexOf(entry);
    if (index >= 0) this.waiting.splice(index, 1);
    entry.cancel(reason);
  }

  release(rejected: boolean): void {
    this.active -= 1;
    if (rejected && this.waiting.length > 0) {
      // Give the rejection a full microtask turn to propagate through Promise.all and the
      // handler so the invocation scope can cancel waiting reads before another one starts.
      if (!this.deferPump) {
        this.deferPump = true;
        setImmediate(() => {
          this.deferPump = false;
          this.pump();
        });
      }
      return;
    }
    this.pump();
  }

  private pump(): void {
    if (this.deferPump) return;
    while (this.active < this.limit && this.waiting.length > 0) {
      const next = this.waiting.shift()!;
      if (next.scope?.isClosed()) {
        next.cancel(next.scope.closeError());
        continue;
      }
      this.active += 1;
      next.start();
    }
  }
}

class ReadScope {
  private closed = false;
  private error: Error | undefined;
  private closing: Promise<void> | undefined;
  readonly waiting = new Set<QueuedRead>();
  readonly inFlight = new Set<Promise<void>>();
  readonly children = new Set<ReadScope>();

  constructor(private readonly limiter: ReadLimiter, private readonly parent?: ReadScope) {
    parent?.children.add(this);
  }

  isClosed(): boolean {
    return this.closed || Boolean(this.parent?.isClosed());
  }

  closeError(): Error {
    return this.error ?? this.parent?.closeError() ?? new Error('Function invocation ended before queued read started');
  }

  close(): Promise<void> {
    if (this.closing) return this.closing;
    this.closed = true;
    const reason = this.error ?? new Error('Function invocation ended before queued read started');
    this.error = reason;
    this.parent?.children.delete(this);
    const childCloses: Promise<void>[] = [];
    for (const child of [...this.children]) {
      childCloses.push(child.close());
    }
    for (const entry of [...this.waiting]) {
      this.limiter.cancelWaiter(entry, reason);
    }
    this.waiting.clear();
    this.closing = (async () => {
      while (this.inFlight.size > 0 || childCloses.length > 0) {
        const pending = [...this.inFlight, ...childCloses.splice(0)];
        await Promise.allSettled(pending);
      }
    })();
    return this.closing;
  }
}

interface BoundedGraphMeta {
  target: object;
  limiter: ReadLimiter;
  scope?: ReadScope;
}

const boundedGraphs = new WeakMap<object, BoundedGraphMeta>();

function createBoundedProxy<T extends object>(graph: T, limiter: ReadLimiter, scope?: ReadScope): T {
  // Decided by the class's method: an object-scoped graph replaces its methods with own arrow functions.
  const asynchronous = (property: PropertyKey, value: unknown) => {
    for (let proto = Object.getPrototypeOf(graph); proto && proto !== Object.prototype; proto = Object.getPrototypeOf(proto)) {
      const descriptor = Object.getOwnPropertyDescriptor(proto, property);
      if (descriptor) return descriptor.value instanceof AsyncFunction;
    }
    return value instanceof AsyncFunction;
  };
  const methods = new Map<PropertyKey, { value: (...args: unknown[]) => unknown; method: (...args: unknown[]) => unknown }>();
  const bounded = new Proxy(graph, {
    get(target, property) {
      const value: unknown = Reflect.get(target, property, target);
      if (typeof value !== 'function') return value;
      // A proxy must return a frozen own property as it is.
      const own = Object.getOwnPropertyDescriptor(target, property);
      if (own && !own.configurable && !own.writable) return value;
      const known = methods.get(property);
      if (known?.value === value) return known.method;
      const method = asynchronous(property, value)
        ? (...args: unknown[]) => {
          if (scope?.isClosed()) return Promise.reject(scope.closeError());
          let finish!: () => void;
          const settled = new Promise<void>(resolve => { finish = resolve; });
          const onStart = () => { scope?.inFlight.add(settled); };
          return (async () => {
            let acquired = false;
            let rejected = false;
            try {
              await limiter.acquire(scope, onStart);
              acquired = true;
              if (scope?.isClosed()) throw scope.closeError();
              return await value.apply(target, args);
            } catch (error) {
              rejected = true;
              throw error;
            } finally {
              if (acquired) {
                scope?.inFlight.delete(settled);
                limiter.release(rejected);
                finish();
              }
            }
          })();
        }
        : value.bind(target);
      methods.set(property, { value: value as (...args: unknown[]) => unknown, method });
      return method;
    },
  });
  boundedGraphs.set(bounded, { target: graph, limiter, ...(scope ? { scope } : {}) });
  return bounded;
}

export interface BoundedReadsScope<T extends object> {
  readonly objects: T;
  /** Cancel all unstarted queued reads and wait for active in-flight reads to settle. */
  close(): Promise<void>;
}

/**
 * Creates a bounded read proxy scoped to one invocation: when `close()` runs, unstarted queued
 * reads are immediately cancelled and active in-flight reads are drained to settlement before
 * `close()` resolves.
 */
export function createBoundedReadsScope<T extends object>(graph: T, limit = FUNCTION_READ_CONCURRENCY): BoundedReadsScope<T> {
  const existing = boundedGraphs.get(graph);
  const target = (existing?.target ?? graph) as T;
  const limiter = existing?.limiter ?? new ReadLimiter(limit);
  const scope = new ReadScope(limiter, existing?.scope);
  return {
    objects: createBoundedProxy(target, limiter, scope),
    close: () => scope.close(),
  };
}

/**
 * The graph a JavaScript Function handler sees: its asynchronous methods (reads, follows, queries) run at most `limit`
 * at a time, in call order. Everything else passes through, the graph's own internal calls are not counted, and
 * `instanceof` still holds.
 */
export function boundedReads<T extends object>(graph: T, limit = FUNCTION_READ_CONCURRENCY): T {
  if (boundedGraphs.has(graph)) return graph;
  return createBoundedProxy(graph, new ReadLimiter(limit));
}

type Definition = OntologyDocument['functionTypes'][number];
export interface VersionedFunction {
  definition: Definition & { version: string };
  /** Immutable build/artifact identity. A changed implementation requires a new version. */
  implementationId: string;
  handler: FunctionHandler;
}
const contract = ({ parameters, returns, source, edits, dependencies, kind }: Definition) =>
  digest({ parameters, returns, source, edits, ...(dependencies ? { dependencies } : {}), ...(kind ? { kind } : {}) });
const key = (definition: Definition) => JSON.stringify([definition.apiName, definition.version ?? null]);
/** The result an Action's component edit Function stages before it runs; its commit replaces it with the real one. */
const pendingResult: ObjectRef = { type: 'PendingFunctionResult', id: 'pending' };
/** A component Function's binding follows from its definition, so every runtime with a function host agrees on it. */
const componentBinding = (definition: Definition, sourceBinding?: string, modelBinding?: string) =>
  digest({ contract: contract(definition), version: definition.version, implementation: definition.implementation,
    ...(sourceBinding ? { sourceBinding } : {}), ...(modelBinding ? { modelBinding } : {}) });
const sqlFunctionBinding = (definition: Definition) =>
  digest({ contract: contract(definition), version: definition.version, implementation: definition.implementation });
export class Functions {
  private readonly registered = new Map<string, { contract: string; binding: string; handler: FunctionHandler; legacy?: string }>();
  private readonly appliedComponents = new Map<string, VerifiedAppliedFunctionComponent>();
  private db?: Database;
  private computeRegistry?: ComputeRegistry;
  private resilience: ProviderResilience;
  private readonly explicitResilience: boolean;
  constructor(handlers: ReadonlyMap<string, FunctionHandler>, definitions: OntologyDocument['functionTypes'], versions: readonly VersionedFunction[] = [],
    private readonly components?: ComponentFunctions, private readonly budgets?: ProviderBudgets,
    private readonly invocations?: FunctionInvocations,
    resilience?: ProviderResilience,
    runtime?: { db?: Database; computeRegistry?: ComputeRegistry }) {
    this.db = runtime?.db;
    this.computeRegistry = runtime?.computeRegistry;
    this.explicitResilience = resilience !== undefined;
    this.resilience = resilience ?? new ProviderResilience(undefined, runtime?.db ? { db: runtime.db } : {});
    for (const definition of definitions) {
      if (definition.version) continue;
      const handler = handlers.get(definition.apiName);
      if (handler) {
        const current = contract(definition), legacyReturns = legacySourceEvidence(definition.returns);
        this.registered.set(key(definition), { contract: current, binding: current, handler,
          ...(legacyReturns !== definition.returns ? { legacy: contract({ ...definition, returns: legacyReturns }) } : {}) });
      }
    }
    for (const entry of versions) {
      const identity = key(entry.definition);
      if (!entry.implementationId || this.registered.has(identity)) throw new Error('Function versions require unique immutable implementation identities');
      this.registered.set(identity, { contract: contract(entry.definition), binding: digest({ contract: contract(entry.definition), version: entry.definition.version, implementation: entry.implementationId }), handler: entry.handler });
    }
  }
  /** Attaches or updates runtime dependencies (DB for durable applied component resolution, ComputeRegistry for `context.compute`). */
  attachRuntime(runtime: { db?: Database; computeRegistry?: ComputeRegistry }): void {
    if (runtime.db) {
      this.db = runtime.db;
      if (!this.explicitResilience && !this.resilience.isDistributed) {
        this.resilience = new ProviderResilience(undefined, { db: runtime.db });
      }
    }
    if (runtime.computeRegistry) this.computeRegistry = runtime.computeRegistry;
  }
  /** Returns the active ProviderResilience coordinator for this Functions runtime. */
  get providerResilience(): ProviderResilience {
    return this.resilience;
  }
  /** Returns the attached ComponentFunctions host, if any. */
  get componentHost(): ComponentFunctions | undefined {
    return this.components;
  }
  /** Binds a verified applied FDE/component Function into this runtime registry. */
  registerAppliedComponent(binding: VerifiedAppliedFunctionComponent): void {
    this.appliedComponents.set(`${binding.ontology}:${binding.name}`, binding);
  }
  /** Resolves and cryptographically verifies an applied component Function (preferring durable DB verification). */
  async resolveAppliedComponent(ontology: string, name: string): Promise<VerifiedAppliedFunctionComponent | null> {
    if (this.db) {
      const verified = await loadVerifiedAppliedFunctionComponent(this.db, ontology, name);
      if (verified) {
        this.appliedComponents.set(`${ontology}:${name}`, verified);
        return verified;
      }
      this.appliedComponents.delete(`${ontology}:${name}`);
      return null;
    }
    return this.appliedComponents.get(`${ontology}:${name}`) ?? null;
  }
  /** Returns true if an applied component Function exists for `(ontology, name)`. */
  async hasAppliedComponent(ontology: string, name: string): Promise<boolean> {
    return (await this.resolveAppliedComponent(ontology, name)) !== null;
  }
  /** Enforces authorization for invoking a dynamically registered applied component Function. */
  authorizeAppliedComponent(access: Access, model: PublishedOntology, name: string): void {
    access.require(model.document.id, 'view_definition', model.document.id);
    const hasExecGrant = access.allows({
      ontology: model.document.id,
      permission: 'execute_function',
      resource: `${model.document.id}/function/${name}`,
    });
    if (hasExecGrant) {
      access.require(model.document.id, 'execute_function', `${model.document.id}/function/${name}`);
    } else {
      access.require(model.document.id, 'edit_definition', model.document.id);
    }
  }
  versions() {
    return [...this.registered].map(([identity, entry]) => {
      const [name, version] = JSON.parse(identity) as [string, string | null];
      return { name, version, binding: entry.binding };
    });
  }
  bindings(model: Ontology): Record<string, string> {
    return Object.fromEntries(model.resolvedDocument.functionTypes.map(fn => {
      if (fn.implementation?.kind === 'ontology_sql') {
        return [fn.apiName, sqlFunctionBinding(fn)];
      }
      if (fn.implementation?.kind === 'component') {
        const sourceBinding = fn.source ? this.componentSourceBinding(fn.source) : undefined;
        return [fn.apiName, componentBinding(fn, sourceBinding, this.components?.modelBinding(fn.implementation.models))];
      }
      const entry = this.registered.get(key(fn));
      const reply = contract(fn);
      if (!entry || entry.contract !== reply && entry.legacy !== reply) throw new Error(`Function implementation is unavailable or incompatible: ${fn.apiName}`);
      return [fn.apiName, entry.legacy === reply ? reply : entry.binding];
    }));
  }
  /** Checks a release's component Functions before it is prepared. */
  async checkRelease(model: Ontology) {
    if (!model.resolvedDocument.functionTypes.some(fn => fn.implementation?.kind === 'component')) return;
    if (!this.components) throw new Conflict('Component Functions are unavailable in this runtime');
    await this.components.check(model);
  }
  async formatWebhook(model: PublishedOntology, name: string, input: Record<string, unknown>, access: Access, signal: AbortSignal) {
    access.function(model, name);
    const definition = model.functions.get(name);
    if (!this.components || definition?.implementation?.kind !== 'component' || definition.source || definition.edits ||
        model.bindings.functions[name] !== componentBinding(definition))
      throw new Conflict('Published webhook formatter is unavailable');
    const parameters = validator(definition.parameters).parse(input) as Record<string, unknown>;
    // A formatter receives only the Action's mapped input. There is no callback session.
    const output = await this.components.invoke(name, definition.implementation, parameters, signal);
    signal.throwIfAborted();
    return validator(definition.returns).parse(output);
  }
  supportsScenarioEvaluation(model: PublishedOntology, name: string) {
    const definition = model.functions.get(name);
    // ontology_sql Functions execute on the out-of-process DataFusion kernel, which cannot see uncommitted SAVEPOINT edits.
    if (definition?.implementation?.kind === 'ontology_sql') return false;
    // A component Function reads its input and, through its call's own Objects, the evaluated Scenario.
    if (definition?.implementation?.kind === 'component') return !definition.source;
    return Boolean(definition && !definition.source && this.registered.get(key(definition))?.handler.scenarioEvaluation);
  }
  requireScenarioEvaluation(model: PublishedOntology, name: string) {
    if (!this.supportsScenarioEvaluation(model, name))
      throw new Conflict(`Function is unavailable for offline Scenario evaluation: ${name}`);
  }
  async invoke(model: PublishedOntology, name: string, input: Record<string, unknown>, context: FunctionContext, options?: InvokeOptions) {
    const access = context.objects.access;
    const definition = model.functions.get(name);
    const configuredProposal = Boolean(context.execution?.task.cognitive_context?.workflowLlmDigest);
    if (configuredProposal && (!definition || definition.source || definition.kind === 'model'
      || definition.implementation?.kind === 'component' && definition.implementation.models?.length))
      throw new Conflict('Configured Workflow proposal tools cannot use a separate Model or Source route');
    if (!definition) {
      const applied = await this.resolveAppliedComponent(model.document.id, name);
      if (applied) {
        return await this.invokeAppliedComponent(model, applied, input, context, options);
      }
      access.function(model, name);
      throw new NotFound(`Function is unavailable: ${name}`);
    }
    access.function(model, name);
    const entry = this.registered.get(key(definition));
    if (definition.implementation?.kind === 'ontology_sql') return await this.invokeOntologySql(model, definition, input, context, options);
    if (definition.implementation?.kind === 'component') return await this.invokeComponent(model, definition, input, context, options);
    if (!entry) throw new Error(`Published Function implementation is unavailable: ${name}`);
    const reply = contract(definition), binding = entry.legacy === reply ? reply : entry.binding;
    if ((!definition.version && model.runtimeId !== access.runtimeIdForOntology(model.document.id)) || model.bindings.functions[name] !== binding ||
        reply !== entry.contract && reply !== entry.legacy) throw new Conflict('Historical Function implementation is unavailable in this runtime');
    if (context.scenarioEvaluation) this.requireScenarioEvaluation(model, name);
    if (model.scenario && definition.source && !(entry.handler.scenarioPARead && definition.edits && context.edit &&
      context.execution?.task.cognitive_context?.scenarioId === model.scenario))
      throw new Conflict('Read external sources before opening a scenario; scenario Functions only use Ontology data');
    if (definition.edits && !context.edit) throw new InvalidInput('Ontology edit Functions must be invoked through an Action');
    if (definition.source) {
      if (!options?.accessFresh) await access.refresh();
      access.source(model, definition.source);
    }
    context.signal.throwIfAborted();
    const parameters = validator(definition.parameters).parse(input) as Record<string, unknown>;
    const executeHandler = async () => {
      if (definition.source && this.budgets) {
        await this.budgets.take(access.principal.owner, definition.source);
        context.signal.throwIfAborted();
      }
      return this.measure(model, definition, context, async metrics => {
        const readScope = createBoundedReadsScope(context.objects);
        const activeComputeRegistry = options?.computeRegistry ?? this.computeRegistry;
        const detachCompute = isComputeBridgeDetached(context);
        const computeBridge = detachCompute ? undefined :
          context.compute
          ?? (activeComputeRegistry
            ? activeComputeRegistry.createFunctionComputeBridge(access, model, name, {
                taskId: context.taskId,
                scenarioId: model.scenario,
                requestId: context.operationId,
                metrics,
              })
            : undefined);
        const handlerContext: FunctionContext = {
          ...context,
          objects: readScope.objects,
          ...(detachCompute ? { compute: undefined } : computeBridge ? { compute: computeBridge } : {}),
        };
        let output: unknown;
        try {
          output = await timeOperation('function', async () => entry.handler(parameters, definition.edits ? handlerContext : {
            ...handlerContext, edit: undefined, validateScenarioAction: undefined, assertDispatch: undefined, deferEffect: undefined,
          }), name);
        } finally {
          await readScope.close();
        }
        context.signal.throwIfAborted();
        const result = validator(definition.returns).safeParse(output);
        if (!options?.deferPostRefresh || !result.success) {
          await access.refresh(context.scenarioEvaluation?.client);
        }
        if (result.success) return result.data;
        if (definition.source) throw new SourceReadFailure('Source result does not match its published contract', { cause: result.error });
        throw new Error('Function result does not match its published contract', { cause: result.error });
      }, options?.skipInvocationLog);
    };
    if (!definition.source) return executeHandler();
    const outerScope = activeProviderResilienceScope.getStore();
    if (outerScope?.permitHeld && outerScope.provider === definition.source && outerScope.resilience === this.resilience) {
      return executeHandler();
    }
    const allowReadReconcile = options?.allowReadReconcile ?? isObservingExternalOperations();
    return this.resilience.execute(
      definition.source,
      { owner: access.principal.owner, allowReadReconcile, operation: name },
      () => activeProviderResilienceScope.run(
        {
          provider: definition.source!,
          resilience: this.resilience,
          permitHeld: this.resilience.hasPolicy(definition.source!),
          signal: context.signal,
        },
        executeHandler,
      ),
      context.signal,
    );
  }

  private async invokeAppliedComponent(
    model: PublishedOntology,
    component: VerifiedAppliedFunctionComponent,
    input: Record<string, unknown>,
    context: FunctionContext,
    options?: InvokeOptions,
  ): Promise<AppliedFunctionInvocationResult> {
    const access = context.objects.access;
    this.authorizeAppliedComponent(access, model, component.name);
    context.signal.throwIfAborted();

    const syntheticDef: Definition = {
      apiName: component.name,
      description: component.description || component.name,
      version: component.version,
      parameters: { type: 'object' },
      returns: { type: 'object' },
    };

    return this.measure(model, syntheticDef, context, async metrics => {
      const activeComputeRegistry = options?.computeRegistry ?? this.computeRegistry;
      const detachCompute = isComputeBridgeDetached(context);
      const computeBridge = detachCompute
        ? undefined
        : context.compute
          ?? (activeComputeRegistry
            ? activeComputeRegistry.createFunctionComputeBridge(access, model, component.name, {
                taskId: context.taskId,
                scenarioId: model.scenario,
                requestId: context.operationId,
                metrics,
              })
            : undefined);

      let output: unknown;
      if (component.runtimeKind === 'wasm_component') {
        if (!this.components) {
          throw new ServiceUnavailable(`Component Functions are unavailable in this runtime: ${component.name}`);
        }
        output = await timeOperation(
          'function',
          () =>
            this.components!.invoke(
              component.name,
              {
                kind: 'component',
                sha256: component.wasmSha256!,
                limits: component.wasmLimits ?? { fuel: 100_000_000, memoryMb: 64, deadlineMs: 5_000 },
              },
              input,
              context.signal,
              { ...context, ...(detachCompute ? { compute: undefined } : computeBridge ? { compute: computeBridge } : {}) },
              { metrics },
            ),
          component.name,
        );
      } else {
        output = await timeOperation(
          'function',
          () =>
            executeSandboxedFunction({
              name: component.name,
              language: component.language,
              source: component.source!,
              expectedSourceDigest: component.sourceDigest!,
              input,
              signal: context.signal,
              timeoutMs: component.timeoutMs,
              computeInvoke: computeBridge
                ? (arg0, arg1, arg2) =>
                    (computeBridge.invoke as (a: unknown, b?: unknown, c?: unknown) => Promise<unknown>)(
                      arg0,
                      arg1,
                      arg2,
                    )
                : undefined,
            }),
          component.name,
        );
      }

      context.signal.throwIfAborted();
      if (!options?.deferPostRefresh) {
        await access.refresh(context.scenarioEvaluation?.client);
      }

      return {
        output,
        function: component.name,
        version: component.version,
        runtimeKind: component.runtimeKind,
        functionDigest: component.functionDigest,
        sourceDigest: component.sourceDigest ?? null,
        wasmSha256: component.wasmSha256 ?? null,
        packageDigest: component.packageDigest,
        provenance: {
          ontology: model.document.id,
          product: component.product,
          function: component.name,
          version: component.version,
          runtimeKind: component.runtimeKind,
          functionDigest: component.functionDigest,
          ...(component.sourceDigest ? { sourceDigest: component.sourceDigest } : {}),
          ...(component.wasmSha256 ? { wasmSha256: component.wasmSha256 } : {}),
          packageDigest: component.packageDigest,
          ...(component.proposalId ? { proposalId: component.proposalId } : {}),
        },
      };
    });
  }

  /** Record one aggregated `function_invocations` telemetry row for a batched pipeline row transform step. */
  recordBatchInvocation(
    model: PublishedOntology,
    name: string,
    principal: Principal,
    summary: { startedAt: Date; durationMs: number; rowCount: number; failedCount: number; errorCode?: string | null },
  ) {
    const version = model.functions.get(name)?.version;
    this.invocations?.recordBatch(model, name, version, principal, summary);
  }

  private measure<T>(model: PublishedOntology, definition: Definition, context: FunctionContext,
    run: (metrics?: FunctionInvocationMetrics) => Promise<T>, skipInvocationLog = false) {
    return this.invocations && !skipInvocationLog
      ? this.invocations.measure(
          model,
          definition.apiName,
          definition.version,
          context.objects.access.principal,
          context.signal,
          run,
          context.invocationKey ? { invocationKey: context.invocationKey } : undefined,
        )
      : run();
  }

  private componentSourceBinding(source: string) {
    if (!this.components) throw new ServiceUnavailable('Component HTTP Sources are unavailable');
    return this.components.sourceBinding(source);
  }

  /** A Function implemented by a WebAssembly component: the function host runs it on the validated parameters. */
  private async invokeOntologySql(model: PublishedOntology, definition: Definition, input: Record<string, unknown>, context: FunctionContext, options?: InvokeOptions) {
    const name = definition.apiName;
    const impl = definition.implementation;
    if (impl?.kind !== 'ontology_sql') throw new NotFound(`Function is unavailable: ${name}`);
    if (model.bindings.functions[name] !== sqlFunctionBinding(definition)) {
      throw new Conflict('Historical Function implementation is unavailable in this runtime');
    }
    if (context.scenarioEvaluation) this.requireScenarioEvaluation(model, name);
    if (!(context.objects instanceof Objects)) {
      throw new ServiceUnavailable(`Ontology SQL Function requires an Objects runtime: ${name}`);
    }
    context.signal.throwIfAborted();
    const parsedInput = validator(definition.parameters).parse(input) as Record<string, unknown>;
    const sqlParams: Record<string, SqlParamValue> = {};
    for (const [k, v] of Object.entries(parsedInput)) {
      if (v === undefined) continue;
      if (v === null || typeof v === 'string' || typeof v === 'number' || typeof v === 'boolean') {
        sqlParams[k] = v;
      } else {
        throw new InvalidInput(`Ontology SQL Function parameter ${k} must be a scalar value`);
      }
    }
    const graph = context.objects;
    return this.measure(model, definition, context, async () => {
      const sqlResult = await timeOperation('function', () => executeOntologySql({
        db: graph.db,
        model,
        access: graph.access,
        graph,
        query: impl.sql,
        parameters: sqlParams,
        maxRows: impl.maxRows,
      }), name);
      context.signal.throwIfAborted();
      const candidate = (definition.returns as { type?: string }).type === 'array'
        ? sqlResult.rows
        : {
          columns: sqlResult.columns,
          rows: sqlResult.rows,
          rowCount: sqlResult.rowCount,
          truncated: sqlResult.truncated,
        };
      const result = validator(definition.returns).safeParse(candidate);
      if (!options?.deferPostRefresh || !result.success) {
        await graph.access.refresh(context.scenarioEvaluation?.client);
      }
      if (result.success) return result.data;
      throw new FunctionFailed(`${name} returned a result that does not match its published contract`, 'contract', { cause: result.error });
    });
  }

  private async invokeComponent(model: PublishedOntology, definition: Definition, input: Record<string, unknown>, context: FunctionContext, options?: InvokeOptions) {
    const name = definition.apiName;
    const impl = definition.implementation;
    if (impl?.kind !== 'component') throw new NotFound(`Function is unavailable: ${name}`);
    const source = definition.source ? { name: definition.source, binding: this.componentSourceBinding(definition.source) } : undefined;
    if (model.bindings.functions[name] !== componentBinding(definition, source?.binding, this.components?.modelBinding(impl.models)))
      throw new Conflict('Historical Function implementation is unavailable in this runtime');
    if (!this.components) throw new ServiceUnavailable(`Component Functions are unavailable in this runtime: ${name}`);
    if (definition.edits && !context.edit) throw new InvalidInput('Ontology edit Functions must be invoked through an Action');
    context.signal.throwIfAborted();
    const parameters = validator(definition.parameters).parse(input) as Record<string, unknown>;
    if (definition.edits) {
      // As Palantir's staged writes: the Function runs inside the Action's commit, so its reads, queries and aggregations
      // see its own edits, and all of them commit with the Action or not at all.
      return context.edit!(pendingResult, objects => this.measure(model, definition, context, async metrics => {
        const invocationKey = context.invocationKey ?? metrics?.invocationKey ?? `fn:${name}`;
        const output = await timeOperation('function', () => this.components!.invoke(name, impl, parameters, context.signal,
          { ...context, objects, invocationKey, declaredDependencies: definition.dependencies }, { writer: objects, metrics, dependencies: definition.dependencies }), name);
        const result = validator(definition.returns).safeParse(output);
        if (!result.success) throw new FunctionFailed(`${name} returned a result that does not match its published contract`, 'contract', { cause: result.error });
        return objectRefSchema.parse(result.data);
      }));
    }
    if (source) {
      if (model.scenario || context.scenarioEvaluation) throw new Conflict('Read external sources before opening a scenario');
      const access = context.objects.access;
      if (!options?.accessFresh) await access.refresh();
      access.source(model, source.name);
      await this.budgets?.take(access.principal.owner, source.name);
      context.signal.throwIfAborted();
    }
    return this.measure(model, definition, context, async metrics => {
      const invocationKey = context.invocationKey ?? metrics?.invocationKey ?? `fn:${name}`;
      const output = await timeOperation('function', () => this.components!.invoke(name, impl, parameters, context.signal,
        { ...context, invocationKey, declaredDependencies: definition.dependencies }, { source, metrics, dependencies: definition.dependencies }), name);
      context.signal.throwIfAborted();
      const result = validator(definition.returns).safeParse(output);
      if (!options?.deferPostRefresh || !result.success) {
        await context.objects.access.refresh(context.scenarioEvaluation?.client);
      }
      if (result.success) return result.data;
      throw new FunctionFailed(`${name} returned a result that does not match its published contract`, 'contract', { cause: result.error });
    }, options?.skipInvocationLog);
  }
}
