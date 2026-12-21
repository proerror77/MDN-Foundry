import { ComponentModelSession, configuredComponentModels } from './component-models.js';
import { createHash } from 'node:crypto';
import { Conflict, FunctionFailed, InvalidInput, PermissionDenied, ResourceExhausted, ServiceUnavailable, type Principal } from '../core/identity.js';
import type { Ontology } from '../ontology/model.js';
import type { componentImplementationSchema, FunctionDependencies } from '../ontology/schema.js';
import type { z } from 'zod';
import type { Database } from './database.js';
import { defaultOntologyLimits, functionCallbacks } from './function-callbacks.js';
import type { ConfiguredComponentSources } from './component-source-egress.js';
import { defaultFunctionHost, FunctionHostError, lostFunctionHost, type FunctionHostClient, type FunctionOutcome } from './function-host.js';
import type { FunctionContext } from './functions.js';
import type { FunctionInvocationMetrics } from './function-invocations.js';
import type { Objects } from './objects.js';

export type ComponentImplementation = z.infer<typeof componentImplementationSchema>;
export type ComponentBatchOutcome =
  | { ok: true; value: unknown; fuelUsed: number; ms: number }
  | { ok: false; error: Error; fuelUsed: number; ms: number };
export const componentWorld = 'eigos:function/handler@0.2.0';
const maxComponentBytes = 16 << 20, maxInputBytes = 1 << 20;

/** Components that definition editors uploaded, by SHA-256. A release refers to them from its component Functions. */
export async function initializeFunctionArtifacts(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.function_artifacts(
    sha256 text PRIMARY KEY CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    bytes bytea NOT NULL,
    size integer NOT NULL CHECK (size > 0),
    world text NOT NULL,
    uploaded_by text NOT NULL,
    uploaded_at timestamptz NOT NULL DEFAULT now())`);
}

/**
 * Functions implemented by WebAssembly components, which the function host runs. The host keeps precompiled
 * components; when it does not have one, it gets it from `function_artifacts`.
 */
export class ComponentFunctions {
  constructor(private readonly db: Database, private readonly host: () => Promise<FunctionHostClient> | undefined = defaultFunctionHost,
    private readonly sources?: ConfiguredComponentSources, private readonly models = configuredComponentModels(db)) {}

  modelBinding(aliases?: readonly string[]) {
    if (!aliases) return;
    if (!this.models) throw new ServiceUnavailable('Component model aliases are unavailable');
    return this.models.binding(aliases);
  }

  sourceBinding(source: string) {
    if (!this.sources) throw new ServiceUnavailable('Component HTTP Sources are unavailable');
    return this.sources.egress.binding(source);
  }

  /**
   * Stores a component once the function host has checked it: its imports, and an `invoke` export of the EIGOS world.
   * The caller checks `edit_definition`.
   */
  async upload(component: Buffer, principal: Principal) {
    if (!component.length || component.length > maxComponentBytes) throw new InvalidInput(`A component is 1 to ${maxComponentBytes} bytes`);
    const host = await this.connect();
    let checked;
    try { checked = await host.upload(new Uint8Array(component)); }
    catch (error) { throw this.refusal(host, error); }
    const sha256 = createHash('sha256').update(component).digest('hex');
    await this.db.query(`INSERT INTO ${this.db.schema}.function_artifacts(sha256,bytes,size,world,uploaded_by) VALUES($1,$2,$3,$4,$5)
      ON CONFLICT (sha256) DO NOTHING`, [sha256, component, component.length, componentWorld, principal.owner]);
    return { sha256, size: component.length, world: componentWorld, ...(checked.imports ? { imports: checked.imports } : {}) };
  }

  /** Checks a release's component Functions: the host runs within their limits and has, or now gets, their components. */
  async check(model: Ontology) {
    const functions = model.resolvedDocument.functionTypes.filter(
      (fn): fn is typeof fn & { implementation: ComponentImplementation } => fn.implementation?.kind === 'component',
    );
    if (!functions.length) return;
    const host = await this.connect();
    let maxima;
    try { maxima = (await host.health()).maxima; } catch (error) { throw this.refusal(host, error); }
    if (functions.some(fn => fn.source) && !await host.supports(3))
      throw new ServiceUnavailable('Component HTTP Sources require a protocol 3 function host');
    if (functions.some(fn => fn.implementation.models || fn.implementation.stream) && !await host.supports(4))
      throw new ServiceUnavailable('Model and streaming Functions require a protocol 4 host');
    for (const fn of functions) {
      this.modelBinding(fn.implementation.models);
      if (fn.source) this.sourceBinding(fn.source);
      const { sha256, limits } = fn.implementation;
      const over = (['fuel', 'memoryMb', 'deadlineMs', 'inputBytes', 'outputBytes'] as const)
        .filter(limit => (limits[limit] ?? 0) > maxima[limit]);
      if (over.length) throw new Conflict(`The function host allows less ${over.join(', ')} than ${fn.apiName} asks for`);
      await this.provide(host, sha256, fn.apiName);
    }
  }

  /**
   * Calls a component Function on parameters that match its contract, and returns its JSON output. With `context`, the
   * Function reads the Ontology as that call's caller, through a callback session that ends with the call.
   */
  async invoke(name: string, implementation: ComponentImplementation, parameters: Record<string, unknown>, signal: AbortSignal,
    context?: FunctionContext, options: {
      writer?: Objects;
      source?: { name: string; binding: string };
      metrics?: FunctionInvocationMetrics;
      dependencies?: FunctionDependencies;
    } = {}) {
    const input = JSON.stringify(parameters), limits = implementation.limits;
    const inputBytes = limits.inputBytes ?? maxInputBytes;
    if (Buffer.byteLength(input) > inputBytes) throw new InvalidInput(`The input of ${name} exceeds ${inputBytes} bytes`);
    const host = await this.connect();
    // A host before protocol 2 would refuse the callback; its Functions then find no Ontology to read.
    const source = options.source, sources = this.sources;
    const outgoing = source && sources && context ? (raw: unknown) => sources.egress.send(source.name, source.binding, raw, {
      mode: 'read',
      owner: context.principal.owner,
      signal,
      authorize: async name => {
        const access = context.objects.access;
        await access.refresh();
        access.source(context.objects.model, name);
        signal.throwIfAborted();
      },
      secret: async name => {
        if (!sources.secrets) throw new PermissionDenied('Source credential is unavailable');
        return sources.secrets.get(name);
      },
    }) : undefined;
    if (source && (!outgoing || !await host.supports(3)))
      throw new ServiceUnavailable('Component HTTP Sources require a configured protocol 3 function host');
    const streams = implementation.stream || implementation.models;
    if (streams && !await host.supports(4)) throw new ServiceUnavailable('Component needs a protocol 4 function host');
    const invocationKey = context?.invocationKey
      ?? options.metrics?.invocationKey
      ?? (options.metrics?.functionName ? `fn:${options.metrics.functionName}` : `fn:${name}`);
    const scopedContext = context ? { ...context, invocationKey } : undefined;
    const modelSession = scopedContext && streams ? new ComponentModelSession(implementation, scopedContext, this.models, signal, options.metrics) : undefined;
    const session = scopedContext && await host.supports(2) ? await functionCallbacks.open(this.db, scopedContext, options.writer, {
      outgoing, models: modelSession, timings: options.metrics?.callbacks, dependencies: options.dependencies,
    }) : undefined;
    let outcome: FunctionOutcome;
    try {
      try { outcome = await host.invoke(implementation.sha256, input, limits, signal, session?.callback); }
      catch (error) {
        if (!(error instanceof FunctionHostError && error.status === 404)) throw error;
        // A restarted host, or one that evicted the component without keeping it on disk.
        await this.provide(host, implementation.sha256, name);
        outcome = await host.invoke(implementation.sha256, input, limits, signal, session?.callback);
      }
    } catch (error) {
      if (signal.aborted) throw signal.reason;
      throw this.refusal(host, error);
    } finally {
      session?.close();
      await modelSession?.close();
    }
    if (options.metrics) {
      options.metrics.fuelUsed = outcome.fuelUsed;
      options.metrics.hostMs = Math.round(outcome.ms);
    }
    const decoded = this.decodeOutcome(name, outcome);
    if (!decoded.ok) throw decoded.error;
    return decoded.value;
  }

  /**
   * Calls a component Function across a batch of parameter objects using `POST /invoke-batch`, giving each item its own
   * isolated callback token/limits and `ComponentModelSession` while isolating individual row failures/traps.
   */
  async invokeBatch(
    name: string,
    implementation: ComponentImplementation,
    parametersList: readonly Record<string, unknown>[],
    signal: AbortSignal,
    context?: FunctionContext,
    options: {
      writer?: Objects;
      source?: { name: string; binding: string };
      metrics?: FunctionInvocationMetrics;
      dependencies?: FunctionDependencies;
      batchSize?: number;
    } = {},
  ): Promise<ComponentBatchOutcome[]> {
    if (parametersList.length === 0) return [];
    const limits = implementation.limits;
    const inputBytes = limits.inputBytes ?? maxInputBytes;
    const results: (ComponentBatchOutcome | undefined)[] = new Array(parametersList.length);
    const validIndices: number[] = [];
    const validInputs: string[] = [];

    for (let i = 0; i < parametersList.length; i++) {
      const serialized = JSON.stringify(parametersList[i]);
      if (Buffer.byteLength(serialized) > inputBytes) {
        results[i] = {
          ok: false,
          error: new InvalidInput(`The input of ${name} exceeds ${inputBytes} bytes`),
          fuelUsed: 0,
          ms: 0,
        };
      } else {
        validIndices.push(i);
        validInputs.push(serialized);
      }
    }
    if (validInputs.length === 0) {
      return results as ComponentBatchOutcome[];
    }

    const host = await this.connect();
    const source = options.source, sources = this.sources;
    const outgoing = source && sources && context ? (raw: unknown) => sources.egress.send(source.name, source.binding, raw, {
      mode: 'read',
      owner: context.principal.owner,
      signal,
      authorize: async sourceName => {
        const access = context.objects.access;
        await access.refresh();
        access.source(context.objects.model, sourceName);
        signal.throwIfAborted();
      },
      secret: async secretName => {
        if (!sources.secrets) throw new PermissionDenied('Source credential is unavailable');
        return sources.secrets.get(secretName);
      },
    }) : undefined;
    if (source && (!outgoing || !await host.supports(3)))
      throw new ServiceUnavailable('Component HTTP Sources require a configured protocol 3 function host');
    const streams = implementation.stream || implementation.models;
    if (streams && !await host.supports(4)) throw new ServiceUnavailable('Component needs a protocol 4 function host');

    const chunkSize = Math.max(1, Math.min(256, options.batchSize ?? 128));
    const supportsCallbacks = context ? await host.supports(2) : false;
    let totalFuelUsed = 0;
    let totalHostMs = 0;

    for (let offset = 0; offset < validInputs.length; offset += chunkSize) {
      signal.throwIfAborted();
      const chunkInputs = validInputs.slice(offset, offset + chunkSize);
      const chunkIndices = validIndices.slice(offset, offset + chunkSize);
      const baseInvocationKey = context?.invocationKey
        ?? options.metrics?.invocationKey
        ?? (options.metrics?.functionName ? `fn:${options.metrics.functionName}` : `fn:${name}`);
      const modelSessions: ComponentModelSession[] = [];
      const callbackSessions: Awaited<ReturnType<typeof functionCallbacks.open>>[] = [];
      let outcomes: FunctionOutcome[];
      const chunkStart = performance.now();
      try {
        let itemCallbacks: ({ url: string; token: string } | undefined)[] | undefined;
        if (context && (streams || supportsCallbacks)) {
          if (supportsCallbacks) itemCallbacks = [];
          for (let j = 0; j < chunkInputs.length; j++) {
            const itemIndex = chunkIndices[j]!;
            const itemContext: FunctionContext = { ...context, invocationKey: `${baseInvocationKey}:batch:${itemIndex}` };
            const itemModelSession = streams
              ? new ComponentModelSession(implementation, itemContext, this.models, signal, options.metrics)
              : undefined;
            if (itemModelSession) modelSessions.push(itemModelSession);
            if (supportsCallbacks) {
              const itemSession = await functionCallbacks.open(this.db, itemContext, options.writer, {
                limits: defaultOntologyLimits,
                outgoing,
                models: itemModelSession,
                timings: options.metrics?.callbacks,
                dependencies: options.dependencies,
              });
              callbackSessions.push(itemSession);
              itemCallbacks!.push(itemSession.callback);
            }
          }
        }
        try {
          outcomes = await host.invokeBatch(implementation.sha256, chunkInputs, limits, signal, itemCallbacks);
        } catch (error) {
          if (!(error instanceof FunctionHostError && error.status === 404)) throw error;
          await this.provide(host, implementation.sha256, name);
          outcomes = await host.invokeBatch(implementation.sha256, chunkInputs, limits, signal, itemCallbacks);
        }
      } catch (error) {
        if (signal.aborted) throw signal.reason;
        throw this.refusal(host, error);
      } finally {
        for (const session of callbackSessions) session.close();
        await Promise.allSettled(modelSessions.map(session => session.close()));
      }
      totalHostMs += performance.now() - chunkStart;
      for (let j = 0; j < outcomes.length; j++) {
        const decoded = this.decodeOutcome(name, outcomes[j]!);
        totalFuelUsed += decoded.fuelUsed;
        results[chunkIndices[j]!] = decoded;
      }
    }

    if (options.metrics) {
      options.metrics.fuelUsed = (options.metrics.fuelUsed ?? 0) + totalFuelUsed;
      options.metrics.hostMs = (options.metrics.hostMs ?? 0) + Math.round(totalHostMs);
    }
    return results as ComponentBatchOutcome[];
  }

  private decodeOutcome(name: string, outcome: FunctionOutcome): ComponentBatchOutcome {
    const detail = { fuelUsed: outcome.fuelUsed, ms: outcome.ms, ...(outcome.stderr ? { stderr: outcome.stderr } : {}) };
    if (outcome.error) {
      const { error } = outcome;
      if (error.kind === 'failure') {
        return { ok: false, error: Object.assign(new FunctionFailed(error.message, error.code), { detail }), fuelUsed: outcome.fuelUsed, ms: outcome.ms };
      }
      if (error.kind === 'trap') {
        return { ok: false, error: Object.assign(new FunctionFailed(`${name} failed: ${error.message}`, 'trap'), { detail }), fuelUsed: outcome.fuelUsed, ms: outcome.ms };
      }
      const limit = { fuel: 'fuel', memory: 'memory', deadline: 'deadline', output: 'output size' }[error.kind];
      return { ok: false, error: Object.assign(new ResourceExhausted(`${name} exceeded its ${limit} limit`, error.kind), { detail }), fuelUsed: outcome.fuelUsed, ms: outcome.ms };
    }
    try {
      return { ok: true, value: JSON.parse(outcome.output) as unknown, fuelUsed: outcome.fuelUsed, ms: outcome.ms };
    } catch (cause) {
      return {
        ok: false,
        error: Object.assign(new FunctionFailed(`${name} returned an output that is not JSON`, 'contract', { cause }), { detail }),
        fuelUsed: outcome.fuelUsed,
        ms: outcome.ms,
      };
    }
  }

  private async connect() {
    const host = this.host();
    if (!host) throw new ServiceUnavailable('Component Functions need a function host: set EIGOS_FUNCTION_HOST_URL');
    try { return await host; }
    catch (cause) { throw new ServiceUnavailable('The function host is unavailable', { cause }); }
  }

  /** Gives the host a stored component it does not have. */
  private async provide(host: FunctionHostClient, sha256: string, name: string) {
    const row = (await this.db.query(`SELECT bytes FROM ${this.db.schema}.function_artifacts WHERE sha256=$1`, [sha256])).rows[0] as { bytes: Buffer } | undefined;
    if (!row) throw new Conflict(`The component of ${name} has not been uploaded: ${sha256}`);
    try { await host.upload(new Uint8Array(row.bytes)); }
    catch (error) { throw this.refusal(host, error); }
  }

  /** A host's refusal of a component is the component's fault; anything else means the host is unavailable. */
  private refusal(host: FunctionHostClient, error: unknown) {
    if (error instanceof FunctionHostError && (error.status === 400 || error.status === 413 || error.status === 422))
      return new InvalidInput(`The function host refused the component: ${error.message}`);
    if (error instanceof Conflict || error instanceof InvalidInput) return error;
    if (!(error instanceof FunctionHostError)) lostFunctionHost(host);
    return new ServiceUnavailable('The function host is unavailable', { cause: error });
  }
}
