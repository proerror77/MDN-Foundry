import { FunctionCallbackServer, type CallbackFailure } from '../function-host/callback-server.js';
import { z } from 'zod';
import { Conflict, InvalidInput, NotFound, PermissionDenied, SourceReadFailure } from '../core/identity.js';
import { processLogTarget } from '../ontology/process-definition.js';
import { objectRefSchema, ontologyName, type FunctionDependencies } from '../ontology/schema.js';
import { SourceOAuthReauthorization } from './component-source-oauth.js';
import { ProviderBudgetExceeded } from './provider-budgets.js';
import type { Database } from './database.js';
import type { FunctionContext } from './functions.js';
import type { FunctionInvocationMetrics } from './function-invocations.js';
import { ObjectSets, setExpressionSchema, type SetExpression } from './object-sets.js';
import { Objects } from './objects.js';
import { querySchema } from './query-contract.js';
import { TimeSeriesSync } from './time-series-sync.js';

/**
 * The Ontology a component Function reads while it runs (F2). For each call the runtime opens a session named by a
 * random token and gives the function host its loopback callback. The host forwards each Ontology import of the
 * Function to it, and the session runs the operation with the call's own `Objects` and `Access`. Permissions, masking,
 * recorded dependencies and egress labels are therefore those of a direct read; the host decides nothing.
 */
export type OntologyLimits = { calls: number; objects: number; bytes: number; edits: number };
/** Per call: host function calls, objects returned in total, the size of one answer, and edits. */
export const defaultOntologyLimits: OntologyLimits = { calls: 1000, objects: 100000, bytes: 4 << 20, edits: 10000 };

/** `writer` is set for an edit Function inside its Action's commit: edits go through it, and reads see them. */
type ModelOperations = {
  generate(alias: string, messages: unknown): void;
  next(): Promise<string | null>;
  emit(chunk: string): Promise<void>;
};
type Session = {
  models?: ModelOperations;
  db: Database;
  context: FunctionContext;
  writer?: Objects;
  outgoing?: (input: unknown) => Promise<unknown>;
  dependencies?: FunctionDependencies;
  limits: OntologyLimits;
  calls: number;
  objects: number;
  edits: number;
};
class LimitReached extends Error {}

function checkDependencies(session: Session) {
  const deps = session.dependencies ?? session.context.declaredDependencies;
  if (!deps) return undefined;
  const model = session.context.objects.model;
  const allowedObjects = new Set(deps.objectTypes ?? []);
  const allowedInterfaces = new Set(deps.interfaceTypes ?? []);
  const allowedLinks = new Set(deps.linkTypes ?? []);

  const allowsObject = (type: string) =>
    allowedObjects.has(type) || [...allowedInterfaces].some(iface => model.implements(type, iface));

  const requireObject = (type: string) => {
    if (!allowsObject(type)) {
      throw new PermissionDenied(`Object type ${type} is not declared in Function dependencies`);
    }
  };

  const requireTypeOrInterface = (name: string) => {
    if (model.interfaces.has(name)) {
      if (!allowedInterfaces.has(name)) {
        throw new PermissionDenied(`Interface ${name} is not declared in Function dependencies`);
      }
      return;
    }
    requireObject(name);
  };

  const requireLink = (linkType: string, fromType?: string, toType?: string) => {
    if (!allowedLinks.has(linkType)) {
      throw new PermissionDenied(`Link type ${linkType} is not declared in Function dependencies`);
    }
    if (fromType) requireObject(fromType);
    if (toType) requireObject(toType);
  };

  const candidateTypesFor = (name: string): string[] => {
    if (model.interfaces.has(name)) return model.concreteTypes(name);
    return model.objects.has(name) ? [name] : [];
  };

  const checkQuery = (query: z.output<typeof querySchema>): string[] => {
    requireTypeOrInterface(query.type);
    if (query.from) {
      requireObject(query.from.object.type);
      if (query.from.as) requireTypeOrInterface(query.from.as);
      if (model.objects.has(query.from.object.type)) {
        let nav;
        try {
          nav = model.navigation(query.from.object.type, query.from.link, query.from.as);
        } catch {
          throw new InvalidInput(`Unknown link navigation ${query.from.as ?? query.from.object.type}.${query.from.link}`);
        }
        requireLink(nav.link);
      }
    }
    return candidateTypesFor(query.type);
  };

  const checkSet = async (expr: SetExpression, visited = new Set<string>()): Promise<string[]> => {
    switch (expr.op) {
      case 'query':
        return checkQuery(querySchema.parse(expr.query));
      case 'refs': {
        const types = new Set<string>();
        for (const ref of expr.objects) {
          requireObject(ref.type);
          types.add(ref.type);
        }
        return [...types];
      }
      case 'union':
      case 'intersection': {
        const types = new Set<string>();
        for (const child of expr.sets) {
          for (const t of await checkSet(child, visited)) types.add(t);
        }
        return [...types];
      }
      case 'difference': {
        const left = await checkSet(expr.left, visited);
        await checkSet(expr.right, visited);
        return left;
      }
      case 'traverse': {
        let current = await checkSet(expr.set, visited);
        for (const hop of expr.path) {
          if (hop.as) requireTypeOrInterface(hop.as);
          const next = new Set<string>();
          for (const sourceType of current) {
            if (!model.objects.has(sourceType)) continue;
            let nav: ReturnType<typeof model.navigation> | undefined;
            try { nav = model.navigation(sourceType, hop.link, hop.as); } catch { continue; }
            requireLink(nav.link);
            requireTypeOrInterface(nav.target);
            for (const targetType of candidateTypesFor(nav.target)) {
              next.add(targetType);
            }
          }
          current = [...next];
        }
        return current;
      }
      case 'saved': {
        if (visited.has(expr.id)) throw new Conflict('Object set references form a cycle');
        const access = session.context.objects.access;
        const actor = access.actorOwner;
        const scopes = access.readableScopes;
        const client = clientOf(session);
        const txClient = client && client !== session.db.pool && client !== session.db.queryPool ? client : undefined;
        const querySaved = () => session.db.query<{ expression: unknown }>(
          `SELECT expression FROM ${session.db.schema}.object_sets
            WHERE id=$1 AND ontology=$2
              AND (owner=$3 OR owner=ANY($4::text[]) OR (readers ? $3 AND (owner NOT LIKE 'org:%' OR owner=ANY($4::text[]))))`,
          [expr.id, model.document.id, actor, scopes],
          txClient,
        );
        const row = (await (txClient
          ? session.db.withTransactionOwner(txClient, actor, querySaved)
          : session.db.withOwner(actor, querySaved))).rows[0];
        if (!row) throw new NotFound('Object set is unavailable');
        if (row.expression) {
          const nextVisited = new Set(visited);
          nextVisited.add(expr.id);
          return checkSet(setExpressionSchema.parse(row.expression), nextVisited);
        }
        return [];
      }
      case 'machinery': {
        const logType = typeof expr.analysis.type === 'string' ? expr.analysis.type : undefined;
        if (logType) {
          requireObject(logType);
          const target = processLogTarget(model, logType);
          if (target) requireObject(target.objectType);
          return target ? [target.objectType] : [logType];
        }
        return [];
      }
      case 'sharedProperty': {
        const allowed = expr.types ? new Set(expr.types) : undefined;
        const types = new Set<string>();
        for (const { objectType } of model.sharedPropertyImplementations(expr.sharedProperty)) {
          if (allowed && !allowed.has(objectType)) continue;
          requireObject(objectType);
          types.add(objectType);
        }
        return [...types];
      }
    }
  };

  return { requireObject, requireTypeOrInterface, requireLink, checkQuery, checkSet };
}

const counted = (result: unknown) => {
  if (result === null) return 0;
  if (Array.isArray(result)) return result.length;
  if (typeof result === 'object') {
    const record = result as { items?: unknown[]; points?: unknown[]; buckets?: unknown[] };
    if (Array.isArray(record.items)) return record.items.length;
    if (Array.isArray(record.points)) return Math.max(1, record.points.length);
    if (Array.isArray(record.buckets)) return Math.max(1, record.buckets.length);
  }
  return 1;
};

const target = (value: unknown) => {
  const { revision, ...ref } = z.strictObject({ type: z.string(), id: z.string(), revision: z.number().int().positive().optional() }).parse(value);
  return { ref: objectRefSchema.parse(ref), revision };
};
const properties = z.record(z.string(), z.unknown());
const edge = (input: Record<string, unknown>) => ({
  type: ontologyName.parse(input.type),
  from: objectRefSchema.parse(input.from),
  to: objectRefSchema.parse(input.to),
  ...(input.properties !== undefined ? { properties: properties.parse(input.properties) } : {}),
});
/** The writer of an edit session, counting its edits; read-only Functions edit nothing. */
function writer(session: Session) {
  if (!session.writer) throw new Conflict('Edits need an edit Function that an Action runs');
  if (++session.edits > session.limits.edits) throw new LimitReached(`A call may make at most ${session.limits.edits} edits`);
  return session.writer;
}
/** The client the session's Object Set reads run on: the Action's commit, or an offline Scenario evaluation. */
const clientOf = (session: Session) => session.writer?.client ?? session.context.scenarioEvaluation?.client;

const operations: Record<string, (session: Session, input: Record<string, unknown>) => Promise<unknown>> = {
  async get(session, input) {
    const ref = objectRefSchema.parse({ type: input.type, id: input.id });
    checkDependencies(session)?.requireObject(ref.type);
    try { return await session.context.objects.read(ref); }
    catch (error) { if (error instanceof NotFound) return null; throw error; }
  },
  async follow(session, input) {
    const from = objectRefSchema.parse(input.object);
    const linkName = z.string().min(1).max(80).parse(input.link);
    const guard = checkDependencies(session);
    if (guard) {
      guard.requireObject(from.type);
      const model = session.context.objects.model;
      if (model.objects.has(from.type)) {
        let nav;
        try { nav = model.navigation(from.type, linkName); }
        catch { throw new InvalidInput(`Unknown link navigation ${from.type}.${linkName}`); }
        guard.requireLink(nav.link);
        guard.requireTypeOrInterface(nav.target);
      }
    }
    return session.context.objects.follow(from, linkName);
  },
  async query(session, input) {
    const parsed = querySchema.parse(input.query);
    checkDependencies(session)?.checkQuery(parsed);
    return session.context.objects.query(parsed);
  },
  async evaluate(session, input) {
    const guard = checkDependencies(session);
    if (guard && input && typeof input === 'object' && 'set' in input) {
      await guard.checkSet(setExpressionSchema.parse(input.set));
    }
    const evaluated = await new ObjectSets(session.db).evaluate(session.context.objects.access, session.context.objects.model, input, clientOf(session));
    if (guard && evaluated && typeof evaluated === 'object' && 'items' in evaluated && Array.isArray((evaluated as { items?: unknown[] }).items)) {
      for (const item of (evaluated as { items: { ref?: { type?: string } }[] }).items) {
        if (item?.ref?.type) guard.requireObject(item.ref.type);
      }
    }
    return evaluated;
  },
  async aggregate(session, input) {
    const guard = checkDependencies(session);
    if (guard && input && typeof input === 'object' && 'set' in input) {
      await guard.checkSet(setExpressionSchema.parse(input.set));
    }
    return new ObjectSets(session.db).aggregate(session.context.objects.access, session.context.objects.model, input, clientOf(session));
  },
  async readTimeSeries(session, input) {
    const guard = checkDependencies(session);
    if (guard && input && typeof input === 'object' && 'object' in input) {
      const parsedRef = objectRefSchema.safeParse(input.object);
      if (parsedRef.success) guard.requireObject(parsedRef.data.type);
    }
    const { access, model } = session.context.objects;
    const kernels = Objects.kernels();
    const kernel = !session.writer && !model.scenario && kernels.mode !== 'off' && session.db.readsAsOwner(access.actorOwner)
      ? await kernels.registry.kernelFor(session.db, model, false)
      : undefined;
    return new TimeSeriesSync(session.db).read(access, model, input, kernel, session.context.objects);
  },
  async create(session, input) {
    const ref = objectRefSchema.parse({ type: input.type, id: input.id });
    checkDependencies(session)?.requireObject(ref.type);
    const objects = writer(session);
    await objects.create(ref, properties.parse(input.properties));
    return null;
  },
  async update(session, input) {
    const { ref, revision } = target(input.object);
    checkDependencies(session)?.requireObject(ref.type);
    const objects = writer(session);
    await objects.edit(ref, revision ?? (await objects.read(ref)).revision, properties.parse(input.properties));
    return null;
  },
  async delete(session, input) {
    const { ref, revision } = target(input.object);
    checkDependencies(session)?.requireObject(ref.type);
    const objects = writer(session);
    await objects.remove(ref, revision ?? (await objects.read(ref)).revision);
    return null;
  },
  async link(session, input) {
    const parsedEdge = edge(input);
    checkDependencies(session)?.requireLink(parsedEdge.type, parsedEdge.from.type, parsedEdge.to.type);
    await writer(session).link(parsedEdge);
    return null;
  },
  async unlink(session, input) {
    const parsedEdge = edge(input);
    checkDependencies(session)?.requireLink(parsedEdge.type, parsedEdge.from.type, parsedEdge.to.type);
    await writer(session).unlink(parsedEdge);
    return null;
  },
  async generate(session, input) {
    if (!session.models) throw new PermissionDenied('This Function has no model capability');
    session.models.generate(z.string().parse(input.alias), input.messages);
    return null;
  },
  async modelNext(session) {
    if (!session.models) throw new PermissionDenied('This Function has no model capability');
    return session.models.next();
  },
  async emit(session, input) {
    if (!session.models) throw new PermissionDenied('This Function has no streaming capability');
    return session.models.emit(z.string().parse(input.chunk));
  },
  async outgoing(session, input) {
    if (!session.outgoing) throw new PermissionDenied('The Function has no declared HTTP Source');
    return session.outgoing(input.request);
  },
};

/** How an error reaches the Function: a stable code it can act on. Anything unexpected is the runtime's problem. */
function failureOf(error: unknown): CallbackFailure {
  if (error instanceof LimitReached) return { code: 'limit', message: error.message };
  if (error instanceof PermissionDenied) return { code: 'permission-denied', message: error.message };
  if (error instanceof NotFound) return { code: 'not-found', message: error.message };
  if (error instanceof InvalidInput || error instanceof z.ZodError) return { code: 'invalid', message: error instanceof z.ZodError ? 'Invalid request' : error.message };
  if (error instanceof Conflict) return { code: 'conflict', message: error.message };
  if (error instanceof SourceOAuthReauthorization) return { code: 'source-reauthorization-required', message: error.message };
  if (error instanceof ProviderBudgetExceeded) return { code: 'unavailable', message: error.message };
  if (error instanceof SourceReadFailure) return { code: 'unavailable', message: 'Source request failed' };
  console.error('Component Function callback failed', error);
  return { code: 'unavailable', message: 'The Ontology is temporarily unavailable' };
}

export class FunctionCallbacks {
  private readonly server = new FunctionCallbackServer();

  /** Opens the session of one call; `close` ends it, after which its token is refused. */
  async open(db: Database, context: FunctionContext, writer?: Objects, options: {
    limits?: OntologyLimits;
    outgoing?: Session['outgoing'];
    models?: ModelOperations;
    timings?: FunctionInvocationMetrics['callbacks'];
    dependencies?: FunctionDependencies;
  } = {}) {
    const { limits = defaultOntologyLimits, outgoing, timings, dependencies } = options;
    const session: Session = {
      db,
      context,
      writer,
      outgoing,
      models: options.models,
      dependencies: dependencies ?? context.declaredDependencies,
      limits,
      calls: 0,
      objects: 0,
      edits: 0,
    };
    return this.server.open(async (operation, input) => {
      try {
        const run = Object.hasOwn(operations, operation) ? operations[operation] : undefined;
        if (!run) throw new InvalidInput(`Unknown Ontology operation ${operation}`);
        const streamOperation = session.models && (operation === 'generate' || operation === 'modelNext' || operation === 'emit');
        // Model transport is bounded by its stream byte limit and deadline; individual text segments are not Ontology reads.
        if (!streamOperation && ++session.calls > limits.calls) throw new LimitReached(`A call may use the Ontology at most ${limits.calls} times`);
        context.signal.throwIfAborted();
        const start = performance.now();
        const result = await run(session, input).finally(() => {
          if (!timings) return;
          const timing = timings[operation] ??= { count: 0, durationMs: 0 };
          timing.count++;
          timing.durationMs += performance.now() - start;
        });
        if (!streamOperation) session.objects += counted(result);
        if (session.objects > limits.objects) throw new LimitReached(`A call may read at most ${limits.objects} objects`);
        return { result: result ?? null };
      } catch (error) {
        return { error: failureOf(error) };
      }
    }, limits.bytes);
  }
}

/** The callbacks of this process. */
export const functionCallbacks = new FunctionCallbacks();
