import type { ObjectRef } from '../ontology/schema.js';
import {
  ObjectSetBudgetError,
  combineQueryPredicates,
  compileQueryFilter,
  filterAnd,
  filterNot,
  filterOr,
  geoIntersects,
  geoNear,
  geoWithinBox,
  geoWithinPolygon,
  isWirePredicate,
  splitWhereAndFilter,
  type AggregateSetResult,
  type ExecuteInterfaceActionResult,
  type FieldFilterOperators,
  type GeoBBoxInput,
  type GeoDistanceInput,
  type GeoIntersectsInput,
  type GeoPolygonFilterInput,
  type ObjectSetSubscribeHandlers,
  type ObjectSetSubscribeOptions,
  type ObjectSetSubscriptionEvent,
  type ObjectSetSubscriptionHandle,
  type OntologyClient,
  type QueryPredicate,
  type QueryResult,
  type SavedObjectSet,
  type SaveSetInput,
  type ScenarioComparison,
  type ScenarioComparisonInput,
  type ScenarioImpactAnalysis,
  type ScenarioImpactAnalysisInput,
  type ServiceCallOptions,
  type SetExpressionWire,
  type SetMetricSpec,
  type SetTraverseStepWire,
  type UntypedFilterClause,
  type UntypedFilterExpression,
} from './client.js';

export type ScalarValue = string | number | boolean | null;

export type LinkBinding = {
  link: string;
  target: string;
  cardinality: 'one' | 'many';
  direction: 'forward' | 'reverse';
};

export type InterfaceLinkBinding = {
  target: string;
  cardinality: 'one' | 'many';
};

export type InterfaceBinding = {
  properties: Record<string, unknown>;
  actions?: Record<string, Record<string, unknown>>;
  links?: Record<string, InterfaceLinkBinding>;
};

export type OntologyBindings = {
  objects: Record<string, Record<string, unknown>>;
  actions: Record<string, Record<string, unknown>>;
  functions: Record<string, { input: Record<string, unknown>; result: unknown }>;
  interfaces?: Record<string, InterfaceBinding>;
  implementors?: Record<string, string>;
  links?: Record<string, Record<string, LinkBinding>>;
  where?: Record<string, Record<string, ScalarValue | undefined>>;
};

type Name<T> = Extract<keyof T, string>;
type TypedPropertyName<Props extends Record<string, unknown>> = Name<Props> | (string & {});

export type TypedPropertyFilter<Props extends Record<string, unknown>> = {
  [P in Name<Props>]?: Extract<Props[P], ScalarValue> | null | FieldFilterOperators<Props[P]>;
};

export type TypedFilterExpression<Props extends Record<string, unknown>> =
  string extends keyof Props
    ? UntypedFilterExpression
    : {
        $and?: readonly TypedFilterClause<Props>[];
        $or?: readonly TypedFilterClause<Props>[];
        $not?: TypedFilterClause<Props>;
      } & TypedPropertyFilter<Props>;

export type TypedFilterClause<Props extends Record<string, unknown>> =
  | QueryPredicate<TypedPropertyName<Props>>
  | TypedFilterExpression<Props>;

type PolymorphicBatchEntry<T extends OntologyBindings> = {
  [I in Name<InterfacesOf<T>>]: {
    [A in Name<InterfaceActionsOf<InterfacesOf<T>[I]>>]: {
      interface: {
        type: I;
        action: A;
        object?: ObjectRef;
        implementation?: Name<T['objects']>;
      };
      input: PartialObjectRefFields<InterfaceActionsOf<InterfacesOf<T>[I]>[A]>;
      requestId: string;
    };
  }[Name<InterfaceActionsOf<InterfacesOf<T>[I]>>];
}[Name<InterfacesOf<T>>];

type BatchAction<T extends OntologyBindings> =
  | {
      [K in Name<T['actions']>]: { action: K; input: T['actions'][K]; requestId: string };
    }[Name<T['actions']>]
  | PolymorphicBatchEntry<T>;

type Query = Parameters<OntologyClient['query']>[0];
type QueryOptions = Parameters<OntologyClient['query']>[1];

/** Allows omitting ObjectRef subject fields in interface action inputs when bound via `object` or `ObjectSet`. */
export type PartialObjectRefFields<Input extends Record<string, unknown>> = {
  [K in keyof Input as ObjectRef extends Input[K] ? never : K]: Input[K];
} & {
  [K in keyof Input as ObjectRef extends Input[K] ? K : never]?: Input[K];
};

export type TypedObjectSetAllOptions = NonNullable<QueryOptions> & {
  /** Maximum total objects. Defaults to 1,000. */
  maxObjects?: number;
  /** Maximum UTF-8 bytes of the serialized result array. Defaults to 4 MiB. */
  maxBytes?: number;
};

export class TypedObjectSetBudgetError extends ObjectSetBudgetError {
  constructor(
    budget: 'maxObjects' | 'maxBytes',
    limit: number,
    attempted: number,
  ) {
    super(budget, limit, attempted);
    this.name = 'TypedObjectSetBudgetError';
  }
}

export type TypedObject<Props extends Record<string, unknown>> = {
  ref: ObjectRef;
  revision: number;
  properties: { [P in keyof Props]?: Props[P] | null };
};

type DefaultWhere<Props extends Record<string, unknown>> = {
  [P in keyof Props]?: Extract<Props[P], ScalarValue> | null;
};

type WhereFor<T extends OntologyBindings, K extends string> =
  T['where'] extends Record<string, Record<string, ScalarValue | undefined>>
    ? K extends keyof T['where']
      ? T['where'][K]
      : K extends keyof T['objects']
        ? DefaultWhere<T['objects'][K]>
        : K extends keyof InterfacesOf<T>
          ? DefaultWhere<InterfacesOf<T>[K]['properties']>
          : Record<string, ScalarValue>
    : K extends keyof T['objects']
      ? DefaultWhere<T['objects'][K]>
      : K extends keyof InterfacesOf<T>
        ? DefaultWhere<InterfacesOf<T>[K]['properties']>
        : Record<string, ScalarValue>;

type InterfacesOf<T extends OntologyBindings> =
  T['interfaces'] extends Record<string, InterfaceBinding> ? T['interfaces'] : Record<string, never>;

type InterfaceActionsOf<I> =
  I extends { actions: infer A extends Record<string, Record<string, unknown>> } ? A : Record<string, never>;

type InterfaceLinksOf<I> =
  I extends { links: infer L extends Record<string, InterfaceLinkBinding> } ? L : Record<string, never>;

type LinksOf<T extends OntologyBindings, K extends string> =
  T['links'] extends Record<string, Record<string, LinkBinding>>
    ? K extends keyof T['links']
      ? T['links'][K]
      : Record<string, never>
    : Record<string, never>;

type PivotedSetForTarget<T extends OntologyBindings, Target extends string> =
  Target extends Name<T['objects']>
    ? TypedObjectSet<T, Target>
    : Target extends Name<InterfacesOf<T>>
      ? TypedInterfaceObjectSet<T, Target>
      : TypedObjectSet<T, Name<T['objects']>>;

export type InterfaceActionTarget<T extends OntologyBindings, I extends string, A extends string> =
  ({ object: ObjectRef } | { implementation: Name<T['objects']> } | { object?: undefined; implementation?: undefined })
  & { type: I; action: A };

function normalizeTypedQuery(raw: Record<string, unknown>): Query {
  const { where, filter, ...rest } = raw;
  const split = where && typeof where === 'object' && !Array.isArray(where)
    ? splitWhereAndFilter(where as Record<string, unknown>)
    : undefined;
  let compiledFilter: QueryPredicate | undefined = split?.filter;
  if (filter !== undefined) {
    const explicit = isWirePredicate(filter) ? filter : compileQueryFilter(filter as UntypedFilterClause);
    compiledFilter = combineQueryPredicates(compiledFilter, explicit);
  }
  return {
    ...rest,
    ...(split?.where !== undefined ? { where: split.where } : {}),
    ...(compiledFilter !== undefined ? { filter: compiledFilter } : {}),
  } as Query;
}

function appendTraversalStep(
  base: SetExpressionWire,
  step: SetTraverseStepWire,
  frontierLimit?: number,
): SetExpressionWire {
  if (
    base.op === 'traverse'
    && base.path.length < 8
    && base.frontierLimit === undefined
    && frontierLimit === undefined
  ) {
    return { op: 'traverse', set: base.set, path: [...base.path, step] };
  }
  return {
    op: 'traverse',
    set: base,
    ...(frontierLimit !== undefined ? { frontierLimit } : {}),
    path: [step],
  };
}

/** Fluent, immutable typed ObjectSet query & set-algebra builder aligned with Palantir OSDK 2.x. */
export class TypedObjectSet<T extends OntologyBindings, K extends Name<T['objects']>> {
  constructor(
    private readonly client: OntologyClient,
    private readonly spec: Omit<Query, 'type'> & { type: K },
    private readonly linkTargets?: LinkTargetsMap,
    private readonly expr?: SetExpressionWire,
  ) {}

  private baseExpression(): SetExpressionWire {
    if (this.expr) return structuredClone(this.expr);
    const { limit: _limit, cursor: _cursor, select: _select, ...setQuery } = this.spec;
    return { op: 'query', query: structuredClone(setQuery) };
  }

  private withPredicate(
    nextWhere: Record<string, ScalarValue> | undefined,
    nextFilter: QueryPredicate | undefined,
  ): TypedObjectSet<T, K> {
    if (this.expr) {
      if (!this.spec.type) {
        throw new Error('Filtering after pivotTo() requires linkTargets on TypedOntologyClient or an explicit targetType option');
      }
      const filterNode: SetExpressionWire = {
        op: 'query',
        query: {
          type: this.spec.type,
          ...(nextWhere && Object.keys(nextWhere).length ? { where: nextWhere } : {}),
          ...(nextFilter ? { filter: nextFilter } : {}),
        },
      };
      return new TypedObjectSet<T, K>(
        this.client,
        {
          type: this.spec.type,
          ...(this.spec.limit !== undefined ? { limit: this.spec.limit } : {}),
          ...(this.spec.cursor !== undefined ? { cursor: this.spec.cursor } : {}),
        },
        this.linkTargets,
        { op: 'intersection', sets: [this.baseExpression(), filterNode] },
      );
    }
    const mergedWhere = nextWhere ? { ...(this.spec.where ?? {}), ...nextWhere } : this.spec.where;
    const mergedFilter = nextFilter
      ? combineQueryPredicates(this.spec.filter as QueryPredicate | undefined, nextFilter)
      : this.spec.filter;
    return new TypedObjectSet<T, K>(
      this.client,
      {
        ...this.spec,
        ...(mergedWhere !== undefined ? { where: mergedWhere } : {}),
        ...(mergedFilter !== undefined ? { filter: mergedFilter } : {}),
      },
      this.linkTargets,
    );
  }

  where(where: WhereFor<T, K> | TypedFilterExpression<T['objects'][K]>): TypedObjectSet<T, K> {
    const { where: nextWhere, filter: nextFilter } = splitWhereAndFilter(where as Record<string, unknown>);
    return this.withPredicate(nextWhere, nextFilter);
  }

  filter(filter: TypedFilterClause<T['objects'][K]>): TypedObjectSet<T, K> {
    const compiled = compileQueryFilter(filter as UntypedFilterClause);
    return this.withPredicate(undefined, compiled);
  }

  whereAnd(
    ...clauses: [readonly TypedFilterClause<T['objects'][K]>[]] | TypedFilterClause<T['objects'][K]>[]
  ): TypedObjectSet<T, K> {
    return this.filter(filterAnd(...(clauses as [readonly UntypedFilterClause[]] | UntypedFilterClause[])));
  }

  and(
    ...clauses: [readonly TypedFilterClause<T['objects'][K]>[]] | TypedFilterClause<T['objects'][K]>[]
  ): TypedObjectSet<T, K> {
    return this.whereAnd(...clauses);
  }

  whereOr(
    ...clauses: [readonly TypedFilterClause<T['objects'][K]>[]] | TypedFilterClause<T['objects'][K]>[]
  ): TypedObjectSet<T, K> {
    return this.filter(filterOr(...(clauses as [readonly UntypedFilterClause[]] | UntypedFilterClause[])));
  }

  or(
    ...clauses: [readonly TypedFilterClause<T['objects'][K]>[]] | TypedFilterClause<T['objects'][K]>[]
  ): TypedObjectSet<T, K> {
    return this.whereOr(...clauses);
  }

  whereNot(clause: TypedFilterClause<T['objects'][K]>): TypedObjectSet<T, K> {
    return this.filter(filterNot(clause as UntypedFilterClause));
  }

  not(clause: TypedFilterClause<T['objects'][K]>): TypedObjectSet<T, K> {
    return this.whereNot(clause);
  }

  near(property: TypedPropertyName<T['objects'][K]>, input: GeoDistanceInput): TypedObjectSet<T, K> {
    return this.filter(geoNear(property, input));
  }

  withinDistanceMeters(property: TypedPropertyName<T['objects'][K]>, input: GeoDistanceInput): TypedObjectSet<T, K> {
    return this.near(property, input);
  }

  within(property: TypedPropertyName<T['objects'][K]>, input: GeoPolygonFilterInput): TypedObjectSet<T, K> {
    return this.filter(geoWithinPolygon(property, input));
  }

  withinPolygon(property: TypedPropertyName<T['objects'][K]>, input: GeoPolygonFilterInput): TypedObjectSet<T, K> {
    return this.within(property, input);
  }

  withinBox(property: TypedPropertyName<T['objects'][K]>, input: GeoBBoxInput): TypedObjectSet<T, K> {
    return this.filter(geoWithinBox(property, input));
  }

  withinBBox(property: TypedPropertyName<T['objects'][K]>, input: GeoBBoxInput): TypedObjectSet<T, K> {
    return this.withinBox(property, input);
  }

  bbox(property: TypedPropertyName<T['objects'][K]>, input: GeoBBoxInput): TypedObjectSet<T, K> {
    return this.withinBox(property, input);
  }

  /** Spatial intersection predicate (polygon -> withinPolygon, bbox -> withinBBox). */
  intersects(property: TypedPropertyName<T['objects'][K]>, input: GeoIntersectsInput): TypedObjectSet<T, K> {
    return this.filter(geoIntersects(property, input));
  }

  private assertComposable(operation: string): void {
    if (this.spec.orderBy !== undefined || this.spec.select !== undefined) {
      throw new Error(`orderBy() and select() cannot be combined with composed ObjectSet ${operation}()`);
    }
  }

  orderBy(orderBy: NonNullable<Query['orderBy']>): TypedObjectSet<T, K> {
    if (this.expr) {
      throw new Error('orderBy() is not supported on a composed TypedObjectSet; order a root query or sort fetched items');
    }
    return new TypedObjectSet(this.client, { ...this.spec, orderBy }, this.linkTargets, this.expr);
  }

  select(select: (Name<T['objects'][K]> | (string & {}))[]): TypedObjectSet<T, K> {
    if (this.expr) {
      throw new Error('select() is not supported on a composed TypedObjectSet');
    }
    return new TypedObjectSet(this.client, { ...this.spec, select }, this.linkTargets, this.expr);
  }

  limit(limit: number): TypedObjectSet<T, K> {
    return new TypedObjectSet(this.client, { ...this.spec, limit }, this.linkTargets, this.expr);
  }

  cursor(cursor: string): TypedObjectSet<T, K> {
    return new TypedObjectSet(this.client, { ...this.spec, cursor }, this.linkTargets, this.expr);
  }

  from(object: ObjectRef, link: string, as?: string): TypedObjectSet<T, K> {
    if (this.expr) throw new Error('from() applies only to a root query ObjectSet; use pivotTo() for chained traversal');
    return new TypedObjectSet(
      this.client,
      {
        ...this.spec,
        from: { object, link, ...(as ? { as } : {}) },
      },
      this.linkTargets,
    );
  }

  /**
   * Traverse a declared relationship across every object in this ObjectSet (Palantir OSDK `pivotTo`).
   * Automatically resolves the target ObjectType in TypeScript and via `linkTargets` at runtime.
   */
  pivotTo<
    L extends Name<LinksOf<T, K>>,
    Target extends Name<T['objects']> = Extract<LinksOf<T, K>[L]['target'], Name<T['objects']>>,
  >(
    link: L,
    options: { targetType?: Target; frontierLimit?: number } = {},
  ): TypedObjectSet<T, Target> {
    this.assertComposable('pivotTo');
    const resolvedTarget = (options.targetType ?? this.linkTargets?.[this.spec.type]?.[link] ?? '') as Target;
    const nextExpr = appendTraversalStep(this.baseExpression(), { link }, options.frontierLimit);
    return new TypedObjectSet<T, Target>(
      this.client,
      { type: resolvedTarget },
      this.linkTargets,
      nextExpr,
    );
  }

  /** Alias of `pivotTo` matching Palantir OSDK `searchAround`. */
  searchAround<
    L extends Name<LinksOf<T, K>>,
    Target extends Name<T['objects']> = Extract<LinksOf<T, K>[L]['target'], Name<T['objects']>>,
  >(
    link: L,
    options: { targetType?: Target; frontierLimit?: number } = {},
  ): TypedObjectSet<T, Target> {
    return this.pivotTo<L, Target>(link, options);
  }

  union(...others: TypedObjectSet<T, K>[]): TypedObjectSet<T, K> {
    if (!others.length) return this;
    this.assertComposable('union');
    for (const other of others) other.assertComposable('union');
    return new TypedObjectSet<T, K>(
      this.client,
      { type: this.spec.type },
      this.linkTargets,
      { op: 'union', sets: [this.baseExpression(), ...others.map(other => other.toExpression())] },
    );
  }

  intersect(...others: TypedObjectSet<T, K>[]): TypedObjectSet<T, K> {
    if (!others.length) return this;
    this.assertComposable('intersect');
    for (const other of others) other.assertComposable('intersect');
    return new TypedObjectSet<T, K>(
      this.client,
      { type: this.spec.type },
      this.linkTargets,
      { op: 'intersection', sets: [this.baseExpression(), ...others.map(other => other.toExpression())] },
    );
  }

  subtract(other: TypedObjectSet<T, K>): TypedObjectSet<T, K> {
    this.assertComposable('subtract');
    other.assertComposable('subtract');
    return new TypedObjectSet<T, K>(
      this.client,
      { type: this.spec.type },
      this.linkTargets,
      { op: 'difference', left: this.baseExpression(), right: other.toExpression() },
    );
  }

  toQuery(): Omit<Query, 'type'> & { type: K } {
    if (this.expr) throw new Error('Composed TypedObjectSet uses SetExpression algebra; call toExpression() instead of toQuery()');
    return structuredClone(this.spec);
  }

  toExpression(): SetExpressionWire {
    return this.baseExpression();
  }

  aggregate<
    M extends Record<string, SetMetricSpec<TypedPropertyName<T['objects'][K]>>> = Record<
      string,
      SetMetricSpec<TypedPropertyName<T['objects'][K]>>
    >,
  >(
    spec: {
      groupBy?: TypedPropertyName<T['objects'][K]>[];
      metrics: M;
      scenarioId?: string;
    },
    options?: ServiceCallOptions,
  ): Promise<AggregateSetResult<M>> {
    return this.client.aggregateSet<M>(
      {
        set: this.baseExpression(),
        ...(spec.groupBy !== undefined ? { groupBy: spec.groupBy as string[] } : {}),
        metrics: spec.metrics as unknown as Record<string, SetMetricSpec>,
        ...(spec.scenarioId !== undefined ? { scenarioId: spec.scenarioId } : {}),
      } as Parameters<OntologyClient['aggregateSet']>[0] as never,
      options,
    );
  }

  async count(options?: QueryOptions): Promise<number> {
    const res = await this.client.aggregateSet(
      {
        set: this.baseExpression(),
        metrics: { count: { op: 'count' } },
        ...(options?.scenarioId !== undefined ? { scenarioId: options.scenarioId } : {}),
      },
      { signal: options?.signal, organization: options?.organization },
    );
    return res.items[0]?.metrics.count ?? 0;
  }

  save(
    input: Omit<SaveSetInput, 'set' | 'mode'> & { mode?: 'static' | 'dynamic' },
    options?: ServiceCallOptions,
  ): Promise<SavedObjectSet> {
    return this.client.saveSet(
      {
        ...input,
        mode: input.mode ?? 'dynamic',
        set: this.baseExpression(),
      },
      options,
    );
  }

  fetch(options?: QueryOptions): Promise<QueryResult<TypedObject<T['objects'][K]>>> {
    if (!this.expr) {
      return this.client.query<TypedObject<T['objects'][K]>>(this.spec, options);
    }
    return this.client.evaluateSet<TypedObject<T['objects'][K]>>(
      {
        set: this.baseExpression(),
        ...(this.spec.limit !== undefined ? { limit: this.spec.limit } : {}),
        ...(this.spec.cursor !== undefined ? { cursor: this.spec.cursor } : {}),
        ...(options?.scenarioId !== undefined ? { scenarioId: options.scenarioId } : {}),
      },
      { signal: options?.signal, organization: options?.organization },
    );
  }

  /** Yield each page on demand, including empty pages with a continuation cursor. */
  async *pages(options?: QueryOptions): AsyncGenerator<QueryResult<TypedObject<T['objects'][K]>>, void> {
    let cursor = this.spec.cursor;
    let checkpoint = cursor;
    let checkpointInterval = 1;
    let steps = 0;
    for (;;) {
      options?.signal?.throwIfAborted();
      const page = this.expr
        ? await this.client.evaluateSet<TypedObject<T['objects'][K]>>(
            {
              set: this.baseExpression(),
              ...(this.spec.limit !== undefined ? { limit: this.spec.limit } : {}),
              ...(cursor !== undefined ? { cursor } : {}),
              ...(options?.scenarioId !== undefined ? { scenarioId: options.scenarioId } : {}),
            },
            { signal: options?.signal, organization: options?.organization },
          )
        : await this.client.query<TypedObject<T['objects'][K]>>(
            cursor === undefined ? this.spec : { ...this.spec, cursor },
            options,
          );
      options?.signal?.throwIfAborted();
      const next = page.cursor;
      if (next) {
        if (next === cursor || next === checkpoint) throw new Error('Object Set pagination cursor did not advance');
        if (++steps === checkpointInterval) {
          checkpoint = next;
          checkpointInterval *= 2;
          steps = 0;
        }
      }
      yield page;
      if (!next) return;
      cursor = next;
    }
  }

  /** Yield individual objects in page order, fetching a new page only when needed. */
  async *iterate(options?: QueryOptions): AsyncGenerator<TypedObject<T['objects'][K]>, void> {
    for await (const page of this.pages(options)) {
      for (const item of page.items) {
        options?.signal?.throwIfAborted();
        yield item;
      }
    }
  }

  /** Stream real-time typed ObjectSet subscription events as an async generator. */
  events(
    options?: ObjectSetSubscribeOptions,
  ): AsyncGenerator<ObjectSetSubscriptionEvent<TypedObject<T['objects'][K]>>, void> {
    if (this.expr) throw new Error('Real-time SSE subscriptions require a single-type root ObjectSet');
    return this.client.objectSetEvents<TypedObject<T['objects'][K]>>(this.spec, options);
  }

  /** Subscribe to live typed initial/added/modified/removed/heartbeat ObjectSet events via SSE. */
  subscribe(
    handlers: ObjectSetSubscribeHandlers<TypedObject<T['objects'][K]>>,
    options?: ObjectSetSubscribeOptions,
  ): ObjectSetSubscriptionHandle {
    if (this.expr) throw new Error('Real-time SSE subscriptions require a single-type root ObjectSet');
    return this.client.subscribeObjectSet<TypedObject<T['objects'][K]>>(this.spec, handlers, options);
  }

  /** Collect a complete result within both budgets or reject with TypedObjectSetBudgetError. */
  async all({
    maxObjects = 1000,
    maxBytes = 4 * 1024 * 1024,
    ...options
  }: TypedObjectSetAllOptions = {}): Promise<TypedObject<T['objects'][K]>[]> {
    if (!Number.isSafeInteger(maxObjects) || maxObjects < 0) throw new RangeError('maxObjects must be a non-negative safe integer');
    if (!Number.isSafeInteger(maxBytes) || maxBytes < 2) throw new RangeError('maxBytes must be a safe integer of at least 2');
    const items: TypedObject<T['objects'][K]>[] = [];
    const encoder = new TextEncoder();
    let bytes = 2;
    for await (const item of this.iterate(options)) {
      const count = items.length + 1;
      if (count > maxObjects) throw new TypedObjectSetBudgetError('maxObjects', maxObjects, count);
      bytes += encoder.encode(JSON.stringify(item)).byteLength + (items.length ? 1 : 0);
      if (bytes > maxBytes) throw new TypedObjectSetBudgetError('maxBytes', maxBytes, bytes);
      items.push(item);
    }
    return items;
  }
}

/**
 * Polymorphic Interface ObjectSet supporting cross-type queries, polymorphic relationship traversal
 * (`pivotTo` / `searchAround`), set algebra, aggregations, and one-shot polymorphic Action execution.
 */
export class TypedInterfaceObjectSet<
  T extends OntologyBindings,
  I extends Name<InterfacesOf<T>>,
> {
  constructor(
    private readonly client: OntologyClient,
    private readonly interfaceName: I,
    private readonly spec: Omit<Query, 'type'> & { type: I },
    private readonly linkTargets?: LinkTargetsMap,
    private readonly expr?: SetExpressionWire,
  ) {}

  private baseExpression(): SetExpressionWire {
    if (this.expr) return structuredClone(this.expr);
    const { limit: _limit, cursor: _cursor, select: _select, ...setQuery } = this.spec;
    return { op: 'query', query: structuredClone(setQuery) };
  }

  private withPredicate(
    nextWhere: Record<string, ScalarValue> | undefined,
    nextFilter: QueryPredicate | undefined,
  ): TypedInterfaceObjectSet<T, I> {
    if (this.expr) {
      const filterNode: SetExpressionWire = {
        op: 'query',
        query: {
          type: this.interfaceName,
          ...(nextWhere && Object.keys(nextWhere).length ? { where: nextWhere } : {}),
          ...(nextFilter ? { filter: nextFilter } : {}),
        },
      };
      return new TypedInterfaceObjectSet<T, I>(
        this.client,
        this.interfaceName,
        {
          type: this.interfaceName,
          ...(this.spec.limit !== undefined ? { limit: this.spec.limit } : {}),
          ...(this.spec.cursor !== undefined ? { cursor: this.spec.cursor } : {}),
        },
        this.linkTargets,
        { op: 'intersection', sets: [this.baseExpression(), filterNode] },
      );
    }
    const mergedWhere = nextWhere ? { ...(this.spec.where ?? {}), ...nextWhere } : this.spec.where;
    const mergedFilter = nextFilter
      ? combineQueryPredicates(this.spec.filter as QueryPredicate | undefined, nextFilter)
      : this.spec.filter;
    return new TypedInterfaceObjectSet<T, I>(
      this.client,
      this.interfaceName,
      {
        ...this.spec,
        ...(mergedWhere !== undefined ? { where: mergedWhere } : {}),
        ...(mergedFilter !== undefined ? { filter: mergedFilter } : {}),
      },
      this.linkTargets,
    );
  }

  where(
    where: WhereFor<T, I> | DefaultWhere<InterfacesOf<T>[I]['properties']> | TypedFilterExpression<InterfacesOf<T>[I]['properties']>,
  ): TypedInterfaceObjectSet<T, I> {
    const { where: nextWhere, filter: nextFilter } = splitWhereAndFilter(where as Record<string, unknown>);
    return this.withPredicate(nextWhere, nextFilter);
  }

  filter(filter: TypedFilterClause<InterfacesOf<T>[I]['properties']>): TypedInterfaceObjectSet<T, I> {
    const compiled = compileQueryFilter(filter as UntypedFilterClause);
    return this.withPredicate(undefined, compiled);
  }

  whereAnd(
    ...clauses: [readonly TypedFilterClause<InterfacesOf<T>[I]['properties']>[]] | TypedFilterClause<InterfacesOf<T>[I]['properties']>[]
  ): TypedInterfaceObjectSet<T, I> {
    return this.filter(filterAnd(...(clauses as [readonly UntypedFilterClause[]] | UntypedFilterClause[])));
  }

  whereOr(
    ...clauses: [readonly TypedFilterClause<InterfacesOf<T>[I]['properties']>[]] | TypedFilterClause<InterfacesOf<T>[I]['properties']>[]
  ): TypedInterfaceObjectSet<T, I> {
    return this.filter(filterOr(...(clauses as [readonly UntypedFilterClause[]] | UntypedFilterClause[])));
  }

  whereNot(clause: TypedFilterClause<InterfacesOf<T>[I]['properties']>): TypedInterfaceObjectSet<T, I> {
    return this.filter(filterNot(clause as UntypedFilterClause));
  }

  private assertComposable(operation: string): void {
    if (this.spec.orderBy !== undefined || this.spec.select !== undefined) {
      throw new Error(`orderBy() and select() cannot be combined with composed Interface ObjectSet ${operation}()`);
    }
  }

  orderBy(orderBy: NonNullable<Query['orderBy']>): TypedInterfaceObjectSet<T, I> {
    if (this.expr) {
      throw new Error('orderBy() is not supported on a composed TypedInterfaceObjectSet; order a root query or sort fetched items');
    }
    return new TypedInterfaceObjectSet(this.client, this.interfaceName, { ...this.spec, orderBy }, this.linkTargets, this.expr);
  }

  limit(limit: number): TypedInterfaceObjectSet<T, I> {
    return new TypedInterfaceObjectSet(this.client, this.interfaceName, { ...this.spec, limit }, this.linkTargets, this.expr);
  }

  cursor(cursor: string): TypedInterfaceObjectSet<T, I> {
    return new TypedInterfaceObjectSet(this.client, this.interfaceName, { ...this.spec, cursor }, this.linkTargets, this.expr);
  }

  /**
   * Polymorphically traverse an Interface link across ALL concrete implementing ObjectTypes (`{ link, as: Interface }`).
   */
  pivotTo<
    L extends Name<InterfaceLinksOf<InterfacesOf<T>[I]>>,
    Target extends string = InterfaceLinksOf<InterfacesOf<T>[I]>[L]['target'],
  >(
    link: L,
    options: { targetType?: Target; isInterfaceTarget?: boolean; frontierLimit?: number } = {},
  ): PivotedSetForTarget<T, Target> {
    this.assertComposable('pivotTo');
    const resolvedTarget = (options.targetType ?? this.linkTargets?.[this.interfaceName]?.[link] ?? '') as Target;
    const nextExpr = appendTraversalStep(
      this.baseExpression(),
      { link, as: this.interfaceName },
      options.frontierLimit,
    );
    const targetIsInterface = options.isInterfaceTarget
      ?? Boolean(resolvedTarget && this.linkTargets?.[resolvedTarget] && false);
    if (targetIsInterface) {
      return new TypedInterfaceObjectSet(
        this.client,
        resolvedTarget as unknown as Name<InterfacesOf<T>>,
        { type: resolvedTarget as unknown as Name<InterfacesOf<T>> },
        this.linkTargets,
        nextExpr,
      ) as unknown as PivotedSetForTarget<T, Target>;
    }
    return new TypedObjectSet(
      this.client,
      { type: resolvedTarget as unknown as Name<T['objects']> },
      this.linkTargets,
      nextExpr,
    ) as unknown as PivotedSetForTarget<T, Target>;
  }

  searchAround<
    L extends Name<InterfaceLinksOf<InterfacesOf<T>[I]>>,
    Target extends string = InterfaceLinksOf<InterfacesOf<T>[I]>[L]['target'],
  >(
    link: L,
    options: { targetType?: Target; isInterfaceTarget?: boolean; frontierLimit?: number } = {},
  ): PivotedSetForTarget<T, Target> {
    return this.pivotTo<L, Target>(link, options);
  }

  union(...others: TypedInterfaceObjectSet<T, I>[]): TypedInterfaceObjectSet<T, I> {
    if (!others.length) return this;
    this.assertComposable('union');
    for (const other of others) other.assertComposable('union');
    return new TypedInterfaceObjectSet<T, I>(
      this.client,
      this.interfaceName,
      { type: this.interfaceName },
      this.linkTargets,
      { op: 'union', sets: [this.baseExpression(), ...others.map(other => other.toExpression())] },
    );
  }

  intersect(...others: TypedInterfaceObjectSet<T, I>[]): TypedInterfaceObjectSet<T, I> {
    if (!others.length) return this;
    this.assertComposable('intersect');
    for (const other of others) other.assertComposable('intersect');
    return new TypedInterfaceObjectSet<T, I>(
      this.client,
      this.interfaceName,
      { type: this.interfaceName },
      this.linkTargets,
      { op: 'intersection', sets: [this.baseExpression(), ...others.map(other => other.toExpression())] },
    );
  }

  subtract(other: TypedInterfaceObjectSet<T, I>): TypedInterfaceObjectSet<T, I> {
    this.assertComposable('subtract');
    other.assertComposable('subtract');
    return new TypedInterfaceObjectSet<T, I>(
      this.client,
      this.interfaceName,
      { type: this.interfaceName },
      this.linkTargets,
      { op: 'difference', left: this.baseExpression(), right: other.toExpression() },
    );
  }

  toExpression(): SetExpressionWire {
    return this.baseExpression();
  }

  aggregate<
    M extends Record<string, SetMetricSpec<TypedPropertyName<InterfacesOf<T>[I]['properties']>>> = Record<
      string,
      SetMetricSpec<TypedPropertyName<InterfacesOf<T>[I]['properties']>>
    >,
  >(
    spec: {
      groupBy?: TypedPropertyName<InterfacesOf<T>[I]['properties']>[];
      metrics: M;
      scenarioId?: string;
    },
    options?: ServiceCallOptions,
  ): Promise<AggregateSetResult<M>> {
    return this.client.aggregateSet<M>(
      {
        set: this.baseExpression(),
        view: this.interfaceName,
        ...(spec.groupBy !== undefined ? { groupBy: spec.groupBy as string[] } : {}),
        metrics: spec.metrics as unknown as Record<string, SetMetricSpec>,
        ...(spec.scenarioId !== undefined ? { scenarioId: spec.scenarioId } : {}),
      } as Parameters<OntologyClient['aggregateSet']>[0] as never,
      options,
    );
  }

  async count(options?: QueryOptions): Promise<number> {
    const res = await this.client.aggregateSet(
      {
        set: this.baseExpression(),
        view: this.interfaceName,
        metrics: { count: { op: 'count' } },
        ...(options?.scenarioId !== undefined ? { scenarioId: options.scenarioId } : {}),
      },
      { signal: options?.signal, organization: options?.organization },
    );
    return res.items[0]?.metrics.count ?? 0;
  }

  /**
   * Execute a polymorphic Interface Action across every concrete object matching this Interface ObjectSet
   * (either live or inside a Scenario) in a single server-side call.
   */
  applyAction<A extends Name<InterfaceActionsOf<InterfacesOf<T>[I]>>>(
    action: A,
    parameters: PartialObjectRefFields<InterfaceActionsOf<InterfacesOf<T>[I]>[NoInfer<A>]>,
    requestId: string,
    options?: { scenarioId?: string; maxObjects?: number; organization?: string; signal?: AbortSignal },
  ): Promise<ExecuteInterfaceActionResult> {
    return this.client.executeInterfaceAction(
      {
        interface: this.interfaceName,
        action,
        set: this.baseExpression(),
        ...(options?.maxObjects !== undefined ? { maxObjects: options.maxObjects } : {}),
        parameters: parameters as Record<string, unknown>,
        requestId,
        ...(options?.scenarioId !== undefined ? { scenarioId: options.scenarioId } : {}),
      },
      { signal: options?.signal, organization: options?.organization },
    );
  }

  fetch(options?: QueryOptions): Promise<QueryResult<TypedObject<InterfacesOf<T>[I]['properties']>>> {
    if (!this.expr) {
      return this.client.query<TypedObject<InterfacesOf<T>[I]['properties']>>(this.spec, options);
    }
    return this.client.evaluateSet<TypedObject<InterfacesOf<T>[I]['properties']>>(
      {
        set: this.baseExpression(),
        view: this.interfaceName,
        ...(this.spec.limit !== undefined ? { limit: this.spec.limit } : {}),
        ...(this.spec.cursor !== undefined ? { cursor: this.spec.cursor } : {}),
        ...(options?.scenarioId !== undefined ? { scenarioId: options.scenarioId } : {}),
      },
      { signal: options?.signal, organization: options?.organization },
    );
  }

  async *pages(options?: QueryOptions): AsyncGenerator<QueryResult<TypedObject<InterfacesOf<T>[I]['properties']>>, void> {
    let cursor = this.spec.cursor;
    let checkpoint = cursor;
    let checkpointInterval = 1;
    let steps = 0;
    for (;;) {
      options?.signal?.throwIfAborted();
      const page = this.expr
        ? await this.client.evaluateSet<TypedObject<InterfacesOf<T>[I]['properties']>>(
            {
              set: this.baseExpression(),
              view: this.interfaceName,
              ...(this.spec.limit !== undefined ? { limit: this.spec.limit } : {}),
              ...(cursor !== undefined ? { cursor } : {}),
              ...(options?.scenarioId !== undefined ? { scenarioId: options.scenarioId } : {}),
            },
            { signal: options?.signal, organization: options?.organization },
          )
        : await this.client.query<TypedObject<InterfacesOf<T>[I]['properties']>>(
            cursor === undefined ? this.spec : { ...this.spec, cursor },
            options,
          );
      options?.signal?.throwIfAborted();
      const next = page.cursor;
      if (next) {
        if (next === cursor || next === checkpoint) throw new Error('Object Set pagination cursor did not advance');
        if (++steps === checkpointInterval) {
          checkpoint = next;
          checkpointInterval *= 2;
          steps = 0;
        }
      }
      yield page;
      if (!next) return;
      cursor = next;
    }
  }

  async *iterate(options?: QueryOptions): AsyncGenerator<TypedObject<InterfacesOf<T>[I]['properties']>, void> {
    for await (const page of this.pages(options)) {
      for (const item of page.items) {
        options?.signal?.throwIfAborted();
        yield item;
      }
    }
  }

  async all({
    maxObjects = 1000,
    maxBytes = 4 * 1024 * 1024,
    ...options
  }: TypedObjectSetAllOptions = {}): Promise<TypedObject<InterfacesOf<T>[I]['properties']>[]> {
    if (!Number.isSafeInteger(maxObjects) || maxObjects < 0) throw new RangeError('maxObjects must be a non-negative safe integer');
    if (!Number.isSafeInteger(maxBytes) || maxBytes < 2) throw new RangeError('maxBytes must be a safe integer of at least 2');
    const items: TypedObject<InterfacesOf<T>[I]['properties']>[] = [];
    const encoder = new TextEncoder();
    let bytes = 2;
    for await (const item of this.iterate(options)) {
      const count = items.length + 1;
      if (count > maxObjects) throw new TypedObjectSetBudgetError('maxObjects', maxObjects, count);
      bytes += encoder.encode(JSON.stringify(item)).byteLength + (items.length ? 1 : 0);
      if (bytes > maxBytes) throw new TypedObjectSetBudgetError('maxBytes', maxBytes, bytes);
      items.push(item);
    }
    return items;
  }
}

export type LinkTargetsMap = {
  readonly [source: string]: { readonly [link: string]: string | undefined } | undefined;
};

export interface TypedOntologyClientOptions {
  readonly linkTargets?: LinkTargetsMap;
}

function resolveLinkTargets(
  input?: LinkTargetsMap | TypedOntologyClientOptions,
): LinkTargetsMap | undefined {
  if (!input || typeof input !== 'object') return undefined;
  if ('linkTargets' in input && input.linkTargets && typeof input.linkTargets === 'object') {
    const candidate = input.linkTargets as Record<string, unknown>;
    const values = Object.values(candidate);
    if (values.length === 0 || values.every(value => value !== null && typeof value === 'object')) {
      return candidate as LinkTargetsMap;
    }
  }
  return input as LinkTargetsMap;
}

type FollowQueryOptional<T extends OntologyBindings, Target extends Name<T['objects']>> =
  Omit<Query, 'type' | 'from' | 'where' | 'filter'> & {
    type?: Target;
    as?: string;
    where?: WhereFor<T, Target> | TypedFilterExpression<T['objects'][Target]>;
    filter?: TypedFilterClause<T['objects'][Target]>;
  };

type FollowQueryRequired<T extends OntologyBindings, Target extends Name<T['objects']>> =
  Omit<Query, 'type' | 'from' | 'where' | 'filter'> & {
    type: Target;
    as?: string;
    where?: WhereFor<T, Target> | TypedFilterExpression<T['objects'][Target]>;
    filter?: TypedFilterClause<T['objects'][Target]>;
  };

/** A TypeScript view of the existing client, parameterized by a published definition's generated types. */
export interface TypedOntologyClient<
  T extends OntologyBindings,
  HasTargets extends boolean = false,
> {
  query<K extends Name<T['objects']>>(
    query: Omit<Query, 'type' | 'where' | 'filter'> & {
      type: K;
      where?: WhereFor<T, K> | TypedFilterExpression<T['objects'][K]>;
      filter?: TypedFilterClause<T['objects'][K]>;
    },
    options?: QueryOptions,
  ): Promise<QueryResult<TypedObject<T['objects'][K]>>>;

  objectSet<K extends Name<T['objects']>>(type: K): TypedObjectSet<T, K>;

  objectSetFromRefs<K extends Name<T['objects']>>(type: K, refs: readonly ObjectRef[]): TypedObjectSet<T, K>;

  savedObjectSet<K extends Name<T['objects']>>(type: K, savedSetId: string): TypedObjectSet<T, K>;

  interfaceSet<I extends Name<InterfacesOf<T>>>(interfaceName: I): TypedInterfaceObjectSet<T, I>;

  follow<
    K extends Name<T['objects']>,
    L extends Name<LinksOf<T, K>>,
    Target extends Name<T['objects']> = Extract<LinksOf<T, K>[L]['target'], Name<T['objects']>>,
  >(
    from: { type: K; id: string },
    link: L,
    ...args: HasTargets extends true
      ? [query?: FollowQueryOptional<T, Target>, options?: QueryOptions]
      : [query: FollowQueryRequired<T, Target>, options?: QueryOptions]
  ): Promise<QueryResult<TypedObject<T['objects'][Target]>>>;

  queryInterface<I extends Name<InterfacesOf<T>>>(
    query: Omit<Query, 'type' | 'where' | 'filter'> & {
      type: I;
      where?: WhereFor<T, I> | DefaultWhere<InterfacesOf<T>[I]['properties']> | TypedFilterExpression<InterfacesOf<T>[I]['properties']>;
      filter?: TypedFilterClause<InterfacesOf<T>[I]['properties']>;
    },
    options?: QueryOptions,
  ): Promise<QueryResult<TypedObject<InterfacesOf<T>[I]['properties']>>>;

  applyInterfaceAction<
    I extends Name<InterfacesOf<T>>,
    A extends Name<InterfaceActionsOf<InterfacesOf<T>[I]>>,
  >(
    target: InterfaceActionTarget<T, I, A>,
    input: PartialObjectRefFields<InterfaceActionsOf<InterfacesOf<T>[I]>[NoInfer<A>]>,
    requestId: string,
    options?: Parameters<OntologyClient['apply']>[1],
  ): Promise<ObjectRef>;

  executeInterfaceAction<
    I extends Name<InterfacesOf<T>>,
    A extends Name<InterfaceActionsOf<InterfacesOf<T>[I]>>,
  >(
    interfaceName: I,
    action: A,
    target: { object: ObjectRef } | { objects: ObjectRef[] } | { set: SetExpressionWire; maxObjects?: number },
    parameters: PartialObjectRefFields<InterfaceActionsOf<InterfacesOf<T>[I]>[NoInfer<A>]>,
    requestId: string,
    options?: { scenarioId?: string; organization?: string; signal?: AbortSignal },
  ): Promise<ExecuteInterfaceActionResult>;

  evaluate<K extends Name<T['functions']>>(
    name: K,
    input: T['functions'][NoInfer<K>]['input'],
    options?: QueryOptions,
  ): Promise<T['functions'][K]['result']>;

  apply<K extends Name<T['actions']>>(
    action: K,
    input: T['actions'][NoInfer<K>],
    requestId: string,
    options?: Parameters<OntologyClient['apply']>[1],
  ): Promise<ObjectRef>;

  validateAction<K extends Name<T['actions']>>(
    action: K,
    input: T['actions'][NoInfer<K>],
    options?: { scenarioId?: string; signal?: AbortSignal },
  ): ReturnType<OntologyClient['validateAction']>;

  applyActionBatch(
    actions: BatchAction<T>[],
    signal?: AbortSignal,
  ): ReturnType<OntologyClient['applyActionBatch']>;

  analyzeScenarioImpact(
    input: ScenarioImpactAnalysisInput,
    options?: ServiceCallOptions,
  ): Promise<ScenarioImpactAnalysis>;

  compareScenarios(
    input: ScenarioComparisonInput,
    options?: ServiceCallOptions,
  ): Promise<ScenarioComparison>;
}

export interface TypedOntologyClientConstructor {
  new <T extends OntologyBindings>(
    client: OntologyClient,
    linkTargets: { readonly linkTargets: LinkTargetsMap } | LinkTargetsMap,
  ): TypedOntologyClient<T, true>;
  new <T extends OntologyBindings>(
    client: OntologyClient,
    options?: TypedOntologyClientOptions,
  ): TypedOntologyClient<T, false>;
  readonly prototype: TypedOntologyClient<OntologyBindings, boolean>;
}

class TypedOntologyClientImpl<T extends OntologyBindings> {
  private readonly linkTargets?: LinkTargetsMap;

  constructor(
    private readonly client: OntologyClient,
    linkTargetsOrOptions?: LinkTargetsMap | TypedOntologyClientOptions,
  ) {
    this.linkTargets = resolveLinkTargets(linkTargetsOrOptions);
  }

  query<K extends Name<T['objects']>>(
    query: Omit<Query, 'type' | 'where' | 'filter'> & {
      type: K;
      where?: WhereFor<T, K> | TypedFilterExpression<T['objects'][K]>;
      filter?: TypedFilterClause<T['objects'][K]>;
    },
    options?: QueryOptions,
  ) {
    return this.client.query<TypedObject<T['objects'][K]>>(normalizeTypedQuery(query as Record<string, unknown>), options);
  }

  objectSet<K extends Name<T['objects']>>(type: K): TypedObjectSet<T, K> {
    return new TypedObjectSet<T, K>(this.client, { type }, this.linkTargets);
  }

  objectSetFromRefs<K extends Name<T['objects']>>(type: K, refs: readonly ObjectRef[]): TypedObjectSet<T, K> {
    return new TypedObjectSet<T, K>(
      this.client,
      { type },
      this.linkTargets,
      { op: 'refs', objects: refs.map(ref => ({ type: ref.type, id: ref.id })) },
    );
  }

  savedObjectSet<K extends Name<T['objects']>>(type: K, savedSetId: string): TypedObjectSet<T, K> {
    return new TypedObjectSet<T, K>(
      this.client,
      { type },
      this.linkTargets,
      { op: 'saved', id: savedSetId },
    );
  }

  interfaceSet<I extends Name<InterfacesOf<T>>>(interfaceName: I): TypedInterfaceObjectSet<T, I> {
    return new TypedInterfaceObjectSet<T, I>(this.client, interfaceName, { type: interfaceName }, this.linkTargets);
  }

  follow<
    K extends Name<T['objects']>,
    L extends Name<LinksOf<T, K>>,
    Target extends Name<T['objects']> = Extract<LinksOf<T, K>[L]['target'], Name<T['objects']>>,
  >(
    from: { type: K; id: string },
    link: L,
    query: FollowQueryOptional<T, Target> = {},
    options?: QueryOptions,
  ): Promise<QueryResult<TypedObject<T['objects'][Target]>>> {
    const targetType = query.type ?? this.linkTargets?.[from.type]?.[link];
    if (!targetType) throw new Error(`Target type is required to follow ${from.type}.${link}`);
    const { type: _type, as, ...rest } = query;
    return this.client.query<TypedObject<T['objects'][Target]>>(
      normalizeTypedQuery({ ...rest, type: targetType, from: { object: from, link, ...(as ? { as } : {}) } }),
      options,
    );
  }

  queryInterface<I extends Name<InterfacesOf<T>>>(
    query: Omit<Query, 'type' | 'where' | 'filter'> & {
      type: I;
      where?: WhereFor<T, I> | DefaultWhere<InterfacesOf<T>[I]['properties']> | TypedFilterExpression<InterfacesOf<T>[I]['properties']>;
      filter?: TypedFilterClause<InterfacesOf<T>[I]['properties']>;
    },
    options?: QueryOptions,
  ): Promise<QueryResult<TypedObject<InterfacesOf<T>[I]['properties']>>> {
    return this.client.query<TypedObject<InterfacesOf<T>[I]['properties']>>(
      normalizeTypedQuery(query as Record<string, unknown>),
      options,
    );
  }

  applyInterfaceAction<
    I extends Name<InterfacesOf<T>>,
    A extends Name<InterfaceActionsOf<InterfacesOf<T>[I]>>,
  >(
    target: InterfaceActionTarget<T, I, A>,
    input: PartialObjectRefFields<InterfaceActionsOf<InterfacesOf<T>[I]>[NoInfer<A>]>,
    requestId: string,
    options?: Parameters<OntologyClient['apply']>[1],
  ) {
    return this.client.apply(
      { interface: target as { type: string; action: string; object?: ObjectRef; implementation?: string }, input: input as Record<string, unknown>, requestId },
      options,
    );
  }

  executeInterfaceAction<
    I extends Name<InterfacesOf<T>>,
    A extends Name<InterfaceActionsOf<InterfacesOf<T>[I]>>,
  >(
    interfaceName: I,
    action: A,
    target: { object: ObjectRef } | { objects: ObjectRef[] } | { set: SetExpressionWire; maxObjects?: number },
    parameters: PartialObjectRefFields<InterfaceActionsOf<InterfacesOf<T>[I]>[NoInfer<A>]>,
    requestId: string,
    options?: { scenarioId?: string; organization?: string; signal?: AbortSignal },
  ) {
    return this.client.executeInterfaceAction(
      {
        interface: interfaceName,
        action,
        ...target,
        parameters: parameters as Record<string, unknown>,
        requestId,
        ...(options?.scenarioId !== undefined ? { scenarioId: options.scenarioId } : {}),
      },
      { signal: options?.signal, organization: options?.organization },
    );
  }

  evaluate<K extends Name<T['functions']>>(name: K, input: T['functions'][NoInfer<K>]['input'], options?: QueryOptions) {
    return this.client.evaluate<T['functions'][K]['result']>(name, input, options);
  }

  apply<K extends Name<T['actions']>>(action: K, input: T['actions'][NoInfer<K>], requestId: string,
    options?: Parameters<OntologyClient['apply']>[1]) {
    return this.client.apply({ action, input, requestId }, options);
  }

  validateAction<K extends Name<T['actions']>>(action: K, input: T['actions'][NoInfer<K>],
    options: { scenarioId?: string; signal?: AbortSignal } = {}) {
    return this.client.validateAction({ action, input, scenarioId: options.scenarioId }, options.signal);
  }

  applyActionBatch(actions: BatchAction<T>[], signal?: AbortSignal) {
    return this.client.applyActionBatch({ actions: actions as Parameters<OntologyClient['applyActionBatch']>[0]['actions'] }, signal);
  }

  analyzeScenarioImpact(input: ScenarioImpactAnalysisInput, options?: ServiceCallOptions) {
    return this.client.analyzeScenarioImpact(input, options);
  }

  compareScenarios(input: ScenarioComparisonInput, options?: ServiceCallOptions) {
    return this.client.compareScenarios(input, options);
  }
}

export const TypedOntologyClient: TypedOntologyClientConstructor =
  TypedOntologyClientImpl as unknown as TypedOntologyClientConstructor;
