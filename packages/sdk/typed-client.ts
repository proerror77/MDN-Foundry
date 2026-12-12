import type { ObjectRef } from '../ontology/schema.js';
import type { OntologyClient, QueryResult } from './client.js';

export type ScalarValue = string | number | boolean | null;

export type LinkBinding = {
  link: string;
  target: string;
  cardinality: 'one' | 'many';
  direction: 'forward' | 'reverse';
};

export type InterfaceBinding = {
  properties: Record<string, unknown>;
  actions?: Record<string, Record<string, unknown>>;
  links?: Record<string, { target: string; cardinality: 'one' | 'many' }>;
};

export type OntologyBindings = {
  objects: Record<string, Record<string, unknown>>;
  actions: Record<string, Record<string, unknown>>;
  functions: Record<string, { input: Record<string, unknown>; result: unknown }>;
  interfaces?: Record<string, InterfaceBinding>;
  links?: Record<string, Record<string, LinkBinding>>;
  where?: Record<string, Record<string, ScalarValue | undefined>>;
};

type Name<T> = Extract<keyof T, string>;
type BatchAction<Actions> = {
  [K in Name<Actions>]: { action: K; input: Actions[K]; requestId: string };
}[Name<Actions>];
type Query = Parameters<OntologyClient['query']>[0];
type QueryOptions = Parameters<OntologyClient['query']>[1];

export type TypedObjectSetAllOptions = NonNullable<QueryOptions> & {
  /** Maximum total objects. Defaults to 1,000. */
  maxObjects?: number;
  /** Maximum UTF-8 bytes of the serialized result array. Defaults to 4 MiB. */
  maxBytes?: number;
};

export class TypedObjectSetBudgetError extends Error {
  constructor(
    readonly budget: 'maxObjects' | 'maxBytes',
    readonly limit: number,
    readonly attempted: number,
  ) {
    super(`Object Set all() exceeded ${budget} (${attempted} > ${limit}). Use pages() or iterate() for incremental reads.`);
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
        : Record<string, ScalarValue>
    : K extends keyof T['objects']
      ? DefaultWhere<T['objects'][K]>
      : Record<string, ScalarValue>;

type InterfacesOf<T extends OntologyBindings> =
  T['interfaces'] extends Record<string, InterfaceBinding> ? T['interfaces'] : Record<string, never>;

type InterfaceActionsOf<I> =
  I extends { actions: infer A extends Record<string, Record<string, unknown>> } ? A : Record<string, never>;

type LinksOf<T extends OntologyBindings, K extends string> =
  T['links'] extends Record<string, Record<string, LinkBinding>>
    ? K extends keyof T['links']
      ? T['links'][K]
      : Record<string, never>
    : Record<string, never>;

type InterfaceActionTarget<T extends OntologyBindings, I extends string, A extends string> =
  ({ object: ObjectRef } | { implementation: Name<T['objects']> }) & { type: I; action: A };

/** Fluent, immutable typed ObjectSet query builder over OntologyClient.query(). */
export class TypedObjectSet<T extends OntologyBindings, K extends Name<T['objects']>> {
  constructor(
    private readonly client: OntologyClient,
    private readonly spec: Omit<Query, 'type'> & { type: K },
  ) {}

  where(where: WhereFor<T, K>): TypedObjectSet<T, K> {
    const merged: Record<string, ScalarValue> = { ...(this.spec.where ?? {}) };
    for (const [key, value] of Object.entries(where as Record<string, ScalarValue | undefined>)) {
      if (value !== undefined) merged[key] = value;
    }
    return new TypedObjectSet(this.client, { ...this.spec, where: merged });
  }

  filter(filter: NonNullable<Query['filter']>): TypedObjectSet<T, K> {
    return new TypedObjectSet(this.client, { ...this.spec, filter });
  }

  orderBy(orderBy: NonNullable<Query['orderBy']>): TypedObjectSet<T, K> {
    return new TypedObjectSet(this.client, { ...this.spec, orderBy });
  }

  select(select: (Name<T['objects'][K]> | (string & {}))[]): TypedObjectSet<T, K> {
    return new TypedObjectSet(this.client, { ...this.spec, select });
  }

  limit(limit: number): TypedObjectSet<T, K> {
    return new TypedObjectSet(this.client, { ...this.spec, limit });
  }

  cursor(cursor: string): TypedObjectSet<T, K> {
    return new TypedObjectSet(this.client, { ...this.spec, cursor });
  }

  from(object: ObjectRef, link: string, as?: string): TypedObjectSet<T, K> {
    return new TypedObjectSet(this.client, {
      ...this.spec,
      from: { object, link, ...(as ? { as } : {}) },
    });
  }

  fetch(options?: QueryOptions): Promise<QueryResult<TypedObject<T['objects'][K]>>> {
    return this.client.query<TypedObject<T['objects'][K]>>(this.spec, options);
  }

  /** Yield each page on demand, including empty pages with a continuation cursor. */
  async *pages(options?: QueryOptions): AsyncGenerator<QueryResult<TypedObject<T['objects'][K]>>, void> {
    let cursor = this.spec.cursor;
    let checkpoint = cursor;
    let checkpointInterval = 1;
    let steps = 0;
    for (;;) {
      options?.signal?.throwIfAborted();
      const page = await this.client.query<TypedObject<T['objects'][K]>>(
        cursor === undefined ? this.spec : { ...this.spec, cursor },
        options,
      );
      options?.signal?.throwIfAborted();
      const next = page.cursor;
      if (next) {
        // Brent's cycle detection retains one checkpoint as the cursor chain grows.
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
    let bytes = 2; // The JSON array brackets.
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
  Omit<Query, 'type' | 'from' | 'where'> & { type?: Target; as?: string; where?: WhereFor<T, Target> };

type FollowQueryRequired<T extends OntologyBindings, Target extends Name<T['objects']>> =
  Omit<Query, 'type' | 'from' | 'where'> & { type: Target; as?: string; where?: WhereFor<T, Target> };

/** A TypeScript view of the existing client, parameterized by a published definition's generated types. */
export interface TypedOntologyClient<
  T extends OntologyBindings,
  HasTargets extends boolean = false,
> {
  query<K extends Name<T['objects']>>(
    query: Omit<Query, 'type' | 'where'> & { type: K; where?: WhereFor<T, K> },
    options?: QueryOptions,
  ): Promise<QueryResult<TypedObject<T['objects'][K]>>>;

  objectSet<K extends Name<T['objects']>>(type: K): TypedObjectSet<T, K>;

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
    query: Omit<Query, 'type' | 'where'> & { type: I; where?: WhereFor<T, I> | DefaultWhere<InterfacesOf<T>[I]['properties']> },
    options?: QueryOptions,
  ): Promise<QueryResult<TypedObject<InterfacesOf<T>[I]['properties']>>>;

  applyInterfaceAction<
    I extends Name<InterfacesOf<T>>,
    A extends Name<InterfaceActionsOf<InterfacesOf<T>[I]>>,
  >(
    target: InterfaceActionTarget<T, I, A>,
    input: InterfaceActionsOf<InterfacesOf<T>[I]>[NoInfer<A>],
    requestId: string,
    options?: Parameters<OntologyClient['apply']>[1],
  ): Promise<ObjectRef>;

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
    actions: BatchAction<T['actions']>[],
    signal?: AbortSignal,
  ): ReturnType<OntologyClient['applyActionBatch']>;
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
    query: Omit<Query, 'type' | 'where'> & { type: K; where?: WhereFor<T, K> },
    options?: QueryOptions,
  ) {
    return this.client.query<TypedObject<T['objects'][K]>>(query as Query, options);
  }

  objectSet<K extends Name<T['objects']>>(type: K): TypedObjectSet<T, K> {
    return new TypedObjectSet<T, K>(this.client, { type });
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
      { ...rest, type: targetType, from: { object: from, link, ...(as ? { as } : {}) } } as Query,
      options,
    );
  }

  queryInterface<I extends Name<InterfacesOf<T>>>(
    query: Omit<Query, 'type' | 'where'> & { type: I; where?: WhereFor<T, I> | DefaultWhere<InterfacesOf<T>[I]['properties']> },
    options?: QueryOptions,
  ): Promise<QueryResult<TypedObject<InterfacesOf<T>[I]['properties']>>> {
    return this.client.query<TypedObject<InterfacesOf<T>[I]['properties']>>(query as Query, options);
  }

  applyInterfaceAction<
    I extends Name<InterfacesOf<T>>,
    A extends Name<InterfaceActionsOf<InterfacesOf<T>[I]>>,
  >(
    target: InterfaceActionTarget<T, I, A>,
    input: InterfaceActionsOf<InterfacesOf<T>[I]>[NoInfer<A>],
    requestId: string,
    options?: Parameters<OntologyClient['apply']>[1],
  ) {
    return this.client.apply({ interface: target, input, requestId }, options);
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

  applyActionBatch(actions: BatchAction<T['actions']>[], signal?: AbortSignal) {
    return this.client.applyActionBatch({ actions }, signal);
  }
}

export const TypedOntologyClient: TypedOntologyClientConstructor =
  TypedOntologyClientImpl as unknown as TypedOntologyClientConstructor;
