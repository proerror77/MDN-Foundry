import { timeSeriesSchema, timeSeriesWindows } from '../ontology/time-series.js';
import { Conflict, digest } from '../core/identity.js';
import { validator } from '../ontology/model.js';
import type { DerivedExpression, ObjectData, ObjectRef } from '../ontology/schema.js';
import type { Objects } from './objects.js';
import { nestedValue } from './query-filter.js';
import { capturingDecisionReads } from './decision-evidence.js';

/** Minimal graph surface required by `DerivedProperties` (implemented by `Objects` and historical `asOf` adapters). */
export interface DerivedGraph {
  readonly model: Objects['model'];
  readStored(ref: ObjectRef): Promise<ObjectData>;
  propertyVisible(ref: ObjectRef, name: string): Promise<boolean>;
  propertyVisibility(items: readonly { ref: ObjectRef; names: readonly string[] }[]): Promise<Map<string, boolean>>;
  linkedTargets(
    sources: readonly ObjectRef[],
    link: string,
    as?: string,
    linkedFields?: readonly string[],
  ): Promise<Map<string, ObjectData[]> | undefined>;
  queryStored(input: {
    type: string;
    from: { object: ObjectRef; link: string; as?: string };
    limit: number;
    cursor?: string;
  }): Promise<{ items: ObjectData[]; cursor?: string }>;
  observeLinkedProperty(type: string, property: string, objects: readonly ObjectData[]): void;
}

/** One evaluation shares authorized reads and detects cycles across linked and local properties. */
export class DerivedProperties {
  private readonly objects = new Map<string, ObjectData>();
  private readonly values = new Map<string, unknown>();
  private readonly visibility = new Map<string, boolean>();
  private readonly linked = new Map<string, ObjectData[]>();
  private operations = 0;
  // Counts never stand in for objects. Other expressions on the same graph still need full stored reads.
  private readonly counts = new Map<string, number>();
  constructor(
    private readonly graph: DerivedGraph,
    private readonly linkedCounts?: (sources: readonly ObjectRef[], link: string) => Promise<Map<string, number> | undefined>,
  ) {}
  private linkKey(ref: ObjectRef, step: { link: string; as?: string }) { return digest([ref, step.link, step.as ?? null]); }
  /**
   * Reads ahead what these objects' derived properties need, in a few statements instead of a few per object:
   * the visibility of each derived property, and each linked step for all objects together. Evaluation then
   * uses these reads and falls back to its per-object reads for anything they do not cover.
   */
  async prefetch(objects: readonly ObjectData[]) {
    // Recorded decision evidence names each per-object read, so it keeps them.
    if (!objects.length || capturingDecisionReads()) return;
    const derivedOf = (type: string) => Object.entries(this.graph.model.object(type).properties).filter(([, property]) => property.derived);
    const pending = objects.filter(object => derivedOf(object.ref.type).length);
    if (!pending.length) return;
    for (const object of pending) this.objects.set(digest(object.ref), object);
    for (const [key, allowed] of await this.graph.propertyVisibility(pending.map(object =>
      ({ ref: object.ref, names: derivedOf(object.ref.type).map(([name]) => name) })))) this.visibility.set(key, allowed);
    const paths = new Map<string, { type: string; path: { link: string; as?: string }[]; fields: Set<string>; countField?: string }>();
    const collect = (type: string, expression: DerivedExpression, field?: string) => {
      if (expression.op === 'linked') {
        const key = digest([type, expression.path]);
        let entry = paths.get(key);
        if (entry) {
          // A mixed or repeated path keeps the normal evaluator for every use.
          entry.countField = undefined;
        } else {
          const countField = expression.aggregate === 'count' && !expression.property && !('where' in expression)
            && !('filter' in expression) && expression.path.length === 1 && !expression.path[0]?.as ? field : undefined;
          entry = { type, path: expression.path, fields: new Set(), countField };
          paths.set(key, entry);
        }
        if (expression.property) entry.fields.add(expression.property);
      } else if ('left' in expression) { collect(type, expression.left); collect(type, expression.right); }
    };
    for (const type of new Set(pending.map(object => object.ref.type)))
      for (const [name, property] of derivedOf(type)) collect(type, property.derived!, name);
    // A prefetched first hop can also feed a longer path whose expression is
    // masked. Keep the original fallback for derived targets in mixed plans.
    const singleHop = [...paths.values()].every(({ path }) => path.length === 1);
    for (const { type, path, fields, countField } of paths.values()) {
      let frontier = pending.filter(object => object.ref.type === type).map(object => object.ref);
      for (let stepIndex = 0; stepIndex < path.length; stepIndex++) {
        const step = path[stepIndex]!;
        const stepFields = stepIndex === path.length - 1 ? [...fields] : [];
        const unseen = frontier.filter(ref => !this.linked.has(this.linkKey(ref, step)));
        if (unseen.length) {
          if (!singleHop && stepFields.length) {
            const target = this.graph.model.navigation(unseen[0]!.type, step.link, step.as).target;
            if (this.graph.model.objects.has(target) && derivedOf(target).length) break;
          }
          const targets = await this.graph.linkedTargets(unseen, step.link, step.as, stepFields);
          if (!targets) {
            if (countField && !fields.size && this.linkedCounts) {
              const visible = unseen.filter(ref => this.visibility.get(digest([ref, countField])) === true);
              const counts = visible.length && await this.linkedCounts(visible, step.link);
              if (counts) for (const ref of visible) {
                const count = counts.get(digest({ type: ref.type, id: ref.id }));
                if (count !== undefined) this.counts.set(digest([ref, countField]), count);
              }
            }
            break;
          }
          for (const ref of unseen) {
            const items = targets.get(digest({ type: ref.type, id: ref.id })) ?? [];
            this.linked.set(this.linkKey(ref, step), items);
            for (const item of items) this.objects.set(digest(item.ref), item);
          }
        }
        const next = new Map<string, ObjectRef>();
        for (const ref of frontier) for (const item of this.linked.get(this.linkKey(ref, step)) ?? []) next.set(digest(item.ref), item.ref);
        if (next.size > 10000) break;
        frontier = [...next.values()];
      }
    }
  }
  private consume(cost = 1) {
    if ((this.operations += cost) > 50000) throw new Conflict('Derived property evaluation exceeds its work limit');
  }
  async enrich(object: ObjectData): Promise<ObjectData> {
    this.objects.set(digest(object.ref), object);
    const properties = { ...object.properties };
    for (const [name, definition] of Object.entries(this.graph.model.object(object.ref.type).properties)) {
      if (definition.derived) properties[name] = await this.field(object.ref, name, new Set());
    }
    return { ...object, properties };
  }
  private async base(ref: ObjectRef) {
    const key = digest(ref);
    if (!this.objects.has(key)) {
      this.consume();
      this.objects.set(key, await this.graph.readStored(ref));
    }
    return this.objects.get(key)!;
  }
  private async field(ref: ObjectRef, path: string, stack: Set<string>): Promise<unknown> {
    this.graph.model.propertyPath(ref.type, path);
    const [name, ...nested] = path.split('.'),
      definition = this.graph.model.object(ref.type).properties[name!];
    if (!definition) throw new Conflict('Derived expression references an unknown property');
    const object = await this.base(ref);
    if (!definition.derived) return nestedValue(object.properties, path);
    const key = digest([ref, name]);
    if (stack.has(key) || stack.size >= 16)
      throw new Conflict('Derived property dependency cycle or depth limit');
    if (!this.values.has(key)) {
      this.consume();
      const allowed = this.visibility.get(key) ?? await this.graph.propertyVisible(ref, name!);
      const count = this.counts.get(key);
      // Charge the same expression and logical pages as the per-source evaluator, including an empty page.
      if (allowed && count !== undefined) this.consume(1 + Math.max(1, Math.ceil(count / 100)));
      const value = !allowed ? null : count ?? await this.calculate(ref, definition.derived, new Set([...stack, key]), 0);
      this.values.set(key, value === null ? null : validator(definition.schema).parse(value));
    }
    const value = this.values.get(key);
    return nested.length ? nestedValue({ value }, 'value.' + nested.join('.')) : value;
  }
  private async calculate(
    ref: ObjectRef,
    expression: DerivedExpression,
    stack: Set<string>,
    depth: number,
  ): Promise<unknown> {
    this.consume();
    if (depth > 16) throw new Conflict('Derived arithmetic exceeds its depth limit');
    if (expression.op === 'literal') return expression.value;
    if (expression.op === 'property') return this.field(ref, expression.property, stack);
    if (expression.op === 'timeseries') {
      const input = await this.field(ref, expression.property, stack);
      if (input === null || input === undefined) return null;
      return timeSeriesWindows(timeSeriesSchema.parse(input), expression.window, expression.aggregate);
    }
    if (expression.op === 'linked') {
      let current = new Map([[digest(ref), await this.base(ref)]]);
      let targetType = ref.type;
      let queriedLastStep = false;
      for (let i = 0; i < expression.path.length; i++) {
        const step = expression.path[i]!;
        targetType = this.graph.model.navigation(targetType, step.link, step.as).target;
        if (i === expression.path.length - 1 && current.size > 0) queriedLastStep = true;
        const next = new Map<string, ObjectData>();
        for (const source of current.values()) {
          const prefetched = this.linked.get(this.linkKey(source.ref, step));
          if (prefetched) {
            this.consume();
            for (const object of prefetched) {
              next.set(digest(object.ref), object);
              this.objects.set(digest(object.ref), object);
            }
            if (next.size > 10000) throw new Conflict('Derived relationship exceeds 10000 objects');
            continue;
          }
          const nav = this.graph.model.navigation(source.ref.type, step.link, step.as);
          let cursor: string | undefined;
          do {
            this.consume();
            const page = await this.graph.queryStored({
              type: nav.target,
              from: { object: source.ref, link: step.link, as: step.as },
              limit: 100,
              cursor,
            });
            for (const object of page.items) {
              next.set(digest(object.ref), object);
              this.objects.set(digest(object.ref), object);
            }
            if (next.size > 10000) throw new Conflict('Derived relationship exceeds 10000 objects');
            cursor = page.cursor;
          } while (cursor);
        }
        current = next;
      }
      if (expression.property && queriedLastStep) {
        this.graph.observeLinkedProperty(targetType, expression.property, [...current.values()]);
      }
      if (expression.aggregate === 'count') return current.size;
      if (!expression.property) throw new Conflict('Linked value aggregation requires a property');
      const values = await Promise.all(
        [...current.values()].map((object) => this.field(object.ref, expression.property!, stack)),
      );
      if (expression.aggregate === 'select') {
        if (values.length > 1) throw new Conflict('Derived select requires at most one linked object');
        return values[0] ?? null;
      }
      const present = values.filter((value) => value !== null);
      if (!present.length) return null;
      if (present.some((value) => typeof value !== 'number' || !Number.isFinite(value)))
        throw new Conflict('Derived aggregation requires finite numeric values');
      const numbers = present as number[];
      if (expression.aggregate === 'min') return Math.min(...numbers);
      if (expression.aggregate === 'max') return Math.max(...numbers);
      const total = numbers.reduce((sum, value) => sum + value, 0);
      const result = expression.aggregate === 'avg' ? total / numbers.length : total;
      if (!Number.isFinite(result)) throw new Conflict('Derived aggregation overflow');
      return result;
    }
    const [left, right] = await Promise.all([
      this.calculate(ref, expression.left, stack, depth + 1),
      this.calculate(ref, expression.right, stack, depth + 1),
    ]);
    if (left === null || right === null) return null;
    if (typeof left !== 'number' || typeof right !== 'number')
      throw new Conflict('Derived arithmetic requires numbers');
    if (expression.op === 'divide' && right === 0) return null;
    const value =
      expression.op === 'add'
        ? left + right
        : expression.op === 'subtract'
          ? left - right
          : expression.op === 'multiply'
            ? left * right
            : left / right;
    if (!Number.isFinite(value)) throw new Conflict('Derived arithmetic overflow');
    return value;
  }
}
