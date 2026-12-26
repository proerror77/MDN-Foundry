import type { validator, Ontology } from './model.js';
import { fieldSchema, propertyPathSchema, valueKinds } from './property-path.js';
import { isDerivedFilterPredicate, type DerivedExpression, type DerivedFilterPredicate } from './schema.js';
import { timeSeriesFormat } from './time-series.js';

const isSchemaObject = (value: unknown): value is Record<string, unknown> =>
  value !== null && typeof value === 'object' && !Array.isArray(value);

function isNullOnlySchema(schema: Record<string, unknown>): boolean {
  const kinds = valueKinds(schema);
  return kinds.length === 1 && kinds[0] === 'null';
}

function isTimeSeriesSchema(schema: Record<string, unknown>): boolean {
  if (schema.format === timeSeriesFormat) return true;
  if (
    Array.isArray(schema.allOf) &&
    schema.allOf.some((branch) => isSchemaObject(branch) && isTimeSeriesSchema(branch))
  ) {
    return true;
  }
  for (const op of ['anyOf', 'oneOf'] as const) {
    const branches = schema[op];
    if (!Array.isArray(branches) || !branches.length) continue;
    const nonNull = branches.filter((branch) => !isSchemaObject(branch) || !isNullOnlySchema(branch));
    if (nonNull.length > 0 && nonNull.every((branch) => isSchemaObject(branch) && isTimeSeriesSchema(branch))) {
      return true;
    }
  }
  return false;
}

/** Check concrete and interface references, nullability, and expression types before a definition can be published. */
export function validateDerivedProperties(model: Ontology, validate: typeof validator) {
  const depths = new Map<string, number>();
  const visiting = new Set<string>();

  function propertiesOf(type: string) {
    return model.objects.get(type)?.properties ?? model.interfaces.get(type)?.properties;
  }

  function interfaceExtends(child: string, ancestor: string, seen = new Set<string>()): boolean {
    if (child === ancestor) return true;
    if (seen.has(child)) return false;
    seen.add(child);
    const iface = model.interfaces.get(child);
    if (!iface?.extends) return false;
    return iface.extends.some((parent) => interfaceExtends(parent, ancestor, seen));
  }

  function navigate(type: string, link: string, as?: string): { target: string; cardinality: 'one' | 'many' } {
    if (as && !model.interfaces.has(as)) throw new Error('Unknown Interface ' + as);
    if (model.objects.has(type)) {
      return model.navigation(type, link, as);
    }
    const iface = model.interfaces.get(type);
    if (!iface) throw new Error('Unknown type ' + type);
    if (as && !interfaceExtends(type, as)) throw new Error(`Interface ${type} does not extend ${as}`);
    const owner = as ? model.interfaces.get(as)! : iface;
    const constraint = Object.hasOwn(owner.links, link) ? owner.links[link] : undefined;
    if (!constraint) throw new Error(`Unknown relationship ${as ?? type}.${link}`);
    return { target: constraint.target, cardinality: constraint.cardinality };
  }

  function property(type: string, path: string) {
    const segments = propertyPathSchema.parse(path).split('.');
    const name = segments[0]!;
    const defs = propertiesOf(type);
    if (!defs || !Object.hasOwn(defs, name)) {
      model.propertyPath(type, path);
    }
    const depth = definition(type, name);
    let currentSchema = defs![name]!.schema;
    let nullable = valueKinds(currentSchema).includes('null');
    for (const field of segments.slice(1)) {
      const next = fieldSchema(currentSchema, field);
      if (!next) {
        model.propertyPath(type, path);
        throw new Error('Unknown property ' + type + '.' + path);
      }
      currentSchema = next;
      if (valueKinds(currentSchema).includes('null')) nullable = true;
    }
    const kinds = valueKinds(currentSchema);
    if (nullable && !kinds.includes('null')) kinds.push('null');
    return { kinds: [...new Set(kinds)].sort(), depth };
  }

  function numeric(kinds: string[]): string[] {
    const nonNull = kinds.filter((kind) => kind !== 'null');
    if (!nonNull.length || nonNull.some((kind) => kind !== 'integer' && kind !== 'number'))
      throw new Error('Numeric expression requires numeric properties');
    return nonNull;
  }

  function scalarKind(val: string | number | boolean | null): string {
    if (val === null) return 'null';
    if (typeof val === 'number') return Number.isInteger(val) ? 'integer' : 'number';
    return typeof val;
  }

  function kindsCompatibleForEquality(leftKinds: string[], rightKinds: string[]): boolean {
    const lNonNull = leftKinds.filter(k => k !== 'null');
    const rNonNull = rightKinds.filter(k => k !== 'null');
    if (!lNonNull.length || !rNonNull.length) return true;
    const lNum = lNonNull.some(k => k === 'integer' || k === 'number');
    const rNum = rNonNull.some(k => k === 'integer' || k === 'number');
    if (lNum && rNum) return true;
    return lNonNull.some(k => rNonNull.includes(k));
  }

  function kindsComparableForOrder(leftKinds: string[], rightKinds: string[]): boolean {
    const lNonNull = leftKinds.filter(k => k !== 'null');
    const rNonNull = rightKinds.filter(k => k !== 'null');
    if (!lNonNull.length || !rNonNull.length) return false;
    const bothNumeric =
      lNonNull.every(k => k === 'integer' || k === 'number') &&
      rNonNull.every(k => k === 'integer' || k === 'number');
    const bothString = lNonNull.every(k => k === 'string') && rNonNull.every(k => k === 'string');
    return bothNumeric || bothString;
  }

  function expression(type: string, node: DerivedExpression, depth = 0): { kinds: string[]; depth: number } {
    if (depth > 16) throw new Error('Expression exceeds its depth limit');
    if (node.op === 'literal') return { kinds: [scalarKind(node.value)], depth: 0 };
    if (node.op === 'property') return property(type, node.property);
    if (node.op === 'timeseries') {
      const targetSchema = model.propertyPath(type, node.property);
      if (!isTimeSeriesSchema(targetSchema))
        throw new Error('A time series window requires a time series property');
      const source = property(type, node.property);
      return {
        kinds: source.kinds.includes('null') ? ['array', 'null'] : ['array'],
        depth: source.depth,
      };
    }
    if (node.op === 'linked') {
      let target = type;
      for (const step of node.path) {
        const navigation = navigate(target, step.link, step.as);
        if (node.aggregate === 'select' && navigation.cardinality !== 'one')
          throw new Error('Linked select requires a to-one path');
        target = navigation.target;
      }
      let filterDepth = 0;
      if (node.where) {
        const validatePred = (pred: DerivedFilterPredicate, pDepth: number) => {
          if (pDepth > 16) throw new Error('Linked filter predicate exceeds its depth limit');
          if (pred.op === 'all' || pred.op === 'any') {
            for (const child of pred.predicates) validatePred(child, pDepth + 1);
            return;
          }
          if (pred.op === 'not') {
            validatePred(pred.predicate, pDepth + 1);
            return;
          }
          const wPropInfo = property(target, pred.field);
          filterDepth = Math.max(filterDepth, wPropInfo.depth);
          if (pred.op === 'eq' || pred.op === 'ne') {
            const wKind = scalarKind(pred.value);
            if (wKind !== 'null' && !kindsCompatibleForEquality(wPropInfo.kinds, [wKind])) {
              throw new Error(`Linked filter value for ${target}.${pred.field} is incompatible with its property type`);
            }
          } else if (pred.op === 'in') {
            for (const v of pred.values) {
              const wKind = scalarKind(v);
              if (wKind !== 'null' && !kindsCompatibleForEquality(wPropInfo.kinds, [wKind])) {
                throw new Error(`Linked filter value for ${target}.${pred.field} is incompatible with its property type`);
              }
            }
          } else {
            const wKind = scalarKind(pred.value);
            if (!kindsComparableForOrder(wPropInfo.kinds, [wKind])) {
              throw new Error(`Linked ordered filter for ${target}.${pred.field} requires matching numeric or string types`);
            }
          }
        };
        if (isDerivedFilterPredicate(node.where)) {
          validatePred(node.where, 0);
        } else {
          for (const [wProp, wVal] of Object.entries(node.where)) {
            const wPropInfo = property(target, wProp);
            filterDepth = Math.max(filterDepth, wPropInfo.depth);
            const wKind = scalarKind(wVal);
            if (wKind !== 'null' && !kindsCompatibleForEquality(wPropInfo.kinds, [wKind])) {
              throw new Error(`Linked filter value for ${target}.${wProp} is incompatible with its property type`);
            }
          }
        }
      }
      if (node.aggregate === 'count') return { kinds: ['integer'], depth: filterDepth };
      if (!node.property) throw new Error('Linked value aggregation requires a property');
      const result = property(target, node.property);
      const mergedDepth = Math.max(result.depth, filterDepth);
      if (node.aggregate === 'select') {
        const outKinds = node.where && !result.kinds.includes('null') ? [...result.kinds, 'null'].sort() : result.kinds;
        return { kinds: outKinds, depth: mergedDepth };
      }
      const nonNull = numeric(result.kinds);
      const baseKinds = node.aggregate === 'avg' ? ['integer', 'number'] : nonNull;
      const outKinds = result.kinds.includes('null') || node.where
        ? [...new Set([...baseKinds, 'null'])].sort()
        : baseKinds;
      return { depth: mergedDepth, kinds: outKinds };
    }
    if (node.op === 'coalesce') {
      const valRes = expression(type, node.value, depth + 1);
      const fbRes = expression(type, node.fallback, depth + 1);
      const outKinds = valRes.kinds.includes('null')
        ? [...new Set([...valRes.kinds.filter(k => k !== 'null'), ...fbRes.kinds])].sort()
        : valRes.kinds;
      return { kinds: outKinds, depth: Math.max(valRes.depth, fbRes.depth) };
    }
    if (node.op === 'compare') {
      const left = expression(type, node.left, depth + 1);
      const right = expression(type, node.right, depth + 1);
      if (node.comparator === 'eq' || node.comparator === 'ne') {
        if (!kindsCompatibleForEquality(left.kinds, right.kinds)) {
          throw new Error('Equality comparison requires compatible operand types');
        }
        return { kinds: ['boolean'], depth: Math.max(left.depth, right.depth) };
      }
      if (!kindsComparableForOrder(left.kinds, right.kinds)) {
        throw new Error('Ordered comparison requires both operands to be numeric or both strings');
      }
      const nullable = left.kinds.includes('null') || right.kinds.includes('null');
      return { kinds: nullable ? ['boolean', 'null'] : ['boolean'], depth: Math.max(left.depth, right.depth) };
    }
    if (node.op === 'case') {
      const outKinds = new Set<string>();
      let maxDepth = 0;
      for (const branch of node.branches) {
        const w = expression(type, branch.when, depth + 1);
        if (!w.kinds.includes('boolean') || w.kinds.some(k => k !== 'boolean' && k !== 'null')) {
          throw new Error('Case condition must evaluate to a boolean');
        }
        const t = expression(type, branch.then, depth + 1);
        for (const k of t.kinds) outKinds.add(k);
        maxDepth = Math.max(maxDepth, w.depth, t.depth);
      }
      const e = expression(type, node.else, depth + 1);
      for (const k of e.kinds) outKinds.add(k);
      maxDepth = Math.max(maxDepth, e.depth);
      return { kinds: [...outKinds].sort(), depth: maxDepth };
    }
    const left = expression(type, node.left, depth + 1),
      right = expression(type, node.right, depth + 1);
    const leftNonNull = numeric(left.kinds);
    const rightNonNull = numeric(right.kinds);
    const integer = node.op !== 'divide' && [...leftNonNull, ...rightNonNull].every((kind) => kind === 'integer');
    const kinds = integer ? ['integer'] : ['integer', 'number'];
    if (left.kinds.includes('null') || right.kinds.includes('null')) kinds.push('null');
    return { kinds: kinds.sort(), depth: Math.max(left.depth, right.depth) };
  }

  function definition(type: string, name: string): number {
    const field = propertiesOf(type)?.[name];
    if (!field?.derived) return 0;
    const key = type + '.' + name;
    const known = depths.get(key);
    if (known !== undefined) return known;
    if (visiting.has(key)) throw new Error('Dependency cycle at ' + key);
    if (visiting.size >= 16) throw new Error('Dependency chain exceeds its depth limit');
    visiting.add(key);
    try {
      const result = expression(type, field.derived);
      const accepted = valueKinds(field.schema);
      if (field.derived.op === 'timeseries' && !isTimeSeriesSchema(field.schema))
        throw new Error('A time series window must return a time series');
      if (!result.kinds.length || result.kinds.some((kind) => !accepted.includes(kind)))
        throw new Error('Expression result is incompatible with its declared value type');
      if (field.derived.op === 'literal' && !validate(field.schema).safeParse(field.derived.value).success)
        throw new Error('Literal violates its declared value constraints');
      const depth = 1 + result.depth;
      if (depth > 16) throw new Error('Dependency chain exceeds its depth limit');
      depths.set(key, depth);
      return depth;
    } finally {
      visiting.delete(key);
    }
  }

  for (const [type, object] of model.objects) {
    for (const name of Object.keys(object.properties)) {
      try {
        definition(type, name);
      } catch (error) {
        throw new Error('Invalid derived property ' + type + '.' + name + ': ' + (error as Error).message);
      }
    }
  }
  for (const [type, iface] of model.interfaces) {
    for (const name of Object.keys(iface.properties)) {
      try {
        definition(type, name);
      } catch (error) {
        throw new Error('Invalid derived property ' + type + '.' + name + ': ' + (error as Error).message);
      }
    }
  }
}
