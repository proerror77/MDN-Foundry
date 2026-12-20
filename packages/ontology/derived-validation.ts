import type { validator, Ontology } from './model.js';
import { fieldSchema, propertyPathSchema, valueKinds } from './property-path.js';
import type { DerivedExpression } from './schema.js';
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

  function expression(type: string, node: DerivedExpression, depth = 0): { kinds: string[]; depth: number } {
    if (depth > 16) throw new Error('Expression exceeds its depth limit');
    if (node.op === 'literal') return { kinds: [Number.isInteger(node.value) ? 'integer' : 'number'], depth: 0 };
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
      if (node.aggregate === 'count') return { kinds: ['integer'], depth: 0 };
      if (!node.property) throw new Error('Linked value aggregation requires a property');
      const result = property(target, node.property);
      if (node.aggregate === 'select') return result;
      const nonNull = numeric(result.kinds);
      return node.aggregate === 'avg'
        ? { depth: result.depth, kinds: ['integer', 'number'] }
        : { depth: result.depth, kinds: nonNull };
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
