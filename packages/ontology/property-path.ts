import { z } from 'zod';
import { digest } from '../core/identity.js';

type Schema = Record<string, unknown>;
const schemaObject = (value: unknown): Schema | undefined =>
  value && typeof value === 'object' && !Array.isArray(value) ? value as Schema : undefined;

const hasType = (type: unknown, expected: string): boolean =>
  type === expected || (Array.isArray(type) && type.includes(expected));

const dedupeSchemas = (schemas: Schema[]): Schema[] => {
  const seen = new Set<string>();
  const unique: Schema[] = [];
  for (const item of schemas) {
    const key = digest(item);
    if (!seen.has(key)) {
      seen.add(key);
      unique.push(item);
    }
  }
  return unique;
};

const combineAllOf = (schemas: Schema[]): Schema | undefined => {
  const unique = dedupeSchemas(schemas);
  if (!unique.length) return undefined;
  return unique.length === 1 ? unique[0] : { allOf: unique };
};

export const propertyPathSchema = z.string().min(1).max(500).regex(/^[A-Za-z][A-Za-z0-9]*(?:\.[A-Za-z0-9]+)*$/);

/** Resolve a declared field from the compiled property contract, including reusable and nullable types. */
export function fieldSchema(schema: Schema, field: string): Schema | undefined {
  const canBeArray =
    hasType(schema.type, 'array') ||
    (schema.type === undefined && (schema.items !== undefined || Array.isArray(schema.prefixItems)));
  const canBeObject =
    hasType(schema.type, 'object') ||
    (schema.type === undefined &&
      (schema.properties !== undefined ||
        schema.patternProperties !== undefined ||
        schema.additionalProperties !== undefined));

  const objectConjuncts: Schema[] = [];
  const properties = schemaObject(schema.properties);
  let matchedDirectOrPattern = false;
  let objectForbidden = false;

  if (properties && Object.hasOwn(properties, field)) {
    matchedDirectOrPattern = true;
    const raw = properties[field];
    if (raw === false) {
      objectForbidden = true;
    } else {
      const resolved = schemaObject(raw) ?? (raw === true ? {} : undefined);
      if (resolved) objectConjuncts.push(resolved);
    }
  }

  const patternProperties = schemaObject(schema.patternProperties);
  if (!objectForbidden && patternProperties) {
    for (const [pattern, raw] of Object.entries(patternProperties)) {
      let matched = false;
      try {
        matched = new RegExp(pattern).test(field);
      } catch {
        matched = false;
      }
      if (!matched) continue;
      matchedDirectOrPattern = true;
      if (raw === false) {
        objectForbidden = true;
        break;
      }
      const resolved = schemaObject(raw) ?? (raw === true ? {} : undefined);
      if (resolved) objectConjuncts.push(resolved);
    }
  }

  if (!objectForbidden && !matchedDirectOrPattern && canBeObject) {
    if (schema.additionalProperties === false) {
      objectForbidden = true;
    } else {
      const additional =
        schemaObject(schema.additionalProperties) ?? (schema.additionalProperties === true ? {} : undefined);
      if (additional) objectConjuncts.push(additional);
    }
  }

  let arrayElement: Schema | undefined;
  let arrayForbidden = false;
  if (canBeArray && /^(0|[1-9]\d*)$/.test(field)) {
    const index = Number(field);
    if (Array.isArray(schema.prefixItems) && index < schema.prefixItems.length) {
      const tuple = schema.prefixItems[index];
      if (tuple === false) arrayForbidden = true;
      else arrayElement = schemaObject(tuple) ?? (tuple === true ? {} : undefined);
    } else if (schema.items === false) {
      arrayForbidden = true;
    } else {
      arrayElement = schemaObject(schema.items) ?? (schema.items === true ? {} : undefined);
    }
  }

  const combinatorConjuncts: Schema[] = [];
  if (Array.isArray(schema.allOf)) {
    for (const branch of schema.allOf) {
      if (branch === false) return undefined;
      const definition = schemaObject(branch);
      if (!definition) continue;
      const branchProps = schemaObject(definition.properties);
      if (branchProps && Object.hasOwn(branchProps, field) && branchProps[field] === false) {
        objectForbidden = true;
        continue;
      }
      const found = fieldSchema(definition, field);
      if (found) combinatorConjuncts.push(found);
      else if (
        definition.additionalProperties === false &&
        (!branchProps || !Object.hasOwn(branchProps, field)) &&
        !schemaObject(definition.patternProperties)
      ) {
        objectForbidden = true;
      }
    }
  }

  for (const operator of ['anyOf', 'oneOf'] as const) {
    const branches = schema[operator];
    if (!Array.isArray(branches)) continue;
    const fields = branches.flatMap((branch) => {
      const definition = schemaObject(branch);
      const found = definition && fieldSchema(definition, field);
      return found ? [found] : [];
    });
    const unique = dedupeSchemas(fields);
    if (unique.length) combinatorConjuncts.push(unique.length === 1 ? unique[0]! : { [operator]: unique });
  }

  const resolvedObject = objectForbidden ? undefined : combineAllOf([...objectConjuncts, ...combinatorConjuncts]);
  const resolvedArray = arrayForbidden
    ? undefined
    : arrayElement
      ? combineAllOf([arrayElement, ...combinatorConjuncts])
      : undefined;

  if (resolvedArray && resolvedObject && canBeArray && canBeObject) {
    const branches = dedupeSchemas([resolvedArray, resolvedObject]);
    return branches.length === 1 ? branches[0] : { anyOf: branches };
  }
  if (resolvedObject) return resolvedObject;
  if (resolvedArray) return resolvedArray;
  return undefined;
}

const jsonTypes = ['array', 'boolean', 'integer', 'null', 'number', 'object', 'string'];

/** The possible JSON value kinds, ignoring refinements that do not change the kind. */
export function valueKinds(schema: Schema): string[] {
  const kindOf = (value: unknown): string => {
    if (value === null) return 'null';
    if (Array.isArray(value)) return 'array';
    if (Number.isInteger(value)) return 'integer';
    return typeof value;
  };
  let kinds =
    typeof schema.type === 'string'
      ? [schema.type]
      : Array.isArray(schema.type)
        ? schema.type.filter((item): item is string => typeof item === 'string')
        : jsonTypes;
  kinds = kinds.flatMap((kind) => (kind === 'number' ? ['number', 'integer'] : [kind]));
  const literals = Object.hasOwn(schema, 'const') ? [schema.const] : schema.enum;
  if (Array.isArray(literals)) kinds = kinds.filter((kind) => literals.some((value) => kindOf(value) === kind));
  for (const operator of ['allOf', 'anyOf', 'oneOf'] as const) {
    const branches = schema[operator];
    if (!Array.isArray(branches)) continue;
    const possibilities = branches.map((branch) =>
      branch === false ? [] : branch === true ? jsonTypes : valueKinds(schemaObject(branch) ?? {}),
    );
    kinds = kinds.filter((kind) =>
      operator === 'allOf'
        ? possibilities.every((branch) => branch.includes(kind))
        : possibilities.some((branch) => branch.includes(kind)),
    );
  }
  if (schema.not === true) {
    kinds = [];
  } else {
    const negated = schemaObject(schema.not);
    if (negated && Object.keys(negated).length === 1 && negated.type !== undefined) {
      const excludedRaw =
        typeof negated.type === 'string'
          ? [negated.type]
          : Array.isArray(negated.type)
            ? negated.type.filter((item): item is string => typeof item === 'string')
            : [];
      const excluded = new Set(excludedRaw.flatMap((kind) => (kind === 'number' ? ['number', 'integer'] : [kind])));
      kinds = kinds.filter((kind) => !excluded.has(kind));
    }
  }
  return [...new Set<string>(kinds)].sort();
}
