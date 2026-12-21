import { digest } from '../core/identity.js';

type Schema = Record<string, unknown>;
const types = (schema: Schema): string[] =>
  typeof schema.type === 'string'
    ? [schema.type]
    : Array.isArray(schema.type)
      ? (schema.type as string[])
      : [];
const object = (value: unknown): Schema =>
  value && typeof value === 'object' && !Array.isArray(value) ? (value as Schema) : {};

function numericBounds(schema: Schema, integers: boolean) {
  const minimum = typeof schema.minimum === 'number' ? schema.minimum : -Infinity;
  const exclusiveMinimum = typeof schema.exclusiveMinimum === 'number' ? schema.exclusiveMinimum : -Infinity;
  const maximum = typeof schema.maximum === 'number' ? schema.maximum : Infinity;
  const exclusiveMaximum = typeof schema.exclusiveMaximum === 'number' ? schema.exclusiveMaximum : Infinity;
  let lower = Math.max(minimum, exclusiveMinimum);
  let lowerExclusive = Number.isFinite(exclusiveMinimum) && exclusiveMinimum >= minimum;
  let upper = Math.min(maximum, exclusiveMaximum);
  let upperExclusive = Number.isFinite(exclusiveMaximum) && exclusiveMaximum <= maximum;
  if (integers) {
    const first = lowerExclusive ? Math.floor(lower) + 1 : Math.ceil(lower);
    const last = upperExclusive ? Math.ceil(upper) - 1 : Math.floor(upper);
    if (Number.isSafeInteger(first)) { lower = first; lowerExclusive = false; }
    if (Number.isSafeInteger(last)) { upper = last; upperExclusive = false; }
  }
  return { lower, lowerExclusive, upper, upperExclusive };
}

function choicesDisjoint(left: Schema, right: Schema): boolean {
  const leftTypes = types(left), rightTypes = types(right);
  const overlap = (a: string, b: string) => a === b || [a, b].every(type => type === 'number' || type === 'integer');
  if (leftTypes.length && rightTypes.length && leftTypes.every(a => rightTypes.every(b => !overlap(a, b)))) return true;
  const leftValues = Object.hasOwn(left, 'const') ? [left.const] : left.enum;
  const rightValues = Object.hasOwn(right, 'const') ? [right.const] : right.enum;
  return Array.isArray(leftValues) && Array.isArray(rightValues)
    && leftValues.every(value => rightValues.every(other => digest(value) !== digest(other)));
}

const patternMatches = (pattern: string, key: string): boolean | undefined => {
  try {
    return new RegExp(pattern).test(key);
  } catch {
    return undefined;
  }
};

const subSchemaSubset = (sup: unknown, acc: unknown): boolean => {
  if (sup === false) return true;
  if (acc === true || acc === undefined) return true;
  if (acc === false) return false;
  if (sup === true || sup === undefined) return schemaSubset({}, object(acc));
  return schemaSubset(object(sup), object(acc));
};

/** Conservative JSON Schema inclusion. Unproved constraints fail publication rather than narrowing an Interface silently. */
export function schemaSubset(supplied: Schema, accepted: Schema): boolean {
  if (digest(supplied) === digest(accepted) || Object.keys(accepted).length === 0) return true;
  if (Array.isArray(accepted.allOf)) {
    const { allOf, ...siblings } = accepted;
    return schemaSubset(supplied, siblings)
      && allOf.every(constraint => constraint === true || constraint !== false && schemaSubset(supplied, object(constraint)));
  }
  if (Array.isArray(supplied.allOf)) {
    const { allOf, ...siblings } = supplied;
    // Every intersection member contains the complete input set; one stronger member is sufficient proof.
    return schemaSubset(siblings, accepted)
      || allOf.some(constraint => constraint === false || schemaSubset(object(constraint), accepted));
  }
  const suppliedChoices = supplied.anyOf ?? supplied.oneOf;
  if (Array.isArray(suppliedChoices)) {
    // Ignoring supplied siblings over-approximates the inputs and keeps an unproved inclusion closed.
    return suppliedChoices.every(choice => choice === false || schemaSubset(object(choice), accepted));
  }
  if (Array.isArray(accepted.anyOf) || Array.isArray(accepted.oneOf)) {
    const { anyOf, oneOf, ...siblings } = accepted;
    if (!schemaSubset(supplied, siblings)) return false;
    if (Array.isArray(anyOf) && !anyOf.some(choice => choice === true || choice !== false && schemaSubset(supplied, object(choice)))) return false;
    if (Array.isArray(oneOf)) {
      return oneOf.some((choice, index) => choice !== false
        && (choice === true || schemaSubset(supplied, object(choice)))
        && oneOf.every((other, otherIndex) => otherIndex === index || other === false || other !== true && choicesDisjoint(supplied, object(other))));
    }
    return true;
  }
  const actualTypes = types(supplied),
    allowedTypes = types(accepted);
  if (
    allowedTypes.length &&
    (!actualTypes.length ||
      actualTypes.some(
        (type) => !allowedTypes.includes(type) && !(type === 'integer' && allowedTypes.includes('number')),
      ))
  )
    return false;
  const values = Object.hasOwn(supplied, 'const') ? [supplied.const] : supplied.enum;
  const permitted = Object.hasOwn(accepted, 'const') ? [accepted.const] : accepted.enum;
  if (
    Array.isArray(permitted) &&
    (!Array.isArray(values) ||
      values.some((value) => !permitted.some((option) => digest(option) === digest(value))))
  )
    return false;
  const integers = actualTypes.includes('integer') && !actualTypes.includes('number');
  const actualBounds = numericBounds(supplied, integers), allowedBounds = numericBounds(accepted, integers);
  if (actualBounds.lower < allowedBounds.lower
    || actualBounds.lower === allowedBounds.lower && allowedBounds.lowerExclusive && !actualBounds.lowerExclusive
    || actualBounds.upper > allowedBounds.upper
    || actualBounds.upper === allowedBounds.upper && allowedBounds.upperExclusive && !actualBounds.upperExclusive) return false;
  for (const keyword of ['minLength', 'minItems', 'minProperties']) {
    if (
      typeof accepted[keyword] === 'number' &&
      (typeof supplied[keyword] !== 'number' || supplied[keyword] < accepted[keyword])
    )
      return false;
  }
  for (const keyword of ['maxLength', 'maxItems', 'maxProperties']) {
    if (
      typeof accepted[keyword] === 'number' &&
      (typeof supplied[keyword] !== 'number' || supplied[keyword] > accepted[keyword])
    )
      return false;
  }
  for (const keyword of ['pattern', 'format', 'multipleOf', 'uniqueItems', 'allOf', 'not', '$ref']) {
    if (
      accepted[keyword] !== undefined &&
      digest({ value: supplied[keyword] }) !== digest({ value: accepted[keyword] })
    )
      return false;
  }
  if (
    (allowedTypes.includes('object') ||
      accepted.properties ||
      accepted.patternProperties ||
      accepted.required ||
      accepted.additionalProperties !== undefined) &&
    (!actualTypes.length || actualTypes.includes('object'))
  ) {
    const offered = object(supplied.properties),
      wanted = object(accepted.properties);
    const required = new Set(Array.isArray(supplied.required) ? supplied.required : []);
    if ((Array.isArray(accepted.required) ? accepted.required : []).some((name) => !required.has(name)))
      return false;
    const supPatterns = object(supplied.patternProperties);
    const accPatterns = object(accepted.patternProperties);

    const suppliedForbidsKey = (name: string): boolean => {
      if (Object.hasOwn(offered, name) && offered[name] === false) return true;
      for (const [pat, patSchema] of Object.entries(supPatterns)) {
        if (patSchema === false && patternMatches(pat, name) === true) return true;
      }
      if (!Object.hasOwn(offered, name) && supplied.additionalProperties === false) {
        return Object.entries(supPatterns).every(
          ([pat, patSchema]) => patSchema === false || patternMatches(pat, name) === false,
        );
      }
      return false;
    };

    const keySatisfiesContract = (name: string, contract: unknown): boolean => {
      if (suppliedForbidsKey(name)) return true;
      const definitePatternSchemas: unknown[] = [];
      let uncertainPattern = false;
      for (const [pat, patSchema] of Object.entries(supPatterns)) {
        const matched = patternMatches(pat, name);
        if (matched === true) definitePatternSchemas.push(patSchema);
        else if (matched === undefined) uncertainPattern = true;
      }
      if (Object.hasOwn(offered, name)) {
        return (
          subSchemaSubset(offered[name], contract) ||
          definitePatternSchemas.some((patSchema) => subSchemaSubset(patSchema, contract))
        );
      }
      if (definitePatternSchemas.length > 0) {
        return definitePatternSchemas.some((patSchema) => subSchemaSubset(patSchema, contract));
      }
      if (uncertainPattern) return false;
      return subSchemaSubset(supplied.additionalProperties, contract);
    };

    for (const [name, contract] of Object.entries(wanted)) {
      if (!keySatisfiesContract(name, contract)) return false;
    }

    for (const [accPat, accSchema] of Object.entries(accPatterns)) {
      if (Object.hasOwn(supPatterns, accPat) && subSchemaSubset(supPatterns[accPat], accSchema)) continue;
      for (const name of Object.keys(offered)) {
        if (patternMatches(accPat, name) !== false && !keySatisfiesContract(name, accSchema)) return false;
      }
      for (const supSchema of Object.values(supPatterns)) {
        if (supSchema !== false && !subSchemaSubset(supSchema, accSchema)) return false;
      }
      if (supplied.additionalProperties !== false && !subSchemaSubset(supplied.additionalProperties, accSchema))
        return false;
    }

    if (accepted.additionalProperties !== undefined && accepted.additionalProperties !== true) {
      const coveredByAccepted = (name: string) =>
        Object.hasOwn(wanted, name) ||
        Object.keys(accPatterns).some((accPat) => patternMatches(accPat, name) === true);
      for (const name of Object.keys(offered)) {
        if (!coveredByAccepted(name) && !keySatisfiesContract(name, accepted.additionalProperties)) return false;
      }
      for (const [supPat, supSchema] of Object.entries(supPatterns)) {
        if (supSchema === false) continue;
        if (!Object.hasOwn(accPatterns, supPat) && !subSchemaSubset(supSchema, accepted.additionalProperties))
          return false;
      }
      if (
        supplied.additionalProperties !== false &&
        !subSchemaSubset(supplied.additionalProperties, accepted.additionalProperties)
      )
        return false;
    }
  }
  if (
    (accepted.items !== undefined || Array.isArray(accepted.prefixItems)) &&
    (!actualTypes.length || actualTypes.includes('array'))
  ) {
    const supPrefix = Array.isArray(supplied.prefixItems) ? supplied.prefixItems : [];
    const accPrefix = Array.isArray(accepted.prefixItems) ? accepted.prefixItems : [];
    const supRest = supplied.items === undefined ? true : supplied.items;
    const accRest = accepted.items === undefined ? true : accepted.items;
    const maxLen = typeof supplied.maxItems === 'number' ? Math.max(0, Math.floor(supplied.maxItems)) : Infinity;
    const prefixCount = Math.max(supPrefix.length, accPrefix.length);
    for (let index = 0; index < prefixCount; index++) {
      const supElem = index >= maxLen ? false : index < supPrefix.length ? supPrefix[index] : supRest;
      const accElem = index < accPrefix.length ? accPrefix[index] : accRest;
      if (!subSchemaSubset(supElem, accElem)) return false;
    }
    const supTail = prefixCount >= maxLen ? false : supRest;
    if (!subSchemaSubset(supTail, accRest)) return false;
  }
  const known = new Set([
    'type',
    'properties',
    'patternProperties',
    'required',
    'additionalProperties',
    'items',
    'prefixItems',
    'enum',
    'const',
    'anyOf',
    'oneOf',
    'minimum',
    'exclusiveMinimum',
    'minLength',
    'minItems',
    'minProperties',
    'maximum',
    'exclusiveMaximum',
    'maxLength',
    'maxItems',
    'maxProperties',
    'pattern',
    'format',
    'multipleOf',
    'uniqueItems',
    'allOf',
    'not',
    '$ref',
    'title',
    'description',
    'default',
    '$schema',
    'examples',
    'readOnly',
    'writeOnly',
  ]);
  for (const [name, value] of Object.entries(accepted))
    if (!known.has(name) && digest({ value: supplied[name] }) !== digest({ value })) return false;
  return true;
}
