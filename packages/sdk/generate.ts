import type { OntologyDocument } from '../ontology/schema.js';

type Schema = Record<string, unknown>;
type Field = { type: string; required: boolean };
const record = (value: unknown): value is Schema =>
  Boolean(value && typeof value === 'object' && !Array.isArray(value));
const literal = (value: unknown) =>
  value === null || typeof value === 'boolean' || typeof value === 'number' || typeof value === 'string'
    ? JSON.stringify(value) : 'unknown';
const joined = (parts: string[], operator: ' | ' | ' & ') =>
  parts.length === 1 ? parts[0]! : '(' + parts.join(operator) + ')';

function fields(entries: Record<string, Field>) {
  return Object.entries(entries).map(([key, field]) =>
    `${JSON.stringify(key)}${field.required ? '' : '?'}: ${field.type};`).join(' ');
}

function shape(schema: Schema): string {
  const properties = record(schema.properties) ? schema.properties : {};
  const required = new Set(Array.isArray(schema.required) ? schema.required : []);
  const members = Object.fromEntries(Object.entries(properties).map(([key, value]) =>
    [key, { type: schemaType(value), required: required.has(key) }]));
  if (!Object.keys(members).length)
    return `Record<string, ${schema.additionalProperties === false ? 'never' : schemaType(schema.additionalProperties)}>`;
  const extra = schema.additionalProperties === false ? '' : ' [key: string]: unknown;';
  return `{ ${fields(members)}${extra} }`;
}

function schemaType(raw: unknown): string {
  if (raw === false) return 'never';
  if (!record(raw)) return 'unknown';
  if (Object.hasOwn(raw, 'const')) return literal(raw.const);
  if (Array.isArray(raw.enum) && raw.enum.length) return joined(raw.enum.map(literal), ' | ');
  if (Array.isArray(raw.type) && raw.type.length)
    return joined(raw.type.map(type => schemaType({ ...raw, type })), ' | ');
  const alternatives = Array.isArray(raw.oneOf) ? raw.oneOf : raw.anyOf;
  if (Array.isArray(alternatives) && alternatives.length) return joined(alternatives.map(schemaType), ' | ');
  if (Array.isArray(raw.allOf) && raw.allOf.length) return joined(raw.allOf.map(schemaType), ' & ');
  switch (raw.type) {
    case 'string': case 'boolean': case 'null': return raw.type;
    case 'number': case 'integer': return 'number';
    case 'array': return `Array<${schemaType(raw.items)}>`;
    case 'object': return shape(raw);
    default: return 'unknown';
  }
}

function inputType(schema: Schema) {
  // The invocation transports always require an argument object.
  return `Arguments<${schemaType(schema)}>`;
}

function whereFields(props: OntologyDocument['objectTypes'][number]['properties']): string {
  const members = Object.fromEntries(Object.entries(props).map(([key, value]) =>
    [key, { type: `WhereValue<${schemaType(value.schema)}>`, required: false }]));
  return `{ ${fields(members)} }`;
}

function frozenValue(value: unknown): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `Object.freeze([${value.map(frozenValue).join(', ')}])`;
  const entries = Object.entries(value as Record<string, unknown>)
    .map(([key, child]) => `${JSON.stringify(key)}: ${frozenValue(child)}`);
  return `Object.freeze({${entries.length ? ' ' + entries.join(', ') + ' ' : ''}})`;
}

function ambientType(value: unknown): string {
  if (value === null || typeof value === 'boolean' || typeof value === 'number' || typeof value === 'string') {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) return `readonly [${value.map(ambientType).join(', ')}]`;
  if (typeof value === 'object') {
    const entries = Object.entries(value as Record<string, unknown>)
      .map(([key, child]) => `readonly ${JSON.stringify(key)}: ${ambientType(child)};`);
    return entries.length ? `{ ${entries.join(' ')} }` : 'Record<string, never>';
  }
  return 'unknown';
}

/** Emit TypeScript from describe()'s permission-filtered published definition. */
export interface SDKSelection {
  objects: readonly string[];
  actions: readonly string[];
  functions: readonly string[];
  interfaces?: readonly string[];
}

export interface OntologyModulePair {
  js: string;
  dts: string;
}

export interface OntologyModuleOptions {
  publication?: Record<string, unknown>;
}

function compileOntologyArtifacts(
  document: OntologyDocument,
  selection?: SDKSelection,
  options?: OntologyModuleOptions,
) {
  const { id, version, objectTypes, interfaceTypes, linkTypes, actionTypes, functionTypes } = document;
  const selected = <T extends { apiName: string }>(resources: T[], names?: readonly string[]) => {
    if (!names) return resources;
    const allowed = new Set(names);
    const result = resources.filter(resource => allowed.has(resource.apiName));
    if (result.length !== allowed.size) throw new Error('Requested SDK resource is unavailable');
    return result;
  };
  const chosenObjects = selected(objectTypes, selection?.objects);
  const chosenObjectNames = new Set(chosenObjects.map(type => type.apiName));
  const interfacesByName = new Map(interfaceTypes.map(iface => [iface.apiName, iface]));
  const chosenInterfaces = !selection
    ? interfaceTypes
    : selection.interfaces !== undefined
      ? selected(interfaceTypes, selection.interfaces)
      : (() => {
          const keep = new Set<string>();
          const visit = (name: string) => {
            if (keep.has(name)) return;
            const iface = interfacesByName.get(name);
            if (!iface) return;
            keep.add(name);
            for (const parent of iface.extends ?? []) visit(parent);
          };
          for (const obj of chosenObjects) {
            for (const ifaceName of Object.keys(obj.interfaces)) visit(ifaceName);
          }
          return interfaceTypes.filter(iface => keep.has(iface.apiName));
        })();
  const chosenInterfaceNames = new Set(chosenInterfaces.map(iface => iface.apiName));
  const objects = chosenObjects.map(type => {
    const members = Object.fromEntries(Object.entries(type.properties).map(([key, value]) =>
      [key, { type: schemaType(value.schema), required: value.required }]));
    return `${JSON.stringify(type.apiName)}: { ${fields(members)} };`;
  });
  const interfaces = chosenInterfaces.map(iface => {
    const optional = new Set(iface.optionalProperties);
    const propMembers = Object.fromEntries(Object.entries(iface.properties).map(([key, value]) =>
      [key, { type: schemaType(value.schema), required: value.required && !optional.has(key) }]));
    const actionMembers = Object.entries(iface.actions).sort(([a], [b]) => a.localeCompare(b)).map(([alias, constraint]) =>
      `${JSON.stringify(alias)}: ${inputType(constraint.parameters)};`).join(' ');
    const linkMembers = Object.entries(iface.links)
      .filter(([, constraint]) => !selection || chosenObjectNames.has(constraint.target) || chosenInterfaceNames.has(constraint.target))
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([alias, constraint]) =>
        `${JSON.stringify(alias)}: { target: ${JSON.stringify(constraint.target)}; cardinality: ${JSON.stringify(constraint.cardinality)}; };`)
      .join(' ');
    return `${JSON.stringify(iface.apiName)}: { properties: { ${fields(propMembers)} }; actions: { ${actionMembers} }; links: { ${linkMembers} }; };`;
  });
  const implementors = chosenInterfaces.map(iface => {
    const impls = chosenObjects
      .filter(obj => Object.hasOwn(obj.interfaces, iface.apiName))
      .map(obj => JSON.stringify(obj.apiName))
      .sort();
    return `${JSON.stringify(iface.apiName)}: ${impls.length ? impls.join(' | ') : 'never'};`;
  });
  const linkMap = new Map<string, string[]>();
  const targetMap: Record<string, Record<string, string>> = {};
  const addLink = (source: string, relName: string, entry: string, target: string) => {
    const list = linkMap.get(source) ?? [];
    list.push(`${JSON.stringify(relName)}: ${entry};`);
    linkMap.set(source, list);
    (targetMap[source] ??= {})[relName] = target;
  };
  for (const link of linkTypes) {
    if (selection && (!chosenObjectNames.has(link.from.type) || !chosenObjectNames.has(link.to.type))) continue;
    addLink(
      link.from.type,
      link.from.name,
      `{ link: ${JSON.stringify(link.apiName)}; target: ${JSON.stringify(link.to.type)}; cardinality: ${JSON.stringify(link.from.cardinality)}; direction: "forward" }`,
      link.to.type,
    );
    addLink(
      link.to.type,
      link.to.name,
      `{ link: ${JSON.stringify(link.apiName)}; target: ${JSON.stringify(link.from.type)}; cardinality: ${JSON.stringify(link.to.cardinality)}; direction: "reverse" }`,
      link.from.type,
    );
  }
  for (const iface of chosenInterfaces) {
    for (const [alias, constraint] of Object.entries(iface.links)) {
      if (selection && !chosenObjectNames.has(constraint.target) && !chosenInterfaceNames.has(constraint.target)) continue;
      (targetMap[iface.apiName] ??= {})[alias] = constraint.target;
    }
  }
  const links = [...linkMap.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([source, entries]) =>
    `${JSON.stringify(source)}: { ${entries.sort().join(' ')} };`);
  const sortedTargetMap = Object.fromEntries(
    Object.entries(targetMap)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([source, rels]) => [source, Object.fromEntries(Object.entries(rels).sort(([a], [b]) => a.localeCompare(b)))]),
  );
  const where = [
    ...chosenObjects.map(type => `${JSON.stringify(type.apiName)}: ${whereFields(type.properties)};`),
    ...chosenInterfaces.map(iface => `${JSON.stringify(iface.apiName)}: ${whereFields(iface.properties)};`),
  ];
  const actions = selected(actionTypes, selection?.actions).map(action =>
    `${JSON.stringify(action.apiName)}: ${inputType(action.parameters)};`);
  const functions = selected(functionTypes.filter(fn => !fn.edits), selection?.functions).map(fn =>
    `${JSON.stringify(fn.apiName)}: { input: ${inputType(fn.parameters)}; result: ${schemaType(fn.returns)} };`);
  const group = (name: string, entries: string[]) =>
    [`  ${name}: {`, ...entries.sort().map(entry => `    ${entry}`), '  };'];
  const publication = options?.publication ?? { id, version };
  const typeLines = [
    'type Arguments<T> = T extends Record<string, unknown> ? T : Record<string, unknown>;',
    'type Scalar = string | number | boolean | null;',
    'type WhereValue<T> = Extract<T, Scalar> | null;',
    'export type Bindings = {',
    ...group('objects', objects),
    ...group('interfaces', interfaces),
    ...group('implementors', implementors),
    ...group('links', links),
    ...group('where', where),
    ...group('actions', actions),
    ...group('functions', functions),
    '};',
  ];
  // Keep the enumerable link map and its public types intact, including for leaf Interfaces.
  const names = JSON.stringify([...chosenInterfaceNames].sort());
  const markInterfaces = (value: string) => chosenInterfaceNames.size
    ? `Object.defineProperty(${value}, Symbol.for("mdn.sdk.interfaceNames"), { value: Object.freeze(${names}) })`
    : value;
  const typedTargets = markInterfaces(`${JSON.stringify(sortedTargetMap)} as const`);
  const frozenTargets = frozenValue(sortedTargetMap);
  const runtimeTargets = chosenInterfaceNames.size
    ? `Object.freeze(${markInterfaces(`{ ...${frozenTargets} }`)})`
    : frozenTargets;
  return { publication, sortedTargetMap, typedTargets, runtimeTargets, typeLines };
}

/** Select resources from an already authorized definition. Keep the server's access check on every call. */
export function generateOntologyTypes(document: OntologyDocument, selection?: SDKSelection): string {
  const { publication, typedTargets, typeLines } = compileOntologyArtifacts(document, selection);
  return [
    '// Generated from a published Ontology definition.',
    `export const publication = ${JSON.stringify(publication)} as const;`,
    `export const linkTargets = ${typedTargets};`,
    ...typeLines,
    '',
  ].join('\n');
}

/** Emit a runtime ESM `.js` + valid ambient `.d.ts` pair with frozen `publication` and `linkTargets`. */
export function generateOntologyModulePair(
  document: OntologyDocument,
  selection?: SDKSelection,
  options?: OntologyModuleOptions,
): OntologyModulePair {
  const { publication, sortedTargetMap, runtimeTargets, typeLines } = compileOntologyArtifacts(document, selection, options);
  const header = '// Generated from a published Ontology definition.';
  const js = [
    header,
    `export const publication = ${frozenValue(publication)};`,
    `export const linkTargets = ${runtimeTargets};`,
    '',
  ].join('\n');
  const dts = [
    header,
    `export declare const publication: ${ambientType(publication)};`,
    `export declare const linkTargets: ${ambientType(sortedTargetMap)};`,
    ...typeLines,
    '',
  ].join('\n');
  return { js, dts };
}
