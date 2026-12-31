import { combineClassification, type Classification } from './classification.js';
import type { Ontology } from './model.js';
import type { DerivedExpression, OntologyDocument } from './schema.js';
import { parseOntologySql } from './sql.js';

type Contract<T extends { apiName: string }> = Pick<T, 'apiName'> & Partial<T>;
type Interface = OntologyDocument['interfaceTypes'][number];
type Property = Interface['properties'][string];
export type DiscoveryDefinitions = Partial<Pick<OntologyDocument, 'objectTypes' | 'linkTypes' | 'sharedProperties' | 'valueTypes' | 'structTypes'>> & {
  interfaceTypes?: (Contract<Omit<Interface, 'properties'>> & { properties?: Interface['properties'] | string[] })[];
  actionTypes?: Contract<OntologyDocument['actionTypes'][number]>[];
  functionTypes?: Contract<OntologyDocument['functionTypes'][number]>[];
};

/**
 * A visible contract can reference a definition omitted by the catalogue filters.
 * Follow only references in the returned projection, never the referenced definition's
 * own dependencies, descriptions, property keys, literal values or caller input.
 */
export function discoveryClassification(model: Ontology, returned: DiscoveryDefinitions, names?: ReadonlySet<string>) {
  const selected = <T extends { apiName: string }>(items?: T[]) =>
    names ? items?.filter(item => names.has(item.apiName)) ?? [] : items ?? [];
  const labels = new Set<Classification>();
  const observe = (definition: { classification?: Classification } | undefined) => {
    if (!definition) throw new Error('Unresolved discovery reference');
    if (definition.classification) labels.add(definition.classification);
  };
  const type = (name: string) => observe(model.objects.get(name) ?? model.interfaces.get(name));
  // Provider and webhook identifiers can name an external component source.
  // Only a matching ontology data source has an additional classification.
  const componentSource = (name: string) => {
    const definition = model.sources.get(name);
    if (definition) observe(definition);
  };
  const values = new Map(model.resolvedDocument.valueTypes?.map(value => [value.apiName + '@' + value.version, value]));
  const structs = new Map(model.resolvedDocument.structTypes?.map(struct => [struct.apiName, struct]));
  // Mirror the typed ObjectRef and pinned value references in resource-mapping.ts.
  // Traverse schema keywords only, so properties, examples and descriptions stay data.
  const schema = (node: unknown): void => {
    if (!node || typeof node !== 'object') return;
    const value = node as Record<string, unknown>;
    const pinned = value.valueType as { name: string; version: string } | undefined;
    if (pinned) observe(values.get(pinned.name + '@' + pinned.version));
    const fields = value.properties as Record<string, Record<string, unknown>> | undefined;
    if (fields?.id && fields.type) {
      const discriminator = fields.type;
      for (const name of [discriminator.const, ...(Array.isArray(discriminator.enum) ? discriminator.enum : [])]) {
        if (typeof name === 'string' && (model.objects.has(name) || model.interfaces.has(name))) type(name);
      }
    }
    for (const key of ['properties', 'patternProperties', '$defs', 'definitions', 'dependentSchemas',
      'allOf', 'anyOf', 'oneOf', 'prefixItems']) {
      const children = value[key];
      if (children && typeof children === 'object') Object.values(children).forEach(schema);
    }
    for (const key of ['items', 'additionalProperties', 'contains', 'not', 'if', 'then', 'else', 'propertyNames']) schema(value[key]);
  };
  const parameters = (contract: { parameters?: unknown; objectParameters?: Record<string, string>; objectListParameters?: Record<string, string> }) => {
    schema(contract.parameters);
    Object.values(contract.objectParameters ?? {}).forEach(type);
    Object.values(contract.objectListParameters ?? {}).forEach(type);
  };
  const derived = (owner: string, node: DerivedExpression): void => {
    switch (node.op) {
      case 'linked': {
        let current = owner;
        for (const hop of node.path) {
          if (hop.as) observe(model.interfaces.get(hop.as));
          if (model.interfaces.has(current)) {
            const target = model.interfaces.get(hop.as ?? current)?.links[hop.link]?.target;
            if (!target) throw new Error('Unresolved discovery navigation');
            current = target;
          } else {
            const next = model.navigation(current, hop.link, hop.as);
            observe(model.links.get(next.link));
            current = next.target;
          }
        }
        return;
      }
      case 'case':
        for (const branch of node.branches) { derived(owner, branch.when); derived(owner, branch.then); }
        return derived(owner, node.else);
      case 'coalesce': derived(owner, node.value); return derived(owner, node.fallback);
      case 'property': case 'literal': case 'timeseries': return;
      default: derived(owner, node.left); derived(owner, node.right);
    }
  };
  const property = (owner: string, field: Property) => {
    schema(field.schema);
    if (field.sharedProperty) observe(model.sharedProperty(field.sharedProperty));
    if (field.valueType) observe(values.get(field.valueType.name + '@' + field.valueType.version));
    if (field.struct) observe(structs.get(field.struct.type));
    if (field.derived) derived(owner, field.derived);
  };
  for (const item of [...selected(returned.objectTypes), ...selected(returned.interfaceTypes), ...selected(returned.linkTypes)]) {
    if (item.properties && !Array.isArray(item.properties)) {
      for (const field of Object.values(item.properties)) property(item.apiName, field);
    }
  }
  for (const item of selected(returned.sharedProperties)) property(item.apiName, item);
  for (const item of selected(returned.valueTypes)) schema(item.schema);
  for (const item of selected(returned.structTypes)) Object.values(item.fields).forEach(schema);
  for (const iface of selected(returned.interfaceTypes)) {
    for (const name of iface.extends ?? []) observe(model.interfaces.get(name));
    Object.values(iface.actions ?? {}).forEach(parameters);
  }
  for (const action of selected(returned.actionTypes)) {
    parameters(action);
    if (action.result) type(action.result.type);
    if (action.function) observe(model.functions.get(action.function));
    for (const criterion of action.submissionCriteria ?? []) observe(model.functions.get(criterion.function));
    for (const effect of action.effects ?? []) if ('webhook' in effect) {
      componentSource(effect.webhook.source);
      if (effect.webhook.function) observe(model.functions.get(effect.webhook.function));
    }
    if (action.reservation?.sharedSource) observe(model.sources.get(action.reservation.sharedSource));
    for (const outer of action.rules ?? []) {
      for (const rule of outer.op === 'forEachObject' ? outer.rules : [outer]) {
        if (rule.op === 'createObject') type(rule.object.type);
        if (rule.op === 'addLink' || rule.op === 'removeLink') {
          observe(model.links.get(rule.link));
          if ('type' in rule.from) type(rule.from.type);
          if ('type' in rule.to) type(rule.to.type);
        }
        if (rule.op === 'applyScenario') {
          rule.objectTypes.forEach(type);
          for (const link of rule.linkTypes) observe(model.links.get(link));
        }
      }
    }
  }
  for (const fn of selected(returned.functionTypes)) {
    schema(fn.parameters);
    schema(fn.returns);
    if (fn.source) componentSource(fn.source);
    const deps = fn.dependencies;
    deps?.objectTypes?.forEach(type);
    deps?.interfaceTypes?.forEach(type);
    for (const name of deps?.linkTypes ?? []) observe(model.links.get(name));
    for (const name of deps?.actions ?? []) observe(model.actions.get(name));
    for (const name of deps?.functions ?? []) observe(model.functions.get(name));
    for (const name of deps?.dataSources ?? []) observe(model.sources.get(name));
    if (fn.implementation?.kind === 'ontology_sql') {
      const sql = parseOntologySql(fn.implementation.sql, model);
      sql.objectTypes.forEach(type);
      sql.interfaces.forEach(type);
      for (const name of sql.linkTypes) observe(model.links.get(name));
    }
  }
  return combineClassification(...labels);
}
