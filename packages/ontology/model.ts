import { z } from 'zod';
import { satisfies } from './function-versions.js';
import { geospatialFields, validateGeospatialFields } from './geospatial.js';
import { timeSeriesFields, validateTimeSeriesFields } from './time-series.js';
import { compileTypes } from './type-system.js';
import { expandImports } from './resource-mapping.js';
import { actionParametersCompatible } from './action-compatibility.js';
import { schemaSubset } from './schema-compatibility.js';
import { validateDerivedProperties } from './derived-validation.js';
import { fieldSchema, propertyPathSchema } from './property-path.js';
import { compileMachineryExecution, processLogTarget, validateMachineryModel } from './process-definition.js';
import { decisionOutcomeObservationInterfaceName, decisionRecordInterfaceName } from './decision-definition.js';
import { digest, InvalidInput, NotFound } from '../core/identity.js';
import { ontologySchema, type OntologyDocument, type ObjectRef } from './schema.js';

const validators = new WeakMap<object, z.ZodType>();
export function validator(schema: Record<string, unknown>): z.ZodType {
  let cached = validators.get(schema);
  if (!cached) {
    const structure = z.fromJSONSchema(schema), series = timeSeriesFields(schema), geo = geospatialFields(schema);
    cached = series.length || geo.length
      ? structure.superRefine((value, context) => {
          if (series.length) validateTimeSeriesFields(series, value, context);
          if (geo.length) validateGeospatialFields(geo, value, context);
        })
      : structure;
    validators.set(schema, cached);
  }
  return cached;
}
const unique = <T extends { apiName: string }>(items: T[]): Map<string, T> => {
  const map = new Map(items.map(item => [item.apiName, item]));
  if (map.size !== items.length) throw new Error('Duplicate API name');
  return map;
};
const required = <T>(map: ReadonlyMap<string, T>, name: string): T => {
  const item = map.get(name);
  if (!item) throw new Error(`Unknown ontology resource ${name}`);
  return item;
};

/** A Function an Action refers to, which must have a version in the range the Action accepts. */
const acceptedVersion = <T extends { apiName: string; version?: string }>(action: string, fn: T, range: string | undefined): T => {
  if (range && !satisfies(fn.version, range)) throw new Error(`${action} accepts ${fn.apiName} ${range}, but the ontology has ${fn.version ?? 'no version'}`);
  return fn;
};

export class Ontology {
  readonly document: OntologyDocument;
  readonly resourceDocument: OntologyDocument;
  readonly resolvedDocument: OntologyDocument;
  readonly digest: string;
  readonly objects: ReadonlyMap<string, OntologyDocument['objectTypes'][number]>;
  readonly interfaces: ReadonlyMap<string, OntologyDocument['interfaceTypes'][number]>;
  readonly links: ReadonlyMap<string, OntologyDocument['linkTypes'][number]>;
  readonly functions: ReadonlyMap<string, OntologyDocument['functionTypes'][number]>;
  readonly actions: ReadonlyMap<string, OntologyDocument['actionTypes'][number]>;
  readonly sources: ReadonlyMap<string, OntologyDocument['dataSources'][number]>;
  readonly decisionPolicies: ReadonlyMap<string, NonNullable<OntologyDocument['decisionPolicies']>[number]>;
  private readonly objectValidators = new Map<string, z.ZodType>();
  private readonly linkValidators = new Map<string, z.ZodType>();

  constructor(input: unknown, options: { published?: boolean } = {}) {
    this.document = ontologySchema.parse(input);
    this.digest = digest(this.document);
    this.resourceDocument = expandImports(this.document);
    this.resolvedDocument = compileTypes(this.resourceDocument);
    this.objects = unique(this.resolvedDocument.objectTypes);
    this.interfaces = unique(this.resolvedDocument.interfaceTypes);
    this.links = unique(this.resolvedDocument.linkTypes);
    this.functions = unique(this.resolvedDocument.functionTypes);
    this.actions = unique(this.resolvedDocument.actionTypes);
    this.sources = unique(this.resolvedDocument.dataSources);
    this.decisionPolicies = unique(this.resolvedDocument.decisionPolicies ?? []);
    for (const profile of unique(this.resolvedDocument.agentProfiles ?? []).values()) {
      for (const name of profile.objects ?? []) required(this.objects, name);
      for (const name of profile.interfaces ?? []) required(this.interfaces, name);
      for (const name of profile.actions ?? []) required(this.actions, name);
      for (const name of profile.functions ?? []) required(this.functions, name);
      for (const name of profile.sources ?? []) required(this.sources, name);
      for (const name of profile.links ?? []) required(this.links, name);
      for (const hint of profile.instructions ?? []) {
        if (hint.action && !profile.actions?.includes(hint.action)
          || hint.function && !profile.functions?.includes(hint.function))
          throw new Error('Agent instructions require resources within their profile');
      }
    }
    // Publication performs the current inclusion proof. Stored snapshots retain the
    // basic-type contract accepted by earlier runtimes without rewriting their identity.
    const compatible = (supplied: Record<string, unknown>, accepted: Record<string, unknown>) =>
      schemaSubset(supplied, accepted) || options.published === true && digest(supplied.type ?? null) === digest(accepted.type ?? null);
    for (const type of this.objects.values()) {
      if (this.interfaces.has(type.apiName)) throw new Error('Object and interface names must be distinct');
      const pk = type.properties[type.primaryKey];
      if (pk?.derived || (pk?.schema.type !== 'string' && pk?.schema.type !== 'integer') || !pk?.required)
        throw new Error(`Missing required string or integer primaryKey on ${type.apiName}`);
      const title = type.properties[type.titleProperty];
      if (title?.derived || title?.schema.type !== 'string' || !title?.required)
        throw new Error(`Missing required string key on ${type.apiName}`);
      if (type.classificationProperty && (!type.properties[type.classificationProperty]
          || type.properties[type.classificationProperty]?.derived)) throw new Error(`Missing stored classification property on ${type.apiName}`);
      this.objectValidators.set(type.apiName, z.strictObject(Object.fromEntries(Object.entries(type.properties).filter(([,property])=>!property.derived)
        .map(([name, property]) => [name, property.required ? validator(property.schema) : validator(property.schema).optional()]))));
    }
    for (const link of this.links.values()) {
      this.object(link.from.type); this.object(link.to.type);
      for (const side of [link.from, link.to]) {
        const same = [...this.links.values()].flatMap(item => [item.from, item.to]).filter(item => item.type === side.type && item.name === side.name);
        if (same.length !== 1) throw new Error(`Ambiguous relationship ${side.type}.${side.name}`);
      }
      for (const [propName, prop] of Object.entries(link.properties ?? {})) {
        if (prop.derived) throw new Error(`Link property ${link.apiName}.${propName} cannot be derived`);
        validator(prop.schema);
      }
      this.linkValidators.set(link.apiName, z.strictObject(Object.fromEntries(Object.entries(link.properties ?? {})
        .map(([propName, prop]) => [propName, prop.required ? validator(prop.schema) : validator(prop.schema).optional()]))));
    }
    for (const type of this.objects.values()) for (const [name, mapping] of Object.entries(type.interfaces)) {
      const contract = required(this.interfaces, name);
      for (const [alias, property] of Object.entries(contract.properties)) {
        const local = mapping.properties[alias];
        if (!local && contract.optionalProperties.includes(alias)) continue;
        if (!local || !type.properties[local] || !compatible(type.properties[local]!.schema, property.schema)) throw new Error(`Invalid property mapping ${type.apiName}.${alias}`);
        if (property.derived && !type.properties[local]!.derived) throw new Error('Derived Interface properties require a derived implementation');
      }
      if (Object.keys(mapping.properties).some(name => !contract.properties[name])) throw new Error('Unknown interface property');
      for (const [alias, constraint] of Object.entries(contract.links)) {
        const local = mapping.links[alias];
        if (!local && !constraint.required) continue;
        const navigation = this.navigation(type.apiName, local ?? '');
        if (!this.implements(navigation.target, constraint.target) || navigation.cardinality !== constraint.cardinality) throw new Error(`Invalid link mapping ${type.apiName}.${alias}`);
      }
      for (const [alias, constraint] of Object.entries(contract.actions)) {
        const local = mapping.actions[alias];
        if (!local && !constraint.required) continue;
        if (!local) throw new Error(`Missing action mapping ${type.apiName}.${alias}`);
        const action = this.action(local.action);
        const expected = constraint.parameters.properties as Record<string, Record<string,unknown>> ?? {};
        const actual = action.parameters.properties as Record<string, Record<string,unknown>> ?? {};
        const expectedRequired = new Set(constraint.parameters.required as string[] ?? []);
        const actualRequired = new Set(action.parameters.required as string[] ?? []);
        const targets = Object.values(local.parameters);
        // Each implementing type maps the constraint to an Action of its own, as with Palantir
        // action type constraints. Only a sole parameter able to hold the selected object may narrow
        // to this type; Actions.checkInput still checks every object reference at execution.
        const own = Object.keys(constraint.objectParameters).filter(name => this.implements(type.apiName, constraint.objectParameters[name]!));
        if (new Set(targets).size !== targets.length) throw new Error('An action parameter can satisfy one interface parameter');
        for (const parameter of expectedRequired) if (!local.parameters[parameter]) throw new Error('Incompatible action parameters');
        for (const [parameter,target] of Object.entries(local.parameters)) {
          if (!expected[parameter] || !actual[target] || !compatible(expected[parameter],actual[target])) throw new Error('Incompatible action parameter constraints');
          if (actualRequired.has(target) && !expectedRequired.has(parameter) && !Object.hasOwn(actual[target],'default') && !Object.hasOwn(expected[parameter],'default')) throw new Error('Optional Interface input cannot satisfy a required Action input');
          const objectType=constraint.objectParameters[parameter],targetType=action.objectParameters[target];
          const candidates = own.length === 1 && own[0] === parameter ? [type.apiName] : objectType ? this.concreteTypes(objectType) : [];
          if (objectType && (!targetType || !candidates.every(candidate=>this.implements(candidate,targetType)))) throw new Error(`Incompatible Action object parameter type for ${type.apiName}.${alias}`);
          if (!options.published && targetType && !objectType) throw new Error(`Incompatible Action object parameter type for ${type.apiName}.${alias}`);
        }
        for(const parameter of actualRequired)if(!targets.includes(parameter)&&!Object.hasOwn(actual[parameter]??{},'default'))throw new Error('Action requires an unmapped parameter');
        if (!options.published) {
          if (Object.keys(action.objectParameters).some(parameter => !targets.includes(parameter)))
            throw new Error('Action requires an unmapped object parameter');
          if (!actionParametersCompatible(constraint.parameters, action.parameters, local.parameters))
            throw new Error('Incompatible action parameter constraints for ' + type.apiName + '.' + alias);
        }
      }
    }
    if (!options.published) validateDerivedProperties(this, validator);
    for (const action of this.actions.values()) {
      if (new Set(action.effects?.map(effect => effect.name)).size !== (action.effects?.length ?? 0)) throw new Error('Duplicate Action effect name');
      for (const effect of action.effects ?? []) {
        if (!('webhook' in effect) || !effect.webhook.function) continue;
        const fn = required(this.functions, effect.webhook.function);
        if (fn.implementation?.kind !== 'component' || fn.source || fn.edits)
          throw new Error('A webhook formatter requires a component Function without Source access or edits');
      }
      if (action.reservation) {
        const { holderParameter, allocationsParameter, sharedSource, confirmationEffect } = action.reservation;
        if (!action.objectParameters[holderParameter] || !Object.hasOwn(action.parameters.properties ?? {}, allocationsParameter))
          throw new Error('A reservation requires a typed holder and an allocations parameter');
        if (sharedSource) required(this.sources, sharedSource);
        if (confirmationEffect && !action.effects?.some(effect=>effect.name===confirmationEffect))
          throw new Error('A reservation confirmation effect must belong to the published Action');
      }
      validator(action.parameters);
      for (const rule of action.rules ?? []) {
        if (rule.op === 'editObject' && rule.expectedProperties &&
            JSON.stringify(Object.keys(rule.expectedProperties).sort()) !== JSON.stringify(Object.keys(rule.properties).sort()))
          throw new InvalidInput('An edit must compare every property it changes');
      }
      for (const type of Object.values(action.objectParameters)) this.concreteTypes(type);
      for (const criterion of action.submissionCriteria) acceptedVersion(action.apiName, required(this.functions, criterion.function), criterion.functionVersion);
      if (action.function && !acceptedVersion(action.apiName, required(this.functions, action.function), action.functionVersion).edits)
        throw new Error('Function-backed Actions require an ontology edit Function');
      for (const rule of action.rules ?? []) {
        if (rule.op === 'createObject') {
          const object = this.object(rule.object.type);
          if (Object.keys(rule.properties).some(name => !object.properties[name])) throw new Error('Action writes an undeclared property');
        }
        if (rule.op === 'applyScenario') { for(const name of rule.objectTypes)this.object(name);for(const name of rule.linkTypes)required(this.links,name); }
        if (rule.op === 'reviewScenario') this.object('OntologyScenario');
        if (rule.op === 'addLink' || rule.op === 'removeLink') {
          const link = required(this.links, rule.link);
          if (rule.from.type !== link.from.type || rule.to.type !== link.to.type) throw new Error('Action link endpoints differ from the Link Type');
        }
      }
    }
    for (const source of this.sources.values()) {
      const type = this.object(source.objectType);
      required(this.functions, source.function);
      if (Object.keys(source.properties).some(name => !type.properties[name] || type.properties[name]?.derived)) throw new Error('Datasource maps an unknown property');
      if (Object.entries(type.properties).some(([name, property]) => property.required && !property.derived && !source.properties[name])) throw new Error('Datasource lacks a required property mapping');
    }
    for (const fn of this.functions.values()) {
      validator(fn.parameters); validator(fn.returns);
      const resources={objectTypes:this.objects,interfaceTypes:this.interfaces,linkTypes:this.links,functions:this.functions,dataSources:this.sources,actions:this.actions};
      for(const [kind,names] of Object.entries(fn.dependencies??{}))for(const name of names){
        if(!(resources[kind as keyof typeof resources] as ReadonlyMap<string,unknown>).has(name))throw new Error(`Unknown Function dependency ${fn.apiName}: ${kind}/${name}`);
      }
      if (fn.implementation?.kind === 'ontology_sql') {
        parseOntologySql(fn.implementation.sql, this);
      }
    }
    for (const [type, definition] of this.objects) {
      processLogTarget(this, type);
      if (definition.machinery) validateMachineryModel(this, type, definition.machinery);
    }
    compileMachineryExecution(this);
    // Process containers nest through subprocesses; a container cannot contain itself. Releases published before this
    // check load as they are, like derived properties.
    if (!options.published) {
      const children = (type: string) => this.objects.get(type)?.machinery?.subprocesses?.map(child => child.process) ?? [];
      const settled = new Set<string>();
      const visit = (type: string, path: Set<string>) => {
        if (path.has(type)) throw new Error('Machinery subprocesses must not form a cycle: ' + [...path, type].join(' → '));
        if (settled.has(type)) return;
        for (const child of children(type)) visit(child, new Set([...path, type]));
        settled.add(type);
      };
      for (const type of this.objects.keys()) visit(type, new Set());
    }
    for (const policy of this.decisionPolicies.values()) {
      const decisionType = this.object(policy.decisionType);
      const observationType = this.object(policy.observationType);
      if (!this.implements(decisionType.apiName, decisionRecordInterfaceName))
        throw new Error(`DecisionPolicy ${policy.apiName} requires ${policy.decisionType} to implement ${decisionRecordInterfaceName}`);
      if (!this.implements(observationType.apiName, decisionOutcomeObservationInterfaceName))
        throw new Error(`DecisionPolicy ${policy.apiName} requires ${policy.observationType} to implement ${decisionOutcomeObservationInterfaceName}`);
      const obsNav = this.navigation(decisionType.apiName, policy.observationLink);
      if (obsNav.target !== observationType.apiName || obsNav.cardinality !== 'one')
        throw new Error(`DecisionPolicy ${policy.apiName} observationLink must target ${policy.observationType} with cardinality one`);
      if (policy.adoptedFromLink) {
        const adoptedNav = this.navigation(decisionType.apiName, policy.adoptedFromLink);
        if (adoptedNav.target !== decisionType.apiName || adoptedNav.cardinality !== 'one')
          throw new Error(`DecisionPolicy ${policy.apiName} adoptedFromLink must target ${policy.decisionType} with cardinality one`);
      }
      const matchFn = required(this.functions, policy.matchFunction);
      if (matchFn.edits || matchFn.source)
        throw new Error(`DecisionPolicy ${policy.apiName} matchFunction must be read-only without external Source access`);
      if (policy.evaluateOutcomeFunction) {
        const evalFn = required(this.functions, policy.evaluateOutcomeFunction);
        if (evalFn.edits || evalFn.source)
          throw new Error(`DecisionPolicy ${policy.apiName} evaluateOutcomeFunction must be read-only without external Source access`);
      }
      if (policy.observationSource) required(this.sources, policy.observationSource);
      if (policy.autoObserve) {
        const target = processLogTarget(this, policy.autoObserve.process);
        if (!target || target.objectType !== decisionType.apiName)
          throw new Error(`DecisionPolicy ${policy.apiName} autoObserve.process must be a ProcessLog targeting ${policy.decisionType}`);
      }
    }
  }
  object(name: string) {
    const object = this.objects.get(name);
    if (!object) throw new NotFound(`Unknown ontology resource ${name}`);
    return object;
  }
  action(name: string) {
    const action = this.actions.get(name);
    if (!action) throw new NotFound(`Unknown ontology resource ${name}`);
    return action;
  }
  implements(type: string, target: string) { return type === target || Object.hasOwn(this.object(type).interfaces, target); }
  concreteTypes(target: string): string[] {
    if (!this.objects.has(target) && !this.interfaces.has(target)) throw new NotFound(`Unknown type ${target}`);
    return [...this.objects.keys()].filter(type => this.implements(type, target));
  }
  propertyName(type: string, view: string, property: string): string | undefined {
    if (type === view) { if (!Object.hasOwn(this.object(type).properties, property)) throw new InvalidInput('Unknown property ' + type + '.' + property); return property; }
    const mapping = this.object(type).interfaces[view];
    if (!mapping || !Object.hasOwn(required(this.interfaces, view).properties, property)) throw new InvalidInput('Unknown interface property ' + view + '.' + property);
    return Object.hasOwn(mapping.properties, property) ? mapping.properties[property] : undefined;
  }
  propertyPath(view: string, path: string): Record<string, unknown> {
    const [name, ...fields] = propertyPathSchema.parse(path).split('.');
    const definitions = this.interfaces.get(view)?.properties ?? this.object(view).properties;
    let schema = Object.hasOwn(definitions, name!) ? definitions[name!]!.schema : undefined;
    for (const field of fields) schema = schema && fieldSchema(schema, field);
    if (!schema) throw new InvalidInput('Unknown property ' + view + '.' + path);
    return schema;
  }
  parseObject(ref: ObjectRef, properties: Record<string, unknown>): Record<string, unknown> {
    const objectDef = this.object(ref.type);
    const pkValue = properties[objectDef.primaryKey];
    const pkType = objectDef.properties[objectDef.primaryKey]?.schema.type;
    const pkMatches = pkType === 'integer'
      ? (typeof pkValue === 'number' && Number.isInteger(pkValue) && String(pkValue) === ref.id)
      : pkValue === ref.id;
    if (!pkMatches) throw new Error('Primary key differs from object reference');
    const value = this.objectValidators.get(ref.type)!.parse(properties) as Record<string, unknown>;
    for (const [name, mapping] of Object.entries(this.object(ref.type).interfaces)) {
      for (const [alias, local] of Object.entries(mapping.properties)) {
        const property = required(this.interfaces, name).properties[alias]!;
        if (value[local] !== undefined || property.required && !this.object(ref.type).properties[local]?.derived) validator(property.schema).parse(value[local]);
      }
    }
    return value;
  }
  parseLinkProperties(type: string, properties?: Record<string, unknown>): Record<string, unknown> | undefined {
    if (!this.links.has(type)) throw new NotFound(`Unknown link type ${type}`);
    const parsed = this.linkValidators.get(type)!.parse(properties ?? {}) as Record<string, unknown>;
    const cleaned = Object.fromEntries(Object.entries(parsed).filter(([, val]) => val !== undefined));
    return Object.keys(cleaned).length ? cleaned : undefined;
  }
  navigation(type: string, name: string, view = type) {
    const actual = view === type ? name : this.object(type).interfaces[view]?.links[name];
    for (const link of this.links.values()) {
      if (link.from.type === type && link.from.name === actual) return { link: link.apiName, forward: true, target: link.to.type, cardinality: link.from.cardinality };
      if (link.to.type === type && link.to.name === actual) return { link: link.apiName, forward: false, target: link.from.type, cardinality: link.to.cardinality };
    }
    throw new InvalidInput(`Unknown relationship ${view}.${name}`);
  }
  resolveAction(ref: ObjectRef, interfaceName: string, name: string, input: Record<string, unknown>) {
    const contract = this.interfaces.get(interfaceName)?.actions[name];
    const mapping = this.object(ref.type).interfaces[interfaceName]?.actions[name];
    if (!contract || !mapping) throw new NotFound('Interface action is unavailable');
    const supplied = validator(contract.parameters).parse(input) as Record<string, unknown>;
    const subjects = Object.keys(contract.objectParameters).filter(parameter => this.implements(ref.type, contract.objectParameters[parameter]!));
    if (!subjects.some(parameter => digest(supplied[parameter]) === digest(ref))) throw new InvalidInput('Interface action must bind the selected object');
    return { action: mapping.action, input: Object.fromEntries(Object.entries(mapping.parameters)
      .flatMap(([alias, local]) => supplied[alias] === undefined ? [] : [[local, supplied[alias]]])) };
  }
  resolveTypeAction(type: string, interfaceName: string, name: string, input: Record<string, unknown>) {
    const contract = this.interfaces.get(interfaceName)?.actions[name];
    const mapping = this.object(type).interfaces[interfaceName]?.actions[name];
    if (!contract || !mapping) throw new NotFound('Interface action is unavailable');
    const supplied = validator(contract.parameters).parse(input) as Record<string, unknown>;
    return { action: mapping.action, input: Object.fromEntries(Object.entries(mapping.parameters)
      .flatMap(([alias, local]) => supplied[alias] === undefined ? [] : [[local, supplied[alias]]])) };
  }
}


export type SqlParamValue = string | number | boolean | null;

export interface ParsedOntologySql {
  sql: string;
  objectTypes: string[];
  interfaces: string[];
  linkTypes: string[];
  declaredDefaults: Record<string, SqlParamValue>;
  parameterNames: string[];
}

type SqlTokenKind = 'word' | 'dquote' | 'bquote' | 'string' | 'param' | 'number' | 'punct' | 'other';
interface SqlToken {
  kind: SqlTokenKind;
  raw: string;
  value: string;
  upper: string;
}

const FORBIDDEN_SQL_KEYWORDS = new Set([
  'INSERT', 'UPDATE', 'DELETE', 'MERGE', 'CREATE', 'DROP', 'ALTER', 'TRUNCATE',
  'COPY', 'GRANT', 'REVOKE', 'SET', 'RESET', 'SHOW', 'PRAGMA', 'ATTACH', 'DETACH',
  'CALL', 'EXEC', 'EXECUTE', 'EXPLAIN', 'VACUUM', 'ANALYZE', 'LOAD', 'INSTALL', 'INTO',
]);

const FORBIDDEN_SQL_SCHEMAS = new Set([
  'information_schema', 'pg_catalog', 'pg_toast', 'datafusion', 'sys',
]);

const TABLE_CLAUSE_STOP_WORDS = new Set([
  'WHERE', 'GROUP', 'ORDER', 'HAVING', 'LIMIT', 'OFFSET', 'FETCH', 'UNION',
  'INTERSECT', 'EXCEPT', 'ON', 'USING', 'INNER', 'LEFT', 'RIGHT', 'FULL',
  'CROSS', 'NATURAL', 'JOIN', 'OUTER', 'SET', 'VALUES', 'WINDOW', 'QUALIFY',
]);

function tokenizeOntologySql(input: string): SqlToken[] {
  const tokens: SqlToken[] = [];
  let i = 0;
  const n = input.length;
  while (i < n) {
    const ch = input[i]!;
    if (/\s/.test(ch)) { i++; continue; }
    // Line comment --
    if (ch === '-' && input[i + 1] === '-') {
      i += 2;
      while (i < n && input[i] !== '\n') i++;
      continue;
    }
    // Block comment /* ... */
    if (ch === '/' && input[i + 1] === '*') {
      const end = input.indexOf('*/', i + 2);
      if (end === -1) throw new InvalidInput('Unterminated SQL block comment');
      i = end + 2;
      continue;
    }
    // Single-quoted string literal
    if (ch === "'") {
      let j = i + 1;
      let val = '';
      while (j < n) {
        if (input[j] === "'") {
          if (input[j + 1] === "'") { val += "'"; j += 2; continue; }
          break;
        }
        val += input[j]!;
        j++;
      }
      if (j >= n || input[j] !== "'") throw new InvalidInput('Unterminated SQL string literal');
      const raw = input.slice(i, j + 1);
      tokens.push({ kind: 'string', raw, value: val, upper: '' });
      i = j + 1;
      continue;
    }
    // Double-quoted identifier
    if (ch === '"') {
      let j = i + 1;
      let val = '';
      while (j < n) {
        if (input[j] === '"') {
          if (input[j + 1] === '"') { val += '"'; j += 2; continue; }
          break;
        }
        val += input[j]!;
        j++;
      }
      if (j >= n || input[j] !== '"') throw new InvalidInput('Unterminated double-quoted SQL identifier');
      const raw = input.slice(i, j + 1);
      tokens.push({ kind: 'dquote', raw, value: val, upper: val.toUpperCase() });
      i = j + 1;
      continue;
    }
    // Backtick-quoted identifier
    if (ch === '`') {
      let j = i + 1;
      let val = '';
      while (j < n) {
        if (input[j] === '`') {
          if (input[j + 1] === '`') { val += '`'; j += 2; continue; }
          break;
        }
        val += input[j]!;
        j++;
      }
      if (j >= n || input[j] !== '`') throw new InvalidInput('Unterminated backtick SQL identifier');
      const raw = '"' + val.replaceAll('"', '""') + '"';
      tokens.push({ kind: 'bquote', raw, value: val, upper: val.toUpperCase() });
      i = j + 1;
      continue;
    }
    // Named parameter @name or $name
    if ((ch === '@' || ch === '$') && i + 1 < n && /[A-Za-z_]/.test(input[i + 1]!)) {
      let j = i + 2;
      while (j < n && /[A-Za-z0-9_]/.test(input[j]!)) j++;
      const name = input.slice(i + 1, j);
      tokens.push({ kind: 'param', raw: '$' + name, value: name, upper: name.toUpperCase() });
      i = j;
      continue;
    }
    // Number literal
    if (/[0-9]/.test(ch)) {
      let j = i + 1;
      while (j < n && /[0-9._eE+-]/.test(input[j]!)) {
        if ((input[j] === '+' || input[j] === '-') && input[j - 1] !== 'e' && input[j - 1] !== 'E') break;
        j++;
      }
      const raw = input.slice(i, j);
      tokens.push({ kind: 'number', raw, value: raw, upper: raw });
      i = j;
      continue;
    }
    // Word / unquoted identifier
    if (/[A-Za-z_]/.test(ch)) {
      let j = i + 1;
      while (j < n && /[A-Za-z0-9_$]/.test(input[j]!)) j++;
      const raw = input.slice(i, j);
      tokens.push({ kind: 'word', raw, value: raw, upper: raw.toUpperCase() });
      i = j;
      continue;
    }
    // Multi-char operators or single punct
    const two = input.slice(i, i + 2);
    if (['<=', '>=', '<>', '!=', '||', '::'].includes(two)) {
      tokens.push({ kind: 'other', raw: two, value: two, upper: two });
      i += 2;
      continue;
    }
    if ('(),.;'.includes(ch)) {
      tokens.push({ kind: 'punct', raw: ch, value: ch, upper: ch });
    } else {
      tokens.push({ kind: 'other', raw: ch, value: ch, upper: ch });
    }
    i++;
  }
  return tokens;
}

function quoteIdent(name: string): string {
  return '"' + name.replaceAll('"', '""') + '"';
}

function isIdentToken(tok: SqlToken | undefined): tok is SqlToken {
  return Boolean(tok && (tok.kind === 'word' || tok.kind === 'dquote' || tok.kind === 'bquote'));
}

function parseDeclareLiteral(tokens: SqlToken[], start: number): { value: SqlParamValue; next: number } {
  const tok = tokens[start];
  if (!tok) throw new InvalidInput('Missing default value in DECLARE statement');
  if (tok.kind === 'string') return { value: tok.value, next: start + 1 };
  if (tok.kind === 'number') {
    const num = Number(tok.value);
    if (!Number.isFinite(num)) throw new InvalidInput(`Invalid numeric default in DECLARE: ${tok.raw}`);
    return { value: num, next: start + 1 };
  }
  if (tok.kind === 'other' && (tok.raw === '-' || tok.raw === '+') && tokens[start + 1]?.kind === 'number') {
    const num = Number((tok.raw === '-' ? '-' : '') + tokens[start + 1]!.value);
    if (!Number.isFinite(num)) throw new InvalidInput(`Invalid numeric default in DECLARE`);
    return { value: num, next: start + 2 };
  }
  if (tok.kind === 'word' && tok.upper === 'TRUE') return { value: true, next: start + 1 };
  if (tok.kind === 'word' && tok.upper === 'FALSE') return { value: false, next: start + 1 };
  if (tok.kind === 'word' && tok.upper === 'NULL') return { value: null, next: start + 1 };
  throw new InvalidInput(`Unsupported DECLARE default literal: ${tok.raw}`);
}

/**
 * Parses, validates, and normalizes read-only Ontology SQL:
 * - Rejects DDL, DML, system catalogs (`information_schema`, `pg_catalog`), and multi-statement queries.
 * - Extracts leading `DECLARE @param TYPE [= default];` statements and normalizes `@param` -> `$param`.
 * - Normalizes backtick identifiers and `<Ontology>.<Type>` prefixes to double-quoted exact API names.
 * - Extracts referenced ObjectTypes, Interfaces, and LinkTypes (`"links"."<LinkType>"`).
 */
export function parseOntologySql(
  rawSql: string,
  model: Pick<Ontology, 'document' | 'objects' | 'interfaces' | 'links'>,
): ParsedOntologySql {
  if (!rawSql || !rawSql.trim()) throw new InvalidInput('SQL query must not be empty');
  const allTokens = tokenizeOntologySql(rawSql);
  if (!allTokens.length) throw new InvalidInput('SQL query must not be empty');

  // 1. Parse optional leading DECLARE @param TYPE [= default]; statements
  const declaredDefaults: Record<string, SqlParamValue> = {};
  let pos = 0;
  while (pos < allTokens.length && allTokens[pos]!.kind === 'word' && allTokens[pos]!.upper === 'DECLARE') {
    pos++;
    const paramTok = allTokens[pos];
    if (!paramTok || paramTok.kind !== 'param') {
      throw new InvalidInput('DECLARE requires a parameter name such as @param');
    }
    const paramName = paramTok.value;
    pos++;
    // Skip SQL type specification (e.g. INT, VARCHAR(64), DOUBLE PRECISION) until '=' or ';'
    let typeTokens = 0;
    while (pos < allTokens.length) {
      const t = allTokens[pos]!;
      if (t.raw === '=' || t.raw === ';') break;
      if (t.raw === '(') {
        let depth = 1;
        pos++;
        while (pos < allTokens.length && depth > 0) {
          if (allTokens[pos]!.raw === '(') depth++;
          else if (allTokens[pos]!.raw === ')') depth--;
          pos++;
        }
        typeTokens++;
        continue;
      }
      typeTokens++;
      pos++;
    }
    if (typeTokens === 0) throw new InvalidInput(`DECLARE @${paramName} is missing a type`);
    if (allTokens[pos]?.raw === '=') {
      pos++;
      const lit = parseDeclareLiteral(allTokens, pos);
      declaredDefaults[paramName] = lit.value;
      pos = lit.next;
    }
    if (allTokens[pos]?.raw !== ';') {
      throw new InvalidInput(`DECLARE @${paramName} must end with a semicolon`);
    }
    pos++;
  }

  // Strip optional trailing semicolon
  let end = allTokens.length;
  if (end > pos && allTokens[end - 1]!.raw === ';') end--;
  const tokens = allTokens.slice(pos, end);
  if (!tokens.length) throw new InvalidInput('SQL query must contain a SELECT statement');

  // 2. Enforce single read-only SELECT / WITH statement
  const first = tokens[0]!;
  if (first.kind !== 'word' || (first.upper !== 'SELECT' && first.upper !== 'WITH')) {
    throw new InvalidInput('Ontology SQL only allows read-only SELECT or WITH queries');
  }
  const parameterNames = new Set<string>();
  for (let i = 0; i < tokens.length; i++) {
    const tok = tokens[i]!;
    if (tok.kind === 'punct' && tok.raw === ';') {
      throw new InvalidInput('Multiple SQL statements are not allowed');
    }
    if (tok.kind === 'word' && FORBIDDEN_SQL_KEYWORDS.has(tok.upper)) {
      throw new InvalidInput(`Forbidden SQL keyword: ${tok.upper}`);
    }
    if ((tok.kind === 'word' || tok.kind === 'dquote' || tok.kind === 'bquote')
      && FORBIDDEN_SQL_SCHEMAS.has(tok.value.toLowerCase())
      && tokens[i + 1]?.raw === '.') {
      throw new InvalidInput(`Access to system schema "${tok.value}" is forbidden`);
    }
    if (tok.kind === 'param') {
      parameterNames.add(tok.value);
    }
  }

  // 3. Collect CTE names from WITH clauses
  const cteNames = new Set<string>();
  if (first.upper === 'WITH') {
    let i = 1;
    if (tokens[i]?.kind === 'word' && tokens[i]!.upper === 'RECURSIVE') i++;
    while (i < tokens.length) {
      const nameTok = tokens[i];
      if (!isIdentToken(nameTok)) break;
      cteNames.add(nameTok.value.toLowerCase());
      i++;
      // Optional column list (c1, c2)
      if (tokens[i]?.raw === '(') {
        let depth = 1;
        i++;
        while (i < tokens.length && depth > 0) {
          if (tokens[i]!.raw === '(') depth++;
          else if (tokens[i]!.raw === ')') depth--;
          i++;
        }
      }
      if (tokens[i]?.kind === 'word' && tokens[i]!.upper === 'AS') {
        i++;
        // Optional MATERIALIZED / NOT MATERIALIZED
        if (tokens[i]?.kind === 'word' && tokens[i]!.upper === 'NOT') i++;
        if (tokens[i]?.kind === 'word' && tokens[i]!.upper === 'MATERIALIZED') i++;
        if (tokens[i]?.raw === '(') {
          let depth = 1;
          i++;
          while (i < tokens.length && depth > 0) {
            if (tokens[i]!.raw === '(') depth++;
            else if (tokens[i]!.raw === ')') depth--;
            i++;
          }
        }
      }
      if (tokens[i]?.raw === ',') { i++; continue; }
      break;
    }
  }

  // Case-insensitive lookup maps for unquoted identifiers
  const objectByLower = new Map<string, string>();
  for (const name of model.objects.keys()) objectByLower.set(name.toLowerCase(), name);
  const ifaceByLower = new Map<string, string>();
  for (const name of model.interfaces.keys()) ifaceByLower.set(name.toLowerCase(), name);
  const linkByLower = new Map<string, string>();
  for (const name of model.links.keys()) linkByLower.set(name.toLowerCase(), name);

  const objectTypes = new Set<string>();
  const interfaces = new Set<string>();
  const linkTypes = new Set<string>();

  const resolveObjectOrInterface = (tok: SqlToken): string => {
    const exact = tok.value;
    if (model.objects.has(exact)) { objectTypes.add(exact); return exact; }
    if (model.interfaces.has(exact)) { interfaces.add(exact); return exact; }
    if (tok.kind === 'word') {
      const lower = exact.toLowerCase();
      const obj = objectByLower.get(lower);
      if (obj) { objectTypes.add(obj); return obj; }
      const iface = ifaceByLower.get(lower);
      if (iface) { interfaces.add(iface); return iface; }
    }
    throw new InvalidInput(`Unknown Ontology table: ${tok.value}`);
  };

  const resolveLink = (tok: SqlToken): string => {
    const exact = tok.value;
    if (model.links.has(exact)) { linkTypes.add(exact); return exact; }
    if (tok.kind === 'word') {
      const link = linkByLower.get(exact.toLowerCase());
      if (link) { linkTypes.add(link); return link; }
    }
    throw new InvalidInput(`Unknown Ontology link type: ${tok.value}`);
  };

  // 4. Scan FROM / JOIN table references and build normalized token stream
  const EXPR_FROM_FUNCTIONS = new Set(['EXTRACT', 'TRIM', 'SUBSTRING', 'OVERLAY', 'POSITION']);
  const out: string[] = [];
  const parenStack: string[] = [];
  const expectTableAfter = (idx: number): boolean => {
    const prev = tokens[idx];
    if (!prev || prev.kind !== 'word') return false;
    if (prev.upper === 'JOIN') return true;
    if (prev.upper === 'FROM') {
      const enclosing = parenStack[parenStack.length - 1];
      if (enclosing && EXPR_FROM_FUNCTIONS.has(enclosing)) return false;
      return true;
    }
    return false;
  };

  let i = 0;
  while (i < tokens.length) {
    const tok = tokens[i]!;
    if (tok.raw === '(') {
      const prevTok = i > 0 ? tokens[i - 1] : undefined;
      parenStack.push(prevTok?.kind === 'word' ? prevTok.upper : '');
    } else if (tok.raw === ')' && parenStack.length > 0) {
      parenStack.pop();
    }
    out.push(tok.raw);
    if (expectTableAfter(i)) {
      // Parse one or more comma-separated table references (only comma-join after FROM)
      const allowComma = tok.upper === 'FROM';
      i++;
      while (i < tokens.length) {
        const cur = tokens[i]!;
        if (cur.raw === '(') {
          // Subquery in FROM/JOIN; stop table-ref parsing here and let outer loop scan inside
          break;
        }
        if (!isIdentToken(cur)) break;
        if (cur.kind === 'word' && TABLE_CLAUSE_STOP_WORDS.has(cur.upper)) break;

        // Check for qualified name: schema.table
        if (tokens[i + 1]?.raw === '.' && isIdentToken(tokens[i + 2])) {
          const schemaTok = cur;
          const tableTok = tokens[i + 2]!;
          const schemaLower = schemaTok.value.toLowerCase();
          if (FORBIDDEN_SQL_SCHEMAS.has(schemaLower)) {
            throw new InvalidInput(`Access to system schema "${schemaTok.value}" is forbidden`);
          }
          if (schemaLower === 'links') {
            const linkName = resolveLink(tableTok);
            out.push('"links"', '.', quoteIdent(linkName));
          } else if (schemaLower === model.document.id.toLowerCase()) {
            const typeName = resolveObjectOrInterface(tableTok);
            out.push(quoteIdent(typeName));
          } else {
            throw new InvalidInput(`Unsupported SQL schema qualifier: ${schemaTok.value}`);
          }
          i += 3;
        } else {
          // Unqualified table or CTE
          if (cteNames.has(cur.value.toLowerCase())) {
            out.push(cur.raw);
          } else {
            const typeName = resolveObjectOrInterface(cur);
            out.push(quoteIdent(typeName));
          }
          i++;
        }

        // Optional table alias: [AS] alias
        if (tokens[i]?.kind === 'word' && tokens[i]!.upper === 'AS' && isIdentToken(tokens[i + 1])) {
          out.push(tokens[i]!.raw, tokens[i + 1]!.raw);
          i += 2;
        } else if (isIdentToken(tokens[i]) && !(tokens[i]!.kind === 'word' && TABLE_CLAUSE_STOP_WORDS.has(tokens[i]!.upper))) {
          out.push(tokens[i]!.raw);
          i++;
        }

        if (allowComma && tokens[i]?.raw === ',') {
          out.push(',');
          i++;
          continue;
        }
        break;
      }
      continue;
    }
    i++;
  }

  // Join tokens with spacing (avoiding spaces around '.' and '(' / ')' where harmless)
  let normalized = '';
  for (let k = 0; k < out.length; k++) {
    const part = out[k]!;
    if (k === 0) {
      normalized = part;
    } else if (part === '.' || out[k - 1] === '.' || part === ',' || part === ')' || out[k - 1] === '(') {
      normalized += part;
    } else {
      normalized += ' ' + part;
    }
  }

  return {
    sql: normalized,
    objectTypes: [...objectTypes].sort(),
    interfaces: [...interfaces].sort(),
    linkTypes: [...linkTypes].sort(),
    declaredDefaults,
    parameterNames: [...parameterNames].sort(),
  };
}
