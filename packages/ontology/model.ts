import { z } from 'zod';
import { satisfies } from './function-versions.js';
import { geospatialFields, validateGeospatialFields } from './geospatial.js';
import { mediaFields, validateMediaFields } from './media.js';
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
import { objectRefSchema, ontologySchema, type NormalizedUniqueKey, type OntologyDocument, type ObjectRef, type UniqueKeyDefinition } from './schema.js';
import { parseOntologySql, type ParsedOntologySql, type SqlParamValue } from './sql.js';

export { parseOntologySql, type ParsedOntologySql, type SqlParamValue };

const validators = new WeakMap<object, z.ZodType>();
export function validator(schema: Record<string, unknown>): z.ZodType {
  let cached = validators.get(schema);
  if (!cached) {
    const structure = z.fromJSONSchema(schema), series = timeSeriesFields(schema), geo = geospatialFields(schema), media = mediaFields(schema);
    cached = series.length || geo.length || media.length
      ? structure.superRefine((value, context) => {
          if (series.length) validateTimeSeriesFields(series, value, context);
          if (geo.length) validateGeospatialFields(geo, value, context);
          if (media.length) validateMediaFields(media, value, context);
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

export function normalizeObjectTypeUniqueKeys(
  apiName: string,
  properties: Record<string, { derived?: unknown }>,
  rawKeys: readonly UniqueKeyDefinition[] | undefined,
): NormalizedUniqueKey[] {
  if (!rawKeys || rawKeys.length === 0) return [];
  const normalized: NormalizedUniqueKey[] = [];
  const seenNames = new Set<string>();
  const seenFieldSets = new Set<string>();
  for (const entry of rawKeys) {
    const fields = Array.isArray(entry) ? entry : entry.fields;
    const keyName = Array.isArray(entry) ? fields.join('_') : entry.name;
    if (fields.length === 0) {
      throw new Error(`Unique key ${apiName}.${keyName} must declare at least one field`);
    }
    if (new Set(fields).size !== fields.length) {
      throw new Error(`Unique key ${apiName}.${keyName} contains duplicate fields`);
    }
    for (const field of fields) {
      const prop = Object.hasOwn(properties, field) ? properties[field] : undefined;
      if (!prop) {
        throw new Error(`Unique key ${apiName}.${keyName} references unknown property ${field}`);
      }
      if (prop.derived) {
        throw new Error(`Unique key ${apiName}.${keyName} cannot include derived property ${field}`);
      }
    }
    if (seenNames.has(keyName)) {
      throw new Error(`Duplicate unique key name ${apiName}.${keyName}`);
    }
    const fieldSetSig = [...fields].sort().join('\0');
    if (seenFieldSets.has(fieldSetSig)) {
      throw new Error(`Duplicate unique key field set on ${apiName} (${fields.join(', ')})`);
    }
    seenNames.add(keyName);
    seenFieldSets.add(fieldSetSig);
    normalized.push({ name: keyName, fields: [...fields] });
  }
  return normalized;
}

export class Ontology {
  readonly document: OntologyDocument;
  readonly resourceDocument: OntologyDocument;
  readonly resolvedDocument: OntologyDocument;
  readonly digest: string;
  readonly objects: ReadonlyMap<string, OntologyDocument['objectTypes'][number]>;
  readonly uniqueKeys: ReadonlyMap<string, readonly NormalizedUniqueKey[]>;
  readonly interfaces: ReadonlyMap<string, OntologyDocument['interfaceTypes'][number]>;
  readonly links: ReadonlyMap<string, OntologyDocument['linkTypes'][number]>;
  readonly functions: ReadonlyMap<string, OntologyDocument['functionTypes'][number]>;
  readonly actions: ReadonlyMap<string, OntologyDocument['actionTypes'][number]>;
  readonly sources: ReadonlyMap<string, OntologyDocument['dataSources'][number]>;
  readonly decisionPolicies: ReadonlyMap<string, NonNullable<OntologyDocument['decisionPolicies']>[number]>;
  readonly sharedPropertyProvenance: ReadonlyMap<string, ReadonlyMap<string, string>>;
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
    const provenance = new Map<string, Map<string, string>>();
    const recordProvenance = (
      typeName: string,
      props: Record<string, { sharedProperty?: string }> | undefined,
      skipExisting = false,
    ) => {
      if (!props || (skipExisting && provenance.has(typeName))) return;
      const entries = new Map<string, string>();
      for (const [propName, prop] of Object.entries(props)) {
        if (prop.sharedProperty) entries.set(propName, prop.sharedProperty);
      }
      if (entries.size) provenance.set(typeName, entries);
    };
    for (const type of this.objects.values()) recordProvenance(type.apiName, type.properties);
    for (const iface of this.interfaces.values()) recordProvenance(iface.apiName, iface.properties);
    for (const link of this.links.values()) recordProvenance(link.apiName, link.properties, true);
    this.sharedPropertyProvenance = provenance;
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
    const uniqueKeysMap = new Map<string, readonly NormalizedUniqueKey[]>();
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
      uniqueKeysMap.set(type.apiName, normalizeObjectTypeUniqueKeys(type.apiName, type.properties, type.uniqueKeys));
      this.objectValidators.set(type.apiName, z.strictObject(Object.fromEntries(Object.entries(type.properties).filter(([,property])=>!property.derived)
        .map(([name, property]) => [name, property.required ? validator(property.schema) : validator(property.schema).optional()]))));
    }
    this.uniqueKeys = uniqueKeysMap;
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
        if (!local && contract.optionalProperties.includes(alias) && !property.required) continue;
        if (!local || !Object.hasOwn(type.properties, local) || !compatible(type.properties[local]!.schema, property.schema)) throw new Error(`Invalid property mapping ${type.apiName}.${alias}`);
        if (property.required && !type.properties[local]!.required) throw new Error(`Required Interface property ${name}.${alias} must map to a required property on ${type.apiName}`);
        if (property.derived && !type.properties[local]!.derived) throw new Error('Derived Interface properties require a derived implementation');
      }
      if (Object.keys(mapping.properties).some(alias => !Object.hasOwn(contract.properties, alias))) throw new Error('Unknown interface property');
      if (Object.keys(mapping.links).some(alias => !Object.hasOwn(contract.links, alias))) throw new Error('Unknown interface link');
      if (Object.keys(mapping.actions).some(alias => !Object.hasOwn(contract.actions, alias))) throw new Error('Unknown interface action');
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
        if (rule.op === 'forEachObject') {
          for (const sub of rule.rules) {
            if (sub.op === 'editObject' && sub.expectedProperties &&
                JSON.stringify(Object.keys(sub.expectedProperties).sort()) !== JSON.stringify(Object.keys(sub.properties).sort()))
              throw new InvalidInput('An edit must compare every property it changes');
          }
        }
      }
      for (const type of Object.values(action.objectParameters)) this.concreteTypes(type);
      const listParams = action.objectListParameters ?? {};
      const actionParamProps =
        action.parameters.properties && typeof action.parameters.properties === 'object' && !Array.isArray(action.parameters.properties)
          ? (action.parameters.properties as Record<string, unknown>)
          : undefined;
      for (const [paramName, type] of Object.entries(listParams)) {
        if (Object.hasOwn(action.objectParameters, paramName)) {
          throw new Error(`Action ${action.apiName} cannot declare ${paramName} in both objectParameters and objectListParameters`);
        }
        this.concreteTypes(type);
        if (actionParamProps) {
          if (!Object.hasOwn(actionParamProps, paramName)) {
            throw new Error(`Action ${action.apiName} objectListParameter ${paramName} is missing from parameters.properties`);
          }
          const paramSchema = actionParamProps[paramName] as Record<string, unknown> | undefined;
          const schemaType = paramSchema?.type;
          const allowsArray = schemaType === undefined
            || schemaType === 'array'
            || (Array.isArray(schemaType) && schemaType.includes('array'))
            || Array.isArray(paramSchema?.anyOf)
            || Array.isArray(paramSchema?.oneOf);
          if (!allowsArray) {
            throw new Error(`Action ${action.apiName} objectListParameter ${paramName} must accept an array`);
          }
        }
      }
      for (const criterion of action.submissionCriteria) acceptedVersion(action.apiName, required(this.functions, criterion.function), criterion.functionVersion);
      if (action.function && !acceptedVersion(action.apiName, required(this.functions, action.function), action.functionVersion).edits)
        throw new Error('Function-backed Actions require an ontology edit Function');
      const structsByName = new Map((this.resolvedDocument.structTypes ?? []).map(item => [item.apiName, item]));
      const resolveRuleTargets = (
        ruleObject: { parameter: string; path?: string[] },
        op: string,
        scopedObjectParams: Record<string, string> = action.objectParameters,
        extraBoundParam?: string,
      ) => {
        if (ruleObject.path?.length || !Object.hasOwn(scopedObjectParams, ruleObject.parameter)) {
          throw new Error(`Action ${action.apiName} ${op} requires an objectParameter for ${ruleObject.parameter}`);
        }
        if (ruleObject.parameter !== extraBoundParam && actionParamProps && !Object.hasOwn(actionParamProps, ruleObject.parameter)) {
          throw new Error(`Action ${action.apiName} ${op} references undeclared parameter ${ruleObject.parameter}`);
        }
        const targetType = scopedObjectParams[ruleObject.parameter]!;
        if (this.objects.has(targetType)) return [this.object(targetType)];
        const concrete = this.concreteTypes(targetType).map(typeName => this.object(typeName));
        if (concrete.length) return concrete;
        const iface = this.interfaces.get(targetType);
        return iface ? [iface] : [];
      };
      const validateLinkRule = (
        rule: {
          op: 'addLink' | 'removeLink';
          link: string;
          from: { type: string; id: unknown } | { parameter: string; path?: string[] };
          to: { type: string; id: unknown } | { parameter: string; path?: string[] };
          properties?: Record<string, unknown>;
        },
        scopedObjectParams: Record<string, string> = action.objectParameters,
        extraBoundParam?: string,
      ) => {
        const link = required(this.links, rule.link);
        const checkEndpoint = (endpoint: typeof rule.from, expectedType: string) => {
          if ('type' in endpoint) {
            if (endpoint.type !== expectedType) throw new Error('Action link endpoints differ from the Link Type');
          } else {
            const targets = resolveRuleTargets(endpoint, rule.op, scopedObjectParams, extraBoundParam);
            if (!targets.length || !targets.every(t => t.apiName === expectedType || (this.objects.has(t.apiName) && this.implements(t.apiName, expectedType)))) {
              throw new Error('Action link endpoints differ from the Link Type');
            }
          }
        };
        checkEndpoint(rule.from, link.from.type);
        checkEndpoint(rule.to, link.to.type);
        if (rule.op === 'addLink') {
          const linkProps = link.properties;
          if (rule.properties !== undefined) {
            if (!linkProps || Object.keys(linkProps).length === 0) {
              throw new Error(`Action ${action.apiName} addLink supplies properties for Link Type ${link.apiName} which declares none`);
            }
            for (const propName of Object.keys(rule.properties)) {
              if (!Object.hasOwn(linkProps, propName)) {
                throw new Error(`Action ${action.apiName} addLink writes an undeclared link property ${link.apiName}.${propName}`);
              }
            }
          }
          if (!options.published && linkProps) {
            for (const [propName, prop] of Object.entries(linkProps)) {
              if (prop.required && (!rule.properties || !Object.hasOwn(rule.properties, propName))) {
                throw new Error(`Action ${action.apiName} addLink lacks required link property ${link.apiName}.${propName}`);
              }
            }
          }
        }
      };
      const validateMutationRule = (
        rule: { op: 'editObject'; object: { parameter: string; path?: string[] }; properties: Record<string, unknown> }
          | { op: 'deleteObject'; object: { parameter: string; path?: string[] } }
          | { op: 'editStruct'; object: { parameter: string; path?: string[] }; property: string; fields: Record<string, unknown> },
        scopedObjectParams: Record<string, string> = action.objectParameters,
        extraBoundParam?: string,
      ) => {
        if (rule.op === 'editObject') {
          const targets = resolveRuleTargets(rule.object, 'editObject', scopedObjectParams, extraBoundParam);
          for (const target of targets) {
            for (const propName of Object.keys(rule.properties)) {
              if (!Object.hasOwn(target.properties, propName))
                throw new Error(`Action ${action.apiName} editObject writes an undeclared property ${target.apiName}.${propName}`);
              if (target.properties[propName]!.derived)
                throw new Error(`Action ${action.apiName} editObject cannot write derived property ${target.apiName}.${propName}`);
            }
          }
        } else if (rule.op === 'deleteObject') {
          resolveRuleTargets(rule.object, 'deleteObject', scopedObjectParams, extraBoundParam);
        } else if (rule.op === 'editStruct') {
          const targets = resolveRuleTargets(rule.object, 'editStruct', scopedObjectParams, extraBoundParam);
          for (const target of targets) {
            const prop = Object.hasOwn(target.properties, rule.property) ? target.properties[rule.property] : undefined;
            if (!prop) throw new Error(`Action ${action.apiName} editStruct references unknown property ${target.apiName}.${rule.property}`);
            if (prop.derived) throw new Error(`Action ${action.apiName} editStruct cannot edit derived property ${target.apiName}.${rule.property}`);
            if (!prop.struct || prop.struct.array)
              throw new Error(`Action ${action.apiName} editStruct requires a non-array struct property on ${target.apiName}.${rule.property}`);
            const structDef = structsByName.get(prop.struct.type);
            if (!structDef) throw new Error(`Unknown Struct Type ${prop.struct.type}`);
            for (const fieldName of Object.keys(rule.fields)) {
              if (!Object.hasOwn(structDef.fields, fieldName))
                throw new Error(`Action ${action.apiName} editStruct writes unknown struct field ${structDef.apiName}.${fieldName}`);
            }
          }
        }
      };
      for (const rule of action.rules ?? []) {
        if (rule.op === 'createObject') {
          const object = this.object(rule.object.type);
          for (const propName of Object.keys(rule.properties)) {
            if (!Object.hasOwn(object.properties, propName)) throw new Error('Action writes an undeclared property');
            if (object.properties[propName]!.derived)
              throw new Error(`Action ${action.apiName} createObject cannot write derived property ${object.apiName}.${propName}`);
          }
          if (!options.published) {
            for (const [propName, prop] of Object.entries(object.properties)) {
              if (prop.required && !prop.derived && !Object.hasOwn(rule.properties, propName))
                throw new Error(`Action ${action.apiName} createObject lacks required property ${object.apiName}.${propName}`);
            }
          }
        }
        if (rule.op === 'editObject' || rule.op === 'deleteObject' || rule.op === 'editStruct') {
          validateMutationRule(rule);
        }
        if (rule.op === 'applyScenario') { for(const name of rule.objectTypes)this.object(name);for(const name of rule.linkTypes)required(this.links,name); }
        if (rule.op === 'reviewScenario') this.object('OntologyScenario');
        if (rule.op === 'addLink' || rule.op === 'removeLink') {
          validateLinkRule(rule);
        }
        if (rule.op === 'forEachObject') {
          if (!Object.hasOwn(listParams, rule.list)) {
            throw new Error(`Action ${action.apiName} forEachObject references unknown objectListParameter ${rule.list}`);
          }
          if (
            Object.hasOwn(action.objectParameters, rule.itemParameter)
            || Object.hasOwn(listParams, rule.itemParameter)
            || (actionParamProps && Object.hasOwn(actionParamProps, rule.itemParameter))
          ) {
            throw new Error(`Action ${action.apiName} forEachObject itemParameter ${rule.itemParameter} collides with an existing parameter`);
          }
          const scopedObjectParams = { ...action.objectParameters, [rule.itemParameter]: listParams[rule.list]! };
          for (const sub of rule.rules) {
            if (sub.op === 'addLink' || sub.op === 'removeLink') {
              validateLinkRule(sub, scopedObjectParams, rule.itemParameter);
            } else {
              validateMutationRule(sub, scopedObjectParams, rule.itemParameter);
            }
          }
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
  objectUniqueKeys(name: string): readonly NormalizedUniqueKey[] {
    this.object(name);
    return this.uniqueKeys.get(name) ?? [];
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
  sharedPropertyOf(type: string, property: string): string | undefined {
    const direct = this.sharedPropertyProvenance.get(type)?.get(property);
    if (direct !== undefined) return direct;
    return (
      this.objects.get(type)?.properties[property]?.sharedProperty ??
      this.interfaces.get(type)?.properties[property]?.sharedProperty ??
      this.links.get(type)?.properties?.[property]?.sharedProperty
    );
  }
  sharedProperty(name: string) {
    const sp = this.resolvedDocument.sharedProperties?.find(item => item.apiName === name)
      ?? this.document.sharedProperties?.find(item => item.apiName === name);
    if (!sp) throw new NotFound(`Unknown shared property ${name}`);
    return sp;
  }
  /** Lists all `(objectType, property)` pairs carrying `sharedPropertyName` directly or via chained shared properties. */
  sharedPropertyImplementations(sharedPropertyName: string): { objectType: string; property: string }[] {
    this.sharedProperty(sharedPropertyName);
    const parentOf = new Map<string, string>();
    for (const sp of [...(this.document.sharedProperties ?? []), ...(this.resolvedDocument.sharedProperties ?? [])]) {
      if (sp.sharedProperty) parentOf.set(sp.apiName, sp.sharedProperty);
    }
    const inherits = (start: string | undefined): boolean => {
      let current = start;
      const seen = new Set<string>();
      while (current && !seen.has(current)) {
        if (current === sharedPropertyName) return true;
        seen.add(current);
        current = parentOf.get(current);
      }
      return false;
    };
    const matches: { objectType: string; property: string }[] = [];
    for (const objectType of [...this.objects.keys()].sort()) {
      const def = this.objects.get(objectType)!;
      for (const propName of Object.keys(def.properties).sort()) {
        if (inherits(this.sharedPropertyOf(objectType, propName))) {
          matches.push({ objectType, property: propName });
        }
      }
    }
    return matches;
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
    const subjects = Object.keys(contract.objectParameters).filter(parameter => this.implements(ref.type, contract.objectParameters[parameter]!));
    const hydratedInput =
      subjects.length === 1 && input[subjects[0]!] === undefined
        ? { ...input, [subjects[0]!]: ref }
        : input;
    const supplied = validator(contract.parameters).parse(hydratedInput) as Record<string, unknown>;
    if (!subjects.some(parameter => digest(supplied[parameter]) === digest(ref))) throw new InvalidInput('Interface action must bind the selected object');
    return { action: mapping.action, input: Object.fromEntries(Object.entries(mapping.parameters)
      .flatMap(([alias, local]) => supplied[alias] === undefined ? [] : [[local, supplied[alias]]])) };
  }
  inferInterfaceActionTarget(interfaceName: string, name: string, input: Record<string, unknown>): ObjectRef | undefined {
    const contract = this.interfaces.get(interfaceName)?.actions[name];
    if (!contract) throw new NotFound('Interface action is unavailable');
    const candidates: ObjectRef[] = [];
    for (const [param, expectedType] of Object.entries(contract.objectParameters)) {
      const parsed = objectRefSchema.safeParse(input[param]);
      if (!parsed.success) continue;
      if (this.objects.has(parsed.data.type) && this.implements(parsed.data.type, expectedType) && this.implements(parsed.data.type, interfaceName)) {
        candidates.push(parsed.data);
      }
    }
    if (candidates.length === 0) return undefined;
    const first = candidates[0]!;
    if (candidates.every(c => c.type === first.type && c.id === first.id)) return first;
    return undefined;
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

