import { digest } from '../core/identity.js';
import { actionParametersCompatible } from './action-compatibility.js';
import { Ontology } from './model.js';
import { schemaSubset } from './schema-compatibility.js';
import type { OntologyDocument } from './schema.js';

export type InterfaceViolationCode =
  | 'interface_removed'
  | 'interface_property_removed'
  | 'interface_property_schema_incompatible'
  | 'interface_property_made_required'
  | 'interface_link_removed'
  | 'interface_link_target_incompatible'
  | 'interface_link_cardinality_changed'
  | 'interface_link_made_required'
  | 'interface_action_removed'
  | 'interface_action_parameters_incompatible'
  | 'interface_action_object_parameter_incompatible'
  | 'interface_action_made_required'
  | 'implementation_missing_interface'
  | 'implementation_property_incompatible'
  | 'implementation_link_incompatible'
  | 'implementation_action_incompatible';

export interface InterfaceCompatibilityViolation {
  code: InterfaceViolationCode;
  interfaceName: string;
  member?: string;
  objectType?: string;
  detail: string;
}

export interface InterfaceCompatibilityReport {
  compatible: boolean;
  baselineOntology: string;
  baselineVersion: string;
  candidateOntology: string;
  candidateVersion: string;
  interfacesChecked: string[];
  violations: InterfaceCompatibilityViolation[];
  compatibilityDigest: string;
}

/**
 * Verifies cross-solution and cross-version Interface contract compatibility between a baseline
 * Ontology (the contract provider / live release) and a candidate or consumer Ontology.
 *
 * Checks both:
 *  1. Breaking evolution of shared Interface definitions (removed interfaces/properties/links/actions,
 *     narrowed property schemas, changed link targets/cardinalities, tightened required constraints,
 *     or incompatible action parameter contracts).
 *  2. Consumer ObjectType implementations claiming to implement an Interface against the candidate contract.
 */
export function verifyCrossSolutionInterfaceCompatibility(
  baselineDoc: OntologyDocument,
  candidateDoc: OntologyDocument,
): InterfaceCompatibilityReport {
  const baseline = new Ontology(baselineDoc, { published: true });
  // Compile candidate softly when possible so we can still report structured implementation errors
  // even if candidate introduces an invalid implementation against a changed interface.
  let candidateCompiled: Ontology | null = null;
  try {
    candidateCompiled = new Ontology(candidateDoc);
  } catch {
    candidateCompiled = null;
  }

  const candidateInterfaces = new Map(
    (candidateCompiled?.resolvedDocument ?? candidateDoc).interfaceTypes.map(i => [i.apiName, i]),
  );
  const candidateObjects = new Map(
    (candidateCompiled?.resolvedDocument ?? candidateDoc).objectTypes.map(o => [o.apiName, o]),
  );
  const candidateActions = new Map(
    (candidateCompiled?.resolvedDocument ?? candidateDoc).actionTypes.map(a => [a.apiName, a]),
  );
  const candidateLinks = (candidateCompiled?.resolvedDocument ?? candidateDoc).linkTypes;

  const violations: InterfaceCompatibilityViolation[] = [];
  const interfacesChecked = new Set<string>();

  const findLinkNavigation = (
    objectType: string,
    navName: string,
  ): { target: string; cardinality: 'one' | 'many'; link: string } | null => {
    for (const link of candidateLinks) {
      if (link.from.type === objectType && link.from.name === navName) {
        return { target: link.to.type, cardinality: link.from.cardinality, link: link.apiName };
      }
      if (link.to.type === objectType && link.to.name === navName) {
        return { target: link.from.type, cardinality: link.to.cardinality, link: link.apiName };
      }
    }
    return null;
  };

  // 1. Contract evolution check: every baseline Interface must remain backward-compatible in candidate
  for (const baseIface of baseline.interfaces.values()) {
    interfacesChecked.add(baseIface.apiName);
    const candIface = candidateInterfaces.get(baseIface.apiName);
    if (!candIface) {
      violations.push({
        code: 'interface_removed',
        interfaceName: baseIface.apiName,
        detail: `Interface "${baseIface.apiName}" was removed in candidate "${candidateDoc.id}@${candidateDoc.version}"`,
      });
      continue;
    }

    // Properties
    for (const [propName, baseProp] of Object.entries(baseIface.properties)) {
      const candProp = candIface.properties[propName];
      if (!candProp) {
        violations.push({
          code: 'interface_property_removed',
          interfaceName: baseIface.apiName,
          member: propName,
          detail: `Property "${baseIface.apiName}.${propName}" was removed`,
        });
        continue;
      }
      if (!schemaSubset(candProp.schema, baseProp.schema)) {
        violations.push({
          code: 'interface_property_schema_incompatible',
          interfaceName: baseIface.apiName,
          member: propName,
          detail: `Property "${baseIface.apiName}.${propName}" schema is no longer compatible with baseline contract`,
        });
      }
      if (!baseProp.required && candProp.required) {
        violations.push({
          code: 'interface_property_made_required',
          interfaceName: baseIface.apiName,
          member: propName,
          detail: `Optional property "${baseIface.apiName}.${propName}" became required`,
        });
      }
    }

    // Links
    for (const [linkAlias, baseLink] of Object.entries(baseIface.links)) {
      const candLink = candIface.links[linkAlias];
      if (!candLink) {
        violations.push({
          code: 'interface_link_removed',
          interfaceName: baseIface.apiName,
          member: linkAlias,
          detail: `Link constraint "${baseIface.apiName}.${linkAlias}" was removed`,
        });
        continue;
      }
      if (candLink.target !== baseLink.target) {
        violations.push({
          code: 'interface_link_target_incompatible',
          interfaceName: baseIface.apiName,
          member: linkAlias,
          detail: `Link "${baseIface.apiName}.${linkAlias}" target changed from "${baseLink.target}" to "${candLink.target}"`,
        });
      }
      if (candLink.cardinality !== baseLink.cardinality) {
        violations.push({
          code: 'interface_link_cardinality_changed',
          interfaceName: baseIface.apiName,
          member: linkAlias,
          detail: `Link "${baseIface.apiName}.${linkAlias}" cardinality changed from "${baseLink.cardinality}" to "${candLink.cardinality}"`,
        });
      }
      if (!baseLink.required && candLink.required) {
        violations.push({
          code: 'interface_link_made_required',
          interfaceName: baseIface.apiName,
          member: linkAlias,
          detail: `Optional link "${baseIface.apiName}.${linkAlias}" became required`,
        });
      }
    }

    // Actions
    for (const [actAlias, baseAct] of Object.entries(baseIface.actions)) {
      const candAct = candIface.actions[actAlias];
      if (!candAct) {
        violations.push({
          code: 'interface_action_removed',
          interfaceName: baseIface.apiName,
          member: actAlias,
          detail: `Action contract "${baseIface.apiName}.${actAlias}" was removed`,
        });
        continue;
      }
      if (!schemaSubset(baseAct.parameters, candAct.parameters)) {
        violations.push({
          code: 'interface_action_parameters_incompatible',
          interfaceName: baseIface.apiName,
          member: actAlias,
          detail: `Action "${baseIface.apiName}.${actAlias}" parameters no longer accept baseline callers`,
        });
      }
      for (const [paramName, targetType] of Object.entries(baseAct.objectParameters)) {
        if (candAct.objectParameters[paramName] !== targetType) {
          violations.push({
            code: 'interface_action_object_parameter_incompatible',
            interfaceName: baseIface.apiName,
            member: `${actAlias}.${paramName}`,
            detail: `Action "${baseIface.apiName}.${actAlias}" objectParameter "${paramName}" changed from "${targetType}" to "${candAct.objectParameters[paramName] ?? '<removed>'}"`,
          });
        }
      }
      if (!baseAct.required && candAct.required) {
        violations.push({
          code: 'interface_action_made_required',
          interfaceName: baseIface.apiName,
          member: actAlias,
          detail: `Optional action "${baseIface.apiName}.${actAlias}" became required`,
        });
      }
    }
  }

  const implementsType = (typeName: string, targetName: string): boolean => {
    if (typeName === targetName) return true;
    const obj = candidateObjects.get(typeName);
    return Boolean(obj && Object.hasOwn(obj.interfaces ?? {}, targetName));
  };
  const concreteTypes = (targetName: string): string[] =>
    [...candidateObjects.keys()].filter(typeName => implementsType(typeName, targetName));

  // 2. Consumer ObjectType implementation check against candidate (or baseline fallback) Interface contracts
  for (const ot of candidateObjects.values()) {
    for (const [ifaceName, mapping] of Object.entries(ot.interfaces ?? {})) {
      interfacesChecked.add(ifaceName);
      const contract = candidateInterfaces.get(ifaceName) ?? baseline.interfaces.get(ifaceName);
      if (!contract) {
        violations.push({
          code: 'implementation_missing_interface',
          interfaceName: ifaceName,
          objectType: ot.apiName,
          detail: `ObjectType "${ot.apiName}" implements unknown Interface "${ifaceName}"`,
        });
        continue;
      }
      for (const [alias, reqProp] of Object.entries(contract.properties)) {
        const localPropName = mapping.properties[alias];
        if (!localPropName && contract.optionalProperties.includes(alias) && !reqProp.required) continue;
        const localProp = localPropName ? ot.properties[localPropName] : undefined;
        if (!localProp || !schemaSubset(localProp.schema, reqProp.schema) || (reqProp.required && !localProp.required)) {
          violations.push({
            code: 'implementation_property_incompatible',
            interfaceName: ifaceName,
            objectType: ot.apiName,
            member: alias,
            detail: `ObjectType "${ot.apiName}" property mapping for "${ifaceName}.${alias}" is missing or incompatible`,
          });
        }
      }
      for (const [alias, reqLink] of Object.entries(contract.links)) {
        const localNavName = mapping.links[alias];
        if (!localNavName && !reqLink.required) continue;
        const nav = localNavName ? findLinkNavigation(ot.apiName, localNavName) : null;
        if (!nav || nav.cardinality !== reqLink.cardinality || !implementsType(nav.target, reqLink.target)) {
          violations.push({
            code: 'implementation_link_incompatible',
            interfaceName: ifaceName,
            objectType: ot.apiName,
            member: alias,
            detail: `ObjectType "${ot.apiName}" link mapping for "${ifaceName}.${alias}" does not satisfy (${reqLink.target}, ${reqLink.cardinality})`,
          });
        }
      }
      for (const [alias, reqAct] of Object.entries(contract.actions)) {
        const localActMap = mapping.actions[alias];
        if (!localActMap && !reqAct.required) continue;
        const localAct = localActMap ? candidateActions.get(localActMap.action) : undefined;
        if (!localAct || !localActMap) {
          violations.push({
            code: 'implementation_action_incompatible',
            interfaceName: ifaceName,
            objectType: ot.apiName,
            member: alias,
            detail: `ObjectType "${ot.apiName}" action mapping for "${ifaceName}.${alias}" references missing action`,
          });
          continue;
        }
        const expected = (reqAct.parameters.properties as Record<string, Record<string, unknown>> | undefined) ?? {};
        const actual = (localAct.parameters.properties as Record<string, Record<string, unknown>> | undefined) ?? {};
        const expectedRequired = new Set((reqAct.parameters.required as string[] | undefined) ?? []);
        const actualRequired = new Set((localAct.parameters.required as string[] | undefined) ?? []);
        const paramMap = localActMap.parameters ?? {};
        const targets = Object.values(paramMap);
        const own = Object.keys(reqAct.objectParameters ?? {}).filter(name =>
          implementsType(ot.apiName, reqAct.objectParameters[name]!),
        );
        const reasons: string[] = [];
        if (new Set(targets).size !== targets.length) {
          reasons.push('duplicate action target parameter mapping');
        }
        for (const parameter of expectedRequired) {
          if (!paramMap[parameter]) {
            reasons.push(`missing mapping for required interface parameter "${parameter}"`);
          }
        }
        for (const [parameter, target] of Object.entries(paramMap)) {
          if (!expected[parameter] || !actual[target] || !schemaSubset(expected[parameter], actual[target])) {
            reasons.push(`incompatible parameter schema for "${parameter}" -> "${target}"`);
            continue;
          }
          if (
            actualRequired.has(target)
            && !expectedRequired.has(parameter)
            && !Object.hasOwn(actual[target], 'default')
            && !Object.hasOwn(expected[parameter], 'default')
          ) {
            reasons.push(`optional interface parameter "${parameter}" cannot satisfy required action parameter "${target}"`);
          }
          const objectType = reqAct.objectParameters?.[parameter];
          const targetType = localAct.objectParameters?.[target];
          const candidates =
            own.length === 1 && own[0] === parameter
              ? [ot.apiName]
              : objectType
                ? concreteTypes(objectType)
                : [];
          if (objectType && (!targetType || !candidates.every(candidate => implementsType(candidate, targetType)))) {
            reasons.push(`incompatible object parameter type for "${parameter}" -> "${target}"`);
          }
          if (targetType && !objectType) {
            reasons.push(`action parameter "${target}" requires object type "${targetType}" not declared on interface`);
          }
        }
        for (const parameter of actualRequired) {
          if (!targets.includes(parameter) && !Object.hasOwn(actual[parameter] ?? {}, 'default')) {
            reasons.push(`action requires unmapped parameter "${parameter}"`);
          }
        }
        if (Object.keys(localAct.objectParameters ?? {}).some(parameter => !targets.includes(parameter))) {
          reasons.push('action requires unmapped object parameter');
        }
        if (!actionParametersCompatible(reqAct.parameters, localAct.parameters, paramMap)) {
          reasons.push('action parameter constraints are not compatible with interface contract');
        }
        if (reasons.length > 0) {
          violations.push({
            code: 'implementation_action_incompatible',
            interfaceName: ifaceName,
            objectType: ot.apiName,
            member: alias,
            detail: `ObjectType "${ot.apiName}" action "${localAct.apiName}" for "${ifaceName}.${alias}" is incompatible: ${reasons.join('; ')}`,
          });
        }
      }
    }
  }

  const sortedInterfaces = [...interfacesChecked].sort();
  violations.sort((a, b) =>
    a.interfaceName.localeCompare(b.interfaceName)
    || a.code.localeCompare(b.code)
    || (a.objectType ?? '').localeCompare(b.objectType ?? '')
    || (a.member ?? '').localeCompare(b.member ?? ''),
  );
  const body = {
    compatible: violations.length === 0,
    baselineOntology: baselineDoc.id,
    baselineVersion: baselineDoc.version,
    candidateOntology: candidateDoc.id,
    candidateVersion: candidateDoc.version,
    interfacesChecked: sortedInterfaces,
    violations,
  };
  return {
    ...body,
    compatibilityDigest: digest(body),
  };
}
