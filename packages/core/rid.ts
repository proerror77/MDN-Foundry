import { InvalidInput } from './identity.js';

/**
 * Canonical MDN Platform Resource Identifier (RID) contract shared across MDN Foundry and MDN Agents.
 *
 * Format: `rid.mdn.<service>.<instance>.<type>.<locator>`
 * Mirrors Palantir Foundry RID conventions (`ri.<service>.<instance>.<type>.<locator>`).
 */

export const MDN_RID_PREFIX = 'rid.mdn';
export const DEFAULT_RID_INSTANCE = 'main';

export const FOUNDRY_RID_TYPES = [
  'ontology',
  'object-type',
  'link-type',
  'property',
  'derived-property',
  'interface',
  'object-set',
  'query',
  'data-source',
  'data-connection',
  'pipeline',
  'compute-endpoint',
  'training-run',
  'model-artifact',
  'function',
  'action',
  'agent-profile',
  'process',
  'decision-policy',
  'automation-rule',
  'candidate-bundle',
  'solution-installation',
] as const;

export const AGENTS_RID_TYPES = [
  'agent',
  'agent-version',
  'eval-dataset',
  'eval-run',
  'evolve-proposal',
  'workflow-run',
  'mcp-server',
  'policy-revision',
] as const;

export type FoundryRidType = (typeof FOUNDRY_RID_TYPES)[number];
export type AgentsRidType = (typeof AGENTS_RID_TYPES)[number];
export type MdnRidService = 'foundry' | 'agents';
export type MdnRidType = FoundryRidType | AgentsRidType;

export interface ParsedMdnRid {
  rid: string;
  service: MdnRidService;
  instance: string;
  type: MdnRidType;
  locator: string;
}

const INSTANCE_RE = /^[a-z0-9][a-z0-9-]{0,31}$/;
const LOCATOR_RE = /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,239}$/;
const FOUNDRY_TYPE_SET = new Set<string>(FOUNDRY_RID_TYPES);
const AGENTS_TYPE_SET = new Set<string>(AGENTS_RID_TYPES);

function validateLocatorSegment(value: string, label: string): string {
  const trimmed = value.trim();
  if (!trimmed || trimmed.includes('.') || !LOCATOR_RE.test(trimmed)) {
    throw new InvalidInput(`Invalid RID ${label} segment: "${value}"`);
  }
  return trimmed;
}

export function buildMdnRid(parts: {
  service: MdnRidService;
  instance?: string;
  type: MdnRidType;
  locator: string;
}): string {
  const instance = (parts.instance ?? DEFAULT_RID_INSTANCE).trim().toLowerCase();
  if (!INSTANCE_RE.test(instance)) {
    throw new InvalidInput(`Invalid RID instance "${parts.instance}"`);
  }
  if (parts.service === 'foundry' && !FOUNDRY_TYPE_SET.has(parts.type)) {
    throw new InvalidInput(`Invalid Foundry RID type "${parts.type}"`);
  }
  if (parts.service === 'agents' && !AGENTS_TYPE_SET.has(parts.type)) {
    throw new InvalidInput(`Invalid MDN Agents RID type "${parts.type}"`);
  }
  const locator = parts.locator.trim();
  if (!LOCATOR_RE.test(locator) || locator.includes('..') || locator.endsWith('.')) {
    throw new InvalidInput(`Invalid RID locator "${parts.locator}"`);
  }
  return `${MDN_RID_PREFIX}.${parts.service}.${instance}.${parts.type}.${locator}`;
}

export function parseMdnRid(raw: string): ParsedMdnRid | null {
  if (typeof raw !== 'string') return null;
  if (raw !== raw.trim()) return null;
  const trimmed = raw;
  if (!trimmed.startsWith(`${MDN_RID_PREFIX}.`)) return null;
  const rest = trimmed.slice(MDN_RID_PREFIX.length + 1);
  const firstDot = rest.indexOf('.');
  if (firstDot <= 0) return null;
  const service = rest.slice(0, firstDot);
  if (service !== 'foundry' && service !== 'agents') return null;

  const afterService = rest.slice(firstDot + 1);
  const secondDot = afterService.indexOf('.');
  if (secondDot <= 0) return null;
  const instance = afterService.slice(0, secondDot);
  if (!INSTANCE_RE.test(instance)) return null;

  const afterInstance = afterService.slice(secondDot + 1);
  const thirdDot = afterInstance.indexOf('.');
  if (thirdDot <= 0) return null;
  const type = afterInstance.slice(0, thirdDot);
  if (service === 'foundry' ? !FOUNDRY_TYPE_SET.has(type) : !AGENTS_TYPE_SET.has(type)) {
    return null;
  }

  const locator = afterInstance.slice(thirdDot + 1);
  if (!LOCATOR_RE.test(locator) || locator.includes('..') || locator.endsWith('.')) return null;

  return {
    rid: trimmed,
    service,
    instance,
    type: type as MdnRidType,
    locator,
  };
}

export function isValidMdnRid(raw: string): boolean {
  return parseMdnRid(raw) !== null;
}

export function requireMdnRid(raw: string): ParsedMdnRid {
  const parsed = parseMdnRid(raw);
  if (!parsed) throw new InvalidInput(`Invalid MDN RID: "${raw}"`);
  return parsed;
}

// --- Typed Foundry RID constructors ---

export const foundryOntologyRid = (ontology: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({ service: 'foundry', instance, type: 'ontology', locator: validateLocatorSegment(ontology, 'ontology') });

export const foundryObjectTypeRid = (ontology: string, objectType: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'object-type',
    locator: `${validateLocatorSegment(ontology, 'ontology')}.${validateLocatorSegment(objectType, 'objectType')}`,
  });

export const foundryLinkTypeRid = (ontology: string, linkType: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'link-type',
    locator: `${validateLocatorSegment(ontology, 'ontology')}.${validateLocatorSegment(linkType, 'linkType')}`,
  });

export const foundryObjectSetRid = (objectSetId: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'object-set',
    locator: validateLocatorSegment(objectSetId, 'objectSetId'),
  });

export const foundryQueryRid = (ontology: string, queryName: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'query',
    locator: `${validateLocatorSegment(ontology, 'ontology')}.${validateLocatorSegment(queryName, 'query')}`,
  });

export const foundryPropertyRid = (
  ontology: string,
  objectType: string,
  property: string,
  instance = DEFAULT_RID_INSTANCE,
): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'property',
    locator: `${validateLocatorSegment(ontology, 'ontology')}.${validateLocatorSegment(objectType, 'objectType')}.${validateLocatorSegment(property, 'property')}`,
  });

export const foundryDerivedPropertyRid = (
  ontology: string,
  objectType: string,
  property: string,
  instance = DEFAULT_RID_INSTANCE,
): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'derived-property',
    locator: `${validateLocatorSegment(ontology, 'ontology')}.${validateLocatorSegment(objectType, 'objectType')}.${validateLocatorSegment(property, 'property')}`,
  });

export const foundryInterfaceRid = (ontology: string, iface: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'interface',
    locator: `${validateLocatorSegment(ontology, 'ontology')}.${validateLocatorSegment(iface, 'interface')}`,
  });

export const foundryDataSourceRid = (ontology: string, dataSource: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'data-source',
    locator: `${validateLocatorSegment(ontology, 'ontology')}.${validateLocatorSegment(dataSource, 'dataSource')}`,
  });

export const foundryDataConnectionRid = (connectionId: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'data-connection',
    locator: validateLocatorSegment(connectionId, 'connectionId'),
  });

export const foundryPipelineRid = (pipelineId: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'pipeline',
    locator: validateLocatorSegment(pipelineId, 'pipelineId'),
  });

export const foundryComputeEndpointRid = (endpointId: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'compute-endpoint',
    locator: validateLocatorSegment(endpointId, 'endpointId'),
  });

export const foundryTrainingRunRid = (trainingRunId: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'training-run',
    locator: validateLocatorSegment(trainingRunId, 'trainingRunId'),
  });

export const foundryModelArtifactRid = (artifactDigest: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'model-artifact',
    locator: validateLocatorSegment(artifactDigest.toLowerCase(), 'artifactDigest'),
  });

export const foundryFunctionRid = (ontology: string, fnName: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'function',
    locator: `${validateLocatorSegment(ontology, 'ontology')}.${validateLocatorSegment(fnName, 'function')}`,
  });

export const foundryActionRid = (ontology: string, actionName: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'action',
    locator: `${validateLocatorSegment(ontology, 'ontology')}.${validateLocatorSegment(actionName, 'action')}`,
  });

export const foundryAgentProfileRid = (ontology: string, profileName: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'agent-profile',
    locator: `${validateLocatorSegment(ontology, 'ontology')}.${validateLocatorSegment(profileName, 'agentProfile')}`,
  });

export const foundryProcessRid = (ontology: string, processType: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'process',
    locator: `${validateLocatorSegment(ontology, 'ontology')}.${validateLocatorSegment(processType, 'process')}`,
  });

export const foundryDecisionPolicyRid = (ontology: string, policyName: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'decision-policy',
    locator: `${validateLocatorSegment(ontology, 'ontology')}.${validateLocatorSegment(policyName, 'decisionPolicy')}`,
  });

export const foundryAutomationRuleRid = (ruleId: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'automation-rule',
    locator: validateLocatorSegment(ruleId, 'ruleId'),
  });

export const foundryCandidateBundleRid = (bundleDigest: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'candidate-bundle',
    locator: validateLocatorSegment(bundleDigest, 'bundleDigest'),
  });

export const foundrySolutionInstallationRid = (installationId: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'foundry',
    instance,
    type: 'solution-installation',
    locator: validateLocatorSegment(installationId, 'installationId'),
  });

// --- Typed MDN Agents RID constructors ---

export const agentsAgentRid = (agentId: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({ service: 'agents', instance, type: 'agent', locator: validateLocatorSegment(agentId, 'agentId') });

export const agentsAgentVersionRid = (versionId: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'agents',
    instance,
    type: 'agent-version',
    locator: validateLocatorSegment(versionId, 'versionId'),
  });

export const agentsEvalDatasetRid = (datasetId: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'agents',
    instance,
    type: 'eval-dataset',
    locator: validateLocatorSegment(datasetId, 'datasetId'),
  });

export const agentsEvalRunRid = (evalRunId: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'agents',
    instance,
    type: 'eval-run',
    locator: validateLocatorSegment(evalRunId, 'evalRunId'),
  });

export const agentsEvolveProposalRid = (proposalId: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'agents',
    instance,
    type: 'evolve-proposal',
    locator: validateLocatorSegment(proposalId, 'proposalId'),
  });

export const agentsWorkflowRunRid = (workflowRunId: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'agents',
    instance,
    type: 'workflow-run',
    locator: validateLocatorSegment(workflowRunId, 'workflowRunId'),
  });

export const agentsMcpServerRid = (mcpServerId: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'agents',
    instance,
    type: 'mcp-server',
    locator: validateLocatorSegment(mcpServerId, 'mcpServerId'),
  });

export const agentsPolicyRevisionRid = (policyRevisionId: string, instance = DEFAULT_RID_INSTANCE): string =>
  buildMdnRid({
    service: 'agents',
    instance,
    type: 'policy-revision',
    locator: validateLocatorSegment(policyRevisionId, 'policyRevisionId'),
  });
