#!/usr/bin/env node
/**
 * Generates the authoritative versioned MDN cross-repo governance contracts
 * (`contracts/ontology-governance/mdn-governance-contracts-v1.json`) and reference
 * Rust DTO definitions (`contracts/ontology-governance/rust/mdn_governance_contracts_v1.rs`)
 * from Foundry's canonical schemas so MDN-Foundry, MDN-Agents, and MDN-Apollo stay in lockstep.
 */
import { createHash } from 'node:crypto';
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const rootDir = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const outDir = join(rootDir, 'contracts', 'ontology-governance');
const rustOutDir = join(outDir, 'rust');

const UUID_PATTERN = '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$';
const SHA256_PATTERN = '^[0-9a-f]{64}$';

const LIMITS = {
  maxChangedProperties: 100,
  maxSourceFields: 100,
  maxChangedLinkTypes: 100,
  maxChangedInterfaces: 100,
  maxChangedFunctions: 100,
  maxChangedActions: 100,
  maxChangedComputeEndpoints: 100,
  maxIdentifierLength: 120,
  maxSourceFieldLength: 256,
  maxEvaluationSuites: 8,
  maxEvaluationEvidenceIds: 8,
  maxRequiredPolicies: 32,
};

const makeUuid = (n) => {
  const hex = n.toString(16).padStart(12, '0');
  return `00000000-0000-4000-8000-${hex}`;
};

const contract = {
  contract: 'mdn-governance-contracts-v1',
  version: '1.0.0',
  owner: 'MDN-Foundry',
  description:
    'Authoritative versioned cross-repository API contracts and compatibility fixtures for MDN-Foundry, MDN-Agents, and MDN-Apollo. Keep this JSON file byte-identical across all three repositories.',
  limits: LIMITS,
  schemas: {
    analyzeChangeImpactRequest: {
      type: 'object',
      additionalProperties: false,
      properties: {
        changedProperties: {
          type: 'array',
          maxItems: LIMITS.maxChangedProperties,
          items: {
            type: 'object',
            additionalProperties: false,
            required: ['objectType', 'property'],
            properties: {
              objectType: { type: 'string', minLength: 1, maxLength: LIMITS.maxIdentifierLength },
              property: { type: 'string', minLength: 1, maxLength: LIMITS.maxIdentifierLength },
            },
          },
        },
        sourceFields: {
          type: 'array',
          maxItems: LIMITS.maxSourceFields,
          items: { type: 'string', minLength: 1, maxLength: LIMITS.maxSourceFieldLength },
        },
        pipelineId: { type: 'string', format: 'uuid', pattern: UUID_PATTERN },
        changedLinkTypes: {
          type: 'array',
          maxItems: LIMITS.maxChangedLinkTypes,
          items: {
            oneOf: [
              { type: 'string', minLength: 1, maxLength: LIMITS.maxIdentifierLength },
              {
                type: 'object',
                additionalProperties: false,
                required: ['linkType'],
                properties: {
                  linkType: { type: 'string', minLength: 1, maxLength: LIMITS.maxIdentifierLength },
                  changeKind: {
                    type: 'string',
                    enum: [
                      'removed',
                      'endpoint_changed',
                      'cardinality_changed',
                      'direction_changed',
                      'property_changed',
                      'modified',
                    ],
                  },
                },
              },
            ],
          },
        },
        changedInterfaces: {
          type: 'array',
          maxItems: LIMITS.maxChangedInterfaces,
          items: { type: 'string', minLength: 1, maxLength: LIMITS.maxIdentifierLength },
        },
        changedFunctions: {
          type: 'array',
          maxItems: LIMITS.maxChangedFunctions,
          items: { type: 'string', minLength: 1, maxLength: LIMITS.maxIdentifierLength },
        },
        changedActions: {
          type: 'array',
          maxItems: LIMITS.maxChangedActions,
          items: { type: 'string', minLength: 1, maxLength: LIMITS.maxIdentifierLength },
        },
        changedComputeEndpoints: {
          type: 'array',
          maxItems: LIMITS.maxChangedComputeEndpoints,
          items: { type: 'string', format: 'uuid', pattern: UUID_PATTERN },
        },
      },
    },
    solutionEvaluationGuard: {
      type: 'object',
      additionalProperties: false,
      required: ['evaluationPlanDigest', 'evaluationPolicyDigest', 'evaluationSuites'],
      properties: {
        evaluationPlanDigest: { type: 'string', pattern: SHA256_PATTERN },
        evaluationPolicyDigest: { type: 'string', pattern: SHA256_PATTERN },
        evaluationSuites: {
          type: 'array',
          minItems: 1,
          maxItems: LIMITS.maxEvaluationSuites,
          items: {
            type: 'object',
            additionalProperties: false,
            required: ['id', 'revision', 'trialDigest'],
            properties: {
              id: { type: 'string', format: 'uuid', pattern: UUID_PATTERN },
              revision: { type: 'integer', minimum: 1 },
              trialDigest: { type: 'string', pattern: SHA256_PATTERN },
              set: {
                type: 'object',
                additionalProperties: false,
                required: ['id', 'revision', 'digest'],
                properties: {
                  id: { type: 'string', format: 'uuid', pattern: UUID_PATTERN },
                  revision: { type: 'integer', minimum: 1 },
                  digest: { type: 'string', pattern: SHA256_PATTERN },
                },
              },
            },
          },
        },
      },
    },
    evaluationEvidence: {
      type: 'object',
      properties: {
        candidate_bundle_digest: { type: ['string', 'null'] },
        ontology_release: { type: ['string', 'null'] },
        agent_version: { type: ['string', 'null'] },
        workflow_version: { type: ['string', 'null'] },
        dataset_revision: { type: ['string', 'null'] },
        evaluation_suite_digest: { type: ['string', 'null'] },
        policy_digest: { type: ['string', 'null'] },
        execution_result: { type: ['string', 'null'] },
      },
    },
  },
  fixtures: {
    analyzeChangeImpact: {
      valid: [
        {
          name: 'compute_endpoints_51_uuids',
          payload: {
            changedComputeEndpoints: Array.from({ length: 51 }, (_, i) => makeUuid(i + 1)),
          },
        },
        {
          name: 'link_type_cardinality_and_removal',
          payload: {
            changedLinkTypes: [
              'CustomerHasContract',
              { linkType: 'ContractHasDeliverable', changeKind: 'cardinality_changed' },
              { linkType: 'DeliverableHasAcceptance', changeKind: 'removed' },
            ],
          },
        },
      ],
      invalid: [
        {
          name: 'compute_endpoints_non_uuid',
          reason: 'changedComputeEndpoints items must be strict UUIDs',
          payload: {
            changedComputeEndpoints: ['not-a-valid-uuid-endpoint'],
          },
        },
        {
          name: 'compute_endpoints_101_exceeds_max',
          reason: 'changedComputeEndpoints exceeds maxItems=100',
          payload: {
            changedComputeEndpoints: Array.from({ length: 101 }, (_, i) => makeUuid(i + 1)),
          },
        },
        {
          name: 'link_type_invalid_change_kind',
          reason: 'changedLinkTypes.changeKind must be a known enum value',
          payload: {
            changedLinkTypes: [{ linkType: 'ContractHasDeliverable', changeKind: 'unknown_kind' }],
          },
        },
      ],
    },
    solutionEvaluationGuard: {
      valid: [
        {
          name: 'guarded_upgrade_single_suite',
          payload: {
            evaluationPlanDigest: 'a'.repeat(64),
            evaluationPolicyDigest: 'b'.repeat(64),
            evaluationSuites: [
              {
                id: makeUuid(1001),
                revision: 1,
                trialDigest: 'c'.repeat(64),
              },
            ],
          },
        },
      ],
      invalid: [
        {
          name: 'partial_guard_missing_suites',
          reason: 'evaluationPlanDigest requires evaluationPolicyDigest and evaluationSuites',
          payload: {
            evaluationPlanDigest: 'a'.repeat(64),
          },
        },
        {
          name: 'duplicate_suite_ids',
          reason: 'evaluationSuites must contain distinct suite IDs',
          payload: {
            evaluationPlanDigest: 'a'.repeat(64),
            evaluationPolicyDigest: 'b'.repeat(64),
            evaluationSuites: [
              { id: makeUuid(1002), revision: 1, trialDigest: 'c'.repeat(64) },
              { id: makeUuid(1002), revision: 2, trialDigest: 'd'.repeat(64) },
            ],
          },
        },
      ],
    },
  },
};

const contractJson = JSON.stringify(contract, null, 2) + '\n';
const contractSha256 = createHash('sha256').update(contractJson, 'utf8').digest('hex');

const rustDto = `// GENERATED BY MDN-Foundry/scripts/generate-contracts.mjs — DO NOT EDIT BY HAND.
// Contract: mdn-governance-contracts-v1 (sha256: ${contractSha256})

pub const MDN_GOVERNANCE_CONTRACT_ID: &str = "mdn-governance-contracts-v1";
pub const MAX_CHANGED_PROPERTIES: usize = ${LIMITS.maxChangedProperties};
pub const MAX_SOURCE_FIELDS: usize = ${LIMITS.maxSourceFields};
pub const MAX_CHANGED_LINK_TYPES: usize = ${LIMITS.maxChangedLinkTypes};
pub const MAX_CHANGED_INTERFACES: usize = ${LIMITS.maxChangedInterfaces};
pub const MAX_CHANGED_FUNCTIONS: usize = ${LIMITS.maxChangedFunctions};
pub const MAX_CHANGED_ACTIONS: usize = ${LIMITS.maxChangedActions};
pub const MAX_CHANGED_COMPUTE_ENDPOINTS: usize = ${LIMITS.maxChangedComputeEndpoints};
pub const MAX_IDENTIFIER_LEN: usize = ${LIMITS.maxIdentifierLength};
pub const MAX_SOURCE_FIELD_LEN: usize = ${LIMITS.maxSourceFieldLength};
`;

mkdirSync(rustOutDir, { recursive: true });
writeFileSync(join(outDir, 'mdn-governance-contracts-v1.json'), contractJson, 'utf8');
writeFileSync(join(rustOutDir, 'mdn_governance_contracts_v1.rs'), rustDto, 'utf8');
process.stdout.write(`Generated mdn-governance-contracts-v1 (sha256=${contractSha256})\n`);
