import { z } from 'zod';
import { digest } from '../core/identity.js';
import { actionResultReadSchema } from './invocation.js';
import { objectRefSchema } from './schema.js';

export const ONTOLOGY_CONTRACT_EXTENSION_URI = 'https://eigos.ai/extensions/ontology-contract/v1';

const sha256 = z.string().regex(/^[a-f0-9]{64}$/);
const identifier = z.string().trim().min(1).max(128);
const isoTime = z.iso.datetime({ offset: true });

/**
 * Deterministic SHA-256 digest of exact commitment terms using canonical sorted-key JSON.
 * Shared across EIGOS, user PAs, and external merchant agents so approvals and JWS receipts
 * bind the exact same term representation regardless of JSON property order.
 */
export function canonicalTermsDigest(terms: unknown): string {
  return digest(terms);
}

export const commitmentReceiptStepSchema = z.enum(['hold', 'confirm', 'cancel', 'fulfill']);
export type CommitmentReceiptStep = z.infer<typeof commitmentReceiptStepSchema>;

export const ontologyContractDeclarationSchema = z.strictObject({
  id: identifier,
  version: z.string().trim().min(1).max(64),
  digest: sha256,
  namespace: identifier.optional(),
  interfaces: z.array(identifier).min(1).max(64),
  jwksUri: z.url({ protocol: /^https?$/ }).max(1000).optional(),
});
export type OntologyContractDeclaration = z.infer<typeof ontologyContractDeclarationSchema>;

export const signedCommitmentReceiptSchema = z.strictObject({
  step: commitmentReceiptStepSchema,
  merchantRef: z.string().trim().min(1).max(120),
  termsDigest: sha256,
  observedAt: isoTime,
  evidence: z.literal('merchant_signed'),
  signature: z.string().min(1).max(4000),
});
export type SignedCommitmentReceipt = z.infer<typeof signedCommitmentReceiptSchema>;

/**
 * Structured A2A Data Part carrying a contract-bound Interface Action invocation.
 * Calls never bypass Ontology governance: the Gateway verifies `contractDigest`, resolves
 * the Interface mapping to a concrete published Action, and executes through Tasks/Actions.
 */
export const a2aInterfaceActionCallSchema = z.strictObject({
  kind: z.literal('ontology.interface_action_call'),
  contractDigest: sha256,
  interface: identifier,
  action: identifier,
  object: objectRefSchema.optional(),
  implementation: identifier.optional(),
  input: z.record(z.string(), z.unknown()),
  termsDigest: sha256.optional(),
  read: actionResultReadSchema.optional(),
}).refine(
  value => Boolean(value.object) !== Boolean(value.implementation),
  'Select either an existing object or an implementing Object Type',
);
export type A2AInterfaceActionCall = z.infer<typeof a2aInterfaceActionCallSchema>;

export function buildOntologyContractExtension(contracts: readonly OntologyContractDeclaration[]) {
  const parsed = z.array(ontologyContractDeclarationSchema).parse(contracts);
  return {
    uri: ONTOLOGY_CONTRACT_EXTENSION_URI,
    description: 'Signed Ontology Interface Action contract extension.',
    required: false,
    params: { ontologyContracts: parsed },
  };
}

/** Extract all valid Ontology contract declarations advertised on an A2A Agent Card JSON document. */
export function readAgentCardContracts(cardJson: unknown): OntologyContractDeclaration[] {
  if (!cardJson || typeof cardJson !== 'object') return [];
  const capabilities = (cardJson as { capabilities?: { extensions?: unknown } }).capabilities;
  const extensions = Array.isArray(capabilities?.extensions) ? capabilities.extensions : [];
  const contracts: OntologyContractDeclaration[] = [];
  for (const ext of extensions) {
    if (!ext || typeof ext !== 'object') continue;
    if ((ext as { uri?: unknown }).uri !== ONTOLOGY_CONTRACT_EXTENSION_URI) continue;
    const raw = (ext as { params?: { ontologyContracts?: unknown } }).params?.ontologyContracts;
    if (!Array.isArray(raw)) continue;
    for (const item of raw) {
      contracts.push(ontologyContractDeclarationSchema.parse(item));
    }
  }
  return contracts;
}
