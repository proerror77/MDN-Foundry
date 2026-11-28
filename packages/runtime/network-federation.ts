import { AgentCard } from '@a2a-js/sdk';
import {
  createLocalJWKSet,
  exportJWK,
  generateKeyPair,
  importJWK,
  jwtVerify,
  SignJWT,
  type JWK,
  type JSONWebKeySet,
} from 'jose';
import { z } from 'zod';
import { Conflict, InvalidInput } from '../core/identity.js';
import {
  buildOntologyContractExtension,
  commitmentReceiptStepSchema,
  signedCommitmentReceiptSchema,
  type CommitmentReceiptStep,
  type OntologyContractDeclaration,
  type SignedCommitmentReceipt,
} from '../ontology/network-federation.js';
import type { Database, Sql } from './database.js';
import { appendTrace, type TraceAnchor } from './execution-trace.js';
import type { PublishedOntology } from './metadata.js';

export * from '../ontology/network-federation.js';

const RECEIPT_JWT_TYP = 'eigos-commitment-receipt+jwt';
const ALLOWED_ALGS = ['EdDSA', 'ES256'] as const;
export type ReceiptSigningAlgorithm = (typeof ALLOWED_ALGS)[number];

const sha256 = z.string().regex(/^[a-f0-9]{64}$/);
const receiptClaimsSchema = z.object({
  step: commitmentReceiptStepSchema,
  merchantRef: z.string().trim().min(1).max(120),
  termsDigest: sha256,
  observedAt: z.iso.datetime({ offset: true }),
  contractDigest: sha256.optional(),
});

export interface MerchantKeyPair {
  kid: string;
  alg: ReceiptSigningAlgorithm;
  publicJwk: JWK;
  privateJwk: JWK;
  jwks: JSONWebKeySet;
}

export async function generateMerchantKeyPair(
  kid: string,
  alg: ReceiptSigningAlgorithm = 'EdDSA',
): Promise<MerchantKeyPair> {
  if (!kid.trim()) throw new InvalidInput('Key ID (kid) is required');
  const { publicKey, privateKey } = alg === 'EdDSA'
    ? await generateKeyPair('EdDSA', { crv: 'Ed25519', extractable: true })
    : await generateKeyPair('ES256', { extractable: true });
  const publicJwk: JWK = { ...(await exportJWK(publicKey)), kid, alg, use: 'sig' };
  const privateJwk: JWK = { ...(await exportJWK(privateKey)), kid, alg, use: 'sig' };
  return { kid, alg, publicJwk, privateJwk, jwks: { keys: [publicJwk] } };
}

export interface SignCommitmentReceiptPayload {
  step: CommitmentReceiptStep;
  merchantRef: string;
  termsDigest: string;
  observedAt: string;
  contractDigest?: string;
}

export interface SignCommitmentReceiptOptions {
  kid: string;
  alg?: ReceiptSigningAlgorithm;
  issuer?: string;
  expiresInSeconds?: number;
  now?: Date;
}

export async function signCommitmentReceipt(
  payload: SignCommitmentReceiptPayload,
  privateJwk: JWK,
  options: SignCommitmentReceiptOptions,
): Promise<SignedCommitmentReceipt> {
  const claims = receiptClaimsSchema.parse(payload);
  const alg: ReceiptSigningAlgorithm = options.alg ?? (privateJwk.alg === 'ES256' ? 'ES256' : 'EdDSA');
  const key = await importJWK(privateJwk, alg);
  const nowSec = Math.floor((options.now ?? new Date()).getTime() / 1000);
  const ttl = options.expiresInSeconds ?? 3600;
  let jwt = new SignJWT({
    step: claims.step,
    merchantRef: claims.merchantRef,
    termsDigest: claims.termsDigest,
    observedAt: claims.observedAt,
    ...(claims.contractDigest ? { contractDigest: claims.contractDigest } : {}),
  })
    .setProtectedHeader({ alg, kid: options.kid, typ: RECEIPT_JWT_TYP })
    .setIssuedAt(nowSec)
    .setExpirationTime(nowSec + ttl);
  if (options.issuer) jwt = jwt.setIssuer(options.issuer);
  const signature = await jwt.sign(key);
  return signedCommitmentReceiptSchema.parse({
    step: claims.step,
    merchantRef: claims.merchantRef,
    termsDigest: claims.termsDigest,
    observedAt: claims.observedAt,
    evidence: 'merchant_signed',
    signature,
  });
}

export interface VerifyCommitmentReceiptOptions {
  expectedTermsDigest: string;
  expectedStep?: CommitmentReceiptStep;
  expectedContractDigest?: string;
  expectedIssuer?: string;
  jwks?: JSONWebKeySet;
  jwksUri?: string;
  fetcher?: typeof fetch;
  now?: Date;
}

export interface VerifiedCommitmentReceipt {
  verified: true;
  step: CommitmentReceiptStep;
  merchantRef: string;
  termsDigest: string;
  observedAt: string;
  contractDigest?: string;
  keyId: string;
  alg: string;
  issuer?: string;
  verifiedAt: string;
}

async function resolveJwks(options: VerifyCommitmentReceiptOptions): Promise<JSONWebKeySet> {
  if (options.jwks) return options.jwks;
  if (!options.jwksUri) throw new InvalidInput('Either jwks or jwksUri is required to verify a merchant_signed receipt');
  const fetcher = options.fetcher ?? fetch;
  const response = await fetcher(options.jwksUri, { headers: { accept: 'application/json' } });
  if (!response.ok) throw new Conflict(`Failed to load merchant JWKS (${response.status})`);
  const body = (await response.json()) as { keys?: unknown };
  if (!body || !Array.isArray(body.keys) || body.keys.length === 0) {
    throw new Conflict('Merchant JWKS does not contain any signing keys');
  }
  return { keys: body.keys as JWK[] };
}

export async function verifyCommitmentReceipt(
  rawReceipt: unknown,
  options: VerifyCommitmentReceiptOptions,
): Promise<VerifiedCommitmentReceipt> {
  const receipt = signedCommitmentReceiptSchema.parse(rawReceipt);
  const jwks = await resolveJwks(options);
  const keyStore = createLocalJWKSet(jwks);
  const currentDate = options.now ?? new Date();
  let protectedHeader: { alg?: string; kid?: string; typ?: string };
  let payload: Record<string, unknown>;
  try {
    const verified = await jwtVerify(receipt.signature, keyStore, {
      algorithms: [...ALLOWED_ALGS],
      typ: RECEIPT_JWT_TYP,
      currentDate,
      ...(options.expectedIssuer ? { issuer: options.expectedIssuer } : {}),
    });
    protectedHeader = verified.protectedHeader;
    payload = verified.payload as Record<string, unknown>;
  } catch (error) {
    throw new Conflict(`Merchant receipt JWS verification failed: ${error instanceof Error ? error.message : String(error)}`);
  }

  const claims = receiptClaimsSchema.parse({
    step: payload.step,
    merchantRef: payload.merchantRef,
    termsDigest: payload.termsDigest,
    observedAt: payload.observedAt,
    ...(payload.contractDigest !== undefined ? { contractDigest: payload.contractDigest } : {}),
  });

  if (
    claims.step !== receipt.step ||
    claims.merchantRef !== receipt.merchantRef ||
    claims.termsDigest !== receipt.termsDigest ||
    claims.observedAt !== receipt.observedAt
  ) {
    throw new Conflict('Merchant receipt outer fields do not match signed JWS claims');
  }
  if (claims.termsDigest !== options.expectedTermsDigest) {
    throw new Conflict('Merchant receipt termsDigest does not match the approved commitment terms');
  }
  if (options.expectedStep && claims.step !== options.expectedStep) {
    throw new Conflict(`Merchant receipt step ${claims.step} does not match expected step ${options.expectedStep}`);
  }
  if (options.expectedContractDigest && claims.contractDigest !== options.expectedContractDigest) {
    throw new Conflict('Merchant receipt contractDigest does not match the pinned Ontology contract');
  }

  return {
    verified: true,
    step: claims.step,
    merchantRef: claims.merchantRef,
    termsDigest: claims.termsDigest,
    observedAt: claims.observedAt,
    ...(claims.contractDigest ? { contractDigest: claims.contractDigest } : {}),
    keyId: typeof protectedHeader.kid === 'string' && protectedHeader.kid.trim() ? protectedHeader.kid : 'unknown',
    alg: String(protectedHeader.alg ?? 'unknown'),
    ...(typeof payload.iss === 'string' && payload.iss.trim() ? { issuer: payload.iss } : {}),
    verifiedAt: currentDate.toISOString(),
  };
}

export async function recordReceiptVerificationTrace(
  db: Database,
  anchor: TraceAnchor,
  verification: VerifiedCommitmentReceipt,
  merchantAgent: string,
  client?: Sql,
): Promise<void> {
  await appendTrace(
    db,
    anchor,
    {
      kind: 'commitment-receipt',
      merchantAgent: merchantAgent.slice(0, 128),
      step: verification.step,
      merchantRef: verification.merchantRef,
      termsDigest: verification.termsDigest,
      keyId: verification.keyId.slice(0, 128),
      ...(verification.issuer ? { issuer: verification.issuer.slice(0, 128) } : {}),
      verifiedAt: verification.verifiedAt,
    },
    client,
  );
}

/** Extract published Ontology contract declarations from a PublishedOntology's pinned imports. */
export function extractOntologyContracts(model: PublishedOntology, jwksUri?: string): OntologyContractDeclaration[] {
  const imports = model.document.imports ?? [];
  const contracts: OntologyContractDeclaration[] = [];
  for (const item of imports) {
    const doc = item.document as { interfaceTypes?: { apiName: string }[] } | undefined;
    const interfaces = (doc?.interfaceTypes ?? []).map(iface => iface.apiName);
    if (!interfaces.length) continue;
    contracts.push({
      id: item.ontology,
      version: item.version,
      digest: item.digest,
      namespace: item.namespace,
      interfaces,
      ...(jwksUri ? { jwksUri } : {}),
    });
  }
  return contracts;
}

export function buildMerchantAgentCard(options: {
  name: string;
  description: string;
  url: string;
  version?: string;
  contracts: readonly OntologyContractDeclaration[];
  skills?: { id: string; name: string; description: string; tags: string[] }[];
}): AgentCard {
  return AgentCard.fromJSON({
    name: options.name,
    description: options.description,
    version: options.version ?? '1.0.0',
    supportedInterfaces: [{ url: options.url, protocolBinding: 'JSONRPC', protocolVersion: '1.0' }],
    capabilities: {
      streaming: false,
      pushNotifications: false,
      extensions: options.contracts.length ? [buildOntologyContractExtension(options.contracts)] : [],
    },
    defaultInputModes: ['application/json'],
    defaultOutputModes: ['application/json'],
    skills: options.skills ?? [{
      id: 'ontologyCommitment',
      name: 'Ontology Commitment Contract',
      description: 'Executes contract-bound Ontology Interface Actions and issues JWS-signed commitment receipts.',
      tags: ['ontology', 'commitment', 'signed-receipt'],
    }],
    securitySchemes: { bearer: { httpAuthSecurityScheme: { scheme: 'Bearer' } } },
    securityRequirements: [{ schemes: { bearer: { list: [] } } }],
  });
}
