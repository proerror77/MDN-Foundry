/**
 * Layer 2B — In-Memory Sealed Bundle & WASM-First Commercial Solution Loader (`mdn-sealed-bundle-v1`).
 *
 * Pure `node:crypto` implementation with zero third-party cryptographic dependencies.
 * Wire-compatible with MDN Apollo (`MDNSB1\x00\x01` binary container, Ed25519 encrypt-then-sign
 * publisher attestation verified BEFORE any decryption attempt, X25519 ephemeral-static ECDH
 * + HKDF-SHA256 + AES-256-GCM or explicit KEK DEK wrapping, canonical AAD binding
 * format/product/version/customer/tenantId/plaintextSha256, and explicit secret zeroization).
 *
 * Never writes decrypted plaintext solution definitions or WASM components to disk.
 */
import {
  createCipheriv,
  createDecipheriv,
  createHash,
  createPrivateKey,
  createPublicKey,
  diffieHellman,
  generateKeyPairSync,
  hkdfSync,
  randomBytes,
  randomUUID,
  sign as cryptoSign,
  timingSafeEqual,
  verify as cryptoVerify,
} from 'node:crypto';
import type { KeyObject } from 'node:crypto';
import type { z } from 'zod';
import { Ontology } from '../../packages/ontology/model.js';
import { ontologyPackageSchema } from '../../packages/runtime/ontology-packages.js';
import { canonicalJson } from './license-gate.js';

export type OntologyPackage = z.infer<typeof ontologyPackageSchema>;

export const SEALED_BUNDLE_FORMAT = 'mdn-sealed-bundle-v1' as const;
export const SEALED_BUNDLE_MAGIC = Buffer.from([0x4d, 0x44, 0x4e, 0x53, 0x42, 0x31, 0x00, 0x01]); // "MDNSB1\x00\x01"
export const RECIPIENT_ALG_X25519 = 'x25519-hkdf-sha256-aes-256-gcm' as const;
export const RECIPIENT_ALG_KEK = 'aes-256-gcm-kek' as const;
export const COMMERCIAL_SOLUTION_FORMAT = 'mdn-commercial-solution-v1' as const;
export const COMMERCIAL_SOLUTION_CONTENT_TYPE = 'application/vnd.mdn.solution+json' as const;
export const WASM_CONTENT_TYPE = 'application/wasm' as const;

const WASM_MAGIC = Buffer.from([0x00, 0x61, 0x73, 0x6d]); // "\0asm"
const MAX_ENVELOPE_BYTES = 1024 * 1024; // 1 MiB header limit
const DEK_BYTES = 32;
const IV_BYTES = 12;
const AUTH_TAG_BYTES = 16;
const SALT_BYTES = 32;
const SHA256_HEX_REGEX = /^[a-f0-9]{64}$/;
const BASE64_REGEX = /^[A-Za-z0-9+/]+={0,2}$/;

export class BundleCryptoError extends Error {
  readonly code: string;

  constructor(code: string, message: string) {
    super(message);
    this.name = 'BundleCryptoError';
    this.code = code;
  }
}

export interface RecipientKeyPair {
  recipientId: string;
  algorithm: 'x25519';
  publicKeyPem: string;
  privateKeyPem: string;
  publicKeyFingerprint: string;
}

export interface PublisherKeyPair {
  keyId: string;
  algorithm: 'ed25519';
  publicKeyPem: string;
  privateKeyPem: string;
  publicKeyFingerprint: string;
}

export interface X25519RecipientEntry {
  recipientId: string;
  algorithm: typeof RECIPIENT_ALG_X25519;
  ephemeralPublicKeyPem: string;
  recipientPublicKeyFingerprint: string;
  salt: string;
  iv: string;
  wrappedDek: string;
  authTag: string;
}

export interface KekRecipientEntry {
  recipientId: string;
  algorithm: typeof RECIPIENT_ALG_KEK;
  salt: string;
  iv: string;
  wrappedDek: string;
  authTag: string;
}

export type WrappedRecipientEntry = X25519RecipientEntry | KekRecipientEntry;

export interface SealedBundleEnvelope {
  format: typeof SEALED_BUNDLE_FORMAT;
  bundleId: string;
  product: string;
  version: string;
  customer: string;
  tenantId: string;
  createdAt: string;
  contentType: string;
  plaintextSize: number;
  plaintextSha256: string;
  cipher: {
    algorithm: 'aes-256-gcm';
    iv: string;
    authTag: string;
    ciphertextSize: number;
    ciphertextSha256: string;
  };
  recipients: WrappedRecipientEntry[];
  publisherKeyId: string;
  signature: {
    algorithm: 'ed25519';
    keyId: string;
    value: string;
  };
}

export type PublisherPublicKeysInput =
  | string
  | Record<string, string>
  | { keys: Record<string, string>; revokedKeyIds?: string[] };

export interface SealRecipientInput {
  recipientId: string;
  publicKeyPem?: string;
  kek?: Buffer | Uint8Array | string;
}

export interface SealBundleOptions {
  product: string;
  version: string;
  customer: string;
  tenantId: string;
  contentType?: string;
  bundleId?: string;
  publisherKeyId?: string;
  createdAt?: string;
  publisherPrivateKeyPem: string;
  recipients?: SealRecipientInput[];
  recipientId?: string;
  recipientPublicKeyPem?: string;
  kekId?: string;
  kek?: Buffer | Uint8Array | string;
}

export interface VerifySealedBundleOptions {
  publisherPublicKeys: PublisherPublicKeysInput;
  expectedCustomer?: string;
  expectedProduct?: string;
  expectedTenantId?: string;
  expectedVersion?: string;
}

export interface UnsealBundleOptions extends VerifySealedBundleOptions {
  recipientPrivateKeyPem?: string;
  kek?: Buffer | Uint8Array | string;
  recipientId?: string;
}

export type VerifySealedBundleResult =
  | { valid: false; code: string; reason: string }
  | {
      valid: true;
      publisherKeyId: string;
      envelope: SealedBundleEnvelope;
      ciphertext: Buffer;
      iv: Buffer;
      authTag: Buffer;
    };

export interface UnsealedBundleResult {
  plaintext: Buffer;
  envelope: SealedBundleEnvelope;
  publisherKeyId: string;
  recipientId: string;
}

export interface SealedWasmComponentInput {
  name: string;
  bytes: Buffer | Uint8Array;
}

export interface CommercialSolutionInput {
  definition: OntologyPackage;
  wasmComponents?: SealedWasmComponentInput[];
  /** Optional metadata for commercial solution catalog / audit. */
  metadata?: Record<string, string>;
}

export interface UnsealedWasmComponent {
  name: string;
  bytes: Buffer;
  sha256: string;
}

export type UnsealedCommercialSolution =
  | {
      kind: 'wasm';
      wasmBytes: Buffer;
      sha256: string;
      envelope: SealedBundleEnvelope;
      publisherKeyId: string;
      recipientId: string;
    }
  | {
      kind: 'solution';
      ontology: Ontology;
      definition: OntologyPackage;
      definitionDigest: string;
      wasmComponents: ReadonlyMap<string, UnsealedWasmComponent>;
      metadata: Record<string, string>;
      envelope: SealedBundleEnvelope;
      publisherKeyId: string;
      recipientId: string;
    }
  | {
      kind: 'raw';
      bytes: Buffer;
      sha256: string;
      envelope: SealedBundleEnvelope;
      publisherKeyId: string;
      recipientId: string;
    };

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function assertNonEmptyString(value: unknown, field: string, maxLength = 256): string {
  if (typeof value !== 'string') {
    throw new BundleCryptoError('INVALID_SCHEMA', `Invalid ${field}: expected string`);
  }
  const trimmed = value.trim();
  if (!trimmed || trimmed.length > maxLength || trimmed !== value) {
    throw new BundleCryptoError('INVALID_SCHEMA', `Invalid ${field}: expected trimmed non-empty string (<= ${maxLength} chars)`);
  }
  return value;
}

function sha256Hex(buffer: Buffer | Uint8Array): string {
  return createHash('sha256').update(buffer).digest('hex');
}

function safeHexEqual(a: unknown, b: unknown): boolean {
  if (typeof a !== 'string' || typeof b !== 'string' || a.length !== b.length) return false;
  const bufA = Buffer.from(a, 'utf8');
  const bufB = Buffer.from(b, 'utf8');
  return bufA.length === bufB.length && timingSafeEqual(bufA, bufB);
}

function safeStringEqual(a: unknown, b: unknown): boolean {
  if (typeof a !== 'string' || typeof b !== 'string') return false;
  const hashA = createHash('sha256').update(a, 'utf8').digest();
  const hashB = createHash('sha256').update(b, 'utf8').digest();
  return timingSafeEqual(hashA, hashB) && a.length === b.length;
}

function decodeExactBase64(value: unknown, expectedBytes: number, field: string): Buffer {
  if (typeof value !== 'string' || !value || !BASE64_REGEX.test(value)) {
    throw new BundleCryptoError('INVALID_SCHEMA', `Invalid ${field}: expected base64 string`);
  }
  const bytes = Buffer.from(value, 'base64');
  if (bytes.length !== expectedBytes) {
    throw new BundleCryptoError('INVALID_SCHEMA', `Invalid ${field}: expected ${expectedBytes} bytes, got ${bytes.length}`);
  }
  return bytes;
}

function publicKeyFingerprint(keyObj: KeyObject): string {
  return sha256Hex(keyObj.export({ type: 'spki', format: 'der' }));
}

function normalizeKek(kek: Buffer | Uint8Array | string): Buffer {
  if (Buffer.isBuffer(kek) || kek instanceof Uint8Array) {
    if (kek.length !== 32) {
      throw new BundleCryptoError('INVALID_KEK', `Invalid KEK length: expected 32 bytes, got ${kek.length}`);
    }
    return Buffer.from(kek);
  }
  if (typeof kek === 'string') {
    const trimmed = kek.trim();
    if (/^[a-f0-9]{64}$/i.test(trimmed)) {
      return Buffer.from(trimmed, 'hex');
    }
    if (BASE64_REGEX.test(trimmed)) {
      const buf = Buffer.from(trimmed, 'base64');
      if (buf.length === 32) return buf;
    }
  }
  throw new BundleCryptoError('INVALID_KEK', 'Invalid KEK: expected 32-byte Buffer, 64-char hex string, or base64 encoding 32 bytes');
}

function resolvePublisherKey(
  publisherPublicKeys: unknown,
  keyId: string,
): { keyPem: string | null; reason: string | null } {
  if (typeof publisherPublicKeys === 'string') {
    return { keyPem: publisherPublicKeys, reason: null };
  }
  if (!isPlainObject(publisherPublicKeys)) {
    return { keyPem: null, reason: 'invalid_publisher_keyring' };
  }
  const hasStructuredKeys = isPlainObject(publisherPublicKeys.keys);
  if (hasStructuredKeys && Array.isArray(publisherPublicKeys.revokedKeyIds)) {
    if (publisherPublicKeys.revokedKeyIds.includes(keyId)) {
      return { keyPem: null, reason: `revoked_publisher_key_id:${keyId}` };
    }
  }
  const keyMap = (hasStructuredKeys ? publisherPublicKeys.keys : publisherPublicKeys) as Record<string, unknown>;
  if (!Object.prototype.hasOwnProperty.call(keyMap, keyId) || typeof keyMap[keyId] !== 'string') {
    return { keyPem: null, reason: `unknown_publisher_key_id:${keyId}` };
  }
  return { keyPem: keyMap[keyId] as string, reason: null };
}

/**
 * Generates an X25519 customer/site key pair for envelope DEK wrapping.
 */
export function generateRecipientKeyPair(recipientId = 'site-default'): RecipientKeyPair {
  const { publicKey, privateKey } = generateKeyPairSync('x25519');
  return {
    recipientId,
    algorithm: 'x25519',
    publicKeyPem: publicKey.export({ type: 'spki', format: 'pem' }).toString(),
    privateKeyPem: privateKey.export({ type: 'pkcs8', format: 'pem' }).toString(),
    publicKeyFingerprint: publicKeyFingerprint(publicKey),
  };
}

/**
 * Generates an Ed25519 publisher key pair for signing sealed bundle envelopes.
 */
export function generatePublisherKeyPair(
  keyId = `publisher-${new Date().toISOString().slice(0, 10)}`,
): PublisherKeyPair {
  const { publicKey, privateKey } = generateKeyPairSync('ed25519');
  return {
    keyId,
    algorithm: 'ed25519',
    publicKeyPem: publicKey.export({ type: 'spki', format: 'pem' }).toString(),
    privateKeyPem: privateKey.export({ type: 'pkcs8', format: 'pem' }).toString(),
    publicKeyFingerprint: publicKeyFingerprint(publicKey),
  };
}

/**
 * Builds canonical AES-256-GCM AAD binding format, product, version, customer, tenantId, and plaintextSha256.
 * Matches MDN Apollo's `buildBundleAad` bit-for-bit.
 */
export function buildBundleAad({
  format = SEALED_BUNDLE_FORMAT,
  product,
  version,
  customer,
  tenantId,
  plaintextSha256,
}: {
  format?: string;
  product: string;
  version: string;
  customer: string;
  tenantId: string;
  plaintextSha256: string;
}): Buffer {
  return Buffer.from(
    canonicalJson({
      format,
      product,
      version,
      customer,
      tenantId,
      plaintextSha256,
    }),
    'utf8',
  );
}

function buildWrapInfo({
  recipientId,
  algorithm,
  ephemeralPublicKeyFingerprint = null,
  recipientPublicKeyFingerprint = null,
  product,
  version,
  customer,
  tenantId,
}: {
  recipientId: string;
  algorithm: string;
  ephemeralPublicKeyFingerprint?: string | null;
  recipientPublicKeyFingerprint?: string | null;
  product: string;
  version: string;
  customer: string;
  tenantId: string;
}): Buffer {
  return Buffer.from(
    canonicalJson({
      purpose: 'mdn-sealed-bundle-dek-wrap-v1',
      recipientId,
      algorithm,
      ...(ephemeralPublicKeyFingerprint ? { ephemeralPublicKeyFingerprint } : {}),
      ...(recipientPublicKeyFingerprint ? { recipientPublicKeyFingerprint } : {}),
      product,
      version,
      customer,
      tenantId,
    }),
    'utf8',
  );
}

function wrapDekForX25519(
  dek: Buffer,
  recipient: { recipientId: string; publicKeyPem: string },
  context: { product: string; version: string; customer: string; tenantId: string },
): X25519RecipientEntry {
  const recipientId = assertNonEmptyString(recipient.recipientId, 'recipient.recipientId', 128);
  const recipientPub = createPublicKey(recipient.publicKeyPem);
  if (recipientPub.asymmetricKeyType !== 'x25519') {
    throw new BundleCryptoError(
      'INVALID_RECIPIENT_KEY',
      `Recipient "${recipientId}" key type "${recipientPub.asymmetricKeyType}" is not x25519`,
    );
  }
  const { publicKey: ephPub, privateKey: ephPriv } = generateKeyPairSync('x25519');
  const ephPubPem = ephPub.export({ type: 'spki', format: 'pem' }).toString();
  const ephPubFp = publicKeyFingerprint(ephPub);
  const recPubFp = publicKeyFingerprint(recipientPub);

  const salt = randomBytes(SALT_BYTES);
  const wrapIv = randomBytes(IV_BYTES);
  const wrapInfo = buildWrapInfo({
    recipientId,
    algorithm: RECIPIENT_ALG_X25519,
    ephemeralPublicKeyFingerprint: ephPubFp,
    recipientPublicKeyFingerprint: recPubFp,
    ...context,
  });

  const sharedSecret = diffieHellman({ privateKey: ephPriv, publicKey: recipientPub });
  let wrapKey: Buffer | undefined;
  try {
    wrapKey = Buffer.from(hkdfSync('sha256', sharedSecret, salt, wrapInfo, DEK_BYTES));
    const cipher = createCipheriv('aes-256-gcm', wrapKey, wrapIv, { authTagLength: AUTH_TAG_BYTES });
    cipher.setAAD(wrapInfo);
    const wrappedDek = Buffer.concat([cipher.update(dek), cipher.final()]);
    const authTag = cipher.getAuthTag();
    return {
      recipientId,
      algorithm: RECIPIENT_ALG_X25519,
      ephemeralPublicKeyPem: ephPubPem,
      recipientPublicKeyFingerprint: recPubFp,
      salt: salt.toString('base64'),
      iv: wrapIv.toString('base64'),
      wrappedDek: wrappedDek.toString('base64'),
      authTag: authTag.toString('base64'),
    };
  } finally {
    sharedSecret.fill(0);
    if (wrapKey) wrapKey.fill(0);
  }
}

function wrapDekForKek(
  dek: Buffer,
  recipient: { recipientId: string; kek: Buffer | Uint8Array | string },
  context: { product: string; version: string; customer: string; tenantId: string },
): KekRecipientEntry {
  const recipientId = assertNonEmptyString(recipient.recipientId, 'recipient.recipientId', 128);
  const kekBytes = normalizeKek(recipient.kek);
  const salt = randomBytes(SALT_BYTES);
  const wrapIv = randomBytes(IV_BYTES);
  const wrapInfo = buildWrapInfo({
    recipientId,
    algorithm: RECIPIENT_ALG_KEK,
    ...context,
  });

  let wrapKey: Buffer | undefined;
  try {
    wrapKey = Buffer.from(hkdfSync('sha256', kekBytes, salt, wrapInfo, DEK_BYTES));
    const cipher = createCipheriv('aes-256-gcm', wrapKey, wrapIv, { authTagLength: AUTH_TAG_BYTES });
    cipher.setAAD(wrapInfo);
    const wrappedDek = Buffer.concat([cipher.update(dek), cipher.final()]);
    const authTag = cipher.getAuthTag();
    return {
      recipientId,
      algorithm: RECIPIENT_ALG_KEK,
      salt: salt.toString('base64'),
      iv: wrapIv.toString('base64'),
      wrappedDek: wrappedDek.toString('base64'),
      authTag: authTag.toString('base64'),
    };
  } finally {
    kekBytes.fill(0);
    if (wrapKey) wrapKey.fill(0);
  }
}

export function envelopePayload<T extends Record<string, unknown>>(envelope: T): Omit<T, 'signature'> {
  const { signature: _sig, ...header } = envelope;
  return header;
}

/**
 * Serializes `{ envelope, ciphertext }` into the self-contained `MDNSB1\x00\x01` binary container.
 */
export function serializeSealedBundle({
  envelope,
  ciphertext,
}: {
  envelope: SealedBundleEnvelope | Record<string, unknown>;
  ciphertext: Buffer | Uint8Array;
}): Buffer {
  const envelopeBytes = Buffer.from(JSON.stringify(envelope), 'utf8');
  if (envelopeBytes.length > MAX_ENVELOPE_BYTES) {
    throw new BundleCryptoError('ENVELOPE_TOO_LARGE', `Sealed bundle envelope exceeds ${MAX_ENVELOPE_BYTES} bytes`);
  }
  const lenBuf = Buffer.alloc(4);
  lenBuf.writeUInt32BE(envelopeBytes.length, 0);
  const ctBuf = Buffer.isBuffer(ciphertext) ? ciphertext : Buffer.from(ciphertext);
  return Buffer.concat([SEALED_BUNDLE_MAGIC, lenBuf, envelopeBytes, ctBuf]);
}

/**
 * Parses a sealed bundle from a binary `Buffer`/`Uint8Array` container or in-memory object form.
 */
export function parseSealedBundle(sealedBundle: unknown): { envelope: Record<string, unknown>; ciphertext: Buffer } {
  if (Buffer.isBuffer(sealedBundle) || sealedBundle instanceof Uint8Array) {
    const buf = Buffer.isBuffer(sealedBundle) ? sealedBundle : Buffer.from(sealedBundle);
    const minHeaderLen = SEALED_BUNDLE_MAGIC.length + 4;
    if (buf.length < minHeaderLen) {
      throw new BundleCryptoError('MALFORMED_BUNDLE', 'Sealed bundle is truncated');
    }
    if (!timingSafeEqual(buf.subarray(0, SEALED_BUNDLE_MAGIC.length), SEALED_BUNDLE_MAGIC)) {
      throw new BundleCryptoError('MALFORMED_BUNDLE', 'Invalid sealed bundle magic header');
    }
    const envelopeLen = buf.readUInt32BE(SEALED_BUNDLE_MAGIC.length);
    if (envelopeLen === 0 || envelopeLen > MAX_ENVELOPE_BYTES || minHeaderLen + envelopeLen > buf.length) {
      throw new BundleCryptoError('MALFORMED_BUNDLE', 'Invalid sealed bundle envelope length');
    }
    const envelopeJson = buf.subarray(minHeaderLen, minHeaderLen + envelopeLen).toString('utf8');
    let envelope: unknown;
    try {
      envelope = JSON.parse(envelopeJson);
    } catch (error) {
      throw new BundleCryptoError('MALFORMED_BUNDLE', `Malformed sealed bundle envelope JSON: ${(error as Error).message}`);
    }
    if (!isPlainObject(envelope)) {
      throw new BundleCryptoError('MALFORMED_BUNDLE', 'Sealed bundle envelope must be a JSON object');
    }
    const ciphertext = buf.subarray(minHeaderLen + envelopeLen);
    return { envelope, ciphertext };
  }

  if (isPlainObject(sealedBundle)) {
    if (Buffer.isBuffer(sealedBundle.bundle) || sealedBundle.bundle instanceof Uint8Array) {
      return parseSealedBundle(sealedBundle.bundle);
    }
    if (isPlainObject(sealedBundle.envelope) && sealedBundle.ciphertext !== undefined) {
      const ciphertext = Buffer.isBuffer(sealedBundle.ciphertext)
        ? sealedBundle.ciphertext
        : sealedBundle.ciphertext instanceof Uint8Array
          ? Buffer.from(sealedBundle.ciphertext)
          : typeof sealedBundle.ciphertext === 'string'
            ? Buffer.from(sealedBundle.ciphertext, 'base64')
            : null;
      if (!ciphertext) {
        throw new BundleCryptoError('MALFORMED_BUNDLE', 'Invalid ciphertext in sealed bundle object');
      }
      return { envelope: sealedBundle.envelope, ciphertext };
    }
    if (sealedBundle.format === SEALED_BUNDLE_FORMAT && sealedBundle.ciphertext !== undefined) {
      const { ciphertext: rawCt, ...envelope } = sealedBundle;
      const ciphertext = Buffer.isBuffer(rawCt)
        ? rawCt
        : rawCt instanceof Uint8Array
          ? Buffer.from(rawCt)
          : typeof rawCt === 'string'
            ? Buffer.from(rawCt, 'base64')
            : null;
      if (!ciphertext) {
        throw new BundleCryptoError('MALFORMED_BUNDLE', 'Invalid ciphertext in flat sealed bundle object');
      }
      return { envelope, ciphertext };
    }
  }

  throw new BundleCryptoError('MALFORMED_BUNDLE', 'Unsupported sealed bundle input');
}

function validateEnvelopeSchema(
  envelope: Record<string, unknown>,
  ciphertextLength: number | null = null,
): { iv: Buffer; authTag: Buffer; sigBytes: Buffer; envelope: SealedBundleEnvelope } {
  if (!isPlainObject(envelope)) {
    throw new BundleCryptoError('INVALID_SCHEMA', 'Sealed bundle envelope must be a JSON object');
  }
  if (envelope.format !== SEALED_BUNDLE_FORMAT) {
    throw new BundleCryptoError('INVALID_SCHEMA', `Unsupported sealed bundle format: ${String(envelope.format)}`);
  }
  assertNonEmptyString(envelope.bundleId, 'bundleId', 128);
  assertNonEmptyString(envelope.product, 'product', 128);
  assertNonEmptyString(envelope.version, 'version', 128);
  assertNonEmptyString(envelope.customer, 'customer', 256);
  assertNonEmptyString(envelope.tenantId, 'tenantId', 128);
  assertNonEmptyString(envelope.contentType, 'contentType', 128);
  assertNonEmptyString(envelope.publisherKeyId, 'publisherKeyId', 128);
  if (typeof envelope.createdAt !== 'string' || Number.isNaN(Date.parse(envelope.createdAt))) {
    throw new BundleCryptoError('INVALID_SCHEMA', 'Invalid createdAt timestamp');
  }
  if (!Number.isInteger(envelope.plaintextSize) || (envelope.plaintextSize as number) < 0) {
    throw new BundleCryptoError('INVALID_SCHEMA', 'Invalid plaintextSize');
  }
  if (typeof envelope.plaintextSha256 !== 'string' || !SHA256_HEX_REGEX.test(envelope.plaintextSha256)) {
    throw new BundleCryptoError('INVALID_SCHEMA', 'Invalid plaintextSha256');
  }
  if (!isPlainObject(envelope.cipher)) {
    throw new BundleCryptoError('INVALID_SCHEMA', 'Missing cipher metadata');
  }
  if (envelope.cipher.algorithm !== 'aes-256-gcm') {
    throw new BundleCryptoError('INVALID_SCHEMA', `Unsupported cipher algorithm: ${String(envelope.cipher.algorithm)}`);
  }
  const iv = decodeExactBase64(envelope.cipher.iv, IV_BYTES, 'cipher.iv');
  const authTag = decodeExactBase64(envelope.cipher.authTag, AUTH_TAG_BYTES, 'cipher.authTag');
  if (!Number.isInteger(envelope.cipher.ciphertextSize) || (envelope.cipher.ciphertextSize as number) < 0) {
    throw new BundleCryptoError('INVALID_SCHEMA', 'Invalid cipher.ciphertextSize');
  }
  if (typeof envelope.cipher.ciphertextSha256 !== 'string' || !SHA256_HEX_REGEX.test(envelope.cipher.ciphertextSha256)) {
    throw new BundleCryptoError('INVALID_SCHEMA', 'Invalid cipher.ciphertextSha256');
  }
  if (ciphertextLength !== null && ciphertextLength !== envelope.cipher.ciphertextSize) {
    throw new BundleCryptoError(
      'CIPHERTEXT_SIZE_MISMATCH',
      `Ciphertext length mismatch: expected ${envelope.cipher.ciphertextSize} bytes, got ${ciphertextLength}`,
    );
  }
  if (!Array.isArray(envelope.recipients) || envelope.recipients.length === 0) {
    throw new BundleCryptoError('INVALID_SCHEMA', 'Sealed bundle must contain at least one wrapped recipient entry');
  }
  const seenRecipients = new Set<string>();
  for (const r of envelope.recipients) {
    if (!isPlainObject(r)) {
      throw new BundleCryptoError('INVALID_SCHEMA', 'Recipient entry must be an object');
    }
    const rid = assertNonEmptyString(r.recipientId, 'recipients[].recipientId', 128);
    if (seenRecipients.has(rid)) {
      throw new BundleCryptoError('INVALID_SCHEMA', `Duplicate recipientId: ${rid}`);
    }
    seenRecipients.add(rid);
    if (r.algorithm === RECIPIENT_ALG_X25519) {
      if (typeof r.ephemeralPublicKeyPem !== 'string' || !r.ephemeralPublicKeyPem.trim() || r.ephemeralPublicKeyPem.length > 4096) {
        throw new BundleCryptoError('INVALID_SCHEMA', 'Invalid recipients[].ephemeralPublicKeyPem');
      }
      if (typeof r.recipientPublicKeyFingerprint !== 'string' || !SHA256_HEX_REGEX.test(r.recipientPublicKeyFingerprint)) {
        throw new BundleCryptoError('INVALID_SCHEMA', 'Invalid recipients[].recipientPublicKeyFingerprint');
      }
    } else if (r.algorithm !== RECIPIENT_ALG_KEK) {
      throw new BundleCryptoError('INVALID_SCHEMA', `Unsupported recipient algorithm: ${String(r.algorithm)}`);
    }
    decodeExactBase64(r.salt, SALT_BYTES, 'recipients[].salt');
    decodeExactBase64(r.iv, IV_BYTES, 'recipients[].iv');
    decodeExactBase64(r.wrappedDek, DEK_BYTES, 'recipients[].wrappedDek');
    decodeExactBase64(r.authTag, AUTH_TAG_BYTES, 'recipients[].authTag');
  }

  if (!isPlainObject(envelope.signature)) {
    throw new BundleCryptoError('MISSING_SIGNATURE', 'Sealed bundle is missing publisher signature');
  }
  if (envelope.signature.algorithm !== 'ed25519') {
    throw new BundleCryptoError('INVALID_SIGNATURE', `Unsupported signature algorithm: ${String(envelope.signature.algorithm)}`);
  }
  assertNonEmptyString(envelope.signature.keyId, 'signature.keyId', 128);
  if (envelope.signature.keyId !== envelope.publisherKeyId) {
    throw new BundleCryptoError('INVALID_SIGNATURE', 'signature.keyId does not match publisherKeyId');
  }
  const sigBytes = decodeExactBase64(envelope.signature.value, 64, 'signature.value');
  return { iv, authTag, sigBytes, envelope: envelope as unknown as SealedBundleEnvelope };
}

/**
 * Seals (encrypts + wraps DEK + Ed25519 signs) a plaintext buffer for one or more recipients.
 */
export function sealBundle(
  plaintextInput: Buffer | Uint8Array | string,
  options: SealBundleOptions,
): {
  format: typeof SEALED_BUNDLE_FORMAT;
  envelope: SealedBundleEnvelope;
  ciphertext: Buffer;
  bundle: Buffer;
} {
  const plaintext = Buffer.isBuffer(plaintextInput)
    ? plaintextInput
    : plaintextInput instanceof Uint8Array
      ? Buffer.from(plaintextInput)
      : typeof plaintextInput === 'string'
        ? Buffer.from(plaintextInput, 'utf8')
        : null;
  if (!plaintext) {
    throw new BundleCryptoError('INVALID_INPUT', 'sealBundle requires a Buffer, Uint8Array, or string plaintext');
  }

  const product = assertNonEmptyString(options.product, 'product', 128);
  const version = assertNonEmptyString(options.version, 'version', 128);
  const customer = assertNonEmptyString(options.customer, 'customer', 256);
  const tenantId = assertNonEmptyString(options.tenantId, 'tenantId', 128);
  const contentType = assertNonEmptyString(options.contentType ?? 'application/gzip', 'contentType', 128);
  const bundleId = assertNonEmptyString(options.bundleId ?? randomUUID(), 'bundleId', 128);
  const publisherKeyId = assertNonEmptyString(options.publisherKeyId ?? 'publisher-default', 'publisherKeyId', 128);
  const createdAt = options.createdAt ?? new Date().toISOString();
  if (typeof createdAt !== 'string' || Number.isNaN(Date.parse(createdAt))) {
    throw new BundleCryptoError('INVALID_SCHEMA', 'Invalid createdAt ISO timestamp');
  }

  if (typeof options.publisherPrivateKeyPem !== 'string' || !options.publisherPrivateKeyPem.trim()) {
    throw new BundleCryptoError('INVALID_PUBLISHER_KEY', 'sealBundle requires publisherPrivateKeyPem (Ed25519)');
  }
  const publisherPriv = createPrivateKey(options.publisherPrivateKeyPem);
  if (publisherPriv.asymmetricKeyType !== 'ed25519') {
    throw new BundleCryptoError(
      'INVALID_PUBLISHER_KEY',
      `Publisher key type "${publisherPriv.asymmetricKeyType}" is not ed25519`,
    );
  }

  const recipientInputs: SealRecipientInput[] = [];
  if (Array.isArray(options.recipients)) {
    recipientInputs.push(...options.recipients);
  }
  if (options.recipientPublicKeyPem) {
    recipientInputs.push({
      recipientId: options.recipientId ?? 'default',
      publicKeyPem: options.recipientPublicKeyPem,
    });
  }
  if (options.kek !== undefined && options.kek !== null) {
    recipientInputs.push({
      recipientId: options.kekId ?? options.recipientId ?? 'kek-default',
      kek: options.kek,
    });
  }
  if (recipientInputs.length === 0) {
    throw new BundleCryptoError(
      'MISSING_RECIPIENTS',
      'sealBundle requires at least one recipient (recipients[], recipientPublicKeyPem, or kek)',
    );
  }

  const seenIds = new Set<string>();
  for (const r of recipientInputs) {
    const rid = assertNonEmptyString(r?.recipientId, 'recipient.recipientId', 128);
    if (seenIds.has(rid)) {
      throw new BundleCryptoError('DUPLICATE_RECIPIENT', `Duplicate recipientId: ${rid}`);
    }
    seenIds.add(rid);
  }

  const plaintextSha256 = sha256Hex(plaintext);
  const dek = randomBytes(DEK_BYTES);
  const iv = randomBytes(IV_BYTES);
  const aad = buildBundleAad({
    format: SEALED_BUNDLE_FORMAT,
    product,
    version,
    customer,
    tenantId,
    plaintextSha256,
  });

  let ciphertext: Buffer;
  let authTag: Buffer;
  let wrappedRecipients: WrappedRecipientEntry[];
  try {
    const cipher = createCipheriv('aes-256-gcm', dek, iv, { authTagLength: AUTH_TAG_BYTES });
    cipher.setAAD(aad);
    ciphertext = Buffer.concat([cipher.update(plaintext), cipher.final()]);
    authTag = cipher.getAuthTag();

    const context = { product, version, customer, tenantId };
    wrappedRecipients = recipientInputs.map(r => {
      if (r.publicKeyPem) {
        return wrapDekForX25519(dek, { recipientId: r.recipientId, publicKeyPem: r.publicKeyPem }, context);
      }
      if (r.kek !== undefined && r.kek !== null) {
        return wrapDekForKek(dek, { recipientId: r.recipientId, kek: r.kek }, context);
      }
      throw new BundleCryptoError(
        'INVALID_RECIPIENT',
        `Recipient "${r.recipientId}" must provide publicKeyPem (X25519) or kek`,
      );
    });
  } finally {
    dek.fill(0);
  }

  const header = {
    format: SEALED_BUNDLE_FORMAT,
    bundleId,
    product,
    version,
    customer,
    tenantId,
    createdAt,
    contentType,
    plaintextSize: plaintext.length,
    plaintextSha256,
    cipher: {
      algorithm: 'aes-256-gcm' as const,
      iv: iv.toString('base64'),
      authTag: authTag.toString('base64'),
      ciphertextSize: ciphertext.length,
      ciphertextSha256: sha256Hex(ciphertext),
    },
    recipients: wrappedRecipients,
    publisherKeyId,
  };

  const sigValue = cryptoSign(null, Buffer.from(canonicalJson(header), 'utf8'), publisherPriv).toString('base64');
  const envelope: SealedBundleEnvelope = {
    ...header,
    signature: {
      algorithm: 'ed25519',
      keyId: publisherKeyId,
      value: sigValue,
    },
  };

  const bundle = serializeSealedBundle({ envelope, ciphertext });
  return {
    format: SEALED_BUNDLE_FORMAT,
    envelope,
    ciphertext,
    bundle,
  };
}

/**
 * Seals a plaintext buffer and returns the self-contained binary `MDNSB1\x00\x01` Buffer.
 */
export function sealBundleToBuffer(
  plaintextInput: Buffer | Uint8Array | string,
  options: SealBundleOptions,
): Buffer {
  return sealBundle(plaintextInput, options).bundle;
}

/**
 * Verifies the Ed25519 publisher signature, envelope schema, ciphertext SHA-256, and optional
 * customer/product/tenant/version bindings WITHOUT decrypting or requiring any recipient private key.
 */
export function verifySealedBundle(
  sealedBundle: unknown,
  options: VerifySealedBundleOptions,
): VerifySealedBundleResult {
  let parsed: { envelope: Record<string, unknown>; ciphertext: Buffer };
  try {
    parsed = parseSealedBundle(sealedBundle);
  } catch (error) {
    const err = error as BundleCryptoError;
    return { valid: false, code: err.code ?? 'MALFORMED_BUNDLE', reason: err.message };
  }

  const { envelope: rawEnvelope, ciphertext } = parsed;
  let validated: { iv: Buffer; authTag: Buffer; sigBytes: Buffer; envelope: SealedBundleEnvelope };
  try {
    validated = validateEnvelopeSchema(rawEnvelope, ciphertext.length);
  } catch (error) {
    const err = error as BundleCryptoError;
    return { valid: false, code: err.code ?? 'INVALID_SCHEMA', reason: err.message };
  }

  const { envelope } = validated;

  if (!options.publisherPublicKeys) {
    return { valid: false, code: 'MISSING_PUBLISHER_KEY', reason: 'publisherPublicKeys is required for verification' };
  }

  const resolved = resolvePublisherKey(options.publisherPublicKeys, envelope.signature.keyId);
  if (!resolved.keyPem) {
    return { valid: false, code: 'UNKNOWN_PUBLISHER_KEY', reason: resolved.reason ?? 'unknown_publisher_key' };
  }

  let pubKeyObj: KeyObject;
  try {
    pubKeyObj = createPublicKey(resolved.keyPem);
    if (pubKeyObj.asymmetricKeyType !== 'ed25519') {
      return {
        valid: false,
        code: 'INVALID_PUBLISHER_KEY',
        reason: `Unsupported publisher key type: ${pubKeyObj.asymmetricKeyType}`,
      };
    }
  } catch (error) {
    return { valid: false, code: 'INVALID_PUBLISHER_KEY', reason: `Invalid publisher public key: ${(error as Error).message}` };
  }

  const headerBytes = Buffer.from(canonicalJson(envelopePayload(rawEnvelope)), 'utf8');
  let sigValid = false;
  try {
    sigValid = cryptoVerify(null, headerBytes, pubKeyObj, validated.sigBytes);
  } catch {
    sigValid = false;
  }
  if (!sigValid) {
    return { valid: false, code: 'INVALID_SIGNATURE', reason: 'Publisher Ed25519 signature verification failed' };
  }

  const actualCiphertextSha256 = sha256Hex(ciphertext);
  if (!safeHexEqual(actualCiphertextSha256, envelope.cipher.ciphertextSha256)) {
    return {
      valid: false,
      code: 'CIPHERTEXT_DIGEST_MISMATCH',
      reason: `Ciphertext SHA-256 mismatch: expected ${envelope.cipher.ciphertextSha256}, got ${actualCiphertextSha256}`,
    };
  }

  if (options.expectedCustomer !== undefined && !safeStringEqual(envelope.customer, String(options.expectedCustomer))) {
    return {
      valid: false,
      code: 'CUSTOMER_MISMATCH',
      reason: `Bundle customer mismatch: expected ${options.expectedCustomer}, got ${envelope.customer}`,
    };
  }
  if (options.expectedProduct !== undefined && !safeStringEqual(envelope.product, String(options.expectedProduct))) {
    return {
      valid: false,
      code: 'PRODUCT_MISMATCH',
      reason: `Bundle product mismatch: expected ${options.expectedProduct}, got ${envelope.product}`,
    };
  }
  if (options.expectedTenantId !== undefined && !safeStringEqual(envelope.tenantId, String(options.expectedTenantId))) {
    return {
      valid: false,
      code: 'TENANT_MISMATCH',
      reason: `Bundle tenantId mismatch: expected ${options.expectedTenantId}, got ${envelope.tenantId}`,
    };
  }
  if (options.expectedVersion !== undefined && !safeStringEqual(envelope.version, String(options.expectedVersion))) {
    return {
      valid: false,
      code: 'VERSION_MISMATCH',
      reason: `Bundle version mismatch: expected ${options.expectedVersion}, got ${envelope.version}`,
    };
  }

  return {
    valid: true,
    publisherKeyId: envelope.signature.keyId,
    envelope,
    ciphertext,
    iv: validated.iv,
    authTag: validated.authTag,
  };
}

function unwrapDekWithX25519(
  envelope: SealedBundleEnvelope,
  recipientPrivateKeyPem: string,
  preferredRecipientId: string | null = null,
): { dek: Buffer; recipientId: string } {
  const privKey = createPrivateKey(recipientPrivateKeyPem);
  if (privKey.asymmetricKeyType !== 'x25519') {
    throw new BundleCryptoError(
      'INVALID_RECIPIENT_KEY',
      `Recipient private key type "${privKey.asymmetricKeyType}" is not x25519`,
    );
  }
  const derivedPubFp = publicKeyFingerprint(createPublicKey(privKey));

  const candidates = envelope.recipients.filter((r): r is X25519RecipientEntry => {
    if (r.algorithm !== RECIPIENT_ALG_X25519) return false;
    if (preferredRecipientId && r.recipientId !== preferredRecipientId) return false;
    return safeHexEqual(r.recipientPublicKeyFingerprint, derivedPubFp);
  });

  const entry = candidates[0];
  if (!entry) {
    throw new BundleCryptoError(
      'RECIPIENT_KEY_MISMATCH',
      preferredRecipientId
        ? `No X25519 recipient entry matching recipientId "${preferredRecipientId}" and provided private key`
        : 'Provided X25519 private key does not match any recipient in this sealed bundle',
    );
  }

  const ephPub = createPublicKey(entry.ephemeralPublicKeyPem);
  if (ephPub.asymmetricKeyType !== 'x25519') {
    throw new BundleCryptoError('INVALID_RECIPIENT_KEY', 'Ephemeral key in recipient entry is not x25519');
  }
  const ephPubFp = publicKeyFingerprint(ephPub);
  const salt = decodeExactBase64(entry.salt, SALT_BYTES, 'recipients[].salt');
  const wrapIv = decodeExactBase64(entry.iv, IV_BYTES, 'recipients[].iv');
  const wrappedDek = decodeExactBase64(entry.wrappedDek, DEK_BYTES, 'recipients[].wrappedDek');
  const wrapTag = decodeExactBase64(entry.authTag, AUTH_TAG_BYTES, 'recipients[].authTag');

  const wrapInfo = buildWrapInfo({
    recipientId: entry.recipientId,
    algorithm: RECIPIENT_ALG_X25519,
    ephemeralPublicKeyFingerprint: ephPubFp,
    recipientPublicKeyFingerprint: derivedPubFp,
    product: envelope.product,
    version: envelope.version,
    customer: envelope.customer,
    tenantId: envelope.tenantId,
  });

  const sharedSecret = diffieHellman({ privateKey: privKey, publicKey: ephPub });
  let wrapKey: Buffer | undefined;
  try {
    wrapKey = Buffer.from(hkdfSync('sha256', sharedSecret, salt, wrapInfo, DEK_BYTES));
    const decipher = createDecipheriv('aes-256-gcm', wrapKey, wrapIv, { authTagLength: AUTH_TAG_BYTES });
    decipher.setAAD(wrapInfo);
    decipher.setAuthTag(wrapTag);
    const dek = Buffer.concat([decipher.update(wrappedDek), decipher.final()]);
    if (dek.length !== DEK_BYTES) {
      dek.fill(0);
      throw new BundleCryptoError('DEK_UNWRAP_FAILED', 'Unwrapped DEK has unexpected length');
    }
    return { dek, recipientId: entry.recipientId };
  } catch (error) {
    if (error instanceof BundleCryptoError) throw error;
    throw new BundleCryptoError('DEK_UNWRAP_FAILED', `Failed to unwrap DEK for recipient "${entry.recipientId}": ${(error as Error).message}`);
  } finally {
    sharedSecret.fill(0);
    if (wrapKey) wrapKey.fill(0);
  }
}

function unwrapDekWithKek(
  envelope: SealedBundleEnvelope,
  kek: Buffer | Uint8Array | string,
  preferredRecipientId: string | null = null,
): { dek: Buffer; recipientId: string } {
  const kekBytes = normalizeKek(kek);
  const candidates = envelope.recipients.filter((r): r is KekRecipientEntry => {
    if (r.algorithm !== RECIPIENT_ALG_KEK) return false;
    if (preferredRecipientId && r.recipientId !== preferredRecipientId) return false;
    return true;
  });
  if (candidates.length === 0) {
    kekBytes.fill(0);
    throw new BundleCryptoError(
      'RECIPIENT_KEY_MISMATCH',
      preferredRecipientId
        ? `No KEK recipient entry matching recipientId "${preferredRecipientId}"`
        : 'Sealed bundle contains no KEK-wrapped recipient entries',
    );
  }

  try {
    for (const entry of candidates) {
      const salt = decodeExactBase64(entry.salt, SALT_BYTES, 'recipients[].salt');
      const wrapIv = decodeExactBase64(entry.iv, IV_BYTES, 'recipients[].iv');
      const wrappedDek = decodeExactBase64(entry.wrappedDek, DEK_BYTES, 'recipients[].wrappedDek');
      const wrapTag = decodeExactBase64(entry.authTag, AUTH_TAG_BYTES, 'recipients[].authTag');
      const wrapInfo = buildWrapInfo({
        recipientId: entry.recipientId,
        algorithm: RECIPIENT_ALG_KEK,
        product: envelope.product,
        version: envelope.version,
        customer: envelope.customer,
        tenantId: envelope.tenantId,
      });

      let wrapKey: Buffer | undefined;
      try {
        wrapKey = Buffer.from(hkdfSync('sha256', kekBytes, salt, wrapInfo, DEK_BYTES));
        const decipher = createDecipheriv('aes-256-gcm', wrapKey, wrapIv, { authTagLength: AUTH_TAG_BYTES });
        decipher.setAAD(wrapInfo);
        decipher.setAuthTag(wrapTag);
        const dek = Buffer.concat([decipher.update(wrappedDek), decipher.final()]);
        if (dek.length === DEK_BYTES) {
          return { dek, recipientId: entry.recipientId };
        }
        dek.fill(0);
      } catch {
        // Try next candidate KEK entry if multiple exist.
      } finally {
        if (wrapKey) wrapKey.fill(0);
      }
    }
    throw new BundleCryptoError('DEK_UNWRAP_FAILED', 'Failed to unwrap DEK with provided KEK');
  } finally {
    kekBytes.fill(0);
  }
}

/**
 * Verifies Ed25519 signature BEFORE attempting any decryption, checks ciphertext digest & metadata
 * expectations, unwraps DEK, decrypts entirely in memory with canonical AAD, verifies `plaintextSha256`,
 * and returns `{ plaintext, envelope, publisherKeyId, recipientId }` without touching disk.
 */
export function unsealBundle(
  sealedBundle: unknown,
  options: UnsealBundleOptions,
): UnsealedBundleResult {
  const verified = verifySealedBundle(sealedBundle, options);
  if (!verified.valid) {
    throw new BundleCryptoError(verified.code ?? 'VERIFICATION_FAILED', verified.reason);
  }

  const { envelope, ciphertext, iv, authTag, publisherKeyId } = verified;

  let unwrapped: { dek: Buffer; recipientId: string };
  if (options.recipientPrivateKeyPem) {
    unwrapped = unwrapDekWithX25519(envelope, options.recipientPrivateKeyPem, options.recipientId ?? null);
  } else if (options.kek !== undefined && options.kek !== null) {
    unwrapped = unwrapDekWithKek(envelope, options.kek, options.recipientId ?? null);
  } else {
    throw new BundleCryptoError('MISSING_DECRYPTION_KEY', 'unsealBundle requires recipientPrivateKeyPem (X25519) or kek');
  }

  const { dek, recipientId } = unwrapped;
  const aad = buildBundleAad({
    format: envelope.format,
    product: envelope.product,
    version: envelope.version,
    customer: envelope.customer,
    tenantId: envelope.tenantId,
    plaintextSha256: envelope.plaintextSha256,
  });

  let plaintext: Buffer;
  try {
    const decipher = createDecipheriv('aes-256-gcm', dek, iv, { authTagLength: AUTH_TAG_BYTES });
    decipher.setAAD(aad);
    decipher.setAuthTag(authTag);
    plaintext = Buffer.concat([decipher.update(ciphertext), decipher.final()]);
  } catch (error) {
    throw new BundleCryptoError('DECRYPTION_FAILED', `Authenticated AES-256-GCM decryption failed: ${(error as Error).message}`);
  } finally {
    dek.fill(0);
  }

  if (plaintext.length !== envelope.plaintextSize) {
    throw new BundleCryptoError(
      'PLAINTEXT_SIZE_MISMATCH',
      `Decrypted plaintext size mismatch: expected ${envelope.plaintextSize}, got ${plaintext.length}`,
    );
  }
  const actualPlaintextSha256 = sha256Hex(plaintext);
  if (!safeHexEqual(actualPlaintextSha256, envelope.plaintextSha256)) {
    throw new BundleCryptoError(
      'PLAINTEXT_DIGEST_MISMATCH',
      `Decrypted plaintext SHA-256 mismatch: expected ${envelope.plaintextSha256}, got ${actualPlaintextSha256}`,
    );
  }

  return {
    plaintext,
    envelope,
    publisherKeyId,
    recipientId,
  };
}

/**
 * In-memory-only unseal API returning the verified plaintext `Buffer` without ever touching disk.
 */
export function unsealBundleToBuffer(sealedBundle: unknown, options: UnsealBundleOptions): Buffer {
  return unsealBundle(sealedBundle, options).plaintext;
}

/**
 * Inspects sealed bundle envelope metadata without verifying signature or decrypting ciphertext.
 */
export function inspectSealedBundle(sealedBundle: unknown) {
  const { envelope: rawEnvelope, ciphertext } = parseSealedBundle(sealedBundle);
  const { envelope } = validateEnvelopeSchema(rawEnvelope, ciphertext.length);
  return {
    verified: false as const,
    format: envelope.format,
    bundleId: envelope.bundleId,
    product: envelope.product,
    version: envelope.version,
    customer: envelope.customer,
    tenantId: envelope.tenantId,
    createdAt: envelope.createdAt,
    contentType: envelope.contentType,
    plaintextSize: envelope.plaintextSize,
    plaintextSha256: envelope.plaintextSha256,
    ciphertextSize: envelope.cipher.ciphertextSize,
    ciphertextSha256: envelope.cipher.ciphertextSha256,
    cipherAlgorithm: envelope.cipher.algorithm,
    publisherKeyId: envelope.publisherKeyId,
    recipients: envelope.recipients.map(r => ({
      recipientId: r.recipientId,
      algorithm: r.algorithm,
      ...('recipientPublicKeyFingerprint' in r ? { recipientPublicKeyFingerprint: r.recipientPublicKeyFingerprint } : {}),
    })),
  };
}

function assertValidWasmBytes(bytes: Buffer, label: string): void {
  if (bytes.length < 8 || !timingSafeEqual(bytes.subarray(0, 4), WASM_MAGIC)) {
    throw new BundleCryptoError('INVALID_WASM_BINARY', `${label} does not start with valid WebAssembly magic (\\0asm)`);
  }
}

/**
 * Packages an Ontology definition and optional compiled WASM Component binaries into an
 * encrypted, Ed25519-signed `.mdnseal` binary buffer (WASM-first, no plaintext `implementation.mjs`).
 */
export function sealCommercialSolution(
  solution: CommercialSolutionInput,
  options: Omit<SealBundleOptions, 'contentType'>,
): {
  format: typeof SEALED_BUNDLE_FORMAT;
  envelope: SealedBundleEnvelope;
  ciphertext: Buffer;
  bundle: Buffer;
} {
  const definition = ontologyPackageSchema.parse(solution.definition);
  const model = new Ontology(definition.document);
  if (
    definition.ontology !== model.document.id
    || definition.version !== model.document.version
    || definition.digest !== model.digest
  ) {
    throw new BundleCryptoError('INVALID_SOLUTION', 'Ontology definition package identity/digest mismatch');
  }

  const components = (solution.wasmComponents ?? []).map(component => {
    const name = assertNonEmptyString(component.name, 'wasmComponents[].name', 128);
    const buf = Buffer.isBuffer(component.bytes) ? component.bytes : Buffer.from(component.bytes);
    assertValidWasmBytes(buf, `WASM component "${name}"`);
    return {
      name,
      sha256: sha256Hex(buf),
      size: buf.length,
      bytesBase64: buf.toString('base64'),
    };
  });

  const payload = {
    format: COMMERCIAL_SOLUTION_FORMAT,
    definition,
    wasmComponents: components,
    metadata: solution.metadata ?? {},
  };
  return sealBundle(Buffer.from(JSON.stringify(payload), 'utf8'), {
    ...options,
    contentType: COMMERCIAL_SOLUTION_CONTENT_TYPE,
  });
}

/**
 * Unseals a commercial `.mdnseal` bundle strictly in memory — NEVER writes plaintext to disk.
 *
 * Supports:
 * - `application/wasm`: returns verified WebAssembly Component bytes + SHA-256 directly in memory
 * - `application/vnd.mdn.solution+json` / `application/json`: parses Ontology definition + verified
 *   WASM Component binaries directly in memory (WASM-first; rejects plaintext JS code injection)
 * - Generic sealed binary payloads: returns verified raw `Buffer` + SHA-256 in memory
 */
export function unsealCommercialSolution(
  sealedBundle: unknown,
  options: UnsealBundleOptions,
): UnsealedCommercialSolution {
  const { plaintext, envelope, publisherKeyId, recipientId } = unsealBundle(sealedBundle, options);

  if (envelope.contentType === WASM_CONTENT_TYPE) {
    assertValidWasmBytes(plaintext, 'Sealed WASM payload');
    return {
      kind: 'wasm',
      wasmBytes: plaintext,
      sha256: envelope.plaintextSha256,
      envelope,
      publisherKeyId,
      recipientId,
    };
  }

  if (
    envelope.contentType === COMMERCIAL_SOLUTION_CONTENT_TYPE
    || envelope.contentType === 'application/json'
  ) {
    let parsed: unknown;
    try {
      parsed = JSON.parse(plaintext.toString('utf8'));
    } catch (error) {
      throw new BundleCryptoError('INVALID_SOLUTION', `Malformed commercial solution JSON: ${(error as Error).message}`);
    }
    if (!isPlainObject(parsed)) {
      throw new BundleCryptoError('INVALID_SOLUTION', 'Commercial solution payload must be a JSON object');
    }

    // Reject plaintext JS implementation payloads in WASM-first commercial bundles.
    if (Object.prototype.hasOwnProperty.call(parsed, 'implementationJs') || Object.prototype.hasOwnProperty.call(parsed, 'implementationModule')) {
      throw new BundleCryptoError('DISALLOWED_PLAINTEXT_JS', 'Commercial sealed solutions are WASM-first and disallow plaintext JS implementations');
    }

    let definitionRaw: unknown;
    let rawComponents: unknown[] = [];
    let metadata: Record<string, string> = {};

    if (parsed.format === COMMERCIAL_SOLUTION_FORMAT) {
      definitionRaw = parsed.definition;
      if (parsed.wasmComponents !== undefined) {
        if (!Array.isArray(parsed.wasmComponents)) {
          throw new BundleCryptoError('INVALID_SOLUTION', 'wasmComponents must be an array');
        }
        rawComponents = parsed.wasmComponents;
      }
      if (isPlainObject(parsed.metadata)) {
        for (const [k, v] of Object.entries(parsed.metadata)) {
          if (typeof v === 'string') metadata[k] = v;
        }
      }
    } else if (parsed.format === 'eigos-ontology-package-v1') {
      definitionRaw = parsed;
    } else {
      throw new BundleCryptoError('INVALID_SOLUTION', `Unsupported commercial solution format: ${String(parsed.format)}`);
    }

    const definition = ontologyPackageSchema.parse(definitionRaw);
    const ontology = new Ontology(definition.document);
    if (
      definition.ontology !== ontology.document.id
      || definition.version !== ontology.document.version
      || definition.digest !== ontology.digest
    ) {
      throw new BundleCryptoError('INVALID_SOLUTION', 'Unsealed Ontology package identity/digest mismatch');
    }

    const wasmComponents = new Map<string, UnsealedWasmComponent>();
    for (const item of rawComponents) {
      if (!isPlainObject(item)) {
        throw new BundleCryptoError('INVALID_SOLUTION', 'Invalid wasmComponents entry');
      }
      const name = assertNonEmptyString(item.name, 'wasmComponents[].name', 128);
      if (wasmComponents.has(name)) {
        throw new BundleCryptoError('INVALID_SOLUTION', `Duplicate WASM component name: ${name}`);
      }
      if (typeof item.bytesBase64 !== 'string' || !item.bytesBase64 || !BASE64_REGEX.test(item.bytesBase64)) {
        throw new BundleCryptoError('INVALID_SOLUTION', `Invalid bytesBase64 for WASM component "${name}"`);
      }
      if (typeof item.sha256 !== 'string' || !SHA256_HEX_REGEX.test(item.sha256)) {
        throw new BundleCryptoError('INVALID_SOLUTION', `Invalid sha256 for WASM component "${name}"`);
      }
      const bytes = Buffer.from(item.bytesBase64, 'base64');
      assertValidWasmBytes(bytes, `WASM component "${name}"`);
      const actualSha = sha256Hex(bytes);
      if (!safeHexEqual(actualSha, item.sha256)) {
        throw new BundleCryptoError(
          'WASM_DIGEST_MISMATCH',
          `WASM component "${name}" digest mismatch: expected ${item.sha256}, got ${actualSha}`,
        );
      }
      wasmComponents.set(name, { name, bytes, sha256: actualSha });
    }

    return {
      kind: 'solution',
      ontology,
      definition,
      definitionDigest: ontology.digest,
      wasmComponents,
      metadata,
      envelope,
      publisherKeyId,
      recipientId,
    };
  }

  return {
    kind: 'raw',
    bytes: plaintext,
    sha256: envelope.plaintextSha256,
    envelope,
    publisherKeyId,
    recipientId,
  };
}
