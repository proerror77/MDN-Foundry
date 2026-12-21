/**
 * Layer 2A — Offline Ed25519 Commercial License Gate (`mdn-license-v1`).
 *
 * Pure `node:crypto` implementation with zero third-party cryptographic dependencies.
 * Wire-compatible with MDN Apollo (`mdn-license-v1` canonical JSON, Ed25519 signatures,
 * multi-key public keyrings & revocation, host/cluster binding, grace periods,
 * read-only degradation, and feature/quota entitlements).
 *
 * Opt-in via `FOUNDRY_LICENSE_REQUIRED=1` or `FOUNDRY_LICENSE_FILE` / `FOUNDRY_LICENSE_JSON`
 * (or `HostAppOptions.licenseGate`). Completely transparent when unconfigured.
 */
import { execFileSync } from 'node:child_process';
import {
  createHash,
  createPrivateKey,
  createPublicKey,
  generateKeyPairSync,
  randomUUID,
  sign as cryptoSign,
  timingSafeEqual,
  verify as cryptoVerify,
} from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { hostname as osHostname, networkInterfaces } from 'node:os';
import type express from 'express';
import { foundryEnv } from '../../packages/core/env-compat.js';
import { jcsCanonicalJson } from '../../packages/core/canonical-json.js';

export const LICENSE_FORMAT = 'mdn-license-v1' as const;
export const HOST_FINGERPRINT_FORMAT = 'mdn-host-fingerprint-v1' as const;
export const VALID_EDITIONS = Object.freeze(['commercial', 'enterprise', 'trial'] as const);
export const VALID_BINDING_MODES = Object.freeze(['strict', 'advisory', 'unbound'] as const);

export type LicenseEdition = (typeof VALID_EDITIONS)[number];
export type LicenseBindingMode = (typeof VALID_BINDING_MODES)[number];
export type EntitlementValue = boolean | number | string | string[];
export type LicenseEntitlements = Record<string, EntitlementValue>;

export interface LicenseBinding {
  mode: LicenseBindingMode;
  machineFingerprint?: string;
  clusterUid?: string;
}

export interface LicensePayload {
  format: typeof LICENSE_FORMAT;
  licenseId: string;
  customer: string;
  tenantId: string;
  product: string;
  edition: LicenseEdition;
  issuedAt: string;
  notBefore: string;
  expiresAt: string;
  gracePeriodHours: number;
  entitlements: LicenseEntitlements;
  binding: LicenseBinding;
  keyId: string;
}

export interface SignedLicense extends LicensePayload {
  signature: string;
}

export interface LicenseIssueSpec {
  licenseId?: string;
  customer: string;
  tenantId: string;
  product?: string;
  edition?: LicenseEdition;
  issuedAt?: string;
  notBefore?: string;
  expiresAt: string;
  gracePeriodHours?: number;
  entitlements?: LicenseEntitlements;
  binding?: LicenseBinding;
  keyId?: string;
}

export interface LicenseKeyPair {
  keyId: string;
  algorithm: 'ed25519';
  publicKeyPem: string;
  privateKeyPem: string;
  publicKeyFingerprint: string;
}

export interface StructuredLicenseKeyring {
  keys: Record<string, string>;
  revokedKeyIds?: string[];
}

export type LicensePublicKeyInput = string | Record<string, string> | StructuredLicenseKeyring;

export interface HostFingerprintSignals {
  format: typeof HOST_FINGERPRINT_FORMAT;
  machineId: string | null;
  hostname: string;
  platform: string;
  arch: string;
  macAddresses: string[];
}

export interface HostFingerprintOverrides {
  machineId?: string | null;
  hostname?: string;
  platform?: string;
  arch?: string;
  macAddresses?: string[];
}

export type LicenseVerificationStatus =
  | 'valid'
  | 'grace_period'
  | 'expired'
  | 'not_yet_valid'
  | 'binding_mismatch'
  | 'invalid_signature'
  | 'clock_rollback'
  | 'quota_exceeded'
  | 'malformed'
  | 'missing';

export type RecommendedAccess = 'full' | 'grace_warning' | 'read_only' | 'deny';

export interface LicenseVerificationResult {
  valid: boolean;
  status: LicenseVerificationStatus;
  readOnly: boolean;
  inGracePeriod: boolean;
  recommendedAccess: RecommendedAccess;
  keyId?: string;
  license?: LicensePayload;
  bindingMatched?: boolean;
  reason: string | null;
  notBefore?: string;
  expiredAt?: string;
  graceEndsAt?: string;
  graceEndedAt?: string;
  remainingSeconds?: number;
  graceRemainingSeconds?: number;
  warnings: string[];
}

export interface VerifyLicenseOptions {
  now?: Date | number | string;
  clockSkewSeconds?: number;
  machineFingerprint?: string;
  clusterUid?: string;
  expectedProduct?: string;
  expectedCustomer?: string;
  expectedTenantId?: string;
  expectedEdition?: string;
}

export interface EntitlementEvaluation {
  allowed: boolean;
  feature: string;
  status?: LicenseVerificationStatus;
  readOnly?: boolean;
  value?: boolean | string;
  values?: string[];
  limit?: number;
  usage?: number | string;
  remaining?: number;
  reason: string | null;
}

export interface LicenseGateOptions {
  /** When true, fail startup on invalid/missing/mismatched licenses (expired still enters read-only mode). */
  required?: boolean;
  /** Raw license JSON string, parsed SignedLicense object, or path to license file. */
  license?: string | SignedLicense | null;
  /** Path to license JSON file (checked if `license` is not provided). */
  licenseFile?: string;
  /** Ed25519 public key PEM string or multi-key keyring object. */
  publicKey?: LicensePublicKeyInput | null;
  /** Optional cluster UID used for cluster binding verification. */
  clusterUid?: string;
  /** Optional explicit machine fingerprint override (defaults to deterministic host fingerprint). */
  machineFingerprint?: string;
  expectedProduct?: string;
  expectedCustomer?: string;
  expectedTenantId?: string;
  expectedEdition?: string;
  clockSkewSeconds?: number;
  /** When true (default), gated modules require explicit `true` in `entitlements`; otherwise only explicit `false` denies. */
  strictEntitlements?: boolean;
  /** Optional short TTL in ms for verified license cache (default 5000ms for system clock, 0 for injected `now`). */
  cacheTtlMs?: number;
  /** Tolerance in ms before backward wall-clock jump triggers `clock_rollback` (default max(clockSkewSeconds*1000, 60000)). */
  clockRollbackToleranceMs?: number;
  /** Optional monotonic clock supplier (ms) for deterministic clock-rollback testing. */
  monotonicNowMs?: () => number;
  /** Current cluster node count for `maxNodes` quota enforcement (default from FOUNDRY_CLUSTER_NODES / 1). */
  currentNodes?: number;
  /** Optional static ontology count for `maxOntologies` quota enforcement at startup. */
  currentOntologies?: number;
  /** Optional dynamic quota provider for runtime `maxOntologies` / `maxNodes` enforcement. */
  quotaProvider?: () => LicenseQuotaUsage | Promise<LicenseQuotaUsage>;
  /** Optional clock supplier for deterministic time testing. */
  now?: () => Date | number | string;
}

export interface LicenseQuotaUsage {
  ontologies?: number;
  nodes?: number;
}

export type LicenseQuotaCheckResult =
  | { allowed: true }
  | {
      allowed: false;
      feature: 'maxOntologies' | 'maxNodes';
      limit: number;
      usage: number;
      reason: string;
    };

export interface LicenseGateStatusSnapshot {
  configured: boolean;
  enforced: boolean;
  status: LicenseVerificationStatus;
  valid: boolean;
  readOnly: boolean;
  inGracePeriod: boolean;
  recommendedAccess: RecommendedAccess;
  licenseId: string | null;
  customer: string | null;
  tenantId: string | null;
  product: string | null;
  edition: LicenseEdition | null;
  keyId: string | null;
  issuedAt: string | null;
  notBefore: string | null;
  expiresAt: string | null;
  gracePeriodHours: number | null;
  remainingSeconds: number | null;
  graceRemainingSeconds: number | null;
  bindingMode: LicenseBindingMode | null;
  bindingMatched: boolean | null;
  entitlements: LicenseEntitlements;
  warnings: string[];
  reason: string | null;
  hostFingerprint: string;
}

export class LicenseGateError extends Error {
  readonly code: string;
  readonly status: LicenseVerificationStatus;

  constructor(status: LicenseVerificationStatus, code: string, message: string) {
    super(message);
    this.name = 'LicenseGateError';
    this.status = status;
    this.code = code;
  }
}

const EDITION_SET = new Set<string>(VALID_EDITIONS);
const BINDING_MODE_SET = new Set<string>(VALID_BINDING_MODES);
const FORBIDDEN_KEYS = new Set(['__proto__', 'constructor', 'prototype']);
const BASE64_REGEX = /^[A-Za-z0-9+/]+={0,2}$/;

/**
 * `mdn-jcs-v1` (RFC 8785) canonical JSON of license payloads; MDN Apollo signs the same bytes.
 */
export function canonicalJson(value: unknown): string {
  return jcsCanonicalJson(value);
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function assertNonEmptyString(value: unknown, field: string, maxLength = 256): string {
  if (typeof value !== 'string') {
    throw new Error(`Invalid license ${field}: expected string`);
  }
  const trimmed = value.trim();
  if (!trimmed || trimmed.length > maxLength) {
    throw new Error(`Invalid license ${field}: expected non-empty string (<= ${maxLength} chars)`);
  }
  if (trimmed !== value) {
    throw new Error(`Invalid license ${field}: leading or trailing whitespace is not allowed`);
  }
  return value;
}

function parseIsoTimestamp(value: unknown, field: string): number {
  if (typeof value !== 'string' || !value.trim()) {
    throw new Error(`Invalid license ${field}: expected ISO-8601 timestamp string`);
  }
  const ms = Date.parse(value);
  if (Number.isNaN(ms)) {
    throw new Error(`Invalid license ${field}: unparseable ISO-8601 timestamp`);
  }
  return ms;
}

function validateEntitlements(entitlements: unknown): LicenseEntitlements {
  if (!isPlainObject(entitlements)) {
    throw new Error('Invalid license entitlements: expected plain JSON object');
  }
  const clean: LicenseEntitlements = {};
  for (const key of Object.keys(entitlements)) {
    if (FORBIDDEN_KEYS.has(key) || !key.trim() || key.length > 128) {
      throw new Error(`Invalid entitlement key: ${key}`);
    }
    const val = entitlements[key];
    if (typeof val === 'boolean') {
      clean[key] = val;
    } else if (typeof val === 'number') {
      if (!Number.isFinite(val) || val < 0) {
        throw new Error(`Invalid numeric entitlement "${key}": expected finite number >= 0`);
      }
      clean[key] = val;
    } else if (typeof val === 'string') {
      if (val.length > 256) {
        throw new Error(`Invalid string entitlement "${key}": exceeds 256 chars`);
      }
      clean[key] = val;
    } else if (Array.isArray(val) && val.every((item): item is string => typeof item === 'string' && item.length <= 256)) {
      clean[key] = [...val];
    } else {
      throw new Error(`Invalid entitlement value for "${key}": expected boolean, non-negative number, string, or string[]`);
    }
  }
  return clean;
}

function validateBinding(binding: unknown): LicenseBinding {
  if (!isPlainObject(binding)) {
    throw new Error('Invalid license binding: expected plain JSON object');
  }
  if (typeof binding.mode !== 'string' || !BINDING_MODE_SET.has(binding.mode)) {
    throw new Error(`Invalid license binding.mode: expected one of ${VALID_BINDING_MODES.join(', ')}`);
  }
  const clean: LicenseBinding = { mode: binding.mode as LicenseBindingMode };
  if (binding.machineFingerprint !== undefined && binding.machineFingerprint !== null) {
    clean.machineFingerprint = assertNonEmptyString(binding.machineFingerprint, 'binding.machineFingerprint', 256);
  }
  if (binding.clusterUid !== undefined && binding.clusterUid !== null) {
    clean.clusterUid = assertNonEmptyString(binding.clusterUid, 'binding.clusterUid', 256);
  }
  if (clean.mode === 'strict' && !clean.machineFingerprint && !clean.clusterUid) {
    throw new Error('Invalid license binding: strict mode requires machineFingerprint and/or clusterUid');
  }
  return clean;
}

function safeStringEqual(a: unknown, b: unknown): boolean {
  if (typeof a !== 'string' || typeof b !== 'string') return false;
  const hashA = createHash('sha256').update(a, 'utf8').digest();
  const hashB = createHash('sha256').update(b, 'utf8').digest();
  return timingSafeEqual(hashA, hashB) && a.length === b.length;
}

function decodeEd25519Signature(sig: unknown): Buffer | null {
  if (typeof sig !== 'string' || !sig || sig.length > 256 || !BASE64_REGEX.test(sig)) {
    return null;
  }
  const bytes = Buffer.from(sig, 'base64');
  if (bytes.length !== 64) return null;
  return bytes;
}

/**
 * Generates an Ed25519 key pair suitable for issuing and verifying `mdn-license-v1` licenses.
 */
export function generateLicenseKeyPair(
  keyId = `license-${new Date().toISOString().slice(0, 10)}`,
): LicenseKeyPair {
  const { publicKey, privateKey } = generateKeyPairSync('ed25519');
  const publicKeyPem = publicKey.export({ type: 'spki', format: 'pem' }).toString();
  const privateKeyPem = privateKey.export({ type: 'pkcs8', format: 'pem' }).toString();
  const publicKeyFingerprint = createHash('sha256')
    .update(publicKey.export({ type: 'spki', format: 'der' }))
    .digest('hex');
  return {
    keyId,
    algorithm: 'ed25519',
    publicKeyPem,
    privateKeyPem,
    publicKeyFingerprint,
  };
}

/**
 * Returns the canonical signed payload of a license (everything except `signature`).
 */
export function licensePayload<T extends Record<string, unknown>>(license: T): Omit<T, 'signature'> {
  const { signature: _sig, ...payload } = license;
  return payload;
}

/**
 * Validates the `mdn-license-v1` schema (with or without `signature`).
 */
export function validateLicenseSchema(
  raw: unknown,
  { requireSignature = false }: { requireSignature?: boolean } = {},
): LicensePayload & { signature?: string } {
  if (!isPlainObject(raw)) {
    throw new Error('License must be a JSON object');
  }
  if (raw.format !== LICENSE_FORMAT) {
    throw new Error(`Unsupported license format: ${String(raw.format)}`);
  }
  const licenseId = assertNonEmptyString(raw.licenseId, 'licenseId', 128);
  const customer = assertNonEmptyString(raw.customer, 'customer', 256);
  const tenantId = assertNonEmptyString(raw.tenantId, 'tenantId', 128);
  const product = assertNonEmptyString(raw.product, 'product', 128);
  if (typeof raw.edition !== 'string' || !EDITION_SET.has(raw.edition)) {
    throw new Error(`Invalid license edition: expected one of ${VALID_EDITIONS.join(', ')}`);
  }
  parseIsoTimestamp(raw.issuedAt, 'issuedAt');
  const notBeforeMs = parseIsoTimestamp(raw.notBefore, 'notBefore');
  const expiresAtMs = parseIsoTimestamp(raw.expiresAt, 'expiresAt');
  if (expiresAtMs <= notBeforeMs) {
    throw new Error('Invalid license validity window: expiresAt must be strictly after notBefore');
  }
  const gracePeriodHours = raw.gracePeriodHours ?? 0;
  if (
    typeof gracePeriodHours !== 'number'
    || !Number.isFinite(gracePeriodHours)
    || gracePeriodHours < 0
    || gracePeriodHours > 8760
  ) {
    throw new Error('Invalid license gracePeriodHours: expected finite number between 0 and 8760');
  }
  const entitlements = validateEntitlements(raw.entitlements ?? {});
  const binding = validateBinding(raw.binding ?? { mode: 'unbound' });
  const keyId = assertNonEmptyString(raw.keyId, 'keyId', 128);

  if (requireSignature) {
    if (typeof raw.signature !== 'string' || !raw.signature.trim()) {
      throw new Error('Missing license signature');
    }
  } else if (raw.signature !== undefined && raw.signature !== null && typeof raw.signature !== 'string') {
    throw new Error('Invalid license signature: expected base64 string');
  }

  return {
    format: LICENSE_FORMAT,
    licenseId,
    customer,
    tenantId,
    product,
    edition: raw.edition as LicenseEdition,
    issuedAt: raw.issuedAt as string,
    notBefore: raw.notBefore as string,
    expiresAt: raw.expiresAt as string,
    gracePeriodHours,
    entitlements,
    binding,
    keyId,
    ...(typeof raw.signature === 'string' ? { signature: raw.signature } : {}),
  };
}

/**
 * Issues and signs an offline Ed25519 commercial license (`mdn-license-v1`).
 */
export function issueLicense(
  spec: LicenseIssueSpec,
  privateKeyPem: string,
  keyIdOrOptions: string | { keyId?: string } | null = null,
): SignedLicense {
  if (!isPlainObject(spec)) {
    throw new Error('issueLicense requires a license specification object');
  }
  if (typeof privateKeyPem !== 'string' || !privateKeyPem.trim()) {
    throw new Error('issueLicense requires an Ed25519 private key PEM');
  }
  const keyObj = createPrivateKey(privateKeyPem);
  if (keyObj.asymmetricKeyType !== 'ed25519') {
    throw new Error(`Unsupported signing key type "${keyObj.asymmetricKeyType}": expected ed25519`);
  }

  const overrideKeyId = typeof keyIdOrOptions === 'string'
    ? keyIdOrOptions
    : (keyIdOrOptions && typeof keyIdOrOptions === 'object' ? keyIdOrOptions.keyId : undefined);
  const nowIso = new Date().toISOString();
  const issuedAt = spec.issuedAt ?? nowIso;
  const notBefore = spec.notBefore ?? issuedAt;
  const keyId = overrideKeyId ?? spec.keyId ?? 'license-default';

  const unsigned = validateLicenseSchema({
    format: LICENSE_FORMAT,
    licenseId: spec.licenseId ?? randomUUID(),
    customer: spec.customer,
    tenantId: spec.tenantId,
    product: spec.product ?? 'mdn-platform',
    edition: spec.edition ?? 'commercial',
    issuedAt,
    notBefore,
    expiresAt: spec.expiresAt,
    gracePeriodHours: spec.gracePeriodHours ?? 0,
    entitlements: spec.entitlements ?? {},
    binding: spec.binding ?? { mode: 'unbound' },
    keyId,
  }, { requireSignature: false });

  const canonicalBytes = Buffer.from(canonicalJson(unsigned), 'utf8');
  const signature = cryptoSign(null, canonicalBytes, keyObj).toString('base64');

  return {
    ...unsigned,
    signature,
  };
}

function readSystemMachineId(): string | null {
  for (const candidate of ['/etc/machine-id', '/var/lib/dbus/machine-id']) {
    try {
      if (existsSync(candidate)) {
        const val = readFileSync(candidate, 'utf8').trim();
        if (val) return val;
      }
    } catch {
      // Ignore unreadable system paths.
    }
  }
  if (process.platform === 'darwin') {
    try {
      const out = execFileSync('ioreg', ['-rd1', '-c', 'IOPlatformExpertDevice'], {
        encoding: 'utf8',
        timeout: 1500,
        stdio: ['ignore', 'pipe', 'ignore'],
      });
      const match = out.match(/"IOPlatformUUID"\s*=\s*"([^"]+)"/);
      if (match?.[1]) return match[1].trim();
    } catch {
      // Fall back cleanly if ioreg is unavailable.
    }
  }
  return null;
}

function readSystemMacAddresses(): string[] {
  const macs = new Set<string>();
  try {
    const ifaces = networkInterfaces();
    for (const entries of Object.values(ifaces)) {
      if (!Array.isArray(entries)) continue;
      for (const entry of entries) {
        if (!entry || entry.internal) continue;
        const mac = typeof entry.mac === 'string' ? entry.mac.trim().toLowerCase() : '';
        if (mac && mac !== '00:00:00:00:00:00') {
          macs.add(mac);
        }
      }
    }
  } catch {
    // Ignore restricted network interface enumeration.
  }
  return [...macs].sort();
}

/**
 * Collects the normalized host signals hashed by `computeHostFingerprint`.
 */
export function collectHostFingerprintSignals(
  overrides: HostFingerprintOverrides = {},
): HostFingerprintSignals {
  const machineId = Object.prototype.hasOwnProperty.call(overrides, 'machineId')
    ? (overrides.machineId ?? null)
    : readSystemMachineId();
  const host = Object.prototype.hasOwnProperty.call(overrides, 'hostname')
    ? String(overrides.hostname ?? '')
    : osHostname();
  const platform = Object.prototype.hasOwnProperty.call(overrides, 'platform')
    ? String(overrides.platform ?? '')
    : process.platform;
  const arch = Object.prototype.hasOwnProperty.call(overrides, 'arch')
    ? String(overrides.arch ?? '')
    : process.arch;
  const macAddresses = Object.prototype.hasOwnProperty.call(overrides, 'macAddresses')
    ? [...new Set((overrides.macAddresses ?? []).map(m => String(m).trim().toLowerCase()).filter(Boolean))].sort()
    : readSystemMacAddresses();

  return {
    format: HOST_FINGERPRINT_FORMAT,
    machineId,
    hostname: host,
    platform,
    arch,
    macAddresses,
  };
}

/**
 * Computes a deterministic SHA-256 hex host fingerprint for license binding.
 */
export function computeHostFingerprint(overrides: HostFingerprintOverrides = {}): string {
  const signals = collectHostFingerprintSignals(overrides);
  return createHash('sha256').update(canonicalJson(signals), 'utf8').digest('hex');
}

function resolvePublicKeyFromKeyring(
  publicKeyOrKeyring: unknown,
  keyId: string,
): { keyPem: string | null; reason: string | null } {
  if (typeof publicKeyOrKeyring === 'string') {
    return { keyPem: publicKeyOrKeyring, reason: null };
  }
  if (!isPlainObject(publicKeyOrKeyring)) {
    return { keyPem: null, reason: 'invalid_keyring' };
  }
  const hasStructuredKeys = isPlainObject(publicKeyOrKeyring.keys);
  if (hasStructuredKeys && Array.isArray(publicKeyOrKeyring.revokedKeyIds)) {
    if (publicKeyOrKeyring.revokedKeyIds.includes(keyId)) {
      return { keyPem: null, reason: `revoked_key_id:${keyId}` };
    }
  }
  const keyMap = (hasStructuredKeys ? publicKeyOrKeyring.keys : publicKeyOrKeyring) as Record<string, unknown>;
  if (!Object.prototype.hasOwnProperty.call(keyMap, keyId) || typeof keyMap[keyId] !== 'string') {
    return { keyPem: null, reason: `unknown_key_id:${keyId}` };
  }
  return { keyPem: keyMap[keyId] as string, reason: null };
}

function resolveNowMs(now: Date | number | string | undefined): number {
  if (now === undefined || now === null) return Date.now();
  if (now instanceof Date) {
    const ms = now.getTime();
    if (Number.isNaN(ms)) throw new Error('Invalid options.now Date');
    return ms;
  }
  if (typeof now === 'number' && Number.isFinite(now)) return now;
  if (typeof now === 'string') {
    const ms = Date.parse(now);
    if (!Number.isNaN(ms)) return ms;
  }
  throw new Error('Invalid options.now value');
}

/**
 * Offline fail-closed verification of an `mdn-license-v1` commercial license.
 */
export function verifyLicense(
  licenseInput: unknown,
  publicKeyOrKeyring: unknown,
  options: VerifyLicenseOptions = {},
): LicenseVerificationResult {
  const warnings: string[] = [];
  let parsed: unknown;
  if (typeof licenseInput === 'string') {
    try {
      parsed = JSON.parse(licenseInput);
    } catch (error) {
      return {
        valid: false,
        status: 'malformed',
        readOnly: false,
        inGracePeriod: false,
        recommendedAccess: 'deny',
        reason: `malformed_json: ${(error as Error).message}`,
        warnings,
      };
    }
  } else {
    parsed = licenseInput;
  }

  if (!isPlainObject(parsed)) {
    return {
      valid: false,
      status: 'malformed',
      readOnly: false,
      inGracePeriod: false,
      recommendedAccess: 'deny',
      reason: 'License must be a JSON object',
      warnings,
    };
  }

  let validated: LicensePayload & { signature?: string };
  try {
    validated = validateLicenseSchema(parsed, { requireSignature: false });
  } catch (error) {
    return {
      valid: false,
      status: 'malformed',
      readOnly: false,
      inGracePeriod: false,
      recommendedAccess: 'deny',
      reason: (error as Error).message,
      warnings,
    };
  }

  // Always verify cryptographic signature BEFORE checking time or bindings (fail-closed).
  if (typeof validated.signature !== 'string' || !validated.signature.trim()) {
    return {
      valid: false,
      status: 'invalid_signature',
      readOnly: false,
      inGracePeriod: false,
      recommendedAccess: 'deny',
      keyId: validated.keyId,
      reason: 'missing_signature',
      warnings,
    };
  }

  const sigBytes = decodeEd25519Signature(validated.signature);
  if (!sigBytes) {
    return {
      valid: false,
      status: 'invalid_signature',
      readOnly: false,
      inGracePeriod: false,
      recommendedAccess: 'deny',
      keyId: validated.keyId,
      reason: 'malformed_signature',
      warnings,
    };
  }

  const resolvedKey = resolvePublicKeyFromKeyring(publicKeyOrKeyring, validated.keyId);
  if (!resolvedKey.keyPem) {
    return {
      valid: false,
      status: 'invalid_signature',
      readOnly: false,
      inGracePeriod: false,
      recommendedAccess: 'deny',
      keyId: validated.keyId,
      reason: resolvedKey.reason,
      warnings,
    };
  }

  let pubKeyObj;
  try {
    pubKeyObj = createPublicKey(resolvedKey.keyPem);
    if (pubKeyObj.asymmetricKeyType !== 'ed25519') {
      return {
        valid: false,
        status: 'invalid_signature',
        readOnly: false,
        inGracePeriod: false,
        recommendedAccess: 'deny',
        keyId: validated.keyId,
        reason: `unsupported_key_type:${pubKeyObj.asymmetricKeyType}`,
        warnings,
      };
    }
  } catch (error) {
    return {
      valid: false,
      status: 'invalid_signature',
      readOnly: false,
      inGracePeriod: false,
      recommendedAccess: 'deny',
      keyId: validated.keyId,
      reason: `invalid_public_key: ${(error as Error).message}`,
      warnings,
    };
  }

  // Verify over raw payload (excluding signature) so injected unknown fields fail verification.
  const rawPayload = licensePayload(parsed);
  const canonicalBytes = Buffer.from(canonicalJson(rawPayload), 'utf8');
  let sigOk = false;
  try {
    sigOk = cryptoVerify(null, canonicalBytes, pubKeyObj, sigBytes);
  } catch {
    sigOk = false;
  }
  if (!sigOk) {
    return {
      valid: false,
      status: 'invalid_signature',
      readOnly: false,
      inGracePeriod: false,
      recommendedAccess: 'deny',
      keyId: validated.keyId,
      reason: 'invalid_signature',
      warnings,
    };
  }

  const { signature: _ignoredSig, ...payload }: LicensePayload & { signature?: string } = validated;

  // Check optional caller expectations (product / customer / tenantId / edition).
  if (options.expectedProduct !== undefined && !safeStringEqual(validated.product, String(options.expectedProduct))) {
    return {
      valid: false,
      status: 'binding_mismatch',
      readOnly: false,
      inGracePeriod: false,
      recommendedAccess: 'deny',
      keyId: validated.keyId,
      license: payload,
      bindingMatched: false,
      reason: `product_mismatch: expected ${options.expectedProduct}, got ${validated.product}`,
      warnings,
    };
  }
  if (options.expectedCustomer !== undefined && !safeStringEqual(validated.customer, String(options.expectedCustomer))) {
    return {
      valid: false,
      status: 'binding_mismatch',
      readOnly: false,
      inGracePeriod: false,
      recommendedAccess: 'deny',
      keyId: validated.keyId,
      license: payload,
      bindingMatched: false,
      reason: `customer_mismatch: expected ${options.expectedCustomer}, got ${validated.customer}`,
      warnings,
    };
  }
  if (options.expectedTenantId !== undefined && !safeStringEqual(validated.tenantId, String(options.expectedTenantId))) {
    return {
      valid: false,
      status: 'binding_mismatch',
      readOnly: false,
      inGracePeriod: false,
      recommendedAccess: 'deny',
      keyId: validated.keyId,
      license: payload,
      bindingMatched: false,
      reason: `tenant_mismatch: expected ${options.expectedTenantId}, got ${validated.tenantId}`,
      warnings,
    };
  }
  if (options.expectedEdition !== undefined && !safeStringEqual(validated.edition, String(options.expectedEdition))) {
    return {
      valid: false,
      status: 'binding_mismatch',
      readOnly: false,
      inGracePeriod: false,
      recommendedAccess: 'deny',
      keyId: validated.keyId,
      license: payload,
      bindingMatched: false,
      reason: `edition_mismatch: expected ${options.expectedEdition}, got ${validated.edition}`,
      warnings,
    };
  }

  // Evaluate host & cluster binding before expiry so stolen licenses cannot enter read-only degradation.
  let bindingMatched = true;
  if (validated.binding.mode !== 'unbound') {
    const bindingIssues: string[] = [];
    if (validated.binding.machineFingerprint) {
      const observedFp = Object.prototype.hasOwnProperty.call(options, 'machineFingerprint')
        ? options.machineFingerprint
        : computeHostFingerprint();
      if (typeof observedFp !== 'string' || !safeStringEqual(observedFp, validated.binding.machineFingerprint)) {
        bindingIssues.push('machine_fingerprint_mismatch');
      }
    }
    if (validated.binding.clusterUid) {
      const observedCluster = options.clusterUid;
      if (typeof observedCluster !== 'string' || !safeStringEqual(observedCluster, validated.binding.clusterUid)) {
        bindingIssues.push('cluster_uid_mismatch');
      }
    }
    if (bindingIssues.length > 0) {
      bindingMatched = false;
      if (validated.binding.mode === 'strict') {
        return {
          valid: false,
          status: 'binding_mismatch',
          readOnly: false,
          inGracePeriod: false,
          recommendedAccess: 'deny',
          keyId: validated.keyId,
          license: payload,
          bindingMatched: false,
          reason: bindingIssues[0] ?? 'binding_mismatch',
          warnings,
        };
      }
      for (const issue of bindingIssues) {
        warnings.push(`${issue}_advisory`);
      }
    }
  }

  // Evaluate time bounds with configurable clock skew tolerance (default 300s).
  const nowMs = resolveNowMs(options.now);
  const clockSkewSeconds = options.clockSkewSeconds ?? 300;
  if (typeof clockSkewSeconds !== 'number' || !Number.isFinite(clockSkewSeconds) || clockSkewSeconds < 0) {
    throw new Error('Invalid options.clockSkewSeconds: expected finite number >= 0');
  }
  const clockSkewMs = clockSkewSeconds * 1000;
  const notBeforeMs = Date.parse(validated.notBefore);
  const expiresAtMs = Date.parse(validated.expiresAt);
  const graceMs = validated.gracePeriodHours * 3600 * 1000;
  const graceEndMs = expiresAtMs + graceMs;

  if (nowMs < notBeforeMs - clockSkewMs) {
    return {
      valid: false,
      status: 'not_yet_valid',
      readOnly: false,
      inGracePeriod: false,
      recommendedAccess: 'deny',
      keyId: validated.keyId,
      license: payload,
      bindingMatched,
      reason: 'license_not_yet_valid',
      notBefore: validated.notBefore,
      warnings,
    };
  }

  if (nowMs > graceEndMs) {
    return {
      valid: false,
      status: 'expired',
      readOnly: true,
      inGracePeriod: false,
      recommendedAccess: 'read_only',
      keyId: validated.keyId,
      license: payload,
      bindingMatched,
      reason: 'license_expired',
      expiredAt: validated.expiresAt,
      graceEndedAt: new Date(graceEndMs).toISOString(),
      remainingSeconds: 0,
      graceRemainingSeconds: 0,
      warnings,
    };
  }

  if (nowMs > expiresAtMs) {
    warnings.push('license_in_grace_period');
    return {
      valid: true,
      status: 'grace_period',
      readOnly: false,
      inGracePeriod: true,
      recommendedAccess: 'grace_warning',
      keyId: validated.keyId,
      license: payload,
      bindingMatched,
      reason: 'license_in_grace_period',
      expiredAt: validated.expiresAt,
      graceEndsAt: new Date(graceEndMs).toISOString(),
      remainingSeconds: 0,
      graceRemainingSeconds: Math.max(0, Math.floor((graceEndMs - nowMs) / 1000)),
      warnings,
    };
  }

  return {
    valid: true,
    status: 'valid',
    readOnly: false,
    inGracePeriod: false,
    recommendedAccess: 'full',
    keyId: validated.keyId,
    license: payload,
    bindingMatched,
    reason: null,
    remainingSeconds: Math.max(0, Math.floor((expiresAtMs - nowMs) / 1000)),
    graceRemainingSeconds: Math.floor(graceMs / 1000),
    warnings,
  };
}

/**
 * Evaluates a feature flag or numeric quota entitlement against a verified license result or license object.
 * Fails closed whenever the verification result is not valid or the entitlement is absent/false/exceeded.
 */
export function evaluateEntitlement(
  licenseOrVerification: LicenseVerificationResult | LicensePayload | SignedLicense | unknown,
  feature: string,
  usage: number | string | null = null,
): EntitlementEvaluation {
  if (typeof feature !== 'string' || !feature.trim() || FORBIDDEN_KEYS.has(feature)) {
    return { allowed: false, feature: String(feature), reason: 'invalid_feature_name' };
  }
  if (!isPlainObject(licenseOrVerification)) {
    return { allowed: false, feature, reason: 'missing_license' };
  }

  let entitlements: unknown;
  let status: LicenseVerificationStatus = 'valid';
  let readOnly = false;
  if (
    Object.prototype.hasOwnProperty.call(licenseOrVerification, 'valid')
    && Object.prototype.hasOwnProperty.call(licenseOrVerification, 'status')
  ) {
    const verification = licenseOrVerification as unknown as LicenseVerificationResult;
    status = verification.status;
    readOnly = Boolean(verification.readOnly);
    if (!verification.valid) {
      return {
        allowed: false,
        feature,
        status,
        readOnly,
        reason: verification.reason ?? status,
      };
    }
    entitlements = verification.license?.entitlements ?? {};
  } else {
    entitlements = (licenseOrVerification as unknown as LicensePayload).entitlements ?? {};
  }

  if (!isPlainObject(entitlements) || !Object.prototype.hasOwnProperty.call(entitlements, feature)) {
    return { allowed: false, feature, status, readOnly, reason: 'entitlement_not_granted', value: false };
  }

  const value = entitlements[feature];
  if (typeof value === 'boolean') {
    return {
      allowed: value,
      feature,
      status,
      readOnly,
      value,
      reason: value ? null : 'entitlement_disabled',
    };
  }
  if (typeof value === 'number') {
    if (usage === null || usage === undefined) {
      return {
        allowed: value > 0,
        feature,
        status,
        readOnly,
        limit: value,
        reason: value > 0 ? null : 'entitlement_limit_zero',
      };
    }
    if (typeof usage !== 'number' || !Number.isFinite(usage) || usage < 0) {
      return { allowed: false, feature, status, readOnly, limit: value, reason: 'invalid_usage_value' };
    }
    const allowed = usage <= value;
    return {
      allowed,
      feature,
      status,
      readOnly,
      limit: value,
      usage,
      remaining: Math.max(0, value - usage),
      reason: allowed ? null : 'entitlement_limit_exceeded',
    };
  }
  if (Array.isArray(value)) {
    if (usage === null || usage === undefined) {
      return {
        allowed: value.length > 0,
        feature,
        status,
        readOnly,
        values: [...value],
        reason: value.length > 0 ? null : 'entitlement_empty',
      };
    }
    const allowed = value.includes(String(usage));
    return {
      allowed,
      feature,
      status,
      readOnly,
      values: [...value],
      usage: String(usage),
      reason: allowed ? null : 'entitlement_value_not_allowed',
    };
  }
  if (typeof value === 'string') {
    if (usage === null || usage === undefined) {
      return {
        allowed: value.length > 0,
        feature,
        status,
        readOnly,
        value,
        reason: value.length > 0 ? null : 'entitlement_empty',
      };
    }
    const allowed = safeStringEqual(value, String(usage));
    return {
      allowed,
      feature,
      status,
      readOnly,
      value,
      usage: String(usage),
      reason: allowed ? null : 'entitlement_value_mismatch',
    };
  }
  return { allowed: false, feature, status, readOnly, reason: 'unsupported_entitlement_type' };
}

/**
 * Parses and summarizes an `mdn-license-v1` document without verifying its signature.
 */
export function inspectLicense(licenseInput: unknown): LicensePayload & { verified: false; hasSignature: boolean } {
  const parsed = typeof licenseInput === 'string' ? JSON.parse(licenseInput) : licenseInput;
  const validated = validateLicenseSchema(parsed, { requireSignature: false });
  const { signature: _ignoredSig, ...payload }: LicensePayload & { signature?: string } = validated;
  return {
    verified: false,
    ...payload,
    hasSignature: typeof validated.signature === 'string' && validated.signature.length > 0,
  };
}

const PIPELINE_BUILDER_OPERATIONS = new Set([
  'register_data_connection',
  'probe_data_connection',
  'capture_input_snapshot',
  'register_pipeline',
  'preview_pipeline',
  'run_pipeline',
  'configure_pipeline_sync_schedule',
  'set_pipeline_sync_schedule_enabled',
  'delete_pipeline_sync_schedule',
  'replay_quarantined_rows',
  'create_dataset',
  'list_datasets',
  'get_dataset',
  'create_dataset_branch',
  'list_dataset_branches',
  'merge_dataset_branch',
  'open_dataset_transaction',
  'commit_dataset_transaction',
  'abort_dataset_transaction',
  'list_dataset_transactions',
  'read_dataset_view',
  'preview_dataset_rows',
  'diff_dataset_schemas',
]);

const MACHINERY_OPERATIONS = new Set([
  'machinery_rule_bindings',
  'machinery_processes',
  'machinery_next_actions',
  'watch_machinery_process',
  'cancel_machinery_watch',
  'machinery_replan_changes',
  'machinery_analysis',
  'ingest_machinery_history',
  'save_machinery_cases',
  'machinery_propose_model',
  'refresh_machinery_proposal_evidence',
  'save_machinery_review',
  'machinery_reviews',
  'machinery_review',
  'run_machinery_review',
  'ocpm_mine',
]);

const MULTI_ORG_OPERATIONS = new Set([
  'create_organization',
  'set_organization_member',
  'remove_organization_member',
  'set_organization_status',
]);

const AI_FDE_OPERATIONS = new Set([
  'prepare_evolve_ontology_branch',
]);

const READ_ONLY_SQL_ROUTE = /^\/api\/v2\/ontologies\/[^/]+\/sql\/query$/;
const READ_ONLY_SUBSCRIBE_ROUTE = /^\/api\/v2\/ontologies\/[^/]+\/object-sets\/subscribe$/;
const SERVICE_ROUTE = /^\/ontology\/services\/([^/]+)$/;
const MCP_ROUTE = /^\/mcp(?:\/[^/]+)?$/;

export class InvalidLicensePathError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'InvalidLicensePathError';
  }
}

/**
 * Normalizes a request path before route/entitlement matching:
 * iteratively decodes percent-encoding (failing closed on malformed sequences),
 * normalizes slashes and dot-segments, strips trailing slashes, and lowercases.
 */
export function normalizeLicensePath(rawPath: string): string {
  let decoded = rawPath;
  for (let pass = 0; pass < 2; pass++) {
    let next: string;
    try {
      next = decodeURIComponent(decoded);
    } catch {
      throw new InvalidLicensePathError('Invalid percent-encoding in request path');
    }
    if (next === decoded) break;
    decoded = next;
  }
  const normalizedSlashes = decoded.replaceAll('\\', '/').replace(/\/{2,}/g, '/');
  const rawSegments = normalizedSlashes.split('/');
  const resolved: string[] = [];
  for (const seg of rawSegments) {
    if (!seg || seg === '.') continue;
    if (seg === '..') {
      if (resolved.length === 0) {
        throw new InvalidLicensePathError('Path traversal is not permitted');
      }
      resolved.pop();
      continue;
    }
    resolved.push(seg.toLowerCase());
  }
  return '/' + resolved.join('/');
}

export function requiredModuleForServiceOperation(operation: string): string | null {
  const op = operation.trim().toLowerCase();
  if (!op) return null;
  if (PIPELINE_BUILDER_OPERATIONS.has(op)) return 'pipelineBuilder';
  if (MACHINERY_OPERATIONS.has(op)) return 'machinery';
  if (MULTI_ORG_OPERATIONS.has(op)) return 'multiOrg';
  if (AI_FDE_OPERATIONS.has(op)) return 'aiFde';
  return null;
}

export function requiredModuleForMcpTool(toolName: string): string | null {
  const lower = toolName.trim().toLowerCase();
  if (!lower) return null;
  if (lower.startsWith('ontology_')) {
    return requiredModuleForServiceOperation(lower.slice('ontology_'.length));
  }
  if (lower.startsWith('aifde_') || lower.startsWith('evolve_')) {
    return 'aiFde';
  }
  return null;
}

export function extractMcpToolNamesFromBody(body: unknown): string[] {
  const names: string[] = [];
  const inspect = (entry: unknown) => {
    if (!entry || typeof entry !== 'object' || Array.isArray(entry)) return;
    const record = entry as Record<string, unknown>;
    if (record.method === 'tools/call' && record.params && typeof record.params === 'object' && !Array.isArray(record.params)) {
      const name = (record.params as Record<string, unknown>).name;
      if (typeof name === 'string' && name.trim()) {
        names.push(name.trim());
      }
    }
  };
  if (Array.isArray(body)) {
    for (const item of body) inspect(item);
  } else {
    inspect(body);
  }
  return names;
}

function requiredModuleForNormalizedPath(normalizedPath: string): string | null {
  if (normalizedPath === '/workbench/aifde' || normalizedPath.startsWith('/workbench/aifde/')) {
    return 'aiFde';
  }
  if (normalizedPath === '/ontology/pipeline-uploads' || normalizedPath === '/api/v2/datasets' || normalizedPath.startsWith('/api/v2/datasets/')) {
    return 'pipelineBuilder';
  }
  const serviceMatch = SERVICE_ROUTE.exec(normalizedPath);
  if (serviceMatch?.[1]) {
    return requiredModuleForServiceOperation(serviceMatch[1]);
  }
  return null;
}

function isReadAllowedWhenExpired(
  methodRaw: string,
  normalizedPath: string,
  resolveServiceWrite?: (operation: string) => boolean | undefined,
): boolean {
  const method = methodRaw.toUpperCase();
  if (method === 'GET' || method === 'HEAD' || method === 'OPTIONS') return true;
  if (method !== 'POST') return false;
  if (normalizedPath === '/ontology/query' || READ_ONLY_SQL_ROUTE.test(normalizedPath) || READ_ONLY_SUBSCRIBE_ROUTE.test(normalizedPath)) return true;
  const serviceMatch = SERVICE_ROUTE.exec(normalizedPath);
  if (serviceMatch?.[1] && resolveServiceWrite) {
    return resolveServiceWrite(serviceMatch[1]) === false;
  }
  return false;
}

function defaultMonotonicMs(): number {
  return Number(process.hrtime.bigint() / 1_000_000n);
}

function toWallClockMs(input: Date | number | string): number {
  if (input instanceof Date) return input.getTime();
  if (typeof input === 'number') return input;
  return Date.parse(input);
}

export class LicenseGate {
  readonly required: boolean;
  readonly strictEntitlements: boolean;
  readonly hostFingerprint: string;
  private readonly rawLicense: string | SignedLicense | null;
  private readonly loadError: string | null;
  private readonly publicKey: LicensePublicKeyInput | null;
  private readonly verifyOptions: Omit<VerifyLicenseOptions, 'now'>;
  private readonly nowFn: () => Date | number | string;
  private readonly monotonicNowMs: () => number;
  private readonly cacheTtlMs: number;
  private readonly clockRollbackToleranceMs: number;
  private readonly currentNodes: number | undefined;
  private readonly currentOntologies: number | undefined;
  private readonly quotaProvider?: () => LicenseQuotaUsage | Promise<LicenseQuotaUsage>;
  private anchorWallMs: number;
  private anchorMonotonicMs: number;
  private highWaterWallMs: number;
  private clockRollbackDetected = false;
  private cachedResult: LicenseVerificationResult | null = null;
  private cachedAtMonotonicMs = -Infinity;

  constructor(options: LicenseGateOptions) {
    this.required = Boolean(options.required);
    this.strictEntitlements = options.strictEntitlements ?? true;
    this.hostFingerprint = options.machineFingerprint ?? computeHostFingerprint();
    this.publicKey = options.publicKey ?? null;
    this.nowFn = options.now ?? (() => Date.now());
    this.monotonicNowMs = options.monotonicNowMs ?? defaultMonotonicMs;
    this.cacheTtlMs = options.cacheTtlMs !== undefined
      ? Math.max(0, Math.trunc(options.cacheTtlMs))
      : options.now
        ? 0
        : 5_000;
    const skewMs = Math.max(0, (options.clockSkewSeconds ?? 300) * 1000);
    this.clockRollbackToleranceMs = options.clockRollbackToleranceMs !== undefined
      ? Math.max(0, Math.trunc(options.clockRollbackToleranceMs))
      : Math.max(60_000, skewMs);
    this.currentNodes = options.currentNodes;
    this.currentOntologies = options.currentOntologies;
    this.quotaProvider = options.quotaProvider;
    this.anchorWallMs = toWallClockMs(this.nowFn());
    this.anchorMonotonicMs = this.monotonicNowMs();
    this.highWaterWallMs = this.anchorWallMs;
    this.verifyOptions = {
      machineFingerprint: this.hostFingerprint,
      ...(options.clusterUid !== undefined ? { clusterUid: options.clusterUid } : {}),
      ...(options.expectedProduct !== undefined ? { expectedProduct: options.expectedProduct } : {}),
      ...(options.expectedCustomer !== undefined ? { expectedCustomer: options.expectedCustomer } : {}),
      ...(options.expectedTenantId !== undefined ? { expectedTenantId: options.expectedTenantId } : {}),
      ...(options.expectedEdition !== undefined ? { expectedEdition: options.expectedEdition } : {}),
      ...(options.clockSkewSeconds !== undefined ? { clockSkewSeconds: options.clockSkewSeconds } : {}),
    };

    if (options.license !== undefined && options.license !== null) {
      this.rawLicense = options.license;
      this.loadError = null;
    } else if (options.licenseFile) {
      try {
        this.rawLicense = readFileSync(options.licenseFile, 'utf8');
        this.loadError = null;
      } catch (error) {
        this.rawLicense = null;
        this.loadError = `missing_license_file: ${(error as Error).message}`;
      }
    } else {
      this.rawLicense = null;
      this.loadError = 'missing_license';
    }
  }

  evaluate(nowOverride?: Date | number | string): LicenseVerificationResult {
    if (this.rawLicense === null) {
      return {
        valid: false,
        status: 'missing',
        readOnly: false,
        inGracePeriod: false,
        recommendedAccess: 'deny',
        reason: this.loadError ?? 'missing_license',
        warnings: [],
      };
    }
    if (this.publicKey === null) {
      return {
        valid: false,
        status: 'invalid_signature',
        readOnly: false,
        inGracePeriod: false,
        recommendedAccess: 'deny',
        reason: 'missing_license_public_key',
        warnings: [],
      };
    }

    if (nowOverride !== undefined) {
      return verifyLicense(this.rawLicense, this.publicKey, {
        ...this.verifyOptions,
        now: nowOverride,
      });
    }

    const monoNow = this.monotonicNowMs();
    const wallNow = toWallClockMs(this.nowFn());
    const elapsedMono = Math.max(0, monoNow - this.anchorMonotonicMs);
    const expectedMinWall = Math.max(this.highWaterWallMs, this.anchorWallMs + elapsedMono);

    if (
      this.clockRollbackDetected
      || !Number.isFinite(wallNow)
      || wallNow + this.clockRollbackToleranceMs < expectedMinWall
    ) {
      this.clockRollbackDetected = true;
      this.cachedResult = null;
      return {
        valid: false,
        status: 'clock_rollback',
        readOnly: false,
        inGracePeriod: false,
        recommendedAccess: 'deny',
        reason: 'clock_rollback_detected',
        warnings: ['clock_rollback_detected'],
      };
    }

    if (wallNow >= this.highWaterWallMs) {
      this.highWaterWallMs = wallNow;
      this.anchorWallMs = wallNow;
      this.anchorMonotonicMs = monoNow;
    }

    if (
      this.cachedResult !== null
      && this.cacheTtlMs > 0
      && monoNow - this.cachedAtMonotonicMs < this.cacheTtlMs
    ) {
      return this.cachedResult;
    }

    const effectiveNow = Math.max(wallNow, this.highWaterWallMs);
    const verified = verifyLicense(this.rawLicense, this.publicKey, {
      ...this.verifyOptions,
      now: effectiveNow,
    });
    if (this.cacheTtlMs > 0) {
      this.cachedResult = verified;
      this.cachedAtMonotonicMs = monoNow;
    }
    return verified;
  }

  evaluateQuotas(
    usage: LicenseQuotaUsage,
    result: LicenseVerificationResult = this.evaluate(),
  ): LicenseQuotaCheckResult {
    const entitlements = result.license?.entitlements;
    if (!result.valid || !entitlements) return { allowed: true };

    if (
      usage.ontologies !== undefined
      && Object.prototype.hasOwnProperty.call(entitlements, 'maxOntologies')
      && typeof entitlements.maxOntologies === 'number'
    ) {
      const check = evaluateEntitlement(result, 'maxOntologies', usage.ontologies);
      if (!check.allowed) {
        return {
          allowed: false,
          feature: 'maxOntologies',
          limit: entitlements.maxOntologies,
          usage: usage.ontologies,
          reason: check.reason ?? 'entitlement_limit_exceeded',
        };
      }
    }

    if (
      usage.nodes !== undefined
      && Object.prototype.hasOwnProperty.call(entitlements, 'maxNodes')
      && typeof entitlements.maxNodes === 'number'
    ) {
      const check = evaluateEntitlement(result, 'maxNodes', usage.nodes);
      if (!check.allowed) {
        return {
          allowed: false,
          feature: 'maxNodes',
          limit: entitlements.maxNodes,
          usage: usage.nodes,
          reason: check.reason ?? 'entitlement_limit_exceeded',
        };
      }
    }

    return { allowed: true };
  }

  /**
   * Fail-closed startup check. Refuses startup when `required === true` and the license is
   * missing, malformed, tampered (`invalid_signature`), bound to another host/cluster
   * (`binding_mismatch`), `not_yet_valid`, `clock_rollback`, or exceeds `maxOntologies`/`maxNodes`
   * quotas. Allows startup on `expired` so customer data remains accessible in read-only degradation mode.
   */
  assertStartupAllowed(
    nowOverride?: Date | number | string,
    usage?: LicenseQuotaUsage,
  ): LicenseVerificationResult {
    const result = this.evaluate(nowOverride);
    if (!this.required) return result;
    if (!result.valid && result.status !== 'expired') {
      throw new LicenseGateError(
        result.status,
        `license_${result.status}`,
        `Commercial license verification failed (${result.status}: ${result.reason ?? 'denied'})`,
      );
    }
    if (result.valid) {
      const mergedUsage: LicenseQuotaUsage = {
        ontologies: usage?.ontologies ?? this.currentOntologies,
        nodes: usage?.nodes ?? this.currentNodes,
      };
      const quota = this.evaluateQuotas(mergedUsage, result);
      if (!quota.allowed) {
        throw new LicenseGateError(
          'quota_exceeded',
          'license_quota_exceeded',
          `Commercial license quota exceeded for "${quota.feature}" (usage ${quota.usage} > limit ${quota.limit})`,
        );
      }
    }
    return result;
  }

  checkEntitlement(
    feature: string,
    usage: number | string | null = null,
    nowOverride?: Date | number | string,
  ): EntitlementEvaluation {
    return evaluateEntitlement(this.evaluate(nowOverride), feature, usage);
  }

  isModuleAllowed(feature: string, result: LicenseVerificationResult): { allowed: boolean; reason: string | null } {
    if (!result.valid) {
      return { allowed: false, reason: result.reason ?? result.status };
    }
    const entitlements = result.license?.entitlements ?? {};
    if (!Object.prototype.hasOwnProperty.call(entitlements, feature)) {
      return this.strictEntitlements
        ? { allowed: false, reason: 'entitlement_not_granted' }
        : { allowed: true, reason: null };
    }
    const evaluation = evaluateEntitlement(result, feature);
    return { allowed: evaluation.allowed, reason: evaluation.reason };
  }

  checkMcpToolAllowed(
    toolName: string,
    result: LicenseVerificationResult = this.evaluate(),
  ): { allowed: true } | { allowed: false; feature: string; reason: string } {
    const feature = requiredModuleForMcpTool(toolName);
    if (!feature) return { allowed: true };
    const check = this.isModuleAllowed(feature, result);
    if (check.allowed) return { allowed: true };
    return {
      allowed: false,
      feature,
      reason: check.reason ?? 'entitlement_disabled',
    };
  }

  statusSnapshot(nowOverride?: Date | number | string): LicenseGateStatusSnapshot {
    const result = this.evaluate(nowOverride);
    const lic = result.license;
    return {
      configured: true,
      enforced: this.required,
      status: result.status,
      valid: result.valid,
      readOnly: result.readOnly,
      inGracePeriod: result.inGracePeriod,
      recommendedAccess: result.recommendedAccess,
      licenseId: lic?.licenseId ?? null,
      customer: lic?.customer ?? null,
      tenantId: lic?.tenantId ?? null,
      product: lic?.product ?? null,
      edition: lic?.edition ?? null,
      keyId: result.keyId ?? lic?.keyId ?? null,
      issuedAt: lic?.issuedAt ?? null,
      notBefore: lic?.notBefore ?? null,
      expiresAt: lic?.expiresAt ?? null,
      gracePeriodHours: lic?.gracePeriodHours ?? null,
      remainingSeconds: result.remainingSeconds ?? null,
      graceRemainingSeconds: result.graceRemainingSeconds ?? null,
      bindingMode: lic?.binding.mode ?? null,
      bindingMatched: result.bindingMatched ?? null,
      entitlements: lic ? { ...lic.entitlements } : {},
      warnings: [...result.warnings],
      reason: result.reason,
      hostFingerprint: this.hostFingerprint,
    };
  }

  middleware(
    resolveServiceWrite?: (operation: string) => boolean | undefined,
    runtimeQuotaProvider?: () => LicenseQuotaUsage | Promise<LicenseQuotaUsage>,
  ): express.RequestHandler {
    return async (req, res, next) => {
      let normalizedPath: string;
      try {
        normalizedPath = normalizeLicensePath(req.path);
      } catch (error) {
        res.status(400).json({
          error: error instanceof Error ? error.message : 'Invalid request path',
          code: 'invalid_path',
        });
        return;
      }

      // Always allow authenticated status inspection so operators can diagnose license state.
      if (req.method.toUpperCase() === 'GET' && normalizedPath === '/license/status') {
        next();
        return;
      }

      const result = this.evaluate();

      // Fail-closed hard denial for missing / malformed / tampered / binding_mismatch / not_yet_valid / clock_rollback.
      if (!result.valid && result.status !== 'expired') {
        res.status(403).json({
          error: `Commercial license verification failed (${result.status})`,
          code: `license_${result.status}`,
          status: result.status,
          reason: result.reason,
        });
        return;
      }

      // Expired past grace period -> read-only degradation mode (never hold customer data hostage).
      if (result.status === 'expired' || result.readOnly) {
        res.setHeader('X-Foundry-License-Status', 'expired_read_only');
        if (!isReadAllowedWhenExpired(req.method, normalizedPath, resolveServiceWrite)) {
          res.status(403).json({
            error: 'Commercial license has expired; instance is operating in read-only mode',
            code: 'license_expired_read_only',
            status: 'expired',
            readOnly: true,
            expiredAt: result.expiredAt ?? result.license?.expiresAt ?? null,
          });
          return;
        }
        next();
        return;
      }

      if (result.inGracePeriod) {
        res.setHeader('X-Foundry-License-Status', 'grace_period');
      }

      // Enforce maxOntologies / maxNodes quotas.
      const provider = runtimeQuotaProvider ?? this.quotaProvider;
      let usage: LicenseQuotaUsage = {
        ontologies: this.currentOntologies,
        nodes: this.currentNodes,
      };
      if (provider) {
        try {
          const dynamicUsage = await provider();
          usage = {
            ontologies: dynamicUsage.ontologies ?? usage.ontologies,
            nodes: dynamicUsage.nodes ?? usage.nodes,
          };
        } catch {
          // Do not mask DB errors here; let normal request handlers surface storage availability errors.
        }
      }
      const quotaCheck = this.evaluateQuotas(usage, result);
      if (!quotaCheck.allowed) {
        res.status(403).json({
          error: `Commercial license quota exceeded for "${quotaCheck.feature}" (usage ${quotaCheck.usage} > limit ${quotaCheck.limit})`,
          code: 'license_quota_exceeded',
          feature: quotaCheck.feature,
          limit: quotaCheck.limit,
          usage: quotaCheck.usage,
          reason: quotaCheck.reason,
        });
        return;
      }

      // Enforce module entitlements on gated HTTP routes.
      const feature = requiredModuleForNormalizedPath(normalizedPath);
      if (feature) {
        const check = this.isModuleAllowed(feature, result);
        if (!check.allowed) {
          res.status(403).json({
            error: `Commercial license does not grant access to module "${feature}"`,
            code: 'license_entitlement_denied',
            feature,
            reason: check.reason ?? 'entitlement_disabled',
          });
          return;
        }
      }

      // Enforce module entitlements on MCP tool calls (`POST /mcp` and `POST /mcp/:profile`).
      if (req.method.toUpperCase() === 'POST' && MCP_ROUTE.test(normalizedPath)) {
        const toolNames = extractMcpToolNamesFromBody(req.body);
        for (const toolName of toolNames) {
          const toolCheck = this.checkMcpToolAllowed(toolName, result);
          if (!toolCheck.allowed) {
            res.status(403).json({
              error: `Commercial license does not grant access to module "${toolCheck.feature}" (MCP tool "${toolName}")`,
              code: 'license_entitlement_denied',
              feature: toolCheck.feature,
              tool: toolName,
              reason: toolCheck.reason,
            });
            return;
          }
        }
      }

      next();
    };
  }
}

export function createLicenseGate(options: LicenseGateOptions): LicenseGate {
  return new LicenseGate(options);
}

function loadTextOrFile(value: string): string {
  const trimmed = value.trim();
  if (!trimmed.startsWith('-----BEGIN') && !trimmed.startsWith('{') && existsSync(trimmed)) {
    return readFileSync(trimmed, 'utf8');
  }
  return value;
}

function parsePublicKeyEnv(
  env: Record<string, string | undefined>,
): LicensePublicKeyInput | null {
  const keyringRaw = foundryEnv('LICENSE_KEYRING', env);
  if (keyringRaw && keyringRaw.trim()) {
    try {
      const content = loadTextOrFile(keyringRaw);
      return JSON.parse(content) as LicensePublicKeyInput;
    } catch {
      return null;
    }
  }
  const pubKeyRaw = foundryEnv('LICENSE_PUBLIC_KEY', env);
  if (pubKeyRaw && pubKeyRaw.trim()) {
    try {
      return loadTextOrFile(pubKeyRaw);
    } catch {
      return null;
    }
  }
  return null;
}

/**
 * Builds an opt-in `LicenseGate` from `FOUNDRY_LICENSE_*` environment variables.
 * Returns `undefined` (completely transparent no-op) when licensing is not configured.
 */
export function createLicenseGateFromEnv(
  env: Record<string, string | undefined> = process.env,
): LicenseGate | undefined {
  const requiredRaw = foundryEnv('LICENSE_REQUIRED', env)?.trim().toLowerCase();
  const required = requiredRaw === '1' || requiredRaw === 'true' || requiredRaw === 'yes';
  const licenseFile = foundryEnv('LICENSE_FILE', env)?.trim();
  const licenseJson = foundryEnv('LICENSE_JSON', env)?.trim();

  if (!required && !licenseFile && !licenseJson) {
    return undefined;
  }

  const publicKey = parsePublicKeyEnv(env);
  const clusterUid = foundryEnv('CLUSTER_UID', env)?.trim() || undefined;
  const expectedProduct = foundryEnv('LICENSE_EXPECTED_PRODUCT', env)?.trim() || undefined;
  const expectedCustomer = foundryEnv('LICENSE_EXPECTED_CUSTOMER', env)?.trim() || undefined;
  const expectedTenantId = foundryEnv('LICENSE_EXPECTED_TENANT_ID', env)?.trim() || undefined;
  const expectedEdition = foundryEnv('LICENSE_EXPECTED_EDITION', env)?.trim() || undefined;
  const skewRaw = foundryEnv('LICENSE_CLOCK_SKEW_SECONDS', env)?.trim();
  const clockSkewSeconds = skewRaw !== undefined && skewRaw !== '' ? Number(skewRaw) : undefined;
  const strictRaw = foundryEnv('LICENSE_STRICT_ENTITLEMENTS', env)?.trim().toLowerCase();
  const strictEntitlements = strictRaw === undefined || strictRaw === ''
    ? true
    : !(strictRaw === '0' || strictRaw === 'false' || strictRaw === 'no');
  const nodesRaw = (foundryEnv('LICENSE_NODE_COUNT', env) ?? foundryEnv('CLUSTER_NODES', env))?.trim();
  const currentNodes = nodesRaw !== undefined && nodesRaw !== '' && Number.isInteger(Number(nodesRaw)) && Number(nodesRaw) > 0
    ? Number(nodesRaw)
    : undefined;

  return new LicenseGate({
    required,
    license: licenseJson ?? null,
    licenseFile: licenseFile || undefined,
    publicKey,
    clusterUid,
    expectedProduct,
    expectedCustomer,
    expectedTenantId,
    expectedEdition,
    clockSkewSeconds: clockSkewSeconds !== undefined && Number.isFinite(clockSkewSeconds) ? clockSkewSeconds : undefined,
    strictEntitlements,
    ...(currentNodes !== undefined ? { currentNodes } : {}),
  });
}
