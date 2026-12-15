import { createHash } from 'node:crypto';

/**
 * RFC 8785 (JCS) canonical JSON for cross-repository digests (contract `mdn-jcs-v1`).
 *
 * Object keys are sorted by UTF-16 code units and written in that order. Building a new object with
 * sorted keys is not enough, because JavaScript enumerates integer-like keys such as "9" and "10"
 * numerically first. Numbers and strings are written exactly as `JSON.stringify` writes them. The
 * vectors in `contracts/canonical-json/mdn-jcs-v1.json` are shared byte-for-byte with MDN-Agents and
 * MDN-Apollo, which compute the same digests in Rust and JavaScript.
 *
 * Internal identities (`identity.ts` `canonical()`) intentionally keep their own frozen algorithm.
 */
export function jcsCanonicalJson(value: unknown): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return '[' + value.map(jcsCanonicalJson).join(',') + ']';
  const record = value as Record<string, unknown>;
  const keys = Object.keys(record).filter(key => record[key] !== undefined).sort();
  return '{' + keys.map(key => JSON.stringify(key) + ':' + jcsCanonicalJson(record[key])).join(',') + '}';
}

/** Lowercase 64-hex SHA-256 over RFC 8785 (JCS) canonical JSON (`mdn-jcs-v1`). */
export function jcsDigest(value: unknown): string {
  return createHash('sha256').update(jcsCanonicalJson(value), 'utf8').digest('hex');
}
