// Internal edge API. Only the trusted host selects the registry, identity, grants and engine.
import { createHash } from 'node:crypto';
import { closeSync, constants, fstatSync, openSync, readSync } from 'node:fs';
import { isAbsolute, join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { z } from 'zod';
import type { Access } from './access.js';
import type { ComputeRegistry } from './compute-registry.js';
import type { PublishedOntology } from './metadata.js';

const digest = z.string().regex(/^[0-9a-f]{64}$/);
const identity = z.string().min(1).max(256).refine(x => !!x.trim()).regex(/^[^\x00-\x1f]+$/);
const task = z.string().regex(/^[a-zA-Z0-9_-]{1,128}$/);
const provenance = {
  task, baseDigest: digest, datasetDigest: digest, evaluationDigest: digest, authorizationId: identity,
};
const manifestSchema = z.strictObject({
  version: z.literal(1), orgId: identity, appId: identity, engineDigest: digest,
  baseDigest: digest, tokenizerDigest: digest, quantization: z.literal('f32'),
  adapters: z.array(z.strictObject({
    ...provenance, file: z.string().regex(/^[a-zA-Z0-9_-]{1,128}\.json$/), digest,
  })).min(1).max(256),
});
const grantSchema = z.strictObject({
  ...provenance, orgId: identity, appId: identity, adapterDigest: digest,
  tokenizerDigest: digest, engineDigest: digest, active: z.literal(true), expiresAt: z.iso.datetime().optional(),
});
const scalar = z.number().refine(x => Number.isFinite(Math.fround(x)));
const responseSchema = z.strictObject({
  id: identity, ok: z.literal(true), task, releaseDigest: digest,
  baseDigest: digest, adapterDigest: digest, label: identity, logits: z.array(scalar).min(1).max(1024).optional(),
});
const matrix = z.array(z.array(scalar).min(1)).min(1);
const names = z.array(identity.refine(x => Buffer.byteLength(x) <= 512)).min(1).refine(xs => new Set(xs).size === xs.length);
type Scope = { registryPath: string; orgId: string; appId: string };
type Release = Scope & { releaseDigest: string };
type Registration = Scope & {
  directory: string; engineDigest: string; authorizations: unknown[];
};
type Grant = z.infer<typeof grantSchema>;
type Receipt = z.infer<typeof responseSchema> & {
  datasetDigest: string; evaluationDigest: string; authorizationId: string;
  tokenizerDigest: string; engineDigest: string;
};

function read(directory: string, budget: { remaining: number }, file: string, expected?: string) {
  const fd = openSync(join(directory, file), constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const stat = fstatSync(fd);
    if (!stat.isFile() || stat.size > budget.remaining) throw new Error('Invalid classifier file');
    const bytes = Buffer.alloc(stat.size);
    let offset = 0;
    while (offset < bytes.length) {
      const count = readSync(fd, bytes, offset, bytes.length - offset, null);
      if (!count) throw new Error('Truncated bundle file');
      offset += count;
    }
    if (fstatSync(fd).size !== bytes.length) throw new Error('Changed bundle file');
    budget.remaining -= bytes.length;
    const hash = createHash('sha256').update(bytes).digest('hex');
    if (expected && hash !== expected) throw new Error('File digest mismatch: ' + file);
    return { hash, json: JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes)) as unknown };
  } finally { closeSync(fd); }
}

function validate(input: Registration) {
  const budget = { remaining: 32 * 1024 * 1024 };
  const { hash, json } = read(input.directory, budget, 'manifest.json');
  const manifest = manifestSchema.parse(json);
  if (manifest.orgId !== input.orgId || manifest.appId !== input.appId ||
      manifest.engineDigest !== input.engineDigest) throw new Error('Bundle scope or engine mismatch');
  const { tokens } = z.strictObject({ tokens: names }).parse(read(input.directory, budget, 'tokenizer.json', manifest.tokenizerDigest).json);
  const { weights } = z.strictObject({ weights: matrix }).parse(read(input.directory, budget, 'base.json', manifest.baseDigest).json);
  if (tokens.length > 4096 || weights.length > 1024 || weights.some(row => row.length !== tokens.length)) throw new Error('Feature count mismatch');

  const grants = input.authorizations.map(g => grantSchema.parse(g));
  if (new Set(grants.map(g => g.authorizationId)).size !== grants.length ||
      grants.length !== manifest.adapters.length) throw new Error('Expected one authorization per adapter');
  const tasks = new Set<string>();
  const files = new Set(['manifest.json', 'tokenizer.json', 'base.json']);
  const bindings = manifest.adapters.map(adapter => {
    if (tasks.has(adapter.task) || files.has(adapter.file.toLowerCase())) throw new Error('Duplicate adapter');
    tasks.add(adapter.task);
    files.add(adapter.file.toLowerCase());
    const grant = grants.find(g => g.authorizationId === adapter.authorizationId);
    if (!grant || grant.orgId !== input.orgId || grant.appId !== input.appId ||
        grant.baseDigest !== manifest.baseDigest || grant.baseDigest !== adapter.baseDigest ||
        grant.adapterDigest !== adapter.digest || grant.task !== adapter.task ||
        grant.datasetDigest !== adapter.datasetDigest || grant.evaluationDigest !== adapter.evaluationDigest) {
      throw new Error('Missing or mismatched authorization');
    }
    const local = z.strictObject({ baseDigest: digest, task, labels: names, a: matrix, b: matrix })
      .parse(read(input.directory, budget, adapter.file, adapter.digest).json);
    if (local.baseDigest !== manifest.baseDigest || local.task !== adapter.task ||
        local.labels.length !== weights.length || local.b.length !== weights.length ||
        local.a.length > 256 || local.a.some(row => row.length !== tokens.length) || local.b.some(row => row.length !== local.a.length)) {
      throw new Error('Adapter incompatible with base');
    }
    return { grant, labels: local.labels };
  });
  return { manifest, releaseDigest: hash, bindings };
}
type Bundle = ReturnType<typeof validate>;

// One immediate transaction serializes revocations, activation and receipt acceptance across processes.
function transaction<T>(scope: Scope, fn: (db: DatabaseSync, key: string) => T): T {
  const key = JSON.stringify([identity.parse(scope.orgId), identity.parse(scope.appId)]);
  if (!isAbsolute(scope.registryPath)) throw new Error('An absolute durable registry path is required');
  const db = new DatabaseSync(scope.registryPath);
  try {
    db.exec(`PRAGMA busy_timeout=5000;
      BEGIN IMMEDIATE;
      CREATE TABLE IF NOT EXISTS pi_release(scope TEXT, digest TEXT, bundle TEXT NOT NULL, PRIMARY KEY(scope,digest));
      CREATE TABLE IF NOT EXISTS pi_active(scope TEXT PRIMARY KEY, digest TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS pi_grant(scope TEXT, id TEXT, payload TEXT NOT NULL, PRIMARY KEY(scope,id));
      CREATE TABLE IF NOT EXISTS pi_revoked(scope TEXT, id TEXT, PRIMARY KEY(scope,id));
      CREATE TABLE IF NOT EXISTS pi_receipt(scope TEXT, id TEXT, payload TEXT NOT NULL, PRIMARY KEY(scope,id));`);
    const result = fn(db, key);
    db.exec('COMMIT');
    return result;
  } finally { db.close(); } // SQLite rolls back an uncommitted transaction on close.
}

function checkGrant(db: DatabaseSync, key: string, grant: Grant, manifest: Bundle['manifest']) {
  // Recheck persisted grants too. Older records without independent pins cannot authorize serving.
  if (grant.tokenizerDigest !== manifest.tokenizerDigest || grant.engineDigest !== manifest.engineDigest) {
    throw new Error('Missing or mismatched authorization for tokenizer or engine');
  }
  if ((grant.expiresAt && Date.parse(grant.expiresAt) <= Date.now()) ||
      db.prepare('SELECT 1 FROM pi_revoked WHERE scope=? AND id=?').get(key, grant.authorizationId)) {
    throw new Error('Authorization revoked or expired');
  }
}

export function registerBundle(input: Registration) {
  const bundle = validate(input);
  return transaction(input, (db, key) => {
    for (const { grant } of bundle.bindings) {
      checkGrant(db, key, grant, bundle.manifest);
      const payload = JSON.stringify(grant);
      db.prepare('INSERT OR IGNORE INTO pi_grant VALUES(?,?,?)').run(key, grant.authorizationId, payload);
      if (db.prepare('SELECT payload FROM pi_grant WHERE scope=? AND id=?').get(key, grant.authorizationId)?.payload !== payload) {
        throw new Error('Authorization ID is immutable');
      }
    }
    const { releaseDigest } = bundle;
    db.prepare('INSERT OR IGNORE INTO pi_release VALUES(?,?,?)').run(key, releaseDigest, JSON.stringify(bundle));
    return { releaseDigest };
  });
}

function current(db: DatabaseSync, key: string) {
  return db.prepare('SELECT digest FROM pi_active WHERE scope=?').get(key)?.digest as string | undefined;
}

function authorized(db: DatabaseSync, key: string, releaseDigest?: string): Bundle {
  const row = releaseDigest && db.prepare('SELECT bundle FROM pi_release WHERE scope=? AND digest=?').get(key, releaseDigest);
  if (!row) throw new Error('Unknown or inactive release');
  const bundle: Bundle = JSON.parse(row.bundle as string);
  for (const { grant } of bundle.bindings) checkGrant(db, key, grant, bundle.manifest);
  return bundle;
}

export function activateBundle(input: Release & { expectedActiveDigest: string | null }) {
  return transaction(input, (db, key) => {
    if ((current(db, key) ?? null) !== input.expectedActiveDigest) throw new Error('Stale activation');
    const { releaseDigest } = authorized(db, key, digest.parse(input.releaseDigest));
    db.prepare('INSERT OR REPLACE INTO pi_active VALUES(?,?)').run(key, releaseDigest);
    return { releaseDigest };
  });
}

export function revokeAuthorization(input: Scope & { authorizationId: string }) {
  transaction(input, (db, key) => {
    db.prepare('INSERT OR IGNORE INTO pi_revoked VALUES(?,?)').run(key, identity.parse(input.authorizationId));
  });
}

function route(db: DatabaseSync, key: string, name: string) {
  const bundle = authorized(db, key, current(db, key));
  const binding = bundle.bindings.find(b => b.grant.task === name);
  if (!binding) throw new Error('Unbound task');
  const { engineDigest, tokenizerDigest } = bundle.manifest;
  const { baseDigest, adapterDigest, task, authorizationId, datasetDigest, evaluationDigest } = binding.grant;
  return { labels: binding.labels, route: { releaseDigest: bundle.releaseDigest, engineDigest, tokenizerDigest,
    baseDigest, adapterDigest, task, authorizationId, datasetDigest, evaluationDigest } };
}

export function resolveAdapter(input: Scope & { task: string }) {
  return transaction(input, (db, key) => route(db, key, input.task).route);
}

export function recordInference(input: Scope & { response: unknown }) {
  const response = responseSchema.parse(input.response);
  return transaction(input, (db, key) => {
    const { route: expected, labels } = route(db, key, response.task);
    if (response.releaseDigest !== expected.releaseDigest || response.baseDigest !== expected.baseDigest ||
        response.adapterDigest !== expected.adapterDigest || !labels.includes(response.label)) {
      throw new Error('Served model or label mismatch');
    }
    if (response.logits) {
      const values = response.logits;
      const winner = values.reduce((best, value, i) => value > values[best]! ? i : best, 0);
      if (values.length !== labels.length || labels[winner] !== response.label) throw new Error('Logits mismatch');
    }
    const receipt: Receipt = { ...response, ...expected };
    const payload = JSON.stringify(receipt);
    db.prepare('INSERT OR IGNORE INTO pi_receipt VALUES(?,?,?)').run(key, response.id, payload);
    if (db.prepare('SELECT payload FROM pi_receipt WHERE scope=? AND id=?').get(key, response.id)?.payload !== payload) {
      throw new Error('Conflicting inference receipt');
    }
    return receipt;
  });
}

export function readInference(input: Scope & { id: string }): Receipt {
  return transaction(input, (db, key) => {
    const row = db.prepare('SELECT payload FROM pi_receipt WHERE scope=? AND id=?').get(key, identity.parse(input.id));
    if (!row) throw new Error('Unknown inference receipt');
    return JSON.parse(row.payload as string);
  });
}

// Project immutable provenance into Foundry's governed PostgreSQL catalog. This never activates a release.
export async function publishBundleArtifact(input: Release & {
  registry: ComputeRegistry; access: Access; model: PublishedOntology;
}) {
  if (input.access.principal.owner !== input.orgId || input.model.document.id !== input.appId) {
    throw new Error('Catalog identity mismatch');
  }
  const { manifest, releaseDigest } = transaction(input, (db, key) => authorized(db, key, digest.parse(input.releaseDigest)));
  return input.registry.registerModelArtifact(input.access, input.model, {
    artifactDigest: releaseDigest, modelName: 'private-inference', modelVersion: releaseDigest,
    artifactKind: 'weights_bundle', artifactUri: 'mdn-private://bundles/' + releaseDigest,
    metadata: manifest, evalSummary: { evaluations: manifest.adapters.map(a => a.evaluationDigest) },
  });
}
