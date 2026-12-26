import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtempSync, rmSync, symlinkSync, truncateSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test, type TestContext } from 'node:test';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { ComputeRegistry } from '../packages/runtime/compute-registry.js';
import {
  activateBundle, publishBundleArtifact, readInference, recordInference, registerBundle,
  resolveAdapter, revokeAuthorization,
} from '../packages/runtime/private-inference.js';
import { fixture, principal } from './platform-fixture.js';

const hash = (value: string) => createHash('sha256').update(value).digest('hex');

function setup(t: TestContext) {
  const directory = mkdtempSync(join(tmpdir(), 'private-node-'));
  t.after(() => rmSync(directory, { force: true, recursive: true }));
  const scope = { orgId: principal.owner, appId: 'PlatformFixture', registryPath: join(directory, 'registry.sqlite') };
  const write = (file: string, value: unknown) => {
    const json = JSON.stringify(value);
    writeFileSync(join(directory, file), json);
    return hash(json);
  };
  const baseDigest = write('base.json', { weights: [[1, 0], [0, 1]] });
  const tokenizerDigest = write('tokenizer.json', { tokens: ['one', 'two'] });
  const engineDigest = hash('engine');
  function version(n: number) {
    const adapters = ['triage', 'suggest'].map(task => {
      const file = task + '.json';
      const digest = write(file, { task, baseDigest, labels: ['low', 'high'], a: [[1, 1]], b: [[0], [n]] });
      return { task, baseDigest, digest, file, authorizationId: task + n,
        datasetDigest: hash('dataset' + task), evaluationDigest: hash('evaluation' + task + n) };
    });
    const manifest = { orgId: scope.orgId, appId: scope.appId, version: 1, quantization: 'f32',
      adapters, baseDigest, tokenizerDigest, engineDigest };
    const releaseDigest = write('manifest.json', manifest);
    const authorizations = adapters.map(({ digest, file: _, ...a }) => ({
      ...a, tokenizerDigest, engineDigest, active: true, orgId: scope.orgId, appId: scope.appId, adapterDigest: digest,
    }));
    return { manifest, releaseDigest, input: { ...scope, engineDigest, directory, authorizations } };
  }
  return { scope, version, write, directory };
}

test('bind exact releases, trace outputs, reject stale activation, mixed tasks and revoked grants', t => {
  const { scope, version, write } = setup(t);
  const one = version(1);
  const entry = { ...scope, ...registerBundle(one.input) };
  assert.equal(entry.releaseDigest, one.releaseDigest);
  assert.deepEqual(registerBundle(one.input), { releaseDigest: one.releaseDigest });
  const tokenizerDigest = write('tokenizer.json', { tokens: ['three', 'two'] });
  write('manifest.json', { ...one.manifest, tokenizerDigest });
  const rebound = one.input.authorizations.map(g => ({ ...g, tokenizerDigest }));
  assert.throws(() => registerBundle({ ...one.input, authorizations: rebound }), /immutable/);
  write('tokenizer.json', { tokens: ['one', 'two'] });
  const request = { ...scope, task: 'triage' };
  assert.throws(() => resolveAdapter(request), /inactive/);
  activateBundle({ ...entry, expectedActiveDigest: null });
  const route = resolveAdapter(request);
  const other = resolveAdapter({ ...scope, task: 'suggest' });
  assert.notEqual(route.adapterDigest, other.adapterDigest);
  assert.throws(() => resolveAdapter({ ...request, orgId: 'other' }), /inactive/);
  assert.throws(() => resolveAdapter({ ...request, appId: 'other' }), /inactive/);
  assert.throws(() => resolveAdapter({ ...scope, task: 'unapproved' }), /Unbound/);
  const response = { id: 'req', task: route.task, baseDigest: route.baseDigest, releaseDigest: route.releaseDigest,
    adapterDigest: route.adapterDigest, label: 'high', ok: true, logits: [0, 1] };
  const receipt = recordInference({ ...scope, response });
  assert.deepEqual(recordInference({ ...scope, response }), receipt);
  assert.equal(receipt.evaluationDigest, one.manifest.adapters[0]!.evaluationDigest);
  assert.equal(receipt.datasetDigest, one.manifest.adapters[0]!.datasetDigest);
  for (const mismatch of [{ baseDigest: hash('wrong') }, { task: other.task }, { label: 'unknown' },
    { adapterDigest: other.adapterDigest }, { logits: [1, 0] }, { logits: [0, Infinity] }, { ok: false }]) {
    assert.throws(() => recordInference({ ...scope, response: { ...response, ...mismatch } }));
  }
  assert.throws(() => recordInference({ ...scope, response: { ...response, logits: [0, 2] } }), /Conflicting/);
  const next = { ...scope, ...registerBundle(version(2).input) };
  assert.throws(() => activateBundle({ ...next, expectedActiveDigest: null }), /Stale/);
  activateBundle({ ...next, expectedActiveDigest: one.releaseDigest });
  assert.throws(() => recordInference({ ...scope, response }), /mismatch/);
  const grant = resolveAdapter(request);
  revokeAuthorization({ ...scope, authorizationId: grant.authorizationId });
  assert.throws(() => resolveAdapter(request), /revoked/);
  assert.throws(() => recordInference({ ...scope, response }), /revoked/);
  assert.throws(() => registerBundle(version(2).input), /revoked/);
  activateBundle({ ...entry, expectedActiveDigest: next.releaseDigest });
  assert.throws(() => activateBundle({ ...next, expectedActiveDigest: one.releaseDigest }), /revoked/);
  assert.deepEqual(readInference({ ...scope, id: response.id }), receipt);
  assert.throws(() => readInference({ ...scope, orgId: 'other', id: response.id }), /Unknown/);
});

test('fresh nodes reject a changed tokenizer or engine despite consistent bundle digests', t => {
  const { version, write } = setup(t);
  const { input, manifest } = version(1);
  const unpinned = input.authorizations.map(({ tokenizerDigest: _, engineDigest: __, ...grant }) => grant);
  assert.throws(() => registerBundle({ ...input, authorizations: unpinned }), /tokenizerDigest/);
  const tokenizerDigest = write('tokenizer.json', { tokens: ['two', 'one'] });
  write('manifest.json', { ...manifest, tokenizerDigest });
  assert.throws(() => registerBundle(input), /mismatched authorization/);
  write('tokenizer.json', { tokens: ['one', 'two'] });
  const engineDigest = hash('new-engine');
  write('manifest.json', { ...manifest, engineDigest });
  assert.throws(() => registerBundle({ ...input, engineDigest }), /mismatched authorization/);
});

test('reject foreign lineage, malformed models, oversized files and invalid authorizations', t => {
  const { version, directory, write } = setup(t);
  const { input, manifest } = version(1);
  for (const change of [{ active: false }, { evaluationDigest: hash('other') }, { baseDigest: hash('wrong') },
    { datasetDigest: hash('wrong') }, { orgId: 'another' }, { expiresAt: '2020-01-01T00:00:00Z' }]) {
    assert.throws(() => registerBundle({ ...input, authorizations: [{ ...input.authorizations[0], ...change }, input.authorizations[1]] }));
  }
  assert.throws(() => registerBundle({ ...input, authorizations: [] }), /authorization/);
  assert.throws(() => registerBundle({ ...input, engineDigest: hash('other') }), /engine/);
  write('manifest.json', { ...manifest, adapters: [manifest.adapters[0], manifest.adapters[0]] });
  assert.throws(() => registerBundle(input), /Duplicate/);
  write('manifest.json', manifest);
  const adapter = manifest.adapters[0]!;
  write(adapter.file, {});
  assert.throws(() => registerBundle(input), /digest/);
  const bad = write(adapter.file, { task: adapter.task, baseDigest: adapter.baseDigest,
    labels: ['low', 'high'], a: [[1]], b: [[1], [1]] });
  adapter.digest = bad;
  input.authorizations[0]!.adapterDigest = bad;
  write('manifest.json', manifest);
  assert.throws(() => registerBundle(input), /incompatible/);
  const path = join(directory, adapter.file);
  truncateSync(path, 32 * 1024 * 1024);
  assert.throws(() => registerBundle(input), /Invalid classifier/);
  rmSync(path);
  symlinkSync(join(directory, 'base.json'), path);
  assert.throws(() => registerBundle(input), /ELOOP/);
});

test('project immutable private bundle lineage into governed Postgres model artifacts', async t => {
  const f = await fixture();
  t.after(f.close);
  await setGrants(f.db, principal.owner, [...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
    { resource: f.model.document.id, permission: 'view_definition' }]);
  const access = await Access.load(f.db, principal);
  const registry = new ComputeRegistry(f.db);
  const { scope, version } = setup(t);
  const { input, manifest } = version(1);
  const entry = { ...scope, ...registerBundle(input), registry, access, model: f.model };
  const artifact = await publishBundleArtifact(entry);
  assert.equal(artifact.artifactDigest, entry.releaseDigest);
  assert.equal((await publishBundleArtifact(entry)).duplicate, true);
  const readback = await registry.getModelArtifact(access, f.model, { artifactId: artifact.id });
  assert.deepEqual(readback.metadata, manifest);
  await assert.rejects(publishBundleArtifact({ ...entry, orgId: 'wrong' }), /identity/);
  revokeAuthorization({ ...scope, authorizationId: manifest.adapters[0]!.authorizationId });
  await assert.rejects(publishBundleArtifact(entry), /revoked/);
});
