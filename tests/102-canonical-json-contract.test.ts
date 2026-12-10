import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import { canonicalJson as licenseCanonicalJson } from '../apps/gateway/license-gate.js';
import { canonicalizeArtifactJson, computeCanonicalArtifactDigest } from '../apps/gateway/workbench-aifde-proxy.js';
import { jcsCanonicalJson } from '../packages/core/canonical-json.js';
import { canonical, digest } from '../packages/core/identity.js';

type Vector = { name: string; input: string; canonical: string; sha256: string };
const vectors = JSON.parse(readFileSync(join(process.cwd(), 'contracts/canonical-json/mdn-jcs-v1.json'), 'utf8')) as {
  contract: string;
  cases: Vector[];
};
const sha256 = (text: string) => createHash('sha256').update(text, 'utf8').digest('hex');

test('the shared mdn-jcs-v1 vector file is intact', () => {
  assert.equal(vectors.contract, 'mdn-jcs-v1');
  assert.ok(vectors.cases.length >= 20, `vector file lost cases: ${vectors.cases.length}`);
});

test('every cross-repository canonicalizer conforms to the mdn-jcs-v1 vectors', async () => {
  const drawer = (await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/ai-fde-drawer.js')).href)) as {
    canonicalizeArtifactJson: (value: unknown) => string;
    computeArtifactDigestHex: (value: unknown) => Promise<string | null>;
  };
  const implementations: Array<[string, (value: unknown) => string]> = [
    ['core jcsCanonicalJson', jcsCanonicalJson],
    ['gateway canonicalizeArtifactJson', canonicalizeArtifactJson],
    ['license-gate canonicalJson', licenseCanonicalJson],
    ['workbench drawer canonicalizeArtifactJson', drawer.canonicalizeArtifactJson],
  ];
  for (const [label, canonicalize] of implementations) {
    for (const vector of vectors.cases) {
      const canonicalText = canonicalize(JSON.parse(vector.input));
      assert.equal(canonicalText, vector.canonical, `${label}: ${vector.name}`);
      assert.equal(sha256(canonicalText), vector.sha256, `${label}: ${vector.name}`);
    }
  }
  const artifact = JSON.parse('{"threshold":1.0,"steps":{"9":"a","10":"b"}}') as Record<string, unknown>;
  const expected = sha256('{"steps":{"10":"b","9":"a"},"threshold":1}');
  assert.equal(computeCanonicalArtifactDigest(artifact), expected);
  assert.equal(await drawer.computeArtifactDigestHex(artifact), expected);
});

test('identity canonical() stays the frozen internal algorithm, not RFC 8785', () => {
  assert.equal(canonical({ links: 1, linkTypes: 2, object_id: 3, objectTypes: 4 }), '{"links":1,"linkTypes":2,"object_id":3,"objectTypes":4}');
  assert.equal(canonical({ '10': 'a', '9': 'b', a: 'c', B: 'd' }), '{"9":"b","10":"a","a":"c","B":"d"}');
  const definition = { objectTypes: [{ apiName: 'Order', properties: { total: 1.5, status: 'open' } }], linkTypes: [], version: '1.0.0' };
  assert.equal(digest(definition), 'c2e9f5de2fde081dc1d2fcaef8ad6d19b6bae8cdf1857a9bf36dd49901cfd49e');
});
