import assert from 'node:assert/strict';
import { createHash, sign, verify } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';

test('the shared on-behalf-of fixture has a deterministic Ed25519 assertion bound to its test token', () => {
  const v = JSON.parse(readFileSync('contracts/on-behalf-of/mdn-on-behalf-of-v1.json', 'utf8'));
  const encode = (value: unknown) => Buffer.from(JSON.stringify(value)).toString('base64url');
  const ath = createHash('sha256').update(v.token, 'ascii').digest('base64url');
  const input = Buffer.from(encode({ alg: 'EdDSA', typ: 'mdn-on-behalf-of+jwt', kid: v.keyId }) + '.' +
    encode({ sub: v.subject, ath, iat: v.now, exp: v.now + 60 }));
  const signature = sign(null, input, v.privateKeyPem);
  assert.equal(verify(null, input, v.publicKeyPem, signature), true);
  assert.equal(input + '.' + signature.toString('base64url'), v.valid);
  assert.deepEqual(Object.keys(v.invalid).sort(), ['empty_sub', 'expired', 'future_iat', 'hs256', 'lifetime_too_long',
    'none', 'unknown_kid', 'wrong_ath', 'wrong_typ']);
});

test('the Foundry verifier accepts only the shared valid assertion with the bound token and time', async () => {
  const v = JSON.parse(readFileSync('contracts/on-behalf-of/mdn-on-behalf-of-v1.json', 'utf8'));
  const { verifyOnBehalfOf } = await import('../apps/gateway/on-behalf-of.js');
  const keys = { [v.keyId]: v.publicKeyPem };
  assert.equal(await verifyOnBehalfOf(v.valid, v.token, keys, v.now), v.subject);
  for (const [name, value] of Object.entries<string>(v.invalid)) {
    await assert.rejects(verifyOnBehalfOf(value, v.token, keys, v.now), name);
  }
  await assert.rejects(verifyOnBehalfOf(v.valid, v.token, keys, v.now + 66));
  await assert.rejects(verifyOnBehalfOf(v.valid, 'other', keys, v.now));
});
