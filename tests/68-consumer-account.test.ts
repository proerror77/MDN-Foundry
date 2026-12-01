import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Accounts, accountTaskScopes, emailDigest, hasBetaReadAccess } from '../packages/runtime/accounts.js';
import { setGrants } from '../packages/runtime/access.js';
import { fixture } from './platform-fixture.js';

test('an admitted operator can authorize the consumer client under their own account', async () => {
  const f = await fixture();
  try {
    const owner = 'verified-operator';
    const accounts = new Accounts(f.db, 'invite');
    await setGrants(f.db, owner, [{ resource: 'Eigos', permission: 'manage_definition' }]);
    assert.equal(typeof await accounts.provision(owner, emailDigest('ops@example.test')), 'object');
    await accounts.approve(owner);
    assert.equal(await hasBetaReadAccess(f.db, owner, 'invite'), true);
    const consumer = { owner, clientId: 'pa', scopes: [...accountTaskScopes], memberAudience: true as const,
      issuedAt: Math.floor(Date.now() / 1000) + 1 };
    const legacy = { owner, scopes: ['ontology:read'], clientId: 'admin' };
    assert.deepEqual(await accounts.authorize(consumer, 'pa', ['admin']), { kind: 'account' });
    assert.deepEqual(await accounts.authorize(legacy, 'pa', ['admin']), { kind: 'existing' });
    assert.deepEqual(await accounts.authorize({ ...legacy, memberAudience: true }, 'pa', ['admin']),
      { kind: 'denied', reason: 'client_not_allowed' });
    assert.equal(await accounts.provision('new-user'), 'invite_required');
    await accounts.revoke(owner);
    assert.deepEqual(await accounts.authorize(consumer, 'pa', ['admin']), { kind: 'denied', reason: 'client_not_authorized' });
  } finally { await f.close(); }
});
