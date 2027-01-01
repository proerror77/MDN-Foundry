import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { jcsDigest } from '../packages/core/canonical-json.js';
import { PermissionDenied } from '../packages/core/identity.js';
import type { Access } from '../packages/runtime/access.js';
import type { Database, Sql } from '../packages/runtime/database.js';
import type { PublishedOntology } from '../packages/runtime/published-ontology.js';
import { QuarantineService } from '../packages/runtime/quarantine.js';

const unavailable = (err: unknown) => err instanceof PermissionDenied && err.message === 'Quarantined row is unavailable';
const pin = 'b'.repeat(64);
const client = {} as Sql;
const manifest = {
  policy: 'sitemap-registration-v1', owner: 'alice', ontology: 'Pages', release: pin, projection: pin,
  datasource: 'Feed', objectType: 'Page', pipelineName: 'pages', connectionId: randomUUID(),
  successBuildId: randomUUID(), successRelease: 'c'.repeat(64), openCount: 2, openSha256: pin,
  rows: [{ id: randomUUID(), originalSha256: pin, historySha256: pin, successSha256: pin, currentSha256: pin }],
};
const principal = { owner: manifest.owner, scopes: ['ontology:read', 'ontology:write'] };
const serviceFor = (db: Database, input: unknown) => new QuarantineService(db, { supersededManifestSha256: jcsDigest(input) });

test('supersession is unavailable by default and never a row lookup for unauthorised requests', async () => {
  let touched = false;
  const db = {
    ownerIsolation: true,
    transactionSecuritySnapshot: () => ({ id: 2 }),
    query: () => { touched = true; throw Error('row contents'); },
  } as unknown as Database;
  const model = {
    document: { id: manifest.ontology }, release: pin, projection: pin,
    sources: new Map([[manifest.datasource, { objectType: manifest.objectType }]]),
  } as unknown as PublishedOntology;
  const access = { principal, actorOwner: 'alice' } as unknown as Access;
  await assert.rejects(new QuarantineService(db).dismissSuperseded(access, model, manifest, client), unavailable);
  const service = serviceFor(db, manifest);
  for (const change of [{ openCount: 1 }, { rows: [] }, { ignore: ['private'] }]) {
    await assert.rejects(service.dismissSuperseded(access, model, { ...manifest, ...change }, client), unavailable);
  }
  for (const override of [
    { owner: 'another' }, { scopes: ['ontology:write'] }, { scopes: ['ontology:read'] },
    { memberAccess: true }, { memberAudience: true }, { actorOwner: 'delegate' },
  ]) {
    const caller = { ...access, principal: { ...principal, ...override } } as unknown as Access;
    await assert.rejects(service.dismissSuperseded(caller, model, manifest, client), unavailable);
  }
  for (const change of [{ scenario: 's' }, { evaluation: {} }, { release: 'stale' }, { projection: 'other' }]) {
    await assert.rejects(service.dismissSuperseded(access, { ...model, ...change } as PublishedOntology, manifest, client), unavailable);
  }
  const duplicate = { ...manifest, rows: [...manifest.rows, ...manifest.rows] };
  await assert.rejects(serviceFor(db, duplicate).dismissSuperseded(access, model, duplicate, client), unavailable);
  assert.equal(touched, false);
  await assert.rejects(service.dismissSuperseded(access, model, manifest, client), unavailable);
  assert.equal(touched, true, 'a valid request reached the transaction and grants check, with SQL errors redacted');
});
