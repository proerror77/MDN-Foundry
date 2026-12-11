import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Database } from '../packages/runtime/database.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { SolutionInstaller, packageSolution, type SolutionInstallationRecord } from '../packages/runtime/solution-packages.js';
import { OntologyClient, OntologyHttpError } from '../packages/sdk/client.js';
import { fixture } from './platform-fixture.js';

const id = 'RecoveryFixture';
const owner = { owner: 'recovery-owner', scopes: ['ontology:read', 'ontology:write'] };
const other = { ...owner, owner: 'other-owner' };
const editor = { ...owner, owner: 'edit-only' };
const versions = ['0.7.2', '0.8.1', '0.8.3'] as const;
const overlay = { format: 'mdn-solution-overlay-v1', customerId: 'recovery-customer' };
const property = { description: 'Synthetic text', schema: { type: 'string' }, required: false } as const;
const withStatus = (status: number, message?: RegExp) => (e: unknown) =>
  e instanceof OntologyHttpError && e.status === status && (!message || message.test(e.message));

function definition(version: string, ontology = id): OntologyDocument {
  const candidate = version === '0.8.3';
  return {
    id: ontology, version,
    objectTypes: ['Organization', 'ScheduleEvent'].map(apiName => ({
      apiName, displayName: apiName, description: 'Synthetic recovery data', primaryKey: 'id', titleProperty: 'name',
      properties: {
        id: { ...property, required: true }, name: { ...property, required: true },
        ...(candidate && apiName === 'ScheduleEvent' ? { externalCalendarId: property } : {}),
      },
      interfaces: {},
    })),
    linkTypes: [{
      apiName: 'EventOrganization', description: 'Organization for the event',
      from: { type: 'ScheduleEvent', name: 'organization', cardinality: 'many' },
      to: { type: 'Organization', name: 'events', cardinality: 'many' },
      ...(candidate ? { properties: { sourceAuthority: property } } : {}),
    }],
    functionTypes: [], actionTypes: [], dataSources: [], interfaceTypes: [],
  };
}

function sealed(doc: OntologyDocument) {
  return packageSolution({
    solutionId: 'recovery-workshop', version: doc.version, description: 'Synthetic Workshop',
    ontologyPackage: {
      format: 'eigos-ontology-package-v1', ontology: doc.id, version: doc.version, digest: new Ontology(doc).digest, document: doc,
    },
  }) as unknown as Record<string, unknown>;
}

test('existing Solution alignment and guarded rollback across real HTTP and independent PostgreSQL connections', async t => {
  const f = await fixture();
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const reader = new Database(url, f.schema);
  const storage = await mkdtemp(join(tmpdir(), 'solution-recovery-'));
  const options = { dataConnections: { allowedInputRoots: [storage], snapshotStorageRoot: storage } };
  t.after(async () => {
    await reader.close();
    await f.close();
    await rm(storage, { recursive: true, force: true });
  });
  const meta = new Metadata(f.db, id);
  const observed = new Metadata(reader, id);
  const tenantMeta = new Metadata(f.db, 'OtherRecoveryTenant');
  const installer = new SolutionInstaller(f.db, options);
  const [old, resident, candidate] = versions.map(version => definition(version)) as [OntologyDocument, OntologyDocument, OntologyDocument];
  const [oldPkg, residentPkg, candidatePkg] = [old, resident, candidate].map(sealed) as [Record<string, unknown>, Record<string, unknown>, Record<string, unknown>];
  const grant = async (principal: typeof owner, doc: OntologyDocument, manage = true) =>
    setGrants(f.db, principal.owner, [
      ...businessGrants(new Ontology(doc)),
      { resource: doc.id, permission: 'edit_definition' },
      ...(manage ? [{ resource: doc.id, permission: 'manage_definition' as const }] : []),
    ]);
  await grant(owner, candidate);
  await grant(other, definition('0.7.2', tenantMeta.ontologyId));
  await grant(editor, candidate, false);
  const access = await Access.load(f.db, owner);
  const otherAccess = await Access.load(f.db, other);
  const otherReceipt = await installer.install(otherAccess, tenantMeta, f.capabilities, otherAccess,
    sealed(definition('0.7.2', tenantMeta.ontologyId)), overlay);
  const { installation: anchor } = await installer.install(access, meta, f.capabilities, access, oldPkg, overlay);
  const live = await meta.publish(resident, f.capabilities, access);
  const org = { type: 'Organization', id: 'original' };
  const accessReadback = await Access.load(reader, owner);
  await new Objects(f.db, live, access).create(org, { id: org.id, name: 'Before rollout' });

  const principals = new Map([['recovery-owner-token', owner], ['other-owner-token', other], ['edit-only-token', editor]]);
  const config = readConfig({ DATABASE_URL: url, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: randomUUID() });
  const { app } = createHostApp(config, f.db, { ...f.capabilities, projectTaskResult: () => [] }, id, async token => {
    const principal = principals.get(token);
    assert.ok(principal);
    return principal;
  }, undefined, options);
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const baseUrl = 'http://127.0.0.1:' + (server.address() as AddressInfo).port;
  const client = (token: string) => new OntologyClient({ baseUrl, token, ontology: id });
  const sdk = client('recovery-owner-token');
  const alignment = {
    installationId: anchor.id, expectedInstallationRelease: anchor.ontologyRelease, expectedLiveRelease: live.release,
    expectedLiveRuntimeId: live.runtimeId, package: residentPkg, overlay,
  };
  const upgrade = { package: candidatePkg, overlay };
  const readOther = await Access.load(reader, other);
  const assertOther = async () => {
    const receipts = new SolutionInstaller(reader, options);
    assert.deepEqual(await receipts.getInstallation(readOther, otherReceipt.installation.id), otherReceipt.installation);
    assert.equal((await observed.active(tenantMeta.ontologyId)).release, otherReceipt.model.release);
  };
  await assert.rejects(sdk.prepareSolutionUpgrade(upgrade), withStatus(409, /Live Ontology no longer matches/));
  await assert.rejects(installer.reconcileLegacyInstall(access, meta, f.capabilities, access, residentPkg, overlay, live.release),
    /already published/);
  await assert.rejects(client('edit-only-token').alignSolutionInstallation(alignment), withStatus(403));
  await assert.rejects(client('other-owner-token').alignSolutionInstallation(alignment), withStatus(403));
  await assert.rejects(sdk.alignSolutionInstallation({ ...alignment, overlay: { ...overlay, customerId: 'wrong-customer' } }), withStatus(409));
  await assert.rejects(sdk.alignSolutionInstallation({ ...alignment, expectedLiveRelease: anchor.ontologyRelease }), withStatus(409));
  await assert.rejects(sdk.alignSolutionInstallation({ ...alignment, expectedLiveRuntimeId: 'f'.repeat(64) }), withStatus(409));
  await assert.rejects(sdk.alignSolutionInstallation({ ...alignment, package: candidatePkg }), withStatus(409));
  const [aligned, replay] = await Promise.all([sdk.alignSolutionInstallation(alignment), sdk.alignSolutionInstallation(alignment)]);
  assert.deepEqual(replay, aligned);
  assert.deepEqual(await sdk.getSolutionInstallationAlignment(anchor.id), { alignment: aligned });
  assert.deepEqual(await sdk.getSolutionInstallation(anchor.id), anchor);
  assert.equal(aligned.ontologyRelease, live.release);
  assert.equal((await observed.active()).release, live.release);
  await assertOther();

  type Prepared = { installation: SolutionInstallationRecord; preparedRelease: string; bundleDigest: string };
  type Activated = { installation: SolutionInstallationRecord; ontologyRelease: string };
  const proposed = await sdk.prepareSolutionUpgrade<Prepared>(upgrade);
  assert.equal(proposed.installation.details.baseInstallationId, anchor.id);
  assert.equal(proposed.installation.details.alignmentBundleDigest, aligned.bundleDigest);
  assert.equal((await observed.active()).release, live.release);
  await sdk.evaluateBundleGate({ bundleDigest: proposed.bundleDigest });
  const applied = await sdk.activateSolutionUpgrade<Activated>(proposed.installation.id);
  const current = await observed.active();
  assert.equal(current.release, applied.ontologyRelease);
  const write = new Objects(f.db, await meta.active(), access);
  const later = { type: 'Organization', id: 'later' };
  const event = { type: 'ScheduleEvent', id: 'event' };
  await write.create(later, { id: later.id, name: 'Created after activation' });
  const rollback = {
    installationId: applied.installation.id, expectedRelease: applied.ontologyRelease, expectedBundleDigest: proposed.bundleDigest,
    targetRelease: live.release, expectedRuntimeId: live.runtimeId,
  };
  const revert = await sdk.prepareSolutionRollback<Prepared>(rollback);
  assert.equal(revert.installation.details.rollback?.targetInstallationId, anchor.id);
  assert.equal(revert.installation.details.baseInstallationId, applied.installation.id);
  assert.deepEqual(await sdk.prepareSolutionRollback(rollback), revert);
  assert.equal((await observed.active()).release, current.release);
  await sdk.evaluateBundleGate({ bundleDigest: revert.bundleDigest });
  const restored = await sdk.activateSolutionUpgrade<Activated>(revert.installation.id);
  assert.notEqual(restored.ontologyRelease, live.release);
  assert.notEqual(restored.installation.id, anchor.id);
  const proof = await sdk.resolveSolutionForCustomer({ package: residentPkg, overlay });
  assert.equal(restored.installation.packageDigest, proof.packageDigest);
  assert.equal(restored.installation.solutionConfigDigest, proof.solutionConfigDigest);
  assert.equal(restored.installation.owner, anchor.owner);
  assert.equal(restored.installation.customerId, anchor.customerId);
  const restoredModel = await observed.active();
  assert.equal(restoredModel.digest, live.digest);
  assert.equal(restoredModel.runtimeId, live.runtimeId);
  const readback = new Objects(reader, restoredModel, accessReadback);
  assert.equal((await readback.read(org)).properties.name, 'Before rollout');
  assert.equal((await readback.read(later)).properties.name, 'Created after activation');
  assert.deepEqual(await sdk.getSolutionInstallation(anchor.id), { ...anchor, state: 'superseded' });
  assert.deepEqual(await sdk.getSolutionInstallationAlignment(anchor.id), { alignment: aligned });
  const after = { type: 'Organization', id: 'after-rollback' };
  await new Objects(f.db, await meta.active(), access).create(after, { id: after.id, name: 'Created after rollback' });
  assert.deepEqual(await sdk.activateSolutionUpgrade(revert.installation.id), restored);
  assert.equal((await readback.read(after)).properties.name, 'Created after rollback');
  const next = await sdk.prepareSolutionUpgrade<Prepared>(upgrade);
  await sdk.evaluateBundleGate({ bundleDigest: next.bundleDigest });
  const nextApplied = await sdk.activateSolutionUpgrade<Activated>(next.installation.id);
  const nextRollback = {
    installationId: nextApplied.installation.id, expectedRelease: nextApplied.ontologyRelease,
    expectedBundleDigest: next.bundleDigest, targetRelease: restored.ontologyRelease, expectedRuntimeId: restoredModel.runtimeId,
  };
  const safeBeforeNewWrite = await sdk.prepareSolutionRollback<Prepared>(nextRollback);
  await sdk.evaluateBundleGate({ bundleDigest: safeBeforeNewWrite.bundleDigest });
  const latest = await observed.active();
  const writer = new Objects(f.db, latest, access);
  await writer.create(event, { id: event.id, name: 'Calendar event', externalCalendarId: 'new-value' });
  await writer.link({ type: 'EventOrganization', from: event, to: later, properties: { sourceAuthority: 'calendar' } });
  await assert.rejects(sdk.activateSolutionUpgrade(safeBeforeNewWrite.installation.id), withStatus(409, /Rollback would change or hide/));
  await assert.rejects(sdk.prepareSolutionRollback({ ...nextRollback, expectedRuntimeId: 'e'.repeat(64) }), withStatus(409));
  assert.equal((await observed.active()).release, latest.release);
  assert.equal((await new Objects(reader, latest, accessReadback).read(event)).properties.externalCalendarId, 'new-value');
  await assert.rejects(sdk.activateSolutionUpgrade(revert.installation.id), withStatus(409));
  await assert.rejects(sdk.alignSolutionInstallation(alignment), withStatus(409));
  await assertOther();
});
