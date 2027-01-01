import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test, type TestContext } from 'node:test';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import { advanceReviewedDwellQueue, type ReviewedDwellContinuity } from '../packages/runtime/reviewed-dwell.js';
import { createHostApp } from '../apps/gateway/host.js';
import { digest } from '../packages/core/identity.js';
import { readConfig } from '../packages/core/config.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { withScenarioEvaluation, type FunctionHandler } from '../packages/runtime/functions.js';
import { trialScenariosSchema } from '../packages/runtime/scenario-evaluation.js';
import { Database } from '../packages/runtime/database.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { PublishedOntology } from '../packages/runtime/published-ontology.js';
import { Objects } from '../packages/runtime/objects.js';
import { SolutionInstaller, packageSolution, type SolutionInstallationRecord } from '../packages/runtime/solution-packages.js';
import { OntologyClient, OntologyHttpError } from '../packages/sdk/client.js';
import { installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { upgradePublicationStorage, upgradeResidentAlignmentStorage } from '../packages/runtime/upgrade.js';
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

async function guardedUpgrade(t: TestContext, dwell = false) {
  const f = await fixture();
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const reader = new Database(url, f.schema);
  const storage = await mkdtemp(join(tmpdir(), 'solution-evidence-'));
  const options = { dataConnections: { allowedInputRoots: [storage], snapshotStorageRoot: storage } };
  t.after(async () => {
    await reader.close();
    await f.close();
    await rm(storage, { recursive: true, force: true });
  });
  const meta = new Metadata(f.db, id);
  const observed = new Metadata(reader, id);
  const fn = {
    apiName: 'ReadTrialName', description: 'Read the saved business case',
    parameters: { type: 'object' as const, properties: { item: { type: 'object' as const } }, required: ['item'] },
    returns: { type: 'object' as const, properties: { name: { type: 'string' as const } }, required: ['name'] },
  };
  const old: OntologyDocument = { ...definition('0.8.1'), functionTypes: [fn] };
  const next: OntologyDocument = { ...definition('0.8.3'), functionTypes: [fn] };
  if (dwell) {
    for (const doc of [old, next]) {
      doc.objectTypes[0]!.properties.state = { ...property, schema: { type: 'string', enum: ['pending', 'ready'] } };
      addProcessLogs(doc, [{ type: 'Organization', property: 'state' }]);
      doc.functionTypes.push({ ...fn, apiName: 'Advance', edits: true });
      doc.actionTypes.push({ apiName: 'CheckDwell', description: 'Check a deferred object', parameters: fn.parameters,
        objectParameters: { item: 'Organization' }, submissionCriteria: [], function: 'Advance' });
    }
    next.functionTypes.push({ ...fn, apiName: 'Unrelated' });
  }
  const runtime = { ...assembleRuntime(f.db, next.functionTypes, new Map<string, FunctionHandler>([[fn.apiName, withScenarioEvaluation(async (input, ctx) => {
    const object = await ctx.objects.read(input.item as { type: string; id: string });
    return { name: object.properties.name };
  })], ['Advance', async () => ({})], ['Unrelated', async () => ({})]])), projectTaskResult: () => [] };
  const grants = [...businessGrants(new Ontology(next)), { resource: id, permission: 'manage_definition' as const },
    { resource: id, permission: 'edit_definition' as const }];
  await setGrants(f.db, owner.owner, grants);
  const access = await Access.load(f.db, owner);
  const independentAccess = await Access.load(reader, owner);
  const { model: original, installation: anchor } = await new SolutionInstaller(f.db, options)
    .install(access, meta, runtime, access, sealed(old), overlay);
  const item = { type: 'Organization', id: 'case' };
  const write = async (ref: { type: string; id: string }, name: string, extra = {}) =>
    new Objects(reader, await observed.active(), independentAccess).create(ref, { id: ref.id, name, ...extra });
  await write(item, 'Approved');
  const config = readConfig({ DATABASE_URL: url, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: randomUUID() });
  const host = createHostApp(config, f.db, runtime, id, async token =>
    token === 'read-only' ? { ...owner, scopes: ['ontology:read'] }
      : token === 'other-client' ? { ...owner, clientId: 'other-client' } : owner, undefined, options);
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const baseUrl = 'http://127.0.0.1:' + (server.address() as AddressInfo).port;
  const client = (token: string) => new OntologyClient({ baseUrl, token, ontology: id });
  const sdk = client('maintenance');
  const capability = await sdk.service<{ solutionEvaluation: Record<string, unknown> }>('workbench_access', { solutionEvaluation: true });
  assert.deepEqual(capability.solutionEvaluation, { contract: 'solution-activation-evidence-v1', owner: owner.owner,
    actor: owner.owner, runtimeId: original.runtimeId });
  await assert.rejects(client('read-only').service('workbench_access', { solutionEvaluation: true }), withStatus(403));

  const expression = { op: 'query', query: { type: 'Organization' } };
  const set = await sdk.service<{ id: string; revision: number; set: unknown }>('save_set', {
    set: expression, mode: 'dynamic', name: 'Organizations', requestId: 'evaluation-set',
  });
  const metric = { function: fn.apiName, input: { item: { input: 'item' } }, path: ['name'] };
  const trial = trialScenariosSchema.parse({
    cases: [{ name: 'CaseA', inputs: { item }, evidence: [{ object: item, revision: 1 }] }],
    variants: [{ name: 'First', steps: [{ ...metric, name: 'Verify', kind: 'check', equals: 'Approved' }] },
      { name: 'Second', steps: [] }],
    metrics: [{ ...metric, name: 'Name' }],
  });
  const suite = await sdk.service<{ id: string; revision: number }>('save_evaluation_suite', {
    name: 'Approved trial', requestId: 'evaluation-suite', trial, machinerySet: set.id,
  });
  const pins = {
    evaluationPlanDigest: digest('approved plan'),
    evaluationPolicyDigest: digest(await sdk.service('get_bundle_policy', {})),
    evaluationSuites: [{ ...suite, trialDigest: digest(trial), set: { id: set.id, revision: set.revision, digest: digest(set.set) } }],
  };
  type Prepared = { installation: SolutionInstallationRecord; preparedRelease: string; bundleDigest: string };
  const reason = (expected: string) => (error: unknown) =>
    error instanceof OntologyHttpError && error.status === 409 && (error.detail as { reason?: string })?.reason === expected;
  const stale = reason('SOLUTION_EVALUATION_STALE');
  const getEvidence = async (prepared: Prepared) => {
    const proof = await sdk.service<{ evidenceId: string; experimentDigest: string }>('trial_candidate_scenarios', {
      release: prepared.preparedRelease, installationId: prepared.installation.id, suite,
    });
    assert.equal(proof.experimentDigest, digest(trial));
    return { installationId: prepared.installation.id, evaluationEvidenceIds: [proof.evidenceId] };
  };
  const candidate = { package: sealed(next), overlay, ...pins };
  const prepared = await sdk.prepareSolutionUpgrade<Prepared>(candidate);
  assert.equal((await meta.get(prepared.preparedRelease)).projection, original.projection);
  return { f, meta, access, runtime, options, reader, observed, original, anchor, write, item, host, client,
    sdk, suite, pins, reason, stale, getEvidence, candidate, prepared, grants, independentAccess };
}

test('guarded Solution evidence fences live writes, policy and Object Set drift across upgrade and rollback', async t => {
  const { f, reader, observed, original, anchor, write, item, host, client, sdk, suite, pins, reason,
    stale, getEvidence, candidate, prepared, grants, independentAccess } = await guardedUpgrade(t);
  type Prepared = typeof prepared;
  type Activated = { installation: SolutionInstallationRecord; ontologyRelease: string };
  await assert.rejects(sdk.activateSolutionUpgrade(prepared.installation.id), stale);
  const expired = await getEvidence(prepared);
  await reader.query(`UPDATE ${reader.schema}.scenario_evaluation_runs SET created_at=now()-interval '11 minutes' WHERE id=$1`,
    expired.evaluationEvidenceIds);
  await assert.rejects(sdk.activateSolutionUpgrade(expired), stale);
  const first = await getEvidence(prepared);
  await assert.rejects(client('other-client').activateSolutionUpgrade(first), stale);
  const phantom = { type: 'Organization', id: 'added-after-evaluation' };
  await write(phantom, 'Phantom membership');
  await assert.rejects(sdk.activateSolutionUpgrade(first), stale);
  assert.equal((await observed.active()).release, original.release);
  assert.deepEqual(await sdk.getSolutionInstallation(anchor.id), anchor);
  assert.equal((await new Objects(reader, await observed.active(), independentAccess).read(phantom)).properties.name, 'Phantom membership');

  const policyEvidence = await getEvidence(prepared);
  await sdk.service('set_bundle_policy', { requiredPolicies: ['new-policy'] });
  await assert.rejects(sdk.activateSolutionUpgrade(policyEvidence), stale);
  await assert.rejects(getEvidence(prepared), stale);
  await sdk.service('set_bundle_policy', { requiredPolicies: [] });
  const nextEvidence = await getEvidence(prepared);
  await setGrants(reader, owner.owner, grants);
  await assert.rejects(sdk.activateSolutionUpgrade(nextEvidence), stale);
  const valid = await getEvidence(prepared);
  await reader.transaction(async tx => {
    await reader.query(`LOCK TABLE ${reader.schema}.objects IN ROW EXCLUSIVE MODE`, [], tx);
    await assert.rejects(sdk.activateSolutionUpgrade(valid), stale);
  });

  const activate = host.metadata.activate.bind(host.metadata);
  let testedFence = false;
  host.metadata.activate = async (...args) => {
    if (args[0] === prepared.preparedRelease) {
      await assert.rejects(reader.transaction(async tx => {
        await reader.query("SET LOCAL lock_timeout='100ms'", [], tx);
        await reader.query(`UPDATE ${reader.schema}.objects SET revision=revision+1 WHERE projection=$1 AND id=$2`,
          [original.projection, phantom.id], tx);
      }), { code: '55P03' });
      testedFence = true;
    }
    return activate(...args);
  };
  const applied = await sdk.activateSolutionUpgrade<Activated>(valid);
  assert.equal(testedFence, true);
  assert.deepEqual(await sdk.activateSolutionUpgrade(valid), applied);
  assert.deepEqual(await sdk.activateSolutionUpgrade(applied.installation.id), applied);
  await assert.rejects(sdk.activateSolutionUpgrade(first), stale);
  await assert.rejects(client('other-client').activateSolutionUpgrade(valid), stale);
  const rollback = {
    installationId: applied.installation.id, expectedRelease: applied.ontologyRelease, expectedBundleDigest: prepared.bundleDigest,
    targetRelease: original.release, expectedRuntimeId: original.runtimeId,
  };
  await assert.rejects(sdk.prepareSolutionRollback(rollback), stale);
  const guardedRollback = { ...rollback, ...pins };
  const pendingRollback = await sdk.prepareSolutionRollback<Prepared>(guardedRollback);
  assert.deepEqual(pendingRollback.installation.details.rollback?.request, rollback);
  assert.deepEqual(pendingRollback.installation.details.evaluationGuard, pins);
  assert.deepEqual(await sdk.prepareSolutionRollback(guardedRollback), pendingRollback);
  const changedPlan = { ...guardedRollback, evaluationPlanDigest: digest('different approval') };
  const changedSuite = { ...guardedRollback, evaluationSuites: [{ ...pins.evaluationSuites[0]!, revision: 2 }] };
  const changedPolicy = { ...guardedRollback, evaluationPolicyDigest: digest('different policy') };
  for (const retry of [rollback, changedPlan, changedSuite, changedPolicy]) {
    await assert.rejects(sdk.prepareSolutionRollback(retry), stale);
  }
  await assert.rejects(sdk.activateSolutionUpgrade({ ...valid, installationId: pendingRollback.installation.id }), stale);
  const recoveryEvidence = await getEvidence(pendingRollback);
  const restored = await sdk.activateSolutionUpgrade<Activated>(recoveryEvidence);
  assert.equal((await observed.active()).release, restored.ontologyRelease);
  assert.equal((await new Objects(reader, await observed.active(), independentAccess).read(phantom)).properties.name, 'Phantom membership');
  assert.deepEqual(await sdk.activateSolutionUpgrade(recoveryEvidence), restored);
  assert.deepEqual(restored.installation.details.rollback?.request, rollback);
  assert.deepEqual(await sdk.prepareSolutionRollback(guardedRollback), { ...pendingRollback, installation: restored.installation });
  await assert.rejects(sdk.prepareSolutionRollback(changedPlan), stale);

  const second = await sdk.prepareSolutionUpgrade<Prepared>(candidate);
  const appliedAgain = await sdk.activateSolutionUpgrade<Activated>(await getEvidence(second));
  const pendingUnsafe = await sdk.prepareSolutionRollback<Prepared>({
    ...rollback, ...pins, installationId: appliedAgain.installation.id, expectedRelease: appliedAgain.ontologyRelease,
    expectedBundleDigest: second.bundleDigest, targetRelease: restored.ontologyRelease,
  });
  const unsafeEvidence = await getEvidence(pendingUnsafe);
  const schedule = { type: 'ScheduleEvent', id: 'new-format' };
  await write(schedule, 'New format', { externalCalendarId: 'retained' });
  await assert.rejects(sdk.activateSolutionUpgrade(unsafeEvidence), reason('SOLUTION_ROLLBACK_DATA_CONFLICT'));
  assert.equal((await observed.active()).release, appliedAgain.ontologyRelease);
  assert.equal((await new Objects(reader, await observed.active(), independentAccess).read(schedule)).properties.externalCalendarId, 'retained');
  assert.equal((await sdk.getSolutionInstallation<SolutionInstallationRecord>(pendingUnsafe.installation.id)).state, 'upgrade_prepared');
});

for (const refresh of [false, true]) test(
  `maintenance migration preserves alignment and requires exact ${refresh ? 'refreshed' : 'original'} evaluation pins`, async t => {
  const f = await fixture();
  t.after(f.close);
  const { db, schema: s, capabilities } = f;
  const meta = new Metadata(db, id);
  const storage = await mkdtemp(join(tmpdir(), 'solution-migration-'));
  t.after(() => rm(storage, { recursive: true, force: true }));
  const installer = new SolutionInstaller(db, { dataConnections: { allowedInputRoots: [], snapshotStorageRoot: storage } });
  const resident = definition('0.8.1');
  const target = sealed(definition('0.8.3'));
  await setGrants(db, owner.owner, [
    ...businessGrants(new Ontology(resident)), { resource: id, permission: 'edit_definition' },
    { resource: id, permission: 'manage_definition' },
  ]);
  const access = await Access.load(db, owner);
  const { installation: anchor } = await installer.install(access, meta, capabilities, access, sealed(definition('0.7.2')), overlay);
  const live = await meta.publish(resident, capabilities, access);
  const original = {
    installationId: anchor.id, expectedInstallationRelease: anchor.ontologyRelease, expectedLiveRelease: live.release,
    expectedLiveRuntimeId: live.runtimeId, package: sealed(resident), overlay,
  };
  const aligned = await installer.alignInstallation(access, meta, capabilities, access, original);
  const guard = {
    evaluationPlanDigest: digest('pinned plan'), evaluationPolicyDigest: digest({ ontology: id, requiredPolicies: [] }),
    evaluationSuites: ['trial', 'second'].map(name => ({ id: randomUUID(), revision: 1, trialDigest: digest(name),
      set: { id: randomUUID(), revision: 3, digest: digest(name + '-set') } })),
  };
  const updated = { ...guard, evaluationPlanDigest: digest('new plan'),
    evaluationSuites: guard.evaluationSuites.map(suite => ({ ...suite, revision: 2, trialDigest: digest(suite.trialDigest) })) };
  const approved = refresh ? updated : guard;
  const prepare = (pins = guard) => installer.prepareUpgrade(access, meta, capabilities, access, target, overlay, pins);
  const { installation: pending } = await prepare();
  db.setOntologyRuntimeId(id, digest('runtime two'));
  const via = await meta.publish(resident, capabilities, access);
  db.setOntologyRuntimeId(id, digest('runtime three'));
  const next = await meta.publish(resident, capabilities, access);
  assert.equal(next.projection, live.projection);
  await assert.rejects(prepare(), /Live Ontology no longer matches/);
  const input = {
    ...original, expectedLiveRelease: next.release, expectedLiveRuntimeId: next.runtimeId,
    expectedAlignmentRelease: live.release, expectedAlignmentBundleDigest: aligned.bundleDigest,
    expectedReleaseChain: [live.release, via.release, next.release],
    prepared: { installationId: pending.id, release: pending.ontologyRelease, bundleDigest: pending.bundleDigest!,
      expectedEvaluationPlanDigest: guard.evaluationPlanDigest },
    archiveDigest: digest('signed archive'), changeRequestId: randomUUID(), planDigest: digest('approved migration'),
    reason: 'preserve anchor and re-evaluate',
    ...(refresh ? { newEvaluationGuard: updated } : {}),
  };
  const approval = { changeRequestId: input.changeRequestId, planDigest: input.planDigest, requestedBy: 'operator',
    approvedBy: 'reviewer', expiresAt: new Date(Date.now() + 60_000).toISOString() };
  let checks = 0;
  const verify = async (actual: typeof input) => { checks++; assert.deepEqual(actual, input); return approval; };
  const migrate = (raw = input, proof?: typeof approval) =>
    installer.migratePreparedAlignment(access, meta, capabilities, access, raw, async checked =>
      ({ ...input, ...(proof ?? await verify(checked as typeof input)) }));
  await assert.rejects(migrate({ ...input, expectedReleaseChain: [live.release, next.release] }), /runtime-only/);
  await assert.rejects(migrate({ ...input, expectedAlignmentBundleDigest: digest('wrong') }), /exact previous alignment/);
  await assert.rejects(migrate({ ...input, prepared: { ...input.prepared, expectedEvaluationPlanDigest: digest('wrong') } }), /guard/);
  await assert.rejects(migrate({ ...input, overlay: { ...overlay, customerId: 'another' } }), /original overlay/);
  await assert.rejects(migrate(input, { ...approval, approvedBy: 'Operator' }), /independent approval/);
  await assert.rejects(migrate(input, { ...approval, planDigest: digest('wrong') }), /independent approval/);
  await assert.rejects(migrate(input, { ...approval, expiresAt: new Date(0).toISOString() }), /independent approval/);
  const { newEvaluationGuard: _refresh, ...originalInput } = input;
  await assert.rejects(migrate(refresh ? originalInput : { ...input, newEvaluationGuard: updated }, approval), /exact scope/);
  for (const invalid of [
    { ...updated, evaluationPolicyDigest: digest('different') },
    { ...updated, evaluationPlanDigest: guard.evaluationPlanDigest },
    { ...updated, evaluationSuites: updated.evaluationSuites.slice(1) },
    { ...updated, evaluationSuites: updated.evaluationSuites.map(suite => ({ ...suite, id: randomUUID() })) },
    { ...updated, evaluationSuites: updated.evaluationSuites.map(suite => ({ ...suite, revision: 3 })) },
    { ...updated, evaluationSuites: updated.evaluationSuites.map(suite => ({ ...suite, set: { ...suite.set, revision: 4 } })) },
  ]) await assert.rejects(migrate({ ...input, newEvaluationGuard: invalid }, approval), /pinned evidence refresh/);
  await db.query(`UPDATE ${s}.releases SET bindings='{}' WHERE digest=$1`, [via.release]);
  await assert.rejects(migrate(), /runtime-only/);
  await db.query(`UPDATE ${s}.releases SET bindings=(SELECT bindings FROM ${s}.releases WHERE digest=$1) WHERE digest=$2`,
    [live.release, via.release]);
  assert.equal(checks, 0);
  assert.deepEqual(await installer.getInstallation(access, pending.id), pending);
  assert.deepEqual(await installer.getAlignment(access, meta, anchor.id), aligned);
  const results = await Promise.all([migrate(), migrate()]);
  assert.equal(checks, 1);
  assert.deepEqual(results.map(r => r.idempotent).sort(), [false, true]);
  const result = results[0]!;
  assert.deepEqual(results[1]!.alignment, result.alignment);
  assert.equal(result.alignment.ontologyRelease, next.release);
  assert.equal(result.alignment.originalRelease, anchor.ontologyRelease);
  assert.deepEqual(result.approval, approval);
  assert.equal(result.installation.state, 'superseded');
  assert.deepEqual(result.installation.details.evaluationGuard, guard);
  assert.deepEqual(await installer.getInstallation(access, anchor.id), anchor);
  assert.equal((await meta.active()).release, next.release);
  assert.deepEqual(await installer.getAlignment(access, meta, anchor.id), result.alignment);
  assert.deepEqual((await db.query(`SELECT receipt FROM ${s}.solution_installation_alignments`)).rows, [{ receipt: aligned }]);
  const audit = await db.query(`SELECT evidence FROM ${s}.solution_alignment_successors`);
  assert.equal(audit.rowCount, 1);
  assert.deepEqual(audit.rows[0]!.evidence.approval, approval);
  await assert.rejects(db.query(`DELETE FROM ${s}.solution_alignment_successors`), /append-only/);
  await assert.rejects(migrate({ ...input, archiveDigest: digest('other archive') }), /already consumed/);
  await assert.rejects(installer.prepareUpgrade(access, meta, capabilities, access, target, overlay), /fresh guarded/);
  assert.deepEqual(audit.rows[0]!.evidence.evaluationGuard, approved);
  await assert.rejects(prepare({ ...approved, evaluationPlanDigest: digest('replacement') }), /exact approved plan/);
  await assert.rejects(prepare({ ...approved, evaluationSuites: approved.evaluationSuites.slice(0, 1) }), /exact approved plan/);
  await assert.rejects(prepare(refresh ? guard : updated), /exact approved plan/);
  assert.equal((await db.query(`SELECT 1 FROM ${s}.solution_installations WHERE state='upgrade_prepared'`)).rowCount, 0);
  const fresh = await prepare(approved);
  assert.deepEqual(fresh.installation.details.evaluationGuard, approved);
  assert.notEqual(fresh.installation.id, pending.id);
  assert.notEqual(fresh.installation.ontologyRelease, pending.ontologyRelease);
  assert.equal(fresh.installation.details.alignmentBundleDigest, result.alignment.bundleDigest);
  await assert.rejects(installer.activateUpgrade(access, meta, capabilities, access, fresh.installation.id), /evaluation/i);
  await assert.rejects(installer.activateUpgrade(access, meta, capabilities, access, pending.id), /evaluation/i);
  assert.equal((await meta.active()).release, next.release);
  db.setOntologyRuntimeId(id, digest('new generation after a guarded migration'));
  const again = await meta.publish(resident, capabilities, access);
  await assert.rejects(installer.alignResidentSuccessor(access, meta, capabilities, access, {
    ...original, actor: access.actorOwner, owner: owner.owner, ontology: id, expectedInstallationBundleDigest: anchor.bundleDigest!,
    expectedAlignmentRelease: next.release, expectedAlignmentBundleDigest: result.alignment.bundleDigest,
    expectedAlignmentReceiptDigest: digest(result.alignment), expectedReleaseChain: [next.release,again.release],
    expectedLiveRelease: again.release, expectedLiveRuntimeId: again.runtimeId, expectedExtensions: [],
    archiveDigest: digest('archive'), planDigest: digest('plan'), changeRequestId: randomUUID(), reason: 'blocked',
  }, async () => assert.fail('guarded head reached signing')), /guarded prepared migration/);
});

test('online successor storage gives the separate catalog append rights and refuses tenant inserts even with blanket grants', async t => {
  const { db, schema: s, close } = await fixture();
  const suffix = randomUUID().replaceAll('-', '');
  const catalog = 'cat_' + suffix;
  const tenant = 'app_' + suffix;
  const table = s + '.solution_alignment_successors';
  t.after(async () => {
    try {
      await db.query(`DROP SCHEMA IF EXISTS ${s} CASCADE; DROP ROLE IF EXISTS ${catalog}, ${tenant}`);
    } finally { await close(); }
  });
  await installOwnerIsolation(db);
  await db.query(`
    DROP TABLE ${table};
    DROP FUNCTION ${s}.guard_alignment_successor();
    DELETE FROM ${s}.schema_migrations WHERE id='solution-alignment-runtime-successors';
    CREATE ROLE ${catalog} NOLOGIN BYPASSRLS;
    CREATE ROLE ${tenant} NOLOGIN NOSUPERUSER NOBYPASSRLS;
    GRANT USAGE ON SCHEMA ${s} TO ${catalog}, ${tenant};
    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${s} TO ${catalog}, ${tenant};
  `);
  const migration = await upgradePublicationStorage(db, { mode: 'online' });
  assert.ok(migration.applied.includes('solution-alignment-runtime-successors'));
  const grants = await db.query(`SELECT has_table_privilege($1,$3,'INSERT') AS append,
    has_table_privilege($1,$3,'UPDATE,DELETE,TRUNCATE') AS mutate, has_table_privilege($2,$3,'SELECT') AS read,
    has_table_privilege($2,$3,'INSERT') AS tenant_append`, [catalog, tenant, table]);
  assert.deepEqual(grants.rows, [{ append: true, mutate: false, read: true, tenant_append: false }]);
  const append = (role: string) => db.transaction(async tx => {
    await db.query(`SET LOCAL ROLE ${role}`, [], tx);
    // Exercise the statement trigger without manufacturing a false receipt.
    await db.query(`INSERT INTO ${table} SELECT * FROM ${table} WHERE false`, [], tx);
  });
  await append(catalog);
  await db.query(`GRANT INSERT ON ALL TABLES IN SCHEMA ${s} TO ${tenant}`);
  await assert.rejects(append(tenant), /Only the trusted catalog/);
  const again = await upgradePublicationStorage(db, { mode: 'online' });
  assert.ok(again.skipped.includes('solution-alignment-runtime-successors'));
});

test('guarded Solution advances only the reviewed, untouched single-object dwell queue atomically', async t => {
  const { f: { db, schema: s }, reader, meta, access, runtime, options, original, item, sdk, prepared, getEvidence }
    = await guardedUpgrade(t, true);
  const installer = new SolutionInstaller(db, options);
  const target = await meta.get(prepared.preparedRelease);
  assert.notDeepEqual(original.bindings, target.bindings);
  const { installationId, evaluationEvidenceIds } = await getEvidence(prepared);
  const process = { type: 'OrganizationStateLog', to: 'pending', dwellSeconds: 3600 };
  const ruleId = randomUUID();
  const effect = { action: 'CheckDwell', input: { item: { object: true } } };
  await db.query(`INSERT INTO ${s}.object_rules(id,owner,ontology,name,body,revision,enabled)
    VALUES ($1,$2,$3,'Deferred',$4,1,true)`, [ruleId, owner.owner, id, { process, effect }]);
  const ids = [randomUUID(), randomUUID()];
  const retried = randomUUID();
  for (const [index, run] of [...ids, retried].entries()) {
    const trigger = { ruleId, revision: 1, process, sequence: String(index + 1) };
    await db.query(`INSERT INTO ${s}.workflow_runs(id,owner,ontology,release,request_id,digest,body,object_ref,scopes,process_trigger,available_at)
      VALUES ($1,$2,$3,$4,'process-rule:'||$5,$5,$6,$7,'[]',$8,now()+interval '1 hour')`,
    [run, owner.owner, id, original.release, digest(trigger), { name: 'Deferred', steps: [{ name: 'Action', ...effect }] }, item, trigger]);
  }
  await db.query(`INSERT INTO ${s}.workflow_runs(id,owner,ontology,release,request_id,digest,body,object_ref,scopes,state)
    VALUES ($1,$2,$3,$4,'waiting',$5,$6,$7,'[]','waiting-approval')`,
  [randomUUID(), owner.owner, id, original.release, digest('waiting'), { steps: [], proposal: { allowedActions: ['CheckDwell'] } }, item]);
  const queue = async () => (await reader.query(`SELECT * FROM ${s}.workflow_runs ORDER BY id`)).rows;
  await db.query(`UPDATE ${s}.workflow_runs SET state='failed',attempts=3,error='initial failure',updated_at=now() WHERE id=$1`, [retried]);
  const snapshot = () => reader.transaction(async tx => {
    await reader.query("SET LOCAL TIME ZONE 'UTC'", [], tx);
    return (await reader.query<{ id: string; sha256: string }>(`SELECT w.id,
      encode(sha256(convert_to(to_jsonb(w)::text,'UTF8')),'hex') AS sha256
      FROM ${s}.workflow_runs w WHERE w.ontology=$1 AND state='pending' ORDER BY w.id`, [id], tx)).rows;
  });
  let calls = 0;
  const review: ReviewedDwellContinuity = {
    installationId, baseRelease: original.release, targetRelease: target.release, runs: await snapshot(),
    async verifyDependency(dep) {
      calls++;
      assert.deepEqual(dep, { baseRelease: original.release, targetRelease: target.release, action: effect.action,
        functionName: 'Advance', objectType: item.type, binding: original.bindings.functions.Advance });
      return true;
    },
  };
  const activate = (proof = review) => installer.activateUpgrade(access, meta, runtime, access, installationId, evaluationEvidenceIds, proof);
  const blocked = /Reviewed dwell/;
  // Native retry clears attempts and errors before the first step has written a receipt.
  await sdk.service('retry_workflow', { id: retried });
  assert.deepEqual((await reader.query(`SELECT state,attempts,error,updated_at<>created_at AS touched FROM ${s}.workflow_runs WHERE id=$1`,
    [retried])).rows, [{ state: 'pending', attempts: 0, error: null, touched: true }]);
  const refreshed = await snapshot();
  assert.ok(refreshed.some(run => run.id === retried));
  await assert.rejects(activate({ ...review, runs: refreshed }), blocked);
  assert.equal(calls, 0);
  await sdk.service('cancel_workflow', { id: retried });
  const before = await queue();
  await assert.rejects(sdk.activateSolutionUpgrade({ installationId, evaluationEvidenceIds }), withStatus(409, /unfinished workflows/));
  await assert.rejects(activate({ ...review, targetRelease: original.release }), blocked);
  await assert.rejects(activate({ ...review, runs: review.runs.slice(1) }), blocked);
  await assert.rejects(activate({ ...review, runs: [review.runs[0]!, review.runs[0]!] }), blocked);
  const drift = (document: OntologyDocument, bindings = target.bindings) => {
    const changed = new PublishedOntology(document, target.release, target.projection, target.runtimeId, bindings);
    return assert.rejects(db.transaction(tx => advanceReviewedDwellQueue(db, tx, original, changed, review)), blocked);
  };
  await drift(target.document, { ...target.bindings, functions: { ...target.bindings.functions, Advance: digest('changed') } });
  const changed = structuredClone(target.document);
  changed.actionTypes[0]!.description = 'Different action';
  await drift(changed);
  const other = structuredClone(target.document);
  other.objectTypes[0]!.description = 'Different object';
  await drift(other);
  await reader.transaction(async tx => {
    await reader.query(`SELECT 1 FROM ${s}.workflow_runs WHERE id=$1 FOR UPDATE`, [ids[0]], tx);
    await assert.rejects(activate(), error => (error as { code?: string }).code === '55P03' || blocked.test(String(error)));
  });
  await db.query(`UPDATE ${s}.workflow_runs SET attempts=1 WHERE id=$1`, [ids[0]]);
  await assert.rejects(activate({ ...review, runs: await snapshot() }), blocked);
  await db.query(`UPDATE ${s}.workflow_runs SET attempts=0,available_at=available_at+interval '1 second' WHERE id=$1`, [ids[0]]);
  await assert.rejects(activate(), blocked);
  await db.query(`UPDATE ${s}.workflow_runs SET available_at=available_at-interval '1 second' WHERE id=$1`, [ids[0]]);
  await db.query(`INSERT INTO ${s}.workflow_steps(run_id,position,action,input,requirements,request_id)
    VALUES ($1,0,'CheckDwell','{}','[]','frozen')`, [ids[1]]);
  await assert.rejects(activate(), blocked);
  await db.query(`DELETE FROM ${s}.workflow_steps WHERE run_id=$1`, [ids[1]]);
  await db.query(`UPDATE ${s}.object_rules SET enabled=false WHERE id=$1`, [ruleId]);
  await assert.rejects(activate(), blocked);
  await db.query(`UPDATE ${s}.object_rules SET enabled=true WHERE id=$1`, [ruleId]);
  await assert.rejects(activate({ ...review, verifyDependency: async () => false }), blocked);
  assert.equal(calls, 0);
  // Fail after the queue write, at the installation commit boundary.
  await db.query(`ALTER TABLE ${s}.solution_installations ADD CONSTRAINT fault
    CHECK (id <> '${installationId}' OR state <> 'installed')`);
  await assert.rejects(activate(), /fault/);
  assert.equal(calls, 1);
  assert.deepEqual(await queue(), before);
  assert.equal((await meta.active()).release, original.release);
  await db.query(`ALTER TABLE ${s}.solution_installations DROP CONSTRAINT fault`);
  const result = await activate();
  assert.equal(calls, 2);
  assert.equal(result.installation.state, 'installed');
  assert.equal((await meta.active()).release, target.release);
  assert.deepEqual(await queue(), before.map(row => row.state === 'pending' ? { ...row, release: target.release } : row));
});

test('signed resident alignment follows an exact live chain without consuming a prepared migration', async t => {
  const f = await fixture();
  t.after(f.close);
  const { db, schema: s, capabilities } = f;
  const table = s + '.solution_alignment_successors';
  await db.query(`ALTER TABLE ${table} DROP CONSTRAINT alignment_successor_kind,
    ALTER COLUMN prepared_id SET NOT NULL;
    DELETE FROM ${s}.schema_migrations WHERE id IN ('solution-resident-alignment-v1','pipeline-input-verification-v1')`);
  assert.deepEqual((await upgradeResidentAlignmentStorage(db)).applied, ['solution-resident-alignment-v1']);
  assert.deepEqual((await upgradeResidentAlignmentStorage(db)).skipped, ['solution-resident-alignment-v1']);
  assert.equal((await db.query(`SELECT 1 FROM ${s}.schema_migrations WHERE id='pipeline-input-verification-v1'`)).rowCount, 0);
  const meta = new Metadata(db, id);
  const storage = await mkdtemp(join(tmpdir(), 'resident-successor-'));
  t.after(() => rm(storage, { recursive: true, force: true }));
  const installer = new SolutionInstaller(db, { dataConnections: { allowedInputRoots: [], snapshotStorageRoot: storage } });
  const resident = definition('0.8.1');
  await setGrants(db, owner.owner, [
    ...businessGrants(new Ontology(resident)), { resource: id, permission: 'edit_definition' },
    { resource: id, permission: 'manage_definition' },
  ]);
  const access = await Access.load(db, owner);
  const { installation: anchor } = await installer.install(access, meta, capabilities, access, sealed(definition('0.7.2')), overlay);
  const live = await meta.publish(resident, capabilities, access);
  const original = {
    installationId: anchor.id, expectedInstallationRelease: anchor.ontologyRelease, expectedLiveRelease: live.release,
    expectedLiveRuntimeId: live.runtimeId, package: sealed(resident), overlay,
  };
  const aligned = await installer.alignInstallation(access, meta, capabilities, access, original);
  const upgraded = definition('0.8.3');
  const via = await meta.publish(upgraded, capabilities, access);
  db.setOntologyRuntimeId(id, digest('new runtime'));
  const next = await meta.publish(upgraded, capabilities, access);
  const ext = { installationId: randomUUID(), release: via.release, version: '0.4.2', customerId: 'extension-customer',
    solutionId: 'search-extension', packageDigest: digest('ext'), solutionConfigDigest: digest('config'), overlayDigest: digest('overlay') };
  await db.query(`INSERT INTO ${s}.solution_installations
    (id,owner,ontology,customer_id,solution_id,solution_version,package_digest,solution_config_digest,overlay_digest,ontology_release,state,installed_by)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'installed',$2)`,
    [ext.installationId,owner.owner,id,ext.customerId,ext.solutionId,ext.version,ext.packageDigest,ext.solutionConfigDigest,ext.overlayDigest,ext.release]);
  const input = {
    ...original, actor: access.actorOwner, owner: owner.owner, ontology: id, package: sealed(upgraded),
    expectedInstallationBundleDigest: anchor.bundleDigest!, expectedLiveRelease: next.release, expectedLiveRuntimeId: next.runtimeId,
    expectedAlignmentRelease: aligned.ontologyRelease, expectedAlignmentBundleDigest: aligned.bundleDigest,
    expectedAlignmentReceiptDigest: digest(aligned), expectedReleaseChain: [live.release, via.release, next.release],
    expectedExtensions: [ext], archiveDigest: digest('signed release'), changeRequestId: randomUUID(), planDigest: digest('signed plan'),
    reason: 'verify exact resident alignment',
  };
  const proof = (raw: typeof input) => ({ changeRequestId: raw.changeRequestId, planDigest: raw.planDigest,
    inputDigest: digest(raw), requestedBy: 'local-operator', approvedBy: 'local-operator',
    expiresAt: new Date(Date.now() + 60_000).toISOString() });
  const approval = proof(input);
  const apply = (raw = input, verify = async () => approval) =>
    installer.alignResidentSuccessor(access, meta, capabilities, access, raw, verify);
  await assert.rejects(apply({ ...input, actor: other.owner }), /identity/);
  await assert.rejects(apply({ ...input, ontology: 'Other' }), /identity/);
  await assert.rejects(apply({ ...input, expectedInstallationBundleDigest: digest('wrong') }), /anchor/);
  await assert.rejects(apply({ ...input, expectedAlignmentReceiptDigest: digest('wrong') }), /previous/);
  await assert.rejects(apply({ ...input, expectedLiveRuntimeId: digest('wrong') }), /runtime/);
  await assert.rejects(apply({ ...input, expectedReleaseChain: [live.release,next.release] }), /chain/);
  await assert.rejects(apply({ ...input, expectedExtensions: [] }), /extension/);
  await assert.rejects(apply({ ...input, package: sealed(resident) }), /definition/);
  await assert.rejects(apply({ ...input, archiveDigest: digest('other') }), /authorization/);
  await assert.rejects(apply(input, async () => ({ ...approval, expiresAt: new Date(0).toISOString() })), /authorization/);
  await db.query(`UPDATE ${s}.solution_installations SET state='upgrade_prepared' WHERE id=$1`, [ext.installationId]);
  await assert.rejects(apply(), /Pending/);
  await db.query(`UPDATE ${s}.solution_installations SET state='installed', bundle_digest=$2 WHERE id=$1`,
    [ext.installationId,anchor.bundleDigest]);
  await assert.rejects(apply(), /claim/);
  await db.query(`UPDATE ${s}.solution_installations SET bundle_digest=NULL WHERE id=$1`, [ext.installationId]);
  let checks = 0;
  const bundles = () => db.query(`SELECT bundle_digest FROM ${s}.candidate_bundles ORDER BY 1`).then(r => r.rows);
  const before = await bundles();
  await assert.rejects(apply(input, async () => ++checks === 1 ? approval : { ...approval, approvedBy: 'different' }), /changed/);
  assert.deepEqual(await bundles(), before);
  assert.deepEqual(await installer.getAlignment(access, meta, anchor.id), aligned);
  checks = 0;
  const run = () => apply(input, async () => { checks++; return approval; });
  const results = await Promise.all([run(),run()]);
  assert.deepEqual(results.map(r => r.idempotent).sort(), [false,true]);
  assert.equal(checks, 2);
  const updated = results[0]!.alignment;
  assert.deepEqual(await installer.getAlignment(access, meta, anchor.id), updated);
  assert.equal(updated.version, '0.8.3');
  assert.equal(updated.ontologyRelease, next.release);
  assert.equal(updated.originalRelease, anchor.ontologyRelease);
  await assert.rejects(apply({ ...input, reason: 'different' }), /consumed/);
  db.setOntologyRuntimeId(id, via.runtimeId);
  const reverse = await meta.publish(upgraded, capabilities, access);
  assert.notEqual(reverse.release, via.release);
  const rollback = { ...input, expectedAlignmentRelease: next.release, expectedAlignmentBundleDigest: updated.bundleDigest,
    expectedAlignmentReceiptDigest: digest(updated), expectedLiveRelease: reverse.release, expectedLiveRuntimeId: reverse.runtimeId,
    expectedReleaseChain: [next.release,reverse.release], changeRequestId: randomUUID(), planDigest: digest('reverse') };
  await assert.rejects(apply({ ...rollback, expectedExtensions: [] }), /extension/);
  await assert.rejects(apply({ ...rollback, expectedExtensions: [{...ext, version: '0.4.3'}] }), /extension/);
  const approval2 = proof(rollback);
  const reverted = await apply(rollback, async () => approval2);
  assert.equal(reverted.alignment.runtimeId, via.runtimeId);
  assert.deepEqual(await installer.getAlignment(access, meta, anchor.id), reverted.alignment);
  assert.deepEqual(await installer.getInstallation(access, anchor.id), anchor);
  assert.deepEqual((await db.query(`SELECT receipt FROM ${s}.solution_installation_alignments`)).rows, [{ receipt: aligned }]);
  assert.equal((await db.query(`SELECT 1 FROM ${table} WHERE prepared_id IS NULL`)).rowCount, 2);
  await assert.rejects(db.query(`DELETE FROM ${table}`), /append-only/);
});
