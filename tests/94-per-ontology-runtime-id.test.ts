import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { readConfig } from '../packages/core/config.js';
import { digest } from '../packages/core/identity.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { CandidateBundles } from '../packages/runtime/candidate-bundles.js';
import {
  computeOntologyRuntimeId,
  computeOntologyRuntimeIds,
  Database,
  resolveRuntimeId,
  type OntologyRuntimeIdsInput,
} from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import type { InstalledRuntime, Installation } from '../packages/runtime/installation.js';
import { implementationDigest } from '../packages/runtime/implementation.js';
import { Metadata, type Bindings } from '../packages/runtime/metadata.js';
import { openInstallation } from '../packages/runtime/open-installation.js';
import { Ontology } from '../packages/ontology/model.js';
import { createHostApp } from '../apps/gateway/host.js';

const DEV_TOKEN = 'dev-token-per-ontology-runtime-id-test-0123456789';
const OWNER = 'per-ontology-owner';
const PUBLISHER_PRINCIPAL = { owner: 'publisher', scopes: ['ontology:read', 'ontology:write'] as const };
const CLIENT_PRINCIPAL = {
  owner: OWNER,
  scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] as const,
};

const CORE_V1 = '1'.repeat(64);
const CORE_V2 = '2'.repeat(64);
const PRIMARY_IMPL_V1 = 'a'.repeat(64);
const PRIMARY_IMPL_V2 = 'b'.repeat(64);
const SECONDARY_IMPL_V1 = 'c'.repeat(64);
const SECONDARY_IMPL_V2 = 'd'.repeat(64);

function makeOntologyDoc(id: string): OntologyDocument {
  return {
    id,
    version: '1.0.0',
    objectTypes: [
      {
        apiName: 'Item',
        displayName: 'Item',
        description: `${id} item`,
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    functionTypes: [
      {
        apiName: 'Echo',
        description: `Non-versioned echo function for ${id}`,
        parameters: {
          type: 'object',
          properties: { message: { type: 'string' } },
          required: ['message'],
          additionalProperties: false,
        },
        returns: {
          type: 'object',
          properties: { echoed: { type: 'string' } },
          required: ['echoed'],
          additionalProperties: false,
        },
      },
    ],
    actionTypes: [
      {
        apiName: 'CreateItem',
        description: `Create item in ${id}`,
        parameters: {
          type: 'object',
          properties: {
            id: { type: 'string' },
            name: { type: 'string' },
          },
          required: ['id', 'name'],
          additionalProperties: false,
        },
        objectParameters: {},
        submissionCriteria: [],
        rules: [
          {
            op: 'createObject',
            object: { type: 'Item', id: { parameter: 'id' } },
            properties: {
              id: { parameter: 'id' },
              name: { parameter: 'name' },
            },
          },
        ],
        result: { type: 'Item', id: { parameter: 'id' } },
      },
      {
        apiName: 'RenameItem',
        description: `Rename item in ${id}`,
        parameters: {
          type: 'object',
          properties: {
            item: { type: 'object', properties: { type: { const: 'Item' }, id: { type: 'string' } }, required: ['type', 'id'], additionalProperties: false },
            name: { type: 'string' },
            expectedRevision: { type: 'integer' },
          },
          required: ['item', 'name', 'expectedRevision'],
          additionalProperties: false,
        },
        objectParameters: { item: 'Item' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'item' },
            expectedRevision: { parameter: 'expectedRevision' },
            properties: {
              name: { parameter: 'name' },
            },
          },
        ],
        result: { type: 'Item', id: { parameter: 'item', path: ['id'] } },
      },
    ],
    dataSources: [],
  };
}

function makeCapabilities(db: Database, docs: readonly OntologyDocument[]): InstalledRuntime {
  const functionTypes = docs.flatMap(doc => doc.functionTypes);
  const uniqueFunctions = [...new Map(functionTypes.map(fn => [fn.apiName, fn])).values()];
  const handlers = new Map([
    ['Echo', async (input: Record<string, unknown>) => ({ echoed: String(input.message ?? '') })],
  ]);
  const assembled = assembleRuntime(db, uniqueFunctions, handlers);
  return {
    ...assembled,
    evaluateRelease: () => ({
      policy: 'strict-eval',
      checks: [{ name: 'runtime-contract', passed: true }],
    }),
    projectTaskResult: result => result,
  };
}

async function startHostServer(
  db: Database,
  capabilities: InstalledRuntime,
  primaryOntologyId: string,
  extraOptions?: { ontologyRuntimeIds?: OntologyRuntimeIdsInput },
) {
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    PUBLIC_URL: 'http://127.0.0.1',
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: DEV_TOKEN,
  });
  const host = createHostApp(
    config,
    db,
    capabilities,
    primaryOntologyId,
    async token => {
      assert.equal(token, DEV_TOKEN);
      return { ...CLIENT_PRINCIPAL };
    },
    undefined,
    { licenseGate: false, warmKernel: false, ...extraOptions },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const close = () => new Promise<void>(resolve => server.close(() => resolve()));
  const requestJson = async (path: string, body?: unknown) => {
    const res = await fetch(`${baseUrl}${path}`, {
      method: body === undefined ? 'GET' : 'POST',
      headers: {
        host: '127.0.0.1',
        ...(body === undefined ? {} : { 'content-type': 'application/json' }),
        authorization: `Bearer ${DEV_TOKEN}`,
      },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    const text = await res.text();
    let json: Record<string, unknown> = {};
    try {
      json = JSON.parse(text) as Record<string, unknown>;
    } catch {
      json = { raw: text };
    }
    return { status: res.status, json };
  };
  return { host, baseUrl, close, requestJson };
}

async function prepareAttestAndActivate(
  db: Database,
  metadata: Metadata,
  doc: OntologyDocument,
  bindings: Bindings,
  publisher: Access,
  requireBundleGate: boolean,
) {
  const prepared = await metadata.prepare(doc, bindings, publisher);
  if (requireBundleGate) {
    // Verify fail-closed before attestation when bundle policy is active.
    await assert.rejects(
      () => metadata.activate(prepared.release, bindings, publisher),
      /Bundle evaluation gate blocked activation/,
    );
    const bundles = new CandidateBundles(db);
    const bundle = await bundles.create(publisher, prepared, {
      name: `${doc.id}-${prepared.release.slice(0, 8)}`,
      ontologyRelease: prepared.release,
    });
    const evalRes = await bundles.recordEvaluation(publisher, prepared, {
      bundleDigest: bundle.bundleDigest,
      policy: 'runtime_attestation',
      evaluatorKind: 'static_check',
      passed: true,
      checks: [{ name: 'contract_ok', passed: true }],
    });
    assert.equal(evalRes.bundleState, 'approved');
  }
  return metadata.activate(prepared.release, bindings, publisher);
}

test('computeOntologyRuntimeId, computeOntologyRuntimeIds, resolveRuntimeId, and Database runtimeId map API', async () => {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const schema = 'eigos_rtid_unit_' + randomUUID().replaceAll('-', '');

  const primaryRtid1 = computeOntologyRuntimeId(CORE_V1, PRIMARY_IMPL_V1);
  const primaryRtid2 = computeOntologyRuntimeId(CORE_V1, PRIMARY_IMPL_V2);
  const secondaryRtid1 = computeOntologyRuntimeId(CORE_V1, SECONDARY_IMPL_V1);
  const secondaryRtidCore2 = computeOntologyRuntimeId(CORE_V2, SECONDARY_IMPL_V1);

  assert.equal(primaryRtid1, digest([CORE_V1, PRIMARY_IMPL_V1]));
  assert.equal(computeOntologyRuntimeId(CORE_V1, null), digest([CORE_V1, null]));
  assert.notEqual(primaryRtid1, primaryRtid2);
  assert.notEqual(primaryRtid1, secondaryRtid1);
  assert.notEqual(secondaryRtid1, secondaryRtidCore2);

  const computedMap = computeOntologyRuntimeIds(CORE_V1, {
    Primary: PRIMARY_IMPL_V1,
    Secondary: SECONDARY_IMPL_V1,
    DeclarativeOnly: null,
  });
  assert.deepEqual(computedMap, {
    Primary: primaryRtid1,
    Secondary: secondaryRtid1,
    DeclarativeOnly: digest([CORE_V1, null]),
  });

  // 1. Construct Database with { engineCoreDigest, implementationDigests, ontologyRuntimeIds }
  const explicitOverride = 'f'.repeat(64);
  const db = new Database(url, schema, primaryRtid1, undefined, false, false, 'strong', {
    engineCoreDigest: CORE_V1,
    implementationDigests: {
      Primary: PRIMARY_IMPL_V1,
      Secondary: SECONDARY_IMPL_V1,
    },
    ontologyRuntimeIds: {
      CustomOverride: explicitOverride,
    },
  });
  try {
    assert.equal(resolveRuntimeId(db, 'Primary'), primaryRtid1);
    assert.equal(resolveRuntimeId(db, 'Secondary'), secondaryRtid1);
    assert.equal(resolveRuntimeId(db, 'CustomOverride'), explicitOverride);
    assert.equal(resolveRuntimeId(db, 'UnconfiguredOntology'), primaryRtid1, 'Unconfigured ontology falls back to db.runtimeId');
    assert.equal(resolveRuntimeId(db), primaryRtid1);
    assert.equal(db.runtimeIdForOntology('Secondary'), secondaryRtid1);

    // Defensive snapshot: mutating returned Map must not mutate internal state.
    const snapshot = db.ontologyRuntimeIds as Map<string, string>;
    snapshot.set('Secondary', 'tampered');
    assert.equal(db.runtimeIdForOntology('Secondary'), secondaryRtid1);

    // Imperative registration APIs
    const registered = db.setOntologyImplementationDigest('Tertiary', SECONDARY_IMPL_V2, CORE_V1);
    assert.equal(registered, computeOntologyRuntimeId(CORE_V1, SECONDARY_IMPL_V2));
    assert.equal(resolveRuntimeId(db, 'Tertiary'), registered);

    // Fail-closed validation on invalid inputs
    assert.throws(() => computeOntologyRuntimeId('', PRIMARY_IMPL_V1), /Engine core digest/);
    assert.throws(() => computeOntologyRuntimeId(CORE_V1, '   '), /implementation digest/);
    assert.throws(() => db.setOntologyRuntimeId('', 'abc'), /Ontology ID/);
    assert.throws(() => db.setOntologyRuntimeId('ValidOnt', '   '), /Runtime ID/);
  } finally {
    await db.close();
  }

  // 2. Plain Record & Map constructor inputs
  const dbFromRecord = new Database(url, schema, primaryRtid1, undefined, false, false, 'strong', {
    Secondary: secondaryRtid1,
  });
  try {
    assert.equal(resolveRuntimeId(dbFromRecord, 'Primary'), primaryRtid1);
    assert.equal(resolveRuntimeId(dbFromRecord, 'Secondary'), secondaryRtid1);
  } finally {
    await dbFromRecord.close();
  }

  const dbFromMap = new Database(
    url,
    schema,
    primaryRtid1,
    undefined,
    false,
    false,
    'strong',
    new Map([['Secondary', secondaryRtid1]]),
  );
  try {
    assert.equal(resolveRuntimeId(dbFromMap, 'Secondary'), secondaryRtid1);
  } finally {
    await dbFromMap.close();
  }
});

test('co-hosted multi-ontology runtimeId isolation across HTTP actions, validate_action, functions, CandidateBundle, and /health', async () => {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const schema = 'eigos_rtid_multi_' + randomUUID().replaceAll('-', '');
  const primaryDoc = makeOntologyDoc('Primary');
  const secondaryDoc = makeOntologyDoc('Secondary');

  const openHost = async (coreDigest: string, primaryImpl: string, secondaryImpl: string) => {
    const primaryRtid = computeOntologyRuntimeId(coreDigest, primaryImpl);
    const secondaryRtid = computeOntologyRuntimeId(coreDigest, secondaryImpl);
    const db = new Database(url, schema, primaryRtid, undefined, false, false, 'strong', {
      engineCoreDigest: coreDigest,
      implementationDigests: {
        Primary: primaryImpl,
        Secondary: secondaryImpl,
      },
    });
    const capabilities = makeCapabilities(db, [primaryDoc, secondaryDoc]);
    const metadata = new Metadata(db, primaryDoc.id);
    const server = await startHostServer(db, capabilities, primaryDoc.id);
    return {
      db,
      capabilities,
      metadata,
      primaryRtid,
      secondaryRtid,
      requestJson: server.requestJson,
      close: async () => {
        await server.close();
        await db.close();
      },
    };
  };

  // Bootstrap schema & initial publish of Primary + Secondary under (CORE_V1, PRIMARY_IMPL_V1, SECONDARY_IMPL_V1).
  let host = await openHost(CORE_V1, PRIMARY_IMPL_V1, SECONDARY_IMPL_V1);
  try {
    await initializeDatabase(host.db);
    await setGrants(host.db, PUBLISHER_PRINCIPAL.owner, [
      { resource: 'Primary', permission: 'manage_definition' },
      { resource: 'Primary', permission: 'edit_definition' },
      { resource: 'Primary', permission: 'view_definition' },
      { resource: 'Secondary', permission: 'manage_definition' },
      { resource: 'Secondary', permission: 'edit_definition' },
      { resource: 'Secondary', permission: 'view_definition' },
    ]);
    const publisher = await Access.load(host.db, { ...PUBLISHER_PRINCIPAL });

    const primaryV1 = await prepareAttestAndActivate(host.db, host.metadata, primaryDoc, host.capabilities, publisher, false);
    const secondaryV1 = await prepareAttestAndActivate(host.db, host.metadata, secondaryDoc, host.capabilities, publisher, false);
    assert.equal(primaryV1.runtimeId, host.primaryRtid);
    assert.equal(secondaryV1.runtimeId, host.secondaryRtid);
    assert.notEqual(primaryV1.runtimeId, secondaryV1.runtimeId);

    // Enable BOTH D2 CandidateBundle policy AND release_evaluation_policy on BOTH ontologies.
    const bundles = new CandidateBundles(host.db);
    await bundles.setPolicy(publisher, primaryV1, {
      requiredPolicies: [{ policy: 'runtime_attestation', evaluatorKind: 'static_check' }],
    });
    await bundles.setPolicy(publisher, secondaryV1, {
      requiredPolicies: [{ policy: 'runtime_attestation', evaluatorKind: 'static_check' }],
    });
    await host.db.query(
      `INSERT INTO ${host.db.schema}.release_evaluation_policy(ontology, required_policy) VALUES ($1,$3),($2,$3)`,
      ['Primary', 'Secondary', 'strict-eval'],
    );

    // Grant business access to CLIENT_PRINCIPAL for both ontologies.
    await setGrants(host.db, OWNER, [...businessGrants(primaryV1), ...businessGrants(secondaryV1)]);

    // Baseline verification: /health + both ontologies 200 on validate_action, actions, batch, hot editObject, and functions.
    const health1 = await host.requestJson('/health');
    assert.equal(health1.status, 200);
    assert.equal(health1.json.implementationDigest, host.primaryRtid);
    assert.deepEqual(health1.json.ontologyRuntimeIds, {
      Primary: host.primaryRtid,
      Secondary: host.secondaryRtid,
    });

    const valPrimary1 = await host.requestJson('/ontology/services/validate_action', {
      _ontology: 'Primary',
      action: 'CreateItem',
      input: { id: 'p-1', name: 'Primary One' },
    });
    assert.equal(valPrimary1.status, 200);
    assert.equal(valPrimary1.json.valid, true);

    const actPrimary1 = await host.requestJson('/ontology/actions', {
      ontology: 'Primary',
      action: 'CreateItem',
      input: { id: 'p-1', name: 'Primary One' },
      requestId: 'req-p-1',
    });
    assert.equal(actPrimary1.status, 200);

    const valSecondary1 = await host.requestJson('/ontology/services/validate_action', {
      _ontology: 'Secondary',
      action: 'CreateItem',
      input: { id: 's-1', name: 'Secondary One' },
    });
    assert.equal(valSecondary1.status, 200);
    assert.equal(valSecondary1.json.valid, true);

    const actSecondary1 = await host.requestJson('/ontology/actions', {
      ontology: 'Secondary',
      action: 'CreateItem',
      input: { id: 's-1', name: 'Secondary One' },
      requestId: 'req-s-1',
    });
    assert.equal(actSecondary1.status, 200);

    const fnSecondary1 = await host.requestJson('/ontology/functions', {
      ontology: 'Secondary',
      function: 'Echo',
      input: { message: 'hello-s1' },
    });
    assert.equal(fnSecondary1.status, 200);
    assert.deepEqual(fnSecondary1.json, { echoed: 'hello-s1' });

    await host.close();

    // =========================================================================
    // INVARIANT 1: Primary impl changes (P1 -> P2); engine core & Secondary unchanged.
    // Primary MUST fail closed (409); Secondary MUST stay 200!
    // =========================================================================
    host = await openHost(CORE_V1, PRIMARY_IMPL_V2, SECONDARY_IMPL_V1);

    const healthPrimaryStale = await host.requestJson('/health');
    assert.equal(healthPrimaryStale.status, 409, 'Primary /health must fail closed when Primary impl changes');

    const valPrimaryStale = await host.requestJson('/ontology/services/validate_action', {
      _ontology: 'Primary',
      action: 'CreateItem',
      input: { id: 'p-2', name: 'Blocked' },
    });
    assert.equal(valPrimaryStale.status, 409);
    assert.match(String(valPrimaryStale.json.error), /Historical Actions are read-only/);

    const actPrimaryStale = await host.requestJson('/ontology/actions', {
      ontology: 'Primary',
      action: 'CreateItem',
      input: { id: 'p-2', name: 'Blocked' },
      requestId: 'req-p-2-blocked',
    });
    assert.equal(actPrimaryStale.status, 409);
    assert.match(String(actPrimaryStale.json.error), /Historical Actions are read-only/);

    const editPrimaryStale = await host.requestJson('/ontology/actions', {
      ontology: 'Primary',
      action: 'RenameItem',
      input: { item: { type: 'Item', id: 'p-1' }, name: 'Blocked Rename', expectedRevision: 1 },
      requestId: 'req-p-rename-blocked',
    });
    assert.equal(editPrimaryStale.status, 409);
    assert.match(String(editPrimaryStale.json.error), /Historical Actions are read-only/);

    const fnPrimaryStale = await host.requestJson('/ontology/functions', {
      ontology: 'Primary',
      function: 'Echo',
      input: { message: 'blocked' },
    });
    assert.equal(fnPrimaryStale.status, 409);
    assert.match(String(fnPrimaryStale.json.error), /Historical Function implementation is unavailable/);

    // Secondary stays 200 across validate_action, create action, hot editObject action, batch, and non-versioned function!
    const valSecondaryStillOk = await host.requestJson('/ontology/services/validate_action', {
      _ontology: 'Secondary',
      action: 'CreateItem',
      input: { id: 's-2', name: 'Secondary Two' },
    });
    assert.equal(valSecondaryStillOk.status, 200);
    assert.equal(valSecondaryStillOk.json.valid, true);

    const actSecondaryStillOk = await host.requestJson('/ontology/actions', {
      ontology: 'Secondary',
      action: 'CreateItem',
      input: { id: 's-2', name: 'Secondary Two' },
      requestId: 'req-s-2',
    });
    assert.equal(actSecondaryStillOk.status, 200);

    const editSecondaryStillOk = await host.requestJson('/ontology/actions', {
      ontology: 'Secondary',
      action: 'RenameItem',
      input: { item: { type: 'Item', id: 's-1' }, name: 'Secondary One Renamed', expectedRevision: 1 },
      requestId: 'req-s-1-rename',
    });
    assert.equal(editSecondaryStillOk.status, 200);

    const batchSecondaryStillOk = await host.requestJson('/ontology/services/apply_action_batch', {
      _ontology: 'Secondary',
      actions: [
        { action: 'CreateItem', input: { id: 's-3', name: 'Secondary Three' }, requestId: 'req-s-3-batch' },
      ],
    });
    assert.equal(batchSecondaryStillOk.status, 200);

    const fnSecondaryStillOk = await host.requestJson('/ontology/functions', {
      ontology: 'Secondary',
      function: 'Echo',
      input: { message: 'still-ok' },
    });
    assert.equal(fnSecondaryStillOk.status, 200);
    assert.deepEqual(fnSecondaryStillOk.json, { echoed: 'still-ok' });

    // Attest and activate Primary for (CORE_V1, PRIMARY_IMPL_V2); verify Primary recovers while Secondary remains untouched.
    const publisherP2 = await Access.load(host.db, { ...PUBLISHER_PRINCIPAL });
    const primaryV2 = await prepareAttestAndActivate(host.db, host.metadata, primaryDoc, host.capabilities, publisherP2, true);
    assert.equal(primaryV2.runtimeId, host.primaryRtid);

    const healthAfterPrimaryReactivation = await host.requestJson('/health');
    assert.equal(healthAfterPrimaryReactivation.status, 200);
    assert.equal(healthAfterPrimaryReactivation.json.implementationDigest, host.primaryRtid);
    assert.deepEqual(healthAfterPrimaryReactivation.json.ontologyRuntimeIds, {
      Primary: host.primaryRtid,
      Secondary: host.secondaryRtid,
    });

    const actPrimaryRecovered = await host.requestJson('/ontology/actions', {
      ontology: 'Primary',
      action: 'CreateItem',
      input: { id: 'p-2', name: 'Primary Two' },
      requestId: 'req-p-2-ok',
    });
    assert.equal(actPrimaryRecovered.status, 200);

    // Prepare & attest a Secondary candidate under (CORE_V1, SECONDARY_IMPL_V1), then upgrade Secondary impl to S2 before activating it.
    const staleSecondaryCandidate = await host.metadata.prepare(secondaryDoc, host.capabilities, publisherP2);
    const staleBundles = new CandidateBundles(host.db);
    const staleBundle = await staleBundles.create(publisherP2, staleSecondaryCandidate, {
      name: 'stale-secondary-before-s2',
      ontologyRelease: staleSecondaryCandidate.release,
    });
    await staleBundles.recordEvaluation(publisherP2, staleSecondaryCandidate, {
      bundleDigest: staleBundle.bundleDigest,
      policy: 'runtime_attestation',
      evaluatorKind: 'static_check',
      passed: true,
      checks: [{ name: 'contract_ok', passed: true }],
    });

    await host.close();

    // =========================================================================
    // INVARIANT 2: Secondary impl changes (S1 -> S2); engine core & Primary unchanged.
    // Secondary MUST fail closed (409); Primary MUST stay 200!
    // =========================================================================
    host = await openHost(CORE_V1, PRIMARY_IMPL_V2, SECONDARY_IMPL_V2);

    // Even a previously-attested CandidateBundle prepared under S1 MUST fail closed on activate under S2!
    const publisherS2Check = await Access.load(host.db, { ...PUBLISHER_PRINCIPAL });
    await assert.rejects(
      () => host.metadata.activate(staleSecondaryCandidate.release, host.capabilities, publisherS2Check),
      /The publication does not match this runtime implementation/,
    );

    const healthPrimaryStillOk = await host.requestJson('/health');
    assert.equal(healthPrimaryStillOk.status, 200);
    assert.deepEqual(healthPrimaryStillOk.json.ontologyRuntimeIds, {
      Primary: host.primaryRtid,
      Secondary: host.secondaryRtid,
    });

    const valPrimaryStillOk = await host.requestJson('/ontology/services/validate_action', {
      _ontology: 'Primary',
      action: 'CreateItem',
      input: { id: 'p-3', name: 'Primary Three' },
    });
    assert.equal(valPrimaryStillOk.status, 200);

    const actPrimaryStillOk = await host.requestJson('/ontology/actions', {
      ontology: 'Primary',
      action: 'CreateItem',
      input: { id: 'p-3', name: 'Primary Three' },
      requestId: 'req-p-3-ok',
    });
    assert.equal(actPrimaryStillOk.status, 200);

    const valSecondaryStale = await host.requestJson('/ontology/services/validate_action', {
      _ontology: 'Secondary',
      action: 'CreateItem',
      input: { id: 's-4', name: 'Blocked Secondary' },
    });
    assert.equal(valSecondaryStale.status, 409);
    assert.match(String(valSecondaryStale.json.error), /Historical Actions are read-only/);

    const actSecondaryStale = await host.requestJson('/ontology/actions', {
      ontology: 'Secondary',
      action: 'CreateItem',
      input: { id: 's-4', name: 'Blocked Secondary' },
      requestId: 'req-s-4-blocked',
    });
    assert.equal(actSecondaryStale.status, 409);
    assert.match(String(actSecondaryStale.json.error), /Historical Actions are read-only/);

    const fnSecondaryStale = await host.requestJson('/ontology/functions', {
      ontology: 'Secondary',
      function: 'Echo',
      input: { message: 'blocked-s2' },
    });
    assert.equal(fnSecondaryStale.status, 409);
    assert.match(String(fnSecondaryStale.json.error), /Historical Function implementation is unavailable/);

    // Attest and activate Secondary for (CORE_V1, SECONDARY_IMPL_V2).
    const publisherS2 = await Access.load(host.db, { ...PUBLISHER_PRINCIPAL });
    const secondaryV2 = await prepareAttestAndActivate(host.db, host.metadata, secondaryDoc, host.capabilities, publisherS2, true);
    assert.equal(secondaryV2.runtimeId, host.secondaryRtid);

    const actSecondaryRecovered = await host.requestJson('/ontology/actions', {
      ontology: 'Secondary',
      action: 'CreateItem',
      input: { id: 's-4', name: 'Secondary Four' },
      requestId: 'req-s-4-ok',
    });
    assert.equal(actSecondaryRecovered.status, 200);

    await host.close();

    // =========================================================================
    // INVARIANT 3: engineCoreDigest changes (CORE_V1 -> CORE_V2).
    // BOTH Primary AND Secondary MUST fail closed (409) until each is re-attested & activated!
    // =========================================================================
    host = await openHost(CORE_V2, PRIMARY_IMPL_V2, SECONDARY_IMPL_V2);

    assert.equal((await host.requestJson('/health')).status, 409);

    const valPrimaryCoreStale = await host.requestJson('/ontology/services/validate_action', {
      _ontology: 'Primary',
      action: 'CreateItem',
      input: { id: 'p-4', name: 'Core Blocked Primary' },
    });
    assert.equal(valPrimaryCoreStale.status, 409);
    assert.match(String(valPrimaryCoreStale.json.error), /Historical Actions are read-only/);

    const actPrimaryCoreStale = await host.requestJson('/ontology/actions', {
      ontology: 'Primary',
      action: 'CreateItem',
      input: { id: 'p-4', name: 'Core Blocked Primary' },
      requestId: 'req-p-4-blocked',
    });
    assert.equal(actPrimaryCoreStale.status, 409);

    const valSecondaryCoreStale = await host.requestJson('/ontology/services/validate_action', {
      _ontology: 'Secondary',
      action: 'CreateItem',
      input: { id: 's-5', name: 'Core Blocked Secondary' },
    });
    assert.equal(valSecondaryCoreStale.status, 409);
    assert.match(String(valSecondaryCoreStale.json.error), /Historical Actions are read-only/);

    const actSecondaryCoreStale = await host.requestJson('/ontology/actions', {
      ontology: 'Secondary',
      action: 'CreateItem',
      input: { id: 's-5', name: 'Core Blocked Secondary' },
      requestId: 'req-s-5-blocked',
    });
    assert.equal(actSecondaryCoreStale.status, 409);

    // Re-attest & activate Primary ONLY: Primary becomes 200, Secondary MUST stay 409!
    const publisherCore2 = await Access.load(host.db, { ...PUBLISHER_PRINCIPAL });
    await prepareAttestAndActivate(host.db, host.metadata, primaryDoc, host.capabilities, publisherCore2, true);

    assert.equal((await host.requestJson('/health')).status, 200);
    assert.equal(
      (await host.requestJson('/ontology/actions', {
        ontology: 'Primary',
        action: 'CreateItem',
        input: { id: 'p-4', name: 'Core2 Primary' },
        requestId: 'req-p-4-ok',
      })).status,
      200,
    );
    assert.equal(
      (await host.requestJson('/ontology/actions', {
        ontology: 'Secondary',
        action: 'CreateItem',
        input: { id: 's-5', name: 'Still Blocked Secondary' },
        requestId: 'req-s-5-still-blocked',
      })).status,
      409,
    );

    // Re-attest & activate Secondary: now BOTH are 200!
    await prepareAttestAndActivate(host.db, host.metadata, secondaryDoc, host.capabilities, publisherCore2, true);
    assert.equal(
      (await host.requestJson('/ontology/actions', {
        ontology: 'Secondary',
        action: 'CreateItem',
        input: { id: 's-5', name: 'Core2 Secondary' },
        requestId: 'req-s-5-ok',
      })).status,
      200,
    );
  } finally {
    try {
      await host.db.query(`DROP SCHEMA IF EXISTS ${host.db.schema} CASCADE`);
    } finally {
      await host.close();
    }
  }
});

test('single-ontology legacy host without per-ontology runtimeId map retains 100% identical db.runtimeId behavior', async () => {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const schema = 'eigos_rtid_legacy_' + randomUUID().replaceAll('-', '');
  const legacyDoc = makeOntologyDoc('LegacyApp');
  const legacyRtid1 = computeOntologyRuntimeId(CORE_V1, PRIMARY_IMPL_V1);
  const legacyRtid2 = computeOntologyRuntimeId(CORE_V1, PRIMARY_IMPL_V2);

  let db = new Database(url, schema, legacyRtid1);
  let server = await startHostServer(db, makeCapabilities(db, [legacyDoc]), legacyDoc.id);
  try {
    assert.equal(db.ontologyRuntimeIds.size, 0);
    assert.equal(resolveRuntimeId(db, 'LegacyApp'), legacyRtid1);

    await initializeDatabase(db);
    await setGrants(db, PUBLISHER_PRINCIPAL.owner, [
      { resource: 'LegacyApp', permission: 'manage_definition' },
      { resource: 'LegacyApp', permission: 'edit_definition' },
    ]);
    const publisher = await Access.load(db, { ...PUBLISHER_PRINCIPAL });
    const capabilities = makeCapabilities(db, [legacyDoc]);
    const metadata = new Metadata(db, legacyDoc.id);
    const live = await metadata.publish(legacyDoc, capabilities, publisher);
    assert.equal(live.runtimeId, legacyRtid1);
    await setGrants(db, OWNER, businessGrants(live));

    // /health omits ontologyRuntimeIds when no per-ontology map is configured (strict backward compatibility).
    const health = await server.requestJson('/health');
    assert.equal(health.status, 200);
    assert.equal(health.json.implementationDigest, legacyRtid1);
    assert.equal(Object.hasOwn(health.json, 'ontologyRuntimeIds'), false);

    assert.equal(
      (await server.requestJson('/ontology/services/validate_action', {
        _ontology: 'LegacyApp',
        action: 'CreateItem',
        input: { id: 'l-1', name: 'Legacy One' },
      })).status,
      200,
    );
    assert.equal(
      (await server.requestJson('/ontology/actions', {
        ontology: 'LegacyApp',
        action: 'CreateItem',
        input: { id: 'l-1', name: 'Legacy One' },
        requestId: 'req-l-1',
      })).status,
      200,
    );

    await server.close();
    await db.close();

    // Restart with a changed global db.runtimeId (still no per-ontology map): MUST fail closed with 409!
    db = new Database(url, schema, legacyRtid2);
    server = await startHostServer(db, makeCapabilities(db, [legacyDoc]), legacyDoc.id);

    assert.equal((await server.requestJson('/health')).status, 409);
    const staleVal = await server.requestJson('/ontology/services/validate_action', {
      _ontology: 'LegacyApp',
      action: 'CreateItem',
      input: { id: 'l-2', name: 'Blocked Legacy' },
    });
    assert.equal(staleVal.status, 409);
    assert.match(String(staleVal.json.error), /Historical Actions are read-only/);

    const staleAct = await server.requestJson('/ontology/actions', {
      ontology: 'LegacyApp',
      action: 'CreateItem',
      input: { id: 'l-2', name: 'Blocked Legacy' },
      requestId: 'req-l-2-blocked',
    });
    assert.equal(staleAct.status, 409);
    assert.match(String(staleAct.json.error), /Historical Actions are read-only/);
  } finally {
    try {
      await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`);
    } finally {
      await server.close();
      await db.close();
    }
  }
});

test('openInstallation extraInstallations and HostAppOptions.ontologyRuntimeIds register per-ontology runtimeIds', async () => {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const schema = 'eigos_rtid_open_' + randomUUID().replaceAll('-', '');
  const primaryDoc = makeOntologyDoc('OpenPrimary');
  const secondaryDoc = makeOntologyDoc('OpenSecondary');

  const makeFakeInstallation = (doc: OntologyDocument, implSha: string): Installation => ({
    model: new Ontology(doc),
    runtimeId: core => computeOntologyRuntimeId(core, implSha),
    assemble: db => makeCapabilities(db, [doc]),
    driver: () => ({ model: 'test', async run() { throw new Error('unused'); } }),
  });

  const prevDbUrl = process.env.DATABASE_URL;
  const prevSchema = process.env.FOUNDRY_PG_SCHEMA;
  process.env.DATABASE_URL = url;
  process.env.FOUNDRY_PG_SCHEMA = schema;
  const core = implementationDigest();
  let openedDb: Database | undefined;
  try {
    const opened = openInstallation(makeFakeInstallation(primaryDoc, PRIMARY_IMPL_V1), {
      extraInstallations: [makeFakeInstallation(secondaryDoc, SECONDARY_IMPL_V1)],
    });
    openedDb = opened.db;
    assert.equal(opened.db.runtimeId, computeOntologyRuntimeId(core, PRIMARY_IMPL_V1));
    assert.equal(resolveRuntimeId(opened.db, 'OpenPrimary'), computeOntologyRuntimeId(core, PRIMARY_IMPL_V1));
    assert.equal(resolveRuntimeId(opened.db, 'OpenSecondary'), computeOntologyRuntimeId(core, SECONDARY_IMPL_V1));
  } finally {
    if (prevDbUrl === undefined) delete process.env.DATABASE_URL;
    else process.env.DATABASE_URL = prevDbUrl;
    if (prevSchema === undefined) delete process.env.FOUNDRY_PG_SCHEMA;
    else process.env.FOUNDRY_PG_SCHEMA = prevSchema;
    await openedDb?.close();
  }

  // HostAppOptions.ontologyRuntimeIds registers per-ontology runtimeIds on an existing db and surfaces them on /health.
  const db = new Database(url, schema, computeOntologyRuntimeId(CORE_V1, PRIMARY_IMPL_V1));
  const capabilities = makeCapabilities(db, [primaryDoc, secondaryDoc]);
  const hostServer = await startHostServer(db, capabilities, primaryDoc.id, {
    ontologyRuntimeIds: {
      engineCoreDigest: CORE_V1,
      implementationDigests: {
        OpenSecondary: SECONDARY_IMPL_V1,
      },
    },
  });
  try {
    await initializeDatabase(db);
    await setGrants(db, PUBLISHER_PRINCIPAL.owner, [
      { resource: 'OpenPrimary', permission: 'manage_definition' },
      { resource: 'OpenPrimary', permission: 'edit_definition' },
    ]);
    const publisher = await Access.load(db, { ...PUBLISHER_PRINCIPAL });
    await new Metadata(db, primaryDoc.id).publish(primaryDoc, capabilities, publisher);

    const health = await hostServer.requestJson('/health');
    assert.equal(health.status, 200);
    assert.equal(health.json.implementationDigest, computeOntologyRuntimeId(CORE_V1, PRIMARY_IMPL_V1));
    assert.deepEqual(health.json.ontologyRuntimeIds, {
      OpenPrimary: computeOntologyRuntimeId(CORE_V1, PRIMARY_IMPL_V1),
      OpenSecondary: computeOntologyRuntimeId(CORE_V1, SECONDARY_IMPL_V1),
    });
  } finally {
    try {
      await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`);
    } finally {
      await hostServer.close();
      await db.close();
    }
  }
});
