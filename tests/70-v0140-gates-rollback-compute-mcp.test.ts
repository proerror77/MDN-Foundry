import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { Conflict, digest, InvalidInput, type Principal } from '../packages/core/identity.js';
import { buildMdnRid } from '../packages/core/rid.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { CandidateBundles } from '../packages/runtime/candidate-bundles.js';
import type { ComponentFunctions } from '../packages/runtime/component-functions.js';
import {
  ComponentPackageApplier,
  createFunctionPackageManifest,
  createOverlayPackageManifest,
  listAppliedComponentPackages,
  verifyOverlayPackageManifest,
} from '../packages/runtime/component-packages.js';
import { ComputeRegistry } from '../packages/runtime/compute-registry.js';
import { connectionSecretResource, DataConnections, type DataConnectionOptions } from '../packages/runtime/data-connections.js';
import type { Database } from '../packages/runtime/database.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { ProviderBudgetExceeded, ProviderResilience } from '../packages/runtime/provider-budgets.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import { fixture } from './platform-fixture.js';

const emptyBindings = {
  describe: () => ({ functions: { ReadOrders: 'v1' }, sources: {} }),
};

function overlayGateOntology(version = '1'): OntologyDocument {
  return {
    id: 'GateRollbackOps',
    version,
    objectTypes: [
      {
        apiName: 'OrderRecord',
        displayName: 'Order Record',
        description: 'Customer order record',
        primaryKey: 'id',
        titleProperty: 'code',
        properties: {
          id: { description: 'Order ID', schema: { type: 'string' }, required: true },
          code: { description: 'Order code', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    functionTypes: [
      {
        apiName: 'ReadOrders',
        description: 'Read external orders feed',
        source: 'OrdersFeed',
        parameters: { type: 'object', properties: {}, additionalProperties: false },
        returns: { type: 'array', items: { type: 'object' } },
      },
    ],
    actionTypes: [],
    dataSources: [
      {
        apiName: 'OrdersFeed',
        objectType: 'OrderRecord',
        function: 'ReadOrders',
        properties: { id: 'id', code: 'code' },
      },
    ],
  };
}

function mcpComputeOntology(version = '1'): OntologyDocument {
  return {
    id: 'ComputeMcpOps',
    version,
    objectTypes: [
      {
        apiName: 'Claim',
        displayName: 'Claim',
        description: 'Insurance claim under review',
        primaryKey: 'id',
        titleProperty: 'claimNo',
        properties: {
          id: { description: 'Claim ID', schema: { type: 'string' }, required: true },
          claimNo: { description: 'Claim number', schema: { type: 'string' }, required: true },
          amount: { description: 'Claim amount', schema: { type: 'number' }, required: true },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    functionTypes: [
      {
        apiName: 'ScoreFwaRisk',
        description: 'Score claim fraud risk via registered compute model',
        parameters: { type: 'object', properties: { claimId: { type: 'string' } }, required: ['claimId'] },
        returns: { type: 'object' },
        dependencies: { objectTypes: ['Claim'] },
      },
      {
        apiName: 'FlagSuspiciousClaim',
        description: 'Edit function that flags a suspicious claim',
        parameters: { type: 'object', properties: { claimId: { type: 'string' } }, required: ['claimId'] },
        returns: { type: 'object' },
        edits: true,
        dependencies: { functions: ['ScoreFwaRisk'] },
      },
    ],
    actionTypes: [
      {
        apiName: 'EscalateClaim',
        description: 'Escalate suspicious claim to SIU',
        parameters: { type: 'object', properties: { claim: { type: 'string' } }, required: ['claim'] },
        objectParameters: { claim: 'Claim' },
        function: 'FlagSuspiciousClaim',
        submissionCriteria: [],
      },
    ],
    dataSources: [],
    agentProfiles: [
      {
        apiName: 'FwaInvestigator',
        terms: ['fraud', 'fwa', 'claim'],
        objects: ['Claim'],
        functions: ['ScoreFwaRisk'],
        actions: ['EscalateClaim'],
        instructions: [
          { action: 'EscalateClaim', text: 'Only escalate claims with verified risk evidence.' },
          { function: 'ScoreFwaRisk', text: 'Always score claim risk before escalation.' },
        ],
      },
    ],
  };
}

test('P1-3: CandidateBundle gate enforces overlay digest & unchanged-metadata component activations', async t => {
  const f = await fixture();
  t.after(() => f.close());

  const owner = 'user:p13-admin';
  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: 'GateRollbackOps', permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();

  const metadata = new Metadata(f.db, 'GateRollbackOps');
  const baseModel = await metadata.publish(overlayGateOntology('1'), emptyBindings, f.publisher);
  await setGrants(f.db, owner, [
    ...businessGrants(baseModel),
    { resource: 'GateRollbackOps', permission: 'view_definition' },
    { resource: 'GateRollbackOps', permission: 'edit_definition' },
    { resource: 'GateRollbackOps', permission: 'manage_definition' },
    { resource: connectionSecretResource('GateRollbackOps', owner, 'http_json', 'erp_v1_token'), permission: 'ingest_source' },
    { resource: connectionSecretResource('GateRollbackOps', owner, 'http_json', 'erp_v2_token'), permission: 'ingest_source' },
  ]);
  const access = await Access.load(f.db, {
    owner,
    scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write'],
  });

  const dcOptions: DataConnectionOptions = {
    allowedInputRoots: [],
    snapshotStorageRoot: '/tmp',
    allowLocalHttp: true,
    secrets: {
      async get(ref: string) {
        if (ref === 'erp_v1_token') return 'secret-v1';
        if (ref === 'erp_v2_token') return 'secret-v2';
        throw new Error(`Unknown secret ${ref}`);
      },
    },
  };
  const dataConnections = new DataConnections(f.db, {
    allowedInputRoots: dcOptions.allowedInputRoots,
    allowLocalHttp: dcOptions.allowLocalHttp,
    secrets: dcOptions.secrets,
  });

  const wasmBytes = Buffer.from('\0asm\x01\x00\x00\x00p13-wasm-v1');
  const wasmSha256 = createHash('sha256').update(wasmBytes).digest('hex');
  const mockComponentFunctions = {
    async upload(component: Buffer) {
      const sha = createHash('sha256').update(component).digest('hex');
      await f.db.query(
        `INSERT INTO ${f.db.schema}.function_artifacts(sha256, bytes, size, world, uploaded_by)
         VALUES ($1, $2, $3, 'eigos:function/handler@0.2.0', $4) ON CONFLICT (sha256) DO NOTHING`,
        [sha, component, component.length, owner],
      );
      return { sha256: sha, size: component.length, world: 'eigos:function/handler@0.2.0' };
    },
  } as unknown as ComponentFunctions;

  const applier = new ComponentPackageApplier(f.db, { dataConnections: dcOptions, componentFunctions: mockComponentFunctions });
  const bundles = new CandidateBundles(f.db);

  // Arm a required evaluation policy on GateRollbackOps AND create a passing base-release bundle (without overlay binding)
  await bundles.setPolicy(access, baseModel, {
    requiredPolicies: [{ policy: 'sec_signoff', evaluatorKind: 'human_signoff' }],
  });
  const baseBundle = await bundles.create(access, baseModel, {
    name: 'base-release-only',
    ontologyRelease: baseModel.release,
  });
  await bundles.recordEvaluation(access, baseModel, {
    bundleDigest: baseBundle.bundleDigest,
    policy: 'sec_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'base_ok', passed: true }],
  });

  // 1. Overlay modifying ONLY dataConnections (prepared.unchanged === true) MUST be blocked when only baseBundle exists!
  const overlayConnOnlyV1 = createOverlayPackageManifest({
    product: 'gaterollback-overlay-acme',
    version: '1.0.0',
    solutionId: 'gaterollback',
    ontology: 'GateRollbackOps',
    overlay: {
      format: 'mdn-solution-overlay-v1',
      customerId: 'acme',
      parameters: {},
      dataConnections: [
        {
          name: 'acme_erp_http',
          kind: 'http_json',
          config: { url: 'http://127.0.0.1:19081/api/v1' },
          secretRef: 'erp_v1_token',
        },
      ],
      datasourcePropertyOverrides: {},
      pipelineInputOverrides: {},
      extraRequiredPolicies: [],
    },
    compatibility: { foundry: '>=0.14.0 <1.0.0' },
  });

  const preparedV1 = await applier.prepareOverlayPackage(metadata, emptyBindings, access, {
    manifest: overlayConnOnlyV1,
  });
  assert.equal(preparedV1.unchanged, true, 'DataConnection-only overlay leaves Ontology definition digest unchanged');

  await assert.rejects(
    () => applier.activatePreparedComponent(metadata, emptyBindings, access, preparedV1),
    (err: unknown) => err instanceof Conflict && /does not cover overlay/i.test(err.message),
  );
  assert.equal((await dataConnections.list(access, baseModel)).length, 0, 'Blocked overlay must not register DataConnections');

  // 2. Evaluate a CandidateBundle matching solutionConfigDigest = preparedV1.overlayDigest -> activation succeeds!
  const overlayBundleV1 = await bundles.create(access, baseModel, {
    name: 'acme-overlay-v1-bundle',
    ontologyRelease: preparedV1.preparedRelease,
    solutionConfigDigest: preparedV1.overlayDigest,
  });
  await bundles.recordEvaluation(access, baseModel, {
    bundleDigest: overlayBundleV1.bundleDigest,
    policy: 'sec_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'overlay_v1_ok', passed: true }],
  });

  const receiptV1 = await applier.activatePreparedComponent(metadata, emptyBindings, access, preparedV1);
  assert.equal(receiptV1.bundleDigest, overlayBundleV1.bundleDigest);
  const connsAfterV1 = await dataConnections.list(access, baseModel);
  assert.equal(connsAfterV1.length, 1);
  assert.equal((connsAfterV1[0]!.config as { url: string }).url, 'http://127.0.0.1:19081/api/v1');
  assert.equal(connsAfterV1[0]!.secretRef, 'erp_v1_token');

  // 3. Mutate DataConnection URL + secretRef in v2 AFTER v1 bundle evaluation -> v1 bundle does NOT cover v2 overlay!
  const overlayConnOnlyV2 = createOverlayPackageManifest({
    product: 'gaterollback-overlay-acme',
    version: '1.1.0',
    solutionId: 'gaterollback',
    ontology: 'GateRollbackOps',
    overlay: {
      format: 'mdn-solution-overlay-v1',
      customerId: 'acme',
      parameters: {},
      dataConnections: [
        {
          name: 'acme_erp_http',
          kind: 'http_json',
          config: { url: 'http://127.0.0.1:19082/api/v2' },
          secretRef: 'erp_v2_token',
        },
      ],
      datasourcePropertyOverrides: {},
      pipelineInputOverrides: {},
      extraRequiredPolicies: [],
    },
    compatibility: { foundry: '>=0.14.0 <1.0.0' },
  });

  const preparedV2 = await applier.prepareOverlayPackage(metadata, emptyBindings, access, {
    manifest: overlayConnOnlyV2,
  });
  assert.equal(preparedV2.unchanged, true);
  await assert.rejects(
    () => applier.activatePreparedComponent(metadata, emptyBindings, access, preparedV2),
    (err: unknown) => err instanceof Conflict && /does not cover overlay/i.test(err.message),
  );
  await assert.rejects(
    () =>
      applier.activatePreparedComponent(metadata, emptyBindings, access, preparedV2, {
        expectedBundleDigest: overlayBundleV1.bundleDigest,
      }),
    (err: unknown) => err instanceof Conflict && /does not cover overlay/i.test(err.message),
  );

  // 4. Bind v2 overlay via externalArtifacts (kind: 'solution_overlay', digest: packageDigest) -> activation succeeds!
  const overlayBundleV2 = await bundles.create(access, baseModel, {
    name: 'acme-overlay-v2-bundle',
    ontologyRelease: preparedV2.preparedRelease,
    externalArtifacts: {
      acmeOverlay: {
        rid: buildMdnRid({ service: 'foundry', type: 'solution-installation', locator: 'gaterollback:1.1.0' }),
        kind: 'solution_overlay',
        version: '1.1.0',
        digest: preparedV2.packageDigest,
      },
    },
  });
  await bundles.recordEvaluation(access, baseModel, {
    bundleDigest: overlayBundleV2.bundleDigest,
    policy: 'sec_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'overlay_v2_ok', passed: true }],
  });

  const receiptV2 = await applier.activatePreparedComponent(metadata, emptyBindings, access, preparedV2, {
    expectedBundleDigest: overlayBundleV2.bundleDigest,
  });
  assert.equal(receiptV2.bundleDigest, overlayBundleV2.bundleDigest);
  const connsAfterV2 = await dataConnections.list(access, baseModel);
  assert.equal((connsAfterV2[0]!.config as { url: string }).url, 'http://127.0.0.1:19082/api/v2');
  assert.equal(connsAfterV2[0]!.secretRef, 'erp_v2_token');

  // 5. Function package: even when prepared.unchanged === true, requireBundleEvaluation still enforces wasmSha256 coverage!
  const fnManifest = createFunctionPackageManifest({
    product: 'gaterollback-fn-score',
    version: '1.0.0',
    ontology: 'GateRollbackOps',
    wasmFile: 'score.wasm',
    wasmSha256,
    functions: [
      {
        apiName: 'ScoreOrderWasm',
        description: 'Score order in WASM',
        version: '1.0.0',
        parameters: { type: 'object', properties: {}, additionalProperties: false },
        returns: { type: 'object', properties: { ok: { type: 'boolean' } }, required: ['ok'], additionalProperties: false },
      },
    ],
    compatibility: { foundry: '>=0.14.0 <1.0.0' },
  });
  const preparedFn1 = await applier.prepareFunctionPackage(metadata, emptyBindings, access, {
    manifest: fnManifest,
    wasmBytes,
  });
  const fnModel = await metadata.get(preparedFn1.preparedRelease);
  const fnBundle = await bundles.create(access, fnModel, {
    name: 'fn-score-v1',
    ontologyRelease: preparedFn1.preparedRelease,
  });
  await bundles.recordEvaluation(access, fnModel, {
    bundleDigest: fnBundle.bundleDigest,
    policy: 'sec_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'wasm_ok', passed: true }],
  });
  await applier.activatePreparedComponent(metadata, emptyBindings, access, preparedFn1, {
    expectedBundleDigest: fnBundle.bundleDigest,
  });

  // Re-prepare identical metadata (unchanged === true) with bumped package version: wrong expectedBundleDigest must fail!
  const { format: _f, kind: _k, packageDigest: _pd, ...fnManifestBase } = fnManifest;
  const fnManifestBump = createFunctionPackageManifest({
    ...fnManifestBase,
    version: '1.0.1',
  });
  const preparedFnUnchanged = await applier.prepareFunctionPackage(metadata, emptyBindings, access, {
    manifest: fnManifestBump,
    wasmBytes,
  });
  assert.equal(preparedFnUnchanged.unchanged, true);
  await assert.rejects(
    () =>
      applier.activatePreparedComponent(metadata, emptyBindings, access, preparedFnUnchanged, {
        expectedBundleDigest: 'f'.repeat(64),
      }),
    (err: unknown) => err instanceof Conflict,
  );
  const fnUnchangedActivated = await applier.activatePreparedComponent(metadata, emptyBindings, access, preparedFnUnchanged, {
    expectedBundleDigest: fnBundle.bundleDigest,
  });
  assert.equal(fnUnchangedActivated.bundleDigest, fnBundle.bundleDigest);
});

test('P1-4: Single-transaction component rollback restores DataConnections + policies + Ontology and blocks overlap conflicts', async t => {
  const f = await fixture();
  t.after(() => f.close());

  const owner = 'user:p14-admin';
  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: 'GateRollbackOps', permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();

  const metadata = new Metadata(f.db, 'GateRollbackOps');
  const v1 = await metadata.publish(overlayGateOntology('1'), emptyBindings, f.publisher);
  await setGrants(f.db, owner, [
    ...businessGrants(v1),
    { resource: 'GateRollbackOps', permission: 'view_definition' },
    { resource: 'GateRollbackOps', permission: 'edit_definition' },
    { resource: 'GateRollbackOps', permission: 'manage_definition' },
    ...['crm_base_token', 'crm_alpha_v1_token', 'erp_alpha_v1_token', 'crm_alpha_v2_token', 'erp_alpha_v2_token', 'crm_first_token', 'crm_second_token'].map(ref => ({
      resource: connectionSecretResource('GateRollbackOps', owner, 'http_json', ref),
      permission: 'ingest_source' as const,
    })),
  ]);
  const access = await Access.load(f.db, {
    owner,
    scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write'],
  });

  const dcOptions: DataConnectionOptions = {
    allowedInputRoots: [],
    snapshotStorageRoot: '/tmp',
    allowLocalHttp: true,
    secrets: {
      async get(ref: string) {
        return `resolved:${ref}`;
      },
    },
  };
  const dataConnections = new DataConnections(f.db, {
    allowedInputRoots: dcOptions.allowedInputRoots,
    allowLocalHttp: dcOptions.allowLocalHttp,
    secrets: dcOptions.secrets,
  });
  const applier = new ComponentPackageApplier(f.db, { dataConnections: dcOptions });
  const bundles = new CandidateBundles(f.db);

  // Pre-existing DataConnection before any overlay is applied
  await dataConnections.register(access, v1, {
    name: 'crm_existing',
    kind: 'http_json',
    config: { url: 'http://127.0.0.1:19100/crm-baseline' },
    secretRef: 'crm_base_token',
  });

  // Apply Overlay A v1.0.0: mutates crm_existing, creates erp_new, overrides OrdersFeed.code, and adds extraRequiredPolicies!
  const overlayAv1 = createOverlayPackageManifest({
    product: 'overlay-customer-alpha',
    version: '1.0.0',
    solutionId: 'gaterollback',
    ontology: 'GateRollbackOps',
    overlay: {
      format: 'mdn-solution-overlay-v1',
      customerId: 'alpha',
      parameters: {},
      dataConnections: [
        {
          name: 'crm_existing',
          kind: 'http_json',
          config: { url: 'http://127.0.0.1:19100/crm-alpha-v1' },
          secretRef: 'crm_alpha_v1_token',
        },
        {
          name: 'erp_new',
          kind: 'http_json',
          config: { url: 'http://127.0.0.1:19100/erp-alpha-v1' },
          secretRef: 'erp_alpha_v1_token',
        },
      ],
      datasourcePropertyOverrides: { OrdersFeed: { code: 'alpha_code_v1' } },
      pipelineInputOverrides: {},
      extraRequiredPolicies: [{ policy: 'alpha_policy', evaluatorKind: 'human_signoff' }],
    },
    compatibility: { foundry: '>=0.14.0 <1.0.0' },
  });
  await applier.applyOverlayPackage(metadata, emptyBindings, access, { manifest: overlayAv1 });

  // Upgrade Overlay A to v1.1.0 (passing the armed alpha_policy gate) -> original baseline MUST be preserved!
  const overlayAv2 = createOverlayPackageManifest({
    product: 'overlay-customer-alpha',
    version: '1.1.0',
    solutionId: 'gaterollback',
    ontology: 'GateRollbackOps',
    overlay: {
      format: 'mdn-solution-overlay-v1',
      customerId: 'alpha',
      parameters: {},
      dataConnections: [
        {
          name: 'crm_existing',
          kind: 'http_json',
          config: { url: 'http://127.0.0.1:19100/crm-alpha-v2' },
          secretRef: 'crm_alpha_v2_token',
        },
        {
          name: 'erp_new',
          kind: 'http_json',
          config: { url: 'http://127.0.0.1:19100/erp-alpha-v2' },
          secretRef: 'erp_alpha_v2_token',
        },
      ],
      datasourcePropertyOverrides: { OrdersFeed: { code: 'alpha_code_v2' } },
      pipelineInputOverrides: {},
      extraRequiredPolicies: [{ policy: 'alpha_policy', evaluatorKind: 'human_signoff' }],
    },
    compatibility: { foundry: '>=0.14.0 <1.0.0' },
  });
  const prepAv2 = await applier.prepareOverlayPackage(metadata, emptyBindings, access, { manifest: overlayAv2 });
  const prepAv2Model = await metadata.get(prepAv2.preparedRelease);
  const bundleAv2 = await bundles.create(access, prepAv2Model, {
    name: 'alpha-v2',
    ontologyRelease: prepAv2.preparedRelease,
    solutionConfigDigest: prepAv2.overlayDigest,
  });
  await bundles.recordEvaluation(access, prepAv2Model, {
    bundleDigest: bundleAv2.bundleDigest,
    policy: 'alpha_policy',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'ok', passed: true }],
  });
  await applier.activatePreparedComponent(metadata, emptyBindings, access, prepAv2, {
    expectedBundleDigest: bundleAv2.bundleDigest,
  });

  // Roll back Overlay A in one atomic transaction -> restores crm_existing to baseline, deletes erp_new, removes alpha_policy, restores OrdersFeed.code!
  await applier.rollbackComponentPackage(metadata, emptyBindings, access, {
    ontology: 'GateRollbackOps',
    kind: 'overlay',
    product: 'overlay-customer-alpha',
  });

  const restoredModel = await metadata.active('GateRollbackOps');
  assert.equal(restoredModel.document.dataSources[0]!.properties.code, 'code');
  const restoredConns = await dataConnections.list(access, restoredModel);
  assert.equal(restoredConns.length, 1, 'Newly added erp_new connection must be deleted on rollback');
  assert.equal(restoredConns[0]!.name, 'crm_existing');
  assert.equal((restoredConns[0]!.config as { url: string }).url, 'http://127.0.0.1:19100/crm-baseline');
  assert.equal(restoredConns[0]!.secretRef, 'crm_base_token');
  assert.deepEqual(await bundles.getPolicy(access, restoredModel), []);
  assert.equal((await listAppliedComponentPackages(f.db, 'GateRollbackOps')).length, 0);

  // Overlap conflict detection: Overlay 1 touches crm_existing + OrdersFeed.code; Overlay 2 subsequently modifies crm_existing!
  const overlayFirst = createOverlayPackageManifest({
    product: 'overlay-first',
    version: '1.0.0',
    solutionId: 'gaterollback',
    ontology: 'GateRollbackOps',
    overlay: {
      format: 'mdn-solution-overlay-v1',
      customerId: 'first',
      parameters: {},
      dataConnections: [
        {
          name: 'crm_existing',
          kind: 'http_json',
          config: { url: 'http://127.0.0.1:19100/crm-first' },
          secretRef: 'crm_first_token',
        },
      ],
      datasourcePropertyOverrides: { OrdersFeed: { code: 'first_code' } },
      pipelineInputOverrides: {},
      extraRequiredPolicies: [],
    },
    compatibility: { foundry: '>=0.14.0 <1.0.0' },
  });
  const overlaySecond = createOverlayPackageManifest({
    product: 'overlay-second',
    version: '1.0.0',
    solutionId: 'gaterollback',
    ontology: 'GateRollbackOps',
    overlay: {
      format: 'mdn-solution-overlay-v1',
      customerId: 'second',
      parameters: {},
      dataConnections: [
        {
          name: 'crm_existing',
          kind: 'http_json',
          config: { url: 'http://127.0.0.1:19100/crm-second' },
          secretRef: 'crm_second_token',
        },
      ],
      datasourcePropertyOverrides: {},
      pipelineInputOverrides: {},
      extraRequiredPolicies: [],
    },
    compatibility: { foundry: '>=0.14.0 <1.0.0' },
  });

  await applier.applyOverlayPackage(metadata, emptyBindings, access, { manifest: overlayFirst });
  await applier.applyOverlayPackage(metadata, emptyBindings, access, { manifest: overlaySecond });
  const releaseBeforeBlockedRollback = (await metadata.active('GateRollbackOps')).release;

  // Rolling back overlay-first MUST fail with Conflict AND leave Ontology release & DataConnection completely unchanged!
  await assert.rejects(
    () =>
      applier.rollbackComponentPackage(metadata, emptyBindings, access, {
        ontology: 'GateRollbackOps',
        kind: 'overlay',
        product: 'overlay-first',
      }),
    (err: unknown) => err instanceof Conflict && /was modified after overlay/i.test(err.message),
  );
  const afterBlockedModel = await metadata.active('GateRollbackOps');
  assert.equal(
    afterBlockedModel.release,
    releaseBeforeBlockedRollback,
    'Single-transaction rollback must roll back prepared/activated Ontology changes when DataConnection overlap fails',
  );
  assert.equal(afterBlockedModel.document.dataSources[0]!.properties.code, 'first_code');
  const connsStillSecond = await dataConnections.list(access, afterBlockedModel);
  assert.equal((connsStillSecond[0]!.config as { url: string }).url, 'http://127.0.0.1:19100/crm-second');

  // Rolling back overlay-second first, then overlay-first succeeds cleanly in LIFO order!
  await applier.rollbackComponentPackage(metadata, emptyBindings, access, {
    ontology: 'GateRollbackOps',
    kind: 'overlay',
    product: 'overlay-second',
  });
  await applier.rollbackComponentPackage(metadata, emptyBindings, access, {
    ontology: 'GateRollbackOps',
    kind: 'overlay',
    product: 'overlay-first',
  });
  const finalModel = await metadata.active('GateRollbackOps');
  assert.equal(finalModel.document.dataSources[0]!.properties.code, 'code');
  const finalConns = await dataConnections.list(access, finalModel);
  assert.equal((finalConns[0]!.config as { url: string }).url, 'http://127.0.0.1:19100/crm-baseline');
});

test('P1-6: ComputeRegistry intent-first outbox, idempotency, unknown timeout state, early callback race, dedup, schema validation & RLS', async t => {
  const f = await fixture();
  t.after(() => f.close());

  let httpCallCount = 0;
  let onEarlyCallbackArrival: ((invocationId: string) => Promise<void>) | undefined;

  const computeServer = createServer((req, res) => {
    httpCallCount += 1;
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as {
        invocationId: string;
        input: Record<string, unknown>;
      };
      if (req.url === '/hang') {
        // Request bytes were fully received by remote compute server, then server hangs past timeoutMs!
        return;
      }
      if (req.url === '/bad-output') {
        res.statusCode = 200;
        res.setHeader('content-type', 'application/json');
        res.end(JSON.stringify({ riskScore: 99.9 })); // violates maximum: 1
        return;
      }
      if (req.url === '/early-callback') {
        void (async () => {
          await onEarlyCallbackArrival?.(body.invocationId);
          res.statusCode = 202;
          res.setHeader('content-type', 'application/json');
          res.end(JSON.stringify({ jobId: 'early-job-77', status: 'queued' }));
        })();
        return;
      }
      res.statusCode = 200;
      res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify({ riskScore: 0.85 }));
    });
  });
  computeServer.listen(0, '127.0.0.1');
  await once(computeServer, 'listening');
  t.after(() => new Promise<void>(resolve => computeServer.close(() => resolve())));
  const computeUrl = `http://127.0.0.1:${(computeServer.address() as AddressInfo).port}`;

  const doc = mcpComputeOntology('1');
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map<string, () => Promise<Record<string, unknown>>>([
      ['ScoreFwaRisk', async () => ({ riskScore: 0.85 })],
      ['FlagSuspiciousClaim', async () => ({ flagged: true })],
    ]),
    new Map(),
  );
  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, doc.id);
  const model = await metadata.publish(doc, capabilities, f.publisher);

  const owner = 'alice-p16';
  const principal: Principal = {
    owner,
    scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
  };
  await setGrants(f.db, owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'view_definition' },
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  const access = await Access.load(f.db, principal);

  const registry = new ComputeRegistry(f.db, {
    allowLocalHttp: true,
    secrets: { async get() { return 'compute-secret'; } },
  });

  const inputSchema = {
    type: 'object',
    required: ['claimId', 'amount'],
    additionalProperties: false,
    properties: {
      claimId: { type: 'string', minLength: 3 },
      amount: { type: 'number', minimum: 0 },
    },
  };
  const outputSchema = {
    type: 'object',
    required: ['riskScore'],
    additionalProperties: false,
    properties: {
      riskScore: { type: 'number', minimum: 0, maximum: 1 },
    },
  };

  const syncEp = await registry.register(access, model, {
    name: 'strict-sync-scorer',
    kind: 'ml_model',
    executionMode: 'sync',
    endpointUrl: `${computeUrl}/score`,
    inputSchema,
    outputSchema,
  });

  // 1. Invalid input against inputSchema -> InvalidInput BEFORE any DB row or HTTP call!
  await assert.rejects(
    () => registry.invoke(access, model, { endpointId: syncEp.id, input: { claimId: 'C1', amount: -5 } }),
    (err: unknown) => err instanceof InvalidInput,
  );
  await assert.rejects(
    () => registry.invoke(access, model, { endpointId: syncEp.id, input: { claimId: 'CLM-1', amount: 10, extra: true } }),
    (err: unknown) => err instanceof InvalidInput,
  );
  assert.equal(httpCallCount, 0, 'Schema-invalid input must dispatch zero HTTP calls');

  // 2. Intent-first persistence: if DB write fails when persisting intent, ZERO HTTP calls are dispatched!
  const failingDb = new Proxy(f.db, {
    get(target, prop, receiver) {
      if (prop === 'transaction') {
        return async () => {
          throw new Error('Simulated PostgreSQL write outage before dispatch');
        };
      }
      const value = Reflect.get(target, prop, receiver);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  }) as Database;
  const failingRegistry = new ComputeRegistry(failingDb, { allowLocalHttp: true });
  await assert.rejects(
    () => failingRegistry.invoke(access, model, { endpointId: syncEp.id, input: { claimId: 'CLM-DB-FAIL', amount: 100 } }),
    /Simulated PostgreSQL write outage/,
  );
  assert.equal(httpCallCount, 0, 'DB intent persistence failure must guarantee zero outbound HTTP calls');

  // 3. Idempotency key deduplication: retry with same idempotencyKey + same input -> 1 HTTP call total!
  const firstInv = await registry.invoke(access, model, {
    endpointId: syncEp.id,
    input: { claimId: 'CLM-IDEMP-1', amount: 500 },
    idempotencyKey: 'idem-key-001',
  });
  assert.equal(firstInv.status, 'succeeded');
  assert.equal(httpCallCount, 1);

  const replayInv = await registry.invoke(access, model, {
    endpointId: syncEp.id,
    input: { claimId: 'CLM-IDEMP-1', amount: 500 },
    idempotencyKey: 'idem-key-001',
  });
  assert.equal(replayInv.id, firstInv.id);
  assert.deepEqual(replayInv.result, { riskScore: 0.85 });
  assert.equal(httpCallCount, 1, 'Idempotent retry must return stored receipt without a second HTTP call');

  // Different input with same idempotencyKey -> Conflict (zero extra HTTP calls!)
  await assert.rejects(
    () =>
      registry.invoke(access, model, {
        endpointId: syncEp.id,
        input: { claimId: 'CLM-DIFFERENT', amount: 999 },
        idempotencyKey: 'idem-key-001',
      }),
    (err: unknown) => err instanceof Conflict && /different input/i.test(err.message),
  );
  assert.equal(httpCallCount, 1);

  // 4. Invalid output against outputSchema (both sync 2xx and completeInvocation) -> rejected!
  const badOutEp = await registry.register(access, model, {
    name: 'bad-output-scorer',
    kind: 'ml_model',
    executionMode: 'sync',
    endpointUrl: `${computeUrl}/bad-output`,
    inputSchema,
    outputSchema,
  });
  await assert.rejects(
    () => registry.invoke(access, model, { endpointId: badOutEp.id, input: { claimId: 'CLM-OUT', amount: 50 } }),
    (err: unknown) => err instanceof InvalidInput && /output validation failed/i.test(err.message),
  );

  // 5. Timeout AFTER request sent -> status === 'unknown' (NOT 'failed'), reconciled cleanly via reconcileInvocation!
  const hangEp = await registry.register(access, model, {
    name: 'hang-timeout-scorer',
    kind: 'optimizer',
    executionMode: 'sync',
    endpointUrl: `${computeUrl}/hang`,
    timeoutMs: 500,
    inputSchema,
    outputSchema,
  });
  const unknownInv = await registry.invoke(access, model, {
    endpointId: hangEp.id,
    input: { claimId: 'CLM-HANG', amount: 250 },
    idempotencyKey: 'idem-hang-1',
  });
  assert.equal(unknownInv.status, 'unknown', 'Post-send timeout must mark invocation unknown rather than failed');
  assert.equal(unknownInv.completedAt, null);

  // Reconcile unknown invocation after verifying remote completion (invalid output still rejected!)
  await assert.rejects(
    () =>
      registry.reconcileInvocation(access, model, {
        invocationId: unknownInv.id,
        status: 'succeeded',
        result: { riskScore: -1 },
      }),
    (err: unknown) => err instanceof InvalidInput,
  );
  const reconciled = await registry.reconcileInvocation(access, model, {
    invocationId: unknownInv.id,
    status: 'succeeded',
    result: { riskScore: 0.42 },
    externalJobId: 'reconciled-job-42',
  });
  assert.equal(reconciled.status, 'succeeded');
  assert.equal(reconciled.externalJobId, 'reconciled-job-42');
  assert.deepEqual(reconciled.result, { riskScore: 0.42 });
  assert.ok(reconciled.completedAt);

  // 6. Early async_callback arriving BEFORE invoke() settles + duplicate callback deduplication!
  const earlyAsyncEp = await registry.register(access, model, {
    name: 'early-async-scorer',
    kind: 'optimizer',
    executionMode: 'async_callback',
    endpointUrl: `${computeUrl}/early-callback`,
    inputSchema,
    outputSchema,
  });
  onEarlyCallbackArrival = async (invocationId: string) => {
    await registry.completeInvocation(access, model, {
      invocationId,
      status: 'succeeded',
      result: { riskScore: 0.77 },
      callbackId: 'cb-early-1',
    });
  };
  const settledEarly = await registry.invoke(access, model, {
    endpointId: earlyAsyncEp.id,
    input: { claimId: 'CLM-EARLY', amount: 300 },
  });
  assert.equal(settledEarly.status, 'succeeded', 'Early callback terminal state must be preserved when invoke() settles');
  assert.equal(settledEarly.externalJobId, 'early-job-77', 'External job ID from 202 response must still be backfilled');
  assert.deepEqual(settledEarly.result, { riskScore: 0.77 });

  // Duplicate callbacks (same callbackId and new callbackId with identical payload) succeed idempotently!
  const dupSameId = await registry.completeInvocation(access, model, {
    invocationId: settledEarly.id,
    status: 'succeeded',
    result: { riskScore: 0.77 },
    callbackId: 'cb-early-1',
  });
  assert.equal(dupSameId.id, settledEarly.id);
  const dupSamePayload = await registry.completeInvocation(access, model, {
    invocationId: settledEarly.id,
    status: 'succeeded',
    result: { riskScore: 0.77 },
    callbackId: 'cb-early-2',
  });
  assert.equal(dupSamePayload.id, settledEarly.id);

  // Conflicting callback after terminal state throws Conflict!
  await assert.rejects(
    () =>
      registry.completeInvocation(access, model, {
        invocationId: settledEarly.id,
        status: 'failed',
        error: 'late spurious failure',
        callbackId: 'cb-conflict',
      }),
    (err: unknown) => err instanceof Conflict,
  );

  // Verify online storage upgrade & RLS owner isolation cover 0.14.0 tables cleanly
  const onlineUpgrade = await upgradePublicationStorage(f.db, { mode: 'online' });
  assert.equal(onlineUpgrade.mode, 'online');
  await installOwnerIsolation(f.db);
  await assertOwnerIsolation(f.db);
});

test('IV.3: Two ProviderResilience instances sharing PostgreSQL enforce global maxConcurrent: 1 and shared circuit state', async t => {
  const f = await fixture();
  t.after(() => f.close());

  let clock = 1_700_000_000_000;
  const now = () => clock;
  const policy = {
    'erp-global': {
      maxConcurrent: 1,
      concurrencyBackoffMs: 250,
      circuitBreaker: {
        failureThreshold: 2,
        cooldownMs: 500,
        halfOpenMaxConcurrent: 1,
        halfOpenSuccessThreshold: 1,
      },
    },
  };

  const instanceA = new ProviderResilience(policy, { db: f.db, now, instanceId: 'gateway-node-a', emitEvents: false });
  const instanceB = new ProviderResilience(policy, { db: f.db, now, instanceId: 'worker-node-b', emitEvents: false });

  let activeExecutions = 0;
  let maxObservedConcurrent = 0;
  let releaseFirstCall!: () => void;
  const firstCallEntered = new Promise<void>(resolve => {
    const hold = new Promise<void>(r => {
      releaseFirstCall = r;
    });
    void hold;
    // Set inside instanceA.execute below
    void resolve;
  });
  void firstCallEntered;

  let notifyEntered!: () => void;
  const enteredPromise = new Promise<void>(resolve => {
    notifyEntered = resolve;
  });
  const holdPromise = new Promise<void>(resolve => {
    releaseFirstCall = resolve;
  });

  // 1. Instance A acquires the single global concurrency slot
  const callA = instanceA.execute('erp-global', { owner: 'tenant-1' }, async () => {
    activeExecutions += 1;
    maxObservedConcurrent = Math.max(maxObservedConcurrent, activeExecutions);
    notifyEntered();
    await holdPromise;
    activeExecutions -= 1;
    return 'ok-from-A';
  });

  await enteredPromise;
  const liveSnapOnB = await instanceB.snapshotAsync('erp-global', 'tenant-1');
  assert.equal(liveSnapOnB.inflight, 1, 'Instance B must observe Instance A active lease in PostgreSQL');

  // 2. While Instance A is running, Instance B MUST be rejected with ProviderBudgetExceeded (concurrency)!
  await assert.rejects(
    () =>
      instanceB.execute('erp-global', { owner: 'tenant-2' }, async () => {
        activeExecutions += 1;
        maxObservedConcurrent = Math.max(maxObservedConcurrent, activeExecutions);
        activeExecutions -= 1;
        return 'should-not-run';
      }),
    (err: unknown) => err instanceof ProviderBudgetExceeded && err.reason === 'concurrency',
  );
  assert.equal(maxObservedConcurrent, 1, 'At most 1 concurrent execution allowed across both instances');

  // Release Instance A -> lease deleted in finally -> Instance B can now execute!
  releaseFirstCall();
  assert.equal(await callA, 'ok-from-A');
  assert.equal((await instanceB.snapshotAsync('erp-global')).inflight, 0);

  const resB = await instanceB.execute('erp-global', { owner: 'tenant-2' }, async () => 'ok-from-B');
  assert.equal(resB, 'ok-from-B');

  // 3. Cross-instance circuit breaker: 1 server failure on Instance A + 1 server failure on Instance B trips global circuit!
  const err503 = Object.assign(new Error('Upstream 503'), { status: 503 });
  await assert.rejects(() => instanceA.execute('erp-global', { owner: 'tenant-1' }, async () => { throw err503; }));
  assert.equal((await instanceB.snapshotAsync('erp-global')).providerCircuit?.state, 'closed');

  await assert.rejects(() => instanceB.execute('erp-global', { owner: 'tenant-2' }, async () => { throw err503; }));
  assert.equal((await instanceA.snapshotAsync('erp-global')).providerCircuit?.state, 'open');

  // Instance A immediately sees the open circuit tripped by Instance B!
  await assert.rejects(
    () => instanceA.execute('erp-global', { owner: 'tenant-1' }, async () => 'blocked'),
    (err: unknown) => err instanceof ProviderBudgetExceeded && err.reason === 'circuit_open',
  );

  // Advance clock past cooldownMs -> half-open probe on Instance A recovers & closes circuit for Instance B!
  clock += 600;
  const probeRes = await instanceA.execute('erp-global', { owner: 'tenant-1' }, async permit => {
    assert.equal(permit.mode, 'probe');
    return 'recovered';
  });
  assert.equal(probeRes, 'recovered');
  assert.equal((await instanceB.snapshotAsync('erp-global')).providerCircuit?.state, 'closed');
});

test('IV.4: MCP Tasks (tasks/get, list, result, cancel) & governed Ontology Skills (skills/list, get, read, resources/read, prompts) parity', async t => {
  const f = await fixture();
  t.after(() => f.close());

  const doc = mcpComputeOntology('1');
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map<string, () => Promise<Record<string, unknown>>>([
      ['ScoreFwaRisk', async () => ({ riskScore: 0.91 })],
      ['FlagSuspiciousClaim', async () => ({ flagged: true })],
    ]),
    new Map(),
  );
  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, doc.id);
  const model = await metadata.publish(doc, capabilities, f.publisher);

  const aliceToken = 'mcp-alice-token-'.repeat(3);
  const bobToken = 'mcp-bob-token-'.repeat(3);
  const carolToken = 'mcp-carol-token-'.repeat(3);

  const alicePrincipal: Principal = {
    owner: 'mcp-alice',
    scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
  };
  const bobPrincipal: Principal = {
    owner: 'mcp-bob',
    scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
  };
  const carolPrincipal: Principal = {
    owner: 'mcp-carol',
    scopes: ['ontology:read', 'tasks:read'],
  };

  await setGrants(f.db, alicePrincipal.owner, [
    ...businessGrants(model),
    { resource: resource(doc.id, 'agentProfile', 'FwaInvestigator'), permission: 'view_definition' },
  ]);
  await setGrants(f.db, bobPrincipal.owner, [
    ...businessGrants(model),
    { resource: resource(doc.id, 'agentProfile', 'FwaInvestigator'), permission: 'view_definition' },
  ]);
  // Carol gets read-only grants (Claim + ScoreFwaRisk + FwaInvestigator), WITHOUT EscalateClaim apply_action!
  await setGrants(f.db, carolPrincipal.owner, [
    { resource: doc.id, permission: 'view_definition' },
    { resource: resource(doc.id, 'object', 'Claim'), permission: 'view_objects' },
    { resource: resource(doc.id, 'function', 'ScoreFwaRisk'), permission: 'execute_function' },
    { resource: resource(doc.id, 'agentProfile', 'FwaInvestigator'), permission: 'view_definition' },
  ]);

  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: aliceToken,
  });
  const host = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: (result: unknown) => result },
    doc.id,
    async supplied => {
      if (supplied === aliceToken) return alicePrincipal;
      if (supplied === bobToken) return bobPrincipal;
      if (supplied === carolToken) return carolPrincipal;
      throw new Error('Unauthorized');
    },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const port = (server.address() as AddressInfo).port;

  let rpcId = 1;
  async function mcpRpc<T = Record<string, unknown>>(token: string, method: string, params?: Record<string, unknown>) {
    const res = await fetch(`http://127.0.0.1:${port}/mcp/admin`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${token}`,
        host: 'localhost',
        'content-type': 'application/json',
        accept: 'application/json, text/event-stream',
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: rpcId++,
        method,
        ...(params !== undefined ? { params } : {}),
      }),
    });
    assert.equal(res.status, 200);
    return (await res.json()) as { result?: T; error?: { code: number; message: string; data?: { status?: number } } };
  }

  // 1. Initialize negotiates standard MCP tasks + io.modelcontextprotocol/skills + prompts capabilities
  const initRes = await mcpRpc<{
    capabilities: {
      tasks?: { list?: object; cancel?: object; requests?: { tools?: { call?: object } } };
      extensions?: Record<string, unknown>;
      prompts?: object;
      resources?: object;
    };
  }>(aliceToken, 'initialize', {
    protocolVersion: '2025-11-25',
    capabilities: { tasks: {}, extensions: { 'io.modelcontextprotocol/skills': {} } },
    clientInfo: { name: 'foundry-v0140-test', version: '1.0.0' },
  });
  assert.ok(initRes.result?.capabilities.tasks?.list, 'initialize must advertise tasks.list');
  assert.ok(initRes.result?.capabilities.tasks?.cancel, 'initialize must advertise tasks.cancel');
  assert.ok(initRes.result?.capabilities.extensions?.['io.modelcontextprotocol/skills'], 'initialize must advertise MCP skills extension');
  assert.ok(initRes.result?.capabilities.prompts, 'initialize must advertise prompts');

  // 2. Existing submit_task and get_task tools work unchanged alongside standard tasks/get, tasks/list, tasks/result, tasks/cancel!
  const submitTool = await mcpRpc<{ content: Array<{ text: string }> }>(aliceToken, 'tools/call', {
    name: 'submit_task',
    arguments: { requestId: `req-${randomUUID()}`, message: 'Investigate suspicious claim CLM-900' },
  });
  const submittedTask = JSON.parse(submitTool.result!.content[0]!.text) as { id: string; state: string };
  assert.equal(submittedTask.state, 'submitted');

  const submitTool2 = await mcpRpc<{ content: Array<{ text: string }> }>(aliceToken, 'tools/call', {
    name: 'submit_task',
    arguments: { requestId: `req-${randomUUID()}`, message: 'Cancelable investigation task' },
  });
  const cancelableTask = JSON.parse(submitTool2.result!.content[0]!.text) as { id: string; state: string };

  const mcpTaskGet = await mcpRpc<{ taskId: string; status: string; ttl: null }>(aliceToken, 'tasks/get', {
    taskId: submittedTask.id,
  });
  assert.equal(mcpTaskGet.result?.taskId, submittedTask.id);
  assert.equal(mcpTaskGet.result?.status, 'working');

  // Pagination on tasks/list + cross-owner isolation
  const listPage1 = await mcpRpc<{ tasks: Array<{ taskId: string }>; nextCursor?: string }>(aliceToken, 'tasks/list', {
    limit: 1,
  });
  assert.equal(listPage1.result?.tasks.length, 1);
  assert.ok(listPage1.result?.nextCursor);
  const listPage2 = await mcpRpc<{ tasks: Array<{ taskId: string }> }>(aliceToken, 'tasks/list', {
    limit: 5,
    cursor: listPage1.result!.nextCursor,
  });
  assert.equal(listPage2.result?.tasks.length, 1);

  const bobList = await mcpRpc<{ tasks: Array<{ taskId: string }> }>(bobToken, 'tasks/list', {});
  assert.equal(bobList.result?.tasks.length, 0, 'Bob must not see Alice tasks in tasks/list');
  const bobGetAlice = await mcpRpc(bobToken, 'tasks/get', { taskId: submittedTask.id });
  assert.ok(bobGetAlice.error, 'Bob must not read Alice task via tasks/get');
  assert.equal(bobGetAlice.error?.data?.status, 404);
  const bobCancelAlice = await mcpRpc(bobToken, 'tasks/cancel', { taskId: cancelableTask.id });
  assert.ok(bobCancelAlice.error, 'Bob must not cancel Alice task via tasks/cancel');

  // Cancel task via tasks/cancel and verify parity with get_task
  const canceledRes = await mcpRpc<{ taskId: string; status: string }>(aliceToken, 'tasks/cancel', {
    taskId: cancelableTask.id,
  });
  assert.equal(canceledRes.result?.status, 'cancelled');
  const legacyGetCanceled = await mcpRpc<{ content: Array<{ text: string }> }>(aliceToken, 'tools/call', {
    name: 'get_task',
    arguments: { taskId: cancelableTask.id },
  });
  assert.equal((JSON.parse(legacyGetCanceled.result!.content[0]!.text) as { state: string }).state, 'canceled');
  const cancelAgain = await mcpRpc(aliceToken, 'tasks/cancel', { taskId: cancelableTask.id });
  assert.equal(cancelAgain.error?.data?.status, 409);

  // Complete submittedTask with Claim result_permissions & verify get_task <-> tasks/result parity including permission revocation!
  const claimPerm = [
    {
      ontology: doc.id,
      permission: 'view_objects',
      resource: resource(doc.id, 'object', 'Claim'),
    },
  ];
  await f.db.query(
    `UPDATE ${f.db.schema}.tasks
        SET state = 'completed', result = $2::jsonb, result_permissions = $3::jsonb, updated_at = now()
      WHERE id = $1`,
    [submittedTask.id, JSON.stringify({ escalated: 'CLM-900', riskScore: 0.91 }), JSON.stringify(claimPerm)],
  );

  const taskResultOk = await mcpRpc<{
    isError?: boolean;
    structuredContent: { id: string; state: string; result: { escalated: string } };
  }>(aliceToken, 'tasks/result', { taskId: submittedTask.id });
  assert.equal(taskResultOk.result?.isError, undefined);
  assert.equal(taskResultOk.result?.structuredContent.result.escalated, 'CLM-900');

  // Revoke Alice's view_objects on Claim -> BOTH get_task and tasks/result must redact result!
  await setGrants(f.db, alicePrincipal.owner, [{ resource: doc.id, permission: 'view_definition' }]);
  const legacyRedacted = await mcpRpc<{ content: Array<{ text: string }> }>(aliceToken, 'tools/call', {
    name: 'get_task',
    arguments: { taskId: submittedTask.id },
  });
  const legacyRedactedBody = JSON.parse(legacyRedacted.result!.content[0]!.text) as { result: unknown; error: string };
  assert.equal(legacyRedactedBody.result, null);
  assert.equal(legacyRedactedBody.error, 'Result access is unavailable');

  const mcpResultRedacted = await mcpRpc<{
    isError?: boolean;
    structuredContent: { result: unknown; error: string };
  }>(aliceToken, 'tasks/result', { taskId: submittedTask.id });
  assert.equal(mcpResultRedacted.result?.isError, true);
  assert.equal(mcpResultRedacted.result?.structuredContent.result, null);
  assert.equal(mcpResultRedacted.result?.structuredContent.error, 'Result access is unavailable');

  // Restore Alice's full grants and verify governed Ontology Skills filtering (Alice vs restricted Carol)!
  await setGrants(f.db, alicePrincipal.owner, [
    ...businessGrants(model),
    { resource: resource(doc.id, 'agentProfile', 'FwaInvestigator'), permission: 'view_definition' },
  ]);

  const aliceSkills = await mcpRpc<{ skills: Array<{ uri: string; frontmatter: { name: string } }> }>(
    aliceToken,
    'skills/list',
    {},
  );
  const aliceSkillNames = aliceSkills.result!.skills.map(s => s.frontmatter.name);
  assert.ok(aliceSkillNames.includes('compute-mcp-ops-overview'));
  assert.ok(aliceSkillNames.includes('fwa-investigator'));

  const aliceProfileSkill = await mcpRpc<{ text: string; uri: string }>(aliceToken, 'skills/read', {
    name: 'FwaInvestigator',
  });
  assert.match(aliceProfileSkill.result!.text, /EscalateClaim/);
  assert.match(aliceProfileSkill.result!.text, /ScoreFwaRisk/);

  const carolSkills = await mcpRpc<{ skills: Array<{ uri: string; frontmatter: { name: string } }> }>(
    carolToken,
    'skills/list',
    {},
  );
  const carolInvestigatorUri = carolSkills.result!.skills.find(s => s.frontmatter.name === 'fwa-investigator')!.uri;
  const carolSkillGet = await mcpRpc<{ skill: { uri: string; resources: Array<{ uri: string }> } }>(
    carolToken,
    'skills/get',
    { uri: carolInvestigatorUri },
  );
  assert.equal(carolSkillGet.result?.skill.uri, carolInvestigatorUri);

  const carolResourceMd = await mcpRpc<{ contents: Array<{ text: string }> }>(carolToken, 'resources/read', {
    uri: carolInvestigatorUri,
  });
  assert.match(carolResourceMd.result!.contents[0]!.text, /ScoreFwaRisk/);
  assert.doesNotMatch(
    carolResourceMd.result!.contents[0]!.text,
    /EscalateClaim/,
    'Carol lacks apply_action on EscalateClaim so governed Skill markdown must omit it',
  );

  const carolContractsUri = carolSkillGet.result!.skill.resources.find(r => r.uri.endsWith('/contracts.json'))!.uri;
  const carolContractsRes = await mcpRpc<{ contents: Array<{ text: string }> }>(carolToken, 'resources/read', {
    uri: carolContractsUri,
  });
  const carolContracts = JSON.parse(carolContractsRes.result!.contents[0]!.text) as {
    actions: unknown[];
    functions: Array<{ apiName: string }>;
  };
  assert.equal(carolContracts.actions.length, 0, 'Unauthorized EscalateClaim action must be omitted from contracts.json');
  assert.deepEqual(carolContracts.functions.map(fn => fn.apiName), ['ScoreFwaRisk']);

  const carolPrompts = await mcpRpc<{ prompts: Array<{ name: string }> }>(carolToken, 'prompts/list', {});
  assert.ok(carolPrompts.result!.prompts.some(p => p.name === 'fwa-investigator'));
  const carolPromptGet = await mcpRpc<{ messages: Array<{ content: { text: string } }> }>(carolToken, 'prompts/get', {
    name: 'fwa-investigator',
  });
  assert.doesNotMatch(carolPromptGet.result!.messages[0]!.content.text, /EscalateClaim/);
});

test('PR #38 review regressions: lease renewal, outputSchema snapshot, mid-flight reconcile, microsecond task cursors, concurrent absent-connection overlays & duplicate conn rejection', async t => {
  const f = await fixture();
  t.after(() => f.close());

  const sleep = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));

  // --- 1. ProviderResilience background lease renewal keeps lease alive past initial leaseTtlMs ---
  const leasePolicy = {
    'renew-provider': {
      maxConcurrent: 1,
      concurrencyBackoffMs: 100,
    },
  };
  const resNodeA = new ProviderResilience(leasePolicy, {
    db: f.db,
    leaseTtlMs: 150,
    instanceId: 'renew-node-a',
    emitEvents: false,
  });
  const resNodeB = new ProviderResilience(leasePolicy, {
    db: f.db,
    leaseTtlMs: 150,
    instanceId: 'renew-node-b',
    emitEvents: false,
  });

  let notifyLongStarted!: () => void;
  const longStarted = new Promise<void>(resolve => {
    notifyLongStarted = resolve;
  });
  const longCall = resNodeA.execute('renew-provider', { owner: 'tenant-a' }, async () => {
    notifyLongStarted();
    await sleep(450);
    return 'renewed-complete';
  });
  await longStarted;
  // Wait 320ms (> 2x initial 150ms leaseTtlMs) while longCall is still executing on Node A!
  await sleep(320);
  await assert.rejects(
    () => resNodeB.execute('renew-provider', { owner: 'tenant-b' }, async () => 'intruded'),
    (err: unknown) => err instanceof ProviderBudgetExceeded && err.reason === 'concurrency',
    'Periodic lease renewal must prevent a second instance from pruning an active long-running call',
  );
  assert.equal(await longCall, 'renewed-complete');
  // Once longCall finishes, lease is deleted immediately and Node B succeeds!
  assert.equal(await resNodeB.execute('renew-provider', { owner: 'tenant-b' }, async () => 'after-release'), 'after-release');

  // --- 2 & 3. ComputeRegistry outputSchema snapshot & mid-flight nonterminal reconciliation preservation ---
  let onMidFlightHangArrival: ((invocationId: string) => void) | undefined;
  const reviewComputeServer = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      const payload = JSON.parse(Buffer.concat(chunks).toString('utf8')) as { invocationId: string };
      if (req.url === '/async-evolve') {
        res.statusCode = 202;
        res.setHeader('content-type', 'application/json');
        res.end(JSON.stringify({ jobId: 'evolve-job-1', status: 'queued' }));
        return;
      }
      if (req.url === '/hang-reconcile') {
        onMidFlightHangArrival?.(payload.invocationId);
        // Hang past timeoutMs (500ms) without responding
        return;
      }
      res.statusCode = 200;
      res.end('{}');
    });
  });
  reviewComputeServer.listen(0, '127.0.0.1');
  await once(reviewComputeServer, 'listening');
  t.after(() => new Promise<void>(resolve => reviewComputeServer.close(() => resolve())));
  const reviewComputeUrl = `http://127.0.0.1:${(reviewComputeServer.address() as AddressInfo).port}`;

  const doc = mcpComputeOntology('1');
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map<string, () => Promise<Record<string, unknown>>>([
      ['ScoreFwaRisk', async () => ({ riskScore: 0.5 })],
      ['FlagSuspiciousClaim', async () => ({ flagged: true })],
    ]),
    new Map(),
  );
  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: doc.id, permission: 'manage_definition' },
    { resource: 'GateRollbackOps', permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const computeMeta = new Metadata(f.db, doc.id);
  const computeModel = await computeMeta.publish(doc, capabilities, f.publisher);

  const reviewOwner = 'review-regression-owner';
  const reviewPrincipal: Principal = {
    owner: reviewOwner,
    scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write', 'data:read', 'data:write'],
  };
  await setGrants(f.db, reviewOwner, [
    ...businessGrants(computeModel),
    { resource: doc.id, permission: 'view_definition' },
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  const reviewAccess = await Access.load(f.db, reviewPrincipal);
  const computeReg = new ComputeRegistry(f.db, { allowLocalHttp: true });

  // 2. Snapshot outputSchema at dispatch: re-registering endpoint mid-flight must NOT change in-flight callback schema!
  const evolvingEp = await computeReg.register(reviewAccess, computeModel, {
    name: 'evolving-async-ep',
    version: '1.0.0',
    kind: 'ml_model',
    executionMode: 'async_callback',
    endpointUrl: `${reviewComputeUrl}/async-evolve`,
    inputSchema: { type: 'object', additionalProperties: true },
    outputSchema: {
      type: 'object',
      required: ['scoreV1'],
      additionalProperties: false,
      properties: { scoreV1: { type: 'number' } },
    },
  });
  const inflightInv = await computeReg.invoke(reviewAccess, computeModel, {
    endpointId: evolvingEp.id,
    input: { claimId: 'CLM-EVOLVE' },
  });
  assert.equal(inflightInv.status, 'queued');

  // Mutate endpoint outputSchema in place to require scoreV2 while inflightInv is still queued!
  await computeReg.register(reviewAccess, computeModel, {
    name: 'evolving-async-ep',
    version: '1.0.0',
    kind: 'ml_model',
    executionMode: 'async_callback',
    endpointUrl: `${reviewComputeUrl}/async-evolve`,
    inputSchema: { type: 'object', additionalProperties: true },
    outputSchema: {
      type: 'object',
      required: ['scoreV2'],
      additionalProperties: false,
      properties: { scoreV2: { type: 'number' } },
    },
  });

  // Callback carrying scoreV2 MUST fail against inflightInv's snapshotted scoreV1 outputSchema!
  await assert.rejects(
    () =>
      computeReg.completeInvocation(reviewAccess, computeModel, {
        invocationId: inflightInv.id,
        status: 'succeeded',
        result: { scoreV2: 0.88 },
      }),
    (err: unknown) => err instanceof InvalidInput && /scoreV1|additional property/i.test(err.message),
  );
  // Callback matching original scoreV1 contract succeeds!
  const completedV1 = await computeReg.completeInvocation(reviewAccess, computeModel, {
    invocationId: inflightInv.id,
    status: 'succeeded',
    result: { scoreV1: 0.88 },
  });
  assert.equal(completedV1.status, 'succeeded');
  assert.deepEqual(completedV1.result, { scoreV1: 0.88 });

  // 3. Mid-flight nonterminal reconciliation ('running' + externalJobId) preserved when dispatch POST times out!
  const hangReconcileEp = await computeReg.register(reviewAccess, computeModel, {
    name: 'hang-reconcile-ep',
    version: '1.0.0',
    kind: 'optimizer',
    executionMode: 'async_callback',
    endpointUrl: `${reviewComputeUrl}/hang-reconcile`,
    timeoutMs: 500,
    inputSchema: { type: 'object', additionalProperties: true },
    outputSchema: { type: 'object', additionalProperties: true },
  });

  let arrivedInvId!: string;
  let notifyHangArrived!: () => void;
  const hangArrived = new Promise<void>(resolve => {
    notifyHangArrived = resolve;
  });
  onMidFlightHangArrival = id => {
    arrivedInvId = id;
    notifyHangArrived();
  };

  const pendingDispatch = computeReg.invoke(reviewAccess, computeModel, {
    endpointId: hangReconcileEp.id,
    input: { batch: 1 },
  });
  await hangArrived;

  // Reconcile to 'running' with confirmed externalJobId BEFORE the 500ms POST timeout fires!
  const midFlightReconciled = await computeReg.reconcileInvocation(reviewAccess, computeModel, {
    invocationId: arrivedInvId,
    status: 'running',
    externalJobId: 'confirmed-running-job-999',
  });
  assert.equal(midFlightReconciled.status, 'running');
  assert.equal(midFlightReconciled.externalJobId, 'confirmed-running-job-999');

  const settledAfterTimeout = await pendingDispatch;
  assert.equal(
    settledAfterTimeout.status,
    'running',
    'Dispatch timeout settlement must not overwrite nonterminal reconciled status with unknown',
  );
  assert.equal(
    settledAfterTimeout.externalJobId,
    'confirmed-running-job-999',
    'Dispatch timeout settlement must not clobber reconciled externalJobId with null',
  );

  // --- 4. MCP tasks/list cursor preserves full PostgreSQL microsecond precision across same-millisecond tasks ---
  const microToken = 'micro-cursor-token-'.repeat(3);
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: microToken,
  });
  const host = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: (r: unknown) => r },
    doc.id,
    async supplied => {
      if (supplied === microToken) return reviewPrincipal;
      throw new Error('Unauthorized');
    },
  );
  const mcpServer = host.app.listen(0, '127.0.0.1');
  await once(mcpServer, 'listening');
  t.after(() => new Promise<void>(resolve => mcpServer.close(() => resolve())));
  const mcpPort = (mcpServer.address() as AddressInfo).port;

  const t1Id = '00000000-0000-4000-8000-000000000901';
  const t2Id = '00000000-0000-4000-8000-000000000902';
  const t3Id = '00000000-0000-4000-8000-000000000903';
  const microTimestamps = [
    [t1Id, '2026-12-01T12:00:00.123900Z', 'req-micro-1'],
    [t2Id, '2026-12-01T12:00:00.123500Z', 'req-micro-2'],
    [t3Id, '2026-12-01T12:00:00.123100Z', 'req-micro-3'],
  ] as const;
  for (const [id, ts, reqId] of microTimestamps) {
    await f.db.query(
      `INSERT INTO ${f.db.schema}.tasks
         (id, owner, ontology, release, state, request_id, input_digest, scopes, input, created_at, updated_at)
       VALUES ($1, $2, $3, $4, 'submitted', $5, $6, $7::jsonb, $8::jsonb, $9::timestamptz, $9::timestamptz)`,
      [
        id,
        reviewOwner,
        doc.id,
        computeModel.release,
        reqId,
        digest(reqId),
        JSON.stringify(reviewPrincipal.scopes),
        JSON.stringify({ requestId: reqId, message: reqId }),
        ts,
      ],
    );
  }

  let seq = 1;
  const callListTasks = async (cursor?: string) => {
    const resp = await fetch(`http://127.0.0.1:${mcpPort}/mcp/admin`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${microToken}`,
        host: 'localhost',
        'content-type': 'application/json',
        accept: 'application/json, text/event-stream',
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: seq++,
        method: 'tasks/list',
        params: { limit: 1, ...(cursor ? { cursor } : {}) },
      }),
    });
    assert.equal(resp.status, 200);
    return (await resp.json()) as { result: { tasks: Array<{ taskId: string }>; nextCursor?: string } };
  };

  const p1 = await callListTasks();
  assert.equal(p1.result.tasks[0]?.taskId, t1Id);
  assert.ok(p1.result.nextCursor);
  const p2 = await callListTasks(p1.result.nextCursor);
  assert.equal(p2.result.tasks[0]?.taskId, t2Id, 'Same-millisecond task .123500Z must not be skipped after .123900Z');
  assert.ok(p2.result.nextCursor);
  const p3 = await callListTasks(p2.result.nextCursor);
  assert.equal(p3.result.tasks[0]?.taskId, t3Id, 'Same-millisecond task .123100Z must not be skipped after .123500Z');
  assert.equal(p3.result.nextCursor, undefined);

  // --- 5 & 6. ComponentPackageApplier duplicate connection rejection + concurrent absent-connection serialization ---
  const gateMeta = new Metadata(f.db, 'GateRollbackOps');
  const gateModel = await gateMeta.publish(overlayGateOntology('1'), emptyBindings, f.publisher);
  await setGrants(f.db, reviewOwner, [
    ...businessGrants(gateModel),
    { resource: 'GateRollbackOps', permission: 'view_definition' },
    { resource: 'GateRollbackOps', permission: 'edit_definition' },
    { resource: 'GateRollbackOps', permission: 'manage_definition' },
  ]);
  const gateAccess = await Access.load(f.db, reviewPrincipal);

  // 6. Reject duplicate dataConnection names in both createOverlayPackageManifest and verifyOverlayPackageManifest!
  assert.throws(
    () =>
      createOverlayPackageManifest({
        product: 'dup-conn-overlay',
        version: '1.0.0',
        solutionId: 'gaterollback',
        ontology: 'GateRollbackOps',
        overlay: {
          format: 'mdn-solution-overlay-v1',
          customerId: 'dup',
          parameters: {},
          dataConnections: [
            { name: 'dup_conn', kind: 'http_json', config: { url: 'http://127.0.0.1:19300/a' } },
            { name: 'dup_conn', kind: 'http_json', config: { url: 'http://127.0.0.1:19300/b' } },
          ],
          datasourcePropertyOverrides: {},
          pipelineInputOverrides: {},
          extraRequiredPolicies: [],
        },
        compatibility: { foundry: '>=0.14.0 <1.0.0' },
      }),
    (err: unknown) => err instanceof InvalidInput && /duplicate dataConnection name/i.test(err.message),
  );

  const validSingle = createOverlayPackageManifest({
    product: 'dup-conn-overlay',
    version: '1.0.0',
    solutionId: 'gaterollback',
    ontology: 'GateRollbackOps',
    overlay: {
      format: 'mdn-solution-overlay-v1',
      customerId: 'dup',
      parameters: {},
      dataConnections: [{ name: 'dup_conn', kind: 'http_json', config: { url: 'http://127.0.0.1:19300/a' } }],
      datasourcePropertyOverrides: {},
      pipelineInputOverrides: {},
      extraRequiredPolicies: [],
    },
    compatibility: { foundry: '>=0.14.0 <1.0.0' },
  });
  const tamperedDupOverlay = {
    ...validSingle.overlay,
    dataConnections: [
      ...validSingle.overlay.dataConnections,
      { ...validSingle.overlay.dataConnections[0]!, config: { ...validSingle.overlay.dataConnections[0]!.config, url: 'http://127.0.0.1:19300/b' } },
    ],
  };
  const tamperedRaw = {
    ...validSingle,
    overlay: tamperedDupOverlay,
    packageDigest: digest({
      format: validSingle.format,
      kind: validSingle.kind,
      product: validSingle.product,
      version: validSingle.version,
      solutionId: validSingle.solutionId,
      ontology: validSingle.ontology,
      overlay: tamperedDupOverlay,
      compatibility: validSingle.compatibility,
      migration: validSingle.migration,
    }),
  };
  assert.throws(
    () => verifyOverlayPackageManifest(tamperedRaw),
    (err: unknown) => err instanceof InvalidInput && /duplicate dataConnection name/i.test(err.message),
  );

  // 5. Two concurrent connection-only overlays with different products registering the same absent DataConnection!
  const dcOpts: DataConnectionOptions = {
    allowedInputRoots: [],
    snapshotStorageRoot: '/tmp',
    allowLocalHttp: true,
  };
  const dcs = new DataConnections(f.db, { allowedInputRoots: [], allowLocalHttp: true });
  const applier = new ComponentPackageApplier(f.db, { dataConnections: dcOpts });

  const concurrentOverlayOne = createOverlayPackageManifest({
    product: 'concurrent-overlay-one',
    version: '1.0.0',
    solutionId: 'gaterollback',
    ontology: 'GateRollbackOps',
    overlay: {
      format: 'mdn-solution-overlay-v1',
      customerId: 'one',
      parameters: {},
      dataConnections: [
        { name: 'shared_absent_conn', kind: 'http_json', config: { url: 'http://127.0.0.1:19301/one' } },
      ],
      datasourcePropertyOverrides: {},
      pipelineInputOverrides: {},
      extraRequiredPolicies: [],
    },
    compatibility: { foundry: '>=0.14.0 <1.0.0' },
  });
  const concurrentOverlayTwo = createOverlayPackageManifest({
    product: 'concurrent-overlay-two',
    version: '1.0.0',
    solutionId: 'gaterollback',
    ontology: 'GateRollbackOps',
    overlay: {
      format: 'mdn-solution-overlay-v1',
      customerId: 'two',
      parameters: {},
      dataConnections: [
        { name: 'shared_absent_conn', kind: 'http_json', config: { url: 'http://127.0.0.1:19302/two' } },
      ],
      datasourcePropertyOverrides: {},
      pipelineInputOverrides: {},
      extraRequiredPolicies: [],
    },
    compatibility: { foundry: '>=0.14.0 <1.0.0' },
  });

  const prepOne = await applier.prepareOverlayPackage(gateMeta, emptyBindings, gateAccess, {
    manifest: concurrentOverlayOne,
  });
  const prepTwo = await applier.prepareOverlayPackage(gateMeta, emptyBindings, gateAccess, {
    manifest: concurrentOverlayTwo,
  });

  // Activate both concurrently when shared_absent_conn does not exist yet!
  await Promise.all([
    applier.activatePreparedComponent(gateMeta, emptyBindings, gateAccess, prepOne),
    applier.activatePreparedComponent(gateMeta, emptyBindings, gateAccess, prepTwo),
  ]);

  const activeConnsAfterBoth = await dcs.list(gateAccess, gateModel);
  assert.equal(activeConnsAfterBoth.length, 1);
  const winningUrl = (activeConnsAfterBoth[0]!.config as { url: string }).url;
  const [firstProduct, secondProduct, firstExpectedUrl] =
    winningUrl === 'http://127.0.0.1:19302/two'
      ? ['concurrent-overlay-one', 'concurrent-overlay-two', 'http://127.0.0.1:19301/one']
      : ['concurrent-overlay-two', 'concurrent-overlay-one', 'http://127.0.0.1:19302/two'];

  // Rolling back the second-committed overlay MUST restore the first overlay's connection (NOT delete it!)
  await applier.rollbackComponentPackage(gateMeta, emptyBindings, gateAccess, {
    ontology: 'GateRollbackOps',
    kind: 'overlay',
    product: secondProduct,
  });
  const afterSecondRollback = await dcs.list(gateAccess, gateModel);
  assert.equal(
    afterSecondRollback.length,
    1,
    'Advisory lock serialization must preserve first concurrent overlay connection on second overlay rollback',
  );
  assert.equal((afterSecondRollback[0]!.config as { url: string }).url, firstExpectedUrl);

  // Rolling back the first-committed overlay now deletes shared_absent_conn cleanly!
  await applier.rollbackComponentPackage(gateMeta, emptyBindings, gateAccess, {
    ontology: 'GateRollbackOps',
    kind: 'overlay',
    product: firstProduct,
  });
  assert.equal((await dcs.list(gateAccess, gateModel)).length, 0);
});
