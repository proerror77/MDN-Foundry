import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { Conflict, PermissionDenied, type Principal } from '../packages/core/identity.js';
import {
  foundryActionRid,
  foundryComputeEndpointRid,
  foundryFunctionRid,
  foundryModelArtifactRid,
  foundryTrainingRunRid,
} from '../packages/core/rid.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { CandidateBundles } from '../packages/runtime/candidate-bundles.js';
import { registerFunctionComponent } from '../packages/runtime/component-packages.js';
import {
  ComputeRegistry,
  SqliteMlOutcomeStore,
  type InvokeComputeResult,
  type PredictionOutcomeRecord,
} from '../packages/runtime/compute-registry.js';
import type { FunctionContext } from '../packages/runtime/functions.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { OntologyClient } from '../packages/sdk/client.js';
import { fixture } from './platform-fixture.js';

function sha256(text: string): string {
  return createHash('sha256').update(text, 'utf8').digest('hex');
}

function mlRegistryOntology(version = '1'): OntologyDocument {
  return {
    id: 'MlLifecycleOps',
    version,
    objectTypes: [
      {
        apiName: 'Claim',
        displayName: 'Claim',
        description: 'Insurance claim scored by ML models',
        primaryKey: 'id',
        titleProperty: 'claimNo',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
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
        apiName: 'ScoreClaimMl',
        description: 'Score claim via governed ComputeRegistry ML endpoint',
        parameters: {
          type: 'object',
          properties: {
            claimId: { type: 'string' },
            amount: { type: 'number' },
            endpointName: { type: 'string' },
          },
          required: ['claimId', 'amount'],
        },
        returns: { type: 'object' },
        dependencies: { objectTypes: ['Claim'] },
      },
      {
        apiName: 'FlagHighRiskClaim',
        description: 'Flag claim based on ScoreClaimMl',
        parameters: { type: 'object', properties: { claimId: { type: 'string' } }, required: ['claimId'] },
        returns: { type: 'object' },
        edits: true,
        dependencies: { functions: ['ScoreClaimMl'] },
      },
    ],
    actionTypes: [
      {
        apiName: 'EscalateClaimMl',
        description: 'Escalate ML-flagged claim',
        parameters: { type: 'object', properties: { claim: { type: 'string' } }, required: ['claim'] },
        objectParameters: { claim: 'Claim' },
        function: 'FlagHighRiskClaim',
        submissionCriteria: [],
      },
    ],
    dataSources: [],
    agentProfiles: [
      {
        apiName: 'MlRiskAnalyst',
        terms: ['ml', 'risk', 'claim'],
        objects: ['Claim'],
        functions: ['ScoreClaimMl', 'FlagHighRiskClaim'],
        actions: ['EscalateClaimMl'],
      },
    ],
  };
}

async function callMcp(baseUrl: string, token: string, method: string, params?: unknown) {
  const res = await fetch(`${baseUrl}/mcp/admin`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
      accept: 'application/json, text/event-stream',
    },
    body: JSON.stringify({ jsonrpc: '2.0', id: randomUUID(), method, ...(params !== undefined ? { params } : {}) }),
  });
  const data = (await res.json()) as {
    result?: { tools?: { name: string }[]; content?: { text: string }[]; isError?: boolean };
    error?: { code: number; message: string; data?: unknown };
  };
  return { status: res.status, data };
}

test('Item #98.1 — TrainingRun lifecycle, immutable ModelArtifact 409 Conflict & DB immutability trigger, and RLS isolation', async t => {
  const f = await fixture();
  t.after(f.close);

  // Install owner isolation RLS to verify all new ml_* tables participate in Postgres RLS!
  await installOwnerIsolation(f.db);
  await assertOwnerIsolation(f.db);

  const doc = mlRegistryOntology('1');
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map<string, (input: Record<string, unknown>, ctx: FunctionContext) => Promise<Record<string, unknown>>>([
      ['ScoreClaimMl', async () => ({ score: 0.5 })],
      ['FlagHighRiskClaim', async () => ({ flagged: true })],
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

  const alicePrincipal: Principal = { owner: 'ml-alice', scopes: ['ontology:read', 'ontology:write'] };
  const bobPrincipal: Principal = { owner: 'ml-bob', scopes: ['ontology:read', 'ontology:write'] };
  for (const p of [alicePrincipal, bobPrincipal]) {
    await setGrants(f.db, p.owner, [
      ...businessGrants(model),
      { resource: doc.id, permission: 'view_definition' },
      { resource: doc.id, permission: 'edit_definition' },
      { resource: doc.id, permission: 'manage_definition' },
    ]);
  }
  const alice = await Access.load(f.db, alicePrincipal, undefined, [doc.id]);
  const bob = await Access.load(f.db, bobPrincipal, undefined, [doc.id]);

  const registry = new ComputeRegistry(f.db, { allowLocalHttp: true });

  // 1. TrainingRun lifecycle: queued -> running -> succeeded + terminal 409 protection
  const datasetDigest = sha256('claims-dataset-snapshot-2026-12-09');
  const featureSpecDigest = sha256('fwa-features-v3');
  const gpuInvocationId = randomUUID();
  const run1 = await registry.registerTrainingRun(alice, model, {
    modelName: 'fwa-risk-xgb',
    targetVersion: '1.0.0',
    datasetSnapshotDigest: datasetDigest,
    featureSpecDigest,
    hyperparameters: { maxDepth: 6, eta: 0.05, numRound: 400 },
    computeEndpointName: 'gpu-xgb-trainer',
    invocationId: gpuInvocationId,
    status: 'queued',
    metadata: { team: 'siu-ml' },
  });
  assert.equal(run1.status, 'queued');
  assert.equal(run1.rid, foundryTrainingRunRid(run1.id));
  assert.equal(run1.datasetSnapshotDigest, datasetDigest);
  assert.equal(run1.featureSpecDigest, featureSpecDigest);
  assert.equal(run1.computeEndpointName, 'gpu-xgb-trainer');
  assert.equal(run1.invocationId, gpuInvocationId);
  assert.equal(run1.startedAt, null);
  assert.equal(run1.completedAt, null);

  const runningRun = await registry.completeTrainingRun(alice, model, {
    trainingRunId: run1.id,
    status: 'running',
    metrics: { epoch: 1, trainLoss: 0.42 },
  });
  assert.equal(runningRun.status, 'running');
  assert.ok(runningRun.startedAt);
  assert.equal(runningRun.completedAt, null);

  const succeededRun = await registry.completeTrainingRun(alice, model, {
    trainingRunId: run1.id,
    status: 'succeeded',
    metrics: { auc: 0.942, f1: 0.881 },
  });
  assert.equal(succeededRun.status, 'succeeded');
  assert.ok(succeededRun.completedAt);
  assert.equal(succeededRun.metrics.auc, 0.942);
  assert.equal(succeededRun.metrics.trainLoss, 0.42);

  // Terminal training run cannot be mutated/transitioned again (409 Conflict)
  await assert.rejects(
    () => registry.completeTrainingRun(alice, model, { trainingRunId: run1.id, status: 'failed', error: 'late fail' }),
    Conflict,
  );

  // Cancelled & failed training run paths
  const run2 = await registry.registerTrainingRun(alice, model, {
    modelName: 'fwa-risk-xgb',
    targetVersion: '1.1.0',
    status: 'running',
  });
  assert.equal(run2.status, 'running');
  assert.ok(run2.startedAt);
  const cancelledRun = await registry.completeTrainingRun(alice, model, {
    trainingRunId: run2.id,
    status: 'cancelled',
    error: 'preempted by priority job',
  });
  assert.equal(cancelledRun.status, 'cancelled');
  assert.equal(cancelledRun.error, 'preempted by priority job');

  const aliceRuns = await registry.listTrainingRuns(alice, model, { modelName: 'fwa-risk-xgb' });
  assert.equal(aliceRuns.length, 2);

  // RLS isolation: Bob cannot see Alice's training runs
  const bobRuns = await registry.listTrainingRuns(bob, model);
  assert.equal(bobRuns.length, 0);
  await assert.rejects(() => registry.getTrainingRun(bob, model, run1.id), /not found/i);

  // 2. Immutable ModelArtifact creation, strict 409 on digest/payload conflict, idempotency, and DB trigger!
  const digestV1 = sha256('fwa-risk-xgb-v1.0.0-weights-bytes');
  const digestV1Tampered = sha256('fwa-risk-xgb-v1.0.0-tampered-bytes');

  const artV1 = await registry.registerModelArtifact(alice, model, {
    artifactDigest: digestV1,
    modelName: 'fwa-risk-xgb',
    modelVersion: '1.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://mdn-models/fwa-risk-xgb/1.0.0/weights.tar.gz',
    trainingRunId: run1.id,
    evalSummary: { auc: 0.942, calibrationBrier: 0.041 },
    metadata: { framework: 'xgboost', format: 'ubj' },
  });
  assert.equal(artV1.duplicate, false);
  assert.equal(artV1.artifactDigest, digestV1);
  assert.equal(artV1.rid, foundryModelArtifactRid(digestV1));
  assert.equal(artV1.trainingRunId, run1.id);

  // Exact same (modelName, modelVersion, artifactDigest, payload) is idempotent (duplicate: true)
  const artV1Idempotent = await registry.registerModelArtifact(alice, model, {
    artifactDigest: digestV1,
    modelName: 'fwa-risk-xgb',
    modelVersion: '1.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://mdn-models/fwa-risk-xgb/1.0.0/weights.tar.gz',
    trainingRunId: run1.id,
    evalSummary: { auc: 0.942, calibrationBrier: 0.041 },
    metadata: { framework: 'xgboost', format: 'ubj' },
  });
  assert.equal(artV1Idempotent.duplicate, true);
  assert.equal(artV1Idempotent.id, artV1.id);

  // Re-registering same (modelName, modelVersion) with DIFFERENT artifactDigest MUST fail closed with Conflict (409)!
  await assert.rejects(
    () =>
      registry.registerModelArtifact(alice, model, {
        artifactDigest: digestV1Tampered,
        modelName: 'fwa-risk-xgb',
        modelVersion: '1.0.0',
        artifactKind: 'weights_bundle',
        artifactUri: 's3://mdn-models/fwa-risk-xgb/1.0.0/weights-tampered.tar.gz',
        trainingRunId: run1.id,
      }),
    (err: unknown) => err instanceof Conflict && /different artifactDigest/i.test(err.message),
  );

  // Re-registering same (modelName, modelVersion, artifactDigest) with DIFFERENT payload (e.g. URI/evalSummary) MUST also fail closed with Conflict (409)!
  await assert.rejects(
    () =>
      registry.registerModelArtifact(alice, model, {
        artifactDigest: digestV1,
        modelName: 'fwa-risk-xgb',
        modelVersion: '1.0.0',
        artifactKind: 'weights_bundle',
        artifactUri: 's3://evil-bucket/fwa-risk-xgb/1.0.0/weights.tar.gz',
        trainingRunId: run1.id,
        evalSummary: { auc: 0.999 },
      }),
    (err: unknown) => err instanceof Conflict && /different payload/i.test(err.message),
  );

  // DB-level immutability trigger MUST reject direct SQL UPDATE and DELETE on ml_model_artifacts!
  await assert.rejects(
    () =>
      f.db.query(
        `UPDATE ${f.db.schema}.ml_model_artifacts SET artifact_uri = 's3://hacked/weights.tar.gz' WHERE id = $1`,
        [artV1.id],
      ),
    /immutable/i,
  );
  await assert.rejects(
    () => f.db.query(`DELETE FROM ${f.db.schema}.ml_model_artifacts WHERE id = $1`, [artV1.id]),
    /immutable/i,
  );

  // Bob cannot link to Alice's trainingRunId (cross-tenant isolation) or see Alice's artifacts
  await assert.rejects(
    () =>
      registry.registerModelArtifact(bob, model, {
        artifactDigest: sha256('bob-model-v1'),
        modelName: 'bob-model',
        modelVersion: '1.0.0',
        artifactKind: 'onnx_model',
        artifactUri: 's3://bob/model.onnx',
        trainingRunId: run1.id,
      }),
    /not found/i,
  );
  assert.equal((await registry.listModelArtifacts(bob, model)).length, 0);
});

test('Item #98.2 — EndpointModelBinding activation, atomic promotion switch, rollback, overwrite protection, and ResourceCatalog lineage', async t => {
  const f = await fixture();
  t.after(f.close);

  const doc = mlRegistryOntology('1');
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map<string, (input: Record<string, unknown>, ctx: FunctionContext) => Promise<Record<string, unknown>>>([
      ['ScoreClaimMl', async () => ({ riskScore: 0.8 })],
      ['FlagHighRiskClaim', async () => ({ flagged: true })],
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

  const aliceToken = 'alice-ml-binding-token-'.repeat(2);
  const alicePrincipal: Principal = {
    owner: 'ml-binding-alice',
    scopes: ['ontology:read', 'ontology:write'],
  };
  await setGrants(f.db, alicePrincipal.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'view_definition' },
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);

  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: aliceToken,
  });
  const runtime = { ...capabilities, projectTaskResult: (result: unknown) => result };
  const host = createHostApp(
    config,
    f.db,
    runtime,
    doc.id,
    async (supplied) => {
      if (supplied === aliceToken) return alicePrincipal;
      throw new Error('Unauthorized');
    },
    undefined,
    {
      dataConnections: {
        allowedInputRoots: [],
        snapshotStorageRoot: '/tmp',
        allowLocalHttp: true,
      },
    },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const client = new OntologyClient({ baseUrl, token: aliceToken, ontology: doc.id });

  // Register training run + 3 immutable model artifacts (v1, v2, v3-never-bound)
  const runV1 = await client.registerTrainingRun<{ id: string; rid: string }>({
    modelName: 'fwa-scorer',
    targetVersion: '1.0.0',
    datasetSnapshotDigest: sha256('snap-v1'),
    status: 'running',
  });
  await client.completeTrainingRun({ trainingRunId: runV1.id, status: 'succeeded', metrics: { auc: 0.91 } });

  const digestV1 = sha256('fwa-scorer-weights-1.0.0');
  const digestV2 = sha256('fwa-scorer-weights-2.0.0');
  const digestV3 = sha256('fwa-scorer-weights-3.0.0');

  const artV1 = await client.registerModelArtifact<{ id: string; rid: string; artifactDigest: string }>({
    artifactDigest: digestV1,
    modelName: 'fwa-scorer',
    modelVersion: '1.0.0',
    artifactKind: 'onnx_model',
    artifactUri: 'oci://registry.example.com/models/fwa-scorer:1.0.0',
    trainingRunId: runV1.id,
    evalSummary: { auc: 0.91 },
  });
  const artV2 = await client.registerModelArtifact<{ id: string; rid: string; artifactDigest: string }>({
    artifactDigest: digestV2,
    modelName: 'fwa-scorer',
    modelVersion: '2.0.0',
    artifactKind: 'onnx_model',
    artifactUri: 'oci://registry.example.com/models/fwa-scorer:2.0.0',
    evalSummary: { auc: 0.95 },
  });
  await client.registerModelArtifact({
    artifactDigest: digestV3,
    modelName: 'fwa-scorer',
    modelVersion: '3.0.0',
    artifactKind: 'onnx_model',
    artifactUri: 'oci://registry.example.com/models/fwa-scorer:3.0.0',
  });

  // Backward compatibility: unbound endpoint CAN be updated in place via registerComputeEndpoint
  const unboundEp = await client.registerComputeEndpoint<{ id: string; activeModelBinding: unknown }>({
    name: 'legacy-unbound-scorer',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: 'http://127.0.0.1:18080/score-v1',
    boundFunctions: ['ScoreClaimMl'],
  });
  assert.equal(unboundEp.activeModelBinding, null);
  const unboundEpUpdated = await client.registerComputeEndpoint<{ id: string; endpointUrl: string }>({
    name: 'legacy-unbound-scorer',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: 'http://127.0.0.1:18080/score-v2',
    boundFunctions: ['ScoreClaimMl'],
  });
  assert.equal(unboundEpUpdated.id, unboundEp.id);
  assert.equal(unboundEpUpdated.endpointUrl, 'http://127.0.0.1:18080/score-v2');

  // Register governed ML endpoint and bind to immutable ModelArtifact v1
  const governedEp = await client.registerComputeEndpoint<{ id: string; rid: string }>({
    name: 'fwa-prod-scorer',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: 'http://127.0.0.1:18081/score',
    boundFunctions: ['ScoreClaimMl'],
  });
  const bindV1 = await client.bindEndpointModel<{
    binding: { id: string; bindingStatus: string; artifactDigest: string; modelVersion: string };
    previousBinding: null;
    unchanged: boolean;
  }>({
    endpointId: governedEp.id,
    artifactDigest: digestV1,
    reason: 'Initial production release v1.0.0',
  });
  assert.equal(bindV1.unchanged, false);
  assert.equal(bindV1.binding.bindingStatus, 'active');
  assert.equal(bindV1.binding.artifactDigest, digestV1);
  assert.equal(bindV1.previousBinding, null);

  // Silent mutable overwrite of model-bound endpoint version MUST fail closed with 409 Conflict!
  const overwriteRes = await fetch(`${baseUrl}/ontology/services/register_compute_endpoint`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${aliceToken}`,
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      name: 'fwa-prod-scorer',
      version: '1.0.0',
      kind: 'ml_model',
      endpointUrl: 'http://127.0.0.1:18081/silently-mutated',
      boundFunctions: ['ScoreClaimMl'],
    }),
  });
  assert.equal(overwriteRes.status, 409, 'Expected 409 Conflict when silently mutating a model-bound endpoint version');

  // Registering an EXPLICIT NEW endpoint version (2.0.0) succeeds cleanly!
  const governedEpV2 = await client.registerComputeEndpoint<{
    id: string;
    version: string;
    activeModelBinding: { artifactDigest: string; modelVersion: string } | null;
  }>({
    name: 'fwa-prod-scorer',
    version: '2.0.0',
    kind: 'ml_model',
    endpointUrl: 'http://127.0.0.1:18082/score',
    boundFunctions: ['ScoreClaimMl'],
    modelArtifactDigest: digestV2,
  });
  assert.equal(governedEpV2.version, '2.0.0');
  assert.equal(governedEpV2.activeModelBinding?.artifactDigest, digestV2);
  assert.equal(governedEpV2.activeModelBinding?.modelVersion, '2.0.0');

  // Atomic promotion switch on fwa-prod-scorer@1.0.0: v1 -> v2 (v1 becomes superseded, v2 becomes active)
  const promoV2 = await client.bindEndpointModel<{
    binding: { id: string; bindingStatus: string; artifactDigest: string; previousBindingId: string | null };
    previousBinding: { id: string; bindingStatus: string; artifactDigest: string } | null;
  }>({
    endpointId: governedEp.id,
    artifactDigest: digestV2,
    transition: 'promote',
    reason: 'Promote AUC 0.95 candidate',
  });
  assert.equal(promoV2.binding.bindingStatus, 'active');
  assert.equal(promoV2.binding.artifactDigest, digestV2);
  assert.equal(promoV2.binding.previousBindingId, bindV1.binding.id);
  assert.equal(promoV2.previousBinding?.id, bindV1.binding.id);
  assert.equal(promoV2.previousBinding?.bindingStatus, 'superseded');

  // Rollback to never-bound artifact v3 MUST fail closed (409)!
  const badRollbackRes = await fetch(`${baseUrl}/ontology/services/rollback_endpoint_model`, {
    method: 'POST',
    headers: { authorization: `Bearer ${aliceToken}`, 'content-type': 'application/json' },
    body: JSON.stringify({ endpointId: governedEp.id, targetArtifactDigest: digestV3 }),
  });
  assert.equal(badRollbackRes.status, 409, 'Expected 409 Conflict rolling back to never-bound artifact');

  // Atomic rollback to prior bound immutable ModelArtifact digest v1 (v2 marked rolled_back, new active points to v1!)
  const rollbackToV1 = await client.rollbackEndpointModel<{
    binding: { id: string; bindingStatus: string; artifactDigest: string; modelVersion: string; previousBindingId: string | null };
    previousBinding: { id: string; bindingStatus: string; artifactDigest: string } | null;
  }>({
    endpointId: governedEp.id,
    targetArtifactDigest: digestV1,
    reason: 'Latency regression observed in v2.0.0',
  });
  assert.equal(rollbackToV1.binding.bindingStatus, 'active');
  assert.equal(rollbackToV1.binding.artifactDigest, digestV1);
  assert.equal(rollbackToV1.binding.modelVersion, '1.0.0');
  assert.equal(rollbackToV1.binding.previousBindingId, promoV2.binding.id);
  assert.equal(rollbackToV1.previousBinding?.id, promoV2.binding.id);
  assert.equal(rollbackToV1.previousBinding?.bindingStatus, 'rolled_back');

  // Full binding history shows all 3 transitions: active (v1), rolled_back (v2), superseded (v1)
  const bindingsHistory = await client.listEndpointModelBindings<{
    id: string;
    bindingStatus: string;
    artifactDigest: string;
  }>({ endpointId: governedEp.id });
  assert.equal(bindingsHistory.items.length, 3);
  assert.deepEqual(
    bindingsHistory.items.map(b => [b.bindingStatus, b.artifactDigest]),
    [
      ['active', digestV1],
      ['rolled_back', digestV2],
      ['superseded', digestV1],
    ],
  );

  // ResourceCatalog & ResourceLineage trace training-run -> model-artifact -> compute-endpoint -> function -> action!
  const lineage = await client.resourceLineage<{ nodes: { rid: string; kind: string }[] }>({
    rid: runV1.rid,
    direction: 'downstream',
    maxDepth: 6,
  });
  const lineageRids = new Set(lineage.nodes.map(n => n.rid));
  assert.ok(lineageRids.has(runV1.rid), 'Lineage should include training-run RID');
  assert.ok(lineageRids.has(artV1.rid), 'Lineage should include model-artifact RID');
  assert.ok(lineageRids.has(foundryComputeEndpointRid(governedEp.id)), 'Lineage should include bound compute-endpoint RID');
  assert.ok(lineageRids.has(foundryFunctionRid(doc.id, 'ScoreClaimMl')), 'Lineage should include bound Function RID');
  assert.ok(lineageRids.has(foundryActionRid(doc.id, 'EscalateClaimMl')), 'Lineage should include downstream Action RID');
  assert.ok(!lineageRids.has(artV2.rid), 'v2 artifact is unrelated to runV1');
});

test('Item #98.3 — Function context.compute.invoke() provenance (declared + FDE sandbox), recordComputeOutcome feedback loop, and live MCP tools', async t => {
  const f = await fixture();
  t.after(f.close);

  // Mock ML serving endpoint capturing headers and returning scores keyed by active model header
  const receivedCalls: { headers: Record<string, string | string[] | undefined>; body: Record<string, unknown> }[] = [];
  const mlServer = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown>;
      receivedCalls.push({ headers: req.headers, body });
      res.setHeader('content-type', 'application/json');
      if (req.url === '/fail') {
        res.statusCode = 500;
        res.end(JSON.stringify({ error: 'model crashed' }));
        return;
      }
      const amount = Number((body.input as { amount?: number })?.amount ?? 0);
      const modelVer = String(req.headers['x-mdn-model-version'] ?? 'unbound');
      res.statusCode = 200;
      res.end(
        JSON.stringify({
          riskScore: modelVer === '2.0.0' ? (amount > 10000 ? 0.97 : 0.08) : (amount > 10000 ? 0.89 : 0.14),
          servedVersion: modelVer,
        }),
      );
    });
  });
  mlServer.listen(0, '127.0.0.1');
  await once(mlServer, 'listening');
  t.after(() => new Promise<void>(resolve => mlServer.close(() => resolve())));
  const mlBaseUrl = `http://127.0.0.1:${(mlServer.address() as AddressInfo).port}`;

  const doc = mlRegistryOntology('1');
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map<string, (input: Record<string, unknown>, ctx: FunctionContext) => Promise<Record<string, unknown>>>([
      [
        'ScoreClaimMl',
        async (input, ctx) => {
          assert.ok(ctx.compute, 'Expected context.compute bridge to be attached');
          const inv = await ctx.compute.invoke(
            String(input.endpointName ?? 'fwa-live-scorer'),
            { claimId: input.claimId, amount: input.amount },
          );
          return {
            claimId: input.claimId,
            prediction: inv.result,
            invocationId: inv.invocationId,
            modelArtifactDigest: inv.modelArtifactDigest,
            modelName: inv.modelName,
            modelVersion: inv.modelVersion,
          };
        },
      ],
      ['FlagHighRiskClaim', async () => ({ flagged: true })],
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

  const adminToken = 'ml-prov-admin-token-'.repeat(2);
  const adminPrincipal: Principal = {
    owner: 'ml-prov-admin',
    scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
  };
  await setGrants(f.db, adminPrincipal.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'view_definition' },
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);

  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: adminToken,
  });
  const runtime = { ...capabilities, projectTaskResult: (result: unknown) => result };
  const host = createHostApp(
    config,
    f.db,
    runtime,
    doc.id,
    async (supplied) => {
      if (supplied === adminToken) return adminPrincipal;
      throw new Error('Unauthorized');
    },
    undefined,
    {
      dataConnections: {
        allowedInputRoots: [],
        snapshotStorageRoot: '/tmp',
        allowLocalHttp: true,
      },
    },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const client = new OntologyClient({ baseUrl, token: adminToken, ontology: doc.id });

  // 1. Register an FDE sandboxed QuickJS function that calls ctx.compute.invoke() and returns full model provenance!
  const fdeSource = `async function scoreClaimFdeMl(input, ctx) {
    const inv = await ctx.compute.invoke('fwa-live-scorer', { claimId: input.claimId, amount: input.amount });
    return {
      claimId: input.claimId,
      score: inv.result.riskScore,
      invocationId: inv.invocationId,
      modelArtifactDigest: inv.modelArtifactDigest,
      modelName: inv.modelName,
      modelVersion: inv.modelVersion,
    };
  }`;
  const adminAccess = await Access.load(f.db, adminPrincipal, undefined, [doc.id]);
  await registerFunctionComponent(f.db, adminAccess, model, {
    name: 'scoreClaimFdeMl',
    source: fdeSource,
    sourceDigest: sha256(fdeSource),
    testCases: [
      {
        name: 'basic-mock',
        input: { claimId: 'C-0', amount: 5000 },
        expectedOutput: {
          claimId: 'C-0',
          score: 0.25,
          invocationId: undefined,
          modelArtifactDigest: undefined,
          modelName: undefined,
          modelVersion: undefined,
        },
        mockCompute: { 'fwa-live-scorer': { riskScore: 0.25 } },
      },
    ],
  });

  // 2. Register immutable ModelArtifacts v1 & v2, register bound + unbound + failing endpoints
  const digestV1 = sha256('fwa-live-weights-v1');
  const digestV2 = sha256('fwa-live-weights-v2');
  await client.registerModelArtifact({
    artifactDigest: digestV1,
    modelName: 'fwa-live-model',
    modelVersion: '1.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/fwa-live/1.0.0/model.bin',
  });
  await client.registerModelArtifact({
    artifactDigest: digestV2,
    modelName: 'fwa-live-model',
    modelVersion: '2.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/fwa-live/2.0.0/model.bin',
  });

  const liveEp = await client.registerComputeEndpoint<{ id: string }>({
    name: 'fwa-live-scorer',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBaseUrl}/score`,
    boundFunctions: ['ScoreClaimMl', 'scoreClaimFdeMl'],
    modelArtifactDigest: digestV1,
  });
  const unboundEp = await client.registerComputeEndpoint<{ id: string }>({
    name: 'fwa-unbound-scorer',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBaseUrl}/score`,
    boundFunctions: ['ScoreClaimMl'],
  });
  const failingEp = await client.registerComputeEndpoint<{ id: string }>({
    name: 'fwa-failing-scorer',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBaseUrl}/fail`,
    boundFunctions: [],
    modelArtifactDigest: digestV1,
  });

  // 3. Declared Ontology Function -> context.compute.invoke() returns exact v1 model provenance!
  const fnRes1 = await fetch(`${baseUrl}/ontology/functions`, {
    method: 'POST',
    headers: { authorization: `Bearer ${adminToken}`, 'content-type': 'application/json' },
    body: JSON.stringify({
      ontology: doc.id,
      function: 'ScoreClaimMl',
      input: { claimId: 'CLM-101', amount: 25000 },
    }),
  });
  assert.equal(fnRes1.status, 200);
  const fnBody1 = (await fnRes1.json()) as {
    claimId: string;
    prediction: { riskScore: number; servedVersion: string };
    invocationId: string;
    modelArtifactDigest: string;
    modelName: string;
    modelVersion: string;
  };
  assert.equal(fnBody1.modelArtifactDigest, digestV1);
  assert.equal(fnBody1.modelName, 'fwa-live-model');
  assert.equal(fnBody1.modelVersion, '1.0.0');
  assert.equal(fnBody1.prediction.riskScore, 0.89);
  assert.equal(fnBody1.prediction.servedVersion, '1.0.0');
  assert.ok(fnBody1.invocationId);
  assert.equal(receivedCalls[0]?.headers['x-mdn-model-artifact-digest'], digestV1);
  assert.equal(receivedCalls[0]?.headers['x-mdn-model-version'], '1.0.0');

  // Verify persisted compute_invocations AND execution_trace contain modelArtifactDigest/modelName/modelVersion!
  const persistedInv1 = await client.getComputeInvocation<InvokeComputeResult>(fnBody1.invocationId);
  assert.equal(persistedInv1.invocationId, fnBody1.invocationId);
  assert.equal(persistedInv1.modelArtifactDigest, digestV1);
  assert.equal(persistedInv1.modelName, 'fwa-live-model');
  assert.equal(persistedInv1.modelVersion, '1.0.0');

  const traceRows = (
    await f.db.query<{ event: Record<string, unknown> }>(
      `SELECT event FROM ${f.db.schema}.execution_trace
       WHERE owner=$1 AND event->>'kind'='compute' AND event->>'invocationId'=$2`,
      [adminPrincipal.owner, fnBody1.invocationId],
    )
  ).rows;
  assert.equal(traceRows.length, 1);
  assert.equal(traceRows[0]!.event.modelArtifactDigest, digestV1);
  assert.equal(traceRows[0]!.event.modelName, 'fwa-live-model');
  assert.equal(traceRows[0]!.event.modelVersion, '1.0.0');

  // 4. Unbound endpoint invocation preserves null model fields & existing behavior!
  const unboundFnRes = await fetch(`${baseUrl}/ontology/functions`, {
    method: 'POST',
    headers: { authorization: `Bearer ${adminToken}`, 'content-type': 'application/json' },
    body: JSON.stringify({
      ontology: doc.id,
      function: 'ScoreClaimMl',
      input: { claimId: 'CLM-UNBOUND', amount: 5000, endpointName: 'fwa-unbound-scorer' },
    }),
  });
  assert.equal(unboundFnRes.status, 200);
  const unboundBody = (await unboundFnRes.json()) as {
    invocationId: string;
    modelArtifactDigest: string | null;
    modelName: string | null;
    modelVersion: string | null;
  };
  assert.ok(unboundBody.invocationId);
  assert.equal(unboundBody.modelArtifactDigest, null);
  assert.equal(unboundBody.modelName, null);
  assert.equal(unboundBody.modelVersion, null);
  assert.ok(unboundEp.id);

  // 5. Promote endpoint to v2 -> FDE QuickJS sandbox function ctx.compute.invoke() automatically gets v2 provenance!
  await client.bindEndpointModel({
    endpointId: liveEp.id,
    artifactDigest: digestV2,
    transition: 'promote',
  });
  const fdeRes = await fetch(`${baseUrl}/ontology/functions`, {
    method: 'POST',
    headers: { authorization: `Bearer ${adminToken}`, 'content-type': 'application/json' },
    body: JSON.stringify({
      ontology: doc.id,
      function: 'scoreClaimFdeMl',
      input: { claimId: 'CLM-202', amount: 30000 },
    }),
  });
  assert.equal(fdeRes.status, 200);
  const fdeBody = (await fdeRes.json()) as {
    output: {
      claimId: string;
      score: number;
      invocationId: string;
      modelArtifactDigest: string;
      modelName: string;
      modelVersion: string;
    };
  };
  assert.equal(fdeBody.output.score, 0.97);
  assert.equal(fdeBody.output.modelArtifactDigest, digestV2);
  assert.equal(fdeBody.output.modelName, 'fwa-live-model');
  assert.equal(fdeBody.output.modelVersion, '2.0.0');

  // 6. Prediction-to-Outcome feedback loop: attach ground-truth outcomes to BOTH v1 and v2 invocations!
  const outcomeV1 = await client.recordComputeOutcome<PredictionOutcomeRecord>({
    invocationId: fnBody1.invocationId,
    actualValue: { confirmedFraud: true, payoutRecovered: 25000 },
    outcomeLabel: 'true_positive',
    errorMetrics: { brierError: 0.0121, absError: 0.11 },
    observedAt: '2026-12-09T12:00:00Z',
    linkedObjectType: 'Claim',
    linkedObjectId: 'CLM-101',
    decisionId: 'DEC-SIU-101',
  });
  assert.equal(outcomeV1.invocationId, fnBody1.invocationId);
  assert.equal(outcomeV1.modelArtifactDigest, digestV1);
  assert.equal(outcomeV1.modelName, 'fwa-live-model');
  assert.equal(outcomeV1.modelVersion, '1.0.0');
  assert.equal(outcomeV1.outcomeLabel, 'true_positive');
  assert.equal(outcomeV1.linkedObjectType, 'Claim');
  assert.equal(outcomeV1.linkedObjectId, 'CLM-101');
  assert.equal(outcomeV1.decisionId, 'DEC-SIU-101');
  assert.equal(outcomeV1.recordedBy, adminPrincipal.owner);
  assert.deepEqual(outcomeV1.predictedResult, { riskScore: 0.89, servedVersion: '1.0.0' });

  const outcomeV2 = await client.recordComputeOutcome<PredictionOutcomeRecord>({
    invocationId: fdeBody.output.invocationId,
    actualValue: { confirmedFraud: false, payoutRecovered: 0 },
    outcomeLabel: 'false_positive',
    errorMetrics: { brierError: 0.9409, absError: 0.97 },
    observedAt: '2026-12-09T13:00:00Z',
    linkedObjectType: 'Claim',
    linkedObjectId: 'CLM-202',
    decisionId: 'DEC-SIU-202',
  });
  assert.equal(outcomeV2.modelArtifactDigest, digestV2);
  assert.equal(outcomeV2.modelVersion, '2.0.0');

  // Query outcomes by modelArtifactDigest (offline eval / drift join!) and inline via getComputeInvocation(includeOutcomes: true)
  const v1Outcomes = await client.listComputeOutcomes<PredictionOutcomeRecord>({
    modelArtifactDigest: digestV1,
  });
  assert.equal(v1Outcomes.items.length, 1);
  assert.equal(v1Outcomes.items[0]!.id, outcomeV1.id);

  const byDecision = await client.listComputeOutcomes<PredictionOutcomeRecord>({ decisionId: 'DEC-SIU-202' });
  assert.equal(byDecision.items.length, 1);
  assert.equal(byDecision.items[0]!.modelArtifactDigest, digestV2);

  const invWithOutcomes = await client.getComputeInvocation<InvokeComputeResult>(fnBody1.invocationId, {
    includeOutcomes: true,
  });
  assert.equal(invWithOutcomes.outcomes?.length, 1);
  assert.equal(invWithOutcomes.outcomes?.[0]?.outcomeLabel, 'true_positive');

  // Recording outcome against a failed invocation MUST fail closed (409 Conflict)!
  const failedInv = await client.invokeComputeEndpoint<InvokeComputeResult>({
    endpointId: failingEp.id,
    input: { claimId: 'CLM-FAIL', amount: 100 },
  });
  assert.equal(failedInv.status, 'failed');
  const failOutcomeRes = await fetch(`${baseUrl}/ontology/services/record_compute_outcome`, {
    method: 'POST',
    headers: { authorization: `Bearer ${adminToken}`, 'content-type': 'application/json' },
    body: JSON.stringify({ invocationId: failedInv.id, outcomeLabel: 'invalid' }),
  });
  assert.equal(failOutcomeRes.status, 409, 'Expected 409 Conflict recording outcome on failed invocation');

  // 7. Live MCP tools/list & tools/call verification!
  const toolsList = await callMcp(baseUrl, adminToken, 'tools/list', {});
  assert.equal(toolsList.status, 200);
  const toolNames = new Set((toolsList.data.result?.tools ?? []).map(tool => tool.name));
  for (const expected of [
    'ontology_register_training_run',
    'ontology_complete_training_run',
    'ontology_get_training_run',
    'ontology_list_training_runs',
    'ontology_register_model_artifact',
    'ontology_get_model_artifact',
    'ontology_list_model_artifacts',
    'ontology_bind_endpoint_model',
    'ontology_rollback_endpoint_model',
    'ontology_list_endpoint_model_bindings',
    'ontology_record_compute_outcome',
    'ontology_list_compute_outcomes',
    'ontology_get_bundle_delivery_provenance',
  ]) {
    assert.ok(toolNames.has(expected), `MCP tools/list must expose ${expected}`);
  }

  const mcpListArtifacts = await callMcp(baseUrl, adminToken, 'tools/call', {
    name: 'ontology_list_model_artifacts',
    arguments: { modelName: 'fwa-live-model' },
  });
  assert.equal(mcpListArtifacts.status, 200);
  assert.equal(mcpListArtifacts.data.result?.isError, undefined);
  const mcpArtifactsBody = JSON.parse(mcpListArtifacts.data.result!.content![0]!.text) as {
    items: { artifactDigest: string }[];
  };
  assert.equal(mcpArtifactsBody.items.length, 2);

  const mcpListOutcomes = await callMcp(baseUrl, adminToken, 'tools/call', {
    name: 'ontology_list_compute_outcomes',
    arguments: { invocationId: fnBody1.invocationId },
  });
  assert.equal(mcpListOutcomes.status, 200);
  assert.equal(mcpListOutcomes.data.result?.isError, undefined);
  const mcpOutcomesBody = JSON.parse(mcpListOutcomes.data.result!.content![0]!.text) as {
    items: PredictionOutcomeRecord[];
  };
  assert.equal(mcpOutcomesBody.items.length, 1);
  assert.equal(mcpOutcomesBody.items[0]!.modelArtifactDigest, digestV1);
});

test('Item #98.4 — Durable SQLite ml_prediction_outcomes store survives restart and mirrors Postgres outcomes', async t => {
  const f = await fixture();
  t.after(f.close);

  const tempDir = await mkdtemp(join(tmpdir(), 'mdn-ml-outcomes-sqlite-'));
  t.after(() => rm(tempDir, { recursive: true, force: true }));
  const sqlitePath = join(tempDir, 'ml-outcomes.sqlite');

  const mlServer = createServer((_req, res) => {
    res.setHeader('content-type', 'application/json');
    res.statusCode = 200;
    res.end(JSON.stringify({ riskScore: 0.77 }));
  });
  mlServer.listen(0, '127.0.0.1');
  await once(mlServer, 'listening');
  t.after(() => new Promise<void>(resolve => mlServer.close(() => resolve())));
  const mlBaseUrl = `http://127.0.0.1:${(mlServer.address() as AddressInfo).port}`;

  const doc = mlRegistryOntology('1');
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map<string, () => Promise<Record<string, unknown>>>([
      ['ScoreClaimMl', async () => ({ riskScore: 0.77 })],
      ['FlagHighRiskClaim', async () => ({ flagged: true })],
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

  const ownerPrincipal: Principal = { owner: 'sqlite-ml-owner', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, ownerPrincipal.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'view_definition' },
    { resource: doc.id, permission: 'edit_definition' },
  ]);
  const access = await Access.load(f.db, ownerPrincipal, undefined, [doc.id]);

  const registry = new ComputeRegistry(f.db, { allowLocalHttp: true, outcomeSqlitePath: sqlitePath });
  const digestV1 = sha256('sqlite-model-v1');
  await registry.registerModelArtifact(access, model, {
    artifactDigest: digestV1,
    modelName: 'sqlite-churn-model',
    modelVersion: '1.0.0',
    artifactKind: 'onnx_model',
    artifactUri: 'file:///models/churn-v1.onnx',
  });
  const ep = await registry.register(access, model, {
    name: 'churn-scorer',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBaseUrl}/predict`,
    modelArtifactDigest: digestV1,
  });
  const inv = await registry.invoke(access, model, {
    endpointId: ep.id,
    input: { accountId: 'ACC-99' },
  });
  const recorded = await registry.recordComputeOutcome(access, model, {
    invocationId: inv.invocationId,
    actualValue: { churned: true },
    outcomeLabel: 'churned_30d',
    errorMetrics: { logLoss: 0.261 },
    linkedObjectType: 'Claim',
    linkedObjectId: 'ACC-99',
    decisionId: 'DEC-RET-99',
  });
  await registry.close();

  // Reopen a brand new SqliteMlOutcomeStore against the same file -> verify durable restart survival!
  const reopened = new SqliteMlOutcomeStore(sqlitePath);
  t.after(() => reopened.close());
  assert.equal(reopened.backend, 'sqlite');

  const byId = await reopened.getOutcome(recorded.id, ownerPrincipal.owner, doc.id);
  assert.ok(byId, 'Expected outcome row to survive SQLite close/reopen');
  assert.equal(byId.invocationId, inv.invocationId);
  assert.equal(byId.modelArtifactDigest, digestV1);
  assert.equal(byId.outcomeLabel, 'churned_30d');
  assert.deepEqual(byId.actualValue, { churned: true });
  assert.deepEqual(byId.predictedResult, { riskScore: 0.77 });

  const filtered = await reopened.listOutcomes({
    owner: ownerPrincipal.owner,
    ontology: doc.id,
    modelArtifactDigest: digestV1,
    decisionId: 'DEC-RET-99',
  });
  assert.equal(filtered.length, 1);
  assert.equal(filtered[0]!.id, recorded.id);
});

test('Item #98.5 — CandidateBundle model_artifact/model_change gate enforcement, diff, and Apollo candidate_digest/evolve_provenance verification', async t => {
  const f = await fixture();
  t.after(f.close);

  const docV1 = mlRegistryOntology('1');
  const docV2: OntologyDocument = {
    ...mlRegistryOntology('2'),
    objectTypes: [
      {
        ...mlRegistryOntology('2').objectTypes[0]!,
        properties: {
          ...mlRegistryOntology('2').objectTypes[0]!.properties,
          mlRiskBand: { description: 'ML risk band', required: false, schema: { type: 'string' } },
        },
      },
    ],
  };

  const capabilities = assembleRuntime(
    f.db,
    docV1.functionTypes,
    new Map<string, () => Promise<Record<string, unknown>>>([
      ['ScoreClaimMl', async () => ({ score: 0.5 })],
      ['FlagHighRiskClaim', async () => ({ flagged: true })],
    ]),
    new Map(),
  );
  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: docV1.id, permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, docV1.id);
  const publishedV1 = await metadata.publish(docV1, capabilities, f.publisher);

  const creatorPrincipal: Principal = { owner: 'ml-bundle-creator', scopes: ['ontology:read', 'ontology:write'] };
  const reviewerPrincipal: Principal = { owner: 'ml-bundle-reviewer', scopes: ['ontology:read', 'ontology:write'] };
  const modelEvalPrincipal: Principal = { owner: 'ml-eval-pipeline', scopes: ['ontology:read', 'ontology:write'] };
  const untrustedPrincipal: Principal = { owner: 'ml-untrusted-dev', scopes: ['ontology:read', 'ontology:write'] };

  const orgId = 'org-item98-ml-gate';
  await f.db.query(
    `INSERT INTO ${f.db.schema}.organizations(id, display_name, status, created_by)
     VALUES ($1, 'Item98 ML Gate Org', 'active', $2) ON CONFLICT DO NOTHING`,
    [orgId, creatorPrincipal.owner],
  );
  for (const [subject, role] of [
    [creatorPrincipal.owner, 'admin'],
    [reviewerPrincipal.owner, 'admin'],
    [modelEvalPrincipal.owner, 'editor'],
    [untrustedPrincipal.owner, 'editor'],
  ] as const) {
    await f.db.query(
      `INSERT INTO ${f.db.schema}.organization_members(organization_id, member_owner, role, added_by)
       VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`,
      [orgId, subject, role, creatorPrincipal.owner],
    );
  }
  await f.db.query(
    `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
     VALUES ($1, 'group', 'ml-evaluators') ON CONFLICT DO NOTHING`,
    [modelEvalPrincipal.owner],
  );
  for (const admin of [creatorPrincipal, reviewerPrincipal]) {
    await setGrants(f.db, admin.owner, [
      ...businessGrants(publishedV1),
      { resource: docV1.id, permission: 'view_definition' },
      { resource: docV1.id, permission: 'edit_definition' },
      { resource: docV1.id, permission: 'manage_definition' },
    ]);
  }
  for (const editor of [modelEvalPrincipal, untrustedPrincipal]) {
    await setGrants(f.db, editor.owner, [
      ...businessGrants(publishedV1),
      { resource: docV1.id, permission: 'view_definition' },
      { resource: docV1.id, permission: 'edit_definition' },
    ]);
  }

  const creator = (await Access.load(f.db, creatorPrincipal, undefined, [docV1.id])).forOrganization(orgId);
  const reviewer = (await Access.load(f.db, reviewerPrincipal, undefined, [docV1.id])).forOrganization(orgId);
  const modelEval = (await Access.load(f.db, modelEvalPrincipal, undefined, [docV1.id])).forOrganization(orgId);
  const untrusted = (await Access.load(f.db, untrustedPrincipal, undefined, [docV1.id])).forOrganization(orgId);

  const computeRegistry = new ComputeRegistry(f.db, { allowLocalHttp: true });
  const bundles = new CandidateBundles(f.db);

  // Register immutable ModelArtifacts v1 & v2 and an endpoint in the org scope
  const digestV1 = sha256('gate-fwa-model-v1');
  const digestV2 = sha256('gate-fwa-model-v2');
  const artV1 = await computeRegistry.registerModelArtifact(creator, publishedV1, {
    artifactDigest: digestV1,
    modelName: 'gate-fwa-model',
    modelVersion: '1.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/gate-fwa/1.0.0/weights.tar.gz',
  });
  const artV2 = await computeRegistry.registerModelArtifact(creator, publishedV1, {
    artifactDigest: digestV2,
    modelName: 'gate-fwa-model',
    modelVersion: '2.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/gate-fwa/2.0.0/weights.tar.gz',
  });
  const ep = await computeRegistry.register(creator, publishedV1, {
    name: 'gate-fwa-endpoint',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: 'http://127.0.0.1:19999/score',
  });

  // Configure bundle policy gating `model_artifact` and `model_change` with trustedEvaluators + four-eyes!
  await bundles.setPolicy(creator, publishedV1, {
    requiredPolicies: [
      {
        policy: 'ml_offline_eval',
        evaluatorKind: 'agent_eval',
        enforcedArtifactKinds: ['model_artifact'],
        enforcedChangeClasses: ['model_change'],
      },
      {
        policy: 'ml_release_signoff',
        evaluatorKind: 'human_signoff',
        enforcedArtifactKinds: ['model_artifact'],
      },
    ],
    trustedEvaluators: {
      agent_eval: { groups: ['ml-evaluators'] },
      human_signoff: { roles: ['admin'], requireDistinctFromCreator: true },
    },
    requireDistinctFromCreator: true,
  });

  // 1. Bundle WITHOUT model_artifact -> model policies are `not_applicable` and gate passes!
  const nonModelBundle = await bundles.create(creator, publishedV1, {
    name: 'non-model-bundle',
    ontologyRelease: publishedV1.release,
  });
  const nonModelGate = await bundles.evaluateGate(creator, publishedV1, nonModelBundle.bundleDigest);
  assert.equal(nonModelGate.passed, true);
  assert.equal(nonModelGate.policies.find(p => p.policy === 'ml_offline_eval')?.status, 'not_applicable');
  assert.equal(nonModelGate.policies.find(p => p.policy === 'ml_release_signoff')?.status, 'not_applicable');
  assert.ok(!nonModelGate.artifactKinds.includes('model_artifact'));
  assert.ok(!nonModelGate.changeClasses.includes('model_change'));

  // 2. Creating a CandidateBundle with mismatched digest for persisted ModelArtifact MUST fail closed (409)!
  await assert.rejects(
    () =>
      bundles.create(creator, publishedV1, {
        name: 'spoofed-model-bundle',
        ontologyRelease: publishedV1.release,
        artifactRefs: [
          {
            kind: 'model_artifact',
            modelArtifactDigest: sha256('spoofed-weights'),
            modelName: 'gate-fwa-model',
            modelVersion: '1.0.0',
          },
        ],
      }),
    Conflict,
  );

  // 3. Prepare Ontology v2 + CandidateBundle carrying immutable model_artifact v1 in artifactRefs!
  const preparedV2 = await metadata.prepare(docV2, capabilities, creator);
  const modelBundleV1 = await bundles.create(creator, preparedV2, {
    name: 'ml-release-v1',
    ontologyRelease: preparedV2.release,
    artifactRefs: [
      {
        kind: 'model_artifact',
        modelArtifactDigest: digestV1,
        modelName: 'gate-fwa-model',
        modelVersion: '1.0.0',
        endpointId: ep.id,
        endpointName: ep.name,
        endpointVersion: ep.version,
        artifactUri: artV1.artifactUri,
      },
    ],
  });

  // Gate MUST block unapproved model_artifact bundle!
  const missingGate = await bundles.evaluateGate(creator, publishedV1, modelBundleV1.bundleDigest);
  assert.equal(missingGate.passed, false);
  assert.ok(missingGate.artifactKinds.includes('model_artifact'));
  assert.ok(missingGate.changeClasses.includes('model_change'));
  assert.equal(missingGate.policies.find(p => p.policy === 'ml_offline_eval')?.status, 'missing');
  assert.equal(missingGate.policies.find(p => p.policy === 'ml_release_signoff')?.status, 'missing');

  // Synchronous Metadata.activate gate MUST reject unapproved model_artifact bundle!
  await assert.rejects(
    () => metadata.activate(preparedV2.release, capabilities, creator, undefined, { expectedBundleDigest: modelBundleV1.bundleDigest }),
    (err: unknown) => err instanceof Conflict && err.message.includes('ml_offline_eval:missing'),
  );

  // Untrusted evaluator & creator self-signoff MUST be rejected fail-closed!
  await assert.rejects(
    () =>
      bundles.recordEvaluation(untrusted, publishedV1, {
        bundleDigest: modelBundleV1.bundleDigest,
        policy: 'ml_offline_eval',
        evaluatorKind: 'agent_eval',
        passed: true,
        checks: [{ name: 'untrusted-eval', passed: true }],
      }),
    PermissionDenied,
  );
  await assert.rejects(
    () =>
      bundles.recordEvaluation(creator, publishedV1, {
        bundleDigest: modelBundleV1.bundleDigest,
        policy: 'ml_release_signoff',
        evaluatorKind: 'human_signoff',
        passed: true,
        checks: [{ name: 'self-signoff', passed: true }],
      }),
    PermissionDenied,
  );

  // Trusted ml-eval-pipeline + distinct admin reviewer approve the model_artifact bundle!
  await bundles.recordEvaluation(modelEval, publishedV1, {
    bundleDigest: modelBundleV1.bundleDigest,
    policy: 'ml_offline_eval',
    evaluatorKind: 'agent_eval',
    evalSuiteDigest: sha256('fwa-offline-eval-suite-v1'),
    passed: true,
    checks: [{ name: 'auc>=0.90', passed: true }],
    summary: { auc: 0.94 },
  });
  const signoff = await bundles.recordEvaluation(reviewer, publishedV1, {
    bundleDigest: modelBundleV1.bundleDigest,
    policy: 'ml_release_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'four-eyes-approved', passed: true }],
  });
  assert.equal(signoff.bundleState, 'approved');

  // Gate passes and exposes strict Apollo evolve_provenance + Foundry bundle_provenance cleanly!
  const passedGate = await bundles.evaluateGate(creator, publishedV1, modelBundleV1.bundleDigest);
  assert.equal(passedGate.passed, true);
  assert.equal(passedGate.allowed, true);
  assert.equal(passedGate.candidate_digest, modelBundleV1.bundleDigest);
  assert.equal(passedGate.evolve_provenance.candidate_digest, modelBundleV1.bundleDigest);
  assert.equal(passedGate.evolve_provenance.delivery_mode, 'artifact_backed');
  assert.ok(passedGate.evolve_provenance.proposal_id.length > 0);
  assert.ok(passedGate.evolve_provenance.eval_run_id.length > 0);
  assert.deepEqual(
    Object.keys(passedGate.evolve_provenance).every(k =>
      ['candidate_digest', 'proposal_id', 'eval_run_id', 'delivery_mode', 'holdout_eval_run_id', 'agent_version_id'].includes(k),
    ),
    true,
    'evolve_provenance must strictly adhere to Apollo closed allowlist',
  );
  assert.equal(passedGate.bundle_provenance.gate_passed, true);
  assert.deepEqual(passedGate.bundle_provenance.model_artifact_digests, [digestV1]);
  assert.equal(passedGate.bundle_provenance.model_artifacts[0]?.modelName, 'gate-fwa-model');
  assert.equal(passedGate.bundle_provenance.model_artifacts[0]?.modelVersion, '1.0.0');
  assert.equal(passedGate.bundle_provenance.model_artifacts[0]?.rid, foundryModelArtifactRid(digestV1));
  assert.deepEqual(passedGate.bundle_provenance.verified_policies, ['ml_offline_eval', 'ml_release_signoff']);

  const apolloProvenance = await bundles.getDeliveryProvenance(creator, publishedV1, modelBundleV1.bundleDigest);
  assert.equal(apolloProvenance.candidate_digest, modelBundleV1.bundleDigest);
  assert.equal(apolloProvenance.bundle_digest, modelBundleV1.bundleDigest);
  assert.equal(apolloProvenance.evolve_provenance.candidate_digest, modelBundleV1.bundleDigest);
  assert.deepEqual(apolloProvenance.model_artifact_digests, [digestV1]);
  assert.deepEqual(apolloProvenance.bundle_provenance.model_artifact_digests, [digestV1]);
  assert.equal(apolloProvenance.bundle_provenance.evaluations?.length, 2);

  // Synchronous Metadata.activate succeeds cleanly now!
  const activatedV2 = await metadata.activate(preparedV2.release, capabilities, creator, undefined, {
    expectedBundleDigest: modelBundleV1.bundleDigest,
  });
  assert.equal(activatedV2.release, preparedV2.release);

  // Bind endpoint to artV1 linked to the approved CandidateBundle bundleDigest!
  const boundWithBundle = await computeRegistry.bindEndpointModel(creator, activatedV2, {
    endpointId: ep.id,
    artifactDigest: digestV1,
    bundleDigest: modelBundleV1.bundleDigest,
  });
  assert.equal(boundWithBundle.binding.bundleDigest, modelBundleV1.bundleDigest);

  // Create CandidateBundle v2 upgrading to artV2 -> diffCandidateBundles detects artifactRefs & model_change!
  const modelBundleV2 = await bundles.create(creator, activatedV2, {
    name: 'ml-release-v2',
    baseBundleDigest: modelBundleV1.bundleDigest,
    ontologyRelease: activatedV2.release,
    artifactRefs: [
      {
        kind: 'model_artifact',
        modelArtifactDigest: digestV2,
        modelName: 'gate-fwa-model',
        modelVersion: '2.0.0',
        endpointId: ep.id,
        endpointName: ep.name,
        endpointVersion: ep.version,
        artifactUri: artV2.artifactUri,
      },
    ],
  });
  const diff = await bundles.diffBundles(creator, activatedV2, {
    baseBundleDigest: modelBundleV1.bundleDigest,
    targetBundleDigest: modelBundleV2.bundleDigest,
  });
  assert.equal(diff.identical, false);
  assert.ok(diff.changedLayers.includes('artifactRefs'));
  assert.deepEqual(diff.artifactRefs.added, ['model_artifact:gate-fwa-model@2.0.0']);
  assert.deepEqual(diff.artifactRefs.removed, ['model_artifact:gate-fwa-model@1.0.0']);

  // Supersede modelBundleV2 -> bindEndpointModel with superseded bundleDigest MUST fail closed (409)!
  await bundles.supersede(creator, activatedV2, modelBundleV2.bundleDigest);
  await assert.rejects(
    () =>
      computeRegistry.bindEndpointModel(creator, activatedV2, {
        endpointId: ep.id,
        artifactDigest: digestV2,
        bundleDigest: modelBundleV2.bundleDigest,
      }),
    (err: unknown) => err instanceof Conflict && /superseded/i.test(err.message),
  );
});
