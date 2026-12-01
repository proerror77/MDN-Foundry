import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import type { Principal } from '../packages/core/identity.js';
import {
  agentsAgentVersionRid,
  agentsPolicyRevisionRid,
  foundryActionRid,
  foundryAgentProfileRid,
  foundryComputeEndpointRid,
  foundryFunctionRid,
} from '../packages/core/rid.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { OntologyClient } from '../packages/sdk/client.js';
import { fixture } from './platform-fixture.js';

function computeTestDoc(version = '1'): OntologyDocument {
  return {
    id: 'ComputeOps',
    version,
    objectTypes: [
      {
        apiName: 'Claim',
        displayName: 'Claim',
        description: 'Insurance claim',
        primaryKey: 'id',
        titleProperty: 'claimNo',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          claimNo: { description: 'Claim number', schema: { type: 'string' }, required: true },
          amount: { description: 'Amount', schema: { type: 'number' }, required: true },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    functionTypes: [
      {
        apiName: 'ScoreFwaRisk',
        description: 'Score insurance FWA risk via external ML endpoint',
        parameters: { type: 'object', properties: { claimId: { type: 'string' } }, required: ['claimId'] },
        returns: { type: 'object' },
        dependencies: { objectTypes: ['Claim'] },
      },
      {
        apiName: 'FlagSuspiciousClaim',
        description: 'Flag claim based on FWA score',
        parameters: { type: 'object', properties: { claimId: { type: 'string' } }, required: ['claimId'] },
        returns: { type: 'object' },
        edits: true,
        dependencies: { functions: ['ScoreFwaRisk'] },
      },
    ],
    actionTypes: [
      {
        apiName: 'EscalateClaim',
        description: 'Escalate high-risk claim to SIU',
        parameters: { type: 'object', properties: { claim: { type: 'string' } }, required: ['claim'] },
        objectParameters: { claim: 'Claim' },
        function: 'FlagSuspiciousClaim',
        submissionCriteria: [
          {
            function: 'ScoreFwaRisk',
            arguments: { claimId: { parameter: 'claim' } },
            message: 'Risk must exceed threshold',
          },
        ],
      },
    ],
    dataSources: [],
    agentProfiles: [
      {
        apiName: 'FwaInvestigator',
        terms: ['fwa', 'fraud', 'claim'],
        objects: ['Claim'],
        functions: ['ScoreFwaRisk', 'FlagSuspiciousClaim'],
        actions: ['EscalateClaim'],
      },
    ],
  };
}

test('ComputeRegistry (sync + async + SSRF + RLS + lineage + impact) and Unified CandidateBundle externalArtifacts/diff work end-to-end', async t => {
  const f = await fixture();
  t.after(f.close);

  // Spin up local mock ML/optimizer compute server
  const receivedHeaders: Record<string, string | string[] | undefined>[] = [];
  const computeServer = createServer((req, res) => {
    receivedHeaders.push(req.headers);
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      if (req.url === '/redirect') {
        res.statusCode = 302;
        res.setHeader('location', 'http://127.0.0.1/evil');
        res.end();
        return;
      }
      if (req.headers.authorization !== 'Bearer fwa-secret-token-123') {
        res.statusCode = 401;
        res.end(JSON.stringify({ error: 'unauthorized' }));
        return;
      }
      const payload = JSON.parse(Buffer.concat(chunks).toString('utf8')) as {
        executionMode: string;
        input: { amount?: number };
      };
      res.setHeader('content-type', 'application/json');
      if (payload.executionMode === 'async_callback') {
        res.statusCode = 202;
        res.end(JSON.stringify({ jobId: 'gpu-job-9001', status: 'queued' }));
      } else {
        res.statusCode = 200;
        res.end(JSON.stringify({ riskScore: (payload.input.amount ?? 0) > 10000 ? 0.94 : 0.12, model: 'fwa-xgb-v2' }));
      }
    });
  });
  computeServer.listen(0, '127.0.0.1');
  await once(computeServer, 'listening');
  t.after(() => new Promise<void>(resolve => computeServer.close(() => resolve())));
  const computeBaseUrl = `http://127.0.0.1:${(computeServer.address() as AddressInfo).port}`;

  const doc = computeTestDoc('1');
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map<string, () => Promise<Record<string, unknown>>>([
      ['ScoreFwaRisk', async () => ({ riskScore: 0.94 })],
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

  const aliceToken = 'alice-compute-dev-token-'.repeat(2);
  const bobToken = 'bob-compute-dev-token-'.repeat(2);
  const alicePrincipal: Principal = {
    owner: 'alice-compute',
    scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
  };
  const bobPrincipal: Principal = {
    owner: 'bob-compute',
    scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
  };
  await setGrants(f.db, alicePrincipal.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'view_definition' },
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  await setGrants(f.db, bobPrincipal.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'view_definition' },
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
      if (supplied === bobToken) return bobPrincipal;
      throw new Error('Unauthorized');
    },
    undefined,
    {
      dataConnections: {
        allowedInputRoots: [],
        snapshotStorageRoot: '/tmp',
        allowLocalHttp: true,
        secrets: {
          async get(ref: string) {
            if (ref === 'vault:compute/fwa#token') return 'fwa-secret-token-123';
            throw new Error(`Unknown secret ${ref}`);
          },
        },
      },
    },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const alice = new OntologyClient({ baseUrl, token: aliceToken, ontology: doc.id });
  const bob = new OntologyClient({ baseUrl, token: bobToken, ontology: doc.id });

  // 1. Register sync ML model endpoint & async GPU optimizer endpoint
  const fwaModel = await alice.registerComputeEndpoint<{ id: string; rid: string; configDigest: string }>({
    name: 'fwa-xgb-scorer',
    version: '2.0.0',
    kind: 'ml_model',
    executionMode: 'sync',
    endpointUrl: `${computeBaseUrl}/score`,
    secretRef: 'vault:compute/fwa#token',
    boundFunctions: ['ScoreFwaRisk'],
  });
  assert.equal(fwaModel.rid, foundryComputeEndpointRid(fwaModel.id));

  const asyncOpt = await alice.registerComputeEndpoint<{ id: string; rid: string }>({
    name: 'siu-batch-optimizer',
    version: '1.0.0',
    kind: 'optimizer',
    executionMode: 'async_callback',
    endpointUrl: `${computeBaseUrl}/optimize`,
    secretRef: 'vault:compute/fwa#token',
    boundFunctions: ['ScoreFwaRisk'],
  });

  // Reject embedded URL credentials
  await assert.rejects(
    () => alice.registerComputeEndpoint({
      name: 'bad-cred-endpoint',
      kind: 'ml_model',
      endpointUrl: 'https://user:pass@example.com/score',
    }),
  );

  // 2. Verify sync and async invocations record immutable receipts & pass secretRef auth
  const syncInv = await alice.invokeComputeEndpoint<{
    id: string;
    status: string;
    result: { riskScore: number; model: string };
  }>({
    endpointId: fwaModel.id,
    functionName: 'ScoreFwaRisk',
    input: { claimId: 'CLM-100', amount: 25000 },
    idempotencyKey: 'inv-sync-1',
  });
  assert.equal(syncInv.status, 'succeeded');
  assert.equal(syncInv.result.riskScore, 0.94);
  assert.equal(receivedHeaders[0]?.['x-mdn-compute-endpoint-rid'], fwaModel.rid);

  const fetchedInv = await alice.getComputeInvocation<{ id: string; status: string }>(syncInv.id);
  assert.equal(fetchedInv.id, syncInv.id);

  const asyncInv = await alice.invokeComputeEndpoint<{
    id: string;
    status: string;
    externalJobId: string | null;
  }>({
    endpointId: asyncOpt.id,
    functionName: 'ScoreFwaRisk',
    input: { batchSize: 500 },
  });
  assert.equal(asyncInv.status, 'queued');
  assert.equal(asyncInv.externalJobId, 'gpu-job-9001');

  // Complete async invocation via governed completion path and verify terminal state + duplicate rejection
  const completedAsync = await alice.completeComputeInvocation<{
    id: string;
    status: string;
    result: { optimizedCount: number };
    completedAt: string | null;
  }>({
    invocationId: asyncInv.id,
    status: 'succeeded',
    result: { optimizedCount: 500 },
  });
  assert.equal(completedAsync.status, 'succeeded');
  assert.equal(completedAsync.result.optimizedCount, 500);
  assert.ok(completedAsync.completedAt);
  await assert.rejects(() =>
    alice.completeComputeInvocation({ invocationId: asyncInv.id, status: 'succeeded', result: {} }),
  );

  // Redirect rejection
  const redirEp = await alice.registerComputeEndpoint<{ id: string }>({
    name: 'redirect-test',
    kind: 'ml_model',
    endpointUrl: `${computeBaseUrl}/redirect`,
  });
  const redirInv = await alice.invokeComputeEndpoint<{ status: string; error: string | null }>({
    endpointId: redirEp.id,
    input: {},
  });
  assert.equal(redirInv.status, 'failed');
  assert.match(redirInv.error ?? '', /redirects are forbidden/i);

  // RLS isolation: Bob cannot see Alice's compute endpoints or invocation receipts
  const bobEps = await bob.listComputeEndpoints<{ id: string }>();
  assert.equal(bobEps.items.length, 0);
  await assert.rejects(() => bob.getComputeInvocation(syncInv.id));

  // 3. Verify Compute Endpoint appears in ResourceCatalog, ResourceLineage, and analyze_change_impact!
  const catalog = await alice.listResources<{ rid: string; kind: string; dependencies: string[] }>();
  const scoreFnRid = foundryFunctionRid(doc.id, 'ScoreFwaRisk');
  const escalateRid = foundryActionRid(doc.id, 'EscalateClaim');
  const investigatorRid = foundryAgentProfileRid(doc.id, 'FwaInvestigator');
  const fnNode = catalog.items.find(i => i.rid === scoreFnRid);
  assert.ok(fnNode?.dependencies.includes(fwaModel.rid), 'ScoreFwaRisk should depend on fwaModel RID');

  const lineage = await alice.resourceLineage<{ nodes: { rid: string }[] }>({
    rid: fwaModel.rid,
    direction: 'downstream',
    maxDepth: 5,
  });
  const lineageRids = new Set(lineage.nodes.map(n => n.rid));
  assert.ok(lineageRids.has(scoreFnRid));
  assert.ok(lineageRids.has(escalateRid));
  assert.ok(lineageRids.has(investigatorRid));

  const impact = await alice.analyzeChangeImpact<{
    affectedComputeEndpointIds: string[];
    affectedFunctions: string[];
    affectedActions: string[];
    affectedAgentProfiles: string[];
    affectedRids: string[];
  }>({
    changedComputeEndpoints: [fwaModel.id],
  });
  assert.deepEqual(impact.affectedComputeEndpointIds, [fwaModel.id]);
  assert.deepEqual(impact.affectedFunctions, ['FlagSuspiciousClaim', 'ScoreFwaRisk']);
  assert.deepEqual(impact.affectedActions, ['EscalateClaim']);
  assert.deepEqual(impact.affectedAgentProfiles, ['FwaInvestigator']);
  assert.ok(impact.affectedRids.includes(fwaModel.rid));
  assert.ok(impact.affectedRids.includes(investigatorRid));

  // 4. Unified cross-repo CandidateBundle with externalArtifacts + diff_candidate_bundles
  const agentVersionRid = agentsAgentVersionRid('00000000-0000-4000-8000-000000000010');
  const policyRevRid = agentsPolicyRevisionRid('00000000-0000-4000-8000-000000000020');

  const bundleV1 = await alice.createCandidateBundle<{ bundleDigest: string }>({
    name: 'unified-fwa-v1',
    ontologyRelease: model.release,
    agentConfigDigest: '1'.repeat(64),
    externalArtifacts: {
      fwaAgent: { rid: agentVersionRid, kind: 'agent_version', version: 'v1', digest: 'a'.repeat(64) },
      fwaModel: { rid: fwaModel.rid, kind: 'compute_endpoint', version: '2.0.0', digest: fwaModel.configDigest },
    },
  });
  const bundleV2 = await alice.createCandidateBundle<{ bundleDigest: string }>({
    name: 'unified-fwa-v2',
    baseBundleDigest: bundleV1.bundleDigest,
    ontologyRelease: model.release,
    agentConfigDigest: '2'.repeat(64),
    externalArtifacts: {
      fwaAgent: { rid: agentVersionRid, kind: 'agent_version', version: 'v2', digest: 'b'.repeat(64) },
      fwaModel: { rid: fwaModel.rid, kind: 'compute_endpoint', version: '2.0.0', digest: fwaModel.configDigest },
      fwaPolicy: { rid: policyRevRid, kind: 'policy_revision', version: 'rev-3', digest: 'c'.repeat(64) },
    },
  });
  assert.notEqual(bundleV1.bundleDigest, bundleV2.bundleDigest);

  const diff = await alice.diffCandidateBundles<{
    identical: boolean;
    changedLayers: string[];
    externalArtifacts: { added: string[]; removed: string[]; changed: string[] };
  }>({
    baseBundleDigest: bundleV1.bundleDigest,
    targetBundleDigest: bundleV2.bundleDigest,
  });
  assert.equal(diff.identical, false);
  assert.deepEqual(diff.changedLayers, ['agentConfigDigest', 'externalArtifacts']);
  assert.deepEqual(diff.externalArtifacts.added, ['fwaPolicy']);
  assert.deepEqual(diff.externalArtifacts.changed, ['fwaAgent']);
  assert.deepEqual(diff.externalArtifacts.removed, []);

  // Unbound compute endpoint cannot be invoked by spoofing an unbound functionName
  const unboundEp = await alice.registerComputeEndpoint<{ id: string }>({
    name: 'unbound-scorer',
    kind: 'ml_model',
    endpointUrl: `${computeBaseUrl}/score`,
    secretRef: 'vault:compute/fwa#token',
    boundFunctions: [],
  });
  await assert.rejects(() =>
    alice.invokeComputeEndpoint({
      endpointId: unboundEp.id,
      functionName: 'ScoreFwaRisk',
      input: { claimId: 'X' },
    }),
  );

  // Disabling endpoint blocks further invocations
  await alice.setComputeEndpointStatus({ endpointId: fwaModel.id, status: 'disabled' });
  await assert.rejects(() =>
    alice.invokeComputeEndpoint({ endpointId: fwaModel.id, functionName: 'ScoreFwaRisk', input: { claimId: 'X' } }),
  );
});
