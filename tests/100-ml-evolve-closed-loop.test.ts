import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { Conflict, InvalidInput, NotFound, PermissionDenied, type Principal } from '../packages/core/identity.js';
import { foundryModelArtifactRid } from '../packages/core/rid.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { CandidateBundles, extractModelArtifactProvenance } from '../packages/runtime/candidate-bundles.js';
import {
  ComputeRegistry,
  type CompensatingReloadOutcome,
  type ComputeEndpointProbeResult,
  type ComputeEndpointRecord,
  type ComputeInvocationRecord,
  type ComputeOutcomeDriftSummary,
  type EndpointModelBindingTransitionResult,
  type PredictionOutcomeRecord,
} from '../packages/runtime/compute-registry.js';
import { Database } from '../packages/runtime/database.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import { OntologyClient, OntologyHttpError } from '../packages/sdk/client.js';
import { fixture } from './platform-fixture.js';

function sha256(text: string): string {
  return createHash('sha256').update(text, 'utf8').digest('hex');
}

function mlEvolveOntology(version = '1'): OntologyDocument {
  return {
    id: 'MlEvolveClosedLoop',
    version,
    objectTypes: [
      {
        apiName: 'Claim',
        displayName: 'Claim',
        description: 'Claim scored by ML evolve models',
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
        description: 'Score claim via ML model',
        parameters: { type: 'object', properties: { claimId: { type: 'string' } }, required: ['claimId'] },
        returns: { type: 'object' },
        dependencies: { objectTypes: ['Claim'] },
      },
    ],
    actionTypes: [],
    dataSources: [],
    agentProfiles: [],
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

test('Item #109.1 — Ghost model_artifact rejection & strict CandidateBundle four-eyes/manifest/freshness gate on model binding', async t => {
  const f = await fixture();
  t.after(f.close);
  await installOwnerIsolation(f.db);
  await assertOwnerIsolation(f.db);

  const doc = mlEvolveOntology('1');
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([['ScoreClaimMl', async () => ({ score: 0.5 })]]),
    new Map(),
  );
  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, doc.id);
  const model = await metadata.publish(doc, capabilities, f.publisher);

  const creatorP: Principal = { owner: 'evolve-creator', scopes: ['ontology:read', 'ontology:write'] };
  const reviewerP: Principal = { owner: 'evolve-reviewer', scopes: ['ontology:read', 'ontology:write'] };
  const evaluatorP: Principal = { owner: 'evolve-ci-eval', scopes: ['ontology:read', 'ontology:write'] };
  const untrustedP: Principal = { owner: 'evolve-untrusted', scopes: ['ontology:read', 'ontology:write'] };
  const outsiderP: Principal = { owner: 'evolve-outsider', scopes: ['ontology:read', 'ontology:write'] };
  const orgId = 'org-item109-gov';

  await f.db.query(
    `INSERT INTO ${f.db.schema}.organizations(id, display_name, status, created_by)
     VALUES ($1, 'Item109 Governance Org', 'active', $2) ON CONFLICT DO NOTHING`,
    [orgId, creatorP.owner],
  );
  for (const [subject, role] of [
    [creatorP.owner, 'admin'],
    [reviewerP.owner, 'admin'],
    [evaluatorP.owner, 'editor'],
    [untrustedP.owner, 'editor'],
  ] as const) {
    await f.db.query(
      `INSERT INTO ${f.db.schema}.organization_members(organization_id, member_owner, role, added_by)
       VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`,
      [orgId, subject, role, creatorP.owner],
    );
  }
  await f.db.query(
    `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
     VALUES ($1, 'group', 'trusted-ml-evals') ON CONFLICT DO NOTHING`,
    [evaluatorP.owner],
  );
  for (const p of [creatorP, reviewerP, outsiderP]) {
    await setGrants(f.db, p.owner, [
      ...businessGrants(model),
      { resource: doc.id, permission: 'view_definition' },
      { resource: doc.id, permission: 'edit_definition' },
      { resource: doc.id, permission: 'manage_definition' },
    ]);
  }
  for (const p of [evaluatorP, untrustedP]) {
    await setGrants(f.db, p.owner, [
      ...businessGrants(model),
      { resource: doc.id, permission: 'view_definition' },
      { resource: doc.id, permission: 'edit_definition' },
    ]);
  }

  const creator = (await Access.load(f.db, creatorP, undefined, [doc.id])).forOrganization(orgId);
  const reviewer = (await Access.load(f.db, reviewerP, undefined, [doc.id])).forOrganization(orgId);
  const evaluator = (await Access.load(f.db, evaluatorP, undefined, [doc.id])).forOrganization(orgId);
  const untrusted = (await Access.load(f.db, untrustedP, undefined, [doc.id])).forOrganization(orgId);
  const outsider = await Access.load(f.db, outsiderP, undefined, [doc.id]);

  const computeRegistry = new ComputeRegistry(f.db, { allowLocalHttp: true });
  const bundles = new CandidateBundles(f.db);

  const digestV1 = sha256('evolve-fwa-v1');
  const digestV2 = sha256('evolve-fwa-v2');
  const ghostDigest = sha256('non-existent-ghost-model');
  const outsiderDigest = sha256('outsider-only-model');

  // Outsider registers a model in their private scope — must NOT satisfy org bundle refs!
  await computeRegistry.registerModelArtifact(outsider, model, {
    artifactDigest: outsiderDigest,
    modelName: 'outsider-model',
    modelVersion: '1.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/outsider/1.0.0.tar.gz',
  });

  // 1. Ghost model_artifact in artifactRefs MUST fail closed (NotFound)
  await assert.rejects(
    () =>
      bundles.create(creator, model, {
        name: 'ghost-artifact-ref-bundle',
        ontologyRelease: model.release,
        artifactRefs: [
          {
            kind: 'model_artifact',
            modelArtifactDigest: ghostDigest,
            modelName: 'ghost-model',
            modelVersion: '1.0.0',
          },
        ],
      }),
    NotFound,
  );

  // Ghost model_artifact in externalArtifacts MUST also fail closed (NotFound)
  await assert.rejects(
    () =>
      bundles.create(creator, model, {
        name: 'ghost-external-artifact-bundle',
        ontologyRelease: model.release,
        externalArtifacts: {
          ghostModel: {
            rid: foundryModelArtifactRid(ghostDigest),
            kind: 'model_artifact',
            version: '1.0.0',
            digest: ghostDigest,
          },
        },
      }),
    NotFound,
  );

  // Cross-scope model_artifact digest MUST also fail closed (NotFound)
  await assert.rejects(
    () =>
      bundles.create(creator, model, {
        name: 'cross-scope-model-bundle',
        ontologyRelease: model.release,
        artifactRefs: [
          {
            kind: 'model_artifact',
            modelArtifactDigest: outsiderDigest,
            modelName: 'outsider-model',
            modelVersion: '1.0.0',
          },
        ],
      }),
    NotFound,
  );

  // Register real immutable ModelArtifacts v1 & v2 and endpoints A & B in org scope
  const artV1 = await computeRegistry.registerModelArtifact(creator, model, {
    artifactDigest: digestV1,
    modelName: 'fwa-scorer',
    modelVersion: '1.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/fwa-scorer/1.0.0/weights.tar.gz',
    evalSummary: { brierError: 0.05 },
  });
  const artV2 = await computeRegistry.registerModelArtifact(creator, model, {
    artifactDigest: digestV2,
    modelName: 'fwa-scorer',
    modelVersion: '2.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/fwa-scorer/2.0.0/weights.tar.gz',
    evalSummary: { brierError: 0.04 },
  });
  const epA = await computeRegistry.register(creator, model, {
    name: 'fwa-endpoint-a',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: 'http://127.0.0.1:19991/predict',
  });
  const epB = await computeRegistry.register(creator, model, {
    name: 'fwa-endpoint-b',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: 'http://127.0.0.1:19992/predict',
  });

  // Pre-policy bundles to test four-eyes & untrusted-evaluator retroactive detection at bind time!
  const selfApprovedBundle = await bundles.create(creator, model, {
    name: 'self-approved-before-policy',
    ontologyRelease: model.release,
    artifactRefs: [
      {
        kind: 'model_artifact',
        modelArtifactDigest: digestV1,
        modelName: artV1.modelName,
        modelVersion: artV1.modelVersion,
      },
    ],
  });
  await bundles.recordEvaluation(evaluator, model, {
    bundleDigest: selfApprovedBundle.bundleDigest,
    policy: 'ml_eval',
    evaluatorKind: 'agent_eval',
    passed: true,
    checks: [{ name: 'auc', passed: true }],
  });
  await bundles.recordEvaluation(creator, model, {
    bundleDigest: selfApprovedBundle.bundleDigest,
    policy: 'ml_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'self-signoff', passed: true }],
  });

  const untrustedEvalBundle = await bundles.create(creator, model, {
    name: 'untrusted-eval-before-policy',
    ontologyRelease: model.release,
    agentConfigDigest: sha256('distinct-bundle-for-untrusted-eval'),
    artifactRefs: [
      {
        kind: 'model_artifact',
        modelArtifactDigest: digestV1,
        modelName: artV1.modelName,
        modelVersion: artV1.modelVersion,
      },
    ],
  });
  await bundles.recordEvaluation(untrusted, model, {
    bundleDigest: untrustedEvalBundle.bundleDigest,
    policy: 'ml_eval',
    evaluatorKind: 'agent_eval',
    passed: true,
    checks: [{ name: 'auc', passed: true }],
  });
  await bundles.recordEvaluation(reviewer, model, {
    bundleDigest: untrustedEvalBundle.bundleDigest,
    policy: 'ml_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'signoff', passed: true }],
  });

  // Now enable strict bundle_evaluation_policy for model_artifact / model_change!
  await bundles.setPolicy(creator, model, {
    requiredPolicies: [
      {
        policy: 'ml_eval',
        evaluatorKind: 'agent_eval',
        enforcedChangeClasses: ['model_change'],
        maxAgeSeconds: 3600,
      },
      {
        policy: 'ml_signoff',
        evaluatorKind: 'human_signoff',
        enforcedArtifactKinds: ['model_artifact'],
      },
    ],
    trustedEvaluators: {
      agent_eval: { groups: ['trusted-ml-evals'] },
      human_signoff: { roles: ['admin'], requireDistinctFromCreator: true },
    },
    requireDistinctFromCreator: true,
  });

  // 2a. Omitting bundleDigest on bind_endpoint_model MUST fail closed (409)
  await assert.rejects(
    () => computeRegistry.bindEndpointModel(creator, model, { endpointId: epA.id, artifactDigest: digestV1 }),
    (err: unknown) => err instanceof Conflict && /bundleDigest/i.test(err.message),
  );

  // 2b. Omitting bundleDigest on register_compute_endpoint with model binding MUST fail closed (409)
  await assert.rejects(
    () =>
      computeRegistry.register(creator, model, {
        name: 'fwa-endpoint-new',
        version: '1.0.0',
        kind: 'ml_model',
        endpointUrl: 'http://127.0.0.1:19993/predict',
        modelArtifactDigest: digestV1,
      }),
    (err: unknown) => err instanceof Conflict && /bundleDigest/i.test(err.message),
  );

  // 2c. Draft bundle MUST fail closed (409)
  const draftBundle = await bundles.create(creator, model, {
    name: 'draft-v1-bundle',
    ontologyRelease: model.release,
    agentConfigDigest: sha256('draft-bundle-salt'),
    artifactRefs: [
      {
        kind: 'model_artifact',
        modelArtifactDigest: digestV1,
        modelName: artV1.modelName,
        modelVersion: artV1.modelVersion,
        endpointId: epA.id,
        endpointName: epA.name,
      },
    ],
  });
  await assert.rejects(
    () =>
      computeRegistry.bindEndpointModel(creator, model, {
        endpointId: epA.id,
        artifactDigest: digestV1,
        bundleDigest: draftBundle.bundleDigest,
      }),
    (err: unknown) => err instanceof Conflict && /ml_eval:missing/i.test(err.message),
  );

  // 2d. Chained baseBundleDigest with identical model_artifact MUST NOT evade model_change policy!
  const chainedEvasionBundle = await bundles.create(creator, model, {
    name: 'chained-evasion-bundle',
    baseBundleDigest: draftBundle.bundleDigest,
    ontologyRelease: model.release,
    agentConfigDigest: sha256('evasion-salt'),
    artifactRefs: [
      {
        kind: 'model_artifact',
        modelArtifactDigest: digestV1,
        modelName: artV1.modelName,
        modelVersion: artV1.modelVersion,
        endpointId: epA.id,
        endpointName: epA.name,
      },
    ],
  });
  await bundles.recordEvaluation(reviewer, model, {
    bundleDigest: chainedEvasionBundle.bundleDigest,
    policy: 'ml_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'signoff', passed: true }],
  });
  await assert.rejects(
    () =>
      computeRegistry.bindEndpointModel(creator, model, {
        endpointId: epA.id,
        artifactDigest: digestV1,
        bundleDigest: chainedEvasionBundle.bundleDigest,
      }),
    (err: unknown) => err instanceof Conflict && /ml_eval:missing/i.test(err.message),
  );

  // 2e. Failed evaluation MUST fail closed (409)
  const failedBundle = await bundles.create(creator, model, {
    name: 'failed-v1-bundle',
    ontologyRelease: model.release,
    agentConfigDigest: sha256('failed-bundle-salt'),
    artifactRefs: [
      {
        kind: 'model_artifact',
        modelArtifactDigest: digestV1,
        modelName: artV1.modelName,
        modelVersion: artV1.modelVersion,
      },
    ],
  });
  await bundles.recordEvaluation(evaluator, model, {
    bundleDigest: failedBundle.bundleDigest,
    policy: 'ml_eval',
    evaluatorKind: 'agent_eval',
    passed: false,
    checks: [{ name: 'auc', passed: false }],
  });
  await bundles.recordEvaluation(reviewer, model, {
    bundleDigest: failedBundle.bundleDigest,
    policy: 'ml_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'signoff', passed: true }],
  });
  await assert.rejects(
    () =>
      computeRegistry.bindEndpointModel(creator, model, {
        endpointId: epA.id,
        artifactDigest: digestV1,
        bundleDigest: failedBundle.bundleDigest,
      }),
    (err: unknown) => err instanceof Conflict && /ml_eval:failed/i.test(err.message),
  );

  // 2f. Expired evaluation MUST fail closed (409)
  const expiredBundle = await bundles.create(creator, model, {
    name: 'expired-v1-bundle',
    ontologyRelease: model.release,
    agentConfigDigest: sha256('expired-bundle-salt'),
    artifactRefs: [
      {
        kind: 'model_artifact',
        modelArtifactDigest: digestV1,
        modelName: artV1.modelName,
        modelVersion: artV1.modelVersion,
      },
    ],
  });
  await bundles.recordEvaluation(evaluator, model, {
    bundleDigest: expiredBundle.bundleDigest,
    policy: 'ml_eval',
    evaluatorKind: 'agent_eval',
    passed: true,
    checks: [{ name: 'auc', passed: true }],
    expiresAt: '2020-01-01T00:00:00Z',
  });
  await bundles.recordEvaluation(reviewer, model, {
    bundleDigest: expiredBundle.bundleDigest,
    policy: 'ml_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'signoff', passed: true }],
  });
  await assert.rejects(
    () =>
      computeRegistry.bindEndpointModel(creator, model, {
        endpointId: epA.id,
        artifactDigest: digestV1,
        bundleDigest: expiredBundle.bundleDigest,
      }),
    (err: unknown) => err instanceof Conflict && /ml_eval:expired/i.test(err.message),
  );

  // 2g. Self-approved (four-eyes violation) MUST fail closed (409)
  await assert.rejects(
    () =>
      computeRegistry.bindEndpointModel(creator, model, {
        endpointId: epA.id,
        artifactDigest: digestV1,
        bundleDigest: selfApprovedBundle.bundleDigest,
      }),
    (err: unknown) => err instanceof Conflict && /self_signoff_rejected/i.test(err.message),
  );

  // 2h. Untrusted evaluator MUST fail closed (409)
  await assert.rejects(
    () =>
      computeRegistry.bindEndpointModel(creator, model, {
        endpointId: epA.id,
        artifactDigest: digestV1,
        bundleDigest: untrustedEvalBundle.bundleDigest,
      }),
    (err: unknown) => err instanceof Conflict && /untrusted_evaluator/i.test(err.message),
  );

  // 2i. Properly approved bundle pinned to epA + artV1
  await bundles.recordEvaluation(evaluator, model, {
    bundleDigest: draftBundle.bundleDigest,
    policy: 'ml_eval',
    evaluatorKind: 'agent_eval',
    passed: true,
    checks: [{ name: 'auc>=0.9', passed: true }],
  });
  await bundles.recordEvaluation(reviewer, model, {
    bundleDigest: draftBundle.bundleDigest,
    policy: 'ml_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'four-eyes', passed: true }],
  });

  // Wrong artifactDigest with approved v1 bundle MUST fail closed (409)
  await assert.rejects(
    () =>
      computeRegistry.bindEndpointModel(creator, model, {
        endpointId: epA.id,
        artifactDigest: digestV2,
        bundleDigest: draftBundle.bundleDigest,
      }),
    (err: unknown) => err instanceof Conflict && /does not reference ModelArtifact digest/i.test(err.message),
  );

  // Wrong endpoint (bundle pinned to epA, trying to bind epB) MUST fail closed (409)
  await assert.rejects(
    () =>
      computeRegistry.bindEndpointModel(creator, model, {
        endpointId: epB.id,
        artifactDigest: digestV1,
        bundleDigest: draftBundle.bundleDigest,
      }),
    (err: unknown) => err instanceof Conflict && /different endpoint/i.test(err.message),
  );

  // Valid approved bundle binds epA -> artV1 cleanly!
  const boundV1 = await computeRegistry.bindEndpointModel(creator, model, {
    endpointId: epA.id,
    artifactDigest: digestV1,
    bundleDigest: draftBundle.bundleDigest,
  });
  assert.equal(boundV1.binding.artifactDigest, digestV1);
  assert.equal(boundV1.binding.bundleDigest, draftBundle.bundleDigest);

  // Approve v2 bundle (unpinned to endpointId so register_compute_endpoint can bind it too!)
  const approvedV2Bundle = await bundles.create(creator, model, {
    name: 'approved-v2-bundle',
    baseBundleDigest: draftBundle.bundleDigest,
    ontologyRelease: model.release,
    artifactRefs: [
      {
        kind: 'model_artifact',
        modelArtifactDigest: digestV2,
        modelName: artV2.modelName,
        modelVersion: artV2.modelVersion,
      },
    ],
  });
  await bundles.recordEvaluation(evaluator, model, {
    bundleDigest: approvedV2Bundle.bundleDigest,
    policy: 'ml_eval',
    evaluatorKind: 'agent_eval',
    passed: true,
    checks: [{ name: 'auc>=0.92', passed: true }],
  });
  await bundles.recordEvaluation(reviewer, model, {
    bundleDigest: approvedV2Bundle.bundleDigest,
    policy: 'ml_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'four-eyes-v2', passed: true }],
  });

  // register_compute_endpoint WITH approved bundleDigest succeeds for initial bind!
  const registeredWithBundle = await computeRegistry.register(creator, model, {
    name: 'fwa-endpoint-new',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: 'http://127.0.0.1:19993/predict',
    modelArtifactDigest: digestV2,
    bundleDigest: approvedV2Bundle.bundleDigest,
  });
  assert.equal(registeredWithBundle.activeModelBinding?.artifactDigest, digestV2);
  assert.equal(registeredWithBundle.activeModelBinding?.bundleDigest, approvedV2Bundle.bundleDigest);

  // Promote epA to v2 with approvedV2Bundle, then verify rollback back to v1 works WITHOUT re-approval
  // even after draftBundle (v1's original bundle) is superseded!
  const promotedV2 = await computeRegistry.bindEndpointModel(creator, model, {
    endpointId: epA.id,
    artifactDigest: digestV2,
    bundleDigest: approvedV2Bundle.bundleDigest,
    transition: 'promote',
  });
  assert.equal(promotedV2.binding.artifactDigest, digestV2);

  await bundles.supersede(creator, model, draftBundle.bundleDigest);

  // Explicit rollback WITH a superseded bundleDigest explicitly supplied MUST fail closed (409)
  await assert.rejects(
    () =>
      computeRegistry.rollbackEndpointModel(creator, model, {
        endpointId: epA.id,
        targetArtifactDigest: digestV1,
        bundleDigest: draftBundle.bundleDigest,
      }),
    (err: unknown) => err instanceof Conflict && /superseded/i.test(err.message),
  );

  // Explicit rollback WITHOUT bundleDigest succeeds without re-approval!
  const rolledBackV1 = await computeRegistry.rollbackEndpointModel(creator, model, {
    endpointId: epA.id,
    targetArtifactDigest: digestV1,
    reason: 'emergency drift rollback',
  });
  assert.equal(rolledBackV1.binding.artifactDigest, digestV1);
  assert.equal(rolledBackV1.previousBinding?.bindingStatus, 'rolled_back');

  // Manifest digest tampering in DB MUST fail closed (409)!
  await f.db.withOwner(creator.actorOwner, () =>
    f.db.query(
      `UPDATE ${f.db.schema}.candidate_bundles
       SET manifest = jsonb_set(manifest, '{agentConfigDigest}', '"tampered"'::jsonb)
       WHERE bundle_digest = $1`,
      [approvedV2Bundle.bundleDigest],
    ),
  );
  await assert.rejects(
    () =>
      computeRegistry.bindEndpointModel(creator, model, {
        endpointId: epB.id,
        artifactDigest: digestV2,
        bundleDigest: approvedV2Bundle.bundleDigest,
      }),
    (err: unknown) => err instanceof Conflict && /manifest digest integrity mismatch/i.test(err.message),
  );
});

test('Item #109.2 — Two-phase reload-before-flip, health readback, zero DB locks during reload, CAS conflict, rollback reload, SSRF, probe & invoke served-digest verification', async t => {
  const f = await fixture();
  t.after(f.close);
  await installOwnerIsolation(f.db);
  await assertOwnerIsolation(f.db);

  const doc = mlEvolveOntology('1');
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([['ScoreClaimMl', async () => ({ score: 0.5 })]]),
    new Map(),
  );
  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, doc.id);
  const model = await metadata.publish(doc, capabilities, f.publisher);

  const adminP: Principal = { owner: 'reload-admin', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, adminP.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'view_definition' },
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  const admin = await Access.load(f.db, adminP, undefined, [doc.id]);

  // 1. SSRF checks on reloadUrl & healthUrl when allowLocalHttp is false!
  const strictRegistry = new ComputeRegistry(f.db, {
    allowLocalHttp: false,
    dnsLookup: async host => {
      if (host === 'private-dns.example.com') return [{ address: '10.0.0.42', family: 4 }];
      return [{ address: '93.184.216.34', family: 4 }];
    },
  });
  await assert.rejects(
    () =>
      strictRegistry.register(admin, model, {
        name: 'ssrf-test-1',
        kind: 'ml_model',
        endpointUrl: 'https://model.example.com/predict',
        reloadUrl: 'http://127.0.0.1:8080/reload',
      }),
    InvalidInput,
  );
  await assert.rejects(
    () =>
      strictRegistry.register(admin, model, {
        name: 'ssrf-test-2',
        kind: 'ml_model',
        endpointUrl: 'https://model.example.com/predict',
        healthUrl: 'https://user:secret@model.example.com/health',
      }),
    InvalidInput,
  );
  await assert.rejects(
    () =>
      strictRegistry.register(admin, model, {
        name: 'ssrf-test-3',
        kind: 'ml_model',
        endpointUrl: 'https://model.example.com/predict',
        reloadUrl: 'https://private-dns.example.com/reload',
      }),
    InvalidInput,
  );

  // 2. Programmable local mock inference server supporting /reload, /health, /predict with Bearer auth!
  const expectedToken = 'vault-ml-reload-secret-2026';
  let activeLoadedDigest: string | null = null;
  let reloadMode: 'ok' | 'http_500' | 'timeout' | 'mismatch_digest' | 'slow_500ms' = 'ok';
  let healthMode: 'ok' | 'unhealthy' | 'mismatch_digest' | 'omit_digest' = 'ok';
  let predictServedDigestOverride: string | null | undefined = undefined;
  let onSlowReloadEntered: (() => void) | null = null;
  const reloadCalls: Record<string, unknown>[] = [];
  let healthCalls = 0;

  const mlServer = createServer((req, res) => {
    if (req.headers.authorization !== `Bearer ${expectedToken}`) {
      res.writeHead(401, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: 'unauthorized' }));
      return;
    }
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      void (async () => {
        if (req.method === 'POST' && req.url === '/reload') {
          const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown>;
          reloadCalls.push(body);
          if (reloadMode === 'http_500') {
            res.writeHead(500, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ error: 'cuda OOM loading weights' }));
            return;
          }
          if (reloadMode === 'timeout') {
            await delay(900);
            if (!res.destroyed) {
              res.writeHead(200, { 'content-type': 'application/json' });
              res.end(JSON.stringify({ status: 'too-late' }));
            }
            return;
          }
          if (reloadMode === 'mismatch_digest') {
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ active_model_digest: sha256('wrong-reloaded-weights') }));
            return;
          }
          if (reloadMode === 'slow_500ms') {
            const notify = onSlowReloadEntered;
            onSlowReloadEntered = null;
            notify?.();
            await delay(500);
          }
          activeLoadedDigest = String(body.artifactDigest);
          res.writeHead(200, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ status: 'loaded', active_model_digest: activeLoadedDigest }));
          return;
        }
        if (req.method === 'GET' && req.url === '/health') {
          healthCalls += 1;
          if (healthMode === 'unhealthy') {
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ status: 'degraded', healthy: false, activeArtifactDigest: activeLoadedDigest }));
            return;
          }
          if (healthMode === 'mismatch_digest') {
            res.writeHead(200, {
              'content-type': 'application/json',
              'x-mdn-active-model-digest': sha256('stale-health-weights'),
            });
            res.end(JSON.stringify({ status: 'healthy', activeArtifactDigest: sha256('stale-health-weights') }));
            return;
          }
          if (healthMode === 'omit_digest') {
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ status: 'healthy' }));
            return;
          }
          res.writeHead(200, {
            'content-type': 'application/json',
            ...(activeLoadedDigest ? { 'x-mdn-active-model-digest': activeLoadedDigest } : {}),
          });
          res.end(JSON.stringify({ status: 'healthy', activeArtifactDigest: activeLoadedDigest }));
          return;
        }
        if (req.method === 'POST' && req.url === '/predict') {
          const servedHeader = predictServedDigestOverride === undefined
            ? activeLoadedDigest
            : predictServedDigestOverride;
          res.writeHead(200, {
            'content-type': 'application/json',
            ...(servedHeader ? { 'x-mdn-served-model-digest': servedHeader } : {}),
          });
          res.end(JSON.stringify({ riskScore: 0.88 }));
          return;
        }
        res.writeHead(404);
        res.end();
      })();
    });
  });
  mlServer.listen(0, '127.0.0.1');
  await once(mlServer, 'listening');
  t.after(() => mlServer.close());
  const mlPort = (mlServer.address() as AddressInfo).port;
  const mlBase = `http://127.0.0.1:${mlPort}`;

  const registry = new ComputeRegistry(f.db, {
    allowLocalHttp: true,
    secrets: {
      get: async ref => {
        if (ref === 'vault://ml/reload-token') return expectedToken;
        throw new Error(`Unknown secretRef ${ref}`);
      },
    },
  });

  const digestV1 = sha256('reload-model-v1');
  const digestV2 = sha256('reload-model-v2');
  const digestV3 = sha256('reload-model-v3');
  const artV1 = await registry.registerModelArtifact(admin, model, {
    artifactDigest: digestV1,
    modelName: 'reload-fwa',
    modelVersion: '1.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/reload-fwa/1.0.0.tar.gz',
  });
  await registry.registerModelArtifact(admin, model, {
    artifactDigest: digestV2,
    modelName: 'reload-fwa',
    modelVersion: '2.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/reload-fwa/2.0.0.tar.gz',
  });
  await registry.registerModelArtifact(admin, model, {
    artifactDigest: digestV3,
    modelName: 'reload-fwa',
    modelVersion: '3.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/reload-fwa/3.0.0.tar.gz',
  });

  // Missing reloadUrl when requireVerifiedReload=true or verifyReload=true MUST fail closed!
  const noReloadEp = await registry.register(admin, model, {
    name: 'no-reload-url-ep',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBase}/predict`,
    requireVerifiedReload: true,
  });
  await assert.rejects(
    () => registry.bindEndpointModel(admin, model, { endpointId: noReloadEp.id, artifactDigest: digestV1 }),
    (err: unknown) => err instanceof Conflict && /reloadUrl/i.test(err.message),
  );

  // Register governed endpoint with reloadUrl + healthUrl + secretRef + requireVerifiedReload=true
  const ep = await registry.register(admin, model, {
    name: 'live-reload-fwa',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBase}/predict`,
    reloadUrl: `${mlBase}/reload`,
    healthUrl: `${mlBase}/health`,
    reloadTimeoutMs: 500,
    requireVerifiedReload: true,
    secretRef: 'vault://ml/reload-token',
  });
  assert.equal(ep.reloadUrl, `${mlBase}/reload`);
  assert.equal(ep.healthUrl, `${mlBase}/health`);
  assert.equal(ep.reloadTimeoutMs, 500);
  assert.equal(ep.requireVerifiedReload, true);

  // Initial verified bind to v1 succeeds and persists reloadReceipt + apolloDeliveryId!
  const boundV1 = await registry.bindEndpointModel(admin, model, {
    endpointId: ep.id,
    artifactDigest: digestV1,
    apolloDeliveryId: 'apollo-deliv-001',
  });
  assert.equal(boundV1.binding.artifactDigest, digestV1);
  assert.equal(boundV1.binding.apolloDeliveryId, 'apollo-deliv-001');
  assert.ok(boundV1.binding.reloadReceipt);
  assert.equal(boundV1.binding.reloadReceipt.reloadStatusCode, 200);
  assert.equal(boundV1.binding.reloadReceipt.healthChecked, true);
  assert.equal(boundV1.binding.reloadReceipt.healthStatusCode, 200);
  assert.equal(boundV1.binding.reloadReceipt.healthReportedDigest, digestV1);
  assert.equal(boundV1.binding.reloadReceipt.verifiedDigest, digestV1);
  assert.equal(reloadCalls.at(-1)?.artifactUri, artV1.artifactUri);
  assert.equal(reloadCalls.at(-1)?.apolloDeliveryId, 'apollo-deliv-001');

  // probe_compute_endpoint reports healthy + digest matched!
  const probe1 = await registry.probeEndpoint(admin, model, { endpointId: ep.id });
  assert.equal(probe1.reachable, true);
  assert.equal(probe1.healthy, true);
  assert.equal(probe1.digestParity, 'matched');
  assert.equal(probe1.digestMatched, true);
  assert.equal(probe1.expectedArtifactDigest, digestV1);
  assert.equal(probe1.reportedArtifactDigest, digestV1);

  // 3. Reload failure modes leave prior active binding (v1) completely untouched!
  const assertStillV1 = async () => {
    const active = await registry.getActiveEndpointModelBinding(admin, model, { endpointId: ep.id });
    assert.equal(active?.artifactDigest, digestV1);
    assert.equal(active?.id, boundV1.binding.id);
  };

  reloadMode = 'http_500';
  await assert.rejects(
    () => registry.bindEndpointModel(admin, model, { endpointId: ep.id, artifactDigest: digestV2, transition: 'promote' }),
    (err: unknown) => err instanceof Conflict && /HTTP 500/i.test(err.message),
  );
  await assertStillV1();

  reloadMode = 'timeout';
  await assert.rejects(
    () => registry.bindEndpointModel(admin, model, { endpointId: ep.id, artifactDigest: digestV2, transition: 'promote' }),
    (err: unknown) => err instanceof Conflict && /timed out/i.test(err.message),
  );
  await assertStillV1();

  reloadMode = 'mismatch_digest';
  await assert.rejects(
    () => registry.bindEndpointModel(admin, model, { endpointId: ep.id, artifactDigest: digestV2, transition: 'promote' }),
    (err: unknown) => err instanceof Conflict && /digest mismatch/i.test(err.message),
  );
  await assertStillV1();

  reloadMode = 'ok';
  healthMode = 'unhealthy';
  await assert.rejects(
    () => registry.bindEndpointModel(admin, model, { endpointId: ep.id, artifactDigest: digestV2, transition: 'promote' }),
    (err: unknown) => err instanceof Conflict && /unhealthy/i.test(err.message),
  );
  await assertStillV1();

  healthMode = 'mismatch_digest';
  await assert.rejects(
    () => registry.bindEndpointModel(admin, model, { endpointId: ep.id, artifactDigest: digestV2, transition: 'promote' }),
    (err: unknown) => err instanceof Conflict && /digest mismatch/i.test(err.message),
  );
  await assertStillV1();

  healthMode = 'omit_digest';
  await assert.rejects(
    () => registry.bindEndpointModel(admin, model, { endpointId: ep.id, artifactDigest: digestV2, transition: 'promote' }),
    (err: unknown) => err instanceof Conflict && /did not report active model digest/i.test(err.message),
  );
  await assertStillV1();

  // 4. Zero DB locks held during slow 500ms reload + concurrent CAS conflict!
  // Register an endpoint with reloadTimeoutMs=2000 so 500ms slow reload completes cleanly
  const epCas = await registry.register(admin, model, {
    name: 'live-reload-cas',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBase}/predict`,
    reloadUrl: `${mlBase}/reload`,
    healthUrl: `${mlBase}/health`,
    reloadTimeoutMs: 2500,
    requireVerifiedReload: true,
    secretRef: 'vault://ml/reload-token',
  });
  healthMode = 'ok';
  reloadMode = 'ok';
  const casBoundV1 = await registry.bindEndpointModel(admin, model, {
    endpointId: epCas.id,
    artifactDigest: digestV1,
  });
  assert.equal(casBoundV1.binding.artifactDigest, digestV1);

  // Start slow 500ms reload (v1 -> v2) and wait until server is inside the HTTP handler
  let slowEnteredResolve!: () => void;
  const slowEntered = new Promise<void>(resolve => {
    slowEnteredResolve = resolve;
  });
  onSlowReloadEntered = slowEnteredResolve;
  reloadMode = 'slow_500ms';
  const slowBindPromise = registry.bindEndpointModel(admin, model, {
    endpointId: epCas.id,
    artifactDigest: digestV2,
    transition: 'promote',
  });
  await slowEntered;

  // Prove ZERO DB locks are held on compute_endpoints or ml_endpoint_model_bindings during slow HTTP reload:
  // SELECT ... FOR UPDATE NOWAIT MUST succeed immediately (<150ms)!
  const lockCheckStart = Date.now();
  await f.db.withOwner(admin.actorOwner, () =>
    f.db.transaction(async tx => {
      const epRow = await f.db.query(
        `SELECT id FROM ${f.db.schema}.compute_endpoints WHERE id=$1 FOR UPDATE NOWAIT`,
        [epCas.id],
        tx,
      );
      assert.equal(epRow.rowCount, 1);
      const bindRow = await f.db.query(
        `SELECT id FROM ${f.db.schema}.ml_endpoint_model_bindings WHERE endpoint_id=$1 AND binding_status='active' FOR UPDATE NOWAIT`,
        [epCas.id],
        tx,
      );
      assert.equal(bindRow.rowCount, 1);
    }),
  );
  const lockCheckDuration = Date.now() - lockCheckStart;
  assert.ok(lockCheckDuration < 250, `Expected FOR UPDATE NOWAIT to succeed immediately during reload, took ${lockCheckDuration}ms`);

  // While slowBindPromise (v1 -> v2) holds the short-TTL transition lease, a concurrent promotion (v1 -> v3)
  // MUST fail fast in Phase 1 with 409 Conflict BEFORE calling POST /reload (zero split-brain!).
  const reloadCountBeforeConcurrent = reloadCalls.length;
  reloadMode = 'ok';
  await assert.rejects(
    () =>
      registry.bindEndpointModel(admin, model, {
        endpointId: epCas.id,
        artifactDigest: digestV3,
        transition: 'promote',
        apolloDeliveryId: 'apollo-blocked-by-lease',
      }),
    (err: unknown) => err instanceof Conflict && /reload transition in progress/i.test(err.message),
  );
  assert.equal(reloadCalls.length, reloadCountBeforeConcurrent, 'Concurrent promotion must be rejected before issuing POST /reload');

  // Verify reload payload carried fencing metadata (expectedBindingId, expectedBindingSequence, transitionLeaseId)!
  const inflightReloadCall = reloadCalls.at(-1)!;
  assert.equal(inflightReloadCall.expectedBindingId, casBoundV1.binding.id);
  assert.equal(inflightReloadCall.expectedBindingSequence, casBoundV1.binding.sequence);
  assert.equal(typeof inflightReloadCall.transitionLeaseId, 'string');

  // Now simulate lease expiration while slowBindPromise (v1 -> v2) is still in flight so v3 acquires a new lease
  // and commits cleanly; when stale slowBindPromise finishes /reload and hits Phase 4, it MUST fail closed AND
  // execute a compensating reload restoring the live inference server back to v3!
  await f.db.query(
    `UPDATE ${f.db.schema}.compute_endpoints
     SET active_reload_lease_expires_at = now() - interval '1 second'
     WHERE id=$1`,
    [epCas.id],
  );
  const fastPromoteV3 = await registry.bindEndpointModel(admin, model, {
    endpointId: epCas.id,
    artifactDigest: digestV3,
    transition: 'promote',
    apolloDeliveryId: 'apollo-winner-v3',
  });
  assert.equal(fastPromoteV3.binding.artifactDigest, digestV3);

  // slowBindPromise finishes HTTP reload and attempts Phase 4 commit -> MUST fail closed with 409 Conflict
  // AND automatically restore the live inference server back to v3 via compensating reload!
  await assert.rejects(
    () => slowBindPromise,
    (err: unknown) =>
      err instanceof Conflict
      && /lease was lost or superseded|Concurrent endpoint model binding transition/i.test(err.message)
      && /compensatingReload=succeeded/i.test(err.message)
      && (err as Error & { compensatingReload?: CompensatingReloadOutcome }).compensatingReload?.status === 'succeeded'
      && (err as Error & { compensatingReload?: CompensatingReloadOutcome }).compensatingReload?.targetArtifactDigest === digestV3,
  );
  const activeAfterRace = await registry.getActiveEndpointModelBinding(admin, model, { endpointId: epCas.id });
  assert.equal(activeAfterRace?.artifactDigest, digestV3);
  assert.equal(activeLoadedDigest, digestV3, 'Compensating reload must converge live server back to committed DB artifact v3');

  // 5. Rollback reloads prior artifact digest (v1) and verifies health before flipping back!
  const healthBeforeRollback = healthCalls;
  const rolledBack = await registry.rollbackEndpointModel(admin, model, {
    endpointId: epCas.id,
    targetArtifactDigest: digestV1,
    apolloDeliveryId: 'apollo-rollback-v1',
  });
  assert.equal(rolledBack.binding.artifactDigest, digestV1);
  assert.equal(rolledBack.binding.apolloDeliveryId, 'apollo-rollback-v1');
  assert.equal(rolledBack.binding.reloadReceipt?.verifiedDigest, digestV1);
  assert.equal(reloadCalls.at(-1)?.transition, 'rollback');
  assert.equal(reloadCalls.at(-1)?.artifactDigest, digestV1);
  assert.ok(healthCalls > healthBeforeRollback);

  // 6. invoke() served-digest verification!
  // 6a. Matching served digest on requireVerifiedReload=true succeeds cleanly
  predictServedDigestOverride = digestV1;
  const okInvoke = await registry.invoke(admin, model, { endpointId: epCas.id, input: { claimId: 'C-1' } });
  assert.equal(okInvoke.status, 'succeeded');
  assert.equal(okInvoke.servedModelArtifactDigest, digestV1);
  assert.equal(okInvoke.servedDigestMismatch, false);

  // 6b. Mismatched served digest on requireVerifiedReload=true FAILS CLOSED (409), persists status='failed', and appends trace!
  predictServedDigestOverride = digestV2;
  await assert.rejects(
    () => registry.invoke(admin, model, { endpointId: epCas.id, input: { claimId: 'C-2' } }),
    (err: unknown) => err instanceof Conflict && /served model artifact digest mismatch/i.test(err.message),
  );
  const failedInvocations = await registry.listComputeInvocations(admin, model, {
    endpointId: epCas.id,
    status: 'failed',
  });
  assert.equal(failedInvocations.length, 1);
  assert.match(failedInvocations[0]!.error ?? '', /served model artifact digest mismatch/i);
  const traceRows = await f.db.withOwner(admin.actorOwner, () =>
    f.db.query<{ event: Record<string, unknown> }>(
      `SELECT event FROM ${f.db.schema}.execution_trace WHERE request_id = $1`,
      [`compute:${failedInvocations[0]!.id}`],
    ),
  );
  assert.equal(traceRows.rows.length, 1);
  assert.equal(traceRows.rows[0]!.event.servedDigestMismatch, true);
  assert.equal(traceRows.rows[0]!.event.servedModelArtifactDigest, digestV2);

  // 6c. Mismatched served digest on requireVerifiedReload=false succeeds with mismatch metadata & trace!
  const relaxedEp = await registry.register(admin, model, {
    name: 'relaxed-serve-ep',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBase}/predict`,
    requireVerifiedReload: false,
    secretRef: 'vault://ml/reload-token',
    modelArtifactDigest: digestV1,
  });
  predictServedDigestOverride = digestV3;
  const mismatchedRelaxed = await registry.invoke(admin, model, {
    endpointId: relaxedEp.id,
    input: { claimId: 'C-3' },
  });
  assert.equal(mismatchedRelaxed.status, 'succeeded');
  assert.equal(mismatchedRelaxed.servedModelArtifactDigest, digestV3);
  assert.equal(mismatchedRelaxed.servedDigestMismatch, true);
  const relaxedTrace = await f.db.withOwner(admin.actorOwner, () =>
    f.db.query<{ event: Record<string, unknown> }>(
      `SELECT event FROM ${f.db.schema}.execution_trace WHERE request_id = $1`,
      [`compute:${mismatchedRelaxed.id}`],
    ),
  );
  assert.equal(relaxedTrace.rows.length, 1);
  assert.equal(relaxedTrace.rows[0]!.event.servedDigestMismatch, true);
});

test('Item #109.3 — Outcome idempotency, bounded keyset pagination, drift summary + baseline deltas, list_compute_invocations, online upgrade 0.20.2, RLS & live SDK/MCP parity', async t => {
  const f = await fixture();
  t.after(f.close);
  await installOwnerIsolation(f.db);
  await assertOwnerIsolation(f.db);

  // Verify online upgrade step 0.20.2-ml-evolve-reload-and-outcome-idempotency applies cleanly from pre-0.20.2 state and is idempotent!
  await f.db.query(`
    ALTER TABLE ${f.db.schema}.compute_endpoints
      DROP COLUMN IF EXISTS reload_url,
      DROP COLUMN IF EXISTS health_url,
      DROP COLUMN IF EXISTS reload_timeout_ms,
      DROP COLUMN IF EXISTS require_verified_reload,
      DROP COLUMN IF EXISTS active_reload_lease_id,
      DROP COLUMN IF EXISTS active_reload_lease_expires_at;
    ALTER TABLE ${f.db.schema}.ml_endpoint_model_bindings
      DROP COLUMN IF EXISTS apollo_delivery_id,
      DROP COLUMN IF EXISTS reload_receipt;
    DROP INDEX IF EXISTS ${f.db.schema}.ml_prediction_outcomes_idempotency_idx;
    ALTER TABLE ${f.db.schema}.ml_prediction_outcomes
      DROP COLUMN IF EXISTS idempotency_key;
    DELETE FROM ${f.db.schema}.schema_migrations WHERE id = '0.20.2-ml-evolve-reload-and-outcome-idempotency';
  `);
  const upgradeRes = await upgradePublicationStorage(f.db, { mode: 'online' });
  assert.equal(upgradeRes.mode, 'online');
  assert.ok(upgradeRes.applied.includes('0.20.2-ml-evolve-reload-and-outcome-idempotency'));
  const upgradeRes2 = await upgradePublicationStorage(f.db, { mode: 'online' });
  assert.ok(upgradeRes2.skipped.includes('0.20.2-ml-evolve-reload-and-outcome-idempotency'));
  const leaseCols = (await f.db.query<{ column_name: string; data_type: string }>(
    `SELECT column_name, data_type FROM information_schema.columns
     WHERE table_schema = $1 AND table_name = 'compute_endpoints'
       AND column_name IN ('active_reload_lease_id', 'active_reload_lease_expires_at')
     ORDER BY column_name`,
    [f.schema],
  )).rows;
  assert.deepEqual(leaseCols, [
    { column_name: 'active_reload_lease_expires_at', data_type: 'timestamp with time zone' },
    { column_name: 'active_reload_lease_id', data_type: 'uuid' },
  ]);

  const doc = mlEvolveOntology('1');
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([['ScoreClaimMl', async () => ({ score: 0.5 })]]),
    new Map(),
  );
  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, doc.id);
  const model = await metadata.publish(doc, capabilities, f.publisher);

  const aliceP: Principal = { owner: 'drift-alice', scopes: ['ontology:read', 'ontology:write'] };
  const viewerP: Principal = { owner: 'drift-viewer', scopes: ['ontology:read'] };
  const bobP: Principal = { owner: 'drift-bob', scopes: ['ontology:read', 'ontology:write'] };
  const orgId = 'org-item109-drift';

  await f.db.query(
    `INSERT INTO ${f.db.schema}.organizations(id, display_name, status, created_by)
     VALUES ($1, 'Item109 Drift Org', 'active', $2) ON CONFLICT DO NOTHING`,
    [orgId, aliceP.owner],
  );
  await f.db.query(
    `INSERT INTO ${f.db.schema}.organization_members(organization_id, member_owner, role, added_by)
     VALUES ($1, $2, 'admin', $2), ($1, $3, 'viewer', $2) ON CONFLICT DO NOTHING`,
    [orgId, aliceP.owner, viewerP.owner],
  );
  await f.db.query(
    `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
     VALUES ($1, 'marking', 'secret') ON CONFLICT DO NOTHING`,
    [aliceP.owner],
  );
  for (const p of [aliceP, bobP]) {
    await setGrants(f.db, p.owner, [
      ...businessGrants(model),
      { resource: doc.id, permission: 'view_definition' },
      { resource: doc.id, permission: 'edit_definition' },
      { resource: doc.id, permission: 'manage_definition' },
    ]);
  }
  await setGrants(f.db, viewerP.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'view_definition' },
  ]);

  let failNextPredict = false;
  let loadedDigest: string | null = null;
  const mlServer = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      if (req.method === 'POST' && req.url === '/reload') {
        const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown>;
        loadedDigest = String(body.artifactDigest);
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ activeArtifactDigest: loadedDigest }));
        return;
      }
      if (req.method === 'GET' && req.url === '/health') {
        res.writeHead(200, {
          'content-type': 'application/json',
          ...(loadedDigest ? { 'x-mdn-active-model-digest': loadedDigest } : {}),
        });
        res.end(JSON.stringify({ status: 'ok', activeArtifactDigest: loadedDigest }));
        return;
      }
      if (req.method === 'POST' && req.url === '/predict') {
        if (failNextPredict) {
          failNextPredict = false;
          res.writeHead(500, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: 'inference error' }));
          return;
        }
        res.writeHead(200, {
          'content-type': 'application/json',
          ...(loadedDigest ? { 'x-mdn-served-model-digest': loadedDigest } : {}),
        });
        res.end(JSON.stringify({ riskScore: 0.72 }));
        return;
      }
      if (req.method === 'POST' && req.url === '/train-async') {
        res.writeHead(202, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ jobId: 'gpu-job-109', status: 'queued' }));
        return;
      }
      res.writeHead(404);
      res.end();
    });
  });
  mlServer.listen(0, '127.0.0.1');
  await once(mlServer, 'listening');
  t.after(() => mlServer.close());
  const mlBase = `http://127.0.0.1:${(mlServer.address() as AddressInfo).port}`;

  const aliceToken = 'alice-evolve-dev-token-'.repeat(2);
  const viewerToken = 'viewer-evolve-dev-token'.repeat(2);
  const bobToken = 'bob-evolve-dev-token---'.repeat(2);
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
    async token => {
      if (token === aliceToken) return aliceP;
      if (token === viewerToken) return viewerP;
      if (token === bobToken) return bobP;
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

  const aliceClient = new OntologyClient({
    baseUrl,
    token: aliceToken,
    ontology: doc.id,
    organization: orgId,
  });
  const viewerClient = new OntologyClient({
    baseUrl,
    token: viewerToken,
    ontology: doc.id,
    organization: orgId,
  });
  const bobClient = new OntologyClient({
    baseUrl,
    token: bobToken,
    ontology: doc.id,
  });

  // Register v1 & v2 artifacts with evalSummary baselines
  const digestV1 = sha256('drift-fwa-v1');
  const digestV2 = sha256('drift-fwa-v2');
  await aliceClient.registerModelArtifact({
    artifactDigest: digestV1,
    modelName: 'drift-fwa',
    modelVersion: '1.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/drift-fwa/1.0.0.tar.gz',
    evalSummary: { brierError: 0.04, absError: 0.1 },
  });
  await aliceClient.registerModelArtifact({
    artifactDigest: digestV2,
    modelName: 'drift-fwa',
    modelVersion: '2.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/drift-fwa/2.0.0.tar.gz',
    evalSummary: { brierError: 0.03, absError: 0.08 },
  });

  const ep = await aliceClient.registerComputeEndpoint<ComputeEndpointRecord>({
    name: 'drift-scorer',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBase}/predict`,
    reloadUrl: `${mlBase}/reload`,
    healthUrl: `${mlBase}/health`,
    requireVerifiedReload: true,
    modelArtifactDigest: digestV1,
  });
  const gpuEp = await aliceClient.registerComputeEndpoint<ComputeEndpointRecord>({
    name: 'gpu-trainer',
    version: '1.0.0',
    kind: 'gpu_compute',
    executionMode: 'async_callback',
    endpointUrl: `${mlBase}/train-async`,
  });

  // 1. Run invocations under v1, record outcomes with idempotency checks!
  const v1Inv1 = await aliceClient.invokeComputeEndpoint<ComputeInvocationRecord>({
    endpointId: ep.id,
    input: { claimId: 'V1-1' },
  });
  const v1Inv2 = await aliceClient.invokeComputeEndpoint<ComputeInvocationRecord>({
    endpointId: ep.id,
    input: { claimId: 'V1-2' },
  });

  const outV1a = await aliceClient.recordComputeOutcome<PredictionOutcomeRecord>({
    invocationId: v1Inv1.invocationId,
    actualValue: { fraud: true },
    outcomeLabel: 'true_positive',
    errorMetrics: { brierError: 0.04, absError: 0.12 },
    observedAt: '2026-12-09T10:00:00Z',
    idempotencyKey: 'idem-v1-1',
  });
  assert.equal(outV1a.duplicate, false);
  assert.equal(outV1a.idempotencyKey, 'idem-v1-1');

  // Exact retry with same idempotencyKey (even omitting observedAt) -> duplicate: true, same ID!
  const outV1aRetry = await aliceClient.recordComputeOutcome<PredictionOutcomeRecord>({
    invocationId: v1Inv1.invocationId,
    actualValue: { fraud: true },
    outcomeLabel: 'true_positive',
    errorMetrics: { brierError: 0.04, absError: 0.12 },
    idempotencyKey: 'idem-v1-1',
  });
  assert.equal(outV1aRetry.duplicate, true);
  assert.equal(outV1aRetry.id, outV1a.id);

  // Same idempotencyKey with different payload -> 409 Conflict!
  await assert.rejects(
    () =>
      aliceClient.recordComputeOutcome({
        invocationId: v1Inv1.invocationId,
        actualValue: { fraud: false },
        outcomeLabel: 'false_positive',
        errorMetrics: { brierError: 0.99 },
        idempotencyKey: 'idem-v1-1',
      }),
    (err: unknown) => err instanceof OntologyHttpError && err.status === 409,
  );

  await aliceClient.recordComputeOutcome<PredictionOutcomeRecord>({
    invocationId: v1Inv2.invocationId,
    actualValue: { fraud: false },
    outcomeLabel: 'true_negative',
    errorMetrics: { brierError: 0.06, absError: 0.16 },
    observedAt: '2026-12-09T10:05:00Z',
    idempotencyKey: 'idem-v1-2',
  });

  // 2. Promote to v2, run 5 succeeded + 1 failed inference calls and 1 queued async GPU job
  const promoted = await aliceClient.bindEndpointModel<EndpointModelBindingTransitionResult>({
    endpointId: ep.id,
    artifactDigest: digestV2,
    transition: 'promote',
    apolloDeliveryId: 'apollo-drift-v2',
  });
  assert.equal(promoted.binding.artifactDigest, digestV2);

  const v2Invs: ComputeInvocationRecord[] = [];
  for (let i = 0; i < 5; i++) {
    v2Invs.push(
      await aliceClient.invokeComputeEndpoint<ComputeInvocationRecord>({
        endpointId: ep.id,
        input: { claimId: `V2-${i}` },
      }),
    );
  }
  failNextPredict = true;
  const v2FailedInv = await aliceClient.invokeComputeEndpoint<ComputeInvocationRecord>({
    endpointId: ep.id,
    input: { claimId: 'V2-FAIL' },
  });
  assert.equal(v2FailedInv.status, 'failed');

  const gpuQueued = await aliceClient.invokeComputeEndpoint<ComputeInvocationRecord>({
    endpointId: gpuEp.id,
    input: { dataset: 'claims-dec-2026' },
  });
  assert.equal(gpuQueued.status, 'queued');

  // Record 5 outcomes for v2 (with drifted higher brierError & absError)
  const v2Specs = [
    { label: 'true_positive', brier: 0.10, abs: 0.20, ts: '2026-12-09T11:01:00Z' },
    { label: 'false_positive', brier: 0.15, abs: 0.30, ts: '2026-12-09T11:02:00Z' },
    { label: 'false_positive', brier: 0.20, abs: 0.40, ts: '2026-12-09T11:03:00Z' },
    { label: 'true_negative', brier: 0.25, abs: 0.50, ts: '2026-12-09T11:04:00Z' },
    { label: 'false_negative', brier: 0.30, abs: 0.60, ts: '2026-12-09T11:05:00Z' },
  ] as const;
  for (let i = 0; i < v2Specs.length; i++) {
    const s = v2Specs[i]!;
    await aliceClient.recordComputeOutcome({
      invocationId: v2Invs[i]!.invocationId,
      actualValue: { idx: i },
      outcomeLabel: s.label,
      errorMetrics: { brierError: s.brier, absError: s.abs },
      observedAt: s.ts,
      idempotencyKey: `idem-v2-${i}`,
    });
  }

  // 3. Bounded list_compute_outcomes keyset pagination (7 total outcomes, limit=3 -> 3 + 3 + 1)
  const page1 = await aliceClient.listComputeOutcomes<PredictionOutcomeRecord>({
    endpointId: ep.id,
    limit: 3,
  });
  assert.equal(page1.items.length, 3);
  assert.ok(page1.cursor);
  const page2 = await aliceClient.listComputeOutcomes<PredictionOutcomeRecord>({
    endpointId: ep.id,
    limit: 3,
    cursor: page1.cursor,
  });
  assert.equal(page2.items.length, 3);
  assert.ok(page2.cursor);
  const page3 = await aliceClient.listComputeOutcomes<PredictionOutcomeRecord>({
    endpointId: ep.id,
    limit: 3,
    cursor: page2.cursor,
  });
  assert.equal(page3.items.length, 1);
  assert.equal(page3.cursor, undefined);
  const allPaginatedIds = [...page1.items, ...page2.items, ...page3.items].map(r => r.id);
  assert.equal(new Set(allPaginatedIds).size, 7);

  // beforeObservedAt filter works cleanly
  const beforeCutoff = await aliceClient.listComputeOutcomes<PredictionOutcomeRecord>({
    endpointId: ep.id,
    beforeObservedAt: '2026-12-09T11:00:00Z',
  });
  assert.equal(beforeCutoff.items.length, 2);

  // 4. list_compute_invocations filtering & pagination
  const queuedJobs = await aliceClient.listComputeInvocations<ComputeInvocationRecord>({
    endpointName: 'gpu-trainer',
    status: 'queued',
  });
  assert.equal(queuedJobs.items.length, 1);
  assert.equal(queuedJobs.items[0]!.invocationId, gpuQueued.invocationId);

  const v2InvPage1 = await aliceClient.listComputeInvocations<ComputeInvocationRecord>({
    endpointName: 'drift-scorer',
    modelArtifactDigest: digestV2,
    limit: 4,
  });
  assert.equal(v2InvPage1.items.length, 4);
  assert.ok(v2InvPage1.cursor);
  const v2InvPage2 = await aliceClient.listComputeInvocations<ComputeInvocationRecord>({
    endpointName: 'drift-scorer',
    modelArtifactDigest: digestV2,
    limit: 4,
    cursor: v2InvPage1.cursor,
  });
  assert.equal(v2InvPage2.items.length, 2);
  assert.equal(v2InvPage2.cursor, undefined);

  // 5. summarize_compute_outcomes: vs target ModelArtifact.evalSummary AND vs baselineModelArtifactDigest!
  const summaryVsEval = await aliceClient.summarizeComputeOutcomes<ComputeOutcomeDriftSummary>({
    endpointName: 'drift-scorer',
    modelArtifactDigest: digestV2,
  });
  assert.equal(summaryVsEval.invocations.total, 6);
  assert.equal(summaryVsEval.invocations.succeeded, 5);
  assert.equal(summaryVsEval.invocations.failed, 1);
  assert.equal(summaryVsEval.invocations.unknown, 0);
  assert.ok(Math.abs(summaryVsEval.invocations.errorRate - 1 / 6) < 1e-9);
  assert.equal(summaryVsEval.invocations.durationMs.count, 6);
  assert.equal(summaryVsEval.outcomes.outcomeCount, 5);
  assert.equal(summaryVsEval.outcomes.labelCoverage, 1);
  assert.deepEqual(summaryVsEval.outcomes.outcomeLabelHistogram, {
    false_negative: 1,
    false_positive: 2,
    true_negative: 1,
    true_positive: 1,
  });
  assert.equal(summaryVsEval.errorMetrics.brierError?.count, 5);
  assert.ok(Math.abs((summaryVsEval.errorMetrics.brierError?.mean ?? 0) - 0.20) < 1e-9);
  assert.ok(Math.abs((summaryVsEval.errorMetrics.brierError?.min ?? 0) - 0.10) < 1e-9);
  assert.ok(Math.abs((summaryVsEval.errorMetrics.brierError?.max ?? 0) - 0.30) < 1e-9);
  assert.ok(Math.abs((summaryVsEval.errorMetrics.brierError?.p50 ?? 0) - 0.20) < 1e-9);
  assert.ok(Math.abs((summaryVsEval.errorMetrics.brierError?.p95 ?? 0) - 0.29) < 1e-9);
  assert.equal(summaryVsEval.baselineComparison.source, 'target_artifact_eval_summary');
  assert.equal(summaryVsEval.baselineComparison.deltas.brierError?.baselineSource, 'artifact_eval_summary');
  assert.ok(Math.abs((summaryVsEval.baselineComparison.deltas.brierError?.delta ?? 0) - 0.17) < 1e-9);

  // Compare v2 against v1 live baseline outcomes (v1 mean brierError = (0.04 + 0.06)/2 = 0.05)
  const summaryVsBaseline = await aliceClient.summarizeComputeOutcomes<ComputeOutcomeDriftSummary>({
    endpointId: ep.id,
    modelArtifactDigest: digestV2,
    baselineModelArtifactDigest: digestV1,
    sinceObservedAt: '2026-12-09T11:00:00Z',
    untilObservedAt: '2026-12-09T12:00:00Z',
  });
  assert.equal(summaryVsBaseline.baselineComparison.source, 'baseline_artifact');
  assert.equal(summaryVsBaseline.baselineComparison.baselineArtifactDigest, digestV1);
  assert.equal(summaryVsBaseline.baselineComparison.baselineOutcomeCount, 2);
  assert.equal(summaryVsBaseline.baselineComparison.deltas.brierError?.baselineSource, 'baseline_outcomes');
  assert.ok(Math.abs((summaryVsBaseline.baselineComparison.deltas.brierError?.baselineValue ?? 0) - 0.05) < 1e-9);
  assert.ok(Math.abs((summaryVsBaseline.baselineComparison.deltas.brierError?.delta ?? 0) - 0.15) < 1e-9);

  // 6. RLS Isolation & Intra-Org Classification Filtering!
  // Bob (not in org) CANNOT see Alice's org endpoints/outcomes/summary/invocations
  await assert.rejects(
    () => bobClient.summarizeComputeOutcomes({ endpointId: ep.id }),
    (err: unknown) => err instanceof OntologyHttpError && err.status === 404,
  );
  const bobOutcomes = await bobClient.listComputeOutcomes({ endpointId: ep.id });
  assert.equal(bobOutcomes.items.length, 0);
  const bobInvs = await bobClient.listComputeInvocations({ endpointId: ep.id });
  assert.equal(bobInvs.items.length, 0);

  // Register a CONFIDENTIAL/secret endpoint & record an invocation + outcome; org viewer without 'secret' marking MUST NOT see it!
  const secretEp = await aliceClient.registerComputeEndpoint<ComputeEndpointRecord>({
    name: 'secret-scorer',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBase}/predict`,
    classification: { sensitivity: 'CONFIDENTIAL', compartments: ['secret'] },
  });
  const secretInv = await aliceClient.invokeComputeEndpoint<ComputeInvocationRecord>({
    endpointId: secretEp.id,
    input: { claimId: 'SEC-1' },
  });
  await aliceClient.recordComputeOutcome({
    invocationId: secretInv.invocationId,
    outcomeLabel: 'secret_hit',
    errorMetrics: { brierError: 0.01 },
  });
  const aliceSecretSummary = await aliceClient.summarizeComputeOutcomes<ComputeOutcomeDriftSummary>({
    endpointId: secretEp.id,
  });
  assert.equal(aliceSecretSummary.outcomes.outcomeCount, 1);
  await assert.rejects(
    () => viewerClient.summarizeComputeOutcomes({ endpointId: secretEp.id }),
    (err: unknown) => err instanceof OntologyHttpError && err.status === 403,
  );
  const viewerSecretOutcomes = await viewerClient.listComputeOutcomes({ endpointId: secretEp.id });
  assert.equal(viewerSecretOutcomes.items.length, 0);
  const viewerSecretInvs = await viewerClient.listComputeInvocations({ endpointId: secretEp.id });
  assert.equal(viewerSecretInvs.items.length, 0);

  // 7. Live MCP verification: new tools exposed and _organization pinned works cleanly!
  const listed = await callMcp(baseUrl, aliceToken, 'tools/list');
  assert.equal(listed.status, 200);
  const toolNames = new Set((listed.data.result?.tools ?? []).map(tool => tool.name));
  for (const expectedTool of [
    'ontology_probe_compute_endpoint',
    'ontology_summarize_compute_outcomes',
    'ontology_list_compute_invocations',
  ]) {
    assert.ok(toolNames.has(expectedTool), `Expected MCP tool ${expectedTool} to be registered`);
  }

  const mcpProbe = await callMcp(baseUrl, aliceToken, 'tools/call', {
    name: 'ontology_probe_compute_endpoint',
    arguments: { endpointName: 'drift-scorer', _ontology: doc.id, _organization: orgId },
  });
  assert.equal(mcpProbe.status, 200);
  assert.notEqual(mcpProbe.data.result?.isError, true);
  const probePayload = JSON.parse(mcpProbe.data.result!.content![0]!.text) as ComputeEndpointProbeResult;
  assert.equal(probePayload.healthy, true);
  assert.equal(probePayload.digestParity, 'matched');
  assert.equal(probePayload.reportedArtifactDigest, digestV2);

  const mcpSummary = await callMcp(baseUrl, aliceToken, 'tools/call', {
    name: 'ontology_summarize_compute_outcomes',
    arguments: {
      endpointName: 'drift-scorer',
      modelArtifactDigest: digestV2,
      baselineModelArtifactDigest: digestV1,
      _ontology: doc.id,
      _organization: orgId,
    },
  });
  assert.equal(mcpSummary.status, 200);
  assert.notEqual(mcpSummary.data.result?.isError, true);
  const summaryPayload = JSON.parse(mcpSummary.data.result!.content![0]!.text) as ComputeOutcomeDriftSummary;
  assert.equal(summaryPayload.outcomes.outcomeCount, 5);
  assert.equal(summaryPayload.baselineComparison.source, 'baseline_artifact');

  const mcpInvs = await callMcp(baseUrl, aliceToken, 'tools/call', {
    name: 'ontology_list_compute_invocations',
    arguments: {
      endpointName: 'gpu-trainer',
      status: 'queued',
      _ontology: doc.id,
      _organization: orgId,
    },
  });
  assert.equal(mcpInvs.status, 200);
  assert.notEqual(mcpInvs.data.result?.isError, true);
  const invsPayload = JSON.parse(mcpInvs.data.result!.content![0]!.text) as { items: ComputeInvocationRecord[] };
  assert.equal(invsPayload.items.length, 1);
  assert.equal(invsPayload.items[0]!.invocationId, gpuQueued.invocationId);
});

test('Item #109.4 — Round-2 adversarial remediation regressions (F1 global policy, F2 verified reload/invoke fail-closed, F4 Phase-4 TOCTOU, F6 mid-reload supersede + compensation, F8 maxResponseBytes, F9 verifyReload receipt, F10 viewer probe redaction, F12 edge cases)', async t => {
  const f = await fixture();
  t.after(f.close);

  const doc = mlEvolveOntology('1');
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([['ScoreClaimMl', async () => ({ score: 0.5 })]]),
    new Map(),
  );
  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, doc.id);
  const model = await metadata.publish(doc, capabilities, f.publisher);

  const creatorP: Principal = { owner: 'r2-creator', scopes: ['ontology:read', 'ontology:write'] };
  const reviewerP: Principal = { owner: 'r2-reviewer', scopes: ['ontology:read', 'ontology:write'] };
  const lowEditorP: Principal = { owner: 'r2-low-editor', scopes: ['ontology:read', 'ontology:write'] };
  const viewerP: Principal = { owner: 'r2-viewer', scopes: ['ontology:read'] };
  const orgId = 'org-r2-remediation';

  await f.db.query(
    `INSERT INTO ${f.db.schema}.organizations(id, display_name, status, created_by)
     VALUES ($1, 'Round2 Remediation Org', 'active', $2) ON CONFLICT DO NOTHING`,
    [orgId, creatorP.owner],
  );
  for (const [subject, role] of [
    [creatorP.owner, 'admin'],
    [reviewerP.owner, 'admin'],
    [lowEditorP.owner, 'editor'],
    [viewerP.owner, 'viewer'],
  ] as const) {
    await f.db.query(
      `INSERT INTO ${f.db.schema}.organization_members(organization_id, member_owner, role, added_by)
       VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`,
      [orgId, subject, role, creatorP.owner],
    );
  }
  await f.db.query(
    `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
     VALUES ($1, 'marking', 'secret') ON CONFLICT DO NOTHING`,
    [creatorP.owner],
  );
  for (const p of [creatorP, reviewerP]) {
    await setGrants(f.db, p.owner, [
      ...businessGrants(model),
      { resource: doc.id, permission: 'view_definition' },
      { resource: doc.id, permission: 'edit_definition' },
      { resource: doc.id, permission: 'manage_definition' },
    ]);
  }
  await setGrants(f.db, lowEditorP.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'view_definition' },
    { resource: doc.id, permission: 'edit_definition' },
  ]);
  await setGrants(f.db, viewerP.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'view_definition' },
  ]);

  const creator = (await Access.load(f.db, creatorP, undefined, [doc.id])).forOrganization(orgId);
  const reviewer = (await Access.load(f.db, reviewerP, undefined, [doc.id])).forOrganization(orgId);
  const lowEditor = (await Access.load(f.db, lowEditorP, undefined, [doc.id])).forOrganization(orgId);
  const viewer = (await Access.load(f.db, viewerP, undefined, [doc.id])).forOrganization(orgId);

  let serverLoadedDigest: string | null = null;
  let reloadBehavior: 'ok' | 'empty_200' | 'unhealthy_200' | 'oversized' | 'hold_once' = 'ok';
  let holdRelease = (): void => {};
  let onHoldEntered: (() => void) | null = null;
  let predictBehavior: 'ok' | 'omit_header' | 'whitespace_header' | 'oversized' | 'async_immediate_no_header' = 'ok';
  const receivedReloads: Record<string, unknown>[] = [];

  const mlServer = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      void (async () => {
        if (req.method === 'POST' && req.url === '/reload') {
          const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown>;
          receivedReloads.push(body);
          if (reloadBehavior === 'empty_200') {
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ status: 'ok' }));
            return;
          }
          if (reloadBehavior === 'unhealthy_200') {
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify({
              healthy: false,
              error: 'weights failed silently',
              activeArtifactDigest: String(body.artifactDigest),
            }));
            return;
          }
          if (reloadBehavior === 'oversized') {
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ activeArtifactDigest: String(body.artifactDigest), pad: 'x'.repeat(4096) }));
            return;
          }
          if (reloadBehavior === 'hold_once') {
            reloadBehavior = 'ok';
            serverLoadedDigest = String(body.artifactDigest);
            const notify = onHoldEntered;
            onHoldEntered = null;
            notify?.();
            await new Promise<void>(resolve => {
              holdRelease = resolve;
            });
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ status: 'ok', activeArtifactDigest: serverLoadedDigest }));
            return;
          }
          serverLoadedDigest = String(body.artifactDigest);
          res.writeHead(200, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ status: 'ok', activeArtifactDigest: serverLoadedDigest }));
          return;
        }
        if (req.method === 'GET' && req.url === '/health') {
          res.writeHead(200, {
            'content-type': 'application/json',
            ...(serverLoadedDigest ? { 'x-mdn-active-model-digest': serverLoadedDigest } : {}),
          });
          res.end(JSON.stringify({
            status: 'healthy',
            activeArtifactDigest: serverLoadedDigest,
            gpuNode: 'gpu-prod-07.internal',
            authSeen: Boolean(req.headers.authorization),
          }));
          return;
        }
        if (req.method === 'POST' && req.url === '/predict') {
          if (predictBehavior === 'oversized') {
            res.writeHead(200, {
              'content-type': 'application/json',
              ...(serverLoadedDigest ? { 'x-mdn-served-model-digest': serverLoadedDigest } : {}),
            });
            res.end(JSON.stringify({ score: 0.5, pad: 'y'.repeat(4096) }));
            return;
          }
          if (predictBehavior === 'async_immediate_no_header') {
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ status: 'succeeded', score: 0.9 }));
            return;
          }
          const headers: Record<string, string> = { 'content-type': 'application/json' };
          if (predictBehavior === 'whitespace_header') {
            headers['x-mdn-served-model-digest'] = '   ';
          } else if (predictBehavior === 'ok' && serverLoadedDigest) {
            headers['x-mdn-served-model-digest'] = serverLoadedDigest;
          }
          res.writeHead(200, headers);
          res.end(JSON.stringify({ score: 0.77 }));
          return;
        }
        res.writeHead(404);
        res.end();
      })();
    });
  });
  mlServer.listen(0, '127.0.0.1');
  await once(mlServer, 'listening');
  t.after(() => new Promise<void>(resolve => mlServer.close(() => resolve())));
  const mlBase = `http://127.0.0.1:${(mlServer.address() as AddressInfo).port}`;

  const registry = new ComputeRegistry(f.db, {
    allowLocalHttp: true,
    secrets: { get: async () => 'r2-vault-token' },
  });
  const bundles = new CandidateBundles(f.db);

  const d1 = sha256('r2-model-v1');
  const d2 = sha256('r2-model-v2');
  const dSecret = sha256('r2-secret-model-v1');

  await registry.registerModelArtifact(creator, model, {
    artifactDigest: d1,
    modelName: 'r2-scorer',
    modelVersion: '1.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/r2/v1.tar.gz',
    evalSummary: { mae: 0.05 },
  });
  await registry.registerModelArtifact(creator, model, {
    artifactDigest: d2,
    modelName: 'r2-scorer',
    modelVersion: '2.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/r2/v2.tar.gz',
    evalSummary: { mae: 0.03 },
  });
  const secretCreator = (await Access.load(f.db, creatorP, undefined, [doc.id])).forOrganization(orgId);
  await registry.registerModelArtifact(secretCreator, model, {
    artifactDigest: dSecret,
    modelName: 'r2-secret',
    modelVersion: '1.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/r2/secret.tar.gz',
    classification: { sensitivity: 'CONFIDENTIAL', compartments: ['secret'] },
  });

  // --- F12c: verifyModelArtifactRefsIntegrity blocks secret digest-existence oracle via bundles.create ---
  await assert.rejects(
    () =>
      bundles.create(lowEditor, model, {
        name: 'probe-secret-digest',
        ontologyRelease: model.release,
        artifactRefs: [{ kind: 'model_artifact', modelArtifactDigest: dSecret }],
      }),
    (err: unknown) => err instanceof NotFound,
  );
  // High-clearance creator WITH 'secret' marking CAN create a bundle referencing dSecret
  const secretBundle = await bundles.create(secretCreator, model, {
    name: 'authorized-secret-bundle',
    ontologyRelease: model.release,
    artifactRefs: [{ kind: 'model_artifact', modelArtifactDigest: dSecret, modelName: 'r2-secret', modelVersion: '1.0.0' }],
  });
  assert.ok(secretBundle.bundleDigest);

  // --- F12b: extractModelArtifactProvenance deduplicates identical artifactRefs + externalArtifacts ---
  const dedupEntries = extractModelArtifactProvenance({
    owner: creator.principal.owner,
    ontology: doc.id,
    ontologyRelease: model.release,
    projectionFingerprint: 'fp',
    pipelines: {},
    componentDigests: {},
    agentConfigDigest: null,
    solutionConfigDigest: null,
    artifactRefs: [
      { kind: 'model_artifact', modelArtifactDigest: d1, modelName: 'r2-scorer', modelVersion: '1.0.0' },
    ],
    externalArtifacts: {
      'r2-scorer': {
        kind: 'model_artifact',
        rid: foundryModelArtifactRid(d1),
        digest: d1,
        modelArtifactDigest: d1,
        modelName: 'r2-scorer',
        modelVersion: '1.0.0',
        version: '1.0.0',
      },
    },
  });
  assert.equal(dedupEntries.length, 1, 'Duplicate model_artifact in artifactRefs + externalArtifacts must collapse to 1');

  // --- F1 (P0 #1): Global bundle_evaluation_policy MUST NOT be bypassed by omitting bundleDigest ---
  await bundles.setPolicy(creator, model, {
    requiredPolicies: [
      { policy: 'global_four_eyes', evaluatorKind: 'human_signoff', requireDistinctFromCreator: true },
    ],
    requireDistinctFromCreator: true,
  });
  const epGlobal = await registry.register(creator, model, {
    name: 'r2-global-ep',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBase}/predict`,
  });
  await assert.rejects(
    () => registry.bindEndpointModel(creator, model, { endpointId: epGlobal.id, artifactDigest: d1 }),
    (err: unknown) => err instanceof Conflict && /requires an approved CandidateBundle bundleDigest/i.test(err.message),
  );
  await assert.rejects(
    () =>
      registry.register(creator, model, {
        name: 'r2-global-ep-inline',
        version: '1.0.0',
        kind: 'ml_model',
        endpointUrl: `${mlBase}/predict`,
        modelArtifactDigest: d1,
      }),
    (err: unknown) => err instanceof Conflict && /requires an approved CandidateBundle bundleDigest/i.test(err.message),
  );

  // Scoped policy excluding model_artifact / model_change STILL allows omitting bundleDigest
  await bundles.setPolicy(creator, model, {
    requiredPolicies: [
      {
        policy: 'wasm_only_gate',
        evaluatorKind: 'human_signoff',
        enforcedArtifactKinds: ['wasm_component'],
      },
    ],
  });
  const boundUnderWasmPolicy = await registry.bindEndpointModel(creator, model, {
    endpointId: epGlobal.id,
    artifactDigest: d1,
  });
  assert.equal(boundUnderWasmPolicy.binding.artifactDigest, d1);

  // Restore global policy to test F6 mid-reload bundle supersede + compensating reload below,
  // but first clear policy temporarily for F2/F4/F8/F9/F10 checks
  await bundles.setPolicy(creator, model, { requiredPolicies: [] });

  // --- F2a (P0 #2): requireVerifiedReload=true WITHOUT healthUrl MUST fail closed on empty/unhealthy 200 ---
  const epNoHealth = await registry.register(creator, model, {
    name: 'r2-no-health-ep',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBase}/predict`,
    reloadUrl: `${mlBase}/reload`,
    requireVerifiedReload: true,
  });
  reloadBehavior = 'empty_200';
  await assert.rejects(
    () => registry.bindEndpointModel(creator, model, { endpointId: epNoHealth.id, artifactDigest: d1 }),
    (err: unknown) => err instanceof Conflict && /did not report verified active model digest/i.test(err.message),
  );
  assert.equal(await registry.getActiveEndpointModelBinding(creator, model, { endpointId: epNoHealth.id }), null);

  reloadBehavior = 'unhealthy_200';
  await assert.rejects(
    () => registry.bindEndpointModel(creator, model, { endpointId: epNoHealth.id, artifactDigest: d1 }),
    (err: unknown) => err instanceof Conflict && /unhealthy or error status/i.test(err.message),
  );
  assert.equal(await registry.getActiveEndpointModelBinding(creator, model, { endpointId: epNoHealth.id }), null);

  // Valid digest attestation on /reload succeeds cleanly without healthUrl
  reloadBehavior = 'ok';
  const verifiedNoHealth = await registry.bindEndpointModel(creator, model, {
    endpointId: epNoHealth.id,
    artifactDigest: d1,
    reloadIdempotencyKey: 'idem-first-verify',
  });
  assert.equal(verifiedNoHealth.binding.reloadReceipt?.verifiedDigest, d1);
  assert.equal(verifiedNoHealth.binding.reloadReceipt?.reloadReportedDigest, d1);
  assert.equal(verifiedNoHealth.binding.reloadReceipt?.healthChecked, false);

  // --- F9 (P2 #9): verifyReload=true on unchanged binding MUST persist fresh reloadReceipt ---
  const refreshedBinding = await registry.bindEndpointModel(creator, model, {
    endpointId: epNoHealth.id,
    artifactDigest: d1,
    verifyReload: true,
    reloadIdempotencyKey: 'idem-second-verify',
  });
  assert.equal(refreshedBinding.unchanged, true);
  assert.equal(refreshedBinding.binding.id, verifiedNoHealth.binding.id);
  assert.equal(refreshedBinding.binding.reloadReceipt?.reloadIdempotencyKey, 'idem-second-verify');
  const persistedActive = await registry.getActiveEndpointModelBinding(creator, model, { endpointId: epNoHealth.id });
  assert.equal(persistedActive?.reloadReceipt?.reloadIdempotencyKey, 'idem-second-verify');

  // --- F2b (P0 #2): invoke() with requireVerifiedReload=true MUST fail closed on omitted/whitespace header ---
  predictBehavior = 'omit_header';
  await assert.rejects(
    () => registry.invoke(creator, model, { endpointId: epNoHealth.id, input: { claimId: 'F2-OMIT' } }),
    (err: unknown) => err instanceof Conflict && /omitted x-mdn-served-model-digest/i.test(err.message),
  );
  predictBehavior = 'whitespace_header';
  await assert.rejects(
    () => registry.invoke(creator, model, { endpointId: epNoHealth.id, input: { claimId: 'F2-SPACE' } }),
    (err: unknown) => err instanceof Conflict && /omitted x-mdn-served-model-digest/i.test(err.message),
  );
  const f2FailedInvs = await registry.listComputeInvocations(creator, model, {
    endpointId: epNoHealth.id,
    status: 'failed',
  });
  assert.equal(f2FailedInvs.length, 2);
  for (const failedInv of f2FailedInvs) {
    const trace = await f.db.withOwner(creator.actorOwner, () =>
      f.db.query<{ event: Record<string, unknown> }>(
        `SELECT event FROM ${f.db.schema}.execution_trace WHERE request_id=$1`,
        [`compute:${failedInv.id}`],
      ),
    );
    assert.equal(trace.rows.length, 1);
    assert.equal(trace.rows[0]!.event.servedDigestMismatch, true);
  }

  // Also test async_callback endpoint returning immediate status='succeeded' without x-mdn-served-model-digest
  const epAsyncVerified = await registry.register(creator, model, {
    name: 'r2-async-verified-ep',
    version: '1.0.0',
    kind: 'ml_model',
    executionMode: 'async_callback',
    endpointUrl: `${mlBase}/predict`,
    reloadUrl: `${mlBase}/reload`,
    requireVerifiedReload: true,
    modelArtifactDigest: d1,
  });
  predictBehavior = 'async_immediate_no_header';
  await assert.rejects(
    () => registry.invoke(creator, model, { endpointId: epAsyncVerified.id, input: { claimId: 'F2-ASYNC' } }),
    (err: unknown) => err instanceof Conflict && /omitted x-mdn-served-model-digest/i.test(err.message),
  );
  predictBehavior = 'ok';

  // --- F8 (P2 #8): maxResponseBytes error MUST NOT be clobbered into 'response stream aborted' ---
  const epSmall = await registry.register(creator, model, {
    name: 'r2-small-cap',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBase}/predict`,
    reloadUrl: `${mlBase}/reload`,
    maxResponseBytes: 1024,
  });
  reloadBehavior = 'oversized';
  await assert.rejects(
    () => registry.bindEndpointModel(creator, model, { endpointId: epSmall.id, artifactDigest: d1 }),
    (err: unknown) => err instanceof Conflict && /exceeded maxResponseBytes/i.test(err.message),
  );
  reloadBehavior = 'ok';
  await registry.bindEndpointModel(creator, model, { endpointId: epSmall.id, artifactDigest: d1 });
  predictBehavior = 'oversized';
  const oversizedInv = await registry.invoke(creator, model, {
    endpointId: epSmall.id,
    input: { claimId: 'F8-BIG' },
  });
  assert.equal(oversizedInv.status, 'failed', 'Oversized response must be definitive failure, NOT unknown');
  assert.match(oversizedInv.error ?? '', /exceeded maxResponseBytes/i);
  predictBehavior = 'ok';

  // --- F10 (P2 #10): probe_compute_endpoint redacts raw responseBody for read-only viewers ---
  const epHealthProbe = await registry.register(creator, model, {
    name: 'r2-probe-ep',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBase}/predict`,
    reloadUrl: `${mlBase}/reload`,
    healthUrl: `${mlBase}/health`,
    secretRef: 'vault://ml/r2',
    requireVerifiedReload: true,
    modelArtifactDigest: d1,
  });
  const editorProbe = await registry.probeEndpoint(creator, model, { endpointId: epHealthProbe.id });
  assert.equal(editorProbe.healthy, true);
  assert.equal(editorProbe.digestParity, 'matched');
  assert.equal(editorProbe.responseBody?.gpuNode, 'gpu-prod-07.internal');
  assert.equal(editorProbe.responseBody?.authSeen, true);

  const viewerProbe = await registry.probeEndpoint(viewer, model, { endpointId: epHealthProbe.id });
  assert.equal(viewerProbe.healthy, true);
  assert.equal(viewerProbe.digestParity, 'matched');
  assert.equal(viewerProbe.reportedArtifactDigest, d1);
  assert.equal(viewerProbe.responseBody, null, 'Read-only viewer must NOT receive raw internal service responseBody');

  // --- F4 (P1 #4): Phase 4 commit MUST catch require_verified_reload & reload_url upgrade after Phase 1 ---
  const epToctou = await registry.register(creator, model, {
    name: 'r2-toctou-ep',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBase}/predict`,
    requireVerifiedReload: false,
  });
  let txCount = 0;
  let injectedUpgrade = false;
  const hookedDb = new Proxy(f.db, {
    get(target, prop, receiver) {
      if (prop === 'transaction') {
        return async <T>(fn: Parameters<Database['transaction']>[0]): Promise<T> => {
          txCount += 1;
          const res = await target.transaction(fn);
          if (txCount === 1 && !injectedUpgrade) {
            injectedUpgrade = true;
            await registry.register(creator, model, {
              name: 'r2-toctou-ep',
              version: '1.0.0',
              kind: 'ml_model',
              endpointUrl: `${mlBase}/predict`,
              reloadUrl: `${mlBase}/reload`,
              healthUrl: `${mlBase}/health`,
              requireVerifiedReload: true,
            });
          }
          return res as T;
        };
      }
      const val = Reflect.get(target, prop, receiver);
      return typeof val === 'function' ? val.bind(target) : val;
    },
  });
  const hookedRegistry = new ComputeRegistry(hookedDb, { allowLocalHttp: true });
  await assert.rejects(
    () => hookedRegistry.bindEndpointModel(creator, model, { endpointId: epToctou.id, artifactDigest: d1 }),
    (err: unknown) => err instanceof Conflict && /reload\/health verification configuration changed/i.test(err.message),
  );
  assert.equal(await registry.getActiveEndpointModelBinding(creator, model, { endpointId: epToctou.id }), null);

  // Also test Phase 4 TOCTOU on rollbackEndpointModel when require_verified_reload is toggled mid-flight!
  const epRollbackToctou = await registry.register(creator, model, {
    name: 'r2-rollback-toctou-ep',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBase}/predict`,
    requireVerifiedReload: false,
  });
  await registry.bindEndpointModel(creator, model, { endpointId: epRollbackToctou.id, artifactDigest: d1 });
  await registry.bindEndpointModel(creator, model, { endpointId: epRollbackToctou.id, artifactDigest: d2, transition: 'promote' });
  let rbTxCount = 0;
  const hookedRollbackDb = new Proxy(f.db, {
    get(target, prop, receiver) {
      if (prop === 'transaction') {
        return async <T>(fn: Parameters<Database['transaction']>[0]): Promise<T> => {
          rbTxCount += 1;
          const res = await target.transaction(fn);
          if (rbTxCount === 1) {
            await target.query(
              `UPDATE ${f.db.schema}.compute_endpoints
               SET require_verified_reload = true, reload_url = $2
               WHERE id = $1`,
              [epRollbackToctou.id, `${mlBase}/reload`],
            );
          }
          return res as T;
        };
      }
      const val = Reflect.get(target, prop, receiver);
      return typeof val === 'function' ? val.bind(target) : val;
    },
  });
  const hookedRollbackRegistry = new ComputeRegistry(hookedRollbackDb, { allowLocalHttp: true });
  await assert.rejects(
    () => hookedRollbackRegistry.rollbackEndpointModel(creator, model, { endpointId: epRollbackToctou.id, targetArtifactDigest: d1 }),
    (err: unknown) => err instanceof Conflict && /reload\/health verification configuration changed/i.test(err.message),
  );
  const rbActive = await registry.getActiveEndpointModelBinding(creator, model, { endpointId: epRollbackToctou.id });
  assert.equal(rbActive?.artifactDigest, d2);

  // --- F6 (P1 #6): Mid-reload bundle supersede triggers automatic compensating reload back to v1 ---
  await bundles.setPolicy(creator, model, {
    requiredPolicies: [
      { policy: 'global_four_eyes', evaluatorKind: 'human_signoff', requireDistinctFromCreator: true },
    ],
    requireDistinctFromCreator: true,
  });
  const bundleV1 = await bundles.create(creator, model, {
    name: 'r2-bundle-v1',
    ontologyRelease: model.release,
    artifactRefs: [{ kind: 'model_artifact', modelArtifactDigest: d1, modelName: 'r2-scorer', modelVersion: '1.0.0' }],
  });
  await bundles.recordEvaluation(reviewer, model, {
    bundleDigest: bundleV1.bundleDigest,
    policy: 'global_four_eyes',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'signoff', passed: true }],
  });
  const bundleV2 = await bundles.create(creator, model, {
    name: 'r2-bundle-v2',
    ontologyRelease: model.release,
    baseBundleDigest: bundleV1.bundleDigest,
    artifactRefs: [{ kind: 'model_artifact', modelArtifactDigest: d2, modelName: 'r2-scorer', modelVersion: '2.0.0' }],
  });
  await bundles.recordEvaluation(reviewer, model, {
    bundleDigest: bundleV2.bundleDigest,
    policy: 'global_four_eyes',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'signoff', passed: true }],
  });
  const epComp = await registry.register(creator, model, {
    name: 'r2-comp-ep',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBase}/predict`,
    reloadUrl: `${mlBase}/reload`,
    healthUrl: `${mlBase}/health`,
    requireVerifiedReload: true,
    modelArtifactDigest: d1,
    bundleDigest: bundleV1.bundleDigest,
  });
  assert.equal(serverLoadedDigest, d1);

  let holdEnteredResolve!: () => void;
  const holdEntered = new Promise<void>(resolve => {
    holdEnteredResolve = resolve;
  });
  onHoldEntered = holdEnteredResolve;
  reloadBehavior = 'hold_once';
  const promoteV2Promise = registry.bindEndpointModel(creator, model, {
    endpointId: epComp.id,
    artifactDigest: d2,
    bundleDigest: bundleV2.bundleDigest,
    transition: 'promote',
  });
  await holdEntered;
  assert.equal(serverLoadedDigest, d2, 'Live inference server has been mutated to v2 mid-reload');

  // Supersede bundleV2 while reload is in flight!
  await bundles.supersede(creator, model, bundleV2.bundleDigest);
  holdRelease();

  await assert.rejects(
    () => promoteV2Promise,
    (err: unknown) =>
      err instanceof Conflict
      && /superseded/i.test(err.message)
      && /compensatingReload=succeeded/i.test(err.message)
      && (err as Error & { compensatingReload?: CompensatingReloadOutcome }).compensatingReload?.status === 'succeeded'
      && (err as Error & { compensatingReload?: CompensatingReloadOutcome }).compensatingReload?.targetArtifactDigest === d1,
  );
  assert.equal(serverLoadedDigest, d1, 'Compensating reload must restore live inference server back to v1');
  const activeComp = await registry.getActiveEndpointModelBinding(creator, model, { endpointId: epComp.id });
  assert.equal(activeComp?.artifactDigest, d1);
  // Confirm lease was released cleanly so subsequent transitions work
  const leaseCheck = (await f.db.query<{ active_reload_lease_id: string | null }>(
    `SELECT active_reload_lease_id FROM ${f.db.schema}.compute_endpoints WHERE id=$1`,
    [epComp.id],
  )).rows[0];
  assert.equal(leaseCheck?.active_reload_lease_id, null);

  // --- F12a (P2 #12): computeNumericStats incremental mean resists 1e308 overflow ---
  const invBig1 = await registry.invoke(creator, model, { endpointId: epComp.id, input: { claimId: 'BIG-1' } });
  const invBig2 = await registry.invoke(creator, model, { endpointId: epComp.id, input: { claimId: 'BIG-2' } });
  await registry.recordComputeOutcome(creator, model, {
    invocationId: invBig1.invocationId,
    errorMetrics: { huge: 1e308, wide: -1e308 },
  });
  await registry.recordComputeOutcome(creator, model, {
    invocationId: invBig2.invocationId,
    errorMetrics: { huge: 1e308, wide: 1e308 },
  });
  const bigSummary = await registry.summarizeComputeOutcomes(creator, model, { endpointId: epComp.id });
  assert.equal(bigSummary.errorMetrics.huge?.mean, 1e308);
  assert.equal(Number.isFinite(bigSummary.errorMetrics.huge?.mean ?? Number.NaN), true);
  assert.equal(bigSummary.errorMetrics.wide?.mean, 0);
});

test('Item #109.5 — Real NOSUPERUSER NOBYPASSRLS Owner Isolation (F11), SQL-pushed cursor privacy (F3), historical/baseline drift summary (F5), and cross-classification endpoint+artifact isolation (F7)', async t => {
  const f = await fixture();
  const rlsRole = 'rls_ml109_' + randomUUID().replaceAll('-', '').slice(0, 12);
  let isolatedDb: Database | undefined;
  t.after(async () => {
    await isolatedDb?.close();
    await f.db.query(`DROP OWNED BY "${rlsRole}"`).catch(() => {});
    await f.db.query(`DROP ROLE IF EXISTS "${rlsRole}"`).catch(() => {});
    await f.close();
  });

  const doc = mlEvolveOntology('1');
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([['ScoreClaimMl', async () => ({ score: 0.5 })]]),
    new Map(),
  );
  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, doc.id);
  const model = await metadata.publish(doc, capabilities, f.publisher);

  const orgId = 'org-rls-109';
  const aliceP: Principal = { owner: 'rls-alice', scopes: ['ontology:read', 'ontology:write'] };
  const lowEditorP: Principal = { owner: 'rls-low-editor', scopes: ['ontology:read', 'ontology:write'] };
  const viewerP: Principal = { owner: 'rls-viewer', scopes: ['ontology:read'] };
  const outsiderP: Principal = { owner: 'rls-outsider', scopes: ['ontology:read', 'ontology:write'] };

  await f.db.query(
    `INSERT INTO ${f.db.schema}.organizations(id, display_name, status, created_by)
     VALUES ($1, 'RLS 109 Org', 'active', $2) ON CONFLICT DO NOTHING`,
    [orgId, aliceP.owner],
  );
  for (const [subject, role] of [
    [aliceP.owner, 'admin'],
    [lowEditorP.owner, 'editor'],
    [viewerP.owner, 'viewer'],
  ] as const) {
    await f.db.query(
      `INSERT INTO ${f.db.schema}.organization_members(organization_id, member_owner, role, added_by)
       VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`,
      [orgId, subject, role, aliceP.owner],
    );
  }
  await f.db.query(
    `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
     VALUES ($1, 'marking', 'secret') ON CONFLICT DO NOTHING`,
    [aliceP.owner],
  );
  for (const p of [aliceP, lowEditorP, outsiderP]) {
    await setGrants(f.db, p.owner, [
      ...businessGrants(model),
      { resource: doc.id, permission: 'view_definition' },
      { resource: doc.id, permission: 'edit_definition' },
      { resource: doc.id, permission: 'manage_definition' },
    ]);
  }
  await setGrants(f.db, viewerP.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'view_definition' },
  ]);

  // Install real PostgreSQL Owner RLS with a non-owner NOSUPERUSER NOBYPASSRLS role (F11)
  await installOwnerIsolation(f.db);
  await f.db.query(`
    CREATE ROLE "${rlsRole}" LOGIN PASSWORD 'rls-ml-pw' NOSUPERUSER NOBYPASSRLS;
    GRANT USAGE ON SCHEMA ${f.db.schema} TO "${rlsRole}";
    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${f.db.schema} TO "${rlsRole}";
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${f.db.schema} TO "${rlsRole}";
  `);
  const rlsUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  rlsUrl.username = rlsRole;
  rlsUrl.password = 'rls-ml-pw';
  isolatedDb = new Database(rlsUrl.toString(), f.schema, f.db.runtimeId, undefined, true);
  assert.equal(isolatedDb.ownerIsolation, true);
  await assertOwnerIsolation(isolatedDb);

  const loadIso = (p: Principal) =>
    isolatedDb!.withOwner(p.owner, () => Access.load(isolatedDb!, p, undefined, [doc.id]));
  const alice = (await loadIso(aliceP)).forOrganization(orgId);
  const lowEditor = (await loadIso(lowEditorP)).forOrganization(orgId);
  const viewer = (await loadIso(viewerP)).forOrganization(orgId);
  const outsider = await loadIso(outsiderP);

  let loadedDigest: string | null = null;
  const mlServer = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      if (req.method === 'POST' && req.url === '/reload') {
        const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown>;
        loadedDigest = String(body.artifactDigest);
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ status: 'ok', activeArtifactDigest: loadedDigest }));
        return;
      }
      if (req.method === 'GET' && req.url === '/health') {
        res.writeHead(200, {
          'content-type': 'application/json',
          ...(loadedDigest ? { 'x-mdn-active-model-digest': loadedDigest } : {}),
        });
        res.end(JSON.stringify({ status: 'healthy', activeArtifactDigest: loadedDigest, internalHost: 'node-rls-1' }));
        return;
      }
      if (req.method === 'POST' && req.url === '/predict') {
        res.writeHead(200, {
          'content-type': 'application/json',
          ...(loadedDigest ? { 'x-mdn-served-model-digest': loadedDigest } : {}),
        });
        res.end(JSON.stringify({ score: 0.42 }));
        return;
      }
      res.writeHead(404);
      res.end();
    });
  });
  mlServer.listen(0, '127.0.0.1');
  await once(mlServer, 'listening');
  t.after(() => new Promise<void>(resolve => mlServer.close(() => resolve())));
  const mlBase = `http://127.0.0.1:${(mlServer.address() as AddressInfo).port}`;

  const isoRegistry = new ComputeRegistry(isolatedDb, { allowLocalHttp: true });

  // --- F7 (P1 #7): INTERNAL endpoint bound to CONFIDENTIAL ModelArtifact MUST NOT leak model/invocations/outcomes ---
  const dSecretModel = sha256('rls-secret-artifact-v1');
  const dPublicModel = sha256('rls-public-artifact-v1');
  const aliceSecret = (await loadIso(aliceP)).forOrganization(orgId);
  await isoRegistry.registerModelArtifact(aliceSecret, model, {
    artifactDigest: dSecretModel,
    modelName: 'rls-secret-m',
    modelVersion: '1.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/rls/secret-v1.tar.gz',
    classification: { sensitivity: 'CONFIDENTIAL', compartments: ['secret'] },
  });
  await isoRegistry.registerModelArtifact(alice, model, {
    artifactDigest: dPublicModel,
    modelName: 'rls-public-m',
    modelVersion: '1.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/rls/public-v1.tar.gz',
  });
  const internalEpWithSecretModel = await isoRegistry.register(aliceSecret, model, {
    name: 'internal-ep-secret-model',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBase}/predict`,
    reloadUrl: `${mlBase}/reload`,
    healthUrl: `${mlBase}/health`,
    requireVerifiedReload: true,
    classification: { sensitivity: 'INTERNAL', compartments: [] },
    modelArtifactDigest: dSecretModel,
  });
  const aliceInvoke = (await loadIso(aliceP)).forOrganization(orgId);
  const secretModelInv = await isoRegistry.invoke(aliceInvoke, model, {
    endpointId: internalEpWithSecretModel.id,
    input: { claimId: 'F7-SECRET-1' },
  });
  assert.deepEqual(secretModelInv.classification, { sensitivity: 'CONFIDENTIAL', compartments: ['secret'] });
  const secretModelOutcome = await isoRegistry.recordComputeOutcome(aliceSecret, model, {
    invocationId: secretModelInv.invocationId,
    outcomeLabel: 'classified_hit',
    errorMetrics: { mae: 0.01 },
  });
  assert.deepEqual(secretModelOutcome.classification, { sensitivity: 'CONFIDENTIAL', compartments: ['secret'] });

  // Org viewer lacking 'secret' marking gets redacted activeModelBinding, redacted probe, and 0 invocations/outcomes!
  const viewerEpGet = await isoRegistry.get(viewer, model, internalEpWithSecretModel.id);
  assert.equal(viewerEpGet.activeModelBinding, null);
  const viewerEpList = await isoRegistry.list(viewer, model, { name: 'internal-ep-secret-model' });
  assert.equal(viewerEpList.length, 1);
  assert.equal(viewerEpList[0]!.activeModelBinding, null);
  const viewerSecretProbe = await isoRegistry.probeEndpoint(viewer, model, { endpointId: internalEpWithSecretModel.id });
  assert.equal(viewerSecretProbe.healthy, true);
  assert.equal(viewerSecretProbe.expectedArtifactDigest, null);
  assert.equal(viewerSecretProbe.reportedArtifactDigest, null);
  assert.equal(viewerSecretProbe.activeBindingId, null);
  assert.equal(viewerSecretProbe.digestParity, 'unbound');
  assert.equal(viewerSecretProbe.responseBody, null);
  await assert.rejects(
    () => isoRegistry.getActiveEndpointModelBinding(viewer, model, { endpointId: internalEpWithSecretModel.id }),
    (err: unknown) => err instanceof PermissionDenied,
  );
  await assert.rejects(
    () => isoRegistry.getInvocation(viewer, model, secretModelInv.invocationId),
    (err: unknown) => err instanceof PermissionDenied,
  );
  const viewerInvsOnSecretModel = await isoRegistry.listComputeInvocationsPage(viewer, model, {
    endpointId: internalEpWithSecretModel.id,
  });
  assert.equal(viewerInvsOnSecretModel.items.length, 0);
  assert.equal(viewerInvsOnSecretModel.cursor, undefined);
  const viewerOutcomesOnSecretModel = await isoRegistry.listComputeOutcomesPage(viewer, model, {
    endpointId: internalEpWithSecretModel.id,
  });
  assert.equal(viewerOutcomesOnSecretModel.items.length, 0);
  assert.equal(viewerOutcomesOnSecretModel.cursor, undefined);

  // Low-clearance org editor lacking 'secret' marking CANNOT invoke or blind-supersede CONFIDENTIAL bound model!
  await assert.rejects(
    () => isoRegistry.invoke(lowEditor, model, { endpointId: internalEpWithSecretModel.id, input: { claimId: 'LOW-INV' } }),
    (err: unknown) => err instanceof PermissionDenied,
  );
  await assert.rejects(
    () => isoRegistry.bindEndpointModel(lowEditor, model, { endpointId: internalEpWithSecretModel.id, artifactDigest: dPublicModel }),
    (err: unknown) => err instanceof PermissionDenied,
  );

  // --- F3 (P1 #3): SQL-pushed classification filter prevents plaintext cursor UUID/timestamp leaks (>520 rows!) ---
  const baseTs = Date.parse('2026-12-09T14:51:40.000Z');
  const bulkCount = 520;
  await isolatedDb.withOwner(alice.actorOwner, async () => {
    const invIds: string[] = [];
    const invCreatedAts: string[] = [];
    for (let i = 0; i < bulkCount; i++) {
      invIds.push(randomUUID());
      invCreatedAts.push(new Date(baseTs - i * 1000).toISOString());
    }
    await isolatedDb!.query(
      `INSERT INTO ${f.db.schema}.compute_invocations
         (id, owner, ontology, endpoint_id, endpoint_rid, status, classification,
          input_digest, model_artifact_digest, model_name, model_version, duration_ms, actor, created_at)
       SELECT r.id, $1, $2, $3, $4, 'succeeded', '{"sensitivity":"CONFIDENTIAL","compartments":["secret"]}'::jsonb,
              $5, $6, 'rls-secret-m', '1.0.0', 5, $7, r.ts
       FROM unnest($8::uuid[], $9::timestamptz[]) AS r(id, ts)`,
      [
        alice.principal.owner,
        doc.id,
        internalEpWithSecretModel.id,
        internalEpWithSecretModel.rid,
        sha256('bulk-secret-in'),
        dSecretModel,
        alice.actorOwner,
        invIds,
        invCreatedAts,
      ],
    );
    const outIds = invIds.map(() => randomUUID());
    await isolatedDb!.query(
      `INSERT INTO ${f.db.schema}.ml_prediction_outcomes
         (id, owner, ontology, invocation_id, endpoint_id, endpoint_name, endpoint_version,
          model_artifact_digest, model_name, model_version, input_digest, outcome_label,
          error_metrics, observed_at, classification, recorded_by)
       SELECT r.oid, $1, $2, r.iid, $3, $4, $5, $6, 'rls-secret-m', '1.0.0', $7, 'secret_bulk',
              '{"mae":0.01}'::jsonb, r.ts, '{"sensitivity":"CONFIDENTIAL","compartments":["secret"]}'::jsonb, $8
       FROM unnest($9::uuid[], $10::uuid[], $11::timestamptz[]) AS r(oid, iid, ts)`,
      [
        alice.principal.owner,
        doc.id,
        internalEpWithSecretModel.id,
        internalEpWithSecretModel.name,
        internalEpWithSecretModel.version,
        dSecretModel,
        sha256('bulk-secret-in'),
        alice.actorOwner,
        outIds,
        invIds,
        invCreatedAts,
      ],
    );
  });

  // Viewer without 'secret' marking querying >520 CONFIDENTIAL rows MUST get items: [] and cursor: undefined!
  const f3InvPage = await isoRegistry.listComputeInvocationsPage(viewer, model, {
    endpointId: internalEpWithSecretModel.id,
    limit: 20,
  });
  assert.equal(f3InvPage.items.length, 0);
  assert.equal(f3InvPage.cursor, undefined, 'Must NEVER emit plaintext cursor referencing unauthorized CONFIDENTIAL invocation');

  const f3OutPage = await isoRegistry.listComputeOutcomesPage(viewer, model, {
    endpointId: internalEpWithSecretModel.id,
    limit: 20,
  });
  assert.equal(f3OutPage.items.length, 0);
  assert.equal(f3OutPage.cursor, undefined, 'Must NEVER emit plaintext cursor referencing unauthorized CONFIDENTIAL outcome');

  // Even Alice (who HAS 'secret' marking) under INTERNAL model egress clearance MUST NOT get CONFIDENTIAL rows or cursors!
  const egressConstrained = await alice.measureEgress(
    () => isoRegistry.listComputeOutcomesPage(alice, model, { endpointId: internalEpWithSecretModel.id, limit: 20 }),
    { sensitivity: 'INTERNAL', compartments: [] },
  );
  assert.equal(egressConstrained.result.items.length, 0);
  assert.equal(egressConstrained.result.cursor, undefined);

  // --- F5 (P1 #5): summarize_compute_outcomes baseline live outcomes + historical modelVersion resolution ---
  const dV1 = sha256('rls-drift-v1');
  const dV2 = sha256('rls-drift-v2');
  await isoRegistry.registerModelArtifact(alice, model, {
    artifactDigest: dV1,
    modelName: 'rls-m',
    modelVersion: '1.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/rls/m-v1.tar.gz',
    evalSummary: { mae: 0.05 },
  });
  await isoRegistry.registerModelArtifact(alice, model, {
    artifactDigest: dV2,
    modelName: 'rls-m',
    modelVersion: '2.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/rls/m-v2.tar.gz',
    evalSummary: { mae: 0.02 },
  });
  const driftEp = await isoRegistry.register(alice, model, {
    name: 'rls-drift-ep',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${mlBase}/predict`,
    reloadUrl: `${mlBase}/reload`,
    healthUrl: `${mlBase}/health`,
    requireVerifiedReload: true,
    modelArtifactDigest: dV1,
  });
  for (let i = 0; i < 7; i++) {
    const inv = await isoRegistry.invoke(alice, model, { endpointId: driftEp.id, input: { claimId: `V1-${i}` } });
    await isoRegistry.recordComputeOutcome(alice, model, {
      invocationId: inv.invocationId,
      outcomeLabel: 'ok',
      errorMetrics: { mae: 0.06 },
      observedAt: `2026-12-09T10:0${i}:00Z`,
    });
  }
  await isoRegistry.bindEndpointModel(alice, model, {
    endpointId: driftEp.id,
    artifactDigest: dV2,
    transition: 'promote',
  });
  for (let i = 0; i < 2; i++) {
    const inv = await isoRegistry.invoke(alice, model, { endpointId: driftEp.id, input: { claimId: `V2-${i}` } });
    await isoRegistry.recordComputeOutcome(alice, model, {
      invocationId: inv.invocationId,
      outcomeLabel: 'ok',
      errorMetrics: { mae: 0.08 },
      observedAt: `2026-12-09T11:0${i}:00Z`,
    });
  }

  // F5a: modelVersion="2.0.0" + baselineModelArtifactDigest=dV1 MUST retain all 7 live v1 baseline outcomes!
  const f5a = await isoRegistry.summarizeComputeOutcomes(alice, model, {
    endpointId: driftEp.id,
    modelName: 'rls-m',
    modelVersion: '2.0.0',
    baselineModelArtifactDigest: dV1,
  });
  assert.equal(f5a.outcomes.outcomeCount, 2);
  assert.equal(f5a.baselineComparison.source, 'baseline_artifact');
  assert.equal(f5a.baselineComparison.baselineOutcomeCount, 7);
  assert.equal(f5a.baselineComparison.deltas.mae?.baselineSource, 'baseline_outcomes');
  assert.ok(Math.abs((f5a.baselineComparison.deltas.mae?.baselineValue ?? 0) - 0.06) < 1e-9);
  assert.ok(Math.abs((f5a.baselineComparison.deltas.mae?.delta ?? 0) - 0.02) < 1e-9);

  // F5b: Historical query for v1 (omitting modelArtifactDigest while v2 is active) MUST resolve v1's evalSummary (0.05), NOT v2's (0.02)!
  const f5b = await isoRegistry.summarizeComputeOutcomes(alice, model, {
    endpointId: driftEp.id,
    modelName: 'rls-m',
    modelVersion: '1.0.0',
  });
  assert.equal(f5b.modelArtifactDigest, dV1);
  assert.equal(f5b.targetModelArtifact?.modelVersion, '1.0.0');
  assert.equal(f5b.baselineComparison.source, 'target_artifact_eval_summary');
  assert.equal(f5b.baselineComparison.baselineArtifactDigest, dV1);
  assert.ok(Math.abs((f5b.baselineComparison.deltas.mae?.baselineValue ?? 0) - 0.05) < 1e-9);
  assert.ok(Math.abs((f5b.baselineComparison.deltas.mae?.delta ?? 0) - 0.01) < 1e-9);

  // Mixed classified + internal dataset: SQL-pushed filter immediately returns the 2 visible v2 outcomes past 520 CONFIDENTIAL rows!
  const mixedOutcomes = await isoRegistry.listComputeOutcomesPage(viewer, model, { limit: 5 });
  assert.equal(mixedOutcomes.items.length, 5);
  assert.ok(mixedOutcomes.items.every(item => item.endpointId === driftEp.id));

  // Cross-tenant isolation under real NOSUPERUSER NOBYPASSRLS: outsider sees 0 rows in raw SQL AND cannot UPDATE!
  const isoDbRef = isolatedDb;
  for (const tbl of ['compute_endpoints', 'ml_model_artifacts', 'ml_endpoint_model_bindings', 'compute_invocations', 'ml_prediction_outcomes']) {
    const rawSelect = await isoDbRef.withOwner(outsider.actorOwner, () =>
      isoDbRef.query<{ cnt: number }>(`SELECT count(*)::int AS cnt FROM ${f.db.schema}.${tbl}`),
    );
    assert.equal(rawSelect.rows[0]?.cnt, 0, `Outsider must see 0 rows in ${tbl} under real NOSUPERUSER NOBYPASSRLS`);
  }
  const rawUpdate = await isoDbRef.withOwner(outsider.actorOwner, () =>
    isoDbRef.query(`UPDATE ${f.db.schema}.compute_endpoints SET status='disabled' WHERE id=$1`, [driftEp.id]),
  );
  assert.equal(rawUpdate.rowCount, 0);
});
