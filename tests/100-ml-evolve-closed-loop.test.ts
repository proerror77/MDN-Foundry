import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { Conflict, InvalidInput, NotFound, type Principal } from '../packages/core/identity.js';
import { foundryModelArtifactRid } from '../packages/core/rid.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { CandidateBundles } from '../packages/runtime/candidate-bundles.js';
import {
  ComputeRegistry,
  type ComputeEndpointProbeResult,
  type ComputeEndpointRecord,
  type ComputeInvocationRecord,
  type ComputeOutcomeDriftSummary,
  type EndpointModelBindingTransitionResult,
  type PredictionOutcomeRecord,
} from '../packages/runtime/compute-registry.js';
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
  const res = await fetch(`${baseUrl}/mcp`, {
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

  // Now perform a concurrent fast promotion (v1 -> v3) while slowBindPromise (v1 -> v2) is still in flight!
  reloadMode = 'ok';
  const fastPromoteV3 = await registry.bindEndpointModel(admin, model, {
    endpointId: epCas.id,
    artifactDigest: digestV3,
    transition: 'promote',
    apolloDeliveryId: 'apollo-winner-v3',
  });
  assert.equal(fastPromoteV3.binding.artifactDigest, digestV3);

  // slowBindPromise finishes HTTP reload and attempts Phase 4 CAS commit -> MUST fail closed with 409 Conflict!
  await assert.rejects(
    () => slowBindPromise,
    (err: unknown) => err instanceof Conflict && /Concurrent endpoint model binding transition/i.test(err.message),
  );
  const activeAfterRace = await registry.getActiveEndpointModelBinding(admin, model, { endpointId: epCas.id });
  assert.equal(activeAfterRace?.artifactDigest, digestV3);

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

  // Verify online upgrade step 0.20.2-ml-evolve-reload-and-outcome-idempotency runs cleanly and idempotently!
  const upgradeRes = await upgradePublicationStorage(f.db, { mode: 'online' });
  assert.equal(upgradeRes.mode, 'online');
  const allSteps = [...upgradeRes.applied, ...upgradeRes.skipped];
  assert.ok(allSteps.includes('0.20.2-ml-evolve-reload-and-outcome-idempotency'));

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
