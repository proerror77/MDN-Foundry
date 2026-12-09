import assert from 'node:assert/strict';
import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import type { Principal } from '../packages/core/identity.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { PgAiFdeApplyOutboxStore } from '../packages/runtime/aifde-apply-outbox.js';
import { CandidateBundles } from '../packages/runtime/candidate-bundles.js';
import { sealSourceSecrets } from '../packages/runtime/component-source-secrets.js';
import { ComputeRegistry } from '../packages/runtime/compute-registry.js';
import { Database } from '../packages/runtime/database.js';
import { assertOnlineSafeDdl, listAppliedSchemaMigrations, recordSchemaMigration } from '../packages/runtime/online-migration.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import { OntologyClient } from '../packages/sdk/client.js';
import { fixture } from './platform-fixture.js';

function sha256(text: string): string {
  return createHash('sha256').update(text, 'utf8').digest('hex');
}

async function startMockComputeServer(handler?: (req: IncomingMessage, body: Record<string, unknown>) => unknown) {
  const receivedHeaders: Record<string, string | string[] | undefined>[] = [];
  const server = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    receivedHeaders.push({ ...req.headers });
    const chunks: Buffer[] = [];
    for await (const chunk of req) {
      chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    }
    const parsed = chunks.length > 0 ? (JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown>) : {};
    const payload = handler ? handler(req, parsed) : { ok: true, score: 0.91 };
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify(payload));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const { port } = server.address() as AddressInfo;
  return {
    url: `http://127.0.0.1:${port}/predict`,
    receivedHeaders,
    close: () => new Promise<void>((resolve, reject) => server.close(err => (err ? reject(err) : resolve()))),
  };
}

async function createIsolatedRoleDb(adminDb: Database, schema: string) {
  const role = `eigos_rls_pr77_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const password = 'rls-secret-password';
  await adminDb.query(`CREATE ROLE "${role}" LOGIN PASSWORD '${password}' NOSUPERUSER NOBYPASSRLS`);
  await adminDb.query(`
    GRANT USAGE ON SCHEMA ${adminDb.schema} TO "${role}";
    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${adminDb.schema} TO "${role}";
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} TO "${role}";
  `);
  const url = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  url.username = role;
  url.password = password;
  const rlsDb = new Database(url.toString(), schema, adminDb.runtimeId, undefined, true);
  const cleanup = async () => {
    await rlsDb.close();
    await adminDb.query(`REVOKE ALL ON ALL TABLES IN SCHEMA ${adminDb.schema} FROM "${role}"`).catch(() => {});
    await adminDb.query(`REVOKE ALL ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} FROM "${role}"`).catch(() => {});
    await adminDb.query(`REVOKE ALL ON ALL FUNCTIONS IN SCHEMA ${adminDb.schema} FROM "${role}"`).catch(() => {});
    await adminDb.query(`REVOKE USAGE ON SCHEMA ${adminDb.schema} FROM "${role}"`).catch(() => {});
    await adminDb.query(`DROP ROLE IF EXISTS "${role}"`).catch(() => {});
  };
  return { role, rlsDb, cleanup };
}

test('Item #109.1 — assertOnlineSafeDdl allows CREATE TRIGGER ... OR TRUNCATE while blocking every statement-level TRUNCATE', () => {
  for (const allowed of [
    `CREATE OR REPLACE TRIGGER ml_model_artifacts_immutable
       BEFORE UPDATE OR DELETE OR TRUNCATE ON "eigos".ml_model_artifacts
       FOR EACH STATEMENT EXECUTE FUNCTION "eigos".reject_ml_model_artifact_mutation()`,
    `CREATE TRIGGER ml_model_artifacts_immutable BEFORE TRUNCATE ON eigos.ml_model_artifacts FOR EACH STATEMENT EXECUTE FUNCTION eigos.reject_ml_model_artifact_mutation()`,
    `CREATE TRIGGER "quoted_trg" AFTER INSERT OR UPDATE OF a, "b" OR DELETE OR TRUNCATE ON "eigos".ml_model_artifacts FOR EACH STATEMENT EXECUTE FUNCTION "eigos".fn()`,
    `/* safe trigger */ CREATE OR REPLACE TRIGGER t1 /* event */ BEFORE UPDATE OR DELETE OR TRUNCATE ON eigos.ml_model_artifacts FOR EACH STATEMENT EXECUTE FUNCTION eigos.fn()`,
  ]) {
    assert.doesNotThrow(() => assertOnlineSafeDdl(allowed), `Must allow trigger DDL: ${allowed}`);
  }

  for (const forbidden of [
    'TRUNCATE TABLE eigos.objects',
    'TRUNCATE eigos.objects',
    'TRUNCATE ONLY eigos.objects',
    'TRUNCATE TABLE ONLY eigos.objects',
    'SELECT 1; TRUNCATE eigos.objects',
    '/* comment */ TRUNCATE /* inline */ eigos.objects',
    '/* outer /* nested */ comment */ TRUNCATE eigos.objects',
    '-- line comment\nTRUNCATE eigos.objects',
    `SELECT '/*'; TRUNCATE eigos.objects; SELECT '*/'`,
    `SELECT '--'; TRUNCATE eigos.objects`,
    '/* CREATE TRIGGER x BEFORE */ TRUNCATE eigos.objects /* ON y */',
    'DO $$ BEGIN TRUNCATE eigos.objects; END $$',
    `CREATE OR REPLACE TRIGGER ml_model_artifacts_immutable
       BEFORE UPDATE OR DELETE OR TRUNCATE ON "eigos".ml_model_artifacts
       FOR EACH STATEMENT EXECUTE FUNCTION "eigos".reject_ml_model_artifact_mutation();
     TRUNCATE eigos.objects`,
  ]) {
    assert.throws(
      () => assertOnlineSafeDdl(forbidden),
      /TRUNCATE is forbidden in online migration mode/i,
      `Must reject statement-level TRUNCATE: ${forbidden}`,
    );
  }
});

test('Item #109.2 — Pre-PR #77 RLS-enabled DB with non-owner role upgrades online under concurrent ROW EXCLUSIVE lock', async t => {
  const f = await fixture();
  t.after(() => f.close());
  const s = f.db.schema;

  // Baseline: existing RLS-enabled cluster with non-owner runtime role provisioned BEFORE PR #77/#78 tables existed
  await installOwnerIsolation(f.db);
  const { role, rlsDb, cleanup } = await createIsolatedRoleDb(f.db, f.schema);
  t.after(cleanup);

  // Drop PR #77 & PR #78 objects to simulate a live v0.19.0 database
  await f.db.query(`
    DROP TABLE IF EXISTS ${s}.aifde_apply_outbox CASCADE;
    ALTER TABLE ${s}.candidate_bundle_evaluations DROP COLUMN IF EXISTS evaluator_provenance;
    ALTER TABLE ${s}.bundle_evaluation_policy DROP COLUMN IF EXISTS policy_config;
    DROP TABLE IF EXISTS ${s}.ml_prediction_outcomes CASCADE;
    DROP TABLE IF EXISTS ${s}.ml_endpoint_model_bindings CASCADE;
    DROP TABLE IF EXISTS ${s}.ml_model_artifacts CASCADE;
    DROP TABLE IF EXISTS ${s}.ml_training_runs CASCADE;
    DROP FUNCTION IF EXISTS ${s}.reject_ml_model_artifact_mutation();
    DROP INDEX IF EXISTS ${s}.compute_invocations_model_artifact_idx;
    ALTER TABLE ${s}.compute_invocations
      DROP COLUMN IF EXISTS model_artifact_digest,
      DROP COLUMN IF EXISTS model_name,
      DROP COLUMN IF EXISTS model_version,
      DROP COLUMN IF EXISTS model_binding_id;
    DELETE FROM ${s}.schema_migrations
     WHERE id IN (
       '0.20.0-aifde-outbox-and-bundle-provenance',
       '0.20.0-ml-model-lifecycle-registry',
       '0.20.1-ml-lifecycle-truncate-trigger-rls-grants'
     );
  `);

  // Hold an active ROW EXCLUSIVE writer transaction on `objects` while running online storage upgrade
  const writer = await f.db.pool.connect();
  try {
    await writer.query('BEGIN');
    await writer.query(
      `INSERT INTO ${s}.objects (projection, owner, type, id, revision, properties)
       VALUES ($1, 'user:concurrent', 'TestRecord', 'rec-lock-pr77', 1, '{"id":"rec-lock-pr77","name":"Concurrent"}'::jsonb)`,
      [f.model.projection],
    );

    const upgraded = await upgradePublicationStorage(f.db, {
      mode: 'online',
      lockTimeoutMs: 500,
      maxLockAttempts: 3,
      retryDelayMs: 30,
    });
    assert.equal(upgraded.mode, 'online');
    assert.ok(upgraded.applied.includes('0.20.0-aifde-outbox-and-bundle-provenance'));
    assert.ok(upgraded.applied.includes('0.20.0-ml-model-lifecycle-registry'));
    assert.ok(upgraded.applied.includes('0.20.1-ml-lifecycle-truncate-trigger-rls-grants'));

    await writer.query('COMMIT');
  } finally {
    writer.release();
  }

  // 1. assertOwnerIsolation MUST pass immediately on the non-owner runtime DB role
  await assertOwnerIsolation(rlsDb);

  // 2. Non-owner runtime role MUST execute PgAiFdeApplyOutboxStore cleanly (no 42501 permission denied for schema)
  const outbox = new PgAiFdeApplyOutboxStore(rlsDb);
  const propDigest = sha256('proposal-artifact-v1');
  const rec = await outbox.recordApplied({
    proposalId: 'prop-pr77-rls-1',
    artifactDigest: propDigest,
    artifactKind: 'wasm_function',
    appliedBy: 'alice',
    applyResult: { ok: true },
    receiptPayload: { proposalId: 'prop-pr77-rls-1', outcome: 'applied' },
  });
  assert.equal(rec.created, true);
  assert.equal((await outbox.findExisting('prop-pr77-rls-1', propDigest))?.receiptStatus, 'pending');
  const marked = await outbox.markRecorded('prop-pr77-rls-1', propDigest, 'apply-receipt');
  assert.equal(marked?.receiptStatus, 'recorded');
  assert.equal((await outbox.summary()).recorded, 1);

  // Confirm aifde_apply_outbox has NO owner RLS (control-plane table) while non-owner role has CRUD grants
  const outboxMeta = (await f.db.query<{ relrowsecurity: boolean; can_write: boolean }>(
    `SELECT c.relrowsecurity,
            (has_table_privilege($2, c.oid, 'SELECT')
             AND has_table_privilege($2, c.oid, 'INSERT')
             AND has_table_privilege($2, c.oid, 'UPDATE')
             AND has_table_privilege($2, c.oid, 'DELETE')) AS can_write
       FROM pg_class c
      WHERE c.oid = to_regclass($1)`,
    [`${s}.aifde_apply_outbox`, role],
  )).rows[0];
  assert.equal(outboxMeta?.relrowsecurity, false);
  assert.equal(outboxMeta?.can_write, true);

  // 3. Non-owner runtime role exercises CandidateBundles (policy_config + evaluator_provenance)
  const alicePrincipal: Principal = { owner: 'user:alice', scopes: ['ontology:read', 'ontology:write'] };
  const bobPrincipal: Principal = { owner: 'user:bob', scopes: ['ontology:read', 'ontology:write'] };
  const reviewerPrincipal: Principal = { owner: 'user:reviewer', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, alicePrincipal.owner, [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
    { resource: f.model.document.id, permission: 'manage_definition' },
  ]);
  await setGrants(f.db, bobPrincipal.owner, [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
  ]);
  await setGrants(f.db, reviewerPrincipal.owner, [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'manage_definition' },
  ]);
  const orgs = new Organizations(f.db);
  await orgs.create(f.publisher, {
    id: 'ml-upgrade-org',
    displayName: 'ML Upgrade Org',
    members: [
      { memberOwner: alicePrincipal.owner, role: 'admin' },
      { memberOwner: reviewerPrincipal.owner, role: 'admin' },
    ],
  });
  const aliceAccess = (await Access.load(rlsDb, alicePrincipal)).forOrganization('ml-upgrade-org');
  const bobAccess = await Access.load(rlsDb, bobPrincipal);
  const reviewerAccess = (await Access.load(rlsDb, reviewerPrincipal)).forOrganization('ml-upgrade-org');

  const bundles = new CandidateBundles(rlsDb);
  const policyRes = await bundles.setPolicy(aliceAccess, f.model, {
    requiredPolicies: [{ policy: 'ml_signoff', evaluatorKind: 'human_signoff' }],
    requireDistinctFromCreator: true,
    enforcedArtifactKinds: ['model_artifact'],
  });
  assert.equal(policyRes.requireDistinctFromCreator, true);
  assert.deepEqual(policyRes.enforcedArtifactKinds, ['model_artifact']);

  // 4. Non-owner runtime role exercises full ML lifecycle (TrainingRun, ModelArtifact, EndpointModelBinding, Outcomes) + tenant RLS isolation
  const mockServer = await startMockComputeServer();
  t.after(() => mockServer.close());
  const compute = new ComputeRegistry(rlsDb, { allowLocalHttp: true });

  const endpoint = await compute.register(aliceAccess, f.model, {
    name: 'fraud_scorer',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: mockServer.url,
  });
  const trainingRun = await compute.registerTrainingRun(aliceAccess, f.model, {
    modelName: 'fraud_xgb',
    targetVersion: '1.0.0',
    status: 'running',
  });
  const completedRun = await compute.completeTrainingRun(aliceAccess, f.model, {
    trainingRunId: trainingRun.id,
    status: 'succeeded',
    metrics: { auc: 0.96 },
  });
  assert.equal(completedRun.status, 'succeeded');

  const artifactDigest = sha256('fraud-xgb-weights-v1');
  const artifact = await compute.registerModelArtifact(aliceAccess, f.model, {
    artifactDigest,
    modelName: 'fraud_xgb',
    modelVersion: '1.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/fraud_xgb/1.0.0.bin',
    trainingRunId: trainingRun.id,
    evalSummary: { auc: 0.96 },
  });

  const bundle = await bundles.create(aliceAccess, f.model, {
    name: 'fraud-xgb-v1',
    ontologyRelease: f.model.release,
    artifactRefs: [
      {
        kind: 'model_artifact',
        modelArtifactDigest: artifact.artifactDigest,
        modelName: artifact.modelName,
        modelVersion: artifact.modelVersion,
      },
    ],
  });
  const recordedEval = await bundles.recordEvaluation(reviewerAccess, f.model, {
    bundleDigest: bundle.bundleDigest,
    policy: 'ml_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'holdout_auc', passed: true }],
  });
  assert.equal(recordedEval.evaluation.evaluatorProvenance?.principal, reviewerPrincipal.owner);
  assert.equal(recordedEval.bundleState, 'approved');

  const binding = await compute.bindEndpointModel(aliceAccess, f.model, {
    endpointId: endpoint.id,
    artifactDigest: artifact.artifactDigest,
    bundleDigest: bundle.bundleDigest,
    transition: 'bind',
  });
  assert.equal(binding.binding.bindingStatus, 'active');
  assert.ok(binding.binding.sequence >= 1);

  const invocation = await compute.invoke(aliceAccess, f.model, {
    endpointId: endpoint.id,
    input: { amount: 420 },
  });
  assert.equal(invocation.status, 'succeeded');
  assert.equal(invocation.modelArtifactDigest, artifact.artifactDigest);

  const outcome = await compute.recordComputeOutcome(aliceAccess, f.model, {
    invocationId: invocation.id,
    actualValue: { fraud: false },
    outcomeLabel: 'legit',
    errorMetrics: { brier: 0.04 },
  });
  assert.equal(outcome.modelArtifactDigest, artifact.artifactDigest);

  // Tenant RLS isolation: bob MUST see zero of alice's ML records
  assert.deepEqual(await compute.listTrainingRuns(bobAccess, f.model, {}), []);
  assert.deepEqual(await compute.listModelArtifacts(bobAccess, f.model, {}), []);
  assert.deepEqual(await compute.listEndpointModelBindings(bobAccess, f.model, {}), []);
  assert.deepEqual(await compute.listComputeOutcomes(bobAccess, f.model, {}), []);

  // 5. Verify concurrent ml_prediction_outcomes_endpoint_idx exists and is valid
  const endpointIdx = (await f.db.query<{ indisvalid: boolean }>(
    `SELECT i.indisvalid
       FROM pg_class c
       JOIN pg_namespace n ON n.oid = c.relnamespace
       JOIN pg_index i ON i.indexrelid = c.oid
      WHERE n.nspname = $1 AND c.relname = 'ml_prediction_outcomes_endpoint_idx'`,
    [f.schema],
  )).rows[0];
  assert.equal(endpointIdx?.indisvalid, true);

  // 6. Verify ml_model_artifacts immutability trigger blocks UPDATE, DELETE (as non-owner), AND TRUNCATE (as owner)
  await assert.rejects(
    () =>
      rlsDb.withOwner(alicePrincipal.owner, () =>
        rlsDb.query(`UPDATE ${s}.ml_model_artifacts SET artifact_uri = 's3://tampered/v1' WHERE id = $1`, [artifact.id]),
      ),
    /immutable/i,
  );
  await assert.rejects(
    () =>
      rlsDb.withOwner(alicePrincipal.owner, () =>
        rlsDb.query(`DELETE FROM ${s}.ml_model_artifacts WHERE id = $1`, [artifact.id]),
      ),
    /immutable/i,
  );
  await assert.rejects(
    () => f.db.query(`TRUNCATE ${s}.ml_model_artifacts CASCADE`),
    /immutable/i,
    'TRUNCATE on ml_model_artifacts MUST be blocked by BEFORE UPDATE OR DELETE OR TRUNCATE trigger',
  );

  // 7. Re-running online upgrade is a clean idempotent no-op
  const secondRun = await upgradePublicationStorage(f.db, { mode: 'online', lockTimeoutMs: 500, maxLockAttempts: 2 });
  assert.deepEqual(secondRun.applied, []);
  assert.ok(secondRun.skipped.includes('0.20.0-aifde-outbox-and-bundle-provenance'));
  assert.ok(secondRun.skipped.includes('0.20.0-ml-model-lifecycle-registry'));
  assert.ok(secondRun.skipped.includes('0.20.1-ml-lifecycle-truncate-trigger-rls-grants'));
});

test('Item #109.3 — Already-upgraded 665b57c cluster is healed by 0.20.1-ml-lifecycle-truncate-trigger-rls-grants', async t => {
  const f = await fixture();
  t.after(() => f.close());
  const s = f.db.schema;

  await installOwnerIsolation(f.db);
  const { role, rlsDb, cleanup } = await createIsolatedRoleDb(f.db, f.schema);
  t.after(cleanup);

  // Simulate a 665b57c online-upgraded DB:
  // - 0.20.0-ml-model-lifecycle-registry is ALREADY recorded in schema_migrations
  // - trigger was created with BEFORE UPDATE OR DELETE (missing OR TRUNCATE)
  // - 4 ml_* tables lack RLS & non-owner grants; sequence & function lack grants; endpoint index missing
  await recordSchemaMigration(f.db, {
    id: '0.20.0-ml-model-lifecycle-registry',
    phase: 'expand',
    description: 'Legacy 665b57c online step',
  });
  await f.db.query(`
    DELETE FROM ${s}.schema_migrations
     WHERE id IN ('0.20.0-aifde-outbox-and-bundle-provenance', '0.20.1-ml-lifecycle-truncate-trigger-rls-grants');
    CREATE OR REPLACE TRIGGER ml_model_artifacts_immutable
      BEFORE UPDATE OR DELETE ON ${s}.ml_model_artifacts
      FOR EACH STATEMENT EXECUTE FUNCTION ${s}.reject_ml_model_artifact_mutation();
    DROP INDEX IF EXISTS ${s}.ml_prediction_outcomes_endpoint_idx;
  `);
  for (const tbl of ['ml_training_runs', 'ml_model_artifacts', 'ml_endpoint_model_bindings', 'ml_prediction_outcomes']) {
    await f.db.query(`
      DROP POLICY IF EXISTS eigos_owner_isolation ON ${s}.${tbl};
      DROP POLICY IF EXISTS eigos_owner_isolation_write ON ${s}.${tbl};
      DROP POLICY IF EXISTS eigos_owner_isolation_delete ON ${s}.${tbl};
      DROP POLICY IF EXISTS eigos_owner_isolation_access ON ${s}.${tbl};
      ALTER TABLE ${s}.${tbl} DISABLE ROW LEVEL SECURITY;
      REVOKE ALL ON TABLE ${s}.${tbl} FROM "${role}";
    `);
  }
  const seqName = (await f.db.query<{ seq: string }>(
    `SELECT pg_get_serial_sequence($1, 'sequence') AS seq`,
    [`${s}.ml_endpoint_model_bindings`],
  )).rows[0]!.seq;
  await f.db.query(`REVOKE ALL ON SEQUENCE ${seqName} FROM "${role}"`);
  await f.db.query(`REVOKE EXECUTE ON FUNCTION ${s}.reject_ml_model_artifact_mutation() FROM PUBLIC, "${role}"`);

  // Confirm drifted state BEFORE repair
  const beforeTrigger = (await f.db.query<{ def: string }>(
    `SELECT pg_get_triggerdef(t.oid) AS def
       FROM pg_trigger t
      WHERE t.tgrelid = to_regclass($1) AND t.tgname = 'ml_model_artifacts_immutable' AND NOT t.tgisinternal`,
    [`${s}.ml_model_artifacts`],
  )).rows[0];
  assert.ok(beforeTrigger && !/\bTRUNCATE\b/i.test(beforeTrigger.def), 'Precondition: drifted trigger must omit TRUNCATE');
  await assert.rejects(() => assertOwnerIsolation(rlsDb), /Owner isolation requires installed policies/);

  // Run online upgrade: 0.20.0-ml-model-lifecycle-registry is skipped, 0.20.1 heals everything
  const upgraded = await upgradePublicationStorage(f.db, { mode: 'online', lockTimeoutMs: 500, maxLockAttempts: 3 });
  assert.equal(upgraded.mode, 'online');
  assert.ok(upgraded.skipped.includes('0.20.0-ml-model-lifecycle-registry'));
  assert.ok(upgraded.applied.includes('0.20.1-ml-lifecycle-truncate-trigger-rls-grants'));

  // Trigger now includes TRUNCATE and blocks TRUNCATE statements
  const afterTrigger = (await f.db.query<{ def: string }>(
    `SELECT pg_get_triggerdef(t.oid) AS def
       FROM pg_trigger t
      WHERE t.tgrelid = to_regclass($1) AND t.tgname = 'ml_model_artifacts_immutable' AND NOT t.tgisinternal`,
    [`${s}.ml_model_artifacts`],
  )).rows[0];
  assert.ok(afterTrigger && /\bTRUNCATE\b/i.test(afterTrigger.def), 'Repaired trigger must include TRUNCATE');
  await assert.rejects(() => f.db.query(`TRUNCATE ${s}.ml_model_artifacts CASCADE`), /immutable/i);

  // RLS & grants restored across all 4 tables, sequence, and function
  await assertOwnerIsolation(rlsDb);
  for (const tbl of ['ml_training_runs', 'ml_model_artifacts', 'ml_endpoint_model_bindings', 'ml_prediction_outcomes']) {
    const privs = (await f.db.query<{ ok: boolean }>(
      `SELECT (has_table_privilege($2, to_regclass($1), 'SELECT')
               AND has_table_privilege($2, to_regclass($1), 'INSERT')
               AND has_table_privilege($2, to_regclass($1), 'UPDATE')
               AND has_table_privilege($2, to_regclass($1), 'DELETE')) AS ok`,
      [`${s}.${tbl}`, role],
    )).rows[0];
    assert.equal(privs?.ok, true, `Non-owner role must have CRUD privileges on ${tbl}`);
  }
  const seqOk = (await f.db.query<{ ok: boolean }>(
    `SELECT (has_sequence_privilege($2, to_regclass($1), 'USAGE')
             AND has_sequence_privilege($2, to_regclass($1), 'SELECT')) AS ok`,
    [seqName, role],
  )).rows[0];
  assert.equal(seqOk?.ok, true, 'Non-owner role must have USAGE, SELECT on ml_endpoint_model_bindings identity sequence');
  const fnOk = (await f.db.query<{ ok: boolean }>(
    `SELECT has_function_privilege($2, to_regprocedure($1), 'EXECUTE') AS ok`,
    [`${s}.reject_ml_model_artifact_mutation()`, role],
  )).rows[0];
  assert.equal(fnOk?.ok, true, 'Non-owner role must have EXECUTE on reject_ml_model_artifact_mutation()');

  const idxValid = (await f.db.query<{ indisvalid: boolean }>(
    `SELECT i.indisvalid
       FROM pg_class c
       JOIN pg_namespace n ON n.oid = c.relnamespace
       JOIN pg_index i ON i.indexrelid = c.oid
      WHERE n.nspname = $1 AND c.relname = 'ml_prediction_outcomes_endpoint_idx'`,
    [f.schema],
  )).rows[0];
  assert.equal(idxValid?.indisvalid, true);

  const ledger = await listAppliedSchemaMigrations(f.db);
  assert.ok(ledger.some(m => m.id === '0.20.1-ml-lifecycle-truncate-trigger-rls-grants'));
});

test('Item #109.4 — Gateway ComputeRegistry resolves ComponentSourceSecrets even when PIPELINE_SNAPSHOT_DIR is unset', async t => {
  const f = await fixture();
  t.after(() => f.close());

  const dir = await mkdtemp(join(tmpdir(), 'mdn-pr109-secrets-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const keyFile = join(dir, 'secrets.key');
  const bundleFile = join(dir, 'secrets.bundle.json');
  const key = randomBytes(32);
  await writeFile(keyFile, key);
  await writeFile(bundleFile, JSON.stringify(sealSourceSecrets({ 'evolve-ml-token': 'sealed-secret-xyz-109' }, key)));

  const savedEnv: Record<string, string | undefined> = {};
  const envKeys = [
    'FOUNDRY_PIPELINE_SNAPSHOT_DIR',
    'MDN_FOUNDRY_PIPELINE_SNAPSHOT_DIR',
    'EIGOS_PIPELINE_SNAPSHOT_DIR',
    'FOUNDRY_COMPONENT_SOURCE_SECRETS_FILE',
    'MDN_FOUNDRY_COMPONENT_SOURCE_SECRETS_FILE',
    'EIGOS_COMPONENT_SOURCE_SECRETS_FILE',
    'FOUNDRY_COMPONENT_SOURCE_SECRETS_KEY_FILE',
    'MDN_FOUNDRY_COMPONENT_SOURCE_SECRETS_KEY_FILE',
    'EIGOS_COMPONENT_SOURCE_SECRETS_KEY_FILE',
  ];
  for (const k of envKeys) {
    savedEnv[k] = process.env[k];
    delete process.env[k];
  }
  t.after(() => {
    for (const k of envKeys) {
      if (savedEnv[k] === undefined) delete process.env[k];
      else process.env[k] = savedEnv[k];
    }
  });

  const devPrincipal: Principal = {
    owner: 'local-developer',
    scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
  };
  await setGrants(f.db, devPrincipal.owner, [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
  ]);

  const devToken = 'dev-secret-token-for-pr109-testing-0001';
  const baseConfig = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    PUBLIC_URL: 'http://127.0.0.1',
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: devToken,
  });
  assert.equal(baseConfig.EIGOS_PIPELINE_SNAPSHOT_DIR, undefined);

  const installed = { ...f.capabilities, projectTaskResult: (result: unknown) => result };

  // 1. Partial secrets env without PIPELINE_SNAPSHOT_DIR MUST fail closed
  process.env.FOUNDRY_COMPONENT_SOURCE_SECRETS_FILE = bundleFile;
  assert.throws(
    () =>
      createHostApp(
        baseConfig,
        f.db,
        installed,
        f.model.document.id,
        async () => devPrincipal,
        undefined,
        { licenseGate: false, warmKernel: false, compute: { allowLocalHttp: true } },
      ),
    /Configure both FOUNDRY_COMPONENT_SOURCE_SECRETS_FILE and FOUNDRY_COMPONENT_SOURCE_SECRETS_KEY_FILE/,
  );

  // 2. Both secrets files set with PIPELINE_SNAPSHOT_DIR unset and dataConnections omitted -> ComputeRegistry injects decrypted Bearer secret!
  process.env.FOUNDRY_COMPONENT_SOURCE_SECRETS_KEY_FILE = keyFile;
  const mockCompute = await startMockComputeServer();
  t.after(() => mockCompute.close());

  const hostServer = createServer();
  hostServer.listen(0, '127.0.0.1');
  await once(hostServer, 'listening');
  const hostPort = (hostServer.address() as AddressInfo).port;
  const hostOrigin = `http://127.0.0.1:${hostPort}`;
  t.after(() => new Promise<void>((resolve, reject) => hostServer.close(err => (err ? reject(err) : resolve()))));

  const hostConfig = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    PUBLIC_URL: hostOrigin,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: devToken,
  });
  const { app } = createHostApp(
    hostConfig,
    f.db,
    installed,
    f.model.document.id,
    async token => {
      if (token !== devToken) throw new Error('bad token');
      return devPrincipal;
    },
    undefined,
    {
      licenseGate: false,
      warmKernel: false,
      // Explicitly omit dataConnections (PIPELINE_SNAPSHOT_DIR is unset!)
      compute: { allowLocalHttp: true },
    },
  );
  hostServer.on('request', app);

  const client = new OntologyClient({
    baseUrl: hostOrigin,
    token: devToken,
    ontology: f.model.document.id,
  });

  const registered = await client.registerComputeEndpoint<{ id: string }>({
    name: 'evolve_secret_endpoint',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: mockCompute.url,
    secretRef: 'evolve-ml-token',
  });
  const invoked = await client.invokeComputeEndpoint<{ status: string; result: { score: number } }>({
    endpointId: registered.id,
    input: { x: 1 },
  });
  assert.equal(invoked.status, 'succeeded');
  assert.equal(invoked.result.score, 0.91);
  assert.equal(mockCompute.receivedHeaders.length, 1);
  assert.equal(mockCompute.receivedHeaders[0]!.authorization, 'Bearer sealed-secret-xyz-109');
});
