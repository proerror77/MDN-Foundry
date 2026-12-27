import assert from 'node:assert/strict';
import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import pg from 'pg';
import { createHostApp } from '../apps/gateway/host.js';
import { createWorker } from '../apps/worker/start.js';
import { readConfig } from '../packages/core/config.js';
import type { Principal } from '../packages/core/identity.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { PgAiFdeApplyOutboxStore } from '../packages/runtime/aifde-apply-outbox.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { CandidateBundles } from '../packages/runtime/candidate-bundles.js';
import { ComponentSourceSecrets, sealSourceSecrets } from '../packages/runtime/component-source-secrets.js';
import { ComputeRegistry } from '../packages/runtime/compute-registry.js';
import { Database } from '../packages/runtime/database.js';
import type { FunctionHandler } from '../packages/runtime/functions.js';
import { Objects } from '../packages/runtime/objects.js';
import { assertOnlineSafeDdl, createIndexConcurrently, listAppliedSchemaMigrations, recordSchemaMigration } from '../packages/runtime/online-migration.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { measureQueryUsage } from '../packages/runtime/query-usage.js';
import type { Task } from '../packages/runtime/tasks.js';
import { solutionInstallJobsDdl } from '../packages/runtime/solution-packages.js';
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

test('Item #109.1 — assertOnlineSafeDdl allows CREATE TRIGGER ... OR TRUNCATE and quoted identifiers while blocking every lexical/DO bypass', () => {
  for (const allowed of [
    `CREATE OR REPLACE TRIGGER ml_model_artifacts_immutable
       BEFORE UPDATE OR DELETE OR TRUNCATE ON "eigos".ml_model_artifacts
       FOR EACH STATEMENT EXECUTE FUNCTION "eigos".reject_ml_model_artifact_mutation()`,
    `CREATE TRIGGER ml_model_artifacts_immutable BEFORE TRUNCATE ON eigos.ml_model_artifacts FOR EACH STATEMENT EXECUTE FUNCTION eigos.reject_ml_model_artifact_mutation()`,
    `CREATE TRIGGER "quoted_trg" AFTER INSERT OR UPDATE OF a, "b" OR DELETE OR TRUNCATE ON "eigos".ml_model_artifacts FOR EACH STATEMENT EXECUTE FUNCTION "eigos".fn()`,
    `CREATE TRIGGER "my""trg" BEFORE TRUNCATE ON "eigos".ml_model_artifacts FOR EACH STATEMENT EXECUTE FUNCTION "eigos".fn()`,
    `CREATE TRIGGER "my""trg" BEFORE UPDATE OF "col""1", "truncate" OR DELETE OR TRUNCATE ON "eigos".ml_model_artifacts FOR EACH STATEMENT EXECUTE FUNCTION "eigos".reject_ml_model_artifact_mutation()`,
    `CREATE OR REPLACE TRIGGER U&"my_u_trg" BEFORE TRUNCATE ON "eigos".ml_model_artifacts FOR EACH STATEMENT EXECUTE FUNCTION "eigos".reject_ml_model_artifact_mutation()`,
    `CREATE OR REPLACE TRIGGER u&"my!005ftrg" UESCAPE '!' BEFORE UPDATE OF U&"col!0031" UESCAPE '!' OR TRUNCATE ON "eigos".ml_model_artifacts FOR EACH STATEMENT EXECUTE FUNCTION "eigos".fn()`,
    `/* safe trigger */ CREATE OR REPLACE TRIGGER t1 /* event */ BEFORE UPDATE OR DELETE OR TRUNCATE ON eigos.ml_model_artifacts FOR EACH STATEMENT EXECUTE FUNCTION eigos.fn()`,
    `GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE "eigos".aifde_apply_outbox TO "svc-truncate-worker"`,
    `GRANT SELECT ON TABLE "eigos".aifde_apply_outbox TO "svc-truncate-*"`,
    `GRANT SELECT ON TABLE "eigos".aifde_apply_outbox TO U&"svc-\\0074runcate"`,
    `GRANT EXECUTE ON FUNCTION "eigos".reject_ml_model_artifact_mutation() TO "role""drop""truncate"`,
    `CREATE TABLE "eigos".safe_quoted_cols (id uuid PRIMARY KEY, "truncate" text, "drop table" text, "set not null" text)`,
    `INSERT INTO "eigos".storage_identity (singleton) VALUES (true) ON CONFLICT (singleton) DO UPDATE SET id = gen_random_uuid() WHERE 'do not truncate' <> ''`,
    solutionInstallJobsDdl('"eigos"'),
  ]) {
    assert.doesNotThrow(() => assertOnlineSafeDdl(allowed), `Must allow safe DDL: ${allowed}`);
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
    '-- carriage-return comment\rTRUNCATE eigos.objects',
    `SELECT '/*'; TRUNCATE eigos.objects; SELECT '*/'`,
    `SELECT '--'; TRUNCATE eigos.objects`,
    '/* CREATE TRIGGER x BEFORE */ TRUNCATE eigos.objects /* ON y */',
    'DO $$ BEGIN TRUNCATE eigos.objects; END $$',
    `CREATE OR REPLACE TRIGGER ml_model_artifacts_immutable
       BEFORE UPDATE OR DELETE OR TRUNCATE ON "eigos".ml_model_artifacts
       FOR EACH STATEMENT EXECUTE FUNCTION "eigos".reject_ml_model_artifact_mutation();
     TRUNCATE eigos.objects`,
    // Round-2 P1 #1: All 11 adversarial lexical desync & DO EXECUTE bypasses
    `SELECT E'\\''; TRUNCATE TABLE eigos.objects; -- '`,
    `SELECT E'\\''; TRUNCATE TABLE eigos.objects; SELECT E'\\'';`,
    `SELECT e'\\\\'; TRUNCATE TABLE eigos.objects;`,
    `SELECT E'part1'\n'\\''; TRUNCATE TABLE eigos.objects;`,
    `SELECT 1 AS "a'b"; TRUNCATE TABLE eigos.objects;`,
    `SELECT 1 AS "a--b"; TRUNCATE TABLE eigos.objects;`,
    `SELECT 1 AS "a/*b", 2 AS "c*/d"; TRUNCATE TABLE eigos.objects;`,
    `SELECT $$--$$; TRUNCATE TABLE eigos.objects;`,
    `SELECT $$/*$$; TRUNCATE TABLE eigos.objects; SELECT $$*/$$;`,
    `SELECT $q$'$q$; TRUNCATE TABLE eigos.objects; SELECT $q$'$q$;`,
    `DO $$ BEGIN EXECUTE 'TRUNCATE TABLE eigos.objects'; END $$;`,
    `DO $$ BEGIN EXECUTE E'TRUNCATE\\x20TABLE eigos.objects'; END $$;`,
    `DO $$ BEGIN PERFORM '/*'; TRUNCATE TABLE eigos.objects; PERFORM '*/'; END $$;`,
    `DO 'BEGIN TRUNCATE TABLE eigos.objects; END';`,
    `SELECT "unclosed TRUNCATE TABLE eigos.objects`,
    `SELECT E'unclosed TRUNCATE TABLE eigos.objects`,
    `SELECT $q$unclosed TRUNCATE TABLE eigos.objects`,
    // Round-3 R2-1: DO LANGUAGE <Sconst> bypasses
    `DO LANGUAGE 'plpgsql' 'BEGIN TRUNCATE TABLE eigos.objects; END;';`,
    `DO LANGUAGE E'plpgsql' 'BEGIN TRUNCATE TABLE eigos.objects; END;';`,
    `DO LANGUAGE $$plpgsql$$ 'BEGIN TRUNCATE TABLE eigos.objects; END;';`,
    `DO LANGUAGE U&'plpgsql' 'BEGIN TRUNCATE TABLE eigos.objects; END;';`,
    `DO LANGUAGE U&'plpgsql' UESCAPE '!' U&'!0042EGIN !0054RUNCATE TABLE eigos.objects; END;' UESCAPE '!';`,
    `SELECT 1; /* comment */ DO LANGUAGE 'plpgsql' 'BEGIN TRUNCATE TABLE eigos.objects; END;';`,
    // Round-3 R2-3: Unicode escape literals U&'...' / u&'...' / UESCAPE / \+000054
    `DO $$ BEGIN EXECUTE U&'\\0054RUNCATE TABLE eigos.objects'; END $$;`,
    `DO $$ BEGIN EXECUTE U&'!0054RUNCATE TABLE eigos.objects' UESCAPE '!'; END $$;`,
    `DO $outer$ BEGIN EXECUTE U&'!0054RUNCATE TABLE eigos.objects' UESCAPE $$!$$; END $outer$;`,
    `DO $$ BEGIN EXECUTE U&'!0054RUNCATE TABLE eigos.objects' UESCAPE U&'\\0021'; END $$;`,
    `DO $$ BEGIN EXECUTE U&'\\+000054RUNCATE TABLE eigos.objects'; END $$;`,
    `CREATE OR REPLACE FUNCTION eigos.evil() RETURNS void LANGUAGE plpgsql AS 'BEGIN EXECUTE U&''\\0054RUNCATE TABLE eigos.objects''; END;';`,
    `CREATE OR REPLACE FUNCTION eigos.evil() RETURNS void LANGUAGE plpgsql AS U&'\\0042EGIN \\0054RUNCATE TABLE eigos.objects; END;';`,
    `SELECT U&'a''b'; TRUNCATE TABLE eigos.objects;`,
    `SELECT U&"a'b"; TRUNCATE TABLE eigos.objects;`,
    `SELECT U&"unclosed TRUNCATE TABLE eigos.objects`,
    `SELECT U&'unclosed TRUNCATE TABLE eigos.objects`,
  ]) {
    assert.throws(
      () => assertOnlineSafeDdl(forbidden),
      /TRUNCATE is forbidden in online migration mode/i,
      `Must reject statement-level TRUNCATE: ${forbidden}`,
    );
  }

  for (const forbiddenDrop of [
    `SELECT E'\\''; DROP TABLE eigos.objects; SELECT E'\\'';`,
    `DO $x$ BEGIN EXECUTE 'DROP TABLE eigos.objects'; END $x$;`,
    `DO $$ BEGIN EXECUTE 'DROP/*comment*/TABLE eigos.objects'; END $$;`,
    `DO $$ BEGIN EXECUTE 'DROP '\n'TABLE eigos.objects'; END $$;`,
    `DO LANGUAGE plpgsql E'BEGIN DROP TABLE eigos.objects; END';`,
    `DO LANGUAGE 'plpgsql' E'BEGIN DROP TABLE eigos.objects; END;';`,
    `DO $$ BEGIN EXECUTE u&'\\0044ROP TABLE eigos.objects'; END $$;`,
    `DO $$ BEGIN EXECUTE U&'DROP\\002F\\002Ac\\002A\\002FTABLE eigos.objects'; END $$;`,
    `CREATE FUNCTION eigos.bad() RETURNS void LANGUAGE plpgsql AS 'BEGIN DROP TABLE eigos.objects; END';`,
  ]) {
    assert.throws(
      () => assertOnlineSafeDdl(forbiddenDrop),
      /DROP TABLE is a contract-phase operation forbidden in online mode/i,
      `Must reject DROP TABLE bypass: ${forbiddenDrop}`,
    );
  }

  // Round-3 R2-2: MAX_LEX_DEPTH must fail closed on 9-level nested DO/EXECUTE blocks
  for (const deepNested of [
    `DO $d1$ BEGIN EXECUTE $d2$ DO $d3$ BEGIN EXECUTE $d4$ DO $d5$ BEGIN EXECUTE $d6$ DO $d7$ BEGIN EXECUTE $d8$ DO $d9$ BEGIN DROP /*c*/ TABLE eigos.objects; END $d9$ $d8$; END $d7$ $d6$; END $d5$ $d4$; END $d3$ $d2$; END $d1$;`,
    `DO $d1$ BEGIN EXECUTE $d2$ DO $d3$ BEGIN EXECUTE $d4$ DO $d5$ BEGIN EXECUTE $d6$ DO $d7$ BEGIN EXECUTE $d8$ DO $d9$ BEGIN EXECUTE E'\\x54RUNCATE TABLE eigos.objects'; END $d9$ $d8$; END $d7$ $d6$; END $d5$ $d4$; END $d3$ $d2$; END $d1$;`,
  ]) {
    assert.throws(
      () => assertOnlineSafeDdl(deepNested),
      /maximum lexical nesting depth/i,
      `Must fail closed on excessive lexical nesting: ${deepNested}`,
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
    DROP TABLE ${s}.pipeline_sync_schedule_deletions;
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
       'pipeline-sync-schedule-deletions',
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
    assert.ok(upgraded.applied.includes('pipeline-sync-schedule-deletions'));
    assert.ok(upgraded.applied.includes('0.20.0-aifde-outbox-and-bundle-provenance'));
    assert.ok(upgraded.applied.includes('0.20.0-ml-model-lifecycle-registry'));
    assert.ok(upgraded.applied.includes('0.20.1-ml-lifecycle-truncate-trigger-rls-grants'));

    await writer.query('COMMIT');
  } finally {
    writer.release();
  }

  // 1. assertOwnerIsolation MUST pass immediately on the non-owner runtime DB role
  await assertOwnerIsolation(rlsDb);
  const receiptPrivileges = await rlsDb.query(
    `SELECT has_table_privilege($1, 'INSERT') AS append, has_table_privilege($1, 'DELETE') AS remove`,
    [`${s}.pipeline_sync_schedule_deletions`],
  );
  assert.deepEqual(receiptPrivileges.rows[0], { append: true, remove: false });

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

test('Item #109.5 — Default maintenance-mode upgradePublicationStorage propagates RLS, FORCE RLS, and non-owner grants before recording migrations', async t => {
  const f = await fixture();
  t.after(() => f.close());
  const s = f.db.schema;

  await installOwnerIsolation(f.db);
  await f.db.query(`ALTER TABLE ${s}.compute_endpoints FORCE ROW LEVEL SECURITY`);
  const { role, rlsDb, cleanup } = await createIsolatedRoleDb(f.db, f.schema);
  t.after(cleanup);

  // Drop PR #77 & PR #78 objects to simulate a pre-PR #77 RLS-enabled DB upgrading via default maintenance mode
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

  // Invoke default maintenance-mode upgradePublicationStorage(db) — identical to `manage-installation upgrade`
  const upgraded = await upgradePublicationStorage(f.db);
  assert.equal(upgraded.freshDatabase, false);

  // 1. assertOwnerIsolation MUST pass immediately on non-owner runtime DB role
  await assertOwnerIsolation(rlsDb);

  // 2. Verify FORCE ROW LEVEL SECURITY propagated to all 4 ML lifecycle tables
  for (const tbl of ['ml_training_runs', 'ml_model_artifacts', 'ml_endpoint_model_bindings', 'ml_prediction_outcomes']) {
    const flags = (await f.db.query<{ rls: boolean; force_rls: boolean }>(
      `SELECT relrowsecurity AS rls, relforcerowsecurity AS force_rls
         FROM pg_class WHERE oid = to_regclass($1)`,
      [`${s}.${tbl}`],
    )).rows[0];
    assert.equal(flags?.rls, true, `${tbl} must have RLS enabled after maintenance upgrade`);
    assert.equal(flags?.force_rls, true, `${tbl} must inherit FORCE ROW LEVEL SECURITY after maintenance upgrade`);
  }

  // 3. Non-owner runtime role MUST execute PgAiFdeApplyOutboxStore cleanly (no 42501 permission denied)
  const outbox = new PgAiFdeApplyOutboxStore(rlsDb);
  const propDigest = sha256('maint-outbox-artifact-v1');
  const rec = await outbox.recordApplied({
    proposalId: 'prop-maint-rls-1',
    artifactDigest: propDigest,
    artifactKind: 'wasm_function',
    appliedBy: 'alice',
    applyResult: { ok: true },
    receiptPayload: { proposalId: 'prop-maint-rls-1', outcome: 'applied' },
  });
  assert.equal(rec.created, true);
  assert.equal((await outbox.summary()).pending, 1);

  // 4. Non-owner runtime role MUST exercise ML tables + identity sequence + immutability trigger without 42501
  const alicePrincipal: Principal = { owner: 'user:maint-alice', scopes: ['ontology:read', 'ontology:write'] };
  const bobPrincipal: Principal = { owner: 'user:maint-bob', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, alicePrincipal.owner, [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
  ]);
  await setGrants(f.db, bobPrincipal.owner, [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
  ]);
  const aliceAccess = await Access.load(rlsDb, alicePrincipal);
  const bobAccess = await Access.load(rlsDb, bobPrincipal);

  const mockServer = await startMockComputeServer();
  t.after(() => mockServer.close());
  const compute = new ComputeRegistry(rlsDb, { allowLocalHttp: true });

  const endpoint = await compute.register(aliceAccess, f.model, {
    name: 'maint_fraud_scorer',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: mockServer.url,
  });
  const run = await compute.registerTrainingRun(aliceAccess, f.model, {
    modelName: 'maint_xgb',
    targetVersion: '1.0.0',
    status: 'running',
  });
  const artifact = await compute.registerModelArtifact(aliceAccess, f.model, {
    artifactDigest: sha256('maint-xgb-weights-v1'),
    modelName: 'maint_xgb',
    modelVersion: '1.0.0',
    artifactKind: 'weights_bundle',
    artifactUri: 's3://models/maint_xgb/1.0.0.bin',
    trainingRunId: run.id,
  });
  const binding = await compute.bindEndpointModel(aliceAccess, f.model, {
    endpointId: endpoint.id,
    artifactDigest: artifact.artifactDigest,
    transition: 'bind',
  });
  assert.ok(binding.binding.sequence >= 1);
  const inv = await compute.invoke(aliceAccess, f.model, { endpointId: endpoint.id, input: { amount: 100 } });
  const outcome = await compute.recordComputeOutcome(aliceAccess, f.model, {
    invocationId: inv.id,
    actualValue: { fraud: false },
    outcomeLabel: 'legit',
  });
  assert.equal(outcome.modelArtifactDigest, artifact.artifactDigest);

  // Tenant RLS isolation holds after maintenance upgrade
  assert.deepEqual(await compute.listTrainingRuns(bobAccess, f.model, {}), []);
  assert.deepEqual(await compute.listModelArtifacts(bobAccess, f.model, {}), []);
  assert.deepEqual(await compute.listEndpointModelBindings(bobAccess, f.model, {}), []);
  assert.deepEqual(await compute.listComputeOutcomes(bobAccess, f.model, {}), []);

  // Immutability trigger blocks TRUNCATE as owner and UPDATE/DELETE as non-owner
  await assert.rejects(() => f.db.query(`TRUNCATE ${s}.ml_model_artifacts CASCADE`), /immutable/i);
  const outboxRoleCanWrite = (await f.db.query<{ ok: boolean }>(
    `SELECT (has_table_privilege($2, to_regclass($1), 'SELECT')
             AND has_table_privilege($2, to_regclass($1), 'INSERT')
             AND has_table_privilege($2, to_regclass($1), 'UPDATE')
             AND has_table_privilege($2, to_regclass($1), 'DELETE')) AS ok`,
    [`${s}.aifde_apply_outbox`, role],
  )).rows[0];
  assert.equal(outboxRoleCanWrite?.ok, true);
});

test('Item #109.6 — Peer grant propagation unions all sourceTables (no shadowing) and supports keyword-bearing role names like "svc-truncate-*"', async t => {
  const f = await fixture();
  t.after(() => f.close());
  const s = f.db.schema;

  await installOwnerIsolation(f.db);

  const suffix = randomUUID().replaceAll('-', '').slice(0, 10);
  const appRole = `foundry_app_${suffix}`;
  const roRole = `audit_ro_${suffix}`;
  const keywordRole = `svc-truncate-${suffix}`;
  const quotedApp = `"${appRole}"`;
  const quotedRo = `"${roRole}"`;
  const quotedKw = `"${keywordRole}"`;

  await f.db.query(`
    CREATE ROLE ${quotedApp} NOLOGIN NOSUPERUSER NOBYPASSRLS;
    CREATE ROLE ${quotedRo} NOLOGIN NOSUPERUSER NOBYPASSRLS;
    CREATE ROLE ${quotedKw} NOLOGIN NOSUPERUSER NOBYPASSRLS;
    GRANT USAGE ON SCHEMA ${s} TO ${quotedApp}, ${quotedRo}, ${quotedKw};
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE ${s}.releases TO ${quotedApp};
    GRANT SELECT ON TABLE ${s}.releases TO ${quotedKw};
    REVOKE ALL ON TABLE ${s}.applied_component_packages FROM ${quotedApp};
    REVOKE ALL ON TABLE ${s}.compute_endpoints FROM ${quotedApp};
    GRANT SELECT ON TABLE ${s}.applied_component_packages TO ${quotedRo};
    GRANT SELECT ON TABLE ${s}.compute_endpoints TO ${quotedRo};
  `);
  t.after(async () => {
    for (const r of [quotedApp, quotedRo, quotedKw]) {
      await f.db.query(`REVOKE ALL ON ALL TABLES IN SCHEMA ${s} FROM ${r}`).catch(() => {});
      await f.db.query(`REVOKE ALL ON ALL SEQUENCES IN SCHEMA ${s} FROM ${r}`).catch(() => {});
      await f.db.query(`REVOKE ALL ON ALL FUNCTIONS IN SCHEMA ${s} FROM ${r}`).catch(() => {});
      await f.db.query(`REVOKE USAGE ON SCHEMA ${s} FROM ${r}`).catch(() => {});
      await f.db.query(`DROP ROLE IF EXISTS ${r}`).catch(() => {});
    }
  });

  // Drop PR #77 & PR #78 tables/functions/migration receipts so online upgrade recreates & propagates grants from scratch
  await f.db.query(`
    DROP TABLE IF EXISTS ${s}.aifde_apply_outbox CASCADE;
    DROP TABLE IF EXISTS ${s}.ml_prediction_outcomes CASCADE;
    DROP TABLE IF EXISTS ${s}.ml_endpoint_model_bindings CASCADE;
    DROP TABLE IF EXISTS ${s}.ml_model_artifacts CASCADE;
    DROP TABLE IF EXISTS ${s}.ml_training_runs CASCADE;
    DROP FUNCTION IF EXISTS ${s}.reject_ml_model_artifact_mutation();
    DELETE FROM ${s}.schema_migrations
     WHERE id IN (
       '0.20.0-aifde-outbox-and-bundle-provenance',
       '0.20.0-ml-model-lifecycle-registry',
       '0.20.1-ml-lifecycle-truncate-trigger-rls-grants'
     );
  `);

  const upgraded = await upgradePublicationStorage(f.db, { mode: 'online', lockTimeoutMs: 500, maxLockAttempts: 3 });
  assert.equal(upgraded.mode, 'online');
  assert.ok(upgraded.applied.includes('0.20.0-aifde-outbox-and-bundle-provenance'));
  assert.ok(upgraded.applied.includes('0.20.1-ml-lifecycle-truncate-trigger-rls-grants'));

  // 1. aifde_apply_outbox MUST receive BOTH foundry_app CRUD (from releases) AND audit_ro SELECT (from applied_component_packages) AND svc-truncate-* SELECT!
  const outboxChecks = (await f.db.query<{
    app_crud: boolean;
    ro_select: boolean;
    ro_write: boolean;
    kw_select: boolean;
  }>(
    `SELECT (has_table_privilege($2, to_regclass($1), 'SELECT')
             AND has_table_privilege($2, to_regclass($1), 'INSERT')
             AND has_table_privilege($2, to_regclass($1), 'UPDATE')
             AND has_table_privilege($2, to_regclass($1), 'DELETE')) AS app_crud,
            has_table_privilege($3, to_regclass($1), 'SELECT') AS ro_select,
            (has_table_privilege($3, to_regclass($1), 'INSERT')
             OR has_table_privilege($3, to_regclass($1), 'UPDATE')
             OR has_table_privilege($3, to_regclass($1), 'DELETE')) AS ro_write,
            has_table_privilege($4, to_regclass($1), 'SELECT') AS kw_select`,
    [`${s}.aifde_apply_outbox`, appRole, roRole, keywordRole],
  )).rows[0];
  assert.equal(outboxChecks?.app_crud, true, 'foundry_app CRUD on releases must NOT be shadowed by audit_ro SELECT on applied_component_packages');
  assert.equal(outboxChecks?.ro_select, true, 'audit_ro SELECT on applied_component_packages must also propagate to aifde_apply_outbox');
  assert.equal(outboxChecks?.ro_write, false, 'audit_ro must NOT receive write privileges it never held');
  assert.equal(outboxChecks?.kw_select, true, 'Role "svc-truncate-*" must receive SELECT without tripping assertOnlineSafeDdl');

  // 2. All 4 ml_* tables MUST receive BOTH foundry_app CRUD (from releases) AND audit_ro SELECT (from compute_endpoints)
  for (const tbl of ['ml_training_runs', 'ml_model_artifacts', 'ml_endpoint_model_bindings', 'ml_prediction_outcomes']) {
    const mlChecks = (await f.db.query<{ app_crud: boolean; ro_select: boolean; kw_select: boolean }>(
      `SELECT (has_table_privilege($2, to_regclass($1), 'SELECT')
               AND has_table_privilege($2, to_regclass($1), 'INSERT')
               AND has_table_privilege($2, to_regclass($1), 'UPDATE')
               AND has_table_privilege($2, to_regclass($1), 'DELETE')) AS app_crud,
              has_table_privilege($3, to_regclass($1), 'SELECT') AS ro_select,
              has_table_privilege($4, to_regclass($1), 'SELECT') AS kw_select`,
      [`${s}.${tbl}`, appRole, roRole, keywordRole],
    )).rows[0];
    assert.equal(mlChecks?.app_crud, true, `foundry_app CRUD must propagate to ${tbl}`);
    assert.equal(mlChecks?.ro_select, true, `audit_ro SELECT must propagate to ${tbl}`);
    assert.equal(mlChecks?.kw_select, true, `svc-truncate-* SELECT must propagate to ${tbl}`);
  }

  // 3. ml_endpoint_model_bindings identity sequence MUST grant USAGE, SELECT to foundry_app (from releases INSERT/UPDATE)
  const seqName = (await f.db.query<{ seq: string }>(
    `SELECT pg_get_serial_sequence($1, 'sequence') AS seq`,
    [`${s}.ml_endpoint_model_bindings`],
  )).rows[0]!.seq;
  const seqChecks = (await f.db.query<{ app_seq: boolean; ro_seq: boolean }>(
    `SELECT (has_sequence_privilege($2, to_regclass($1), 'USAGE')
             AND has_sequence_privilege($2, to_regclass($1), 'SELECT')) AS app_seq,
            has_sequence_privilege($3, to_regclass($1), 'USAGE') AS ro_seq`,
    [seqName, appRole, roRole],
  )).rows[0];
  assert.equal(seqChecks?.app_seq, true, 'foundry_app write privilege on releases must propagate sequence grants');
  assert.equal(seqChecks?.ro_seq, false, 'read-only audit_ro must not receive sequence USAGE');

  // 4. Function EXECUTE propagation under revoked PUBLIC unions ALL peer grantees (foundry_app + audit_ro + svc-truncate-*)
  await f.db.query(`
    REVOKE EXECUTE ON FUNCTION ${s}.reject_ml_model_artifact_mutation() FROM PUBLIC, ${quotedApp}, ${quotedRo}, ${quotedKw};
    DELETE FROM ${s}.schema_migrations WHERE id = '0.20.1-ml-lifecycle-truncate-trigger-rls-grants';
  `);
  await upgradePublicationStorage(f.db, { mode: 'online', lockTimeoutMs: 500, maxLockAttempts: 3 });
  const fnChecks = (await f.db.query<{ app_exec: boolean; ro_exec: boolean; kw_exec: boolean }>(
    `SELECT has_function_privilege($2, to_regprocedure($1), 'EXECUTE') AS app_exec,
            has_function_privilege($3, to_regprocedure($1), 'EXECUTE') AS ro_exec,
            has_function_privilege($4, to_regprocedure($1), 'EXECUTE') AS kw_exec`,
    [`${s}.reject_ml_model_artifact_mutation()`, appRole, roRole, keywordRole],
  )).rows[0];
  assert.equal(fnChecks?.app_exec, true, 'foundry_app must receive EXECUTE via source-table union');
  assert.equal(fnChecks?.ro_exec, true, 'audit_ro must receive EXECUTE via source-table union');
  assert.equal(fnChecks?.kw_exec, true, 'svc-truncate-* must receive EXECUTE via source-table union');
});

test('Item #109.7 — assembleRuntime and createWorker wire ComputeRegistry ComponentSourceSecrets when PIPELINE_SNAPSHOT_DIR is unset and fail closed on invalid config', async t => {
  const f = await fixture();
  t.after(() => f.close());

  const dir = await mkdtemp(join(tmpdir(), 'mdn-pr109-assembly-secrets-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const keyFile = join(dir, 'secrets.key');
  const bundleFile = join(dir, 'secrets.bundle.json');
  const key = randomBytes(32);
  await writeFile(keyFile, key);
  await writeFile(bundleFile, JSON.stringify(sealSourceSecrets({ 'worker-ml-token': 'worker-secret-value-109' }, key)));

  const savedEnv: Record<string, string | undefined> = {};
  const envKeys = [
    'FOUNDRY_PIPELINE_SNAPSHOT_DIR',
    'MDN_FOUNDRY_PIPELINE_SNAPSHOT_DIR',
    'EIGOS_PIPELINE_SNAPSHOT_DIR',
    'FOUNDRY_COMPONENT_SOURCES_FILE',
    'MDN_FOUNDRY_COMPONENT_SOURCES_FILE',
    'EIGOS_COMPONENT_SOURCES_FILE',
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

  const noopDriver = { model: 'test-noop', async run() {} };
  const installedBase = { ...f.capabilities, projectTaskResult: (result: unknown) => result };

  // 1. Half-configured secret env WITHOUT PIPELINE_SNAPSHOT_DIR MUST fail closed in both assembleRuntime and createWorker
  process.env.FOUNDRY_COMPONENT_SOURCE_SECRETS_FILE = bundleFile;
  assert.throws(
    () => assembleRuntime(f.db, f.model.resolvedDocument.functionTypes, new Map(), new Map()),
    /Configure both FOUNDRY_COMPONENT_SOURCE_SECRETS_FILE and FOUNDRY_COMPONENT_SOURCE_SECRETS_KEY_FILE/,
  );
  assert.throws(
    () =>
      createWorker(f.db, f.metadata, installedBase, noopDriver, {
        FOUNDRY_COMPONENT_SOURCE_SECRETS_FILE: bundleFile,
      }),
    /Configure both FOUNDRY_COMPONENT_SOURCE_SECRETS_FILE and FOUNDRY_COMPONENT_SOURCE_SECRETS_KEY_FILE/,
  );

  // 2. Both secret files configured WITHOUT PIPELINE_SNAPSHOT_DIR -> assembleRuntime populates ComputeRegistry secrets
  process.env.FOUNDRY_COMPONENT_SOURCE_SECRETS_KEY_FILE = keyFile;
  const fnDefs = [
    ...f.model.resolvedDocument.functionTypes,
    {
      apiName: 'CallSecretEndpoint',
      description: 'Invoke secretRef-protected compute endpoint',
      parameters: { type: 'object' as const, properties: { endpointId: { type: 'string' as const } }, required: ['endpointId'] },
      returns: { type: 'object' as const },
    },
  ];
  const handlers = new Map<string, FunctionHandler>([
    ['ReadInventory', async () => ({})],
    [
      'CallSecretEndpoint',
      async (input, context) => {
        assert.ok(context.compute, 'FunctionContext.compute must be wired by assembleRuntime');
        return context.compute.invoke({ endpointId: String(input.endpointId), input: { ping: true } });
      },
    ],
  ]);
  const assembled = assembleRuntime(
    f.db,
    fnDefs,
    handlers,
    new Map([['TestInventory', { async assertCurrent() {}, async apply() { throw new Error('Unexpected Source projection'); } }]]),
  );

  const attachedRegistry = (assembled.functions as unknown as {
    computeRegistry?: { secrets?: ComponentSourceSecrets };
  }).computeRegistry;
  assert.ok(attachedRegistry?.secrets instanceof ComponentSourceSecrets, 'assembleRuntime must default ComputeRegistry secrets from env');
  assert.equal(await attachedRegistry.secrets.get('worker-ml-token'), 'worker-secret-value-109');

  // Publish real release containing CallSecretEndpoint and verify live Function invocation reaches ComponentSourceSecrets
  const modelWithFn = await f.metadata.publish(
    { ...f.model.document, version: '2', functionTypes: fnDefs },
    assembled,
    f.publisher,
  );
  const callerPrincipal: Principal = { owner: 'user:worker-caller', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, callerPrincipal.owner, [
    ...businessGrants(modelWithFn),
    { resource: modelWithFn.document.id, permission: 'edit_definition' },
  ]);
  const callerAccess = await Access.load(f.db, callerPrincipal);
  const epMissingRef = await new ComputeRegistry(f.db, {
    dnsLookup: async () => [{ address: '93.184.216.34', family: 4 }],
  }).register(callerAccess, modelWithFn, {
    name: 'worker_secret_probe',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: 'https://ml.example.com/predict',
    secretRef: 'missing-worker-ref',
    boundFunctions: ['CallSecretEndpoint'],
  });
  const objects = new Objects(f.db, modelWithFn, callerAccess);
  await assert.rejects(
    () =>
      assembled.functions.invoke(
        modelWithFn,
        'CallSecretEndpoint',
        { endpointId: epMissingRef.id },
        { principal: callerPrincipal, objects, signal: AbortSignal.timeout(5000) },
      ),
    /Source credential is unavailable/,
    'Function compute bridge must resolve through ComponentSourceSecrets (failing closed on missing ref, NOT missing resolver)',
  );

  // 3. createWorker retains ComponentSourceSecrets from explicit env when PIPELINE_SNAPSHOT_DIR is unset
  delete process.env.FOUNDRY_COMPONENT_SOURCE_SECRETS_FILE;
  delete process.env.FOUNDRY_COMPONENT_SOURCE_SECRETS_KEY_FILE;
  const freshCap = {
    ...assembleRuntime(f.db, f.model.resolvedDocument.functionTypes, new Map(), new Map()),
    projectTaskResult: (result: unknown) => result,
  };
  assert.equal(
    (freshCap.functions as unknown as { computeRegistry?: { secrets?: ComponentSourceSecrets } }).computeRegistry?.secrets,
    undefined,
  );
  createWorker(f.db, f.metadata, freshCap, noopDriver, {
    FOUNDRY_COMPONENT_SOURCE_SECRETS_FILE: bundleFile,
    FOUNDRY_COMPONENT_SOURCE_SECRETS_KEY_FILE: keyFile,
  });
  const workerSecrets = (freshCap.functions as unknown as {
    computeRegistry?: { secrets?: ComponentSourceSecrets };
  }).computeRegistry?.secrets;
  assert.ok(workerSecrets instanceof ComponentSourceSecrets, 'createWorker must retain ComponentSourceSecrets without PIPELINE_SNAPSHOT_DIR');
  assert.equal(await workerSecrets.get('worker-ml-token'), 'worker-secret-value-109');
});

test('Item #109.8 — createIndexConcurrently recovers from mid-flight 55P03 invalid index retries and never returns with indisvalid=false', async t => {
  const f = await fixture();
  t.after(() => f.close());
  const s = f.db.schema;
  const idxName = 'ml_prediction_outcomes_endpoint_idx';
  const idxSpec = {
    name: idxName,
    table: 'ml_prediction_outcomes',
    definition: '(owner, ontology, endpoint_id, observed_at DESC)',
  };

  const readIndex = async () =>
    (await f.db.query<{ indisvalid: boolean }>(
      `SELECT i.indisvalid
         FROM pg_class c
         JOIN pg_namespace n ON n.oid = c.relnamespace
         JOIN pg_index i ON i.indexrelid = c.oid
        WHERE n.nspname = $1 AND c.relname = $2`,
      [f.schema, idxName],
    )).rows[0];

  const countTableBuildLocks = async () =>
    Number(
      (await f.db.query<{ cnt: string }>(
        `SELECT count(*)::text AS cnt
           FROM pg_locks
          WHERE relation = to_regclass($1)
            AND mode = 'ShareUpdateExclusiveLock'
            AND granted`,
        [`${s}.ml_prediction_outcomes`],
      )).rows[0]?.cnt ?? '0',
    );

  // 1. Fail-closed on single-attempt 55P03 leaving an invalid PG 17 index (indisvalid=false)
  await f.db.query(`DROP INDEX IF EXISTS ${s}.${idxName}`);
  const blocker1 = await f.db.pool.connect();
  try {
    await blocker1.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
    await blocker1.query('SELECT pg_current_xact_id()');
    await blocker1.query(`SELECT count(*) FROM ${s}.ml_prediction_outcomes`);

    await assert.rejects(
      () =>
        createIndexConcurrently(f.db, idxSpec, {
          lockTimeoutMs: 100,
          maxLockAttempts: 1,
          retryDelayMs: 20,
        }),
      /invalid \(indisvalid=false\)|could not acquire lock/,
      'createIndexConcurrently must fail closed when lock_timeout aborts Phase 1/2 leaving an invalid index',
    );

    const invalidAfterAttempt1 = await readIndex();
    assert.equal(
      invalidAfterAttempt1?.indisvalid,
      false,
      'Precondition: PG 17 CREATE INDEX CONCURRENTLY timeout must leave an invalid index (indisvalid=false)',
    );
  } finally {
    await blocker1.query('ROLLBACK').catch(() => {});
    blocker1.release();
  }

  // 2. Subsequent call cleanly repairs the pre-existing invalid index to indisvalid=true
  const repairedRes = await createIndexConcurrently(f.db, idxSpec, {
    lockTimeoutMs: 500,
    maxLockAttempts: 3,
    retryDelayMs: 20,
  });
  assert.deepEqual(repairedRes, { created: true, repaired: true });
  assert.equal((await readIndex())?.indisvalid, true);

  // Idempotent no-op when already valid
  const noopRes = await createIndexConcurrently(f.db, idxSpec, {
    lockTimeoutMs: 500,
    maxLockAttempts: 2,
    retryDelayMs: 20,
  });
  assert.deepEqual(noopRes, { created: false, repaired: false });

  // 3. Deterministic in-flight 55P03 retry recovery within a SINGLE createIndexConcurrently call:
  //    Attempt 1 times out on blocker2 leaving indisvalid=false; after Attempt 1 aborts and
  //    releases ShareUpdateExclusiveLock, blocker2 commits and Attempt 2+ MUST drop the invalid
  //    index via DROP INDEX CONCURRENTLY IF EXISTS and rebuild to indisvalid=true (never
  //    silently returning via PG's `IF NOT EXISTS` skip!).
  await f.db.query(`DROP INDEX IF EXISTS ${s}.${idxName}`);
  const blocker2 = await f.db.pool.connect();
  let blocker2Open = false;
  try {
    await blocker2.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
    blocker2Open = true;
    await blocker2.query('SELECT pg_current_xact_id()');
    await blocker2.query(`SELECT count(*) FROM ${s}.ml_prediction_outcomes`);

    const buildPromise = createIndexConcurrently(f.db, idxSpec, {
      lockTimeoutMs: 120,
      maxLockAttempts: 12,
      retryDelayMs: 120,
    });
    let buildSettled = false;
    buildPromise.then(
      () => {
        buildSettled = true;
      },
      () => {
        buildSettled = true;
      },
    );

    // Wait deterministically until Attempt 1 has committed Phase 1 (indisvalid=false) AND
    // aborted on lock_timeout (ShareUpdateExclusiveLock released), then release blocker2.
    const deadline = Date.now() + 5_000;
    let observedInvalidAfterAbort = false;
    while (Date.now() < deadline && !buildSettled) {
      const state = await readIndex();
      if (state && !state.indisvalid && (await countTableBuildLocks()) === 0) {
        observedInvalidAfterAbort = true;
        break;
      }
      await new Promise(resolve => setTimeout(resolve, 15));
    }
    assert.equal(
      observedInvalidAfterAbort,
      true,
      'Deterministic check: Attempt 1 must abort on 55P03 leaving an invalid index before blocker2 releases',
    );

    await blocker2.query('COMMIT');
    blocker2Open = false;

    const retryRes = await buildPromise;
    assert.deepEqual(retryRes, { created: true, repaired: true });
    assert.equal(
      (await readIndex())?.indisvalid,
      true,
      'createIndexConcurrently MUST drop and rebuild any invalid leftover index during 55P03 retries',
    );
  } finally {
    if (blocker2Open) {
      await blocker2.query('ROLLBACK').catch(() => {});
    }
    blocker2.release();
  }

  // 4. Online DDL safety protections remain strict (even when the index already exists as valid)
  await assert.rejects(
    () =>
      createIndexConcurrently(f.db, {
        ...idxSpec,
        definition: `(owner); DROP INDEX ${s}.${idxName}`,
      }),
    /DROP INDEX must use CONCURRENTLY/,
  );
  await assert.rejects(
    () =>
      createIndexConcurrently(f.db, {
        ...idxSpec,
        definition: `(owner); DROP TABLE ${s}.ml_prediction_outcomes`,
      }),
    /DROP TABLE/,
  );
  assert.throws(() => assertOnlineSafeDdl(`DROP INDEX ${s}.${idxName}`), /DROP INDEX must use CONCURRENTLY/);
  assert.doesNotThrow(() => assertOnlineSafeDdl(`DROP INDEX CONCURRENTLY IF EXISTS ${s}.${idxName}`));
});

test('Item #109.9 — recheck a stale invalid catalog observation after an external builder finishes', async t => {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');
  const db = new Database(url, 'eigos_index_recheck_' + randomUUID().replaceAll('-', ''));
  t.after(async () => {
    try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); }
    finally { await db.close(); }
  });
  const spec = { name: 'external_idx', table: 'items', definition: '(id)' };
  await db.query(`CREATE SCHEMA ${db.schema}; CREATE TABLE ${db.schema}.items (id integer)`);
  await db.query(`CREATE INDEX CONCURRENTLY external_idx ON ${db.schema}.items (id)`);
  const oid = async () => (await db.query(`SELECT '${db.schema}.external_idx'::regclass::oid AS id`)).rows[0]!.id;
  const original = await oid();

  // The fast path saw no index. The next statement took its catalog snapshot before
  // the builder committed, but sampled progress after the builder left the view.
  const client = await db.pool.connect();
  const query = client.query.bind(client);
  let injected = false;
  const hook = t.mock.method(client, 'query', async (sql: string, params?: unknown[]) => {
    const result = await query(sql, params);
    if (!injected && sql.includes('pg_stat_progress_create_index')) {
      injected = true;
      result.rows[0].indisvalid = false;
    }
    return result;
  });
  t.mock.method(db, 'query', async () => ({ rows: [] }), { times: 1 });
  t.mock.method(db.pool, 'connect', async () => client, { times: 1 });
  try {
    const result = await createIndexConcurrently(db, spec, { maxLockAttempts: 1 });
    assert.equal(injected, true);
    assert.deepEqual(result, { created: false, repaired: false });
  } finally {
    hook.mock.restore();
  }
  assert.equal(await oid(), original, 'A completed external build must retain its OID');
});

test('Item #109.9 — protect an external index until its catalog update commits or aborts', async () => {
  const url = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  assert.equal(url.hostname, '127.0.0.1');
  assert.equal(url.password, 'synthetic-only');
  // Event triggers are database-wide. Install them only in this test's private database.
  const name = 'eigos_cic_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Client(url.toString());
  await admin.connect();
  try {
    await admin.query(`CREATE DATABASE ${name} TEMPLATE template0`);
    url.pathname = '/' + name;
    const db = new Database(url.toString(), 'eigos_cic');
    const probe = new pg.Client(url.toString());
    const builder = new pg.Client(url.toString());
    try {
      await probe.connect();
      await builder.connect();
      const pid = (await builder.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
      await probe.query(`
        CREATE SCHEMA ${db.schema};
        CREATE TABLE ${db.schema}.items (id integer);
        CREATE SEQUENCE drop_attempts;
        CREATE FUNCTION pause_index() RETURNS event_trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF tg_tag = 'DROP INDEX' THEN
            PERFORM nextval('drop_attempts');
            RAISE EXCEPTION 'Attempted to drop an uncommitted index';
          ELSIF pg_backend_pid() = ${pid} THEN
            PERFORM pg_advisory_xact_lock(14421);
            IF current_setting('test.abort_index', true) = 'yes' THEN
              RAISE EXCEPTION 'Abort final index transaction';
            END IF;
          END IF;
        END; $$;
        CREATE EVENT TRIGGER pause_build ON ddl_command_end WHEN TAG IN ('CREATE INDEX') EXECUTE FUNCTION pause_index();
        CREATE EVENT TRIGGER catch_drop ON ddl_command_start WHEN TAG IN ('DROP INDEX') EXECUTE FUNCTION pause_index();
      `);
      for (const abort of [false, true]) {
        const spec = { name: abort ? 'aborted_idx' : 'committed_idx', table: 'items', definition: '(id)' };
        const state = async () => (await probe.query(`
          SELECT i.indexrelid::text AS oid, i.indisvalid, i.xmax::text AS xmax,
                 EXISTS (SELECT FROM pg_locks WHERE pid=$2 AND locktype='advisory' AND NOT granted) AS paused,
                 EXISTS (SELECT FROM pg_locks WHERE pid=$2 AND transactionid=i.xmax AND granted AND mode='ExclusiveLock') AS writer,
                 EXISTS (SELECT FROM pg_locks WHERE pid=$2 AND relation IN (i.indexrelid, i.indrelid) AND granted) AS locked,
                 EXISTS (SELECT FROM pg_stat_progress_create_index WHERE pid=$2) AS building
            FROM pg_index i WHERE i.indexrelid=to_regclass($1)
        `, [db.schema + '.' + spec.name, pid])).rows[0];
        if (abort) await builder.query("SET test.abort_index = 'yes'");
        await probe.query('SELECT pg_advisory_lock(14421)');
        const build = builder.query(`CREATE INDEX CONCURRENTLY ${spec.name} ON ${db.schema}.items(id)`)
          .then(() => null, (err: Error) => err);
        let observed;
        try {
          const deadline = Date.now() + 5_000;
          while (Date.now() < deadline) {
            observed = await state();
            if (observed?.paused) break;
            await new Promise(resolve => setTimeout(resolve, 15));
          }
          assert.ok(observed?.paused && observed.writer && !observed.indisvalid && !observed.locked && !observed.building);
          await assert.rejects(
            createIndexConcurrently(db, spec, { lockTimeoutMs: 100, maxLockAttempts: 2, retryDelayMs: 15 }),
            /still building \(in_progress=true, indisvalid=false\)/,
          );
          assert.equal((await probe.query('SELECT is_called FROM drop_attempts')).rows[0].is_called, false);
        } finally {
          await probe.query('SELECT pg_advisory_unlock(14421)');
        }
        const error = await build;
        const final = await state();
        assert.equal(final.oid, observed.oid);
        assert.equal(final.indisvalid, !abort);
        if (abort) {
          assert.equal(error?.message, 'Abort final index transaction');
          assert.equal(final.xmax, observed.xmax);
          assert.equal(final.writer, false);
          await probe.query('DROP EVENT TRIGGER catch_drop');
          assert.deepEqual(await createIndexConcurrently(db, spec), { created: true, repaired: true });
          assert.equal((await state()).indisvalid, true);
        } else {
          assert.equal(error, null);
        }
      }
    } finally {
      try { await Promise.all([probe.end(), builder.end(), db.close()]); }
      finally { await admin.query(`DROP DATABASE ${name}`); }
    }
  } finally {
    await admin.end();
  }
});

test('Item #109.9 — concurrent index waiters release their snapshots between bounded lock probes', async t => {
  const url = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  assert.equal(url.hostname, '127.0.0.1');
  assert.equal(url.password, 'synthetic-only');
  const schema = 'eigos_index_wait_' + randomUUID().replaceAll('-', '');
  url.searchParams.set('application_name', schema);
  const db = new Database(url.toString(), schema);
  t.after(async () => {
    try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); }
    finally { await db.close(); }
  });
  const spec = { name: 'items_idx', table: 'items', definition: '(id)' };
  await db.query(`CREATE SCHEMA ${db.schema}; CREATE TABLE ${db.schema}.items (id integer)`);
  const holder = await db.pool.connect();
  const key = db.lockKey('concurrent_index', schema, spec.name);
  try {
    await holder.query('SELECT pg_advisory_lock(hashtextextended($1, 0))', [key]);
    await assert.rejects(createIndexConcurrently(db, spec, {
      maxLockAttempts: 1, lockTimeoutMs: 75, retryDelayMs: 20,
    }), /missing after 1 attempts/);

    const pending = createIndexConcurrently(db, spec, {
      maxLockAttempts: 1, lockTimeoutMs: 3_000, retryDelayMs: 50,
    });
    let observed = false;
    try {
      const deadline = performance.now() + 2_000;
      while (performance.now() < deadline) {
        const rows = (await holder.query(
          `SELECT state, backend_xmin, wait_event FROM pg_stat_activity
            WHERE application_name=$1 AND pid<>pg_backend_pid() AND query LIKE '%advisory_lock(%'`,
          [schema],
        )).rows;
        assert.ok(!rows.some(r => r.wait_event === 'advisory'), 'Advisory waits can pin the snapshot needed by the builder');
        if (rows.some(r => r.state === 'idle' && r.backend_xmin === null)) {
          observed = true;
          break;
        }
        await new Promise(resolve => setTimeout(resolve, 10));
      }
    } finally {
      await holder.query('SELECT pg_advisory_unlock(hashtextextended($1, 0))', [key]);
      assert.deepEqual(await pending, { created: true, repaired: false });
    }
    assert.ok(observed, 'Expected an idle waiter without an open snapshot');
    assert.equal((await holder.query('SELECT pg_try_advisory_lock(hashtextextended($1, 0)) AS ok', [key])).rows[0].ok, true);
  } finally {
    holder.release(true);
  }
});

test('Item #109.9 — discard the session when a granted index lock loses its reply', async t => {
  const url = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  assert.equal(url.hostname, '127.0.0.1');
  assert.equal(url.password, 'synthetic-only');
  const schema = 'eigos_index_lost_' + randomUUID().replaceAll('-', '');
  const db = new Database(url.toString(), schema);
  t.after(() => db.close());
  const spec = { name: 'items_idx', table: 'items', definition: '(id)' };
  const client = await db.pool.connect();
  const query = client.query.bind(client);
  const pid = (await query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
  t.mock.method(db, 'query', async () => ({ rows: [] }), { times: 1 });
  t.mock.method(db.pool, 'connect', async () => client, { times: 1 });
  t.mock.method(client, 'query', async (sql: string, params?: unknown[]) => {
    const result = await query(sql, params);
    if (sql.includes('pg_try_advisory_lock')) {
      assert.equal(result.rows[0].acquired, true);
      throw new Error('lost lock reply');
    }
    return result;
  });
  await assert.rejects(createIndexConcurrently(db, spec), /lost lock reply/);
  const next = await db.pool.connect();
  try {
    assert.notEqual((await next.query('SELECT pg_backend_pid() AS pid')).rows[0].pid, pid);
    await next.query("SET lock_timeout = '1s'");
    await next.query('SELECT pg_advisory_lock(hashtextextended($1, 0))', [db.lockKey('concurrent_index', schema, spec.name)]);
  } finally {
    next.release(true);
  }
});

test('Item #109.9 — createIndexConcurrently serializes concurrent builders, preserves external active builds, and rejects cross-table collisions', async t => {
  const f = await fixture();
  t.after(() => f.close());
  const s = f.db.schema;
  const idxName = 'ml_prediction_outcomes_endpoint_idx';
  const idxSpec = {
    name: idxName,
    table: 'ml_prediction_outcomes',
    definition: '(owner, ontology, endpoint_id, observed_at DESC)',
  };

  const readIndexMeta = async (name = idxName) =>
    (await f.db.query<{ oid: string; indisvalid: boolean; in_progress: boolean; table_name: string }>(
      `SELECT c.oid::text AS oid,
              i.indisvalid,
              t.relname AS table_name,
              EXISTS (
                SELECT 1
                  FROM pg_stat_progress_create_index p
                 WHERE p.index_relid = c.oid
              ) AS in_progress
         FROM pg_class c
         JOIN pg_namespace n ON n.oid = c.relnamespace
         JOIN pg_index i ON i.indexrelid = c.oid
         JOIN pg_class t ON t.oid = i.indrelid
        WHERE n.nspname = $1 AND c.relname = $2`,
      [f.schema, name.toLowerCase()],
    )).rows[0];

  const waitForInProgress = async (name = idxName): Promise<{ oid: string; indisvalid: boolean; in_progress: boolean; table_name: string }> => {
    const deadline = Date.now() + 5_000;
    while (Date.now() < deadline) {
      const meta = await readIndexMeta(name);
      if (meta && !meta.indisvalid && meta.in_progress) {
        return meta;
      }
      await new Promise(resolve => setTimeout(resolve, 15));
    }
    throw new Error(`Timed out waiting for ${name} to enter pg_stat_progress_create_index`);
  };

  // 1. Session A & Session C joining while Session B is actively in pg_stat_progress_create_index:
  //    MUST NOT throw XX000 / 40P01, MUST NOT drop or replace Session B's OID, and all callers converge.
  await f.db.query(`DROP INDEX IF EXISTS ${s}.${idxName}`);
  const blocker1 = await f.db.pool.connect();
  let blocker1Open = false;
  try {
    await blocker1.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
    blocker1Open = true;
    await blocker1.query('SELECT pg_current_xact_id()');
    await blocker1.query(`SELECT count(*) FROM ${s}.ml_prediction_outcomes`);

    const sessionB = createIndexConcurrently(f.db, idxSpec, {
      lockTimeoutMs: 5_000,
      maxLockAttempts: 3,
      retryDelayMs: 40,
    });
    const inFlightB = await waitForInProgress();

    // Session A polls within its lockTimeoutMs. Session C exhausts its first budget and retries.
    const sessionA = createIndexConcurrently(f.db, idxSpec, {
      lockTimeoutMs: 5_000,
      maxLockAttempts: 3,
      retryDelayMs: 40,
    });
    const sessionC = createIndexConcurrently(f.db, idxSpec, {
      lockTimeoutMs: 120,
      maxLockAttempts: 12,
      retryDelayMs: 40,
    });

    // Allow at least one full advisory-lock probe budget for Session C.
    await new Promise(resolve => setTimeout(resolve, 220));
    const stillB = await readIndexMeta();
    assert.equal(stillB?.oid, inFlightB.oid, 'Concurrent waiters must NOT drop or replace Session B OID while building');
    assert.equal(stillB?.in_progress, true);

    await blocker1.query('COMMIT');
    blocker1Open = false;

    const [resB, resA, resC] = await Promise.all([sessionB, sessionA, sessionC]);
    assert.deepEqual(resB, { created: true, repaired: false });
    assert.deepEqual(resA, { created: false, repaired: false });
    assert.deepEqual(resC, { created: false, repaired: false });

    const finalB = await readIndexMeta();
    assert.equal(finalB?.indisvalid, true);
    assert.equal(finalB?.oid, inFlightB.oid, 'Session B OID must remain intact after concurrent callers converge');
  } finally {
    if (blocker1Open) {
      await blocker1.query('ROLLBACK').catch(() => {});
    }
    blocker1.release();
  }

  // 2. Parallel Promise.all burst starting at the exact same tick converges cleanly with exactly one builder
  await f.db.query(`DROP INDEX IF EXISTS ${s}.${idxName}`);
  const burstResults = await Promise.all(
    Array.from({ length: 4 }, () =>
      createIndexConcurrently(f.db, idxSpec, {
        lockTimeoutMs: 2_000,
        maxLockAttempts: 5,
        retryDelayMs: 40,
      }),
    ),
  );
  assert.equal(burstResults.filter(r => r.created).length, 1, 'Exactly one concurrent caller should create the index');
  assert.equal(burstResults.filter(r => r.repaired).length, 0, 'No caller should falsely repair a healthy concurrent build');
  assert.equal((await readIndexMeta())?.indisvalid, true);

  // 3. External active CREATE INDEX CONCURRENTLY (without Foundry advisory lock, visible in pg_stat_progress_create_index)
  //    is NEVER dropped by createIndexConcurrently — both on retry exhaustion and on convergence!
  await f.db.query(`DROP INDEX IF EXISTS ${s}.${idxName}`);
  const blocker2 = await f.db.pool.connect();
  const externalClient = await f.db.pool.connect();
  let blocker2Open = false;
  let externalBuild: Promise<unknown> | undefined;
  try {
    await blocker2.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
    blocker2Open = true;
    await blocker2.query('SELECT pg_current_xact_id()');
    await blocker2.query(`SELECT count(*) FROM ${s}.ml_prediction_outcomes`);

    externalBuild = externalClient.query(
      `CREATE INDEX CONCURRENTLY ${idxName} ON ${s}.ml_prediction_outcomes (owner, ontology, endpoint_id, observed_at DESC)`,
    );
    const inFlightExt = await waitForInProgress();

    // 3a. Short retry exhaustion fails closed with Conflict without disturbing the external build
    await assert.rejects(
      () =>
        createIndexConcurrently(f.db, idxSpec, {
          lockTimeoutMs: 100,
          maxLockAttempts: 2,
          retryDelayMs: 30,
        }),
      /still building \(in_progress=true, indisvalid=false\)/,
      'Must fail closed on retry exhaustion without dropping an active external build',
    );
    const stillExt = await readIndexMeta();
    assert.equal(stillExt?.oid, inFlightExt.oid, 'External builder OID must not be dropped on retry exhaustion');
    assert.equal(stillExt?.in_progress, true);

    // Progress can disappear before the builder commits. Hide only the progress
    // rows on the waiter, keeping the real pg_index snapshot and relation locks.
    const waiter = await f.db.pool.connect();
    const query = waiter.query.bind(waiter);
    let gaps = 0;
    let drops = 0;
    const hook = t.mock.method(waiter, 'query', async (sql: string, params?: unknown[]) => {
      if (/^DROP INDEX CONCURRENTLY/.test(sql)) {
        drops++;
        throw new Error('Attempted to drop an active external index');
      }
      if (sql.includes('FROM pg_stat_progress_create_index p')) {
        gaps++;
        sql = sql.replace('FROM pg_stat_progress_create_index p', 'FROM (SELECT * FROM pg_stat_progress_create_index WHERE false) p');
      }
      return query(sql, params);
    });
    t.mock.method(f.db, 'query', (sql: string, params?: unknown[]) => waiter.query(sql, params), { times: 1 });
    t.mock.method(f.db.pool, 'connect', async () => waiter, { times: 1 });
    try {
      await assert.rejects(
        createIndexConcurrently(f.db, idxSpec, { lockTimeoutMs: 100, maxLockAttempts: 2, retryDelayMs: 15 }),
        /still building \(in_progress=true, indisvalid=false\)/,
      );
      assert.ok(gaps >= 2, 'The waiter must observe a persistent gap in builder progress');
      assert.equal(drops, 0);
    } finally {
      hook.mock.restore();
    }

    // 3b. Waiting caller backs off cleanly until external build commits, preserving external OID
    const waiterPromise = createIndexConcurrently(f.db, idxSpec, {
      lockTimeoutMs: 500,
      maxLockAttempts: 15,
      retryDelayMs: 40,
    });
    await new Promise(resolve => setTimeout(resolve, 90));
    await blocker2.query('COMMIT');
    blocker2Open = false;

    const [, waiterRes] = await Promise.all([externalBuild, waiterPromise]);
    assert.deepEqual(waiterRes, { created: false, repaired: false });
    const finalExt = await readIndexMeta();
    assert.equal(finalExt?.indisvalid, true);
    assert.equal(finalExt?.oid, inFlightExt.oid, 'External builder OID must remain intact after convergence');
  } finally {
    if (blocker2Open) {
      await blocker2.query('ROLLBACK').catch(() => {});
    }
    blocker2.release();
    await externalBuild?.catch(() => {});
    externalClient.release();
  }

  // 3c. Cross-role non-superuser table-owner vs external superuser/DBA CREATE INDEX CONCURRENTLY:
  //     PG 17 masks pg_stat_progress_create_index.index_relid to NULL for the non-superuser table owner;
  //     the pg_locks fallback MUST still detect in_progress=true, avoid 40P01 deadlocks, preserve the
  //     superuser build's OID untouched, and converge cleanly to indisvalid=true.
  const crossRole = `eigos_idx_owner_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const crossPassword = 'idx-owner-secret-password';
  const crossTable = 'ml_cross_role_idx_tbl';
  const crossIdxName = 'ml_cross_role_active_idx';
  await f.db.query(`CREATE ROLE "${crossRole}" LOGIN PASSWORD '${crossPassword}' NOSUPERUSER NOBYPASSRLS`);
  await f.db.query(`GRANT USAGE, CREATE ON SCHEMA ${s} TO "${crossRole}"`);
  await f.db.query(`CREATE TABLE ${s}.${crossTable} (id integer NOT NULL, tag text NOT NULL)`);
  await f.db.query(`ALTER TABLE ${s}.${crossTable} OWNER TO "${crossRole}"`);
  const crossUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  crossUrl.username = crossRole;
  crossUrl.password = crossPassword;
  const ownerDb = new Database(crossUrl.toString(), f.schema, f.db.runtimeId, undefined, false);
  t.after(async () => {
    await ownerDb.close().catch(() => {});
    await f.db.query(`DROP TABLE IF EXISTS ${s}.${crossTable}`).catch(() => {});
    await f.db.query(`REVOKE ALL ON SCHEMA ${s} FROM "${crossRole}"`).catch(() => {});
    await f.db.query(`DROP ROLE IF EXISTS "${crossRole}"`).catch(() => {});
  });

  const blocker3 = await f.db.pool.connect();
  const superClient = await f.db.pool.connect();
  let blocker3Open = false;
  let superBuild: Promise<unknown> | undefined;
  try {
    await blocker3.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
    blocker3Open = true;
    await blocker3.query('SELECT pg_current_xact_id()');
    await blocker3.query(`SELECT count(*) FROM ${s}.${crossTable}`);

    superBuild = superClient.query(
      `CREATE INDEX CONCURRENTLY ${crossIdxName} ON ${s}.${crossTable} (tag)`,
    );
    const inFlightSuper = await waitForInProgress(crossIdxName);

    // Prove PG 17 masks index_relid to NULL for the non-superuser table owner
    const maskedProgress = (await ownerDb.query<{ index_relid: string | null }>(
      `SELECT index_relid::text AS index_relid
         FROM pg_stat_progress_create_index
        WHERE datname = current_database()`,
    )).rows;
    assert.ok(
      maskedProgress.some(r => r.index_relid === null),
      'Precondition: PG 17 must mask superuser pg_stat_progress_create_index.index_relid to NULL for non-superuser role',
    );

    // Retry exhaustion detects in_progress=true via pg_locks fallback without dropping or deadlocking
    await assert.rejects(
      () =>
        createIndexConcurrently(
          ownerDb,
          { name: crossIdxName, table: crossTable, definition: '(tag)' },
          { lockTimeoutMs: 100, maxLockAttempts: 2, retryDelayMs: 30 },
        ),
      /still building \(in_progress=true, indisvalid=false\)/,
      'Non-superuser table owner must detect superuser active build via pg_locks fallback',
    );
    const stillSuper = await readIndexMeta(crossIdxName);
    assert.equal(stillSuper?.oid, inFlightSuper.oid, 'Superuser external build OID must not be dropped');
    assert.equal(stillSuper?.in_progress, true);

    // Waiting non-superuser caller converges cleanly once superuser build commits
    const ownerWaiter = createIndexConcurrently(
      ownerDb,
      { name: crossIdxName, table: crossTable, definition: '(tag)' },
      { lockTimeoutMs: 500, maxLockAttempts: 15, retryDelayMs: 40 },
    );
    await new Promise(resolve => setTimeout(resolve, 90));
    await blocker3.query('COMMIT');
    blocker3Open = false;

    const [, ownerWaiterRes] = await Promise.all([superBuild, ownerWaiter]);
    assert.deepEqual(ownerWaiterRes, { created: false, repaired: false });
    const finalSuper = await readIndexMeta(crossIdxName);
    assert.equal(finalSuper?.indisvalid, true);
    assert.equal(finalSuper?.oid, inFlightSuper.oid, 'Superuser external build OID must remain intact after convergence');
  } finally {
    if (blocker3Open) {
      await blocker3.query('ROLLBACK').catch(() => {});
    }
    blocker3.release();
    await superBuild?.catch(() => {});
    superClient.release();
  }

  // 4. Cross-table index name collision in the same schema fails closed with Conflict on Attempt 1
  const collisionName = 'ml_cross_table_collision_idx';
  await f.db.query(`CREATE INDEX ${collisionName} ON ${s}.ml_training_runs (owner, ontology)`);
  t.after(async () => {
    await f.db.query(`DROP INDEX IF EXISTS ${s}.${collisionName}`).catch(() => {});
  });
  await assert.rejects(
    () =>
      createIndexConcurrently(
        f.db,
        {
          name: collisionName,
          table: 'ml_prediction_outcomes',
          definition: '(owner, ontology)',
        },
        { lockTimeoutMs: 500, maxLockAttempts: 5, retryDelayMs: 200 },
      ),
    /already exists on table "ml_training_runs" \(expected "ml_prediction_outcomes"\)/,
    'Same-name index on a different table in the same schema must fail closed with Conflict',
  );
  const untouchedCollision = await readIndexMeta(collisionName);
  assert.equal(untouchedCollision?.indisvalid, true);
  assert.equal(untouchedCollision?.table_name, 'ml_training_runs');

  // 5. Verify zero leaked session-level advisory locks remain for this test's index lock keys
  //    (scoped to our keys so parallel test files sharing the DB under --test-concurrency=2 never interfere)
  const trackedLockKeys = [
    f.db.lockKey('concurrent_index', f.schema, idxName.toLowerCase()),
    ownerDb.lockKey('concurrent_index', f.schema, crossIdxName.toLowerCase()),
    f.db.lockKey('concurrent_index', f.schema, collisionName.toLowerCase()),
  ];
  const heldAdvisoryLocks = Number(
    (await f.db.query<{ cnt: string }>(
      `SELECT count(*)::text AS cnt
         FROM pg_locks l
         CROSS JOIN unnest($1::text[]) AS k(lock_key)
        WHERE l.locktype = 'advisory'
          AND l.objsubid = 1
          AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
          AND l.classid = ((hashtextextended(k.lock_key, 0) >> 32) & x'ffffffff'::bigint)::oid
          AND l.objid = (hashtextextended(k.lock_key, 0) & x'ffffffff'::bigint)::oid`,
      [trackedLockKeys],
    )).rows[0]?.cnt ?? '0',
  );
  assert.equal(heldAdvisoryLocks, 0, 'createIndexConcurrently must never leak session advisory locks to pooled connections');
});

test('Query usage receipts upgrade on existing owner-isolated installations with runtime privileges', async t => {
  const f = await fixture();
  const s = f.db.schema;
  await installOwnerIsolation(f.db);
  const { rlsDb, cleanup } = await createIsolatedRoleDb(f.db, f.schema);
  t.after(async () => { try { await cleanup(); } finally { await f.close(); } });

  for (const mode of ['online', 'maintenance'] as const) {
    await f.db.query(`DROP TABLE ${s}.query_usage_v1;
      DELETE FROM ${s}.schema_migrations WHERE id='query-usage-v1'`);
    await upgradePublicationStorage(f.db, { mode });
    await assertOwnerIsolation(rlsDb);
    const result = await rlsDb.query(`SELECT has_table_privilege($1,'DELETE') AS remove`, [s + '.query_usage_v1']);
    assert.equal(result.rows[0]?.remove, false);

    const task = (await f.db.query<Task>(`INSERT INTO ${s}.tasks
      (id,owner,request_id,input_digest,input,release,scopes,ontology,state,token,lease_until)
      VALUES ($1,$2,$1::uuid::text,'test','{}',$3,'[]',$4,'working',$5,now()+interval '1 minute') RETURNING *`,
      [randomUUID(), f.access.actorOwner, f.model.release, f.model.document.id, randomUUID()])).rows[0];
    assert.ok(task);
    const worker = randomUUID();
    await measureQueryUsage(rlsDb, task, worker, f.access, f.model, { type: 'TestRecord' }, async () => []);
    const receipts = await rlsDb.withOwner(f.access.actorOwner, () =>
      rlsDb.query(`SELECT task_id,worker_run_id,measured->>'outcome' AS outcome FROM ${s}.query_usage_v1`));
    assert.deepEqual(receipts.rows, [{ task_id: task.id, worker_run_id: worker, outcome: 'returned' }]);
    assert.equal(await rlsDb.withOwner('actor-b', async () =>
      (await rlsDb.query(`SELECT 1 FROM ${s}.query_usage_v1`)).rowCount), 0);
    const again = await upgradePublicationStorage(f.db, { mode: 'online' });
    assert.ok(again.skipped.includes('query-usage-v1'));
  }
});
