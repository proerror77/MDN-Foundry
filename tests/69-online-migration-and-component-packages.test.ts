import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { CandidateBundles } from '../packages/runtime/candidate-bundles.js';
import type { ComponentFunctions } from '../packages/runtime/component-functions.js';
import {
  ComponentPackageApplier,
  createFunctionPackageManifest,
  createOverlayPackageManifest,
  listAppliedComponentPackages,
  verifyFunctionPackageManifest,
  verifyOverlayPackageManifest,
} from '../packages/runtime/component-packages.js';
import { Metadata } from '../packages/runtime/metadata.js';
import {
  applySchemaMigrations,
  assertOnlineSafeDdl,
  assessReleaseMigrationMode,
  createIndexConcurrently,
  ensureCheckConstraintOnline,
  ensureColumnOnline,
  listAppliedSchemaMigrations,
  runLockSafeDdl,
} from '../packages/runtime/online-migration.js';
import { installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import { fixture } from './platform-fixture.js';

function sampleOntology(version: string, extra?: { optionalNote?: boolean; dropCode?: boolean; sourcePath?: string }): OntologyDocument {
  const props: OntologyDocument['objectTypes'][number]['properties'] = {
    id: { description: 'Order ID', schema: { type: 'string', minLength: 1 }, required: true },
    ...(extra?.dropCode ? {} : { code: { description: 'Order code', schema: { type: 'string', minLength: 1 }, required: true } }),
    ...(extra?.optionalNote ? { note: { description: 'Optional note', schema: { type: 'string' }, required: false } } : {}),
  };
  return {
    id: 'OnlineOps',
    version,
    objectTypes: [
      {
        apiName: 'Order',
        displayName: 'Order',
        description: 'Online migration test order',
        primaryKey: 'id',
        titleProperty: extra?.dropCode ? 'id' : 'code',
        properties: props,
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    functionTypes: [
      {
        apiName: 'ReadOrders',
        description: 'Read orders feed',
        parameters: { type: 'object', properties: {}, additionalProperties: false },
        returns: { type: 'array', items: { type: 'object' } },
      },
    ],
    actionTypes: [],
    dataSources: [
      {
        apiName: 'OrdersFeed',
        objectType: 'Order',
        function: 'ReadOrders',
        properties: {
          id: 'id',
          ...(extra?.dropCode ? {} : { code: extra?.sourcePath ?? 'code' }),
        },
      },
    ],
  };
}

const emptyBindings = {
  functions: new Map([['ReadOrders', async () => []]]),
  effects: new Map(),
  describe: () => ({ functions: { ReadOrders: 'v1' }, sources: {} }),
};

test('online-migration: static DDL guard, release mode assessment, concurrent lock safety, and online Metadata publish', async t => {
  // 1. Static DDL guardrails
  assert.doesNotThrow(() => assertOnlineSafeDdl('CREATE TABLE IF NOT EXISTS eigos.foo (id uuid PRIMARY KEY)'));
  assert.doesNotThrow(() => assertOnlineSafeDdl('ALTER TABLE eigos.foo ADD COLUMN IF NOT EXISTS note text'));
  assert.doesNotThrow(() => assertOnlineSafeDdl('CREATE INDEX CONCURRENTLY IF NOT EXISTS foo_idx ON eigos.foo(id)'));
  assert.doesNotThrow(() => assertOnlineSafeDdl('ALTER TABLE eigos.foo ADD CONSTRAINT c1 CHECK (id IS NOT NULL) NOT VALID'));
  assert.doesNotThrow(() => assertOnlineSafeDdl('ALTER TABLE eigos.foo VALIDATE CONSTRAINT c1'));

  for (const unsafe of [
    'LOCK TABLE eigos.objects IN ACCESS EXCLUSIVE MODE',
    'DROP TABLE eigos.objects',
    'ALTER TABLE eigos.objects DROP COLUMN properties',
    'ALTER TABLE eigos.objects ALTER COLUMN id TYPE bigint',
    'ALTER TABLE eigos.objects ALTER COLUMN id SET NOT NULL',
    'CREATE INDEX foo_idx ON eigos.objects(id)',
    'ALTER TABLE eigos.objects ADD CONSTRAINT c1 CHECK (id <> \'\')',
    'TRUNCATE TABLE eigos.objects',
  ]) {
    assert.throws(() => assertOnlineSafeDdl(unsafe), /online|maintenance|CONCURRENTLY|NOT VALID/, `Must reject: ${unsafe}`);
  }

  // 2. Release migration mode auto-assessment
  const v1Model = new Ontology(sampleOntology('1'));
  const v2Additive = new Ontology(sampleOntology('2', { optionalNote: true }));
  const v3Breaking = new Ontology(sampleOntology('3', { dropCode: true }));

  const onlineAssess = assessReleaseMigrationMode({
    baseline: v1Model,
    candidate: v2Additive,
    pendingMigrations: [{ id: 'm1', phase: 'expand', onlineSafe: true }],
  });
  assert.equal(onlineAssess.mode, 'online');
  assert.equal(onlineAssess.reversible, true);
  assert.equal(onlineAssess.inPlaceProjection, true);
  assert.deepEqual(onlineAssess.reasons, []);

  const breakingAssess = assessReleaseMigrationMode({
    baseline: v1Model,
    candidate: v3Breaking,
  });
  assert.equal(breakingAssess.mode, 'maintenance');
  assert.equal(breakingAssess.reversible, false);
  assert.equal(breakingAssess.inPlaceProjection, false);

  const contractAssess = assessReleaseMigrationMode({
    baseline: v1Model,
    candidate: v2Additive,
    pendingMigrations: [{ id: 'm2', phase: 'contract', onlineSafe: false }],
  });
  assert.equal(contractAssess.mode, 'maintenance');
  assert.equal(contractAssess.reversible, false);

  // 3. Live PostgreSQL concurrency proof: active ROW EXCLUSIVE writer transaction MUST NOT block
  //    upgradePublicationStorage(online) or installOwnerIsolation(online), while conflicting lock fails closed!
  const f = await fixture();
  t.after(() => f.close());

  await setGrants(f.db, 'publisher', [
    { resource: 'PlatformFixture', permission: 'manage_definition' },
    { resource: 'OnlineOps', permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, 'OnlineOps');
  const publishedV1 = await metadata.publish(sampleOntology('1'), emptyBindings, f.publisher);

  // Match a v0.16 database that predates durable projection-disposition receipts.
  await f.db.query(`ALTER TABLE ${f.db.schema}.index_transactions DROP COLUMN applied_to_projection, DROP COLUMN retry_at`);
  // First install RLS in maintenance mode (baseline state of a live cluster)
  const initialRls = await installOwnerIsolation(f.db);
  assert.ok(initialRls.tables.length >= 38);

  // Hold an open concurrent writer transaction on `objects` (ROW EXCLUSIVE lock)
  const writerClient = await f.db.pool.connect();
  try {
    await writerClient.query('BEGIN');
    await writerClient.query(
      `INSERT INTO ${f.db.schema}.objects (projection, owner, type, id, revision, properties)
       VALUES ($1, 'user:concurrent', 'Order', 'ord-lock-1', 1, '{"id":"ord-lock-1","code":"C1"}'::jsonb)`,
      [publishedV1.projection],
    );

    // Online storage upgrade & online RLS check MUST complete without waiting on writerClient!
    const storageResult = await upgradePublicationStorage(f.db, { mode: 'online', lockTimeoutMs: 250, maxLockAttempts: 2 });
    assert.equal(storageResult.mode, 'online');
    await f.db.query(`SELECT applied_to_projection, retry_at FROM ${f.db.schema}.index_transactions LIMIT 0`);

    const onlineRls = await installOwnerIsolation(f.db, { mode: 'online', lockTimeoutMs: 250, maxLockAttempts: 2 });
    assert.deepEqual(onlineRls.updatedTables, [], 'Already-configured RLS tables must be skipped with zero locks');

    // Verify lock-bounded DDL fails closed with Conflict when a genuine conflicting lock is held on `objects`
    await assert.rejects(
      () =>
        runLockSafeDdl(f.db, `ALTER TABLE ${f.db.schema}.objects ADD COLUMN IF NOT EXISTS _online_probe_col text`, {
          lockTimeoutMs: 100,
          maxLockAttempts: 2,
          retryDelayMs: 20,
        }),
      /could not acquire lock/,
      'Conflicting online DDL must fail closed on lock_timeout instead of stalling live writers',
    );

    await writerClient.query('COMMIT');
  } finally {
    writerClient.release();
  }

  // Concurrent index creation, idempotent column/check helpers, and contract rejection under online mode
  const colRes = await ensureColumnOnline(f.db, {
    table: 'applied_component_packages',
    column: 'version',
    definition: 'text',
  });
  assert.equal(colRes.added, false);

  const idxRes = await createIndexConcurrently(f.db, {
    name: 'applied_component_history_lookup',
    table: 'applied_component_history',
    definition: '(ontology, kind, product, sequence DESC)',
  });
  assert.equal(idxRes.created, false);

  const chkRes = await ensureCheckConstraintOnline(f.db, {
    table: 'data_connections',
    constraint: 'data_connections_kind_check',
    checkExpression: `kind IN ('file_csv', 'file_parquet', 'postgres_readonly', 'http_json')`,
    matchSubstring: 'http_json',
  });
  assert.equal(chkRes.updated, false);

  await assert.rejects(
    () =>
      applySchemaMigrations(
        f.db,
        [
          {
            id: 'contract-drop-old',
            phase: 'contract',
            description: 'Destructive drop',
            onlineSafe: false,
            async apply() {},
          },
        ],
        { mode: 'online' },
      ),
    /require maintenance mode/,
  );

  const appliedList = await listAppliedSchemaMigrations(f.db);
  assert.ok(appliedList.some(m => m.id === '0.13.0-applied-component-packages'));

  // 4. Online Metadata.publish migrates queued 'submitted' tasks to the new release, while still protecting
  //    in-flight 'working' tasks from hitting Historical-Actions-are-read-only mid-execution!
  const submittedTaskId = randomUUID();
  await f.db.query(
    `INSERT INTO ${f.db.schema}.tasks (id, owner, ontology, release, state, request_id, input_digest, scopes, input)
     VALUES ($1, 'user:concurrent', 'OnlineOps', $2, 'submitted', $3, $4, '[]'::jsonb, '{}'::jsonb)`,
    [submittedTaskId, publishedV1.release, `req-${submittedTaskId}`, '0'.repeat(64)],
  );

  // Maintenance publish rejects due to queued submitted task
  await assert.rejects(
    () => metadata.publish(sampleOntology('2', { optionalNote: true }), emptyBindings, f.publisher),
    /unfinished tasks/,
  );

  // Online publish succeeds in-place AND migrates the queued submitted task to v2's release!
  const publishedV2 = await metadata.publish(
    sampleOntology('2', { optionalNote: true }),
    emptyBindings,
    f.publisher,
    undefined,
    { online: true },
  );
  assert.equal(publishedV2.projection, publishedV1.projection, 'Online publish must reuse active projection');
  assert.equal(publishedV2.document.version, '2');
  const migratedRow = (await f.db.query<{ release: string }>(`SELECT release FROM ${f.db.schema}.tasks WHERE id=$1`, [submittedTaskId])).rows[0]!;
  assert.equal(migratedRow.release, publishedV2.release, 'Queued submitted task must advance to the newly activated release');

  // Active 'working' task still blocks online publish until drained
  const workingTaskId = randomUUID();
  await f.db.query(
    `INSERT INTO ${f.db.schema}.tasks (id, owner, ontology, release, state, request_id, input_digest, scopes, input)
     VALUES ($1, 'user:concurrent', 'OnlineOps', $2, 'working', $3, $4, '[]'::jsonb, '{}'::jsonb)`,
    [workingTaskId, publishedV2.release, `req-${workingTaskId}`, '0'.repeat(64)],
  );
  await assert.rejects(
    () => metadata.publish(sampleOntology('2.1', { optionalNote: true }), emptyBindings, f.publisher, undefined, { online: true }),
    /unfinished tasks/,
  );
  await f.db.query(`UPDATE ${f.db.schema}.tasks SET state='completed' WHERE id=$1`, [workingTaskId]);

  // Breaking change MUST fail closed in online mode!
  await assert.rejects(
    () => metadata.publish(sampleOntology('3', { dropCode: true }), emptyBindings, f.publisher, undefined, { online: true }),
    /in-place compatible projection/,
  );

  // 5. Resumable ensureCheckConstraintOnline when a leftover _next staging constraint exists
  await f.db.query(`CREATE TABLE ${f.db.schema}._chk_resume_test (id int PRIMARY KEY, kind text)`);
  await f.db.query(`ALTER TABLE ${f.db.schema}._chk_resume_test ADD CONSTRAINT _chk_kind CHECK (kind IN ('a'))`);
  await f.db.query(`ALTER TABLE ${f.db.schema}._chk_resume_test ADD CONSTRAINT _chk_kind_next CHECK (kind IN ('a','b')) NOT VALID`);
  const resumed = await ensureCheckConstraintOnline(f.db, {
    table: '_chk_resume_test',
    constraint: '_chk_kind',
    checkExpression: `kind IN ('a','b')`,
    matchSubstring: `'b'`,
  });
  assert.equal(resumed.updated, true);
  await f.db.query(`INSERT INTO ${f.db.schema}._chk_resume_test VALUES (1, 'b')`);
});

test('component-packages: hot-apply independent WASM Function (mdn-function-v1) and Customer Overlay (mdn-overlay-v1) online + instant rollback', async t => {
  const f = await fixture();
  t.after(() => f.close());

  const owner = 'user:comp-admin';
  await setGrants(f.db, 'publisher', [
    { resource: 'PlatformFixture', permission: 'manage_definition' },
    { resource: 'OnlineOps', permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, 'OnlineOps');
  const v1 = await metadata.publish(sampleOntology('1'), emptyBindings, f.publisher);

  await setGrants(f.db, owner, [
    ...businessGrants(v1),
    { resource: 'OnlineOps', permission: 'view_definition' },
    { resource: 'OnlineOps', permission: 'edit_definition' },
    { resource: 'OnlineOps', permission: 'manage_definition' },
  ]);
  const access = await Access.load(f.db, {
    owner,
    scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write'],
  });

  // 1. Build & verify mdn-function-v1 manifest
  const wasmBytes = Buffer.from('\0asm\x01\x00\x00\x00test-component-v1');
  const wasmSha256 = createHash('sha256').update(wasmBytes).digest('hex');
  const fnManifest = createFunctionPackageManifest({
    product: 'onlineops-fn-pricing',
    version: '1.0.0',
    ontology: 'OnlineOps',
    wasmFile: 'pricing.wasm',
    wasmSha256,
    functions: [
      {
        apiName: 'ScoreOrder',
        description: 'Score an order in WASM',
        version: '1.0.0',
        parameters: { type: 'object', properties: { amount: { type: 'number' } }, required: ['amount'], additionalProperties: false },
        returns: { type: 'object', properties: { score: { type: 'number' } }, required: ['score'], additionalProperties: false },
        limits: { fuel: 50_000_000, memoryMb: 32, deadlineMs: 2000 },
      },
    ],
    compatibility: { foundry: '>=0.13.0 <1.0.0', apollo: '>=0.4.0 <1.0.0' },
  });
  assert.equal(verifyFunctionPackageManifest(fnManifest).packageDigest, fnManifest.packageDigest);
  assert.throws(
    () => verifyFunctionPackageManifest({ ...fnManifest, version: '9.9.9' }),
    /packageDigest does not match/,
  );

  // Mock ComponentFunctions uploader to verify upload() is called & persisted in function_artifacts
  const uploadedShas: string[] = [];
  const mockComponentFunctions = {
    async upload(component: Buffer) {
      const sha = createHash('sha256').update(component).digest('hex');
      uploadedShas.push(sha);
      await f.db.query(
        `INSERT INTO ${f.db.schema}.function_artifacts(sha256, bytes, size, world, uploaded_by)
         VALUES ($1, $2, $3, 'eigos:function/handler@0.2.0', $4) ON CONFLICT (sha256) DO NOTHING`,
        [sha, component, component.length, owner],
      );
      return { sha256: sha, size: component.length, world: 'eigos:function/handler@0.2.0' };
    },
  } as unknown as ComponentFunctions;

  const applier = new ComponentPackageApplier(f.db, { componentFunctions: mockComponentFunctions });

  // Verify tampered WASM bytes are rejected
  await assert.rejects(
    () => applier.applyFunctionPackage(metadata, emptyBindings, access, { manifest: fnManifest, wasmBytes: Buffer.from('tampered') }),
    /SHA-256 mismatch/,
  );

  // Hot-apply WASM function while a queued submitted task exists (migrated to new release automatically)
  const queuedTaskId = randomUUID();
  await f.db.query(
    `INSERT INTO ${f.db.schema}.tasks (id, owner, ontology, release, state, request_id, input_digest, scopes, input)
     VALUES ($1, $2, 'OnlineOps', $3, 'submitted', $4, $5, '[]'::jsonb, '{}'::jsonb)`,
    [queuedTaskId, owner, v1.release, `req-${queuedTaskId}`, '0'.repeat(64)],
  );

  const fnReceipt = await applier.applyFunctionPackage(metadata, emptyBindings, access, {
    manifest: fnManifest,
    wasmBytes,
    archiveDigest: createHash('sha256').update('fn-archive-1').digest('hex'),
  });
  assert.equal(fnReceipt.kind, 'function');
  assert.equal(fnReceipt.inPlace, true);
  assert.equal(fnReceipt.projection, v1.projection);
  assert.equal(fnReceipt.previousRelease, v1.release);
  assert.deepEqual(uploadedShas, [wasmSha256]);

  const afterFn = await metadata.active('OnlineOps');
  const scoreFn = afterFn.document.functionTypes.find(fn => fn.apiName === 'ScoreOrder');
  assert.equal(scoreFn?.implementation?.kind === 'component' ? scoreFn.implementation.sha256 : undefined, wasmSha256);
  assert.equal(scoreFn?.version, '1.0.0');

  // 2. Build & hot-apply mdn-overlay-v1 customer overlay online
  const overlayManifest = createOverlayPackageManifest({
    product: 'onlineops-overlay-acme',
    version: '1.0.1',
    solutionId: 'onlineops',
    ontology: 'OnlineOps',
    overlay: {
      format: 'mdn-solution-overlay-v1',
      customerId: 'acme',
      parameters: { region: 'ap-northeast-1' },
      dataConnections: [],
      datasourcePropertyOverrides: { OrdersFeed: { code: 'acme_order_code' } },
      pipelineInputOverrides: {},
      extraRequiredPolicies: [],
    },
    compatibility: { foundry: '>=0.13.0 <1.0.0', apollo: '>=0.4.0 <1.0.0' },
  });
  assert.equal(verifyOverlayPackageManifest(overlayManifest).packageDigest, overlayManifest.packageDigest);

  const overlayReceipt = await applier.applyOverlayPackage(metadata, emptyBindings, access, {
    manifest: overlayManifest,
    archiveDigest: createHash('sha256').update('overlay-archive-1').digest('hex'),
  });
  assert.equal(overlayReceipt.kind, 'overlay');
  assert.equal(overlayReceipt.inPlace, true);
  assert.equal(overlayReceipt.projection, v1.projection);
  assert.equal(overlayReceipt.previousRelease, fnReceipt.release);

  const afterOverlay = await metadata.active('OnlineOps');
  assert.equal(afterOverlay.document.dataSources?.[0]?.properties.code, 'acme_order_code');

  // Verify applied component registry lists both components
  const applied = await listAppliedComponentPackages(f.db, 'OnlineOps');
  assert.equal(applied.length, 2);
  assert.ok(applied.some(c => c.kind === 'function' && c.product === 'onlineops-fn-pricing'));
  assert.ok(applied.some(c => c.kind === 'overlay' && c.product === 'onlineops-overlay-acme'));

  // 2b. Unsupported pipelineInputOverrides must be rejected fail-closed
  const unsupportedOverlay = createOverlayPackageManifest({
    product: 'onlineops-overlay-bad',
    version: '1.0.0',
    solutionId: 'onlineops',
    ontology: 'OnlineOps',
    overlay: {
      format: 'mdn-solution-overlay-v1',
      customerId: 'acme',
      parameters: {},
      dataConnections: [],
      datasourcePropertyOverrides: {},
      pipelineInputOverrides: { raw: { connectionNames: { src: 'conn-a' }, columnMappings: {} } },
      extraRequiredPolicies: [],
    },
    compatibility: { foundry: '>=0.13.0 <1.0.0' },
  });
  await assert.rejects(
    () => applier.applyOverlayPackage(metadata, emptyBindings, access, { manifest: unsupportedOverlay }),
    /do not support pipelineInputOverrides/,
  );

  // 2c. Idempotent reapply of Overlay preserves rollback baseline!
  const idempotentRes = await applier.applyOverlayPackage(metadata, emptyBindings, access, { manifest: overlayManifest });
  assert.equal(idempotentRes.idempotent, true);
  assert.equal(idempotentRes.previousRelease, fnReceipt.release, 'Idempotent reapply must preserve original previousRelease');

  // 3. Isolated per-component rollback: rolling back Function A MUST preserve intervening Overlay B!
  const rbFnReceipt = await applier.rollbackComponentPackage(metadata, emptyBindings, access, {
    ontology: 'OnlineOps',
    kind: 'function',
    product: 'onlineops-fn-pricing',
  });
  assert.equal(rbFnReceipt.inPlace, true);
  assert.equal(rbFnReceipt.projection, v1.projection);
  const afterFnRollback = await metadata.active('OnlineOps');
  assert.ok(!afterFnRollback.document.functionTypes.some(fn => fn.apiName === 'ScoreOrder'), 'Function A must be removed');
  assert.equal(
    afterFnRollback.document.dataSources?.[0]?.properties.code,
    'acme_order_code',
    'Intervening Overlay B must remain intact after rolling back Function A',
  );

  // Now roll back Overlay B as well (baseline preserved even after idempotent reapply!)
  await applier.rollbackComponentPackage(metadata, emptyBindings, access, {
    ontology: 'OnlineOps',
    kind: 'overlay',
    product: 'onlineops-overlay-acme',
  });
  const afterBothRollback = await metadata.active('OnlineOps');
  assert.equal(afterBothRollback.document.dataSources?.[0]?.properties.code, 'code');
  assert.equal((await listAppliedComponentPackages(f.db, 'OnlineOps')).length, 0);

  // 4. Overlay with extraRequiredPolicies arms D2 gate; subsequent hot-apply uses two-phase prepare -> evaluate -> activatePreparedComponent!
  const gatedOverlay = createOverlayPackageManifest({
    product: 'onlineops-overlay-acme',
    version: '1.0.2',
    solutionId: 'onlineops',
    ontology: 'OnlineOps',
    overlay: {
      format: 'mdn-solution-overlay-v1',
      customerId: 'acme',
      parameters: { region: 'ap-northeast-1' },
      dataConnections: [],
      datasourcePropertyOverrides: { OrdersFeed: { code: 'acme_v2_code' } },
      pipelineInputOverrides: {},
      extraRequiredPolicies: [{ policy: 'acme_signoff', evaluatorKind: 'human_signoff' }],
    },
    compatibility: { foundry: '>=0.13.0 <1.0.0', apollo: '>=0.4.0 <1.0.0' },
  });
  await applier.applyOverlayPackage(metadata, emptyBindings, access, { manifest: gatedOverlay });
  const bundles = new CandidateBundles(f.db);
  const activeGated = await metadata.active('OnlineOps');
  const policy = await bundles.getPolicy(access, activeGated);
  assert.ok(policy.some(p => p.policy === 'acme_signoff'));

  // Two-phase hot-apply through the armed D2 bundle evaluation gate:
  const preparedFn = await applier.prepareFunctionPackage(metadata, emptyBindings, access, {
    manifest: fnManifest,
    wasmBytes,
  });
  const preparedModel = await metadata.get(preparedFn.preparedRelease);
  const bundle = await bundles.create(access, preparedModel, {
    name: 'fn-pricing-v1',
    ontologyRelease: preparedFn.preparedRelease,
  });
  await bundles.recordEvaluation(access, preparedModel, {
    bundleDigest: bundle.bundleDigest,
    policy: 'acme_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'approved', passed: true }],
  });
  const activatedGated = await applier.activatePreparedComponent(metadata, emptyBindings, access, preparedFn, {
    expectedBundleDigest: bundle.bundleDigest,
  });
  assert.equal(activatedGated.release, preparedFn.preparedRelease);
  assert.ok((await metadata.active('OnlineOps')).document.functionTypes.some(fn => fn.apiName === 'ScoreOrder'));
});

test('online expansion preserves historical Scenario approvals without granting them a decision binding', async t => {
  const f = await fixture();
  t.after(() => f.close());
  const { db, model, access } = f;
  const approvals = `${db.schema}.scenario_approvals`;
  const migration = 'scenario-approval-decision-id-v1';
  const upgrade = () => upgradePublicationStorage(db, { mode: 'online' });
  const { id } = await new Scenarios(db).create(access, model, { requestId: 'prior-review', name: 'Prior review' });
  await upgrade();
  await db.query(`DELETE FROM ${db.schema}.schema_migrations WHERE id=$1`, [migration]);
  await db.query(`ALTER TABLE ${approvals} DROP COLUMN decision_id, DROP COLUMN decision_verify_by`);
  await db.query(`INSERT INTO ${approvals} (scenario_id,owner,revision,reviewer,snapshot,decision)
    VALUES ($1,$2,1,'alice','first','approved'), ($1,$2,1,'bob','second','rejected')`, [id, access.actorOwner]);
  const read = async () => (await db.query(`SELECT * FROM ${approvals} ORDER BY reviewer`)).rows;
  const before = await read();

  assert.deepEqual((await upgrade()).applied, [migration]);
  const migrated = before.map(row => ({ ...row, decision_id: null, decision_verify_by: null }));
  assert.deepEqual(await read(), migrated);
  const index = await db.query(`SELECT indisvalid, indisunique, pg_get_expr(indpred, indrelid) AS predicate
    FROM pg_index WHERE indexrelid=$1::regclass AND indrelid=$2::regclass`,
    [`${db.schema}.scenario_approvals_decision_id`, approvals]);
  assert.deepEqual(index.rows, [{ indisvalid: true, indisunique: true, predicate: '(decision_id IS NOT NULL)' }]);
  const bind = (reviewer: string) => db.query(`UPDATE ${approvals} SET decision_id='same-id', decision_verify_by=approved_at+interval '1 hour' WHERE reviewer=$1`, [reviewer]);
  await bind('alice');
  await assert.rejects(bind('bob'), { code: '23505' });
  assert.deepEqual((await upgrade()).applied, []);
  assert.deepEqual(await read(), [
    { ...migrated[0], decision_id: 'same-id', decision_verify_by: new Date(before[0]!.approved_at.getTime() + 3_600_000) },
    migrated[1],
  ]);
});

test('Evolve online expansion preserves unpinned runs and isolates monitor data without enabling schedules', async t => {
  const f = await fixture();
  const { db, model } = f;
  const s = db.schema;
  const role = 'evolve_' + randomUUID().replaceAll('-', '');
  t.after(async () => {
    try {
      await db.query(`DROP OWNED BY ${role}; DROP ROLE ${role}`);
    } finally { await f.close(); }
  });
  await db.query(`CREATE ROLE ${role} NOLOGIN NOSUPERUSER NOBYPASSRLS`);
  await installOwnerIsolation(db);
  const upgrade = () => upgradePublicationStorage(db, { mode: 'online', lockTimeoutMs: 150, maxLockAttempts: 1 });
  const migration = 'evolve-publication-monitoring-v1';
  await upgrade();
  assert.deepEqual((await upgrade()).applied, []);

  // Return to the schema just before this expand step, including a live old-format admission and branch.
  await db.query(`
    DELETE FROM ${s}.schema_migrations WHERE id='${migration}';
    DROP TABLE ${s}.workflow_monitor_schedule, ${s}.workflow_outcomes, ${s}.workflow_monitor_reports, ${s}.workflow_monitor_alerts;
    ALTER TABLE ${s}.workflow_runs DROP COLUMN publication_generation;
    ALTER TABLE ${s}.ontology_branches DROP COLUMN evolve_run_id, DROP COLUMN evolve_binding,
      DROP COLUMN evolve_actor, DROP COLUMN evolve_requester;
    ALTER TABLE ${s}.workflow_trial_receipts FORCE ROW LEVEL SECURITY;
    GRANT USAGE ON SCHEMA ${s} TO ${role};
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE ${s}.workflow_runs TO ${role}`);
  const run = randomUUID(), branch = randomUUID();
  const admit = `INSERT INTO ${s}.workflow_runs (id,owner,ontology,release,request_id,digest,body,object_ref,scopes)
    VALUES ($1,'alice','PlatformFixture',$2,$3,'original','{}','{}','[]')`;
  await db.query(admit, [run, model.release, 'before']);
  await db.query(`INSERT INTO ${s}.ontology_branches (id,ontology,name,author,base_release,body)
    VALUES ($1,'PlatformFixture','original','alice',$2,'{}')`, [branch, model.release]);

  await db.transaction(async client => {
    await db.query(`SELECT * FROM ${s}.workflow_runs FOR UPDATE`, [], client);
    await assert.rejects(upgrade(), /could not acquire lock/);
  });
  // An incomplete owner-isolation installation must never give a runtime role access to unguarded rows.
  await db.query(`ALTER FUNCTION ${s}.rls_can_write_scope(text) RENAME TO unavailable_write_scope`);
  await assert.rejects(upgrade(), /Cannot establish owner isolation/);
  assert.equal((await db.query(`SELECT 1 FROM ${s}.schema_migrations WHERE id=$1`, [migration])).rowCount, 0);
  assert.equal((await db.query(`SELECT has_table_privilege($1,$2,'SELECT') AS allowed`,
    [role, `${s}.workflow_outcomes`])).rows[0]?.allowed, false);
  await db.query(`ALTER FUNCTION ${s}.unavailable_write_scope(text) RENAME TO rls_can_write_scope`);
  assert.deepEqual((await upgrade()).applied, [migration]);
  assert.deepEqual((await upgrade()).applied, []);
  assert.deepEqual((await installOwnerIsolation(db, { mode: 'online' })).updatedTables, []);
  await db.query(admit, [randomUUID(), model.release, 'after']);
  assert.deepEqual((await db.query(`SELECT digest,publication_generation FROM ${s}.workflow_runs ORDER BY request_id`)).rows,
    Array(2).fill({ digest: 'original', publication_generation: null }));
  assert.deepEqual((await db.query(`SELECT name,evolve_run_id,evolve_actor,evolve_requester,evolve_binding
    FROM ${s}.ontology_branches WHERE id=$1`, [branch])).rows[0],
  { name: 'original', evolve_run_id: null, evolve_actor: null, evolve_requester: null, evolve_binding: null });
  assert.equal((await db.query(`SELECT * FROM ${s}.workflow_monitor_schedule`)).rowCount, 0);
  const indexes = (await db.query(`SELECT c.relname, i.indisunique FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
    WHERE i.indisvalid AND i.indpred IS NOT NULL AND c.relnamespace=$1::regnamespace
      AND c.relname IN ('workflow_runs_publication','ontology_branch_evolve_run','workflow_monitor_due') ORDER BY c.relname`, [s])).rows;
  assert.deepEqual(indexes.map(i => [i.relname, i.indisunique]), [
    ['ontology_branch_evolve_run', true], ['workflow_monitor_due', false], ['workflow_runs_publication', false],
  ]);
  await db.transaction(async client => {
    await db.query(`SET LOCAL ROLE ${role}`, [], client);
    await client.query("SET LOCAL eigos.owner = 'alice'");
    await db.query(`INSERT INTO ${s}.workflow_outcomes (owner,ontology,run_id,accepted,reviewer)
      VALUES ('alice','PlatformFixture',$1,true,'alice')`, [run], client);
    await db.query(`INSERT INTO ${s}.workflow_monitor_reports (owner,ontology,workflow_id,generation,report)
      VALUES ('alice','PlatformFixture',$1,1,'{}')`, [run], client);
    await db.query(`INSERT INTO ${s}.workflow_monitor_alerts (owner,ontology,workflow_id,generation,reason)
      VALUES ('alice','PlatformFixture',$1,1,'example')`, [run], client);
    for (const [owner, expected] of [['alice', 1], ['bob', 0]] as const) {
      await client.query("SELECT set_config('eigos.owner',$1,true)", [owner]);
      for (const table of ['workflow_outcomes','workflow_monitor_alerts','workflow_monitor_reports'])
        assert.equal((await db.query(`SELECT * FROM ${s}.${table}`, [], client)).rowCount, expected);
    }
  });
});
