import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  Conflict,
  InvalidInput,
  LimitExceededError,
  NotFound,
  PermissionDenied,
} from '../packages/core/identity.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { DataHealthEngine } from '../packages/runtime/data-health.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import {
  DATASET_TABLES,
  Datasets,
  initializeDatasets,
} from '../packages/runtime/datasets.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { PipelineSyncScheduler } from '../packages/runtime/pipeline-sync.js';
import { Lineage, Pipelines } from '../packages/runtime/pipelines.js';
import { bumpSecurityEpoch } from '../packages/runtime/security.js';

async function grantMarkings(db: Database, subject: string, markings: string[]) {
  for (const name of markings) {
    await db.query(
      `INSERT INTO ${db.schema}.security_memberships (subject, kind, name) VALUES ($1, 'marking', $2) ON CONFLICT DO NOTHING`,
      [subject, name],
    );
  }
  await bumpSecurityEpoch(db);
}

const testOntology: OntologyDocument = {
  id: 'DatasetsDagFixture',
  version: '1',
  objectTypes: [
    {
      apiName: 'ClassifiedSummary',
      displayName: 'Classified Summary',
      description: 'Summary object with dynamic row classification',
      primaryKey: 'id',
      titleProperty: 'label',
      classificationProperty: 'dataClassification',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        label: { description: 'Label', schema: { type: 'string' }, required: true },
        totalAmount: { description: 'Total Amount', schema: { type: 'number' }, required: false },
        rankVal: { description: 'Rank', schema: { type: 'number' }, required: false },
        dataClassification: {
          description: 'Row classification',
          required: false,
          schema: {
            type: 'object',
            properties: {
              sensitivity: { type: 'string' },
              compartments: { type: 'array', items: { type: 'string' } },
            },
            required: ['sensitivity'],
          },
        },
      },
      interfaces: {},
    },
    {
      apiName: 'PlainSummary',
      displayName: 'Plain Summary',
      description: 'Object without classification property',
      primaryKey: 'id',
      titleProperty: 'label',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        label: { description: 'Label', schema: { type: 'string' }, required: true },
        amount: { description: 'Amount', schema: { type: 'number' }, required: false },
        extra: { description: 'Extra', schema: { type: 'string' }, required: false },
      },
      interfaces: {},
    },
  ],
  interfaceTypes: [],
  linkTypes: [],
  actionTypes: [],
  functionTypes: [
    {
      apiName: 'ReadSummaryFeed',
      description: 'Synthetic summary feed',
      parameters: { type: 'object' },
      returns: { type: 'object' },
      source: 'SummarySource',
    },
  ],
  dataSources: [
    {
      apiName: 'ClassifiedSummaryFeed',
      objectType: 'ClassifiedSummary',
      function: 'ReadSummaryFeed',
      properties: {
        id: 'id',
        label: 'label',
        totalAmount: 'totalAmount',
        rankVal: 'rankVal',
        dataClassification: 'dataClassification',
      },
    },
    {
      apiName: 'PlainSummaryFeed',
      objectType: 'PlainSummary',
      function: 'ReadSummaryFeed',
      properties: {
        id: 'id',
        label: 'label',
        amount: 'amount',
        extra: 'extra',
      },
    },
  ],
};

async function drainIndexing(indexing: Indexing): Promise<number> {
  let processed = 0;
  while (await indexing.runOne()) processed += 1;
  return processed;
}

async function createEnv(owner = 'ds-owner-a', extraOwners: string[] = []) {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.ok(url, 'EIGOS_TEST_DATABASE_URL must be set');
  const schema = 'eigos_dsdag_' + randomUUID().replaceAll('-', '').slice(0, 16);
  const snapshotStorageRoot = mkdtempSync(join(tmpdir(), 'foundry-dsdag-'));
  const db = new Database(url, schema);

  const close = async () => {
    try {
      await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`);
    } finally {
      await db.close();
      rmSync(snapshotStorageRoot, { recursive: true, force: true });
    }
  };

  try {
    await initializeDatabase(db);
    await initializeDatasets(db);
    const metadata = new Metadata(db, testOntology.id);
    const capabilities = assembleRuntime(
      db,
      testOntology.functionTypes,
      new Map([['ReadSummaryFeed', async () => ({})]]),
      new Map([
        ['ClassifiedSummaryFeed', { async assertCurrent() {}, async apply() { throw new Error('Unexpected Source projection'); } }],
        ['PlainSummaryFeed', { async assertCurrent() {}, async apply() { throw new Error('Unexpected Source projection'); } }],
      ]),
    );
    await setGrants(db, 'publisher', [{ resource: testOntology.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: ['ontology:read', 'ontology:write'] });
    const model = await metadata.publish(testOntology, capabilities, publisher);

    const allOwners = [owner, ...extraOwners];
    for (const o of allOwners) {
      await setGrants(db, o, [
        ...businessGrants(model),
        { resource: testOntology.id, permission: 'edit_definition' },
        { resource: `${testOntology.id}/datasource/ClassifiedSummaryFeed`, permission: 'ingest_source' },
        { resource: `${testOntology.id}/datasource/PlainSummaryFeed`, permission: 'ingest_source' },
      ]);
    }
    const access = await Access.load(db, { owner, scopes: ['ontology:read', 'ontology:write'] });
    return { url, schema, db, metadata, model, access, snapshotStorageRoot, close };
  } catch (error) {
    await close();
    throw error;
  }
}

test('144.1: First-class Versioned Datasets lifecycle — CRUD, SNAPSHOT/APPEND/UPDATE/DELETE, open+abort, time-travel asOfTransactionId, files', async t => {
  const env = await createEnv();
  t.after(() => env.close());

  // Idempotent initialization check
  await initializeDatasets(env.db);

  const datasets = new Datasets(env.db);
  await datasets.ensureInitialized();

  const ds = await datasets.createDataset(env.access, env.model, {
    name: 'orders-ledger',
    description: 'Core versioned orders ledger',
    schema: {
      columns: [
        { name: 'id', type: 'string', nullable: false },
        { name: 'amount', type: 'number', nullable: false },
        { name: 'status', type: 'string', nullable: true },
      ],
    },
    primaryKey: ['id'],
  });
  assert.equal(ds.name, 'orders-ledger');
  assert.equal(ds.defaultBranch, 'master');
  assert.deepEqual(ds.primaryKey, ['id']);
  assert.equal(ds.classification.sensitivity, 'INTERNAL');

  // Duplicate dataset name fails with Conflict
  await assert.rejects(
    () => datasets.createDataset(env.access, env.model, { name: 'orders-ledger' }),
    Conflict,
  );

  // getDataset accepts both bare string and { datasetId }
  const fetchedById = await datasets.getDataset(env.access, env.model, ds.id);
  const fetchedByObj = await datasets.getDataset(env.access, env.model, { datasetId: ds.id });
  assert.equal(fetchedById.id, ds.id);
  assert.equal(fetchedByObj.schemaDigest, ds.schemaDigest);

  // listDatasets & listBranches
  const listed = await datasets.listDatasets(env.access, env.model);
  assert.equal(listed.items.length, 1);
  assert.equal(listed.items[0]!.id, ds.id);

  const branches = await datasets.listBranches(env.access, env.model, ds.id);
  assert.equal(branches.items.length, 1);
  assert.equal(branches.items[0]!.name, 'master');
  assert.equal(branches.items[0]!.headTransactionId, null);

  // Open transaction + abort transitions open -> aborted without advancing head
  const openToAbort = await datasets.openTransaction(env.access, env.model, {
    datasetId: ds.id,
    kind: 'SNAPSHOT',
  });
  assert.equal(openToAbort.state, 'open');
  const abortedTx = await datasets.abortTransaction(env.access, env.model, openToAbort.id);
  assert.equal(abortedTx.state, 'aborted');

  const emptyView = await datasets.readBranchView(env.access, env.model, { datasetId: ds.id });
  assert.equal(emptyView.totalRows, 0);
  assert.equal(emptyView.headTransactionId, null);

  // Open transaction + commit SNAPSHOT with rows + file artifact
  const openTx1 = await datasets.openTransaction(env.access, env.model, {
    datasetId: ds.id,
    kind: 'SNAPSHOT',
  });
  const tx1 = await datasets.commitTransaction(env.access, env.model, {
    datasetId: ds.id,
    transactionId: openTx1.id,
    rows: [
      { id: 'O-1', amount: 100, status: 'open' },
      { id: 'O-2', amount: 250.5, status: 'open' },
    ],
    files: [
      { logicalPath: 'part-000.json', contentType: 'application/json', contentText: '{"batch":1}' },
    ],
  });
  assert.equal(tx1.state, 'committed');
  assert.equal(tx1.kind, 'SNAPSHOT');
  assert.equal(tx1.rowCount, 2);
  assert.ok(tx1.byteSize > 0);
  assert.ok(tx1.contentDigest.length === 64);

  // Aborting an already-committed transaction fails with Conflict
  await assert.rejects(() => datasets.abortTransaction(env.access, env.model, tx1.id), Conflict);

  // One-shot APPEND
  const tx2 = await datasets.commitTransaction(env.access, env.model, {
    datasetId: ds.id,
    kind: 'APPEND',
    rows: [{ id: 'O-3', amount: 75, status: 'pending' }],
    files: [
      { logicalPath: 'part-001.json', contentType: 'application/json', contentText: '{"batch":2}' },
    ],
  });
  assert.equal(tx2.parentTransactionId, tx1.id);

  // One-shot UPDATE (modifies O-1 in place, inserts O-4)
  const tx3 = await datasets.commitTransaction(env.access, env.model, {
    datasetId: ds.id,
    kind: 'UPDATE',
    rows: [
      { id: 'O-1', amount: 120, status: 'paid' },
      { id: 'O-4', amount: 50, status: 'open' },
    ],
  });
  assert.equal(tx3.parentTransactionId, tx2.id);

  // One-shot DELETE (removes O-2)
  const tx4 = await datasets.commitTransaction(env.access, env.model, {
    datasetId: ds.id,
    kind: 'DELETE',
    deleteKeys: ['O-2'],
  });
  assert.equal(tx4.parentTransactionId, tx3.id);

  // Current head view reflects SNAPSHOT + APPEND + UPDATE + DELETE
  const headView = await datasets.readBranchView(env.access, env.model, { datasetId: ds.id });
  assert.equal(headView.headTransactionId, tx4.id);
  assert.equal(headView.totalRows, 3);
  assert.deepEqual(
    headView.rows.map(r => [r.id, r.amount, r.status]),
    [
      ['O-1', 120, 'paid'],
      ['O-3', 75, 'pending'],
      ['O-4', 50, 'open'],
    ],
  );
  assert.equal(headView.files.length, 2);

  // Pagination & previewRows
  const paged = await datasets.readBranchView(env.access, env.model, {
    datasetId: ds.id,
    offset: 1,
    limit: 1,
  });
  assert.equal(paged.totalRows, 3);
  assert.equal(paged.rows.length, 1);
  assert.equal(paged.rows[0]!.id, 'O-3');

  const preview = await datasets.previewRows(env.access, env.model, { datasetId: ds.id, limit: 2 });
  assert.equal(preview.totalRows, 3);
  assert.equal(preview.rows.length, 2);

  // Time travel via asOfTransactionId
  const asOf1 = await datasets.readBranchView(env.access, env.model, {
    datasetId: ds.id,
    asOfTransactionId: tx1.id,
  });
  assert.equal(asOf1.totalRows, 2);
  assert.equal(asOf1.rows[0]!.amount, 100);
  assert.equal(asOf1.files.length, 1);

  const asOf3 = await datasets.readBranchView(env.access, env.model, {
    datasetId: ds.id,
    asOfTransactionId: tx3.id,
  });
  assert.equal(asOf3.totalRows, 4);

  // New SNAPSHOT resets state (stops chain walk at most recent SNAPSHOT)
  const tx5 = await datasets.commitTransaction(env.access, env.model, {
    datasetId: ds.id,
    kind: 'SNAPSHOT',
    rows: [{ id: 'O-99', amount: 999, status: 'fresh' }],
  });
  const resetView = await datasets.readBranchView(env.access, env.model, { datasetId: ds.id });
  assert.equal(resetView.headTransactionId, tx5.id);
  assert.equal(resetView.totalRows, 1);
  assert.equal(resetView.rows[0]!.id, 'O-99');
  assert.equal(resetView.files.length, 0);

  // listTransactions
  const txList = await datasets.listTransactions(env.access, env.model, ds.id, 'master');
  assert.equal(txList.items.length, 6); // 1 aborted + 5 committed
});

test('144.2: Dataset branching, fast-forward & snapshot merges, schema compatibility rejection, allowSchemaDrift & diffSchemas', async t => {
  const env = await createEnv();
  t.after(() => env.close());
  const datasets = new Datasets(env.db);

  const ds = await datasets.createDataset(env.access, env.model, {
    name: 'customers-v',
    schema: {
      columns: [
        { name: 'id', type: 'string', nullable: false },
        { name: 'score', type: 'number', nullable: false },
      ],
    },
    primaryKey: ['id'],
  });

  const baseTx = await datasets.commitTransaction(env.access, env.model, {
    datasetId: ds.id,
    kind: 'SNAPSHOT',
    rows: [
      { id: 'C1', score: 10 },
      { id: 'C2', score: 20 },
    ],
  });

  // Fork feature branch from master
  const featBranch = await datasets.createBranch(env.access, env.model, {
    datasetId: ds.id,
    branch: 'feature/tier',
  });
  assert.equal(featBranch.parentBranch, 'master');
  assert.equal(featBranch.headTransactionId, baseTx.id);

  // Breaking schema change on APPEND (dropping `score` or changing type `number` -> `string`) is REJECTED
  await assert.rejects(
    () =>
      datasets.commitTransaction(env.access, env.model, {
        datasetId: ds.id,
        branch: 'feature/tier',
        kind: 'APPEND',
        schema: {
          columns: [
            { name: 'id', type: 'string', nullable: false },
            { name: 'score', type: 'string', nullable: false },
          ],
        },
        rows: [{ id: 'C3', score: 'not-a-number' }],
      }),
    Conflict,
  );

  // Compatible additive schema change (adding nullable column `tier`) succeeds
  const featTx = await datasets.commitTransaction(env.access, env.model, {
    datasetId: ds.id,
    branch: 'feature/tier',
    kind: 'APPEND',
    schema: {
      columns: [
        { name: 'id', type: 'string', nullable: false },
        { name: 'score', type: 'number', nullable: false },
        { name: 'tier', type: 'string', nullable: true },
      ],
    },
    rows: [{ id: 'C3', score: 30, tier: 'gold' }],
  });

  // diffSchemas by branch AND by transactionId
  const branchDiff = await datasets.diffSchemas(env.access, env.model, {
    datasetId: ds.id,
    fromBranch: 'master',
    toBranch: 'feature/tier',
  });
  assert.equal(branchDiff.compatible, true);
  assert.equal(branchDiff.added.length, 1);
  assert.equal(branchDiff.added[0]!.name, 'tier');
  assert.equal(branchDiff.removed.length, 0);

  const txDiff = await datasets.diffSchemas(env.access, env.model, {
    datasetId: ds.id,
    fromTransactionId: baseTx.id,
    toTransactionId: featTx.id,
  });
  assert.equal(txDiff.compatible, true);
  assert.equal(txDiff.added[0]!.name, 'tier');

  // Fast-forward merge feature/tier -> master
  const ffMerge = await datasets.mergeBranch(env.access, env.model, {
    datasetId: ds.id,
    sourceBranch: 'feature/tier',
    targetBranch: 'master',
  });
  assert.equal(ffMerge.strategy, 'fast_forward');
  assert.equal(ffMerge.headTransactionId, featTx.id);
  assert.equal(ffMerge.mergedTransactions, 1);

  const masterAfterFf = await datasets.readBranchView(env.access, env.model, { datasetId: ds.id });
  assert.equal(masterAfterFf.totalRows, 3);

  // Divergent branches -> snapshot_merge!
  await datasets.createBranch(env.access, env.model, {
    datasetId: ds.id,
    branch: 'exp/update',
    fromBranch: 'master',
  });

  // Advance master independently
  await datasets.commitTransaction(env.access, env.model, {
    datasetId: ds.id,
    branch: 'master',
    kind: 'APPEND',
    rows: [{ id: 'C4', score: 40, tier: 'silver' }],
  });

  // Advance exp/update independently (update C2 + add C5)
  await datasets.commitTransaction(env.access, env.model, {
    datasetId: ds.id,
    branch: 'exp/update',
    kind: 'UPDATE',
    rows: [
      { id: 'C2', score: 99, tier: 'platinum' },
      { id: 'C5', score: 50, tier: 'bronze' },
    ],
  });

  const snapMerge = await datasets.mergeBranch(env.access, env.model, {
    datasetId: ds.id,
    sourceBranch: 'exp/update',
    targetBranch: 'master',
  });
  assert.equal(snapMerge.strategy, 'snapshot_merge');
  assert.equal(snapMerge.mergedTransactions, 1);
  assert.ok(snapMerge.headTransactionId);

  const mergedMaster = await datasets.readBranchView(env.access, env.model, { datasetId: ds.id });
  assert.equal(mergedMaster.totalRows, 5);
  const byId = new Map(mergedMaster.rows.map(r => [String(r.id), r]));
  assert.equal(byId.get('C2')?.score, 99);
  assert.equal(byId.get('C4')?.score, 40);
  assert.equal(byId.get('C5')?.score, 50);

  // Breaking drift permitted explicitly via allowSchemaDrift: true
  const driftedTx = await datasets.commitTransaction(env.access, env.model, {
    datasetId: ds.id,
    branch: 'exp/update',
    kind: 'APPEND',
    allowSchemaDrift: true,
    schema: {
      columns: [
        { name: 'id', type: 'string', nullable: false },
        { name: 'score', type: 'string', nullable: false },
      ],
    },
    rows: [{ id: 'C6', score: 'HIGH' }],
  });
  const breakingDiff = await datasets.diffSchemas(env.access, env.model, {
    datasetId: ds.id,
    fromTransactionId: featTx.id,
    toTransactionId: driftedTx.id,
  });
  assert.equal(breakingDiff.compatible, false);
  assert.equal(breakingDiff.removed.some(c => c.name === 'tier'), true);
  assert.equal(breakingDiff.changed.some(c => c.name === 'score' && c.breaking), true);
});

test('144.3: Datasets Owner/Org RLS + CBAC classification enforcement & monotonic escalation', async t => {
  const env = await createEnv('alice', ['bob', 'charlie']);
  t.after(() => env.close());

  // Set up Organization with Alice (editor) & Bob (viewer); Charlie is outside
  const orgs = new Organizations(env.db);
  await orgs.create(env.access, { id: 'ds-org', displayName: 'Dataset Org' });
  await orgs.setMember(env.access, { organizationId: 'ds-org', memberOwner: 'bob', role: 'viewer' });

  // Give Alice PII marking; Bob has NO markings
  await grantMarkings(env.db, 'alice', ['PII']);

  // Install Owner Isolation + re-run initializeDatasets so all 5 dataset tables get RLS policies
  await installOwnerIsolation(env.db);
  await initializeDatasets(env.db);

  // Verify RLS is enabled on all 5 dataset tables
  const rlsCheck = await env.db.query<{ relname: string; relrowsecurity: boolean }>(
    `SELECT c.relname, c.relrowsecurity
     FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE n.nspname = $1 AND c.relname = ANY($2::text[])`,
    [env.schema, [...DATASET_TABLES]],
  );
  assert.equal(rlsCheck.rows.length, 5);
  for (const row of rlsCheck.rows) {
    assert.equal(row.relrowsecurity, true, `Expected RLS enabled on ${row.relname}`);
  }

  // Create non-owner NOSUPERUSER NOBYPASSRLS role to verify PostgreSQL RLS enforcement
  const roleName = 'rls_ds_' + randomUUID().replaceAll('-', '').slice(0, 12);
  await env.db.query(`
    CREATE ROLE "${roleName}" LOGIN PASSWORD 'rls-secret' NOSUPERUSER NOBYPASSRLS;
    GRANT USAGE ON SCHEMA ${env.db.schema} TO "${roleName}";
    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${env.db.schema} TO "${roleName}";
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${env.db.schema} TO "${roleName}";
  `);
  const rlsUrl = new URL(env.url);
  rlsUrl.username = roleName;
  rlsUrl.password = 'rls-secret';
  const rlsDb = new Database(rlsUrl.toString(), env.schema, env.db.runtimeId, undefined, true);
  t.after(async () => {
    await rlsDb.close();
    await env.db.query(`REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA ${env.db.schema} FROM "${roleName}"`).catch(() => {});
    await env.db.query(`REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA ${env.db.schema} FROM "${roleName}"`).catch(() => {});
    await env.db.query(`REVOKE USAGE ON SCHEMA ${env.db.schema} FROM "${roleName}"`).catch(() => {});
    await env.db.query(`DROP ROLE IF EXISTS "${roleName}"`).catch(() => {});
  });
  await assertOwnerIsolation(rlsDb);

  const loadIso = (owner: string) =>
    rlsDb.withOwner(owner, () => Access.load(rlsDb, { owner, scopes: ['ontology:read', 'ontology:write'] }));

  const aliceIso = await loadIso('alice');
  const bobIso = await loadIso('bob');
  const charlieIso = await loadIso('charlie');
  const rlsDatasets = new Datasets(rlsDb);

  // 1. Alice creates private dataset -> invisible to Bob & Charlie at both service & raw SQL RLS layers
  const privDs = await rlsDatasets.createDataset(aliceIso, env.model, { name: 'alice-private' });
  await rlsDatasets.commitTransaction(aliceIso, env.model, {
    datasetId: privDs.id,
    kind: 'SNAPSHOT',
    rows: [{ id: '1', note: 'secret' }],
  });

  await assert.rejects(() => rlsDatasets.getDataset(bobIso, env.model, privDs.id), NotFound);
  const charlieRaw = await rlsDb.withOwner('charlie', () =>
    rlsDb.query(`SELECT id FROM ${rlsDb.schema}.datasets WHERE id=$1`, [privDs.id]),
  );
  assert.equal(charlieRaw.rowCount, 0, 'RLS must hide Alice private dataset from Charlie');

  // 2. Alice creates Org dataset (`INTERNAL`), Bob (viewer) reads it, fails to write
  const aliceOrg = aliceIso.forOrganization('ds-org');
  const bobOrg = bobIso.forOrganization('ds-org');

  const orgDs = await rlsDatasets.createDataset(aliceOrg, env.model, {
    name: 'org-shared-ds',
    classification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await rlsDatasets.commitTransaction(aliceOrg, env.model, {
    datasetId: orgDs.id,
    kind: 'SNAPSHOT',
    rows: [{ id: 'A', val: 1 }],
  });

  const bobView1 = await rlsDatasets.readBranchView(bobOrg, env.model, { datasetId: orgDs.id });
  assert.equal(bobView1.totalRows, 1);

  await assert.rejects(
    () =>
      rlsDatasets.commitTransaction(bobOrg, env.model, {
        datasetId: orgDs.id,
        kind: 'APPEND',
        rows: [{ id: 'B', val: 2 }],
      }),
    PermissionDenied,
  );

  // 3. Monotonic CBAC escalation: Alice commits a CONFIDENTIAL [PII] tx -> dataset elevates!
  await rlsDatasets.commitTransaction(aliceOrg, env.model, {
    datasetId: orgDs.id,
    kind: 'APPEND',
    classification: { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] },
    rows: [{ id: 'P1', val: 999 }],
  });

  const elevated = await rlsDatasets.getDataset(aliceOrg, env.model, orgDs.id);
  assert.equal(elevated.classification.sensitivity, 'CONFIDENTIAL');
  assert.deepEqual(elevated.classification.compartments, ['PII']);

  // Bob (lacking PII marking) is now denied on getDataset & readBranchView, and listDatasets omits it
  await assert.rejects(() => rlsDatasets.getDataset(bobOrg, env.model, orgDs.id), PermissionDenied);
  await assert.rejects(
    () => rlsDatasets.readBranchView(bobOrg, env.model, { datasetId: orgDs.id }),
    PermissionDenied,
  );
  const bobList = await rlsDatasets.listDatasets(bobOrg, env.model);
  assert.equal(bobList.items.some(item => item.id === orgDs.id), false);

  // Alice (holding PII marking) reads both rows cleanly
  const aliceView = await rlsDatasets.readBranchView(aliceOrg, env.model, { datasetId: orgDs.id });
  assert.equal(aliceView.totalRows, 2);
  assert.deepEqual(aliceView.classification, { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] });
});

test('144.4: 3 Dataset Data Health Checks (dataset_freshness, dataset_schema_drift, dataset_row_count) + TimeSeries + alerts + CBAC + fail-closed', async t => {
  const env = await createEnv('dh-ds-owner', ['dh-unmarked']);
  t.after(() => env.close());

  await grantMarkings(env.db, 'dh-ds-owner', ['SECRET_DS']);
  const ownerAccess = await Access.load(env.db, { owner: 'dh-ds-owner', scopes: ['ontology:read', 'ontology:write'] });
  const unmarkedAccess = await Access.load(env.db, { owner: 'dh-unmarked', scopes: ['ontology:read', 'ontology:write'] });

  let currentTime = new Date('2026-06-01T12:00:00.000Z');
  const datasets = new Datasets(env.db, { now: () => new Date(currentTime.getTime()) });
  const health = new DataHealthEngine(env.db, { now: () => new Date(currentTime.getTime()) });

  const ds = await datasets.createDataset(ownerAccess, env.model, {
    name: 'telemetry-ds',
    primaryKey: ['id'],
    schema: {
      columns: [
        { name: 'id', type: 'string', nullable: false },
        { name: 'reading', type: 'number', nullable: false },
      ],
    },
  });

  // 1. dataset_freshness: empty -> NEVER_SYNCED -> fresh -> warning -> critical
  const freshCheck = await health.registerCheck(ownerAccess, env.model, {
    name: 'telemetry-freshness',
    kind: 'dataset_freshness',
    target: { kind: 'dataset', datasetId: ds.id, branch: 'master' },
    config: { warningStalenessSeconds: 60, maxStalenessSeconds: 300 },
    cooldownSeconds: 0,
  });

  const evNever = await health.evaluateCheck(ownerAccess, env.model, { checkId: freshCheck.id });
  assert.equal(evNever.status, 'critical');
  assert.equal(evNever.reasonCode, 'NEVER_SYNCED');
  assert.equal(evNever.alert.action, 'emitted');

  // Commit tx1 at T=12:00:00
  const tx1 = await datasets.commitTransaction(ownerAccess, env.model, {
    datasetId: ds.id,
    kind: 'SNAPSHOT',
    observedAt: currentTime.toISOString(),
    rows: [
      { id: '1', reading: 10 },
      { id: '2', reading: 20 },
      { id: '3', reading: 30 },
    ],
  });

  // Evaluate at T+30s -> healthy + recovered!
  currentTime = new Date('2026-06-01T12:00:30.000Z');
  const evFresh = await health.evaluateCheck(ownerAccess, env.model, { checkId: freshCheck.id });
  assert.equal(evFresh.status, 'healthy');
  assert.equal(evFresh.reasonCode, 'OK');
  assert.equal(evFresh.recovered, true);
  assert.equal(evFresh.measuredValue, 30);

  // Evaluate at T+120s -> warning
  currentTime = new Date('2026-06-01T12:02:00.000Z');
  const evWarn = await health.evaluateCheck(ownerAccess, env.model, { checkId: freshCheck.id });
  assert.equal(evWarn.status, 'warning');
  assert.equal(evWarn.reasonCode, 'STALE_DATA');
  assert.equal(evWarn.alert.action, 'emitted');

  // Evaluate at T+400s -> critical
  currentTime = new Date('2026-06-01T12:06:40.000Z');
  const evCrit = await health.evaluateCheck(ownerAccess, env.model, { checkId: freshCheck.id });
  assert.equal(evCrit.status, 'critical');
  assert.equal(evCrit.reasonCode, 'STALE_DATA');
  assert.equal(evCrit.alert.action, 'emitted');

  const staleMetrics = await health.readMetrics(ownerAccess, env.model, {
    checkId: freshCheck.id,
    metric: 'staleness_seconds',
  });
  assert.equal(staleMetrics.points?.length, 3);
  assert.deepEqual(
    staleMetrics.points?.map(p => p.value),
    [30, 120, 400],
  );

  // 2. dataset_schema_drift: exact digest -> additive change -> allowAdditiveChanges -> breaking drift
  const driftCheck = await health.registerCheck(ownerAccess, env.model, {
    name: 'telemetry-schema-drift',
    kind: 'dataset_schema_drift',
    target: { kind: 'dataset', datasetId: ds.id, branch: 'master' },
    config: { expectedSchemaDigest: tx1.schemaDigest, allowAdditiveChanges: false },
    cooldownSeconds: 0,
  });

  currentTime = new Date('2026-06-01T12:07:00.000Z');
  const evDriftOk = await health.evaluateCheck(ownerAccess, env.model, { checkId: driftCheck.id });
  assert.equal(evDriftOk.status, 'healthy');
  assert.equal(evDriftOk.measuredValue, 0);

  // Add column `unit`
  await datasets.commitTransaction(ownerAccess, env.model, {
    datasetId: ds.id,
    kind: 'APPEND',
    rows: [{ id: '4', reading: 40, unit: 'C' }],
  });

  currentTime = new Date('2026-06-01T12:07:10.000Z');
  const evDriftStrict = await health.evaluateCheck(ownerAccess, env.model, { checkId: driftCheck.id });
  assert.equal(evDriftStrict.status, 'critical');
  assert.equal(evDriftStrict.reasonCode, 'DATASET_SCHEMA_DRIFT');
  assert.equal(evDriftStrict.measuredValue, 1);
  assert.equal(evDriftStrict.alert.action, 'emitted');

  // Re-register with allowAdditiveChanges: true -> healthy!
  await health.registerCheck(ownerAccess, env.model, {
    name: 'telemetry-schema-drift',
    kind: 'dataset_schema_drift',
    target: { kind: 'dataset', datasetId: ds.id, branch: 'master' },
    config: { expectedSchemaDigest: tx1.schemaDigest, allowAdditiveChanges: true },
    cooldownSeconds: 0,
  });
  currentTime = new Date('2026-06-01T12:07:20.000Z');
  const evDriftAdditiveOk = await health.evaluateCheck(ownerAccess, env.model, { checkId: driftCheck.id });
  assert.equal(evDriftAdditiveOk.status, 'healthy');
  assert.equal(evDriftAdditiveOk.measuredValue, 0);

  // Commit breaking drift (change `reading` to string) -> critical even with allowAdditiveChanges: true
  await datasets.commitTransaction(ownerAccess, env.model, {
    datasetId: ds.id,
    kind: 'APPEND',
    allowSchemaDrift: true,
    schema: {
      columns: [
        { name: 'id', type: 'string', nullable: false },
        { name: 'reading', type: 'string', nullable: false },
      ],
    },
    rows: [{ id: '5', reading: 'BAD' }],
  });
  currentTime = new Date('2026-06-01T12:07:30.000Z');
  const evDriftBreaking = await health.evaluateCheck(ownerAccess, env.model, { checkId: driftCheck.id });
  assert.equal(evDriftBreaking.status, 'critical');
  assert.equal(evDriftBreaking.reasonCode, 'DATASET_SCHEMA_DRIFT');

  const driftMetrics = await health.readMetrics(ownerAccess, env.model, {
    checkId: driftCheck.id,
    metric: 'dataset_schema_drift',
  });
  assert.deepEqual(
    driftMetrics.points?.map(p => p.value),
    [0, 1, 0, 1],
  );

  // 3. dataset_row_count: healthy -> warning -> critical after DELETE
  const countCheck = await health.registerCheck(ownerAccess, env.model, {
    name: 'telemetry-row-count',
    kind: 'dataset_row_count',
    target: { kind: 'dataset', datasetId: ds.id, branch: 'master' },
    config: { minRows: 3, warningMinRows: 4, warningMaxRows: 5, maxRows: 10 },
    cooldownSeconds: 0,
  });

  currentTime = new Date('2026-06-01T12:08:00.000Z');
  const evCountOk = await health.evaluateCheck(ownerAccess, env.model, { checkId: countCheck.id });
  assert.equal(evCountOk.status, 'healthy'); // 5 rows <= warningMaxRows(5)
  assert.equal(evCountOk.measuredValue, 5);

  // Delete 3 rows -> effective branch row count becomes 2 (< minRows 3) -> critical!
  await datasets.commitTransaction(ownerAccess, env.model, {
    datasetId: ds.id,
    kind: 'DELETE',
    deleteKeys: ['1', '2', '3'],
  });
  currentTime = new Date('2026-06-01T12:08:10.000Z');
  const evCountLow = await health.evaluateCheck(ownerAccess, env.model, { checkId: countCheck.id });
  assert.equal(evCountLow.status, 'critical');
  assert.equal(evCountLow.reasonCode, 'DATASET_ROW_COUNT_OUT_OF_RANGE');
  assert.equal(evCountLow.measuredValue, 2);
  assert.equal(evCountLow.alert.action, 'emitted');

  const countMetrics = await health.readMetrics(ownerAccess, env.model, {
    checkId: countCheck.id,
    metric: 'dataset_row_count',
  });
  assert.deepEqual(
    countMetrics.points?.map(p => p.value),
    [5, 2],
  );

  // 4. Fail-closed on missing dataset or missing branch
  const missingCheck = await health.registerCheck(ownerAccess, env.model, {
    name: 'missing-ds-check',
    kind: 'dataset_row_count',
    target: { kind: 'dataset', datasetId: randomUUID(), branch: 'master' },
    config: { minRows: 1 },
    cooldownSeconds: 0,
  });
  currentTime = new Date('2026-06-01T12:08:20.000Z');
  const evMissing = await health.evaluateCheck(ownerAccess, env.model, { checkId: missingCheck.id });
  assert.equal(evMissing.status, 'error');
  assert.equal(evMissing.statusCode, 3);
  assert.equal(evMissing.reasonCode, 'CHECK_EVALUATION_ERROR');
  assert.equal(evMissing.alert.action, 'emitted');

  // 5. CBAC enforcement on dataset check (Org shared classified dataset)
  const orgs = new Organizations(env.db);
  await orgs.create(ownerAccess, { id: 'dh-cbac-org', displayName: 'DH CBAC Org' });
  await orgs.setMember(ownerAccess, { organizationId: 'dh-cbac-org', memberOwner: 'dh-unmarked', role: 'editor' });
  const ownerOrg = (await Access.load(env.db, { owner: 'dh-ds-owner', scopes: ['ontology:read', 'ontology:write'] })).forOrganization('dh-cbac-org');
  const unmarkedOrg = (await Access.load(env.db, { owner: 'dh-unmarked', scopes: ['ontology:read', 'ontology:write'] })).forOrganization('dh-cbac-org');

  const secretDs = await datasets.createDataset(ownerOrg, env.model, {
    name: 'classified-metrics',
    classification: { sensitivity: 'CONFIDENTIAL', compartments: ['SECRET_DS'] },
  });
  await assert.rejects(
    () =>
      health.registerCheck(unmarkedOrg, env.model, {
        name: 'unauthorized-cbac-check',
        kind: 'dataset_freshness',
        target: { kind: 'dataset', datasetId: secretDs.id, branch: 'master' },
        config: { maxStalenessSeconds: 60 },
      }),
    PermissionDenied,
  );
  const secretCheck = await health.registerCheck(ownerOrg, env.model, {
    name: 'authorized-cbac-check',
    kind: 'dataset_freshness',
    target: { kind: 'dataset', datasetId: secretDs.id, branch: 'master' },
    config: { maxStalenessSeconds: 60 },
  });
  await assert.rejects(
    () => health.evaluateCheck(unmarkedOrg, env.model, { checkId: secretCheck.id }),
    PermissionDenied,
  );
});

test('144.5: Multi-stage DAG pipelines — cycle rejection, Dataset -> Dataset -> Ontology multi-hop, monotonic CBAC & column lineage', async t => {
  const env = await createEnv('dag-owner');
  t.after(() => env.close());

  await grantMarkings(env.db, 'dag-owner', ['PII']);
  const access = await Access.load(env.db, { owner: 'dag-owner', scopes: ['ontology:read', 'ontology:write'] });

  const datasets = new Datasets(env.db);
  const pipelines = new Pipelines(env.db, { snapshotStorageRoot: env.snapshotStorageRoot, datasets });
  const indexing = new Indexing(env.db);
  const lineage = new Lineage(env.db);

  const rawDs = await datasets.createDataset(access, env.model, {
    name: 'raw-events',
    classification: { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] },
    primaryKey: ['orderId'],
  });
  await datasets.commitTransaction(access, env.model, {
    datasetId: rawDs.id,
    kind: 'SNAPSHOT',
    rows: [
      { orderId: 'E1', customerId: 'C1', customerName: '  alice ', amount: 100 },
      { orderId: 'E2', customerId: 'C1', customerName: '  alice ', amount: 50 },
      { orderId: 'E3', customerId: 'C2', customerName: '  bob ', amount: 300 },
    ],
  });

  const curatedDs = await datasets.createDataset(access, env.model, {
    name: 'curated-customer-totals',
    primaryKey: ['id'],
  });

  // 1. Cycle rejection on register()
  await assert.rejects(
    () =>
      pipelines.register(access, env.model, {
        name: 'cyclic-dag',
        version: '1.0.0',
        definition: {
          inputs: [{ alias: 'raw', kind: 'dataset', datasetId: rawDs.id }],
          dag: {
            nodes: [
              { id: 'in1', kind: 'input', inputAlias: 'raw' },
              { id: 'a', kind: 'filter', predicate: { op: 'not_null', field: 'orderId' } },
              { id: 'b', kind: 'filter', predicate: { op: 'not_null', field: 'customerId' } },
              { id: 'out', kind: 'dataset_output', datasetId: curatedDs.id },
            ],
            edges: [
              { from: 'in1', to: 'a' },
              { from: 'a', to: 'b' },
              { from: 'b', to: 'a' }, // CYCLE!
              { from: 'b', to: 'out' },
            ],
          },
        },
      }),
    InvalidInput,
  );

  // Self-loop rejection
  await assert.rejects(
    () =>
      pipelines.register(access, env.model, {
        name: 'self-loop-dag',
        version: '1.0.0',
        definition: {
          inputs: [{ alias: 'raw', kind: 'dataset', datasetId: rawDs.id }],
          dag: {
            nodes: [
              { id: 'in1', kind: 'input', inputAlias: 'raw' },
              { id: 'a', kind: 'filter', predicate: { op: 'not_null', field: 'orderId' } },
              { id: 'out', kind: 'dataset_output', datasetId: curatedDs.id },
            ],
            edges: [
              { from: 'in1', to: 'a' },
              { from: 'a', to: 'a' },
              { from: 'a', to: 'out' },
            ],
          },
        },
      }),
    InvalidInput,
  );

  // 2. Stage 1: Pure Dataset -> Dataset DAG (targetDatasource omitted!)
  const stage1 = await pipelines.register(access, env.model, {
    name: 'stage1-raw-to-curated',
    version: '1.0.0',
    definition: {
      inputs: [{ alias: 'raw', kind: 'dataset', datasetId: rawDs.id, branch: 'master' }],
      dag: {
        nodes: [
          { id: 'src', kind: 'input', inputAlias: 'raw' },
          {
            id: 'clean',
            kind: 'normalize',
            rules: [{ field: 'customerName', trim: true, uppercase: true }],
          },
          {
            id: 'agg',
            kind: 'aggregate',
            groupBy: ['customerId', 'customerName'],
            metrics: [{ as: 'totalAmount', op: 'sum', field: 'amount' }],
          },
          {
            id: 'rank_step',
            kind: 'window',
            partitionBy: [],
            orderBy: [{ field: 'totalAmount', direction: 'desc' }],
            op: 'rank',
            as: 'rankVal',
          },
          {
            id: 'shape',
            kind: 'map_fields',
            dropUnmapped: true,
            mappings: [
              { targetField: 'id', sourceField: 'customerId' },
              { targetField: 'label', sourceField: 'customerName' },
              { targetField: 'totalAmount', sourceField: 'totalAmount' },
              { targetField: 'rankVal', sourceField: 'rankVal' },
            ],
          },
          {
            id: 'write_curated',
            kind: 'dataset_output',
            datasetId: curatedDs.id,
            branch: 'master',
            transactionKind: 'SNAPSHOT',
            primaryKey: ['id'],
          },
        ],
        edges: [
          { from: 'src', to: 'clean' },
          { from: 'clean', to: 'agg' },
          { from: 'agg', to: 'rank_step' },
          { from: 'rank_step', to: 'shape' },
          { from: 'shape', to: 'write_curated' },
        ],
      },
    },
  });
  assert.equal(stage1.targetDatasource, '');

  const build1 = await pipelines.run(access, env.model, { pipelineId: stage1.id });
  assert.equal(build1.state, 'succeeded');
  assert.equal(build1.datasetOutputs?.length, 1);
  assert.equal(build1.datasetOutputs![0]!.datasetId, curatedDs.id);
  assert.equal(build1.datasetOutputs![0]!.rowCount, 2);
  assert.deepEqual(build1.outputClassification, { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] });

  // Verify curatedDs monotonically inherited CONFIDENTIAL [PII] and has exact aggregated/ranked rows
  const curatedView = await datasets.readBranchView(access, env.model, { datasetId: curatedDs.id });
  assert.deepEqual(curatedView.classification, { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] });
  assert.equal(curatedView.totalRows, 2);
  assert.deepEqual(curatedView.rows, [
    { id: 'C2', label: 'BOB', totalAmount: 300, rankVal: 1 },
    { id: 'C1', label: 'ALICE', totalAmount: 150, rankVal: 2 },
  ]);

  // 3. Monotonic CBAC gate: trying to publish CONFIDENTIAL [PII] dataset into PlainSummary (no classificationProperty) MUST fail closed!
  const leakyPipe = await pipelines.register(access, env.model, {
    name: 'leaky-ds-to-plain',
    version: '1.0.0',
    targetDatasource: 'PlainSummaryFeed',
    definition: {
      inputs: [{ alias: 'curated', kind: 'dataset', datasetId: curatedDs.id }],
      dag: {
        nodes: [
          { id: 'in_c', kind: 'input', inputAlias: 'curated' },
          { id: 'out_plain', kind: 'ontology_output', targetDatasource: 'PlainSummaryFeed' },
        ],
        edges: [{ from: 'in_c', to: 'out_plain' }],
      },
    },
  });
  await assert.rejects(() => pipelines.run(access, env.model, { pipelineId: leakyPipe.id }), PermissionDenied);

  // 4. Stage 2: Curated Dataset -> Classified Ontology ObjectType with multi-hop column-level lineage!
  const stage2 = await pipelines.register(access, env.model, {
    name: 'stage2-curated-to-ontology',
    version: '1.0.0',
    targetDatasource: 'ClassifiedSummaryFeed',
    definition: {
      inputs: [{ alias: 'curated', kind: 'dataset', datasetId: curatedDs.id, branch: 'master' }],
      dag: {
        nodes: [
          { id: 'in_curated', kind: 'input', inputAlias: 'curated' },
          { id: 'out_onto', kind: 'ontology_output', targetDatasource: 'ClassifiedSummaryFeed' },
        ],
        edges: [{ from: 'in_curated', to: 'out_onto' }],
      },
    },
  });

  const build2 = await pipelines.run(access, env.model, { pipelineId: stage2.id });
  assert.equal(build2.state, 'succeeded');
  assert.equal(build2.emittedRows, 2);
  assert.equal(build2.indexTxIds.length, 1);

  await drainIndexing(indexing);
  const objs = new Objects(env.db, env.model, access);
  const c2Obj = await objs.read({ type: 'ClassifiedSummary', id: 'C2' });
  assert.equal(c2Obj.properties.label, 'BOB');
  assert.equal(c2Obj.properties.totalAmount, 300);
  assert.equal(c2Obj.properties.rankVal, 1);
  assert.deepEqual(c2Obj.properties.dataClassification, { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] });

  // Multi-hop column-level lineage: ClassifiedSummary.totalAmount -> curatedDs -> rawDs!
  const propLineage = await lineage.traceProperty(access, env.model, 'ClassifiedSummary', 'totalAmount');
  assert.ok(
    propLineage.inputFields.some(f => f.startsWith(`dataset:${curatedDs.id}@master:tx:`) && f.endsWith(':col:totalAmount')),
    `Expected curated dataset column in lineage inputFields, got: ${JSON.stringify(propLineage.inputFields)}`,
  );
  assert.ok(
    propLineage.inputFields.some(f => f.startsWith(`dataset:${rawDs.id}@master:tx:`) && f.endsWith(':col:amount')),
    `Expected raw dataset source column via multi-hop lineage, got: ${JSON.stringify(propLineage.inputFields)}`,
  );

  // Object-level lineage works cleanly for dataset-sourced objects
  const objLineage = await lineage.traceObject(access, env.model, { type: 'ClassifiedSummary', id: 'C2' });
  assert.equal(objLineage.records.length, 1);
  assert.equal(objLineage.records[0]!.buildId, build2.id);

  // 5. Single-pipeline multi-hop (Dataset -> intermediate Dataset APPEND -> Ontology) + PipelineSyncScheduler!
  const auditDs = await datasets.createDataset(access, env.model, { name: 'audit-hop-ds' });
  const singleMultiHop = await pipelines.register(access, env.model, {
    name: 'single-dag-multihop',
    version: '1.0.0',
    targetDatasource: 'ClassifiedSummaryFeed',
    definition: {
      inputs: [{ alias: 'curated', kind: 'dataset', datasetId: curatedDs.id }],
      dag: {
        nodes: [
          { id: 'src', kind: 'input', inputAlias: 'curated' },
          {
            id: 'append_audit',
            kind: 'dataset_output',
            datasetId: auditDs.id,
            branch: 'master',
            transactionKind: 'APPEND',
          },
          { id: 'emit_onto', kind: 'ontology_output', targetDatasource: 'ClassifiedSummaryFeed' },
        ],
        edges: [
          { from: 'src', to: 'append_audit' },
          { from: 'append_audit', to: 'emit_onto' },
        ],
      },
    },
  });

  const scheduler = new PipelineSyncScheduler(env.db, { snapshotStorageRoot: env.snapshotStorageRoot, datasets });
  await scheduler.configure(access, env.model, {
    pipelineId: singleMultiHop.id,
    intervalSeconds: 60,
    mode: 'full',
    startImmediately: true,
    skipUnchanged: true,
  });
  const tick1 = await scheduler.tickOne(env.metadata, new Date(Date.now() + 5_000));
  assert.ok(tick1?.ok);
  assert.equal(tick1?.build?.datasetOutputs?.length, 1);
  assert.equal((await datasets.readBranchView(access, env.model, { datasetId: auditDs.id })).totalRows, 2);

  // Second tick with unchanged dataset head skips cleanly!
  const tick2 = await scheduler.tickOne(env.metadata, new Date(Date.now() + 120_000));
  assert.ok(tick2?.ok);
  assert.equal(tick2?.skipped, true);

  // Dataset-only skipUnchanged must still enforce inputsUnchanged() invariants:
  // a failed index transaction or non-succeeded prior build must NOT be skipped.
  const prevBuildId = tick1!.build!.id;
  await env.db.query(
    `UPDATE ${env.db.schema}.pipeline_builds SET state = 'failed' WHERE id = $1`,
    [prevBuildId],
  );
  const tick3 = await scheduler.tickOne(env.metadata, new Date(Date.now() + 240_000));
  assert.ok(tick3?.ok);
  assert.notEqual(tick3?.skipped, true);
  assert.notEqual(tick3?.build?.id, prevBuildId);

  // If the prior succeeded build's index transaction failed, the next tick must rebuild rather than skip.
  const latestBuildId = tick3!.build!.id;
  const txIds = (await env.db.query<{ index_tx_ids: string[] }>(
    `SELECT index_tx_ids FROM ${env.db.schema}.pipeline_builds WHERE id = $1`,
    [latestBuildId],
  )).rows[0]!.index_tx_ids;
  assert.ok(txIds.length > 0);
  await env.db.query(
    `UPDATE ${env.db.schema}.index_transactions SET state = 'failed' WHERE id = $1`,
    [txIds[0]],
  );
  const tick4 = await scheduler.tickOne(env.metadata, new Date(Date.now() + 360_000));
  assert.ok(tick4?.ok);
  assert.notEqual(tick4?.skipped, true);
  assert.notEqual(tick4?.build?.id, latestBuildId);
});

test('144.6: All 4 relational transforms — aggregate, union (union + strict), true 1:N join (inner/left/right/full + row budget), window (row_number/rank/lag/lead/running_sum) in DAG & linear modes', async t => {
  const env = await createEnv('rel-owner');
  t.after(() => env.close());

  await grantMarkings(env.db, 'rel-owner', ['FINANCE']);
  const access = await Access.load(env.db, { owner: 'rel-owner', scopes: ['ontology:read', 'ontology:write'] });

  const datasets = new Datasets(env.db);
  const pipelines = new Pipelines(env.db, { snapshotStorageRoot: env.snapshotStorageRoot, datasets });

  // --- A. Aggregate (count, sum, min, max, avg, collect_list with null-safety & maxItems bound) ---
  const salesDs = await datasets.createDataset(access, env.model, { name: 'sales-raw' });
  await datasets.commitTransaction(access, env.model, {
    datasetId: salesDs.id,
    kind: 'SNAPSHOT',
    rows: [
      { region: 'EU', amount: 10, tag: 'a' },
      { region: 'EU', amount: 20, tag: 'b' },
      { region: 'EU', amount: null, tag: 'c' },
      { region: 'US', amount: 50, tag: 'x' },
      { region: 'US', amount: 100, tag: 'y' },
    ],
  });
  const aggOutDs = await datasets.createDataset(access, env.model, { name: 'sales-agg' });

  const aggPipe = await pipelines.register(access, env.model, {
    name: 'agg-test',
    version: '1.0.0',
    definition: {
      inputs: [{ alias: 'sales', kind: 'dataset', datasetId: salesDs.id }],
      dag: {
        nodes: [
          { id: 'in_s', kind: 'input', inputAlias: 'sales' },
          {
            id: 'agg',
            kind: 'aggregate',
            groupBy: ['region'],
            metrics: [
              { as: 'totalRows', op: 'count' },
              { as: 'nonNullAmt', op: 'count', field: 'amount' },
              { as: 'sumAmt', op: 'sum', field: 'amount' },
              { as: 'minAmt', op: 'min', field: 'amount' },
              { as: 'maxAmt', op: 'max', field: 'amount' },
              { as: 'avgAmt', op: 'avg', field: 'amount' },
              { as: 'tags', op: 'collect_list', field: 'tag', maxItems: 2 },
            ],
          },
          { id: 'out', kind: 'dataset_output', datasetId: aggOutDs.id },
        ],
        edges: [
          { from: 'in_s', to: 'agg' },
          { from: 'agg', to: 'out' },
        ],
      },
    },
  });
  await pipelines.run(access, env.model, { pipelineId: aggPipe.id });
  const aggView = await datasets.readBranchView(access, env.model, { datasetId: aggOutDs.id });
  assert.deepEqual(aggView.rows, [
    {
      region: 'EU',
      totalRows: 3,
      nonNullAmt: 2,
      sumAmt: 30,
      minAmt: 10,
      maxAmt: 20,
      avgAmt: 15,
      tags: ['a', 'b'], // bounded by maxItems: 2
    },
    {
      region: 'US',
      totalRows: 2,
      nonNullAmt: 2,
      sumAmt: 150,
      minAmt: 50,
      maxAmt: 100,
      avgAmt: 75,
      tags: ['x', 'y'],
    },
  ]);

  // --- B. Union (alignSchema: 'union' with monotonic CBAC + alignSchema: 'strict' mismatch rejection) ---
  const part1Ds = await datasets.createDataset(access, env.model, {
    name: 'union-part-1',
    classification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await datasets.commitTransaction(access, env.model, {
    datasetId: part1Ds.id,
    kind: 'SNAPSHOT',
    rows: [{ id: '1', name: 'One' }],
  });
  const part2Ds = await datasets.createDataset(access, env.model, {
    name: 'union-part-2',
    classification: { sensitivity: 'CONFIDENTIAL', compartments: ['FINANCE'] },
  });
  await datasets.commitTransaction(access, env.model, {
    datasetId: part2Ds.id,
    kind: 'SNAPSHOT',
    rows: [{ id: '2', name: 'Two', extra: 'only-in-2' }],
  });
  const unionOutDs = await datasets.createDataset(access, env.model, { name: 'union-out' });

  const unionPipe = await pipelines.register(access, env.model, {
    name: 'union-align-test',
    version: '1.0.0',
    definition: {
      inputs: [
        { alias: 'p1', kind: 'dataset', datasetId: part1Ds.id },
        { alias: 'p2', kind: 'dataset', datasetId: part2Ds.id },
      ],
      dag: {
        nodes: [
          { id: 'n1', kind: 'input', inputAlias: 'p1' },
          { id: 'n2', kind: 'input', inputAlias: 'p2' },
          { id: 'u', kind: 'union', alignSchema: 'union' },
          { id: 'out', kind: 'dataset_output', datasetId: unionOutDs.id },
        ],
        edges: [
          { from: 'n1', to: 'u' },
          { from: 'n2', to: 'u' },
          { from: 'u', to: 'out' },
        ],
      },
    },
  });
  const unionBuild = await pipelines.run(access, env.model, { pipelineId: unionPipe.id });
  assert.deepEqual(unionBuild.outputClassification, { sensitivity: 'CONFIDENTIAL', compartments: ['FINANCE'] });
  const unionView = await datasets.readBranchView(access, env.model, { datasetId: unionOutDs.id });
  assert.deepEqual(unionView.classification, { sensitivity: 'CONFIDENTIAL', compartments: ['FINANCE'] });
  assert.deepEqual(unionView.rows, [
    { id: '1', name: 'One', extra: null },
    { id: '2', name: 'Two', extra: 'only-in-2' },
  ]);

  // Strict union rejects mismatched columns
  const strictUnionPipe = await pipelines.register(access, env.model, {
    name: 'union-strict-test',
    version: '1.0.0',
    definition: {
      inputs: [
        { alias: 'p1', kind: 'dataset', datasetId: part1Ds.id },
        { alias: 'p2', kind: 'dataset', datasetId: part2Ds.id },
      ],
      dag: {
        nodes: [
          { id: 'n1', kind: 'input', inputAlias: 'p1' },
          { id: 'n2', kind: 'input', inputAlias: 'p2' },
          { id: 'u', kind: 'union', alignSchema: 'strict' },
          { id: 'out', kind: 'dataset_output', datasetId: unionOutDs.id },
        ],
        edges: [
          { from: 'n1', to: 'u' },
          { from: 'n2', to: 'u' },
          { from: 'u', to: 'out' },
        ],
      },
    },
  });
  await assert.rejects(() => pipelines.run(access, env.model, { pipelineId: strictUnionPipe.id }), InvalidInput);

  // --- C. True 1:N relational join (inner, left, right, full + maxOutputRows guard) ---
  const custDs = await datasets.createDataset(access, env.model, { name: 'join-cust' });
  await datasets.commitTransaction(access, env.model, {
    datasetId: custDs.id,
    kind: 'SNAPSHOT',
    rows: [
      { cid: 'C1', cname: 'Alice' },
      { cid: 'C2', cname: 'Bob' }, // unmatched left
    ],
  });
  const ordDs = await datasets.createDataset(access, env.model, {
    name: 'join-ord',
    classification: { sensitivity: 'CONFIDENTIAL', compartments: ['FINANCE'] },
  });
  await datasets.commitTransaction(access, env.model, {
    datasetId: ordDs.id,
    kind: 'SNAPSHOT',
    rows: [
      { oid: 'O1', cid: 'C1', amt: 10 },
      { oid: 'O2', cid: 'C1', amt: 20 },
      { oid: 'O3', cid: 'C1', amt: 30 },
      { oid: 'O4', cid: 'C9', amt: 99 }, // unmatched right
    ],
  });

  const runJoinMode = async (how: 'inner' | 'left' | 'right' | 'full', maxOutputRows?: number) => {
    const outDs = await datasets.createDataset(access, env.model, { name: `join-out-${how}-${randomUUID().slice(0, 6)}` });
    const pipe = await pipelines.register(access, env.model, {
      name: `join-${how}-${randomUUID().slice(0, 6)}`,
      version: '1.0.0',
      definition: {
        inputs: [
          { alias: 'cust', kind: 'dataset', datasetId: custDs.id },
          { alias: 'ord', kind: 'dataset', datasetId: ordDs.id },
        ],
        dag: {
          nodes: [
            { id: 'lc', kind: 'input', inputAlias: 'cust' },
            { id: 'ro', kind: 'input', inputAlias: 'ord' },
            {
              id: 'j',
              kind: 'join',
              how,
              leftKey: 'cid',
              rightKey: 'cid',
              selectRight: { oid: 'oid', amt: 'amt' },
              ...(maxOutputRows !== undefined ? { maxOutputRows } : {}),
            },
            { id: 'out', kind: 'dataset_output', datasetId: outDs.id },
          ],
          edges: [
            { from: 'lc', to: 'j', port: 'left' },
            { from: 'ro', to: 'j', port: 'right' },
            { from: 'j', to: 'out' },
          ],
        },
      },
    });
    const build = await pipelines.run(access, env.model, { pipelineId: pipe.id });
    const view = await datasets.readBranchView(access, env.model, { datasetId: outDs.id });
    return { build, view };
  };

  // inner: 1:N emits ALL 3 matches for C1!
  const innerRes = await runJoinMode('inner');
  assert.equal(innerRes.view.totalRows, 3);
  assert.deepEqual(
    innerRes.view.rows.map(r => [r.cid, r.oid, r.amt]),
    [
      ['C1', 'O1', 10],
      ['C1', 'O2', 20],
      ['C1', 'O3', 30],
    ],
  );
  // Monotonic classification propagation from right input
  assert.deepEqual(innerRes.view.classification, { sensitivity: 'CONFIDENTIAL', compartments: ['FINANCE'] });

  // left: 3 matches for C1 + 1 null-padded row for C2 = 4 rows
  const leftRes = await runJoinMode('left');
  assert.equal(leftRes.view.totalRows, 4);
  assert.deepEqual(leftRes.view.rows[3], { cid: 'C2', cname: 'Bob', oid: null, amt: null });

  // right: 3 matches for C1 + 1 null-padded row for O4 = 4 rows
  const rightRes = await runJoinMode('right');
  assert.equal(rightRes.view.totalRows, 4);
  assert.deepEqual(rightRes.view.rows[3], { cid: null, cname: null, oid: 'O4', amt: 99 });

  // full: 3 matches for C1 + C2 (null right) + O4 (null left) = 5 rows
  const fullRes = await runJoinMode('full');
  assert.equal(fullRes.view.totalRows, 5);
  assert.deepEqual(fullRes.view.rows[3], { cid: 'C2', cname: 'Bob', oid: null, amt: null });
  assert.deepEqual(fullRes.view.rows[4], { cid: null, cname: null, oid: 'O4', amt: 99 });

  // Cartesian explosion row-budget guard fails closed with LimitExceededError
  await assert.rejects(() => runJoinMode('full', 3), LimitExceededError);

  // --- D. Window (row_number, rank with exact ties 1,1,3, lag, lead, running_sum) ---
  const winInDs = await datasets.createDataset(access, env.model, { name: 'win-in' });
  await datasets.commitTransaction(access, env.model, {
    datasetId: winInDs.id,
    kind: 'SNAPSHOT',
    rows: [
      { id: 'A1', dept: 'eng', score: 100, val: 10 },
      { id: 'A2', dept: 'eng', score: 100, val: 20 },
      { id: 'A3', dept: 'eng', score: 80, val: 5 },
      { id: 'B1', dept: 'ops', score: 50, val: 7 },
    ],
  });
  const winOutDs = await datasets.createDataset(access, env.model, { name: 'win-out' });

  const winPipe = await pipelines.register(access, env.model, {
    name: 'window-all-ops',
    version: '1.0.0',
    definition: {
      inputs: [{ alias: 'w', kind: 'dataset', datasetId: winInDs.id }],
      dag: {
        nodes: [
          { id: 'in_w', kind: 'input', inputAlias: 'w' },
          {
            id: 'w_rn',
            kind: 'window',
            partitionBy: ['dept'],
            orderBy: [{ field: 'score', direction: 'desc' }],
            op: 'row_number',
            as: 'rn',
          },
          {
            id: 'w_rank',
            kind: 'window',
            partitionBy: ['dept'],
            orderBy: [{ field: 'score', direction: 'desc' }],
            op: 'rank',
            as: 'rk',
          },
          {
            id: 'w_lag',
            kind: 'window',
            partitionBy: ['dept'],
            orderBy: [{ field: 'score', direction: 'desc' }],
            op: 'lag',
            field: 'val',
            offset: 1,
            defaultValue: -1,
            as: 'prevVal',
          },
          {
            id: 'w_lead',
            kind: 'window',
            partitionBy: ['dept'],
            orderBy: [{ field: 'score', direction: 'desc' }],
            op: 'lead',
            field: 'val',
            offset: 1,
            defaultValue: -9,
            as: 'nextVal',
          },
          {
            id: 'w_rsum',
            kind: 'window',
            partitionBy: ['dept'],
            orderBy: [{ field: 'score', direction: 'desc' }],
            op: 'running_sum',
            field: 'val',
            as: 'cumVal',
          },
          { id: 'out', kind: 'dataset_output', datasetId: winOutDs.id },
        ],
        edges: [
          { from: 'in_w', to: 'w_rn' },
          { from: 'w_rn', to: 'w_rank' },
          { from: 'w_rank', to: 'w_lag' },
          { from: 'w_lag', to: 'w_lead' },
          { from: 'w_lead', to: 'w_rsum' },
          { from: 'w_rsum', to: 'out' },
        ],
      },
    },
  });
  await pipelines.run(access, env.model, { pipelineId: winPipe.id });
  const winView = await datasets.readBranchView(access, env.model, { datasetId: winOutDs.id });
  assert.deepEqual(
    winView.rows.map(r => ({
      id: r.id,
      dept: r.dept,
      rn: r.rn,
      rk: r.rk,
      prevVal: r.prevVal,
      nextVal: r.nextVal,
      cumVal: r.cumVal,
    })),
    [
      { id: 'A1', dept: 'eng', rn: 1, rk: 1, prevVal: -1, nextVal: 20, cumVal: 10 },
      { id: 'A2', dept: 'eng', rn: 2, rk: 1, prevVal: 10, nextVal: 5, cumVal: 30 },
      { id: 'A3', dept: 'eng', rn: 3, rk: 3, prevVal: 20, nextVal: -9, cumVal: 35 },
      { id: 'B1', dept: 'ops', rn: 1, rk: 1, prevVal: -1, nextVal: -9, cumVal: 7 },
    ],
  );

  // --- E. All 4 new transforms also work in legacy linear `steps[]` mode! ---
  const linDsA = await datasets.createDataset(access, env.model, { name: 'lin-a' });
  await datasets.commitTransaction(access, env.model, {
    datasetId: linDsA.id,
    kind: 'SNAPSHOT',
    rows: [{ id: 'L1', grp: 'g1', amt: 10 }],
  });
  const linDsB = await datasets.createDataset(access, env.model, { name: 'lin-b' });
  await datasets.commitTransaction(access, env.model, {
    datasetId: linDsB.id,
    kind: 'SNAPSHOT',
    rows: [{ id: 'L2', grp: 'g1', amt: 25 }],
  });
  const linPipe = await pipelines.register(access, env.model, {
    name: 'linear-new-transforms',
    version: '1.0.0',
    targetDatasource: 'PlainSummaryFeed',
    definition: {
      primaryInput: 'a',
      inputs: [
        { alias: 'a', kind: 'dataset', datasetId: linDsA.id },
        { alias: 'b', kind: 'dataset', datasetId: linDsB.id },
      ],
      steps: [
        { id: 'u', kind: 'union', rightInput: 'b', alignSchema: 'strict' },
        {
          id: 'agg',
          kind: 'aggregate',
          groupBy: ['grp'],
          metrics: [{ as: 'amount', op: 'sum', field: 'amt' }],
        },
        {
          id: 'w',
          kind: 'window',
          partitionBy: [],
          orderBy: [{ field: 'amount', direction: 'desc' }],
          op: 'row_number',
          as: 'rn',
        },
        {
          id: 'm',
          kind: 'map_fields',
          dropUnmapped: true,
          mappings: [
            { targetField: 'id', sourceField: 'grp' },
            { targetField: 'label', sourceField: 'grp' },
            { targetField: 'amount', sourceField: 'amount' },
          ],
        },
      ],
    },
  });
  const linPreview = await pipelines.preview(access, env.model, { pipelineId: linPipe.id });
  assert.equal(linPreview.emittedRows, 1);
  assert.deepEqual(linPreview.sampleEmitted[0], { id: 'g1', label: 'g1', amount: 35 });
});

test('144.7: Review regressions — Datasets.listDatasets({},...) & observeClassification, createBranch ontology CBAC, dataset-only DAG listQuarantined/replayQuarantined & replace_datasource guards', async t => {
  const env = await createEnv('rev-owner', ['rev-low']);
  t.after(() => env.close());

  await grantMarkings(env.db, 'rev-owner', ['PII', 'FINANCE']);
  const highAccess = await Access.load(env.db, { owner: 'rev-owner', scopes: ['ontology:read', 'ontology:write'] });
  const datasets = new Datasets(env.db);
  const pipelines = new Pipelines(env.db, { snapshotStorageRoot: env.snapshotStorageRoot, datasets });

  // 1. Finding #2 & #4: `datasets.listDatasets(access, model, {})` matches services.ts DatasetsServiceLike signature
  //    and records observed classification on returned datasets & transactions.
  const ds = await datasets.createDataset(highAccess, env.model, {
    name: 'rev-classified-ds',
    classification: { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] },
  });
  await datasets.commitTransaction(highAccess, env.model, {
    datasetId: ds.id,
    kind: 'SNAPSHOT',
    rows: [
      { id: 'R1', score: 10 },
      { id: 'R2', score: null },
    ],
  });

  const freshListAccess = await Access.load(env.db, { owner: 'rev-owner', scopes: ['ontology:read'] });
  const listed = await datasets.listDatasets(freshListAccess, env.model, {});
  assert.equal(listed.items.some(item => item.id === ds.id), true);
  assert.equal(freshListAccess.exportedClassification().sensitivity, 'CONFIDENTIAL');
  assert.equal(freshListAccess.exportedClassification().compartments.includes('PII'), true);

  const freshTxAccess = await Access.load(env.db, { owner: 'rev-owner', scopes: ['ontology:read'] });
  const txListed = await datasets.listTransactions(freshTxAccess, env.model, { datasetId: ds.id });
  assert.equal(txListed.items.length, 1);
  assert.equal(freshTxAccess.exportedClassification().sensitivity, 'CONFIDENTIAL');

  // 2. Finding #4: `createBranch` enforces ontology-level classification (`combineClassification(model.document.classification, ds.classification)`)
  const elevatedModel = Object.assign(Object.create(Object.getPrototypeOf(env.model)), env.model, {
    document: {
      ...env.model.document,
      classification: { sensitivity: 'RESTRICTED' as const, compartments: ['TOP_SECRET'] },
    },
  });
  await assert.rejects(
    () => datasets.createBranch(highAccess, elevatedModel, { datasetId: ds.id, branch: 'blocked-branch' }),
    PermissionDenied,
  );

  // 3. Finding #5a: Dataset-only DAG quarantined rows work in `listQuarantined` and fail cleanly with `InvalidInput` in `replayQuarantined`
  const outDs = await datasets.createDataset(highAccess, env.model, { name: 'rev-quarantine-out' });
  const qDagPipe = await pipelines.register(highAccess, env.model, {
    name: 'dataset-only-quarantine-dag',
    version: '1.0.0',
    definition: {
      inputs: [{ alias: 'src', kind: 'dataset', datasetId: ds.id }],
      expectations: [{ kind: 'not_null', name: 'score_present', field: 'score', onFailure: 'quarantine_row' }],
      dag: {
        nodes: [
          { id: 'in_src', kind: 'input', inputAlias: 'src' },
          { id: 'out_ds', kind: 'dataset_output', datasetId: outDs.id, branch: 'master', transactionKind: 'SNAPSHOT' },
        ],
        edges: [{ from: 'in_src', to: 'out_ds' }],
      },
    },
  });
  const qBuild = await pipelines.run(highAccess, env.model, { pipelineId: qDagPipe.id });
  assert.equal(qBuild.state, 'succeeded');
  assert.equal(qBuild.quarantinedRows, 1);

  const quarantined = await pipelines.listQuarantined(highAccess, env.model, qBuild.id);
  assert.equal(quarantined.length, 1);
  assert.equal(quarantined[0]!.datasource, 'dataset');
  assert.equal(quarantined[0]!.reasonCode, 'expectation:not_null');

  await assert.rejects(
    () =>
      pipelines.replayQuarantined(highAccess, env.model, {
        quarantinedRowIds: [quarantined[0]!.id],
        patches: { [quarantined[0]!.id]: { score: 42 } },
      }),
    InvalidInput,
  );

  // 4. Finding #5b: `replace_datasource` rejected on dataset-only and multi-datasource DAGs,
  //    and enforces `replacementExpectation` on single-ontology-sink DAGs!
  await assert.rejects(
    () =>
      pipelines.register(highAccess, env.model, {
        name: 'bad-replace-dataset-only-dag',
        version: '1.0.0',
        definition: {
          fullSyncBehavior: 'replace_datasource',
          inputs: [{ alias: 'src', kind: 'dataset', datasetId: ds.id }],
          dag: {
            nodes: [
              { id: 'in_src', kind: 'input', inputAlias: 'src' },
              { id: 'out_ds', kind: 'dataset_output', datasetId: outDs.id, branch: 'master', transactionKind: 'SNAPSHOT' },
            ],
            edges: [{ from: 'in_src', to: 'out_ds' }],
          },
        },
      }),
    InvalidInput,
  );

  await assert.rejects(
    () =>
      pipelines.register(highAccess, env.model, {
        name: 'bad-replace-multi-ds-dag',
        version: '1.0.0',
        definition: {
          fullSyncBehavior: 'replace_datasource',
          inputs: [{ alias: 'src', kind: 'dataset', datasetId: ds.id }],
          dag: {
            nodes: [
              { id: 'in_src', kind: 'input', inputAlias: 'src' },
              { id: 'out_a', kind: 'ontology_output', targetDatasource: 'PlainSummaryFeed' },
              { id: 'out_b', kind: 'ontology_output', targetDatasource: 'ClassifiedSummaryFeed' },
            ],
            edges: [
              { from: 'in_src', to: 'out_a' },
              { from: 'in_src', to: 'out_b' },
            ],
          },
        },
      }),
    InvalidInput,
  );

  // Single-ontology-sink DAG with `replace_datasource` MUST abort when a row is quarantined (`replacementExpectation`)!
  const replaceDs = await datasets.createDataset(highAccess, env.model, { name: 'rev-replace-src' });
  await datasets.commitTransaction(highAccess, env.model, {
    datasetId: replaceDs.id,
    kind: 'SNAPSHOT',
    rows: [
      { id: 'OK1', label: 'Good', amount: 10 },
      { id: 'BAD1', label: null, amount: 20 },
    ],
  });
  const replaceDag = await pipelines.register(highAccess, env.model, {
    name: 'single-sink-replace-dag',
    version: '1.0.0',
    targetDatasource: 'PlainSummaryFeed',
    definition: {
      fullSyncBehavior: 'replace_datasource',
      inputs: [{ alias: 'src', kind: 'dataset', datasetId: replaceDs.id }],
      expectations: [{ kind: 'not_null', name: 'label_req', field: 'label', onFailure: 'quarantine_row' }],
      dag: {
        nodes: [
          { id: 'in_src', kind: 'input', inputAlias: 'src' },
          { id: 'out_onto', kind: 'ontology_output', targetDatasource: 'PlainSummaryFeed' },
        ],
        edges: [{ from: 'in_src', to: 'out_onto' }],
      },
    },
  });
  const repBuild = await pipelines.run(highAccess, env.model, { pipelineId: replaceDag.id, mode: 'full' });
  assert.equal(repBuild.state, 'aborted', 'replace_datasource DAG with quarantined rows MUST abort via replacementExpectation');
  assert.equal(
    repBuild.expectationReport.some(r => r.kind === 'complete_snapshot' && !r.passed),
    true,
  );
});
