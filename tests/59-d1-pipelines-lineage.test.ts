import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { Database } from '../packages/runtime/database.js';
import { EntityResolution } from '../packages/runtime/entity-resolution.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { Lineage, Pipelines } from '../packages/runtime/pipelines.js';
import { fixture } from './platform-fixture.js';

async function drainIndexing(indexing: Indexing) {
  let processed = 0;
  while (await indexing.runOne()) processed += 1;
  return processed;
}

test('D1 PR-2 & PR-3: 100-row CRM conservation (93 emitted + 4 EntityResolution merged + 3 quarantined), targeted replay, lineage, and user_wins preservation', async t => {
  const f = await fixture();
  t.after(f.close);

  const workDir = mkdtempSync(join(tmpdir(), 'mdn-d1-crm100-'));
  const allowedDir = join(workDir, 'allowed');
  const storageDir = join(workDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  t.after(() => rmSync(workDir, { recursive: true, force: true }));

  // Grant full ingest + definition permissions to platform-owner
  await setGrants(f.db, 'platform-owner', [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
    { resource: resource(f.model.document.id, 'datasource', 'TestInventory'), permission: 'ingest_source' },
  ]);
  const access = await Access.load(f.db, { owner: 'platform-owner', scopes: ['ontology:read', 'ontology:write'] });

  // Seed canonical target objects C-001..C-004 so EntityResolution can confirm bindings for 4 duplicate external IDs
  const graph = new Objects(f.db, f.model, access);
  const er = new EntityResolution(f.db);
  for (let i = 1; i <= 4; i++) {
    const cid = `C-${String(i).padStart(3, '0')}`;
    await graph.create({ type: 'TestRecord', id: cid }, { id: cid, name: `Initial Canonical ${i}` });
    await er.bind(access, f.model, {
      source: 'TestInventory',
      externalId: `EXT-DUP-${i}`,
      target: { type: 'TestRecord', id: cid },
      expectedRevision: 0,
      reason: `Confirmed CRM duplicate of ${cid}`,
    });
  }

  // Construct exact 100-row CRM CSV:
  // - 93 valid unique rows (C-001..C-093)
  // - 4 confirmed EntityResolution duplicate rows (EXT-DUP-1..EXT-DUP-4 -> merge into C-001..C-004)
  // - 3 bad rows (2 missing primary key, 1 missing required name)
  const lines = ['ext_id,raw_name'];
  for (let i = 1; i <= 93; i++) {
    const cid = `C-${String(i).padStart(3, '0')}`;
    lines.push(`${cid},"  Customer ${i}  "`);
  }
  for (let i = 1; i <= 4; i++) {
    lines.push(`EXT-DUP-${i},"Duplicate Alias ${i}"`);
  }
  lines.push(',"Missing PK Row A"');
  lines.push(',"Missing PK Row B"');
  lines.push('C-096,""');
  writeFileSync(join(allowedDir, 'crm_100.csv'), lines.join('\n') + '\n');

  const opts = { allowedInputRoots: [allowedDir], snapshotStorageRoot: storageDir };
  const connections = new DataConnections(f.db, opts);
  const snapshots = new InputSnapshots(f.db, opts);
  const pipelines = new Pipelines(f.db, opts);
  const indexing = new Indexing(f.db);
  const lineage = new Lineage(f.db);

  await connections.register(access, f.model, {
    name: 'crm-100',
    kind: 'file_csv',
    datasource: 'TestInventory',
    config: { path: 'crm_100.csv' },
  });
  const snap = await snapshots.capture(access, f.model, {
    connectionName: 'crm-100',
    observedAt: '2026-11-30T01:00:00Z',
  });
  assert.equal(snap.rowCount, 100);

  const pipeline = await pipelines.register(access, f.model, {
    name: 'crm-customers-ingest',
    version: '1.0.0',
    targetDatasource: 'TestInventory',
    definition: {
      primaryInput: 'raw',
      inputs: [{ alias: 'raw', connectionName: 'crm-100' }],
      steps: [
        {
          id: 'trim-fields',
          kind: 'normalize',
          rules: [
            { field: 'ext_id', targetField: 'id', trim: true },
            { field: 'raw_name', targetField: 'name', trim: true, unicodeNfc: true },
          ],
        },
      ],
      entityResolution: {
        externalIdField: 'ext_id',
        primaryKeyField: 'id',
      },
      expectations: [
        { name: 'pk-present', kind: 'primary_key', field: 'id', onFailure: 'quarantine_row' },
        { name: 'name-required', kind: 'not_null', field: 'name', onFailure: 'quarantine_row' },
      ],
    },
  });

  // Dry-run preview must NOT write anything to Indexing
  const preview = await pipelines.preview(access, f.model, {
    pipelineId: pipeline.id,
    inputSnapshots: { raw: snap.id },
    sampleLimit: 5,
  });
  assert.equal(preview.inputRows, 100);
  assert.equal(preview.emittedRows, 93);
  assert.equal(preview.mergedRows, 4);
  assert.equal(preview.droppedRows, 0);
  assert.equal(preview.quarantinedRows, 3);
  assert.equal(preview.aborted, false);
  assert.equal(await drainIndexing(indexing), 0);

  // Execute formal build + drain Indexing
  const build = await pipelines.run(access, f.model, {
    pipelineId: pipeline.id,
    inputSnapshots: { raw: snap.id },
    observedAt: '2026-11-30T01:05:00Z',
  });
  assert.equal(build.state, 'succeeded');
  assert.equal(build.inputRows, 100);
  assert.equal(build.emittedRows, 93);
  assert.equal(build.mergedRows, 4);
  assert.equal(build.droppedRows, 0);
  assert.equal(build.quarantinedRows, 3);
  assert.equal(build.inputRows, build.emittedRows + build.mergedRows + build.droppedRows + build.quarantinedRows);
  assert.equal(build.indexTxIds.length, 1);

  assert.equal(await drainIndexing(indexing), 1);

  // Verify exact 93 formal objects in Ontology
  const allAfterRun = await graph.query({ type: 'TestRecord', limit: 100 });
  assert.equal(allAfterRun.items.length, 93);
  const c10 = await graph.read({ type: 'TestRecord', id: 'C-010' });
  assert.equal(c10.properties.name, 'Customer 10');

  // Verify every single input row is explainable
  const outcomes = await pipelines.listRowOutcomes(access, f.model, build.id);
  assert.equal(outcomes.length, 100);
  const mergedOutcomes = outcomes.filter(o => o.outcome === 'merged');
  assert.equal(mergedOutcomes.length, 4);
  assert.ok(mergedOutcomes.every(o => o.entityBindingRevision === 1));

  // Verify object-level and field-level lineage
  const objTrace = await lineage.traceObject(access, f.model, { type: 'TestRecord', id: 'C-010' });
  assert.equal(objTrace.records.length, 1);
  assert.equal(objTrace.records[0]!.inputSnapshotId, snap.id);
  assert.equal(objTrace.records[0]!.buildId, build.id);
  assert.equal(objTrace.records[0]!.transformVersion, 'crm-customers-ingest@1.0.0');
  assert.equal(objTrace.records[0]!.indexTxId, build.indexTxIds[0]);

  const propTrace = await lineage.traceProperty(access, f.model, 'TestRecord', 'name');
  assert.equal(propTrace.target, 'object:TestRecord:prop:name');
  assert.ok(propTrace.inputFields.includes(`snapshot:${snap.id}:col:raw_name`));

  // Manually edit 2 objects (default conflict policy is user_wins)
  const c05 = await graph.read({ type: 'TestRecord', id: 'C-005' });
  await graph.edit({ type: 'TestRecord', id: 'C-005' }, c05.revision, { name: 'Human Confirmed C-005' });
  const c06 = await graph.read({ type: 'TestRecord', id: 'C-006' });
  await graph.edit({ type: 'TestRecord', id: 'C-006' }, c06.revision, { name: 'Human Confirmed C-006' });

  // Inspect the 3 quarantined rows, patch them, and run targeted replayQuarantined
  const qRows = await pipelines.listQuarantined(access, f.model, build.id, 'open');
  assert.equal(qRows.length, 3);
  const patches: Record<string, Record<string, unknown>> = {};
  let nextMissingId = 94;
  for (const qr of qRows) {
    if (qr.reasonCode === 'expectation:primary_key') {
      patches[qr.id] = { ext_id: `C-0${nextMissingId++}` };
    } else {
      patches[qr.id] = { raw_name: 'Recovered C-096' };
    }
  }

  const replayBuild = await pipelines.replayQuarantined(access, f.model, {
    quarantinedRowIds: qRows.map(r => r.id),
    patches,
    observedAt: '2026-11-30T01:10:00Z',
    resolutionNote: 'Backfilled missing customer IDs and name after CRM review',
  });
  assert.equal(replayBuild.mode, 'replay_quarantined');
  assert.equal(replayBuild.parentBuildId, build.id);
  assert.equal(replayBuild.state, 'succeeded');
  assert.equal(replayBuild.inputRows, 3);
  assert.equal(replayBuild.emittedRows, 3);
  assert.equal(replayBuild.quarantinedRows, 0);

  assert.equal(await drainIndexing(indexing), 1);

  // Original 3 quarantined rows are now marked replayed; replaying again must fail
  assert.equal((await pipelines.listQuarantined(access, f.model, build.id, 'open')).length, 0);
  const replayedRows = await pipelines.listQuarantined(access, f.model, build.id, 'replayed');
  assert.equal(replayedRows.length, 3);
  assert.ok(replayedRows.every(r => r.replayedBuildId === replayBuild.id));
  await assert.rejects(
    () => pipelines.replayQuarantined(access, f.model, { quarantinedRowIds: [qRows[0]!.id] }),
    /already replayed/,
  );

  // Re-run original 100-row snapshot (newer observedAt) -> no duplicates AND user_wins edits remain preserved
  const rerunBuild = await pipelines.run(access, f.model, {
    pipelineId: pipeline.id,
    inputSnapshots: { raw: snap.id },
    observedAt: '2026-11-30T01:15:00Z',
  });
  assert.equal(rerunBuild.state, 'succeeded');
  assert.equal(await drainIndexing(indexing), 1);

  const allAfterReplay = await graph.query({ type: 'TestRecord', limit: 100 });
  assert.equal(allAfterReplay.items.length, 96);
  assert.equal((await graph.read({ type: 'TestRecord', id: 'C-005' })).properties.name, 'Human Confirmed C-005');
  assert.equal((await graph.read({ type: 'TestRecord', id: 'C-006' })).properties.name, 'Human Confirmed C-006');
  assert.equal((await graph.read({ type: 'TestRecord', id: 'C-096' })).properties.name, 'Recovered C-096');
});

test('D1 PR-2: multi-step filter/join/deduplicate/split, ambiguous entity quarantine, abort_build expectations, and classification upper-bound join', async t => {
  const f = await fixture();
  t.after(f.close);

  const workDir = mkdtempSync(join(tmpdir(), 'mdn-d1-steps-'));
  const allowedDir = join(workDir, 'allowed');
  const storageDir = join(workDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  t.after(() => rmSync(workDir, { recursive: true, force: true }));

  await setGrants(f.db, 'platform-owner', [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
    { resource: resource(f.model.document.id, 'datasource', 'TestInventory'), permission: 'ingest_source' },
  ]);
  await f.db.query(`INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES ('platform-owner', 'marking', 'PII') ON CONFLICT DO NOTHING`);
  const access = await Access.load(f.db, { owner: 'platform-owner', scopes: ['ontology:read', 'ontology:write'] });

  // Primary CSV (INTERNAL): includes inactive row to filter, duplicate id to deduplicate, and 2 same-name unbound companies
  writeFileSync(
    join(allowedDir, 'accounts.csv'),
    [
      'id,company,status,seq',
      'A-1,Northwind,active,1',
      'A-1,Northwind Updated,active,2',
      'A-2,Old Co,inactive,1',
      'A-3,Acme Holdings,active,1',
      'A-4,Acme Holdings,active,1',
      'A-5,Beta Corp,active,1',
    ].join('\n') + '\n',
  );
  // Secondary CSV (CONFIDENTIAL + [PII]): enrichment table
  writeFileSync(
    join(allowedDir, 'enrich.csv'),
    [
      'id,tier',
      'A-1,Enterprise',
      'A-5,Growth',
    ].join('\n') + '\n',
  );

  const opts = { allowedInputRoots: [allowedDir], snapshotStorageRoot: storageDir };
  const connections = new DataConnections(f.db, opts);
  const snapshots = new InputSnapshots(f.db, opts);
  const pipelines = new Pipelines(f.db, opts);
  const lineage = new Lineage(f.db);

  await connections.register(access, f.model, {
    name: 'accounts-src',
    kind: 'file_csv',
    config: { path: 'accounts.csv' },
    classification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await connections.register(access, f.model, {
    name: 'enrich-src',
    kind: 'file_csv',
    config: { path: 'enrich.csv' },
    classification: { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] },
  });

  const snapAccounts = await snapshots.capture(access, f.model, { connectionName: 'accounts-src', observedAt: '2026-11-30T02:00:00Z' });
  const snapEnrich = await snapshots.capture(access, f.model, { connectionName: 'enrich-src', observedAt: '2026-11-30T02:00:00Z' });

  const pipeline = await pipelines.register(access, f.model, {
    name: 'crm-enriched',
    version: '1.0.0',
    targetDatasource: 'TestInventory',
    definition: {
      primaryInput: 'accounts',
      inputs: [
        { alias: 'accounts', connectionName: 'accounts-src' },
        { alias: 'enrich', connectionName: 'enrich-src' },
      ],
      steps: [
        { id: 'only-active', kind: 'filter', predicate: { op: 'eq', field: 'status', value: 'active' }, dropReason: 'inactive_account' },
        { id: 'dedup-id', kind: 'deduplicate', keys: ['id'], orderBy: { field: 'seq', direction: 'desc' }, onDuplicate: 'merge_into_winner' },
        { id: 'join-tier', kind: 'join', rightInput: 'enrich', leftKey: 'id', rightKey: 'id', joinType: 'left', selectRight: { tier: 'name_suffix' } },
        { id: 'norm', kind: 'normalize', rules: [{ field: 'company', targetField: 'name', trim: true }] },
      ],
      entityResolution: {
        externalIdField: 'id',
        primaryKeyField: 'id',
        quarantineAmbiguousOnField: 'company',
      },
      expectations: [
        { name: 'pk-ok', kind: 'primary_key', field: 'id', onFailure: 'quarantine_row' },
      ],
    },
  });

  const build = await pipelines.run(access, f.model, {
    pipelineId: pipeline.id,
    inputSnapshots: { accounts: snapAccounts.id, enrich: snapEnrich.id },
    observedAt: '2026-11-30T02:05:00Z',
  });
  // 6 input rows: 1 dropped (inactive A-2), 1 merged (older A-1 seq=1), 2 quarantined (ambiguous Acme Holdings A-3 & A-4), 2 emitted (A-1 seq=2, A-5)
  assert.equal(build.state, 'succeeded');
  assert.equal(build.inputRows, 6);
  assert.equal(build.droppedRows, 1);
  assert.equal(build.mergedRows, 1);
  assert.equal(build.quarantinedRows, 2);
  assert.equal(build.emittedRows, 2);
  // Classification upper bound must inherit CONFIDENTIAL + [PII] from joined enrichment snapshot
  assert.deepEqual(build.outputClassification, { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] });

  const qRows = await pipelines.listQuarantined(access, f.model, build.id, 'open');
  assert.equal(qRows.length, 2);
  assert.ok(qRows.every(r => r.reasonCode === 'ambiguous_entity_identity'));
  assert.ok(qRows.every(r => r.classification.sensitivity === 'CONFIDENTIAL' && r.classification.compartments.includes('PII')));

  // Lineage traces property across join & normalize
  const trace = await lineage.traceProperty(access, f.model, 'TestRecord', 'name');
  assert.ok(trace.inputFields.includes(`snapshot:${snapAccounts.id}:col:company`));

  // Build-level row_count_bounds abort_build prevents any Indexing submission
  const strictPipeline = await pipelines.register(access, f.model, {
    name: 'crm-strict-min',
    version: '1.0.0',
    targetDatasource: 'TestInventory',
    definition: {
      primaryInput: 'accounts',
      inputs: [{ alias: 'accounts', connectionName: 'accounts-src' }],
      steps: [{ id: 'norm', kind: 'normalize', rules: [{ field: 'company', targetField: 'name', trim: true }] }],
      expectations: [
        { name: 'min-100', kind: 'row_count_bounds', minRows: 100, onFailure: 'abort_build' },
      ],
    },
  });
  const abortedBuild = await pipelines.run(access, f.model, {
    pipelineId: strictPipeline.id,
    inputSnapshots: { accounts: snapAccounts.id },
    observedAt: '2026-11-30T02:10:00Z',
  });
  assert.equal(abortedBuild.state, 'aborted');
  assert.equal(abortedBuild.emittedRows, 0);
  assert.deepEqual(abortedBuild.indexTxIds, []);
  assert.equal(abortedBuild.inputRows, abortedBuild.emittedRows + abortedBuild.mergedRows + abortedBuild.droppedRows + abortedBuild.quarantinedRows);
});

test('D1 PR-2 & PR-3: Organizations (org:<id>) pipeline execution, Indexing.runOne actor_owner, and PostgreSQL Owner RLS', async t => {
  const f = await fixture();
  let roleName: string | undefined;
  let isolatedDb: Database | undefined;
  const workDir = mkdtempSync(join(tmpdir(), 'mdn-d1-org-rls-'));
  const allowedDir = join(workDir, 'allowed');
  const storageDir = join(workDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  writeFileSync(join(allowedDir, 'org_crm.csv'), 'id,name\nORG-1,Org Alpha\n,Bad Row\n');

  t.after(async () => {
    rmSync(workDir, { recursive: true, force: true });
    if (isolatedDb) await isolatedDb.close();
    if (roleName) {
      await f.db.query(`REVOKE ALL ON ALL TABLES IN SCHEMA ${f.db.schema} FROM "${roleName}"`).catch(() => {});
      await f.db.query(`REVOKE ALL ON ALL SEQUENCES IN SCHEMA ${f.db.schema} FROM "${roleName}"`).catch(() => {});
      await f.db.query(`REVOKE ALL ON SCHEMA ${f.db.schema} FROM "${roleName}"`).catch(() => {});
      await f.db.query(`DROP ROLE IF EXISTS "${roleName}"`).catch(() => {});
    }
    await f.close();
  });

  const orgs = new Organizations(f.db);
  await setGrants(f.db, 'alice', [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
    { resource: resource(f.model.document.id, 'datasource', 'TestInventory'), permission: 'ingest_source' },
  ]);
  await setGrants(f.db, 'bob', businessGrants(f.model));
  await setGrants(f.db, 'charlie', businessGrants(f.model));
  await f.db.query(`INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES ('alice', 'marking', 'PII') ON CONFLICT DO NOTHING`);

  const adminAlice = await Access.load(f.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
  await orgs.create(adminAlice, {
    id: 'crm-org',
    displayName: 'CRM Org',
    members: [
      { memberOwner: 'alice', role: 'editor' },
      { memberOwner: 'bob', role: 'viewer' },
    ],
  });

  await installOwnerIsolation(f.db);
  roleName = 'rls_p2_' + randomUUID().replaceAll('-', '').slice(0, 12);
  await f.db.query(`
    CREATE ROLE "${roleName}" LOGIN PASSWORD 'rls-secret' NOSUPERUSER NOBYPASSRLS;
    GRANT USAGE ON SCHEMA ${f.db.schema} TO "${roleName}";
    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${f.db.schema} TO "${roleName}";
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${f.db.schema} TO "${roleName}";
  `);
  const rlsUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  rlsUrl.username = roleName;
  rlsUrl.password = 'rls-secret';
  isolatedDb = new Database(rlsUrl.toString(), f.schema, f.db.runtimeId, undefined, true);
  await assertOwnerIsolation(isolatedDb);

  const loadIso = (owner: string) =>
    isolatedDb!.withOwner(owner, () => Access.load(isolatedDb!, { owner, scopes: ['ontology:read', 'ontology:write'] }));

  const opts = { allowedInputRoots: [allowedDir], snapshotStorageRoot: storageDir };
  const isoConns = new DataConnections(isolatedDb, opts);
  const isoSnaps = new InputSnapshots(isolatedDb, opts);
  const isoPipelines = new Pipelines(isolatedDb, opts);
  const isoLineage = new Lineage(isolatedDb);

  const aliceOrg = (await loadIso('alice')).forOrganization('crm-org');
  await isoConns.register(aliceOrg, f.model, {
    name: 'org-crm-csv',
    kind: 'file_csv',
    datasource: 'TestInventory',
    config: { path: 'org_crm.csv' },
    classification: { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] },
  });
  const snap = await isoSnaps.capture(aliceOrg, f.model, {
    connectionName: 'org-crm-csv',
    observedAt: '2026-11-30T03:00:00Z',
  });
  const pipe = await isoPipelines.register(aliceOrg, f.model, {
    name: 'org-crm-pipe',
    version: '1.0.0',
    targetDatasource: 'TestInventory',
    definition: {
      primaryInput: 'src',
      inputs: [{ alias: 'src', connectionName: 'org-crm-csv' }],
      steps: [],
      expectations: [{ name: 'pk', kind: 'primary_key', field: 'id', onFailure: 'quarantine_row' }],
    },
  });

  const build = await isoPipelines.run(aliceOrg, f.model, {
    pipelineId: pipe.id,
    inputSnapshots: { src: snap.id },
    observedAt: '2026-11-30T03:05:00Z',
  });
  assert.equal(build.owner, 'org:crm-org');
  assert.equal(build.emittedRows, 1);
  assert.equal(build.quarantinedRows, 1);

  // Indexing.runOne() runs with isolatedDb under active PostgreSQL RLS using persisted actor_owner!
  const isoIndexing = new Indexing(isolatedDb);
  assert.equal(await drainIndexing(isoIndexing), 1);

  // Verify object landed in org:crm-org and is readable by Alice under RLS
  const aliceGraph = new Objects(isolatedDb, f.model, aliceOrg);
  const orgObj = await isolatedDb.withOwner('alice', () => aliceGraph.read({ type: 'TestRecord', id: 'ORG-1' }));
  assert.equal(orgObj.properties.name, 'Org Alpha');

  // Bob (org viewer WITHOUT PII marking) cannot view PII build or quarantined rows
  const bobOrg = (await loadIso('bob')).forOrganization('crm-org');
  await assert.rejects(() => isoPipelines.getBuild(bobOrg, f.model, build.id), /markings/i);
  await assert.rejects(() => isoPipelines.listQuarantined(bobOrg, f.model, build.id), /markings/i);

  // Grant PII marking to Bob -> Bob (viewer) can read build, quarantined rows, and lineage, but CANNOT run or replay
  await f.db.query(`INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES ('bob', 'marking', 'PII') ON CONFLICT DO NOTHING`);
  const bobMarked = (await loadIso('bob')).forOrganization('crm-org');
  const bobQRows = await isoPipelines.listQuarantined(bobMarked, f.model, build.id);
  assert.equal(bobQRows.length, 1);
  const bobTrace = await isoLineage.traceObject(bobMarked, f.model, { type: 'TestRecord', id: 'ORG-1' });
  assert.equal(bobTrace.records.length, 1);

  await assert.rejects(
    () => isoPipelines.replayQuarantined(bobMarked, f.model, { quarantinedRowIds: [bobQRows[0]!.id], patches: { [bobQRows[0]!.id]: { id: 'ORG-2' } } }),
    /Write access denied/,
  );

  // Outsider Charlie sees 0 rows across all pipeline tables under PostgreSQL RLS
  const rlsDb = isolatedDb;
  for (const tbl of ['pipeline_definitions', 'pipeline_builds', 'quarantined_rows', 'pipeline_row_outcomes', 'lineage_edges']) {
    const q = await rlsDb.withOwner('charlie', () =>
      rlsDb.query<{ cnt: number }>(`SELECT count(*)::int AS cnt FROM ${f.db.schema}.${tbl}`),
    );
    assert.equal(q.rows[0]!.cnt, 0, `Outsider should see 0 rows in ${tbl}`);
  }
});
