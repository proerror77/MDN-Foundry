import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { DataConnections, InputSnapshots, parseCsvRecordsWithLines } from '../packages/runtime/data-connections.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { EntityResolution } from '../packages/runtime/entity-resolution.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { Metadata } from '../packages/runtime/metadata.js';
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

const classifiedDefinition: OntologyDocument = {
  id: 'ClassifiedPipelineFixture',
  version: '1',
  objectTypes: [
    {
      apiName: 'ClassifiedCustomer',
      displayName: 'Classified Customer',
      description: 'Customer with dynamic row classification',
      primaryKey: 'id',
      titleProperty: 'name',
      classificationProperty: 'dataClassification',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: true },
        tier: { description: 'Tier', schema: { type: 'string' }, required: false },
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
      apiName: 'UnclassifiedCustomer',
      displayName: 'Unclassified Customer',
      description: 'Customer without classification property',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: true },
      },
      interfaces: {},
    },
  ],
  interfaceTypes: [],
  linkTypes: [],
  actionTypes: [],
  functionTypes: [
    {
      apiName: 'ReadClassified',
      description: 'Synthetic classified source',
      parameters: { type: 'object' },
      returns: { type: 'object' },
      source: 'ClassifiedSrc',
    },
    {
      apiName: 'EnrichCustomerRow',
      description: 'Synthetic row transform function',
      parameters: { type: 'object' },
      returns: { type: 'object' },
    },
  ],
  dataSources: [
    {
      apiName: 'ClassifiedInventory',
      objectType: 'ClassifiedCustomer',
      function: 'ReadClassified',
      properties: {
        id: 'id',
        name: 'name',
        tier: 'tier',
        dataClassification: 'dataClassification',
      },
    },
    {
      apiName: 'UnclassifiedInventory',
      objectType: 'UnclassifiedCustomer',
      function: 'ReadClassified',
      properties: {
        id: 'id',
        name: 'name',
      },
    },
    {
      apiName: 'NestedPathInventory',
      objectType: 'UnclassifiedCustomer',
      function: 'ReadClassified',
      properties: {
        id: 'customer.id',
        name: 'name',
      },
    },
  ],
};

async function classifiedFixture() {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const schema = 'eigos_d1_cls_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema);
  const close = async () => {
    try { await db.query('DROP SCHEMA IF EXISTS ' + db.schema + ' CASCADE'); }
    finally { await db.close(); }
  };
  try {
    await initializeDatabase(db);
    const metadata = new Metadata(db, classifiedDefinition.id);
    const capabilities = assembleRuntime(
      db,
      classifiedDefinition.functionTypes,
      new Map<string, (input: Record<string, unknown>) => Promise<Record<string, unknown>>>([
        ['ReadClassified', async () => ({})],
        ['EnrichCustomerRow', async (input: Record<string, unknown>) => ({ name: `FX:${String(input.company ?? '')}` })],
      ]),
      new Map([
        ['ClassifiedInventory', { async assertCurrent() {}, async apply() { throw new Error('Unexpected'); } }],
        ['UnclassifiedInventory', { async assertCurrent() {}, async apply() { throw new Error('Unexpected'); } }],
        ['NestedPathInventory', { async assertCurrent() {}, async apply() { throw new Error('Unexpected'); } }],
      ]),
    );
    await setGrants(db, 'publisher', [{ resource: classifiedDefinition.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(classifiedDefinition, capabilities, publisher);
    return { db, schema, metadata, capabilities, model, close };
  } catch (error) {
    await close();
    throw error;
  }
}

test('D1 PR-2 & PR-3: 100-row CRM conservation (93 emitted + 4 EntityResolution merged + 3 quarantined), targeted replay, lineage, and user_wins preservation', async t => {
  const f = await fixture();
  t.after(f.close);

  const workDir = mkdtempSync(join(tmpdir(), 'mdn-d1-crm100-'));
  const allowedDir = join(workDir, 'allowed');
  const storageDir = join(workDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  t.after(() => rmSync(workDir, { recursive: true, force: true }));

  await setGrants(f.db, 'platform-owner', [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
    { resource: resource(f.model.document.id, 'datasource', 'TestInventory'), permission: 'ingest_source' },
  ]);
  const access = await Access.load(f.db, { owner: 'platform-owner', scopes: ['ontology:read', 'ontology:write'] });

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

  // Exact 100-row CRM CSV: 93 unique + 4 EntityResolution duplicates + 3 bad rows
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

  const allAfterRun = await graph.query({ type: 'TestRecord', limit: 100 });
  assert.equal(allAfterRun.items.length, 93);
  const c10 = await graph.read({ type: 'TestRecord', id: 'C-010' });
  assert.equal(c10.properties.name, 'Customer 10');

  const outcomes = await pipelines.listRowOutcomes(access, f.model, build.id);
  assert.equal(outcomes.length, 100);
  const mergedOutcomes = outcomes.filter(o => o.outcome === 'merged');
  assert.equal(mergedOutcomes.length, 4);
  assert.ok(mergedOutcomes.every(o => o.entityBindingRevision === 1));

  // Object-level & field-level lineage
  const objTrace = await lineage.traceObject(access, f.model, { type: 'TestRecord', id: 'C-010' });
  assert.equal(objTrace.records.length, 1);
  assert.equal(objTrace.records[0]!.inputSnapshotId, snap.id);
  assert.equal(objTrace.records[0]!.buildId, build.id);
  assert.equal(objTrace.records[0]!.transformVersion, 'crm-customers-ingest@1.0.0');
  assert.equal(objTrace.records[0]!.indexTxId, build.indexTxIds[0]);

  const propTrace = await lineage.traceProperty(access, f.model, 'TestRecord', 'name');
  assert.equal(propTrace.target, 'object:TestRecord:prop:name');
  assert.ok(propTrace.inputFields.includes(`snapshot:${snap.id}:col:raw_name`));

  // Manually edit 2 objects (user_wins)
  const c05 = await graph.read({ type: 'TestRecord', id: 'C-005' });
  await graph.edit({ type: 'TestRecord', id: 'C-005' }, c05.revision, { name: 'Human Confirmed C-005' });
  const c06 = await graph.read({ type: 'TestRecord', id: 'C-006' });
  await graph.edit({ type: 'TestRecord', id: 'C-006' }, c06.revision, { name: 'Human Confirmed C-006' });

  // Patch & replay the 3 quarantined rows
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

  assert.equal((await pipelines.listQuarantined(access, f.model, build.id, 'open')).length, 0);
  const replayedRows = await pipelines.listQuarantined(access, f.model, build.id, 'replayed');
  assert.equal(replayedRows.length, 3);
  assert.ok(replayedRows.every(r => r.replayedBuildId === replayBuild.id));
  await assert.rejects(
    () => pipelines.replayQuarantined(access, f.model, { quarantinedRowIds: [qRows[0]!.id] }),
    /already replayed/,
  );

  // Re-run original 100-row snapshot -> zero duplicates & user_wins preserved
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

test('D1 PR-2 & PR-3: classification preservation & fail-closed guard, multi-step transforms, ambiguity replay, superseding failed replays, deferred merge quarantine, dotted mapping, Wasm lineage, and physical CSV lines', async t => {
  const f = await classifiedFixture();
  t.after(f.close);

  // Regression: physical CSV line numbers across multiline quoted fields and blank lines
  const multilineCsv = 'id,note\n1,"line two\nline three"\n\n2,"line five"\n';
  const parsedLines = parseCsvRecordsWithLines(multilineCsv);
  assert.deepEqual(parsedLines.map(r => r.startLine), [1, 2, 5]);

  const workDir = mkdtempSync(join(tmpdir(), 'mdn-d1-steps-'));
  const allowedDir = join(workDir, 'allowed');
  const storageDir = join(workDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  t.after(() => rmSync(workDir, { recursive: true, force: true }));

  await setGrants(f.db, 'platform-owner', [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
    { resource: resource(f.model.document.id, 'datasource', 'ClassifiedInventory'), permission: 'ingest_source' },
    { resource: resource(f.model.document.id, 'datasource', 'UnclassifiedInventory'), permission: 'ingest_source' },
    { resource: resource(f.model.document.id, 'datasource', 'NestedPathInventory'), permission: 'ingest_source' },
  ]);
  await f.db.query(`INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES ('platform-owner', 'marking', 'PII') ON CONFLICT DO NOTHING`);
  const access = await Access.load(f.db, { owner: 'platform-owner', scopes: ['ontology:read', 'ontology:write'] });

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
      'A-6,Valid Older,active,1',
      'A-6,,active,2',
    ].join('\n') + '\n',
  );
  writeFileSync(
    join(allowedDir, 'enrich.csv'),
    ['id,tier', 'A-1,Enterprise', 'A-3,MidMarket', 'A-5,Growth'].join('\n') + '\n',
  );

  const opts = { allowedInputRoots: [allowedDir], snapshotStorageRoot: storageDir, functions: f.capabilities.functions };
  const connections = new DataConnections(f.db, opts);
  const snapshots = new InputSnapshots(f.db, opts);
  const pipelines = new Pipelines(f.db, opts);
  const indexing = new Indexing(f.db);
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

  // P1 Regression: writing CONFIDENTIAL[PII] joined input into UnclassifiedCustomer MUST FAIL CLOSED
  const unsafePipeline = await pipelines.register(access, f.model, {
    name: 'unsafe-downgrade',
    version: '1.0.0',
    targetDatasource: 'UnclassifiedInventory',
    definition: {
      primaryInput: 'accounts',
      inputs: [
        { alias: 'accounts', connectionName: 'accounts-src' },
        { alias: 'enrich', connectionName: 'enrich-src' },
      ],
      steps: [
        { id: 'join-tier', kind: 'join', rightInput: 'enrich', leftKey: 'id', rightKey: 'id', joinType: 'left', selectRight: { tier: 'tier' } },
        { id: 'norm', kind: 'normalize', rules: [{ field: 'company', targetField: 'name', trim: true }] },
      ],
      expectations: [],
    },
  });
  await assert.rejects(
    () => pipelines.run(access, f.model, {
      pipelineId: unsafePipeline.id,
      inputSnapshots: { accounts: snapAccounts.id, enrich: snapEnrich.id },
      observedAt: '2026-11-30T02:02:00Z',
    }),
    /cannot preserve input classification/i,
  );

  // ClassifiedCustomer carries mapped classificationProperty -> succeeds and preserves CONFIDENTIAL[PII] on emitted objects!
  const safePipeline = await pipelines.register(access, f.model, {
    name: 'crm-classified-enriched',
    version: '1.0.0',
    targetDatasource: 'ClassifiedInventory',
    definition: {
      primaryInput: 'accounts',
      inputs: [
        { alias: 'accounts', connectionName: 'accounts-src' },
        { alias: 'enrich', connectionName: 'enrich-src' },
      ],
      steps: [
        { id: 'only-active', kind: 'filter', predicate: { op: 'eq', field: 'status', value: 'active' }, dropReason: 'inactive_account' },
        { id: 'dedup-id', kind: 'deduplicate', keys: ['id'], orderBy: { field: 'seq', direction: 'desc' }, onDuplicate: 'merge_into_winner' },
        { id: 'join-tier', kind: 'join', rightInput: 'enrich', leftKey: 'id', rightKey: 'id', joinType: 'left', selectRight: { tier: 'tier' } },
        { id: 'norm', kind: 'normalize', rules: [{ field: 'company', targetField: 'name', trim: true }] },
      ],
      entityResolution: {
        externalIdField: 'id',
        primaryKeyField: 'id',
        quarantineAmbiguousOnField: 'company',
      },
      expectations: [
        { name: 'pk-ok', kind: 'primary_key', field: 'id', onFailure: 'quarantine_row' },
        { name: 'name-ok', kind: 'not_null', field: 'name', onFailure: 'quarantine_row' },
      ],
    },
  });

  const build = await pipelines.run(access, f.model, {
    pipelineId: safePipeline.id,
    inputSnapshots: { accounts: snapAccounts.id, enrich: snapEnrich.id },
    observedAt: '2026-11-30T02:05:00Z',
  });
  // 8 input rows:
  // - 1 dropped (A-2 inactive)
  // - 1 merged (A-1 seq=1 merged into validated winner A-1 seq=2)
  // - 2 emitted (A-1 seq=2, A-5)
  // - 4 quarantined: A-3 & A-4 (ambiguous_entity_identity), A-6 seq=2 (not_null winner failure) + A-6 seq=1 (merge_target_failed!)
  assert.equal(build.state, 'succeeded');
  assert.equal(build.inputRows, 8);
  assert.equal(build.droppedRows, 1);
  assert.equal(build.mergedRows, 1);
  assert.equal(build.emittedRows, 2);
  assert.equal(build.quarantinedRows, 4);
  assert.deepEqual(build.outputClassification, { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] });

  assert.equal(await drainIndexing(indexing), 1);

  // Verify emitted ClassifiedCustomer carries CONFIDENTIAL[PII] and is blocked under INTERNAL model egress clearance!
  const graph = new Objects(f.db, f.model, access);
  const a1 = await graph.read({ type: 'ClassifiedCustomer', id: 'A-1' });
  assert.deepEqual(a1.properties.dataClassification, { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] });
  assert.equal(a1.properties.tier, 'Enterprise');
  await assert.rejects(
    () => access.measureEgress(
      () => graph.read({ type: 'ClassifiedCustomer', id: 'A-1' }),
      { sensitivity: 'INTERNAL', compartments: [] },
    ),
    /denied/i,
  );

  // Verify deferred merge quarantine: A-6 seq=1 was quarantined as merge_target_failed instead of falsely merged
  const qRows = await pipelines.listQuarantined(access, f.model, build.id, 'open');
  assert.ok(qRows.some(r => r.reasonCode === 'merge_target_failed'));

  // P1 & P2 Regressions on partial replay of ambiguous row:
  // Replaying ONLY A-3 unchanged MUST STILL quarantine as ambiguous_entity_identity, supersede old row, AND preserve secondary snapshots!
  const ambA3 = qRows.find(r => r.reasonCode === 'ambiguous_entity_identity' && r.rawRow.id === 'A-3')!;
  const failedReplay = await pipelines.replayQuarantined(access, f.model, {
    quarantinedRowIds: [ambA3.id],
    observedAt: '2026-11-30T02:06:00Z',
  });
  assert.equal(failedReplay.emittedRows, 0);
  assert.equal(failedReplay.quarantinedRows, 1);
  // Secondary snapshot (enrich) MUST be retained in replay build metadata for chained retries!
  assert.ok(failedReplay.inputSnapshotIds.includes(snapEnrich.id));
  // Original quarantine row MUST be superseded ('dismissed') so only ONE open record exists!
  const oldAfterFailed = await pipelines.listQuarantined(access, f.model, build.id, 'dismissed');
  assert.ok(oldAfterFailed.some(r => r.id === ambA3.id && r.resolutionNote?.startsWith('superseded_by:')));
  await assert.rejects(
    () => pipelines.replayQuarantined(access, f.model, { quarantinedRowIds: [ambA3.id] }),
    /already dismissed/,
  );

  // Chained replay from failedReplay's new open row with disambiguated company name recovers BOTH row AND joined tier='MidMarket'!
  const newOpenA3 = (await pipelines.listQuarantined(access, f.model, failedReplay.id, 'open'))[0]!;
  const recoveredA3 = await pipelines.replayQuarantined(access, f.model, {
    quarantinedRowIds: [newOpenA3.id],
    patches: { [newOpenA3.id]: { company: 'Acme Holdings West' } },
    observedAt: '2026-11-30T02:07:00Z',
  });
  assert.equal(recoveredA3.emittedRows, 1);
  assert.equal(await drainIndexing(indexing), 1);
  const a3Obj = await graph.read({ type: 'ClassifiedCustomer', id: 'A-3' });
  assert.equal(a3Obj.properties.tier, 'MidMarket');

  // Regression: dotted datasource mapping ('customer.id') rejects flat literal key 'customer.id' & quarantines instead of failing build
  writeFileSync(join(allowedDir, 'dotted.csv'), 'customer.id,name\nFLAT-1,Flat Key\n');
  await connections.register(access, f.model, {
    name: 'dotted-src',
    kind: 'file_csv',
    config: { path: 'dotted.csv' },
  });
  const snapDotted = await snapshots.capture(access, f.model, { connectionName: 'dotted-src', observedAt: '2026-11-30T02:08:00Z' });
  const dottedPipe = await pipelines.register(access, f.model, {
    name: 'dotted-path-test',
    version: '1.0.0',
    targetDatasource: 'NestedPathInventory',
    definition: {
      primaryInput: 'src',
      inputs: [{ alias: 'src', connectionName: 'dotted-src' }],
      steps: [],
      expectations: [],
    },
  });
  const dottedBuild = await pipelines.run(access, f.model, {
    pipelineId: dottedPipe.id,
    inputSnapshots: { src: snapDotted.id },
    observedAt: '2026-11-30T02:08:30Z',
  });
  assert.equal(dottedBuild.state, 'succeeded');
  assert.equal(dottedBuild.emittedRows, 0);
  assert.equal(dottedBuild.quarantinedRows, 1);

  // Regression: wasm_row_transform omitting inputFields records implicit upstream input fields in lineage
  const fxPipe = await pipelines.register(access, f.model, {
    name: 'fx-implicit-lineage',
    version: '1.0.0',
    targetDatasource: 'UnclassifiedInventory',
    definition: {
      primaryInput: 'accounts',
      inputs: [{ alias: 'accounts', connectionName: 'accounts-src' }],
      steps: [
        { id: 'only-a5', kind: 'filter', predicate: { op: 'eq', field: 'id', value: 'A-5' }, dropReason: 'other' },
        { id: 'fx-step', kind: 'wasm_row_transform', functionName: 'EnrichCustomerRow', outputFields: ['name'] },
      ],
      expectations: [],
    },
  });
  const fxBuild = await pipelines.run(access, f.model, {
    pipelineId: fxPipe.id,
    inputSnapshots: { accounts: snapAccounts.id },
    observedAt: '2026-11-30T02:09:00Z',
  });
  assert.equal(fxBuild.emittedRows, 1);
  const fxTrace = await lineage.traceProperty(access, f.model, 'UnclassifiedCustomer', 'name');
  assert.ok(fxTrace.inputFields.includes(`snapshot:${snapAccounts.id}:col:company`));

  // Build-level row_count_bounds abort_build prevents any Indexing submission
  const strictPipeline = await pipelines.register(access, f.model, {
    name: 'crm-strict-min',
    version: '1.0.0',
    targetDatasource: 'UnclassifiedInventory',
    definition: {
      primaryInput: 'accounts',
      inputs: [{ alias: 'accounts', connectionName: 'accounts-src' }],
      steps: [{ id: 'norm', kind: 'normalize', rules: [{ field: 'company', targetField: 'name', trim: true }] }],
      expectations: [{ name: 'min-100', kind: 'row_count_bounds', minRows: 100, onFailure: 'abort_build' }],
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
  const f = await classifiedFixture();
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
    { resource: resource(f.model.document.id, 'datasource', 'ClassifiedInventory'), permission: 'ingest_source' },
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
    datasource: 'ClassifiedInventory',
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
    targetDatasource: 'ClassifiedInventory',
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

  const isoIndexing = new Indexing(isolatedDb);
  assert.equal(await drainIndexing(isoIndexing), 1);

  const aliceGraph = new Objects(isolatedDb, f.model, aliceOrg);
  const orgObj = await isolatedDb.withOwner('alice', () => aliceGraph.read({ type: 'ClassifiedCustomer', id: 'ORG-1' }));
  assert.equal(orgObj.properties.name, 'Org Alpha');
  assert.deepEqual(orgObj.properties.dataClassification, { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] });

  // Bob (org viewer WITHOUT PII marking) cannot view PII build or quarantined rows
  const bobOrg = (await loadIso('bob')).forOrganization('crm-org');
  await assert.rejects(() => isoPipelines.getBuild(bobOrg, f.model, build.id), /markings/i);
  await assert.rejects(() => isoPipelines.listQuarantined(bobOrg, f.model, build.id), /markings/i);

  // Grant PII marking to Bob -> Bob (viewer) can read build, quarantined rows, and lineage, but CANNOT run or replay
  await f.db.query(`INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES ('bob', 'marking', 'PII') ON CONFLICT DO NOTHING`);
  const bobMarked = (await loadIso('bob')).forOrganization('crm-org');
  const bobQRows = await isoPipelines.listQuarantined(bobMarked, f.model, build.id);
  assert.equal(bobQRows.length, 1);
  const bobTrace = await isoLineage.traceObject(bobMarked, f.model, { type: 'ClassifiedCustomer', id: 'ORG-1' });
  assert.equal(bobTrace.records.length, 1);

  await assert.rejects(
    () => isoPipelines.replayQuarantined(bobMarked, f.model, { quarantinedRowIds: [bobQRows[0]!.id], patches: { [bobQRows[0]!.id]: { id: 'ORG-2' } } }),
    /Write access denied/,
  );

  const rlsDb = isolatedDb;
  for (const tbl of ['pipeline_definitions', 'pipeline_builds', 'quarantined_rows', 'pipeline_row_outcomes', 'lineage_edges']) {
    const q = await rlsDb.withOwner('charlie', () =>
      rlsDb.query<{ cnt: number }>(`SELECT count(*)::int AS cnt FROM ${f.db.schema}.${tbl}`),
    );
    assert.equal(q.rows[0]!.cnt, 0, `Outsider should see 0 rows in ${tbl}`);
  }
});

test('authoritative full builds retract only the datasource contribution and preserve prior state on incomplete input', async t => {
  const f = await fixture();
  t.after(f.close);
  const dir = mkdtempSync(join(tmpdir(), 'mdn-authoritative-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const path = join(dir, 'input.csv');
  const opts = { allowedInputRoots: [dir], snapshotStorageRoot: join(dir, 'snapshots') };
  const snapshots = new InputSnapshots(f.db, opts);
  const pipelines = new Pipelines(f.db, opts);
  const index = new Indexing(f.db);
  const graph = new Objects(f.db, f.model, f.access);
  await setGrants(f.db, 'platform-owner', [
    ...businessGrants(f.model), { resource: f.model.document.id, permission: 'edit_definition' },
    { resource: resource(f.model.document.id, 'datasource', 'TestInventory'), permission: 'ingest_source' },
  ]);
  await f.access.refresh();
  writeFileSync(path, 'id,name\n');
  await new DataConnections(f.db, opts).register(f.access, f.model, {
    name: 'inventory', datasource: 'TestInventory', kind: 'file_csv', config: { path },
  });
  async function register(name: string, authoritative: boolean) {
    return pipelines.register(f.access, f.model, {
      name, version: '1.0.0', targetDatasource: 'TestInventory', definition: {
        ...(authoritative ? { fullSyncBehavior: 'replace_datasource' } : {}),
        primaryInput: 'raw', inputs: [{ alias: 'raw', connectionName: 'inventory' }],
        expectations: [{ name: 'key', kind: 'primary_key', field: 'id', onFailure: 'quarantine_row' }],
      },
    });
  }
  const replace = await register('replace', true), legacy = await register('legacy', false);
  const time = (second: number) => new Date(Date.UTC(2026, 0, 1, 0, 0, second)).toISOString();
  async function capture(body: string, second: number, partial = false) {
    writeFileSync(path, 'id,name\n' + body);
    return snapshots.capture(f.access, f.model, {
      connectionName: 'inventory', observedAt: time(second), ...(partial ? { watermarkFrom: 'previous' } : {}),
    });
  }
  const build = (snap: {id: string; observedAt: string}, pipeline = replace, mode = 'full') =>
    pipelines.run(f.access, f.model, { pipelineId: pipeline.id, inputSnapshots: { raw: snap.id }, mode, observedAt: snap.observedAt });
  const ids = async () => (await graph.query({ type: 'TestRecord', limit: 100 })).items.map(o => o.properties.id).sort();
  const ref = (id: string) => ({ type: 'TestRecord', id });

  // A pre-upgrade/upsert pipeline already owns this source's data. A different source contributes to C.
  await build(await capture('A,Alpha\nB,Beta\nC,CRM\n', 1), legacy);
  await build(await capture('A,Alpha v2\n', 2), legacy);
  await drainIndexing(index);
  assert.deepEqual(await ids(), ['A','B','C']);
  await graph.ingestBatch([{ ref: ref('C'), properties: {id: 'C', name: 'Other source'} }], 'AnotherSource', time(0));
  const a = await graph.read(ref('A'));
  await graph.edit(ref('A'), a.revision, { name: 'User edit' });
  const rejected = await build(await capture('A,Changed\n,Malformed\n', 3));
  assert.equal(rejected.state, 'aborted');
  assert.deepEqual(rejected.indexTxIds, []);
  assert.ok(rejected.expectationReport.some(check => check.kind === 'complete_snapshot' && !check.passed));
  const partial = await capture('A,Filtered\n', 4, true);
  assert.equal((await build(partial)).state, 'aborted');
  assert.equal((await build(partial, replace, 'incremental')).state, 'succeeded');
  await drainIndexing(index);
  assert.deepEqual(await ids(), ['A','B','C']);

  const full = await capture('A,Latest\n', 6);
  const stale = await capture('D,Delayed\n', 5);
  await build(full);
  await pipelines.run(f.access, f.model, {
    pipelineId: replace.id, inputSnapshots: { raw: stale.id }, stream: 'delayed-snapshot',
  });
  await Promise.all([drainIndexing(index), drainIndexing(new Indexing(f.db))]);
  assert.deepEqual(await ids(), ['A','C']);
  assert.equal((await graph.read(ref('A'))).properties.name, 'User edit');
  assert.equal((await graph.read(ref('C'))).properties.name, 'Other source');
  await build(full);
  await build(stale, replace, 'incremental');
  await drainIndexing(index);
  assert.deepEqual(await ids(), ['A','C']);
  const empty = await capture('', 7);
  const canceled = await build(empty);
  await index.cancel(f.access, f.model, canceled.indexTxIds[0]!);
  await drainIndexing(index);
  assert.deepEqual(await ids(), ['A','C']);
  await build(empty);
  await drainIndexing(index);
  assert.deepEqual(await ids(), ['C']);

  // Simulate an interrupted staged build. The indexer may have processed rows before it detects
  // the count mismatch; neither those writes nor the snapshot watermark may commit.
  const repaired = await build(await capture('D,Delta\nE,Echo\n', 8));
  const indexTxId = repaired.indexTxIds[0]!;
  await f.db.query(`UPDATE ${f.db.schema}.pipeline_row_outcomes SET index_payload=NULL WHERE build_id=$1 AND object_id='E'`, [repaired.id]);
  await drainIndexing(index);
  assert.equal((await index.inspect(f.access, f.model, indexTxId)).state, 'failed');
  assert.deepEqual(await ids(), ['C']);
  await f.db.query(`UPDATE ${f.db.schema}.pipeline_row_outcomes SET index_payload=$2 WHERE build_id=$1 AND object_id='E'`,
    [repaired.id, { id: 'E', name: 'Echo' }]);
  await index.retry(f.access, f.model, indexTxId);
  await drainIndexing(index);
  assert.equal((await index.inspect(f.access, f.model, indexTxId)).state, 'applied');
  assert.deepEqual(await ids(), ['C','D','E']);
});

test('single-page HTTP responses require positive whole-export evidence before a full replacement', async t => {
  const f = await fixture();
  t.after(f.close);
  const dir = mkdtempSync(join(tmpdir(), 'mdn-http-coverage-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  let payload: unknown, status = 200;
  let headers: Record<string, string> = {};
  const opts = {
    snapshotStorageRoot: dir, allowLocalHttp: true,
    httpFetch: async () => new Response(JSON.stringify(payload), { status, headers }),
  };
  const connections = new DataConnections(f.db, opts), snapshots = new InputSnapshots(f.db, opts);
  const pipelines = new Pipelines(f.db, opts), index = new Indexing(f.db);
  await setGrants(f.db, 'platform-owner', [
    ...businessGrants(f.model), { resource: f.model.document.id, permission: 'edit_definition' },
    { resource: resource(f.model.document.id, 'datasource', 'TestInventory'), permission: 'ingest_source' },
  ]);
  await f.access.refresh();
  const config = { url: 'http://127.0.0.1/feed', itemsPath: 'items' };
  const connection = { name: 'feed', kind: 'http_json', datasource: 'TestInventory' };
  await connections.register(f.access, f.model, { ...connection, config });
  const pipeline = await pipelines.register(f.access, f.model, {
    name: 'load-http', version: '1.0.0', targetDatasource: 'TestInventory',
    definition: { fullSyncBehavior: 'replace_datasource', primaryInput: 'raw', inputs: [{ alias: 'raw', connectionName: 'feed' }] },
  });
  let second = 0;
  const capture = (input: { observedAt?: string; watermarkFrom?: string } = {}) => snapshots.capture(f.access, f.model, {
    connectionName: 'feed', observedAt: new Date(Date.UTC(2026, 0, 1, 0, 0, ++second)).toISOString(), ...input,
  });
  const run = (id: string) => pipelines.run(f.access, f.model, { pipelineId: pipeline.id, inputSnapshots: { raw: id } });
  const pair = [{ id: 'A', name: 'Alpha' }, { id: 'B', name: 'Beta' }];
  payload = { items: pair, export: { complete: true, total: 2 } };
  const legacy = await capture();
  assert.equal(legacy.completeInput, false);
  assert.equal((await run(legacy.id)).state, 'aborted');
  await connections.register(f.access, f.model, {
    ...connection, config: { ...config, completeExport: { completePath: 'export.complete', totalRowsPath: 'export.total' } },
  });
  const verified = await capture();
  assert.equal(verified.completeInput, true);
  assert.equal((await run(verified.id)).state, 'succeeded');
  await drainIndexing(index);
  const ids = async () => (await new Objects(f.db, f.model, f.access).query({ type:'TestRecord' })).items.map(r => r.ref.id).sort();

  for (const response of [
    { body: { items: [pair[0]], nextCursor: 'more' } },
    { body: { items: [pair[0]], export: { complete: false, total: 1 } } },
    { body: { items: [pair[0]], export: { complete: true, total: 2 } } },
    { body: { items: [pair[0]], export: { complete: true, total: 1 } }, headers: { Link: '</more>; rel="next"' } },
    { body: { items: [pair[0]], export: { complete: true, total: 1 } }, status: 206 },
  ]) {
    payload = response.body; status = response.status ?? 200; headers = response.headers ?? {};
    const partial = await capture();
    assert.equal(partial.completeInput, false);
    assert.equal((await run(partial.id)).state, 'aborted');
  }
  assert.deepEqual(await ids(), ['A','B']);
  payload = { items: pair, export: { complete: false, total: 2 } }; status=200; headers={};
  await assert.rejects(capture({ observedAt: verified.observedAt }), /completeness differs/);
  // The broad complete_input field alone, e.g. an older receipt, is insufficient for an HTTP source.
  await f.db.query(`UPDATE ${f.db.schema}.input_snapshots SET complete_input=true WHERE id=$1`, [legacy.id]);
  assert.equal((await snapshots.get(f.access, f.model, legacy.id)).completeInput, false);
  payload = { items: [pair[0]], export: { complete: true, total: 1 } };
  assert.equal((await capture({watermarkFrom:'window-start'})).completeInput, false);
  assert.equal((await run((await capture()).id)).state, 'succeeded');
  await drainIndexing(index);
  assert.deepEqual(await ids(), ['A']);
});
