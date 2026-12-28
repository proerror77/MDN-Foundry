import assert from 'node:assert/strict';
import { randomBytes, randomUUID } from 'node:crypto';
import { copyFileSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { ComponentSourceSecrets, sealSourceSecrets } from '../packages/runtime/component-source-secrets.js';
import { connectionSecretResource, DataConnections, InputSnapshots, parseCsvRecords, probeParquetFile } from '../packages/runtime/data-connections.js';
import { Database } from '../packages/runtime/database.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { Objects } from '../packages/runtime/objects.js';
import { Lineage, Pipelines } from '../packages/runtime/pipelines.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { fixture } from './platform-fixture.js';

test('D1 PR-1: CSV & Parquet connections, schema probing, immutable snapshots, and path containment', async t => {
  const f = await fixture();
  t.after(f.close);

  const workDir = mkdtempSync(join(tmpdir(), 'mdn-d1-files-'));
  const allowedDir = join(workDir, 'allowed');
  const outsideDir = join(workDir, 'outside');
  const storageDir = join(workDir, 'snapshots');
  t.after(() => rmSync(workDir, { recursive: true, force: true }));

  const { mkdirSync } = await import('node:fs');
  mkdirSync(allowedDir, { recursive: true });
  mkdirSync(outsideDir, { recursive: true });

  const csvPath = join(allowedDir, 'crm_customers.csv');
  writeFileSync(
    csvPath,
    [
      'customer_id,company_name,annual_revenue,active,updated_at',
      'C-001,"Acme, Corp",125000.5,true,2026-11-29T10:00:00Z',
      'C-002,"Beta ""Labs""",42000,false,2026-11-29T11:30:00Z',
      'C-003,Gamma Co,,true,2026-11-29T12:00:00Z',
    ].join('\n') + '\n',
  );
  const secretOutsidePath = join(outsideDir, 'secrets.csv');
  writeFileSync(secretOutsidePath, 'id,secret\n1,top-secret\n');
  const symlinkEscapePath = join(allowedDir, 'escape.csv');
  symlinkSync(secretOutsidePath, symlinkEscapePath);

  const parquetPath = join(allowedDir, 'crm_deals.parquet');
  // Three PyArrow-written Zstd row groups, including a large integer, DECIMAL, binary, list and nanosecond timestamp.
  copyFileSync(new URL('./fixtures/customers.parquet', import.meta.url), parquetPath);

  // Grant edit_definition + ingest_source + read_source for TestInventory
  await setGrants(f.db, 'platform-owner', [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
    { resource: resource(f.model.document.id, 'datasource', 'TestInventory'), permission: 'ingest_source' },
  ]);
  const access = await Access.load(f.db, { owner: 'platform-owner', scopes: ['ontology:read', 'ontology:write'] });

  const connections = new DataConnections(f.db, { allowedInputRoots: [allowedDir] });
  const snapshots = new InputSnapshots(f.db, { allowedInputRoots: [allowedDir], snapshotStorageRoot: storageDir });

  // Path traversal & symlink escape must be rejected
  await assert.rejects(
    () => connections.register(access, f.model, {
      name: 'escape-relative',
      kind: 'file_csv',
      config: { path: '../outside/secrets.csv' },
    }),
    /escapes allowedInputRoots/,
  );
  await assert.rejects(
    () => connections.register(access, f.model, {
      name: 'escape-symlink',
      kind: 'file_csv',
      config: { path: symlinkEscapePath },
    }),
    /escapes allowedInputRoots/,
  );

  // Register & probe CSV connection
  const csvConn = await connections.register(access, f.model, {
    name: 'crm-customers-csv',
    kind: 'file_csv',
    datasource: 'TestInventory',
    config: { path: 'crm_customers.csv' },
    classification: { sensitivity: 'INTERNAL', compartments: [] },
    syncMode: 'incremental',
    watermarkColumn: 'updated_at',
  });
  assert.equal(csvConn.name, 'crm-customers-csv');
  assert.equal(csvConn.kind, 'file_csv');

  const csvProbe = await connections.probeSchema(access, f.model, 'crm-customers-csv');
  assert.equal(csvProbe.rowCount, 3);
  assert.deepEqual(csvProbe.schema, {
    format: 'csv',
    columns: [
      { name: 'customer_id', type: 'string', nullable: false },
      { name: 'company_name', type: 'string', nullable: false },
      { name: 'annual_revenue', type: 'number', nullable: true },
      { name: 'active', type: 'boolean', nullable: false },
      { name: 'updated_at', type: 'timestamp', nullable: false },
    ],
  });

  // Capture immutable snapshot & verify idempotency on same (connection, digest, observedAt)
  const observedAt = '2026-11-30T01:00:00Z';
  const snap1 = await snapshots.capture(access, f.model, { connectionName: 'crm-customers-csv', observedAt });
  assert.equal(snap1.duplicate, false);
  assert.equal(snap1.rowCount, 3);
  assert.equal(snap1.watermarkFrom, '2026-11-29T10:00:00Z');
  assert.equal(snap1.watermarkTo, '2026-11-29T12:00:00Z');

  const snap1Dup = await snapshots.capture(access, f.model, { connectionName: 'crm-customers-csv', observedAt });
  assert.equal(snap1Dup.duplicate, true);
  assert.equal(snap1Dup.id, snap1.id);
  assert.equal(snap1Dup.snapshotDigest, snap1.snapshotDigest);

  const preview = await snapshots.previewRows(access, f.model, { snapshotId: snap1.id, limit: 2 });
  assert.equal(preview.rows.length, 2);
  assert.equal(preview.rows[0]!.company_name, 'Acme, Corp');
  assert.equal(preview.rows[1]!.company_name, 'Beta "Labs"');

  // Register, probe, and capture Parquet connection
  const directParquet = await probeParquetFile(parquetPath);
  assert.equal(directParquet.rowCount, 3);
  assert.deepEqual(directParquet.schema.columns.slice(0, 3), [
    { name: 'id', type: 'string', nullable: false },
    { name: 'name', type: 'string', nullable: true },
    { name: 'seq', type: 'integer', nullable: false },
  ]);

  await connections.register(access, f.model, {
    name: 'crm-deals-parquet', kind: 'file_parquet', config: { path: parquetPath }, datasource: 'TestInventory',
    syncMode: 'incremental', watermarkColumn: 'seq',
  });
  const capture = { connectionName: 'crm-deals-parquet', observedAt };
  await assert.rejects(snapshots.capture(access, f.model, { ...capture, maxRows: 2 }), /maxRows/);
  const pqSnap = await snapshots.capture(access, f.model, capture);
  assert.equal(pqSnap.rowCount, 3);
  assert.equal(pqSnap.schema.format, 'parquet');
  const window = await snapshots.capture(access, f.model, { ...capture, watermarkFrom: '9007199254740992', watermarkTo: '9007199254740993' });
  assert.equal(window.rowCount, 1);
  const boundedRows = await snapshots.readAllRows(access, f.model, window.id);
  assert.equal(boundedRows.rows[0]!.rowLocator, 'parquet:row=2');
  assert.equal(boundedRows.rows[0]!.data.name, 'Beta');
  rmSync(parquetPath);
  assert.deepEqual((await snapshots.previewRows(access, f.model, { snapshotId: pqSnap.id, limit: 1 })).rows, [{
    id: 'A', name: 'Alpha', seq: '9007199254740992', revenue: '123456789012345678.90',
    recorded: '1969-12-31T23:59:59.876543211Z', payload: 'AP8=', tags: ['east', 'west'],
  }]);

  const pipes = new Pipelines(f.db, { allowedInputRoots: [allowedDir], snapshotStorageRoot: storageDir });
  const graph = new Objects(f.db, f.model, access);
  writeFileSync(csvPath, 'id,name\nA,Alpha\nB,Beta\nC,\n');
  const csv = await snapshots.capture(access, f.model, { connectionName: csvConn.name });
  for (const snapshot of [csv, pqSnap]) {
    const pipe = await pipes.register(access, f.model, {
      name: 'customers-' + snapshot.schema.format, version: '1.0.0', targetDatasource: 'TestInventory',
      definition: { primaryInput: 'raw', inputs: [{ alias: 'raw', connectionName: snapshot.connectionName }],
        steps: [], expectations: [{ name: 'name-required', kind: 'not_null', field: 'name', onFailure: 'quarantine_row' }] },
    });
    const args = { pipelineId: pipe.id, inputSnapshots: { raw: snapshot.id } };
    assert.equal((await pipes.preview(access, f.model, args)).emittedRows, 2);
    const build = await pipes.run(access, f.model, args);
    assert.equal(build.state, 'succeeded');
    assert.equal(build.emittedRows, 2);
    const invalid = await pipes.listQuarantined(access, f.model, build.id, 'open');
    assert.equal(invalid[0]!.rowLocator, snapshot === csv ? 'csv:line=4' : 'parquet:row=3');
    assert.equal(await new Indexing(f.db).runOne(), true);
    const objects = (await graph.query({ type: 'TestRecord', limit: 3 })).items;
    assert.deepEqual(objects.map(item => item.properties).sort((a, b) => String(a.id).localeCompare(String(b.id))),
      [{ id: 'A', name: 'Alpha' }, { id: 'B', name: 'Beta' }]);
    const trace = await new Lineage(f.db).traceProperty(access, f.model, 'TestRecord', 'name');
    assert.ok(trace.inputFields.includes('snapshot:' + snapshot.id + ':col:name'));
  }
  writeFileSync(pqSnap.storageUri, 'changed');
  await assert.rejects(snapshots.previewRows(access, f.model, { snapshotId: pqSnap.id }), /digest mismatch/);
});

test('D1 PR-1: postgres_readonly connection uses ComponentSourceSecrets, enforces read-only, and captures incremental watermarks', async t => {
  const f = await fixture();
  t.after(f.close);

  const workDir = mkdtempSync(join(tmpdir(), 'mdn-d1-pg-'));
  const storageDir = join(workDir, 'snapshots');
  t.after(() => rmSync(workDir, { recursive: true, force: true }));

  // Create a synthetic source table inside the isolated test schema
  const srcTable = 'crm_source_orders';
  await f.db.query(`
    CREATE TABLE ${f.db.schema}.${srcTable} (
      order_id text PRIMARY KEY,
      customer_name text NOT NULL,
      amount numeric(12,2),
      updated_at timestamptz NOT NULL
    );
    INSERT INTO ${f.db.schema}.${srcTable} (order_id, customer_name, amount, updated_at) VALUES
      ('O-1', 'Alpha', 100.50, '2026-11-29T08:00:00Z'),
      ('O-2', 'Beta', NULL, '2026-11-29T09:00:00Z'),
      ('O-3', 'Gamma', 350.00, '2026-11-29T10:00:00Z');
  `);

  const pgUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  const key = randomBytes(32);
  const keyFile = join(workDir, 'secrets.key');
  const bundleFile = join(workDir, 'secrets.bundle.json');
  writeFileSync(keyFile, key, { mode: 0o600 });
  writeFileSync(
    bundleFile,
    JSON.stringify(
      sealSourceSecrets(
        {
          crm_pg_ro: JSON.stringify({
            user: decodeURIComponent(pgUrl.username),
            password: decodeURIComponent(pgUrl.password),
          }),
        },
        key,
      ),
    ),
    { mode: 0o600 },
  );
  const secrets = new ComponentSourceSecrets(bundleFile, keyFile);

  await setGrants(f.db, 'platform-owner', [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
    { resource: connectionSecretResource(f.model.document.id, 'platform-owner', 'postgres_readonly', 'crm_pg_ro'), permission: 'ingest_source' },
  ]);
  const access = await Access.load(f.db, { owner: 'platform-owner', scopes: ['ontology:read', 'ontology:write'] });

  const connections = new DataConnections(f.db, { secrets, allowLocalHttp: true });
  const snapshots = new InputSnapshots(f.db, { snapshotStorageRoot: storageDir, secrets, allowLocalHttp: true });

  // Non-read-only SQL query must be rejected on registration
  await assert.rejects(
    () => connections.register(access, f.model, {
      name: 'bad-pg',
      kind: 'postgres_readonly',
      secretRef: 'crm_pg_ro',
      config: {
        host: pgUrl.hostname,
        port: Number(pgUrl.port || 5432),
        database: pgUrl.pathname.slice(1) || 'postgres',
        query: `DELETE FROM ${f.db.schema}.${srcTable}`,
      },
    }),
    /SELECT|forbidden/i,
  );

  // Register valid postgres_readonly connection (credentials only via secretRef)
  const conn = await connections.register(access, f.model, {
    name: 'crm-pg-orders',
    kind: 'postgres_readonly',
    secretRef: 'crm_pg_ro',
    syncMode: 'incremental',
    watermarkColumn: 'updated_at',
    config: {
      host: pgUrl.hostname,
      port: Number(pgUrl.port || 5432),
      database: pgUrl.pathname.slice(1) || 'postgres',
      schema: f.schema,
      table: srcTable,
    },
  });
  assert.equal(conn.secretRef, 'crm_pg_ro');
  assert.equal('password' in conn.config, false);

  const probed = await connections.probeSchema(access, f.model, 'crm-pg-orders');
  assert.equal(probed.rowCount, 3);
  assert.deepEqual(probed.schema, {
    format: 'postgres',
    columns: [
      { name: 'order_id', type: 'string', nullable: false },
      { name: 'customer_name', type: 'string', nullable: false },
      { name: 'amount', type: 'number', nullable: true },
      { name: 'updated_at', type: 'timestamp', nullable: false },
    ],
  });

  // Capture incremental slice strictly after O-1
  const incSnap = await snapshots.capture(access, f.model, {
    connectionName: 'crm-pg-orders',
    watermarkFrom: '2026-11-29T08:00:00Z',
    observedAt: '2026-11-30T02:00:00Z',
  });
  assert.equal(incSnap.rowCount, 2);
  assert.equal(incSnap.completeInput, false);
  assert.equal(incSnap.watermarkFrom, '2026-11-29T08:00:00Z');
  assert.ok(incSnap.watermarkTo?.startsWith('2026-11-29T10:00:00'));

  const preview = await snapshots.previewRows(access, f.model, { snapshotId: incSnap.id, limit: 10 });
  assert.deepEqual(preview.rows.map(r => r.order_id), ['O-2', 'O-3']);
});

test('D1 PR-1: Classification inheritance, markings/egress clearance, and Organizations PostgreSQL RLS', async t => {
  const f = await fixture();
  let roleName: string | undefined;
  let isolatedDb: Database | undefined;
  const workDir = mkdtempSync(join(tmpdir(), 'mdn-d1-rls-'));
  const allowedDir = join(workDir, 'allowed');
  const storageDir = join(workDir, 'snapshots');
  const { mkdirSync } = await import('node:fs');
  mkdirSync(allowedDir, { recursive: true });
  const csvPath = join(allowedDir, 'pii_customers.csv');
  writeFileSync(csvPath, 'id,name\n1,Alice\n2,Bob\n');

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

  // Set up Organization org:crm-b with editor (alice), viewer (bob), and outsider (charlie)
  const orgs = new Organizations(f.db);
  await setGrants(f.db, 'alice', [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
  ]);
  await setGrants(f.db, 'bob', businessGrants(f.model));
  await setGrants(f.db, 'charlie', businessGrants(f.model));
  await f.db.query(`INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES ($1, 'marking', 'PII') ON CONFLICT DO NOTHING`, ['alice']);
  // Bob initially lacks 'PII' marking

  const adminAlice = await Access.load(f.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
  await orgs.create(adminAlice, {
    id: 'crm-b',
    displayName: 'Customer B CRM',
    members: [
      { memberOwner: 'alice', role: 'editor' },
      { memberOwner: 'bob', role: 'viewer' },
    ],
  });

  // Enable PostgreSQL Owner RLS with non-owner NOSUPERUSER NOBYPASSRLS role
  await installOwnerIsolation(f.db);
  roleName = 'rls_d1_' + randomUUID().replaceAll('-', '').slice(0, 12);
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

  const isoConnections = new DataConnections(isolatedDb, { allowedInputRoots: [allowedDir] });
  const isoSnapshots = new InputSnapshots(isolatedDb, { allowedInputRoots: [allowedDir], snapshotStorageRoot: storageDir });

  // Alice (org editor with PII marking) registers CONFIDENTIAL + [PII] connection in org:crm-b
  const aliceOrg = (await loadIso('alice')).forOrganization('crm-b');
  const conn = await isoConnections.register(aliceOrg, f.model, {
    name: 'crm-b-pii',
    kind: 'file_csv',
    config: { path: csvPath },
    classification: { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] },
  });
  assert.equal(conn.owner, 'org:crm-b');
  assert.deepEqual(conn.classification, { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] });

  // Snapshot capture with lower requested classification ('PUBLIC') MUST keep upper bound ('CONFIDENTIAL' + ['PII'])
  const snap = await isoSnapshots.capture(aliceOrg, f.model, {
    connectionName: 'crm-b-pii',
    classification: { sensitivity: 'PUBLIC', compartments: [] },
    observedAt: '2026-11-30T03:00:00Z',
  });
  assert.deepEqual(snap.classification, { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] });

  // Bob (org viewer WITHOUT 'PII' marking) cannot read or preview the PII snapshot
  const bobOrg = (await loadIso('bob')).forOrganization('crm-b');
  await assert.rejects(() => isoSnapshots.previewRows(bobOrg, f.model, { snapshotId: snap.id }), /markings/i);
  assert.deepEqual(await isoSnapshots.list(bobOrg, f.model), []);

  // Grant 'PII' marking to Bob -> now Bob (viewer) can preview, but STILL cannot write/capture
  await f.db.query(`INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES ($1, 'marking', 'PII') ON CONFLICT DO NOTHING`, ['bob']);
  const bobOrgMarked = (await loadIso('bob')).forOrganization('crm-b');
  const bobPreview = await isoSnapshots.previewRows(bobOrgMarked, f.model, { snapshotId: snap.id, limit: 5 });
  assert.equal(bobPreview.rows.length, 2);

  // Model egress clearance check: under INTERNAL clearance, previewing CONFIDENTIAL snapshot must fail closed
  await assert.rejects(
    () => bobOrgMarked.measureEgress(
      () => isoSnapshots.previewRows(bobOrgMarked, f.model, { snapshotId: snap.id }),
      { sensitivity: 'INTERNAL', compartments: [] },
    ),
    /egress|classification|Model/i,
  );

  // Bob (viewer) cannot capture new snapshots (write scope denied) AND raw SQL UPDATE is blocked by Postgres RLS
  await assert.rejects(
    () => isoSnapshots.capture(bobOrgMarked, f.model, { connectionName: 'crm-b-pii', observedAt: '2026-11-30T04:00:00Z' }),
    /Write access denied/,
  );
  const rawUpdate = await isolatedDb.withOwner('bob', () =>
    isolatedDb!.query(`UPDATE ${f.db.schema}.data_connections SET sync_mode='incremental' WHERE id=$1`, [conn.id]),
  );
  assert.equal(rawUpdate.rowCount, 0);

  // Outsider Charlie sees 0 rows even via raw SQL under PostgreSQL RLS
  const rawSelect = await isolatedDb.withOwner('charlie', () =>
    isolatedDb!.query(`SELECT id FROM ${f.db.schema}.input_snapshots WHERE id=$1`, [snap.id]),
  );
  assert.equal(rawSelect.rowCount, 0);
});

test('D1 PR-1 regressions: quoted empty CSV rows, CSV incremental watermarks, immutable preview options, and duplicate snapshot classification check', async t => {
  const f = await fixture();
  t.after(f.close);

  // 1. Explicitly quoted empty single-column CSV records survive newline & EOF
  assert.deepEqual(parseCsvRecords('id\n""\n'), [['id'], ['']]);
  assert.deepEqual(parseCsvRecords('id\n""'), [['id'], ['']]);

  const workDir = mkdtempSync(join(tmpdir(), 'mdn-d1-reg-'));
  const allowedDir = join(workDir, 'allowed');
  const storageDir = join(workDir, 'snapshots');
  const { mkdirSync } = await import('node:fs');
  mkdirSync(allowedDir, { recursive: true });
  t.after(() => rmSync(workDir, { recursive: true, force: true }));

  const csvPath = join(allowedDir, 'events.csv');
  writeFileSync(
    csvPath,
    'id,name,updated_at\nE-1,One,2026-11-29T08:00:00Z\nE-2,Two,2026-11-29T09:00:00Z\nE-3,Three,2026-11-29T10:00:00Z\n',
  );

  // Setup org with two editors: editorA (has PII) and editorB (no PII)
  const orgs = new Organizations(f.db);
  for (const user of ['editor-a', 'editor-b']) {
    await setGrants(f.db, user, [
      ...businessGrants(f.model),
      { resource: f.model.document.id, permission: 'edit_definition' },
    ]);
  }
  await f.db.query(`INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES ('editor-a', 'marking', 'PII') ON CONFLICT DO NOTHING`);
  const accA = await Access.load(f.db, { owner: 'editor-a', scopes: ['ontology:read', 'ontology:write'] });
  await orgs.create(accA, {
    id: 'reg-org',
    displayName: 'Regression Org',
    members: [
      { memberOwner: 'editor-a', role: 'editor' },
      { memberOwner: 'editor-b', role: 'editor' },
    ],
  });
  const orgA = (await Access.load(f.db, { owner: 'editor-a', scopes: ['ontology:read', 'ontology:write'] })).forOrganization('reg-org');
  const orgB = (await Access.load(f.db, { owner: 'editor-b', scopes: ['ontology:read', 'ontology:write'] })).forOrganization('reg-org');

  const connections = new DataConnections(f.db, { allowedInputRoots: [allowedDir] });
  const snapshots = new InputSnapshots(f.db, { allowedInputRoots: [allowedDir], snapshotStorageRoot: storageDir });

  // Register unmarked CSV connection with incremental watermark
  await connections.register(orgA, f.model, {
    name: 'events-csv',
    kind: 'file_csv',
    config: { path: 'events.csv', delimiter: ',', hasHeader: true },
    syncMode: 'incremental',
    watermarkColumn: 'updated_at',
  });

  // 2. Incremental CSV capture respects watermarkFrom/watermarkTo bounds
  const incSnap = await snapshots.capture(orgA, f.model, {
    connectionName: 'events-csv',
    watermarkFrom: '2026-11-29T08:00:00Z',
    watermarkTo: '2026-11-29T09:30:00Z',
    observedAt: '2026-11-30T05:00:00Z',
  });
  assert.equal(incSnap.rowCount, 1);
  assert.equal(incSnap.completeInput, false);
  const incPreview = await snapshots.previewRows(orgA, f.model, { snapshotId: incSnap.id });
  assert.deepEqual(incPreview.rows.map(r => r.id), ['E-2']);

  // 3. Re-register connection with a different delimiter -> older snapshot preview MUST still use comma
  await connections.register(orgA, f.model, {
    name: 'events-csv',
    kind: 'file_csv',
    config: { path: 'events.csv', delimiter: ';', hasHeader: true },
    syncMode: 'incremental',
    watermarkColumn: 'updated_at',
  });
  const oldPreviewAfterReconfig = await snapshots.previewRows(orgA, f.model, { snapshotId: incSnap.id });
  assert.equal(oldPreviewAfterReconfig.rows.length, 1);
  assert.equal(oldPreviewAfterReconfig.rows[0]!.id, 'E-2');
  assert.equal(oldPreviewAfterReconfig.rows[0]!.name, 'Two');

  // 4. Duplicate snapshot return path enforces existing snapshot's PII classification
  const obsPii = '2026-11-30T06:00:00Z';
  const piiSnap = await snapshots.capture(orgA, f.model, {
    connectionName: 'events-csv',
    classification: { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] },
    observedAt: obsPii,
  });
  assert.deepEqual(piiSnap.classification, { sensitivity: 'CONFIDENTIAL', compartments: ['PII'] });
  // Editor B (without PII marking) capturing the exact same bytes & observedAt MUST NOT receive the PII duplicate
  await assert.rejects(
    () => snapshots.capture(orgB, f.model, { connectionName: 'events-csv', observedAt: obsPii }),
    /markings/i,
  );
});

test('D1.7: resolveValidatedAddresses enforces default-deny on private hosts and honors explicit allowedPrivateHosts while always blocking metadata IPs', async () => {
  const { resolveValidatedAddresses, configuredDataConnectionAllowedPrivateHosts } = await import('../packages/runtime/data-connections.js');
  const privateDns = async (host: string) => {
    if (host === 'postgres') return [{ address: '172.18.0.2', family: 4 }];
    if (host === 'metadata-spoof') return [{ address: '169.254.169.254', family: 4 }];
    if (host === 'linklocal-v6') return [{ address: 'fe80::1', family: 6 }];
    if (host === 'other-internal') return [{ address: '10.0.0.5', family: 4 }];
    return [{ address: '93.184.216.34', family: 4 }];
  };

  // Default (no allowlist): RFC1918 hostnames remain strictly rejected even with allowLocalHttp=true
  await assert.rejects(
    () => resolveValidatedAddresses('postgres', true, privateDns, 'postgres_readonly connection'),
    /private or loopback IP address/,
  );

  // Explicit allowlist permits named RFC1918 host
  const allowed = await resolveValidatedAddresses('postgres', true, privateDns, 'postgres_readonly connection', ['postgres']);
  assert.deepEqual(allowed, [{ address: '172.18.0.2', family: 4 }]);

  // Non-allowlisted private host remains rejected
  await assert.rejects(
    () => resolveValidatedAddresses('other-internal', true, privateDns, 'postgres_readonly connection', ['postgres']),
    /private or loopback IP address/,
  );

  // Cloud metadata (169.254.169.254, IPv4-mapped ::ffff:169.254.169.254) and IPv6 link-local (fe80::1) remain strictly blocked EVEN if explicitly listed
  await assert.rejects(
    () => resolveValidatedAddresses('metadata-spoof', true, privateDns, 'postgres_readonly connection', ['metadata-spoof']),
    /link-local or metadata IP address/,
  );
  await assert.rejects(
    () => resolveValidatedAddresses('169.254.169.254', true, privateDns, 'postgres_readonly connection', ['169.254.169.254']),
    /private or link-local IP addresses/,
  );
  await assert.rejects(
    () => resolveValidatedAddresses('::ffff:169.254.169.254', true, privateDns, 'postgres_readonly connection', ['::ffff:169.254.169.254']),
    /private or link-local IP addresses/,
  );
  await assert.rejects(
    () => resolveValidatedAddresses('linklocal-v6', true, privateDns, 'postgres_readonly connection', ['linklocal-v6']),
    /link-local or metadata IP address/,
  );

  // Env helper parses CSV, normalizes case/trailing dots, and falls through blank primary aliases consistently with gateway/worker
  assert.deepEqual(
    configuredDataConnectionAllowedPrivateHosts({ FOUNDRY_DATA_CONNECTION_ALLOWED_PRIVATE_HOSTS: ' Postgres. , db-ro ' }),
    ['postgres', 'db-ro'],
  );
  assert.deepEqual(
    configuredDataConnectionAllowedPrivateHosts({
      FOUNDRY_DATA_CONNECTION_ALLOWED_PRIVATE_HOSTS: '   ',
      EIGOS_DATA_CONNECTION_ALLOWED_PRIVATE_HOSTS: 'postgres',
    }),
    ['postgres'],
  );
  assert.equal(configuredDataConnectionAllowedPrivateHosts({}), undefined);
});
