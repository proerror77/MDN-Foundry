import assert from 'node:assert/strict';
import { createHash, createHmac, generateKeyPairSync, randomUUID, sign } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { jcsCanonicalJson } from '../packages/core/canonical-json.js';
import { Conflict, InvalidInput, PermissionDenied, Unauthorized } from '../packages/core/identity.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { ChangeSubscriptions } from '../packages/runtime/change-subscriptions.js';
import { type ComponentBatchOutcome, ComponentFunctions } from '../packages/runtime/component-functions.js';
import {
  connectionSecretResource,
  DataConnections,
  InputSnapshots,
  validateReadOnlySelectQuery,
} from '../packages/runtime/data-connections.js';
import {
  configuredDataHealthAlertDeliverer,
  DataHealthEngine,
} from '../packages/runtime/data-health.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { EntityResolution } from '../packages/runtime/entity-resolution.js';
import { InboundListeners } from '../packages/runtime/inbound-listeners.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { PipelineSyncScheduler } from '../packages/runtime/pipeline-sync.js';
import { Lineage, Pipelines, validateSafeRegexPattern } from '../packages/runtime/pipelines.js';
import { SnapshotPayloadRetention } from '../packages/runtime/snapshot-retention.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import { fixture } from './platform-fixture.js';

function createHardeningOntology(id = 'HardeningLab'): OntologyDocument {
  return {
    id,
    version: '1',
    objectTypes: [
      {
        apiName: 'OrderRecord',
        displayName: 'Order',
        description: 'Public order record',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'Order ID', schema: { type: 'string', minLength: 1 }, required: true },
          name: { description: 'Order Name', schema: { type: 'string', minLength: 1 }, required: true },
          email: { description: 'Contact email', schema: { type: 'string' }, required: false },
          status: { description: 'Order status', schema: { type: 'string' }, required: false },
        },
        interfaces: {},
      },
      {
        apiName: 'SecretRecord',
        displayName: 'Secret Record',
        description: 'Restricted record',
        primaryKey: 'id',
        titleProperty: 'name',
        classification: { sensitivity: 'RESTRICTED', compartments: ['PII'] },
        properties: {
          id: { description: 'ID', schema: { type: 'string', minLength: 1 }, required: true },
          name: { description: 'Name', schema: { type: 'string', minLength: 1 }, required: true },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [
      {
        apiName: 'UpsertOrder',
        description: 'Creates or updates an OrderRecord',
        parameters: {
          type: 'object',
          required: ['id', 'name'],
          properties: {
            id: { type: 'string', minLength: 1 },
            name: { type: 'string', minLength: 1 },
          },
        },
        objectParameters: {},
        submissionCriteria: [],
        rules: [
          {
            op: 'createObject',
            object: { type: 'OrderRecord', id: { parameter: 'id' } },
            properties: {
              id: { parameter: 'id' },
              name: { parameter: 'name' },
            },
          },
        ],
        result: { type: 'OrderRecord', id: { parameter: 'id' } },
      },
    ],
    functionTypes: [
      {
        apiName: 'ReadPublicOrders',
        description: 'Public orders provider',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'PublicOrderSource',
      },
      {
        apiName: 'ReadSecretRecords',
        description: 'Restricted records provider',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'RestrictedSecretSource',
      },
      {
        apiName: 'PureRowTransform',
        description: 'Pure deterministic transform',
        parameters: { type: 'object' },
        returns: { type: 'object' },
      },
      {
        apiName: 'EditingRowTransform',
        description: 'Side-effecting transform',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        edits: true,
      },
      {
        apiName: 'SourceRowTransform',
        description: 'External-source transform',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'PublicOrderSource',
      },
      {
        apiName: 'ModelRowTransform',
        description: 'Model-backed transform',
        kind: 'model',
        parameters: { type: 'object' },
        returns: { type: 'object' },
      },
    ],
    dataSources: [
      {
        apiName: 'PublicOrders',
        objectType: 'OrderRecord',
        function: 'ReadPublicOrders',
        properties: { id: 'id', name: 'name', email: 'email', status: 'status' },
      },
      {
        apiName: 'SecretRecords',
        objectType: 'SecretRecord',
        function: 'ReadSecretRecords',
        properties: { id: 'id', name: 'name' },
      },
    ],
  };
}

async function setupLab(
  ontologyDoc: OntologyDocument = createHardeningOntology(),
  fnHandlers?: Map<string, (input: Record<string, unknown>, context: unknown) => Promise<unknown>>,
) {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const schema = 'eigos_h132_' + randomUUID().replaceAll('-', '');
  const workDir = mkdtempSync(join(tmpdir(), 'mdn-h132-'));
  const inputDir = join(workDir, 'inputs');
  const snapshotDir = join(workDir, 'snapshots');
  mkdirSync(inputDir, { recursive: true });
  mkdirSync(snapshotDir, { recursive: true });

  const db = new Database(url, schema);
  const close = async () => {
    try {
      await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`);
    } finally {
      await db.close();
      rmSync(workDir, { recursive: true, force: true });
    }
  };
  try {
    await initializeDatabase(db);
    const handlers = new Map<string, (input: Record<string, unknown>, context: unknown) => Promise<unknown>>([
      ['ReadPublicOrders', async () => ({})],
      ['ReadSecretRecords', async () => ({})],
      ['PureRowTransform', async (input) => ({ name: `${String(input.name ?? '')}!` })],
      ['EditingRowTransform', async (input) => ({ name: String(input.name ?? '') })],
      ['SourceRowTransform', async (input) => ({ name: String(input.name ?? '') })],
      ['ModelRowTransform', async (input) => ({ name: String(input.name ?? '') })],
      ...(fnHandlers ?? []),
    ]);
    const sources = new Map([
      ['PublicOrders', { async assertCurrent() {}, async apply(): Promise<never> { throw new Error('unused'); } }],
      ['SecretRecords', { async assertCurrent() {}, async apply(): Promise<never> { throw new Error('unused'); } }],
    ]);
    const capabilities = assembleRuntime(db, ontologyDoc.functionTypes, handlers, sources);
    const metadata = new Metadata(db, ontologyDoc.id);
    await setGrants(db, 'publisher', [{ resource: ontologyDoc.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(ontologyDoc, capabilities, publisher);
    return { url, schema, workDir, inputDir, snapshotDir, db, capabilities, metadata, publisher, model, close };
  } catch (error) {
    await close();
    throw error;
  }
}

test('1. data-connections P0: secretRef ACL, PG secret URL pinning & TLS downgrade, PG SSRF/DNS pinning, SQL lexer, existing-row overwrite guard', async t => {
  const lab = await setupLab();
  t.after(lab.close);

  const owner = 'alice';
  const baseGrants = [
    ...businessGrants(lab.model),
    { resource: lab.model.document.id, permission: 'edit_definition' as const },
    { resource: resource(lab.model.document.id, 'datasource', 'PublicOrders'), permission: 'ingest_source' as const },
    { resource: resource(lab.model.document.id, 'datasource', 'SecretRecords'), permission: 'ingest_source' as const },
  ];
  await setGrants(lab.db, owner, baseGrants);
  await lab.db.query(`INSERT INTO ${lab.db.schema}.security_memberships(subject, kind, name) VALUES ($1, 'marking', 'PII') ON CONFLICT DO NOTHING`, [owner]);

  const pgUrl = new URL(lab.url);
  const pgPort = Number(pgUrl.port || 5432);
  const pgDb = pgUrl.pathname.slice(1) || 'postgres';
  const pgLocalRequireUrl = new URL(lab.url);
  pgLocalRequireUrl.searchParams.set('sslmode', 'require');
  const secretMap = new Map<string, string>([
    ['pg-prod-url', `postgres://u:p@db.example.com:5432/prod_db?sslmode=require`],
    ['pg-local', lab.url],
    ['pg-local-ssl-require', pgLocalRequireUrl.toString()],
    ['http-tok', 'top-secret-token'],
  ]);
  const secrets = {
    async get(ref: string) {
      const val = secretMap.get(ref);
      if (!val) throw new Error('missing secret');
      return val;
    },
  };

  // 1a. secretRef ACL (fail-closed by default!)
  const accessNoSecretGrant = await Access.load(lab.db, { owner, scopes: ['ontology:read', 'ontology:write'] });
  const localConns = new DataConnections(lab.db, {
    snapshotStorageRoot: lab.snapshotDir,
    allowedInputRoots: [lab.inputDir],
    secrets,
    allowLocalHttp: true,
  });
  await assert.rejects(
    () =>
      localConns.register(accessNoSecretGrant, lab.model, {
        name: 'unauth-pg',
        kind: 'postgres_readonly',
        secretRef: 'pg-local',
        config: { host: pgUrl.hostname, port: pgPort, database: pgDb, schema: lab.schema, table: 'orders' },
      }),
    PermissionDenied,
  );
  await assert.rejects(
    () =>
      localConns.register(accessNoSecretGrant, lab.model, {
        name: 'unauth-http',
        kind: 'http_json',
        secretRef: 'http-tok',
        config: { url: 'http://127.0.0.1:9999/items' },
      }),
    PermissionDenied,
  );

  // Explicit connectionSecretResource grant authorizes registration; revoking blocks probe/capture!
  const pgSecretRes = connectionSecretResource(lab.model.document.id, owner, 'postgres_readonly', 'pg-local');
  await setGrants(lab.db, owner, [...baseGrants, { resource: pgSecretRes, permission: 'ingest_source' }]);
  const accessWithGrant = await Access.load(lab.db, { owner, scopes: ['ontology:read', 'ontology:write'] });
  await lab.db.query(`CREATE TABLE ${lab.db.schema}.orders (id text PRIMARY KEY, name text NOT NULL)`);
  await lab.db.query(`INSERT INTO ${lab.db.schema}.orders VALUES ('o1', 'One')`);
  await localConns.register(accessWithGrant, lab.model, {
    name: 'auth-pg',
    kind: 'postgres_readonly',
    secretRef: 'pg-local',
    config: { host: pgUrl.hostname, port: pgPort, database: pgDb, schema: lab.schema, table: 'orders' },
  });
  const probedOk = await localConns.probeSchema(accessWithGrant, lab.model, 'auth-pg');
  assert.equal(probedOk.rowCount, 1);

  // Revoke connectionSecretResource grant -> probeSchema & capture fail with PermissionDenied!
  await setGrants(lab.db, owner, baseGrants);
  const accessRevokedSecret = await Access.load(lab.db, { owner, scopes: ['ontology:read', 'ontology:write'] });
  await assert.rejects(() => localConns.probeSchema(accessRevokedSecret, lab.model, 'auth-pg'), PermissionDenied);
  const localSnaps = new InputSnapshots(lab.db, {
    snapshotStorageRoot: lab.snapshotDir,
    secrets,
    allowLocalHttp: true,
  });
  await assert.rejects(
    () => localSnaps.capture(accessRevokedSecret, lab.model, { connectionName: 'auth-pg' }),
    PermissionDenied,
  );

  // Explicit allowedSecretRefs allowlist ALSO authorizes cleanly
  const allowlistedConns = new DataConnections(lab.db, {
    snapshotStorageRoot: lab.snapshotDir,
    secrets,
    allowLocalHttp: true,
    allowedSecretRefs: [
      `${lab.model.document.id}:pg-local`,
      `${lab.model.document.id}:pg-local-ssl-require`,
      `${lab.model.document.id}:pg-prod-url`,
    ],
  });
  assert.equal((await allowlistedConns.probeSchema(accessRevokedSecret, lab.model, 'auth-pg')).rowCount, 1);

  // 1b. PG secret URL host/port/db mismatch & TLS downgrade rejection
  const prodConns = new DataConnections(lab.db, {
    snapshotStorageRoot: lab.snapshotDir,
    secrets,
    allowLocalHttp: true,
    allowedSecretRefs: ['pg-prod-url'],
    dnsLookup: async () => [{ address: '93.184.216.34', family: 4 }],
  });
  await prodConns.register(accessRevokedSecret, lab.model, {
    name: 'pg-host-mismatch',
    kind: 'postgres_readonly',
    secretRef: 'pg-prod-url',
    config: { host: 'evil.example.com', port: 5432, database: 'prod_db', table: 'orders' },
  });
  await assert.rejects(
    () => prodConns.probeSchema(accessRevokedSecret, lab.model, 'pg-host-mismatch'),
    /config host must match secret URL host/i,
  );
  await prodConns.register(accessRevokedSecret, lab.model, {
    name: 'pg-port-mismatch',
    kind: 'postgres_readonly',
    secretRef: 'pg-prod-url',
    config: { host: 'db.example.com', port: 5433, database: 'prod_db', table: 'orders' },
  });
  await assert.rejects(
    () => prodConns.probeSchema(accessRevokedSecret, lab.model, 'pg-port-mismatch'),
    /config port must match secret URL port/i,
  );
  await prodConns.register(accessRevokedSecret, lab.model, {
    name: 'pg-db-mismatch',
    kind: 'postgres_readonly',
    secretRef: 'pg-prod-url',
    config: { host: 'db.example.com', port: 5432, database: 'other_db', table: 'orders' },
  });
  await assert.rejects(
    () => prodConns.probeSchema(accessRevokedSecret, lab.model, 'pg-db-mismatch'),
    /config database must match secret URL database/i,
  );
  // Remote PG ssl=false is rejected even when allowLocalHttp=true (loopback-only exemption)
  await assert.rejects(
    () =>
      prodConns.register(accessRevokedSecret, lab.model, {
        name: 'pg-remote-ssl-false-disallowed',
        kind: 'postgres_readonly',
        secretRef: 'pg-prod-url',
        config: { host: 'db.example.com', port: 5432, database: 'prod_db', table: 'orders', ssl: false },
      }),
    /require SSL/i,
  );
  // Loopback PG with ssl=false passes registration under allowLocalHttp=true, but still rejects TLS downgrade when secret URL specifies sslmode=require
  await allowlistedConns.register(accessRevokedSecret, lab.model, {
    name: 'pg-ssl-downgrade',
    kind: 'postgres_readonly',
    secretRef: 'pg-local-ssl-require',
    config: { host: pgUrl.hostname, port: pgPort, database: pgDb, schema: lab.schema, table: 'orders', ssl: false },
  });
  await assert.rejects(
    () => allowlistedConns.probeSchema(accessRevokedSecret, lab.model, 'pg-ssl-downgrade'),
    /secret URL requires SSL/i,
  );

  // 1c. PG SSRF & DNS rebinding protection when allowLocalHttp is false
  let rebindDnsCall = 0;
  const strictPgConns = new DataConnections(lab.db, {
    snapshotStorageRoot: lab.snapshotDir,
    secrets,
    allowLocalHttp: false,
    allowedSecretRefs: ['pg-prod-url'],
    dnsLookup: async host => {
      if (host === 'rebind.example.com') {
        rebindDnsCall += 1;
        return rebindDnsCall === 1
          ? [{ address: '93.184.216.34', family: 4 }]
          : [{ address: '169.254.169.254', family: 4 }];
      }
      if (host === 'private-pg.example.com') return [{ address: '10.0.0.42', family: 4 }];
      return [{ address: '93.184.216.34', family: 4 }];
    },
  });
  for (const badHost of ['127.0.0.1', 'localhost', '169.254.169.254', '10.0.0.1', '::1', '::ffff:127.0.0.1', 'private-pg.example.com']) {
    await assert.rejects(
      () =>
        strictPgConns.register(accessRevokedSecret, lab.model, {
          name: `ssrf-${badHost.replace(/[^a-z0-9]/gi, '_')}`,
          kind: 'postgres_readonly',
          secretRef: 'pg-prod-url',
          config: { host: badHost, port: 5432, database: 'prod_db', table: 'orders' },
        }),
      InvalidInput,
      `Expected PG SSRF host ${badHost} to be rejected`,
    );
  }
  await assert.rejects(
    () =>
      strictPgConns.register(accessRevokedSecret, lab.model, {
        name: 'pg-remote-nossl',
        kind: 'postgres_readonly',
        secretRef: 'pg-prod-url',
        config: { host: 'db.example.com', port: 5432, database: 'prod_db', table: 'orders', ssl: false },
      }),
    /require SSL/i,
  );
  // Register with first DNS resolution (public IP), then second DNS resolution rebinds to metadata IP -> rejected at connect time!
  await strictPgConns.register(accessRevokedSecret, lab.model, {
    name: 'pg-rebind',
    kind: 'postgres_readonly',
    secretRef: 'pg-prod-url',
    config: { host: 'rebind.example.com', port: 5432, database: 'prod_db', table: 'orders' },
  });
  await assert.rejects(
    () => strictPgConns.probeSchema(accessRevokedSecret, lab.model, 'pg-rebind'),
    /private or loopback/i,
  );

  // 1d. SQL lexer validation
  const validQueries = [
    `SELECT id, name FROM public.orders WHERE status = 'ok''s' AND amount > 0`,
    `WITH recent AS (SELECT id, pg_id FROM public.orders) SELECT id, pg_id FROM recent`,
  ];
  for (const q of validQueries) {
    assert.equal(validateReadOnlySelectQuery(q), q);
  }
  const maliciousQueries = [
    `SELECT 1) UNION ALL SELECT 1 --`,
    `SELECT 1 -- comment`,
    `SELECT /* comment */ 1`,
    `SELECT 1; DROP TABLE orders`,
    `SELECT $$hello$$`,
    `SELECT $1`,
    `SELECT E'\\x41'`,
    `SELECT U&"pg_sleep"(1)`,
    `SELECT * INTO evil FROM orders`,
    `SELECT * FROM orders FOR UPDATE`,
    `SELECT * FROM orders FOR SHARE`,
    `SELECT pg_sleep(5)`,
    `SELECT "pg_read_file"('/etc/passwd')`,
    `SELECT * FROM pg_shadow`,
    `SELECT * FROM "pg_catalog".pg_roles`,
    `SELECT lo_import('/etc/passwd')`,
    `SELECT dblink('host=evil', 'SELECT 1')`,
    `SELECT set_config('log_statement', 'none', false)`,
    `SELECT query_to_xml('SELECT 1', true, false, '')`,
    `WITH x AS (DELETE FROM orders RETURNING *) SELECT * FROM x`,
  ];
  for (const bad of maliciousQueries) {
    assert.throws(() => validateReadOnlySelectQuery(bad), InvalidInput, `Expected SQL query to be rejected: ${bad}`);
  }

  // 1e. DataConnections.register existing-row overwrite privilege escalation guard
  const orgs = new Organizations(lab.db);
  const org = await orgs.create(accessRevokedSecret, { id: 'sec-org', displayName: 'Sec Org' });
  await orgs.setMember(accessRevokedSecret, { organizationId: org.id, memberOwner: 'bob', role: 'editor' });
  const publicCsv = join(lab.inputDir, 'pub.csv');
  writeFileSync(publicCsv, 'id,name\n1,Alpha\n');
  await setGrants(lab.db, 'bob', [
    { resource: lab.model.document.id, permission: 'view_definition' },
    { resource: lab.model.document.id, permission: 'edit_definition' },
    { resource: resource(lab.model.document.id, 'datasource', 'PublicOrders'), permission: 'view_definition' },
    { resource: resource(lab.model.document.id, 'datasource', 'PublicOrders'), permission: 'ingest_source' },
    { resource: resource(lab.model.document.id, 'source', 'PublicOrderSource'), permission: 'read_source' },
  ]);
  const aliceOrg = (await Access.load(lab.db, { owner: owner, scopes: ['ontology:read', 'ontology:write'] })).forOrganization(org.id);
  const bobOrg = (await Access.load(lab.db, { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] })).forOrganization(org.id);
  await localConns.register(aliceOrg, lab.model, {
    name: 'protected-conn',
    kind: 'file_csv',
    datasource: 'SecretRecords',
    classification: { sensitivity: 'RESTRICTED', compartments: ['PII'] },
    config: { path: publicCsv },
  });
  // Bob lacks SecretRecords & PII clearance -> cannot overwrite Alice's protected-conn with a public config!
  await assert.rejects(
    () =>
      localConns.register(bobOrg, lab.model, {
        name: 'protected-conn',
        kind: 'file_csv',
        datasource: 'PublicOrders',
        classification: { sensitivity: 'INTERNAL', compartments: [] },
        config: { path: publicCsv },
      }),
    PermissionDenied,
  );
  const preserved = await localConns.get(aliceOrg, lab.model, 'protected-conn');
  assert.equal(preserved.datasource, 'SecretRecords');
  assert.deepEqual(preserved.classification.compartments, ['PII']);
});

test('2. data-connections P1: streaming bounded file_csv reads & postgres_readonly NULL/boundary/microsecond watermarks', async t => {
  const lab = await setupLab();
  t.after(lab.close);

  const owner = 'alice';
  const pgUrl = new URL(lab.url);
  const pgPort = Number(pgUrl.port || 5432);
  const pgDb = pgUrl.pathname.slice(1) || 'postgres';
  const pgSecretRes = connectionSecretResource(lab.model.document.id, owner, 'postgres_readonly', 'pg-wm');
  await setGrants(lab.db, owner, [
    ...businessGrants(lab.model),
    { resource: lab.model.document.id, permission: 'edit_definition' },
    { resource: resource(lab.model.document.id, 'datasource', 'PublicOrders'), permission: 'ingest_source' },
    { resource: pgSecretRes, permission: 'ingest_source' },
  ]);
  const access = await Access.load(lab.db, { owner, scopes: ['ontology:read', 'ontology:write'] });

  // 2a. Streaming CSV bounded by maxRows + multiline quoted fields & escaped quotes across chunk boundaries
  const csvPath = join(lab.inputDir, 'large_multiline.csv');
  const lines = ['id,name,note'];
  for (let i = 1; i <= 500; i++) {
    // Long note forces multiple 64KiB chunks so quotes & CRLF cross chunk boundaries
    lines.push(`R-${i},"Item ""${i}""\r\nLine2","${'x'.repeat(300)}"`);
  }
  writeFileSync(csvPath, '\uFEFF' + lines.join('\r\n') + '\r\n', 'utf8');

  const opts = {
    allowedInputRoots: [lab.inputDir],
    snapshotStorageRoot: lab.snapshotDir,
    allowLocalHttp: true,
    secrets: { async get() { return lab.url; } },
  };
  const conns = new DataConnections(lab.db, opts);
  const snaps = new InputSnapshots(lab.db, opts);

  await conns.register(access, lab.model, {
    name: 'large-csv',
    kind: 'file_csv',
    datasource: 'PublicOrders',
    config: { path: csvPath },
  });

  // probeSchema streams without OOM and returns exact count + 10 sample rows with intact quotes/newlines
  const probed = await conns.probeSchema(access, lab.model, 'large-csv');
  assert.equal(probed.rowCount, 500);
  assert.equal(probed.sampleRows.length, 10);
  assert.equal(probed.sampleRows[0]!.name, 'Item "1"\r\nLine2');

  // capture & readConnectionRows reject immediately when rows > maxRows
  await assert.rejects(
    () => snaps.capture(access, lab.model, { connectionName: 'large-csv', maxRows: 50 }),
    Conflict,
  );
  await assert.rejects(
    () => conns.readConnectionRows(access, lab.model, 'large-csv', 50),
    Conflict,
  );
  // capture succeeds when maxRows >= 500
  const okSnap = await snaps.capture(access, lab.model, { connectionName: 'large-csv', maxRows: 500 });
  assert.equal(okSnap.rowCount, 500);

  // 2b. postgres_readonly NULL, microsecond, and same-timestamp boundary watermarks
  await lab.db.query(`
    CREATE TABLE ${lab.db.schema}.wm_orders (
      id text PRIMARY KEY,
      name text NOT NULL,
      updated_at timestamptz
    );
    INSERT INTO ${lab.db.schema}.wm_orders VALUES
      ('O-1', 'Alpha', '2026-12-01T10:00:00.123456Z'),
      ('O-2', 'Beta',  '2026-12-01T10:00:00.123456Z'),
      ('O-3', 'Gamma', '2026-12-01T10:00:00.123457Z'),
      ('O-NULL', 'NoTs', NULL);
  `);

  await conns.register(access, lab.model, {
    name: 'pg-wm-conn',
    kind: 'postgres_readonly',
    secretRef: 'pg-wm',
    datasource: 'PublicOrders',
    syncMode: 'incremental',
    watermarkColumn: 'updated_at',
    config: { host: pgUrl.hostname, port: pgPort, database: pgDb, schema: lab.schema, table: 'wm_orders' },
  });

  // Initial capture with NULL row present: watermarkTo must NOT be clobbered to null by NULLS LAST,
  // and must preserve full 6-digit microsecond precision (.123457)!
  const snap1 = await snaps.capture(access, lab.model, {
    connectionName: 'pg-wm-conn',
    observedAt: '2026-12-01T11:00:00Z',
  });
  assert.equal(snap1.rowCount, 4);
  assert.equal(snap1.watermarkFrom, '2026-12-01T10:00:00.123456Z');
  assert.equal(snap1.watermarkTo, '2026-12-01T10:00:00.123457Z');

  // Strict `>` distinguishes 1-microsecond difference (.123457 > .123456)
  const snapStrict = await snaps.capture(access, lab.model, {
    connectionName: 'pg-wm-conn',
    watermarkFrom: '2026-12-01T10:00:00.123456Z',
    observedAt: '2026-12-01T11:01:00Z',
  });
  const strictRows = (await snaps.readAllRows(access, lab.model, snapStrict.id)).rows;
  assert.deepEqual(strictRows.map(r => r.data.id), ['O-3']);

  // Inclusive + includeNullWatermarks (used by PipelineSyncScheduler) captures same-timestamp peers AND NULL rows!
  const snapInclusive = await snaps.capture(access, lab.model, {
    connectionName: 'pg-wm-conn',
    watermarkFrom: '2026-12-01T10:00:00.123456Z',
    watermarkInclusive: true,
    includeNullWatermarks: true,
    observedAt: '2026-12-01T11:02:00Z',
  });
  const incRows = (await snaps.readAllRows(access, lab.model, snapInclusive.id)).rows;
  assert.deepEqual(incRows.map(r => r.data.id).sort(), ['O-1', 'O-2', 'O-3', 'O-NULL']);
  assert.equal(snapInclusive.watermarkTo, '2026-12-01T10:00:00.123457Z');

  // Missing watermarkColumn on custom PG query fails cleanly with InvalidInput
  await conns.register(access, lab.model, {
    name: 'pg-bad-wm',
    kind: 'postgres_readonly',
    secretRef: 'pg-wm',
    datasource: 'PublicOrders',
    syncMode: 'incremental',
    watermarkColumn: 'nonexistent_col',
    config: {
      host: pgUrl.hostname,
      port: pgPort,
      database: pgDb,
      query: `SELECT id, name FROM ${lab.db.schema}.wm_orders`,
    },
  });
  await assert.rejects(
    () => snaps.capture(access, lab.model, { connectionName: 'pg-bad-wm' }),
    /Missing PostgreSQL watermark column/i,
  );
});

test('3. inbound-listeners P0: HMAC deliveryId binding, org viewer write-scope enforcement, and actorOwner RLS', async t => {
  const lab = await setupLab();
  t.after(lab.close);

  const listeners = new InboundListeners(lab.db, lab.metadata, lab.capabilities.functions);
  const fullListenerGrants = [
    ...businessGrants(lab.model),
    { resource: `${lab.model.document.id}/listener/PublicOrders`, permission: 'ingest_listener' as const },
    { resource: resource(lab.model.document.id, 'datasource', 'PublicOrders'), permission: 'ingest_source' as const },
  ];
  await setGrants(lab.db, 'alice', fullListenerGrants);
  await setGrants(lab.db, 'viewer-bob', fullListenerGrants);

  const alice = await Access.load(lab.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
  const orgs = new Organizations(lab.db);
  const org = await orgs.create(alice, { id: 'inb-org', displayName: 'Inbound Org' });
  await orgs.setMember(alice, { organizationId: org.id, memberOwner: 'viewer-bob', role: 'viewer' });
  const bobOrgViewer = (await Access.load(lab.db, { owner: 'viewer-bob', scopes: ['ontology:read', 'ontology:write'] })).forOrganization(org.id);
  const aliceOrgAdmin = (await Access.load(lab.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] })).forOrganization(org.id);

  // 3a. Org viewer MUST be rejected by requireWriteScope on create, revoke, and submitStreamBatch
  const expiresAt = new Date(Date.now() + 86_400_000).toISOString();
  const rateLimit = { perMinute: 60, burst: 10 };
  await assert.rejects(
    () =>
      listeners.create(bobOrgViewer, lab.model, {
        datasource: 'PublicOrders',
        stream: 'orders',
        authKind: 'hmac_sha256',
        rateLimit,
        expiresAt,
      }),
    PermissionDenied,
  );
  await assert.rejects(
    () =>
      listeners.submitStreamBatch(bobOrgViewer, lab.model, {
        batchId: 'b-1',
        source: 'PublicOrders',
        stream: 'orders',
        mode: 'stream',
        observedAt: new Date().toISOString(),
        rows: [{ id: '1', name: 'One' }],
      }),
    PermissionDenied,
  );

  const orgListener = await listeners.create(aliceOrgAdmin, lab.model, {
    datasource: 'PublicOrders',
    stream: 'orders',
    authKind: 'hmac_sha256',
    rateLimit,
    expiresAt,
  });
  await assert.rejects(
    () => listeners.revoke(bobOrgViewer, lab.model, { id: orgListener.id }),
    PermissionDenied,
  );

  // 3b. HMAC-SHA256 MUST bind x-foundry-delivery-id (`${ts}.${deliveryId}.${rawBody}`)
  const privListener = await listeners.create(alice, lab.model, {
    datasource: 'PublicOrders',
    stream: 'priv-orders',
    authKind: 'hmac_sha256',
    rateLimit,
    expiresAt,
  });
  const body = Buffer.from(JSON.stringify({ rows: [{ id: 'ord-1', name: 'First' }] }), 'utf8');
  const ts = String(Math.floor(Date.now() / 1000));

  // Legacy signature without deliveryId -> 401 Unauthorized
  const legacySig = createHmac('sha256', privListener.secret!).update(ts).update('.').update(body).digest('hex');
  await assert.rejects(
    () =>
      listeners.deliver(
        privListener.id,
        {
          'x-foundry-timestamp': ts,
          'x-foundry-delivery-id': 'del-1',
          'x-foundry-signature': `sha256=${legacySig}`,
        },
        body,
      ),
    Unauthorized,
  );

  // Swapped x-foundry-delivery-id header -> 401 Unauthorized
  const boundSigDel1 = createHmac('sha256', privListener.secret!)
    .update(ts)
    .update('.')
    .update('del-1')
    .update('.')
    .update(body)
    .digest('hex');
  await assert.rejects(
    () =>
      listeners.deliver(
        privListener.id,
        {
          'x-foundry-timestamp': ts,
          'x-foundry-delivery-id': 'del-swapped',
          'x-foundry-signature': `sha256=${boundSigDel1}`,
        },
        body,
      ),
    Unauthorized,
  );

  // Matching deliveryId -> 202 Accepted (even under ENFORCE_OWNER_RLS=true via actorOwner!)
  await installOwnerIsolation(lab.db);
  const roleName = 'inb_rls_' + randomUUID().replaceAll('-', '').slice(0, 12);
  await lab.db.query(`CREATE ROLE ${roleName} LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS`);
  await lab.db.query(`GRANT USAGE ON SCHEMA ${lab.db.schema} TO ${roleName}`);
  await lab.db.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${lab.db.schema} TO ${roleName}`);
  await lab.db.query(`GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${lab.db.schema} TO ${roleName}`);
  const roleUrl = new URL(lab.url);
  roleUrl.username = roleName;
  roleUrl.password = 'synthetic-only';
  const rlsDb = new Database(roleUrl.toString(), lab.schema, undefined, undefined, true);
  t.after(async () => {
    await rlsDb.close();
    await lab.db.query(`REVOKE ALL ON ALL SEQUENCES IN SCHEMA ${lab.db.schema} FROM ${roleName}`).catch(() => {});
    await lab.db.query(`REVOKE ALL ON ALL TABLES IN SCHEMA ${lab.db.schema} FROM ${roleName}`).catch(() => {});
    await lab.db.query(`REVOKE USAGE ON SCHEMA ${lab.db.schema} FROM ${roleName}`).catch(() => {});
    await lab.db.query(`DROP ROLE IF EXISTS ${roleName}`).catch(() => {});
  });
  await assertOwnerIsolation(rlsDb);

  const rlsListeners = new InboundListeners(rlsDb, new Metadata(rlsDb, lab.model.document.id), lab.capabilities.functions);
  const delivered = await rlsListeners.deliver(
    privListener.id,
    {
      'x-foundry-timestamp': ts,
      'x-foundry-delivery-id': 'del-1',
      'x-foundry-signature': `sha256=${boundSigDel1}`,
    },
    body,
  );
  assert.equal(delivered.status, 202);
  assert.equal(delivered.body.state, 'enqueued');
  const aliceRls = await Access.load(rlsDb, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
  const listRes = await rlsListeners.deliveries(aliceRls, lab.model, { listenerId: privListener.id });
  assert.equal(listRes.items.length, 1);

  // Live write-scope revocation on org listener creator rejects delivery
  await orgs.setMember(alice, { organizationId: org.id, memberOwner: 'carol', role: 'editor' });
  await setGrants(lab.db, 'carol', fullListenerGrants);
  const carolOrg = (await Access.load(lab.db, { owner: 'carol', scopes: ['ontology:read', 'ontology:write'] })).forOrganization(org.id);
  const carolListener = await listeners.create(carolOrg, lab.model, {
    datasource: 'PublicOrders',
    stream: 'carol-stream',
    authKind: 'hmac_sha256',
    rateLimit,
    expiresAt,
  });
  // Demote carol from editor to viewer
  await orgs.setMember(alice, { organizationId: org.id, memberOwner: 'carol', role: 'viewer' });
  const carolSig = createHmac('sha256', carolListener.secret!)
    .update(ts)
    .update('.')
    .update('carol-del-1')
    .update('.')
    .update(body)
    .digest('hex');
  await assert.rejects(
    () =>
      listeners.deliver(
        carolListener.id,
        {
          'x-foundry-timestamp': ts,
          'x-foundry-delivery-id': 'carol-del-1',
          'x-foundry-signature': `sha256=${carolSig}`,
        },
        body,
      ),
    PermissionDenied,
  );
});

test('4. data-health & pipeline-input-verification P0/P1/P2: ACLs, ontology-scoped consumer_lag, projectionLineage, cross-actor receipt, worker tick/sweep under RLS', async t => {
  const lab = await setupLab();
  t.after(lab.close);

  const health = new DataHealthEngine(lab.db);
  const connOpts = { allowedInputRoots: [lab.inputDir], snapshotStorageRoot: lab.snapshotDir };
  const conns = new DataConnections(lab.db, connOpts);
  const snaps = new InputSnapshots(lab.db, connOpts);
  const pipes = new Pipelines(lab.db, { ...connOpts, functions: lab.capabilities.functions });
  const scheduler = new PipelineSyncScheduler(lab.db, { ...connOpts, functions: lab.capabilities.functions });

  const fullGrants = [
    ...businessGrants(lab.model),
    { resource: lab.model.document.id, permission: 'edit_definition' as const },
    { resource: resource(lab.model.document.id, 'datasource', 'PublicOrders'), permission: 'ingest_source' as const },
    { resource: resource(lab.model.document.id, 'datasource', 'SecretRecords'), permission: 'ingest_source' as const },
  ];
  await setGrants(lab.db, 'alice', fullGrants);
  await lab.db.query(`INSERT INTO ${lab.db.schema}.security_memberships(subject, kind, name) VALUES ('alice', 'marking', 'PII') ON CONFLICT DO NOTHING`);

  const publicOnlyGrants = [
    { resource: lab.model.document.id, permission: 'view_definition' as const },
    { resource: resource(lab.model.document.id, 'datasource', 'PublicOrders'), permission: 'view_definition' as const },
    { resource: resource(lab.model.document.id, 'source', 'PublicOrderSource'), permission: 'read_source' as const },
    { resource: resource(lab.model.document.id, 'object', 'OrderRecord'), permission: 'view_definition' as const },
    { resource: resource(lab.model.document.id, 'object', 'OrderRecord'), permission: 'view_objects' as const },
  ];
  await setGrants(lab.db, 'bob', publicOnlyGrants);

  const alice = await Access.load(lab.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
  const orgs = new Organizations(lab.db);
  const org = await orgs.create(alice, { id: 'dh-org', displayName: 'DataHealth Org' });
  await orgs.setMember(alice, { organizationId: org.id, memberOwner: 'bob', role: 'editor' });

  const aliceOrg = (await Access.load(lab.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] })).forOrganization(org.id);
  const bobOrg = (await Access.load(lab.db, { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] })).forOrganization(org.id);

  // 4a. DataHealth datasource & classification ACLs
  const pubCsv = join(lab.inputDir, 'dh_pub.csv');
  const secCsv = join(lab.inputDir, 'dh_sec.csv');
  writeFileSync(pubCsv, 'id,name\n1,Pub\n');
  writeFileSync(secCsv, 'id,name\n1,Sec\n');

  await conns.register(aliceOrg, lab.model, { name: 'pub-conn', kind: 'file_csv', datasource: 'PublicOrders', config: { path: pubCsv } });
  await conns.register(aliceOrg, lab.model, {
    name: 'sec-conn',
    kind: 'file_csv',
    datasource: 'SecretRecords',
    classification: { sensitivity: 'RESTRICTED', compartments: ['PII'] },
    config: { path: secCsv },
  });
  const pubPipe = await pipes.register(aliceOrg, lab.model, {
    name: 'pub-pipe',
    version: '1.0.0',
    targetDatasource: 'PublicOrders',
    definition: { primaryInput: 'raw', inputs: [{ alias: 'raw', connectionName: 'pub-conn' }], steps: [], expectations: [] },
  });
  const secPipe = await pipes.register(aliceOrg, lab.model, {
    name: 'sec-pipe',
    version: '1.0.0',
    targetDatasource: 'SecretRecords',
    definition: { primaryInput: 'raw', inputs: [{ alias: 'raw', connectionName: 'sec-conn' }], steps: [], expectations: [] },
  });

  const pubCheck = await health.registerCheck(aliceOrg, lab.model, {
    name: 'pub-fresh',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: pubPipe.id },
    config: { maxStalenessSeconds: 300 },
  });
  const secCheck = await health.registerCheck(aliceOrg, lab.model, {
    name: 'sec-fresh',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: secPipe.id },
    config: { maxStalenessSeconds: 300 },
  });
  await health.evaluateCheck(aliceOrg, lab.model, { checkId: pubCheck.id });
  await health.evaluateCheck(aliceOrg, lab.model, { checkId: secCheck.id });

  // Bob lacks SecretRecords & PII clearance -> PermissionDenied on direct operations, omitted on list/evaluateAll!
  await assert.rejects(() => health.getCheck(bobOrg, lab.model, { checkId: secCheck.id }), PermissionDenied);
  await assert.rejects(() => health.evaluateCheck(bobOrg, lab.model, { checkId: secCheck.id }), PermissionDenied);
  await assert.rejects(() => health.readMetrics(bobOrg, lab.model, { checkId: secCheck.id }), PermissionDenied);
  await assert.rejects(() => health.deleteCheck(bobOrg, lab.model, { checkId: secCheck.id }), PermissionDenied);
  await assert.rejects(
    () =>
      health.registerCheck(bobOrg, lab.model, {
        name: 'bob-sec-attempt',
        kind: 'quarantine_spike',
        target: { kind: 'datasource', datasource: 'SecretRecords' },
        config: { criticalThreshold: 0 },
      }),
    PermissionDenied,
  );
  assert.deepEqual((await health.listChecks(bobOrg, lab.model)).map(c => c.id), [pubCheck.id]);
  assert.ok((await health.listEvaluations(bobOrg, lab.model)).every(e => e.checkId === pubCheck.id));
  assert.ok((await health.listAlerts(bobOrg, lab.model)).every(a => a.checkId === pubCheck.id));
  const batchBob = await health.evaluateAll(bobOrg, lab.model);
  assert.deepEqual(batchBob.results.map(r => r.checkId), [pubCheck.id]);

  // 4b. Cross-actor pipeline-input-verification (Actor A schedules, Actor B evaluates freshness!)
  const { publicKey, privateKey } = generateKeyPairSync('ed25519');
  const prevPub = process.env.FOUNDRY_PIPELINE_RECEIPT_PUBLIC_KEY;
  const prevDir = process.env.FOUNDRY_PIPELINE_RECEIPT_DIR;
  const receiptDir = join(lab.workDir, 'receipts');
  mkdirSync(receiptDir, { recursive: true });
  process.env.FOUNDRY_PIPELINE_RECEIPT_PUBLIC_KEY = publicKey.export({ format: 'pem', type: 'spki' }).toString();
  process.env.FOUNDRY_PIPELINE_RECEIPT_DIR = receiptDir;
  t.after(() => {
    if (prevPub === undefined) delete process.env.FOUNDRY_PIPELINE_RECEIPT_PUBLIC_KEY;
    else process.env.FOUNDRY_PIPELINE_RECEIPT_PUBLIC_KEY = prevPub;
    if (prevDir === undefined) delete process.env.FOUNDRY_PIPELINE_RECEIPT_DIR;
    else process.env.FOUNDRY_PIPELINE_RECEIPT_DIR = prevDir;
  });

  const sched = await scheduler.configure(aliceOrg, lab.model, {
    pipelineId: pubPipe.id,
    intervalSeconds: 60,
    mode: 'full',
    startImmediately: true,
    skipUnchanged: true,
  });
  const t0 = new Date(Date.now() + 5_000);
  const tick1 = await scheduler.tickOne(lab.metadata, t0);
  assert.equal(tick1?.ok, true);
  assert.ok(tick1?.build);
  const idx = new Indexing(lab.db, lab.metadata);
  while (await idx.runOne()) { /* apply index transaction */ }

  const pubBytes = Buffer.from('id,name\n1,Pub\n', 'utf8');
  const pubConnRec = await conns.get(aliceOrg, lab.model, 'pub-conn');
  const tVerify = new Date(t0.getTime() + 600_000); // 10 minutes later (> maxStalenessSeconds=300!)
  const receiptPayload = {
    version: 1,
    owner: `org:${org.id}`,
    ontology: lab.model.document.id,
    release: lab.model.release,
    pipelineId: pubPipe.id,
    scheduleId: sched.id,
    definitionDigest: pubPipe.definitionDigest,
    actor: 'alice',
    inputs: [
      {
        connectionId: pubConnRec.id,
        complete: true,
        contentSha256: createHash('sha256').update(pubBytes).digest('hex'),
        rows: 1,
        collectedAt: tVerify.toISOString(),
      },
    ],
  };
  const sigB64 = sign(null, Buffer.from(jcsCanonicalJson(receiptPayload), 'utf8'), privateKey).toString('base64');
  writeFileSync(
    join(receiptDir, `${sched.id}.json`),
    JSON.stringify({ payload: receiptPayload, signature: sigB64 }),
  );
  const tick2 = await scheduler.tickOne(lab.metadata, tVerify);
  assert.equal(tick2?.ok, true);
  assert.equal(tick2?.skipped, true);

  // Actor B (bobOrg, DIFFERENT actor from alice!) evaluates pubCheck -> MUST see verified freshness (`healthy`)!
  const bobEvalFresh = await health.evaluateCheck(bobOrg, lab.model, { checkId: pubCheck.id }, { now: tVerify });
  assert.equal(bobEvalFresh.status, 'healthy');
  assert.equal(bobEvalFresh.reasonCode, 'OK');

  // If schedule creator Alice loses ingest_source -> Bob's evaluation fails closed to STALE_DATA!
  await setGrants(lab.db, 'alice', businessGrants(lab.model));
  const bobEvalAfterCreatorRevoked = await health.evaluateCheck(
    bobOrg,
    lab.model,
    { checkId: pubCheck.id },
    { now: new Date(tVerify.getTime() + 1_000) },
  );
  assert.equal(bobEvalAfterCreatorRevoked.reasonCode, 'STALE_DATA');
  await setGrants(lab.db, 'alice', fullGrants);

  // 4c. Ontology-scoped consumer_lag (mutations in Ontology B do NOT inflate lag in Ontology A!)
  const otherDoc = createHardeningOntology('OtherOntologyB');
  const metaB = new Metadata(lab.db, otherDoc.id);
  const capB = assembleRuntime(
    lab.db,
    otherDoc.functionTypes,
    new Map([
      ['ReadPublicOrders', async () => ({})],
      ['ReadSecretRecords', async () => ({})],
      ['PureRowTransform', async () => ({})],
      ['EditingRowTransform', async () => ({})],
      ['SourceRowTransform', async () => ({})],
      ['ModelRowTransform', async () => ({})],
    ]),
    new Map([
      ['PublicOrders', { async assertCurrent() {}, async apply(): Promise<never> { throw new Error('unused'); } }],
      ['SecretRecords', { async assertCurrent() {}, async apply(): Promise<never> { throw new Error('unused'); } }],
    ]),
  );
  await setGrants(lab.db, 'publisher', [
    { resource: lab.model.document.id, permission: 'manage_definition' },
    { resource: otherDoc.id, permission: 'manage_definition' },
  ]);
  const pubAccess = await Access.load(lab.db, { owner: 'publisher', scopes: [] });
  const modelB = await metaB.publish(otherDoc, capB, pubAccess);
  await setGrants(lab.db, 'alice', [...fullGrants, ...businessGrants(modelB)]);
  const aliceBoth = await Access.load(lab.db, {
    owner: 'alice',
    scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
  });

  const subsA = new ChangeSubscriptions(lab.db, new Tasks(lab.db, lab.metadata), undefined, lab.metadata);
  const subA = await subsA.subscribe(aliceBoth, lab.model, {
    requestId: 'sub-a',
    conversationId: 'conv-a',
    types: ['OrderRecord'],
  });
  const lagCheckA = await health.registerCheck(aliceBoth, lab.model, {
    name: 'lag-a',
    kind: 'consumer_lag',
    target: { kind: 'consumer', consumerKind: 'subscription', consumerId: subA.id },
    config: { criticalLagCommits: 1 },
  });

  // Apply 3 edits in Ontology B -> Ontology A lag MUST stay 0!
  for (let i = 1; i <= 3; i++) {
    await capB.actions.apply(aliceBoth, modelB, 'UpsertOrder', { id: `b-${i}`, name: `B ${i}` }, `req-b-${i}`);
  }
  const evalLagAfterB = await health.evaluateCheck(aliceBoth, lab.model, { checkId: lagCheckA.id });
  assert.equal(evalLagAfterB.status, 'healthy');
  assert.equal(evalLagAfterB.measuredValue, 0);

  // Apply 2 edits in Ontology A -> Ontology A lag MUST be 2 (> criticalLagCommits=1)!
  for (let i = 1; i <= 2; i++) {
    await lab.capabilities.actions.apply(aliceBoth, lab.model, 'UpsertOrder', { id: `a-${i}`, name: `A ${i}` }, `req-a-${i}`);
  }
  const evalLagAfterA = await health.evaluateCheck(aliceBoth, lab.model, { checkId: lagCheckA.id });
  assert.equal(evalLagAfterA.status, 'critical');
  assert.equal(evalLagAfterA.measuredValue, 2);

  // A cursor at B's newer commit has no scoped suffix. A's older tip must survive.
  await capB.actions.apply(aliceBoth, modelB, 'UpsertOrder', { id: 'b-4', name: 'B 4' }, 'req-b-4');
  await lab.db.query(
    `UPDATE ${lab.db.schema}.change_subscriptions
     SET position=(SELECT max(commit_seq) FROM ${lab.db.schema}.change_commits WHERE owner='alice')
     WHERE id=$1`, [subA.id],
  );
  const caughtUp = await health.evaluateCheck(aliceBoth, lab.model, { checkId: lagCheckA.id });
  assert.equal(caughtUp.measuredValue, 0);
  assert.notEqual(evalLagAfterA.details.latestCommit, '0');
  assert.equal(caughtUp.details.latestCommit, evalLagAfterA.details.latestCommit);

  // 4d. projectionLineage for object_type freshness across compatible publication upgrade
  const objFreshCheck = await health.registerCheck(aliceBoth, lab.model, {
    name: 'order-obj-fresh',
    kind: 'freshness',
    target: { kind: 'object_type', objectType: 'OrderRecord' },
    config: { maxStalenessSeconds: 3600 },
  });
  const v2Doc: OntologyDocument = {
    ...createHardeningOntology(lab.model.document.id),
    version: '2',
    objectTypes: createHardeningOntology(lab.model.document.id).objectTypes.map(ot =>
      ot.apiName === 'OrderRecord'
        ? {
            ...ot,
            properties: {
              ...ot.properties,
              extraNote: { description: 'Compatible additive property', schema: { type: 'string' }, required: false },
            },
          }
        : ot,
    ),
  };
  const modelV2 = await lab.metadata.publish(v2Doc, lab.capabilities, pubAccess);
  const evalObjV2 = await health.evaluateCheck(aliceBoth, modelV2, { checkId: objFreshCheck.id });
  assert.equal(evalObjV2.status, 'healthy');
  assert.equal(evalObjV2.reasonCode, 'OK');

  // 4e. P2 DataHealthEngine.tickOne + sweepPendingAlertsForWorker under ENFORCE_OWNER_RLS=true + SSRF deliverer
  await installOwnerIsolation(lab.db);
  const roleName = 'dh_wkr_' + randomUUID().replaceAll('-', '').slice(0, 12);
  await lab.db.query(`CREATE ROLE ${roleName} LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS`);
  await lab.db.query(`GRANT USAGE ON SCHEMA ${lab.db.schema} TO ${roleName}`);
  await lab.db.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${lab.db.schema} TO ${roleName}`);
  await lab.db.query(`GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${lab.db.schema} TO ${roleName}`);
  const roleUrl = new URL(lab.url);
  roleUrl.username = roleName;
  roleUrl.password = 'synthetic-only';
  const rlsDb = new Database(roleUrl.toString(), lab.schema, undefined, undefined, true);
  t.after(async () => {
    await rlsDb.close();
    await lab.db.query(`REVOKE ALL ON ALL SEQUENCES IN SCHEMA ${lab.db.schema} FROM ${roleName}`).catch(() => {});
    await lab.db.query(`REVOKE ALL ON ALL TABLES IN SCHEMA ${lab.db.schema} FROM ${roleName}`).catch(() => {});
    await lab.db.query(`REVOKE USAGE ON SCHEMA ${lab.db.schema} FROM ${roleName}`).catch(() => {});
    await lab.db.query(`DROP ROLE IF EXISTS ${roleName}`).catch(() => {});
  });
  await assertOwnerIsolation(rlsDb);

  const healthRls = new DataHealthEngine(rlsDb);
  const metaRls = new Metadata(rlsDb, lab.model.document.id);
  const aliceRls = await Access.load(rlsDb, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
  const extCheck = await healthRls.registerCheck(aliceRls, modelV2, {
    name: 'worker-ext-alert',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    egressTarget: 'feishu:ops-room',
  });
  // Disable other checks so tickOne deterministically claims extCheck
  await lab.db.query(
    `UPDATE ${lab.db.schema}.data_health_check_dispatch SET enabled = false WHERE check_id <> $1`,
    [extCheck.id],
  );
  const tickAt = new Date(Date.now() + 5_000);
  const ticked = await healthRls.tickOne(metaRls, { defaultIntervalSeconds: 60, now: tickAt });
  assert.ok(ticked);
  assert.equal(ticked.checkId, extCheck.id);
  assert.equal(ticked.status, 'error');
  assert.equal(ticked.alertAction, 'emitted');
  // Second tick within interval returns undefined
  assert.equal(await healthRls.tickOne(metaRls, { defaultIntervalSeconds: 60, now: new Date(tickAt.getTime() + 5_000) }), undefined);

  // Spin up local webhook server returning Feishu-style { code: 0, receiptId: 'feishu-rcpt-1' }
  const receivedPayloads: Record<string, unknown>[] = [];
  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', chunk => chunks.push(chunk as Buffer));
    req.on('end', () => {
      receivedPayloads.push(JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown>);
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ code: 0, receiptId: 'feishu-rcpt-1' }));
    });
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const port = (server.address() as AddressInfo).port;

  // SSRF check: configuredDataHealthAlertDeliverer rejects loopback/private URLs when allowLocalHttp is false!
  assert.throws(
    () =>
      configuredDataHealthAlertDeliverer(
        { FOUNDRY_DATA_HEALTH_WEBHOOK_URL: `http://127.0.0.1:${port}/hook` },
        { allowLocalHttp: false },
      ),
    InvalidInput,
  );
  assert.throws(
    () =>
      configuredDataHealthAlertDeliverer(
        { FOUNDRY_DATA_HEALTH_WEBHOOK_URL: 'https://169.254.169.254/latest/meta-data/' },
        { allowLocalHttp: false },
      ),
    InvalidInput,
  );

  const deliverer = configuredDataHealthAlertDeliverer(
    {
      FOUNDRY_DATA_HEALTH_EGRESS_TARGETS_JSON: JSON.stringify({
        'feishu:ops-room': { url: `http://127.0.0.1:${port}/feishu` },
      }),
    },
    { allowLocalHttp: true },
  );
  assert.ok(deliverer);
  const swept = await healthRls.sweepPendingAlertsForWorker(metaRls, deliverer);
  assert.equal(swept.swept, 1);
  assert.equal(swept.delivered, 1);
  assert.equal(swept.errors, 0);
  assert.equal(receivedPayloads.length, 1);
  const alertsAfter = await healthRls.listAlerts(aliceRls, modelV2, { checkId: extCheck.id });
  assert.equal(alertsAfter[0]!.deliveryState, 'delivered');
  assert.equal(alertsAfter[0]!.deliveryReceiptId, 'feishu-rcpt-1');
});

test('replacement evidence has the same partial index on fresh and upgraded storage', async t => {
  const { db, close } = await fixture();
  t.after(close);
  const step = 'index-transactions-replacement-scope-v1';
  const index = `${db.schema}.index_transactions_replacement_scope`;
  const inspect = async () => (await db.query(
    `SELECT i.indisvalid, i.indisready, i.indisunique, pg_get_indexdef(i.indexrelid) AS ddl
       FROM pg_index i WHERE i.indexrelid=to_regclass($1) AND i.indrelid=to_regclass($2)`,
    [index, `${db.schema}.index_transactions`],
  )).rows;
  const fresh = await inspect();
  assert.equal(fresh.length, 1);
  assert.equal(fresh[0]!.indisvalid && fresh[0]!.indisready, true);
  assert.equal(fresh[0]!.indisunique, false);
  assert.match(fresh[0]!.ddl, /USING btree \(owner, ontology\) WHERE \(input \? 'replacement'::text\)$/);

  await db.query(`DROP INDEX ${index}`);
  await db.query(`DELETE FROM ${db.schema}.schema_migrations WHERE id=$1`, [step]);
  assert.ok((await upgradePublicationStorage(db, { mode: 'online' })).applied.includes(step));
  assert.deepEqual(await inspect(), fresh);
  assert.ok((await upgradePublicationStorage(db, { mode: 'online' })).skipped.includes(step));
  assert.deepEqual(await inspect(), fresh);

  // A reduced installation without indexing can still take the online expansion.
  await db.query(`ALTER TABLE ${db.schema}.index_transactions RENAME TO archived_transactions`);
  await db.query(`DELETE FROM ${db.schema}.schema_migrations WHERE id=$1`, [step]);
  assert.ok((await upgradePublicationStorage(db, { mode: 'online' })).applied.includes(step));
});

test('Pipeline build leases fence expired executors and recover only empty abandoned builds', async t => {
  let transform = async () => {};
  let calls = 0;
  const lab = await setupLab(createHardeningOntology(), new Map([['PureRowTransform', async input => {
    calls++;
    await transform();
    return input;
  }]]));
  t.after(lab.close);
  const { db, model } = lab;
  const s = db.schema;
  const grants = [
    ...businessGrants(model),
    { resource: model.document.id, permission: 'edit_definition' as const },
    { resource: resource(model.document.id, 'datasource', 'PublicOrders'), permission: 'ingest_source' as const },
  ];
  await setGrants(db, 'alice', grants);
  const access = await Access.load(db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
  const opts = { allowedInputRoots: [lab.inputDir], snapshotStorageRoot: lab.snapshotDir, functions: lab.capabilities.functions };
  const path = join(lab.inputDir, 'lease.csv');
  writeFileSync(path, 'id,name\nO-1,Alpha\n');
  await new DataConnections(db, opts).register(access, model, {
    name: 'orders-csv', kind: 'file_csv', datasource: 'PublicOrders', config: { path },
  });
  const snapshot = await new InputSnapshots(db, opts).capture(access, model, { connectionName: 'orders-csv' });
  const pipes = new Pipelines(db, opts);
  const register = (name: string) => pipes.register(access, model, {
    name, version: '1.0.0', targetDatasource: 'PublicOrders',
    definition: {
      primaryInput: 'raw', inputs: [{ alias: 'raw', connectionName: 'orders-csv' }],
      steps: [{ id: 'transform', kind: 'wasm_row_transform', functionName: 'PureRowTransform', inputFields: ['name'], outputFields: ['name'] }],
    },
  });
  const pipe = await register('lease');
  const other = await register('other');
  const run = () => pipes.run(access, model, { pipelineId: pipe.id, inputSnapshots: { raw: snapshot.id } });
  const read = async (id: string) => (await db.query(
    `SELECT state, finished_at, execution_lease_until FROM ${s}.pipeline_builds WHERE id=$1`, [id],
  )).rows[0]!;
  const abandon = async (pipelineId = pipe.id) => {
    const id = randomUUID();
    await db.query(
      `INSERT INTO ${s}.pipeline_builds
         (id,owner,ontology,release,pipeline_id,input_snapshot_ids,mode,state,expectation_report,output_classification,started_by,execution_lease_until)
       VALUES ($1,'alice',$2,$3,$4,$5,'full','running','[]',$6,'alice',clock_timestamp()-interval '1 minute')`,
      [id, model.document.id, model.release, pipelineId, [snapshot.id], JSON.stringify(snapshot.classification)],
    );
    return id;
  };

  // Set the deadline before taking the lock. The blocking transaction must NOT
  // change the tuple, otherwise PostgreSQL would re-evaluate an unguarded UPDATE.
  const holdPastExpiry = async (
    table: 'pipeline_builds' | 'pipeline_sync_schedules', id: string, releaseWriter: () => void,
  ) => {
    const lease = table === 'pipeline_builds' ? 'execution_lease_until' : 'lease_until';
    await db.query(`UPDATE ${s}.${table} SET ${lease}=clock_timestamp()+interval '500 milliseconds' WHERE id=$1`, [id]);
    await db.transaction(async blocker => {
      await db.query(`SELECT id FROM ${s}.${table} WHERE id=$1 FOR UPDATE`, [id], blocker);
      releaseWriter();
      for (;;) {
        const { rows: [status] } = await db.query(
          `SELECT ${lease} > clock_timestamp() AS live, EXISTS (
             SELECT 1 FROM pg_locks WHERE NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid))
           ) AS waiting FROM ${s}.${table} WHERE id=$1`, [id], blocker,
        );
        assert.ok(status!.live, 'writer must already be waiting before expiry');
        if (status!.waiting) break;
        await new Promise(resolve => setTimeout(resolve, 10));
      }
      await db.query(`SELECT pg_sleep(GREATEST(0,extract(epoch FROM ${lease}-clock_timestamp()))+0.02)
                      FROM ${s}.${table} WHERE id=$1`, [id], blocker);
    });
  };

  await t.test('a transient failure writing failed retries only that transition once', async t => {
    const query = db.query.bind(db);
    const denied = new PermissionDenied('synthetic transform denial');
    transform = async () => { throw denied; };
    let attempts = 0;
    t.mock.method(db, 'query', async (sql: string, values?: unknown[], client?: Parameters<typeof query>[2]) => {
      if (sql.includes(`UPDATE ${s}.pipeline_builds SET state='failed'`) && ++attempts === 1)
        throw Object.assign(new Error('synthetic disconnect'), { code: '08006' });
      return query(sql, values, client);
    });
    await assert.rejects(run, error => error === denied);
    assert.equal(calls, 1);
    assert.equal(attempts, 2);
    const [build] = await pipes.listBuilds(access, model, { pipelineId: pipe.id });
    assert.equal(build!.state, 'failed');
    assert.ok(build!.finishedAt);
  });

  for (const fenced of [false, true]) {
    await t.test(`${fenced ? 'schedule cancellation' : 'failure'} cannot finalize a build after waiting past expiry`, async () => {
      const failure = new PermissionDenied('synthetic transform denial');
      if (fenced) failure.name = 'ScheduleFenced';
      let started!: () => void, resume!: () => void;
      const paused = new Promise<void>(resolve => { started = resolve; });
      const gate = new Promise<void>(resolve => { resume = resolve; });
      transform = async () => { started(); await gate; throw failure; };
      const pending = assert.rejects(run, error => error === failure);
      await Promise.race([paused, pending]);
      const { rows: [build] } = await db.query(
        `SELECT id FROM ${s}.pipeline_builds WHERE pipeline_id=$1 AND state='running' ORDER BY started_at DESC LIMIT 1`, [pipe.id],
      );
      try {
        await holdPastExpiry('pipeline_builds', build!.id, resume);
      } finally {
        resume();
        await pending;
      }
      assert.equal((await read(build!.id))?.state, 'running');
    });
  }

  await t.test('lost commit acknowledgement cannot overwrite success or repeat the transform', async t => {
    transform = async () => {};
    const before = calls;
    const lost = Object.assign(new Error('synthetic lost COMMIT response'), { code: '08006' });
    const query = db.query.bind(db);
    let committedId = '';
    let committing: Parameters<typeof query>[2];
    t.mock.method(db, 'query', async (sql: string, values?: unknown[], client?: Parameters<typeof query>[2]) => {
      const result = await query(sql, values, client);
      if (sql.includes('UPDATE') && sql.includes('.pipeline_builds') && values?.[3] === 'succeeded') {
        committing = client;
        committedId = String(values[0]);
      }
      if (client && client === committing && sql === 'COMMIT') throw lost;
      return result;
    });
    await assert.rejects(run, error => error === lost);
    assert.equal(calls, before + 1);
    const committed = await pipes.getBuild(access, model, committedId);
    assert.equal(committed.state, 'succeeded');
    assert.equal(committed.indexTxIds.length, 1);
    assert.equal((await pipes.listRowOutcomes(access, model, committedId)).length, 1);
  });

  await t.test('renewal never revives an expired lease and the late executor cannot enqueue', async t => {
    const intervals = t.mock.method(globalThis, 'setInterval');
    const cleared = t.mock.method(globalThis, 'clearInterval');
    const submit = t.mock.method(Indexing.prototype, 'submitNext');
    let started!: () => void, resume!: () => void;
    const paused = new Promise<void>(resolve => { started = resolve; });
    const gate = new Promise<void>(resolve => { resume = resolve; });
    transform = async () => { started(); await gate; };
    const pending = run();
    await Promise.race([paused, pending]);
    let id = '';
    try {
      const running = (await db.query(
        `SELECT id, execution_lease_until BETWEEN clock_timestamp()+interval '59 minutes' AND clock_timestamp()+interval '1 hour' AS leased
         FROM ${s}.pipeline_builds WHERE pipeline_id=$1 AND state='running'`, [pipe.id],
      )).rows[0]!;
      id = running.id;
      assert.equal(running.leased, true);
      const timer = intervals.mock.calls.find(c => c.arguments[1] === 300_000)!;
      assert.equal(timer.result!.hasRef(), false);
      const renew = timer.arguments[0] as () => Promise<void>;
      await db.query(`UPDATE ${s}.pipeline_builds SET execution_lease_until=clock_timestamp()+interval '1 minute' WHERE id=$1`, [id]);
      const first = renew();
      assert.equal(renew(), first, 'overlapping timer callbacks must share one renewal');
      await first;
      const renewed = await read(id);
      assert.ok(renewed.execution_lease_until.getTime() > Date.now() + 3_500_000);
      await db.query(`UPDATE ${s}.pipeline_builds SET execution_lease_until=clock_timestamp()-interval '1 minute' WHERE id=$1`, [id]);
      const expired = await read(id);
      await renew();
      assert.deepEqual(await read(id), expired);
    } finally {
      transform = async () => {};
      resume();
      await assert.rejects(pending, /lease/i);
    }
    assert.equal(submit.mock.callCount(), 0);
    const timer = intervals.mock.calls.find(c => c.arguments[1] === 300_000)!;
    assert.ok(cleared.mock.calls.some(c => c.arguments[0] === timer.result));
    assert.deepEqual(await pipes.listRowOutcomes(access, model, id), []);
    assert.equal((await read(id)).state, 'running', 'the expired executor cannot finalize the row itself');
    await run();
    const failed = await read(id);
    assert.equal(failed.state, 'failed');
    await (timer.arguments[0] as () => Promise<void>)();
    assert.deepEqual(await read(id), failed);
  });

  await t.test('recovery is bounded and requires current write permission', async () => {
    const ids = await Promise.all(Array.from({ length: 33 }, () => abandon()));
    const remaining = async () => (await db.query(
      `SELECT id FROM ${s}.pipeline_builds WHERE id=ANY($1::uuid[]) AND state='running'`, [ids],
    )).rowCount;
    await setGrants(db, 'alice', businessGrants(model));
    try {
      await assert.rejects(run, PermissionDenied);
      assert.equal(await remaining(), 33);
    } finally {
      await setGrants(db, 'alice', grants);
      await access.refresh();
    }
    await run();
    assert.equal(await remaining(), 1);
    await run();
    assert.equal(await remaining(), 0);
  });

  await t.test('recovery scans replacement transactions and quarantine once per batch, never for empty batches', async t => {
    type Plan = { 'Relation Name'?: string; 'Index Name'?: string; 'Actual Loops': number; Plans?: Plan[] };
    const scans = (plan: Plan, table: string): number =>
      (plan['Relation Name'] === table || plan['Index Name'] === table ? plan['Actual Loops'] : 0)
      + (plan.Plans ?? []).reduce((n, child) => n + scans(child, table), 0);
    // Most of the same scope's history has no replacement. Let the planner choose the access path.
    await db.query(`INSERT INTO ${s}.index_transactions
      (id,owner,ontology,release,source,stream,offset_value,mode,digest,input,scopes,state)
      SELECT gen_random_uuid(),'alice',$1,$2,'PublicOrders','history',n,'batch','test',
             jsonb_build_object('rows',jsonb_build_array(n)),'[]','applied' FROM generate_series(1,2048) n`,
      [model.document.id, model.release]);
    await db.query(`ANALYZE ${s}.index_transactions`);
    const observed: number[][] = [];
    const query = db.query.bind(db);
    t.mock.method(db, 'query', async (sql: string, values?: unknown[], client?: Parameters<typeof query>[2]) => {
      if (!sql.includes('SKIP LOCKED') || !sql.includes('.pipeline_builds') || !sql.includes('.index_transactions'))
        return query(sql, values, client);
      // ANALYZE executes the real recovery UPDATE once inside the original transaction.
      const result = await query(`EXPLAIN (ANALYZE, FORMAT JSON) ${sql}`, values, client);
      const plan: Plan = result.rows[0]!['QUERY PLAN'][0].Plan;
      observed.push(['index_transactions', 'quarantined_rows', 'index_transactions_replacement_scope'].map(table => scans(plan, table)));
      return result;
    });
    await run();
    const protectedId = await abandon();
    await db.query(`INSERT INTO ${s}.index_transactions
      (id,owner,ontology,release,source,stream,offset_value,mode,digest,input,scopes,state)
      VALUES (gen_random_uuid(),'alice',$1,$2,'PublicOrders','history',2049,'batch','test',$3,'[]','applied')`,
      [model.document.id, model.release, JSON.stringify({ replacement: { buildId: protectedId } })]);
    const eligible = await Promise.all(Array.from({ length: 32 }, () => abandon()));
    await run();
    assert.deepEqual(observed, [[0, 0, 0], [1, 1, 1]]);
    assert.equal((await read(protectedId)).state, 'running');
    assert.equal((await db.query(`SELECT 1 FROM ${s}.pipeline_builds WHERE id=ANY($1::uuid[]) AND state='failed'`,
      [eligible])).rowCount, 32);
  });

  await t.test('protected rows cannot starve later expired builds and historical markings still apply', async () => {
    const blocked = await Promise.all(Array.from({ length: 32 }, () => abandon()));
    await db.query(`INSERT INTO ${s}.quarantined_rows(id,build_id,owner,ontology,datasource,input_snapshot_id,row_locator,raw_row,reason_code,reason_detail,classification)
      SELECT gen_random_uuid(),id,'alice',$2,'PublicOrders',$3,'1','{}','bad','bad','{}' FROM unnest($1::uuid[]) AS id`,
      [blocked, model.document.id, snapshot.id]);
    const restricted = await abandon();
    await db.query(`UPDATE ${s}.pipeline_builds SET output_classification=$2 WHERE id=$1`,
      [restricted, JSON.stringify({ sensitivity: 'RESTRICTED', compartments: ['PII'] })]);
    const eligible = await abandon();
    await run();
    assert.equal((await read(eligible)).state, 'failed');
    assert.equal((await read(restricted)).state, 'running');
    assert.ok((await Promise.all(blocked.map(read))).every(row => row.state === 'running'));
  });

  await t.test('scoped recovery skips locks, historical NULL leases, active builds and any output evidence', async () => {
    transform = async () => {};
    const abandoned = await abandon();
    const locked = await abandon();
    const protectedIds = [await abandon(other.id)];
    for (const assignment of [
      "owner='bob'", "ontology='Other'", "execution_lease_until=NULL",
      "execution_lease_until=clock_timestamp()+interval '1 hour'", "finished_at=now()", "state='succeeded'",
      "input_rows=1", "emitted_rows=1", "merged_rows=1", "quarantined_rows=1", "dropped_rows=1",
      "index_tx_ids=ARRAY[gen_random_uuid()]",
    ]) {
      const id = await abandon();
      protectedIds.push(id);
      await db.query(`UPDATE ${s}.pipeline_builds SET ${assignment} WHERE id=$1`, [id]);
    }
    const outcome = await abandon(), quarantine = await abandon(), lineage = await abandon();
    protectedIds.push(outcome, quarantine, lineage);
    await db.query(`INSERT INTO ${s}.pipeline_row_outcomes(id,build_id,owner,ontology,input_snapshot_id,row_locator,outcome)
      VALUES (gen_random_uuid(),$1,'alice',$2,$3,'1','dropped')`, [outcome, model.document.id, snapshot.id]);
    await db.query(`INSERT INTO ${s}.quarantined_rows(id,build_id,owner,ontology,datasource,input_snapshot_id,row_locator,raw_row,reason_code,reason_detail,classification)
      VALUES (gen_random_uuid(),$1,'alice',$2,'PublicOrders',$3,'1','{}','bad','bad','{}')`, [quarantine, model.document.id, snapshot.id]);
    await db.query(`INSERT INTO ${s}.lineage_edges(id,build_id,owner,ontology,source_kind,source_ref,target_kind,target_ref,transform_version)
      VALUES (gen_random_uuid(),$1,'alice',$2,'input_field','id','pipeline_step','transform','1')`, [lineage, model.document.id]);
    const replacement = await abandon();
    protectedIds.push(replacement);
    await db.query(`INSERT INTO ${s}.index_transactions(id,owner,ontology,release,source,stream,offset_value,mode,digest,input,scopes)
      VALUES (gen_random_uuid(),'alice',$1,$2,'PublicOrders','replacement',1,'batch','test',$3,'[]')`,
      [model.document.id, model.release, JSON.stringify({ replacement: { buildId: replacement } })]);
    const before = await Promise.all(protectedIds.map(read));
    await db.transaction(async client => {
      await db.query(`SELECT id FROM ${s}.pipeline_builds WHERE id=$1 FOR UPDATE`, [locked], client);
      await run();
      assert.equal((await read(locked)).state, 'running');
    });
    assert.equal((await read(abandoned)).state, 'failed');
    assert.ok((await read(abandoned)).finished_at);
    await run();
    assert.equal((await read(locked)).state, 'failed');
    assert.deepEqual(await Promise.all(protectedIds.map(read)), before);
  });

  await t.test('an unchanged tick fenced while waiting cannot move checkpoints or recover builds', async t => {
    const scheduler = new PipelineSyncScheduler(db, opts);
    const fencedPipe = await register('lease-fenced');
    const schedule = await scheduler.configure(access, model, {
      pipelineId: fencedPipe.id, intervalSeconds: 60, mode: 'full', startImmediately: true, skipUnchanged: true,
    });
    t.after(async () => { await scheduler.setEnabled(access, model, { pipelineId: fencedPipe.id, enabled: false }); });
    const now = Date.now() + 5_000;
    const first = await scheduler.tickOne(lab.metadata, new Date(now));
    assert.ok(first?.build);
    const abandoned = await abandon(fencedPipe.id);
    const checkpoint = async () => (await db.query(
      `SELECT last_build_id,last_run_at,next_run_at,checkpoints FROM ${s}.pipeline_sync_schedules WHERE id=$1`, [schedule.id],
    )).rows[0];
    const before = await checkpoint();
    let started!: () => void, resume!: () => void;
    const paused = new Promise<void>(resolve => { started = resolve; });
    const gate = new Promise<void>(resolve => { resume = resolve; });
    const query = db.query.bind(db);
    t.mock.method(db, 'query', async (sql: string, values?: unknown[], client?: Parameters<typeof query>[2]) => {
      const result = await query(sql, values, client);
      if (sql.includes('WITH previous_build AS') && result.rows[0]?.unchanged) {
        started();
        await gate;
      }
      return result;
    });
    const pending = scheduler.tickOne(lab.metadata, new Date(now + 120_000));
    await Promise.race([paused, pending]);
    try {
      await holdPastExpiry('pipeline_sync_schedules', schedule.id, resume);
    } finally {
      resume();
    }
    const tick = await pending;
    assert.ok(tick?.fenced && tick.skipped && !tick.ok);
    assert.deepEqual(await checkpoint(), before);
    assert.equal((await read(abandoned)).state, 'running');
  });

  await t.test('an unchanged scheduled tick closes expired builds without replaying inputs', async () => {
    const scheduler = new PipelineSyncScheduler(db, opts);
    await scheduler.configure(access, model, {
      pipelineId: pipe.id, intervalSeconds: 60, mode: 'full', startImmediately: true, skipUnchanged: true,
    });
    const now = Date.now() + 5_000;
    const first = await scheduler.tickOne(lab.metadata, new Date(now));
    assert.ok(first?.build);
    const abandoned = await abandon();
    const before = calls;
    const skipped = await scheduler.tickOne(lab.metadata, new Date(now + 120_000));
    assert.ok(skipped?.ok && skipped.skipped);
    assert.equal(calls, before);
    assert.equal((await read(abandoned)).state, 'failed');
    assert.equal((await read(first.build.id)).state, 'succeeded');
  });
});

test('Pipeline transform deadlines fail persisted builds without committing partial results', async t => {
  const doc = createHardeningOntology();
  doc.functionTypes.push({
    apiName: 'BatchTransform', version: '1.0.0', description: 'Synthetic batch transform',
    parameters: { type: 'object' }, returns: { type: 'object' },
    implementation: {
      kind: 'component', sha256: 'a'.repeat(64),
      limits: { fuel: 50_000_000, memoryMb: 32, deadlineMs: 5_000 },
    },
  });
  // Only the component host is simulated. Publish and resolve the real batch binding.
  t.mock.method(ComponentFunctions.prototype, 'check', async () => {});
  const waitForDeadline = async (signal: AbortSignal) => {
    if (!signal.aborted) {
      await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
    }
  };
  let expireOnCall: number | undefined;
  let injectBadRow = false;
  let calls = 0;
  const transform = async (input: Record<string, unknown>, context: unknown) => {
    calls++;
    const { signal } = context as { signal: AbortSignal };
    if (calls === expireOnCall) {
      await waitForDeadline(signal);
      signal.throwIfAborted();
    }
    if (injectBadRow && input.name === 'Row-2') throw new DOMException('Row-local timeout', 'TimeoutError');
    return input;
  };
  const lab = await setupLab(doc, new Map([['PureRowTransform', transform]]));
  t.after(lab.close);
  const { db, model } = lab;
  await setGrants(db, 'alice', [
    ...businessGrants(model),
    { resource: model.document.id, permission: 'edit_definition' },
    { resource: resource(model.document.id, 'datasource', 'PublicOrders'), permission: 'ingest_source' },
  ]);
  const access = await Access.load(db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
  const opts = { allowedInputRoots: [lab.inputDir], snapshotStorageRoot: lab.snapshotDir, functions: lab.capabilities.functions };
  const path = join(lab.inputDir, 'orders.csv');
  writeFileSync(path, ['id,name', ...Array.from({ length: 21 }, (_, i) => `O-${i},Row-${i}`)].join('\n') + '\n');
  await new DataConnections(db, opts).register(access, model, {
    name: 'orders-csv', kind: 'file_csv', datasource: 'PublicOrders', config: { path },
  });
  const snapshot = await new InputSnapshots(db, opts).capture(access, model, { connectionName: 'orders-csv' });
  const inputSnapshots = { raw: snapshot.id };
  const inputs = [{ alias: 'raw', connectionName: 'orders-csv' }];
  const step = { id: 'transform', kind: 'wasm_row_transform', functionName: 'PureRowTransform', inputFields: ['name'], outputFields: ['name'] };
  const pipes = new Pipelines(db, { ...opts, wasmRowTransformTimeoutMs: 120 });
  const linear = await pipes.register(access, model, {
    name: 'linear-deadline', version: '1.0.0', targetDatasource: 'PublicOrders',
    definition: { primaryInput: 'raw', inputs, steps: [step] },
  });
  const dag = await pipes.register(access, model, {
    name: 'dag-deadline', version: '1.0.0', targetDatasource: 'PublicOrders',
    definition: {
      inputs,
      dag: {
        nodes: [
          { id: 'src', kind: 'input', inputAlias: 'raw' },
          { ...step, functionName: 'BatchTransform' },
          { id: 'sink', kind: 'ontology_output', targetDatasource: 'PublicOrders' },
        ],
        edges: [{ from: 'src', to: 'transform' }, { from: 'transform', to: 'sink' }],
      },
    },
  });
  const indexCount = async () => (await db.query(`SELECT count(*) FROM ${db.schema}.index_transactions`)).rows[0]!.count;
  const assertFailed = async (pipelineId: string, run: () => Promise<unknown>, denied = false) => {
    const before = await indexCount();
    const previous = await pipes.listBuilds(access, model, { pipelineId });
    await assert.rejects(run, denied ? PermissionDenied : { name: 'TimeoutError' });
    const builds = await pipes.listBuilds(access, model, { pipelineId });
    assert.equal(builds.length, previous.length + 1);
    const failed = builds[0]!;
    assert.equal(failed.state, 'failed');
    assert.ok(failed.finishedAt);
    assert.equal(failed.inputRows, 0);
    assert.equal(failed.emittedRows, 0);
    assert.equal(failed.quarantinedRows, 0);
    assert.deepEqual(failed.indexTxIds, []);
    assert.deepEqual(await pipes.listRowOutcomes(access, model, failed.id), []);
    assert.deepEqual(await pipes.listQuarantined(access, model, failed.id), []);
    assert.equal(await indexCount(), before);
    return failed;
  };

  await t.test('all 21 rows are valid without a deadline overrun', async () => {
    const build = await new Pipelines(db, opts).run(access, model, { pipelineId: linear.id, inputSnapshots });
    assert.equal(build.state, 'succeeded');
    assert.equal(build.emittedRows, 21);
    assert.equal(build.quarantinedRows, 0);
  });

  await t.test('first row exhausts the shared deadline for 21 valid rows', async () => {
    calls = 0;
    expireOnCall = 1;
    await assertFailed(linear.id, () => pipes.run(access, model, { pipelineId: linear.id, inputSnapshots }));
    assert.equal(calls, 1);
  });

  await t.test('a mid-step deadline discards earlier successes and pending quarantines', async () => {
    calls = 0;
    injectBadRow = true;
    expireOnCall = 10;
    await assertFailed(linear.id, () => pipes.run(access, model, { pipelineId: linear.id, inputSnapshots }));
    assert.equal(calls, 10);
  });

  await t.test('a row-local timeout quarantines only that row and a timed-out replay leaves it open', async () => {
    injectBadRow = true;
    expireOnCall = undefined;
    const good = await new Pipelines(db, opts).run(access, model, { pipelineId: linear.id, inputSnapshots });
    assert.equal(good.state, 'succeeded');
    assert.equal(good.inputRows, 21);
    assert.equal(good.emittedRows, 20);
    assert.equal(good.quarantinedRows, 1);
    const [bad] = await pipes.listQuarantined(access, model, good.id, 'open');
    assert.equal(bad!.reasonDetail, 'Row-local timeout');
    calls = 0;
    expireOnCall = 1;
    const replay = await assertFailed(linear.id, () => pipes.replayQuarantined(access, model, { quarantinedRowIds: [bad!.id] }));
    assert.equal(replay.parentBuildId, good.id);
    assert.deepEqual(await pipes.listQuarantined(access, model, good.id, 'open'), [bad]);
  });

  await t.test('a timely DAG batch quarantines only the malformed row', async () => {
    const host = lab.capabilities.functions.componentHost!;
    host.invokeBatch = async (_name, _impl, rows) => rows.map<ComponentBatchOutcome>((value, i) => i === 1
      ? { ok: false, error: new Error('Malformed row'), fuelUsed: 0, ms: 0 }
      : { ok: true, value, fuelUsed: 0, ms: 0 });
    const build = await new Pipelines(db, opts).run(access, model, { pipelineId: dag.id, inputSnapshots });
    assert.equal(build.state, 'succeeded');
    assert.equal(build.emittedRows, 20);
    assert.equal(build.quarantinedRows, 1);
    const [bad] = await pipes.listQuarantined(access, model, build.id, 'open');
    assert.equal(bad!.reasonDetail, 'Malformed row');
  });

  for (const result of ['late success', 'host failure', 'permission denied']) {
    await t.test(`DAG batch after deadline: ${result}`, async () => {
      const host = lab.capabilities.functions.componentHost!;
      let batchCalls = 0;
      let sawDeadline = false;
      host.invokeBatch = async (_name, _impl, rows, signal) => {
        batchCalls++;
        await waitForDeadline(signal);
        sawDeadline = signal.aborted;
        if (result === 'host failure') throw new Error('Component host interrupted');
        return rows.map<ComponentBatchOutcome>((value, i) => result === 'permission denied' && i === 1
          ? { ok: false, error: new PermissionDenied('Batch permission revoked'), fuelUsed: 0, ms: 0 }
          : { ok: true, value, fuelUsed: 0, ms: 0 });
      };
      await assertFailed(dag.id, () => pipes.run(access, model, { pipelineId: dag.id, inputSnapshots }), result === 'permission denied');
      assert.equal(batchCalls, 1);
      assert.equal(sawDeadline, true);
    });
  }
});

test('5. pipelines & pipeline-sync & snapshot-retention P0/P1: ReDoS, running/failed states, aborted lineage, replay dropped/renamed-ambiguity/cross-ds, preview side-effect block, PermissionDenied not quarantined, schedule fencing & entity-binding invalidation', async t => {
  const pauseState: { release: (() => void) | null } = { release: null };
  const releasePause = () => {
    const fn = pauseState.release;
    pauseState.release = null;
    fn?.();
  };
  let onTransformStarted: (() => void) | null = null;
  let transformMode: 'normal' | 'pause' | 'deny' = 'normal';

  const lab = await setupLab(
    createHardeningOntology(),
    new Map([
      [
        'PureRowTransform',
        async (input: Record<string, unknown>) => {
          if (transformMode === 'deny') {
            throw new PermissionDenied('Transform lacks row permission');
          }
          if (transformMode === 'pause') {
            onTransformStarted?.();
            await new Promise<void>(resolve => {
              pauseState.release = resolve;
            });
          }
          return { name: `T:${String(input.name ?? '')}` };
        },
      ],
    ]),
  );
  t.after(lab.close);

  const owner = 'alice';
  await setGrants(lab.db, owner, [
    ...businessGrants(lab.model),
    { resource: lab.model.document.id, permission: 'edit_definition' },
    { resource: resource(lab.model.document.id, 'datasource', 'PublicOrders'), permission: 'ingest_source' },
    { resource: resource(lab.model.document.id, 'datasource', 'SecretRecords'), permission: 'ingest_source' },
  ]);
  await lab.db.query(`INSERT INTO ${lab.db.schema}.security_memberships(subject, kind, name) VALUES ($1, 'marking', 'PII') ON CONFLICT DO NOTHING`, [owner]);
  const access = await Access.load(lab.db, { owner, scopes: ['ontology:read', 'ontology:write'] });

  const connOpts = { allowedInputRoots: [lab.inputDir], snapshotStorageRoot: lab.snapshotDir };
  const conns = new DataConnections(lab.db, connOpts);
  const snaps = new InputSnapshots(lab.db, connOpts);
  const pipes = new Pipelines(lab.db, { ...connOpts, functions: lab.capabilities.functions });
  const lineage = new Lineage(lab.db);
  const health = new DataHealthEngine(lab.db);
  const retention = new SnapshotPayloadRetention(lab.db, lab.snapshotDir);
  const scheduler = new PipelineSyncScheduler(lab.db, { ...connOpts, functions: lab.capabilities.functions });
  const indexing = new Indexing(lab.db, lab.metadata);

  // 5a. ReDoS static validation
  assert.ok(validateSafeRegexPattern('^ORD-\\d{1,6}$').test('ORD-123'));
  for (const evil of ['(a+)+$', '(a|aa)+$', '([a-z]+)*', '.*.*=', '(\\w)\\1+', '(?=a+)a+', 'a{1,500}']) {
    assert.throws(() => validateSafeRegexPattern(evil), InvalidInput, `Expected ReDoS pattern to be rejected: ${evil}`);
  }
  await assert.rejects(
    () =>
      pipes.register(access, lab.model, {
        name: 'redos-pipe',
        version: '1.0.0',
        targetDatasource: 'PublicOrders',
        definition: {
          primaryInput: 'raw',
          inputs: [{ alias: 'raw', connectionName: 'orders-csv' }],
          steps: [],
          expectations: [{ name: 'bad-re', kind: 'regex', field: 'name', pattern: '(a+)+$' }],
        },
      }),
    InvalidInput,
  );

  const csvPath = join(lab.inputDir, 'orders.csv');
  writeFileSync(csvPath, 'id,name,status\nO-1,Alpha,active\nO-2,Beta,active\n');
  await conns.register(access, lab.model, {
    name: 'orders-csv',
    kind: 'file_csv',
    datasource: 'PublicOrders',
    config: { path: csvPath },
  });
  const snap = await snaps.capture(access, lab.model, { connectionName: 'orders-csv' });

  // 5b. preview() forbids side-effecting (edits), external-source (source), and model-backed (kind: 'model') transforms!
  for (const badFn of ['EditingRowTransform', 'SourceRowTransform', 'ModelRowTransform']) {
    await assert.rejects(
      () =>
        pipes.preview(access, lab.model, {
          targetDatasource: 'PublicOrders',
          inputSnapshots: { raw: snap.id },
          definition: {
            primaryInput: 'raw',
            inputs: [{ alias: 'raw', connectionName: 'orders-csv' }],
            steps: [{ id: 'bad-fn', kind: 'wasm_row_transform', functionName: badFn, inputFields: ['name'], outputFields: ['name'] }],
            expectations: [],
          },
        }),
      Conflict,
      `Expected preview to forbid ${badFn}`,
    );
  }

  // 5c. Real 'running' build state + STUCK_BUILD detection + SnapshotPayloadRetention protection + 'failed' state on PermissionDenied
  const txPipe = await pipes.register(access, lab.model, {
    name: 'tx-pipe',
    version: '1.0.0',
    targetDatasource: 'PublicOrders',
    definition: {
      primaryInput: 'raw',
      inputs: [{ alias: 'raw', connectionName: 'orders-csv' }],
      steps: [{ id: 't1', kind: 'wasm_row_transform', functionName: 'PureRowTransform', inputFields: ['name'], outputFields: ['name'] }],
      expectations: [],
    },
  });
  const freshCheck = await health.registerCheck(access, lab.model, {
    name: 'tx-pipe-fresh',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: txPipe.id },
    config: { maxStalenessSeconds: 300, stuckBuildTimeoutSeconds: 5, maxConsecutiveFailures: 1 },
  });

  // Pause inside wasm_row_transform so we can observe the live 'running' row!
  const startedPromise = new Promise<void>(resolve => {
    onTransformStarted = resolve;
  });
  transformMode = 'pause';
  const runningPromise = pipes.run(access, lab.model, { pipelineId: txPipe.id, inputSnapshots: { raw: snap.id } });
  let newerSnap: Awaited<ReturnType<typeof snaps.capture>>;
  let completed: Awaited<ReturnType<typeof pipes.run>>;
  try {
    await startedPromise;

    const runningRows = (
      await lab.db.query<{ id: string; state: string; finished_at: Date | null }>(
        `SELECT id, state, finished_at FROM ${lab.db.schema}.pipeline_builds WHERE pipeline_id=$1`,
        [txPipe.id],
      )
    ).rows;
    assert.equal(runningRows.length, 1);
    assert.equal(runningRows[0]!.state, 'running');
    assert.equal(runningRows[0]!.finished_at, null);

    // STUCK_BUILD triggers when evaluated past stuckBuildTimeoutSeconds
    const stuckEval = await health.evaluateCheck(
      access,
      lab.model,
      { checkId: freshCheck.id },
      { now: new Date(Date.now() + 30_000) },
    );
    assert.equal(stuckEval.status, 'critical');
    assert.equal(stuckEval.reasonCode, 'STUCK_BUILD');

    // SnapshotPayloadRetention protects the snapshot of an active 'running' build even if a newer snapshot exists!
    writeFileSync(csvPath, 'id,name,status\nO-1,Alpha2,active\n');
    newerSnap = await snaps.capture(access, lab.model, {
      connectionName: 'orders-csv',
      observedAt: new Date(Date.now() + 10_000).toISOString(),
    });
    const dryPruneWhileRunning = await retention.prune({
      days: 1,
      now: new Date(Date.now() + 10 * 86_400_000),
      owner,
      dryRun: true,
    });
    assert.equal(dryPruneWhileRunning.expired.snapshots, 0, 'Running build must protect its input snapshot from retention');
  } finally {
    transformMode = 'normal';
    releasePause();
  }
  completed = await runningPromise;
  assert.equal(completed.state, 'succeeded');
  assert.ok(completed.finishedAt);

  // PermissionDenied inside wasm_row_transform MUST NOT be quarantined and MUST mark build 'failed'!
  transformMode = 'deny';
  await assert.rejects(
    () => pipes.run(access, lab.model, { pipelineId: txPipe.id, inputSnapshots: { raw: newerSnap.id } }),
    PermissionDenied,
  );
  transformMode = 'normal';
  const failedRows = (
    await lab.db.query<{ state: string; finished_at: Date | null }>(
      `SELECT state, finished_at FROM ${lab.db.schema}.pipeline_builds WHERE pipeline_id=$1 ORDER BY started_at DESC LIMIT 1`,
      [txPipe.id],
    )
  ).rows;
  assert.equal(failedRows[0]!.state, 'failed');
  assert.ok(failedRows[0]!.finished_at);
  const failEval = await health.evaluateCheck(
    access,
    lab.model,
    { checkId: freshCheck.id },
    { now: new Date(Date.now() + 60_000) },
  );
  assert.equal(failEval.status, 'critical');
  assert.equal(failEval.reasonCode, 'LAST_BUILD_FAILED');

  // 5d. Aborted build with merged rows emits ZERO lineage_edges and ZERO object-linked outcomes
  const dupCsv = join(lab.inputDir, 'dups.csv');
  writeFileSync(dupCsv, 'id,name\nD-1,First\nD-1,Second\n');
  await conns.register(access, lab.model, { name: 'dups-csv', kind: 'file_csv', datasource: 'PublicOrders', config: { path: dupCsv } });
  const dupSnap = await snaps.capture(access, lab.model, { connectionName: 'dups-csv' });
  const abortPipe = await pipes.register(access, lab.model, {
    name: 'abort-merge-pipe',
    version: '1.0.0',
    targetDatasource: 'PublicOrders',
    definition: {
      primaryInput: 'raw',
      inputs: [{ alias: 'raw', connectionName: 'dups-csv' }],
      steps: [{ id: 'dedup', kind: 'deduplicate', keys: ['id'], onDuplicate: 'merge_into_winner', reason: 'dup' }],
      expectations: [{ name: 'min-100', kind: 'row_count_bounds', minRows: 100, onFailure: 'abort_build' }],
    },
  });
  const abortedBuild = await pipes.run(access, lab.model, { pipelineId: abortPipe.id, inputSnapshots: { raw: dupSnap.id } });
  assert.equal(abortedBuild.state, 'aborted');
  assert.equal(abortedBuild.emittedRows, 0);
  assert.equal(abortedBuild.mergedRows, 0);
  assert.equal(abortedBuild.droppedRows, 2);
  const abortedOutcomes = await pipes.listRowOutcomes(access, lab.model, abortedBuild.id);
  assert.ok(abortedOutcomes.every(o => o.outcome === 'dropped' && o.objectId === null && o.objectType === null));
  const abortedEdges = (
    await lab.db.query(`SELECT count(*)::int AS cnt FROM ${lab.db.schema}.lineage_edges WHERE build_id=$1`, [abortedBuild.id])
  ).rows[0]!.cnt;
  assert.equal(abortedEdges, 0);
  assert.deepEqual((await lineage.traceObject(access, lab.model, { type: 'OrderRecord', id: 'D-1' })).records, []);

  // 5e. Replayed dropped row resolution + cross-datasource pipelineId override rejection + renamed-field ambiguity check
  const ambCsv = join(lab.inputDir, 'amb.csv');
  writeFileSync(ambCsv, 'ext_id,raw_name,raw_email,flag\nE-1,Alice,dup@example.com,keep\nE-2,Alice2,dup@example.com,keep\nE-3,,ok@example.com,keep\n');
  await conns.register(access, lab.model, { name: 'amb-csv', kind: 'file_csv', datasource: 'PublicOrders', config: { path: ambCsv } });
  const ambSnap = await snaps.capture(access, lab.model, { connectionName: 'amb-csv' });
  const ambPipe = await pipes.register(access, lab.model, {
    name: 'amb-renamed-pipe',
    version: '1.0.0',
    targetDatasource: 'PublicOrders',
    definition: {
      primaryInput: 'raw',
      inputs: [{ alias: 'raw', connectionName: 'amb-csv' }],
      steps: [
        { id: 'only-keep', kind: 'filter', predicate: { op: 'eq', field: 'flag', value: 'keep' }, dropReason: 'filtered_out' },
        {
          id: 'rename',
          kind: 'map_fields',
          mappings: [
            { sourceField: 'ext_id', targetField: 'id' },
            { sourceField: 'raw_name', targetField: 'name' },
            { sourceField: 'raw_email', targetField: 'email' },
          ],
          dropUnmapped: false,
        },
      ],
      entityResolution: {
        externalIdField: 'id',
        primaryKeyField: 'id',
        quarantineAmbiguousOnField: 'email',
      },
      expectations: [{ name: 'req-name', kind: 'not_null', field: 'name' }],
    },
  });
  const otherDsPipe = await pipes.register(access, lab.model, {
    name: 'secret-ds-pipe',
    version: '1.0.0',
    targetDatasource: 'SecretRecords',
    definition: { primaryInput: 'raw', inputs: [{ alias: 'raw', connectionName: 'amb-csv' }], steps: [], expectations: [] },
  });

  const ambBuild = await pipes.run(access, lab.model, { pipelineId: ambPipe.id, inputSnapshots: { raw: ambSnap.id } });
  assert.equal(ambBuild.quarantinedRows, 3);
  const qRows = await pipes.listQuarantined(access, lab.model, ambBuild.id, 'open');
  const qE1 = qRows.find(r => r.rawRow.ext_id === 'E-1')!;
  const qE3 = qRows.find(r => r.rawRow.ext_id === 'E-3')!;
  assert.equal(qE1.reasonCode, 'ambiguous_entity_identity');

  // Cross-datasource pipelineId override MUST be rejected with InvalidInput
  await assert.rejects(
    () => pipes.replayQuarantined(access, lab.model, { quarantinedRowIds: [qE1.id], pipelineId: otherDsPipe.id }),
    InvalidInput,
  );

  // Partial replay of E-1 WITHOUT binding must STILL catch renamed-field ambiguity (`raw_email` -> `email`)!
  const ambReplay = await pipes.replayQuarantined(access, lab.model, { quarantinedRowIds: [qE1.id] });
  assert.equal(ambReplay.emittedRows, 0);
  assert.equal(ambReplay.quarantinedRows, 1);
  const newAmbQ = await pipes.listQuarantined(access, lab.model, ambReplay.id, 'open');
  assert.equal(newAmbQ[0]!.reasonCode, 'ambiguous_entity_identity');

  // Replay E-3 with patch flag='drop' so filter drops it -> source quarantined row MUST transition to 'dismissed'!
  const dropReplay = await pipes.replayQuarantined(access, lab.model, {
    quarantinedRowIds: [qE3.id],
    patches: { [qE3.id]: { flag: 'drop' } },
    resolutionNote: 'obsolete record',
  });
  assert.equal(dropReplay.droppedRows, 1);
  const qE3After = (
    await lab.db.query<{ state: string; replayed_build_id: string | null; resolution_note: string | null }>(
      `SELECT state, replayed_build_id, resolution_note FROM ${lab.db.schema}.quarantined_rows WHERE id=$1`,
      [qE3.id],
    )
  ).rows[0]!;
  assert.equal(qE3After.state, 'dismissed');
  assert.equal(qE3After.replayed_build_id, dropReplay.id);
  assert.ok(qE3After.resolution_note?.includes('obsolete record'));

  // 5f. pipeline-sync: list() ACL filtering, setEnabled(false) fencing in-flight tickOne, inputsUnchanged invalidation on EntityResolution.bind
  const erCsv = join(lab.inputDir, 'er_sync.csv');
  writeFileSync(erCsv, 'ext_id,name\nX-1,Order One\n');
  await conns.register(access, lab.model, { name: 'er-csv', kind: 'file_csv', datasource: 'PublicOrders', config: { path: erCsv } });
  const erPipe = await pipes.register(access, lab.model, {
    name: 'er-sync-pipe',
    version: '1.0.0',
    targetDatasource: 'PublicOrders',
    definition: {
      primaryInput: 'raw',
      inputs: [{ alias: 'raw', connectionName: 'er-csv' }],
      steps: [
        {
          id: 'm1',
          kind: 'map_fields',
          mappings: [
            { sourceField: 'ext_id', targetField: 'id' },
            { sourceField: 'name', targetField: 'name' },
          ],
          dropUnmapped: false,
        },
      ],
      entityResolution: { externalIdField: 'id', primaryKeyField: 'id' },
      expectations: [],
    },
  });
  await scheduler.configure(access, lab.model, {
    pipelineId: erPipe.id,
    intervalSeconds: 60,
    mode: 'full',
    startImmediately: true,
    skipUnchanged: true,
  });
  await scheduler.configure(access, lab.model, {
    pipelineId: otherDsPipe.id,
    intervalSeconds: 60,
    mode: 'full',
    enabled: false,
  });

  // list() omits schedules targeting datasources the caller lacks permission to view
  const orgs2 = new Organizations(lab.db);
  await setGrants(lab.db, 'restricted-reader', [
    { resource: lab.model.document.id, permission: 'view_definition' },
    { resource: resource(lab.model.document.id, 'datasource', 'PublicOrders'), permission: 'view_definition' },
    { resource: resource(lab.model.document.id, 'source', 'PublicOrderSource'), permission: 'read_source' },
  ]);
  // Verify list() for owner with revoked SecretRecords read_source omits otherDsPipe schedule!
  await setGrants(lab.db, owner, [
    { resource: lab.model.document.id, permission: 'view_definition' },
    { resource: resource(lab.model.document.id, 'datasource', 'PublicOrders'), permission: 'view_definition' },
    { resource: resource(lab.model.document.id, 'source', 'PublicOrderSource'), permission: 'read_source' },
  ]);
  const limitedAccess = await Access.load(lab.db, { owner, scopes: ['ontology:read'] });
  const listedLimited = await scheduler.list(limitedAccess, lab.model);
  assert.ok(listedLimited.some(s => s.pipelineId === erPipe.id));
  assert.ok(!listedLimited.some(s => s.pipelineId === otherDsPipe.id));
  await setGrants(lab.db, owner, [
    ...businessGrants(lab.model),
    { resource: lab.model.document.id, permission: 'edit_definition' },
    { resource: resource(lab.model.document.id, 'datasource', 'PublicOrders'), permission: 'ingest_source' },
    { resource: resource(lab.model.document.id, 'datasource', 'SecretRecords'), permission: 'ingest_source' },
  ]);
  await access.refresh();
  void orgs2;

  // EntityResolution.bind invalidates inputsUnchanged so the next tick rebuilds with the new canonical ID!
  const tSync1 = new Date(Date.now() + 5_000);
  const erTick1 = await scheduler.tickOne(lab.metadata, tSync1);
  assert.equal(erTick1?.ok, true);
  assert.equal(erTick1?.skipped, undefined);
  while (await indexing.runOne()) { /* drain */ }

  // Without binding change, second tick skips unchanged!
  const tSync2 = new Date(tSync1.getTime() + 120_000);
  const erTick2 = await scheduler.tickOne(lab.metadata, tSync2);
  assert.equal(erTick2?.ok, true);
  assert.equal(erTick2?.skipped, true);

  // Create target object CANON-1 and bind X-1 -> CANON-1 via EntityResolution
  await lab.capabilities.actions.apply(access, lab.model, 'UpsertOrder', { id: 'CANON-1', name: 'Canonical' }, 'req-canon');
  await new EntityResolution(lab.db).bind(access, lab.model, {
    source: 'PublicOrders',
    externalId: 'X-1',
    target: { type: 'OrderRecord', id: 'CANON-1' },
    expectedRevision: 0,
    reason: 'resolve duplicate',
  });
  const tSync3 = new Date(tSync2.getTime() + 120_000);
  const erTick3 = await scheduler.tickOne(lab.metadata, tSync3);
  assert.equal(erTick3?.ok, true);
  assert.equal(erTick3?.skipped, undefined, 'Entity binding update must invalidate inputsUnchanged');
  assert.ok(erTick3?.build);

  // setEnabled(false) fences an in-flight tickOne() so it cannot commit its build!
  await scheduler.setEnabled(access, lab.model, { pipelineId: erPipe.id, enabled: false });
  await scheduler.configure(access, lab.model, {
    pipelineId: txPipe.id,
    intervalSeconds: 60,
    mode: 'full',
    startImmediately: true,
    enabled: true,
  });
  const beforeFenceBuilds = Number(
    (await lab.db.query(`SELECT count(*)::int AS cnt FROM ${lab.db.schema}.pipeline_builds WHERE pipeline_id=$1`, [txPipe.id])).rows[0]!.cnt,
  );
  const tickStarted = new Promise<void>(resolve => {
    onTransformStarted = resolve;
  });
  transformMode = 'pause';
  const fencedTickPromise = scheduler.tickOne(lab.metadata, new Date(tSync3.getTime() + 120_000));
  try {
    await tickStarted;

    // Disable schedule while tickOne is mid-build -> clears claim_token/lease_until & enabled=false
    await scheduler.setEnabled(access, lab.model, { pipelineId: txPipe.id, enabled: false });
  } finally {
    transformMode = 'normal';
    releasePause();
  }

  const fencedTick = await fencedTickPromise;
  assert.equal(fencedTick?.ok, false);
  assert.equal(fencedTick?.fenced, true);
  const afterFenceBuilds = Number(
    (await lab.db.query(`SELECT count(*)::int AS cnt FROM ${lab.db.schema}.pipeline_builds WHERE pipeline_id=$1`, [txPipe.id])).rows[0]!.cnt,
  );
  assert.equal(afterFenceBuilds, beforeFenceBuilds, 'Fenced scheduled build must roll back / clean up its running build row');
  void Objects;
  void fixture;
});
