import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { MCP_AGENT_CORE_TOOLS, MCP_INGEST_TOOLS } from '../apps/gateway/mcp-profiles.js';
import { jcsDigest } from '../packages/core/canonical-json.js';
import { Conflict, InvalidInput, NotFound, PermissionDenied, type Principal } from '../packages/core/identity.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation } from '../packages/runtime/automation.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { DataHealthEngine } from '../packages/runtime/data-health.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { EditHistory } from '../packages/runtime/edit-history.js';
import { Indexing, computeIndexPartition, computePartitionHash } from '../packages/runtime/indexing.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { ModelEgress } from '../packages/runtime/model-egress.js';
import { Objects } from '../packages/runtime/objects.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { MAX_QUARANTINE_PAYLOAD_BYTES, QuarantineService, sanitizeQuarantinePayload } from '../packages/runtime/quarantine.js';
import { ontologyServices } from '../packages/runtime/services.js';
import type { SourceProjection } from '../packages/runtime/sources.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';

const testOntology: OntologyDocument = {
  id: 'Wave2F4Ontology',
  version: '1',
  objectTypes: [
    {
      apiName: 'Customer',
      displayName: 'Customer',
      description: 'Customer entity with single and composite natural uniqueKeys',
      primaryKey: 'id',
      titleProperty: 'name',
      uniqueKeys: [
        { name: 'byEmail', fields: ['email'] },
        { name: 'byOrgExternal', fields: ['orgCode', 'externalId'] },
      ],
      properties: {
        id: { description: 'Primary key', schema: { type: 'string' }, required: true },
        name: { description: 'Customer name', schema: { type: 'string', minLength: 1 }, required: true },
        email: { description: 'Unique email', schema: { type: 'string', minLength: 3 }, required: true },
        orgCode: { description: 'External org code', schema: { type: 'string', minLength: 1 }, required: false },
        externalId: { description: 'External record id', schema: { type: 'string', minLength: 1 }, required: false },
        tier: { description: 'Account tier', schema: { type: 'string', enum: ['free', 'pro', 'enterprise'] }, required: false },
        seq: { description: 'Monotonic update counter', schema: { type: 'integer' }, required: false },
      },
      interfaces: {},
    },
    {
      apiName: 'Product',
      displayName: 'Product',
      description: 'Product entity using shorthand uniqueKeys array',
      primaryKey: 'id',
      titleProperty: 'title',
      uniqueKeys: [['sku']],
      properties: {
        id: { description: 'Primary key', schema: { type: 'string' }, required: true },
        title: { description: 'Title', schema: { type: 'string' }, required: true },
        sku: { description: 'Stock keeping unit', schema: { type: 'string' }, required: true },
      },
      interfaces: {},
    },
  ],
  interfaceTypes: [],
  linkTypes: [],
  actionTypes: [
    {
      apiName: 'MarkTierEnterprise',
      description: 'Upgrade customer tier',
      objectParameters: { customer: 'Customer' },
      submissionCriteria: [],
      parameters: {
        type: 'object',
        properties: {
          customer: { type: 'object' },
          expectedRevision: { type: 'integer' },
        },
        required: ['customer', 'expectedRevision'],
        additionalProperties: false,
      },
      rules: [
        {
          op: 'editObject',
          object: { parameter: 'customer' },
          expectedRevision: { parameter: 'expectedRevision' },
          properties: { tier: { literal: 'enterprise' } },
        },
      ],
      result: { type: 'Customer', id: { parameter: 'customer', path: ['id'] } },
    },
    {
      apiName: 'ChangeCustomerEmail',
      description: 'Update a customer email via single-object editObject Action',
      objectParameters: { customer: 'Customer' },
      submissionCriteria: [],
      parameters: {
        type: 'object',
        properties: {
          customer: { type: 'object' },
          expectedRevision: { type: 'integer' },
          newEmail: { type: 'string', minLength: 3 },
        },
        required: ['customer', 'expectedRevision', 'newEmail'],
        additionalProperties: false,
      },
      rules: [
        {
          op: 'editObject',
          object: { parameter: 'customer' },
          expectedRevision: { parameter: 'expectedRevision' },
          properties: { email: { parameter: 'newEmail' } },
        },
      ],
      result: { type: 'Customer', id: { parameter: 'customer', path: ['id'] } },
    },
  ],
  functionTypes: [
    {
      apiName: 'CustomerSourceFn',
      description: 'Customer datasource projection function',
      parameters: { type: 'object', properties: {}, additionalProperties: true },
      returns: { type: 'object', properties: {}, additionalProperties: true },
    },
  ],
  dataSources: [
    {
      apiName: 'CustomerFeed',
      objectType: 'Customer',
      function: 'CustomerSourceFn',
      properties: {
        id: 'id',
        name: 'name',
        email: 'email',
        orgCode: 'orgCode',
        externalId: 'externalId',
        tier: 'tier',
        seq: 'seq',
      },
    },
  ],
};

const ownerA: Principal = {
  owner: 'f4-owner-alpha',
  scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
};

const ownerB: Principal = {
  owner: 'f4-owner-beta',
  scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
};

function spyModelEgressDecide() {
  let calls = 0;
  const original = ModelEgress.prototype.decide;
  ModelEgress.prototype.decide = async function (..._args: Parameters<typeof original>) {
    calls++;
    throw new Error('ZERO-LLM VIOLATION: ModelEgress.decide() must never be called by Data Health quarantine spike');
  };
  return {
    get calls() {
      return calls;
    },
    restore() {
      ModelEgress.prototype.decide = original;
    },
  };
}

async function createRlsFixture(doc: OntologyDocument = testOntology) {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.ok(url, 'EIGOS_TEST_DATABASE_URL must be set');
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');

  const schema = 'eigos_f4_' + randomUUID().replaceAll('-', '').slice(0, 20);
  const roleName = 'f4_rls_' + randomUUID().replaceAll('-', '').slice(0, 12);
  const adminDb = new Database(url, schema);
  let rlsDb: Database | undefined;

  const close = async () => {
    try {
      await rlsDb?.close();
    } finally {
      try {
        await adminDb.query(`REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} FROM "${roleName}"`).catch(() => {});
        await adminDb.query(`REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA ${adminDb.schema} FROM "${roleName}"`).catch(() => {});
        await adminDb.query(`REVOKE USAGE ON SCHEMA ${adminDb.schema} FROM "${roleName}"`).catch(() => {});
        await adminDb.query(`DROP SCHEMA IF EXISTS ${adminDb.schema} CASCADE`).catch(() => {});
        await adminDb.query(`DROP ROLE IF EXISTS "${roleName}"`).catch(() => {});
      } finally {
        await adminDb.close();
      }
    }
  };

  try {
    await initializeDatabase(adminDb);
    const { tables } = await installOwnerIsolation(adminDb);
    for (const table of tables) {
      await adminDb.query(`ALTER TABLE ${adminDb.schema}.${table} FORCE ROW LEVEL SECURITY`);
    }
    await adminDb.query(`CREATE ROLE "${roleName}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS`);
    await adminDb.query(`GRANT USAGE ON SCHEMA ${adminDb.schema} TO "${roleName}"`);
    await adminDb.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${adminDb.schema} TO "${roleName}"`);
    await adminDb.query(`GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} TO "${roleName}"`);

    const roleUrl = new URL(url);
    roleUrl.username = roleName;
    roleUrl.password = 'synthetic-only';
    const roleConnectionString = roleUrl.toString();

    rlsDb = new Database(roleConnectionString, schema, undefined, undefined, true);
    await assertOwnerIsolation(rlsDb);

    const adminMetadata = new Metadata(adminDb, doc.id);
    const fnHandlers = new Map([['CustomerSourceFn', async () => ({})]]);
    const dummyProjection: SourceProjection = {
      async assertCurrent() {},
      async apply() {
        return { receipt: { type: 'Customer', id: '0' }, objects: [] };
      },
    };
    const sourceProjections = new Map<string, SourceProjection>(
      doc.dataSources.map(ds => [ds.apiName, dummyProjection]),
    );
    const adminRuntime = assembleRuntime(adminDb, doc.functionTypes, fnHandlers, sourceProjections);
    const publisherPrincipal: Principal = { owner: 'f4-publisher', scopes: ['ontology:read', 'ontology:write'] };
    await setGrants(adminDb, publisherPrincipal.owner, [
      { resource: doc.id, permission: 'view_definition' },
      { resource: doc.id, permission: 'manage_definition' },
    ]);
    const publisherAccess = await Access.load(adminDb, publisherPrincipal);
    const model = await adminMetadata.publish(doc, adminRuntime, publisherAccess);

    const extraGrants = [
      ...doc.dataSources.flatMap(ds => [
        { resource: resource(doc.id, 'datasource', ds.apiName), permission: 'view_definition' as const },
        { resource: resource(doc.id, 'datasource', ds.apiName), permission: 'ingest_source' as const },
      ]),
      { resource: doc.id, permission: 'manage_definition' as const },
    ];
    await setGrants(adminDb, ownerA.owner, [...businessGrants(model), ...extraGrants]);
    await setGrants(adminDb, ownerB.owner, [...businessGrants(model), ...extraGrants]);

    const metadata = new Metadata(rlsDb, doc.id);
    const runtime = assembleRuntime(rlsDb, doc.functionTypes, fnHandlers, sourceProjections);
    const accessA = await Access.load(rlsDb, ownerA);
    const accessB = await Access.load(rlsDb, ownerB);

    const openFreshRlsDb = () => new Database(roleConnectionString, schema, undefined, undefined, true);

    return {
      schema,
      roleName,
      roleConnectionString,
      adminDb,
      rlsDb,
      metadata,
      model,
      runtime,
      accessA,
      accessB,
      openFreshRlsDb,
      close,
    };
  } catch (err) {
    await close();
    throw err;
  }
}

test('1. Compiled dist/engine parity, uniqueKeys schema validation, and MCP agent-core tool budget', async () => {
  const distUniqueKeysPath = resolve('dist/engine/packages/runtime/unique-keys.js');
  const distQuarantinePath = resolve('dist/engine/packages/runtime/quarantine.js');
  const distIndexingPath = resolve('dist/engine/packages/runtime/indexing.js');
  const distObjectsPath = resolve('dist/engine/packages/runtime/objects.js');
  assert.equal(existsSync(distUniqueKeysPath), true, 'dist/engine unique-keys.js must exist');
  assert.equal(existsSync(distQuarantinePath), true, 'dist/engine quarantine.js must exist');
  assert.equal(existsSync(distIndexingPath), true, 'dist/engine indexing.js must exist');
  assert.equal(existsSync(distObjectsPath), true, 'dist/engine objects.js must exist');

  const distUniqueKeys = await import(pathToFileURL(distUniqueKeysPath).href);
  const distQuarantine = await import(pathToFileURL(distQuarantinePath).href);
  const distIndexing = await import(pathToFileURL(distIndexingPath).href);
  assert.equal(typeof distUniqueKeys.syncObjectUniqueKeys, 'function');
  assert.equal(typeof distQuarantine.QuarantineService, 'function');
  assert.equal(typeof distIndexing.computeIndexPartition, 'function');

  // 17 base tools, 4 OSv2 tools, a scoped Function read and the model clearance check.
  assert.equal(MCP_AGENT_CORE_TOOLS.size, 23);
  assert.ok(MCP_AGENT_CORE_TOOLS.has('evaluate_ontology'));
  assert.equal(MCP_AGENT_CORE_TOOLS.has('ontology_upsert_object'), false);
  assert.equal(MCP_AGENT_CORE_TOOLS.has('ontology_upsert_objects'), false);
  assert.equal(MCP_AGENT_CORE_TOOLS.has('ontology_get_quarantined_row'), false);
  assert.equal(MCP_AGENT_CORE_TOOLS.has('ontology_replay_quarantined_row'), false);
  assert.equal(MCP_AGENT_CORE_TOOLS.has('ontology_dismiss_quarantined_row'), false);
  assert.equal(MCP_INGEST_TOOLS.has('ontology_upsert_object'), true);
  assert.equal(MCP_INGEST_TOOLS.has('ontology_upsert_objects'), true);
  assert.equal(MCP_INGEST_TOOLS.has('ontology_list_quarantined_rows'), true);
  assert.equal(MCP_INGEST_TOOLS.has('ontology_get_quarantined_row'), true);
  assert.equal(MCP_INGEST_TOOLS.has('ontology_replay_quarantined_row'), true);
  assert.equal(MCP_INGEST_TOOLS.has('ontology_dismiss_quarantined_row'), true);

  // Ontology uniqueKeys normalization (named + shorthand) and validation
  const compiled = new Ontology(testOntology);
  assert.deepEqual(compiled.objectUniqueKeys('Customer'), [
    { name: 'byEmail', fields: ['email'] },
    { name: 'byOrgExternal', fields: ['orgCode', 'externalId'] },
  ]);
  assert.deepEqual(compiled.objectUniqueKeys('Product'), [{ name: 'sku', fields: ['sku'] }]);

  // Unknown property in uniqueKeys -> rejected
  assert.throws(
    () =>
      new Ontology({
        ...testOntology,
        objectTypes: [
          {
            ...testOntology.objectTypes[1]!,
            uniqueKeys: [{ name: 'badKey', fields: ['nonExistent'] }],
          },
        ],
        actionTypes: [],
        dataSources: [],
      }),
    /unknown property/i,
  );

  // Duplicate field set in uniqueKeys -> rejected
  assert.throws(
    () =>
      new Ontology({
        ...testOntology,
        objectTypes: [
          {
            ...testOntology.objectTypes[1]!,
            uniqueKeys: [
              { name: 'k1', fields: ['sku'] },
              { name: 'k2', fields: ['sku'] },
            ],
          },
        ],
        actionTypes: [],
        dataSources: [],
      }),
    /duplicate unique key field set/i,
  );
});

test('2. Single & composite uniqueKeys, upsertObject onUnchanged noop (zero version/history/commit/Automate), 409 conflict & tenant RLS isolation', async () => {
  const f = await createRlsFixture();
  try {
    const automation = new Automation(f.rlsDb, f.metadata, f.runtime.actions);
    const history = new EditHistory(f.rlsDb);

    // Register an Automate rule on Customer to prove noop triggers ZERO spurious Automate runs
    await f.rlsDb.withOwner(ownerA.owner, async () => {
      const wf = await automation.workflow(f.accessA, f.model, {
        name: 'CustomerUpgradeWorkflow',
        steps: [
          {
            name: 'MarkEnterprise',
            action: 'MarkTierEnterprise',
            input: { customer: { object: true }, expectedRevision: { property: '$revision' } },
          },
        ],
      });
      await automation.rule(f.accessA, f.model, {
        name: 'CustomerChangeRule',
        workflow: wf.id,
        query: { type: 'Customer' },
        enabled: true,
        cooldownSeconds: 0,
      });
    });

    const countHistoryAndCommits = async (objectId: string) =>
      f.rlsDb.withOwner(ownerA.owner, async () => {
        const hist = await f.rlsDb.query<{ cnt: string }>(
          `SELECT count(*)::text AS cnt FROM ${f.rlsDb.schema}.edit_history WHERE owner=$1 AND type='Customer' AND id=$2`,
          [ownerA.owner, objectId],
        );
        const commits = await f.rlsDb.query<{ cnt: string }>(
          `SELECT count(*)::text AS cnt FROM ${f.rlsDb.schema}.change_commits WHERE owner=$1`,
          [ownerA.owner],
        );
        return { historyCount: Number(hist.rows[0]!.cnt), commitCount: Number(commits.rows[0]!.cnt) };
      });

    // 2a. Create via natural-key upsertObject (no primaryKey id passed -> auto-generated)
    const createdA = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).upsertObject({
        type: 'Customer',
        uniqueKeyName: 'byEmail',
        properties: {
          name: 'Alice Corp',
          email: 'alice@example.com',
          orgCode: 'ACME',
          externalId: 'EXT-100',
          tier: 'pro',
        },
      }),
    );
    assert.equal(createdA.action, 'created');
    assert.equal(createdA.changed, true);
    assert.equal(createdA.object.revision, 1);
    assert.equal(createdA.object.properties.email, 'alice@example.com');

    // Drain Automate scan for the creation event
    const scanAfterCreate = await automation.scanObjectRules();
    assert.equal(typeof scanAfterCreate, 'boolean');
    const runsAfterCreate = Number(
      (await f.adminDb.query<{ cnt: string }>(`SELECT count(*)::text AS cnt FROM ${f.adminDb.schema}.workflow_runs WHERE owner=$1`, [ownerA.owner])).rows[0]!.cnt,
    );
    const countsAfterCreate = await countHistoryAndCommits(createdA.object.ref.id);
    assert.equal(countsAfterCreate.historyCount, 1);

    // 2b. Identical re-upsert by single-field key -> action: 'noop', 0 version bump, 0 history, 0 commits, 0 Automate runs
    const noopSingle = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).upsertObject({
        type: 'Customer',
        uniqueKeyName: 'byEmail',
        onUnchanged: 'noop',
        properties: {
          name: 'Alice Corp',
          email: 'alice@example.com',
          orgCode: 'ACME',
          externalId: 'EXT-100',
          tier: 'pro',
        },
      }),
    );
    assert.equal(noopSingle.action, 'noop');
    assert.equal(noopSingle.changed, false);
    assert.equal(noopSingle.object.ref.id, createdA.object.ref.id);
    assert.equal(noopSingle.object.revision, 1);

    // 2c. Identical re-upsert by composite key fields -> ALSO noop!
    const noopComposite = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).upsertObject({
        type: 'Customer',
        uniqueKeyFields: ['orgCode', 'externalId'],
        properties: {
          name: 'Alice Corp',
          email: 'alice@example.com',
          orgCode: 'ACME',
          externalId: 'EXT-100',
          tier: 'pro',
        },
      }),
    );
    assert.equal(noopComposite.action, 'noop');
    assert.equal(noopComposite.changed, false);
    assert.equal(noopComposite.object.revision, 1);

    // Verify ZERO extra history rows, ZERO extra change_commits, ZERO spurious Automate runs
    const countsAfterNoop = await countHistoryAndCommits(createdA.object.ref.id);
    assert.equal(countsAfterNoop.historyCount, countsAfterCreate.historyCount);
    assert.equal(countsAfterNoop.commitCount, countsAfterCreate.commitCount);
    await automation.scanObjectRules();
    const runsAfterNoop = Number(
      (await f.adminDb.query<{ cnt: string }>(`SELECT count(*)::text AS cnt FROM ${f.adminDb.schema}.workflow_runs WHERE owner=$1`, [ownerA.owner])).rows[0]!.cnt,
    );
    assert.equal(runsAfterNoop, runsAfterCreate, 'Noop upsert must trigger ZERO spurious Automate runs');

    // 2d. Modified re-upsert -> action: 'updated', revision increments, history + change_commits emitted
    const updatedA = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).upsertObject({
        type: 'Customer',
        uniqueKeyFields: ['orgCode', 'externalId'],
        properties: {
          name: 'Alice Corp Renamed',
          email: 'alice@example.com',
          orgCode: 'ACME',
          externalId: 'EXT-100',
          tier: 'enterprise',
        },
      }),
    );
    assert.equal(updatedA.action, 'updated');
    assert.equal(updatedA.changed, true);
    assert.equal(updatedA.object.ref.id, createdA.object.ref.id);
    assert.equal(updatedA.object.revision, 2);
    assert.equal(updatedA.object.properties.name, 'Alice Corp Renamed');

    const countsAfterUpdate = await countHistoryAndCommits(createdA.object.ref.id);
    assert.equal(countsAfterUpdate.historyCount, 2);
    assert.equal(countsAfterUpdate.commitCount, countsAfterCreate.commitCount + 1);
    const histRead = await f.rlsDb.withOwner(ownerA.owner, () =>
      history.read(new Objects(f.rlsDb, f.model, f.accessA), createdA.object.ref),
    );
    assert.equal(histRead.items.length, 2);

    // 2e. Conflicting dual unique keys -> deterministic 409 CONFLICT, zero corruption
    const createdSecond = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).upsertObject({
        type: 'Customer',
        properties: {
          name: 'Bob Corp',
          email: 'bob@example.com',
          orgCode: 'ACME',
          externalId: 'EXT-200',
          tier: 'free',
        },
      }),
    );
    assert.equal(createdSecond.action, 'created');

    await assert.rejects(
      () =>
        f.rlsDb.withOwner(ownerA.owner, () =>
          new Objects(f.rlsDb, f.model, f.accessA).upsertObject({
            type: 'Customer',
            properties: {
              name: 'Collision Attempt',
              email: 'alice@example.com', // belongs to createdA
              orgCode: 'ACME',
              externalId: 'EXT-200', // belongs to createdSecond
              tier: 'pro',
            },
          }),
        ),
      (err: unknown) => {
        assert.ok(err instanceof Conflict, `Expected Conflict (409), got ${String(err)}`);
        assert.equal((err.details as { reason?: string } | undefined)?.reason, 'UNIQUE_KEY_CONFLICT');
        return true;
      },
    );

    // Verify neither object was corrupted
    const checkA = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read(createdA.object.ref),
    );
    const checkB = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read(createdSecond.object.ref),
    );
    assert.equal(checkA.revision, 2);
    assert.equal(checkA.properties.externalId, 'EXT-100');
    assert.equal(checkB.revision, 1);
    assert.equal(checkB.properties.email, 'bob@example.com');

    // 2f. Cross-tenant / owner isolation: ownerB can upsert the EXACT same natural keys with zero collision or leakage
    const createdInOwnerB = await f.rlsDb.withOwner(ownerB.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessB).upsertObject({
        type: 'Customer',
        properties: {
          name: 'Beta Alice Corp',
          email: 'alice@example.com',
          orgCode: 'ACME',
          externalId: 'EXT-100',
          tier: 'free',
        },
      }),
    );
    assert.equal(createdInOwnerB.action, 'created');
    assert.notEqual(createdInOwnerB.object.ref.id, createdA.object.ref.id);
    assert.equal(createdInOwnerB.object.properties.name, 'Beta Alice Corp');

    // 2g. Deleting a live object cascades object_unique_keys and frees the natural key
    await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).remove(createdSecond.object.ref, createdSecond.object.revision),
    );
    const recreatedBob = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).upsertObject({
        type: 'Customer',
        properties: {
          name: 'Bob Reborn',
          email: 'bob@example.com',
          orgCode: 'ACME',
          externalId: 'EXT-200',
        },
      }),
    );
    assert.equal(recreatedBob.action, 'created');
    assert.notEqual(recreatedBob.object.ref.id, createdSecond.object.ref.id);

    // 2h. Pipeline Sync compatibility with natural-key upsertObject (onUnchanged: 'noop')
    const tmpDir = mkdtempSync(join(tmpdir(), 'mdn-f4-pipe-'));
    try {
      const connOpts = { allowedInputRoots: [tmpDir], snapshotStorageRoot: tmpDir };
      const connections = new DataConnections(f.rlsDb, connOpts);
      const snapshots = new InputSnapshots(f.rlsDb, connOpts);
      const indexing = new Indexing(f.rlsDb, f.metadata);
      const pipelines = new Pipelines(f.rlsDb, { ...connOpts, functions: f.runtime.functions });

      await f.rlsDb.withOwner(ownerA.owner, async () => {
        const csvPath = join(tmpDir, 'customers.csv');
        writeFileSync(
          csvPath,
          'id,name,email,orgCode,externalId,tier\npipe-1,Pipe Customer,pipe-sync@example.com,PIPE,P1,pro\n',
          'utf8',
        );
        await connections.register(f.accessA, f.model, {
          name: 'crm_csv',
          kind: 'file_csv',
          datasource: 'CustomerFeed',
          config: { path: csvPath, hasHeader: true },
        });
        const snap = await snapshots.capture(f.accessA, f.model, { connectionName: 'crm_csv' });
        const pipe = await pipelines.register(f.accessA, f.model, {
          name: 'customer_upsert_sync',
          version: '1.0.0',
          targetDatasource: 'CustomerFeed',
          definition: {
            fullSyncBehavior: 'upsert',
            upsertUniqueKey: 'byEmail',
            onUnchanged: 'noop',
            primaryInput: 'src',
            inputs: [{ alias: 'src', connectionName: 'crm_csv' }],
            steps: [],
            expectations: [],
          },
        });
        await pipelines.run(f.accessA, f.model, {
          pipelineId: pipe.id,
          inputSnapshots: { src: snap.id },
          mode: 'full',
        });
        while (await indexing.runOne()) { /* drain */ }

        const afterRun1 = await new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'pipe-1' });
        assert.equal(afterRun1.revision, 1);

        // Re-run identical pipeline sync -> natural-key upsertObject noop -> revision stays 1!
        await pipelines.run(f.accessA, f.model, {
          pipelineId: pipe.id,
          inputSnapshots: { src: snap.id },
          mode: 'full',
        });
        while (await indexing.runOne()) { /* drain */ }

        const afterRun2 = await new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'pipe-1' });
        assert.equal(afterRun2.revision, 1, 'Pipeline re-sync with identical data must noop without version bump');
      });
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  } finally {
    await f.close();
  }
});

test('3. Concurrent parallel upsertObject contention produces exactly 1 object with zero 23505 errors', async () => {
  const f = await createRlsFixture();
  try {
    const N = 12;
    const results = await Promise.all(
      Array.from({ length: N }, (_, idx) =>
        f.rlsDb.withOwner(ownerA.owner, () =>
          new Objects(f.rlsDb, f.model, f.accessA).upsertObject({
            type: 'Customer',
            uniqueKeyName: 'byEmail',
            onUnchanged: 'noop',
            properties: {
              // Each concurrent caller supplies a distinct candidate PK to stress natural-key convergence
              id: `race-candidate-${idx}`,
              name: 'Concurrent Winner',
              email: 'concurrent-race@example.com',
              orgCode: 'RACE',
              externalId: 'R-1',
              tier: 'pro',
            },
          }),
        ),
      ),
    );

    const createdCount = results.filter(r => r.action === 'created').length;
    const noopCount = results.filter(r => r.action === 'noop').length;
    assert.equal(createdCount, 1, 'Exactly one concurrent upsert must create the object');
    assert.equal(noopCount, N - 1, 'All remaining concurrent upserts must observe noop');

    const distinctIds = new Set(results.map(r => r.object.ref.id));
    assert.equal(distinctIds.size, 1, 'All concurrent upserts must converge to the exact same object ID');

    const dbCount = Number(
      (
        await f.adminDb.query<{ cnt: string }>(
          `SELECT count(*)::text AS cnt FROM ${f.adminDb.schema}.objects WHERE owner=$1 AND type='Customer' AND properties->>'email'='concurrent-race@example.com'`,
          [ownerA.owner],
        )
      ).rows[0]!.cnt,
    );
    assert.equal(dbCount, 1);
  } finally {
    await f.close();
  }
});

test('4. Partitioned concurrent indexing: parallel partitions, strict per-object causal order, lease fencing & rebalance', async () => {
  const f = await createRlsFixture();
  try {
    const indexing = new Indexing(f.rlsDb, f.metadata);
    const partitionCount = 4;

    // 4a. Determinism of hash(owner, objectType, objectId) % partitionCount
    for (let i = 0; i < 8; i++) {
      const h1 = computePartitionHash(ownerA.owner, 'Customer', `cust-${i}`);
      const h2 = computePartitionHash(ownerA.owner, 'Customer', `cust-${i}`);
      assert.equal(h1, h2);
      assert.equal(
        computeIndexPartition(ownerA.owner, 'Customer', `cust-${i}`, partitionCount),
        h1 % partitionCount,
      );
    }

    // 4b. Submit 6 rapid sequential updates per object across 8 objects (48 total updates)
    const objectIds = Array.from({ length: 8 }, (_, i) => `part-cust-${i}`);
    const updatesPerObject = 6;
    const baseTime = Date.parse('2026-12-25T10:00:00.000Z');
    for (let seq = 1; seq <= updatesPerObject; seq++) {
      const observedAt = new Date(baseTime + seq * 1000).toISOString();
      await indexing.submitPartitioned(
        f.accessA,
        f.model,
        {
          source: 'CustomerFeed',
          stream: 'rapid-events',
          mode: 'stream',
          observedAt,
          rows: objectIds.map(id => ({
            id,
            name: `Customer ${id} v${seq}`,
            email: `${id}@part.example.com`,
            orgCode: 'PART',
            externalId: id,
            seq,
          })),
        },
        { partitionCount },
      );
    }

    // 4c. Run 4 concurrent partition workers in parallel until all partitions drain
    const processedByPartition = new Map<number, number>();
    await Promise.all(
      Array.from({ length: partitionCount }, async (_, pid) => {
        const workerDb = f.openFreshRlsDb();
        const workerIndexing = new Indexing(workerDb, new Metadata(workerDb, f.model.document.id));
        const holderId = `worker-p${pid}`;
        let processed = 0;
        try {
          while (
            await workerIndexing.runOne({
              partitionCount,
              partitionId: pid,
              holderId,
              leaseMs: 10_000,
            })
          ) {
            processed++;
          }
          processedByPartition.set(pid, processed);
        } finally {
          await workerIndexing.releasePartitionLease(partitionCount, pid, holderId);
          await workerDb.close();
        }
      }),
    );

    const totalProcessed = [...processedByPartition.values()].reduce((a, b) => a + b, 0);
    assert.ok(totalProcessed >= updatesPerObject, `Expected partitioned txns processed, got ${totalProcessed}`);

    // Verify ZERO failed/pending index_transactions and STRICT causal progression 1..6 on EVERY object
    const remaining = Number(
      (
        await f.adminDb.query<{ cnt: string }>(
          `SELECT count(*)::text AS cnt FROM ${f.adminDb.schema}.index_transactions WHERE owner=$1 AND state <> 'applied'`,
          [ownerA.owner],
        )
      ).rows[0]!.cnt,
    );
    assert.equal(remaining, 0, 'All partitioned index transactions must be applied with zero failures');

    for (const id of objectIds) {
      const obj = await f.rlsDb.withOwner(ownerA.owner, () =>
        new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id }),
      );
      assert.equal(obj.properties.seq, updatesPerObject, `Object ${id} must end at final causal seq ${updatesPerObject}`);
      assert.equal(obj.properties.name, `Customer ${id} v${updatesPerObject}`);

      const histRows = (
        await f.rlsDb.withOwner(ownerA.owner, () =>
          f.rlsDb.query<{ seq_val: string }>(
            `SELECT after_values->>'seq' AS seq_val FROM ${f.rlsDb.schema}.edit_history
             WHERE owner=$1 AND type='Customer' AND id=$2 ORDER BY sequence ASC`,
            [ownerA.owner, id],
          ),
        )
      ).rows.map(r => Number(r.seq_val));
      assert.deepEqual(histRows, [1, 2, 3, 4, 5, 6], `Causal edit order for ${id} must be strictly monotonic`);
    }

    // 4d. Partition lease fencing & failover + rebalance (4 -> 2 partitions)
    const lease1 = await indexing.acquirePartitionLease(4, 1, 'holder-A', 15_000);
    assert.equal(lease1.acquired, true);
    const stealAttempt = await indexing.acquirePartitionLease(4, 1, 'holder-B', 15_000);
    assert.equal(stealAttempt.acquired, false, 'Active partition lease must fence out competing holder');
    await indexing.releasePartitionLease(4, 1, 'holder-A');
    const takeover = await indexing.acquirePartitionLease(4, 1, 'holder-B', 15_000);
    assert.equal(takeover.acquired, true, 'Released partition lease must hand off cleanly');
    await indexing.releasePartitionLease(4, 1, 'holder-B');

    // Rebalance from 4 partitions -> 2 partitions: enqueue new updates with 4-way hash, consume with 2 workers
    const rebalanceObservedAt = new Date(baseTime + 20_000).toISOString();
    await indexing.submitPartitioned(
      f.accessA,
      f.model,
      {
        source: 'CustomerFeed',
        stream: 'rapid-events',
        mode: 'stream',
        observedAt: rebalanceObservedAt,
        rows: objectIds.map(id => ({
          id,
          name: `Customer ${id} rebalanced`,
          email: `${id}@part.example.com`,
          orgCode: 'PART',
          externalId: id,
          seq: 7,
        })),
      },
      { partitionCount: 4 },
    );

    await Promise.all(
      [0, 1].map(async pid => {
        const holder = `rebalance-w${pid}`;
        while (await indexing.runOne({ partitionCount: 2, partitionId: pid, holderId: holder, leaseMs: 10_000 })) {
          /* drain */
        }
        await indexing.releasePartitionLease(2, pid, holder);
      }),
    );

    for (const id of objectIds) {
      const obj = await f.rlsDb.withOwner(ownerA.owner, () =>
        new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id }),
      );
      assert.equal(obj.properties.seq, 7, `Rebalanced worker set must apply seq=7 for ${id} with zero drops`);
    }
  } finally {
    await f.close();
  }
});

test('Quarantine uses policy evidence from the source snapshot, including aliases and legacy rows', async () => {
  const doc = structuredClone(testOntology);
  doc.dataSources[0]!.properties.name = 'display_name';
  const f = await createRlsFixture(doc);
  try {
    const quarantine = new QuarantineService(f.rlsDb);
    const services = ontologyServices(
      f.rlsDb, f.metadata, { ...f.runtime, projectTaskResult: (value: unknown) => value },
      f.runtime.functions, f.runtime.effects, f.runtime.actions, doc.id,
    );
    const get = (id: string) => services.get('get_quarantined_row')!.invoke(ownerA, { id });
    const list = (sourceId: string) => services.get('list_quarantined_rows')!.invoke(ownerA, { sourceId });
    const record = (rawPayload: Record<string, unknown>, objectType: string | null = 'Customer') =>
      quarantine.record(f.accessA, f.model, {
        sourceKind: 'pipeline', datasource: 'CustomerFeed', sourceId: randomUUID(), objectType,
        rawPayload, errorCode: 'parse_failure', errorMessage: 'Cannot transform the row',
      });
    await f.adminDb.query(
      `INSERT INTO ${f.adminDb.schema}.object_policies (ontology, type, policy) VALUES ($1, 'Customer', $2)`,
      [doc.id, { read: { all: [], any: [
        { op: 'equals', property: 'tier', value: null }, { op: 'member', property: 'tier' },
      ] }, properties: {} }],
    );
    await f.adminDb.query(
      `INSERT INTO ${f.adminDb.schema}.security_memberships (subject, kind, name) VALUES ($1, 'group', 'pro')`,
      [ownerA.owner],
    );
    // No live Customer row exists. Both API shapes must authorize the immutable source snapshot.
    const input = { id: 'c1', tier: 'pro', display_name: 'Fixture', email: 'x' };
    const allowed = await record(input);
    const legacy = await record(input, null);
    for (const row of [allowed, legacy]) {
      const result = await get(row.id) as typeof row;
      assert.deepEqual(result.rawRow, input);
      assert.deepEqual(result.rawPayload, input);
      const page = await list(row.sourceId!) as { items: typeof row[] };
      assert.deepEqual(page.items, [result]);
    }
    const dismissed = await services.get('dismiss_quarantined_row')!.invoke(ownerA, { id: legacy.id }) as typeof legacy;
    assert.equal(dismissed.state, 'dismissed');
    assert.equal(dismissed.resolvedBy, ownerA.owner);
    assert.deepEqual(dismissed.rawRow, input);
    const dataset = await quarantine.record(f.accessA, f.model, {
      sourceKind: 'pipeline', datasource: 'dataset', rawPayload: { score: null },
      errorCode: 'expectation:not_null', errorMessage: 'Missing score',
    });
    assert.deepEqual((await get(dataset.id) as typeof dataset).rawRow, dataset.rawRow);

    const denied = await record({ ...input, tier: 'enterprise' });
    await assert.rejects(list(denied.sourceId!), PermissionDenied);
    for (const row of [
      denied,
      await record({ ...input, tier: 'enterprise' }, null),
      await record({ id: 'no-policy-input', display_name: 'Fixture' }),
      await record({ ...input, tier: ['pro'] }),
      await record({ ...input, extra: 'unmapped' }),
      await record({ ...input, name: 'ambiguous name' }),
      await record(input, 'Product'),
    ]) {
      await assert.rejects(get(row.id), PermissionDenied);
    }
    await assert.rejects(services.get('dismiss_quarantined_row')!.invoke(ownerA, { id: denied.id }), PermissionDenied);
    await assert.rejects(services.get('replay_quarantined_row')!.invoke(ownerA, {
      id: denied.id, patch: { tier: 'pro' },
    }), PermissionDenied);
    const state = await f.adminDb.query(
      `SELECT state, attempt_count, resolved_at FROM ${f.adminDb.schema}.quarantined_rows WHERE id = $1`, [denied.id],
    );
    assert.deepEqual(state.rows, [{ state: 'open', attempt_count: 1, resolved_at: null }]);

    // Cell security is keyed by the object property, not by the raw source column.
    await f.adminDb.query(
      `INSERT INTO ${f.adminDb.schema}.property_security (ontology, type, property) VALUES ($1, 'Customer', 'name')`,
      [doc.id],
    );
    await assert.rejects(get(allowed.id), PermissionDenied);
    await f.adminDb.query(`DELETE FROM ${f.adminDb.schema}.property_security WHERE ontology = $1`, [doc.id]);

    // A masked null and an explicitly readable null have identical serialized values.
    // Require positive cell authorization before returning either raw payload.
    await f.adminDb.query(
      `UPDATE ${f.adminDb.schema}.object_policies SET policy = jsonb_set(policy, '{properties}', $1)
       WHERE ontology = $2 AND type = 'Customer'`,
      [{ orgCode: { all: [{ op: 'member', property: 'externalId' }], any: [] } }, doc.id],
    );
    await assert.rejects(get((await record({ ...input, orgCode: null })).id), PermissionDenied);
    await assert.rejects(get((await record({ ...input, orgCode: null, externalId: 'free' })).id), PermissionDenied);
    const readable = await record({ ...input, orgCode: null, externalId: 'pro' });
    assert.deepEqual((await get(readable.id) as typeof readable).rawRow, readable.rawRow);

    // Revalidate a successful read's original evidence across a membership change.
    const before = await Access.load(f.rlsDb, ownerA);
    await quarantine.get(before, f.model, allowed.id);
    const requirements = before.dataRequirements();
    assert.equal(await before.canReturn(requirements), true);
    await f.adminDb.query(
      `DELETE FROM ${f.adminDb.schema}.security_memberships WHERE subject = $1 AND kind = 'group'`, [ownerA.owner],
    );
    assert.equal(await before.canReturn(requirements), false);
    await assert.rejects(get(allowed.id), PermissionDenied);
    await assert.rejects(list(allowed.sourceId!), PermissionDenied);
  } finally {
    await f.close();
  }
});

test('5. Per-row quarantined_rows isolation (batch upsert & indexer), operator APIs, RLS isolation & Data Health spike (0 LLM calls)', async () => {
  const f = await createRlsFixture();
  const llmSpy = spyModelEgressDecide();
  try {
    const quarantine = new QuarantineService(f.rlsDb);
    const indexing = new Indexing(f.rlsDb, f.metadata);
    const health = new DataHealthEngine(f.rlsDb);
    const services = ontologyServices(
      f.rlsDb,
      f.metadata,
      { ...f.runtime, projectTaskResult: (value: unknown) => value },
      f.runtime.functions,
      f.runtime.effects,
      f.runtime.actions,
      f.model.document.id,
    );

    // 5a. Mixed upsertBatch with quarantineInvalidRows: true -> valid rows succeed, poison rows isolated!
    const batchRes = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).upsertBatch(
        [
          {
            type: 'Customer',
            properties: { id: 'good-1', name: 'Valid One', email: 'good1@example.com', tier: 'pro' },
          },
          {
            // Poison 1: invalid tier enum + secret key that MUST be redacted
            type: 'Customer',
            properties: {
              id: 'poison-1',
              name: 'Poison Bad Enum',
              email: 'poison1@example.com',
              tier: 'invalid_tier_value',
              password: 'super-secret-password-123',
            },
          },
          {
            type: 'Customer',
            properties: { id: 'good-2', name: 'Valid Two', email: 'good2@example.com', tier: 'free' },
          },
          {
            // Poison 2: missing required natural key email
            type: 'Customer',
            properties: { id: 'poison-2', name: 'Poison Missing Email' },
          },
        ],
        { quarantineInvalidRows: true, sourceKind: 'upsert', sourceId: 'batch-mixed-1' },
      ),
    );

    assert.equal(batchRes.succeeded, 2);
    assert.equal(batchRes.created, 2);
    assert.equal(batchRes.quarantined, 2);
    assert.equal(batchRes.quarantinedRows.length, 2);

    // Valid sibling rows committed cleanly
    const good1 = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'good-1' }),
    );
    const good2 = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'good-2' }),
    );
    assert.equal(good1.properties.name, 'Valid One');
    assert.equal(good2.properties.name, 'Valid Two');

    // Verify secret redaction on quarantined payload
    const poison1 = batchRes.quarantinedRows.find(r => r.rowKey === 'poison-1')!;
    assert.ok(poison1);
    assert.equal(poison1.status, 'quarantined');
    assert.equal(poison1.rawPayload.password, '[REDACTED]');

    // 5b. Per-row quarantine during Indexing (onRowError: 'quarantine')
    await indexing.submitNext(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'quarantine-stream',
      mode: 'stream',
      observedAt: '2026-12-25T11:00:00.000Z',
      onRowError: 'quarantine',
      rows: [
        { id: 'idx-good-1', name: 'Indexed Good', email: 'idxgood@example.com', tier: 'pro' },
        { id: 'idx-poison-1', name: 'Indexed Bad', email: 'idxbad@example.com', tier: 'NOT_A_TIER' },
      ],
    });
    assert.equal(await indexing.runOne(), true);
    const idxGood = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'idx-good-1' }),
    );
    assert.equal(idxGood.properties.name, 'Indexed Good');

    // 5c. Operator APIs via services + strict owner/tenant RLS isolation
    const listSvc = services.get('list_quarantined_rows')!;
    const getSvc = services.get('get_quarantined_row')!;
    const replaySvc = services.get('replay_quarantined_row')!;
    const dismissSvc = services.get('dismiss_quarantined_row')!;

    const listedA = (await listSvc.invoke(ownerA, { objectType: 'Customer', status: 'quarantined' })) as {
      items: Array<{ id: string; sourceKind: string; rowKey: string }>;
    };
    assert.equal(listedA.items.length, 3, 'Owner A must see 2 upsert + 1 indexer quarantined rows');

    // Owner B sees ZERO of Owner A's quarantined rows and cannot get/replay/dismiss them
    const listedB = (await listSvc.invoke(ownerB, { objectType: 'Customer', status: 'quarantined' })) as {
      items: unknown[];
    };
    assert.equal(listedB.items.length, 0, 'Owner B must see ZERO quarantined rows from Owner A');

    await assert.rejects(
      () => getSvc.invoke(ownerB, { id: poison1.id }),
      (err: unknown) => err instanceof NotFound,
    );
    await assert.rejects(
      () => dismissSvc.invoke(ownerB, { id: poison1.id }),
      (err: unknown) => err instanceof NotFound,
    );

    // 5d. Data Health Quarantine Spike integration (ZERO LLM calls!)
    const dhCheckA = await f.rlsDb.withOwner(ownerA.owner, () =>
      health.registerCheck(f.accessA, f.model, {
        name: 'customer_quarantine_spike',
        kind: 'quarantine_spike',
        target: { kind: 'object_type', objectType: 'Customer' },
        config: { warningThreshold: 1, criticalThreshold: 2, openOnly: true },
        cooldownSeconds: 60,
        enabled: true,
      }),
    );
    const dhCheckB = await f.rlsDb.withOwner(ownerB.owner, () =>
      health.registerCheck(f.accessB, f.model, {
        name: 'customer_quarantine_spike_b',
        kind: 'quarantine_spike',
        target: { kind: 'object_type', objectType: 'Customer' },
        config: { warningThreshold: 1, criticalThreshold: 2, openOnly: true },
        cooldownSeconds: 60,
        enabled: true,
      }),
    );

    // Owner A has 3 open quarantined rows (> criticalThreshold 2) -> critical QUARANTINE_THRESHOLD_EXCEEDED!
    const evalA = await f.rlsDb.withOwner(ownerA.owner, () => health.evaluateCheck(f.accessA, f.model, { checkId: dhCheckA.id }));
    assert.equal(evalA.status, 'critical');
    assert.equal(evalA.reasonCode, 'QUARANTINE_THRESHOLD_EXCEEDED');
    assert.equal(evalA.measuredValue, 3);
    assert.equal(llmSpy.calls, 0, 'Data Health quarantine spike must perform 0 LLM calls');

    const alertsA = await f.rlsDb.withOwner(ownerA.owner, () => health.listAlerts(f.accessA, f.model, { checkId: dhCheckA.id }));
    assert.equal(alertsA.length, 1);
    assert.equal(alertsA[0]!.reasonCode, 'QUARANTINE_THRESHOLD_EXCEEDED');

    // Owner B has 0 open quarantined rows -> healthy under strict RLS!
    const evalB = await f.rlsDb.withOwner(ownerB.owner, () => health.evaluateCheck(f.accessB, f.model, { checkId: dhCheckB.id }));
    assert.equal(evalB.status, 'healthy');
    assert.equal(evalB.measuredValue, 0);

    // 5e. Operator repairs & replays poison1 (via patch), dismisses poison2 & indexer poison -> health recovers!
    const poison2 = batchRes.quarantinedRows.find(r => r.rowKey === 'poison-2')!;
    const idxPoison = listedA.items.find(r => r.sourceKind === 'indexer')!;

    const replayed = (await replaySvc.invoke(ownerA, {
      id: poison1.id,
      properties: {
        id: 'poison-1',
        name: 'Poison Repaired',
        email: 'poison1@example.com',
        tier: 'enterprise',
      },
      resolutionNote: 'Fixed invalid tier enum',
    })) as { status: string; row: { status: string; resolvedBy: string }; object: { ref: { id: string } } };
    assert.equal(replayed.status, 'replayed');
    assert.equal(replayed.row.status, 'replayed');
    assert.equal(replayed.row.resolvedBy, ownerA.owner);

    const repairedObj = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'poison-1' }),
    );
    assert.equal(repairedObj.properties.tier, 'enterprise');

    const dismissed2 = (await dismissSvc.invoke(ownerA, {
      id: poison2.id,
      resolutionNote: 'Missing email discarded',
    })) as { status: string; resolvedBy: string; resolutionNote: string };
    assert.equal(dismissed2.status, 'dismissed');
    assert.equal(dismissed2.resolvedBy, ownerA.owner);
    assert.equal(dismissed2.resolutionNote, 'Missing email discarded');

    await f.rlsDb.withOwner(ownerA.owner, () =>
      quarantine.dismiss(f.accessA, f.model, { id: idxPoison.id, resolutionNote: 'Superseded' }),
    );

    // Re-evaluate Data Health check -> 0 open quarantined rows -> recovers to healthy (still 0 LLM calls!)
    const evalRecovered = await f.rlsDb.withOwner(ownerA.owner, () => health.evaluateCheck(f.accessA, f.model, { checkId: dhCheckA.id }));
    assert.equal(evalRecovered.status, 'healthy');
    assert.equal(evalRecovered.reasonCode, 'OK');
    assert.equal(evalRecovered.measuredValue, 0);
    assert.equal(llmSpy.calls, 0);
  } finally {
    llmSpy.restore();
    await f.close();
  }
});

test('6. Online DB upgrade from pre-F4 schema with FORCE RLS & non-owner runtime role grants', async () => {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.ok(url);
  const schema = 'eigos_f4_upg_' + randomUUID().replaceAll('-', '').slice(0, 16);
  const roleName = 'f4_upg_rls_' + randomUUID().replaceAll('-', '').slice(0, 10);
  const adminDb = new Database(url, schema);
  let rlsDb: Database | undefined;

  try {
    await initializeDatabase(adminDb);
    const { tables } = await installOwnerIsolation(adminDb);
    for (const table of tables) {
      await adminDb.query(`ALTER TABLE ${adminDb.schema}.${table} FORCE ROW LEVEL SECURITY`);
    }
    await adminDb.query(`CREATE ROLE "${roleName}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS`);
    await adminDb.query(`GRANT USAGE ON SCHEMA ${adminDb.schema} TO "${roleName}"`);
    await adminDb.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${adminDb.schema} TO "${roleName}"`);
    await adminDb.query(`GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} TO "${roleName}"`);

    // Simulate a pre-F4 database state: drop F4 tables/triggers/columns and remove F4 migration ledger entry
    await adminDb.query(`DROP TRIGGER IF EXISTS eigos_cleanup_object_unique_keys ON ${adminDb.schema}.objects`);
    await adminDb.query(`DROP FUNCTION IF EXISTS ${adminDb.schema}.cleanup_object_unique_keys()`);
    await adminDb.query(`DROP TABLE IF EXISTS ${adminDb.schema}.object_unique_keys CASCADE`);
    await adminDb.query(`DROP TABLE IF EXISTS ${adminDb.schema}.index_partition_leases CASCADE`);
    await adminDb.query(`ALTER TABLE ${adminDb.schema}.index_transactions DROP COLUMN IF EXISTS partition_key, DROP COLUMN IF EXISTS partition_hash`);
    await adminDb.query(`ALTER TABLE ${adminDb.schema}.quarantined_rows
      DROP CONSTRAINT IF EXISTS quarantined_rows_source_kind_check,
      DROP COLUMN IF EXISTS tenant_id,
      DROP COLUMN IF EXISTS source_kind,
      DROP COLUMN IF EXISTS source_id,
      DROP COLUMN IF EXISTS object_type,
      DROP COLUMN IF EXISTS row_key,
      DROP COLUMN IF EXISTS attempt_count,
      DROP COLUMN IF EXISTS first_seen_at,
      DROP COLUMN IF EXISTS last_seen_at,
      DROP COLUMN IF EXISTS resolved_by`);
    await adminDb.query(`ALTER TABLE ${adminDb.schema}.quarantined_rows ALTER COLUMN build_id SET NOT NULL, ALTER COLUMN input_snapshot_id SET NOT NULL`);
    await adminDb.query(
      `DELETE FROM ${adminDb.schema}.schema_migrations WHERE id = '0.20.2-wave2-f4-unique-keys-partitioned-indexing-quarantine'`,
    );

    // Run zero-downtime ONLINE upgrade!
    const upgradeResult = await upgradePublicationStorage(adminDb, { mode: 'online' });
    assert.equal(upgradeResult.mode, 'online');
    assert.ok(
      upgradeResult.applied.includes('0.20.2-wave2-f4-unique-keys-partitioned-indexing-quarantine'),
      `Expected F4 online migration to apply, got applied=${JSON.stringify(upgradeResult.applied)}`,
    );

    // Verify non-owner NOSUPERUSER NOBYPASSRLS role passes assertOwnerIsolation and can use all 3 F4 pillars!
    const roleUrl = new URL(url);
    roleUrl.username = roleName;
    roleUrl.password = 'synthetic-only';
    rlsDb = new Database(roleUrl.toString(), schema, undefined, undefined, true);
    await assertOwnerIsolation(rlsDb);

    // Publish ontology and exercise upsertObject + partition lease + quarantine under non-owner RLS role
    const adminMetadata = new Metadata(adminDb, testOntology.id);
    const fnHandlers = new Map([['CustomerSourceFn', async () => ({})]]);
    const dummyProjection: SourceProjection = {
      async assertCurrent() {},
      async apply() {
        return { receipt: { type: 'Customer', id: '0' }, objects: [] };
      },
    };
    const sourceProjections = new Map<string, SourceProjection>([['CustomerFeed', dummyProjection]]);
    const adminRuntime = assembleRuntime(adminDb, testOntology.functionTypes, fnHandlers, sourceProjections);
    const pub: Principal = { owner: 'f4-upg-pub', scopes: ['ontology:read', 'ontology:write'] };
    await setGrants(adminDb, pub.owner, [
      { resource: testOntology.id, permission: 'view_definition' },
      { resource: testOntology.id, permission: 'manage_definition' },
    ]);
    const model = await adminMetadata.publish(testOntology, adminRuntime, await Access.load(adminDb, pub));
    await setGrants(adminDb, ownerA.owner, businessGrants(model));
    const accessA = await Access.load(rlsDb, ownerA);

    const upserted = await rlsDb.withOwner(ownerA.owner, () =>
      new Objects(rlsDb!, model, accessA).upsertObject({
        type: 'Customer',
        properties: { name: 'Upgraded User', email: 'upg@example.com' },
      }),
    );
    assert.equal(upserted.action, 'created');

    const idx = new Indexing(rlsDb, new Metadata(rlsDb, testOntology.id));
    const lease = await idx.acquirePartitionLease(2, 0, 'upg-worker', 5000);
    assert.equal(lease.acquired, true);
    await idx.releasePartitionLease(2, 0, 'upg-worker');

    const q = new QuarantineService(rlsDb);
    const qRow = await rlsDb.withOwner(ownerA.owner, () =>
      q.record(accessA, model, {
        sourceKind: 'ingest',
        objectType: 'Customer',
        rowKey: 'upg-bad-1',
        rawPayload: { bad: true },
        errorCode: 'TEST_ERR',
        errorMessage: 'Upgraded quarantine insert check',
      }),
    );
    assert.equal(qRow.status, 'quarantined');
  } finally {
    try {
      await rlsDb?.close();
    } finally {
      await adminDb.query(`REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} FROM "${roleName}"`).catch(() => {});
      await adminDb.query(`REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA ${adminDb.schema} FROM "${roleName}"`).catch(() => {});
      await adminDb.query(`REVOKE USAGE ON SCHEMA ${adminDb.schema} FROM "${roleName}"`).catch(() => {});
      await adminDb.query(`DROP SCHEMA IF EXISTS ${adminDb.schema} CASCADE`).catch(() => {});
      await adminDb.query(`DROP ROLE IF EXISTS "${roleName}"`).catch(() => {});
      await adminDb.close();
    }
  }
});

test('7. [P1 PRRT_kwDOV-qiR87I6mod] Release adding or renaming uniqueKeys rebuilds natural keys and rejects conflicting existing data', async () => {
  const baseDoc: OntologyDocument = {
    ...testOntology,
    id: 'Wave2F4RelRebuild',
    objectTypes: [
      {
        ...testOntology.objectTypes[0]!,
        // Start with NO uniqueKeys declared
        uniqueKeys: undefined,
      },
    ],
    actionTypes: [],
    dataSources: [],
    functionTypes: [],
  };
  const f = await createRlsFixture(baseDoc);
  try {
    // Create two objects with distinct emails first
    await f.rlsDb.withOwner(ownerA.owner, async () => {
      const objs = new Objects(f.rlsDb, f.model, f.accessA);
      await objs.create({ type: 'Customer', id: 'rel-1' }, { id: 'rel-1', name: 'One', email: 'one@rel.io', orgCode: 'R', externalId: 'E1' });
      await objs.create({ type: 'Customer', id: 'rel-2' }, { id: 'rel-2', name: 'Two', email: 'two@rel.io', orgCode: 'R', externalId: 'E2' });
    });

    // Publish v2 adding uniqueKeys WITHOUT changing any property schemas -> must rebuild object_unique_keys!
    const v2Doc: OntologyDocument = {
      ...baseDoc,
      version: '2',
      objectTypes: [
        {
          ...baseDoc.objectTypes[0]!,
          uniqueKeys: [{ name: 'byEmail', fields: ['email'] }],
        },
      ],
    };
    const adminMetadata = new Metadata(f.adminDb, baseDoc.id);
    const adminRuntime = assembleRuntime(f.adminDb, [], new Map(), new Map());
    const pubPrincipal: Principal = { owner: 'f4-publisher', scopes: ['ontology:read', 'ontology:write'] };
    const pubAccess = await Access.load(f.adminDb, pubPrincipal);
    const modelV2 = await adminMetadata.publish(v2Doc, adminRuntime, pubAccess);

    // Pre-existing object rel-1 must now be indexed in object_unique_keys -> identical upsert returns noop!
    const noopRes = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, modelV2, f.accessA).upsertObject({
        type: 'Customer',
        uniqueKeyName: 'byEmail',
        properties: { name: 'One', email: 'one@rel.io', orgCode: 'R', externalId: 'E1' },
      }),
    );
    assert.equal(noopRes.action, 'noop');
    assert.equal(noopRes.object.ref.id, 'rel-1');

    // Now create a third object with the SAME orgCode='R', externalId='E1' (not yet unique)
    await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, modelV2, f.accessA).create(
        { type: 'Customer', id: 'rel-3' },
        { id: 'rel-3', name: 'Three', email: 'three@rel.io', orgCode: 'R', externalId: 'E1' },
      ),
    );

    // Publishing v3 adding a uniqueKey on [orgCode, externalId] must FAIL with 409 Conflict because rel-1 & rel-3 collide!
    const v3BadDoc: OntologyDocument = {
      ...v2Doc,
      version: '3',
      objectTypes: [
        {
          ...v2Doc.objectTypes[0]!,
          uniqueKeys: [
            { name: 'byEmail', fields: ['email'] },
            { name: 'byOrgExternal', fields: ['orgCode', 'externalId'] },
          ],
        },
      ],
    };
    await assert.rejects(
      () => adminMetadata.publish(v3BadDoc, adminRuntime, pubAccess),
      (err: unknown) => err instanceof Conflict,
      'Publishing a release with uniqueKeys violated by existing live objects must fail with Conflict',
    );
  } finally {
    await f.close();
  }
});

test('8. [P1 PRRT_kwDOV-qiR87I6mog] Single-object editObject Action synchronizes object_unique_keys and rejects duplicates', async () => {
  const f = await createRlsFixture();
  try {
    const c1 = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).upsertObject({
        type: 'Customer',
        properties: { id: 'act-1', name: 'Act One', email: 'act1@example.com' },
      }),
    );
    const c2 = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).upsertObject({
        type: 'Customer',
        properties: { id: 'act-2', name: 'Act Two', email: 'act2@example.com' },
      }),
    );

    // Attempting to edit act-1's email to act2@example.com via single-object Action must fail with 409 Conflict!
    await assert.rejects(
      () =>
        f.rlsDb.withOwner(ownerA.owner, () =>
          f.runtime.actions.apply(
            f.accessA,
            f.model,
            'ChangeCustomerEmail',
            { customer: c1.object.ref, expectedRevision: c1.object.revision, newEmail: 'act2@example.com' },
            'req-dup-email',
          ),
        ),
      (err: unknown) => err instanceof Conflict,
      'Single-object edit Action must reject colliding natural-key values',
    );

    // Changing act-1's email to a fresh value via Action must update object_unique_keys atomically
    await f.rlsDb.withOwner(ownerA.owner, () =>
      f.runtime.actions.apply(
        f.accessA,
        f.model,
        'ChangeCustomerEmail',
        { customer: c1.object.ref, expectedRevision: c1.object.revision, newEmail: 'act1-moved@example.com' },
        'req-move-email',
      ),
    );

    // Upserting the NEW email must match act-1 (noop!)
    const matchMoved = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).upsertObject({
        type: 'Customer',
        uniqueKeyName: 'byEmail',
        properties: { name: 'Act One', email: 'act1-moved@example.com' },
      }),
    );
    assert.equal(matchMoved.action, 'noop');
    assert.equal(matchMoved.object.ref.id, 'act-1');

    // Old email act1@example.com must now be FREE (no stale key entry pointing to act-1!)
    const reclaimOld = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).upsertObject({
        type: 'Customer',
        uniqueKeyName: 'byEmail',
        properties: { name: 'Brand New Owner', email: 'act1@example.com' },
      }),
    );
    assert.equal(reclaimOld.action, 'created');
    assert.notEqual(reclaimOld.object.ref.id, 'act-1');
    assert.notEqual(reclaimOld.object.ref.id, c2.object.ref.id);
  } finally {
    await f.close();
  }
});

test('9. [P1 PRRT_kwDOV-qiR87I6moi] Natural-key indexing preserves source ownership so datasource deletion removes the object', async () => {
  const f = await createRlsFixture();
  try {
    const indexing = new Indexing(f.rlsDb, f.metadata);

    // Ingest via upsertByUniqueKey (source-owned!)
    await indexing.submitNext(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'uk-source-stream',
      mode: 'stream',
      observedAt: '2026-12-25T12:00:00.000Z',
      upsertByUniqueKey: true,
      uniqueKeyName: 'byEmail',
      onUnchanged: 'noop',
      rows: [{ id: 'src-uk-1', name: 'Source Owned', email: 'src-owned@example.com', tier: 'pro' }],
    });
    assert.equal(await indexing.runOne(), true);

    // Verify source_values exists and object_edits does NOT mark created=true
    const sourceRow = (
      await f.adminDb.query<{ cnt: string }>(
        `SELECT count(*)::text AS cnt FROM ${f.adminDb.schema}.source_values WHERE owner=$1 AND type='Customer' AND id='src-uk-1' AND source='CustomerFeed'`,
        [ownerA.owner],
      )
    ).rows[0]!;
    assert.equal(Number(sourceRow.cnt), 1, 'Natural-key indexing must write source_values baseline');

    const userCreated = (
      await f.adminDb.query<{ created: boolean }>(
        `SELECT created FROM ${f.adminDb.schema}.object_edits WHERE owner=$1 AND type='Customer' AND id='src-uk-1'`,
        [ownerA.owner],
      )
    ).rows[0];
    assert.equal(Boolean(userCreated?.created), false, 'Natural-key indexing must NOT mark object as user-created');

    // Stale older observation must be ignored (source timestamp semantics preserved!)
    await indexing.submitNext(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'uk-source-stream',
      mode: 'stream',
      observedAt: '2026-12-25T11:00:00.000Z',
      upsertByUniqueKey: true,
      uniqueKeyName: 'byEmail',
      rows: [{ name: 'Stale Overwrite Attempt', email: 'src-owned@example.com', tier: 'free' }],
    });
    assert.equal(await indexing.runOne(), true);
    const afterStale = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'src-uk-1' }),
    );
    assert.equal(afterStale.properties.name, 'Source Owned');
    assert.equal(afterStale.revision, 1);

    // Subsequent feed deletion MUST actually delete the object and clear object_unique_keys!
    await indexing.submitNext(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'uk-source-stream',
      mode: 'stream',
      observedAt: '2026-12-25T12:05:00.000Z',
      upsertByUniqueKey: true,
      uniqueKeyName: 'byEmail',
      rows: [],
      deleted: ['src-uk-1'],
    });
    assert.equal(await indexing.runOne(), true);

    await assert.rejects(
      () => f.rlsDb.withOwner(ownerA.owner, () => new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'src-uk-1' })),
      (err: unknown) => err instanceof NotFound,
      'Subsequent datasource deletion must remove natural-key-ingested object',
    );
    const ukLeft = Number(
      (
        await f.adminDb.query<{ cnt: string }>(
          `SELECT count(*)::text AS cnt FROM ${f.adminDb.schema}.object_unique_keys WHERE owner=$1 AND object_id='src-uk-1'`,
          [ownerA.owner],
        )
      ).rows[0]!.cnt,
    );
    assert.equal(ukLeft, 0);
  } finally {
    await f.close();
  }
});

test('10. [P2 PRRT_kwDOV-qiR87I6mol] onRowError quarantine isolates ingestion-time natural-key conflicts per row while valid siblings commit', async () => {
  const f = await createRlsFixture();
  try {
    const indexing = new Indexing(f.rlsDb, f.metadata);
    const quarantine = new QuarantineService(f.rlsDb);

    // Seed an existing Customer holding existing@conflict.io
    await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).upsertObject({
        type: 'Customer',
        properties: { id: 'seed-1', name: 'Existing Holder', email: 'existing@conflict.io' },
      }),
    );

    // Submit a batch under ordinary PK ingestion + onRowError: 'quarantine' containing:
    // - row 0: valid new row (sib-1, sib1@ok.io)
    // - row 1: schema-valid row colliding with seed-1's natural key (existing@conflict.io)
    // - row 2: schema-valid row colliding with row 0's natural key in the SAME batch (sib1@ok.io)
    // - row 3: valid new row (sib-2, sib2@ok.io)
    await indexing.submitNext(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'pk-quarantine-conflicts',
      mode: 'stream',
      observedAt: '2026-12-25T12:10:00.000Z',
      onRowError: 'quarantine',
      rows: [
        { id: 'sib-1', name: 'Sibling One', email: 'sib1@ok.io' },
        { id: 'bad-existing-uk', name: 'Collides Seed', email: 'existing@conflict.io' },
        { id: 'bad-intra-uk', name: 'Collides Sibling One', email: 'sib1@ok.io' },
        { id: 'sib-2', name: 'Sibling Two', email: 'sib2@ok.io' },
      ],
    });
    assert.equal(await indexing.runOne(), true);

    // Both valid siblings must have committed cleanly!
    const sib1 = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'sib-1' }),
    );
    const sib2 = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'sib-2' }),
    );
    assert.equal(sib1.properties.email, 'sib1@ok.io');
    assert.equal(sib2.properties.email, 'sib2@ok.io');

    // Both colliding rows must be quarantined individually with UNIQUE_KEY_CONFLICT!
    const qRows = await f.rlsDb.withOwner(ownerA.owner, () =>
      quarantine.list(f.accessA, f.model, { sourceKind: 'indexer', status: 'quarantined' }),
    );
    assert.equal(qRows.length, 2);
    assert.deepEqual(qRows.map(r => r.rowKey).sort(), ['bad-existing-uk', 'bad-intra-uk']);
    for (const q of qRows) {
      assert.equal(q.errorCode, 'UNIQUE_KEY_CONFLICT');
    }
  } finally {
    await f.close();
  }
});

test('11. [P2 PRRT_kwDOV-qiR87I6mon] Replaying raw quarantined indexer row with patch applies nested/renamed datasource mapping', async () => {
  const mappedDoc: OntologyDocument = {
    ...testOntology,
    id: 'Wave2F4MappedReplay',
    dataSources: [
      {
        apiName: 'NestedCustomerFeed',
        objectType: 'Customer',
        function: 'CustomerSourceFn',
        properties: {
          id: 'customer.id',
          name: 'customer.full_name',
          email: 'contact.email_addr',
          tier: 'plan.tier_code',
        },
      },
    ],
  };
  const f = await createRlsFixture(mappedDoc);
  try {
    // Grant datasource permissions for NestedCustomerFeed
    await setGrants(f.adminDb, ownerA.owner, [
      ...businessGrants(f.model),
      { resource: resource(mappedDoc.id, 'datasource', 'NestedCustomerFeed'), permission: 'view_definition' },
      { resource: resource(mappedDoc.id, 'datasource', 'NestedCustomerFeed'), permission: 'ingest_source' },
      { resource: mappedDoc.id, permission: 'manage_definition' },
    ]);
    const accessA = await Access.load(f.rlsDb, ownerA);
    const indexing = new Indexing(f.rlsDb, f.metadata);
    const quarantine = new QuarantineService(f.rlsDb);

    // Submit a raw nested datasource row with an invalid tier_code under onRowError: 'quarantine'
    await indexing.submitNext(accessA, f.model, {
      source: 'NestedCustomerFeed',
      stream: 'nested-stream',
      mode: 'stream',
      observedAt: '2026-12-25T12:20:00.000Z',
      onRowError: 'quarantine',
      rows: [
        {
          customer: { id: 'nest-1', full_name: 'Nested User' },
          contact: { email_addr: 'nested@example.com' },
          plan: { tier_code: 'INVALID_TIER' },
        },
      ],
    });
    assert.equal(await indexing.runOne(), true);

    const qRows = await f.rlsDb.withOwner(ownerA.owner, () =>
      quarantine.list(accessA, f.model, { sourceKind: 'indexer', status: 'quarantined' }),
    );
    assert.equal(qRows.length, 1);
    const qRow = qRows[0]!;
    assert.equal(qRow.rowKey, 'nest-1');

    // Replay by patching the nested raw source field `plan.tier_code` (WITHOUT explicit `properties`)!
    const replayed = await quarantine.replay(
      accessA,
      f.model,
      {
        id: qRow.id,
        patch: { plan: { tier_code: 'enterprise' } },
        resolutionNote: 'Fixed nested source tier_code',
      },
      { createObjects: client => new Objects(f.rlsDb, f.model, accessA, client) },
    );
    assert.equal(replayed.status, 'replayed');
    assert.equal(replayed.object?.ref.id, 'nest-1');
    assert.equal(replayed.object?.properties.name, 'Nested User');
    assert.equal(replayed.object?.properties.email, 'nested@example.com');
    assert.equal(replayed.object?.properties.tier, 'enterprise');
  } finally {
    await f.close();
  }
});

test('12. [P1 PRRT_kwDOV-qiR87I6mop] Quarantining upsertBatch retains publication & owner advisory locks across rolled-back poison rows', async () => {
  const f = await createRlsFixture();
  try {
    await f.rlsDb.withOwner(ownerA.owner, () =>
      f.rlsDb.transaction(async client => {
        const graph = new Objects(f.rlsDb, f.model, f.accessA, client);
        const batch = await graph.upsertBatch(
          [
            {
              // Row 0 has a valid natural key (email) but invalid tier -> fails validation inside row 0 savepoint!
              type: 'Customer',
              properties: { id: 'lock-bad-0', name: 'Bad Row', email: 'lockbad0@example.com', tier: 'NO_SUCH_TIER' },
            },
            {
              // Row 1 is valid -> executes after row 0's savepoint rolled back!
              type: 'Customer',
              properties: { id: 'lock-good-1', name: 'Good Row', email: 'lockgood1@example.com', tier: 'pro' },
            },
          ],
          { quarantineInvalidRows: true, sourceKind: 'upsert', sourceId: 'lock-preservation-check' },
        );
        assert.equal(batch.quarantined, 1);
        assert.equal(batch.succeeded, 1);

        // Verify THIS transaction STILL holds both the publication shared advisory lock and owner edit advisory lock!
        const pubLockKey = f.rlsDb.lockKey('publication', f.model.document.id);
        const ownerLockKey = f.rlsDb.lockKey('objects', f.model.release, ownerA.owner);
        const held = (
          await f.rlsDb.query<{ pub_held: boolean; owner_held: boolean }>(
            `SELECT
               EXISTS(
                 SELECT 1 FROM pg_locks
                 WHERE pid = pg_backend_pid() AND locktype = 'advisory' AND granted
                   AND ((classid::bigint << 32) | (objid::bigint & 4294967295)) = hashtextextended($1, 0)
               ) AS pub_held,
               EXISTS(
                 SELECT 1 FROM pg_locks
                 WHERE pid = pg_backend_pid() AND locktype = 'advisory' AND granted
                   AND ((classid::bigint << 32) | (objid::bigint & 4294967295)) = hashtextextended($2, 0)
               ) AS owner_held`,
            [pubLockKey, ownerLockKey],
            client,
          )
        ).rows[0]!;
        assert.equal(held.pub_held, true, 'Publication advisory lock must remain held after poison-row savepoint rollback');
        assert.equal(held.owner_held, true, 'Owner edit advisory lock must remain held after poison-row savepoint rollback');
      }),
    );
  } finally {
    await f.close();
  }
});

test('13. [P1 PRRT_kwDOV-qiR87I6mor] Concurrent cross-key upsert changing natural key triggers post-lock revalidation and retry without overwriting', async () => {
  const f = await createRlsFixture();
  const db1 = f.openFreshRlsDb();
  const db2 = f.openFreshRlsDb();
  try {
    const accessA1 = await Access.load(db1, ownerA);
    const accessA2 = await Access.load(db2, ownerA);

    // Seed obj1 owning BOTH byEmail='old@race.io' AND byOrgExternal=('RACE','EXT-1')
    const seeded = await db1.withOwner(ownerA.owner, () =>
      new Objects(db1, f.model, accessA1).upsertObject({
        type: 'Customer',
        properties: {
          id: 'race-obj-1',
          name: 'Original Customer',
          email: 'old@race.io',
          orgCode: 'RACE',
          externalId: 'EXT-1',
        },
      }),
    );
    assert.equal(seeded.action, 'created');

    // Deterministic barrier:
    // Tx1 acquires the exclusive row lock on race-obj-1, updates email from old@race.io -> new@race.io (not yet committed).
    // While Tx1 holds the row lock, Tx2 starts upsertObject matching old@race.io:
    //   - Tx2 looks up object_unique_keys -> sees old@race.io -> race-obj-1 (Tx1 uncommitted!)
    //   - Tx2 blocks waiting on race-obj-1's FOR UPDATE row lock!
    // Then Tx1 commits. Tx2 wakes up, re-reads race-obj-1 (email is now new@race.io!),
    // detects stillMatches === false, retries identity resolution -> sees old@race.io is free -> creates a NEW object!
    let releaseTx1Commit!: () => void;
    let signalTx1Locked!: () => void;
    const tx1Locked = new Promise<void>(r => { signalTx1Locked = r; });
    const allowTx1Commit = new Promise<void>(r => { releaseTx1Commit = r; });

    const tx1Promise = db1.withOwner(ownerA.owner, () =>
      db1.objectScopedTransaction(async client => {
        const g1 = new Objects(db1, f.model, accessA1, client);
        const res = await g1.upsertObject({
          type: 'Customer',
          uniqueKeyFields: ['orgCode', 'externalId'],
          properties: {
            name: 'Moved Email Customer',
            email: 'new@race.io',
            orgCode: 'RACE',
            externalId: 'EXT-1',
          },
        });
        signalTx1Locked();
        await allowTx1Commit;
        return res;
      }, 'tx1-cross-key'),
    );

    await tx1Locked;

    // Launch Tx2 while Tx1 still holds the uncommitted lock on race-obj-1!
    const tx2Promise = db2.withOwner(ownerA.owner, () =>
      new Objects(db2, f.model, accessA2).upsertObject({
        type: 'Customer',
        uniqueKeyName: 'byEmail',
        properties: {
          name: 'New Owner Of Old Email',
          email: 'old@race.io',
        },
      }),
    );

    // Give Tx2 a short window to execute its initial lookup and block on race-obj-1's lock, then commit Tx1!
    await new Promise(r => setTimeout(r, 150));
    releaseTx1Commit();

    const [res1, res2] = await Promise.all([tx1Promise, tx2Promise]);
    assert.equal(res1.action, 'updated');
    assert.equal(res1.object.ref.id, 'race-obj-1');
    assert.equal(res1.object.properties.email, 'new@race.io');

    // Tx2 MUST have revalidated, retried, and created a brand-new object WITHOUT overwriting race-obj-1!
    assert.equal(res2.action, 'created');
    assert.notEqual(res2.object.ref.id, 'race-obj-1');
    assert.equal(res2.object.properties.email, 'old@race.io');

    // Verify both live objects exist with their distinct emails intact!
    const finalObj1 = await db1.withOwner(ownerA.owner, () =>
      new Objects(db1, f.model, accessA1).read({ type: 'Customer', id: 'race-obj-1' }),
    );
    const finalObj2 = await db1.withOwner(ownerA.owner, () =>
      new Objects(db1, f.model, accessA1).read(res2.object.ref),
    );
    assert.equal(finalObj1.properties.email, 'new@race.io');
    assert.equal(finalObj1.properties.name, 'Moved Email Customer');
    assert.equal(finalObj2.properties.email, 'old@race.io');
    assert.equal(finalObj2.properties.name, 'New Owner Of Old Email');
  } finally {
    await db1.close();
    await db2.close();
    await f.close();
  }
});

test('14. [P1 Codex Round 2] upsertByUniqueKey routes ID-ful create, ID-less update, and ID-only delete to identical partition with zero duplicates', async () => {
  const f = await createRlsFixture();
  try {
    const indexing = new Indexing(f.rlsDb, f.metadata);

    // Explicitly pick an id + email pair whose raw PK hash and natural-key hash land in DIFFERENT partitions at partitionCount=2
    // (reproducing the exact alias2 / alias@review.io split!).
    const email = 'alias@review.io';
    const subProbeUk = await indexing.submitPartitioned(
      f.accessA,
      f.model,
      {
        source: 'CustomerFeed',
        stream: 'alias-probe',
        mode: 'stream',
        observedAt: '2026-12-25T12:59:00.000Z',
        upsertByUniqueKey: true,
        uniqueKeyName: 'byEmail',
        rows: [{ name: 'Probe', email, tier: 'free' }],
      },
      { partitionCount: 2 },
    );
    const ukPid = subProbeUk.transactions[0]!.partitionId;
    // Cancel/delete the probe transaction so the stream starts completely clean
    await f.adminDb.query(`DELETE FROM ${f.adminDb.schema}.index_transactions WHERE id = $1`, [subProbeUk.transactions[0]!.id]);
    let aliasId = 'alias2';
    for (let i = 2; i < 50; i++) {
      const candidate = `alias${i}`;
      if (computeIndexPartition(ownerA.owner, 'Customer', candidate, 2) !== ukPid) {
        aliasId = candidate;
        break;
      }
    }
    assert.notEqual(
      computeIndexPartition(ownerA.owner, 'Customer', aliasId, 2),
      ukPid,
      'Test precondition: raw PK hash and natural-key hash must differ at partitionCount=2',
    );
    const sub1 = await indexing.submitPartitioned(
      f.accessA,
      f.model,
      {
        source: 'CustomerFeed',
        stream: 'alias-stream',
        mode: 'stream',
        observedAt: '2026-12-25T13:00:00.000Z',
        upsertByUniqueKey: true,
        uniqueKeyName: 'byEmail',
        rows: [{ id: aliasId, name: 'Alias Initial', email, tier: 'free' }],
      },
      { partitionCount: 2 },
    );
    const sub2 = await indexing.submitPartitioned(
      f.accessA,
      f.model,
      {
        source: 'CustomerFeed',
        stream: 'alias-stream',
        mode: 'stream',
        observedAt: '2026-12-25T13:01:00.000Z',
        upsertByUniqueKey: true,
        uniqueKeyName: 'byEmail',
        // ID-less update matching by natural key ONLY!
        rows: [{ name: 'Alias Updated', email, tier: 'pro' }],
      },
      { partitionCount: 2 },
    );
    // Queued ID-only deletion while both earlier transactions are still pending!
    const sub3 = await indexing.submitPartitioned(
      f.accessA,
      f.model,
      {
        source: 'CustomerFeed',
        stream: 'alias-stream',
        mode: 'stream',
        observedAt: '2026-12-25T13:02:00.000Z',
        upsertByUniqueKey: true,
        uniqueKeyName: 'byEmail',
        rows: [],
        deleted: [aliasId],
      },
      { partitionCount: 2 },
    );

    const pid1 = sub1.transactions[0]!.partitionId;
    const pid2 = sub2.transactions[0]!.partitionId;
    const pid3 = sub3.transactions[0]!.partitionId;
    assert.equal(pid2, pid1, 'ID-less natural-key update MUST route to the exact same partition as ID-ful create');
    assert.equal(pid3, pid1, 'Queued ID-only deletion MUST inherit the natural-key partition');

    const otherPid = pid1 === 0 ? 1 : 0;
    // Draining the OTHER partition first must do nothing (cannot jump ahead or create a duplicate UUID object)
    assert.equal(await indexing.runOne({ partitionCount: 2, partitionId: otherPid, holderId: `alias-w-p${otherPid}` }), false);

    // Apply offset 1 (create alias2) and offset 2 (update alias2 in-place via natural key)
    assert.equal(await indexing.runOne({ partitionCount: 2, partitionId: pid1, holderId: `alias-w-p${pid1}` }), true);
    assert.equal(await indexing.runOne({ partitionCount: 2, partitionId: pid1, holderId: `alias-w-p${pid1}` }), true);

    const midCount = (
      await f.rlsDb.withOwner(ownerA.owner, () =>
        f.rlsDb.query<{ id: string; properties: Record<string, unknown> }>(
          `SELECT id, properties FROM ${f.rlsDb.schema}.objects WHERE owner=$1 AND type='Customer'`,
          [ownerA.owner],
        ),
      )
    ).rows;
    assert.equal(midCount.length, 1, 'Exactly 1 Customer must exist (zero duplicate UUID objects)');
    assert.equal(midCount[0]!.id, aliasId);
    assert.equal(midCount[0]!.properties.name, 'Alias Updated');
    assert.equal(midCount[0]!.properties.tier, 'pro');

    // Apply offset 3 (delete alias2) -> cleanly removes the single object!
    assert.equal(await indexing.runOne({ partitionCount: 2, partitionId: pid1, holderId: `alias-w-p${pid1}` }), true);

    const afterDelete = (
      await f.rlsDb.withOwner(ownerA.owner, () =>
        f.rlsDb.query<{ cnt: string }>(
          `SELECT count(*)::text AS cnt FROM ${f.rlsDb.schema}.objects WHERE owner=$1 AND type='Customer'`,
          [ownerA.owner],
        ),
      )
    ).rows[0]!;
    assert.equal(Number(afterDelete.cnt), 0, 'Deletion of alias2 must leave 0 surviving Customer rows');

    // Also verify post-apply ID-only deletion resolves natural key from live object_unique_keys!
    const liveSub = await indexing.submitPartitioned(
      f.accessA,
      f.model,
      {
        source: 'CustomerFeed',
        stream: 'alias-live',
        mode: 'stream',
        observedAt: '2026-12-25T13:10:00.000Z',
        upsertByUniqueKey: true,
        uniqueKeyName: 'byEmail',
        rows: [{ id: 'alias-live-1', name: 'Live Alias', email: 'alias-live@review.io', tier: 'free' }],
      },
      { partitionCount: 2 },
    );
    const livePid = liveSub.transactions[0]!.partitionId;
    assert.equal(await indexing.runOne({ partitionCount: 2, partitionId: livePid, holderId: `alias-w-p${livePid}` }), true);

    const liveDelSub = await indexing.submitPartitioned(
      f.accessA,
      f.model,
      {
        source: 'CustomerFeed',
        stream: 'alias-live',
        mode: 'stream',
        observedAt: '2026-12-25T13:11:00.000Z',
        upsertByUniqueKey: true,
        uniqueKeyName: 'byEmail',
        rows: [],
        deleted: ['alias-live-1'],
      },
      { partitionCount: 2 },
    );
    assert.equal(liveDelSub.transactions[0]!.partitionId, livePid, 'Live object deletion must resolve natural-key partition from object_unique_keys');
    assert.equal(await indexing.runOne({ partitionCount: 2, partitionId: livePid, holderId: `alias-w-p${livePid}` }), true);
    await assert.rejects(
      () => f.rlsDb.withOwner(ownerA.owner, () => new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'alias-live-1' })),
      (err: unknown) => err instanceof NotFound,
    );
  } finally {
    await f.close();
  }
});

test('15. [P1 Codex Round 2] Cross-partition causal ordering holds across partitionCount rebalance (2 -> 4)', async () => {
  const f = await createRlsFixture();
  try {
    const indexing = new Indexing(f.rlsDb, f.metadata);

    // Find two IDs that BOTH map to partition 1 at partitionCount=2,
    // where idA maps to partition 1 at partitionCount=4 and idB maps to partition 3 at partitionCount=4.
    let idA = '';
    let idB = '';
    for (let i = 0; i < 200 && (!idA || !idB); i++) {
      const candidate = `rb-${i}`;
      const h = computePartitionHash(ownerA.owner, 'Customer', candidate);
      if (h % 2 === 1 && h % 4 === 1 && !idA) idA = candidate;
      if (h % 2 === 1 && h % 4 === 3 && !idB) idB = candidate;
    }
    assert.ok(idA && idB, 'Must find IDs with hash%4 === 1 and hash%4 === 3');

    // Batch 1 at partitionCount=2: [idA, idB] land together in probe#p1 (representativeHash = hash(idA) -> %4 === 1)
    const b1 = await indexing.submitPartitioned(
      f.accessA,
      f.model,
      {
        source: 'CustomerFeed',
        stream: 'probe',
        mode: 'stream',
        observedAt: '2026-12-25T14:00:00.000Z',
        rows: [
          { id: idA, name: 'A-v1', email: `${idA}@rebalance.io`, tier: 'free', seq: 1 },
          { id: idB, name: 'B-v1', email: `${idB}@rebalance.io`, tier: 'free', seq: 1 },
        ],
      },
      { partitionCount: 2 },
    );
    assert.equal(b1.transactions.length, 1);
    assert.equal(b1.transactions[0]!.stream, 'probe#p1');

    // Rebalance partitionCount 2 -> 4: Batch 2 for idB lands in probe#p3 (hash(idB) % 4 === 3)
    const b2 = await indexing.submitPartitioned(
      f.accessA,
      f.model,
      {
        source: 'CustomerFeed',
        stream: 'probe',
        mode: 'stream',
        observedAt: '2026-12-25T14:01:00.000Z',
        rows: [{ id: idB, name: 'B-v2', email: `${idB}@rebalance.io`, tier: 'pro', seq: 2 }],
      },
      { partitionCount: 4 },
    );
    assert.equal(b2.transactions.length, 1);
    assert.equal(b2.transactions[0]!.stream, 'probe#p3');

    // Worker 3 (partition 3 at count=4) MUST REFUSE to apply newer idB while older idB in probe#p1 is still pending!
    assert.equal(
      await indexing.runOne({ partitionCount: 4, partitionId: 3, holderId: 'rebalance-w3' }),
      false,
      'Worker 3 must block newer idB until older pending idB in probe#p1 finishes',
    );
    await assert.rejects(
      () => f.rlsDb.withOwner(ownerA.owner, () => new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: idB })),
      (err: unknown) => err instanceof NotFound,
    );

    // Worker 1 (partition 1 at count=4) drains probe#p1 first -> applies B-v1 and A-v1!
    assert.equal(await indexing.runOne({ partitionCount: 4, partitionId: 1, holderId: 'rebalance-w1' }), true);
    const midB = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: idB }),
    );
    assert.equal(midB.properties.name, 'B-v1');
    assert.equal(midB.properties.seq, 1);

    // Now Worker 3 unblocks and applies probe#p3 -> transitions B-v1 -> B-v2 in strict causal order!
    assert.equal(await indexing.runOne({ partitionCount: 4, partitionId: 3, holderId: 'rebalance-w3' }), true);
    const finalB = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: idB }),
    );
    assert.equal(finalB.properties.name, 'B-v2');
    assert.equal(finalB.properties.tier, 'pro');
    assert.equal(finalB.properties.seq, 2);
    assert.equal(finalB.revision, 2);

    // Verify edit_history shows strict causal transition seq 1 -> seq 2
    const history = await f.rlsDb.withOwner(ownerA.owner, () =>
      new EditHistory(f.rlsDb).read(new Objects(f.rlsDb, f.model, f.accessA), { type: 'Customer', id: idB }),
    );
    assert.equal(history.items.length, 2);
    assert.equal(history.items[0]!.after?.name, 'B-v1');
    assert.equal(history.items[1]!.after?.name, 'B-v2');
  } finally {
    await f.close();
  }
});

test('16. [P1 Codex Round 2] Quarantine replay preserves original observedAt so stale replayed rows cannot overwrite newer observations', async () => {
  const f = await createRlsFixture();
  try {
    const indexing = new Indexing(f.rlsDb, f.metadata);
    const quarantine = new QuarantineService(f.rlsDb);

    // 1. Older batch (10:00Z) has a malformed tier -> quarantined with observedAt = 10:00Z
    await indexing.submitNext(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'obs-replay-stream',
      mode: 'stream',
      observedAt: '2026-12-25T10:00:00.000Z',
      onRowError: 'quarantine',
      rows: [{ id: 'obs-cust-1', name: 'Review late', email: 'obs1@review.io', tier: 'invalid-tier' }],
    });
    assert.equal(await indexing.runOne(), true);

    const qRows = await quarantine.list(f.accessA, f.model, { sourceKind: 'indexer', status: 'quarantined' });
    assert.equal(qRows.length, 1);
    const qRow = qRows[0]!;
    assert.equal(qRow.observedAt, '2026-12-25T10:00:00.000Z', 'Quarantined row must persist original batch observedAt');

    // 2. Newer batch (12:00Z) commits valid fresh/pro state cleanly!
    await indexing.submitNext(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'obs-replay-stream',
      mode: 'stream',
      observedAt: '2026-12-25T12:00:00.000Z',
      rows: [{ id: 'obs-cust-1', name: 'fresh', email: 'obs1@review.io', tier: 'pro' }],
    });
    assert.equal(await indexing.runOne(), true);

    const beforeReplay = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'obs-cust-1' }),
    );
    assert.equal(beforeReplay.properties.name, 'fresh');
    assert.equal(beforeReplay.properties.tier, 'pro');
    assert.equal(beforeReplay.revision, 1);

    // 3. Replay older quarantined row patching ONLY tier (no explicit observedAt) -> MUST NOT overwrite fresh/pro!
    const replayed = await quarantine.replay(
      f.accessA,
      f.model,
      { id: qRow.id, patch: { tier: 'free' }, resolutionNote: 'repaired stale row' },
      { createObjects: client => new Objects(f.rlsDb, f.model, f.accessA, client) },
    );
    assert.equal(replayed.status, 'replayed');
    assert.equal(replayed.action, 'noop');
    assert.equal(replayed.changed, false);
    assert.equal(replayed.object?.properties.name, 'fresh');
    assert.equal(replayed.object?.properties.tier, 'pro');

    const afterReplay = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'obs-cust-1' }),
    );
    assert.equal(afterReplay.properties.name, 'fresh', 'Stale quarantine replay must NEVER overwrite newer name');
    assert.equal(afterReplay.properties.tier, 'pro', 'Stale quarantine replay must NEVER overwrite newer tier');
    assert.equal(afterReplay.revision, 1, 'Stale quarantine replay must NOT bump revision');

    // 4. Verify explicit operator observedAt override still works when intentionally newer!
    await indexing.submitNext(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'obs-replay-stream',
      mode: 'stream',
      observedAt: '2026-12-25T11:00:00.000Z',
      onRowError: 'quarantine',
      rows: [{ id: 'obs-cust-1', name: 'Operator Override', email: 'obs1@review.io', tier: 'invalid-tier' }],
    });
    assert.equal(await indexing.runOne(), true);
    const qRow2 = (await quarantine.list(f.accessA, f.model, { sourceKind: 'indexer', status: 'quarantined' }))[0]!;
    const explicitReplay = await quarantine.replay(
      f.accessA,
      f.model,
      { id: qRow2.id, patch: { tier: 'enterprise' }, observedAt: '2026-12-25T13:00:00.000Z' },
      { createObjects: client => new Objects(f.rlsDb, f.model, f.accessA, client) },
    );
    assert.equal(explicitReplay.action, 'updated');
    assert.equal(explicitReplay.object?.properties.name, 'Operator Override');
    assert.equal(explicitReplay.object?.properties.tier, 'enterprise');
  } finally {
    await f.close();
  }
});

test('17. [P2 Codex Round 2] Transactional lease fencing aborts stale worker apply when lease expires and token advances mid-transaction', async () => {
  const f = await createRlsFixture();
  const originalLockWrites = Objects.prototype.lockWrites;
  try {
    const indexing = new Indexing(f.rlsDb, f.metadata);

    const sub = await indexing.submitPartitioned(
      f.accessA,
      f.model,
      {
        source: 'CustomerFeed',
        stream: 'lease-fence-stream',
        mode: 'stream',
        observedAt: '2026-12-25T15:00:00.000Z',
        rows: [{ id: 'lease-fence-1', name: 'Fenced Customer', email: 'fence@review.io', tier: 'pro' }],
      },
      { partitionCount: 2 },
    );
    const pid = sub.transactions[0]!.partitionId;
    const txId = sub.transactions[0]!.id;

    let pausedOnce = false;
    let signalPaused!: () => void;
    const paused = new Promise<void>(r => { signalPaused = r; });

    // Inject a 750ms stall inside Worker 1's lockWrites() on a 500ms lease!
    Objects.prototype.lockWrites = async function patchedLockWrites(this: Objects) {
      await originalLockWrites.call(this);
      if (!pausedOnce) {
        pausedOnce = true;
        signalPaused();
        await new Promise(r => setTimeout(r, 750));
      }
    };

    const w1Promise = indexing.runOne({
      partitionCount: 2,
      partitionId: pid,
      holderId: 'stale-worker-1',
      leaseMs: 500,
    });

    // Wait until Worker 1 is stalled inside its transaction, then wait 550ms for its 500ms lease to expire.
    await paused;
    await new Promise(r => setTimeout(r, 550));

    // Worker 2 acquires the expired lease and advances fence_token from 1 -> 2!
    const w2Lease = await indexing.acquirePartitionLease(2, pid, 'fresh-worker-2', 10_000);
    assert.equal(w2Lease.acquired, true);
    if (w2Lease.acquired) {
      assert.equal(w2Lease.fenceToken, 2, 'Second worker must advance partition fence_token to 2');
    }

    // Worker 1 resumes at ~750ms, fails the transactional FOR UPDATE clock_timestamp() fence check,
    // rolls back cleanly, and returns false without committing applied OR marking failed!
    const w1Applied = await w1Promise;
    assert.equal(w1Applied, false, 'Stale Worker 1 with superseded lease token MUST NOT commit applied');

    const txAfterW1 = (
      await f.adminDb.query<{ state: string; error: string | null }>(
        `SELECT state, error FROM ${f.adminDb.schema}.index_transactions WHERE id = $1`,
        [txId],
      )
    ).rows[0]!;
    assert.equal(txAfterW1.state, 'pending', 'Transaction must remain pending after stale worker rollback');
    assert.equal(txAfterW1.error, null);

    await assert.rejects(
      () => f.rlsDb.withOwner(ownerA.owner, () => new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'lease-fence-1' })),
      (err: unknown) => err instanceof NotFound,
      'Stale worker rollback must commit 0 object changes',
    );

    // Fresh Worker 2 (holding valid token 2) now drains the partition cleanly!
    Objects.prototype.lockWrites = originalLockWrites;
    assert.equal(
      await indexing.runOne({ partitionCount: 2, partitionId: pid, holderId: 'fresh-worker-2', leaseMs: 10_000 }),
      true,
    );
    const txAfterW2 = (
      await f.adminDb.query<{ state: string }>(
        `SELECT state FROM ${f.adminDb.schema}.index_transactions WHERE id = $1`,
        [txId],
      )
    ).rows[0]!;
    assert.equal(txAfterW2.state, 'applied');

    const created = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'lease-fence-1' }),
    );
    assert.equal(created.properties.name, 'Fenced Customer');
  } finally {
    Objects.prototype.lockWrites = originalLockWrites;
    await f.close();
  }
});

test('18. [P1 Codex Round 3] Provably-acyclic stream-head precedence drains interleaved out-of-order offsets (A2, B1, A1) with zero deadlock and preserves FIFO (A1, B1, A2)', async () => {
  const f = await createRlsFixture();
  try {
    const indexing = new Indexing(f.rlsDb, f.metadata);

    // Part A: Exact Codex Round 3 cycle reproduction — [A offset 2 (seq=1), B offset 1 (seq=2), A offset 1 (seq=3)]
    const a2 = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'stream-A',
      offset: 2,
      mode: 'stream',
      observedAt: '2026-12-25T16:02:00.000Z',
      rows: [{ id: 'cycle-1', name: 'A-offset-2', email: 'cycle1@review.io', tier: 'pro', seq: 2 }],
    });
    const b1 = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'stream-B',
      offset: 1,
      mode: 'stream',
      observedAt: '2026-12-25T16:03:00.000Z',
      rows: [{ id: 'cycle-1', name: 'B-offset-1', email: 'cycle1@review.io', tier: 'enterprise', seq: 3 }],
    });
    const a1 = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'stream-A',
      offset: 1,
      mode: 'stream',
      observedAt: '2026-12-25T16:01:00.000Z',
      rows: [{ id: 'cycle-1', name: 'A-offset-1', email: 'cycle1@review.io', tier: 'free', seq: 1 }],
    });

    // Stream A's effective min enqueue_seq is 1 (< Stream B's 2):
    // Drain 1 -> A1, Drain 2 -> A2, Drain 3 -> B1! Zero deadlock!
    assert.equal(await indexing.runOne(), true, 'Drain 1 must apply A1 without deadlocking');
    assert.equal((await indexing.inspect(f.accessA, f.model, a1.id)).state, 'applied');
    assert.equal((await indexing.inspect(f.accessA, f.model, a2.id)).state, 'pending');
    assert.equal((await indexing.inspect(f.accessA, f.model, b1.id)).state, 'pending');

    assert.equal(await indexing.runOne(), true, 'Drain 2 must apply A2');
    assert.equal((await indexing.inspect(f.accessA, f.model, a2.id)).state, 'applied');
    assert.equal((await indexing.inspect(f.accessA, f.model, b1.id)).state, 'pending');

    assert.equal(await indexing.runOne(), true, 'Drain 3 must apply B1');
    assert.equal((await indexing.inspect(f.accessA, f.model, b1.id)).state, 'applied');
    assert.equal(await indexing.runOne(), false);

    const cycleFinal = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'cycle-1' }),
    );
    assert.equal(cycleFinal.properties.name, 'B-offset-1');
    assert.equal(cycleFinal.properties.tier, 'enterprise');
    assert.equal(cycleFinal.properties.seq, 3);
    assert.equal(cycleFinal.revision, 3);

    const cycleHistory = await f.rlsDb.withOwner(ownerA.owner, () =>
      new EditHistory(f.rlsDb).read(new Objects(f.rlsDb, f.model, f.accessA), { type: 'Customer', id: 'cycle-1' }),
    );
    assert.deepEqual(
      cycleHistory.items.map(item => item.after?.name),
      ['A-offset-1', 'A-offset-2', 'B-offset-1'],
      'Out-of-order interleaved streams must drain in deterministic order A1 -> A2 -> B1',
    );

    // Part B: Verify standard interleaved FIFO [C1(seq=4), D1(seq=5), C2(seq=6)] preserves exact FIFO order C1 -> D1 -> C2!
    const c1 = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'stream-C',
      offset: 1,
      mode: 'stream',
      observedAt: '2026-12-25T17:01:00.000Z',
      rows: [{ id: 'fifo-1', name: 'C-1', email: 'fifo1@review.io', tier: 'free', seq: 1 }],
    });
    const d1 = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'stream-D',
      offset: 1,
      mode: 'stream',
      observedAt: '2026-12-25T17:02:00.000Z',
      rows: [{ id: 'fifo-1', name: 'D-1', email: 'fifo1@review.io', tier: 'pro', seq: 2 }],
    });
    const c2 = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'stream-C',
      offset: 2,
      mode: 'stream',
      observedAt: '2026-12-25T17:03:00.000Z',
      rows: [{ id: 'fifo-1', name: 'C-2', email: 'fifo1@review.io', tier: 'enterprise', seq: 3 }],
    });

    assert.equal(await indexing.runOne(), true);
    assert.equal((await indexing.inspect(f.accessA, f.model, c1.id)).state, 'applied');
    assert.equal((await indexing.inspect(f.accessA, f.model, d1.id)).state, 'pending');
    assert.equal((await indexing.inspect(f.accessA, f.model, c2.id)).state, 'pending');

    assert.equal(await indexing.runOne(), true);
    assert.equal((await indexing.inspect(f.accessA, f.model, d1.id)).state, 'applied');
    assert.equal((await indexing.inspect(f.accessA, f.model, c2.id)).state, 'pending');

    assert.equal(await indexing.runOne(), true);
    assert.equal((await indexing.inspect(f.accessA, f.model, c2.id)).state, 'applied');

    const fifoHistory = await f.rlsDb.withOwner(ownerA.owner, () =>
      new EditHistory(f.rlsDb).read(new Objects(f.rlsDb, f.model, f.accessA), { type: 'Customer', id: 'fifo-1' }),
    );
    assert.deepEqual(
      fifoHistory.items.map(item => item.after?.name),
      ['C-1', 'D-1', 'C-2'],
      'Standard interleaved streams must preserve exact FIFO order C1 -> D1 -> C2',
    );
  } finally {
    await f.close();
  }
});

test('19. [P1 Codex Round 4] Entity-scoped stream-min preserves acyclic FIFO with unrelated stream rows (A2(Y), B1(X), A1(X)) and breaks multi-entity cycles (A2(Y), B2(X), B1(Y), A1(X)) cleanly', async () => {
  const f = await createRlsFixture();
  try {
    const indexing = new Indexing(f.rlsDb, f.metadata);

    // Part A: Unrelated A2(Y, seq=1) must NOT promote A1(X, seq=3) ahead of earlier B1(X, seq=2)!
    const a2Y = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'scoped-A',
      offset: 2,
      mode: 'stream',
      observedAt: '2026-12-25T16:03:00.000Z',
      rows: [{ id: 'ent-Y', name: 'A2-Y', email: 'y@scoped.io', tier: 'pro', seq: 1 }],
    });
    const b1X = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'scoped-B',
      offset: 1,
      mode: 'stream',
      observedAt: '2026-12-25T16:01:00.000Z',
      rows: [{ id: 'ent-X', name: 'B1-X', email: 'x@scoped.io', tier: 'free', seq: 1 }],
    });
    const a1X = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'scoped-A',
      offset: 1,
      mode: 'stream',
      observedAt: '2026-12-25T16:02:00.000Z',
      rows: [{ id: 'ent-X', name: 'A1-X', email: 'x@scoped.io', tier: 'enterprise', seq: 2 }],
    });

    // Drain 1 MUST apply B1(X) first, NOT A1(X)!
    assert.equal(await indexing.runOne(), true);
    assert.equal((await indexing.inspect(f.accessA, f.model, b1X.id)).state, 'applied', 'B1(X) must run before A1(X)');
    assert.equal((await indexing.inspect(f.accessA, f.model, a1X.id)).state, 'pending');
    assert.equal((await indexing.inspect(f.accessA, f.model, a2Y.id)).state, 'pending');

    // Drain 2 applies A1(X), Drain 3 applies A2(Y)
    assert.equal(await indexing.runOne(), true);
    assert.equal((await indexing.inspect(f.accessA, f.model, a1X.id)).state, 'applied');
    assert.equal(await indexing.runOne(), true);
    assert.equal((await indexing.inspect(f.accessA, f.model, a2Y.id)).state, 'applied');
    assert.equal(await indexing.runOne(), false);

    const xHistory = await f.rlsDb.withOwner(ownerA.owner, () =>
      new EditHistory(f.rlsDb).read(new Objects(f.rlsDb, f.model, f.accessA), { type: 'Customer', id: 'ent-X' }),
    );
    assert.deepEqual(
      xHistory.items.map(item => item.after?.name),
      ['B1-X', 'A1-X'],
      'Entity X must preserve exact acyclic FIFO [B1-X, A1-X] regardless of unrelated A2(Y)',
    );
    const yObj = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'ent-Y' }),
    );
    assert.equal(yObj.properties.name, 'A2-Y');

    // Part B: Genuine 2-entity cross-stream cycle — A2(Y2, seq=1), B2(X2, seq=2), B1(Y2, seq=3), A1(X2, seq=4)
    const cycA2 = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'multi-A',
      offset: 2,
      mode: 'stream',
      observedAt: '2026-12-25T17:01:00.000Z',
      rows: [{ id: 'cyc-Y', name: 'A2-Y2', email: 'cycy@scoped.io', tier: 'free', seq: 1 }],
    });
    const cycB2 = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'multi-B',
      offset: 2,
      mode: 'stream',
      observedAt: '2026-12-25T17:02:00.000Z',
      rows: [{ id: 'cyc-X', name: 'B2-X2', email: 'cycx@scoped.io', tier: 'pro', seq: 2 }],
    });
    const cycB1 = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'multi-B',
      offset: 1,
      mode: 'stream',
      observedAt: '2026-12-25T17:03:00.000Z',
      rows: [{ id: 'cyc-Y', name: 'B1-Y2', email: 'cycy@scoped.io', tier: 'pro', seq: 2 }],
    });
    const cycA1 = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'multi-A',
      offset: 1,
      mode: 'stream',
      observedAt: '2026-12-25T17:01:30.000Z',
      rows: [{ id: 'cyc-X', name: 'A1-X2', email: 'cycx@scoped.io', tier: 'free', seq: 1 }],
    });

    // All 4 rows MUST drain cleanly with zero deadlock (A1 -> A2 -> B1 -> B2)!
    assert.equal(await indexing.runOne(), true, 'Cycle breaker must drain A1');
    assert.equal((await indexing.inspect(f.accessA, f.model, cycA1.id)).state, 'applied');
    assert.equal(await indexing.runOne(), true, 'Must drain A2');
    assert.equal((await indexing.inspect(f.accessA, f.model, cycA2.id)).state, 'applied');
    assert.equal(await indexing.runOne(), true, 'Must drain B1');
    assert.equal((await indexing.inspect(f.accessA, f.model, cycB1.id)).state, 'applied');
    assert.equal(await indexing.runOne(), true, 'Must drain B2');
    assert.equal((await indexing.inspect(f.accessA, f.model, cycB2.id)).state, 'applied');
    assert.equal(await indexing.runOne(), false);

    const cycX = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'cyc-X' }),
    );
    const cycY = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'cyc-Y' }),
    );
    assert.equal(cycX.properties.name, 'B2-X2');
    assert.equal(cycY.properties.name, 'B1-Y2');
  } finally {
    await f.close();
  }
});

test('20. [P1 Codex Round 5] Tier-2 cycle fallback refuses to fire on an external offset gap (A2(Y), B2(X), A1(X) before B1(Z)) and preserves [B2, A1] once B1 arrives', async () => {
  const f = await createRlsFixture();
  try {
    const indexing = new Indexing(f.rlsDb, f.metadata);

    // Exact Codex Round 5 offset-gap reproduction:
    // Submit A2(Y, 16:03), B2(X, 16:01), A1(X, 16:02) BEFORE B1(Z, 16:00) has arrived!
    // Wait-for graph is A2(Y) -> A1(X) -> B2(X) -> ∅ (NO cycle — B2 simply waits on missing B1!).
    const a2Y = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'gap-A',
      offset: 2,
      mode: 'stream',
      observedAt: '2026-12-25T16:03:00.000Z',
      rows: [{ id: 'gap-Y', name: 'A2-Y', email: 'gapy@review.io', tier: 'pro', seq: 1 }],
    });
    const b2X = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'gap-B',
      offset: 2,
      mode: 'stream',
      observedAt: '2026-12-25T16:01:00.000Z',
      rows: [{ id: 'gap-X', name: 'B2-X', email: 'gapx@review.io', tier: 'free', seq: 1 }],
    });
    const a1X = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'gap-A',
      offset: 1,
      mode: 'stream',
      observedAt: '2026-12-25T16:02:00.000Z',
      rows: [{ id: 'gap-X', name: 'A1-X', email: 'gapx@review.io', tier: 'enterprise', seq: 2 }],
    });

    // While B1 is missing, runOne() MUST return false (Tier-2 MUST NOT treat an offset gap as a cycle!)
    assert.equal(await indexing.runOne(), false, 'Offset gap without a proven cycle must NOT fire Tier-2 fallback');
    assert.equal((await indexing.inspect(f.accessA, f.model, a1X.id)).state, 'pending');
    assert.equal((await indexing.inspect(f.accessA, f.model, b2X.id)).state, 'pending');
    assert.equal((await indexing.inspect(f.accessA, f.model, a2Y.id)).state, 'pending');

    // Now B1(Z, 16:00) arrives, closing the gap in stream gap-B!
    const b1Z = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'gap-B',
      offset: 1,
      mode: 'stream',
      observedAt: '2026-12-25T16:00:00.000Z',
      rows: [{ id: 'gap-Z', name: 'B1-Z', email: 'gapz@review.io', tier: 'free', seq: 1 }],
    });

    // Drain cleanly in strict causal order: B1(Z) -> B2(X) -> A1(X) -> A2(Y)!
    assert.equal(await indexing.runOne(), true);
    assert.equal((await indexing.inspect(f.accessA, f.model, b1Z.id)).state, 'applied');
    assert.equal(await indexing.runOne(), true);
    assert.equal((await indexing.inspect(f.accessA, f.model, b2X.id)).state, 'applied');
    assert.equal(await indexing.runOne(), true);
    assert.equal((await indexing.inspect(f.accessA, f.model, a1X.id)).state, 'applied');
    assert.equal(await indexing.runOne(), true);
    assert.equal((await indexing.inspect(f.accessA, f.model, a2Y.id)).state, 'applied');
    assert.equal(await indexing.runOne(), false);

    // Entity X history MUST be strictly [B2-X, A1-X]!
    const xHistory = await f.rlsDb.withOwner(ownerA.owner, () =>
      new EditHistory(f.rlsDb).read(new Objects(f.rlsDb, f.model, f.accessA), { type: 'Customer', id: 'gap-X' }),
    );
    assert.deepEqual(
      xHistory.items.map(item => item.after?.name),
      ['B2-X', 'A1-X'],
      'Entity X must preserve exact causal order [B2-X, A1-X] after offset gap resolves',
    );
    const yObj = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'gap-Y' }),
    );
    const zObj = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'gap-Z' }),
    );
    assert.equal(yObj.properties.name, 'A2-Y');
    assert.equal(zObj.properties.name, 'B1-Z');
  } finally {
    await f.close();
  }
});

test('21. [P1 Codex Round 6] Complete Tarjan SCC cycle detection breaks and drains a 17-stream (34-edge) cycle cleanly with zero stalls', async () => {
  const f = await createRlsFixture();
  try {
    const indexing = new Indexing(f.rlsDb, f.metadata);
    const streamCount = 17;
    const submittedIds: string[] = [];

    // Phase 1: submit S_i offset 2 on entity E_i (seq = 1..17)
    for (let i = 0; i < streamCount; i++) {
      const res = await indexing.submit(f.accessA, f.model, {
        source: 'CustomerFeed',
        stream: `ring-${i}`,
        offset: 2,
        mode: 'stream',
        observedAt: `2026-12-25T18:${String(i).padStart(2, '0')}:02.000Z`,
        rows: [{ id: `ring-E-${i}`, name: `S${i}-off2`, email: `ring-${i}@review.io`, tier: 'pro', seq: 2 }],
      });
      submittedIds.push(res.id);
    }

    // Phase 2: submit S_i offset 1 on entity E_((i+1) mod 17) (seq = 18..34)
    // Forms an exact 17-stream, 34-node, 34-edge directed wait-for cycle!
    for (let i = 0; i < streamCount; i++) {
      const nextEntity = (i + 1) % streamCount;
      const res = await indexing.submit(f.accessA, f.model, {
        source: 'CustomerFeed',
        stream: `ring-${i}`,
        offset: 1,
        mode: 'stream',
        observedAt: `2026-12-25T18:${String(i).padStart(2, '0')}:01.000Z`,
        rows: [{ id: `ring-E-${nextEntity}`, name: `S${i}-off1`, email: `ring-${nextEntity}@review.io`, tier: 'free', seq: 1 }],
      });
      submittedIds.push(res.id);
    }

    // Drain all 34 transactions cleanly with zero stalls!
    let drained = 0;
    while (await indexing.runOne()) {
      drained++;
      assert.ok(drained <= streamCount * 2, 'Must not exceed 34 drained transactions');
    }
    assert.equal(drained, streamCount * 2, 'All 34 transactions in the 17-stream cycle must drain with 0 stalls');

    // Verify every single transaction reached state = 'applied'
    for (const id of submittedIds) {
      const inspected = await indexing.inspect(f.accessA, f.model, id);
      assert.equal(inspected.state, 'applied', `Transaction ${id} must be applied`);
    }

    // Verify all 17 entities exist cleanly in the projection
    for (let i = 0; i < streamCount; i++) {
      const obj = await f.rlsDb.withOwner(ownerA.owner, () =>
        new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: `ring-E-${i}` }),
      );
      assert.equal(obj.properties.email, `ring-${i}@review.io`);
    }
  } finally {
    await f.close();
  }
});

test('22. [P1 Codex Round 7] Cycle-breaker disqualifies SCC heads with external dependencies outside their SCC (A1(X,W) -> C2(W) with missing C1)', async () => {
  const f = await createRlsFixture();
  try {
    const indexing = new Indexing(f.rlsDb, f.metadata);

    // Exact Codex Round 7 probe:
    // A2(Y) @ 19:04, B2(X) @ 19:05, C2(W) @ 19:01 (C1 missing!), B1(Y) @ 19:02, A1(X, W) @ 19:03.
    // Cyclic SCC is {A1, B2, B1, A2}, but A1(X, W) ALSO has external edge A1 -> C2(W) outside the SCC!
    // B1(Y) has ONLY internal edge B1 -> A2 inside the SCC -> B1 MUST break the cycle, NOT A1!
    const a2Y = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'scc-A',
      offset: 2,
      mode: 'stream',
      observedAt: '2026-12-25T19:04:00.000Z',
      rows: [{ id: 'scc-Y', name: 'A2-Y', email: 'sccy@review.io', tier: 'pro', seq: 2 }],
    });
    const b2X = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'scc-B',
      offset: 2,
      mode: 'stream',
      observedAt: '2026-12-25T19:05:00.000Z',
      rows: [{ id: 'scc-X', name: 'B2-X', email: 'sccx@review.io', tier: 'pro', seq: 2 }],
    });
    const c2W = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'scc-C',
      offset: 2,
      mode: 'stream',
      observedAt: '2026-12-25T19:01:00.000Z',
      rows: [{ id: 'scc-W', name: 'C2-W', email: 'sccw@review.io', tier: 'free', seq: 1 }],
    });
    const b1Y = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'scc-B',
      offset: 1,
      mode: 'stream',
      observedAt: '2026-12-25T19:02:00.000Z',
      rows: [{ id: 'scc-Y', name: 'B1-Y', email: 'sccy@review.io', tier: 'free', seq: 1 }],
    });
    const a1XW = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'scc-A',
      offset: 1,
      mode: 'stream',
      observedAt: '2026-12-25T19:03:00.000Z',
      rows: [
        { id: 'scc-X', name: 'A1-X', email: 'sccx@review.io', tier: 'free', seq: 1 },
        { id: 'scc-W', name: 'A1-W', email: 'sccw@review.io', tier: 'pro', seq: 2 },
      ],
    });

    // While C1 is missing:
    // Drain 1 -> B1(Y) (breaks cycle cleanly since B1 has 0 external edges!)
    // Drain 2 -> B2(X) (now runnable via Tier 1!)
    // Drain 3 -> false! A1(X, W) MUST wait on C2(W), NOT bypass the missing C1 gap!
    assert.equal(await indexing.runOne(), true);
    assert.equal((await indexing.inspect(f.accessA, f.model, b1Y.id)).state, 'applied', 'B1(Y) must break the cycle (zero external edges)');
    assert.equal((await indexing.inspect(f.accessA, f.model, a1XW.id)).state, 'pending', 'A1(X,W) must NOT run ahead of C2(W)');

    assert.equal(await indexing.runOne(), true);
    assert.equal((await indexing.inspect(f.accessA, f.model, b2X.id)).state, 'applied');

    assert.equal(await indexing.runOne(), false, 'A1(X,W) must remain blocked while C1 is missing');
    assert.equal((await indexing.inspect(f.accessA, f.model, a1XW.id)).state, 'pending');
    assert.equal((await indexing.inspect(f.accessA, f.model, c2W.id)).state, 'pending');
    assert.equal((await indexing.inspect(f.accessA, f.model, a2Y.id)).state, 'pending');

    // Now C1(Z) arrives at minute 00, closing stream scc-C!
    const c1Z = await indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed',
      stream: 'scc-C',
      offset: 1,
      mode: 'stream',
      observedAt: '2026-12-25T19:00:00.000Z',
      rows: [{ id: 'scc-Z', name: 'C1-Z', email: 'sccz@review.io', tier: 'free', seq: 1 }],
    });

    // Drain remaining 4 transactions cleanly: C1(Z) -> C2(W) -> A1(X, W) -> A2(Y)!
    assert.equal(await indexing.runOne(), true);
    assert.equal((await indexing.inspect(f.accessA, f.model, c1Z.id)).state, 'applied');
    assert.equal(await indexing.runOne(), true);
    assert.equal((await indexing.inspect(f.accessA, f.model, c2W.id)).state, 'applied');
    assert.equal(await indexing.runOne(), true);
    assert.equal((await indexing.inspect(f.accessA, f.model, a1XW.id)).state, 'applied');
    assert.equal(await indexing.runOne(), true);
    assert.equal((await indexing.inspect(f.accessA, f.model, a2Y.id)).state, 'applied');
    assert.equal(await indexing.runOne(), false);

    // Entity W history MUST be strictly [C2-W, A1-W] (C2 applied first at 19:01, then A1 at 19:03)!
    const wHistory = await f.rlsDb.withOwner(ownerA.owner, () =>
      new EditHistory(f.rlsDb).read(new Objects(f.rlsDb, f.model, f.accessA), { type: 'Customer', id: 'scc-W' }),
    );
    assert.deepEqual(
      wHistory.items.map(item => item.after?.name),
      ['C2-W', 'A1-W'],
      'Entity W must preserve exact causal order [C2-W, A1-W]',
    );

    // Verify B2-X (19:05) was NOT overwritten by stale A1-X (19:03)
    const xObj = await f.rlsDb.withOwner(ownerA.owner, () =>
      new Objects(f.rlsDb, f.model, f.accessA).read({ type: 'Customer', id: 'scc-X' }),
    );
    assert.equal(xObj.properties.name, 'B2-X');
  } finally {
    await f.close();
  }
});

test('Public upsert_objects isolates malformed rows and invalid scopes, preserving the transaction and RLS', async () => {
  const f = await createRlsFixture();
  try {
    const services = ontologyServices(
      f.rlsDb, f.metadata, { ...f.runtime, projectTaskResult: (value: unknown) => value },
      f.runtime.functions, f.runtime.effects, f.runtime.actions, f.model.document.id,
    );
    const batch = services.get('upsert_objects')!;
    const customer = (id: string) => ({
      type: 'Customer',
      properties: { id, name: id, email: id + '@example.org' },
    });
    const poison: unknown[] = [
      null, ['not an object'], { type: 'Customer' }, { type: 'Customer', properties: 42 },
      { ...customer('malformed-id'), id: { secret: 'invalid-key' } },
      { ...customer('bad-scope'), scope: ownerB.owner },
      { ...customer('malformed-scope'), scope: ['org:other'] },
      { type: 'Customer', properties: { id: 'bad-email', password: 'redact-me' } },
      { type: 'Customer', properties: { id: 'large-key', externalId: 'x'.repeat(10000) } },
      { ...customer('unknown-type'), type: 'NotPublished' },
    ];
    const items = Array.from({ length: 1000 }, (_, i) =>
      i % 100 === 1 ? poison[Math.floor(i / 100)] : customer('ok-' + i));
    const request = { quarantineInvalidRows: true, sourceId: 'mixed-public', items };
    assert.equal(batch.mcpInputSchema.safeParse(request).success, true);
    assert.equal(batch.mcpInputSchema.safeParse({ ...request, quarantineInvalidRows: false }).success, false);
    assert.equal(batch.mcpInputSchema.safeParse({ ...request, items: [...items, null] }).success, false);
    const result = await batch.invoke(ownerA, request) as import('../packages/runtime/objects.js').UpsertBatchResult;
    assert.equal(result.created, 990);
    assert.equal(result.succeeded, 990);
    assert.equal(result.quarantined, 10);
    assert.equal(result.items.at(0)?.object.ref.id, 'ok-0');
    assert.equal(result.items.at(-1)?.object.ref.id, 'ok-999');
    assert.ok(result.quarantinedRows.every((row, i) =>
      row.owner === ownerA.owner && row.tenantId === ownerA.owner && row.rowLocator.startsWith(`batch[${i * 100 + 1}]`)));
    assert.equal(result.quarantinedRows[0]!.errorCode, 'SCHEMA_VALIDATION_ERROR');
    assert.equal(result.quarantinedRows[5]!.errorCode, 'INVALID_SCOPE');
    assert.deepEqual(result.quarantinedRows[5]!.rawPayload, {});
    assert.doesNotMatch(JSON.stringify(result.quarantinedRows), /invalid-key|redact-me|bad-scope/);
    const count = async (table: 'objects' | 'edit_history' | 'quarantined_rows', owner: string) =>
      Number((await f.adminDb.query(`SELECT count(*) FROM ${f.adminDb.schema}.${table} WHERE owner=$1`, [owner])).rows[0]!.count);
    assert.equal(await count('objects', ownerA.owner), 990);
    assert.equal(await count('edit_history', ownerA.owner), 990);
    assert.equal(await count('quarantined_rows', ownerA.owner), 10);
    assert.equal(await count('quarantined_rows', ownerB.owner), 0);
    assert.equal(await count('objects', ownerB.owner), 0);

    // Default and explicit strict batches reject structural errors and roll back domain errors.
    await assert.rejects(batch.invoke(ownerA, { items: [customer('strict'), null] }));
    await assert.rejects(batch.invoke(ownerA, { quarantineInvalidRows: false, items: [customer('strict'), poison[7]] }));
    assert.equal(await count('objects', ownerA.owner), 990);
    assert.equal(await count('quarantined_rows', ownerA.owner), 10);
  } finally {
    await f.close();
  }
});

test('Quarantine previews preserve whole Unicode characters and bound the final encoded JSON', () => {
  for (const name of ['x'.repeat(16118) + '🙂'.repeat(120), '亚'.repeat(20000), '"\\'.repeat(15000)]) {
    const payload = sanitizeQuarantinePayload({ name });
    assert.equal(payload.__truncated, true);
    assert.equal(typeof payload.preview, 'string');
    assert.doesNotMatch(String(payload.preview), /[\u0000\uD800-\uDFFF]/u);
    assert.ok(Buffer.byteLength(JSON.stringify(payload)) <= MAX_QUARANTINE_PAYLOAD_BYTES);
    assert.ok(JSON.stringify({ name }).startsWith(String(payload.preview)));
  }
  assert.deepEqual(sanitizeQuarantinePayload({ password: 'hidden', name: '合法🙂' }), { password: '[REDACTED]', name: '合法🙂' });
  assert.deepEqual(sanitizeQuarantinePayload({ nested: [{ ['bad\0key']: 'bad' }] }), {});
  assert.deepEqual(sanitizeQuarantinePayload({ nested: ['bad\udc00'] }), {});
});

test('Public upsert_objects isolates invalid PostgreSQL text and stores bounded Unicode previews', async t => {
  const f = await createRlsFixture();
  t.after(f.close);
  const batch = ontologyServices(
    f.rlsDb, f.metadata, { ...f.runtime, projectTaskResult: (value: unknown) => value },
    f.runtime.functions, f.runtime.effects, f.runtime.actions, f.model.document.id,
  ).get('upsert_objects')!;
  const customer = (id: string, name = '正常🙂') => ({ type: 'Customer', properties: { id, name, email: id + '@example.org' } });
  const unsafe = [
    customer('nul', 'bad\0name'), customer('lone', 'bad\ud800'),
    { type: 'Customer', properties: { nested: [{ ['bad\udc00']: 'private' }] } },
    { type: 'Customer', properties: { nested: [{ name: 'bad\0name' }] } },
    { ...customer('bad-id'), id: 'bad\0id' },
  ];
  // Without an email these reach the domain-error path and must still yield durable previews.
  const oversized = ['x'.repeat(16118) + '🙂'.repeat(120), '中文'.repeat(10000)].map(name => ({
    type: 'Customer', properties: { name },
  }));
  const items = [customer('first'), ...unsafe, ...oversized, customer('last')];
  const result = await batch.invoke(ownerA, { items, quarantineInvalidRows: true }) as import('../packages/runtime/objects.js').UpsertBatchResult;
  assert.equal(result.created, 2);
  assert.equal(result.quarantined, unsafe.length + oversized.length);
  assert.deepEqual(result.items.map(x => x.object.properties.name), ['正常🙂', '正常🙂']);
  for (const [i, row] of result.quarantinedRows.entries()) {
    assert.equal(row.rowLocator, 'batch[' + (i + 1) + ']');
    if (i < unsafe.length) {
      assert.deepEqual(row.rawPayload, {});
      assert.equal(row.errorCode, 'SCHEMA_VALIDATION_ERROR');
    } else {
      assert.equal(row.rawPayload.__truncated, true);
      assert.ok(Buffer.byteLength(JSON.stringify(row.rawPayload)) <= MAX_QUARANTINE_PAYLOAD_BYTES);
    }
  }
  for (const invalid of unsafe) {
    const strict = { items: [customer('strict'), invalid] };
    assert.equal(batch.mcpInputSchema.safeParse(strict).success, false);
    await assert.rejects(batch.invoke(ownerA, strict));
  }
  const count = async (table: 'objects' | 'edit_history' | 'quarantined_rows') =>
    Number((await f.adminDb.query(`SELECT count(*) FROM ${f.adminDb.schema}.${table} WHERE owner=$1`, [ownerA.owner])).rows[0]!.count);
  assert.equal(await count('objects'), 2);
  assert.equal(await count('edit_history'), 2);
  assert.equal(await count('quarantined_rows'), unsafe.length + oversized.length);
});

test('Indexing drains wide disjoint batches on one stream in offset order', async () => {
  const f = await createRlsFixture();
  try {
    const indexing = new Indexing(f.rlsDb, f.metadata);
    // Keep the row payload small and reproduce the key arrays of a 25,000-row bulk ingest.
    // A canceled batch still participates in stream ordering but needs no object writes.
    const ids: string[] = [];
    for (const offset of [1, 2, 3]) {
      const tx = await indexing.submit(f.accessA, f.model, {
        source: 'CustomerFeed', stream: 'wide', offset, mode: 'stream',
        observedAt: '2026-12-25T16:00:00.000Z',
        rows: [{ id: `wide-${offset}`, name: 'Batch', email: `wide-${offset}@example.org`, tier: 'free', seq: 1 }],
      });
      ids.push(tx.id);
    }
    await f.adminDb.query(
      `UPDATE ${f.adminDb.schema}.index_transactions t SET state = 'canceled', partition_hash = 0,
         entity_keys = ARRAY(SELECT 'Customer:id:' || t.offset_value || ':' || md5(i::text)
                             FROM generate_series(1, CASE WHEN t.offset_value = 3 THEN 5000 ELSE 10000 END) i)
       WHERE t.id = ANY($1::uuid[])`, [ids],
    );
    // No eligible head in partition 1: the SCC fallback still has to inspect the wide rows.
    assert.equal(await indexing.runOne({ partitionCount: 2, partitionId: 1 }), false);
    assert.equal((await f.adminDb.query(
      `SELECT 1 FROM ${f.adminDb.schema}.index_transactions WHERE applied_at IS NOT NULL`,
    )).rowCount, 0);
    for (let n = 1; n <= ids.length; n++) {
      assert.equal(await indexing.runOne(), true);
      const applied = await f.adminDb.query<{ id: string }>(
        `SELECT id FROM ${f.adminDb.schema}.index_transactions
         WHERE id = ANY($1::uuid[]) AND applied_at IS NOT NULL ORDER BY offset_value`, [ids],
      );
      assert.deepEqual(applied.rows.map(r => r.id), ids.slice(0, n));
    }
    assert.equal(await indexing.runOne(), false);
  } finally {
    await f.close();
  }
});

test('Indexing skips locked and blocked heads without claiming the remaining queue', async () => {
  const f = await createRlsFixture();
  try {
    const indexing = new Indexing(f.rlsDb, f.metadata);
    assert.equal(await indexing.runOne(), false);
    const submit = (stream: string, id = stream, offset = 1) => indexing.submit(f.accessA, f.model, {
      source: 'CustomerFeed', stream, offset, mode: 'stream',
      observedAt: '2026-12-25T16:00:00.000Z',
      rows: [{ id, name: 'Row', email: id + '@example.org', tier: 'free', seq: 1 }],
    });
    await submit('gap', 'shared', 2);
    await submit('lockedTx');
    await submit('lockedStream');
    await submit('blocked', 'shared');
    await submit('first');
    await submit('later');

    const schema = f.adminDb.schema;
    await f.adminDb.transaction(async other => {
      await other.query(`SELECT 1 FROM ${schema}.index_transactions WHERE stream = 'lockedTx' FOR UPDATE`);
      await other.query(`SELECT 1 FROM ${schema}.index_streams WHERE stream = 'lockedStream' FOR UPDATE`);
      const transaction = f.rlsDb.objectScopedTransaction.bind(f.rlsDb);
      f.rlsDb.objectScopedTransaction = (action, operation) => transaction(async client => {
        const result = await action(client);
        // Check both tables from the other connection before the claim commits.
        for (const table of ['index_transactions', 'index_streams']) {
          const available = await other.query<{ stream: string }>(
            `SELECT stream FROM ${schema}.${table} WHERE stream IN ('blocked','first','later')
             ORDER BY stream FOR UPDATE SKIP LOCKED`,
          );
          assert.deepEqual(available.rows.map(r => r.stream), ['blocked', 'later']);
        }
        return result;
      }, operation);
      assert.equal(await indexing.runOne(), true);
    });
    const applied = await f.adminDb.query<{ stream: string }>(
      `SELECT stream FROM ${schema}.index_transactions WHERE applied_at IS NOT NULL`,
    );
    assert.deepEqual(applied.rows.map(r => r.stream), ['first']);
  } finally {
    await f.close();
  }
});

test('Indexing checks precedence only for the first runnable head across 1000 disjoint streams', async () => {
  const f = await createRlsFixture();
  try {
    const args = [ownerA.owner, testOntology.id, f.model.release];
    await f.adminDb.query(
      `INSERT INTO ${f.schema}.index_streams(owner, ontology, source, stream)
       SELECT $1, $2, 'CustomerFeed', i::text FROM generate_series(1, 1000) i`, args.slice(0, 2),
    );
    await f.adminDb.query(
      `INSERT INTO ${f.schema}.index_transactions
         (id, owner, ontology, release, source, stream, offset_value, mode, digest, input, scopes, state, entity_keys)
       SELECT gen_random_uuid(), $1, $2, $3, 'CustomerFeed', i::text, 1, 'stream', i::text, '{}', '[]',
              'canceled', ARRAY['Customer:id:' || i] FROM generate_series(1, 1000) i ORDER BY i`, args,
    );
    await f.adminDb.query(`ANALYZE ${f.schema}.index_streams; ANALYZE ${f.schema}.index_transactions`);

    // Explain the actual claim with its own role, parameters and transaction. Count scans
    // by SQL alias so the test doesn't depend on a specific index, node type or elapsed time.
    type Plan = { Alias?: string; 'Actual Loops': number; Plans?: Plan[] };
    const scans = (p: Plan): number =>
      (p.Alias === 'prev' ? p['Actual Loops'] : 0) + (p.Plans ?? []).reduce((n, child) => n + scans(child), 0);
    let prevScans = 0;
    const query = f.rlsDb.query.bind(f.rlsDb);
    f.rlsDb.query = async (sql, params, client) => {
      if (sql.includes('.index_transactions') && sql.includes('SKIP LOCKED')) {
        const result = await query<{ 'QUERY PLAN': [{ Plan: Plan }] }>(
          `EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) ${sql}`, params, client,
        );
        prevScans += scans(result.rows[0]!['QUERY PLAN'][0].Plan);
      }
      return query(sql, params, client);
    };
    assert.equal(await new Indexing(f.rlsDb, f.metadata).runOne(), true);
    assert.equal(prevScans, 1);
    const applied = await f.adminDb.query<{ stream: string }>(
      `SELECT stream FROM ${f.schema}.index_transactions WHERE applied_at IS NOT NULL`,
    );
    assert.deepEqual(applied.rows.map(r => r.stream), ['1']);
  } finally {
    await f.close();
  }
});

test('approved supersession verifies native pipeline and projection evidence inside the caller transaction', async () => {
  const doc = structuredClone(testOntology);
  const page = {
    id: 'page-1', name: 'Landing', url: 'https://example.test/one', path: '/one', sourceId: 'one',
    dataScope: 'company', locale: 'en', contentIdentity: 'article', pageRole: 'landing', sourceSystem: 'search',
    email: 'test@example.test', sourceVersion: 'v1', crawl: 'unknown', impressions: '3',
  };
  const metrics = { gsc_avg_position_7d: null, gsc_clicks_7d: '', gsc_impressions_28d: '', gsc_impressions_7d: '' };
  const original = { ...page, ...metrics, inSitemap: 'false' };
  const deposited = { ...page, sourceVersion: 'v2', impressions: '5' };
  const later = { ...deposited, inSitemap: false };
  const observedAt = '2026-01-02T03:04:05.678Z';
  const type = doc.objectTypes[0]!;
  const src = doc.dataSources[0]!;
  src.properties = {};
  for (const column of [...Object.keys(page), ...Object.keys(metrics)]) {
    const field = column.replace(/_(.)/g, (_, c: string) => c.toUpperCase());
    type.properties[field] ??= { description: field, schema: { type: 'string' }, required: false };
    src.properties[field] = column;
  }
  const label = { sensitivity: 'PUBLIC' as const, compartments: [] };
  type.properties.path!.classification = label;
  const fixture = await createRlsFixture(doc);
  const { rlsDb: db, model, accessA: access } = fixture;
  const { schema: s } = db;
  const owner = ownerA.owner;
  const ontology = doc.id;
  const datasource = src.apiName;
  const oldRelease = 'a'.repeat(64), successRelease = 'b'.repeat(64);
  const connectionId = randomUUID(), oldBuild = randomUUID(), successBuildId = randomUUID(), index = randomUUID();
  const selected = randomUUID(), protectedId = randomUUID();
  const oldInput = randomUUID(), newInput = randomUUID();
  try {
    await db.withOwner(owner, () => db.transaction(async tx => {
      const sql = (text: string, values: unknown[] = []) => db.query(text, values, tx);
      await sql("SET LOCAL TIME ZONE 'UTC'");
      await sql(`INSERT INTO ${s}.data_connections
        (id,owner,ontology,name,datasource,kind,config,classification,sync_mode,created_by)
        VALUES ($1,$2,$3,'pages',$4,'file_csv','{}',$5,'snapshot',$2)`, [connectionId, owner, ontology, datasource, label]);
      await sql(`INSERT INTO ${s}.objects(projection,owner,type,id,properties) VALUES ($1,$2,'Customer',$3,$4)`,
        [model.projection, owner, page.id, { ...page, sourceSystem: 'other' }]);
      await sql(`INSERT INTO ${s}.source_values(projection,owner,type,id,source,properties,observed_at)
        VALUES ($1,$2,'Customer',$3,$4,$5,$6), ($1,$2,'Customer',$3,'OtherFeed',$7,$6)`,
        [model.projection, owner, page.id, datasource, deposited, observedAt, { ...page, sourceSystem: 'other' }]);
      for (const old of [true, false]) {
        const release = old ? oldRelease : successRelease;
        const pipeline = randomUUID();
        const snapshot = old ? oldInput : newInput;
        const count = old ? 2 : 1;
        await sql(`INSERT INTO ${s}.releases (digest,body,definition_digest,projection,runtime_id,bindings,state)
          SELECT $1,body,definition_digest,projection,runtime_id,bindings,'retired'
          FROM ${s}.releases WHERE digest=$2`, [release, model.release]);
        await sql(`INSERT INTO ${s}.pipeline_definitions
          (id,owner,ontology,name,version,definition_digest,definition,target_datasource,created_by)
          VALUES ($1,$2,$3,'pages',$4,$5,'{}',$6,$2)`, [pipeline, owner, ontology, old ? '1' : '2', release, datasource]);
        await sql(`INSERT INTO ${s}.input_snapshots
          (id,connection_id,owner,ontology,snapshot_digest,schema_json,row_count,observed_at,storage_uri,classification,created_by,complete_input)
          VALUES ($1,$2,$3,$4,$5,'{}',$6,now()-$7::interval,'synthetic',$8,$3,true)`,
          [snapshot, connectionId, owner, ontology, release, count, old ? '5 hours' : '3 hours', label]);
        await sql(`INSERT INTO ${s}.pipeline_builds
          (id,owner,ontology,release,pipeline_id,input_snapshot_ids,mode,state,input_rows,emitted_rows,quarantined_rows,
           expectation_report,index_tx_ids,output_classification,started_by,started_at,finished_at)
          VALUES ($1,$2,$3,$4,$5,$6,'full','succeeded',$7,$8,$9,'{}',$10,$11,$2,now()-$12::interval,now()-$13::interval)`,
          [old ? oldBuild : successBuildId, owner, ontology, release, pipeline, [snapshot], count, old ? 0 : 1, old ? 2 : 0,
            old ? [] : [index], label, old ? '4 hours' : '2 hours', old ? '3 hours' : '1 hour']);
      }
      await sql(`INSERT INTO ${s}.index_transactions
        (id,owner,ontology,release,source,stream,offset_value,mode,digest,input,scopes,state,submitted_at,applied_at,applied_to_projection)
        VALUES ($1,$2,$3,$4,$5,'default',1,'batch',$6,$7,$8,'applied',now()-interval '105 minutes',now()-interval '90 minutes',true)`,
        [index, owner, ontology, successRelease, datasource, jcsDigest(later), { rows: [later], observedAt }, JSON.stringify(ownerA.scopes)]);
      for (const id of [selected, protectedId]) {
        const locator = id === selected ? 'one' : 'two';
        const row = id === selected ? original : { ...original, id: 'page-2', path: '/missing' };
        await sql(`INSERT INTO ${s}.quarantined_rows
          (id,build_id,owner,ontology,datasource,input_snapshot_id,row_locator,raw_row,reason_code,reason_detail,classification,created_at)
          VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'sitemap_unregistered_leaked_url','private',$9,now()-interval '210 minutes')`,
          [id, oldBuild, owner, ontology, datasource, oldInput, locator, row, label]);
        await sql(`INSERT INTO ${s}.pipeline_row_outcomes
          (id,build_id,owner,ontology,input_snapshot_id,row_locator,outcome,quarantined_row_id)
          VALUES ($1,$2,$3,$4,$5,$6,'quarantined',$7)`, [randomUUID(), oldBuild, owner, ontology, oldInput, locator, id]);
      }
      await sql(`INSERT INTO ${s}.pipeline_row_outcomes
        (id,build_id,owner,ontology,input_snapshot_id,row_locator,outcome,object_type,object_id,index_tx_id)
        VALUES ($1,$2,$3,$4,$5,'later','emitted','Customer',$6,$7)`,
        [randomUUID(), successBuildId, owner, ontology, newInput, page.id, index]);

      // Recompute approval independently, including the unselected, still-open original.
      const hash = (expr: string) => "encode(sha256(convert_to((" + expr + ")::text,'UTF8')),'hex')";
      const approve = async () => {
        const { rows: [row] } = await sql(`SELECT
          ${hash("string_agg(to_jsonb(q)::text,chr(10) ORDER BY q.id)")} AS census
          FROM ${s}.quarantined_rows q WHERE q.state='open'`);
        const { rows } = await sql(`SELECT q.id,
          ${hash('to_jsonb(q)')} AS "originalSha256",
          ${hash('jsonb_build_array(b,d,p,y)')} AS "historySha256",
          ${hash('jsonb_build_array(f,g,h,i,z)')} AS "successSha256",
          ${hash('to_jsonb(o)')} AS "currentSha256"
          FROM ${s}.quarantined_rows q
          JOIN ${s}.pipeline_builds b ON b.id=q.build_id
          JOIN ${s}.pipeline_definitions d ON d.id=b.pipeline_id
          JOIN ${s}.input_snapshots p ON p.id=q.input_snapshot_id
          JOIN ${s}.pipeline_row_outcomes y ON y.quarantined_row_id=q.id
          JOIN ${s}.pipeline_builds f ON f.id=$2
          JOIN ${s}.pipeline_definitions g ON g.id=f.pipeline_id
          JOIN ${s}.input_snapshots h ON h.id=$3
          JOIN ${s}.index_transactions i ON i.id=$4
          JOIN ${s}.pipeline_row_outcomes z ON z.build_id=f.id
          JOIN ${s}.objects o ON o.id=$5
          WHERE q.id=$1`, [selected, successBuildId, newInput, index, page.id]);
        return {
          policy: 'sitemap-registration-v1', owner, ontology, release: model.release, projection: model.projection,
          datasource, objectType: 'Customer', pipelineName: 'pages', connectionId, successBuildId, successRelease,
          openCount: 2, openSha256: row!.census, rows,
        };
      };
      const manifest = await approve();
      const approved = jcsDigest(manifest);
      const service = new QuarantineService(db, { supersededManifestSha256: approved });
      const apply = () => service.dismissSuperseded(access, model, manifest, tx);
      const denied = (err: unknown) => err instanceof PermissionDenied && err.message === 'Quarantined row is unavailable';
      await assert.rejects(apply(), denied); // missing maintenance locks
      await sql(`LOCK TABLE ${s}.quarantined_rows IN SHARE ROW EXCLUSIVE MODE NOWAIT`);
      const tables = ['ontology', 'releases', 'security_epoch', 'resource_grants', 'property_security',
        'security_memberships', 'object_policies', 'ontology_resource_projects', 'objects', 'index_transactions',
        'input_snapshots', 'data_connections', 'pipeline_definitions', 'pipeline_builds', 'pipeline_row_outcomes'];
      await sql('LOCK TABLE ' + tables.map(t => s + '.' + t).join(',') + ' IN SHARE MODE NOWAIT');
      await assert.rejects(apply(), denied); // source_values is not yet stable
      await sql(`LOCK TABLE ${s}.source_values IN SHARE MODE NOWAIT`);
      await assert.rejects(service.get(access, model, selected, tx), denied);
      await sql('SAVEPOINT approved');
      await sql(`INSERT INTO ${s}.quarantined_rows
        (id,owner,ontology,source_kind,source_id,datasource,row_locator,raw_row,reason_code,reason_detail,classification,state,resolved_at,resolved_by)
        VALUES ($1,$2,$3,'indexer',$4,$5,'index:row[0]',$6,'invalid','private',$7,'dismissed',now(),$2)`,
        [randomUUID(), owner, ontology, index, datasource, later, label]);
      assert.deepEqual(await approve(), manifest, 'dismissed indexer failures are outside the open census');
      await assert.rejects(apply(), denied);
      await sql('ROLLBACK TO approved');
      await sql(`UPDATE ${s}.quarantined_rows SET reason_detail='changed' WHERE id=$1`, [protectedId]);
      await assert.rejects(apply(), denied);
      await sql('ROLLBACK TO approved');
      for (const mutation of [
        "SET LOCAL eigos.ontology TO 'elsewhere'",
        "SET LOCAL eigos.member_access TO 'true'",
        "UPDATE @.quarantined_rows SET tenant_id='elsewhere'",
        "UPDATE @.quarantined_rows SET classification='{}'",
        "UPDATE @.quarantined_rows SET raw_row=raw_row-'inSitemap'",
        "UPDATE @.quarantined_rows SET raw_row=raw_row || '{\"inSitemap\":true}'::jsonb",
        "UPDATE @.quarantined_rows SET raw_row=raw_row || '{\"unknown\":1}'::jsonb",
        "UPDATE @.quarantined_rows SET raw_row=raw_row || '{\"gsc_clicks_7d\":3}'::jsonb",
        "UPDATE @.pipeline_row_outcomes SET row_locator='wrong' WHERE outcome='quarantined'",
        "UPDATE @.pipeline_row_outcomes SET outcome='dropped' WHERE outcome='emitted'",
        "UPDATE @.releases SET state='prepared' WHERE state='active'",
        "UPDATE @.releases SET body=jsonb_set(body,'{dataSources,0,properties,path}','\"changed\"') WHERE state='retired'",
        "UPDATE @.data_connections SET datasource=NULL",
        'UPDATE @.index_transactions SET applied_to_projection=false',
        "DELETE FROM @.source_values WHERE source='CustomerFeed'",
        "UPDATE @.source_values SET observed_at=observed_at+interval '1 microsecond' WHERE source='CustomerFeed'",
        "UPDATE @.source_values SET properties=properties || '{\"impressions\":\"4\"}'::jsonb WHERE source='CustomerFeed'",
        "UPDATE @.index_transactions SET input=jsonb_set(input,'{rows,0,sourceSystem}','\"other\"')",
        "UPDATE @.objects SET properties=properties || '{\"path\":\"different\"}'::jsonb",
        'UPDATE @.input_snapshots SET complete_input=false',
        "UPDATE @.pipeline_builds SET finished_at=now() WHERE quarantined_rows>0",
        "UPDATE @.pipeline_builds SET mode='replay_quarantined' WHERE emitted_rows=1",
        "INSERT INTO @.property_security(ontology,type,property) VALUES ('Wave2F4Ontology','Customer','path')",
        "DELETE FROM @.resource_grants WHERE permission='ingest_source'",
        "DELETE FROM @.resource_grants WHERE permission='manage_definition'",
      ]) {
        await sql(mutation.replace('@.', s + '.'));
        const changed = await approve();
        const attempt = new QuarantineService(db, { supersededManifestSha256: jcsDigest(changed) });
        await assert.rejects(attempt.dismissSuperseded(access, model, changed, tx), denied, mutation);
        await sql('ROLLBACK TO approved');
      }

      assert.deepEqual(await apply(), { status: 'dismissed', count: 1, manifestSha256: approved });
      await assert.rejects(apply(), denied);
      const result = await sql(`SELECT state,raw_row,resolved_by,resolution_note FROM ${s}.quarantined_rows WHERE id=$1`, [selected]);
      assert.deepEqual(result.rows, [{ state: 'dismissed', raw_row: original, resolved_by: owner, resolution_note: manifest.policy + ':' + approved }]);
      const untouched = await sql(`SELECT id FROM ${s}.quarantined_rows WHERE state='open'`);
      assert.deepEqual(untouched.rows, [{ id: protectedId }]);
      await sql('ROLLBACK TO approved');
      assert.deepEqual(await approve(), manifest);
    }), { ontology });
  } finally {
    await fixture.close();
  }
});
