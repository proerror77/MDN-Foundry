import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { MCP_AGENT_CORE_TOOLS, MCP_INGEST_TOOLS } from '../apps/gateway/mcp-profiles.js';
import { Conflict, InvalidInput, NotFound, type Principal } from '../packages/core/identity.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation } from '../packages/runtime/automation.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { DataHealthEngine } from '../packages/runtime/data-health.js';
import { Database } from '../packages/runtime/database.js';
import { EditHistory } from '../packages/runtime/edit-history.js';
import { Indexing, computeIndexPartition, computePartitionHash } from '../packages/runtime/indexing.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { ModelEgress } from '../packages/runtime/model-egress.js';
import { Objects } from '../packages/runtime/objects.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { QuarantineService } from '../packages/runtime/quarantine.js';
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
    await adminDb.initialize();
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
    const sourceProjections = new Map<string, SourceProjection>([['CustomerFeed', dummyProjection]]);
    const adminRuntime = assembleRuntime(adminDb, doc.functionTypes, fnHandlers, sourceProjections);
    const publisherPrincipal: Principal = { owner: 'f4-publisher', scopes: ['ontology:read', 'ontology:write'] };
    await setGrants(adminDb, publisherPrincipal.owner, [
      { resource: doc.id, permission: 'view_definition' },
      { resource: doc.id, permission: 'manage_definition' },
    ]);
    const publisherAccess = await Access.load(adminDb, publisherPrincipal);
    const model = await adminMetadata.publish(doc, adminRuntime, publisherAccess);

    const extraGrants = [
      { resource: resource(doc.id, 'datasource', 'CustomerFeed'), permission: 'view_definition' as const },
      { resource: resource(doc.id, 'datasource', 'CustomerFeed'), permission: 'ingest_source' as const },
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

  // Verify bare /mcp agent-core profile stays untouched (17 tools) and F4 tools stay in ingest/admin
  assert.equal(MCP_AGENT_CORE_TOOLS.size, 17);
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
    await adminDb.initialize();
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
